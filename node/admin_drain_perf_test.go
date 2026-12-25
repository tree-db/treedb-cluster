package node

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"runtime/debug"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tree-db/treedb-distributed/virtuallog"
)

func reserveLoopbackAddrsTB(tb testing.TB, count int) []string {
	tb.Helper()
	lns := make([]net.Listener, count)
	addrs := make([]string, count)
	for i := 0; i < count; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			for j := 0; j < i; j++ {
				_ = lns[j].Close()
			}
			tb.Fatalf("reserve loopback port %d: %v", i, err)
		}
		lns[i] = ln
		addrs[i] = ln.Addr().String()
	}
	for _, ln := range lns {
		_ = ln.Close()
	}
	return addrs
}

func kvPutHTTPTB(tb testing.TB, baseURL, key, val string) {
	tb.Helper()
	req, err := http.NewRequest(http.MethodPut, baseURL+"/kv/"+key, bytes.NewBufferString(val))
	if err != nil {
		tb.Fatalf("new PUT %s: %v", key, err)
	}
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		tb.Fatalf("PUT %s: %v", key, err)
	}
	raw, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		tb.Fatalf("PUT %s: HTTP %d: %s", key, resp.StatusCode, string(raw))
	}
}

func isRaceDetectorEnabled() bool {
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		return false
	}
	for _, s := range bi.Settings {
		if s.Key == "-race" && s.Value == "true" {
			return true
		}
	}
	return false
}

func startSelfHostedThreeNodeCluster(t testing.TB, partitionID string) ([]*Node, func()) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	addrs := reserveLoopbackAddrsTB(t, 6)
	raftAddrs := map[uint64]string{
		1: addrs[0],
		2: addrs[1],
		3: addrs[2],
	}
	httpAddrs := map[uint64]string{
		1: addrs[3],
		2: addrs[4],
		3: addrs[5],
	}
	peerHTTP := map[uint64]string{
		1: "http://" + httpAddrs[1],
		2: "http://" + httpAddrs[2],
		3: "http://" + httpAddrs[3],
	}
	baseDir := t.TempDir()
	nodeIDs := []uint64{1, 2, 3}

	nodes := make([]*Node, 3)
	errs := make([]error, 3)
	var startWG sync.WaitGroup
	for i, id := range nodeIDs {
		startWG.Add(1)
		go func(idx int, nodeID uint64) {
			defer startWG.Done()
			role := virtuallog.RoleFollower
			if nodeID == 1 {
				role = virtuallog.RolePrimary
			}
			nd, err := NewNode(ctx, NodeConfig{
				Mode:           ModeSelfHosted,
				OwnerID:        fmt.Sprintf("selfhosted-node-%d", nodeID),
				NodeID:         nodeID,
				NodeIDs:        nodeIDs,
				PartitionID:    partitionID,
				Epoch:          1,
				Role:           role,
				DataDir:        filepath.Join(baseDir, fmt.Sprintf("node-%d", nodeID)),
				HTTPAddr:       httpAddrs[nodeID],
				RaftAddr:       raftAddrs[nodeID],
				Peers:          raftAddrs,
				PeerHTTPAddrs:  peerHTTP,
				PollInterval:   5 * time.Millisecond,
				DisableWALSync: true,
			})
			nodes[idx] = nd
			errs[idx] = err
		}(i, id)
	}
	startWG.Wait()
	for i, err := range errs {
		if err != nil {
			for _, nd := range nodes {
				if nd != nil {
					_ = nd.Close(context.Background())
				}
			}
			t.Fatalf("NewNode(selfhosted %d): %v", nodeIDs[i], err)
		}
	}

	cleanup := func() {
		for _, nd := range nodes {
			if nd != nil {
				_ = nd.Close(context.Background())
			}
		}
	}
	return nodes, cleanup
}

func percentileDuration(samples []time.Duration, pct float64) time.Duration {
	if len(samples) == 0 {
		return 0
	}
	cp := append([]time.Duration(nil), samples...)
	slices.Sort(cp)
	idx := int(float64(len(cp)-1) * pct)
	if idx < 0 {
		idx = 0
	}
	if idx >= len(cp) {
		idx = len(cp) - 1
	}
	return cp[idx]
}

func TestModeSelfHosted_AdminDrainHandoffPause(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	nodes, cleanup := startSelfHostedThreeNodeCluster(t, "p-selfhosted-drain")
	defer cleanup()
	primary, standby := nodes[0], nodes[1]

	// Warm up Raft quorum + persistent TCP connections + standby tailing.
	for i := 0; i < 16; i++ {
		kvPutHTTP(t, primary.HTTPURL(), fmt.Sprintf("warm-%d", i), fmt.Sprintf("val-%d", i))
	}

	// Ensure standby has caught up before starting the continuous writer loop.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		got, st := kvGetHTTP(t, standby.HTTPURL(), "warm-15", "")
		if st == http.StatusOK && got == "val-15" {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	var (
		ackMu      sync.Mutex
		acked      = make(map[string]string)
		latMu      sync.Mutex
		drainLats  []time.Duration
		inDrain    atomic.Bool
		seq        atomic.Uint64
		writeErrs  atomic.Int64
		firstErrMu sync.Mutex
		firstErr   error
		stopCh     = make(chan struct{})
		wg         sync.WaitGroup
		curTarget  atomic.Value
	)
	curTarget.Store(primary.HTTPURL())

	client := &http.Client{Timeout: 5 * time.Second}
	putWithRedirect := func(key, val string) (time.Duration, error) {
		start := time.Now()
		for attempt := 0; attempt < 8; attempt++ {
			base := curTarget.Load().(string)
			req, err := http.NewRequestWithContext(ctx, http.MethodPut, base+"/kv/"+key, bytes.NewBufferString(val))
			if err != nil {
				return 0, err
			}
			req.Header.Set("Idempotency-Key", "sh-drain-"+key)
			resp, err := client.Do(req)
			if err != nil {
				return 0, err
			}
			rawBody, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return time.Since(start), nil
			}
			if hint := resp.Header.Get("X-TreeDB-Leader-Hint"); hint != "" {
				curTarget.Store(hint)
				continue
			}
			if resp.StatusCode == http.StatusConflict {
				curTarget.Store(standby.HTTPURL())
				time.Sleep(1 * time.Millisecond)
				continue
			}
			return 0, fmt.Errorf("PUT %s on %s: HTTP %d: %s", key, base, resp.StatusCode, string(rawBody))
		}
		return 0, fmt.Errorf("PUT %s exhausted redirect retries", key)
	}

	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for {
				select {
				case <-stopCh:
					return
				default:
				}
				n := seq.Add(1)
				k := fmt.Sprintf("k-%d-%d", id, n)
				v := fmt.Sprintf("v-%d-%d", id, n)
				lat, err := putWithRedirect(k, v)
				if err != nil {
					if writeErrs.Add(1) == 1 {
						firstErrMu.Lock()
						firstErr = err
						firstErrMu.Unlock()
					}
					return
				}
				if inDrain.Load() {
					latMu.Lock()
					drainLats = append(drainLats, lat)
					latMu.Unlock()
				}
				ackMu.Lock()
				acked[k] = v
				ackMu.Unlock()
			}
		}(w)
	}

	time.Sleep(25 * time.Millisecond)
	inDrain.Store(true)
	drainStart := time.Now()
	drainResp, err := primary.AdminDrain(ctx, AdminDrainRequest{
		TargetNodeID:   2,
		TargetNodeAddr: standby.HTTPURL(),
		LeaderHint:     standby.HTTPURL(),
	})
	drainElapsed := time.Since(drainStart)
	// Keep collecting latencies briefly right after drain returns so redirected
	// writes that spanned the handoff are included in the pause distribution.
	time.Sleep(35 * time.Millisecond)
	inDrain.Store(false)
	close(stopCh)
	wg.Wait()

	if err != nil {
		t.Fatalf("AdminDrain failed: %v", err)
	}
	if !drainResp.OK || drainResp.RemainingPrimaries != 0 {
		t.Fatalf("AdminDrain unexpected response: %+v", drainResp)
	}
	if n := writeErrs.Load(); n != 0 {
		t.Fatalf("writers saw %d errors during selfhosted AdminDrain (first=%v)", n, firstErr)
	}

	latMu.Lock()
	p50 := percentileDuration(drainLats, 0.50)
	p99 := percentileDuration(drainLats, 0.99)
	maxLat := percentileDuration(drainLats, 1.00)
	latCount := len(drainLats)
	latMu.Unlock()

	t.Logf("ModeSelfHosted AdminDrain: elapsed=%v samples=%d pause_p50=%v pause_p99=%v pause_max=%v (race=%v)",
		drainElapsed, latCount, p50, p99, maxLat, isRaceDetectorEnabled())

	// Verify zero lost writes on the newly promoted primary.
	ackMu.Lock()
	totalAcked := len(acked)
	for k, want := range acked {
		got, st := kvGetHTTP(t, standby.HTTPURL(), k, "consistency=linearizable")
		if st != http.StatusOK || got != want {
			ackMu.Unlock()
			t.Fatalf("lost write on promoted standby for %s: status=%d got=%q want=%q", k, st, got, want)
		}
	}
	ackMu.Unlock()
	if totalAcked == 0 {
		t.Fatalf("expected >0 concurrent writes during drain")
	}

	// Non-race SLA gate: AdminDrain handoff pause must stay well below 25ms.
	if !isRaceDetectorEnabled() {
		const maxAllowedPause = 25 * time.Millisecond
		if drainElapsed > maxAllowedPause {
			t.Fatalf("ModeSelfHosted AdminDrain took %v > %v SLA (pause_p99=%v, pause_max=%v)",
				drainElapsed, maxAllowedPause, p99, maxLat)
		}
		if p99 > maxAllowedPause {
			t.Fatalf("ModeSelfHosted AdminDrain writer pause p99 = %v > %v SLA (drain=%v, max=%v)",
				p99, maxAllowedPause, drainElapsed, maxLat)
		}
	}
}

func TestModeCloudHot_AdminDrainFastSuccessorElection(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	_, skURLs := startInProcessSafekeeperServers(t, 0)
	s3Dir := filepath.Join(t.TempDir(), "s3-fast-drain")

	primary, err := NewNode(ctx, NodeConfig{
		Mode:            ModeCloudHot,
		OwnerID:         "hot-primary-1",
		PartitionID:     "p-hot-fast",
		Epoch:           1,
		Role:            virtuallog.RolePrimary,
		DataDir:         filepath.Join(t.TempDir(), "node-primary"),
		HTTPAddr:        "127.0.0.1:0",
		SafekeeperAddrs: skURLs,
		S3: S3Config{
			FSDir:  s3Dir,
			Prefix: "cluster/p-hot-fast",
		},
	})
	if err != nil {
		t.Fatalf("NewNode primary: %v", err)
	}
	defer func() { _ = primary.Close(context.Background()) }()

	standby, err := NewNode(ctx, NodeConfig{
		Mode:            ModeCloudHot,
		OwnerID:         "hot-standby-2",
		PartitionID:     "p-hot-fast",
		Epoch:           1,
		Role:            virtuallog.RoleFollower,
		DataDir:         filepath.Join(t.TempDir(), "node-standby"),
		HTTPAddr:        "127.0.0.1:0",
		SafekeeperAddrs: skURLs,
		PollInterval:    5 * time.Millisecond,
		S3: S3Config{
			FSDir:  s3Dir,
			Prefix: "cluster/p-hot-fast",
		},
	})
	if err != nil {
		t.Fatalf("NewNode standby: %v", err)
	}
	defer func() { _ = standby.Close(context.Background()) }()

	for i := 0; i < 8; i++ {
		kvPutHTTP(t, primary.HTTPURL(), fmt.Sprintf("hot-init-%d", i), fmt.Sprintf("val-%d", i))
	}

	drainStart := time.Now()
	resp, err := primary.AdminDrain(ctx, AdminDrainRequest{
		TargetNodeID:   2,
		TargetNodeAddr: standby.HTTPURL(),
		LeaderHint:     standby.HTTPURL(),
	})
	drainElapsed := time.Since(drainStart)
	if err != nil {
		t.Fatalf("ModeCloudHot AdminDrain: %v", err)
	}
	if !resp.OK || resp.RemainingPrimaries != 0 {
		t.Fatalf("unexpected drain response: %+v", resp)
	}
	t.Logf("ModeCloudHot AdminDrain: elapsed=%v (race=%v)", drainElapsed, isRaceDetectorEnabled())

	got, st := kvGetHTTP(t, standby.HTTPURL(), "hot-init-7", "consistency=linearizable")
	if st != http.StatusOK || got != "val-7" {
		t.Fatalf("standby read hot-init-7: status=%d got=%q", st, got)
	}
}

func TestSafekeeperServer_OpenGroupInitialCampaignNodeID(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	skServers, _ := startInProcessSafekeeperServers(t, 0)
	peers := map[uint64]string{
		1: skServers[0].RaftAddr(),
		2: skServers[1].RaftAddr(),
		3: skServers[2].RaftAddr(),
	}

	// Open passive followers (1 and 3) first with DisableInitialCampaign=true so
	// neither wastes a vote before the designated campaigner (node 2) opens.
	for _, idx := range []int{0, 2} {
		if _, err := skServers[idx].OpenGroup(SafekeeperOpenGroupRequest{
			PartitionID:            "p-designated-campaign",
			Epoch:                  2,
			Peers:                  peers,
			NodeIDs:                []uint64{1, 2, 3},
			InitialCampaignNodeID:  2,
			DisableInitialCampaign: true,
		}); err != nil {
			t.Fatalf("OpenGroup(passive %d): %v", idx+1, err)
		}
	}

	t0 := time.Now()
	sk2, err := skServers[1].OpenGroup(SafekeeperOpenGroupRequest{
		PartitionID:           "p-designated-campaign",
		Epoch:                 2,
		Peers:                 peers,
		NodeIDs:               []uint64{1, 2, 3},
		InitialCampaignNodeID: 2,
	})
	if err != nil {
		t.Fatalf("OpenGroup(campaigner 2): %v", err)
	}
	leaderID, err := sk2.WaitLeader(ctx)
	if err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}
	// Immediately exercise LinearizableWatermark right after WaitLeader to
	// verify deferred ReadIndex completes as soon as the leader no-op commits
	// without stalling for the 200ms retry timeout.
	if _, err := sk2.LinearizableWatermark(ctx); err != nil {
		t.Fatalf("LinearizableWatermark: %v", err)
	}
	elapsed := time.Since(t0)
	t.Logf("Designated campaigner election + LinearizableWatermark: leader=%d elapsed=%v (race=%v)",
		leaderID, elapsed, isRaceDetectorEnabled())
	if leaderID != 2 {
		t.Fatalf("leaderID = %d, want 2", leaderID)
	}
	if !isRaceDetectorEnabled() && elapsed > 25*time.Millisecond {
		t.Fatalf("designated campaigner election + ReadIndex took %v > 25ms", elapsed)
	}
}

func BenchmarkModeSelfHosted_AdminDrain(b *testing.B) {
	ctx := context.Background()
	nodes, cleanup := startSelfHostedThreeNodeCluster(b, "p-bench-drain")
	defer cleanup()

	// Warm up Epoch 1 quorum and connections.
	kvPutHTTPTB(b, nodes[0].HTTPURL(), "warm", "v0")

	primaryIdx := 0
	var totalDrain time.Duration
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		standbyIdx := 1 - primaryIdx
		primary := nodes[primaryIdx]
		standby := nodes[standbyIdx]
		targetNodeID := uint64(standbyIdx + 1)

		// Perform one write on current primary so every handoff transfers real state.
		kvPutHTTPTB(b, primary.HTTPURL(), fmt.Sprintf("bench-k-%d", i), fmt.Sprintf("bench-v-%d", i))

		t0 := time.Now()
		resp, err := primary.AdminDrain(ctx, AdminDrainRequest{
			TargetNodeID:   targetNodeID,
			TargetNodeAddr: standby.HTTPURL(),
			LeaderHint:     standby.HTTPURL(),
		})
		dt := time.Since(t0)
		if err != nil {
			b.Fatalf("iter %d AdminDrain(%d -> %d): %v", i, primaryIdx+1, standbyIdx+1, err)
		}
		if !resp.OK || resp.RemainingPrimaries != 0 {
			b.Fatalf("iter %d unexpected AdminDrain resp: %+v", i, resp)
		}
		totalDrain += dt
		primaryIdx = standbyIdx
	}
	b.StopTimer()
	if b.N > 0 {
		b.ReportMetric(float64(totalDrain.Microseconds())/float64(b.N)/1000.0, "drain_ms/op")
	}
}

package controlplane_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/loglet/safekeeper"
	"github.com/tree-db/treedb-distributed/transport/tcp"
)

type metaRaftCluster struct {
	t         testing.TB
	nodeIDs   []uint64
	transport *safekeeper.MemoryTransport
	dataDirs  map[uint64]string
	httpAddrs map[uint64]string
	stores    map[uint64]*controlplane.MetaRaftStore
	mu        sync.Mutex
}

func startMemoryMetaRaftCluster(t testing.TB, count int, httpAddrs map[uint64]string, compactThreshold int64) *metaRaftCluster {
	t.Helper()
	ctx := context.Background()

	nodeIDs := make([]uint64, count)
	for i := 0; i < count; i++ {
		nodeIDs[i] = uint64(i + 1)
	}
	transport := safekeeper.NewMemoryTransport(1)
	dataDirs := make(map[uint64]string, count)
	stores := make(map[uint64]*controlplane.MetaRaftStore, count)

	c := &metaRaftCluster{
		t:         t,
		nodeIDs:   nodeIDs,
		transport: transport,
		dataDirs:  dataDirs,
		httpAddrs: httpAddrs,
		stores:    stores,
	}

	for _, id := range nodeIDs {
		dir := filepath.Join(t.TempDir(), fmt.Sprintf("node-%d", id))
		dataDirs[id] = dir
		st, err := controlplane.NewMetaRaftStore(ctx, controlplane.MetaRaftConfig{
			LocalNodeID:            id,
			NodeIDs:                nodeIDs,
			DataDir:                dir,
			Transport:              transport,
			PeerHTTPAddrs:          httpAddrs,
			TickInterval:           10 * time.Millisecond,
			ElectionTick:           6,
			HeartbeatTick:          1,
			CompactThreshold:       compactThreshold,
			DisableWALSync:         true,
			AllowNoSnapshotBackend: true,
		})
		if err != nil {
			c.closeAll()
			t.Fatalf("NewMetaRaftStore node %d: %v", id, err)
		}
		stores[id] = st
	}

	t.Cleanup(c.closeAll)
	return c
}

func (c *metaRaftCluster) closeAll() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for id, st := range c.stores {
		if st != nil {
			_ = st.Close()
			delete(c.stores, id)
		}
	}
}

func (c *metaRaftCluster) killNode(id uint64) {
	c.mu.Lock()
	st := c.stores[id]
	delete(c.stores, id)
	c.mu.Unlock()
	if st != nil {
		_ = st.Close()
	}
}

func (c *metaRaftCluster) restartNode(id uint64, compactThreshold int64) (*controlplane.MetaRaftStore, error) {
	st, err := controlplane.NewMetaRaftStore(context.Background(), controlplane.MetaRaftConfig{
		LocalNodeID:            id,
		NodeIDs:                c.nodeIDs,
		DataDir:                c.dataDirs[id],
		Transport:              c.transport,
		PeerHTTPAddrs:          c.httpAddrs,
		TickInterval:           10 * time.Millisecond,
		ElectionTick:           6,
		HeartbeatTick:          1,
		CompactThreshold:       compactThreshold,
		DisableWALSync:         true,
		AllowNoSnapshotBackend: true,
	})
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	c.stores[id] = st
	c.mu.Unlock()
	return st, nil
}

func (c *metaRaftCluster) waitLeader(timeout time.Duration, exclude ...uint64) (uint64, *controlplane.MetaRaftStore) {
	c.t.Helper()
	excluded := make(map[uint64]bool, len(exclude))
	for _, id := range exclude {
		excluded[id] = true
	}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		c.mu.Lock()
		for id, st := range c.stores {
			if st == nil || excluded[id] {
				continue
			}
			if st.IsLeader() {
				c.mu.Unlock()
				return id, st
			}
		}
		c.mu.Unlock()
		time.Sleep(15 * time.Millisecond)
	}
	c.t.Fatalf("timed out waiting for MetaRaft leader election")
	return 0, nil
}

func (c *metaRaftCluster) findFollower(leaderID uint64) (uint64, *controlplane.MetaRaftStore) {
	c.t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	for id, st := range c.stores {
		if id != leaderID && st != nil {
			return id, st
		}
	}
	c.t.Fatalf("no follower found (leader=%d)", leaderID)
	return 0, nil
}

func TestMetaRaftStore_CASAndLeaderFailover(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	cluster := startMemoryMetaRaftCluster(t, 3, nil, 0)
	leaderID, leader := cluster.waitLeader(15 * time.Second)

	// Empty store Load must return ErrNotFound.
	if st, tok, err := leader.Load(ctx); !errors.Is(err, controlplane.ErrNotFound) {
		t.Fatalf("expected ErrNotFound before bootstrap CAS, got state=%v tok=%q err=%v", st, tok, err)
	}

	// Non-leader CompareAndSwap must fail closed with ErrNotLeader.
	_, follower := cluster.findFollower(leaderID)
	if _, err := follower.CompareAndSwap(ctx, "", controlplane.NewClusterState()); !errors.Is(err, controlplane.ErrNotLeader) {
		t.Fatalf("expected ErrNotLeader on follower CAS, got %v", err)
	}

	// Competing bootstrap CompareAndSwap calls (N=8): exactly 1 winner, N-1 ErrConflict.
	const contenders = 8
	var (
		wg        sync.WaitGroup
		winners   atomic.Int64
		conflicts atomic.Int64
		winToken  atomic.Value
		winVer    atomic.Uint64
		otherErr  atomic.Value
	)
	for i := 0; i < contenders; i++ {
		idx := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			cs := controlplane.NewClusterState()
			cs.Version = uint64(idx + 1)
			cs.Nodes[fmt.Sprintf("n-%d", idx)] = &controlplane.NodeInfo{
				NodeID: fmt.Sprintf("n-%d", idx),
				AZ:     fmt.Sprintf("az-%d", idx%3),
				Role:   controlplane.NodeRoleCombined,
				Health: controlplane.NodeHealthy,
			}
			tok, err := leader.CompareAndSwap(ctx, "", cs)
			if err == nil {
				winners.Add(1)
				winToken.Store(tok)
				winVer.Store(cs.Version)
				return
			}
			if errors.Is(err, controlplane.ErrConflict) {
				conflicts.Add(1)
				return
			}
			otherErr.Store(err)
		}()
	}
	wg.Wait()

	if errVal := otherErr.Load(); errVal != nil {
		t.Fatalf("unexpected CAS error: %v", errVal)
	}
	if winners.Load() != 1 || conflicts.Load() != contenders-1 {
		t.Fatalf("competing bootstrap CAS: winners=%d conflicts=%d, want 1 and %d", winners.Load(), conflicts.Load(), contenders-1)
	}

	tok1 := winToken.Load().(string)
	if !strings.HasPrefix(tok1, "meta-term-") || !strings.Contains(tok1, "-idx-") {
		t.Fatalf("unexpected MetaRaft token format %q (want meta-term-<term>-idx-<index>)", tok1)
	}

	// Competing update CompareAndSwap calls using tok1: again 1 winner, N-1 ErrConflict.
	winners.Store(0)
	conflicts.Store(0)
	var winToken2 atomic.Value
	for i := 0; i < contenders; i++ {
		idx := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			cs := controlplane.NewClusterState()
			cs.Version = 100 + uint64(idx)
			cs.Nodes["winner-node"] = &controlplane.NodeInfo{
				NodeID: "winner-node",
				AZ:     "az-a",
				Role:   controlplane.NodeRoleCombined,
				Health: controlplane.NodeHealthy,
			}
			cs.Partitions["p-alpha"] = &controlplane.PartitionDescriptor{
				PartitionID:   "p-alpha",
				Tier:          controlplane.TierHot,
				Epoch:         1,
				PrimaryNodeID: "winner-node",
				State:         controlplane.PartitionActive,
				Version:       uint64(idx + 1),
			}
			tok, err := leader.CompareAndSwap(ctx, tok1, cs)
			if err == nil {
				winners.Add(1)
				winToken2.Store(tok)
				return
			}
			if errors.Is(err, controlplane.ErrConflict) {
				conflicts.Add(1)
				return
			}
			otherErr.Store(err)
		}()
	}
	wg.Wait()

	if errVal := otherErr.Load(); errVal != nil {
		t.Fatalf("unexpected update CAS error: %v", errVal)
	}
	if winners.Load() != 1 || conflicts.Load() != contenders-1 {
		t.Fatalf("competing update CAS: winners=%d conflicts=%d, want 1 and %d", winners.Load(), conflicts.Load(), contenders-1)
	}
	tok2 := winToken2.Load().(string)
	if tok2 == tok1 {
		t.Fatalf("expected updated token to advance: tok1=%q tok2=%q", tok1, tok2)
	}

	// Verify linearizable read from follower matches committed state.
	fState, fTok, err := follower.Load(ctx)
	if err != nil {
		t.Fatalf("follower Load: %v", err)
	}
	if fTok != tok2 || fState.Partitions["p-alpha"] == nil {
		t.Fatalf("follower Load mismatch: tok=%q (want %q) part=%v", fTok, tok2, fState.Partitions["p-alpha"])
	}

	// Kill the current leader and verify seamless re-election and intact state.
	cluster.killNode(leaderID)
	newLeaderID, newLeader := cluster.waitLeader(15*time.Second, leaderID)
	if newLeaderID == leaderID {
		t.Fatalf("expected a different leader after killing node %d", leaderID)
	}

	loaded, loadedTok, err := newLeader.Load(ctx)
	if err != nil {
		t.Fatalf("new leader Load after failover: %v", err)
	}
	if loadedTok != tok2 {
		t.Fatalf("new leader token %q != %q", loadedTok, tok2)
	}
	if loaded.Partitions["p-alpha"] == nil || loaded.Nodes["winner-node"] == nil {
		t.Fatalf("state lost across leader failover: %+v", loaded)
	}

	// Stale token on new leader MUST still return ErrConflict.
	if _, err := newLeader.CompareAndSwap(ctx, tok1, loaded); !errors.Is(err, controlplane.ErrConflict) {
		t.Fatalf("expected ErrConflict for stale token on new leader, got %v", err)
	}

	// Advance state on new leader using current token.
	loaded.Version++
	loaded.Partitions["p-beta"] = &controlplane.PartitionDescriptor{
		PartitionID:   "p-beta",
		Tier:          controlplane.TierCold,
		Epoch:         1,
		PrimaryNodeID: "winner-node",
		State:         controlplane.PartitionActive,
		Version:       1,
	}
	tok3, err := newLeader.CompareAndSwap(ctx, tok2, loaded)
	if err != nil {
		t.Fatalf("new leader CompareAndSwap: %v", err)
	}
	if tok3 == tok2 {
		t.Fatalf("expected new token after failover CAS: tok2=%q tok3=%q", tok2, tok3)
	}

	// Restart killed former leader and verify it rejoins and serves linearizable Load.
	restarted, err := cluster.restartNode(leaderID, 0)
	if err != nil {
		t.Fatalf("restartNode %d: %v", leaderID, err)
	}
	reloaded, reloadedTok, err := restarted.Load(ctx)
	if err != nil {
		t.Fatalf("restarted node Load: %v", err)
	}
	if reloadedTok != tok3 || reloaded.Partitions["p-beta"] == nil {
		t.Fatalf("restarted node missing post-failover state: tok=%q (want %q) parts=%v", reloadedTok, tok3, reloaded.Partitions)
	}
}

func TestMetaRaftStore_FiveNodeQuorumFailover(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	cluster := startMemoryMetaRaftCluster(t, 5, nil, 0)
	leader1ID, leader1 := cluster.waitLeader(15 * time.Second)

	st := controlplane.NewClusterState()
	st.Version = 1
	st.Nodes["n1"] = &controlplane.NodeInfo{NodeID: "n1", AZ: "az-1", Role: controlplane.NodeRoleCombined, Health: controlplane.NodeHealthy}
	tok1, err := leader1.CompareAndSwap(ctx, "", st)
	if err != nil {
		t.Fatalf("initial 5-node CAS: %v", err)
	}

	// Kill leader + one follower (2 of 5 dead -> 3-node majority survives).
	followerID, _ := cluster.findFollower(leader1ID)
	cluster.killNode(leader1ID)
	cluster.killNode(followerID)

	_, leader2 := cluster.waitLeader(15*time.Second, leader1ID, followerID)
	got, gotTok, err := leader2.Load(ctx)
	if err != nil {
		t.Fatalf("5-node surviving quorum Load: %v", err)
	}
	if gotTok != tok1 || got.Nodes["n1"] == nil {
		t.Fatalf("state mismatch on surviving 3/5 quorum: tok=%q state=%+v", gotTok, got)
	}

	got.Version = 2
	got.Nodes["n2"] = &controlplane.NodeInfo{NodeID: "n2", AZ: "az-2", Role: controlplane.NodeRoleCombined, Health: controlplane.NodeHealthy}
	tok2, err := leader2.CompareAndSwap(ctx, tok1, got)
	if err != nil {
		t.Fatalf("5-node surviving quorum CAS: %v", err)
	}
	if tok2 == tok1 {
		t.Fatalf("expected token to advance on surviving 3/5 quorum")
	}
}

func TestMetaRaftStore_ContractSuite(t *testing.T) {
	runMetadataStoreContractSuite(t, func(t *testing.T) controlplane.MetadataStore {
		t.Helper()
		st, err := controlplane.NewMetaRaftStore(context.Background(), controlplane.MetaRaftConfig{
			NodeIDs:                []uint64{1, 2, 3},
			DataDir:                t.TempDir(),
			TickInterval:           10 * time.Millisecond,
			ElectionTick:           6,
			HeartbeatTick:          1,
			DisableWALSync:         true,
			AllowNoSnapshotBackend: true,
		})
		if err != nil {
			t.Fatalf("NewMetaRaftStore embedded: %v", err)
		}
		t.Cleanup(func() { _ = st.Close() })
		waitCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := st.WaitLeader(waitCtx); err != nil {
			t.Fatalf("WaitLeader: %v", err)
		}
		return st
	})
}

func TestMetaRaftStore_CompactionAndRestartRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Compact every 8 entries to exercise checkpoint-carry CompactBefore thoroughly.
	cluster := startMemoryMetaRaftCluster(t, 3, nil, 8)
	leaderID, leader := cluster.waitLeader(15 * time.Second)

	// Kill one follower before writing 25 entries + compacting so it falls
	// behind the compaction watermark and must recover via checkpoint-carry.
	lagID, _ := cluster.findFollower(leaderID)
	cluster.killNode(lagID)

	var tok string
	for i := 1; i <= 25; i++ {
		st := controlplane.NewClusterState()
		st.Version = uint64(i)
		st.Nodes[fmt.Sprintf("node-%02d", i)] = &controlplane.NodeInfo{
			NodeID: fmt.Sprintf("node-%02d", i),
			AZ:     fmt.Sprintf("az-%d", i%3),
			Role:   controlplane.NodeRoleCombined,
			Health: controlplane.NodeHealthy,
		}
		var err error
		tok, err = leader.CompareAndSwap(ctx, tok, st)
		if err != nil {
			t.Fatalf("CAS %d: %v", i, err)
		}
	}
	if err := leader.Compact(ctx); err != nil {
		t.Fatalf("explicit Compact: %v", err)
	}

	// Restart lagging follower and verify it catches up across compacted prefix.
	rejoined, err := cluster.restartNode(lagID, 8)
	if err != nil {
		t.Fatalf("restartNode lagID=%d: %v", lagID, err)
	}
	got, gotTok, err := rejoined.Load(ctx)
	if err != nil {
		t.Fatalf("rejoined follower Load after compaction: %v", err)
	}
	if gotTok != tok || got.Version != 25 || got.Nodes["node-25"] == nil {
		t.Fatalf("rejoined follower state mismatch: tok=%q (want %q) ver=%d", gotTok, tok, got.Version)
	}
}

func TestControlPlaneHTTP_LeaderForwardProxyAndRedirect(t *testing.T) {
	for _, mode := range []controlplane.LeaderForwardMode{
		controlplane.LeaderForwardProxy,
		controlplane.LeaderForwardRedirect,
	} {
		t.Run(string(mode), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			// Pre-bind 3 HTTP listeners so PeerHTTPAddrs is known upfront.
			listeners := make(map[uint64]net.Listener, 3)
			httpAddrs := make(map[uint64]string, 3)
			for id := uint64(1); id <= 3; id++ {
				ln, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					t.Fatalf("listen node %d: %v", id, err)
				}
				listeners[id] = ln
				httpAddrs[id] = "http://" + ln.Addr().String()
			}

			cluster := startMemoryMetaRaftCluster(t, 3, httpAddrs, 0)
			leaderID, _ := cluster.waitLeader(15 * time.Second)

			servers := make(map[uint64]*controlplane.Server, 3)
			for id := uint64(1); id <= 3; id++ {
				ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
					Store:    cluster.stores[id],
					Executor: controlplane.NoopExecutor{},
				})
				if err != nil {
					t.Fatalf("NewController %d: %v", id, err)
				}
				srv, err := controlplane.NewServer(ctrl, controlplane.ServerConfig{
					LeaderForwardMode: mode,
				})
				if err != nil {
					t.Fatalf("NewServer %d: %v", id, err)
				}
				servers[id] = srv
				ln := listeners[id]
				errCh := make(chan error, 1)
				go func() { errCh <- srv.Serve(ln) }()
				t.Cleanup(func() {
					closeCtx, c := context.WithTimeout(context.Background(), 3*time.Second)
					defer c()
					_ = srv.Close(closeCtx)
					<-errCh
				})
			}

			followerID, followerStore := cluster.findFollower(leaderID)
			waitDeadline := time.Now().Add(3 * time.Second)
			for time.Now().Before(waitDeadline) && followerStore.LeaderURL() == "" {
				time.Sleep(5 * time.Millisecond)
			}
			followerURL := httpAddrs[followerID]
			leaderURL := httpAddrs[leaderID]

			// Wait briefly for follower to receive the leader's first heartbeat
			// so followerStore.LeaderURL() is populated before issuing the raw check.
			waitFollowerDeadline := time.Now().Add(3 * time.Second)
			for time.Now().Before(waitFollowerDeadline) && followerStore.LeaderURL() == "" {
				time.Sleep(5 * time.Millisecond)
			}

			// Raw HTTP check against follower verifies header and redirect/proxy status.
			noRedirectClient := &http.Client{
				Timeout: 5 * time.Second,
				CheckRedirect: func(*http.Request, []*http.Request) error {
					return http.ErrUseLastResponse
				},
			}
			regBody, _ := json.Marshal(controlplane.NodeInfo{
				NodeID:             "n1",
				AZ:                 "az-a",
				Addr:               "10.0.0.1:7000",
				SafekeeperAddr:     "10.0.0.1:7100",
				Role:               controlplane.NodeRoleCombined,
				CapacityPartitions: 16,
			})
			rawResp, err := noRedirectClient.Post(followerURL+"/v1/nodes/register", "application/json", bytes.NewReader(regBody))
			if err != nil {
				t.Fatalf("raw POST to follower: %v", err)
			}
			_ = rawResp.Body.Close()

			if gotHdr := rawResp.Header.Get(controlplane.HeaderLeaderURL); gotHdr != leaderURL {
				t.Fatalf("expected %s=%q, got %q", controlplane.HeaderLeaderURL, leaderURL, gotHdr)
			}
			if mode == controlplane.LeaderForwardRedirect {
				if rawResp.StatusCode != http.StatusTemporaryRedirect {
					t.Fatalf("expected 307 Temporary Redirect, got %d", rawResp.StatusCode)
				}
				if loc := rawResp.Header.Get("Location"); loc != leaderURL+"/v1/nodes/register" {
					t.Fatalf("unexpected Location header %q", loc)
				}
			} else {
				if rawResp.StatusCode != http.StatusOK {
					t.Fatalf("expected 200 OK via transparent proxy, got %d", rawResp.StatusCode)
				}
			}

			// Standard controlplane.Client pointed at the FOLLOWER works seamlessly in BOTH modes!
			client, err := controlplane.NewClient(followerURL, controlplane.ClientConfig{Timeout: 5 * time.Second})
			if err != nil {
				t.Fatalf("NewClient: %v", err)
			}
			for i, az := range []string{"az-a", "az-b", "az-c"} {
				if _, err := client.RegisterNode(ctx, controlplane.NodeInfo{
					NodeID:             fmt.Sprintf("node-%d", i+1),
					AZ:                 az,
					Addr:               fmt.Sprintf("10.0.%d.1:7000", i+1),
					SafekeeperAddr:     fmt.Sprintf("10.0.%d.1:7100", i+1),
					Role:               controlplane.NodeRoleCombined,
					CapacityPartitions: 16,
				}); err != nil {
					t.Fatalf("Client.RegisterNode via follower (%s): %v", mode, err)
				}
			}
			part, err := client.CreatePartition(ctx, "orders-1", controlplane.TierHot)
			if err != nil {
				t.Fatalf("Client.CreatePartition via follower (%s): %v", mode, err)
			}
			if part.PartitionID != "orders-1" || part.Epoch != 1 {
				t.Fatalf("unexpected partition: %+v", part)
			}
		})
	}
}

func BenchmarkMetaRaftCompareAndSwap(b *testing.B) {
	ctx := context.Background()

	// 3-node loopback TCP Meta-Raft quorum.
	nodeIDs := []uint64{1, 2, 3}
	transports := make(map[uint64]*tcp.TCPTransport, 3)
	peerAddrs := make(map[uint64]string, 3)
	for _, id := range nodeIDs {
		tr, err := tcp.NewTCPTransport(tcp.TCPConfig{
			ListenAddr: "127.0.0.1:0",
		})
		if err != nil {
			b.Fatalf("NewTCPTransport %d: %v", id, err)
		}
		transports[id] = tr
		peerAddrs[id] = tr.Addr()
	}
	b.Cleanup(func() {
		for _, tr := range transports {
			_ = tr.Close()
		}
	})
	for _, id := range nodeIDs {
		for peerID, addr := range peerAddrs {
			if peerID == id {
				continue
			}
			transports[id].AddPeer(peerID, addr)
		}
	}

	stores := make(map[uint64]*controlplane.MetaRaftStore, 3)
	for _, id := range nodeIDs {
		st, err := controlplane.NewMetaRaftStore(ctx, controlplane.MetaRaftConfig{
			LocalNodeID:            id,
			NodeIDs:                nodeIDs,
			DataDir:                filepath.Join(b.TempDir(), fmt.Sprintf("bench-node-%d", id)),
			Transport:              transports[id],
			PeerAddrs:              peerAddrs,
			TickInterval:           10 * time.Millisecond,
			ElectionTick:           6,
			HeartbeatTick:          1,
			CompactThreshold:       -1, // measure pure CAS path without periodic compaction jitter
			DisableWALSync:         true,
			AllowNoSnapshotBackend: true,
		})
		if err != nil {
			b.Fatalf("NewMetaRaftStore %d: %v", id, err)
		}
		stores[id] = st
	}
	b.Cleanup(func() {
		for _, st := range stores {
			_ = st.Close()
		}
	})

	// Wait for leader election.
	var leader *controlplane.MetaRaftStore
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, st := range stores {
			if st.IsLeader() {
				leader = st
				break
			}
		}
		if leader != nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if leader == nil {
		b.Fatalf("timed out waiting for benchmark MetaRaft leader")
	}

	state := controlplane.NewClusterState()
	state.Version = 1
	state.Nodes["n1"] = &controlplane.NodeInfo{
		NodeID: "n1", AZ: "az-a", Role: controlplane.NodeRoleCombined, Health: controlplane.NodeHealthy,
	}
	tok, err := leader.CompareAndSwap(ctx, "", state)
	if err != nil {
		b.Fatalf("bootstrap CAS: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		state.Version = uint64(i + 2)
		tok, err = leader.CompareAndSwap(ctx, tok, state)
		if err != nil {
			b.Fatalf("CAS %d: %v", i, err)
		}
	}
	b.StopTimer()
}

func TestController_MetaRaftLeaderFencingReconcileOnce(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	cluster := startMemoryMetaRaftCluster(t, 3, nil, 0)
	leaderID, leaderStore := cluster.waitLeader(15 * time.Second)
	followerID, followerStore := cluster.findFollower(leaderID)

	leaderCtrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store:    leaderStore,
		Executor: controlplane.NoopExecutor{},
	})
	if err != nil {
		t.Fatalf("NewController leader %d: %v", leaderID, err)
	}
	followerCtrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store:    followerStore,
		Executor: controlplane.NoopExecutor{},
	})
	if err != nil {
		t.Fatalf("NewController follower %d: %v", followerID, err)
	}

	// Non-leader Controller.ReconcileOnce MUST fail closed with ErrNotLeader.
	if _, err := followerCtrl.ReconcileOnce(ctx); !errors.Is(err, controlplane.ErrNotLeader) {
		t.Fatalf("expected ErrNotLeader on follower ReconcileOnce, got %v", err)
	}

	// Active leader Controller.ReconcileOnce succeeds cleanly.
	if _, err := leaderCtrl.ReconcileOnce(ctx); err != nil {
		t.Fatalf("expected leader ReconcileOnce to succeed, got %v", err)
	}
}

func TestMetaRaftHTTP_RejectsOpaqueSSRFAndNegativeHops(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Canary server representing an internal metadata endpoint that must NEVER
	// be contacted by a follower's leader proxy.
	var canaryHits atomic.Int32
	canary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		canaryHits.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("secret"))
	}))
	defer canary.Close()
	canaryHost := strings.TrimPrefix(canary.URL, "http://")

	for _, mode := range []controlplane.LeaderForwardMode{controlplane.LeaderForwardProxy, controlplane.LeaderForwardRedirect} {
		t.Run(string(mode), func(t *testing.T) {
			// Bind leader HTTP server so leaderURL is valid and reachable.
			cluster := startMemoryMetaRaftCluster(t, 3, map[uint64]string{
				1: "http://127.0.0.1:18081",
				2: "http://127.0.0.1:18082",
				3: "http://127.0.0.1:18083",
			}, 0)
			leaderID, _ := cluster.waitLeader(15 * time.Second)
			followerID, followerStore := cluster.findFollower(leaderID)
			waitDeadline := time.Now().Add(3 * time.Second)
			for time.Now().Before(waitDeadline) && followerStore.LeaderURL() == "" {
				time.Sleep(5 * time.Millisecond)
			}

			followerCtrl, err := controlplane.NewController(controlplane.ControllerConfig{
				Store:    followerStore,
				Executor: controlplane.NoopExecutor{},
			})
			if err != nil {
				t.Fatalf("follower NewController %d: %v", followerID, err)
			}
			followerSrv, err := controlplane.NewServer(followerCtrl, controlplane.ServerConfig{LeaderForwardMode: mode})
			if err != nil {
				t.Fatalf("follower NewServer: %v", err)
			}

			// 1. Opaque HTTP request target ("http:@<canary>/secret") MUST be
			// rejected with 400 and NEVER contact canary or emit an open redirect.
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, "/v1/nodes", nil)
			req.URL = &url.URL{Scheme: "http", Opaque: "@" + canaryHost + "/secret"}
			followerSrv.ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("opaque URI (%s): status=%d body=%s, want 400", mode, rec.Code, rec.Body.String())
			}
			if loc := rec.Header().Get("Location"); loc != "" {
				t.Fatalf("opaque URI (%s) leaked Location header: %q", mode, loc)
			}
			if canaryHits.Load() != 0 {
				t.Fatalf("SSRF canary contacted %d times!", canaryHits.Load())
			}

			// 2. Negative X-TreeDB-Forwarded-Hops MUST be rejected with 400.
			recNeg := httptest.NewRecorder()
			reqNeg := httptest.NewRequest(http.MethodGet, "/v1/nodes", nil)
			reqNeg.Header.Set("X-TreeDB-Forwarded-Hops", "-5")
			followerSrv.ServeHTTP(recNeg, reqNeg)
			if recNeg.Code != http.StatusBadRequest {
				t.Fatalf("negative hops (%s): status=%d body=%s, want 400", mode, recNeg.Code, recNeg.Body.String())
			}
		})
	}
	_ = ctx
}

// Regression test: MetaRaftStore must disable Safekeeper quiescence
// (QuiesceIdleTicks: -1) so surviving followers detect leader death even after
// idling longer than ElectionTick*3 ticks (which previously caused followers to
// stop ticking and never trigger re-election after leader crash).
func TestMetaRaftStore_FailoverAfterIdlePastQuiesceWindow(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	cluster := startMemoryMetaRaftCluster(t, 3, nil, 0)
	leaderID, leader := cluster.waitLeader(15 * time.Second)

	st := controlplane.NewClusterState()
	st.Version = 1
	st.Nodes["n1"] = &controlplane.NodeInfo{NodeID: "n1", AZ: "az-1", Role: controlplane.NodeRoleCombined, Health: controlplane.NodeHealthy}
	tok1, err := leader.CompareAndSwap(ctx, "", st)
	if err != nil {
		t.Fatalf("initial CAS: %v", err)
	}

	// Sleep well past the default ElectionTick*3 (6*3*10ms = 180ms) quiesce window.
	time.Sleep(400 * time.Millisecond)

	cluster.killNode(leaderID)
	_, newLeader := cluster.waitLeader(5*time.Second, leaderID)
	got, gotTok, err := newLeader.Load(ctx)
	if err != nil {
		t.Fatalf("new leader Load after idle failover: %v", err)
	}
	if gotTok != tok1 || got.Nodes["n1"] == nil {
		t.Fatalf("state mismatch after idle failover: tok=%q (want %q) state=%+v", gotTok, tok1, got)
	}
}

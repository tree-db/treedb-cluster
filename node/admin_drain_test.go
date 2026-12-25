package node

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

func postAdminJSON(t *testing.T, url string, body any, out any) (int, []byte) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal %s: %v", url, err)
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(http.MethodPost, url, reader)
	if err != nil {
		t.Fatalf("new request %s: %v", url, err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := (&http.Client{Timeout: 15 * time.Second}).Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	rawResp, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read %s response: %v", url, err)
	}
	if out != nil && resp.StatusCode == http.StatusOK {
		if err := json.Unmarshal(rawResp, out); err != nil {
			t.Fatalf("decode %s response (%s): %v", url, string(rawResp), err)
		}
	}
	return resp.StatusCode, rawResp
}

func TestNodeAdmin_GracefulDrainZeroLostWrites(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	skServers, skURLs := startInProcessSafekeeperServers(t, 0)
	s3Dir := filepath.Join(t.TempDir(), "s3")

	primary, err := NewNode(ctx, NodeConfig{
		Mode:            ModeCloudHot,
		OwnerID:         "primary-1",
		PartitionID:     "p-drain",
		Epoch:           1,
		Role:            virtuallog.RolePrimary,
		DataDir:         filepath.Join(t.TempDir(), "node-primary"),
		HTTPAddr:        "127.0.0.1:0",
		SafekeeperAddrs: skURLs,
		S3: S3Config{
			FSDir:  s3Dir,
			Prefix: "cluster/p-drain",
		},
	})
	if err != nil {
		t.Fatalf("NewNode primary: %v", err)
	}
	defer func() { _ = primary.Close(context.Background()) }()

	standby, err := NewNode(ctx, NodeConfig{
		Mode:            ModeCloudHot,
		OwnerID:         "standby-2",
		PartitionID:     "p-drain",
		Epoch:           1,
		Role:            virtuallog.RoleFollower,
		DataDir:         filepath.Join(t.TempDir(), "node-standby"),
		HTTPAddr:        "127.0.0.1:0",
		SafekeeperAddrs: skURLs,
		PollInterval:    5 * time.Millisecond,
		S3: S3Config{
			FSDir:  s3Dir,
			Prefix: "cluster/p-drain",
		},
	})
	if err != nil {
		t.Fatalf("NewNode standby: %v", err)
	}
	defer func() { _ = standby.Close(context.Background()) }()

	// Seed initial writes so Raft quorum and standby tailing are active.
	for i := 0; i < 8; i++ {
		kvPutHTTP(t, primary.HTTPURL(), fmt.Sprintf("init-%d", i), fmt.Sprintf("val-%d", i))
	}

	// 1. Exercise POST /admin/transfer-leader and POST /v1/admin/transfer-leader on Node.
	var tlResp AdminTransferLeaderResponse
	code, raw := postAdminJSON(t, primary.HTTPURL()+"/admin/transfer-leader", AdminTransferLeaderRequest{
		PartitionID:  "p-drain",
		TargetNodeID: 2,
	}, &tlResp)
	if code != http.StatusOK || !tlResp.OK || tlResp.TargetNodeID != 2 {
		t.Fatalf("POST /admin/transfer-leader: status=%d resp=%+v raw=%s", code, tlResp, string(raw))
	}

	var tlRespV1 AdminTransferLeaderResponse
	code, raw = postAdminJSON(t, primary.HTTPURL()+"/v1/admin/transfer-leader", AdminTransferLeaderRequest{
		PartitionID:  "p-drain",
		TargetNodeID: 3,
	}, &tlRespV1)
	if code != http.StatusOK || !tlRespV1.OK || tlRespV1.TargetNodeID != 3 {
		t.Fatalf("POST /v1/admin/transfer-leader: status=%d resp=%+v raw=%s", code, tlRespV1, string(raw))
	}

	// 2. Exercise POST /admin/transfer-leader and POST /admin/drain on SafekeeperServer.
	// Move leadership to safekeeper 1, then drain safekeeper 1 via POST /admin/drain.
	var skTLResp AdminTransferLeaderResponse
	code, raw = postAdminJSON(t, skURLs[0]+"/v1/admin/transfer-leader", AdminTransferLeaderRequest{
		PartitionID:  "p-drain",
		Epoch:        1,
		TargetNodeID: 1,
	}, &skTLResp)
	if code != http.StatusOK || !skTLResp.OK || skTLResp.LeaderID != 1 {
		t.Fatalf("Safekeeper /v1/admin/transfer-leader -> 1: status=%d resp=%+v raw=%s", code, skTLResp, string(raw))
	}

	var skDrainResp AdminDrainResponse
	code, raw = postAdminJSON(t, skURLs[0]+"/admin/drain", nil, &skDrainResp)
	if code != http.StatusOK || !skDrainResp.OK || skDrainResp.RemainingPrimaries != 0 {
		t.Fatalf("Safekeeper /admin/drain: status=%d resp=%+v raw=%s", code, skDrainResp, string(raw))
	}
	if sk, err := skServers[0].getExistingLoglet("p-drain", 1); err == nil && sk.LeaderID() == 1 {
		t.Fatalf("Safekeeper 1 still holds leadership after /admin/drain")
	}

	// 3. Run continuous KV writers that follow X-TreeDB-Leader-Hint on 409 not_leader
	// while draining the Primary Node via POST /admin/drain!
	var (
		ackMu      sync.Mutex
		acked      = make(map[string]string)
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
	putWithRedirect := func(key, val string) error {
		for attempt := 0; attempt < 6; attempt++ {
			base := curTarget.Load().(string)
			req, err := http.NewRequestWithContext(ctx, http.MethodPut, base+"/kv/"+key, bytes.NewBufferString(val))
			if err != nil {
				return err
			}
			req.Header.Set("Idempotency-Key", "drain-idem-"+key)
			resp, err := client.Do(req)
			if err != nil {
				return err
			}
			rawBody, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
			// Follow leader hint / epoch sealed transition cleanly to the new primary.
			if hint := resp.Header.Get("X-TreeDB-Leader-Hint"); hint != "" {
				curTarget.Store(hint)
				continue
			}
			if resp.StatusCode == http.StatusConflict {
				curTarget.Store(standby.HTTPURL())
				time.Sleep(2 * time.Millisecond)
				continue
			}
			return fmt.Errorf("PUT %s on %s: HTTP %d: %s", key, base, resp.StatusCode, string(rawBody))
		}
		return fmt.Errorf("PUT %s exhausted redirect retries", key)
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
				if err := putWithRedirect(k, v); err != nil {
					if writeErrs.Add(1) == 1 {
						firstErrMu.Lock()
						firstErr = err
						firstErrMu.Unlock()
					}
					return
				}
				ackMu.Lock()
				acked[k] = v
				ackMu.Unlock()
			}
		}(w)
	}

	time.Sleep(20 * time.Millisecond)

	// Drain Primary -> Standby via POST /admin/drain.
	var drainResp AdminDrainResponse
	code, raw = postAdminJSON(t, primary.HTTPURL()+"/admin/drain", AdminDrainRequest{
		TargetNodeID:   2,
		TargetNodeAddr: standby.HTTPURL(),
		LeaderHint:     standby.HTTPURL(),
	}, &drainResp)
	if code != http.StatusOK || !drainResp.OK || drainResp.RemainingPrimaries != 0 {
		close(stopCh)
		wg.Wait()
		t.Fatalf("POST /admin/drain: status=%d resp=%+v raw=%s", code, drainResp, string(raw))
	}
	if len(drainResp.DrainedPartitions) != 1 || drainResp.DrainedPartitions[0].PartitionID != "p-drain" {
		close(stopCh)
		wg.Wait()
		t.Fatalf("unexpected DrainedPartitions: %+v", drainResp.DrainedPartitions)
	}

	// Keep writing for a short window on the newly promoted primary.
	time.Sleep(40 * time.Millisecond)
	close(stopCh)
	wg.Wait()

	if n := writeErrs.Load(); n != 0 {
		t.Fatalf("writers saw %d errors during graceful drain (first=%v), want 0", n, firstErr)
	}

	// Verify old primary now has 0 primary partitions and returns 409 not_leader + X-TreeDB-Leader-Hint.
	if primary.Host().Role() != virtuallog.RoleFollower {
		t.Fatalf("old primary role = %s, want follower", primary.Host().Role())
	}
	if standby.Host().Role() != virtuallog.RolePrimary {
		t.Fatalf("new primary role = %s, want primary", standby.Host().Role())
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPut, primary.HTTPURL()+"/kv/after-drain", bytes.NewBufferString("nope"))
	if err != nil {
		t.Fatalf("new PUT request: %v", err)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("PUT after drain: %v", err)
	}
	rawErr, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("PUT to drained primary: status=%d body=%s, want 409", resp.StatusCode, string(rawErr))
	}
	if gotHint := resp.Header.Get("X-TreeDB-Leader-Hint"); gotHint != standby.HTTPURL() {
		t.Fatalf("X-TreeDB-Leader-Hint = %q, want %q", gotHint, standby.HTTPURL())
	}
	var apiErr apiErrorResponse
	if err := json.Unmarshal(rawErr, &apiErr); err != nil || apiErr.Code != errCodeNotLeader || apiErr.LeaderHint != standby.HTTPURL() {
		t.Fatalf("unexpected drained primary error payload: %s", string(rawErr))
	}

	// Idempotent second drain on old primary returns 200 OK with 0 remaining primaries.
	var secondDrain AdminDrainResponse
	code, raw = postAdminJSON(t, primary.HTTPURL()+"/v1/admin/drain", nil, &secondDrain)
	if code != http.StatusOK || !secondDrain.OK || secondDrain.RemainingPrimaries != 0 {
		t.Fatalf("idempotent second /v1/admin/drain: status=%d resp=%+v raw=%s", code, secondDrain, string(raw))
	}

	// Verify 100% of initial + concurrent acknowledged writes are linearly readable on the new primary!
	for i := 0; i < 8; i++ {
		k := fmt.Sprintf("init-%d", i)
		want := fmt.Sprintf("val-%d", i)
		got, st := kvGetHTTP(t, standby.HTTPURL(), k, "consistency=linearizable")
		if st != http.StatusOK || got != want {
			t.Fatalf("new primary GET %s: status=%d got=%q want=%q", k, st, got, want)
		}
	}
	ackMu.Lock()
	defer ackMu.Unlock()
	if len(acked) == 0 {
		t.Fatalf("expected >0 concurrent writes during drain")
	}
	for k, want := range acked {
		got, st := kvGetHTTP(t, standby.HTTPURL(), k, "consistency=linearizable")
		if st != http.StatusOK || got != want {
			t.Fatalf("lost write on new primary for %s: status=%d got=%q want=%q", k, st, got, want)
		}
	}
	t.Logf("Graceful drain completed with 0 lost writes across %d concurrent + 8 seed writes", len(acked))
}

func TestNodeAdmin_V1DrainMultiplePrimaryPartitions(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	_, skURLs := startInProcessSafekeeperServers(t, 0)
	s3Dir := filepath.Join(t.TempDir(), "s3-multi")

	nodeA, err := NewNode(ctx, NodeConfig{
		Mode:               ModeCloudHot,
		OwnerID:            "dyn-node-a",
		ControlPlaneNodeID: "node-a",
		ControlPlaneURL:    "http://127.0.0.1:1", // unused when TargetNodeAddr is explicit; enables dynamic multi-partition mode
		DataDir:            filepath.Join(t.TempDir(), "node-a"),
		HTTPAddr:           "127.0.0.1:0",
		S3: S3Config{
			FSDir:  s3Dir,
			Prefix: "dyn",
		},
	})
	if err != nil {
		t.Fatalf("NewNode nodeA: %v", err)
	}
	defer func() { _ = nodeA.Close(context.Background()) }()

	nodeB, err := NewNode(ctx, NodeConfig{
		Mode:               ModeCloudHot,
		OwnerID:            "dyn-node-b",
		ControlPlaneNodeID: "node-b",
		ControlPlaneURL:    "http://127.0.0.1:1",
		DataDir:            filepath.Join(t.TempDir(), "node-b"),
		HTTPAddr:           "127.0.0.1:0",
		PollInterval:       5 * time.Millisecond,
		S3: S3Config{
			FSDir:  s3Dir,
			Prefix: "dyn",
		},
	})
	if err != nil {
		t.Fatalf("NewNode nodeB: %v", err)
	}
	defer func() { _ = nodeB.Close(context.Background()) }()

	parts := []string{"p-multi-1", "p-multi-2"}
	for _, pid := range parts {
		if _, err := nodeA.AdminMount(ctx, AdminMountRequest{
			PartitionID:     pid,
			Epoch:           1,
			Tier:            controlplane.TierHot,
			Role:            virtuallog.RolePrimary,
			SafekeeperAddrs: skURLs,
		}); err != nil {
			t.Fatalf("nodeA AdminMount %s: %v", pid, err)
		}
		if _, err := nodeB.AdminMount(ctx, AdminMountRequest{
			PartitionID:     pid,
			Epoch:           1,
			Tier:            controlplane.TierHot,
			Role:            virtuallog.RoleFollower,
			SafekeeperAddrs: skURLs,
		}); err != nil {
			t.Fatalf("nodeB AdminMount %s: %v", pid, err)
		}
		mp := nodeA.getPartition(pid)
		payload, err := encodeKVCommand(kvOpPut, "k-"+pid, []byte("v-"+pid))
		if err != nil {
			t.Fatalf("encodeKVCommand: %v", err)
		}
		if _, err := mp.host.Propose(ctx, "idem-"+pid, payload, nil); err != nil {
			t.Fatalf("Propose %s: %v", pid, err)
		}
	}

	// Drain ALL primary partitions off nodeA onto nodeB via POST /v1/admin/drain.
	var drainResp AdminDrainResponse
	code, raw := postAdminJSON(t, nodeA.HTTPURL()+"/v1/admin/drain", AdminDrainRequest{
		TargetNodeAddr: nodeB.HTTPURL(),
		TargetNodeID:   2,
	}, &drainResp)
	if code != http.StatusOK || !drainResp.OK || drainResp.RemainingPrimaries != 0 {
		t.Fatalf("POST /v1/admin/drain: status=%d resp=%+v raw=%s", code, drainResp, string(raw))
	}
	if len(drainResp.DrainedPartitions) != len(parts) {
		t.Fatalf("DrainedPartitions count = %d, want %d", len(drainResp.DrainedPartitions), len(parts))
	}

	// Verify 0 primary partitions remain on nodeA and both are now Primary on nodeB with intact data.
	if rem := nodeA.countLocalPrimaryPartitions(); rem != 0 {
		t.Fatalf("nodeA still has %d primary partitions, want 0", rem)
	}
	for _, pid := range parts {
		mpB := nodeB.getPartition(pid)
		if mpB == nil || mpB.host.Role() != virtuallog.RolePrimary {
			t.Fatalf("nodeB partition %s not promoted to primary", pid)
		}
		var readResp JepsenReadResponse
		status, rawRead := postAdminJSON(t, nodeB.HTTPURL()+"/v1/kv/read", JepsenReadRequest{
			PartitionID: pid,
			Key:         "k-" + pid,
			Consistency: "linearizable",
		}, &readResp)
		if status != http.StatusOK || !readResp.Found || readResp.Value != "v-"+pid {
			t.Fatalf("nodeB linearizable read %s: status=%d resp=%+v raw=%s", pid, status, readResp, string(rawRead))
		}
	}
}

func TestSafekeeperServer_AdminDrainFallbackOverDeadPeerAndAuth(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Boot 3-node Safekeeper cluster with AdminBearerToken enabled.
	const adminTok = "secret-drain-token"
	nodeIDs := []uint64{1, 2, 3}
	sks := make([]*SafekeeperServer, 3)
	for i, id := range nodeIDs {
		srv, err := NewSafekeeperServer(SafekeeperServerConfig{
			NodeID:           id,
			HTTPAddr:         "127.0.0.1:0",
			RaftAddr:         "127.0.0.1:0",
			DataDir:          filepath.Join(t.TempDir(), fmt.Sprintf("sk-%d", id)),
			NodeIDs:          nodeIDs,
			AdminBearerToken: adminTok,
			DisableWALSync:   true,
		})
		if err != nil {
			t.Fatalf("NewSafekeeperServer %d: %v", id, err)
		}
		sks[i] = srv
	}
	t.Cleanup(func() {
		for _, srv := range sks {
			if srv != nil {
				_ = srv.Close(context.Background())
			}
		}
	})
	for _, srv := range sks {
		srv.metaMu.Lock()
		for _, peer := range sks {
			id, addr := peer.cfg.NodeID, peer.RaftAddr()
			srv.cfg.Peers[id] = addr
			if peer != srv {
				srv.transport.AddPeer(id, addr)
			}
		}
		srv.metaMu.Unlock()
	}
	for _, srv := range sks {
		if _, err := srv.getOrCreateLoglet("p-sk-drain", 1); err != nil {
			t.Fatalf("getOrCreateLoglet sk %d: %v", srv.cfg.NodeID, err)
		}
	}

	// Wait for initial Raft leader.
	var leaderSK *SafekeeperServer
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, srv := range sks {
			lg, err := srv.getOrCreateLoglet("p-sk-drain", 1)
			if err == nil && lg.LeaderID() == srv.cfg.NodeID {
				leaderSK = srv
				break
			}
		}
		if leaderSK != nil {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if leaderSK == nil {
		t.Fatalf("timed out waiting for safekeeper leader")
	}

	// Verify AdminBearerToken is enforced (401 without token).
	reqUnauth, _ := http.NewRequestWithContext(ctx, http.MethodPost, leaderSK.HTTPURL()+"/admin/drain", bytes.NewReader([]byte(`{}`)))
	respUnauth, err := http.DefaultClient.Do(reqUnauth)
	if err != nil {
		t.Fatalf("unauth drain request: %v", err)
	}
	_ = respUnauth.Body.Close()
	if respUnauth.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauth /admin/drain status=%d, want 401", respUnauth.StatusCode)
	}

	// Kill the FIRST non-leader candidate peer so AdminDrain MUST time out that
	// dead candidate and fall back to the remaining healthy voter!
	deadIdx := -1
	var healthyID uint64
	for i, srv := range sks {
		if srv.cfg.NodeID == leaderSK.cfg.NodeID {
			continue
		}
		if deadIdx == -1 {
			deadIdx = i
		} else {
			healthyID = srv.cfg.NodeID
		}
	}
	_ = sks[deadIdx].Close(context.Background())
	sks[deadIdx] = nil

	// Issue authenticated POST /admin/drain on leaderSK with a 5s timeout.
	reqDrain, _ := http.NewRequestWithContext(ctx, http.MethodPost, leaderSK.HTTPURL()+"/admin/drain", bytes.NewReader([]byte(`{"timeout_ms":5000}`)))
	reqDrain.Header.Set("Authorization", "Bearer "+adminTok)
	reqDrain.Header.Set("Content-Type", "application/json")
	respDrain, err := http.DefaultClient.Do(reqDrain)
	if err != nil {
		t.Fatalf("auth drain request: %v", err)
	}
	rawBody, _ := io.ReadAll(respDrain.Body)
	_ = respDrain.Body.Close()
	if respDrain.StatusCode != http.StatusOK {
		t.Fatalf("auth /admin/drain with dead first peer failed: status=%d body=%s", respDrain.StatusCode, string(rawBody))
	}
	var drainResp AdminDrainResponse
	if err := json.Unmarshal(rawBody, &drainResp); err != nil {
		t.Fatalf("unmarshal drainResp: %v (raw=%s)", err, string(rawBody))
	}
	if !drainResp.OK || drainResp.RemainingPrimaries != 0 || len(drainResp.DrainedPartitions) != 1 || drainResp.DrainedPartitions[0].TargetNodeID != healthyID {
		t.Fatalf("unexpected drainResp after fallback to healthy peer %d: %+v", healthyID, drainResp)
	}
}

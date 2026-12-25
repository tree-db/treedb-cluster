package node

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/loglet/safekeeper"
)

func postSafekeeperAdminJSON(t *testing.T, url, bearer string, body any) (*http.Response, []byte) {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("marshal body: %v", err)
	}
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	var buf bytes.Buffer
	_, _ = buf.ReadFrom(resp.Body)
	return resp, buf.Bytes()
}

// TestSafekeeperServer_LearnerEndpoints verifies:
//  1. /v1/safekeeper/add-learner and /v1/safekeeper/promote-learner enforce
//     admin bearer auth and request validation.
//  2. PromoteLearner returns 404 for unknown node IDs and 409 (learner_lagging)
//     while a learner is offline/behind, then 200 once caught up.
//  3. RemoteClusterExecutor.ReplaceSafekeeper executes two-phase
//     add-learner -> promote-learner -> remove-node against live
//     SafekeeperServer instances with bearer auth.
func TestSafekeeperServer_LearnerEndpoints(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const (
		partID     = "p-learner-http"
		epoch      = uint64(1)
		adminToken = "secret-learner-token"
	)

	startSK := func(nodeID uint64, dataDir string, join bool) *SafekeeperServer {
		t.Helper()
		srv, err := NewSafekeeperServer(SafekeeperServerConfig{
			NodeID:           nodeID,
			DataDir:          dataDir,
			RaftAddr:         "127.0.0.1:0",
			HTTPAddr:         "127.0.0.1:0",
			Join:             join,
			AdminBearerToken: adminToken,
			DisableWALSync:   true,
			TickInterval:     10 * time.Millisecond,
			ElectionTick:     5,
			HeartbeatTick:    1,
		})
		if err != nil {
			t.Fatalf("NewSafekeeperServer(%d): %v", nodeID, err)
		}
		return srv
	}

	dir1 := filepath.Join(t.TempDir(), "sk1")
	dir2 := filepath.Join(t.TempDir(), "sk2")
	dir3 := filepath.Join(t.TempDir(), "sk3")
	dir4 := filepath.Join(t.TempDir(), "sk4")

	sk1 := startSK(1, dir1, false)
	defer func() { _ = sk1.Close(ctx) }()
	sk2 := startSK(2, dir2, false)
	defer func() { _ = sk2.Close(ctx) }()
	sk3 := startSK(3, dir3, false)
	defer func() {
		if sk3 != nil {
			_ = sk3.Close(ctx)
		}
	}()
	sk4 := startSK(4, dir4, true)
	defer func() { _ = sk4.Close(ctx) }()

	peers123 := map[uint64]string{
		1: sk1.RaftAddr(),
		2: sk2.RaftAddr(),
		3: sk3.RaftAddr(),
	}
	joinFalse := false
	for _, s := range []*SafekeeperServer{sk1, sk2, sk3} {
		if _, err := s.OpenGroup(SafekeeperOpenGroupRequest{
			PartitionID: partID,
			Epoch:       epoch,
			Peers:       peers123,
			NodeIDs:     []uint64{1, 2, 3},
			Join:        &joinFalse,
		}); err != nil {
			t.Fatalf("OpenGroup(%d): %v", s.cfg.NodeID, err)
		}
	}

	// Wait for initial leader election.
	lg1, err := sk1.getExistingLoglet(partID, epoch)
	if err != nil {
		t.Fatalf("getExistingLoglet(1): %v", err)
	}
	if _, err := lg1.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}

	// 1. Auth guard: missing bearer token MUST return 401 on both new endpoints.
	resp, _ := postSafekeeperAdminJSON(t, sk1.HTTPURL()+"/v1/safekeeper/add-learner", "", SafekeeperAddLearnerRequest{
		PartitionID: partID, Epoch: epoch, NodeID: 4, Addr: sk4.RaftAddr(),
	})
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("POST /add-learner without auth = %d, want 401", resp.StatusCode)
	}
	resp, _ = postSafekeeperAdminJSON(t, sk1.HTTPURL()+"/v1/safekeeper/promote-learner", "", SafekeeperPromoteLearnerRequest{
		PartitionID: partID, Epoch: epoch, NodeID: 4,
	})
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("POST /promote-learner without auth = %d, want 401", resp.StatusCode)
	}

	// 2. PromoteLearner on non-member MUST return 404 not_found.
	resp, body := postSafekeeperAdminJSON(t, sk1.HTTPURL()+"/v1/safekeeper/promote-learner", adminToken, SafekeeperPromoteLearnerRequest{
		PartitionID: partID, Epoch: epoch, NodeID: 99,
	})
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("POST /promote-learner(99) = %d (%s), want 404", resp.StatusCode, string(body))
	}

	// 3. AddLearner for an offline/unopened node 5 -> succeeds, then PromoteLearner returns 409 learner_lagging!
	resp, body = postSafekeeperAdminJSON(t, sk1.HTTPURL()+"/v1/safekeeper/add-learner", adminToken, SafekeeperAddLearnerRequest{
		PartitionID: partID, Epoch: epoch, NodeID: 5, Addr: "127.0.0.1:1",
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /add-learner(5) = %d (%s), want 200", resp.StatusCode, string(body))
	}
	resp, body = postSafekeeperAdminJSON(t, sk1.HTTPURL()+"/v1/safekeeper/promote-learner", adminToken, SafekeeperPromoteLearnerRequest{
		PartitionID: partID, Epoch: epoch, NodeID: 5,
	})
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("POST /promote-learner(5 offline) = %d (%s), want 409", resp.StatusCode, string(body))
	}
	var errResp apiErrorResponse
	if err := json.Unmarshal(body, &errResp); err != nil || errResp.Code != errCodeLearnerLagging {
		t.Fatalf("expected code=%q, got body=%s", errCodeLearnerLagging, string(body))
	}
	// Clean up offline learner 5.
	resp, body = postSafekeeperAdminJSON(t, sk1.HTTPURL()+"/v1/safekeeper/remove-node", adminToken, SafekeeperRemoveNodeRequest{
		PartitionID: partID, Epoch: epoch, NodeID: 5,
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /remove-node(5) = %d (%s), want 200", resp.StatusCode, string(body))
	}

	// 4. End-to-end RemoteClusterExecutor.ReplaceSafekeeper(sk-3 -> sk-4):
	// Stop sk-3, configure ClusterState, and verify ReplaceSafekeeper succeeds
	// via /v1/safekeeper/add-learner -> /v1/safekeeper/promote-learner -> /remove-node!
	_ = sk3.Close(ctx)
	sk3 = nil

	store := controlplane.NewMemoryStore()
	st := controlplane.NewClusterState()
	st.Nodes["sk-1"] = &controlplane.NodeInfo{NodeID: "sk-1", AZ: "az-1", Addr: sk1.HTTPURL(), SafekeeperAddr: sk1.RaftAddr(), Role: controlplane.NodeRoleSafekeeper, Health: controlplane.NodeHealthy}
	st.Nodes["sk-2"] = &controlplane.NodeInfo{NodeID: "sk-2", AZ: "az-2", Addr: sk2.HTTPURL(), SafekeeperAddr: sk2.RaftAddr(), Role: controlplane.NodeRoleSafekeeper, Health: controlplane.NodeHealthy}
	st.Nodes["sk-3"] = &controlplane.NodeInfo{NodeID: "sk-3", AZ: "az-3", Addr: "http://127.0.0.1:1", SafekeeperAddr: peers123[3], Role: controlplane.NodeRoleSafekeeper, Health: controlplane.NodeDead}
	st.Nodes["sk-4"] = &controlplane.NodeInfo{NodeID: "sk-4", AZ: "az-3", Addr: sk4.HTTPURL(), SafekeeperAddr: sk4.RaftAddr(), Role: controlplane.NodeRoleSafekeeper, Health: controlplane.NodeHealthy}
	if _, err := store.CompareAndSwap(ctx, "", st); err != nil {
		t.Fatalf("seed store: %v", err)
	}

	// Instrument HTTP transport to assert that RemoteClusterExecutor actually
	// calls /v1/safekeeper/add-learner and /v1/safekeeper/promote-learner (not add-voter!).
	var (
		mu         sync.Mutex
		calledPath []string
	)
	baseClient := newBoundedHTTPClient(defaultExecutorDialTimeout, 10*time.Second)
	origRT := baseClient.Transport
	baseClient.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		mu.Lock()
		calledPath = append(calledPath, req.URL.Path)
		mu.Unlock()
		return origRT.RoundTrip(req)
	})

	exec, err := NewRemoteClusterExecutor(RemoteClusterExecutorConfig{
		Store:                store,
		SafekeeperAdminToken: adminToken,
		HTTPClient:           baseClient,
	})
	if err != nil {
		t.Fatalf("NewRemoteClusterExecutor: %v", err)
	}
	part := &controlplane.PartitionDescriptor{
		PartitionID:       partID,
		Tier:              controlplane.TierHot,
		Epoch:             epoch,
		SafekeeperNodeIDs: []string{"sk-1", "sk-2", "sk-3"},
	}

	if err := exec.ReplaceSafekeeper(ctx, part, "sk-3", "sk-4"); err != nil {
		t.Fatalf("ReplaceSafekeeper(sk-3 -> sk-4): %v", err)
	}

	mu.Lock()
	var sawAddLearner, sawPromoteLearner, sawRemoveNode, sawAddVoter bool
	for _, p := range calledPath {
		switch p {
		case "/v1/safekeeper/add-learner":
			sawAddLearner = true
		case "/v1/safekeeper/promote-learner":
			sawPromoteLearner = true
		case "/v1/safekeeper/remove-node":
			sawRemoveNode = true
		case "/v1/safekeeper/add-voter":
			sawAddVoter = true
		}
	}
	mu.Unlock()
	if !sawAddLearner || !sawPromoteLearner || !sawRemoveNode || sawAddVoter {
		t.Fatalf("unexpected RPC sequence: add-learner=%v promote-learner=%v remove-node=%v add-voter=%v (paths=%v)",
			sawAddLearner, sawPromoteLearner, sawRemoveNode, sawAddVoter, calledPath)
	}

	// Verify live membership is now {1, 2, 4} all voters.
	members, err := lg1.Members(ctx)
	if err != nil {
		t.Fatalf("final Members: %v", err)
	}
	want := []safekeeper.Member{
		{ID: 1, Addr: sk1.RaftAddr(), IsLearner: false},
		{ID: 2, Addr: sk2.RaftAddr(), IsLearner: false},
		{ID: 4, Addr: sk4.RaftAddr(), IsLearner: false},
	}
	if len(members) != len(want) {
		t.Fatalf("final Members = %+v, want %+v", members, want)
	}
	for i := range want {
		if members[i] != want[i] {
			t.Fatalf("final Members[%d] = %+v, want %+v", i, members[i], want[i])
		}
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

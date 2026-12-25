package node

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tree-db/treedb-distributed/controlplane"
)

var (
	cpBinOnce            sync.Once
	builtControlPlaneBin string
	e2eBinDir            string
	cpBinErr             error
)

func cleanupE2EBinDir() {
	if e2eBinDir != "" {
		_ = os.RemoveAll(e2eBinDir)
	}
}

func ensureTrack2CBinaries(t *testing.T) (cpBin, nodeBin, skBin string) {
	t.Helper()
	cpBinOnce.Do(func() {
		dir, err := os.MkdirTemp("", "treedb-cluster-2c-bins-*")
		if err != nil {
			cpBinErr = err
			return
		}
		e2eBinDir = dir
		builtControlPlaneBin = filepath.Join(dir, "treedb-controlplane")
		if err := buildBinary(builtControlPlaneBin, "../cmd/treedb-controlplane"); err != nil {
			cpBinErr = fmt.Errorf("build treedb-controlplane: %w", err)
			return
		}
		if builtNodeBin == "" {
			builtNodeBin = filepath.Join(dir, "treedb-node")
			if err := buildBinary(builtNodeBin, "../cmd/treedb-node"); err != nil {
				cpBinErr = fmt.Errorf("build treedb-node: %w", err)
				return
			}
		}
		if builtSafekeeperBin == "" {
			builtSafekeeperBin = filepath.Join(dir, "treedb-safekeeper")
			if err := buildBinary(builtSafekeeperBin, "../cmd/treedb-safekeeper"); err != nil {
				cpBinErr = fmt.Errorf("build treedb-safekeeper: %w", err)
				return
			}
		}
	})
	if cpBinErr != nil {
		t.Fatalf("ensure Track 2C binaries: %v", cpBinErr)
	}
	return builtControlPlaneBin, builtNodeBin, builtSafekeeperBin
}

func waitV1Healthy(t *testing.T, baseURL string, proc *managedProcess, timeout time.Duration) {
	t.Helper()
	if _, err := waitProcessHealthyErr(context.Background(), baseURL, "/v1/health", proc, timeout); err != nil {
		t.Fatal(err)
	}
}

func waitControlPlaneNodesHealthy(t *testing.T, cpClient *controlplane.Client, expectedIDs []string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		nodes, err := cpClient.ListNodes(ctx)
		cancel()
		if err == nil {
			byID := make(map[string]*controlplane.NodeInfo, len(nodes))
			for _, nd := range nodes {
				if nd != nil {
					byID[nd.NodeID] = nd
				}
			}
			allOK := true
			for _, id := range expectedIDs {
				nd := byID[id]
				if nd == nil || nd.Health != controlplane.NodeHealthy {
					allOK = false
					break
				}
			}
			if allOK {
				return
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	nodes, _ := cpClient.ListNodes(ctx)
	cancel()
	t.Fatalf("nodes %v did not all become healthy in controlplane within %s (current=%+v)", expectedIDs, timeout, nodes)
}

func waitControlPlaneSafekeepersHealthyAtAddrs(t *testing.T, cpClient *controlplane.Client, expectedIDs, expectedRaftAddrs, expectedAdminAddrs []string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		nodes, err := cpClient.ListNodes(ctx)
		cancel()
		if err == nil {
			byID := make(map[string]*controlplane.NodeInfo, len(nodes))
			for _, nd := range nodes {
				if nd != nil {
					byID[nd.NodeID] = nd
				}
			}
			allOK := true
			for i, id := range expectedIDs {
				nd := byID[id]
				if nd == nil ||
					nd.Health != controlplane.NodeHealthy ||
					nd.Addr != "http://"+expectedAdminAddrs[i] ||
					nd.SafekeeperAddr != expectedRaftAddrs[i] {
					allOK = false
					break
				}
			}
			if allOK {
				return
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	nodes, _ := cpClient.ListNodes(ctx)
	cancel()
	t.Fatalf("safekeepers %v did not become healthy at raft=%v admin=%v in controlplane within %s (current=%+v)", expectedIDs, expectedRaftAddrs, expectedAdminAddrs, timeout, nodes)
}

// The healthy-node snapshot is advisory. Reconciliation can mark a node
// suspect before placement, and heartbeat writes can exhaust the metadata
// CAS loop. Only these explicit pre-commit failures are safe to reissue.
// A mount failure, for example, leaves the partition committed.
func createInitialHotPartition(ctx context.Context, client *controlplane.Client, id string) (*controlplane.PartitionDescriptor, error) {
	const maxAttempts = 3
	for attempt := 1; ; attempt++ {
		part, err := client.CreatePartition(ctx, id, controlplane.TierHot)
		api, ok := err.(*controlplane.APIError)
		if attempt == maxAttempts || !ok || api.StatusCode != http.StatusConflict ||
			(api.Code != "no_capacity" && api.Code != "conflict") {
			return part, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(200 * time.Millisecond): // allow another 150ms heartbeat
		}
	}
}

func TestCreateInitialHotPartition(t *testing.T) {
	for _, tc := range []struct {
		code                    string
		status, failures, calls int
		wantSuccess             bool
	}{
		{"no_capacity", 409, 1, 2, true},
		{"conflict", 409, 1, 2, true},
		{"conflict", 409, 3, 3, false},
		{"already_exists", 409, 1, 1, false},
		{"unknown", 409, 1, 1, false},
		{"mount_failed", 502, 1, 1, false},
		{"conflict", 500, 1, 1, false},
	} {
		t.Run(fmt.Sprintf("%s-%d-failures-%d", tc.code, tc.status, tc.failures), func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if int(calls.Add(1)) <= tc.failures {
					w.WriteHeader(tc.status)
					fmt.Fprintf(w, `{"code":%q,"error":"placement failed"}`, tc.code)
					return
				}
				w.WriteHeader(http.StatusCreated)
				io.WriteString(w, `{"partition_id":"p"}`)
			}))
			defer server.Close()
			client, err := controlplane.NewClient(server.URL, controlplane.ClientConfig{})
			if err != nil {
				t.Fatal(err)
			}
			part, err := createInitialHotPartition(t.Context(), client, "p")
			if int(calls.Load()) != tc.calls || (err == nil) != tc.wantSuccess || (tc.wantSuccess && (part == nil || part.PartitionID != "p")) {
				t.Fatalf("calls=%d, partition=%+v, err=%v", calls.Load(), part, err)
			}
		})
	}
}

func doJepsenJSON(t *testing.T, baseURL, path string, reqBody any, respOut any) (int, []byte) {
	t.Helper()
	rawReq, err := json.Marshal(reqBody)
	if err != nil {
		t.Fatalf("marshal %s: %v", path, err)
	}
	req, err := http.NewRequest(http.MethodPost, baseURL+path, bytes.NewReader(rawReq))
	if err != nil {
		t.Fatalf("new request %s%s: %v", baseURL, path, err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := (&http.Client{Timeout: 15 * time.Second}).Do(req)
	if err != nil {
		t.Fatalf("POST %s%s: %v", baseURL, path, err)
	}
	defer resp.Body.Close()
	rawResp, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response %s%s: %v", baseURL, path, err)
	}
	if resp.StatusCode == http.StatusOK && respOut != nil {
		if err := json.Unmarshal(rawResp, respOut); err != nil {
			t.Fatalf("decode %s%s response: %v (%s)", baseURL, path, err, string(rawResp))
		}
	}
	return resp.StatusCode, rawResp
}

func jepsenWriteMust(t *testing.T, baseURL string, part uint64, partID, key, val string) {
	t.Helper()
	var resp JepsenWriteResponse
	st, raw := doJepsenJSON(t, baseURL, "/v1/kv/write", JepsenWriteRequest{
		Partition:   part,
		PartitionID: partID,
		Key:         key,
		Value:       val,
		TimeoutMS:   10000,
	}, &resp)
	if st != http.StatusOK || !resp.OK {
		t.Fatalf("POST %s/v1/kv/write key=%s failed: HTTP %d body=%s", baseURL, key, st, string(raw))
	}
}

func jepsenReadMust(t *testing.T, baseURL string, part uint64, partID, key, consistency string) JepsenReadResponse {
	t.Helper()
	var resp JepsenReadResponse
	st, raw := doJepsenJSON(t, baseURL, "/v1/kv/read", JepsenReadRequest{
		Partition:   part,
		PartitionID: partID,
		Key:         key,
		Consistency: consistency,
		TimeoutMS:   10000,
	}, &resp)
	if st != http.StatusOK {
		t.Fatalf("POST %s/v1/kv/read key=%s failed: HTTP %d body=%s", baseURL, key, st, string(raw))
	}
	return resp
}

func jepsenCASMust(t *testing.T, baseURL string, req JepsenCASRequest) JepsenCASResponse {
	t.Helper()
	if req.TimeoutMS == 0 {
		req.TimeoutMS = 10000
	}
	var resp JepsenCASResponse
	st, raw := doJepsenJSON(t, baseURL, "/v1/kv/cas", req, &resp)
	if st != http.StatusOK {
		t.Fatalf("POST %s/v1/kv/cas key=%s failed: HTTP %d body=%s", baseURL, req.Key, st, string(raw))
	}
	return resp
}

func jepsenTxnAppendMust(t *testing.T, baseURL string, req JepsenTxnAppendRequest) JepsenTxnAppendResponse {
	t.Helper()
	if req.TimeoutMS == 0 {
		req.TimeoutMS = 10000
	}
	var resp JepsenTxnAppendResponse
	st, raw := doJepsenJSON(t, baseURL, "/v1/txn/append", req, &resp)
	if st != http.StatusOK {
		t.Fatalf("POST %s/v1/txn/append failed: HTTP %d body=%s", baseURL, st, string(raw))
	}
	return resp
}

func int64Ptr(v int64) *int64 { return &v }

func getSafekeeperMembers(t *testing.T, skBaseURL, partID string, epoch uint64) SafekeeperMembersResponse {
	t.Helper()
	u := fmt.Sprintf("%s/v1/safekeeper/members?partition=%s&epoch=%d", skBaseURL, partID, epoch)
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Get(u)
	if err != nil {
		t.Fatalf("GET %s: %v", u, err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET %s failed: HTTP %d body=%s", u, resp.StatusCode, string(raw))
	}
	var out SafekeeperMembersResponse
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("decode members %s: %v (%s)", u, err, string(raw))
	}
	return out
}

func TestRemoteClusterExecutor_PreservesIrreversibleErrors(t *testing.T) {
	ctx := context.Background()
	store := controlplane.NewMemoryStore()

	var (
		mu             sync.Mutex
		nextIrrev      bool
		dropConnection bool
	)
	nodeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		irrev := nextIrrev
		drop := dropConnection
		mu.Unlock()
		if drop {
			if hj, ok := w.(http.Hijacker); ok {
				if conn, _, err := hj.Hijack(); err == nil {
					_ = conn.Close()
					return
				}
			}
		}
		writeAPIErrorWithFlag(w, http.StatusInternalServerError, errCodeInternal, "simulated transition failure", irrev)
	}))
	defer nodeSrv.Close()

	st := controlplane.NewClusterState()
	st.Nodes["n1"] = &controlplane.NodeInfo{
		NodeID: "n1",
		AZ:     "az-1",
		Addr:   nodeSrv.URL,
		Role:   controlplane.NodeRoleCompute,
		Health: controlplane.NodeHealthy,
	}
	st.Nodes["n2"] = &controlplane.NodeInfo{
		NodeID: "n2",
		AZ:     "az-2",
		Addr:   nodeSrv.URL,
		Role:   controlplane.NodeRoleCompute,
		Health: controlplane.NodeHealthy,
	}
	if _, err := store.CompareAndSwap(ctx, "", st); err != nil {
		t.Fatalf("seed store: %v", err)
	}

	exec, err := NewRemoteClusterExecutor(RemoteClusterExecutorConfig{Store: store})
	if err != nil {
		t.Fatalf("NewRemoteClusterExecutor: %v", err)
	}
	part := &controlplane.PartitionDescriptor{
		PartitionID:   "p-irrev",
		Tier:          controlplane.TierCold,
		Epoch:         1,
		PrimaryNodeID: "n1",
	}

	// 1. Pre-seal rollbackable error (irreversible: false) must NOT be wrapped irreversible.
	mu.Lock()
	nextIrrev = false
	dropConnection = false
	mu.Unlock()
	err = exec.DemoteToCold(ctx, part, 2)
	if err == nil {
		t.Fatalf("expected error from DemoteToCold")
	}
	if controlplane.IsIrreversibleTransition(err) {
		t.Fatalf("pre-seal DemoteToCold error should NOT be irreversible: %v", err)
	}

	// 2. Post-seal error (irreversible: true) MUST preserve WrapIrreversible.
	mu.Lock()
	nextIrrev = true
	dropConnection = false
	mu.Unlock()
	err = exec.DemoteToCold(ctx, part, 2)
	if !controlplane.IsIrreversibleTransition(err) {
		t.Fatalf("post-seal DemoteToCold error must preserve ErrIrreversibleTransition, got: %v", err)
	}

	// 3. Dropped connection after send on PromoteReplica MUST fail closed as irreversible.
	mu.Lock()
	nextIrrev = false
	dropConnection = true
	mu.Unlock()
	_, err = exec.PromoteReplicaWithReport(ctx, part, "n2", 2)
	if !controlplane.IsIrreversibleTransition(err) {
		t.Fatalf("indeterminate EOF on PromoteReplica must fail closed as irreversible, got: %v", err)
	}
}

// Test 1 — Real Multi-OS-Process Control Plane + 3 Safekeepers + 3 Compute Nodes:
//   - Write KV + CAS + TxnAppend via Jepsen-compatible HTTP API (both direct & forwarded via follower).
//   - SIGKILL primary treedb-node.
//   - Assert treedb-controlplane automatically detects dead primary and promotes a warm standby.
//   - Verify 0 lost writes, continued KV/CAS/TxnAppend, and clean linearizable reads!
func TestMultiProcess_ControlPlane_SIGKILLPrimaryFailover(t *testing.T) {
	cpBin, nodeBin, skBin := ensureTrack2CBinaries(t)
	baseDir := t.TempDir()
	objDir := filepath.Join(baseDir, "objstore")
	cpDir := filepath.Join(baseDir, "controlplane")

	_, cpAddrs := startProcessWithFreshPorts(t, "controlplane", cpBin, 1, "/v1/health", 20*time.Second,
		func(addrs []string) (string, []string, func()) {
			cpListen := addrs[0]
			return "http://" + cpListen, []string{
				"-store=fs",
				"-data-dir=" + cpDir,
				"-listen=" + cpListen,
				"-reconcile-interval=150ms",
				"-suspect-after=400ms",
				"-dead-after=1s",
				"-move-cooldown=0s",
			}, nil
		},
	)
	cpURL := "http://" + cpAddrs[0]

	cpClient, err := controlplane.NewClient(cpURL, controlplane.ClientConfig{Timeout: 15 * time.Second})
	if err != nil {
		t.Fatalf("controlplane.NewClient: %v", err)
	}

	azs := []string{"az-1", "az-2", "az-3"}
	skProcs := make([]*managedProcess, 3)
	skIDs := []string{"sk-1", "sk-2", "sk-3"}
	for i := 0; i < 3; i++ {
		skDir := filepath.Join(baseDir, skIDs[i])
		skProcs[i], _ = startProcessWithFreshPorts(t, skIDs[i], skBin, 2, "/v1/health", 20*time.Second,
			func(addrs []string) (string, []string, func()) {
				raftAddr, adminAddr := addrs[0], addrs[1]
				return "http://" + adminAddr, []string{
					"-node-id=" + skIDs[i],
					"-az=" + azs[i],
					"-controlplane-url=" + cpURL,
					"-data-dir=" + skDir,
					"-raft-addr=" + raftAddr,
					"-advertise-raft-addr=" + raftAddr,
					"-admin-listen=" + adminAddr,
					"-advertise-admin-addr=http://" + adminAddr,
					"-heartbeat-interval=150ms",
					"-disable-wal-sync",
				}, nil
			},
		)
	}

	nodeProcs := make(map[string]*managedProcess, 3)
	nodeURLs := make(map[string]string, 3)
	nodeIDs := []string{"node-1", "node-2", "node-3"}
	for i := 0; i < 3; i++ {
		id := nodeIDs[i]
		nodeDir := filepath.Join(baseDir, id)
		p, addrs := startProcessWithFreshPorts(t, id, nodeBin, 1, "/v1/health", 20*time.Second,
			func(addrs []string) (string, []string, func()) {
				httpAddr := addrs[0]
				return "http://" + httpAddr, []string{
					"-node-id=" + id,
					"-az=" + azs[i],
					"-controlplane-url=" + cpURL,
					"-data-dir=" + nodeDir,
					"-http-listen=" + httpAddr,
					"-advertise-http-addr=http://" + httpAddr,
					"-s3-fs-dir=" + objDir,
					"-heartbeat-interval=150ms",
					"-disable-wal-sync",
				}, nil
			},
		)
		nodeURLs[id] = "http://" + addrs[0]
		nodeProcs[id] = p
	}

	waitControlPlaneNodesHealthy(t, cpClient, append(append([]string{}, skIDs...), nodeIDs...), 20*time.Second)

	// Create Hot partition "1" via Control Plane (which auto-mounts Safekeepers + Primary + 2 Warm Standbys).
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	part, err := createInitialHotPartition(ctx, cpClient, "1")
	if err != nil {
		t.Fatalf("CreatePartition(1, hot): %v", err)
	}
	if part.Epoch != 1 || part.PrimaryNodeID == "" || len(part.ReplicaNodeIDs) != 2 || len(part.SafekeeperNodeIDs) != 3 {
		t.Fatalf("unexpected initial partition placement: %+v", part)
	}

	primaryID := part.PrimaryNodeID
	followerID := part.ReplicaNodeIDs[0]
	primaryURL := nodeURLs[primaryID]
	followerURL := nodeURLs[followerID]

	// Verify Jepsen GET /v1/health schema on both primary and follower.
	var health JepsenHealthResponse
	hResp, err := http.Get(followerURL + "/v1/health")
	if err != nil {
		t.Fatalf("GET /v1/health: %v", err)
	}
	rawH, _ := io.ReadAll(hResp.Body)
	_ = hResp.Body.Close()
	if hResp.StatusCode != http.StatusOK || json.Unmarshal(rawH, &health) != nil {
		t.Fatalf("invalid /v1/health response (%d): %s", hResp.StatusCode, string(rawH))
	}
	if !health.OK || health.Driver != "treedb-cluster-node" || !health.Capabilities.CAS || !health.Capabilities.AppendTxn || !health.Capabilities.LeaderAware {
		t.Fatalf("unexpected /v1/health payload: %+v", health)
	}
	if health.Leaders["1"] == 0 {
		t.Fatalf("expected non-zero leader for partition 1 in /v1/health: %+v", health)
	}

	// Verify Jepsen error semantics: validation errors and hop-loop rejections
	// must set ambiguous=false.
	errStatus, errRaw := doJepsenJSON(t, followerURL, "/v1/kv/write", JepsenWriteRequest{
		Partition: 1,
		Key:       "",
		Value:     "bad",
	}, nil)
	var errResp JepsenErrorResponse
	if errStatus != http.StatusBadRequest || json.Unmarshal(errRaw, &errResp) != nil || errResp.Ambiguous {
		t.Fatalf("empty key should return 400 ambiguous=false, got HTTP %d body=%s", errStatus, string(errRaw))
	}

	// Verify X-TreeDB-Forwarded loop guard rejects forwarded writes on a follower with ambiguous=false.
	fwdReq, _ := http.NewRequest(http.MethodPost, followerURL+"/v1/kv/write", strings.NewReader(`{"partition":1,"key":"loop","value":"v"}`))
	fwdReq.Header.Set("Content-Type", "application/json")
	fwdReq.Header.Set(headerTreeDBForwarded, "1")
	fwdResp, err := (&http.Client{Timeout: 5 * time.Second}).Do(fwdReq)
	if err != nil {
		t.Fatalf("forwarded loop check: %v", err)
	}
	fwdRaw, _ := io.ReadAll(fwdResp.Body)
	_ = fwdResp.Body.Close()
	var fwdErr JepsenErrorResponse
	if fwdResp.StatusCode != http.StatusServiceUnavailable || json.Unmarshal(fwdRaw, &fwdErr) != nil || fwdErr.Ambiguous || fwdErr.Code != "not_primary" {
		t.Fatalf("expected 503 not_primary ambiguous=false on follower with X-TreeDB-Forwarded, got HTTP %d body=%s", fwdResp.StatusCode, string(fwdRaw))
	}

	// Write 15 keys directly to primary and 15 keys forwarded through follower, plus a delete check!
	for i := 0; i < 15; i++ {
		jepsenWriteMust(t, primaryURL, 1, "", fmt.Sprintf("k-%02d", i), fmt.Sprintf("e1-%02d", i))
	}
	for i := 15; i < 30; i++ {
		jepsenWriteMust(t, followerURL, 1, "", fmt.Sprintf("k-%02d", i), fmt.Sprintf("e1-%02d", i))
	}
	jepsenWriteMust(t, followerURL, 1, "", "ephemeral-del", "temp-val")
	var delResp JepsenWriteResponse
	delSt, delRaw := doJepsenJSON(t, followerURL, "/v1/kv/delete", JepsenDeleteRequest{
		Partition: 1,
		Key:       "ephemeral-del",
		TimeoutMS: 10000,
	}, &delResp)
	if delSt != http.StatusOK || !delResp.OK {
		t.Fatalf("POST /v1/kv/delete failed: HTTP %d body=%s", delSt, string(delRaw))
	}
	if gotDel := jepsenReadMust(t, primaryURL, 1, "", "ephemeral-del", "linearizable"); gotDel.Found {
		t.Fatalf("expected ephemeral-del to be deleted, got %+v", gotDel)
	}

	// Atomic linearizable CAS (including forwarded request via follower).
	cas1 := jepsenCASMust(t, followerURL, JepsenCASRequest{
		Partition:      1,
		Key:            "cas-key",
		ExpectedExists: false,
		NewValue:       "v1",
	})
	if !cas1.Swapped || !cas1.ActualExists || cas1.ActualValue != "v1" {
		t.Fatalf("CAS create failed: %+v", cas1)
	}
	casMiss := jepsenCASMust(t, primaryURL, JepsenCASRequest{
		Partition:      1,
		Key:            "cas-key",
		ExpectedExists: true,
		ExpectedValue:  "wrong",
		NewValue:       "v2",
	})
	if casMiss.Swapped || !casMiss.ActualExists || casMiss.ActualValue != "v1" {
		t.Fatalf("CAS mismatch should fail cleanly: %+v", casMiss)
	}
	cas2 := jepsenCASMust(t, followerURL, JepsenCASRequest{
		Partition:      1,
		Key:            "cas-key",
		ExpectedExists: true,
		ExpectedValue:  "v1",
		NewValue:       "v2",
	})
	if !cas2.Swapped || cas2.ActualValue != "v2" {
		t.Fatalf("CAS v1->v2 failed: %+v", cas2)
	}

	// Atomic strict-serializable Elle list-append transaction (forwarded via follower).
	txn1 := jepsenTxnAppendMust(t, followerURL, JepsenTxnAppendRequest{
		Partition: 1,
		Ops: []JepsenTxnAppendOpRequest{
			{Type: "r", Key: "list-a"},
			{Type: "append", Key: "list-a", Value: int64Ptr(10)},
			{Type: "append", Key: "list-a", Value: int64Ptr(20)},
			{Type: "r", Key: "list-a"},
		},
	})
	if len(txn1.Ops) != 4 || txn1.Ops[0].Result == nil || len(*txn1.Ops[0].Result) != 0 ||
		txn1.Ops[3].Result == nil || !reflect.DeepEqual(*txn1.Ops[3].Result, []int64{10, 20}) {
		t.Fatalf("unexpected txn1 response: %+v", txn1)
	}

	// Hard-crash the primary compute node via SIGKILL!
	nodeProcs[primaryID].Kill()

	// Wait for cmd/treedb-controlplane to automatically detect the dead primary
	// and promote a warm standby to Epoch 2!
	var failedOver *controlplane.PartitionDescriptor
	deadline := time.Now().Add(25 * time.Second)
	for time.Now().Before(deadline) {
		pCtx, pCancel := context.WithTimeout(context.Background(), 2*time.Second)
		p, perr := cpClient.GetPartition(pCtx, "1")
		pCancel()
		if perr == nil && p.State == controlplane.PartitionActive && p.PrimaryNodeID != primaryID && p.Epoch >= 2 {
			failedOver = p
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if failedOver == nil {
		pCtx, pCancel := context.WithTimeout(context.Background(), 2*time.Second)
		p, _ := cpClient.GetPartition(pCtx, "1")
		pCancel()
		t.Fatalf("controlplane did not automatically failover dead primary %q within 25s (state=%+v)", primaryID, p)
	}

	newPrimaryID := failedOver.PrimaryNodeID
	newPrimaryURL := nodeURLs[newPrimaryID]
	var survivingFollowerURL string
	for _, id := range nodeIDs {
		if id != primaryID && id != newPrimaryID {
			survivingFollowerURL = nodeURLs[id]
			break
		}
	}

	// Verify 0 lost writes across all 30 KV keys, CAS key, and list-append key!
	for i := 0; i < 30; i++ {
		k := fmt.Sprintf("k-%02d", i)
		want := fmt.Sprintf("e1-%02d", i)
		got := jepsenReadMust(t, newPrimaryURL, 1, "", k, "linearizable")
		if !got.Found || got.Value != want {
			t.Fatalf("post-failover read %s: got %+v, want %q", k, got, want)
		}
	}
	gotCAS := jepsenReadMust(t, survivingFollowerURL, 1, "", "cas-key", "linearizable")
	if !gotCAS.Found || gotCAS.Value != "v2" {
		t.Fatalf("post-failover forwarded CAS key read: got %+v, want v2", gotCAS)
	}

	// Continue writes, CAS, and TxnAppend on Epoch 2 (including forwarded via surviving follower!).
	for i := 30; i < 45; i++ {
		target := newPrimaryURL
		if i%2 == 1 {
			target = survivingFollowerURL
		}
		jepsenWriteMust(t, target, 1, "", fmt.Sprintf("k-%02d", i), fmt.Sprintf("e2-%02d", i))
	}
	cas3 := jepsenCASMust(t, survivingFollowerURL, JepsenCASRequest{
		Partition:      1,
		Key:            "cas-key",
		ExpectedExists: true,
		ExpectedValue:  "v2",
		NewValue:       "v3",
	})
	if !cas3.Swapped || cas3.ActualValue != "v3" {
		t.Fatalf("post-failover CAS v2->v3 failed: %+v", cas3)
	}
	txn2 := jepsenTxnAppendMust(t, survivingFollowerURL, JepsenTxnAppendRequest{
		Partition: 1,
		Ops: []JepsenTxnAppendOpRequest{
			{Type: "r", Key: "list-a"},
			{Type: "append", Key: "list-a", Value: int64Ptr(30)},
			{Type: "r", Key: "list-a"},
		},
	})
	if len(txn2.Ops) != 3 ||
		txn2.Ops[0].Result == nil || !reflect.DeepEqual(*txn2.Ops[0].Result, []int64{10, 20}) ||
		txn2.Ops[2].Result == nil || !reflect.DeepEqual(*txn2.Ops[2].Result, []int64{10, 20, 30}) {
		t.Fatalf("post-failover txn2 unexpected: %+v", txn2)
	}

	// Read all 45 keys back via forwarded linearizable reads!
	for i := 0; i < 45; i++ {
		k := fmt.Sprintf("k-%02d", i)
		want := fmt.Sprintf("e1-%02d", i)
		if i >= 30 {
			want = fmt.Sprintf("e2-%02d", i)
		}
		got := jepsenReadMust(t, survivingFollowerURL, 1, "", k, "linearizable")
		if !got.Found || got.Value != want {
			t.Fatalf("final read %s: got %+v, want %q", k, got, want)
		}
	}

	// Verify surviving warm standby also tailed Epoch 2 writes locally (eventual read).
	tailDeadline := time.Now().Add(10 * time.Second)
	for {
		got := jepsenReadMust(t, survivingFollowerURL, 1, "", "k-44", "eventual")
		if got.Found && got.Value == "e2-44" {
			break
		}
		if time.Now().After(tailDeadline) {
			t.Fatalf("surviving warm standby did not tail Epoch 2 key k-44 within 10s (last=%+v)", got)
		}
		time.Sleep(50 * time.Millisecond)
	}

	// Verify compute node heartbeats reported ActivePartitions and PartitionMetrics to controlplane.
	hbDeadline := time.Now().Add(5 * time.Second)
	for {
		nCtx, nCancel := context.WithTimeout(context.Background(), 2*time.Second)
		nodes, nErr := cpClient.ListNodes(nCtx)
		pCur, pErr := cpClient.GetPartition(nCtx, "1")
		nCancel()
		if nErr == nil && pErr == nil && !pCur.LastWriteAt.IsZero() {
			var foundPrimary bool
			for _, nd := range nodes {
				if nd != nil && nd.NodeID == newPrimaryID && nd.ReportedActivePartitions >= 1 {
					foundPrimary = true
					break
				}
			}
			if foundPrimary {
				break
			}
		}
		if time.Now().After(hbDeadline) {
			t.Fatalf("expected heartbeat metrics (ReportedActivePartitions >= 1, LastWriteAt non-zero) for %s", newPrimaryID)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// Test 2 — Real Multi-OS-Process Safekeeper Rolling ConfChangeV2 Replacement:
//   - Real cmd/treedb-controlplane + 3 cmd/treedb-safekeeper + compute node.
//   - Write data, SIGKILL sk-1, boot 4th cmd/treedb-safekeeper -join (sk-4).
//   - Control plane automatically triggers ReplaceSafekeeper (AddVoter(4) + RemoveNode(1)).
//   - Verify GET /v1/safekeeper/members reflects the new 3-member quorum {2, 3, 4}.
//   - Write more data, restart a Safekeeper to verify ConfState persistence across
//     process restarts, write even more data, and assert 0 lost writes!
func TestMultiProcess_Safekeeper_RollingConfChangeReplacement(t *testing.T) {
	cpBin, nodeBin, skBin := ensureTrack2CBinaries(t)
	baseDir := t.TempDir()
	objDir := filepath.Join(baseDir, "objstore")
	cpDir := filepath.Join(baseDir, "controlplane")

	_, cpAddrs := startProcessWithFreshPorts(t, "controlplane", cpBin, 1, "/v1/health", 20*time.Second,
		func(addrs []string) (string, []string, func()) {
			cpListen := addrs[0]
			return "http://" + cpListen, []string{
				"-store=fs",
				"-data-dir=" + cpDir,
				"-listen=" + cpListen,
				"-reconcile-interval=150ms",
				"-suspect-after=400ms",
				"-dead-after=1s",
				"-warm-standbys=-1", // focus this test on single compute node + 3-AZ safekeeper replacement
			}, nil
		},
	)
	cpURL := "http://" + cpAddrs[0]

	cpClient, err := controlplane.NewClient(cpURL, controlplane.ClientConfig{Timeout: 15 * time.Second})
	if err != nil {
		t.Fatalf("controlplane.NewClient: %v", err)
	}

	azs := []string{"az-1", "az-2", "az-3"}
	skIDs := []string{"sk-1", "sk-2", "sk-3"}
	skRaft := make([]string, 3)
	skAdmin := make([]string, 3)
	skDirs := make([]string, 3)
	skProcs := make([]*managedProcess, 3)
	for i := 0; i < 3; i++ {
		skDirs[i] = filepath.Join(baseDir, skIDs[i])
		p, addrs := startProcessWithFreshPorts(t, skIDs[i], skBin, 2, "/v1/health", 20*time.Second,
			func(addrs []string) (string, []string, func()) {
				raftAddr, adminAddr := addrs[0], addrs[1]
				return "http://" + adminAddr, []string{
					"-node-id=" + skIDs[i],
					"-az=" + azs[i],
					"-controlplane-url=" + cpURL,
					"-data-dir=" + skDirs[i],
					"-raft-addr=" + raftAddr,
					"-advertise-raft-addr=" + raftAddr,
					"-admin-listen=" + adminAddr,
					"-advertise-admin-addr=http://" + adminAddr,
					"-heartbeat-interval=150ms",
					"-disable-wal-sync",
				}, nil
			},
		)
		skRaft[i] = addrs[0]
		skAdmin[i] = addrs[1]
		skProcs[i] = p
	}

	nodeDir := filepath.Join(baseDir, "node-1")
	_, nodeAddrs := startProcessWithFreshPorts(t, "node-1", nodeBin, 1, "/v1/health", 20*time.Second,
		func(addrs []string) (string, []string, func()) {
			httpAddr := addrs[0]
			return "http://" + httpAddr, []string{
				"-node-id=node-1",
				"-az=az-1",
				"-controlplane-url=" + cpURL,
				"-data-dir=" + nodeDir,
				"-http-listen=" + httpAddr,
				"-advertise-http-addr=http://" + httpAddr,
				"-s3-fs-dir=" + objDir,
				"-heartbeat-interval=150ms",
				"-disable-wal-sync",
			}, nil
		},
	)
	nodeURL := "http://" + nodeAddrs[0]

	waitControlPlaneNodesHealthy(t, cpClient, []string{"sk-1", "sk-2", "sk-3", "node-1"}, 20*time.Second)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	const partID = "p-sk-cc"
	part, err := createInitialHotPartition(ctx, cpClient, partID)
	if err != nil {
		t.Fatalf("CreatePartition(%s, hot): %v", partID, err)
	}
	if len(part.SafekeeperNodeIDs) != 3 {
		t.Fatalf("expected 3 initial safekeepers, got %+v", part.SafekeeperNodeIDs)
	}

	// Write 20 keys before killing sk-1.
	for i := 0; i < 20; i++ {
		jepsenWriteMust(t, nodeURL, 0, partID, fmt.Sprintf("cc-%02d", i), fmt.Sprintf("before-%02d", i))
	}

	// Hard-crash sk-1 via SIGKILL!
	skProcs[0].Kill()

	// Boot 4th Safekeeper sk-4 in az-1 with -join!
	sk4Dir := filepath.Join(baseDir, "sk-4")
	sk4Proc, sk4Addrs := startProcessWithFreshPorts(t, "sk-4", skBin, 2, "/v1/health", 20*time.Second,
		func(addrs []string) (string, []string, func()) {
			raftAddr, adminAddr := addrs[0], addrs[1]
			return "http://" + adminAddr, []string{
				"-node-id=sk-4",
				"-az=az-1",
				"-controlplane-url=" + cpURL,
				"-data-dir=" + sk4Dir,
				"-raft-addr=" + raftAddr,
				"-advertise-raft-addr=" + raftAddr,
				"-admin-listen=" + adminAddr,
				"-advertise-admin-addr=http://" + adminAddr,
				"-join",
				"-heartbeat-interval=150ms",
				"-disable-wal-sync",
			}, nil
		},
	)
	sk4Raft, sk4Admin := sk4Addrs[0], sk4Addrs[1]

	// Wait for Control Plane to detect sk-1 dead and execute ReplaceSafekeeper(sk-1 -> sk-4)!
	deadline := time.Now().Add(30 * time.Second)
	var replacedPart *controlplane.PartitionDescriptor
	for time.Now().Before(deadline) {
		pCtx, pCancel := context.WithTimeout(context.Background(), 2*time.Second)
		p, perr := cpClient.GetPartition(pCtx, partID)
		pCancel()
		if perr == nil && p.State == controlplane.PartitionActive &&
			slices.Contains(p.SafekeeperNodeIDs, "sk-4") &&
			!slices.Contains(p.SafekeeperNodeIDs, "sk-1") {
			replacedPart = p
			break
		}
		time.Sleep(150 * time.Millisecond)
	}
	if replacedPart == nil {
		pCtx, pCancel := context.WithTimeout(context.Background(), 2*time.Second)
		p, _ := cpClient.GetPartition(pCtx, partID)
		pCancel()
		t.Fatalf("controlplane did not replace dead safekeeper sk-1 with sk-4 within 30s (state=%+v)", p)
	}

	// Verify GET /v1/safekeeper/members reflects exact new 3-member quorum {sk-2, sk-3, sk-4}!
	wantIDs := []uint64{ParseRaftNodeID("sk-2"), ParseRaftNodeID("sk-3"), ParseRaftNodeID("sk-4")}
	slices.Sort(wantIDs)
	for _, u := range []string{"http://" + skAdmin[1], "http://" + skAdmin[2], "http://" + sk4Admin} {
		mResp := getSafekeeperMembers(t, u, partID, 1)
		gotIDs := make([]uint64, len(mResp.Members))
		for i, m := range mResp.Members {
			gotIDs[i] = m.ID
		}
		slices.Sort(gotIDs)
		if !reflect.DeepEqual(gotIDs, wantIDs) {
			t.Fatalf("members on %s = %v, want %v (full=%+v)", u, gotIDs, wantIDs, mResp)
		}
	}

	// Write 20 more keys after replacement!
	for i := 20; i < 40; i++ {
		jepsenWriteMust(t, nodeURL, 0, partID, fmt.Sprintf("cc-%02d", i), fmt.Sprintf("after-%02d", i))
	}

	// Restart sk-2 AND sk-4 sequentially to verify ConfState persistence across
	// real OS process restarts!
	skProcs[1].Stop()
	sk2Restarted := startProcess(t, "sk-2-restarted", skBin,
		"-node-id=sk-2",
		"-az=az-2",
		"-controlplane-url="+cpURL,
		"-data-dir="+skDirs[1],
		"-raft-addr="+skRaft[1],
		"-advertise-raft-addr="+skRaft[1],
		"-admin-listen="+skAdmin[1],
		"-advertise-admin-addr=http://"+skAdmin[1],
		"-heartbeat-interval=150ms",
		"-disable-wal-sync",
	)
	waitV1Healthy(t, "http://"+skAdmin[1], sk2Restarted, 20*time.Second)

	sk4Proc.Stop()
	sk4Restarted := startProcess(t, "sk-4-restarted", skBin,
		"-node-id=sk-4",
		"-az=az-1",
		"-controlplane-url="+cpURL,
		"-data-dir="+sk4Dir,
		"-raft-addr="+sk4Raft,
		"-advertise-raft-addr="+sk4Raft,
		"-admin-listen="+sk4Admin,
		"-advertise-admin-addr=http://"+sk4Admin,
		"-join",
		"-heartbeat-interval=150ms",
		"-disable-wal-sync",
	)
	waitV1Healthy(t, "http://"+sk4Admin, sk4Restarted, 20*time.Second)

	// Verify persisted ConfState on restarted sk-2 and sk-4 STILL reports {2, 3, 4}!
	for _, u := range []string{"http://" + skAdmin[1], "http://" + sk4Admin} {
		var mResp SafekeeperMembersResponse
		mDeadline := time.Now().Add(15 * time.Second)
		for time.Now().Before(mDeadline) {
			resp, err := (&http.Client{Timeout: 3 * time.Second}).Get(fmt.Sprintf("%s/v1/safekeeper/members?partition=%s&epoch=1", u, partID))
			if err == nil {
				raw, _ := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				if resp.StatusCode == http.StatusOK && json.Unmarshal(raw, &mResp) == nil {
					break
				}
			}
			time.Sleep(100 * time.Millisecond)
		}
		gotIDs := make([]uint64, len(mResp.Members))
		for i, m := range mResp.Members {
			gotIDs[i] = m.ID
		}
		slices.Sort(gotIDs)
		if !reflect.DeepEqual(gotIDs, wantIDs) {
			t.Fatalf("post-restart members on %s = %v, want %v", u, gotIDs, wantIDs)
		}
	}

	// Write 10 more keys after restarts (50 total) and verify 0 lost writes!
	for i := 40; i < 50; i++ {
		jepsenWriteMust(t, nodeURL, 0, partID, fmt.Sprintf("cc-%02d", i), fmt.Sprintf("postrestart-%02d", i))
	}
	for i := 0; i < 50; i++ {
		k := fmt.Sprintf("cc-%02d", i)
		want := fmt.Sprintf("before-%02d", i)
		if i >= 40 {
			want = fmt.Sprintf("postrestart-%02d", i)
		} else if i >= 20 {
			want = fmt.Sprintf("after-%02d", i)
		}
		got := jepsenReadMust(t, nodeURL, 0, partID, k, "linearizable")
		if !got.Found || got.Value != want {
			t.Fatalf("read %s: got %+v, want %q", k, got, want)
		}
	}
}

// Test 3 — Real Multi-OS-Process Control Plane Live Hot -> Cold -> Hot Tier Migration:
//   - Write data in Hot (Epoch 1).
//   - Call POST /v1/partitions/{id}/migrate-tier -> Cold (Epoch 2).
//   - Stop ALL Safekeepers and verify writes + reads succeed in Cold (zero Safekeeper dependency!).
//   - Restart Safekeepers and call POST /v1/partitions/{id}/migrate-tier -> Hot (Epoch 3).
//   - Write & read in Hot (Epoch 3) and assert 100% of Epoch 1/2/3 data preserved!
func TestMultiProcess_ControlPlane_LiveHotColdHotTierMigration(t *testing.T) {
	cpBin, nodeBin, skBin := ensureTrack2CBinaries(t)
	baseDir := t.TempDir()
	objDir := filepath.Join(baseDir, "objstore")
	cpDir := filepath.Join(baseDir, "controlplane")

	_, cpAddrs := startProcessWithFreshPorts(t, "controlplane", cpBin, 1, "/v1/health", 20*time.Second,
		func(addrs []string) (string, []string, func()) {
			cpListen := addrs[0]
			return "http://" + cpListen, []string{
				"-store=fs",
				"-data-dir=" + cpDir,
				"-listen=" + cpListen,
				"-reconcile-interval=250ms",
				"-suspect-after=10s",
				"-dead-after=30s",
				"-move-cooldown=0s",
			}, nil
		},
	)
	cpURL := "http://" + cpAddrs[0]

	cpClient, err := controlplane.NewClient(cpURL, controlplane.ClientConfig{Timeout: 30 * time.Second})
	if err != nil {
		t.Fatalf("controlplane.NewClient: %v", err)
	}

	azs := []string{"az-1", "az-2", "az-3"}
	skIDs := []string{"sk-1", "sk-2", "sk-3"}
	skDirs := make([]string, 3)
	skProcs := make([]*managedProcess, 3)
	for i := 0; i < 3; i++ {
		skDirs[i] = filepath.Join(baseDir, skIDs[i])
	}
	startSafekeepers := func(suffix string) ([]string, []string) {
		skRaft := make([]string, 3)
		skAdmin := make([]string, 3)
		for i := 0; i < 3; i++ {
			var bound []string
			skProcs[i], bound = startProcessWithFreshPorts(t, skIDs[i]+suffix, skBin, 2, "/v1/health", 20*time.Second,
				func(addrs []string) (string, []string, func()) {
					raftAddr, adminAddr := addrs[0], addrs[1]
					return "http://" + adminAddr, []string{
						"-node-id=" + skIDs[i],
						"-az=" + azs[i],
						"-controlplane-url=" + cpURL,
						"-data-dir=" + skDirs[i],
						"-raft-addr=" + raftAddr,
						"-advertise-raft-addr=" + raftAddr,
						"-admin-listen=" + adminAddr,
						"-advertise-admin-addr=http://" + adminAddr,
						"-heartbeat-interval=150ms",
						"-disable-wal-sync",
					}, nil
				},
			)
			skRaft[i], skAdmin[i] = bound[0], bound[1]
		}
		return skRaft, skAdmin
	}
	_, _ = startSafekeepers("-init")

	nodeIDs := []string{"node-1", "node-2", "node-3"}
	nodeURLs := make(map[string]string, 3)
	for i := 0; i < 3; i++ {
		id := nodeIDs[i]
		nodeDir := filepath.Join(baseDir, id)
		_, addrs := startProcessWithFreshPorts(t, id, nodeBin, 1, "/v1/health", 20*time.Second,
			func(addrs []string) (string, []string, func()) {
				httpAddr := addrs[0]
				return "http://" + httpAddr, []string{
					"-node-id=" + id,
					"-az=" + azs[i],
					"-controlplane-url=" + cpURL,
					"-data-dir=" + nodeDir,
					"-http-listen=" + httpAddr,
					"-advertise-http-addr=http://" + httpAddr,
					"-s3-fs-dir=" + objDir,
					"-heartbeat-interval=150ms",
					"-disable-wal-sync",
				}, nil
			},
		)
		nodeURLs[id] = "http://" + addrs[0]
	}

	waitControlPlaneNodesHealthy(t, cpClient, append(append([]string{}, skIDs...), nodeIDs...), 20*time.Second)

	const partID = "p-tier"
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	part, err := createInitialHotPartition(ctx, cpClient, partID)
	if err != nil {
		t.Fatalf("CreatePartition(%s, hot): %v", partID, err)
	}
	if part.Tier != controlplane.TierHot || part.Epoch != 1 {
		t.Fatalf("unexpected initial Hot partition: %+v", part)
	}
	anyNodeURL := nodeURLs[nodeIDs[0]]

	// Epoch 1 (Hot): write 20 keys + CAS + TxnAppend.
	for i := 0; i < 20; i++ {
		jepsenWriteMust(t, anyNodeURL, 0, partID, fmt.Sprintf("tier-%02d", i), fmt.Sprintf("hot-e1-%02d", i))
	}
	cas1 := jepsenCASMust(t, anyNodeURL, JepsenCASRequest{
		PartitionID:    partID,
		Key:            "tier-cas",
		ExpectedExists: false,
		NewValue:       "hot-e1",
	})
	if !cas1.Swapped {
		t.Fatalf("Epoch 1 CAS failed: %+v", cas1)
	}
	txn1 := jepsenTxnAppendMust(t, anyNodeURL, JepsenTxnAppendRequest{
		PartitionID: partID,
		Ops: []JepsenTxnAppendOpRequest{
			{Type: "append", Key: "tier-list", Value: int64Ptr(1)},
			{Type: "r", Key: "tier-list"},
		},
	})
	if len(txn1.Ops) != 2 || txn1.Ops[1].Result == nil || !reflect.DeepEqual(*txn1.Ops[1].Result, []int64{1}) {
		t.Fatalf("Epoch 1 txn failed: %+v", txn1)
	}

	// Migrate Hot -> Cold via POST /v1/partitions/{id}/migrate-tier!
	migCtx, migCancel := context.WithTimeout(context.Background(), 30*time.Second)
	st, raw, err := adminPostJSON(migCtx, cpURL, "/v1/partitions/"+partID+"/migrate-tier", controlplane.MigrateTierRequest{
		TargetTier: controlplane.TierCold,
	})
	migCancel()
	if err != nil || st != http.StatusOK {
		t.Fatalf("migrate-tier -> cold failed: err=%v status=%d body=%s", err, st, string(raw))
	}
	var coldPart controlplane.PartitionDescriptor
	if err := json.Unmarshal(raw, &coldPart); err != nil {
		t.Fatalf("decode cold migrate-tier response: %v (%s)", err, string(raw))
	}
	if coldPart.Tier != controlplane.TierCold || coldPart.Epoch != 2 || coldPart.State != controlplane.PartitionActive || len(coldPart.SafekeeperNodeIDs) != 0 || len(coldPart.ReplicaNodeIDs) != 0 {
		t.Fatalf("unexpected cold partition descriptor: %+v", coldPart)
	}

	// Stop ALL 3 Safekeeper processes! Cold tier must have ZERO Safekeeper dependency!
	for i := 0; i < 3; i++ {
		skProcs[i].Stop()
	}

	// Epoch 2 (Cold, zero Safekeepers): write 20 more keys + CAS + TxnAppend, and read ALL Epoch 1 + 2 data!
	for i := 20; i < 40; i++ {
		jepsenWriteMust(t, anyNodeURL, 0, partID, fmt.Sprintf("tier-%02d", i), fmt.Sprintf("cold-e2-%02d", i))
	}
	cas2 := jepsenCASMust(t, anyNodeURL, JepsenCASRequest{
		PartitionID:    partID,
		Key:            "tier-cas",
		ExpectedExists: true,
		ExpectedValue:  "hot-e1",
		NewValue:       "cold-e2",
	})
	if !cas2.Swapped {
		t.Fatalf("Epoch 2 Cold CAS failed: %+v", cas2)
	}
	txn2 := jepsenTxnAppendMust(t, anyNodeURL, JepsenTxnAppendRequest{
		PartitionID: partID,
		Ops: []JepsenTxnAppendOpRequest{
			{Type: "append", Key: "tier-list", Value: int64Ptr(2)},
			{Type: "r", Key: "tier-list"},
		},
	})
	if len(txn2.Ops) != 2 || txn2.Ops[1].Result == nil || !reflect.DeepEqual(*txn2.Ops[1].Result, []int64{1, 2}) {
		t.Fatalf("Epoch 2 Cold txn failed: %+v", txn2)
	}
	for i := 0; i < 40; i++ {
		k := fmt.Sprintf("tier-%02d", i)
		want := fmt.Sprintf("hot-e1-%02d", i)
		if i >= 20 {
			want = fmt.Sprintf("cold-e2-%02d", i)
		}
		got := jepsenReadMust(t, anyNodeURL, 0, partID, k, "linearizable")
		if !got.Found || got.Value != want {
			t.Fatalf("Cold read %s: got %+v, want %q", k, got, want)
		}
	}

	// Restart all 3 Safekeepers and wait until Control Plane reflects their fresh addresses.
	restartedRaft, restartedAdmin := startSafekeepers("-restarted")
	waitControlPlaneSafekeepersHealthyAtAddrs(t, cpClient, skIDs, restartedRaft, restartedAdmin, 20*time.Second)

	// Migrate Cold -> Hot (Epoch 3) via POST /v1/partitions/{id}/migrate-tier!
	mig2Ctx, mig2Cancel := context.WithTimeout(context.Background(), 30*time.Second)
	st, raw, err = adminPostJSON(mig2Ctx, cpURL, "/v1/partitions/"+partID+"/migrate-tier", controlplane.MigrateTierRequest{
		TargetTier: controlplane.TierHot,
	})
	mig2Cancel()
	if err != nil || st != http.StatusOK {
		t.Fatalf("migrate-tier -> hot failed: err=%v status=%d body=%s", err, st, string(raw))
	}
	var hotPart controlplane.PartitionDescriptor
	if err := json.Unmarshal(raw, &hotPart); err != nil {
		t.Fatalf("decode hot migrate-tier response: %v (%s)", err, string(raw))
	}
	if hotPart.Tier != controlplane.TierHot || hotPart.Epoch != 3 || hotPart.State != controlplane.PartitionActive || len(hotPart.SafekeeperNodeIDs) != 3 || len(hotPart.ReplicaNodeIDs) != 2 {
		t.Fatalf("unexpected re-promoted Hot partition descriptor: %+v", hotPart)
	}

	// Epoch 3 (Hot): write 20 more keys + CAS + TxnAppend via a follower (testing forwarding!).
	followerURL := nodeURLs[hotPart.ReplicaNodeIDs[0]]
	for i := 40; i < 60; i++ {
		jepsenWriteMust(t, followerURL, 0, partID, fmt.Sprintf("tier-%02d", i), fmt.Sprintf("hot-e3-%02d", i))
	}
	cas3 := jepsenCASMust(t, followerURL, JepsenCASRequest{
		PartitionID:    partID,
		Key:            "tier-cas",
		ExpectedExists: true,
		ExpectedValue:  "cold-e2",
		NewValue:       "hot-e3",
	})
	if !cas3.Swapped {
		t.Fatalf("Epoch 3 Hot CAS failed: %+v", cas3)
	}
	txn3 := jepsenTxnAppendMust(t, followerURL, JepsenTxnAppendRequest{
		PartitionID: partID,
		Ops: []JepsenTxnAppendOpRequest{
			{Type: "append", Key: "tier-list", Value: int64Ptr(3)},
			{Type: "r", Key: "tier-list"},
		},
	})
	if len(txn3.Ops) != 2 || txn3.Ops[1].Result == nil || !reflect.DeepEqual(*txn3.Ops[1].Result, []int64{1, 2, 3}) {
		t.Fatalf("Epoch 3 Hot txn failed: %+v", txn3)
	}

	// Assert 100% of Epoch 1/2/3 data is preserved with monotonic Epoch 3!
	for i := 0; i < 60; i++ {
		k := fmt.Sprintf("tier-%02d", i)
		want := fmt.Sprintf("hot-e1-%02d", i)
		if i >= 40 {
			want = fmt.Sprintf("hot-e3-%02d", i)
		} else if i >= 20 {
			want = fmt.Sprintf("cold-e2-%02d", i)
		}
		got := jepsenReadMust(t, followerURL, 0, partID, k, "linearizable")
		if !got.Found || got.Value != want {
			t.Fatalf("final Hot Epoch 3 read %s: got %+v, want %q", k, got, want)
		}
	}
	gotCAS := jepsenReadMust(t, followerURL, 0, partID, "tier-cas", "linearizable")
	if !gotCAS.Found || gotCAS.Value != "hot-e3" {
		t.Fatalf("final Hot Epoch 3 CAS read: got %+v, want hot-e3", gotCAS)
	}

	// Confirm monotonic Epoch == 3 in controlplane route!
	rCtx, rCancel := context.WithTimeout(context.Background(), 5*time.Second)
	route, err := cpClient.RoutePartition(rCtx, partID)
	rCancel()
	if err != nil {
		t.Fatalf("RoutePartition(%s): %v", partID, err)
	}
	if route.Epoch != 3 || route.Tier != controlplane.TierHot || !strings.HasPrefix(route.Primary.Addr, "http://") {
		t.Fatalf("unexpected final route: %+v", route)
	}
}

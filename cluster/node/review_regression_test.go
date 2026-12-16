package node

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"treedb.dev/objstore"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-cluster/controlplane"
	"github.com/tree-db/treedb-cluster/loglet/s3cas"
	"github.com/tree-db/treedb-cluster/loglet/safekeeper"
	"github.com/tree-db/treedb-cluster/virtuallog"
)

// Regression test for Item #1:
// Unmounted failover on a node without an object-store backend must fail closed
// with ErrInvalidConfig (rollbackable, non-irreversible) BEFORE sealing the
// predecessor epoch.
func TestAdminPromoteReplica_UnmountedWithoutObjBackendFailsClosedBeforeSealing(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Spin up a live 3-node Safekeeper cluster with Epoch 1 data.
	raftAddrs := []string{reserveLoopbackAddr(t), reserveLoopbackAddr(t), reserveLoopbackAddr(t)}
	peers := map[uint64]string{1: raftAddrs[0], 2: raftAddrs[1], 3: raftAddrs[2]}
	skURLs := make([]string, 3)
	for i := 0; i < 3; i++ {
		srv, err := NewSafekeeperServer(SafekeeperServerConfig{
			NodeID:         uint64(i + 1),
			HTTPAddr:       "127.0.0.1:0",
			RaftAddr:       raftAddrs[i],
			DataDir:        filepath.Join(t.TempDir(), fmt.Sprintf("sk%d", i+1)),
			Peers:          peers,
			DisableWALSync: true,
		})
		if err != nil {
			t.Fatalf("NewSafekeeperServer %d: %v", i+1, err)
		}
		skURLs[i] = srv.HTTPURL()
		t.Cleanup(func() { _ = srv.Close(context.Background()) })
	}

	// Open a primary node with a snapshot backend and commit data in Epoch 1.
	objDir := filepath.Join(t.TempDir(), "obj")
	cpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
	}))
	defer cpSrv.Close()

	n1, err := NewNode(ctx, NodeConfig{
		ControlPlaneURL:    cpSrv.URL,
		ControlPlaneNodeID: "n1",
		AZ:                 "az-1",
		DataDir:            filepath.Join(t.TempDir(), "n1"),
		HTTPAddr:           "127.0.0.1:0",
		S3:                 S3Config{FSDir: objDir},
		HeartbeatInterval:  time.Hour,
	})
	if err != nil {
		t.Fatalf("NewNode n1: %v", err)
	}
	t.Cleanup(func() { _ = n1.Close(context.Background()) })

	if _, err := n1.AdminMount(ctx, AdminMountRequest{
		PartitionID:     "p-no-obj",
		Epoch:           1,
		Tier:            controlplane.TierHot,
		Role:            virtuallog.RolePrimary,
		SafekeeperAddrs: skURLs,
	}); err != nil {
		t.Fatalf("AdminMount n1: %v", err)
	}
	jepsenWriteMust(t, n1.HTTPURL(), 0, "p-no-obj", "k1", "v1")

	// Start a second compute node WITHOUT any object-store backend (objBackend == nil).
	n2, err := NewNode(ctx, NodeConfig{
		ControlPlaneURL:    cpSrv.URL,
		ControlPlaneNodeID: "n2",
		AZ:                 "az-2",
		DataDir:            filepath.Join(t.TempDir(), "n2"),
		HTTPAddr:           "127.0.0.1:0",
		HeartbeatInterval:  time.Hour,
	})
	if err != nil {
		t.Fatalf("NewNode n2: %v", err)
	}
	t.Cleanup(func() { _ = n2.Close(context.Background()) })

	_, err = n2.AdminPromoteReplica(ctx, AdminPromoteReplicaRequest{
		PartitionID:         "p-no-obj",
		NextEpoch:           2,
		Tier:                controlplane.TierHot,
		SafekeeperAddrs:     skURLs,
		PrevEpoch:           1,
		PrevSafekeeperAddrs: skURLs,
	})
	if err == nil {
		t.Fatalf("expected unmounted failover without objBackend to fail closed")
	}
	if !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig, got: %v", err)
	}
	if controlplane.IsIrreversibleTransition(err) {
		t.Fatalf("pre-seal rejection must NOT be irreversible, got: %v", err)
	}

	// Verify Epoch 1 on n1 was NOT sealed and continues accepting writes!
	jepsenWriteMust(t, n1.HTTPURL(), 0, "p-no-obj", "k2", "v2")
	got := jepsenReadMust(t, n1.HTTPURL(), 0, "p-no-obj", "k2", "linearizable")
	if !got.Found || got.Value != "v2" {
		t.Fatalf("expected Epoch 1 still writable after rejected failover, got %+v", got)
	}
}

// Regression test for Item #2:
// Mixed KV and Elle list-append operations on the same key name use disjoint
// DB prefixes, and corrupt list bytes return a deterministic rejection without
// wedging replication.StateApplier log replay.
func TestKVApplyFunc_MixedKVAndTxnAppend_NeverWedgesReplay(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	objDir := filepath.Join(t.TempDir(), "obj")
	n, err := NewNode(ctx, NodeConfig{
		Mode:        ModeCloudCold,
		OwnerID:     "mixed-owner",
		PartitionID: "p-mixed",
		Epoch:       1,
		Role:        virtuallog.RolePrimary,
		DataDir:     filepath.Join(t.TempDir(), "n"),
		HTTPAddr:    "127.0.0.1:0",
		S3:          S3Config{FSDir: objDir},
	})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	t.Cleanup(func() { _ = n.Close(context.Background()) })

	// 1. Write a 5-byte (non-8-byte-multiple) KV string to "shared-key", then
	// run TxnAppend on the exact same logical key name "shared-key".
	jepsenWriteMust(t, n.HTTPURL(), 0, "p-mixed", "shared-key", "hello")
	txnRes := jepsenTxnAppendMust(t, n.HTTPURL(), JepsenTxnAppendRequest{
		PartitionID: "p-mixed",
		Ops: []JepsenTxnAppendOpRequest{
			{Type: "append", Key: "shared-key", Value: int64Ptr(10)},
			{Type: "append", Key: "shared-key", Value: int64Ptr(20)},
			{Type: "r", Key: "shared-key"},
		},
	})
	if len(txnRes.Ops) != 3 || txnRes.Ops[2].Result == nil || !reflect.DeepEqual(*txnRes.Ops[2].Result, []int64{10, 20}) {
		t.Fatalf("unexpected mixed txn result: %+v", txnRes)
	}
	gotKV := jepsenReadMust(t, n.HTTPURL(), 0, "p-mixed", "shared-key", "linearizable")
	if !gotKV.Found || gotKV.Value != "hello" {
		t.Fatalf("KV key clobbered by list-append: got %+v, want hello", gotKV)
	}

	// 2. Directly inject corrupt 5-byte payload under list/corrupt in DB, issue
	// a TxnAppend touching "corrupt", verify it deterministically rejects with
	// HTTP 409 ambiguous=false while advancing the replication watermark so
	// subsequent operations never wedge!
	wmBefore, err := n.Host().Watermark()
	if err != nil {
		t.Fatalf("Watermark before: %v", err)
	}
	if err := n.Host().DB().Set(makeListDBKey("corrupt"), []byte("12345")); err != nil {
		t.Fatalf("seed corrupt list bytes: %v", err)
	}

	st, raw := doJepsenJSON(t, n.HTTPURL(), "/v1/txn/append", JepsenTxnAppendRequest{
		PartitionID: "p-mixed",
		Ops: []JepsenTxnAppendOpRequest{
			{Type: "r", Key: "corrupt"},
		},
		TimeoutMS: 5000,
	}, nil)
	var errResp JepsenErrorResponse
	if st != http.StatusConflict || json.Unmarshal(raw, &errResp) != nil || errResp.Ambiguous || errResp.Code != "txn_rejected" {
		t.Fatalf("expected 409 txn_rejected ambiguous=false on corrupt list bytes, got HTTP %d body=%s", st, string(raw))
	}

	wmAfter, err := n.Host().Watermark()
	if err != nil {
		t.Fatalf("Watermark after: %v", err)
	}
	if wmAfter.Index <= wmBefore.Index {
		t.Fatalf("expected watermark to advance past rejected txn (before=%+v after=%+v)", wmBefore, wmAfter)
	}

	// Subsequent valid KV + TxnAppend operations must continue working cleanly!
	jepsenWriteMust(t, n.HTTPURL(), 0, "p-mixed", "after-corrupt", "ok")
	txnAfter := jepsenTxnAppendMust(t, n.HTTPURL(), JepsenTxnAppendRequest{
		PartitionID: "p-mixed",
		Ops: []JepsenTxnAppendOpRequest{
			{Type: "append", Key: "shared-key", Value: int64Ptr(30)},
			{Type: "r", Key: "shared-key"},
		},
	})
	if len(txnAfter.Ops) != 2 || txnAfter.Ops[1].Result == nil || !reflect.DeepEqual(*txnAfter.Ops[1].Result, []int64{10, 20, 30}) {
		t.Fatalf("unexpected post-reject txn result: %+v", txnAfter)
	}
}

// Regression test for Item #3:
// Ownership-safe failover of an unsealed TierCold epoch owned by a SIGKILLed
// primary onto a different compute node (different OwnerID) via real processes.
func TestMultiProcess_TierCold_SIGKILLPrimaryFailoverToDifferentNode(t *testing.T) {
	cpBin, nodeBin, _ := ensureTrack2CBinaries(t)
	baseDir := t.TempDir()
	objDir := filepath.Join(baseDir, "objstore")
	cpDir := filepath.Join(baseDir, "controlplane")

	cpListen := reserveLoopbackAddr(t)
	cpURL := "http://" + cpListen
	cpProc := startProcess(t, "cp-cold-fo", cpBin,
		"-store=fs",
		"-data-dir="+cpDir,
		"-listen="+cpListen,
		"-reconcile-interval=150ms",
		"-suspect-after=400ms",
		"-dead-after=1s",
		"-move-cooldown=0s",
	)
	waitV1Healthy(t, cpURL, cpProc, 20*time.Second)

	cpClient, err := controlplane.NewClient(cpURL, controlplane.ClientConfig{Timeout: 15 * time.Second})
	if err != nil {
		t.Fatalf("controlplane.NewClient: %v", err)
	}

	nodeIDs := []string{"cold-node-1", "cold-node-2"}
	azs := []string{"az-1", "az-2"}
	nodeProcs := make(map[string]*managedProcess, 2)
	nodeURLs := make(map[string]string, 2)
	for i, id := range nodeIDs {
		httpAddr := reserveLoopbackAddr(t)
		nodeURLs[id] = "http://" + httpAddr
		nodeProcs[id] = startProcess(t, id, nodeBin,
			"-node-id="+id,
			"-az="+azs[i],
			"-controlplane-url="+cpURL,
			"-data-dir="+filepath.Join(baseDir, id),
			"-http-listen="+httpAddr,
			"-advertise-http-addr=http://"+httpAddr,
			"-s3-fs-dir="+objDir,
			"-heartbeat-interval=150ms",
		)
		waitV1Healthy(t, nodeURLs[id], nodeProcs[id], 20*time.Second)
	}
	waitControlPlaneNodesHealthy(t, cpClient, nodeIDs, 20*time.Second)

	const partID = "p-cold-fo"
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	part, err := cpClient.CreatePartition(ctx, partID, controlplane.TierCold)
	if err != nil {
		t.Fatalf("CreatePartition(%s, cold): %v", partID, err)
	}
	if part.Tier != controlplane.TierCold || part.Epoch != 1 || len(part.ReplicaNodeIDs) != 0 {
		t.Fatalf("unexpected initial Cold partition: %+v", part)
	}

	primaryID := part.PrimaryNodeID
	standbyID := nodeIDs[0]
	if primaryID == standbyID {
		standbyID = nodeIDs[1]
	}

	// Write 25 uncheckpointed KV keys + CAS + TxnAppend on Epoch 1 (owned by primaryID).
	for i := 0; i < 25; i++ {
		jepsenWriteMust(t, nodeURLs[primaryID], 0, partID, fmt.Sprintf("ck-%02d", i), fmt.Sprintf("e1-%02d", i))
	}
	cas1 := jepsenCASMust(t, nodeURLs[primaryID], JepsenCASRequest{
		PartitionID:    partID,
		Key:            "cold-cas",
		ExpectedExists: false,
		NewValue:       "v1",
	})
	if !cas1.Swapped {
		t.Fatalf("Cold Epoch 1 CAS failed: %+v", cas1)
	}
	txn1 := jepsenTxnAppendMust(t, nodeURLs[primaryID], JepsenTxnAppendRequest{
		PartitionID: partID,
		Ops: []JepsenTxnAppendOpRequest{
			{Type: "append", Key: "cold-list", Value: int64Ptr(7)},
			{Type: "append", Key: "cold-list", Value: int64Ptr(11)},
			{Type: "r", Key: "cold-list"},
		},
	})
	if len(txn1.Ops) != 3 || txn1.Ops[2].Result == nil || !reflect.DeepEqual(*txn1.Ops[2].Result, []int64{7, 11}) {
		t.Fatalf("Cold Epoch 1 txn failed: %+v", txn1)
	}

	// Hard-crash primaryID via SIGKILL while Epoch 1 is UNSEALED and uncheckpointed!
	nodeProcs[primaryID].Kill()

	// Wait for Control Plane to detect primaryID dead and cold-mount failover
	// onto standbyID (different OwnerID!) at Epoch 2.
	var failedOver *controlplane.PartitionDescriptor
	deadline := time.Now().Add(25 * time.Second)
	for time.Now().Before(deadline) {
		pCtx, pCancel := context.WithTimeout(context.Background(), 2*time.Second)
		p, perr := cpClient.GetPartition(pCtx, partID)
		pCancel()
		if perr == nil && p.State == controlplane.PartitionActive && p.PrimaryNodeID == standbyID && p.Epoch >= 2 {
			failedOver = p
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if failedOver == nil {
		pCtx, pCancel := context.WithTimeout(context.Background(), 2*time.Second)
		p, _ := cpClient.GetPartition(pCtx, partID)
		pCancel()
		t.Fatalf("controlplane did not failover TierCold partition %q from %q to %q within 25s (state=%+v)", partID, primaryID, standbyID, p)
	}

	// Verify 100% of uncheckpointed Epoch 1 data survived ownership-safe failover!
	for i := 0; i < 25; i++ {
		k := fmt.Sprintf("ck-%02d", i)
		want := fmt.Sprintf("e1-%02d", i)
		got := jepsenReadMust(t, nodeURLs[standbyID], 0, partID, k, "linearizable")
		if !got.Found || got.Value != want {
			t.Fatalf("post-failover Cold read %s: got %+v, want %q", k, got, want)
		}
	}
	if got := jepsenReadMust(t, nodeURLs[standbyID], 0, partID, "cold-cas", "linearizable"); !got.Found || got.Value != "v1" {
		t.Fatalf("post-failover Cold CAS key read: got %+v, want v1", got)
	}

	// Verify new writes, CAS, and TxnAppend succeed on standbyID in Epoch 2!
	jepsenWriteMust(t, nodeURLs[standbyID], 0, partID, "ck-e2", "epoch2-ok")
	txn2 := jepsenTxnAppendMust(t, nodeURLs[standbyID], JepsenTxnAppendRequest{
		PartitionID: partID,
		Ops: []JepsenTxnAppendOpRequest{
			{Type: "append", Key: "cold-list", Value: int64Ptr(13)},
			{Type: "r", Key: "cold-list"},
		},
	})
	if len(txn2.Ops) != 2 || txn2.Ops[1].Result == nil || !reflect.DeepEqual(*txn2.Ops[1].Result, []int64{7, 11, 13}) {
		t.Fatalf("post-failover Cold Epoch 2 txn failed: %+v", txn2)
	}
}

// Regression test for Item #4:
// Ambiguous/post-send AddVoter failures (connection drop / 5xx) must fail
// closed with controlplane.WrapIrreversible so the controller never rolls back
// metadata while Raft membership may have changed.
func TestRemoteClusterExecutor_ReplaceSafekeeper_AmbiguousAddVoterIsIrreversible(t *testing.T) {
	ctx := context.Background()
	store := controlplane.NewMemoryStore()

	var (
		mu       sync.Mutex
		dropAdd  bool
		badReq   bool
		sk2ID    = ParseRaftNodeID("sk-2")
		sk3ID    = ParseRaftNodeID("sk-3")
		sk1ID    = ParseRaftNodeID("sk-1")
		sk4ID    = ParseRaftNodeID("sk-4")
		members0 = []safekeeper.Member{
			{ID: sk1ID, Addr: "127.0.0.1:17401"},
			{ID: sk2ID, Addr: "127.0.0.1:17402"},
			{ID: sk3ID, Addr: "127.0.0.1:17403"},
		}
	)

	newSurvivorSrv := func(nodeID string, raftID uint64) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/v1/health":
				writeJSON(w, http.StatusOK, SafekeeperHealthResponse{OK: true, Status: "ok", NodeID: nodeID, RaftNodeID: raftID})
			case "/v1/safekeeper/members":
				writeJSON(w, http.StatusOK, SafekeeperMembersResponse{
					PartitionID: "p-ambig",
					Epoch:       1,
					LeaderID:    sk2ID,
					Members:     members0,
				})
			case "/v1/safekeeper/add-voter":
				mu.Lock()
				doDrop := dropAdd
				doBad := badReq
				mu.Unlock()
				if doDrop {
					if hj, ok := w.(http.Hijacker); ok {
						if conn, _, err := hj.Hijack(); err == nil {
							_ = conn.Close()
							return
						}
					}
				}
				if doBad {
					writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, "invalid voter")
					return
				}
				writeAPIError(w, http.StatusInternalServerError, errCodeInternal, "raft timeout")
			default:
				http.NotFound(w, r)
			}
		}))
	}
	survivor2Srv := newSurvivorSrv("sk-2", sk2ID)
	defer survivor2Srv.Close()
	survivor3Srv := newSurvivorSrv("sk-3", sk3ID)
	defer survivor3Srv.Close()

	newSKSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/health":
			writeJSON(w, http.StatusOK, SafekeeperHealthResponse{OK: true, Status: "ok", NodeID: "sk-4", RaftNodeID: sk4ID})
		case "/v1/safekeeper/open-group":
			writeJSON(w, http.StatusOK, SafekeeperStatus{NodeID: sk4ID, PartitionID: "p-ambig", Epoch: 1})
		default:
			http.NotFound(w, r)
		}
	}))
	defer newSKSrv.Close()

	st := controlplane.NewClusterState()
	st.Nodes["sk-1"] = &controlplane.NodeInfo{NodeID: "sk-1", AZ: "az-1", Addr: "http://127.0.0.1:1", SafekeeperAddr: "127.0.0.1:17401", Role: controlplane.NodeRoleSafekeeper, Health: controlplane.NodeDead}
	st.Nodes["sk-2"] = &controlplane.NodeInfo{NodeID: "sk-2", AZ: "az-2", Addr: survivor2Srv.URL, SafekeeperAddr: "127.0.0.1:17402", Role: controlplane.NodeRoleSafekeeper, Health: controlplane.NodeHealthy}
	st.Nodes["sk-3"] = &controlplane.NodeInfo{NodeID: "sk-3", AZ: "az-3", Addr: survivor3Srv.URL, SafekeeperAddr: "127.0.0.1:17403", Role: controlplane.NodeRoleSafekeeper, Health: controlplane.NodeHealthy}
	st.Nodes["sk-4"] = &controlplane.NodeInfo{NodeID: "sk-4", AZ: "az-1", Addr: newSKSrv.URL, SafekeeperAddr: "127.0.0.1:17404", Role: controlplane.NodeRoleSafekeeper, Health: controlplane.NodeHealthy}
	if _, err := store.CompareAndSwap(ctx, "", st); err != nil {
		t.Fatalf("seed store: %v", err)
	}

	exec, err := NewRemoteClusterExecutor(RemoteClusterExecutorConfig{Store: store})
	if err != nil {
		t.Fatalf("NewRemoteClusterExecutor: %v", err)
	}
	part := &controlplane.PartitionDescriptor{
		PartitionID:       "p-ambig",
		Tier:              controlplane.TierHot,
		Epoch:             1,
		SafekeeperNodeIDs: []string{"sk-1", "sk-2", "sk-3"},
	}

	// Case 1: Dropped connection (EOF) on AddVoter -> MUST be WrapIrreversible!
	mu.Lock()
	dropAdd = true
	badReq = false
	mu.Unlock()
	err = exec.ReplaceSafekeeper(ctx, part, "sk-1", "sk-4")
	if err == nil || !controlplane.IsIrreversibleTransition(err) {
		t.Fatalf("EOF during AddVoter must fail closed as irreversible, got: %v", err)
	}

	// Case 2: 500 on AddVoter (post-send indeterminate failure) -> MUST be WrapIrreversible!
	mu.Lock()
	dropAdd = false
	badReq = false
	mu.Unlock()
	err = exec.ReplaceSafekeeper(ctx, part, "sk-1", "sk-4")
	if err == nil || !controlplane.IsIrreversibleTransition(err) {
		t.Fatalf("HTTP 500 during AddVoter must fail closed as irreversible, got: %v", err)
	}

	// Case 3: Deterministic 400 Bad Request on AddVoter -> rollbackable (NOT irreversible).
	mu.Lock()
	dropAdd = false
	badReq = true
	mu.Unlock()
	err = exec.ReplaceSafekeeper(ctx, part, "sk-1", "sk-4")
	if err == nil {
		t.Fatalf("expected error on 400 AddVoter")
	}
	if controlplane.IsIrreversibleTransition(err) {
		t.Fatalf("deterministic 400 AddVoter should remain rollbackable, got: %v", err)
	}
}

// Regression test for Item #5:
// ParseRaftNodeID must preserve decimal integers, avoid trailing-digit
// collisions across distinct names (sk-east-1 vs sk-west-1), and
// RemoteClusterExecutor must reject colliding Raft IDs.
func TestParseRaftNodeID_CollisionFreeAndDuplicateGuards(t *testing.T) {
	if got := ParseRaftNodeID("1"); got != 1 {
		t.Fatalf("ParseRaftNodeID(\"1\") = %d, want 1", got)
	}
	if got := ParseRaftNodeID("42"); got != 42 {
		t.Fatalf("ParseRaftNodeID(\"42\") = %d, want 42", got)
	}
	east := ParseRaftNodeID("sk-east-1")
	west := ParseRaftNodeID("sk-west-1")
	if east == 0 || west == 0 {
		t.Fatalf("expected non-zero raft IDs, got east=%d west=%d", east, west)
	}
	if east == west {
		t.Fatalf("sk-east-1 and sk-west-1 collided on raft ID %d", east)
	}
	if east > math.MaxInt64 || west > math.MaxInt64 {
		t.Fatalf("derived raft IDs must fit in 63 bits: east=%d west=%d", east, west)
	}

	// Verify RemoteClusterExecutor rejects explicit Raft ID collision on ReplaceSafekeeper.
	ctx := context.Background()
	store := controlplane.NewMemoryStore()

	// Both sk-old and sk-new advertise the exact same RaftNodeID=77 via /v1/health!
	collidingSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/health":
			writeJSON(w, http.StatusOK, SafekeeperHealthResponse{OK: true, Status: "ok", RaftNodeID: 77})
		case "/v1/safekeeper/members":
			writeJSON(w, http.StatusOK, SafekeeperMembersResponse{
				PartitionID: "p-col",
				Epoch:       1,
				Members: []safekeeper.Member{
					{ID: 77, Addr: "127.0.0.1:18401"},
					{ID: 78, Addr: "127.0.0.1:18402"},
					{ID: 79, Addr: "127.0.0.1:18403"},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer collidingSrv.Close()

	survSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/health":
			writeJSON(w, http.StatusOK, SafekeeperHealthResponse{OK: true, Status: "ok", RaftNodeID: 78})
		case "/v1/safekeeper/members":
			writeJSON(w, http.StatusOK, SafekeeperMembersResponse{
				PartitionID: "p-col",
				Epoch:       1,
				Members: []safekeeper.Member{
					{ID: 77, Addr: "127.0.0.1:18401"},
					{ID: 78, Addr: "127.0.0.1:18402"},
					{ID: 79, Addr: "127.0.0.1:18403"},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer survSrv.Close()

	st := controlplane.NewClusterState()
	st.Nodes["sk-old"] = &controlplane.NodeInfo{NodeID: "sk-old", AZ: "az-1", Addr: "http://127.0.0.1:1", SafekeeperAddr: "127.0.0.1:18401", Role: controlplane.NodeRoleSafekeeper, Health: controlplane.NodeDead}
	st.Nodes["sk-s2"] = &controlplane.NodeInfo{NodeID: "sk-s2", AZ: "az-2", Addr: survSrv.URL, SafekeeperAddr: "127.0.0.1:18402", Role: controlplane.NodeRoleSafekeeper, Health: controlplane.NodeHealthy}
	st.Nodes["sk-new"] = &controlplane.NodeInfo{NodeID: "sk-new", AZ: "az-1", Addr: collidingSrv.URL, SafekeeperAddr: "127.0.0.1:18404", Role: controlplane.NodeRoleSafekeeper, Health: controlplane.NodeHealthy}
	if _, err := store.CompareAndSwap(ctx, "", st); err != nil {
		t.Fatalf("seed store: %v", err)
	}

	exec, err := NewRemoteClusterExecutor(RemoteClusterExecutorConfig{Store: store})
	if err != nil {
		t.Fatalf("NewRemoteClusterExecutor: %v", err)
	}
	err = exec.ReplaceSafekeeper(ctx, &controlplane.PartitionDescriptor{
		PartitionID:       "p-col",
		Tier:              controlplane.TierHot,
		Epoch:             1,
		SafekeeperNodeIDs: []string{"sk-old", "sk-s2"},
	}, "sk-old", "sk-new")
	if !errors.Is(err, controlplane.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument on colliding raft_id, got: %v", err)
	}
}

// Regression tests for Items #6 & #7:
//   - Restarting a dynamic Node on the same DataDir allocates unique mount-*
//     directories without colliding with pre-existing directories on disk.
//   - Concurrent admin requests after mount/promote do not race on statusForManaged.
func TestNode_RestartAndRemount_UniqueMountDirs(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	dataDir := filepath.Join(t.TempDir(), "node-data")
	objDir := filepath.Join(t.TempDir(), "objstore")
	cpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
	}))
	defer cpSrv.Close()

	// Boot #1: mount Cold partition, write keys, checkpoint, then close cleanly
	// (leaving partitions/p-restart/mount-* intact on disk!).
	n1, err := NewNode(ctx, NodeConfig{
		ControlPlaneURL:    cpSrv.URL,
		ControlPlaneNodeID: "node-restart",
		AZ:                 "az-1",
		DataDir:            dataDir,
		HTTPAddr:           "127.0.0.1:0",
		S3:                 S3Config{FSDir: objDir},
		HeartbeatInterval:  time.Hour,
	})
	if err != nil {
		t.Fatalf("NewNode boot #1: %v", err)
	}
	if _, err := n1.AdminMount(ctx, AdminMountRequest{
		PartitionID: "p-restart",
		Epoch:       1,
		Tier:        controlplane.TierCold,
		Role:        virtuallog.RolePrimary,
	}); err != nil {
		_ = n1.Close(context.Background())
		t.Fatalf("AdminMount boot #1: %v", err)
	}
	firstDir := n1.getPartition("p-restart").dbDir
	jepsenWriteMust(t, n1.HTTPURL(), 0, "p-restart", "persist-k", "persist-v")

	cpSt, cpBody, cpErr := adminPostJSON(ctx, n1.HTTPURL(), "/v1/admin/checkpoint-cut", AdminCheckpointCutRequest{PartitionID: "p-restart"})
	if cpErr != nil || cpSt != http.StatusOK {
		_ = n1.Close(context.Background())
		t.Fatalf("checkpoint-cut boot #1 failed: err=%v status=%d body=%s", cpErr, cpSt, string(cpBody))
	}
	if err := n1.Close(ctx); err != nil {
		t.Fatalf("Close boot #1: %v", err)
	}

	// Confirm the closed mount-* directory was reclaimed on graceful shutdown,
	// then simulate a pre-existing stale mount-* directory from an abrupt crash
	// before boot #2 so we verify both reclamation and unique mount-* naming!
	if !strings.HasPrefix(filepath.Base(firstDir), "mount-") {
		t.Fatalf("expected mount-* prefix on dir %q", firstDir)
	}
	if _, err := os.Stat(firstDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected closed mount dir %q to be reclaimed after close, stat err=%v", firstDir, err)
	}
	if err := os.MkdirAll(firstDir, 0o755); err != nil {
		t.Fatalf("simulate leftover mount dir %q: %v", firstDir, err)
	}

	// Boot #2 on the exact SAME dataDir: startup reclaims leftover mount-* dir,
	// AdminMount allocates a unique mount-* directory and restores the snapshot!
	n2, err := NewNode(ctx, NodeConfig{
		ControlPlaneURL:    cpSrv.URL,
		ControlPlaneNodeID: "node-restart",
		AZ:                 "az-1",
		DataDir:            dataDir,
		HTTPAddr:           "127.0.0.1:0",
		S3:                 S3Config{FSDir: objDir},
		HeartbeatInterval:  time.Hour,
	})
	if err != nil {
		t.Fatalf("NewNode boot #2: %v", err)
	}
	t.Cleanup(func() { _ = n2.Close(context.Background()) })

	st, err := n2.AdminMount(ctx, AdminMountRequest{
		PartitionID: "p-restart",
		Epoch:       1,
		Tier:        controlplane.TierCold,
		Role:        virtuallog.RolePrimary,
	})
	if err != nil {
		t.Fatalf("AdminMount boot #2 on same DataDir failed: %v", err)
	}
	if st.PartitionID != "p-restart" || st.Epoch != 1 {
		t.Fatalf("unexpected boot #2 status: %+v", st)
	}
	secondDir := n2.getPartition("p-restart").dbDir
	if secondDir == firstDir {
		t.Fatalf("boot #2 reused mount dir %q", firstDir)
	}
	got := jepsenReadMust(t, n2.HTTPURL(), 0, "p-restart", "persist-k", "linearizable")
	if !got.Found || got.Value != "persist-v" {
		t.Fatalf("boot #2 read persist-k: got %+v, want persist-v", got)
	}
}

// Regression test for Round-2 Item #1:
// Restarting a SIGKILLed dynamic compute primary BEFORE dead-after expires
// automatically restores its assigned partitions before reviving healthy, and
// fails closed on startup if an Epoch > 1 partition cannot be restored without
// an object-store backend.
func TestMultiProcess_RestartPrimaryBeforeDeadTimeout_RestoresAssignedPartitions(t *testing.T) {
	cpBin, nodeBin, skBin := ensureTrack2CBinaries(t)
	baseDir := t.TempDir()
	objDir := filepath.Join(baseDir, "objstore")
	cpDir := filepath.Join(baseDir, "controlplane")

	cpListen := reserveLoopbackAddr(t)
	cpURL := "http://" + cpListen
	cpProc := startProcess(t, "cp-fast-restart", cpBin,
		"-store=fs",
		"-data-dir="+cpDir,
		"-listen="+cpListen,
		"-reconcile-interval=250ms",
		"-suspect-after=15s",
		"-dead-after=45s",
		"-move-cooldown=0s",
	)
	waitV1Healthy(t, cpURL, cpProc, 20*time.Second)

	cpClient, err := controlplane.NewClient(cpURL, controlplane.ClientConfig{Timeout: 15 * time.Second})
	if err != nil {
		t.Fatalf("controlplane.NewClient: %v", err)
	}

	azs := []string{"az-1", "az-2", "az-3"}
	skIDs := []string{"sk-1", "sk-2", "sk-3"}
	for i := 0; i < 3; i++ {
		raftAddr := reserveLoopbackAddr(t)
		adminAddr := reserveLoopbackAddr(t)
		p := startProcess(t, skIDs[i], skBin,
			"-node-id="+skIDs[i],
			"-az="+azs[i],
			"-controlplane-url="+cpURL,
			"-data-dir="+filepath.Join(baseDir, skIDs[i]),
			"-raft-addr="+raftAddr,
			"-advertise-raft-addr="+raftAddr,
			"-admin-listen="+adminAddr,
			"-advertise-admin-addr=http://"+adminAddr,
			"-heartbeat-interval=150ms",
			"-disable-wal-sync",
		)
		waitV1Healthy(t, "http://"+adminAddr, p, 20*time.Second)
	}

	nodeIDs := []string{"node-1", "node-2", "node-3"}
	nodeAddrs := make(map[string]string, 3)
	nodeURLs := make(map[string]string, 3)
	nodeDirs := make(map[string]string, 3)
	nodeAZs := make(map[string]string, 3)
	nodeProcs := make(map[string]*managedProcess, 3)
	for i, id := range nodeIDs {
		httpAddr := reserveLoopbackAddr(t)
		nodeAddrs[id] = httpAddr
		nodeURLs[id] = "http://" + httpAddr
		nodeDirs[id] = filepath.Join(baseDir, id)
		nodeAZs[id] = azs[i]
		nodeProcs[id] = startProcess(t, id, nodeBin,
			"-node-id="+id,
			"-az="+azs[i],
			"-controlplane-url="+cpURL,
			"-data-dir="+nodeDirs[id],
			"-http-listen="+httpAddr,
			"-advertise-http-addr=http://"+httpAddr,
			"-s3-fs-dir="+objDir,
			"-heartbeat-interval=150ms",
			"-disable-wal-sync",
		)
		waitV1Healthy(t, nodeURLs[id], nodeProcs[id], 20*time.Second)
	}
	waitControlPlaneNodesHealthy(t, cpClient, append(append([]string{}, skIDs...), nodeIDs...), 20*time.Second)

	const partID = "p-fast-restart"
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	part, err := cpClient.CreatePartition(ctx, partID, controlplane.TierHot)
	if err != nil {
		t.Fatalf("CreatePartition: %v", err)
	}
	primaryID := part.PrimaryNodeID
	primaryURL := nodeURLs[primaryID]

	// Write 20 KV keys + CAS + TxnAppend on primary.
	for i := 0; i < 20; i++ {
		jepsenWriteMust(t, primaryURL, 0, partID, fmt.Sprintf("fr-%02d", i), fmt.Sprintf("before-%02d", i))
	}
	if cas := jepsenCASMust(t, primaryURL, JepsenCASRequest{
		PartitionID:    partID,
		Key:            "fr-cas",
		ExpectedExists: false,
		NewValue:       "v1",
	}); !cas.Swapped {
		t.Fatalf("pre-restart CAS failed: %+v", cas)
	}
	if txn := jepsenTxnAppendMust(t, primaryURL, JepsenTxnAppendRequest{
		PartitionID: partID,
		Ops: []JepsenTxnAppendOpRequest{
			{Type: "append", Key: "fr-list", Value: int64Ptr(100)},
			{Type: "r", Key: "fr-list"},
		},
	}); len(txn.Ops) != 2 || txn.Ops[1].Result == nil || !reflect.DeepEqual(*txn.Ops[1].Result, []int64{100}) {
		t.Fatalf("pre-restart TxnAppend failed: %+v", txn)
	}

	// SIGKILL the primary AND immediately restart it BEFORE dead-after expires!
	nodeProcs[primaryID].Kill()

	restarted := startProcess(t, primaryID+"-restarted", nodeBin,
		"-node-id="+primaryID,
		"-az="+nodeAZs[primaryID],
		"-controlplane-url="+cpURL,
		"-data-dir="+nodeDirs[primaryID],
		"-http-listen="+nodeAddrs[primaryID],
		"-advertise-http-addr="+primaryURL,
		"-s3-fs-dir="+objDir,
		"-heartbeat-interval=150ms",
		"-disable-wal-sync",
	)
	waitV1Healthy(t, primaryURL, restarted, 20*time.Second)

	// Without ANY manual /v1/admin/mount call, the restarted primary must
	// immediately serve all prior data and accept new Epoch 1 writes/CAS/TxnAppend!
	for i := 0; i < 20; i++ {
		k := fmt.Sprintf("fr-%02d", i)
		want := fmt.Sprintf("before-%02d", i)
		got := jepsenReadMust(t, primaryURL, 0, partID, k, "linearizable")
		if !got.Found || got.Value != want {
			t.Fatalf("restarted primary read %s: got %+v, want %q", k, got, want)
		}
	}
	jepsenWriteMust(t, primaryURL, 0, partID, "fr-after", "ok")
	if cas := jepsenCASMust(t, primaryURL, JepsenCASRequest{
		PartitionID:    partID,
		Key:            "fr-cas",
		ExpectedExists: true,
		ExpectedValue:  "v1",
		NewValue:       "v2",
	}); !cas.Swapped {
		t.Fatalf("post-restart CAS failed: %+v", cas)
	}
	if txn := jepsenTxnAppendMust(t, primaryURL, JepsenTxnAppendRequest{
		PartitionID: partID,
		Ops: []JepsenTxnAppendOpRequest{
			{Type: "append", Key: "fr-list", Value: int64Ptr(200)},
			{Type: "r", Key: "fr-list"},
		},
	}); len(txn.Ops) != 2 || txn.Ops[1].Result == nil || !reflect.DeepEqual(*txn.Ops[1].Result, []int64{100, 200}) {
		t.Fatalf("post-restart TxnAppend failed: %+v", txn)
	}

	// Verify Control Plane stayed on Epoch 1 with primaryID still active (no spurious failover).
	pCur, err := cpClient.GetPartition(ctx, partID)
	if err != nil {
		t.Fatalf("GetPartition: %v", err)
	}
	if pCur.PrimaryNodeID != primaryID || pCur.Epoch != 1 {
		t.Fatalf("expected primary %q at Epoch 1 after fast restart, got %+v", primaryID, pCur)
	}

	// Also verify fail-closed startup when an Epoch > 1 partition is assigned to
	// a restarted dynamic compute node without an object-store backend.
	mockCP := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/partitions":
			writeJSON(w, http.StatusOK, map[string]any{
				"partitions": []*controlplane.PartitionDescriptor{
					{
						PartitionID:       "p-e2",
						Tier:              controlplane.TierHot,
						Epoch:             2,
						PrimaryNodeID:     "n-no-obj",
						SafekeeperNodeIDs: []string{"sk-1"},
						State:             controlplane.PartitionActive,
					},
				},
			})
		case "/v1/partitions/p-e2/route":
			writeJSON(w, http.StatusOK, controlplane.PartitionRoute{
				PartitionID: "p-e2",
				Tier:        controlplane.TierHot,
				Epoch:       2,
				State:       controlplane.PartitionActive,
				Safekeepers: []controlplane.NodeEndpoint{
					{NodeID: "sk-1", Addr: "http://127.0.0.1:1"},
				},
			})
		default:
			writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
		}
	}))
	defer mockCP.Close()

	badNode, err := NewNode(ctx, NodeConfig{
		ControlPlaneURL:    mockCP.URL,
		ControlPlaneNodeID: "n-no-obj",
		AZ:                 "az-1",
		DataDir:            filepath.Join(t.TempDir(), "n-no-obj"),
		HTTPAddr:           "127.0.0.1:0",
		HeartbeatInterval:  time.Hour,
	})
	if err == nil {
		_ = badNode.Close(context.Background())
		t.Fatalf("expected NewNode to fail closed when assigned Epoch > 1 partition lacks objBackend")
	}
	if !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig on Epoch > 1 restore without objBackend, got: %v", err)
	}
}

// Regression test for Round-2 Item #2:
// Uninitialized control-plane-managed Safekeepers must never lazily bootstrap
// single-voter Raft groups before explicit POST /v1/safekeeper/open-group.
func TestSafekeeperServer_DynamicControlPlane_NeverLazyBootstrapsSingleVoter(t *testing.T) {
	cpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
	}))
	defer cpSrv.Close()

	skDir := filepath.Join(t.TempDir(), "sk-dyn")
	srv, err := NewSafekeeperServer(SafekeeperServerConfig{
		ControlPlaneURL:    cpSrv.URL,
		ControlPlaneNodeID: "sk-dyn-1",
		AZ:                 "az-1",
		HTTPAddr:           "127.0.0.1:0",
		RaftAddr:           "127.0.0.1:0",
		DataDir:            skDir,
		HeartbeatInterval:  time.Hour,
		DisableWALSync:     true,
	})
	if err != nil {
		t.Fatalf("NewSafekeeperServer: %v", err)
	}
	t.Cleanup(func() { _ = srv.Close(context.Background()) })

	// 1. status, members, and append on an unopened group MUST return 404 (not bootstrap!).
	for _, u := range []string{
		srv.HTTPURL() + "/v1/safekeeper/p-rogue/1/status",
		srv.HTTPURL() + "/v1/safekeeper/members?partition=p-rogue&epoch=1",
	} {
		resp, err := http.Get(u)
		if err != nil {
			t.Fatalf("GET %s: %v", u, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("GET %s = HTTP %d, want 404 not_found", u, resp.StatusCode)
		}
	}

	st, body, err := adminPostJSON(context.Background(), srv.HTTPURL(), "/v1/safekeeper/p-rogue/1/append", map[string]any{
		"payload": []byte("nope"),
	})
	if err != nil || st != http.StatusNotFound {
		t.Fatalf("POST append on unopened dynamic safekeeper: err=%v status=%d body=%s, want 404", err, st, string(body))
	}

	// Ensure no rogue WAL directory was created on disk!
	if _, statErr := os.Stat(filepath.Join(skDir, "wal", "p-rogue")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected no wal/p-rogue dir created before open-group, statErr=%v", statErr)
	}

	// 2. Explicit POST /v1/safekeeper/open-group initializes the group cleanly.
	joinFalse := false
	st, body, err = adminPostJSON(context.Background(), srv.HTTPURL(), "/v1/safekeeper/open-group", SafekeeperOpenGroupRequest{
		PartitionID: "p-rogue",
		Epoch:       1,
		Join:        &joinFalse,
	})
	if err != nil || st != http.StatusOK {
		t.Fatalf("POST open-group failed: err=%v status=%d body=%s", err, st, string(body))
	}
	resp, err := http.Get(srv.HTTPURL() + "/v1/safekeeper/p-rogue/1/status")
	if err != nil {
		t.Fatalf("GET status after open-group: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET status after open-group = HTTP %d, want 200", resp.StatusCode)
	}
}

// Regression test for Round-2 Item #3:
// Fresh AdminMount at Epoch > 1 without an object-store backend must fail closed.
func TestAdminMount_RejectsFreshSuccessorEpochWithoutObjBackend(t *testing.T) {
	ctx := context.Background()
	cpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
	}))
	defer cpSrv.Close()

	n, err := NewNode(ctx, NodeConfig{
		ControlPlaneURL:    cpSrv.URL,
		ControlPlaneNodeID: "n-no-snap",
		AZ:                 "az-1",
		DataDir:            filepath.Join(t.TempDir(), "n"),
		HTTPAddr:           "127.0.0.1:0",
		HeartbeatInterval:  time.Hour,
	})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	t.Cleanup(func() { _ = n.Close(context.Background()) })

	_, err = n.AdminMount(ctx, AdminMountRequest{
		PartitionID:     "p-succ",
		Epoch:           2,
		Tier:            controlplane.TierHot,
		Role:            virtuallog.RoleFollower,
		SafekeeperAddrs: []string{"http://127.0.0.1:1"},
	})
	if !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for fresh Epoch 2 mount without objBackend, got: %v", err)
	}
}

// Regression test for Round-2 Item #4:
// buildHeartbeatRequest must never acquire mp.mu, so long-running admin
// operations holding mp.mu cannot block heartbeat emission.
func TestNode_HeartbeatMetrics_NeverBlockedByPartitionMu(t *testing.T) {
	ctx := context.Background()
	objDir := filepath.Join(t.TempDir(), "obj")
	cpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
	}))
	defer cpSrv.Close()

	n, err := NewNode(ctx, NodeConfig{
		ControlPlaneURL:    cpSrv.URL,
		ControlPlaneNodeID: "n-hb",
		AZ:                 "az-1",
		DataDir:            filepath.Join(t.TempDir(), "n"),
		HTTPAddr:           "127.0.0.1:0",
		S3:                 S3Config{FSDir: objDir},
		HeartbeatInterval:  time.Hour,
	})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	t.Cleanup(func() { _ = n.Close(context.Background()) })

	if _, err := n.AdminMount(ctx, AdminMountRequest{
		PartitionID: "p-hb",
		Epoch:       1,
		Tier:        controlplane.TierCold,
		Role:        virtuallog.RolePrimary,
	}); err != nil {
		t.Fatalf("AdminMount: %v", err)
	}
	jepsenWriteMust(t, n.HTTPURL(), 0, "p-hb", "k1", "v1")

	mp := n.getPartition("p-hb")
	mp.mu.Lock()
	defer mp.mu.Unlock()

	doneCh := make(chan controlplane.HeartbeatRequest, 1)
	go func() {
		doneCh <- n.buildHeartbeatRequest()
	}()

	select {
	case req := <-doneCh:
		if req.ActivePartitions == nil || *req.ActivePartitions != 1 {
			t.Fatalf("expected ActivePartitions == 1, got %+v", req)
		}
		if _, ok := req.PartitionMetrics["p-hb"]; !ok {
			t.Fatalf("expected PartitionMetrics for p-hb, got %+v", req.PartitionMetrics)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatalf("buildHeartbeatRequest blocked while mp.mu was held!")
	}
}

// Regression test for Round-2 Item #5:
// Undecodable / non-application HTTP error bodies (e.g. HTML 502 Bad Gateway
// from a proxy, empty 503) on transition RPCs must fail closed as irreversible.
func TestRemoteClusterExecutor_UndecodableHTTPErrorIsIrreversible(t *testing.T) {
	ctx := context.Background()
	store := controlplane.NewMemoryStore()

	html502Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/health":
			writeJSON(w, http.StatusOK, SafekeeperHealthResponse{OK: true, Status: "ok", RaftNodeID: 20})
		case "/v1/safekeeper/members":
			writeJSON(w, http.StatusOK, SafekeeperMembersResponse{
				PartitionID: "p-html",
				Epoch:       1,
				Members: []safekeeper.Member{
					{ID: 10, Addr: "127.0.0.1:19401"},
					{ID: 20, Addr: "127.0.0.1:19402"},
				},
			})
		case "/v1/safekeeper/open-group":
			writeJSON(w, http.StatusOK, SafekeeperStatus{NodeID: 30, PartitionID: "p-html", Epoch: 1})
		default:
			w.Header().Set("Content-Type", "text/html")
			w.WriteHeader(http.StatusBadGateway)
			_, _ = w.Write([]byte("<html><body>502 Bad Gateway</body></html>"))
		}
	}))
	defer html502Srv.Close()

	newSKSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/health":
			writeJSON(w, http.StatusOK, SafekeeperHealthResponse{OK: true, Status: "ok", RaftNodeID: 30})
		case "/v1/safekeeper/open-group":
			writeJSON(w, http.StatusOK, SafekeeperStatus{NodeID: 30, PartitionID: "p-html", Epoch: 1})
		default:
			http.NotFound(w, r)
		}
	}))
	defer newSKSrv.Close()

	st := controlplane.NewClusterState()
	st.Nodes["n1"] = &controlplane.NodeInfo{NodeID: "n1", AZ: "az-1", Addr: html502Srv.URL, Role: controlplane.NodeRoleCompute, Health: controlplane.NodeHealthy}
	st.Nodes["n2"] = &controlplane.NodeInfo{NodeID: "n2", AZ: "az-2", Addr: html502Srv.URL, Role: controlplane.NodeRoleCompute, Health: controlplane.NodeHealthy}
	st.Nodes["sk-1"] = &controlplane.NodeInfo{NodeID: "sk-1", AZ: "az-1", Addr: "http://127.0.0.1:1", SafekeeperAddr: "127.0.0.1:19401", Role: controlplane.NodeRoleSafekeeper, Health: controlplane.NodeDead}
	st.Nodes["sk-2"] = &controlplane.NodeInfo{NodeID: "sk-2", AZ: "az-2", Addr: html502Srv.URL, SafekeeperAddr: "127.0.0.1:19402", Role: controlplane.NodeRoleSafekeeper, Health: controlplane.NodeHealthy}
	st.Nodes["sk-3"] = &controlplane.NodeInfo{NodeID: "sk-3", AZ: "az-1", Addr: newSKSrv.URL, SafekeeperAddr: "127.0.0.1:19403", Role: controlplane.NodeRoleSafekeeper, Health: controlplane.NodeHealthy}
	if _, err := store.CompareAndSwap(ctx, "", st); err != nil {
		t.Fatalf("seed store: %v", err)
	}

	exec, err := NewRemoteClusterExecutor(RemoteClusterExecutorConfig{Store: store})
	if err != nil {
		t.Fatalf("NewRemoteClusterExecutor: %v", err)
	}
	coldPart := &controlplane.PartitionDescriptor{
		PartitionID:   "p-html",
		Tier:          controlplane.TierCold,
		Epoch:         1,
		PrimaryNodeID: "n1",
	}

	if err := exec.DemoteToCold(ctx, coldPart, 2); !controlplane.IsIrreversibleTransition(err) {
		t.Fatalf("502 HTML on DemoteToCold must be irreversible, got: %v", err)
	}
	if _, err := exec.PromoteReplicaWithReport(ctx, coldPart, "n2", 2); !controlplane.IsIrreversibleTransition(err) {
		t.Fatalf("502 HTML on PromoteReplica must be irreversible, got: %v", err)
	}
	if err := exec.PromoteToHot(ctx, coldPart, []string{"sk-3"}, 2); !controlplane.IsIrreversibleTransition(err) {
		t.Fatalf("502 HTML on PromoteToHot must be irreversible, got: %v", err)
	}
	hotPart := &controlplane.PartitionDescriptor{
		PartitionID:       "p-html",
		Tier:              controlplane.TierHot,
		Epoch:             1,
		SafekeeperNodeIDs: []string{"sk-1", "sk-2"},
	}
	if err := exec.ReplaceSafekeeper(ctx, hotPart, "sk-1", "sk-3"); !controlplane.IsIrreversibleTransition(err) {
		t.Fatalf("502 HTML on ReplaceSafekeeper must be irreversible, got: %v", err)
	}
}

// Regression test for Round-2 Item #6:
// Oversized forwarded responses must return HTTP 502 response_too_large before
// writing HTTP 200 headers instead of relaying truncated JSON.
func TestJepsenForwarding_OversizedResponseReturns502InsteadOfTruncated200(t *testing.T) {
	ctx := context.Background()
	bigPayload := `{"found":true,"value":"` + strings.Repeat("A", 512) + `"}`
	upstreamPrimary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(bigPayload))
	}))
	defer upstreamPrimary.Close()

	cpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/partitions":
			writeJSON(w, http.StatusOK, map[string]any{"partitions": []any{}})
		case "/v1/partitions/1/route":
			writeJSON(w, http.StatusOK, controlplane.PartitionRoute{
				PartitionID: "1",
				Tier:        controlplane.TierHot,
				Epoch:       1,
				State:       controlplane.PartitionActive,
				Primary: &controlplane.NodeEndpoint{
					NodeID: "primary-1",
					AZ:     "az-1",
					Addr:   upstreamPrimary.URL,
					Health: controlplane.NodeHealthy,
				},
			})
		default:
			writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
		}
	}))
	defer cpSrv.Close()

	follower, err := NewNode(ctx, NodeConfig{
		ControlPlaneURL:    cpSrv.URL,
		ControlPlaneNodeID: "follower-1",
		AZ:                 "az-2",
		DataDir:            filepath.Join(t.TempDir(), "follower"),
		HTTPAddr:           "127.0.0.1:0",
		HeartbeatInterval:  time.Hour,
	})
	if err != nil {
		t.Fatalf("NewNode follower: %v", err)
	}
	t.Cleanup(func() { _ = follower.Close(context.Background()) })

	// Set a small forward response cap so bigPayload (537 bytes) overflows it.
	follower.maxForwardRespBytes = 128

	// Read overflow -> 502 response_too_large, ambiguous=false!
	st, raw := doJepsenJSON(t, follower.HTTPURL(), "/v1/kv/read", JepsenReadRequest{
		Partition: 1,
		Key:       "k",
	}, nil)
	var errResp JepsenErrorResponse
	if st != http.StatusBadGateway || json.Unmarshal(raw, &errResp) != nil || errResp.Code != "response_too_large" || errResp.Ambiguous {
		t.Fatalf("oversized forwarded read: got HTTP %d body=%s, want 502 response_too_large ambiguous=false", st, string(raw))
	}

	// Write overflow -> 502 response_too_large, ambiguous=true!
	st, raw = doJepsenJSON(t, follower.HTTPURL(), "/v1/kv/write", JepsenWriteRequest{
		Partition: 1,
		Key:       "k",
		Value:     "v",
	}, nil)
	errResp = JepsenErrorResponse{}
	if st != http.StatusBadGateway || json.Unmarshal(raw, &errResp) != nil || errResp.Code != "response_too_large" || !errResp.Ambiguous {
		t.Fatalf("oversized forwarded write: got HTTP %d body=%s, want 502 response_too_large ambiguous=true", st, string(raw))
	}
}

// Regression test for Round-3 Item #1 (Codex P1):
// Persisting objstore_prefix in <dataDir>/partitions/<id>/mount_meta.json
// ensures restarting a dynamic compute node under a custom control-plane
// -objstore-prefix always restores under the exact original prefix.
func TestMultiProcess_CustomObjstorePrefix_RestartRestoresOriginalPrefix(t *testing.T) {
	cpBin, nodeBin, _ := ensureTrack2CBinaries(t)
	baseDir := t.TempDir()
	objDir := filepath.Join(baseDir, "objstore")
	cpDir := filepath.Join(baseDir, "controlplane")

	cpListen := reserveLoopbackAddr(t)
	cpURL := "http://" + cpListen
	cpProc := startProcess(t, "cp-custom-pfx", cpBin,
		"-store=fs",
		"-data-dir="+cpDir,
		"-listen="+cpListen,
		"-objstore-prefix=custom-tenant/cluster1",
		"-reconcile-interval=250ms",
		"-suspect-after=15s",
		"-dead-after=45s",
	)
	waitV1Healthy(t, cpURL, cpProc, 20*time.Second)

	cpClient, err := controlplane.NewClient(cpURL, controlplane.ClientConfig{Timeout: 15 * time.Second})
	if err != nil {
		t.Fatalf("controlplane.NewClient: %v", err)
	}

	nodeHTTP := reserveLoopbackAddr(t)
	nodeURL := "http://" + nodeHTTP
	nodeDir := filepath.Join(baseDir, "node-1")
	// Note: compute node is NOT passed -s3-prefix; it receives the custom prefix
	// solely from Control Plane's RemoteClusterExecutor on mount and must persist
	// it in mount_meta.json across restarts!
	nodeProc := startProcess(t, "node-1", nodeBin,
		"-node-id=node-1",
		"-az=az-1",
		"-controlplane-url="+cpURL,
		"-data-dir="+nodeDir,
		"-http-listen="+nodeHTTP,
		"-advertise-http-addr="+nodeURL,
		"-s3-fs-dir="+objDir,
		"-heartbeat-interval=150ms",
	)
	waitV1Healthy(t, nodeURL, nodeProc, 20*time.Second)
	waitControlPlaneNodesHealthy(t, cpClient, []string{"node-1"}, 20*time.Second)

	const partID = "p-custom-pfx"
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := cpClient.CreatePartition(ctx, partID, controlplane.TierCold); err != nil {
		t.Fatalf("CreatePartition: %v", err)
	}

	for i := 0; i < 10; i++ {
		jepsenWriteMust(t, nodeURL, 0, partID, fmt.Sprintf("cpfx-%02d", i), fmt.Sprintf("val-%02d", i))
	}
	if cas := jepsenCASMust(t, nodeURL, JepsenCASRequest{
		PartitionID:    partID,
		Key:            "pfx-cas",
		ExpectedExists: false,
		NewValue:       "v1",
	}); !cas.Swapped {
		t.Fatalf("CAS failed: %+v", cas)
	}
	if txn := jepsenTxnAppendMust(t, nodeURL, JepsenTxnAppendRequest{
		PartitionID: partID,
		Ops: []JepsenTxnAppendOpRequest{
			{Type: "append", Key: "pfx-list", Value: int64Ptr(42)},
			{Type: "r", Key: "pfx-list"},
		},
	}); len(txn.Ops) != 2 || txn.Ops[1].Result == nil || !reflect.DeepEqual(*txn.Ops[1].Result, []int64{42}) {
		t.Fatalf("TxnAppend failed: %+v", txn)
	}

	// Verify mount_meta.json persisted the custom prefix on disk.
	metaPath := filepath.Join(nodeDir, "partitions", partID, mountMetaFileName)
	rawMeta, err := os.ReadFile(metaPath)
	if err != nil {
		t.Fatalf("read %s: %v", metaPath, err)
	}
	var savedMeta persistedMountMeta
	if err := json.Unmarshal(rawMeta, &savedMeta); err != nil || savedMeta.ObjstorePrefix != "custom-tenant/cluster1/"+partID {
		t.Fatalf("unexpected mount_meta.json (%s): %+v (err=%v)", string(rawMeta), savedMeta, err)
	}

	// SIGKILL node-1 and restart it immediately (still without -s3-prefix).
	nodeProc.Kill()

	nodeRestarted := startProcess(t, "node-1-restarted", nodeBin,
		"-node-id=node-1",
		"-az=az-1",
		"-controlplane-url="+cpURL,
		"-data-dir="+nodeDir,
		"-http-listen="+nodeHTTP,
		"-advertise-http-addr="+nodeURL,
		"-s3-fs-dir="+objDir,
		"-heartbeat-interval=150ms",
	)
	waitV1Healthy(t, nodeURL, nodeRestarted, 20*time.Second)

	// Restarted Cold primary must read all prior data stored under custom-tenant/cluster1!
	for i := 0; i < 10; i++ {
		k := fmt.Sprintf("cpfx-%02d", i)
		want := fmt.Sprintf("val-%02d", i)
		got := jepsenReadMust(t, nodeURL, 0, partID, k, "linearizable")
		if !got.Found || got.Value != want {
			t.Fatalf("post-restart read %s under custom prefix: got %+v, want %q", k, got, want)
		}
	}
	if got := jepsenReadMust(t, nodeURL, 0, partID, "pfx-cas", "linearizable"); !got.Found || got.Value != "v1" {
		t.Fatalf("post-restart CAS key read: got %+v, want v1", got)
	}
	jepsenWriteMust(t, nodeURL, 0, partID, "cpfx-after", "ok")
	if txn := jepsenTxnAppendMust(t, nodeURL, JepsenTxnAppendRequest{
		PartitionID: partID,
		Ops: []JepsenTxnAppendOpRequest{
			{Type: "append", Key: "pfx-list", Value: int64Ptr(99)},
			{Type: "r", Key: "pfx-list"},
		},
	}); len(txn.Ops) != 2 || txn.Ops[1].Result == nil || !reflect.DeepEqual(*txn.Ops[1].Result, []int64{42, 99}) {
		t.Fatalf("post-restart TxnAppend failed: %+v", txn)
	}
}

// Regression test for Round-3 Item #2a (Codex P2):
// ReplaceSafekeeper must not discard /v1/admin/update-safekeepers failures for
// the active primary; it must return WrapIrreversible so ReconcileOnce retries
// idempotently until the primary's endpoint list is refreshed.
func TestReplaceSafekeeper_PrimaryUpdateFailureIsIrreversibleAndRetryable(t *testing.T) {
	ctx := context.Background()
	store := controlplane.NewMemoryStore()

	var (
		mu             sync.Mutex
		members        = []safekeeper.Member{{ID: 1, Addr: "127.0.0.1:21401"}, {ID: 2, Addr: "127.0.0.1:21402"}, {ID: 3, Addr: "127.0.0.1:21403"}}
		addCalls       int
		removeCalls    int
		updateAttempts int
		failFirstUpd   = true
		gotAddrs       []string
	)

	newSKMock := func(id uint64) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/v1/health":
				writeJSON(w, http.StatusOK, SafekeeperHealthResponse{OK: true, Status: "ok", RaftNodeID: id})
			case "/v1/safekeeper/open-group":
				writeJSON(w, http.StatusOK, SafekeeperStatus{NodeID: id, PartitionID: "p-upd", Epoch: 1})
			case "/v1/safekeeper/members":
				mu.Lock()
				cp := append([]safekeeper.Member(nil), members...)
				mu.Unlock()
				writeJSON(w, http.StatusOK, SafekeeperMembersResponse{PartitionID: "p-upd", Epoch: 1, LeaderID: 2, Members: cp})
			case "/v1/safekeeper/add-voter":
				var req SafekeeperAddVoterRequest
				_ = json.NewDecoder(r.Body).Decode(&req)
				mu.Lock()
				addCalls++
				members = append(members, safekeeper.Member{ID: req.NodeID, Addr: req.Addr})
				mu.Unlock()
				writeJSON(w, http.StatusOK, map[string]any{"ok": true})
			case "/v1/safekeeper/remove-node":
				var req SafekeeperRemoveNodeRequest
				_ = json.NewDecoder(r.Body).Decode(&req)
				mu.Lock()
				removeCalls++
				filtered := members[:0]
				for _, m := range members {
					if m.ID != req.NodeID {
						filtered = append(filtered, m)
					}
				}
				members = filtered
				mu.Unlock()
				writeJSON(w, http.StatusOK, map[string]any{"ok": true})
			default:
				http.NotFound(w, r)
			}
		}))
	}

	sk2 := newSKMock(2)
	defer sk2.Close()
	sk3 := newSKMock(3)
	defer sk3.Close()
	sk4 := newSKMock(4)
	defer sk4.Close()

	primarySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/admin/update-safekeepers" {
			http.NotFound(w, r)
			return
		}
		var req AdminUpdateSafekeepersRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		mu.Lock()
		updateAttempts++
		shouldFail := failFirstUpd && updateAttempts == 1
		if !shouldFail {
			gotAddrs = append([]string(nil), req.SafekeeperAddrs...)
		}
		mu.Unlock()
		if shouldFail {
			writeAPIError(w, http.StatusServiceUnavailable, errCodeClosed, "primary restarting")
			return
		}
		writeJSON(w, http.StatusOK, AdminPartitionStatus{PartitionID: "p-upd", Epoch: 1})
	}))
	defer primarySrv.Close()

	st := controlplane.NewClusterState()
	st.Nodes["n1"] = &controlplane.NodeInfo{NodeID: "n1", AZ: "az-1", Addr: primarySrv.URL, Role: controlplane.NodeRoleCompute, Health: controlplane.NodeHealthy}
	st.Nodes["1"] = &controlplane.NodeInfo{NodeID: "1", AZ: "az-1", Addr: "http://127.0.0.1:1", SafekeeperAddr: "127.0.0.1:21401", Role: controlplane.NodeRoleSafekeeper, Health: controlplane.NodeDead}
	st.Nodes["2"] = &controlplane.NodeInfo{NodeID: "2", AZ: "az-2", Addr: sk2.URL, SafekeeperAddr: "127.0.0.1:21402", Role: controlplane.NodeRoleSafekeeper, Health: controlplane.NodeHealthy}
	st.Nodes["3"] = &controlplane.NodeInfo{NodeID: "3", AZ: "az-3", Addr: sk3.URL, SafekeeperAddr: "127.0.0.1:21403", Role: controlplane.NodeRoleSafekeeper, Health: controlplane.NodeHealthy}
	st.Nodes["4"] = &controlplane.NodeInfo{NodeID: "4", AZ: "az-1", Addr: sk4.URL, SafekeeperAddr: "127.0.0.1:21404", Role: controlplane.NodeRoleSafekeeper, Health: controlplane.NodeHealthy}
	if _, err := store.CompareAndSwap(ctx, "", st); err != nil {
		t.Fatalf("seed store: %v", err)
	}

	exec, err := NewRemoteClusterExecutor(RemoteClusterExecutorConfig{Store: store})
	if err != nil {
		t.Fatalf("NewRemoteClusterExecutor: %v", err)
	}
	part := &controlplane.PartitionDescriptor{
		PartitionID:       "p-upd",
		Tier:              controlplane.TierHot,
		Epoch:             1,
		PrimaryNodeID:     "n1",
		SafekeeperNodeIDs: []string{"1", "2", "3"},
	}

	// Attempt 1: ConfChange commits, primary update fails -> MUST return WrapIrreversible!
	err = exec.ReplaceSafekeeper(ctx, part, "1", "4")
	if err == nil || !controlplane.IsIrreversibleTransition(err) {
		t.Fatalf("expected irreversible error when primary update-safekeepers fails, got: %v", err)
	}

	// Attempt 2: Retry skips AddVoter & RemoveNode (already converged) and completes primary update!
	if err := exec.ReplaceSafekeeper(ctx, part, "1", "4"); err != nil {
		t.Fatalf("retry ReplaceSafekeeper failed: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if addCalls != 1 || removeCalls != 1 || updateAttempts != 2 {
		t.Fatalf("unexpected call counts: add=%d remove=%d update=%d (want 1, 1, 2)", addCalls, removeCalls, updateAttempts)
	}
	wantAddrs := []string{sk4.URL, sk2.URL, sk3.URL}
	if !reflect.DeepEqual(gotAddrs, wantAddrs) {
		t.Fatalf("primary updated safekeeper addrs = %v, want %v", gotAddrs, wantAddrs)
	}
}

// Regression test for Round-3 Item #2b (Codex P2):
// RemoteSafekeeperLoglet must treat HTTP 409 node_evicted as retryable against
// surviving voters and rotate preferredIdx away from the evicted peer.
func TestRemoteSafekeeperLoglet_RotatesAwayFromEvictedPeer(t *testing.T) {
	ctx := context.Background()

	var (
		mu          sync.Mutex
		evictedHits int
		voterHits   int
	)
	evictedSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/status") {
			writeJSON(w, http.StatusOK, SafekeeperStatus{NodeID: 1, PartitionID: "p-evict", Epoch: 1})
			return
		}
		mu.Lock()
		evictedHits++
		mu.Unlock()
		writeAPIError(w, http.StatusConflict, errCodeNodeEvicted, safekeeper.ErrNodeEvicted.Error())
	}))
	defer evictedSrv.Close()

	voterSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/status") {
			writeJSON(w, http.StatusOK, SafekeeperStatus{NodeID: 2, PartitionID: "p-evict", Epoch: 1})
			return
		}
		mu.Lock()
		voterHits++
		mu.Unlock()
		writeJSON(w, http.StatusOK, safekeeperWatermarkResponse{
			Watermark: replication.Watermark{PartitionID: "p-evict", Epoch: 1, Index: 7},
		})
	}))
	defer voterSrv.Close()

	rl, err := NewRemoteSafekeeperLoglet(ctx, RemoteSafekeeperConfig{
		PartitionID: "p-evict",
		Epoch:       1,
		Addrs:       []string{evictedSrv.URL, voterSrv.URL},
	})
	if err != nil {
		t.Fatalf("NewRemoteSafekeeperLoglet: %v", err)
	}
	defer func() { _ = rl.Close() }()

	// First call hits evicted peer 0, fails over to surviving voter peer 1, and rotates preferredIdx!
	wm1, err := rl.Watermark(ctx)
	if err != nil {
		t.Fatalf("Watermark #1 failed despite surviving voter: %v", err)
	}
	if wm1.Index != 7 {
		t.Fatalf("Watermark #1 = %+v, want index 7", wm1)
	}

	mu.Lock()
	evAfter1 := evictedHits
	voAfter1 := voterHits
	mu.Unlock()
	if evAfter1 != 1 || voAfter1 != 1 {
		t.Fatalf("after Watermark #1: evictedHits=%d voterHits=%d, want 1, 1", evAfter1, voAfter1)
	}

	// Second call must go straight to preferred surviving voter peer 1 (0 additional evicted hits!).
	wm2, err := rl.Watermark(ctx)
	if err != nil || wm2.Index != 7 {
		t.Fatalf("Watermark #2 = (%+v, %v), want index 7 nil", wm2, err)
	}

	mu.Lock()
	evAfter2 := evictedHits
	voAfter2 := voterHits
	mu.Unlock()
	if evAfter2 != 1 || voAfter2 != 2 {
		t.Fatalf("after Watermark #2: evictedHits=%d voterHits=%d, want 1, 2 (must stay rotated away from evicted peer)", evAfter2, voAfter2)
	}
}

// Regression test for Round-4 Codex P1:
// When a dynamic compute primary restarts while a partition is in
// PartitionMigrating (ActionMigrateTier), BOTH startup restoreAssignedPartitions
// and AdminDemoteToCold / AdminPromoteToHot recover idempotently (whether the
// restart occurred before or after the data-plane tier switch) so ReconcileOnce
// completes the migration cleanly with 0 lost writes.
func TestTierMigration_PrimaryRestartWhileMigrating_ReconcileCompletesLosslessly(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	baseDir := t.TempDir()
	objDir := filepath.Join(baseDir, "objstore")
	nodeDir := filepath.Join(baseDir, "node-1")

	store := controlplane.NewMemoryStore()
	exec, err := NewRemoteClusterExecutor(RemoteClusterExecutorConfig{
		Store:  store,
		Prefix: "mig-rec",
	})
	if err != nil {
		t.Fatalf("NewRemoteClusterExecutor: %v", err)
	}
	plannerCfg := controlplane.DefaultPlannerConfig()
	plannerCfg.WarmStandbyCount = -1 // focus on single primary + 3 safekeepers
	plannerCfg.MoveCooldown = 0
	ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store:          store,
		Executor:       exec,
		PlannerConfig:  plannerCfg,
		SuspectTimeout: 30 * time.Second,
		DeadTimeout:    60 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewController: %v", err)
	}
	cpSrv, err := controlplane.NewServer(ctrl, controlplane.ServerConfig{})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	cpHTTP := httptest.NewServer(cpSrv.Handler())
	defer cpHTTP.Close()

	// Start 3 Safekeepers registered with the in-process Control Plane.
	skIDs := []string{"sk-1", "sk-2", "sk-3"}
	azs := []string{"az-1", "az-2", "az-3"}
	skURLs := make([]string, 3)
	for i := 0; i < 3; i++ {
		srv, err := NewSafekeeperServer(SafekeeperServerConfig{
			ControlPlaneURL:    cpHTTP.URL,
			ControlPlaneNodeID: skIDs[i],
			AZ:                 azs[i],
			HTTPAddr:           "127.0.0.1:0",
			RaftAddr:           "127.0.0.1:0",
			DataDir:            filepath.Join(baseDir, skIDs[i]),
			HeartbeatInterval:  time.Hour,
			DisableWALSync:     true,
		})
		if err != nil {
			t.Fatalf("NewSafekeeperServer %s: %v", skIDs[i], err)
		}
		skURLs[i] = srv.HTTPURL()
		t.Cleanup(func() { _ = srv.Close(context.Background()) })
	}

	nodeHTTPAddr := reserveLoopbackAddr(t)
	startPrimary := func() *Node {
		n, err := NewNode(ctx, NodeConfig{
			ControlPlaneURL:    cpHTTP.URL,
			ControlPlaneNodeID: "node-1",
			AZ:                 "az-1",
			DataDir:            nodeDir,
			HTTPAddr:           nodeHTTPAddr,
			AdvertiseHTTPAddr:  "http://" + nodeHTTPAddr,
			S3:                 S3Config{FSDir: objDir},
			HeartbeatInterval:  time.Hour,
			DisableWALSync:     true,
		})
		if err != nil {
			t.Fatalf("NewNode(node-1): %v", err)
		}
		return n
	}

	n1 := startPrimary()
	const partID = "p-mig-rec"

	part, err := ctrl.CreatePartition(ctx, partID, controlplane.TierHot)
	if err != nil {
		_ = n1.Close(context.Background())
		t.Fatalf("CreatePartition: %v", err)
	}
	if err := exec.MountPartition(ctx, part); err != nil {
		_ = n1.Close(context.Background())
		t.Fatalf("MountPartition: %v", err)
	}

	// Write 15 KV keys + CAS + TxnAppend in Hot Epoch 1.
	for i := 0; i < 15; i++ {
		jepsenWriteMust(t, n1.HTTPURL(), 0, partID, fmt.Sprintf("mr-%02d", i), fmt.Sprintf("hot-e1-%02d", i))
	}
	if cas := jepsenCASMust(t, n1.HTTPURL(), JepsenCASRequest{
		PartitionID:    partID,
		Key:            "mr-cas",
		ExpectedExists: false,
		NewValue:       "v1",
	}); !cas.Swapped {
		_ = n1.Close(context.Background())
		t.Fatalf("Epoch 1 CAS failed: %+v", cas)
	}
	if txn := jepsenTxnAppendMust(t, n1.HTTPURL(), JepsenTxnAppendRequest{
		PartitionID: partID,
		Ops: []JepsenTxnAppendOpRequest{
			{Type: "append", Key: "mr-list", Value: int64Ptr(1)},
			{Type: "r", Key: "mr-list"},
		},
	}); len(txn.Ops) != 2 || txn.Ops[1].Result == nil || !reflect.DeepEqual(*txn.Ops[1].Result, []int64{1}) {
		_ = n1.Close(context.Background())
		t.Fatalf("Epoch 1 TxnAppend failed: %+v", txn)
	}

	// Phase A: Simulate crash mid Hot -> Cold migration (PartitionMigrating in
	// store before Cold Epoch 2 was created) and restart primary n1!
	st, tok, err := store.Load(ctx)
	if err != nil {
		_ = n1.Close(context.Background())
		t.Fatalf("store.Load: %v", err)
	}
	pMut := st.Partitions[partID]
	pMut.State = controlplane.PartitionMigrating
	pMut.PendingAction = controlplane.ActionMigrateTier
	pMut.TargetTier = controlplane.TierCold
	pMut.PendingEpoch = 2
	pMut.MigrationID = "mig-hot-to-cold-e2"
	pMut.MigrationAttempt = 1
	pMut.MigrationIrreversible = true
	pMut.MigrationOwner = ""
	pMut.MigrationLeaseUntil = time.Time{}
	pMut.Version++
	if _, err := store.CompareAndSwap(ctx, tok, st); err != nil {
		_ = n1.Close(context.Background())
		t.Fatalf("store.CAS PartitionMigrating Hot->Cold: %v", err)
	}

	if err := n1.Close(ctx); err != nil {
		t.Fatalf("close n1 before Phase A restart: %v", err)
	}
	n1 = startPrimary()

	// ReconcileOnce must resume and complete Hot -> Cold (Epoch 2) cleanly!
	if _, err := ctrl.ReconcileOnce(ctx); err != nil {
		_ = n1.Close(context.Background())
		t.Fatalf("ReconcileOnce Hot->Cold recovery failed: %v", err)
	}
	pAfterCold, err := ctrl.GetPartition(ctx, partID)
	if err != nil {
		_ = n1.Close(context.Background())
		t.Fatalf("GetPartition after Cold recovery: %v", err)
	}
	if pAfterCold.State != controlplane.PartitionActive || pAfterCold.Tier != controlplane.TierCold || pAfterCold.Epoch != 2 {
		_ = n1.Close(context.Background())
		t.Fatalf("unexpected partition state after Cold recovery: %+v", pAfterCold)
	}

	// Verify all 15 Epoch 1 keys survived and write 10 more keys in Cold Epoch 2.
	for i := 0; i < 15; i++ {
		got := jepsenReadMust(t, n1.HTTPURL(), 0, partID, fmt.Sprintf("mr-%02d", i), "linearizable")
		if !got.Found || got.Value != fmt.Sprintf("hot-e1-%02d", i) {
			_ = n1.Close(context.Background())
			t.Fatalf("Cold Epoch 2 read mr-%02d: got %+v", i, got)
		}
	}
	for i := 15; i < 25; i++ {
		jepsenWriteMust(t, n1.HTTPURL(), 0, partID, fmt.Sprintf("mr-%02d", i), fmt.Sprintf("cold-e2-%02d", i))
	}
	if txn := jepsenTxnAppendMust(t, n1.HTTPURL(), JepsenTxnAppendRequest{
		PartitionID: partID,
		Ops: []JepsenTxnAppendOpRequest{
			{Type: "append", Key: "mr-list", Value: int64Ptr(2)},
			{Type: "r", Key: "mr-list"},
		},
	}); len(txn.Ops) != 2 || txn.Ops[1].Result == nil || !reflect.DeepEqual(*txn.Ops[1].Result, []int64{1, 2}) {
		_ = n1.Close(context.Background())
		t.Fatalf("Cold Epoch 2 TxnAppend failed: %+v", txn)
	}

	// Phase B: Simulate crash AFTER Cold -> Hot data-plane handoff completed
	// (Epoch 2 sealed + snapshot cut + Epoch 3 Hot live) but BEFORE Control Plane
	// committed PartitionActive, then restart primary n1!
	st2, tok2, err := store.Load(ctx)
	if err != nil {
		_ = n1.Close(context.Background())
		t.Fatalf("store.Load phase B: %v", err)
	}
	pMut2 := st2.Partitions[partID]
	pMut2.State = controlplane.PartitionMigrating
	pMut2.PendingAction = controlplane.ActionMigrateTier
	pMut2.TargetTier = controlplane.TierHot
	pMut2.PendingEpoch = 3
	pMut2.TargetSafekeeperIDs = append([]string(nil), skIDs...)
	pMut2.MigrationID = "mig-cold-to-hot-e3"
	pMut2.MigrationAttempt = 1
	pMut2.MigrationIrreversible = true
	pMut2.MigrationOwner = ""
	pMut2.MigrationLeaseUntil = time.Time{}
	pMut2.Version++
	if _, err := store.CompareAndSwap(ctx, tok2, st2); err != nil {
		_ = n1.Close(context.Background())
		t.Fatalf("store.CAS PartitionMigrating Cold->Hot: %v", err)
	}

	// Execute the data-plane PromoteToHot directly so Epoch 2 is sealed, snapshot
	// cut exported, and Epoch 3 Hot is active on Safekeepers — while Control Plane
	// still has State == PartitionMigrating!
	if err := exec.PromoteToHot(ctx, pMut2.Clone(), skIDs, 3); err != nil {
		_ = n1.Close(context.Background())
		t.Fatalf("exec.PromoteToHot pre-crash: %v", err)
	}

	// Restart primary n1 while Control Plane is still in PartitionMigrating!
	if err := n1.Close(ctx); err != nil {
		t.Fatalf("close n1 before Phase B restart: %v", err)
	}
	n1 = startPrimary()
	t.Cleanup(func() { _ = n1.Close(context.Background()) })

	// ReconcileOnce must recover cleanly and commit TierHot Epoch 3!
	if _, err := ctrl.ReconcileOnce(ctx); err != nil {
		t.Fatalf("ReconcileOnce Cold->Hot post-handoff recovery failed: %v", err)
	}
	pAfterHot, err := ctrl.GetPartition(ctx, partID)
	if err != nil {
		t.Fatalf("GetPartition after Hot recovery: %v", err)
	}
	if pAfterHot.State != controlplane.PartitionActive || pAfterHot.Tier != controlplane.TierHot || pAfterHot.Epoch != 3 {
		t.Fatalf("unexpected partition state after Hot recovery: %+v", pAfterHot)
	}

	// Verify 100% of Epoch 1 + Epoch 2 data survived and Epoch 3 writes succeed!
	for i := 0; i < 25; i++ {
		want := fmt.Sprintf("hot-e1-%02d", i)
		if i >= 15 {
			want = fmt.Sprintf("cold-e2-%02d", i)
		}
		got := jepsenReadMust(t, n1.HTTPURL(), 0, partID, fmt.Sprintf("mr-%02d", i), "linearizable")
		if !got.Found || got.Value != want {
			t.Fatalf("Hot Epoch 3 read mr-%02d: got %+v, want %q", i, got, want)
		}
	}
	jepsenWriteMust(t, n1.HTTPURL(), 0, partID, "mr-e3", "hot-e3-ok")
	if txn := jepsenTxnAppendMust(t, n1.HTTPURL(), JepsenTxnAppendRequest{
		PartitionID: partID,
		Ops: []JepsenTxnAppendOpRequest{
			{Type: "append", Key: "mr-list", Value: int64Ptr(3)},
			{Type: "r", Key: "mr-list"},
		},
	}); len(txn.Ops) != 2 || txn.Ops[1].Result == nil || !reflect.DeepEqual(*txn.Ops[1].Result, []int64{1, 2, 3}) {
		t.Fatalf("Hot Epoch 3 TxnAppend failed: %+v", txn)
	}

	// Phase C: Also verify direct unmounted AdminDemoteToCold auto-mounts and
	// succeeds on a fresh node instance without prior restoreAssignedPartitions.
	freshDir := filepath.Join(baseDir, "node-unmounted")
	unmountedNode, err := NewNode(ctx, NodeConfig{
		ControlPlaneURL:    cpHTTP.URL,
		ControlPlaneNodeID: "node-unmounted",
		AZ:                 "az-2",
		DataDir:            freshDir,
		HTTPAddr:           "127.0.0.1:0",
		S3:                 S3Config{FSDir: objDir},
		HeartbeatInterval:  time.Hour,
		DisableWALSync:     true,
	})
	if err != nil {
		t.Fatalf("NewNode unmountedNode: %v", err)
	}
	t.Cleanup(func() { _ = unmountedNode.Close(context.Background()) })

	stDemote, err := unmountedNode.AdminDemoteToCold(ctx, AdminDemoteToColdRequest{
		PartitionID:         partID,
		NextEpoch:           4,
		Prefix:              "mig-rec/" + partID,
		PrevEpoch:           3,
		PrevSafekeeperAddrs: skURLs,
	})
	if err != nil {
		t.Fatalf("unmounted AdminDemoteToCold failed: %v", err)
	}
	if stDemote.Tier != controlplane.TierCold || stDemote.Epoch != 4 {
		t.Fatalf("unexpected unmounted demote status: %+v", stDemote)
	}
	if got := jepsenReadMust(t, unmountedNode.HTTPURL(), 0, partID, "mr-e3", "linearizable"); !got.Found || got.Value != "hot-e3-ok" {
		t.Fatalf("unmounted demote read mr-e3: got %+v, want hot-e3-ok", got)
	}
}

// Regression test for Round-5 Codex P1 (PRRT_kwDOWU5c2M7E-oAI):
// When a dynamic compute primary (or warm standby) restarts during an in-place
// PartitionMigrating operation (ActionReplaceSafekeeper or ActionReplaceReplica),
// startup restoreAssignedPartitions must restore the current-epoch primary (and
// non-removed standby) using persisted mount_meta.json prefix and (for
// ActionReplaceSafekeeper) the deduplicated union of SafekeeperNodeIDs +
// PendingNewNodeID so ReconcileOnce completes ReplaceSafekeeper +
// /v1/admin/update-safekeepers cleanly with 0 lost writes.
func TestReplaceSafekeeper_PrimaryRestartWhileMigrating_RestoresAndCompletes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	baseDir := t.TempDir()
	objDir := filepath.Join(baseDir, "objstore")
	node1Dir := filepath.Join(baseDir, "node-1")
	node2Dir := filepath.Join(baseDir, "node-2")

	store := controlplane.NewMemoryStore()
	exec, err := NewRemoteClusterExecutor(RemoteClusterExecutorConfig{
		Store:  store,
		Prefix: "skmig-custom",
	})
	if err != nil {
		t.Fatalf("NewRemoteClusterExecutor: %v", err)
	}
	plannerCfg := controlplane.DefaultPlannerConfig()
	plannerCfg.WarmStandbyCount = 1
	plannerCfg.MoveCooldown = 0
	ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store:          store,
		Executor:       exec,
		PlannerConfig:  plannerCfg,
		SuspectTimeout: 30 * time.Second,
		DeadTimeout:    60 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewController: %v", err)
	}
	cpSrv, err := controlplane.NewServer(ctrl, controlplane.ServerConfig{})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	cpHTTP := httptest.NewServer(cpSrv.Handler())
	defer cpHTTP.Close()

	// Start 3 Safekeepers (sk-1, sk-2, sk-3) across 3 AZs.
	skIDs := []string{"sk-1", "sk-2", "sk-3"}
	azs := []string{"az-1", "az-2", "az-3"}
	skSrvs := make([]*SafekeeperServer, 3)
	for i := 0; i < 3; i++ {
		srv, err := NewSafekeeperServer(SafekeeperServerConfig{
			ControlPlaneURL:    cpHTTP.URL,
			ControlPlaneNodeID: skIDs[i],
			AZ:                 azs[i],
			HTTPAddr:           "127.0.0.1:0",
			RaftAddr:           "127.0.0.1:0",
			DataDir:            filepath.Join(baseDir, skIDs[i]),
			HeartbeatInterval:  time.Hour,
			DisableWALSync:     true,
		})
		if err != nil {
			t.Fatalf("NewSafekeeperServer %s: %v", skIDs[i], err)
		}
		skSrvs[i] = srv
		iCopy := i
		t.Cleanup(func() {
			if skSrvs[iCopy] != nil {
				_ = skSrvs[iCopy].Close(context.Background())
			}
		})
	}

	node1Addr := reserveLoopbackAddr(t)
	node2Addr := reserveLoopbackAddr(t)
	startCompute := func(nodeID, az, dir, addr string) *Node {
		n, err := NewNode(ctx, NodeConfig{
			ControlPlaneURL:    cpHTTP.URL,
			ControlPlaneNodeID: nodeID,
			AZ:                 az,
			DataDir:            dir,
			HTTPAddr:           addr,
			AdvertiseHTTPAddr:  "http://" + addr,
			S3:                 S3Config{FSDir: objDir},
			HeartbeatInterval:  time.Hour,
			DisableWALSync:     true,
		})
		if err != nil {
			t.Fatalf("NewNode(%s): %v", nodeID, err)
		}
		return n
	}

	n1 := startCompute("node-1", "az-1", node1Dir, node1Addr)
	n2 := startCompute("node-2", "az-2", node2Dir, node2Addr)

	const partID = "p-sk-mig"
	part, err := ctrl.CreatePartition(ctx, partID, controlplane.TierHot)
	if err != nil {
		_ = n1.Close(context.Background())
		_ = n2.Close(context.Background())
		t.Fatalf("CreatePartition: %v", err)
	}
	if err := exec.MountPartition(ctx, part); err != nil {
		_ = n1.Close(context.Background())
		_ = n2.Close(context.Background())
		t.Fatalf("MountPartition: %v", err)
	}

	// Determine which compute node was chosen as primary vs warm standby.
	primaryNode, standbyNode := n1, n2
	primaryID, primaryAZ, primaryDir, primaryAddr := "node-1", "az-1", node1Dir, node1Addr
	standbyID, standbyAZ, standbyDir, standbyAddr := "node-2", "az-2", node2Dir, node2Addr
	if part.PrimaryNodeID == "node-2" {
		primaryNode, standbyNode = n2, n1
		primaryID, primaryAZ, primaryDir, primaryAddr = "node-2", "az-2", node2Dir, node2Addr
		standbyID, standbyAZ, standbyDir, standbyAddr = "node-1", "az-1", node1Dir, node1Addr
	}

	// Write 10 KV keys + TxnAppend before Safekeeper replacement.
	for i := 0; i < 10; i++ {
		jepsenWriteMust(t, primaryNode.HTTPURL(), 0, partID, fmt.Sprintf("skm-%02d", i), fmt.Sprintf("pre-%02d", i))
	}
	if txn := jepsenTxnAppendMust(t, primaryNode.HTTPURL(), JepsenTxnAppendRequest{
		PartitionID: partID,
		Ops: []JepsenTxnAppendOpRequest{
			{Type: "append", Key: "skm-list", Value: int64Ptr(10)},
			{Type: "r", Key: "skm-list"},
		},
	}); len(txn.Ops) != 2 || txn.Ops[1].Result == nil || !reflect.DeepEqual(*txn.Ops[1].Result, []int64{10}) {
		_ = primaryNode.Close(context.Background())
		_ = standbyNode.Close(context.Background())
		t.Fatalf("pre-migration TxnAppend failed: %+v", txn)
	}

	// Stop sk-1 and boot replacement sk-4 (Join: true) in az-1.
	_ = skSrvs[0].Close(ctx)
	skSrvs[0] = nil

	sk4, err := NewSafekeeperServer(SafekeeperServerConfig{
		ControlPlaneURL:    cpHTTP.URL,
		ControlPlaneNodeID: "sk-4",
		AZ:                 "az-1",
		HTTPAddr:           "127.0.0.1:0",
		RaftAddr:           "127.0.0.1:0",
		DataDir:            filepath.Join(baseDir, "sk-4"),
		Join:               true,
		HeartbeatInterval:  time.Hour,
		DisableWALSync:     true,
	})
	if err != nil {
		_ = primaryNode.Close(context.Background())
		_ = standbyNode.Close(context.Background())
		t.Fatalf("NewSafekeeperServer sk-4: %v", err)
	}
	t.Cleanup(func() { _ = sk4.Close(context.Background()) })

	// Put sk-1 into NodeDead and p-sk-mig into PartitionMigrating with
	// PendingAction == ActionReplaceSafekeeper (sk-1 -> sk-4).
	st, tok, err := store.Load(ctx)
	if err != nil {
		_ = primaryNode.Close(context.Background())
		_ = standbyNode.Close(context.Background())
		t.Fatalf("store.Load: %v", err)
	}
	st.Nodes["sk-1"].Health = controlplane.NodeDead
	pMut := st.Partitions[partID]
	pMut.State = controlplane.PartitionMigrating
	pMut.PendingAction = controlplane.ActionReplaceSafekeeper
	pMut.PendingOldNodeID = "sk-1"
	pMut.PendingNewNodeID = "sk-4"
	pMut.MigrationID = "mig-replace-sk-1-to-4"
	pMut.MigrationAttempt = 1
	pMut.MigrationIrreversible = true
	pMut.MigrationOwner = ""
	pMut.MigrationLeaseUntil = time.Time{}
	pMut.Version++
	if _, err := store.CompareAndSwap(ctx, tok, st); err != nil {
		_ = primaryNode.Close(context.Background())
		_ = standbyNode.Close(context.Background())
		t.Fatalf("store.CAS PartitionMigrating ActionReplaceSafekeeper: %v", err)
	}

	// Restart BOTH primary and warm standby while ActionReplaceSafekeeper is in flight!
	if err := primaryNode.Close(ctx); err != nil {
		t.Fatalf("close primary: %v", err)
	}
	if err := standbyNode.Close(ctx); err != nil {
		t.Fatalf("close standby: %v", err)
	}
	primaryNode = startCompute(primaryID, primaryAZ, primaryDir, primaryAddr)
	t.Cleanup(func() { _ = primaryNode.Close(context.Background()) })
	standbyNode = startCompute(standbyID, standbyAZ, standbyDir, standbyAddr)
	t.Cleanup(func() { _ = standbyNode.Close(context.Background()) })

	// Both primary and standby must have restored p-sk-mig on startup!
	primMP := primaryNode.getPartition(partID)
	if primMP == nil {
		t.Fatalf("restarted primary did not restore %q during ActionReplaceSafekeeper", partID)
	}
	if standbyNode.getPartition(partID) == nil {
		t.Fatalf("restarted standby did not restore %q during ActionReplaceSafekeeper", partID)
	}
	primMP.mu.Lock()
	gotPrefix := primMP.prefix
	primMP.mu.Unlock()
	if gotPrefix != "skmig-custom/"+partID {
		t.Fatalf("restarted primary prefix = %q, want %q", gotPrefix, "skmig-custom/"+partID)
	}

	// ReconcileOnce must complete ReplaceSafekeeper (AddVoter + RemoveNode +
	// /v1/admin/update-safekeepers on primary & standby) and commit PartitionActive!
	if _, err := ctrl.ReconcileOnce(ctx); err != nil {
		t.Fatalf("ReconcileOnce ActionReplaceSafekeeper recovery failed: %v", err)
	}
	pAfter, err := ctrl.GetPartition(ctx, partID)
	if err != nil {
		t.Fatalf("GetPartition after ReplaceSafekeeper: %v", err)
	}
	if pAfter.State != controlplane.PartitionActive ||
		!slices.Contains(pAfter.SafekeeperNodeIDs, "sk-4") ||
		slices.Contains(pAfter.SafekeeperNodeIDs, "sk-1") {
		t.Fatalf("unexpected partition after ReplaceSafekeeper recovery: %+v", pAfter)
	}

	// Verify 0 lost writes and continued linearizable writes/reads/TxnAppend!
	for i := 0; i < 10; i++ {
		got := jepsenReadMust(t, primaryNode.HTTPURL(), 0, partID, fmt.Sprintf("skm-%02d", i), "linearizable")
		if !got.Found || got.Value != fmt.Sprintf("pre-%02d", i) {
			t.Fatalf("post-recovery read skm-%02d: got %+v", i, got)
		}
	}
	for i := 10; i < 15; i++ {
		jepsenWriteMust(t, primaryNode.HTTPURL(), 0, partID, fmt.Sprintf("skm-%02d", i), fmt.Sprintf("post-%02d", i))
	}
	if txn := jepsenTxnAppendMust(t, primaryNode.HTTPURL(), JepsenTxnAppendRequest{
		PartitionID: partID,
		Ops: []JepsenTxnAppendOpRequest{
			{Type: "append", Key: "skm-list", Value: int64Ptr(20)},
			{Type: "r", Key: "skm-list"},
		},
	}); len(txn.Ops) != 2 || txn.Ops[1].Result == nil || !reflect.DeepEqual(*txn.Ops[1].Result, []int64{10, 20}) {
		t.Fatalf("post-recovery TxnAppend failed: %+v", txn)
	}

	// Also verify ActionReplaceReplica skips restoring PendingOldNodeID while
	// still restoring the primary on restart.
	st3, tok3, err := store.Load(ctx)
	if err != nil {
		t.Fatalf("store.Load for ActionReplaceReplica: %v", err)
	}
	pMut3 := st3.Partitions[partID]
	pMut3.State = controlplane.PartitionMigrating
	pMut3.PendingAction = controlplane.ActionReplaceReplica
	pMut3.PendingOldNodeID = standbyID
	pMut3.PendingNewNodeID = ""
	pMut3.MigrationID = "mig-remove-standby"
	pMut3.Version++
	if _, err := store.CompareAndSwap(ctx, tok3, st3); err != nil {
		t.Fatalf("store.CAS ActionReplaceReplica: %v", err)
	}
	if err := standbyNode.Close(ctx); err != nil {
		t.Fatalf("close standby before ActionReplaceReplica restart: %v", err)
	}
	standbyAfterRemove := startCompute(standbyID, standbyAZ, standbyDir, standbyAddr)
	t.Cleanup(func() { _ = standbyAfterRemove.Close(context.Background()) })
	if standbyAfterRemove.getPartition(partID) != nil {
		t.Fatalf("removed standby %q should NOT be restored during ActionReplaceReplica", standbyID)
	}
}

// Regression test for Round-6 Codex P1 (PRRT_kwDOWU5c2M7E-7RF):
// When a successor-epoch snapshot manifest (ConsensusEpoch >= NextEpoch) has
// already been published before a crash prior to metadata commit, retrying
// AdminPromoteReplica on an unmounted node must skip PrevEpoch seal and
// exportSealedRecoverySnapshot completely and mount directly on NextEpoch
// without hitting ErrStaleEpoch.
func TestAdminPromoteReplica_SkipsPrevEpochRecoveryWhenSuccessorSnapshotExists(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	baseDir := t.TempDir()
	objDir := filepath.Join(baseDir, "objstore")

	cpStub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/partitions" && r.Method == http.MethodGet {
			writeJSON(w, http.StatusOK, map[string]any{"partitions": []any{}})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
	}))
	defer cpStub.Close()

	newDynamicNode := func(nodeID, dir string) *Node {
		n, err := NewNode(ctx, NodeConfig{
			ControlPlaneURL:    cpStub.URL,
			ControlPlaneNodeID: nodeID,
			OwnerID:            nodeID,
			AZ:                 "az-1",
			DataDir:            dir,
			HTTPAddr:           "127.0.0.1:0",
			S3:                 S3Config{FSDir: objDir},
			HeartbeatInterval:  time.Hour,
			DisableWALSync:     true,
		})
		if err != nil {
			t.Fatalf("NewNode(%s): %v", nodeID, err)
		}
		return n
	}

	// 1. Hot tier: publish Epoch 2 snapshot, then call AdminPromoteReplica(PrevEpoch=1, NextEpoch=2)
	// on a fresh unmounted node with intentionally unreachable PrevSafekeeperAddrs to prove
	// PrevEpoch seal + recovery is completely skipped!
	raftAddrs := []string{reserveLoopbackAddr(t), reserveLoopbackAddr(t), reserveLoopbackAddr(t)}
	peers := map[uint64]string{1: raftAddrs[0], 2: raftAddrs[1], 3: raftAddrs[2]}
	skURLs := make([]string, 3)
	for i := 0; i < 3; i++ {
		srv, err := NewSafekeeperServer(SafekeeperServerConfig{
			NodeID:         uint64(i + 1),
			HTTPAddr:       "127.0.0.1:0",
			RaftAddr:       raftAddrs[i],
			DataDir:        filepath.Join(baseDir, fmt.Sprintf("sk-%d", i+1)),
			Peers:          peers,
			DisableWALSync: true,
		})
		if err != nil {
			t.Fatalf("NewSafekeeperServer %d: %v", i+1, err)
		}
		skURLs[i] = srv.HTTPURL()
		t.Cleanup(func() { _ = srv.Close(context.Background()) })
	}

	const hotPart = "p-succ-snap-hot"
	const hotPrefix = "succ-snap/" + hotPart

	nodeA := newDynamicNode("node-a", filepath.Join(baseDir, "node-a"))
	if _, err := nodeA.AdminMount(ctx, AdminMountRequest{
		PartitionID:     hotPart,
		Epoch:           1,
		Tier:            controlplane.TierHot,
		Role:            virtuallog.RolePrimary,
		SafekeeperAddrs: skURLs,
		Prefix:          hotPrefix,
	}); err != nil {
		_ = nodeA.Close(context.Background())
		t.Fatalf("nodeA AdminMount epoch 1: %v", err)
	}
	jepsenWriteMust(t, nodeA.HTTPURL(), 0, hotPart, "k1", "v1-e1")
	if err := nodeA.Close(ctx); err != nil {
		t.Fatalf("close nodeA: %v", err)
	}

	// Promote on nodeA2 (Epoch 1 -> Epoch 2), write k2, publish Epoch 2 snapshot, then crash/close!
	nodeA2 := newDynamicNode("node-a2", filepath.Join(baseDir, "node-a2"))
	if _, err := nodeA2.AdminPromoteReplica(ctx, AdminPromoteReplicaRequest{
		PartitionID:         hotPart,
		PrevEpoch:           1,
		NextEpoch:           2,
		Tier:                controlplane.TierHot,
		SafekeeperAddrs:     skURLs,
		PrevSafekeeperAddrs: skURLs,
		Prefix:              hotPrefix,
	}); err != nil {
		_ = nodeA2.Close(context.Background())
		t.Fatalf("nodeA2 AdminPromoteReplica -> epoch 2: %v", err)
	}
	jepsenWriteMust(t, nodeA2.HTTPURL(), 0, hotPart, "k2", "v2-e2")
	// Publish a successor-epoch snapshot (ConsensusEpoch == 2)!
	if _, _, err := nodeA2.getPartition(hotPart).host.CheckpointCut(ctx); err != nil {
		_ = nodeA2.Close(context.Background())
		t.Fatalf("nodeA2 CheckpointCut epoch 2: %v", err)
	}
	if err := nodeA2.Close(ctx); err != nil {
		t.Fatalf("close nodeA2: %v", err)
	}

	// Retry AdminPromoteReplica(PrevEpoch=1, NextEpoch=2) on fresh unmounted nodeB
	// with unreachable PrevSafekeeperAddrs: must skip PrevEpoch recovery cleanly!
	nodeB := newDynamicNode("node-b", filepath.Join(baseDir, "node-b"))
	t.Cleanup(func() { _ = nodeB.Close(context.Background()) })

	stHot, err := nodeB.AdminPromoteReplica(ctx, AdminPromoteReplicaRequest{
		PartitionID:         hotPart,
		PrevEpoch:           1,
		NextEpoch:           2,
		Tier:                controlplane.TierHot,
		SafekeeperAddrs:     skURLs,
		PrevSafekeeperAddrs: []string{"http://127.0.0.1:1"},
		Prefix:              hotPrefix,
	})
	if err != nil {
		t.Fatalf("nodeB AdminPromoteReplica with existing Epoch 2 snapshot failed: %v", err)
	}
	if stHot.Epoch != 2 || stHot.Tier != controlplane.TierHot {
		t.Fatalf("unexpected nodeB promoted status: %+v", stHot)
	}
	for k, want := range map[string]string{"k1": "v1-e1", "k2": "v2-e2"} {
		if got := jepsenReadMust(t, nodeB.HTTPURL(), 0, hotPart, k, "linearizable"); !got.Found || got.Value != want {
			t.Fatalf("nodeB read %s: got %+v, want %q", k, got, want)
		}
	}
	jepsenWriteMust(t, nodeB.HTTPURL(), 0, hotPart, "k3", "v3-e2")
	if got := jepsenReadMust(t, nodeB.HTTPURL(), 0, hotPart, "k3", "linearizable"); !got.Found || got.Value != "v3-e2" {
		t.Fatalf("nodeB read k3: got %+v, want v3-e2", got)
	}

	// 2. Cold tier: publish Epoch 2 snapshot, close, then retry AdminPromoteReplica(PrevEpoch=1, NextEpoch=2)
	// on an unmounted node with the same OwnerID -> must skip PrevEpoch recovery without ErrStaleEpoch!
	const coldPart = "p-succ-snap-cold"
	const coldPrefix = "succ-snap/" + coldPart

	cold1 := newDynamicNode("cold-owner-1", filepath.Join(baseDir, "cold-1"))
	if _, err := cold1.AdminMount(ctx, AdminMountRequest{
		PartitionID: coldPart,
		Epoch:       1,
		Tier:        controlplane.TierCold,
		Role:        virtuallog.RolePrimary,
		Prefix:      coldPrefix,
	}); err != nil {
		_ = cold1.Close(context.Background())
		t.Fatalf("cold1 AdminMount epoch 1: %v", err)
	}
	jepsenWriteMust(t, cold1.HTTPURL(), 0, coldPart, "c1", "cv1-e1")
	if err := cold1.Close(ctx); err != nil {
		t.Fatalf("close cold1: %v", err)
	}

	cold2 := newDynamicNode("cold-owner-2", filepath.Join(baseDir, "cold-2"))
	if _, err := cold2.AdminPromoteReplica(ctx, AdminPromoteReplicaRequest{
		PartitionID: coldPart,
		PrevEpoch:   1,
		NextEpoch:   2,
		Tier:        controlplane.TierCold,
		Prefix:      coldPrefix,
	}); err != nil {
		_ = cold2.Close(context.Background())
		t.Fatalf("cold2 AdminPromoteReplica -> epoch 2: %v", err)
	}
	jepsenWriteMust(t, cold2.HTTPURL(), 0, coldPart, "c2", "cv2-e2")
	if _, _, err := cold2.getPartition(coldPart).host.CheckpointCut(ctx); err != nil {
		_ = cold2.Close(context.Background())
		t.Fatalf("cold2 CheckpointCut epoch 2: %v", err)
	}
	if err := cold2.Close(ctx); err != nil {
		t.Fatalf("close cold2: %v", err)
	}

	// Retry AdminPromoteReplica(PrevEpoch=1, NextEpoch=2) on fresh unmounted cold2Retry!
	cold2Retry := newDynamicNode("cold-owner-2", filepath.Join(baseDir, "cold-2-retry"))
	t.Cleanup(func() { _ = cold2Retry.Close(context.Background()) })

	stCold, err := cold2Retry.AdminPromoteReplica(ctx, AdminPromoteReplicaRequest{
		PartitionID: coldPart,
		PrevEpoch:   1,
		NextEpoch:   2,
		Tier:        controlplane.TierCold,
		Prefix:      coldPrefix,
	})
	if err != nil {
		t.Fatalf("cold2Retry AdminPromoteReplica with existing Epoch 2 snapshot failed: %v", err)
	}
	if stCold.Epoch != 2 || stCold.Tier != controlplane.TierCold {
		t.Fatalf("unexpected cold2Retry promoted status: %+v", stCold)
	}
	for k, want := range map[string]string{"c1": "cv1-e1", "c2": "cv2-e2"} {
		if got := jepsenReadMust(t, cold2Retry.HTTPURL(), 0, coldPart, k, "linearizable"); !got.Found || got.Value != want {
			t.Fatalf("cold2Retry read %s: got %+v, want %q", k, got, want)
		}
	}
	jepsenWriteMust(t, cold2Retry.HTTPURL(), 0, coldPart, "c3", "cv3-e2")
	if got := jepsenReadMust(t, cold2Retry.HTTPURL(), 0, coldPart, "c3", "linearizable"); !got.Found || got.Value != "cv3-e2" {
		t.Fatalf("cold2Retry read c3: got %+v, want cv3-e2", got)
	}
}

// Regression test for Round-7 Codex P2 (PRRT_kwDOWU5c2M7E_PZd):
// Dynamic compute nodes must reclaim closed mount-* directories on shutdown AND
// reclaim orphaned mount-* directories under NODE.LOCK during startup (e.g.,
// left behind by SIGKILL) while preserving mount_meta.json so custom prefixes
// and repeated restarts never leak disk space.
func TestDynamicNode_ReclaimsOrphanedMountDirsAcrossRestartsPreservingMeta(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	baseDir := t.TempDir()
	objDir := filepath.Join(baseDir, "objstore")
	nodeDir := filepath.Join(baseDir, "node-1")

	const partID = "p-reclaim"
	const customPrefix = "reclaim-tenant/" + partID

	var (
		mu       sync.Mutex
		assigned []*controlplane.PartitionDescriptor
	)
	cpStub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/partitions" && r.Method == http.MethodGet {
			mu.Lock()
			list := append([]*controlplane.PartitionDescriptor(nil), assigned...)
			mu.Unlock()
			writeJSON(w, http.StatusOK, map[string]any{"partitions": list})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
	}))
	defer cpStub.Close()

	listMountDirs := func(pID string) []string {
		entries, err := os.ReadDir(filepath.Join(nodeDir, "partitions", pID))
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil
			}
			t.Fatalf("ReadDir(%s): %v", pID, err)
		}
		var out []string
		for _, e := range entries {
			if e.IsDir() && strings.HasPrefix(e.Name(), "mount-") {
				out = append(out, e.Name())
			}
		}
		return out
	}

	startNode := func() *Node {
		n, err := NewNode(ctx, NodeConfig{
			ControlPlaneURL:    cpStub.URL,
			ControlPlaneNodeID: "node-1",
			OwnerID:            "node-1",
			AZ:                 "az-1",
			DataDir:            nodeDir,
			HTTPAddr:           "127.0.0.1:0",
			S3:                 S3Config{FSDir: objDir},
			HeartbeatInterval:  time.Hour,
			DisableWALSync:     true,
		})
		if err != nil {
			t.Fatalf("NewNode: %v", err)
		}
		return n
	}

	// 1. Mount partition with custom prefix and write data.
	n1 := startNode()
	if _, err := n1.AdminMount(ctx, AdminMountRequest{
		PartitionID: partID,
		Epoch:       1,
		Tier:        controlplane.TierCold,
		Role:        virtuallog.RolePrimary,
		Prefix:      customPrefix,
	}); err != nil {
		_ = n1.Close(context.Background())
		t.Fatalf("AdminMount: %v", err)
	}
	jepsenWriteMust(t, n1.HTTPURL(), 0, partID, "rk1", "rv1")

	if dirs := listMountDirs(partID); len(dirs) != 1 {
		_ = n1.Close(context.Background())
		t.Fatalf("mount dirs while open = %v, want 1", dirs)
	}

	// 2. Graceful Close must reclaim the closed mount-* dir while preserving mount_meta.json!
	if err := n1.Close(ctx); err != nil {
		t.Fatalf("n1.Close: %v", err)
	}
	if dirs := listMountDirs(partID); len(dirs) != 0 {
		t.Fatalf("mount dirs after graceful Close = %v, want 0", dirs)
	}
	metaPath := filepath.Join(nodeDir, "partitions", partID, mountMetaFileName)
	if _, err := os.Stat(metaPath); err != nil {
		t.Fatalf("mount_meta.json missing after Close: %v", err)
	}

	// 3. Simulate SIGKILL crash leaving orphaned mount-* directories behind!
	for _, orphan := range []string{
		filepath.Join(nodeDir, "partitions", partID, "mount-orphan-1"),
		filepath.Join(nodeDir, "partitions", partID, "mount-orphan-2"),
		filepath.Join(nodeDir, "partitions", "p-unassigned", "mount-orphan-3"),
	} {
		if err := os.MkdirAll(orphan, 0o755); err != nil {
			t.Fatalf("create orphan dir %s: %v", orphan, err)
		}
		if err := os.WriteFile(filepath.Join(orphan, "LOCK"), []byte("stale"), 0o600); err != nil {
			t.Fatalf("write orphan file: %v", err)
		}
	}

	// Configure control plane to assign p-reclaim to node-1 on startup restore.
	mu.Lock()
	assigned = []*controlplane.PartitionDescriptor{{
		PartitionID:   partID,
		Tier:          controlplane.TierCold,
		Epoch:         1,
		PrimaryNodeID: "node-1",
		State:         controlplane.PartitionActive,
	}}
	mu.Unlock()

	// 4. Restart node: stale mount-* dirs must be reclaimed under NODE.LOCK while
	// mount_meta.json is preserved and restores data under customPrefix!
	n2 := startNode()
	dirsAfterRestart := listMountDirs(partID)
	if len(dirsAfterRestart) != 1 {
		_ = n2.Close(context.Background())
		t.Fatalf("mount dirs after restart = %v, want exactly 1 fresh mount-* dir", dirsAfterRestart)
	}
	if dirsAfterRestart[0] == "mount-orphan-1" || dirsAfterRestart[0] == "mount-orphan-2" {
		_ = n2.Close(context.Background())
		t.Fatalf("stale orphan dir was not reclaimed: %v", dirsAfterRestart)
	}
	if unassignedDirs := listMountDirs("p-unassigned"); len(unassignedDirs) != 0 {
		_ = n2.Close(context.Background())
		t.Fatalf("unassigned orphan mount dirs not reclaimed: %v", unassignedDirs)
	}
	if got := jepsenReadMust(t, n2.HTTPURL(), 0, partID, "rk1", "linearizable"); !got.Found || got.Value != "rv1" {
		_ = n2.Close(context.Background())
		t.Fatalf("post-restart read rk1 under preserved custom prefix: got %+v, want rv1", got)
	}

	// 5. Closing n2 reclaims the fresh mount-* dir cleanly as well!
	if err := n2.Close(ctx); err != nil {
		t.Fatalf("n2.Close: %v", err)
	}
	if dirs := listMountDirs(partID); len(dirs) != 0 {
		t.Fatalf("mount dirs after second Close = %v, want 0", dirs)
	}
	if _, err := os.Stat(metaPath); err != nil {
		t.Fatalf("mount_meta.json missing after second Close: %v", err)
	}
}

// Regression test for CodeRabbit Item #1 (Jepsen linearizability ambiguity):
// Once Propose has been invoked on a primary, ErrEpochSealed and ErrFenced must
// return ambiguous=true and MUST NEVER re-forward the mutation to another node.
func TestJepsenMutation_SealedOrFencedAfterPropose_IsAmbiguousAndNeverReforwards(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Unit check of writeJepsenOpError ambiguity semantics for mutations vs reads.
	for _, tc := range []struct {
		name       string
		err        error
		isMutation bool
		wantAmbig  bool
	}{
		{name: "sealed_mutation", err: virtuallog.ErrEpochSealed, isMutation: true, wantAmbig: true},
		{name: "fenced_mutation", err: virtuallog.ErrFenced, isMutation: true, wantAmbig: true},
		{name: "sealed_read", err: virtuallog.ErrEpochSealed, isMutation: false, wantAmbig: false},
		{name: "fenced_read", err: virtuallog.ErrFenced, isMutation: false, wantAmbig: false},
		{name: "readonly_mutation", err: virtuallog.ErrReadOnlyReplica, isMutation: true, wantAmbig: false},
	} {
		rec := httptest.NewRecorder()
		writeJepsenOpError(rec, tc.err, tc.isMutation)
		var resp JepsenErrorResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("%s: unmarshal error resp: %v", tc.name, err)
		}
		if resp.Ambiguous != tc.wantAmbig {
			t.Fatalf("%s: ambiguous=%v, want %v (resp=%+v)", tc.name, resp.Ambiguous, tc.wantAmbig, resp)
		}
	}

	// End-to-end check on a live Cold primary whose epoch is externally sealed/fenced:
	// all 4 mutation endpoints must return ambiguous=true and NEVER forward to successor!
	baseDir := t.TempDir()
	objDir := filepath.Join(baseDir, "objstore")
	const partID = "p-ambig"
	const prefix = "partitions/" + partID

	var (
		mu           sync.Mutex
		forwardCalls int
	)
	successorSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		forwardCalls++
		mu.Unlock()
		writeJSON(w, http.StatusOK, JepsenWriteResponse{OK: true})
	}))
	defer successorSrv.Close()

	cpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/partitions" && r.Method == http.MethodGet {
			writeJSON(w, http.StatusOK, map[string]any{"partitions": []any{}})
			return
		}
		if r.URL.Path == "/v1/partitions/"+partID+"/route" {
			writeJSON(w, http.StatusOK, controlplane.PartitionRoute{
				PartitionID: partID,
				Tier:        controlplane.TierCold,
				Epoch:       2,
				State:       controlplane.PartitionActive,
				Primary:     &controlplane.NodeEndpoint{NodeID: "node-2", Addr: successorSrv.URL},
			})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
	}))
	defer cpSrv.Close()

	n1, err := NewNode(ctx, NodeConfig{
		ControlPlaneURL:    cpSrv.URL,
		ControlPlaneNodeID: "node-1",
		OwnerID:            "node-1",
		AZ:                 "az-1",
		DataDir:            filepath.Join(baseDir, "node-1"),
		HTTPAddr:           "127.0.0.1:0",
		S3:                 S3Config{FSDir: objDir},
		HeartbeatInterval:  time.Hour,
		DisableWALSync:     true,
	})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	t.Cleanup(func() { _ = n1.Close(context.Background()) })

	if _, err := n1.AdminMount(ctx, AdminMountRequest{
		PartitionID: partID,
		Epoch:       1,
		Tier:        controlplane.TierCold,
		Role:        virtuallog.RolePrimary,
		Prefix:      prefix,
	}); err != nil {
		t.Fatalf("AdminMount: %v", err)
	}
	jepsenWriteMust(t, n1.HTTPURL(), 0, partID, "init", "ok")

	// Externally fence Epoch 1 by opening Epoch 2 under a different owner!
	backend, err := objstore.NewFSBackend(objDir)
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	fencer, err := s3cas.Open(ctx, s3cas.Config{
		PartitionID: partID,
		Epoch:       2,
		OwnerID:     "node-2",
		Prefix:      prefix,
		Backend:     backend,
	})
	if err != nil {
		t.Fatalf("s3cas.Open fence epoch 2: %v", err)
	}
	_ = fencer.Close()

	postMutation := func(path string, body any) (int, JepsenErrorResponse) {
		raw, _ := json.Marshal(body)
		resp, err := http.Post(n1.HTTPURL()+path, "application/json", bytes.NewReader(raw))
		if err != nil {
			t.Fatalf("POST %s: %v", path, err)
		}
		defer func() { _ = resp.Body.Close() }()
		b, _ := io.ReadAll(resp.Body)
		var er JepsenErrorResponse
		if err := json.Unmarshal(b, &er); err != nil {
			t.Fatalf("POST %s unmarshal (%s): %v", path, string(b), err)
		}
		return resp.StatusCode, er
	}

	checks := []struct {
		path string
		body any
	}{
		{"/v1/kv/write", JepsenWriteRequest{PartitionID: partID, Key: "k", Value: "v"}},
		{"/v1/kv/delete", JepsenDeleteRequest{PartitionID: partID, Key: "k"}},
		{"/v1/kv/cas", JepsenCASRequest{PartitionID: partID, Key: "k", ExpectedExists: false, NewValue: "v"}},
		{"/v1/txn/append", JepsenTxnAppendRequest{PartitionID: partID, Ops: []JepsenTxnAppendOpRequest{{Type: "append", Key: "l", Value: int64Ptr(1)}}}},
	}
	for _, c := range checks {
		status, er := postMutation(c.path, c.body)
		if status < 400 || !er.Ambiguous {
			t.Fatalf("POST %s after fencing: status=%d resp=%+v, want non-2xx with ambiguous=true", c.path, status, er)
		}
	}

	mu.Lock()
	gotForwards := forwardCalls
	mu.Unlock()
	if gotForwards != 0 {
		t.Fatalf("fenced mutation re-forwarded %d times, want 0", gotForwards)
	}
}

// Regression test for CodeRabbit Item #2:
// forwardToPrimary must explicitly populate "partition_id" with the resolved
// partition ID in the forwarded JSON payload so the primary always targets the
// exact ingress-selected partition.
func TestJepsenForwardToPrimary_PopulatesResolvedPartitionID(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	var (
		mu             sync.Mutex
		forwardedBody  map[string]any
		forwardedCount int
	)
	primarySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var decoded map[string]any
		_ = json.Unmarshal(raw, &decoded)
		mu.Lock()
		forwardedBody = decoded
		forwardedCount++
		mu.Unlock()
		writeJSON(w, http.StatusOK, JepsenWriteResponse{OK: true})
	}))
	defer primarySrv.Close()

	cpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/partitions":
			writeJSON(w, http.StatusOK, map[string]any{"partitions": []any{}})
		case "/v1/partitions/7/route":
			writeAPIError(w, http.StatusNotFound, errCodeNotFound, "not found")
		case "/v1/partitions/p7/route":
			writeJSON(w, http.StatusOK, controlplane.PartitionRoute{
				PartitionID: "p7",
				Tier:        controlplane.TierHot,
				Epoch:       1,
				State:       controlplane.PartitionActive,
				Primary:     &controlplane.NodeEndpoint{NodeID: "primary-1", Addr: primarySrv.URL},
			})
		default:
			writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
		}
	}))
	defer cpSrv.Close()

	ingress, err := NewNode(ctx, NodeConfig{
		ControlPlaneURL:    cpSrv.URL,
		ControlPlaneNodeID: "ingress-1",
		AZ:                 "az-1",
		DataDir:            filepath.Join(t.TempDir(), "ingress"),
		HTTPAddr:           "127.0.0.1:0",
		HeartbeatInterval:  time.Hour,
	})
	if err != nil {
		t.Fatalf("NewNode ingress: %v", err)
	}
	t.Cleanup(func() { _ = ingress.Close(context.Background()) })

	// Send numeric partition: 7 without partition_id; ingress resolves "p7" and forwards.
	resp, err := http.Post(ingress.HTTPURL()+"/v1/kv/write", "application/json",
		strings.NewReader(`{"partition":7,"key":"k","value":"v"}`))
	if err != nil {
		t.Fatalf("POST /v1/kv/write: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d, want 200", resp.StatusCode)
	}

	mu.Lock()
	defer mu.Unlock()
	if forwardedCount != 1 {
		t.Fatalf("forwardedCount=%d, want 1", forwardedCount)
	}
	if got, _ := forwardedBody["partition_id"].(string); got != "p7" {
		t.Fatalf("forwarded partition_id=%q (body=%v), want %q", got, forwardedBody, "p7")
	}
}

// Regression test for CodeRabbit Item #3:
// In unmounted TierCold failover, if s3cas.Open(NextEpoch) returns an error
// when NextEpoch's manifest already exists in object storage, AdminPromoteReplica
// must wrap the error with controlplane.WrapIrreversible.
func TestAdminPromoteReplica_ColdOpenErrorAfterEpochActiveIsIrreversible(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	baseDir := t.TempDir()
	objDir := filepath.Join(baseDir, "objstore")
	const partID = "p-cold-irrev"
	const prefix = "partitions/" + partID

	backend, err := objstore.NewFSBackend(objDir)
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	// Pre-claim Cold Epoch 2 under a different owner ("other-owner").
	claimed, err := s3cas.Open(ctx, s3cas.Config{
		PartitionID: partID,
		Epoch:       2,
		OwnerID:     "other-owner",
		Prefix:      prefix,
		Backend:     backend,
	})
	if err != nil {
		t.Fatalf("s3cas.Open epoch 2: %v", err)
	}
	_ = claimed.Close()

	cpStub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/partitions" && r.Method == http.MethodGet {
			writeJSON(w, http.StatusOK, map[string]any{"partitions": []any{}})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
	}))
	defer cpStub.Close()

	n, err := NewNode(ctx, NodeConfig{
		ControlPlaneURL:    cpStub.URL,
		ControlPlaneNodeID: "node-b",
		OwnerID:            "node-b",
		AZ:                 "az-2",
		DataDir:            filepath.Join(baseDir, "node-b"),
		HTTPAddr:           "127.0.0.1:0",
		S3:                 S3Config{FSDir: objDir},
		HeartbeatInterval:  time.Hour,
	})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	t.Cleanup(func() { _ = n.Close(context.Background()) })

	_, err = n.AdminPromoteReplica(ctx, AdminPromoteReplicaRequest{
		PartitionID: partID,
		PrevEpoch:   1,
		NextEpoch:   2,
		Tier:        controlplane.TierCold,
		Prefix:      prefix,
	})
	if err == nil || !controlplane.IsIrreversibleTransition(err) {
		t.Fatalf("expected irreversible error when NextEpoch manifest already exists, got: %v", err)
	}
}

// Regression test for CodeRabbit Item #4:
// NodeConfig validation must require explicit non-empty ControlPlaneNodeID
// whenever ControlPlaneURL is configured.
func TestNodeConfig_RequiresControlPlaneNodeIDWhenControlPlaneURLSet(t *testing.T) {
	_, err := (NodeConfig{
		ControlPlaneURL: "http://127.0.0.1:9000",
		DataDir:         t.TempDir(),
	}).withDefaultsAndValidate()
	if !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig when ControlPlaneNodeID is empty, got: %v", err)
	}
}

// Regression test for CodeRabbit Item #5:
// Amortized append inside a single TxnAppend transaction must preserve exact
// point-in-time read snapshots (no slice aliasing) and element ordering.
func TestTxnAppend_ManyAppendsInSingleTxn_PreservesReadsAndOrder(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	baseDir := t.TempDir()
	objDir := filepath.Join(baseDir, "objstore")
	cpStub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/partitions" && r.Method == http.MethodGet {
			writeJSON(w, http.StatusOK, map[string]any{"partitions": []any{}})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
	}))
	defer cpStub.Close()

	n, err := NewNode(ctx, NodeConfig{
		ControlPlaneURL:    cpStub.URL,
		ControlPlaneNodeID: "node-txn",
		AZ:                 "az-1",
		DataDir:            filepath.Join(baseDir, "node-txn"),
		HTTPAddr:           "127.0.0.1:0",
		S3:                 S3Config{FSDir: objDir},
		HeartbeatInterval:  time.Hour,
		DisableWALSync:     true,
	})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	t.Cleanup(func() { _ = n.Close(context.Background()) })

	const partID = "p-txn-many"
	if _, err := n.AdminMount(ctx, AdminMountRequest{
		PartitionID: partID,
		Epoch:       1,
		Tier:        controlplane.TierCold,
		Role:        virtuallog.RolePrimary,
	}); err != nil {
		t.Fatalf("AdminMount: %v", err)
	}

	const count = 40
	ops := make([]JepsenTxnAppendOpRequest, 0, count*2)
	for i := 1; i <= count; i++ {
		ops = append(ops,
			JepsenTxnAppendOpRequest{Type: "append", Key: "seq", Value: int64Ptr(int64(i))},
			JepsenTxnAppendOpRequest{Type: "r", Key: "seq"},
		)
	}
	res := jepsenTxnAppendMust(t, n.HTTPURL(), JepsenTxnAppendRequest{
		PartitionID: partID,
		Ops:         ops,
	})
	if len(res.Ops) != count*2 {
		t.Fatalf("len(res.Ops) = %d, want %d", len(res.Ops), count*2)
	}
	for i := 1; i <= count; i++ {
		readOp := res.Ops[i*2-1]
		if readOp.Result == nil || len(*readOp.Result) != i {
			t.Fatalf("op[%d] read len=%v, want %d", i*2-1, readOp.Result, i)
		}
		for j := 0; j < i; j++ {
			if (*readOp.Result)[j] != int64(j+1) {
				t.Fatalf("op[%d][%d] = %d, want %d (aliasing or ordering bug)", i*2-1, j, (*readOp.Result)[j], j+1)
			}
		}
	}
}

// Regression test for CodeRabbit Item #6:
// Static single-partition nodes must fail closed when AdminMount or
// AdminPromoteReplica is invoked for a different (non-static) partition ID.
func TestStaticSinglePartitionNode_RejectsDynamicAdminMountForOtherPartition(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	baseDir := t.TempDir()
	objDir := filepath.Join(baseDir, "objstore")
	n, err := NewNode(ctx, NodeConfig{
		Mode:           ModeCloudCold,
		PartitionID:    "p-static",
		Epoch:          1,
		OwnerID:        "static-owner",
		DataDir:        filepath.Join(baseDir, "static-node"),
		HTTPAddr:       "127.0.0.1:0",
		S3:             S3Config{FSDir: objDir},
		DisableWALSync: true,
	})
	if err != nil {
		t.Fatalf("NewNode static: %v", err)
	}
	t.Cleanup(func() { _ = n.Close(context.Background()) })

	if _, err := n.AdminMount(ctx, AdminMountRequest{
		PartitionID: "p-other",
		Epoch:       1,
		Tier:        controlplane.TierCold,
		Role:        virtuallog.RolePrimary,
	}); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for dynamic AdminMount on static node, got: %v", err)
	}

	if _, err := n.AdminPromoteReplica(ctx, AdminPromoteReplicaRequest{
		PartitionID: "p-other",
		PrevEpoch:   1,
		NextEpoch:   2,
		Tier:        controlplane.TierCold,
	}); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for dynamic AdminPromoteReplica on static node, got: %v", err)
	}
}

// Regression test for CodeRabbit Item #7:
// ReplaceSafekeeper must fail closed if the old Safekeeper's Raft ID cannot be
// confirmed (neither cached, matched by address, nor present in /members), while
// still succeeding on post-restart retries when oldNodeID was already removed.
func TestRemoteClusterExecutor_ReplaceSafekeeper_FailsClosedOnUnconfirmedOldRaftID(t *testing.T) {
	ctx := context.Background()
	store := controlplane.NewMemoryStore()

	var (
		mu          sync.Mutex
		members     = []safekeeper.Member{{ID: 99, Addr: "127.0.0.1:29999"}, {ID: 2, Addr: "127.0.0.1:22202"}, {ID: 3, Addr: "127.0.0.1:22203"}}
		addCalls    int
		removeCalls int
	)

	newSKMock := func(id uint64) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/v1/health":
				writeJSON(w, http.StatusOK, SafekeeperHealthResponse{OK: true, Status: "ok", RaftNodeID: id})
			case "/v1/safekeeper/open-group":
				writeJSON(w, http.StatusOK, SafekeeperStatus{NodeID: id, PartitionID: "p-unk", Epoch: 1})
			case "/v1/safekeeper/members":
				mu.Lock()
				cp := append([]safekeeper.Member(nil), members...)
				mu.Unlock()
				writeJSON(w, http.StatusOK, SafekeeperMembersResponse{PartitionID: "p-unk", Epoch: 1, LeaderID: 2, Members: cp})
			case "/v1/safekeeper/add-voter":
				mu.Lock()
				addCalls++
				mu.Unlock()
				writeJSON(w, http.StatusOK, map[string]any{"ok": true})
			case "/v1/safekeeper/remove-node":
				mu.Lock()
				removeCalls++
				mu.Unlock()
				writeJSON(w, http.StatusOK, map[string]any{"ok": true})
			default:
				http.NotFound(w, r)
			}
		}))
	}

	sk2 := newSKMock(2)
	defer sk2.Close()
	sk3 := newSKMock(3)
	defer sk3.Close()
	sk4 := newSKMock(4)
	defer sk4.Close()

	st := controlplane.NewClusterState()
	// sk-custom has empty SafekeeperAddr and custom Raft ID 99 != ParseRaftNodeID("sk-custom").
	st.Nodes["sk-custom"] = &controlplane.NodeInfo{NodeID: "sk-custom", AZ: "az-1", Addr: "http://127.0.0.1:1", SafekeeperAddr: "", Role: controlplane.NodeRoleSafekeeper, Health: controlplane.NodeDead}
	st.Nodes["2"] = &controlplane.NodeInfo{NodeID: "2", AZ: "az-2", Addr: sk2.URL, SafekeeperAddr: "127.0.0.1:22202", Role: controlplane.NodeRoleSafekeeper, Health: controlplane.NodeHealthy}
	st.Nodes["3"] = &controlplane.NodeInfo{NodeID: "3", AZ: "az-3", Addr: sk3.URL, SafekeeperAddr: "127.0.0.1:22203", Role: controlplane.NodeRoleSafekeeper, Health: controlplane.NodeHealthy}
	st.Nodes["4"] = &controlplane.NodeInfo{NodeID: "4", AZ: "az-1", Addr: sk4.URL, SafekeeperAddr: "127.0.0.1:22204", Role: controlplane.NodeRoleSafekeeper, Health: controlplane.NodeHealthy}
	if _, err := store.CompareAndSwap(ctx, "", st); err != nil {
		t.Fatalf("seed store: %v", err)
	}

	exec, err := NewRemoteClusterExecutor(RemoteClusterExecutorConfig{Store: store})
	if err != nil {
		t.Fatalf("NewRemoteClusterExecutor: %v", err)
	}
	part := &controlplane.PartitionDescriptor{
		PartitionID:       "p-unk",
		Tier:              controlplane.TierHot,
		Epoch:             1,
		SafekeeperNodeIDs: []string{"sk-custom", "2", "3"},
	}

	// Case 1: Unconfirmed old Raft ID (99 not matched by cache, addr, or ParseRaftNodeID) -> MUST fail closed!
	err = exec.ReplaceSafekeeper(ctx, part, "sk-custom", "4")
	if !errors.Is(err, controlplane.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument on unconfirmed old raft_id, got: %v", err)
	}
	mu.Lock()
	if addCalls != 0 || removeCalls != 0 {
		mu.Unlock()
		t.Fatalf("expected 0 mutating calls before failing closed, got add=%d remove=%d", addCalls, removeCalls)
	}
	// Case 2: Post-restart retry where old Raft ID was already removed and members == {2, 3, 4}:
	members = []safekeeper.Member{{ID: 2, Addr: "127.0.0.1:22202"}, {ID: 3, Addr: "127.0.0.1:22203"}, {ID: 4, Addr: "127.0.0.1:22204"}}
	mu.Unlock()

	if err := exec.ReplaceSafekeeper(ctx, part, "sk-custom", "4"); err != nil {
		t.Fatalf("post-restart already-removed retry failed: %v", err)
	}
}

// Regression test for CodeRabbit Item #8:
// Calling OpenGroup on an already-open group with updated peer addresses must
// atomically persist the updated group_meta.json before acknowledging HTTP 200.
func TestSafekeeper_OpenGroupUpdatesPersistedGroupMetaOnAlreadyOpenGroup(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "sk-meta")
	srv, err := NewSafekeeperServer(SafekeeperServerConfig{
		NodeID:         1,
		HTTPAddr:       "127.0.0.1:0",
		RaftAddr:       "127.0.0.1:0",
		DataDir:        dataDir,
		DisableWALSync: true,
	})
	if err != nil {
		t.Fatalf("NewSafekeeperServer: %v", err)
	}
	defer func() { _ = srv.Close(context.Background()) }()

	initialPeers := map[uint64]string{
		1: srv.RaftAddr(),
		2: "127.0.0.1:21111",
		3: "127.0.0.1:21112",
	}
	if _, err := srv.OpenGroup(SafekeeperOpenGroupRequest{
		PartitionID: "p-meta-upd",
		Epoch:       1,
		Peers:       initialPeers,
	}); err != nil {
		t.Fatalf("initial OpenGroup: %v", err)
	}

	// Update peer 2's address on the already-open group.
	updatedPeers := map[uint64]string{
		1: srv.RaftAddr(),
		2: "127.0.0.1:22222",
		3: "127.0.0.1:21112",
	}
	if _, err := srv.OpenGroup(SafekeeperOpenGroupRequest{
		PartitionID: "p-meta-upd",
		Epoch:       1,
		Peers:       updatedPeers,
	}); err != nil {
		t.Fatalf("second OpenGroup update: %v", err)
	}

	walDir, err := srv.walDirFor("p-meta-upd", 1)
	if err != nil {
		t.Fatalf("walDirFor: %v", err)
	}
	persisted, err := loadPersistedGroupMeta(walDir)
	if err != nil || persisted == nil {
		t.Fatalf("loadPersistedGroupMeta: (%+v, %v)", persisted, err)
	}
	if got := persisted.Peers[2]; got != "127.0.0.1:22222" {
		t.Fatalf("persisted group_meta.json peer 2 = %q, want %q", got, "127.0.0.1:22222")
	}
}

// Regression test for CodeRabbit Item #9:
// SafekeeperServer with AdminBearerToken configured must return 401 Unauthorized
// on missing/wrong bearer tokens for /v1/safekeeper/* admin endpoints and 200 OK
// for valid tokens, while keeping /v1/health open.
func TestSafekeeper_AdminBearerToken_EnforcesAuth(t *testing.T) {
	srv, err := NewSafekeeperServer(SafekeeperServerConfig{
		NodeID:           1,
		HTTPAddr:         "127.0.0.1:0",
		RaftAddr:         "127.0.0.1:0",
		DataDir:          filepath.Join(t.TempDir(), "sk-auth"),
		AdminBearerToken: "secret-admin-token-123",
		DisableWALSync:   true,
	})
	if err != nil {
		t.Fatalf("NewSafekeeperServer: %v", err)
	}
	defer func() { _ = srv.Close(context.Background()) }()

	client := &http.Client{Timeout: 5 * time.Second}

	// /v1/health stays open without token.
	hResp, err := client.Get(srv.HTTPURL() + "/v1/health")
	if err != nil {
		t.Fatalf("GET /v1/health: %v", err)
	}
	_ = hResp.Body.Close()
	if hResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/health status=%d, want 200", hResp.StatusCode)
	}

	openBody, _ := json.Marshal(SafekeeperOpenGroupRequest{
		PartitionID: "p-auth",
		Epoch:       1,
		Peers:       map[uint64]string{1: srv.RaftAddr()},
	})

	doReq := func(method, path, authHeader string, body []byte) int {
		var r io.Reader
		if body != nil {
			r = bytes.NewReader(body)
		}
		req, err := http.NewRequest(method, srv.HTTPURL()+path, r)
		if err != nil {
			t.Fatalf("NewRequest %s %s: %v", method, path, err)
		}
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		if authHeader != "" {
			req.Header.Set("Authorization", authHeader)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", method, path, err)
		}
		_ = resp.Body.Close()
		return resp.StatusCode
	}

	// Missing and wrong bearer tokens must be rejected with 401 Unauthorized.
	if st := doReq(http.MethodPost, "/v1/safekeeper/open-group", "", openBody); st != http.StatusUnauthorized {
		t.Fatalf("open-group without token: status=%d, want 401", st)
	}
	if st := doReq(http.MethodPost, "/v1/safekeeper/open-group", "Bearer wrong-token", openBody); st != http.StatusUnauthorized {
		t.Fatalf("open-group with wrong token: status=%d, want 401", st)
	}
	if st := doReq(http.MethodGet, "/v1/safekeeper/members?partition=p-auth&epoch=1", "", nil); st != http.StatusUnauthorized {
		t.Fatalf("members without token: status=%d, want 401", st)
	}

	// Valid bearer token must succeed with 200 OK.
	if st := doReq(http.MethodPost, "/v1/safekeeper/open-group", "Bearer secret-admin-token-123", openBody); st != http.StatusOK {
		t.Fatalf("open-group with valid token: status=%d, want 200", st)
	}
	if st := doReq(http.MethodGet, "/v1/safekeeper/members?partition=p-auth&epoch=1", "Bearer secret-admin-token-123", nil); st != http.StatusOK {
		t.Fatalf("members with valid token: status=%d, want 200", st)
	}
}

// Regression test for Round-8 Codex P2 (PRRT_kwDOWU5c2M7FAlla):
// RemoteClusterExecutor must send Authorization: Bearer <SafekeeperAdminToken>
// on Safekeeper admin HTTP calls (/v1/safekeeper/open-group, /add-voter,
// /remove-node, /members), fail with 401 when mismatched, and avoid leaking
// the Safekeeper token to compute-node /v1/admin/* endpoints.
func TestRemoteClusterExecutor_SafekeeperAdminToken_AuthenticatesSafekeeperAdminEndpoints(t *testing.T) {
	ctx := context.Background()
	const secret = "cp-safekeeper-admin-secret"

	// Real token-protected SafekeeperServer.
	skSrv, err := NewSafekeeperServer(SafekeeperServerConfig{
		NodeID:           1,
		HTTPAddr:         "127.0.0.1:0",
		RaftAddr:         "127.0.0.1:0",
		DataDir:          filepath.Join(t.TempDir(), "sk-exec-auth"),
		AdminBearerToken: secret,
		DisableWALSync:   true,
	})
	if err != nil {
		t.Fatalf("NewSafekeeperServer: %v", err)
	}
	defer func() { _ = skSrv.Close(context.Background()) }()

	// Mock compute node verifying the Safekeeper token is NOT leaked to /v1/admin/*.
	var (
		mu              sync.Mutex
		computeGotAuth  string
		computeGotMount bool
	)
	computeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/admin/mount" {
			mu.Lock()
			computeGotAuth = r.Header.Get("Authorization")
			computeGotMount = true
			mu.Unlock()
			writeJSON(w, http.StatusOK, AdminPartitionStatus{PartitionID: "p-sk-tok", Epoch: 1})
			return
		}
		http.NotFound(w, r)
	}))
	defer computeSrv.Close()

	store := controlplane.NewMemoryStore()
	st := controlplane.NewClusterState()
	st.Nodes["sk-1"] = &controlplane.NodeInfo{
		NodeID:         "sk-1",
		AZ:             "az-1",
		Addr:           skSrv.HTTPURL(),
		SafekeeperAddr: skSrv.RaftAddr(),
		Role:           controlplane.NodeRoleSafekeeper,
		Health:         controlplane.NodeHealthy,
	}
	st.Nodes["n-1"] = &controlplane.NodeInfo{
		NodeID: "n-1",
		AZ:     "az-1",
		Addr:   computeSrv.URL,
		Role:   controlplane.NodeRoleCompute,
		Health: controlplane.NodeHealthy,
	}
	if _, err := store.CompareAndSwap(ctx, "", st); err != nil {
		t.Fatalf("seed store: %v", err)
	}

	part := &controlplane.PartitionDescriptor{
		PartitionID:       "p-sk-tok",
		Tier:              controlplane.TierHot,
		Epoch:             1,
		PrimaryNodeID:     "n-1",
		SafekeeperNodeIDs: []string{"sk-1"},
	}

	// Mismatched token must fail with 401 Unauthorized.
	badExec, err := NewRemoteClusterExecutor(RemoteClusterExecutorConfig{
		Store:                store,
		SafekeeperAdminToken: "wrong-secret",
	})
	if err != nil {
		t.Fatalf("NewRemoteClusterExecutor bad: %v", err)
	}
	err = badExec.MountPartition(ctx, part)
	var httpErr *remoteHTTPError
	if err == nil || !errors.As(err, &httpErr) || httpErr.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected HTTP 401 with wrong SafekeeperAdminToken, got: %v", err)
	}

	// Valid token must open the group on Safekeeper, mount compute without leaking
	// Authorization header, and authenticate GET /v1/safekeeper/members.
	goodExec, err := NewRemoteClusterExecutor(RemoteClusterExecutorConfig{
		Store:                store,
		SafekeeperAdminToken: secret,
	})
	if err != nil {
		t.Fatalf("NewRemoteClusterExecutor good: %v", err)
	}
	if err := goodExec.MountPartition(ctx, part); err != nil {
		t.Fatalf("MountPartition with valid SafekeeperAdminToken failed: %v", err)
	}
	var membersResp SafekeeperMembersResponse
	if _, err := goodExec.getJSON(ctx, skSrv.HTTPURL()+"/v1/safekeeper/members?partition=p-sk-tok&epoch=1", &membersResp); err != nil {
		t.Fatalf("GET /v1/safekeeper/members with valid SafekeeperAdminToken failed: %v", err)
	}
	if len(membersResp.Members) != 1 || membersResp.Members[0].ID != 1 {
		t.Fatalf("unexpected members response: %+v", membersResp)
	}

	mu.Lock()
	defer mu.Unlock()
	if !computeGotMount {
		t.Fatalf("expected compute node /v1/admin/mount to be called")
	}
	if computeGotAuth != "" {
		t.Fatalf("SafekeeperAdminToken leaked to compute /v1/admin/mount: Authorization=%q", computeGotAuth)
	}
}

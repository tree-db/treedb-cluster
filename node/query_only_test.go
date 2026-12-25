package node_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/engine/mvcc"
	"treedb.dev/objstore"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/distexec"
	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/node"
	"github.com/tree-db/treedb-distributed/rangedir"
	"github.com/tree-db/treedb-distributed/txn"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

type queryOnlyTestDoc struct {
	ID       string    `json:"id"`
	Category string    `json:"category"`
	Region   string    `json:"region"`
	Amount   float64   `json:"amount"`
	Text     string    `json:"text"`
	Vector   []float32 `json:"vector"`
}

func TestQueryOnlyWorker_OffloadsAnalyticalGroupBy(t *testing.T) {
	ctx := context.Background()

	// 1. Control-plane role contract: NodeRoleQueryOnly is valid, never eligible
	//    for OLTP compute primaries/replicas or Safekeeper Raft voters.
	if !controlplane.NodeRoleQueryOnly.Valid() {
		t.Fatalf("NodeRoleQueryOnly.Valid() = false, want true")
	}
	if controlplane.NodeRoleQueryOnly.SupportsCompute() {
		t.Fatalf("NodeRoleQueryOnly.SupportsCompute() = true, want false")
	}
	if controlplane.NodeRoleQueryOnly.SupportsSafekeeper() {
		t.Fatalf("NodeRoleQueryOnly.SupportsSafekeeper() = true, want false")
	}

	// Verify Planner never assigns Raft voters or OLTP primaries/replicas to query-only nodes.
	now := time.Unix(1_700_000_000, 0).UTC()
	st := controlplane.NewClusterState()
	st.Nodes["n1"] = &controlplane.NodeInfo{NodeID: "n1", AZ: "az-1", Role: controlplane.NodeRoleCombined, Health: controlplane.NodeHealthy, LastHeartbeat: now}
	st.Nodes["n2"] = &controlplane.NodeInfo{NodeID: "n2", AZ: "az-2", Role: controlplane.NodeRoleCombined, Health: controlplane.NodeHealthy, LastHeartbeat: now}
	st.Nodes["n3"] = &controlplane.NodeInfo{NodeID: "n3", AZ: "az-3", Role: controlplane.NodeRoleCombined, Health: controlplane.NodeHealthy, LastHeartbeat: now}
	st.Nodes["qo-1"] = &controlplane.NodeInfo{NodeID: "qo-1", AZ: "az-1", Role: controlplane.NodeRoleQueryOnly, Health: controlplane.NodeHealthy, LastHeartbeat: now}
	st.Nodes["qo-2"] = &controlplane.NodeInfo{NodeID: "qo-2", AZ: "az-2", Role: controlplane.NodeRoleQueryOnly, Health: controlplane.NodeHealthy, LastHeartbeat: now}

	planner := controlplane.NewPlanner(controlplane.DefaultPlannerConfig())
	part, err := planner.PlaceNewPartition(st, "p-oltp-1", controlplane.TierHot)
	if err != nil {
		t.Fatalf("PlaceNewPartition: %v", err)
	}
	if part.PrimaryNodeID == "qo-1" || part.PrimaryNodeID == "qo-2" {
		t.Fatalf("Planner assigned OLTP primary to query-only node %q", part.PrimaryNodeID)
	}
	for _, rid := range part.ReplicaNodeIDs {
		if rid == "qo-1" || rid == "qo-2" {
			t.Fatalf("Planner assigned OLTP replica to query-only node %q", rid)
		}
	}
	for _, sk := range part.SafekeeperNodeIDs {
		if sk == "qo-1" || sk == "qo-2" {
			t.Fatalf("Planner assigned Safekeeper voter to query-only node %q", sk)
		}
	}

	// 2. ParseRole & fail-closed --objstore requirement.
	role, err := node.ParseRole("query-only")
	if err != nil {
		t.Fatalf("ParseRole(query-only): %v", err)
	}
	if role != node.RoleQueryOnly {
		t.Fatalf("ParseRole(query-only) = %q, want %q", role, node.RoleQueryOnly)
	}

	// NewNode with --role=query-only and zero S3/objstore MUST fail closed.
	_, err = node.NewNode(ctx, node.NodeConfig{
		Mode:        node.ModeSelfHosted,
		PartitionID: "p0",
		Role:        node.RoleQueryOnly,
		DataDir:     t.TempDir(),
	})
	if !errors.Is(err, node.ErrObjStoreRequired) || !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("NewNode(query-only without objstore) err = %v, want ErrObjStoreRequired/ErrInvalidConfig", err)
	}

	// NewQueryOnlyHostManager without Backend/S3 MUST fail closed.
	_, err = node.NewQueryOnlyHostManager(ctx, node.QueryOnlyConfig{
		NodeID: "qo-no-s3",
	})
	if !errors.Is(err, node.ErrObjStoreRequired) {
		t.Fatalf("NewQueryOnlyHostManager(no objstore) err = %v, want ErrObjStoreRequired", err)
	}

	// 3. Populate 4 ranges in local OLTP DBs and publish their snapshots to S3/R2.
	backend := objstore.NewMemoryBackend()
	rootPrefix := "cluster-olap"

	meta := controlplane.NewMemoryStore()
	dir, err := rangedir.NewDirectory(meta)
	if err != nil {
		t.Fatalf("NewDirectory: %v", err)
	}
	firstDesc := rangedir.RangeDescriptor{
		RangeID:           1,
		RangeEpoch:        1,
		ConsensusEpoch:    1,
		Voters:            []uint64{1, 2, 3},
		LeaseholderNodeID: 1,
		Tier:              virtuallog.TierHotSafekeeper,
	}
	if _, _, err := dir.BootstrapInitialRange(ctx, firstDesc); err != nil {
		t.Fatalf("BootstrapInitialRange: %v", err)
	}
	cur := firstDesc
	boundaries := [][]byte{[]byte("row/025"), []byte("row/050"), []byte("row/075")}
	for i, splitKey := range boundaries {
		_, right, _, err := dir.CommitSplitDescriptors(ctx, cur.RangeID, cur.RangeEpoch, splitKey, rangedir.RangeID(i+2))
		if err != nil {
			t.Fatalf("CommitSplitDescriptors(%q): %v", splitKey, err)
		}
		cur = right
	}
	rangeCache := rangedir.NewRangeCache(dir)
	if err := rangeCache.Refresh(ctx); err != nil {
		t.Fatalf("RangeCache.Refresh: %v", err)
	}
	descs, _, err := dir.Snapshot(ctx)
	if err != nil {
		t.Fatalf("dir.Snapshot: %v", err)
	}

	clk, err := hlc.NewClock(hlc.Config{})
	if err != nil {
		t.Fatalf("NewClock: %v", err)
	}
	commitTS := clk.Now()
	commitMVCC, err := commitTS.ToMVCCUint64()
	if err != nil {
		t.Fatalf("ToMVCCUint64: %v", err)
	}
	futureTS := clk.Now()
	futureMVCC, err := futureTS.ToMVCCUint64()
	if err != nil {
		t.Fatalf("ToMVCCUint64(future): %v", err)
	}

	categories := []string{"alpha", "beta", "gamma", "delta"}
	regions := []string{"us-east", "eu-west"}
	expectedSum := make(map[string]float64)
	expectedCount := make(map[string]int64)

	// Open 4 OLTP range DBs, write MVCC rows, publish manifests to S3/R2, then
	// verify OLTP primary RPC counter stays strictly 0 during query-only scans.
	var oltpPrimaryRPCs atomic.Int64
	for _, d := range descs {
		oltpDir := filepath.Join(t.TempDir(), d.PartitionID())
		opts := treedb.OptionsFor(treedb.ProfileDurable, oltpDir)
		opts.ValueLog.PointerThreshold = 64
		db, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("treedb.Open(%s): %v", d.PartitionID(), err)
		}
		ms := mvcc.New(db)
		var muts []mvcc.Mutation
		var futureMuts []mvcc.Mutation
		for i := 0; i < 100; i++ {
			key := []byte(fmt.Sprintf("row/%03d", i))
			if !d.ContainsKey(key) {
				continue
			}
			cat := categories[i%len(categories)]
			reg := regions[i%len(regions)]
			amt := float64((i + 1) * 10)
			vec := []float32{float32(i%7) / 7.0, float32((i+3)%11) / 11.0, 1.0}
			txt := fmt.Sprintf("treedb distributed analytical query engine %s %s", cat, reg)
			if i == 42 {
				txt = "quantum neural treedb vector hybrid search benchmark needle"
				vec = []float32{1.0, 0.0, 0.0}
			}
			raw, err := json.Marshal(queryOnlyTestDoc{
				ID:       string(key),
				Category: cat,
				Region:   reg,
				Amount:   amt,
				Text:     txt,
				Vector:   vec,
			})
			if err != nil {
				t.Fatalf("marshal doc: %v", err)
			}
			muts = append(muts, mvcc.Mutation{Key: key, Value: raw})
			if reg == "us-east" {
				expectedSum[cat] += amt
				expectedCount[cat]++
			}
			// Also commit a later version at futureTS that AS OF SYSTEM TIME commitTS MUST NOT see.
			futureRaw, _ := json.Marshal(queryOnlyTestDoc{
				ID:       string(key),
				Category: cat,
				Region:   reg,
				Amount:   amt + 99999,
				Text:     "future overwrite",
				Vector:   vec,
			})
			futureMuts = append(futureMuts, mvcc.Mutation{Key: key, Value: futureRaw})
		}
		if err := ms.CommitAt(commitMVCC, muts, mvcc.CommitRelaxed); err != nil {
			t.Fatalf("CommitAt(%s): %v", d.PartitionID(), err)
		}
		if err := ms.CommitAt(futureMVCC, futureMuts, mvcc.CommitRelaxed); err != nil {
			t.Fatalf("CommitAt future(%s): %v", d.PartitionID(), err)
		}
		// Write an uncommitted WriteIntent that MUST never leak to query-only scans.
		uncommittedIntent := txn.WriteIntent{
			TxnID:         txn.TxnID{9, 9, 9},
			AnchorKey:     []byte("row/000"),
			ProvisionalTS: commitTS,
			Op:            txn.IntentPut,
			Key:           []byte("row/999"),
			Value:         []byte(`{"category":"alpha","region":"us-east","amount":999999}`),
		}
		rawIntent, _ := uncommittedIntent.MarshalBinary()
		if err := db.Set(txn.EncodeIntentKey(uncommittedIntent.Key), rawIntent); err != nil {
			t.Fatalf("set uncommitted intent: %v", err)
		}

		// Publish snapshot to shared rootPrefix objects/<sha256> and per-range manifest.
		manifest, err := objstore.StageIncrementalSnapshot(ctx, db, oltpDir, backend, rootPrefix, nil, objstore.PublishOptions{
			PartitionID:    d.PartitionID(),
			ConsensusEpoch: d.ConsensusEpoch,
			ConsensusTerm:  1,
			ConsensusIndex: 10,
		})
		if err != nil {
			t.Fatalf("StageIncrementalSnapshot(%s): %v", d.PartitionID(), err)
		}
		manifestKey := path.Join("ranges", d.PartitionID(), objstore.DefaultManifestFileName)
		manifestRaw, err := json.Marshal(manifest)
		if err != nil {
			t.Fatalf("marshal manifest: %v", err)
		}
		if err := backend.Put(ctx, path.Join(rootPrefix, manifestKey), manifestRaw, "application/json"); err != nil {
			t.Fatalf("put manifest %s: %v", manifestKey, err)
		}
		if err := db.Close(); err != nil {
			t.Fatalf("close OLTP db: %v", err)
		}
	}

	// 4. Start stateless QueryOnlyHostManager backed by shared NodeColdCache.
	coldCache, err := node.NewNodeColdCache(node.NodeColdCacheConfig{
		RAMBudgetBytes:  16 << 20,
		DiskDir:         filepath.Join(t.TempDir(), "cold-disk-cache"),
		DiskBudgetBytes: 64 << 20,
	})
	if err != nil {
		t.Fatalf("NewNodeColdCache: %v", err)
	}
	defer func() { _ = coldCache.Close() }()

	var routedWriteTarget uint64
	var routedWriteAddr string
	var routedWriteKey []byte

	qo, err := node.NewQueryOnlyHostManager(ctx, node.QueryOnlyConfig{
		NodeID:        "qo-worker-1",
		Backend:       backend,
		Prefix:        rootPrefix,
		ColdCache:     coldCache,
		RangeCache:    rangeCache,
		LocalCacheDir: filepath.Join(t.TempDir(), "qo-mounts"),
		PrimaryAddrResolver: func(nodeID uint64) string {
			return fmt.Sprintf("http://oltp-primary-%d:8080", nodeID)
		},
	})
	if err != nil {
		t.Fatalf("NewQueryOnlyHostManager: %v", err)
	}
	defer func() { _ = qo.Close() }()

	// 5. Execute AS OF SYSTEM TIME analytical GROUP BY pushdown query directly off S3/R2!
	plan := &distexec.DistributedPlan{
		StartKey:       []byte("row/"),
		EndKey:         []byte("row/\xff"),
		ReadTS:         commitTS,
		Isolation:      txn.IsolationSnapshot,
		AsOfSystemTime: true,
		Where:          distexec.Eq("region", "us-east"),
		GroupBy:        []string{"category"},
		Aggregates: []distexec.AggregateSpec{
			{Op: distexec.AggCount, Field: "*", Alias: "cnt"},
			{Op: distexec.AggSum, Field: "amount", Alias: "total_amount"},
			{Op: distexec.AggAvg, Field: "amount", Alias: "avg_amount"},
		},
		OrderBy: []distexec.OrderBySpec{{Field: "category"}},
	}

	res, err := qo.ExecutePlan(ctx, plan)
	if err != nil {
		t.Fatalf("QueryOnlyHostManager.ExecutePlan: %v", err)
	}
	if len(res.Rows) != len(expectedCount) {
		t.Fatalf("GROUP BY rows = %d, want %d: %+v", len(res.Rows), len(expectedCount), res.Rows)
	}
	for _, row := range res.Rows {
		cat, _ := row["category"].(string)
		gotCnt, _ := row["cnt"].(int64)
		gotSum, _ := row["total_amount"].(float64)
		gotAvg, _ := row["avg_amount"].(float64)
		wantCnt := expectedCount[cat]
		wantSum := expectedSum[cat]
		wantAvg := wantSum / float64(wantCnt)
		if gotCnt != wantCnt {
			t.Fatalf("cat=%s cnt=%d want=%d", cat, gotCnt, wantCnt)
		}
		if math.Abs(gotSum-wantSum) > 1e-6 {
			t.Fatalf("cat=%s sum=%f want=%f", cat, gotSum, wantSum)
		}
		if math.Abs(gotAvg-wantAvg) > 1e-6 {
			t.Fatalf("cat=%s avg=%f want=%f", cat, gotAvg, wantAvg)
		}
	}

	// 6. Execute AS OF SYSTEM TIME sharded BM25 + Vector RRF hybrid search directly off S3/R2!
	hybridOut, err := qo.ExecuteHybridSearch(ctx, distexec.HybridSearchConfig{
		StartKey:       []byte("row/"),
		EndKey:         []byte("row/\xff"),
		ReadTS:         commitTS,
		Isolation:      txn.IsolationSnapshot,
		AsOfSystemTime: true,
		QueryText:      "quantum neural needle",
		TextField:      "text",
		QueryVector:    []float32{1.0, 0.0, 0.0},
		VectorField:    "vector",
		VectorMetric:   collections.VectorMetricCosine,
		TopK:           3,
	})
	if err != nil {
		t.Fatalf("QueryOnlyHostManager.ExecuteHybridSearch: %v", err)
	}
	if len(hybridOut.Results) == 0 || !bytes.Equal(hybridOut.Results[0].ID, []byte("row/042")) {
		t.Fatalf("hybrid top-1 = %+v, want row/042", hybridOut.Results)
	}

	// 7. Verify zero Raft votes, zero WAL writes, zero OLTP primary RPCs/load!
	stats := qo.Stats()
	if stats.Role != controlplane.NodeRoleQueryOnly {
		t.Fatalf("stats.Role = %q, want %q", stats.Role, controlplane.NodeRoleQueryOnly)
	}
	if stats.RaftVotes != 0 {
		t.Fatalf("stats.RaftVotes = %d, want 0", stats.RaftVotes)
	}
	if stats.OLTPPrimaryRPCs != 0 || oltpPrimaryRPCs.Load() != 0 {
		t.Fatalf("OLTP primary RPCs = (%d, %d), want 0", stats.OLTPPrimaryRPCs, oltpPrimaryRPCs.Load())
	}
	if stats.WALBytesWritten != 0 {
		t.Fatalf("stats.WALBytesWritten = %d, want 0", stats.WALBytesWritten)
	}
	if stats.MountedRanges != 4 {
		t.Fatalf("stats.MountedRanges = %d, want 4", stats.MountedRanges)
	}

	// 8. Verify accidental write rejection returns WriteRedirectError pointing to active OLTP primary.
	writeErr := qo.RouteWrite(ctx, []byte("row/042"), []byte(`{"amount":1}`))
	var redir *node.WriteRedirectError
	if !errors.Is(writeErr, node.ErrQueryOnlyReadOnly) || !errors.As(writeErr, &redir) {
		t.Fatalf("RouteWrite without WriteRouter err = %v, want *WriteRedirectError wrapping ErrQueryOnlyReadOnly", writeErr)
	}
	if redir.PrimaryNodeID != 1 || redir.PrimaryAddr != "http://oltp-primary-1:8080" {
		t.Fatalf("WriteRedirectError = %+v, want PrimaryNodeID=1 PrimaryAddr=http://oltp-primary-1:8080", redir)
	}

	// 9. Verify optional WriteRouter cleanly forwards accidental writes to the OLTP primary.
	qoForward, err := node.NewQueryOnlyHostManager(ctx, node.QueryOnlyConfig{
		NodeID:     "qo-worker-fwd",
		Backend:    backend,
		Prefix:     rootPrefix,
		ColdCache:  coldCache,
		RangeCache: rangeCache,
		PrimaryAddrResolver: func(nodeID uint64) string {
			return fmt.Sprintf("http://oltp-primary-%d:8080", nodeID)
		},
		WriteRouter: func(_ context.Context, primaryNodeID uint64, primaryAddr string, key, _ []byte) error {
			routedWriteTarget = primaryNodeID
			routedWriteAddr = primaryAddr
			routedWriteKey = bytes.Clone(key)
			return nil
		},
	})
	if err != nil {
		t.Fatalf("NewQueryOnlyHostManager(fwd): %v", err)
	}
	defer func() { _ = qoForward.Close() }()

	if err := qoForward.RouteWrite(ctx, []byte("row/042"), []byte(`{"amount":1}`)); err != nil {
		t.Fatalf("RouteWrite with WriteRouter: %v", err)
	}
	if routedWriteTarget != 1 || routedWriteAddr != "http://oltp-primary-1:8080" || !bytes.Equal(routedWriteKey, []byte("row/042")) {
		t.Fatalf("forwarded write = (node=%d addr=%q key=%q), want (1, http://oltp-primary-1:8080, row/042)", routedWriteTarget, routedWriteAddr, routedWriteKey)
	}
}

func TestNode_QueryOnlyRole_EndToEnd(t *testing.T) {
	ctx := context.Background()

	// Spin up an in-process control-plane HTTP server to verify NodeRoleQueryOnly registration.
	cpStore := controlplane.NewMemoryStore()
	cpCtrl, err := controlplane.NewController(controlplane.ControllerConfig{Store: cpStore})
	if err != nil {
		t.Fatalf("NewController: %v", err)
	}
	cpSrv, err := controlplane.NewServer(cpCtrl, controlplane.ServerConfig{})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	cpHTTPSrv := httptest.NewServer(cpSrv.Handler())
	defer cpHTTPSrv.Close()

	s3Dir := t.TempDir()
	n, err := node.NewNode(ctx, node.NodeConfig{
		Mode:               node.ModeCloudHot,
		ControlPlaneURL:    cpHTTPSrv.URL,
		ControlPlaneNodeID: "qo-node-e2e",
		AZ:                 "az-1",
		Role:               node.RoleQueryOnly,
		DataDir:            t.TempDir(),
		HTTPAddr:           "127.0.0.1:0",
		HeartbeatInterval:  50 * time.Millisecond,
		S3: node.S3Config{
			FSDir:  s3Dir,
			Prefix: "e2e-qo",
		},
	})
	if err != nil {
		t.Fatalf("NewNode(RoleQueryOnly): %v", err)
	}
	defer func() { _ = n.Close(context.Background()) }()

	// Verify ZERO Raft transport, ZERO PartitionHost, non-nil QueryOnlyManager.
	if n.QueryOnlyManager() == nil {
		t.Fatalf("QueryOnlyManager() = nil, want non-nil")
	}
	if n.Host() != nil {
		t.Fatalf("Host() != nil on RoleQueryOnly node")
	}
	if n.RaftAddr() != "" {
		t.Fatalf("RaftAddr() = %q, want empty on RoleQueryOnly node", n.RaftAddr())
	}
	st, err := n.Status()
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if st.Role != node.RoleQueryOnly {
		t.Fatalf("Status().Role = %q, want %q", st.Role, node.RoleQueryOnly)
	}
	if n.QueryOnlyManager().Stats().RaftVotes != 0 || n.QueryOnlyManager().Stats().WALBytesWritten != 0 {
		t.Fatalf("unexpected query-only stats: %+v", n.QueryOnlyManager().Stats())
	}

	// Verify Control Plane registered the node as NodeRoleQueryOnly.
	cpState, _, err := cpStore.Load(ctx)
	if err != nil {
		t.Fatalf("cpStore.Load: %v", err)
	}
	regNode, ok := cpState.Nodes["qo-node-e2e"]
	if !ok {
		t.Fatalf("query-only node qo-node-e2e not registered in Control Plane")
	}
	if regNode.Role != controlplane.NodeRoleQueryOnly {
		t.Fatalf("registered role = %q, want %q", regNode.Role, controlplane.NodeRoleQueryOnly)
	}
	if regNode.Role.SupportsCompute() || regNode.Role.SupportsSafekeeper() {
		t.Fatalf("registered role %q must not support compute or safekeeper", regNode.Role)
	}

	// Verify HTTP write endpoints reject writes cleanly with 409 Conflict.
	client := &http.Client{Timeout: 5 * time.Second}
	putReq, _ := http.NewRequest(http.MethodPut, n.HTTPURL()+"/kv/test-key", strings.NewReader("val"))
	putResp, err := client.Do(putReq)
	if err != nil {
		t.Fatalf("PUT /kv/test-key: %v", err)
	}
	_ = putResp.Body.Close()
	if putResp.StatusCode != http.StatusConflict {
		t.Fatalf("PUT /kv/test-key status = %d, want 409 Conflict", putResp.StatusCode)
	}

	v1Resp, err := client.Post(n.HTTPURL()+"/v1/kv/write", "application/json", strings.NewReader(`{"partition_id":"p0","key":"k","value":"v"}`))
	if err != nil {
		t.Fatalf("POST /v1/kv/write: %v", err)
	}
	_ = v1Resp.Body.Close()
	if v1Resp.StatusCode != http.StatusConflict {
		t.Fatalf("POST /v1/kv/write status = %d, want 409 Conflict", v1Resp.StatusCode)
	}

	mountResp, err := client.Post(n.HTTPURL()+"/v1/admin/mount", "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatalf("POST /v1/admin/mount: %v", err)
	}
	_ = mountResp.Body.Close()
	if mountResp.StatusCode != http.StatusConflict {
		t.Fatalf("POST /v1/admin/mount status = %d, want 409 Conflict", mountResp.StatusCode)
	}
}

func TestQueryOnlyHostManager_ConcurrentScanAndClose_AndMaxStalenessRefresh(t *testing.T) {
	ctx := context.Background()
	backend := objstore.NewMemoryBackend()
	prefix := "qo-refresh"

	meta := controlplane.NewMemoryStore()
	dir, err := rangedir.NewDirectory(meta)
	if err != nil {
		t.Fatalf("NewDirectory: %v", err)
	}
	desc := rangedir.RangeDescriptor{RangeID: 1, RangeEpoch: 1, ConsensusEpoch: 1, Voters: []uint64{1}, LeaseholderNodeID: 1, Tier: virtuallog.TierHotSafekeeper}
	if _, _, err := dir.BootstrapInitialRange(ctx, desc); err != nil {
		t.Fatalf("BootstrapInitialRange: %v", err)
	}
	rc := rangedir.NewRangeCache(dir)
	if err := rc.Refresh(ctx); err != nil {
		t.Fatalf("rc.Refresh: %v", err)
	}

	clk, _ := hlc.NewClock(hlc.Config{})
	t1 := clk.Now()
	t1MVCC, _ := t1.ToMVCCUint64()

	oltpDir := filepath.Join(t.TempDir(), "oltp-r1")
	opts := treedb.OptionsFor(treedb.ProfileDurable, oltpDir)
	opts.ValueLog.PointerThreshold = 64
	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = db.Close() }()
	ms := mvcc.New(db)
	if err := ms.CommitAt(t1MVCC, []mvcc.Mutation{{Key: []byte("k/1"), Value: []byte(`{"v":1}`)}}, mvcc.CommitRelaxed); err != nil {
		t.Fatalf("CommitAt t1: %v", err)
	}
	publish := func(snapID string, prev *objstore.SnapshotManifest) *objstore.SnapshotManifest {
		man, perr := objstore.StageIncrementalSnapshot(ctx, db, oltpDir, backend, prefix, prev, objstore.PublishOptions{
			SnapshotID:  snapID,
			PartitionID: desc.PartitionID(),
		})
		if perr != nil {
			t.Fatalf("StageIncrementalSnapshot(%s): %v", snapID, perr)
		}
		raw, _ := json.Marshal(man)
		if err := backend.Put(ctx, path.Join(prefix, "ranges", desc.PartitionID(), objstore.DefaultManifestFileName), raw, "application/json"); err != nil {
			t.Fatalf("put manifest: %v", err)
		}
		return man
	}
	man1 := publish("snap-v1", nil)

	// 1. Test MaxStaleness auto-refresh.
	qo, err := node.NewQueryOnlyHostManager(ctx, node.QueryOnlyConfig{
		NodeID:       "qo-refresh-worker",
		Backend:      backend,
		Prefix:       prefix,
		RangeCache:   rc,
		MaxStaleness: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewQueryOnlyHostManager: %v", err)
	}
	page1, err := qo.ScanPage(ctx, distexec.ScanPageRequest{Range: desc, ReadTS: t1, AsOfSystemTime: true})
	if err != nil || len(page1.Rows) != 1 {
		t.Fatalf("ScanPage v1 = (%d, %v), want 1 row", len(page1.Rows), err)
	}

	// Publish v2 with a second row and wait past MaxStaleness.
	t2 := clk.Now()
	t2MVCC, _ := t2.ToMVCCUint64()
	if err := ms.CommitAt(t2MVCC, []mvcc.Mutation{{Key: []byte("k/2"), Value: []byte(`{"v":2}`)}}, mvcc.CommitRelaxed); err != nil {
		t.Fatalf("CommitAt t2: %v", err)
	}
	_ = publish("snap-v2", man1)

	time.Sleep(35 * time.Millisecond)
	page2, err := qo.ScanPage(ctx, distexec.ScanPageRequest{Range: desc, ReadTS: t2, AsOfSystemTime: true})
	if err != nil || len(page2.Rows) != 2 {
		t.Fatalf("ScanPage v2 after MaxStaleness = (%d, %v), want 2 rows", len(page2.Rows), err)
	}

	// 2. Concurrent ScanPage + Close() under -race must exit cleanly with zero races.
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				_, serr := qo.ScanPage(ctx, distexec.ScanPageRequest{Range: desc, ReadTS: t2, AsOfSystemTime: true})
				if errors.Is(serr, virtuallog.ErrClosed) {
					return
				}
			}
		}()
	}
	time.Sleep(5 * time.Millisecond)
	if err := qo.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	wg.Wait()
}

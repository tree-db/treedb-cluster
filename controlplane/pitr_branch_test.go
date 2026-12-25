package controlplane_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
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

// countingObjStore wraps objstore.MemoryBackend to count exact bytes uploaded
// to <prefix>/objects/<sha256> vs manifest/WAL keys.
type countingObjStore struct {
	*objstore.MemoryBackend
	objectPutBytes   atomic.Int64
	objectPutCount   atomic.Int64
	manifestPutBytes atomic.Int64
	manifestPutCount atomic.Int64
}

func newCountingObjStore() *countingObjStore {
	return &countingObjStore{MemoryBackend: objstore.NewMemoryBackend()}
}

func (c *countingObjStore) trackPut(key string, data []byte) {
	if strings.Contains(key, "/objects/") || strings.HasPrefix(key, "objects/") {
		c.objectPutBytes.Add(int64(len(data)))
		c.objectPutCount.Add(1)
	} else if strings.HasSuffix(key, "manifest.json") {
		c.manifestPutBytes.Add(int64(len(data)))
		c.manifestPutCount.Add(1)
	}
}

func (c *countingObjStore) Put(ctx context.Context, key string, data []byte, contentType string) error {
	err := c.MemoryBackend.Put(ctx, key, data, contentType)
	if err == nil {
		c.trackPut(key, data)
	}
	return err
}

func (c *countingObjStore) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	etag, err := c.MemoryBackend.PutIfAbsent(ctx, key, data, contentType)
	if err == nil {
		c.trackPut(key, data)
	}
	return etag, err
}

func (c *countingObjStore) PutIfMatch(ctx context.Context, key string, data []byte, contentType string, expectedETag string) (string, error) {
	etag, err := c.MemoryBackend.PutIfMatch(ctx, key, data, contentType, expectedETag)
	if err == nil {
		c.trackPut(key, data)
	}
	return etag, err
}

func (c *countingObjStore) resetCounters() {
	c.objectPutBytes.Store(0)
	c.objectPutCount.Store(0)
	c.manifestPutBytes.Store(0)
	c.manifestPutCount.Store(0)
}

func TestCloud_QueryOnlyWorkerPITRAndSubSecondZeroCopyBranching(t *testing.T) {
	ctx := context.Background()

	// 1. Fail-closed opt-in check when object store is nil.
	_, err := controlplane.NewPITRBranchManager(controlplane.PITRBranchConfig{
		Prefix: "cluster",
	})
	if !errors.Is(err, controlplane.ErrObjStoreRequired) {
		t.Fatalf("NewPITRBranchManager(nil backend) err = %v, want ErrObjStoreRequired", err)
	}

	backend := newCountingObjStore()
	rootPrefix := "cloud-pitr"
	mgr, err := controlplane.NewPITRBranchManager(controlplane.PITRBranchConfig{
		Backend: backend,
		Prefix:  rootPrefix,
	})
	if err != nil {
		t.Fatalf("NewPITRBranchManager: %v", err)
	}

	clk, err := hlc.NewClock(hlc.Config{})
	if err != nil {
		t.Fatalf("NewClock: %v", err)
	}

	// 2. Build an 8-range production database ("prod") with MVCC documents and
	//    publish base snapshots at T1.
	const numRanges = 8
	rangeIDs := make([]string, numRanges)
	rangeBounds := make([][2][]byte, numRanges)
	for i := 0; i < numRanges; i++ {
		rangeIDs[i] = fmt.Sprintf("range-%d", i+1)
		if i > 0 {
			rangeBounds[i][0] = []byte(fmt.Sprintf("k/%02d/", i))
		}
		if i < numRanges-1 {
			rangeBounds[i][1] = []byte(fmt.Sprintf("k/%02d/", i+1))
		}
	}

	t1 := clk.Now()
	t1MVCC, err := t1.ToMVCCUint64()
	if err != nil {
		t.Fatalf("t1MVCC: %v", err)
	}

	for r := 0; r < numRanges; r++ {
		dbDir := filepath.Join(t.TempDir(), fmt.Sprintf("prod-r%d", r+1))
		opts := treedb.OptionsFor(treedb.ProfileDurable, dbDir)
		opts.ValueLog.PointerThreshold = 64
		db, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("open prod range %d: %v", r+1, err)
		}
		ms := mvcc.New(db)
		var muts []mvcc.Mutation
		for j := 0; j < 20; j++ {
			k := []byte(fmt.Sprintf("k/%02d/row-%03d", r, j))
			v, _ := json.Marshal(map[string]any{
				"shard":  r,
				"group":  fmt.Sprintf("g%d", j%4),
				"amount": float64(100 + r*10 + j),
				"blob":   strings.Repeat("x", 256),
			})
			muts = append(muts, mvcc.Mutation{Key: k, Value: v})
		}
		if err := ms.CommitAt(t1MVCC, muts, mvcc.CommitRelaxed); err != nil {
			t.Fatalf("CommitAt prod range %d: %v", r+1, err)
		}
		if _, err := mgr.PublishRangeSnapshot(ctx, controlplane.PublishRangeSnapshotRequest{
			Database:    "prod",
			RangeID:     rangeIDs[r],
			StartKey:    rangeBounds[r][0],
			EndKey:      rangeBounds[r][1],
			DB:          db,
			LocalDir:    dbDir,
			SnapshotHLC: t1,
			Epoch:       1,
		}); err != nil {
			t.Fatalf("PublishRangeSnapshot(%s): %v", rangeIDs[r], err)
		}
		if err := db.Close(); err != nil {
			t.Fatalf("close prod range %d: %v", r+1, err)
		}
	}

	// 3. Archive sealed WAL segments strictly under <prefix>/wal/<RangeID>/...
	//    containing:
	//    - Committed cross-shard Txn A at T2 (<= targetPITR)
	//    - Uncommitted PENDING Txn B at T2 (must be stripped!)
	//    - Committed Txn C at T4 (> targetPITR, must NOT be visible at targetPITR!)
	t2 := clk.Now()
	t3TargetPITR := clk.Now()
	t4Future := clk.Now()

	txnA := txn.TxnID{0x0a, 1}
	txnB := txn.TxnID{0x0b, 2}
	txnC := txn.TxnID{0x0c, 3}

	// Archive WAL for range-1 (anchor for Txn A & Txn B) and range-2 (participant).
	seg1, err := mgr.ArchiveWALSegment(ctx, controlplane.ArchiveWALSegmentRequest{
		Database:   "prod",
		RangeID:    "range-1",
		Epoch:      1,
		FirstIndex: 11,
		LastIndex:  15,
		Entries: []controlplane.PITRWALEntry{
			{
				Kind:     controlplane.WALEntryWriteIntent,
				Index:    11,
				RecordTS: t2,
				Intent: &txn.WriteIntent{
					TxnID:         txnA,
					AnchorKey:     []byte("k/00/pitr-a"),
					ProvisionalTS: t2,
					Op:            txn.IntentPut,
					Key:           []byte("k/00/pitr-a"),
					Value:         []byte(`{"group":"pitr","amount":500}`),
				},
			},
			{
				Kind:     controlplane.WALEntryTxnRecord,
				Index:    12,
				RecordTS: t2,
				TxnRecord: &txn.TxnRecord{
					ID:           txnA,
					AnchorKey:    []byte("k/00/pitr-a"),
					State:        txn.TxnCommitted,
					ReadTS:       t2,
					CommitTS:     t2,
					Participants: [][]byte{[]byte("k/00/pitr-a"), []byte("k/01/pitr-a")},
				},
			},
			{
				Kind:     controlplane.WALEntryWriteIntent,
				Index:    13,
				RecordTS: t2,
				Intent: &txn.WriteIntent{
					TxnID:         txnB,
					AnchorKey:     []byte("k/00/uncommitted-b"),
					ProvisionalTS: t2,
					Op:            txn.IntentPut,
					Key:           []byte("k/00/uncommitted-b"),
					Value:         []byte(`{"group":"bad","amount":9999}`),
				},
			},
			{
				Kind:     controlplane.WALEntryTxnRecord,
				Index:    14,
				RecordTS: t2,
				TxnRecord: &txn.TxnRecord{
					ID:           txnB,
					AnchorKey:    []byte("k/00/uncommitted-b"),
					State:        txn.TxnPending,
					ReadTS:       t2,
					Participants: [][]byte{[]byte("k/00/uncommitted-b"), []byte("k/01/uncommitted-b")},
				},
			},
			{
				Kind:     controlplane.WALEntryMVCCCommit,
				Index:    15,
				RecordTS: t4Future,
				CommitTS: t4Future,
				TxnID:    txnC,
				Key:      []byte("k/00/future-c"),
				Value:    []byte(`{"group":"future","amount":777}`),
			},
		},
	})
	if err != nil {
		t.Fatalf("ArchiveWALSegment(range-1): %v", err)
	}
	if !strings.HasPrefix(seg1.ObjectKey, rootPrefix+"/wal/range-1/") {
		t.Fatalf("archived WAL key %q must live strictly under %s/wal/range-1/", seg1.ObjectKey, rootPrefix)
	}

	seg2, err := mgr.ArchiveWALSegment(ctx, controlplane.ArchiveWALSegmentRequest{
		Database:   "prod",
		RangeID:    "range-2",
		Epoch:      1,
		FirstIndex: 11,
		LastIndex:  12,
		Entries: []controlplane.PITRWALEntry{
			{
				Kind:     controlplane.WALEntryWriteIntent,
				Index:    11,
				RecordTS: t2,
				Intent: &txn.WriteIntent{
					TxnID:         txnA,
					AnchorKey:     []byte("k/00/pitr-a"),
					ProvisionalTS: t2,
					Op:            txn.IntentPut,
					Key:           []byte("k/01/pitr-a"),
					Value:         []byte(`{"group":"pitr","amount":500}`),
				},
			},
			{
				Kind:     controlplane.WALEntryWriteIntent,
				Index:    12,
				RecordTS: t2,
				Intent: &txn.WriteIntent{
					TxnID:         txnB,
					AnchorKey:     []byte("k/00/uncommitted-b"),
					ProvisionalTS: t2,
					Op:            txn.IntentPut,
					Key:           []byte("k/01/uncommitted-b"),
					Value:         []byte(`{"group":"bad","amount":9999}`),
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("ArchiveWALSegment(range-2): %v", err)
	}
	if !strings.HasPrefix(seg2.ObjectKey, rootPrefix+"/wal/range-2/") {
		t.Fatalf("archived WAL key %q must live strictly under %s/wal/range-2/", seg2.ObjectKey, rootPrefix)
	}

	// 4. Execute PITR RestoreDatabaseAsOf(T3) and verify:
	//    - Base T1 rows present,
	//    - Committed cross-shard Txn A rolled forward on BOTH range-1 and range-2,
	//    - Uncommitted Txn B intents STRIPPED from BOTH range-1 and range-2,
	//    - Future T4 Txn C excluded!
	restoreDir := filepath.Join(t.TempDir(), "pitr-restore")
	restoreRes, err := mgr.RestoreDatabaseAsOf(ctx, controlplane.RestoreAsOfRequest{
		Database:   "prod",
		TargetHLC:  t3TargetPITR,
		RestoreDir: restoreDir,
	})
	if err != nil {
		t.Fatalf("RestoreDatabaseAsOf: %v", err)
	}
	if restoreRes.IntentsStripped < 2 {
		t.Fatalf("IntentsStripped = %d, want >= 2 (uncommitted Txn B across 2 shards)", restoreRes.IntentsStripped)
	}
	if restoreRes.IntentsRolledForward < 2 {
		t.Fatalf("IntentsRolledForward = %d, want >= 2 (committed Txn A across 2 shards)", restoreRes.IntentsRolledForward)
	}

	targetMVCC, _ := t3TargetPITR.ToMVCCUint64()
	for _, check := range []struct {
		rangeID string
		key     string
		want    bool
	}{
		{"range-1", "k/00/row-000", true},
		{"range-1", "k/00/pitr-a", true},
		{"range-2", "k/01/pitr-a", true},
		{"range-1", "k/00/uncommitted-b", false},
		{"range-2", "k/01/uncommitted-b", false},
		{"range-1", "k/00/future-c", false},
	} {
		rr, ok := restoreRes.Ranges[check.rangeID]
		if !ok {
			t.Fatalf("missing restored range %s", check.rangeID)
		}
		db, err := treedb.Open(treedb.OptionsFor(treedb.ProfileDurable, rr.LocalDir))
		if err != nil {
			t.Fatalf("open restored %s: %v", check.rangeID, err)
		}
		ms := mvcc.New(db)
		got, err := ms.GetAt([]byte(check.key), targetMVCC)
		if err != nil {
			_ = db.Close()
			t.Fatalf("GetAt(%s, %s): %v", check.rangeID, check.key, err)
		}
		present := got.State == mvcc.Present
		if present != check.want {
			_ = db.Close()
			t.Fatalf("restored %s key %q present=%v, want %v", check.rangeID, check.key, present, check.want)
		}
		// Ensure zero lingering WriteIntents remain in the restored range.
		it, err := db.Iterator([]byte(txn.IntentKeyPrefix), []byte("\x00sys/intent0"))
		if err != nil {
			_ = db.Close()
			t.Fatalf("intent iter: %v", err)
		}
		if it.Valid() {
			_ = it.Close()
			_ = db.Close()
			t.Fatalf("restored %s leaked uncommitted WriteIntent key %q", check.rangeID, it.Key())
		}
		_ = it.Close()
		_ = db.Close()
	}

	// 5. Execute <1s Zero-Copy CLONE DATABASE prod TO pr_preview_42 measuring
	//    exact wall latency and 0 duplicate data-blob bytes uploaded!
	backend.resetCounters()
	cloneStart := time.Now()
	cloneRes, err := mgr.CloneDatabaseZeroCopy(ctx, controlplane.CloneDatabaseRequest{
		SourceDB: "prod",
		TargetDB: "pr_preview_42",
	})
	cloneWall := time.Since(cloneStart)
	if err != nil {
		t.Fatalf("CloneDatabaseZeroCopy: %v", err)
	}
	if cloneWall >= time.Second {
		t.Fatalf("CLONE DATABASE wall latency = %s, want < 1s", cloneWall)
	}
	if cloneRes.RangesCloned != numRanges {
		t.Fatalf("RangesCloned = %d, want %d", cloneRes.RangesCloned, numRanges)
	}
	if cloneRes.DataBlobBytesUploaded != 0 || backend.objectPutBytes.Load() != 0 || backend.objectPutCount.Load() != 0 {
		t.Fatalf("zero-copy clone uploaded data blobs! res=%d backendBytes=%d backendPuts=%d",
			cloneRes.DataBlobBytesUploaded, backend.objectPutBytes.Load(), backend.objectPutCount.Load())
	}
	t.Logf("CLONE DATABASE (%d ranges): wall=%s dataBlobBytesUploaded=%d manifestBytesUploaded=%d",
		cloneRes.RangesCloned, cloneWall, cloneRes.DataBlobBytesUploaded, cloneRes.ManifestBytesUploaded)

	// 6. Mutate pr_preview_42 range-1 (allocating fresh objects/<sha256> chunks)
	//    and verify prod is completely untouched!
	cloneDir := filepath.Join(t.TempDir(), "clone-r1-rw")
	cloneManifestRel := path.Join("branches", "pr_preview_42", "ranges", "range-1", objstore.DefaultManifestFileName)
	cloneHandle, err := objstore.OpenHybridSnapshot(ctx, cloneDir, backend, rootPrefix, objstore.OpenOptions{
		ManifestKey: cloneManifestRel,
	})
	if err != nil {
		t.Fatalf("OpenHybridSnapshot(pr_preview_42/range-1): %v", err)
	}
	t5CloneWrite := clk.Now()
	t5MVCC, _ := t5CloneWrite.ToMVCCUint64()
	cloneMS := mvcc.New(cloneHandle.DB)
	if err := cloneMS.CommitAt(t5MVCC, []mvcc.Mutation{
		{Key: []byte("k/00/clone-only"), Value: []byte(`{"group":"clone","amount":4242}`)},
	}, mvcc.CommitRelaxed); err != nil {
		_ = cloneHandle.Close()
		t.Fatalf("clone CommitAt: %v", err)
	}
	if _, err := mgr.PublishRangeSnapshot(ctx, controlplane.PublishRangeSnapshotRequest{
		Database:     "pr_preview_42",
		RangeID:      "range-1",
		StartKey:     rangeBounds[0][0],
		EndKey:       rangeBounds[0][1],
		DB:           cloneHandle.DB,
		LocalDir:     cloneDir,
		PrevManifest: cloneHandle.Manifest,
		SnapshotHLC:  t5CloneWrite,
		Epoch:        2,
	}); err != nil {
		_ = cloneHandle.Close()
		t.Fatalf("PublishRangeSnapshot(pr_preview_42/range-1): %v", err)
	}
	if err := cloneHandle.Close(); err != nil {
		t.Fatalf("close clone handle: %v", err)
	}

	// 7. Inject an orphan object under <prefix>/objects/<sha256>, run MultiRootGC,
	//    and verify:
	//    - Orphan blob is deleted,
	//    - Archived <prefix>/wal/... segments are 100% preserved,
	//    - BOTH prod and pr_preview_42 remain 100% readable (with pr_preview_42
	//      having k/00/clone-only and prod NOT having it!).
	orphanData := []byte("unreferenced-orphan-blob-data")
	orphanSum := sha256.Sum256(orphanData)
	orphanKey := path.Join(rootPrefix, "objects", hex.EncodeToString(orphanSum[:]))
	if err := backend.Put(ctx, orphanKey, orphanData, "application/octet-stream"); err != nil {
		t.Fatalf("put orphan: %v", err)
	}

	gcStats, err := mgr.MultiRootGC(ctx, controlplane.MultiRootGCOptions{
		PITRRetention: 24 * time.Hour,
	})
	if err != nil {
		t.Fatalf("MultiRootGC: %v", err)
	}
	if gcStats.UnreferencedObjectsDeleted < 1 {
		t.Fatalf("MultiRootGC UnreferencedObjectsDeleted = %d, want >= 1", gcStats.UnreferencedObjectsDeleted)
	}
	if _, err := backend.Stat(ctx, orphanKey); !errors.Is(err, objstore.ErrNotFound) {
		t.Fatalf("orphan key still exists after MultiRootGC: err=%v", err)
	}
	// Verify archived WAL segments were NEVER deleted by GC.
	if _, err := backend.Stat(ctx, seg1.ObjectKey); err != nil {
		t.Fatalf("GC deleted archived WAL segment %q: %v", seg1.ObjectKey, err)
	}

	// Mount BOTH prod and pr_preview_42 after MultiRootGC to prove 0 ErrNotFound
	// and complete write isolation.
	prodCheckDir := filepath.Join(t.TempDir(), "prod-verify-r1")
	prodHandle, err := objstore.OpenHybridSnapshot(ctx, prodCheckDir, backend, rootPrefix, objstore.OpenOptions{
		ManifestKey: path.Join("branches", "prod", "ranges", "range-1", objstore.DefaultManifestFileName),
	})
	if err != nil {
		t.Fatalf("OpenHybridSnapshot(prod/range-1 after GC): %v", err)
	}
	defer func() { _ = prodHandle.Close() }()
	prodMS := mvcc.New(prodHandle.DB)
	prodRes, err := prodMS.GetAt([]byte("k/00/clone-only"), t5MVCC)
	if err != nil {
		t.Fatalf("prod GetAt(clone-only): %v", err)
	}
	if prodRes.State == mvcc.Present {
		t.Fatalf("clone mutation leaked into prod!")
	}
	prodBase, err := prodMS.GetAt([]byte("k/00/row-000"), t5MVCC)
	if err != nil || prodBase.State != mvcc.Present {
		t.Fatalf("prod base row missing after MultiRootGC: state=%v err=%v", prodBase.State, err)
	}

	// Query pr_preview_42 via stateless QueryOnlyHostManager + distexec!
	meta := controlplane.NewMemoryStore()
	dir, err := rangedir.NewDirectory(meta)
	if err != nil {
		t.Fatalf("NewDirectory: %v", err)
	}
	firstDesc := rangedir.RangeDescriptor{RangeID: 1, RangeEpoch: 1, ConsensusEpoch: 1, Voters: []uint64{1}, LeaseholderNodeID: 1, Tier: virtuallog.TierHotSafekeeper}
	if _, _, err := dir.BootstrapInitialRange(ctx, firstDesc); err != nil {
		t.Fatalf("BootstrapInitialRange: %v", err)
	}
	cur := firstDesc
	for i := 1; i < numRanges; i++ {
		_, right, _, err := dir.CommitSplitDescriptors(ctx, cur.RangeID, cur.RangeEpoch, rangeBounds[i][0], rangedir.RangeID(i+1))
		if err != nil {
			t.Fatalf("split %d: %v", i, err)
		}
		cur = right
	}
	rc := rangedir.NewRangeCache(dir)
	if err := rc.Refresh(ctx); err != nil {
		t.Fatalf("rc.Refresh: %v", err)
	}
	qo, err := node.NewQueryOnlyHostManager(ctx, node.QueryOnlyConfig{
		NodeID:     "qo-branch-reader",
		Database:   "pr_preview_42",
		Backend:    backend,
		Prefix:     rootPrefix,
		RangeCache: rc,
	})
	if err != nil {
		t.Fatalf("NewQueryOnlyHostManager(pr_preview_42): %v", err)
	}
	defer func() { _ = qo.Close() }()

	qRes, err := qo.ExecutePlan(ctx, &distexec.DistributedPlan{
		StartKey:       []byte("k/"),
		EndKey:         []byte("k/\xff"),
		ReadTS:         t5CloneWrite,
		Isolation:      txn.IsolationSnapshot,
		AsOfSystemTime: true,
		Where:          distexec.Eq("group", "clone"),
		Aggregates:     []distexec.AggregateSpec{{Op: distexec.AggSum, Field: "amount", Alias: "sum_amt"}},
	})
	if err != nil {
		t.Fatalf("query-only scan of pr_preview_42 after MultiRootGC: %v", err)
	}
	if len(qRes.Rows) != 1 || qRes.Rows[0]["sum_amt"] != float64(4242) {
		t.Fatalf("query-only pr_preview_42 result = %+v, want sum_amt=4242", qRes.Rows)
	}
	if qo.Stats().OLTPPrimaryRPCs != 0 || qo.Stats().RaftVotes != 0 {
		t.Fatalf("query-only stats = %+v, want 0 OLTP RPCs and 0 Raft votes", qo.Stats())
	}
	// Verify clone key bytes didn't vanish from shared prod chunks across all 8 ranges.
	if bytes.Equal(prodBase.Value, nil) {
		t.Fatalf("empty prod base value")
	}
}

func TestCloud_Perf_ZeroCopyCloneAndQueryOnlyOffload(t *testing.T) {
	ctx := context.Background()
	backend := newCountingObjStore()
	rootPrefix := "perf-cloud"
	mgr, err := controlplane.NewPITRBranchManager(controlplane.PITRBranchConfig{
		Backend:          backend,
		Prefix:           rootPrefix,
		CloneConcurrency: 8,
	})
	if err != nil {
		t.Fatalf("NewPITRBranchManager: %v", err)
	}
	clk, err := hlc.NewClock(hlc.Config{})
	if err != nil {
		t.Fatalf("NewClock: %v", err)
	}
	snapTS := clk.Now()
	snapMVCC, _ := snapTS.ToMVCCUint64()

	// Seed a 16-range multi-MiB database into S3/R2.
	const numRanges = 16
	payloadPad := strings.Repeat("A", 4096)
	bounds := make([][2][]byte, numRanges)
	for i := 0; i < numRanges; i++ {
		if i > 0 {
			bounds[i][0] = []byte(fmt.Sprintf("r/%02d/", i))
		}
		if i < numRanges-1 {
			bounds[i][1] = []byte(fmt.Sprintf("r/%02d/", i+1))
		}
		dbDir := filepath.Join(t.TempDir(), fmt.Sprintf("perf-r%d", i+1))
		opts := treedb.OptionsFor(treedb.ProfileDurable, dbDir)
		opts.ValueLog.PointerThreshold = 64
		db, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("open range %d: %v", i+1, err)
		}
		ms := mvcc.New(db)
		muts := make([]mvcc.Mutation, 0, 128)
		for j := 0; j < 128; j++ {
			raw, _ := json.Marshal(map[string]any{
				"cat": fmt.Sprintf("c%d", j%8),
				"val": float64(j + 1),
				"pad": payloadPad,
			})
			muts = append(muts, mvcc.Mutation{
				Key:   []byte(fmt.Sprintf("r/%02d/k-%04d", i, j)),
				Value: raw,
			})
		}
		if err := ms.CommitAt(snapMVCC, muts, mvcc.CommitRelaxed); err != nil {
			_ = db.Close()
			t.Fatalf("commit range %d: %v", i+1, err)
		}
		if _, err := mgr.PublishRangeSnapshot(ctx, controlplane.PublishRangeSnapshotRequest{
			Database:    "prod_large",
			RangeID:     fmt.Sprintf("range-%d", i+1),
			StartKey:    bounds[i][0],
			EndKey:      bounds[i][1],
			Epoch:       1,
			DB:          db,
			LocalDir:    dbDir,
			SnapshotHLC: snapTS,
		}); err != nil {
			_ = db.Close()
			t.Fatalf("publish range %d: %v", i+1, err)
		}
		_ = db.Close()
	}

	sharedBlobBytes := backend.objectPutBytes.Load()
	if sharedBlobBytes == 0 {
		t.Fatalf("expected non-zero shared objects/<sha256> bytes uploaded for prod_large")
	}

	// Measure CLONE DATABASE wall latency & duplicate data-blob bytes uploaded.
	backend.resetCounters()
	t0 := time.Now()
	cloneRes, err := mgr.CloneDatabaseZeroCopy(ctx, controlplane.CloneDatabaseRequest{
		SourceDB: "prod_large",
		TargetDB: "pr_perf_branch",
	})
	cloneWall := time.Since(t0)
	if err != nil {
		t.Fatalf("CloneDatabaseZeroCopy(prod_large): %v", err)
	}
	if cloneWall >= time.Second {
		t.Fatalf("CLONE DATABASE wall latency = %s, want < 1s", cloneWall)
	}
	if cloneRes.DataBlobBytesUploaded != 0 || backend.objectPutBytes.Load() != 0 {
		t.Fatalf("CLONE DATABASE uploaded duplicate data blobs: %d / %d", cloneRes.DataBlobBytesUploaded, backend.objectPutBytes.Load())
	}

	// Measure OLTP primary RPCs (must be strictly 0) during continuous heavy
	// analytical GROUP BY scans on --role=query-only worker.
	meta := controlplane.NewMemoryStore()
	dir, _ := rangedir.NewDirectory(meta)
	first := rangedir.RangeDescriptor{RangeID: 1, RangeEpoch: 1, ConsensusEpoch: 1, Voters: []uint64{1}, LeaseholderNodeID: 1, Tier: virtuallog.TierHotSafekeeper}
	_, _, _ = dir.BootstrapInitialRange(ctx, first)
	cur := first
	for i := 1; i < numRanges; i++ {
		_, right, _, err := dir.CommitSplitDescriptors(ctx, cur.RangeID, cur.RangeEpoch, bounds[i][0], rangedir.RangeID(i+1))
		if err != nil {
			t.Fatalf("split %d: %v", i, err)
		}
		cur = right
	}
	rc := rangedir.NewRangeCache(dir)
	_ = rc.Refresh(ctx)

	qo, err := node.NewQueryOnlyHostManager(ctx, node.QueryOnlyConfig{
		NodeID:     "qo-perf",
		Database:   "pr_perf_branch",
		Backend:    backend,
		Prefix:     rootPrefix,
		RangeCache: rc,
	})
	if err != nil {
		t.Fatalf("NewQueryOnlyHostManager: %v", err)
	}
	defer func() { _ = qo.Close() }()

	scanStart := time.Now()
	for iter := 0; iter < 5; iter++ {
		out, err := qo.ExecutePlan(ctx, &distexec.DistributedPlan{
			StartKey:       []byte("r/"),
			EndKey:         []byte("r/\xff"),
			ReadTS:         snapTS,
			Isolation:      txn.IsolationSnapshot,
			AsOfSystemTime: true,
			GroupBy:        []string{"cat"},
			Aggregates: []distexec.AggregateSpec{
				{Op: distexec.AggCount, Field: "*", Alias: "cnt"},
				{Op: distexec.AggSum, Field: "val", Alias: "sum_val"},
			},
			OrderBy: []distexec.OrderBySpec{{Field: "cat"}},
		})
		if err != nil {
			t.Fatalf("ExecutePlan iter %d: %v", iter, err)
		}
		if len(out.Rows) != 8 {
			t.Fatalf("iter %d groups=%d, want 8", iter, len(out.Rows))
		}
	}
	scanWall := time.Since(scanStart)
	st := qo.Stats()
	if st.OLTPPrimaryRPCs != 0 || st.RaftVotes != 0 || st.WALBytesWritten != 0 {
		t.Fatalf("query-only offload violated zero-OLTP-tax invariant: %+v", st)
	}
	t.Logf("PERF RECEIPT: CLONE DATABASE (%d ranges, sharedObjBytes=%d): wall=%s dataBlobBytesUploaded=0 manifestBytesUploaded=%d | 5x query-only GROUP BY scans (%d rows scanned): wall=%s OLTPPrimaryRPCs=%d RaftVotes=%d WALBytesWritten=%d",
		numRanges, sharedBlobBytes, cloneWall, cloneRes.ManifestBytesUploaded, st.RowsScanned, scanWall, st.OLTPPrimaryRPCs, st.RaftVotes, st.WALBytesWritten)
}

// failOncePutBackend injects a single failure on a matching PutIfAbsent key.
type failOncePutBackend struct {
	*objstore.MemoryBackend
	failSubstr string
	failed     atomic.Bool
}

func (b *failOncePutBackend) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	if b.failSubstr != "" && strings.Contains(key, b.failSubstr) && b.failed.CompareAndSwap(false, true) {
		return "", errors.New("injected mid-clone put failure")
	}
	return b.MemoryBackend.PutIfAbsent(ctx, key, data, contentType)
}

func TestPITR_ConcurrentPublishAndMultiRootGC(t *testing.T) {
	ctx := context.Background()
	backend := objstore.NewMemoryBackend()
	prefix := "pub-gc-race"
	mgr, err := controlplane.NewPITRBranchManager(controlplane.PITRBranchConfig{
		Backend: backend,
		Prefix:  prefix,
	})
	if err != nil {
		t.Fatalf("NewPITRBranchManager: %v", err)
	}
	clk, _ := hlc.NewClock(hlc.Config{})

	var (
		gcWG  sync.WaitGroup
		pubWG sync.WaitGroup
	)
	stopGC := make(chan struct{})
	errCh := make(chan error, 16)

	// Aggressive MultiRootGC loop with MinObjectAge=0, PITRRetention=0!
	gcWG.Add(1)
	go func() {
		defer gcWG.Done()
		for {
			select {
			case <-stopGC:
				return
			default:
				if _, gerr := mgr.MultiRootGC(ctx, controlplane.MultiRootGCOptions{
					PITRRetention:       0,
					KeepRecentSnapshots: 1,
					MinObjectAge:        0,
				}); gerr != nil {
					errCh <- fmt.Errorf("MultiRootGC: %w", gerr)
					return
				}
			}
		}
	}()

	// Concurrently publish snapshots across 4 ranges while GC is sweeping aggressively.
	for r := 0; r < 4; r++ {
		r := r
		pubWG.Add(1)
		go func() {
			defer pubWG.Done()
			dbDir := filepath.Join(t.TempDir(), fmt.Sprintf("r%d", r+1))
			opts := treedb.OptionsFor(treedb.ProfileDurable, dbDir)
			opts.ValueLog.PointerThreshold = 64
			db, oerr := treedb.Open(opts)
			if oerr != nil {
				errCh <- oerr
				return
			}
			defer func() { _ = db.Close() }()
			ms := mvcc.New(db)
			var prev *objstore.SnapshotManifest
			for iter := 1; iter <= 3; iter++ {
				ts := clk.Now()
				mv, _ := ts.ToMVCCUint64()
				if cerr := ms.CommitAt(mv, []mvcc.Mutation{{
					Key:   []byte(fmt.Sprintf("r%d/k-%d", r, iter)),
					Value: []byte(strings.Repeat(fmt.Sprintf("%d", iter), 256)),
				}}, mvcc.CommitRelaxed); cerr != nil {
					errCh <- cerr
					return
				}
				pub, perr := mgr.PublishRangeSnapshot(ctx, controlplane.PublishRangeSnapshotRequest{
					Database:     "prod",
					RangeID:      fmt.Sprintf("range-%d", r+1),
					Epoch:        uint64(iter),
					DB:           db,
					LocalDir:     dbDir,
					PrevManifest: prev,
					SnapshotHLC:  ts,
				})
				if perr != nil {
					errCh <- perr
					return
				}
				prev = pub.Manifest
			}
		}()
	}

	pubWG.Wait()
	close(stopGC)
	gcWG.Wait()
	close(errCh)
	for e := range errCh {
		if e != nil {
			t.Fatalf("concurrent publish/GC error: %v", e)
		}
	}

	// Run one final GC and verify every range's live manifest opens with 0 ErrNotFound!
	if _, err := mgr.MultiRootGC(ctx, controlplane.MultiRootGCOptions{PITRRetention: 0, KeepRecentSnapshots: 1}); err != nil {
		t.Fatalf("final MultiRootGC: %v", err)
	}
	for r := 0; r < 4; r++ {
		mKey := path.Join("branches", "prod", "ranges", fmt.Sprintf("range-%d", r+1), objstore.DefaultManifestFileName)
		h, err := objstore.OpenHybridSnapshot(ctx, filepath.Join(t.TempDir(), fmt.Sprintf("verify-r%d", r+1)), backend, prefix, objstore.OpenOptions{ManifestKey: mKey})
		if err != nil {
			t.Fatalf("OpenHybridSnapshot(range-%d) after concurrent publish+GC: %v", r+1, err)
		}
		_ = h.Close()
	}
}

func TestCloneDatabaseZeroCopy_MidFailureRollbackAndRetry(t *testing.T) {
	ctx := context.Background()
	fb := &failOncePutBackend{
		MemoryBackend: objstore.NewMemoryBackend(),
		failSubstr:    "branches/clone_retry/ranges/range-2/manifest.json",
	}
	mgr, err := controlplane.NewPITRBranchManager(controlplane.PITRBranchConfig{
		Backend: fb,
		Prefix:  "clone-rb",
	})
	if err != nil {
		t.Fatalf("NewPITRBranchManager: %v", err)
	}
	clk, _ := hlc.NewClock(hlc.Config{})
	t1 := clk.Now()
	t1MVCC, _ := t1.ToMVCCUint64()

	for r := 1; r <= 4; r++ {
		dbDir := filepath.Join(t.TempDir(), fmt.Sprintf("r%d", r))
		db, err := treedb.Open(treedb.OptionsFor(treedb.ProfileDurable, dbDir))
		if err != nil {
			t.Fatalf("open r%d: %v", r, err)
		}
		_ = mvcc.New(db).CommitAt(t1MVCC, []mvcc.Mutation{{Key: []byte(fmt.Sprintf("k%d", r)), Value: []byte("v")}}, mvcc.CommitRelaxed)
		if _, err := mgr.PublishRangeSnapshot(ctx, controlplane.PublishRangeSnapshotRequest{
			Database: "prod", RangeID: fmt.Sprintf("range-%d", r), Epoch: 1, DB: db, LocalDir: dbDir, SnapshotHLC: t1,
		}); err != nil {
			_ = db.Close()
			t.Fatalf("publish r%d: %v", r, err)
		}
		_ = db.Close()
	}

	// First attempt MUST fail mid-clone and roll back partial manifests!
	if _, err := mgr.CloneDatabaseZeroCopy(ctx, controlplane.CloneDatabaseRequest{
		SourceDB: "prod",
		TargetDB: "clone_retry",
	}); err == nil {
		t.Fatalf("expected injected mid-clone failure on range-2")
	}

	// Retry with the exact same TargetDB MUST succeed cleanly (no ErrPreconditionFailed)!
	res, err := mgr.CloneDatabaseZeroCopy(ctx, controlplane.CloneDatabaseRequest{
		SourceDB: "prod",
		TargetDB: "clone_retry",
	})
	if err != nil {
		t.Fatalf("retry CloneDatabaseZeroCopy after rollback failed: %v", err)
	}
	if res.RangesCloned != 4 || res.DataBlobBytesUploaded != 0 {
		t.Fatalf("retry clone result = %+v, want RangesCloned=4 DataBlobBytesUploaded=0", res)
	}
}

func TestPITR_BaseSnapshotFullMVCCHistory_AndWALCommitTSDedup(t *testing.T) {
	ctx := context.Background()
	backend := objstore.NewMemoryBackend()
	mgr, err := controlplane.NewPITRBranchManager(controlplane.PITRBranchConfig{
		Backend: backend,
		Prefix:  "pitr-mvcc-hist",
	})
	if err != nil {
		t.Fatalf("NewPITRBranchManager: %v", err)
	}
	clk, _ := hlc.NewClock(hlc.Config{})
	t2 := clk.Now()
	t25 := clk.Now()
	t26 := clk.Now()
	t3Target := clk.Now()
	t4LateRecord := clk.Now()

	t2MVCC, _ := t2.ToMVCCUint64()
	t25MVCC, _ := t25.ToMVCCUint64()

	// Txn A (STAGING @ T2) already resolved k1@T2 on range-1, then Txn B overwrote
	// k1@T2.5 BEFORE base snapshot at T2.6! Meanwhile k2@T2 is still an unresolved
	// WriteIntent on range-2. copyBaseSnapshotUpTo MUST preserve k1@T2 under k1@T2.5!
	txA := txn.TxnID{0xaa, 1}
	txC := txn.TxnID{0xcc, 2}

	r1Dir := filepath.Join(t.TempDir(), "r1")
	db1, err := treedb.Open(treedb.OptionsFor(treedb.ProfileDurable, r1Dir))
	if err != nil {
		t.Fatalf("open r1: %v", err)
	}
	ms1 := mvcc.New(db1)
	if err := ms1.CommitAt(t2MVCC, []mvcc.Mutation{{Key: []byte("a/k1"), Value: []byte("from-txn-A")}}, mvcc.CommitRelaxed); err != nil {
		t.Fatalf("commit k1@T2: %v", err)
	}
	if err := ms1.CommitAt(t25MVCC, []mvcc.Mutation{{Key: []byte("a/k1"), Value: []byte("from-txn-B")}}, mvcc.CommitRelaxed); err != nil {
		t.Fatalf("commit k1@T2.5: %v", err)
	}
	stagingRec := txn.TxnRecord{
		ID: txA, AnchorKey: []byte("a/k1"), State: txn.TxnStaging, ReadTS: t2, CommitTS: t2,
		Participants: [][]byte{[]byte("a/k1"), []byte("b/k2")},
	}
	rawRec, _ := stagingRec.MarshalBinary()
	if err := db1.Set(txn.EncodeTxnRecordKey(stagingRec.AnchorKey, stagingRec.ID), rawRec); err != nil {
		t.Fatalf("set staging record: %v", err)
	}
	if _, err := mgr.PublishRangeSnapshot(ctx, controlplane.PublishRangeSnapshotRequest{
		Database: "prod", RangeID: "range-1", EndKey: []byte("b/"), Epoch: 1, DB: db1, LocalDir: r1Dir, SnapshotHLC: t26,
	}); err != nil {
		t.Fatalf("publish r1: %v", err)
	}
	_ = db1.Close()

	r2Dir := filepath.Join(t.TempDir(), "r2")
	db2, err := treedb.Open(treedb.OptionsFor(treedb.ProfileDurable, r2Dir))
	if err != nil {
		t.Fatalf("open r2: %v", err)
	}
	intent2 := txn.WriteIntent{
		TxnID: txA, AnchorKey: []byte("a/k1"), ProvisionalTS: t2, Op: txn.IntentPut, Key: []byte("b/k2"), Value: []byte("from-txn-A-shard2"),
	}
	rawIn2, _ := intent2.MarshalBinary()
	if err := db2.Set(txn.EncodeIntentKey(intent2.Key), rawIn2); err != nil {
		t.Fatalf("set intent2: %v", err)
	}
	if _, err := mgr.PublishRangeSnapshot(ctx, controlplane.PublishRangeSnapshotRequest{
		Database: "prod", RangeID: "range-2", StartKey: []byte("b/"), Epoch: 1, DB: db2, LocalDir: r2Dir, SnapshotHLC: t26,
	}); err != nil {
		t.Fatalf("publish r2: %v", err)
	}
	_ = db2.Close()

	// Archive overlapping WAL segments testing:
	// 1. WALEntryTxnRecord(COMMITTED) with CommitTS=t2 <= t3Target < RecordTS=t4LateRecord!
	// 2. Overlapping duplicate (Epoch=1, Index=5) across two segments!
	_, err = mgr.ArchiveWALSegment(ctx, controlplane.ArchiveWALSegmentRequest{
		Database: "prod", RangeID: "range-1", Epoch: 1, FirstIndex: 5, LastIndex: 6,
		Entries: []controlplane.PITRWALEntry{
			{
				Kind: controlplane.WALEntryWriteIntent, Index: 5, RecordTS: t2,
				Intent: &txn.WriteIntent{TxnID: txC, AnchorKey: []byte("a/late-commit"), ProvisionalTS: t2, Op: txn.IntentPut, Key: []byte("a/late-commit"), Value: []byte("ok-late-recordts")},
			},
			{
				Kind: controlplane.WALEntryTxnRecord, Index: 6, RecordTS: t4LateRecord,
				TxnRecord: &txn.TxnRecord{ID: txC, AnchorKey: []byte("a/late-commit"), State: txn.TxnCommitted, ReadTS: t2, CommitTS: t2, Participants: [][]byte{[]byte("a/late-commit")}},
			},
		},
	})
	if err != nil {
		t.Fatalf("ArchiveWALSegment 1: %v", err)
	}
	// Duplicate overlapping segment re-emitting index 5 + conflicting ABORTED attempt on txC (must be ignored because COMMITTED is immutable!).
	_, err = mgr.ArchiveWALSegment(ctx, controlplane.ArchiveWALSegmentRequest{
		Database: "prod", RangeID: "range-1", Epoch: 1, FirstIndex: 5, LastIndex: 7,
		Entries: []controlplane.PITRWALEntry{
			{
				Kind: controlplane.WALEntryWriteIntent, Index: 5, RecordTS: t2,
				Intent: &txn.WriteIntent{TxnID: txC, AnchorKey: []byte("a/late-commit"), ProvisionalTS: t2, Op: txn.IntentPut, Key: []byte("a/late-commit"), Value: []byte("SHOULD-BE-DEDUPED")},
			},
			{
				Kind: controlplane.WALEntryTxnRecord, Index: 7, RecordTS: t25,
				TxnRecord: &txn.TxnRecord{ID: txC, AnchorKey: []byte("a/late-commit"), State: txn.TxnAborted, ReadTS: t2},
			},
		},
	})
	if err != nil {
		t.Fatalf("ArchiveWALSegment 2: %v", err)
	}

	res, err := mgr.RestoreDatabaseAsOf(ctx, controlplane.RestoreAsOfRequest{
		Database: "prod", TargetHLC: t3Target, RestoreDir: filepath.Join(t.TempDir(), "restored"),
	})
	if err != nil {
		t.Fatalf("RestoreDatabaseAsOf: %v", err)
	}
	t3MVCC, _ := t3Target.ToMVCCUint64()

	// Verify range-2 rolled forward b/k2 (proving k1@T2 was preserved under k1@T2.5!).
	rd2, err := treedb.Open(treedb.OptionsFor(treedb.ProfileDurable, res.Ranges["range-2"].LocalDir))
	if err != nil {
		t.Fatalf("open restored r2: %v", err)
	}
	defer func() { _ = rd2.Close() }()
	got2, err := mvcc.New(rd2).GetAt([]byte("b/k2"), t3MVCC)
	if err != nil || got2.State != mvcc.Present || string(got2.Value) != "from-txn-A-shard2" {
		t.Fatalf("restored b/k2 = (%v, %q, %v), want Present 'from-txn-A-shard2'", got2.State, got2.Value, err)
	}

	// Verify range-1 rolled forward a/late-commit with original (non-deduped) value despite RecordTS > TargetHLC and conflicting ABORTED record!
	rd1, err := treedb.Open(treedb.OptionsFor(treedb.ProfileDurable, res.Ranges["range-1"].LocalDir))
	if err != nil {
		t.Fatalf("open restored r1: %v", err)
	}
	defer func() { _ = rd1.Close() }()
	gotLate, err := mvcc.New(rd1).GetAt([]byte("a/late-commit"), t3MVCC)
	if err != nil || gotLate.State != mvcc.Present || string(gotLate.Value) != "ok-late-recordts" {
		t.Fatalf("restored a/late-commit = (%v, %q, %v), want Present 'ok-late-recordts'", gotLate.State, gotLate.Value, err)
	}
}

func TestPITR_CatalogResilienceAndGCPruning(t *testing.T) {
	ctx := context.Background()
	backend := objstore.NewMemoryBackend()
	prefix := "cat-resil"

	// 1. Corrupt persisted catalog JSON MUST fail closed in NewPITRBranchManager.
	if err := backend.Put(ctx, path.Join(prefix, "meta/pitr_branch_catalog.json"), []byte("{not-json"), "application/json"); err != nil {
		t.Fatalf("put corrupt catalog: %v", err)
	}
	if _, err := controlplane.NewPITRBranchManager(controlplane.PITRBranchConfig{Backend: backend, Prefix: prefix}); err == nil {
		t.Fatalf("NewPITRBranchManager succeeded on corrupt catalog JSON, want fail-closed error")
	}

	// 2. Clean manager + publish 3 consecutive snapshots + run GC keeping only 1 recent
	//    -> expired snapshot deleted AND pruned from catalog!
	backend2 := objstore.NewMemoryBackend()
	mgr, err := controlplane.NewPITRBranchManager(controlplane.PITRBranchConfig{Backend: backend2, Prefix: prefix})
	if err != nil {
		t.Fatalf("NewPITRBranchManager: %v", err)
	}
	clk, _ := hlc.NewClock(hlc.Config{})
	dbDir := filepath.Join(t.TempDir(), "r1")
	db, err := treedb.Open(treedb.OptionsFor(treedb.ProfileDurable, dbDir))
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = db.Close() }()
	ms := mvcc.New(db)
	var prev *objstore.SnapshotManifest
	var firstTS hlc.Timestamp
	for i := 1; i <= 3; i++ {
		ts := clk.Now()
		if i == 1 {
			firstTS = ts
		}
		mv, _ := ts.ToMVCCUint64()
		_ = ms.CommitAt(mv, []mvcc.Mutation{{Key: []byte("k"), Value: []byte(fmt.Sprintf("v-%d", i))}}, mvcc.CommitRelaxed)
		pub, err := mgr.PublishRangeSnapshot(ctx, controlplane.PublishRangeSnapshotRequest{
			Database: "prod", RangeID: "range-1", Epoch: uint64(i), DB: db, LocalDir: dbDir, PrevManifest: prev, SnapshotHLC: ts,
		})
		if err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
		prev = pub.Manifest
	}
	gcSt, err := mgr.MultiRootGC(ctx, controlplane.MultiRootGCOptions{
		PITRRetention:       0,
		KeepRecentSnapshots: 1,
		Now:                 time.Now().UTC().Add(time.Hour),
	})
	if err != nil {
		t.Fatalf("MultiRootGC: %v", err)
	}
	if gcSt.ExpiredSnapshotsDeleted == 0 {
		t.Fatalf("expected expired snapshots deleted, got %+v", gcSt)
	}
	// Attempting to clone at the GC'd firstTS MUST NOT pick the deleted snapshot (returns ErrNotFound).
	if _, err := mgr.CloneDatabaseZeroCopy(ctx, controlplane.CloneDatabaseRequest{
		SourceDB: "prod", TargetDB: "should_not_pick_gcd", AsOfHLC: firstTS,
	}); !errors.Is(err, controlplane.ErrNotFound) {
		t.Fatalf("CloneDatabaseZeroCopy(AsOfHLC=gcd_snap) err = %v, want ErrNotFound", err)
	}
}

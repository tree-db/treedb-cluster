package dr_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/engine/mvcc"
	"treedb.dev/objstore"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/dr"
	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/txn"
)

// faultBackend wraps an objstore.Backend so tests can abruptly blackhole the
// primary region's S3/R2 endpoint (simulating HTTP 503 / connection timeout).
type faultBackend struct {
	inner     objstore.Backend
	blackhole atomic.Bool
	errMsg    string
}

func newFaultBackend(inner objstore.Backend, errMsg string) *faultBackend {
	if errMsg == "" {
		errMsg = "503 Service Unavailable: primary region S3 endpoint unreachable"
	}
	return &faultBackend{inner: inner, errMsg: errMsg}
}

func (f *faultBackend) check() error {
	if f.blackhole.Load() {
		return errors.New(f.errMsg)
	}
	return nil
}

func (f *faultBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	if err := f.check(); err != nil {
		return err
	}
	return f.inner.Put(ctx, key, data, contentType)
}

func (f *faultBackend) Get(ctx context.Context, key string) ([]byte, error) {
	if err := f.check(); err != nil {
		return nil, err
	}
	return f.inner.Get(ctx, key)
}

func (f *faultBackend) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	if err := f.check(); err != nil {
		return nil, err
	}
	return f.inner.GetRange(ctx, key, offset, length)
}

func (f *faultBackend) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	if err := f.check(); err != nil {
		return objstore.ObjectMeta{}, err
	}
	return f.inner.Stat(ctx, key)
}

func (f *faultBackend) GetWithETag(ctx context.Context, key string) ([]byte, string, error) {
	if err := f.check(); err != nil {
		return nil, "", err
	}
	gwe, ok := f.inner.(objstore.GetWithETagBackend)
	if !ok {
		return nil, "", errors.ErrUnsupported
	}
	return gwe.GetWithETag(ctx, key)
}

func (f *faultBackend) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	if err := f.check(); err != nil {
		return "", err
	}
	cb, ok := f.inner.(objstore.ConditionalBackend)
	if !ok {
		return "", errors.ErrUnsupported
	}
	return cb.PutIfAbsent(ctx, key, data, contentType)
}

func (f *faultBackend) PutIfMatch(ctx context.Context, key string, data []byte, contentType, expectedETag string) (string, error) {
	if err := f.check(); err != nil {
		return "", err
	}
	cb, ok := f.inner.(objstore.ConditionalBackend)
	if !ok {
		return "", errors.ErrUnsupported
	}
	return cb.PutIfMatch(ctx, key, data, contentType, expectedETag)
}

func (f *faultBackend) List(ctx context.Context, prefix, cursor string, maxKeys int) (objstore.ListPage, error) {
	if err := f.check(); err != nil {
		return objstore.ListPage{}, err
	}
	lb, ok := f.inner.(objstore.ListBackend)
	if !ok {
		return objstore.ListPage{}, errors.ErrUnsupported
	}
	return lb.List(ctx, prefix, cursor, maxKeys)
}

func (f *faultBackend) Delete(ctx context.Context, key string) error {
	if err := f.check(); err != nil {
		return err
	}
	db, ok := f.inner.(objstore.DeleteBackend)
	if !ok {
		return errors.ErrUnsupported
	}
	return db.Delete(ctx, key)
}

func makeBankRangeBounds(shard, numShards int) ([]byte, []byte) {
	var start, end []byte
	if shard > 0 {
		start = []byte(fmt.Sprintf("s%02d/", shard))
	}
	if shard < numShards-1 {
		end = []byte(fmt.Sprintf("s%02d/", shard+1))
	}
	return start, end
}

func makeBankAcctKey(shard, acct int) []byte {
	return []byte(fmt.Sprintf("s%02d/acct-%03d", shard, acct))
}

func seedBankShard(t *testing.T, ctx context.Context, workDir string, shard, accountsPerShard int, initialBalance int64, t0MVCC uint64, primary objstore.Backend, rootPrefix string) (*treedb.DB, string, *objstore.SnapshotManifest) {
	t.Helper()
	rid := fmt.Sprintf("range-%02d", shard+1)
	dir := filepath.Join(workDir, rid)
	opts := treedb.OptionsFor(treedb.ProfileDurable, dir)
	opts.ValueLog.PointerThreshold = 64
	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("open shard %d: %v", shard, err)
	}
	ms := mvcc.New(db)
	muts := make([]mvcc.Mutation, 0, accountsPerShard)
	for a := 0; a < accountsPerShard; a++ {
		acct := shard*accountsPerShard + a
		muts = append(muts, mvcc.Mutation{
			Key:   makeBankAcctKey(shard, acct),
			Value: []byte(strconv.FormatInt(initialBalance, 10)),
		})
	}
	if err := ms.CommitAt(t0MVCC, muts, mvcc.CommitRelaxed); err != nil {
		_ = db.Close()
		t.Fatalf("seed shard %d: %v", shard, err)
	}
	rangePrefix := dr.RangeSnapshotPrefix(rootPrefix, rid)
	man, err := objstore.StageIncrementalSnapshot(ctx, db, dir, primary, rangePrefix, nil, objstore.PublishOptions{
		SnapshotID:     fmt.Sprintf("snap-%s-g1-t0", rid),
		PartitionID:    rid,
		ConsensusEpoch: 1,
	})
	if err != nil {
		_ = db.Close()
		t.Fatalf("stage snapshot %s: %v", rid, err)
	}
	if _, err := objstore.PublishManifestConditional(ctx, primary.(objstore.ConditionalBackend), rangePrefix, man, ""); err != nil {
		_ = db.Close()
		t.Fatalf("publish snapshot manifest %s: %v", rid, err)
	}
	return db, dir, man
}

func TestDR_FailClosedWithoutObjStore(t *testing.T) {
	ctx := t.Context()
	if _, err := dr.NewAsyncWALShipper(dr.ShipperConfig{}); !errors.Is(err, dr.ErrObjStoreRequired) {
		t.Fatalf("NewAsyncWALShipper(nil) = %v, want ErrObjStoreRequired", err)
	}
	if _, err := dr.ComputeConsistentDRFrontier(ctx, dr.DRFrontierRequest{}); !errors.Is(err, dr.ErrObjStoreRequired) {
		t.Fatalf("ComputeConsistentDRFrontier(nil) = %v, want ErrObjStoreRequired", err)
	}
	if _, err := dr.ExecuteDRRecover(ctx, dr.DRRecoverRequest{}); !errors.Is(err, dr.ErrObjStoreRequired) {
		t.Fatalf("ExecuteDRRecover(nil) = %v, want ErrObjStoreRequired", err)
	}
}

func TestDR_TotalPrimaryRegionKillConsistentCrossShardCutAndZombieFence(t *testing.T) {
	const (
		numShards        = 4
		accountsPerShard = 4
		initialBalance   = int64(1000)
		expectedTotal    = int64(numShards*accountsPerShard) * initialBalance
	)

	ctx := t.Context()
	workDir := t.TempDir()
	rootPrefix := "prod-cluster-dr"

	usEastRaw := objstore.NewMemoryBackend()
	usEastS3 := newFaultBackend(usEastRaw, "503 Service Unavailable: us-east S3 blackholed")
	euCentralS3 := objstore.NewMemoryBackend()

	shipper, err := dr.NewAsyncWALShipper(dr.ShipperConfig{
		PrimaryBackend: usEastS3,
		DRBackend:      euCentralS3,
		Prefix:         rootPrefix,
		ClusterID:      "bank-global",
		Region:         "us-east",
		DRGeneration:   1,
		ConsensusEpoch: 1,
		FlushInterval:  25 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewAsyncWALShipper: %v", err)
	}
	defer func() { _ = shipper.Close() }()

	t0 := hlc.Timestamp{WallTime: 1_700_000_000_000_000_000, Logical: 1}
	t0MVCC, err := t0.ToMVCCUint64()
	if err != nil {
		t.Fatalf("t0MVCC: %v", err)
	}

	dbs := make([]*treedb.DB, numShards)
	defer func() {
		for _, db := range dbs {
			if db != nil {
				_ = db.Close()
			}
		}
	}()

	// Seed 4 shards in us-east and mirror initial snapshots to eu-central via objstore.MirrorSnapshot.
	for s := 0; s < numShards; s++ {
		rid := fmt.Sprintf("range-%02d", s+1)
		start, end := makeBankRangeBounds(s, numShards)
		db, _, _ := seedBankShard(t, ctx, workDir, s, accountsPerShard, initialBalance, t0MVCC, usEastS3, rootPrefix)
		dbs[s] = db
		if err := shipper.RegisterRange(ctx, dr.RangeBounds{
			RangeID:  rid,
			StartKey: start,
			EndKey:   end,
		}, t0); err != nil {
			t.Fatalf("RegisterRange(%s): %v", rid, err)
		}
		mirrorRes, err := shipper.MirrorRangeSnapshot(ctx, rid, t0)
		if err != nil {
			t.Fatalf("MirrorRangeSnapshot(%s): %v", rid, err)
		}
		if mirrorRes.Stats.ObjectsCopied == 0 {
			t.Fatalf("MirrorRangeSnapshot(%s) copied 0 objects, want > 0", rid)
		}
	}

	// Track expected balances at T_safe (T1).
	expectedAtT1 := make([]int64, numShards*accountsPerShard)
	for i := range expectedAtT1 {
		expectedAtT1[i] = initialBalance
	}

	t1a := hlc.Timestamp{WallTime: t0.WallTime + int64(100*time.Millisecond), Logical: 1}
	t1b := hlc.Timestamp{WallTime: t0.WallTime + int64(200*time.Millisecond), Logical: 1}
	t1c := hlc.Timestamp{WallTime: t0.WallTime + int64(250*time.Millisecond), Logical: 1}
	t1Closed := hlc.Timestamp{WallTime: t0.WallTime + int64(300*time.Millisecond), Logical: 1}
	t2Future := hlc.Timestamp{WallTime: t0.WallTime + int64(800*time.Millisecond), Logical: 1}
	t2Closed := hlc.Timestamp{WallTime: t0.WallTime + int64(900*time.Millisecond), Logical: 1}

	var tx1, tx2, tx3, tx4 txn.TxnID
	tx1[0], tx2[0], tx3[0], tx4[0] = 1, 2, 3, 4

	// Tx1 (<= T1): Complete 1-RTT Parallel Commit STAGING across range-01 -> range-02 (acct 0 -> acct 4, $150).
	k0 := makeBankAcctKey(0, 0)
	k4 := makeBankAcctKey(1, 4)
	expectedAtT1[0] -= 150
	expectedAtT1[4] += 150
	for _, item := range []struct {
		rid string
		e   dr.WALEntry
	}{
		{"range-01", dr.WALEntry{
			Kind: controlplane.WALEntryWriteIntent, Index: 1, RecordTS: t1a,
			Intent: &txn.WriteIntent{TxnID: tx1, AnchorKey: k0, ProvisionalTS: t1a, Op: txn.IntentPut, Key: k0, Value: []byte(strconv.FormatInt(expectedAtT1[0], 10))},
		}},
		{"range-02", dr.WALEntry{
			Kind: controlplane.WALEntryWriteIntent, Index: 1, RecordTS: t1a,
			Intent: &txn.WriteIntent{TxnID: tx1, AnchorKey: k0, ProvisionalTS: t1a, Op: txn.IntentPut, Key: k4, Value: []byte(strconv.FormatInt(expectedAtT1[4], 10))},
		}},
		{"range-01", dr.WALEntry{
			Kind: controlplane.WALEntryTxnRecord, Index: 2, RecordTS: t1a,
			TxnRecord: &txn.TxnRecord{ID: tx1, AnchorKey: k0, State: txn.TxnStaging, ReadTS: t1a, CommitTS: t1a, Participants: [][]byte{k0, k4}},
		}},
	} {
		if err := shipper.Enqueue(item.rid, item.e); err != nil {
			t.Fatalf("Enqueue tx1: %v", err)
		}
	}

	// Tx2 (<= T1): Half-resolved COMMITTED across range-03 -> range-04 (acct 8 -> acct 12, $225).
	k8 := makeBankAcctKey(2, 8)
	k12 := makeBankAcctKey(3, 12)
	expectedAtT1[8] -= 225
	expectedAtT1[12] += 225
	for _, item := range []struct {
		rid string
		e   dr.WALEntry
	}{
		{"range-03", dr.WALEntry{
			Kind: controlplane.WALEntryTxnRecord, Index: 1, RecordTS: t1b,
			TxnRecord: &txn.TxnRecord{ID: tx2, AnchorKey: k8, State: txn.TxnCommitted, ReadTS: t1b, CommitTS: t1b, Participants: [][]byte{k8, k12}},
		}},
		{"range-03", dr.WALEntry{
			Kind: controlplane.WALEntryMVCCCommit, Index: 2, RecordTS: t1b, CommitTS: t1b, TxnID: tx2,
			Key: k8, Value: []byte(strconv.FormatInt(expectedAtT1[8], 10)),
		}},
		{"range-04", dr.WALEntry{
			Kind: controlplane.WALEntryWriteIntent, Index: 1, RecordTS: t1b,
			Intent: &txn.WriteIntent{TxnID: tx2, AnchorKey: k8, ProvisionalTS: t1b, Op: txn.IntentPut, Key: k12, Value: []byte(strconv.FormatInt(expectedAtT1[12], 10))},
		}},
	} {
		if err := shipper.Enqueue(item.rid, item.e); err != nil {
			t.Fatalf("Enqueue tx2: %v", err)
		}
	}

	// Tx3 (<= T1): PENDING uncommitted transfer (range-02 -> range-03, $300) -> MUST be stripped!
	k5 := makeBankAcctKey(1, 5)
	k9 := makeBankAcctKey(2, 9)
	for _, item := range []struct {
		rid string
		e   dr.WALEntry
	}{
		{"range-02", dr.WALEntry{
			Kind: controlplane.WALEntryWriteIntent, Index: 2, RecordTS: t1c,
			Intent: &txn.WriteIntent{TxnID: tx3, AnchorKey: k5, ProvisionalTS: t1c, Op: txn.IntentPut, Key: k5, Value: []byte("700")},
		}},
		{"range-03", dr.WALEntry{
			Kind: controlplane.WALEntryWriteIntent, Index: 3, RecordTS: t1c,
			Intent: &txn.WriteIntent{TxnID: tx3, AnchorKey: k5, ProvisionalTS: t1c, Op: txn.IntentPut, Key: k9, Value: []byte("1300")},
		}},
		{"range-02", dr.WALEntry{
			Kind: controlplane.WALEntryTxnRecord, Index: 3, RecordTS: t1c,
			TxnRecord: &txn.TxnRecord{ID: tx3, AnchorKey: k5, State: txn.TxnPending, ReadTS: t1c, Participants: [][]byte{k5, k9}},
		}},
	} {
		if err := shipper.Enqueue(item.rid, item.e); err != nil {
			t.Fatalf("Enqueue tx3: %v", err)
		}
	}

	// Advance ALL 4 ranges to t1Closed and flush durably to eu-central DR bucket.
	for s := 0; s < numShards; s++ {
		if err := shipper.AdvanceClosedTimestamp(fmt.Sprintf("range-%02d", s+1), t1Closed); err != nil {
			t.Fatalf("AdvanceClosedTimestamp(t1): %v", err)
		}
	}
	if _, err := shipper.FlushOnce(ctx); err != nil {
		t.Fatalf("FlushOnce(t1): %v", err)
	}

	// Tx4 (> T1): Asymmetric shipping lag! range-01 ships a COMMITTED debit at t2Future
	// AND advances ClosedTS to t2Closed, while range-04 (credit side) NEVER ships before
	// catastrophic us-east total loss hits!
	k1 := makeBankAcctKey(0, 1)
	k13 := makeBankAcctKey(3, 13)
	if err := shipper.Enqueue("range-01", dr.WALEntry{
		Kind: controlplane.WALEntryTxnRecord, Index: 3, RecordTS: t2Future,
		TxnRecord: &txn.TxnRecord{ID: tx4, AnchorKey: k1, State: txn.TxnCommitted, ReadTS: t2Future, CommitTS: t2Future, Participants: [][]byte{k1, k13}},
	}); err != nil {
		t.Fatalf("Enqueue tx4 rec: %v", err)
	}
	if err := shipper.Enqueue("range-01", dr.WALEntry{
		Kind: controlplane.WALEntryMVCCCommit, Index: 4, RecordTS: t2Future, CommitTS: t2Future, TxnID: tx4,
		Key: k1, Value: []byte("600"),
	}); err != nil {
		t.Fatalf("Enqueue tx4 commit: %v", err)
	}
	if err := shipper.AdvanceClosedTimestamp("range-01", t2Closed); err != nil {
		t.Fatalf("AdvanceClosedTimestamp(range-01, t2): %v", err)
	}
	if _, err := shipper.FlushOnce(ctx); err != nil {
		t.Fatalf("FlushOnce(t2 partial): %v", err)
	}

	// CATASTROPHIC KILL: 100% of us-east nodes + us-east S3 endpoint blackholed!
	usEastS3.blackhole.Store(true)

	// Step A: Dry-run DR frontier computation over FailoverBackend (no mutation!).
	dryRes, err := dr.ExecuteDRRecover(ctx, dr.DRRecoverRequest{
		PrimaryBackend: usEastS3,
		DRBackend:      euCentralS3,
		Prefix:         rootPrefix,
		Region:         "eu-central",
		DryRun:         true,
		PrimaryTimeout: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("ExecuteDRRecover(dry-run): %v", err)
	}
	if !dryRes.DryRun || dryRes.SafeHLC != t1Closed || dryRes.DRGeneration != 1 || dryRes.FencedGeneration != 0 {
		t.Fatalf("unexpected dry-run result: %+v (want SafeHLC=%v DRGeneration=1 FencedGeneration=0)", dryRes, t1Closed)
	}

	// Seed a controlplane.ObjStoreMetadataStore in eu-central at Epoch 1 so
	// ExecuteDRRecover also fences any zombie primary ObjStoreMetadataStore!
	drMetaStore, err := controlplane.NewObjStoreMetadataStore(euCentralS3, rootPrefix)
	if err != nil {
		t.Fatalf("NewObjStoreMetadataStore: %v", err)
	}
	initState := controlplane.NewClusterState()
	for s := 0; s < numShards; s++ {
		rid := fmt.Sprintf("range-%02d", s+1)
		initState.Partitions[rid] = &controlplane.PartitionDescriptor{
			PartitionID: rid,
			Tier:        controlplane.TierHot,
			Epoch:       1,
			State:       controlplane.PartitionActive,
		}
	}
	staleMetaToken, err := drMetaStore.CompareAndSwap(ctx, "", initState)
	if err != nil {
		t.Fatalf("seed ObjStoreMetadataStore: %v", err)
	}

	// Step B: Execute real DR cutover in eu-central over objstore.FailoverBackend!
	restoreDir := filepath.Join(workDir, "eu-central-recovered")
	recRes, err := dr.ExecuteDRRecover(ctx, dr.DRRecoverRequest{
		PrimaryBackend: usEastS3,
		DRBackend:      euCentralS3,
		Prefix:         rootPrefix,
		Region:         "eu-central",
		RestoreDir:     restoreDir,
		PrimaryTimeout: 100 * time.Millisecond,
		BootstrapStore: drMetaStore,
	})
	if err != nil {
		t.Fatalf("ExecuteDRRecover: %v", err)
	}
	// Zombie primary control plane holding pre-cutover ObjStoreMetadataStore ETag
	// MUST hit HTTP 412 ErrConflict!
	if _, casErr := drMetaStore.CompareAndSwap(ctx, staleMetaToken, initState); !errors.Is(casErr, controlplane.ErrConflict) {
		t.Fatalf("zombie ObjStoreMetadataStore CAS err = %v, want controlplane.ErrConflict (HTTP 412)", casErr)
	}
	promotedState, _, err := drMetaStore.Load(ctx)
	if err != nil {
		t.Fatalf("load promoted ObjStoreMetadataStore: %v", err)
	}
	for s := 0; s < numShards; s++ {
		rid := fmt.Sprintf("range-%02d", s+1)
		if promotedState.Partitions[rid] == nil || promotedState.Partitions[rid].Epoch != 2 {
			t.Fatalf("promoted partition %s epoch = %+v, want 2", rid, promotedState.Partitions[rid])
		}
	}
	if recRes.SafeHLC != t1Closed {
		t.Fatalf("SafeHLC = %v, want %v", recRes.SafeHLC, t1Closed)
	}
	if recRes.FencedGeneration != 1 || recRes.DRGeneration != 2 || recRes.ConsensusEpoch != 2 {
		t.Fatalf("unexpected generations: fenced=%d next=%d epoch=%d", recRes.FencedGeneration, recRes.DRGeneration, recRes.ConsensusEpoch)
	}
	if recRes.Duration >= 10*time.Second {
		t.Fatalf("DR cutover RTO %v exceeded 10s budget", recRes.Duration)
	}
	if recRes.FailoverStats.CircuitTrips == 0 || recRes.FailoverStats.FallbackReads == 0 {
		t.Fatalf("expected FailoverBackend circuit trip and fallback reads on blackholed us-east S3, got %+v", recRes.FailoverStats)
	}
	if len(recRes.Ranges) != numShards {
		t.Fatalf("recovered %d ranges, want %d", len(recRes.Ranges), numShards)
	}

	// Verify 100% cross-shard ACID bank balance conservation & zero leaked intents!
	tSafeMVCC, err := recRes.SafeHLC.ToMVCCUint64()
	if err != nil {
		t.Fatalf("tSafeMVCC: %v", err)
	}
	var totalBalance int64
	for s := 0; s < numShards; s++ {
		rid := fmt.Sprintf("range-%02d", s+1)
		rr, ok := recRes.Ranges[rid]
		if !ok {
			t.Fatalf("missing recovered range %s", rid)
		}
		if rr.ConsensusEpoch != 2 || rr.DRGeneration != 2 {
			t.Fatalf("range %s epoch/gen = (%d,%d), want (2,2)", rid, rr.ConsensusEpoch, rr.DRGeneration)
		}
		rdb, err := treedb.Open(treedb.OptionsFor(treedb.ProfileDurable, rr.LocalDir))
		if err != nil {
			t.Fatalf("open recovered %s: %v", rid, err)
		}
		ms := mvcc.New(rdb)
		for a := 0; a < accountsPerShard; a++ {
			acct := s*accountsPerShard + a
			val, gerr := ms.GetAt(makeBankAcctKey(s, acct), tSafeMVCC)
			if gerr != nil || val.State != mvcc.Present {
				_ = rdb.Close()
				t.Fatalf("recovered acct %d missing: state=%v err=%v", acct, val.State, gerr)
			}
			bal, perr := strconv.ParseInt(string(val.Value), 10, 64)
			if perr != nil {
				_ = rdb.Close()
				t.Fatalf("parse acct %d=%q: %v", acct, val.Value, perr)
			}
			if bal != expectedAtT1[acct] {
				_ = rdb.Close()
				t.Fatalf("acct %d balance = %d, want %d (tx4 leaked or tx1/tx2 missing!)", acct, bal, expectedAtT1[acct])
			}
			totalBalance += bal
		}
		// Ensure NO uncommitted WriteIntents exist in recovered range DB.
		it, ierr := rdb.Iterator([]byte(txn.IntentKeyPrefix), []byte("\x00sys/intent0"))
		if ierr != nil {
			_ = rdb.Close()
			t.Fatalf("intent iterator %s: %v", rid, ierr)
		}
		if it.Valid() {
			leaked := string(it.Key())
			_ = it.Close()
			_ = rdb.Close()
			t.Fatalf("recovered %s leaked uncommitted WriteIntent %q", rid, leaked)
		}
		_ = it.Close()
		_ = rdb.Close()
	}
	if totalBalance != expectedTotal {
		t.Fatalf("BANK INVARIANT VIOLATION: totalBalance=%d != expected=%d", totalBalance, expectedTotal)
	}

	// ZOMBIE PRIMARY REVIVAL: Un-blackhole us-east S3 and attempt zombie WAL + snapshot writes!
	usEastS3.blackhole.Store(false)
	if err := shipper.Enqueue("range-01", dr.WALEntry{
		Kind: controlplane.WALEntryMVCCCommit, Index: 5, RecordTS: t2Closed, CommitTS: t2Closed,
		Key: k1, Value: []byte("1"),
	}); err != nil {
		t.Fatalf("pre-fence zombie Enqueue: %v", err)
	}
	_, fenceErr := shipper.FlushOnce(ctx)
	if !errors.Is(fenceErr, dr.ErrFenced) || !errors.Is(fenceErr, objstore.ErrPreconditionFailed) {
		t.Fatalf("zombie FlushOnce err = %v, want ErrFenced + objstore.ErrPreconditionFailed (HTTP 412)", fenceErr)
	}
	if !shipper.IsFenced() {
		t.Fatalf("expected zombie shipper.IsFenced() == true after HTTP 412")
	}
	// Subsequent zombie Enqueue and MirrorRangeSnapshot MUST fail closed immediately with ErrFenced!
	if err := shipper.Enqueue("range-01", dr.WALEntry{Kind: controlplane.WALEntryMVCCCommit, Index: 6, RecordTS: t2Closed, CommitTS: t2Closed, Key: k1, Value: []byte("2")}); !errors.Is(err, dr.ErrFenced) {
		t.Fatalf("post-fence zombie Enqueue err = %v, want ErrFenced", err)
	}
	if _, err := shipper.MirrorRangeSnapshot(ctx, "range-01", t2Closed); !errors.Is(err, dr.ErrFenced) {
		t.Fatalf("post-fence zombie MirrorRangeSnapshot err = %v, want ErrFenced", err)
	}

	// Verify promoted eu-central DR generation remained intact at 2!
	postFrontier, err := dr.ComputeConsistentDRFrontier(ctx, dr.DRFrontierRequest{
		DRBackend: euCentralS3,
		Prefix:    rootPrefix,
	})
	if err != nil {
		t.Fatalf("post-zombie ComputeConsistentDRFrontier: %v", err)
	}
	if postFrontier.DRGeneration != 2 || postFrontier.ConsensusEpoch != 2 {
		t.Fatalf("zombie corrupted DR generation/epoch: got (%d,%d), want (2,2)", postFrontier.DRGeneration, postFrontier.ConsensusEpoch)
	}
}

func TestAsyncWALShipper_LagAndFence(t *testing.T) {
	ctx := t.Context()
	workDir := t.TempDir()
	rootPrefix := "gc-safe-dr"

	primary := objstore.NewMemoryBackend()
	drBucket := objstore.NewMemoryBackend()

	t0 := hlc.Timestamp{WallTime: 1_700_000_000_000_000_000, Logical: 1}
	t0MVCC, _ := t0.ToMVCCUint64()
	db, _, _ := seedBankShard(t, ctx, workDir, 0, 2, 500, t0MVCC, primary, rootPrefix)
	defer func() { _ = db.Close() }()

	var fencedCalled atomic.Bool
	shipper, err := dr.NewAsyncWALShipper(dr.ShipperConfig{
		PrimaryBackend: primary,
		DRBackend:      drBucket,
		Prefix:         rootPrefix,
		DRGeneration:   1,
		ConsensusEpoch: 1,
		FlushInterval:  20 * time.Millisecond,
		OnFenced: func(error) {
			fencedCalled.Store(true)
		},
	})
	if err != nil {
		t.Fatalf("NewAsyncWALShipper: %v", err)
	}
	defer func() { _ = shipper.Close() }()

	if err := shipper.RegisterRange(ctx, dr.RangeBounds{RangeID: "range-01"}, t0); err != nil {
		t.Fatalf("RegisterRange: %v", err)
	}
	if _, err := shipper.MirrorRangeSnapshot(ctx, "range-01", t0); err != nil {
		t.Fatalf("MirrorRangeSnapshot: %v", err)
	}

	shipper.Start(ctx)

	// Concurrent lock-free Enqueue from 4 producers.
	var wg sync.WaitGroup
	for p := 0; p < 4; p++ {
		p := p
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				ts := hlc.Timestamp{WallTime: t0.WallTime + int64((p*100+i+1)*int(time.Millisecond)), Logical: 1}
				_ = shipper.Enqueue("range-01", dr.WALEntry{
					Kind:     controlplane.WALEntryMVCCCommit,
					Index:    uint64(p*100 + i + 1),
					RecordTS: ts,
					CommitTS: ts,
					Key:      []byte(fmt.Sprintf("s00/k-%d-%d", p, i)),
					Value:    []byte("v"),
				})
			}
		}()
	}
	wg.Wait()
	finalTS := hlc.Timestamp{WallTime: t0.WallTime + int64(500*time.Millisecond), Logical: 1}
	if err := shipper.AdvanceClosedTimestamp("range-01", finalTS); err != nil {
		t.Fatalf("AdvanceClosedTimestamp: %v", err)
	}

	// Wait for background micro-batched worker to flush all 200 records.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		st := shipper.Stats()
		if st.RecordsShipped >= 200 && st.PendingRecords == 0 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	st := shipper.Stats()
	if st.RecordsShipped < 200 || st.SegmentsShipped == 0 {
		t.Fatalf("expected >= 200 records shipped in background, got %+v", st)
	}

	// Verify ALL WAL objects live strictly under <prefix>/wal/... and survive GarbageCollectRemote!
	walPrefix := path.Join(rootPrefix, "wal") + "/"
	page, err := drBucket.List(ctx, walPrefix, "", 1000)
	if err != nil {
		t.Fatalf("List(%s): %v", walPrefix, err)
	}
	if len(page.Objects) == 0 {
		t.Fatalf("expected WAL objects under %s", walPrefix)
	}
	for _, obj := range page.Objects {
		if !strings.HasPrefix(obj.Key, walPrefix) {
			t.Fatalf("WAL object %q escaped %s", obj.Key, walPrefix)
		}
	}

	// Run objstore.GarbageCollectRemote on the range snapshot prefix -> MUST NOT delete ANY WAL object!
	rangeSnapPrefix := dr.RangeSnapshotPrefix(rootPrefix, "range-01")
	if _, err := objstore.GarbageCollectRemote(ctx, drBucket, rangeSnapPrefix, objstore.GCOptions{
		AllowUnfenced: true,
	}); err != nil {
		t.Fatalf("GarbageCollectRemote(range): %v", err)
	}
	for _, obj := range page.Objects {
		if _, err := drBucket.Stat(ctx, obj.Key); err != nil {
			t.Fatalf("GarbageCollectRemote deleted WAL object %q: %v", obj.Key, err)
		}
	}

	// Trigger DR cutover to fence generation 1 -> background worker must self-halt via HTTP 412.
	if _, err := dr.ExecuteDRRecover(ctx, dr.DRRecoverRequest{
		DRBackend:  drBucket,
		Prefix:     rootPrefix,
		RestoreDir: filepath.Join(workDir, "recovered"),
	}); err != nil {
		t.Fatalf("ExecuteDRRecover: %v", err)
	}
	_ = shipper.Enqueue("range-01", dr.WALEntry{
		Kind:     controlplane.WALEntryMVCCCommit,
		Index:    999,
		RecordTS: finalTS,
		CommitTS: finalTS,
		Key:      []byte("s00/zombie"),
		Value:    []byte("bad"),
	})
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && !shipper.IsFenced() {
		time.Sleep(15 * time.Millisecond)
	}
	if !shipper.IsFenced() || !fencedCalled.Load() {
		t.Fatalf("expected background shipper to self-halt and invoke OnFenced, fenced=%v cb=%v", shipper.IsFenced(), fencedCalled.Load())
	}
}

func TestDR_Perf_SustainedLagAnd64RangeCutoverRTO(t *testing.T) {
	ctx := t.Context()
	workDir := t.TempDir()
	rootPrefix := "perf-64-range-dr"

	primaryRaw := objstore.NewMemoryBackend()
	primary := newFaultBackend(primaryRaw, "503 primary region lost")
	drBucket := objstore.NewMemoryBackend()

	const numRanges = 64
	shipper, err := dr.NewAsyncWALShipper(dr.ShipperConfig{
		PrimaryBackend:    primary,
		DRBackend:         drBucket,
		Prefix:            rootPrefix,
		ClusterID:         "perf-64",
		Region:            "us-east",
		DRGeneration:      1,
		ConsensusEpoch:    1,
		FlushInterval:     250 * time.Millisecond,
		RingCapacity:      16384,
		MirrorConcurrency: 8,
	})
	if err != nil {
		t.Fatalf("NewAsyncWALShipper: %v", err)
	}
	defer func() { _ = shipper.Close() }()

	t0 := hlc.Timestamp{WallTime: 1_700_000_000_000_000_000, Logical: 1}
	t0MVCC, _ := t0.ToMVCCUint64()

	// Create and mirror 64 ranges.
	for s := 0; s < numRanges; s++ {
		rid := fmt.Sprintf("range-%02d", s+1)
		start, end := makeBankRangeBounds(s, numRanges)
		db, _, _ := seedBankShard(t, ctx, workDir, s, 2, 1000, t0MVCC, primary, rootPrefix)
		_ = db.Close()
		if err := shipper.RegisterRange(ctx, dr.RangeBounds{
			RangeID:  rid,
			StartKey: start,
			EndKey:   end,
		}, t0); err != nil {
			t.Fatalf("RegisterRange(%s): %v", rid, err)
		}
		if _, err := shipper.MirrorRangeSnapshot(ctx, rid, t0); err != nil {
			t.Fatalf("MirrorRangeSnapshot(%s): %v", rid, err)
		}
	}

	// Measure foreground OLTP enqueue latency/overhead with 250ms async flush worker active.
	shipper.Start(ctx)
	const enqueueOps = 5000
	t1 := hlc.Timestamp{WallTime: t0.WallTime + int64(50*time.Millisecond), Logical: 1}
	enqStart := time.Now()
	for i := 0; i < enqueueOps; i++ {
		rid := fmt.Sprintf("range-%02d", (i%numRanges)+1)
		if err := shipper.Enqueue(rid, dr.WALEntry{
			Kind:     controlplane.WALEntryMVCCCommit,
			Index:    uint64(i/numRanges + 1),
			RecordTS: t1,
			CommitTS: t1,
			Key:      []byte(fmt.Sprintf("s%02d/k-%d", i%numRanges, i)),
			Value:    []byte("payload-value"),
		}); err != nil {
			t.Fatalf("Enqueue %d: %v", i, err)
		}
	}
	enqElapsed := time.Since(enqStart)
	nsPerEnqueue := float64(enqElapsed.Nanoseconds()) / float64(enqueueOps)

	tClosed := hlc.Timestamp{WallTime: t1.WallTime + int64(50*time.Millisecond), Logical: 1}
	for s := 0; s < numRanges; s++ {
		if err := shipper.AdvanceClosedTimestamp(fmt.Sprintf("range-%02d", s+1), tClosed); err != nil {
			t.Fatalf("AdvanceClosedTimestamp: %v", err)
		}
	}
	// Wait for 250ms background flush to ship all 5,000 records.
	shipWaitStart := time.Now()
	deadline := shipWaitStart.Add(5 * time.Second)
	for time.Now().Before(deadline) {
		st := shipper.Stats()
		if st.RecordsShipped >= enqueueOps && st.PendingRecords == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	shipLag := time.Since(shipWaitStart)
	if st := shipper.Stats(); st.RecordsShipped < enqueueOps {
		t.Fatalf("background 250ms shipper shipped %d/%d records", st.RecordsShipped, enqueueOps)
	}

	// Blackhole primary S3 and time full 64-range DR cutover RTO!
	primary.blackhole.Store(true)
	restoreDir := filepath.Join(workDir, "recovered-64")
	recStart := time.Now()
	res, err := dr.ExecuteDRRecover(ctx, dr.DRRecoverRequest{
		PrimaryBackend:      primary,
		DRBackend:           drBucket,
		Prefix:              rootPrefix,
		Region:              "eu-central",
		RestoreDir:          restoreDir,
		PrimaryTimeout:      50 * time.Millisecond,
		RecoveryConcurrency: 16,
	})
	if err != nil {
		t.Fatalf("ExecuteDRRecover(64 ranges): %v", err)
	}
	rto := time.Since(recStart)
	if len(res.Ranges) != numRanges {
		t.Fatalf("recovered %d ranges, want %d", len(res.Ranges), numRanges)
	}
	if rto >= 10*time.Second {
		t.Fatalf("64-range DR cutover RTO = %v >= 10s SLA", rto)
	}
	t.Logf("PERF_RECEIPT: ranges=%d enqueue_ops=%d fg_enqueue_ns=%.1f bg_250ms_ship_lag=%v rto_64range=%v wal_segments=%d",
		numRanges, enqueueOps, nsPerEnqueue, shipLag, rto, res.WALSegmentsReplayed)
	if _, err := os.Stat(filepath.Join(restoreDir, "range-64")); err != nil {
		t.Fatalf("stat recovered range-64: %v", err)
	}
}

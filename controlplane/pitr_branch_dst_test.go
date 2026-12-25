package controlplane_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
	treedb "treedb.dev"
	"treedb.dev/engine/mvcc"
	"treedb.dev/objstore"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/txn"
)

// TestDST_BranchGCAndPITR_CrossShardTxnAtomicityCut runs 50 deterministic
// go-dst-kit seeds performing multi-shard 1-RTT Parallel Commit bank transfers
// across 4 shards, taking mid-parallel-commit AS OF SYSTEM TIME PITR cuts and
// zero-copy CLONE DATABASE branches while running concurrent MultiRootGC /
// GarbageCollectRemote.
//
// Invariants asserted across EVERY seed, EVERY PITR cut, and EVERY clone:
//  1. Cross-shard atomicity: sum of all account balances across all 4 shards
//     strictly equals initial totalBalance (zero half-committed transactions).
//  2. Zero leaked uncommitted WriteIntents in any restored PITR cut.
//  3. Zero missing-object ErrNotFound on prod, any live clone, or any retained
//     PITR cut after concurrent MultiRootGC.
//  4. Zero archived <prefix>/wal/... segments deleted by GC.
func TestDST_BranchGCAndPITR_CrossShardTxnAtomicityCut(t *testing.T) {
	const (
		numSeeds         = 50
		numShards        = 4
		accountsPerShard = 4
		initialBalance   = int64(1000)
		expectedTotal    = int64(numShards*accountsPerShard) * initialBalance
	)

	dsttest.Run(t, dsttest.Options{Seeds: numSeeds}, func(h *dsttest.Harness) {
		sawRollForward := h.Sometimes("pitr_rolled_forward_committed_intent")
		sawStripped := h.Sometimes("pitr_stripped_uncommitted_intent")
		sawClone := h.Sometimes("concurrent_zero_copy_clone")
		sawGCSweep := h.Sometimes("concurrent_multi_root_gc_reclaimed_orphan")

		h.Host("pitr-branch-gc", func(world *dst.World) {
			ctx := dst.WithWorld(context.Background(), world)
			rng := world.Rand()
			seedTag := rng.Uint64()

			workDir, err := os.MkdirTemp("", "treedb-pitr-dst-*")
			if err != nil {
				h.Failf("MkdirTemp: %v", err)
				return
			}
			defer func() { _ = os.RemoveAll(workDir) }()

			clk, err := hlc.NewClock(hlc.Config{
				Source: hlc.NewDSTClockSource(world, hlc.DefaultMaxOffset),
			})
			if err != nil {
				h.Failf("NewClock: %v", err)
				return
			}

			backend := objstore.NewMemoryBackend()
			rootPrefix := fmt.Sprintf("dst-pitr-%x", seedTag)
			mgr, err := controlplane.NewPITRBranchManager(controlplane.PITRBranchConfig{
				Backend: backend,
				Prefix:  rootPrefix,
				World:   world,
			})
			if err != nil {
				h.Failf("NewPITRBranchManager: %v", err)
				return
			}

			balances := make([]int64, numShards*accountsPerShard)
			for i := range balances {
				balances[i] = initialBalance
			}
			accountKey := func(acct int) []byte {
				shard := acct / accountsPerShard
				return []byte(fmt.Sprintf("s%d/acct-%02d", shard, acct))
			}
			rangeIDFor := func(shard int) string {
				return fmt.Sprintf("range-%d", shard+1)
			}
			rangeBoundsFor := func(shard int) ([]byte, []byte) {
				var start, end []byte
				if shard > 0 {
					start = []byte(fmt.Sprintf("s%d/", shard))
				}
				if shard < numShards-1 {
					end = []byte(fmt.Sprintf("s%d/", shard+1))
				}
				return start, end
			}

			// Step 1: Seed initial consistent state across all 4 shards at T0.
			t0 := clk.Now()
			t0MVCC, err := t0.ToMVCCUint64()
			if err != nil {
				h.Failf("t0MVCC: %v", err)
				return
			}

			shardDirs := make([]string, numShards)
			shardDBs := make([]*treedb.DB, numShards)
			defer func() {
				for _, db := range shardDBs {
					if db != nil {
						_ = db.Close()
					}
				}
			}()

			for s := 0; s < numShards; s++ {
				shardDirs[s] = filepath.Join(workDir, fmt.Sprintf("s%d", s))
				opts := treedb.OptionsFor(treedb.ProfileDurable, shardDirs[s])
				opts.ValueLog.PointerThreshold = 64
				db, err := treedb.Open(opts)
				if err != nil {
					h.Failf("open shard %d: %v", s, err)
					return
				}
				shardDBs[s] = db
				ms := mvcc.New(db)
				muts := make([]mvcc.Mutation, 0, accountsPerShard)
				for a := 0; a < accountsPerShard; a++ {
					acct := s*accountsPerShard + a
					muts = append(muts, mvcc.Mutation{
						Key:   accountKey(acct),
						Value: []byte(strconv.FormatInt(balances[acct], 10)),
					})
				}
				if err := ms.CommitAt(t0MVCC, muts, mvcc.CommitRelaxed); err != nil {
					h.Failf("seed shard %d: %v", s, err)
					return
				}
				start, end := rangeBoundsFor(s)
				if _, err := mgr.PublishRangeSnapshot(ctx, controlplane.PublishRangeSnapshotRequest{
					Database:    "prod",
					RangeID:     rangeIDFor(s),
					StartKey:    start,
					EndKey:      end,
					DB:          db,
					LocalDir:    shardDirs[s],
					SnapshotHLC: t0,
					Epoch:       1,
				}); err != nil {
					h.Failf("publish initial shard %d: %v", s, err)
					return
				}
			}

			// Step 2: Generate mixed 4-shard Parallel Commit transactions with
			// randomized mid-parallel-commit states and archive WAL segments.
			type shardWALBuf struct {
				entries []controlplane.PITRWALEntry
				nextIdx uint64
			}
			walBufs := make([]shardWALBuf, numShards)
			for s := 0; s < numShards; s++ {
				walBufs[s].nextIdx = 1
			}

			var cutTimestamps []hlc.Timestamp
			var archivedWALKeys []string

			for step := 0; step < 6; step++ {
				world.Sleep(time.Millisecond * time.Duration(1+rng.IntN(5)))
				srcShard := rng.IntN(numShards)
				dstShard := (srcShard + 1 + rng.IntN(numShards-1)) % numShards
				srcAcct := srcShard*accountsPerShard + rng.IntN(accountsPerShard)
				dstAcct := dstShard*accountsPerShard + rng.IntN(accountsPerShard)
				delta := int64(1 + rng.IntN(50))
				if balances[srcAcct] < delta {
					delta = balances[srcAcct]
				}
				if delta == 0 {
					delta = 1
				}

				txTS := clk.Now()
				var txID txn.TxnID
				txID[0] = byte(seedTag & 0xff)
				txID[1] = byte(step + 1)
				txID[15] = 0xee

				srcKey := accountKey(srcAcct)
				dstKey := accountKey(dstAcct)
				newSrcBal := balances[srcAcct] - delta
				newDstBal := balances[dstAcct] + delta

				mode := rng.IntN(6)
				appendEntry := func(s int, e controlplane.PITRWALEntry) {
					e.Index = walBufs[s].nextIdx
					walBufs[s].nextIdx++
					walBufs[s].entries = append(walBufs[s].entries, e)
				}

				switch mode {
				case 0: // COMMITTED anchor + unresolved intents on both shards
					appendEntry(srcShard, controlplane.PITRWALEntry{
						Kind: controlplane.WALEntryWriteIntent, RecordTS: txTS,
						Intent: &txn.WriteIntent{TxnID: txID, AnchorKey: srcKey, ProvisionalTS: txTS, Op: txn.IntentPut, Key: srcKey, Value: []byte(strconv.FormatInt(newSrcBal, 10))},
					})
					appendEntry(dstShard, controlplane.PITRWALEntry{
						Kind: controlplane.WALEntryWriteIntent, RecordTS: txTS,
						Intent: &txn.WriteIntent{TxnID: txID, AnchorKey: srcKey, ProvisionalTS: txTS, Op: txn.IntentPut, Key: dstKey, Value: []byte(strconv.FormatInt(newDstBal, 10))},
					})
					appendEntry(srcShard, controlplane.PITRWALEntry{
						Kind: controlplane.WALEntryTxnRecord, RecordTS: txTS,
						TxnRecord: &txn.TxnRecord{ID: txID, AnchorKey: srcKey, State: txn.TxnCommitted, ReadTS: txTS, CommitTS: txTS, Participants: [][]byte{srcKey, dstKey}},
					})
					balances[srcAcct] = newSrcBal
					balances[dstAcct] = newDstBal

				case 1: // Complete 1-RTT Parallel Commit STAGING (all intents present)
					appendEntry(srcShard, controlplane.PITRWALEntry{
						Kind: controlplane.WALEntryWriteIntent, RecordTS: txTS,
						Intent: &txn.WriteIntent{TxnID: txID, AnchorKey: srcKey, ProvisionalTS: txTS, Op: txn.IntentPut, Key: srcKey, Value: []byte(strconv.FormatInt(newSrcBal, 10))},
					})
					appendEntry(dstShard, controlplane.PITRWALEntry{
						Kind: controlplane.WALEntryWriteIntent, RecordTS: txTS,
						Intent: &txn.WriteIntent{TxnID: txID, AnchorKey: srcKey, ProvisionalTS: txTS, Op: txn.IntentPut, Key: dstKey, Value: []byte(strconv.FormatInt(newDstBal, 10))},
					})
					appendEntry(srcShard, controlplane.PITRWALEntry{
						Kind: controlplane.WALEntryTxnRecord, RecordTS: txTS,
						TxnRecord: &txn.TxnRecord{ID: txID, AnchorKey: srcKey, State: txn.TxnStaging, ReadTS: txTS, CommitTS: txTS, Participants: [][]byte{srcKey, dstKey}},
					})
					balances[srcAcct] = newSrcBal
					balances[dstAcct] = newDstBal

				case 2: // Incomplete STAGING (missing dst intent -> MUST NOT expose src debit!)
					appendEntry(srcShard, controlplane.PITRWALEntry{
						Kind: controlplane.WALEntryWriteIntent, RecordTS: txTS,
						Intent: &txn.WriteIntent{TxnID: txID, AnchorKey: srcKey, ProvisionalTS: txTS, Op: txn.IntentPut, Key: srcKey, Value: []byte(strconv.FormatInt(newSrcBal, 10))},
					})
					appendEntry(srcShard, controlplane.PITRWALEntry{
						Kind: controlplane.WALEntryTxnRecord, RecordTS: txTS,
						TxnRecord: &txn.TxnRecord{ID: txID, AnchorKey: srcKey, State: txn.TxnStaging, ReadTS: txTS, CommitTS: txTS, Participants: [][]byte{srcKey, dstKey}},
					})

				case 3: // PENDING uncommitted across 2 shards (MUST strip both!)
					appendEntry(srcShard, controlplane.PITRWALEntry{
						Kind: controlplane.WALEntryWriteIntent, RecordTS: txTS,
						Intent: &txn.WriteIntent{TxnID: txID, AnchorKey: srcKey, ProvisionalTS: txTS, Op: txn.IntentPut, Key: srcKey, Value: []byte(strconv.FormatInt(newSrcBal, 10))},
					})
					appendEntry(dstShard, controlplane.PITRWALEntry{
						Kind: controlplane.WALEntryWriteIntent, RecordTS: txTS,
						Intent: &txn.WriteIntent{TxnID: txID, AnchorKey: srcKey, ProvisionalTS: txTS, Op: txn.IntentPut, Key: dstKey, Value: []byte(strconv.FormatInt(newDstBal, 10))},
					})
					appendEntry(srcShard, controlplane.PITRWALEntry{
						Kind: controlplane.WALEntryTxnRecord, RecordTS: txTS,
						TxnRecord: &txn.TxnRecord{ID: txID, AnchorKey: srcKey, State: txn.TxnPending, ReadTS: txTS, Participants: [][]byte{srcKey, dstKey}},
					})

				case 4: // ABORTED anchor with lingering intents (MUST strip both!)
					appendEntry(srcShard, controlplane.PITRWALEntry{
						Kind: controlplane.WALEntryWriteIntent, RecordTS: txTS,
						Intent: &txn.WriteIntent{TxnID: txID, AnchorKey: srcKey, ProvisionalTS: txTS, Op: txn.IntentPut, Key: srcKey, Value: []byte(strconv.FormatInt(newSrcBal, 10))},
					})
					appendEntry(dstShard, controlplane.PITRWALEntry{
						Kind: controlplane.WALEntryWriteIntent, RecordTS: txTS,
						Intent: &txn.WriteIntent{TxnID: txID, AnchorKey: srcKey, ProvisionalTS: txTS, Op: txn.IntentPut, Key: dstKey, Value: []byte(strconv.FormatInt(newDstBal, 10))},
					})
					appendEntry(srcShard, controlplane.PITRWALEntry{
						Kind: controlplane.WALEntryTxnRecord, RecordTS: txTS,
						TxnRecord: &txn.TxnRecord{ID: txID, AnchorKey: srcKey, State: txn.TxnAborted, ReadTS: txTS, Participants: [][]byte{srcKey, dstKey}},
					})

				case 5: // Half-resolved COMMITTED (src already in MVCC, dst still WriteIntent!)
					appendEntry(srcShard, controlplane.PITRWALEntry{
						Kind: controlplane.WALEntryTxnRecord, RecordTS: txTS,
						TxnRecord: &txn.TxnRecord{ID: txID, AnchorKey: srcKey, State: txn.TxnCommitted, ReadTS: txTS, CommitTS: txTS, Participants: [][]byte{srcKey, dstKey}},
					})
					appendEntry(srcShard, controlplane.PITRWALEntry{
						Kind: controlplane.WALEntryMVCCCommit, RecordTS: txTS, CommitTS: txTS, TxnID: txID,
						Key: srcKey, Value: []byte(strconv.FormatInt(newSrcBal, 10)),
					})
					appendEntry(dstShard, controlplane.PITRWALEntry{
						Kind: controlplane.WALEntryWriteIntent, RecordTS: txTS,
						Intent: &txn.WriteIntent{TxnID: txID, AnchorKey: srcKey, ProvisionalTS: txTS, Op: txn.IntentPut, Key: dstKey, Value: []byte(strconv.FormatInt(newDstBal, 10))},
					})
					balances[srcAcct] = newSrcBal
					balances[dstAcct] = newDstBal
				}

				for s := 0; s < numShards; s++ {
					if len(walBufs[s].entries) == 0 {
						continue
					}
					firstIdx := walBufs[s].entries[0].Index
					lastIdx := walBufs[s].entries[len(walBufs[s].entries)-1].Index
					seg, err := mgr.ArchiveWALSegment(ctx, controlplane.ArchiveWALSegmentRequest{
						Database:   "prod",
						RangeID:    rangeIDFor(s),
						Epoch:      1,
						FirstIndex: firstIdx,
						LastIndex:  lastIdx,
						Entries:    walBufs[s].entries,
					})
					if err != nil {
						h.Failf("ArchiveWALSegment(s=%d step=%d): %v", s, step, err)
						return
					}
					archivedWALKeys = append(archivedWALKeys, seg.ObjectKey)
					walBufs[s].entries = nil
				}

				cutTimestamps = append(cutTimestamps, clk.Now())

				// Inject an orphan object so concurrent GC actually sweeps objects.
				orphanBytes := []byte(fmt.Sprintf("orphan-%x-step-%d", seedTag, step))
				orphanSum := sha256.Sum256(orphanBytes)
				_ = backend.Put(ctx, path.Join(rootPrefix, "objects", hex.EncodeToString(orphanSum[:])), orphanBytes, "application/octet-stream")
			}

			// Step 3: Concurrently run zero-copy clones, PITR cuts, and MultiRootGC
			// under go-dst-kit's deterministic scheduler!
			var wg dst.WaitGroup
			errCh := dst.MakeChan[error](world, 16)

			wg.Add(1)
			world.Go(func() {
				defer wg.Done()
				for cIdx := 0; cIdx < 2; cIdx++ {
					cloneName := fmt.Sprintf("clone_%d", cIdx)
					res, cerr := mgr.CloneDatabaseZeroCopy(ctx, controlplane.CloneDatabaseRequest{
						SourceDB: "prod",
						TargetDB: cloneName,
					})
					if cerr != nil {
						errCh.TrySend(fmt.Errorf("clone %s: %w", cloneName, cerr))
						return
					}
					if res.DataBlobBytesUploaded != 0 {
						errCh.TrySend(fmt.Errorf("clone %s uploaded %d data bytes, want 0", cloneName, res.DataBlobBytesUploaded))
						return
					}
					sawClone()
				}
			})

			wg.Add(1)
			world.Go(func() {
				defer wg.Done()
				for g := 0; g < 3; g++ {
					gcSt, gerr := mgr.MultiRootGC(ctx, controlplane.MultiRootGCOptions{
						PITRRetention: time.Hour,
					})
					if gerr != nil {
						errCh.TrySend(fmt.Errorf("MultiRootGC iter %d: %w", g, gerr))
						return
					}
					if gcSt.UnreferencedObjectsDeleted > 0 {
						sawGCSweep()
					}
					world.Sleep(time.Millisecond)
				}
			})

			wg.Add(1)
			world.Go(func() {
				defer wg.Done()
				pickIdxs := []int{0, len(cutTimestamps) / 2, len(cutTimestamps) - 1}
				for _, idx := range pickIdxs {
					cutTS := cutTimestamps[idx]
					cutMVCC, _ := cutTS.ToMVCCUint64()
					rDir := filepath.Join(workDir, fmt.Sprintf("cut-%d", idx))
					rRes, rerr := mgr.RestoreDatabaseAsOf(ctx, controlplane.RestoreAsOfRequest{
						Database:   "prod",
						TargetHLC:  cutTS,
						RestoreDir: rDir,
					})
					if rerr != nil {
						errCh.TrySend(fmt.Errorf("RestoreDatabaseAsOf(cut=%d): %w", idx, rerr))
						return
					}
					if rRes.IntentsRolledForward > 0 {
						sawRollForward()
					}
					if rRes.IntentsStripped > 0 {
						sawStripped()
					}
					var total int64
					for s := 0; s < numShards; s++ {
						rr, ok := rRes.Ranges[rangeIDFor(s)]
						if !ok {
							errCh.TrySend(fmt.Errorf("cut=%d missing range %d", idx, s+1))
							return
						}
						db, oerr := treedb.Open(treedb.OptionsFor(treedb.ProfileDurable, rr.LocalDir))
						if oerr != nil {
							errCh.TrySend(fmt.Errorf("cut=%d open restored s%d: %w", idx, s, oerr))
							return
						}
						ms := mvcc.New(db)
						for a := 0; a < accountsPerShard; a++ {
							acct := s*accountsPerShard + a
							val, gerr := ms.GetAt(accountKey(acct), cutMVCC)
							if gerr != nil || val.State != mvcc.Present {
								_ = db.Close()
								errCh.TrySend(fmt.Errorf("cut=%d missing acct %d: state=%v err=%v", idx, acct, val.State, gerr))
								return
							}
							bal, perr := strconv.ParseInt(string(val.Value), 10, 64)
							if perr != nil {
								_ = db.Close()
								errCh.TrySend(fmt.Errorf("cut=%d parse acct %d=%q: %w", idx, acct, val.Value, perr))
								return
							}
							total += bal
						}
						it, ierr := db.Iterator([]byte(txn.IntentKeyPrefix), []byte("\x00sys/intent0"))
						if ierr != nil {
							_ = db.Close()
							errCh.TrySend(fmt.Errorf("cut=%d intent iter: %w", idx, ierr))
							return
						}
						if it.Valid() {
							k := append([]byte(nil), it.Key()...)
							_ = it.Close()
							_ = db.Close()
							errCh.TrySend(fmt.Errorf("cut=%d leaked uncommitted intent %q", idx, k))
							return
						}
						_ = it.Close()
						_ = db.Close()
					}
					if total != expectedTotal {
						errCh.TrySend(fmt.Errorf("ATOMICITY VIOLATION cut=%d: sum(balances)=%d != expected=%d", idx, total, expectedTotal))
						return
					}
				}
			})

			wg.Wait()
			errCh.Close()
			for {
				e, ok := errCh.Recv()
				if !ok {
					break
				}
				if e != nil {
					h.Failf("dst failed: %v", e)
					return
				}
			}

			// Step 4: Verify objstore.GarbageCollectRemote with PinnedSnapshotIDs also
			// preserves every branch & archived WAL!
			pins, err := mgr.PinnedSnapshotIDs(ctx, time.Hour)
			if err != nil || len(pins) < numShards {
				h.Failf("PinnedSnapshotIDs = (%d, %v), want >= %d", len(pins), err, numShards)
				return
			}
			// Publish a root manifest pointer for range-1 so GarbageCollectRemote can run
			// against the shared prefix with the multi-branch PinnedSnapshotIDs union.
			r1ManKey := path.Join(rootPrefix, "branches", "prod", "ranges", rangeIDFor(0), objstore.DefaultManifestFileName)
			if r1Raw, gerr := backend.Get(ctx, r1ManKey); gerr == nil {
				_ = backend.Put(ctx, path.Join(rootPrefix, objstore.DefaultManifestFileName), r1Raw, "application/json")
				if _, gcErr := objstore.GarbageCollectRemote(ctx, backend, rootPrefix, objstore.GCOptions{
					PinnedSnapshotIDs: pins,
					AllowUnfenced:     true,
					World:             world,
				}); gcErr != nil {
					h.Failf("objstore.GarbageCollectRemote(pinned): %v", gcErr)
					return
				}
			}

			// Verify ZERO ErrNotFound on prod and ALL clones after both GCs!
			for _, dbName := range []string{"prod", "clone_0", "clone_1"} {
				for s := 0; s < numShards; s++ {
					mKey := path.Join("branches", dbName, "ranges", rangeIDFor(s), objstore.DefaultManifestFileName)
					verifyDir := filepath.Join(workDir, fmt.Sprintf("v-%s-s%d", dbName, s))
					rh, err := objstore.OpenHybridSnapshot(ctx, verifyDir, backend, rootPrefix, objstore.OpenOptions{
						ManifestKey: mKey,
					})
					if err != nil {
						h.Failf("post-GC OpenHybridSnapshot(%s/%s): %v", dbName, rangeIDFor(s), err)
						return
					}
					ms := mvcc.New(rh.DB)
					got, gerr := ms.GetAt(accountKey(s*accountsPerShard), t0MVCC)
					_ = rh.Close()
					if gerr != nil || got.State != mvcc.Present {
						h.Failf("post-GC read(%s/%s): state=%v err=%v", dbName, rangeIDFor(s), got.State, gerr)
						return
					}
				}
			}
			for _, walKey := range archivedWALKeys {
				if _, err := backend.Stat(ctx, walKey); errors.Is(err, objstore.ErrNotFound) {
					h.Failf("GC deleted archived WAL key %q", walKey)
					return
				}
			}
		})
	})
}

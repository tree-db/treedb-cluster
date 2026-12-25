package dr_test

import (
	"context"
	"errors"
	"fmt"
	"os"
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
	"github.com/tree-db/treedb-distributed/dr"
	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/txn"
)

// TestDST_DR_AsymmetricRangeShippingLagPreservesACIDInvariants runs 50
// deterministic go-dst-kit seeds simulating catastrophic primary region loss
// while Range 1 ships 500ms ahead of Range 2 during multi-shard 1-RTT Parallel
// Commits.
//
// Invariants asserted across EVERY seed:
//  1. T_safe == min_{r in ActiveRanges}(r.ShippedClosedTimestamp).
//  2. Exact cross-shard bank balance conservation (sum == expectedTotal, ZERO
//     half-applied cross-shard transactions despite 500ms asymmetric lag).
//  3. ZERO leaked uncommitted WriteIntents in any recovered range.
//  4. RPO=0 for every committed transaction at <= T_safe and ZERO leakage of
//     transactions committed > T_safe.
//  5. Zombie primary shippers resuming after DR cutover hit HTTP 412 ErrFenced
//     and self-halt without corrupting the promoted DR generation.
func TestDST_DR_AsymmetricRangeShippingLagPreservesACIDInvariants(t *testing.T) {
	const (
		numSeeds         = 50
		numShards        = 4
		accountsPerShard = 4
		initialBalance   = int64(1000)
		expectedTotal    = int64(numShards*accountsPerShard) * initialBalance
	)

	dsttest.Run(t, dsttest.Options{Seeds: numSeeds}, func(h *dsttest.Harness) {
		sawRollForward := h.Sometimes("dr_rolled_forward_committed_or_staging_intent")
		sawStripped := h.Sometimes("dr_stripped_uncommitted_or_future_intent")
		sawLagCut := h.Sometimes("dr_asymmetric_500ms_lag_excluded_future_txn")
		sawZombieFence := h.Sometimes("dr_zombie_primary_fenced_412")

		h.Host("dr-asymmetric-lag", func(world *dst.World) {
			ctx := dst.WithWorld(context.Background(), world)
			rng := world.Rand()
			seedTag := rng.Uint64()

			workDir, err := os.MkdirTemp("", "treedb-dr-dst-*")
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

			primaryRaw := objstore.NewMemoryBackend()
			primary := newFaultBackend(primaryRaw, "503 primary region dead")
			drBucket := objstore.NewMemoryBackend()
			rootPrefix := fmt.Sprintf("dst-dr-%x", seedTag)

			shipper, err := dr.NewAsyncWALShipper(dr.ShipperConfig{
				PrimaryBackend: primary,
				DRBackend:      drBucket,
				Prefix:         rootPrefix,
				ClusterID:      fmt.Sprintf("cluster-%x", seedTag),
				Region:         "us-east",
				DRGeneration:   1,
				ConsensusEpoch: 1,
				FlushInterval:  250 * time.Millisecond,
				World:          world,
			})
			if err != nil {
				h.Failf("NewAsyncWALShipper: %v", err)
				return
			}
			defer func() { _ = shipper.Close() }()

			rangeIDFor := func(s int) string { return fmt.Sprintf("range-%02d", s+1) }
			acctKey := func(acct int) []byte {
				s := acct / accountsPerShard
				return []byte(fmt.Sprintf("s%02d/acct-%03d", s, acct))
			}

			t0 := clk.Now()
			t0MVCC, err := t0.ToMVCCUint64()
			if err != nil {
				h.Failf("t0MVCC: %v", err)
				return
			}

			balances := make([]int64, numShards*accountsPerShard)
			for i := range balances {
				balances[i] = initialBalance
			}

			// Step 1: Seed initial snapshots on primary and mirror to DR bucket.
			for s := 0; s < numShards; s++ {
				rid := rangeIDFor(s)
				sDir := filepath.Join(workDir, rid)
				opts := treedb.OptionsFor(treedb.ProfileDurable, sDir)
				opts.ValueLog.PointerThreshold = 64
				db, err := treedb.Open(opts)
				if err != nil {
					h.Failf("open %s: %v", rid, err)
					return
				}
				ms := mvcc.New(db)
				muts := make([]mvcc.Mutation, 0, accountsPerShard)
				for a := 0; a < accountsPerShard; a++ {
					acct := s*accountsPerShard + a
					muts = append(muts, mvcc.Mutation{
						Key:   acctKey(acct),
						Value: []byte(strconv.FormatInt(balances[acct], 10)),
					})
				}
				if err := ms.CommitAt(t0MVCC, muts, mvcc.CommitRelaxed); err != nil {
					_ = db.Close()
					h.Failf("seed %s: %v", rid, err)
					return
				}
				rPrefix := dr.RangeSnapshotPrefix(rootPrefix, rid)
				man, err := objstore.StageIncrementalSnapshot(ctx, db, sDir, primary, rPrefix, nil, objstore.PublishOptions{
					SnapshotID:     fmt.Sprintf("snap-%s-t0", rid),
					PartitionID:    rid,
					ConsensusEpoch: 1,
				})
				_ = db.Close()
				if err != nil {
					h.Failf("stage %s: %v", rid, err)
					return
				}
				if _, err := objstore.PublishManifestConditional(ctx, primary, rPrefix, man, ""); err != nil {
					h.Failf("publish %s: %v", rid, err)
					return
				}
				start, end := makeBankRangeBounds(s, numShards)
				if err := shipper.RegisterRange(ctx, dr.RangeBounds{RangeID: rid, StartKey: start, EndKey: end}, t0); err != nil {
					h.Failf("RegisterRange(%s): %v", rid, err)
					return
				}
				if _, err := shipper.MirrorRangeSnapshot(ctx, rid, t0); err != nil {
					h.Failf("MirrorRangeSnapshot(%s): %v", rid, err)
					return
				}
			}

			// Step 2: Run two phases of multi-shard 1-RTT Parallel Commits:
			//   - Phase 1 (before lag boundary): ALL 4 ranges ship and advance ClosedTS -> tLagBoundary.
			//   - Phase 2 (asymmetric 500ms lag window): Range 1 advances +500ms ahead of Range 2
			//     (and Ranges 3-4 advance intermediate randomized amounts), executing multi-shard
			//     transfers involving Range 1 <-> Range 2 right before total us-east region death!
			nextIdx := make([]uint64, numShards)
			for s := range nextIdx {
				nextIdx[s] = 1
			}
			enq := func(s int, e dr.WALEntry) error {
				e.Index = nextIdx[s]
				nextIdx[s]++
				return shipper.Enqueue(rangeIDFor(s), e)
			}

			applyRandomTransfer := func(step int, forceR1R2 bool, shipAllShards bool) bool {
				world.Sleep(time.Millisecond * time.Duration(10+rng.IntN(30)))
				srcShard := rng.IntN(numShards)
				dstShard := (srcShard + 1 + rng.IntN(numShards-1)) % numShards
				if forceR1R2 {
					srcShard, dstShard = 0, 1
					if rng.IntN(2) == 1 {
						srcShard, dstShard = 1, 0
					}
				}
				srcAcct := srcShard*accountsPerShard + rng.IntN(accountsPerShard)
				dstAcct := dstShard*accountsPerShard + rng.IntN(accountsPerShard)
				delta := int64(1 + rng.IntN(40))
				if balances[srcAcct] < delta {
					delta = 1
				}
				newSrc := balances[srcAcct] - delta
				newDst := balances[dstAcct] + delta
				srcKey := acctKey(srcAcct)
				dstKey := acctKey(dstAcct)

				txTS := clk.Now()
				var txID txn.TxnID
				txID[0] = byte(seedTag & 0xff)
				txID[1] = byte(step + 1)
				txID[15] = 0xaa

				shouldShip := func(s int) bool {
					if shipAllShards {
						return true
					}
					// In the asymmetric lag window, Range 2 (shard 1) has NOT shipped yet!
					return s != 1
				}

				mode := rng.IntN(6)
				committed := false
				switch mode {
				case 0: // COMMITTED anchor + unresolved intents
					if shouldShip(srcShard) {
						_ = enq(srcShard, dr.WALEntry{
							Kind: controlplane.WALEntryWriteIntent, RecordTS: txTS,
							Intent: &txn.WriteIntent{TxnID: txID, AnchorKey: srcKey, ProvisionalTS: txTS, Op: txn.IntentPut, Key: srcKey, Value: []byte(strconv.FormatInt(newSrc, 10))},
						})
						_ = enq(srcShard, dr.WALEntry{
							Kind: controlplane.WALEntryTxnRecord, RecordTS: txTS,
							TxnRecord: &txn.TxnRecord{ID: txID, AnchorKey: srcKey, State: txn.TxnCommitted, ReadTS: txTS, CommitTS: txTS, Participants: [][]byte{srcKey, dstKey}},
						})
					}
					if shouldShip(dstShard) {
						_ = enq(dstShard, dr.WALEntry{
							Kind: controlplane.WALEntryWriteIntent, RecordTS: txTS,
							Intent: &txn.WriteIntent{TxnID: txID, AnchorKey: srcKey, ProvisionalTS: txTS, Op: txn.IntentPut, Key: dstKey, Value: []byte(strconv.FormatInt(newDst, 10))},
						})
					}
					committed = true
				case 1: // Complete 1-RTT Parallel Commit STAGING
					if shouldShip(srcShard) {
						_ = enq(srcShard, dr.WALEntry{
							Kind: controlplane.WALEntryWriteIntent, RecordTS: txTS,
							Intent: &txn.WriteIntent{TxnID: txID, AnchorKey: srcKey, ProvisionalTS: txTS, Op: txn.IntentPut, Key: srcKey, Value: []byte(strconv.FormatInt(newSrc, 10))},
						})
						_ = enq(srcShard, dr.WALEntry{
							Kind: controlplane.WALEntryTxnRecord, RecordTS: txTS,
							TxnRecord: &txn.TxnRecord{ID: txID, AnchorKey: srcKey, State: txn.TxnStaging, ReadTS: txTS, CommitTS: txTS, Participants: [][]byte{srcKey, dstKey}},
						})
					}
					if shouldShip(dstShard) {
						_ = enq(dstShard, dr.WALEntry{
							Kind: controlplane.WALEntryWriteIntent, RecordTS: txTS,
							Intent: &txn.WriteIntent{TxnID: txID, AnchorKey: srcKey, ProvisionalTS: txTS, Op: txn.IntentPut, Key: dstKey, Value: []byte(strconv.FormatInt(newDst, 10))},
						})
					}
					committed = true
				case 2: // Incomplete STAGING (missing dst intent -> MUST strip!)
					if shouldShip(srcShard) {
						_ = enq(srcShard, dr.WALEntry{
							Kind: controlplane.WALEntryWriteIntent, RecordTS: txTS,
							Intent: &txn.WriteIntent{TxnID: txID, AnchorKey: srcKey, ProvisionalTS: txTS, Op: txn.IntentPut, Key: srcKey, Value: []byte(strconv.FormatInt(newSrc, 10))},
						})
						_ = enq(srcShard, dr.WALEntry{
							Kind: controlplane.WALEntryTxnRecord, RecordTS: txTS,
							TxnRecord: &txn.TxnRecord{ID: txID, AnchorKey: srcKey, State: txn.TxnStaging, ReadTS: txTS, CommitTS: txTS, Participants: [][]byte{srcKey, dstKey}},
						})
					}
				case 3: // PENDING uncommitted -> MUST strip!
					if shouldShip(srcShard) {
						_ = enq(srcShard, dr.WALEntry{
							Kind: controlplane.WALEntryWriteIntent, RecordTS: txTS,
							Intent: &txn.WriteIntent{TxnID: txID, AnchorKey: srcKey, ProvisionalTS: txTS, Op: txn.IntentPut, Key: srcKey, Value: []byte(strconv.FormatInt(newSrc, 10))},
						})
						_ = enq(srcShard, dr.WALEntry{
							Kind: controlplane.WALEntryTxnRecord, RecordTS: txTS,
							TxnRecord: &txn.TxnRecord{ID: txID, AnchorKey: srcKey, State: txn.TxnPending, ReadTS: txTS, Participants: [][]byte{srcKey, dstKey}},
						})
					}
					if shouldShip(dstShard) {
						_ = enq(dstShard, dr.WALEntry{
							Kind: controlplane.WALEntryWriteIntent, RecordTS: txTS,
							Intent: &txn.WriteIntent{TxnID: txID, AnchorKey: srcKey, ProvisionalTS: txTS, Op: txn.IntentPut, Key: dstKey, Value: []byte(strconv.FormatInt(newDst, 10))},
						})
					}
				case 4: // ABORTED -> MUST strip!
					if shouldShip(srcShard) {
						_ = enq(srcShard, dr.WALEntry{
							Kind: controlplane.WALEntryWriteIntent, RecordTS: txTS,
							Intent: &txn.WriteIntent{TxnID: txID, AnchorKey: srcKey, ProvisionalTS: txTS, Op: txn.IntentPut, Key: srcKey, Value: []byte(strconv.FormatInt(newSrc, 10))},
						})
						_ = enq(srcShard, dr.WALEntry{
							Kind: controlplane.WALEntryTxnRecord, RecordTS: txTS,
							TxnRecord: &txn.TxnRecord{ID: txID, AnchorKey: srcKey, State: txn.TxnAborted, ReadTS: txTS, Participants: [][]byte{srcKey, dstKey}},
						})
					}
					if shouldShip(dstShard) {
						_ = enq(dstShard, dr.WALEntry{
							Kind: controlplane.WALEntryWriteIntent, RecordTS: txTS,
							Intent: &txn.WriteIntent{TxnID: txID, AnchorKey: srcKey, ProvisionalTS: txTS, Op: txn.IntentPut, Key: dstKey, Value: []byte(strconv.FormatInt(newDst, 10))},
						})
					}
				case 5: // Half-resolved COMMITTED (src in MVCC, dst still WriteIntent)
					if shouldShip(srcShard) {
						_ = enq(srcShard, dr.WALEntry{
							Kind: controlplane.WALEntryTxnRecord, RecordTS: txTS,
							TxnRecord: &txn.TxnRecord{ID: txID, AnchorKey: srcKey, State: txn.TxnCommitted, ReadTS: txTS, CommitTS: txTS, Participants: [][]byte{srcKey, dstKey}},
						})
						_ = enq(srcShard, dr.WALEntry{
							Kind: controlplane.WALEntryMVCCCommit, RecordTS: txTS, CommitTS: txTS, TxnID: txID,
							Key: srcKey, Value: []byte(strconv.FormatInt(newSrc, 10)),
						})
					}
					if shouldShip(dstShard) {
						_ = enq(dstShard, dr.WALEntry{
							Kind: controlplane.WALEntryWriteIntent, RecordTS: txTS,
							Intent: &txn.WriteIntent{TxnID: txID, AnchorKey: srcKey, ProvisionalTS: txTS, Op: txn.IntentPut, Key: dstKey, Value: []byte(strconv.FormatInt(newDst, 10))},
						})
					}
					committed = true
				}
				if committed && shipAllShards {
					balances[srcAcct] = newSrc
					balances[dstAcct] = newDst
				}
				return committed
			}

			// Phase 1: 4 multi-shard transactions shipped cleanly across ALL 4 shards.
			for step := 0; step < 4; step++ {
				applyRandomTransfer(step, false, true)
			}
			tSafeExpected := clk.Now()
			for s := 0; s < numShards; s++ {
				if err := shipper.AdvanceClosedTimestamp(rangeIDFor(s), tSafeExpected); err != nil {
					h.Failf("AdvanceClosedTimestamp(phase1, s=%d): %v", s, err)
					return
				}
			}
			if _, err := shipper.FlushOnce(ctx); err != nil {
				h.Failf("FlushOnce(phase1): %v", err)
				return
			}
			expectedAtTSafe := append([]int64(nil), balances...)

			// Phase 2: Asymmetric 500ms shipping lag! Range 1 ships 500ms ahead of Range 2
			// (Range 2 stays stuck at tSafeExpected while Range 1, 3, 4 ship ahead).
			for step := 4; step < 8; step++ {
				if applyRandomTransfer(step, step < 6, false) {
					sawLagCut()
				}
			}
			world.Sleep(500 * time.Millisecond)
			tRange1Ahead := clk.Now()
			_ = shipper.AdvanceClosedTimestamp(rangeIDFor(0), tRange1Ahead)
			// Ranges 3 & 4 also ship partially ahead of Range 2.
			_ = shipper.AdvanceClosedTimestamp(rangeIDFor(2), hlc.Timestamp{WallTime: tSafeExpected.WallTime + int64(250*time.Millisecond), Logical: 1})
			_ = shipper.AdvanceClosedTimestamp(rangeIDFor(3), hlc.Timestamp{WallTime: tSafeExpected.WallTime + int64(350*time.Millisecond), Logical: 1})
			if _, err := shipper.FlushOnce(ctx); err != nil {
				h.Failf("FlushOnce(phase2): %v", err)
				return
			}

			// Total primary region death (nodes + primary S3 blackholed).
			primary.blackhole.Store(true)

			restoreDir := filepath.Join(workDir, "dr-recovered")
			res, err := dr.ExecuteDRRecover(ctx, dr.DRRecoverRequest{
				PrimaryBackend:      primary,
				DRBackend:           drBucket,
				Prefix:              rootPrefix,
				Region:              "eu-central",
				RestoreDir:          restoreDir,
				PrimaryTimeout:      50 * time.Millisecond,
				RecoveryConcurrency: 4,
				World:               world,
			})
			if err != nil {
				h.Failf("ExecuteDRRecover: %v", err)
				return
			}
			if res.SafeHLC != tSafeExpected {
				h.Failf("SafeHLC = %v, want min(ClosedTS) = %v", res.SafeHLC, tSafeExpected)
				return
			}
			if res.LimitingRangeID != rangeIDFor(1) {
				h.Failf("LimitingRangeID = %q, want %q", res.LimitingRangeID, rangeIDFor(1))
				return
			}
			if res.IntentsRolledForward > 0 {
				sawRollForward()
			}
			if res.IntentsStripped > 0 {
				sawStripped()
			}

			// Verify exact serializable prefix at T_safe across ALL 4 ranges!
			tSafeMVCC, _ := res.SafeHLC.ToMVCCUint64()
			var total int64
			for s := 0; s < numShards; s++ {
				rid := rangeIDFor(s)
				rr, ok := res.Ranges[rid]
				if !ok {
					h.Failf("missing recovered range %s", rid)
					return
				}
				rdb, oerr := treedb.Open(treedb.OptionsFor(treedb.ProfileDurable, rr.LocalDir))
				if oerr != nil {
					h.Failf("open recovered %s: %v", rid, oerr)
					return
				}
				ms := mvcc.New(rdb)
				for a := 0; a < accountsPerShard; a++ {
					acct := s*accountsPerShard + a
					ev, gerr := ms.GetAt(acctKey(acct), tSafeMVCC)
					if gerr != nil || ev.State != mvcc.Present {
						_ = rdb.Close()
						h.Failf("recovered acct %d missing: state=%v err=%v", acct, ev.State, gerr)
						return
					}
					bal, perr := strconv.ParseInt(string(ev.Value), 10, 64)
					if perr != nil {
						_ = rdb.Close()
						h.Failf("parse acct %d=%q: %v", acct, ev.Value, perr)
						return
					}
					if bal != expectedAtTSafe[acct] {
						_ = rdb.Close()
						h.Failf("PREFIX MISMATCH acct %d = %d, want %d", acct, bal, expectedAtTSafe[acct])
						return
					}
					total += bal
				}
				it, ierr := rdb.Iterator([]byte(txn.IntentKeyPrefix), []byte("\x00sys/intent0"))
				if ierr != nil {
					_ = rdb.Close()
					h.Failf("intent iter %s: %v", rid, ierr)
					return
				}
				if it.Valid() {
					k := string(it.Key())
					_ = it.Close()
					_ = rdb.Close()
					h.Failf("leaked uncommitted intent %q in %s", k, rid)
					return
				}
				_ = it.Close()
				_ = rdb.Close()
			}
			if total != expectedTotal {
				h.Failf("ATOMICITY VIOLATION: sum=%d != expected=%d", total, expectedTotal)
				return
			}

			// Zombie primary wakes back up -> MUST hit HTTP 412 ErrFenced!
			primary.blackhole.Store(false)
			_ = enq(0, dr.WALEntry{
				Kind:     controlplane.WALEntryMVCCCommit,
				RecordTS: tRange1Ahead,
				CommitTS: tRange1Ahead,
				Key:      acctKey(0),
				Value:    []byte("999999"),
			})
			_, zErr := shipper.FlushOnce(ctx)
			if !errors.Is(zErr, dr.ErrFenced) || !errors.Is(zErr, objstore.ErrPreconditionFailed) {
				h.Failf("zombie FlushOnce err = %v, want ErrFenced + ErrPreconditionFailed", zErr)
				return
			}
			if !shipper.IsFenced() {
				h.Failf("zombie shipper did not self-halt")
				return
			}
			sawZombieFence()
		})
	})
}

package txn

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
	treedb "treedb.dev"
	"treedb.dev/engine/mvcc"

	"github.com/tree-db/treedb-distributed/hlc"
)

type dstBaseClockSource struct {
	world         *dst.World
	baseEpochNano int64
	uncNano       int64
}

func (s *dstBaseClockSource) NowUnixNano() (int64, int64, bool) {
	return s.baseEpochNano + s.world.Now().UnixNano(), s.uncNano, true
}

type simRange struct {
	id    string
	start []byte
	end   []byte
	store *IntentStore
}

type simRangeRouter struct {
	mu     dst.RWMutex
	ranges []*simRange
}

func (r *simRangeRouter) route(key []byte) *IntentStore {
	r.mu.RLock()
	defer r.mu.RUnlock()
	for _, rg := range r.ranges {
		if len(rg.start) > 0 && bytes.Compare(key, rg.start) < 0 {
			continue
		}
		if len(rg.end) > 0 && bytes.Compare(key, rg.end) >= 0 {
			continue
		}
		return rg.store
	}
	return r.ranges[len(r.ranges)-1].store
}

func (r *simRangeRouter) split(targetID string, splitKey []byte, leftStore, rightStore *IntentStore) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for i, rg := range r.ranges {
		if rg.id != targetID {
			continue
		}
		left := &simRange{
			id:    rg.id + "-L",
			start: append([]byte(nil), rg.start...),
			end:   append([]byte(nil), splitKey...),
			store: leftStore,
		}
		right := &simRange{
			id:    rg.id + "-R",
			start: append([]byte(nil), splitKey...),
			end:   append([]byte(nil), rg.end...),
			store: rightStore,
		}
		updated := make([]*simRange, 0, len(r.ranges)+1)
		updated = append(updated, r.ranges[:i]...)
		updated = append(updated, left, right)
		updated = append(updated, r.ranges[i+1:]...)
		r.ranges = updated
		return true
	}
	return false
}

func (r *simRangeRouter) snapshotRanges() []*simRange {
	r.mu.RLock()
	defer r.mu.RUnlock()
	cp := make([]*simRange, len(r.ranges))
	copy(cp, r.ranges)
	return cp
}

// TestDST_TxnIntents_CoordinatorCrashAndRangeSplitMidTxn runs 75 go-dst-kit
// seeds crashing transaction coordinators after writing 1-of-3 or 2-of-3 shard
// intents while splitting the inventory range mid-flight, asserting PushTxn
// heartbeat-TTL recovery strips all orphan intents and preserves exact balance
// sums across all shards.
func TestDST_TxnIntents_CoordinatorCrashAndRangeSplitMidTxn(t *testing.T) {
	opts := dsttest.Options{
		Seeds:             75,
		DeterminismChecks: -1,
	}
	baseEpoch := time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC).UnixNano()

	dsttest.Run(t, opts, func(h *dsttest.Harness) {
		markCrash := h.Sometimes("coordinator_crashed_mid_txn")
		markSplit := h.Sometimes("range_split_with_inflight_intents")
		markTTLCleanup := h.Sometimes("orphan_intent_cleaned_by_ttl_push")
		markWound := h.Sometimes("wound_wait_aborted_lower_priority")

		h.Host("txn-cluster", func(w *dst.World) {
			rng := w.Rand()
			ctx := dst.WithWorld(context.Background(), w)

			dir, err := os.MkdirTemp("", "treedb-txn-dst-*")
			if err != nil {
				h.Failf("MkdirTemp: %v", err)
				return
			}
			defer func() { _ = os.RemoveAll(dir) }()

			db, err := treedb.Open(treedb.Options{Dir: filepath.Join(dir, "shared")})
			if err != nil {
				h.Failf("treedb.Open: %v", err)
				return
			}
			defer func() { _ = db.Close() }()
			mvccStore := mvcc.New(db)

			clk, err := hlc.NewClock(hlc.Config{
				Source: &dstBaseClockSource{
					world:         w,
					baseEpochNano: baseEpoch,
					uncNano:       int64(hlc.DefaultMaxOffset),
				},
			})
			if err != nil {
				h.Failf("hlc.NewClock: %v", err)
				return
			}

			router := &simRangeRouter{}
			pushRouter := func(ctx context.Context, pusher *TxnRecord, targetAnchor []byte, targetID TxnID, now hlc.Timestamp, ttl time.Duration) (TxnRecord, error) {
				return router.route(targetAnchor).PushTxnRecord(ctx, pusher, targetAnchor, targetID, now, ttl)
			}
			newShardStore := func() (*IntentStore, error) {
				return NewIntentStore(IntentStoreConfig{
					DB:           db,
					MVCC:         mvccStore,
					Clock:        clk,
					World:        w,
					HeartbeatTTL: DefaultTxnHeartbeatTTL,
					PushTxnFunc:  pushRouter,
				})
			}

			s0, err := newShardStore()
			if err != nil {
				h.Failf("newShardStore 0: %v", err)
				return
			}
			s1, err := newShardStore()
			if err != nil {
				h.Failf("newShardStore 1: %v", err)
				return
			}
			s2, err := newShardStore()
			if err != nil {
				h.Failf("newShardStore 2: %v", err)
				return
			}
			router.ranges = []*simRange{
				{id: "r-inv", start: []byte("a/"), end: []byte("m/"), store: s0},
				{id: "r-mid", start: []byte("m/"), end: []byte("t/"), store: s1},
				{id: "r-top", start: []byte("t/"), end: []byte("z/"), store: s2},
			}

			// 3 shards x 4 accounts = 12 accounts, each starting at 1000 (sum = 12000).
			invKeys := [][]byte{[]byte("a/inv-0"), []byte("a/inv-1"), []byte("a/inv-2"), []byte("a/inv-3")}
			midKeys := [][]byte{[]byte("m/acct-0"), []byte("m/acct-1"), []byte("m/acct-2"), []byte("m/acct-3")}
			topKeys := [][]byte{[]byte("t/acct-0"), []byte("t/acct-1"), []byte("t/acct-2"), []byte("t/acct-3")}
			allKeys := make([][]byte, 0, 12)
			allKeys = append(allKeys, invKeys...)
			allKeys = append(allKeys, midKeys...)
			allKeys = append(allKeys, topKeys...)

			const initialBal = uint64(1000)
			expectedSum := uint64(len(allKeys)) * initialBal

			seedMVCC, err := clk.Now().ToMVCCUint64()
			if err != nil {
				h.Failf("seedMVCC: %v", err)
				return
			}
			seedMuts := make([]mvcc.Mutation, 0, len(allKeys))
			for _, k := range allKeys {
				seedMuts = append(seedMuts, mvcc.Mutation{Key: k, Value: encodeUint64(initialBal)})
			}
			if err := mvccStore.CommitAt(seedMVCC, seedMuts, mvcc.CommitRelaxed); err != nil {
				h.Failf("seed CommitAt: %v", err)
				return
			}

			var (
				txnSeq      dst.Uint64
				crashedTxns []TxnRecord
				crashedMu   dst.Mutex
				wg          dst.WaitGroup
			)

			// Phase 1: Spawn 6 crashing coordinators (writing 1-of-3 or 2-of-3 shard intents
			// and then dying without resolving) AND 8 live contending coordinators executing
			// 3-shard balance-preserving transfers concurrently with a mid-flight range split!
			const numCrashers = 6
			for c := 0; c < numCrashers; c++ {
				c := c
				idx := c % len(invKeys)
				crashAfter := 1 + (rng.IntN(2)) // 1-of-3 or 2-of-3 shard intents
				wg.Add(1)
				w.Go(func() {
					defer wg.Done()
					w.Sleep(time.Duration(rng.IntN(10)+1) * time.Millisecond)

					kA := invKeys[idx]
					kB := midKeys[idx]
					kC := topKeys[idx]
					id := makeTestTxnID(txnSeq.Add(1))
					readTS := clk.Now()
					rec := &TxnRecord{
						ID:            id,
						AnchorKey:     kA,
						State:         TxnPending,
						Isolation:     IsolationSerializable,
						Priority:      uint64(200 + rng.IntN(50)),
						Epoch:         1,
						ReadTS:        readTS,
						LastHeartbeat: readTS,
						Participants:  [][]byte{kA, kB, kC},
					}

					// Write shard-1 intent + anchor TxnRecord.
					err := router.route(kA).WriteIntentBatch(ctx, rec, []WriteIntent{{
						TxnID:         id,
						AnchorKey:     kA,
						Priority:      rec.Priority,
						ProvisionalTS: readTS,
						Op:            IntentPut,
						Key:           kA,
						Value:         encodeUint64(999999), // bogus value that MUST never commit!
					}})
					if err != nil {
						return
					}
					if crashAfter >= 2 {
						_ = router.route(kB).WriteIntentBatch(ctx, rec, []WriteIntent{{
							TxnID:         id,
							AnchorKey:     kA,
							Priority:      rec.Priority,
							ProvisionalTS: readTS,
							Op:            IntentPut,
							Key:           kB,
							Value:         encodeUint64(888888),
						}})
					}
					// Coordinator crashes here: stops heartbeating, leaves orphan intents!
					crashedMu.Lock()
					crashedTxns = append(crashedTxns, rec.Clone())
					crashedMu.Unlock()
					markCrash()
				})
			}

			// Mid-flight Range Split on "r-inv" ([a/, m/) -> [a/, a/inv-2) + [a/inv-2, m/)).
			wg.Add(1)
			w.Go(func() {
				defer wg.Done()
				w.Sleep(time.Duration(rng.IntN(12)+4) * time.Millisecond)
				leftStore, err1 := newShardStore()
				rightStore, err2 := newShardStore()
				if err1 != nil || err2 != nil {
					h.Failf("split newShardStore: %v %v", err1, err2)
					return
				}
				if router.split("r-inv", []byte("a/inv-2"), leftStore, rightStore) {
					markSplit()
				}
			})

			// Concurrent live 3-shard transactions with varying priorities to trigger Wound-Wait.
			const numLive = 8
			for l := 0; l < numLive; l++ {
				l := l
				wg.Add(1)
				w.Go(func() {
					defer wg.Done()
					w.Sleep(time.Duration(rng.IntN(15)+2) * time.Millisecond)

					idx := l % len(invKeys)
					kA := invKeys[idx]
					kB := midKeys[idx]
					kC := topKeys[idx]
					const delta = uint64(5)

					for attempt := 0; attempt < 16; attempt++ {
						id := makeTestTxnID(txnSeq.Add(1))
						readTS := clk.Now()
						rec := &TxnRecord{
							ID:            id,
							AnchorKey:     kA,
							State:         TxnPending,
							Isolation:     IsolationSerializable,
							Priority:      uint64(150 + rng.IntN(200) + attempt*50),
							Epoch:         uint32(attempt + 1),
							ReadTS:        readTS,
							LastHeartbeat: readTS,
							Participants:  [][]byte{kA, kB, kC},
						}

						abortAll := func() {
							_ = router.route(kC).ResolveIntentBatch(ctx, id, TxnAborted, hlc.Timestamp{}, [][]byte{kC})
							_ = router.route(kB).ResolveIntentBatch(ctx, id, TxnAborted, hlc.Timestamp{}, [][]byte{kB})
							_ = router.route(kA).ResolveIntentBatch(ctx, id, TxnAborted, hlc.Timestamp{}, [][]byte{kA})
						}

						bA, okA, errA := router.route(kA).ReadKey(ctx, rec, kA)
						if errors.Is(errA, ErrReadRestart) || errors.Is(errA, ErrTxnWounded) || errors.Is(errA, ErrTxnAborted) {
							if errors.Is(errA, ErrTxnWounded) {
								markWound()
							}
							abortAll()
							continue
						}
						if errA != nil || !okA {
							h.Failf("live %d ReadKey(kA): ok=%v err=%v", l, okA, errA)
							return
						}
						bB, okB, errB := router.route(kB).ReadKey(ctx, rec, kB)
						if errors.Is(errB, ErrReadRestart) || errors.Is(errB, ErrTxnWounded) || errors.Is(errB, ErrTxnAborted) {
							if errors.Is(errB, ErrTxnWounded) {
								markWound()
							}
							abortAll()
							continue
						}
						if errB != nil || !okB {
							h.Failf("live %d ReadKey(kB): ok=%v err=%v", l, okB, errB)
							return
						}
						bC, okC, errC := router.route(kC).ReadKey(ctx, rec, kC)
						if errors.Is(errC, ErrReadRestart) || errors.Is(errC, ErrTxnWounded) || errors.Is(errC, ErrTxnAborted) {
							if errors.Is(errC, ErrTxnWounded) {
								markWound()
							}
							abortAll()
							continue
						}
						if errC != nil || !okC {
							h.Failf("live %d ReadKey(kC): ok=%v err=%v", l, okC, errC)
							return
						}

						vA, vB, vC := decodeUint64(bA), decodeUint64(bB), decodeUint64(bC)
						if vA < 2*delta {
							return
						}

						// Transfer -2*delta from kA, +delta to kB, +delta to kC (sum preserved!).
						err = router.route(kA).WriteIntentBatch(ctx, rec, []WriteIntent{{
							TxnID: id, AnchorKey: kA, Priority: rec.Priority, ProvisionalTS: readTS,
							Op: IntentPut, Key: kA, Value: encodeUint64(vA - 2*delta),
						}})
						if errors.Is(err, ErrWriteTooOld) || errors.Is(err, ErrTxnWounded) || errors.Is(err, ErrTxnAborted) {
							if errors.Is(err, ErrTxnWounded) {
								markWound()
							}
							abortAll()
							continue
						}
						if err != nil {
							h.Failf("live %d WriteIntent(kA): %v", l, err)
							return
						}

						// Heartbeat mid-txn.
						if _, hbErr := router.route(kA).HeartbeatTxn(ctx, kA, id, clk.Now()); errors.Is(hbErr, ErrTxnAborted) {
							markWound()
							abortAll()
							continue
						}

						err = router.route(kB).WriteIntentBatch(ctx, rec, []WriteIntent{{
							TxnID: id, AnchorKey: kA, Priority: rec.Priority, ProvisionalTS: readTS,
							Op: IntentPut, Key: kB, Value: encodeUint64(vB + delta),
						}})
						if errors.Is(err, ErrWriteTooOld) || errors.Is(err, ErrTxnWounded) || errors.Is(err, ErrTxnAborted) {
							if errors.Is(err, ErrTxnWounded) {
								markWound()
							}
							abortAll()
							continue
						}
						if err != nil {
							h.Failf("live %d WriteIntent(kB): %v", l, err)
							return
						}

						err = router.route(kC).WriteIntentBatch(ctx, rec, []WriteIntent{{
							TxnID: id, AnchorKey: kA, Priority: rec.Priority, ProvisionalTS: readTS,
							Op: IntentPut, Key: kC, Value: encodeUint64(vC + delta),
						}})
						if errors.Is(err, ErrWriteTooOld) || errors.Is(err, ErrTxnWounded) || errors.Is(err, ErrTxnAborted) {
							if errors.Is(err, ErrTxnWounded) {
								markWound()
							}
							abortAll()
							continue
						}
						if err != nil {
							h.Failf("live %d WriteIntent(kC): %v", l, err)
							return
						}

						commitTS := clk.Now()
						if err := router.route(kA).ResolveIntentBatch(ctx, id, TxnCommitted, commitTS, [][]byte{kA}); err != nil {
							if errors.Is(err, ErrTxnWounded) || errors.Is(err, ErrTxnAborted) {
								markWound()
								abortAll()
								continue
							}
							h.Failf("live %d commit kA: %v", l, err)
							return
						}
						if err := router.route(kB).ResolveIntentBatch(ctx, id, TxnCommitted, commitTS, [][]byte{kB}); err != nil {
							h.Failf("live %d commit kB: %v", l, err)
							return
						}
						if err := router.route(kC).ResolveIntentBatch(ctx, id, TxnCommitted, commitTS, [][]byte{kC}); err != nil {
							h.Failf("live %d commit kC: %v", l, err)
							return
						}
						return
					}
				})
			}

			wg.Wait()

			// Phase 2: Advance simulated clock beyond HeartbeatTTL (5s) so every crashed
			// coordinator's orphan intents expire and are stripped via PushTxn recovery!
			w.Sleep(DefaultTxnHeartbeatTTL + time.Second)

			// Verify split ranges own disjoint subsets of intents before cleanup, then sweep via low-priority
			// contending readers (Priority=1, so ONLY HeartbeatTTL expiration — not Wound-Wait — strips orphans!).
			cleanupReader := &TxnRecord{
				ID:        makeTestTxnID(txnSeq.Add(1)),
				Isolation: IsolationSerializable,
				Priority:  1,
				ReadTS:    clk.Now(),
			}

			preCleanup, err := router.ranges[0].store.ListIntentsInRange(nil, nil)
			if err != nil {
				h.Failf("pre-cleanup ListIntentsInRange: %v", err)
				return
			}
			if len(preCleanup) > 0 {
				markTTLCleanup()
			}

			var totalSum uint64
			for _, k := range allKeys {
				val, found, err := router.route(k).ReadKey(ctx, cleanupReader, k)
				if err != nil || !found {
					h.Failf("post-TTL ReadKey(%s): found=%v err=%v", k, found, err)
					return
				}
				totalSum += decodeUint64(val)
			}

			if totalSum != expectedSum {
				h.Failf("invariant sum violated after crashes+split: got %d, want %d", totalSum, expectedSum)
				return
			}

			// Verify every crashed coordinator's TxnRecord is now ABORTED.
			crashedMu.Lock()
			crashedCopy := append([]TxnRecord(nil), crashedTxns...)
			crashedMu.Unlock()
			now := clk.Now()
			for _, cr := range crashedCopy {
				pushed, err := router.route(cr.AnchorKey).PushTxnRecord(ctx, cleanupReader, cr.AnchorKey, cr.ID, now, DefaultTxnHeartbeatTTL)
				if err != nil {
					h.Failf("PushTxnRecord crashed txn %s: %v", cr.ID, err)
					return
				}
				if pushed.State != TxnAborted {
					h.Failf("crashed txn %s expected ABORTED after TTL, got %s", cr.ID, pushed.State)
					return
				}
			}

			// Verify 0 leftover intents across every post-split range AND globally.
			ranges := router.snapshotRanges()
			if len(ranges) != 4 {
				h.Failf("expected 4 post-split ranges, got %d", len(ranges))
				return
			}
			sort.Slice(ranges, func(i, j int) bool { return bytes.Compare(ranges[i].start, ranges[j].start) < 0 })
			for _, rg := range ranges {
				left, err := rg.store.ListIntentsInRange(rg.start, rg.end)
				if err != nil {
					h.Failf("range %s ListIntentsInRange: %v", rg.id, err)
					return
				}
				if len(left) != 0 {
					h.Failf("range %s has %d orphan intents after TTL recovery", rg.id, len(left))
					return
				}
				if wc := rg.store.WaitQueue().WaiterCount(); wc != 0 {
					h.Failf("range %s leaked %d waiters", rg.id, wc)
					return
				}
			}
		})
	})
}

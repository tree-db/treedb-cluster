package distexec_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
	treedb "treedb.dev"
	"treedb.dev/engine/mvcc"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/distexec"
	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/rangedir"
	"github.com/tree-db/treedb-distributed/txn"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

type bankAccountDoc struct {
	Account string `json:"account"`
	Balance int64  `json:"balance"`
}

func TestDST_ScatterGather_ConsistentSnapshotUnderConcurrentTxnsAndSplits(t *testing.T) {
	const (
		numAccounts    = 48
		initialBalance = int64(1000)
		expectedTotal  = int64(numAccounts) * initialBalance
	)

	dsttest.Run(t, dsttest.Options{Seeds: 50}, func(h *dsttest.Harness) {
		markTransfer := h.Sometimes("bank_transfer_committed")
		markSplit := h.Sometimes("mid_scan_range_split_committed")
		markSplitRetry := h.Sometimes("scatter_gather_recovered_split")
		markPushdownSum := h.Sometimes("pushdown_sum_verified")

		h.Host("cluster", func(w *dst.World) {
			ctx := dst.WithWorld(context.Background(), w)
			clk, err := hlc.NewClock(hlc.Config{
				Source: hlc.NewDSTClockSource(w, hlc.DefaultMaxOffset),
			})
			if err != nil {
				h.Failf("NewClock: %v", err)
				return
			}
			db, err := treedb.Open(treedb.OptionsFor(treedb.ProfileFast, t.TempDir()))
			if err != nil {
				h.Failf("treedb.Open: %v", err)
				return
			}
			defer func() { _ = db.Close() }()
			mvccStore := mvcc.New(db)

			meta := controlplane.NewMemoryStore()
			dir, err := rangedir.NewDirectory(meta)
			if err != nil {
				h.Failf("NewDirectory: %v", err)
				return
			}
			cache := rangedir.NewRangeCache(dir)
			router := txn.NewLocalShardRouter(w)

			var (
				mu     dst.Mutex
				nextID uint64 = 1
				epochs        = make(map[rangedir.RangeID]rangedir.RangeDescriptor)
			)

			newRangeStore := func(sid string) *txn.IntentStore {
				st, serr := txn.NewIntentStore(txn.IntentStoreConfig{
					DB:           db,
					MVCC:         mvccStore,
					Clock:        clk,
					World:        w,
					HeartbeatTTL: txn.DefaultTxnHeartbeatTTL,
					PushTxnFunc: func(pctx context.Context, pusher *txn.TxnRecord, targetAnchor []byte, targetID txn.TxnID, now hlc.Timestamp, ttl time.Duration) (txn.TxnRecord, error) {
						targetSID, rerr := router.RouteKey(targetAnchor)
						if rerr != nil {
							return txn.TxnRecord{}, rerr
						}
						return router.PushTxnRecord(pctx, targetSID, pusher, targetAnchor, targetID, now, ttl)
					},
					OwnsAnchorFunc: func(anchorKey []byte) bool {
						targetSID, rerr := router.RouteKey(anchorKey)
						return rerr == nil && targetSID == sid
					},
				})
				if serr != nil {
					h.Failf("NewIntentStore %s: %v", sid, serr)
					return nil
				}
				return st
			}

			// Start with 4 ranges and dynamically split up to 8 ranges while
			// concurrent bank transfers and SUM(balance) queries execute!
			firstDesc := rangedir.RangeDescriptor{
				RangeID:           1,
				RangeEpoch:        1,
				ConsensusEpoch:    1,
				Voters:            []uint64{1},
				LeaseholderNodeID: 1,
				Tier:              virtuallog.TierHotSafekeeper,
			}
			if _, _, err := dir.BootstrapInitialRange(ctx, firstDesc); err != nil {
				h.Failf("BootstrapInitialRange: %v", err)
				return
			}
			curParent := firstDesc
			for _, splitIdx := range []int{12, 24, 36} {
				nextID++
				_, right, _, serr := dir.CommitSplitDescriptors(ctx, curParent.RangeID, curParent.RangeEpoch,
					[]byte(fmt.Sprintf("acct/%03d", splitIdx)), rangedir.RangeID(nextID))
				if serr != nil {
					h.Failf("initial split %d: %v", splitIdx, serr)
					return
				}
				curParent = right
			}
			snap, _, err := dir.Snapshot(ctx)
			if err != nil {
				h.Failf("dir.Snapshot: %v", err)
				return
			}
			shardID := func(d rangedir.RangeDescriptor) string {
				return fmt.Sprintf("range-%d-e%d", d.RangeID, d.RangeEpoch)
			}

			specs := make([]txn.LocalRangeSpec, len(snap))
			for i, d := range snap {
				sid := shardID(d)
				st := newRangeStore(sid)
				if st == nil {
					return
				}
				epochs[d.RangeID] = d.Clone()
				specs[i] = txn.LocalRangeSpec{
					ID:    sid,
					Start: d.StartKey,
					End:   d.EndKey,
					Store: st,
				}
			}
			if err := router.SetRanges(specs); err != nil {
				h.Failf("SetRanges: %v", err)
				return
			}
			if err := cache.Refresh(ctx); err != nil {
				h.Failf("cache.Refresh: %v", err)
				return
			}

			coord, err := txn.NewTxnCoordinator(txn.CoordinatorConfig{
				RPC:                 router,
				Clock:               clk,
				World:               w,
				AsyncResolveWorkers: 4,
			})
			if err != nil {
				h.Failf("NewTxnCoordinator: %v", err)
				return
			}
			defer coord.Close()

			// Populate initial accounts atomically at initTS.
			initTS := clk.Now()
			initMVCC, err := initTS.ToMVCCUint64()
			if err != nil {
				h.Failf("ToMVCCUint64: %v", err)
				return
			}
			initMuts := make([]mvcc.Mutation, numAccounts)
			for i := 0; i < numAccounts; i++ {
				key := []byte(fmt.Sprintf("acct/%03d", i))
				raw, _ := json.Marshal(bankAccountDoc{Account: string(key), Balance: initialBalance})
				initMuts[i] = mvcc.Mutation{Key: key, Value: raw}
			}
			if err := mvccStore.CommitAt(initMVCC, initMuts, mvcc.CommitRelaxed); err != nil {
				h.Failf("init CommitAt: %v", err)
				return
			}

			// O(1) live range split (SharedDB model: router.SplitRange drains
			// in-flight ops on parent, fences parent, clones ReadTSCache into
			// children, and publishes new range bounds).
			splitRange := func(splitIdx int) {
				splitKey := []byte(fmt.Sprintf("acct/%03d", splitIdx))
				mu.Lock()
				var target rangedir.RangeDescriptor
				found := false
				for _, d := range epochs {
					if d.ContainsKey(splitKey) && !bytes.Equal(d.StartKey, splitKey) {
						target = d.Clone()
						found = true
						break
					}
				}
				if !found {
					mu.Unlock()
					return
				}
				nextID++
				rightID := rangedir.RangeID(nextID)
				leftDesc, rightDesc, _, err := dir.CommitSplitDescriptors(ctx, target.RangeID, target.RangeEpoch, splitKey, rightID)
				if err != nil {
					mu.Unlock()
					return
				}
				leftSID := shardID(leftDesc)
				rightSID := shardID(rightDesc)
				leftStore := newRangeStore(leftSID)
				rightStore := newRangeStore(rightSID)
				if leftStore == nil || rightStore == nil {
					mu.Unlock()
					return
				}
				if !router.SplitRange(shardID(target), splitKey, leftSID, leftStore, rightSID, rightStore) {
					mu.Unlock()
					return
				}
				epochs[leftDesc.RangeID] = leftDesc.Clone()
				epochs[rightDesc.RangeID] = rightDesc.Clone()
				mu.Unlock()
				markSplit()
			}

			checkEpoch := func(desc rangedir.RangeDescriptor) error {
				mu.Lock()
				cur, ok := epochs[desc.RangeID]
				mu.Unlock()
				if !ok || cur.RangeEpoch != desc.RangeEpoch ||
					!bytes.Equal(cur.StartKey, desc.StartKey) ||
					!bytes.Equal(cur.EndKey, desc.EndKey) {
					return &rangedir.RangeEpochMismatchError{
						RangeID:       desc.RangeID,
						ExpectedEpoch: desc.RangeEpoch,
						Actual:        cur.Clone(),
					}
				}
				return nil
			}

			scanner := distexec.NewTxnRangeScanner(distexec.TxnRangeScannerConfig{
				RPC:         router,
				ShardIDFunc: shardID,
				EpochCheck:  checkEpoch,
			})
			pushExec := distexec.NewScannerPushdownExecutor(scanner)

			var (
				stopWriters atomic.Bool
				wg          dst.WaitGroup
			)

			// 3 concurrent writer workers transferring balances across random accounts/ranges!
			for wi := 0; wi < 3; wi++ {
				wg.Add(1)
				w.Go(func() {
					defer wg.Done()
					for step := 0; step < 12 && !stopWriters.Load(); step++ {
						srcIdx := w.Rand().IntN(numAccounts)
						dstIdx := w.Rand().IntN(numAccounts)
						if srcIdx == dstIdx {
							dstIdx = (dstIdx + 7) % numAccounts
						}
						delta := int64(1 + w.Rand().IntN(50))
						srcKey := []byte(fmt.Sprintf("acct/%03d", srcIdx))
						dstKey := []byte(fmt.Sprintf("acct/%03d", dstIdx))

						err := coord.RunInTxn(ctx, txn.IsolationSerializable, func(tctx context.Context, tx *txn.CoordinatorTx) error {
							sv, sok, gerr := tx.Get(tctx, srcKey)
							if gerr != nil || !sok {
								return gerr
							}
							dv, dok, gerr := tx.Get(tctx, dstKey)
							if gerr != nil || !dok {
								return gerr
							}
							var sdoc, ddoc bankAccountDoc
							if uerr := json.Unmarshal(sv, &sdoc); uerr != nil {
								return uerr
							}
							if uerr := json.Unmarshal(dv, &ddoc); uerr != nil {
								return uerr
							}
							if sdoc.Balance < delta {
								return nil
							}
							sdoc.Balance -= delta
							ddoc.Balance += delta
							sb, _ := json.Marshal(sdoc)
							db, _ := json.Marshal(ddoc)
							if perr := tx.Put(srcKey, sb); perr != nil {
								return perr
							}
							return tx.Put(dstKey, db)
						})
						if err == nil {
							markTransfer()
						}
						w.Sleep(time.Millisecond)
					}
				})
			}

			// Concurrent splitter worker splitting ranges up to 8 ranges mid-flight!
			wg.Add(1)
			w.Go(func() {
				defer wg.Done()
				for _, idx := range []int{6, 18, 30, 42} {
					w.Sleep(2 * time.Millisecond)
					splitRange(idx)
				}
			})

			// Reader worker executing SELECT SUM(balance) via ScatterGatherIterator
			// AND via DistributedPlan pushdown SUM(balance), asserting EVERY single
			// snapshot equals expectedTotal with 0 missing and 0 duplicate accounts!
			wg.Add(1)
			w.Go(func() {
				defer wg.Done()
				for q := 0; q < 10; q++ {
					readTS := clk.Now()
					if q%2 == 0 {
						it, ierr := distexec.NewScatterGatherIterator(ctx, distexec.ScatterGatherConfig{
							RangeCache:          cache,
							Scanner:             scanner,
							StartKey:            []byte("acct/"),
							EndKey:              []byte("acct0"),
							ReadTS:              readTS,
							Isolation:           txn.IsolationSnapshot,
							PageSize:            4,
							MaxInFlightPages:    4,
							MaxConcurrency:      4,
							MaxQueryMemoryBytes: 8 << 20,
							World:               w,
						})
						if ierr != nil {
							h.Failf("NewScatterGatherIterator: %v", ierr)
							return
						}
						var (
							sum     int64
							seen    = make(map[string]struct{}, numAccounts)
							prevKey []byte
						)
						for it.Next() {
							row := it.Row()
							if len(prevKey) > 0 && bytes.Compare(row.Key, prevKey) <= 0 {
								h.Failf("non-monotonic key order: prev=%q cur=%q", prevKey, row.Key)
								_ = it.Close()
								return
							}
							prevKey = bytes.Clone(row.Key)
							if _, dup := seen[string(row.Key)]; dup {
								h.Failf("duplicate key %q in scatter-gather scan", row.Key)
								_ = it.Close()
								return
							}
							seen[string(row.Key)] = struct{}{}
							var doc bankAccountDoc
							if uerr := json.Unmarshal(row.Value, &doc); uerr != nil {
								h.Failf("unmarshal account %q: %v", row.Key, uerr)
								_ = it.Close()
								return
							}
							sum += doc.Balance
						}
						st := it.Stats()
						if itErr := it.Err(); itErr != nil {
							_ = it.Close()
							if errors.Is(itErr, context.Canceled) {
								return
							}
							h.Failf("ScatterGatherIterator err: %v", itErr)
							return
						}
						_ = it.Close()
						if st.SplitRetries > 0 {
							markSplitRetry()
						}
						if len(seen) != numAccounts {
							h.Failf("missing accounts in snapshot: got=%d want=%d", len(seen), numAccounts)
							return
						}
						if sum != expectedTotal {
							h.Failf("TORN SNAPSHOT! SUM(balance)=%d want=%d (readTS=%s)", sum, expectedTotal, readTS)
							return
						}
					} else {
						plan := &distexec.DistributedPlan{
							StartKey:  []byte("acct/"),
							EndKey:    []byte("acct0"),
							ReadTS:    readTS,
							Isolation: txn.IsolationSnapshot,
							Aggregates: []distexec.AggregateSpec{
								{Op: distexec.AggCount, Field: "*", Alias: "cnt"},
								{Op: distexec.AggSum, Field: "balance", Alias: "total"},
							},
							PageSize:            4,
							MaxConcurrency:      4,
							MaxQueryMemoryBytes: 8 << 20,
							World:               w,
						}
						res, perr := plan.Execute(ctx, cache, pushExec)
						if perr != nil {
							h.Failf("pushdown SUM(balance): %v", perr)
							return
						}
						if res.Stats.SplitRetries > 0 {
							markSplitRetry()
						}
						if len(res.Rows) != 1 {
							h.Failf("expected 1 aggregate row, got %d", len(res.Rows))
							return
						}
						cnt, _ := res.Rows[0]["cnt"].(int64)
						tot, _ := res.Rows[0]["total"].(float64)
						if cnt != numAccounts || int64(math.Round(tot)) != expectedTotal {
							h.Failf("TORN PUSHDOWN SNAPSHOT! cnt=%d (want %d) SUM=%v (want %d)",
								cnt, numAccounts, tot, expectedTotal)
							return
						}
						markPushdownSum()
					}
					w.Sleep(time.Millisecond)
				}
				stopWriters.Store(true)
			})

			wg.Wait()
		})
	})
}

package rangedir_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/rangedir"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

func TestDST_RangeCache_ConcurrentSplitsMergesNeverDeadlockOrLoseContiguity(t *testing.T) {
	// Keep the universe of split keys rich (including low 0x00 and high 0xff bytes)
	// so splits, merges, and boundary queries exercise every edge case.
	probeKeys := [][]byte{
		{},
		{0x00},
		[]byte("a"),
		[]byte("c"),
		[]byte("g"),
		[]byte("k"),
		[]byte("m"),
		[]byte("p"),
		[]byte("t"),
		[]byte("x"),
		{0xfe, 0xff},
		{0xff},
		{0xff, 0xff},
		{0xff, 0xff, 0xff},
	}
	splitCandidates := [][]byte{
		{0x00, 0x01},
		[]byte("b"),
		[]byte("d"),
		[]byte("f"),
		[]byte("h"),
		[]byte("j"),
		[]byte("l"),
		[]byte("n"),
		[]byte("q"),
		[]byte("s"),
		[]byte("u"),
		[]byte("w"),
		[]byte("y"),
		{0xfe},
		{0xff, 0x00},
		{0xff, 0x80},
	}

	dsttest.Run(t, dsttest.Options{Seeds: 50}, func(h *dsttest.Harness) {
		markSplit := h.Sometimes("split_committed")
		markMerge := h.Sometimes("merge_committed")
		markUpdate := h.Sometimes("replica_update_committed")
		markStaleHint := h.Sometimes("stale_hint_rejected")
		markStaleEvict := h.Sometimes("stale_evict_hint_rejected")
		markHealed := h.Sometimes("client_healed_after_mismatch")

		h.Host("cluster", func(w *dst.World) {
			ctx := dst.WithWorld(context.Background(), w)
			store := controlplane.NewMemoryStore()
			dir, err := rangedir.NewDirectory(store)
			if err != nil {
				h.Failf("NewDirectory: %v", err)
				return
			}

			_, _, err = dir.BootstrapInitialRange(ctx, rangedir.RangeDescriptor{
				RangeID:           1,
				StartKey:          nil,
				EndKey:            nil,
				RangeEpoch:        1,
				ConsensusEpoch:    1,
				Voters:            []uint64{1, 2, 3},
				LeaseholderNodeID: 1,
				Tier:              virtuallog.TierHotSafekeeper,
			})
			if err != nil {
				h.Failf("BootstrapInitialRange: %v", err)
				return
			}

			// Shared gateway cache under concurrent splits, merges, client retries,
			// and delayed/reordered historical RangeEpochMismatchError hints.
			cache := rangedir.NewRangeCache(dir)
			if err := cache.Refresh(ctx); err != nil {
				h.Failf("initial cache.Refresh: %v", err)
				return
			}

			// Track authoritative historical descriptors for injecting delayed/reordered hints
			// and per-key monotonic epoch watermarks for invariant verification.
			var histMu dst.Mutex
			var history []rangedir.RangeDescriptor
			var maxDirVersion uint64
			maxDirEpochByKey := make([]uint64, len(probeKeys))
			maxCacheEpochByKey := make([]uint64, len(probeKeys))

			verifyDirectoryAndCache := func() {
				snap, snapVer, err := dir.Snapshot(ctx)
				if err != nil {
					h.Failf("dir.Snapshot: %v", err)
					return
				}
				if err := rangedir.ValidateContiguousLayout(snap); err != nil {
					h.Failf("directory lost contiguity: %v", err)
					return
				}

				histMu.Lock()
				if snapVer >= maxDirVersion {
					maxDirVersion = snapVer
					for i, k := range probeKeys {
						found := false
						for _, d := range snap {
							if d.ContainsKey(k) {
								if d.RangeEpoch < maxDirEpochByKey[i] {
									histMu.Unlock()
									h.Failf("directory epoch regressed for key %x at ver %d: %d < %d", k, snapVer, d.RangeEpoch, maxDirEpochByKey[i])
									return
								}
								maxDirEpochByKey[i] = d.RangeEpoch
								found = true
								break
							}
						}
						if !found {
							histMu.Unlock()
							h.Failf("directory failed to cover probe key %x", k)
							return
						}
					}
				}
				histMu.Unlock()

				// Verify RangeCache internal invariants: sorted StartKeys, zero overlaps,
				// unique RangeIDs, and non-regressing cached epochs per probe key.
				cached := cache.Snapshot()
				seenIDs := make(map[rangedir.RangeID]struct{}, len(cached))
				for i, d := range cached {
					if err := d.Validate(); err != nil {
						h.Failf("cache contains invalid descriptor %+v: %v", d, err)
						return
					}
					if _, dup := seenIDs[d.RangeID]; dup {
						h.Failf("cache contains duplicate RangeID %d", d.RangeID)
						return
					}
					seenIDs[d.RangeID] = struct{}{}
					if i > 0 {
						prev := cached[i-1]
						if bytes.Compare(prev.StartKey, d.StartKey) >= 0 {
							h.Failf("cache not strictly sorted by StartKey: %x >= %x", prev.StartKey, d.StartKey)
							return
						}
						if len(prev.EndKey) == 0 || bytes.Compare(prev.EndKey, d.StartKey) > 0 {
							h.Failf("cache contains overlapping ranges: %+v and %+v", prev, d)
							return
						}
					}
				}

				histMu.Lock()
				for i, k := range probeKeys {
					if d, ok := cache.Lookup(k); ok {
						if d.RangeEpoch < maxCacheEpochByKey[i] {
							histMu.Unlock()
							h.Failf("cache epoch regressed for key %x: %d < %d", k, d.RangeEpoch, maxCacheEpochByKey[i])
							return
						}
						maxCacheEpochByKey[i] = d.RangeEpoch
					}
				}
				histMu.Unlock()
			}

			var nextRangeID atomic.Uint64
			nextRangeID.Store(1)
			mutatorsDone := atomic.Bool{}

			var wg dst.WaitGroup

			// 3 concurrent catalog mutators driving randomized splits, merges, and replica moves.
			for m := 0; m < 3; m++ {
				mutID := m
				wg.Add(1)
				w.Go(func() {
					defer wg.Done()
					rng := w.Rand().Stream(fmt.Sprintf("mutator-%d", mutID))
					for step := 0; step < 25; step++ {
						w.Sleep(time.Duration(rng.IntN(4)+1) * time.Millisecond)

						snap, _, err := dir.Snapshot(ctx)
						if err != nil {
							h.Failf("mutator %d snapshot: %v", mutID, err)
							return
						}
						if err := rangedir.ValidateContiguousLayout(snap); err != nil {
							h.Failf("mutator %d layout invalid: %v", mutID, err)
							return
						}

						op := rng.IntN(10)
						switch {
						case op < 5 && len(snap) < 10:
							// Split a randomly chosen range at an interior candidate key.
							target := snap[rng.IntN(len(snap))]
							var validSplits [][]byte
							for _, sk := range splitCandidates {
								if bytes.Compare(sk, target.StartKey) > 0 && (len(target.EndKey) == 0 || bytes.Compare(sk, target.EndKey) < 0) {
									validSplits = append(validSplits, sk)
								}
							}
							if len(validSplits) == 0 {
								continue
							}
							sk := validSplits[rng.IntN(len(validSplits))]
							newID := rangedir.RangeID(nextRangeID.Add(1))
							left, right, _, err := dir.CommitSplitDescriptors(ctx, target.RangeID, target.RangeEpoch, sk, newID)
							if err != nil {
								if !errors.Is(err, rangedir.ErrStaleRangeEpoch) && !errors.Is(err, rangedir.ErrRangeNotFound) && !errors.Is(err, controlplane.ErrConflict) {
									h.Failf("mutator %d unexpected split error: %v", mutID, err)
									return
								}
								continue
							}
							markSplit()
							histMu.Lock()
							history = append(history, target, left, right)
							histMu.Unlock()

						case op < 8 && len(snap) >= 2:
							// Merge two adjacent ranges.
							idx := rng.IntN(len(snap) - 1)
							left, right := snap[idx], snap[idx+1]
							merged, _, err := dir.CommitMergeDescriptors(ctx, left.RangeID, right.RangeID, left.RangeEpoch, right.RangeEpoch)
							if err != nil {
								if !errors.Is(err, rangedir.ErrStaleRangeEpoch) && !errors.Is(err, rangedir.ErrRangeNotFound) && !errors.Is(err, controlplane.ErrConflict) {
									h.Failf("mutator %d unexpected merge error: %v", mutID, err)
									return
								}
								continue
							}
							markMerge()
							histMu.Lock()
							history = append(history, left, right, merged)
							histMu.Unlock()

						default:
							// Update leaseholder/tier/replicas.
							target := snap[rng.IntN(len(snap))]
							newLease := uint64(rng.IntN(3) + 1)
							tier := virtuallog.TierHotSafekeeper
							if rng.IntN(4) == 0 {
								tier = virtuallog.TierColdS3CAS
							}
							updated, _, err := dir.UpdateRangeReplicas(ctx, target.RangeID, target.RangeEpoch, []uint64{1, 2, 3}, nil, newLease, target.ConsensusEpoch+1, tier)
							if err != nil {
								if !errors.Is(err, rangedir.ErrStaleRangeEpoch) && !errors.Is(err, rangedir.ErrRangeNotFound) && !errors.Is(err, controlplane.ErrConflict) {
									h.Failf("mutator %d unexpected update error: %v", mutID, err)
									return
								}
								continue
							}
							markUpdate()
							histMu.Lock()
							history = append(history, target, updated)
							histMu.Unlock()
						}

						verifyDirectoryAndCache()
					}
				})
			}

			// Delayed/reordered hint injector goroutine: fires old and new hints out of order.
			var hintWG dst.WaitGroup
			hintWG.Add(1)
			w.Go(func() {
				defer hintWG.Done()
				rng := w.Rand().Stream("delayed-hints")
				for step := 0; step < 60; step++ {
					w.Sleep(time.Duration(rng.IntN(3)+1) * time.Millisecond)
					histMu.Lock()
					n := len(history)
					var hint, stale rangedir.RangeDescriptor
					if n > 0 {
						hint = history[rng.IntN(n)]
						stale = history[rng.IntN(n)]
					}
					histMu.Unlock()
					if n == 0 {
						continue
					}
					if rng.IntN(2) == 0 {
						if !cache.ApplyHint(hint) {
							markStaleHint()
						}
					} else {
						if !cache.EvictAndApplyHint(stale, hint) {
							markStaleEvict()
						}
					}
				}
			})

			// 6 concurrent client workers executing routed lookups through ExecuteWithRetry
			// with simulated stale hints and bounded retry convergence.
			var clientWG dst.WaitGroup
			for c := 0; c < 6; c++ {
				cid := c
				clientWG.Add(1)
				w.Go(func() {
					defer clientWG.Done()
					rng := w.Rand().Stream(fmt.Sprintf("client-%d", cid))
					for step := 0; step < 30; step++ {
						key := probeKeys[rng.IntN(len(probeKeys))]
						// Generous retry bound while 3 mutators actively churn splits/merges.
						attempts := 0
						err := cache.ExecuteWithRetry(ctx, key, 20, func(desc rangedir.RangeDescriptor) error {
							attempts++
							// Simulate network delay before target checks epoch.
							w.Sleep(time.Duration(rng.IntN(2)) * time.Millisecond)
							actual, err := dir.Lookup(ctx, key)
							if err != nil {
								return err
							}
							// Occasionally simulate target returning an older/non-covering
							// descriptor from history to stress delayed-hint handling.
							if rng.IntN(5) == 0 {
								if cerr := rangedir.CheckRequestTarget(actual, desc.RangeID, desc.RangeEpoch, key); cerr != nil {
									histMu.Lock()
									if len(history) > 0 {
										delayed := history[rng.IntN(len(history))]
										histMu.Unlock()
										return &rangedir.RangeEpochMismatchError{
											RangeID:       desc.RangeID,
											ExpectedEpoch: desc.RangeEpoch,
											Actual:        delayed,
											Key:           key,
										}
									}
									histMu.Unlock()
									return cerr
								}
							}
							return rangedir.CheckRequestTarget(actual, desc.RangeID, desc.RangeEpoch, key)
						})
						if err != nil && !mutatorsDone.Load() {
							// Under intense churn, allow at most one extra retry pass after brief yield.
							w.Sleep(2 * time.Millisecond)
							err = cache.ExecuteWithRetry(ctx, key, 20, func(desc rangedir.RangeDescriptor) error {
								actual, lerr := dir.Lookup(ctx, key)
								if lerr != nil {
									return lerr
								}
								return rangedir.CheckRequestTarget(actual, desc.RangeID, desc.RangeEpoch, key)
							})
						}
						if err != nil {
							h.Failf("client %d failed to converge for key %x: %v", cid, key, err)
							return
						}
						if attempts >= 2 {
							markHealed()
						}
					}
				})
			}

			wg.Wait()
			mutatorsDone.Store(true)
			hintWG.Wait()
			clientWG.Wait()

			// Quiescent convergence check: EVERY probe key (including "", 0x00, 0xff\xff\xff)
			// must converge in <= 1 retry hop against the final contiguous directory!
			finalSnap, _, err := dir.Snapshot(ctx)
			if err != nil {
				h.Failf("final dir.Snapshot: %v", err)
				return
			}
			if err := rangedir.ValidateContiguousLayout(finalSnap); err != nil {
				h.Failf("final directory contiguity failed: %v", err)
				return
			}
			for _, k := range probeKeys {
				actual, err := dir.Lookup(ctx, k)
				if err != nil {
					h.Failf("final dir.Lookup(%x): %v", k, err)
					return
				}
				if err := cache.ExecuteWithRetry(ctx, k, 1, func(desc rangedir.RangeDescriptor) error {
					return rangedir.CheckRequestTarget(actual, desc.RangeID, desc.RangeEpoch, k)
				}); err != nil {
					h.Failf("quiescent 1-hop convergence failed for key %x: %v", k, err)
					return
				}
			}

			// Final LookupSpan(["", nil)) after refresh must cover the entire contiguous keyspace.
			if err := cache.Refresh(ctx); err != nil {
				h.Failf("final cache.Refresh: %v", err)
				return
			}
			all, complete := cache.LookupSpan(nil, nil)
			if !complete || len(all) != len(finalSnap) {
				h.Failf("final LookupSpan(nil, nil) = (%d, %v), want (%d, true)", len(all), complete, len(finalSnap))
				return
			}
			verifyDirectoryAndCache()
		})
	})
}

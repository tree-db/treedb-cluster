package virtuallog_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
	treedb "treedb.dev"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/rangedir"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

var errDSTSimulatedLeaderCrash = errors.New("dst: simulated leader crash")

// dstRangeCluster simulates a multi-range SharedDB primary AND a co-located
// follower SharedDB replica with crash-restart capability at every SplitBarrier
// and MergeBarrier step under go-dst-kit.
type dstRangeCluster struct {
	world         *dst.World
	db            *treedb.DB
	followerDB    *treedb.DB
	dir           *rangedir.Directory
	cache         *rangedir.RangeCache
	mu            dst.Mutex
	hosts         map[rangedir.RangeID]*virtuallog.PartitionHost
	followerHosts map[rangedir.RangeID]*virtuallog.PartitionHost
	loglets       map[rangedir.RangeID]*memRangeLoglet
}

func newDSTRangeCluster(w *dst.World, db, followerDB *treedb.DB, dir *rangedir.Directory, cache *rangedir.RangeCache) *dstRangeCluster {
	return &dstRangeCluster{
		world:         w,
		db:            db,
		followerDB:    followerDB,
		dir:           dir,
		cache:         cache,
		hosts:         make(map[rangedir.RangeID]*virtuallog.PartitionHost),
		followerHosts: make(map[rangedir.RangeID]*virtuallog.PartitionHost),
		loglets:       make(map[rangedir.RangeID]*memRangeLoglet),
	}
}

func (c *dstRangeCluster) Host(id rangedir.RangeID) *virtuallog.PartitionHost {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.hosts[id]
}

func (c *dstRangeCluster) openRangeLocked(ctx context.Context, desc rangedir.RangeDescriptor) (*virtuallog.PartitionHost, error) {
	ll := c.loglets[desc.RangeID]
	if ll == nil {
		ll = newMemRangeLoglet(desc.PartitionID(), 1)
		c.loglets[desc.RangeID] = ll
	}
	bounds := replication.RangeBounds{StartKey: desc.StartKey, EndKey: desc.EndKey}
	h, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:                 desc.PartitionID(),
		OwnerID:                     "dst-leader",
		SharedDB:                    c.db,
		RangeBounds:                 &bounds,
		RangeEpoch:                  desc.RangeEpoch,
		Loglet:                      ll,
		ApplyFunc:                   smKVApplyFunc,
		ExtractRoutingKey:           kvExtractRoutingKey,
		RequireMetaPublishOnBarrier: true,
		World:                       c.world,
	})
	if err != nil {
		return nil, err
	}
	c.hosts[desc.RangeID] = h

	if _, exists := c.followerHosts[desc.RangeID]; !exists && c.followerDB != nil && desc.RangeID == 1 {
		if err := c.openFollowerRangeLocked(ctx, desc.RangeID, desc.PartitionID(), bounds, desc.RangeEpoch); err != nil {
			_ = h.CloseLocalOnly()
			delete(c.hosts, desc.RangeID)
			return nil, err
		}
	}
	return h, nil
}

func (c *dstRangeCluster) openFollowerRangeLocked(
	ctx context.Context,
	rangeID rangedir.RangeID,
	partID string,
	bounds replication.RangeBounds,
	rangeEpoch uint64,
) error {
	if c.followerDB == nil {
		return nil
	}
	if _, exists := c.followerHosts[rangeID]; exists {
		return nil
	}
	ll := c.loglets[rangeID]
	if ll == nil {
		ll = newMemRangeLoglet(partID, 1)
		c.loglets[rangeID] = ll
	}
	fb := bounds.Clone()
	var spawnedRights []virtuallog.RangeBoundsDescriptor
	fh, ferr := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:       partID,
		OwnerID:           "dst-follower",
		SharedDB:          c.followerDB,
		RangeBounds:       &fb,
		RangeEpoch:        rangeEpoch,
		Loglet:            ll,
		ApplyFunc:         smKVApplyFunc,
		ExtractRoutingKey: kvExtractRoutingKey,
		OnSplitApplied: func(_, right virtuallog.RangeBoundsDescriptor) {
			spawnedRights = append(spawnedRights, right)
		},
		World: c.world,
	}, virtuallog.ReplicaOptions{})
	if ferr != nil {
		return ferr
	}
	// Boot follower R_right STRICTLY when follower R_parent applies SplitBarrier
	// (matching ADR 09: R_parent drains all pre-split writes & narrows bounds
	// BEFORE R_right can apply post-split writes on followerDB!).
	fh.SetSplitAppliedHook(func(_, right virtuallog.RangeBoundsDescriptor) {
		rightID := rangedir.RangeID(right.RangeID)
		c.mu.Lock()
		_ = c.openFollowerRangeLocked(ctx, rightID, right.PartitionID, right.Bounds, right.RangeEpoch)
		c.mu.Unlock()
	})
	c.followerHosts[rangeID] = fh
	// Boot any children spawned during OpenReplicaHost's initial mount replay
	// (c.mu is already held by caller).
	for _, right := range spawnedRights {
		rightID := rangedir.RangeID(right.RangeID)
		if err := c.openFollowerRangeLocked(ctx, rightID, right.PartitionID, right.Bounds, right.RangeEpoch); err != nil {
			return err
		}
	}
	return nil
}

func (c *dstRangeCluster) BootSplitRight(ctx context.Context, _, right rangedir.RangeDescriptor) (*virtuallog.PartitionHost, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if h, ok := c.hosts[right.RangeID]; ok {
		return h, nil
	}
	return c.openRangeLocked(ctx, right)
}

func (c *dstRangeCluster) RetireMergedRight(_ context.Context, rightID rangedir.RangeID, merged rangedir.RangeDescriptor) error {
	c.mu.Lock()
	h := c.hosts[rightID]
	delete(c.hosts, rightID)
	c.mu.Unlock()
	if h != nil {
		h.MarkMergedInto(virtuallog.RangeBoundsDescriptor{
			PartitionID: merged.PartitionID(),
			RangeID:     uint64(merged.RangeID),
			Bounds:      replication.RangeBounds{StartKey: merged.StartKey, EndKey: merged.EndKey},
			RangeEpoch:  merged.RangeEpoch,
		})
		if err := h.CloseLocalOnly(); err != nil {
			return err
		}
	}
	return nil
}

// syncFollowers drains all active follower range hosts in deterministic sorted
// RangeID order, looping until every split-spawned right range and post-drain
// merge has converged on followerDB.
func (c *dstRangeCluster) syncFollowers(ctx context.Context) error {
	for pass := 0; pass < 8; pass++ {
		c.mu.Lock()
		ids := make([]rangedir.RangeID, 0, len(c.followerHosts))
		for id := range c.followerHosts {
			ids = append(ids, id)
		}
		slices.Sort(ids)
		hosts := make([]*virtuallog.PartitionHost, len(ids))
		for i, id := range ids {
			hosts[i] = c.followerHosts[id]
		}
		beforeCount := len(c.followerHosts)
		c.mu.Unlock()

		var retryNeeded bool
		// Sync higher RangeIDs (right ranges) first so R_right drains to its
		// sealed watermark before R_left attempts MergeBarrier!
		for i := len(hosts) - 1; i >= 0; i-- {
			fh := hosts[i]
			if _, err := fh.SyncOnce(ctx); err != nil {
				if errors.Is(err, virtuallog.ErrRightRangeNotDrained) {
					retryNeeded = true
					continue
				}
				if errors.Is(err, virtuallog.ErrClosed) || errors.Is(err, virtuallog.ErrRangeRetired) {
					continue
				}
				return err
			}
		}
		c.mu.Lock()
		afterCount := len(c.followerHosts)
		c.mu.Unlock()
		if !retryNeeded && afterCount == beforeCount {
			return nil
		}
	}
	return nil
}

// crashAndRecoverAll simulates an abrupt leader crash (CloseLocalOnly on every
// mounted primary host while preserving Raft loglets and SharedDB), followed by
// a new leader booting all ranges from _meta Directory and calling
// coord.RecoverAllPending(ctx) to idempotently complete ANY interrupted
// SplitBarrier, MergeBarrier, or FrozenForMerge before resuming writes.
func (c *dstRangeCluster) crashAndRecoverAll(ctx context.Context, coord *rangedir.SplitCoordinator) error {
	c.mu.Lock()
	ids := make([]rangedir.RangeID, 0, len(c.hosts))
	for id := range c.hosts {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	oldHosts := make([]*virtuallog.PartitionHost, len(ids))
	for i, id := range ids {
		oldHosts[i] = c.hosts[id]
	}
	clear(c.hosts)
	c.mu.Unlock()

	for _, h := range oldHosts {
		_ = h.CloseLocalOnly()
	}

	snap, _, err := c.dir.Snapshot(ctx)
	if err != nil {
		return fmt.Errorf("dir.Snapshot on recovery: %w", err)
	}

	c.mu.Lock()
	for _, d := range snap {
		if _, err := c.openRangeLocked(ctx, d); err != nil {
			c.mu.Unlock()
			return fmt.Errorf("reopen range %d on recovery: %w", d.RangeID, err)
		}
	}
	c.mu.Unlock()

	if err := coord.RecoverAllPending(ctx); err != nil {
		return fmt.Errorf("RecoverAllPending: %w", err)
	}
	if err := c.cache.Refresh(ctx); err != nil {
		return fmt.Errorf("cache.Refresh on recovery: %w", err)
	}
	return nil
}

func (c *dstRangeCluster) CloseAll() {
	c.mu.Lock()
	pIDs := make([]rangedir.RangeID, 0, len(c.hosts))
	for id := range c.hosts {
		pIDs = append(pIDs, id)
	}
	slices.Sort(pIDs)
	fIDs := make([]rangedir.RangeID, 0, len(c.followerHosts))
	for id := range c.followerHosts {
		fIDs = append(fIDs, id)
	}
	slices.Sort(fIDs)
	hosts := make([]*virtuallog.PartitionHost, 0, len(pIDs)+len(fIDs))
	for _, id := range pIDs {
		hosts = append(hosts, c.hosts[id])
	}
	for _, id := range fIDs {
		hosts = append(hosts, c.followerHosts[id])
	}
	clear(c.hosts)
	clear(c.followerHosts)
	c.mu.Unlock()
	for _, h := range hosts {
		_ = h.CloseLocalOnly()
	}
}

// TestDST_SplitMerge_LeaderCrashAtEveryBarrierStep runs 100 go-dst-kit seeds
// crashing leaders at EVERY SplitBarrier / MergeBarrier step (including
// BarrierStepAfterMetaBeforeMarkPub and BarrierStepMergeAfterFreeze), while
// concurrent writers and a follower replica exercise live splits, merges, and
// crash recoveries — verifying non-vacuous monotonic linearizability across
// every key on both primary and follower SharedDBs.
func TestDST_SplitMerge_LeaderCrashAtEveryBarrierStep(t *testing.T) {
	const numSeeds = 100
	baseTmp := t.TempDir()
	var seedSeq atomic.Int64

	dsttest.Run(t, dsttest.Options{Seeds: numSeeds}, func(h *dsttest.Harness) {
		hitCrashBeforeCommit := h.Sometimes("crash_before_commit")
		hitCrashAfterCommitBeforeBoot := h.Sometimes("crash_after_commit_before_boot")
		hitCrashAfterBootBeforeMeta := h.Sometimes("crash_after_boot_before_meta")
		hitCrashAfterMetaBeforeMarkPub := h.Sometimes("crash_after_meta_before_mark_published")
		hitCrashAfterMeta := h.Sometimes("crash_after_meta")
		hitCrashMergeAfterFreeze := h.Sometimes("crash_merge_after_freeze")
		hitCrashMergeAfterCommit := h.Sometimes("crash_merge_after_commit_before_meta")
		hitSplitOK := h.Sometimes("split_succeeded")
		hitMergeOK := h.Sometimes("merge_succeeded")

		h.Host("cluster", func(w *dst.World) {
			ctx := dst.WithWorld(context.Background(), w)
			sIdx := seedSeq.Add(1)

			openDB := func(name string) *treedb.DB {
				opts := treedb.Options{Dir: filepath.Join(baseTmp, fmt.Sprintf("seed-%d-%s", sIdx, name))}
				treedb.ApplyProfile(&opts, treedb.ProfileNoWALFast)
				db, err := treedb.Open(opts)
				if err != nil {
					h.Failf("treedb.Open(%s): %v", name, err)
					return nil
				}
				return db
			}
			db := openDB("primary")
			if db == nil {
				return
			}
			defer func() { _ = db.Close() }()

			followerDB := openDB("follower")
			if followerDB == nil {
				return
			}
			defer func() { _ = followerDB.Close() }()

			store := controlplane.NewMemoryStore()
			dir, err := rangedir.NewDirectory(store)
			if err != nil {
				h.Failf("NewDirectory: %v", err)
				return
			}
			initDesc, _, err := dir.BootstrapInitialRange(ctx, rangedir.RangeDescriptor{
				RangeID:           1,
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
			cache := rangedir.NewRangeCache(dir)
			if err := cache.Refresh(ctx); err != nil {
				h.Failf("initial cache.Refresh: %v", err)
				return
			}

			cluster := newDSTRangeCluster(w, db, followerDB, dir, cache)
			defer cluster.CloseAll()

			cluster.mu.Lock()
			_, err = cluster.openRangeLocked(ctx, initDesc)
			cluster.mu.Unlock()
			if err != nil {
				h.Failf("open initial range: %v", err)
				return
			}

			rng := w.Rand().Stream("split-merge-dst")

			var injectStep atomic.Value
			injectStep.Store(rangedir.BarrierStep(""))
			var injectedCrash atomic.Bool

			coord, err := rangedir.NewSplitCoordinator(rangedir.SplitCoordinatorConfig{
				Directory: dir,
				Cache:     cache,
				Registry:  cluster,
				World:     w,
				OnBarrierStep: func(_ context.Context, step rangedir.BarrierStep, _ rangedir.RangeID) error {
					want, _ := injectStep.Load().(rangedir.BarrierStep)
					if want != "" && step == want && injectedCrash.CompareAndSwap(false, true) {
						switch step {
						case rangedir.BarrierStepBeforeCommit:
							hitCrashBeforeCommit()
						case rangedir.BarrierStepAfterCommitBeforeBoot:
							hitCrashAfterCommitBeforeBoot()
						case rangedir.BarrierStepAfterBootBeforeMeta:
							hitCrashAfterBootBeforeMeta()
						case rangedir.BarrierStepAfterMetaBeforeMarkPub:
							hitCrashAfterMetaBeforeMarkPub()
						case rangedir.BarrierStepAfterMeta:
							hitCrashAfterMeta()
						case rangedir.BarrierStepMergeAfterFreeze:
							hitCrashMergeAfterFreeze()
						case rangedir.BarrierStepMergeAfterCommitBeforeMeta:
							hitCrashMergeAfterCommit()
						}
						return errDSTSimulatedLeaderCrash
					}
					return nil
				},
			})
			if err != nil {
				h.Failf("NewSplitCoordinator: %v", err)
				return
			}

			// Non-vacuous Herlihy & Wing linearizable register history model:
			// Every write records real-time [invokeT, returnT]. When any write W
			// is acknowledged, every completed write whose returnT < W.invokeT
			// strictly happened-before W and is PRUNED — any rollback to a
			// pre-happens-before value fails loudly!
			type writeRecord struct {
				val      string
				invokeT  uint64
				returnT  uint64
				inFlight bool
				acked    bool
			}
			type keyModel struct {
				hasAcked        bool
				maxAckedInvokeT uint64
				lastAckedVal    string
				ops             map[string]*writeRecord
			}
			var modelMu dst.Mutex
			model := make(map[string]*keyModel)
			var opClock atomic.Uint64
			var opSeq atomic.Uint64

			putKey := func(k string, allowTransientCrash bool) {
				seq := opSeq.Add(1)
				invokeT := opClock.Add(1)
				v := fmt.Sprintf("v-%d", seq)
				idem := fmt.Sprintf("op-%d", seq)

				rec := &writeRecord{val: v, invokeT: invokeT, inFlight: true}
				modelMu.Lock()
				m := model[k]
				if m == nil {
					m = &keyModel{ops: make(map[string]*writeRecord)}
					model[k] = m
				}
				m.ops[v] = rec
				modelMu.Unlock()

				keyBytes := []byte(k)
				payload := kvOpEnc(keyBytes, []byte(v))
				for attempt := 0; attempt < 32; attempt++ {
					desc, err := cache.Resolve(ctx, keyBytes)
					if err != nil {
						h.Failf("putKey(%q) cache.Resolve failed: %v", k, err)
						return
					}
					host := cluster.Host(desc.RangeID)
					if host == nil {
						if err := cache.Refresh(ctx); err != nil {
							h.Failf("putKey(%q) cache.Refresh failed: %v", k, err)
							return
						}
						w.Sleep(time.Millisecond)
						continue
					}
					_, err = host.ProposeWithRangeCheck(ctx, desc.RangeEpoch, keyBytes, idem, payload, nil)
					if err == nil {
						retT := opClock.Add(1)
						modelMu.Lock()
						rec.inFlight = false
						rec.acked = true
						rec.returnT = retT
						m.hasAcked = true
						if invokeT > m.maxAckedInvokeT {
							m.maxAckedInvokeT = invokeT
							m.lastAckedVal = v
						}
						// Prune every write that completed strictly before
						// m.maxAckedInvokeT (Herlihy & Wing happens-before!).
						for ov, orec := range m.ops {
							if !orec.inFlight && orec.returnT < m.maxAckedInvokeT {
								delete(m.ops, ov)
							}
						}
						modelMu.Unlock()
						return
					}
					var vlMismatch *virtuallog.RangeEpochMismatchError
					if errors.As(err, &vlMismatch) {
						applyVLMismatchToCache(cache, desc, vlMismatch)
						if nextDesc, ok := cache.Lookup(keyBytes); !ok || (nextDesc.RangeID == desc.RangeID && nextDesc.RangeEpoch == desc.RangeEpoch) {
							_ = cache.Refresh(ctx)
						}
						continue
					}
					if errors.Is(err, virtuallog.ErrPendingBarrierUnpublished) {
						_ = coord.RecoverPendingBarriers(ctx, desc.RangeID)
						_ = cache.Refresh(ctx)
						continue
					}
					if errors.Is(err, virtuallog.ErrEpochSealed) || errors.Is(err, virtuallog.ErrRangeRetired) || errors.Is(err, virtuallog.ErrClosed) {
						if allowTransientCrash {
							w.Sleep(time.Millisecond)
						}
						_ = cache.Refresh(ctx)
						continue
					}
					h.Failf("unexpected Propose error on key %q: %v", k, err)
					return
				}
				if !allowTransientCrash {
					h.Failf("putKey(%q) exhausted retries without acknowledgement", k)
				}
			}

			splitSteps := []rangedir.BarrierStep{
				"",
				rangedir.BarrierStepBeforeCommit,
				rangedir.BarrierStepAfterCommitBeforeBoot,
				rangedir.BarrierStepAfterBootBeforeMeta,
				rangedir.BarrierStepAfterMetaBeforeMarkPub,
				rangedir.BarrierStepAfterMeta,
			}
			mergeSteps := []rangedir.BarrierStep{
				"",
				rangedir.BarrierStepMergeAfterFreeze,
				rangedir.BarrierStepMergeAfterCommitBeforeMeta,
				rangedir.BarrierStepAfterMetaBeforeMarkPub,
				rangedir.BarrierStepAfterMeta,
			}
			splitKeys := [][]byte{
				[]byte("k20"), []byte("k40"), []byte("k60"), []byte("k80"),
				[]byte("k30"), []byte("k50"), []byte("k70"),
			}

			// Concurrent background writer + follower SyncOnce goroutine running
			// continuously across splits, merges, and crash recoveries!
			stopBG := atomic.Bool{}
			var bgWG dst.WaitGroup
			bgWG.Add(1)
			w.Go(func() {
				defer bgWG.Done()
				bgRng := w.Rand().Stream("bg-writer")
				for step := 0; step < 30 && !stopBG.Load(); step++ {
					k := fmt.Sprintf("k%02d", bgRng.IntN(100))
					putKey(k, true)
					_ = cluster.syncFollowers(ctx)
					w.Sleep(time.Millisecond)
				}
			})

			for round := 0; round < 10; round++ {
				for j := 0; j < 6; j++ {
					k := fmt.Sprintf("k%02d", rng.IntN(100))
					putKey(k, false)
				}

				snap, _, err := dir.Snapshot(ctx)
				if err != nil {
					stopBG.Store(true)
					bgWG.Wait()
					h.Failf("round %d dir.Snapshot: %v", round, err)
					return
				}
				if err := rangedir.ValidateContiguousLayout(snap); err != nil {
					stopBG.Store(true)
					bgWG.Wait()
					h.Failf("round %d layout invalid: %v", round, err)
					return
				}

				doMerge := len(snap) >= 2 && rng.IntN(3) == 0
				if !doMerge {
					sk := splitKeys[rng.IntN(len(splitKeys))]
					target, err := dir.Lookup(ctx, sk)
					if err != nil {
						continue
					}
					if string(target.StartKey) == string(sk) || (len(target.EndKey) > 0 && string(target.EndKey) == string(sk)) {
						continue
					}
					step := splitSteps[rng.IntN(len(splitSteps))]
					injectStep.Store(step)
					injectedCrash.Store(false)

					_, serr := coord.AdminSplit(ctx, target.RangeID, sk)
					injectStep.Store(rangedir.BarrierStep(""))
					if errors.Is(serr, errDSTSimulatedLeaderCrash) {
						if rerr := cluster.crashAndRecoverAll(ctx, coord); rerr != nil {
							stopBG.Store(true)
							bgWG.Wait()
							h.Failf("round %d split crash recovery (step=%s): %v", round, step, rerr)
							return
						}
					} else if serr == nil {
						hitSplitOK()
					} else {
						stopBG.Store(true)
						bgWG.Wait()
						h.Failf("round %d unexpected AdminSplit error: %v", round, serr)
						return
					}
				} else {
					idx := rng.IntN(len(snap) - 1)
					left, right := snap[idx], snap[idx+1]
					step := mergeSteps[rng.IntN(len(mergeSteps))]
					injectStep.Store(step)
					injectedCrash.Store(false)

					_, merr := coord.AdminMerge(ctx, left.RangeID, right.RangeID)
					injectStep.Store(rangedir.BarrierStep(""))
					if errors.Is(merr, errDSTSimulatedLeaderCrash) {
						// RecoverAllPending MUST recover EVERY merge crash step
						// automatically — including BarrierStepMergeAfterFreeze
						// and BarrierStepAfterMetaBeforeMarkPub — with ZERO
						// manual AdminMerge retry workarounds!
						if rerr := cluster.crashAndRecoverAll(ctx, coord); rerr != nil {
							stopBG.Store(true)
							bgWG.Wait()
							h.Failf("round %d merge crash recovery (step=%s): %v", round, step, rerr)
							return
						}
					} else if merr == nil {
						hitMergeOK()
					} else {
						stopBG.Store(true)
						bgWG.Wait()
						h.Failf("round %d unexpected AdminMerge error: %v", round, merr)
						return
					}
				}

				afterSnap, _, err := dir.Snapshot(ctx)
				if err != nil {
					stopBG.Store(true)
					bgWG.Wait()
					h.Failf("round %d post dir.Snapshot: %v", round, err)
					return
				}
				if err := rangedir.ValidateContiguousLayout(afterSnap); err != nil {
					stopBG.Store(true)
					bgWG.Wait()
					h.Failf("round %d post layout invalid: %v", round, err)
					return
				}
				for _, d := range afterSnap {
					host := cluster.Host(d.RangeID)
					if host == nil {
						stopBG.Store(true)
						bgWG.Wait()
						h.Failf("round %d range %d missing from host registry after recovery", round, d.RangeID)
						return
					}
					if host.RangeEpoch() != d.RangeEpoch {
						stopBG.Store(true)
						bgWG.Wait()
						h.Failf("round %d range %d epoch mismatch: host=%d dir=%d", round, d.RangeID, host.RangeEpoch(), d.RangeEpoch)
						return
					}
					b, ok := host.RangeBounds()
					if !ok || string(b.StartKey) != string(d.StartKey) || string(b.EndKey) != string(d.EndKey) {
						stopBG.Store(true)
						bgWG.Wait()
						h.Failf("round %d range %d bounds mismatch: host=[%q,%q) dir=[%q,%q)",
							round, d.RangeID, b.StartKey, b.EndKey, d.StartKey, d.EndKey)
						return
					}
					if _, hasPendingSplit := host.PendingSplitBarrier(); hasPendingSplit {
						stopBG.Store(true)
						bgWG.Wait()
						h.Failf("round %d range %d still has unpublished PendingSplit after recovery", round, d.RangeID)
						return
					}
					if _, hasPendingMerge := host.PendingMergeBarrier(); hasPendingMerge {
						stopBG.Store(true)
						bgWG.Wait()
						h.Failf("round %d range %d still has unpublished PendingMerge after recovery", round, d.RangeID)
						return
					}
					if _, hasFrozen := host.FrozenForMergeState(); hasFrozen {
						stopBG.Store(true)
						bgWG.Wait()
						h.Failf("round %d range %d still has FrozenForMerge after recovery", round, d.RangeID)
						return
					}
				}
				w.Sleep(time.Millisecond)
			}

			stopBG.Store(true)
			bgWG.Wait()

			// Final follower catch-up across all live ranges.
			if err := cluster.syncFollowers(ctx); err != nil {
				h.Failf("final follower syncFollowers: %v", err)
				return
			}

			// Non-vacuous Herlihy & Wing linearizability check on BOTH primary &
			// follower DBs: every acknowledged key MUST hold a value that did NOT
			// complete strictly before maxAckedInvokeT (zero rollbacks, zero lost
			// writes, bit-for-bit primary/follower parity!).
			modelMu.Lock()
			defer modelMu.Unlock()
			keys := make([]string, 0, len(model))
			for k := range model {
				keys = append(keys, k)
			}
			slices.Sort(keys)
			for _, k := range keys {
				m := model[k]
				raw, err := db.Get([]byte(k))
				if err != nil || len(raw) == 0 {
					if m.hasAcked {
						h.Failf("primary lost acknowledged key %q (lastAcked=%q maxInvokeT=%d): err=%v", k, m.lastAckedVal, m.maxAckedInvokeT, err)
						return
					}
					continue
				}
				got := string(raw)
				orec, validCand := m.ops[got]
				if !validCand {
					h.Failf("primary key %q rolled back or corrupt: got %q (lastAcked=%q maxInvokeT=%d)", k, got, m.lastAckedVal, m.maxAckedInvokeT)
					return
				}
				if m.hasAcked && !orec.inFlight && orec.returnT < m.maxAckedInvokeT {
					h.Failf("primary key %q violated happens-before linearizability: got %q (returnT=%d) < maxAckedInvokeT=%d (lastAcked=%q)",
						k, got, orec.returnT, m.maxAckedInvokeT, m.lastAckedVal)
					return
				}
				// Verify follower DB matches primary bit-for-bit on every key!
				fRaw, ferr := followerDB.Get([]byte(k))
				if ferr != nil || string(fRaw) != got {
					h.Failf("follower DB mismatch on key %q: follower=%q (err=%v) != primary=%q", k, fRaw, ferr, got)
					return
				}
			}
		})
	})
}

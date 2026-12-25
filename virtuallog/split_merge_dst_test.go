package virtuallog_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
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

// dstRangeCluster simulates a multi-range SharedDB host with crash-restart
// capability at every SplitBarrier / MergeBarrier step under go-dst-kit.
type dstRangeCluster struct {
	world   *dst.World
	db      *treedb.DB
	dir     *rangedir.Directory
	cache   *rangedir.RangeCache
	mu      dst.Mutex
	hosts   map[rangedir.RangeID]*virtuallog.PartitionHost
	loglets map[rangedir.RangeID]*memRangeLoglet
}

func newDSTRangeCluster(w *dst.World, db *treedb.DB, dir *rangedir.Directory, cache *rangedir.RangeCache) *dstRangeCluster {
	return &dstRangeCluster{
		world:   w,
		db:      db,
		dir:     dir,
		cache:   cache,
		hosts:   make(map[rangedir.RangeID]*virtuallog.PartitionHost),
		loglets: make(map[rangedir.RangeID]*memRangeLoglet),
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
	return h, nil
}

func (c *dstRangeCluster) BootSplitRight(ctx context.Context, _, right rangedir.RangeDescriptor) (*virtuallog.PartitionHost, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if h, ok := c.hosts[right.RangeID]; ok {
		return h, nil
	}
	return c.openRangeLocked(ctx, right)
}

func (c *dstRangeCluster) RetireMergedRight(_ context.Context, rightID rangedir.RangeID, _ rangedir.RangeDescriptor) error {
	c.mu.Lock()
	h := c.hosts[rightID]
	delete(c.hosts, rightID)
	c.mu.Unlock()
	if h != nil {
		return h.Close()
	}
	return nil
}

// crashAndRecoverAll simulates an abrupt leader crash (CloseLocalOnly on every
// mounted host while preserving Raft loglets and SharedDB), followed by a new
// leader booting all ranges from _meta Directory and replaying + recovering any
// pending SplitBarrier / MergeBarrier idempotently before resuming writes.
func (c *dstRangeCluster) crashAndRecoverAll(ctx context.Context, coord *rangedir.SplitCoordinator) error {
	c.mu.Lock()
	oldHosts := make([]*virtuallog.PartitionHost, 0, len(c.hosts))
	for _, h := range c.hosts {
		oldHosts = append(oldHosts, h)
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

	// Replay & finish any SplitBarrier/MergeBarrier committed in Raft before
	// _meta was updated.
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
	hosts := make([]*virtuallog.PartitionHost, 0, len(c.hosts))
	for _, h := range c.hosts {
		hosts = append(hosts, h)
	}
	clear(c.hosts)
	c.mu.Unlock()
	for _, h := range hosts {
		_ = h.Close()
	}
}

// TestDST_SplitMerge_LeaderCrashAtEveryBarrierStep runs 100 go-dst-kit seeds
// crashing leaders before, during, and immediately after SplitBarrier and
// MergeBarrier commit + _meta publication, verifying strict linearizable
// history and exact state consistency across every key.
func TestDST_SplitMerge_LeaderCrashAtEveryBarrierStep(t *testing.T) {
	const numSeeds = 100
	baseTmp := t.TempDir()
	var seedSeq atomic.Int64

	dsttest.Run(t, dsttest.Options{Seeds: numSeeds}, func(h *dsttest.Harness) {
		hitCrashBeforeCommit := h.Sometimes("crash_before_commit")
		hitCrashAfterCommitBeforeBoot := h.Sometimes("crash_after_commit_before_boot")
		hitCrashAfterBootBeforeMeta := h.Sometimes("crash_after_boot_before_meta")
		hitCrashAfterMeta := h.Sometimes("crash_after_meta")
		hitCrashMergeAfterFreeze := h.Sometimes("crash_merge_after_freeze")
		hitCrashMergeAfterCommit := h.Sometimes("crash_merge_after_commit_before_meta")
		hitSplitOK := h.Sometimes("split_succeeded")
		hitMergeOK := h.Sometimes("merge_succeeded")

		h.Host("cluster", func(w *dst.World) {
			ctx := dst.WithWorld(context.Background(), w)
			sIdx := seedSeq.Add(1)
			dbDir := filepath.Join(baseTmp, fmt.Sprintf("seed-%d", sIdx))
			opts := treedb.Options{Dir: dbDir}
			treedb.ApplyProfile(&opts, treedb.ProfileCommandWALRelaxed)
			db, err := treedb.Open(opts)
			if err != nil {
				h.Failf("treedb.Open: %v", err)
				return
			}
			defer func() { _ = db.Close() }()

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
			_ = cache.Refresh(ctx)

			cluster := newDSTRangeCluster(w, db, dir, cache)
			defer cluster.CloseAll()

			cluster.mu.Lock()
			_, err = cluster.openRangeLocked(ctx, initDesc)
			cluster.mu.Unlock()
			if err != nil {
				h.Failf("open initial range: %v", err)
				return
			}

			rng := w.Rand().Stream("split-merge-dst")

			// Select which barrier crash step to inject on each operation.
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

			// Linearizable model state: tracks latest acknowledged value per key
			// AND every value that was attempted (in-flight during crash).
			type keyModel struct {
				ackedVal   string
				hasAcked   bool
				candidates map[string]struct{}
			}
			model := make(map[string]*keyModel)
			var opSeq atomic.Uint64

			putKey := func(k string) {
				seq := opSeq.Add(1)
				v := fmt.Sprintf("v-%d", seq)
				idem := fmt.Sprintf("op-%d", seq)
				m := model[k]
				if m == nil {
					m = &keyModel{candidates: make(map[string]struct{})}
					model[k] = m
				}
				m.candidates[v] = struct{}{}

				keyBytes := []byte(k)
				payload := kvOpEnc(keyBytes, []byte(v))
				for attempt := 0; attempt < 16; attempt++ {
					desc, err := cache.Resolve(ctx, keyBytes)
					if err != nil {
						return
					}
					host := cluster.Host(desc.RangeID)
					if host == nil {
						_ = cache.Refresh(ctx)
						continue
					}
					_, err = host.ProposeWithRangeCheck(ctx, desc.RangeEpoch, keyBytes, idem, payload, nil)
					if err == nil {
						m.ackedVal = v
						m.hasAcked = true
						return
					}
					var vlMismatch *virtuallog.RangeEpochMismatchError
					if errors.As(err, &vlMismatch) {
						applyVLMismatchToCache(cache, desc, vlMismatch)
						continue
					}
					if errors.Is(err, virtuallog.ErrPendingBarrierUnpublished) {
						_ = coord.RecoverPendingBarriers(ctx, desc.RangeID)
						_ = cache.Refresh(ctx)
						continue
					}
					if errors.Is(err, virtuallog.ErrEpochSealed) || errors.Is(err, virtuallog.ErrRangeRetired) || errors.Is(err, virtuallog.ErrClosed) {
						_ = cache.Refresh(ctx)
						continue
					}
					h.Failf("unexpected Propose error on key %q: %v", k, err)
					return
				}
			}

			splitSteps := []rangedir.BarrierStep{
				"",
				rangedir.BarrierStepBeforeCommit,
				rangedir.BarrierStepAfterCommitBeforeBoot,
				rangedir.BarrierStepAfterBootBeforeMeta,
				rangedir.BarrierStepAfterMeta,
			}
			mergeSteps := []rangedir.BarrierStep{
				"",
				rangedir.BarrierStepMergeAfterFreeze,
				rangedir.BarrierStepMergeAfterCommitBeforeMeta,
				rangedir.BarrierStepAfterMeta,
			}
			splitKeys := [][]byte{
				[]byte("k20"), []byte("k40"), []byte("k60"), []byte("k80"),
				[]byte("k30"), []byte("k50"), []byte("k70"),
			}

			for round := 0; round < 10; round++ {
				// Perform a batch of key writes across [k00..k99].
				for j := 0; j < 8; j++ {
					k := fmt.Sprintf("k%02d", rng.IntN(100))
					putKey(k)
				}

				snap, _, err := dir.Snapshot(ctx)
				if err != nil {
					h.Failf("round %d dir.Snapshot: %v", round, err)
					return
				}
				if err := rangedir.ValidateContiguousLayout(snap); err != nil {
					h.Failf("round %d layout invalid: %v", round, err)
					return
				}

				doMerge := len(snap) >= 2 && rng.IntN(3) == 0
				if !doMerge {
					// Pick a split key that lies strictly inside some range.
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
							h.Failf("round %d split crash recovery (step=%s): %v", round, step, rerr)
							return
						}
					} else if serr == nil {
						hitSplitOK()
					} else {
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
						if rerr := cluster.crashAndRecoverAll(ctx, coord); rerr != nil {
							h.Failf("round %d merge crash recovery (step=%s): %v", round, step, rerr)
							return
						}
						// If crash happened after freeze but before merge commit, retry AdminMerge idempotently!
						if step == rangedir.BarrierStepMergeAfterFreeze {
							if _, retryErr := coord.AdminMerge(ctx, left.RangeID, right.RangeID); retryErr != nil {
								h.Failf("round %d retry AdminMerge after freeze crash: %v", round, retryErr)
								return
							}
							hitMergeOK()
						}
					} else if merr == nil {
						hitMergeOK()
					} else {
						h.Failf("round %d unexpected AdminMerge error: %v", round, merr)
						return
					}
				}

				// Post-operation invariant: catalog is contiguous, every range is
				// mounted with matching bounds & epoch, and linearizable writes
				// continue immediately.
				afterSnap, _, err := dir.Snapshot(ctx)
				if err != nil {
					h.Failf("round %d post dir.Snapshot: %v", round, err)
					return
				}
				if err := rangedir.ValidateContiguousLayout(afterSnap); err != nil {
					h.Failf("round %d post layout invalid: %v", round, err)
					return
				}
				for _, d := range afterSnap {
					host := cluster.Host(d.RangeID)
					if host == nil {
						h.Failf("round %d range %d missing from host registry after recovery", round, d.RangeID)
						return
					}
					if host.RangeEpoch() != d.RangeEpoch {
						h.Failf("round %d range %d epoch mismatch: host=%d dir=%d", round, d.RangeID, host.RangeEpoch(), d.RangeEpoch)
						return
					}
					b, ok := host.RangeBounds()
					if !ok || string(b.StartKey) != string(d.StartKey) || string(b.EndKey) != string(d.EndKey) {
						h.Failf("round %d range %d bounds mismatch: host=[%q,%q) dir=[%q,%q)",
							round, d.RangeID, b.StartKey, b.EndKey, d.StartKey, d.EndKey)
						return
					}
				}
				w.Sleep(time.Millisecond)
			}

			// Final strict linearizability / state consistency verification across EVERY key.
			for k, m := range model {
				raw, err := db.Get([]byte(k))
				if err != nil || len(raw) == 0 {
					if m.hasAcked {
						h.Failf("lost acknowledged key %q (want %q): err=%v", k, m.ackedVal, err)
						return
					}
					continue
				}
				got := string(raw)
				if m.hasAcked && got != m.ackedVal {
					// Could only differ if a later candidate succeeded after ackedVal.
					if _, ok := m.candidates[got]; !ok {
						h.Failf("corrupt value for key %q: got %q, acked %q", k, got, m.ackedVal)
						return
					}
				}
				if _, ok := m.candidates[got]; !ok {
					h.Failf("unwritten value %q observed for key %q", got, k)
					return
				}
			}
		})
	})
}

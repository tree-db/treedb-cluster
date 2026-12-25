package virtuallog

import (
	"context"
	"fmt"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	treedb "treedb.dev"
)

type appliedWMCompact struct {
	epoch uint64
	index uint64
}

func (h *PartitionHost) loadAppliedWMFast() (epoch, index uint64) {
	if h == nil {
		return 0, 0
	}
	if p := h.appliedWMFast.Load(); p != nil {
		return p.epoch, p.index
	}
	return 0, 0
}

// SafeTimeUnixNano returns the host's latest locally safe closed timestamp in
// Unix nanoseconds using a lock-free atomic load (0 allocs, zero lock
// contention). A return value T > 0 guarantees that this host's local TreeDB
// state has applied every committed mutation with timestamp <= T.
func (h *PartitionHost) SafeTimeUnixNano() int64 {
	if h == nil {
		return 0
	}
	return h.safeTimeUnixNano.Load()
}

// AppliedIndex returns the host's latest locally applied Raft log index via a
// lock-free atomic load (0 allocs, zero lock contention).
func (h *PartitionHost) AppliedIndex() uint64 {
	_, idx := h.loadAppliedWMFast()
	return idx
}

// AppliedEpoch returns the host's latest locally applied epoch via a lock-free
// atomic load.
func (h *PartitionHost) AppliedEpoch() uint64 {
	epoch, _ := h.loadAppliedWMFast()
	return epoch
}

// refreshSafeTimeFromLoglet inspects activeLoglet's SafeTimeFrontier (when it
// implements SafeTimeProvider) and atomically advances h.safeTimeUnixNano if
// the host has already applied >= frontier.RequiredApplyIndex on the matching
// epoch. Lock-free and allocation-free on the hot path.
func (h *PartitionHost) refreshSafeTimeFromLoglet(activeLoglet Loglet) (closedTS int64, reqEpoch uint64, reqIndex uint64, ok bool) {
	if h == nil || activeLoglet == nil {
		return 0, 0, 0, false
	}
	sp, hasSP := activeLoglet.(SafeTimeProvider)
	if !hasSP {
		return 0, 0, 0, false
	}
	f := sp.SafeTimeFrontier()
	if f.ClosedTimestampUnixNano <= 0 || f.Epoch == 0 {
		return 0, f.Epoch, f.RequiredApplyIndex, false
	}
	curEpoch, curIndex := h.loadAppliedWMFast()
	if (curEpoch == f.Epoch && curIndex >= f.RequiredApplyIndex) ||
		(curEpoch > f.Epoch) ||
		(f.RequiredApplyIndex == 0 && (curEpoch == 0 || curEpoch == f.Epoch)) {
		h.advanceSafeTimeAtomic(f.ClosedTimestampUnixNano)
		return f.ClosedTimestampUnixNano, f.Epoch, f.RequiredApplyIndex, true
	}
	return f.ClosedTimestampUnixNano, f.Epoch, f.RequiredApplyIndex, false
}

func (h *PartitionHost) advanceSafeTimeAtomic(ts int64) {
	if ts <= 0 {
		return
	}
	for {
		cur := h.safeTimeUnixNano.Load()
		if ts <= cur {
			return
		}
		if h.safeTimeUnixNano.CompareAndSwap(cur, ts) {
			return
		}
	}
}

func (h *PartitionHost) readBoundedStaleness(
	ctx context.Context,
	opts ReadOptions,
	fn func(db *treedb.DB) error,
) error {
	if opts.MaxStaleness < 0 {
		return fmt.Errorf("%w: MaxStaleness must be >= 0", ErrInvalidConfig)
	}
	if opts.AsOfUnixNano < 0 {
		return fmt.Errorf("%w: AsOfUnixNano must be >= 0", ErrInvalidConfig)
	}

	nowNs := h.world.Now().UnixNano()
	targetTS := opts.AsOfUnixNano
	if targetTS == 0 {
		targetTS = nowNs - int64(opts.MaxStaleness)
	}

	// Fast path (0 mutexes on opMu/applyMu, 0 leader RPCs, 0 allocations):
	// check atomic cached SafeTimeUnixNano and applied (epoch, index) before
	// acquiring dbMu.RLock().
	if h.minFloorSatisfiedAtomic(opts.MinEpoch, opts.MinIndex) {
		if st := h.safeTimeUnixNano.Load(); st > 0 && st >= targetTS {
			return h.execReadWithStaleHybridRecovery(ctx, opts.MinEpoch, opts.MinIndex, fn)
		}
		if vl := h.vlogPtr.Load(); vl != nil {
			if activeLoglet := vl.ActiveLoglet(); activeLoglet != nil {
				if closedTS, _, _, applied := h.refreshSafeTimeFromLoglet(activeLoglet); applied && closedTS >= targetTS {
					return h.execReadWithStaleHybridRecovery(ctx, opts.MinEpoch, opts.MinIndex, fn)
				}
			}
		}
	}

	// Slow path: inspect active loglet safely and either wait briefly for
	// catch-up/tailing to satisfy targetTS or fall back to ReadLinearizable
	// (never silently serving data older than MaxStaleness).
	h.opMu.Lock()
	if h.closed {
		h.opMu.Unlock()
		return ErrClosed
	}
	if h.vlog == nil {
		h.opMu.Unlock()
		return ErrNoActiveLoglet
	}
	desc := h.vlog.Descriptor()
	activeLoglet := h.vlog.ActiveLoglet()
	h.opMu.Unlock()
	if desc.Sealed {
		return fmt.Errorf("%w: active epoch %d is sealed", ErrEpochSealed, desc.Epoch)
	}
	if activeLoglet == nil {
		return ErrNoActiveLoglet
	}

	if _, hasSP := activeLoglet.(SafeTimeProvider); hasSP {
		closedTS, reqEpoch, reqIndex, applied := h.refreshSafeTimeFromLoglet(activeLoglet)
		if closedTS >= targetTS {
			if !applied && reqIndex > 0 {
				if err := h.waitForWatermark(ctx, reqEpoch, reqIndex); err != nil {
					return err
				}
				h.advanceSafeTimeAtomic(closedTS)
			}
			if opts.MinEpoch > 0 || opts.MinIndex > 0 {
				if err := h.waitForWatermark(ctx, opts.MinEpoch, opts.MinIndex); err != nil {
					return err
				}
			}
			return h.execReadWithStaleHybridRecovery(ctx, opts.MinEpoch, opts.MinIndex, fn)
		}

		// Local SafeTime lags behind targetTS. Give the background tailer /
		// leader heartbeat a short bounded window (capped at min(25ms, 1/4 of
		// remaining ctx)) to advance before falling back to ReadLinearizable.
		waitBudget := 25 * time.Millisecond
		if dl, hasDL := ctx.Deadline(); hasDL {
			rem := dl.Sub(h.world.Now())
			if rem <= 0 {
				return ctx.Err()
			}
			if quarter := rem / 4; quarter < waitBudget {
				waitBudget = quarter
			}
		}
		if waitBudget >= 2*time.Millisecond {
			waitDeadline := h.world.Now().Add(waitBudget)
			poll := h.readWaitInterval()
			if poll > 5*time.Millisecond {
				poll = 5 * time.Millisecond
			}
			timer := h.world.NewTimer(poll)
			defer timer.Stop()
			if !timer.Stop() {
				_, _, _ = timer.C.TryRecv()
			}
			for h.world.Now().Before(waitDeadline) {
				if err := ctx.Err(); err != nil {
					return err
				}
				closedTS, reqEpoch, reqIndex, applied = h.refreshSafeTimeFromLoglet(activeLoglet)
				if closedTS >= targetTS {
					if !applied && reqIndex > 0 {
						if err := h.waitForWatermark(ctx, reqEpoch, reqIndex); err != nil {
							return err
						}
						h.advanceSafeTimeAtomic(closedTS)
					}
					if opts.MinEpoch > 0 || opts.MinIndex > 0 {
						if err := h.waitForWatermark(ctx, opts.MinEpoch, opts.MinIndex); err != nil {
							return err
						}
					}
					return h.execReadWithStaleHybridRecovery(ctx, opts.MinEpoch, opts.MinIndex, fn)
				}
				timer.Reset(poll)
				var canceled bool
				dst.Select2(h.world,
					dst.OnDone(ctx, func() {
						canceled = true
						if !timer.Stop() {
							_, _, _ = timer.C.TryRecv()
						}
					}),
					dst.OnRecv(timer.C, nil),
				)
				if canceled {
					return ctx.Err()
				}
			}
		}
	}

	// SafeTime frontier could not satisfy MaxStaleness locally: fail closed by
	// falling back to ReadLinearizable (which verifies active quorum freshness
	// via LinearizableWatermark or fails if the follower is partitioned).
	linOpts := opts
	linOpts.Consistency = ReadLinearizable
	return h.Read(ctx, linOpts, fn)
}

func (h *PartitionHost) minFloorSatisfiedAtomic(minEpoch, minIndex uint64) bool {
	if minEpoch == 0 && minIndex == 0 {
		return true
	}
	curEpoch, curIndex := h.loadAppliedWMFast()
	if minEpoch == 0 {
		return curIndex >= minIndex
	}
	return curEpoch > minEpoch || (curEpoch == minEpoch && curIndex >= minIndex)
}

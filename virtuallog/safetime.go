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

type safeTimeSnapshot struct {
	epoch    uint64
	closedTS int64
	reqIndex uint64
}

type logletWaker interface {
	WakeAll()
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
// Unix nanoseconds for the currently active epoch using a lock-free atomic
// load (0 allocs, zero lock contention). A return value T > 0 guarantees that
// this host's local TreeDB state has applied every committed mutation in the
// active epoch with timestamp <= T. Returns 0 when the host is closed, has no
// active epoch, or has not yet observed a safe closed timestamp for the active
// epoch (never leaking SafeTime across epoch transitions).
func (h *PartitionHost) SafeTimeUnixNano() int64 {
	if h == nil || h.closedFlag.Load() {
		return 0
	}
	vl := h.vlogPtr.Load()
	if vl == nil {
		return 0
	}
	activeEpoch := vl.Epoch()
	st := h.safeTimeState.Load()
	if st == nil || st.epoch != activeEpoch {
		return 0
	}
	return st.closedTS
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
// implements SafeTimeProvider) and atomically advances h.safeTimeState for
// activeLoglet.Epoch() ONLY when the host's locally applied watermark covers
// frontier.RequiredApplyIndex on that exact active epoch (never accepting
// stale-epoch frontiers after FollowEpoch / PromoteToPrimary / SwitchLoglet).
func (h *PartitionHost) refreshSafeTimeFromLoglet(activeLoglet Loglet) (closedTS int64, reqEpoch uint64, reqIndex uint64, ok bool) {
	if h == nil || activeLoglet == nil {
		return 0, 0, 0, false
	}
	sp, hasSP := activeLoglet.(SafeTimeProvider)
	if !hasSP {
		return 0, 0, 0, false
	}
	f := sp.SafeTimeFrontier()
	activeEpoch := activeLoglet.Epoch()
	if f.ClosedTimestampUnixNano <= 0 || f.Epoch == 0 || f.Epoch != activeEpoch {
		return 0, f.Epoch, f.RequiredApplyIndex, false
	}
	// Verify the host's active VirtualLog is still on activeEpoch so an old
	// epoch's loglet can never publish SafeTime after an epoch transition.
	if vl := h.vlogPtr.Load(); vl == nil || vl.Epoch() != activeEpoch {
		return 0, f.Epoch, f.RequiredApplyIndex, false
	}
	curEpoch, curIndex := h.loadAppliedWMFast()
	if curEpoch > activeEpoch {
		return 0, f.Epoch, f.RequiredApplyIndex, false
	}
	if (curEpoch == activeEpoch && curIndex >= f.RequiredApplyIndex) ||
		(f.RequiredApplyIndex == 0 && curEpoch <= activeEpoch) {
		h.advanceSafeTimeAtomic(activeEpoch, f.ClosedTimestampUnixNano, f.RequiredApplyIndex)
		return f.ClosedTimestampUnixNano, activeEpoch, f.RequiredApplyIndex, true
	}
	return f.ClosedTimestampUnixNano, activeEpoch, f.RequiredApplyIndex, false
}

func (h *PartitionHost) advanceSafeTimeAtomic(epoch uint64, ts int64, reqIndex uint64) {
	if epoch == 0 || ts <= 0 {
		return
	}
	for {
		cur := h.safeTimeState.Load()
		nextReq := reqIndex
		if cur != nil {
			if epoch < cur.epoch {
				return
			}
			if epoch == cur.epoch {
				if ts < cur.closedTS {
					return
				}
				if nextReq < cur.reqIndex {
					nextReq = cur.reqIndex
				}
				if ts == cur.closedTS && nextReq <= cur.reqIndex {
					return
				}
			}
		}
		next := &safeTimeSnapshot{
			epoch:    epoch,
			closedTS: ts,
			reqIndex: nextReq,
		}
		if h.safeTimeState.CompareAndSwap(cur, next) {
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

	// Short-circuit MaxStaleness == 0 && AsOfUnixNano == 0 directly to
	// ReadLinearizable with zero polling delay.
	if opts.MaxStaleness == 0 && opts.AsOfUnixNano == 0 {
		linOpts := opts
		linOpts.Consistency = ReadLinearizable
		return h.Read(ctx, linOpts, fn)
	}

	nowNs := h.world.Now().UnixNano()
	targetTS := opts.AsOfUnixNano
	explicitAsOf := targetTS > 0
	if !explicitAsOf {
		targetTS = nowNs - int64(opts.MaxStaleness)
	}

	// Fast path (0 mutexes on opMu/applyMu, 0 leader RPCs, 0 allocations):
	// enforce closed & sealed checks atomically, verify active epoch matches
	// cached SafeTime, and pass the merged watermark floor (including reqIndex)
	// so hybrid remounts re-verify full SafeTime coverage.
	if h.closedFlag.Load() {
		return ErrClosed
	}
	if vl := h.vlogPtr.Load(); vl != nil {
		if vl.IsSealed() {
			return fmt.Errorf("%w: active epoch %d is sealed", ErrEpochSealed, vl.Epoch())
		}
		activeEpoch := vl.Epoch()
		if st := h.safeTimeState.Load(); st != nil && st.epoch == activeEpoch && st.closedTS >= targetTS {
			reqEpoch, reqIndex := opts.MinEpoch, opts.MinIndex
			if st.reqIndex > 0 {
				reqEpoch, reqIndex = maxWatermarkFloor(reqEpoch, reqIndex, st.epoch, st.reqIndex)
			}
			if h.minFloorSatisfiedAtomic(reqEpoch, reqIndex) {
				return h.execReadWithStaleHybridRecovery(ctx, reqEpoch, reqIndex, fn)
			}
		}
		if activeLoglet := vl.ActiveLoglet(); activeLoglet != nil {
			if closedTS, fEpoch, fReqIdx, applied := h.refreshSafeTimeFromLoglet(activeLoglet); applied && fEpoch == activeEpoch && closedTS >= targetTS {
				reqEpoch, reqIndex := opts.MinEpoch, opts.MinIndex
				if fReqIdx > 0 {
					reqEpoch, reqIndex = maxWatermarkFloor(reqEpoch, reqIndex, fEpoch, fReqIdx)
				}
				if h.minFloorSatisfiedAtomic(reqEpoch, reqIndex) {
					return h.execReadWithStaleHybridRecovery(ctx, reqEpoch, reqIndex, fn)
				}
			}
		}
	}

	// Slow path: inspect active loglet safely and either wake/wait briefly for
	// catch-up/tailing to satisfy targetTS or fall back to ReadLinearizable
	// when safe (never silently serving stale data or serving future AsOfUnixNano
	// before wall clock reaches AsOfUnixNano).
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
		closedTS, fEpoch, fReqIdx, applied := h.refreshSafeTimeFromLoglet(activeLoglet)
		if closedTS >= targetTS && fEpoch == desc.Epoch {
			return h.finishSafeTimeRead(ctx, opts, closedTS, fEpoch, fReqIdx, applied, fn)
		}

		// Wake quiescent Raft groups so closed-timestamp heartbeats resume on
		// healthy idle partitions instead of stalling on quiescence.
		if waker, ok := activeLoglet.(logletWaker); ok {
			waker.WakeAll()
		}

		// Determine bounded wait window:
		// - For MaxStaleness (or past AsOfUnixNano): cap wait at min(25ms, 1/4
		//   of remaining ctx) before falling back to ReadLinearizable.
		// - For future AsOfUnixNano (> Now): MUST NOT fall back to
		//   ReadLinearizable while Now < AsOfUnixNano; wait until SafeTime >=
		//   AsOfUnixNano, Now >= AsOfUnixNano, or ctx expires.
		waitBudget := 25 * time.Millisecond
		if explicitAsOf && targetTS > h.world.Now().UnixNano() {
			waitBudget = time.Duration(targetTS-h.world.Now().UnixNano()) + 25*time.Millisecond
			if dl, hasDL := ctx.Deadline(); hasDL {
				rem := dl.Sub(h.world.Now())
				if rem <= 0 {
					return ctx.Err()
				}
				if rem < waitBudget {
					waitBudget = rem
				}
			}
		} else if dl, hasDL := ctx.Deadline(); hasDL {
			rem := dl.Sub(h.world.Now())
			if rem <= 0 {
				return ctx.Err()
			}
			if quarter := rem / 4; quarter < waitBudget {
				waitBudget = quarter
			}
		}

		if waitBudget >= time.Millisecond {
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
				if h.closedFlag.Load() {
					return ErrClosed
				}
				if vl := h.vlogPtr.Load(); vl == nil {
					return ErrNoActiveLoglet
				} else if vl.IsSealed() {
					return fmt.Errorf("%w: active epoch %d is sealed", ErrEpochSealed, vl.Epoch())
				} else if vl.Epoch() != desc.Epoch {
					// Epoch transitioned while waiting; restart on new epoch.
					return h.readBoundedStaleness(ctx, opts, fn)
				}
				closedTS, fEpoch, fReqIdx, applied = h.refreshSafeTimeFromLoglet(activeLoglet)
				if closedTS >= targetTS && fEpoch == desc.Epoch {
					return h.finishSafeTimeRead(ctx, opts, closedTS, fEpoch, fReqIdx, applied, fn)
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

	// Never violate explicit future AsOfUnixNano by falling back to
	// ReadLinearizable at an earlier wall time!
	if explicitAsOf && h.world.Now().UnixNano() < targetTS {
		if err := ctx.Err(); err != nil {
			return err
		}
		return fmt.Errorf("%w: AsOfUnixNano %d has not been reached by local clock (%d) or SafeTime",
			context.DeadlineExceeded, targetTS, h.world.Now().UnixNano())
	}

	// SafeTime frontier could not satisfy targetTS locally, and wall time >=
	// targetTS: fail closed by falling back to ReadLinearizable (which verifies
	// active quorum freshness via LinearizableWatermark or fails if partitioned).
	linOpts := opts
	linOpts.Consistency = ReadLinearizable
	return h.Read(ctx, linOpts, fn)
}

func (h *PartitionHost) finishSafeTimeRead(
	ctx context.Context,
	opts ReadOptions,
	closedTS int64,
	fEpoch uint64,
	fReqIdx uint64,
	applied bool,
	fn func(db *treedb.DB) error,
) error {
	if !applied && fReqIdx > 0 {
		if err := h.waitForWatermark(ctx, fEpoch, fReqIdx); err != nil {
			return err
		}
		h.advanceSafeTimeAtomic(fEpoch, closedTS, fReqIdx)
	}
	if opts.MinEpoch > 0 || opts.MinIndex > 0 {
		if err := h.waitForWatermark(ctx, opts.MinEpoch, opts.MinIndex); err != nil {
			return err
		}
	}
	reqEpoch, reqIndex := opts.MinEpoch, opts.MinIndex
	if fReqIdx > 0 {
		reqEpoch, reqIndex = maxWatermarkFloor(reqEpoch, reqIndex, fEpoch, fReqIdx)
	}
	return h.execReadWithStaleHybridRecovery(ctx, reqEpoch, reqIndex, fn)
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

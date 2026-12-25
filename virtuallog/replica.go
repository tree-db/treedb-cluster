package virtuallog

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	treedb "treedb.dev"
	"treedb.dev/objstore"
	"treedb.dev/replication"
)

const (
	defaultReplicaPollInterval = 10 * time.Millisecond
	maxReadWaitPollInterval    = 5 * time.Millisecond
	maxQueuedTailErrors        = 16
	maxReadWatermarkRetries    = 8
)

var errReadWatermarkStale = errors.New("virtuallog: local DB watermark below required read floor")

type partialTransitionKind uint8

const (
	partialTransitionNone partialTransitionKind = iota
	partialTransitionFollow
	partialTransitionPromote
)

// ReplicaOptions configures a read-only warm standby / read replica
// PartitionHost opened via OpenReplicaHost.
type ReplicaOptions struct {
	// PollInterval controls the background tailing cadence. Defaults to 10ms
	// when <= 0.
	PollInterval time.Duration

	// AutoStartTailing starts background Loglet tailing immediately inside
	// OpenReplicaHost after initial catch-up replay completes.
	AutoStartTailing bool

	// OnTailError, when non-nil, is invoked when a background tailing pass
	// encounters a non-context error while the host remains open.
	OnTailError func(err error)
}

// OpenReplicaHost mounts a partition snapshot (or local/empty DB directory when
// cfg.AllowNoSnapshotBackend is true), opens *treedb.DB + StateApplier in
// RoleFollower mode, performs initial catch-up replay from cfg.Loglet, and
// optionally starts background tailing if opts.AutoStartTailing is true.
func OpenReplicaHost(ctx context.Context, cfg PartitionHostConfig, opts ReplicaOptions) (*PartitionHost, error) {
	host, err := openPartitionHost(ctx, cfg, RoleFollower)
	if err != nil {
		return nil, err
	}

	pollInterval := opts.PollInterval
	if pollInterval <= 0 {
		pollInterval = defaultReplicaPollInterval
	}
	host.tailMu.Lock()
	host.tailInterval = pollInterval
	host.onTailError = opts.OnTailError
	host.tailMu.Unlock()

	if opts.AutoStartTailing {
		if err := host.StartTailing(); err != nil {
			_ = host.CloseLocalOnly()
			return nil, err
		}
	}
	return host, nil
}

// StartTailing starts the background Loglet tailing goroutine for a
// RoleFollower PartitionHost. Calling StartTailing when already tailing is an
// idempotent no-op. StartTailing serializes with epoch/role transitions via
// transitionMu so a tailer can never start mid-FollowEpoch or mid-PromoteToPrimary.
func (h *PartitionHost) StartTailing() error {
	h.transitionMu.Lock()
	defer h.transitionMu.Unlock()
	return h.startTailingLocked()
}

// startTailingLocked starts background tailing when the caller already holds
// h.transitionMu (or during single-owner initialization).
func (h *PartitionHost) startTailingLocked() error {
	for {
		h.tailMu.Lock()
		if h.tailRunning {
			h.tailMu.Unlock()
			return nil
		}
		prevDone := h.tailDone
		if prevDone != (dst.Chan[struct{}]{}) {
			if _, _, got := prevDone.TryRecv(); got {
				h.tailDone = dst.Chan[struct{}]{}
			} else {
				h.tailMu.Unlock()
				_, _ = prevDone.Recv()
				continue
			}
		}

		h.opMu.Lock()
		if h.closed {
			h.opMu.Unlock()
			h.tailMu.Unlock()
			return ErrClosed
		}
		if h.role != RoleFollower {
			h.opMu.Unlock()
			h.tailMu.Unlock()
			return fmt.Errorf("%w: background tailing requires RoleFollower", ErrInvalidConfig)
		}
		h.opMu.Unlock()

		interval := h.tailInterval
		if interval <= 0 {
			interval = defaultReplicaPollInterval
		}
		tailCtx, cancel := dst.WithCancel(h.world, context.Background())
		done := dst.MakeChan[struct{}](h.world, 0)
		h.tailCancel = cancel
		h.tailDone = done
		h.tailRunning = true
		gen := h.tailErrGen
		h.tailMu.Unlock()

		h.world.Go(func() { h.runTailLoop(tailCtx, interval, gen, done) })
		return nil
	}
}

// StopTailing cleanly stops the background Loglet tailing goroutine (if
// running) and waits for it to exit without holding opMu.
func (h *PartitionHost) StopTailing() {
	_ = h.stopTailing()
}

func (h *PartitionHost) stopTailing() (wasRunning bool) {
	h.tailMu.Lock()
	wasRunning = h.tailRunning
	cancel := h.tailCancel
	done := h.tailDone
	h.tailRunning = false
	h.tailCancel = nil
	h.tailErrGen++
	clear(h.tailErrQueue)
	h.tailErrQueue = h.tailErrQueue[:0]
	h.tailMu.Unlock()

	if cancel != nil {
		cancel()
	}
	if done != (dst.Chan[struct{}]{}) {
		_, _ = done.Recv()
	}
	return wasRunning
}

func (h *PartitionHost) runTailLoop(ctx context.Context, interval time.Duration, gen uint64, done dst.Chan[struct{}]) {
	defer done.Close()

	ticker := h.world.NewTicker(interval)
	defer ticker.Stop()

	for {
		stopped := false
		dst.Select2(h.world,
			dst.OnDone(ctx, func() { stopped = true }),
			dst.OnRecv(ticker.C, nil),
		)
		if stopped {
			return
		}

		if _, err := h.SyncOnce(ctx); err != nil {
			if ctx.Err() != nil || errors.Is(err, ErrClosed) {
				return
			}
			h.tailMu.Lock()
			cb := h.onTailError
			h.tailMu.Unlock()
			if cb != nil {
				h.dispatchTailError(gen, cb, err)
			}
		}
	}
}

// dispatchTailError delivers background tailing errors asynchronously on a
// bounded, single-worker helper goroutine that is NOT joined by stopTailing or
// Close. Queued errors are tagged with tailErrGen and discarded whenever
// stopTailing or Close retires the tailer so stale errors from a previous epoch
// are never delivered after transition or shutdown.
func (h *PartitionHost) dispatchTailError(gen uint64, cb func(error), err error) {
	if cb == nil || err == nil {
		return
	}
	h.tailMu.Lock()
	if gen != h.tailErrGen {
		h.tailMu.Unlock()
		return
	}
	if len(h.tailErrQueue) < maxQueuedTailErrors {
		h.tailErrQueue = append(h.tailErrQueue, queuedTailError{gen: gen, err: err})
	}
	if h.tailErrActive {
		h.tailMu.Unlock()
		return
	}
	h.tailErrActive = true
	h.tailMu.Unlock()

	h.world.Go(func() {
		for {
			h.tailMu.Lock()
			if len(h.tailErrQueue) == 0 {
				h.tailErrActive = false
				h.tailMu.Unlock()
				return
			}
			next := h.tailErrQueue[0]
			copy(h.tailErrQueue, h.tailErrQueue[1:])
			h.tailErrQueue[len(h.tailErrQueue)-1] = queuedTailError{}
			h.tailErrQueue = h.tailErrQueue[:len(h.tailErrQueue)-1]
			stale := next.gen != h.tailErrGen
			h.tailMu.Unlock()

			if stale {
				continue
			}
			cb(next.err)
		}
	})
}

// SyncOnce pulls committed records above the current local persisted watermark
// from the active Loglet and applies them atomically through StateApplier.
// Network RPCs (Loglet.ReadRange) execute strictly outside opMu so SyncOnce is
// safe to call concurrently with Read and lifecycle operations.
func (h *PartitionHost) SyncOnce(ctx context.Context) (replication.Watermark, error) {
	return h.drainLogletUnlocked(ctx, nil, 0, true)
}

// Read executes fn against a consistent point-in-time view of the host's local
// *treedb.DB at the requested consistency level. Multiple concurrent Read calls
// run in parallel under a shared read lock (dbMu.RLock) that serializes against
// StateApplier mutations and Close so multi-key reads never observe torn writes.
// Because fn executes under dbMu.RLock, fn MUST NOT invoke mutating host
// methods (Propose, Close, FollowEpoch, PromoteToPrimary) or host.Watermark();
// use host.VirtualLog(), host.Role(), host.CurrentETag(), or
// host.Applier().AppliedWatermark(...) if needed inside fn.
//
// Works on both RolePrimary and RoleFollower hosts:
//   - ReadEventual: executes fn immediately against local state.
//   - ReadSession: catches up local state via SyncOnce until the local
//     persisted watermark satisfies (MinEpoch, MinIndex), then executes fn.
//   - ReadLinearizable: verifies the active epoch is unsealed and queries
//     LinearizableWatermarkReader.LinearizableWatermark outside opMu, catches
//     up local state to at least that watermark, and then executes fn.
func (h *PartitionHost) Read(ctx context.Context, opts ReadOptions, fn func(db *treedb.DB) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if fn == nil {
		return fmt.Errorf("%w: read callback is nil", ErrInvalidConfig)
	}

	switch opts.Consistency {
	case ReadEventual:
		return h.execReadWithStaleHybridRecovery(ctx, 0, 0, fn)

	case ReadSession:
		if err := h.waitForWatermark(ctx, opts.MinEpoch, opts.MinIndex); err != nil {
			return err
		}
		return h.execReadWithStaleHybridRecovery(ctx, opts.MinEpoch, opts.MinIndex, fn)

	case ReadBoundedStaleness:
		return h.readBoundedStaleness(ctx, opts, fn)

	case ReadLinearizable:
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

		lwr, ok := activeLoglet.(LinearizableWatermarkReader)
		if !ok {
			return fmt.Errorf("%w: %w: active loglet does not implement LinearizableWatermarkReader", ErrFenced, errors.ErrUnsupported)
		}

		// Blocking linearizable epoch-fenced watermark read strictly outside opMu.
		targetWM, err := lwr.LinearizableWatermark(ctx)
		if err != nil {
			return err
		}
		if targetWM.Epoch == 0 {
			targetWM.Epoch = activeLoglet.Epoch()
		}

		if targetWM.Index > 0 {
			if err := h.waitForWatermark(ctx, targetWM.Epoch, targetWM.Index); err != nil {
				return err
			}
		}
		if opts.MinEpoch > 0 || opts.MinIndex > 0 {
			if err := h.waitForWatermark(ctx, opts.MinEpoch, opts.MinIndex); err != nil {
				return err
			}
		}
		reqEpoch, reqIndex := opts.MinEpoch, opts.MinIndex
		if targetWM.Index > 0 {
			reqEpoch, reqIndex = maxWatermarkFloor(reqEpoch, reqIndex, targetWM.Epoch, targetWM.Index)
		}
		return h.execReadWithStaleHybridRecovery(ctx, reqEpoch, reqIndex, fn)

	default:
		return fmt.Errorf("%w: unsupported read consistency %d", ErrInvalidConfig, opts.Consistency)
	}
}

func (h *PartitionHost) execReadWithStaleHybridRecovery(
	ctx context.Context,
	reqEpoch, reqIndex uint64,
	fn func(db *treedb.DB) error,
) error {
	remounted := false
	for attempt := 0; attempt < maxReadWatermarkRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := h.execReadCallbackAtWatermark(reqEpoch, reqIndex, fn)
		if err == nil {
			return nil
		}
		if errors.Is(err, errReadWatermarkStale) {
			if werr := h.waitForWatermark(ctx, reqEpoch, reqIndex); werr != nil {
				return werr
			}
			continue
		}
		if !remounted && isStaleRemoteReadError(err) &&
			h.Role() == RoleFollower && h.hybridMount && h.backend != nil && strings.TrimSpace(h.prefix) != "" {
			remounted = true
			if recErr := h.recoverStaleHybridRead(ctx, reqEpoch, reqIndex); recErr != nil {
				return fmt.Errorf("%w (hybrid remount recovery failed: %v)", err, recErr)
			}
			continue
		}
		return err
	}
	return fmt.Errorf("virtuallog: read watermark (epoch=%d index=%d) remained below required floor after %d retries", reqEpoch, reqIndex, maxReadWatermarkRetries)
}

func (h *PartitionHost) execReadCallbackAtWatermark(
	reqEpoch, reqIndex uint64,
	fn func(db *treedb.DB) error,
) error {
	h.dbMu.RLock()
	defer h.dbMu.RUnlock()
	if h.dbClosed || h.db == nil {
		return ErrClosed
	}
	if reqEpoch > 0 || reqIndex > 0 {
		if h.applier == nil {
			return ErrClosed
		}
		appliedWM, err := h.applier.AppliedWatermark(h.partitionID)
		if err != nil {
			return err
		}
		if !watermarkAtLeast(appliedWM, reqEpoch, reqIndex) {
			return errReadWatermarkStale
		}
	}
	return fn(h.db)
}

func (h *PartitionHost) waitForWatermark(ctx context.Context, minEpoch, minIndex uint64) error {
	if minEpoch == 0 && minIndex == 0 {
		h.opMu.Lock()
		closed := h.closed
		h.opMu.Unlock()
		if closed {
			return ErrClosed
		}
		return nil
	}

	wm, err := h.Watermark()
	if err != nil {
		return err
	}
	if watermarkAtLeast(wm, minEpoch, minIndex) {
		return nil
	}

	pollWait := h.readWaitInterval()
	timer := h.world.NewTimer(pollWait)
	defer timer.Stop()
	if !timer.Stop() {
		_, _, _ = timer.C.TryRecv()
	}

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		wm, err := h.syncToIndex(ctx, minEpoch, minIndex)
		if err != nil {
			return err
		}
		if watermarkAtLeast(wm, minEpoch, minIndex) {
			return nil
		}

		timer.Reset(pollWait)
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

// syncToIndex atomically inspects local watermark and active Loglet under opMu,
// returning immediately if (targetEpoch, targetIndex) is already satisfied, and
// otherwise bounding catch-up on the active Loglet so ReadSession and
// ReadLinearizable complete promptly even while new writes continue arriving.
func (h *PartitionHost) syncToIndex(ctx context.Context, targetEpoch, targetIndex uint64) (replication.Watermark, error) {
	h.opMu.Lock()
	if h.closed {
		h.opMu.Unlock()
		return replication.Watermark{}, ErrClosed
	}
	curWM := h.appliedWM
	if watermarkAtLeast(curWM, targetEpoch, targetIndex) {
		h.opMu.Unlock()
		return curWM, nil
	}
	if h.vlog == nil {
		h.opMu.Unlock()
		return curWM, ErrNoActiveLoglet
	}
	activeLoglet := h.vlog.ActiveLoglet()
	if activeLoglet == nil {
		h.opMu.Unlock()
		return curWM, ErrNoActiveLoglet
	}
	activeEpoch := activeLoglet.Epoch()
	var maxIdx uint64
	needRealBoundary := false
	if targetEpoch > 0 && activeEpoch > targetEpoch {
		// Active loglet has already advanced past targetEpoch, but sparse Raft
		// indices mean its first command can have index > 1 (skipping conf/no-op
		// entries). Capture a real finite committed watermark outside opMu so we
		// neither reject sparse first commands nor drain an unbounded busy tail.
		needRealBoundary = true
	} else if targetIndex > 0 && (targetEpoch == 0 || activeEpoch == targetEpoch) {
		maxIdx = targetIndex
	}
	h.opMu.Unlock()

	if needRealBoundary {
		wm, err := activeLoglet.Watermark(ctx)
		if err != nil {
			return replication.Watermark{}, err
		}
		if wm.Index == 0 {
			return curWM, nil
		}
		maxIdx = wm.Index
	}

	return h.drainLogletUnlocked(ctx, activeLoglet, maxIdx, true)
}

func (h *PartitionHost) readWaitInterval() time.Duration {
	h.tailMu.Lock()
	interval := h.tailInterval
	h.tailMu.Unlock()
	if interval <= 0 || interval > maxReadWaitPollInterval {
		return maxReadWaitPollInterval
	}
	return interval
}

func watermarkAtLeast(wm replication.Watermark, minEpoch, minIndex uint64) bool {
	if minEpoch == 0 {
		return wm.Index >= minIndex
	}
	return wm.Epoch > minEpoch || (wm.Epoch == minEpoch && wm.Index >= minIndex)
}

// FollowEpoch transitions a RoleFollower PartitionHost from its current epoch
// Loglet to nextEpochLoglet (with nextEpochLoglet.Epoch() > oldLoglet.Epoch())
// while remaining RoleFollower. Background tailing is stopped cleanly outside
// opMu during the transition and restarted afterward if it was previously active.
//
// Safety: FollowEpoch verifies that oldLoglet is sealed/fenced before draining
// and rebinding to nextEpochLoglet so committed tail records cannot continue
// arriving on the old epoch after transition. Initial catch-up records from
// nextEpochLoglet are fetched and validated before mutating local state; if a
// partial apply failure occurs mid-batch, h.vlog is bound to nextEpochLoglet
// and marked resumable so retrying FollowEpoch(ctx, nextEpochLoglet) completes
// cleanly. FollowEpoch does NOT close oldLoglet; the caller owns closing
// retired Loglets once all peers have drained them.
func (h *PartitionHost) FollowEpoch(ctx context.Context, nextEpochLoglet Loglet) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if nextEpochLoglet == nil {
		return fmt.Errorf("%w: nextEpochLoglet is nil", ErrNoActiveLoglet)
	}
	if nextEpochLoglet.Epoch() == 0 {
		return fmt.Errorf("%w: nextEpochLoglet epoch must be >= 1", ErrInvalidConfig)
	}
	if err := validateLogletPartition(nextEpochLoglet, h.partitionID); err != nil {
		return err
	}

	h.transitionMu.Lock()
	defer h.transitionMu.Unlock()

	// Stop background tailing strictly outside opMu.
	wasTailing := h.stopTailing()
	if wasTailing {
		defer func() {
			_ = h.startTailingLocked()
		}()
	}

	h.opMu.Lock()
	if h.closed {
		h.opMu.Unlock()
		return ErrClosed
	}
	if h.role != RoleFollower {
		h.opMu.Unlock()
		return fmt.Errorf("%w: FollowEpoch requires RoleFollower", ErrInvalidConfig)
	}
	if h.vlog == nil {
		h.opMu.Unlock()
		return ErrNoActiveLoglet
	}
	oldLoglet := h.vlog.ActiveLoglet()
	if oldLoglet == nil {
		h.opMu.Unlock()
		return ErrNoActiveLoglet
	}
	oldDesc := h.vlog.Descriptor()
	oldEpoch := oldLoglet.Epoch()
	resumingSameSuccessor := h.partialTransition == partialTransitionFollow && oldLoglet == nextEpochLoglet
	if !resumingSameSuccessor {
		if nextEpochLoglet.Epoch() <= oldEpoch {
			h.opMu.Unlock()
			return fmt.Errorf("%w: next epoch %d <= current epoch %d", ErrStaleEpoch, nextEpochLoglet.Epoch(), oldEpoch)
		}
		if nextEpochLoglet.Epoch() != oldEpoch+1 {
			h.opMu.Unlock()
			return fmt.Errorf("%w: next epoch %d != expected consecutive epoch %d", ErrInvalidConfig, nextEpochLoglet.Epoch(), oldEpoch+1)
		}
	}
	appliedWM := h.appliedWM
	h.opMu.Unlock()

	if !resumingSameSuccessor {
		// Require oldLoglet to be sealed/fenced before draining and rebinding so
		// the old primary cannot commit additional records on oldEpoch after
		// this follower transitions away.
		if lwr, ok := oldLoglet.(LinearizableWatermarkReader); ok {
			_, lerr := lwr.LinearizableWatermark(ctx)
			switch {
			case lerr == nil:
				return fmt.Errorf("%w: cannot FollowEpoch while epoch %d is still unsealed", ErrInvalidConfig, oldEpoch)
			case errors.Is(lerr, ErrEpochSealed) || errors.Is(lerr, ErrFenced):
				// Old epoch is sealed/fenced; safe to drain its final committed tail.
			default:
				return fmt.Errorf("virtuallog: verify epoch %d is sealed before FollowEpoch: %w", oldEpoch, lerr)
			}
		} else if !oldDesc.Sealed {
			return fmt.Errorf("%w: cannot FollowEpoch from unsealed epoch %d without LinearizableWatermarkReader", ErrInvalidConfig, oldEpoch)
		}

		// Drain remaining committed records from oldLoglet strictly outside opMu
		// and verify the drain reached oldLoglet's committed command watermark.
		oldWM, err := oldLoglet.Watermark(ctx)
		if err != nil {
			return fmt.Errorf("virtuallog: read watermark for epoch %d: %w", oldEpoch, err)
		}
		drainedWM, err := h.drainLogletUnlocked(ctx, oldLoglet, oldWM.Index, false)
		if err != nil {
			return fmt.Errorf("virtuallog: drain epoch %d before following epoch %d: %w", oldEpoch, nextEpochLoglet.Epoch(), err)
		}
		if oldWM.Index > 0 && !watermarkAtLeast(drainedWM, oldEpoch, oldWM.Index) {
			return fmt.Errorf("virtuallog: incomplete drain of epoch %d before following epoch %d: applied watermark %+v < target index %d", oldEpoch, nextEpochLoglet.Epoch(), drainedWM, oldWM.Index)
		}
		appliedWM = drainedWM
	}

	// Pre-fetch and validate any unapplied committed records from nextEpochLoglet
	// before mutating host state so a transient ReadRange error leaves the host
	// cleanly retryable.
	fromNextIdx := uint64(1)
	if appliedWM.Epoch == nextEpochLoglet.Epoch() {
		fromNextIdx = appliedWM.Index + 1
	}
	nextEnvs, err := h.fetchLogletEnvelopes(ctx, nextEpochLoglet, fromNextIdx)
	if err != nil {
		return fmt.Errorf("virtuallog: catch up epoch %d: %w", nextEpochLoglet.Epoch(), err)
	}

	h.appendMu.Lock()
	h.applyMu.Lock()
	unlockPhase3 := func() {
		h.applyMu.Unlock()
		h.appendMu.Unlock()
	}

	h.opMu.Lock()
	if h.closed {
		h.opMu.Unlock()
		unlockPhase3()
		return ErrClosed
	}
	if h.role != RoleFollower {
		h.opMu.Unlock()
		unlockPhase3()
		return fmt.Errorf("%w: FollowEpoch requires RoleFollower", ErrInvalidConfig)
	}
	if h.vlog == nil {
		h.opMu.Unlock()
		unlockPhase3()
		return ErrNoActiveLoglet
	}
	if h.vlog.ActiveLoglet() != oldLoglet {
		curEpoch := h.vlog.Epoch()
		h.opMu.Unlock()
		unlockPhase3()
		return fmt.Errorf("%w: active loglet changed during FollowEpoch from epoch %d to %d", ErrFenced, oldEpoch, curEpoch)
	}
	var nextVlog *VirtualLog
	if resumingSameSuccessor {
		nextVlog = h.vlog
	} else {
		curEpoch := h.vlog.Epoch()
		if nextEpochLoglet.Epoch() <= curEpoch {
			h.opMu.Unlock()
			unlockPhase3()
			return fmt.Errorf("%w: next epoch %d <= current epoch %d", ErrStaleEpoch, nextEpochLoglet.Epoch(), curEpoch)
		}
		if nextEpochLoglet.Epoch() != curEpoch+1 {
			h.opMu.Unlock()
			unlockPhase3()
			return fmt.Errorf("%w: next epoch %d != expected consecutive epoch %d", ErrInvalidConfig, nextEpochLoglet.Epoch(), curEpoch+1)
		}
		nextVlog, err = NewVirtualLog(h.partitionID, h.ownerID, nextEpochLoglet, h.expectedETag)
		if err != nil {
			h.opMu.Unlock()
			unlockPhase3()
			return err
		}
	}
	h.opMu.Unlock()

	appliedAnyNext, applyErr := h.applyPreFetchedEnvelopesUnderApplyMu(ctx, nextEnvs, nextEpochLoglet.Epoch())

	h.opMu.Lock()
	if applyErr != nil {
		if appliedAnyNext && !resumingSameSuccessor && !h.closed {
			// At least one record from nextEpoch was durably applied to TreeDB;
			// bind h.vlog to nextVlog and mark partialTransitionFollow so a
			// FollowEpoch retry resumes cleanly on nextEpochLoglet without
			// allowing PromoteToPrimary to bypass fencing.
			h.vlog = nextVlog
			h.vlogPtr.Store(nextVlog)
			h.partialTransition = partialTransitionFollow
		}
		h.opMu.Unlock()
		unlockPhase3()
		return fmt.Errorf("virtuallog: apply epoch %d catch-up records: %w", nextEpochLoglet.Epoch(), applyErr)
	}
	if h.closed {
		h.opMu.Unlock()
		unlockPhase3()
		return ErrClosed
	}
	h.vlog = nextVlog
	h.vlogPtr.Store(nextVlog)
	h.partialTransition = partialTransitionNone
	h.opMu.Unlock()
	unlockPhase3()

	return nil
}

// PromoteToPrimary promotes a RoleFollower warm standby to a writable
// RolePrimary on nextEpochLoglet with zero snapshot archive download.
//
// Mandatory linearizability fence: PromoteToPrimary calls oldLoglet.Seal(ctx)
// (treating already-sealed / ErrEpochSealed idempotently) BEFORE draining
// oldLoglet to its sealed watermark, preventing a partitioned old primary from
// committing additional writes at the previous epoch. On snapshot-backed hosts,
// PromoteToPrimary then refreshes the current manifest pointer ETag (a single
// lightweight metadata read — zero snapshot archive/object download), verifying
// the remote manifest is covered by the drained state and failing closed with
// ErrFenced if a newer epoch/index already published ahead of it. On
// TierColdS3CAS, this requires oldLoglet to be seal-capable (non-ReadOnly) or
// already sealed; a ReadOnly handle on an unsealed epoch fails closed with
// ErrFenced.
//
// Snapshot-free failover durability note: because PromoteToPrimary intentionally
// avoids exporting a synchronous snapshot on the critical failover path, callers
// and control-planes must retain sealed prior epochs for cold recovery until
// the promoted primary publishes its next CheckpointCut (or call CheckpointCut
// immediately after promotion when single-epoch cold boot is required).
//
// Initial catch-up records from nextEpochLoglet are fetched (bounded by a
// captured Watermark snapshot) and validated before publishing RolePrimary so
// transient ReadRange failures remain cleanly retryable; if a partial apply
// failure occurs mid-batch, h.vlog is bound to nextEpochLoglet (staying
// RoleFollower with partialTransitionPromote) so retrying PromoteToPrimary
// completes cleanly. PromoteToPrimary does NOT close oldLoglet; the caller owns
// closing retired Loglets once all replicas have drained them.
func (h *PartitionHost) PromoteToPrimary(ctx context.Context, nextEpochLoglet Loglet) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if nextEpochLoglet == nil {
		return fmt.Errorf("%w: nextEpochLoglet is nil", ErrNoActiveLoglet)
	}
	if nextEpochLoglet.Epoch() == 0 {
		return fmt.Errorf("%w: nextEpochLoglet epoch must be >= 1", ErrInvalidConfig)
	}
	if err := validateLogletPartition(nextEpochLoglet, h.partitionID); err != nil {
		return err
	}
	if ro, ok := nextEpochLoglet.(ReadOnlyProvider); ok && ro.IsReadOnly() {
		return fmt.Errorf("%w: nextEpochLoglet is read-only", ErrInvalidConfig)
	}

	h.transitionMu.Lock()
	defer h.transitionMu.Unlock()

	// Stop background tailing strictly outside opMu.
	wasTailing := h.stopTailing()
	promoted := false
	defer func() {
		if wasTailing && !promoted {
			_ = h.startTailingLocked()
		}
	}()

	h.opMu.Lock()
	if h.closed {
		h.opMu.Unlock()
		return ErrClosed
	}
	if h.role != RoleFollower {
		h.opMu.Unlock()
		return fmt.Errorf("%w: PromoteToPrimary requires RoleFollower", ErrInvalidConfig)
	}
	if h.vlog == nil {
		h.opMu.Unlock()
		return ErrNoActiveLoglet
	}
	oldLoglet := h.vlog.ActiveLoglet()
	if oldLoglet == nil {
		h.opMu.Unlock()
		return ErrNoActiveLoglet
	}
	oldEpoch := oldLoglet.Epoch()
	resumingSameSuccessor := h.partialTransition == partialTransitionPromote && oldLoglet == nextEpochLoglet
	if !resumingSameSuccessor {
		if nextEpochLoglet.Epoch() <= oldEpoch {
			h.opMu.Unlock()
			return fmt.Errorf("%w: next epoch %d <= current epoch %d", ErrStaleEpoch, nextEpochLoglet.Epoch(), oldEpoch)
		}
		if nextEpochLoglet.Epoch() != oldEpoch+1 {
			h.opMu.Unlock()
			return fmt.Errorf("%w: next epoch %d != expected consecutive epoch %d", ErrInvalidConfig, nextEpochLoglet.Epoch(), oldEpoch+1)
		}
	}
	appliedWM := h.appliedWM
	refreshedETag := h.expectedETag
	h.opMu.Unlock()

	if !resumingSameSuccessor {
		// Mandatory linearizability fence: seal oldLoglet BEFORE draining it.
		// If oldLoglet.Seal returns ErrFenced (e.g., because the caller opened
		// an S3CAS successor Loglet at E+1 before calling PromoteToPrimary),
		// verify BOTH that oldLoglet is truly fenced/sealed remotely AND that
		// nextEpochLoglet is currently the authoritative active epoch before
		// draining oldLoglet's archived sealed tail.
		sealedIdx, sealErr := oldLoglet.Seal(ctx)
		if sealErr != nil && !errors.Is(sealErr, ErrEpochSealed) {
			if !errors.Is(sealErr, ErrFenced) {
				return fmt.Errorf("virtuallog: seal epoch %d before promotion: %w", oldEpoch, sealErr)
			}
			if err := verifyFencedOldAndActiveNext(ctx, oldLoglet, nextEpochLoglet, oldEpoch, sealErr); err != nil {
				return err
			}
		}

		sealedWM, err := oldLoglet.Watermark(ctx)
		if err != nil {
			return fmt.Errorf("virtuallog: read sealed watermark for epoch %d: %w", oldEpoch, err)
		}
		targetIdx := sealedWM.Index
		if sealedIdx > targetIdx {
			targetIdx = sealedIdx
		}

		drainedWM, err := h.drainLogletUnlocked(ctx, oldLoglet, targetIdx, false)
		if err != nil {
			return fmt.Errorf("virtuallog: drain sealed epoch %d before promotion: %w", oldEpoch, err)
		}
		if targetIdx > 0 && !watermarkAtLeast(drainedWM, oldEpoch, targetIdx) {
			return fmt.Errorf("virtuallog: incomplete drain of sealed epoch %d before promotion: applied watermark %+v < sealed index %d", oldEpoch, drainedWM, targetIdx)
		}
		appliedWM = drainedWM

		// Refresh snapshot manifest ETag fence on snapshot-backed hosts after
		// sealing and draining oldEpoch so subsequent CheckpointCut/SwitchLoglet
		// calls succeed cleanly even if the old primary published a newer cut
		// after this warm standby originally mounted.
		if h.backend != nil {
			refreshedETag, err = h.refreshManifestETag(ctx, oldEpoch, drainedWM)
			if err != nil {
				return err
			}
		}
	}

	// Always verify successor is active and unsealed before publishing RolePrimary.
	if err := verifySuccessorActive(ctx, nextEpochLoglet); err != nil {
		return err
	}

	// Pre-fetch and validate any unapplied committed records from nextEpochLoglet
	// before publishing RolePrimary so transient ReadRange failures remain
	// cleanly retryable.
	fromNextIdx := uint64(1)
	if appliedWM.Epoch == nextEpochLoglet.Epoch() {
		fromNextIdx = appliedWM.Index + 1
	}
	nextEnvs, err := h.fetchLogletEnvelopes(ctx, nextEpochLoglet, fromNextIdx)
	if err != nil {
		return fmt.Errorf("virtuallog: catch up epoch %d before promotion: %w", nextEpochLoglet.Epoch(), err)
	}

	h.appendMu.Lock()
	h.applyMu.Lock()
	unlockPhase3 := func() {
		h.applyMu.Unlock()
		h.appendMu.Unlock()
	}

	h.opMu.Lock()
	if h.closed {
		h.opMu.Unlock()
		unlockPhase3()
		return ErrClosed
	}
	if h.role != RoleFollower {
		h.opMu.Unlock()
		unlockPhase3()
		return fmt.Errorf("%w: PromoteToPrimary requires RoleFollower", ErrInvalidConfig)
	}
	if h.vlog == nil {
		h.opMu.Unlock()
		unlockPhase3()
		return ErrNoActiveLoglet
	}
	if h.vlog.ActiveLoglet() != oldLoglet {
		curEpoch := h.vlog.Epoch()
		h.opMu.Unlock()
		unlockPhase3()
		return fmt.Errorf("%w: active loglet changed during promotion from epoch %d to %d", ErrFenced, oldEpoch, curEpoch)
	}
	var nextVlog *VirtualLog
	if resumingSameSuccessor {
		nextVlog = h.vlog
		if nextVlog.Descriptor().Sealed {
			h.opMu.Unlock()
			unlockPhase3()
			return fmt.Errorf("%w: successor epoch %d descriptor is sealed", ErrEpochSealed, nextEpochLoglet.Epoch())
		}
	} else {
		curEpoch := h.vlog.Epoch()
		if nextEpochLoglet.Epoch() <= curEpoch {
			h.opMu.Unlock()
			unlockPhase3()
			return fmt.Errorf("%w: next epoch %d <= current epoch %d", ErrStaleEpoch, nextEpochLoglet.Epoch(), curEpoch)
		}
		if nextEpochLoglet.Epoch() != curEpoch+1 {
			h.opMu.Unlock()
			unlockPhase3()
			return fmt.Errorf("%w: next epoch %d != expected consecutive epoch %d", ErrInvalidConfig, nextEpochLoglet.Epoch(), curEpoch+1)
		}
		nextVlog, err = NewVirtualLog(h.partitionID, h.ownerID, nextEpochLoglet, refreshedETag)
		if err != nil {
			h.opMu.Unlock()
			unlockPhase3()
			return err
		}
	}
	h.opMu.Unlock()

	appliedAnyNext, applyErr := h.applyPreFetchedEnvelopesUnderApplyMu(ctx, nextEnvs, nextEpochLoglet.Epoch())

	h.opMu.Lock()
	if applyErr != nil {
		if appliedAnyNext && !resumingSameSuccessor && !h.closed {
			// At least one record from nextEpoch was durably applied to TreeDB;
			// persist refreshed ETag and bind h.vlog to nextVlog (keeping
			// RoleFollower with partialTransitionPromote) so retrying
			// PromoteToPrimary resumes cleanly.
			h.expectedETag = refreshedETag
			etagCopy := refreshedETag
			h.etagPtr.Store(&etagCopy)
			h.vlog = nextVlog
			h.vlogPtr.Store(nextVlog)
			h.partialTransition = partialTransitionPromote
		}
		h.opMu.Unlock()
		unlockPhase3()
		return fmt.Errorf("virtuallog: apply epoch %d catch-up records: %w", nextEpochLoglet.Epoch(), applyErr)
	}
	if h.closed {
		h.opMu.Unlock()
		unlockPhase3()
		return ErrClosed
	}
	if !resumingSameSuccessor {
		h.expectedETag = refreshedETag
		etagCopy := refreshedETag
		h.etagPtr.Store(&etagCopy)
	}
	h.vlog = nextVlog
	h.vlogPtr.Store(nextVlog)
	h.partialTransition = partialTransitionNone
	h.role = RolePrimary
	h.roleCode.Store(roleToCode(RolePrimary))
	h.steppedDown = false
	h.leaderHint = ""
	h.leaderNodeID = 0
	h.opMu.Unlock()
	unlockPhase3()

	promoted = true
	return nil
}

// PromoteToPrimaryWithFactory promotes a RoleFollower warm standby to a
// writable RolePrimary by sealing and draining the current epoch FIRST,
// refreshing the snapshot manifest ETag, and THEN invoking openNext(ctx) to
// construct the writable successor Loglet.
//
// This seal-before-claim ordering is preferred for TierColdS3CAS (where
// opening Epoch E+1 atomically claims the shared epoch_manifest.json).
func (h *PartitionHost) PromoteToPrimaryWithFactory(ctx context.Context, openNext func(ctx context.Context) (Loglet, error)) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if openNext == nil {
		return fmt.Errorf("%w: openNext factory is nil", ErrInvalidConfig)
	}

	h.transitionMu.Lock()
	defer h.transitionMu.Unlock()

	wasTailing := h.stopTailing()
	promoted := false
	defer func() {
		if wasTailing && !promoted {
			_ = h.startTailingLocked()
		}
	}()

	h.opMu.Lock()
	if h.closed {
		h.opMu.Unlock()
		return ErrClosed
	}
	if h.role != RoleFollower {
		h.opMu.Unlock()
		return fmt.Errorf("%w: PromoteToPrimaryWithFactory requires RoleFollower", ErrInvalidConfig)
	}
	if h.vlog == nil {
		h.opMu.Unlock()
		return ErrNoActiveLoglet
	}
	oldLoglet := h.vlog.ActiveLoglet()
	if oldLoglet == nil {
		h.opMu.Unlock()
		return ErrNoActiveLoglet
	}
	oldEpoch := oldLoglet.Epoch()
	resumingSameSuccessor := h.partialTransition == partialTransitionPromote
	appliedWM := h.appliedWM
	refreshedETag := h.expectedETag
	h.opMu.Unlock()

	var (
		nextEpochLoglet Loglet
		bound           bool
	)
	if resumingSameSuccessor {
		// Resume an already-bound successor from a prior partial apply failure
		// without re-sealing or invoking openNext again.
		nextEpochLoglet = oldLoglet
		bound = true
	} else {
		// Phase 1: Seal oldLoglet BEFORE constructing the successor epoch.
		sealedIdx, sealErr := oldLoglet.Seal(ctx)
		if sealErr != nil && !errors.Is(sealErr, ErrEpochSealed) {
			return fmt.Errorf("virtuallog: seal epoch %d before promotion: %w", oldEpoch, sealErr)
		}

		sealedWM, err := oldLoglet.Watermark(ctx)
		if err != nil {
			return fmt.Errorf("virtuallog: read sealed watermark for epoch %d: %w", oldEpoch, err)
		}
		targetIdx := sealedWM.Index
		if sealedIdx > targetIdx {
			targetIdx = sealedIdx
		}

		drainedWM, err := h.drainLogletUnlocked(ctx, oldLoglet, targetIdx, false)
		if err != nil {
			return fmt.Errorf("virtuallog: drain sealed epoch %d before promotion: %w", oldEpoch, err)
		}
		if targetIdx > 0 && !watermarkAtLeast(drainedWM, oldEpoch, targetIdx) {
			return fmt.Errorf("virtuallog: incomplete drain of sealed epoch %d before promotion: applied watermark %+v < sealed index %d", oldEpoch, drainedWM, targetIdx)
		}
		appliedWM = drainedWM

		if h.backend != nil {
			refreshedETag, err = h.refreshManifestETag(ctx, oldEpoch, drainedWM)
			if err != nil {
				return err
			}
		}

		// Phase 2: Construct and validate the writable successor Loglet AFTER sealing.
		nextEpochLoglet, err = openNext(ctx)
		if err != nil {
			return fmt.Errorf("virtuallog: open successor loglet after sealing epoch %d: %w", oldEpoch, err)
		}
		if nextEpochLoglet == nil {
			return fmt.Errorf("%w: openNext returned nil loglet", ErrNoActiveLoglet)
		}
		// Reject aliasing the currently attached oldLoglet BEFORE registering
		// cleanup so a buggy factory never causes us to close the attached handle.
		if nextEpochLoglet == oldLoglet {
			return fmt.Errorf("%w: openNext returned currently attached epoch %d loglet", ErrStaleEpoch, oldEpoch)
		}
		// Ensure an unbound factory-constructed Loglet is always closed on any
		// failure before it is attached to h.vlog.
		defer func() {
			if !bound && nextEpochLoglet != nil {
				_ = nextEpochLoglet.Close()
			}
		}()

		if nextEpochLoglet.Epoch() == 0 {
			return fmt.Errorf("%w: nextEpochLoglet epoch must be >= 1", ErrInvalidConfig)
		}
		if nextEpochLoglet.Epoch() <= oldEpoch {
			return fmt.Errorf("%w: next epoch %d <= current epoch %d", ErrStaleEpoch, nextEpochLoglet.Epoch(), oldEpoch)
		}
		if nextEpochLoglet.Epoch() != oldEpoch+1 {
			return fmt.Errorf("%w: next epoch %d != expected consecutive epoch %d", ErrInvalidConfig, nextEpochLoglet.Epoch(), oldEpoch+1)
		}
		if err := validateLogletPartition(nextEpochLoglet, h.partitionID); err != nil {
			return err
		}
		if ro, ok := nextEpochLoglet.(ReadOnlyProvider); ok && ro.IsReadOnly() {
			return fmt.Errorf("%w: nextEpochLoglet is read-only", ErrInvalidConfig)
		}
	}

	// Always verify successor is active and unsealed before publishing RolePrimary.
	if err := verifySuccessorActive(ctx, nextEpochLoglet); err != nil {
		return err
	}

	fromNextIdx := uint64(1)
	if appliedWM.Epoch == nextEpochLoglet.Epoch() {
		fromNextIdx = appliedWM.Index + 1
	}
	nextEnvs, err := h.fetchLogletEnvelopes(ctx, nextEpochLoglet, fromNextIdx)
	if err != nil {
		return fmt.Errorf("virtuallog: catch up epoch %d before promotion: %w", nextEpochLoglet.Epoch(), err)
	}

	// Phase 3: Atomically apply initial successor catch-up and publish RolePrimary.
	h.appendMu.Lock()
	h.applyMu.Lock()
	unlockPhase3 := func() {
		h.applyMu.Unlock()
		h.appendMu.Unlock()
	}

	h.opMu.Lock()
	if h.closed {
		h.opMu.Unlock()
		unlockPhase3()
		return ErrClosed
	}
	if h.role != RoleFollower {
		h.opMu.Unlock()
		unlockPhase3()
		return fmt.Errorf("%w: PromoteToPrimaryWithFactory requires RoleFollower", ErrInvalidConfig)
	}
	if h.vlog == nil {
		h.opMu.Unlock()
		unlockPhase3()
		return ErrNoActiveLoglet
	}
	if h.vlog.ActiveLoglet() != oldLoglet {
		curEpoch := h.vlog.Epoch()
		h.opMu.Unlock()
		unlockPhase3()
		return fmt.Errorf("%w: active loglet changed during promotion from epoch %d to %d", ErrFenced, oldEpoch, curEpoch)
	}
	var nextVlog *VirtualLog
	if resumingSameSuccessor {
		nextVlog = h.vlog
		if nextVlog.Descriptor().Sealed {
			h.opMu.Unlock()
			unlockPhase3()
			return fmt.Errorf("%w: successor epoch %d descriptor is sealed", ErrEpochSealed, nextEpochLoglet.Epoch())
		}
	} else {
		curEpoch := h.vlog.Epoch()
		if nextEpochLoglet.Epoch() <= curEpoch {
			h.opMu.Unlock()
			unlockPhase3()
			return fmt.Errorf("%w: next epoch %d <= current epoch %d", ErrStaleEpoch, nextEpochLoglet.Epoch(), curEpoch)
		}
		if nextEpochLoglet.Epoch() != curEpoch+1 {
			h.opMu.Unlock()
			unlockPhase3()
			return fmt.Errorf("%w: next epoch %d != expected consecutive epoch %d", ErrInvalidConfig, nextEpochLoglet.Epoch(), curEpoch+1)
		}
		nextVlog, err = NewVirtualLog(h.partitionID, h.ownerID, nextEpochLoglet, refreshedETag)
		if err != nil {
			h.opMu.Unlock()
			unlockPhase3()
			return err
		}
	}
	h.opMu.Unlock()

	appliedAnyNext, applyErr := h.applyPreFetchedEnvelopesUnderApplyMu(ctx, nextEnvs, nextEpochLoglet.Epoch())

	h.opMu.Lock()
	if applyErr != nil {
		if appliedAnyNext && !resumingSameSuccessor && !h.closed {
			h.expectedETag = refreshedETag
			etagCopy := refreshedETag
			h.etagPtr.Store(&etagCopy)
			h.vlog = nextVlog
			h.vlogPtr.Store(nextVlog)
			h.partialTransition = partialTransitionPromote
			bound = true
		}
		h.opMu.Unlock()
		unlockPhase3()
		return fmt.Errorf("virtuallog: apply epoch %d catch-up records: %w", nextEpochLoglet.Epoch(), applyErr)
	}
	if h.closed {
		h.opMu.Unlock()
		unlockPhase3()
		return ErrClosed
	}
	if !resumingSameSuccessor {
		h.expectedETag = refreshedETag
		etagCopy := refreshedETag
		h.etagPtr.Store(&etagCopy)
	}
	h.vlog = nextVlog
	h.vlogPtr.Store(nextVlog)
	h.partialTransition = partialTransitionNone
	bound = true
	h.role = RolePrimary
	h.roleCode.Store(roleToCode(RolePrimary))
	h.steppedDown = false
	h.leaderHint = ""
	h.leaderNodeID = 0
	h.opMu.Unlock()
	unlockPhase3()

	promoted = true
	return nil
}

func verifySuccessorActive(ctx context.Context, nextEpochLoglet Loglet) error {
	if we, ok := nextEpochLoglet.(WriteEligibleProvider); ok && !we.IsWriteEligible() {
		return fmt.Errorf("virtuallog: successor epoch %d handle is not write-eligible: %w", nextEpochLoglet.Epoch(), ErrFenced)
	}
	if lwr, ok := nextEpochLoglet.(LinearizableWatermarkReader); ok {
		if _, err := lwr.LinearizableWatermark(ctx); err != nil {
			return fmt.Errorf("virtuallog: successor epoch %d is not active: %w", nextEpochLoglet.Epoch(), err)
		}
	}
	return nil
}

// verifyFencedOldAndActiveNext validates the pre-opened successor promotion
// path when oldLoglet.Seal returned ErrFenced (e.g., s3cas.Open(E+1) already
// rolled epoch_manifest.json before PromoteToPrimary was invoked). It fails
// closed unless BOTH:
//  1. oldLoglet is genuinely fenced/sealed remotely (rejecting a ReadOnly
//     handle on a still-active unsealed old epoch), AND
//  2. nextEpochLoglet is currently the authoritative active epoch (rejecting a
//     stale nextEpochLoglet already superseded by E+2).
func verifyFencedOldAndActiveNext(
	ctx context.Context,
	oldLoglet Loglet,
	nextEpochLoglet Loglet,
	oldEpoch uint64,
	sealErr error,
) error {
	oldLWR, ok := oldLoglet.(LinearizableWatermarkReader)
	if !ok {
		return fmt.Errorf("virtuallog: seal epoch %d before promotion: %w", oldEpoch, sealErr)
	}
	if _, err := oldLWR.LinearizableWatermark(ctx); err == nil {
		// oldLoglet is STILL active and unsealed remotely (e.g., Seal returned
		// ErrFenced only because oldLoglet is a ReadOnly handle). Fail closed!
		return fmt.Errorf("virtuallog: seal epoch %d before promotion (old epoch still active): %w", oldEpoch, sealErr)
	} else if !errors.Is(err, ErrEpochSealed) && !errors.Is(err, ErrFenced) {
		return fmt.Errorf("virtuallog: verify fenced epoch %d before promotion: %w", oldEpoch, err)
	}

	nextLWR, ok := nextEpochLoglet.(LinearizableWatermarkReader)
	if !ok {
		return fmt.Errorf("virtuallog: cannot verify active successor epoch %d after fenced seal of epoch %d: %w", nextEpochLoglet.Epoch(), oldEpoch, sealErr)
	}
	if _, err := nextLWR.LinearizableWatermark(ctx); err != nil {
		return fmt.Errorf("virtuallog: successor epoch %d is not active after fenced seal of epoch %d: %w", nextEpochLoglet.Epoch(), oldEpoch, err)
	}
	return nil
}

// refreshManifestETag atomically reads the current published
// <prefix>/manifest.json and its ETag via objstore.GetWithETagBackend (a single
// tiny pointer read — zero snapshot archive/object download) after oldLoglet
// has been sealed and drained to finalWM. It fails closed if a conditional
// backend does not implement GetWithETagBackend (never falling back to a racy
// Get+Stat pair) or if a newer epoch or higher index already published a
// manifest ahead of our sealed state.
func (h *PartitionHost) refreshManifestETag(ctx context.Context, oldEpoch uint64, finalWM replication.Watermark) (string, error) {
	if h.backend == nil {
		return "", nil
	}
	gwe, ok := h.backend.(objstore.GetWithETagBackend)
	if !ok {
		if objstore.SupportsConditional(h.backend) {
			return "", fmt.Errorf("%w: %w: conditional backend does not implement GetWithETagBackend for atomic manifest ETag refresh", ErrInvalidConfig, errors.ErrUnsupported)
		}
		// Non-conditional backend: skip ETag refresh and preserve existing expectedETag.
		return h.CurrentETag(), nil
	}
	manifestKey := joinObjstoreKey(h.prefix, objstore.DefaultManifestFileName)

	raw, etag, err := gwe.GetWithETag(ctx, manifestKey)
	if errors.Is(err, objstore.ErrNotFound) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("virtuallog: refresh manifest ETag %q: %w", manifestKey, err)
	}

	var manifest objstore.SnapshotManifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		return "", fmt.Errorf("virtuallog: decode manifest %q: %w", manifestKey, err)
	}
	if manifest.PartitionID != h.partitionID {
		return "", fmt.Errorf("%w: remote manifest partition %q != host partition %q", ErrInvalidConfig, manifest.PartitionID, h.partitionID)
	}
	if manifest.ConsensusEpoch > oldEpoch {
		return "", fmt.Errorf("%w: remote manifest epoch %d > sealed epoch %d", ErrFenced, manifest.ConsensusEpoch, oldEpoch)
	}
	if !watermarkAtLeast(finalWM, manifest.ConsensusEpoch, manifest.ConsensusIndex) {
		return "", fmt.Errorf("%w: remote manifest watermark (epoch=%d index=%d) ahead of drained watermark (epoch=%d index=%d)",
			ErrFenced, manifest.ConsensusEpoch, manifest.ConsensusIndex, finalWM.Epoch, finalWM.Index)
	}
	return strings.TrimSpace(etag), nil
}

// fetchLogletEnvelopes reads and validates committed records in loglet starting
// from fromIndex up to a single captured Watermark snapshot, bounding work and
// memory so a continuously-writing primary cannot starve FollowEpoch or exhaust
// memory.
func (h *PartitionHost) fetchLogletEnvelopes(ctx context.Context, loglet Loglet, fromIndex uint64) ([]replication.CommandEnvelope, error) {
	logletEpoch := loglet.Epoch()
	if fromIndex == 0 {
		fromIndex = 1
	}
	targetWM, err := loglet.Watermark(ctx)
	if err != nil {
		return nil, err
	}
	if targetWM.Index == 0 || targetWM.Index < fromIndex {
		return nil, nil
	}

	var (
		envs     []replication.CommandEnvelope
		lastSeen uint64
	)
	for fromIndex <= targetWM.Index {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		limit := defaultReplayBatchSize
		if remaining := targetWM.Index - fromIndex + 1; remaining < uint64(limit) {
			limit = int(remaining)
		}
		recs, err := loglet.ReadRange(ctx, fromIndex, limit)
		if err != nil {
			return nil, err
		}
		if len(recs) == 0 {
			return nil, fmt.Errorf("virtuallog: incomplete successor fetch for epoch %d: last index %d < target watermark %d", logletEpoch, lastSeen, targetWM.Index)
		}
		progressed := false
		for _, rec := range recs {
			if rec.Watermark.Index < fromIndex {
				continue
			}
			if rec.Watermark.Index > targetWM.Index {
				break
			}
			env, decErr := envelopeFromRecord(rec)
			if decErr != nil {
				return nil, decErr
			}
			if err := validateRecordEnvelope(env, h.partitionID, logletEpoch); err != nil {
				return nil, err
			}
			envs = append(envs, env)
			lastSeen = rec.Watermark.Index
			fromIndex = rec.Watermark.Index + 1
			progressed = true
		}
		if lastSeen >= targetWM.Index {
			return envs, nil
		}
		if !progressed {
			return nil, fmt.Errorf("virtuallog: incomplete successor fetch for epoch %d: last index %d < target watermark %d", logletEpoch, lastSeen, targetWM.Index)
		}
	}
	if lastSeen < targetWM.Index {
		return nil, fmt.Errorf("virtuallog: incomplete successor fetch for epoch %d: last index %d < target watermark %d", logletEpoch, lastSeen, targetWM.Index)
	}
	return envs, nil
}

func (h *PartitionHost) applyPreFetchedEnvelopesUnderApplyMu(ctx context.Context, envs []replication.CommandEnvelope, targetEpoch uint64) (appliedAny bool, err error) {
	return h.applyPreFetchedEnvelopes(ctx, envs, targetEpoch, false)
}

func (h *PartitionHost) applyPreFetchedEnvelopesLocked(ctx context.Context, envs []replication.CommandEnvelope, targetEpoch uint64) (appliedAny bool, err error) {
	return h.applyPreFetchedEnvelopes(ctx, envs, targetEpoch, true)
}

func (h *PartitionHost) applyPreFetchedEnvelopes(ctx context.Context, envs []replication.CommandEnvelope, targetEpoch uint64, opMuHeld bool) (appliedAny bool, err error) {
	if len(envs) == 0 {
		return false, nil
	}
	var (
		applyFn       replication.ApplyFunc
		canBatchApply func(replication.CommandEnvelope) bool
		ba            replication.BatchApplier
	)
	if opMuHeld {
		applyFn = h.applyFn
		canBatchApply = h.canBatchApply
		ba = h.activeBatchApplierLocked()
	} else {
		h.opMu.Lock()
		applyFn = h.applyFn
		canBatchApply = h.canBatchApply
		ba = h.activeBatchApplierLocked()
		h.opMu.Unlock()
	}
	onBatch := func(_ []replication.CommandEnvelope, results []replication.ApplyResult) {
		if len(results) == 0 {
			return
		}
		for _, res := range results {
			if res.Applied || res.Watermark.Epoch == targetEpoch {
				appliedAny = true
			}
		}
		lastWM := results[len(results)-1].Watermark
		if opMuHeld {
			h.advanceAppliedWMLocked(lastWM)
		} else {
			h.opMu.Lock()
			h.advanceAppliedWMLocked(lastWM)
			h.opMu.Unlock()
		}
	}
	onMismatch := func(env replication.CommandEnvelope, res replication.ApplyResult, mismatchErr error) {
		if opMuHeld {
			h.recordRecentErrorLocked(env.Watermark.Epoch, env.Watermark.Index, mismatchErr)
			h.advanceAppliedWMLocked(res.Watermark)
		} else {
			h.opMu.Lock()
			h.recordRecentErrorLocked(env.Watermark.Epoch, env.Watermark.Index, mismatchErr)
			h.advanceAppliedWMLocked(res.Watermark)
			h.opMu.Unlock()
		}
		if res.Watermark.Epoch == targetEpoch {
			appliedAny = true
		}
	}
	var pending []replication.CommandEnvelope
	flushPending := func() error {
		if len(pending) == 0 {
			return nil
		}
		ferr := h.applyReplayRunWithMismatchUnderApplyMu(ctx, ba, pending, applyFn, onBatch, onMismatch)
		pending = pending[:0]
		return ferr
	}
	for _, env := range envs {
		if applyFn == nil {
			if ferr := flushPending(); ferr != nil {
				return appliedAny, ferr
			}
			return appliedAny, fmt.Errorf("%w: cannot replay record at index %d without ApplyFunc", ErrInvalidConfig, env.Watermark.Index)
		}
		if canBatchApply != nil && ba != nil && !IsBarrierPayload(env.Payload) && canBatchApply(env) {
			pending = append(pending, env)
			if len(pending) >= maxApplyBatch {
				if ferr := flushPending(); ferr != nil {
					return appliedAny, ferr
				}
			}
			continue
		}
		if ferr := flushPending(); ferr != nil {
			return appliedAny, ferr
		}
		res, applyErr := h.applyEnvelopeUnderApplyMu(ctx, env, applyFn)
		if applyErr != nil {
			if errors.Is(applyErr, ErrRangeEpochMismatch) && res.Watermark.Index > 0 {
				onMismatch(env, res, applyErr)
				continue
			}
			return appliedAny, fmt.Errorf("virtuallog: replay apply epoch %d index %d: %w", env.Watermark.Epoch, env.Watermark.Index, applyErr)
		}
		onBatch([]replication.CommandEnvelope{env}, []replication.ApplyResult{res})
	}
	if ferr := flushPending(); ferr != nil {
		return appliedAny, ferr
	}
	return appliedAny, nil
}

// drainLogletUnlocked pulls committed records from loglet (or the active Loglet
// when loglet == nil) above the local persisted watermark up to maxIndex (0
// means unbounded). Blocking ReadRange RPCs run strictly outside applyMu/opMu
// while StateApplier mutations run under applyMu -> dbMu with opMu unlocked.
func (h *PartitionHost) drainLogletUnlocked(
	ctx context.Context,
	loglet Loglet,
	maxIndex uint64,
	requireActive bool,
) (replication.Watermark, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return replication.Watermark{}, err
	}

	h.opMu.Lock()
	if h.closed {
		h.opMu.Unlock()
		return replication.Watermark{}, ErrClosed
	}
	if loglet == nil {
		if h.vlog == nil {
			h.opMu.Unlock()
			return replication.Watermark{}, ErrNoActiveLoglet
		}
		loglet = h.vlog.ActiveLoglet()
		if loglet == nil {
			h.opMu.Unlock()
			return replication.Watermark{}, ErrNoActiveLoglet
		}
	}
	appliedWM := h.appliedWM
	h.opMu.Unlock()

	for {
		if err := ctx.Err(); err != nil {
			return appliedWM, err
		}

		logletEpoch := loglet.Epoch()
		var fromIndex uint64
		switch {
		case appliedWM.Epoch > logletEpoch:
			if requireActive {
				h.opMu.Lock()
				if h.closed {
					h.opMu.Unlock()
					return replication.Watermark{}, ErrClosed
				}
				if h.vlog != nil {
					if active := h.vlog.ActiveLoglet(); active != nil && active != loglet {
						loglet = active
						appliedWM = h.appliedWM
						h.opMu.Unlock()
						continue
					}
				}
				h.opMu.Unlock()
			}
			return appliedWM, fmt.Errorf("%w: DB applied epoch %d > loglet epoch %d", ErrStaleEpoch, appliedWM.Epoch, logletEpoch)
		case appliedWM.Epoch == logletEpoch:
			fromIndex = appliedWM.Index + 1
		default:
			fromIndex = 1
		}

		if maxIndex > 0 && fromIndex > maxIndex {
			return appliedWM, nil
		}

		limit := defaultReplayBatchSize
		if maxIndex > 0 && maxIndex >= fromIndex {
			if remaining := maxIndex - fromIndex + 1; remaining < uint64(limit) {
				limit = int(remaining)
			}
		}

		recs, err := loglet.ReadRange(ctx, fromIndex, limit)
		if err != nil {
			if isWALPrunedErr(err) {
				caughtUpWM, catchErr := h.catchUpFromSnapshot(ctx, loglet, logletEpoch, appliedWM, false)
				if catchErr == nil {
					appliedWM = caughtUpWM
					continue
				}
				return appliedWM, fmt.Errorf("%w: snapshot catch-up failed: %w", err, catchErr)
			}
			return appliedWM, err
		}
		if len(recs) == 0 {
			h.opMu.Lock()
			if h.closed {
				h.opMu.Unlock()
				return replication.Watermark{}, ErrClosed
			}
			appliedWM = h.appliedWM
			h.opMu.Unlock()
			h.refreshSafeTimeFromLoglet(loglet)
			return appliedWM, nil
		}

		h.applyMu.Lock()
		h.opMu.Lock()
		if h.closed {
			h.opMu.Unlock()
			h.applyMu.Unlock()
			return replication.Watermark{}, ErrClosed
		}
		if requireActive {
			if h.vlog == nil || h.vlog.ActiveLoglet() == nil {
				h.opMu.Unlock()
				h.applyMu.Unlock()
				return replication.Watermark{}, ErrNoActiveLoglet
			}
			if active := h.vlog.ActiveLoglet(); active != loglet {
				loglet = active
				appliedWM = h.appliedWM
				h.opMu.Unlock()
				h.applyMu.Unlock()
				continue
			}
		}
		curWM := h.appliedWM
		applyFn := h.applyFn
		canBatchApply := h.canBatchApply
		ba := h.activeBatchApplierLocked()
		h.opMu.Unlock()

		if curWM.Epoch > logletEpoch {
			h.applyMu.Unlock()
			return curWM, fmt.Errorf("%w: DB applied epoch %d > loglet epoch %d", ErrStaleEpoch, curWM.Epoch, logletEpoch)
		}
		minIndex := uint64(1)
		if curWM.Epoch == logletEpoch {
			minIndex = curWM.Index + 1
		}
		if fromIndex < minIndex {
			fromIndex = minIndex
		}

		progressed := false
		reachedMax := false
		var pending []replication.CommandEnvelope
		onBatch := func(envs []replication.CommandEnvelope, results []replication.ApplyResult) {
			if len(envs) == 0 {
				return
			}
			h.opMu.Lock()
			for i, env := range envs {
				res := results[i]
				h.recordRecentResultLocked(env.Watermark.Epoch, env.Watermark.Index, AppendResult{
					Watermark: res.Watermark,
					Response:  res.Response,
					Duplicate: res.Duplicate,
				})
			}
			h.advanceAppliedWMLocked(results[len(results)-1].Watermark)
			h.opMu.Unlock()
			progressed = true
		}
		onMismatch := func(env replication.CommandEnvelope, res replication.ApplyResult, mismatchErr error) {
			h.opMu.Lock()
			h.recordRecentErrorLocked(env.Watermark.Epoch, env.Watermark.Index, mismatchErr)
			h.advanceAppliedWMLocked(res.Watermark)
			h.opMu.Unlock()
			progressed = true
		}
		flushPending := func() error {
			if len(pending) == 0 {
				return nil
			}
			ferr := h.applyReplayRunWithMismatchUnderApplyMu(ctx, ba, pending, applyFn, onBatch, onMismatch)
			pending = pending[:0]
			return ferr
		}

		for _, rec := range recs {
			if rec.Watermark.Index < fromIndex {
				continue
			}
			if maxIndex > 0 && rec.Watermark.Index > maxIndex {
				reachedMax = true
				break
			}
			if applyFn == nil {
				if ferr := flushPending(); ferr != nil {
					h.applyMu.Unlock()
					return curWM, ferr
				}
				h.applyMu.Unlock()
				return curWM, fmt.Errorf("%w: cannot replay record at index %d without ApplyFunc", ErrInvalidConfig, rec.Watermark.Index)
			}
			env, decErr := envelopeFromRecord(rec)
			if decErr != nil {
				if ferr := flushPending(); ferr != nil {
					h.applyMu.Unlock()
					return curWM, ferr
				}
				h.applyMu.Unlock()
				return curWM, decErr
			}
			if valErr := validateRecordEnvelope(env, h.partitionID, logletEpoch); valErr != nil {
				if ferr := flushPending(); ferr != nil {
					h.applyMu.Unlock()
					return curWM, ferr
				}
				h.applyMu.Unlock()
				return curWM, valErr
			}
			if canBatchApply != nil && ba != nil && !IsBarrierPayload(env.Payload) && canBatchApply(env) {
				pending = append(pending, env)
				fromIndex = rec.Watermark.Index + 1
				if len(pending) >= maxApplyBatch {
					if ferr := flushPending(); ferr != nil {
						h.applyMu.Unlock()
						return curWM, ferr
					}
				}
				continue
			}
			if ferr := flushPending(); ferr != nil {
				h.applyMu.Unlock()
				return curWM, ferr
			}
			res, applyErr := h.applyEnvelopeUnderApplyMu(ctx, env, applyFn)
			if applyErr != nil {
				if errors.Is(applyErr, ErrRangeEpochMismatch) && res.Watermark.Index > 0 {
					onMismatch(env, res, applyErr)
					fromIndex = rec.Watermark.Index + 1
					continue
				}
				h.applyMu.Unlock()
				return curWM, fmt.Errorf("virtuallog: replay apply epoch %d index %d: %w", env.Watermark.Epoch, env.Watermark.Index, applyErr)
			}
			onBatch([]replication.CommandEnvelope{env}, []replication.ApplyResult{res})
			fromIndex = rec.Watermark.Index + 1
		}
		if ferr := flushPending(); ferr != nil {
			h.applyMu.Unlock()
			return curWM, ferr
		}

		h.opMu.Lock()
		if progressed && !h.applyDrainerActive {
			h.pokeLowestReadyApplyLocked()
		}
		appliedWM = h.appliedWM
		h.opMu.Unlock()
		h.applyMu.Unlock()
		h.refreshSafeTimeFromLoglet(loglet)

		if reachedMax || (maxIndex > 0 && fromIndex > maxIndex) {
			return appliedWM, nil
		}
		if !progressed {
			lastRecIdx := recs[len(recs)-1].Watermark.Index
			if appliedWM.Epoch == logletEpoch && appliedWM.Index >= lastRecIdx && len(recs) == defaultReplayBatchSize {
				continue
			}
			return appliedWM, nil
		}
	}
}

func envelopeFromRecord(rec Record) (replication.CommandEnvelope, error) {
	if len(rec.RawEnvelope) > 0 {
		decoded, err := replication.DecodeEnvelope(rec.RawEnvelope)
		if err != nil {
			return replication.CommandEnvelope{}, fmt.Errorf("virtuallog: decode raw envelope at index %d: %w", rec.Watermark.Index, err)
		}
		return decoded, nil
	}
	return replication.CommandEnvelope{
		Version:        replication.EnvelopeVersionV1,
		Watermark:      rec.Watermark,
		IdempotencyKey: rec.IdempotencyKey,
		Payload:        rec.Payload,
	}, nil
}

func validateLogletPartition(loglet Loglet, expectedPartitionID string) error {
	if p, ok := loglet.(PartitionIDProvider); ok {
		if got := p.PartitionID(); got != "" && got != expectedPartitionID {
			return fmt.Errorf("%w: loglet partition %q != host partition %q", ErrInvalidConfig, got, expectedPartitionID)
		}
	}
	return nil
}

func validateRecordEnvelope(env replication.CommandEnvelope, expectedPartitionID string, expectedEpoch uint64) error {
	if env.Watermark.PartitionID != expectedPartitionID {
		return fmt.Errorf("%w: record partition %q != host partition %q", ErrInvalidConfig, env.Watermark.PartitionID, expectedPartitionID)
	}
	if env.Watermark.Epoch != expectedEpoch {
		return fmt.Errorf("%w: record epoch %d != loglet epoch %d", ErrInvalidConfig, env.Watermark.Epoch, expectedEpoch)
	}
	return nil
}

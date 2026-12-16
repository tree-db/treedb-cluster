package virtuallog

import (
	"context"
	"errors"
	"fmt"
	"time"

	treedb "treedb.dev"
	"treedb.dev/replication"
)

const (
	defaultReplicaPollInterval = 10 * time.Millisecond
	maxReadWaitPollInterval    = 5 * time.Millisecond
	maxQueuedTailErrors        = 16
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
// idempotent no-op.
func (h *PartitionHost) StartTailing() error {
	for {
		h.tailMu.Lock()
		if h.tailRunning {
			h.tailMu.Unlock()
			return nil
		}
		prevDone := h.tailDone
		if prevDone != nil {
			select {
			case <-prevDone:
				h.tailDone = nil
			default:
				h.tailMu.Unlock()
				<-prevDone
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
		tailCtx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		h.tailCancel = cancel
		h.tailDone = done
		h.tailRunning = true
		h.tailMu.Unlock()

		go h.runTailLoop(tailCtx, interval, done)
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
	h.tailMu.Unlock()

	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
	return wasRunning
}

func (h *PartitionHost) runTailLoop(ctx context.Context, interval time.Duration, done chan struct{}) {
	defer close(done)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		if _, err := h.SyncOnce(ctx); err != nil {
			if ctx.Err() != nil || errors.Is(err, ErrClosed) {
				return
			}
			h.tailMu.Lock()
			cb := h.onTailError
			h.tailMu.Unlock()
			if cb != nil {
				h.dispatchTailError(cb, err)
			}
		}
	}
}

// dispatchTailError delivers background tailing errors asynchronously on a
// bounded, single-worker helper goroutine that is NOT joined by stopTailing or
// Close. This prevents deadlocks if OnTailError calls StopTailing, Close,
// FollowEpoch, or PromoteToPrimary while bounding goroutines and memory.
func (h *PartitionHost) dispatchTailError(cb func(error), err error) {
	if cb == nil || err == nil {
		return
	}
	h.tailMu.Lock()
	if len(h.tailErrQueue) < maxQueuedTailErrors {
		h.tailErrQueue = append(h.tailErrQueue, err)
	}
	if h.tailErrActive {
		h.tailMu.Unlock()
		return
	}
	h.tailErrActive = true
	h.tailMu.Unlock()

	go func() {
		for {
			h.tailMu.Lock()
			if len(h.tailErrQueue) == 0 {
				h.tailErrActive = false
				h.tailMu.Unlock()
				return
			}
			nextErr := h.tailErrQueue[0]
			copy(h.tailErrQueue, h.tailErrQueue[1:])
			h.tailErrQueue[len(h.tailErrQueue)-1] = nil
			h.tailErrQueue = h.tailErrQueue[:len(h.tailErrQueue)-1]
			h.tailMu.Unlock()

			cb(nextErr)
		}
	}()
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
		return h.execReadCallback(fn)

	case ReadSession:
		if err := h.waitForWatermark(ctx, opts.MinEpoch, opts.MinIndex); err != nil {
			return err
		}
		return h.execReadCallback(fn)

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
		return h.execReadCallback(fn)

	default:
		return fmt.Errorf("%w: unsupported read consistency %d", ErrInvalidConfig, opts.Consistency)
	}
}

func (h *PartitionHost) execReadCallback(fn func(db *treedb.DB) error) error {
	h.dbMu.RLock()
	defer h.dbMu.RUnlock()
	if h.dbClosed || h.db == nil {
		return ErrClosed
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
	timer := time.NewTimer(pollWait)
	defer timer.Stop()
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		wm, err := h.SyncOnce(ctx)
		if err != nil {
			return err
		}
		if watermarkAtLeast(wm, minEpoch, minIndex) {
			return nil
		}

		timer.Reset(pollWait)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			return ctx.Err()
		case <-timer.C:
		}
	}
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
// Initial catch-up records from nextEpochLoglet are fetched and validated
// before publishing the epoch swap so retrying FollowEpoch after a transient
// ReadRange error is unambiguous. FollowEpoch does NOT close oldLoglet; the
// caller owns closing retired Loglets once all peers have drained them.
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
			_ = h.StartTailing()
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
	oldEpoch := oldLoglet.Epoch()
	if nextEpochLoglet.Epoch() <= oldEpoch {
		h.opMu.Unlock()
		return fmt.Errorf("%w: next epoch %d <= current epoch %d", ErrStaleEpoch, nextEpochLoglet.Epoch(), oldEpoch)
	}
	h.opMu.Unlock()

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

	// Pre-fetch and validate any initial committed records from nextEpochLoglet
	// before mutating host state so a transient ReadRange error leaves the host
	// cleanly retryable at oldEpoch.
	nextEnvs, err := h.fetchLogletEnvelopes(ctx, nextEpochLoglet)
	if err != nil {
		return fmt.Errorf("virtuallog: catch up epoch %d: %w", nextEpochLoglet.Epoch(), err)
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
	if h.vlog.ActiveLoglet() != oldLoglet {
		curEpoch := h.vlog.Epoch()
		h.opMu.Unlock()
		return fmt.Errorf("%w: active loglet changed during FollowEpoch from epoch %d to %d", ErrFenced, oldEpoch, curEpoch)
	}
	if curEpoch := h.vlog.Epoch(); nextEpochLoglet.Epoch() <= curEpoch {
		h.opMu.Unlock()
		return fmt.Errorf("%w: next epoch %d <= current epoch %d", ErrStaleEpoch, nextEpochLoglet.Epoch(), curEpoch)
	}
	nextVlog, err := NewVirtualLog(h.partitionID, h.ownerID, nextEpochLoglet, h.expectedETag)
	if err != nil {
		h.opMu.Unlock()
		return err
	}
	if err := h.applyPreFetchedEnvelopesLocked(ctx, nextEnvs); err != nil {
		h.opMu.Unlock()
		return fmt.Errorf("virtuallog: apply epoch %d catch-up records: %w", nextEpochLoglet.Epoch(), err)
	}
	h.vlog = nextVlog
	h.vlogPtr.Store(nextVlog)
	h.opMu.Unlock()

	return nil
}

// PromoteToPrimary promotes a RoleFollower warm standby to a writable
// RolePrimary on nextEpochLoglet with zero snapshot download.
//
// Mandatory linearizability fence: PromoteToPrimary calls oldLoglet.Seal(ctx)
// (treating already-sealed / ErrEpochSealed idempotently) BEFORE draining
// oldLoglet to its sealed watermark, preventing a partitioned old primary from
// committing additional writes at the previous epoch. On TierColdS3CAS, this
// requires oldLoglet to be seal-capable (non-ReadOnly) or already sealed; a
// ReadOnly handle on an unsealed epoch fails closed with ErrFenced.
//
// Initial catch-up records from nextEpochLoglet are fetched and validated
// before publishing RolePrimary so retrying PromoteToPrimary after a transient
// ReadRange error is unambiguous. PromoteToPrimary does NOT close oldLoglet;
// the caller owns closing retired Loglets once all replicas have drained them.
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

	h.transitionMu.Lock()
	defer h.transitionMu.Unlock()

	// Stop background tailing strictly outside opMu.
	wasTailing := h.stopTailing()
	promoted := false
	defer func() {
		if wasTailing && !promoted {
			_ = h.StartTailing()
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
	if nextEpochLoglet.Epoch() <= oldEpoch {
		h.opMu.Unlock()
		return fmt.Errorf("%w: next epoch %d <= current epoch %d", ErrStaleEpoch, nextEpochLoglet.Epoch(), oldEpoch)
	}
	h.opMu.Unlock()

	// Mandatory linearizability fence: seal oldLoglet BEFORE draining it.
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

	// Pre-fetch and validate any initial committed records from nextEpochLoglet
	// before publishing RolePrimary so transient ReadRange failures remain
	// cleanly retryable.
	nextEnvs, err := h.fetchLogletEnvelopes(ctx, nextEpochLoglet)
	if err != nil {
		return fmt.Errorf("virtuallog: catch up epoch %d before promotion: %w", nextEpochLoglet.Epoch(), err)
	}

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
	if h.vlog.ActiveLoglet() != oldLoglet {
		curEpoch := h.vlog.Epoch()
		h.opMu.Unlock()
		return fmt.Errorf("%w: active loglet changed during promotion from epoch %d to %d", ErrFenced, oldEpoch, curEpoch)
	}
	if curEpoch := h.vlog.Epoch(); nextEpochLoglet.Epoch() <= curEpoch {
		h.opMu.Unlock()
		return fmt.Errorf("%w: next epoch %d <= current epoch %d", ErrStaleEpoch, nextEpochLoglet.Epoch(), curEpoch)
	}
	nextVlog, err := NewVirtualLog(h.partitionID, h.ownerID, nextEpochLoglet, h.expectedETag)
	if err != nil {
		h.opMu.Unlock()
		return err
	}
	if err := h.applyPreFetchedEnvelopesLocked(ctx, nextEnvs); err != nil {
		h.opMu.Unlock()
		return fmt.Errorf("virtuallog: apply epoch %d catch-up records: %w", nextEpochLoglet.Epoch(), err)
	}
	h.vlog = nextVlog
	h.vlogPtr.Store(nextVlog)
	h.role = RolePrimary
	h.roleCode.Store(roleToCode(RolePrimary))
	h.opMu.Unlock()

	promoted = true
	return nil
}

// fetchLogletEnvelopes reads and validates all committed records currently
// present in loglet starting from index 1 without mutating local DB state.
func (h *PartitionHost) fetchLogletEnvelopes(ctx context.Context, loglet Loglet) ([]replication.CommandEnvelope, error) {
	logletEpoch := loglet.Epoch()
	fromIndex := uint64(1)
	var envs []replication.CommandEnvelope

	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		recs, err := loglet.ReadRange(ctx, fromIndex, defaultReplayBatchSize)
		if err != nil {
			return nil, err
		}
		if len(recs) == 0 {
			return envs, nil
		}
		progressed := false
		for _, rec := range recs {
			if rec.Watermark.Index < fromIndex {
				continue
			}
			env, decErr := envelopeFromRecord(rec)
			if decErr != nil {
				return nil, decErr
			}
			if err := validateRecordEnvelope(env, h.partitionID, logletEpoch); err != nil {
				return nil, err
			}
			envs = append(envs, env)
			fromIndex = rec.Watermark.Index + 1
			progressed = true
		}
		if !progressed {
			return envs, nil
		}
	}
}

func (h *PartitionHost) applyPreFetchedEnvelopesLocked(ctx context.Context, envs []replication.CommandEnvelope) error {
	for _, env := range envs {
		if h.applyFn == nil {
			return fmt.Errorf("%w: cannot replay record at index %d without ApplyFunc", ErrInvalidConfig, env.Watermark.Index)
		}
		if _, err := h.applyEnvelopeLocked(ctx, env, h.applyFn); err != nil {
			return fmt.Errorf("virtuallog: replay apply epoch %d index %d: %w", env.Watermark.Epoch, env.Watermark.Index, err)
		}
	}
	return nil
}

// drainLogletUnlocked pulls committed records from loglet (or the active Loglet
// when loglet == nil) above the local persisted watermark up to maxIndex (0
// means unbounded). Blocking ReadRange RPCs run strictly outside opMu while
// StateApplier mutations run under opMu.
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
	appliedWM, err := h.applier.AppliedWatermark(h.partitionID)
	h.opMu.Unlock()
	if err != nil {
		return replication.Watermark{}, err
	}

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
						appliedWM, err = h.applier.AppliedWatermark(h.partitionID)
						h.opMu.Unlock()
						if err != nil {
							return replication.Watermark{}, err
						}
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

		recs, err := loglet.ReadRange(ctx, fromIndex, defaultReplayBatchSize)
		if err != nil {
			return appliedWM, err
		}
		if len(recs) == 0 {
			h.opMu.Lock()
			if h.closed {
				h.opMu.Unlock()
				return replication.Watermark{}, ErrClosed
			}
			appliedWM, err = h.applier.AppliedWatermark(h.partitionID)
			h.opMu.Unlock()
			return appliedWM, err
		}

		h.opMu.Lock()
		if h.closed {
			h.opMu.Unlock()
			return replication.Watermark{}, ErrClosed
		}
		if requireActive {
			if h.vlog == nil || h.vlog.ActiveLoglet() == nil {
				h.opMu.Unlock()
				return replication.Watermark{}, ErrNoActiveLoglet
			}
			if active := h.vlog.ActiveLoglet(); active != loglet {
				loglet = active
				appliedWM, err = h.applier.AppliedWatermark(h.partitionID)
				h.opMu.Unlock()
				if err != nil {
					return replication.Watermark{}, err
				}
				continue
			}
		}

		curWM, err := h.applier.AppliedWatermark(h.partitionID)
		if err != nil {
			h.opMu.Unlock()
			return replication.Watermark{}, err
		}
		if curWM.Epoch > logletEpoch {
			h.opMu.Unlock()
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
		for _, rec := range recs {
			if rec.Watermark.Index < fromIndex {
				continue
			}
			if maxIndex > 0 && rec.Watermark.Index > maxIndex {
				reachedMax = true
				break
			}
			if h.applyFn == nil {
				h.opMu.Unlock()
				return curWM, fmt.Errorf("%w: cannot replay record at index %d without ApplyFunc", ErrInvalidConfig, rec.Watermark.Index)
			}
			env, decErr := envelopeFromRecord(rec)
			if decErr != nil {
				h.opMu.Unlock()
				return curWM, decErr
			}
			if valErr := validateRecordEnvelope(env, h.partitionID, logletEpoch); valErr != nil {
				h.opMu.Unlock()
				return curWM, valErr
			}
			if _, applyErr := h.applyEnvelopeLocked(ctx, env, h.applyFn); applyErr != nil {
				h.opMu.Unlock()
				return curWM, fmt.Errorf("virtuallog: replay apply epoch %d index %d: %w", env.Watermark.Epoch, env.Watermark.Index, applyErr)
			}
			fromIndex = rec.Watermark.Index + 1
			progressed = true
		}

		appliedWM, err = h.applier.AppliedWatermark(h.partitionID)
		h.opMu.Unlock()
		if err != nil {
			return replication.Watermark{}, err
		}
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

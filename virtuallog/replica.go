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
				cb(err)
			}
		}
	}
}

// SyncOnce pulls committed records above the current local persisted watermark
// from the active Loglet and applies them atomically through StateApplier.
// Network RPCs (Loglet.ReadRange) execute strictly outside opMu so SyncOnce is
// safe to call concurrently with Read and lifecycle operations.
func (h *PartitionHost) SyncOnce(ctx context.Context) (replication.Watermark, error) {
	return h.drainLogletUnlocked(ctx, nil, 0, true)
}

// Read executes fn against the host's local *treedb.DB at the requested
// consistency level. It works on both RolePrimary and RoleFollower hosts:
//   - ReadEventual: executes fn immediately against local state.
//   - ReadSession: catches up local state via SyncOnce until the local
//     persisted watermark satisfies (MinEpoch, MinIndex), then executes fn.
//   - ReadLinearizable: queries the active Loglet's authoritative Watermark
//     outside opMu, catches up local state to at least that watermark, and then
//     executes fn.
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
		activeLoglet := h.vlog.ActiveLoglet()
		h.opMu.Unlock()
		if activeLoglet == nil {
			return ErrNoActiveLoglet
		}

		// Blocking linearizable ReadIndex / manifest read strictly outside opMu.
		targetWM, err := activeLoglet.Watermark(ctx)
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

	// Drain remaining committed records from oldLoglet strictly outside opMu.
	oldWM, err := oldLoglet.Watermark(ctx)
	if err != nil {
		return fmt.Errorf("virtuallog: read watermark for epoch %d: %w", oldEpoch, err)
	}
	if _, err := h.drainLogletUnlocked(ctx, oldLoglet, oldWM.Index, false); err != nil {
		return fmt.Errorf("virtuallog: drain epoch %d before following epoch %d: %w", oldEpoch, nextEpochLoglet.Epoch(), err)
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
	if curEpoch := h.vlog.Epoch(); nextEpochLoglet.Epoch() <= curEpoch {
		h.opMu.Unlock()
		return fmt.Errorf("%w: next epoch %d <= current epoch %d", ErrStaleEpoch, nextEpochLoglet.Epoch(), curEpoch)
	}
	nextVlog, err := NewVirtualLog(h.partitionID, h.ownerID, nextEpochLoglet, h.expectedETag)
	if err != nil {
		h.opMu.Unlock()
		return err
	}
	h.vlog = nextVlog
	h.opMu.Unlock()

	if _, err := h.drainLogletUnlocked(ctx, nextEpochLoglet, 0, true); err != nil {
		return fmt.Errorf("virtuallog: catch up epoch %d: %w", nextEpochLoglet.Epoch(), err)
	}
	return nil
}

// PromoteToPrimary promotes a RoleFollower warm standby to a writable
// RolePrimary on nextEpochLoglet with zero snapshot download.
//
// Mandatory linearizability fence: PromoteToPrimary calls oldLoglet.Seal(ctx)
// (treating already-sealed / ErrEpochSealed idempotently) BEFORE draining
// oldLoglet to its sealed watermark, preventing a partitioned old primary from
// committing additional writes at the previous epoch.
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

	if _, err := h.drainLogletUnlocked(ctx, oldLoglet, targetIdx, false); err != nil {
		return fmt.Errorf("virtuallog: drain sealed epoch %d before promotion: %w", oldEpoch, err)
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
	if curEpoch := h.vlog.Epoch(); nextEpochLoglet.Epoch() <= curEpoch {
		h.opMu.Unlock()
		return fmt.Errorf("%w: next epoch %d <= current epoch %d", ErrStaleEpoch, nextEpochLoglet.Epoch(), curEpoch)
	}
	nextVlog, err := NewVirtualLog(h.partitionID, h.ownerID, nextEpochLoglet, h.expectedETag)
	if err != nil {
		h.opMu.Unlock()
		return err
	}
	h.vlog = nextVlog
	h.role = RolePrimary
	h.opMu.Unlock()

	promoted = true

	if _, err := h.drainLogletUnlocked(ctx, nextEpochLoglet, 0, true); err != nil {
		return fmt.Errorf("virtuallog: catch up epoch %d after promotion: %w", nextEpochLoglet.Epoch(), err)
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
			if _, applyErr := h.applier.Apply(ctx, env, h.applyFn); applyErr != nil {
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

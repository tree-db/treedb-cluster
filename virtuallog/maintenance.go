package virtuallog

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"treedb.dev/objstore"
	"treedb.dev/replication"
)

// SnapshotCutNotifier is an optional interface implemented by Loglets (such as
// s3cas.Loglet) that track uncompacted WAL depth and advance their compacted
// index watermark once a durable snapshot cut covers up to upToIndex.
type SnapshotCutNotifier interface {
	NotifySnapshotCut(upToIndex uint64)
}

// WALPruneNotifier is an optional interface implemented by Loglets (such as
// s3cas.Loglet) that record the safe WAL prune watermark after PruneWAL
// deletes obsolete WAL segments so manifest descriptors can be stripped promptly.
type WALPruneNotifier interface {
	NotePrunedBefore(wm replication.Watermark)
}

// MaintenanceCycleResult summarizes one executed MaintenanceWorker cycle.
type MaintenanceCycleResult struct {
	Manifest        *objstore.SnapshotManifest
	ETag            string
	Watermark       replication.Watermark
	PrunedWatermark replication.Watermark
	GCStats         objstore.GCStats
	RanGC           bool
	PrunedWAL       bool
	Skipped         bool
	SkipReason      string
}

// MaintenanceConfig configures a loglet-agnostic background MaintenanceWorker
// that reacts to snapshot-cut triggers and/or periodic intervals, executes
// PartitionHost.CheckpointCut, notifies SnapshotCutNotifier, invokes optional
// WAL pruning, and optionally executes PartitionHost.RunRemoteGC.
type MaintenanceConfig struct {
	Host *PartitionHost

	// TriggerCh optionally receives non-blocking snapshot-cut trigger
	// watermarks (for example wired from s3cas.Config.SnapshotCutTrigger).
	TriggerCh <-chan replication.Watermark

	// TriggerDstCh optionally supplies a go-dst-kit simulated channel for
	// deterministic snapshot-cut triggers when running under a simulated World
	// (where dst.RecvOnly cannot wrap raw Go channels). When non-zero, it takes
	// precedence over TriggerCh.
	TriggerDstCh dst.Chan[replication.Watermark]

	// Interval, when > 0, runs periodic maintenance cycles in addition to
	// TriggerCh signals.
	Interval time.Duration

	// PruneWAL, when non-nil, is invoked after a durable CheckpointCut and
	// SnapshotCutNotifier notification to delete obsolete remote WAL segments
	// strictly covered by the safe prune watermark (e.g., wrapping
	// s3cas.PruneWALBefore).
	PruneWAL func(ctx context.Context, durableWM replication.Watermark) error

	// ReplicaSafeWatermark, when non-nil, returns the lowest watermark safely
	// applied across active replicas so WAL pruning is clamped to
	// min(durableWM, replicaWM). Returning a zero watermark (Epoch == 0) skips
	// WAL pruning for that cycle without failing the snapshot cut or remote GC.
	ReplicaSafeWatermark func(ctx context.Context) (replication.Watermark, error)

	// RunRemoteGC, when true, invokes Host.RunRemoteGC(ctx, GCOptions) after
	// CheckpointCut (and optional PruneWAL) completes.
	RunRemoteGC bool

	// ActiveSnapshotIDs, when non-nil and RunRemoteGC is true, returns snapshot
	// IDs currently referenced by active hybrid mounts (e.g., each warm
	// standby's PartitionHost.MountedSnapshotID()) so they are merged into
	// GCOptions.PinnedSnapshotIDs before running GC. If ActiveSnapshotIDs
	// returns an error, RunRemoteGC is skipped for the cycle and the error is
	// surfaced (fail closed).
	ActiveSnapshotIDs func(ctx context.Context) ([]string, error)

	// GCOptions configures Host.RunRemoteGC when RunRemoteGC is true.
	GCOptions objstore.GCOptions

	// OnError, when non-nil, is invoked synchronously on the worker goroutine
	// when a maintenance cycle encounters a non-context error while running.
	// Callbacks MUST NOT call Stop() synchronously (cancel the Start context
	// or spawn a goroutine instead).
	OnError func(error)

	// OnCycle, when non-nil, is invoked synchronously on the worker goroutine
	// after each maintenance cycle succeeds (including clean no-op skips).
	// Callbacks MUST NOT call Stop() synchronously (cancel the Start context
	// or spawn a goroutine instead).
	OnCycle func(MaintenanceCycleResult)

	// World optionally supplies a go-dst-kit simulation World for timers,
	// goroutines, channels, and mutexes. Nil defaults to Host's World
	// (which defaults to dst.Or(nil)).
	World *dst.World
}

// MaintenanceWorker orchestrates background snapshot cuts, loglet WAL-depth
// notification, obsolete WAL pruning, and serialized remote object-store GC
// for a single PartitionHost without depending on any concrete Loglet package.
type MaintenanceWorker struct {
	cfg   MaintenanceConfig
	world *dst.World

	cycleMu dst.Mutex

	mu      dst.Mutex
	started bool
	stopped bool
	cancel  context.CancelFunc
	wg      dst.WaitGroup
}

// NewMaintenanceWorker validates cfg and constructs a MaintenanceWorker.
func NewMaintenanceWorker(cfg MaintenanceConfig) (*MaintenanceWorker, error) {
	if cfg.Host == nil {
		return nil, fmt.Errorf("%w: MaintenanceConfig.Host is nil", ErrInvalidConfig)
	}
	if cfg.Interval < 0 {
		return nil, fmt.Errorf("%w: MaintenanceConfig.Interval must be >= 0 (got %s)", ErrInvalidConfig, cfg.Interval)
	}
	w := cfg.World
	if w == nil {
		w = cfg.Host.world
	}
	resolvedWorld := dst.Or(w)
	if dst.Simulated(resolvedWorld) && cfg.TriggerCh != nil && cfg.TriggerDstCh == (dst.Chan[replication.Watermark]{}) {
		return nil, fmt.Errorf("%w: MaintenanceConfig.TriggerCh is not supported in simulated dst.World; use TriggerDstCh", ErrInvalidConfig)
	}
	return &MaintenanceWorker{cfg: cfg, world: resolvedWorld}, nil
}

// Start launches the background maintenance goroutine bound to ctx. Calling
// Start more than once or after Stop is a clean no-op.
func (w *MaintenanceWorker) Start(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}

	w.mu.Lock()
	if w.started || w.stopped {
		w.mu.Unlock()
		return
	}
	runCtx, cancel := dst.WithCancel(w.world, ctx)
	w.started = true
	w.cancel = cancel
	w.wg.Add(1)
	w.mu.Unlock()

	w.world.Go(func() { w.runLoop(runCtx) })
}

// Stop cancels the background maintenance goroutine (if running) and waits for
// it to exit cleanly with zero leaked goroutines. Stop is idempotent and safe
// to call even if Start was never called.
func (w *MaintenanceWorker) Stop() {
	w.mu.Lock()
	w.stopped = true
	cancel := w.cancel
	w.cancel = nil
	w.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	w.wg.Wait()
}

// RunOnce executes a single maintenance cycle synchronously:
//  1. Skips cleanly if Host.Role() != RolePrimary or the partition is empty.
//  2. Cuts a durable snapshot via Host.CheckpointCut(ctx).
//  3. Notifies the active Loglet via SnapshotCutNotifier.NotifySnapshotCut if
//     implemented and still on the cut epoch.
//  4. Invokes cfg.PruneWAL(ctx, durableWM) when configured.
//  5. Invokes Host.RunRemoteGC(ctx, cfg.GCOptions) when cfg.RunRemoteGC is true.
func (w *MaintenanceWorker) RunOnce(ctx context.Context) (MaintenanceCycleResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return MaintenanceCycleResult{}, err
	}

	w.cycleMu.Lock()
	defer w.cycleMu.Unlock()

	if w.cfg.Host.Role() != RolePrimary {
		return MaintenanceCycleResult{
			Skipped:    true,
			SkipReason: "not primary",
		}, nil
	}

	curWM, err := w.cfg.Host.Watermark()
	if err != nil {
		return MaintenanceCycleResult{}, err
	}
	if curWM.Index == 0 {
		return MaintenanceCycleResult{
			Skipped:    true,
			SkipReason: "empty partition",
		}, nil
	}

	manifest, etag, err := w.cfg.Host.CheckpointCut(ctx)
	if err != nil {
		if errors.Is(err, ErrReadOnlyReplica) {
			return MaintenanceCycleResult{
				Skipped:    true,
				SkipReason: "not primary",
			}, nil
		}
		return MaintenanceCycleResult{}, err
	}

	durableWM := replication.Watermark{
		PartitionID: manifest.PartitionID,
		Epoch:       manifest.ConsensusEpoch,
		Term:        manifest.ConsensusTerm,
		Index:       manifest.ConsensusIndex,
	}
	res := MaintenanceCycleResult{
		Manifest:  manifest,
		ETag:      etag,
		Watermark: durableWM,
	}

	if vl := w.cfg.Host.VirtualLog(); vl != nil {
		if active := vl.ActiveLoglet(); active != nil {
			if notifier, ok := active.(SnapshotCutNotifier); ok && active.Epoch() == durableWM.Epoch {
				notifier.NotifySnapshotCut(durableWM.Index)
			}
		}
	}

	if w.cfg.PruneWAL != nil {
		pruneWM := durableWM
		shouldPrune := true
		if w.cfg.ReplicaSafeWatermark != nil {
			replicaWM, rerr := w.cfg.ReplicaSafeWatermark(ctx)
			if rerr != nil {
				return res, fmt.Errorf("virtuallog: query replica safe watermark before WAL prune: %w", rerr)
			}
			if replicaWM.PartitionID != "" && replicaWM.PartitionID != durableWM.PartitionID {
				return res, fmt.Errorf("%w: replica safe watermark partition %q != durable partition %q", ErrInvalidConfig, replicaWM.PartitionID, durableWM.PartitionID)
			}
			if replicaWM.Epoch == 0 {
				shouldPrune = false
			} else {
				pruneWM = minWatermark(durableWM, replicaWM)
			}
		}
		if shouldPrune {
			if err := w.cfg.PruneWAL(ctx, pruneWM); err != nil {
				return res, err
			}
			res.PrunedWAL = true
			res.PrunedWatermark = pruneWM
			if vl := w.cfg.Host.VirtualLog(); vl != nil {
				if active := vl.ActiveLoglet(); active != nil {
					if notifier, ok := active.(WALPruneNotifier); ok {
						notifier.NotePrunedBefore(pruneWM)
					}
				}
			}
		}
	}

	if w.cfg.RunRemoteGC {
		gcOpts := w.cfg.GCOptions
		var extraPins []string
		if w.cfg.ActiveSnapshotIDs != nil {
			activeIDs, aerr := w.cfg.ActiveSnapshotIDs(ctx)
			if aerr != nil {
				return res, fmt.Errorf("virtuallog: query active snapshot IDs before remote GC: %w", aerr)
			}
			extraPins = append(extraPins, activeIDs...)
		}
		if selfID := w.cfg.Host.MountedSnapshotID(); selfID != "" {
			extraPins = append(extraPins, selfID)
		}
		gcOpts.PinnedSnapshotIDs = mergePinnedSnapshotIDs(w.cfg.GCOptions.PinnedSnapshotIDs, extraPins)

		gcStats, err := w.cfg.Host.RunRemoteGC(ctx, gcOpts)
		if err != nil {
			if errors.Is(err, ErrReadOnlyReplica) {
				return res, nil
			}
			return res, err
		}
		res.GCStats = gcStats
		res.RanGC = true
	}

	return res, nil
}

// A loglet can request a cut after committing a batch but before replying
// to Propose. Wait for the local apply of that batch without blocking newer
// appends. An old or failed proposal must not pin the worker on a future index.
func (h *PartitionHost) awaitCutApply(ctx context.Context, target replication.Watermark) error {
	h.opMu.Lock()
	defer h.opMu.Unlock()
	last := h.nextAppendSeq
	for !h.closed && h.role == RolePrimary && target.PartitionID == h.partitionID && h.vlog != nil && h.vlog.Epoch() == target.Epoch {
		applied, err := h.applier.AppliedWatermark(h.partitionID)
		if err != nil || (applied.Epoch == target.Epoch && applied.Index >= target.Index) {
			return err
		}
		pending := false
		for seq := range h.activeAppends {
			if seq <= last {
				pending = true
				break
			}
		}
		if !pending {
			break
		}
		if h.appendFinished == (dst.Chan[struct{}]{}) {
			h.appendFinished = dst.MakeChan[struct{}](h.world, 0)
		}
		done := h.appendFinished
		h.opMu.Unlock()
		dst.Select2(h.world,
			dst.OnDone(ctx, nil),
			dst.OnRecv(done, nil),
		)
		h.opMu.Lock()
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	return nil
}

func (w *MaintenanceWorker) runLoop(ctx context.Context) {
	defer w.wg.Done()

	var (
		ticker *dst.Ticker
		tickCh dst.Chan[time.Time]
		trigCh = w.cfg.TriggerDstCh
	)
	hasTrigger := trigCh != (dst.Chan[replication.Watermark]{})
	if !hasTrigger && w.cfg.TriggerCh != nil {
		trigCh = dst.RecvOnly(w.cfg.TriggerCh)
		hasTrigger = true
	}
	if w.cfg.Interval > 0 {
		ticker = w.world.NewTicker(w.cfg.Interval)
		defer ticker.Stop()
		tickCh = ticker.C
	}

	for {
		if ctx.Err() != nil {
			return
		}
		if !hasTrigger && ticker == nil {
			_, _ = dst.Done(ctx).Recv()
			return
		}

		var (
			stopped bool
			gotTrig bool
			gotTick bool
			target  replication.Watermark
		)
		dst.Select3(w.world,
			dst.OnDone(ctx, func() { stopped = true }),
			dst.OnRecv(trigCh, func(wm replication.Watermark, ok bool) {
				if !ok {
					trigCh = dst.Chan[replication.Watermark]{}
					return
				}
				gotTrig = true
				target = wm
			}),
			dst.OnRecv(tickCh, func(time.Time, bool) { gotTick = true }),
		)
		if stopped {
			return
		}
		if gotTrig {
			// Coalesce any additional buffered triggers before running one cycle.
			drainClosed := false
			for !drainClosed {
				next, more, got := trigCh.TryRecv()
				if !got {
					drainClosed = true
					break
				}
				if !more {
					trigCh = dst.Chan[replication.Watermark]{}
					drainClosed = true
				} else if next.Epoch > target.Epoch || (next.Epoch == target.Epoch && next.Index > target.Index) {
					target = next
				}
			}
			if err := w.cfg.Host.awaitCutApply(ctx, target); err != nil {
				if ctx.Err() != nil || errors.Is(err, ErrClosed) {
					return
				}
				if w.cfg.OnError != nil {
					w.cfg.OnError(err)
				}
				continue
			}
		} else if !gotTick {
			continue
		}

		res, err := w.RunOnce(ctx)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, ErrClosed) {
				return
			}
			if w.cfg.OnError != nil {
				w.cfg.OnError(err)
			}
			continue
		}
		if w.cfg.OnCycle != nil {
			w.cfg.OnCycle(res)
		}
	}
}

func minWatermark(a, b replication.Watermark) replication.Watermark {
	if b.Epoch < a.Epoch || (b.Epoch == a.Epoch && b.Index < a.Index) {
		out := b
		if out.PartitionID == "" {
			out.PartitionID = a.PartitionID
		}
		return out
	}
	return a
}

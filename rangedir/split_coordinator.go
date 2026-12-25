package rangedir

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	treedb "treedb.dev"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/virtuallog"
)

const (
	// DefaultSplitSizeBytes is the default auto-split threshold (128 MiB).
	DefaultSplitSizeBytes int64 = 128 << 20
	// DefaultAutoSplitInterval is the default polling cadence for AutoSplitWatcher.
	DefaultAutoSplitInterval = 5 * time.Second
)

// BarrierStep identifies deterministic fault-injection checkpoints inside
// SplitCoordinator for 100-seed crash recovery testing.
type BarrierStep string

const (
	BarrierStepBeforeCommit               BarrierStep = "before_commit"
	BarrierStepAfterCommitBeforeBoot      BarrierStep = "after_commit_before_boot"
	BarrierStepAfterBootBeforeMeta        BarrierStep = "after_boot_before_meta"
	BarrierStepAfterMetaBeforeMarkPub     BarrierStep = "after_meta_before_mark_published"
	BarrierStepAfterMeta                  BarrierStep = "after_meta"
	BarrierStepMergeAfterFreeze           BarrierStep = "merge_after_freeze"
	BarrierStepMergeAfterCommitBeforeMeta BarrierStep = "merge_after_commit_before_meta"
)

// RangeHostRegistry abstracts the local multi-range PartitionHost container
// (e.g., node.RangeManager or a test/DST harness) for SplitCoordinator and
// AutoSplitWatcher.
type RangeHostRegistry interface {
	Host(id RangeID) *virtuallog.PartitionHost
	BootSplitRight(ctx context.Context, left, right RangeDescriptor) (*virtuallog.PartitionHost, error)
	RetireMergedRight(ctx context.Context, rightID RangeID, merged RangeDescriptor) error
}

// SplitCoordinatorConfig configures a crash-idempotent SplitCoordinator.
type SplitCoordinatorConfig struct {
	Directory      *Directory
	Cache          *RangeCache // optional; healed immediately on split/merge
	Registry       RangeHostRegistry
	ReplicaAligner func(ctx context.Context, left, right RangeDescriptor) (RangeDescriptor, RangeDescriptor, error)
	OnBarrierStep  func(ctx context.Context, step BarrierStep, rangeID RangeID) error
	World          *dst.World
}

// SplitOutcome reports the result of a committed AdminSplit operation.
type SplitOutcome struct {
	Left          RangeDescriptor
	Right         RangeDescriptor
	CatalogVer    uint64
	ApplyDuration time.Duration
}

// MergeOutcome reports the result of a committed AdminMerge operation.
type MergeOutcome struct {
	Merged        RangeDescriptor
	RetiredRight  RangeID
	CatalogVer    uint64
	ApplyDuration time.Duration
}

// SplitCoordinator orchestrates crash-idempotent online O(1) SplitBarrier and
// MergeBarrier transitions across PartitionHosts and the _meta Directory.
type SplitCoordinator struct {
	dir            *Directory
	cache          *RangeCache
	registry       RangeHostRegistry
	replicaAligner func(ctx context.Context, left, right RangeDescriptor) (RangeDescriptor, RangeDescriptor, error)
	onBarrierStep  func(ctx context.Context, step BarrierStep, rangeID RangeID) error
	world          *dst.World

	mu dst.Mutex
}

// NewSplitCoordinator constructs a SplitCoordinator over cfg.
func NewSplitCoordinator(cfg SplitCoordinatorConfig) (*SplitCoordinator, error) {
	if cfg.Directory == nil {
		return nil, fmt.Errorf("%w: SplitCoordinator requires non-nil Directory", ErrInvalidRangeLayout)
	}
	if cfg.Registry == nil {
		return nil, fmt.Errorf("%w: SplitCoordinator requires non-nil Registry", ErrInvalidRangeLayout)
	}
	return &SplitCoordinator{
		dir:            cfg.Directory,
		cache:          cfg.Cache,
		registry:       cfg.Registry,
		replicaAligner: cfg.ReplicaAligner,
		onBarrierStep:  cfg.OnBarrierStep,
		world:          dst.Or(cfg.World),
	}, nil
}

func (sc *SplitCoordinator) hook(ctx context.Context, step BarrierStep, id RangeID) error {
	if sc.onBarrierStep == nil {
		return nil
	}
	return sc.onBarrierStep(ctx, step, id)
}

func (sc *SplitCoordinator) hasReplicaAligner() bool {
	return sc != nil && sc.replicaAligner != nil
}

// AllocateRangeID atomically allocates and persists a strictly monotonic,
// never-reused RangeID in _meta Directory.
func (sc *SplitCoordinator) AllocateRangeID(ctx context.Context) (RangeID, error) {
	return sc.dir.AllocateRangeID(ctx)
}

// AdminSplit validates StartKey < splitKey < EndKey, commits SplitBarrier on
// parentID's PartitionHost (O(1) zero-copy metadata cut on SharedDB), boots
// R_right locally on the same SharedDB, and crash-idempotently publishes
// [R_left, R_right] to _meta Directory.
func (sc *SplitCoordinator) AdminSplit(ctx context.Context, parentID RangeID, splitKey []byte) (SplitOutcome, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return SplitOutcome{}, err
	}
	if !parentID.Valid() || len(splitKey) == 0 || splitKey[0] == 0x00 {
		return SplitOutcome{}, fmt.Errorf("%w: invalid AdminSplit args parent=%d splitKey=%x", ErrInvalidRangeLayout, parentID, splitKey)
	}

	sc.mu.Lock()
	defer sc.mu.Unlock()

	if err := sc.recoverRangeLocked(ctx, parentID); err != nil {
		return SplitOutcome{}, err
	}

	parentDesc, err := sc.lookupRangeByID(ctx, parentID)
	if err != nil {
		return SplitOutcome{}, err
	}
	if bytes.Compare(splitKey, parentDesc.StartKey) <= 0 || CompareKeyToRangeEnd(splitKey, parentDesc.EndKey) >= 0 {
		return SplitOutcome{}, fmt.Errorf("%w: splitKey %x outside interior of range %d [%x, %x)",
			ErrInvalidRangeLayout, splitKey, parentID, parentDesc.StartKey, parentDesc.EndKey)
	}

	parentHost := sc.registry.Host(parentID)
	if parentHost == nil {
		return SplitOutcome{}, fmt.Errorf("%w: parent range %d not mounted locally", ErrRangeNotFound, parentID)
	}

	newID, err := sc.AllocateRangeID(ctx)
	if err != nil {
		return SplitOutcome{}, err
	}
	nextEpoch := parentDesc.RangeEpoch + 1

	if err := sc.hook(ctx, BarrierStepBeforeCommit, parentID); err != nil {
		return SplitOutcome{}, err
	}

	payload := virtuallog.SplitBarrierPayload{
		ParentPartitionID: parentID.PartitionID(),
		NewPartitionID:    newID.PartitionID(),
		NewRangeID:        uint64(newID),
		SplitKey:          append([]byte(nil), splitKey...),
		NextRangeEpoch:    nextEpoch,
	}
	applyRes, err := parentHost.ProposeSplitBarrier(ctx, payload)
	if err != nil {
		return SplitOutcome{}, err
	}

	if err := sc.hook(ctx, BarrierStepAfterCommitBeforeBoot, parentID); err != nil {
		return SplitOutcome{}, err
	}

	leftDesc := parentDesc.Clone()
	leftDesc.EndKey = cloneCanonicalKey(splitKey)
	leftDesc.RangeEpoch = nextEpoch

	rightDesc := parentDesc.Clone()
	rightDesc.RangeID = newID
	rightDesc.StartKey = cloneCanonicalKey(splitKey)
	rightDesc.EndKey = cloneCanonicalKey(parentDesc.EndKey)
	rightDesc.RangeEpoch = nextEpoch

	if _, err := sc.registry.BootSplitRight(ctx, leftDesc, rightDesc); err != nil {
		return SplitOutcome{}, fmt.Errorf("rangedir: boot split right %d: %w", newID, err)
	}

	if err := sc.hook(ctx, BarrierStepAfterBootBeforeMeta, parentID); err != nil {
		return SplitOutcome{}, err
	}

	leftPub, rightPub, ver, err := sc.commitSplitIdempotent(ctx, parentDesc, splitKey, newID)
	if err != nil {
		return SplitOutcome{}, err
	}

	if err := sc.hook(ctx, BarrierStepAfterMetaBeforeMarkPub, parentID); err != nil {
		return SplitOutcome{}, err
	}

	if err := parentHost.MarkSplitPublished(ctx, leftPub.RangeEpoch); err != nil {
		return SplitOutcome{}, err
	}
	sc.updateCacheAfterSplit(parentDesc, leftPub, rightPub)

	if err := sc.hook(ctx, BarrierStepAfterMeta, parentID); err != nil {
		return SplitOutcome{}, err
	}

	return SplitOutcome{
		Left:          leftPub,
		Right:         rightPub,
		CatalogVer:    ver,
		ApplyDuration: applyRes.ApplyDuration,
	}, nil
}

// AdminMerge freezes/seals adjacent co-located rightID, commits MergeBarrier
// on leftID expanding bounds to [left.StartKey, right.EndKey) at
// max(left.RangeEpoch, right.RangeEpoch)+1 (fenced by R_right's sealed WAL
// watermark), publishes CommitMergeDescriptors to _meta Directory
// crash-idempotently, and retires rightID cleanly.
func (sc *SplitCoordinator) AdminMerge(ctx context.Context, leftID, rightID RangeID) (MergeOutcome, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return MergeOutcome{}, err
	}
	if !leftID.Valid() || !rightID.Valid() || leftID == rightID {
		return MergeOutcome{}, fmt.Errorf("%w: invalid AdminMerge range IDs (%d, %d)", ErrInvalidRangeLayout, leftID, rightID)
	}

	sc.mu.Lock()
	defer sc.mu.Unlock()

	if err := sc.recoverRangeLocked(ctx, leftID); err != nil {
		return MergeOutcome{}, err
	}
	if err := sc.recoverRangeLocked(ctx, rightID); err != nil {
		return MergeOutcome{}, err
	}
	return sc.executeMergeLocked(ctx, leftID, rightID, true)
}

func (sc *SplitCoordinator) executeMergeLocked(ctx context.Context, leftID, rightID RangeID, fireHooks bool) (MergeOutcome, error) {
	leftDesc, err := sc.lookupRangeByID(ctx, leftID)
	if err != nil {
		return MergeOutcome{}, err
	}
	rightDesc, err := sc.lookupRangeByID(ctx, rightID)
	if err != nil {
		return MergeOutcome{}, err
	}

	if len(leftDesc.EndKey) == 0 || !bytes.Equal(leftDesc.EndKey, rightDesc.StartKey) {
		return MergeOutcome{}, fmt.Errorf("%w: ranges %d and %d are not adjacent", ErrInvalidRangeLayout, leftID, rightID)
	}
	if !CanMergeAdjacentPolicies(leftDesc, rightDesc) {
		return MergeOutcome{}, fmt.Errorf("%w: cannot merge range %d (home=%q) and range %d (home=%q)",
			ErrPlacementAffinityMismatch, leftID, leftDesc.HomeRegion, rightID, rightDesc.HomeRegion)
	}

	if !replicaSetsEqual(leftDesc, rightDesc) {
		if sc.replicaAligner == nil {
			return MergeOutcome{}, fmt.Errorf("%w: ranges %d and %d have mismatched replica sets", ErrInvalidRangeLayout, leftID, rightID)
		}
		alignedL, alignedR, aerr := sc.replicaAligner(ctx, leftDesc, rightDesc)
		if aerr != nil {
			return MergeOutcome{}, fmt.Errorf("rangedir: align replicas before merge: %w", aerr)
		}
		leftDesc, rightDesc = alignedL, alignedR
		if !replicaSetsEqual(leftDesc, rightDesc) {
			return MergeOutcome{}, fmt.Errorf("%w: replica aligner did not produce identical replica sets", ErrInvalidRangeLayout)
		}
	}

	leftHost := sc.registry.Host(leftID)
	rightHost := sc.registry.Host(rightID)
	if leftHost == nil || rightHost == nil {
		return MergeOutcome{}, fmt.Errorf("%w: merge requires both left %d and right %d mounted locally", ErrRangeNotFound, leftID, rightID)
	}

	nextEpoch := max(leftDesc.RangeEpoch, rightDesc.RangeEpoch) + 1

	// Step 1: Seal, drain, and verify R_right's watermark BEFORE R_left commits
	// MergeBarrier (without advertising uncommitted epoch N+1 to clients).
	rightSealedWM, err := rightHost.FreezeForMerge(ctx, leftID.PartitionID(), uint64(leftID))
	if err != nil {
		return MergeOutcome{}, err
	}

	if fireHooks {
		if err := sc.hook(ctx, BarrierStepMergeAfterFreeze, leftID); err != nil {
			return MergeOutcome{}, err
		}
	}

	// Step 2: Commit MergeBarrier on leftHost carrying R_right's sealed
	// watermark so followers refuse to expand R_left before R_right drains.
	payload := virtuallog.MergeBarrierPayload{
		LeftPartitionID:  leftID.PartitionID(),
		RightPartitionID: rightID.PartitionID(),
		RightRangeID:     uint64(rightID),
		RightStartKey:    cloneCanonicalKey(rightDesc.StartKey),
		RightEndKey:      cloneCanonicalKey(rightDesc.EndKey),
		RightSealedEpoch: rightSealedWM.Epoch,
		RightSealedIndex: rightSealedWM.Index,
		NextRangeEpoch:   nextEpoch,
	}
	applyRes, err := leftHost.ProposeMergeBarrier(ctx, payload)
	if err != nil {
		return MergeOutcome{}, err
	}

	// Now that MergeBarrier has committed on R_left, update the co-located
	// in-memory R_right host with the committed MergedInto redirect hint.
	rightHost.MarkMergedInto(applyRes.Merged)

	if fireHooks {
		if err := sc.hook(ctx, BarrierStepMergeAfterCommitBeforeMeta, leftID); err != nil {
			return MergeOutcome{}, err
		}
	}

	// Step 3: Publish CommitMergeDescriptors to _meta Directory idempotently.
	mergedPub, ver, err := sc.commitMergeIdempotent(ctx, leftDesc, rightDesc)
	if err != nil {
		return MergeOutcome{}, err
	}

	if fireHooks {
		if err := sc.hook(ctx, BarrierStepAfterMetaBeforeMarkPub, leftID); err != nil {
			return MergeOutcome{}, err
		}
	}

	if err := leftHost.MarkMergePublished(ctx, mergedPub.RangeEpoch); err != nil {
		return MergeOutcome{}, err
	}
	if err := sc.registry.RetireMergedRight(ctx, rightID, mergedPub); err != nil {
		return MergeOutcome{}, err
	}
	sc.updateCacheAfterMerge(leftDesc, rightDesc, mergedPub)

	if fireHooks {
		if err := sc.hook(ctx, BarrierStepAfterMeta, leftID); err != nil {
			return MergeOutcome{}, err
		}
	}

	return MergeOutcome{
		Merged:        mergedPub,
		RetiredRight:  rightID,
		CatalogVer:    ver,
		ApplyDuration: applyRes.ApplyDuration,
	}, nil
}

// RecoverPendingBarriers finishes any SplitBarrier, MergeBarrier, or
// FrozenForMerge state affecting rangeID so the recovered leader completes
// _meta publication and range boot/retirement before serving RangeEpoch+1 writes.
func (sc *SplitCoordinator) RecoverPendingBarriers(ctx context.Context, rangeID RangeID) error {
	if ctx == nil {
		ctx = context.Background()
	}
	sc.mu.Lock()
	defer sc.mu.Unlock()
	return sc.recoverRangeLocked(ctx, rangeID)
}

// RecoverAllPending inspects all ranges in _meta Directory and completes:
//  1. Any PendingSplitBarrier (whether _meta updated before crash or not),
//  2. Any PendingMergeBarrier (whether _meta updated before crash or not), AND
//  3. Any right-hand range left FrozenForMerge before MergeBarrier committed.
func (sc *SplitCoordinator) RecoverAllPending(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	sc.mu.Lock()
	defer sc.mu.Unlock()

	snap, _, err := sc.dir.Snapshot(ctx)
	if err != nil {
		return err
	}
	// Pass 1: finish any already-committed PendingSplit / PendingMerge barriers.
	for _, d := range snap {
		if err := sc.recoverRangeLocked(ctx, d.RangeID); err != nil {
			return err
		}
	}

	// Pass 2: reload snapshot and finish any range left frozen-for-merge while
	// still present in _meta (e.g., crash at BarrierStepMergeAfterFreeze).
	snap, _, err = sc.dir.Snapshot(ctx)
	if err != nil {
		return err
	}
	for i := 0; i < len(snap); i++ {
		d := snap[i]
		host := sc.registry.Host(d.RangeID)
		if host == nil {
			continue
		}
		frozen, ok := host.FrozenForMergeState()
		if !ok {
			if meta, found, merr := host.LocalRangeMeta(); merr == nil && found && meta.FrozenForMerge != nil {
				frozen = meta.FrozenForMerge
				ok = true
			}
		}
		if !ok || frozen == nil {
			continue
		}
		leftID := RangeID(frozen.LeftRangeID)
		if !leftID.Valid() && i > 0 {
			leftID = snap[i-1].RangeID
		}
		if !leftID.Valid() {
			return fmt.Errorf("%w: frozen range %d has no valid left merge target", ErrInvalidRangeLayout, d.RangeID)
		}
		if _, err := sc.executeMergeLocked(ctx, leftID, d.RangeID, false); err != nil {
			return fmt.Errorf("rangedir: recover frozen merge (%d <- %d): %w", leftID, d.RangeID, err)
		}
	}
	return nil
}

func (sc *SplitCoordinator) recoverRangeLocked(ctx context.Context, rangeID RangeID) error {
	host := sc.registry.Host(rangeID)
	if host == nil {
		return nil
	}

	if pendingSplit, ok := host.PendingSplitBarrier(); ok {
		snap, _, err := sc.dir.Snapshot(ctx)
		if err != nil {
			return err
		}
		lIdx := findRangeID(snap, rangeID)
		if lIdx < 0 {
			return fmt.Errorf("%w: parent range %d missing from _meta during split recovery", ErrRangeNotFound, rangeID)
		}
		newID := RangeID(pendingSplit.NewRangeID)
		rIdx := findRangeID(snap, newID)

		var leftPub, rightPub RangeDescriptor
		switch {
		case rIdx == lIdx+1 &&
			bytes.Equal(snap[lIdx].EndKey, pendingSplit.SplitKey) &&
			bytes.Equal(snap[rIdx].StartKey, pendingSplit.SplitKey) &&
			snap[lIdx].RangeEpoch >= pendingSplit.NextRangeEpoch:
			// Crash occurred AFTER CommitSplitDescriptors succeeded in _meta
			// and BEFORE MarkSplitPublished cleared local PendingSplit!
			leftPub, rightPub = snap[lIdx], snap[rIdx]
			if _, err := sc.registry.BootSplitRight(ctx, leftPub, rightPub); err != nil {
				return err
			}
			if err := host.MarkSplitPublished(ctx, leftPub.RangeEpoch); err != nil {
				return err
			}
			sc.updateCacheAfterSplit(snap[lIdx], leftPub, rightPub)

		case snap[lIdx].RangeEpoch < pendingSplit.NextRangeEpoch:
			// Crash occurred AFTER SplitBarrier committed locally and BEFORE
			// _meta published CommitSplitDescriptors!
			parentDesc := snap[lIdx]
			leftPub, rightPub, _, err = sc.commitSplitIdempotent(ctx, parentDesc, pendingSplit.SplitKey, newID)
			if err != nil {
				return err
			}
			if _, err := sc.registry.BootSplitRight(ctx, leftPub, rightPub); err != nil {
				return err
			}
			if err := host.MarkSplitPublished(ctx, leftPub.RangeEpoch); err != nil {
				return err
			}
			sc.updateCacheAfterSplit(parentDesc, leftPub, rightPub)

		default:
			// _meta has already moved strictly past pendingSplit.NextRangeEpoch
			// (e.g., subsequent split/merge): clear stale PendingSplit cleanly.
			if err := host.MarkSplitPublished(ctx, pendingSplit.NextRangeEpoch); err != nil {
				return err
			}
		}
	}

	if pendingMerge, ok := host.PendingMergeBarrier(); ok {
		leftDesc, err := sc.lookupRangeByID(ctx, rangeID)
		if err != nil {
			return err
		}
		rightID := RangeID(pendingMerge.RightRangeID)
		rightDesc, rerr := sc.lookupRangeByID(ctx, rightID)
		var mergedPub RangeDescriptor
		if rerr == nil {
			var cerr error
			mergedPub, _, cerr = sc.commitMergeIdempotent(ctx, leftDesc, rightDesc)
			if cerr != nil {
				return cerr
			}
		} else if errors.Is(rerr, ErrRangeNotFound) && leftDesc.RangeEpoch >= pendingMerge.NextRangeEpoch {
			// Crash occurred AFTER CommitMergeDescriptors succeeded in _meta
			// and BEFORE MarkMergePublished cleared local PendingMerge!
			mergedPub = leftDesc
		} else {
			return rerr
		}
		if err := host.MarkMergePublished(ctx, mergedPub.RangeEpoch); err != nil {
			return err
		}
		if err := sc.registry.RetireMergedRight(ctx, rightID, mergedPub); err != nil {
			return err
		}
		sc.updateCacheAfterMerge(leftDesc, rightDesc, mergedPub)
	}
	return nil
}

func (sc *SplitCoordinator) commitSplitIdempotent(
	ctx context.Context,
	parentDesc RangeDescriptor,
	splitKey []byte,
	newID RangeID,
) (RangeDescriptor, RangeDescriptor, uint64, error) {
	left, right, ver, err := sc.dir.CommitSplitDescriptors(ctx, parentDesc.RangeID, parentDesc.RangeEpoch, splitKey, newID)
	if err == nil {
		return left, right, ver, nil
	}
	if !errors.Is(err, ErrStaleRangeEpoch) && !errors.Is(err, ErrInvalidRangeLayout) {
		return RangeDescriptor{}, RangeDescriptor{}, 0, err
	}
	snap, snapVer, serr := sc.dir.Snapshot(ctx)
	if serr != nil {
		return RangeDescriptor{}, RangeDescriptor{}, 0, err
	}
	lIdx := findRangeID(snap, parentDesc.RangeID)
	rIdx := findRangeID(snap, newID)
	if lIdx >= 0 && rIdx == lIdx+1 {
		l, r := snap[lIdx], snap[rIdx]
		if bytes.Equal(l.EndKey, splitKey) && bytes.Equal(r.StartKey, splitKey) && l.RangeEpoch >= parentDesc.RangeEpoch+1 {
			return l, r, snapVer, nil
		}
	}
	return RangeDescriptor{}, RangeDescriptor{}, 0, err
}

func (sc *SplitCoordinator) commitMergeIdempotent(
	ctx context.Context,
	leftDesc, rightDesc RangeDescriptor,
) (RangeDescriptor, uint64, error) {
	merged, ver, err := sc.dir.CommitMergeDescriptors(ctx, leftDesc.RangeID, rightDesc.RangeID, leftDesc.RangeEpoch, rightDesc.RangeEpoch)
	if err == nil {
		return merged, ver, nil
	}
	if !errors.Is(err, ErrStaleRangeEpoch) && !errors.Is(err, ErrRangeNotFound) {
		return RangeDescriptor{}, 0, err
	}
	snap, snapVer, serr := sc.dir.Snapshot(ctx)
	if serr != nil {
		return RangeDescriptor{}, 0, err
	}
	lIdx := findRangeID(snap, leftDesc.RangeID)
	rIdx := findRangeID(snap, rightDesc.RangeID)
	wantEpoch := max(leftDesc.RangeEpoch, rightDesc.RangeEpoch) + 1
	if lIdx >= 0 && rIdx < 0 && snap[lIdx].RangeEpoch >= wantEpoch && CompareRangeEnd(snap[lIdx].EndKey, rightDesc.EndKey) == 0 {
		return snap[lIdx], snapVer, nil
	}
	return RangeDescriptor{}, 0, err
}

func (sc *SplitCoordinator) lookupRangeByID(ctx context.Context, id RangeID) (RangeDescriptor, error) {
	snap, _, err := sc.dir.Snapshot(ctx)
	if err != nil {
		return RangeDescriptor{}, err
	}
	idx := findRangeID(snap, id)
	if idx < 0 {
		return RangeDescriptor{}, fmt.Errorf("%w: range %d", ErrRangeNotFound, id)
	}
	return snap[idx], nil
}

func (sc *SplitCoordinator) updateCacheAfterSplit(stale, left, right RangeDescriptor) {
	if sc.cache == nil {
		return
	}
	sc.cache.EvictAndApplyHint(stale, left)
	sc.cache.ApplyHint(right)
}

func (sc *SplitCoordinator) updateCacheAfterMerge(leftStale, rightStale, merged RangeDescriptor) {
	if sc.cache == nil {
		return
	}
	sc.cache.EvictAndApplyHint(leftStale, merged)
	if rightStale.RangeID.Valid() {
		sc.cache.EvictAndApplyHint(rightStale, merged)
	}
}

func replicaSetsEqual(a, b RangeDescriptor) bool {
	av := cloneUint64s(a.Voters)
	bv := cloneUint64s(b.Voters)
	al := cloneUint64s(a.Learners)
	bl := cloneUint64s(b.Learners)
	slices.Sort(av)
	slices.Sort(bv)
	slices.Sort(al)
	slices.Sort(bl)
	return slices.Equal(av, bv) && slices.Equal(al, bl)
}

// AutoSplitConfig configures size-threshold auto-splitting (and optional
// low-watermark auto-merging).
type AutoSplitConfig struct {
	Coordinator    *SplitCoordinator
	Directory      *Directory
	Registry       RangeHostRegistry
	SplitSizeBytes int64         // defaults to DefaultSplitSizeBytes (128 MiB)
	MergeSizeBytes int64         // optional; <= 0 disables auto-merge
	CheckInterval  time.Duration // defaults to DefaultAutoSplitInterval
	SizeEstimator  func(ctx context.Context, desc RangeDescriptor, host *virtuallog.PartitionHost) (int64, error)
	World          *dst.World
}

// AutoSplitWatcher monitors mounted ranges and triggers O(1) AdminSplit via
// replication.EstimateRangeSplitKey whenever a range exceeds SplitSizeBytes,
// and optionally merges adjacent co-located ranges below MergeSizeBytes.
type AutoSplitWatcher struct {
	coord          *SplitCoordinator
	dir            *Directory
	registry       RangeHostRegistry
	splitSizeBytes int64
	mergeSizeBytes int64
	checkInterval  time.Duration
	sizeEstimator  func(ctx context.Context, desc RangeDescriptor, host *virtuallog.PartitionHost) (int64, error)
	world          *dst.World

	mu      dst.Mutex
	running bool
	cancel  context.CancelFunc
	done    dst.Chan[struct{}]
}

// NewAutoSplitWatcher constructs an AutoSplitWatcher from cfg.
func NewAutoSplitWatcher(cfg AutoSplitConfig) (*AutoSplitWatcher, error) {
	if cfg.Coordinator == nil || cfg.Directory == nil || cfg.Registry == nil {
		return nil, fmt.Errorf("%w: AutoSplitWatcher requires Coordinator, Directory, and Registry", ErrInvalidRangeLayout)
	}
	splitBytes := cfg.SplitSizeBytes
	if splitBytes <= 0 {
		splitBytes = DefaultSplitSizeBytes
	}
	interval := cfg.CheckInterval
	if interval <= 0 {
		interval = DefaultAutoSplitInterval
	}
	return &AutoSplitWatcher{
		coord:          cfg.Coordinator,
		dir:            cfg.Directory,
		registry:       cfg.Registry,
		splitSizeBytes: splitBytes,
		mergeSizeBytes: cfg.MergeSizeBytes,
		checkInterval:  interval,
		sizeEstimator:  cfg.SizeEstimator,
		world:          dst.Or(cfg.World),
	}, nil
}

// CheckOnce evaluates every locally mounted primary range once, triggering
// AdminSplit for any range >= SplitSizeBytes (via EstimateRangeSplitKey) and
// optionally AdminMerge for adjacent co-located ranges <= MergeSizeBytes.
func (w *AutoSplitWatcher) CheckOnce(ctx context.Context) (splits int, merges int, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, 0, err
	}

	snap, _, err := w.dir.Snapshot(ctx)
	if err != nil {
		return 0, 0, err
	}

	sizes := make(map[RangeID]int64, len(snap))
	for _, d := range snap {
		host := w.registry.Host(d.RangeID)
		if host == nil || host.Role() != virtuallog.RolePrimary || host.IsRetired() {
			continue
		}
		bounds, ok := host.RangeBounds()
		if !ok {
			continue
		}
		var sz int64
		if w.sizeEstimator != nil {
			sz, err = w.sizeEstimator(ctx, d, host)
		} else {
			sz, err = EstimateRangeSizeBytes(host.DB(), bounds, w.splitSizeBytes)
		}
		if err != nil {
			return splits, merges, err
		}
		sizes[d.RangeID] = sz
		if sz >= w.splitSizeBytes {
			splitKey, found, estErr := replication.EstimateRangeSplitKey(host.DB(), bounds)
			if estErr != nil {
				return splits, merges, estErr
			}
			if found && len(splitKey) > 0 {
				if _, serr := w.coord.AdminSplit(ctx, d.RangeID, splitKey); serr == nil {
					splits++
				} else if !errors.Is(serr, ErrStaleRangeEpoch) && !errors.Is(serr, ErrInvalidRangeLayout) {
					return splits, merges, serr
				}
			}
		}
	}

	if w.mergeSizeBytes > 0 && len(snap) >= 2 && splits == 0 {
		for i := 0; i < len(snap)-1; i++ {
			left, right := snap[i], snap[i+1]
			lsz, lok := sizes[left.RangeID]
			rsz, rok := sizes[right.RangeID]
			if !lok || !rok {
				continue
			}
			if !CanMergeAdjacentPolicies(left, right) {
				continue
			}
			if !replicaSetsEqual(left, right) && !w.coord.hasReplicaAligner() {
				continue
			}
			if lsz+rsz <= w.mergeSizeBytes {
				if _, merr := w.coord.AdminMerge(ctx, left.RangeID, right.RangeID); merr == nil {
					merges++
					i++ // skip merged right neighbor
				} else if !errors.Is(merr, ErrStaleRangeEpoch) {
					return splits, merges, merr
				}
			}
		}
	}
	return splits, merges, nil
}

// Start launches the background periodic AutoSplitWatcher loop.
func (w *AutoSplitWatcher) Start(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}
	w.mu.Lock()
	if w.running {
		w.mu.Unlock()
		return
	}
	loopCtx, cancel := dst.WithCancel(w.world, ctx)
	done := dst.MakeChan[struct{}](w.world, 0)
	w.running = true
	w.cancel = cancel
	w.done = done
	w.mu.Unlock()

	w.world.Go(func() {
		defer done.Close()
		ticker := w.world.NewTicker(w.checkInterval)
		defer ticker.Stop()
		for {
			stopped := false
			dst.Select2(w.world,
				dst.OnDone(loopCtx, func() { stopped = true }),
				dst.OnRecv(ticker.C, nil),
			)
			if stopped {
				return
			}
			_, _, _ = w.CheckOnce(loopCtx)
		}
	})
}

// Stop terminates the background AutoSplitWatcher loop cleanly.
func (w *AutoSplitWatcher) Stop() {
	w.mu.Lock()
	if !w.running {
		w.mu.Unlock()
		return
	}
	cancel := w.cancel
	done := w.done
	w.running = false
	w.cancel = nil
	w.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if done != (dst.Chan[struct{}]{}) {
		_, _ = done.Recv()
	}
}

// EstimateRangeSizeBytes estimates the total user key+value bytes inside bounds
// on db, stopping early once total reaches capBytes (if capBytes > 0) so
// threshold checks never scan past the split threshold.
func EstimateRangeSizeBytes(db *treedb.DB, bounds replication.RangeBounds, capBytes int64) (int64, error) {
	if db == nil {
		return 0, fmt.Errorf("%w: db is nil", ErrInvalidRangeLayout)
	}
	if err := bounds.Validate(); err != nil {
		return 0, err
	}
	snap := db.AcquireSnapshot()
	if snap == nil {
		return 0, treedb.ErrClosed
	}
	defer func() { _ = snap.Close() }()

	rawStart, rawEnd := bounds.RawSubspaceBounds()
	it, err := snap.Iterator(rawStart, rawEnd)
	if err != nil {
		return 0, err
	}
	defer func() { _ = it.Close() }()

	var total int64
	for ; it.Valid(); it.Next() {
		total += int64(len(it.Key()) + len(it.Value()))
		if capBytes > 0 && total >= capBytes {
			return total, nil
		}
	}
	if err := it.Error(); err != nil {
		return 0, err
	}
	return total, nil
}

package virtuallog

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"

	"github.com/prince776/go-dst-kit/dst"
	"treedb.dev/replication"
)

// EpochCoordinator enforces strictly monotonic epoch progression and records
// epoch descriptors across tier promotions and demotions.
type EpochCoordinator struct {
	mu          dst.RWMutex
	current     EpochDescriptor
	history     []EpochDescriptor
	epochAtomic atomic.Uint64
	sealedFlag  atomic.Bool
}

// NewEpochCoordinator constructs an EpochCoordinator initialized at desc.
func NewEpochCoordinator(desc EpochDescriptor) (*EpochCoordinator, error) {
	if strings.TrimSpace(desc.PartitionID) == "" {
		return nil, fmt.Errorf("%w: partition_id is empty", ErrInvalidConfig)
	}
	if desc.Epoch == 0 {
		return nil, fmt.Errorf("%w: epoch must be >= 1", ErrInvalidConfig)
	}
	if desc.Tier != TierHotSafekeeper && desc.Tier != TierColdS3CAS {
		return nil, fmt.Errorf("%w: unsupported tier %q", ErrInvalidConfig, desc.Tier)
	}
	if desc.StartIndex == 0 {
		desc.StartIndex = 1
	}
	c := &EpochCoordinator{
		current: desc,
	}
	c.epochAtomic.Store(desc.Epoch)
	c.sealedFlag.Store(desc.Sealed)
	return c, nil
}

// IsSealed reports whether the current epoch is sealed via a lock-free atomic load.
func (c *EpochCoordinator) IsSealed() bool {
	if c == nil {
		return false
	}
	return c.sealedFlag.Load()
}

// EpochFast returns the current monotonic epoch via a lock-free atomic load.
func (c *EpochCoordinator) EpochFast() uint64 {
	if c == nil {
		return 0
	}
	return c.epochAtomic.Load()
}

// Current returns a copy of the active EpochDescriptor.
func (c *EpochCoordinator) Current() EpochDescriptor {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.current
}

// History returns a defensive copy of all previously sealed epoch descriptors.
func (c *EpochCoordinator) History() []EpochDescriptor {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]EpochDescriptor, len(c.history))
	copy(out, c.history)
	return out
}

// ValidateEpoch verifies that epoch matches the current active, unsealed epoch.
func (c *EpochCoordinator) ValidateEpoch(epoch uint64) error {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if epoch < c.current.Epoch {
		return fmt.Errorf("%w: got epoch %d, active epoch is %d", ErrStaleEpoch, epoch, c.current.Epoch)
	}
	if epoch > c.current.Epoch {
		return fmt.Errorf("%w: got future epoch %d, active epoch is %d", ErrFenced, epoch, c.current.Epoch)
	}
	if c.current.Sealed {
		return fmt.Errorf("%w: epoch %d is sealed at index %d", ErrEpochSealed, c.current.Epoch, c.current.SealedIndex)
	}
	return nil
}

// UpdateManifestETag records the latest manifest ETag for the current epoch.
func (c *EpochCoordinator) UpdateManifestETag(etag string) {
	c.mu.Lock()
	c.current.ManifestETag = etag
	c.mu.Unlock()
}

// MarkSealed marks the active epoch as sealed at sealedIndex.
func (c *EpochCoordinator) MarkSealed(epoch, sealedIndex uint64) (EpochDescriptor, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if epoch < c.current.Epoch {
		return EpochDescriptor{}, fmt.Errorf("%w: cannot seal epoch %d < active epoch %d", ErrStaleEpoch, epoch, c.current.Epoch)
	}
	if epoch > c.current.Epoch {
		return EpochDescriptor{}, fmt.Errorf("%w: cannot seal epoch %d > active epoch %d", ErrFenced, epoch, c.current.Epoch)
	}
	c.current.Sealed = true
	c.current.SealedIndex = sealedIndex
	c.sealedFlag.Store(true)
	return c.current, nil
}

// AdvanceEpoch archives the sealed current epoch and advances monotonically to
// current.Epoch+1 on nextTier, carrying forward manifestETag.
func (c *EpochCoordinator) AdvanceEpoch(nextTier Tier, ownerID, manifestETag string, startIndex uint64) (EpochDescriptor, error) {
	if nextTier != TierHotSafekeeper && nextTier != TierColdS3CAS {
		return EpochDescriptor{}, fmt.Errorf("%w: unsupported tier %q", ErrInvalidConfig, nextTier)
	}
	if startIndex == 0 {
		startIndex = 1
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.current.Sealed {
		return EpochDescriptor{}, fmt.Errorf("%w: current epoch %d must be sealed before advancing", ErrInvalidConfig, c.current.Epoch)
	}
	c.history = append(c.history, c.current)
	next := EpochDescriptor{
		PartitionID:  c.current.PartitionID,
		Epoch:        c.current.Epoch + 1,
		Tier:         nextTier,
		StartIndex:   startIndex,
		Sealed:       false,
		SealedIndex:  0,
		ManifestETag: manifestETag,
		OwnerID:      ownerID,
	}
	c.current = next
	c.epochAtomic.Store(next.Epoch)
	c.sealedFlag.Store(false)
	return next, nil
}

// VirtualLog coordinates epoch-fenced access to a partition's active Loglet and
// executes atomic Hot<->Cold epoch handoffs (Promote / Demote).
type VirtualLog struct {
	handoffMu dst.Mutex

	mu          dst.RWMutex
	partitionID string
	ownerID     string
	coord       *EpochCoordinator
	active      Loglet
	sealing     bool
	closed      bool
}

// NewVirtualLog constructs a VirtualLog rooted at initial with initialETag.
func NewVirtualLog(partitionID, ownerID string, initial Loglet, initialETag string) (*VirtualLog, error) {
	if strings.TrimSpace(partitionID) == "" {
		return nil, fmt.Errorf("%w: partition_id is empty", ErrInvalidConfig)
	}
	if initial == nil {
		return nil, fmt.Errorf("%w: initial loglet is nil", ErrNoActiveLoglet)
	}
	if initial.Epoch() == 0 {
		return nil, fmt.Errorf("%w: initial loglet epoch must be >= 1", ErrInvalidConfig)
	}
	coord, err := NewEpochCoordinator(EpochDescriptor{
		PartitionID:  partitionID,
		Epoch:        initial.Epoch(),
		Tier:         initial.Tier(),
		StartIndex:   1,
		ManifestETag: initialETag,
		OwnerID:      ownerID,
	})
	if err != nil {
		return nil, err
	}
	return &VirtualLog{
		partitionID: partitionID,
		ownerID:     ownerID,
		coord:       coord,
		active:      initial,
	}, nil
}

// PartitionID returns the partition identifier managed by this VirtualLog.
func (vl *VirtualLog) PartitionID() string {
	return vl.partitionID
}

// Coordinator returns the underlying EpochCoordinator.
func (vl *VirtualLog) Coordinator() *EpochCoordinator {
	return vl.coord
}

// Descriptor returns the current EpochDescriptor.
func (vl *VirtualLog) Descriptor() EpochDescriptor {
	return vl.coord.Current()
}

// Tier returns the active Loglet tier.
func (vl *VirtualLog) Tier() Tier {
	return vl.coord.Current().Tier
}

// Epoch returns the active monotonic epoch number.
func (vl *VirtualLog) Epoch() uint64 {
	return vl.coord.EpochFast()
}

// IsSealed reports whether the active epoch is sealed via a lock-free atomic load.
func (vl *VirtualLog) IsSealed() bool {
	return vl.coord.IsSealed()
}

// ActiveLoglet returns the currently attached Loglet.
func (vl *VirtualLog) ActiveLoglet() Loglet {
	vl.mu.RLock()
	defer vl.mu.RUnlock()
	return vl.active
}

// UpdateManifestETag updates the manifest ETag tracked in the active descriptor.
func (vl *VirtualLog) UpdateManifestETag(etag string) {
	vl.coord.UpdateManifestETag(etag)
}

// Append validates epoch fencing and appends env to the active Loglet.
func (vl *VirtualLog) Append(ctx context.Context, env replication.CommandEnvelope) (replication.Watermark, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return replication.Watermark{}, err
	}

	vl.mu.RLock()
	if vl.closed {
		vl.mu.RUnlock()
		return replication.Watermark{}, ErrClosed
	}
	if vl.active == nil {
		vl.mu.RUnlock()
		return replication.Watermark{}, ErrNoActiveLoglet
	}
	if vl.sealing {
		vl.mu.RUnlock()
		return replication.Watermark{}, ErrEpochSealed
	}
	cur := vl.coord.Current()
	loglet := vl.active
	vl.mu.RUnlock()

	if env.Watermark.PartitionID == "" {
		env.Watermark.PartitionID = vl.partitionID
	} else if env.Watermark.PartitionID != vl.partitionID {
		return replication.Watermark{}, fmt.Errorf("%w: envelope partition %q != virtual log partition %q", ErrInvalidConfig, env.Watermark.PartitionID, vl.partitionID)
	}

	if env.Watermark.Epoch == 0 {
		env.Watermark.Epoch = cur.Epoch
	}
	if err := vl.coord.ValidateEpoch(env.Watermark.Epoch); err != nil {
		return replication.Watermark{}, err
	}

	return loglet.Append(ctx, env)
}

// ReadRange reads committed records starting at fromIndex from the active Loglet.
func (vl *VirtualLog) ReadRange(ctx context.Context, fromIndex uint64, limit int) ([]Record, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	vl.mu.RLock()
	if vl.closed {
		vl.mu.RUnlock()
		return nil, ErrClosed
	}
	loglet := vl.active
	vl.mu.RUnlock()
	if loglet == nil {
		return nil, ErrNoActiveLoglet
	}
	return loglet.ReadRange(ctx, fromIndex, limit)
}

// Watermark returns the latest committed watermark of the active Loglet.
func (vl *VirtualLog) Watermark(ctx context.Context) (replication.Watermark, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return replication.Watermark{}, err
	}

	vl.mu.RLock()
	if vl.closed {
		vl.mu.RUnlock()
		return replication.Watermark{}, ErrClosed
	}
	loglet := vl.active
	vl.mu.RUnlock()
	if loglet == nil {
		return replication.Watermark{}, ErrNoActiveLoglet
	}
	return loglet.Watermark(ctx)
}

// Seal durably seals the current epoch on the active Loglet, rejecting all
// future appends to the epoch.
func (vl *VirtualLog) Seal(ctx context.Context) (uint64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	vl.handoffMu.Lock()
	defer vl.handoffMu.Unlock()

	vl.mu.Lock()
	if vl.closed {
		vl.mu.Unlock()
		return 0, ErrClosed
	}
	if vl.active == nil {
		vl.mu.Unlock()
		return 0, ErrNoActiveLoglet
	}
	cur := vl.coord.Current()
	if cur.Sealed {
		vl.mu.Unlock()
		return cur.SealedIndex, nil
	}
	vl.sealing = true
	loglet := vl.active
	vl.mu.Unlock()

	lastIdx, err := loglet.Seal(ctx)
	if err != nil {
		vl.mu.Lock()
		if !vl.coord.Current().Sealed {
			vl.sealing = false
		}
		vl.mu.Unlock()
		return 0, err
	}
	if _, err := vl.coord.MarkSealed(cur.Epoch, lastIdx); err != nil {
		return 0, err
	}
	return lastIdx, nil
}

// Handoff executes the 3-phase epoch handoff state machine:
//  1. Seal the current epoch E on the active Loglet so no new appends can commit.
//  2. Invoke cutFn (when non-nil) to drain committed tail records up to the
//     sealed watermark and export a durable CAS-fenced snapshot cut.
//  3. Construct epoch E+1 via nextFactory, verify monotonic epoch == E+1,
//     advance EpochCoordinator carrying forward the new ManifestETag, swap the
//     active Loglet, and close the sealed Loglet.
func (vl *VirtualLog) Handoff(ctx context.Context, nextFactory LogletFactory, cutFn SnapshotCutFunc) (EpochDescriptor, error) {
	return vl.handoff(ctx, "", "", nextFactory, cutFn)
}

// Promote transitions the VirtualLog from TierColdS3CAS (epoch E) to
// TierHotSafekeeper (epoch E+1).
func (vl *VirtualLog) Promote(ctx context.Context, nextFactory LogletFactory, cutFn SnapshotCutFunc) (EpochDescriptor, error) {
	return vl.handoff(ctx, TierColdS3CAS, TierHotSafekeeper, nextFactory, cutFn)
}

// Demote transitions the VirtualLog from TierHotSafekeeper (epoch E) to
// TierColdS3CAS (epoch E+1).
func (vl *VirtualLog) Demote(ctx context.Context, nextFactory LogletFactory, cutFn SnapshotCutFunc) (EpochDescriptor, error) {
	return vl.handoff(ctx, TierHotSafekeeper, TierColdS3CAS, nextFactory, cutFn)
}

func (vl *VirtualLog) handoff(
	ctx context.Context,
	wantFromTier Tier,
	wantToTier Tier,
	nextFactory LogletFactory,
	cutFn SnapshotCutFunc,
) (EpochDescriptor, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return EpochDescriptor{}, err
	}
	if nextFactory == nil {
		return EpochDescriptor{}, fmt.Errorf("%w: nextFactory is nil", ErrInvalidConfig)
	}

	vl.handoffMu.Lock()
	defer vl.handoffMu.Unlock()

	vl.mu.Lock()
	if vl.closed {
		vl.mu.Unlock()
		return EpochDescriptor{}, ErrClosed
	}
	if vl.active == nil {
		vl.mu.Unlock()
		return EpochDescriptor{}, ErrNoActiveLoglet
	}
	cur := vl.coord.Current()
	if wantFromTier != "" && cur.Tier != wantFromTier {
		vl.mu.Unlock()
		return EpochDescriptor{}, fmt.Errorf("%w: active tier is %q, expected %q", ErrInvalidTierTransition, cur.Tier, wantFromTier)
	}
	vl.sealing = true
	oldLoglet := vl.active
	vl.mu.Unlock()

	// Phase 1: Seal current epoch E.
	lastIdx := cur.SealedIndex
	if !cur.Sealed {
		var err error
		lastIdx, err = oldLoglet.Seal(ctx)
		if err != nil {
			vl.mu.Lock()
			if !vl.coord.Current().Sealed {
				vl.sealing = false
			}
			vl.mu.Unlock()
			return EpochDescriptor{}, fmt.Errorf("virtuallog: seal epoch %d: %w", cur.Epoch, err)
		}
		if _, err := vl.coord.MarkSealed(cur.Epoch, lastIdx); err != nil {
			return EpochDescriptor{}, err
		}
	}

	sealedWM, err := oldLoglet.Watermark(ctx)
	if err != nil {
		return EpochDescriptor{}, fmt.Errorf("virtuallog: read sealed watermark for epoch %d: %w", cur.Epoch, err)
	}
	if sealedWM.PartitionID == "" {
		sealedWM.PartitionID = vl.partitionID
	}
	if sealedWM.Epoch == 0 {
		sealedWM.Epoch = cur.Epoch
	}
	if sealedWM.Index < lastIdx {
		sealedWM.Index = lastIdx
	}

	// Phase 2: Drain / flush and export durable CAS-fenced snapshot cut.
	newETag := vl.coord.Current().ManifestETag
	if cutFn != nil {
		cutETag, cutErr := cutFn(ctx, oldLoglet, sealedWM)
		if cutErr != nil {
			return EpochDescriptor{}, fmt.Errorf("virtuallog: snapshot cut at epoch %d: %w", cur.Epoch, cutErr)
		}
		if cutETag != "" {
			newETag = cutETag
			vl.coord.UpdateManifestETag(newETag)
		}
	}

	// Phase 3: Advance to epoch E+1 on target Loglet.
	nextEpoch := cur.Epoch + 1
	nextLoglet, err := nextFactory(ctx, nextEpoch)
	if err != nil {
		return EpochDescriptor{}, fmt.Errorf("virtuallog: create epoch %d loglet: %w", nextEpoch, err)
	}
	if nextLoglet == nil {
		return EpochDescriptor{}, fmt.Errorf("%w: nextFactory returned nil loglet for epoch %d", ErrNoActiveLoglet, nextEpoch)
	}
	if nextLoglet.Epoch() != nextEpoch {
		_ = nextLoglet.Close()
		return EpochDescriptor{}, fmt.Errorf("%w: next loglet epoch %d != expected %d", ErrInvalidConfig, nextLoglet.Epoch(), nextEpoch)
	}
	if wantToTier != "" && nextLoglet.Tier() != wantToTier {
		_ = nextLoglet.Close()
		return EpochDescriptor{}, fmt.Errorf("%w: next loglet tier is %q, expected %q", ErrInvalidTierTransition, nextLoglet.Tier(), wantToTier)
	}

	vl.mu.Lock()
	if vl.closed {
		vl.mu.Unlock()
		_ = nextLoglet.Close()
		return EpochDescriptor{}, ErrClosed
	}
	nextDesc, err := vl.coord.AdvanceEpoch(nextLoglet.Tier(), vl.ownerID, newETag, 1)
	if err != nil {
		vl.mu.Unlock()
		_ = nextLoglet.Close()
		return EpochDescriptor{}, err
	}
	vl.active = nextLoglet
	vl.sealing = false
	vl.mu.Unlock()

	_ = oldLoglet.Close()
	return nextDesc, nil
}

// Close closes the active Loglet and marks the VirtualLog closed.
func (vl *VirtualLog) Close() error {
	vl.handoffMu.Lock()
	defer vl.handoffMu.Unlock()

	vl.mu.Lock()
	if vl.closed {
		vl.mu.Unlock()
		return nil
	}
	vl.closed = true
	active := vl.active
	vl.mu.Unlock()

	if active != nil {
		return active.Close()
	}
	return nil
}

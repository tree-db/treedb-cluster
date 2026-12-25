package rangedir

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/prince776/go-dst-kit/dst"
)

// rangeTableSnapshot is an immutable, StartKey-sorted table published via
// atomic.Pointer so Lookup and LookupSpan are 100% lock-free.
type rangeTableSnapshot struct {
	startPrefixes []uint64
	ranges        []RangeDescriptor
}

func buildSnapshot(ranges []RangeDescriptor) *rangeTableSnapshot {
	if len(ranges) == 0 {
		return &rangeTableSnapshot{}
	}
	prefixes := make([]uint64, len(ranges))
	for i := range ranges {
		prefixes[i] = keyPrefix8(ranges[i].StartKey)
	}
	return &rangeTableSnapshot{startPrefixes: prefixes, ranges: ranges}
}

type epochFloor struct {
	startKey []byte
	endKey   []byte
	epoch    uint64
}

func (f epochFloor) overlaps(start, end []byte) bool {
	return (len(end) == 0 || bytes.Compare(f.startKey, end) < 0) &&
		(len(f.endKey) == 0 || bytes.Compare(start, f.endKey) < 0)
}

type refreshCall struct {
	done       dst.Chan[struct{}]
	world      *dst.World
	cancelFunc context.CancelFunc
	waiters    int
	err        error
}

// RangeCache caches RangeDescriptors behind an atomic.Pointer for lock-free
// O(log R), 0-alloc Lookup on the hot path, synchronizing cold-path updates
// and singleflight refreshes under cold locks.
type RangeCache struct {
	dir               *Directory
	snap              atomic.Pointer[rangeTableSnapshot]
	updateMu          dst.Mutex
	maxCatalogVersion uint64
	evictedFloors     []epochFloor
	sfMu              dst.Mutex
	sfInFlight        *refreshCall
}

// NewRangeCache constructs an empty RangeCache optionally backed by dir.
func NewRangeCache(dir *Directory) *RangeCache {
	c := &RangeCache{dir: dir}
	c.snap.Store(&rangeTableSnapshot{})
	return c
}

// Lookup resolves key in O(log R) with zero locks and zero heap allocations
// on cache hits. Returned slice headers reference immutable snapshot backing
// arrays and must be treated as read-only (call Clone before mutating).
func (c *RangeCache) Lookup(key []byte) (RangeDescriptor, bool) {
	if c == nil {
		return RangeDescriptor{}, false
	}
	snap := c.snap.Load()
	if snap == nil || len(snap.ranges) == 0 {
		return RangeDescriptor{}, false
	}
	idx := upperBoundPrefix(snap.startPrefixes, snap.ranges, key) - 1
	if idx < 0 || (len(snap.ranges[idx].EndKey) > 0 && bytes.Compare(key, snap.ranges[idx].EndKey) >= 0) {
		return RangeDescriptor{}, false
	}
	return snap.ranges[idx], true
}

// LookupSpan returns all cached RangeDescriptors overlapping [start, end)
// (len(end) == 0 denotes +infinity) and whether they contiguously cover [start, end).
// Returned RangeDescriptor slice fields reference immutable snapshot backing
// arrays and must be treated as read-only (call Clone before mutating).
func (c *RangeCache) LookupSpan(start, end []byte) ([]RangeDescriptor, bool) {
	if c == nil || (len(end) > 0 && bytes.Compare(start, end) >= 0) {
		return nil, false
	}
	snap := c.snap.Load()
	if snap == nil || len(snap.ranges) == 0 {
		return nil, false
	}
	idx := upperBoundPrefix(snap.startPrefixes, snap.ranges, start) - 1
	if idx < 0 {
		idx = 0
	} else if len(snap.ranges[idx].EndKey) > 0 && bytes.Compare(start, snap.ranges[idx].EndKey) >= 0 {
		idx++
	}
	var out []RangeDescriptor
	for i := idx; i < len(snap.ranges); i++ {
		if len(end) > 0 && bytes.Compare(snap.ranges[i].StartKey, end) >= 0 {
			break
		}
		out = append(out, snap.ranges[i])
	}
	if len(out) == 0 {
		return nil, false
	}
	complete := bytes.Compare(out[0].StartKey, start) <= 0 && CompareRangeEnd(out[len(out)-1].EndKey, end) >= 0
	for i := 0; complete && i < len(out)-1; i++ {
		complete = len(out[i].EndKey) > 0 && bytes.Equal(out[i].EndKey, out[i+1].StartKey)
	}
	return out, complete
}

// Len returns the number of descriptors currently cached.
func (c *RangeCache) Len() int {
	if c == nil {
		return 0
	}
	if snap := c.snap.Load(); snap != nil {
		return len(snap.ranges)
	}
	return 0
}

// Snapshot returns a deep-cloned copy of the currently cached descriptors.
func (c *RangeCache) Snapshot() []RangeDescriptor {
	if c == nil {
		return nil
	}
	if snap := c.snap.Load(); snap != nil && len(snap.ranges) > 0 {
		return cloneDescriptors(snap.ranges)
	}
	return nil
}

// ReplaceAll validates descs as a contiguous layout and atomically replaces the cache.
func (c *RangeCache) ReplaceAll(descs []RangeDescriptor) error {
	if c == nil {
		return fmt.Errorf("%w: nil range cache", ErrInvalidRangeLayout)
	}
	cloned := cloneDescriptors(descs)
	if err := ValidateContiguousLayout(cloned); err != nil {
		return err
	}
	c.updateMu.Lock()
	c.maxCatalogVersion, c.evictedFloors = 0, nil
	c.snap.Store(buildSnapshot(cloned))
	c.updateMu.Unlock()
	return nil
}

// ApplyHint inserts hint iff it is valid and its RangeEpoch strictly exceeds
// every overlapping/same-RangeID cached descriptor and evicted span floor.
func (c *RangeCache) ApplyHint(hint RangeDescriptor) bool {
	return c.EvictAndApplyHint(RangeDescriptor{}, hint)
}

// EvictAndApplyHint atomically evicts stale (if cached RangeEpoch <= stale.RangeEpoch)
// and inserts hint (if valid and strictly dominating the pre-eviction snapshot and
// evicted span floors). Returns true if the cache changed.
func (c *RangeCache) EvictAndApplyHint(stale RangeDescriptor, hint RangeDescriptor) bool {
	if c == nil {
		return false
	}
	hintValid := hint.Validate() == nil
	var canonHint RangeDescriptor
	if hintValid {
		canonHint = hint.Clone()
	}
	c.updateMu.Lock()
	defer c.updateMu.Unlock()

	cur := c.currentRangesLocked()
	canApplyHint := hintValid && dominates(cur, c.evictedFloors, canonHint, true)
	if canApplyHint && stale.RangeID.Valid() &&
		(stale.RangeID == canonHint.RangeID || stale.OverlapsSpan(canonHint.StartKey, canonHint.EndKey)) &&
		canonHint.RangeEpoch <= stale.RangeEpoch {
		canApplyHint = false
	}

	changed := false
	working := make([]RangeDescriptor, 0, len(cur)+1)
	var evicted []RangeDescriptor
	for _, e := range cur {
		evictStale := stale.RangeID.Valid() && e.RangeID == stale.RangeID && e.RangeEpoch <= stale.RangeEpoch
		evictHint := canApplyHint && (e.RangeID == canonHint.RangeID || e.OverlapsSpan(canonHint.StartKey, canonHint.EndKey))
		if evictStale || evictHint {
			changed = true
			evicted = append(evicted, e)
			continue
		}
		working = append(working, e)
	}
	if canApplyHint {
		working = insertSorted(working, canonHint)
		changed = true
	}
	if !changed {
		return false
	}
	c.recordEvictedFloorsLocked(evicted)
	c.pruneFloorsLocked(working)
	c.snap.Store(buildSnapshot(working))
	return true
}

// Refresh fetches the authoritative catalog from Directory with singleflight
// coalescing so concurrent cache misses share one MetadataStore read. The shared
// fetch is decoupled from individual caller cancellations/deadlines while other
// waiters remain live, and cancels promptly if all waiters leave.
func (c *RangeCache) Refresh(ctx context.Context) error {
	if c == nil || c.dir == nil {
		return ErrRangeNotFound
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	for {
		c.sfMu.Lock()
		call := c.sfInFlight
		if call != nil {
			call.waiters++
			c.sfMu.Unlock()
		} else {
			w := dst.Or(dst.Current())
			fetchCtx, fetchCancel := dst.WithCancel(w, context.WithoutCancel(ctx))
			call = &refreshCall{
				done:       dst.MakeChan[struct{}](w, 0),
				world:      w,
				cancelFunc: fetchCancel,
				waiters:    1,
			}
			c.sfInFlight = call
			c.sfMu.Unlock()

			w.Go(func() {
				defer func() {
					if r := recover(); r != nil {
						call.err = fmt.Errorf("rangedir: refresh panic: %v", r)
					}
					fetchCancel()
					c.sfMu.Lock()
					if c.sfInFlight == call {
						c.sfInFlight = nil
					}
					call.done.Close()
					c.sfMu.Unlock()
				}()
				descs, version, err := c.dir.Snapshot(fetchCtx)
				if err == nil {
					c.mergeDirectorySnapshot(descs, version)
				}
				call.err = err
			})
		}

		var ctxErr error
		dst.Select2(call.world, dst.OnRecv(call.done, nil), dst.OnDone(ctx, func() { ctxErr = ctx.Err() }))
		if ctxErr != nil {
			c.sfMu.Lock()
			call.waiters--
			if call.waiters == 0 && c.sfInFlight == call {
				c.sfInFlight = nil
				call.cancelFunc()
			}
			c.sfMu.Unlock()
			return ctxErr
		}
		if call.err != nil && ctx.Err() == nil && errors.Is(call.err, context.Canceled) {
			continue
		}
		return call.err
	}
}

// Resolve returns the cached RangeDescriptor covering key on the lock-free fast
// path, or triggers a singleflight Refresh from Directory on cache miss.
// Returned RangeDescriptor slice fields reference immutable snapshot backing
// arrays and must be treated as read-only (call Clone before mutating).
func (c *RangeCache) Resolve(ctx context.Context, key []byte) (RangeDescriptor, error) {
	if desc, ok := c.Lookup(key); ok {
		return desc, nil
	}
	if err := c.Refresh(ctx); err != nil {
		return RangeDescriptor{}, err
	}
	if desc, ok := c.Lookup(key); ok {
		return desc, nil
	}
	return RangeDescriptor{}, fmt.Errorf("%w: key %x not found after refresh", ErrRangeNotFound, key)
}

// ExecuteWithRetry resolves key, invokes fn, and heals the cache on
// *RangeEpochMismatchError up to maxRetries retry hops (also applying the hint
// on the final attempt before returning so subsequent requests benefit).
// The descriptor passed to fn references immutable snapshot backing slices and
// must be treated as read-only (call Clone before mutating).
func (c *RangeCache) ExecuteWithRetry(ctx context.Context, key []byte, maxRetries int, fn func(desc RangeDescriptor) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if c == nil || fn == nil {
		return fmt.Errorf("%w: nil cache or callback", ErrInvalidRangeLayout)
	}
	if maxRetries < 0 {
		maxRetries = 0
	}
	for attempt := 0; attempt <= maxRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		desc, err := c.Resolve(ctx, key)
		if err != nil {
			return err
		}
		err = fn(desc)
		if err == nil {
			return nil
		}
		var mismatch *RangeEpochMismatchError
		if !errors.As(err, &mismatch) {
			return err
		}
		c.EvictAndApplyHint(desc, mismatch.Actual)
		if attempt == maxRetries {
			return err
		}
	}
	return ErrRangeEpochMismatch
}

func (c *RangeCache) mergeDirectorySnapshot(descs []RangeDescriptor, version uint64) {
	c.updateMu.Lock()
	defer c.updateMu.Unlock()

	if version > 0 && version < c.maxCatalogVersion {
		return
	}
	cur := c.currentRangesLocked()
	if snapshotDominatesAll(cur, c.evictedFloors, descs) {
		c.maxCatalogVersion, c.evictedFloors = max(c.maxCatalogVersion, version), nil
		c.snap.Store(buildSnapshot(cloneDescriptors(descs)))
		return
	}
	working, changed := cur, false
	for i := range descs {
		cand := descs[i].Clone()
		if !dominates(working, c.evictedFloors, cand, false) {
			continue
		}
		next, evicted := replaceDominated(working, cand)
		c.recordEvictedFloorsLocked(evicted)
		working, changed = next, true
	}
	c.maxCatalogVersion = max(c.maxCatalogVersion, version)
	if changed {
		c.pruneFloorsLocked(working)
		c.snap.Store(buildSnapshot(working))
	}
}

func (c *RangeCache) currentRangesLocked() []RangeDescriptor {
	if snap := c.snap.Load(); snap != nil {
		return snap.ranges
	}
	return nil
}

func (c *RangeCache) recordEvictedFloorsLocked(evicted []RangeDescriptor) {
	for _, e := range evicted {
		c.evictedFloors = subtractFloors(c.evictedFloors, e.StartKey, e.EndKey, e.RangeEpoch)
		rem := []epochFloor{{startKey: e.StartKey, endKey: e.EndKey, epoch: e.RangeEpoch}}
		for _, f := range c.evictedFloors {
			if f.epoch >= e.RangeEpoch && f.overlaps(e.StartKey, e.EndKey) {
				rem = subtractFloors(rem, f.startKey, f.endKey, e.RangeEpoch)
				if len(rem) == 0 {
					break
				}
			}
		}
		for _, r := range rem {
			c.evictedFloors = insertFloorSorted(c.evictedFloors, r)
		}
	}
	c.evictedFloors = coalesceFloors(c.evictedFloors)
}

func (c *RangeCache) pruneFloorsLocked(ranges []RangeDescriptor) {
	if len(c.evictedFloors) == 0 {
		return
	}
	for _, r := range ranges {
		c.evictedFloors = subtractFloors(c.evictedFloors, r.StartKey, r.EndKey, r.RangeEpoch)
		if len(c.evictedFloors) == 0 {
			return
		}
	}
	c.evictedFloors = coalesceFloors(c.evictedFloors)
}

func subtractFloors(floors []epochFloor, start, end []byte, upToEpoch uint64) []epochFloor {
	if len(floors) == 0 {
		return nil
	}
	out := make([]epochFloor, 0, len(floors))
	for _, f := range floors {
		if f.epoch > upToEpoch || !f.overlaps(start, end) {
			out = append(out, f)
			continue
		}
		if bytes.Compare(f.startKey, start) < 0 {
			out = append(out, epochFloor{startKey: f.startKey, endKey: start, epoch: f.epoch})
		}
		if len(end) > 0 && CompareRangeEnd(end, f.endKey) < 0 {
			out = append(out, epochFloor{startKey: end, endKey: f.endKey, epoch: f.epoch})
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func insertFloorSorted(floors []epochFloor, f epochFloor) []epochFloor {
	lo, hi := 0, len(floors)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if bytes.Compare(floors[mid].startKey, f.startKey) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	floors = append(floors, epochFloor{})
	copy(floors[lo+1:], floors[lo:])
	floors[lo] = f
	return floors
}

func coalesceFloors(floors []epochFloor) []epochFloor {
	if len(floors) <= 1 {
		return floors
	}
	out := floors[:1]
	for _, f := range floors[1:] {
		last := &out[len(out)-1]
		if last.epoch == f.epoch && len(last.endKey) > 0 && bytes.Equal(last.endKey, f.startKey) {
			last.endKey = f.endKey
			continue
		}
		out = append(out, f)
	}
	if len(out) < len(floors) {
		clear(floors[len(out):])
	}
	return out
}

func snapshotDominatesAll(cur []RangeDescriptor, floors []epochFloor, descs []RangeDescriptor) bool {
	for i := range descs {
		d := descs[i]
		for _, e := range cur {
			if (e.RangeID == d.RangeID || e.OverlapsSpan(d.StartKey, d.EndKey)) && e.RangeEpoch > d.RangeEpoch {
				return false
			}
		}
		for _, f := range floors {
			if f.overlaps(d.StartKey, d.EndKey) && f.epoch > d.RangeEpoch {
				return false
			}
		}
	}
	return true
}

func dominates(cur []RangeDescriptor, floors []epochFloor, cand RangeDescriptor, strictFloor bool) bool {
	for _, e := range cur {
		if (e.RangeID == cand.RangeID || e.OverlapsSpan(cand.StartKey, cand.EndKey)) && e.RangeEpoch >= cand.RangeEpoch {
			return false
		}
	}
	for _, f := range floors {
		if !f.overlaps(cand.StartKey, cand.EndKey) {
			continue
		}
		if (strictFloor && f.epoch >= cand.RangeEpoch) || (!strictFloor && f.epoch > cand.RangeEpoch) {
			return false
		}
	}
	return true
}

func replaceDominated(cur []RangeDescriptor, desc RangeDescriptor) ([]RangeDescriptor, []RangeDescriptor) {
	next := make([]RangeDescriptor, 0, len(cur)+1)
	var evicted []RangeDescriptor
	for _, e := range cur {
		if e.RangeID == desc.RangeID || e.OverlapsSpan(desc.StartKey, desc.EndKey) {
			evicted = append(evicted, e)
			continue
		}
		next = append(next, e)
	}
	return insertSorted(next, desc), evicted
}

func insertSorted(ranges []RangeDescriptor, desc RangeDescriptor) []RangeDescriptor {
	lo, hi := 0, len(ranges)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if bytes.Compare(ranges[mid].StartKey, desc.StartKey) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	ranges = append(ranges, RangeDescriptor{})
	copy(ranges[lo+1:], ranges[lo:])
	ranges[lo] = desc
	return ranges
}

func upperBoundPrefix(prefixes []uint64, ranges []RangeDescriptor, key []byte) int {
	kp := keyPrefix8(key)
	lo, hi := 0, len(prefixes)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		mp := prefixes[mid]
		if mp < kp || (mp == kp && bytes.Compare(ranges[mid].StartKey, key) <= 0) {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

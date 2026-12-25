package rangedir

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

const (
	catalogSchemaVersion = 1
	maxCASRetries        = 64
)

type catalogDocument struct {
	SchemaVersion uint32            `json:"schema_version"`
	Version       uint64            `json:"version"`
	MaxRangeID    uint64            `json:"max_range_id,omitempty"`
	Ranges        []RangeDescriptor `json:"ranges"`
}

// Directory manages the authoritative contiguous range catalog over a
// CAS-fenced controlplane.MetadataStore. Every mutation commits atomically in
// a single CompareAndSwap so readers never observe gaps or overlaps.
type Directory struct {
	store controlplane.MetadataStore
}

// NewDirectory constructs a Directory backed by store.
func NewDirectory(store controlplane.MetadataStore) (*Directory, error) {
	if store == nil {
		return nil, fmt.Errorf("%w: metadata store is nil", ErrInvalidRangeLayout)
	}
	return &Directory{store: store}, nil
}

// BootstrapInitialRange atomically creates the initial ["", +inf) catalog.
// Repeating with an identical descriptor is idempotent; conflicting catalogs fail closed.
func (d *Directory) BootstrapInitialRange(ctx context.Context, initial RangeDescriptor) (RangeDescriptor, uint64, error) {
	canon := initial.Clone()
	if err := ValidateContiguousLayout([]RangeDescriptor{canon}); err != nil {
		return RangeDescriptor{}, 0, err
	}
	var out RangeDescriptor
	_, ver, err := d.runCAS(ctx, true, func(doc *catalogDocument, exists bool) ([]RangeDescriptor, bool, error) {
		if exists {
			if len(doc.Ranges) == 1 && doc.Ranges[0].Equal(canon) {
				out = doc.Ranges[0].Clone()
				return doc.Ranges, false, nil
			}
			return nil, false, fmt.Errorf("%w: range catalog already bootstrapped (version=%d ranges=%d)",
				ErrInvalidRangeLayout, doc.Version, len(doc.Ranges))
		}
		out = canon.Clone()
		return []RangeDescriptor{canon}, true, nil
	})
	if err != nil {
		return RangeDescriptor{}, 0, err
	}
	return out.Clone(), ver, nil
}

// Snapshot loads and validates the latest committed contiguous range catalog.
func (d *Directory) Snapshot(ctx context.Context) ([]RangeDescriptor, uint64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	_, _, doc, exists, err := d.loadCatalog(ctx)
	if err != nil {
		return nil, 0, err
	}
	if !exists {
		return nil, 0, ErrRangeNotFound
	}
	return cloneDescriptors(doc.Ranges), doc.Version, nil
}

// Lookup resolves the authoritative RangeDescriptor covering key in O(log R).
func (d *Directory) Lookup(ctx context.Context, key []byte) (RangeDescriptor, error) {
	ranges, _, err := d.Snapshot(ctx)
	if err != nil {
		return RangeDescriptor{}, err
	}
	idx, ok := findDescriptorIndex(ranges, key)
	if !ok {
		return RangeDescriptor{}, fmt.Errorf("%w: no range covers key %x", ErrRangeNotFound, key)
	}
	return ranges[idx], nil
}

// CommitSplitDescriptors atomically splits parentID [S, E) at splitKey into
// left [S, splitKey) (parentID) and right [splitKey, E) (rightRangeID) at epoch+1.
func (d *Directory) CommitSplitDescriptors(
	ctx context.Context, parentID RangeID, expectedEpoch uint64, splitKey []byte, rightRangeID RangeID,
) (left, right RangeDescriptor, version uint64, err error) {
	if !parentID.Valid() || !rightRangeID.Valid() || parentID == rightRangeID || len(splitKey) == 0 {
		return RangeDescriptor{}, RangeDescriptor{}, 0, fmt.Errorf("%w: invalid split args parent=%d right=%d", ErrInvalidRangeLayout, parentID, rightRangeID)
	}
	var outLeft, outRight RangeDescriptor
	_, ver, err := d.runCAS(ctx, false, func(doc *catalogDocument, _ bool) ([]RangeDescriptor, bool, error) {
		if findRangeID(doc.Ranges, rightRangeID) >= 0 {
			return nil, false, fmt.Errorf("%w: right range_id %d already exists", ErrInvalidRangeLayout, rightRangeID)
		}
		parentIdx := findRangeID(doc.Ranges, parentID)
		if parentIdx < 0 {
			return nil, false, fmt.Errorf("%w: parent range %d", ErrRangeNotFound, parentID)
		}
		parent := doc.Ranges[parentIdx]
		if parent.RangeEpoch != expectedEpoch {
			return nil, false, fmt.Errorf("%w: range %d expected epoch %d, actual %d", ErrStaleRangeEpoch, parentID, expectedEpoch, parent.RangeEpoch)
		}
		if bytes.Compare(splitKey, parent.StartKey) <= 0 || CompareKeyToRangeEnd(splitKey, parent.EndKey) >= 0 {
			return nil, false, fmt.Errorf("%w: split key %x outside interior of range %d", ErrInvalidRangeLayout, splitKey, parentID)
		}
		nextEpoch := expectedEpoch + 1
		l, r := parent.Clone(), parent.Clone()
		l.EndKey, l.RangeEpoch = cloneCanonicalKey(splitKey), nextEpoch
		r.RangeID, r.StartKey, r.EndKey, r.RangeEpoch = rightRangeID, cloneCanonicalKey(splitKey), cloneCanonicalKey(parent.EndKey), nextEpoch

		next := make([]RangeDescriptor, 0, len(doc.Ranges)+1)
		next = append(next, doc.Ranges[:parentIdx]...)
		next = append(next, l, r)
		next = append(next, doc.Ranges[parentIdx+1:]...)
		outLeft, outRight = l, r
		return next, true, nil
	})
	if err != nil {
		return RangeDescriptor{}, RangeDescriptor{}, 0, err
	}
	return outLeft.Clone(), outRight.Clone(), ver, nil
}

// CommitMergeDescriptors atomically merges contiguous leftID [S, M) and
// rightID [M, E) into leftID [S, E) at max(expectedLeftEpoch, expectedRightEpoch)+1.
func (d *Directory) CommitMergeDescriptors(
	ctx context.Context, leftID, rightID RangeID, expectedLeftEpoch, expectedRightEpoch uint64,
) (merged RangeDescriptor, version uint64, err error) {
	if !leftID.Valid() || !rightID.Valid() || leftID == rightID {
		return RangeDescriptor{}, 0, fmt.Errorf("%w: invalid merge range IDs left=%d right=%d", ErrInvalidRangeLayout, leftID, rightID)
	}
	var outMerged RangeDescriptor
	_, ver, err := d.runCAS(ctx, false, func(doc *catalogDocument, _ bool) ([]RangeDescriptor, bool, error) {
		leftIdx, rightIdx := findRangeID(doc.Ranges, leftID), findRangeID(doc.Ranges, rightID)
		if leftIdx < 0 || rightIdx < 0 {
			return nil, false, fmt.Errorf("%w: merge ranges (%d, %d)", ErrRangeNotFound, leftID, rightID)
		}
		left, right := doc.Ranges[leftIdx], doc.Ranges[rightIdx]
		if left.RangeEpoch != expectedLeftEpoch || right.RangeEpoch != expectedRightEpoch {
			return nil, false, fmt.Errorf("%w: merge epoch mismatch", ErrStaleRangeEpoch)
		}
		if rightIdx != leftIdx+1 || len(left.EndKey) == 0 || !bytes.Equal(left.EndKey, right.StartKey) {
			return nil, false, fmt.Errorf("%w: ranges %d and %d are not contiguous neighbors", ErrInvalidRangeLayout, leftID, rightID)
		}
		if !SamePlacementAffinity(left, right) {
			return nil, false, fmt.Errorf("%w: cannot merge range %d (home=%q) and range %d (home=%q)",
				ErrPlacementAffinityMismatch, leftID, left.HomeRegion, rightID, right.HomeRegion)
		}
		m := left.Clone()
		m.EndKey, m.RangeEpoch = cloneCanonicalKey(right.EndKey), max(left.RangeEpoch, right.RangeEpoch)+1
		next := make([]RangeDescriptor, 0, len(doc.Ranges)-1)
		next = append(next, doc.Ranges[:leftIdx]...)
		next = append(next, m)
		next = append(next, doc.Ranges[rightIdx+1:]...)
		outMerged = m
		return next, true, nil
	})
	if err != nil {
		return RangeDescriptor{}, 0, err
	}
	return outMerged.Clone(), ver, nil
}

// UpdateRangeReplicas atomically updates membership, leaseholder, consensusEpoch,
// and tier for range id, bumping RangeEpoch = expectedEpoch + 1.
func (d *Directory) UpdateRangeReplicas(
	ctx context.Context, id RangeID, expectedEpoch uint64,
	voters, learners []uint64, leaseholder uint64, consensusEpoch uint64, tier virtuallog.Tier,
) (RangeDescriptor, uint64, error) {
	if !id.Valid() {
		return RangeDescriptor{}, 0, fmt.Errorf("%w: range_id must be >= 1", ErrInvalidRangeLayout)
	}
	var outUpdated RangeDescriptor
	_, ver, err := d.runCAS(ctx, false, func(doc *catalogDocument, _ bool) ([]RangeDescriptor, bool, error) {
		idx := findRangeID(doc.Ranges, id)
		if idx < 0 {
			return nil, false, fmt.Errorf("%w: range %d", ErrRangeNotFound, id)
		}
		cur := doc.Ranges[idx]
		if cur.RangeEpoch != expectedEpoch || consensusEpoch < cur.ConsensusEpoch {
			return nil, false, fmt.Errorf("%w: range %d epoch/consensus mismatch", ErrStaleRangeEpoch, id)
		}
		updated := cur.Clone()
		updated.RangeEpoch, updated.ConsensusEpoch = expectedEpoch+1, consensusEpoch
		updated.Voters, updated.Learners = cloneUint64s(voters), cloneUint64s(learners)
		updated.LeaseholderNodeID, updated.Tier = leaseholder, tier
		if err := updated.Validate(); err != nil {
			return nil, false, err
		}
		next := cloneDescriptors(doc.Ranges)
		next[idx] = updated
		outUpdated = updated
		return next, true, nil
	})
	if err != nil {
		return RangeDescriptor{}, 0, err
	}
	return outUpdated.Clone(), ver, nil
}

// UpdateRangePlacement atomically tags range id with HomeRegion and an optional
// PlacementPolicy via _meta CAS while preserving RangeEpoch so mounted
// PartitionHosts do not suffer spurious RangeEpochMismatch errors. If the range
// already carries identical HomeRegion and PlacementPolicy, it is a no-op.
func (d *Directory) UpdateRangePlacement(
	ctx context.Context, id RangeID, expectedEpoch uint64,
	homeRegion string, policy *controlplane.PlacementPolicy,
) (RangeDescriptor, uint64, error) {
	if !id.Valid() {
		return RangeDescriptor{}, 0, fmt.Errorf("%w: range_id must be >= 1", ErrInvalidRangeLayout)
	}
	var normPolicy *controlplane.PlacementPolicy
	if policy != nil {
		norm, err := policy.Normalized()
		if err != nil {
			return RangeDescriptor{}, 0, fmt.Errorf("%w: %v", ErrInvalidRangeLayout, err)
		}
		normPolicy = &norm
	}
	var outUpdated RangeDescriptor
	_, ver, err := d.runCAS(ctx, false, func(doc *catalogDocument, _ bool) ([]RangeDescriptor, bool, error) {
		idx := findRangeID(doc.Ranges, id)
		if idx < 0 {
			return nil, false, fmt.Errorf("%w: range %d", ErrRangeNotFound, id)
		}
		cur := doc.Ranges[idx]
		if cur.RangeEpoch != expectedEpoch {
			return nil, false, fmt.Errorf("%w: range %d expected epoch %d, actual %d", ErrStaleRangeEpoch, id, expectedEpoch, cur.RangeEpoch)
		}
		if cur.HomeRegion == homeRegion && placementPoliciesEqual(cur.PlacementPolicy, normPolicy) {
			outUpdated = cur
			return doc.Ranges, false, nil
		}
		updated := cur.Clone()
		updated.HomeRegion = homeRegion
		updated.PlacementPolicy = normPolicy.Clone()
		if err := updated.Validate(); err != nil {
			return nil, false, err
		}
		next := cloneDescriptors(doc.Ranges)
		next[idx] = updated
		outUpdated = updated
		return next, true, nil
	})
	if err != nil {
		return RangeDescriptor{}, 0, err
	}
	return outUpdated.Clone(), ver, nil
}

// AllocateRangeID atomically reserves and persists the next strictly monotonic
// RangeID in _meta so retired IDs are never reused even after merges and
// coordinator restarts.
func (d *Directory) AllocateRangeID(ctx context.Context) (RangeID, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	for attempt := 0; attempt < maxCASRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		state, token, doc, exists, err := d.loadCatalog(ctx)
		if err != nil {
			return 0, err
		}
		if !exists {
			return 0, ErrRangeNotFound
		}
		maxID := maxRangeIDInDoc(doc)
		nextID := maxID + 1
		nextDoc := catalogDocument{
			SchemaVersion: catalogSchemaVersion,
			Version:       doc.Version + 1,
			MaxRangeID:    nextID,
			Ranges:        doc.Ranges,
		}
		nextState, err := encodeCatalogIntoState(state, nextDoc)
		if err != nil {
			return 0, err
		}
		if _, err := d.store.CompareAndSwap(ctx, token, nextState); err != nil {
			if errors.Is(err, controlplane.ErrConflict) {
				continue
			}
			return 0, err
		}
		return RangeID(nextID), nil
	}
	return 0, fmt.Errorf("rangedir: allocate range_id CAS exceeded %d retries: %w", maxCASRetries, controlplane.ErrConflict)
}

func maxRangeIDInDoc(doc *catalogDocument) uint64 {
	var m uint64
	if doc == nil {
		return 0
	}
	if doc.MaxRangeID > m {
		m = doc.MaxRangeID
	}
	for i := range doc.Ranges {
		if uint64(doc.Ranges[i].RangeID) > m {
			m = uint64(doc.Ranges[i].RangeID)
		}
	}
	return m
}

func (d *Directory) runCAS(
	ctx context.Context, allowMissing bool,
	fn func(doc *catalogDocument, exists bool) ([]RangeDescriptor, bool, error),
) ([]RangeDescriptor, uint64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	for attempt := 0; attempt < maxCASRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		state, token, doc, exists, err := d.loadCatalog(ctx)
		if err != nil {
			return nil, 0, err
		}
		if !exists && !allowMissing {
			return nil, 0, ErrRangeNotFound
		}
		nextRanges, write, err := fn(doc, exists)
		if err != nil {
			return nil, 0, err
		}
		if !write {
			return nextRanges, doc.Version, nil
		}
		if err := ValidateContiguousLayout(nextRanges); err != nil {
			return nil, 0, err
		}
		var nextVer uint64 = 1
		var nextMaxID uint64
		if exists {
			nextVer = doc.Version + 1
			nextMaxID = maxRangeIDInDoc(doc)
		}
		for i := range nextRanges {
			if uint64(nextRanges[i].RangeID) > nextMaxID {
				nextMaxID = uint64(nextRanges[i].RangeID)
			}
		}
		nextState, err := encodeCatalogIntoState(state, catalogDocument{
			SchemaVersion: catalogSchemaVersion, Version: nextVer, MaxRangeID: nextMaxID, Ranges: nextRanges,
		})
		if err != nil {
			return nil, 0, err
		}
		if _, err := d.store.CompareAndSwap(ctx, token, nextState); err != nil {
			if errors.Is(err, controlplane.ErrConflict) {
				continue
			}
			return nil, 0, err
		}
		return nextRanges, nextVer, nil
	}
	return nil, 0, fmt.Errorf("rangedir: catalog CAS exceeded %d retries: %w", maxCASRetries, controlplane.ErrConflict)
}

func (d *Directory) loadCatalog(ctx context.Context) (*controlplane.ClusterState, string, *catalogDocument, bool, error) {
	state, token, err := d.store.Load(ctx)
	if err != nil {
		if errors.Is(err, controlplane.ErrNotFound) {
			return nil, "", nil, false, nil
		}
		return nil, "", nil, false, err
	}
	if state == nil || len(state.RangeCatalog) == 0 {
		return state, token, nil, false, nil
	}
	var doc catalogDocument
	if err := json.Unmarshal(state.RangeCatalog, &doc); err != nil {
		return nil, "", nil, false, fmt.Errorf("%w: decode range catalog: %w", ErrInvalidRangeLayout, err)
	}
	if doc.SchemaVersion != catalogSchemaVersion {
		return nil, "", nil, false, fmt.Errorf("%w: unsupported catalog schema_version %d", ErrInvalidRangeLayout, doc.SchemaVersion)
	}
	if doc.Version == 0 {
		return nil, "", nil, false, fmt.Errorf("%w: catalog version must be >= 1", ErrInvalidRangeLayout)
	}
	for i := range doc.Ranges {
		doc.Ranges[i] = doc.Ranges[i].Clone()
	}
	if err := ValidateContiguousLayout(doc.Ranges); err != nil {
		return nil, "", nil, false, err
	}
	return state, token, &doc, true, nil
}

func encodeCatalogIntoState(base *controlplane.ClusterState, doc catalogDocument) (*controlplane.ClusterState, error) {
	raw, err := json.Marshal(doc)
	if err != nil {
		return nil, fmt.Errorf("rangedir: encode catalog: %w", err)
	}
	next := controlplane.NewClusterState()
	if base != nil {
		next = base.Clone()
	}
	if next.Nodes == nil {
		next.Nodes = make(map[string]*controlplane.NodeInfo)
	}
	if next.Partitions == nil {
		next.Partitions = make(map[string]*controlplane.PartitionDescriptor)
	}
	next.Version++
	next.RangeCatalog = json.RawMessage(raw)
	return next, nil
}

func findRangeID(ranges []RangeDescriptor, id RangeID) int {
	for i := range ranges {
		if ranges[i].RangeID == id {
			return i
		}
	}
	return -1
}

func cloneDescriptors(in []RangeDescriptor) []RangeDescriptor {
	if len(in) == 0 {
		return nil
	}
	out := make([]RangeDescriptor, len(in))
	for i := range in {
		out[i] = in[i].Clone()
	}
	return out
}

func findDescriptorIndex(ranges []RangeDescriptor, key []byte) (int, bool) {
	lo, hi := 0, len(ranges)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if bytes.Compare(ranges[mid].StartKey, key) <= 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	idx := lo - 1
	if idx < 0 || (len(ranges[idx].EndKey) > 0 && bytes.Compare(key, ranges[idx].EndKey) >= 0) {
		return -1, false
	}
	return idx, true
}

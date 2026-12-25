// Package rangedir implements contiguous logical key-range descriptors, an
// atomic CAS-fenced _meta range directory over controlplane.MetadataStore, and
// a lock-free O(log R) RangeCache with 1-hop ErrRangeEpochMismatch self-healing.
package rangedir

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strconv"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

var (
	// ErrInvalidRangeLayout indicates a malformed descriptor, invalid split/merge
	// boundary, duplicate RangeID, or non-contiguous keyspace layout.
	ErrInvalidRangeLayout = errors.New("rangedir: invalid range layout")
	// ErrStaleRangeEpoch indicates an outdated RangeEpoch or ConsensusEpoch regression.
	ErrStaleRangeEpoch = errors.New("rangedir: stale range epoch")
	// ErrRangeNotFound indicates an uninitialized catalog or missing RangeID/key.
	ErrRangeNotFound = errors.New("rangedir: range not found")
	// ErrRangeEpochMismatch indicates a routed request carried a stale
	// (RangeID, RangeEpoch) or out-of-bounds key for the receiving range host.
	ErrRangeEpochMismatch = errors.New("rangedir: range epoch mismatch")
)

// RangeID uniquely identifies a logical key-space range (must be >= 1).
type RangeID uint64

// Valid reports whether id is a non-zero RangeID.
func (id RangeID) Valid() bool { return id > 0 }

// PartitionID returns the canonical partition identifier ("range-<id>") or "" when 0.
func (id RangeID) PartitionID() string {
	if id == 0 {
		return ""
	}
	return "range-" + strconv.FormatUint(uint64(id), 10)
}

// String formats id as "range-<id>".
func (id RangeID) String() string { return "range-" + strconv.FormatUint(uint64(id), 10) }

// RangeDescriptor describes the authoritative half-open key span [StartKey, EndKey),
// epochs, replica membership, leaseholder, and durability tier of a range.
// Empty/nil StartKey denotes KeyMin (""); empty/nil EndKey denotes KeyMax (+infinity).
type RangeDescriptor struct {
	RangeID           RangeID                       `json:"range_id"`
	StartKey          []byte                        `json:"start_key,omitempty"`
	EndKey            []byte                        `json:"end_key,omitempty"`
	RangeEpoch        uint64                        `json:"range_epoch"`
	ConsensusEpoch    uint64                        `json:"consensus_epoch"`
	Voters            []uint64                      `json:"voters,omitempty"`
	Learners          []uint64                      `json:"learners,omitempty"`
	LeaseholderNodeID uint64                        `json:"leaseholder_node_id,omitempty"`
	Tier              virtuallog.Tier               `json:"tier,omitempty"`
	HomeRegion        string                        `json:"home_region,omitempty"`
	PlacementPolicy   *controlplane.PlacementPolicy `json:"placement_policy,omitempty"`
}

// PartitionID returns the canonical partition identifier for d.RangeID.
func (d RangeDescriptor) PartitionID() string { return d.RangeID.PartitionID() }

// Clone returns a deep copy of d with empty StartKey/EndKey canonicalized to nil.
func (d RangeDescriptor) Clone() RangeDescriptor {
	cp := d
	cp.StartKey = cloneCanonicalKey(d.StartKey)
	cp.EndKey = cloneCanonicalKey(d.EndKey)
	cp.Voters = cloneUint64s(d.Voters)
	cp.Learners = cloneUint64s(d.Learners)
	cp.PlacementPolicy = d.PlacementPolicy.Clone()
	return cp
}

// Equal reports whether d and other are identical.
func (d RangeDescriptor) Equal(other RangeDescriptor) bool {
	return d.RangeID == other.RangeID &&
		bytes.Equal(d.StartKey, other.StartKey) &&
		bytes.Equal(d.EndKey, other.EndKey) &&
		d.RangeEpoch == other.RangeEpoch &&
		d.ConsensusEpoch == other.ConsensusEpoch &&
		d.LeaseholderNodeID == other.LeaseholderNodeID &&
		d.Tier == other.Tier &&
		d.HomeRegion == other.HomeRegion &&
		placementPoliciesEqual(d.PlacementPolicy, other.PlacementPolicy) &&
		slices.Equal(d.Voters, other.Voters) &&
		slices.Equal(d.Learners, other.Learners)
}

// CompareRangeEnd compares two EndKey boundaries where len == 0 denotes +infinity.
func CompareRangeEnd(a, b []byte) int {
	aInf, bInf := len(a) == 0, len(b) == 0
	switch {
	case aInf && bInf:
		return 0
	case aInf:
		return 1
	case bInf:
		return -1
	default:
		return bytes.Compare(a, b)
	}
}

// CompareKeyToRangeEnd compares a finite user key against an EndKey (+inf when empty).
func CompareKeyToRangeEnd(key, end []byte) int {
	if len(end) == 0 {
		return -1
	}
	return bytes.Compare(key, end)
}

// ContainsKey reports whether key lies in [d.StartKey, d.EndKey).
func (d RangeDescriptor) ContainsKey(key []byte) bool {
	return bytes.Compare(key, d.StartKey) >= 0 && (len(d.EndKey) == 0 || bytes.Compare(key, d.EndKey) < 0)
}

// OverlapsSpan reports whether [d.StartKey, d.EndKey) intersects [start, end).
func (d RangeDescriptor) OverlapsSpan(start, end []byte) bool {
	if (len(d.EndKey) > 0 && bytes.Compare(d.StartKey, d.EndKey) >= 0) ||
		(len(end) > 0 && bytes.Compare(start, end) >= 0) ||
		(len(end) > 0 && bytes.Compare(d.StartKey, end) >= 0) {
		return false
	}
	return len(d.EndKey) == 0 || bytes.Compare(start, d.EndKey) < 0
}

// Validate enforces single-descriptor structural and membership invariants.
func (d RangeDescriptor) Validate() error {
	if !d.RangeID.Valid() {
		return fmt.Errorf("%w: range_id must be >= 1", ErrInvalidRangeLayout)
	}
	if d.RangeEpoch == 0 {
		return fmt.Errorf("%w: range %d range_epoch must be >= 1", ErrInvalidRangeLayout, d.RangeID)
	}
	if CompareKeyToRangeEnd(d.StartKey, d.EndKey) >= 0 {
		return fmt.Errorf("%w: range %d has invalid bounds [%x, %x)", ErrInvalidRangeLayout, d.RangeID, d.StartKey, d.EndKey)
	}
	if d.Tier != "" && d.Tier != virtuallog.TierHotSafekeeper && d.Tier != virtuallog.TierColdS3CAS {
		return fmt.Errorf("%w: range %d has unknown tier %q", ErrInvalidRangeLayout, d.RangeID, d.Tier)
	}
	if len(d.Voters) > 0 || len(d.Learners) > 0 {
		voters, err := validateNodeIDs(d.RangeID, "voter", d.Voters, nil)
		if err != nil {
			return err
		}
		if _, err := validateNodeIDs(d.RangeID, "learner", d.Learners, voters); err != nil {
			return err
		}
	}
	if d.HomeRegion != "" {
		if _, err := controlplane.ParseLocality("region=" + d.HomeRegion); err != nil {
			return fmt.Errorf("%w: range %d invalid home_region %q: %v", ErrInvalidRangeLayout, d.RangeID, d.HomeRegion, err)
		}
	}
	if d.PlacementPolicy != nil {
		norm, err := d.PlacementPolicy.Normalized()
		if err != nil {
			return fmt.Errorf("%w: range %d invalid placement policy: %v", ErrInvalidRangeLayout, d.RangeID, err)
		}
		if d.HomeRegion != "" && len(norm.Regions) > 0 && !slices.Contains(norm.Regions, d.HomeRegion) {
			return fmt.Errorf("%w: range %d home_region %q not in placement policy regions %v", ErrInvalidRangeLayout, d.RangeID, d.HomeRegion, norm.Regions)
		}
	}
	return nil
}

func validateNodeIDs(rangeID RangeID, kind string, ids []uint64, forbid map[uint64]struct{}) (map[uint64]struct{}, error) {
	seen := make(map[uint64]struct{}, len(ids))
	for _, id := range ids {
		if id == 0 {
			return nil, fmt.Errorf("%w: range %d %s node_id must be >= 1", ErrInvalidRangeLayout, rangeID, kind)
		}
		if _, dup := seen[id]; dup {
			return nil, fmt.Errorf("%w: range %d duplicate %s %d", ErrInvalidRangeLayout, rangeID, kind, id)
		}
		if _, clash := forbid[id]; clash {
			return nil, fmt.Errorf("%w: range %d node %d cannot be both voter and learner", ErrInvalidRangeLayout, rangeID, id)
		}
		seen[id] = struct{}{}
	}
	return seen, nil
}

// ValidateContiguousLayout verifies descs form a non-empty, gap-free,
// overlap-free partition of ["", +inf) with unique RangeIDs.
func ValidateContiguousLayout(descs []RangeDescriptor) error {
	if len(descs) == 0 {
		return fmt.Errorf("%w: empty range layout", ErrInvalidRangeLayout)
	}
	if len(descs[0].StartKey) != 0 {
		return fmt.Errorf("%w: first range %d must start at KeyMin (\"\"), got %x", ErrInvalidRangeLayout, descs[0].RangeID, descs[0].StartKey)
	}
	if len(descs[len(descs)-1].EndKey) != 0 {
		return fmt.Errorf("%w: last range %d must end at KeyMax (nil), got %x", ErrInvalidRangeLayout, descs[len(descs)-1].RangeID, descs[len(descs)-1].EndKey)
	}
	seen := make(map[RangeID]struct{}, len(descs))
	for i := range descs {
		if err := descs[i].Validate(); err != nil {
			return err
		}
		if _, dup := seen[descs[i].RangeID]; dup {
			return fmt.Errorf("%w: duplicate range_id %d", ErrInvalidRangeLayout, descs[i].RangeID)
		}
		seen[descs[i].RangeID] = struct{}{}
		if i < len(descs)-1 && (len(descs[i].EndKey) == 0 || !bytes.Equal(descs[i].EndKey, descs[i+1].StartKey)) {
			return fmt.Errorf("%w: non-contiguous boundary between range %d and range %d", ErrInvalidRangeLayout, descs[i].RangeID, descs[i+1].RangeID)
		}
	}
	return nil
}

// RangeEpochMismatchError carries the receiving host's current descriptor hint
// so gateways can heal RangeCache and retry in 1 hop.
type RangeEpochMismatchError struct {
	RangeID       RangeID
	ExpectedEpoch uint64
	Actual        RangeDescriptor
	Key           []byte
}

func (e *RangeEpochMismatchError) Error() string {
	if e == nil {
		return ErrRangeEpochMismatch.Error()
	}
	return fmt.Sprintf("%s: req=(range=%d epoch=%d key=%s) actual=(range=%d epoch=%d span=[%s,%s))",
		ErrRangeEpochMismatch.Error(), e.RangeID, e.ExpectedEpoch, hex.EncodeToString(e.Key),
		e.Actual.RangeID, e.Actual.RangeEpoch, hex.EncodeToString(e.Actual.StartKey), formatEndKey(e.Actual.EndKey))
}

// Unwrap exposes ErrRangeEpochMismatch for errors.Is matching.
func (e *RangeEpochMismatchError) Unwrap() error { return ErrRangeEpochMismatch }

// CheckRequestTarget verifies (reqRangeID, reqEpoch, key) against desc before
// proposing to Raft, returning *RangeEpochMismatchError on any mismatch.
func CheckRequestTarget(desc RangeDescriptor, reqRangeID RangeID, reqEpoch uint64, key []byte) error {
	if desc.RangeID == reqRangeID && desc.RangeEpoch == reqEpoch && desc.ContainsKey(key) {
		return nil
	}
	return &RangeEpochMismatchError{
		RangeID:       reqRangeID,
		ExpectedEpoch: reqEpoch,
		Actual:        desc.Clone(),
		Key:           cloneBytes(key),
	}
}

func formatEndKey(end []byte) string {
	if len(end) == 0 {
		return "+inf"
	}
	return hex.EncodeToString(end)
}

func cloneCanonicalKey(k []byte) []byte {
	if len(k) == 0 {
		return nil
	}
	return append([]byte(nil), k...)
}

func cloneBytes(b []byte) []byte {
	if b == nil {
		return nil
	}
	return append([]byte(nil), b...)
}

func cloneUint64s(in []uint64) []uint64 {
	if len(in) == 0 {
		return nil
	}
	return append([]uint64(nil), in...)
}

// keyPrefix8 packs up to the first 8 bytes of k into a big-endian uint64
// (right-padded with 0x00) for cache-compact order-preserving prefix checks.
func keyPrefix8(k []byte) uint64 {
	if len(k) >= 8 {
		return binary.BigEndian.Uint64(k)
	}
	var buf [8]byte
	copy(buf[:], k)
	return binary.BigEndian.Uint64(buf[:])
}

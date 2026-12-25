package rangedir

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/tree-db/treedb-distributed/controlplane"
)

// ErrPlacementAffinityMismatch indicates an attempted merge across adjacent
// ranges with distinct HomeRegion or incompatible PlacementPolicy metadata.
var ErrPlacementAffinityMismatch = errors.New("rangedir: incompatible placement affinity for merge")

// RegionPrefixSpan represents the exact half-open key span [StartKey, EndKey)
// covering composite keys "<tablePrefix>/<region>/..." for one region.
type RegionPrefixSpan struct {
	Region   string
	StartKey []byte
	EndKey   []byte
}

// RegionPrefixSplitRequest configures automatic O(1) SplitBarrier cuts for a
// REGIONAL_BY_ROW table or collection across its declared regions.
type RegionPrefixSplitRequest struct {
	TablePrefix string
	Regions     []string
	Policy      controlplane.PlacementPolicy
}

// RegionPrefixSplitResult reports the computed region-prefix spans, tagged
// RangeDescriptors, split count, and resulting _meta catalog version.
type RegionPrefixSplitResult struct {
	Spans         []RegionPrefixSpan
	RegionRanges  map[string]RangeDescriptor
	SplitsApplied int
	CatalogVer    uint64
}

// RegionPrefixSplitAsyncResult carries the outcome of EnqueueRegionPrefixSplits.
type RegionPrefixSplitAsyncResult struct {
	Result RegionPrefixSplitResult
	Err    error
}

// RegionKeyPrefix constructs the canonical composite key prefix
// "<tablePrefix>/<region>/" for REGIONAL_BY_ROW range boundaries.
func RegionKeyPrefix(tablePrefix, region string) []byte {
	tp := strings.Trim(strings.TrimSpace(tablePrefix), "/")
	reg := strings.Trim(strings.TrimSpace(region), "/")
	if tp == "" {
		if reg == "" {
			return nil
		}
		return []byte(reg + "/")
	}
	if reg == "" {
		return []byte(tp + "/")
	}
	out := make([]byte, 0, len(tp)+1+len(reg)+1)
	out = append(out, tp...)
	out = append(out, '/')
	out = append(out, reg...)
	out = append(out, '/')
	return out
}

// PrefixEnd returns the smallest byte slice strictly greater than every key
// sharing prefix (i.e. the exclusive upper bound for [prefix, PrefixEnd(prefix))).
// For ASCII slash-terminated prefixes such as "orders/us-east/", '/' (0x2f)
// increments to '0' (0x30), yielding "orders/us-east0".
// Returns nil (+infinity) when prefix is empty or consists solely of 0xff bytes.
func PrefixEnd(prefix []byte) []byte {
	for i := len(prefix) - 1; i >= 0; i-- {
		if prefix[i] < 0xff {
			end := make([]byte, i+1)
			copy(end, prefix[:i+1])
			end[i]++
			return end
		}
	}
	return nil
}

// ComputeRegionPrefixSpans computes strictly sorted, non-overlapping half-open
// [StartKey, EndKey) spans for each declared region under tablePrefix.
func ComputeRegionPrefixSpans(tablePrefix string, regions []string) ([]RegionPrefixSpan, error) {
	tp := strings.Trim(strings.TrimSpace(tablePrefix), "/")
	if tp == "" || strings.IndexByte(tp, 0x00) >= 0 {
		return nil, fmt.Errorf("%w: invalid table prefix %q", ErrInvalidRangeLayout, tablePrefix)
	}
	if len(regions) == 0 {
		return nil, fmt.Errorf("%w: regional-by-row requires at least one region", ErrInvalidRangeLayout)
	}

	seen := make(map[string]struct{}, len(regions))
	spans := make([]RegionPrefixSpan, 0, len(regions))
	for _, raw := range regions {
		reg := strings.TrimSpace(raw)
		if reg == "" {
			return nil, fmt.Errorf("%w: invalid region %q for region prefix split", ErrInvalidRangeLayout, raw)
		}
		if _, err := controlplane.ParseLocality("region=" + reg); err != nil {
			return nil, fmt.Errorf("%w: invalid region %q for region prefix split: %v", ErrInvalidRangeLayout, raw, err)
		}
		if _, dup := seen[reg]; dup {
			continue
		}
		seen[reg] = struct{}{}
		start := RegionKeyPrefix(tp, reg)
		if len(start) == 0 || start[0] == 0x00 {
			return nil, fmt.Errorf("%w: invalid computed prefix for region %q", ErrInvalidRangeLayout, reg)
		}
		end := PrefixEnd(start)
		spans = append(spans, RegionPrefixSpan{
			Region:   reg,
			StartKey: start,
			EndKey:   end,
		})
	}
	sort.Slice(spans, func(i, j int) bool {
		return bytes.Compare(spans[i].StartKey, spans[j].StartKey) < 0
	})
	for i := 0; i < len(spans)-1; i++ {
		if len(spans[i].EndKey) == 0 || bytes.Compare(spans[i].EndKey, spans[i+1].StartKey) > 0 {
			return nil, fmt.Errorf("%w: overlapping region prefix spans %q and %q",
				ErrInvalidRangeLayout, spans[i].Region, spans[i+1].Region)
		}
	}
	return spans, nil
}

// SamePlacementAffinity reports whether left and right carry identical
// HomeRegion and PlacementPolicy affinity and are therefore eligible to share a
// merged range without crossing geo-pinning or policy boundaries.
func SamePlacementAffinity(left, right RangeDescriptor) bool {
	if left.HomeRegion != right.HomeRegion {
		return false
	}
	return placementPoliciesEqual(left.PlacementPolicy, right.PlacementPolicy)
}

// CanMergeAdjacentPolicies reports whether left and right are contiguous
// adjacent ranges AND satisfy SamePlacementAffinity(left, right).
func CanMergeAdjacentPolicies(left, right RangeDescriptor) bool {
	if len(left.EndKey) == 0 || !bytes.Equal(left.EndKey, right.StartKey) {
		return false
	}
	return SamePlacementAffinity(left, right)
}

func placementPoliciesEqual(a, b *controlplane.PlacementPolicy) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	if a.Target != b.Target ||
		a.Mode != b.Mode ||
		a.SurvivalGoal != b.SurvivalGoal ||
		a.PrimaryRegion != b.PrimaryRegion ||
		a.SecondaryRegion != b.SecondaryRegion ||
		a.WitnessRegion != b.WitnessRegion ||
		a.RegionColumn != b.RegionColumn ||
		a.RowRegionKeyPrefix != b.RowRegionKeyPrefix ||
		a.ReadConsistency != b.ReadConsistency {
		return false
	}
	if len(a.Regions) != len(b.Regions) {
		return false
	}
	if len(a.Regions) == 0 {
		return true
	}
	ar := append([]string(nil), a.Regions...)
	br := append([]string(nil), b.Regions...)
	slices.Sort(ar)
	slices.Sort(br)
	return slices.Equal(ar, br)
}

// EnsureRegionPrefixSplits computes exact region-prefix boundaries for a
// REGIONAL_BY_ROW table/collection, issues idempotent O(1) SplitCoordinator
// cuts at every missing boundary, and tags each resulting child RangeDescriptor
// in _meta Directory with its HomeRegion and PlacementPolicy.
func EnsureRegionPrefixSplits(
	ctx context.Context,
	coord *SplitCoordinator,
	dir *Directory,
	req RegionPrefixSplitRequest,
) (RegionPrefixSplitResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return RegionPrefixSplitResult{}, err
	}
	if coord == nil || dir == nil {
		return RegionPrefixSplitResult{}, fmt.Errorf("%w: EnsureRegionPrefixSplits requires non-nil SplitCoordinator and Directory", ErrInvalidRangeLayout)
	}

	pol, err := req.Policy.Normalized()
	if err != nil {
		return RegionPrefixSplitResult{}, fmt.Errorf("%w: %v", ErrInvalidRangeLayout, err)
	}
	if pol.Mode != controlplane.PlacementModeRegionalByRow {
		return RegionPrefixSplitResult{}, fmt.Errorf("%w: EnsureRegionPrefixSplits requires PlacementModeRegionalByRow, got %q", ErrInvalidRangeLayout, pol.Mode)
	}

	tablePrefix := strings.TrimSpace(req.TablePrefix)
	if tablePrefix == "" {
		tablePrefix = strings.TrimSpace(pol.RowRegionKeyPrefix)
	}
	if tablePrefix == "" {
		tablePrefix = pol.Target
	}

	regions := req.Regions
	if len(regions) == 0 {
		regions = pol.Regions
	}
	spans, err := ComputeRegionPrefixSpans(tablePrefix, regions)
	if err != nil {
		return RegionPrefixSplitResult{}, err
	}
	if len(pol.Regions) == 0 {
		pol.Regions = make([]string, len(spans))
		for i, sp := range spans {
			pol.Regions[i] = sp.Region
		}
	}
	if pol.RowRegionKeyPrefix == "" {
		pol.RowRegionKeyPrefix = strings.Trim(tablePrefix, "/")
	}

	// Build deduplicated ascending cut keys across all region prefix boundaries.
	cutKeys := make([][]byte, 0, len(spans)*2)
	addCut := func(k []byte) {
		if len(k) == 0 {
			return
		}
		if len(cutKeys) > 0 && bytes.Equal(cutKeys[len(cutKeys)-1], k) {
			return
		}
		cutKeys = append(cutKeys, append([]byte(nil), k...))
	}
	for _, sp := range spans {
		addCut(sp.StartKey)
		addCut(sp.EndKey)
	}

	splitsApplied := 0
	for _, cut := range cutKeys {
		for {
			snap, _, err := dir.Snapshot(ctx)
			if err != nil {
				return RegionPrefixSplitResult{}, err
			}
			idx, ok := findDescriptorIndex(snap, cut)
			if !ok {
				return RegionPrefixSplitResult{}, fmt.Errorf("%w: no range covers region split boundary %q", ErrRangeNotFound, cut)
			}
			target := snap[idx]
			if bytes.Equal(target.StartKey, cut) {
				// Boundary already exists.
				break
			}
			if _, err := coord.AdminSplit(ctx, target.RangeID, cut); err != nil {
				if errors.Is(err, ErrStaleRangeEpoch) {
					continue
				}
				return RegionPrefixSplitResult{}, fmt.Errorf("rangedir: region prefix split at %q: %w", cut, err)
			}
			splitsApplied++
			break
		}
	}

	// Tag every range contained within each region's [StartKey, EndKey) span with
	// HomeRegion and PlacementPolicy via _meta CAS (retrying on concurrent epoch bumps).
	const maxTagRetries = 8
	var (
		regionRanges map[string]RangeDescriptor
		catalogVer   uint64
	)
	for attempt := 0; attempt < maxTagRetries; attempt++ {
		regionRanges = make(map[string]RangeDescriptor, len(spans))
		snap, ver, err := dir.Snapshot(ctx)
		if err != nil {
			return RegionPrefixSplitResult{}, err
		}
		catalogVer = ver
		stale := false
		for _, sp := range spans {
			matched := false
			for i := range snap {
				d := snap[i]
				if !d.OverlapsSpan(sp.StartKey, sp.EndKey) {
					continue
				}
				if bytes.Compare(d.StartKey, sp.StartKey) < 0 || CompareRangeEnd(d.EndKey, sp.EndKey) > 0 {
					return RegionPrefixSplitResult{}, fmt.Errorf("%w: range %d [%q, %q) straddles region %q span [%q, %q)",
						ErrInvalidRangeLayout, d.RangeID, d.StartKey, d.EndKey, sp.Region, sp.StartKey, sp.EndKey)
				}
				updated, uver, err := dir.UpdateRangePlacement(ctx, d.RangeID, d.RangeEpoch, sp.Region, &pol)
				if err != nil {
					if errors.Is(err, ErrStaleRangeEpoch) {
						stale = true
						break
					}
					return RegionPrefixSplitResult{}, err
				}
				catalogVer = uver
				if !matched {
					regionRanges[sp.Region] = updated
					matched = true
				}
			}
			if stale {
				break
			}
			if !matched {
				return RegionPrefixSplitResult{}, fmt.Errorf("%w: missing range for region %q span [%q, %q)",
					ErrRangeNotFound, sp.Region, sp.StartKey, sp.EndKey)
			}
		}
		if !stale {
			break
		}
		if attempt == maxTagRetries-1 {
			return RegionPrefixSplitResult{}, fmt.Errorf("%w: region placement tagging exceeded %d retries", ErrStaleRangeEpoch, maxTagRetries)
		}
	}

	if coord.cache != nil {
		_ = coord.cache.Refresh(ctx)
	}

	return RegionPrefixSplitResult{
		Spans:         spans,
		RegionRanges:  regionRanges,
		SplitsApplied: splitsApplied,
		CatalogVer:    catalogVer,
	}, nil
}

// EnqueueRegionPrefixSplits launches EnsureRegionPrefixSplits asynchronously
// outside foreground gateway paths (using coord's DST World when configured)
// and delivers the result on a buffered channel.
func EnqueueRegionPrefixSplits(
	ctx context.Context,
	coord *SplitCoordinator,
	dir *Directory,
	req RegionPrefixSplitRequest,
) <-chan RegionPrefixSplitAsyncResult {
	ch := make(chan RegionPrefixSplitAsyncResult, 1)
	var world *dst.World
	if coord != nil {
		world = coord.world
	}
	run := func() {
		res, err := EnsureRegionPrefixSplits(ctx, coord, dir, req)
		ch <- RegionPrefixSplitAsyncResult{Result: res, Err: err}
		close(ch)
	}
	if world != nil {
		world.Go(run)
	} else {
		go run()
	}
	return ch
}

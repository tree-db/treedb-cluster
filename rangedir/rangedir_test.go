package rangedir_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/loglet/safekeeper"
	"github.com/tree-db/treedb-distributed/rangedir"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

func TestRangeDescriptor_Validation(t *testing.T) {
	t.Parallel()

	// Infinity-aware end comparison: nil/empty represents +infinity (KeyMax).
	if got := rangedir.CompareRangeEnd(nil, nil); got != 0 {
		t.Fatalf("CompareRangeEnd(nil, nil) = %d, want 0", got)
	}
	if got := rangedir.CompareRangeEnd(nil, []byte{}); got != 0 {
		t.Fatalf("CompareRangeEnd(nil, empty) = %d, want 0", got)
	}
	if got := rangedir.CompareRangeEnd([]byte{0xff, 0xff, 0xff}, nil); got >= 0 {
		t.Fatalf("CompareRangeEnd(0xffffff, nil) = %d, want < 0", got)
	}
	if got := rangedir.CompareRangeEnd(nil, []byte{0xff, 0xff, 0xff}); got <= 0 {
		t.Fatalf("CompareRangeEnd(nil, 0xffffff) = %d, want > 0", got)
	}
	if got := rangedir.CompareRangeEnd([]byte("a"), []byte("b")); got >= 0 {
		t.Fatalf("CompareRangeEnd(a, b) = %d, want < 0", got)
	}

	// RangeID helpers.
	if rangedir.RangeID(0).Valid() {
		t.Fatalf("RangeID(0).Valid() = true, want false")
	}
	if got := rangedir.RangeID(42).PartitionID(); got != "range-42" {
		t.Fatalf("RangeID(42).PartitionID() = %q, want range-42", got)
	}

	// Full keyspace ["", nil) must contain empty key, 0x00, normal keys, and 0xff\xff...
	full := rangedir.RangeDescriptor{
		RangeID:           1,
		StartKey:          nil,
		EndKey:            nil,
		RangeEpoch:        1,
		ConsensusEpoch:    1,
		Voters:            []uint64{1, 2, 3},
		LeaseholderNodeID: 1,
		Tier:              virtuallog.TierHotSafekeeper,
	}
	if err := full.Validate(); err != nil {
		t.Fatalf("full.Validate() = %v", err)
	}
	for _, k := range [][]byte{nil, {}, {0x00}, []byte("a"), {0xff}, {0xff, 0xff, 0xff, 0xff}} {
		if !full.ContainsKey(k) {
			t.Fatalf("full range [\"\", nil) must contain key %x", k)
		}
	}

	// Half-open bounds and OverlapsSpan.
	mid := rangedir.RangeDescriptor{
		RangeID:    2,
		StartKey:   []byte("d"),
		EndKey:     []byte("m"),
		RangeEpoch: 2,
	}
	if !mid.ContainsKey([]byte("d")) || mid.ContainsKey([]byte("m")) || mid.ContainsKey([]byte("c")) {
		t.Fatalf("unexpected ContainsKey behavior for [d, m)")
	}
	if mid.OverlapsSpan([]byte("a"), []byte("d")) {
		t.Fatalf("[d, m) must not overlap [a, d)")
	}
	if mid.OverlapsSpan([]byte("m"), nil) {
		t.Fatalf("[d, m) must not overlap [m, nil)")
	}
	if !mid.OverlapsSpan([]byte("a"), []byte("e")) || !mid.OverlapsSpan([]byte("l"), nil) {
		t.Fatalf("[d, m) must overlap [a, e) and [l, nil)")
	}
	if mid.OverlapsSpan([]byte("e"), []byte("e")) {
		t.Fatalf("empty span [e, e) must not overlap")
	}

	// Invalid single descriptors.
	invalidDescs := []struct {
		name string
		desc rangedir.RangeDescriptor
	}{
		{
			name: "zero range id",
			desc: rangedir.RangeDescriptor{RangeID: 0, RangeEpoch: 1},
		},
		{
			name: "zero range epoch",
			desc: rangedir.RangeDescriptor{RangeID: 1, RangeEpoch: 0},
		},
		{
			name: "start equals end",
			desc: rangedir.RangeDescriptor{RangeID: 1, StartKey: []byte("k"), EndKey: []byte("k"), RangeEpoch: 1},
		},
		{
			name: "start greater than end",
			desc: rangedir.RangeDescriptor{RangeID: 1, StartKey: []byte("z"), EndKey: []byte("a"), RangeEpoch: 1},
		},
		{
			name: "invalid tier",
			desc: rangedir.RangeDescriptor{RangeID: 1, RangeEpoch: 1, Tier: virtuallog.Tier("bogus")},
		},
		{
			name: "duplicate voter",
			desc: rangedir.RangeDescriptor{RangeID: 1, RangeEpoch: 1, Voters: []uint64{1, 1}},
		},
		{
			name: "zero voter",
			desc: rangedir.RangeDescriptor{RangeID: 1, RangeEpoch: 1, Voters: []uint64{0, 1}},
		},
		{
			name: "voter learner overlap",
			desc: rangedir.RangeDescriptor{RangeID: 1, RangeEpoch: 1, Voters: []uint64{1, 2}, Learners: []uint64{2}},
		},
	}
	for _, tc := range invalidDescs {
		if err := tc.desc.Validate(); !errors.Is(err, rangedir.ErrInvalidRangeLayout) {
			t.Fatalf("%s: Validate() = %v, want ErrInvalidRangeLayout", tc.name, err)
		}
	}

	// Contiguous layout validator checks.
	invalidLayouts := []struct {
		name  string
		descs []rangedir.RangeDescriptor
	}{
		{
			name:  "empty layout",
			descs: nil,
		},
		{
			name: "first start key non-empty",
			descs: []rangedir.RangeDescriptor{
				{RangeID: 1, StartKey: []byte("a"), EndKey: nil, RangeEpoch: 1},
			},
		},
		{
			name: "last end key non-nil",
			descs: []rangedir.RangeDescriptor{
				{RangeID: 1, StartKey: nil, EndKey: []byte("z"), RangeEpoch: 1},
			},
		},
		{
			name: "gap between ranges",
			descs: []rangedir.RangeDescriptor{
				{RangeID: 1, StartKey: nil, EndKey: []byte("g"), RangeEpoch: 1},
				{RangeID: 2, StartKey: []byte("h"), EndKey: nil, RangeEpoch: 1},
			},
		},
		{
			name: "overlap between ranges",
			descs: []rangedir.RangeDescriptor{
				{RangeID: 1, StartKey: nil, EndKey: []byte("m"), RangeEpoch: 1},
				{RangeID: 2, StartKey: []byte("g"), EndKey: nil, RangeEpoch: 1},
			},
		},
		{
			name: "duplicate range id",
			descs: []rangedir.RangeDescriptor{
				{RangeID: 1, StartKey: nil, EndKey: []byte("m"), RangeEpoch: 1},
				{RangeID: 1, StartKey: []byte("m"), EndKey: nil, RangeEpoch: 1},
			},
		},
		{
			name: "unbounded end before last range",
			descs: []rangedir.RangeDescriptor{
				{RangeID: 1, StartKey: nil, EndKey: nil, RangeEpoch: 1},
				{RangeID: 2, StartKey: []byte("m"), EndKey: nil, RangeEpoch: 1},
			},
		},
	}
	for _, tc := range invalidLayouts {
		if err := rangedir.ValidateContiguousLayout(tc.descs); !errors.Is(err, rangedir.ErrInvalidRangeLayout) {
			t.Fatalf("%s: ValidateContiguousLayout() = %v, want ErrInvalidRangeLayout", tc.name, err)
		}
	}

	// Valid contiguous 2-range layout.
	validLayout := []rangedir.RangeDescriptor{
		{RangeID: 1, StartKey: nil, EndKey: []byte("m"), RangeEpoch: 2},
		{RangeID: 2, StartKey: []byte("m"), EndKey: nil, RangeEpoch: 2},
	}
	if err := rangedir.ValidateContiguousLayout(validLayout); err != nil {
		t.Fatalf("ValidateContiguousLayout(valid) = %v", err)
	}

	// CheckRequestTarget before Raft proposal.
	if err := rangedir.CheckRequestTarget(validLayout[1], 2, 2, []byte{0xff, 0xff}); err != nil {
		t.Fatalf("CheckRequestTarget valid = %v", err)
	}
	for _, tc := range []struct {
		name     string
		reqID    rangedir.RangeID
		reqEpoch uint64
		key      []byte
	}{
		{name: "stale epoch", reqID: 2, reqEpoch: 1, key: []byte("z")},
		{name: "wrong range id", reqID: 1, reqEpoch: 2, key: []byte("z")},
		{name: "out of bounds key", reqID: 2, reqEpoch: 2, key: []byte("a")},
	} {
		err := rangedir.CheckRequestTarget(validLayout[1], tc.reqID, tc.reqEpoch, tc.key)
		if !errors.Is(err, rangedir.ErrRangeEpochMismatch) {
			t.Fatalf("%s: err = %v, want ErrRangeEpochMismatch", tc.name, err)
		}
		var mismatch *rangedir.RangeEpochMismatchError
		if !errors.As(err, &mismatch) {
			t.Fatalf("%s: expected *RangeEpochMismatchError", tc.name)
		}
		if mismatch.Actual.RangeID != 2 || mismatch.Actual.RangeEpoch != 2 {
			t.Fatalf("%s: unexpected Actual descriptor %+v", tc.name, mismatch.Actual)
		}
	}
}

func TestRangeDirectory_ContiguityInvariantsAndOneHopCacheHeal(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := controlplane.NewMemoryStore()
	dir, err := rangedir.NewDirectory(store)
	if err != nil {
		t.Fatalf("NewDirectory: %v", err)
	}

	// Before bootstrap, Snapshot / Lookup return ErrRangeNotFound.
	if _, _, err := dir.Snapshot(ctx); !errors.Is(err, rangedir.ErrRangeNotFound) {
		t.Fatalf("Snapshot before bootstrap = %v, want ErrRangeNotFound", err)
	}

	initial := rangedir.RangeDescriptor{
		RangeID:           1,
		StartKey:          nil,
		EndKey:            nil,
		RangeEpoch:        1,
		ConsensusEpoch:    1,
		Voters:            []uint64{1, 2, 3},
		Learners:          []uint64{4},
		LeaseholderNodeID: 1,
		Tier:              virtuallog.TierHotSafekeeper,
	}
	r1, ver, err := dir.BootstrapInitialRange(ctx, initial)
	if err != nil {
		t.Fatalf("BootstrapInitialRange: %v", err)
	}
	if ver != 1 || r1.RangeID != 1 || r1.RangeEpoch != 1 || len(r1.StartKey) != 0 || r1.EndKey != nil {
		t.Fatalf("unexpected bootstrapped range: %+v ver=%d", r1, ver)
	}

	// Idempotent bootstrap repeat succeeds; conflicting bootstrap fails closed.
	r1Again, verAgain, err := dir.BootstrapInitialRange(ctx, initial)
	if err != nil || verAgain != ver || !r1Again.Equal(r1) {
		t.Fatalf("idempotent bootstrap = (%+v, %d, %v), want (%+v, %d, nil)", r1Again, verAgain, err, r1, ver)
	}
	conflictInit := initial.Clone()
	conflictInit.RangeID = 99
	if _, _, err := dir.BootstrapInitialRange(ctx, conflictInit); !errors.Is(err, rangedir.ErrInvalidRangeLayout) {
		t.Fatalf("conflicting bootstrap = %v, want ErrInvalidRangeLayout", err)
	}

	// Seed a gateway cache with stale initial single range ["", nil) @ epoch 1.
	cache := rangedir.NewRangeCache(dir)
	if err := cache.Refresh(ctx); err != nil {
		t.Fatalf("initial cache.Refresh: %v", err)
	}
	staleR1, ok := cache.Lookup([]byte{0xff, 0xff})
	if !ok || staleR1.RangeID != 1 || staleR1.RangeEpoch != 1 {
		t.Fatalf("expected stale R1 hit, got (%+v, %v)", staleR1, ok)
	}

	// Atomically split into 4 contiguous ranges:
	//   R1: ["", "d")
	//   R2: ["d", "m")
	//   R3: ["m", "t")
	//   R4: ["t", nil)  <- must cover 0xff\xff high-byte keys!
	left1, right2, ver, err := dir.CommitSplitDescriptors(ctx, 1, 1, []byte("m"), 2)
	if err != nil {
		t.Fatalf("split 1 at m: %v", err)
	}
	if ver != 2 || left1.RangeEpoch != 2 || right2.RangeEpoch != 2 {
		t.Fatalf("unexpected split 1 result: left=%+v right=%+v ver=%d", left1, right2, ver)
	}

	// Stale epoch split must fail closed with ErrStaleRangeEpoch.
	if _, _, _, err := dir.CommitSplitDescriptors(ctx, 1, 1, []byte("d"), 3); !errors.Is(err, rangedir.ErrStaleRangeEpoch) {
		t.Fatalf("stale split = %v, want ErrStaleRangeEpoch", err)
	}
	// Duplicate rightRangeID must fail closed with ErrInvalidRangeLayout.
	if _, _, _, err := dir.CommitSplitDescriptors(ctx, 1, 2, []byte("d"), 2); !errors.Is(err, rangedir.ErrInvalidRangeLayout) {
		t.Fatalf("duplicate rightRangeID = %v, want ErrInvalidRangeLayout", err)
	}
	// Out-of-bounds splitKey must fail closed with ErrInvalidRangeLayout.
	if _, _, _, err := dir.CommitSplitDescriptors(ctx, 1, 2, []byte("z"), 3); !errors.Is(err, rangedir.ErrInvalidRangeLayout) {
		t.Fatalf("out-of-bounds splitKey = %v, want ErrInvalidRangeLayout", err)
	}

	r1Final, r2Mid, ver, err := dir.CommitSplitDescriptors(ctx, 1, 2, []byte("d"), 3)
	if err != nil {
		t.Fatalf("split 2 at d: %v", err)
	}
	// Note: R1 is ["", "d") epoch 3, R3 is ["d", "m") epoch 3.
	r2Left, r4Right, ver, err := dir.CommitSplitDescriptors(ctx, 2, 2, []byte("t"), 4)
	if err != nil {
		t.Fatalf("split 3 at t: %v", err)
	}
	_ = r1Final
	_ = r2Mid
	_ = r2Left

	snap, snapVer, err := dir.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot after 3 splits: %v", err)
	}
	if snapVer != ver || len(snap) != 4 {
		t.Fatalf("expected 4 ranges at ver %d, got len=%d ver=%d", ver, len(snap), snapVer)
	}
	if err := rangedir.ValidateContiguousLayout(snap); err != nil {
		t.Fatalf("snapshot violated contiguity: %v", err)
	}

	// Verify 0xff\xff high-byte key is covered by rightmost range R4 ["t", nil).
	highKey := []byte{0xff, 0xff, 0xfe, 0xff}
	dirR4, err := dir.Lookup(ctx, highKey)
	if err != nil {
		t.Fatalf("dir.Lookup(0xffffff): %v", err)
	}
	if dirR4.RangeID != 4 || dirR4.EndKey != nil || !dirR4.Equal(r4Right) {
		t.Fatalf("expected R4 for highKey, got %+v", dirR4)
	}

	// Simulate gateway with stale cache sending highKey with R1@epoch1 -> receives
	// RangeEpochMismatchError carrying R4 hint -> heals in 1 hop with ZERO directory refreshes!
	var hops int
	err = cache.ExecuteWithRetry(ctx, highKey, 1, func(desc rangedir.RangeDescriptor) error {
		hops++
		return rangedir.CheckRequestTarget(dirR4, desc.RangeID, desc.RangeEpoch, highKey)
	})
	if err != nil {
		t.Fatalf("ExecuteWithRetry 1-hop heal failed: %v", err)
	}
	if hops != 2 {
		t.Fatalf("expected exactly 2 attempts (1 miss + 1 retry hop), got %d", hops)
	}
	cachedR4, ok := cache.Lookup(highKey)
	if !ok || !cachedR4.Equal(dirR4) {
		t.Fatalf("cache did not retain healed R4: got (%+v, %v)", cachedR4, ok)
	}

	// Out-of-order stale hints MUST be rejected and NEVER regress RangeCache.
	if applied := cache.ApplyHint(staleR1); applied {
		t.Fatalf("ApplyHint accepted stale R1@epoch1 over newer R4@epoch3")
	}
	olderR4 := dirR4.Clone()
	olderR4.RangeEpoch = dirR4.RangeEpoch - 1
	if applied := cache.ApplyHint(olderR4); applied {
		t.Fatalf("ApplyHint accepted stale R4@epoch%d over R4@epoch%d", olderR4.RangeEpoch, dirR4.RangeEpoch)
	}
	if applied := cache.ApplyHint(dirR4); applied {
		t.Fatalf("ApplyHint must reject equal-epoch hint")
	}
	if applied := cache.EvictAndApplyHint(olderR4, staleR1); applied {
		t.Fatalf("EvictAndApplyHint must not regress newer cached R4 with older stale/hint")
	}
	stillR4, ok := cache.Lookup(highKey)
	if !ok || stillR4.RangeEpoch != dirR4.RangeEpoch {
		t.Fatalf("cache regressed after stale hints: got (%+v, %v)", stillR4, ok)
	}

	// Cold cache self-healing when target returns its own narrowed descriptor (hint doesn't cover key)
	// falls back cleanly to Directory.Refresh and succeeds in 1 retry hop.
	staleCache := rangedir.NewRangeCache(dir)
	if err := staleCache.ReplaceAll([]rangedir.RangeDescriptor{staleR1}); err != nil {
		t.Fatalf("ReplaceAll stale: %v", err)
	}
	hops = 0
	err = staleCache.ExecuteWithRetry(ctx, highKey, 1, func(desc rangedir.RangeDescriptor) error {
		hops++
		if desc.RangeID == 1 {
			// Target R1 only knows its own narrowed descriptor ["", "d") epoch 3.
			return rangedir.CheckRequestTarget(r1Final, desc.RangeID, desc.RangeEpoch, highKey)
		}
		return rangedir.CheckRequestTarget(dirR4, desc.RangeID, desc.RangeEpoch, highKey)
	})
	if err != nil {
		t.Fatalf("ExecuteWithRetry with non-covering hint failed: %v", err)
	}
	if hops != 2 {
		t.Fatalf("expected 2 attempts with non-covering hint + singleflight refresh, got %d", hops)
	}

	// LookupSpan full & partial coverage verification.
	spanDescs, complete := staleCache.LookupSpan([]byte("a"), nil)
	if !complete || len(spanDescs) != 4 {
		t.Fatalf("LookupSpan([a, nil)) = (%d, %v), want (4, true)", len(spanDescs), complete)
	}
	subSpan, complete := staleCache.LookupSpan([]byte("e"), []byte("s"))
	if !complete || len(subSpan) != 2 || subSpan[0].RangeID != 3 || subSpan[1].RangeID != 2 {
		t.Fatalf("LookupSpan([e, s)) = (%+v, %v), want [R3, R2], true", subSpan, complete)
	}

	// UpdateRangeReplicas bumps RangeEpoch and rejects ConsensusEpoch regression.
	updatedR4, ver, err := dir.UpdateRangeReplicas(ctx, 4, dirR4.RangeEpoch, []uint64{2, 3, 5}, nil, 2, 2, virtuallog.TierColdS3CAS)
	if err != nil {
		t.Fatalf("UpdateRangeReplicas: %v", err)
	}
	if updatedR4.RangeEpoch != dirR4.RangeEpoch+1 || updatedR4.LeaseholderNodeID != 2 || updatedR4.Tier != virtuallog.TierColdS3CAS {
		t.Fatalf("unexpected updated R4: %+v", updatedR4)
	}
	if _, _, err := dir.UpdateRangeReplicas(ctx, 4, updatedR4.RangeEpoch, []uint64{2, 3, 5}, nil, 2, 1, virtuallog.TierColdS3CAS); !errors.Is(err, rangedir.ErrStaleRangeEpoch) {
		t.Fatalf("consensus epoch regression = %v, want ErrStaleRangeEpoch", err)
	}

	// Merge non-adjacent ranges fails closed with ErrInvalidRangeLayout.
	if _, _, err := dir.CommitMergeDescriptors(ctx, 1, 2, r1Final.RangeEpoch, r2Left.RangeEpoch); !errors.Is(err, rangedir.ErrInvalidRangeLayout) {
		t.Fatalf("non-adjacent merge = %v, want ErrInvalidRangeLayout", err)
	}
	// Merge adjacent R2 ["m", "t") epoch 3 and R4 ["t", nil) epoch 4 -> R2 ["m", nil) epoch 5!
	merged, ver, err := dir.CommitMergeDescriptors(ctx, 2, 4, r2Left.RangeEpoch, updatedR4.RangeEpoch)
	if err != nil {
		t.Fatalf("CommitMergeDescriptors(2, 4): %v", err)
	}
	if merged.RangeID != 2 || !bytes.Equal(merged.StartKey, []byte("m")) || merged.EndKey != nil || merged.RangeEpoch != updatedR4.RangeEpoch+1 {
		t.Fatalf("unexpected merged range: %+v (ver=%d)", merged, ver)
	}
	if err := cache.ApplyHint(merged); !err {
		t.Fatalf("cache.ApplyHint(merged) = false, want true")
	}
	afterMerge, ok := cache.Lookup(highKey)
	if !ok || afterMerge.RangeID != 2 || afterMerge.RangeEpoch != merged.RangeEpoch {
		t.Fatalf("cache after merge hint = (%+v, %v), want R2@%d", afterMerge, ok, merged.RangeEpoch)
	}

	// Prefix-tie binary search correctness (keys sharing identical 8-byte prefix
	// and null-padded short keys like "a" vs "a\x00" and "" vs "\x00").
	prefixLayout := []rangedir.RangeDescriptor{
		{RangeID: 1, StartKey: nil, EndKey: []byte{0x00}, RangeEpoch: 1},
		{RangeID: 2, StartKey: []byte{0x00}, EndKey: []byte("a"), RangeEpoch: 1},
		{RangeID: 3, StartKey: []byte("a"), EndKey: []byte("a\x00"), RangeEpoch: 1},
		{RangeID: 4, StartKey: []byte("a\x00"), EndKey: []byte("aaaaaaaa1"), RangeEpoch: 1},
		{RangeID: 5, StartKey: []byte("aaaaaaaa1"), EndKey: []byte("aaaaaaaa2"), RangeEpoch: 1},
		{RangeID: 6, StartKey: []byte("aaaaaaaa2"), EndKey: nil, RangeEpoch: 1},
	}
	prefixCache := rangedir.NewRangeCache(nil)
	if err := prefixCache.ReplaceAll(prefixLayout); err != nil {
		t.Fatalf("ReplaceAll(prefixLayout): %v", err)
	}
	for _, tc := range []struct {
		key  []byte
		want rangedir.RangeID
	}{
		{nil, 1},
		{[]byte{}, 1},
		{[]byte{0x00}, 2},
		{[]byte{0x00, 0x00}, 2},
		{[]byte("a"), 3},
		{[]byte("a\x00"), 4},
		{[]byte("aaaaaaaa0"), 4},
		{[]byte("aaaaaaaa1"), 5},
		{[]byte("aaaaaaaa1z"), 5},
		{[]byte("aaaaaaaa2"), 6},
		{[]byte{0xff, 0xff}, 6},
	} {
		got, ok := prefixCache.Lookup(tc.key)
		if !ok || got.RangeID != tc.want {
			t.Fatalf("prefixCache.Lookup(%x) = (range=%d, ok=%v), want range=%d", tc.key, got.RangeID, ok, tc.want)
		}
	}

	// Eviction-gap anti-regression: evicting R2@epoch5 must prevent delayed older
	// hints (e.g. epoch 3) from refilling the temporary gap and regressing epoch.
	gapCache := rangedir.NewRangeCache(nil)
	rHigh := rangedir.RangeDescriptor{RangeID: 2, StartKey: []byte("m"), EndKey: nil, RangeEpoch: 5}
	if !gapCache.ApplyHint(rHigh) {
		t.Fatalf("ApplyHint(rHigh) = false")
	}
	if !gapCache.EvictAndApplyHint(rHigh, rangedir.RangeDescriptor{}) {
		t.Fatalf("EvictAndApplyHint(rHigh, empty) = false")
	}
	if _, ok := gapCache.Lookup([]byte("z")); ok {
		t.Fatalf("expected cache miss immediately after evicting rHigh")
	}
	rDelayed := rangedir.RangeDescriptor{RangeID: 9, StartKey: []byte("k"), EndKey: nil, RangeEpoch: 3}
	if gapCache.ApplyHint(rDelayed) {
		t.Fatalf("ApplyHint must reject delayed epoch-3 hint over evicted epoch-5 gap")
	}
	rNewer := rangedir.RangeDescriptor{RangeID: 2, StartKey: []byte("m"), EndKey: nil, RangeEpoch: 6}
	if !gapCache.ApplyHint(rNewer) {
		t.Fatalf("ApplyHint must accept newer epoch-6 hint over evicted epoch-5 gap")
	}
}

type countingMetadataStore struct {
	inner controlplane.MetadataStore
	loads atomic.Int64
	delay time.Duration
}

func (s *countingMetadataStore) Load(ctx context.Context) (*controlplane.ClusterState, string, error) {
	s.loads.Add(1)
	if s.delay > 0 {
		time.Sleep(s.delay)
	}
	return s.inner.Load(ctx)
}

func (s *countingMetadataStore) CompareAndSwap(ctx context.Context, expectedToken string, next *controlplane.ClusterState) (string, error) {
	return s.inner.CompareAndSwap(ctx, expectedToken, next)
}

func TestRangeCache_SingleflightRefreshCoalesces64Goroutines(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	base := controlplane.NewMemoryStore()
	dirSetup, err := rangedir.NewDirectory(base)
	if err != nil {
		t.Fatalf("NewDirectory: %v", err)
	}
	if _, _, err := dirSetup.BootstrapInitialRange(ctx, rangedir.RangeDescriptor{
		RangeID:    1,
		RangeEpoch: 1,
		Voters:     []uint64{1, 2, 3},
	}); err != nil {
		t.Fatalf("BootstrapInitialRange: %v", err)
	}

	counted := &countingMetadataStore{inner: base, delay: 15 * time.Millisecond}
	dir, err := rangedir.NewDirectory(counted)
	if err != nil {
		t.Fatalf("NewDirectory(counted): %v", err)
	}
	cache := rangedir.NewRangeCache(dir)

	const workers = 64
	start := make(chan struct{})
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-start
			key := []byte(fmt.Sprintf("k-%03d", id))
			desc, err := cache.Resolve(ctx, key)
			if err != nil {
				errs <- err
				return
			}
			if desc.RangeID != 1 {
				errs <- fmt.Errorf("unexpected RangeID %d", desc.RangeID)
			}
		}(i)
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent Resolve error: %v", err)
	}
	if got := counted.loads.Load(); got != 1 {
		t.Fatalf("singleflight coalescing failed: expected 1 MetadataStore.Load across %d concurrent misses, got %d", workers, got)
	}
}

func TestRangeDirectory_MetaRaftStoreIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	metaStore, err := controlplane.NewMetaRaftStore(ctx, controlplane.MetaRaftConfig{
		PartitionID:      "_meta_ranges_test",
		NodeIDs:          []uint64{1, 2, 3},
		Transport:        safekeeper.NewMemoryTransport(1),
		CompactThreshold: -1,
	})
	if err != nil {
		t.Fatalf("NewMetaRaftStore: %v", err)
	}
	defer func() { _ = metaStore.Close() }()

	if _, err := metaStore.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}

	dir, err := rangedir.NewDirectory(metaStore)
	if err != nil {
		t.Fatalf("NewDirectory(MetaRaftStore): %v", err)
	}

	r1, _, err := dir.BootstrapInitialRange(ctx, rangedir.RangeDescriptor{
		RangeID:           1,
		RangeEpoch:        1,
		ConsensusEpoch:    1,
		Voters:            []uint64{1, 2, 3},
		LeaseholderNodeID: 1,
		Tier:              virtuallog.TierHotSafekeeper,
	})
	if err != nil {
		t.Fatalf("BootstrapInitialRange on MetaRaftStore: %v", err)
	}
	left, right, _, err := dir.CommitSplitDescriptors(ctx, r1.RangeID, r1.RangeEpoch, []byte("m"), 2)
	if err != nil {
		t.Fatalf("CommitSplitDescriptors on MetaRaftStore: %v", err)
	}
	if left.RangeID != 1 || right.RangeID != 2 || right.EndKey != nil {
		t.Fatalf("unexpected MetaRaft split: left=%+v right=%+v", left, right)
	}

	cache := rangedir.NewRangeCache(dir)
	got, err := cache.Resolve(ctx, []byte{0xff, 0xff})
	if err != nil {
		t.Fatalf("Resolve on MetaRaftStore: %v", err)
	}
	if !got.Equal(right) {
		t.Fatalf("Resolve(0xffff) = %+v, want %+v", got, right)
	}
}

func TestRangeDirectory_CoexistsWithControlPlaneController(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := controlplane.NewMemoryStore()

	dir, err := rangedir.NewDirectory(store)
	if err != nil {
		t.Fatalf("NewDirectory: %v", err)
	}
	r1, _, err := dir.BootstrapInitialRange(ctx, rangedir.RangeDescriptor{
		RangeID:           1,
		RangeEpoch:        1,
		ConsensusEpoch:    1,
		Voters:            []uint64{1, 2, 3},
		LeaseholderNodeID: 1,
		Tier:              virtuallog.TierHotSafekeeper,
	})
	if err != nil {
		t.Fatalf("BootstrapInitialRange: %v", err)
	}
	left, right, _, err := dir.CommitSplitDescriptors(ctx, r1.RangeID, r1.RangeEpoch, []byte("m"), 2)
	if err != nil {
		t.Fatalf("CommitSplitDescriptors: %v", err)
	}

	now := time.Date(2026, 12, 25, 6, 0, 0, 0, time.UTC)
	ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store:    store,
		Executor: controlplane.NoopExecutor{},
		Clock:    func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewController: %v", err)
	}
	for i, az := range []string{"az-1", "az-2", "az-3"} {
		if _, err := ctrl.RegisterNode(ctx, controlplane.NodeInfo{
			NodeID:             fmt.Sprintf("node-%d", i+1),
			AZ:                 az,
			Role:               controlplane.NodeRoleCombined,
			CapacityPartitions: 16,
		}); err != nil {
			t.Fatalf("RegisterNode %d: %v", i+1, err)
		}
	}
	if _, err := ctrl.CreatePartition(ctx, "app-part-1", controlplane.TierHot); err != nil {
		t.Fatalf("CreatePartition: %v", err)
	}

	// ListPartitions must contain ONLY real application partitions (zero leaked catalog entry).
	parts, err := ctrl.ListPartitions(ctx)
	if err != nil {
		t.Fatalf("ListPartitions: %v", err)
	}
	if len(parts) != 1 || parts[0].PartitionID != "app-part-1" {
		t.Fatalf("unexpected ListPartitions: %+v", parts)
	}

	// Run ReconcileOnce (including after advancing clock so health checks & planner execute).
	if _, err := ctrl.ReconcileOnce(ctx); err != nil {
		t.Fatalf("ReconcileOnce (healthy): %v", err)
	}
	now = now.Add(2 * time.Minute)
	if _, err := ctrl.ReconcileOnce(ctx); err != nil {
		t.Fatalf("ReconcileOnce (stale nodes): %v", err)
	}

	// Range catalog MUST remain 100% intact after Controller mutations and reconciliation.
	snap, _, err := dir.Snapshot(ctx)
	if err != nil {
		t.Fatalf("dir.Snapshot after Controller.ReconcileOnce: %v", err)
	}
	if len(snap) != 2 || !snap[0].Equal(left) || !snap[1].Equal(right) {
		t.Fatalf("range catalog corrupted by Controller: got %+v, want [%+v, %+v]", snap, left, right)
	}

	// Subsequent Directory mutation must preserve Controller's partitions intact.
	if _, _, _, err := dir.CommitSplitDescriptors(ctx, right.RangeID, right.RangeEpoch, []byte("t"), 3); err != nil {
		t.Fatalf("second CommitSplitDescriptors: %v", err)
	}
	partsAfter, err := ctrl.ListPartitions(ctx)
	if err != nil {
		t.Fatalf("ListPartitions after split: %v", err)
	}
	if len(partsAfter) != 1 || partsAfter[0].PartitionID != "app-part-1" {
		t.Fatalf("Directory split mutated Controller partitions: %+v", partsAfter)
	}
}

type scriptedMetadataStore struct {
	inner           controlplane.MetadataStore
	loads           atomic.Int64
	startedCh       chan struct{}
	releaseCh       chan struct{}
	fetchCanceledCh chan struct{}
	returnErr       error
	panicFirst      atomic.Bool
}

func (s *scriptedMetadataStore) Load(ctx context.Context) (*controlplane.ClusterState, string, error) {
	n := s.loads.Add(1)
	if n == 1 && s.panicFirst.Load() {
		panic("injected snapshot store panic")
	}
	if s.returnErr != nil {
		return nil, "", s.returnErr
	}
	if s.startedCh != nil && n == 1 {
		close(s.startedCh)
	}
	if s.releaseCh != nil && n == 1 {
		select {
		case <-s.releaseCh:
		case <-ctx.Done():
			if s.fetchCanceledCh != nil {
				close(s.fetchCanceledCh)
			}
			return nil, "", ctx.Err()
		}
	}
	return s.inner.Load(ctx)
}

func (s *scriptedMetadataStore) CompareAndSwap(ctx context.Context, expectedToken string, next *controlplane.ClusterState) (string, error) {
	return s.inner.CompareAndSwap(ctx, expectedToken, next)
}

func TestRangeCache_SingleflightCancelDeadlineAndPanicSafety(t *testing.T) {
	t.Parallel()

	newSeededBase := func(t *testing.T) *controlplane.MemoryStore {
		t.Helper()
		base := controlplane.NewMemoryStore()
		setupDir, err := rangedir.NewDirectory(base)
		if err != nil {
			t.Fatalf("NewDirectory: %v", err)
		}
		if _, _, err := setupDir.BootstrapInitialRange(context.Background(), rangedir.RangeDescriptor{
			RangeID:    1,
			RangeEpoch: 1,
		}); err != nil {
			t.Fatalf("BootstrapInitialRange: %v", err)
		}
		return base
	}

	t.Run("Caller1Canceled_Caller2Succeeds", func(t *testing.T) {
		store := &scriptedMetadataStore{
			inner:     newSeededBase(t),
			startedCh: make(chan struct{}),
			releaseCh: make(chan struct{}),
		}
		dir, _ := rangedir.NewDirectory(store)
		cache := rangedir.NewRangeCache(dir)

		ctx1, cancel1 := context.WithCancel(context.Background())
		err1Ch := make(chan error, 1)
		go func() { err1Ch <- cache.Refresh(ctx1) }()

		<-store.startedCh
		caller2Started := make(chan struct{})
		err2Ch := make(chan error, 1)
		go func() {
			close(caller2Started)
			err2Ch <- cache.Refresh(context.Background())
		}()
		<-caller2Started
		time.Sleep(30 * time.Millisecond)

		cancel1()
		if err := <-err1Ch; !errors.Is(err, context.Canceled) {
			t.Fatalf("caller 1 err = %v, want context.Canceled", err)
		}
		close(store.releaseCh)
		if err := <-err2Ch; err != nil {
			t.Fatalf("caller 2 failed after caller 1 cancel: %v", err)
		}
		if got := store.loads.Load(); got != 1 {
			t.Fatalf("expected 1 coalesced Load, got %d", got)
		}
	})

	t.Run("Caller1ShortDeadline_Caller2Succeeds", func(t *testing.T) {
		store := &scriptedMetadataStore{
			inner:     newSeededBase(t),
			startedCh: make(chan struct{}),
			releaseCh: make(chan struct{}),
		}
		dir, _ := rangedir.NewDirectory(store)
		cache := rangedir.NewRangeCache(dir)

		ctx1, cancel1 := context.WithTimeout(context.Background(), 150*time.Millisecond)
		defer cancel1()
		err1Ch := make(chan error, 1)
		go func() { err1Ch <- cache.Refresh(ctx1) }()

		<-store.startedCh
		caller2Started := make(chan struct{})
		err2Ch := make(chan error, 1)
		go func() {
			close(caller2Started)
			err2Ch <- cache.Refresh(context.Background())
		}()
		<-caller2Started

		if err := <-err1Ch; !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("caller 1 err = %v, want context.DeadlineExceeded", err)
		}
		close(store.releaseCh)
		if err := <-err2Ch; err != nil {
			t.Fatalf("caller 2 failed after caller 1 deadline: %v", err)
		}
		if got := store.loads.Load(); got != 1 {
			t.Fatalf("expected 1 coalesced Load, got %d", got)
		}
	})

	t.Run("MetadataStoreLoadCanceledDoesNotSpin", func(t *testing.T) {
		store := &scriptedMetadataStore{
			inner:     newSeededBase(t),
			returnErr: fmt.Errorf("store aborted: %w", context.Canceled),
		}
		dir, _ := rangedir.NewDirectory(store)
		cache := rangedir.NewRangeCache(dir)

		err := cache.Refresh(context.Background())
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Refresh err = %v, want context.Canceled", err)
		}
		if got := store.loads.Load(); got != 1 {
			t.Fatalf("expected exactly 1 Load (no spin loop), got %d", got)
		}
	})

	t.Run("LastWaiterCancelCancelsFetchCtx", func(t *testing.T) {
		store := &scriptedMetadataStore{
			inner:           newSeededBase(t),
			startedCh:       make(chan struct{}),
			releaseCh:       make(chan struct{}),
			fetchCanceledCh: make(chan struct{}),
		}
		dir, _ := rangedir.NewDirectory(store)
		cache := rangedir.NewRangeCache(dir)

		ctx1, cancel1 := context.WithCancel(context.Background())
		err1Ch := make(chan error, 1)
		go func() { err1Ch <- cache.Refresh(ctx1) }()

		<-store.startedCh
		cancel1()
		if err := <-err1Ch; !errors.Is(err, context.Canceled) {
			t.Fatalf("sole waiter err = %v, want context.Canceled", err)
		}
		select {
		case <-store.fetchCanceledCh:
		case <-time.After(2 * time.Second):
			t.Fatalf("expected underlying fetchCtx to cancel promptly after last waiter left")
		}
	})

	t.Run("SnapshotPanicDoesNotDeadlock", func(t *testing.T) {
		store := &scriptedMetadataStore{inner: newSeededBase(t)}
		store.panicFirst.Store(true)
		dir, _ := rangedir.NewDirectory(store)
		cache := rangedir.NewRangeCache(dir)

		err := cache.Refresh(context.Background())
		if err == nil || !strings.Contains(err.Error(), "panic") {
			t.Fatalf("first Refresh after panic = %v, want panic error", err)
		}
		// Subsequent Refresh must succeed cleanly (no stuck sfInFlight).
		if err := cache.Refresh(context.Background()); err != nil {
			t.Fatalf("subsequent Refresh failed: %v", err)
		}
		if desc, ok := cache.Lookup([]byte("k")); !ok || desc.RangeID != 1 {
			t.Fatalf("expected cached RangeID=1 after recovery, got (%+v, %v)", desc, ok)
		}
	})
}

func TestRangeDirectory_CatalogValidationAndFinalAttemptHeal(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	for _, tc := range []struct {
		name string
		raw  string
	}{
		{
			name: "unsupported schema version",
			raw:  `{"schema_version":99,"version":1,"ranges":[{"range_id":1,"range_epoch":1}]}`,
		},
		{
			name: "zero catalog version",
			raw:  `{"schema_version":1,"version":0,"ranges":[{"range_id":1,"range_epoch":1}]}`,
		},
	} {
		store := controlplane.NewMemoryStore()
		st := controlplane.NewClusterState()
		st.Version = 1
		st.RangeCatalog = json.RawMessage(tc.raw)
		if _, err := store.CompareAndSwap(ctx, "", st); err != nil {
			t.Fatalf("%s: seed CompareAndSwap: %v", tc.name, err)
		}
		dir, err := rangedir.NewDirectory(store)
		if err != nil {
			t.Fatalf("%s: NewDirectory: %v", tc.name, err)
		}
		if _, _, err := dir.Snapshot(ctx); !errors.Is(err, rangedir.ErrInvalidRangeLayout) {
			t.Fatalf("%s: Snapshot() = %v, want ErrInvalidRangeLayout", tc.name, err)
		}
	}

	// ExecuteWithRetry with maxRetries == 0 must STILL heal cache with mismatch.Actual
	// on the final attempt before returning ErrRangeEpochMismatch.
	stale := rangedir.RangeDescriptor{RangeID: 1, StartKey: nil, EndKey: nil, RangeEpoch: 1}
	actual := rangedir.RangeDescriptor{RangeID: 2, StartKey: []byte("m"), EndKey: nil, RangeEpoch: 2}
	cache := rangedir.NewRangeCache(nil)
	if err := cache.ReplaceAll([]rangedir.RangeDescriptor{stale}); err != nil {
		t.Fatalf("ReplaceAll: %v", err)
	}
	err := cache.ExecuteWithRetry(ctx, []byte("z"), 0, func(desc rangedir.RangeDescriptor) error {
		return rangedir.CheckRequestTarget(actual, desc.RangeID, desc.RangeEpoch, []byte("z"))
	})
	if !errors.Is(err, rangedir.ErrRangeEpochMismatch) {
		t.Fatalf("ExecuteWithRetry(maxRetries=0) = %v, want ErrRangeEpochMismatch", err)
	}
	healed, ok := cache.Lookup([]byte("z"))
	if !ok || !healed.Equal(actual) {
		t.Fatalf("expected cache healed on final attempt to %+v, got (%+v, %v)", actual, healed, ok)
	}
}

func build10kRangeTable() ([]rangedir.RangeDescriptor, [][]byte) {
	const numRanges = 10000
	descs := make([]rangedir.RangeDescriptor, numRanges)
	keys := make([][]byte, numRanges)
	for i := 0; i < numRanges; i++ {
		var start, end []byte
		if i > 0 {
			start = make([]byte, 8)
			binary.BigEndian.PutUint64(start, uint64(i)*1000)
		}
		if i < numRanges-1 {
			end = make([]byte, 8)
			binary.BigEndian.PutUint64(end, uint64(i+1)*1000)
		}
		descs[i] = rangedir.RangeDescriptor{
			RangeID:           rangedir.RangeID(i + 1),
			StartKey:          start,
			EndKey:            end,
			RangeEpoch:        1,
			ConsensusEpoch:    1,
			Voters:            []uint64{1, 2, 3},
			LeaseholderNodeID: 1,
			Tier:              virtuallog.TierHotSafekeeper,
		}
		k := make([]byte, 8)
		binary.BigEndian.PutUint64(k, uint64(i)*1000+500)
		keys[i] = k
	}
	return descs, keys
}

func BenchmarkRangeCache_Lookup10kRanges(b *testing.B) {
	descs, keys := build10kRangeTable()
	cache := rangedir.NewRangeCache(nil)
	if err := cache.ReplaceAll(descs); err != nil {
		b.Fatalf("ReplaceAll: %v", err)
	}

	b.Run("Serial", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		var sink rangedir.RangeID
		for i := 0; i < b.N; i++ {
			k := keys[(i*2654435761)%len(keys)]
			desc, ok := cache.Lookup(k)
			if !ok {
				b.Fatalf("unexpected miss")
			}
			sink = desc.RangeID
		}
		_ = sink
	})

	b.Run("Parallel64", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		const goroutines = 64
		var idx atomic.Int64
		var wg sync.WaitGroup
		perWorker := b.N / goroutines
		rem := b.N % goroutines
		for g := 0; g < goroutines; g++ {
			iters := perWorker
			if g < rem {
				iters++
			}
			wg.Add(1)
			go func(seed, n int) {
				defer wg.Done()
				var sink rangedir.RangeID
				x := seed * 7919
				for i := 0; i < n; i++ {
					x = (x*1103515245 + 12345) & 0x7fffffff
					desc, ok := cache.Lookup(keys[x%len(keys)])
					if !ok {
						idx.Store(-1)
						return
					}
					sink = desc.RangeID
				}
				idx.Add(int64(sink & 1))
			}(g+1, iters)
		}
		wg.Wait()
		if idx.Load() < 0 {
			b.Fatalf("unexpected cache miss in Parallel64")
		}
	})
}

func BenchmarkRangeCache_OneHopStaleHeal(b *testing.B) {
	ctx := context.Background()
	stale := rangedir.RangeDescriptor{
		RangeID:    1,
		StartKey:   nil,
		EndKey:     nil,
		RangeEpoch: 1,
		Voters:     []uint64{1, 2, 3},
	}
	actual := rangedir.RangeDescriptor{
		RangeID:    2,
		StartKey:   []byte("m"),
		EndKey:     nil,
		RangeEpoch: 2,
		Voters:     []uint64{1, 2, 3},
	}
	key := []byte("z")
	cache := rangedir.NewRangeCache(nil)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := cache.ReplaceAll([]rangedir.RangeDescriptor{stale}); err != nil {
			b.Fatal(err)
		}
		if err := cache.ExecuteWithRetry(ctx, key, 1, func(desc rangedir.RangeDescriptor) error {
			return rangedir.CheckRequestTarget(actual, desc.RangeID, desc.RangeEpoch, key)
		}); err != nil {
			b.Fatal(err)
		}
	}
}

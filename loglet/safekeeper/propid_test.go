package safekeeper

import (
	"testing"

	"treedb.dev/replication"
)

func TestAllocPropID_No32BitWrapAndSkipsZero(t *testing.T) {
	mask, err := newBootPropIDMask()
	if err != nil {
		t.Fatalf("newBootPropIDMask: %v", err)
	}
	if mask == 0 {
		t.Fatalf("expected non-zero 64-bit propIDMask")
	}

	l := &Loglet{propIDMask: mask}

	// Capture initial proposal IDs starting at counter 1..4.
	seen := make(map[uint64]struct{}, 16)
	for i := 0; i < 4; i++ {
		id := l.allocPropID()
		if id == 0 {
			t.Fatalf("allocPropID returned 0 at step %d", i)
		}
		if _, dup := seen[id]; dup {
			t.Fatalf("duplicate propID 0x%x at step %d", id, i)
		}
		seen[id] = struct{}{}
	}

	// Jump right before the uint32 boundary (0xfffffffe -> 0xffffffff -> 0x100000000 -> 0x100000001 -> 0x100000002)
	// and verify allocPropID never truncates to 32 bits or collides with counter 1..4.
	l.nextPropID.Store((uint64(1) << 32) - 2)
	for i := 0; i < 6; i++ {
		id := l.allocPropID()
		if id == 0 {
			t.Fatalf("allocPropID returned 0 across 32-bit boundary at step %d", i)
		}
		if _, dup := seen[id]; dup {
			t.Fatalf("propID 0x%x wrapped/collided across 32-bit boundary at step %d", id, i)
		}
		seen[id] = struct{}{}
	}

	// Explicitly verify zero-skipping when nextPropID+1 == propIDMask.
	l2 := &Loglet{propIDMask: 0x123456789abcdef0}
	l2.nextPropID.Store(l2.propIDMask - 1)
	id := l2.allocPropID()
	if id == 0 {
		t.Fatalf("allocPropID failed to skip 0 when seq == propIDMask")
	}
	want := l2.propIDMask ^ (l2.propIDMask + 1)
	if id != want {
		t.Fatalf("allocPropID after zero-skip = 0x%x, want 0x%x", id, want)
	}
}

func TestSortedPropOutcomes_PinnedNeverEvicted(t *testing.T) {
	total := maxCompactedSeenProps + 64
	seen := make(map[uint64]replication.Watermark, total)
	for i := 1; i <= total; i++ {
		seen[uint64(i)] = replication.Watermark{
			PartitionID: "p1",
			Epoch:       1,
			Term:        1,
			Index:       uint64(i),
		}
	}
	// Pin the oldest proposal ID (Index 1) so it must survive eviction even
	// though more than maxCompactedSeenProps newer proposals exist.
	pinned := map[uint64]struct{}{1: {}}

	legacy, outcomes := sortedPropOutcomes(seen, pinned)
	if len(legacy) != 0 {
		t.Fatalf("expected no duplicate legacy SeenProps when outcomes carry watermarks, got %d", len(legacy))
	}
	if len(outcomes) != maxCompactedSeenProps {
		t.Fatalf("expected %d outcomes, got %d", maxCompactedSeenProps, len(outcomes))
	}
	foundPinned := false
	foundOldestUnpinned := false
	foundNewest := false
	for _, po := range outcomes {
		if po.PropID == 1 {
			foundPinned = true
		}
		if po.PropID == 2 {
			foundOldestUnpinned = true
		}
		if po.PropID == uint64(total) {
			foundNewest = true
		}
	}
	if !foundPinned {
		t.Fatalf("pinned oldest propID 1 was unexpectedly evicted")
	}
	if foundOldestUnpinned {
		t.Fatalf("unpinned old propID 2 should have been evicted")
	}
	if !foundNewest {
		t.Fatalf("newest propID %d missing from outcomes", total)
	}
}

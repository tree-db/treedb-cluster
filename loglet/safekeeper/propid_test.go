package safekeeper

import "testing"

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

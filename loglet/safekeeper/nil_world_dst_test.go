package safekeeper

import (
	"fmt"
	"testing"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
)

func TestNilWorldHelpersUnderSimulation(t *testing.T) {
	runOnce := func(seed uint64) uint64 {
		t.Helper()
		var (
			mask   uint64
			ran    bool
			runErr error
		)
		res := dsttest.RunSeed(seed, dsttest.Options{}, func(h *dsttest.Harness) {
			h.Host("nil-world", func(w *dst.World) {
				var err error
				mask, err = newBootPropIDMaskForWorld(nil)
				if err != nil {
					runErr = fmt.Errorf("newBootPropIDMaskForWorld(nil): %w", err)
					return
				}
				done := dst.MakeChan[struct{}](w, 1)
				worldGo(nil, func() {
					ran = true
					done.Send(struct{}{})
				})
				done.Recv()
			})
		}, t.Logf)
		if res.Err != nil {
			t.Fatalf("dsttest.RunSeed(%d) failed (kind=%s): %v", seed, res.Kind, res.Err)
		}
		if runErr != nil {
			t.Fatalf("seed %d: %v", seed, runErr)
		}
		if mask == 0 {
			t.Fatalf("seed %d: expected non-zero boot propID mask", seed)
		}
		if !ran {
			t.Fatalf("seed %d: expected worldGo(nil, ...) closure to run", seed)
		}
		return mask
	}

	m1 := runOnce(42)
	m2 := runOnce(42)
	if m1 != m2 {
		t.Fatalf("newBootPropIDMaskForWorld(nil) not deterministic for seed 42: %#x != %#x", m1, m2)
	}
}

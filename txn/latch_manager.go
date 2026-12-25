package txn

import (
	"bytes"
	"context"
	"math/bits"
	"sync"
	"sync/atomic"

	"github.com/prince776/go-dst-kit/dst"
)

const numLatchStripes = 256

type latchStripe struct {
	mu dst.RWMutex
	_  [64]byte // cache-line isolation across stripes
}

type activeSpan struct {
	id         uint64
	start, end []byte
	write      bool
}

// LatchManager provides 256-stripe hash-partitioned point latches with a bounded
// span table consulted only when range-scan latches are active. Lock order is
// strictly stripe[0] < ... < stripe[255] < spanMu.
type LatchManager struct {
	world       *dst.World
	simulated   bool
	guardPool   sync.Pool
	activeSpans atomic.Int64
	_           [56]byte
	stripes     [numLatchStripes]latchStripe
	spanMu      dst.Mutex
	spanCond    *dst.Cond
	nextSpan    uint64
	spans       []activeSpan
}

func NewLatchManager(world *dst.World) *LatchManager {
	w := dst.Or(world)
	lm := &LatchManager{world: w, simulated: dst.Simulated(w)}
	lm.spanCond = dst.NewCond(&lm.spanMu)
	lm.guardPool.New = func() any { return &LatchGuard{} }
	return lm
}

type LatchGuard struct {
	lm       *LatchManager
	inline   [4]uint8
	extra    []uint8
	n        int
	write    bool
	spanID   uint64
	released bool
}

func (g *LatchGuard) Release() {
	if g == nil || g.released {
		return
	}
	g.released = true
	lm := g.lm
	if lm == nil {
		return
	}
	if g.spanID != 0 {
		lm.releaseSpan(g.spanID)
	} else {
		for i := g.n - 1; i >= 0; i-- {
			var s uint8
			if i < len(g.inline) {
				s = g.inline[i]
			} else {
				s = g.extra[i-len(g.inline)]
			}
			lm.unlockStripe(s, g.write)
		}
	}
	if !lm.simulated && len(g.extra) == 0 {
		*g = LatchGuard{}
		lm.guardPool.Put(g)
	}
}

func (lm *LatchManager) getGuard() *LatchGuard {
	if lm.simulated {
		return &LatchGuard{lm: lm}
	}
	g := lm.guardPool.Get().(*LatchGuard)
	g.lm, g.released = lm, false
	return g
}

func (lm *LatchManager) lockStripe(s uint8, write bool) {
	if write {
		lm.stripes[s].mu.Lock()
	} else {
		lm.stripes[s].mu.RLock()
	}
}

func (lm *LatchManager) unlockStripe(s uint8, write bool) {
	if write {
		lm.stripes[s].mu.Unlock()
	} else {
		lm.stripes[s].mu.RUnlock()
	}
}

// AcquirePoint acquires a shared or exclusive point latch on key's stripe.
func (lm *LatchManager) AcquirePoint(ctx context.Context, key []byte, write bool) (*LatchGuard, error) {
	if ctx != nil && ctx.Done() != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	s := hashLatchKey(key)
	for {
		lm.lockStripe(s, write)
		if lm.activeSpans.Load() == 0 {
			g := lm.getGuard()
			g.inline[0], g.n, g.write = s, 1, write
			return g, nil
		}
		lm.spanMu.Lock()
		if !lm.keyConflictsSpanLocked(key, write) {
			lm.spanMu.Unlock()
			g := lm.getGuard()
			g.inline[0], g.n, g.write = s, 1, write
			return g, nil
		}
		lm.unlockStripe(s, write)
		err := lm.waitSpanCondLocked(ctx, func() bool { return lm.keyConflictsSpanLocked(key, write) })
		lm.spanMu.Unlock()
		if err != nil {
			return nil, err
		}
	}
}

// AcquirePoints acquires point latches in canonical ascending stripe order.
func (lm *LatchManager) AcquirePoints(ctx context.Context, keys [][]byte, write bool) (*LatchGuard, error) {
	if ctx != nil && ctx.Done() != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if len(keys) == 0 {
		return lm.getGuard(), nil
	}
	if len(keys) == 1 {
		return lm.AcquirePoint(ctx, keys[0], write)
	}
	var bm [4]uint64
	for _, k := range keys {
		s := hashLatchKey(k)
		bm[s>>6] |= 1 << (s & 63)
	}
	var stack [8]uint8
	stripes := stack[:0]
	for wi, w := range bm {
		for w != 0 {
			stripes = append(stripes, uint8((wi<<6)+bits.TrailingZeros64(w)))
			w &= w - 1
		}
	}
	for {
		for _, s := range stripes {
			lm.lockStripe(s, write)
		}
		if lm.activeSpans.Load() == 0 {
			return lm.makeMultiGuard(stripes, write), nil
		}
		lm.spanMu.Lock()
		conflict := func() bool {
			for _, k := range keys {
				if lm.keyConflictsSpanLocked(k, write) {
					return true
				}
			}
			return false
		}
		if !conflict() {
			lm.spanMu.Unlock()
			return lm.makeMultiGuard(stripes, write), nil
		}
		for i := len(stripes) - 1; i >= 0; i-- {
			lm.unlockStripe(stripes[i], write)
		}
		err := lm.waitSpanCondLocked(ctx, conflict)
		lm.spanMu.Unlock()
		if err != nil {
			return nil, err
		}
	}
}

// AcquireSpan acquires a shared or exclusive latch covering [start, end).
// Single-key point spans [k, k\x00) route through the 256-stripe fast path.
func (lm *LatchManager) AcquireSpan(ctx context.Context, start, end []byte, write bool) (*LatchGuard, error) {
	if len(start) > 0 && len(end) == len(start)+1 && end[len(start)] == 0x00 && bytes.Equal(start, end[:len(start)]) {
		return lm.AcquirePoint(ctx, start, write)
	}
	if ctx != nil && ctx.Done() != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	lm.spanMu.Lock()
	if err := lm.waitSpanCondLocked(ctx, func() bool { return lm.spanConflictsLocked(start, end, write) }); err != nil {
		lm.spanMu.Unlock()
		return nil, err
	}
	lm.nextSpan++
	id := lm.nextSpan
	lm.spans = append(lm.spans, activeSpan{id: id, start: bytes.Clone(start), end: bytes.Clone(end), write: write})
	lm.activeSpans.Add(1)
	lm.spanMu.Unlock()

	for i := range lm.stripes {
		lm.lockStripe(uint8(i), write)
		lm.unlockStripe(uint8(i), write)
	}
	g := lm.getGuard()
	g.spanID, g.write = id, write
	return g, nil
}

func (lm *LatchManager) makeMultiGuard(stripes []uint8, write bool) *LatchGuard {
	g := lm.getGuard()
	g.n, g.write = len(stripes), write
	copy(g.inline[:], stripes)
	if len(stripes) > len(g.inline) {
		g.extra = append([]uint8(nil), stripes[len(g.inline):]...)
	}
	return g
}

func (lm *LatchManager) releaseSpan(id uint64) {
	lm.spanMu.Lock()
	for i := range lm.spans {
		if lm.spans[i].id == id {
			lm.spans[i] = lm.spans[len(lm.spans)-1]
			lm.spans[len(lm.spans)-1] = activeSpan{}
			lm.spans = lm.spans[:len(lm.spans)-1]
			lm.activeSpans.Add(-1)
			break
		}
	}
	lm.spanCond.Broadcast()
	lm.spanMu.Unlock()
}

func (lm *LatchManager) waitSpanCondLocked(ctx context.Context, blocked func() bool) error {
	if ctx != nil && ctx.Done() != nil {
		stop := dst.AfterDone(ctx, func() { lm.spanMu.Lock(); lm.spanCond.Broadcast(); lm.spanMu.Unlock() })
		defer stop()
	}
	for blocked() {
		if ctx != nil && ctx.Done() != nil && ctx.Err() != nil {
			return ctx.Err()
		}
		lm.spanCond.Wait()
	}
	return nil
}

func (lm *LatchManager) keyConflictsSpanLocked(key []byte, write bool) bool {
	for i := range lm.spans {
		sp := &lm.spans[i]
		if (write || sp.write) && (len(sp.start) == 0 || bytes.Compare(key, sp.start) >= 0) && (len(sp.end) == 0 || bytes.Compare(key, sp.end) < 0) {
			return true
		}
	}
	return false
}

func (lm *LatchManager) spanConflictsLocked(start, end []byte, write bool) bool {
	for i := range lm.spans {
		sp := &lm.spans[i]
		if (write || sp.write) &&
			(len(end) == 0 || len(sp.start) == 0 || bytes.Compare(end, sp.start) > 0) &&
			(len(sp.end) == 0 || len(start) == 0 || bytes.Compare(sp.end, start) > 0) {
			return true
		}
	}
	return false
}

func hashLatchKey(key []byte) uint8 {
	var h uint64 = 14695981039346656037
	for i := 0; i < len(key); i++ {
		h = (h ^ uint64(key[i])) * 1099511628211
	}
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	return uint8(h ^ (h >> 33))
}

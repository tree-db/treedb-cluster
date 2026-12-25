package hlc

import (
	"bytes"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type manualClockSource struct {
	wallNano        atomic.Int64
	uncertaintyNano atomic.Int64
	ok              atomic.Bool
}

func newManualClockSource(startNano, uncertaintyNano int64) *manualClockSource {
	s := &manualClockSource{}
	s.wallNano.Store(startNano)
	s.uncertaintyNano.Store(uncertaintyNano)
	s.ok.Store(true)
	return s
}

func (m *manualClockSource) NowUnixNano() (int64, int64, bool) {
	return m.wallNano.Load(), m.uncertaintyNano.Load(), m.ok.Load()
}

func (m *manualClockSource) SetWall(ns int64) {
	m.wallNano.Store(ns)
}

func (m *manualClockSource) Advance(d time.Duration) {
	m.wallNano.Add(int64(d))
}

func TestClockSource_SystemAndDST(t *testing.T) {
	sys := NewSystemClockSource(DefaultMaxOffset)
	w1, u1, ok1 := sys.NowUnixNano()
	if !ok1 || w1 <= 0 || u1 != int64(DefaultMaxOffset) {
		t.Fatalf("unexpected SystemClockSource reading: wall=%d unc=%d ok=%v", w1, u1, ok1)
	}

	dstSrc := NewDSTClockSource(nil, 150*time.Millisecond)
	w2, u2, ok2 := dstSrc.NowUnixNano()
	if !ok2 || w2 <= 0 || u2 != int64(150*time.Millisecond) {
		t.Fatalf("unexpected DSTClockSource reading: wall=%d unc=%d ok=%v", w2, u2, ok2)
	}
}

func TestHLC_BackwardWallJumpMonotonicityAndRoguePeerRejection(t *testing.T) {
	const baseWall = int64(1_700_000_000_000_000_000) // ~2023-11-14 UTC
	src := newManualClockSource(baseWall, int64(DefaultMaxOffset))
	clk, err := NewClock(Config{
		Source:    src,
		MaxOffset: DefaultMaxOffset,
	})
	if err != nil {
		t.Fatalf("NewClock: %v", err)
	}

	t1 := clk.Now()
	t2 := clk.Now()
	if !t1.Less(t2) {
		t.Fatalf("expected strict monotonicity on same wall time: t1=%v t2=%v", t1, t2)
	}
	if t2.WallTime != baseWall || t2.Logical != t1.Logical+1 {
		t.Fatalf("expected logical increment at same wall time: t1=%v t2=%v", t1, t2)
	}

	// Backward NTP wall jump of 5 seconds must NEVER decrease HLC timestamp.
	src.SetWall(baseWall - int64(5*time.Second))
	t3 := clk.Now()
	if !t2.Less(t3) {
		t.Fatalf("backward wall jump broke monotonicity: t2=%v t3=%v", t2, t3)
	}
	if t3.WallTime != baseWall || t3.Logical != t2.Logical+1 {
		t.Fatalf("expected wall time clamped during backward jump: t2=%v t3=%v", t2, t3)
	}

	// Restore wall clock to baseWall and receive a valid remote timestamp within MaxOffset (+100ms).
	src.SetWall(baseWall)
	remoteValid := Timestamp{WallTime: baseWall + int64(100*time.Millisecond), Logical: 7}
	t4, err := clk.Update(remoteValid)
	if err != nil {
		t.Fatalf("Update(valid remote): %v", err)
	}
	if !remoteValid.Less(t4) {
		t.Fatalf("Update must advance strictly past remote timestamp: remote=%v got=%v", remoteValid, t4)
	}

	// Rogue peer +5s ahead MUST be rejected with ErrClockSkewExceeded without poisoning local HLC.
	beforeRogue := clk.Peek()
	rogue := Timestamp{WallTime: baseWall + int64(5*time.Second), Logical: 0}
	if _, err := clk.Update(rogue); !errors.Is(err, ErrClockSkewExceeded) {
		t.Fatalf("expected ErrClockSkewExceeded for +5s rogue peer, got %v", err)
	}
	afterRogue := clk.Peek()
	if afterRogue != beforeRogue {
		t.Fatalf("rogue peer poisoned local clock: before=%v after=%v", beforeRogue, afterRogue)
	}

	// Verify 12-byte big-endian codec and non-zero MVCC uint64 ordering.
	var prevBytes []byte
	var prevMVCC uint64
	for _, ts := range []Timestamp{t1, t2, t3, remoteValid, t4} {
		enc := ts.EncodeBytes()
		dec, err := DecodeBytes(enc)
		if err != nil {
			t.Fatalf("DecodeBytes(%v): %v", ts, err)
		}
		if dec != ts {
			t.Fatalf("round-trip mismatch: want %v got %v", ts, dec)
		}
		if prevBytes != nil && bytes.Compare(prevBytes, enc) >= 0 {
			t.Fatalf("encoded bytes not strictly ordered: prev=%x cur=%x", prevBytes, enc)
		}
		mvccTS, err := ts.ToMVCCUint64()
		if err != nil {
			t.Fatalf("ToMVCCUint64(%v): %v", ts, err)
		}
		if mvccTS == 0 {
			t.Fatalf("MVCC uint64 timestamp must never be 0 (reserved in treedb.dev/engine/mvcc)")
		}
		if prevMVCC != 0 && mvccTS <= prevMVCC {
			t.Fatalf("MVCC uint64 timestamps not strictly monotonic: prev=%d cur=%d", prevMVCC, mvccTS)
		}
		prevBytes = enc
		prevMVCC = mvccTS
	}

	// OffsetMonitor: 1 rogue peer among 4 peers must NOT fence local node;
	// 3/4 peers reporting >80% MaxOffset drift MUST trigger OnSelfFence once.
	var fenced atomic.Int32
	var fenceReason atomic.Value
	mon := NewOffsetMonitor(OffsetMonitorConfig{
		MaxOffset: DefaultMaxOffset,
		OnSelfFence: func(estOffset time.Duration) {
			fenced.Add(1)
			fenceReason.Store(estOffset)
		},
	})
	now := time.Unix(0, baseWall)
	mon.RecordPeerSample("peer-1", 5*time.Millisecond, 2*time.Millisecond, now)
	mon.RecordPeerSample("peer-2", -4*time.Millisecond, 2*time.Millisecond, now)
	mon.RecordPeerSample("peer-3", 6*time.Millisecond, 2*time.Millisecond, now)
	mon.RecordPeerSample("peer-rogue", 5*time.Second, 2*time.Millisecond, now)
	if err := mon.CheckHealthy(now); err != nil {
		t.Fatalf("isolated rogue peer should not fence local node: %v", err)
	}
	if fenced.Load() != 0 {
		t.Fatalf("unexpected self-fence with isolated rogue peer")
	}

	// Now 3 of 4 peers report local clock drifted +220ms (> 80% of 250ms = 200ms).
	mon.RecordPeerSample("peer-1", 220*time.Millisecond, 2*time.Millisecond, now.Add(time.Second))
	mon.RecordPeerSample("peer-2", 215*time.Millisecond, 2*time.Millisecond, now.Add(time.Second))
	mon.RecordPeerSample("peer-3", 230*time.Millisecond, 2*time.Millisecond, now.Add(time.Second))
	if err := mon.CheckHealthy(now.Add(time.Second)); !errors.Is(err, ErrSelfFenced) {
		t.Fatalf("expected ErrSelfFenced when majority peers report >80%% MaxOffset drift, got %v", err)
	}
	if fenced.Load() != 1 {
		t.Fatalf("expected OnSelfFence called once, got %d", fenced.Load())
	}
}

func TestHLC_UncertaintySetAndConcurrentNow(t *testing.T) {
	const baseWall = int64(1_700_000_000_000_000_000)
	src := newManualClockSource(baseWall, int64(DefaultMaxOffset))
	clk, err := NewClock(Config{Source: src, MaxOffset: DefaultMaxOffset})
	if err != nil {
		t.Fatalf("NewClock: %v", err)
	}

	readTS := clk.Now()
	uset := NewUncertaintySet(readTS, clk.EffectiveUncertainty())
	if !uset.IsUncertain("node-2", readTS.AddWall(10*time.Millisecond)) {
		t.Fatalf("expected version within [ReadTS, MaxTS] on unobserved node-2 to be uncertain")
	}
	if uset.IsUncertain("node-2", readTS.AddWall(DefaultMaxOffset+time.Millisecond)) {
		t.Fatalf("version strictly above MaxTS must not be inside uncertainty interval")
	}
	// Observing node-2 at readTS+50ms shrinks node-2's uncertainty ceiling so future
	// versions above that observed timestamp on node-2 are no longer uncertain.
	uset.ObserveNode("node-2", readTS.AddWall(50*time.Millisecond))
	if uset.IsUncertain("node-2", readTS.AddWall(60*time.Millisecond)) {
		t.Fatalf("expected node-2 versions above observed node clock to skip redundant uncertainty restart")
	}

	// 64 concurrent goroutines generating strictly unique monotonic timestamps.
	const workers = 32
	const perWorker = 500
	seen := make([]map[Timestamp]struct{}, workers)
	var wg sync.WaitGroup
	for g := 0; g < workers; g++ {
		seen[g] = make(map[Timestamp]struct{}, perWorker)
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			var prev Timestamp
			for i := 0; i < perWorker; i++ {
				cur := clk.Now()
				if i > 0 && !prev.Less(cur) {
					t.Errorf("goroutine %d saw non-monotonic timestamps: prev=%v cur=%v", id, prev, cur)
					return
				}
				seen[id][cur] = struct{}{}
				prev = cur
			}
		}(g)
	}
	wg.Wait()

	total := make(map[Timestamp]struct{}, workers*perWorker)
	for g := 0; g < workers; g++ {
		for ts := range seen[g] {
			if _, dup := total[ts]; dup {
				t.Fatalf("duplicate HLC timestamp generated across goroutines: %v", ts)
			}
			total[ts] = struct{}{}
		}
	}
}

func BenchmarkHLC_NowSingleCore(b *testing.B) {
	clk, err := NewClock(Config{MaxOffset: DefaultMaxOffset})
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = clk.Now()
	}
}

func BenchmarkHLC_Now(b *testing.B) {
	clk, err := NewClock(Config{MaxOffset: DefaultMaxOffset})
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_ = clk.Now()
		}
	})
}

func BenchmarkHLC_Update(b *testing.B) {
	clk, err := NewClock(Config{MaxOffset: DefaultMaxOffset})
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			remote := clk.Peek()
			_, _ = clk.Update(remote)
		}
	})
}

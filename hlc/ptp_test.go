package hlc

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
)

// encodeClockBoundV2Segment builds a native-endian AWS ClockBound v2 shared
// memory segment matching ShmHeader (16 bytes) + ClockErrorBoundV2 (64 bytes).
func encodeClockBoundV2Segment(
	magic0, magic1, segsize uint32,
	version, generation uint16,
	asOfSec, asOfNsec int64,
	voidSec, voidNsec int64,
	boundNsec int64,
	disruptionMarker uint64,
	maxDriftPPB uint32,
	status ClockBoundStatus,
	disruptionEnabled bool,
) []byte {
	bufLen := int(segsize)
	if bufLen < ClockBoundV2MinSegmentSize {
		bufLen = ClockBoundV2MinSegmentSize
	}
	buf := make([]byte, bufLen)
	ne := binary.NativeEndian
	ne.PutUint32(buf[0:4], magic0)
	ne.PutUint32(buf[4:8], magic1)
	ne.PutUint32(buf[8:12], segsize)
	ne.PutUint16(buf[12:14], version)
	ne.PutUint16(buf[14:16], generation)

	ne.PutUint64(buf[16:24], uint64(asOfSec))
	ne.PutUint64(buf[24:32], uint64(asOfNsec))
	ne.PutUint64(buf[32:40], uint64(voidSec))
	ne.PutUint64(buf[40:48], uint64(voidNsec))
	ne.PutUint64(buf[48:56], uint64(boundNsec))
	ne.PutUint64(buf[56:64], disruptionMarker)
	ne.PutUint32(buf[64:68], maxDriftPPB)
	ne.PutUint32(buf[68:72], uint32(int32(status)))
	if disruptionEnabled {
		buf[72] = 1
	}
	return buf
}

func writeFileBytes(t testing.TB, path string, data []byte) {
	t.Helper()
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func TestClockSourceSelection_DefaultNTPAndModes(t *testing.T) {
	// Default empty mode MUST resolve to standard NTP.
	mode, err := ParseClockSourceMode("")
	if err != nil || mode != ClockSourceNTP {
		t.Fatalf("ParseClockSourceMode(\"\") = (%q, %v), want (%q, nil)", mode, err, ClockSourceNTP)
	}
	for _, tc := range []struct {
		in   string
		want ClockSourceMode
	}{
		{"ntp", ClockSourceNTP},
		{"NTP", ClockSourceNTP},
		{"auto", ClockSourceAuto},
		{"clockbound", ClockSourceClockBound},
		{"PTP", ClockSourcePTP},
	} {
		got, err := ParseClockSourceMode(tc.in)
		if err != nil || got != tc.want {
			t.Fatalf("ParseClockSourceMode(%q) = (%q, %v), want (%q, nil)", tc.in, got, err, tc.want)
		}
	}
	if _, err := ParseClockSourceMode("gps-magic"); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for unknown mode, got %v", err)
	}

	// Default zero config selects standard NTP SystemClockSource with 250ms bound.
	src, closer, err := OpenClockSource(SelectClockSourceConfig{})
	if err != nil {
		t.Fatalf("OpenClockSource(default): %v", err)
	}
	defer func() { _ = closer.Close() }()
	if _, ok := src.(*SystemClockSource); !ok {
		t.Fatalf("expected *SystemClockSource for default NTP mode, got %T", src)
	}
	wall, unc, ok := src.NowUnixNano()
	if !ok || wall <= 0 || unc != int64(DefaultMaxOffset) {
		t.Fatalf("unexpected default NTP reading: wall=%d unc=%d ok=%v", wall, unc, ok)
	}

	// auto mode MUST succeed cleanly on every platform (Linux, macOS, Windows).
	autoSrc, autoCloser, err := OpenClockSource(SelectClockSourceConfig{
		Mode:              ClockSourceAuto,
		FallbackMaxOffset: DefaultMaxOffset,
		ClockBound: ClockBoundConfig{
			Path: filepath.Join(t.TempDir(), "nonexistent-shm0"),
		},
	})
	if err != nil {
		t.Fatalf("OpenClockSource(auto): %v", err)
	}
	defer func() { _ = autoCloser.Close() }()
	if runtime.GOOS != "linux" {
		if _, ok := autoSrc.(*SystemClockSource); !ok {
			t.Fatalf("non-Linux auto mode must select *SystemClockSource, got %T", autoSrc)
		}
	}
}

func TestClockBoundShmReader_SeqlockSynchronizedAndFreeRunningFallback(t *testing.T) {
	if !clockBoundSupported {
		_, err := OpenClockBoundSource(ClockBoundConfig{
			Path:              filepath.Join(t.TempDir(), "shm0"),
			FallbackMaxOffset: DefaultMaxOffset,
		})
		if !errors.Is(err, ErrClockSourceUnsupported) {
			t.Fatalf("expected ErrClockSourceUnsupported on %s/%s, got %v", runtime.GOOS, runtime.GOARCH, err)
		}
		_, _, err = OpenClockSource(SelectClockSourceConfig{Mode: ClockSourceClockBound})
		if !errors.Is(err, ErrClockSourceUnsupported) {
			t.Fatalf("expected ErrClockSourceUnsupported for explicit clockbound on %s/%s, got %v", runtime.GOOS, runtime.GOARCH, err)
		}
		return
	}

	dir := t.TempDir()
	shmPath := filepath.Join(dir, "shm0")

	monoNow, err := monotonicCoarseNano()
	if err != nil {
		t.Fatalf("monotonicCoarseNano: %v", err)
	}
	asOfSec := monoNow / int64(time.Second)
	asOfNsec := monoNow % int64(time.Second)
	voidSec := asOfSec + 300
	voidNsec := asOfNsec

	// 1. Validate corrupt/malformed headers are rejected at open time.
	t.Run("InvalidHeadersRejected", func(t *testing.T) {
		cases := []struct {
			name    string
			data    []byte
			wantErr error
		}{
			{
				name:    "truncated",
				data:    make([]byte, 32),
				wantErr: ErrClockBoundMalformed,
			},
			{
				name: "bad_magic",
				data: encodeClockBoundV2Segment(
					0xDEADBEEF, 0xCAFEBABE, ClockBoundV2MinSegmentSize,
					ClockBoundV2Version, 2, asOfSec, asOfNsec, voidSec, voidNsec,
					int64(400*time.Microsecond), 0, 1000, ClockBoundStatusSynchronized, true,
				),
				wantErr: ErrClockBoundMalformed,
			},
			{
				name: "bad_segsize_too_small",
				data: encodeClockBoundV2Segment(
					ClockBoundShmMagic0, ClockBoundShmMagic1, 16,
					ClockBoundV2Version, 2, asOfSec, asOfNsec, voidSec, voidNsec,
					int64(400*time.Microsecond), 0, 1000, ClockBoundStatusSynchronized, true,
				),
				wantErr: ErrClockBoundMalformed,
			},
			{
				name: "bad_segsize_exceeds_file",
				data: encodeClockBoundV2Segment(
					ClockBoundShmMagic0, ClockBoundShmMagic1, ClockBoundV2MinSegmentSize+64,
					ClockBoundV2Version, 2, asOfSec, asOfNsec, voidSec, voidNsec,
					int64(400*time.Microsecond), 0, 1000, ClockBoundStatusSynchronized, true,
				)[:ClockBoundV2MinSegmentSize],
				wantErr: ErrClockBoundMalformed,
			},
			{
				name: "oversized_segsize_exceeds_cap",
				data: func() []byte {
					b := encodeClockBoundV2Segment(
						ClockBoundShmMagic0, ClockBoundShmMagic1, ClockBoundV2MinSegmentSize,
						ClockBoundV2Version, 2, asOfSec, asOfNsec, voidSec, voidNsec,
						int64(400*time.Microsecond), 0, 1000, ClockBoundStatusSynchronized, true,
					)
					binary.NativeEndian.PutUint32(b[8:12], ClockBoundMaxSegmentSize+64)
					return b
				}(),
				wantErr: ErrClockBoundMalformed,
			},
			{
				name: "unsupported_scalar_v3",
				data: encodeClockBoundV2Segment(
					ClockBoundShmMagic0, ClockBoundShmMagic1, ClockBoundV2MinSegmentSize,
					0x0003, 2, asOfSec, asOfNsec, voidSec, voidNsec,
					int64(400*time.Microsecond), 0, 1000, ClockBoundStatusSynchronized, true,
				),
				wantErr: ErrClockBoundVersionUnsupported,
			},
			{
				name: "unsupported_version_v3_only",
				data: encodeClockBoundV2Segment(
					ClockBoundShmMagic0, ClockBoundShmMagic1, ClockBoundV2MinSegmentSize,
					0x0303, 2, asOfSec, asOfNsec, voidSec, voidNsec,
					int64(400*time.Microsecond), 0, 1000, ClockBoundStatusSynchronized, true,
				),
				wantErr: ErrClockBoundVersionUnsupported,
			},
			{
				name: "uninitialized_generation_zero",
				data: encodeClockBoundV2Segment(
					ClockBoundShmMagic0, ClockBoundShmMagic1, ClockBoundV2MinSegmentSize,
					ClockBoundV2Version, 0, asOfSec, asOfNsec, voidSec, voidNsec,
					int64(400*time.Microsecond), 0, 1000, ClockBoundStatusSynchronized, true,
				),
				wantErr: ErrClockBoundUninitialized,
			},
		}

		for _, tc := range cases {
			p := filepath.Join(dir, tc.name+".shm")
			writeFileBytes(t, p, tc.data)
			src, err := OpenClockBoundSource(ClockBoundConfig{Path: p})
			if err == nil {
				_ = src.Close()
				t.Fatalf("%s: expected error %v, got nil", tc.name, tc.wantErr)
			}
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("%s: expected error %v, got %v", tc.name, tc.wantErr, err)
			}
		}
	})

	// 2. Synchronized ±400µs reading + dynamic hlc.Clock.EffectiveUncertainty().
	const baseBound = 400 * time.Microsecond
	seg := encodeClockBoundV2Segment(
		ClockBoundShmMagic0, ClockBoundShmMagic1, ClockBoundV2MinSegmentSize,
		ClockBoundV2Version, 2,
		asOfSec, asOfNsec,
		voidSec, voidNsec,
		int64(baseBound), 0, 1000, // 1 ppm drift
		ClockBoundStatusSynchronized, true,
	)
	writeFileBytes(t, shmPath, seg)

	var degradedCount atomic.Int32
	var lastDegradedStatus atomic.Int32
	src, err := OpenClockBoundSource(ClockBoundConfig{
		Path:              shmPath,
		FallbackMaxOffset: DefaultMaxOffset,
		MaxSeqlockRetries: 16,
		OnDegraded: func(st ClockBoundStatus) {
			degradedCount.Add(1)
			lastDegradedStatus.Store(int32(st))
		},
	})
	if err != nil {
		t.Fatalf("OpenClockBoundSource: %v", err)
	}
	defer func() { _ = src.Close() }()

	clk, err := NewClock(Config{
		Source:    src,
		MaxOffset: DefaultMaxOffset,
	})
	if err != nil {
		t.Fatalf("NewClock: %v", err)
	}

	reading := src.NowWithBound()
	if !reading.Synchronized || reading.Status != ClockBoundStatusSynchronized {
		t.Fatalf("expected synchronized reading, got %+v", reading)
	}
	if reading.EarliestNano >= reading.LatestNano {
		t.Fatalf("inverted bounds: earliest=%d latest=%d", reading.EarliestNano, reading.LatestNano)
	}
	if reading.BoundNano < int64(baseBound) || reading.BoundNano > int64(baseBound+50*time.Microsecond) {
		t.Fatalf("unexpected ±400us bound: got %s", time.Duration(reading.BoundNano))
	}
	effUnc := clk.EffectiveUncertainty()
	if effUnc < baseBound || effUnc > baseBound+50*time.Microsecond {
		t.Fatalf("expected hlc.Clock.EffectiveUncertainty ~400us, got %s", effUnc)
	}

	// Helper to update the shared-memory file in-place (preserving inode for MAP_SHARED).
	rwFile, err := os.OpenFile(shmPath, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("open shm rw: %v", err)
	}
	defer func() { _ = rwFile.Close() }()
	patchSegment := func(data []byte) {
		t.Helper()
		if _, err := rwFile.WriteAt(data, 0); err != nil {
			t.Fatalf("WriteAt shm: %v", err)
		}
	}

	// 3. Torn odd-seqlock: writer stalled at odd generation must hit bounded retry cap
	// and fall back cleanly to 250ms NTP bound (never deadlock or return bogus bounds).
	oddSeg := encodeClockBoundV2Segment(
		ClockBoundShmMagic0, ClockBoundShmMagic1, ClockBoundV2MinSegmentSize,
		ClockBoundV2Version, 3, // odd = writer mid-update
		asOfSec, asOfNsec, voidSec, voidNsec,
		int64(baseBound), 0, 1000,
		ClockBoundStatusSynchronized, true,
	)
	patchSegment(oddSeg)
	oddReading := src.NowWithBound()
	if oddReading.Synchronized || oddReading.BoundNano != int64(DefaultMaxOffset) {
		t.Fatalf("odd seqlock should fall back to 250ms NTP bound, got %+v", oddReading)
	}
	if got := clk.EffectiveUncertainty(); got != DefaultMaxOffset {
		t.Fatalf("odd seqlock should widen EffectiveUncertainty to 250ms, got %s", got)
	}

	// 4. Restore synchronized state, then test concurrent writer toggling generation
	// odd -> payload -> even while multiple readers hammer NowWithBound() / NowUnixNano().
	goodSeg := encodeClockBoundV2Segment(
		ClockBoundShmMagic0, ClockBoundShmMagic1, ClockBoundV2MinSegmentSize,
		ClockBoundV2Version, 4,
		asOfSec, asOfNsec, voidSec, voidNsec,
		int64(baseBound), 0, 1000,
		ClockBoundStatusSynchronized, true,
	)
	patchSegment(goodSeg)

	stopWriter := make(chan struct{})
	var writerWG sync.WaitGroup
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		var gen uint16 = 4
		for i := 0; ; i++ {
			select {
			case <-stopWriter:
				return
			default:
			}
			gen++ // odd (writing)
			var hdrBuf [2]byte
			binary.NativeEndian.PutUint16(hdrBuf[:], gen)
			_, _ = rwFile.WriteAt(hdrBuf[:], 14)

			// Write poison invalid bound (-1 or 10s) while generation is odd to
			// verify readers never observe torn mid-update payloads.
			poison := int64(-1)
			if i%2 == 1 {
				poison = int64(10 * time.Second)
			}
			var boundBuf [8]byte
			binary.NativeEndian.PutUint64(boundBuf[:], uint64(poison))
			_, _ = rwFile.WriteAt(boundBuf[:], 48)
			runtime.Gosched()

			// Restore valid bound (200us or 400us) before publishing even gen.
			b := int64(200 * time.Microsecond)
			if i%2 == 1 {
				b = int64(400 * time.Microsecond)
			}
			binary.NativeEndian.PutUint64(boundBuf[:], uint64(b))
			_, _ = rwFile.WriteAt(boundBuf[:], 48)

			gen++ // even (published)
			if gen == 0 {
				gen = 2
			}
			binary.NativeEndian.PutUint16(hdrBuf[:], gen)
			_, _ = rwFile.WriteAt(hdrBuf[:], 14)
		}
	}()

	var sawSync atomic.Int64
	var readersWG sync.WaitGroup
	for r := 0; r < 4; r++ {
		readersWG.Add(1)
		go func() {
			defer readersWG.Done()
			for i := 0; i < 2000; i++ {
				rd := src.NowWithBound()
				if rd.EarliestNano > rd.LatestNano {
					t.Errorf("torn read produced inverted bounds: %+v", rd)
					return
				}
				if rd.BoundNano <= 0 || rd.BoundNano > int64(DefaultMaxOffset) {
					t.Errorf("torn read produced out-of-range bound: %+v", rd)
					return
				}
				if rd.Synchronized {
					if rd.BoundNano < int64(200*time.Microsecond) || rd.BoundNano > int64(500*time.Microsecond) {
						t.Errorf("torn read observed poison bound while synchronized: %+v", rd)
						return
					}
					sawSync.Add(1)
				}
			}
		}()
	}
	readersWG.Wait()
	close(stopWriter)
	writerWG.Wait()
	if sawSync.Load() == 0 {
		t.Fatalf("expected concurrent readers to observe synchronized seqlock snapshots")
	}

	// 5. FREE_RUNNING / UNKNOWN / DISRUPTED / expired / 60s grace / malformed runtime payload fallback.
	degradeCases := []struct {
		name       string
		status     ClockBoundStatus
		wantStatus ClockBoundStatus
		asOfOffset int64
		voidOffset int64
		boundNsec  int64
		driftPPB   uint32
	}{
		{"free_running", ClockBoundStatusFreeRunning, ClockBoundStatusFreeRunning, 0, 300, int64(baseBound), 1000},
		{"unknown", ClockBoundStatusUnknown, ClockBoundStatusUnknown, 0, 300, int64(baseBound), 1000},
		{"disrupted", ClockBoundStatusDisrupted, ClockBoundStatusDisrupted, 0, 300, int64(baseBound), 1000},
		{"inverted_as_of_gt_void_after", ClockBoundStatusSynchronized, ClockBoundStatusUnknown, 0, -10, int64(baseBound), 1000},
		{"expired_void_after_valid_range", ClockBoundStatusSynchronized, ClockBoundStatusUnknown, -20, -5, int64(baseBound), 1000},
		{"grace_period_exceeded_60s", ClockBoundStatusSynchronized, ClockBoundStatusFreeRunning, -65, 300, int64(baseBound), 1000},
		{"negative_bound", ClockBoundStatusSynchronized, ClockBoundStatusUnknown, 0, 300, -500, 1000},
		{"excessive_bound", ClockBoundStatusSynchronized, ClockBoundStatusSynchronized, 0, 300, int64(500 * time.Millisecond), 1000},
		{"excessive_drift_ppb", ClockBoundStatusSynchronized, ClockBoundStatusUnknown, 0, 300, int64(baseBound), 1_500_000_000},
	}

	var gen uint16 = 100
	for _, tc := range degradeCases {
		if asOfSec+tc.asOfOffset < 0 {
			continue // host uptime < 65s
		}
		gen += 2
		s := encodeClockBoundV2Segment(
			ClockBoundShmMagic0, ClockBoundShmMagic1, ClockBoundV2MinSegmentSize,
			ClockBoundV2Version, gen,
			asOfSec+tc.asOfOffset, asOfNsec,
			asOfSec+tc.voidOffset, asOfNsec,
			tc.boundNsec, 1, tc.driftPPB,
			tc.status, true,
		)
		patchSegment(s)
		rd := src.NowWithBound()
		if rd.Synchronized {
			t.Fatalf("%s: expected degraded fallback, got synchronized %+v", tc.name, rd)
		}
		if rd.Status != tc.wantStatus {
			t.Fatalf("%s: expected status %s, got %s", tc.name, tc.wantStatus, rd.Status)
		}
		if rd.BoundNano != int64(DefaultMaxOffset) {
			t.Fatalf("%s: expected 250ms fallback bound, got %s", tc.name, time.Duration(rd.BoundNano))
		}
		if rd.EarliestNano > rd.LatestNano {
			t.Fatalf("%s: inverted fallback bounds: %+v", tc.name, rd)
		}
		if got := clk.EffectiveUncertainty(); got != DefaultMaxOffset {
			t.Fatalf("%s: expected EffectiveUncertainty=250ms, got %s", tc.name, got)
		}
	}
	if degradedCount.Load() == 0 {
		t.Fatalf("expected OnDegraded callback to fire on degradation")
	}

	// Restore synchronized state and verify immediate dynamic re-tightening.
	gen += 2
	patchSegment(encodeClockBoundV2Segment(
		ClockBoundShmMagic0, ClockBoundShmMagic1, ClockBoundV2MinSegmentSize,
		ClockBoundV2Version, gen,
		asOfSec, asOfNsec, voidSec, voidNsec,
		int64(baseBound), 1, 1000,
		ClockBoundStatusSynchronized, true,
	))
	if got := clk.EffectiveUncertainty(); got < baseBound || got > baseBound+50*time.Microsecond {
		t.Fatalf("expected EffectiveUncertainty to re-tighten to ~400us, got %s", got)
	}

	// 6. Race-free concurrent Close() under active readers.
	var closeReaders sync.WaitGroup
	stopClose := make(chan struct{})
	for i := 0; i < 4; i++ {
		closeReaders.Add(1)
		go func() {
			defer closeReaders.Done()
			for {
				select {
				case <-stopClose:
					return
				default:
					w, u, _ := src.NowUnixNano()
					if w <= 0 || u <= 0 {
						t.Errorf("invalid reading during concurrent Close: wall=%d unc=%d", w, u)
						return
					}
				}
			}
		}()
	}
	time.Sleep(2 * time.Millisecond)
	if err := src.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := src.Close(); err != nil {
		t.Fatalf("idempotent second Close: %v", err)
	}
	close(stopClose)
	closeReaders.Wait()

	// Post-close reads must safely return NTP fallback without crashing.
	w, u, ok := src.NowUnixNano()
	if ok || w <= 0 || u != int64(DefaultMaxOffset) {
		t.Fatalf("post-close read expected fallback (wall>0, 250ms, false), got (%d, %d, %v)", w, u, ok)
	}

	// 7. Already-expired 65s-old segment at open time must silently latch
	// degraded without firing OnDegraded on the first read, and only fire
	// OnDegraded after recovering to synchronized and degrading again.
	t.Run("already_expired_on_open_silent_degraded", func(t *testing.T) {
		if asOfSec < 65 {
			t.Skip("host uptime < 65s")
		}
		expPath := filepath.Join(dir, "already-expired.shm")
		expiredSeg := encodeClockBoundV2Segment(
			ClockBoundShmMagic0, ClockBoundShmMagic1, ClockBoundV2MinSegmentSize,
			ClockBoundV2Version, 2,
			asOfSec-65, asOfNsec,
			asOfSec+300, asOfNsec,
			int64(baseBound), 0, 1000,
			ClockBoundStatusSynchronized, true,
		)
		writeFileBytes(t, expPath, expiredSeg)

		var expDegraded atomic.Int32
		expSrc, err := OpenClockBoundSource(ClockBoundConfig{
			Path:              expPath,
			FallbackMaxOffset: DefaultMaxOffset,
			OnDegraded: func(ClockBoundStatus) {
				expDegraded.Add(1)
			},
		})
		if err != nil {
			t.Fatalf("OpenClockBoundSource(expired): %v", err)
		}
		defer func() { _ = expSrc.Close() }()

		rd := expSrc.NowWithBound()
		if rd.Synchronized || rd.Status != ClockBoundStatusFreeRunning || rd.BoundNano != int64(DefaultMaxOffset) {
			t.Fatalf("expected degraded FREE_RUNNING fallback for 65s-old segment, got %+v", rd)
		}
		if got := expDegraded.Load(); got != 0 {
			t.Fatalf("already-expired segment on open must NOT fire OnDegraded on first read, got %d", got)
		}

		// Recover to fresh synchronized state, then degrade -> OnDegraded fires once.
		expRW, err := os.OpenFile(expPath, os.O_RDWR, 0)
		if err != nil {
			t.Fatalf("open expired shm rw: %v", err)
		}
		defer func() { _ = expRW.Close() }()

		nowMono, err := monotonicCoarseNano()
		if err != nil {
			t.Fatalf("monotonicCoarseNano: %v", err)
		}
		curSec := nowMono / int64(time.Second)
		curNsec := nowMono % int64(time.Second)
		freshSeg := encodeClockBoundV2Segment(
			ClockBoundShmMagic0, ClockBoundShmMagic1, ClockBoundV2MinSegmentSize,
			ClockBoundV2Version, 4,
			curSec, curNsec, curSec+300, curNsec,
			int64(baseBound), 0, 1000,
			ClockBoundStatusSynchronized, true,
		)
		if _, err := expRW.WriteAt(freshSeg, 0); err != nil {
			t.Fatalf("WriteAt freshSeg: %v", err)
		}
		if rd := expSrc.NowWithBound(); !rd.Synchronized {
			t.Fatalf("expected recovery to synchronized, got %+v", rd)
		}

		freeRunSeg := encodeClockBoundV2Segment(
			ClockBoundShmMagic0, ClockBoundShmMagic1, ClockBoundV2MinSegmentSize,
			ClockBoundV2Version, 6,
			curSec, curNsec, curSec+300, curNsec,
			int64(baseBound), 0, 1000,
			ClockBoundStatusFreeRunning, true,
		)
		if _, err := expRW.WriteAt(freeRunSeg, 0); err != nil {
			t.Fatalf("WriteAt freeRunSeg: %v", err)
		}
		if rd := expSrc.NowWithBound(); rd.Synchronized || rd.Status != ClockBoundStatusFreeRunning {
			t.Fatalf("expected FREE_RUNNING after recovery, got %+v", rd)
		}
		if got := expDegraded.Load(); got != 1 {
			t.Fatalf("expected OnDegraded called once on subsequent degradation, got %d", got)
		}
	})
}

func TestLinuxAdjtimexSource_Smoke(t *testing.T) {
	if runtime.GOOS != "linux" {
		_, err := OpenLinuxAdjtimexSource(LinuxAdjtimexConfig{FallbackMaxOffset: DefaultMaxOffset})
		if !errors.Is(err, ErrClockSourceUnsupported) {
			t.Fatalf("expected ErrClockSourceUnsupported on %s, got %v", runtime.GOOS, err)
		}
		_, _, err = OpenClockSource(SelectClockSourceConfig{Mode: ClockSourcePTP})
		if !errors.Is(err, ErrClockSourceUnsupported) {
			t.Fatalf("expected ErrClockSourceUnsupported for explicit ptp on %s, got %v", runtime.GOOS, err)
		}
		return
	}

	// 1. Live kernel syscall.Adjtimex smoke check.
	live, err := OpenLinuxAdjtimexSource(LinuxAdjtimexConfig{
		FallbackMaxOffset: DefaultMaxOffset,
		RefreshInterval:   20 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("OpenLinuxAdjtimexSource(live): %v", err)
	}
	defer func() { _ = live.Close() }()
	w, u, _ := live.NowUnixNano()
	if w <= 0 || u <= 0 || u > int64(DefaultMaxOffset) {
		t.Fatalf("unexpected live adjtimex reading: wall=%d unc=%d", w, u)
	}

	// 2. Deterministic probe tests for PTP sub-ms lock, STA_UNSYNC, TIME_ERROR,
	// STA_CLOCKERR, excessive maxerror, and UseEstError.
	var (
		probeMu     sync.Mutex
		probeState  = 0
		probeStatus = int32(0)
		probeMaxErr = int64(350) // 350µs
		probeEstErr = int64(120) // 120µs
		probeErr    error
	)
	var degraded atomic.Int32
	degradedCh := make(chan struct{}, 4)
	src, err := openLinuxAdjtimexSourceWithProbe(
		LinuxAdjtimexConfig{
			FallbackMaxOffset: DefaultMaxOffset,
			RefreshInterval:   -1, // manual refresh in test
			OnDegraded: func() {
				degraded.Add(1)
				select {
				case degradedCh <- struct{}{}:
				default:
				}
			},
		},
		func() (int, int32, int64, int64, error) {
			probeMu.Lock()
			defer probeMu.Unlock()
			return probeState, probeStatus, probeMaxErr, probeEstErr, probeErr
		},
	)
	if err != nil {
		t.Fatalf("openLinuxAdjtimexSourceWithProbe: %v", err)
	}
	defer func() { _ = src.Close() }()

	clk, err := NewClock(Config{Source: src, MaxOffset: DefaultMaxOffset})
	if err != nil {
		t.Fatalf("NewClock: %v", err)
	}
	if _, u, ok := src.NowUnixNano(); !ok || u != int64(350*time.Microsecond) {
		t.Fatalf("expected synchronized 350us, got unc=%s ok=%v", time.Duration(u), ok)
	}
	if got := clk.EffectiveUncertainty(); got != 350*time.Microsecond {
		t.Fatalf("expected EffectiveUncertainty=350us, got %s", got)
	}

	// STA_UNSYNC (0x0040) must immediately fall back to 250ms NTP bound.
	probeMu.Lock()
	probeStatus = adjtimexStaUnsync
	probeMu.Unlock()
	src.Refresh()
	if _, u, ok := src.NowUnixNano(); ok || u != int64(DefaultMaxOffset) {
		t.Fatalf("expected STA_UNSYNC fallback to 250ms, got unc=%s ok=%v", time.Duration(u), ok)
	}
	if got := clk.EffectiveUncertainty(); got != DefaultMaxOffset {
		t.Fatalf("expected EffectiveUncertainty=250ms under STA_UNSYNC, got %s", got)
	}
	select {
	case <-degradedCh:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for async OnDegraded notification")
	}
	if degraded.Load() != 1 {
		t.Fatalf("expected OnDegraded called once, got %d", degraded.Load())
	}

	// Recover to synchronized 200µs.
	probeMu.Lock()
	probeStatus = 0
	probeMaxErr = 200
	probeMu.Unlock()
	src.Refresh()
	if _, u, ok := src.NowUnixNano(); !ok || u != int64(200*time.Microsecond) {
		t.Fatalf("expected recovered 200us, got unc=%s ok=%v", time.Duration(u), ok)
	}

	// TIME_ERROR (5) must fall back to 250ms.
	probeMu.Lock()
	probeState = adjtimexTimeError
	probeMu.Unlock()
	src.Refresh()
	if _, u, ok := src.NowUnixNano(); ok || u != int64(DefaultMaxOffset) {
		t.Fatalf("expected TIME_ERROR fallback to 250ms, got unc=%s ok=%v", time.Duration(u), ok)
	}

	// Excessive maxerror (500ms > 250ms fallback) must fall back to 250ms.
	probeMu.Lock()
	probeState = 0
	probeMaxErr = 500_000 // 500ms in usec
	probeMu.Unlock()
	src.Refresh()
	if _, u, ok := src.NowUnixNano(); ok || u != int64(DefaultMaxOffset) {
		t.Fatalf("expected excessive maxerror fallback to 250ms, got unc=%s ok=%v", time.Duration(u), ok)
	}

	// UseEstError mode selects esterror (120µs) when synchronized.
	estSrc, err := openLinuxAdjtimexSourceWithProbe(
		LinuxAdjtimexConfig{
			FallbackMaxOffset: DefaultMaxOffset,
			RefreshInterval:   -1,
			UseEstError:       true,
		},
		func() (int, int32, int64, int64, error) {
			return 0, 0, 800, 120, nil
		},
	)
	if err != nil {
		t.Fatalf("openLinuxAdjtimexSourceWithProbe(UseEstError): %v", err)
	}
	if _, u, ok := estSrc.NowUnixNano(); !ok || u != int64(120*time.Microsecond) {
		t.Fatalf("expected UseEstError 120us, got unc=%s ok=%v", time.Duration(u), ok)
	}

	// Post-Close Refresh() must NOT re-arm a positive cached bound.
	if err := estSrc.Close(); err != nil {
		t.Fatalf("estSrc.Close: %v", err)
	}
	estSrc.Refresh()
	if _, u, ok := estSrc.NowUnixNano(); ok || u != int64(DefaultMaxOffset) {
		t.Fatalf("expected post-Close Refresh() to stay degraded at 250ms, got unc=%s ok=%v", time.Duration(u), ok)
	}

	// Initially unsynchronized source must NOT spuriously fire OnDegraded during Open.
	var initDegraded atomic.Int32
	unsyncSrc, err := openLinuxAdjtimexSourceWithProbe(
		LinuxAdjtimexConfig{
			FallbackMaxOffset: DefaultMaxOffset,
			RefreshInterval:   -1,
			OnDegraded: func() {
				initDegraded.Add(1)
			},
		},
		func() (int, int32, int64, int64, error) {
			return 0, adjtimexStaUnsync, 350, 120, nil
		},
	)
	if err != nil {
		t.Fatalf("openLinuxAdjtimexSourceWithProbe(initial STA_UNSYNC): %v", err)
	}
	defer func() { _ = unsyncSrc.Close() }()
	if initDegraded.Load() != 0 {
		t.Fatalf("initial STA_UNSYNC probe must not spuriously fire OnDegraded, got %d", initDegraded.Load())
	}
	if _, u, ok := unsyncSrc.NowUnixNano(); ok || u != int64(DefaultMaxOffset) {
		t.Fatalf("expected initial STA_UNSYNC fallback to 250ms, got unc=%s ok=%v", time.Duration(u), ok)
	}
}

func TestLinuxAdjtimexSource_OnDegradedCloseNoDeadlock(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("LinuxAdjtimexSource requires Linux")
	}

	var (
		status    atomic.Int32
		closeDone = make(chan error, 1)
		degradedN atomic.Int32
		srcPtr    atomic.Pointer[LinuxAdjtimexSource]
	)
	src, err := openLinuxAdjtimexSourceWithProbe(
		LinuxAdjtimexConfig{
			FallbackMaxOffset: DefaultMaxOffset,
			RefreshInterval:   5 * time.Millisecond,
			OnDegraded: func() {
				degradedN.Add(1)
				if s := srcPtr.Load(); s != nil {
					closeDone <- s.Close()
				}
			},
		},
		func() (int, int32, int64, int64, error) {
			return 0, status.Load(), 300, 100, nil
		},
	)
	if err != nil {
		t.Fatalf("openLinuxAdjtimexSourceWithProbe: %v", err)
	}
	srcPtr.Store(src)
	defer func() { _ = src.Close() }()

	// Flip probe to STA_UNSYNC so pollLoop observes synchronized -> degraded
	// and fires OnDegraded which calls src.Close().
	status.Store(adjtimexStaUnsync)

	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Close() inside OnDegraded returned error: %v", err)
		}
	case <-time.After(1500 * time.Millisecond):
		t.Fatalf("DEADLOCK: OnDegraded calling Close() did not return within 1.5s")
	}

	if got := degradedN.Load(); got != 1 {
		t.Fatalf("expected OnDegraded called once, got %d", got)
	}
	if _, u, ok := src.NowUnixNano(); ok || u != int64(DefaultMaxOffset) {
		t.Fatalf("expected degraded fallback after Close, got unc=%s ok=%v", time.Duration(u), ok)
	}
}

func TestLinuxAdjtimexSource_RefreshSerialized(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("LinuxAdjtimexSource requires Linux")
	}

	var (
		calls      atomic.Int32
		inProbe    atomic.Int32
		overlap    atomic.Bool
		firstEnter = make(chan struct{})
		firstAllow = make(chan struct{})
	)
	src, err := openLinuxAdjtimexSourceWithProbe(
		LinuxAdjtimexConfig{
			FallbackMaxOffset: DefaultMaxOffset,
			RefreshInterval:   -1,
		},
		func() (int, int32, int64, int64, error) {
			n := calls.Add(1)
			if n == 1 {
				// Open-time probe: synchronized 300us.
				return 0, 0, 300, 100, nil
			}
			if inProbe.Add(1) > 1 {
				overlap.Store(true)
			}
			defer inProbe.Add(-1)
			if n == 2 {
				close(firstEnter)
				<-firstAllow
				return 0, 0, 250, 100, nil
			}
			// Subsequent probe returns STA_UNSYNC.
			return 0, adjtimexStaUnsync, 250, 100, nil
		},
	)
	if err != nil {
		t.Fatalf("openLinuxAdjtimexSourceWithProbe: %v", err)
	}
	defer func() { _ = src.Close() }()

	done1 := make(chan struct{})
	go func() {
		defer close(done1)
		src.Refresh()
	}()
	<-firstEnter

	done2 := make(chan struct{})
	go func() {
		defer close(done2)
		src.Refresh()
	}()

	// Give the second Refresh a moment to attempt entering probe concurrently.
	time.Sleep(25 * time.Millisecond)
	close(firstAllow)
	<-done1
	<-done2

	if overlap.Load() {
		t.Fatalf("concurrent Refresh() overlapped probe calls instead of serializing")
	}
	// The second Refresh (STA_UNSYNC) MUST have run after the first, leaving the source degraded.
	if _, u, ok := src.NowUnixNano(); ok || u != int64(DefaultMaxOffset) {
		t.Fatalf("stale synchronized Refresh overwrote newer STA_UNSYNC degradation: unc=%s ok=%v", time.Duration(u), ok)
	}
}

func TestLinuxAdjtimexSource_PostCloseNeverReturnsPositiveBound(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("LinuxAdjtimexSource requires Linux")
	}

	for iter := 0; iter < 16; iter++ {
		src, err := openLinuxAdjtimexSourceWithProbe(
			LinuxAdjtimexConfig{
				FallbackMaxOffset: DefaultMaxOffset,
				RefreshInterval:   2 * time.Millisecond,
			},
			func() (int, int32, int64, int64, error) {
				return 0, 0, 250, 100, nil
			},
		)
		if err != nil {
			t.Fatalf("iter %d: openLinuxAdjtimexSourceWithProbe: %v", iter, err)
		}

		stop := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					src.Refresh()
				}
			}
		}()

		time.Sleep(2 * time.Millisecond)
		if err := src.Close(); err != nil {
			close(stop)
			wg.Wait()
			t.Fatalf("iter %d: Close: %v", iter, err)
		}

		// Once Close() has returned, no concurrent Refresh() or post-Close
		// NowUnixNano() may ever observe ok=true or a bound != FallbackMaxOffset.
		for r := 0; r < 200; r++ {
			_, u, ok := src.NowUnixNano()
			if ok || u != int64(DefaultMaxOffset) {
				close(stop)
				wg.Wait()
				t.Fatalf("iter %d read %d: post-Close read observed synchronized/stale bound: unc=%s ok=%v", iter, r, time.Duration(u), ok)
			}
		}
		close(stop)
		wg.Wait()
	}
}

type dynamicDSTClockSource struct {
	world           *dst.World
	baseEpochNano   int64
	offsetNano      atomic.Int64
	uncertaintyNano atomic.Int64
	synchronized    atomic.Bool
}

func (s *dynamicDSTClockSource) NowUnixNano() (int64, int64, bool) {
	return s.baseEpochNano + s.world.Now().UnixNano() + s.offsetNano.Load(),
		s.uncertaintyNano.Load(),
		s.synchronized.Load()
}

func TestDST_DynamicUncertaintyWindowShrinkAndDegrade(t *testing.T) {
	opts := dsttest.Options{
		Seeds: 100,
	}
	baseEpoch := time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC).UnixNano()

	dsttest.Run(t, opts, func(h *dsttest.Harness) {
		markNTPPhase := h.Sometimes("phase_ntp_250ms_active")
		markPTPLocked := h.Sometimes("phase_ptp_subms_locked")
		markPTPDegraded := h.Sometimes("phase_ptp_degraded_to_250ms")
		markRestartObserved := h.Sometimes("uncertainty_restart_resolved")

		h.Host("ptp-dynamic-cluster", func(w *dst.World) {
			const (
				nodeCount    = 5
				ntpBound     = 250 * time.Millisecond
				ptpBound     = 500 * time.Microsecond
				txnsPerPhase = 30
			)
			rng := w.Rand()

			type simNode struct {
				id       string
				src      *dynamicDSTClockSource
				clk      *Clock
				versions []Timestamp
			}

			nodes := make([]*simNode, nodeCount)
			for i := 0; i < nodeCount; i++ {
				src := &dynamicDSTClockSource{
					world:         w,
					baseEpochNano: baseEpoch,
				}
				// Start under standard NTP (250ms uncertainty, ±80ms skew).
				src.offsetNano.Store(int64(rng.IntN(161)-80) * int64(time.Millisecond))
				src.uncertaintyNano.Store(int64(ntpBound))
				src.synchronized.Store(true)

				clk, err := NewClock(Config{
					Source:    src,
					MaxOffset: ntpBound,
				})
				if err != nil {
					h.Failf("NewClock node %d: %v", i, err)
					return
				}
				nodes[i] = &simNode{
					id:  fmt.Sprintf("node-%d", i),
					src: src,
					clk: clk,
				}
			}

			var lastCausalCommit Timestamp
			runPhase := func(phaseName string, wantUnc time.Duration) int {
				restarts := 0
				for step := 0; step < txnsPerPhase; step++ {
					w.Sleep(time.Duration(rng.IntN(5)+1) * time.Millisecond)

					// Writer commits on writerIdx, causally after any previous commit on same chain.
					writerIdx := rng.IntN(nodeCount)
					readerIdx := (writerIdx + 1 + rng.IntN(nodeCount-1)) % nodeCount
					writer := nodes[writerIdx]
					reader := nodes[readerIdx]

					// Verify EffectiveUncertainty matches active hardware state.
					if gotUnc := reader.clk.EffectiveUncertainty(); gotUnc != wantUnc {
						h.Failf("%s step %d: EffectiveUncertainty=%s want %s", phaseName, step, gotUnc, wantUnc)
						return restarts
					}

					// Transaction starts on reader with current dynamic uncertainty window.
					readTS := reader.clk.Now()
					uset := NewUncertaintySet(readTS, reader.clk.EffectiveUncertainty())

					// Concurrent cross-node write commits on writer.
					commitTS := writer.clk.Now()
					if !lastCausalCommit.IsZero() && writerIdx == 0 {
						// Occasional causal dependency forwarded from previous commit.
						var err error
						commitTS, err = writer.clk.Update(lastCausalCommit)
						if err != nil {
							h.Failf("%s step %d: causal Update failed: %v", phaseName, step, err)
							return restarts
						}
						if !lastCausalCommit.Less(commitTS) {
							h.Failf("%s step %d: causal inversion %v -> %v", phaseName, step, lastCausalCommit, commitTS)
							return restarts
						}
					}
					lastCausalCommit = commitTS
					writer.versions = append(writer.versions, commitTS)

					// Reader visits writer and checks uncertainty interval.
					writerNow := writer.clk.Now()
					uset.ObserveNode(writer.id, writerNow)
					if uset.IsUncertain(writer.id, commitTS) {
						restarts++
						markRestartObserved()
						target := uset.RestartTarget(writer.id)
						uset.AdvanceReadTS(target)
						// At-most-one-restart-per-peer invariant: after advancing to
						// RestartTarget, commitTS on writer MUST NOT remain uncertain!
						if uset.IsUncertain(writer.id, commitTS) {
							h.Failf("%s step %d: version %v remained uncertain after restart to %v", phaseName, step, commitTS, target)
							return restarts
						}
					}
					// Causal HLC handoff back to reader must stay strictly monotonic.
					ackTS, err := reader.clk.Update(commitTS)
					if err != nil {
						h.Failf("%s step %d: reader.Update(%v) failed: %v", phaseName, step, commitTS, err)
						return restarts
					}
					if !commitTS.Less(ackTS) {
						h.Failf("%s step %d: causal inversion commit=%v ack=%v", phaseName, step, commitTS, ackTS)
						return restarts
					}
				}
				return restarts
			}

			// Phase 1: Standard NTP (250ms).
			markNTPPhase()
			_ = runPhase("ntp-baseline", ntpBound)

			// Phase 2: Live PTP / ClockBound lock acquisition (250ms -> 0.5ms).
			for _, n := range nodes {
				// PTP disciplines clock skew to within ±150µs (< 500µs PTP bound).
				n.src.offsetNano.Store(int64(rng.IntN(301)-150) * int64(time.Microsecond))
				n.src.uncertaintyNano.Store(int64(ptpBound))
				n.src.synchronized.Store(true)
			}
			// Advance simulated time slightly so HLC wall catches up cleanly.
			w.Sleep(100 * time.Millisecond)
			markPTPLocked()
			_ = runPhase("ptp-locked", ptpBound)

			// Phase 3: GPS/PTP grandmaster loss -> FREE_RUNNING degrade (0.5ms -> 250ms).
			for _, n := range nodes {
				n.src.synchronized.Store(false) // triggers fallback to MaxOffset (250ms)
				n.src.offsetNano.Store(int64(rng.IntN(161)-80) * int64(time.Millisecond))
			}
			w.Sleep(100 * time.Millisecond)
			markPTPDegraded()
			_ = runPhase("ptp-degraded", ntpBound)
		})
	})
}

func TestSimulatedUncertaintyRestartRate_NTPvsPTP(t *testing.T) {
	// Compare simulated cross-node read-uncertainty restart rate under an
	// identical multi-node workload at 250ms NTP bound vs 0.5ms PTP bound.
	runWorkload := func(bound time.Duration, maxSkew time.Duration) (restarts, totalReads int) {
		const (
			nodeCount = 5
			reads     = 2000
		)
		baseEpoch := time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC).UnixNano()

		type node struct {
			id  string
			src *manualClockSource
			clk *Clock
		}
		nodes := make([]*node, nodeCount)
		// Deterministic evenly spaced clock skew across [-maxSkew, +maxSkew].
		for i := 0; i < nodeCount; i++ {
			skew := -maxSkew + time.Duration(i)*2*maxSkew/time.Duration(nodeCount-1)
			src := newManualClockSource(baseEpoch+int64(skew), int64(bound))
			clk, err := NewClock(Config{Source: src, MaxOffset: DefaultMaxOffset})
			if err != nil {
				t.Fatalf("NewClock: %v", err)
			}
			nodes[i] = &node{
				id:  fmt.Sprintf("node-%d", i),
				src: src,
				clk: clk,
			}
		}

		for step := 0; step < reads; step++ {
			reader := nodes[step%nodeCount]
			writer := nodes[(step+1+(step/nodeCount)%(nodeCount-1))%nodeCount]

			readTS := reader.clk.Now()
			uset := NewUncertaintySet(readTS, reader.clk.EffectiveUncertainty())

			// Simulate a concurrent write committing on writer while the
			// transaction is in flight across nodes (uniformly distributed
			// across 0.1ms..200ms), advancing all nodes' physical clocks
			// together so their pairwise skew stays bounded by ±maxSkew.
			flightDelay := time.Duration((step%2000)+1) * 100 * time.Microsecond
			for _, n := range nodes {
				n.src.Advance(flightDelay)
			}
			commitTS := writer.clk.Now()
			if uset.IsUncertain(writer.id, commitTS) {
				restarts++
			}
			totalReads++
		}
		return restarts, totalReads
	}

	ntpRestarts, ntpTotal := runWorkload(250*time.Millisecond, 50*time.Millisecond)
	ptpRestarts, ptpTotal := runWorkload(500*time.Microsecond, 100*time.Microsecond)

	ntpRate := 100.0 * float64(ntpRestarts) / float64(ntpTotal)
	ptpRate := 100.0 * float64(ptpRestarts) / float64(ptpTotal)
	t.Logf("Cross-node read-uncertainty restarts: NTP(250ms)=%d/%d (%.2f%%) vs PTP(0.5ms)=%d/%d (%.2f%%)",
		ntpRestarts, ntpTotal, ntpRate, ptpRestarts, ptpTotal, ptpRate)

	if ntpRestarts == 0 {
		t.Fatalf("expected non-zero uncertainty restarts under 250ms NTP bound")
	}
	if ptpRestarts >= ntpRestarts/10 {
		t.Fatalf("expected >10x reduction in uncertainty restarts with 0.5ms PTP bound: ntp=%d ptp=%d", ntpRestarts, ptpRestarts)
	}
}

func BenchmarkClockBoundReader_Now(b *testing.B) {
	if !clockBoundSupported {
		b.Skip("ClockBound shared-memory reader unsupported on this platform")
	}
	shmPath := filepath.Join(b.TempDir(), "shm0")
	monoNow, err := monotonicCoarseNano()
	if err != nil {
		b.Fatalf("monotonicCoarseNano: %v", err)
	}
	asOfSec := monoNow / int64(time.Second)
	asOfNsec := monoNow % int64(time.Second)
	seg := encodeClockBoundV2Segment(
		ClockBoundShmMagic0, ClockBoundShmMagic1, ClockBoundV2MinSegmentSize,
		ClockBoundV2Version, 2,
		asOfSec, asOfNsec,
		asOfSec+3600, asOfNsec,
		int64(400*time.Microsecond), 0, 1000,
		ClockBoundStatusSynchronized, true,
	)
	writeFileBytes(b, shmPath, seg)

	src, err := OpenClockBoundSource(ClockBoundConfig{
		Path:              shmPath,
		FallbackMaxOffset: DefaultMaxOffset,
	})
	if err != nil {
		b.Fatalf("OpenClockBoundSource: %v", err)
	}
	defer func() { _ = src.Close() }()

	b.ReportAllocs()
	b.ResetTimer()
	var sink int64
	for i := 0; i < b.N; i++ {
		w, u, _ := src.NowUnixNano()
		sink += w ^ u
	}
	if sink == 0 {
		b.Log(sink)
	}
}

func BenchmarkClockBoundReader_NowWithBound(b *testing.B) {
	if !clockBoundSupported {
		b.Skip("ClockBound shared-memory reader unsupported on this platform")
	}
	shmPath := filepath.Join(b.TempDir(), "shm0")
	monoNow, err := monotonicCoarseNano()
	if err != nil {
		b.Fatalf("monotonicCoarseNano: %v", err)
	}
	asOfSec := monoNow / int64(time.Second)
	asOfNsec := monoNow % int64(time.Second)
	seg := encodeClockBoundV2Segment(
		ClockBoundShmMagic0, ClockBoundShmMagic1, ClockBoundV2MinSegmentSize,
		ClockBoundV2Version, 2,
		asOfSec, asOfNsec,
		asOfSec+3600, asOfNsec,
		int64(400*time.Microsecond), 0, 1000,
		ClockBoundStatusSynchronized, true,
	)
	writeFileBytes(b, shmPath, seg)

	src, err := OpenClockBoundSource(ClockBoundConfig{
		Path:              shmPath,
		FallbackMaxOffset: DefaultMaxOffset,
	})
	if err != nil {
		b.Fatalf("OpenClockBoundSource: %v", err)
	}
	defer func() { _ = src.Close() }()

	b.ReportAllocs()
	b.ResetTimer()
	var sink int64
	for i := 0; i < b.N; i++ {
		r := src.NowWithBound()
		sink += r.EarliestNano ^ r.LatestNano
	}
	if sink == 0 {
		b.Log(sink)
	}
}

func BenchmarkLinuxAdjtimexSource_Now(b *testing.B) {
	if runtime.GOOS != "linux" {
		b.Skip("LinuxAdjtimexSource requires Linux")
	}
	src, err := openLinuxAdjtimexSourceWithProbe(
		LinuxAdjtimexConfig{
			FallbackMaxOffset: DefaultMaxOffset,
			RefreshInterval:   -1,
		},
		func() (int, int32, int64, int64, error) {
			return 0, 0, 350, 120, nil
		},
	)
	if err != nil {
		b.Fatalf("openLinuxAdjtimexSourceWithProbe: %v", err)
	}
	defer func() { _ = src.Close() }()

	b.ReportAllocs()
	b.ResetTimer()
	var sink int64
	for i := 0; i < b.N; i++ {
		w, u, _ := src.NowUnixNano()
		sink += w ^ u
	}
	if sink == 0 {
		b.Log(sink)
	}
}

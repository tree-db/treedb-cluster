//go:build linux && (amd64 || arm64 || riscv64 || ppc64le || ppc64 || loong64 || mips64 || mips64le)

package hlc

import (
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"
)

func TestClockBoundSource_CloseRetriesFailedDetach(t *testing.T) {
	dir := t.TempDir()
	shmPath := filepath.Join(dir, "shm0")

	monoNow, err := monotonicCoarseNano()
	if err != nil {
		t.Fatalf("monotonicCoarseNano: %v", err)
	}
	asOfSec := monoNow / int64(time.Second)
	asOfNsec := monoNow % int64(time.Second)

	seg := encodeClockBoundV2Segment(
		ClockBoundShmMagic0, ClockBoundShmMagic1, ClockBoundV2MinSegmentSize,
		ClockBoundV2Version, 2,
		asOfSec, asOfNsec, asOfSec+300, asOfNsec,
		int64(400*time.Microsecond), 0, 1000,
		ClockBoundStatusSynchronized, true,
	)
	writeFileBytes(t, shmPath, seg)

	src, err := OpenClockBoundSource(ClockBoundConfig{
		Path:              shmPath,
		FallbackMaxOffset: DefaultMaxOffset,
	})
	if err != nil {
		t.Fatalf("OpenClockBoundSource: %v", err)
	}

	errBoom := errors.New("synthetic detach ENOMEM")
	var attempts atomic.Int32
	src.detachFn = func(base unsafe.Pointer, length int) error {
		if attempts.Add(1) == 1 {
			return errBoom
		}
		// Succeed on retry by performing the real MAP_FIXED anonymous detach.
		src.detachFn = nil
		return src.detachMapping()
	}

	// First Close fails detach and MUST return the error (while still closing
	// the read path so subsequent reads fail safe to FallbackMaxOffset).
	if err := src.Close(); !errors.Is(err, errBoom) {
		t.Fatalf("first Close: got %v, want %v", err, errBoom)
	}
	if _, u, ok := src.NowUnixNano(); ok || u != int64(DefaultMaxOffset) {
		t.Fatalf("expected closed fallback after failed detach, got unc=%s ok=%v", time.Duration(u), ok)
	}

	// Second Close MUST retry detach rather than swallowing the prior failure.
	if err := src.Close(); err != nil {
		t.Fatalf("second Close retry: got %v, want nil", err)
	}
	if got := attempts.Load(); got != 2 {
		t.Fatalf("expected detach retried once (2 total attempts), got %d", got)
	}

	// Third Close is idempotent after successful detach and does not re-run detach.
	if err := src.Close(); err != nil {
		t.Fatalf("third Close: got %v, want nil", err)
	}
	if got := attempts.Load(); got != 2 {
		t.Fatalf("expected no extra detach after success, got %d", got)
	}
}

func TestClockBoundSource_OnDegradedCloseNoDeadlock(t *testing.T) {
	dir := t.TempDir()
	shmPath := filepath.Join(dir, "shm0")

	monoNow, err := monotonicCoarseNano()
	if err != nil {
		t.Fatalf("monotonicCoarseNano: %v", err)
	}
	asOfSec := monoNow / int64(time.Second)
	asOfNsec := monoNow % int64(time.Second)

	writeFileBytes(t, shmPath, encodeClockBoundV2Segment(
		ClockBoundShmMagic0, ClockBoundShmMagic1, ClockBoundV2MinSegmentSize,
		ClockBoundV2Version, 2,
		asOfSec, asOfNsec, asOfSec+300, asOfNsec,
		int64(400*time.Microsecond), 0, 1000,
		ClockBoundStatusSynchronized, true,
	))

	var src *ClockBoundSource
	var closedInCB atomic.Bool
	src, err = OpenClockBoundSource(ClockBoundConfig{
		Path:              shmPath,
		FallbackMaxOffset: DefaultMaxOffset,
		OnDegraded: func(ClockBoundStatus) {
			if err := src.Close(); err != nil {
				t.Errorf("Close inside OnDegraded: %v", err)
			}
			closedInCB.Store(true)
		},
	})
	if err != nil {
		t.Fatalf("OpenClockBoundSource: %v", err)
	}
	defer func() { _ = src.Close() }()

	rw, err := os.OpenFile(shmPath, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("open shm rw: %v", err)
	}
	defer func() { _ = rw.Close() }()

	degradedSeg := encodeClockBoundV2Segment(
		ClockBoundShmMagic0, ClockBoundShmMagic1, ClockBoundV2MinSegmentSize,
		ClockBoundV2Version, 4,
		asOfSec, asOfNsec, asOfSec+300, asOfNsec,
		int64(400*time.Microsecond), 0, 1000,
		ClockBoundStatusFreeRunning, true,
	)
	if _, err := rw.WriteAt(degradedSeg, 0); err != nil {
		t.Fatalf("WriteAt degradedSeg: %v", err)
	}

	done := make(chan ClockBoundReading, 1)
	go func() {
		done <- src.NowWithBound()
	}()
	select {
	case rd := <-done:
		if rd.Synchronized || rd.Status != ClockBoundStatusFreeRunning {
			t.Fatalf("expected degraded FREE_RUNNING reading, got %+v", rd)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("DEADLOCK: ClockBound OnDegraded calling Close() hung")
	}
	if !closedInCB.Load() {
		t.Fatalf("expected OnDegraded callback to invoke Close()")
	}
}

func TestOpenAutoClockSource_DegradedClockBoundProbesAdjtimex(t *testing.T) {
	dir := t.TempDir()
	monoNow, err := monotonicCoarseNano()
	if err != nil {
		t.Fatalf("monotonicCoarseNano: %v", err)
	}
	asOfSec := monoNow / int64(time.Second)
	asOfNsec := monoNow % int64(time.Second)

	// 1. Degraded ClockBound + synchronized adjtimex -> picks adjtimex and closes ClockBound.
	t.Run("degraded_clockbound_falls_back_to_synced_adjtimex", func(t *testing.T) {
		shmPath := filepath.Join(dir, "degraded-1.shm")
		writeFileBytes(t, shmPath, encodeClockBoundV2Segment(
			ClockBoundShmMagic0, ClockBoundShmMagic1, ClockBoundV2MinSegmentSize,
			ClockBoundV2Version, 2,
			asOfSec, asOfNsec, asOfSec+300, asOfNsec,
			int64(400*time.Microsecond), 0, 1000,
			ClockBoundStatusFreeRunning, true,
		))

		var cbDegraded atomic.Int32
		src, closer, err := openAutoClockSourceWithPTP(
			SelectClockSourceConfig{
				Mode:              ClockSourceAuto,
				FallbackMaxOffset: DefaultMaxOffset,
				ClockBound: ClockBoundConfig{
					Path: shmPath,
					OnDegraded: func(ClockBoundStatus) {
						cbDegraded.Add(1)
					},
				},
				LinuxAdjtimex: LinuxAdjtimexConfig{
					RefreshInterval: -1,
				},
			},
			DefaultMaxOffset,
			func(cfg LinuxAdjtimexConfig) (*LinuxAdjtimexSource, error) {
				return openLinuxAdjtimexSourceWithProbe(cfg, func() (int, int32, int64, int64, error) {
					return 0, 0, 250, 100, nil // synchronized 250us
				})
			},
		)
		if err != nil {
			t.Fatalf("openAutoClockSourceWithPTP: %v", err)
		}
		defer func() { _ = closer.Close() }()

		if _, ok := src.(*LinuxAdjtimexSource); !ok {
			t.Fatalf("expected *LinuxAdjtimexSource when ClockBound starts degraded and adjtimex is synced, got %T", src)
		}
		if _, u, ok := src.NowUnixNano(); !ok || u != int64(250*time.Microsecond) {
			t.Fatalf("expected synced 250us adjtimex reading, got unc=%s ok=%v", time.Duration(u), ok)
		}
		if got := cbDegraded.Load(); got != 0 {
			t.Fatalf("expected no spurious ClockBound OnDegraded during auto probe, got %d", got)
		}
	})

	// 2. Degraded ClockBound + unsynchronized adjtimex -> retains ClockBound so it can recover when ClockBound syncs.
	t.Run("degraded_clockbound_retained_when_adjtimex_unsynced", func(t *testing.T) {
		shmPath := filepath.Join(dir, "degraded-2.shm")
		writeFileBytes(t, shmPath, encodeClockBoundV2Segment(
			ClockBoundShmMagic0, ClockBoundShmMagic1, ClockBoundV2MinSegmentSize,
			ClockBoundV2Version, 2,
			asOfSec, asOfNsec, asOfSec+300, asOfNsec,
			int64(400*time.Microsecond), 0, 1000,
			ClockBoundStatusFreeRunning, true,
		))

		src, closer, err := openAutoClockSourceWithPTP(
			SelectClockSourceConfig{
				Mode:              ClockSourceAuto,
				FallbackMaxOffset: DefaultMaxOffset,
				ClockBound: ClockBoundConfig{
					Path: shmPath,
				},
				LinuxAdjtimex: LinuxAdjtimexConfig{
					RefreshInterval: -1,
				},
			},
			DefaultMaxOffset,
			func(cfg LinuxAdjtimexConfig) (*LinuxAdjtimexSource, error) {
				return openLinuxAdjtimexSourceWithProbe(cfg, func() (int, int32, int64, int64, error) {
					return 0, adjtimexStaUnsync, 250, 100, nil // unsynchronized
				})
			},
		)
		if err != nil {
			t.Fatalf("openAutoClockSourceWithPTP: %v", err)
		}
		defer func() { _ = closer.Close() }()

		cbSrc, ok := src.(*ClockBoundSource)
		if !ok {
			t.Fatalf("expected *ClockBoundSource retained when adjtimex is unsynced, got %T", src)
		}
		if _, u, synced := cbSrc.NowUnixNano(); synced || u != int64(DefaultMaxOffset) {
			t.Fatalf("expected initially degraded fallback, got unc=%s synced=%v", time.Duration(u), synced)
		}

		// When ClockBound transitions to synchronized, the retained source recovers!
		rw, err := os.OpenFile(shmPath, os.O_RDWR, 0)
		if err != nil {
			t.Fatalf("open shm rw: %v", err)
		}
		defer func() { _ = rw.Close() }()
		if _, err := rw.WriteAt(encodeClockBoundV2Segment(
			ClockBoundShmMagic0, ClockBoundShmMagic1, ClockBoundV2MinSegmentSize,
			ClockBoundV2Version, 4,
			asOfSec, asOfNsec, asOfSec+300, asOfNsec,
			int64(350*time.Microsecond), 0, 1000,
			ClockBoundStatusSynchronized, true,
		), 0); err != nil {
			t.Fatalf("WriteAt synced: %v", err)
		}
		if _, u, synced := cbSrc.NowUnixNano(); !synced || u < int64(350*time.Microsecond) || u > int64(450*time.Microsecond) {
			t.Fatalf("expected retained ClockBoundSource to recover to ~350us, got unc=%s synced=%v", time.Duration(u), synced)
		}
	})

	// 3. Synchronized ClockBound -> returns ClockBound immediately without probing adjtimex.
	t.Run("synced_clockbound_skips_adjtimex_probe", func(t *testing.T) {
		shmPath := filepath.Join(dir, "synced.shm")
		writeFileBytes(t, shmPath, encodeClockBoundV2Segment(
			ClockBoundShmMagic0, ClockBoundShmMagic1, ClockBoundV2MinSegmentSize,
			ClockBoundV2Version, 2,
			asOfSec, asOfNsec, asOfSec+300, asOfNsec,
			int64(400*time.Microsecond), 0, 1000,
			ClockBoundStatusSynchronized, true,
		))

		var ptpProbed atomic.Bool
		src, closer, err := openAutoClockSourceWithPTP(
			SelectClockSourceConfig{
				Mode:              ClockSourceAuto,
				FallbackMaxOffset: DefaultMaxOffset,
				ClockBound: ClockBoundConfig{
					Path: shmPath,
				},
			},
			DefaultMaxOffset,
			func(cfg LinuxAdjtimexConfig) (*LinuxAdjtimexSource, error) {
				ptpProbed.Store(true)
				return nil, errors.New("should not probe adjtimex when ClockBound is synced")
			},
		)
		if err != nil {
			t.Fatalf("openAutoClockSourceWithPTP: %v", err)
		}
		defer func() { _ = closer.Close() }()

		if _, ok := src.(*ClockBoundSource); !ok {
			t.Fatalf("expected *ClockBoundSource, got %T", src)
		}
		if ptpProbed.Load() {
			t.Fatalf("should not probe adjtimex when ClockBound is already synchronized")
		}
	})
}

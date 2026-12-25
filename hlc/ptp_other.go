//go:build !linux

package hlc

import (
	"fmt"
	"io"
	"runtime"
	"time"
)

const clockBoundSupported = false

// ClockBoundSource is a cross-platform stub on non-Linux operating systems.
// Opening it explicitly fails closed with ErrClockSourceUnsupported.
type ClockBoundSource struct {
	fallbackMaxOffsetNano int64
}

// OpenClockBoundSource always fails closed with ErrClockSourceUnsupported on
// non-Linux platforms.
func OpenClockBoundSource(_ ClockBoundConfig) (*ClockBoundSource, error) {
	return nil, fmt.Errorf("%w: AWS ClockBound shared memory requires Linux (current GOOS=%s)", ErrClockSourceUnsupported, runtime.GOOS)
}

// NowUnixNano returns the standard OS wall clock with FallbackMaxOffset and
// ok=false on non-Linux stubs.
func (s *ClockBoundSource) NowUnixNano() (int64, int64, bool) {
	fb := s.fallbackMaxOffsetNano
	if fb <= 0 {
		fb = int64(DefaultMaxOffset)
	}
	return time.Now().UnixNano(), fb, false
}

// NowWithBound returns a degraded fallback reading on non-Linux stubs.
func (s *ClockBoundSource) NowWithBound() ClockBoundReading {
	wall := time.Now().UnixNano()
	fb := s.fallbackMaxOffsetNano
	if fb <= 0 {
		fb = int64(DefaultMaxOffset)
	}
	return ClockBoundReading{
		EarliestNano: saturatingSub(wall, fb),
		LatestNano:   saturatingAdd(wall, fb),
		BoundNano:    fb,
		Status:       ClockBoundStatusUnknown,
		Synchronized: false,
	}
}

// Close is a no-op on non-Linux stubs.
func (s *ClockBoundSource) Close() error { return nil }

// LinuxAdjtimexSource is a cross-platform stub on non-Linux operating systems.
// Opening it explicitly fails closed with ErrClockSourceUnsupported.
type LinuxAdjtimexSource struct {
	fallbackMaxOffsetNano int64
}

// OpenLinuxAdjtimexSource always fails closed with ErrClockSourceUnsupported on
// non-Linux platforms.
func OpenLinuxAdjtimexSource(_ LinuxAdjtimexConfig) (*LinuxAdjtimexSource, error) {
	return nil, fmt.Errorf("%w: Linux adjtimex/PTP requires Linux (current GOOS=%s)", ErrClockSourceUnsupported, runtime.GOOS)
}

func openLinuxAdjtimexSourceWithProbe(_ LinuxAdjtimexConfig, _ func() (int, int32, int64, int64, error)) (*LinuxAdjtimexSource, error) {
	return nil, fmt.Errorf("%w: Linux adjtimex/PTP requires Linux (current GOOS=%s)", ErrClockSourceUnsupported, runtime.GOOS)
}

// Refresh is a no-op on non-Linux stubs.
func (s *LinuxAdjtimexSource) Refresh() {}

// NowUnixNano returns the standard OS wall clock with FallbackMaxOffset and
// ok=false on non-Linux stubs.
func (s *LinuxAdjtimexSource) NowUnixNano() (int64, int64, bool) {
	fb := s.fallbackMaxOffsetNano
	if fb <= 0 {
		fb = int64(DefaultMaxOffset)
	}
	return time.Now().UnixNano(), fb, false
}

// Close is a no-op on non-Linux stubs.
func (s *LinuxAdjtimexSource) Close() error { return nil }

func monotonicCoarseNano() (int64, error) {
	return 0, ErrClockSourceUnsupported
}

// openAutoClockSource cleanly selects standard NTP (SystemClockSource) on
// non-Linux platforms.
func openAutoClockSource(_ SelectClockSourceConfig, fallback time.Duration) (ClockSource, io.Closer, error) {
	return NewSystemClockSource(fallback), noopCloser{}, nil
}

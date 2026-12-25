//go:build linux && !(amd64 || arm64 || riscv64 || ppc64le || ppc64 || loong64 || mips64 || mips64le)

package hlc

import (
	"fmt"
	"runtime"
	"time"
)

const clockBoundSupported = false

// ClockBoundSource is a stub for Linux architectures where the pure-Go AWS
// ClockBound v2 shared-memory reader is unsupported (32-bit Linux ABIs with
// 32-bit timespec fields and s390x whose SYS_MMAP ABI uses a pointer-to-args
// struct rather than 6 scalar register arguments).
type ClockBoundSource struct {
	fallbackMaxOffsetNano int64
}

// OpenClockBoundSource fails closed with ErrClockSourceUnsupported on
// unsupported Linux architectures.
func OpenClockBoundSource(_ ClockBoundConfig) (*ClockBoundSource, error) {
	return nil, fmt.Errorf("%w: AWS ClockBound shared memory is unsupported on linux/%s", ErrClockSourceUnsupported, runtime.GOARCH)
}

// NowUnixNano returns the standard OS wall clock with FallbackMaxOffset and
// ok=false on unsupported Linux stubs.
func (s *ClockBoundSource) NowUnixNano() (int64, int64, bool) {
	fb := s.fallbackMaxOffsetNano
	if fb <= 0 {
		fb = int64(DefaultMaxOffset)
	}
	return time.Now().UnixNano(), fb, false
}

// NowWithBound returns a degraded fallback reading on unsupported Linux stubs.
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

// Close is a no-op on unsupported Linux stubs.
func (s *ClockBoundSource) Close() error { return nil }

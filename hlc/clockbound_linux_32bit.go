//go:build linux && !(amd64 || arm64 || riscv64 || ppc64le || ppc64 || s390x || loong64 || mips64 || mips64le)

package hlc

import (
	"fmt"
	"runtime"
	"time"
)

// ClockBoundSource is a 32-bit Linux stub. The AWS ClockBound v2 shared-memory
// C ABI uses 64-bit timespec fields and requires a 64-bit Linux host.
type ClockBoundSource struct {
	fallbackMaxOffsetNano int64
}

// OpenClockBoundSource fails closed with ErrClockSourceUnsupported on 32-bit
// Linux architectures.
func OpenClockBoundSource(_ ClockBoundConfig) (*ClockBoundSource, error) {
	return nil, fmt.Errorf("%w: AWS ClockBound shared memory requires 64-bit Linux (current GOARCH=%s)", ErrClockSourceUnsupported, runtime.GOARCH)
}

// NowUnixNano returns the standard OS wall clock with FallbackMaxOffset and
// ok=false on 32-bit Linux stubs.
func (s *ClockBoundSource) NowUnixNano() (int64, int64, bool) {
	fb := s.fallbackMaxOffsetNano
	if fb <= 0 {
		fb = int64(DefaultMaxOffset)
	}
	return time.Now().UnixNano(), fb, false
}

// NowWithBound returns a degraded fallback reading on 32-bit Linux stubs.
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

// Close is a no-op on 32-bit Linux stubs.
func (s *ClockBoundSource) Close() error { return nil }

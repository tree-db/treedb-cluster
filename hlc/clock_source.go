// Package hlc implements standard-NTP Hybrid Logical Clocks (HLC) with
// lock-free atomic timestamp generation, bounded read-uncertainty windows,
// peer clock-offset self-fencing, and a pluggable ClockSource hook for
// optional hardware PTP / AWS ClockBound integration.
package hlc

import (
	"time"

	"github.com/prince776/go-dst-kit/dst"
)

// DefaultMaxOffset is the default maximum permissible wall-clock skew between
// nodes running ordinary NTP (ntpd/chrony) with zero specialized hardware.
const DefaultMaxOffset = 250 * time.Millisecond

// ClockSource supplies the current physical wall-clock reading (Unix
// nanoseconds) together with the source's current symmetric uncertainty bound
// in nanoseconds. Implementations MUST be safe for concurrent use and should
// avoid heap allocations on NowUnixNano.
type ClockSource interface {
	// NowUnixNano returns (wallUnixNano, uncertaintyNano, synchronized).
	// When synchronized is false, callers fall back to their configured
	// MaxOffset uncertainty bound.
	NowUnixNano() (wallNano int64, uncertaintyNano int64, ok bool)
}

// SystemClockSource reads physical time from the standard OS wall clock
// (time.Now) and reports a fixed NTP uncertainty bound (defaulting to
// DefaultMaxOffset). It requires no special kernel or cloud hardware.
type SystemClockSource struct {
	uncertaintyNano int64
}

// NewSystemClockSource constructs a standard-NTP ClockSource reporting
// uncertainty as its clock-error bound (defaults to DefaultMaxOffset if <= 0).
func NewSystemClockSource(uncertainty time.Duration) *SystemClockSource {
	if uncertainty <= 0 {
		uncertainty = DefaultMaxOffset
	}
	return &SystemClockSource{uncertaintyNano: int64(uncertainty)}
}

// NowUnixNano returns time.Now().UnixNano() and the configured NTP bound.
func (s *SystemClockSource) NowUnixNano() (int64, int64, bool) {
	return time.Now().UnixNano(), s.uncertaintyNano, true
}

// DSTClockSource reads physical time from a go-dst-kit dst.World (defaulting
// to dst.Or(world), which resolves to the real OS wall clock in production and
// the active simulated clock inside dsttest).
type DSTClockSource struct {
	world           *dst.World
	uncertaintyNano int64
}

// NewDSTClockSource constructs a dst.World-aware ClockSource.
func NewDSTClockSource(world *dst.World, uncertainty time.Duration) *DSTClockSource {
	if uncertainty <= 0 {
		uncertainty = DefaultMaxOffset
	}
	return &DSTClockSource{
		world:           dst.Or(world),
		uncertaintyNano: int64(uncertainty),
	}
}

// NowUnixNano returns the World's current Unix nanoseconds and uncertainty.
func (d *DSTClockSource) NowUnixNano() (int64, int64, bool) {
	return d.world.Now().UnixNano(), d.uncertaintyNano, true
}

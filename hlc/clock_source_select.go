package hlc

import (
	"errors"
	"fmt"
	"io"
	"math"
	"strings"
	"time"
)

const (
	// DefaultClockBoundShmPath is the default Linux shared-memory path written
	// by the AWS ClockBound daemon for the v2 ClockErrorBound layout.
	DefaultClockBoundShmPath = "/var/run/clockbound/shm0"

	// DefaultClockBoundShmPathV1 is the newer ClockBound shared-memory path.
	DefaultClockBoundShmPathV1 = "/var/run/clockbound/shm1"

	// AWS ClockBound shared-memory header magic words ("AMZN", "CB\x02\x00").
	ClockBoundShmMagic0 = uint32(0x414D5A4E)
	ClockBoundShmMagic1 = uint32(0x43420200)

	// ClockBoundShmHeaderSize is the byte size of the C/Rust repr(C, align(8))
	// ShmHeader (magic [2]uint32, segsize uint32, version uint16, generation uint16).
	ClockBoundShmHeaderSize = 16

	// ClockBoundV2PayloadSize is the byte size of the C/Rust repr(C)
	// ClockErrorBoundV2 payload following ShmHeader on 64-bit Linux.
	ClockBoundV2PayloadSize = 64

	// ClockBoundV2MinSegmentSize is the minimum valid shared-memory segment
	// length for ShmHeader + ClockErrorBoundV2 (80 bytes).
	ClockBoundV2MinSegmentSize = ClockBoundShmHeaderSize + ClockBoundV2PayloadSize

	// ClockBoundMaxSegmentSize caps the maximum accepted segsize in ShmHeader
	// (1 MiB) so malformed headers cannot trigger huge or overflowing mmaps.
	ClockBoundMaxSegmentSize = uint32(1 << 20)

	// ClockBoundV2Version is the standard v2 version word (min=0, max=2).
	ClockBoundV2Version = uint16(0x0002)

	clockBoundFreeRunningGrace  = 60 * time.Second
	clockBoundMaxDriftPPBLimit  = uint32(1_000_000_000)
	clockBoundCoarseJitterSlack = int64(10 * time.Millisecond)
	defaultClockBoundMaxRetries = 8
	defaultAdjtimexRefresh      = 100 * time.Millisecond

	// Linux adjtimex status bits & return states (kept platform-independent for tests).
	adjtimexStaUnsync   = int32(0x0040) // STA_UNSYNC
	adjtimexStaClockErr = int32(0x1000) // STA_CLOCKERR
	adjtimexTimeError   = 5             // TIME_ERROR / TIME_BAD
)

var (
	// ErrClockSourceUnsupported indicates that an explicitly requested hardware
	// clock source (clockbound or ptp) is not supported on the current OS.
	ErrClockSourceUnsupported = errors.New("hlc: hardware clock source unsupported on this platform")

	// ErrClockBoundMalformed indicates the ClockBound shared-memory file is
	// truncated, has a mismatched magic header, or declares an invalid segsize.
	ErrClockBoundMalformed = errors.New("hlc: clockbound shared memory segment malformed")

	// ErrClockBoundUninitialized indicates the ClockBound shared-memory segment
	// has generation == 0 (daemon has not published a snapshot yet).
	ErrClockBoundUninitialized = errors.New("hlc: clockbound shared memory segment uninitialized")

	// ErrClockBoundVersionUnsupported indicates the ClockBound shared-memory
	// header advertises a layout version incompatible with the v2 reader.
	ErrClockBoundVersionUnsupported = errors.New("hlc: clockbound shared memory version unsupported")
)

// ClockSourceMode selects the physical clock and uncertainty bound provider
// (--clock-source=auto|ntp|clockbound|ptp). Standard NTP ("ntp") is always the
// default so deployments behave deterministically without specialized hardware.
type ClockSourceMode string

const (
	// ClockSourceNTP selects standard OS NTP wall clock with FallbackMaxOffset
	// uncertainty (default).
	ClockSourceNTP ClockSourceMode = "ntp"

	// ClockSourceAuto prefers AWS ClockBound when present, then synchronized
	// Linux adjtimex/PTP when available, and otherwise falls back cleanly to
	// standard NTP (SystemClockSource).
	ClockSourceAuto ClockSourceMode = "auto"

	// ClockSourceClockBound explicitly requires the AWS ClockBound v2
	// shared-memory reader (fails closed if absent or on non-Linux hosts).
	ClockSourceClockBound ClockSourceMode = "clockbound"

	// ClockSourcePTP explicitly requires the Linux adjtimex/PTP uncertainty
	// reader (fails closed on non-Linux hosts).
	ClockSourcePTP ClockSourceMode = "ptp"
)

// ParseClockSourceMode parses a --clock-source flag value. Empty input defaults
// to ClockSourceNTP.
func ParseClockSourceMode(raw string) (ClockSourceMode, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "ntp":
		return ClockSourceNTP, nil
	case "auto":
		return ClockSourceAuto, nil
	case "clockbound":
		return ClockSourceClockBound, nil
	case "ptp":
		return ClockSourcePTP, nil
	default:
		return "", fmt.Errorf("%w: unknown clock source mode %q (expected auto|ntp|clockbound|ptp)", ErrInvalidConfig, raw)
	}
}

// ClockBoundStatus mirrors AWS ClockBound's on-segment ClockStatus repr(i32).
type ClockBoundStatus int32

const (
	ClockBoundStatusUnknown      ClockBoundStatus = 0
	ClockBoundStatusSynchronized ClockBoundStatus = 1
	ClockBoundStatusFreeRunning  ClockBoundStatus = 2
	ClockBoundStatusDisrupted    ClockBoundStatus = 3
)

// String returns the canonical status name.
func (s ClockBoundStatus) String() string {
	switch s {
	case ClockBoundStatusUnknown:
		return "UNKNOWN"
	case ClockBoundStatusSynchronized:
		return "SYNCHRONIZED"
	case ClockBoundStatusFreeRunning:
		return "FREE_RUNNING"
	case ClockBoundStatusDisrupted:
		return "DISRUPTED"
	default:
		return fmt.Sprintf("UNKNOWN(%d)", int32(s))
	}
}

// ClockBoundReading represents an error-bounded physical time window
// [EarliestNano, LatestNano] around true UTC time together with the symmetric
// error bound and live ClockBound synchronization status.
type ClockBoundReading struct {
	EarliestNano int64
	LatestNano   int64
	BoundNano    int64
	Status       ClockBoundStatus
	Synchronized bool
}

// ClockBoundConfig configures the pure-Go AWS ClockBound v2 shared-memory
// seqlock reader.
type ClockBoundConfig struct {
	// Path is the ClockBound shared-memory segment path. Defaults to
	// DefaultClockBoundShmPath ("/var/run/clockbound/shm0").
	Path string

	// FallbackMaxOffset is the uncertainty bound used whenever ClockBound
	// degrades (FREE_RUNNING, UNKNOWN, DISRUPTED, expired void_after, torn
	// seqlock past retry cap, or bound > FallbackMaxOffset). Defaults to
	// DefaultMaxOffset (250ms).
	FallbackMaxOffset time.Duration

	// MaxSeqlockRetries bounds retries when the ClockBound writer is mid-update
	// (odd generation counter). Defaults to 8.
	MaxSeqlockRetries int

	// OnDegraded is an optional callback invoked on synchronized -> degraded
	// transitions.
	OnDegraded func(status ClockBoundStatus)
}

// LinuxAdjtimexConfig configures the pure-Go Linux adjtimex/PTP uncertainty
// reader (for linuxptp phc2sys / chrony hardware timestamping).
type LinuxAdjtimexConfig struct {
	// FallbackMaxOffset is the uncertainty bound used when STA_UNSYNC or
	// STA_CLOCKERR is set, TIME_ERROR is reported, adjtimex fails, or maxerror
	// exceeds FallbackMaxOffset. Defaults to DefaultMaxOffset (250ms).
	FallbackMaxOffset time.Duration

	// RefreshInterval controls the background adjtimex polling cadence used to
	// refresh the lock-free atomic uncertainty cache. Defaults to 100ms.
	// Set < 0 to disable background polling (manual Refresh only).
	RefreshInterval time.Duration

	// UseEstError prefers timex.Esterror over timex.Maxerror when positive.
	// Default (false) uses the more conservative timex.Maxerror upper bound.
	UseEstError bool

	// OnDegraded is an optional callback invoked on synchronized -> degraded
	// transitions. It is dispatched asynchronously so callers may safely call
	// Close() from inside OnDegraded without deadlocking.
	OnDegraded func()
}

// SelectClockSourceConfig configures OpenClockSource.
type SelectClockSourceConfig struct {
	// Mode selects the clock source mode. Empty defaults to ClockSourceNTP.
	Mode ClockSourceMode

	// FallbackMaxOffset is the standard-NTP bound and degradation ceiling.
	// Defaults to DefaultMaxOffset (250ms).
	FallbackMaxOffset time.Duration

	// ClockBound configures AWS ClockBound when Mode is clockbound or auto.
	ClockBound ClockBoundConfig

	// LinuxAdjtimex configures Linux adjtimex when Mode is ptp or auto.
	LinuxAdjtimex LinuxAdjtimexConfig
}

type noopCloser struct{}

func (noopCloser) Close() error { return nil }

// OpenClockSource opens a ClockSource according to cfg.Mode and returns the
// source alongside an io.Closer that releases any underlying mmap or background
// poller resources. Standard NTP (ClockSourceNTP) is the default when cfg.Mode
// is empty.
func OpenClockSource(cfg SelectClockSourceConfig) (ClockSource, io.Closer, error) {
	fallback := cfg.FallbackMaxOffset
	if fallback <= 0 {
		fallback = DefaultMaxOffset
	}
	mode := cfg.Mode
	if mode == "" {
		mode = ClockSourceNTP
	} else {
		var err error
		mode, err = ParseClockSourceMode(string(mode))
		if err != nil {
			return nil, nil, err
		}
	}

	switch mode {
	case ClockSourceNTP:
		return NewSystemClockSource(fallback), noopCloser{}, nil
	case ClockSourceClockBound:
		cbCfg := cfg.ClockBound
		if cbCfg.FallbackMaxOffset <= 0 {
			cbCfg.FallbackMaxOffset = fallback
		}
		src, err := OpenClockBoundSource(cbCfg)
		if err != nil {
			return nil, nil, err
		}
		return src, src, nil
	case ClockSourcePTP:
		ptpCfg := cfg.LinuxAdjtimex
		if ptpCfg.FallbackMaxOffset <= 0 {
			ptpCfg.FallbackMaxOffset = fallback
		}
		src, err := OpenLinuxAdjtimexSource(ptpCfg)
		if err != nil {
			return nil, nil, err
		}
		return src, src, nil
	case ClockSourceAuto:
		return openAutoClockSource(cfg, fallback)
	default:
		return nil, nil, fmt.Errorf("%w: unsupported clock source mode %q", ErrInvalidConfig, mode)
	}
}

func isValidClockBoundV2Version(version uint16) bool {
	minVer := version >> 8
	maxVer := version & 0x00FF
	if minVer == 0 {
		// Legacy scalar version encoding (e.g. 0x0002): require exact v2 so
		// scalar v3+ (0x0003) fails closed rather than decoding as v2.
		return maxVer == 2
	}
	if maxVer == 0 || minVer > maxVer {
		return false
	}
	return minVer <= 2 && maxVer >= 2
}

func saturatingSub(a, b int64) int64 {
	if b > 0 && a < math.MinInt64+b {
		return math.MinInt64
	}
	if b < 0 && a > math.MaxInt64+b {
		return math.MaxInt64
	}
	return a - b
}

func saturatingAdd(a, b int64) int64 {
	if b > 0 && a > math.MaxInt64-b {
		return math.MaxInt64
	}
	if b < 0 && a < math.MinInt64-b {
		return math.MinInt64
	}
	return a + b
}

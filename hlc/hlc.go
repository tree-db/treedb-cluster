package hlc

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// EncodedBytesLen is the fixed big-endian wire length of a Timestamp
	// (8-byte WallTime int64 + 4-byte Logical uint32).
	EncodedBytesLen = 12

	// mvccLogicalBits reserves the low 8 bits of the 64-bit MVCC timestamp
	// projection for the HLC logical counter (0..255), leaving 56 bits for
	// 100-nanosecond wall-time ticks since Unix epoch (covering 1970..2198 CE).
	mvccLogicalBits    = 8
	mvccLogicalMask    = (1 << mvccLogicalBits) - 1
	mvccTickNanos      = 100
	mvccMaxTicks       = (uint64(1) << (64 - mvccLogicalBits)) - 1
	fastLogicalBits    = 6
	fastLogicalMask    = (1 << fastLogicalBits) - 1
	maxFastWallDelta   = (int64(1) << (64 - fastLogicalBits)) - 2 // ~2.88e17 ns (~9.13 years from bootEpoch)
	packedSlowMarker   = uint64(math.MaxUint64)
	fastBootBackOffset = int64(365 * 24 * time.Hour) // allow timestamps up to 1 year before bootEpoch on fast path
)

var (
	// ErrClockSkewExceeded indicates a remote HLC timestamp exceeded the local
	// physical wall clock by more than MaxOffset.
	ErrClockSkewExceeded = errors.New("hlc: remote timestamp exceeds max clock offset")

	// ErrInvalidConfig indicates an invalid Clock configuration.
	ErrInvalidConfig = errors.New("hlc: invalid configuration")

	// ErrInvalidTimestamp indicates a malformed encoded timestamp or timestamp
	// out of supported range.
	ErrInvalidTimestamp = errors.New("hlc: invalid timestamp")

	// ErrSelfFenced indicates the local node's clock drifted beyond the safety
	// threshold relative to a majority of healthy peers and has self-fenced.
	ErrSelfFenced = errors.New("hlc: local clock self-fenced due to peer offset drift")
)

// Timestamp represents an immutable Hybrid Logical Clock timestamp combining
// physical Unix nanoseconds (WallTime) with a causal logical tie-breaker.
type Timestamp struct {
	WallTime int64  `json:"wall_time"`
	Logical  uint32 `json:"logical,omitempty"`
}

// IsZero reports whether ts is the zero Timestamp.
func (ts Timestamp) IsZero() bool {
	return ts.WallTime == 0 && ts.Logical == 0
}

// Compare returns -1 if ts < other, 0 if ts == other, and +1 if ts > other.
func (ts Timestamp) Compare(other Timestamp) int {
	if ts.WallTime < other.WallTime {
		return -1
	}
	if ts.WallTime > other.WallTime {
		return 1
	}
	if ts.Logical < other.Logical {
		return -1
	}
	if ts.Logical > other.Logical {
		return 1
	}
	return 0
}

// Less reports whether ts is strictly before other.
func (ts Timestamp) Less(other Timestamp) bool {
	return ts.Compare(other) < 0
}

// LessEq reports whether ts is before or equal to other.
func (ts Timestamp) LessEq(other Timestamp) bool {
	return ts.Compare(other) <= 0
}

// AddWall returns a Timestamp advanced by d along the wall-time axis (retaining
// Logical), saturating safely on int64 overflow.
func (ts Timestamp) AddWall(d time.Duration) Timestamp {
	delta := int64(d)
	if delta > 0 && ts.WallTime > math.MaxInt64-delta {
		return Timestamp{WallTime: math.MaxInt64, Logical: ts.Logical}
	}
	if delta < 0 && ts.WallTime < math.MinInt64-delta {
		return Timestamp{WallTime: math.MinInt64, Logical: ts.Logical}
	}
	return Timestamp{WallTime: ts.WallTime + delta, Logical: ts.Logical}
}

// Next returns the smallest Timestamp strictly greater than ts.
func (ts Timestamp) Next() Timestamp {
	if ts.Logical < math.MaxUint32 {
		return Timestamp{WallTime: ts.WallTime, Logical: ts.Logical + 1}
	}
	return Timestamp{WallTime: ts.WallTime + 1, Logical: 0}
}

// String formats ts as "<WallTime>,<Logical>".
func (ts Timestamp) String() string {
	return fmt.Sprintf("%d,%d", ts.WallTime, ts.Logical)
}

// EncodeBytes encodes ts into a 12-byte big-endian order-preserving byte slice.
// Sign bit on WallTime is flipped so negative and positive int64 values sort
// identically under bytes.Compare.
func (ts Timestamp) EncodeBytes() []byte {
	var buf [EncodedBytesLen]byte
	ts.AppendBytes(buf[:0])
	return buf[:]
}

// AppendBytes appends the 12-byte big-endian order-preserving encoding of ts to dst.
func (ts Timestamp) AppendBytes(dst []byte) []byte {
	uWall := uint64(ts.WallTime) ^ (1 << 63)
	dst = binary.BigEndian.AppendUint64(dst, uWall)
	dst = binary.BigEndian.AppendUint32(dst, ts.Logical)
	return dst
}

// DecodeBytes decodes a 12-byte big-endian encoded Timestamp.
func DecodeBytes(raw []byte) (Timestamp, error) {
	if len(raw) != EncodedBytesLen {
		return Timestamp{}, fmt.Errorf("%w: encoded length %d != %d", ErrInvalidTimestamp, len(raw), EncodedBytesLen)
	}
	uWall := binary.BigEndian.Uint64(raw[:8]) ^ (1 << 63)
	logical := binary.BigEndian.Uint32(raw[8:12])
	return Timestamp{
		WallTime: int64(uWall),
		Logical:  logical,
	}, nil
}

// ToMVCCUint64 projects ts into a strictly non-zero, order-preserving uint64
// timestamp compatible with treedb.dev/engine/mvcc.Store (where timestamp 0 is
// reserved). Uses 56 bits of 100-nanosecond wall-time ticks since the Unix
// epoch (covering 1970 through year 2198 CE) and 8 bits (0..255) for the HLC
// logical counter.
func (ts Timestamp) ToMVCCUint64() (uint64, error) {
	if ts.WallTime <= 0 {
		return 0, fmt.Errorf("%w: non-positive wall time %d cannot map to MVCC uint64", ErrInvalidTimestamp, ts.WallTime)
	}
	ticks := uint64(ts.WallTime / mvccTickNanos)
	if ticks == 0 {
		ticks = 1
	}
	if ticks > mvccMaxTicks {
		return 0, fmt.Errorf("%w: wall time %d overflows 56-bit 100ns MVCC range", ErrInvalidTimestamp, ts.WallTime)
	}
	low := uint64(ts.Logical)
	if low > mvccLogicalMask {
		low = mvccLogicalMask
	}
	v := (ticks << mvccLogicalBits) | low
	if v == 0 {
		v = 1
	}
	return v, nil
}

// Config configures an hlc.Clock.
type Config struct {
	// Source provides physical wall time and uncertainty bounds. Defaults to
	// NewSystemClockSource(MaxOffset) (standard OS NTP clock).
	Source ClockSource
	// MaxOffset bounds tolerated wall-clock skew from remote peers. Defaults to
	// DefaultMaxOffset (250ms).
	MaxOffset time.Duration
}

// Clock is a thread-safe, lock-free Hybrid Logical Clock.
type Clock struct {
	source    ClockSource
	maxOffset int64 // nanoseconds
	bootEpoch int64 // fixed epoch anchor enabling 58-bit ns + 6-bit logical 1-word CAS

	// packed holds ((wall - bootEpoch) << fastLogicalBits) | logical on the
	// lock-free fast path, isolated on its own 64-byte cache line to avoid false
	// sharing with immutable config fields or slowMu.
	_ [40]byte

	packed atomic.Uint64
	_      [56]byte

	slowMu   sync.Mutex
	slowWall int64
	slowLog  uint32
}

// NewClock validates cfg and constructs a lock-free Hybrid Logical Clock.
func NewClock(cfg Config) (*Clock, error) {
	maxOffset := cfg.MaxOffset
	if maxOffset == 0 {
		maxOffset = DefaultMaxOffset
	}
	if maxOffset < 0 {
		return nil, fmt.Errorf("%w: max offset %s must be >= 0", ErrInvalidConfig, maxOffset)
	}
	src := cfg.Source
	if src == nil {
		src = NewSystemClockSource(maxOffset)
	}
	initWall, _, _ := src.NowUnixNano()
	bootEpoch := initWall - fastBootBackOffset
	if bootEpoch < 0 {
		bootEpoch = 0
	}
	return &Clock{
		source:    src,
		maxOffset: int64(maxOffset),
		bootEpoch: bootEpoch,
	}, nil
}

// MaxOffset returns the configured maximum clock skew bound.
func (c *Clock) MaxOffset() time.Duration {
	return time.Duration(c.maxOffset)
}

// EffectiveUncertainty returns the active read-uncertainty window duration:
// the live ClockSource uncertainty bound when synchronized and <= MaxOffset,
// falling back safely to MaxOffset otherwise.
func (c *Clock) EffectiveUncertainty() time.Duration {
	_, uncNano, ok := c.source.NowUnixNano()
	if !ok || uncNano <= 0 || uncNano > c.maxOffset {
		return time.Duration(c.maxOffset)
	}
	return time.Duration(uncNano)
}

func (c *Clock) packFast(wall int64, logical uint32) (uint64, bool) {
	delta := wall - c.bootEpoch
	if delta < 0 || delta > maxFastWallDelta || uint64(logical) > fastLogicalMask {
		return 0, false
	}
	v := (uint64(delta) << fastLogicalBits) | uint64(logical)
	if v == 0 || v == packedSlowMarker {
		return 0, false
	}
	return v, true
}

func (c *Clock) unpackFast(v uint64) Timestamp {
	delta := int64(v >> fastLogicalBits)
	logical := uint32(v & fastLogicalMask)
	return Timestamp{
		WallTime: c.bootEpoch + delta,
		Logical:  logical,
	}
}

func (c *Clock) transitionToSlow(curPacked uint64) {
	c.slowMu.Lock()
	defer c.slowMu.Unlock()
	if c.packed.Load() == packedSlowMarker {
		return
	}
	for {
		cur := c.packed.Load()
		if cur == packedSlowMarker {
			return
		}
		if cur != 0 {
			ts := c.unpackFast(cur)
			if ts.WallTime > c.slowWall || (ts.WallTime == c.slowWall && ts.Logical > c.slowLog) {
				c.slowWall = ts.WallTime
				c.slowLog = ts.Logical
			}
		}
		if c.packed.CompareAndSwap(cur, packedSlowMarker) {
			return
		}
	}
}

// Peek returns the latest observed Timestamp without advancing the clock.
func (c *Clock) Peek() Timestamp {
	cur := c.packed.Load()
	if cur == 0 {
		return Timestamp{}
	}
	if cur != packedSlowMarker {
		return c.unpackFast(cur)
	}
	c.slowMu.Lock()
	ts := Timestamp{WallTime: c.slowWall, Logical: c.slowLog}
	c.slowMu.Unlock()
	return ts
}

// Now generates a strictly monotonic local HLC Timestamp using a lock-free CAS
// loop (0 mutexes, 0 heap allocations on the standard wall-clock fast path).
func (c *Clock) Now() Timestamp {
	physWall, _, _ := c.source.NowUnixNano()

	for {
		cur := c.packed.Load()
		if cur == packedSlowMarker {
			return c.nowSlow(physWall)
		}

		var nextWall int64
		var nextLog uint32
		if cur == 0 {
			nextWall = physWall
			nextLog = 0
		} else {
			curTS := c.unpackFast(cur)
			if physWall > curTS.WallTime {
				nextWall = physWall
				nextLog = 0
			} else {
				nextWall = curTS.WallTime
				nextLog = curTS.Logical + 1
			}
		}

		nextPacked, ok := c.packFast(nextWall, nextLog)
		if !ok {
			c.transitionToSlow(cur)
			return c.nowSlow(physWall)
		}
		if c.packed.CompareAndSwap(cur, nextPacked) {
			return Timestamp{WallTime: nextWall, Logical: nextLog}
		}
	}
}

func (c *Clock) nowSlow(physWall int64) Timestamp {
	c.slowMu.Lock()
	defer c.slowMu.Unlock()
	if physWall > c.slowWall {
		c.slowWall = physWall
		c.slowLog = 0
	} else {
		if c.slowLog == math.MaxUint32 {
			c.slowWall++
			c.slowLog = 0
		} else {
			c.slowLog++
		}
	}
	return Timestamp{WallTime: c.slowWall, Logical: c.slowLog}
}

// Update advances the local HLC upon receiving a remote Timestamp, ensuring
// the returned Timestamp is strictly greater than both remote and the prior
// local clock value. Rejects remote timestamps whose WallTime exceeds the
// local physical clock by more than MaxOffset with ErrClockSkewExceeded without
// mutating local state.
func (c *Clock) Update(remote Timestamp) (Timestamp, error) {
	physWall, _, _ := c.source.NowUnixNano()
	if c.maxOffset > 0 && remote.WallTime-physWall > c.maxOffset {
		return Timestamp{}, fmt.Errorf(
			"%w: remote wall %d ahead of local %d by %s (max %s)",
			ErrClockSkewExceeded,
			remote.WallTime,
			physWall,
			time.Duration(remote.WallTime-physWall),
			time.Duration(c.maxOffset),
		)
	}

	for {
		cur := c.packed.Load()
		if cur == packedSlowMarker {
			return c.updateSlow(physWall, remote), nil
		}

		var curTS Timestamp
		if cur != 0 {
			curTS = c.unpackFast(cur)
		}
		nextWall, nextLog := computeUpdatedHLC(physWall, curTS, remote)
		nextPacked, ok := c.packFast(nextWall, nextLog)
		if !ok {
			c.transitionToSlow(cur)
			return c.updateSlow(physWall, remote), nil
		}
		if c.packed.CompareAndSwap(cur, nextPacked) {
			return Timestamp{WallTime: nextWall, Logical: nextLog}, nil
		}
	}
}

func computeUpdatedHLC(physWall int64, curTS, remote Timestamp) (int64, uint32) {
	if physWall > curTS.WallTime && physWall > remote.WallTime {
		return physWall, 0
	}
	if curTS.WallTime > remote.WallTime {
		if curTS.Logical == math.MaxUint32 {
			return curTS.WallTime + 1, 0
		}
		return curTS.WallTime, curTS.Logical + 1
	}
	if remote.WallTime > curTS.WallTime {
		if remote.Logical == math.MaxUint32 {
			return remote.WallTime + 1, 0
		}
		return remote.WallTime, remote.Logical + 1
	}
	// curTS.WallTime == remote.WallTime >= physWall
	maxLog := curTS.Logical
	if remote.Logical > maxLog {
		maxLog = remote.Logical
	}
	if maxLog == math.MaxUint32 {
		return curTS.WallTime + 1, 0
	}
	return curTS.WallTime, maxLog + 1
}

func (c *Clock) updateSlow(physWall int64, remote Timestamp) Timestamp {
	c.slowMu.Lock()
	defer c.slowMu.Unlock()
	curTS := Timestamp{WallTime: c.slowWall, Logical: c.slowLog}
	nextWall, nextLog := computeUpdatedHLC(physWall, curTS, remote)
	c.slowWall = nextWall
	c.slowLog = nextLog
	return Timestamp{WallTime: nextWall, Logical: nextLog}
}

// UncertaintySet tracks a transaction's read-uncertainty interval
// [ReadTS, MaxTS] and per-node observed clock ceilings so at most one
// uncertainty restart can occur per visited peer node.
type UncertaintySet struct {
	readTS   Timestamp
	maxTS    Timestamp
	observed map[string]Timestamp
}

// NewUncertaintySet creates an UncertaintySet for a transaction starting at
// readTS with uncertainty bound unc (typically Clock.EffectiveUncertainty()).
func NewUncertaintySet(readTS Timestamp, unc time.Duration) *UncertaintySet {
	if unc < 0 {
		unc = 0
	}
	return &UncertaintySet{
		readTS: readTS,
		maxTS:  readTS.AddWall(unc),
	}
}

// ReadTS returns the transaction's current read timestamp.
func (u *UncertaintySet) ReadTS() Timestamp {
	return u.readTS
}

// MaxTS returns the upper bound of the transaction's read-uncertainty window.
func (u *UncertaintySet) MaxTS() Timestamp {
	return u.maxTS
}

// AdvanceReadTS bumps ReadTS after an uncertainty restart without moving MaxTS.
func (u *UncertaintySet) AdvanceReadTS(ts Timestamp) {
	if u.readTS.Less(ts) {
		u.readTS = ts
	}
}

// ObserveNode records the highest HLC timestamp observed on nodeID so versions
// written after nodeTS on nodeID are known to be causally after our visit and
// need not trigger redundant uncertainty restarts.
func (u *UncertaintySet) ObserveNode(nodeID string, nodeTS Timestamp) {
	if nodeID == "" {
		return
	}
	if u.observed == nil {
		u.observed = make(map[string]Timestamp, 4)
	}
	if cur, ok := u.observed[nodeID]; !ok || nodeTS.Less(cur) {
		u.observed[nodeID] = nodeTS
	}
}

// IsUncertain reports whether a version committed at versionTS on nodeID falls
// inside the transaction's active uncertainty interval (ReadTS, ceiling].
func (u *UncertaintySet) IsUncertain(nodeID string, versionTS Timestamp) bool {
	if !u.readTS.Less(versionTS) {
		return false
	}
	ceiling := u.maxTS
	if u.observed != nil {
		if nodeCeiling, ok := u.observed[nodeID]; ok && nodeCeiling.Less(ceiling) {
			ceiling = nodeCeiling
		}
	}
	return versionTS.LessEq(ceiling)
}

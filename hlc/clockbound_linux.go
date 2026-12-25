//go:build linux && (amd64 || arm64 || riscv64 || ppc64le || ppc64 || loong64 || mips64 || mips64le)

package hlc

import (
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

const clockBoundSupported = true

var cbNativeLittleEndian = func() bool {
	var b [2]byte
	binary.NativeEndian.PutUint16(b[:], 1)
	return b[0] == 1
}()

// clockBoundSnap caches a pre-validated synchronized ClockErrorBoundV2 payload
// keyed by the exact 32-bit (version, generation) header word at offset 12.
// Any daemon write bumps generation (odd while writing, next even when done),
// instantaneously invalidating the cached snapshot on the next read.
//
// validUntil is pre-clamped to min(void_after, as_of+60s, drift_fallback_deadline)
// so the hot path verifies expiry, grace period, and FallbackMaxOffset ceiling
// with a single integer comparison.
type clockBoundSnap struct {
	hdrWord       uint32
	asOfNano      int64
	voidAfterNano int64
	graceUntil    int64
	validUntil    int64
	boundNsec     int64
	driftPerNs    float64
}

// ClockBoundSource is a pure-Go (CGO_ENABLED=0), lock-free, zero-allocation
// read-only shared-memory seqlock reader for the AWS ClockBound v2 daemon
// segment (/var/run/clockbound/shm0) on 64-bit Linux.
//
// Binary layout (native endian, matching aws/clock-bound ShmHeader +
// ClockErrorBoundV2):
//
//	Offset  Size  Field
//	0       4     magic[0]                         (uint32 = 0x414D5A4E "AMZN")
//	4       4     magic[1]                         (uint32 = 0x43420200 "CB\x02\x00")
//	8       4     segsize                          (uint32 >= 80, <= ClockBoundMaxSegmentSize)
//	12      2     version                          (uint16, V2: 0x0002 or range containing 2)
//	14      2     generation                       (uint16, odd=writing, even&&!=0=valid)
//	16      8     as_of.tv_sec                     (int64, CLOCK_MONOTONIC_COARSE)
//	24      8     as_of.tv_nsec                    (int64)
//	32      8     void_after.tv_sec                (int64, CLOCK_MONOTONIC_COARSE)
//	40      8     void_after.tv_nsec               (int64)
//	48      8     bound_nsec                       (int64)
//	56      8     disruption_marker                (uint64)
//	64      4     max_drift_ppb                    (uint32, < 1_000_000_000)
//	68      4     clock_status                     (int32: 0=Unknown,1=Sync,2=FreeRun,3=Disrupted)
//	72      1     clock_disruption_support_enabled (uint8)
//	73      7     _padding
type ClockBoundSource struct {
	// Immutable configuration and monotonic anchor calibrated once at open.
	basePtr               unsafe.Pointer
	mapLen                int
	fallbackMaxOffsetNano int64
	maxRetries            int
	anchorMonoNano        int64
	anchorTime            time.Time
	onDegraded            func(ClockBoundStatus)

	// Hot-path lock-free generation-keyed cache (0 atomic RMWs on steady-state reads).
	cachedSnap atomic.Pointer[clockBoundSnap]
	closed     atomic.Bool
	degraded   atomic.Bool

	// Cold slow-path serialization (never touched on fast-path NowUnixNano /
	// NowWithBound hits). Prevents stale slow readers from racing with
	// concurrent recoveries on cachedSnap and the degraded latch.
	slowMu sync.Mutex

	// Cold close-path serialization (never touched on NowUnixNano / NowWithBound).
	// Lock ordering: closeMu -> slowMu.
	closeMu  sync.Mutex
	detached bool
	detachFn func(base unsafe.Pointer, length int) error
}

// OpenClockBoundSource opens and validates an AWS ClockBound v2 shared-memory
// segment and maps it read-only via syscall.Mmap. The underlying file
// descriptor is closed immediately after mmap succeeds (Linux retains the
// mapping until released in Close / GC cleanup).
func OpenClockBoundSource(cfg ClockBoundConfig) (*ClockBoundSource, error) {
	path := cfg.Path
	if path == "" {
		path = DefaultClockBoundShmPath
	}
	fallback := cfg.FallbackMaxOffset
	if fallback <= 0 {
		fallback = DefaultMaxOffset
	}
	maxRetries := cfg.MaxSeqlockRetries
	if maxRetries <= 0 {
		maxRetries = defaultClockBoundMaxRetries
	}

	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("hlc: open clockbound shm %q: %w", path, err)
	}
	defer func() { _ = f.Close() }()

	st, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("hlc: stat clockbound shm %q: %w", path, err)
	}
	fileSize := st.Size()
	if fileSize < ClockBoundV2MinSegmentSize {
		return nil, fmt.Errorf("%w: segment size %d < minimum %d", ErrClockBoundMalformed, fileSize, ClockBoundV2MinSegmentSize)
	}

	var hdr [ClockBoundShmHeaderSize]byte
	if _, err := f.ReadAt(hdr[:], 0); err != nil {
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return nil, fmt.Errorf("%w: truncated header: %v", ErrClockBoundMalformed, err)
		}
		return nil, fmt.Errorf("hlc: read clockbound header %q: %w", path, err)
	}

	ne := binary.NativeEndian
	magic0 := ne.Uint32(hdr[0:4])
	magic1 := ne.Uint32(hdr[4:8])
	if magic0 != ClockBoundShmMagic0 || magic1 != ClockBoundShmMagic1 {
		return nil, fmt.Errorf("%w: magic mismatch [0x%08x, 0x%08x]", ErrClockBoundMalformed, magic0, magic1)
	}

	segsize := ne.Uint32(hdr[8:12])
	if segsize < ClockBoundV2MinSegmentSize || segsize > ClockBoundMaxSegmentSize || int64(segsize) > fileSize {
		return nil, fmt.Errorf("%w: invalid segsize %d (file size %d, max %d)", ErrClockBoundMalformed, segsize, fileSize, ClockBoundMaxSegmentSize)
	}

	version := ne.Uint16(hdr[12:14])
	if !isValidClockBoundV2Version(version) {
		return nil, fmt.Errorf("%w: header version 0x%04x does not support v2", ErrClockBoundVersionUnsupported, version)
	}

	generation := ne.Uint16(hdr[14:16])
	if generation == 0 {
		return nil, fmt.Errorf("%w: generation is 0", ErrClockBoundUninitialized)
	}

	anchorMonoNano, anchorTime, err := calibrateMonotonicAnchor()
	if err != nil {
		return nil, fmt.Errorf("hlc: calibrate CLOCK_MONOTONIC anchor: %w", err)
	}

	mapped, err := syscall.Mmap(int(f.Fd()), 0, int(segsize), syscall.PROT_READ, syscall.MAP_SHARED)
	if err != nil {
		return nil, fmt.Errorf("hlc: mmap clockbound shm %q: %w", path, err)
	}

	src := &ClockBoundSource{
		basePtr:               unsafe.Pointer(&mapped[0]),
		mapLen:                len(mapped),
		fallbackMaxOffsetNano: int64(fallback),
		maxRetries:            maxRetries,
		anchorMonoNano:        anchorMonoNano,
		anchorTime:            anchorTime,
		onDegraded:            cfg.OnDegraded,
	}
	// Release the virtual address range via syscall.Munmap once src is
	// unreachable (guaranteed zero concurrent hot-path readers). Close()
	// immediately detaches the shm file backing via atomic MAP_FIXED remap.
	runtime.AddCleanup(src, func(b []byte) {
		_ = syscall.Munmap(b)
	}, mapped)

	src.primeSnapshot()
	return src, nil
}

// calibrateMonotonicAnchor brackets unix.CLOCK_MONOTONIC (matching Go's
// time.Now() monotonic clock with zero jiffy lag, so CLOCK_MONOTONIC >=
// CLOCK_MONOTONIC_COARSE) with time.Now() and retains the tightest bracket
// (<= 50µs target) across up to 8 samples to immunize against OS preemption.
func calibrateMonotonicAnchor() (int64, time.Time, error) {
	const (
		maxSamples     = 8
		targetSpan     = 50 * time.Microsecond
		initialMaxSpan = time.Duration(math.MaxInt64)
	)
	bestSpan := initialMaxSpan
	var bestMono int64
	var bestTime time.Time

	for i := 0; i < maxSamples; i++ {
		t0 := time.Now()
		var ts unix.Timespec
		if err := unix.ClockGettime(unix.CLOCK_MONOTONIC, &ts); err != nil {
			return 0, time.Time{}, err
		}
		t1 := time.Now()
		span := t1.Sub(t0)
		if span < 0 {
			span = 0
		}
		if span < bestSpan {
			bestSpan = span
			bestMono = ts.Nano()
			bestTime = t0.Add(span / 2)
			if span <= targetSpan {
				break
			}
		}
	}
	return bestMono, bestTime, nil
}

func unpackVersionGen(word uint32) (version, generation uint16) {
	if cbNativeLittleEndian {
		return uint16(word & 0xFFFF), uint16(word >> 16)
	}
	return uint16(word >> 16), uint16(word & 0xFFFF)
}

func (s *ClockBoundSource) primeSnapshot() {
	snap, _, ok := s.loadSeqlockSnapshot()
	if ok {
		if _, _, synced := s.validateSnapshot(time.Now(), &snap); synced {
			if snap.boundNsec > 0 && snap.validUntil >= snap.asOfNano {
				s.cachedSnap.Store(&snap)
			}
			return
		}
	}
	// If initially unsynchronized or already expired at open time, silently
	// latch degraded so OnDegraded fires only on subsequent
	// synchronized -> degraded transitions.
	s.degraded.Store(true)
}

// NowUnixNano implements ClockSource with zero mutexes, zero atomic RMWs, zero
// syscalls, and zero heap allocations on the steady-state hot path.
func (s *ClockBoundSource) NowUnixNano() (wallNano int64, uncertaintyNano int64, ok bool) {
	now := time.Now()
	wallNano = now.UnixNano()

	w1 := atomic.LoadUint32((*uint32)(unsafe.Add(s.basePtr, 12)))
	snap := s.cachedSnap.Load()
	if snap != nil && snap.hdrWord == w1 && !s.closed.Load() {
		elapsed := s.anchorMonoNano + int64(now.Sub(s.anchorTime)) - snap.asOfNano
		runtime.KeepAlive(s)
		if elapsed >= 0 && snap.asOfNano+elapsed <= snap.validUntil {
			return wallNano, snap.boundNsec + int64(float64(elapsed)*snap.driftPerNs) + 1, true
		}
	}
	_, bound, _, synced := s.readBoundSlow(now, wallNano)
	return wallNano, bound, synced
}

// NowWithBound returns the live error-bounded UTC window [EarliestNano,
// LatestNano], symmetric bound in nanoseconds, and ClockBound status. If the
// shared-memory seqlock is torn past MaxSeqlockRetries, status is not
// SYNCHRONIZED, the segment is stale/expired, or bounds are invalid, it
// degrades seamlessly to FallbackMaxOffset with Synchronized=false.
func (s *ClockBoundSource) NowWithBound() ClockBoundReading {
	now := time.Now()
	wallNano := now.UnixNano()

	w1 := atomic.LoadUint32((*uint32)(unsafe.Add(s.basePtr, 12)))
	snap := s.cachedSnap.Load()
	if snap != nil && snap.hdrWord == w1 && !s.closed.Load() {
		elapsed := s.anchorMonoNano + int64(now.Sub(s.anchorTime)) - snap.asOfNano
		runtime.KeepAlive(s)
		if elapsed >= 0 && snap.asOfNano+elapsed <= snap.validUntil {
			bound := snap.boundNsec + int64(float64(elapsed)*snap.driftPerNs) + 1
			return ClockBoundReading{
				EarliestNano: saturatingSub(wallNano, bound),
				LatestNano:   saturatingAdd(wallNano, bound),
				BoundNano:    bound,
				Status:       ClockBoundStatusSynchronized,
				Synchronized: true,
			}
		}
	}
	_, bound, status, synced := s.readBoundSlow(now, wallNano)
	return ClockBoundReading{
		EarliestNano: saturatingSub(wallNano, bound),
		LatestNano:   saturatingAdd(wallNano, bound),
		BoundNano:    bound,
		Status:       status,
		Synchronized: synced,
	}
}

func (s *ClockBoundSource) readBoundSlow(now time.Time, wallNano int64) (int64, int64, ClockBoundStatus, bool) {
	s.slowMu.Lock()
	bound, status, synced, notifyCB := s.readBoundSlowLocked(now)
	s.slowMu.Unlock()

	if notifyCB != nil {
		notifyCB(status)
	}
	return wallNano, bound, status, synced
}

func (s *ClockBoundSource) readBoundSlowLocked(now time.Time) (int64, ClockBoundStatus, bool, func(ClockBoundStatus)) {
	if s.closed.Load() {
		s.cachedSnap.Store(nil)
		s.degraded.Store(true)
		return s.fallbackMaxOffsetNano, ClockBoundStatusUnknown, false, nil
	}
	freshSnap, freshStatus, ok := s.loadSeqlockSnapshot()
	if s.closed.Load() {
		s.cachedSnap.Store(nil)
		s.degraded.Store(true)
		return s.fallbackMaxOffsetNano, ClockBoundStatusUnknown, false, nil
	}
	if !ok {
		s.cachedSnap.Store(nil)
		return s.degradedBoundLocked(freshStatus)
	}
	return s.evalFreshSnapshotLocked(now, &freshSnap)
}

func (s *ClockBoundSource) validateSnapshot(now time.Time, snap *clockBoundSnap) (int64, ClockBoundStatus, bool) {
	nowMonoNano := s.anchorMonoNano + int64(now.Sub(s.anchorTime))
	if nowMonoNano > snap.voidAfterNano {
		return 0, ClockBoundStatusUnknown, false
	}
	if nowMonoNano > snap.graceUntil {
		return 0, ClockBoundStatusFreeRunning, false
	}
	elapsedNano := nowMonoNano - snap.asOfNano
	if elapsedNano < 0 {
		// Cross-check against live CLOCK_MONOTONIC_COARSE before clamping or
		// rejecting in case of slight cross-CPU or calibration skew.
		if coarseNow, err := monotonicCoarseNano(); err == nil {
			if coarseNow > snap.voidAfterNano {
				return 0, ClockBoundStatusUnknown, false
			}
			if coarseNow > snap.graceUntil {
				return 0, ClockBoundStatusFreeRunning, false
			}
			elapsedNano = coarseNow - snap.asOfNano
		}
		if elapsedNano < 0 {
			if -elapsedNano > clockBoundCoarseJitterSlack {
				return 0, ClockBoundStatusUnknown, false
			}
			elapsedNano = 0
		}
	}

	var driftNano int64
	if elapsedNano > 0 && snap.driftPerNs > 0 {
		driftNano = int64(float64(elapsedNano)*snap.driftPerNs) + 1
	}
	if snap.boundNsec > math.MaxInt64-driftNano {
		return 0, ClockBoundStatusUnknown, false
	}
	totalBound := snap.boundNsec + driftNano
	if totalBound <= 0 || totalBound > s.fallbackMaxOffsetNano {
		return 0, ClockBoundStatusSynchronized, false
	}
	return totalBound, ClockBoundStatusSynchronized, true
}

func (s *ClockBoundSource) evalFreshSnapshotLocked(now time.Time, snap *clockBoundSnap) (int64, ClockBoundStatus, bool, func(ClockBoundStatus)) {
	totalBound, status, synced := s.validateSnapshot(now, snap)
	if !synced {
		s.cachedSnap.Store(nil)
		return s.degradedBoundLocked(status)
	}
	if s.closed.Load() {
		s.cachedSnap.Store(nil)
		s.degraded.Store(true)
		return s.fallbackMaxOffsetNano, ClockBoundStatusUnknown, false, nil
	}

	// Clear degraded latch BEFORE publishing cachedSnap so fast-path hits never
	// need to touch degraded.
	if s.degraded.Load() {
		s.degraded.Store(false)
	}
	if snap.boundNsec > 0 && snap.validUntil >= snap.asOfNano {
		cached := *snap
		s.cachedSnap.Store(&cached)
	} else {
		s.cachedSnap.Store(nil)
	}
	return totalBound, ClockBoundStatusSynchronized, true, nil
}

func (s *ClockBoundSource) loadSeqlockSnapshot() (clockBoundSnap, ClockBoundStatus, bool) {
	base := s.basePtr
	var (
		w1          uint32
		asOfSec     int64
		asOfNsec    int64
		voidSec     int64
		voidNsec    int64
		boundNsec   int64
		maxDriftPPB uint32
		status      ClockBoundStatus
		consistent  bool
	)

	for attempt := 0; attempt < s.maxRetries; attempt++ {
		w1 = atomic.LoadUint32((*uint32)(unsafe.Add(base, 12)))
		ver1, gen1 := unpackVersionGen(w1)
		if gen1 == 0 || gen1&1 != 0 || !isValidClockBoundV2Version(ver1) {
			if attempt+1 < s.maxRetries {
				runtime.Gosched()
			}
			continue
		}

		asOfSec = int64(atomic.LoadUint64((*uint64)(unsafe.Add(base, 16))))
		asOfNsec = int64(atomic.LoadUint64((*uint64)(unsafe.Add(base, 24))))
		voidSec = int64(atomic.LoadUint64((*uint64)(unsafe.Add(base, 32))))
		voidNsec = int64(atomic.LoadUint64((*uint64)(unsafe.Add(base, 40))))
		boundNsec = int64(atomic.LoadUint64((*uint64)(unsafe.Add(base, 48))))
		maxDriftPPB = atomic.LoadUint32((*uint32)(unsafe.Add(base, 64)))
		status = ClockBoundStatus(int32(atomic.LoadUint32((*uint32)(unsafe.Add(base, 68)))))

		w2 := atomic.LoadUint32((*uint32)(unsafe.Add(base, 12)))
		if w1 == w2 {
			consistent = true
			break
		}
		if attempt+1 < s.maxRetries {
			runtime.Gosched()
		}
	}
	runtime.KeepAlive(s)

	if !consistent {
		return clockBoundSnap{}, ClockBoundStatusUnknown, false
	}
	if status != ClockBoundStatusSynchronized {
		return clockBoundSnap{}, status, false
	}
	if boundNsec < 0 || maxDriftPPB >= clockBoundMaxDriftPPBLimit {
		return clockBoundSnap{}, ClockBoundStatusUnknown, false
	}

	asOfNano, ok := timespecToNano(asOfSec, asOfNsec)
	if !ok {
		return clockBoundSnap{}, ClockBoundStatusUnknown, false
	}
	voidAfterNano, ok := timespecToNano(voidSec, voidNsec)
	if !ok || asOfNano > voidAfterNano {
		return clockBoundSnap{}, ClockBoundStatusUnknown, false
	}

	graceUntil := saturatingAdd(asOfNano, int64(clockBoundFreeRunningGrace))
	validUntil := voidAfterNano
	if graceUntil < validUntil {
		validUntil = graceUntil
	}

	driftPerNs := float64(maxDriftPPB) * 1e-9
	// Pre-clamp validUntil so fast-path bound (boundNsec + int64(elapsed*driftPerNs) + 1)
	// can NEVER exceed fallbackMaxOffsetNano. Since validUntil is already capped
	// at graceUntil (asOfNano + 60s), guard conversion strictly within [0, 60s]
	// to prevent float64 -> int64 overflow for small driftPerNs.
	headroom := s.fallbackMaxOffsetNano - boundNsec - 1
	if headroom < 0 {
		validUntil = asOfNano - 1
	} else if driftPerNs > 0 {
		maxDriftFloat := float64(headroom) / driftPerNs
		if maxDriftFloat < float64(clockBoundFreeRunningGrace) {
			maxDriftElapsed := int64(maxDriftFloat) - 1
			if maxDriftElapsed < 0 {
				maxDriftElapsed = 0
			}
			driftDeadline := saturatingAdd(asOfNano, maxDriftElapsed)
			if driftDeadline < validUntil {
				validUntil = driftDeadline
			}
		}
	}

	return clockBoundSnap{
		hdrWord:       w1,
		asOfNano:      asOfNano,
		voidAfterNano: voidAfterNano,
		graceUntil:    graceUntil,
		validUntil:    validUntil,
		boundNsec:     boundNsec,
		driftPerNs:    driftPerNs,
	}, ClockBoundStatusSynchronized, true
}

func (s *ClockBoundSource) degradedBoundLocked(status ClockBoundStatus) (int64, ClockBoundStatus, bool, func(ClockBoundStatus)) {
	var cb func(ClockBoundStatus)
	if !s.degraded.Swap(true) && s.onDegraded != nil {
		cb = s.onDegraded
	}
	return s.fallbackMaxOffsetNano, status, false, cb
}

func timespecToNano(sec, nsec int64) (int64, bool) {
	const maxSec = (math.MaxInt64 / int64(time.Second)) - 1
	if sec < 0 || sec > maxSec || nsec < 0 || nsec >= int64(time.Second) {
		return 0, false
	}
	return sec*int64(time.Second) + nsec, true
}

func (s *ClockBoundSource) detachMapping() error {
	if s.detachFn != nil {
		err := s.detachFn(s.basePtr, s.mapLen)
		runtime.KeepAlive(s)
		return err
	}
	_, _, errno := unix.Syscall6(
		unix.SYS_MMAP,
		uintptr(s.basePtr),
		uintptr(s.mapLen),
		unix.PROT_READ,
		unix.MAP_FIXED|unix.MAP_PRIVATE|unix.MAP_ANONYMOUS,
		^uintptr(0),
		0,
	)
	runtime.KeepAlive(s)
	if errno != 0 {
		return fmt.Errorf("hlc: detach clockbound shm mapping: %w", errno)
	}
	return nil
}

// Close detaches the ClockBound shared-memory file mapping atomically via a
// zero-filled PROT_READ MAP_FIXED anonymous replacement so concurrent lock-free
// hot-path readers observe generation==0 and degrade cleanly without ever
// faulting; the virtual address range is unmapped via syscall.Munmap once the
// source becomes unreachable. Close is race-free, idempotent once detached, and
// retries the detach on subsequent calls if a prior detach failed.
func (s *ClockBoundSource) Close() error {
	s.closeMu.Lock()
	defer s.closeMu.Unlock()

	if !s.closed.Load() {
		s.slowMu.Lock()
		s.closed.Store(true)
		s.cachedSnap.Store(nil)
		s.slowMu.Unlock()
	} else {
		s.cachedSnap.Store(nil)
	}

	if s.detached || s.basePtr == nil || s.mapLen <= 0 {
		s.detached = true
		return nil
	}
	if err := s.detachMapping(); err != nil {
		return err
	}
	s.detached = true
	return nil
}

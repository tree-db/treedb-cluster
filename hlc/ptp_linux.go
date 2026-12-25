//go:build linux

package hlc

import (
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"
)

type adjtimexProbeFunc func() (state int, status int32, maxErrUsec, estErrUsec int64, err error)

// LinuxAdjtimexSource reads live Linux kernel clock error bounds via
// adjtimex(2) (for linuxptp phc2sys / chrony hardware timestamping) and caches
// the validated bound in a single atomic word so NowUnixNano is 100% lock-free,
// syscall-free, and zero-allocation on the hot path.
//
// Whenever STA_UNSYNC or STA_CLOCKERR is set, TIME_ERROR is returned, or the
// kernel error bound exceeds FallbackMaxOffset, NowUnixNano seamlessly degrades
// to FallbackMaxOffset with ok=false.
type LinuxAdjtimexSource struct {
	fallbackMaxOffsetNano int64
	useEstError           bool
	onDegraded            func()
	probe                 adjtimexProbeFunc

	// cachedBoundNano stores >0 when synchronized (bound in nanoseconds,
	// strictly <= fallbackMaxOffsetNano), and 0 when degraded.
	cachedBoundNano atomic.Int64
	degraded        atomic.Bool

	closeOnce sync.Once
	stopCh    chan struct{}
	doneCh    chan struct{}
}

// OpenLinuxAdjtimexSource constructs a LinuxAdjtimexSource backed by live
// read-only unix.Adjtimex(2) queries (requires no root / CAP_SYS_TIME).
func OpenLinuxAdjtimexSource(cfg LinuxAdjtimexConfig) (*LinuxAdjtimexSource, error) {
	return openLinuxAdjtimexSourceWithProbe(cfg, kernelAdjtimexProbe)
}

func kernelAdjtimexProbe() (int, int32, int64, int64, error) {
	var tx unix.Timex
	state, err := unix.Adjtimex(&tx)
	if err != nil {
		return state, 0, 0, 0, err
	}
	return state, tx.Status, int64(tx.Maxerror), int64(tx.Esterror), nil
}

func openLinuxAdjtimexSourceWithProbe(cfg LinuxAdjtimexConfig, probe adjtimexProbeFunc) (*LinuxAdjtimexSource, error) {
	if probe == nil {
		probe = kernelAdjtimexProbe
	}
	fallback := cfg.FallbackMaxOffset
	if fallback <= 0 {
		fallback = DefaultMaxOffset
	}
	refreshInterval := cfg.RefreshInterval
	if refreshInterval == 0 {
		refreshInterval = defaultAdjtimexRefresh
	}

	s := &LinuxAdjtimexSource{
		fallbackMaxOffsetNano: int64(fallback),
		useEstError:           cfg.UseEstError,
		onDegraded:            cfg.OnDegraded,
		probe:                 probe,
	}

	// Verify adjtimex is callable at open time (fail closed on syscall error).
	if err := s.refreshOnce(); err != nil {
		return nil, fmt.Errorf("hlc: adjtimex probe failed: %w", err)
	}

	if refreshInterval > 0 {
		s.stopCh = make(chan struct{})
		s.doneCh = make(chan struct{})
		go s.pollLoop(refreshInterval)
	}
	return s, nil
}

func (s *LinuxAdjtimexSource) pollLoop(interval time.Duration) {
	defer close(s.doneCh)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-s.stopCh:
			return
		case <-ticker.C:
			_ = s.refreshOnce()
		}
	}
}

// Refresh synchronously queries adjtimex(2) and updates the lock-free atomic
// uncertainty cache.
func (s *LinuxAdjtimexSource) Refresh() {
	_ = s.refreshOnce()
}

func (s *LinuxAdjtimexSource) refreshOnce() error {
	state, status, maxErrUsec, estErrUsec, err := s.probe()
	if err != nil {
		s.markDegraded()
		return err
	}
	if state == adjtimexTimeError || state < 0 {
		s.markDegraded()
		return nil
	}
	if status&(adjtimexStaUnsync|adjtimexStaClockErr) != 0 {
		s.markDegraded()
		return nil
	}

	errUsec := maxErrUsec
	if s.useEstError {
		if estErrUsec > 0 {
			errUsec = estErrUsec
		}
	} else if errUsec <= 0 && estErrUsec > 0 {
		errUsec = estErrUsec
	}

	if errUsec <= 0 || errUsec > math.MaxInt64/int64(time.Microsecond) {
		s.markDegraded()
		return nil
	}
	boundNano := errUsec * int64(time.Microsecond)
	if boundNano > s.fallbackMaxOffsetNano {
		s.markDegraded()
		return nil
	}

	s.cachedBoundNano.Store(boundNano)
	if s.degraded.Load() {
		s.degraded.Store(false)
	}
	return nil
}

func (s *LinuxAdjtimexSource) markDegraded() {
	s.cachedBoundNano.Store(0)
	if !s.degraded.Swap(true) && s.onDegraded != nil {
		s.onDegraded()
	}
}

// NowUnixNano implements ClockSource with zero mutexes, zero syscalls, and zero
// heap allocations on the hot path.
func (s *LinuxAdjtimexSource) NowUnixNano() (wallNano int64, uncertaintyNano int64, ok bool) {
	wallNano = time.Now().UnixNano()
	bound := s.cachedBoundNano.Load()
	if bound <= 0 {
		return wallNano, s.fallbackMaxOffsetNano, false
	}
	return wallNano, bound, true
}

// Close stops any background refresh goroutine and waits for it to exit,
// clearing the cached bound so subsequent reads fail safe to FallbackMaxOffset.
// Close is idempotent.
func (s *LinuxAdjtimexSource) Close() error {
	s.closeOnce.Do(func() {
		if s.stopCh != nil {
			close(s.stopCh)
			<-s.doneCh
		}
		s.cachedBoundNano.Store(0)
	})
	return nil
}

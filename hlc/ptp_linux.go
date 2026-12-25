//go:build linux

package hlc

import (
	"fmt"
	"io"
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
	// strictly <= fallbackMaxOffsetNano), and 0 when degraded or closed.
	cachedBoundNano atomic.Int64
	degraded        atomic.Bool
	closed          atomic.Bool

	// refreshMu serializes adjtimex probe sampling, atomic state updates, and
	// Close() teardown so concurrent Refresh()/pollLoop()/Close() cannot
	// reorder stale synchronized samples over newer degradations or post-Close
	// state. Never touched on NowUnixNano().
	refreshMu sync.Mutex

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

func monotonicCoarseNano() (int64, error) {
	var ts unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_MONOTONIC_COARSE, &ts); err != nil {
		return 0, err
	}
	return ts.Nano(), nil
}

func openAutoClockSource(cfg SelectClockSourceConfig, fallback time.Duration) (ClockSource, io.Closer, error) {
	return openAutoClockSourceWithPTP(cfg, fallback, OpenLinuxAdjtimexSource)
}

func openAutoClockSourceWithPTP(
	cfg SelectClockSourceConfig,
	fallback time.Duration,
	openPTP func(LinuxAdjtimexConfig) (*LinuxAdjtimexSource, error),
) (ClockSource, io.Closer, error) {
	cbCfg := cfg.ClockBound
	if cbCfg.FallbackMaxOffset <= 0 {
		cbCfg.FallbackMaxOffset = fallback
	}
	var degradedCB *ClockBoundSource
	if cbSrc, err := OpenClockBoundSource(cbCfg); err == nil {
		if cbSrc.NowWithBound().Synchronized {
			return cbSrc, cbSrc, nil
		}
		degradedCB = cbSrc
	}

	ptpCfg := cfg.LinuxAdjtimex
	if ptpCfg.FallbackMaxOffset <= 0 {
		ptpCfg.FallbackMaxOffset = fallback
	}
	if openPTP != nil {
		if ptpSrc, err := openPTP(ptpCfg); err == nil {
			if _, _, synced := ptpSrc.NowUnixNano(); synced {
				if degradedCB != nil {
					_ = degradedCB.Close()
				}
				return ptpSrc, ptpSrc, nil
			}
			_ = ptpSrc.Close()
		}
	}

	if degradedCB != nil {
		return degradedCB, degradedCB, nil
	}
	return NewSystemClockSource(fallback), noopCloser{}, nil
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

	// Verify adjtimex is callable at open time without spuriously firing
	// OnDegraded if the host starts unsynchronized (e.g., during ClockSourceAuto).
	if err := s.refreshOnce(false); err != nil {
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
			_ = s.refreshOnce(true)
		}
	}
}

// Refresh synchronously queries adjtimex(2) and updates the lock-free atomic
// uncertainty cache. Refresh is a no-op after Close.
func (s *LinuxAdjtimexSource) Refresh() {
	if s.closed.Load() {
		return
	}
	_ = s.refreshOnce(true)
}

func (s *LinuxAdjtimexSource) refreshOnce(notifyDegraded bool) error {
	var (
		probeErr error
		notifyCB func()
	)

	s.refreshMu.Lock()
	if s.closed.Load() {
		s.cachedBoundNano.Store(0)
		s.refreshMu.Unlock()
		return nil
	}

	state, status, maxErrUsec, estErrUsec, err := s.probe()
	if s.closed.Load() {
		s.cachedBoundNano.Store(0)
		s.refreshMu.Unlock()
		return nil
	}

	switch {
	case err != nil:
		probeErr = err
		notifyCB = s.markDegradedLocked(notifyDegraded)
	case state == adjtimexTimeError || state < 0:
		notifyCB = s.markDegradedLocked(notifyDegraded)
	case status&(adjtimexStaUnsync|adjtimexStaClockErr) != 0:
		notifyCB = s.markDegradedLocked(notifyDegraded)
	default:
		errUsec := maxErrUsec
		if s.useEstError {
			if estErrUsec > 0 {
				errUsec = estErrUsec
			}
		} else if errUsec <= 0 && estErrUsec > 0 {
			errUsec = estErrUsec
		}

		if errUsec <= 0 || errUsec > math.MaxInt64/int64(time.Microsecond) {
			notifyCB = s.markDegradedLocked(notifyDegraded)
		} else {
			boundNano := errUsec * int64(time.Microsecond)
			if boundNano > s.fallbackMaxOffsetNano {
				notifyCB = s.markDegradedLocked(notifyDegraded)
			} else {
				s.cachedBoundNano.Store(boundNano)
				if s.degraded.Load() {
					s.degraded.Store(false)
				}
			}
		}
	}
	s.refreshMu.Unlock()

	if notifyCB != nil {
		// Dispatch asynchronously after releasing refreshMu so an OnDegraded
		// callback that calls Close() never deadlocks waiting on pollLoop's
		// doneCh.
		go notifyCB()
	}
	return probeErr
}

func (s *LinuxAdjtimexSource) markDegradedLocked(notify bool) func() {
	s.cachedBoundNano.Store(0)
	prev := s.degraded.Swap(true)
	if notify && !prev && s.onDegraded != nil {
		return s.onDegraded
	}
	return nil
}

// NowUnixNano implements ClockSource with zero mutexes, zero syscalls, and zero
// heap allocations on the hot path.
func (s *LinuxAdjtimexSource) NowUnixNano() (wallNano int64, uncertaintyNano int64, ok bool) {
	wallNano = time.Now().UnixNano()
	bound := s.cachedBoundNano.Load()
	if bound <= 0 || s.closed.Load() {
		return wallNano, s.fallbackMaxOffsetNano, false
	}
	return wallNano, bound, true
}

// Close stops any background refresh goroutine and waits for it to exit,
// clearing the cached bound under refreshMu so subsequent reads and Refresh
// calls never observe a stale positive bound. Close is idempotent.
func (s *LinuxAdjtimexSource) Close() error {
	s.closeOnce.Do(func() {
		s.closed.Store(true)
		s.cachedBoundNano.Store(0)

		s.refreshMu.Lock()
		s.closed.Store(true)
		s.cachedBoundNano.Store(0)
		s.refreshMu.Unlock()

		if s.stopCh != nil {
			close(s.stopCh)
			<-s.doneCh
		}
	})
	return nil
}

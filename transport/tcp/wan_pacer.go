package tcp

import (
	"context"
	"math"
	"time"

	"github.com/prince776/go-dst-kit/dst"
)

const (
	// DefaultBulkChunkBytes caps individual bulk write/stream chunks at 64 KiB
	// so large snapshots and range streams are paced smoothly without bufferbloat.
	DefaultBulkChunkBytes = 64 << 10

	// DefaultPacerMinRateFraction is the congestion backoff floor (12.5% of max rate)
	// so bulk transfers shed 87.5% of load during WAN congestion while preserving liveness.
	DefaultPacerMinRateFraction = 0.125
	// DefaultPacerCongestionRatio triggers dynamic backoff when observed ClassControl
	// RTT exceeds 2x baseline EWMA RTT.
	DefaultPacerCongestionRatio = 2.0
	// DefaultPacerRecoveryRatio resumes smooth additive recovery once observed
	// ClassControl RTT returns to <= 1.5x baseline EWMA RTT.
	DefaultPacerRecoveryRatio = 1.5
	// DefaultPacerBackoffFactor halves the bulk pacing rate on each congestion event.
	DefaultPacerBackoffFactor = 0.5
	// DefaultPacerRecoveryStep adds 12.5% of MaxBytesPerSec per healthy RTT sample.
	DefaultPacerRecoveryStep = 0.125
	// DefaultPacerEWMAAlpha is the RFC 6298 style smoothing weight (1/8) for baseline RTT.
	DefaultPacerEWMAAlpha = 0.125
)

// BulkPacerConfig configures an RTT-aware token-bucket bandwidth pacer for
// ClassBulk traffic (Raft MsgSnap, >64 KiB MsgApp, and P2P range snapshots).
type BulkPacerConfig struct {
	// MaxBytesPerSec caps aggregate ClassBulk throughput in bytes/sec.
	// Values <= 0 disable pacing (unlimited pass-through).
	MaxBytesPerSec int64
	// BurstBytes sets the token bucket burst capacity. Defaults to 2*ChunkBytes
	// (128 KiB), clamped to at least ChunkBytes.
	BurstBytes int64
	// ChunkBytes caps each pacing quantum (defaults to DefaultBulkChunkBytes = 64 KiB,
	// clamped to (0, DefaultBulkChunkBytes]).
	ChunkBytes int
	// MinRateFraction bounds congestion backoff floor in (0, 1] (default 0.125).
	MinRateFraction float64
	// CongestionRatio triggers backoff when RTT > CongestionRatio * baselineEWMA (default 2.0).
	CongestionRatio float64
	// RecoveryRatio resumes smooth AIMD recovery when RTT <= RecoveryRatio * baselineEWMA (default 1.5).
	RecoveryRatio float64
	// BackoffFactor multiplies the rate scale on congestion in (0, 1) (default 0.5).
	BackoffFactor float64
	// RecoveryStep adds to rate scale on healthy RTT samples in (0, 1] (default 0.125).
	RecoveryStep float64
	// EWMAAlpha smooths baseline RTT in (0, 1] (default 0.125).
	EWMAAlpha float64
	// World optionally supplies a go-dst-kit World for deterministic virtual clocks
	// and timers. Nil defaults to dst.Or(nil) (OS clock/timers in production).
	World *dst.World
}

// BulkPacerStats snapshots current pacing state and congestion counters.
type BulkPacerStats struct {
	MaxBytesPerSec       int64
	EffectiveBytesPerSec int64
	BaselineRTT          time.Duration
	LastRTT              time.Duration
	RateScale            float64
	BytesPaced           uint64
	WaitCount            uint64
	CongestionEvents     uint64
	TotalWaitTime        time.Duration
}

// BulkPacer is a concurrency-safe, RTT-aware token-bucket bandwidth pacer for
// ClassBulk transfers. It paces transfers in <=64 KiB chunks, backs off
// dynamically when ClassControl RTT rises >2x baseline EWMA RTT, and recovers
// smoothly via AIMD when control RTT normalizes.
type BulkPacer struct {
	world           *dst.World
	maxBytesPerSec  int64
	burstBytes      int64
	chunkBytes      int
	minRateFraction float64
	congestionRatio float64
	recoveryRatio   float64
	backoffFactor   float64
	recoveryStep    float64
	ewmaAlpha       float64

	mu               dst.Mutex
	rateScale        float64
	tokens           float64
	lastRefill       time.Time
	baselineRTT      time.Duration
	lastRTT          time.Duration
	bytesPaced       uint64
	waitCount        uint64
	congestionEvents uint64
	totalWaitTime    time.Duration
}

// NewBulkPacer constructs a BulkPacer with validated defaults.
func NewBulkPacer(cfg BulkPacerConfig) *BulkPacer {
	chunkBytes := cfg.ChunkBytes
	if chunkBytes <= 0 || chunkBytes > DefaultBulkChunkBytes {
		chunkBytes = DefaultBulkChunkBytes
	}
	burstBytes := cfg.BurstBytes
	if burstBytes <= 0 {
		burstBytes = int64(2 * chunkBytes)
	}
	if burstBytes < int64(chunkBytes) {
		burstBytes = int64(chunkBytes)
	}
	minFrac := cfg.MinRateFraction
	if !(minFrac > 0 && minFrac <= 1.0) {
		minFrac = DefaultPacerMinRateFraction
	}
	congRatio := cfg.CongestionRatio
	if !(congRatio > 1.0) {
		congRatio = DefaultPacerCongestionRatio
	}
	recRatio := cfg.RecoveryRatio
	if !(recRatio > 1.0 && recRatio <= congRatio) {
		recRatio = DefaultPacerRecoveryRatio
		if recRatio > congRatio {
			recRatio = congRatio
		}
	}
	backoff := cfg.BackoffFactor
	if !(backoff > 0 && backoff < 1.0) {
		backoff = DefaultPacerBackoffFactor
	}
	recStep := cfg.RecoveryStep
	if !(recStep > 0 && recStep <= 1.0) {
		recStep = DefaultPacerRecoveryStep
	}
	alpha := cfg.EWMAAlpha
	if !(alpha > 0 && alpha <= 1.0) {
		alpha = DefaultPacerEWMAAlpha
	}
	world := dst.Or(cfg.World)
	return &BulkPacer{
		world:           world,
		maxBytesPerSec:  cfg.MaxBytesPerSec,
		burstBytes:      burstBytes,
		chunkBytes:      chunkBytes,
		minRateFraction: minFrac,
		congestionRatio: congRatio,
		recoveryRatio:   recRatio,
		backoffFactor:   backoff,
		recoveryStep:    recStep,
		ewmaAlpha:       alpha,
		rateScale:       1.0,
		tokens:          float64(burstBytes),
	}
}

// ChunkSize returns the maximum per-write pacing chunk size (<= 64 KiB).
func (p *BulkPacer) ChunkSize() int {
	if p == nil || p.chunkBytes <= 0 {
		return DefaultBulkChunkBytes
	}
	return p.chunkBytes
}

func (p *BulkPacer) effectiveBytesPerSecLocked() int64 {
	if p.maxBytesPerSec <= 0 {
		return 0
	}
	if p.rateScale >= 1.0 {
		return p.maxBytesPerSec
	}
	scaled := float64(p.maxBytesPerSec) * p.rateScale
	if scaled >= float64(p.maxBytesPerSec) {
		return p.maxBytesPerSec
	}
	eff := int64(scaled)
	if eff < 1 {
		eff = 1
	}
	return eff
}

// EffectiveBytesPerSec returns the current congestion-adjusted pacing rate.
func (p *BulkPacer) EffectiveBytesPerSec() int64 {
	if p == nil || p.maxBytesPerSec <= 0 {
		return 0
	}
	p.mu.Lock()
	eff := p.effectiveBytesPerSecLocked()
	p.mu.Unlock()
	return eff
}

// ObserveControlRTT updates the EWMA baseline control RTT and adjusts bulk
// pacing dynamically: backing off multiplicatively when rtt > 2x baseline EWMA
// and recovering smoothly when control RTT normalizes.
func (p *BulkPacer) ObserveControlRTT(rtt time.Duration) {
	if p == nil || rtt <= 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()

	p.lastRTT = rtt
	if p.baselineRTT == 0 {
		p.baselineRTT = rtt
		return
	}

	ratio := float64(rtt) / float64(p.baselineRTT)
	switch {
	case ratio > p.congestionRatio:
		// Congestion detected: multiplicative decrease, freeze baseline EWMA so
		// sustained congestion cannot poison the baseline upward.
		p.congestionEvents++
		next := p.rateScale * p.backoffFactor
		if next < p.minRateFraction {
			next = p.minRateFraction
		}
		p.rateScale = next
	case ratio <= p.recoveryRatio:
		// Healthy control RTT: update baseline EWMA and smoothly ramp rate via AIMD.
		updated := time.Duration((1.0-p.ewmaAlpha)*float64(p.baselineRTT) + p.ewmaAlpha*float64(rtt))
		if updated < time.Microsecond {
			updated = time.Microsecond
		}
		p.baselineRTT = updated
		if p.rateScale < 1.0 {
			next := p.rateScale + p.recoveryStep
			if next > 1.0 {
				next = 1.0
			}
			p.rateScale = next
		}
	}
}

// Wait blocks until the token bucket authorizes n bytes of ClassBulk data or
// ctx is canceled. Transfers larger than ChunkSize() are paced internally in
// <= ChunkSize() increments so rate changes and cancellations take effect promptly.
func (p *BulkPacer) Wait(ctx context.Context, n int) error {
	if p == nil || n <= 0 || p.maxBytesPerSec <= 0 {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	remaining := n
	for remaining > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		take := remaining
		if take > p.chunkBytes {
			take = p.chunkBytes
		}

		p.mu.Lock()
		now := p.world.Now()
		effRate := p.effectiveBytesPerSecLocked()
		if !p.lastRefill.IsZero() && now.After(p.lastRefill) {
			elapsedSec := now.Sub(p.lastRefill).Seconds()
			p.tokens += elapsedSec * float64(effRate)
			if p.tokens > float64(p.burstBytes) {
				p.tokens = float64(p.burstBytes)
			}
		}
		p.lastRefill = now
		p.tokens -= float64(take)
		p.bytesPaced += uint64(take)

		var waitDur time.Duration
		if p.tokens < 0 {
			const maxPacerWaitDur = time.Duration(math.MaxInt64 / 2)
			const maxPacerWaitSec = float64(maxPacerWaitDur) / float64(time.Second)
			waitSec := (-p.tokens) / float64(effRate)
			if math.IsNaN(waitSec) || math.IsInf(waitSec, 1) || waitSec >= maxPacerWaitSec {
				waitDur = maxPacerWaitDur
			} else {
				waitDur = time.Duration(waitSec * float64(time.Second))
				if waitDur <= 0 {
					waitDur = time.Microsecond
				}
			}
			p.waitCount++
			p.totalWaitTime += waitDur
		}
		p.mu.Unlock()

		if waitDur > 0 {
			timer := p.world.NewTimer(waitDur)
			var canceled bool
			dst.Select2(p.world,
				dst.OnRecv(timer.C, nil),
				dst.OnDone(ctx, func() {
					timer.Stop()
					canceled = true
				}),
			)
			if canceled {
				p.mu.Lock()
				p.tokens += float64(take)
				if p.tokens > float64(p.burstBytes) {
					p.tokens = float64(p.burstBytes)
				}
				if p.bytesPaced >= uint64(take) {
					p.bytesPaced -= uint64(take)
				}
				p.mu.Unlock()
				return ctx.Err()
			}
		}
		remaining -= take
	}
	return nil
}

// Stats returns a thread-safe snapshot of current BulkPacer metrics.
func (p *BulkPacer) Stats() BulkPacerStats {
	if p == nil {
		return BulkPacerStats{}
	}
	p.mu.Lock()
	st := BulkPacerStats{
		MaxBytesPerSec:       p.maxBytesPerSec,
		EffectiveBytesPerSec: p.effectiveBytesPerSecLocked(),
		BaselineRTT:          p.baselineRTT,
		LastRTT:              p.lastRTT,
		RateScale:            p.rateScale,
		BytesPaced:           p.bytesPaced,
		WaitCount:            p.waitCount,
		CongestionEvents:     p.congestionEvents,
		TotalWaitTime:        p.totalWaitTime,
	}
	p.mu.Unlock()
	return st
}

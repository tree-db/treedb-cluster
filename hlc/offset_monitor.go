package hlc

import (
	"fmt"
	"sort"
	"sync"
	"time"
)

const (
	defaultFenceThresholdRatio = 0.80
	defaultSampleTTL           = 30 * time.Second
	defaultMinPeersForFence    = 2
)

// OffsetMonitorConfig configures peer clock-offset monitoring and automatic
// local node self-fencing.
type OffsetMonitorConfig struct {
	// MaxOffset is the cluster's maximum permissible clock offset. Defaults to
	// DefaultMaxOffset (250ms).
	MaxOffset time.Duration

	// FenceThresholdRatio is the fraction of MaxOffset at which a majority-peer
	// drift estimate triggers self-fencing. Defaults to 0.80 (200ms at 250ms
	// MaxOffset) so a drifting node self-fences before linearizability can break.
	FenceThresholdRatio float64

	// SampleTTL expires stale peer heartbeat samples older than SampleTTL.
	// Defaults to 30s.
	SampleTTL time.Duration

	// MinPeersForFence sets the minimum number of fresh peer samples required
	// before self-fencing can fire (prevents a single rogue peer from fencing a
	// healthy node). Defaults to 2 (strict majority of >= 2 peers).
	MinPeersForFence int

	// OnSelfFence is invoked at most once when CheckHealthy transitions the
	// monitor into the self-fenced state, receiving the estimated local offset.
	OnSelfFence func(estimatedOffset time.Duration)
}

type peerOffsetSample struct {
	// offset is (localWall - peerWall) estimated from heartbeat exchange.
	offset     time.Duration
	halfRTT    time.Duration
	recordedAt time.Time
}

// OffsetMonitor aggregates RTT-compensated clock-offset samples exchanged on
// cluster heartbeats and uses a robust majority-median estimator so isolated
// rogue peers are ignored while a genuinely drifted local clock self-fences
// before violating MaxOffset.
type OffsetMonitor struct {
	maxOffset        time.Duration
	fenceThreshold   time.Duration
	sampleTTL        time.Duration
	minPeersForFence int
	onSelfFence      func(time.Duration)

	mu              sync.Mutex
	samples         map[string]peerOffsetSample
	fenced          bool
	fencedEstimated time.Duration
}

// NewOffsetMonitor constructs an OffsetMonitor with safe defaults.
func NewOffsetMonitor(cfg OffsetMonitorConfig) *OffsetMonitor {
	maxOffset := cfg.MaxOffset
	if maxOffset <= 0 {
		maxOffset = DefaultMaxOffset
	}
	ratio := cfg.FenceThresholdRatio
	if ratio <= 0 || ratio > 1.0 {
		ratio = defaultFenceThresholdRatio
	}
	ttl := cfg.SampleTTL
	if ttl <= 0 {
		ttl = defaultSampleTTL
	}
	minPeers := cfg.MinPeersForFence
	if minPeers <= 0 {
		minPeers = defaultMinPeersForFence
	}
	return &OffsetMonitor{
		maxOffset:        maxOffset,
		fenceThreshold:   time.Duration(float64(maxOffset) * ratio),
		sampleTTL:        ttl,
		minPeersForFence: minPeers,
		onSelfFence:      cfg.OnSelfFence,
		samples:          make(map[string]peerOffsetSample),
	}
}

// RecordPeerSample records a peer heartbeat clock-offset measurement where
// offset = localWall - peerWall and rtt is the round-trip latency of the probe.
func (m *OffsetMonitor) RecordPeerSample(peerID string, offset, rtt time.Duration, now time.Time) {
	if peerID == "" {
		return
	}
	if rtt < 0 {
		rtt = 0
	}
	m.mu.Lock()
	m.samples[peerID] = peerOffsetSample{
		offset:     offset,
		halfRTT:    rtt / 2,
		recordedAt: now,
	}
	m.mu.Unlock()
}

// IsFenced reports whether the local node has already self-fenced.
func (m *OffsetMonitor) IsFenced() bool {
	m.mu.Lock()
	v := m.fenced
	m.mu.Unlock()
	return v
}

// CheckHealthy evaluates all fresh peer samples at now using a robust
// majority-median offset estimator (ignoring isolated rogue outliers). Once
// self-fenced, CheckHealthy stays latched in ErrSelfFenced until restart.
func (m *OffsetMonitor) CheckHealthy(now time.Time) error {
	m.mu.Lock()
	if m.fenced {
		est := m.fencedEstimated
		m.mu.Unlock()
		return fmt.Errorf("%w: estimated local drift %s exceeds threshold %s", ErrSelfFenced, est, m.fenceThreshold)
	}

	// Collect conservative absolute offset magnitudes (shrunk by half-RTT so
	// transient WAN jitter cannot cause false positives) and signed offsets for
	// median estimation.
	offsets := make([]time.Duration, 0, len(m.samples))
	conservativeAbs := make([]time.Duration, 0, len(m.samples))
	for peerID, s := range m.samples {
		if now.Sub(s.recordedAt) > m.sampleTTL {
			delete(m.samples, peerID)
			continue
		}
		offsets = append(offsets, s.offset)
		absOff := s.offset
		if absOff < 0 {
			absOff = -absOff
		}
		if absOff > s.halfRTT {
			absOff -= s.halfRTT
		} else {
			absOff = 0
		}
		conservativeAbs = append(conservativeAbs, absOff)
	}

	if len(offsets) < m.minPeersForFence {
		m.mu.Unlock()
		return nil
	}

	sort.Slice(offsets, func(i, j int) bool { return offsets[i] < offsets[j] })
	sort.Slice(conservativeAbs, func(i, j int) bool { return conservativeAbs[i] < conservativeAbs[j] })

	// Require a strict majority of fresh peers (> N/2) to agree that
	// |offset| - halfRTT exceeds fenceThreshold so isolated rogue peers are
	// ignored while genuine local drift self-fences promptly.
	exceedCount := 0
	for _, a := range conservativeAbs {
		if a > m.fenceThreshold {
			exceedCount++
		}
	}
	if exceedCount*2 <= len(conservativeAbs) {
		m.mu.Unlock()
		return nil
	}

	medianOffset := offsets[len(offsets)/2]
	m.fenced = true
	m.fencedEstimated = medianOffset
	cb := m.onSelfFence
	m.mu.Unlock()

	if cb != nil {
		cb(medianOffset)
	}
	return fmt.Errorf("%w: %d/%d peers report local drift %s > threshold %s", ErrSelfFenced, exceedCount, len(conservativeAbs), medianOffset, m.fenceThreshold)
}

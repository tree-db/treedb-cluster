package node

import (
	"math"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/tree-db/treedb-distributed/controlplane"
)

const (
	numCounterStripes     = 16
	originSlotCount       = controlplane.MaxOriginRegionBuckets + 1
	originOverflowSlot    = controlplane.MaxOriginRegionBuckets
	originEmptySlot       = controlplane.MaxOriginRegionBuckets + 1
	totalRegionSlots      = controlplane.MaxOriginRegionBuckets + 2
	maxFastRangeID        = 65536
	defaultInitialSample  = time.Second
	defaultDeltaMinQPS    = 0.5
	defaultDeltaRelChange = 0.10
	defaultDeltaMinSize   = 64 << 10
	idleQPSEpsilon        = 0.01
	idleBytesEpsilon      = 1.0
	idleCPUEpsilon        = 1000.0
	minOriginReportQPS    = 1e-9
	envelopeReserveBytes  = 2048
)

// RangeMetricsConfig configures a RangeMetricsCollector.
type RangeMetricsConfig struct {
	FastWindow              time.Duration
	SlowWindow              time.Duration
	DeltaThreshold          int
	MaxPayloadBytes         int
	DeltaMinQPSChange       float64
	DeltaRelChange          float64
	DeltaMinSizeBytesChange uint64
	Clock                   func() time.Time
}

// counterStripe holds cache-line-isolated atomic counters (192B = 3 cache lines)
// folding reads/writes into per-origin slots to save one atomic RMW per op.
type counterStripe struct {
	writeBytes   atomic.Uint64
	cpuNanos     atomic.Uint64
	readsBySlot  [totalRegionSlots]atomic.Uint64
	writesBySlot [totalRegionSlots]atomic.Uint64
	_            [16]byte
}

type rangeEWMAState struct {
	readQPS10s         float64
	readQPS5m          float64
	writeQPS10s        float64
	writeQPS5m         float64
	writeBytesPerSec   float64
	cpuNanosPerSec     float64
	lastActiveUnixNano int64
	originQPS          [originSlotCount]float64
}

// RangeMetricTracker tracks lock-free hot-path counters and rolled-up EWMA
// rates for a single range.
type RangeMetricTracker struct {
	rangeID            uint64
	partitionID        atomic.Pointer[string]
	rangeEpoch         atomic.Uint64
	approxSizeBytes    atomic.Uint64
	lastActiveUnixNano atomic.Int64
	regionSlots        [controlplane.MaxOriginRegionBuckets]atomic.Pointer[string]
	dirty              atomic.Bool
	_                  [63]byte
	stripes            [numCounterStripes]counterStripe

	// Rollup fields guarded exclusively by RangeMetricsCollector.rollupMu.
	ewma         rangeEWMAState
	lastRollup   time.Time
	hasReported  bool
	lastReported controlplane.RangeLoadStats
}

func newRangeMetricTracker(rangeID uint64, partitionID string, rangeEpoch, approxSizeBytes uint64, initRollup time.Time) *RangeMetricTracker {
	t := &RangeMetricTracker{rangeID: rangeID, lastRollup: initRollup}
	if partitionID != "" {
		s := strings.Clone(partitionID)
		t.partitionID.Store(&s)
	}
	t.rangeEpoch.Store(rangeEpoch)
	t.approxSizeBytes.Store(approxSizeBytes)
	return t
}

func (t *RangeMetricTracker) loadPartitionID() string {
	if p := t.partitionID.Load(); p != nil {
		return *p
	}
	return ""
}

func (t *RangeMetricTracker) resolveRegionSlot(region string) int {
	if region == "" {
		return originEmptySlot
	}
	if p := t.regionSlots[0].Load(); p != nil && *p == region {
		return 0
	}
	if p := t.regionSlots[1].Load(); p != nil && *p == region {
		return 1
	}
	return t.resolveRegionSlotSlow(region)
}

//go:noinline
func (t *RangeMetricTracker) resolveRegionSlotSlow(region string) int {
	region = strings.TrimSpace(region)
	if region == "" {
		return originEmptySlot
	}
	if region[0] == '_' && region == controlplane.OriginRegionOther {
		return originOverflowSlot
	}
	for i := 0; i < controlplane.MaxOriginRegionBuckets; i++ {
		if p := t.regionSlots[i].Load(); p != nil {
			if *p == region {
				return i
			}
			continue
		}
		cloned := strings.Clone(region)
		if t.regionSlots[i].CompareAndSwap(nil, &cloned) {
			return i
		}
		if p := t.regionSlots[i].Load(); p != nil && *p == region {
			return i
		}
	}
	return originOverflowSlot
}

type rangeTrackerTable struct {
	fast    []*RangeMetricTracker
	byID    map[uint64]*RangeMetricTracker
	ordered []*RangeMetricTracker
}

// RangeMetricsCollector manages lock-free per-range EWMA telemetry, split
// half-inheritance, and bounded delta heartbeat encoding.
type RangeMetricsCollector struct {
	fastWindow        time.Duration
	slowWindow        time.Duration
	deltaThreshold    int
	maxPayloadBytes   int
	deltaMinQPS       float64
	deltaRelChange    float64
	deltaMinSizeBytes uint64
	clock             func() time.Time

	table atomic.Pointer[rangeTrackerTable]

	// Lock order when both acquired (SplitRange): rollupMu -> regMu.
	// Hot-path RecordRead/RecordWrite NEVER acquire either lock.
	rollupMu    sync.Mutex
	regMu       sync.Mutex
	trackers    map[uint64]*RangeMetricTracker
	deltaCursor int
	syncCursor  int
}

// NewRangeMetricsCollector constructs a RangeMetricsCollector with defaults.
func NewRangeMetricsCollector(cfg RangeMetricsConfig) *RangeMetricsCollector {
	c := &RangeMetricsCollector{
		fastWindow:        defaultPos(cfg.FastWindow, controlplane.DefaultFastEWMAWindow),
		slowWindow:        defaultPos(cfg.SlowWindow, controlplane.DefaultSlowEWMAWindow),
		deltaThreshold:    defaultPos(cfg.DeltaThreshold, controlplane.DeltaHeartbeatThreshold),
		maxPayloadBytes:   defaultPos(cfg.MaxPayloadBytes, controlplane.MaxHeartbeatPayloadBytes),
		deltaMinQPS:       defaultPos(cfg.DeltaMinQPSChange, defaultDeltaMinQPS),
		deltaRelChange:    defaultPos(cfg.DeltaRelChange, defaultDeltaRelChange),
		deltaMinSizeBytes: defaultPos(cfg.DeltaMinSizeBytesChange, uint64(defaultDeltaMinSize)),
		clock:             cfg.Clock,
		trackers:          make(map[uint64]*RangeMetricTracker),
	}
	c.table.Store(&rangeTrackerTable{})
	return c
}

// RegisterRange registers or updates metadata for a hosted range.
func (c *RangeMetricsCollector) RegisterRange(rangeID uint64, partitionID string, rangeEpoch, approxSizeBytes uint64) *RangeMetricTracker {
	if c == nil || rangeID == 0 {
		return nil
	}
	c.regMu.Lock()
	defer c.regMu.Unlock()
	if existing, ok := c.trackers[rangeID]; ok {
		if partitionID != "" {
			s := strings.Clone(partitionID)
			existing.partitionID.Store(&s)
		}
		storeMaxUint64(&existing.rangeEpoch, rangeEpoch)
		if approxSizeBytes > 0 {
			existing.approxSizeBytes.Store(approxSizeBytes)
		}
		return existing
	}
	var initRollup time.Time
	if c.clock != nil {
		initRollup = c.clock().UTC()
	}
	t := newRangeMetricTracker(rangeID, partitionID, rangeEpoch, approxSizeBytes, initRollup)
	c.trackers[rangeID] = t
	c.publishTableLocked()
	return t
}

// UnregisterRange removes a hosted range from the collector.
func (c *RangeMetricsCollector) UnregisterRange(rangeID uint64) {
	if c == nil || rangeID == 0 {
		return
	}
	c.regMu.Lock()
	defer c.regMu.Unlock()
	if _, ok := c.trackers[rangeID]; !ok {
		return
	}
	delete(c.trackers, rangeID)
	c.publishTableLocked()
}

// RangeCount returns the number of currently registered ranges.
func (c *RangeMetricsCollector) RangeCount() int {
	if c == nil {
		return 0
	}
	if tbl := c.table.Load(); tbl != nil {
		return len(tbl.ordered)
	}
	return 0
}

// UpdateRangeSize atomically updates the cached approximate byte size.
func (c *RangeMetricsCollector) UpdateRangeSize(rangeID, approxSizeBytes uint64) {
	if t := c.lookup(rangeID); t != nil {
		t.approxSizeBytes.Store(approxSizeBytes)
	}
}

// UpdateRangeEpoch atomically advances rangeID's epoch monotonically.
func (c *RangeMetricsCollector) UpdateRangeEpoch(rangeID, rangeEpoch uint64) {
	if t := c.lookup(rangeID); t != nil {
		storeMaxUint64(&t.rangeEpoch, rangeEpoch)
	}
}

// RecordRead records a read operation with zero locks and zero steady-state allocs.
func (c *RangeMetricsCollector) RecordRead(rangeID uint64, originRegion string, cpuNanos uint64) {
	t := c.lookup(rangeID)
	if t == nil {
		return
	}
	slot := t.resolveRegionSlot(originRegion)
	stripe := &t.stripes[currentStripeIndex()]
	stripe.readsBySlot[slot].Add(1)
	if cpuNanos > 0 {
		stripe.cpuNanos.Add(cpuNanos)
	}
	if !t.dirty.Load() {
		t.dirty.Store(true)
	}
	if c.clock != nil {
		storeMaxInt64(&t.lastActiveUnixNano, c.clock().UnixNano())
	}
}

// RecordWrite records a write operation with zero locks and zero steady-state allocs.
func (c *RangeMetricsCollector) RecordWrite(rangeID uint64, originRegion string, writeBytes, cpuNanos uint64) {
	t := c.lookup(rangeID)
	if t == nil {
		return
	}
	slot := t.resolveRegionSlot(originRegion)
	stripe := &t.stripes[currentStripeIndex()]
	stripe.writesBySlot[slot].Add(1)
	if writeBytes > 0 {
		stripe.writeBytes.Add(writeBytes)
	}
	if cpuNanos > 0 {
		stripe.cpuNanos.Add(cpuNanos)
	}
	if !t.dirty.Load() {
		t.dirty.Store(true)
	}
	if c.clock != nil {
		storeMaxInt64(&t.lastActiveUnixNano, c.clock().UnixNano())
	}
}

// SplitRange initializes leftID and rightID at newEpoch with parentSize/2,
// parentEWMA/2, and parentOriginQPS/2. Supports both distinct and in-place splits.
func (c *RangeMetricsCollector) SplitRange(parentID, leftID, rightID, newEpoch uint64) (controlplane.RangeLoadStats, controlplane.RangeLoadStats, bool) {
	if c == nil || parentID == 0 || leftID == 0 || rightID == 0 || leftID == rightID {
		return controlplane.RangeLoadStats{}, controlplane.RangeLoadStats{}, false
	}
	c.rollupMu.Lock()
	defer c.rollupMu.Unlock()
	c.regMu.Lock()
	defer c.regMu.Unlock()

	parent, ok := c.trackers[parentID]
	if !ok || parent == nil {
		return controlplane.RangeLoadStats{}, controlplane.RangeLoadStats{}, false
	}
	c.rollupTrackerLocked(parent, c.nowTime())

	childEpoch := newEpoch
	if childEpoch == 0 {
		childEpoch = parent.rangeEpoch.Load() + 1
	}
	halfSize := parent.approxSizeBytes.Load() / 2
	partID := parent.loadPartitionID()

	makeChild := func(id uint64) *RangeMetricTracker {
		child := newRangeMetricTracker(id, partID, childEpoch, halfSize, parent.lastRollup)
		child.lastActiveUnixNano.Store(parent.ewma.lastActiveUnixNano)
		child.ewma = rangeEWMAState{
			readQPS10s:         parent.ewma.readQPS10s / 2,
			readQPS5m:          parent.ewma.readQPS5m / 2,
			writeQPS10s:        parent.ewma.writeQPS10s / 2,
			writeQPS5m:         parent.ewma.writeQPS5m / 2,
			writeBytesPerSec:   parent.ewma.writeBytesPerSec / 2,
			cpuNanosPerSec:     parent.ewma.cpuNanosPerSec / 2,
			lastActiveUnixNano: parent.ewma.lastActiveUnixNano,
		}
		for i := 0; i < controlplane.MaxOriginRegionBuckets; i++ {
			if p := parent.regionSlots[i].Load(); p != nil {
				cloned := strings.Clone(*p)
				child.regionSlots[i].Store(&cloned)
				child.ewma.originQPS[i] = parent.ewma.originQPS[i] / 2
			}
		}
		child.ewma.originQPS[originOverflowSlot] = parent.ewma.originQPS[originOverflowSlot] / 2
		return child
	}

	left, right := makeChild(leftID), makeChild(rightID)
	if leftID != parentID && rightID != parentID {
		delete(c.trackers, parentID)
	}
	c.trackers[leftID] = left
	c.trackers[rightID] = right
	c.publishTableLocked()
	return snapshotTrackerLocked(left), snapshotTrackerLocked(right), true
}

// SnapshotRange returns the latest rolled-up RangeLoadStats for rangeID.
func (c *RangeMetricsCollector) SnapshotRange(rangeID uint64) (controlplane.RangeLoadStats, bool) {
	if c == nil || rangeID == 0 {
		return controlplane.RangeLoadStats{}, false
	}
	c.rollupMu.Lock()
	defer c.rollupMu.Unlock()
	if t := c.lookup(rangeID); t != nil {
		return snapshotTrackerLocked(t), true
	}
	return controlplane.RangeLoadStats{}, false
}

// BuildHeartbeatPayload rolls up atomic counters into 10s/5m EWMAs and emits a
// full snapshot (<= DeltaThreshold ranges) or a bounded delta heartbeat
// (> DeltaThreshold ranges, strictly < MaxPayloadBytes).
func (c *RangeMetricsCollector) BuildHeartbeatPayload(now time.Time) ([]controlplane.RangeLoadStats, bool) {
	if c == nil {
		return nil, false
	}
	c.rollupMu.Lock()
	defer c.rollupMu.Unlock()

	if now.IsZero() {
		now = c.nowTime()
	} else {
		now = now.UTC()
	}
	tbl := c.table.Load()
	if tbl == nil || len(tbl.ordered) == 0 {
		return nil, false
	}
	ordered := tbl.ordered
	n := len(ordered)
	for _, t := range ordered {
		c.rollupTrackerLocked(t, now)
	}

	budget := c.maxPayloadBytes - envelopeReserveBytes
	if budget <= 0 {
		budget = c.maxPayloadBytes
	}

	if n <= c.deltaThreshold {
		totalEst := 0
		snaps := make([]controlplane.RangeLoadStats, n)
		for i, t := range ordered {
			snaps[i] = snapshotTrackerLocked(t)
			totalEst += estimateRangeJSONBytes(snaps[i])
		}
		if totalEst <= budget {
			for i, t := range ordered {
				t.hasReported = true
				t.lastReported = snaps[i].Clone()
			}
			return snaps, false
		}
	}

	usedBytes := 0
	var out []controlplane.RangeLoadStats
	emitPass := func(cursor *int, wantReported bool) {
		if *cursor >= n {
			*cursor = 0
		}
		start := *cursor
		next := start
		for step := 0; step < n; step++ {
			idx := (start + step) % n
			t := ordered[idx]
			if t.hasReported != wantReported {
				continue
			}
			snap := snapshotTrackerLocked(t)
			if wantReported && !c.rangeStatsChanged(t.lastReported, snap) {
				continue
			}
			est := estimateRangeJSONBytes(snap)
			if est > budget {
				if len(out) == 0 {
					usedBytes += est
					t.hasReported = true
					t.lastReported = snap.Clone()
					out = append(out, snap)
					next = (idx + 1) % n
					break
				}
				// Advance past an oversized entry that cannot fit alongside
				// already-queued entries so it never stalls the cursor.
				next = (idx + 1) % n
				continue
			}
			if usedBytes+est > budget {
				next = idx
				break
			}
			usedBytes += est
			t.hasReported = true
			t.lastReported = snap.Clone()
			out = append(out, snap)
			next = (idx + 1) % n
		}
		*cursor = next
	}
	// Pass A: emit changed ranges first; Pass B: drain unreported ranges within budget.
	emitPass(&c.deltaCursor, true)
	emitPass(&c.syncCursor, false)
	return out, true
}

func (c *RangeMetricsCollector) rollupTrackerLocked(t *RangeMetricTracker, now time.Time) {
	if storedActive := t.lastActiveUnixNano.Load(); storedActive > t.ewma.lastActiveUnixNano {
		t.ewma.lastActiveUnixNano = storedActive
	}
	// Preserve pending atomic counters whenever dt <= 0 (same-tick rollup or
	// backward clock step) so ops are carried forward to the next positive dt.
	if !t.lastRollup.IsZero() && !now.After(t.lastRollup) {
		return
	}

	var reads, writes, writeBytes, cpuNanos uint64
	var originOps [originSlotCount]uint64
	if t.dirty.Load() {
		t.dirty.Store(false)
		for s := 0; s < numCounterStripes; s++ {
			st := &t.stripes[s]
			for b := 0; b < totalRegionSlots; b++ {
				if st.readsBySlot[b].Load() != 0 {
					v := st.readsBySlot[b].Swap(0)
					reads += v
					if b < originSlotCount {
						originOps[b] += v
					}
				}
				if st.writesBySlot[b].Load() != 0 {
					v := st.writesBySlot[b].Swap(0)
					writes += v
					if b < originSlotCount {
						originOps[b] += v
					}
				}
			}
			if st.writeBytes.Load() != 0 {
				writeBytes += st.writeBytes.Swap(0)
			}
			if st.cpuNanos.Load() != 0 {
				cpuNanos += st.cpuNanos.Swap(0)
			}
		}
	}

	hasOps := reads > 0 || writes > 0 || writeBytes > 0 || cpuNanos > 0
	if hasOps {
		if nowUnix := now.UnixNano(); (c.clock == nil && nowUnix > t.ewma.lastActiveUnixNano) || t.ewma.lastActiveUnixNano == 0 {
			t.ewma.lastActiveUnixNano = nowUnix
			storeMaxInt64(&t.lastActiveUnixNano, nowUnix)
		}
	}

	var dt time.Duration
	if t.lastRollup.IsZero() {
		if hasOps {
			dt = defaultInitialSample
		}
		t.lastRollup = now
	} else {
		dt = now.Sub(t.lastRollup)
		t.lastRollup = now
	}
	if dt <= 0 || (!hasOps && t.ewma.isZero()) {
		return
	}

	dtSec := dt.Seconds()
	readRate := float64(reads) / dtSec
	writeRate := float64(writes) / dtSec
	t.ewma.readQPS10s = controlplane.DecayEWMA(t.ewma.readQPS10s, readRate, dt, c.fastWindow)
	t.ewma.readQPS5m = controlplane.DecayEWMA(t.ewma.readQPS5m, readRate, dt, c.slowWindow)
	t.ewma.writeQPS10s = controlplane.DecayEWMA(t.ewma.writeQPS10s, writeRate, dt, c.fastWindow)
	t.ewma.writeQPS5m = controlplane.DecayEWMA(t.ewma.writeQPS5m, writeRate, dt, c.slowWindow)
	t.ewma.writeBytesPerSec = controlplane.DecayEWMA(t.ewma.writeBytesPerSec, float64(writeBytes)/dtSec, dt, c.fastWindow)
	t.ewma.cpuNanosPerSec = controlplane.DecayEWMA(t.ewma.cpuNanosPerSec, float64(cpuNanos)/dtSec, dt, c.fastWindow)
	for b := 0; b < originSlotCount; b++ {
		if t.ewma.originQPS[b] != 0 || originOps[b] != 0 {
			t.ewma.originQPS[b] = controlplane.DecayEWMA(t.ewma.originQPS[b], float64(originOps[b])/dtSec, dt, c.fastWindow)
		}
	}
}

func (e *rangeEWMAState) isZero() bool {
	if e.readQPS10s != 0 || e.readQPS5m != 0 || e.writeQPS10s != 0 || e.writeQPS5m != 0 || e.writeBytesPerSec != 0 || e.cpuNanosPerSec != 0 {
		return false
	}
	for b := 0; b < originSlotCount; b++ {
		if e.originQPS[b] != 0 {
			return false
		}
	}
	return true
}

func snapshotTrackerLocked(t *RangeMetricTracker) controlplane.RangeLoadStats {
	stats := controlplane.RangeLoadStats{
		RangeID:            t.rangeID,
		PartitionID:        t.loadPartitionID(),
		RangeEpoch:         t.rangeEpoch.Load(),
		ApproxSizeBytes:    t.approxSizeBytes.Load(),
		ReadQPS10s:         t.ewma.readQPS10s,
		ReadQPS5m:          t.ewma.readQPS5m,
		WriteQPS10s:        t.ewma.writeQPS10s,
		WriteQPS5m:         t.ewma.writeQPS5m,
		WriteBytesPerSec:   t.ewma.writeBytesPerSec,
		CPUNanosPerSec:     t.ewma.cpuNanosPerSec,
		LastActiveUnixNano: t.ewma.lastActiveUnixNano,
	}
	var origins map[string]float64
	for i := 0; i < controlplane.MaxOriginRegionBuckets; i++ {
		if qps := t.ewma.originQPS[i]; qps > minOriginReportQPS {
			if p := t.regionSlots[i].Load(); p != nil && *p != "" {
				if origins == nil {
					origins = make(map[string]float64, 4)
				}
				origins[*p] = qps
			}
		}
	}
	if otherQPS := t.ewma.originQPS[originOverflowSlot]; otherQPS > minOriginReportQPS {
		if origins == nil {
			origins = make(map[string]float64, 1)
		}
		origins[controlplane.OriginRegionOther] = otherQPS
	}
	stats.OriginRegionQPS = origins
	return stats
}

func (c *RangeMetricsCollector) rangeStatsChanged(prev, curr controlplane.RangeLoadStats) bool {
	if curr.RangeEpoch != prev.RangeEpoch || curr.PartitionID != prev.PartitionID {
		return true
	}
	if (prev.ApproxSizeBytes == 0) != (curr.ApproxSizeBytes == 0) || absDiffUint64(prev.ApproxSizeBytes, curr.ApproxSizeBytes) >= c.deltaMinSizeBytes {
		return true
	}
	if c.rateChanged(prev.ReadQPS10s, curr.ReadQPS10s, idleQPSEpsilon, c.deltaMinQPS) ||
		c.rateChanged(prev.ReadQPS5m, curr.ReadQPS5m, idleQPSEpsilon, c.deltaMinQPS) ||
		c.rateChanged(prev.WriteQPS10s, curr.WriteQPS10s, idleQPSEpsilon, c.deltaMinQPS) ||
		c.rateChanged(prev.WriteQPS5m, curr.WriteQPS5m, idleQPSEpsilon, c.deltaMinQPS) ||
		c.rateChanged(prev.WriteBytesPerSec, curr.WriteBytesPerSec, idleBytesEpsilon, 1024) ||
		c.rateChanged(prev.CPUNanosPerSec, curr.CPUNanosPerSec, idleCPUEpsilon, 100_000) {
		return true
	}
	if len(prev.OriginRegionQPS) != len(curr.OriginRegionQPS) {
		return true
	}
	for k, v := range curr.OriginRegionQPS {
		pv, exists := prev.OriginRegionQPS[k]
		if !exists || c.rateChanged(pv, v, idleQPSEpsilon, c.deltaMinQPS) {
			return true
		}
	}
	return false
}

func (c *RangeMetricsCollector) rateChanged(prev, curr, idleEps, minAbs float64) bool {
	prevIdle, currIdle := prev < idleEps, curr < idleEps
	if prevIdle && currIdle {
		return false
	}
	if prevIdle != currIdle {
		return true
	}
	diff := math.Abs(curr - prev)
	if diff < minAbs {
		return false
	}
	base := math.Max(prev, curr)
	return base == 0 || diff/base >= c.deltaRelChange
}

func (c *RangeMetricsCollector) lookup(rangeID uint64) *RangeMetricTracker {
	if c == nil || rangeID == 0 {
		return nil
	}
	tbl := c.table.Load()
	if tbl == nil {
		return nil
	}
	if rangeID < uint64(len(tbl.fast)) {
		return tbl.fast[rangeID]
	}
	return tbl.byID[rangeID]
}

func (c *RangeMetricsCollector) publishTableLocked() {
	n := len(c.trackers)
	if n == 0 {
		c.table.Store(&rangeTrackerTable{})
		return
	}
	ordered := make([]*RangeMetricTracker, 0, n)
	var maxFast uint64
	var hasMap bool
	for id, t := range c.trackers {
		ordered = append(ordered, t)
		if id < maxFastRangeID {
			if id > maxFast {
				maxFast = id
			}
		} else {
			hasMap = true
		}
	}
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].rangeID < ordered[j].rangeID })

	var fast []*RangeMetricTracker
	if maxFast > 0 {
		fast = make([]*RangeMetricTracker, maxFast+1)
	}
	var byID map[uint64]*RangeMetricTracker
	if hasMap {
		byID = make(map[uint64]*RangeMetricTracker)
	}
	for _, t := range ordered {
		if t.rangeID < uint64(len(fast)) {
			fast[t.rangeID] = t
		} else {
			byID[t.rangeID] = t
		}
	}
	c.table.Store(&rangeTrackerTable{fast: fast, byID: byID, ordered: ordered})
}

func (c *RangeMetricsCollector) nowTime() time.Time {
	if c.clock != nil {
		return c.clock().UTC()
	}
	return time.Now().UTC()
}

// estimateRangeJSONBytes returns a strict fast upper bound on the JSON-encoded
// byte length of s without allocating.
func estimateRangeJSONBytes(s controlplane.RangeLoadStats) int {
	est := 448 + len(s.PartitionID)
	if len(s.OriginRegionQPS) > 0 {
		est += 24
		for k := range s.OriginRegionQPS {
			est += len(k) + 32
		}
	}
	return est
}

func currentStripeIndex() uint64 {
	var stackVar uintptr
	p := uintptr(unsafe.Pointer(&stackVar))
	return (uint64(p>>11) ^ uint64(p>>18)) & (numCounterStripes - 1)
}

func storeMaxUint64(dst *atomic.Uint64, val uint64) {
	for cur := dst.Load(); val > cur; cur = dst.Load() {
		if dst.CompareAndSwap(cur, val) {
			return
		}
	}
}

func storeMaxInt64(dst *atomic.Int64, val int64) {
	for cur := dst.Load(); val > cur; cur = dst.Load() {
		if dst.CompareAndSwap(cur, val) {
			return
		}
	}
}

func absDiffUint64(a, b uint64) uint64 {
	if a >= b {
		return a - b
	}
	return b - a
}

func defaultPos[T ~int | ~int64 | ~uint64 | ~float64](v, d T) T {
	if v > 0 {
		return v
	}
	return d
}

package controlplane

import (
	"fmt"
	"math"
	"sort"
	"strings"
	"time"
)

const (
	MaxOriginRegionBuckets   = 8
	OriginRegionOther        = "_other"
	DefaultFastEWMAWindow    = 10 * time.Second
	DefaultSlowEWMAWindow    = 5 * time.Minute
	DeltaHeartbeatThreshold  = 500
	MaxHeartbeatPayloadBytes = 512 << 10
)

// RangeLoadStats carries per-range EWMA load, byte-size, CPU-ns, and bounded
// origin-region QPS locality telemetry reported on node heartbeats.
type RangeLoadStats struct {
	RangeID            uint64             `json:"range_id"`
	PartitionID        string             `json:"partition_id,omitempty"`
	RangeEpoch         uint64             `json:"range_epoch"`
	ApproxSizeBytes    uint64             `json:"approx_size_bytes,omitempty"`
	ReadQPS10s         float64            `json:"read_qps_10s,omitempty"`
	ReadQPS5m          float64            `json:"read_qps_5m,omitempty"`
	WriteQPS10s        float64            `json:"write_qps_10s,omitempty"`
	WriteQPS5m         float64            `json:"write_qps_5m,omitempty"`
	WriteBytesPerSec   float64            `json:"write_bytes_per_sec,omitempty"`
	CPUNanosPerSec     float64            `json:"cpu_nanos_per_sec,omitempty"`
	LastActiveUnixNano int64              `json:"last_active_unix_nano,omitempty"`
	OriginRegionQPS    map[string]float64 `json:"origin_region_qps,omitempty"`
}

// Clone returns a deep copy of s.
func (s RangeLoadStats) Clone() RangeLoadStats {
	cp := s
	if s.OriginRegionQPS != nil {
		cp.OriginRegionQPS = make(map[string]float64, len(s.OriginRegionQPS))
		for k, v := range s.OriginRegionQPS {
			cp.OriginRegionQPS[k] = v
		}
	}
	return cp
}

// Validate checks RangeID, finite non-negative rates, and the MaxOriginRegionBuckets cap.
func (s RangeLoadStats) Validate() error {
	if s.RangeID == 0 {
		return fmt.Errorf("%w: range_id must be > 0", ErrInvalidArgument)
	}
	if s.PartitionID != "" {
		if err := validateSafeID("partition_id", s.PartitionID); err != nil {
			return err
		}
	}
	if s.LastActiveUnixNano < 0 {
		return fmt.Errorf("%w: last_active_unix_nano must be >= 0", ErrInvalidArgument)
	}
	for _, f := range [...]struct {
		name string
		val  float64
	}{
		{"read_qps_10s", s.ReadQPS10s},
		{"read_qps_5m", s.ReadQPS5m},
		{"write_qps_10s", s.WriteQPS10s},
		{"write_qps_5m", s.WriteQPS5m},
		{"write_bytes_per_sec", s.WriteBytesPerSec},
		{"cpu_nanos_per_sec", s.CPUNanosPerSec},
	} {
		if !isFiniteNonNegative(f.val) {
			return fmt.Errorf("%w: %s must be finite and >= 0 (got %v)", ErrInvalidArgument, f.name, f.val)
		}
	}
	named := 0
	for region, qps := range s.OriginRegionQPS {
		if strings.TrimSpace(region) == "" {
			return fmt.Errorf("%w: origin_region_qps contains empty region key", ErrInvalidArgument)
		}
		if !isFiniteNonNegative(qps) {
			return fmt.Errorf("%w: origin_region_qps[%q] must be finite and >= 0 (got %v)", ErrInvalidArgument, region, qps)
		}
		if region != OriginRegionOther {
			named++
		}
	}
	if named > MaxOriginRegionBuckets {
		return fmt.Errorf("%w: origin_region_qps has %d named regions (max %d)", ErrInvalidArgument, named, MaxOriginRegionBuckets)
	}
	return nil
}

// NormalizeOriginRegions enforces the MaxOriginRegionBuckets top-K bound in
// place, folding excess named regions into OriginRegionOther ("_other").
func (s *RangeLoadStats) NormalizeOriginRegions() {
	if s == nil || len(s.OriginRegionQPS) == 0 {
		if s != nil {
			s.OriginRegionQPS = nil
		}
		return
	}
	type kv struct {
		region string
		qps    float64
	}
	summed := make(map[string]float64, len(s.OriginRegionQPS))
	var otherSum float64
	for rawRegion, qps := range s.OriginRegionQPS {
		if !isFiniteNonNegative(qps) || qps == 0 {
			continue
		}
		region := strings.TrimSpace(rawRegion)
		if region == "" || region == OriginRegionOther {
			otherSum += qps
			continue
		}
		summed[region] += qps
	}
	named := make([]kv, 0, len(summed))
	for region, qps := range summed {
		named = append(named, kv{region: region, qps: qps})
	}
	if len(named) > MaxOriginRegionBuckets {
		sort.Slice(named, func(i, j int) bool {
			if named[i].qps != named[j].qps {
				return named[i].qps > named[j].qps
			}
			return named[i].region < named[j].region
		})
		for _, overflow := range named[MaxOriginRegionBuckets:] {
			otherSum += overflow.qps
		}
		named = named[:MaxOriginRegionBuckets]
	}
	if len(named) == 0 && otherSum <= 0 {
		s.OriginRegionQPS = nil
		return
	}
	outSize := len(named)
	if otherSum > 0 {
		outSize++
	}
	normalized := make(map[string]float64, outSize)
	for _, entry := range named {
		normalized[entry.region] = entry.qps
	}
	if otherSum > 0 {
		normalized[OriginRegionOther] = otherSum
	}
	s.OriginRegionQPS = normalized
}

// NodeCapacityStats carries node-level disk, CPU, and range density metrics.
type NodeCapacityStats struct {
	DiskUsedBytes  uint64  `json:"disk_used_bytes"`
	DiskTotalBytes uint64  `json:"disk_total_bytes"`
	CPULoadRatio   float64 `json:"cpu_load_ratio"`
	RangeCount     int     `json:"range_count"`
}

// Clone returns a copy of c.
func (c NodeCapacityStats) Clone() NodeCapacityStats { return c }

// Validate checks CPULoadRatio and RangeCount bounds.
func (c NodeCapacityStats) Validate() error {
	if !isFiniteNonNegative(c.CPULoadRatio) {
		return fmt.Errorf("%w: cpu_load_ratio must be finite and >= 0 (got %v)", ErrInvalidArgument, c.CPULoadRatio)
	}
	if c.RangeCount < 0 {
		return fmt.Errorf("%w: range_count must be >= 0 (got %d)", ErrInvalidArgument, c.RangeCount)
	}
	return nil
}

// DecayEWMA applies exact continuous exponential decay alpha = 1 - exp(-dt/window).
func DecayEWMA(prev, sample float64, dt, window time.Duration) float64 {
	if math.IsNaN(prev) || math.IsInf(prev, 0) {
		prev = 0
	}
	if math.IsNaN(sample) || math.IsInf(sample, 0) {
		sample = 0
	}
	if dt <= 0 {
		return prev
	}
	if window <= 0 {
		return sample
	}
	x := dt.Seconds() / window.Seconds()
	next := prev*math.Exp(-x) + sample*(-math.Expm1(-x))
	if math.IsNaN(next) || math.IsInf(next, 0) {
		return 0
	}
	return next
}

// MergeRangeLoadStats merges incoming telemetry into existing with strict
// stale-epoch and equal-epoch timestamp fencing.
func MergeRangeLoadStats(existing, incoming RangeLoadStats) (RangeLoadStats, bool) {
	if incoming.RangeID == 0 {
		return existing.Clone(), false
	}
	if existing.RangeID != 0 && existing.RangeID == incoming.RangeID {
		if incoming.RangeEpoch < existing.RangeEpoch {
			return existing.Clone(), false
		}
		if incoming.RangeEpoch == existing.RangeEpoch && incoming.LastActiveUnixNano < existing.LastActiveUnixNano {
			return existing.Clone(), false
		}
	}
	merged := incoming.Clone()
	if merged.PartitionID == "" && existing.RangeID == merged.RangeID && existing.PartitionID != "" {
		merged.PartitionID = existing.PartitionID
	}
	merged.NormalizeOriginRegions()
	return merged, true
}

// ApplyRangeTelemetryToState attaches optional NodeCapacityStats onto
// state.Nodes[nodeID] and merges per-range RangeLoadStats into state.RangeStats
// and matching PartitionDescriptor.RangeLoad entries using MergeRangeLoadStats.
func ApplyRangeTelemetryToState(state *ClusterState, nodeID string, capStats *NodeCapacityStats, stats []RangeLoadStats, fullSnapshot bool) int {
	if state == nil {
		return 0
	}
	_ = fullSnapshot
	if capStats != nil && nodeID != "" {
		if node, ok := state.Nodes[nodeID]; ok && node != nil {
			cp := capStats.Clone()
			node.Capacity = &cp
		}
	}
	if len(stats) == 0 {
		return 0
	}
	if state.RangeStats == nil {
		state.RangeStats = make(map[uint64]RangeLoadStats, len(stats))
	}
	applied := 0
	for _, incoming := range stats {
		if incoming.RangeID == 0 {
			continue
		}
		merged, ok := MergeRangeLoadStats(state.RangeStats[incoming.RangeID], incoming)
		if !ok {
			continue
		}
		state.RangeStats[merged.RangeID] = merged
		applied++
		if merged.PartitionID != "" && state.Partitions != nil {
			if part, exists := state.Partitions[merged.PartitionID]; exists && part != nil {
				if nodeID == "" || part.PrimaryNodeID == "" || part.PrimaryNodeID == nodeID {
					var partExisting RangeLoadStats
					if part.RangeLoad != nil {
						partExisting = *part.RangeLoad
					}
					if partMerged, accepted := MergeRangeLoadStats(partExisting, merged); accepted {
						part.RangeLoad = &partMerged
					}
				}
			}
		}
	}
	return applied
}

func isFiniteNonNegative(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0) && v >= 0
}

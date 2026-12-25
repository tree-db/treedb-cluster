package controlplane

import (
	"fmt"
	"math"
	"slices"
	"sort"
	"time"

	"github.com/prince776/go-dst-kit/dst"
)

const (
	// ActionTransferLease performs an O(1) leaseholder/primary transfer across
	// already-voting healthy replicas with zero byte copies.
	ActionTransferLease ActionType = "transfer_lease"

	// ActionMoveReplica migrates a partition replica using learner-staged
	// AddLearner -> Hydrate -> PromoteLearner -> RemoveOld (+ PurgeRangeKeys).
	ActionMoveReplica ActionType = "move_replica"
)

// PlannedAction aliases PlanAction so auto-balancer functions and Planner share
// one wire-compatible action type.
type PlannedAction = PlanAction

const (
	defaultFastLoopCadence               = 10 * time.Second
	defaultSlowLoopCadence               = 60 * time.Second
	defaultHotspotQPSMultiplier          = 1.25
	defaultMinImprovementRatio           = 0.15
	defaultAutoBalancerMoveCooldown      = 2 * time.Minute
	defaultMaxConcurrentHydrationsPerNod = 2
	defaultMaxConcurrentSnapshotBytes    = uint64(256 << 20)
	defaultDiskWeight                    = 0.35
	defaultWriteQPSWeight                = 0.30
	defaultReadQPSWeight                 = 0.20
	defaultRangeCountWeight              = 0.15
)

// AutoBalancerConfig tunes the Two-Speed Constraint-First Auto-Balancer.
type AutoBalancerConfig struct {
	FastLoopCadence                time.Duration
	SlowLoopCadence                time.Duration
	HotspotQPSMultiplier           float64
	MinImprovementRatio            float64
	MoveCooldown                   time.Duration
	MaxDiskUtilization             float64
	MaxConcurrentHydrationsPerNode int
	MaxConcurrentSnapshotBytes     uint64
	MaxFastMovesPerCycle           int
	MaxSlowMovesPerCycle           int
	DiskWeight                     float64
	WriteQPSWeight                 float64
	ReadQPSWeight                  float64
	RangeCountWeight               float64
}

// DefaultAutoBalancerConfig returns production defaults for the auto-balancer.
func DefaultAutoBalancerConfig() AutoBalancerConfig {
	return AutoBalancerConfig{
		FastLoopCadence:                defaultFastLoopCadence,
		SlowLoopCadence:                defaultSlowLoopCadence,
		HotspotQPSMultiplier:           defaultHotspotQPSMultiplier,
		MinImprovementRatio:            defaultMinImprovementRatio,
		MoveCooldown:                   defaultAutoBalancerMoveCooldown,
		MaxDiskUtilization:             defaultMaxDiskUtilization,
		MaxConcurrentHydrationsPerNode: defaultMaxConcurrentHydrationsPerNod,
		MaxConcurrentSnapshotBytes:     defaultMaxConcurrentSnapshotBytes,
		DiskWeight:                     defaultDiskWeight,
		WriteQPSWeight:                 defaultWriteQPSWeight,
		ReadQPSWeight:                  defaultReadQPSWeight,
		RangeCountWeight:               defaultRangeCountWeight,
	}
}

func (c AutoBalancerConfig) withDefaults() AutoBalancerConfig {
	out := c
	if out.FastLoopCadence <= 0 {
		out.FastLoopCadence = defaultFastLoopCadence
	}
	if out.SlowLoopCadence <= 0 {
		out.SlowLoopCadence = defaultSlowLoopCadence
	}
	if !isFinite(out.HotspotQPSMultiplier) || out.HotspotQPSMultiplier <= 1.0 {
		out.HotspotQPSMultiplier = defaultHotspotQPSMultiplier
	}
	if !isFinite(out.MinImprovementRatio) || out.MinImprovementRatio <= 0 || out.MinImprovementRatio >= 1.0 {
		out.MinImprovementRatio = defaultMinImprovementRatio
	}
	if out.MoveCooldown <= 0 {
		out.MoveCooldown = defaultAutoBalancerMoveCooldown
	}
	if !isFinite(out.MaxDiskUtilization) || out.MaxDiskUtilization <= 0 || out.MaxDiskUtilization > 1.0 {
		out.MaxDiskUtilization = defaultMaxDiskUtilization
	}
	if out.MaxConcurrentHydrationsPerNode <= 0 {
		out.MaxConcurrentHydrationsPerNode = defaultMaxConcurrentHydrationsPerNod
	}
	if out.MaxConcurrentSnapshotBytes == 0 {
		out.MaxConcurrentSnapshotBytes = defaultMaxConcurrentSnapshotBytes
	}
	out.DiskWeight = sanitizeNonNeg(out.DiskWeight)
	out.WriteQPSWeight = sanitizeNonNeg(out.WriteQPSWeight)
	out.ReadQPSWeight = sanitizeNonNeg(out.ReadQPSWeight)
	out.RangeCountWeight = sanitizeNonNeg(out.RangeCountWeight)
	if out.DiskWeight == 0 && out.WriteQPSWeight == 0 && out.ReadQPSWeight == 0 && out.RangeCountWeight == 0 {
		out.DiskWeight, out.WriteQPSWeight = defaultDiskWeight, defaultWriteQPSWeight
		out.ReadQPSWeight, out.RangeCountWeight = defaultReadQPSWeight, defaultRangeCountWeight
	}
	return out
}

// NodeLoad holds multi-dimensional load metrics for a single cluster node.
type NodeLoad struct {
	NodeID     string
	DiskBytes  float64
	WriteQPS   float64
	ReadQPS    float64
	RangeCount float64
}

// ClusterLoadMeans holds cluster-wide per-node mean load values used to
// normalize NodeLoad into a dimensionless score centered at 1.0.
type ClusterLoadMeans struct {
	DiskBytes  float64
	WriteQPS   float64
	ReadQPS    float64
	RangeCount float64
}

// CompositeLoadScore computes a dimensionless normalized node load score
// centered at 1.0 for an average node and 0.0 for an empty node.
func CompositeLoadScore(load NodeLoad, means ClusterLoadMeans, cfg AutoBalancerConfig) float64 {
	var sum, wSum float64
	addDim := func(w, v, m float64) {
		w = sanitizeNonNeg(w)
		if w == 0 || !isFinite(m) || m <= 0 {
			return
		}
		sum += w * (sanitizeNonNeg(v) / m)
		wSum += w
	}
	addDim(cfg.DiskWeight, load.DiskBytes, means.DiskBytes)
	addDim(cfg.WriteQPSWeight, load.WriteQPS, means.WriteQPS)
	addDim(cfg.ReadQPSWeight, load.ReadQPS, means.ReadQPS)
	addDim(cfg.RangeCountWeight, load.RangeCount, means.RangeCount)
	if wSum == 0 || !isFinite(sum) {
		return 0
	}
	return sum / wSum
}

// ScoreImbalance returns the RMS deviation of node scores from their mean.
func ScoreImbalance(scores []float64) float64 {
	if len(scores) <= 1 {
		return 0
	}
	var sum, sqSum float64
	valid := 0
	for _, s := range scores {
		if !isFinite(s) {
			continue
		}
		sum += s
		valid++
	}
	if valid <= 1 {
		return 0
	}
	mean := sum / float64(valid)
	for _, s := range scores {
		if !isFinite(s) {
			continue
		}
		sqSum += sq(s - mean)
	}
	return math.Sqrt(sqSum / float64(valid))
}

func hasRangeTelemetry(state *ClusterState) bool {
	if state == nil {
		return false
	}
	if len(state.RangeStats) > 0 {
		return true
	}
	for _, p := range state.Partitions {
		if p != nil && p.RangeLoad != nil {
			return true
		}
	}
	return false
}

func hasDrainingNodes(state *ClusterState) bool {
	if state == nil {
		return false
	}
	for _, n := range state.Nodes {
		if n != nil && n.Health == NodeDraining {
			return true
		}
	}
	return false
}

type abNodeState struct {
	info             *NodeInfo
	nodeID           string
	azID             int
	supportsCompute  bool
	healthy          bool
	draining         bool
	diskCapacity     float64
	diskUsedBase     float64
	hostedRangeBytes float64
	leaseWriteQPS    float64
	leaseReadQPS     float64
	replicaWriteQPS  float64
	rangeCount       float64
	computeLoad      int
	inFlightHydr     int
	primaryRanges    []int
	hostedRanges     []int
	hostedSorted     bool
}

func (n *abNodeState) effectiveDiskUsed() float64 {
	return maxFloat(n.hostedRangeBytes, n.diskUsedBase)
}

func (n *abNodeState) effectiveDiskUtil() float64 {
	if n.diskCapacity <= 0 {
		return 0
	}
	return n.effectiveDiskUsed() / n.diskCapacity
}

func (n *abNodeState) fastQPS() float64 { return n.leaseWriteQPS + n.leaseReadQPS }

type abRangeState struct {
	part          *PartitionDescriptor
	primaryIdx    int
	replicaIdxs   [4]int
	replicaCount  int
	extraReplicas []int
	sizeBytes     uint64
	fastWriteQPS  float64
	fastReadQPS   float64
	slowWriteQPS  float64
	planned       bool
}

func (r *abRangeState) replicaAt(i int) int {
	if i < len(r.replicaIdxs) {
		return r.replicaIdxs[i]
	}
	return r.extraReplicas[i-len(r.replicaIdxs)]
}

func (r *abRangeState) addReplica(idx int) {
	if r.replicaCount < len(r.replicaIdxs) {
		r.replicaIdxs[r.replicaCount] = idx
	} else {
		r.extraReplicas = append(r.extraReplicas, idx)
	}
	r.replicaCount++
}

func (r *abRangeState) hosts(idx int) bool {
	if r.primaryIdx == idx {
		return true
	}
	for i := 0; i < r.replicaCount; i++ {
		if r.replicaAt(i) == idx {
			return true
		}
	}
	return false
}

func (r *abRangeState) fastTotalQPS() float64 { return r.fastWriteQPS + r.fastReadQPS }

type abSnapshot struct {
	nodes                 []abNodeState
	nodeIdx               map[string]int
	ranges                []abRangeState
	healthyAZs            []bool
	healthyComputeAZCount int
	healthyComputeCount   int
	inFlightBytes         uint64
}

func buildAutoBalanceSnapshot(st *ClusterState, cfg AutoBalancerConfig, buildHosted bool, plannedPart map[string]bool) *abSnapshot {
	nodeIDs := make([]string, 0, len(st.Nodes))
	for id, n := range st.Nodes {
		if n != nil {
			nodeIDs = append(nodeIDs, id)
		}
	}
	sort.Strings(nodeIDs)

	snap := &abSnapshot{
		nodes:   make([]abNodeState, len(nodeIDs)),
		nodeIdx: make(map[string]int, len(nodeIDs)),
		ranges:  make([]abRangeState, 0, len(st.Partitions)),
	}
	azIDs := make(map[string]int, 8)
	estPrimCap := len(st.Partitions)/maxInt(1, len(nodeIDs)) + 4
	estHostCap := 3*len(st.Partitions)/maxInt(1, len(nodeIDs)) + 4

	for i, id := range nodeIDs {
		n := st.Nodes[id]
		snap.nodeIdx[id] = i
		azID := -1
		if n.AZ != "" {
			var ok bool
			if azID, ok = azIDs[n.AZ]; !ok {
				azID = len(azIDs)
				azIDs[n.AZ] = azID
			}
		}
		diskCap, diskUsed := float64(n.DiskCapacityBytes), float64(n.DiskUsedBytes)
		if n.Capacity != nil {
			if diskCap == 0 {
				diskCap = float64(n.Capacity.DiskTotalBytes)
			}
			if diskUsed == 0 {
				diskUsed = float64(n.Capacity.DiskUsedBytes)
			}
		}
		ns := abNodeState{
			info: n, nodeID: id, azID: azID,
			supportsCompute: n.Role.SupportsCompute(),
			healthy:         n.Health == NodeHealthy,
			draining:        n.Health == NodeDraining,
			diskCapacity:    diskCap, diskUsedBase: diskUsed,
			primaryRanges: make([]int, 0, estPrimCap),
		}
		if buildHosted {
			ns.hostedRanges = make([]int, 0, estHostCap)
		}
		snap.nodes[i] = ns
	}

	var statsByPart map[string]RangeLoadStats
	if len(st.RangeStats) > 0 {
		rangeIDs := make([]uint64, 0, len(st.RangeStats))
		for id := range st.RangeStats {
			rangeIDs = append(rangeIDs, id)
		}
		slices.Sort(rangeIDs)
		statsByPart = make(map[string]RangeLoadStats, len(rangeIDs))
		for _, id := range rangeIDs {
			rs := st.RangeStats[id]
			if rs.PartitionID == "" {
				continue
			}
			if prev, ok := statsByPart[rs.PartitionID]; ok {
				merged, _ := MergeRangeLoadStats(prev, rs)
				statsByPart[rs.PartitionID] = merged
			} else {
				statsByPart[rs.PartitionID] = rs
			}
		}
	}

	// Iterate partitions in deterministic PartitionID order so float64 sums
	// and range index ties are 100% deterministic across runs.
	partIDs := sortedPartitionIDs(st)
	for _, pid := range partIDs {
		part := st.Partitions[pid]
		if part == nil {
			continue
		}
		var rl RangeLoadStats
		hasRL := false
		if part.RangeLoad != nil {
			rl, hasRL = *part.RangeLoad, true
		} else if statsByPart != nil {
			rl, hasRL = statsByPart[part.PartitionID]
		}

		fastW, slowW := sanitizeNonNeg(part.WriteOpsPerSec), sanitizeNonNeg(part.WriteOpsPerSec)
		var fastR float64
		var sz uint64
		if hasRL {
			sz = rl.ApproxSizeBytes
			fastW = firstPositive(rl.WriteQPS10s, rl.WriteQPS5m, fastW)
			fastR = firstPositive(rl.ReadQPS10s, rl.ReadQPS5m, 0)
			slowW = firstPositive(rl.WriteQPS5m, rl.WriteQPS10s, slowW)
		}

		rIdx := len(snap.ranges)
		r := abRangeState{
			part: part, primaryIdx: -1, sizeBytes: sz,
			fastWriteQPS: fastW, fastReadQPS: fastR, slowWriteQPS: slowW,
			planned: plannedPart != nil && plannedPart[part.PartitionID],
		}
		if idx, ok := snap.nodeIdx[part.PrimaryNodeID]; ok {
			r.primaryIdx = idx
			ns := &snap.nodes[idx]
			ns.leaseWriteQPS += fastW
			ns.leaseReadQPS += fastR
			ns.replicaWriteQPS += slowW
			ns.hostedRangeBytes += float64(sz)
			ns.rangeCount++
			ns.computeLoad++
			if part.State == PartitionActive {
				ns.primaryRanges = append(ns.primaryRanges, rIdx)
				if buildHosted {
					ns.hostedRanges = append(ns.hostedRanges, rIdx)
				}
			}
		}
		for _, repID := range part.ReplicaNodeIDs {
			idx, ok := snap.nodeIdx[repID]
			if !ok || idx == r.primaryIdx {
				continue
			}
			r.addReplica(idx)
			ns := &snap.nodes[idx]
			ns.replicaWriteQPS += slowW
			ns.hostedRangeBytes += float64(sz)
			ns.rangeCount++
			ns.computeLoad++
			if buildHosted && part.State == PartitionActive {
				ns.hostedRanges = append(ns.hostedRanges, rIdx)
			}
		}
		if part.State == PartitionMigrating && (part.PendingAction == ActionMoveReplica || part.PendingAction == ActionReplaceReplica || part.PendingAction == ActionReplaceSafekeeper) {
			if oldIdx, ok := snap.nodeIdx[part.PendingOldNodeID]; ok {
				snap.nodes[oldIdx].inFlightHydr++
			}
			if newIdx, ok := snap.nodeIdx[part.PendingNewNodeID]; ok {
				snap.nodes[newIdx].inFlightHydr++
				if part.PendingAction != ActionReplaceSafekeeper && !r.hosts(newIdx) {
					snap.nodes[newIdx].computeLoad++
				}
			}
			snap.inFlightBytes += sz
		}
		snap.ranges = append(snap.ranges, r)
	}

	snap.healthyAZs = make([]bool, len(azIDs))
	for i := range snap.nodes {
		ns := &snap.nodes[i]
		if ns.healthy && !ns.draining && ns.supportsCompute {
			snap.healthyComputeCount++
			if ns.azID >= 0 && ns.effectiveDiskUtil() < cfg.MaxDiskUtilization && !snap.healthyAZs[ns.azID] {
				snap.healthyAZs[ns.azID] = true
				snap.healthyComputeAZCount++
			}
		}
	}
	return snap
}

// effectiveNodeDiskStats mirrors abNodeState.effectiveDiskUsed / diskCapacity
// for Controller-side validation (incorporating NodeCapacityStats and hosted
// RangeLoadStats.ApproxSizeBytes fallbacks).
func effectiveNodeDiskStats(st *ClusterState, nodeID string) (usedBytes, capBytes uint64) {
	if st == nil {
		return 0, 0
	}
	n := st.Nodes[nodeID]
	if n == nil {
		return 0, 0
	}
	usedBytes, capBytes = n.DiskUsedBytes, n.DiskCapacityBytes
	if n.Capacity != nil {
		if usedBytes == 0 {
			usedBytes = n.Capacity.DiskUsedBytes
		}
		if capBytes == 0 {
			capBytes = n.Capacity.DiskTotalBytes
		}
	}
	var statsByPart map[string]RangeLoadStats
	if len(st.RangeStats) > 0 {
		rangeIDs := make([]uint64, 0, len(st.RangeStats))
		for id := range st.RangeStats {
			rangeIDs = append(rangeIDs, id)
		}
		slices.Sort(rangeIDs)
		statsByPart = make(map[string]RangeLoadStats, len(rangeIDs))
		for _, id := range rangeIDs {
			rs := st.RangeStats[id]
			if rs.PartitionID == "" {
				continue
			}
			if prev, ok := statsByPart[rs.PartitionID]; ok {
				merged, _ := MergeRangeLoadStats(prev, rs)
				statsByPart[rs.PartitionID] = merged
			} else {
				statsByPart[rs.PartitionID] = rs
			}
		}
	}
	var hostedBytes uint64
	for _, p := range st.Partitions {
		if p == nil {
			continue
		}
		var sz uint64
		if p.RangeLoad != nil {
			sz = p.RangeLoad.ApproxSizeBytes
		} else if statsByPart != nil {
			sz = statsByPart[p.PartitionID].ApproxSizeBytes
		}
		if sz == 0 {
			continue
		}
		if p.PrimaryNodeID == nodeID || containsString(p.ReplicaNodeIDs, nodeID) {
			hostedBytes += sz
		}
	}
	if hostedBytes > usedBytes {
		usedBytes = hostedBytes
	}
	return usedBytes, capBytes
}

func effectiveNodeDiskUtil(st *ClusterState, nodeID string) float64 {
	used, capBytes := effectiveNodeDiskStats(st, nodeID)
	if capBytes == 0 {
		return 0
	}
	return float64(used) / float64(capBytes)
}

func makeABAction(typ ActionType, priority int, p *PartitionDescriptor, oldID, newID string, estBytes uint64, reason string) PlanAction {
	return PlanAction{
		Type: typ, Priority: priority, PartitionID: p.PartitionID,
		PartitionVersion: p.Version, Epoch: p.Epoch,
		SourcePrimary: p.PrimaryNodeID, SourceNodeID: oldID, SourceTier: p.Tier,
		OldNodeID: oldID, NewNodeID: newID, EstimatedBytes: estBytes, Reason: reason,
	}
}

func abCooldownElapsed(lastMoved, now time.Time, cooldown time.Duration) bool {
	return lastMoved.IsZero() || now.IsZero() || cooldown <= 0 || now.Sub(lastMoved) >= cooldown
}

func isValidLeaseTarget(r *abRangeState, dst *abNodeState, maxDisk float64, colocatedVoters bool, learnerIDs []string) bool {
	if !dst.healthy || dst.draining || !dst.supportsCompute || dst.effectiveDiskUtil() >= maxDisk {
		return false
	}
	if len(learnerIDs) > 0 && containsString(learnerIDs, dst.nodeID) {
		return false
	}
	return !colocatedVoters || containsString(r.part.SafekeeperNodeIDs, dst.nodeID)
}

// PlanFastLeaseBalance evaluates ClusterState purely/statelessly (0 locks) and
// emits O(1) ActionTransferLease moves across already-voting healthy replicas
// (0 byte copies): Priority-1 draining lease evacuation and Priority-3A hotspot
// QPS shedding subject to MinImprovementRatio hysteresis and MoveCooldown.
func PlanFastLeaseBalance(st *ClusterState, now time.Time, cfg AutoBalancerConfig) []PlannedAction {
	if st == nil || len(st.Partitions) == 0 || len(st.Nodes) == 0 {
		return nil
	}
	cfg = cfg.withDefaults()
	snap := buildAutoBalanceSnapshot(st, cfg, false, nil)
	return planFastLeaseBalanceOnSnapshot(snap, now, cfg, nil, nil, 0)
}

func planFastLeaseBalanceOnSnapshot(snap *abSnapshot, now time.Time, cfg AutoBalancerConfig, plannedPart map[string]bool, learnersByPartition map[string][]string, priorityFilter int) []PlannedAction {
	if snap == nil || len(snap.ranges) == 0 || len(snap.nodes) == 0 {
		return nil
	}
	cfg = cfg.withDefaults()

	fastCfg := cfg
	fastCfg.DiskWeight, fastCfg.RangeCountWeight = 0, 0
	if fastCfg.WriteQPSWeight == 0 && fastCfg.ReadQPSWeight == 0 {
		fastCfg.WriteQPSWeight, fastCfg.ReadQPSWeight = 0.5, 0.5
	}

	var sumW, sumR, sumTotal float64
	for i := range snap.nodes {
		if ns := &snap.nodes[i]; ns.healthy && !ns.draining && ns.supportsCompute {
			sumW += ns.leaseWriteQPS
			sumR += ns.leaseReadQPS
			sumTotal += ns.fastQPS()
		}
	}
	var means ClusterLoadMeans
	var meanTotalQPS float64
	if snap.healthyComputeCount > 0 {
		denom := float64(snap.healthyComputeCount)
		means.WriteQPS, means.ReadQPS, meanTotalQPS = sumW/denom, sumR/denom, sumTotal/denom
	}
	fastScore := func(w, r float64) float64 {
		return CompositeLoadScore(NodeLoad{WriteQPS: w, ReadQPS: r}, means, fastCfg)
	}

	var actions []PlannedAction
	recordTransfer := func(r *abRangeState, src, dst *abNodeState, prio int, reason string) {
		actions = append(actions, makeABAction(ActionTransferLease, prio, r.part, src.nodeID, dst.nodeID, 0, reason))
		r.planned = true
		if plannedPart != nil {
			plannedPart[r.part.PartitionID] = true
		}
		src.leaseWriteQPS = maxFloat(0, src.leaseWriteQPS-r.fastWriteQPS)
		src.leaseReadQPS = maxFloat(0, src.leaseReadQPS-r.fastReadQPS)
		dst.leaseWriteQPS += r.fastWriteQPS
		dst.leaseReadQPS += r.fastReadQPS
	}

	// Priority 1: Draining node lease evacuation (0 byte copy, bypasses inertia).
	if priorityFilter == 0 || priorityFilter == 1 {
		assignedLeases := make([]int, len(snap.nodes))
		for i := range snap.nodes {
			assignedLeases[i] = len(snap.nodes[i].primaryRanges)
		}
		for srcIdx := range snap.nodes {
			src := &snap.nodes[srcIdx]
			if !src.draining || len(src.primaryRanges) == 0 {
				continue
			}
			sort.Slice(src.primaryRanges, func(i, j int) bool {
				return snap.ranges[src.primaryRanges[i]].part.PartitionID < snap.ranges[src.primaryRanges[j]].part.PartitionID
			})
			for _, rIdx := range src.primaryRanges {
				r := &snap.ranges[rIdx]
				if r.planned || (plannedPart != nil && plannedPart[r.part.PartitionID]) || r.part.State != PartitionActive {
					continue
				}
				colocated := len(r.part.SafekeeperNodeIDs) > 0 && containsString(r.part.SafekeeperNodeIDs, r.part.PrimaryNodeID)
				learnerIDs := learnersByPartition[r.part.PartitionID]
				bestDst, bestScore, bestQPS := -1, math.MaxFloat64, math.MaxFloat64
				for i := 0; i < r.replicaCount; i++ {
					dstIdx := r.replicaAt(i)
					dst := &snap.nodes[dstIdx]
					if !isValidLeaseTarget(r, dst, cfg.MaxDiskUtilization, colocated, learnerIDs) {
						continue
					}
					sc := fastScore(dst.leaseWriteQPS+r.fastWriteQPS, dst.leaseReadQPS+r.fastReadQPS)
					qpsAfter := dst.fastQPS() + r.fastTotalQPS()
					better := bestDst < 0 || sc < bestScore
					if !better && sc == bestScore {
						if qpsAfter != bestQPS {
							better = qpsAfter < bestQPS
						} else if assignedLeases[dstIdx] != assignedLeases[bestDst] {
							better = assignedLeases[dstIdx] < assignedLeases[bestDst]
						} else {
							better = dst.nodeID < snap.nodes[bestDst].nodeID
						}
					}
					if better {
						bestDst, bestScore, bestQPS = dstIdx, sc, qpsAfter
					}
				}
				if bestDst >= 0 {
					recordTransfer(r, src, &snap.nodes[bestDst], 1, "evacuate leaseholder from draining node")
					assignedLeases[bestDst]++
				}
			}
		}
	}
	if priorityFilter == 1 || snap.healthyComputeCount < 2 || meanTotalQPS <= 0 {
		return actions
	}

	// Priority 3A: Fast Leaseholder QPS Hotspot Shedding (0 byte copy).
	minFastScore := math.MaxFloat64
	for i := range snap.nodes {
		if ns := &snap.nodes[i]; ns.healthy && !ns.draining && ns.supportsCompute && ns.effectiveDiskUtil() < cfg.MaxDiskUtilization {
			if sc := fastScore(ns.leaseWriteQPS, ns.leaseReadQPS); sc < minFastScore {
				minFastScore = sc
			}
		}
	}
	hotspotThresh := cfg.HotspotQPSMultiplier * meanTotalQPS
	hotSources := make([]int, 0, snap.healthyComputeCount)
	for i := range snap.nodes {
		ns := &snap.nodes[i]
		if !ns.healthy || ns.draining || !ns.supportsCompute || len(ns.primaryRanges) == 0 {
			continue
		}
		if sc := fastScore(ns.leaseWriteQPS, ns.leaseReadQPS); ns.fastQPS() > hotspotThresh || minFastScore < sc*(1.0-cfg.MinImprovementRatio) {
			hotSources = append(hotSources, i)
		}
	}
	sort.Slice(hotSources, func(i, j int) bool {
		si := fastScore(snap.nodes[hotSources[i]].leaseWriteQPS, snap.nodes[hotSources[i]].leaseReadQPS)
		sj := fastScore(snap.nodes[hotSources[j]].leaseWriteQPS, snap.nodes[hotSources[j]].leaseReadQPS)
		if si != sj {
			return si > sj
		}
		return snap.nodes[hotSources[i]].nodeID < snap.nodes[hotSources[j]].nodeID
	})

	fastMoves := 0
	for _, srcIdx := range hotSources {
		src := &snap.nodes[srcIdx]
		if cfg.MaxFastMovesPerCycle > 0 && fastMoves >= cfg.MaxFastMovesPerCycle {
			break
		}
		sort.Slice(src.primaryRanges, func(i, j int) bool {
			qi, qj := snap.ranges[src.primaryRanges[i]].fastTotalQPS(), snap.ranges[src.primaryRanges[j]].fastTotalQPS()
			if qi != qj {
				return qi > qj
			}
			return snap.ranges[src.primaryRanges[i]].part.PartitionID < snap.ranges[src.primaryRanges[j]].part.PartitionID
		})
		for _, rIdx := range src.primaryRanges {
			if (cfg.MaxFastMovesPerCycle > 0 && fastMoves >= cfg.MaxFastMovesPerCycle) || src.fastQPS() <= meanTotalQPS {
				break
			}
			r := &snap.ranges[rIdx]
			if r.planned || (plannedPart != nil && plannedPart[r.part.PartitionID]) || r.part.State != PartitionActive || r.fastTotalQPS() <= 0 || r.replicaCount == 0 || !abCooldownElapsed(r.part.LastMovedAt, now, cfg.MoveCooldown) {
				continue
			}
			srcScoreBefore := fastScore(src.leaseWriteQPS, src.leaseReadQPS)
			srcScoreAfter := fastScore(maxFloat(0, src.leaseWriteQPS-r.fastWriteQPS), maxFloat(0, src.leaseReadQPS-r.fastReadQPS))
			colocated := len(r.part.SafekeeperNodeIDs) > 0 && containsString(r.part.SafekeeperNodeIDs, r.part.PrimaryNodeID)
			learnerIDs := learnersByPartition[r.part.PartitionID]

			bestDst, bestDstAfter := -1, math.MaxFloat64
			for i := 0; i < r.replicaCount; i++ {
				dstIdx := r.replicaAt(i)
				dst := &snap.nodes[dstIdx]
				if !isValidLeaseTarget(r, dst, cfg.MaxDiskUtilization, colocated, learnerIDs) {
					continue
				}
				dstScoreBefore := fastScore(dst.leaseWriteQPS, dst.leaseReadQPS)
				dstScoreAfter := fastScore(dst.leaseWriteQPS+r.fastWriteQPS, dst.leaseReadQPS+r.fastReadQPS)
				varBefore := sq(srcScoreBefore-1.0) + sq(dstScoreBefore-1.0)
				varAfter := sq(srcScoreAfter-1.0) + sq(dstScoreAfter-1.0)
				if varAfter >= varBefore {
					continue
				}
				if dstScoreAfter >= srcScoreBefore*(1.0-cfg.MinImprovementRatio) && varAfter >= varBefore*(1.0-cfg.MinImprovementRatio) {
					continue
				}
				if bestDst < 0 || dstScoreAfter < bestDstAfter || (dstScoreAfter == bestDstAfter && dst.nodeID < snap.nodes[bestDst].nodeID) {
					bestDst, bestDstAfter = dstIdx, dstScoreAfter
				}
			}
			if bestDst >= 0 {
				recordTransfer(r, src, &snap.nodes[bestDst], 3, fmt.Sprintf("fast lease balance (srcScore %.2f -> dstAfter %.2f)", srcScoreBefore, bestDstAfter))
				fastMoves++
			}
		}
	}
	return actions
}

// PlanSlowReplicaRebalance evaluates ClusterState purely/statelessly (0 locks)
// and emits learner-staged ActionMoveReplica moves for Priority-1 emergency
// disk shed / draining evacuation and Priority-3B byte/QPS/range rebalancing.
func PlanSlowReplicaRebalance(st *ClusterState, now time.Time, cfg AutoBalancerConfig) []PlannedAction {
	if st == nil || len(st.Partitions) == 0 || len(st.Nodes) == 0 {
		return nil
	}
	cfg = cfg.withDefaults()
	snap := buildAutoBalanceSnapshot(st, cfg, true, nil)
	return planSlowReplicaRebalanceOnSnapshot(snap, now, cfg, nil, 0)
}

func planSlowReplicaRebalanceOnSnapshot(snap *abSnapshot, now time.Time, cfg AutoBalancerConfig, plannedPart map[string]bool, priorityFilter int) []PlannedAction {
	if snap == nil || len(snap.ranges) == 0 || len(snap.nodes) == 0 {
		return nil
	}
	cfg = cfg.withDefaults()

	repCfg := cfg
	repCfg.ReadQPSWeight = 0
	if repCfg.DiskWeight == 0 && repCfg.WriteQPSWeight == 0 && repCfg.RangeCountWeight == 0 {
		repCfg.DiskWeight, repCfg.WriteQPSWeight, repCfg.RangeCountWeight = defaultDiskWeight, defaultWriteQPSWeight, defaultRangeCountWeight
	}

	var means ClusterLoadMeans
	if snap.healthyComputeCount > 0 {
		var sumD, sumW, sumC float64
		for i := range snap.nodes {
			if ns := &snap.nodes[i]; ns.healthy && !ns.draining && ns.supportsCompute {
				sumD += ns.effectiveDiskUsed()
				sumW += ns.replicaWriteQPS
				sumC += ns.rangeCount
			}
		}
		denom := float64(snap.healthyComputeCount)
		means = ClusterLoadMeans{DiskBytes: sumD / denom, WriteQPS: sumW / denom, RangeCount: sumC / denom}
	}

	replicaScore := func(d, w, c float64) float64 {
		return CompositeLoadScore(NodeLoad{DiskBytes: d, WriteQPS: w, RangeCount: c}, means, repCfg)
	}
	dimDeviation := func(d, w, c float64) float64 {
		var dev float64
		if repCfg.DiskWeight > 0 && means.DiskBytes > 0 {
			dev += repCfg.DiskWeight * sq(d/means.DiskBytes-1.0)
		}
		if repCfg.WriteQPSWeight > 0 && means.WriteQPS > 0 {
			dev += repCfg.WriteQPSWeight * sq(w/means.WriteQPS-1.0)
		}
		if repCfg.RangeCountWeight > 0 && means.RangeCount > 0 {
			dev += repCfg.RangeCountWeight * sq(c/means.RangeCount-1.0)
		}
		return dev
	}

	preservesAZ := func(r *abRangeState, oldIdx, dstIdx int) bool {
		if snap.healthyComputeAZCount < 2 {
			return true
		}
		dstAZ := snap.nodes[dstIdx].azID
		if dstAZ < 0 {
			return false
		}
		var remHealthyAZs [8]int
		remHealthyCount := 0
		addHealthyAZ := func(nodeIdx int) {
			if nodeIdx < 0 || nodeIdx == oldIdx {
				return
			}
			mn := &snap.nodes[nodeIdx]
			if !mn.healthy || mn.draining || !mn.supportsCompute || mn.effectiveDiskUtil() >= cfg.MaxDiskUtilization {
				return
			}
			az := mn.azID
			if az < 0 || az >= len(snap.healthyAZs) || !snap.healthyAZs[az] {
				return
			}
			for k := 0; k < remHealthyCount; k++ {
				if remHealthyAZs[k] == az {
					return
				}
			}
			if remHealthyCount < len(remHealthyAZs) {
				remHealthyAZs[remHealthyCount] = az
				remHealthyCount++
			}
		}
		addHealthyAZ(r.primaryIdx)
		for i := 0; i < r.replicaCount; i++ {
			addHealthyAZ(r.replicaAt(i))
		}
		for k := 0; k < remHealthyCount; k++ {
			if remHealthyAZs[k] == dstAZ {
				return snap.healthyComputeAZCount <= remHealthyCount
			}
		}
		return true
	}

	canPlace := func(r *abRangeState, srcIdx, dstIdx int) bool {
		if srcIdx == dstIdx {
			return false
		}
		src, dst := &snap.nodes[srcIdx], &snap.nodes[dstIdx]
		if !dst.healthy || dst.draining || !dst.supportsCompute || r.hosts(dstIdx) {
			return false
		}
		if dst.info.CapacityPartitions > 0 && dst.computeLoad >= dst.info.CapacityPartitions {
			return false
		}
		if dst.diskCapacity > 0 && (dst.effectiveDiskUsed()+float64(r.sizeBytes))/dst.diskCapacity >= cfg.MaxDiskUtilization {
			return false
		}
		if src.inFlightHydr >= cfg.MaxConcurrentHydrationsPerNode || dst.inFlightHydr >= cfg.MaxConcurrentHydrationsPerNode {
			return false
		}
		if cfg.MaxConcurrentSnapshotBytes > 0 && snap.inFlightBytes > 0 && snap.inFlightBytes+r.sizeBytes > cfg.MaxConcurrentSnapshotBytes {
			return false
		}
		return preservesAZ(r, srcIdx, dstIdx)
	}

	var actions []PlannedAction
	commitMove := func(r *abRangeState, srcIdx, dstIdx, prio int, reason string) {
		src, dst := &snap.nodes[srcIdx], &snap.nodes[dstIdx]
		actions = append(actions, makeABAction(ActionMoveReplica, prio, r.part, src.nodeID, dst.nodeID, r.sizeBytes, reason))
		sz := float64(r.sizeBytes)
		src.hostedRangeBytes = maxFloat(0, src.hostedRangeBytes-sz)
		src.diskUsedBase = maxFloat(0, src.diskUsedBase-sz)
		src.replicaWriteQPS = maxFloat(0, src.replicaWriteQPS-r.slowWriteQPS)
		src.rangeCount = maxFloat(0, src.rangeCount-1)
		if src.computeLoad > 0 {
			src.computeLoad--
		}
		src.inFlightHydr++
		dst.hostedRangeBytes += sz
		dst.diskUsedBase += sz
		dst.replicaWriteQPS += r.slowWriteQPS
		dst.rangeCount++
		dst.computeLoad++
		dst.inFlightHydr++
		if r.primaryIdx == srcIdx {
			src.leaseWriteQPS = maxFloat(0, src.leaseWriteQPS-r.fastWriteQPS)
			src.leaseReadQPS = maxFloat(0, src.leaseReadQPS-r.fastReadQPS)
			dst.leaseWriteQPS += r.fastWriteQPS
			dst.leaseReadQPS += r.fastReadQPS
		}
		snap.inFlightBytes += r.sizeBytes
		r.planned = true
		if plannedPart != nil {
			plannedPart[r.part.PartitionID] = true
		}
	}

	sortHosted := func(srcIdx int) {
		src := &snap.nodes[srcIdx]
		if src.hostedSorted {
			return
		}
		sort.Slice(src.hostedRanges, func(i, j int) bool {
			ri, rj := &snap.ranges[src.hostedRanges[i]], &snap.ranges[src.hostedRanges[j]]
			pi, pj := ri.primaryIdx == srcIdx, rj.primaryIdx == srcIdx
			if pi != pj {
				return !pi
			}
			if ri.sizeBytes != rj.sizeBytes {
				return ri.sizeBytes > rj.sizeBytes
			}
			return ri.part.PartitionID < rj.part.PartitionID
		})
		src.hostedSorted = true
	}

	destIdxs := make([]int, 0, snap.healthyComputeCount)
	for i := range snap.nodes {
		if ns := &snap.nodes[i]; ns.healthy && !ns.draining && ns.supportsCompute {
			destIdxs = append(destIdxs, i)
		}
	}
	sortNodesByScore := func(idxs []int, ascending bool) {
		sort.Slice(idxs, func(i, j int) bool {
			ni, nj := &snap.nodes[idxs[i]], &snap.nodes[idxs[j]]
			si := replicaScore(ni.effectiveDiskUsed(), ni.replicaWriteQPS, ni.rangeCount)
			sj := replicaScore(nj.effectiveDiskUsed(), nj.replicaWriteQPS, nj.rangeCount)
			if si != sj {
				if ascending {
					return si < sj
				}
				return si > sj
			}
			return ni.nodeID < nj.nodeID
		})
	}

	// Priority 1: Emergency Disk Shed (>= MaxDiskUtilization) & Draining Evict.
	if priorityFilter == 0 || priorityFilter == 1 {
		p1Sources := make([]int, 0, 8)
		for i := range snap.nodes {
			if ns := &snap.nodes[i]; len(ns.hostedRanges) > 0 && (ns.draining || (ns.healthy && ns.supportsCompute && ns.effectiveDiskUtil() >= cfg.MaxDiskUtilization)) {
				p1Sources = append(p1Sources, i)
			}
		}
		sort.Slice(p1Sources, func(i, j int) bool {
			ni, nj := &snap.nodes[p1Sources[i]], &snap.nodes[p1Sources[j]]
			if di, dj := ni.effectiveDiskUtil(), nj.effectiveDiskUtil(); di != dj {
				return di > dj
			}
			return ni.nodeID < nj.nodeID
		})
		for _, srcIdx := range p1Sources {
			src := &snap.nodes[srcIdx]
			sortHosted(srcIdx)
			for _, rIdx := range src.hostedRanges {
				if src.inFlightHydr >= cfg.MaxConcurrentHydrationsPerNode || (!src.draining && src.effectiveDiskUtil() < cfg.MaxDiskUtilization) {
					break
				}
				r := &snap.ranges[rIdx]
				if r.planned || (plannedPart != nil && plannedPart[r.part.PartitionID]) || r.part.State != PartitionActive {
					continue
				}
				sortNodesByScore(destIdxs, true)
				for _, dstIdx := range destIdxs {
					if canPlace(r, srcIdx, dstIdx) {
						reason := "evacuate replica from draining node"
						if !src.draining {
							reason = fmt.Sprintf("emergency disk shed (utilization %.2f >= %.2f)", src.effectiveDiskUtil(), cfg.MaxDiskUtilization)
						}
						commitMove(r, srcIdx, dstIdx, 1, reason)
						break
					}
				}
			}
		}
	}
	if priorityFilter == 1 || snap.healthyComputeCount < 2 {
		return actions
	}

	// Priority 3B: Slow Byte / WriteQPS / RangeCount Replica Rebalance.
	srcIdxs := append([]int(nil), destIdxs...)
	exhaustedPair := make(map[uint64]bool)
	maxIter := len(destIdxs) * cfg.MaxConcurrentHydrationsPerNode
	if cfg.MaxSlowMovesPerCycle > 0 && cfg.MaxSlowMovesPerCycle < maxIter {
		maxIter = cfg.MaxSlowMovesPerCycle
	}

	for iter := 0; iter < maxIter; iter++ {
		if cfg.MaxConcurrentSnapshotBytes > 0 && snap.inFlightBytes >= cfg.MaxConcurrentSnapshotBytes {
			break
		}
		sortNodesByScore(destIdxs, true)
		sortNodesByScore(srcIdxs, false)

		moved := false
		for _, dstIdx := range destIdxs {
			dst := &snap.nodes[dstIdx]
			if dst.inFlightHydr >= cfg.MaxConcurrentHydrationsPerNode {
				continue
			}
			dstDisk := dst.effectiveDiskUsed()
			dstScoreBefore := replicaScore(dstDisk, dst.replicaWriteQPS, dst.rangeCount)

			for _, srcIdx := range srcIdxs {
				if srcIdx == dstIdx {
					continue
				}
				src := &snap.nodes[srcIdx]
				if src.inFlightHydr >= cfg.MaxConcurrentHydrationsPerNode || len(src.hostedRanges) == 0 {
					continue
				}
				pairKey := (uint64(srcIdx) << 32) | uint64(dstIdx)
				if exhaustedPair[pairKey] {
					continue
				}
				srcDisk := src.effectiveDiskUsed()
				srcScoreBefore := replicaScore(srcDisk, src.replicaWriteQPS, src.rangeCount)
				if dstScoreBefore >= srcScoreBefore*(1.0-cfg.MinImprovementRatio) && (means.DiskBytes <= 0 || dstDisk >= srcDisk*(1.0-cfg.MinImprovementRatio)) {
					continue
				}

				sortHosted(srcIdx)
				stride := maxInt(1, len(src.hostedRanges)/48)
				devBefore := dimDeviation(srcDisk, src.replicaWriteQPS, src.rangeCount) +
					dimDeviation(dstDisk, dst.replicaWriteQPS, dst.rangeCount)

				bestRangeIdx, bestDevGain, bestDstScoreAfter := -1, 0.0, math.MaxFloat64
				for k := 0; k < len(src.hostedRanges); k += stride {
					rIdx := src.hostedRanges[k]
					r := &snap.ranges[rIdx]
					if r.planned || (plannedPart != nil && plannedPart[r.part.PartitionID]) || r.part.State != PartitionActive || !abCooldownElapsed(r.part.LastMovedAt, now, cfg.MoveCooldown) || !canPlace(r, srcIdx, dstIdx) {
						continue
					}
					sz := float64(r.sizeBytes)
					dstDiskAfter := dstDisk + sz
					dstScoreAfter := replicaScore(dstDiskAfter, dst.replicaWriteQPS+r.slowWriteQPS, dst.rangeCount+1)
					if dstScoreAfter >= srcScoreBefore*(1.0-cfg.MinImprovementRatio) && (means.DiskBytes <= 0 || dstDiskAfter >= srcDisk*(1.0-cfg.MinImprovementRatio)) {
						continue
					}
					devAfter := dimDeviation(maxFloat(0, srcDisk-sz), maxFloat(0, src.replicaWriteQPS-r.slowWriteQPS), maxFloat(0, src.rangeCount-1)) +
						dimDeviation(dstDiskAfter, dst.replicaWriteQPS+r.slowWriteQPS, dst.rangeCount+1)
					if gain := devBefore - devAfter; gain > 1e-12 && (bestRangeIdx < 0 || gain > bestDevGain || (gain == bestDevGain && r.part.PartitionID < snap.ranges[bestRangeIdx].part.PartitionID)) {
						bestRangeIdx, bestDevGain, bestDstScoreAfter = rIdx, gain, dstScoreAfter
					}
				}
				if bestRangeIdx < 0 {
					exhaustedPair[pairKey] = true
					continue
				}
				commitMove(&snap.ranges[bestRangeIdx], srcIdx, dstIdx, 3, fmt.Sprintf("slow replica balance (srcScore %.2f -> dstAfter %.2f)", srcScoreBefore, bestDstScoreAfter))
				moved = true
				break
			}
			if moved {
				break
			}
		}
		if !moved {
			break
		}
	}
	return actions
}

// HydrationSlot represents a leased per-node hydration & snapshot-byte budget
// token held by Controller while executing ActionMoveReplica outside locks.
type HydrationSlot struct {
	budget   *hydrationBudget
	srcNode  string
	dstNode  string
	estBytes uint64
	released bool
}

// Release frees the slot's reservations. Calling Release repeatedly is a no-op.
func (s *HydrationSlot) Release() {
	if s != nil && s.budget != nil {
		s.budget.release(s)
	}
}

type hydrationBudget struct {
	mu            dst.Mutex
	maxPerNode    int
	maxTotalBytes uint64
	activePerNode map[string]int
	activeBytes   uint64
}

func newHydrationBudget(maxPerNode int, maxTotalBytes uint64) *hydrationBudget {
	if maxPerNode <= 0 {
		maxPerNode = defaultMaxConcurrentHydrationsPerNod
	}
	return &hydrationBudget{maxPerNode: maxPerNode, maxTotalBytes: maxTotalBytes, activePerNode: make(map[string]int)}
}

func (b *hydrationBudget) tryAcquire(srcNode, dstNode string, estBytes uint64) (*HydrationSlot, bool) {
	if b == nil {
		return &HydrationSlot{}, true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if (srcNode != "" && b.activePerNode[srcNode] >= b.maxPerNode) || (dstNode != "" && b.activePerNode[dstNode] >= b.maxPerNode) {
		return nil, false
	}
	if b.maxTotalBytes > 0 && b.activeBytes > 0 && b.activeBytes+estBytes > b.maxTotalBytes {
		return nil, false
	}
	if srcNode != "" {
		b.activePerNode[srcNode]++
	}
	if dstNode != "" {
		b.activePerNode[dstNode]++
	}
	b.activeBytes += estBytes
	return &HydrationSlot{budget: b, srcNode: srcNode, dstNode: dstNode, estBytes: estBytes}, true
}

func (b *hydrationBudget) release(s *HydrationSlot) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if s.released {
		return
	}
	s.released = true
	for _, id := range [...]string{s.srcNode, s.dstNode} {
		if id != "" && b.activePerNode[id] > 0 {
			b.activePerNode[id]--
			if b.activePerNode[id] == 0 {
				delete(b.activePerNode, id)
			}
		}
	}
	if b.activeBytes >= s.estBytes {
		b.activeBytes -= s.estBytes
	} else {
		b.activeBytes = 0
	}
}

func firstPositive(a, b, fallback float64) float64 {
	if isFinite(a) && a > 0 {
		return a
	}
	if isFinite(b) && b > 0 {
		return b
	}
	return sanitizeNonNeg(fallback)
}

func isFinite(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0)
}

func sanitizeNonNeg(v float64) float64 {
	if !isFinite(v) || v < 0 {
		return 0
	}
	return v
}

func sq(x float64) float64 { return x * x }

func maxFloat(a, b float64) float64 {
	if a > b {
		return a
	}
	return b
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

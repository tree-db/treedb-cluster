package controlplane

import (
	"fmt"
	"math"
	"sort"
	"strings"
	"time"
)

const (
	// DefaultFollowWorkloadDominanceRatio is the default traffic share (>= 70%)
	// required from a single origin region before follow-the-workload migrates
	// leaseholder/voter affinity.
	DefaultFollowWorkloadDominanceRatio = 0.70

	// DefaultFollowWorkloadWindow is the sustained dominance window (10m)
	// required before follow-the-workload emits a migration action.
	DefaultFollowWorkloadWindow = 10 * time.Minute

	// DefaultFollowWorkloadMinQPS is the minimum total origin-region QPS before
	// follow-the-workload evaluates regional dominance.
	DefaultFollowWorkloadMinQPS = 1.0
)

// RegionRTTMatrix maps source region -> target region -> inter-region RTT.
type RegionRTTMatrix map[string]map[string]time.Duration

// RTT returns the inter-region RTT between from and to (symmetric lookup).
// Same-region queries return (0, true).
func (m RegionRTTMatrix) RTT(from, to string) (time.Duration, bool) {
	if from == "" || to == "" {
		return 0, false
	}
	if from == to {
		return 0, true
	}
	if m == nil {
		return 0, false
	}
	if row := m[from]; row != nil {
		if d, ok := row[to]; ok && d > 0 {
			return d, true
		}
	}
	if row := m[to]; row != nil {
		if d, ok := row[from]; ok && d > 0 {
			return d, true
		}
	}
	return 0, false
}

// GeoPinConfig configures geo-pinned voter/leaseholder placement, outage
// failover, and automatic home-region failback.
type GeoPinConfig struct {
	RegionRTTs         RegionRTTMatrix
	MaxDiskUtilization float64
	FailbackCooldown   time.Duration
	IsReplicaCaughtUp  func(partID, nodeID string) bool
}

func (c GeoPinConfig) withDefaults() GeoPinConfig {
	out := c
	if !isFinite(out.MaxDiskUtilization) || out.MaxDiskUtilization <= 0 || out.MaxDiskUtilization > 1.0 {
		out.MaxDiskUtilization = defaultMaxDiskUtilization
	}
	return out
}

// GeoPinRequest specifies one range placement request in PlanGeoPinnedBatch.
type GeoPinRequest struct {
	PartitionID string
	Policy      PlacementPolicy
	HomeRegion  string
}

// PlanGeoPinnedPlacement computes a deterministic geo-pinned PlacementPlan for
// partID anchored at homeRegion:
//   - Under SURVIVE ZONE: pins all 3 voters + Leaseholder inside homeRegion
//     across 3 distinct zones (0 WAN RTTs on commit).
//   - Under SURVIVE REGION: pins 2 voters + Leaseholder in homeRegion + 2
//     voters in the nearest healthy compute-capable secondary region (ranked by
//     cfg.RegionRTTs) + 1 witness voter in a 3rd distinct region (0 compute
//     replicas in witness), committing in 1 shortest-WAN RTT.
func PlanGeoPinnedPlacement(
	state *ClusterState,
	partID string,
	policy PlacementPolicy,
	homeRegion string,
	cfg GeoPinConfig,
) (*PlacementPlan, error) {
	cfg = cfg.withDefaults()
	solver, err := NewPlacementSolver(state, PlacementSolverConfig{MaxDiskUtilization: cfg.MaxDiskUtilization})
	if err != nil {
		return nil, err
	}
	return solveGeoPinnedWithSolver(solver, GeoPinRequest{
		PartitionID: partID,
		Policy:      policy,
		HomeRegion:  homeRegion,
	}, cfg)
}

// PlanGeoPinnedBatch deterministically plans a batch of geo-pinned ranges while
// accumulating virtual node loads across requests.
func PlanGeoPinnedBatch(state *ClusterState, reqs []GeoPinRequest, cfg GeoPinConfig) ([]*PlacementPlan, error) {
	cfg = cfg.withDefaults()
	solver, err := NewPlacementSolver(state, PlacementSolverConfig{MaxDiskUtilization: cfg.MaxDiskUtilization})
	if err != nil {
		return nil, err
	}
	plans := make([]*PlacementPlan, len(reqs))
	for i, req := range reqs {
		plan, err := solveGeoPinnedWithSolver(solver, req, cfg)
		if err != nil {
			return nil, err
		}
		plans[i] = plan
	}
	return plans, nil
}

func solveGeoPinnedWithSolver(solver *PlacementSolver, req GeoPinRequest, cfg GeoPinConfig) (*PlacementPlan, error) {
	pol, err := req.Policy.Normalized()
	if err != nil {
		return nil, err
	}
	reqHome := strings.TrimSpace(req.HomeRegion)
	if reqHome != "" {
		if err := validateLocalityToken("home_region", reqHome); err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidPlacementPolicy, err)
		}
		if len(pol.Regions) > 0 && !containsString(pol.Regions, reqHome) {
			return nil, fmt.Errorf("%w: home region %q not in allowed regions %v", ErrInvalidPlacementPolicy, reqHome, pol.Regions)
		}
		if pol.Mode != PlacementModeRegionalByRow && pol.PrimaryRegion != "" && pol.PrimaryRegion != reqHome {
			return nil, fmt.Errorf("%w: home region %q conflicts with pinned primary_region %q", ErrInvalidPlacementPolicy, reqHome, pol.PrimaryRegion)
		}
	}
	home := reqHome
	if home == "" {
		home = pol.PrimaryRegion
	}
	if home == "" && len(pol.Regions) > 0 {
		home = pol.Regions[0]
	}

	if pol.SurvivalGoal == SurvivalGoalRegion {
		if home == "" {
			return nil, fmt.Errorf("%w: SURVIVE REGION geo-pinning requires a non-empty home region", ErrInvalidPlacementPolicy)
		}
		if len(pol.Regions) > 0 && !containsString(pol.Regions, home) {
			return nil, fmt.Errorf("%w: home region %q not in allowed regions %v", ErrInvalidPlacementPolicy, home, pol.Regions)
		}
		sec := pol.SecondaryRegion
		if sec == "" || sec == home {
			sec, err = pickNearestSecondaryRegion(solver, home, pol.WitnessRegion, pol.Regions, cfg.RegionRTTs)
			if err != nil {
				return nil, err
			}
		}
		wit := pol.WitnessRegion
		if wit == "" || wit == home || wit == sec {
			wit, err = pickGeoWitnessRegion(solver, home, sec, pol.Regions, cfg.RegionRTTs)
			if err != nil {
				return nil, err
			}
		}
		resolved := pol
		resolved.PrimaryRegion = home
		resolved.SecondaryRegion = sec
		resolved.WitnessRegion = wit
		return solver.Solve(PlacementRequest{
			PartitionID: req.PartitionID,
			Policy:      resolved,
			RowRegion:   home,
		})
	}

	resolved := pol
	if (resolved.Mode == PlacementModeRegional || resolved.Mode == PlacementModeGlobal) && home != "" {
		resolved.PrimaryRegion = home
	}
	return solver.Solve(PlacementRequest{
		PartitionID: req.PartitionID,
		Policy:      resolved,
		RowRegion:   home,
	})
}

func pickNearestSecondaryRegion(
	s *PlacementSolver,
	home string,
	excludeWitness string,
	allowed []string,
	rtts RegionRTTMatrix,
) (string, error) {
	bestIdx := -1
	bestRTT := time.Duration(math.MaxInt64)
	bestHasRTT := false
	bestLoad := math.MaxInt

	for i := range s.regions {
		r := &s.regions[i]
		if r.name == home || (excludeWitness != "" && r.name == excludeWitness) {
			continue
		}
		if !s.regionAllowed(r.name, allowed) {
			continue
		}
		if r.voterZoneCount < 2 || s.eligibleComputeZoneCount(r) < 2 {
			continue
		}
		load := 0
		for _, idx := range r.computeNodes {
			load += s.nodes[idx].computeLoad
		}
		rtt, hasRTT := rtts.RTT(home, r.name)
		better := bestIdx < 0
		if !better {
			switch {
			case hasRTT != bestHasRTT:
				better = hasRTT
			case hasRTT && rtt != bestRTT:
				better = rtt < bestRTT
			case load != bestLoad:
				better = load < bestLoad
			default:
				better = r.name < s.regions[bestIdx].name
			}
		}
		if better {
			bestIdx, bestRTT, bestHasRTT, bestLoad = i, rtt, hasRTT, load
		}
	}
	if bestIdx < 0 {
		return "", fmt.Errorf("%w: no healthy compute-capable secondary region with >= 2 zones for home %q", ErrInsufficientRegions, home)
	}
	return s.regions[bestIdx].name, nil
}

func pickGeoWitnessRegion(
	s *PlacementSolver,
	home, secondary string,
	allowed []string,
	rtts RegionRTTMatrix,
) (string, error) {
	bestIdx := -1
	bestRank := -1
	bestRTT := time.Duration(math.MaxInt64)
	bestLoad := math.MaxInt

	for i := range s.regions {
		r := &s.regions[i]
		if r.name == home || r.name == secondary || !s.regionAllowed(r.name, allowed) {
			continue
		}
		if r.voterZoneCount == 0 {
			continue
		}
		rank := 0
		if r.isWitnessOnly {
			rank = 2
		} else if len(r.witnessNodes) > 0 {
			rank = 1
		}
		load := 0
		for _, idx := range r.voterNodes {
			load += s.nodes[idx].voterLoad
		}
		rtt, hasRTT := rtts.RTT(home, r.name)
		if !hasRTT {
			rtt = time.Duration(math.MaxInt64)
		}
		better := bestIdx < 0
		if !better {
			switch {
			case rank != bestRank:
				better = rank > bestRank
			case load != bestLoad:
				better = load < bestLoad
			case rtt != bestRTT:
				better = rtt < bestRTT
			default:
				better = r.name < s.regions[bestIdx].name
			}
		}
		if better {
			bestIdx, bestRank, bestRTT, bestLoad = i, rank, rtt, load
		}
	}
	if bestIdx < 0 {
		return "", fmt.Errorf("%w: no 3rd healthy region available for tie-breaker witness (home=%q secondary=%q)", ErrInsufficientRegions, home, secondary)
	}
	return s.regions[bestIdx].name, nil
}

// PlanGeoPinnedReconcile reconciles an existing geo-pinned partition for:
//  1. Priority-1 outage failover when PrimaryNodeID is dead/unhealthy (or
//     draining), preferring a healthy compute replica in homeRegion first and
//     otherwise the nearest healthy secondary region by cfg.RegionRTTs.
//  2. Clean automatic home-region failback via O(1) ActionTransferLease once
//     homeRegion recovers with healthy voter quorum share and a healthy,
//     caught-up compute replica (respecting cfg.FailbackCooldown).
func PlanGeoPinnedReconcile(
	state *ClusterState,
	part *PartitionDescriptor,
	policy PlacementPolicy,
	homeRegion string,
	now time.Time,
	cfg GeoPinConfig,
) (*PlanAction, error) {
	if state == nil || part == nil {
		return nil, fmt.Errorf("%w: state and partition must be non-nil", ErrInvalidArgument)
	}
	pol, err := policy.Normalized()
	if err != nil {
		return nil, err
	}
	cfg = cfg.withDefaults()
	home := strings.TrimSpace(homeRegion)
	if home == "" {
		home = pol.PrimaryRegion
	}
	if home == "" {
		return nil, fmt.Errorf("%w: homeRegion is required for geo-pinned reconcile", ErrInvalidArgument)
	}
	if part.State != PartitionActive {
		return nil, nil
	}
	if len(part.SafekeeperNodeIDs) == 0 {
		return nil, fmt.Errorf("%w: partition %q has no voting safekeepers", ErrNoCapacity, part.PartitionID)
	}

	quorum := len(part.SafekeeperNodeIDs)/2 + 1
	aliveVoters := 0
	homeHealthyVoters := 0
	homeTotalVoters := 0
	for _, vid := range part.SafekeeperNodeIDs {
		n := state.Nodes[vid]
		if n != nil && n.EffectiveRegion() == home {
			homeTotalVoters++
		}
		if n != nil && n.Health == NodeHealthy && n.Role.SupportsSafekeeper() {
			aliveVoters++
			if n.EffectiveRegion() == home {
				homeHealthyVoters++
			}
		}
	}
	if aliveVoters < quorum {
		return nil, fmt.Errorf("%w: only %d/%d voters alive on %q (need %d)", ErrNoCapacity, aliveVoters, len(part.SafekeeperNodeIDs), part.PartitionID, quorum)
	}

	prim := state.Nodes[part.PrimaryNodeID]
	primHealthy := prim != nil && prim.Health == NodeHealthy && prim.Role.SupportsCompute()
	primDraining := prim != nil && prim.Health == NodeDraining && prim.Role.SupportsCompute()

	// 1. Primary unhealthy or draining -> Priority-1 failover / evacuation,
	//    preferring homeRegion first, then nearest healthy secondary by RTT.
	if !primHealthy {
		colocated := primDraining && len(part.SafekeeperNodeIDs) > 0 && containsString(part.SafekeeperNodeIDs, part.PrimaryNodeID)
		target := pickNearestHealthyGeoCompute(state, part, pol, home, cfg, colocated, primDraining)
		if target == "" {
			return nil, fmt.Errorf("%w: no healthy compute replica available for geo-pinned failover on %q", ErrNoCapacity, part.PartitionID)
		}
		actType := ActionFailoverPrimary
		reason := fmt.Sprintf("geo-pinned failover from %q to nearest healthy region %q (%d/%d voters alive)",
			home, state.Nodes[target].EffectiveRegion(), aliveVoters, len(part.SafekeeperNodeIDs))
		if primDraining {
			actType = ActionTransferLease
			reason = fmt.Sprintf("geo-pinned draining evacuation to %q", state.Nodes[target].EffectiveRegion())
		}
		act := makeABAction(actType, 1, part, part.PrimaryNodeID, target, 0, reason)
		return &act, nil
	}

	// 2. Already leaseheld in homeRegion -> steady state!
	if prim.EffectiveRegion() == home {
		return nil, nil
	}

	// 3. Leaseholder is currently outside homeRegion -> check if homeRegion has
	//    recovered with sufficient healthy local voters and a caught-up compute
	//    replica, and FailbackCooldown has elapsed.
	if !abCooldownElapsed(part.LastMovedAt, now, cfg.FailbackCooldown) {
		return nil, nil
	}
	requiredHomeVoters := homeTotalVoters
	if pol.SurvivalGoal == SurvivalGoalRegion && requiredHomeVoters > 2 {
		requiredHomeVoters = 2
	}
	if requiredHomeVoters == 0 {
		requiredHomeVoters = 1
	}
	if homeHealthyVoters < requiredHomeVoters {
		return nil, nil
	}
	// Require every healthy home voter to be caught up when a catch-up hook is provided.
	if cfg.IsReplicaCaughtUp != nil {
		caughtUpHomeVoters := 0
		for _, vid := range part.SafekeeperNodeIDs {
			n := state.Nodes[vid]
			if n != nil && n.Health == NodeHealthy && n.Role.SupportsSafekeeper() && n.EffectiveRegion() == home && cfg.IsReplicaCaughtUp(part.PartitionID, vid) {
				caughtUpHomeVoters++
			}
		}
		if caughtUpHomeVoters < requiredHomeVoters {
			return nil, nil
		}
	}

	homeTarget := pickBestCaughtUpHomeCompute(state, part, home, cfg)
	if homeTarget == "" {
		return nil, nil
	}
	act := makeABAction(ActionTransferLease, 2, part, part.PrimaryNodeID, homeTarget, 0,
		fmt.Sprintf("geo-pinned home-region failback to %q (%d/%d home voters healthy)", home, homeHealthyVoters, homeTotalVoters))
	return &act, nil
}

func pickNearestHealthyGeoCompute(state *ClusterState, part *PartitionDescriptor, pol PlacementPolicy, home string, cfg GeoPinConfig, requireVoter, requireCaughtUp bool) string {
	var best *NodeInfo
	bestIsHome := false
	bestRTT := time.Duration(math.MaxInt64)
	bestHasRTT := false

	for _, id := range part.ReplicaNodeIDs {
		n := state.Nodes[id]
		if n == nil || n.Health != NodeHealthy || !n.Role.SupportsCompute() || n.DiskUtilization() >= cfg.MaxDiskUtilization {
			continue
		}
		reg := n.EffectiveRegion()
		if pol.WitnessRegion != "" && reg == pol.WitnessRegion {
			continue
		}
		if len(pol.Regions) > 0 && !containsString(pol.Regions, reg) {
			continue
		}
		if requireVoter && !containsString(part.SafekeeperNodeIDs, id) {
			continue
		}
		if requireCaughtUp && cfg.IsReplicaCaughtUp != nil && !cfg.IsReplicaCaughtUp(part.PartitionID, id) {
			continue
		}
		isHome := reg == home
		rtt, hasRTT := cfg.RegionRTTs.RTT(home, reg)
		better := best == nil
		if !better {
			switch {
			case isHome != bestIsHome:
				better = isHome
			case hasRTT != bestHasRTT:
				better = hasRTT
			case hasRTT && rtt != bestRTT:
				better = rtt < bestRTT
			case n.DiskUtilization() != best.DiskUtilization():
				better = n.DiskUtilization() < best.DiskUtilization()
			default:
				better = n.NodeID < best.NodeID
			}
		}
		if better {
			best, bestIsHome, bestRTT, bestHasRTT = n, isHome, rtt, hasRTT
		}
	}
	if best == nil {
		return ""
	}
	return best.NodeID
}

func pickBestCaughtUpHomeCompute(state *ClusterState, part *PartitionDescriptor, home string, cfg GeoPinConfig) string {
	var best *NodeInfo
	bestIsVoter := false
	for _, id := range part.ReplicaNodeIDs {
		n := state.Nodes[id]
		if n == nil || n.Health != NodeHealthy || !n.Role.SupportsCompute() || n.EffectiveRegion() != home {
			continue
		}
		if n.DiskUtilization() >= cfg.MaxDiskUtilization {
			continue
		}
		if cfg.IsReplicaCaughtUp != nil && !cfg.IsReplicaCaughtUp(part.PartitionID, id) {
			continue
		}
		isVoter := containsString(part.SafekeeperNodeIDs, id)
		better := best == nil ||
			(isVoter != bestIsVoter && isVoter) ||
			(isVoter == bestIsVoter && (n.DiskUtilization() < best.DiskUtilization() ||
				(n.DiskUtilization() == best.DiskUtilization() && n.NodeID < best.NodeID)))
		if better {
			best, bestIsVoter = n, isVoter
		}
	}
	if best == nil {
		return ""
	}
	return best.NodeID
}

// FollowWorkloadConfig tunes OriginRegionQPS-driven dynamic leaseholder (and
// optional voter majority) migration for general unpinned REGIONAL tables.
type FollowWorkloadConfig struct {
	DominanceRatio     float64
	SustainedWindow    time.Duration
	MinTotalQPS        float64
	MoveCooldown       time.Duration
	MaxDiskUtilization float64
	AllowVoterShift    bool
}

// DefaultFollowWorkloadConfig returns production defaults for follow-the-workload.
func DefaultFollowWorkloadConfig() FollowWorkloadConfig {
	return FollowWorkloadConfig{
		DominanceRatio:     DefaultFollowWorkloadDominanceRatio,
		SustainedWindow:    DefaultFollowWorkloadWindow,
		MinTotalQPS:        DefaultFollowWorkloadMinQPS,
		MoveCooldown:       defaultAutoBalancerMoveCooldown,
		MaxDiskUtilization: defaultMaxDiskUtilization,
		AllowVoterShift:    true,
	}
}

func (c FollowWorkloadConfig) withDefaults() FollowWorkloadConfig {
	out := c
	if !isFinite(out.DominanceRatio) || out.DominanceRatio <= 0 || out.DominanceRatio > 1.0 {
		out.DominanceRatio = DefaultFollowWorkloadDominanceRatio
	}
	if out.SustainedWindow <= 0 {
		out.SustainedWindow = DefaultFollowWorkloadWindow
	}
	if !isFinite(out.MinTotalQPS) || out.MinTotalQPS <= 0 {
		out.MinTotalQPS = DefaultFollowWorkloadMinQPS
	}
	if out.MoveCooldown <= 0 {
		out.MoveCooldown = defaultAutoBalancerMoveCooldown
	}
	if !isFinite(out.MaxDiskUtilization) || out.MaxDiskUtilization <= 0 || out.MaxDiskUtilization > 1.0 {
		out.MaxDiskUtilization = defaultMaxDiskUtilization
	}
	return out
}

type regionDominanceObs struct {
	region    string
	since     time.Time
	lastSeen  time.Time
	lastRatio float64
}

// FollowWorkloadTracker tracks per-partition sustained OriginRegionQPS
// dominance across reconciliation ticks deterministically (no wall-clock reads).
type FollowWorkloadTracker struct {
	cfg FollowWorkloadConfig
	obs map[string]regionDominanceObs
}

// NewFollowWorkloadTracker constructs a deterministic FollowWorkloadTracker.
func NewFollowWorkloadTracker(cfg FollowWorkloadConfig) *FollowWorkloadTracker {
	return &FollowWorkloadTracker{
		cfg: cfg.withDefaults(),
		obs: make(map[string]regionDominanceObs),
	}
}

// Reset clears any tracked dominance observation for partID.
func (t *FollowWorkloadTracker) Reset(partID string) {
	if t == nil {
		return
	}
	delete(t.obs, partID)
}

// Candidate returns the currently tracked dominant candidate region for partID.
func (t *FollowWorkloadTracker) Candidate(partID string) (string, time.Time, bool) {
	if t == nil {
		return "", time.Time{}, false
	}
	o, ok := t.obs[partID]
	if !ok || o.region == "" {
		return "", time.Time{}, false
	}
	return o.region, o.since, true
}

// PlanFollowTheWorkload inspects M3-1 RangeLoadStats.OriginRegionQPS for part;
// when a single non-"_other" origin region R accounts for >= DominanceRatio
// (default 70%) of traffic continuously for SustainedWindow (default 10m), it
// emits an O(1) ActionTransferLease to region R (or a learner-staged
// ActionMoveReplica to shift voter majority into R when AllowVoterShift is
// permitted by policy), respecting M3-2 MoveCooldown hysteresis.
// Static REGIONAL_BY_ROW policies and explicitly pinned PrimaryRegion policies
// are never overridden.
func PlanFollowTheWorkload(
	state *ClusterState,
	part *PartitionDescriptor,
	policy *PlacementPolicy,
	tracker *FollowWorkloadTracker,
	now time.Time,
	cfg FollowWorkloadConfig,
) (*PlanAction, error) {
	if state == nil || part == nil {
		return nil, fmt.Errorf("%w: state and partition must be non-nil", ErrInvalidArgument)
	}
	cfg = cfg.withDefaults()
	if part.State != PartitionActive {
		return nil, nil
	}

	// Never override static REGIONAL_BY_ROW, GLOBAL (which mandates 3 home
	// voters + 1 learner/follower per remote region), or explicitly pinned PrimaryRegion.
	var allowedRegions []string
	policyAllowsVoterShift := true
	if policy != nil {
		norm, err := policy.Normalized()
		if err != nil {
			return nil, err
		}
		if norm.Mode == PlacementModeRegionalByRow || norm.Mode == PlacementModeGlobal || norm.PrimaryRegion != "" {
			tracker.Reset(part.PartitionID)
			return nil, nil
		}
		allowedRegions = norm.Regions
		if norm.Mode == PlacementModeMultiRegion || norm.SurvivalGoal == SurvivalGoalRegion {
			policyAllowsVoterShift = false
		}
	}

	stats, hasStats := resolvePartitionRangeLoad(state, part)
	if !hasStats || len(stats.OriginRegionQPS) == 0 {
		tracker.Reset(part.PartitionID)
		return nil, nil
	}

	domRegion, domRatio, totalQPS := dominantOriginRegion(stats.OriginRegionQPS)
	if domRegion == "" || totalQPS < cfg.MinTotalQPS || domRatio < cfg.DominanceRatio {
		tracker.Reset(part.PartitionID)
		return nil, nil
	}
	if len(allowedRegions) > 0 && !containsString(allowedRegions, domRegion) {
		tracker.Reset(part.PartitionID)
		return nil, nil
	}

	// Update sustained-window tracker before checking cooldown/actions so brief
	// spikes below SustainedWindow never trigger thrashing.
	if tracker != nil {
		prev, ok := tracker.obs[part.PartitionID]
		if !ok || prev.region != domRegion || prev.since.IsZero() || now.Before(prev.since) {
			tracker.obs[part.PartitionID] = regionDominanceObs{
				region:    domRegion,
				since:     now,
				lastSeen:  now,
				lastRatio: domRatio,
			}
			return nil, nil
		}
		prev.lastSeen = now
		prev.lastRatio = domRatio
		tracker.obs[part.PartitionID] = prev
		if now.Sub(prev.since) < cfg.SustainedWindow {
			return nil, nil
		}
	}

	prim := state.Nodes[part.PrimaryNodeID]
	primInDom := prim != nil && prim.EffectiveRegion() == domRegion
	quorum := len(part.SafekeeperNodeIDs)/2 + 1
	if quorum < 2 {
		quorum = 2
	}
	domVoters := 0
	for _, vid := range part.SafekeeperNodeIDs {
		if n := state.Nodes[vid]; n != nil && n.Health == NodeHealthy && n.EffectiveRegion() == domRegion {
			domVoters++
		}
	}
	// Already fully converged in dominant region -> reset tracker cleanly.
	if primInDom && (!cfg.AllowVoterShift || !policyAllowsVoterShift || domVoters >= quorum) {
		tracker.Reset(part.PartitionID)
		return nil, nil
	}

	// Respect M3-2 hysteresis cooldown.
	if !abCooldownElapsed(part.LastMovedAt, now, cfg.MoveCooldown) {
		return nil, nil
	}

	// 1. If primary is NOT in domRegion and a healthy voting/compute replica
	//    already sits in domRegion, emit O(1) ActionTransferLease immediately.
	if !primInDom {
		colocated := len(part.SafekeeperNodeIDs) > 0 && containsString(part.SafekeeperNodeIDs, part.PrimaryNodeID)
		target := pickFollowLeaseTarget(state, part, domRegion, cfg.MaxDiskUtilization, colocated)
		if target != "" {
			act := makeABAction(ActionTransferLease, 3, part, part.PrimaryNodeID, target, 0,
				fmt.Sprintf("follow-the-workload lease transfer to %q (%.1f%% QPS sustained)", domRegion, domRatio*100))
			return &act, nil
		}
	}

	// 2. If voter shift is permitted and either primary is not yet in domRegion
	//    (no replica in domRegion yet) OR domRegion lacks a voting majority,
	//    emit a learner-staged ActionMoveReplica moving one non-primary replica
	//    from another region into a distinct zone of domRegion.
	if cfg.AllowVoterShift && policyAllowsVoterShift {
		if !primInDom || domVoters < quorum {
			oldID, newID := pickFollowReplicaMove(state, part, domRegion, cfg.MaxDiskUtilization)
			if oldID != "" && newID != "" {
				act := makeABAction(ActionMoveReplica, 3, part, oldID, newID, stats.ApproxSizeBytes,
					fmt.Sprintf("follow-the-workload voter shift into %q (%.1f%% QPS sustained)", domRegion, domRatio*100))
				return &act, nil
			}
		}
	}

	return nil, nil
}

func resolvePartitionRangeLoad(state *ClusterState, part *PartitionDescriptor) (RangeLoadStats, bool) {
	if part.RangeLoad != nil {
		return *part.RangeLoad, true
	}
	if len(state.RangeStats) == 0 {
		return RangeLoadStats{}, false
	}
	var merged RangeLoadStats
	found := false
	ids := make([]uint64, 0, len(state.RangeStats))
	for id := range state.RangeStats {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		rs := state.RangeStats[id]
		if rs.PartitionID != part.PartitionID {
			continue
		}
		if !found {
			merged, found = rs, true
		} else {
			merged, _ = MergeRangeLoadStats(merged, rs)
		}
	}
	return merged, found
}

func dominantOriginRegion(originQPS map[string]float64) (region string, ratio float64, total float64) {
	if len(originQPS) == 0 {
		return "", 0, 0
	}
	keys := make([]string, 0, len(originQPS))
	for r := range originQPS {
		keys = append(keys, r)
	}
	sort.Strings(keys)

	var bestQPS float64
	for _, r := range keys {
		q := originQPS[r]
		if !isFiniteNonNegative(q) || q == 0 {
			continue
		}
		total += q
		if r == OriginRegionOther || strings.TrimSpace(r) == "" {
			continue
		}
		if q > bestQPS || (q == bestQPS && (region == "" || r < region)) {
			region, bestQPS = r, q
		}
	}
	if !isFinite(total) || total <= 0 || region == "" {
		return "", 0, 0
	}
	return region, bestQPS / total, total
}

func pickFollowLeaseTarget(state *ClusterState, part *PartitionDescriptor, targetRegion string, maxDisk float64, colocated bool) string {
	var best *NodeInfo
	for _, id := range part.ReplicaNodeIDs {
		n := state.Nodes[id]
		if n == nil || n.Health != NodeHealthy || !n.Role.SupportsCompute() || n.EffectiveRegion() != targetRegion {
			continue
		}
		if n.DiskUtilization() >= maxDisk {
			continue
		}
		if colocated && !containsString(part.SafekeeperNodeIDs, id) {
			continue
		}
		if best == nil || n.DiskUtilization() < best.DiskUtilization() ||
			(n.DiskUtilization() == best.DiskUtilization() && n.NodeID < best.NodeID) {
			best = n
		}
	}
	if best == nil {
		return ""
	}
	return best.NodeID
}

func pickFollowReplicaMove(state *ClusterState, part *PartitionDescriptor, targetRegion string, maxDisk float64) (oldID, newID string) {
	colocated := len(part.SafekeeperNodeIDs) > 0 && containsString(part.SafekeeperNodeIDs, part.PrimaryNodeID)

	// Pick a non-primary replica outside targetRegion to vacate (restricting to
	// voting members when voters are colocated so non-voter followers are never evicted).
	for _, id := range part.ReplicaNodeIDs {
		if id == part.PrimaryNodeID {
			continue
		}
		if colocated && !containsString(part.SafekeeperNodeIDs, id) {
			continue
		}
		n := state.Nodes[id]
		if n == nil || n.EffectiveRegion() != targetRegion {
			if oldID == "" || id < oldID {
				oldID = id
			}
		}
	}
	if oldID == "" {
		return "", ""
	}

	// Track existing members and target-region zones already occupied.
	existing := make(map[string]bool, 1+len(part.ReplicaNodeIDs)+len(part.SafekeeperNodeIDs))
	usedTargetZones := make(map[string]bool, 3)
	recordMember := func(id string) {
		if id == "" || id == oldID {
			return
		}
		existing[id] = true
		if n := state.Nodes[id]; n != nil && n.EffectiveRegion() == targetRegion {
			if z := n.EffectiveAZ(); z != "" {
				usedTargetZones[z] = true
			}
		}
	}
	recordMember(part.PrimaryNodeID)
	for _, id := range part.ReplicaNodeIDs {
		recordMember(id)
	}
	for _, id := range part.SafekeeperNodeIDs {
		recordMember(id)
	}

	nodeIDs := make([]string, 0, len(state.Nodes))
	for id := range state.Nodes {
		nodeIDs = append(nodeIDs, id)
	}
	sort.Strings(nodeIDs)

	var best *NodeInfo
	for _, id := range nodeIDs {
		n := state.Nodes[id]
		if n == nil || existing[n.NodeID] || n.Health != NodeHealthy || !n.Role.SupportsCompute() {
			continue
		}
		if colocated && !n.Role.SupportsSafekeeper() {
			continue
		}
		if n.CapacityPartitions > 0 && n.ActivePartitions >= n.CapacityPartitions {
			continue
		}
		if n.EffectiveRegion() != targetRegion || n.DiskUtilization() >= maxDisk {
			continue
		}
		if z := n.EffectiveAZ(); z != "" && usedTargetZones[z] {
			continue
		}
		if best == nil || n.DiskUtilization() < best.DiskUtilization() ||
			(n.DiskUtilization() == best.DiskUtilization() && n.NodeID < best.NodeID) {
			best = n
		}
	}
	if best == nil {
		return "", ""
	}
	return oldID, best.NodeID
}

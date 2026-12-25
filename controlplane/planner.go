package controlplane

import (
	"fmt"
	"sort"
	"strings"
	"time"
)

const (
	defaultReplicationFactor  = 3
	defaultWarmStandbyCount   = 2
	defaultMinImbalanceDelta  = 2
	defaultMoveCooldown       = 5 * time.Minute
	defaultMaxMovesPerCycle   = 4
	defaultMaxDiskUtilization = 0.85
	defaultColdIdleThreshold  = 15 * time.Minute
	defaultHotPromoteQPS      = 10.0
)

// PlannerConfig configures the constraint-first placement macro-optimizer.
type PlannerConfig struct {
	// ReplicationFactor is the Safekeeper Raft quorum size for TierHot and
	// TierSelfHosted partitions. Defaults to 3.
	ReplicationFactor int

	// WarmStandbyCount is the target number of warm standby compute replicas for
	// TierHot and TierSelfHosted partitions (TierCold always uses 0).
	// Defaults to 2 when 0; set < 0 to explicitly configure 0 warm standbys.
	WarmStandbyCount int

	// MinImbalanceDelta is the inertia load-difference threshold (in primary
	// partitions) required before an efficiency rebalance move is emitted.
	// Defaults to 2.
	MinImbalanceDelta int

	// MoveCooldown is the per-partition inertia cooldown window enforced on
	// efficiency rebalances and automated tiering transitions (bypassed by
	// Priority 1 safety actions). Defaults to 5m.
	MoveCooldown time.Duration

	// MaxMovesPerCycle bounds total efficiency rebalance moves planned in a
	// single reconciliation cycle. Defaults to 4.
	MaxMovesPerCycle int

	// MaxDiskUtilization is the hard disk-usage ceiling [0,1] for placement and
	// safety eviction. Defaults to 0.85.
	MaxDiskUtilization float64

	// ColdIdleThreshold is the write-inactivity duration after which a TierHot
	// partition is demoted to TierCold. Defaults to 15m.
	ColdIdleThreshold time.Duration

	// HotPromoteQPS is the sustained WriteOpsPerSec threshold at or above which a
	// TierCold partition is promoted to TierHot. Defaults to 10.0.
	HotPromoteQPS float64

	// AutoBalancer optionally configures the Two-Speed Constraint-First
	// Auto-Balancer (Fast 10s leaseholder QPS loop + Slow 60s learner-staged
	// byte/QPS replica loop). When nil, PlanReconcile automatically activates
	// DefaultAutoBalancerConfig() whenever M3-1 RangeLoadStats telemetry is
	// present in ClusterState, and preserves legacy partition-count balancing
	// when RangeLoadStats is absent.
	AutoBalancer *AutoBalancerConfig
}

// DefaultPlannerConfig returns the recommended production PlannerConfig.
func DefaultPlannerConfig() PlannerConfig {
	return PlannerConfig{
		ReplicationFactor:  defaultReplicationFactor,
		WarmStandbyCount:   defaultWarmStandbyCount,
		MinImbalanceDelta:  defaultMinImbalanceDelta,
		MoveCooldown:       defaultMoveCooldown,
		MaxMovesPerCycle:   defaultMaxMovesPerCycle,
		MaxDiskUtilization: defaultMaxDiskUtilization,
		ColdIdleThreshold:  defaultColdIdleThreshold,
		HotPromoteQPS:      defaultHotPromoteQPS,
	}
}

func (c PlannerConfig) withDefaults() PlannerConfig {
	out := c
	if out.ReplicationFactor <= 0 {
		out.ReplicationFactor = defaultReplicationFactor
	}
	if out.WarmStandbyCount == 0 {
		out.WarmStandbyCount = defaultWarmStandbyCount
	}
	if out.MinImbalanceDelta <= 0 {
		out.MinImbalanceDelta = defaultMinImbalanceDelta
	}
	if out.MoveCooldown <= 0 {
		out.MoveCooldown = defaultMoveCooldown
	}
	if out.MaxMovesPerCycle <= 0 {
		out.MaxMovesPerCycle = defaultMaxMovesPerCycle
	}
	if out.MaxDiskUtilization <= 0 || out.MaxDiskUtilization > 1.0 {
		out.MaxDiskUtilization = defaultMaxDiskUtilization
	}
	if out.ColdIdleThreshold <= 0 {
		out.ColdIdleThreshold = defaultColdIdleThreshold
	}
	if out.HotPromoteQPS <= 0 {
		out.HotPromoteQPS = defaultHotPromoteQPS
	}
	if out.AutoBalancer != nil {
		cp := out.AutoBalancer.withDefaults()
		out.AutoBalancer = &cp
	}
	return out
}

func (c PlannerConfig) autoBalancerConfig() AutoBalancerConfig {
	if c.AutoBalancer != nil {
		return c.AutoBalancer.withDefaults()
	}
	ab := DefaultAutoBalancerConfig()
	if c.MaxDiskUtilization > 0 && c.MaxDiskUtilization <= 1.0 {
		ab.MaxDiskUtilization = c.MaxDiskUtilization
	}
	return ab.withDefaults()
}

func (p *Planner) useAutoBalancer(state *ClusterState) bool {
	return p.cfg.AutoBalancer != nil || hasRangeTelemetry(state)
}

// PlanFastLeaseBalance runs the Fast Loop (O(1) leaseholder transfer across
// already-voting healthy replicas) using p's resolved AutoBalancerConfig.
func (p *Planner) PlanFastLeaseBalance(state *ClusterState, now time.Time) []PlannedAction {
	return PlanFastLeaseBalance(state, now, p.cfg.autoBalancerConfig())
}

// PlanSlowReplicaRebalance runs the Slow Loop (learner-staged byte/QPS replica
// rebalance) using p's resolved AutoBalancerConfig.
func (p *Planner) PlanSlowReplicaRebalance(state *ClusterState, now time.Time) []PlannedAction {
	return PlanSlowReplicaRebalance(state, now, p.cfg.autoBalancerConfig())
}

func (c PlannerConfig) warmStandbysForTier(tier Tier) int {
	if tier == TierCold || c.WarmStandbyCount < 0 {
		return 0
	}
	return c.WarmStandbyCount
}

// PlanAction describes a single placement, safety recovery, tier-migration, or
// rebalance action produced by the Planner. Expected source-state metadata
// (PartitionVersion, Epoch, SourcePrimary, SourceNodeID, SourceTier) allows the
// Controller to revalidate preconditions inside CAS prepare and skip stale
// actions cleanly.
type PlanAction struct {
	Type             ActionType `json:"type"`
	Priority         int        `json:"priority"` // 1 = safety, 2 = tiering, 3 = efficiency
	PartitionID      string     `json:"partition_id"`
	PartitionVersion uint64     `json:"partition_version,omitempty"`
	Epoch            uint64     `json:"epoch,omitempty"`
	SourcePrimary    string     `json:"source_primary,omitempty"`
	SourceNodeID     string     `json:"source_node_id,omitempty"`
	SourceTier       Tier       `json:"source_tier,omitempty"`
	OldNodeID        string     `json:"old_node_id,omitempty"`
	NewNodeID        string     `json:"new_node_id,omitempty"`
	TargetTier       Tier       `json:"target_tier,omitempty"`
	SafekeeperIDs    []string   `json:"safekeeper_ids,omitempty"`
	ReplicaIDs       []string   `json:"replica_ids,omitempty"`
	EstimatedBytes   uint64     `json:"estimated_bytes,omitempty"`
	Reason           string     `json:"reason,omitempty"`
}

// Planner is a stateless constraint-first placement macro-optimizer.
type Planner struct {
	cfg PlannerConfig
}

// NewPlanner constructs a Planner with defaults applied for zero-valued fields.
func NewPlanner(cfg PlannerConfig) *Planner {
	return &Planner{cfg: cfg.withDefaults()}
}

// Config returns the resolved PlannerConfig in use by p.
func (p *Planner) Config() PlannerConfig {
	return p.cfg
}

// PlaceNewPartition selects Safekeeper quorum members (for TierHot and
// TierSelfHosted), a Primary compute node, and Warm Standby compute replicas
// satisfying strict safety constraints first (health, role, disk utilization,
// capacity, and 3-AZ anti-affinity whenever >= 3 healthy AZs exist) and load
// balance second.
func (p *Planner) PlaceNewPartition(state *ClusterState, partID string, tier Tier) (*PartitionDescriptor, error) {
	if state == nil {
		return nil, fmt.Errorf("%w: cluster state is nil", ErrInvalidArgument)
	}
	partID = strings.TrimSpace(partID)
	if err := validateSafeID("partition_id", partID); err != nil {
		return nil, err
	}
	if !tier.Valid() {
		return nil, fmt.Errorf("%w: unsupported tier %q", ErrInvalidArgument, tier)
	}

	computeLoad, skLoad := computeEffectiveLoads(state)

	var safekeepers []string
	if tier == TierHot || tier == TierSelfHosted {
		eligibleSK := p.eligibleSafekeeperNodes(state, nil)
		if len(eligibleSK) < p.cfg.ReplicationFactor {
			return nil, fmt.Errorf(
				"%w: need %d healthy safekeeper nodes, found %d",
				ErrNoCapacity, p.cfg.ReplicationFactor, len(eligibleSK),
			)
		}
		pickedSK := selectAntiAffinityNodes(eligibleSK, p.cfg.ReplicationFactor, skLoad, nil)
		safekeepers = nodeIDsOf(pickedSK)
	}

	eligibleCompute := p.eligibleComputeNodes(state, computeLoad, nil)
	if len(eligibleCompute) == 0 {
		return nil, fmt.Errorf("%w: no eligible healthy compute nodes", ErrNoCapacity)
	}

	wantStandbys := p.cfg.warmStandbysForTier(tier)
	totalCompute := 1 + wantStandbys
	if totalCompute > len(eligibleCompute) {
		totalCompute = len(eligibleCompute)
	}

	pickedCompute := selectAntiAffinityNodes(eligibleCompute, totalCompute, computeLoad, nil)
	primaryID := pickedCompute[0].NodeID
	var replicaIDs []string
	if len(pickedCompute) > 1 {
		replicaIDs = nodeIDsOf(pickedCompute[1:])
	}

	return &PartitionDescriptor{
		PartitionID:       partID,
		Tier:              tier,
		Epoch:             1,
		PrimaryNodeID:     primaryID,
		ReplicaNodeIDs:    replicaIDs,
		SafekeeperNodeIDs: safekeepers,
		State:             PartitionActive,
		Version:           1,
	}, nil
}

// SelectPromotionPlacement chooses a 3-AZ Safekeeper quorum and warm standby
// compute replicas for promoting an existing TierCold partition to TierHot.
func (p *Planner) SelectPromotionPlacement(state *ClusterState, part *PartitionDescriptor) (safekeepers []string, replicas []string, err error) {
	if state == nil || part == nil {
		return nil, nil, fmt.Errorf("%w: state and partition must be non-nil", ErrInvalidArgument)
	}
	computeLoad, skLoad := computeEffectiveLoads(state)

	eligibleSK := p.eligibleSafekeeperNodes(state, nil)
	if len(eligibleSK) < p.cfg.ReplicationFactor {
		return nil, nil, fmt.Errorf(
			"%w: need %d healthy safekeeper nodes for hot promotion, found %d",
			ErrNoCapacity, p.cfg.ReplicationFactor, len(eligibleSK),
		)
	}
	safekeepers = nodeIDsOf(selectAntiAffinityNodes(eligibleSK, p.cfg.ReplicationFactor, skLoad, nil))

	wantStandbys := p.cfg.warmStandbysForTier(TierHot)
	if wantStandbys > 0 {
		exclude := map[string]bool{part.PrimaryNodeID: true}
		seedAZs := make(map[string]int)
		if prim, ok := state.Nodes[part.PrimaryNodeID]; ok && prim != nil {
			seedAZs[prim.AZ]++
		}
		eligibleRep := p.eligibleComputeNodes(state, computeLoad, exclude)
		count := wantStandbys
		if count > len(eligibleRep) {
			count = len(eligibleRep)
		}
		if count > 0 {
			replicas = nodeIDsOf(selectAntiAffinityNodes(eligibleRep, count, computeLoad, seedAZs))
		}
	}
	return safekeepers, replicas, nil
}

// VotingSafekeeperIDs returns the partition's voting Safekeeper node IDs,
// excluding any unpromoted non-voting learners listed in learnerIDs.
func VotingSafekeeperIDs(part *PartitionDescriptor, learnerIDs []string) []string {
	if part == nil || len(part.SafekeeperNodeIDs) == 0 {
		return nil
	}
	if len(learnerIDs) == 0 {
		return append([]string(nil), part.SafekeeperNodeIDs...)
	}
	learners := make(map[string]struct{}, len(learnerIDs))
	for _, id := range learnerIDs {
		if id != "" {
			learners[id] = struct{}{}
		}
	}
	out := make([]string, 0, len(part.SafekeeperNodeIDs))
	for _, id := range part.SafekeeperNodeIDs {
		if _, isLearner := learners[id]; isLearner {
			continue
		}
		out = append(out, id)
	}
	return out
}

// CountHealthyVotingSafekeepers counts healthy, non-overloaded voting
// Safekeepers for part, strictly excluding unpromoted learners in learnerIDs.
func (p *Planner) CountHealthyVotingSafekeepers(state *ClusterState, part *PartitionDescriptor, learnerIDs []string) int {
	if state == nil || part == nil {
		return 0
	}
	voters := VotingSafekeeperIDs(part, learnerIDs)
	count := 0
	for _, id := range voters {
		n := state.Nodes[id]
		if n != nil && n.Health == NodeHealthy && n.Role.SupportsSafekeeper() && n.DiskUtilization() < p.cfg.MaxDiskUtilization {
			count++
		}
	}
	return count
}

// PlanReconcile evaluates ClusterState at timestamp now and emits a
// deterministic, priority-ordered list of actions:
//
//  1. Priority 1 (Safety — bypasses inertia): dead primary failover, dead
//     safekeeper replacement, dead/under-replicated warm standby replacement,
//     AZ anti-affinity violation repair, and overloaded disk eviction.
//  2. Priority 2 (Tiering — subject to MoveCooldown): idle Hot->Cold demotion
//     and busy Cold->Hot promotion.
//  3. Priority 3 (Efficiency — strictly subject to MinImbalanceDelta,
//     MoveCooldown, and MaxMovesPerCycle): primary load rebalancing.
func (p *Planner) PlanReconcile(state *ClusterState, now time.Time) []PlanAction {
	return p.PlanReconcileWithLearners(state, now, nil)
}

// PlanReconcileWithLearners behaves identically to PlanReconcile while
// excluding unpromoted non-voting Raft learners (keyed by partition ID) from
// voting-quorum satisfaction counts, health checks, and AZ anti-affinity
// coverage during Priority-1 safety evaluation.
func (p *Planner) PlanReconcileWithLearners(state *ClusterState, now time.Time, learnersByPartition map[string][]string) []PlanAction {
	if state == nil || len(state.Partitions) == 0 || len(state.Nodes) == 0 {
		return nil
	}

	computeLoad, skLoad := computeEffectiveLoads(state)
	primaryLoad := computePrimaryLoads(state)
	partIDs := sortedPartitionIDs(state)
	plannedPart := make(map[string]bool)

	var actions []PlanAction

	healthyComputeAZs := distinctHealthyAZs(state, true, p.cfg.MaxDiskUtilization)
	healthySKAZs := distinctHealthyAZs(state, false, p.cfg.MaxDiskUtilization)

	// -------------------------------------------------------------------------
	// Priority 1: Safety Constraints (ALWAYS bypasses inertia!)
	// -------------------------------------------------------------------------
	for _, partID := range partIDs {
		part := state.Partitions[partID]
		if part == nil || part.State != PartitionActive {
			continue
		}

		// 1a. Dead or missing primary -> immediate failover.
		primNode := state.Nodes[part.PrimaryNodeID]
		if part.PrimaryNodeID == "" || primNode == nil || primNode.Health == NodeDead {
			if targetID, ok := p.pickFailoverPrimary(state, part, computeLoad); ok {
				actions = append(actions, PlanAction{
					Type:             ActionFailoverPrimary,
					Priority:         1,
					PartitionID:      part.PartitionID,
					PartitionVersion: part.Version,
					Epoch:            part.Epoch,
					SourcePrimary:    part.PrimaryNodeID,
					SourceNodeID:     part.PrimaryNodeID,
					SourceTier:       part.Tier,
					OldNodeID:        part.PrimaryNodeID,
					NewNodeID:        targetID,
					Reason:           "primary node is dead or missing",
				})
				plannedPart[part.PartitionID] = true
				if part.PrimaryNodeID != "" && primaryLoad[part.PrimaryNodeID] > 0 {
					primaryLoad[part.PrimaryNodeID]--
				}
				primaryLoad[targetID]++
				computeLoad[targetID]++
				continue
			}
		}

		// 1b. Dead, missing, or under-replicated voting safekeeper quorum
		// (Hot / SelfHosted). Unpromoted learners are excluded from voting
		// quorum counts and AZ coverage.
		if part.Tier == TierHot || part.Tier == TierSelfHosted {
			learnerIDs := learnersByPartition[part.PartitionID]
			votingSKs := VotingSafekeeperIDs(part, learnerIDs)
			if deadSK, ok := findDeadNode(state, votingSKs); ok {
				if newSK, found := p.pickReplacementSafekeeperWithVoters(state, part.SafekeeperNodeIDs, votingSKs, deadSK, skLoad); found {
					actions = append(actions, PlanAction{
						Type:             ActionReplaceSafekeeper,
						Priority:         1,
						PartitionID:      part.PartitionID,
						PartitionVersion: part.Version,
						Epoch:            part.Epoch,
						SourcePrimary:    part.PrimaryNodeID,
						SourceNodeID:     deadSK,
						SourceTier:       part.Tier,
						OldNodeID:        deadSK,
						NewNodeID:        newSK,
						Reason:           "safekeeper node is dead or missing",
					})
					plannedPart[part.PartitionID] = true
					skLoad[newSK]++
					continue
				}
			}

			if len(votingSKs) < p.cfg.ReplicationFactor {
				var unpromotedInList string
				if len(learnerIDs) > 0 {
					learnerSet := make(map[string]struct{}, len(learnerIDs))
					for _, lid := range learnerIDs {
						learnerSet[lid] = struct{}{}
					}
					for _, id := range part.SafekeeperNodeIDs {
						if _, ok := learnerSet[id]; ok {
							unpromotedInList = id
							break
						}
					}
				}
				if newSK, found := p.pickReplacementSafekeeperWithVoters(state, part.SafekeeperNodeIDs, votingSKs, unpromotedInList, skLoad); found {
					actions = append(actions, PlanAction{
						Type:             ActionReplaceSafekeeper,
						Priority:         1,
						PartitionID:      part.PartitionID,
						PartitionVersion: part.Version,
						Epoch:            part.Epoch,
						SourcePrimary:    part.PrimaryNodeID,
						SourceNodeID:     unpromotedInList,
						SourceTier:       part.Tier,
						OldNodeID:        unpromotedInList,
						NewNodeID:        newSK,
						Reason:           "voting safekeeper count below replication factor",
					})
					plannedPart[part.PartitionID] = true
					skLoad[newSK]++
					continue
				}
			}
		}

		// 1c. Dead/missing replica replacement or under-replicated warm standbys.
		if part.Tier == TierHot || part.Tier == TierSelfHosted {
			if deadRep, ok := findDeadNode(state, part.ReplicaNodeIDs); ok {
				if newRep, found := p.pickReplacementReplica(state, part, deadRep, computeLoad); found {
					actions = append(actions, PlanAction{
						Type:             ActionReplaceReplica,
						Priority:         1,
						PartitionID:      part.PartitionID,
						PartitionVersion: part.Version,
						Epoch:            part.Epoch,
						SourcePrimary:    part.PrimaryNodeID,
						SourceNodeID:     deadRep,
						SourceTier:       part.Tier,
						OldNodeID:        deadRep,
						NewNodeID:        newRep,
						Reason:           "warm standby replica is dead or missing",
					})
					plannedPart[part.PartitionID] = true
					computeLoad[newRep]++
					continue
				}
			}

			wantStandbys := p.cfg.warmStandbysForTier(part.Tier)
			if len(part.ReplicaNodeIDs) < wantStandbys {
				if newRep, found := p.pickReplacementReplica(state, part, "", computeLoad); found {
					actions = append(actions, PlanAction{
						Type:             ActionReplaceReplica,
						Priority:         1,
						PartitionID:      part.PartitionID,
						PartitionVersion: part.Version,
						Epoch:            part.Epoch,
						SourcePrimary:    part.PrimaryNodeID,
						SourceTier:       part.Tier,
						NewNodeID:        newRep,
						Reason:           "warm standby count below target",
					})
					plannedPart[part.PartitionID] = true
					computeLoad[newRep]++
					continue
				}
			}
		}
	}

	// -------------------------------------------------------------------------
	// Priority 1b: Draining Evacuation & Overloaded Disk (>= MaxDiskUtilization)
	// Emergency Shed across ALL partitions (strictly after Priority 0 liveness
	// and quorum repair, strictly before AZ repair, tiering, and efficiency!).
	// -------------------------------------------------------------------------
	useAB := p.useAutoBalancer(state)
	draining := hasDrainingNodes(state)
	var abSnap *abSnapshot
	if useAB || draining {
		abCfg := p.cfg.autoBalancerConfig()
		abSnap = buildAutoBalanceSnapshot(state, abCfg, true, plannedPart)
		if draining {
			// Evacuate 100% of leases off draining nodes FIRST (O(1), 0 byte copy).
			actions = append(actions, planFastLeaseBalanceOnSnapshot(abSnap, now, abCfg, plannedPart, learnersByPartition, 1)...)
		}
		// Emergency disk shed (>= MaxDiskUtilization) and draining compute replica
		// evacuation SECOND (learner-staged, bounded hydration).
		actions = append(actions, planSlowReplicaRebalanceOnSnapshot(abSnap, now, abCfg, plannedPart, 1)...)
		// Also evict any disaggregated or remaining voting Safekeeper that is
		// draining or exceeds MaxDiskUtilization.
		for _, partID := range partIDs {
			if plannedPart[partID] {
				continue
			}
			part := state.Partitions[partID]
			if part == nil || part.State != PartitionActive || (part.Tier != TierHot && part.Tier != TierSelfHosted) {
				continue
			}
			votingSKs := VotingSafekeeperIDs(part, learnersByPartition[part.PartitionID])
			var targetSK, reason string
			for _, skID := range votingSKs {
				skNode := state.Nodes[skID]
				if skNode == nil {
					continue
				}
				if skNode.Health == NodeDraining {
					targetSK = skID
					reason = "evacuate safekeeper from draining node"
					break
				}
				if skNode.DiskUtilization() >= abCfg.MaxDiskUtilization {
					targetSK = skID
					reason = fmt.Sprintf("safekeeper disk utilization %.2f >= %.2f", skNode.DiskUtilization(), abCfg.MaxDiskUtilization)
					break
				}
			}
			if targetSK == "" {
				continue
			}
			if newSK, found := p.pickReplacementSafekeeperWithVoters(state, part.SafekeeperNodeIDs, votingSKs, targetSK, skLoad); found {
				actions = append(actions, PlanAction{
					Type:             ActionReplaceSafekeeper,
					Priority:         1,
					PartitionID:      part.PartitionID,
					PartitionVersion: part.Version,
					Epoch:            part.Epoch,
					SourcePrimary:    part.PrimaryNodeID,
					SourceNodeID:     targetSK,
					SourceTier:       part.Tier,
					OldNodeID:        targetSK,
					NewNodeID:        newSK,
					Reason:           reason,
				})
				plannedPart[part.PartitionID] = true
				skLoad[newSK]++
				if skLoad[targetSK] > 0 {
					skLoad[targetSK]--
				}
			}
		}
	} else {
		// Legacy overloaded disk safety eviction (when telemetry and AutoBalancer are absent).
		for _, partID := range partIDs {
			if plannedPart[partID] {
				continue
			}
			part := state.Partitions[partID]
			if part == nil || part.State != PartitionActive {
				continue
			}
			primNode := state.Nodes[part.PrimaryNodeID]
			if primNode != nil && primNode.DiskUtilization() >= p.cfg.MaxDiskUtilization {
				if targetID, ok := p.pickFailoverPrimary(state, part, computeLoad); ok && targetID != part.PrimaryNodeID {
					actions = append(actions, PlanAction{
						Type:             ActionRebalancePrimary,
						Priority:         1,
						PartitionID:      part.PartitionID,
						PartitionVersion: part.Version,
						Epoch:            part.Epoch,
						SourcePrimary:    part.PrimaryNodeID,
						SourceNodeID:     part.PrimaryNodeID,
						SourceTier:       part.Tier,
						OldNodeID:        part.PrimaryNodeID,
						NewNodeID:        targetID,
						Reason:           fmt.Sprintf("primary disk utilization %.2f >= %.2f", primNode.DiskUtilization(), p.cfg.MaxDiskUtilization),
					})
					plannedPart[part.PartitionID] = true
					if primaryLoad[part.PrimaryNodeID] > 0 {
						primaryLoad[part.PrimaryNodeID]--
					}
					primaryLoad[targetID]++
					if !containsString(part.ReplicaNodeIDs, targetID) {
						computeLoad[targetID]++
					}
					continue
				}
			}

			if part.Tier == TierHot || part.Tier == TierSelfHosted {
				votingSKs := VotingSafekeeperIDs(part, learnersByPartition[part.PartitionID])
				if overloadedSK, ok := findOverloadedNode(state, votingSKs, p.cfg.MaxDiskUtilization); ok {
					if newSK, found := p.pickReplacementSafekeeperWithVoters(state, part.SafekeeperNodeIDs, votingSKs, overloadedSK, skLoad); found {
						skNode := state.Nodes[overloadedSK]
						actions = append(actions, PlanAction{
							Type:             ActionReplaceSafekeeper,
							Priority:         1,
							PartitionID:      part.PartitionID,
							PartitionVersion: part.Version,
							Epoch:            part.Epoch,
							SourcePrimary:    part.PrimaryNodeID,
							SourceNodeID:     overloadedSK,
							SourceTier:       part.Tier,
							OldNodeID:        overloadedSK,
							NewNodeID:        newSK,
							Reason:           fmt.Sprintf("safekeeper disk utilization %.2f >= %.2f", skNode.DiskUtilization(), p.cfg.MaxDiskUtilization),
						})
						plannedPart[part.PartitionID] = true
						skLoad[newSK]++
						if skLoad[overloadedSK] > 0 {
							skLoad[overloadedSK]--
						}
						continue
					}
				}

				if overloadedRep, ok := findOverloadedNode(state, part.ReplicaNodeIDs, p.cfg.MaxDiskUtilization); ok {
					if newRep, found := p.pickReplacementReplica(state, part, overloadedRep, computeLoad); found {
						repNode := state.Nodes[overloadedRep]
						actions = append(actions, PlanAction{
							Type:             ActionReplaceReplica,
							Priority:         1,
							PartitionID:      part.PartitionID,
							PartitionVersion: part.Version,
							Epoch:            part.Epoch,
							SourcePrimary:    part.PrimaryNodeID,
							SourceNodeID:     overloadedRep,
							SourceTier:       part.Tier,
							OldNodeID:        overloadedRep,
							NewNodeID:        newRep,
							Reason:           fmt.Sprintf("warm standby disk utilization %.2f >= %.2f", repNode.DiskUtilization(), p.cfg.MaxDiskUtilization),
						})
						plannedPart[part.PartitionID] = true
						computeLoad[newRep]++
						if computeLoad[overloadedRep] > 0 {
							computeLoad[overloadedRep]--
						}
						continue
					}
				}
			}
		}
	}

	// -------------------------------------------------------------------------
	// Priority 1c: AZ anti-affinity constraint violation repair across ALL
	// partitions (Compute & Safekeepers).
	// -------------------------------------------------------------------------
	for _, partID := range partIDs {
		if plannedPart[partID] {
			continue
		}
		part := state.Partitions[partID]
		if part == nil || part.State != PartitionActive || (part.Tier != TierHot && part.Tier != TierSelfHosted) {
			continue
		}
		if len(healthyComputeAZs) >= 2 && len(part.ReplicaNodeIDs) > 0 {
			if oldRep, newRep, ok := p.findComputeAZRepair(state, part, healthyComputeAZs, computeLoad); ok {
				actions = append(actions, PlanAction{
					Type:             ActionReplaceReplica,
					Priority:         1,
					PartitionID:      part.PartitionID,
					PartitionVersion: part.Version,
					Epoch:            part.Epoch,
					SourcePrimary:    part.PrimaryNodeID,
					SourceNodeID:     oldRep,
					SourceTier:       part.Tier,
					OldNodeID:        oldRep,
					NewNodeID:        newRep,
					Reason:           "repair compute AZ anti-affinity constraint violation",
				})
				plannedPart[part.PartitionID] = true
				computeLoad[newRep]++
				if computeLoad[oldRep] > 0 {
					computeLoad[oldRep]--
				}
				if abSnap != nil {
					if idx, ok := abSnap.nodeIdx[newRep]; ok {
						abSnap.nodes[idx].computeLoad++
						abSnap.nodes[idx].inFlightHydr++
					}
					if idx, ok := abSnap.nodeIdx[oldRep]; ok {
						abSnap.nodes[idx].inFlightHydr++
					}
				}
				continue
			}
		}

		votingSKs := VotingSafekeeperIDs(part, learnersByPartition[part.PartitionID])
		if len(healthySKAZs) >= 2 && len(votingSKs) >= 2 {
			if oldSK, newSK, ok := p.findSafekeeperAZRepair(state, part, votingSKs, healthySKAZs, skLoad); ok {
				actions = append(actions, PlanAction{
					Type:             ActionReplaceSafekeeper,
					Priority:         1,
					PartitionID:      part.PartitionID,
					PartitionVersion: part.Version,
					Epoch:            part.Epoch,
					SourcePrimary:    part.PrimaryNodeID,
					SourceNodeID:     oldSK,
					SourceTier:       part.Tier,
					OldNodeID:        oldSK,
					NewNodeID:        newSK,
					Reason:           "repair safekeeper AZ anti-affinity constraint violation",
				})
				plannedPart[part.PartitionID] = true
				skLoad[newSK]++
				if skLoad[oldSK] > 0 {
					skLoad[oldSK]--
				}
				continue
			}
		}
	}

	// -------------------------------------------------------------------------
	// Priority 2: Automated Hot <-> Cold Tiering (respects MoveCooldown)
	// -------------------------------------------------------------------------
	for _, partID := range partIDs {
		if plannedPart[partID] {
			continue
		}
		part := state.Partitions[partID]
		if part == nil || part.State != PartitionActive {
			continue
		}
		if !p.cooldownElapsed(part, now) {
			continue
		}

		switch part.Tier {
		case TierHot:
			if !part.LastWriteAt.IsZero() &&
				now.Sub(part.LastWriteAt) >= p.cfg.ColdIdleThreshold &&
				part.WriteOpsPerSec < p.cfg.HotPromoteQPS {
				actions = append(actions, PlanAction{
					Type:             ActionMigrateTier,
					Priority:         2,
					PartitionID:      part.PartitionID,
					PartitionVersion: part.Version,
					Epoch:            part.Epoch,
					SourcePrimary:    part.PrimaryNodeID,
					SourceNodeID:     part.PrimaryNodeID,
					SourceTier:       part.Tier,
					TargetTier:       TierCold,
					Reason:           fmt.Sprintf("hot partition idle for %s >= %s", now.Sub(part.LastWriteAt).Truncate(time.Second), p.cfg.ColdIdleThreshold),
				})
				plannedPart[partID] = true
			}
		case TierCold:
			if part.WriteOpsPerSec >= p.cfg.HotPromoteQPS {
				sks, reps, err := p.SelectPromotionPlacement(state, part)
				if err == nil {
					actions = append(actions, PlanAction{
						Type:             ActionMigrateTier,
						Priority:         2,
						PartitionID:      part.PartitionID,
						PartitionVersion: part.Version,
						Epoch:            part.Epoch,
						SourcePrimary:    part.PrimaryNodeID,
						SourceNodeID:     part.PrimaryNodeID,
						SourceTier:       part.Tier,
						TargetTier:       TierHot,
						SafekeeperIDs:    sks,
						ReplicaIDs:       reps,
						Reason:           fmt.Sprintf("cold partition write QPS %.2f >= %.2f", part.WriteOpsPerSec, p.cfg.HotPromoteQPS),
					})
					plannedPart[partID] = true
					for _, skID := range sks {
						skLoad[skID]++
					}
					for _, repID := range reps {
						computeLoad[repID]++
					}
				}
			}
		}
	}

	// -------------------------------------------------------------------------
	// Priority 3: Efficiency Rebalancing (STRICTLY subject to Inertia!)
	// -------------------------------------------------------------------------
	if useAB {
		abCfg := p.cfg.autoBalancerConfig()
		// Reuse abSnap mutated by Priority 1b/1c so P3A/P3B honor exact
		// projected hydration slots, snapshot bytes, disk usage, and leases!
		// Priority 3A: Fast Leaseholder QPS Balance (O(1), 0 byte copies).
		actions = append(actions, planFastLeaseBalanceOnSnapshot(abSnap, now, abCfg, plannedPart, learnersByPartition, 3)...)
		// Priority 3B: Slow Byte / QPS Replica Rebalance (learner-staged, bounded hydration).
		actions = append(actions, planSlowReplicaRebalanceOnSnapshot(abSnap, now, abCfg, plannedPart, 3)...)
		return actions
	}

	rebalanceCandidates := p.healthyComputeNodeIDs(state)
	if len(rebalanceCandidates) >= 2 {
		exhaustedSources := make(map[string]bool)
		rebalanceMoves := 0

		for rebalanceMoves < p.cfg.MaxMovesPerCycle && len(actions) < p.cfg.MaxMovesPerCycle {
			// Sort candidate destinations by ascending primary load, then NodeID.
			// Capacity is verified per (partition, destination) below so a standby
			// swap onto an existing replica (which adds 0 hosted partitions) is
			// allowed while moving an unhosted partition onto a full node is blocked.
			dests := append([]string(nil), rebalanceCandidates...)
			sort.Slice(dests, func(i, j int) bool {
				li, lj := primaryLoad[dests[i]], primaryLoad[dests[j]]
				if li != lj {
					return li < lj
				}
				return dests[i] < dests[j]
			})
			minLoad := primaryLoad[dests[0]]

			// Pick the highest-loaded non-exhausted healthy compute node.
			maxNode := ""
			maxLoad := 0
			for _, nid := range rebalanceCandidates {
				if exhaustedSources[nid] {
					continue
				}
				l := primaryLoad[nid]
				if maxNode == "" || l > maxLoad || (l == maxLoad && nid < maxNode) {
					maxNode = nid
					maxLoad = l
				}
			}
			if maxNode == "" || maxLoad-minLoad < p.cfg.MinImbalanceDelta {
				break
			}

			// Pick the lowest-loaded eligible destination and partition on maxNode
			// satisfying capacity, MoveCooldown, MinImbalanceDelta, and AZ safety.
			chosen := ""
			chosenDest := ""
			for _, destID := range dests {
				if destID == maxNode {
					continue
				}
				if maxLoad-primaryLoad[destID] < p.cfg.MinImbalanceDelta {
					break
				}
				destNode := state.Nodes[destID]
				destAtCap := destNode != nil && destNode.CapacityPartitions > 0 && computeLoad[destID] >= destNode.CapacityPartitions
				for _, partID := range partIDs {
					if plannedPart[partID] {
						continue
					}
					part := state.Partitions[partID]
					if part == nil || part.State != PartitionActive || part.PrimaryNodeID != maxNode {
						continue
					}
					if destAtCap && !containsString(part.ReplicaNodeIDs, destID) {
						continue
					}
					if !p.cooldownElapsed(part, now) {
						continue
					}
					if !p.preservesAZSafetyOnMove(state, part, destID, healthyComputeAZs) {
						continue
					}
					chosen = partID
					chosenDest = destID
					break
				}
				if chosen != "" {
					break
				}
			}

			if chosen == "" {
				exhaustedSources[maxNode] = true
				continue
			}

			destLoad := primaryLoad[chosenDest]
			chosenPart := state.Partitions[chosen]
			actions = append(actions, PlanAction{
				Type:             ActionRebalancePrimary,
				Priority:         3,
				PartitionID:      chosen,
				PartitionVersion: chosenPart.Version,
				Epoch:            chosenPart.Epoch,
				SourcePrimary:    chosenPart.PrimaryNodeID,
				SourceNodeID:     maxNode,
				SourceTier:       chosenPart.Tier,
				OldNodeID:        maxNode,
				NewNodeID:        chosenDest,
				Reason:           fmt.Sprintf("rebalance primary load (%d -> %d, delta %d >= %d)", maxLoad, destLoad, maxLoad-destLoad, p.cfg.MinImbalanceDelta),
			})
			plannedPart[chosen] = true
			primaryLoad[maxNode]--
			primaryLoad[chosenDest]++

			// Update projected total hosted compute loads accurately:
			//  - Swapping onto an existing warm standby does NOT increase
			//    chosenDest's hosted compute count.
			//  - Retaining the former primary as a warm standby does NOT decrement
			//    maxNode's hosted compute count.
			destAlreadyHosted := containsString(chosenPart.ReplicaNodeIDs, chosenDest)
			if !destAlreadyHosted {
				computeLoad[chosenDest]++
			}
			oldRetainedAsStandby := false
			if chosenPart.Tier == TierHot || chosenPart.Tier == TierSelfHosted {
				remainingReplicas := len(chosenPart.ReplicaNodeIDs)
				if destAlreadyHosted {
					remainingReplicas--
				}
				if remainingReplicas < p.cfg.warmStandbysForTier(chosenPart.Tier) {
					if oldNode := state.Nodes[maxNode]; oldNode != nil &&
						oldNode.Health == NodeHealthy && oldNode.DiskUtilization() < p.cfg.MaxDiskUtilization {
						oldRetainedAsStandby = true
					}
				}
			}
			if !oldRetainedAsStandby && computeLoad[maxNode] > 0 {
				computeLoad[maxNode]--
			}
			rebalanceMoves++
		}
	}

	return actions
}

func (p *Planner) cooldownElapsed(part *PartitionDescriptor, now time.Time) bool {
	if part.LastMovedAt.IsZero() || now.IsZero() {
		return true
	}
	return now.Sub(part.LastMovedAt) >= p.cfg.MoveCooldown
}

func (p *Planner) eligibleComputeNodes(state *ClusterState, computeLoad map[string]int, exclude map[string]bool) []*NodeInfo {
	var out []*NodeInfo
	for _, n := range state.Nodes {
		if n == nil || exclude[n.NodeID] {
			continue
		}
		if n.Health != NodeHealthy || !n.Role.SupportsCompute() {
			continue
		}
		if n.DiskUtilization() >= p.cfg.MaxDiskUtilization {
			continue
		}
		if n.CapacityPartitions > 0 && computeLoad[n.NodeID] >= n.CapacityPartitions {
			continue
		}
		out = append(out, n)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].NodeID < out[j].NodeID })
	return out
}

func (p *Planner) eligibleSafekeeperNodes(state *ClusterState, exclude map[string]bool) []*NodeInfo {
	var out []*NodeInfo
	for _, n := range state.Nodes {
		if n == nil || exclude[n.NodeID] {
			continue
		}
		if n.Health != NodeHealthy || !n.Role.SupportsSafekeeper() {
			continue
		}
		if n.DiskUtilization() >= p.cfg.MaxDiskUtilization {
			continue
		}
		out = append(out, n)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].NodeID < out[j].NodeID })
	return out
}

func (p *Planner) healthyComputeNodeIDs(state *ClusterState) []string {
	var out []string
	for _, n := range state.Nodes {
		if n == nil || n.Health != NodeHealthy || !n.Role.SupportsCompute() {
			continue
		}
		if n.DiskUtilization() >= p.cfg.MaxDiskUtilization {
			continue
		}
		out = append(out, n.NodeID)
	}
	sort.Strings(out)
	return out
}

func (p *Planner) pickFailoverPrimary(state *ClusterState, part *PartitionDescriptor, computeLoad map[string]int) (string, bool) {
	// First preference: healthiest caught-up warm standby already replicating this
	// partition in a healthy AZ.
	var standbys []*NodeInfo
	for _, repID := range part.ReplicaNodeIDs {
		if repID == part.PrimaryNodeID {
			continue
		}
		n := state.Nodes[repID]
		if n == nil || n.Health != NodeHealthy || !n.Role.SupportsCompute() {
			continue
		}
		if n.DiskUtilization() >= p.cfg.MaxDiskUtilization {
			continue
		}
		standbys = append(standbys, n)
	}
	if len(standbys) > 0 {
		sort.Slice(standbys, func(i, j int) bool {
			li, lj := computeLoad[standbys[i].NodeID], computeLoad[standbys[j].NodeID]
			if li != lj {
				return li < lj
			}
			di, dj := standbys[i].DiskUtilization(), standbys[j].DiskUtilization()
			if di != dj {
				return di < dj
			}
			return standbys[i].NodeID < standbys[j].NodeID
		})
		return standbys[0].NodeID, true
	}

	// Fallback: any eligible healthy compute node (e.g., TierCold or all standbys dead).
	exclude := map[string]bool{}
	if part.PrimaryNodeID != "" {
		exclude[part.PrimaryNodeID] = true
	}
	candidates := p.eligibleComputeNodes(state, computeLoad, exclude)
	if len(candidates) == 0 {
		return "", false
	}
	picked := selectAntiAffinityNodes(candidates, 1, computeLoad, nil)
	return picked[0].NodeID, true
}

func (p *Planner) pickReplacementSafekeeper(state *ClusterState, current []string, replacingID string, skLoad map[string]int) (string, bool) {
	return p.pickReplacementSafekeeperWithVoters(state, current, current, replacingID, skLoad)
}

func (p *Planner) pickReplacementSafekeeperWithVoters(state *ClusterState, currentAll []string, votingSKs []string, replacingID string, skLoad map[string]int) (string, bool) {
	exclude := make(map[string]bool, len(currentAll)+1)
	for _, id := range currentAll {
		exclude[id] = true
	}
	seedAZs := make(map[string]int)
	for _, id := range votingSKs {
		if id == replacingID {
			continue
		}
		if n, ok := state.Nodes[id]; ok && n != nil && n.Health == NodeHealthy && n.DiskUtilization() < p.cfg.MaxDiskUtilization {
			seedAZs[n.AZ]++
		}
	}
	candidates := p.eligibleSafekeeperNodes(state, exclude)
	if len(candidates) == 0 {
		return "", false
	}
	picked := selectAntiAffinityNodes(candidates, 1, skLoad, seedAZs)
	return picked[0].NodeID, true
}

func (p *Planner) pickReplacementReplica(state *ClusterState, part *PartitionDescriptor, replacingID string, computeLoad map[string]int) (string, bool) {
	exclude := make(map[string]bool, len(part.ReplicaNodeIDs)+2)
	seedAZs := make(map[string]int)
	if part.PrimaryNodeID != "" {
		exclude[part.PrimaryNodeID] = true
		if n, ok := state.Nodes[part.PrimaryNodeID]; ok && n != nil && n.Health == NodeHealthy && n.DiskUtilization() < p.cfg.MaxDiskUtilization {
			seedAZs[n.AZ]++
		}
	}
	for _, id := range part.ReplicaNodeIDs {
		exclude[id] = true
		if id == replacingID {
			continue
		}
		if n, ok := state.Nodes[id]; ok && n != nil && n.Health == NodeHealthy && n.DiskUtilization() < p.cfg.MaxDiskUtilization {
			seedAZs[n.AZ]++
		}
	}
	candidates := p.eligibleComputeNodes(state, computeLoad, exclude)
	if len(candidates) == 0 {
		return "", false
	}
	picked := selectAntiAffinityNodes(candidates, 1, computeLoad, seedAZs)
	return picked[0].NodeID, true
}

func (p *Planner) findComputeAZRepair(
	state *ClusterState,
	part *PartitionDescriptor,
	healthyComputeAZs map[string]bool,
	computeLoad map[string]int,
) (oldRepID, newRepID string, ok bool) {
	isHealthyCompute := func(n *NodeInfo) bool {
		return n != nil && n.Health == NodeHealthy && n.Role.SupportsCompute() && n.DiskUtilization() < p.cfg.MaxDiskUtilization
	}

	computeMembers := make([]string, 0, 1+len(part.ReplicaNodeIDs))
	if part.PrimaryNodeID != "" {
		computeMembers = append(computeMembers, part.PrimaryNodeID)
	}
	computeMembers = append(computeMembers, part.ReplicaNodeIDs...)

	azCount := make(map[string]int, len(computeMembers))
	currentHealthyAZs := make(map[string]bool, len(computeMembers))
	exclude := make(map[string]bool, len(computeMembers))
	for _, id := range computeMembers {
		exclude[id] = true
		n := state.Nodes[id]
		if n == nil || n.AZ == "" {
			continue
		}
		azCount[n.AZ]++
		if isHealthyCompute(n) {
			currentHealthyAZs[n.AZ] = true
		}
	}

	groupSize := 1 + len(part.ReplicaNodeIDs)
	desiredAZs := minInt(len(healthyComputeAZs), groupSize)
	if len(currentHealthyAZs) >= desiredAZs {
		return "", "", false
	}

	candidates := p.eligibleComputeNodes(state, computeLoad, exclude)
	if len(candidates) == 0 {
		return "", "", false
	}

	// Find a replica currently placed in a duplicated AZ whose replacement
	// strictly improves healthy non-overloaded compute AZ spread (matching
	// validatePlannedActionLocked).
	for _, repID := range part.ReplicaNodeIDs {
		n := state.Nodes[repID]
		if n == nil || n.AZ == "" || azCount[n.AZ] <= 1 {
			continue
		}
		remainingHealthyAZs := make(map[string]bool, len(computeMembers))
		for _, id := range computeMembers {
			if id == repID {
				continue
			}
			if mn := state.Nodes[id]; mn != nil && mn.AZ != "" && isHealthyCompute(mn) {
				remainingHealthyAZs[mn.AZ] = true
			}
		}
		if len(remainingHealthyAZs)+1 <= len(currentHealthyAZs) {
			continue
		}
		var uncovered []*NodeInfo
		for _, c := range candidates {
			if c.AZ != "" && !remainingHealthyAZs[c.AZ] {
				uncovered = append(uncovered, c)
			}
		}
		if len(uncovered) == 0 {
			continue
		}
		picked := selectAntiAffinityNodes(uncovered, 1, computeLoad, nil)
		return repID, picked[0].NodeID, true
	}
	return "", "", false
}

func (p *Planner) findSafekeeperAZRepair(
	state *ClusterState,
	part *PartitionDescriptor,
	votingSKs []string,
	healthySKAZs map[string]bool,
	skLoad map[string]int,
) (oldSKID, newSKID string, ok bool) {
	isHealthySK := func(n *NodeInfo) bool {
		return n != nil && n.Health == NodeHealthy && n.Role.SupportsSafekeeper() && n.DiskUtilization() < p.cfg.MaxDiskUtilization
	}

	azCount := make(map[string]int, len(votingSKs))
	currentHealthyAZs := make(map[string]bool, len(votingSKs))
	exclude := make(map[string]bool, len(part.SafekeeperNodeIDs))
	for _, skID := range part.SafekeeperNodeIDs {
		exclude[skID] = true
	}
	for _, skID := range votingSKs {
		n := state.Nodes[skID]
		if n == nil || n.AZ == "" {
			continue
		}
		azCount[n.AZ]++
		if isHealthySK(n) {
			currentHealthyAZs[n.AZ] = true
		}
	}

	desiredAZs := minInt(len(healthySKAZs), len(votingSKs))
	if len(currentHealthyAZs) >= desiredAZs {
		return "", "", false
	}

	candidates := p.eligibleSafekeeperNodes(state, exclude)
	if len(candidates) == 0 {
		return "", "", false
	}

	for _, skID := range votingSKs {
		n := state.Nodes[skID]
		if n == nil || n.AZ == "" || azCount[n.AZ] <= 1 {
			continue
		}
		remainingHealthyAZs := make(map[string]bool, len(votingSKs))
		for _, id := range votingSKs {
			if id == skID {
				continue
			}
			if mn := state.Nodes[id]; mn != nil && mn.AZ != "" && isHealthySK(mn) {
				remainingHealthyAZs[mn.AZ] = true
			}
		}
		if len(remainingHealthyAZs)+1 <= len(currentHealthyAZs) {
			continue
		}
		var uncovered []*NodeInfo
		for _, c := range candidates {
			if c.AZ != "" && !remainingHealthyAZs[c.AZ] {
				uncovered = append(uncovered, c)
			}
		}
		if len(uncovered) == 0 {
			continue
		}
		picked := selectAntiAffinityNodes(uncovered, 1, skLoad, nil)
		return skID, picked[0].NodeID, true
	}
	return "", "", false
}

func (p *Planner) preservesAZSafetyOnMove(
	state *ClusterState,
	part *PartitionDescriptor,
	newPrimaryID string,
	healthyComputeAZs map[string]bool,
) bool {
	if len(healthyComputeAZs) < 2 || len(part.ReplicaNodeIDs) == 0 {
		return true
	}
	newPrim := state.Nodes[newPrimaryID]
	if newPrim == nil || newPrim.AZ == "" {
		return false
	}

	// Measure current distinct AZ coverage of the partition's compute group.
	currentAZs := make(map[string]bool)
	if oldPrim, ok := state.Nodes[part.PrimaryNodeID]; ok && oldPrim != nil && oldPrim.AZ != "" {
		currentAZs[oldPrim.AZ] = true
	}
	for _, repID := range part.ReplicaNodeIDs {
		if n, ok := state.Nodes[repID]; ok && n != nil && n.AZ != "" {
			currentAZs[n.AZ] = true
		}
	}

	// Measure complete resulting compute placement: {newPrimary} U resultingReplicas.
	// If newPrimaryID is an existing warm standby and the old primary is healthy
	// and below the disk limit, rebalancing swaps roles and mounts the old primary
	// as a standby.
	resultingAZs := map[string]bool{newPrim.AZ: true}
	resultingNodes := 1
	swappedWithReplica := false
	for _, repID := range part.ReplicaNodeIDs {
		if repID == newPrimaryID {
			swappedWithReplica = true
			continue
		}
		resultingNodes++
		if n, ok := state.Nodes[repID]; ok && n != nil && n.AZ != "" {
			resultingAZs[n.AZ] = true
		}
	}
	if swappedWithReplica && part.PrimaryNodeID != "" && part.PrimaryNodeID != newPrimaryID {
		if oldPrim, ok := state.Nodes[part.PrimaryNodeID]; ok && oldPrim != nil &&
			oldPrim.Health == NodeHealthy && oldPrim.DiskUtilization() < p.cfg.MaxDiskUtilization && oldPrim.AZ != "" {
			resultingNodes++
			resultingAZs[oldPrim.AZ] = true
		}
	}

	// Never degrade attainable distinct AZ coverage (e.g., 3-AZ -> 2-AZ) during
	// efficiency rebalancing.
	attainableAZs := minInt(len(healthyComputeAZs), resultingNodes)
	requiredAZs := attainableAZs
	if len(currentAZs) > 0 && len(currentAZs) < requiredAZs {
		requiredAZs = len(currentAZs)
	}
	return len(resultingAZs) >= requiredAZs
}

// selectAntiAffinityNodes deterministically picks up to count distinct nodes
// from candidates prioritizing:
//  1. Minimum already-used count in candidate.AZ (strict multi-AZ spread)
//  2. Lowest node load
//  3. Lowest disk utilization
//  4. Lexicographically smallest NodeID
func selectAntiAffinityNodes(candidates []*NodeInfo, count int, loads map[string]int, seedAZs map[string]int) []*NodeInfo {
	if count <= 0 || len(candidates) == 0 {
		return nil
	}
	if count > len(candidates) {
		count = len(candidates)
	}

	azUsed := make(map[string]int, len(seedAZs)+count)
	for az, c := range seedAZs {
		azUsed[az] = c
	}

	picked := make([]*NodeInfo, 0, count)
	taken := make(map[string]bool, count)

	for len(picked) < count {
		var best *NodeInfo
		for _, n := range candidates {
			if taken[n.NodeID] {
				continue
			}
			if best == nil || betterPlacementNode(n, best, azUsed, loads) {
				best = n
			}
		}
		if best == nil {
			break
		}
		picked = append(picked, best)
		taken[best.NodeID] = true
		azUsed[best.AZ]++
	}
	return picked
}

func betterPlacementNode(a, b *NodeInfo, azUsed map[string]int, loads map[string]int) bool {
	if azUsed[a.AZ] != azUsed[b.AZ] {
		return azUsed[a.AZ] < azUsed[b.AZ]
	}
	la, lb := loads[a.NodeID], loads[b.NodeID]
	if la != lb {
		return la < lb
	}
	da, db := a.DiskUtilization(), b.DiskUtilization()
	if da != db {
		return da < db
	}
	return a.NodeID < b.NodeID
}

func computeEffectiveLoads(state *ClusterState) (computeLoad map[string]int, skLoad map[string]int) {
	committedCompute := make(map[string]int, len(state.Nodes))
	pendingNewCompute := make(map[string]int, len(state.Nodes))
	computeLoad = make(map[string]int, len(state.Nodes))
	skLoad = make(map[string]int, len(state.Nodes))

	for _, part := range state.Partitions {
		if part == nil {
			continue
		}
		committedSet := make(map[string]struct{}, 1+len(part.ReplicaNodeIDs))
		if part.PrimaryNodeID != "" {
			committedSet[part.PrimaryNodeID] = struct{}{}
		}
		for _, repID := range part.ReplicaNodeIDs {
			if repID != "" {
				committedSet[repID] = struct{}{}
			}
		}

		skSet := make(map[string]struct{}, len(part.SafekeeperNodeIDs)+len(part.TargetSafekeeperIDs)+1)
		for _, skID := range part.SafekeeperNodeIDs {
			if skID != "" {
				skSet[skID] = struct{}{}
			}
		}

		// Count newly prepared migration destination slots (NOT already in
		// committed PrimaryNodeID/ReplicaNodeIDs) separately so reservations add on
		// top of max(committed, ReportedActivePartitions) against CapacityPartitions.
		pendingNewSet := make(map[string]struct{})
		if part.State == PartitionMigrating {
			for _, repID := range part.TargetReplicaIDs {
				if repID != "" {
					if _, already := committedSet[repID]; !already {
						pendingNewSet[repID] = struct{}{}
					}
				}
			}
			for _, skID := range part.TargetSafekeeperIDs {
				if skID != "" {
					skSet[skID] = struct{}{}
				}
			}
			if part.PendingNewNodeID != "" {
				switch part.PendingAction {
				case ActionReplaceSafekeeper:
					skSet[part.PendingNewNodeID] = struct{}{}
				case ActionMoveReplica:
					if _, already := committedSet[part.PendingNewNodeID]; !already {
						pendingNewSet[part.PendingNewNodeID] = struct{}{}
					}
					if containsString(part.SafekeeperNodeIDs, part.PendingOldNodeID) {
						if n := state.Nodes[part.PendingNewNodeID]; n != nil && n.Role.SupportsSafekeeper() {
							skSet[part.PendingNewNodeID] = struct{}{}
						}
					}
				default:
					if _, already := committedSet[part.PendingNewNodeID]; !already {
						pendingNewSet[part.PendingNewNodeID] = struct{}{}
					}
				}
			}
		}

		for id := range committedSet {
			committedCompute[id]++
		}
		for id := range pendingNewSet {
			pendingNewCompute[id]++
		}
		for id := range skSet {
			skLoad[id]++
		}
	}

	for id, c := range committedCompute {
		computeLoad[id] = c
	}
	for id, n := range state.Nodes {
		if n == nil {
			continue
		}
		committed := committedCompute[id]
		base := committed
		if n.ActivePartitions > base {
			base = n.ActivePartitions
		}
		reportedAdjusted := n.ReportedActivePartitions
		if delta := committed - n.ReportedBaselineActivePartitions; delta > 0 {
			reportedAdjusted += delta
		}
		if reportedAdjusted > base {
			base = reportedAdjusted
		}
		computeLoad[id] = base
	}
	for id, pending := range pendingNewCompute {
		computeLoad[id] += pending
	}
	return computeLoad, skLoad
}

func computePrimaryLoads(state *ClusterState) map[string]int {
	loads := make(map[string]int, len(state.Nodes))
	for _, part := range state.Partitions {
		if part == nil || part.PrimaryNodeID == "" {
			continue
		}
		loads[part.PrimaryNodeID]++
	}
	return loads
}

func distinctHealthyAZs(state *ClusterState, compute bool, maxDisk float64) map[string]bool {
	azs := make(map[string]bool)
	for _, n := range state.Nodes {
		if n == nil || n.Health != NodeHealthy || n.DiskUtilization() >= maxDisk {
			continue
		}
		if compute && !n.Role.SupportsCompute() {
			continue
		}
		if !compute && !n.Role.SupportsSafekeeper() {
			continue
		}
		if n.AZ != "" {
			azs[n.AZ] = true
		}
	}
	return azs
}

func findDeadNode(state *ClusterState, ids []string) (string, bool) {
	for _, id := range ids {
		n, ok := state.Nodes[id]
		if !ok || n == nil || n.Health == NodeDead {
			return id, true
		}
	}
	return "", false
}

func findOverloadedNode(state *ClusterState, ids []string, maxDisk float64) (string, bool) {
	for _, id := range ids {
		if n := state.Nodes[id]; n != nil && n.DiskUtilization() >= maxDisk {
			return id, true
		}
	}
	return "", false
}

func sortedPartitionIDs(state *ClusterState) []string {
	ids := make([]string, 0, len(state.Partitions))
	for id := range state.Partitions {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

func nodeIDsOf(nodes []*NodeInfo) []string {
	out := make([]string, len(nodes))
	for i, n := range nodes {
		out[i] = n.NodeID
	}
	return out
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

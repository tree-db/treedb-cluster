package controlplane_test

import (
	"errors"
	"testing"
	"time"

	"github.com/tree-db/treedb-distributed/controlplane"
)

func make3AZClusterState(now time.Time) *controlplane.ClusterState {
	st := controlplane.NewClusterState()
	nodes := []controlplane.NodeInfo{
		{NodeID: "n-a1", AZ: "az-a", Addr: "10.0.1.1:7000", SafekeeperAddr: "10.0.1.1:7100", Role: controlplane.NodeRoleCombined, CapacityPartitions: 100, DiskUsedBytes: 10, DiskCapacityBytes: 100, LastHeartbeat: now, Health: controlplane.NodeHealthy},
		{NodeID: "n-a2", AZ: "az-a", Addr: "10.0.1.2:7000", SafekeeperAddr: "10.0.1.2:7100", Role: controlplane.NodeRoleCombined, CapacityPartitions: 100, DiskUsedBytes: 10, DiskCapacityBytes: 100, LastHeartbeat: now, Health: controlplane.NodeHealthy},
		{NodeID: "n-b1", AZ: "az-b", Addr: "10.0.2.1:7000", SafekeeperAddr: "10.0.2.1:7100", Role: controlplane.NodeRoleCombined, CapacityPartitions: 100, DiskUsedBytes: 10, DiskCapacityBytes: 100, LastHeartbeat: now, Health: controlplane.NodeHealthy},
		{NodeID: "n-b2", AZ: "az-b", Addr: "10.0.2.2:7000", SafekeeperAddr: "10.0.2.2:7100", Role: controlplane.NodeRoleCombined, CapacityPartitions: 100, DiskUsedBytes: 10, DiskCapacityBytes: 100, LastHeartbeat: now, Health: controlplane.NodeHealthy},
		{NodeID: "n-c1", AZ: "az-c", Addr: "10.0.3.1:7000", SafekeeperAddr: "10.0.3.1:7100", Role: controlplane.NodeRoleCombined, CapacityPartitions: 100, DiskUsedBytes: 10, DiskCapacityBytes: 100, LastHeartbeat: now, Health: controlplane.NodeHealthy},
		{NodeID: "n-c2", AZ: "az-c", Addr: "10.0.3.2:7000", SafekeeperAddr: "10.0.3.2:7100", Role: controlplane.NodeRoleCombined, CapacityPartitions: 100, DiskUsedBytes: 10, DiskCapacityBytes: 100, LastHeartbeat: now, Health: controlplane.NodeHealthy},
	}
	for _, n := range nodes {
		cp := n
		st.Nodes[n.NodeID] = &cp
	}
	return st
}

func TestPlanner_PlaceNewPartition_Strict3AZAntiAffinityAndLoadBalance(t *testing.T) {
	now := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	st := make3AZClusterState(now)
	// Make n-a1, n-b1, n-c1 busier than n-a2, n-b2, n-c2 so the planner must pick
	// the least-loaded node in each of the 3 distinct AZs.
	st.Nodes["n-a1"].ActivePartitions = 5
	st.Nodes["n-b1"].ActivePartitions = 4
	st.Nodes["n-c1"].ActivePartitions = 3

	planner := controlplane.NewPlanner(controlplane.DefaultPlannerConfig())

	desc, err := planner.PlaceNewPartition(st, "p-hot-1", controlplane.TierHot)
	if err != nil {
		t.Fatalf("PlaceNewPartition Hot: %v", err)
	}
	if len(desc.SafekeeperNodeIDs) != 3 {
		t.Fatalf("expected 3 safekeepers, got %v", desc.SafekeeperNodeIDs)
	}
	if len(desc.ReplicaNodeIDs) != 2 {
		t.Fatalf("expected 2 warm standbys, got %v", desc.ReplicaNodeIDs)
	}

	// Verify strict 3-AZ spread for compute (primary + 2 standbys).
	computeAZs := map[string]bool{st.Nodes[desc.PrimaryNodeID].AZ: true}
	for _, repID := range desc.ReplicaNodeIDs {
		computeAZs[st.Nodes[repID].AZ] = true
	}
	if len(computeAZs) != 3 {
		t.Fatalf("expected compute placement across 3 distinct AZs, got primary=%s replicas=%v (AZs=%v)",
			desc.PrimaryNodeID, desc.ReplicaNodeIDs, computeAZs)
	}

	// Verify lowest-load node picked within each AZ.
	wantCompute := map[string]bool{"n-a2": true, "n-b2": true, "n-c2": true}
	if !wantCompute[desc.PrimaryNodeID] {
		t.Fatalf("expected lowest-load primary in {n-a2,n-b2,n-c2}, got %s", desc.PrimaryNodeID)
	}
	for _, repID := range desc.ReplicaNodeIDs {
		if !wantCompute[repID] {
			t.Fatalf("expected lowest-load replica in {n-a2,n-b2,n-c2}, got %s", repID)
		}
	}

	// Verify strict 3-AZ spread for safekeepers.
	skAZs := make(map[string]bool)
	for _, skID := range desc.SafekeeperNodeIDs {
		skAZs[st.Nodes[skID].AZ] = true
	}
	if len(skAZs) != 3 {
		t.Fatalf("expected safekeepers across 3 distinct AZs, got %v (AZs=%v)", desc.SafekeeperNodeIDs, skAZs)
	}

	// Cold partition gets 1 primary, 0 standbys, 0 safekeepers.
	coldDesc, err := planner.PlaceNewPartition(st, "p-cold-1", controlplane.TierCold)
	if err != nil {
		t.Fatalf("PlaceNewPartition Cold: %v", err)
	}
	if coldDesc.PrimaryNodeID == "" || len(coldDesc.ReplicaNodeIDs) != 0 || len(coldDesc.SafekeeperNodeIDs) != 0 {
		t.Fatalf("unexpected cold placement: %+v", coldDesc)
	}
}

func TestPlanner_PlaceNewPartition_RespectsDiskAndHealthConstraints(t *testing.T) {
	now := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	st := controlplane.NewClusterState()
	st.Nodes["n1"] = &controlplane.NodeInfo{NodeID: "n1", AZ: "az-a", Role: controlplane.NodeRoleCombined, DiskUsedBytes: 90, DiskCapacityBytes: 100, Health: controlplane.NodeHealthy, LastHeartbeat: now}
	st.Nodes["n2"] = &controlplane.NodeInfo{NodeID: "n2", AZ: "az-b", Role: controlplane.NodeRoleCombined, DiskUsedBytes: 10, DiskCapacityBytes: 100, Health: controlplane.NodeDead, LastHeartbeat: now}
	st.Nodes["n3"] = &controlplane.NodeInfo{NodeID: "n3", AZ: "az-c", Role: controlplane.NodeRoleCombined, DiskUsedBytes: 10, DiskCapacityBytes: 100, Health: controlplane.NodeSuspect, LastHeartbeat: now}

	planner := controlplane.NewPlanner(controlplane.DefaultPlannerConfig())
	if _, err := planner.PlaceNewPartition(st, "p1", controlplane.TierCold); !errors.Is(err, controlplane.ErrNoCapacity) {
		t.Fatalf("expected ErrNoCapacity when all nodes violate health/disk constraints, got %v", err)
	}
}

func TestPlanner_SafetyOverEfficiency_DeadPrimaryBypassesInertia(t *testing.T) {
	now := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	st := make3AZClusterState(now)
	st.Nodes["n-a1"].Health = controlplane.NodeDead

	// Partition was moved only 5 seconds ago (well inside 5m MoveCooldown!).
	// Safety failover MUST bypass MoveCooldown and immediately promote a healthy warm standby.
	st.Partitions["p1"] = &controlplane.PartitionDescriptor{
		PartitionID:       "p1",
		Tier:              controlplane.TierHot,
		Epoch:             2,
		PrimaryNodeID:     "n-a1",
		ReplicaNodeIDs:    []string{"n-b1", "n-c1"},
		SafekeeperNodeIDs: []string{"n-a2", "n-b2", "n-c2"},
		State:             controlplane.PartitionActive,
		LastMovedAt:       now.Add(-5 * time.Second),
		LastWriteAt:       now,
	}

	planner := controlplane.NewPlanner(controlplane.DefaultPlannerConfig())
	actions := planner.PlanReconcile(st, now)
	if len(actions) != 1 {
		t.Fatalf("expected 1 failover action, got %+v", actions)
	}
	act := actions[0]
	if act.Type != controlplane.ActionFailoverPrimary || act.Priority != 1 {
		t.Fatalf("expected Priority 1 ActionFailoverPrimary, got %+v", act)
	}
	if act.OldNodeID != "n-a1" || (act.NewNodeID != "n-b1" && act.NewNodeID != "n-c1") {
		t.Fatalf("expected failover from n-a1 to warm standby n-b1 or n-c1, got %+v", act)
	}
}

func TestPlanner_SafetyRepairsAZConstraintViolation(t *testing.T) {
	now := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	st := make3AZClusterState(now)
	// Colocate primary + replica both in az-a while az-c is uncovered!
	st.Partitions["p-az"] = &controlplane.PartitionDescriptor{
		PartitionID:       "p-az",
		Tier:              controlplane.TierHot,
		Epoch:             1,
		PrimaryNodeID:     "n-a1",
		ReplicaNodeIDs:    []string{"n-a2", "n-b1"},
		SafekeeperNodeIDs: []string{"n-a1", "n-b1", "n-c1"},
		State:             controlplane.PartitionActive,
		LastMovedAt:       now.Add(-1 * time.Second), // inside cooldown -> safety bypasses!
		LastWriteAt:       now,
	}

	planner := controlplane.NewPlanner(controlplane.DefaultPlannerConfig())
	actions := planner.PlanReconcile(st, now)
	if len(actions) != 1 {
		t.Fatalf("expected 1 AZ repair action, got %+v", actions)
	}
	act := actions[0]
	if act.Type != controlplane.ActionReplaceReplica || act.Priority != 1 {
		t.Fatalf("expected Priority 1 ActionReplaceReplica, got %+v", act)
	}
	if act.OldNodeID != "n-a2" || st.Nodes[act.NewNodeID].AZ != "az-c" {
		t.Fatalf("expected replacing duplicate az-a replica n-a2 with az-c node, got %+v", act)
	}
}

func TestPlanner_InertiaAntiThrashing(t *testing.T) {
	now := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	cfg := controlplane.DefaultPlannerConfig()
	cfg.MinImbalanceDelta = 2
	cfg.MoveCooldown = 5 * time.Minute
	cfg.MaxMovesPerCycle = 2
	planner := controlplane.NewPlanner(cfg)

	t.Run("BelowMinImbalanceDeltaEmitsZeroMoves", func(t *testing.T) {
		st := controlplane.NewClusterState()
		st.Nodes["n1"] = &controlplane.NodeInfo{NodeID: "n1", AZ: "az-a", Role: controlplane.NodeRoleCompute, Health: controlplane.NodeHealthy, LastHeartbeat: now}
		st.Nodes["n2"] = &controlplane.NodeInfo{NodeID: "n2", AZ: "az-b", Role: controlplane.NodeRoleCompute, Health: controlplane.NodeHealthy, LastHeartbeat: now}
		// n1 has 2 primaries, n2 has 1 primary -> delta = 1 < MinImbalanceDelta (2).
		st.Partitions["p1"] = &controlplane.PartitionDescriptor{PartitionID: "p1", Tier: controlplane.TierCold, PrimaryNodeID: "n1", State: controlplane.PartitionActive, LastMovedAt: now.Add(-10 * time.Minute)}
		st.Partitions["p2"] = &controlplane.PartitionDescriptor{PartitionID: "p2", Tier: controlplane.TierCold, PrimaryNodeID: "n1", State: controlplane.PartitionActive, LastMovedAt: now.Add(-10 * time.Minute)}
		st.Partitions["p3"] = &controlplane.PartitionDescriptor{PartitionID: "p3", Tier: controlplane.TierCold, PrimaryNodeID: "n2", State: controlplane.PartitionActive, LastMovedAt: now.Add(-10 * time.Minute)}

		if actions := planner.PlanReconcile(st, now); len(actions) != 0 {
			t.Fatalf("expected 0 rebalance moves when delta < MinImbalanceDelta, got %+v", actions)
		}
	})

	t.Run("WithinCooldownEmitsZeroMoves", func(t *testing.T) {
		st := controlplane.NewClusterState()
		st.Nodes["n1"] = &controlplane.NodeInfo{NodeID: "n1", AZ: "az-a", Role: controlplane.NodeRoleCompute, Health: controlplane.NodeHealthy, LastHeartbeat: now}
		st.Nodes["n2"] = &controlplane.NodeInfo{NodeID: "n2", AZ: "az-b", Role: controlplane.NodeRoleCompute, Health: controlplane.NodeHealthy, LastHeartbeat: now}
		// Delta is 5 >= 2, but all partitions moved 2 minutes ago (< 5m cooldown).
		for _, id := range []string{"p1", "p2", "p3", "p4", "p5"} {
			st.Partitions[id] = &controlplane.PartitionDescriptor{
				PartitionID:   id,
				Tier:          controlplane.TierCold,
				PrimaryNodeID: "n1",
				State:         controlplane.PartitionActive,
				LastMovedAt:   now.Add(-2 * time.Minute),
			}
		}

		if actions := planner.PlanReconcile(st, now); len(actions) != 0 {
			t.Fatalf("expected 0 rebalance moves within MoveCooldown, got %+v", actions)
		}
	})

	t.Run("AfterCooldownRebalancesBoundedByMaxMovesPerCycle", func(t *testing.T) {
		st := controlplane.NewClusterState()
		st.Nodes["n1"] = &controlplane.NodeInfo{NodeID: "n1", AZ: "az-a", Role: controlplane.NodeRoleCompute, Health: controlplane.NodeHealthy, LastHeartbeat: now}
		st.Nodes["n2"] = &controlplane.NodeInfo{NodeID: "n2", AZ: "az-b", Role: controlplane.NodeRoleCompute, Health: controlplane.NodeHealthy, LastHeartbeat: now}
		// 8 partitions on n1, 0 on n2, all past cooldown -> bounded to MaxMovesPerCycle=2!
		for _, id := range []string{"p1", "p2", "p3", "p4", "p5", "p6", "p7", "p8"} {
			st.Partitions[id] = &controlplane.PartitionDescriptor{
				PartitionID:   id,
				Tier:          controlplane.TierCold,
				PrimaryNodeID: "n1",
				State:         controlplane.PartitionActive,
				LastMovedAt:   now.Add(-10 * time.Minute),
			}
		}

		actions := planner.PlanReconcile(st, now)
		if len(actions) != cfg.MaxMovesPerCycle {
			t.Fatalf("expected %d rebalance moves bounded by MaxMovesPerCycle, got %d (%+v)", cfg.MaxMovesPerCycle, len(actions), actions)
		}
		for _, act := range actions {
			if act.Type != controlplane.ActionRebalancePrimary || act.Priority != 3 || act.OldNodeID != "n1" || act.NewNodeID != "n2" {
				t.Fatalf("unexpected rebalance action: %+v", act)
			}
		}
	})
}

func TestPlanner_TieringPolicies(t *testing.T) {
	now := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	st := make3AZClusterState(now)
	cfg := controlplane.DefaultPlannerConfig()
	cfg.ColdIdleThreshold = 15 * time.Minute
	cfg.HotPromoteQPS = 10.0
	cfg.MoveCooldown = 5 * time.Minute
	planner := controlplane.NewPlanner(cfg)

	// Idle Hot partition -> demote to Cold.
	st.Partitions["p-idle-hot"] = &controlplane.PartitionDescriptor{
		PartitionID:       "p-idle-hot",
		Tier:              controlplane.TierHot,
		Epoch:             1,
		PrimaryNodeID:     "n-a1",
		ReplicaNodeIDs:    []string{"n-b1", "n-c1"},
		SafekeeperNodeIDs: []string{"n-a2", "n-b2", "n-c2"},
		State:             controlplane.PartitionActive,
		LastMovedAt:       now.Add(-30 * time.Minute),
		LastWriteAt:       now.Add(-20 * time.Minute),
		WriteOpsPerSec:    0.1,
	}

	// Busy Cold partition -> promote to Hot.
	st.Partitions["p-busy-cold"] = &controlplane.PartitionDescriptor{
		PartitionID:    "p-busy-cold",
		Tier:           controlplane.TierCold,
		Epoch:          2,
		PrimaryNodeID:  "n-b2",
		State:          controlplane.PartitionActive,
		LastMovedAt:    now.Add(-10 * time.Minute),
		LastWriteAt:    now.Add(-1 * time.Second),
		WriteOpsPerSec: 25.0,
	}

	// Busy Cold partition still inside MoveCooldown -> MUST NOT flap yet.
	st.Partitions["p-cooldown-cold"] = &controlplane.PartitionDescriptor{
		PartitionID:    "p-cooldown-cold",
		Tier:           controlplane.TierCold,
		Epoch:          2,
		PrimaryNodeID:  "n-c2",
		State:          controlplane.PartitionActive,
		LastMovedAt:    now.Add(-1 * time.Minute),
		LastWriteAt:    now,
		WriteOpsPerSec: 50.0,
	}

	actions := planner.PlanReconcile(st, now)
	byPart := make(map[string]controlplane.PlanAction, len(actions))
	for _, a := range actions {
		byPart[a.PartitionID] = a
	}

	if act, ok := byPart["p-idle-hot"]; !ok || act.Type != controlplane.ActionMigrateTier || act.TargetTier != controlplane.TierCold {
		t.Fatalf("expected p-idle-hot -> TierCold migration, got %+v (all=%+v)", act, actions)
	}
	if act, ok := byPart["p-busy-cold"]; !ok || act.Type != controlplane.ActionMigrateTier || act.TargetTier != controlplane.TierHot || len(act.SafekeeperIDs) != 3 {
		t.Fatalf("expected p-busy-cold -> TierHot migration with 3 safekeepers, got %+v (all=%+v)", act, actions)
	}
	if act, ok := byPart["p-cooldown-cold"]; ok {
		t.Fatalf("expected p-cooldown-cold to respect MoveCooldown, got %+v", act)
	}
}

func TestPlanner_RebalancePreserves3AZCoverage(t *testing.T) {
	now := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	cfg := controlplane.DefaultPlannerConfig()
	cfg.MinImbalanceDelta = 2
	cfg.MoveCooldown = 5 * time.Minute
	cfg.MaxMovesPerCycle = 4
	planner := controlplane.NewPlanner(cfg)

	t.Run("NeverDegrades3AZTo2AZ", func(t *testing.T) {
		st := controlplane.NewClusterState()
		// 3 AZs: n-a1 (az-a) holds 4 Hot partitions whose replicas are on n-b1 (az-b)
		// and n-c1 (az-c). n-b2 (az-b) and n-c2 (az-c) have 0 primaries, while n-b1
		// and n-c1 are already loaded at 3 primaries each so only n-b2/n-c2 qualify
		// as low-load destinations — moving onto n-b2 or n-c2 would collapse
		// {az-a, az-b, az-c} to 2 AZs and MUST be rejected.
		st.Nodes["n-a1"] = &controlplane.NodeInfo{NodeID: "n-a1", AZ: "az-a", Role: controlplane.NodeRoleCombined, Health: controlplane.NodeHealthy, LastHeartbeat: now}
		st.Nodes["n-b1"] = &controlplane.NodeInfo{NodeID: "n-b1", AZ: "az-b", Role: controlplane.NodeRoleCombined, Health: controlplane.NodeHealthy, LastHeartbeat: now}
		st.Nodes["n-b2"] = &controlplane.NodeInfo{NodeID: "n-b2", AZ: "az-b", Role: controlplane.NodeRoleCombined, Health: controlplane.NodeHealthy, LastHeartbeat: now}
		st.Nodes["n-c1"] = &controlplane.NodeInfo{NodeID: "n-c1", AZ: "az-c", Role: controlplane.NodeRoleCombined, Health: controlplane.NodeHealthy, LastHeartbeat: now}
		st.Nodes["n-c2"] = &controlplane.NodeInfo{NodeID: "n-c2", AZ: "az-c", Role: controlplane.NodeRoleCombined, Health: controlplane.NodeHealthy, LastHeartbeat: now}

		for _, id := range []string{"p1", "p2", "p3", "p4"} {
			st.Partitions[id] = &controlplane.PartitionDescriptor{
				PartitionID:       id,
				Tier:              controlplane.TierHot,
				Epoch:             1,
				PrimaryNodeID:     "n-a1",
				ReplicaNodeIDs:    []string{"n-b1", "n-c1"},
				SafekeeperNodeIDs: []string{"n-a1", "n-b1", "n-c1"},
				State:             controlplane.PartitionActive,
				LastMovedAt:       now.Add(-20 * time.Minute),
				LastWriteAt:       now,
			}
		}
		// Give n-b1 and n-c1 enough cold partitions (in cooldown) so their primary
		// load equals n-a1 and only n-b2 / n-c2 have delta >= 2.
		for _, spec := range [][2]string{
			{"cb1", "n-b1"}, {"cb2", "n-b1"}, {"cb3", "n-b1"}, {"cb4", "n-b1"},
			{"cc1", "n-c1"}, {"cc2", "n-c1"}, {"cc3", "n-c1"}, {"cc4", "n-c1"},
		} {
			st.Partitions[spec[0]] = &controlplane.PartitionDescriptor{
				PartitionID:   spec[0],
				Tier:          controlplane.TierCold,
				Epoch:         1,
				PrimaryNodeID: spec[1],
				State:         controlplane.PartitionActive,
				LastMovedAt:   now.Add(-1 * time.Minute), // within cooldown
				LastWriteAt:   now,
			}
		}

		actions := planner.PlanReconcile(st, now)
		for _, act := range actions {
			if act.Type == controlplane.ActionRebalancePrimary && (act.NewNodeID == "n-b2" || act.NewNodeID == "n-c2") {
				t.Fatalf("efficiency rebalance degraded 3-AZ coverage to 2-AZ: %+v", act)
			}
		}
		if len(actions) != 0 {
			t.Fatalf("expected 0 rebalance moves when every destination degrades 3-AZ coverage, got %+v", actions)
		}
	})

	t.Run("AllowsRebalanceThatPreserves3AZ", func(t *testing.T) {
		st := make3AZClusterState(now)
		// n-a1 has 4 Hot partitions (replicas on n-b1, n-c1); n-a2 (az-a) has 0.
		// Rebalancing onto n-a2 (or swapping onto n-b1) preserves all 3 AZs!
		for _, id := range []string{"p1", "p2", "p3", "p4"} {
			st.Partitions[id] = &controlplane.PartitionDescriptor{
				PartitionID:       id,
				Tier:              controlplane.TierHot,
				Epoch:             1,
				PrimaryNodeID:     "n-a1",
				ReplicaNodeIDs:    []string{"n-b1", "n-c1"},
				SafekeeperNodeIDs: []string{"n-a1", "n-b1", "n-c1"},
				State:             controlplane.PartitionActive,
				LastMovedAt:       now.Add(-20 * time.Minute),
				LastWriteAt:       now,
			}
		}

		actions := planner.PlanReconcile(st, now)
		if len(actions) == 0 {
			t.Fatalf("expected AZ-preserving rebalance actions, got 0")
		}
		for _, act := range actions {
			if act.Type != controlplane.ActionRebalancePrimary {
				t.Fatalf("unexpected non-rebalance action: %+v", act)
			}
			// Must never move onto non-replica n-b2 or n-c2 (would collapse 3-AZ -> 2-AZ).
			if act.NewNodeID == "n-b2" || act.NewNodeID == "n-c2" {
				t.Fatalf("rebalance degraded 3-AZ coverage onto %s: %+v", act.NewNodeID, act)
			}
		}
	})
}

func TestPlanner_MigratingDestinationsCountAsCapacityReservations(t *testing.T) {
	now := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	planner := controlplane.NewPlanner(controlplane.DefaultPlannerConfig())

	t.Run("PendingNewNodeIDReservesComputeCapacity", func(t *testing.T) {
		st := controlplane.NewClusterState()
		st.Nodes["n1"] = &controlplane.NodeInfo{NodeID: "n1", AZ: "az-a", Role: controlplane.NodeRoleCompute, CapacityPartitions: 2, Health: controlplane.NodeHealthy, LastHeartbeat: now}
		st.Nodes["n2"] = &controlplane.NodeInfo{NodeID: "n2", AZ: "az-b", Role: controlplane.NodeRoleCompute, CapacityPartitions: 1, Health: controlplane.NodeHealthy, LastHeartbeat: now}

		// n1 hosts p1 (active) + p2 (migrating to n2). n2's sole slot is reserved
		// by p2's PendingNewNodeID -> both n1 (2/2) and n2 (1/1) are at capacity.
		st.Partitions["p1"] = &controlplane.PartitionDescriptor{
			PartitionID:   "p1",
			Tier:          controlplane.TierCold,
			PrimaryNodeID: "n1",
			State:         controlplane.PartitionActive,
		}
		st.Partitions["p2"] = &controlplane.PartitionDescriptor{
			PartitionID:      "p2",
			Tier:             controlplane.TierCold,
			PrimaryNodeID:    "n1",
			State:            controlplane.PartitionMigrating,
			PendingAction:    controlplane.ActionRebalancePrimary,
			PendingNewNodeID: "n2",
		}

		if _, err := planner.PlaceNewPartition(st, "p3", controlplane.TierCold); !errors.Is(err, controlplane.ErrNoCapacity) {
			t.Fatalf("expected ErrNoCapacity because n2's capacity is reserved by migrating p2, got %v", err)
		}
	})

	t.Run("TargetReplicaIDsReserveComputeCapacity", func(t *testing.T) {
		st := controlplane.NewClusterState()
		st.Nodes["n1"] = &controlplane.NodeInfo{NodeID: "n1", AZ: "az-a", Role: controlplane.NodeRoleCombined, CapacityPartitions: 1, Health: controlplane.NodeHealthy, LastHeartbeat: now}
		st.Nodes["n2"] = &controlplane.NodeInfo{NodeID: "n2", AZ: "az-b", Role: controlplane.NodeRoleCombined, CapacityPartitions: 1, Health: controlplane.NodeHealthy, LastHeartbeat: now}
		st.Nodes["n3"] = &controlplane.NodeInfo{NodeID: "n3", AZ: "az-c", Role: controlplane.NodeRoleCombined, CapacityPartitions: 2, Health: controlplane.NodeHealthy, LastHeartbeat: now}

		// p1 is promoting Cold->Hot with TargetReplicaIDs=[n2, n3], reserving n2's
		// sole compute slot (1/1) while n3 still has 1 free slot (1/2).
		st.Partitions["p1"] = &controlplane.PartitionDescriptor{
			PartitionID:         "p1",
			Tier:                controlplane.TierCold,
			TargetTier:          controlplane.TierHot,
			PrimaryNodeID:       "n1",
			State:               controlplane.PartitionMigrating,
			PendingAction:       controlplane.ActionMigrateTier,
			TargetReplicaIDs:    []string{"n2", "n3"},
			TargetSafekeeperIDs: []string{"n1", "n2", "n3"},
		}

		desc, err := planner.PlaceNewPartition(st, "p2", controlplane.TierCold)
		if err != nil {
			t.Fatalf("PlaceNewPartition p2: %v", err)
		}
		if desc.PrimaryNodeID != "n3" {
			t.Fatalf("expected p2 placed on n3 (only node with unreserved capacity), got %s", desc.PrimaryNodeID)
		}
	})
}

func TestPlanner_StandbySwapRebalancePreservesProjectedComputeCapacity(t *testing.T) {
	now := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	cfg := controlplane.DefaultPlannerConfig()
	cfg.MinImbalanceDelta = 2
	cfg.MoveCooldown = 5 * time.Minute
	cfg.MaxMovesPerCycle = 4
	planner := controlplane.NewPlanner(cfg)

	st := controlplane.NewClusterState()
	// n-a1 is AT CAPACITY (5/5) hosting Hot partitions p1..p5 as primary (with
	// standbys on n-b1 and n-c1). n-b1 has 0 primaries (5/10 compute). n-c1 has
	// 5 Cold primaries c1..c5 + 5 replicas (10/20 compute).
	// When p1 & p2 swap primary from n-a1 onto existing standby n-b1, n-a1
	// retains them as standbys so computeLoad[n-a1] MUST remain 5 (FULL) — a
	// subsequent move in the same cycle MUST NOT place an unhosted Cold partition
	// from n-c1 onto n-a1!
	st.Nodes["n-a1"] = &controlplane.NodeInfo{NodeID: "n-a1", AZ: "az-a", Role: controlplane.NodeRoleCombined, CapacityPartitions: 5, Health: controlplane.NodeHealthy, LastHeartbeat: now}
	st.Nodes["n-b1"] = &controlplane.NodeInfo{NodeID: "n-b1", AZ: "az-b", Role: controlplane.NodeRoleCombined, CapacityPartitions: 10, Health: controlplane.NodeHealthy, LastHeartbeat: now}
	st.Nodes["n-c1"] = &controlplane.NodeInfo{NodeID: "n-c1", AZ: "az-c", Role: controlplane.NodeRoleCombined, CapacityPartitions: 20, Health: controlplane.NodeHealthy, LastHeartbeat: now}

	past := now.Add(-20 * time.Minute)
	for _, id := range []string{"p1", "p2", "p3", "p4", "p5"} {
		st.Partitions[id] = &controlplane.PartitionDescriptor{
			PartitionID:       id,
			Tier:              controlplane.TierHot,
			Epoch:             1,
			PrimaryNodeID:     "n-a1",
			ReplicaNodeIDs:    []string{"n-b1", "n-c1"},
			SafekeeperNodeIDs: []string{"n-a1", "n-b1", "n-c1"},
			State:             controlplane.PartitionActive,
			LastMovedAt:       past,
			LastWriteAt:       now,
		}
	}
	for _, id := range []string{"c1", "c2", "c3", "c4", "c5"} {
		st.Partitions[id] = &controlplane.PartitionDescriptor{
			PartitionID:   id,
			Tier:          controlplane.TierCold,
			Epoch:         1,
			PrimaryNodeID: "n-c1",
			State:         controlplane.PartitionActive,
			LastMovedAt:   past,
			LastWriteAt:   now,
		}
	}

	actions := planner.PlanReconcile(st, now)
	if len(actions) == 0 {
		t.Fatalf("expected rebalance actions, got 0")
	}
	for _, act := range actions {
		if act.NewNodeID == "n-a1" {
			t.Fatalf("planner oversubscribed full node n-a1 after standby-swap rebalance: %+v (all=%+v)", act, actions)
		}
	}
}

func TestPlanner_ReportedLoadPlusPendingNewReservationsRespectsCapacity(t *testing.T) {
	now := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	planner := controlplane.NewPlanner(controlplane.DefaultPlannerConfig())

	st := controlplane.NewClusterState()
	// n1 has Capacity=10, ReportedActivePartitions=9, and 1 new pending placement
	// targeting n1 (not already committed on n1) -> effective load = 9 + 1 = 10 (FULL!).
	// n2 is also full (Capacity=1, Active=1).
	st.Nodes["n1"] = &controlplane.NodeInfo{
		NodeID:                   "n1",
		AZ:                       "az-a",
		Role:                     controlplane.NodeRoleCompute,
		CapacityPartitions:       10,
		ReportedActivePartitions: 9,
		Health:                   controlplane.NodeHealthy,
		LastHeartbeat:            now,
	}
	st.Nodes["n2"] = &controlplane.NodeInfo{
		NodeID:             "n2",
		AZ:                 "az-b",
		Role:               controlplane.NodeRoleCompute,
		CapacityPartitions: 1,
		Health:             controlplane.NodeHealthy,
		LastHeartbeat:      now,
	}
	st.Partitions["p-mig"] = &controlplane.PartitionDescriptor{
		PartitionID:      "p-mig",
		Tier:             controlplane.TierCold,
		PrimaryNodeID:    "n2",
		State:            controlplane.PartitionMigrating,
		PendingAction:    controlplane.ActionRebalancePrimary,
		PendingNewNodeID: "n1",
	}

	if _, err := planner.PlaceNewPartition(st, "p-overflow", controlplane.TierCold); !errors.Is(err, controlplane.ErrNoCapacity) {
		t.Fatalf("expected ErrNoCapacity (n1 effective load 9+1=10 == Capacity 10), got %v", err)
	}
}

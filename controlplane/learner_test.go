package controlplane_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"treedb.dev/objstore"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

// TestPlanner_CountsVotersDistinctFromLearners verifies that Planner excludes
// unpromoted non-voting Raft learners from voting-quorum satisfaction counts
// and AZ anti-affinity coverage during Priority-1 safety evaluation, while
// preserving Priority-1 safety before Priority-3 efficiency ordering.
func TestPlanner_CountsVotersDistinctFromLearners(t *testing.T) {
	now := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	st := make3AZClusterState(now)
	planner := controlplane.NewPlanner(controlplane.DefaultPlannerConfig())

	// Partition p1 has 3 entries in SafekeeperNodeIDs, but n-c2 is an
	// unpromoted learner (only 2 voters: n-a2, n-b2 < ReplicationFactor 3).
	st.Partitions["p1"] = &controlplane.PartitionDescriptor{
		PartitionID:       "p1",
		Tier:              controlplane.TierHot,
		Epoch:             1,
		PrimaryNodeID:     "n-a1",
		ReplicaNodeIDs:    []string{"n-b1", "n-c1"},
		SafekeeperNodeIDs: []string{"n-a2", "n-b2", "n-c2"},
		State:             controlplane.PartitionActive,
		LastMovedAt:       now.Add(-5 * time.Second), // within cooldown -> safety bypasses!
		LastWriteAt:       now,
	}

	learners := map[string][]string{
		"p1": {"n-c2"},
	}

	// CountHealthyVotingSafekeepers MUST exclude unpromoted learner n-c2.
	if got := planner.CountHealthyVotingSafekeepers(st, st.Partitions["p1"], learners["p1"]); got != 2 {
		t.Fatalf("CountHealthyVotingSafekeepers = %d, want 2 (excluding learner n-c2)", got)
	}
	if got := planner.CountHealthyVotingSafekeepers(st, st.Partitions["p1"], nil); got != 3 {
		t.Fatalf("CountHealthyVotingSafekeepers(no learners) = %d, want 3", got)
	}

	// PlanReconcileWithLearners MUST recognize only 2 voters (< RF=3) and emit
	// Priority-1 ActionReplaceSafekeeper in az-c (bypassing cooldown!).
	actions := planner.PlanReconcileWithLearners(st, now, learners)
	if len(actions) == 0 {
		t.Fatalf("expected Priority-1 ActionReplaceSafekeeper when unpromoted learner leaves < RF voters, got 0")
	}
	act := actions[0]
	if act.Priority != 1 || act.Type != controlplane.ActionReplaceSafekeeper || act.PartitionID != "p1" {
		t.Fatalf("expected Priority-1 ActionReplaceSafekeeper for p1, got %+v", act)
	}
	if st.Nodes[act.NewNodeID].AZ != "az-c" {
		t.Fatalf("expected replacement voter in uncovered az-c (not counting learner n-c2), got %s (%s)", act.NewNodeID, st.Nodes[act.NewNodeID].AZ)
	}

	// Also verify Priority-1 safety precedes Priority-3 efficiency when an
	// imbalanced Cold cluster also has an under-replicated Hot voting quorum.
	for _, id := range []string{"c1", "c2", "c3"} {
		st.Partitions[id] = &controlplane.PartitionDescriptor{
			PartitionID:   id,
			Tier:          controlplane.TierCold,
			PrimaryNodeID: "n-a1",
			State:         controlplane.PartitionActive,
			LastMovedAt:   now.Add(-20 * time.Minute),
			LastWriteAt:   now,
		}
	}
	mixed := planner.PlanReconcileWithLearners(st, now, learners)
	if len(mixed) < 2 {
		t.Fatalf("expected both safety and efficiency actions, got %+v", mixed)
	}
	if mixed[0].Priority != 1 || mixed[0].Type != controlplane.ActionReplaceSafekeeper {
		t.Fatalf("expected Priority-1 ActionReplaceSafekeeper first, got %+v", mixed)
	}
	if mixed[len(mixed)-1].Priority != 3 {
		t.Fatalf("expected Priority-3 efficiency action after safety, got %+v", mixed)
	}
}

type mockLearnerAwareExecutor struct {
	controlplane.NoopExecutor
	mu          sync.Mutex
	phases      []string
	failPhase   string
	catchUpWait time.Duration
}

func (m *mockLearnerAwareExecutor) AddSafekeeperLearner(_ context.Context, _ *controlplane.PartitionDescriptor, newNodeID string) error {
	m.mu.Lock()
	m.phases = append(m.phases, "add-learner:"+newNodeID)
	fail := m.failPhase == "add-learner"
	m.mu.Unlock()
	if fail {
		return errors.New("injected pre-fence add-learner failure")
	}
	return nil
}

func (m *mockLearnerAwareExecutor) WaitSafekeeperLearnerCaughtUp(ctx context.Context, _ *controlplane.PartitionDescriptor, newNodeID string) error {
	m.mu.Lock()
	m.phases = append(m.phases, "wait-caught-up:"+newNodeID)
	wait := m.catchUpWait
	fail := m.failPhase == "wait-caught-up"
	m.mu.Unlock()
	if wait > 0 {
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		case <-t.C:
		}
	}
	if fail {
		return errors.New("injected learner catch-up timeout")
	}
	return nil
}

func (m *mockLearnerAwareExecutor) PromoteSafekeeperLearner(_ context.Context, _ *controlplane.PartitionDescriptor, newNodeID string) error {
	m.mu.Lock()
	m.phases = append(m.phases, "promote-learner:"+newNodeID)
	fail := m.failPhase == "promote-learner"
	m.mu.Unlock()
	if fail {
		return errors.New("injected promote-learner failure")
	}
	return nil
}

func (m *mockLearnerAwareExecutor) RemoveSafekeeperVoter(_ context.Context, _ *controlplane.PartitionDescriptor, oldNodeID, _ string) error {
	m.mu.Lock()
	m.phases = append(m.phases, "remove-voter:"+oldNodeID)
	m.mu.Unlock()
	return nil
}

// TestController_TwoPhaseLearnerExecutor verifies that Controller orchestrates
// LearnerAwareExecutor through AddLearner -> WaitCaughtUp -> PromoteLearner ->
// RemoveOldVoter strictly outside MetadataStore locks, renews MigrationLeaseUntil
// during catch-up, rolls back on pre-fence AddLearner failure, and preserves
// PartitionMigrating + MigrationIrreversible=true on post-AddLearner failures
// for crash-idempotent resume.
func TestController_TwoPhaseLearnerExecutor(t *testing.T) {
	ctx := context.Background()
	store := controlplane.NewMemoryStore()

	var nowMu sync.Mutex
	now := time.Date(2026, 12, 25, 11, 0, 0, 0, time.UTC)
	clock := func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		nowMu.Lock()
		now = now.Add(d)
		nowMu.Unlock()
	}

	exec := &mockLearnerAwareExecutor{
		catchUpWait: 80 * time.Millisecond,
	}
	ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store:             store,
		Executor:          exec,
		MigrationLeaseTTL: 60 * time.Millisecond,
		Clock:             clock,
	})
	if err != nil {
		t.Fatalf("NewController: %v", err)
	}

	// Register compute+safekeeper nodes in az-b/az-c, compute-only n-a1 + spare
	// safekeeper sk-a2 in az-a so sk-a2 is deterministically chosen for az-a.
	for _, n := range []controlplane.NodeInfo{
		{NodeID: "n-a1", AZ: "az-a", Role: controlplane.NodeRoleCompute, CapacityPartitions: 10},
		{NodeID: "n-b1", AZ: "az-b", Role: controlplane.NodeRoleCombined, CapacityPartitions: 10},
		{NodeID: "n-c1", AZ: "az-c", Role: controlplane.NodeRoleCombined, CapacityPartitions: 10},
		{NodeID: "sk-a2", AZ: "az-a", Role: controlplane.NodeRoleSafekeeper, CapacityPartitions: 10},
	} {
		if _, err := ctrl.RegisterNode(ctx, n); err != nil {
			t.Fatalf("RegisterNode(%s): %v", n.NodeID, err)
		}
	}
	part, err := ctrl.CreatePartition(ctx, "p-ctrl-learner", controlplane.TierHot)
	if err != nil {
		t.Fatalf("CreatePartition: %v", err)
	}

	st, tok, err := store.Load(ctx)
	if err != nil {
		t.Fatalf("store.Load: %v", err)
	}
	st.Nodes["sk-dead"] = &controlplane.NodeInfo{
		NodeID:        "sk-dead",
		AZ:            "az-a",
		Role:          controlplane.NodeRoleSafekeeper,
		Health:        controlplane.NodeDead,
		LastHeartbeat: clock().Add(-2 * time.Minute),
	}
	p := st.Partitions[part.PartitionID]
	p.PrimaryNodeID = "n-b1"
	p.ReplicaNodeIDs = []string{"n-a1", "n-c1"}
	p.SafekeeperNodeIDs = []string{"sk-dead", "n-b1", "n-c1"}
	if _, err := store.CompareAndSwap(ctx, tok, st); err != nil {
		t.Fatalf("store.CAS: %v", err)
	}

	// Case 0: Pre-fence AddSafekeeperLearner failure MUST roll back cleanly to PartitionActive.
	exec.mu.Lock()
	exec.failPhase = "add-learner"
	exec.catchUpWait = 0
	exec.mu.Unlock()
	if _, err := ctrl.ReconcileOnce(ctx); err == nil {
		t.Fatalf("expected ReconcileOnce to report add-learner error")
	}
	rolledBack, err := ctrl.GetPartition(ctx, part.PartitionID)
	if err != nil {
		t.Fatalf("GetPartition rolledBack: %v", err)
	}
	if rolledBack.State != controlplane.PartitionActive || rolledBack.MigrationIrreversible {
		t.Fatalf("expected rollback to PartitionActive on pre-fence AddSafekeeperLearner error, got %+v", rolledBack)
	}

	// Case 1: Fail in WaitSafekeeperLearnerCaughtUp -> MUST preserve
	// PartitionMigrating + MigrationIrreversible=true so resume completes it!
	exec.mu.Lock()
	exec.failPhase = "wait-caught-up"
	exec.catchUpWait = 0
	exec.mu.Unlock()

	if _, err := ctrl.ReconcileOnce(ctx); err == nil {
		t.Fatalf("expected ReconcileOnce to report wait-caught-up error")
	}
	mid, err := ctrl.GetPartition(ctx, part.PartitionID)
	if err != nil {
		t.Fatalf("GetPartition mid: %v", err)
	}
	if mid.State != controlplane.PartitionMigrating || !mid.MigrationIrreversible {
		t.Fatalf("expected PartitionMigrating + MigrationIrreversible=true after post-AddLearner failure, got %+v", mid)
	}

	// Case 2: Clear injected failure, advance past lease TTL, and verify
	// ReconcileOnce resumes idempotently and completes all 4 phases while
	// keeping lease renewed across catchUpWait > MigrationLeaseTTL!
	advance(100 * time.Millisecond)
	exec.mu.Lock()
	exec.failPhase = ""
	exec.catchUpWait = 80 * time.Millisecond
	exec.phases = nil
	exec.mu.Unlock()

	if _, err := ctrl.ReconcileOnce(ctx); err != nil {
		t.Fatalf("ReconcileOnce resume: %v", err)
	}
	final, err := ctrl.GetPartition(ctx, part.PartitionID)
	if err != nil {
		t.Fatalf("GetPartition final: %v", err)
	}
	if final.State != controlplane.PartitionActive {
		t.Fatalf("expected PartitionActive after resume, got %+v", final)
	}

	exec.mu.Lock()
	gotPhases := append([]string(nil), exec.phases...)
	exec.mu.Unlock()
	wantPhases := []string{
		"add-learner:sk-a2",
		"wait-caught-up:sk-a2",
		"promote-learner:sk-a2",
		"remove-voter:sk-dead",
	}
	if len(gotPhases) != len(wantPhases) {
		t.Fatalf("phases = %v, want %v", gotPhases, wantPhases)
	}
	for i := range wantPhases {
		if gotPhases[i] != wantPhases[i] {
			t.Fatalf("phases[%d] = %q, want %q (all=%v)", i, gotPhases[i], wantPhases[i], gotPhases)
		}
	}
}

type reportingLearnerExecutor struct {
	mockLearnerAwareExecutor
	learners map[string][]string
}

func (r *reportingLearnerExecutor) UnpromotedSafekeeperLearners(_ context.Context, _ *controlplane.ClusterState) (map[string][]string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make(map[string][]string, len(r.learners))
	for k, v := range r.learners {
		out[k] = append([]string(nil), v...)
	}
	return out, nil
}

// TestController_AddOnlyUnderReplicatedSafekeeperAndUnpromotedLearnerRepair
// verifies Finding #3 end-to-end across Planner -> Controller -> Executor:
//  1. An under-replicated 2-voter Hot partition (ReplicationFactor=3) triggers
//     add-only ActionReplaceSafekeeper (OldNodeID == "") and converges cleanly
//     to 3 voters through Controller + Executor (skipping RemoveSafekeeperVoter).
//  2. A 3-slot Hot partition where 1 healthy node is reported as an unpromoted
//     learner via SafekeeperLearnerReporter is accepted by
//     Controller.validatePlannedActionLocked (never looping as errStaleAction)
//     and cleanly replaced with a healthy voter in the uncovered AZ.
func TestController_AddOnlyUnderReplicatedSafekeeperAndUnpromotedLearnerRepair(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }

	t.Run("AddOnlyUnderReplicatedQuorum", func(t *testing.T) {
		store := controlplane.NewMemoryStore()
		exec := &reportingLearnerExecutor{}
		ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
			Store:    store,
			Executor: exec,
			Clock:    clock,
		})
		if err != nil {
			t.Fatalf("NewController: %v", err)
		}
		for _, n := range []controlplane.NodeInfo{
			{NodeID: "n-a1", AZ: "az-a", Role: controlplane.NodeRoleCombined, CapacityPartitions: 10},
			{NodeID: "n-b1", AZ: "az-b", Role: controlplane.NodeRoleCombined, CapacityPartitions: 10},
			{NodeID: "n-c1", AZ: "az-c", Role: controlplane.NodeRoleCombined, CapacityPartitions: 10},
		} {
			if _, err := ctrl.RegisterNode(ctx, n); err != nil {
				t.Fatalf("RegisterNode(%s): %v", n.NodeID, err)
			}
		}
		st, tok, err := store.Load(ctx)
		if err != nil {
			t.Fatalf("store.Load: %v", err)
		}
		st.Partitions["p-under"] = &controlplane.PartitionDescriptor{
			PartitionID:       "p-under",
			Tier:              controlplane.TierHot,
			Epoch:             1,
			PrimaryNodeID:     "n-a1",
			ReplicaNodeIDs:    []string{"n-b1", "n-c1"},
			SafekeeperNodeIDs: []string{"n-a1", "n-b1"}, // only 2 voters < RF=3
			State:             controlplane.PartitionActive,
			Version:           1,
			LastMovedAt:       now,
			LastWriteAt:       now,
		}
		if _, err := store.CompareAndSwap(ctx, tok, st); err != nil {
			t.Fatalf("store.CAS: %v", err)
		}

		actions, err := ctrl.ReconcileOnce(ctx)
		if err != nil {
			t.Fatalf("ReconcileOnce: %v", err)
		}
		if len(actions) != 1 || actions[0].Type != controlplane.ActionReplaceSafekeeper || actions[0].OldNodeID != "" || actions[0].NewNodeID != "n-c1" {
			t.Fatalf("unexpected actions: %+v", actions)
		}
		got, err := ctrl.GetPartition(ctx, "p-under")
		if err != nil {
			t.Fatalf("GetPartition: %v", err)
		}
		if len(got.SafekeeperNodeIDs) != 3 {
			t.Fatalf("expected 3 voting safekeepers after add-only repair, got %v", got.SafekeeperNodeIDs)
		}
		exec.mu.Lock()
		gotPhases := append([]string(nil), exec.phases...)
		exec.mu.Unlock()
		wantPhases := []string{"add-learner:n-c1", "wait-caught-up:n-c1", "promote-learner:n-c1"}
		if len(gotPhases) != len(wantPhases) {
			t.Fatalf("add-only phases = %v, want %v (no remove-voter)", gotPhases, wantPhases)
		}
		for i := range wantPhases {
			if gotPhases[i] != wantPhases[i] {
				t.Fatalf("phase[%d] = %q, want %q", i, gotPhases[i], wantPhases[i])
			}
		}
	})

	t.Run("UnpromotedHealthyLearnerAcceptedByController", func(t *testing.T) {
		store := controlplane.NewMemoryStore()
		exec := &reportingLearnerExecutor{
			learners: map[string][]string{
				"p-unprom": {"n-c1"},
			},
		}
		ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
			Store:    store,
			Executor: exec,
			Clock:    clock,
		})
		if err != nil {
			t.Fatalf("NewController: %v", err)
		}
		for _, n := range []controlplane.NodeInfo{
			{NodeID: "n-a1", AZ: "az-a", Role: controlplane.NodeRoleCombined, CapacityPartitions: 10},
			{NodeID: "n-b1", AZ: "az-b", Role: controlplane.NodeRoleCombined, CapacityPartitions: 10},
			{NodeID: "n-c1", AZ: "az-c", Role: controlplane.NodeRoleCombined, CapacityPartitions: 10},
			{NodeID: "n-c2", AZ: "az-c", Role: controlplane.NodeRoleSafekeeper, CapacityPartitions: 10},
		} {
			if _, err := ctrl.RegisterNode(ctx, n); err != nil {
				t.Fatalf("RegisterNode(%s): %v", n.NodeID, err)
			}
		}
		st, tok, err := store.Load(ctx)
		if err != nil {
			t.Fatalf("store.Load: %v", err)
		}
		st.Partitions["p-unprom"] = &controlplane.PartitionDescriptor{
			PartitionID:       "p-unprom",
			Tier:              controlplane.TierHot,
			Epoch:             1,
			PrimaryNodeID:     "n-a1",
			ReplicaNodeIDs:    []string{"n-b1", "n-c1"},
			SafekeeperNodeIDs: []string{"n-a1", "n-b1", "n-c1"}, // n-c1 reported as unpromoted learner
			State:             controlplane.PartitionActive,
			Version:           1,
			LastMovedAt:       now,
			LastWriteAt:       now,
		}
		if _, err := store.CompareAndSwap(ctx, tok, st); err != nil {
			t.Fatalf("store.CAS: %v", err)
		}

		actions, err := ctrl.ReconcileOnce(ctx)
		if err != nil {
			t.Fatalf("ReconcileOnce: %v", err)
		}
		if len(actions) != 1 || actions[0].Type != controlplane.ActionReplaceSafekeeper || actions[0].OldNodeID != "n-c1" || actions[0].NewNodeID != "n-c2" {
			t.Fatalf("expected unpromoted learner n-c1 replaced with n-c2, got %+v", actions)
		}
		got, err := ctrl.GetPartition(ctx, "p-unprom")
		if err != nil {
			t.Fatalf("GetPartition: %v", err)
		}
		wantSKs := []string{"n-a1", "n-b1", "n-c2"}
		if len(got.SafekeeperNodeIDs) != len(wantSKs) {
			t.Fatalf("SafekeeperNodeIDs = %v, want %v", got.SafekeeperNodeIDs, wantSKs)
		}
		for i := range wantSKs {
			if got.SafekeeperNodeIDs[i] != wantSKs[i] {
				t.Fatalf("SafekeeperNodeIDs[%d] = %q, want %q (all=%v)", i, got.SafekeeperNodeIDs[i], wantSKs[i], got.SafekeeperNodeIDs)
			}
		}
	})

	t.Run("LocalVirtualLogExecutorAddOnlyEmptyOldNodeID", func(t *testing.T) {
		backend := objstore.NewMemoryBackend()
		vlog := &voterChangingLoglet{partID: "p-local-add", epoch: 1}
		exec, err := controlplane.NewLocalVirtualLogExecutor(controlplane.LocalVirtualLogExecutorConfig{
			BaseDir:     t.TempDir(),
			Backend:     backend,
			Prefix:      "local-add-only",
			ApplyFunc:   kvApplyFunc,
			ApplierOpts: replication.Options{Sync: true},
			OpenHotLoglet: func(_ context.Context, _ string, _ uint64, _ []string) (virtuallog.Loglet, error) {
				return vlog, nil
			},
		})
		if err != nil {
			t.Fatalf("NewLocalVirtualLogExecutor: %v", err)
		}
		defer func() { _ = exec.Close() }()

		store := controlplane.NewMemoryStore()
		ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
			Store:    store,
			Executor: exec,
			Clock:    clock,
		})
		if err != nil {
			t.Fatalf("NewController: %v", err)
		}
		for _, n := range []controlplane.NodeInfo{
			{NodeID: "n-a1", AZ: "az-a", Role: controlplane.NodeRoleCombined, CapacityPartitions: 10},
			{NodeID: "n-b1", AZ: "az-b", Role: controlplane.NodeRoleCombined, CapacityPartitions: 10},
			{NodeID: "n-c1", AZ: "az-c", Role: controlplane.NodeRoleCombined, CapacityPartitions: 10},
		} {
			if _, err := ctrl.RegisterNode(ctx, n); err != nil {
				t.Fatalf("RegisterNode(%s): %v", n.NodeID, err)
			}
		}

		underDesc := &controlplane.PartitionDescriptor{
			PartitionID:       "p-local-add",
			Tier:              controlplane.TierHot,
			Epoch:             1,
			PrimaryNodeID:     "n-a1",
			ReplicaNodeIDs:    []string{"n-b1", "n-c1"},
			SafekeeperNodeIDs: []string{"n-a1", "n-b1"},
			State:             controlplane.PartitionActive,
			Version:           1,
			LastMovedAt:       now,
			LastWriteAt:       now,
		}
		if _, err := exec.MountPartition(ctx, underDesc); err != nil {
			t.Fatalf("MountPartition: %v", err)
		}
		st, tok, err := store.Load(ctx)
		if err != nil {
			t.Fatalf("store.Load: %v", err)
		}
		st.Partitions["p-local-add"] = underDesc.Clone()
		if _, err := store.CompareAndSwap(ctx, tok, st); err != nil {
			t.Fatalf("store.CAS: %v", err)
		}

		actions, err := ctrl.ReconcileOnce(ctx)
		if err != nil {
			t.Fatalf("ReconcileOnce(local add-only): %v", err)
		}
		if len(actions) != 1 || actions[0].Type != controlplane.ActionReplaceSafekeeper || actions[0].OldNodeID != "" || actions[0].NewNodeID != "n-c1" {
			t.Fatalf("unexpected actions: %+v", actions)
		}
		vlog.mu.Lock()
		ops := append([]string(nil), vlog.ops...)
		vlog.mu.Unlock()
		if len(ops) != 1 || ops[0] != "add:n-c1@n-c1" {
			t.Fatalf("expected exactly 1 AddVoter and 0 RemoveNode calls for add-only repair, got %v", ops)
		}
		got, err := ctrl.GetPartition(ctx, "p-local-add")
		if err != nil {
			t.Fatalf("GetPartition: %v", err)
		}
		if len(got.SafekeeperNodeIDs) != 3 {
			t.Fatalf("expected 3 safekeepers after local add-only repair, got %v", got.SafekeeperNodeIDs)
		}
	})
}

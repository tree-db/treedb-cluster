package controlplane_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tree-db/treedb-distributed/controlplane"
)

func zipfQPS(rank int, scale float64) float64 {
	return scale / math.Pow(float64(rank+1), 0.9)
}

func makeAutoBalancer3NodeCluster(now time.Time, numRanges int, rangeSizeBytes uint64) *controlplane.ClusterState {
	st := controlplane.NewClusterState()
	const diskCap = 100 << 30 // 100 GiB
	for i, spec := range []struct {
		id string
		az string
	}{
		{"n1", "az-1"},
		{"n2", "az-2"},
		{"n3", "az-3"},
	} {
		st.Nodes[spec.id] = &controlplane.NodeInfo{
			NodeID:             spec.id,
			AZ:                 spec.az,
			Addr:               fmt.Sprintf("10.0.%d.1:7000", i+1),
			SafekeeperAddr:     fmt.Sprintf("10.0.%d.1:7100", i+1),
			Role:               controlplane.NodeRoleCombined,
			CapacityPartitions: 1000,
			DiskUsedBytes:      uint64(numRanges) * rangeSizeBytes,
			DiskCapacityBytes:  diskCap,
			LastHeartbeat:      now,
			Health:             controlplane.NodeHealthy,
		}
	}

	past := now.Add(-10 * time.Minute)
	for i := 0; i < numRanges; i++ {
		pid := fmt.Sprintf("r-%03d", i+1)
		wqps := zipfQPS(i, 400.0)
		rqps := zipfQPS(i, 800.0)
		rl := &controlplane.RangeLoadStats{
			RangeID:            uint64(i + 1),
			PartitionID:        pid,
			RangeEpoch:         1,
			ApproxSizeBytes:    rangeSizeBytes,
			ReadQPS10s:         rqps,
			ReadQPS5m:          rqps,
			WriteQPS10s:        wqps,
			WriteQPS5m:         wqps,
			LastActiveUnixNano: now.UnixNano(),
		}
		st.Partitions[pid] = &controlplane.PartitionDescriptor{
			PartitionID:       pid,
			Tier:              controlplane.TierHot,
			Epoch:             1,
			PrimaryNodeID:     "n1",
			ReplicaNodeIDs:    []string{"n2", "n3"},
			SafekeeperNodeIDs: []string{"n1", "n2", "n3"},
			State:             controlplane.PartitionActive,
			LastMovedAt:       past,
			LastWriteAt:       now,
			WriteOpsPerSec:    wqps,
			RangeLoad:         rl,
			Version:           1,
		}
	}
	return st
}

func applyPlannedActionToState(t *testing.T, st *controlplane.ClusterState, act controlplane.PlannedAction, now time.Time) {
	t.Helper()
	part := st.Partitions[act.PartitionID]
	if part == nil {
		t.Fatalf("action references unknown partition %q", act.PartitionID)
	}
	var sizeBytes uint64
	if part.RangeLoad != nil {
		sizeBytes = part.RangeLoad.ApproxSizeBytes
	}

	switch act.Type {
	case controlplane.ActionTransferLease:
		found := false
		for i, rep := range part.ReplicaNodeIDs {
			if rep == act.NewNodeID {
				part.ReplicaNodeIDs[i] = part.PrimaryNodeID
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("ActionTransferLease target %q is not an existing voting replica of %q (replicas=%v)", act.NewNodeID, act.PartitionID, part.ReplicaNodeIDs)
		}
		part.PrimaryNodeID = act.NewNodeID
		part.Epoch++
		part.LastMovedAt = now
		part.Version++

	case controlplane.ActionMoveReplica:
		if act.OldNodeID == part.PrimaryNodeID {
			part.PrimaryNodeID = act.NewNodeID
			part.Epoch++
		} else {
			replaced := false
			for i, rep := range part.ReplicaNodeIDs {
				if rep == act.OldNodeID {
					part.ReplicaNodeIDs[i] = act.NewNodeID
					replaced = true
					break
				}
			}
			if !replaced {
				t.Fatalf("ActionMoveReplica old node %q does not host %q", act.OldNodeID, act.PartitionID)
			}
		}
		for i, sk := range part.SafekeeperNodeIDs {
			if sk == act.OldNodeID {
				part.SafekeeperNodeIDs[i] = act.NewNodeID
				break
			}
		}
		if oldNode := st.Nodes[act.OldNodeID]; oldNode != nil && oldNode.DiskUsedBytes >= sizeBytes {
			oldNode.DiskUsedBytes -= sizeBytes
		}
		if newNode := st.Nodes[act.NewNodeID]; newNode != nil {
			newNode.DiskUsedBytes += sizeBytes
		}
		part.LastMovedAt = now
		part.Version++

	default:
		t.Fatalf("unexpected action type %q in simulator", act.Type)
	}
}

func assert3AZSafety(t *testing.T, st *controlplane.ClusterState) {
	t.Helper()
	healthyAZs := make(map[string]bool)
	for _, n := range st.Nodes {
		if n != nil && n.Health == controlplane.NodeHealthy && n.Role.SupportsCompute() {
			healthyAZs[n.AZ] = true
		}
	}
	for _, p := range st.Partitions {
		if p == nil {
			continue
		}
		members := append([]string{p.PrimaryNodeID}, p.ReplicaNodeIDs...)
		wantAZs := len(members)
		if len(healthyAZs) < wantAZs {
			wantAZs = len(healthyAZs)
		}
		azs := make(map[string]bool, len(members))
		for _, id := range members {
			if n := st.Nodes[id]; n != nil {
				azs[n.AZ] = true
			}
		}
		if len(azs) < wantAZs {
			t.Fatalf("partition %q violated AZ anti-affinity: members=%v distinctAZs=%d want>=%d", p.PartitionID, members, len(azs), wantAZs)
		}
	}
}

func computeMaxRelativeSkew(values map[string]float64) float64 {
	if len(values) == 0 {
		return 0
	}
	var sum float64
	for _, v := range values {
		sum += v
	}
	mean := sum / float64(len(values))
	if mean == 0 {
		return 0
	}
	var maxSkew float64
	for _, v := range values {
		skew := math.Abs(v-mean) / mean
		if skew > maxSkew {
			maxSkew = skew
		}
	}
	return maxSkew
}

func measureClusterBytesAndQPS(st *controlplane.ClusterState, activeNodeIDs []string) (bytesByNode, qpsByNode map[string]float64) {
	bytesByNode = make(map[string]float64, len(activeNodeIDs))
	qpsByNode = make(map[string]float64, len(activeNodeIDs))
	for _, id := range activeNodeIDs {
		bytesByNode[id] = 0
		qpsByNode[id] = 0
	}
	for _, p := range st.Partitions {
		if p == nil || p.RangeLoad == nil {
			continue
		}
		sz := float64(p.RangeLoad.ApproxSizeBytes)
		qps := p.RangeLoad.ReadQPS10s + p.RangeLoad.WriteQPS10s
		if _, ok := qpsByNode[p.PrimaryNodeID]; ok {
			qpsByNode[p.PrimaryNodeID] += qps
		}
		if _, ok := bytesByNode[p.PrimaryNodeID]; ok {
			bytesByNode[p.PrimaryNodeID] += sz
		}
		for _, rep := range p.ReplicaNodeIDs {
			if _, ok := bytesByNode[rep]; ok {
				bytesByNode[rep] += sz
			}
		}
	}
	return bytesByNode, qpsByNode
}

// TestAutoBalancer_FastLeaseSheddingAndFiveNodeScaleOutNoOscillation validates:
//  1. Fast Loop sheds Zipfian leaseholder QPS hotspot from Node 1 -> Node 2/3 in
//     1 pass with 0 replica copies.
//  2. Adding Node 4 & Node 5 and advancing 20 slow-loop cycles converges both
//     byte skew and leaseholder QPS skew within < 10% while respecting AZ
//     anti-affinity and per-node hydration concurrency limits.
//  3. Advancing 50 steady-state ticks emits 0 further moves (zero oscillation!).
//  4. Priority-1 Draining evacuates 100% of leases first and replicas second.
//  5. Priority-1 Disk > 85% emergency shed bypasses MoveCooldown and preserves
//     AZ anti-affinity and target disk safety ceilings.
func TestAutoBalancer_FastLeaseSheddingAndFiveNodeScaleOutNoOscillation(t *testing.T) {
	now := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	cfg := controlplane.DefaultAutoBalancerConfig()
	const rangeSize = 16 << 20 // 16 MiB
	st := makeAutoBalancer3NodeCluster(now, 60, rangeSize)

	// Phase 1: Fast Loop sheds Zipfian hotspot leases on Node 1 in 1 pass with 0 replica copies.
	fastActions := controlplane.PlanFastLeaseBalance(st, now, cfg)
	if len(fastActions) == 0 {
		t.Fatalf("expected Fast Loop to emit ActionTransferLease moves for skewed Zipfian QPS on n1, got 0")
	}
	for _, act := range fastActions {
		if act.Type != controlplane.ActionTransferLease {
			t.Fatalf("Fast Loop emitted non-lease action %+v (must be 0 replica copies!)", act)
		}
		applyPlannedActionToState(t, st, act, now)
	}
	_, qps3 := measureClusterBytesAndQPS(st, []string{"n1", "n2", "n3"})
	if skew := computeMaxRelativeSkew(qps3); skew >= 0.10 {
		t.Fatalf("after 1 Fast Loop pass, 3-node QPS skew = %.4f (>= 0.10); qps=%v", skew, qps3)
	}
	assert3AZSafety(t, st)

	// Phase 2: Scale out 3 -> 5 nodes (add n4 & n5) and advance 20 slow-loop cycles.
	st.Nodes["n4"] = &controlplane.NodeInfo{
		NodeID: "n4", AZ: "az-4", Addr: "10.0.4.1:7000", SafekeeperAddr: "10.0.4.1:7100",
		Role: controlplane.NodeRoleCombined, CapacityPartitions: 1000, DiskCapacityBytes: 100 << 30,
		LastHeartbeat: now, Health: controlplane.NodeHealthy,
	}
	st.Nodes["n5"] = &controlplane.NodeInfo{
		NodeID: "n5", AZ: "az-5", Addr: "10.0.5.1:7000", SafekeeperAddr: "10.0.5.1:7100",
		Role: controlplane.NodeRoleCombined, CapacityPartitions: 1000, DiskCapacityBytes: 100 << 30,
		LastHeartbeat: now, Health: controlplane.NodeHealthy,
	}

	fiveNodes := []string{"n1", "n2", "n3", "n4", "n5"}
	for cycle := 0; cycle < 20; cycle++ {
		now = now.Add(cfg.SlowLoopCadence)
		for _, n := range st.Nodes {
			n.LastHeartbeat = now
		}

		// Fast lease pass first (O(1), 0 byte copies).
		fActs := controlplane.PlanFastLeaseBalance(st, now, cfg)
		for _, act := range fActs {
			if act.Type != controlplane.ActionTransferLease {
				t.Fatalf("cycle %d: Fast Loop emitted %q", cycle, act.Type)
			}
			applyPlannedActionToState(t, st, act, now)
		}

		// Slow replica pass (bounded by MaxConcurrentHydrationsPerNode & MaxConcurrentSnapshotBytes).
		sActs := controlplane.PlanSlowReplicaRebalance(st, now, cfg)
		perNodeHydr := make(map[string]int)
		var totalBytes uint64
		for _, act := range sActs {
			if act.Type != controlplane.ActionMoveReplica {
				t.Fatalf("cycle %d: Slow Loop emitted %q", cycle, act.Type)
			}
			perNodeHydr[act.OldNodeID]++
			perNodeHydr[act.NewNodeID]++
			if perNodeHydr[act.OldNodeID] > cfg.MaxConcurrentHydrationsPerNode {
				t.Fatalf("cycle %d: source node %s exceeded MaxConcurrentHydrationsPerNode (%d > %d)",
					cycle, act.OldNodeID, perNodeHydr[act.OldNodeID], cfg.MaxConcurrentHydrationsPerNode)
			}
			if perNodeHydr[act.NewNodeID] > cfg.MaxConcurrentHydrationsPerNode {
				t.Fatalf("cycle %d: target node %s exceeded MaxConcurrentHydrationsPerNode (%d > %d)",
					cycle, act.NewNodeID, perNodeHydr[act.NewNodeID], cfg.MaxConcurrentHydrationsPerNode)
			}
			totalBytes += act.EstimatedBytes
			applyPlannedActionToState(t, st, act, now)
		}
		if totalBytes > cfg.MaxConcurrentSnapshotBytes {
			t.Fatalf("cycle %d: snapshot bytes %d exceeded cap %d", cycle, totalBytes, cfg.MaxConcurrentSnapshotBytes)
		}
		assert3AZSafety(t, st)
	}

	// Run one final fast lease balance after cooldown so any last-cycle replica moves can take leases.
	now = now.Add(cfg.MoveCooldown)
	for _, act := range controlplane.PlanFastLeaseBalance(st, now, cfg) {
		applyPlannedActionToState(t, st, act, now)
	}

	bytes5, qps5 := measureClusterBytesAndQPS(st, fiveNodes)
	byteSkew := computeMaxRelativeSkew(bytes5)
	qpsSkew := computeMaxRelativeSkew(qps5)
	if byteSkew >= 0.10 {
		t.Fatalf("after 20 slow-loop cycles, 5-node byte skew = %.4f (>= 0.10); bytes=%v", byteSkew, bytes5)
	}
	if qpsSkew >= 0.10 {
		t.Fatalf("after 20 slow-loop cycles, 5-node QPS skew = %.4f (>= 0.10); qps=%v", qpsSkew, qps5)
	}

	// Phase 3: 50 steady-state ticks -> MUST emit 0 further moves (zero oscillation!).
	for tick := 0; tick < 50; tick++ {
		now = now.Add(cfg.SlowLoopCadence)
		if fActs := controlplane.PlanFastLeaseBalance(st, now, cfg); len(fActs) != 0 {
			t.Fatalf("steady-state tick %d emitted %d Fast Loop moves (oscillation!): %+v", tick, len(fActs), fActs)
		}
		if sActs := controlplane.PlanSlowReplicaRebalance(st, now, cfg); len(sActs) != 0 {
			t.Fatalf("steady-state tick %d emitted %d Slow Loop moves (oscillation!): %+v", tick, len(sActs), sActs)
		}
	}

	// Phase 4: Priority-1 Draining evacuates 100% of leases FIRST, replicas SECOND (bypasses cooldown!).
	st.Nodes["n1"].Health = controlplane.NodeDraining
	drainFast := controlplane.PlanFastLeaseBalance(st, now, cfg)
	if len(drainFast) == 0 {
		t.Fatalf("expected Priority-1 lease evacuations for draining n1, got 0")
	}
	for _, act := range drainFast {
		if act.Priority != 1 || act.Type != controlplane.ActionTransferLease || act.OldNodeID != "n1" {
			t.Fatalf("unexpected draining fast action: %+v", act)
		}
		applyPlannedActionToState(t, st, act, now)
	}
	for _, p := range st.Partitions {
		if p.PrimaryNodeID == "n1" {
			t.Fatalf("draining node n1 still holds lease for %q after 1 fast pass", p.PartitionID)
		}
	}

	// Evacuate all remaining replicas off draining n1 via Slow Loop cycles (inside MoveCooldown!).
	for cycle := 0; cycle < 30; cycle++ {
		sActs := controlplane.PlanSlowReplicaRebalance(st, now, cfg)
		if len(sActs) == 0 {
			break
		}
		for _, act := range sActs {
			if act.Priority != 1 || act.Type != controlplane.ActionMoveReplica || act.OldNodeID != "n1" {
				t.Fatalf("expected Priority-1 ActionMoveReplica off draining n1, got %+v", act)
			}
			applyPlannedActionToState(t, st, act, now)
		}
	}
	for _, p := range st.Partitions {
		if p.PrimaryNodeID == "n1" {
			t.Fatalf("draining n1 still primary of %q", p.PartitionID)
		}
		for _, rep := range p.ReplicaNodeIDs {
			if rep == "n1" {
				t.Fatalf("draining n1 still replica of %q after evacuation", p.PartitionID)
			}
		}
	}
	assert3AZSafety(t, st)

	// Phase 5: Priority-1 Emergency Disk Shed (> 85%) bypasses MoveCooldown and preserves AZ safety & target ceiling.
	st.Nodes["n1"].Health = controlplane.NodeHealthy
	st.Nodes["n2"].DiskCapacityBytes = 1000 << 20 // 1000 MiB
	st.Nodes["n2"].DiskUsedBytes = 900 << 20      // 90% > 85%
	// Mark all partitions recently moved (inside cooldown!) to prove Priority-1 bypasses inertia.
	for _, p := range st.Partitions {
		p.LastMovedAt = now.Add(-5 * time.Second)
	}
	diskActs := controlplane.PlanSlowReplicaRebalance(st, now, cfg)
	if len(diskActs) == 0 {
		t.Fatalf("expected Priority-1 emergency disk shed for n2 at 90%% utilization, got 0")
	}
	for _, act := range diskActs {
		if act.Priority != 1 || act.Type != controlplane.ActionMoveReplica || act.OldNodeID != "n2" {
			t.Fatalf("expected Priority-1 disk shed off n2, got %+v", act)
		}
		dst := st.Nodes[act.NewNodeID]
		if dst == nil || dst.DiskUtilization() >= cfg.MaxDiskUtilization {
			t.Fatalf("disk shed targeted overloaded node %q", act.NewNodeID)
		}
		applyPlannedActionToState(t, st, act, now)
	}
	assert3AZSafety(t, st)
}

func TestAutoBalancer_AZAntiAffinityNeverViolatedOn3AZ5NodeCluster(t *testing.T) {
	now := time.Date(2026, 12, 25, 11, 0, 0, 0, time.UTC)
	cfg := controlplane.DefaultAutoBalancerConfig()
	st := makeAutoBalancer3NodeCluster(now, 30, 16<<20)
	// Add n4 in az-1 and n5 in az-2 (only 3 distinct AZs total; n3 is the SOLE node in az-3!).
	st.Nodes["n4"] = &controlplane.NodeInfo{
		NodeID: "n4", AZ: "az-1", Role: controlplane.NodeRoleCombined, CapacityPartitions: 1000,
		DiskCapacityBytes: 100 << 30, LastHeartbeat: now, Health: controlplane.NodeHealthy,
	}
	st.Nodes["n5"] = &controlplane.NodeInfo{
		NodeID: "n5", AZ: "az-2", Role: controlplane.NodeRoleCombined, CapacityPartitions: 1000,
		DiskCapacityBytes: 100 << 30, LastHeartbeat: now, Health: controlplane.NodeHealthy,
	}

	for cycle := 0; cycle < 20; cycle++ {
		now = now.Add(cfg.SlowLoopCadence)
		for _, act := range controlplane.PlanSlowReplicaRebalance(st, now, cfg) {
			if act.OldNodeID == "n3" {
				t.Fatalf("cycle %d: Slow Loop evicted sole az-3 node n3, violating 3-AZ anti-affinity: %+v", cycle, act)
			}
			applyPlannedActionToState(t, st, act, now)
		}
		assert3AZSafety(t, st)
	}
}

type mockAutoBalanceExecutor struct {
	controlplane.NoopExecutor
	mu             sync.Mutex
	events         []string
	failPhase      string
	hydrateDelay   time.Duration
	inFlightHydr   atomic.Int32
	maxConcurrent  atomic.Int32
	purged         []string
	abortedLearner []string
}

func (m *mockAutoBalanceExecutor) record(ev string) {
	m.mu.Lock()
	m.events = append(m.events, ev)
	m.mu.Unlock()
}

func (m *mockAutoBalanceExecutor) TransferLease(_ context.Context, part *controlplane.PartitionDescriptor, newPrimary string, _ uint64) error {
	m.record("transfer-lease:" + part.PartitionID + "->" + newPrimary)
	return nil
}

func (m *mockAutoBalanceExecutor) AddReplicaLearner(_ context.Context, part *controlplane.PartitionDescriptor, newNodeID string) error {
	m.record("add-learner:" + part.PartitionID + ":" + newNodeID)
	m.mu.Lock()
	fail := m.failPhase == "add-learner"
	m.mu.Unlock()
	if fail {
		return errors.New("injected add-learner error")
	}
	return nil
}

func (m *mockAutoBalanceExecutor) WaitReplicaLearnerHydrated(ctx context.Context, part *controlplane.PartitionDescriptor, newNodeID string) error {
	cur := m.inFlightHydr.Add(1)
	for {
		prev := m.maxConcurrent.Load()
		if cur <= prev || m.maxConcurrent.CompareAndSwap(prev, cur) {
			break
		}
	}
	defer m.inFlightHydr.Add(-1)

	m.record("hydrate:" + part.PartitionID + ":" + newNodeID)
	m.mu.Lock()
	delay := m.hydrateDelay
	fail := m.failPhase == "hydrate"
	m.mu.Unlock()
	if delay > 0 {
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	if fail {
		return errors.New("injected hydration crash")
	}
	return nil
}

func (m *mockAutoBalanceExecutor) PromoteReplicaLearner(_ context.Context, part *controlplane.PartitionDescriptor, newNodeID string) error {
	m.record("promote-learner:" + part.PartitionID + ":" + newNodeID)
	return nil
}

func (m *mockAutoBalanceExecutor) RemoveReplicaVoter(_ context.Context, part *controlplane.PartitionDescriptor, oldNodeID string) error {
	m.record("remove-voter:" + part.PartitionID + ":" + oldNodeID)
	return nil
}

func (m *mockAutoBalanceExecutor) PurgeRangeKeys(_ context.Context, part *controlplane.PartitionDescriptor, oldNodeID string) error {
	m.record("purge-keys:" + part.PartitionID + ":" + oldNodeID)
	m.mu.Lock()
	fail := m.failPhase == "purge-keys"
	if !fail {
		m.purged = append(m.purged, part.PartitionID+":"+oldNodeID)
	}
	m.mu.Unlock()
	if fail {
		return errors.New("injected post-promote purge failure")
	}
	return nil
}

func (m *mockAutoBalanceExecutor) AbortReplicaLearner(_ context.Context, part *controlplane.PartitionDescriptor, learnerNodeID string) error {
	m.record("abort-learner:" + part.PartitionID + ":" + learnerNodeID)
	m.mu.Lock()
	m.abortedLearner = append(m.abortedLearner, part.PartitionID+":"+learnerNodeID)
	m.mu.Unlock()
	return nil
}

func TestAutoBalancer_ControllerLearnerStagedMoveAndCrashRecovery(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	var nowMu sync.Mutex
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

	store := controlplane.NewMemoryStore()
	exec := &mockAutoBalanceExecutor{}
	abCfg := controlplane.DefaultAutoBalancerConfig()
	abCfg.MoveCooldown = 2 * time.Minute
	pCfg := controlplane.DefaultPlannerConfig()
	pCfg.AutoBalancer = &abCfg

	ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store:             store,
		Executor:          exec,
		PlannerConfig:     pCfg,
		MigrationLeaseTTL: 100 * time.Millisecond,
		Clock:             clock,
	})
	if err != nil {
		t.Fatalf("NewController: %v", err)
	}

	for i, spec := range []struct{ id, az string }{
		{"n1", "az-1"}, {"n2", "az-2"}, {"n3", "az-3"}, {"n4", "az-4"},
	} {
		if _, err := ctrl.RegisterNode(ctx, controlplane.NodeInfo{
			NodeID: spec.id, AZ: spec.az, Addr: fmt.Sprintf("10.0.%d.1:7000", i+1),
			Role: controlplane.NodeRoleCombined, CapacityPartitions: 100, DiskCapacityBytes: 100 << 30,
		}); err != nil {
			t.Fatalf("RegisterNode %s: %v", spec.id, err)
		}
	}

	// Seed 4 partitions on {n1, n2, n3} with n4 completely empty and all leases on n1.
	st, tok, err := store.Load(ctx)
	if err != nil {
		t.Fatalf("store.Load: %v", err)
	}
	past := now.Add(-10 * time.Minute)
	for i := 1; i <= 4; i++ {
		pid := fmt.Sprintf("p%d", i)
		st.Partitions[pid] = &controlplane.PartitionDescriptor{
			PartitionID:       pid,
			Tier:              controlplane.TierHot,
			Epoch:             1,
			PrimaryNodeID:     "n1",
			ReplicaNodeIDs:    []string{"n2", "n3"},
			SafekeeperNodeIDs: []string{"n1", "n2", "n3"},
			State:             controlplane.PartitionActive,
			LastMovedAt:       past,
			LastWriteAt:       now,
			RangeLoad: &controlplane.RangeLoadStats{
				RangeID: uint64(i), PartitionID: pid, RangeEpoch: 1,
				ApproxSizeBytes: 32 << 20, ReadQPS10s: 200, ReadQPS5m: 200,
				WriteQPS10s: 100, WriteQPS5m: 100, LastActiveUnixNano: now.UnixNano(),
			},
			Version: 1,
		}
	}
	st.Version++
	if _, err := store.CompareAndSwap(ctx, tok, st); err != nil {
		t.Fatalf("seed CAS: %v", err)
	}

	// Inject hydration crash on first slow move -> MUST abort learner and roll back to PartitionActive!
	exec.mu.Lock()
	exec.failPhase = "hydrate"
	exec.mu.Unlock()
	_, _ = ctrl.ReconcileOnce(ctx)

	exec.mu.Lock()
	abortedCount := len(exec.abortedLearner)
	exec.mu.Unlock()
	if abortedCount == 0 {
		t.Fatalf("expected AbortReplicaLearner to be called on mid-hydration failure")
	}
	parts, err := ctrl.ListPartitions(ctx)
	if err != nil {
		t.Fatalf("ListPartitions: %v", err)
	}
	for _, p := range parts {
		if p.State != controlplane.PartitionActive {
			t.Fatalf("partition %q wedged in %q after pre-promotion hydration failure", p.PartitionID, p.State)
		}
	}

	// Clear hydration error, inject post-promotion purge error -> MUST keep PartitionMigrating + MigrationIrreversible=true, then resume cleanly!
	advance(3 * time.Minute)
	for _, id := range []string{"n1", "n2", "n3", "n4"} {
		_, _ = ctrl.Heartbeat(ctx, controlplane.HeartbeatRequest{NodeID: id})
	}
	exec.mu.Lock()
	exec.failPhase = "purge-keys"
	exec.mu.Unlock()
	_, _ = ctrl.ReconcileOnce(ctx)

	parts, _ = ctrl.ListPartitions(ctx)
	migratingCount := 0
	for _, p := range parts {
		if p.State == controlplane.PartitionMigrating && p.MigrationIrreversible {
			migratingCount++
		}
	}
	if migratingCount == 0 {
		t.Fatalf("expected PartitionMigrating + MigrationIrreversible=true after post-promote purge failure")
	}

	// Clear purge failure, expire lease, and verify idempotent resume completes PurgeRangeKeys and returns PartitionActive!
	advance(200 * time.Millisecond)
	for _, id := range []string{"n1", "n2", "n3", "n4"} {
		_, _ = ctrl.Heartbeat(ctx, controlplane.HeartbeatRequest{NodeID: id})
	}
	exec.mu.Lock()
	exec.failPhase = ""
	exec.mu.Unlock()
	if _, err := ctrl.ReconcileOnce(ctx); err != nil {
		t.Fatalf("resume ReconcileOnce: %v", err)
	}
	parts, _ = ctrl.ListPartitions(ctx)
	for _, p := range parts {
		if p.State != controlplane.PartitionActive {
			t.Fatalf("partition %q still %q after idempotent resume", p.PartitionID, p.State)
		}
	}
	exec.mu.Lock()
	purged := append([]string(nil), exec.purged...)
	exec.mu.Unlock()
	if len(purged) == 0 {
		t.Fatalf("expected PurgeRangeKeys to complete on resume")
	}

	// Verify Controller.DrainNode & UndrainNode preserve draining state across Heartbeat!
	drained, err := ctrl.DrainNode(ctx, "n1")
	if err != nil || drained.Health != controlplane.NodeDraining {
		t.Fatalf("DrainNode n1: node=%+v err=%v", drained, err)
	}
	hbDrained, err := ctrl.Heartbeat(ctx, controlplane.HeartbeatRequest{NodeID: "n1"})
	if err != nil || hbDrained.Health != controlplane.NodeDraining {
		t.Fatalf("Heartbeat overwrote NodeDraining: node=%+v err=%v", hbDrained, err)
	}
	undrained, err := ctrl.UndrainNode(ctx, "n1")
	if err != nil || undrained.Health != controlplane.NodeHealthy {
		t.Fatalf("UndrainNode n1: node=%+v err=%v", undrained, err)
	}
}

func TestAutoBalancer_CompositeLoadScoreAndScoreImbalance(t *testing.T) {
	cfg := controlplane.DefaultAutoBalancerConfig()
	means := controlplane.ClusterLoadMeans{
		DiskBytes:  1000,
		WriteQPS:   500,
		ReadQPS:    1000,
		RangeCount: 20,
	}
	avg := controlplane.NodeLoad{DiskBytes: 1000, WriteQPS: 500, ReadQPS: 1000, RangeCount: 20}
	if got := controlplane.CompositeLoadScore(avg, means, cfg); math.Abs(got-1.0) > 1e-9 {
		t.Fatalf("average node CompositeLoadScore = %v, want 1.0", got)
	}
	empty := controlplane.NodeLoad{}
	if got := controlplane.CompositeLoadScore(empty, means, cfg); got != 0 {
		t.Fatalf("empty node CompositeLoadScore = %v, want 0.0", got)
	}
	if imb := controlplane.ScoreImbalance([]float64{1.0, 1.0, 1.0}); imb != 0 {
		t.Fatalf("balanced ScoreImbalance = %v, want 0", imb)
	}
	if imb := controlplane.ScoreImbalance([]float64{1.5, 0.5}); math.Abs(imb-0.5) > 1e-9 {
		t.Fatalf("skewed ScoreImbalance = %v, want 0.5", imb)
	}
}

func BenchmarkAutoBalancer_Plan5000Ranges50Nodes(b *testing.B) {
	now := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	cfg := controlplane.DefaultAutoBalancerConfig()
	st := controlplane.NewClusterState()

	const (
		numNodes  = 50
		numRanges = 5000
		numAZs    = 5
	)
	nodeIDs := make([]string, numNodes)
	for i := 0; i < numNodes; i++ {
		id := fmt.Sprintf("node-%02d", i)
		nodeIDs[i] = id
		st.Nodes[id] = &controlplane.NodeInfo{
			NodeID:             id,
			AZ:                 fmt.Sprintf("az-%d", i%numAZs),
			Role:               controlplane.NodeRoleCombined,
			CapacityPartitions: 2000,
			DiskCapacityBytes:  4 << 40, // 4 TiB
			LastHeartbeat:      now,
			Health:             controlplane.NodeHealthy,
		}
	}
	sort.Strings(nodeIDs)

	past := now.Add(-10 * time.Minute)
	// Place 5,000 ranges skewed onto the first 40 nodes (leaving nodes 40..49 newly joined / empty)
	// with Zipfian QPS hotspots so BOTH Fast Loop and Slow Loop do real planning work!
	for i := 0; i < numRanges; i++ {
		pid := fmt.Sprintf("range-%05d", i+1)
		n0 := i % 40
		// Pick 2 followers in distinct AZs within the first 40 nodes.
		n1 := (n0 + 1) % 40
		n2 := (n0 + 2) % 40
		if st.Nodes[nodeIDs[n0]].AZ == st.Nodes[nodeIDs[n1]].AZ {
			n1 = (n1 + 1) % 40
		}
		for st.Nodes[nodeIDs[n2]].AZ == st.Nodes[nodeIDs[n0]].AZ || st.Nodes[nodeIDs[n2]].AZ == st.Nodes[nodeIDs[n1]].AZ {
			n2 = (n2 + 1) % 40
		}
		// Concentrate hot leases on nodes 0..9.
		primIdx := n0
		if i%3 == 0 {
			primIdx = i % 10
			if primIdx == n1 || primIdx == n2 {
				primIdx = n0
			} else {
				n0 = primIdx
				n1 = (primIdx + 1) % 40
				n2 = (primIdx + 2) % 40
			}
		}
		sz := uint64(16+(i%48)) << 20
		wqps := zipfQPS(i%200, 300.0)
		rqps := zipfQPS(i%200, 600.0)
		st.Partitions[pid] = &controlplane.PartitionDescriptor{
			PartitionID:       pid,
			Tier:              controlplane.TierHot,
			Epoch:             1,
			PrimaryNodeID:     nodeIDs[n0],
			ReplicaNodeIDs:    []string{nodeIDs[n1], nodeIDs[n2]},
			SafekeeperNodeIDs: []string{nodeIDs[n0], nodeIDs[n1], nodeIDs[n2]},
			State:             controlplane.PartitionActive,
			LastMovedAt:       past,
			LastWriteAt:       now,
			WriteOpsPerSec:    wqps,
			RangeLoad: &controlplane.RangeLoadStats{
				RangeID:            uint64(i + 1),
				PartitionID:        pid,
				RangeEpoch:         1,
				ApproxSizeBytes:    sz,
				ReadQPS10s:         rqps,
				ReadQPS5m:          rqps,
				WriteQPS10s:        wqps,
				WriteQPS5m:         wqps,
				LastActiveUnixNano: now.UnixNano(),
			},
			Version: 1,
		}
		st.Nodes[nodeIDs[n0]].DiskUsedBytes += sz
		st.Nodes[nodeIDs[n1]].DiskUsedBytes += sz
		st.Nodes[nodeIDs[n2]].DiskUsedBytes += sz
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		fActs := controlplane.PlanFastLeaseBalance(st, now, cfg)
		sActs := controlplane.PlanSlowReplicaRebalance(st, now, cfg)
		if len(fActs) == 0 && len(sActs) == 0 {
			b.Fatalf("expected non-empty actions on skewed 5000-range cluster")
		}
	}
}

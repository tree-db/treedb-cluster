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
	// Advisory A1: NaN/Inf inputs MUST never propagate NaN/Inf.
	poisonCfg := controlplane.AutoBalancerConfig{
		HotspotQPSMultiplier: math.NaN(),
		MinImprovementRatio:  math.Inf(1),
		MaxDiskUtilization:   math.NaN(),
		DiskWeight:           math.NaN(),
		WriteQPSWeight:       math.Inf(1),
		ReadQPSWeight:        -5,
		RangeCountWeight:     math.NaN(),
	}
	poisonLoad := controlplane.NodeLoad{DiskBytes: math.NaN(), WriteQPS: math.Inf(1), ReadQPS: 100, RangeCount: 10}
	if s := controlplane.CompositeLoadScore(poisonLoad, means, poisonCfg); math.IsNaN(s) || math.IsInf(s, 0) {
		t.Fatalf("CompositeLoadScore returned non-finite %v on NaN/Inf input", s)
	}
	if imb := controlplane.ScoreImbalance([]float64{math.NaN(), 1.0, math.Inf(1), 2.0}); math.IsNaN(imb) || math.IsInf(imb, 0) {
		t.Fatalf("ScoreImbalance returned non-finite %v on NaN/Inf input", imb)
	}
}

type prePromoteInspectExecutor struct {
	mockAutoBalanceExecutor
	store                 controlplane.MetadataStore
	partID                string
	sawIrreversibleBefore atomic.Bool
	failAfterPromote      atomic.Bool
}

func (e *prePromoteInspectExecutor) PromoteReplicaLearner(ctx context.Context, part *controlplane.PartitionDescriptor, newNodeID string) error {
	if st, _, err := e.store.Load(ctx); err == nil && st != nil {
		if p := st.Partitions[e.partID]; p != nil && p.MigrationIrreversible {
			e.sawIrreversibleBefore.Store(true)
		}
	}
	if err := e.mockAutoBalanceExecutor.PromoteReplicaLearner(ctx, part, newNodeID); err != nil {
		return err
	}
	return nil
}

func (e *prePromoteInspectExecutor) RemoveReplicaVoter(ctx context.Context, part *controlplane.PartitionDescriptor, oldNodeID string) error {
	e.record("remove-voter:" + part.PartitionID + ":" + oldNodeID)
	if e.failAfterPromote.Load() {
		return errors.New("simulated crash immediately after PromoteReplicaLearner")
	}
	return nil
}

func TestAutoBalancer_PostPromoteCrashAndIrreversibleResume(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 25, 13, 0, 0, 0, time.UTC)
	var nowMu sync.Mutex
	clock := func() time.Time { nowMu.Lock(); defer nowMu.Unlock(); return now }
	advance := func(d time.Duration) { nowMu.Lock(); now = now.Add(d); nowMu.Unlock() }

	store := controlplane.NewMemoryStore()
	exec := &prePromoteInspectExecutor{store: store, partID: "p-irrev"}
	exec.failAfterPromote.Store(true)

	abCfg := controlplane.DefaultAutoBalancerConfig()
	pCfg := controlplane.DefaultPlannerConfig()
	pCfg.AutoBalancer = &abCfg

	ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store: store, Executor: exec, PlannerConfig: pCfg,
		MigrationLeaseTTL: 50 * time.Millisecond, Clock: clock,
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
	st, tok, _ := store.Load(ctx)
	st.Partitions["p-irrev"] = &controlplane.PartitionDescriptor{
		PartitionID: "p-irrev", Tier: controlplane.TierHot, Epoch: 1,
		PrimaryNodeID: "n1", ReplicaNodeIDs: []string{"n2", "n3"}, SafekeeperNodeIDs: []string{"n1", "n2", "n3"},
		State: controlplane.PartitionActive, LastMovedAt: now.Add(-10 * time.Minute), LastWriteAt: now,
		RangeLoad: &controlplane.RangeLoadStats{
			RangeID: 1, PartitionID: "p-irrev", RangeEpoch: 1,
			ApproxSizeBytes: 64 << 20, WriteQPS5m: 100, WriteQPS10s: 100,
		},
		Version: 1,
	}
	st.Nodes["n2"].Health = controlplane.NodeDraining
	st.Version++
	if _, err := store.CompareAndSwap(ctx, tok, st); err != nil {
		t.Fatalf("seed CAS: %v", err)
	}

	// Attempt 1 crashes immediately after PromoteReplicaLearner (in RemoveReplicaVoter).
	_, _ = ctrl.ReconcileOnce(ctx)
	if !exec.sawIrreversibleBefore.Load() {
		t.Fatalf("MigrationIrreversible=true MUST be CAS-persisted BEFORE PromoteReplicaLearner executes")
	}
	mid, err := ctrl.GetPartition(ctx, "p-irrev")
	if err != nil {
		t.Fatalf("GetPartition mid: %v", err)
	}
	if mid.State != controlplane.PartitionMigrating || !mid.MigrationIrreversible {
		t.Fatalf("expected PartitionMigrating + MigrationIrreversible=true after post-promote crash, got %+v", mid)
	}

	// Even if target n4 becomes NodeDead before recovery, irreversible migration MUST NOT roll back!
	advance(100 * time.Millisecond)
	st2, tok2, _ := store.Load(ctx)
	st2.Nodes["n4"].Health = controlplane.NodeDead
	st2.Version++
	_, _ = store.CompareAndSwap(ctx, tok2, st2)

	exec.mu.Lock()
	exec.events = nil
	exec.abortedLearner = nil
	exec.mu.Unlock()
	exec.failAfterPromote.Store(false)

	// Resume MUST skip AddReplicaLearner/WaitReplicaLearnerHydrated/AbortReplicaLearner
	// and complete PromoteReplicaLearner -> RemoveReplicaVoter -> PurgeRangeKeys!
	if _, err := ctrl.ReconcileOnce(ctx); err != nil {
		t.Fatalf("resume ReconcileOnce: %v", err)
	}
	exec.mu.Lock()
	evs := append([]string(nil), exec.events...)
	aborts := append([]string(nil), exec.abortedLearner...)
	exec.mu.Unlock()
	if len(aborts) != 0 {
		t.Fatalf("irreversible resume MUST NEVER call AbortReplicaLearner, got %v", aborts)
	}
	for _, ev := range evs {
		if len(ev) >= 11 && (ev[:11] == "add-learner" || ev[:7] == "hydrate") {
			t.Fatalf("irreversible resume MUST skip add-learner/hydrate, got events=%v", evs)
		}
	}
	final, err := ctrl.GetPartition(ctx, "p-irrev")
	if err != nil || final.State != controlplane.PartitionActive {
		t.Fatalf("expected PartitionActive after irreversible resume, got %+v err=%v", final, err)
	}
}

func TestAutoBalancer_DrainRejectsDeadAndUndrainDerivesStaleHealth(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 25, 14, 0, 0, 0, time.UTC)
	var nowMu sync.Mutex
	clock := func() time.Time { nowMu.Lock(); defer nowMu.Unlock(); return now }
	advance := func(d time.Duration) { nowMu.Lock(); now = now.Add(d); nowMu.Unlock() }

	if !controlplane.NodeDraining.Valid() {
		t.Fatalf("NodeDraining.Valid() must be true")
	}

	store := controlplane.NewMemoryStore()
	ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store: store, SuspectTimeout: 10 * time.Second, DeadTimeout: 30 * time.Second, Clock: clock,
	})
	if err != nil {
		t.Fatalf("NewController: %v", err)
	}
	for _, id := range []string{"n1", "n2"} {
		if _, err := ctrl.RegisterNode(ctx, controlplane.NodeInfo{
			NodeID: id, AZ: "az-" + id, Role: controlplane.NodeRoleCombined,
		}); err != nil {
			t.Fatalf("RegisterNode %s: %v", id, err)
		}
	}

	// Drain n1 while healthy, advance 15s (Suspect) -> UndrainNode MUST derive NodeSuspect without forging LastHeartbeat.
	if _, err := ctrl.DrainNode(ctx, "n1"); err != nil {
		t.Fatalf("DrainNode n1: %v", err)
	}
	advance(15 * time.Second)
	undrainedSuspect, err := ctrl.UndrainNode(ctx, "n1")
	if err != nil {
		t.Fatalf("UndrainNode n1 suspect: %v", err)
	}
	if undrainedSuspect.Health != controlplane.NodeSuspect {
		t.Fatalf("expected UndrainNode after SuspectTimeout to derive NodeSuspect, got %q", undrainedSuspect.Health)
	}

	// Drain n2, advance 40s (Dead) -> UndrainNode MUST derive NodeDead!
	if _, err := ctrl.DrainNode(ctx, "n2"); err != nil {
		t.Fatalf("DrainNode n2: %v", err)
	}
	advance(40 * time.Second)
	undrainedDead, err := ctrl.UndrainNode(ctx, "n2")
	if err != nil {
		t.Fatalf("UndrainNode n2 dead: %v", err)
	}
	if undrainedDead.Health != controlplane.NodeDead {
		t.Fatalf("expected UndrainNode after DeadTimeout to derive NodeDead, got %q", undrainedDead.Health)
	}

	// DrainNode on NodeDead MUST fail closed with ErrConflict!
	if _, err := ctrl.DrainNode(ctx, "n2"); !errors.Is(err, controlplane.ErrConflict) {
		t.Fatalf("expected ErrConflict when draining dead node n2, got %v", err)
	}
}

func TestAutoBalancer_TransferLeaseRejectsUnpromotedLearner(t *testing.T) {
	now := time.Date(2026, 12, 25, 15, 0, 0, 0, time.UTC)
	st := makeAutoBalancer3NodeCluster(now, 1, 16<<20)
	// Drain n1 so Fast Loop wants to evacuate lease off n1 to {n2, n3}; mark n2 as unpromoted learner!
	st.Nodes["n1"].Health = controlplane.NodeDraining
	// Make n3 also draining so ONLY unpromoted learner n2 looks healthy -> MUST NOT transfer lease to learner n2!
	st.Nodes["n3"].Health = controlplane.NodeDraining

	abCfg := controlplane.DefaultAutoBalancerConfig()
	pCfg := controlplane.DefaultPlannerConfig()
	pCfg.AutoBalancer = &abCfg
	planner := controlplane.NewPlanner(pCfg)

	learners := map[string][]string{"r-001": {"n2"}}
	actions := planner.PlanReconcileWithLearners(st, now, learners)
	for _, act := range actions {
		if act.Type == controlplane.ActionTransferLease && act.NewNodeID == "n2" {
			t.Fatalf("ActionTransferLease targeted unpromoted learner n2: %+v", act)
		}
	}
}

func TestAutoBalancer_PreservesAZWithDeadOrDrainingMember(t *testing.T) {
	now := time.Date(2026, 12, 25, 16, 0, 0, 0, time.UTC)
	st := controlplane.NewClusterState()
	// Healthy AZs: az-1 (n1, n1b) and az-2 (n2). az-3 only has dead n3!
	st.Nodes["n1"] = &controlplane.NodeInfo{NodeID: "n1", AZ: "az-1", Role: controlplane.NodeRoleCombined, CapacityPartitions: 100, DiskCapacityBytes: 100 << 30, Health: controlplane.NodeHealthy, LastHeartbeat: now}
	st.Nodes["n1b"] = &controlplane.NodeInfo{NodeID: "n1b", AZ: "az-1", Role: controlplane.NodeRoleCombined, CapacityPartitions: 100, DiskCapacityBytes: 100 << 30, Health: controlplane.NodeHealthy, LastHeartbeat: now}
	st.Nodes["n2"] = &controlplane.NodeInfo{NodeID: "n2", AZ: "az-2", Role: controlplane.NodeRoleCombined, CapacityPartitions: 100, DiskCapacityBytes: 100 << 30, Health: controlplane.NodeHealthy, LastHeartbeat: now}
	st.Nodes["n3"] = &controlplane.NodeInfo{NodeID: "n3", AZ: "az-3", Role: controlplane.NodeRoleCombined, CapacityPartitions: 100, DiskCapacityBytes: 100 << 30, Health: controlplane.NodeDead, LastHeartbeat: now.Add(-5 * time.Minute)}
	st.Nodes["n4"] = &controlplane.NodeInfo{NodeID: "n4", AZ: "az-1", Role: controlplane.NodeRoleCombined, CapacityPartitions: 100, DiskCapacityBytes: 100 << 30, Health: controlplane.NodeDraining, LastHeartbeat: now}

	// Make n2 slightly more loaded than n1b so a buggy AZ check that counts dead az-3
	// as a "covered" AZ would prefer n1b (duplicating az-1!) over uncovered healthy az-2 (n2).
	st.Nodes["n2"].DiskUsedBytes = 10 << 20
	st.Partitions["p-az-dead"] = &controlplane.PartitionDescriptor{
		PartitionID: "p-az-dead", Tier: controlplane.TierHot, Epoch: 1,
		PrimaryNodeID: "n1", ReplicaNodeIDs: []string{"n3", "n4"}, SafekeeperNodeIDs: []string{"n1", "n3", "n4"},
		State: controlplane.PartitionActive, LastMovedAt: now.Add(-10 * time.Minute), LastWriteAt: now,
		RangeLoad: &controlplane.RangeLoadStats{RangeID: 1, PartitionID: "p-az-dead", RangeEpoch: 1, ApproxSizeBytes: 16 << 20},
		Version:   1,
	}

	acts := controlplane.PlanSlowReplicaRebalance(st, now, controlplane.DefaultAutoBalancerConfig())
	if len(acts) != 1 || acts[0].Type != controlplane.ActionMoveReplica || acts[0].OldNodeID != "n4" {
		t.Fatalf("expected 1 ActionMoveReplica off draining n4, got %+v", acts)
	}
	if acts[0].NewNodeID != "n2" {
		t.Fatalf("expected move to uncovered healthy az-2 (n2), NOT duplicate az-1 (%s): %+v", acts[0].NewNodeID, acts[0])
	}
}

func TestAutoBalancer_ConcurrentHydrationSlotSaturation(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 25, 17, 0, 0, 0, time.UTC)
	store := controlplane.NewMemoryStore()
	exec := &mockAutoBalanceExecutor{hydrateDelay: 40 * time.Millisecond}

	abCfg := controlplane.DefaultAutoBalancerConfig()
	abCfg.MaxConcurrentHydrationsPerNode = 1
	pCfg := controlplane.DefaultPlannerConfig()
	pCfg.AutoBalancer = &abCfg

	ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store: store, Executor: exec, PlannerConfig: pCfg,
		Clock: func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewController: %v", err)
	}
	for _, spec := range []struct{ id, az string }{
		{"n1", "az-1"}, {"n2", "az-2"}, {"n3", "az-3"}, {"n4", "az-4"},
	} {
		if _, err := ctrl.RegisterNode(ctx, controlplane.NodeInfo{
			NodeID: spec.id, AZ: spec.az, Role: controlplane.NodeRoleCombined,
			CapacityPartitions: 100, DiskCapacityBytes: 100 << 30,
		}); err != nil {
			t.Fatalf("RegisterNode %s: %v", spec.id, err)
		}
	}
	st, tok, _ := store.Load(ctx)
	for i := 1; i <= 4; i++ {
		pid := fmt.Sprintf("p-hydr-%d", i)
		st.Partitions[pid] = &controlplane.PartitionDescriptor{
			PartitionID: pid, Tier: controlplane.TierHot, Epoch: 1,
			PrimaryNodeID: "n1", ReplicaNodeIDs: []string{"n2", "n3"}, SafekeeperNodeIDs: []string{"n1", "n2", "n3"},
			State: controlplane.PartitionActive, LastMovedAt: now.Add(-10 * time.Minute), LastWriteAt: now,
			RangeLoad: &controlplane.RangeLoadStats{RangeID: uint64(i), PartitionID: pid, RangeEpoch: 1, ApproxSizeBytes: 16 << 20},
			Version:   1,
		}
	}
	st.Version++
	_, _ = store.CompareAndSwap(ctx, tok, st)

	var wg sync.WaitGroup
	for g := 0; g < 3; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = ctrl.ReconcileOnce(ctx)
		}()
	}
	wg.Wait()

	if peak := exec.maxConcurrent.Load(); peak != 1 {
		t.Fatalf("concurrent hydrations targeting n4 expected peak=1 (at least 1 ran and cap=1 enforced), got peak=%d", peak)
	}
}

func TestAutoBalancer_StrictPriorityOrderingAndSharedBudget(t *testing.T) {
	now := time.Date(2026, 12, 25, 18, 0, 0, 0, time.UTC)
	st := controlplane.NewClusterState()
	const capBytes = 1000 << 20
	nodes := []controlplane.NodeInfo{
		{NodeID: "n-a1", AZ: "az-a", Role: controlplane.NodeRoleCombined, CapacityPartitions: 100, DiskCapacityBytes: capBytes, Health: controlplane.NodeHealthy, LastHeartbeat: now},
		{NodeID: "n-b1", AZ: "az-b", Role: controlplane.NodeRoleCombined, CapacityPartitions: 100, DiskCapacityBytes: capBytes, Health: controlplane.NodeHealthy, LastHeartbeat: now},
		{NodeID: "n-c1", AZ: "az-c", Role: controlplane.NodeRoleCombined, CapacityPartitions: 100, DiskCapacityBytes: capBytes, Health: controlplane.NodeHealthy, LastHeartbeat: now},
		{NodeID: "n-d1", AZ: "az-d", Role: controlplane.NodeRoleCombined, CapacityPartitions: 100, DiskCapacityBytes: capBytes, Health: controlplane.NodeHealthy, LastHeartbeat: now},
		{NodeID: "n-dead", AZ: "az-e", Role: controlplane.NodeRoleCombined, CapacityPartitions: 100, DiskCapacityBytes: capBytes, Health: controlplane.NodeDead, LastHeartbeat: now.Add(-5 * time.Minute)},
		{NodeID: "n-drain", AZ: "az-f", Role: controlplane.NodeRoleCombined, CapacityPartitions: 100, DiskCapacityBytes: capBytes, Health: controlplane.NodeDraining, LastHeartbeat: now},
		{NodeID: "sk-over", AZ: "az-g", Role: controlplane.NodeRoleSafekeeper, DiskUsedBytes: 900 << 20, DiskCapacityBytes: capBytes, Health: controlplane.NodeHealthy, LastHeartbeat: now},
	}
	for _, n := range nodes {
		cp := n
		st.Nodes[n.NodeID] = &cp
	}

	past := now.Add(-30 * time.Minute)
	// Name partitions so lexicographical order is OPPOSITE to priority order!
	// 1. "a-tier" (Priority 2: idle Hot->Cold)
	st.Partitions["a-tier"] = &controlplane.PartitionDescriptor{
		PartitionID: "a-tier", Tier: controlplane.TierHot, Epoch: 1,
		PrimaryNodeID: "n-a1", ReplicaNodeIDs: []string{"n-b1", "n-c1"}, SafekeeperNodeIDs: []string{"n-a1", "n-b1", "n-c1"},
		State: controlplane.PartitionActive, LastMovedAt: past, LastWriteAt: past,
		RangeLoad: &controlplane.RangeLoadStats{RangeID: 1, PartitionID: "a-tier", RangeEpoch: 1, ApproxSizeBytes: 10 << 20},
	}
	// 2. "b-az" (Priority 1c: AZ violation — primary & replica both in az-a? Use n-a1 + n-a2? Put SK duplicate or compute duplicate!)
	st.Nodes["n-a2"] = &controlplane.NodeInfo{NodeID: "n-a2", AZ: "az-a", Role: controlplane.NodeRoleCombined, CapacityPartitions: 100, DiskCapacityBytes: capBytes, Health: controlplane.NodeHealthy, LastHeartbeat: now}
	st.Partitions["b-az"] = &controlplane.PartitionDescriptor{
		PartitionID: "b-az", Tier: controlplane.TierHot, Epoch: 1,
		PrimaryNodeID: "n-a1", ReplicaNodeIDs: []string{"n-a2", "n-b1"}, SafekeeperNodeIDs: []string{"n-a1", "n-b1", "n-c1"},
		State: controlplane.PartitionActive, LastMovedAt: past, LastWriteAt: now, WriteOpsPerSec: 20,
		RangeLoad: &controlplane.RangeLoadStats{RangeID: 2, PartitionID: "b-az", RangeEpoch: 1, ApproxSizeBytes: 10 << 20, WriteQPS10s: 20, WriteQPS5m: 20},
	}
	// 3. "c-drain" (Priority 1b: draining primary lease + draining replica)
	st.Partitions["c-drain"] = &controlplane.PartitionDescriptor{
		PartitionID: "c-drain", Tier: controlplane.TierHot, Epoch: 1,
		PrimaryNodeID: "n-drain", ReplicaNodeIDs: []string{"n-a1", "n-b1"}, SafekeeperNodeIDs: []string{"n-drain", "n-a1", "n-b1"},
		State: controlplane.PartitionActive, LastMovedAt: past, LastWriteAt: now, WriteOpsPerSec: 20,
		RangeLoad: &controlplane.RangeLoadStats{RangeID: 3, PartitionID: "c-drain", RangeEpoch: 1, ApproxSizeBytes: 10 << 20, WriteQPS10s: 20, WriteQPS5m: 20},
	}
	// 4. "d-sk-over" (Priority 1b: disaggregated overloaded Safekeeper!)
	st.Partitions["d-sk-over"] = &controlplane.PartitionDescriptor{
		PartitionID: "d-sk-over", Tier: controlplane.TierHot, Epoch: 1,
		PrimaryNodeID: "n-a1", ReplicaNodeIDs: []string{"n-b1", "n-c1"}, SafekeeperNodeIDs: []string{"sk-over", "n-b1", "n-c1"},
		State: controlplane.PartitionActive, LastMovedAt: past, LastWriteAt: now, WriteOpsPerSec: 20,
		RangeLoad: &controlplane.RangeLoadStats{RangeID: 4, PartitionID: "d-sk-over", RangeEpoch: 1, ApproxSizeBytes: 10 << 20, WriteQPS10s: 20, WriteQPS5m: 20},
	}
	// 5. "z-dead" (Priority 0: dead primary — MUST come FIRST despite lexicographically last ID!)
	st.Partitions["z-dead"] = &controlplane.PartitionDescriptor{
		PartitionID: "z-dead", Tier: controlplane.TierHot, Epoch: 1,
		PrimaryNodeID: "n-dead", ReplicaNodeIDs: []string{"n-a1", "n-b1"}, SafekeeperNodeIDs: []string{"n-a1", "n-b1", "n-c1"},
		State: controlplane.PartitionActive, LastMovedAt: past, LastWriteAt: now, WriteOpsPerSec: 20,
		RangeLoad: &controlplane.RangeLoadStats{RangeID: 5, PartitionID: "z-dead", RangeEpoch: 1, ApproxSizeBytes: 10 << 20, WriteQPS10s: 20, WriteQPS5m: 20},
	}

	abCfg := controlplane.DefaultAutoBalancerConfig()
	abCfg.MaxConcurrentHydrationsPerNode = 1
	pCfg := controlplane.DefaultPlannerConfig()
	pCfg.AutoBalancer = &abCfg
	planner := controlplane.NewPlanner(pCfg)

	actions := planner.PlanReconcileWithLearners(st, now, nil)
	idxOf := func(pid string, typ controlplane.ActionType) int {
		for i, a := range actions {
			if a.PartitionID == pid && a.Type == typ {
				return i
			}
		}
		return -1
	}

	iDead := idxOf("z-dead", controlplane.ActionFailoverPrimary)
	iDrain := idxOf("c-drain", controlplane.ActionTransferLease)
	iSKOver := idxOf("d-sk-over", controlplane.ActionReplaceSafekeeper)
	iAZ := idxOf("b-az", controlplane.ActionReplaceReplica)
	iTier := idxOf("a-tier", controlplane.ActionMigrateTier)
	if iDead < 0 || iDrain < 0 || iSKOver < 0 || iAZ < 0 || iTier < 0 {
		t.Fatalf("missing expected priority actions (dead=%d drain=%d skOver=%d az=%d tier=%d): %+v",
			iDead, iDrain, iSKOver, iAZ, iTier, actions)
	}
	if !(iDead < iDrain && iDrain < iSKOver && iSKOver < iAZ && iAZ < iTier) {
		t.Fatalf("violated strict priority ordering dead(%d) < drain(%d) < skOver(%d) < az(%d) < tier(%d): %+v",
			iDead, iDrain, iSKOver, iAZ, iTier, actions)
	}
	// Verify shared P1->P3B hydration budget: no node exceeds MaxConcurrentHydrationsPerNode=1 across ActionMoveReplica!
	hydrByNode := make(map[string]int)
	for _, a := range actions {
		if a.Type == controlplane.ActionMoveReplica {
			hydrByNode[a.OldNodeID]++
			hydrByNode[a.NewNodeID]++
			if hydrByNode[a.OldNodeID] > 1 || hydrByNode[a.NewNodeID] > 1 {
				t.Fatalf("shared P1->P3B hydration budget violated (cap=1): %+v (all=%+v)", a, actions)
			}
		}
	}
}

type fallbackPromoterExecutor struct {
	controlplane.NoopExecutor
	mu                 sync.Mutex
	failAddReplica     bool
	droppedReplicas    []string
	addReplicaNodes    []string
	promoteSafekeepers []string
	promotePrimary     string
}

func (f *fallbackPromoterExecutor) PromoteReplicaWithReport(_ context.Context, part *controlplane.PartitionDescriptor, newPrimary string, _ uint64) (controlplane.PromoteReplicaResult, error) {
	f.mu.Lock()
	f.promoteSafekeepers = append([]string(nil), part.SafekeeperNodeIDs...)
	f.promotePrimary = newPrimary
	dropped := append([]string(nil), f.droppedReplicas...)
	f.mu.Unlock()
	return controlplane.PromoteReplicaResult{DroppedReplicaIDs: dropped}, nil
}

func (f *fallbackPromoterExecutor) AddReplica(_ context.Context, _ *controlplane.PartitionDescriptor, nodeID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.addReplicaNodes = append(f.addReplicaNodes, nodeID)
	if f.failAddReplica {
		return errors.New("injected AddReplica failure")
	}
	return nil
}

func TestAutoBalancer_ActionTransferLeaseFallbackNoPhantomReplica(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 25, 19, 0, 0, 0, time.UTC)

	runCase := func(t *testing.T, failAdd bool, drainOld bool, wantOldInReplicas bool) {
		t.Helper()
		store := controlplane.NewMemoryStore()
		exec := &fallbackPromoterExecutor{failAddReplica: failAdd}
		abCfg := controlplane.DefaultAutoBalancerConfig()
		pCfg := controlplane.DefaultPlannerConfig()
		pCfg.AutoBalancer = &abCfg
		ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
			Store: store, Executor: exec, PlannerConfig: pCfg,
			Clock: func() time.Time { return now },
		})
		if err != nil {
			t.Fatalf("NewController: %v", err)
		}
		for i, spec := range []struct{ id, az string }{
			{"n1", "az-1"}, {"n2", "az-2"}, {"n3", "az-3"},
		} {
			if _, err := ctrl.RegisterNode(ctx, controlplane.NodeInfo{
				NodeID: spec.id, AZ: spec.az, Addr: fmt.Sprintf("10.0.%d.1:7000", i+1),
				Role: controlplane.NodeRoleCombined, CapacityPartitions: 100, DiskCapacityBytes: 100 << 30,
			}); err != nil {
				t.Fatalf("RegisterNode %s: %v", spec.id, err)
			}
		}
		st, tok, _ := store.Load(ctx)
		for i, pid := range []string{"p1", "p2"} {
			st.Partitions[pid] = &controlplane.PartitionDescriptor{
				PartitionID: pid, Tier: controlplane.TierHot, Epoch: 1,
				PrimaryNodeID: "n1", ReplicaNodeIDs: []string{"n2", "n3"}, SafekeeperNodeIDs: []string{"n1", "n2", "n3"},
				State: controlplane.PartitionActive, LastMovedAt: now.Add(-10 * time.Minute), LastWriteAt: now,
				RangeLoad: &controlplane.RangeLoadStats{
					RangeID: uint64(i + 1), PartitionID: pid, RangeEpoch: 1,
					ApproxSizeBytes: 16 << 20, ReadQPS10s: 1000, WriteQPS10s: 500,
				},
				Version: 1,
			}
		}
		if drainOld {
			st.Nodes["n1"].Health = controlplane.NodeDraining
		}
		st.Version++
		if _, err := store.CompareAndSwap(ctx, tok, st); err != nil {
			t.Fatalf("seed CAS: %v", err)
		}

		if _, err := ctrl.ReconcileOnce(ctx); err != nil {
			t.Fatalf("ReconcileOnce: %v", err)
		}
		got, err := ctrl.GetPartition(ctx, "p1")
		if err != nil {
			t.Fatalf("GetPartition: %v", err)
		}
		if got.PrimaryNodeID == "n1" {
			t.Fatalf("expected lease transfer off n1, still on n1")
		}
		hasOld := false
		for _, id := range got.ReplicaNodeIDs {
			if id == "n1" {
				hasOld = true
			}
		}
		if hasOld != wantOldInReplicas {
			t.Fatalf("oldPrimary n1 in ReplicaNodeIDs=%v, want %v (replicas=%v)", hasOld, wantOldInReplicas, got.ReplicaNodeIDs)
		}
	}

	t.Run("RemountSuccessRetainsOldPrimary", func(t *testing.T) {
		runCase(t, false, false, true)
	})
	t.Run("RemountFailureDoesNotAdvertisePhantomReplica", func(t *testing.T) {
		runCase(t, true, false, false)
	})
	t.Run("DrainingOldPrimaryNotRemountedAsPhantom", func(t *testing.T) {
		runCase(t, false, true, false)
	})
}

type failOnIrreversibleMarkStore struct {
	controlplane.MetadataStore
	mu              sync.Mutex
	failIrrev       bool
	supercedeClaim  bool
	supercedePartID string
}

func (s *failOnIrreversibleMarkStore) CompareAndSwap(ctx context.Context, expectedToken string, next *controlplane.ClusterState) (string, error) {
	s.mu.Lock()
	failIrrev := s.failIrrev
	supercede := s.supercedeClaim
	pid := s.supercedePartID
	s.mu.Unlock()

	if next != nil {
		for _, p := range next.Partitions {
			if p != nil && p.State == controlplane.PartitionMigrating && p.MigrationIrreversible {
				if supercede && p.PartitionID == pid {
					// Simulate a successor controller having reclaimed this migration
					// in the store right before markMigrationIrreversible runs!
					cur, tok, err := s.MetadataStore.Load(ctx)
					if err == nil && cur != nil {
						if cp := cur.Partitions[pid]; cp != nil {
							cp.MigrationOwner = "ctrl-successor"
							cp.MigrationAttempt++
							cp.Version++
							cur.Version++
							_, _ = s.MetadataStore.CompareAndSwap(ctx, tok, cur)
						}
					}
					s.mu.Lock()
					s.supercedeClaim = false
					s.mu.Unlock()
					return "", controlplane.ErrConflict
				}
				if failIrrev {
					s.mu.Lock()
					s.failIrrev = false
					s.mu.Unlock()
					return "", errors.New("injected transient store failure during markMigrationIrreversible")
				}
			}
		}
	}
	return s.MetadataStore.CompareAndSwap(ctx, expectedToken, next)
}

func TestAutoBalancer_MoveReplicaFallbackQuorumSyncDroppedReplicasAndIrreversibleMark(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 25, 20, 0, 0, 0, time.UTC)

	t.Run("UpdatesSafekeeperQuorumBeforePromoteAndStripsDroppedReplicas", func(t *testing.T) {
		store := controlplane.NewMemoryStore()
		exec := &fallbackPromoterExecutor{droppedReplicas: []string{"n2"}}
		abCfg := controlplane.DefaultAutoBalancerConfig()
		pCfg := controlplane.DefaultPlannerConfig()
		pCfg.AutoBalancer = &abCfg
		ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
			Store: store, Executor: exec, PlannerConfig: pCfg,
			Clock: func() time.Time { return now },
		})
		if err != nil {
			t.Fatalf("NewController: %v", err)
		}
		for _, spec := range []struct{ id, az string }{
			{"n1", "az-1"}, {"n2", "az-2"}, {"n3", "az-3"}, {"n4", "az-4"},
		} {
			if _, err := ctrl.RegisterNode(ctx, controlplane.NodeInfo{
				NodeID: spec.id, AZ: spec.az, Role: controlplane.NodeRoleCombined,
				CapacityPartitions: 100, DiskCapacityBytes: 1000 << 20,
			}); err != nil {
				t.Fatalf("RegisterNode %s: %v", spec.id, err)
			}
		}
		// Place p-prim-move as primary on n1 (overloaded at 90% disk), with n2 as replica and n3 as safekeeper;
		// give n3 some baseline disk usage so empty n4 (az-4) is deterministically selected as the target!
		st, tok, _ := store.Load(ctx)
		st.Nodes["n1"].DiskUsedBytes = 900 << 20
		st.Nodes["n3"].DiskUsedBytes = 200 << 20
		st.Partitions["p-prim-move"] = &controlplane.PartitionDescriptor{
			PartitionID: "p-prim-move", Tier: controlplane.TierHot, Epoch: 1,
			PrimaryNodeID: "n1", ReplicaNodeIDs: []string{"n2"}, SafekeeperNodeIDs: []string{"n1", "n2", "n3"},
			State: controlplane.PartitionActive, LastMovedAt: now, LastWriteAt: now,
			RangeLoad: &controlplane.RangeLoadStats{RangeID: 1, PartitionID: "p-prim-move", RangeEpoch: 1, ApproxSizeBytes: 100 << 20},
			Version:   1,
		}
		// Keep n3 overloaded or draining? No, p-prim-move has only 1 replica n2 -> Priority-0 would add a replica unless WarmStandbyCount=1!
		st.Version++
		_, _ = store.CompareAndSwap(ctx, tok, st)

		pCfg.WarmStandbyCount = 1
		ctrl, _ = controlplane.NewController(controlplane.ControllerConfig{
			Store: store, Executor: exec, PlannerConfig: pCfg,
			Clock: func() time.Time { return now },
		})

		if _, err := ctrl.ReconcileOnce(ctx); err != nil {
			t.Fatalf("ReconcileOnce: %v", err)
		}
		exec.mu.Lock()
		gotSKs := append([]string(nil), exec.promoteSafekeepers...)
		exec.mu.Unlock()
		foundNewSK := false
		for _, id := range gotSKs {
			if id == "n4" {
				foundNewSK = true
			}
			if id == "n1" {
				t.Fatalf("PromoteReplica received stale SafekeeperNodeIDs still containing n1: %v", gotSKs)
			}
		}
		if !foundNewSK {
			t.Fatalf("PromoteReplica did not receive updated SafekeeperNodeIDs with n4: %v", gotSKs)
		}
		got, err := ctrl.GetPartition(ctx, "p-prim-move")
		if err != nil {
			t.Fatalf("GetPartition: %v", err)
		}
		for _, rep := range got.ReplicaNodeIDs {
			if rep == "n2" {
				t.Fatalf("dropped replica n2 was not stripped from ReplicaNodeIDs: %v", got.ReplicaNodeIDs)
			}
		}
	})

	t.Run("FallbackAddReplicaPlusTransientMarkFailureStaysIrreversible", func(t *testing.T) {
		inner := controlplane.NewMemoryStore()
		store := &failOnIrreversibleMarkStore{MetadataStore: inner, failIrrev: true}
		exec := &fallbackPromoterExecutor{}
		abCfg := controlplane.DefaultAutoBalancerConfig()
		pCfg := controlplane.DefaultPlannerConfig()
		pCfg.AutoBalancer = &abCfg
		ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
			Store: store, Executor: exec, PlannerConfig: pCfg,
			Clock: func() time.Time { return now },
		})
		if err != nil {
			t.Fatalf("NewController: %v", err)
		}
		for _, spec := range []struct{ id, az string }{
			{"n1", "az-1"}, {"n2", "az-2"}, {"n3", "az-3"}, {"n4", "az-4"},
		} {
			_, _ = ctrl.RegisterNode(ctx, controlplane.NodeInfo{
				NodeID: spec.id, AZ: spec.az, Role: controlplane.NodeRoleCombined,
				CapacityPartitions: 100, DiskCapacityBytes: 100 << 30,
			})
		}
		st, tok, _ := inner.Load(ctx)
		st.Nodes["n2"].Health = controlplane.NodeDraining
		st.Partitions["p-leak"] = &controlplane.PartitionDescriptor{
			PartitionID: "p-leak", Tier: controlplane.TierHot, Epoch: 1,
			PrimaryNodeID: "n1", ReplicaNodeIDs: []string{"n2", "n3"}, SafekeeperNodeIDs: []string{"n1", "n2", "n3"},
			State: controlplane.PartitionActive, LastMovedAt: now.Add(-10 * time.Minute), LastWriteAt: now,
			RangeLoad: &controlplane.RangeLoadStats{RangeID: 1, PartitionID: "p-leak", RangeEpoch: 1, ApproxSizeBytes: 16 << 20},
			Version:   1,
		}
		st.Version++
		_, _ = inner.CompareAndSwap(ctx, tok, st)

		if _, err := ctrl.ReconcileOnce(ctx); err == nil {
			t.Fatalf("expected error from injected markMigrationIrreversible failure")
		}
		mid, err := ctrl.GetPartition(ctx, "p-leak")
		if err != nil {
			t.Fatalf("GetPartition: %v", err)
		}
		if mid.State != controlplane.PartitionMigrating || !mid.MigrationIrreversible {
			t.Fatalf("fallback AddReplica + markMigrationIrreversible failure MUST NOT roll back with orphaned replica, got %+v", mid)
		}
	})
}

func TestAutoBalancer_ErrConflictSkipsAbortReplicaLearner(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 25, 21, 0, 0, 0, time.UTC)

	inner := controlplane.NewMemoryStore()
	store := &failOnIrreversibleMarkStore{
		MetadataStore:   inner,
		supercedeClaim:  true,
		supercedePartID: "p-fenced",
	}
	exec := &mockAutoBalanceExecutor{}
	abCfg := controlplane.DefaultAutoBalancerConfig()
	pCfg := controlplane.DefaultPlannerConfig()
	pCfg.AutoBalancer = &abCfg

	ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store: store, Executor: exec, PlannerConfig: pCfg,
		Clock: func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewController: %v", err)
	}
	for _, spec := range []struct{ id, az string }{
		{"n1", "az-1"}, {"n2", "az-2"}, {"n3", "az-3"}, {"n4", "az-4"},
	} {
		_, _ = ctrl.RegisterNode(ctx, controlplane.NodeInfo{
			NodeID: spec.id, AZ: spec.az, Role: controlplane.NodeRoleCombined,
			CapacityPartitions: 100, DiskCapacityBytes: 100 << 30,
		})
	}
	st, tok, _ := inner.Load(ctx)
	st.Nodes["n2"].Health = controlplane.NodeDraining
	st.Partitions["p-fenced"] = &controlplane.PartitionDescriptor{
		PartitionID: "p-fenced", Tier: controlplane.TierHot, Epoch: 1,
		PrimaryNodeID: "n1", ReplicaNodeIDs: []string{"n2", "n3"}, SafekeeperNodeIDs: []string{"n1", "n2", "n3"},
		State: controlplane.PartitionActive, LastMovedAt: now.Add(-10 * time.Minute), LastWriteAt: now,
		RangeLoad: &controlplane.RangeLoadStats{RangeID: 1, PartitionID: "p-fenced", RangeEpoch: 1, ApproxSizeBytes: 16 << 20},
		Version:   1,
	}
	st.Version++
	_, _ = inner.CompareAndSwap(ctx, tok, st)

	if _, err := ctrl.ReconcileOnce(ctx); err == nil {
		t.Fatalf("expected ErrConflict when migration claim was superseded")
	}
	exec.mu.Lock()
	aborts := append([]string(nil), exec.abortedLearner...)
	exec.mu.Unlock()
	if len(aborts) != 0 {
		t.Fatalf("fenced controller MUST NOT call AbortReplicaLearner on ErrConflict, got %v", aborts)
	}
}

func TestAutoBalancer_DrainingLeaseEvacuationSpreadsEvenlyWhenHealthyMeansZero(t *testing.T) {
	now := time.Date(2026, 12, 25, 22, 0, 0, 0, time.UTC)
	st := makeAutoBalancer3NodeCluster(now, 10, 16<<20)
	// All 10 leases are on draining n1 -> healthy nodes n2 & n3 both start at 0 QPS
	// (means.WriteQPS == 0 && means.ReadQPS == 0). Drained leases MUST spread evenly!
	st.Nodes["n1"].Health = controlplane.NodeDraining

	acts := controlplane.PlanFastLeaseBalance(st, now, controlplane.DefaultAutoBalancerConfig())
	if len(acts) != 10 {
		t.Fatalf("expected 10 draining lease evacuations, got %d", len(acts))
	}
	counts := map[string]int{}
	for _, a := range acts {
		counts[a.NewNodeID]++
	}
	if counts["n2"] == 0 || counts["n3"] == 0 {
		t.Fatalf("draining leases piled onto one node instead of spreading across healthy replicas: %v", counts)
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

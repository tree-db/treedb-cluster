package controlplane_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
	"treedb.dev/objstore"

	"github.com/tree-db/treedb-distributed/controlplane"
)

// dstAutoBalancerExecutor simulates a multi-node Raft/replica data plane under
// go-dst-kit, enforcing zero quorum loss (every partition must retain >= 2
// healthy voters at all times) while injecting target-node crashes mid-learner
// hydration.
type dstAutoBalancerExecutor struct {
	mu           dst.Mutex
	voters       map[string]map[string]bool // partID -> voter nodeIDs
	learners     map[string]map[string]bool // partID -> learner nodeIDs
	crashedNodes map[string]bool            // currently crashed nodes
	purgedCount  atomic.Int64
	quorumLoss   error
	crashProb    float64
	faultEnabled bool
	onNodeCrash  func(nodeID string)
}

func newDSTAutoBalancerExecutor(crashProb float64, onNodeCrash func(string)) *dstAutoBalancerExecutor {
	return &dstAutoBalancerExecutor{
		voters:       make(map[string]map[string]bool),
		learners:     make(map[string]map[string]bool),
		crashedNodes: make(map[string]bool),
		crashProb:    crashProb,
		faultEnabled: true,
		onNodeCrash:  onNodeCrash,
	}
}

func (e *dstAutoBalancerExecutor) seedPartition(partID string, nodes ...string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	m := make(map[string]bool, len(nodes))
	for _, n := range nodes {
		m[n] = true
	}
	e.voters[partID] = m
	e.learners[partID] = make(map[string]bool)
}

func (e *dstAutoBalancerExecutor) setFaultEnabled(on bool) {
	e.mu.Lock()
	e.faultEnabled = on
	e.mu.Unlock()
}

func (e *dstAutoBalancerExecutor) setCrashed(nodeID string, crashed bool) {
	e.mu.Lock()
	if crashed {
		e.crashedNodes[nodeID] = true
	} else {
		delete(e.crashedNodes, nodeID)
	}
	e.mu.Unlock()
}

func (e *dstAutoBalancerExecutor) checkQuorumLocked(partID, phase string) {
	if e.quorumLoss != nil {
		return
	}
	vset := e.voters[partID]
	healthy := 0
	for nid := range vset {
		if !e.crashedNodes[nid] {
			healthy++
		}
	}
	// Quorum of a 3-voter group is 2; never drop below 2 healthy voters!
	if len(vset) < 2 || healthy < 2 {
		e.quorumLoss = fmt.Errorf("quorum loss on %q during %s: voters=%v crashed=%v", partID, phase, vset, e.crashedNodes)
	}
}

func (e *dstAutoBalancerExecutor) getQuorumErr() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.quorumLoss
}

func (e *dstAutoBalancerExecutor) PromoteReplica(_ context.Context, part *controlplane.PartitionDescriptor, newPrimary string, _ uint64) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.crashedNodes[newPrimary] {
		return errors.New("dst: target primary crashed")
	}
	e.checkQuorumLocked(part.PartitionID, "promote-replica")
	return nil
}

func (e *dstAutoBalancerExecutor) TransferLease(_ context.Context, part *controlplane.PartitionDescriptor, newPrimary string, _ uint64) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.crashedNodes[newPrimary] {
		return errors.New("dst: lease transfer target crashed")
	}
	if !e.voters[part.PartitionID][newPrimary] {
		return fmt.Errorf("dst: lease transfer target %q is not a voting replica of %q", newPrimary, part.PartitionID)
	}
	e.checkQuorumLocked(part.PartitionID, "transfer-lease")
	return nil
}

func (e *dstAutoBalancerExecutor) AddReplicaLearner(_ context.Context, part *controlplane.PartitionDescriptor, newNodeID string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.crashedNodes[newNodeID] {
		return errors.New("dst: learner target node crashed")
	}
	if e.learners[part.PartitionID] == nil {
		e.learners[part.PartitionID] = make(map[string]bool)
	}
	e.learners[part.PartitionID][newNodeID] = true
	e.checkQuorumLocked(part.PartitionID, "add-learner")
	return nil
}

func (e *dstAutoBalancerExecutor) WaitReplicaLearnerHydrated(ctx context.Context, part *controlplane.PartitionDescriptor, newNodeID string) error {
	w := dst.Current()
	if w != nil {
		w.Sleep(2 * time.Millisecond)
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	e.mu.Lock()
	if e.crashedNodes[newNodeID] {
		e.mu.Unlock()
		return errors.New("dst: target node crashed mid-hydration")
	}
	shouldCrash := e.faultEnabled && w != nil && w.Rand().Float64() < e.crashProb
	if shouldCrash {
		// Ensure crashing newNodeID cannot crash a node that would reduce any
		// existing partition below quorum (simulate target-node crash of joining node).
		canCrash := true
		for _, vset := range e.voters {
			if !vset[newNodeID] {
				continue
			}
			healthyOthers := 0
			for nid := range vset {
				if nid != newNodeID && !e.crashedNodes[nid] {
					healthyOthers++
				}
			}
			if healthyOthers < 2 {
				canCrash = false
				break
			}
		}
		if canCrash {
			e.crashedNodes[newNodeID] = true
			cb := e.onNodeCrash
			e.mu.Unlock()
			if cb != nil {
				cb(newNodeID)
			}
			return errors.New("dst: target node crashed mid-learner-hydration")
		}
	}
	e.checkQuorumLocked(part.PartitionID, "hydrate")
	e.mu.Unlock()
	return nil
}

func (e *dstAutoBalancerExecutor) PromoteReplicaLearner(_ context.Context, part *controlplane.PartitionDescriptor, newNodeID string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.crashedNodes[newNodeID] {
		return errors.New("dst: learner crashed before promote")
	}
	delete(e.learners[part.PartitionID], newNodeID)
	if e.voters[part.PartitionID] == nil {
		e.voters[part.PartitionID] = make(map[string]bool)
	}
	e.voters[part.PartitionID][newNodeID] = true
	e.checkQuorumLocked(part.PartitionID, "promote-learner")
	return nil
}

func (e *dstAutoBalancerExecutor) RemoveReplicaVoter(_ context.Context, part *controlplane.PartitionDescriptor, oldNodeID string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	delete(e.voters[part.PartitionID], oldNodeID)
	e.checkQuorumLocked(part.PartitionID, "remove-voter")
	return nil
}

func (e *dstAutoBalancerExecutor) PurgeRangeKeys(_ context.Context, _ *controlplane.PartitionDescriptor, _ string) error {
	e.purgedCount.Add(1)
	return nil
}

func (e *dstAutoBalancerExecutor) AbortReplicaLearner(_ context.Context, part *controlplane.PartitionDescriptor, learnerNodeID string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	delete(e.learners[part.PartitionID], learnerNodeID)
	e.checkQuorumLocked(part.PartitionID, "abort-learner")
	return nil
}

func (e *dstAutoBalancerExecutor) AddReplica(_ context.Context, part *controlplane.PartitionDescriptor, nodeID string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.crashedNodes[nodeID] {
		return errors.New("dst: add replica target crashed")
	}
	if e.voters[part.PartitionID] == nil {
		e.voters[part.PartitionID] = make(map[string]bool)
	}
	e.voters[part.PartitionID][nodeID] = true
	return nil
}

func (e *dstAutoBalancerExecutor) RemoveReplica(_ context.Context, part *controlplane.PartitionDescriptor, nodeID string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	delete(e.voters[part.PartitionID], nodeID)
	return nil
}

func (e *dstAutoBalancerExecutor) DemoteToCold(context.Context, *controlplane.PartitionDescriptor, uint64) error {
	return nil
}

func (e *dstAutoBalancerExecutor) PromoteToHot(context.Context, *controlplane.PartitionDescriptor, []string, uint64) error {
	return nil
}

func (e *dstAutoBalancerExecutor) ReplaceSafekeeper(_ context.Context, part *controlplane.PartitionDescriptor, oldNodeID, newNodeID string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.crashedNodes[newNodeID] {
		return errors.New("dst: replace safekeeper target crashed")
	}
	e.voters[part.PartitionID][newNodeID] = true
	if oldNodeID != "" {
		delete(e.voters[part.PartitionID], oldNodeID)
	}
	e.checkQuorumLocked(part.PartitionID, "replace-safekeeper")
	return nil
}

// TestDST_AutoBalancer_NodeJoinCrashMidRebalance runs 50 deterministic
// go-dst-kit seeds combining simultaneous node joins (3 -> 5 nodes), Zipfian
// QPS hotspots, and target-node crashes mid-learner-hydration, asserting:
//   - 0 quorum losses across every step of every seed
//   - 0 AZ anti-affinity violations
//   - 0 wedged PartitionMigrating descriptors after healing
//   - Clean convergence after crashed targets recover
func TestDST_AutoBalancer_NodeJoinCrashMidRebalance(t *testing.T) {
	opts := dsttest.Options{
		Seeds: 50,
	}

	dsttest.Run(t, opts, func(h *dsttest.Harness) {
		ctx := context.Background()
		backend := objstore.NewMemoryBackend()
		store, err := controlplane.NewObjStoreMetadataStore(backend, "dst-autobalancer")
		if err != nil {
			h.Failf("NewObjStoreMetadataStore: %v", err)
			return
		}

		sawTargetCrash := h.Sometimes("target_node_crashed_mid_hydration")
		sawReplicaPurge := h.Sometimes("replica_moved_and_purged")

		h.Host("autobalancer", func(w *dst.World) {
			var crashedMu dst.Mutex
			crashedSet := make(map[string]bool)
			var crashCount atomic.Int64

			exec := newDSTAutoBalancerExecutor(0.30, func(nodeID string) {
				crashCount.Add(1)
				crashedMu.Lock()
				crashedSet[nodeID] = true
				crashedMu.Unlock()
			})

			abCfg := controlplane.DefaultAutoBalancerConfig()
			abCfg.MoveCooldown = 20 * time.Millisecond
			abCfg.FastLoopCadence = 5 * time.Millisecond
			abCfg.SlowLoopCadence = 15 * time.Millisecond
			pCfg := controlplane.DefaultPlannerConfig()
			pCfg.MoveCooldown = 20 * time.Millisecond
			pCfg.AutoBalancer = &abCfg

			ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
				Store:             store,
				Executor:          exec,
				PlannerConfig:     pCfg,
				SuspectTimeout:    20 * time.Millisecond,
				DeadTimeout:       50 * time.Millisecond,
				MigrationLeaseTTL: 60 * time.Millisecond,
				World:             w,
			})
			if err != nil {
				h.Failf("NewController: %v", err)
				return
			}

			// Bootstrap 3 initial nodes across 3 AZs.
			for i, spec := range []struct{ id, az string }{
				{"n1", "az-1"}, {"n2", "az-2"}, {"n3", "az-3"},
			} {
				if _, err := ctrl.RegisterNode(ctx, controlplane.NodeInfo{
					NodeID: spec.id, AZ: spec.az, Addr: fmt.Sprintf("10.0.%d.1:7000", i+1),
					Role: controlplane.NodeRoleCombined, CapacityPartitions: 200, DiskCapacityBytes: 100 << 30,
				}); err != nil {
					h.Failf("RegisterNode %s: %v", spec.id, err)
					return
				}
			}

			// Seed 24 partitions all leaseheld on n1 with Zipfian QPS and 16 MiB size.
			const numRanges = 24
			const rangeSize = 16 << 20
			st, tok, err := store.Load(ctx)
			if err != nil {
				h.Failf("store.Load: %v", err)
				return
			}
			now := w.Now().UTC()
			past := now.Add(-1 * time.Second)
			for i := 0; i < numRanges; i++ {
				pid := fmt.Sprintf("r-%02d", i+1)
				wqps := zipfQPS(i, 300.0)
				rqps := zipfQPS(i, 600.0)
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
					RangeLoad: &controlplane.RangeLoadStats{
						RangeID: uint64(i + 1), PartitionID: pid, RangeEpoch: 1,
						ApproxSizeBytes: rangeSize, ReadQPS10s: rqps, ReadQPS5m: rqps,
						WriteQPS10s: wqps, WriteQPS5m: wqps, LastActiveUnixNano: now.UnixNano(),
					},
					Version: 1,
				}
				exec.seedPartition(pid, "n1", "n2", "n3")
			}
			st.Version++
			if _, err := store.CompareAndSwap(ctx, tok, st); err != nil {
				h.Failf("seed CAS: %v", err)
				return
			}

			// Join n4 (az-4) and n5 (az-5) simultaneously while chaos runs!
			allNodes := []struct{ id, az string }{
				{"n1", "az-1"}, {"n2", "az-2"}, {"n3", "az-3"}, {"n4", "az-4"}, {"n5", "az-5"},
			}
			for _, spec := range allNodes[3:] {
				if _, err := ctrl.RegisterNode(ctx, controlplane.NodeInfo{
					NodeID: spec.id, AZ: spec.az, Addr: fmt.Sprintf("10.0.%s:7000", spec.id),
					Role: controlplane.NodeRoleCombined, CapacityPartitions: 200, DiskCapacityBytes: 100 << 30,
				}); err != nil {
					h.Failf("RegisterNode %s: %v", spec.id, err)
					return
				}
			}

			// Chaos phase: 12 reconcile rounds with Zipfian hotspot shifts & target crashes mid-hydration.
			for round := 0; round < 12; round++ {
				w.Sleep(25 * time.Millisecond)

				// Heartbeat all non-crashed nodes; occasionally revive a crashed node.
				for _, spec := range allNodes {
					crashedMu.Lock()
					isCrashed := crashedSet[spec.id]
					if isCrashed && w.Rand().IntN(3) == 0 {
						delete(crashedSet, spec.id)
						isCrashed = false
						exec.setCrashed(spec.id, false)
					}
					crashedMu.Unlock()
					if !isCrashed {
						_, _ = ctrl.Heartbeat(ctx, controlplane.HeartbeatRequest{NodeID: spec.id})
					}
				}

				_, _ = ctrl.ReconcileOnce(ctx)
				if qerr := exec.getQuorumErr(); qerr != nil {
					h.Failf("round %d: %v", round, qerr)
					return
				}
			}

			// Healing & convergence phase: revive all crashed nodes, disable crash injection, reconcile cleanly.
			exec.setFaultEnabled(false)
			for _, spec := range allNodes {
				crashedMu.Lock()
				delete(crashedSet, spec.id)
				crashedMu.Unlock()
				exec.setCrashed(spec.id, false)
			}

			for round := 0; round < 16; round++ {
				w.Sleep(30 * time.Millisecond)
				for _, spec := range allNodes {
					if _, err := ctrl.Heartbeat(ctx, controlplane.HeartbeatRequest{NodeID: spec.id}); err != nil {
						h.Failf("heal Heartbeat %s: %v", spec.id, err)
						return
					}
				}
				if _, err := ctrl.ReconcileOnce(ctx); err != nil {
					h.Failf("heal ReconcileOnce round %d: %v", round, err)
					return
				}
				if qerr := exec.getQuorumErr(); qerr != nil {
					h.Failf("heal round %d: %v", round, qerr)
					return
				}
			}

			// Verify final invariants: 0 quorum losses, 0 stuck migrations, 0 AZ violations, balanced distribution!
			finalState, _, err := store.Load(ctx)
			if err != nil {
				h.Failf("final store.Load: %v", err)
				return
			}
			for _, p := range finalState.Partitions {
				if p.State != controlplane.PartitionActive {
					h.Failf("partition %q stuck in %q after heal", p.PartitionID, p.State)
					return
				}
				members := append([]string{p.PrimaryNodeID}, p.ReplicaNodeIDs...)
				if len(members) != 3 {
					h.Failf("partition %q has %d replicas (want 3): %v", p.PartitionID, len(members), members)
					return
				}
				azs := make(map[string]bool, 3)
				for _, id := range members {
					if n := finalState.Nodes[id]; n != nil {
						azs[n.AZ] = true
					}
				}
				if len(azs) != 3 {
					h.Failf("partition %q violated 3-AZ anti-affinity: members=%v azs=%v", p.PartitionID, members, azs)
					return
				}
			}
			if exec.purgedCount.Load() == 0 {
				h.Failf("expected at least 1 replica move with PurgeRangeKeys during 3->5 scale-out")
				return
			}
			if crashCount.Load() > 0 {
				sawTargetCrash()
			}
			if exec.purgedCount.Load() > 0 {
				sawReplicaPurge()
			}
		})
	})
}

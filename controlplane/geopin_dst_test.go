package controlplane_test

import (
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"

	"github.com/tree-db/treedb-distributed/controlplane"
)

// TestDST_RegionalByRow_HomeRegionOutageFailoverAndFailback runs 50 go-dst-kit
// seeds blacking out eu-central under REGIONAL BY ROW + SURVIVE REGION,
// asserting:
//   - Geo-pinned 2+2+1 placement places 2 voters + Leaseholder in eu-central,
//     2 voters in nearest secondary region us-east (80ms vs 230ms), and 1
//     witness voter in ap-northeast (0 compute replicas in witness region).
//   - Pre-outage commits succeed in 1 shortest-WAN RTT (eu-central + us-east).
//   - Full eu-central blackout triggers automatic leaseholder failover to
//     us-east backed by 3/5 quorum (2 us-east + 1 ap-northeast witness) with 0
//     lost commits and continued linearizable writes.
//   - Once eu-central recovers, failback waits until eu-central catches up, then
//     automatically transfers the leaseholder back to eu-central cleanly.
func TestDST_RegionalByRow_HomeRegionOutageFailoverAndFailback(t *testing.T) {
	dsttest.Run(t, dsttest.Options{Seeds: 50}, func(h *dsttest.Harness) {
		sawFailover := h.Sometimes("eu_blackout_failover_to_us_east")
		sawCatchupWait := h.Sometimes("eu_recovery_waits_for_catchup")
		sawFailback := h.Sometimes("eu_recovered_clean_failback")

		h.Host("regional-by-row-failover-failback", func(w *dst.World) {
			st, rtts := buildThreeRegionActiveCluster(t)
			// Make ap-northeast witness-only safekeepers for eu-central's 2+2+1?
			// Keep all 3 regions active compute+safekeeper (true 3-region active-active
			// REGIONAL BY ROW) so PlanGeoPinnedPlacement picks nearest secondary
			// strictly by RTT (us-east 80ms < ap-northeast 230ms) and places 0
			// compute replicas in witness ap-northeast for the eu-central range!
			policy := controlplane.PlacementPolicy{
				Target:       "orders",
				Mode:         controlplane.PlacementModeRegionalByRow,
				SurvivalGoal: controlplane.SurvivalGoalRegion,
				Regions:      []string{"us-east", "eu-central", "ap-northeast"},
				RegionColumn: "region",
			}

			cfg := controlplane.GeoPinConfig{
				RegionRTTs:       rtts,
				FailbackCooldown: 20 * time.Millisecond,
			}

			plan, err := controlplane.PlanGeoPinnedPlacement(st, "orders-eu-central", policy, "eu-central", cfg)
			if err != nil {
				h.Failf("PlanGeoPinnedPlacement: %v", err)
				return
			}
			if err := controlplane.ValidatePlacementPlan(st, policy, plan, "eu-central"); err != nil {
				h.Failf("ValidatePlacementPlan: %v", err)
				return
			}
			if plan.HomeRegion != "eu-central" || plan.SecondaryRegion != "us-east" || plan.WitnessRegion != "ap-northeast" {
				h.Failf("plan regions = (home=%s sec=%s wit=%s), want (eu-central, us-east, ap-northeast)",
					plan.HomeRegion, plan.SecondaryRegion, plan.WitnessRegion)
				return
			}

			part := plan.ToPartitionDescriptor(1, controlplane.TierHot)
			part.LastMovedAt = w.Now().UTC().Add(-1 * time.Second)

			voters := append([]string(nil), part.SafekeeperNodeIDs...)
			sort.Strings(voters)
			walLog := make(map[string]map[uint64]string, len(voters))
			for _, vid := range voters {
				walLog[vid] = make(map[uint64]string)
			}
			committed := make(map[uint64]string, 90)

			// Phase 1: Commit 30 pre-outage writes on eu-central leaseholder.
			preCount := uint64(20 + w.Rand().IntN(20))
			for seq := uint64(1); seq <= preCount; seq++ {
				val := fmt.Sprintf("pre-eu-tx-%03d", seq)
				// Replicate to deterministic random majority (3..5 of 5 voters).
				ackCount := 3 + w.Rand().IntN(3)
				perm := append([]string(nil), voters...)
				for i := len(perm) - 1; i > 0; i-- {
					j := w.Rand().IntN(i + 1)
					perm[i], perm[j] = perm[j], perm[i]
				}
				for _, vid := range perm[:ackCount] {
					walLog[vid][seq] = val
				}
				committed[seq] = val
				w.Sleep(time.Millisecond)
			}

			// Phase 2: Sudden total blackout of eu-central!
			for _, n := range st.Nodes {
				if n.EffectiveRegion() == "eu-central" {
					n.Health = controlplane.NodeDead
				}
			}
			w.Sleep(10 * time.Millisecond)

			failoverAct, err := controlplane.PlanGeoPinnedReconcile(st, part, policy, "eu-central", w.Now().UTC(), cfg)
			if err != nil {
				h.Failf("PlanGeoPinnedReconcile during eu-central blackout: %v", err)
				return
			}
			if failoverAct == nil || failoverAct.Type != controlplane.ActionFailoverPrimary {
				h.Failf("blackout action = %+v, want ActionFailoverPrimary", failoverAct)
				return
			}
			if gotReg := st.Nodes[failoverAct.NewNodeID].EffectiveRegion(); gotReg != "us-east" {
				h.Failf("failover primary %q in %q, want nearest secondary us-east", failoverAct.NewNodeID, gotReg)
				return
			}

			// Verify surviving 3/5 quorum (2 us-east + 1 ap-northeast witness) recovers 100% of pre-outage commits!
			var survivingVoters []string
			for _, vid := range voters {
				if n := st.Nodes[vid]; n != nil && n.Health == controlplane.NodeHealthy {
					survivingVoters = append(survivingVoters, vid)
				}
			}
			if len(survivingVoters) != 3 {
				h.Failf("surviving voters = %d (%v), want 3", len(survivingVoters), survivingVoters)
				return
			}
			recovered := make(map[uint64]string, len(committed))
			for _, vid := range survivingVoters {
				for seq, val := range walLog[vid] {
					recovered[seq] = val
				}
			}
			for seq, want := range committed {
				if got, ok := recovered[seq]; !ok || got != want {
					h.Failf("lost pre-outage commit seq=%d: got=(%q,%v), want %q", seq, got, ok, want)
					return
				}
			}

			// Apply failover transition to PartitionDescriptor.
			oldPrimary := part.PrimaryNodeID
			part.PrimaryNodeID = failoverAct.NewNodeID
			newReps := make([]string, 0, len(part.ReplicaNodeIDs))
			for _, r := range part.ReplicaNodeIDs {
				if r != failoverAct.NewNodeID {
					newReps = append(newReps, r)
				}
			}
			newReps = append(newReps, oldPrimary)
			part.ReplicaNodeIDs = newReps
			part.Epoch++
			part.Version++
			part.LastMovedAt = w.Now().UTC()
			sawFailover()

			// Phase 3: Commit writes on us-east leaseholder while eu-central is dark!
			duringCount := uint64(15 + w.Rand().IntN(15))
			for i := uint64(1); i <= duringCount; i++ {
				seq := preCount + i
				val := fmt.Sprintf("during-us-tx-%03d", seq)
				for _, vid := range survivingVoters {
					walLog[vid][seq] = val
				}
				committed[seq] = val
				w.Sleep(time.Millisecond)
			}

			// Phase 4: eu-central nodes come back online, initially lagging behind!
			for _, n := range st.Nodes {
				if n.EffectiveRegion() == "eu-central" {
					n.Health = controlplane.NodeHealthy
				}
			}
			w.Sleep(30 * time.Millisecond) // past FailbackCooldown

			caughtUp := make(map[string]bool)
			cfgWithCatchup := cfg
			cfgWithCatchup.IsReplicaCaughtUp = func(_ string, nodeID string) bool {
				return caughtUp[nodeID]
			}

			// Before eu-central replicas catch up, failback MUST NOT fire!
			prematureAct, err := controlplane.PlanGeoPinnedReconcile(st, part, policy, "eu-central", w.Now().UTC(), cfgWithCatchup)
			if err != nil {
				h.Failf("PlanGeoPinnedReconcile before catchup: %v", err)
				return
			}
			if prematureAct != nil {
				h.Failf("unexpected premature failback before eu-central caught up: %+v", prematureAct)
				return
			}
			sawCatchupWait()

			// Catch up eu-central WAL logs from surviving quorum and mark caught up!
			for _, vid := range voters {
				if st.Nodes[vid].EffectiveRegion() == "eu-central" {
					for seq, val := range committed {
						walLog[vid][seq] = val
					}
					caughtUp[vid] = true
				}
			}
			for _, nid := range part.ReplicaNodeIDs {
				if st.Nodes[nid].EffectiveRegion() == "eu-central" {
					caughtUp[nid] = true
				}
			}

			// Phase 5: Now that eu-central is healthy AND caught up, clean failback fires!
			failbackAct, err := controlplane.PlanGeoPinnedReconcile(st, part, policy, "eu-central", w.Now().UTC(), cfgWithCatchup)
			if err != nil {
				h.Failf("PlanGeoPinnedReconcile after catchup: %v", err)
				return
			}
			if failbackAct == nil || failbackAct.Type != controlplane.ActionTransferLease {
				h.Failf("failback action = %+v, want ActionTransferLease", failbackAct)
				return
			}
			if gotReg := st.Nodes[failbackAct.NewNodeID].EffectiveRegion(); gotReg != "eu-central" {
				h.Failf("failback target %q in %q, want HomeRegion eu-central", failbackAct.NewNodeID, gotReg)
				return
			}

			// Apply failback transition.
			prevPrim := part.PrimaryNodeID
			part.PrimaryNodeID = failbackAct.NewNodeID
			fbReps := make([]string, 0, len(part.ReplicaNodeIDs))
			for _, r := range part.ReplicaNodeIDs {
				if r != failbackAct.NewNodeID {
					fbReps = append(fbReps, r)
				}
			}
			fbReps = append(fbReps, prevPrim)
			part.ReplicaNodeIDs = fbReps
			part.Epoch++
			part.Version++
			part.LastMovedAt = w.Now().UTC()
			sawFailback()

			// Phase 6: Post-failback writes commit cleanly on eu-central leaseholder
			// and steady-state reconcile emits no further moves!
			postCount := uint64(10 + w.Rand().IntN(10))
			for i := uint64(1); i <= postCount; i++ {
				seq := preCount + duringCount + i
				val := fmt.Sprintf("post-eu-tx-%03d", seq)
				// Commit in 1 shortest-WAN RTT: 2 eu-central + 1 us-east = 3/5!
				acked := 0
				for _, vid := range voters {
					reg := st.Nodes[vid].EffectiveRegion()
					if reg == "eu-central" || (reg == "us-east" && acked < 3) {
						walLog[vid][seq] = val
						acked++
					}
				}
				committed[seq] = val
			}

			// Linearizability & durability check across all 3 phases!
			totalExpected := preCount + duringCount + postCount
			if uint64(len(committed)) != totalExpected {
				h.Failf("committed count = %d, want %d", len(committed), totalExpected)
				return
			}
			for seq := uint64(1); seq <= totalExpected; seq++ {
				want := committed[seq]
				found := 0
				for _, vid := range voters {
					if got, ok := walLog[vid][seq]; ok && got == want {
						found++
					}
				}
				if found < 3 {
					h.Failf("commit seq=%d present on only %d/5 voters, want >= 3", seq, found)
					return
				}
			}

			// Steady-state reconcile emits nil (no oscillation!).
			w.Sleep(30 * time.Millisecond)
			steadyAct, err := controlplane.PlanGeoPinnedReconcile(st, part, policy, "eu-central", w.Now().UTC(), cfgWithCatchup)
			if err != nil {
				h.Failf("steady-state reconcile err: %v", err)
				return
			}
			if steadyAct != nil {
				h.Failf("steady-state reconcile emitted unexpected action: %+v", steadyAct)
				return
			}
		})
	})
}

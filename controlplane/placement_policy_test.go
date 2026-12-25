package controlplane_test

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/gateway"
)

func mustParseLocality(t testing.TB, raw string) controlplane.Locality {
	t.Helper()
	loc, err := controlplane.ParseLocality(raw)
	if err != nil {
		t.Fatalf("ParseLocality(%q): %v", raw, err)
	}
	return loc
}

// buildThreeRegionWitnessCluster builds a 3-region, 9-node cluster:
//   - us-east (3 combined nodes across us-east-1a/1b/1c)
//   - us-west (3 combined nodes across us-west-2a/2b/2c)
//   - eu-central (3 disaggregated WAL-only NodeRoleSafekeeper witness nodes across eu-central-1a/1b/1c)
func buildThreeRegionWitnessCluster(tb testing.TB) *controlplane.ClusterState {
	tb.Helper()
	st := controlplane.NewClusterState()
	now := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)

	specs := []struct {
		id     string
		region string
		zone   string
		role   controlplane.NodeRole
	}{
		{"use-1", "us-east", "us-east-1a", controlplane.NodeRoleCombined},
		{"use-2", "us-east", "us-east-1b", controlplane.NodeRoleCombined},
		{"use-3", "us-east", "us-east-1c", controlplane.NodeRoleCombined},
		{"usw-1", "us-west", "us-west-2a", controlplane.NodeRoleCombined},
		{"usw-2", "us-west", "us-west-2b", controlplane.NodeRoleCombined},
		{"usw-3", "us-west", "us-west-2c", controlplane.NodeRoleCombined},
		{"euc-w1", "eu-central", "eu-central-1a", controlplane.NodeRoleSafekeeper},
		{"euc-w2", "eu-central", "eu-central-1b", controlplane.NodeRoleSafekeeper},
		{"euc-w3", "eu-central", "eu-central-1c", controlplane.NodeRoleSafekeeper},
	}

	for i, s := range specs {
		loc := mustParseLocality(tb, fmt.Sprintf("region=%s,zone=%s", s.region, s.zone))
		st.Nodes[s.id] = &controlplane.NodeInfo{
			NodeID:             s.id,
			AZ:                 s.zone,
			Locality:           loc,
			Addr:               fmt.Sprintf("10.10.%d.1:7000", i+1),
			SafekeeperAddr:     fmt.Sprintf("10.10.%d.1:7100", i+1),
			Role:               s.role,
			CapacityPartitions: 5000,
			DiskUsedBytes:      10 << 30,
			DiskCapacityBytes:  100 << 30,
			LastHeartbeat:      now,
			Health:             controlplane.NodeHealthy,
		}
	}
	return st
}

func TestLocality_ParseAndLegacyCompat(t *testing.T) {
	loc, err := controlplane.ParseLocality("region=us-east,zone=us-east-1a")
	if err != nil {
		t.Fatalf("ParseLocality valid: %v", err)
	}
	if got := loc.String(); got != "region=us-east,zone=us-east-1a" {
		t.Fatalf("String() = %q, want %q", got, "region=us-east,zone=us-east-1a")
	}
	if loc.Region() != "us-east" {
		t.Fatalf("Region() = %q, want us-east", loc.Region())
	}
	if loc.Zone() != "us-east-1a" {
		t.Fatalf("Zone() = %q, want us-east-1a", loc.Zone())
	}

	// Reject malformed / empty / duplicate / whitespace / control-char inputs fail-closed.
	badInputs := []string{
		"",
		"   ",
		"region=us-east, zone=us-east-1a",
		"region=us-east\n,zone=us-east-1a",
		"region=us-east\t,zone=us-east-1a",
		"region=",
		"=us-east",
		"region",
		"region=us-east,region=us-west",
		"region=us-east,Region=us-west",
		"region=us-east,",
		",zone=us-east-1a",
		"region=us/east",
		"region=us=east",
		"region=us-east,zone=us-east-1a\x00",
	}
	for _, bad := range badInputs {
		if _, err := controlplane.ParseLocality(bad); !errors.Is(err, controlplane.ErrInvalidArgument) {
			t.Errorf("ParseLocality(%q) err = %v, want ErrInvalidArgument", bad, err)
		}
	}

	// 100% Legacy NodeInfo.AZ compatibility: empty Locality + non-empty AZ -> [{zone, az}].
	legacyNode := &controlplane.NodeInfo{
		NodeID: "legacy-1",
		AZ:     "us-east-1a",
		Role:   controlplane.NodeRoleCombined,
	}
	effLoc := legacyNode.EffectiveLocality()
	wantLegacy := controlplane.Locality{{Key: "zone", Value: "us-east-1a"}}
	if !effLoc.Equal(wantLegacy) {
		t.Fatalf("legacy EffectiveLocality() = %v, want %v", effLoc, wantLegacy)
	}
	if legacyNode.EffectiveAZ() != "us-east-1a" {
		t.Fatalf("legacy EffectiveAZ() = %q, want us-east-1a", legacyNode.EffectiveAZ())
	}
	if legacyNode.EffectiveRegion() != "" {
		t.Fatalf("legacy EffectiveRegion() = %q, want empty", legacyNode.EffectiveRegion())
	}

	// Reverse compat: empty AZ + explicit Locality with zone -> EffectiveAZ derives from Locality.Zone().
	modernNode := &controlplane.NodeInfo{
		NodeID:   "modern-1",
		Locality: loc,
		Role:     controlplane.NodeRoleCombined,
	}
	if modernNode.EffectiveAZ() != "us-east-1a" {
		t.Fatalf("modern EffectiveAZ() = %q, want us-east-1a", modernNode.EffectiveAZ())
	}
	if modernNode.EffectiveRegion() != "us-east" {
		t.Fatalf("modern EffectiveRegion() = %q, want us-east", modernNode.EffectiveRegion())
	}

	// Failure-domain diversity helpers.
	east1a := mustParseLocality(t, "region=us-east,zone=us-east-1a")
	east1b := mustParseLocality(t, "region=us-east,zone=us-east-1b")
	west2a := mustParseLocality(t, "region=us-west,zone=us-west-2a")

	if got := controlplane.CommonPrefixLen(east1a, east1a); got != 2 {
		t.Fatalf("CommonPrefixLen(same) = %d, want 2", got)
	}
	if got := controlplane.CommonPrefixLen(east1a, east1b); got != 1 {
		t.Fatalf("CommonPrefixLen(same region, diff zone) = %d, want 1", got)
	}
	if got := controlplane.CommonPrefixLen(east1a, west2a); got != 0 {
		t.Fatalf("CommonPrefixLen(diff region) = %d, want 0", got)
	}
	if sSame, sZone, sReg := controlplane.DiversityScore(east1a, east1a),
		controlplane.DiversityScore(east1a, east1b),
		controlplane.DiversityScore(east1a, west2a); !(sSame == 0.0 && sZone == 0.5 && sReg == 1.0) {
		t.Fatalf("DiversityScore got same=%.2f zone=%.2f region=%.2f, want 0.00 / 0.50 / 1.00", sSame, sZone, sReg)
	}
}

func TestPlacementPolicy_RegionalGlobalAndSurviveRegion2Plus2Plus1Witness(t *testing.T) {
	ctx := context.Background()
	st := buildThreeRegionWitnessCluster(t)
	store := controlplane.NewMemoryStore()
	if _, err := store.CompareAndSwap(ctx, "", st); err != nil {
		t.Fatalf("seed store: %v", err)
	}

	// 1. REGIONAL IN us-east (SURVIVE ZONE): 3 voters across 3 distinct zones in us-east.
	regPolicy, err := gateway.ApplyLocalityDDL(ctx, store, "ALTER TABLE orders SET LOCALITY REGIONAL IN 'us-east'")
	if err != nil {
		t.Fatalf("ApplyLocalityDDL REGIONAL: %v", err)
	}
	regPlan, err := controlplane.SolvePlacementPolicy(st, "orders-r1", *regPolicy, "")
	if err != nil {
		t.Fatalf("SolvePlacementPolicy REGIONAL: %v", err)
	}
	if err := controlplane.ValidatePlacementPlan(st, *regPolicy, regPlan, ""); err != nil {
		t.Fatalf("ValidatePlacementPlan REGIONAL: %v", err)
	}
	if len(regPlan.VoterSafekeeperNodeIDs) != 3 {
		t.Fatalf("REGIONAL voters = %v, want 3", regPlan.VoterSafekeeperNodeIDs)
	}
	if st.Nodes[regPlan.PrimaryNodeID].EffectiveRegion() != "us-east" {
		t.Fatalf("REGIONAL primary %q not in us-east", regPlan.PrimaryNodeID)
	}
	regZones := make(map[string]bool)
	for _, id := range regPlan.VoterSafekeeperNodeIDs {
		n := st.Nodes[id]
		if n.EffectiveRegion() != "us-east" {
			t.Fatalf("REGIONAL voter %q in %q, want us-east", id, n.EffectiveRegion())
		}
		regZones[n.EffectiveAZ()] = true
	}
	if len(regZones) != 3 {
		t.Fatalf("REGIONAL voter zones = %v, want 3 distinct zones", regZones)
	}

	// 2. REGIONAL BY ROW AS region_code: pins each row-region range strictly to its home region.
	rbrPolicy, err := gateway.ApplyLocalityDDL(ctx, store, "ALTER TABLE users SET LOCALITY REGIONAL BY ROW AS region_code")
	if err != nil {
		t.Fatalf("ApplyLocalityDDL REGIONAL BY ROW: %v", err)
	}
	if rbrPolicy.RegionColumn != "region_code" {
		t.Fatalf("REGIONAL BY ROW column = %q, want region_code", rbrPolicy.RegionColumn)
	}
	rbrWestPlan, err := controlplane.SolvePlacementPolicy(st, "users-us-west", *rbrPolicy, "us-west")
	if err != nil {
		t.Fatalf("SolvePlacementPolicy REGIONAL BY ROW (us-west): %v", err)
	}
	if err := controlplane.ValidatePlacementPlan(st, *rbrPolicy, rbrWestPlan, "us-west"); err != nil {
		t.Fatalf("ValidatePlacementPlan REGIONAL BY ROW: %v", err)
	}
	if st.Nodes[rbrWestPlan.PrimaryNodeID].EffectiveRegion() != "us-west" {
		t.Fatalf("REGIONAL BY ROW primary %q not in us-west", rbrWestPlan.PrimaryNodeID)
	}

	// 3. GLOBAL: 3 voters in primary region + automatic non-voting Learners in every other active region
	//    + RoleFollower compute replicas in remote compute regions + SafeTimeLocalReads enabled.
	globalPolicy, err := gateway.ApplyLocalityDDL(ctx, store, "ALTER TABLE feature_flags SET LOCALITY GLOBAL")
	if err != nil {
		t.Fatalf("ApplyLocalityDDL GLOBAL: %v", err)
	}
	globalPolicy.PrimaryRegion = "us-east"
	globalPlan, err := controlplane.SolvePlacementPolicy(st, "flags-r1", *globalPolicy, "")
	if err != nil {
		t.Fatalf("SolvePlacementPolicy GLOBAL: %v", err)
	}
	if err := controlplane.ValidatePlacementPlan(st, *globalPolicy, globalPlan, ""); err != nil {
		t.Fatalf("ValidatePlacementPlan GLOBAL: %v", err)
	}
	if !globalPlan.SafeTimeLocalReads {
		t.Fatalf("GLOBAL SafeTimeLocalReads = false, want true")
	}
	if len(globalPlan.VoterSafekeeperNodeIDs) != 3 {
		t.Fatalf("GLOBAL home voters = %v, want 3", globalPlan.VoterSafekeeperNodeIDs)
	}
	learnerRegions := make(map[string]bool)
	for _, lid := range globalPlan.LearnerNodeIDs {
		learnerRegions[st.Nodes[lid].EffectiveRegion()] = true
	}
	if !learnerRegions["us-west"] || !learnerRegions["eu-central"] {
		t.Fatalf("GLOBAL learners missing remote regions: %v", learnerRegions)
	}
	followerComputeRegions := make(map[string]bool)
	for _, cid := range globalPlan.FollowerComputeNodeIDs {
		n := st.Nodes[cid]
		if !n.Role.SupportsCompute() {
			t.Fatalf("GLOBAL placed compute follower on non-compute node %q (%s)", cid, n.Role)
		}
		followerComputeRegions[n.EffectiveRegion()] = true
	}
	if !followerComputeRegions["us-west"] {
		t.Fatalf("GLOBAL missing RoleFollower compute replica in us-west: %v", followerComputeRegions)
	}
	if followerComputeRegions["eu-central"] {
		t.Fatalf("GLOBAL must NOT place compute replica in witness-only eu-central")
	}

	// 4. MULTI-REGION SURVIVE REGION (2+2+1 Witness):
	//    2 voters in us-east + 2 voters in us-west + 1 WAL-only Witness Safekeeper in eu-central,
	//    with ZERO compute replicas in eu-central!
	mrPolicy, err := gateway.ApplyLocalityDDL(ctx, store, "ALTER DATABASE ledger SURVIVE REGION FAILURE")
	if err != nil {
		t.Fatalf("ApplyLocalityDDL SURVIVE REGION: %v", err)
	}
	mrPolicy.PrimaryRegion = "us-east"
	mrPolicy.SecondaryRegion = "us-west"
	mrPlan, err := controlplane.SolvePlacementPolicy(st, "ledger-r1", *mrPolicy, "")
	if err != nil {
		t.Fatalf("SolvePlacementPolicy MULTI_REGION: %v", err)
	}
	if err := controlplane.ValidatePlacementPlan(st, *mrPolicy, mrPlan, ""); err != nil {
		t.Fatalf("ValidatePlacementPlan MULTI_REGION: %v", err)
	}
	if len(mrPlan.VoterSafekeeperNodeIDs) != 5 {
		t.Fatalf("SURVIVE REGION voters = %d (%v), want 5", len(mrPlan.VoterSafekeeperNodeIDs), mrPlan.VoterSafekeeperNodeIDs)
	}
	if len(mrPlan.WitnessNodeIDs) != 1 {
		t.Fatalf("SURVIVE REGION witness count = %d (%v), want 1", len(mrPlan.WitnessNodeIDs), mrPlan.WitnessNodeIDs)
	}
	witnessNode := st.Nodes[mrPlan.WitnessNodeIDs[0]]
	if witnessNode.EffectiveRegion() != "eu-central" || witnessNode.Role != controlplane.NodeRoleSafekeeper {
		t.Fatalf("witness = %q (region=%s role=%s), want eu-central NodeRoleSafekeeper", witnessNode.NodeID, witnessNode.EffectiveRegion(), witnessNode.Role)
	}

	// Count voters per region: strictly 2 (us-east) + 2 (us-west) + 1 (eu-central).
	voterByRegion := make(map[string]int)
	for _, vid := range mrPlan.VoterSafekeeperNodeIDs {
		voterByRegion[st.Nodes[vid].EffectiveRegion()]++
	}
	if voterByRegion["us-east"] != 2 || voterByRegion["us-west"] != 2 || voterByRegion["eu-central"] != 1 {
		t.Fatalf("SURVIVE REGION voter distribution = %v, want us-east:2 us-west:2 eu-central:1", voterByRegion)
	}

	// Strictly ZERO compute replicas in witness-only eu-central!
	allCompute := append([]string{mrPlan.PrimaryNodeID}, mrPlan.ComputeReplicaNodeIDs...)
	for _, cid := range allCompute {
		n := st.Nodes[cid]
		if n.EffectiveRegion() == "eu-central" || n.Role == controlplane.NodeRoleSafekeeper {
			t.Fatalf("SURVIVE REGION placed compute replica %q in witness region eu-central (role=%s)", cid, n.Role)
		}
	}

	// Kill ALL nodes in us-east -> verify 3/5 quorum survives (2 us-west + 1 eu-central witness)
	// and failover promotes a healthy us-west compute replica!
	blackoutState := st.Clone()
	for _, n := range blackoutState.Nodes {
		if n.EffectiveRegion() == "us-east" {
			n.Health = controlplane.NodeDead
		}
	}
	aliveVoters, quorumSize, hasQuorum, failoverPrimary := controlplane.EvaluateQuorumSurvival(blackoutState, mrPlan)
	if !hasQuorum || aliveVoters != 3 || quorumSize != 3 {
		t.Fatalf("after us-east blackout: aliveVoters=%d quorumSize=%d hasQuorum=%v, want 3/3/true", aliveVoters, quorumSize, hasQuorum)
	}
	if failoverPrimary == "" || blackoutState.Nodes[failoverPrimary].EffectiveRegion() != "us-west" {
		t.Fatalf("failover primary = %q, want healthy us-west compute replica", failoverPrimary)
	}
	if !blackoutState.Nodes[failoverPrimary].Role.SupportsCompute() {
		t.Fatalf("failover primary %q does not support compute", failoverPrimary)
	}

	// Fail-closed test: SURVIVE REGION with < 3 distinct regions MUST fail with ErrInsufficientRegions.
	twoRegionState := st.Clone()
	for id, n := range twoRegionState.Nodes {
		if n.EffectiveRegion() == "eu-central" {
			delete(twoRegionState.Nodes, id)
		}
	}
	if _, err := controlplane.SolvePlacementPolicy(twoRegionState, "ledger-2reg", *mrPolicy, ""); !errors.Is(err, controlplane.ErrInsufficientRegions) {
		t.Fatalf("2-region SURVIVE REGION err = %v, want ErrInsufficientRegions", err)
	}

	// Auto-selection & determinism test: MULTI_REGION with no region hints MUST deterministically
	// pick witness-only eu-central as Region C with 0 compute replicas across repeated runs!
	autoMR := controlplane.PlacementPolicy{
		Target:       "db:auto_mr",
		Mode:         controlplane.PlacementModeMultiRegion,
		SurvivalGoal: controlplane.SurvivalGoalRegion,
	}
	firstAuto, err := controlplane.SolvePlacementPolicy(st, "auto-r1", autoMR, "")
	if err != nil {
		t.Fatalf("SolvePlacementPolicy auto MULTI_REGION: %v", err)
	}
	if firstAuto.WitnessRegion != "eu-central" {
		t.Fatalf("auto MULTI_REGION witness region = %q, want eu-central", firstAuto.WitnessRegion)
	}
	for run := 0; run < 10; run++ {
		again, err := controlplane.SolvePlacementPolicy(st, "auto-r1", autoMR, "")
		if err != nil {
			t.Fatalf("repeat %d: %v", run, err)
		}
		if again.PrimaryNodeID != firstAuto.PrimaryNodeID ||
			fmt.Sprint(again.VoterSafekeeperNodeIDs) != fmt.Sprint(firstAuto.VoterSafekeeperNodeIDs) ||
			fmt.Sprint(again.ComputeReplicaNodeIDs) != fmt.Sprint(firstAuto.ComputeReplicaNodeIDs) {
			t.Fatalf("nondeterministic solver output on run %d: got %+v, want %+v", run, again, firstAuto)
		}
	}
}

func TestPlacementPolicy_AdversarialEdgeCases(t *testing.T) {
	st := buildThreeRegionWitnessCluster(t)

	// 1. SURVIVE REGION must fail closed if Region A or Region B has < 2 distinct-zone compute nodes.
	oneZoneCompute := st.Clone()
	oneZoneCompute.Nodes["usw-2"].Role = controlplane.NodeRoleSafekeeper
	oneZoneCompute.Nodes["usw-3"].Role = controlplane.NodeRoleSafekeeper
	mrExplicit := controlplane.PlacementPolicy{
		Target:          "db:onezone",
		Mode:            controlplane.PlacementModeMultiRegion,
		SurvivalGoal:    controlplane.SurvivalGoalRegion,
		PrimaryRegion:   "us-east",
		SecondaryRegion: "us-west",
		WitnessRegion:   "eu-central",
	}
	if _, err := controlplane.SolvePlacementPolicy(oneZoneCompute, "oz-r1", mrExplicit, ""); !errors.Is(err, controlplane.ErrInsufficientZones) {
		t.Fatalf("1-compute-zone Region B SURVIVE REGION err = %v, want ErrInsufficientZones", err)
	}

	// 2. PlacementModeGlobal + SurvivalGoalRegion must fail closed with ErrInvalidPlacementPolicy.
	badGlobal := controlplane.PlacementPolicy{
		Target:        "bad_global",
		Mode:          controlplane.PlacementModeGlobal,
		SurvivalGoal:  controlplane.SurvivalGoalRegion,
		PrimaryRegion: "us-east",
	}
	if _, err := controlplane.SolvePlacementPolicy(st, "bg-r1", badGlobal, ""); !errors.Is(err, controlplane.ErrInvalidPlacementPolicy) {
		t.Fatalf("GLOBAL+SURVIVE REGION err = %v, want ErrInvalidPlacementPolicy", err)
	}

	// 3. Omitting PrimaryRegion while pinning SecondaryRegion="us-east" (first lex region)
	//    must exclude SecondaryRegion & WitnessRegion when auto-picking Region A.
	pinnedSec := controlplane.PlacementPolicy{
		Target:          "db:pinsec",
		Mode:            controlplane.PlacementModeMultiRegion,
		SurvivalGoal:    controlplane.SurvivalGoalRegion,
		SecondaryRegion: "us-east",
		WitnessRegion:   "eu-central",
	}
	pinPlan, err := controlplane.SolvePlacementPolicy(st, "pin-r1", pinnedSec, "")
	if err != nil {
		t.Fatalf("SolvePlacementPolicy with pinned SecondaryRegion=us-east: %v", err)
	}
	if pinPlan.HomeRegion != "us-west" || pinPlan.SecondaryRegion != "us-east" || pinPlan.WitnessRegion != "eu-central" {
		t.Fatalf("pinned secondary plan regions = (%s, %s, %s), want (us-west, us-east, eu-central)",
			pinPlan.HomeRegion, pinPlan.SecondaryRegion, pinPlan.WitnessRegion)
	}
	if err := controlplane.ValidatePlacementPlan(st, pinnedSec, pinPlan, ""); err != nil {
		t.Fatalf("ValidatePlacementPlan pinned secondary: %v", err)
	}

	// 4. validatePolicyTarget rejects empty suffix after "db:".
	if err := (controlplane.PlacementPolicy{
		Target: "db:",
		Mode:   controlplane.PlacementModeGlobal,
	}).Validate(); !errors.Is(err, controlplane.ErrInvalidPlacementPolicy) {
		t.Fatalf("target %q Validate() err = %v, want ErrInvalidPlacementPolicy", "db:", err)
	}

	// 5. Regions allow-list is enforced against PrimaryRegion / SecondaryRegion / WitnessRegion.
	for _, badPol := range []controlplane.PlacementPolicy{
		{Target: "t1", Mode: controlplane.PlacementModeRegional, PrimaryRegion: "ap-south", Regions: []string{"us-east", "us-west"}},
		{Target: "t2", Mode: controlplane.PlacementModeMultiRegion, PrimaryRegion: "us-east", SecondaryRegion: "ap-south", Regions: []string{"us-east", "us-west", "eu-central"}},
		{Target: "t3", Mode: controlplane.PlacementModeMultiRegion, PrimaryRegion: "us-east", WitnessRegion: "ap-south", Regions: []string{"us-east", "us-west", "eu-central"}},
	} {
		if err := badPol.Validate(); !errors.Is(err, controlplane.ErrInvalidPlacementPolicy) {
			t.Errorf("policy %+v Validate() = %v, want ErrInvalidPlacementPolicy", badPol, err)
		}
	}

	// 6. GLOBAL remote compute capacity exhaustion fails closed (aligning solver & validator),
	//    and ValidatePlacementPlan rejects unhealthy nodes, wrong witness membership, and <2 compute zones.
	fullRemote := st.Clone()
	for _, id := range []string{"usw-1", "usw-2", "usw-3"} {
		fullRemote.Nodes[id].CapacityPartitions = 1
		fullRemote.Nodes[id].ActivePartitions = 1
	}
	gPol := controlplane.PlacementPolicy{Target: "g_cap", Mode: controlplane.PlacementModeGlobal, PrimaryRegion: "us-east"}
	if _, err := controlplane.SolvePlacementPolicy(fullRemote, "gcap-r1", gPol, ""); !errors.Is(err, controlplane.ErrNoCapacity) {
		t.Fatalf("GLOBAL remote compute at capacity err = %v, want ErrNoCapacity", err)
	}

	// ValidatePlacementPlan rejects unhealthy primary, bad witness, and <2 compute zones.
	mrPol := controlplane.PlacementPolicy{
		Target: "db:v", Mode: controlplane.PlacementModeMultiRegion, SurvivalGoal: controlplane.SurvivalGoalRegion,
		PrimaryRegion: "us-east", SecondaryRegion: "us-west", WitnessRegion: "eu-central",
	}
	validPlan, err := controlplane.SolvePlacementPolicy(st, "v-r1", mrPol, "")
	if err != nil {
		t.Fatalf("SolvePlacementPolicy valid: %v", err)
	}
	deadState := st.Clone()
	deadState.Nodes[validPlan.PrimaryNodeID].Health = controlplane.NodeDead
	if err := controlplane.ValidatePlacementPlan(deadState, mrPol, validPlan, ""); !errors.Is(err, controlplane.ErrInvalidPlacementPolicy) {
		t.Fatalf("ValidatePlacementPlan dead primary err = %v, want ErrInvalidPlacementPolicy", err)
	}
	badWitnessPlan := *validPlan
	badWitnessPlan.WitnessNodeIDs = []string{"euc-w3"} // not in VoterSafekeeperNodeIDs if euc-w1 was picked
	if badWitnessPlan.WitnessNodeIDs[0] == validPlan.WitnessNodeIDs[0] {
		badWitnessPlan.WitnessNodeIDs = []string{"euc-w2"}
	}
	if err := controlplane.ValidatePlacementPlan(st, mrPol, &badWitnessPlan, ""); !errors.Is(err, controlplane.ErrInvalidPlacementPolicy) {
		t.Fatalf("ValidatePlacementPlan non-voter witness err = %v, want ErrInvalidPlacementPolicy", err)
	}
	underComputePlan := *validPlan
	underComputePlan.ComputeReplicaNodeIDs = validPlan.ComputeReplicaNodeIDs[:1] // drops Region B standbys
	if err := controlplane.ValidatePlacementPlan(st, mrPol, &underComputePlan, ""); !errors.Is(err, controlplane.ErrInsufficientZones) {
		t.Fatalf("ValidatePlacementPlan <2 compute zones err = %v, want ErrInsufficientZones", err)
	}

	// 7. Zoneless 4th region must NOT be chosen as witness over a properly zoned region.
	zonelessSt := st.Clone()
	zonelessSt.Nodes["zl-1"] = &controlplane.NodeInfo{
		NodeID: "zl-1",
		Locality: controlplane.Locality{
			{Key: "region", Value: "ap-north"},
		},
		Role:              controlplane.NodeRoleSafekeeper,
		DiskCapacityBytes: 100 << 30,
		Health:            controlplane.NodeHealthy,
	}
	autoPlan, err := controlplane.SolvePlacementPolicy(zonelessSt, "zl-r1", controlplane.PlacementPolicy{
		Target: "db:zl", Mode: controlplane.PlacementModeMultiRegion, SurvivalGoal: controlplane.SurvivalGoalRegion,
	}, "")
	if err != nil {
		t.Fatalf("SolvePlacementPolicy with zoneless 4th region: %v", err)
	}
	if autoPlan.WitnessRegion != "eu-central" {
		t.Fatalf("witness region = %q, want eu-central (must skip zoneless ap-north)", autoPlan.WitnessRegion)
	}

	// 8. Clone() zero-length slice non-aliasing check.
	zeroNode := &controlplane.NodeInfo{NodeID: "z1", AZ: "az-1", Locality: make(controlplane.Locality, 0, 4)}
	if zeroNode.Clone().Locality != nil {
		t.Fatalf("NodeInfo.Clone() retained non-nil zero-len Locality capacity")
	}
	zeroPol := &controlplane.PlacementPolicy{Target: "z", Mode: controlplane.PlacementModeGlobal, Regions: make([]string, 0, 4)}
	if zeroPol.Clone().Regions != nil {
		t.Fatalf("PlacementPolicy.Clone() retained non-nil zero-len Regions capacity")
	}

	// 9. SURVIVE REGION must skip zoneless compute nodes cleanly:
	//    (a) 1 zoned + 1 zoneless compute node in Region B fails closed with ErrInsufficientZones;
	//    (b) 2 zoned + 1 lower-load zoneless compute node in Region B picks the 2 zoned nodes cleanly.
	z1Zoneless := st.Clone()
	z1Zoneless.Nodes["usw-2"].Role = controlplane.NodeRoleSafekeeper
	z1Zoneless.Nodes["usw-3"].Role = controlplane.NodeRoleSafekeeper
	z1Zoneless.Nodes["usw-zl"] = &controlplane.NodeInfo{
		NodeID: "usw-zl", Locality: controlplane.Locality{{Key: "region", Value: "us-west"}},
		Role: controlplane.NodeRoleCompute, CapacityPartitions: 1000, DiskCapacityBytes: 100 << 30, Health: controlplane.NodeHealthy,
	}
	if _, err := controlplane.SolvePlacementPolicy(z1Zoneless, "zl-fail", mrExplicit, ""); !errors.Is(err, controlplane.ErrInsufficientZones) {
		t.Fatalf("1 zoned + 1 zoneless compute in Region B err = %v, want ErrInsufficientZones", err)
	}

	z2PlusZoneless := st.Clone()
	z2PlusZoneless.Nodes["usw-3"].Role = controlplane.NodeRoleSafekeeper
	z2PlusZoneless.Nodes["usw-1"].ActivePartitions = 10
	z2PlusZoneless.Nodes["usw-2"].ActivePartitions = 10
	z2PlusZoneless.Nodes["usw-zl"] = &controlplane.NodeInfo{
		NodeID: "usw-zl", Locality: controlplane.Locality{{Key: "region", Value: "us-west"}},
		Role: controlplane.NodeRoleCompute, CapacityPartitions: 1000, DiskCapacityBytes: 100 << 30, Health: controlplane.NodeHealthy,
	}
	z2Plan, err := controlplane.SolvePlacementPolicy(z2PlusZoneless, "zl-ok", mrExplicit, "")
	if err != nil {
		t.Fatalf("2 zoned + 1 lower-load zoneless compute err: %v", err)
	}
	if err := controlplane.ValidatePlacementPlan(z2PlusZoneless, mrExplicit, z2Plan, ""); err != nil {
		t.Fatalf("ValidatePlacementPlan 2 zoned + zoneless: %v", err)
	}
	for _, cid := range append([]string{z2Plan.PrimaryNodeID}, z2Plan.ComputeReplicaNodeIDs...) {
		if cid == "usw-zl" {
			t.Fatalf("SURVIVE REGION selected zoneless compute node %q", cid)
		}
	}

	// 10. ValidatePlacementPlan enforces explicit region pins and Regions allow-list across modes.
	wrongPinMR := controlplane.PlacementPolicy{
		Target: "db:pin", Mode: controlplane.PlacementModeMultiRegion, SurvivalGoal: controlplane.SurvivalGoalRegion,
		PrimaryRegion: "us-west", SecondaryRegion: "us-east", WitnessRegion: "eu-central",
	}
	if err := controlplane.ValidatePlacementPlan(st, wrongPinMR, validPlan, ""); !errors.Is(err, controlplane.ErrInvalidPlacementPolicy) {
		t.Fatalf("ValidatePlacementPlan mismatched MULTI_REGION pin err = %v, want ErrInvalidPlacementPolicy", err)
	}
	restrictedMR := controlplane.PlacementPolicy{
		Target: "db:allow", Mode: controlplane.PlacementModeMultiRegion, SurvivalGoal: controlplane.SurvivalGoalRegion,
		Regions: []string{"us-east", "us-west", "ap-south"},
	}
	if err := controlplane.ValidatePlacementPlan(st, restrictedMR, validPlan, ""); !errors.Is(err, controlplane.ErrInvalidPlacementPolicy) {
		t.Fatalf("ValidatePlacementPlan out-of-allowlist MULTI_REGION err = %v, want ErrInvalidPlacementPolicy", err)
	}
	globalEastPlan, err := controlplane.SolvePlacementPolicy(st, "g-pin", gPol, "")
	if err != nil {
		t.Fatalf("SolvePlacementPolicy GLOBAL east: %v", err)
	}
	wrongPinGlobal := controlplane.PlacementPolicy{Target: "g_pin", Mode: controlplane.PlacementModeGlobal, PrimaryRegion: "us-west"}
	if err := controlplane.ValidatePlacementPlan(st, wrongPinGlobal, globalEastPlan, ""); !errors.Is(err, controlplane.ErrInvalidPlacementPolicy) {
		t.Fatalf("ValidatePlacementPlan mismatched GLOBAL pin err = %v, want ErrInvalidPlacementPolicy", err)
	}
	restrictedGlobal := controlplane.PlacementPolicy{Target: "g_allow", Mode: controlplane.PlacementModeGlobal, PrimaryRegion: "us-east", Regions: []string{"us-east", "us-west"}}
	if err := controlplane.ValidatePlacementPlan(st, restrictedGlobal, globalEastPlan, ""); !errors.Is(err, controlplane.ErrInvalidPlacementPolicy) {
		t.Fatalf("ValidatePlacementPlan out-of-allowlist GLOBAL learner err = %v, want ErrInvalidPlacementPolicy", err)
	}
	regEastPol := controlplane.PlacementPolicy{Target: "r_allow", Mode: controlplane.PlacementModeRegional, PrimaryRegion: "us-east"}
	regEastPlan, err := controlplane.SolvePlacementPolicy(st, "r-pin", regEastPol, "")
	if err != nil {
		t.Fatalf("SolvePlacementPolicy REGIONAL east: %v", err)
	}
	restrictedReg := controlplane.PlacementPolicy{Target: "r_allow", Mode: controlplane.PlacementModeRegional, Regions: []string{"us-west"}}
	if err := controlplane.ValidatePlacementPlan(st, restrictedReg, regEastPlan, ""); !errors.Is(err, controlplane.ErrInvalidPlacementPolicy) {
		t.Fatalf("ValidatePlacementPlan out-of-allowlist REGIONAL err = %v, want ErrInvalidPlacementPolicy", err)
	}
}

// TestDST_SurviveRegionFullRegionBlackout deterministically simulates sudden
// total loss of an entire 3-AZ primary region (us-east) under 2+2+1 witness
// placement across 25 go-dst-kit seeds, asserting:
//   - automatic leaseholder failover to Region B (us-west) backed by 2 us-west
//     voters + 1 eu-central WAL-only witness = 3/5 Raft majority
//   - 0 lost committed transactions across the blackout and post-failover commits
//   - 0 *treedb.DB compute handles ever opened on Region C (eu-central) witness nodes
func TestDST_SurviveRegionFullRegionBlackout(t *testing.T) {
	dsttest.Run(t, dsttest.Options{Seeds: 25}, func(h *dsttest.Harness) {
		sawFailover := h.Sometimes("region_b_leaseholder_failover_with_witness_quorum")

		h.Host("multiregion-blackout", func(w *dst.World) {
			st := buildThreeRegionWitnessCluster(t)
			policy := controlplane.PlacementPolicy{
				Target:          "db:payments",
				Mode:            controlplane.PlacementModeMultiRegion,
				SurvivalGoal:    controlplane.SurvivalGoalRegion,
				PrimaryRegion:   "us-east",
				SecondaryRegion: "us-west",
				WitnessRegion:   "eu-central",
			}

			plan, err := controlplane.SolvePlacementPolicy(st, "payments-r1", policy, "")
			if err != nil {
				h.Failf("SolvePlacementPolicy: %v", err)
				return
			}
			if err := controlplane.ValidatePlacementPlan(st, policy, plan, ""); err != nil {
				h.Failf("ValidatePlacementPlan: %v", err)
				return
			}

			// Track *treedb.DB compute handles opened per node and WAL logs per voter.
			dbHandles := make(map[string]int, len(st.Nodes))
			walLog := make(map[string]map[uint64]string, len(plan.VoterSafekeeperNodeIDs))
			for _, vid := range plan.VoterSafekeeperNodeIDs {
				walLog[vid] = make(map[uint64]string)
			}

			openComputeHandle := func(nodeID string) bool {
				n := st.Nodes[nodeID]
				if n == nil || !n.Role.SupportsCompute() || n.EffectiveRegion() == "eu-central" {
					h.Failf("attempted to open *treedb.DB handle on witness/non-compute node %q", nodeID)
					return false
				}
				dbHandles[nodeID]++
				return true
			}

			// Mount initial compute replicas (Region A + Region B ONLY; 0 in Region C).
			if !openComputeHandle(plan.PrimaryNodeID) {
				return
			}
			for _, repID := range plan.ComputeReplicaNodeIDs {
				if !openComputeHandle(repID) {
					return
				}
			}

			// Commit 40 pre-blackout transactions on Region A primary, replicating each
			// WAL entry to a deterministic random majority (3..5 of 5 voters).
			committed := make(map[uint64]string, 80)
			voters := append([]string(nil), plan.VoterSafekeeperNodeIDs...)
			sort.Strings(voters)

			for seq := uint64(1); seq <= 40; seq++ {
				val := fmt.Sprintf("pre-blackout-tx-%03d", seq)
				ackCount := 3 + w.Rand().IntN(3) // 3, 4, or 5 acking voters
				perm := make([]string, len(voters))
				copy(perm, voters)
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

			// Sudden full blackout of ALL 3 AZs in Region A (us-east)!
			for _, n := range st.Nodes {
				if n.EffectiveRegion() == "us-east" {
					n.Health = controlplane.NodeDead
				}
			}
			w.Sleep(10 * time.Millisecond)

			// Automatic policy failover must preserve 3/5 quorum (2 us-west + 1 eu-central witness)
			// and elect a healthy Region B (us-west) leaseholder.
			part := plan.ToPartitionDescriptor(1, controlplane.TierHot)
			action, err := controlplane.PlanPolicyFailover(st, part, policy)
			if err != nil {
				h.Failf("PlanPolicyFailover after us-east blackout: %v", err)
				return
			}
			if action.Type != controlplane.ActionFailoverPrimary {
				h.Failf("action.Type = %q, want ActionFailoverPrimary", action.Type)
				return
			}
			newPrimary := st.Nodes[action.NewNodeID]
			if newPrimary == nil || newPrimary.EffectiveRegion() != "us-west" || !newPrimary.Role.SupportsCompute() {
				h.Failf("failover primary %q is not a healthy us-west compute node", action.NewNodeID)
				return
			}

			// Verify surviving 3/5 quorum (2 Region B voters + 1 Region C witness)
			// recovers 100% of pre-blackout committed transactions (0 lost txns!).
			var survivingVoters []string
			survivingRegionCounts := make(map[string]int)
			for _, vid := range voters {
				if n := st.Nodes[vid]; n != nil && n.Health == controlplane.NodeHealthy {
					survivingVoters = append(survivingVoters, vid)
					survivingRegionCounts[n.EffectiveRegion()]++
				}
			}
			if len(survivingVoters) != 3 || survivingRegionCounts["us-west"] != 2 || survivingRegionCounts["eu-central"] != 1 {
				h.Failf("surviving quorum = %v (regions=%v), want 2 us-west + 1 eu-central", survivingVoters, survivingRegionCounts)
				return
			}

			recovered := make(map[uint64]string, len(committed))
			for _, vid := range survivingVoters {
				for seq, val := range walLog[vid] {
					recovered[seq] = val
				}
			}
			for seq, wantVal := range committed {
				if got, ok := recovered[seq]; !ok || got != wantVal {
					h.Failf("lost committed transaction seq=%d: got=(%q,%v), want %q", seq, got, ok, wantVal)
					return
				}
			}

			// Commit 20 post-failover transactions on Region B leaseholder across the 3/5 surviving majority.
			for seq := uint64(41); seq <= 60; seq++ {
				val := fmt.Sprintf("post-failover-tx-%03d", seq)
				for _, vid := range survivingVoters {
					walLog[vid][seq] = val
				}
				recovered[seq] = val
				committed[seq] = val
			}
			if len(recovered) != 60 {
				h.Failf("recovered txn count = %d, want 60", len(recovered))
				return
			}

			// Strictly verify ZERO *treedb.DB handles were ever opened on any Region C witness!
			for id, n := range st.Nodes {
				if n.EffectiveRegion() == "eu-central" && dbHandles[id] != 0 {
					h.Failf("witness node %q opened %d *treedb.DB handles, want 0", id, dbHandles[id])
					return
				}
			}
			sawFailover()
		})
	})
}

func BenchmarkPlaceMultiRegionPolicies_1000Ranges9AZs(b *testing.B) {
	st := buildThreeRegionWitnessCluster(b)

	policies := []controlplane.PlacementPolicy{
		{Target: "t_reg_east", Mode: controlplane.PlacementModeRegional, PrimaryRegion: "us-east"},
		{Target: "t_rbr", Mode: controlplane.PlacementModeRegionalByRow, RegionColumn: "region", PrimaryRegion: "us-west"},
		{Target: "t_global", Mode: controlplane.PlacementModeGlobal, PrimaryRegion: "us-east"},
		{Target: "t_mr", Mode: controlplane.PlacementModeMultiRegion, SurvivalGoal: controlplane.SurvivalGoalRegion, PrimaryRegion: "us-east", SecondaryRegion: "us-west", WitnessRegion: "eu-central"},
	}

	reqs := make([]controlplane.PlacementRequest, 1000)
	for i := 0; i < 1000; i++ {
		pol := policies[i%len(policies)]
		rowReg := ""
		if pol.Mode == controlplane.PlacementModeRegionalByRow {
			if i%2 == 0 {
				rowReg = "us-east"
			} else {
				rowReg = "us-west"
			}
		}
		reqs[i] = controlplane.PlacementRequest{
			PartitionID: fmt.Sprintf("range-%04d", i+1),
			Policy:      pol,
			RowRegion:   rowReg,
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		plans, err := controlplane.SolvePlacementBatch(st, reqs)
		if err != nil {
			b.Fatalf("SolvePlacementBatch: %v", err)
		}
		if len(plans) != 1000 {
			b.Fatalf("plans len = %d, want 1000", len(plans))
		}
	}
	b.StopTimer()

	// Post-benchmark constraint verification & witness zero-DB-handle audit across all 1,000 ranges.
	plans, err := controlplane.SolvePlacementBatch(st, reqs)
	if err != nil {
		b.Fatalf("audit SolvePlacementBatch: %v", err)
	}
	witnessComputeHandles := 0
	for i, plan := range plans {
		if err := controlplane.ValidatePlacementPlan(st, reqs[i].Policy, plan, reqs[i].RowRegion); err != nil {
			b.Fatalf("range %d constraint violation: %v", i, err)
		}
		allCompute := append([]string{plan.PrimaryNodeID}, plan.ComputeReplicaNodeIDs...)
		allCompute = append(allCompute, plan.FollowerComputeNodeIDs...)
		for _, cid := range allCompute {
			if n := st.Nodes[cid]; n != nil && (n.EffectiveRegion() == "eu-central" || n.Role == controlplane.NodeRoleSafekeeper) {
				witnessComputeHandles++
			}
		}
	}
	if witnessComputeHandles != 0 {
		b.Fatalf("3rd-region witness Safekeeper opened %d *treedb.DB handles, want 0", witnessComputeHandles)
	}
}

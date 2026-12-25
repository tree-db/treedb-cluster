package controlplane

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
)

// Sentinel errors returned by multi-region placement policy validation and solving.
var (
	ErrInsufficientRegions    = errors.New("controlplane: insufficient distinct regions for placement policy")
	ErrInsufficientZones      = errors.New("controlplane: insufficient distinct zones for placement policy")
	ErrInvalidPlacementPolicy = errors.New("controlplane: invalid placement policy")
)

// PlacementMode identifies one of the 4 declarative multi-region placement modes.
type PlacementMode string

const (
	PlacementModeRegional      PlacementMode = "REGIONAL"
	PlacementModeRegionalByRow PlacementMode = "REGIONAL_BY_ROW"
	PlacementModeGlobal        PlacementMode = "GLOBAL"
	PlacementModeMultiRegion   PlacementMode = "MULTI_REGION"
)

// Valid reports whether m is a recognized PlacementMode.
func (m PlacementMode) Valid() bool {
	return m == PlacementModeRegional || m == PlacementModeRegionalByRow ||
		m == PlacementModeGlobal || m == PlacementModeMultiRegion
}

// SurvivalGoal identifies the failure domain a database/table must survive.
type SurvivalGoal string

const (
	SurvivalGoalZone   SurvivalGoal = "ZONE"
	SurvivalGoalRegion SurvivalGoal = "REGION"
)

// Valid reports whether g is a recognized SurvivalGoal.
func (g SurvivalGoal) Valid() bool { return g == SurvivalGoalZone || g == SurvivalGoalRegion }

// PlacementPolicy declares multi-region voter, witness, learner, and compute
// placement constraints for a database, table, or collection.
type PlacementPolicy struct {
	Target             string        `json:"target"`
	Mode               PlacementMode `json:"mode"`
	SurvivalGoal       SurvivalGoal  `json:"survival_goal,omitempty"`
	PrimaryRegion      string        `json:"primary_region,omitempty"`
	SecondaryRegion    string        `json:"secondary_region,omitempty"`
	WitnessRegion      string        `json:"witness_region,omitempty"`
	Regions            []string      `json:"regions,omitempty"`
	RegionColumn       string        `json:"region_column,omitempty"`
	RowRegionKeyPrefix string        `json:"row_region_key_prefix,omitempty"`
	ReadConsistency    string        `json:"read_consistency,omitempty"`
	Version            uint64        `json:"version,omitempty"`
	UpdatedAt          time.Time     `json:"updated_at,omitempty"`
}

// Clone returns a deep copy of p.
func (p *PlacementPolicy) Clone() *PlacementPolicy {
	if p == nil {
		return nil
	}
	cp := *p
	if len(p.Regions) > 0 {
		cp.Regions = append([]string(nil), p.Regions...)
	} else {
		cp.Regions = nil
	}
	return &cp
}

// Normalized fills canonical defaults and validates p fail-closed.
func (p PlacementPolicy) Normalized() (PlacementPolicy, error) {
	out := p
	out.Target = strings.TrimSpace(out.Target)
	if err := validatePolicyTarget(out.Target); err != nil {
		return PlacementPolicy{}, err
	}
	if !out.Mode.Valid() {
		return PlacementPolicy{}, fmt.Errorf("%w: unsupported mode %q", ErrInvalidPlacementPolicy, out.Mode)
	}
	if out.SurvivalGoal == "" {
		if out.Mode == PlacementModeMultiRegion {
			out.SurvivalGoal = SurvivalGoalRegion
		} else {
			out.SurvivalGoal = SurvivalGoalZone
		}
	}
	if !out.SurvivalGoal.Valid() {
		return PlacementPolicy{}, fmt.Errorf("%w: unsupported survival goal %q", ErrInvalidPlacementPolicy, out.SurvivalGoal)
	}
	for _, kv := range [][2]string{
		{"primary_region", out.PrimaryRegion},
		{"secondary_region", out.SecondaryRegion},
		{"witness_region", out.WitnessRegion},
	} {
		if kv[1] != "" {
			if err := validateLocalityToken(kv[0], kv[1]); err != nil {
				return PlacementPolicy{}, fmt.Errorf("%w: %v", ErrInvalidPlacementPolicy, err)
			}
		}
	}
	if len(out.Regions) > 0 {
		cp := make([]string, len(out.Regions))
		seen := make(map[string]struct{}, len(out.Regions))
		for i, r := range out.Regions {
			if err := validateLocalityToken("region", r); err != nil {
				return PlacementPolicy{}, fmt.Errorf("%w: %v", ErrInvalidPlacementPolicy, err)
			}
			if _, dup := seen[r]; dup {
				return PlacementPolicy{}, fmt.Errorf("%w: duplicate region %q", ErrInvalidPlacementPolicy, r)
			}
			seen[r] = struct{}{}
			cp[i] = r
		}
		out.Regions = cp
		for _, kv := range [][2]string{
			{"primary_region", out.PrimaryRegion},
			{"secondary_region", out.SecondaryRegion},
			{"witness_region", out.WitnessRegion},
		} {
			if kv[1] != "" && !containsString(out.Regions, kv[1]) {
				return PlacementPolicy{}, fmt.Errorf("%w: %s %q is not in allowed regions %v", ErrInvalidPlacementPolicy, kv[0], kv[1], out.Regions)
			}
		}
	}
	switch out.Mode {
	case PlacementModeRegional:
		if out.SurvivalGoal == SurvivalGoalRegion {
			return PlacementPolicy{}, fmt.Errorf("%w: REGIONAL only supports SURVIVE ZONE", ErrInvalidPlacementPolicy)
		}
	case PlacementModeRegionalByRow:
		if out.RegionColumn == "" {
			out.RegionColumn = "region"
		}
		if err := validateLocalityToken("region_column", out.RegionColumn); err != nil {
			return PlacementPolicy{}, fmt.Errorf("%w: %v", ErrInvalidPlacementPolicy, err)
		}
		if out.SurvivalGoal == SurvivalGoalRegion {
			if (out.PrimaryRegion != "" && out.PrimaryRegion == out.SecondaryRegion) ||
				(out.PrimaryRegion != "" && out.PrimaryRegion == out.WitnessRegion) ||
				(out.SecondaryRegion != "" && out.SecondaryRegion == out.WitnessRegion) {
				return PlacementPolicy{}, fmt.Errorf("%w: primary, secondary, and witness regions must be distinct", ErrInvalidPlacementPolicy)
			}
		}
	case PlacementModeGlobal:
		if out.SurvivalGoal == SurvivalGoalRegion {
			return PlacementPolicy{}, fmt.Errorf("%w: GLOBAL only supports SURVIVE ZONE (use MULTI_REGION for SURVIVE REGION)", ErrInvalidPlacementPolicy)
		}
		if out.ReadConsistency == "" {
			out.ReadConsistency = "safe_time_follower_read"
		}
	case PlacementModeMultiRegion:
		if out.SurvivalGoal != SurvivalGoalRegion {
			return PlacementPolicy{}, fmt.Errorf("%w: MULTI_REGION requires SURVIVE REGION", ErrInvalidPlacementPolicy)
		}
		if (out.PrimaryRegion != "" && out.PrimaryRegion == out.SecondaryRegion) ||
			(out.PrimaryRegion != "" && out.PrimaryRegion == out.WitnessRegion) ||
			(out.SecondaryRegion != "" && out.SecondaryRegion == out.WitnessRegion) {
			return PlacementPolicy{}, fmt.Errorf("%w: primary, secondary, and witness regions must be distinct", ErrInvalidPlacementPolicy)
		}
	}
	return out, nil
}

// Validate checks p fail-closed.
func (p PlacementPolicy) Validate() error { _, err := p.Normalized(); return err }

func validatePolicyTarget(target string) error {
	if target == "" {
		return fmt.Errorf("%w: target is empty", ErrInvalidPlacementPolicy)
	}
	if strings.HasPrefix(target, "db:") && len(target) == len("db:") {
		return fmt.Errorf("%w: empty database name in target %q", ErrInvalidPlacementPolicy, target)
	}
	segStart := true
	for i := 0; i < len(target); i++ {
		c := target[i]
		alnum := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
		if c == ':' || c == '.' {
			if segStart || i == len(target)-1 {
				return fmt.Errorf("%w: invalid target %q", ErrInvalidPlacementPolicy, target)
			}
			segStart = true
			continue
		}
		if (segStart && !alnum) || (!alnum && c != '_' && c != '-') {
			return fmt.Errorf("%w: invalid target %q", ErrInvalidPlacementPolicy, target)
		}
		segStart = false
	}
	return nil
}

// PlacementRequest describes one range placement request in a batch.
type PlacementRequest struct {
	PartitionID string
	Policy      PlacementPolicy
	RowRegion   string
}

// PlacementPlan is the deterministic, constraint-verified placement solution
// for a single partition/range.
type PlacementPlan struct {
	PartitionID            string        `json:"partition_id"`
	PolicyMode             PlacementMode `json:"policy_mode"`
	Survival               SurvivalGoal  `json:"survival_goal"`
	PrimaryNodeID          string        `json:"primary_node_id"`
	ComputeReplicaNodeIDs  []string      `json:"compute_replica_node_ids,omitempty"`
	VoterSafekeeperNodeIDs []string      `json:"voter_safekeeper_node_ids"`
	WitnessNodeIDs         []string      `json:"witness_node_ids,omitempty"`
	LearnerNodeIDs         []string      `json:"learner_node_ids,omitempty"`
	FollowerComputeNodeIDs []string      `json:"follower_compute_node_ids,omitempty"`
	SafeTimeLocalReads     bool          `json:"safe_time_local_reads,omitempty"`
	HomeRegion             string        `json:"home_region,omitempty"`
	SecondaryRegion        string        `json:"secondary_region,omitempty"`
	WitnessRegion          string        `json:"witness_region,omitempty"`
}

// ToPartitionDescriptor materializes plan into a PartitionDescriptor while
// strictly keeping WAL-only WitnessNodeIDs out of PrimaryNodeID/ReplicaNodeIDs.
func (p *PlacementPlan) ToPartitionDescriptor(epoch uint64, tier Tier) *PartitionDescriptor {
	if p == nil {
		return nil
	}
	if epoch == 0 {
		epoch = 1
	}
	if !tier.Valid() {
		tier = TierHot
	}
	seen := make(map[string]struct{}, len(p.ComputeReplicaNodeIDs)+len(p.FollowerComputeNodeIDs))
	replicas := make([]string, 0, len(p.ComputeReplicaNodeIDs)+len(p.FollowerComputeNodeIDs))
	for _, list := range [][]string{p.ComputeReplicaNodeIDs, p.FollowerComputeNodeIDs} {
		for _, id := range list {
			if id == "" || id == p.PrimaryNodeID {
				continue
			}
			if _, dup := seen[id]; !dup {
				seen[id] = struct{}{}
				replicas = append(replicas, id)
			}
		}
	}
	return &PartitionDescriptor{
		PartitionID:       p.PartitionID,
		Tier:              tier,
		Epoch:             epoch,
		PrimaryNodeID:     p.PrimaryNodeID,
		ReplicaNodeIDs:    replicas,
		SafekeeperNodeIDs: append([]string(nil), p.VoterSafekeeperNodeIDs...),
		State:             PartitionActive,
		Version:           1,
	}
}

// PlacementSolverConfig tunes multi-region placement solving.
type PlacementSolverConfig struct {
	MaxDiskUtilization float64
}

func (c PlacementSolverConfig) withDefaults() PlacementSolverConfig {
	if c.MaxDiskUtilization <= 0 || c.MaxDiskUtilization > 1.0 {
		c.MaxDiskUtilization = defaultMaxDiskUtilization
	}
	return c
}

type solverNode struct {
	id, region, zone                 string
	role                             NodeRole
	diskUtil                         float64
	capacity                         int
	computeLoad, voterLoad, primLoad int
}

func (n *solverNode) computeEligible() bool {
	return n.role.SupportsCompute() && (n.capacity == 0 || n.computeLoad < n.capacity)
}

type solverRegion struct {
	name           string
	voterNodes     []int
	witnessNodes   []int
	computeNodes   []int
	voterZoneCount int
	isWitnessOnly  bool
}

// PlacementSolver is a pure, deterministic constraint solver indexed once over
// an immutable ClusterState snapshot (never mutates input state).
type PlacementSolver struct {
	cfg       PlacementSolverConfig
	nodes     []solverNode
	regions   []solverRegion
	regionIdx map[string]int
}

// NewPlacementSolver builds a deterministic solver over an immutable ClusterState.
func NewPlacementSolver(state *ClusterState, cfg PlacementSolverConfig) (*PlacementSolver, error) {
	if state == nil {
		return nil, fmt.Errorf("%w: cluster state is nil", ErrInvalidArgument)
	}
	cfg = cfg.withDefaults()
	computeLoad, skLoad := computeEffectiveLoads(state)
	primaryLoad := computePrimaryLoads(state)

	nodeIDs := make([]string, 0, len(state.Nodes))
	for id, n := range state.Nodes {
		if n != nil {
			nodeIDs = append(nodeIDs, id)
		}
	}
	sort.Strings(nodeIDs)

	s := &PlacementSolver{
		cfg:       cfg,
		nodes:     make([]solverNode, 0, len(nodeIDs)),
		regionIdx: make(map[string]int, 8),
	}
	regionNames := make([]string, 0, 8)
	seenRegion := make(map[string]struct{}, 8)

	for _, id := range nodeIDs {
		n := state.Nodes[id]
		if n.Health != NodeHealthy || n.DiskUtilization() >= cfg.MaxDiskUtilization {
			continue
		}
		reg := n.EffectiveRegion()
		s.nodes = append(s.nodes, solverNode{
			id: id, region: reg, zone: n.EffectiveAZ(), role: n.Role,
			diskUtil: n.DiskUtilization(), capacity: n.CapacityPartitions,
			computeLoad: computeLoad[id], voterLoad: skLoad[id], primLoad: primaryLoad[id],
		})
		if reg != "" {
			if _, ok := seenRegion[reg]; !ok {
				seenRegion[reg] = struct{}{}
				regionNames = append(regionNames, reg)
			}
		}
	}
	sort.Strings(regionNames)
	s.regions = make([]solverRegion, len(regionNames))
	for i, name := range regionNames {
		s.regions[i] = solverRegion{name: name}
		s.regionIdx[name] = i
	}
	for idx := range s.nodes {
		sn := &s.nodes[idx]
		if sn.region == "" {
			continue
		}
		r := &s.regions[s.regionIdx[sn.region]]
		if sn.role.SupportsSafekeeper() {
			r.voterNodes = append(r.voterNodes, idx)
			if sn.role == NodeRoleSafekeeper {
				r.witnessNodes = append(r.witnessNodes, idx)
			}
		}
		if sn.role.SupportsCompute() {
			r.computeNodes = append(r.computeNodes, idx)
		}
	}
	for i := range s.regions {
		r := &s.regions[i]
		r.voterZoneCount = countDistinctZones(s.nodes, r.voterNodes)
		r.isWitnessOnly = len(r.computeNodes) == 0 && len(r.witnessNodes) > 0
	}
	return s, nil
}

func countDistinctZones(nodes []solverNode, idxs []int) int {
	var seen [8]string
	nSeen := 0
	var extra map[string]struct{}
	for _, idx := range idxs {
		z := nodes[idx].zone
		if z == "" || zoneInList(z, seen[:nSeen]) {
			continue
		}
		if nSeen < len(seen) {
			seen[nSeen] = z
			nSeen++
		} else {
			if extra == nil {
				extra = make(map[string]struct{}, 8)
				for i := 0; i < nSeen; i++ {
					extra[seen[i]] = struct{}{}
				}
			}
			extra[z] = struct{}{}
		}
	}
	if extra != nil {
		return len(extra)
	}
	return nSeen
}

// SolvePlacementPolicy computes a pure, deterministic PlacementPlan over state.
func SolvePlacementPolicy(state *ClusterState, partID string, policy PlacementPolicy, rowRegion string) (*PlacementPlan, error) {
	solver, err := NewPlacementSolver(state, PlacementSolverConfig{})
	if err != nil {
		return nil, err
	}
	return solver.Solve(PlacementRequest{PartitionID: partID, Policy: policy, RowRegion: rowRegion})
}

// SolvePlacementBatch deterministically solves a batch of PlacementRequests.
func SolvePlacementBatch(state *ClusterState, reqs []PlacementRequest) ([]*PlacementPlan, error) {
	solver, err := NewPlacementSolver(state, PlacementSolverConfig{})
	if err != nil {
		return nil, err
	}
	plans := make([]*PlacementPlan, len(reqs))
	for i, req := range reqs {
		plan, err := solver.Solve(req)
		if err != nil {
			return nil, err
		}
		plans[i] = plan
	}
	return plans, nil
}

// Solve places one partition according to req.Policy, updating only internal
// virtual load counters on s.
func (s *PlacementSolver) Solve(req PlacementRequest) (*PlacementPlan, error) {
	partID := strings.TrimSpace(req.PartitionID)
	if err := validateSafeID("partition_id", partID); err != nil {
		return nil, err
	}
	pol, err := req.Policy.Normalized()
	if err != nil {
		return nil, err
	}
	switch pol.Mode {
	case PlacementModeRegional:
		return s.solveRegional(partID, pol, pol.PrimaryRegion)
	case PlacementModeRegionalByRow:
		target := strings.TrimSpace(req.RowRegion)
		if target == "" {
			target = pol.PrimaryRegion
		}
		if len(pol.Regions) > 0 {
			if target == "" {
				target = pol.Regions[0]
			} else if !containsString(pol.Regions, target) {
				return nil, fmt.Errorf("%w: row region %q not in allowed regions %v", ErrInvalidPlacementPolicy, target, pol.Regions)
			}
		}
		if pol.SurvivalGoal == SurvivalGoalRegion {
			mrPol := pol
			if target != "" {
				mrPol.PrimaryRegion = target
				if mrPol.SecondaryRegion == target {
					mrPol.SecondaryRegion = ""
				}
				if mrPol.WitnessRegion == target {
					mrPol.WitnessRegion = ""
				}
			}
			plan, err := s.solveMultiRegion(partID, mrPol)
			if err != nil {
				return nil, err
			}
			plan.PolicyMode = PlacementModeRegionalByRow
			return plan, nil
		}
		return s.solveRegional(partID, pol, target)
	case PlacementModeGlobal:
		return s.solveGlobal(partID, pol)
	case PlacementModeMultiRegion:
		return s.solveMultiRegion(partID, pol)
	default:
		return nil, fmt.Errorf("%w: unsupported mode %q", ErrInvalidPlacementPolicy, pol.Mode)
	}
}

func (s *PlacementSolver) regionAllowed(name string, allowed []string) bool {
	return len(allowed) == 0 || containsString(allowed, name)
}

func (s *PlacementSolver) eligibleComputeZoneCount(r *solverRegion) int {
	var seen [8]string
	nSeen := 0
	var extra map[string]struct{}
	for _, idx := range r.computeNodes {
		n := &s.nodes[idx]
		if !n.computeEligible() || n.zone == "" || zoneInList(n.zone, seen[:nSeen]) {
			continue
		}
		if nSeen < len(seen) {
			seen[nSeen] = n.zone
			nSeen++
		} else {
			if extra == nil {
				extra = make(map[string]struct{}, 8)
				for i := 0; i < nSeen; i++ {
					extra[seen[i]] = struct{}{}
				}
			}
			extra[n.zone] = struct{}{}
		}
	}
	if extra != nil {
		return len(extra)
	}
	return nSeen
}

func (s *PlacementSolver) pickComputeRegion(minVoterZones, minComputeZones, exclA, exclB int, allowed []string) (int, error) {
	best, bestLoad := -1, 0
	for i := range s.regions {
		if i == exclA || i == exclB || !s.regionAllowed(s.regions[i].name, allowed) {
			continue
		}
		r := &s.regions[i]
		if len(r.computeNodes) == 0 || r.voterZoneCount < minVoterZones {
			continue
		}
		if minComputeZones > 0 && s.eligibleComputeZoneCount(r) < minComputeZones {
			continue
		}
		eligible, load := false, 0
		for _, idx := range r.computeNodes {
			load += s.nodes[idx].computeLoad
			if s.nodes[idx].computeEligible() {
				eligible = true
			}
		}
		if eligible && (best < 0 || load < bestLoad) {
			best, bestLoad = i, load
		}
	}
	if best < 0 {
		return -1, ErrInsufficientZones
	}
	return best, nil
}

func (s *PlacementSolver) resolveRegion(name string) (int, error) {
	idx, ok := s.regionIdx[name]
	if !ok {
		return -1, fmt.Errorf("%w: region %q has no healthy nodes", ErrInsufficientRegions, name)
	}
	return idx, nil
}

func (s *PlacementSolver) solveRegional(partID string, pol PlacementPolicy, targetRegion string) (*PlacementPlan, error) {
	var (
		rIdx int
		err  error
	)
	if targetRegion != "" {
		rIdx, err = s.resolveRegion(targetRegion)
	} else {
		rIdx, err = s.pickComputeRegion(3, 1, -1, -1, pol.Regions)
	}
	if err != nil {
		return nil, err
	}
	r := &s.regions[rIdx]
	voters, err := s.pickDistinctZoneVoters(r, 3, false)
	if err != nil {
		return nil, err
	}
	primary, standbys, err := s.pickRegionCompute(r, 2, voters, false)
	if err != nil {
		return nil, err
	}
	s.recordPlacement(primary, standbys, voters)
	return &PlacementPlan{
		PartitionID:            partID,
		PolicyMode:             pol.Mode,
		Survival:               SurvivalGoalZone,
		PrimaryNodeID:          s.nodes[primary].id,
		ComputeReplicaNodeIDs:  s.nodeIDs(standbys),
		VoterSafekeeperNodeIDs: s.nodeIDs(voters),
		HomeRegion:             r.name,
	}, nil
}

func (s *PlacementSolver) solveGlobal(partID string, pol PlacementPolicy) (*PlacementPlan, error) {
	var (
		homeIdx int
		err     error
	)
	if pol.PrimaryRegion != "" {
		homeIdx, err = s.resolveRegion(pol.PrimaryRegion)
	} else {
		homeIdx, err = s.pickComputeRegion(3, 1, -1, -1, pol.Regions)
	}
	if err != nil {
		return nil, err
	}
	home := &s.regions[homeIdx]
	voters, err := s.pickDistinctZoneVoters(home, 3, false)
	if err != nil {
		return nil, err
	}
	primary, standbys, err := s.pickRegionCompute(home, 2, voters, false)
	if err != nil {
		return nil, err
	}
	var learners, followers []int
	for i := range s.regions {
		if i == homeIdx || !s.regionAllowed(s.regions[i].name, pol.Regions) {
			continue
		}
		r := &s.regions[i]
		lIdx := s.pickSingleLearner(r)
		if lIdx >= 0 {
			learners = append(learners, lIdx)
		}
		if len(r.computeNodes) > 0 {
			fIdx := s.pickSingleComputeFollower(r, lIdx)
			if fIdx < 0 {
				return nil, fmt.Errorf("%w: GLOBAL remote region %q has no eligible compute capacity for RoleFollower", ErrNoCapacity, r.name)
			}
			followers = append(followers, fIdx)
		}
	}
	for _, idx := range learners {
		s.nodes[idx].voterLoad++
	}
	for _, idx := range followers {
		s.nodes[idx].computeLoad++
	}
	s.recordPlacement(primary, standbys, voters)
	return &PlacementPlan{
		PartitionID:            partID,
		PolicyMode:             PlacementModeGlobal,
		Survival:               SurvivalGoalZone,
		PrimaryNodeID:          s.nodes[primary].id,
		ComputeReplicaNodeIDs:  s.nodeIDs(standbys),
		VoterSafekeeperNodeIDs: s.nodeIDs(voters),
		LearnerNodeIDs:         s.nodeIDs(learners),
		FollowerComputeNodeIDs: s.nodeIDs(followers),
		SafeTimeLocalReads:     true,
		HomeRegion:             home.name,
	}, nil
}

func (s *PlacementSolver) solveMultiRegion(partID string, pol PlacementPolicy) (*PlacementPlan, error) {
	voterRegions := 0
	for i := range s.regions {
		if s.regions[i].voterZoneCount > 0 && s.regionAllowed(s.regions[i].name, pol.Regions) {
			voterRegions++
		}
	}
	if voterRegions < 3 {
		return nil, fmt.Errorf("%w: SURVIVE REGION 2+2+1 requires >= 3 distinct healthy regions, found %d", ErrInsufficientRegions, voterRegions)
	}

	var (
		regA, regB, regC = -1, -1, -1
		err              error
	)
	if pol.SecondaryRegion != "" {
		if regB, err = s.resolveRegion(pol.SecondaryRegion); err != nil {
			return nil, err
		}
	}
	if pol.WitnessRegion != "" {
		if regC, err = s.resolveRegion(pol.WitnessRegion); err != nil {
			return nil, err
		}
	}
	if pol.PrimaryRegion != "" {
		if regA, err = s.resolveRegion(pol.PrimaryRegion); err != nil {
			return nil, err
		}
	} else {
		if regA, err = s.pickComputeRegion(2, 2, regB, regC, pol.Regions); err != nil {
			return nil, err
		}
	}
	if regB < 0 {
		if regB, err = s.pickComputeRegion(2, 2, regA, regC, pol.Regions); err != nil {
			return nil, fmt.Errorf("%w: SURVIVE REGION requires >= 2 compute-capable regions with >= 2 distinct zones", ErrInsufficientRegions)
		}
	} else if regB == regA {
		return nil, fmt.Errorf("%w: secondary_region must differ from primary_region", ErrInvalidPlacementPolicy)
	}
	if regC < 0 {
		if regC = s.pickWitnessRegion(regA, regB, pol.Regions); regC < 0 {
			return nil, fmt.Errorf("%w: no 3rd healthy region available for tie-breaker witness", ErrInsufficientRegions)
		}
	} else if regC == regA || regC == regB {
		return nil, fmt.Errorf("%w: witness_region must differ from primary and secondary regions", ErrInvalidPlacementPolicy)
	}

	rA, rB, rC := &s.regions[regA], &s.regions[regB], &s.regions[regC]
	votersA, err := s.pickDistinctZoneVoters(rA, 2, false)
	if err != nil {
		return nil, err
	}
	votersB, err := s.pickDistinctZoneVoters(rB, 2, false)
	if err != nil {
		return nil, err
	}
	votersC, err := s.pickDistinctZoneVoters(rC, 1, true)
	if err != nil {
		return nil, err
	}
	primaryA, standbysA, err := s.pickRegionCompute(rA, 1, votersA, true)
	if err != nil {
		return nil, err
	}
	if len(standbysA) < 1 {
		return nil, fmt.Errorf("%w: SURVIVE REGION Region A %q requires >= 2 distinct-zone eligible compute nodes", ErrInsufficientZones, rA.name)
	}
	primaryB, standbysB, err := s.pickRegionCompute(rB, 1, votersB, true)
	if err != nil {
		return nil, err
	}
	if len(standbysB) < 1 {
		return nil, fmt.Errorf("%w: SURVIVE REGION Region B %q requires >= 2 distinct-zone eligible compute nodes", ErrInsufficientZones, rB.name)
	}

	allVoters := make([]int, 0, 5)
	allVoters = append(allVoters, votersA...)
	allVoters = append(allVoters, votersB...)
	allVoters = append(allVoters, votersC...)

	allStandbys := make([]int, 0, 1+len(standbysA)+len(standbysB))
	allStandbys = append(allStandbys, standbysA...)
	allStandbys = append(allStandbys, primaryB)
	allStandbys = append(allStandbys, standbysB...)
	s.recordPlacement(primaryA, allStandbys, allVoters)

	return &PlacementPlan{
		PartitionID:            partID,
		PolicyMode:             PlacementModeMultiRegion,
		Survival:               SurvivalGoalRegion,
		PrimaryNodeID:          s.nodes[primaryA].id,
		ComputeReplicaNodeIDs:  s.nodeIDs(allStandbys),
		VoterSafekeeperNodeIDs: s.nodeIDs(allVoters),
		WitnessNodeIDs:         s.nodeIDs(votersC),
		HomeRegion:             rA.name,
		SecondaryRegion:        rB.name,
		WitnessRegion:          rC.name,
	}, nil
}

func (s *PlacementSolver) pickWitnessRegion(regA, regB int, allowed []string) int {
	best, bestRank, bestLoad := -1, -1, 0
	for i := range s.regions {
		if i == regA || i == regB || !s.regionAllowed(s.regions[i].name, allowed) {
			continue
		}
		r := &s.regions[i]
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
		if best < 0 || rank > bestRank || (rank == bestRank && load < bestLoad) {
			best, bestRank, bestLoad = i, rank, load
		}
	}
	return best
}

func (s *PlacementSolver) pickDistinctZoneVoters(r *solverRegion, count int, preferWitness bool) ([]int, error) {
	if r.voterZoneCount < count {
		return nil, fmt.Errorf("%w: region %q needs %d distinct voter zones, has %d", ErrInsufficientZones, r.name, count, r.voterZoneCount)
	}
	picked := make([]int, 0, count)
	var usedZones [5]string
	nZones := 0
	for len(picked) < count {
		best := -1
		for _, idx := range r.voterNodes {
			n := &s.nodes[idx]
			if n.zone == "" || zoneInList(n.zone, usedZones[:nZones]) {
				continue
			}
			if best < 0 || s.betterVoter(idx, best, preferWitness) {
				best = idx
			}
		}
		if best < 0 {
			return nil, fmt.Errorf("%w: region %q could not select %d distinct-zone voters", ErrInsufficientZones, r.name, count)
		}
		picked = append(picked, best)
		usedZones[nZones] = s.nodes[best].zone
		nZones++
	}
	return picked, nil
}

func (s *PlacementSolver) betterVoter(a, b int, preferWitness bool) bool {
	na, nb := &s.nodes[a], &s.nodes[b]
	if preferWitness && (na.role == NodeRoleSafekeeper) != (nb.role == NodeRoleSafekeeper) {
		return na.role == NodeRoleSafekeeper
	}
	if na.voterLoad != nb.voterLoad {
		return na.voterLoad < nb.voterLoad
	}
	if na.diskUtil != nb.diskUtil {
		return na.diskUtil < nb.diskUtil
	}
	return na.id < nb.id
}

func (s *PlacementSolver) pickRegionCompute(r *solverRegion, standbyCount int, preferred []int, requireZone bool) (int, []int, error) {
	primary := -1
	for _, idx := range r.computeNodes {
		if !s.nodes[idx].computeEligible() || (requireZone && s.nodes[idx].zone == "") {
			continue
		}
		if primary < 0 || s.betterCompute(idx, primary, preferred, true) {
			primary = idx
		}
	}
	if primary < 0 {
		return -1, nil, fmt.Errorf("%w: region %q has no eligible compute nodes", ErrNoCapacity, r.name)
	}
	standbys := make([]int, 0, standbyCount)
	var usedZones [5]string
	nZones := 0
	if z := s.nodes[primary].zone; z != "" {
		usedZones[0], nZones = z, 1
	}
	for len(standbys) < standbyCount {
		best := -1
		for _, idx := range r.computeNodes {
			if idx == primary || intInSlice(idx, standbys) || !s.nodes[idx].computeEligible() || (requireZone && s.nodes[idx].zone == "") {
				continue
			}
			if z := s.nodes[idx].zone; z != "" && zoneInList(z, usedZones[:nZones]) {
				continue
			}
			if best < 0 || s.betterCompute(idx, best, preferred, false) {
				best = idx
			}
		}
		if best < 0 {
			break
		}
		standbys = append(standbys, best)
		if z := s.nodes[best].zone; z != "" && nZones < len(usedZones) {
			usedZones[nZones], nZones = z, nZones+1
		}
	}
	return primary, standbys, nil
}

func (s *PlacementSolver) betterCompute(a, b int, preferred []int, isPrimary bool) bool {
	na, nb := &s.nodes[a], &s.nodes[b]
	if pa, pb := intInSlice(a, preferred), intInSlice(b, preferred); pa != pb {
		return pa
	}
	if isPrimary && na.primLoad != nb.primLoad {
		return na.primLoad < nb.primLoad
	}
	if na.computeLoad != nb.computeLoad {
		return na.computeLoad < nb.computeLoad
	}
	if na.diskUtil != nb.diskUtil {
		return na.diskUtil < nb.diskUtil
	}
	return na.id < nb.id
}

func (s *PlacementSolver) pickSingleLearner(r *solverRegion) int {
	best := -1
	for _, idx := range r.voterNodes {
		if best < 0 {
			best = idx
			continue
		}
		na, nb := &s.nodes[idx], &s.nodes[best]
		if ca, cb := na.role.SupportsCompute(), nb.role.SupportsCompute(); ca != cb {
			if ca {
				best = idx
			}
			continue
		}
		if na.voterLoad < nb.voterLoad || (na.voterLoad == nb.voterLoad && (na.diskUtil < nb.diskUtil || (na.diskUtil == nb.diskUtil && na.id < nb.id))) {
			best = idx
		}
	}
	return best
}

func (s *PlacementSolver) pickSingleComputeFollower(r *solverRegion, learnerIdx int) int {
	if learnerIdx >= 0 && s.nodes[learnerIdx].computeEligible() {
		return learnerIdx
	}
	best := -1
	for _, idx := range r.computeNodes {
		if s.nodes[idx].computeEligible() && (best < 0 || s.betterCompute(idx, best, nil, false)) {
			best = idx
		}
	}
	return best
}

func (s *PlacementSolver) recordPlacement(primary int, standbys, voters []int) {
	s.nodes[primary].primLoad++
	s.nodes[primary].computeLoad++
	for _, idx := range standbys {
		s.nodes[idx].computeLoad++
	}
	for _, idx := range voters {
		s.nodes[idx].voterLoad++
	}
}

func (s *PlacementSolver) nodeIDs(idxs []int) []string {
	if len(idxs) == 0 {
		return nil
	}
	out := make([]string, len(idxs))
	for i, idx := range idxs {
		out[i] = s.nodes[idx].id
	}
	return out
}

func zoneInList(z string, list []string) bool {
	for _, x := range list {
		if x == z {
			return true
		}
	}
	return false
}

func intInSlice(v int, list []int) bool {
	for _, x := range list {
		if x == v {
			return true
		}
	}
	return false
}

// ValidatePlacementPlan checks all safety, zone/region anti-affinity, witness,
// and learner invariants of plan against state and policy.
func ValidatePlacementPlan(state *ClusterState, policy PlacementPolicy, plan *PlacementPlan, rowRegion string) error {
	if state == nil || plan == nil {
		return fmt.Errorf("%w: state and plan must be non-nil", ErrInvalidArgument)
	}
	pol, err := policy.Normalized()
	if err != nil {
		return err
	}
	prim := state.Nodes[plan.PrimaryNodeID]
	if prim == nil || prim.Health != NodeHealthy || !prim.Role.SupportsCompute() {
		return fmt.Errorf("%w: invalid or unhealthy primary compute node %q", ErrInvalidPlacementPolicy, plan.PrimaryNodeID)
	}
	for _, list := range [][]string{plan.ComputeReplicaNodeIDs, plan.FollowerComputeNodeIDs} {
		for _, cid := range list {
			if n := state.Nodes[cid]; n == nil || n.Health != NodeHealthy || !n.Role.SupportsCompute() {
				return fmt.Errorf("%w: compute replica %q invalid, unhealthy, or does not support compute", ErrInvalidPlacementPolicy, cid)
			}
		}
	}
	for _, list := range [][]string{plan.VoterSafekeeperNodeIDs, plan.LearnerNodeIDs, plan.WitnessNodeIDs} {
		for _, sid := range list {
			if n := state.Nodes[sid]; n == nil || n.Health != NodeHealthy || !n.Role.SupportsSafekeeper() {
				return fmt.Errorf("%w: safekeeper/learner/witness %q invalid, unhealthy, or does not support safekeeper", ErrInvalidPlacementPolicy, sid)
			}
		}
	}

	switch pol.Mode {
	case PlacementModeRegional, PlacementModeRegionalByRow:
		if pol.Mode == PlacementModeRegionalByRow && pol.SurvivalGoal == SurvivalGoalRegion {
			valPol := pol
			if rowRegion != "" {
				valPol.PrimaryRegion = rowRegion
				if valPol.SecondaryRegion == rowRegion {
					valPol.SecondaryRegion = ""
				}
				if valPol.WitnessRegion == rowRegion {
					valPol.WitnessRegion = ""
				}
			}
			return validateMultiRegion2Plus2Plus1(state, valPol, plan, prim)
		}
		wantRegion := pol.PrimaryRegion
		if pol.Mode == PlacementModeRegionalByRow && rowRegion != "" {
			wantRegion = rowRegion
		}
		if wantRegion == "" {
			wantRegion = plan.HomeRegion
		}
		if wantRegion == "" {
			return fmt.Errorf("%w: %s requires a non-empty home region", ErrInvalidPlacementPolicy, pol.Mode)
		}
		if plan.HomeRegion != "" && plan.HomeRegion != wantRegion {
			return fmt.Errorf("%w: plan HomeRegion %q != expected region %q", ErrInvalidPlacementPolicy, plan.HomeRegion, wantRegion)
		}
		if len(pol.Regions) > 0 && !containsString(pol.Regions, wantRegion) {
			return fmt.Errorf("%w: assigned region %q is not in allowed regions %v", ErrInvalidPlacementPolicy, wantRegion, pol.Regions)
		}
		if len(plan.VoterSafekeeperNodeIDs) != 3 || prim.EffectiveRegion() != wantRegion {
			return fmt.Errorf("%w: %s requires 3 voters and primary in %q", ErrInvalidPlacementPolicy, pol.Mode, wantRegion)
		}
		zones := make(map[string]struct{}, 3)
		for _, vid := range plan.VoterSafekeeperNodeIDs {
			n := state.Nodes[vid]
			z := n.EffectiveAZ()
			if n.EffectiveRegion() != wantRegion || z == "" {
				return fmt.Errorf("%w: voter %q invalid region/zone for %q", ErrInvalidPlacementPolicy, vid, wantRegion)
			}
			zones[z] = struct{}{}
		}
		if len(zones) != 3 {
			return fmt.Errorf("%w: %s requires 3 distinct voter zones, got %d", ErrInsufficientZones, pol.Mode, len(zones))
		}

	case PlacementModeGlobal:
		if plan.HomeRegion == "" {
			return fmt.Errorf("%w: GLOBAL plan requires non-empty HomeRegion", ErrInvalidPlacementPolicy)
		}
		if pol.PrimaryRegion != "" && plan.HomeRegion != pol.PrimaryRegion {
			return fmt.Errorf("%w: GLOBAL HomeRegion %q != pinned PrimaryRegion %q", ErrInvalidPlacementPolicy, plan.HomeRegion, pol.PrimaryRegion)
		}
		if len(pol.Regions) > 0 && !containsString(pol.Regions, plan.HomeRegion) {
			return fmt.Errorf("%w: GLOBAL HomeRegion %q is not in allowed regions %v", ErrInvalidPlacementPolicy, plan.HomeRegion, pol.Regions)
		}
		if !plan.SafeTimeLocalReads || len(plan.VoterSafekeeperNodeIDs) != 3 || prim.EffectiveRegion() != plan.HomeRegion {
			return fmt.Errorf("%w: GLOBAL requires SafeTimeLocalReads, primary in home region %q, and 3 home voters", ErrInvalidPlacementPolicy, plan.HomeRegion)
		}
		homeZones := make(map[string]struct{}, 3)
		for _, vid := range plan.VoterSafekeeperNodeIDs {
			n := state.Nodes[vid]
			z := n.EffectiveAZ()
			if n.EffectiveRegion() != plan.HomeRegion || z == "" {
				return fmt.Errorf("%w: GLOBAL voter %q invalid region/zone for home region %q", ErrInvalidPlacementPolicy, vid, plan.HomeRegion)
			}
			homeZones[z] = struct{}{}
		}
		if len(homeZones) != 3 {
			return fmt.Errorf("%w: GLOBAL home quorum requires 3 distinct zones, got %d", ErrInsufficientZones, len(homeZones))
		}
		learnerRegs, followerRegs := make(map[string]bool), make(map[string]bool)
		for _, lid := range plan.LearnerNodeIDs {
			reg := state.Nodes[lid].EffectiveRegion()
			if len(pol.Regions) > 0 && !containsString(pol.Regions, reg) {
				return fmt.Errorf("%w: GLOBAL learner %q region %q not in allowed regions %v", ErrInvalidPlacementPolicy, lid, reg, pol.Regions)
			}
			learnerRegs[reg] = true
		}
		for _, fid := range plan.FollowerComputeNodeIDs {
			reg := state.Nodes[fid].EffectiveRegion()
			if len(pol.Regions) > 0 && !containsString(pol.Regions, reg) {
				return fmt.Errorf("%w: GLOBAL follower %q region %q not in allowed regions %v", ErrInvalidPlacementPolicy, fid, reg, pol.Regions)
			}
			followerRegs[reg] = true
		}
		for _, n := range state.Nodes {
			if n == nil || n.Health != NodeHealthy || n.DiskUtilization() >= defaultMaxDiskUtilization {
				continue
			}
			reg := n.EffectiveRegion()
			if reg == "" || reg == plan.HomeRegion || (len(pol.Regions) > 0 && !containsString(pol.Regions, reg)) {
				continue
			}
			if n.Role.SupportsSafekeeper() && !learnerRegs[reg] {
				return fmt.Errorf("%w: GLOBAL missing learner in remote region %q", ErrInvalidPlacementPolicy, reg)
			}
			if n.Role.SupportsCompute() && !followerRegs[reg] {
				return fmt.Errorf("%w: GLOBAL missing RoleFollower compute replica in remote region %q", ErrInvalidPlacementPolicy, reg)
			}
		}

	case PlacementModeMultiRegion:
		return validateMultiRegion2Plus2Plus1(state, pol, plan, prim)
	}
	return nil
}

func validateMultiRegion2Plus2Plus1(state *ClusterState, pol PlacementPolicy, plan *PlacementPlan, prim *NodeInfo) error {
	if plan.HomeRegion == "" || plan.SecondaryRegion == "" || plan.WitnessRegion == "" {
		return fmt.Errorf("%w: MULTI_REGION plan requires non-empty HomeRegion, SecondaryRegion, and WitnessRegion", ErrInvalidPlacementPolicy)
	}
	if plan.HomeRegion == plan.SecondaryRegion || plan.HomeRegion == plan.WitnessRegion || plan.SecondaryRegion == plan.WitnessRegion {
		return fmt.Errorf("%w: MULTI_REGION plan regions must be distinct", ErrInvalidPlacementPolicy)
	}
	if pol.PrimaryRegion != "" && plan.HomeRegion != pol.PrimaryRegion {
		return fmt.Errorf("%w: MULTI_REGION HomeRegion %q != pinned PrimaryRegion %q", ErrInvalidPlacementPolicy, plan.HomeRegion, pol.PrimaryRegion)
	}
	if pol.SecondaryRegion != "" && plan.SecondaryRegion != pol.SecondaryRegion {
		return fmt.Errorf("%w: MULTI_REGION SecondaryRegion %q != pinned SecondaryRegion %q", ErrInvalidPlacementPolicy, plan.SecondaryRegion, pol.SecondaryRegion)
	}
	if pol.WitnessRegion != "" && plan.WitnessRegion != pol.WitnessRegion {
		return fmt.Errorf("%w: MULTI_REGION WitnessRegion %q != pinned WitnessRegion %q", ErrInvalidPlacementPolicy, plan.WitnessRegion, pol.WitnessRegion)
	}
	if len(pol.Regions) > 0 {
		for _, reg := range []string{plan.HomeRegion, plan.SecondaryRegion, plan.WitnessRegion} {
			if !containsString(pol.Regions, reg) {
				return fmt.Errorf("%w: MULTI_REGION region %q is not in allowed regions %v", ErrInvalidPlacementPolicy, reg, pol.Regions)
			}
		}
	}
	if len(plan.VoterSafekeeperNodeIDs) != 5 || len(plan.WitnessNodeIDs) != 1 {
		return fmt.Errorf("%w: MULTI_REGION 2+2+1 requires 5 voters and 1 witness", ErrInvalidPlacementPolicy)
	}
	if prim.EffectiveRegion() != plan.HomeRegion {
		return fmt.Errorf("%w: MULTI_REGION primary %q in %q, want HomeRegion %q", ErrInvalidPlacementPolicy, plan.PrimaryNodeID, prim.EffectiveRegion(), plan.HomeRegion)
	}
	witnessID := plan.WitnessNodeIDs[0]
	if !containsString(plan.VoterSafekeeperNodeIDs, witnessID) || state.Nodes[witnessID].EffectiveRegion() != plan.WitnessRegion {
		return fmt.Errorf("%w: witness %q must be a voting safekeeper in WitnessRegion %q", ErrInvalidPlacementPolicy, witnessID, plan.WitnessRegion)
	}
	regZones := make(map[string]map[string]struct{}, 3)
	regCounts := make(map[string]int, 3)
	for _, vid := range plan.VoterSafekeeperNodeIDs {
		n := state.Nodes[vid]
		reg, z := n.EffectiveRegion(), n.EffectiveAZ()
		if z == "" {
			return fmt.Errorf("%w: voter %q missing zone", ErrInvalidPlacementPolicy, vid)
		}
		regCounts[reg]++
		if regZones[reg] == nil {
			regZones[reg] = make(map[string]struct{})
		}
		regZones[reg][z] = struct{}{}
	}
	if len(regCounts) != 3 || regCounts[plan.HomeRegion] != 2 || len(regZones[plan.HomeRegion]) != 2 ||
		regCounts[plan.SecondaryRegion] != 2 || len(regZones[plan.SecondaryRegion]) != 2 ||
		regCounts[plan.WitnessRegion] != 1 {
		return fmt.Errorf("%w: MULTI_REGION 2+2+1 quorum constraint violated (%v)", ErrInvalidPlacementPolicy, regCounts)
	}
	compZones := map[string]map[string]struct{}{
		plan.HomeRegion:      make(map[string]struct{}, 2),
		plan.SecondaryRegion: make(map[string]struct{}, 2),
	}
	for _, cid := range append([]string{plan.PrimaryNodeID}, plan.ComputeReplicaNodeIDs...) {
		n := state.Nodes[cid]
		reg, z := n.EffectiveRegion(), n.EffectiveAZ()
		if reg == plan.WitnessRegion {
			return fmt.Errorf("%w: witness region %q must host 0 compute replicas (found %q)", ErrInvalidPlacementPolicy, plan.WitnessRegion, cid)
		}
		if z == "" {
			return fmt.Errorf("%w: compute replica %q missing zone", ErrInvalidPlacementPolicy, cid)
		}
		if m := compZones[reg]; m != nil {
			m[z] = struct{}{}
		}
	}
	if len(compZones[plan.HomeRegion]) < 2 || len(compZones[plan.SecondaryRegion]) < 2 {
		return fmt.Errorf("%w: MULTI_REGION requires >= 2 distinct-zone compute replicas in both %q and %q", ErrInsufficientZones, plan.HomeRegion, plan.SecondaryRegion)
	}
	return nil
}

// EvaluateQuorumSurvival evaluates whether plan retains a voting Raft majority
// in state and identifies the deterministic failover primary compute node.
func EvaluateQuorumSurvival(state *ClusterState, plan *PlacementPlan) (aliveVoters, quorumSize int, hasQuorum bool, failoverPrimary string) {
	if state == nil || plan == nil || len(plan.VoterSafekeeperNodeIDs) == 0 {
		return 0, 0, false, ""
	}
	quorumSize = len(plan.VoterSafekeeperNodeIDs)/2 + 1
	for _, vid := range plan.VoterSafekeeperNodeIDs {
		if n := state.Nodes[vid]; n != nil && n.Health == NodeHealthy && n.Role.SupportsSafekeeper() {
			aliveVoters++
		}
	}
	if aliveVoters < quorumSize {
		return aliveVoters, quorumSize, false, ""
	}
	if prim := state.Nodes[plan.PrimaryNodeID]; prim != nil && prim.Health == NodeHealthy && prim.Role.SupportsCompute() {
		return aliveVoters, quorumSize, true, plan.PrimaryNodeID
	}
	return aliveVoters, quorumSize, true, pickBestHealthyCompute(state, plan.ComputeReplicaNodeIDs)
}

// PlanPolicyFailover emits a Priority-1 ActionFailoverPrimary promoting a
// healthy surviving compute replica whenever a strict voter majority survives.
func PlanPolicyFailover(state *ClusterState, part *PartitionDescriptor, policy PlacementPolicy) (*PlanAction, error) {
	if state == nil || part == nil {
		return nil, fmt.Errorf("%w: state and partition must be non-nil", ErrInvalidArgument)
	}
	if _, err := policy.Normalized(); err != nil {
		return nil, err
	}
	if len(part.SafekeeperNodeIDs) == 0 {
		return nil, fmt.Errorf("%w: partition %q has no voting safekeepers", ErrNoCapacity, part.PartitionID)
	}
	quorum, aliveVoters := len(part.SafekeeperNodeIDs)/2+1, 0
	for _, vid := range part.SafekeeperNodeIDs {
		if n := state.Nodes[vid]; n != nil && n.Health == NodeHealthy && n.Role.SupportsSafekeeper() {
			aliveVoters++
		}
	}
	if aliveVoters < quorum {
		return nil, fmt.Errorf("%w: only %d/%d voters alive (need %d)", ErrNoCapacity, aliveVoters, len(part.SafekeeperNodeIDs), quorum)
	}
	if prim := state.Nodes[part.PrimaryNodeID]; prim != nil && prim.Health == NodeHealthy && prim.Role.SupportsCompute() {
		return nil, nil
	}
	target := pickBestHealthyCompute(state, part.ReplicaNodeIDs)
	if target == "" {
		return nil, fmt.Errorf("%w: no healthy compute replica available for failover on %q", ErrNoCapacity, part.PartitionID)
	}
	return &PlanAction{
		Type: ActionFailoverPrimary, Priority: 1, PartitionID: part.PartitionID,
		PartitionVersion: part.Version, Epoch: part.Epoch,
		SourcePrimary: part.PrimaryNodeID, SourceNodeID: part.PrimaryNodeID,
		SourceTier: part.Tier, OldNodeID: part.PrimaryNodeID, NewNodeID: target,
		Reason: fmt.Sprintf("policy failover to surviving region %q (%d/%d voters alive)", state.Nodes[target].EffectiveRegion(), aliveVoters, len(part.SafekeeperNodeIDs)),
	}, nil
}

func pickBestHealthyCompute(state *ClusterState, ids []string) string {
	var best *NodeInfo
	for _, id := range ids {
		n := state.Nodes[id]
		if n == nil || n.Health != NodeHealthy || !n.Role.SupportsCompute() {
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

// CountHealthyRegions returns the count of distinct regions hosting at least
// one healthy Safekeeper-capable node in state.
func CountHealthyRegions(state *ClusterState) int {
	if state == nil {
		return 0
	}
	regions := make(map[string]struct{}, 4)
	for _, n := range state.Nodes {
		if n != nil && n.Health == NodeHealthy && n.Role.SupportsSafekeeper() {
			if reg := n.EffectiveRegion(); reg != "" {
				regions[reg] = struct{}{}
			}
		}
	}
	return len(regions)
}

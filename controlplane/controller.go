package controlplane

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/prince776/go-dst-kit/dst"
)

const (
	defaultSuspectTimeout    = 15 * time.Second
	defaultDeadTimeout       = 45 * time.Second
	defaultMaxCASRetries     = 16
	defaultCASBackoffBase    = 2 * time.Millisecond
	defaultCASBackoffMax     = 50 * time.Millisecond
	defaultMigrationLeaseTTL = 30 * time.Second
	minLeaseRenewInterval    = 5 * time.Millisecond
	defaultCleanupTimeout    = 5 * time.Second
)

var (
	errStaleAction     = errors.New("controlplane: planned action stale")
	errHydrationBusy   = errors.New("controlplane: hydration concurrency cap reached")
	errPrePromoteAbort = errors.New("controlplane: pre-promotion learner aborted")
)

// ClusterExecutor executes data-plane lifecycle operations orchestrated by the
// Controller. Implementations MUST be safe to invoke strictly outside any
// MetadataStore locks and should tolerate idempotent retries during crash
// recovery.
type ClusterExecutor interface {
	PromoteReplica(ctx context.Context, part *PartitionDescriptor, newPrimaryNodeID string, nextEpoch uint64) error
	AddReplica(ctx context.Context, part *PartitionDescriptor, nodeID string) error
	RemoveReplica(ctx context.Context, part *PartitionDescriptor, nodeID string) error
	DemoteToCold(ctx context.Context, part *PartitionDescriptor, nextEpoch uint64) error
	PromoteToHot(ctx context.Context, part *PartitionDescriptor, safekeeperIDs []string, nextEpoch uint64) error
	ReplaceSafekeeper(ctx context.Context, part *PartitionDescriptor, oldNodeID, newNodeID string) error
}

// PromoteReplicaResult summarizes the outcome of a replica-aware promotion,
// including any surviving warm standby replicas that failed to follow the new
// epoch and were dropped locally so the Controller removes them from metadata.
type PromoteReplicaResult struct {
	DroppedReplicaIDs []string
}

// ReplicaAwarePromoter is an optional interface implemented by ClusterExecutor
// implementations that transition surviving warm standby replicas during
// PromoteReplica and report any replicas that failed to follow nextEpoch.
type ReplicaAwarePromoter interface {
	PromoteReplicaWithReport(ctx context.Context, part *PartitionDescriptor, newPrimaryNodeID string, nextEpoch uint64) (PromoteReplicaResult, error)
}

// LearnerAwareExecutor is an optional interface implemented by ClusterExecutor
// implementations that support two-phase non-voting Raft Learner replacement:
// AddSafekeeperLearner -> WaitSafekeeperLearnerCaughtUp ->
// PromoteSafekeeperLearner -> RemoveSafekeeperVoter.
//
// When Controller.executor implements LearnerAwareExecutor, ActionReplaceSafekeeper
// executes each phase strictly outside MetadataStore locks while the
// PartitionMigrating lease renewer persists lease heartbeats across learner
// catch-up. Executors that do not implement LearnerAwareExecutor fall back to
// ClusterExecutor.ReplaceSafekeeper unchanged.
type LearnerAwareExecutor interface {
	AddSafekeeperLearner(ctx context.Context, part *PartitionDescriptor, newNodeID string) error
	WaitSafekeeperLearnerCaughtUp(ctx context.Context, part *PartitionDescriptor, newNodeID string) error
	PromoteSafekeeperLearner(ctx context.Context, part *PartitionDescriptor, newNodeID string) error
	RemoveSafekeeperVoter(ctx context.Context, part *PartitionDescriptor, oldNodeID, newNodeID string) error
}

// SafekeeperLearnerReporter is an optional interface implemented by
// ClusterExecutor implementations that can report unpromoted non-voting Raft
// learner node IDs per partition. When implemented, Controller invokes it
// strictly outside MetadataStore locks and feeds the result to both
// Planner.PlanReconcileWithLearners and Controller action revalidation so
// unpromoted learners are consistently excluded from voting-quorum counts.
type SafekeeperLearnerReporter interface {
	UnpromotedSafekeeperLearners(ctx context.Context, state *ClusterState) (map[string][]string, error)
}

// LeaseTransferExecutor is an optional interface implemented by ClusterExecutor
// implementations supporting O(1) zero-copy leaseholder/primary transfer across
// already-voting healthy replicas (M1-2 TransferLeader seam).
type LeaseTransferExecutor interface {
	TransferLease(ctx context.Context, part *PartitionDescriptor, newPrimaryNodeID string, nextEpoch uint64) error
}

// ReplicaLearnerMover is an optional interface implemented by ClusterExecutor
// implementations supporting learner-staged replica migration:
// AddReplicaLearner -> WaitReplicaLearnerHydrated -> PromoteReplicaLearner ->
// RemoveReplicaVoter -> PurgeRangeKeys.
type ReplicaLearnerMover interface {
	AddReplicaLearner(ctx context.Context, part *PartitionDescriptor, newNodeID string) error
	WaitReplicaLearnerHydrated(ctx context.Context, part *PartitionDescriptor, newNodeID string) error
	PromoteReplicaLearner(ctx context.Context, part *PartitionDescriptor, newNodeID string) error
	RemoveReplicaVoter(ctx context.Context, part *PartitionDescriptor, oldNodeID string) error
	PurgeRangeKeys(ctx context.Context, part *PartitionDescriptor, oldNodeID string) error
}

// ReplicaLearnerAborter is an optional cleanup interface invoked when learner
// hydration fails prior to promotion (e.g., target node crash mid-hydration).
type ReplicaLearnerAborter interface {
	AbortReplicaLearner(ctx context.Context, part *PartitionDescriptor, learnerNodeID string) error
}

// NoopExecutor is a default ClusterExecutor that succeeds without side effects,
// useful for metadata-only unit tests and dry-run deployments.
type NoopExecutor struct{}

var _ ClusterExecutor = NoopExecutor{}

func (NoopExecutor) PromoteReplica(context.Context, *PartitionDescriptor, string, uint64) error {
	return nil
}
func (NoopExecutor) AddReplica(context.Context, *PartitionDescriptor, string) error    { return nil }
func (NoopExecutor) RemoveReplica(context.Context, *PartitionDescriptor, string) error { return nil }
func (NoopExecutor) DemoteToCold(context.Context, *PartitionDescriptor, uint64) error  { return nil }
func (NoopExecutor) PromoteToHot(context.Context, *PartitionDescriptor, []string, uint64) error {
	return nil
}
func (NoopExecutor) ReplaceSafekeeper(context.Context, *PartitionDescriptor, string, string) error {
	return nil
}

// ControllerConfig configures a Control Plane Controller.
type ControllerConfig struct {
	Store             MetadataStore
	Executor          ClusterExecutor
	Planner           *Planner
	PlannerConfig     PlannerConfig
	ControllerID      string
	MigrationLeaseTTL time.Duration
	SuspectTimeout    time.Duration
	DeadTimeout       time.Duration
	MaxCASRetries     int
	Clock             func() time.Time
	// World optionally supplies a go-dst-kit simulation World for timers,
	// tickers, goroutines, timeouts, and default Clock. Nil defaults to
	// dst.Or(nil) (standard library in production, active simulated World
	// under dsttest).
	World *dst.World
}

// Controller manages cluster node membership, liveness evaluation, partition
// placement, routing, crash-idempotent failover, and live Hot<->Cold tier
// migration.
type Controller struct {
	store             MetadataStore
	executor          ClusterExecutor
	planner           *Planner
	hydration         *hydrationBudget
	controllerID      string
	migrationLeaseTTL time.Duration
	suspectTimeout    time.Duration
	deadTimeout       time.Duration
	maxCASRetries     int
	clock             func() time.Time
	world             *dst.World
	migSeq            atomic.Uint64
}

// NewController validates cfg and constructs a Controller.
func NewController(cfg ControllerConfig) (*Controller, error) {
	if cfg.Store == nil {
		return nil, fmt.Errorf("%w: metadata store is nil", ErrInvalidArgument)
	}
	suspectTimeout := cfg.SuspectTimeout
	if suspectTimeout <= 0 {
		suspectTimeout = defaultSuspectTimeout
	}
	deadTimeout := cfg.DeadTimeout
	if deadTimeout <= 0 {
		deadTimeout = defaultDeadTimeout
	}
	if deadTimeout < suspectTimeout {
		return nil, fmt.Errorf("%w: dead_timeout (%s) must be >= suspect_timeout (%s)", ErrInvalidArgument, deadTimeout, suspectTimeout)
	}
	maxRetries := cfg.MaxCASRetries
	if maxRetries <= 0 {
		maxRetries = defaultMaxCASRetries
	}
	leaseTTL := cfg.MigrationLeaseTTL
	if leaseTTL <= 0 {
		leaseTTL = defaultMigrationLeaseTTL
	}
	world := dst.Or(cfg.World)
	ctrlID := strings.TrimSpace(cfg.ControllerID)
	if ctrlID == "" {
		ctrlID = fmt.Sprintf("ctrl-%016x", world.Rand().Uint64())
	}
	planner := cfg.Planner
	if planner == nil {
		planner = NewPlanner(cfg.PlannerConfig)
	}
	executor := cfg.Executor
	if executor == nil {
		executor = NoopExecutor{}
	}
	clock := cfg.Clock
	if clock == nil {
		clock = func() time.Time { return world.Now().UTC() }
	}

	abCfg := planner.Config().autoBalancerConfig()
	return &Controller{
		store:             cfg.Store,
		executor:          executor,
		planner:           planner,
		hydration:         newHydrationBudget(abCfg.MaxConcurrentHydrationsPerNode, abCfg.MaxConcurrentSnapshotBytes),
		controllerID:      ctrlID,
		migrationLeaseTTL: leaseTTL,
		suspectTimeout:    suspectTimeout,
		deadTimeout:       deadTimeout,
		maxCASRetries:     maxRetries,
		clock:             clock,
		world:             world,
	}, nil
}

func (c *Controller) now() time.Time {
	return c.clock().UTC()
}

// Store returns the Controller's underlying MetadataStore.
func (c *Controller) Store() MetadataStore {
	return c.store
}

// checkLeaderFence verifies active quorum leadership when c.store implements
// LeaderAwareStore. If expectedTerm > 0 and the authoritative leader tenure
// has changed, checkLeaderFence fails closed with ErrNotLeader.
func (c *Controller) checkLeaderFence(ctx context.Context, expectedTerm uint64) (uint64, error) {
	las, ok := c.store.(LeaderAwareStore)
	if !ok {
		return 0, nil
	}
	term, err := las.LeaderTerm(ctx)
	if err != nil {
		return 0, err
	}
	if expectedTerm > 0 && term != expectedTerm {
		return 0, fmt.Errorf("%w: leader tenure changed %d -> %d", ErrNotLeader, expectedTerm, term)
	}
	return term, nil
}

func (c *Controller) nextMigrationID(partID string, epoch uint64) string {
	seq := c.migSeq.Add(1)
	return fmt.Sprintf("mig-%s-e%d-%d-%d", partID, epoch, c.now().UnixNano(), seq)
}

func (c *Controller) hasActiveMigrationClaim(part *PartitionDescriptor, now time.Time) bool {
	if part == nil || part.State != PartitionMigrating {
		return false
	}
	return part.MigrationOwner != "" && !part.MigrationLeaseUntil.IsZero() && now.Before(part.MigrationLeaseUntil)
}

func migrationClaimMatches(part, prepared *PartitionDescriptor) bool {
	if part == nil || prepared == nil {
		return false
	}
	return part.State == PartitionMigrating &&
		part.MigrationID == prepared.MigrationID &&
		part.MigrationAttempt == prepared.MigrationAttempt &&
		part.MigrationOwner == prepared.MigrationOwner
}

// RegisterNode registers or updates a cluster node and marks it healthy.
func (c *Controller) RegisterNode(ctx context.Context, info NodeInfo) (*NodeInfo, error) {
	info.NodeID = strings.TrimSpace(info.NodeID)
	info.AZ = strings.TrimSpace(info.AZ)
	if err := validateSafeID("node_id", info.NodeID); err != nil {
		return nil, err
	}
	if info.AZ == "" {
		return nil, fmt.Errorf("%w: az is empty", ErrInvalidArgument)
	}
	if !info.Role.Valid() {
		return nil, fmt.Errorf("%w: invalid node role %q", ErrInvalidArgument, info.Role)
	}
	if info.CapacityPartitions < 0 {
		return nil, fmt.Errorf("%w: capacity_partitions must be >= 0", ErrInvalidArgument)
	}
	if info.Capacity != nil {
		if err := info.Capacity.Validate(); err != nil {
			return nil, err
		}
	}

	var saved *NodeInfo
	err := c.mutateState(ctx, func(st *ClusterState) (bool, error) {
		now := c.now()
		node := info.Clone()
		if node.LastHeartbeat.IsZero() {
			node.LastHeartbeat = now
		}
		if !node.Health.Valid() {
			node.Health = NodeHealthy
		}
		if prev, ok := st.Nodes[node.NodeID]; ok && prev != nil {
			if !node.Role.SupportsCompute() || !node.Role.SupportsSafekeeper() {
				for _, part := range st.Partitions {
					if part == nil {
						continue
					}
					if !node.Role.SupportsCompute() {
						hasCompute := part.PrimaryNodeID == node.NodeID || containsString(part.ReplicaNodeIDs, node.NodeID)
						if !hasCompute && part.State == PartitionMigrating {
							hasCompute = containsString(part.TargetReplicaIDs, node.NodeID) ||
								(part.PendingAction != ActionReplaceSafekeeper &&
									(part.PendingNewNodeID == node.NodeID || part.PendingOldNodeID == node.NodeID))
						}
						if hasCompute {
							return false, fmt.Errorf(
								"%w: cannot change node %q role to %q while hosting compute partition %q",
								ErrConflict, node.NodeID, node.Role, part.PartitionID,
							)
						}
					}
					if !node.Role.SupportsSafekeeper() {
						hasSK := containsString(part.SafekeeperNodeIDs, node.NodeID)
						if !hasSK && part.State == PartitionMigrating {
							hasSK = containsString(part.TargetSafekeeperIDs, node.NodeID) ||
								(part.PendingAction == ActionReplaceSafekeeper &&
									(part.PendingNewNodeID == node.NodeID || part.PendingOldNodeID == node.NodeID))
						}
						if hasSK {
							return false, fmt.Errorf(
								"%w: cannot change node %q role to %q while hosting safekeeper for partition %q",
								ErrConflict, node.NodeID, node.Role, part.PartitionID,
							)
						}
					}
				}
			}
			if node.ActivePartitions == 0 {
				node.ActivePartitions = prev.ActivePartitions
			}
			if node.ReportedActivePartitions == 0 {
				node.ReportedActivePartitions = prev.ReportedActivePartitions
				node.ReportedBaselineActivePartitions = prev.ReportedBaselineActivePartitions
			} else if node.ReportedBaselineActivePartitions == 0 {
				node.ReportedBaselineActivePartitions = prev.ActivePartitions
			}
			if node.Capacity == nil && prev.Capacity != nil {
				capCopy := prev.Capacity.Clone()
				node.Capacity = &capCopy
			}
		}
		st.Nodes[node.NodeID] = node
		recomputeActivePartitions(st)
		saved = st.Nodes[node.NodeID].Clone()
		return true, nil
	})
	if err != nil {
		return nil, err
	}
	return saved, nil
}

// Heartbeat refreshes a registered node's heartbeat timestamp, revives it to
// NodeHealthy, updates disk utilization, and records optional per-partition
// traffic metrics.
func (c *Controller) Heartbeat(ctx context.Context, req HeartbeatRequest) (*NodeInfo, error) {
	req.NodeID = strings.TrimSpace(req.NodeID)
	if err := validateSafeID("node_id", req.NodeID); err != nil {
		return nil, err
	}
	if req.Capacity != nil {
		if err := req.Capacity.Validate(); err != nil {
			return nil, err
		}
	}
	for i := range req.RangeTelemetry {
		if err := req.RangeTelemetry[i].Validate(); err != nil {
			return nil, err
		}
	}

	var saved *NodeInfo
	err := c.mutateState(ctx, func(st *ClusterState) (bool, error) {
		node, ok := st.Nodes[req.NodeID]
		if !ok || node == nil {
			return false, fmt.Errorf("%w: node %q", ErrNotFound, req.NodeID)
		}
		now := c.now()
		node.LastHeartbeat = now
		if node.Health != NodeDraining {
			node.Health = NodeHealthy
		}
		node.DiskUsedBytes = req.DiskUsedBytes
		if req.DiskCapacityBytes > 0 {
			node.DiskCapacityBytes = req.DiskCapacityBytes
		}
		if req.Capacity != nil {
			if req.DiskUsedBytes == 0 && req.Capacity.DiskUsedBytes > 0 {
				node.DiskUsedBytes = req.Capacity.DiskUsedBytes
			}
			if req.DiskCapacityBytes == 0 && req.Capacity.DiskTotalBytes > 0 {
				node.DiskCapacityBytes = req.Capacity.DiskTotalBytes
			}
		}
		if req.ActivePartitions != nil && *req.ActivePartitions >= 0 {
			node.ReportedActivePartitions = *req.ActivePartitions
			node.ReportedBaselineActivePartitions = node.ActivePartitions
		}
		for partID, metrics := range req.PartitionMetrics {
			part, exists := st.Partitions[partID]
			if !exists || part == nil || part.PrimaryNodeID != req.NodeID {
				continue
			}
			if !metrics.LastWriteAt.IsZero() {
				ts := metrics.LastWriteAt.UTC()
				if ts.After(part.LastWriteAt) {
					part.LastWriteAt = ts
				}
			}
			if metrics.WriteOpsPerSec >= 0 {
				part.WriteOpsPerSec = metrics.WriteOpsPerSec
			}
		}
		if req.Capacity != nil || len(req.RangeTelemetry) > 0 {
			ApplyRangeTelemetryToState(st, req.NodeID, req.Capacity, req.RangeTelemetry, !req.RangeTelemetryDelta)
		}
		saved = node.Clone()
		return true, nil
	})
	if err != nil {
		return nil, err
	}
	return saved, nil
}

// DrainNode marks nodeID as NodeDraining so the two-speed auto-balancer
// evacuates 100% of leases first (O(1)) and replicas second (learner-staged).
func (c *Controller) DrainNode(ctx context.Context, nodeID string) (*NodeInfo, error) {
	nodeID = strings.TrimSpace(nodeID)
	if err := validateSafeID("node_id", nodeID); err != nil {
		return nil, err
	}
	var saved *NodeInfo
	err := c.mutateState(ctx, func(st *ClusterState) (bool, error) {
		node, ok := st.Nodes[nodeID]
		if !ok || node == nil {
			return false, fmt.Errorf("%w: node %q", ErrNotFound, nodeID)
		}
		if node.Health == NodeDead {
			return false, fmt.Errorf("%w: cannot drain dead node %q", ErrConflict, nodeID)
		}
		if node.Health == NodeDraining {
			saved = node.Clone()
			return false, nil
		}
		node.Health = NodeDraining
		saved = node.Clone()
		return true, nil
	})
	if err != nil {
		return nil, err
	}
	return saved, nil
}

// UndrainNode transitions a NodeDraining node back to its heartbeat-derived
// health state (Healthy, Suspect, or Dead) without forging a fresh heartbeat.
func (c *Controller) UndrainNode(ctx context.Context, nodeID string) (*NodeInfo, error) {
	nodeID = strings.TrimSpace(nodeID)
	if err := validateSafeID("node_id", nodeID); err != nil {
		return nil, err
	}
	var saved *NodeInfo
	err := c.mutateState(ctx, func(st *ClusterState) (bool, error) {
		node, ok := st.Nodes[nodeID]
		if !ok || node == nil {
			return false, fmt.Errorf("%w: node %q", ErrNotFound, nodeID)
		}
		if node.Health != NodeDraining {
			saved = node.Clone()
			return false, nil
		}
		nextHealth := NodeHealthy
		if !node.LastHeartbeat.IsZero() {
			elapsed := c.now().Sub(node.LastHeartbeat)
			switch {
			case elapsed >= c.deadTimeout:
				nextHealth = NodeDead
			case elapsed >= c.suspectTimeout:
				nextHealth = NodeSuspect
			}
		}
		node.Health = nextHealth
		saved = node.Clone()
		return true, nil
	})
	if err != nil {
		return nil, err
	}
	return saved, nil
}

// ListNodes returns all registered nodes sorted deterministically by NodeID.
func (c *Controller) ListNodes(ctx context.Context) ([]*NodeInfo, error) {
	st, _, err := c.store.Load(ctx)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil, nil
		}
		return nil, err
	}
	out := make([]*NodeInfo, 0, len(st.Nodes))
	for _, n := range st.Nodes {
		if n != nil {
			out = append(out, n.Clone())
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].NodeID < out[j].NodeID })
	return out, nil
}

// EvaluateHealth transitions nodes through Healthy -> Suspect -> Dead based on
// elapsed time since LastHeartbeat relative to now (defaulting to Clock()).
// Nodes are only degraded by EvaluateHealth; revival requires a fresh
// Heartbeat or RegisterNode. Returns the nodes whose Health changed.
func (c *Controller) EvaluateHealth(ctx context.Context, now time.Time) ([]*NodeInfo, error) {
	if now.IsZero() {
		now = c.now()
	} else {
		now = now.UTC()
	}

	var transitioned []*NodeInfo
	err := c.mutateState(ctx, func(st *ClusterState) (bool, error) {
		transitioned = nil
		changed := false
		ids := make([]string, 0, len(st.Nodes))
		for id := range st.Nodes {
			ids = append(ids, id)
		}
		sort.Strings(ids)

		for _, id := range ids {
			node := st.Nodes[id]
			if node == nil || node.LastHeartbeat.IsZero() {
				continue
			}
			elapsed := now.Sub(node.LastHeartbeat)
			nextHealth := node.Health
			switch {
			case elapsed >= c.deadTimeout:
				nextHealth = NodeDead
			case elapsed >= c.suspectTimeout && node.Health == NodeHealthy:
				nextHealth = NodeSuspect
			}
			if nextHealth != node.Health {
				node.Health = nextHealth
				changed = true
				transitioned = append(transitioned, node.Clone())
			}
		}
		return changed, nil
	})
	if err != nil {
		return nil, err
	}
	return transitioned, nil
}

// CreatePartition places a new partition using the constraint-first Planner and
// atomically commits it via CAS.
func (c *Controller) CreatePartition(ctx context.Context, partID string, tier Tier) (*PartitionDescriptor, error) {
	partID = strings.TrimSpace(partID)
	if err := validateSafeID("partition_id", partID); err != nil {
		return nil, err
	}
	if !tier.Valid() {
		return nil, fmt.Errorf("%w: invalid tier %q", ErrInvalidArgument, tier)
	}

	var created *PartitionDescriptor
	err := c.mutateState(ctx, func(st *ClusterState) (bool, error) {
		if _, exists := st.Partitions[partID]; exists {
			return false, fmt.Errorf("%w: partition %q", ErrAlreadyExists, partID)
		}
		desc, err := c.planner.PlaceNewPartition(st, partID, tier)
		if err != nil {
			return false, err
		}
		now := c.now()
		desc.Epoch = 1
		desc.State = PartitionActive
		desc.Version = 1
		desc.LastMovedAt = now
		desc.LastWriteAt = now
		st.Partitions[partID] = desc
		recomputeActivePartitions(st)
		created = desc.Clone()
		return true, nil
	})
	if err != nil {
		return nil, err
	}
	return created, nil
}

// GetPartition returns a copy of the PartitionDescriptor for partID.
func (c *Controller) GetPartition(ctx context.Context, partID string) (*PartitionDescriptor, error) {
	partID = strings.TrimSpace(partID)
	if err := validateSafeID("partition_id", partID); err != nil {
		return nil, err
	}
	st, _, err := c.store.Load(ctx)
	if err != nil {
		return nil, err
	}
	part, ok := st.Partitions[partID]
	if !ok || part == nil {
		return nil, fmt.Errorf("%w: partition %q", ErrNotFound, partID)
	}
	return part.Clone(), nil
}

// ListPartitions returns all partitions sorted deterministically by PartitionID.
func (c *Controller) ListPartitions(ctx context.Context) ([]*PartitionDescriptor, error) {
	st, _, err := c.store.Load(ctx)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil, nil
		}
		return nil, err
	}
	out := make([]*PartitionDescriptor, 0, len(st.Partitions))
	for _, p := range st.Partitions {
		if p != nil {
			out = append(out, p.Clone())
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].PartitionID < out[j].PartitionID })
	return out, nil
}

// RoutePartition resolves the current Primary, Replica, and Safekeeper
// endpoints for partID.
func (c *Controller) RoutePartition(ctx context.Context, partID string) (*PartitionRoute, error) {
	partID = strings.TrimSpace(partID)
	if err := validateSafeID("partition_id", partID); err != nil {
		return nil, err
	}
	st, _, err := c.store.Load(ctx)
	if err != nil {
		return nil, err
	}
	part, ok := st.Partitions[partID]
	if !ok || part == nil {
		return nil, fmt.Errorf("%w: partition %q", ErrNotFound, partID)
	}

	route := &PartitionRoute{
		PartitionID: part.PartitionID,
		Tier:        part.Tier,
		Epoch:       part.Epoch,
		State:       part.State,
		Version:     part.Version,
	}
	if part.PrimaryNodeID != "" {
		ep := endpointForNode(st, part.PrimaryNodeID)
		route.Primary = &ep
	}
	for _, repID := range part.ReplicaNodeIDs {
		route.Replicas = append(route.Replicas, endpointForNode(st, repID))
	}
	for _, skID := range part.SafekeeperNodeIDs {
		route.Safekeepers = append(route.Safekeepers, endpointForNode(st, skID))
	}
	return route, nil
}

// UpdatePartitionMetrics updates a partition's LastWriteAt and WriteOpsPerSec
// via CAS.
func (c *Controller) UpdatePartitionMetrics(ctx context.Context, partID string, lastWriteAt time.Time, writeOpsPerSec float64) (*PartitionDescriptor, error) {
	partID = strings.TrimSpace(partID)
	if err := validateSafeID("partition_id", partID); err != nil {
		return nil, err
	}
	if writeOpsPerSec < 0 {
		return nil, fmt.Errorf("%w: write_ops_per_sec must be >= 0", ErrInvalidArgument)
	}

	var updated *PartitionDescriptor
	err := c.mutateState(ctx, func(st *ClusterState) (bool, error) {
		part, ok := st.Partitions[partID]
		if !ok || part == nil {
			return false, fmt.Errorf("%w: partition %q", ErrNotFound, partID)
		}
		if !lastWriteAt.IsZero() {
			part.LastWriteAt = lastWriteAt.UTC()
		}
		part.WriteOpsPerSec = writeOpsPerSec
		part.Version++
		updated = part.Clone()
		return true, nil
	})
	if err != nil {
		return nil, err
	}
	return updated, nil
}

// MigrateTier executes a crash-idempotent live Hot<->Cold tier transition for
// partID:
//  1. Atomically CAS-marks the partition PartitionMigrating with nextEpoch,
//     MigrationID, and a fenced execution ownership claim in MetadataStore.
//  2. Invokes ClusterExecutor (DemoteToCold or PromoteToHot + replica updates)
//     strictly outside store locks.
//  3. Atomically CAS-commits the completed PartitionActive descriptor (or
//     cleanly rolls back on pre-fence failure, while keeping PartitionMigrating
//     with a released claim on irreversible post-seal failure).
func (c *Controller) MigrateTier(ctx context.Context, partID string, targetTier Tier) (*PartitionDescriptor, error) {
	return c.migrateTier(ctx, partID, targetTier, nil)
}

func (c *Controller) migrateTier(ctx context.Context, partID string, targetTier Tier, expected *PlanAction) (*PartitionDescriptor, error) {
	partID = strings.TrimSpace(partID)
	if err := validateSafeID("partition_id", partID); err != nil {
		return nil, err
	}
	if targetTier != TierHot && targetTier != TierCold {
		return nil, fmt.Errorf("%w: target_tier must be %q or %q, got %q", ErrInvalidArgument, TierHot, TierCold, targetTier)
	}

	var (
		prepared    *PartitionDescriptor
		alreadyDone *PartitionDescriptor
	)

	// Step 1: CAS-prepare PartitionMigrating with an exclusive execution claim.
	err := c.mutateState(ctx, func(st *ClusterState) (bool, error) {
		prepared = nil
		alreadyDone = nil
		part, ok := st.Partitions[partID]
		if !ok || part == nil {
			if expected != nil {
				return false, errStaleAction
			}
			return false, fmt.Errorf("%w: partition %q", ErrNotFound, partID)
		}
		now := c.now()
		if expected != nil {
			if err := c.validatePlannedActionLocked(st, part, *expected, nil); err != nil {
				return false, err
			}
		}
		if part.State == PartitionMigrating {
			// Never allow overlapping execution while an active claim lease is held.
			if c.hasActiveMigrationClaim(part, now) {
				return false, fmt.Errorf("%w: partition %q already migrating (migration_id=%q owner=%q attempt=%d)", ErrMigrationInProgress, partID, part.MigrationID, part.MigrationOwner, part.MigrationAttempt)
			}
			if (part.PendingAction == ActionMigrateTier || part.PendingAction == "") && part.TargetTier == targetTier {
				if part.PendingAction == "" {
					part.PendingAction = ActionMigrateTier
				}
				if part.PendingEpoch <= part.Epoch {
					part.PendingEpoch = part.Epoch + 1
				}
				if part.MigrationID == "" {
					part.MigrationID = c.nextMigrationID(part.PartitionID, part.PendingEpoch)
				}
				if targetTier == TierHot && len(part.TargetSafekeeperIDs) == 0 {
					sks, reps, perr := c.planner.SelectPromotionPlacement(st, part)
					if perr != nil {
						return false, perr
					}
					part.TargetSafekeeperIDs = sks
					part.TargetReplicaIDs = reps
				}
				part.MigrationAttempt++
				part.MigrationOwner = c.controllerID
				part.MigrationLeaseUntil = now.Add(c.migrationLeaseTTL)
				part.Version++
				prepared = part.Clone()
				return true, nil
			}
			return false, fmt.Errorf("%w: partition %q already migrating (migration_id=%q)", ErrMigrationInProgress, partID, part.MigrationID)
		}
		if part.Tier != TierHot && part.Tier != TierCold {
			return false, fmt.Errorf("%w: tier migration only supports %q <-> %q, got %q -> %q", ErrInvalidArgument, TierHot, TierCold, part.Tier, targetTier)
		}
		if part.Tier == targetTier {
			if expected != nil {
				return false, errStaleAction
			}
			alreadyDone = part.Clone()
			return false, nil
		}

		nextEpoch := part.Epoch + 1
		migID := c.nextMigrationID(part.PartitionID, nextEpoch)

		var targetSKs, targetReps []string
		if targetTier == TierHot {
			var perr error
			targetSKs, targetReps, perr = c.planner.SelectPromotionPlacement(st, part)
			if perr != nil {
				return false, perr
			}
		}

		part.State = PartitionMigrating
		part.TargetTier = targetTier
		part.PendingAction = ActionMigrateTier
		part.PendingEpoch = nextEpoch
		part.MigrationID = migID
		part.MigrationOwner = c.controllerID
		part.MigrationAttempt = 1
		part.MigrationLeaseUntil = now.Add(c.migrationLeaseTTL)
		part.TargetSafekeeperIDs = targetSKs
		part.TargetReplicaIDs = targetReps
		part.Version++
		prepared = part.Clone()
		return true, nil
	})
	if err != nil {
		return nil, err
	}
	if alreadyDone != nil {
		return alreadyDone, nil
	}

	// Step 2 & 3: Execute outside store locks and CAS-commit (or rollback/release).
	return c.completePreparedMigration(ctx, prepared)
}

// ReconcileOnce runs a complete control-plane reconciliation cycle:
//  1. Claims and resumes any unowned or lease-expired PartitionMigrating
//     transitions persisted before a controller crash or irreversible failure.
//  2. Evaluates node health transitions (Healthy -> Suspect -> Dead).
//  3. Runs Planner.PlanReconcile(state, now) prioritizing Safety -> Tiering ->
//     Inertia-gated Efficiency.
//  4. Revalidates and executes each planned action using crash-idempotent CAS
//     Prepare -> Execute (outside locks) -> CAS Commit / Rollback.
func (c *Controller) ReconcileOnce(ctx context.Context) ([]PlanAction, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	leaderTerm, err := c.checkLeaderFence(ctx, 0)
	if err != nil {
		return nil, err
	}

	var (
		executed []PlanAction
		errs     []error
	)

	// Step 1: Claim and resume any unowned or lease-expired PartitionMigrating
	// transitions left behind by a prior crashed controller.
	st, _, err := c.store.Load(ctx)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil, nil
		}
		return nil, err
	}

	for _, partID := range sortedPartitionIDs(st) {
		if _, ferr := c.checkLeaderFence(ctx, leaderTerm); ferr != nil {
			errs = append(errs, ferr)
			return executed, errors.Join(errs...)
		}
		part := st.Partitions[partID]
		if part == nil || part.State != PartitionMigrating {
			continue
		}
		resumedAction, claimed, rerr := c.resumeInterruptedMigration(ctx, partID)
		if rerr != nil {
			errs = append(errs, rerr)
			if errors.Is(rerr, ErrNotLeader) {
				return executed, errors.Join(errs...)
			}
			continue
		}
		if claimed && resumedAction.Type != "" {
			executed = append(executed, resumedAction)
		}
	}

	if _, ferr := c.checkLeaderFence(ctx, leaderTerm); ferr != nil {
		errs = append(errs, ferr)
		return executed, errors.Join(errs...)
	}

	// Step 2: Evaluate liveness transitions at current clock.
	now := c.now()
	if _, herr := c.EvaluateHealth(ctx, now); herr != nil {
		return executed, herr
	}

	// Step 3: Load latest state, collect any unpromoted learner telemetry
	// strictly outside MetadataStore locks, and compute deterministic PlanReconcile.
	st, _, err = c.store.Load(ctx)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return executed, errors.Join(errs...)
		}
		return executed, err
	}

	var learnersByPartition map[string][]string
	if reporter, ok := c.executor.(SafekeeperLearnerReporter); ok {
		if reported, rerr := reporter.UnpromotedSafekeeperLearners(ctx, st.Clone()); rerr == nil {
			learnersByPartition = reported
		}
	}

	actions := c.planner.PlanReconcileWithLearners(st, now, learnersByPartition)

	// Step 4: Revalidate and execute each planned action with crash-idempotent CAS.
	for _, act := range actions {
		if err := ctx.Err(); err != nil {
			errs = append(errs, err)
			break
		}
		if _, ferr := c.checkLeaderFence(ctx, leaderTerm); ferr != nil {
			errs = append(errs, ferr)
			break
		}
		if aerr := c.executePlannedAction(ctx, act, learnersByPartition[act.PartitionID]); aerr != nil {
			if errors.Is(aerr, errStaleAction) || errors.Is(aerr, errHydrationBusy) {
				// Partition/target changed since planning or hydration slots saturated; skip cleanly.
				continue
			}
			errs = append(errs, aerr)
			if errors.Is(aerr, ErrNotLeader) {
				break
			}
			continue
		}
		executed = append(executed, act)
	}

	return executed, errors.Join(errs...)
}

func (c *Controller) validatePlannedActionLocked(st *ClusterState, part *PartitionDescriptor, act PlanAction, learnerIDs []string) error {
	if part == nil {
		return errStaleAction
	}
	if part.State != PartitionActive {
		return errStaleAction
	}
	if act.PartitionVersion != 0 && part.Version != act.PartitionVersion {
		return errStaleAction
	}
	if act.Epoch != 0 && part.Epoch != act.Epoch {
		return errStaleAction
	}
	if act.SourceTier != "" && part.Tier != act.SourceTier {
		return errStaleAction
	}
	if act.SourcePrimary != "" && part.PrimaryNodeID != act.SourcePrimary {
		return errStaleAction
	}

	cfg := c.planner.Config()
	computeLoad, _ := computeEffectiveLoads(st)
	isHealthyCompute := func(nodeID string) bool {
		n := st.Nodes[nodeID]
		return n != nil && n.Health == NodeHealthy && n.Role.SupportsCompute() && n.DiskUtilization() < cfg.MaxDiskUtilization
	}
	hasComputeCapacity := func(nodeID string) bool {
		n := st.Nodes[nodeID]
		if n == nil {
			return false
		}
		if n.CapacityPartitions <= 0 {
			return true
		}
		return computeLoad[nodeID] < n.CapacityPartitions
	}
	isHealthySafekeeper := func(nodeID string) bool {
		n := st.Nodes[nodeID]
		return n != nil && n.Health == NodeHealthy && n.Role.SupportsSafekeeper() && n.DiskUtilization() < cfg.MaxDiskUtilization
	}

	switch act.Type {
	case ActionFailoverPrimary:
		if act.OldNodeID != "" && part.PrimaryNodeID != act.OldNodeID {
			return errStaleAction
		}
		if act.OldNodeID != "" {
			if oldNode := st.Nodes[act.OldNodeID]; oldNode != nil && oldNode.Health != NodeDead {
				return errStaleAction
			}
		}
		if act.NewNodeID == "" || !isHealthyCompute(act.NewNodeID) {
			return errStaleAction
		}
		// Standby promotion onto an existing replica already hosting this partition
		// does not consume an additional capacity slot; cold-mount failover onto a
		// non-replica node must fit within CapacityPartitions.
		if !containsString(part.ReplicaNodeIDs, act.NewNodeID) && !hasComputeCapacity(act.NewNodeID) {
			return errStaleAction
		}

	case ActionRebalancePrimary:
		if act.OldNodeID != "" && part.PrimaryNodeID != act.OldNodeID {
			return errStaleAction
		}
		if act.NewNodeID == "" || act.NewNodeID == part.PrimaryNodeID || !isHealthyCompute(act.NewNodeID) {
			return errStaleAction
		}
		// Standby-swap onto an existing replica already hosting this partition is
		// allowed even at capacity; moving an unhosted partition requires free capacity.
		if !containsString(part.ReplicaNodeIDs, act.NewNodeID) && !hasComputeCapacity(act.NewNodeID) {
			return errStaleAction
		}
		if act.Priority == 1 {
			// Priority 1 disk-pressure eviction: verify source primary still exceeds disk ceiling.
			if oldNode := st.Nodes[part.PrimaryNodeID]; oldNode == nil || oldNode.DiskUtilization() < cfg.MaxDiskUtilization {
				return errStaleAction
			}
		} else {
			// Priority 3 efficiency rebalance: revalidate cooldown, MinImbalanceDelta
			// on current primary loads, and AZ safety.
			if !c.planner.cooldownElapsed(part, c.now()) {
				return errStaleAction
			}
			primaryLoad := computePrimaryLoads(st)
			if primaryLoad[part.PrimaryNodeID]-primaryLoad[act.NewNodeID] < cfg.MinImbalanceDelta {
				return errStaleAction
			}
			healthyComputeAZs := distinctHealthyAZs(st, true, cfg.MaxDiskUtilization)
			if !c.planner.preservesAZSafetyOnMove(st, part, act.NewNodeID, healthyComputeAZs) {
				return errStaleAction
			}
		}

	case ActionReplaceReplica:
		if act.OldNodeID != "" && !containsString(part.ReplicaNodeIDs, act.OldNodeID) {
			return errStaleAction
		}
		if act.NewNodeID != "" {
			if !isHealthyCompute(act.NewNodeID) || !hasComputeCapacity(act.NewNodeID) || act.NewNodeID == part.PrimaryNodeID || containsString(part.ReplicaNodeIDs, act.NewNodeID) {
				return errStaleAction
			}
		}
		computeMembers := make([]string, 0, 1+len(part.ReplicaNodeIDs))
		if part.PrimaryNodeID != "" {
			computeMembers = append(computeMembers, part.PrimaryNodeID)
		}
		computeMembers = append(computeMembers, part.ReplicaNodeIDs...)
		currentAZCounts := make(map[string]int, len(computeMembers))
		currentHealthyAZs := make(map[string]bool, len(computeMembers))
		remainingHealthyAZs := make(map[string]bool, len(computeMembers))
		for _, id := range computeMembers {
			n := st.Nodes[id]
			if n == nil || n.AZ == "" {
				continue
			}
			currentAZCounts[n.AZ]++
			if isHealthyCompute(id) {
				currentHealthyAZs[n.AZ] = true
				if id != act.OldNodeID {
					remainingHealthyAZs[n.AZ] = true
				}
			}
		}
		hasEligibleUncoveredComputeAZ := func() bool {
			for id, n := range st.Nodes {
				if n == nil || n.AZ == "" || remainingHealthyAZs[n.AZ] {
					continue
				}
				if id == part.PrimaryNodeID || containsString(part.ReplicaNodeIDs, id) {
					continue
				}
				if isHealthyCompute(id) && hasComputeCapacity(id) {
					return true
				}
			}
			return false
		}
		resultingHealthyAZs := make(map[string]bool, len(remainingHealthyAZs)+1)
		for az := range remainingHealthyAZs {
			resultingHealthyAZs[az] = true
		}
		if act.NewNodeID != "" {
			if newNode := st.Nodes[act.NewNodeID]; newNode != nil && newNode.AZ != "" {
				resultingHealthyAZs[newNode.AZ] = true
			}
		}

		if act.OldNodeID == "" {
			// Add-only under-replicated warm standby action.
			if act.NewNodeID == "" {
				return errStaleAction
			}
			if (part.Tier != TierHot && part.Tier != TierSelfHosted) || len(part.ReplicaNodeIDs) >= cfg.warmStandbysForTier(part.Tier) {
				return errStaleAction
			}
			maxStepAZs := len(remainingHealthyAZs)
			if hasEligibleUncoveredComputeAZ() {
				maxStepAZs++
			}
			if len(resultingHealthyAZs) < maxStepAZs {
				return errStaleAction
			}
		} else {
			oldUnhealthy := !isHealthyCompute(act.OldNodeID)
			oldNode := st.Nodes[act.OldNodeID]
			oldDuplicatesAZ := oldNode != nil && oldNode.AZ != "" && currentAZCounts[oldNode.AZ] > 1
			if !oldUnhealthy && !oldDuplicatesAZ {
				return errStaleAction
			}
			if act.NewNodeID != "" {
				if !oldUnhealthy {
					// Healthy replica replacement is only valid when repairing a compute
					// AZ anti-affinity violation by strictly improving healthy AZ spread.
					if len(resultingHealthyAZs) <= len(currentHealthyAZs) {
						return errStaleAction
					}
				} else {
					// Unhealthy/missing/overloaded replica replacement must preserve or
					// achieve the best attainable AZ spread in this step.
					maxStepAZs := len(remainingHealthyAZs)
					if hasEligibleUncoveredComputeAZ() {
						maxStepAZs++
					}
					if len(resultingHealthyAZs) < maxStepAZs {
						return errStaleAction
					}
				}
			}
		}

	case ActionReplaceSafekeeper:
		if act.NewNodeID == "" || !isHealthySafekeeper(act.NewNodeID) || containsString(part.SafekeeperNodeIDs, act.NewNodeID) {
			return errStaleAction
		}
		votingSKs := VotingSafekeeperIDs(part, learnerIDs)
		currentAZCounts := make(map[string]int, len(votingSKs))
		currentHealthyAZs := make(map[string]bool, len(votingSKs))
		remainingHealthyAZs := make(map[string]bool, len(votingSKs))
		for _, id := range votingSKs {
			n := st.Nodes[id]
			if n == nil || n.AZ == "" {
				continue
			}
			currentAZCounts[n.AZ]++
			if isHealthySafekeeper(id) {
				currentHealthyAZs[n.AZ] = true
				if id != act.OldNodeID {
					remainingHealthyAZs[n.AZ] = true
				}
			}
		}
		resultingHealthyAZs := make(map[string]bool, len(remainingHealthyAZs)+1)
		for az := range remainingHealthyAZs {
			resultingHealthyAZs[az] = true
		}
		if newNode := st.Nodes[act.NewNodeID]; newNode != nil && newNode.AZ != "" {
			resultingHealthyAZs[newNode.AZ] = true
		}

		hasEligibleUncoveredSKAZ := func() bool {
			for id, n := range st.Nodes {
				if n == nil || n.AZ == "" || remainingHealthyAZs[n.AZ] {
					continue
				}
				if containsString(part.SafekeeperNodeIDs, id) {
					continue
				}
				if isHealthySafekeeper(id) {
					return true
				}
			}
			return false
		}

		maxStepAZs := len(remainingHealthyAZs)
		if hasEligibleUncoveredSKAZ() {
			maxStepAZs++
		}

		if act.OldNodeID == "" {
			// Add-only under-replicated safekeeper voting quorum repair.
			if (part.Tier != TierHot && part.Tier != TierSelfHosted) || len(votingSKs) >= cfg.ReplicationFactor {
				return errStaleAction
			}
			if len(resultingHealthyAZs) < maxStepAZs {
				return errStaleAction
			}
			break
		}
		if !containsString(part.SafekeeperNodeIDs, act.OldNodeID) {
			return errStaleAction
		}
		oldIsUnpromotedLearner := containsString(learnerIDs, act.OldNodeID)
		if oldIsUnpromotedLearner {
			// Replacing an unpromoted learner occupying a Safekeeper slot when
			// voting quorum is below ReplicationFactor.
			if (part.Tier != TierHot && part.Tier != TierSelfHosted) || len(votingSKs) >= cfg.ReplicationFactor {
				return errStaleAction
			}
			if len(resultingHealthyAZs) < maxStepAZs {
				return errStaleAction
			}
			break
		}

		oldUnhealthy := !isHealthySafekeeper(act.OldNodeID)
		oldNode := st.Nodes[act.OldNodeID]
		oldDuplicatesAZ := oldNode != nil && oldNode.AZ != "" && currentAZCounts[oldNode.AZ] > 1
		if !oldUnhealthy && !oldDuplicatesAZ {
			return errStaleAction
		}
		if !oldUnhealthy {
			// Healthy safekeeper replacement is only valid when repairing an AZ
			// anti-affinity violation by strictly improving healthy AZ spread.
			if len(resultingHealthyAZs) <= len(currentHealthyAZs) {
				return errStaleAction
			}
		} else {
			// Unhealthy safekeeper replacement must preserve/achieve the best
			// attainable AZ spread in this step (covering an uncovered healthy AZ
			// whenever one is available).
			if len(resultingHealthyAZs) < maxStepAZs {
				return errStaleAction
			}
		}

	case ActionTransferLease:
		if act.OldNodeID != "" && part.PrimaryNodeID != act.OldNodeID {
			return errStaleAction
		}
		if act.NewNodeID == "" || act.NewNodeID == part.PrimaryNodeID || !containsString(part.ReplicaNodeIDs, act.NewNodeID) {
			return errStaleAction
		}
		if len(learnerIDs) > 0 && containsString(learnerIDs, act.NewNodeID) {
			return errStaleAction
		}
		if len(part.SafekeeperNodeIDs) > 0 && containsString(part.SafekeeperNodeIDs, part.PrimaryNodeID) && !containsString(part.SafekeeperNodeIDs, act.NewNodeID) {
			return errStaleAction
		}
		abCfg := cfg.autoBalancerConfig()
		if !isHealthyCompute(act.NewNodeID) || effectiveNodeDiskUtil(st, act.NewNodeID) >= abCfg.MaxDiskUtilization {
			return errStaleAction
		}
		if act.Priority == 1 {
			oldNode := st.Nodes[part.PrimaryNodeID]
			if oldNode == nil || (oldNode.Health != NodeDraining && effectiveNodeDiskUtil(st, part.PrimaryNodeID) < abCfg.MaxDiskUtilization) {
				return errStaleAction
			}
		} else {
			if !abCooldownElapsed(part.LastMovedAt, c.now(), abCfg.MoveCooldown) {
				return errStaleAction
			}
		}

	case ActionMoveReplica:
		if act.OldNodeID == "" || (part.PrimaryNodeID != act.OldNodeID && !containsString(part.ReplicaNodeIDs, act.OldNodeID)) {
			return errStaleAction
		}
		if act.NewNodeID == "" || act.NewNodeID == part.PrimaryNodeID || containsString(part.ReplicaNodeIDs, act.NewNodeID) {
			return errStaleAction
		}
		abCfg := cfg.autoBalancerConfig()
		if !isHealthyCompute(act.NewNodeID) || !hasComputeCapacity(act.NewNodeID) {
			return errStaleAction
		}
		estBytes := act.EstimatedBytes
		if estBytes == 0 && part.RangeLoad != nil {
			estBytes = part.RangeLoad.ApproxSizeBytes
		}
		if dstUsed, dstCap := effectiveNodeDiskStats(st, act.NewNodeID); dstCap > 0 {
			if float64(dstUsed+estBytes)/float64(dstCap) >= abCfg.MaxDiskUtilization {
				return errStaleAction
			}
		}
		// Enforce AZ anti-affinity strictly against healthy non-draining
		// non-overloaded compute AZs (dead/draining/overloaded members do not
		// count as covering an AZ).
		healthyAZs := make(map[string]bool)
		for id, n := range st.Nodes {
			if n != nil && n.Health == NodeHealthy && n.Role.SupportsCompute() && n.AZ != "" && effectiveNodeDiskUtil(st, id) < abCfg.MaxDiskUtilization {
				healthyAZs[n.AZ] = true
			}
		}
		if len(healthyAZs) >= 2 {
			remHealthyAZs := make(map[string]bool, 1+len(part.ReplicaNodeIDs))
			addHealthyMemberAZ := func(id string) {
				if id == "" || id == act.OldNodeID {
					return
				}
				n := st.Nodes[id]
				if n == nil || n.AZ == "" || !healthyAZs[n.AZ] {
					return
				}
				if n.Health == NodeHealthy && n.Role.SupportsCompute() && effectiveNodeDiskUtil(st, id) < abCfg.MaxDiskUtilization {
					remHealthyAZs[n.AZ] = true
				}
			}
			addHealthyMemberAZ(part.PrimaryNodeID)
			for _, repID := range part.ReplicaNodeIDs {
				addHealthyMemberAZ(repID)
			}
			newNode := st.Nodes[act.NewNodeID]
			if newNode == nil || newNode.AZ == "" {
				return errStaleAction
			}
			if remHealthyAZs[newNode.AZ] && len(healthyAZs) > len(remHealthyAZs) {
				return errStaleAction
			}
		}
		if act.Priority == 1 {
			oldNode := st.Nodes[act.OldNodeID]
			if oldNode == nil || (oldNode.Health != NodeDraining && oldNode.Health != NodeDead && effectiveNodeDiskUtil(st, act.OldNodeID) < abCfg.MaxDiskUtilization) {
				return errStaleAction
			}
		} else {
			if !abCooldownElapsed(part.LastMovedAt, c.now(), abCfg.MoveCooldown) {
				return errStaleAction
			}
		}

	case ActionMigrateTier:
		if part.Tier == act.TargetTier {
			return errStaleAction
		}
		now := c.now()
		if !c.planner.cooldownElapsed(part, now) {
			return errStaleAction
		}
		switch act.TargetTier {
		case TierCold:
			if part.Tier != TierHot || part.LastWriteAt.IsZero() ||
				now.Sub(part.LastWriteAt) < cfg.ColdIdleThreshold ||
				part.WriteOpsPerSec >= cfg.HotPromoteQPS {
				return errStaleAction
			}
		case TierHot:
			if part.Tier != TierCold || part.WriteOpsPerSec < cfg.HotPromoteQPS {
				return errStaleAction
			}
		}
	}
	return nil
}

func (c *Controller) executePlannedAction(ctx context.Context, act PlanAction, learnerIDs []string) error {
	if act.Type == ActionMigrateTier {
		_, err := c.migrateTier(ctx, act.PartitionID, act.TargetTier, &act)
		return err
	}

	var slot *HydrationSlot
	if act.Type == ActionMoveReplica {
		var ok bool
		slot, ok = c.hydration.tryAcquire(act.OldNodeID, act.NewNodeID, act.EstimatedBytes)
		if !ok {
			return errHydrationBusy
		}
		defer slot.Release()
	}

	var prepared *PartitionDescriptor
	err := c.mutateState(ctx, func(st *ClusterState) (bool, error) {
		prepared = nil
		part, ok := st.Partitions[act.PartitionID]
		if !ok || part == nil {
			return false, errStaleAction
		}
		if verr := c.validatePlannedActionLocked(st, part, act, learnerIDs); verr != nil {
			return false, verr
		}

		nextEpoch := part.Epoch
		if act.Type == ActionFailoverPrimary || act.Type == ActionRebalancePrimary || act.Type == ActionTransferLease ||
			(act.Type == ActionMoveReplica && part.PrimaryNodeID == act.OldNodeID) {
			nextEpoch = part.Epoch + 1
		}
		now := c.now()
		migID := c.nextMigrationID(part.PartitionID, nextEpoch)

		part.State = PartitionMigrating
		part.PendingAction = act.Type
		part.PendingEpoch = nextEpoch
		part.PendingOldNodeID = act.OldNodeID
		part.PendingNewNodeID = act.NewNodeID
		part.MigrationID = migID
		part.MigrationOwner = c.controllerID
		part.MigrationAttempt = 1
		part.MigrationLeaseUntil = now.Add(c.migrationLeaseTTL)
		part.Version++
		prepared = part.Clone()
		return true, nil
	})
	if err != nil {
		return err
	}

	_, err = c.completePreparedMigration(ctx, prepared)
	return err
}

func (c *Controller) resumeInterruptedMigration(ctx context.Context, partID string) (PlanAction, bool, error) {
	var (
		claimed       *PartitionDescriptor
		abortedTarget *PartitionDescriptor
	)

	err := c.mutateState(ctx, func(st *ClusterState) (bool, error) {
		claimed = nil
		abortedTarget = nil
		part, ok := st.Partitions[partID]
		if !ok || part == nil || part.State != PartitionMigrating {
			return false, nil
		}
		now := c.now()
		// Never overlap with another worker holding a live lease on this migration.
		if c.hasActiveMigrationClaim(part, now) {
			return false, nil
		}

		actType := part.PendingAction
		if actType == "" {
			switch {
			case part.TargetTier != "":
				actType = ActionMigrateTier
			case part.PendingNewNodeID != "":
				actType = ActionFailoverPrimary
			default:
				if part.MigrationIrreversible {
					return false, nil
				}
				// Incomplete/unknown migrating marker: roll back cleanly so partition is not wedged.
				part.State = PartitionActive
				part.clearPending()
				part.Version++
				return true, nil
			}
		}

		// If a learner-staged ActionMoveReplica has not yet crossed promotion
		// and its target node died or is draining, abort the learner cleanly so
		// the partition is never wedged waiting on a dead target.
		if actType == ActionMoveReplica && !part.MigrationIrreversible && part.PendingNewNodeID != "" {
			target := st.Nodes[part.PendingNewNodeID]
			if target == nil || target.Health == NodeDead || target.Health == NodeDraining {
				abortedTarget = part.Clone()
				part.State = PartitionActive
				part.clearPending()
				part.Version++
				return true, nil
			}
		}

		if (actType == ActionMigrateTier || actType == ActionFailoverPrimary || actType == ActionRebalancePrimary ||
			actType == ActionTransferLease || (actType == ActionMoveReplica && part.PrimaryNodeID == part.PendingOldNodeID)) &&
			part.PendingEpoch <= part.Epoch {
			part.PendingEpoch = part.Epoch + 1
		}
		part.PendingAction = actType
		if part.MigrationID == "" {
			part.MigrationID = c.nextMigrationID(part.PartitionID, part.PendingEpoch)
		}
		if actType == ActionMigrateTier && part.TargetTier == TierHot && len(part.TargetSafekeeperIDs) == 0 {
			sks, reps, perr := c.planner.SelectPromotionPlacement(st, part)
			if perr != nil {
				if part.MigrationIrreversible {
					return false, perr
				}
				part.State = PartitionActive
				part.clearPending()
				part.Version++
				return true, nil
			}
			part.TargetSafekeeperIDs = sks
			part.TargetReplicaIDs = reps
		}

		// CAS-bump execution claim ownership + attempt before running ClusterExecutor.
		part.MigrationAttempt++
		part.MigrationOwner = c.controllerID
		part.MigrationLeaseUntil = now.Add(c.migrationLeaseTTL)
		part.Version++
		claimed = part.Clone()
		return true, nil
	})
	if err != nil {
		return PlanAction{}, false, err
	}
	if abortedTarget != nil {
		if aborter, ok := c.executor.(ReplicaLearnerAborter); ok {
			_ = aborter.AbortReplicaLearner(ctx, abortedTarget, abortedTarget.PendingNewNodeID)
		}
		return PlanAction{}, false, nil
	}
	if claimed == nil {
		return PlanAction{}, false, nil
	}
	if claimed.PendingAction == ActionMoveReplica {
		var estBytes uint64
		if claimed.RangeLoad != nil {
			estBytes = claimed.RangeLoad.ApproxSizeBytes
		}
		slot, ok := c.hydration.tryAcquire(claimed.PendingOldNodeID, claimed.PendingNewNodeID, estBytes)
		if !ok {
			_ = c.releaseMigrationClaim(ctx, claimed, claimed.MigrationIrreversible)
			return PlanAction{}, false, nil
		}
		defer slot.Release()
	}

	act := PlanAction{
		Type:             claimed.PendingAction,
		Priority:         1,
		PartitionID:      claimed.PartitionID,
		PartitionVersion: claimed.Version,
		Epoch:            claimed.Epoch,
		SourcePrimary:    claimed.PrimaryNodeID,
		SourceNodeID:     claimed.PendingOldNodeID,
		SourceTier:       claimed.Tier,
		OldNodeID:        claimed.PendingOldNodeID,
		NewNodeID:        claimed.PendingNewNodeID,
		TargetTier:       claimed.TargetTier,
		SafekeeperIDs:    append([]string(nil), claimed.TargetSafekeeperIDs...),
		ReplicaIDs:       append([]string(nil), claimed.TargetReplicaIDs...),
		Reason:           "resume interrupted migration",
	}
	_, execErr := c.completePreparedMigration(ctx, claimed)
	return act, true, execErr
}

func (c *Controller) completePreparedMigration(ctx context.Context, prepared *PartitionDescriptor) (*PartitionDescriptor, error) {
	// Verify quorum leadership BEFORE starting the lease renewer or issuing any
	// ClusterExecutor RPC so a deposed Meta-Raft leader aborts stale claims.
	leaderTerm, fenceErr := c.checkLeaderFence(ctx, 0)
	if fenceErr != nil {
		return nil, fenceErr
	}

	// Keep the migration execution lease alive while ClusterExecutor runs outside
	// store locks; stop and join the renewer cleanly before Step 3 CAS commit/rollback.
	execCtx, cancelExec := dst.WithCancel(c.world, ctx)
	renewCtx, stopRenew := dst.WithCancel(c.world, ctx)
	var (
		renewWG             dst.WaitGroup
		leaseMu             dst.Mutex
		leaseStopped        bool
		confirmedLeaseUntil = prepared.MigrationLeaseUntil
	)
	renewInterval := c.migrationLeaseTTL / 3
	if renewInterval < minLeaseRenewInterval {
		renewInterval = minLeaseRenewInterval
	}
	if confirmedLeaseUntil.IsZero() {
		confirmedLeaseUntil = c.now().Add(c.migrationLeaseTTL)
	}
	safetyMargin := renewInterval / 2

	// Independent lease-expiry watchdog timer: cancels execCtx and any hung
	// renewal call immediately upon reaching confirmedLeaseUntil, even if
	// MetadataStore.Load/CompareAndSwap blocks indefinitely.
	initialWait := confirmedLeaseUntil.Sub(c.now()) - safetyMargin
	if initialWait < 0 {
		initialWait = 0
	}
	expiryTimer := c.world.AfterFunc(initialWait, func() {
		cancelExec()
		stopRenew()
	})

	renewWG.Add(1)
	c.world.Go(func() {
		defer renewWG.Done()
		ticker := c.world.NewTicker(renewInterval)
		defer ticker.Stop()
		for {
			done := false
			dst.Select2(c.world,
				dst.OnDone(renewCtx, func() {
					done = true
				}),
				dst.OnRecv(ticker.C, func(time.Time, bool) {
					if las, ok := c.store.(LeaderAwareStore); ok && !las.IsLeader() {
						cancelExec()
						done = true
						return
					}
					leaseMu.Lock()
					deadline := confirmedLeaseUntil
					leaseMu.Unlock()

					// Bound each renewal call by the remaining lease duration so a
					// hung store cannot block renewal indefinitely.
					attemptWait := deadline.Sub(c.now())
					if attemptWait <= safetyMargin {
						cancelExec()
						done = true
						return
					}
					attemptCtx, cancelAttempt := dst.WithTimeout(c.world, renewCtx, attemptWait)
					if _, ferr := c.checkLeaderFence(attemptCtx, leaderTerm); ferr != nil {
						cancelAttempt()
						cancelExec()
						done = true
						return
					}
					stillOwned, newLeaseUntil, rerr := c.renewMigrationLease(attemptCtx, prepared)
					cancelAttempt()

					if rerr == nil {
						if !stillOwned {
							cancelExec()
							done = true
							return
						}
						if !newLeaseUntil.IsZero() {
							leaseMu.Lock()
							if !leaseStopped {
								confirmedLeaseUntil = newLeaseUntil
								nextWait := confirmedLeaseUntil.Sub(c.now()) - safetyMargin
								if nextWait < 0 {
									nextWait = 0
								}
								expiryTimer.Reset(nextWait)
							}
							leaseMu.Unlock()
						}
						return
					}
					// If lease renewal fails and our last confirmed lease is expired or
					// within the safety margin of expiring, abort execution immediately.
					leaseMu.Lock()
					curDeadline := confirmedLeaseUntil
					leaseMu.Unlock()
					if !c.now().Add(safetyMargin).Before(curDeadline) {
						cancelExec()
						done = true
					}
				}),
			)
			if done {
				return
			}
		}
	})
	stopLeaseRenewer := func() {
		leaseMu.Lock()
		leaseStopped = true
		expiryTimer.Stop()
		leaseMu.Unlock()
		stopRenew()
		renewWG.Wait()
		cancelExec()
	}

	// Step 2: Execute data-plane mutations STRICTLY outside store locks.
	var (
		execErr                  error
		addedReplicas            []string
		droppedReplicas          []string
		mountedOldPrimaryReplica bool
		usedLeaseTransfer        bool
	)

	switch prepared.PendingAction {
	case ActionMigrateTier:
		switch prepared.TargetTier {
		case TierCold:
			execErr = c.executor.DemoteToCold(execCtx, prepared.Clone(), prepared.PendingEpoch)
			if execErr == nil {
				for _, repID := range prepared.ReplicaNodeIDs {
					if rerr := c.executor.RemoveReplica(execCtx, prepared.Clone(), repID); rerr != nil {
						// DemoteToCold already transitioned the primary to Cold epoch;
						// preserve PartitionMigrating + MigrationIrreversible=true so
						// recovery retries idempotent standby cleanup before committing.
						execErr = WrapIrreversible(fmt.Errorf("controlplane: remove standby replica %q after demote: %w", repID, rerr))
						break
					}
				}
			}
		case TierHot:
			execErr = c.executor.PromoteToHot(execCtx, prepared.Clone(), append([]string(nil), prepared.TargetSafekeeperIDs...), prepared.PendingEpoch)
			if execErr == nil {
				promotedSnap := prepared.Clone()
				promotedSnap.Tier = TierHot
				promotedSnap.Epoch = prepared.PendingEpoch
				promotedSnap.SafekeeperNodeIDs = append([]string(nil), prepared.TargetSafekeeperIDs...)
				for _, repID := range prepared.TargetReplicaIDs {
					if rerr := c.executor.AddReplica(execCtx, promotedSnap, repID); rerr == nil {
						addedReplicas = append(addedReplicas, repID)
					}
				}
			}
		default:
			execErr = fmt.Errorf("%w: unsupported target tier %q", ErrInvalidArgument, prepared.TargetTier)
		}

	case ActionFailoverPrimary, ActionRebalancePrimary:
		if rap, ok := c.executor.(ReplicaAwarePromoter); ok {
			res, perr := rap.PromoteReplicaWithReport(execCtx, prepared.Clone(), prepared.PendingNewNodeID, prepared.PendingEpoch)
			execErr = perr
			droppedReplicas = res.DroppedReplicaIDs
		} else {
			execErr = c.executor.PromoteReplica(execCtx, prepared.Clone(), prepared.PendingNewNodeID, prepared.PendingEpoch)
		}

		// For Hot/SelfHosted primary rebalance, explicitly mount the former
		// primary as a warm standby on nextEpoch BEFORE advertising it in
		// ReplicaNodeIDs. If AddReplica fails or the old primary is no longer
		// eligible, leave the slot vacant for PlanReconcile to repair.
		if execErr == nil && prepared.PendingAction == ActionRebalancePrimary &&
			(prepared.Tier == TierHot || prepared.Tier == TierSelfHosted) &&
			prepared.PrimaryNodeID != "" && prepared.PrimaryNodeID != prepared.PendingNewNodeID {
			if c.shouldMountFormerPrimaryAsReplica(execCtx, prepared, droppedReplicas) {
				rebalancedSnap := prepared.Clone()
				rebalancedSnap.PrimaryNodeID = prepared.PendingNewNodeID
				rebalancedSnap.Epoch = prepared.PendingEpoch
				rebalancedSnap.ReplicaNodeIDs = removeStrings(removeString(rebalancedSnap.ReplicaNodeIDs, prepared.PendingNewNodeID), droppedReplicas)
				if rerr := c.executor.AddReplica(execCtx, rebalancedSnap, prepared.PrimaryNodeID); rerr == nil {
					mountedOldPrimaryReplica = true
				}
			}
		}

	case ActionReplaceReplica:
		addedNew := false
		if prepared.PendingNewNodeID != "" {
			execErr = c.executor.AddReplica(execCtx, prepared.Clone(), prepared.PendingNewNodeID)
			if execErr == nil {
				addedNew = true
			}
		}
		if execErr == nil && prepared.PendingOldNodeID != "" {
			if rerr := c.executor.RemoveReplica(execCtx, prepared.Clone(), prepared.PendingOldNodeID); rerr != nil {
				if addedNew {
					// New replica is already mounted: preserve PartitionMigrating +
					// MigrationIrreversible=true so recovery retries RemoveReplica
					// idempotently instead of rolling back metadata.
					execErr = WrapIrreversible(rerr)
				} else {
					execErr = rerr
				}
			}
		}

	case ActionTransferLease:
		if lte, ok := c.executor.(LeaseTransferExecutor); ok {
			execErr = lte.TransferLease(execCtx, prepared.Clone(), prepared.PendingNewNodeID, prepared.PendingEpoch)
			if execErr == nil {
				usedLeaseTransfer = true
			}
		} else {
			if rap, ok := c.executor.(ReplicaAwarePromoter); ok {
				res, perr := rap.PromoteReplicaWithReport(execCtx, prepared.Clone(), prepared.PendingNewNodeID, prepared.PendingEpoch)
				execErr = perr
				droppedReplicas = res.DroppedReplicaIDs
			} else {
				execErr = c.executor.PromoteReplica(execCtx, prepared.Clone(), prepared.PendingNewNodeID, prepared.PendingEpoch)
			}
			// Fallback PromoteReplica closes & removes the former primary; match
			// ActionRebalancePrimary by explicitly mounting it as a warm standby
			// on nextEpoch before advertising it in ReplicaNodeIDs.
			if execErr == nil &&
				(prepared.Tier == TierHot || prepared.Tier == TierSelfHosted) &&
				prepared.PrimaryNodeID != "" && prepared.PrimaryNodeID != prepared.PendingNewNodeID {
				if c.shouldMountFormerPrimaryAsReplica(execCtx, prepared, droppedReplicas) {
					rebalancedSnap := prepared.Clone()
					rebalancedSnap.PrimaryNodeID = prepared.PendingNewNodeID
					rebalancedSnap.Epoch = prepared.PendingEpoch
					rebalancedSnap.ReplicaNodeIDs = removeStrings(removeString(rebalancedSnap.ReplicaNodeIDs, prepared.PendingNewNodeID), droppedReplicas)
					if rerr := c.executor.AddReplica(execCtx, rebalancedSnap, prepared.PrimaryNodeID); rerr == nil {
						mountedOldPrimaryReplica = true
					}
				}
			}
		}

	case ActionMoveReplica:
		droppedReplicas, execErr = c.executeMoveReplica(execCtx, prepared)

	case ActionReplaceSafekeeper:
		execErr = c.executeReplaceSafekeeper(execCtx, prepared)

	default:
		execErr = fmt.Errorf("%w: unsupported pending action %q", ErrInvalidArgument, prepared.PendingAction)
	}

	stopLeaseRenewer()

	if execErr != nil {
		// Use a fresh bounded non-canceled cleanup context so a canceled or
		// timed-out caller context never prevents persisting MigrationIrreversible
		// or rolling back a safe pre-fence failure.
		baseCleanupCtx := ctx
		if baseCleanupCtx == nil {
			baseCleanupCtx = context.Background()
		}
		cleanupCtx, cancelCleanup := dst.WithTimeout(c.world, context.WithoutCancel(baseCleanupCtx), defaultCleanupTimeout)
		defer cancelCleanup()

		var cleanupErr error
		if errors.Is(execErr, errPrePromoteAbort) && !prepared.MigrationIrreversible && prepared.MigrationAttempt == 1 {
			// Attempt-1 learner hydration aborted prior to promotion (voting
			// quorum untouched): roll back cleanly to PartitionActive so dead
			// targets never wedge the partition.
			cleanupErr = c.rollbackMigration(cleanupCtx, prepared)
		} else if IsIrreversibleTransition(execErr) || prepared.MigrationIrreversible || prepared.MigrationAttempt > 1 {
			// Either this attempt crossed an irreversible fence, the migration was
			// already marked irreversible, or this is a reclaimed attempt
			// (MigrationAttempt > 1) whose prior attempt's data-plane outcome is
			// unknown: keep State == PartitionMigrating and release only the
			// execution lease so recovery can continue without rolling back to
			// PartitionActive.
			markIrreversible := IsIrreversibleTransition(execErr) || prepared.MigrationIrreversible
			cleanupErr = c.releaseMigrationClaim(cleanupCtx, prepared, markIrreversible)
		} else {
			// Attempt 1 with a safe pre-fence error: verify exact claim ownership
			// (and that the stored descriptor is not marked MigrationIrreversible)
			// before returning the partition to PartitionActive.
			cleanupErr = c.rollbackMigration(cleanupCtx, prepared)
		}
		if cleanupErr != nil {
			return nil, errors.Join(execErr, fmt.Errorf("controlplane: cleanup migration state: %w", cleanupErr))
		}
		return nil, execErr
	}

	// Step 3: Atomically CAS-commit the completed PartitionActive state, fenced
	// strictly by (MigrationID, MigrationAttempt, MigrationOwner).
	var committed *PartitionDescriptor
	commitErr := c.mutateState(ctx, func(st *ClusterState) (bool, error) {
		committed = nil
		part, ok := st.Partitions[prepared.PartitionID]
		if !ok || part == nil {
			return false, fmt.Errorf("%w: partition %q", ErrNotFound, prepared.PartitionID)
		}
		if !migrationClaimMatches(part, prepared) {
			return false, fmt.Errorf(
				"%w: migration claim (%q attempt=%d owner=%q) fenced by (state=%q id=%q attempt=%d owner=%q)",
				ErrConflict,
				prepared.MigrationID, prepared.MigrationAttempt, prepared.MigrationOwner,
				part.State, part.MigrationID, part.MigrationAttempt, part.MigrationOwner,
			)
		}

		now := c.now()
		switch prepared.PendingAction {
		case ActionMigrateTier:
			part.Tier = prepared.TargetTier
			part.Epoch = prepared.PendingEpoch
			if prepared.TargetTier == TierCold {
				part.SafekeeperNodeIDs = nil
				part.ReplicaNodeIDs = nil
			} else {
				part.SafekeeperNodeIDs = append([]string(nil), prepared.TargetSafekeeperIDs...)
				part.ReplicaNodeIDs = append([]string(nil), addedReplicas...)
			}

		case ActionFailoverPrimary:
			part.PrimaryNodeID = prepared.PendingNewNodeID
			part.ReplicaNodeIDs = removeStrings(removeString(part.ReplicaNodeIDs, prepared.PendingNewNodeID), droppedReplicas)
			part.Epoch = prepared.PendingEpoch

		case ActionRebalancePrimary:
			oldPrimary := part.PrimaryNodeID
			part.PrimaryNodeID = prepared.PendingNewNodeID
			part.ReplicaNodeIDs = removeStrings(removeString(part.ReplicaNodeIDs, prepared.PendingNewNodeID), droppedReplicas)
			if mountedOldPrimaryReplica && oldPrimary != "" && oldPrimary != prepared.PendingNewNodeID {
				part.ReplicaNodeIDs = appendUniqueString(part.ReplicaNodeIDs, oldPrimary)
			}
			part.Epoch = prepared.PendingEpoch

		case ActionReplaceReplica:
			if prepared.PendingOldNodeID != "" {
				part.ReplicaNodeIDs = removeString(part.ReplicaNodeIDs, prepared.PendingOldNodeID)
			}
			if prepared.PendingNewNodeID != "" && prepared.PendingNewNodeID != part.PrimaryNodeID {
				part.ReplicaNodeIDs = appendUniqueString(part.ReplicaNodeIDs, prepared.PendingNewNodeID)
			}

		case ActionTransferLease:
			oldPrimary := part.PrimaryNodeID
			part.PrimaryNodeID = prepared.PendingNewNodeID
			part.ReplicaNodeIDs = removeStrings(removeString(part.ReplicaNodeIDs, prepared.PendingNewNodeID), droppedReplicas)
			if (usedLeaseTransfer || mountedOldPrimaryReplica) && oldPrimary != "" && oldPrimary != prepared.PendingNewNodeID {
				part.ReplicaNodeIDs = appendUniqueString(part.ReplicaNodeIDs, oldPrimary)
			}
			part.Epoch = prepared.PendingEpoch

		case ActionMoveReplica:
			if part.PrimaryNodeID == prepared.PendingOldNodeID {
				part.PrimaryNodeID = prepared.PendingNewNodeID
				part.Epoch = prepared.PendingEpoch
			} else {
				if prepared.PendingOldNodeID != "" {
					part.ReplicaNodeIDs = removeString(part.ReplicaNodeIDs, prepared.PendingOldNodeID)
				}
				if prepared.PendingNewNodeID != "" && prepared.PendingNewNodeID != part.PrimaryNodeID {
					part.ReplicaNodeIDs = appendUniqueString(part.ReplicaNodeIDs, prepared.PendingNewNodeID)
				}
			}
			part.ReplicaNodeIDs = removeStrings(part.ReplicaNodeIDs, droppedReplicas)
			if prepared.PendingOldNodeID != "" && prepared.PendingNewNodeID != "" &&
				containsString(part.SafekeeperNodeIDs, prepared.PendingOldNodeID) &&
				!containsString(part.SafekeeperNodeIDs, prepared.PendingNewNodeID) {
				if newNode := st.Nodes[prepared.PendingNewNodeID]; newNode != nil && newNode.Role.SupportsSafekeeper() {
					for i, id := range part.SafekeeperNodeIDs {
						if id == prepared.PendingOldNodeID {
							part.SafekeeperNodeIDs[i] = prepared.PendingNewNodeID
							break
						}
					}
				}
			}

		case ActionReplaceSafekeeper:
			replaced := false
			for i, id := range part.SafekeeperNodeIDs {
				if id == prepared.PendingOldNodeID {
					part.SafekeeperNodeIDs[i] = prepared.PendingNewNodeID
					replaced = true
					break
				}
			}
			if !replaced && prepared.PendingNewNodeID != "" {
				part.SafekeeperNodeIDs = appendUniqueString(part.SafekeeperNodeIDs, prepared.PendingNewNodeID)
			}
		}

		part.State = PartitionActive
		part.LastMovedAt = now
		part.clearPending()
		part.Version++
		recomputeActivePartitions(st)
		committed = part.Clone()
		return true, nil
	})
	if commitErr != nil {
		return nil, commitErr
	}
	return committed, nil
}

func (c *Controller) markMigrationIrreversible(ctx context.Context, prepared *PartitionDescriptor) error {
	if prepared == nil || prepared.MigrationIrreversible {
		return nil
	}
	err := c.mutateState(ctx, func(st *ClusterState) (bool, error) {
		part, ok := st.Partitions[prepared.PartitionID]
		if !ok || part == nil {
			return false, fmt.Errorf("%w: partition %q", ErrNotFound, prepared.PartitionID)
		}
		if !migrationClaimMatches(part, prepared) {
			return false, fmt.Errorf(
				"%w: migration claim (%q attempt=%d owner=%q) lost before irreversible promotion",
				ErrConflict, prepared.MigrationID, prepared.MigrationAttempt, prepared.MigrationOwner,
			)
		}
		if part.MigrationIrreversible {
			return false, nil
		}
		part.MigrationIrreversible = true
		part.Version++
		return true, nil
	})
	if err != nil {
		return err
	}
	prepared.MigrationIrreversible = true
	return nil
}

func (c *Controller) nodeSupportsSafekeeper(ctx context.Context, nodeID string) bool {
	if nodeID == "" {
		return false
	}
	st, _, err := c.store.Load(ctx)
	if err != nil || st == nil {
		return false
	}
	n := st.Nodes[nodeID]
	return n != nil && n.Role.SupportsSafekeeper()
}

func (c *Controller) executeMoveReplica(ctx context.Context, prepared *PartitionDescriptor) ([]string, error) {
	snap := prepared.Clone()
	var droppedReplicas []string

	transferPrimary := func(curSnap *PartitionDescriptor) error {
		if lte, hasTransfer := c.executor.(LeaseTransferExecutor); hasTransfer {
			return lte.TransferLease(ctx, curSnap, prepared.PendingNewNodeID, prepared.PendingEpoch)
		}
		if rap, hasReport := c.executor.(ReplicaAwarePromoter); hasReport {
			res, err := rap.PromoteReplicaWithReport(ctx, curSnap, prepared.PendingNewNodeID, prepared.PendingEpoch)
			droppedReplicas = res.DroppedReplicaIDs
			return err
		}
		return c.executor.PromoteReplica(ctx, curSnap, prepared.PendingNewNodeID, prepared.PendingEpoch)
	}

	if mover, ok := c.executor.(ReplicaLearnerMover); ok {
		if !prepared.MigrationIrreversible {
			if err := mover.AddReplicaLearner(ctx, snap, prepared.PendingNewNodeID); err != nil {
				return nil, fmt.Errorf("%w: %w", errPrePromoteAbort, err)
			}
			if err := mover.WaitReplicaLearnerHydrated(ctx, snap, prepared.PendingNewNodeID); err != nil {
				// Only abort the unpromoted learner while our lease/context is
				// still active; if ctx was canceled (e.g., lease lost), do NOT
				// interfere with a successor controller's learner.
				if ctx.Err() == nil {
					if aborter, hasAbort := c.executor.(ReplicaLearnerAborter); hasAbort {
						abortCtx, cancelAbort := dst.WithTimeout(c.world, context.WithoutCancel(ctx), defaultCleanupTimeout)
						_ = aborter.AbortReplicaLearner(abortCtx, snap, prepared.PendingNewNodeID)
						cancelAbort()
					}
				}
				return nil, fmt.Errorf("%w: %w", errPrePromoteAbort, err)
			}
			// Atomically fence MigrationIrreversible=true in MetadataStore BEFORE
			// crossing the voting-promotion boundary so a crash after promotion
			// can NEVER roll back metadata to PartitionActive.
			if err := c.markMigrationIrreversible(ctx, prepared); err != nil {
				// Never abort the learner if our claim was lost (ErrConflict) or
				// context was canceled (lease expired): a successor controller may
				// already own the migration!
				if errors.Is(err, ErrConflict) {
					return nil, err
				}
				if ctx.Err() == nil {
					if aborter, hasAbort := c.executor.(ReplicaLearnerAborter); hasAbort {
						abortCtx, cancelAbort := dst.WithTimeout(c.world, context.WithoutCancel(ctx), defaultCleanupTimeout)
						_ = aborter.AbortReplicaLearner(abortCtx, snap, prepared.PendingNewNodeID)
						cancelAbort()
					}
				}
				return nil, fmt.Errorf("%w: %w", errPrePromoteAbort, err)
			}
			snap.MigrationIrreversible = true
		}
		if err := mover.PromoteReplicaLearner(ctx, snap, prepared.PendingNewNodeID); err != nil {
			return nil, WrapIrreversible(err)
		}
		if snap.PrimaryNodeID == prepared.PendingOldNodeID {
			if err := transferPrimary(snap); err != nil {
				return droppedReplicas, WrapIrreversible(err)
			}
		}
		if prepared.PendingOldNodeID != "" {
			if err := mover.RemoveReplicaVoter(ctx, snap, prepared.PendingOldNodeID); err != nil {
				return droppedReplicas, WrapIrreversible(err)
			}
			if err := mover.PurgeRangeKeys(ctx, snap, prepared.PendingOldNodeID); err != nil {
				return droppedReplicas, WrapIrreversible(err)
			}
		}
		return droppedReplicas, nil
	}

	// Fallback path for plain ClusterExecutor implementations.
	if !prepared.MigrationIrreversible {
		if err := c.executor.AddReplica(ctx, snap, prepared.PendingNewNodeID); err != nil {
			return nil, err
		}
		if err := c.markMigrationIrreversible(ctx, prepared); err != nil {
			if errors.Is(err, ErrConflict) {
				return nil, err
			}
			// AddReplica already mounted a replica on PendingNewNodeID: never roll
			// back to PartitionActive on a transient store error.
			return nil, WrapIrreversible(err)
		}
		snap.MigrationIrreversible = true
	}
	if prepared.PendingOldNodeID != "" && prepared.PendingNewNodeID != "" &&
		containsString(snap.SafekeeperNodeIDs, prepared.PendingOldNodeID) &&
		!containsString(snap.SafekeeperNodeIDs, prepared.PendingNewNodeID) &&
		c.nodeSupportsSafekeeper(ctx, prepared.PendingNewNodeID) {
		if err := c.executeReplaceSafekeeper(ctx, prepared); err != nil {
			return nil, WrapIrreversible(err)
		}
		// Update snap.SafekeeperNodeIDs in-place BEFORE PromoteReplica so
		// nextEpoch opens on the replacement Safekeeper quorum (matching Step 3).
		replaced := false
		for i, id := range snap.SafekeeperNodeIDs {
			if id == prepared.PendingOldNodeID {
				snap.SafekeeperNodeIDs[i] = prepared.PendingNewNodeID
				replaced = true
				break
			}
		}
		if !replaced && prepared.PendingNewNodeID != "" {
			snap.SafekeeperNodeIDs = appendUniqueString(snap.SafekeeperNodeIDs, prepared.PendingNewNodeID)
		}
	}
	if snap.PrimaryNodeID == prepared.PendingOldNodeID {
		if err := transferPrimary(snap); err != nil {
			return droppedReplicas, WrapIrreversible(err)
		}
	}
	if prepared.PendingOldNodeID != "" {
		if err := c.executor.RemoveReplica(ctx, snap, prepared.PendingOldNodeID); err != nil {
			return droppedReplicas, WrapIrreversible(err)
		}
	}
	return droppedReplicas, nil
}

func (c *Controller) executeReplaceSafekeeper(ctx context.Context, prepared *PartitionDescriptor) error {
	lae, ok := c.executor.(LearnerAwareExecutor)
	if !ok {
		return c.executor.ReplaceSafekeeper(ctx, prepared.Clone(), prepared.PendingOldNodeID, prepared.PendingNewNodeID)
	}
	snap := prepared.Clone()
	if err := lae.AddSafekeeperLearner(ctx, snap, prepared.PendingNewNodeID); err != nil {
		return err
	}
	if err := lae.WaitSafekeeperLearnerCaughtUp(ctx, snap, prepared.PendingNewNodeID); err != nil {
		// The replacement learner has been admitted to ConfState.Learners;
		// keep PartitionMigrating so crash/retry resumes catch-up + promotion
		// idempotently without rolling back metadata.
		return WrapIrreversible(err)
	}
	if err := lae.PromoteSafekeeperLearner(ctx, snap, prepared.PendingNewNodeID); err != nil {
		return WrapIrreversible(err)
	}
	if prepared.PendingOldNodeID != "" {
		if err := lae.RemoveSafekeeperVoter(ctx, snap, prepared.PendingOldNodeID, prepared.PendingNewNodeID); err != nil {
			return WrapIrreversible(err)
		}
	}
	return nil
}

func (c *Controller) shouldMountFormerPrimaryAsReplica(ctx context.Context, prepared *PartitionDescriptor, droppedReplicas []string) bool {
	surviving := removeStrings(removeString(prepared.ReplicaNodeIDs, prepared.PendingNewNodeID), droppedReplicas)
	if len(surviving) >= c.planner.Config().warmStandbysForTier(prepared.Tier) {
		return false
	}
	st, _, err := c.store.Load(ctx)
	if err != nil || st == nil {
		return false
	}
	oldNode, exists := st.Nodes[prepared.PrimaryNodeID]
	if !exists || oldNode == nil {
		return false
	}
	return oldNode.Health == NodeHealthy && oldNode.Role.SupportsCompute() && oldNode.DiskUtilization() < c.planner.Config().MaxDiskUtilization
}

func (c *Controller) renewMigrationLease(ctx context.Context, prepared *PartitionDescriptor) (bool, time.Time, error) {
	var (
		stillOwned    bool
		newLeaseUntil time.Time
	)
	err := c.mutateState(ctx, func(st *ClusterState) (bool, error) {
		stillOwned = false
		newLeaseUntil = time.Time{}
		part, ok := st.Partitions[prepared.PartitionID]
		if !ok || part == nil {
			return false, nil
		}
		if !migrationClaimMatches(part, prepared) {
			return false, nil
		}
		newLeaseUntil = c.now().Add(c.migrationLeaseTTL)
		part.MigrationLeaseUntil = newLeaseUntil
		stillOwned = true
		return true, nil
	})
	return stillOwned, newLeaseUntil, err
}

func (c *Controller) rollbackMigration(ctx context.Context, prepared *PartitionDescriptor) error {
	return c.mutateState(ctx, func(st *ClusterState) (bool, error) {
		part, ok := st.Partitions[prepared.PartitionID]
		if !ok || part == nil {
			return false, nil
		}
		if !migrationClaimMatches(part, prepared) {
			return false, nil
		}
		// Never roll back a migration that has already crossed an irreversible
		// seal/membership boundary; only release the execution claim so recovery
		// can continue idempotently.
		if part.MigrationIrreversible {
			part.MigrationOwner = ""
			part.MigrationLeaseUntil = time.Time{}
			part.Version++
			return true, nil
		}
		part.State = PartitionActive
		part.clearPending()
		part.Version++
		return true, nil
	})
}

func (c *Controller) releaseMigrationClaim(ctx context.Context, prepared *PartitionDescriptor, irreversible bool) error {
	return c.mutateState(ctx, func(st *ClusterState) (bool, error) {
		part, ok := st.Partitions[prepared.PartitionID]
		if !ok || part == nil {
			return false, nil
		}
		if !migrationClaimMatches(part, prepared) {
			return false, nil
		}
		// Keep State == PartitionMigrating, MigrationID, MigrationAttempt, and
		// Pending* fields intact; clear only the active lease/owner so recovery
		// can take over with MigrationAttempt+1.
		if irreversible {
			part.MigrationIrreversible = true
		}
		part.MigrationOwner = ""
		part.MigrationLeaseUntil = time.Time{}
		part.Version++
		return true, nil
	})
}

func (c *Controller) mutateState(ctx context.Context, fn func(st *ClusterState) (bool, error)) error {
	if ctx == nil {
		ctx = context.Background()
	}
	for attempt := 0; attempt < c.maxCASRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}

		st, token, err := c.store.Load(ctx)
		if err != nil {
			if errors.Is(err, ErrNotFound) {
				st = NewClusterState()
				token = ""
			} else {
				return err
			}
		}
		st = ensureStateMaps(st)

		changed, err := fn(st)
		if err != nil {
			return err
		}
		if !changed {
			return nil
		}

		st.Version++
		st.UpdatedAt = c.now()

		if _, casErr := c.store.CompareAndSwap(ctx, token, st); casErr != nil {
			if errors.Is(casErr, ErrConflict) {
				if attempt+1 < c.maxCASRetries {
					if err := c.waitCASRetryBackoff(ctx, attempt); err != nil {
						return err
					}
				}
				continue
			}
			return casErr
		}
		return nil
	}
	return fmt.Errorf("%w: exceeded %d cas retry attempts", ErrConflict, c.maxCASRetries)
}

func casRetryBackoff(w *dst.World, attempt int) time.Duration {
	if attempt < 0 {
		attempt = 0
	}
	delay := defaultCASBackoffBase
	for i := 0; i < attempt && delay < defaultCASBackoffMax; i++ {
		delay *= 2
		if delay > defaultCASBackoffMax {
			delay = defaultCASBackoffMax
		}
	}
	// Half-jitter [delay/2, delay] prevents tight zero-delay spin storms while
	// desynchronizing contending writers deterministically under dst.World.
	half := delay / 2
	if half <= 0 {
		return delay
	}
	jitterRange := int(delay-half) + 1
	return half + time.Duration(w.Rand().IntN(jitterRange))
}

func (c *Controller) waitCASRetryBackoff(ctx context.Context, attempt int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	w := dst.Or(c.world)
	delay := casRetryBackoff(w, attempt)
	timer := w.NewTimer(delay)
	defer timer.Stop()
	var waitErr error
	dst.Select2(w,
		dst.OnRecv(timer.C, nil),
		dst.OnDone(ctx, func() {
			timer.Stop()
			waitErr = ctx.Err()
		}),
	)
	return waitErr
}

func recomputeActivePartitions(st *ClusterState) {
	if st == nil {
		return
	}
	counts := make(map[string]int, len(st.Nodes))
	for _, p := range st.Partitions {
		if p == nil {
			continue
		}
		if p.PrimaryNodeID != "" {
			counts[p.PrimaryNodeID]++
		}
		for _, repID := range p.ReplicaNodeIDs {
			if repID != "" && repID != p.PrimaryNodeID {
				counts[repID]++
			}
		}
	}
	for id, n := range st.Nodes {
		if n != nil {
			n.ActivePartitions = counts[id]
		}
	}
}

func endpointForNode(st *ClusterState, nodeID string) NodeEndpoint {
	if n, ok := st.Nodes[nodeID]; ok && n != nil {
		return NodeEndpoint{
			NodeID:         n.NodeID,
			AZ:             n.AZ,
			Addr:           n.Addr,
			SafekeeperAddr: n.SafekeeperAddr,
			Health:         n.Health,
		}
	}
	return NodeEndpoint{
		NodeID: nodeID,
		Health: NodeDead,
	}
}

func containsString(slice []string, target string) bool {
	for _, s := range slice {
		if s == target {
			return true
		}
	}
	return false
}

func removeString(slice []string, target string) []string {
	if len(slice) == 0 {
		return nil
	}
	out := make([]string, 0, len(slice))
	for _, s := range slice {
		if s != target {
			out = append(out, s)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func removeStrings(slice []string, targets []string) []string {
	if len(slice) == 0 || len(targets) == 0 {
		return slice
	}
	drop := make(map[string]bool, len(targets))
	for _, t := range targets {
		drop[t] = true
	}
	out := make([]string, 0, len(slice))
	for _, s := range slice {
		if !drop[s] {
			out = append(out, s)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func appendUniqueString(slice []string, val string) []string {
	for _, s := range slice {
		if s == val {
			return slice
		}
	}
	return append(slice, val)
}

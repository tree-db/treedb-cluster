package controlplane

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync/atomic"
	"time"
)

const (
	defaultSuspectTimeout = 15 * time.Second
	defaultDeadTimeout    = 45 * time.Second
	defaultMaxCASRetries  = 16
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
	Store          MetadataStore
	Executor       ClusterExecutor
	Planner        *Planner
	PlannerConfig  PlannerConfig
	SuspectTimeout time.Duration
	DeadTimeout    time.Duration
	MaxCASRetries  int
	Clock          func() time.Time
}

// Controller manages cluster node membership, liveness evaluation, partition
// placement, routing, crash-idempotent failover, and live Hot<->Cold tier
// migration.
type Controller struct {
	store          MetadataStore
	executor       ClusterExecutor
	planner        *Planner
	suspectTimeout time.Duration
	deadTimeout    time.Duration
	maxCASRetries  int
	clock          func() time.Time
	migSeq         atomic.Uint64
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
		clock = func() time.Time { return time.Now().UTC() }
	}

	return &Controller{
		store:          cfg.Store,
		executor:       executor,
		planner:        planner,
		suspectTimeout: suspectTimeout,
		deadTimeout:    deadTimeout,
		maxCASRetries:  maxRetries,
		clock:          clock,
	}, nil
}

func (c *Controller) now() time.Time {
	return c.clock().UTC()
}

func (c *Controller) nextMigrationID(partID string, epoch uint64) string {
	seq := c.migSeq.Add(1)
	return fmt.Sprintf("mig-%s-e%d-%d-%d", partID, epoch, c.now().UnixNano(), seq)
}

// RegisterNode registers or updates a cluster node and marks it healthy.
func (c *Controller) RegisterNode(ctx context.Context, info NodeInfo) (*NodeInfo, error) {
	info.NodeID = strings.TrimSpace(info.NodeID)
	info.AZ = strings.TrimSpace(info.AZ)
	if info.NodeID == "" {
		return nil, fmt.Errorf("%w: node_id is empty", ErrInvalidArgument)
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
			if node.ActivePartitions == 0 {
				node.ActivePartitions = prev.ActivePartitions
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
	if req.NodeID == "" {
		return nil, fmt.Errorf("%w: node_id is empty", ErrInvalidArgument)
	}

	var saved *NodeInfo
	err := c.mutateState(ctx, func(st *ClusterState) (bool, error) {
		node, ok := st.Nodes[req.NodeID]
		if !ok || node == nil {
			return false, fmt.Errorf("%w: node %q", ErrNotFound, req.NodeID)
		}
		now := c.now()
		node.LastHeartbeat = now
		node.Health = NodeHealthy
		node.DiskUsedBytes = req.DiskUsedBytes
		if req.DiskCapacityBytes > 0 {
			node.DiskCapacityBytes = req.DiskCapacityBytes
		}
		if req.ActivePartitions != nil && *req.ActivePartitions >= 0 {
			node.ActivePartitions = *req.ActivePartitions
		}
		for partID, metrics := range req.PartitionMetrics {
			part, exists := st.Partitions[partID]
			if !exists || part == nil {
				continue
			}
			if !metrics.LastWriteAt.IsZero() {
				part.LastWriteAt = metrics.LastWriteAt.UTC()
			}
			if metrics.WriteOpsPerSec >= 0 {
				part.WriteOpsPerSec = metrics.WriteOpsPerSec
			}
		}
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
	if partID == "" {
		return nil, fmt.Errorf("%w: partition_id is empty", ErrInvalidArgument)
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
	if partID == "" {
		return nil, fmt.Errorf("%w: partition_id is empty", ErrInvalidArgument)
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
	if partID == "" {
		return nil, fmt.Errorf("%w: partition_id is empty", ErrInvalidArgument)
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
	if partID == "" {
		return nil, fmt.Errorf("%w: partition_id is empty", ErrInvalidArgument)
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
//  1. Atomically CAS-marks the partition PartitionMigrating with nextEpoch and
//     MigrationID in MetadataStore.
//  2. Invokes ClusterExecutor (DemoteToCold or PromoteToHot + replica updates)
//     strictly outside store locks.
//  3. Atomically CAS-commits the completed PartitionActive descriptor (or
//     cleanly rolls back to PartitionActive on executor failure).
func (c *Controller) MigrateTier(ctx context.Context, partID string, targetTier Tier) (*PartitionDescriptor, error) {
	partID = strings.TrimSpace(partID)
	if partID == "" {
		return nil, fmt.Errorf("%w: partition_id is empty", ErrInvalidArgument)
	}
	if targetTier != TierHot && targetTier != TierCold {
		return nil, fmt.Errorf("%w: target_tier must be %q or %q, got %q", ErrInvalidArgument, TierHot, TierCold, targetTier)
	}

	var (
		prepared    *PartitionDescriptor
		alreadyDone *PartitionDescriptor
	)

	// Step 1: CAS-prepare PartitionMigrating (or detect idempotent resume/no-op).
	err := c.mutateState(ctx, func(st *ClusterState) (bool, error) {
		part, ok := st.Partitions[partID]
		if !ok || part == nil {
			return false, fmt.Errorf("%w: partition %q", ErrNotFound, partID)
		}
		if part.State == PartitionMigrating {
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
				prepared = part.Clone()
				return true, nil
			}
			return false, fmt.Errorf("%w: partition %q already migrating (migration_id=%q)", ErrMigrationInProgress, partID, part.MigrationID)
		}
		if part.Tier == targetTier {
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

	// Step 2 & 3: Execute outside store locks and CAS-commit (or rollback).
	return c.completePreparedMigration(ctx, prepared)
}

// ReconcileOnce runs a complete control-plane reconciliation cycle:
//  1. Resumes any interrupted PartitionMigrating transitions persisted before a
//     controller crash.
//  2. Evaluates node health transitions (Healthy -> Suspect -> Dead).
//  3. Runs Planner.PlanReconcile(state, now) prioritizing Safety -> Tiering ->
//     Inertia-gated Efficiency.
//  4. Executes each action using crash-idempotent CAS Prepare -> Execute
//     (outside locks) -> CAS Commit / Rollback.
func (c *Controller) ReconcileOnce(ctx context.Context) ([]PlanAction, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var (
		executed []PlanAction
		errs     []error
	)

	// Step 1: Resume any interrupted PartitionMigrating transitions left behind
	// by a prior crashed controller.
	st, _, err := c.store.Load(ctx)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil, nil
		}
		return nil, err
	}

	for _, partID := range sortedPartitionIDs(st) {
		part := st.Partitions[partID]
		if part == nil || part.State != PartitionMigrating {
			continue
		}
		resumedAction, rerr := c.resumeInterruptedMigration(ctx, part.Clone())
		if resumedAction.Type != "" {
			executed = append(executed, resumedAction)
		}
		if rerr != nil {
			errs = append(errs, rerr)
		}
	}

	// Step 2: Evaluate liveness transitions at current clock.
	now := c.now()
	if _, herr := c.EvaluateHealth(ctx, now); herr != nil {
		return executed, herr
	}

	// Step 3: Load latest state and compute deterministic PlanReconcile.
	st, _, err = c.store.Load(ctx)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return executed, errors.Join(errs...)
		}
		return executed, err
	}

	actions := c.planner.PlanReconcile(st, now)

	// Step 4: Execute each planned action with crash-idempotent CAS transitions.
	for _, act := range actions {
		if err := ctx.Err(); err != nil {
			errs = append(errs, err)
			break
		}
		if aerr := c.executePlannedAction(ctx, act); aerr != nil {
			errs = append(errs, aerr)
			continue
		}
		executed = append(executed, act)
	}

	return executed, errors.Join(errs...)
}

func (c *Controller) executePlannedAction(ctx context.Context, act PlanAction) error {
	if act.Type == ActionMigrateTier {
		_, err := c.MigrateTier(ctx, act.PartitionID, act.TargetTier)
		return err
	}

	var prepared *PartitionDescriptor
	err := c.mutateState(ctx, func(st *ClusterState) (bool, error) {
		part, ok := st.Partitions[act.PartitionID]
		if !ok || part == nil {
			return false, fmt.Errorf("%w: partition %q", ErrNotFound, act.PartitionID)
		}
		if part.State != PartitionActive {
			return false, fmt.Errorf("%w: partition %q state is %q", ErrMigrationInProgress, act.PartitionID, part.State)
		}

		nextEpoch := part.Epoch
		if act.Type == ActionFailoverPrimary || act.Type == ActionRebalancePrimary {
			nextEpoch = part.Epoch + 1
		}
		migID := c.nextMigrationID(part.PartitionID, nextEpoch)

		part.State = PartitionMigrating
		part.PendingAction = act.Type
		part.PendingEpoch = nextEpoch
		part.PendingOldNodeID = act.OldNodeID
		part.PendingNewNodeID = act.NewNodeID
		part.MigrationID = migID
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

func (c *Controller) resumeInterruptedMigration(ctx context.Context, part *PartitionDescriptor) (PlanAction, error) {
	actType := part.PendingAction
	if actType == "" {
		switch {
		case part.TargetTier != "":
			actType = ActionMigrateTier
		case part.PendingNewNodeID != "":
			actType = ActionFailoverPrimary
		default:
			// Incomplete/unknown migrating marker: roll back cleanly so partition is not wedged.
			_ = c.rollbackMigration(ctx, part.PartitionID, part.MigrationID)
			return PlanAction{}, nil
		}
	}

	// Ensure PendingEpoch and MigrationID are populated for crash-injected descriptors.
	if (actType == ActionMigrateTier || actType == ActionFailoverPrimary || actType == ActionRebalancePrimary) &&
		part.PendingEpoch <= part.Epoch {
		part.PendingEpoch = part.Epoch + 1
	}
	if part.PendingAction == "" {
		part.PendingAction = actType
	}
	if actType == ActionMigrateTier && part.TargetTier == TierHot && len(part.TargetSafekeeperIDs) == 0 {
		st, _, err := c.store.Load(ctx)
		if err != nil {
			return PlanAction{}, err
		}
		sks, reps, perr := c.planner.SelectPromotionPlacement(st, part)
		if perr != nil {
			_ = c.rollbackMigration(ctx, part.PartitionID, part.MigrationID)
			return PlanAction{}, perr
		}
		part.TargetSafekeeperIDs = sks
		part.TargetReplicaIDs = reps
	}

	act := PlanAction{
		Type:          actType,
		Priority:      1,
		PartitionID:   part.PartitionID,
		OldNodeID:     part.PendingOldNodeID,
		NewNodeID:     part.PendingNewNodeID,
		TargetTier:    part.TargetTier,
		SafekeeperIDs: append([]string(nil), part.TargetSafekeeperIDs...),
		ReplicaIDs:    append([]string(nil), part.TargetReplicaIDs...),
		Reason:        "resume interrupted migration",
	}
	_, err := c.completePreparedMigration(ctx, part)
	return act, err
}

func (c *Controller) completePreparedMigration(ctx context.Context, prepared *PartitionDescriptor) (*PartitionDescriptor, error) {
	// Step 2: Execute data-plane mutations STRICTLY outside store locks.
	var (
		execErr       error
		addedReplicas []string
	)

	switch prepared.PendingAction {
	case ActionMigrateTier:
		switch prepared.TargetTier {
		case TierCold:
			execErr = c.executor.DemoteToCold(ctx, prepared.Clone(), prepared.PendingEpoch)
			if execErr == nil {
				for _, repID := range prepared.ReplicaNodeIDs {
					_ = c.executor.RemoveReplica(ctx, prepared.Clone(), repID)
				}
			}
		case TierHot:
			execErr = c.executor.PromoteToHot(ctx, prepared.Clone(), append([]string(nil), prepared.TargetSafekeeperIDs...), prepared.PendingEpoch)
			if execErr == nil {
				promotedSnap := prepared.Clone()
				promotedSnap.Tier = TierHot
				promotedSnap.Epoch = prepared.PendingEpoch
				promotedSnap.SafekeeperNodeIDs = append([]string(nil), prepared.TargetSafekeeperIDs...)
				for _, repID := range prepared.TargetReplicaIDs {
					if rerr := c.executor.AddReplica(ctx, promotedSnap, repID); rerr == nil {
						addedReplicas = append(addedReplicas, repID)
					}
				}
			}
		default:
			execErr = fmt.Errorf("%w: unsupported target tier %q", ErrInvalidArgument, prepared.TargetTier)
		}

	case ActionFailoverPrimary, ActionRebalancePrimary:
		execErr = c.executor.PromoteReplica(ctx, prepared.Clone(), prepared.PendingNewNodeID, prepared.PendingEpoch)

	case ActionReplaceReplica:
		if prepared.PendingNewNodeID != "" {
			execErr = c.executor.AddReplica(ctx, prepared.Clone(), prepared.PendingNewNodeID)
		}
		if execErr == nil && prepared.PendingOldNodeID != "" {
			execErr = c.executor.RemoveReplica(ctx, prepared.Clone(), prepared.PendingOldNodeID)
		}

	case ActionReplaceSafekeeper:
		execErr = c.executor.ReplaceSafekeeper(ctx, prepared.Clone(), prepared.PendingOldNodeID, prepared.PendingNewNodeID)

	default:
		execErr = fmt.Errorf("%w: unsupported pending action %q", ErrInvalidArgument, prepared.PendingAction)
	}

	if execErr != nil {
		// Cleanly roll back PartitionMigrating -> PartitionActive without wedging
		// the partition.
		_ = c.rollbackMigration(ctx, prepared.PartitionID, prepared.MigrationID)
		return nil, execErr
	}

	// Step 3: Atomically CAS-commit the completed PartitionActive state.
	var committed *PartitionDescriptor
	commitErr := c.mutateState(ctx, func(st *ClusterState) (bool, error) {
		part, ok := st.Partitions[prepared.PartitionID]
		if !ok || part == nil {
			return false, fmt.Errorf("%w: partition %q", ErrNotFound, prepared.PartitionID)
		}
		if part.State != PartitionMigrating || part.MigrationID != prepared.MigrationID {
			return false, fmt.Errorf("%w: migration %q fenced by state=%q migration_id=%q", ErrConflict, prepared.MigrationID, part.State, part.MigrationID)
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
			part.ReplicaNodeIDs = removeString(part.ReplicaNodeIDs, prepared.PendingNewNodeID)
			part.Epoch = prepared.PendingEpoch

		case ActionRebalancePrimary:
			oldPrimary := part.PrimaryNodeID
			part.PrimaryNodeID = prepared.PendingNewNodeID
			part.ReplicaNodeIDs = removeString(part.ReplicaNodeIDs, prepared.PendingNewNodeID)
			// Preserve warm-standby redundancy when rebalancing a Hot/SelfHosted
			// primary if the old primary is still healthy and below disk limit.
			if (part.Tier == TierHot || part.Tier == TierSelfHosted) &&
				oldPrimary != "" && oldPrimary != prepared.PendingNewNodeID &&
				len(part.ReplicaNodeIDs) < c.planner.Config().warmStandbysForTier(part.Tier) {
				if oldNode, exists := st.Nodes[oldPrimary]; exists && oldNode != nil &&
					oldNode.Health == NodeHealthy && oldNode.DiskUtilization() < c.planner.Config().MaxDiskUtilization {
					part.ReplicaNodeIDs = appendUniqueString(part.ReplicaNodeIDs, oldPrimary)
				}
			}
			part.Epoch = prepared.PendingEpoch

		case ActionReplaceReplica:
			if prepared.PendingOldNodeID != "" {
				part.ReplicaNodeIDs = removeString(part.ReplicaNodeIDs, prepared.PendingOldNodeID)
			}
			if prepared.PendingNewNodeID != "" && prepared.PendingNewNodeID != part.PrimaryNodeID {
				part.ReplicaNodeIDs = appendUniqueString(part.ReplicaNodeIDs, prepared.PendingNewNodeID)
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

func (c *Controller) rollbackMigration(ctx context.Context, partID, migrationID string) error {
	return c.mutateState(ctx, func(st *ClusterState) (bool, error) {
		part, ok := st.Partitions[partID]
		if !ok || part == nil {
			return false, nil
		}
		if part.State != PartitionMigrating || part.MigrationID != migrationID {
			return false, nil
		}
		part.State = PartitionActive
		part.clearPending()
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
				continue
			}
			return casErr
		}
		return nil
	}
	return fmt.Errorf("%w: exceeded %d cas retry attempts", ErrConflict, c.maxCASRetries)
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

func appendUniqueString(slice []string, val string) []string {
	for _, s := range slice {
		if s == val {
			return slice
		}
	}
	return append(slice, val)
}

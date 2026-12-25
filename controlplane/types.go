// Package controlplane implements TreeDB's self-managing multi-tenant Cloud
// Control Plane, including CAS-fenced cluster metadata persistence, a
// constraint-first placement macro-optimizer with inertia anti-thrashing,
// crash-idempotent failover and Hot<->Cold tier migration orchestration, and a
// pure-Go HTTP/JSON API server and client.
package controlplane

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// Sentinel errors returned by the control plane store, planner, controller,
// and HTTP client.
var (
	// ErrNotFound indicates that the requested cluster state, node, or partition
	// does not exist.
	ErrNotFound = errors.New("controlplane: not found")

	// ErrConflict indicates a compare-and-swap precondition failure or concurrent
	// modification conflict in the MetadataStore.
	ErrConflict = errors.New("controlplane: cas conflict")

	// ErrAlreadyExists indicates that a partition with the requested ID already
	// exists.
	ErrAlreadyExists = errors.New("controlplane: already exists")

	// ErrInvalidArgument indicates malformed or invalid configuration or request
	// parameters.
	ErrInvalidArgument = errors.New("controlplane: invalid argument")

	// ErrNoCapacity indicates that no eligible healthy nodes satisfy the required
	// placement safety constraints and capacity bounds.
	ErrNoCapacity = errors.New("controlplane: insufficient eligible capacity")

	// ErrMigrationInProgress indicates that a partition already has a conflicting
	// migration or failover transition in progress.
	ErrMigrationInProgress = errors.New("controlplane: migration in progress")

	// ErrIrreversibleTransition indicates that a data-plane operation failed
	// after irreversibly sealing or fencing the predecessor epoch, so control
	// plane metadata must remain in PartitionMigrating for idempotent recovery
	// rather than rolling back to PartitionActive on the sealed epoch.
	ErrIrreversibleTransition = errors.New("controlplane: irreversible epoch transition")

	// ErrUnsupportedOperation indicates that the configured executor or active
	// Loglet does not support the requested lifecycle mutation (for example,
	// live Safekeeper quorum reconfiguration).
	ErrUnsupportedOperation = errors.New("controlplane: unsupported operation")
)

// IrreversibleTransitionError wraps an underlying executor error that occurred
// after the predecessor epoch was sealed or fenced.
type IrreversibleTransitionError struct {
	Err error
}

func (e *IrreversibleTransitionError) Error() string {
	if e == nil || e.Err == nil {
		return ErrIrreversibleTransition.Error()
	}
	return ErrIrreversibleTransition.Error() + ": " + e.Err.Error()
}

// Unwrap exposes both ErrIrreversibleTransition and the underlying error.
func (e *IrreversibleTransitionError) Unwrap() []error {
	if e == nil {
		return []error{ErrIrreversibleTransition}
	}
	return []error{ErrIrreversibleTransition, e.Err}
}

// WrapIrreversible marks err as an irreversible post-fence transition failure.
func WrapIrreversible(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrIrreversibleTransition) {
		return err
	}
	return &IrreversibleTransitionError{Err: err}
}

// IsIrreversibleTransition reports whether err represents a post-fence
// irreversible failure that must not be rolled back to PartitionActive.
func IsIrreversibleTransition(err error) bool {
	return errors.Is(err, ErrIrreversibleTransition)
}

// validateSafeID enforces that NodeID and PartitionID values are safe single
// path components matching [A-Za-z0-9][A-Za-z0-9._-]* (rejecting empty values,
// ".", "..", path separators, and control characters).
func validateSafeID(kind, id string) error {
	if id == "" || id == "." || id == ".." {
		return fmt.Errorf("%w: invalid %s %q", ErrInvalidArgument, kind, id)
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		isAlphaNum := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
		if i == 0 {
			if !isAlphaNum {
				return fmt.Errorf("%w: invalid %s %q", ErrInvalidArgument, kind, id)
			}
			continue
		}
		if !isAlphaNum && c != '.' && c != '_' && c != '-' {
			return fmt.Errorf("%w: invalid %s %q", ErrInvalidArgument, kind, id)
		}
	}
	return nil
}

// Tier identifies a partition's durability and serving tier.
type Tier string

const (
	// TierHot is the 3-AZ OLTP tier backed by disaggregated Safekeeper Raft
	// quorums and warm standby compute replicas.
	TierHot Tier = "hot"

	// TierCold is the serverless / cold-tenant tier backed by conditional object
	// store CAS WAL segments with zero warm standbys.
	TierCold Tier = "cold"

	// TierSelfHosted is the self-hosted cluster tier backed by Safekeeper Raft
	// quorums and optional local warm standbys.
	TierSelfHosted Tier = "self-hosted"
)

// Valid reports whether t is a recognized partition tier.
func (t Tier) Valid() bool {
	return t == TierHot || t == TierCold || t == TierSelfHosted
}

// NodeRole identifies the duties a cluster node is eligible to serve.
type NodeRole string

const (
	// NodeRoleCompute serves primary and warm standby PartitionHosts.
	NodeRoleCompute NodeRole = "compute"

	// NodeRoleSafekeeper serves disaggregated WAL-only Safekeeper Raft groups.
	NodeRoleSafekeeper NodeRole = "safekeeper"

	// NodeRoleCombined serves both compute PartitionHosts and Safekeeper groups.
	NodeRoleCombined NodeRole = "combined"

	// NodeRoleQueryOnly serves stateless S3/R2 analytical and vector read-offload
	// workers. Query-only nodes join zero Raft quorums and are excluded from
	// OLTP primary/replica and Safekeeper voter placement.
	NodeRoleQueryOnly NodeRole = "query-only"
)

// Valid reports whether r is a recognized node role.
func (r NodeRole) Valid() bool {
	return r == NodeRoleCompute || r == NodeRoleSafekeeper || r == NodeRoleCombined || r == NodeRoleQueryOnly
}

// SupportsCompute reports whether a node with role r can host PartitionHosts.
func (r NodeRole) SupportsCompute() bool {
	return r == NodeRoleCompute || r == NodeRoleCombined
}

// SupportsSafekeeper reports whether a node with role r can host Safekeeper
// Raft quorum members.
func (r NodeRole) SupportsSafekeeper() bool {
	return r == NodeRoleSafekeeper || r == NodeRoleCombined
}

// SupportsQueryOnly reports whether a node with role r is a stateless S3/R2
// analytical/vector read-offload worker.
func (r NodeRole) SupportsQueryOnly() bool {
	return r == NodeRoleQueryOnly
}

// NodeHealth tracks a node's liveness state as evaluated from heartbeats.
type NodeHealth string

const (
	// NodeHealthy indicates the node is actively heartbeating within SuspectTimeout.
	NodeHealthy NodeHealth = "healthy"

	// NodeSuspect indicates the node has missed heartbeats beyond SuspectTimeout
	// but has not yet exceeded DeadTimeout.
	NodeSuspect NodeHealth = "suspect"

	// NodeDead indicates the node has exceeded DeadTimeout and must be fenced /
	// failed over off immediately.
	NodeDead NodeHealth = "dead"

	// NodeDraining marks a node for graceful decommissioning: Priority-1 safety
	// evacuates 100% of leases first and replicas second.
	NodeDraining NodeHealth = "draining"
)

// Valid reports whether h is a recognized health state.
func (h NodeHealth) Valid() bool {
	return h == NodeHealthy || h == NodeSuspect || h == NodeDead || h == NodeDraining
}

// PartitionState tracks the lifecycle state of a partition's placement and
// tiering transitions.
type PartitionState string

const (
	// PartitionActive indicates the partition is steady-state and serving.
	PartitionActive PartitionState = "active"

	// PartitionMigrating indicates an in-flight epoch, failover, replica, or
	// Hot<->Cold tier transition persisted in MetadataStore for crash recovery.
	PartitionMigrating PartitionState = "migrating"

	// PartitionDraining indicates the partition is draining in preparation for
	// decommissioning or handoff.
	PartitionDraining PartitionState = "draining"
)

// Valid reports whether s is a recognized partition state.
func (s PartitionState) Valid() bool {
	return s == PartitionActive || s == PartitionMigrating || s == PartitionDraining
}

// ActionType identifies a placement, failover, replacement, or tier-migration
// operation emitted by the Planner.
type ActionType string

const (
	// ActionFailoverPrimary promotes a healthy warm standby (or cold-mounts a
	// healthy compute node) to replace a dead primary.
	ActionFailoverPrimary ActionType = "failover_primary"

	// ActionReplaceReplica adds or replaces a warm standby replica (for dead
	// replica recovery, under-replication repair, or AZ anti-affinity repair).
	ActionReplaceReplica ActionType = "replace_replica"

	// ActionRebalancePrimary moves a partition primary from a heavily loaded node
	// to a lightly loaded node subject to inertia controls.
	ActionRebalancePrimary ActionType = "rebalance_primary"

	// ActionMigrateTier transitions a partition between TierHot and TierCold.
	ActionMigrateTier ActionType = "migrate_tier"

	// ActionReplaceSafekeeper replaces a dead or AZ-violating Safekeeper member.
	ActionReplaceSafekeeper ActionType = "replace_safekeeper"
)

// NodeInfo describes a registered node in the cluster.
type NodeInfo struct {
	NodeID                           string             `json:"node_id"`
	AZ                               string             `json:"az"`
	Locality                         Locality           `json:"locality,omitempty"`
	Addr                             string             `json:"addr,omitempty"`
	SafekeeperAddr                   string             `json:"safekeeper_addr,omitempty"`
	Role                             NodeRole           `json:"role"`
	CapacityPartitions               int                `json:"capacity_partitions"`
	ActivePartitions                 int                `json:"active_partitions"`
	ReportedActivePartitions         int                `json:"reported_active_partitions,omitempty"`
	ReportedBaselineActivePartitions int                `json:"reported_baseline_active_partitions,omitempty"`
	DiskUsedBytes                    uint64             `json:"disk_used_bytes"`
	DiskCapacityBytes                uint64             `json:"disk_capacity_bytes"`
	Capacity                         *NodeCapacityStats `json:"capacity,omitempty"`
	LastHeartbeat                    time.Time          `json:"last_heartbeat"`
	Health                           NodeHealth         `json:"health"`
}

// DiskUtilization returns the node's disk utilization ratio in [0, +inf).
// Returns 0 when DiskCapacityBytes is 0 (unknown/unbounded).
func (n *NodeInfo) DiskUtilization() float64 {
	if n == nil || n.DiskCapacityBytes == 0 {
		return 0
	}
	return float64(n.DiskUsedBytes) / float64(n.DiskCapacityBytes)
}

// Clone returns a deep copy of n.
func (n *NodeInfo) Clone() *NodeInfo {
	if n == nil {
		return nil
	}
	cp := *n
	if n.Capacity != nil {
		capCopy := n.Capacity.Clone()
		cp.Capacity = &capCopy
	}
	if len(n.Locality) > 0 {
		cp.Locality = n.Locality.Clone()
	} else {
		cp.Locality = nil
	}
	return &cp
}

// PartitionDescriptor records the authoritative placement, tier, epoch, and
// crash-resumable migration state of a single partition.
type PartitionDescriptor struct {
	PartitionID       string          `json:"partition_id"`
	Tier              Tier            `json:"tier"`
	TargetTier        Tier            `json:"target_tier,omitempty"`
	Epoch             uint64          `json:"epoch"`
	PrimaryNodeID     string          `json:"primary_node_id"`
	ReplicaNodeIDs    []string        `json:"replica_node_ids,omitempty"`
	SafekeeperNodeIDs []string        `json:"safekeeper_node_ids,omitempty"`
	State             PartitionState  `json:"state"`
	LastMovedAt       time.Time       `json:"last_moved_at,omitempty"`
	LastWriteAt       time.Time       `json:"last_write_at,omitempty"`
	WriteOpsPerSec    float64         `json:"write_ops_per_sec,omitempty"`
	RangeLoad         *RangeLoadStats `json:"range_load,omitempty"`
	Version           uint64          `json:"version"`
	MigrationID       string          `json:"migration_id,omitempty"`

	// Crash-recovery and execution-claim metadata populated only while
	// State == PartitionMigrating.
	MigrationOwner        string     `json:"migration_owner,omitempty"`
	MigrationAttempt      uint64     `json:"migration_attempt,omitempty"`
	MigrationLeaseUntil   time.Time  `json:"migration_lease_until,omitempty"`
	MigrationIrreversible bool       `json:"migration_irreversible,omitempty"`
	PendingAction         ActionType `json:"pending_action,omitempty"`
	PendingEpoch          uint64     `json:"pending_epoch,omitempty"`
	PendingOldNodeID      string     `json:"pending_old_node_id,omitempty"`
	PendingNewNodeID      string     `json:"pending_new_node_id,omitempty"`
	TargetSafekeeperIDs   []string   `json:"target_safekeeper_ids,omitempty"`
	TargetReplicaIDs      []string   `json:"target_replica_ids,omitempty"`
}

// Clone returns a deep copy of p.
func (p *PartitionDescriptor) Clone() *PartitionDescriptor {
	if p == nil {
		return nil
	}
	cp := *p
	if p.ReplicaNodeIDs != nil {
		cp.ReplicaNodeIDs = append([]string(nil), p.ReplicaNodeIDs...)
	}
	if p.SafekeeperNodeIDs != nil {
		cp.SafekeeperNodeIDs = append([]string(nil), p.SafekeeperNodeIDs...)
	}
	if p.TargetSafekeeperIDs != nil {
		cp.TargetSafekeeperIDs = append([]string(nil), p.TargetSafekeeperIDs...)
	}
	if p.TargetReplicaIDs != nil {
		cp.TargetReplicaIDs = append([]string(nil), p.TargetReplicaIDs...)
	}
	if p.RangeLoad != nil {
		rlCopy := p.RangeLoad.Clone()
		cp.RangeLoad = &rlCopy
	}
	return &cp
}

func (p *PartitionDescriptor) clearPending() {
	p.TargetTier = ""
	p.MigrationID = ""
	p.MigrationOwner = ""
	p.MigrationAttempt = 0
	p.MigrationLeaseUntil = time.Time{}
	p.MigrationIrreversible = false
	p.PendingAction = ""
	p.PendingEpoch = 0
	p.PendingOldNodeID = ""
	p.PendingNewNodeID = ""
	p.TargetSafekeeperIDs = nil
	p.TargetReplicaIDs = nil
}

// ClusterState is the root metadata document persisted atomically via CAS in
// MetadataStore.
type ClusterState struct {
	Version           uint64                          `json:"version"`
	Nodes             map[string]*NodeInfo            `json:"nodes"`
	Partitions        map[string]*PartitionDescriptor `json:"partitions"`
	PlacementPolicies map[string]*PlacementPolicy     `json:"placement_policies,omitempty"`
	RangeStats        map[uint64]RangeLoadStats       `json:"range_stats,omitempty"`
	RangeCatalog      json.RawMessage                 `json:"range_catalog,omitempty"`
	UpdatedAt         time.Time                       `json:"updated_at"`
}

// NewClusterState constructs an initialized empty ClusterState.
func NewClusterState() *ClusterState {
	return &ClusterState{
		Nodes:      make(map[string]*NodeInfo),
		Partitions: make(map[string]*PartitionDescriptor),
	}
}

// Clone returns a deep copy of s.
func (s *ClusterState) Clone() *ClusterState {
	if s == nil {
		return nil
	}
	cp := &ClusterState{
		Version:    s.Version,
		Nodes:      make(map[string]*NodeInfo, len(s.Nodes)),
		Partitions: make(map[string]*PartitionDescriptor, len(s.Partitions)),
		UpdatedAt:  s.UpdatedAt,
	}
	if len(s.RangeStats) > 0 {
		cp.RangeStats = make(map[uint64]RangeLoadStats, len(s.RangeStats))
		for id, rs := range s.RangeStats {
			cp.RangeStats[id] = rs.Clone()
		}
	}
	if len(s.RangeCatalog) > 0 {
		cp.RangeCatalog = append(json.RawMessage(nil), s.RangeCatalog...)
	}
	for id, n := range s.Nodes {
		cp.Nodes[id] = n.Clone()
	}
	for id, p := range s.Partitions {
		cp.Partitions[id] = p.Clone()
	}
	if len(s.PlacementPolicies) > 0 {
		cp.PlacementPolicies = make(map[string]*PlacementPolicy, len(s.PlacementPolicies))
		for k, pol := range s.PlacementPolicies {
			cp.PlacementPolicies[k] = pol.Clone()
		}
	}
	return cp
}

// NodeEndpoint is a resolved routing entry for a node participating in a
// partition.
type NodeEndpoint struct {
	NodeID         string     `json:"node_id"`
	AZ             string     `json:"az"`
	Addr           string     `json:"addr,omitempty"`
	SafekeeperAddr string     `json:"safekeeper_addr,omitempty"`
	Health         NodeHealth `json:"health"`
}

// PartitionRoute describes the current resolved routing topology for a
// partition.
type PartitionRoute struct {
	PartitionID string         `json:"partition_id"`
	Tier        Tier           `json:"tier"`
	Epoch       uint64         `json:"epoch"`
	State       PartitionState `json:"state"`
	Version     uint64         `json:"version"`
	Primary     *NodeEndpoint  `json:"primary,omitempty"`
	Replicas    []NodeEndpoint `json:"replicas,omitempty"`
	Safekeepers []NodeEndpoint `json:"safekeepers,omitempty"`
}

// PartitionMetrics carries live per-partition traffic telemetry sent on node
// heartbeats to drive automated Hot<->Cold tiering decisions.
type PartitionMetrics struct {
	LastWriteAt    time.Time `json:"last_write_at,omitempty"`
	WriteOpsPerSec float64   `json:"write_ops_per_sec,omitempty"`
}

// NodeHeartbeat is an alias for HeartbeatRequest for ADR-09 terminology parity.
type NodeHeartbeat = HeartbeatRequest

// HeartbeatRequest updates node liveness, resource usage, and optional
// per-partition / per-range traffic telemetry.
type HeartbeatRequest struct {
	NodeID              string                      `json:"node_id"`
	DiskUsedBytes       uint64                      `json:"disk_used_bytes"`
	DiskCapacityBytes   uint64                      `json:"disk_capacity_bytes,omitempty"`
	ActivePartitions    *int                        `json:"active_partitions,omitempty"`
	PartitionMetrics    map[string]PartitionMetrics `json:"partition_metrics,omitempty"`
	Capacity            *NodeCapacityStats          `json:"capacity,omitempty"`
	RangeTelemetry      []RangeLoadStats            `json:"range_telemetry,omitempty"`
	RangeTelemetryDelta bool                        `json:"range_telemetry_delta,omitempty"`
}

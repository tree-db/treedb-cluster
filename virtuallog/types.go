// Package virtuallog defines the epoch-fenced VirtualLog and Loglet
// abstractions together with the Phase 0 single-owner PartitionHost.
package virtuallog

import (
	"context"
	"errors"
	"time"

	"treedb.dev/replication"
)

// Tier identifies the durability backend tier of a Loglet epoch.
type Tier string

const (
	// TierHotSafekeeper is the primary 3-AZ OLTP tier backed by disaggregated
	// WAL-only go.etcd.io/raft/v3 Safekeeper nodes.
	TierHotSafekeeper Tier = "hot-safekeeper"

	// TierColdS3CAS is the serverless / cold-tenant tier backed by conditional
	// object-store CAS WAL segments and manifests.
	TierColdS3CAS Tier = "cold-s3cas"
)

// Role identifies whether a PartitionHost is a writable primary or a read-only
// streaming follower / warm standby.
type Role string

const (
	// RolePrimary is a writable PartitionHost that proposes commands to the
	// active Loglet and exports snapshots.
	RolePrimary Role = "primary"

	// RoleFollower is a read-only warm standby / read replica that tails the
	// active Loglet and serves local reads.
	RoleFollower Role = "follower"
)

// ReadConsistency selects the freshness and linearizability guarantee for
// PartitionHost.Read calls.
type ReadConsistency int

const (
	// ReadEventual reads immediately against the host's local TreeDB state
	// without waiting for remote WAL catch-up.
	ReadEventual ReadConsistency = iota

	// ReadSession ensures local state has caught up to at least
	// (ReadOptions.MinEpoch, ReadOptions.MinIndex) before executing the read.
	ReadSession

	// ReadLinearizable queries the active Loglet's authoritative committed
	// watermark (linearizable ReadIndex on Safekeeper or authoritative manifest
	// read on S3 CAS) and catches local state up to at least that watermark
	// before executing the read.
	ReadLinearizable

	// ReadBoundedStaleness serves local follower reads in <1ms with zero leader
	// ReadIndex RPCs whenever the host's locally applied SafeTime frontier
	// satisfies SafeTime >= Now - MaxStaleness (and AppliedIndex >=
	// RequiredApplyIndex). If local SafeTime lags behind the requested freshness
	// bound, PartitionHost.Read waits briefly for catch-up or falls back to
	// ReadLinearizable (failing closed instead of serving stale data).
	ReadBoundedStaleness
)

// String returns a human-readable name for the ReadConsistency level.
func (c ReadConsistency) String() string {
	switch c {
	case ReadEventual:
		return "eventual"
	case ReadSession:
		return "session"
	case ReadLinearizable:
		return "linearizable"
	case ReadBoundedStaleness:
		return "bounded_staleness"
	default:
		return "unknown"
	}
}

// ReadOptions configures consistency bounds for PartitionHost.Read.
type ReadOptions struct {
	Consistency ReadConsistency
	MinEpoch    uint64
	MinIndex    uint64
	// MaxStaleness bounds maximum staleness for ReadBoundedStaleness.
	MaxStaleness time.Duration
	// AsOfUnixNano optionally specifies an explicit historical closed timestamp
	// target for ReadBoundedStaleness; when > 0, local SafeTime must satisfy
	// SafeTimeUnixNano >= AsOfUnixNano.
	AsOfUnixNano int64
}

// SafeTimeFrontier describes the consensus-closed timestamp frontier reported
// by a Loglet implementing SafeTimeProvider. It guarantees that no future
// proposal on the quorum will commit at a wall timestamp <= ClosedTimestampUnixNano
// and that all mutations with timestamp <= ClosedTimestampUnixNano are contained
// within log indices <= RequiredApplyIndex.
type SafeTimeFrontier struct {
	Epoch                   uint64
	Term                    uint64
	ClosedTimestampUnixNano int64
	RequiredApplyIndex      uint64
}

// SafeTimeProvider is an optional consensus-agnostic interface implemented by
// Loglets (such as loglet/safekeeper) that broadcast quorum-acked closed
// timestamps for lock-free bounded-staleness follower reads.
type SafeTimeProvider interface {
	SafeTimeFrontier() SafeTimeFrontier
}

var (
	// ErrFenced indicates that the caller or Loglet has been fenced out by a
	// newer epoch or competing owner (for example via CAS ETag conflict).
	ErrFenced = errors.New("virtuallog: fenced by newer epoch or competing owner")

	// ErrEpochSealed indicates that writes are rejected because the epoch has
	// been sealed (e.g., during or after an epoch handoff).
	ErrEpochSealed = errors.New("virtuallog: epoch is sealed")

	// ErrStaleEpoch indicates that an operation targeted an epoch strictly older
	// than the active epoch.
	ErrStaleEpoch = errors.New("virtuallog: stale epoch")

	// ErrClosed indicates that the VirtualLog, Loglet, or PartitionHost is closed.
	ErrClosed = errors.New("virtuallog: closed")

	// ErrNoActiveLoglet indicates that no active Loglet is currently attached.
	ErrNoActiveLoglet = errors.New("virtuallog: no active loglet")

	// ErrInvalidConfig indicates invalid constructor or configuration arguments.
	ErrInvalidConfig = errors.New("virtuallog: invalid configuration")

	// ErrInvalidTierTransition indicates an invalid Promote or Demote tier
	// transition (e.g., calling Promote when already on TierHotSafekeeper).
	ErrInvalidTierTransition = errors.New("virtuallog: invalid tier transition")

	// ErrReadOnlyReplica indicates that a write or primary-only lifecycle
	// operation was attempted on a RoleFollower PartitionHost.
	ErrReadOnlyReplica = errors.New("virtuallog: host is a read-only replica")

	// ErrWALPruned indicates that a required WAL segment has been pruned and
	// snapshot-based catch-up is required before resuming WAL replay.
	ErrWALPruned = errors.New("virtuallog: required WAL segment pruned; snapshot catch-up required")
)

// EpochDescriptor records immutable and lifecycle metadata for a single
// partition epoch.
type EpochDescriptor struct {
	PartitionID  string `json:"partition_id"`
	Epoch        uint64 `json:"epoch"`
	Tier         Tier   `json:"tier"`
	StartIndex   uint64 `json:"start_index"`
	Sealed       bool   `json:"sealed"`
	SealedIndex  uint64 `json:"sealed_index"`
	ManifestETag string `json:"manifest_etag,omitempty"`
	OwnerID      string `json:"owner_id,omitempty"`
}

// Record represents a single committed command record stored in a Loglet.
type Record struct {
	Watermark      replication.Watermark
	IdempotencyKey string
	Payload        []byte
	RawEnvelope    []byte
}

// AppendResult summarizes the committed and applied outcome of a Propose call.
type AppendResult struct {
	Watermark replication.Watermark
	Response  []byte
	Duplicate bool
}

// Loglet is the narrow, consensus-agnostic durable log interface implemented
// by both the Hot Safekeeper tier (loglet/safekeeper) and the Cold S3 CAS tier
// (loglet/s3cas).
type Loglet interface {
	Tier() Tier
	Epoch() uint64
	Append(ctx context.Context, env replication.CommandEnvelope) (replication.Watermark, error)
	ReadRange(ctx context.Context, fromIndex uint64, limit int) ([]Record, error)
	Seal(ctx context.Context) (lastIndex uint64, err error)
	Watermark(ctx context.Context) (replication.Watermark, error)
	Close() error
}

// LinearizableWatermarkReader is an optional Loglet capability required for
// PartitionHost.Read with ReadLinearizable. Unlike Watermark, which may return
// the frozen watermark of a sealed or superseded epoch for draining,
// LinearizableWatermark MUST verify with the authoritative epoch fence that
// the epoch is still active and unsealed, failing closed with ErrEpochSealed
// or ErrFenced otherwise.
type LinearizableWatermarkReader interface {
	LinearizableWatermark(ctx context.Context) (replication.Watermark, error)
}

// PartitionIDProvider is an optional interface implemented by Loglets that
// expose their configured partition ID for upfront validation during host
// mount and epoch transitions (before sealing or mutating host state).
type PartitionIDProvider interface {
	PartitionID() string
}

// ReadOnlyProvider is an optional interface implemented by Loglets that can
// report whether the handle was opened read-only. PromoteToPrimary checks this
// upfront before sealing the old epoch so promoting onto a read-only successor
// fails closed without mutating the old epoch.
type ReadOnlyProvider interface {
	IsReadOnly() bool
}

// WriteEligibleProvider is an optional interface implemented by Loglets that
// can report whether this specific handle is eligible to accept primary writes
// (not read-only, not closed, not sealed, and not locally fenced). Promotion
// checks this alongside LinearizableWatermark so a locally fenced handle on an
// active epoch is rejected before publishing RolePrimary.
type WriteEligibleProvider interface {
	IsWriteEligible() bool
}

// LogletFactory constructs the Loglet for nextEpoch during an epoch handoff.
type LogletFactory func(ctx context.Context, nextEpoch uint64) (Loglet, error)

// SnapshotCutFunc drains any remaining committed tail records from sealedLoglet
// up to sealedWM and exports a CAS-fenced snapshot cut, returning the newly
// published manifest ETag.
type SnapshotCutFunc func(ctx context.Context, sealedLoglet Loglet, sealedWM replication.Watermark) (newETag string, err error)

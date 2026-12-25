package virtuallog

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"treedb.dev/replication"
)

// ErrNotLeader indicates that a write or primary-only operation reached a
// PartitionHost that has stepped down or handed off primary leadership to
// another node.
var ErrNotLeader = errors.New("virtuallog: not leader")

// NotLeaderError wraps ErrNotLeader (and ErrReadOnlyReplica for backward
// compatibility with read-only follower forwarding) together with an optional
// LeaderHint / LeaderNodeID pointing callers and gateways directly to the new
// primary/leader.
type NotLeaderError struct {
	PartitionID  string
	LeaderHint   string
	LeaderNodeID uint64
}

func (e *NotLeaderError) Error() string {
	if e == nil {
		return ErrNotLeader.Error()
	}
	var b strings.Builder
	b.WriteString("virtuallog: not leader")
	if e.PartitionID != "" {
		fmt.Fprintf(&b, " for partition %q", e.PartitionID)
	}
	if e.LeaderHint != "" {
		fmt.Fprintf(&b, " (leader_hint=%s)", e.LeaderHint)
	}
	if e.LeaderNodeID != 0 {
		fmt.Fprintf(&b, " (leader_node_id=%d)", e.LeaderNodeID)
	}
	return b.String()
}

// Unwrap allows errors.Is(err, ErrNotLeader) and errors.Is(err, ErrReadOnlyReplica)
// to both match a stepped-down PartitionHost error seamlessly.
func (e *NotLeaderError) Unwrap() []error {
	return []error{ErrNotLeader, ErrReadOnlyReplica}
}

// LeaderTransferrer is an optional consensus-agnostic capability implemented
// by Loglets (such as loglet/safekeeper) that support proactive leadership
// transfer to a specific voting member without waiting for an election timeout.
type LeaderTransferrer interface {
	TransferLeader(ctx context.Context, targetNodeID uint64) error
}

// HandOffOptions configures a graceful primary handoff on PartitionHost.
type HandOffOptions struct {
	// TargetNodeID, when non-zero, transfers underlying Loglet consensus
	// leadership to targetNodeID via LeaderTransferrer before releasing
	// write ownership.
	TargetNodeID uint64

	// LeaderHint is an optional routing hint (e.g., target primary HTTP URL or
	// node ID) embedded in NotLeaderError once this host steps down.
	LeaderHint string

	// VerifyCatchUp, when non-nil, is invoked strictly outside opMu/dbMu after
	// pausing new proposals and draining all in-flight appends to appliedWM.
	// Returning a non-nil error aborts the handoff cleanly so this host resumes
	// serving writes as RolePrimary.
	VerifyCatchUp func(ctx context.Context, appliedWM replication.Watermark) error

	// StepDownToFollower, when true, demotes this PartitionHost from
	// RolePrimary to RoleFollower (recording LeaderHint / TargetNodeID) once
	// catch-up verification and optional leadership transfer succeed.
	StepDownToFollower bool

	// StartTailingAfterStepDown, when true alongside StepDownToFollower, starts
	// background follower tailing after stepping down.
	StartTailingAfterStepDown bool
}

// HandOffResult summarizes a completed graceful primary handoff.
type HandOffResult struct {
	PartitionID  string                `json:"partition_id"`
	Epoch        uint64                `json:"epoch"`
	DrainedWM    replication.Watermark `json:"drained_watermark"`
	TargetNodeID uint64                `json:"target_node_id,omitempty"`
	LeaderHint   string                `json:"leader_hint,omitempty"`
	SteppedDown  bool                  `json:"stepped_down"`
}

// notPrimaryErrorLocked returns a *NotLeaderError when this host stepped down
// via HandOffPrimary, or ErrReadOnlyReplica for normal warm-standby replicas.
// Caller MUST hold h.opMu.
func (h *PartitionHost) notPrimaryErrorLocked() error {
	if h.steppedDown {
		return &NotLeaderError{
			PartitionID:  h.partitionID,
			LeaderHint:   h.leaderHint,
			LeaderNodeID: h.leaderNodeID,
		}
	}
	return ErrReadOnlyReplica
}

// LeaderHint returns the last recorded leader hint and leader node ID set by
// HandOffPrimary (or empty / 0 when this host is primary or has no hint).
func (h *PartitionHost) LeaderHint() (hint string, nodeID uint64) {
	h.opMu.Lock()
	hint = h.leaderHint
	nodeID = h.leaderNodeID
	h.opMu.Unlock()
	return hint, nodeID
}

// TransferLeadership pauses new Propose calls, drains all in-flight appends
// under the strict lock hierarchy (transitionMu -> appendMu, strictly outside
// applyMu / opMu / dbMu), and transfers underlying Loglet leadership to
// targetNodeID via the consensus-agnostic LeaderTransferrer interface.
func (h *PartitionHost) TransferLeadership(ctx context.Context, targetNodeID uint64) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if targetNodeID == 0 {
		return fmt.Errorf("%w: target_node_id must be >= 1", ErrInvalidConfig)
	}

	h.transitionMu.Lock()
	defer h.transitionMu.Unlock()

	h.appendMu.Lock()
	defer h.appendMu.Unlock()

	h.opMu.Lock()
	if h.closed {
		h.opMu.Unlock()
		return ErrClosed
	}
	if h.vlog == nil {
		h.opMu.Unlock()
		return ErrNoActiveLoglet
	}
	activeLoglet := h.vlog.ActiveLoglet()
	h.opMu.Unlock()

	if activeLoglet == nil {
		return ErrNoActiveLoglet
	}
	lt, ok := activeLoglet.(LeaderTransferrer)
	if !ok {
		return fmt.Errorf("%w: active loglet does not implement LeaderTransferrer", errors.ErrUnsupported)
	}

	// Execute leadership transfer strictly outside applyMu, opMu, and dbMu so
	// concurrent local reads never block on network RPCs.
	return lt.TransferLeader(ctx, targetNodeID)
}

// HandOffPrimary coordinates a zero-drop graceful primary handoff while
// preserving the strict PartitionHost lock hierarchy:
//
//	transitionMu -> tailMu -> appendMu -> applyMu -> opMu -> dbMu
//
// Steps performed:
//  1. Acquire transitionMu and appendMu.Lock() to pause new Propose calls and
//     drain every in-flight Propose (both Loglet.Append and local StateApplier
//     commit complete before appendMu.Lock() returns).
//  2. Capture the exact drained appliedWM and active Loglet under a brief opMu
//     hold, then release opMu before any network/catch-up RPC.
//  3. If opts.TargetNodeID != 0, invoke LeaderTransferrer.TransferLeader(ctx,
//     opts.TargetNodeID) strictly outside opMu/dbMu.
//  4. If opts.VerifyCatchUp != nil, invoke opts.VerifyCatchUp(ctx, drainedWM)
//     strictly outside opMu/dbMu so the target standby is proven caught up to
//     the exact drained watermark (and optionally promoted) before releasing
//     primary ownership.
//  5. If opts.StepDownToFollower is true, transition this host to RoleFollower
//     and record LeaderHint / TargetNodeID so subsequent Propose calls fail
//     closed immediately with *NotLeaderError (wrapping ErrNotLeader).
func (h *PartitionHost) HandOffPrimary(ctx context.Context, opts HandOffOptions) (HandOffResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return HandOffResult{}, err
	}

	h.transitionMu.Lock()
	defer h.transitionMu.Unlock()

	h.appendMu.Lock()
	appendLocked := true
	unlockAppend := func() {
		if appendLocked {
			h.appendMu.Unlock()
			appendLocked = false
		}
	}
	defer unlockAppend()

	h.opMu.Lock()
	if h.closed {
		h.opMu.Unlock()
		return HandOffResult{}, ErrClosed
	}
	if h.role != RolePrimary {
		err := h.notPrimaryErrorLocked()
		h.opMu.Unlock()
		return HandOffResult{}, err
	}
	if h.vlog == nil {
		h.opMu.Unlock()
		return HandOffResult{}, ErrNoActiveLoglet
	}
	activeLoglet := h.vlog.ActiveLoglet()
	epoch := h.vlog.Epoch()
	drainedWM := h.appliedWM
	hasApplied := h.hasAppliedWM
	partID := h.partitionID
	h.opMu.Unlock()

	if activeLoglet == nil {
		return HandOffResult{}, ErrNoActiveLoglet
	}
	if !hasApplied {
		wm, err := h.Watermark()
		if err != nil {
			return HandOffResult{}, err
		}
		drainedWM = wm
	}

	if opts.TargetNodeID != 0 {
		lt, ok := activeLoglet.(LeaderTransferrer)
		if !ok {
			return HandOffResult{}, fmt.Errorf("%w: active loglet does not implement LeaderTransferrer", errors.ErrUnsupported)
		}
		if err := lt.TransferLeader(ctx, opts.TargetNodeID); err != nil {
			return HandOffResult{}, err
		}
	}

	if opts.VerifyCatchUp != nil {
		if err := opts.VerifyCatchUp(ctx, drainedWM); err != nil {
			return HandOffResult{}, err
		}
	}

	trimmedHint := strings.TrimSpace(opts.LeaderHint)
	steppedDown := false
	if opts.StepDownToFollower {
		h.opMu.Lock()
		if h.closed {
			h.opMu.Unlock()
			return HandOffResult{}, ErrClosed
		}
		h.role = RoleFollower
		h.roleCode.Store(roleToCode(RoleFollower))
		h.steppedDown = true
		h.leaderHint = trimmedHint
		h.leaderNodeID = opts.TargetNodeID
		h.opMu.Unlock()
		steppedDown = true
	}

	// Release appendMu BEFORE optionally starting background tailing so
	// startTailingLocked (which acquires tailMu) strictly obeys
	// transitionMu -> tailMu -> appendMu lock ordering!
	unlockAppend()

	if steppedDown && opts.StartTailingAfterStepDown {
		_ = h.startTailingLocked()
	}

	return HandOffResult{
		PartitionID:  partID,
		Epoch:        epoch,
		DrainedWM:    drainedWM,
		TargetNodeID: opts.TargetNodeID,
		LeaderHint:   trimmedHint,
		SteppedDown:  steppedDown,
	}, nil
}

package controlplane

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	treedb "treedb.dev"
	"treedb.dev/objstore"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/virtuallog"
)

const (
	defaultFollowEpochRetries = 3
	defaultFollowRetryBackoff = 10 * time.Millisecond
)

// HotLogletOpener constructs a Hot-tier Loglet (e.g., safekeeper.Loglet) for
// (partID, epoch, safekeeperIDs).
type HotLogletOpener func(ctx context.Context, partID string, epoch uint64, safekeeperIDs []string) (virtuallog.Loglet, error)

// ColdLogletOpener constructs a Cold-tier Loglet (e.g., s3cas.Loglet) for
// (partID, epoch, ownerID, backend, prefix).
type ColdLogletOpener func(ctx context.Context, partID string, epoch uint64, ownerID string, backend objstore.Backend, prefix string) (virtuallog.Loglet, error)

// SafekeeperVoterChanger is an optional interface implemented by consensus
// Loglets that support live Safekeeper quorum reconfiguration.
type SafekeeperVoterChanger interface {
	AddVoter(ctx context.Context, nodeID string, addr string) error
	RemoveNode(ctx context.Context, nodeID string) error
}

// SafekeeperMembershipChanger performs live Safekeeper quorum membership
// replacement (adding newNodeID and removing oldNodeID) for a mounted
// partition.
type SafekeeperMembershipChanger interface {
	ReplaceSafekeeper(ctx context.Context, part *PartitionDescriptor, activeLoglet virtuallog.Loglet, oldNodeID, newNodeID string) error
}

// SafekeeperMembershipChangerFunc adapts a function to
// SafekeeperMembershipChanger.
type SafekeeperMembershipChangerFunc func(ctx context.Context, part *PartitionDescriptor, activeLoglet virtuallog.Loglet, oldNodeID, newNodeID string) error

// ReplaceSafekeeper invokes f.
func (f SafekeeperMembershipChangerFunc) ReplaceSafekeeper(
	ctx context.Context,
	part *PartitionDescriptor,
	activeLoglet virtuallog.Loglet,
	oldNodeID, newNodeID string,
) error {
	return f(ctx, part, activeLoglet, oldNodeID, newNodeID)
}

// LocalVirtualLogExecutorConfig configures a LocalVirtualLogExecutor that
// drives real virtuallog.PartitionHost primaries and warm standby replicas in
// response to Control Plane failover and Hot<->Cold tier migrations.
type LocalVirtualLogExecutorConfig struct {
	BaseDir                string
	Backend                objstore.Backend
	Prefix                 string
	ApplyFunc              replication.ApplyFunc
	ApplyFuncFactory       func(db *treedb.DB) replication.ApplyFunc
	ApplierOpts            replication.Options
	DBOptions              *treedb.Options
	ReplicaPoll            time.Duration
	OpenHotLoglet          HotLogletOpener
	OpenColdLoglet         ColdLogletOpener
	SafekeeperChanger      SafekeeperMembershipChanger
	SafekeeperAddrResolver func(nodeID string) string
	// World optionally supplies a go-dst-kit simulation World for timers and
	// probe timeouts. Nil defaults to dst.Or(nil) (standard library in
	// production, active simulated World under dsttest).
	World *dst.World
}

type localPartitionRuntime struct {
	partID                        string
	primaryNodeID                 string
	primary                       *virtuallog.PartitionHost
	primaryDir                    string
	replicas                      map[string]*virtuallog.PartitionHost
	replicaDirs                   map[string]string
	activeLoglet                  virtuallog.Loglet
	safekeeperIDs                 []string
	epoch                         uint64
	tier                          Tier
	pendingReplay                 bool
	addedSafekeeperVoters         map[string]bool
	completedSafekeeperMigrations map[string]bool
	lastMigrationID               string
	lastMigrationAttempt          uint64
	lastMigrationVersion          uint64
	pendingCutEpoch               uint64
	pendingRetireLoglet           virtuallog.Loglet
	pendingNextLoglet             virtuallog.Loglet
	pendingNextEpoch              uint64
	pendingNextPrimary            string
	lastPromoteEpoch              uint64
	lastPromotePrimary            string
	lastDroppedReplicas           []string
}

func checkAndRecordMigrationAttemptLocked(rt *localPartitionRuntime, part *PartitionDescriptor) error {
	if rt == nil || part == nil {
		return nil
	}
	if part.Version > 0 && part.Version < rt.lastMigrationVersion {
		return fmt.Errorf("%w: stale migration version %d < %d for partition %q", ErrConflict, part.Version, rt.lastMigrationVersion, rt.partID)
	}
	if part.MigrationID != "" && part.MigrationAttempt > 0 {
		if rt.lastMigrationID == part.MigrationID && part.MigrationAttempt < rt.lastMigrationAttempt {
			return fmt.Errorf("%w: stale migration attempt %d < %d for migration %q", ErrConflict, part.MigrationAttempt, rt.lastMigrationAttempt, part.MigrationID)
		}
		rt.lastMigrationID = part.MigrationID
		rt.lastMigrationAttempt = part.MigrationAttempt
	}
	if part.Version > rt.lastMigrationVersion {
		rt.lastMigrationVersion = part.Version
	}
	return nil
}

// LocalVirtualLogExecutor is a reusable in-process ClusterExecutor backed by
// real virtuallog.PartitionHost instances and pluggable Hot/Cold Loglet
// factories (such as loglet/safekeeper and loglet/s3cas).
type LocalVirtualLogExecutor struct {
	cfg      LocalVirtualLogExecutorConfig
	baseDir  string
	world    *dst.World
	mountSeq atomic.Uint64

	mu         dst.Mutex
	closed     bool
	closeEpoch uint64
	parts      map[string]*localPartitionRuntime
	mounting   map[string]bool
}

var (
	_ ClusterExecutor      = (*LocalVirtualLogExecutor)(nil)
	_ ReplicaAwarePromoter = (*LocalVirtualLogExecutor)(nil)
)

// NewLocalVirtualLogExecutor validates cfg and creates a LocalVirtualLogExecutor.
func NewLocalVirtualLogExecutor(cfg LocalVirtualLogExecutorConfig) (*LocalVirtualLogExecutor, error) {
	if strings.TrimSpace(cfg.BaseDir) == "" {
		return nil, fmt.Errorf("%w: base_dir is empty", ErrInvalidArgument)
	}
	if cfg.Backend == nil {
		return nil, fmt.Errorf("%w: objstore backend is nil", ErrInvalidArgument)
	}
	if cfg.ReplicaPoll <= 0 {
		cfg.ReplicaPoll = 10 * time.Millisecond
	}
	return &LocalVirtualLogExecutor{
		cfg:      cfg,
		baseDir:  filepath.Clean(cfg.BaseDir),
		world:    dst.Or(cfg.World),
		parts:    make(map[string]*localPartitionRuntime),
		mounting: make(map[string]bool),
	}, nil
}

func (e *LocalVirtualLogExecutor) partitionPrefix(partID string) string {
	return joinStateKey(e.cfg.Prefix, partID)
}

func (e *LocalVirtualLogExecutor) nextMountDir(partID, nodeID string) (string, error) {
	if err := validateSafeID("partition_id", partID); err != nil {
		return "", err
	}
	if err := validateSafeID("node_id", nodeID); err != nil {
		return "", err
	}
	seq := e.mountSeq.Add(1)
	candidate := filepath.Clean(filepath.Join(e.baseDir, partID, fmt.Sprintf("%s-m%d", nodeID, seq)))
	rel, err := filepath.Rel(e.baseDir, candidate)
	if err != nil || rel == "." || rel == ".." ||
		strings.HasPrefix(rel, ".."+string(filepath.Separator)) ||
		filepath.IsAbs(rel) {
		return "", fmt.Errorf("%w: mount directory %q escapes base_dir %q", ErrInvalidArgument, candidate, e.baseDir)
	}
	return candidate, nil
}

func (e *LocalVirtualLogExecutor) reclaimMountDir(dir string) {
	if dir == "" || e.baseDir == "" {
		return
	}
	cleanDir := filepath.Clean(dir)
	rel, err := filepath.Rel(e.baseDir, cleanDir)
	if err != nil || rel == "." || rel == ".." ||
		strings.HasPrefix(rel, ".."+string(filepath.Separator)) ||
		filepath.IsAbs(rel) {
		return
	}
	_ = os.RemoveAll(cleanDir)
}

func (e *LocalVirtualLogExecutor) openLogletForTier(
	ctx context.Context,
	partID string,
	tier Tier,
	epoch uint64,
	ownerID string,
	safekeeperIDs []string,
) (virtuallog.Loglet, error) {
	switch tier {
	case TierCold:
		if e.cfg.OpenColdLoglet == nil {
			return nil, fmt.Errorf("%w: OpenColdLoglet is nil", ErrInvalidArgument)
		}
		return e.cfg.OpenColdLoglet(ctx, partID, epoch, ownerID, e.cfg.Backend, e.partitionPrefix(partID))
	case TierHot, TierSelfHosted:
		if e.cfg.OpenHotLoglet == nil {
			return nil, fmt.Errorf("%w: OpenHotLoglet is nil", ErrInvalidArgument)
		}
		return e.cfg.OpenHotLoglet(ctx, partID, epoch, append([]string(nil), safekeeperIDs...))
	default:
		return nil, fmt.Errorf("%w: unsupported tier %q", ErrInvalidArgument, tier)
	}
}

// MountPartition mounts a newly created partition's primary PartitionHost and
// any initial warm standby replicas according to part.
func (e *LocalVirtualLogExecutor) MountPartition(ctx context.Context, part *PartitionDescriptor) (*virtuallog.PartitionHost, error) {
	if part == nil {
		return nil, fmt.Errorf("%w: partition descriptor is nil", ErrInvalidArgument)
	}
	if err := validateSafeID("partition_id", part.PartitionID); err != nil {
		return nil, err
	}
	if err := validateSafeID("node_id", part.PrimaryNodeID); err != nil {
		return nil, err
	}
	for _, repID := range part.ReplicaNodeIDs {
		if err := validateSafeID("node_id", repID); err != nil {
			return nil, err
		}
	}
	if ctx == nil {
		ctx = context.Background()
	}

	// Reserve PartitionID under e.mu before opening hosts so duplicate or
	// concurrent MountPartition calls fail closed with ErrConflict instead of
	// overwriting and leaking a live runtime.
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil, virtuallog.ErrClosed
	}
	if _, exists := e.parts[part.PartitionID]; exists || e.mounting[part.PartitionID] {
		e.mu.Unlock()
		return nil, fmt.Errorf("%w: partition %q is already mounted or mounting", ErrConflict, part.PartitionID)
	}
	closeEpoch := e.closeEpoch
	e.mounting[part.PartitionID] = true
	e.mu.Unlock()

	mounted := false
	defer func() {
		if !mounted {
			e.mu.Lock()
			delete(e.mounting, part.PartitionID)
			e.mu.Unlock()
		}
	}()

	primaryDir, err := e.nextMountDir(part.PartitionID, part.PrimaryNodeID)
	if err != nil {
		return nil, err
	}

	loglet, err := e.openLogletForTier(ctx, part.PartitionID, part.Tier, part.Epoch, part.PrimaryNodeID, part.SafekeeperNodeIDs)
	if err != nil {
		return nil, err
	}

	prefix := e.partitionPrefix(part.PartitionID)
	primary, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:      part.PartitionID,
		OwnerID:          part.PrimaryNodeID,
		DBDir:            primaryDir,
		Backend:          e.cfg.Backend,
		Prefix:           prefix,
		Loglet:           loglet,
		ApplyFunc:        e.cfg.ApplyFunc,
		ApplyFuncFactory: e.cfg.ApplyFuncFactory,
		ApplierOpts:      e.cfg.ApplierOpts,
		DBOptions:        e.cfg.DBOptions,
		World:            e.world,
	})
	if err != nil {
		_ = loglet.Close()
		e.reclaimMountDir(primaryDir)
		return nil, err
	}

	replicas := make(map[string]*virtuallog.PartitionHost, len(part.ReplicaNodeIDs))
	replicaDirs := make(map[string]string, len(part.ReplicaNodeIDs))
	for _, repID := range part.ReplicaNodeIDs {
		repDir, derr := e.nextMountDir(part.PartitionID, repID)
		if derr != nil {
			for id, h := range replicas {
				h.StopTailing()
				if cerr := h.CloseLocalOnly(); cerr == nil || errors.Is(cerr, virtuallog.ErrClosed) {
					e.reclaimMountDir(replicaDirs[id])
				}
			}
			if cerr := primary.Close(); cerr == nil || errors.Is(cerr, virtuallog.ErrClosed) {
				e.reclaimMountDir(primaryDir)
			}
			return nil, derr
		}
		repHost, rerr := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID:      part.PartitionID,
			OwnerID:          repID,
			DBDir:            repDir,
			Backend:          e.cfg.Backend,
			Prefix:           prefix,
			Loglet:           loglet,
			ApplyFunc:        e.cfg.ApplyFunc,
			ApplyFuncFactory: e.cfg.ApplyFuncFactory,
			ApplierOpts:      e.cfg.ApplierOpts,
			DBOptions:        e.cfg.DBOptions,
			World:            e.world,
		}, virtuallog.ReplicaOptions{
			PollInterval:     e.cfg.ReplicaPoll,
			AutoStartTailing: true,
		})
		if rerr != nil {
			e.reclaimMountDir(repDir)
			for id, h := range replicas {
				h.StopTailing()
				if cerr := h.CloseLocalOnly(); cerr == nil || errors.Is(cerr, virtuallog.ErrClosed) {
					e.reclaimMountDir(replicaDirs[id])
				}
			}
			if cerr := primary.Close(); cerr == nil || errors.Is(cerr, virtuallog.ErrClosed) {
				e.reclaimMountDir(primaryDir)
			}
			return nil, rerr
		}
		replicas[repID] = repHost
		replicaDirs[repID] = repDir
	}

	e.mu.Lock()
	delete(e.mounting, part.PartitionID)
	if e.closed || e.closeEpoch != closeEpoch {
		e.mu.Unlock()
		for id, h := range replicas {
			h.StopTailing()
			if cerr := h.CloseLocalOnly(); cerr == nil || errors.Is(cerr, virtuallog.ErrClosed) {
				e.reclaimMountDir(replicaDirs[id])
			}
		}
		if cerr := primary.Close(); cerr == nil || errors.Is(cerr, virtuallog.ErrClosed) {
			e.reclaimMountDir(primaryDir)
		}
		return nil, virtuallog.ErrClosed
	}
	e.parts[part.PartitionID] = &localPartitionRuntime{
		partID:        part.PartitionID,
		primaryNodeID: part.PrimaryNodeID,
		primary:       primary,
		primaryDir:    primaryDir,
		replicas:      replicas,
		replicaDirs:   replicaDirs,
		activeLoglet:  loglet,
		safekeeperIDs: append([]string(nil), part.SafekeeperNodeIDs...),
		epoch:         part.Epoch,
		tier:          part.Tier,
	}
	mounted = true
	e.mu.Unlock()
	return primary, nil
}

// PrimaryHost returns the currently mounted primary PartitionHost for partID.
func (e *LocalVirtualLogExecutor) PrimaryHost(partID string) (*virtuallog.PartitionHost, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	rt, ok := e.parts[partID]
	if !ok || rt.primary == nil {
		return nil, false
	}
	return rt.primary, true
}

// ReplicaHost returns the mounted warm standby PartitionHost for (partID, nodeID).
func (e *LocalVirtualLogExecutor) ReplicaHost(partID, nodeID string) (*virtuallog.PartitionHost, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	rt, ok := e.parts[partID]
	if !ok {
		return nil, false
	}
	h, exists := rt.replicas[nodeID]
	return h, exists
}

// DemoteToCold transitions a mounted Hot primary PartitionHost to TierCold
// (epoch nextEpoch) via PartitionHost.Demote.
//
// Pre-seal failures restore replica tailing and return a rollbackable error.
// Post-seal failures (where the Hot epoch was already sealed before snapshot
// export or Cold Loglet creation failed) return ErrIrreversibleTransition so
// the Controller retains PartitionMigrating for idempotent recovery.
func (e *LocalVirtualLogExecutor) DemoteToCold(ctx context.Context, part *PartitionDescriptor, nextEpoch uint64) error {
	if part == nil {
		return fmt.Errorf("%w: partition descriptor is nil", ErrInvalidArgument)
	}
	if err := validateSafeID("partition_id", part.PartitionID); err != nil {
		return err
	}
	if e.cfg.OpenColdLoglet == nil {
		return fmt.Errorf("%w: OpenColdLoglet is nil", ErrInvalidArgument)
	}

	e.mu.Lock()
	rt, ok := e.parts[part.PartitionID]
	if !ok || rt.primary == nil {
		e.mu.Unlock()
		return fmt.Errorf("%w: partition %q not mounted", ErrNotFound, part.PartitionID)
	}
	if err := checkAndRecordMigrationAttemptLocked(rt, part); err != nil {
		e.mu.Unlock()
		return err
	}
	primary := rt.primary
	oldLoglet := rt.activeLoglet
	pendingReplay := rt.pendingReplay
	var reps []*virtuallog.PartitionHost
	for _, r := range rt.replicas {
		reps = append(reps, r)
	}
	e.mu.Unlock()

	// Idempotent recovery path: if primary already transitioned to nextEpoch on
	// TierCold, reconcile runtime state and finish any pending post-handoff replay
	// BEFORE returning success.
	if vl := primary.VirtualLog(); vl != nil && vl.Epoch() >= nextEpoch && vl.Tier() == virtuallog.TierColdS3CAS {
		liveLoglet := vl.ActiveLoglet()
		e.mu.Lock()
		if cur, exists := e.parts[part.PartitionID]; exists {
			if liveLoglet != nil {
				cur.activeLoglet = liveLoglet
			}
			cur.safekeeperIDs = nil
			cur.epoch = vl.Epoch()
			cur.tier = TierCold
		}
		e.mu.Unlock()
		if pendingReplay {
			if _, serr := primary.SyncOnce(ctx); serr != nil {
				return WrapIrreversible(fmt.Errorf("controlplane: finish post-demote replay for epoch %d: %w", vl.Epoch(), serr))
			}
			e.mu.Lock()
			if cur, exists := e.parts[part.PartitionID]; exists {
				cur.pendingReplay = false
			}
			e.mu.Unlock()
		}
		return nil
	}

	for _, r := range reps {
		r.StopTailing()
	}

	prefix := e.partitionPrefix(part.PartitionID)
	var createdNext virtuallog.Loglet
	desc, err := primary.Demote(ctx, func(fctx context.Context, ep uint64) (virtuallog.Loglet, error) {
		if ep != nextEpoch {
			return nil, fmt.Errorf("%w: expected nextEpoch %d, got %d", ErrInvalidArgument, nextEpoch, ep)
		}
		next, oerr := e.cfg.OpenColdLoglet(fctx, part.PartitionID, ep, part.PrimaryNodeID, e.cfg.Backend, prefix)
		if oerr == nil {
			createdNext = next
		}
		return next, oerr
	})
	if err != nil {
		vl := primary.VirtualLog()
		if vl != nil && vl.Epoch() >= nextEpoch && vl.Tier() == virtuallog.TierColdS3CAS {
			liveLoglet := vl.ActiveLoglet()
			if liveLoglet == nil {
				liveLoglet = createdNext
			}
			e.mu.Lock()
			if cur, exists := e.parts[part.PartitionID]; exists {
				if liveLoglet != nil {
					cur.activeLoglet = liveLoglet
				}
				cur.safekeeperIDs = nil
				cur.epoch = vl.Epoch()
				cur.tier = TierCold
				cur.pendingReplay = true
			}
			e.mu.Unlock()
			return WrapIrreversible(err)
		}
		if (vl != nil && (vl.Descriptor().Sealed || vl.Epoch() >= nextEpoch)) || isLogletSealedOrFenced(ctx, e.world, oldLoglet) {
			return WrapIrreversible(err)
		}
		// Pre-fence failure: old epoch is still active, restore standby tailing.
		for _, r := range reps {
			_ = r.StartTailing()
		}
		return err
	}
	if desc.Epoch != nextEpoch || desc.Tier != virtuallog.TierColdS3CAS {
		return WrapIrreversible(fmt.Errorf("controlplane: unexpected demote descriptor: %+v", desc))
	}

	e.mu.Lock()
	if cur, exists := e.parts[part.PartitionID]; exists {
		cur.activeLoglet = primary.VirtualLog().ActiveLoglet()
		cur.safekeeperIDs = nil
		cur.epoch = desc.Epoch
		cur.tier = TierCold
		cur.pendingReplay = false
	}
	e.mu.Unlock()
	return nil
}

// PromoteToHot transitions a mounted Cold primary PartitionHost to TierHot
// (epoch nextEpoch) via PartitionHost.Promote.
//
// Post-seal failures wrap the error with ErrIrreversibleTransition so the
// Controller preserves PartitionMigrating for idempotent recovery.
func (e *LocalVirtualLogExecutor) PromoteToHot(ctx context.Context, part *PartitionDescriptor, safekeeperIDs []string, nextEpoch uint64) error {
	if part == nil {
		return fmt.Errorf("%w: partition descriptor is nil", ErrInvalidArgument)
	}
	if err := validateSafeID("partition_id", part.PartitionID); err != nil {
		return err
	}
	if e.cfg.OpenHotLoglet == nil {
		return fmt.Errorf("%w: OpenHotLoglet is nil", ErrInvalidArgument)
	}

	e.mu.Lock()
	rt, ok := e.parts[part.PartitionID]
	if !ok || rt.primary == nil {
		e.mu.Unlock()
		return fmt.Errorf("%w: partition %q not mounted", ErrNotFound, part.PartitionID)
	}
	if err := checkAndRecordMigrationAttemptLocked(rt, part); err != nil {
		e.mu.Unlock()
		return err
	}
	primary := rt.primary
	oldLoglet := rt.activeLoglet
	pendingReplay := rt.pendingReplay
	e.mu.Unlock()

	// Idempotent recovery path: reconcile runtime state onto the live successor
	// loglet and complete any pending post-handoff replay BEFORE returning nil so
	// subsequent AddReplica calls attach to the live Hot Loglet.
	if vl := primary.VirtualLog(); vl != nil && vl.Epoch() >= nextEpoch && vl.Tier() == virtuallog.TierHotSafekeeper {
		liveLoglet := vl.ActiveLoglet()
		e.mu.Lock()
		if cur, exists := e.parts[part.PartitionID]; exists {
			if liveLoglet != nil {
				cur.activeLoglet = liveLoglet
			}
			cur.safekeeperIDs = append([]string(nil), safekeeperIDs...)
			cur.epoch = vl.Epoch()
			cur.tier = TierHot
		}
		e.mu.Unlock()
		if pendingReplay {
			if _, serr := primary.SyncOnce(ctx); serr != nil {
				return WrapIrreversible(fmt.Errorf("controlplane: finish post-promote replay for epoch %d: %w", vl.Epoch(), serr))
			}
			e.mu.Lock()
			if cur, exists := e.parts[part.PartitionID]; exists {
				cur.pendingReplay = false
			}
			e.mu.Unlock()
		}
		return nil
	}

	var createdNext virtuallog.Loglet
	desc, err := primary.Promote(ctx, func(fctx context.Context, ep uint64) (virtuallog.Loglet, error) {
		if ep != nextEpoch {
			return nil, fmt.Errorf("%w: expected nextEpoch %d, got %d", ErrInvalidArgument, nextEpoch, ep)
		}
		next, oerr := e.cfg.OpenHotLoglet(fctx, part.PartitionID, ep, append([]string(nil), safekeeperIDs...))
		if oerr == nil {
			createdNext = next
		}
		return next, oerr
	})
	if err != nil {
		vl := primary.VirtualLog()
		if vl != nil && vl.Epoch() >= nextEpoch && vl.Tier() == virtuallog.TierHotSafekeeper {
			liveLoglet := vl.ActiveLoglet()
			if liveLoglet == nil {
				liveLoglet = createdNext
			}
			e.mu.Lock()
			if cur, exists := e.parts[part.PartitionID]; exists {
				if liveLoglet != nil {
					cur.activeLoglet = liveLoglet
				}
				cur.safekeeperIDs = append([]string(nil), safekeeperIDs...)
				cur.epoch = vl.Epoch()
				cur.tier = TierHot
				cur.pendingReplay = true
			}
			e.mu.Unlock()
			return WrapIrreversible(err)
		}
		if (vl != nil && (vl.Descriptor().Sealed || vl.Epoch() >= nextEpoch)) || isLogletSealedOrFenced(ctx, e.world, oldLoglet) {
			return WrapIrreversible(err)
		}
		return err
	}
	if desc.Epoch != nextEpoch || desc.Tier != virtuallog.TierHotSafekeeper {
		return WrapIrreversible(fmt.Errorf("controlplane: unexpected promote descriptor: %+v", desc))
	}

	e.mu.Lock()
	if cur, exists := e.parts[part.PartitionID]; exists {
		cur.activeLoglet = primary.VirtualLog().ActiveLoglet()
		cur.safekeeperIDs = append([]string(nil), safekeeperIDs...)
		cur.epoch = desc.Epoch
		cur.tier = TierHot
		cur.pendingReplay = false
	}
	e.mu.Unlock()
	return nil
}

// PromoteReplica promotes an existing warm standby replica (or performs a
// lossless seal-drain-snapshot cold-mount failover on newPrimaryNodeID) onto
// nextEpoch.
func (e *LocalVirtualLogExecutor) PromoteReplica(ctx context.Context, part *PartitionDescriptor, newPrimaryNodeID string, nextEpoch uint64) error {
	_, err := e.PromoteReplicaWithReport(ctx, part, newPrimaryNodeID, nextEpoch)
	return err
}

// PromoteReplicaWithReport implements ReplicaAwarePromoter.
func (e *LocalVirtualLogExecutor) PromoteReplicaWithReport(
	ctx context.Context,
	part *PartitionDescriptor,
	newPrimaryNodeID string,
	nextEpoch uint64,
) (PromoteReplicaResult, error) {
	if part == nil {
		return PromoteReplicaResult{}, fmt.Errorf("%w: partition descriptor is nil", ErrInvalidArgument)
	}
	if err := validateSafeID("partition_id", part.PartitionID); err != nil {
		return PromoteReplicaResult{}, err
	}
	if err := validateSafeID("node_id", newPrimaryNodeID); err != nil {
		return PromoteReplicaResult{}, err
	}

	e.mu.Lock()
	rt, ok := e.parts[part.PartitionID]
	if !ok {
		e.mu.Unlock()
		return PromoteReplicaResult{}, fmt.Errorf("%w: partition %q not mounted", ErrNotFound, part.PartitionID)
	}
	if err := checkAndRecordMigrationAttemptLocked(rt, part); err != nil {
		e.mu.Unlock()
		return PromoteReplicaResult{}, err
	}
	if rt.primaryNodeID == newPrimaryNodeID && rt.primary != nil {
		if vl := rt.primary.VirtualLog(); vl != nil && vl.Epoch() >= nextEpoch {
			primary := rt.primary
			pendingCut := rt.pendingCutEpoch == nextEpoch
			pendingOld := rt.pendingRetireLoglet
			var cachedDropped []string
			if rt.lastPromoteEpoch == nextEpoch && rt.lastPromotePrimary == newPrimaryNodeID {
				cachedDropped = append([]string(nil), rt.lastDroppedReplicas...)
			}
			pendingFollowers := make(map[string]*virtuallog.PartitionHost)
			if pendingCut || pendingOld != nil {
				for nid, h := range rt.replicas {
					if h != nil {
						if fvl := h.VirtualLog(); fvl == nil || fvl.Epoch() < nextEpoch {
							pendingFollowers[nid] = h
						}
					}
				}
			}
			nextLoglet := vl.ActiveLoglet()
			e.mu.Unlock()

			// Finish any incomplete post-promote snapshot cut or follower
			// transition before retiring the predecessor Loglet.
			if pendingCut {
				if err := exportPostPromoteSnapshotCut(ctx, primary); err != nil {
					return PromoteReplicaResult{}, WrapIrreversible(err)
				}
			}
			var newlyDropped []string
			if len(pendingFollowers) > 0 && nextLoglet != nil {
				newlyDropped = e.transitionFollowers(ctx, part.PartitionID, pendingFollowers, nextLoglet)
			}
			if pendingOld != nil && pendingOld != nextLoglet {
				_ = pendingOld.Close()
			}

			e.mu.Lock()
			var dropped []string
			if cur, exists := e.parts[part.PartitionID]; exists {
				if pendingCut && cur.pendingCutEpoch == nextEpoch {
					cur.pendingCutEpoch = 0
				}
				if pendingOld != nil && cur.pendingRetireLoglet == pendingOld {
					cur.pendingRetireLoglet = nil
				}
				dropped = mergeDroppedReplicas(part.ReplicaNodeIDs, newPrimaryNodeID, cur.replicas, cachedDropped, newlyDropped)
				cur.lastPromoteEpoch = nextEpoch
				cur.lastPromotePrimary = newPrimaryNodeID
				cur.lastDroppedReplicas = append([]string(nil), dropped...)
			} else {
				dropped = mergeDroppedReplicas(part.ReplicaNodeIDs, newPrimaryNodeID, nil, cachedDropped, newlyDropped)
			}
			e.mu.Unlock()
			return PromoteReplicaResult{DroppedReplicaIDs: dropped}, nil
		}
	}
	oldPrimary := rt.primary
	oldPrimaryDir := rt.primaryDir
	oldLoglet := rt.activeLoglet
	targetRep := rt.replicas[newPrimaryNodeID]
	var reusedNextLoglet virtuallog.Loglet
	if rt.pendingNextLoglet != nil && rt.pendingNextEpoch == nextEpoch && rt.pendingNextPrimary == newPrimaryNodeID {
		reusedNextLoglet = rt.pendingNextLoglet
	}
	otherReps := make(map[string]*virtuallog.PartitionHost, len(rt.replicas))
	for nid, h := range rt.replicas {
		if nid != newPrimaryNodeID {
			otherReps[nid] = h
		}
	}
	skIDs := append([]string(nil), part.SafekeeperNodeIDs...)
	e.mu.Unlock()

	if targetRep != nil {
		var (
			nextLoglet virtuallog.Loglet
			err        error
		)
		if reusedNextLoglet != nil {
			nextLoglet = reusedNextLoglet
		} else {
			nextLoglet, err = e.openLogletForTier(ctx, part.PartitionID, part.Tier, nextEpoch, newPrimaryNodeID, skIDs)
			if err != nil {
				return PromoteReplicaResult{}, err
			}
		}

		// Warm standby promotion: PromoteToPrimary seals oldLoglet, drains tail,
		// refreshes manifest ETag fence, and switches onto nextLoglet.
		if err := targetRep.PromoteToPrimary(ctx, nextLoglet); err != nil {
			vl := targetRep.VirtualLog()
			adoptedNext := vl != nil && (vl.ActiveLoglet() == nextLoglet || vl.Epoch() >= nextEpoch)
			if adoptedNext {
				// targetRep already adopted nextLoglet (e.g., partialTransitionPromote);
				// preserve nextLoglet without closing it so retries reuse the exact
				// same successor handle!
				e.mu.Lock()
				if cur, exists := e.parts[part.PartitionID]; exists {
					cur.pendingNextLoglet = nextLoglet
					cur.pendingNextEpoch = nextEpoch
					cur.pendingNextPrimary = newPrimaryNodeID
				}
				e.mu.Unlock()
				return PromoteReplicaResult{}, WrapIrreversible(err)
			}
			if reusedNextLoglet != nil {
				e.mu.Lock()
				if cur, exists := e.parts[part.PartitionID]; exists && cur.pendingNextLoglet == reusedNextLoglet {
					cur.pendingNextLoglet = nil
					cur.pendingNextEpoch = 0
					cur.pendingNextPrimary = ""
				}
				e.mu.Unlock()
			}
			_ = nextLoglet.Close()
			if targetRep.Role() == virtuallog.RolePrimary || isLogletSealedOrFenced(ctx, e.world, oldLoglet) {
				return PromoteReplicaResult{}, WrapIrreversible(err)
			}
			return PromoteReplicaResult{}, err
		}
		if oldPrimary != nil {
			if cerr := oldPrimary.CloseLocalOnly(); cerr == nil || errors.Is(cerr, virtuallog.ErrClosed) {
				e.reclaimMountDir(oldPrimaryDir)
			}
		}

		// Record the promoted primary immediately while marking the post-promote
		// snapshot cut and oldLoglet retirement pending so an irreversible retry
		// resumes cleanly on this exact promoted host.
		e.mu.Lock()
		if cur, exists := e.parts[part.PartitionID]; exists {
			cur.primary = targetRep
			cur.primaryNodeID = newPrimaryNodeID
			cur.primaryDir = cur.replicaDirs[newPrimaryNodeID]
			delete(cur.replicas, newPrimaryNodeID)
			delete(cur.replicaDirs, newPrimaryNodeID)
			cur.activeLoglet = nextLoglet
			cur.pendingNextLoglet = nil
			cur.pendingNextEpoch = 0
			cur.pendingNextPrimary = ""
			cur.pendingCutEpoch = nextEpoch
			if oldLoglet != nil && oldLoglet != nextLoglet {
				cur.pendingRetireLoglet = oldLoglet
			}
		}
		e.mu.Unlock()

		// Publish a durable CAS-fenced snapshot cut covering all drained
		// predecessor-epoch writes BEFORE retiring oldLoglet so newly added
		// standbys cold-mounting from Backend receive the full predecessor state.
		if err := exportPostPromoteSnapshotCut(ctx, targetRep); err != nil {
			return PromoteReplicaResult{}, WrapIrreversible(err)
		}

		// Transition surviving followers while oldLoglet is STILL OPEN so each
		// follower can drain any sealed tail before oldLoglet is closed.
		dropped := e.transitionFollowers(ctx, part.PartitionID, otherReps, nextLoglet)
		if oldLoglet != nil && oldLoglet != nextLoglet {
			_ = oldLoglet.Close()
		}

		e.mu.Lock()
		if cur, exists := e.parts[part.PartitionID]; exists {
			cur.pendingCutEpoch = 0
			if cur.pendingRetireLoglet == oldLoglet {
				cur.pendingRetireLoglet = nil
			}
			cur.lastPromoteEpoch = nextEpoch
			cur.lastPromotePrimary = newPrimaryNodeID
			cur.lastDroppedReplicas = append([]string(nil), dropped...)
		}
		e.mu.Unlock()
		return PromoteReplicaResult{DroppedReplicaIDs: dropped}, nil
	}

	// -------------------------------------------------------------------------
	// Cold-mount failover on a compute node that was NOT a warm standby:
	//  1. Seal/fence oldLoglet first (pre-fence errors fail closed & roll back).
	//  2. Capture ALL committed predecessor commands through sealedWM into a
	//     durable CAS-fenced snapshot cut in Backend before opening nextLoglet.
	//  3. Open nextLoglet and cold-mount newPrimary from the durable snapshot.
	//  4. Transition surviving followers while oldLoglet is still open, then
	//     close oldLoglet.
	// -------------------------------------------------------------------------
	if oldLoglet == nil && oldPrimary != nil {
		if vl := oldPrimary.VirtualLog(); vl != nil {
			oldLoglet = vl.ActiveLoglet()
		}
	}

	var sealedWM replication.Watermark
	if oldLoglet != nil {
		sealedIdx, sealErr := oldLoglet.Seal(ctx)
		if sealErr != nil && !errors.Is(sealErr, virtuallog.ErrEpochSealed) {
			wrapped := fmt.Errorf("controlplane: seal predecessor epoch %d before cold-mount failover: %w", oldLoglet.Epoch(), sealErr)
			if isLogletSealedOrFenced(ctx, e.world, oldLoglet) {
				return PromoteReplicaResult{}, WrapIrreversible(wrapped)
			}
			return PromoteReplicaResult{}, wrapped
		}
		var wmErr error
		sealedWM, wmErr = oldLoglet.Watermark(ctx)
		if wmErr != nil {
			return PromoteReplicaResult{}, WrapIrreversible(fmt.Errorf("controlplane: read sealed watermark for epoch %d: %w", oldLoglet.Epoch(), wmErr))
		}
		if sealedWM.Epoch == 0 {
			sealedWM.Epoch = oldLoglet.Epoch()
		}
		if sealedIdx > sealedWM.Index {
			sealedWM.Index = sealedIdx
		}
	}

	if err := e.captureSealedPredecessorSnapshot(ctx, part.PartitionID, oldPrimary, oldLoglet, sealedWM); err != nil {
		return PromoteReplicaResult{}, WrapIrreversible(err)
	}

	newPrimaryDir, err := e.nextMountDir(part.PartitionID, newPrimaryNodeID)
	if err != nil {
		return PromoteReplicaResult{}, WrapIrreversible(err)
	}

	nextLoglet, err := e.openLogletForTier(ctx, part.PartitionID, part.Tier, nextEpoch, newPrimaryNodeID, skIDs)
	if err != nil {
		e.reclaimMountDir(newPrimaryDir)
		return PromoteReplicaResult{}, WrapIrreversible(err)
	}

	newPrimary, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:      part.PartitionID,
		OwnerID:          newPrimaryNodeID,
		DBDir:            newPrimaryDir,
		Backend:          e.cfg.Backend,
		Prefix:           e.partitionPrefix(part.PartitionID),
		Loglet:           nextLoglet,
		ApplyFunc:        e.cfg.ApplyFunc,
		ApplyFuncFactory: e.cfg.ApplyFuncFactory,
		ApplierOpts:      e.cfg.ApplierOpts,
		DBOptions:        e.cfg.DBOptions,
		World:            e.world,
	})
	if err != nil {
		_ = nextLoglet.Close()
		e.reclaimMountDir(newPrimaryDir)
		return PromoteReplicaResult{}, WrapIrreversible(err)
	}

	dropped := e.transitionFollowers(ctx, part.PartitionID, otherReps, nextLoglet)
	if oldLoglet != nil && oldLoglet != nextLoglet {
		_ = oldLoglet.Close()
	}

	e.mu.Lock()
	if cur, exists := e.parts[part.PartitionID]; exists {
		cur.primary = newPrimary
		cur.primaryNodeID = newPrimaryNodeID
		cur.primaryDir = newPrimaryDir
		cur.activeLoglet = nextLoglet
		cur.lastPromoteEpoch = nextEpoch
		cur.lastPromotePrimary = newPrimaryNodeID
		cur.lastDroppedReplicas = append([]string(nil), dropped...)
	}
	e.mu.Unlock()
	return PromoteReplicaResult{DroppedReplicaIDs: dropped}, nil
}

func exportPostPromoteSnapshotCut(ctx context.Context, primary *virtuallog.PartitionHost) error {
	wm, err := primary.Watermark()
	if err != nil {
		return fmt.Errorf("controlplane: read promoted primary watermark before snapshot cut: %w", err)
	}
	if wm.Index == 0 {
		return nil
	}
	if _, _, err := primary.CheckpointCut(ctx); err != nil {
		return fmt.Errorf("controlplane: export post-promote snapshot cut: %w", err)
	}
	return nil
}

func mergeDroppedReplicas(
	expectedReplicas []string,
	newPrimaryNodeID string,
	liveReplicas map[string]*virtuallog.PartitionHost,
	extraSlices ...[]string,
) []string {
	droppedSet := make(map[string]struct{})
	for _, repID := range expectedReplicas {
		if repID == "" || repID == newPrimaryNodeID {
			continue
		}
		if liveReplicas == nil || liveReplicas[repID] == nil {
			droppedSet[repID] = struct{}{}
		}
	}
	for _, sl := range extraSlices {
		for _, id := range sl {
			if id != "" && id != newPrimaryNodeID {
				droppedSet[id] = struct{}{}
			}
		}
	}
	if len(droppedSet) == 0 {
		return nil
	}
	out := make([]string, 0, len(droppedSet))
	for id := range droppedSet {
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}

// captureSealedPredecessorSnapshot guarantees that every committed command in
// the sealed predecessor epoch (through sealedWM) is durably exported as a
// snapshot cut in e.cfg.Backend before cold-mount failover attaches nextEpoch.
func (e *LocalVirtualLogExecutor) captureSealedPredecessorSnapshot(
	ctx context.Context,
	partID string,
	oldPrimary *virtuallog.PartitionHost,
	oldLoglet virtuallog.Loglet,
	sealedWM replication.Watermark,
) error {
	clearOldPrimary := func() {
		var closedOK bool
		if oldPrimary != nil {
			if cerr := oldPrimary.CloseLocalOnly(); cerr == nil || errors.Is(cerr, virtuallog.ErrClosed) {
				closedOK = true
			}
		}
		var oldPrimaryDir string
		e.mu.Lock()
		if cur, exists := e.parts[partID]; exists && cur.primary == oldPrimary {
			oldPrimaryDir = cur.primaryDir
			cur.primary = nil
			cur.primaryDir = ""
		}
		e.mu.Unlock()
		if closedOK {
			e.reclaimMountDir(oldPrimaryDir)
		}
	}

	// Empty predecessor epoch with zero committed writes: nothing to export.
	if sealedWM.Index == 0 {
		clearOldPrimary()
		return nil
	}

	// Fast path: if oldPrimary is still open and already caught up through
	// sealedWM (with oldLoglet now sealed so no newer writes can arrive), export
	// a clean post-seal CheckpointCut directly from oldPrimary.
	if oldPrimary != nil {
		if appliedWM, werr := oldPrimary.Watermark(); werr == nil &&
			(appliedWM.Epoch > sealedWM.Epoch ||
				(appliedWM.Epoch == sealedWM.Epoch && appliedWM.Index >= sealedWM.Index)) {
			if _, _, cutErr := oldPrimary.CheckpointCut(ctx); cutErr != nil {
				return fmt.Errorf("controlplane: post-seal snapshot cut on primary failed: %w", cutErr)
			}
			clearOldPrimary()
			return nil
		}
	}

	// Recovery path (oldPrimary dead/closed or behind sealedWM): close oldPrimary
	// locally, open a temporary recovery host on the sealed oldLoglet to replay
	// all committed records through sealedWM, and export a durable snapshot cut.
	clearOldPrimary()
	if oldLoglet == nil {
		return fmt.Errorf("controlplane: missing sealed predecessor loglet for partition %q at watermark %+v", partID, sealedWM)
	}

	recoveryDir, err := e.nextMountDir(partID, "recover")
	if err != nil {
		return err
	}
	recHost, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:      partID,
		OwnerID:          "controlplane-recovery",
		DBDir:            recoveryDir,
		Backend:          e.cfg.Backend,
		Prefix:           e.partitionPrefix(partID),
		Loglet:           oldLoglet,
		ApplyFunc:        e.cfg.ApplyFunc,
		ApplyFuncFactory: e.cfg.ApplyFuncFactory,
		ApplierOpts:      e.cfg.ApplierOpts,
		DBOptions:        e.cfg.DBOptions,
		World:            e.world,
	})
	if err != nil {
		e.reclaimMountDir(recoveryDir)
		return fmt.Errorf("controlplane: mount recovery host for sealed epoch %d: %w", sealedWM.Epoch, err)
	}
	defer func() {
		if cerr := recHost.CloseLocalOnly(); cerr == nil || errors.Is(cerr, virtuallog.ErrClosed) {
			e.reclaimMountDir(recoveryDir)
		}
	}()

	recWM, err := recHost.Watermark()
	if err != nil {
		return fmt.Errorf("controlplane: read recovery host watermark: %w", err)
	}
	if recWM.Epoch < sealedWM.Epoch || (recWM.Epoch == sealedWM.Epoch && recWM.Index < sealedWM.Index) {
		return fmt.Errorf("controlplane: incomplete predecessor recovery: applied %+v < sealed %+v", recWM, sealedWM)
	}
	if _, _, err := recHost.CheckpointCut(ctx); err != nil {
		return fmt.Errorf("controlplane: export recovery snapshot cut at sealed watermark %+v: %w", sealedWM, err)
	}
	return nil
}

// transitionFollowers transitions all surviving warm standby replicas onto
// nextLoglet while oldLoglet is still open, retrying recoverable FollowEpoch
// failures and closing/removing any replica that still fails so the Controller
// never advertises a broken replica.
func (e *LocalVirtualLogExecutor) transitionFollowers(
	ctx context.Context,
	partID string,
	otherReps map[string]*virtuallog.PartitionHost,
	nextLoglet virtuallog.Loglet,
) []string {
	if len(otherReps) == 0 {
		return nil
	}
	repIDs := make([]string, 0, len(otherReps))
	for nid := range otherReps {
		repIDs = append(repIDs, nid)
	}
	sort.Strings(repIDs)

	var dropped []string
	for _, repID := range repIDs {
		repHost := otherReps[repID]
		if repHost == nil {
			continue
		}
		var followErr error
		for attempt := 0; attempt < defaultFollowEpochRetries; attempt++ {
			followErr = repHost.FollowEpoch(ctx, nextLoglet)
			if followErr == nil {
				break
			}
			if ctx.Err() != nil || errors.Is(followErr, virtuallog.ErrClosed) || errors.Is(followErr, virtuallog.ErrInvalidConfig) {
				break
			}
			if attempt+1 < defaultFollowEpochRetries {
				timer := e.world.NewTimer(defaultFollowRetryBackoff)
				dst.Select2(e.world,
					dst.OnDone(ctx, func() {
						timer.Stop()
					}),
					dst.OnRecv(timer.C, nil),
				)
			}
		}
		if followErr != nil {
			repHost.StopTailing()
			cerr := repHost.CloseLocalOnly()
			var repDir string
			e.mu.Lock()
			if cur, exists := e.parts[partID]; exists {
				if cur.replicas[repID] == repHost {
					repDir = cur.replicaDirs[repID]
					delete(cur.replicas, repID)
					delete(cur.replicaDirs, repID)
				}
			}
			e.mu.Unlock()
			if cerr == nil || errors.Is(cerr, virtuallog.ErrClosed) {
				e.reclaimMountDir(repDir)
			}
			dropped = append(dropped, repID)
		}
	}
	return dropped
}

func isLogletSealedOrFenced(ctx context.Context, w *dst.World, l virtuallog.Loglet) bool {
	if l == nil {
		return false
	}
	if wep, ok := l.(virtuallog.WriteEligibleProvider); ok && !wep.IsWriteEligible() {
		return true
	}
	baseCtx := ctx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	checkCtx, cancel := dst.WithTimeout(dst.Or(w), context.WithoutCancel(baseCtx), 2*time.Second)
	defer cancel()

	if lwr, ok := l.(virtuallog.LinearizableWatermarkReader); ok {
		if _, err := lwr.LinearizableWatermark(checkCtx); err != nil {
			// Conservatively treat any probe error (ErrEpochSealed, ErrFenced,
			// timeout, or unreachable quorum) as sealed/fenced so a canceled or
			// degraded context can never roll back a sealed predecessor.
			return true
		}
		return false
	}
	if _, err := l.Watermark(checkCtx); err != nil {
		return true
	}
	return false
}

// AddReplica mounts a new warm standby PartitionHost on nodeID tailing the
// partition's active Loglet.
func (e *LocalVirtualLogExecutor) AddReplica(ctx context.Context, part *PartitionDescriptor, nodeID string) error {
	if part == nil {
		return fmt.Errorf("%w: partition descriptor is nil", ErrInvalidArgument)
	}
	if err := validateSafeID("partition_id", part.PartitionID); err != nil {
		return err
	}
	if err := validateSafeID("node_id", nodeID); err != nil {
		return err
	}

	e.mu.Lock()
	rt, ok := e.parts[part.PartitionID]
	if !ok || rt.activeLoglet == nil {
		e.mu.Unlock()
		return fmt.Errorf("%w: partition %q not mounted", ErrNotFound, part.PartitionID)
	}
	if err := checkAndRecordMigrationAttemptLocked(rt, part); err != nil {
		e.mu.Unlock()
		return err
	}
	if _, exists := rt.replicas[nodeID]; exists {
		e.mu.Unlock()
		return nil
	}
	loglet := rt.activeLoglet
	e.mu.Unlock()

	repDir, err := e.nextMountDir(part.PartitionID, nodeID)
	if err != nil {
		return err
	}

	repHost, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:      part.PartitionID,
		OwnerID:          nodeID,
		DBDir:            repDir,
		Backend:          e.cfg.Backend,
		Prefix:           e.partitionPrefix(part.PartitionID),
		Loglet:           loglet,
		ApplyFunc:        e.cfg.ApplyFunc,
		ApplyFuncFactory: e.cfg.ApplyFuncFactory,
		ApplierOpts:      e.cfg.ApplierOpts,
		DBOptions:        e.cfg.DBOptions,
		World:            e.world,
	}, virtuallog.ReplicaOptions{
		PollInterval:     e.cfg.ReplicaPoll,
		AutoStartTailing: true,
	})
	if err != nil {
		e.reclaimMountDir(repDir)
		return err
	}

	e.mu.Lock()
	cur, exists := e.parts[part.PartitionID]
	if !exists {
		e.mu.Unlock()
		repHost.StopTailing()
		if cerr := repHost.CloseLocalOnly(); cerr == nil || errors.Is(cerr, virtuallog.ErrClosed) {
			e.reclaimMountDir(repDir)
		}
		return fmt.Errorf("%w: partition %q unmounted during AddReplica", ErrNotFound, part.PartitionID)
	}
	if cur != rt {
		e.mu.Unlock()
		repHost.StopTailing()
		if cerr := repHost.CloseLocalOnly(); cerr == nil || errors.Is(cerr, virtuallog.ErrClosed) {
			e.reclaimMountDir(repDir)
		}
		return fmt.Errorf("%w: partition %q remounted during AddReplica", ErrConflict, part.PartitionID)
	}
	if cur.activeLoglet != loglet {
		e.mu.Unlock()
		repHost.StopTailing()
		if cerr := repHost.CloseLocalOnly(); cerr == nil || errors.Is(cerr, virtuallog.ErrClosed) {
			e.reclaimMountDir(repDir)
		}
		return fmt.Errorf("%w: partition %q active loglet changed during AddReplica", ErrConflict, part.PartitionID)
	}
	if _, dup := cur.replicas[nodeID]; dup {
		e.mu.Unlock()
		repHost.StopTailing()
		if cerr := repHost.CloseLocalOnly(); cerr == nil || errors.Is(cerr, virtuallog.ErrClosed) {
			e.reclaimMountDir(repDir)
		}
		return nil
	}
	if cur.replicaDirs == nil {
		cur.replicaDirs = make(map[string]string)
	}
	cur.replicas[nodeID] = repHost
	cur.replicaDirs[nodeID] = repDir
	e.mu.Unlock()
	return nil
}

// RemoveReplica stops background tailing and closes the warm standby host on
// nodeID locally (without closing the shared active Loglet).
func (e *LocalVirtualLogExecutor) RemoveReplica(_ context.Context, part *PartitionDescriptor, nodeID string) error {
	if part == nil {
		return fmt.Errorf("%w: partition descriptor is nil", ErrInvalidArgument)
	}
	if err := validateSafeID("partition_id", part.PartitionID); err != nil {
		return err
	}
	if err := validateSafeID("node_id", nodeID); err != nil {
		return err
	}

	e.mu.Lock()
	rt, ok := e.parts[part.PartitionID]
	if !ok {
		e.mu.Unlock()
		return nil
	}
	if err := checkAndRecordMigrationAttemptLocked(rt, part); err != nil {
		e.mu.Unlock()
		return err
	}
	rep, exists := rt.replicas[nodeID]
	repDir := rt.replicaDirs[nodeID]
	e.mu.Unlock()

	if exists && rep != nil {
		rep.StopTailing()
		if err := rep.CloseLocalOnly(); err != nil && !errors.Is(err, virtuallog.ErrClosed) {
			return err
		}
		e.mu.Lock()
		if cur, still := e.parts[part.PartitionID]; still && cur.replicas[nodeID] == rep {
			if repDir == "" {
				repDir = cur.replicaDirs[nodeID]
			}
			delete(cur.replicas, nodeID)
			delete(cur.replicaDirs, nodeID)
		}
		e.mu.Unlock()
		e.reclaimMountDir(repDir)
	}
	return nil
}

// ReplaceSafekeeper executes a real live Safekeeper quorum membership change
// (via SafekeeperChanger or SafekeeperVoterChanger on the active Loglet) and
// updates local runtime membership ONLY after live consensus reconfiguration
// succeeds. Fails closed with ErrNotFound if unmounted or
// ErrUnsupportedOperation if live membership reconfiguration is unsupported.
func (e *LocalVirtualLogExecutor) ReplaceSafekeeper(ctx context.Context, part *PartitionDescriptor, oldNodeID, newNodeID string) error {
	if part == nil {
		return fmt.Errorf("%w: partition descriptor is nil", ErrInvalidArgument)
	}
	if err := validateSafeID("partition_id", part.PartitionID); err != nil {
		return err
	}
	if oldNodeID != "" {
		if err := validateSafeID("node_id", oldNodeID); err != nil {
			return err
		}
	} else if part.Tier != TierHot && part.Tier != TierSelfHosted {
		return fmt.Errorf("%w: empty old_node_id requires hot or self-hosted partition", ErrInvalidArgument)
	}
	if err := validateSafeID("node_id", newNodeID); err != nil {
		return err
	}
	if oldNodeID == newNodeID {
		return fmt.Errorf("%w: old and new safekeeper node_id are identical (%q)", ErrInvalidArgument, oldNodeID)
	}

	e.mu.Lock()
	rt, ok := e.parts[part.PartitionID]
	if !ok || rt.activeLoglet == nil {
		e.mu.Unlock()
		return fmt.Errorf("%w: partition %q not mounted", ErrNotFound, part.PartitionID)
	}
	if err := checkAndRecordMigrationAttemptLocked(rt, part); err != nil {
		e.mu.Unlock()
		return err
	}
	// Idempotent check across commit retries: if this replacement already
	// completed locally, return nil immediately without re-invoking AddVoter /
	// RemoveNode.
	if (part.MigrationID != "" && rt.completedSafekeeperMigrations != nil && rt.completedSafekeeperMigrations[part.MigrationID]) ||
		(oldNodeID == "" && containsString(rt.safekeeperIDs, newNodeID)) ||
		(oldNodeID != "" && containsString(rt.safekeeperIDs, newNodeID) && !containsString(rt.safekeeperIDs, oldNodeID)) {
		e.mu.Unlock()
		return nil
	}
	activeLoglet := rt.activeLoglet
	alreadyAdded := rt.addedSafekeeperVoters != nil && rt.addedSafekeeperVoters[newNodeID]
	e.mu.Unlock()

	if activeLoglet.Tier() != virtuallog.TierHotSafekeeper {
		return fmt.Errorf("%w: cannot replace safekeeper on tier %q", ErrInvalidArgument, activeLoglet.Tier())
	}

	switch {
	case e.cfg.SafekeeperChanger != nil:
		if err := e.cfg.SafekeeperChanger.ReplaceSafekeeper(ctx, part.Clone(), activeLoglet, oldNodeID, newNodeID); err != nil {
			return err
		}
	case func() bool { _, ok := activeLoglet.(SafekeeperVoterChanger); return ok }():
		vc := activeLoglet.(SafekeeperVoterChanger)
		addr := newNodeID
		if e.cfg.SafekeeperAddrResolver != nil {
			if resolved := strings.TrimSpace(e.cfg.SafekeeperAddrResolver(newNodeID)); resolved != "" {
				addr = resolved
			}
		}
		// Add voter BEFORE removing the old member so quorum is preserved throughout.
		// Once AddVoter succeeds, record it so retries skip AddVoter and wrap any
		// subsequent RemoveNode failure with WrapIrreversible so Controller preserves
		// PartitionMigrating instead of rolling back while newNodeID is live in quorum.
		if !alreadyAdded {
			if err := vc.AddVoter(ctx, newNodeID, addr); err != nil {
				return fmt.Errorf("controlplane: add safekeeper voter %q: %w", newNodeID, err)
			}
			e.mu.Lock()
			if cur, exists := e.parts[part.PartitionID]; exists && cur == rt {
				if cur.addedSafekeeperVoters == nil {
					cur.addedSafekeeperVoters = make(map[string]bool)
				}
				cur.addedSafekeeperVoters[newNodeID] = true
			}
			e.mu.Unlock()
		}
		if oldNodeID != "" {
			if err := vc.RemoveNode(ctx, oldNodeID); err != nil {
				return WrapIrreversible(fmt.Errorf("controlplane: remove safekeeper node %q: %w", oldNodeID, err))
			}
		}
	default:
		return fmt.Errorf("%w: active loglet for partition %q does not support live safekeeper membership changes", ErrUnsupportedOperation, part.PartitionID)
	}

	e.mu.Lock()
	cur, exists := e.parts[part.PartitionID]
	if !exists {
		e.mu.Unlock()
		return fmt.Errorf("%w: partition %q unmounted during ReplaceSafekeeper", ErrNotFound, part.PartitionID)
	}
	if cur != rt {
		e.mu.Unlock()
		return fmt.Errorf("%w: partition %q remounted during ReplaceSafekeeper", ErrConflict, part.PartitionID)
	}
	if cur.activeLoglet != activeLoglet {
		e.mu.Unlock()
		return fmt.Errorf("%w: partition %q active loglet changed during ReplaceSafekeeper", ErrConflict, part.PartitionID)
	}
	delete(cur.addedSafekeeperVoters, newNodeID)
	if part.MigrationID != "" {
		if cur.completedSafekeeperMigrations == nil {
			cur.completedSafekeeperMigrations = make(map[string]bool)
		}
		cur.completedSafekeeperMigrations[part.MigrationID] = true
	}
	replaced := false
	if oldNodeID != "" {
		for i, id := range cur.safekeeperIDs {
			if id == oldNodeID {
				cur.safekeeperIDs[i] = newNodeID
				replaced = true
				break
			}
		}
	}
	if !replaced {
		cur.safekeeperIDs = appendUniqueString(cur.safekeeperIDs, newNodeID)
	}
	e.mu.Unlock()
	return nil
}

// Close cleanly shuts down all mounted replica hosts, primary hosts, and
// underlying Loglets.
func (e *LocalVirtualLogExecutor) Close() error {
	e.mu.Lock()
	e.closed = true
	e.closeEpoch++
	parts := e.parts
	e.parts = make(map[string]*localPartitionRuntime)
	e.mu.Unlock()

	var errs []error
	for _, rt := range parts {
		for nid, rep := range rt.replicas {
			if rep != nil {
				rep.StopTailing()
				if err := rep.CloseLocalOnly(); err != nil && !errors.Is(err, virtuallog.ErrClosed) {
					errs = append(errs, err)
				} else {
					e.reclaimMountDir(rt.replicaDirs[nid])
				}
			}
		}
		if rt.primary != nil {
			if err := rt.primary.Close(); err != nil && !errors.Is(err, virtuallog.ErrClosed) {
				errs = append(errs, err)
			} else {
				e.reclaimMountDir(rt.primaryDir)
			}
		} else if rt.activeLoglet != nil {
			if err := rt.activeLoglet.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		if rt.pendingRetireLoglet != nil && rt.pendingRetireLoglet != rt.activeLoglet {
			if err := rt.pendingRetireLoglet.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		if rt.pendingNextLoglet != nil && rt.pendingNextLoglet != rt.activeLoglet && rt.pendingNextLoglet != rt.pendingRetireLoglet {
			if err := rt.pendingNextLoglet.Close(); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

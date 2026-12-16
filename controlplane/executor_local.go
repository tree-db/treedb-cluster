package controlplane

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	treedb "treedb.dev"
	"treedb.dev/objstore"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-cluster/virtuallog"
)

// HotLogletOpener constructs a Hot-tier Loglet (e.g., safekeeper.Loglet) for
// (partID, epoch, safekeeperIDs).
type HotLogletOpener func(ctx context.Context, partID string, epoch uint64, safekeeperIDs []string) (virtuallog.Loglet, error)

// ColdLogletOpener constructs a Cold-tier Loglet (e.g., s3cas.Loglet) for
// (partID, epoch, ownerID, backend, prefix).
type ColdLogletOpener func(ctx context.Context, partID string, epoch uint64, ownerID string, backend objstore.Backend, prefix string) (virtuallog.Loglet, error)

// LocalVirtualLogExecutorConfig configures a LocalVirtualLogExecutor that
// drives real virtuallog.PartitionHost primaries and warm standby replicas in
// response to Control Plane failover and Hot<->Cold tier migrations.
type LocalVirtualLogExecutorConfig struct {
	BaseDir          string
	Backend          objstore.Backend
	Prefix           string
	ApplyFunc        replication.ApplyFunc
	ApplyFuncFactory func(db *treedb.DB) replication.ApplyFunc
	ApplierOpts      replication.Options
	DBOptions        *treedb.Options
	ReplicaPoll      time.Duration
	OpenHotLoglet    HotLogletOpener
	OpenColdLoglet   ColdLogletOpener
}

type localPartitionRuntime struct {
	partID        string
	primaryNodeID string
	primary       *virtuallog.PartitionHost
	replicas      map[string]*virtuallog.PartitionHost
	activeLoglet  virtuallog.Loglet
	safekeeperIDs []string
}

// LocalVirtualLogExecutor is a reusable in-process ClusterExecutor backed by
// real virtuallog.PartitionHost instances and pluggable Hot/Cold Loglet
// factories (such as loglet/safekeeper and loglet/s3cas).
type LocalVirtualLogExecutor struct {
	cfg      LocalVirtualLogExecutorConfig
	mountSeq atomic.Uint64

	mu    sync.Mutex
	parts map[string]*localPartitionRuntime
}

var _ ClusterExecutor = (*LocalVirtualLogExecutor)(nil)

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
		cfg:   cfg,
		parts: make(map[string]*localPartitionRuntime),
	}, nil
}

func (e *LocalVirtualLogExecutor) partitionPrefix(partID string) string {
	return joinStateKey(e.cfg.Prefix, partID)
}

func (e *LocalVirtualLogExecutor) nextMountDir(partID, nodeID string) string {
	seq := e.mountSeq.Add(1)
	return filepath.Join(e.cfg.BaseDir, partID, fmt.Sprintf("%s-m%d", nodeID, seq))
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
	if ctx == nil {
		ctx = context.Background()
	}

	loglet, err := e.openLogletForTier(ctx, part.PartitionID, part.Tier, part.Epoch, part.PrimaryNodeID, part.SafekeeperNodeIDs)
	if err != nil {
		return nil, err
	}

	prefix := e.partitionPrefix(part.PartitionID)
	primary, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:      part.PartitionID,
		OwnerID:          part.PrimaryNodeID,
		DBDir:            e.nextMountDir(part.PartitionID, part.PrimaryNodeID),
		Backend:          e.cfg.Backend,
		Prefix:           prefix,
		Loglet:           loglet,
		ApplyFunc:        e.cfg.ApplyFunc,
		ApplyFuncFactory: e.cfg.ApplyFuncFactory,
		ApplierOpts:      e.cfg.ApplierOpts,
		DBOptions:        e.cfg.DBOptions,
	})
	if err != nil {
		_ = loglet.Close()
		return nil, err
	}

	replicas := make(map[string]*virtuallog.PartitionHost, len(part.ReplicaNodeIDs))
	for _, repID := range part.ReplicaNodeIDs {
		repHost, rerr := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID:      part.PartitionID,
			OwnerID:          repID,
			DBDir:            e.nextMountDir(part.PartitionID, repID),
			Backend:          e.cfg.Backend,
			Prefix:           prefix,
			Loglet:           loglet,
			ApplyFunc:        e.cfg.ApplyFunc,
			ApplyFuncFactory: e.cfg.ApplyFuncFactory,
			ApplierOpts:      e.cfg.ApplierOpts,
			DBOptions:        e.cfg.DBOptions,
		}, virtuallog.ReplicaOptions{
			PollInterval:     e.cfg.ReplicaPoll,
			AutoStartTailing: true,
		})
		if rerr != nil {
			for _, h := range replicas {
				h.StopTailing()
				_ = h.CloseLocalOnly()
			}
			_ = primary.Close()
			return nil, rerr
		}
		replicas[repID] = repHost
	}

	e.mu.Lock()
	e.parts[part.PartitionID] = &localPartitionRuntime{
		partID:        part.PartitionID,
		primaryNodeID: part.PrimaryNodeID,
		primary:       primary,
		replicas:      replicas,
		activeLoglet:  loglet,
		safekeeperIDs: append([]string(nil), part.SafekeeperNodeIDs...),
	}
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
func (e *LocalVirtualLogExecutor) DemoteToCold(ctx context.Context, part *PartitionDescriptor, nextEpoch uint64) error {
	e.mu.Lock()
	rt, ok := e.parts[part.PartitionID]
	if !ok || rt.primary == nil {
		e.mu.Unlock()
		return fmt.Errorf("%w: partition %q not mounted", ErrNotFound, part.PartitionID)
	}
	primary := rt.primary
	var reps []*virtuallog.PartitionHost
	for _, r := range rt.replicas {
		reps = append(reps, r)
	}
	e.mu.Unlock()

	// Idempotent check for crash-recovery retries: if already at nextEpoch on Cold, succeed.
	if vl := primary.VirtualLog(); vl != nil && vl.Epoch() >= nextEpoch && vl.Tier() == virtuallog.TierColdS3CAS {
		return nil
	}

	for _, r := range reps {
		r.StopTailing()
	}

	prefix := e.partitionPrefix(part.PartitionID)
	desc, err := primary.Demote(ctx, func(fctx context.Context, ep uint64) (virtuallog.Loglet, error) {
		if ep != nextEpoch {
			return nil, fmt.Errorf("%w: expected nextEpoch %d, got %d", ErrInvalidArgument, nextEpoch, ep)
		}
		if e.cfg.OpenColdLoglet == nil {
			return nil, fmt.Errorf("%w: OpenColdLoglet is nil", ErrInvalidArgument)
		}
		return e.cfg.OpenColdLoglet(fctx, part.PartitionID, ep, part.PrimaryNodeID, e.cfg.Backend, prefix)
	})
	if err != nil {
		return err
	}
	if desc.Epoch != nextEpoch || desc.Tier != virtuallog.TierColdS3CAS {
		return fmt.Errorf("controlplane: unexpected demote descriptor: %+v", desc)
	}

	e.mu.Lock()
	if cur, exists := e.parts[part.PartitionID]; exists {
		cur.activeLoglet = primary.VirtualLog().ActiveLoglet()
		cur.safekeeperIDs = nil
	}
	e.mu.Unlock()
	return nil
}

// PromoteToHot transitions a mounted Cold primary PartitionHost to TierHot
// (epoch nextEpoch) via PartitionHost.Promote.
func (e *LocalVirtualLogExecutor) PromoteToHot(ctx context.Context, part *PartitionDescriptor, safekeeperIDs []string, nextEpoch uint64) error {
	e.mu.Lock()
	rt, ok := e.parts[part.PartitionID]
	if !ok || rt.primary == nil {
		e.mu.Unlock()
		return fmt.Errorf("%w: partition %q not mounted", ErrNotFound, part.PartitionID)
	}
	primary := rt.primary
	e.mu.Unlock()

	if vl := primary.VirtualLog(); vl != nil && vl.Epoch() >= nextEpoch && vl.Tier() == virtuallog.TierHotSafekeeper {
		return nil
	}

	desc, err := primary.Promote(ctx, func(fctx context.Context, ep uint64) (virtuallog.Loglet, error) {
		if ep != nextEpoch {
			return nil, fmt.Errorf("%w: expected nextEpoch %d, got %d", ErrInvalidArgument, nextEpoch, ep)
		}
		if e.cfg.OpenHotLoglet == nil {
			return nil, fmt.Errorf("%w: OpenHotLoglet is nil", ErrInvalidArgument)
		}
		return e.cfg.OpenHotLoglet(fctx, part.PartitionID, ep, append([]string(nil), safekeeperIDs...))
	})
	if err != nil {
		return err
	}
	if desc.Epoch != nextEpoch || desc.Tier != virtuallog.TierHotSafekeeper {
		return fmt.Errorf("controlplane: unexpected promote descriptor: %+v", desc)
	}

	e.mu.Lock()
	if cur, exists := e.parts[part.PartitionID]; exists {
		cur.activeLoglet = primary.VirtualLog().ActiveLoglet()
		cur.safekeeperIDs = append([]string(nil), safekeeperIDs...)
	}
	e.mu.Unlock()
	return nil
}

// PromoteReplica promotes an existing warm standby replica (or cold-mounts a
// fresh PartitionHost on newPrimaryNodeID) onto nextEpoch.
func (e *LocalVirtualLogExecutor) PromoteReplica(ctx context.Context, part *PartitionDescriptor, newPrimaryNodeID string, nextEpoch uint64) error {
	e.mu.Lock()
	rt, ok := e.parts[part.PartitionID]
	if !ok {
		e.mu.Unlock()
		return fmt.Errorf("%w: partition %q not mounted", ErrNotFound, part.PartitionID)
	}
	if rt.primaryNodeID == newPrimaryNodeID && rt.primary != nil {
		if vl := rt.primary.VirtualLog(); vl != nil && vl.Epoch() >= nextEpoch {
			e.mu.Unlock()
			return nil
		}
	}
	oldPrimary := rt.primary
	oldLoglet := rt.activeLoglet
	targetRep := rt.replicas[newPrimaryNodeID]
	otherReps := make(map[string]*virtuallog.PartitionHost, len(rt.replicas))
	for nid, h := range rt.replicas {
		if nid != newPrimaryNodeID {
			otherReps[nid] = h
		}
	}
	skIDs := append([]string(nil), part.SafekeeperNodeIDs...)
	e.mu.Unlock()

	nextLoglet, err := e.openLogletForTier(ctx, part.PartitionID, part.Tier, nextEpoch, newPrimaryNodeID, skIDs)
	if err != nil {
		return err
	}

	if targetRep != nil {
		// Warm standby promotion: PromoteToPrimary seals oldLoglet, drains tail,
		// exports CAS-fenced snapshot cut, and switches onto nextLoglet.
		if err := targetRep.PromoteToPrimary(ctx, nextLoglet); err != nil {
			_ = nextLoglet.Close()
			return err
		}
		if oldPrimary != nil {
			_ = oldPrimary.CloseLocalOnly()
		}
		for _, other := range otherReps {
			_ = other.FollowEpoch(ctx, nextLoglet)
		}
		if oldLoglet != nil && oldLoglet != nextLoglet {
			_ = oldLoglet.Close()
		}

		e.mu.Lock()
		if cur, exists := e.parts[part.PartitionID]; exists {
			cur.primary = targetRep
			cur.primaryNodeID = newPrimaryNodeID
			delete(cur.replicas, newPrimaryNodeID)
			cur.activeLoglet = nextLoglet
		}
		e.mu.Unlock()
		return nil
	}

	// Cold-mount failover on a compute node that was not previously a replica.
	if oldPrimary != nil {
		// Best-effort checkpoint if old primary is still reachable; continue failover.
		_, _, _ = oldPrimary.CheckpointCut(ctx)
		_ = oldPrimary.CloseLocalOnly()
	}
	if oldLoglet != nil {
		_, _ = oldLoglet.Seal(ctx)
	}

	newPrimary, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:      part.PartitionID,
		OwnerID:          newPrimaryNodeID,
		DBDir:            e.nextMountDir(part.PartitionID, newPrimaryNodeID),
		Backend:          e.cfg.Backend,
		Prefix:           e.partitionPrefix(part.PartitionID),
		Loglet:           nextLoglet,
		ApplyFunc:        e.cfg.ApplyFunc,
		ApplyFuncFactory: e.cfg.ApplyFuncFactory,
		ApplierOpts:      e.cfg.ApplierOpts,
		DBOptions:        e.cfg.DBOptions,
	})
	if err != nil {
		_ = nextLoglet.Close()
		return err
	}

	for _, other := range otherReps {
		_ = other.FollowEpoch(ctx, nextLoglet)
	}
	if oldLoglet != nil && oldLoglet != nextLoglet {
		_ = oldLoglet.Close()
	}

	e.mu.Lock()
	if cur, exists := e.parts[part.PartitionID]; exists {
		cur.primary = newPrimary
		cur.primaryNodeID = newPrimaryNodeID
		cur.activeLoglet = nextLoglet
	}
	e.mu.Unlock()
	return nil
}

// AddReplica mounts a new warm standby PartitionHost on nodeID tailing the
// partition's active Loglet.
func (e *LocalVirtualLogExecutor) AddReplica(ctx context.Context, part *PartitionDescriptor, nodeID string) error {
	e.mu.Lock()
	rt, ok := e.parts[part.PartitionID]
	if !ok || rt.activeLoglet == nil {
		e.mu.Unlock()
		return fmt.Errorf("%w: partition %q not mounted", ErrNotFound, part.PartitionID)
	}
	if _, exists := rt.replicas[nodeID]; exists {
		e.mu.Unlock()
		return nil
	}
	loglet := rt.activeLoglet
	e.mu.Unlock()

	repHost, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:      part.PartitionID,
		OwnerID:          nodeID,
		DBDir:            e.nextMountDir(part.PartitionID, nodeID),
		Backend:          e.cfg.Backend,
		Prefix:           e.partitionPrefix(part.PartitionID),
		Loglet:           loglet,
		ApplyFunc:        e.cfg.ApplyFunc,
		ApplyFuncFactory: e.cfg.ApplyFuncFactory,
		ApplierOpts:      e.cfg.ApplierOpts,
		DBOptions:        e.cfg.DBOptions,
	}, virtuallog.ReplicaOptions{
		PollInterval:     e.cfg.ReplicaPoll,
		AutoStartTailing: true,
	})
	if err != nil {
		return err
	}

	e.mu.Lock()
	if cur, exists := e.parts[part.PartitionID]; exists {
		cur.replicas[nodeID] = repHost
	} else {
		e.mu.Unlock()
		repHost.StopTailing()
		_ = repHost.CloseLocalOnly()
		return nil
	}
	e.mu.Unlock()
	return nil
}

// RemoveReplica stops background tailing and closes the warm standby host on
// nodeID locally (without closing the shared active Loglet).
func (e *LocalVirtualLogExecutor) RemoveReplica(_ context.Context, part *PartitionDescriptor, nodeID string) error {
	e.mu.Lock()
	rt, ok := e.parts[part.PartitionID]
	if !ok {
		e.mu.Unlock()
		return nil
	}
	rep, exists := rt.replicas[nodeID]
	delete(rt.replicas, nodeID)
	e.mu.Unlock()

	if exists && rep != nil {
		rep.StopTailing()
		return rep.CloseLocalOnly()
	}
	return nil
}

// ReplaceSafekeeper records the updated Safekeeper membership for part.
func (e *LocalVirtualLogExecutor) ReplaceSafekeeper(_ context.Context, part *PartitionDescriptor, oldNodeID, newNodeID string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	rt, ok := e.parts[part.PartitionID]
	if !ok {
		return nil
	}
	replaced := false
	for i, id := range rt.safekeeperIDs {
		if id == oldNodeID {
			rt.safekeeperIDs[i] = newNodeID
			replaced = true
			break
		}
	}
	if !replaced && newNodeID != "" {
		rt.safekeeperIDs = appendUniqueString(rt.safekeeperIDs, newNodeID)
	}
	return nil
}

// Close cleanly shuts down all mounted replica hosts, primary hosts, and
// underlying Loglets.
func (e *LocalVirtualLogExecutor) Close() error {
	e.mu.Lock()
	parts := e.parts
	e.parts = make(map[string]*localPartitionRuntime)
	e.mu.Unlock()

	var errs []error
	for _, rt := range parts {
		for _, rep := range rt.replicas {
			if rep != nil {
				rep.StopTailing()
				if err := rep.CloseLocalOnly(); err != nil {
					errs = append(errs, err)
				}
			}
		}
		if rt.primary != nil {
			if err := rt.primary.Close(); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

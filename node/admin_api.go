package node

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"

	"treedb.dev/objstore"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/loglet/s3cas"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

// AdminMountRequest is the JSON body for POST /v1/admin/mount.
type AdminMountRequest struct {
	PartitionID       string            `json:"partition_id"`
	Epoch             uint64            `json:"epoch"`
	Tier              controlplane.Tier `json:"tier"`
	Role              virtuallog.Role   `json:"role"`
	SafekeeperAddrs   []string          `json:"safekeeper_addrs,omitempty"`
	SafekeeperNodeIDs []string          `json:"safekeeper_node_ids,omitempty"`
	Prefix            string            `json:"prefix,omitempty"`
}

// AdminPromoteReplicaRequest is the JSON body for POST /v1/admin/promote-replica.
type AdminPromoteReplicaRequest struct {
	PartitionID         string            `json:"partition_id"`
	NextEpoch           uint64            `json:"next_epoch"`
	Tier                controlplane.Tier `json:"tier"`
	SafekeeperAddrs     []string          `json:"safekeeper_addrs,omitempty"`
	SafekeeperNodeIDs   []string          `json:"safekeeper_node_ids,omitempty"`
	PrevEpoch           uint64            `json:"prev_epoch,omitempty"`
	PrevSafekeeperAddrs []string          `json:"prev_safekeeper_addrs,omitempty"`
	Prefix              string            `json:"prefix,omitempty"`
}

// AdminFollowEpochRequest is the JSON body for POST /v1/admin/follow-epoch.
type AdminFollowEpochRequest struct {
	PartitionID       string            `json:"partition_id"`
	NextEpoch         uint64            `json:"next_epoch"`
	Tier              controlplane.Tier `json:"tier"`
	SafekeeperAddrs   []string          `json:"safekeeper_addrs,omitempty"`
	SafekeeperNodeIDs []string          `json:"safekeeper_node_ids,omitempty"`
	WaitForSeal       *bool             `json:"wait_for_seal,omitempty"`
}

// AdminDemoteToColdRequest is the JSON body for POST /v1/admin/demote-to-cold.
type AdminDemoteToColdRequest struct {
	PartitionID         string   `json:"partition_id"`
	NextEpoch           uint64   `json:"next_epoch"`
	Prefix              string   `json:"prefix,omitempty"`
	PrevEpoch           uint64   `json:"prev_epoch,omitempty"`
	PrevSafekeeperAddrs []string `json:"prev_safekeeper_addrs,omitempty"`
}

// AdminPromoteToHotRequest is the JSON body for POST /v1/admin/promote-to-hot.
type AdminPromoteToHotRequest struct {
	PartitionID       string   `json:"partition_id"`
	NextEpoch         uint64   `json:"next_epoch"`
	SafekeeperAddrs   []string `json:"safekeeper_addrs"`
	SafekeeperNodeIDs []string `json:"safekeeper_node_ids,omitempty"`
	PrevEpoch         uint64   `json:"prev_epoch,omitempty"`
	Prefix            string   `json:"prefix,omitempty"`
}

// AdminRemoveReplicaRequest is the JSON body for POST /v1/admin/remove-replica.
type AdminRemoveReplicaRequest struct {
	PartitionID string `json:"partition_id"`
}

// AdminCheckpointCutRequest is the JSON body for POST /v1/admin/checkpoint-cut.
type AdminCheckpointCutRequest struct {
	PartitionID string `json:"partition_id"`
}

// AdminUpdateSafekeepersRequest is the JSON body for POST /v1/admin/update-safekeepers.
type AdminUpdateSafekeepersRequest struct {
	PartitionID       string   `json:"partition_id"`
	Epoch             uint64   `json:"epoch,omitempty"`
	SafekeeperAddrs   []string `json:"safekeeper_addrs"`
	SafekeeperNodeIDs []string `json:"safekeeper_node_ids,omitempty"`
}

// AdminPartitionStatus is returned by Node /v1/admin/* endpoints.
type AdminPartitionStatus struct {
	NodeID      string                `json:"node_id"`
	PartitionID string                `json:"partition_id"`
	Tier        controlplane.Tier     `json:"tier"`
	Role        virtuallog.Role       `json:"role"`
	Epoch       uint64                `json:"epoch"`
	Watermark   replication.Watermark `json:"watermark"`
}

const mountMetaFileName = "mount_meta.json"

type persistedMountMeta struct {
	ObjstorePrefix string `json:"objstore_prefix,omitempty"`
}

func (n *Node) mountMetaPath(partID string) (string, error) {
	if err := ValidatePartitionID(partID); err != nil {
		return "", err
	}
	root := filepath.Join(n.cfg.DataDir, "partitions")
	metaPath := filepath.Clean(filepath.Join(root, partID, mountMetaFileName))
	rel, err := filepath.Rel(root, metaPath)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return "", fmt.Errorf("%w: mount meta path %q escapes root", virtuallog.ErrInvalidConfig, metaPath)
	}
	return metaPath, nil
}

func (n *Node) saveMountMeta(partID, prefix string) error {
	trimmed := strings.Trim(strings.ReplaceAll(strings.TrimSpace(prefix), "\\", "/"), "/")
	if trimmed == "" {
		return nil
	}
	metaPath, err := n.mountMetaPath(partID)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(metaPath), 0o755); err != nil {
		return fmt.Errorf("create mount meta dir: %w", err)
	}
	raw, err := json.Marshal(persistedMountMeta{ObjstorePrefix: trimmed})
	if err != nil {
		return fmt.Errorf("marshal mount meta: %w", err)
	}
	tmpPath := metaPath + ".tmp"
	if err := os.WriteFile(tmpPath, raw, 0o644); err != nil {
		return fmt.Errorf("write mount meta temp file: %w", err)
	}
	if err := os.Rename(tmpPath, metaPath); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("rename mount meta: %w", err)
	}
	return nil
}

func (n *Node) loadMountMeta(partID string) (persistedMountMeta, bool, error) {
	metaPath, err := n.mountMetaPath(partID)
	if err != nil {
		return persistedMountMeta{}, false, err
	}
	raw, err := os.ReadFile(metaPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return persistedMountMeta{}, false, nil
		}
		return persistedMountMeta{}, false, fmt.Errorf("read mount meta %q: %w", metaPath, err)
	}
	var meta persistedMountMeta
	if err := json.Unmarshal(raw, &meta); err != nil {
		return persistedMountMeta{}, false, fmt.Errorf("decode mount meta %q: %w", metaPath, err)
	}
	meta.ObjstorePrefix = strings.Trim(strings.ReplaceAll(strings.TrimSpace(meta.ObjstorePrefix), "\\", "/"), "/")
	return meta, true, nil
}

func (n *Node) partitionPrefix(partID, explicitPrefix string) string {
	trimmed := strings.Trim(strings.ReplaceAll(strings.TrimSpace(explicitPrefix), "\\", "/"), "/")
	if trimmed != "" {
		return trimmed
	}
	if meta, ok, err := n.loadMountMeta(partID); err == nil && ok && meta.ObjstorePrefix != "" {
		return meta.ObjstorePrefix
	}
	if n.cfg.S3.Prefix != "" && n.cfg.isDynamicControlPlane() {
		return path.Join(n.cfg.S3.Prefix, partID)
	}
	return normalizeObjstorePrefix("", partID)
}

func (n *Node) nextPartitionDir(partID string) (string, error) {
	if err := ValidatePartitionID(partID); err != nil {
		return "", err
	}
	root := filepath.Join(n.cfg.DataDir, "partitions")
	partBaseDir := filepath.Clean(filepath.Join(root, partID))
	relBase, err := filepath.Rel(root, partBaseDir)
	if err != nil || relBase == "." || relBase == ".." || strings.HasPrefix(relBase, ".."+string(filepath.Separator)) || filepath.IsAbs(relBase) {
		return "", fmt.Errorf("%w: partition base dir %q escapes root", virtuallog.ErrInvalidConfig, partBaseDir)
	}
	if err := os.MkdirAll(partBaseDir, 0o755); err != nil {
		return "", fmt.Errorf("create partition dir %q: %w", partBaseDir, err)
	}
	dir, err := os.MkdirTemp(partBaseDir, "mount-*")
	if err != nil {
		return "", fmt.Errorf("create unique mount dir under %q: %w", partBaseDir, err)
	}
	cleanDir := filepath.Clean(dir)
	rel, err := filepath.Rel(root, cleanDir)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		_ = os.RemoveAll(cleanDir)
		return "", fmt.Errorf("%w: partition dir %q escapes root", virtuallog.ErrInvalidConfig, cleanDir)
	}
	return cleanDir, nil
}

func (n *Node) reclaimPartitionDir(dir string) {
	if dir == "" {
		return
	}
	root := filepath.Join(n.cfg.DataDir, "partitions")
	cleanDir := filepath.Clean(dir)
	rel, err := filepath.Rel(root, cleanDir)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return
	}
	_ = os.RemoveAll(cleanDir)
}

// reclaimStaleMountDirs removes any orphaned mount-* subdirectories under
// <dataDir>/partitions/<partID>/ left behind by prior crashes or SIGKILL while
// preserving persisted metadata files such as mount_meta.json. Must be called
// only while holding NODE.LOCK before mounting partitions on startup.
func (n *Node) reclaimStaleMountDirs() {
	root := filepath.Join(n.cfg.DataDir, "partitions")
	partEntries, err := os.ReadDir(root)
	if err != nil {
		return
	}
	for _, pe := range partEntries {
		if !pe.IsDir() {
			continue
		}
		partDir := filepath.Join(root, pe.Name())
		subEntries, err := os.ReadDir(partDir)
		if err != nil {
			continue
		}
		for _, se := range subEntries {
			if se.IsDir() && strings.HasPrefix(se.Name(), "mount-") {
				n.reclaimPartitionDir(filepath.Join(partDir, se.Name()))
			}
		}
	}
}

func (n *Node) openTierLoglet(
	ctx context.Context,
	partID string,
	tier controlplane.Tier,
	epoch uint64,
	readOnly bool,
	safekeeperAddrs []string,
	prefix string,
) (virtuallog.Loglet, error) {
	switch tier {
	case controlplane.TierHot, controlplane.TierSelfHosted:
		return NewRemoteSafekeeperLoglet(ctx, RemoteSafekeeperConfig{
			PartitionID: partID,
			Epoch:       epoch,
			Addrs:       safekeeperAddrs,
		})
	case controlplane.TierCold:
		if n.objBackend == nil {
			return nil, fmt.Errorf("%w: cold tier requires object-store backend on node %q", virtuallog.ErrInvalidConfig, n.cfg.ControlPlaneNodeID)
		}
		return s3cas.Open(ctx, s3cas.Config{
			PartitionID: partID,
			Epoch:       epoch,
			OwnerID:     n.cfg.OwnerID,
			Prefix:      prefix,
			Backend:     n.objBackend,
			ReadOnly:    readOnly,
		})
	default:
		return nil, fmt.Errorf("%w: unsupported tier %q", virtuallog.ErrInvalidConfig, tier)
	}
}

func (n *Node) statusForManaged(mp *managedPartition) AdminPartitionStatus {
	var wm replication.Watermark
	var epoch uint64
	var role virtuallog.Role
	if mp.host != nil {
		wm, _ = mp.host.Watermark()
		role = mp.host.Role()
		if vl := mp.host.VirtualLog(); vl != nil {
			epoch = vl.Epoch()
		}
	}
	if epoch == 0 {
		epoch = mp.epoch
	}
	if role == "" {
		role = mp.role
	}
	return AdminPartitionStatus{
		NodeID:      n.cfg.ControlPlaneNodeID,
		PartitionID: mp.partID,
		Tier:        mp.tier,
		Role:        role,
		Epoch:       epoch,
		Watermark:   wm,
	}
}

func isLogletSealedOrFencedCheck(ctx context.Context, l virtuallog.Loglet) bool {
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
	checkCtx, cancel := context.WithTimeout(context.WithoutCancel(baseCtx), 2*time.Second)
	defer cancel()

	if lwr, ok := l.(virtuallog.LinearizableWatermarkReader); ok {
		if _, err := lwr.LinearizableWatermark(checkCtx); err != nil {
			return true
		}
		return false
	}
	if _, err := l.Watermark(checkCtx); err != nil {
		return true
	}
	return false
}

func (n *Node) handleV1AdminMount(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
		return
	}
	var req AdminMountRequest
	if err := decodeJSONBody(w, r, defaultAdminMaxBodyBytes, &req); err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	status, err := n.AdminMount(r.Context(), req)
	if err != nil {
		writeMappedError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, status)
}

// AdminMount mounts a primary or warm standby PartitionHost on this Node.
func (n *Node) AdminMount(ctx context.Context, req AdminMountRequest) (AdminPartitionStatus, error) {
	if err := ValidatePartitionID(req.PartitionID); err != nil {
		return AdminPartitionStatus{}, err
	}
	if !n.cfg.isDynamicControlPlane() && req.PartitionID != n.cfg.PartitionID {
		return AdminPartitionStatus{}, fmt.Errorf("%w: static single-partition node (%q) cannot dynamically mount partition %q", virtuallog.ErrInvalidConfig, n.cfg.PartitionID, req.PartitionID)
	}
	if req.Epoch == 0 {
		return AdminPartitionStatus{}, fmt.Errorf("%w: epoch must be >= 1", virtuallog.ErrInvalidConfig)
	}
	if !req.Tier.Valid() {
		return AdminPartitionStatus{}, fmt.Errorf("%w: invalid tier %q", virtuallog.ErrInvalidConfig, req.Tier)
	}
	role, err := ParseRole(string(req.Role))
	if err != nil {
		return AdminPartitionStatus{}, err
	}

	// Idempotent check & mount reservation.
	n.partsMu.Lock()
	if n.closed {
		n.partsMu.Unlock()
		return AdminPartitionStatus{}, virtuallog.ErrClosed
	}
	if existing, ok := n.partitions[req.PartitionID]; ok && existing != nil {
		n.partsMu.Unlock()
		existing.mu.Lock()
		defer existing.mu.Unlock()
		curEpoch := existing.epoch
		if vl := existing.host.VirtualLog(); vl != nil {
			curEpoch = vl.Epoch()
		}
		if curEpoch >= req.Epoch && existing.host.Role() == role && existing.tier == req.Tier {
			return n.statusForManaged(existing), nil
		}
		return AdminPartitionStatus{}, fmt.Errorf("%w: partition %q already mounted (epoch=%d role=%s tier=%s)", controlplane.ErrConflict, req.PartitionID, curEpoch, existing.host.Role(), existing.tier)
	}
	if n.mounting[req.PartitionID] {
		n.partsMu.Unlock()
		return AdminPartitionStatus{}, fmt.Errorf("%w: partition %q mount already in progress", controlplane.ErrConflict, req.PartitionID)
	}
	// Fresh mounts at successor epochs (Epoch > 1) require an object-store
	// snapshot backend so prior-epoch state is restored before serving/tailing.
	if req.Epoch > 1 && n.objBackend == nil {
		n.partsMu.Unlock()
		return AdminPartitionStatus{}, fmt.Errorf(
			"%w: fresh mount of partition %q at epoch %d > 1 requires an object-store backend",
			virtuallog.ErrInvalidConfig, req.PartitionID, req.Epoch,
		)
	}
	n.mounting[req.PartitionID] = true
	n.partsMu.Unlock()

	mounted := false
	defer func() {
		if !mounted {
			n.partsMu.Lock()
			delete(n.mounting, req.PartitionID)
			n.partsMu.Unlock()
		}
	}()

	prefix := n.partitionPrefix(req.PartitionID, req.Prefix)
	if err := n.saveMountMeta(req.PartitionID, prefix); err != nil {
		return AdminPartitionStatus{}, err
	}
	dbDir, err := n.nextPartitionDir(req.PartitionID)
	if err != nil {
		return AdminPartitionStatus{}, err
	}

	loglet, err := n.openTierLoglet(ctx, req.PartitionID, req.Tier, req.Epoch, role == virtuallog.RoleFollower, req.SafekeeperAddrs, prefix)
	if err != nil {
		n.reclaimPartitionDir(dbDir)
		return AdminPartitionStatus{}, err
	}

	hostCfg := virtuallog.PartitionHostConfig{
		PartitionID:            req.PartitionID,
		OwnerID:                n.cfg.OwnerID,
		DBDir:                  dbDir,
		Backend:                n.objBackend,
		Prefix:                 prefix,
		Loglet:                 loglet,
		ApplyFuncFactory:       makeKVApplyFunc,
		CanBatchApply:          canBatchKVCommand,
		DefaultDBProfile:       n.dbProfile(),
		AllowNoSnapshotBackend: n.objBackend == nil,
	}

	var host *virtuallog.PartitionHost
	if role == virtuallog.RoleFollower {
		host, err = virtuallog.OpenReplicaHost(ctx, hostCfg, virtuallog.ReplicaOptions{
			PollInterval:     n.cfg.PollInterval,
			AutoStartTailing: true,
		})
	} else {
		host, err = virtuallog.OpenPartitionHost(ctx, hostCfg)
	}
	if err != nil {
		_ = loglet.Close()
		n.reclaimPartitionDir(dbDir)
		return AdminPartitionStatus{}, err
	}

	mp := &managedPartition{
		partID:            req.PartitionID,
		tier:              req.Tier,
		epoch:             req.Epoch,
		role:              role,
		dbDir:             dbDir,
		prefix:            prefix,
		host:              host,
		safekeeperAddrs:   append([]string(nil), req.SafekeeperAddrs...),
		safekeeperNodeIDs: append([]string(nil), req.SafekeeperNodeIDs...),
		lastReportTime:    time.Now(),
	}
	status := n.statusForManaged(mp)

	n.partsMu.Lock()
	delete(n.mounting, req.PartitionID)
	if n.closed {
		n.partsMu.Unlock()
		_ = host.Close()
		n.reclaimPartitionDir(dbDir)
		return AdminPartitionStatus{}, virtuallog.ErrClosed
	}
	n.partitions[req.PartitionID] = mp
	mounted = true
	n.partsMu.Unlock()

	return status, nil
}

func (n *Node) handleV1AdminPromoteReplica(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
		return
	}
	var req AdminPromoteReplicaRequest
	if err := decodeJSONBody(w, r, defaultAdminMaxBodyBytes, &req); err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	status, err := n.AdminPromoteReplica(r.Context(), req)
	if err != nil {
		writeMappedError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, status)
}

// AdminPromoteReplica promotes a warm standby PartitionHost (or performs a
// lossless seal-drain-snapshot cold-mount failover if not mounted) to primary
// at req.NextEpoch. Post-seal failures are wrapped with
// controlplane.WrapIrreversible.
func (n *Node) AdminPromoteReplica(ctx context.Context, req AdminPromoteReplicaRequest) (AdminPartitionStatus, error) {
	if err := ValidatePartitionID(req.PartitionID); err != nil {
		return AdminPartitionStatus{}, err
	}
	if !n.cfg.isDynamicControlPlane() && req.PartitionID != n.cfg.PartitionID {
		return AdminPartitionStatus{}, fmt.Errorf("%w: static single-partition node (%q) cannot dynamically promote partition %q", virtuallog.ErrInvalidConfig, n.cfg.PartitionID, req.PartitionID)
	}
	if req.NextEpoch == 0 {
		return AdminPartitionStatus{}, fmt.Errorf("%w: next_epoch must be >= 1", virtuallog.ErrInvalidConfig)
	}
	if !req.Tier.Valid() {
		return AdminPartitionStatus{}, fmt.Errorf("%w: invalid tier %q", virtuallog.ErrInvalidConfig, req.Tier)
	}

	mp := n.getPartition(req.PartitionID)
	if mp != nil {
		mp.mu.Lock()
		defer mp.mu.Unlock()
		if n.isClosed() {
			return AdminPartitionStatus{}, virtuallog.ErrClosed
		}

		// Idempotent recovery path: already promoted to >= NextEpoch!
		if mp.host.Role() == virtuallog.RolePrimary {
			if vl := mp.host.VirtualLog(); vl != nil && vl.Epoch() >= req.NextEpoch {
				if mp.pendingCutEpoch == req.NextEpoch && n.objBackend != nil {
					if err := exportNodePostPromoteCut(ctx, mp.host); err != nil {
						return AdminPartitionStatus{}, controlplane.WrapIrreversible(err)
					}
					mp.pendingCutEpoch = 0
				}
				return n.statusForManaged(mp), nil
			}
			return AdminPartitionStatus{}, fmt.Errorf("%w: partition %q is already primary at older epoch %d", controlplane.ErrConflict, req.PartitionID, mp.epoch)
		}

		vl := mp.host.VirtualLog()
		if vl == nil || vl.ActiveLoglet() == nil {
			return AdminPartitionStatus{}, virtuallog.ErrNoActiveLoglet
		}
		oldLoglet := vl.ActiveLoglet()
		prefix := mp.prefix
		if req.Prefix != "" {
			prefix = n.partitionPrefix(req.PartitionID, req.Prefix)
		}
		if err := n.saveMountMeta(req.PartitionID, prefix); err != nil {
			return AdminPartitionStatus{}, err
		}

		var (
			nextLoglet virtuallog.Loglet
			err        error
		)
		reusedNext := false
		if mp.pendingNextLoglet != nil && mp.pendingNextEpoch == req.NextEpoch {
			nextLoglet = mp.pendingNextLoglet
			reusedNext = true
		} else {
			nextLoglet, err = n.openTierLoglet(ctx, req.PartitionID, req.Tier, req.NextEpoch, false, req.SafekeeperAddrs, prefix)
			if err != nil {
				return AdminPartitionStatus{}, err
			}
		}

		if err := mp.host.PromoteToPrimary(ctx, nextLoglet); err != nil {
			curVL := mp.host.VirtualLog()
			adoptedNext := curVL != nil && (curVL.ActiveLoglet() == nextLoglet || curVL.Epoch() >= req.NextEpoch)
			if adoptedNext {
				mp.pendingNextLoglet = nextLoglet
				mp.pendingNextEpoch = req.NextEpoch
				return AdminPartitionStatus{}, controlplane.WrapIrreversible(err)
			}
			if reusedNext {
				mp.pendingNextLoglet = nil
				mp.pendingNextEpoch = 0
			}
			_ = nextLoglet.Close()
			if mp.host.Role() == virtuallog.RolePrimary || isLogletSealedOrFencedCheck(ctx, oldLoglet) {
				return AdminPartitionStatus{}, controlplane.WrapIrreversible(err)
			}
			return AdminPartitionStatus{}, err
		}

		mp.pendingNextLoglet = nil
		mp.pendingNextEpoch = 0
		mp.role = virtuallog.RolePrimary
		mp.epoch = req.NextEpoch
		mp.tier = req.Tier
		mp.safekeeperAddrs = append([]string(nil), req.SafekeeperAddrs...)
		mp.safekeeperNodeIDs = append([]string(nil), req.SafekeeperNodeIDs...)
		if oldLoglet != nil && oldLoglet != nextLoglet {
			mp.retiredLoglets = append(mp.retiredLoglets, oldLoglet)
		}

		// Publish durable post-promote snapshot cut when an object store is
		// configured so future cold-mounts or replacement standbys see all
		// drained predecessor-epoch writes.
		if n.objBackend != nil {
			mp.pendingCutEpoch = req.NextEpoch
			if err := exportNodePostPromoteCut(ctx, mp.host); err != nil {
				return AdminPartitionStatus{}, controlplane.WrapIrreversible(err)
			}
			mp.pendingCutEpoch = 0
		}

		return n.statusForManaged(mp), nil
	}

	// Cold-mount failover (partition was NOT mounted as a warm standby on this node).
	// Fail closed BEFORE sealing any predecessor epoch when no object-store
	// backend is configured, because an unmounted cold-mount cannot export or
	// restore predecessor state without a shared snapshot backend.
	if (req.NextEpoch > 1 || (req.PrevEpoch > 0 && req.PrevEpoch < req.NextEpoch)) && n.objBackend == nil {
		return AdminPartitionStatus{}, fmt.Errorf(
			"%w: unmounted failover for partition %q (epoch %d -> %d) requires an object-store backend",
			virtuallog.ErrInvalidConfig, req.PartitionID, req.PrevEpoch, req.NextEpoch,
		)
	}

	n.partsMu.Lock()
	if n.closed {
		n.partsMu.Unlock()
		return AdminPartitionStatus{}, virtuallog.ErrClosed
	}
	if n.mounting[req.PartitionID] {
		n.partsMu.Unlock()
		return AdminPartitionStatus{}, fmt.Errorf("%w: partition %q mount already in progress", controlplane.ErrConflict, req.PartitionID)
	}
	n.mounting[req.PartitionID] = true
	n.partsMu.Unlock()

	mounted := false
	defer func() {
		if !mounted {
			n.partsMu.Lock()
			delete(n.mounting, req.PartitionID)
			n.partsMu.Unlock()
		}
	}()

	prefix := n.partitionPrefix(req.PartitionID, req.Prefix)
	if err := n.saveMountMeta(req.PartitionID, prefix); err != nil {
		return AdminPartitionStatus{}, err
	}
	latestSnap, hasLatestSnap, snapErr := n.loadSnapshotManifest(ctx, prefix)
	if snapErr != nil {
		return AdminPartitionStatus{}, fmt.Errorf("read latest snapshot manifest before promote: %w", snapErr)
	}
	successorSnapExists := hasLatestSnap && latestSnap.ConsensusEpoch >= req.NextEpoch
	var nextLoglet virtuallog.Loglet

	if req.Tier == controlplane.TierCold {
		if n.objBackend == nil {
			return AdminPartitionStatus{}, fmt.Errorf("%w: cold tier requires object-store backend on node %q", virtuallog.ErrInvalidConfig, n.cfg.ControlPlaneNodeID)
		}

		// Check before fencing whether a predecessor Cold epoch manifest exists.
		hasPrevManifest := false
		if !successorSnapExists && req.PrevEpoch > 0 && req.PrevEpoch < req.NextEpoch {
			if _, statErr := n.objBackend.Stat(ctx, s3cas.EpochManifestKey(prefix)); statErr == nil {
				hasPrevManifest = true
			} else if !errors.Is(statErr, objstore.ErrNotFound) {
				return AdminPartitionStatus{}, fmt.Errorf("stat predecessor cold epoch manifest: %w", statErr)
			} else if _, sStatErr := n.objBackend.Stat(ctx, s3cas.SealedEpochManifestKey(prefix, req.PrevEpoch)); sStatErr == nil {
				hasPrevManifest = true
			} else if !errors.Is(sStatErr, objstore.ErrNotFound) {
				return AdminPartitionStatus{}, fmt.Errorf("stat sealed predecessor cold epoch %d manifest: %w", req.PrevEpoch, sStatErr)
			}
		}

		// Opening NextEpoch via s3cas.Open atomically CAS-fences an unsealed
		// predecessor epoch owned by a crashed primary (different OwnerID) and
		// archives it into sealed_epoch_<PrevEpoch>.json + PrevSealed.
		var err error
		nextLoglet, err = s3cas.Open(ctx, s3cas.Config{
			PartitionID: req.PartitionID,
			Epoch:       req.NextEpoch,
			OwnerID:     n.cfg.OwnerID,
			Prefix:      prefix,
			Backend:     n.objBackend,
		})
		if err != nil {
			wrapped := fmt.Errorf("open successor cold epoch %d loglet: %w", req.NextEpoch, err)
			checkCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
			active, checkErr := n.isColdEpochActiveInObjStore(checkCtx, prefix, req.NextEpoch)
			cancel()
			if checkErr != nil || active {
				return AdminPartitionStatus{}, controlplane.WrapIrreversible(wrapped)
			}
			return AdminPartitionStatus{}, wrapped
		}

		// From this point on, PrevEpoch is irreversibly fenced by NextEpoch.
		if !successorSnapExists && req.PrevEpoch > 0 && req.PrevEpoch < req.NextEpoch && hasPrevManifest {
			archivedLoglet, aerr := openArchivedS3CASLoglet(ctx, n.objBackend, prefix, req.PartitionID, req.PrevEpoch)
			if aerr != nil {
				_ = nextLoglet.Close()
				return AdminPartitionStatus{}, controlplane.WrapIrreversible(fmt.Errorf("open archived predecessor cold epoch %d: %w", req.PrevEpoch, aerr))
			}
			sealedWM, wmErr := archivedLoglet.Watermark(ctx)
			if wmErr != nil {
				_ = archivedLoglet.Close()
				_ = nextLoglet.Close()
				return AdminPartitionStatus{}, controlplane.WrapIrreversible(fmt.Errorf("read archived cold epoch %d watermark: %w", req.PrevEpoch, wmErr))
			}
			if sealedWM.Index > 0 {
				if recErr := n.exportSealedRecoverySnapshot(ctx, req.PartitionID, prefix, archivedLoglet, sealedWM); recErr != nil {
					_ = archivedLoglet.Close()
					_ = nextLoglet.Close()
					return AdminPartitionStatus{}, controlplane.WrapIrreversible(recErr)
				}
			}
			_ = archivedLoglet.Close()
		}
	} else {
		if !successorSnapExists && req.PrevEpoch > 0 && req.PrevEpoch < req.NextEpoch {
			prevAddrs := req.PrevSafekeeperAddrs
			if len(prevAddrs) == 0 {
				prevAddrs = req.SafekeeperAddrs
			}
			oldLoglet, err := n.openTierLoglet(ctx, req.PartitionID, req.Tier, req.PrevEpoch, false, prevAddrs, prefix)
			if err != nil {
				return AdminPartitionStatus{}, fmt.Errorf("open predecessor epoch %d loglet: %w", req.PrevEpoch, err)
			}
			sealedIdx, sealErr := oldLoglet.Seal(ctx)
			if sealErr != nil && !errors.Is(sealErr, virtuallog.ErrEpochSealed) {
				fenced := isLogletSealedOrFencedCheck(ctx, oldLoglet)
				_ = oldLoglet.Close()
				wrapped := fmt.Errorf("seal predecessor epoch %d before cold-mount failover: %w", req.PrevEpoch, sealErr)
				if fenced {
					return AdminPartitionStatus{}, controlplane.WrapIrreversible(wrapped)
				}
				return AdminPartitionStatus{}, wrapped
			}
			sealedWM, wmErr := oldLoglet.Watermark(ctx)
			if wmErr != nil {
				_ = oldLoglet.Close()
				return AdminPartitionStatus{}, controlplane.WrapIrreversible(fmt.Errorf("read sealed watermark epoch %d: %w", req.PrevEpoch, wmErr))
			}
			if sealedWM.Epoch == 0 {
				sealedWM.Epoch = req.PrevEpoch
			}
			if sealedIdx > sealedWM.Index {
				sealedWM.Index = sealedIdx
			}
			if sealedWM.Index > 0 {
				if recErr := n.exportSealedRecoverySnapshot(ctx, req.PartitionID, prefix, oldLoglet, sealedWM); recErr != nil {
					_ = oldLoglet.Close()
					return AdminPartitionStatus{}, controlplane.WrapIrreversible(recErr)
				}
			}
			_ = oldLoglet.Close()
		}

		var err error
		nextLoglet, err = n.openTierLoglet(ctx, req.PartitionID, req.Tier, req.NextEpoch, false, req.SafekeeperAddrs, prefix)
		if err != nil {
			return AdminPartitionStatus{}, controlplane.WrapIrreversible(err)
		}
	}

	dbDir, err := n.nextPartitionDir(req.PartitionID)
	if err != nil {
		_ = nextLoglet.Close()
		return AdminPartitionStatus{}, controlplane.WrapIrreversible(err)
	}
	host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            req.PartitionID,
		OwnerID:                n.cfg.OwnerID,
		DBDir:                  dbDir,
		Backend:                n.objBackend,
		Prefix:                 prefix,
		Loglet:                 nextLoglet,
		ApplyFuncFactory:       makeKVApplyFunc,
		CanBatchApply:          canBatchKVCommand,
		DefaultDBProfile:       n.dbProfile(),
		AllowNoSnapshotBackend: n.objBackend == nil,
	})
	if err != nil {
		_ = nextLoglet.Close()
		n.reclaimPartitionDir(dbDir)
		return AdminPartitionStatus{}, controlplane.WrapIrreversible(err)
	}

	mp = &managedPartition{
		partID:            req.PartitionID,
		tier:              req.Tier,
		epoch:             req.NextEpoch,
		role:              virtuallog.RolePrimary,
		dbDir:             dbDir,
		prefix:            prefix,
		host:              host,
		safekeeperAddrs:   append([]string(nil), req.SafekeeperAddrs...),
		safekeeperNodeIDs: append([]string(nil), req.SafekeeperNodeIDs...),
		lastReportTime:    time.Now(),
	}
	status := n.statusForManaged(mp)

	n.partsMu.Lock()
	delete(n.mounting, req.PartitionID)
	if n.closed {
		n.partsMu.Unlock()
		_ = host.Close()
		n.reclaimPartitionDir(dbDir)
		return AdminPartitionStatus{}, virtuallog.ErrClosed
	}
	n.partitions[req.PartitionID] = mp
	mounted = true
	n.partsMu.Unlock()

	return status, nil
}

func (n *Node) loadSnapshotManifest(ctx context.Context, prefix string) (*objstore.SnapshotManifest, bool, error) {
	if n.objBackend == nil {
		return nil, false, nil
	}
	raw, err := n.objBackend.Get(ctx, path.Join(prefix, objstore.DefaultManifestFileName))
	if err != nil {
		if errors.Is(err, objstore.ErrNotFound) {
			return nil, false, nil
		}
		return nil, false, err
	}
	var snap objstore.SnapshotManifest
	if err := json.Unmarshal(raw, &snap); err != nil {
		return nil, false, fmt.Errorf("decode snapshot manifest: %w", err)
	}
	return &snap, true, nil
}

func (n *Node) exportSealedRecoverySnapshot(
	ctx context.Context,
	partID string,
	prefix string,
	sealedLoglet virtuallog.Loglet,
	sealedWM replication.Watermark,
) error {
	if snap, ok, err := n.loadSnapshotManifest(ctx, prefix); err != nil {
		return fmt.Errorf("read snapshot manifest before sealed recovery: %w", err)
	} else if ok && (snap.ConsensusEpoch > sealedWM.Epoch || (snap.ConsensusEpoch == sealedWM.Epoch && snap.ConsensusIndex >= sealedWM.Index)) {
		return nil
	}
	recDir, err := n.nextPartitionDir(partID)
	if err != nil {
		return err
	}
	recHost, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:      partID,
		OwnerID:          n.cfg.OwnerID,
		DBDir:            recDir,
		Backend:          n.objBackend,
		Prefix:           prefix,
		Loglet:           sealedLoglet,
		ApplyFuncFactory: makeKVApplyFunc,
		CanBatchApply:    canBatchKVCommand,
		DefaultDBProfile: n.dbProfile(),
	})
	if err != nil {
		n.reclaimPartitionDir(recDir)
		return fmt.Errorf("open cold recovery host epoch %d: %w", sealedWM.Epoch, err)
	}
	recWM, werr := recHost.Watermark()
	if werr == nil && (recWM.Epoch < sealedWM.Epoch || (recWM.Epoch == sealedWM.Epoch && recWM.Index < sealedWM.Index)) {
		werr = fmt.Errorf("incomplete predecessor recovery: applied %+v < sealed %+v", recWM, sealedWM)
	}
	if werr == nil {
		_, _, werr = recHost.CheckpointCut(ctx)
	}
	_ = recHost.CloseLocalOnly()
	n.reclaimPartitionDir(recDir)
	return werr
}

func exportNodePostPromoteCut(ctx context.Context, primary *virtuallog.PartitionHost) error {
	wm, err := primary.Watermark()
	if err != nil {
		return fmt.Errorf("read promoted primary watermark before snapshot cut: %w", err)
	}
	if wm.Index == 0 {
		return nil
	}
	if _, _, err := primary.CheckpointCut(ctx); err != nil {
		return fmt.Errorf("export post-promote snapshot cut: %w", err)
	}
	return nil
}

func (n *Node) handleV1AdminFollowEpoch(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
		return
	}
	var req AdminFollowEpochRequest
	if err := decodeJSONBody(w, r, defaultAdminMaxBodyBytes, &req); err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	status, err := n.AdminFollowEpoch(r.Context(), req)
	if err != nil {
		writeMappedError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, status)
}

// AdminFollowEpoch transitions a mounted warm standby PartitionHost to req.NextEpoch.
func (n *Node) AdminFollowEpoch(ctx context.Context, req AdminFollowEpochRequest) (AdminPartitionStatus, error) {
	if err := ValidatePartitionID(req.PartitionID); err != nil {
		return AdminPartitionStatus{}, err
	}
	if req.NextEpoch == 0 {
		return AdminPartitionStatus{}, fmt.Errorf("%w: next_epoch must be >= 1", virtuallog.ErrInvalidConfig)
	}
	mp := n.getPartition(req.PartitionID)
	if mp == nil {
		return AdminPartitionStatus{}, fmt.Errorf("%w: partition %q not mounted", controlplane.ErrNotFound, req.PartitionID)
	}

	mp.mu.Lock()
	defer mp.mu.Unlock()
	if n.isClosed() {
		return AdminPartitionStatus{}, virtuallog.ErrClosed
	}
	if mp.host.Role() != virtuallog.RoleFollower {
		return AdminPartitionStatus{}, fmt.Errorf("%w: follow-epoch requires follower role (current=%s)", virtuallog.ErrInvalidConfig, mp.host.Role())
	}
	vl := mp.host.VirtualLog()
	if vl == nil || vl.ActiveLoglet() == nil {
		return AdminPartitionStatus{}, virtuallog.ErrNoActiveLoglet
	}
	if vl.Epoch() >= req.NextEpoch {
		return n.statusForManaged(mp), nil
	}

	tier := req.Tier
	if tier == "" {
		tier = mp.tier
	}
	skAddrs := req.SafekeeperAddrs
	if len(skAddrs) == 0 {
		skAddrs = mp.safekeeperAddrs
	}
	oldLoglet := vl.ActiveLoglet()
	nextLoglet, err := n.openTierLoglet(ctx, req.PartitionID, tier, req.NextEpoch, true, skAddrs, mp.prefix)
	if err != nil {
		return AdminPartitionStatus{}, err
	}

	waitForSeal := true
	if req.WaitForSeal != nil {
		waitForSeal = *req.WaitForSeal
	}
	if waitForSeal {
		if lwr, ok := oldLoglet.(virtuallog.LinearizableWatermarkReader); ok {
			waitCtx, cancel := context.WithTimeout(ctx, defaultFollowSealWait)
			defer cancel()
			for {
				_, lerr := lwr.LinearizableWatermark(waitCtx)
				if errors.Is(lerr, virtuallog.ErrEpochSealed) || errors.Is(lerr, virtuallog.ErrFenced) {
					break
				}
				if waitCtx.Err() != nil {
					break
				}
				timer := time.NewTimer(followSealPollInterval)
				select {
				case <-waitCtx.Done():
					timer.Stop()
				case <-timer.C:
				}
				if waitCtx.Err() != nil {
					break
				}
			}
		}
	}

	if err := mp.host.FollowEpoch(ctx, nextLoglet); err != nil {
		if cur := mp.host.VirtualLog(); cur == nil || cur.ActiveLoglet() != nextLoglet {
			_ = nextLoglet.Close()
		}
		return AdminPartitionStatus{}, err
	}
	mp.epoch = req.NextEpoch
	mp.tier = tier
	mp.safekeeperAddrs = append([]string(nil), skAddrs...)
	if len(req.SafekeeperNodeIDs) > 0 {
		mp.safekeeperNodeIDs = append([]string(nil), req.SafekeeperNodeIDs...)
	}
	if oldLoglet != nil && oldLoglet != nextLoglet {
		mp.retiredLoglets = append(mp.retiredLoglets, oldLoglet)
	}
	return n.statusForManaged(mp), nil
}

func (n *Node) handleV1AdminDemoteToCold(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
		return
	}
	var req AdminDemoteToColdRequest
	if err := decodeJSONBody(w, r, defaultAdminMaxBodyBytes, &req); err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	status, err := n.AdminDemoteToCold(r.Context(), req)
	if err != nil {
		writeMappedError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, status)
}

func (n *Node) isColdEpochActiveInObjStore(ctx context.Context, prefix string, targetEpoch uint64) (bool, error) {
	if n.objBackend == nil || targetEpoch == 0 {
		return false, nil
	}
	raw, err := n.objBackend.Get(ctx, s3cas.EpochManifestKey(prefix))
	if err != nil {
		if errors.Is(err, objstore.ErrNotFound) {
			return false, nil
		}
		return false, err
	}
	var m s3cas.EpochManifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return false, fmt.Errorf("decode cold epoch manifest: %w", err)
	}
	return m.Epoch >= targetEpoch, nil
}

func (n *Node) isColdToHotHandoffCutComplete(ctx context.Context, prefix string, prevEpoch uint64) (bool, error) {
	if n.objBackend == nil || prevEpoch == 0 {
		return false, nil
	}
	raw, err := n.objBackend.Get(ctx, s3cas.EpochManifestKey(prefix))
	if err != nil {
		if errors.Is(err, objstore.ErrNotFound) {
			return false, nil
		}
		return false, err
	}
	var m s3cas.EpochManifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return false, fmt.Errorf("decode cold epoch manifest: %w", err)
	}
	if m.Epoch != prevEpoch || !m.Sealed {
		return false, nil
	}
	if m.LastIndex == 0 {
		return true, nil
	}
	snapRaw, err := n.objBackend.Get(ctx, path.Join(prefix, objstore.DefaultManifestFileName))
	if err != nil {
		if errors.Is(err, objstore.ErrNotFound) {
			return false, nil
		}
		return false, err
	}
	var snap objstore.SnapshotManifest
	if err := json.Unmarshal(snapRaw, &snap); err != nil {
		return false, fmt.Errorf("decode snapshot manifest: %w", err)
	}
	return snap.ConsensusEpoch > prevEpoch || (snap.ConsensusEpoch == prevEpoch && snap.ConsensusIndex >= m.LastIndex), nil
}

// AdminDemoteToCold transitions a mounted Hot primary PartitionHost to Cold
// (s3cas) at req.NextEpoch, wrapping post-seal failures with WrapIrreversible.
// If the primary restarted mid-migration and the partition is not yet mounted,
// AdminDemoteToCold auto-mounts it idempotently (at Cold NextEpoch if already
// switched, or at Hot PrevEpoch before executing Demote).
func (n *Node) AdminDemoteToCold(ctx context.Context, req AdminDemoteToColdRequest) (AdminPartitionStatus, error) {
	if err := ValidatePartitionID(req.PartitionID); err != nil {
		return AdminPartitionStatus{}, err
	}
	if req.NextEpoch == 0 {
		return AdminPartitionStatus{}, fmt.Errorf("%w: next_epoch must be >= 1", virtuallog.ErrInvalidConfig)
	}
	if n.objBackend == nil {
		return AdminPartitionStatus{}, fmt.Errorf("%w: demote-to-cold requires object-store backend", virtuallog.ErrInvalidConfig)
	}
	prefix := n.partitionPrefix(req.PartitionID, req.Prefix)
	mp := n.getPartition(req.PartitionID)
	if mp == nil {
		coldReady, cerr := n.isColdEpochActiveInObjStore(ctx, prefix, req.NextEpoch)
		if cerr != nil {
			return AdminPartitionStatus{}, cerr
		}
		if coldReady {
			status, merr := n.AdminMount(ctx, AdminMountRequest{
				PartitionID: req.PartitionID,
				Epoch:       req.NextEpoch,
				Tier:        controlplane.TierCold,
				Role:        virtuallog.RolePrimary,
				Prefix:      prefix,
			})
			if merr != nil {
				return AdminPartitionStatus{}, controlplane.WrapIrreversible(merr)
			}
			return status, nil
		}
		prevEpoch := req.PrevEpoch
		if prevEpoch == 0 && req.NextEpoch > 1 {
			prevEpoch = req.NextEpoch - 1
		}
		if prevEpoch == 0 || len(req.PrevSafekeeperAddrs) == 0 {
			return AdminPartitionStatus{}, fmt.Errorf("%w: partition %q not mounted", controlplane.ErrNotFound, req.PartitionID)
		}
		if _, merr := n.AdminMount(ctx, AdminMountRequest{
			PartitionID:     req.PartitionID,
			Epoch:           prevEpoch,
			Tier:            controlplane.TierHot,
			Role:            virtuallog.RolePrimary,
			SafekeeperAddrs: req.PrevSafekeeperAddrs,
			Prefix:          prefix,
		}); merr != nil {
			return AdminPartitionStatus{}, fmt.Errorf("auto-mount hot epoch %d before demote-to-cold: %w", prevEpoch, merr)
		}
		mp = n.getPartition(req.PartitionID)
		if mp == nil {
			return AdminPartitionStatus{}, fmt.Errorf("%w: partition %q not mounted", controlplane.ErrNotFound, req.PartitionID)
		}
	}

	mp.mu.Lock()
	defer mp.mu.Unlock()
	if n.isClosed() {
		return AdminPartitionStatus{}, virtuallog.ErrClosed
	}

	if vl := mp.host.VirtualLog(); vl != nil && vl.Epoch() >= req.NextEpoch && vl.Tier() == virtuallog.TierColdS3CAS {
		mp.tier = controlplane.TierCold
		mp.epoch = vl.Epoch()
		mp.safekeeperAddrs = nil
		mp.safekeeperNodeIDs = nil
		if mp.pendingReplay {
			if _, serr := mp.host.SyncOnce(ctx); serr != nil {
				return AdminPartitionStatus{}, controlplane.WrapIrreversible(fmt.Errorf("finish post-demote replay epoch %d: %w", vl.Epoch(), serr))
			}
			mp.pendingReplay = false
		}
		return n.statusForManaged(mp), nil
	}

	if req.Prefix == "" && mp.prefix != "" {
		prefix = mp.prefix
	}
	if err := n.saveMountMeta(req.PartitionID, prefix); err != nil {
		return AdminPartitionStatus{}, err
	}
	var oldLoglet virtuallog.Loglet
	if vl := mp.host.VirtualLog(); vl != nil {
		oldLoglet = vl.ActiveLoglet()
	}

	desc, err := mp.host.Demote(ctx, func(fctx context.Context, ep uint64) (virtuallog.Loglet, error) {
		if ep != req.NextEpoch {
			return nil, fmt.Errorf("%w: expected next_epoch %d, got %d", virtuallog.ErrInvalidConfig, req.NextEpoch, ep)
		}
		return s3cas.Open(fctx, s3cas.Config{
			PartitionID: req.PartitionID,
			Epoch:       ep,
			OwnerID:     n.cfg.OwnerID,
			Prefix:      prefix,
			Backend:     n.objBackend,
		})
	})
	if err != nil {
		vl := mp.host.VirtualLog()
		if vl != nil && vl.Epoch() >= req.NextEpoch && vl.Tier() == virtuallog.TierColdS3CAS {
			mp.tier = controlplane.TierCold
			mp.epoch = vl.Epoch()
			mp.safekeeperAddrs = nil
			mp.safekeeperNodeIDs = nil
			mp.pendingReplay = true
			return AdminPartitionStatus{}, controlplane.WrapIrreversible(err)
		}
		if (vl != nil && (vl.Descriptor().Sealed || vl.Epoch() >= req.NextEpoch)) || isLogletSealedOrFencedCheck(ctx, oldLoglet) {
			return AdminPartitionStatus{}, controlplane.WrapIrreversible(err)
		}
		return AdminPartitionStatus{}, err
	}
	if desc.Epoch != req.NextEpoch || desc.Tier != virtuallog.TierColdS3CAS {
		return AdminPartitionStatus{}, controlplane.WrapIrreversible(fmt.Errorf("unexpected demote descriptor: %+v", desc))
	}

	mp.tier = controlplane.TierCold
	mp.epoch = desc.Epoch
	mp.safekeeperAddrs = nil
	mp.safekeeperNodeIDs = nil
	mp.pendingReplay = false
	if oldLoglet != nil {
		mp.retiredLoglets = append(mp.retiredLoglets, oldLoglet)
	}
	return n.statusForManaged(mp), nil
}

func (n *Node) handleV1AdminPromoteToHot(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
		return
	}
	var req AdminPromoteToHotRequest
	if err := decodeJSONBody(w, r, defaultAdminMaxBodyBytes, &req); err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	status, err := n.AdminPromoteToHot(r.Context(), req)
	if err != nil {
		writeMappedError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, status)
}

// AdminPromoteToHot transitions a mounted Cold primary PartitionHost to Hot
// (RemoteSafekeeperLoglet) at req.NextEpoch, wrapping post-seal failures with
// WrapIrreversible. If the primary restarted mid-migration and the partition is
// not yet mounted, AdminPromoteToHot auto-mounts it idempotently (at Hot
// NextEpoch if the Cold seal+snapshot cut already completed, or at Cold
// PrevEpoch before executing Promote).
func (n *Node) AdminPromoteToHot(ctx context.Context, req AdminPromoteToHotRequest) (AdminPartitionStatus, error) {
	if err := ValidatePartitionID(req.PartitionID); err != nil {
		return AdminPartitionStatus{}, err
	}
	if req.NextEpoch == 0 {
		return AdminPartitionStatus{}, fmt.Errorf("%w: next_epoch must be >= 1", virtuallog.ErrInvalidConfig)
	}
	if len(req.SafekeeperAddrs) == 0 {
		return AdminPartitionStatus{}, fmt.Errorf("%w: safekeeper_addrs is empty", virtuallog.ErrInvalidConfig)
	}
	prefix := n.partitionPrefix(req.PartitionID, req.Prefix)
	mp := n.getPartition(req.PartitionID)
	if mp == nil {
		if n.objBackend == nil {
			return AdminPartitionStatus{}, fmt.Errorf("%w: partition %q not mounted", controlplane.ErrNotFound, req.PartitionID)
		}
		prevEpoch := req.PrevEpoch
		if prevEpoch == 0 && req.NextEpoch > 1 {
			prevEpoch = req.NextEpoch - 1
		}
		if prevEpoch == 0 {
			return AdminPartitionStatus{}, fmt.Errorf("%w: partition %q not mounted", controlplane.ErrNotFound, req.PartitionID)
		}
		handoffDone, herr := n.isColdToHotHandoffCutComplete(ctx, prefix, prevEpoch)
		if herr != nil {
			return AdminPartitionStatus{}, herr
		}
		if handoffDone {
			status, merr := n.AdminMount(ctx, AdminMountRequest{
				PartitionID:       req.PartitionID,
				Epoch:             req.NextEpoch,
				Tier:              controlplane.TierHot,
				Role:              virtuallog.RolePrimary,
				SafekeeperAddrs:   req.SafekeeperAddrs,
				SafekeeperNodeIDs: req.SafekeeperNodeIDs,
				Prefix:            prefix,
			})
			if merr != nil {
				return AdminPartitionStatus{}, controlplane.WrapIrreversible(merr)
			}
			return status, nil
		}
		if _, merr := n.AdminMount(ctx, AdminMountRequest{
			PartitionID: req.PartitionID,
			Epoch:       prevEpoch,
			Tier:        controlplane.TierCold,
			Role:        virtuallog.RolePrimary,
			Prefix:      prefix,
		}); merr != nil {
			return AdminPartitionStatus{}, fmt.Errorf("auto-mount cold epoch %d before promote-to-hot: %w", prevEpoch, merr)
		}
		mp = n.getPartition(req.PartitionID)
		if mp == nil {
			return AdminPartitionStatus{}, fmt.Errorf("%w: partition %q not mounted", controlplane.ErrNotFound, req.PartitionID)
		}
	}

	mp.mu.Lock()
	defer mp.mu.Unlock()
	if n.isClosed() {
		return AdminPartitionStatus{}, virtuallog.ErrClosed
	}

	if req.Prefix == "" && mp.prefix != "" {
		prefix = mp.prefix
	}
	if err := n.saveMountMeta(req.PartitionID, prefix); err != nil {
		return AdminPartitionStatus{}, err
	}

	if vl := mp.host.VirtualLog(); vl != nil && vl.Epoch() >= req.NextEpoch && vl.Tier() == virtuallog.TierHotSafekeeper {
		mp.tier = controlplane.TierHot
		mp.epoch = vl.Epoch()
		mp.safekeeperAddrs = append([]string(nil), req.SafekeeperAddrs...)
		mp.safekeeperNodeIDs = append([]string(nil), req.SafekeeperNodeIDs...)
		if mp.pendingReplay {
			if _, serr := mp.host.SyncOnce(ctx); serr != nil {
				return AdminPartitionStatus{}, controlplane.WrapIrreversible(fmt.Errorf("finish post-promote replay epoch %d: %w", vl.Epoch(), serr))
			}
			mp.pendingReplay = false
		}
		return n.statusForManaged(mp), nil
	}

	var oldLoglet virtuallog.Loglet
	if vl := mp.host.VirtualLog(); vl != nil {
		oldLoglet = vl.ActiveLoglet()
	}

	desc, err := mp.host.Promote(ctx, func(fctx context.Context, ep uint64) (virtuallog.Loglet, error) {
		if ep != req.NextEpoch {
			return nil, fmt.Errorf("%w: expected next_epoch %d, got %d", virtuallog.ErrInvalidConfig, req.NextEpoch, ep)
		}
		return NewRemoteSafekeeperLoglet(fctx, RemoteSafekeeperConfig{
			PartitionID: req.PartitionID,
			Epoch:       ep,
			Addrs:       req.SafekeeperAddrs,
		})
	})
	if err != nil {
		vl := mp.host.VirtualLog()
		if vl != nil && vl.Epoch() >= req.NextEpoch && vl.Tier() == virtuallog.TierHotSafekeeper {
			mp.tier = controlplane.TierHot
			mp.epoch = vl.Epoch()
			mp.safekeeperAddrs = append([]string(nil), req.SafekeeperAddrs...)
			mp.safekeeperNodeIDs = append([]string(nil), req.SafekeeperNodeIDs...)
			mp.pendingReplay = true
			return AdminPartitionStatus{}, controlplane.WrapIrreversible(err)
		}
		if (vl != nil && (vl.Descriptor().Sealed || vl.Epoch() >= req.NextEpoch)) || isLogletSealedOrFencedCheck(ctx, oldLoglet) {
			return AdminPartitionStatus{}, controlplane.WrapIrreversible(err)
		}
		return AdminPartitionStatus{}, err
	}
	if desc.Epoch != req.NextEpoch || desc.Tier != virtuallog.TierHotSafekeeper {
		return AdminPartitionStatus{}, controlplane.WrapIrreversible(fmt.Errorf("unexpected promote descriptor: %+v", desc))
	}

	mp.tier = controlplane.TierHot
	mp.epoch = desc.Epoch
	mp.safekeeperAddrs = append([]string(nil), req.SafekeeperAddrs...)
	mp.safekeeperNodeIDs = append([]string(nil), req.SafekeeperNodeIDs...)
	mp.pendingReplay = false
	_ = n.saveMountMeta(req.PartitionID, mp.prefix)
	if oldLoglet != nil {
		mp.retiredLoglets = append(mp.retiredLoglets, oldLoglet)
	}
	return n.statusForManaged(mp), nil
}

func (n *Node) handleV1AdminRemoveReplica(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
		return
	}
	var req AdminRemoveReplicaRequest
	if err := decodeJSONBody(w, r, defaultAdminMaxBodyBytes, &req); err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	if err := n.AdminRemoveReplica(r.Context(), req.PartitionID); err != nil {
		writeMappedError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "partition_id": req.PartitionID})
}

// AdminRemoveReplica stops, closes, and reclaims the local directory of a
// mounted partition replica on this Node. Idempotent if not mounted.
func (n *Node) AdminRemoveReplica(_ context.Context, partID string) error {
	if err := ValidatePartitionID(partID); err != nil {
		return err
	}
	n.partsMu.Lock()
	mp, ok := n.partitions[partID]
	if ok {
		delete(n.partitions, partID)
	}
	n.partsMu.Unlock()
	if !ok || mp == nil {
		return nil
	}

	mp.mu.Lock()
	defer mp.mu.Unlock()
	var closeErr error
	if mp.host != nil {
		mp.host.StopTailing()
		if err := mp.host.Close(); err != nil && !errors.Is(err, virtuallog.ErrClosed) {
			closeErr = err
		}
	}
	for _, l := range mp.retiredLoglets {
		if l != nil {
			_ = l.Close()
		}
	}
	mp.retiredLoglets = nil
	if mp.pendingNextLoglet != nil {
		_ = mp.pendingNextLoglet.Close()
		mp.pendingNextLoglet = nil
	}
	if closeErr == nil {
		n.reclaimPartitionDir(mp.dbDir)
	}
	return closeErr
}

func (n *Node) handleV1AdminCheckpointCut(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
		return
	}
	var req AdminCheckpointCutRequest
	if err := decodeJSONBody(w, r, defaultAdminMaxBodyBytes, &req); err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	if err := ValidatePartitionID(req.PartitionID); err != nil {
		writeMappedError(w, err)
		return
	}
	mp := n.getPartition(req.PartitionID)
	if mp == nil {
		writeMappedError(w, fmt.Errorf("%w: partition %q not mounted", controlplane.ErrNotFound, req.PartitionID))
		return
	}
	mp.mu.Lock()
	defer mp.mu.Unlock()
	manifest, etag, err := mp.host.CheckpointCut(r.Context())
	if err != nil {
		writeMappedError(w, err)
		return
	}
	wm, err := mp.host.Watermark()
	if err != nil {
		writeMappedError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, CheckpointResponse{
		Manifest:  manifest,
		ETag:      etag,
		Watermark: wm,
	})
}

func (n *Node) handleV1AdminUpdateSafekeepers(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
		return
	}
	var req AdminUpdateSafekeepersRequest
	if err := decodeJSONBody(w, r, defaultAdminMaxBodyBytes, &req); err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	if err := ValidatePartitionID(req.PartitionID); err != nil {
		writeMappedError(w, err)
		return
	}
	mp := n.getPartition(req.PartitionID)
	if mp == nil {
		writeMappedError(w, fmt.Errorf("%w: partition %q not mounted", controlplane.ErrNotFound, req.PartitionID))
		return
	}
	mp.mu.Lock()
	defer mp.mu.Unlock()
	if vl := mp.host.VirtualLog(); vl != nil {
		if req.Epoch > 0 && vl.Epoch() != req.Epoch {
			writeMappedError(w, fmt.Errorf("%w: partition %q epoch %d != requested %d", virtuallog.ErrStaleEpoch, req.PartitionID, vl.Epoch(), req.Epoch))
			return
		}
		if rsl, ok := vl.ActiveLoglet().(*RemoteSafekeeperLoglet); ok {
			if err := rsl.SetAddrs(req.SafekeeperAddrs); err != nil {
				writeMappedError(w, err)
				return
			}
		}
	}
	mp.safekeeperAddrs = append([]string(nil), req.SafekeeperAddrs...)
	if len(req.SafekeeperNodeIDs) > 0 {
		mp.safekeeperNodeIDs = append([]string(nil), req.SafekeeperNodeIDs...)
	}
	writeJSON(w, http.StatusOK, n.statusForManaged(mp))
}

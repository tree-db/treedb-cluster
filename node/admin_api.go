package node

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"treedb.dev/objstore"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/loglet/s3cas"
	"github.com/tree-db/treedb-distributed/loglet/safekeeper"
	"github.com/tree-db/treedb-distributed/transport/tcp"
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
	StartKey          []byte            `json:"start_key,omitempty"`
	EndKey            []byte            `json:"end_key,omitempty"`
	RangeBoundsSet    bool              `json:"range_bounds_set,omitempty"`
	RangeEpoch        uint64            `json:"range_epoch,omitempty"`
	PeerStreamAddrs   []string          `json:"peer_stream_addrs,omitempty"`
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
	StartKey            []byte            `json:"start_key,omitempty"`
	EndKey              []byte            `json:"end_key,omitempty"`
	RangeBoundsSet      bool              `json:"range_bounds_set,omitempty"`
	RangeEpoch          uint64            `json:"range_epoch,omitempty"`
	PeerStreamAddrs     []string          `json:"peer_stream_addrs,omitempty"`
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
			Client:      n.tls.safekeeperHTTPClient(),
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

	hasRangeBounds := req.RangeBoundsSet || len(req.StartKey) > 0 || len(req.EndKey) > 0
	var rangeBoundsPtr *replication.RangeBounds
	if hasRangeBounds {
		b := replication.RangeBounds{StartKey: req.StartKey, EndKey: req.EndKey}
		if err := b.Validate(); err != nil {
			return AdminPartitionStatus{}, fmt.Errorf("%w: invalid range bounds: %v", virtuallog.ErrInvalidConfig, err)
		}
		rangeBoundsPtr = &b
	}
	useZeroS3P2PRange := n.objBackend == nil && req.Tier != controlplane.TierCold && hasRangeBounds && len(req.PeerStreamAddrs) > 0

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
	// Fresh mounts at successor epochs (Epoch > 1) require either an object-store
	// snapshot backend OR zero-S3 P2P range snapshot peers + RangeBounds so
	// prior-epoch state is restored before serving/tailing.
	if req.Epoch > 1 && n.objBackend == nil && !useZeroS3P2PRange {
		n.partsMu.Unlock()
		return AdminPartitionStatus{}, fmt.Errorf(
			"%w: fresh mount of partition %q at epoch %d > 1 requires an object-store backend or peer_stream_addrs with range bounds",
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

	var p2pStreamClient *tcp.P2PRangeStreamClient
	if useZeroS3P2PRange {
		p2pStreamClient = n.newNodeP2PRangeStreamClient(req.PeerStreamAddrs)
		if req.Epoch > 1 {
			if _, herr := hydrateZeroS3RangeDir(
				ctx,
				dbDir,
				n.hostDBOptions(),
				n.dbProfile(),
				req.PartitionID,
				*rangeBoundsPtr,
				req.RangeEpoch,
				req.Epoch,
				p2pStreamClient,
			); herr != nil {
				n.reclaimPartitionDir(dbDir)
				return AdminPartitionStatus{}, fmt.Errorf("p2p range snapshot hydrate epoch %d: %w", req.Epoch, herr)
			}
		}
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
		RangeBounds:            rangeBoundsPtr,
		RangeEpoch:             req.RangeEpoch,
		Loglet:                 loglet,
		ApplyFuncFactory:       n.makeNodeApplyFunc,
		CanBatchApply:          canBatchKVCommand,
		DBOptions:              n.hostDBOptions(),
		DefaultDBProfile:       n.dbProfile(),
		AllowNoSnapshotBackend: n.objBackend == nil,
	}
	if p2pStreamClient != nil {
		hostCfg.RangeSnapshotSource = p2pStreamClient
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
		_ = n.closeCollectionStateForDB(host.DB())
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
	if req.PrevEpoch > 0 && req.PrevEpoch >= req.NextEpoch {
		return AdminPartitionStatus{}, fmt.Errorf("%w: prev_epoch %d must be < next_epoch %d", virtuallog.ErrInvalidConfig, req.PrevEpoch, req.NextEpoch)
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
	// backend is configured AND no zero-S3 P2P range snapshot peers are supplied,
	// because an unmounted cold-mount cannot restore predecessor state otherwise.
	promoteHasRangeBounds := req.RangeBoundsSet || len(req.StartKey) > 0 || len(req.EndKey) > 0
	var promoteRangeBoundsPtr *replication.RangeBounds
	if promoteHasRangeBounds {
		b := replication.RangeBounds{StartKey: req.StartKey, EndKey: req.EndKey}
		if err := b.Validate(); err != nil {
			return AdminPartitionStatus{}, fmt.Errorf("%w: invalid range bounds: %v", virtuallog.ErrInvalidConfig, err)
		}
		promoteRangeBoundsPtr = &b
	}
	useZeroS3P2PPromote := n.objBackend == nil && req.Tier != controlplane.TierCold && promoteHasRangeBounds && len(req.PeerStreamAddrs) > 0
	if (req.NextEpoch > 1 || (req.PrevEpoch > 0 && req.PrevEpoch < req.NextEpoch)) && n.objBackend == nil && !useZeroS3P2PPromote {
		return AdminPartitionStatus{}, fmt.Errorf(
			"%w: unmounted failover for partition %q (epoch %d -> %d) requires an object-store backend or peer_stream_addrs with range bounds",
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
	var (
		nextLoglet       virtuallog.Loglet
		preHydratedDBDir string
		promoteStreamCli *tcp.P2PRangeStreamClient
	)

	if useZeroS3P2PPromote {
		promoteStreamCli = n.newNodeP2PRangeStreamClient(req.PeerStreamAddrs)
		dbDir, dirErr := n.nextPartitionDir(req.PartitionID)
		if dirErr != nil {
			return AdminPartitionStatus{}, dirErr
		}
		hydrateMaxEpoch := req.NextEpoch
		hydratedWM, herr := hydrateZeroS3RangeDir(
			ctx,
			dbDir,
			n.hostDBOptions(),
			n.dbProfile(),
			req.PartitionID,
			*promoteRangeBoundsPtr,
			req.RangeEpoch,
			hydrateMaxEpoch,
			promoteStreamCli,
		)
		if herr != nil {
			n.reclaimPartitionDir(dbDir)
			return AdminPartitionStatus{}, fmt.Errorf("p2p range snapshot hydrate before promote: %w", herr)
		}
		preHydratedDBDir = dbDir

		// If the hydrated range snapshot is not already at NextEpoch, seal and
		// drain any remaining predecessor-epoch Safekeeper WAL records directly
		// into the P2P-hydrated local DB and verify completeness before opening
		// NextEpoch.
		if hydratedWM.Epoch < req.NextEpoch && req.PrevEpoch > 0 && req.PrevEpoch < req.NextEpoch {
			if hydratedWM.Epoch > req.PrevEpoch {
				n.reclaimPartitionDir(preHydratedDBDir)
				return AdminPartitionStatus{}, fmt.Errorf("%w: hydrated range epoch %d > prev_epoch %d", virtuallog.ErrStaleEpoch, hydratedWM.Epoch, req.PrevEpoch)
			}
			prevAddrs := req.PrevSafekeeperAddrs
			if len(prevAddrs) == 0 {
				prevAddrs = req.SafekeeperAddrs
			}
			oldLoglet, oerr := n.openTierLoglet(ctx, req.PartitionID, req.Tier, req.PrevEpoch, false, prevAddrs, prefix)
			if oerr != nil {
				n.reclaimPartitionDir(preHydratedDBDir)
				return AdminPartitionStatus{}, fmt.Errorf("open predecessor epoch %d loglet: %w", req.PrevEpoch, oerr)
			}
			sealedIdx, sealErr := oldLoglet.Seal(ctx)
			if sealErr != nil && !errors.Is(sealErr, virtuallog.ErrEpochSealed) {
				fenced := isLogletSealedOrFencedCheck(ctx, oldLoglet)
				_ = oldLoglet.Close()
				n.reclaimPartitionDir(preHydratedDBDir)
				wrapped := fmt.Errorf("seal predecessor epoch %d before zero-S3 promote: %w", req.PrevEpoch, sealErr)
				if fenced {
					return AdminPartitionStatus{}, controlplane.WrapIrreversible(wrapped)
				}
				return AdminPartitionStatus{}, wrapped
			}
			sealedWM, wmErr := oldLoglet.Watermark(ctx)
			if wmErr != nil {
				_ = oldLoglet.Close()
				n.reclaimPartitionDir(preHydratedDBDir)
				return AdminPartitionStatus{}, controlplane.WrapIrreversible(fmt.Errorf("read sealed watermark epoch %d: %w", req.PrevEpoch, wmErr))
			}
			if sealedWM.Epoch == 0 {
				sealedWM.Epoch = req.PrevEpoch
			}
			if sealedIdx > sealedWM.Index {
				sealedWM.Index = sealedIdx
			}
			alreadyCovered := hydratedWM.Epoch > sealedWM.Epoch ||
				(hydratedWM.Epoch == sealedWM.Epoch && hydratedWM.Index >= sealedWM.Index)
			if sealedWM.Index > 0 && !alreadyCovered {
				drainHost, derr := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
					PartitionID:            req.PartitionID,
					OwnerID:                n.cfg.OwnerID,
					DBDir:                  preHydratedDBDir,
					RangeBounds:            promoteRangeBoundsPtr,
					RangeEpoch:             req.RangeEpoch,
					RangeSnapshotSource:    promoteStreamCli,
					Loglet:                 oldLoglet,
					ApplyFuncFactory:       n.makeNodeApplyFunc,
					CanBatchApply:          canBatchKVCommand,
					DBOptions:              n.hostDBOptions(),
					DefaultDBProfile:       n.dbProfile(),
					AllowNoSnapshotBackend: true,
				})
				if derr != nil {
					_ = oldLoglet.Close()
					n.reclaimPartitionDir(preHydratedDBDir)
					return AdminPartitionStatus{}, controlplane.WrapIrreversible(fmt.Errorf("drain sealed predecessor epoch %d into P2P-hydrated range: %w", req.PrevEpoch, derr))
				}
				drainWM, werr := drainHost.Watermark()
				_ = n.closeCollectionStateForDB(drainHost.DB())
				_ = drainHost.CloseLocalOnly()
				if werr != nil {
					_ = oldLoglet.Close()
					n.reclaimPartitionDir(preHydratedDBDir)
					return AdminPartitionStatus{}, controlplane.WrapIrreversible(fmt.Errorf("read drained watermark epoch %d: %w", req.PrevEpoch, werr))
				}
				complete := drainWM.Epoch > sealedWM.Epoch ||
					(drainWM.Epoch == sealedWM.Epoch && drainWM.Index >= sealedWM.Index)
				if !complete {
					_ = oldLoglet.Close()
					n.reclaimPartitionDir(preHydratedDBDir)
					return AdminPartitionStatus{}, controlplane.WrapIrreversible(
						fmt.Errorf("incomplete predecessor epoch %d drain: applied %+v < sealed %+v", req.PrevEpoch, drainWM, sealedWM),
					)
				}
			}
			_ = oldLoglet.Close()
		}

		var err error
		nextLoglet, err = n.openTierLoglet(ctx, req.PartitionID, req.Tier, req.NextEpoch, false, req.SafekeeperAddrs, prefix)
		if err != nil {
			n.reclaimPartitionDir(preHydratedDBDir)
			return AdminPartitionStatus{}, controlplane.WrapIrreversible(err)
		}
	} else if req.Tier == controlplane.TierCold {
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

	dbDir := preHydratedDBDir
	if dbDir == "" {
		var err error
		dbDir, err = n.nextPartitionDir(req.PartitionID)
		if err != nil {
			_ = nextLoglet.Close()
			return AdminPartitionStatus{}, controlplane.WrapIrreversible(err)
		}
	}
	promoteHostCfg := virtuallog.PartitionHostConfig{
		PartitionID:            req.PartitionID,
		OwnerID:                n.cfg.OwnerID,
		DBDir:                  dbDir,
		Backend:                n.objBackend,
		Prefix:                 prefix,
		RangeBounds:            promoteRangeBoundsPtr,
		RangeEpoch:             req.RangeEpoch,
		Loglet:                 nextLoglet,
		ApplyFuncFactory:       n.makeNodeApplyFunc,
		CanBatchApply:          canBatchKVCommand,
		DBOptions:              n.hostDBOptions(),
		DefaultDBProfile:       n.dbProfile(),
		AllowNoSnapshotBackend: n.objBackend == nil,
	}
	if promoteStreamCli != nil {
		promoteHostCfg.RangeSnapshotSource = promoteStreamCli
	}
	host, err := virtuallog.OpenPartitionHost(ctx, promoteHostCfg)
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
		_ = n.closeCollectionStateForDB(host.DB())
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
		ApplyFuncFactory: n.makeNodeApplyFunc,
		CanBatchApply:    canBatchKVCommand,
		DBOptions:        n.hostDBOptions(),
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
	_ = n.closeCollectionStateForDB(recHost.DB())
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
			Client:      n.tls.safekeeperHTTPClient(),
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
		_ = n.closeCollectionStateForDB(mp.host.DB())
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

// AdminTransferLeaderRequest is the JSON body for POST /admin/transfer-leader
// and POST /v1/admin/transfer-leader on both Node and SafekeeperServer.
type AdminTransferLeaderRequest struct {
	PartitionID  string `json:"partition_id,omitempty"`
	Epoch        uint64 `json:"epoch,omitempty"`
	TargetNodeID uint64 `json:"target_node_id"`
	LeaderHint   string `json:"leader_hint,omitempty"`
}

// AdminTransferLeaderResponse is returned by /admin/transfer-leader and
// /v1/admin/transfer-leader endpoints.
type AdminTransferLeaderResponse struct {
	OK           bool   `json:"ok"`
	PartitionID  string `json:"partition_id"`
	Epoch        uint64 `json:"epoch,omitempty"`
	LeaderID     uint64 `json:"leader_id,omitempty"`
	TargetNodeID uint64 `json:"target_node_id,omitempty"`
	LeaderHint   string `json:"leader_hint,omitempty"`
}

// AdminDrainRequest is the optional JSON body for POST /admin/drain and
// POST /v1/admin/drain on both Node and SafekeeperServer.
type AdminDrainRequest struct {
	TargetNodeID     uint64            `json:"target_node_id,omitempty"`
	TargetByPart     map[string]uint64 `json:"target_by_partition,omitempty"`
	TargetNodeAddr   string            `json:"target_node_addr,omitempty"`
	TargetAddrByPart map[string]string `json:"target_addr_by_partition,omitempty"`
	LeaderHint       string            `json:"leader_hint,omitempty"`
	TimeoutMS        int               `json:"timeout_ms,omitempty"`
}

// AdminDrainedPartition describes a single partition or Raft group handed off
// during an AdminDrain operation.
type AdminDrainedPartition struct {
	PartitionID  string                `json:"partition_id"`
	Epoch        uint64                `json:"epoch"`
	DrainedWM    replication.Watermark `json:"drained_watermark"`
	TargetNodeID uint64                `json:"target_node_id,omitempty"`
	LeaderHint   string                `json:"leader_hint,omitempty"`
}

// AdminDrainResponse is returned by /admin/drain and /v1/admin/drain endpoints.
// Endpoints return HTTP 200 OK ONLY when RemainingPrimaries == 0.
type AdminDrainResponse struct {
	OK                 bool                    `json:"ok"`
	DrainedPartitions  []AdminDrainedPartition `json:"drained_partitions"`
	RemainingPrimaries int                     `json:"remaining_primaries"`
}

func decodeOptionalJSONBody(w http.ResponseWriter, r *http.Request, maxBytes int64, dst any) error {
	if r.Body == nil {
		return nil
	}
	err := decodeJSONBody(w, r, maxBytes, dst)
	if errors.Is(err, io.EOF) {
		return nil
	}
	return err
}

func (n *Node) handleTransferLeader(w http.ResponseWriter, r *http.Request) {
	n.handleTransferLeaderCommon(w, r)
}

func (n *Node) handleV1AdminTransferLeader(w http.ResponseWriter, r *http.Request) {
	n.handleTransferLeaderCommon(w, r)
}

func (n *Node) handleTransferLeaderCommon(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
		return
	}
	var req AdminTransferLeaderRequest
	if err := decodeJSONBody(w, r, defaultAdminMaxBodyBytes, &req); err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	resp, err := n.AdminTransferLeader(r.Context(), req)
	if err != nil {
		writeMappedError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

// AdminTransferLeader transfers consensus leadership of a hosted partition's
// active Loglet to req.TargetNodeID via PartitionHost.TransferLeadership.
func (n *Node) AdminTransferLeader(ctx context.Context, req AdminTransferLeaderRequest) (AdminTransferLeaderResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return AdminTransferLeaderResponse{}, err
	}
	if req.TargetNodeID == 0 {
		return AdminTransferLeaderResponse{}, fmt.Errorf("%w: target_node_id must be >= 1", virtuallog.ErrInvalidConfig)
	}
	partID := strings.TrimSpace(req.PartitionID)
	if partID == "" {
		partID = strings.TrimSpace(n.cfg.PartitionID)
	}
	if err := ValidatePartitionID(partID); err != nil {
		return AdminTransferLeaderResponse{}, err
	}

	mp := n.getPartition(partID)
	if mp == nil {
		return AdminTransferLeaderResponse{}, fmt.Errorf("%w: partition %q not mounted", controlplane.ErrNotFound, partID)
	}

	mp.mu.Lock()
	defer mp.mu.Unlock()
	if n.isClosed() {
		return AdminTransferLeaderResponse{}, virtuallog.ErrClosed
	}
	if mp.host == nil {
		return AdminTransferLeaderResponse{}, virtuallog.ErrNoActiveLoglet
	}
	vl := mp.host.VirtualLog()
	if vl == nil {
		return AdminTransferLeaderResponse{}, virtuallog.ErrNoActiveLoglet
	}
	curEpoch := vl.Epoch()
	if req.Epoch > 0 && curEpoch != req.Epoch {
		return AdminTransferLeaderResponse{}, fmt.Errorf("%w: partition %q epoch %d != requested %d", virtuallog.ErrStaleEpoch, partID, curEpoch, req.Epoch)
	}

	if err := mp.host.TransferLeadership(ctx, req.TargetNodeID); err != nil {
		return AdminTransferLeaderResponse{}, err
	}

	leaderID := req.TargetNodeID
	if sk, ok := vl.ActiveLoglet().(*safekeeper.Loglet); ok {
		if id := sk.LeaderID(); id != 0 {
			leaderID = id
		}
	}
	return AdminTransferLeaderResponse{
		OK:           true,
		PartitionID:  partID,
		Epoch:        curEpoch,
		LeaderID:     leaderID,
		TargetNodeID: req.TargetNodeID,
		LeaderHint:   strings.TrimSpace(req.LeaderHint),
	}, nil
}

func (n *Node) handleDrainNode(w http.ResponseWriter, r *http.Request) {
	n.handleDrainCommon(w, r)
}

func (n *Node) handleV1AdminDrain(w http.ResponseWriter, r *http.Request) {
	n.handleDrainCommon(w, r)
}

func (n *Node) handleDrainCommon(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
		return
	}
	var req AdminDrainRequest
	if err := decodeOptionalJSONBody(w, r, defaultAdminMaxBodyBytes, &req); err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	if req.TimeoutMS < 0 {
		writeMappedError(w, fmt.Errorf("%w: timeout_ms must be >= 0", virtuallog.ErrInvalidConfig))
		return
	}
	ctx := r.Context()
	if req.TimeoutMS > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(req.TimeoutMS)*time.Millisecond)
		defer cancel()
	}
	resp, err := n.AdminDrain(ctx, req)
	if err != nil {
		writeMappedError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (n *Node) snapshotManagedPartitions() []*managedPartition {
	n.partsMu.RLock()
	partIDs := make([]string, 0, len(n.partitions))
	for id, mp := range n.partitions {
		if mp != nil {
			partIDs = append(partIDs, id)
		}
	}
	slices.Sort(partIDs)
	out := make([]*managedPartition, 0, len(partIDs))
	for _, id := range partIDs {
		out = append(out, n.partitions[id])
	}
	n.partsMu.RUnlock()
	return out
}

func (n *Node) countLocalPrimaryPartitions() int {
	count := 0
	for _, mp := range n.snapshotManagedPartitions() {
		if mp.host != nil && mp.host.Role() == virtuallog.RolePrimary {
			count++
		}
	}
	return count
}

func (n *Node) resolveStandbyTargetURL(ctx context.Context, partID string, req AdminDrainRequest) string {
	if req.TargetAddrByPart != nil {
		if raw := strings.TrimSpace(req.TargetAddrByPart[partID]); raw != "" {
			if u, err := NormalizeHTTPURL(raw); err == nil {
				return u
			}
			return strings.TrimRight(raw, "/")
		}
	}
	if raw := strings.TrimSpace(req.TargetNodeAddr); raw != "" {
		if u, err := NormalizeHTTPURL(raw); err == nil {
			return u
		}
		return strings.TrimRight(raw, "/")
	}
	if n.cpClient == nil {
		return ""
	}
	part, err := n.cpClient.GetPartition(ctx, partID)
	if err != nil || part == nil || len(part.ReplicaNodeIDs) == 0 {
		return ""
	}
	nodes, err := n.cpClient.ListNodes(ctx)
	if err != nil {
		return ""
	}
	byID := make(map[string]*controlplane.NodeInfo, len(nodes))
	for _, nd := range nodes {
		if nd != nil {
			byID[nd.NodeID] = nd
		}
	}
	for _, repID := range part.ReplicaNodeIDs {
		if repID == n.cfg.ControlPlaneNodeID {
			continue
		}
		nd := byID[repID]
		if nd != nil && nd.Health == controlplane.NodeHealthy && strings.TrimSpace(nd.Addr) != "" {
			if u, uerr := NormalizeHTTPURL(nd.Addr); uerr == nil {
				return u
			}
		}
	}
	return ""
}

func (n *Node) promoteRemoteStandby(ctx context.Context, targetURL string, mp *managedPartition, curEpoch uint64) error {
	nextEpoch := curEpoch + 1
	var (
		endpoint string
		body     any
	)
	if n.cfg.isDynamicControlPlane() {
		endpoint = strings.TrimRight(targetURL, "/") + "/v1/admin/promote-replica"
		body = AdminPromoteReplicaRequest{
			PartitionID:         mp.partID,
			NextEpoch:           nextEpoch,
			Tier:                mp.tier,
			SafekeeperAddrs:     append([]string(nil), mp.safekeeperAddrs...),
			SafekeeperNodeIDs:   append([]string(nil), mp.safekeeperNodeIDs...),
			PrevEpoch:           curEpoch,
			PrevSafekeeperAddrs: append([]string(nil), mp.safekeeperAddrs...),
			Prefix:              mp.prefix,
		}
	} else {
		endpoint = strings.TrimRight(targetURL, "/") + "/admin/promote"
		body = epochTransitionRequest{
			NextEpoch: nextEpoch,
		}
	}

	rawReq, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("marshal standby promote request: %w", err)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(rawReq))
	if err != nil {
		return fmt.Errorf("build standby promote request %q: %w", endpoint, err)
	}
	httpReq.Header.Set("Content-Type", "application/json")

	resp, err := n.forwardClient.Do(httpReq)
	if err != nil {
		return fmt.Errorf("promote standby %q for partition %q: %w", endpoint, mp.partID, err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
	}()
	rawResp, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("promote standby %q for partition %q failed (HTTP %d): %s", endpoint, mp.partID, resp.StatusCode, strings.TrimSpace(string(rawResp)))
	}
	return nil
}

// finalizeDrainedFollowEpoch attaches a pre-opened successor epoch Loglet to a
// freshly stepped-down follower host, ensuring that:
//   - preOpenedNext is closed on FollowEpoch error ONLY if PartitionHost did
//     not already bind it (e.g. via partialTransitionFollow),
//   - mp.epoch and mp.retiredLoglets stay consistent whenever preOpenedNext is
//     bound, and
//   - background tailing is ALWAYS started on the stepped-down follower.
//
// Caller MUST hold mp.mu.
func finalizeDrainedFollowEpoch(
	ctx context.Context,
	mp *managedPartition,
	oldVL *virtuallog.VirtualLog,
	curEpoch uint64,
	preOpenedNext virtuallog.Loglet,
) {
	var oldLoglet virtuallog.Loglet
	if oldVL != nil {
		oldLoglet = oldVL.ActiveLoglet()
	}
	if ferr := mp.host.FollowEpoch(ctx, preOpenedNext); ferr != nil {
		cur := mp.host.VirtualLog()
		if cur != nil && cur.ActiveLoglet() == preOpenedNext {
			mp.epoch = curEpoch + 1
			if oldLoglet != nil && oldLoglet != preOpenedNext {
				mp.retiredLoglets = append(mp.retiredLoglets, oldLoglet)
			}
		} else {
			_ = preOpenedNext.Close()
		}
	} else {
		mp.epoch = curEpoch + 1
		if oldLoglet != nil && oldLoglet != preOpenedNext {
			mp.retiredLoglets = append(mp.retiredLoglets, oldLoglet)
		}
	}
	_ = mp.host.StartTailing()
}

// AdminDrain iterates all primary partitions hosted on this Node, transfers
// Raft leadership and primary epoch ownership to caught-up standbys, and
// returns nil (HTTP 200 OK) ONLY when 0 primary partitions remain locally.
func (n *Node) AdminDrain(ctx context.Context, req AdminDrainRequest) (AdminDrainResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return AdminDrainResponse{}, err
	}
	if n.isClosed() {
		return AdminDrainResponse{}, virtuallog.ErrClosed
	}

	managed := n.snapshotManagedPartitions()
	drained := make([]AdminDrainedPartition, 0, len(managed))

	for _, mp := range managed {
		if mp == nil || mp.host == nil {
			continue
		}
		if mp.host.Role() != virtuallog.RolePrimary {
			continue
		}

		mp.mu.Lock()
		if n.isClosed() {
			mp.mu.Unlock()
			return AdminDrainResponse{}, virtuallog.ErrClosed
		}
		if mp.host.Role() != virtuallog.RolePrimary {
			mp.mu.Unlock()
			continue
		}

		vl := mp.host.VirtualLog()
		if vl == nil || vl.ActiveLoglet() == nil {
			mp.mu.Unlock()
			return AdminDrainResponse{}, virtuallog.ErrNoActiveLoglet
		}
		curEpoch := vl.Epoch()

		var targetRaftID uint64
		if req.TargetByPart != nil {
			targetRaftID = req.TargetByPart[mp.partID]
		}
		if targetRaftID == 0 {
			targetRaftID = req.TargetNodeID
		}
		if targetRaftID == 0 {
			if sk, ok := vl.ActiveLoglet().(*safekeeper.Loglet); ok && sk.LeaderID() == n.cfg.NodeID {
				if members, merr := sk.Members(ctx); merr == nil {
					for _, m := range members {
						if m.ID != 0 && m.ID != n.cfg.NodeID {
							targetRaftID = m.ID
							break
						}
					}
				}
			}
		}

		targetURL := n.resolveStandbyTargetURL(ctx, mp.partID, req)
		leaderHint := strings.TrimSpace(req.LeaderHint)
		if leaderHint == "" {
			leaderHint = targetURL
		}
		if leaderHint == "" && targetRaftID != 0 {
			leaderHint = fmt.Sprintf("node-%d", targetRaftID)
		}

		// In static ModeSelfHosted with a standby HTTP target, pre-open the
		// successor epoch local Raft member BEFORE HandOffPrimary acquires
		// appendMu.Lock() (so disk WAL creation happens outside the write-pause
		// critical section) and with DisableInitialCampaign=true so the
		// draining node registers its TCPTransport group handler passively
		// without burning a premature Vote before the standby opens curEpoch+1
		// and campaigns immediately upon Promote.
		var preOpenedNext virtuallog.Loglet
		var verifyCatchUp func(context.Context, replication.Watermark) error
		if targetURL != "" {
			if !n.cfg.isDynamicControlPlane() && n.cfg.Mode == ModeSelfHosted {
				nl, oerr := n.openLogletWithCampaign(ctx, curEpoch+1, true, 0, true)
				if oerr != nil {
					mp.mu.Unlock()
					return AdminDrainResponse{}, fmt.Errorf("drain partition %q: pre-open successor epoch %d on draining node: %w", mp.partID, curEpoch+1, oerr)
				}
				preOpenedNext = nl
			}
			verifyCatchUp = func(vctx context.Context, _ replication.Watermark) error {
				return n.promoteRemoteStandby(vctx, targetURL, mp, curEpoch)
			}
		}

		// Only pass TargetNodeID to HandOffPrimary when the active Loglet
		// supports LeaderTransferrer (e.g., Hot Safekeeper); Cold S3CAS
		// primaries hand off epoch ownership directly without Raft transfer.
		handoffTargetRaftID := targetRaftID
		if handoffTargetRaftID != 0 {
			if _, ok := vl.ActiveLoglet().(virtuallog.LeaderTransferrer); !ok {
				handoffTargetRaftID = 0
			}
		}

		hres, err := mp.host.HandOffPrimary(ctx, virtuallog.HandOffOptions{
			TargetNodeID:              handoffTargetRaftID,
			LeaderHint:                leaderHint,
			VerifyCatchUp:             verifyCatchUp,
			StepDownToFollower:        true,
			StartTailingAfterStepDown: preOpenedNext == nil,
		})
		if err != nil {
			if preOpenedNext != nil {
				_ = preOpenedNext.Close()
			}
			mp.mu.Unlock()
			return AdminDrainResponse{}, fmt.Errorf("drain partition %q: %w", mp.partID, err)
		}

		mp.role = virtuallog.RoleFollower
		if preOpenedNext != nil {
			finalizeDrainedFollowEpoch(ctx, mp, vl, curEpoch, preOpenedNext)
		}
		mp.mu.Unlock()

		drained = append(drained, AdminDrainedPartition{
			PartitionID:  hres.PartitionID,
			Epoch:        hres.Epoch,
			DrainedWM:    hres.DrainedWM,
			TargetNodeID: hres.TargetNodeID,
			LeaderHint:   hres.LeaderHint,
		})
	}

	remaining := n.countLocalPrimaryPartitions()
	if remaining != 0 {
		return AdminDrainResponse{
			OK:                 false,
			DrainedPartitions:  drained,
			RemainingPrimaries: remaining,
		}, fmt.Errorf("node drain incomplete: %d primary partition(s) still remain locally", remaining)
	}

	return AdminDrainResponse{
		OK:                 true,
		DrainedPartitions:  drained,
		RemainingPrimaries: 0,
	}, nil
}

func (s *SafekeeperServer) handleTransferLeader(w http.ResponseWriter, r *http.Request) {
	s.handleTransferLeaderCommon(w, r)
}

func (s *SafekeeperServer) handleV1AdminTransferLeader(w http.ResponseWriter, r *http.Request) {
	s.handleTransferLeaderCommon(w, r)
}

func (s *SafekeeperServer) handleTransferLeaderCommon(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
		return
	}
	var req AdminTransferLeaderRequest
	if err := decodeJSONBody(w, r, defaultAdminMaxBodyBytes, &req); err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	resp, err := s.AdminTransferLeader(r.Context(), req)
	if err != nil {
		writeMappedError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *SafekeeperServer) snapshotReadyLoglets() []struct {
	key    logletKey
	loglet *safekeeper.Loglet
} {
	s.mu.Lock()
	keys := make([]logletKey, 0, len(s.entries))
	entries := make(map[logletKey]*logletEntry, len(s.entries))
	for k, e := range s.entries {
		keys = append(keys, k)
		entries[k] = e
	}
	s.mu.Unlock()

	slices.SortFunc(keys, func(a, b logletKey) int {
		if a.partition != b.partition {
			if a.partition < b.partition {
				return -1
			}
			return 1
		}
		if a.epoch < b.epoch {
			return -1
		}
		if a.epoch > b.epoch {
			return 1
		}
		return 0
	})

	out := make([]struct {
		key    logletKey
		loglet *safekeeper.Loglet
	}, 0, len(keys))
	for _, k := range keys {
		e := entries[k]
		<-e.ready
		if e.err == nil && e.loglet != nil {
			out = append(out, struct {
				key    logletKey
				loglet *safekeeper.Loglet
			}{key: k, loglet: e.loglet})
		}
	}
	return out
}

// AdminTransferLeader transfers Raft leadership of a hosted (partition, epoch)
// Safekeeper group to req.TargetNodeID.
func (s *SafekeeperServer) AdminTransferLeader(ctx context.Context, req AdminTransferLeaderRequest) (AdminTransferLeaderResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return AdminTransferLeaderResponse{}, err
	}
	if err := ValidatePartitionID(req.PartitionID); err != nil {
		return AdminTransferLeaderResponse{}, err
	}
	if req.TargetNodeID == 0 {
		return AdminTransferLeaderResponse{}, fmt.Errorf("%w: target_node_id must be >= 1", virtuallog.ErrInvalidConfig)
	}

	epoch := req.Epoch
	var (
		sk  *safekeeper.Loglet
		err error
	)
	if epoch > 0 {
		sk, err = s.getExistingLoglet(req.PartitionID, epoch)
		if err != nil {
			return AdminTransferLeaderResponse{}, err
		}
	} else {
		for _, item := range s.snapshotReadyLoglets() {
			if item.key.partition == req.PartitionID && item.key.epoch >= epoch {
				epoch = item.key.epoch
				sk = item.loglet
			}
		}
		if sk == nil {
			return AdminTransferLeaderResponse{}, fmt.Errorf("%w: safekeeper group for partition %q not hosted", controlplane.ErrNotFound, req.PartitionID)
		}
	}

	if err := sk.TransferLeader(ctx, req.TargetNodeID); err != nil {
		return AdminTransferLeaderResponse{}, err
	}
	return AdminTransferLeaderResponse{
		OK:           true,
		PartitionID:  req.PartitionID,
		Epoch:        epoch,
		LeaderID:     sk.LeaderID(),
		TargetNodeID: req.TargetNodeID,
		LeaderHint:   strings.TrimSpace(req.LeaderHint),
	}, nil
}

func (s *SafekeeperServer) handleDrainNode(w http.ResponseWriter, r *http.Request) {
	s.handleDrainCommon(w, r)
}

func (s *SafekeeperServer) handleV1AdminDrain(w http.ResponseWriter, r *http.Request) {
	s.handleDrainCommon(w, r)
}

func (s *SafekeeperServer) handleDrainCommon(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
		return
	}
	var req AdminDrainRequest
	if err := decodeOptionalJSONBody(w, r, defaultAdminMaxBodyBytes, &req); err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	if req.TimeoutMS < 0 {
		writeMappedError(w, fmt.Errorf("%w: timeout_ms must be >= 0", virtuallog.ErrInvalidConfig))
		return
	}
	ctx := r.Context()
	if req.TimeoutMS > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(req.TimeoutMS)*time.Millisecond)
		defer cancel()
	}
	resp, err := s.AdminDrain(ctx, req)
	if err != nil {
		writeMappedError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

// AdminDrain transfers Raft leadership away from this SafekeeperServer for all
// hosted groups where this server currently holds Raft leadership, returning
// nil (HTTP 200 OK) ONLY when 0 local Raft leaders remain.
func (s *SafekeeperServer) AdminDrain(ctx context.Context, req AdminDrainRequest) (AdminDrainResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return AdminDrainResponse{}, err
	}

	if req.TimeoutMS < 0 {
		return AdminDrainResponse{}, fmt.Errorf("%w: timeout_ms must be >= 0", virtuallog.ErrInvalidConfig)
	}
	items := s.snapshotReadyLoglets()
	drained := make([]AdminDrainedPartition, 0, len(items))

	for _, item := range items {
		sk := item.loglet
		if sk.LeaderID() != s.cfg.NodeID {
			continue
		}

		var candidates []uint64
		if req.TargetByPart != nil && req.TargetByPart[item.key.partition] != 0 {
			tid := req.TargetByPart[item.key.partition]
			if tid == s.cfg.NodeID {
				return AdminDrainResponse{}, fmt.Errorf("%w: target_node_id %d cannot equal local node %d for (%s, epoch %d)", virtuallog.ErrInvalidConfig, tid, s.cfg.NodeID, item.key.partition, item.key.epoch)
			}
			candidates = append(candidates, tid)
		} else if req.TargetNodeID != 0 {
			if req.TargetNodeID == s.cfg.NodeID {
				return AdminDrainResponse{}, fmt.Errorf("%w: target_node_id %d cannot equal local node %d", virtuallog.ErrInvalidConfig, req.TargetNodeID, s.cfg.NodeID)
			}
			candidates = append(candidates, req.TargetNodeID)
		} else {
			members, merr := sk.Members(ctx)
			if merr != nil {
				return AdminDrainResponse{}, fmt.Errorf("list members for (%s, epoch %d): %w", item.key.partition, item.key.epoch, merr)
			}
			for _, m := range members {
				if m.ID != 0 && m.ID != s.cfg.NodeID {
					candidates = append(candidates, m.ID)
				}
			}
		}
		if len(candidates) == 0 {
			return AdminDrainResponse{}, fmt.Errorf("%w: no peer voting member available to drain (%s, epoch %d)", virtuallog.ErrInvalidConfig, item.key.partition, item.key.epoch)
		}

		var (
			transferredTo uint64
			lastErr       error
		)
		for idx, targetID := range candidates {
			attemptCtx := ctx
			var attemptCancel context.CancelFunc
			if len(candidates) > 1 && idx < len(candidates)-1 {
				// Bound each non-final candidate so a dead/partitioned peer cannot
				// consume the full drain context and starve healthy fallback voters.
				perCandidate := 500 * time.Millisecond
				if deadline, hasDL := ctx.Deadline(); hasDL {
					if rem := time.Until(deadline); rem > 0 {
						share := rem / time.Duration(len(candidates)-idx)
						if share < perCandidate {
							perCandidate = share
						}
					}
				}
				if perCandidate < 50*time.Millisecond {
					perCandidate = 50 * time.Millisecond
				}
				attemptCtx, attemptCancel = context.WithTimeout(ctx, perCandidate)
			}
			err := sk.TransferLeader(attemptCtx, targetID)
			if attemptCancel != nil {
				attemptCancel()
			}
			if err == nil {
				transferredTo = targetID
				lastErr = nil
				break
			}
			lastErr = err
		}
		if lastErr != nil {
			return AdminDrainResponse{}, fmt.Errorf("transfer leader for (%s, epoch %d): %w", item.key.partition, item.key.epoch, lastErr)
		}
		wm, _ := sk.Watermark(ctx)
		drained = append(drained, AdminDrainedPartition{
			PartitionID:  item.key.partition,
			Epoch:        item.key.epoch,
			DrainedWM:    wm,
			TargetNodeID: transferredTo,
			LeaderHint:   strings.TrimSpace(req.LeaderHint),
		})
	}

	remaining := 0
	for _, item := range s.snapshotReadyLoglets() {
		if item.loglet.LeaderID() == s.cfg.NodeID {
			remaining++
		}
	}
	if remaining != 0 {
		return AdminDrainResponse{
			OK:                 false,
			DrainedPartitions:  drained,
			RemainingPrimaries: remaining,
		}, fmt.Errorf("safekeeper drain incomplete: %d leader group(s) remain on node %d", remaining, s.cfg.NodeID)
	}

	return AdminDrainResponse{
		OK:                 true,
		DrainedPartitions:  drained,
		RemainingPrimaries: 0,
	}, nil
}

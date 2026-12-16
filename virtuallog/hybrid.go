package virtuallog

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"

	treedb "treedb.dev"
	"treedb.dev/objstore"
	"treedb.dev/replication"
)

type hybridMountResult struct {
	handle   *objstore.RemoteHandle
	applier  *replication.StateApplier
	manifest *objstore.SnapshotManifest
	etag     string
	empty    bool
}

func cloneSnapshotManifest(m *objstore.SnapshotManifest) *objstore.SnapshotManifest {
	if m == nil {
		return nil
	}
	cp := *m
	if len(m.RemoteSegments) > 0 {
		cp.RemoteSegments = make([]objstore.RemoteObjectRef, len(m.RemoteSegments))
		copy(cp.RemoteSegments, m.RemoteSegments)
	} else if m.RemoteSegments != nil {
		cp.RemoteSegments = []objstore.RemoteObjectRef{}
	}
	if len(m.RemoteColumnAssets) > 0 {
		cp.RemoteColumnAssets = make([]objstore.RemoteObjectRef, len(m.RemoteColumnAssets))
		copy(cp.RemoteColumnAssets, m.RemoteColumnAssets)
	} else if m.RemoteColumnAssets != nil {
		cp.RemoteColumnAssets = []objstore.RemoteObjectRef{}
	}
	return &cp
}

func isWeakETag(etag string) bool {
	return strings.HasPrefix(etag, "W/") || strings.HasPrefix(etag, "w/")
}

// etagsEqual compares two strong ETags using the same matching rules as
// treedb.dev/objstore (rejecting empty or weak ETags).
func etagsEqual(a, b string) bool {
	ta := strings.TrimSpace(a)
	tb := strings.TrimSpace(b)
	if ta == "" || tb == "" {
		return false
	}
	if isWeakETag(ta) || isWeakETag(tb) {
		return false
	}
	if ta == tb {
		return true
	}
	return strings.Trim(ta, `"`) == strings.Trim(tb, `"`)
}

func manifestIdentityMatches(a, b *objstore.SnapshotManifest) bool {
	if a == nil || b == nil {
		return false
	}
	return a.SnapshotID == b.SnapshotID &&
		strings.EqualFold(strings.TrimSpace(a.MetaSHA256), strings.TrimSpace(b.MetaSHA256)) &&
		a.PartitionID == b.PartitionID &&
		a.ConsensusEpoch == b.ConsensusEpoch &&
		a.ConsensusTerm == b.ConsensusTerm &&
		a.ConsensusIndex == b.ConsensusIndex
}

// openHybridMountedDB lazily cold-mounts a partition snapshot into cleanDir via
// objstore.OpenHybridSnapshot (downloading only meta.tar.zst upfront while
// mounting immutable remote segments lazily via Range GETs).
//
// Safety invariants:
//  1. Fetches <prefix>/manifest.json atomically via GetWithETagBackend before
//     opening (failing closed when SupportsConditional(backend) lacks
//     GetWithETagBackend).
//  2. Falls back cleanly to empty-partition local DB initialization (empty=true,
//     handle=nil, etag="") when <prefix>/manifest.json returns objstore.ErrNotFound.
//  3. Validates PartitionID and ConsensusEpoch <= cfg.Loglet.Epoch() BEFORE
//     calling OpenHybridSnapshot.
//  4. Guards against TOCTOU manifest changes between GetWithETag and
//     OpenHybridSnapshot by asserting SnapshotID, MetaSHA256, consensus
//     watermark, and GCGeneration all match the atomically fetched manifest
//     (closing the handle and failing closed with ErrFenced on mismatch).
//  5. Verifies the opened DB's persisted StateApplier watermark equals the
//     manifest's embedded consensus watermark (and no foreign partition
//     watermark exists in the DB directory).
func openHybridMountedDB(
	ctx context.Context,
	cfg PartitionHostConfig,
	cleanDir string,
) (hybridMountResult, error) {
	if cfg.Backend == nil || strings.TrimSpace(cfg.Prefix) == "" {
		return hybridMountResult{}, fmt.Errorf("%w: HybridMount requires non-nil Backend and non-empty Prefix", ErrInvalidConfig)
	}
	if mk := strings.TrimSpace(cfg.HybridOpenOpts.ManifestKey); mk != "" && mk != objstore.DefaultManifestFileName {
		return hybridMountResult{}, fmt.Errorf("%w: HybridOpenOpts.ManifestKey %q must be empty or %q", ErrInvalidConfig, mk, objstore.DefaultManifestFileName)
	}

	manifestKey := joinObjstoreKey(cfg.Prefix, objstore.DefaultManifestFileName)
	supportsCond := objstore.SupportsConditional(cfg.Backend)
	gwe, hasGWE := cfg.Backend.(objstore.GetWithETagBackend)
	if supportsCond && !hasGWE {
		return hybridMountResult{}, fmt.Errorf("%w: %w: conditional backend does not implement GetWithETagBackend for atomic hybrid mount", ErrInvalidConfig, errors.ErrUnsupported)
	}

	var (
		raw  []byte
		etag string
		err  error
	)
	if hasGWE {
		raw, etag, err = gwe.GetWithETag(ctx, manifestKey)
	} else {
		raw, err = cfg.Backend.Get(ctx, manifestKey)
	}
	if errors.Is(err, objstore.ErrNotFound) {
		// Empty-partition initial mount: no snapshot published yet.
		if mkErr := os.MkdirAll(cleanDir, 0o755); mkErr != nil {
			return hybridMountResult{}, fmt.Errorf("virtuallog: create empty partition dir %q: %w", cleanDir, mkErr)
		}
		return hybridMountResult{empty: true}, nil
	}
	if err != nil {
		return hybridMountResult{}, fmt.Errorf("virtuallog: fetch hybrid manifest %q: %w", manifestKey, err)
	}
	etag = strings.TrimSpace(etag)
	if supportsCond && etag == "" {
		return hybridMountResult{}, fmt.Errorf("%w: conditional backend returned empty ETag for %q", ErrInvalidConfig, manifestKey)
	}

	var fetched objstore.SnapshotManifest
	if err := json.Unmarshal(raw, &fetched); err != nil {
		return hybridMountResult{}, fmt.Errorf("virtuallog: decode hybrid manifest %q: %w", manifestKey, err)
	}
	if fetched.PartitionID != cfg.PartitionID {
		return hybridMountResult{}, fmt.Errorf("%w: hybrid snapshot partition %q != configured %q", ErrInvalidConfig, fetched.PartitionID, cfg.PartitionID)
	}
	if fetched.ConsensusIndex == 0 {
		return hybridMountResult{}, fmt.Errorf("%w: hybrid snapshot consensus index must be >= 1", replication.ErrInvalidWatermark)
	}
	if fetched.ConsensusEpoch > cfg.Loglet.Epoch() {
		return hybridMountResult{}, fmt.Errorf("%w: %w: hybrid snapshot epoch %d > loglet epoch %d", ErrFenced, ErrStaleEpoch, fetched.ConsensusEpoch, cfg.Loglet.Epoch())
	}

	openOpts := cfg.HybridOpenOpts
	openOpts.ManifestKey = objstore.DefaultManifestFileName
	if openOpts.DBOptions == nil && cfg.DBOptions != nil {
		dbOptsCopy := *cfg.DBOptions
		openOpts.DBOptions = &dbOptsCopy
	}

	handle, err := objstore.OpenHybridSnapshot(ctx, cleanDir, cfg.Backend, cfg.Prefix, openOpts)
	if err != nil {
		return hybridMountResult{}, fmt.Errorf("virtuallog: open hybrid snapshot: %w", err)
	}
	keepHandle := false
	defer func() {
		if !keepHandle && handle != nil {
			_ = handle.Close()
		}
	}()

	if handle == nil || handle.DB == nil || handle.Manifest == nil {
		return hybridMountResult{}, fmt.Errorf("%w: OpenHybridSnapshot returned incomplete handle", ErrInvalidConfig)
	}
	if !manifestIdentityMatches(handle.Manifest, &fetched) || handle.Manifest.GCGeneration != fetched.GCGeneration {
		return hybridMountResult{}, fmt.Errorf(
			"%w: hybrid mount TOCTOU manifest changed during open (fetched snapshot=%q meta=%q gen=%d; opened snapshot=%q meta=%q gen=%d)",
			ErrFenced,
			fetched.SnapshotID, fetched.MetaSHA256, fetched.GCGeneration,
			handle.Manifest.SnapshotID, handle.Manifest.MetaSHA256, handle.Manifest.GCGeneration,
		)
	}

	applier, err := replication.NewStateApplier(handle.DB, cfg.ApplierOpts)
	if err != nil {
		return hybridMountResult{}, fmt.Errorf("virtuallog: create hybrid state applier: %w", err)
	}

	wantWM := replication.Watermark{
		PartitionID: fetched.PartitionID,
		Epoch:       fetched.ConsensusEpoch,
		Term:        fetched.ConsensusTerm,
		Index:       fetched.ConsensusIndex,
	}
	appliedWM, err := applier.AppliedWatermark(cfg.PartitionID)
	if err != nil {
		return hybridMountResult{}, fmt.Errorf("virtuallog: read hybrid persisted watermark: %w", err)
	}
	if appliedWM != wantWM {
		return hybridMountResult{}, fmt.Errorf("%w: hybrid snapshot DB watermark %+v != manifest watermark %+v", replication.ErrWatermarkMismatch, appliedWM, wantWM)
	}
	if err := validateLocalWatermark(handle.DB, applier, cfg.ApplierOpts.KeyPrefix, cfg.PartitionID, cfg.Loglet.Epoch()); err != nil {
		return hybridMountResult{}, err
	}

	keepHandle = true
	return hybridMountResult{
		handle:   handle,
		applier:  applier,
		manifest: cloneSnapshotManifest(handle.Manifest),
		etag:     etag,
		empty:    false,
	}, nil
}

// checkpointCutHybridLocked exports an incremental consensus-watermarked
// snapshot from a hybrid-mounted PartitionHost, carrying forward mounted remote
// segments via objstore.StageIncrementalSnapshot(..., h.lastManifest, ...) and
// publishing via PublishManifestConditional (when supported) or PublishManifest.
//
// Caller MUST hold h.opMu.
func (h *PartitionHost) checkpointCutHybridLocked(
	ctx context.Context,
	wm replication.Watermark,
) (*objstore.SnapshotManifest, string, error) {
	if h.db == nil || h.remoteHandle == nil {
		return nil, "", ErrClosed
	}
	if h.lastManifest == nil {
		return nil, "", fmt.Errorf("%w: hybrid checkpoint requires prior manifest", ErrInvalidConfig)
	}
	if wm.PartitionID != h.partitionID {
		return nil, "", fmt.Errorf("%w: watermark partition %q != host partition %q", replication.ErrWatermarkMismatch, wm.PartitionID, h.partitionID)
	}

	supportsCond := objstore.SupportsConditional(h.backend)
	if strings.TrimSpace(h.expectedETag) != "" && !supportsCond {
		return nil, "", fmt.Errorf("virtuallog: ExpectedETag fencing requires objstore.ConditionalBackend: %w", errors.ErrUnsupported)
	}

	pubOpts := objstore.PublishOptions{
		PartitionID:    wm.PartitionID,
		ConsensusEpoch: wm.Epoch,
		ConsensusTerm:  wm.Term,
		ConsensusIndex: wm.Index,
	}
	manifest, err := objstore.StageIncrementalSnapshot(
		ctx,
		h.db,
		h.dbDir,
		h.backend,
		h.prefix,
		h.lastManifest,
		pubOpts,
	)
	if err != nil {
		return nil, "", err
	}
	manifest.PartitionID = wm.PartitionID
	manifest.ConsensusEpoch = wm.Epoch
	manifest.ConsensusTerm = wm.Term
	manifest.ConsensusIndex = wm.Index

	// Re-verify persisted watermark after staging so concurrent direct mutations
	// cannot publish a manifest whose embedded watermark disagrees with DB state.
	postWM, err := h.applier.AppliedWatermark(h.partitionID)
	if err != nil {
		return nil, "", err
	}
	if postWM != wm {
		return nil, "", fmt.Errorf("%w: partition %q persisted watermark %+v != staged %+v", replication.ErrWatermarkMismatch, h.partitionID, postWM, wm)
	}

	var newETag string
	if supportsCond {
		cond, ok := h.backend.(objstore.ConditionalBackend)
		if !ok {
			return nil, "", fmt.Errorf("virtuallog: ExpectedETag fencing requires objstore.ConditionalBackend: %w", errors.ErrUnsupported)
		}
		newETag, err = objstore.PublishManifestConditional(ctx, cond, h.prefix, manifest, h.expectedETag)
		if err != nil {
			return nil, "", err
		}
	} else {
		if strings.TrimSpace(h.expectedETag) != "" {
			return nil, "", fmt.Errorf("virtuallog: ExpectedETag fencing requires objstore.ConditionalBackend: %w", errors.ErrUnsupported)
		}
		if err := objstore.PublishManifest(ctx, h.backend, h.prefix, manifest); err != nil {
			return nil, "", err
		}
		if meta, statErr := h.backend.Stat(ctx, joinObjstoreKey(h.prefix, objstore.DefaultManifestFileName)); statErr == nil {
			newETag = strings.TrimSpace(meta.ETag)
		}
	}

	h.expectedETag = newETag
	etagCopy := newETag
	h.etagPtr.Store(&etagCopy)
	h.vlog.UpdateManifestETag(newETag)
	h.lastManifest = cloneSnapshotManifest(manifest)
	return cloneSnapshotManifest(manifest), newETag, nil
}

func watermarkStrictlyAfter(a, b replication.Watermark) bool {
	return a.Epoch > b.Epoch || (a.Epoch == b.Epoch && a.Index > b.Index)
}

// catchUpFromSnapshot recovers a lagging RoleFollower PartitionHost when a
// required WAL segment has been pruned (ErrWALPruned) by staging the latest
// durable remote snapshot into a sibling temporary directory outside opMu/dbMu,
// verifying partition/epoch/watermark monotonicity, and atomically swapping the
// local DB directory under opMu -> dbMu.
func (h *PartitionHost) catchUpFromSnapshot(
	ctx context.Context,
	maxEpoch uint64,
	minCurrentWM replication.Watermark,
) (replication.Watermark, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return replication.Watermark{}, err
	}
	if h.Role() != RoleFollower {
		return replication.Watermark{}, ErrReadOnlyReplica
	}
	if h.backend == nil || strings.TrimSpace(h.prefix) == "" {
		return replication.Watermark{}, fmt.Errorf("%w: snapshot catch-up requires non-nil Backend and non-empty Prefix", ErrInvalidConfig)
	}

	parentDir := filepath.Dir(h.dbDir)
	if err := os.MkdirAll(parentDir, 0o755); err != nil {
		return replication.Watermark{}, fmt.Errorf("virtuallog: ensure catch-up parent dir %q: %w", parentDir, err)
	}
	stageParent, err := os.MkdirTemp(parentDir, ".treedb-catchup-*")
	if err != nil {
		return replication.Watermark{}, fmt.Errorf("virtuallog: create catch-up temp dir: %w", err)
	}
	defer func() {
		_ = os.RemoveAll(stageParent)
	}()

	stagedDBDir := filepath.Join(stageParent, "db")
	backupDir := filepath.Join(stageParent, "old")

	var (
		targetManifest *objstore.SnapshotManifest
		targetWM       replication.Watermark
		targetETag     string
		hybridOpts     objstore.OpenOptions
	)

	if h.hybridMount {
		manifestKey := joinObjstoreKey(h.prefix, objstore.DefaultManifestFileName)
		supportsCond := objstore.SupportsConditional(h.backend)
		gwe, hasGWE := h.backend.(objstore.GetWithETagBackend)
		if supportsCond && !hasGWE {
			return replication.Watermark{}, fmt.Errorf("%w: %w: conditional backend does not implement GetWithETagBackend for snapshot catch-up", ErrInvalidConfig, errors.ErrUnsupported)
		}

		var raw []byte
		if hasGWE {
			raw, targetETag, err = gwe.GetWithETag(ctx, manifestKey)
		} else {
			raw, err = h.backend.Get(ctx, manifestKey)
		}
		if err != nil {
			return replication.Watermark{}, fmt.Errorf("virtuallog: catch-up fetch manifest %q: %w", manifestKey, err)
		}
		targetETag = strings.TrimSpace(targetETag)
		if supportsCond && targetETag == "" {
			return replication.Watermark{}, fmt.Errorf("%w: conditional backend returned empty ETag for %q", ErrInvalidConfig, manifestKey)
		}

		var fetched objstore.SnapshotManifest
		if err := json.Unmarshal(raw, &fetched); err != nil {
			return replication.Watermark{}, fmt.Errorf("virtuallog: catch-up decode manifest %q: %w", manifestKey, err)
		}
		if fetched.PartitionID != h.partitionID {
			return replication.Watermark{}, fmt.Errorf("%w: catch-up snapshot partition %q != host partition %q", ErrInvalidConfig, fetched.PartitionID, h.partitionID)
		}
		if fetched.ConsensusIndex == 0 {
			return replication.Watermark{}, fmt.Errorf("%w: catch-up snapshot consensus index must be >= 1", replication.ErrInvalidWatermark)
		}
		if fetched.ConsensusEpoch > maxEpoch {
			return replication.Watermark{}, fmt.Errorf("%w: catch-up snapshot epoch %d > loglet epoch %d", ErrStaleEpoch, fetched.ConsensusEpoch, maxEpoch)
		}
		targetWM = replication.Watermark{
			PartitionID: fetched.PartitionID,
			Epoch:       fetched.ConsensusEpoch,
			Term:        fetched.ConsensusTerm,
			Index:       fetched.ConsensusIndex,
		}
		if !watermarkStrictlyAfter(targetWM, minCurrentWM) {
			return replication.Watermark{}, fmt.Errorf("%w: remote snapshot watermark %+v is not ahead of local watermark %+v", ErrWALPruned, targetWM, minCurrentWM)
		}

		hybridOpts = h.hybridOpenOpts
		hybridOpts.ManifestKey = path.Join("snapshots", fetched.SnapshotID, objstore.DefaultManifestFileName)
		if hybridOpts.DBOptions != nil {
			cp := *hybridOpts.DBOptions
			hybridOpts.DBOptions = &cp
		} else if h.dbOpts != nil {
			cp := *h.dbOpts
			hybridOpts.DBOptions = &cp
		}

		stageHandle, err := objstore.OpenHybridSnapshot(ctx, stagedDBDir, h.backend, h.prefix, hybridOpts)
		if err != nil {
			return replication.Watermark{}, fmt.Errorf("virtuallog: stage hybrid catch-up snapshot: %w", err)
		}
		if stageHandle == nil || stageHandle.DB == nil || stageHandle.Manifest == nil {
			if stageHandle != nil {
				_ = stageHandle.Close()
			}
			return replication.Watermark{}, fmt.Errorf("%w: OpenHybridSnapshot returned incomplete handle during catch-up", ErrInvalidConfig)
		}
		if !manifestIdentityMatches(stageHandle.Manifest, &fetched) {
			_ = stageHandle.Close()
			return replication.Watermark{}, fmt.Errorf("%w: catch-up hybrid snapshot identity mismatch", ErrFenced)
		}
		stageApplier, err := replication.NewStateApplier(stageHandle.DB, h.applierOpts)
		if err != nil {
			_ = stageHandle.Close()
			return replication.Watermark{}, fmt.Errorf("virtuallog: create catch-up hybrid state applier: %w", err)
		}
		stagedWM, err := stageApplier.AppliedWatermark(h.partitionID)
		if err != nil {
			_ = stageHandle.Close()
			return replication.Watermark{}, fmt.Errorf("virtuallog: read catch-up hybrid watermark: %w", err)
		}
		if stagedWM != targetWM {
			_ = stageHandle.Close()
			return replication.Watermark{}, fmt.Errorf("%w: catch-up hybrid DB watermark %+v != manifest watermark %+v", replication.ErrWatermarkMismatch, stagedWM, targetWM)
		}
		if err := validateLocalWatermark(stageHandle.DB, stageApplier, h.applierOpts.KeyPrefix, h.partitionID, maxEpoch); err != nil {
			_ = stageHandle.Close()
			return replication.Watermark{}, err
		}
		if err := stageHandle.Close(); err != nil {
			return replication.Watermark{}, fmt.Errorf("virtuallog: close staged hybrid catch-up handle: %w", err)
		}
		targetManifest = cloneSnapshotManifest(&fetched)
	} else {
		restoredManifest, restoredWM, etag, err := replication.InstallSnapshotCutWithPrefix(
			ctx,
			h.backend,
			h.prefix,
			stagedDBDir,
			h.applierOpts.KeyPrefix,
		)
		if err != nil {
			return replication.Watermark{}, fmt.Errorf("virtuallog: stage catch-up snapshot cut: %w", err)
		}
		if restoredWM.PartitionID != h.partitionID {
			return replication.Watermark{}, fmt.Errorf("%w: catch-up snapshot partition %q != host partition %q", ErrInvalidConfig, restoredWM.PartitionID, h.partitionID)
		}
		if restoredWM.Epoch > maxEpoch {
			return replication.Watermark{}, fmt.Errorf("%w: catch-up snapshot epoch %d > loglet epoch %d", ErrStaleEpoch, restoredWM.Epoch, maxEpoch)
		}
		if !watermarkStrictlyAfter(restoredWM, minCurrentWM) {
			return replication.Watermark{}, fmt.Errorf("%w: remote snapshot watermark %+v is not ahead of local watermark %+v", ErrWALPruned, restoredWM, minCurrentWM)
		}
		targetManifest = cloneSnapshotManifest(restoredManifest)
		targetWM = restoredWM
		targetETag = etag
	}

	h.opMu.Lock()
	defer h.opMu.Unlock()
	if h.closed {
		return replication.Watermark{}, ErrClosed
	}
	if h.role != RoleFollower {
		return replication.Watermark{}, ErrReadOnlyReplica
	}
	curWM, err := h.applier.AppliedWatermark(h.partitionID)
	if err != nil {
		return replication.Watermark{}, err
	}
	if !watermarkStrictlyAfter(targetWM, curWM) {
		return curWM, nil
	}

	h.dbMu.Lock()
	defer h.dbMu.Unlock()
	if h.dbClosed {
		return replication.Watermark{}, ErrClosed
	}

	// Close the active local DB / hybrid handle before swapping directories.
	if h.remoteHandle != nil {
		if cerr := h.remoteHandle.Close(); cerr != nil {
			return replication.Watermark{}, fmt.Errorf("virtuallog: close old hybrid handle for catch-up: %w", cerr)
		}
		h.remoteHandle = nil
		h.db = nil
	} else if h.db != nil {
		if cerr := h.db.Close(); cerr != nil {
			return replication.Watermark{}, fmt.Errorf("virtuallog: close old DB for catch-up: %w", cerr)
		}
		h.db = nil
	}

	failClosedSwap := func(swapErr error) (replication.Watermark, error) {
		h.dbClosed = true
		h.db = nil
		h.remoteHandle = nil
		return replication.Watermark{}, swapErr
	}

	if err := os.Rename(h.dbDir, backupDir); err != nil {
		return failClosedSwap(fmt.Errorf("virtuallog: backup old db dir %q for catch-up: %w", h.dbDir, err))
	}
	if err := os.Rename(stagedDBDir, h.dbDir); err != nil {
		_ = os.Rename(backupDir, h.dbDir)
		return failClosedSwap(fmt.Errorf("virtuallog: install catch-up db dir %q: %w", h.dbDir, err))
	}

	var (
		newHandle  *objstore.RemoteHandle
		newDB      *treedb.DB
		newApplier *replication.StateApplier
	)
	if h.hybridMount {
		newHandle, err = objstore.OpenHybridSnapshot(ctx, h.dbDir, h.backend, h.prefix, hybridOpts)
		if err != nil {
			_ = os.RemoveAll(h.dbDir)
			_ = os.Rename(backupDir, h.dbDir)
			return failClosedSwap(fmt.Errorf("virtuallog: reopen caught-up hybrid snapshot: %w", err))
		}
		if newHandle == nil || newHandle.DB == nil {
			if newHandle != nil {
				_ = newHandle.Close()
			}
			_ = os.RemoveAll(h.dbDir)
			_ = os.Rename(backupDir, h.dbDir)
			return failClosedSwap(fmt.Errorf("%w: reopened hybrid catch-up handle is nil", ErrInvalidConfig))
		}
		newDB = newHandle.DB
	} else {
		var dbOpts treedb.Options
		if h.dbOpts != nil {
			dbOpts = *h.dbOpts
		}
		dbOpts.Dir = h.dbDir
		newDB, err = treedb.Open(dbOpts)
		if err != nil {
			_ = os.RemoveAll(h.dbDir)
			_ = os.Rename(backupDir, h.dbDir)
			return failClosedSwap(fmt.Errorf("virtuallog: reopen caught-up treedb %q: %w", h.dbDir, err))
		}
	}

	newApplier, err = replication.NewStateApplier(newDB, h.applierOpts)
	if err != nil {
		if newHandle != nil {
			_ = newHandle.Close()
		} else {
			_ = newDB.Close()
		}
		_ = os.RemoveAll(h.dbDir)
		_ = os.Rename(backupDir, h.dbDir)
		return failClosedSwap(fmt.Errorf("virtuallog: create caught-up state applier: %w", err))
	}

	reopenedWM, err := newApplier.AppliedWatermark(h.partitionID)
	if err != nil || reopenedWM != targetWM {
		if newHandle != nil {
			_ = newHandle.Close()
		} else {
			_ = newDB.Close()
		}
		_ = os.RemoveAll(h.dbDir)
		_ = os.Rename(backupDir, h.dbDir)
		if err != nil {
			return failClosedSwap(fmt.Errorf("virtuallog: read caught-up watermark: %w", err))
		}
		return failClosedSwap(fmt.Errorf("%w: caught-up DB watermark %+v != expected %+v", replication.ErrWatermarkMismatch, reopenedWM, targetWM))
	}

	h.remoteHandle = newHandle
	h.db = newDB
	h.applier = newApplier
	h.lastManifest = cloneSnapshotManifest(targetManifest)
	h.expectedETag = targetETag
	etagCopy := targetETag
	h.etagPtr.Store(&etagCopy)
	if h.vlog != nil {
		h.vlog.UpdateManifestETag(targetETag)
	}
	if h.applyFuncFactory != nil {
		h.applyFn = h.applyFuncFactory(newDB)
	}
	return reopenedWM, nil
}

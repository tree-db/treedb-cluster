package virtuallog

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"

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

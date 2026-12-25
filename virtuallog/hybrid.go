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

	"github.com/prince776/go-dst-kit/dst"
	treedb "treedb.dev"
	"treedb.dev/objstore"
	"treedb.dev/replication"
)

type hybridMountResult struct {
	handle      *objstore.RemoteHandle
	applier     *replication.StateApplier
	manifest    *objstore.SnapshotManifest
	manifestKey string
	manifestRaw []byte
	etag        string
	empty       bool
}

type pinnedManifestBackend struct {
	inner objstore.Backend
	key   string
	raw   []byte
}

func (p *pinnedManifestBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return p.inner.Put(ctx, key, data, contentType)
}

func (p *pinnedManifestBackend) Get(ctx context.Context, key string) ([]byte, error) {
	if key == p.key {
		cp := make([]byte, len(p.raw))
		copy(cp, p.raw)
		return cp, nil
	}
	return p.inner.Get(ctx, key)
}

func (p *pinnedManifestBackend) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return p.inner.GetRange(ctx, key, offset, length)
}

func (p *pinnedManifestBackend) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return p.inner.Stat(ctx, key)
}

type pinnedManifestVerifiedBackend struct {
	pinnedManifestBackend
	vrb objstore.VerifiedRangeBackend
}

func (p *pinnedManifestVerifiedBackend) GetRangeVerified(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return p.vrb.GetRangeVerified(ctx, key, offset, length, expectedSize, expectedETag)
}

func newPinnedManifestBackend(inner objstore.Backend, fullKey string, raw []byte) objstore.Backend {
	if inner == nil || fullKey == "" || len(raw) == 0 {
		return inner
	}
	rawCopy := make([]byte, len(raw))
	copy(rawCopy, raw)
	base := pinnedManifestBackend{
		inner: inner,
		key:   fullKey,
		raw:   rawCopy,
	}
	if vrb, ok := inner.(objstore.VerifiedRangeBackend); ok {
		return &pinnedManifestVerifiedBackend{
			pinnedManifestBackend: base,
			vrb:                   vrb,
		}
	}
	return &base
}

func ensureEmptyDirForFreshMount(cleanDir string) error {
	info, err := os.Lstat(cleanDir)
	if errors.Is(err, os.ErrNotExist) {
		if mkErr := os.MkdirAll(cleanDir, 0o755); mkErr != nil {
			return fmt.Errorf("virtuallog: create empty partition dir %q: %w", cleanDir, mkErr)
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("virtuallog: stat empty partition dir %q: %w", cleanDir, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: empty-partition hybrid mount dir %q must not be a symlink", ErrInvalidConfig, cleanDir)
	}
	if !info.IsDir() {
		return fmt.Errorf("%w: empty-partition hybrid mount path %q is not a directory", ErrInvalidConfig, cleanDir)
	}
	entries, err := os.ReadDir(cleanDir)
	if err != nil {
		return fmt.Errorf("virtuallog: read empty partition dir %q: %w", cleanDir, err)
	}
	if len(entries) > 0 {
		return fmt.Errorf("%w: empty-partition hybrid mount requires empty DBDir %q", ErrInvalidConfig, cleanDir)
	}
	return nil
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
		// Empty-partition initial mount: require a fresh or verified-empty
		// local DBDir so we never silently adopt another partition's local DB.
		if dirErr := ensureEmptyDirForFreshMount(cleanDir); dirErr != nil {
			return hybridMountResult{}, dirErr
		}
		return hybridMountResult{empty: true}, nil
	}
	if err != nil {
		return hybridMountResult{}, fmt.Errorf("virtuallog: fetch hybrid manifest %q: %w", manifestKey, err)
	}
	if supportsCond {
		etag = strings.TrimSpace(etag)
		if etag == "" {
			return hybridMountResult{}, fmt.Errorf("%w: conditional backend returned empty ETag for %q", ErrInvalidConfig, manifestKey)
		}
	} else {
		// Never store informational ETags on non-conditional backends as a CAS fence.
		etag = ""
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

	rawCopy := make([]byte, len(raw))
	copy(rawCopy, raw)

	keepHandle = true
	return hybridMountResult{
		handle:      handle,
		applier:     applier,
		manifest:    cloneSnapshotManifest(handle.Manifest),
		manifestKey: openOpts.ManifestKey,
		manifestRaw: rawCopy,
		etag:        etag,
		empty:       false,
	}, nil
}

// checkpointCutHybridUnderApplyMu exports an incremental consensus-watermarked
// snapshot from a hybrid-mounted PartitionHost, carrying forward mounted remote
// segments via objstore.StageIncrementalSnapshot(..., lastManifest, ...) and
// publishing via PublishManifestConditional (when supported) or PublishManifest.
//
// Caller MUST hold h.applyMu (with h.opMu unlocked).
func (h *PartitionHost) checkpointCutHybridUnderApplyMu(
	ctx context.Context,
	wm replication.Watermark,
) (*objstore.SnapshotManifest, string, error) {
	if h.db == nil || h.remoteHandle == nil {
		return nil, "", ErrClosed
	}
	h.opMu.Lock()
	if h.closed {
		h.opMu.Unlock()
		return nil, "", ErrClosed
	}
	lastManifest := cloneSnapshotManifest(h.lastManifest)
	expectedETag := h.expectedETag
	h.opMu.Unlock()

	if lastManifest == nil {
		return nil, "", fmt.Errorf("%w: hybrid checkpoint requires prior manifest", ErrInvalidConfig)
	}
	if wm.PartitionID != h.partitionID {
		return nil, "", fmt.Errorf("%w: watermark partition %q != host partition %q", replication.ErrWatermarkMismatch, wm.PartitionID, h.partitionID)
	}

	supportsCond := objstore.SupportsConditional(h.backend)
	if strings.TrimSpace(expectedETag) != "" && !supportsCond {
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
		lastManifest,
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
	postWM, err := h.appliedWatermarkUnderApplyMu()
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
		newETag, err = objstore.PublishManifestConditional(ctx, cond, h.prefix, manifest, expectedETag)
		if err != nil {
			return nil, "", err
		}
	} else {
		if strings.TrimSpace(expectedETag) != "" {
			return nil, "", fmt.Errorf("virtuallog: ExpectedETag fencing requires objstore.ConditionalBackend: %w", errors.ErrUnsupported)
		}
		if err := objstore.PublishManifest(ctx, h.backend, h.prefix, manifest); err != nil {
			return nil, "", err
		}
		if meta, statErr := h.backend.Stat(ctx, joinObjstoreKey(h.prefix, objstore.DefaultManifestFileName)); statErr == nil {
			newETag = strings.TrimSpace(meta.ETag)
		}
	}

	h.opMu.Lock()
	if supportsCond {
		h.expectedETag = newETag
		etagCopy := newETag
		h.etagPtr.Store(&etagCopy)
		if h.vlog != nil {
			h.vlog.UpdateManifestETag(newETag)
		}
	} else {
		h.expectedETag = ""
		empty := ""
		h.etagPtr.Store(&empty)
		if h.vlog != nil {
			h.vlog.UpdateManifestETag("")
		}
	}
	h.lastManifest = cloneSnapshotManifest(manifest)
	h.setMountedSnapshotIDLocked(manifest.SnapshotID)
	h.opMu.Unlock()
	return cloneSnapshotManifest(manifest), newETag, nil
}

func watermarkStrictlyAfter(a, b replication.Watermark) bool {
	return a.Epoch > b.Epoch || (a.Epoch == b.Epoch && a.Index > b.Index)
}

func mergePinnedSnapshotIDs(groups ...[]string) []string {
	total := 0
	for _, g := range groups {
		total += len(g)
	}
	if total == 0 {
		return nil
	}
	seen := make(map[string]struct{}, total)
	out := make([]string, 0, total)
	for _, g := range groups {
		for _, id := range g {
			trimmed := strings.TrimSpace(id)
			if trimmed == "" {
				continue
			}
			if _, dup := seen[trimmed]; dup {
				continue
			}
			seen[trimmed] = struct{}{}
			out = append(out, trimmed)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func isStaleRemoteReadError(err error) bool {
	return errors.Is(err, objstore.ErrRemoteSnapshotStale) || errors.Is(err, objstore.ErrNotFound)
}

const maxStaleRemountReplayAttempts = 8

// recoverStaleHybridRead remounts a hybrid RoleFollower onto the latest live
// remote snapshot when a lazy cold read encounters a GC-reclaimed segment
// (ErrRemoteSnapshotStale / ErrNotFound), replaying the staged DB through the
// live applied watermark BEFORE swapping so concurrent readers never observe
// a regressed watermark, and then ensuring the local watermark satisfies
// (reqEpoch, reqIndex).
func (h *PartitionHost) recoverStaleHybridRead(ctx context.Context, reqEpoch, reqIndex uint64) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	h.opMu.Lock()
	if h.closed {
		h.opMu.Unlock()
		return ErrClosed
	}
	if h.role != RoleFollower {
		h.opMu.Unlock()
		return ErrReadOnlyReplica
	}
	if !h.hybridMount || h.backend == nil || strings.TrimSpace(h.prefix) == "" {
		h.opMu.Unlock()
		return ErrInvalidConfig
	}
	if h.vlog == nil || h.vlog.ActiveLoglet() == nil {
		h.opMu.Unlock()
		return ErrNoActiveLoglet
	}
	activeLoglet := h.vlog.ActiveLoglet()
	activeEpoch := activeLoglet.Epoch()
	prevWM := h.appliedWM
	h.opMu.Unlock()

	if _, err := h.catchUpFromSnapshot(ctx, activeLoglet, activeEpoch, prevWM, true); err != nil {
		return err
	}

	needEpoch, needIndex := reqEpoch, reqIndex
	if prevWM.Index > 0 {
		needEpoch, needIndex = maxWatermarkFloor(needEpoch, needIndex, prevWM.Epoch, prevWM.Index)
	}
	if needEpoch > 0 || needIndex > 0 {
		if err := h.waitForWatermark(ctx, needEpoch, needIndex); err != nil {
			return err
		}
	}
	return nil
}

func maxWatermarkFloor(e1, i1, e2, i2 uint64) (uint64, uint64) {
	// Wildcard epoch (0) with a non-zero index specifies a minimum log index
	// floor on the active epoch: preserve max(i1, i2) when merging with a
	// concrete non-zero epoch so ReadOptions{MinEpoch: 0, MinIndex: N} is never
	// silently dropped by an epoch-tagged SafeTime or ReadIndex floor.
	if e1 == 0 && i1 > 0 && e2 > 0 {
		if i1 > i2 {
			return e2, i1
		}
		return e2, i2
	}
	if e2 == 0 && i2 > 0 && e1 > 0 {
		if i2 > i1 {
			return e1, i2
		}
		return e1, i1
	}
	if e2 > e1 || (e2 == e1 && i2 > i1) {
		return e2, i2
	}
	return e1, i1
}

// replayStagedLoglet advances a staged catch-up DB from stagedWM through wantWM
// by replaying committed records from loglet strictly outside opMu/dbMu.
// It fails closed on cross-epoch regression (wantWM.Epoch > stagedWM.Epoch) or
// incomplete replay so a remounted DB never exposes a watermark below wantWM.
func (h *PartitionHost) replayStagedLoglet(
	ctx context.Context,
	stageDB *treedb.DB,
	stageApplier *replication.StateApplier,
	loglet Loglet,
	stagedWM replication.Watermark,
	wantWM replication.Watermark,
) (replication.Watermark, error) {
	if !watermarkStrictlyAfter(wantWM, stagedWM) {
		return stagedWM, nil
	}
	if wantWM.Epoch > stagedWM.Epoch {
		return stagedWM, fmt.Errorf("%w: cannot replay stale hybrid remount across epoch boundary (staged epoch %d < local applied epoch %d)", ErrStaleEpoch, stagedWM.Epoch, wantWM.Epoch)
	}
	if loglet == nil {
		return stagedWM, fmt.Errorf("%w: active loglet is nil for staged tail replay", ErrNoActiveLoglet)
	}
	if loglet.Epoch() != wantWM.Epoch {
		return stagedWM, fmt.Errorf("%w: loglet epoch %d != required replay epoch %d", ErrStaleEpoch, loglet.Epoch(), wantWM.Epoch)
	}

	var stageApplyFn replication.ApplyFunc
	if h.applyFuncFactory != nil {
		stageApplyFn = h.applyFuncFactory(stageDB)
	} else {
		h.opMu.Lock()
		stageApplyFn = h.applyFn
		h.opMu.Unlock()
	}
	if stageApplyFn == nil {
		return stagedWM, fmt.Errorf("%w: cannot replay staged tail without ApplyFunc", ErrInvalidConfig)
	}

	fromIndex := stagedWM.Index + 1
	for fromIndex <= wantWM.Index {
		if err := ctx.Err(); err != nil {
			return stagedWM, err
		}
		limit := defaultReplayBatchSize
		if remaining := wantWM.Index - fromIndex + 1; remaining < uint64(limit) {
			limit = int(remaining)
		}
		recs, err := loglet.ReadRange(ctx, fromIndex, limit)
		if err != nil {
			return stagedWM, err
		}
		if len(recs) == 0 {
			break
		}
		progressed := false
		for _, rec := range recs {
			if rec.Watermark.Index < fromIndex {
				continue
			}
			if rec.Watermark.Index > wantWM.Index {
				break
			}
			env, decErr := envelopeFromRecord(rec)
			if decErr != nil {
				return stagedWM, decErr
			}
			if valErr := validateRecordEnvelope(env, h.partitionID, loglet.Epoch()); valErr != nil {
				return stagedWM, valErr
			}
			if _, applyErr := stageApplier.Apply(ctx, env, stageApplyFn); applyErr != nil {
				return stagedWM, fmt.Errorf("virtuallog: staged replay apply epoch %d index %d: %w", env.Watermark.Epoch, env.Watermark.Index, applyErr)
			}
			fromIndex = rec.Watermark.Index + 1
			progressed = true
		}
		if !progressed {
			break
		}
	}

	finalWM, err := stageApplier.AppliedWatermark(h.partitionID)
	if err != nil {
		return stagedWM, fmt.Errorf("virtuallog: read staged watermark after tail replay: %w", err)
	}
	if !watermarkAtLeast(finalWM, wantWM.Epoch, wantWM.Index) {
		return finalWM, fmt.Errorf("virtuallog: incomplete staged tail replay for stale hybrid remount: staged watermark %+v < required %+v", finalWM, wantWM)
	}
	return finalWM, nil
}

// catchUpFromSnapshot recovers a lagging RoleFollower PartitionHost when a
// required WAL segment has been pruned (ErrWALPruned) or when an active hybrid
// mount's remote segment has been reclaimed by GC (allowStaleRemount=true). It
// stages the latest durable remote snapshot into a sibling temporary directory
// outside opMu/dbMu (and when allowStaleRemount is true, replays committed WAL
// through the live applied watermark before swapping so concurrent readers
// never observe a watermark regression), verifies partition/epoch/watermark
// safety, and atomically swaps the local DB directory under opMu -> dbMu.
func (h *PartitionHost) catchUpFromSnapshot(
	ctx context.Context,
	activeLoglet Loglet,
	maxEpoch uint64,
	minCurrentWM replication.Watermark,
	allowStaleRemount bool,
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
	if !allowStaleRemount && h.canCatchUpRangeFromSnapshot() && (!h.ownsDB || h.backend == nil) {
		return h.catchUpRangeFromSnapshot(ctx, maxEpoch, minCurrentWM, false)
	}
	if !h.ownsDB {
		return replication.Watermark{}, fmt.Errorf("%w: %w: cannot perform whole-DB snapshot catch-up on SharedDB host", ErrInvalidConfig, errors.ErrUnsupported)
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
		targetManifest     *objstore.SnapshotManifest
		targetWM           replication.Watermark
		expectedSwappedWM  replication.Watermark
		targetETag         string
		hybridOpts         objstore.OpenOptions
		versionedRawBytes  []byte
		supportsCondTarget = objstore.SupportsConditional(h.backend)
	)

	curMountedSnapID := h.MountedSnapshotID()

	if h.hybridMount {
		manifestKey := joinObjstoreKey(h.prefix, objstore.DefaultManifestFileName)
		gwe, hasGWE := h.backend.(objstore.GetWithETagBackend)
		if supportsCondTarget && !hasGWE {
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
		if supportsCondTarget {
			targetETag = strings.TrimSpace(targetETag)
			if targetETag == "" {
				return replication.Watermark{}, fmt.Errorf("%w: conditional backend returned empty ETag for %q", ErrInvalidConfig, manifestKey)
			}
		} else {
			targetETag = ""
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
		if allowStaleRemount {
			if fetched.SnapshotID == curMountedSnapID {
				return replication.Watermark{}, fmt.Errorf("%w: remote snapshot %q matches currently mounted stale snapshot", objstore.ErrRemoteSnapshotStale, fetched.SnapshotID)
			}
		} else if !watermarkStrictlyAfter(targetWM, minCurrentWM) {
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
		if allowStaleRemount && watermarkStrictlyAfter(minCurrentWM, stagedWM) {
			replayedWM, rerr := h.replayStagedLoglet(ctx, stageHandle.DB, stageApplier, activeLoglet, stagedWM, minCurrentWM)
			if rerr != nil {
				_ = stageHandle.Close()
				return replication.Watermark{}, rerr
			}
			stagedWM = replayedWM
		}
		if err := stageHandle.Close(); err != nil {
			return replication.Watermark{}, fmt.Errorf("virtuallog: close staged hybrid catch-up handle: %w", err)
		}
		if vraw, verr := h.backend.Get(ctx, joinObjstoreKey(h.prefix, hybridOpts.ManifestKey)); verr == nil {
			versionedRawBytes = vraw
		}
		targetManifest = cloneSnapshotManifest(&fetched)
		expectedSwappedWM = stagedWM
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
		expectedSwappedWM = restoredWM
		if supportsCondTarget {
			targetETag = strings.TrimSpace(etag)
		} else {
			targetETag = ""
		}
	}

	// Acquire applyMu per attempt. Release applyMu before any retry
	// reopen/replay outside locks; once ready to swap, keep applyMu held (with
	// opMu unlocked) across dbMu close/rename/reopen so opMu is never held
	// across db.Close and dbMu -> opMu never occurs.
	for attempt := 0; ; attempt++ {
		h.applyMu.Lock()
		h.opMu.Lock()
		if h.closed {
			h.opMu.Unlock()
			h.applyMu.Unlock()
			return replication.Watermark{}, ErrClosed
		}
		if h.role != RoleFollower {
			h.opMu.Unlock()
			h.applyMu.Unlock()
			return replication.Watermark{}, ErrReadOnlyReplica
		}
		if err := ctx.Err(); err != nil {
			h.opMu.Unlock()
			h.applyMu.Unlock()
			return replication.Watermark{}, err
		}
		lastManifest := cloneSnapshotManifest(h.lastManifest)
		nextLoglet := activeLoglet
		if h.vlog != nil {
			if active := h.vlog.ActiveLoglet(); active != nil {
				nextLoglet = active
			}
		}
		h.opMu.Unlock()

		curWM, err := h.appliedWatermarkUnderApplyMu()
		if err != nil {
			h.applyMu.Unlock()
			return replication.Watermark{}, err
		}
		if allowStaleRemount {
			if lastManifest != nil {
				if lastManifest.SnapshotID == targetManifest.SnapshotID {
					h.applyMu.Unlock()
					return curWM, nil
				}
				if !watermarkAtLeast(targetWM, lastManifest.ConsensusEpoch, lastManifest.ConsensusIndex) {
					h.applyMu.Unlock()
					return replication.Watermark{}, fmt.Errorf("%w: remote snapshot %q watermark %+v is older than mounted snapshot %q (epoch=%d index=%d)",
						objstore.ErrRemoteSnapshotStale, targetManifest.SnapshotID, targetWM, lastManifest.SnapshotID, lastManifest.ConsensusEpoch, lastManifest.ConsensusIndex)
				}
			}
			if watermarkStrictlyAfter(curWM, expectedSwappedWM) {
				h.applyMu.Unlock()
				if !h.hybridMount {
					return replication.Watermark{}, fmt.Errorf("%w: live watermark %+v advanced past staged snapshot %+v", ErrStaleEpoch, curWM, expectedSwappedWM)
				}
				if curWM.Epoch > expectedSwappedWM.Epoch {
					return replication.Watermark{}, fmt.Errorf("%w: cannot replay stale hybrid remount across epoch boundary (staged epoch %d < live epoch %d)", ErrStaleEpoch, expectedSwappedWM.Epoch, curWM.Epoch)
				}
				if attempt+1 >= maxStaleRemountReplayAttempts {
					return replication.Watermark{}, fmt.Errorf("virtuallog: stale hybrid remount could not catch up to live watermark %+v (staged %+v) after %d attempts", curWM, expectedSwappedWM, maxStaleRemountReplayAttempts)
				}
				reopenBackend := newPinnedManifestBackend(
					h.backend,
					joinObjstoreKey(h.prefix, hybridOpts.ManifestKey),
					versionedRawBytes,
				)
				retryHandle, rerr := objstore.OpenHybridSnapshot(ctx, stagedDBDir, reopenBackend, h.prefix, hybridOpts)
				if rerr != nil {
					return replication.Watermark{}, fmt.Errorf("virtuallog: reopen staged hybrid dir for tail catch-up: %w", rerr)
				}
				if retryHandle == nil || retryHandle.DB == nil {
					if retryHandle != nil {
						_ = retryHandle.Close()
					}
					return replication.Watermark{}, fmt.Errorf("%w: reopened staged hybrid handle is nil", ErrInvalidConfig)
				}
				retryApplier, aerr := replication.NewStateApplier(retryHandle.DB, h.applierOpts)
				if aerr != nil {
					_ = retryHandle.Close()
					return replication.Watermark{}, fmt.Errorf("virtuallog: create retry staged state applier: %w", aerr)
				}
				replayedWM, replayErr := h.replayStagedLoglet(ctx, retryHandle.DB, retryApplier, nextLoglet, expectedSwappedWM, curWM)
				closeErr := retryHandle.Close()
				if replayErr != nil {
					return replication.Watermark{}, replayErr
				}
				if closeErr != nil {
					return replication.Watermark{}, fmt.Errorf("virtuallog: close retry staged hybrid handle: %w", closeErr)
				}
				expectedSwappedWM = replayedWM
				continue
			}
		} else if !watermarkStrictlyAfter(targetWM, curWM) {
			h.applyMu.Unlock()
			return curWM, nil
		}
		// Keep h.applyMu held (with h.opMu unlocked) through the swap below.
		break
	}
	defer h.applyMu.Unlock()

	h.opMu.Lock()
	if h.closed {
		h.opMu.Unlock()
		return replication.Watermark{}, ErrClosed
	}
	prevManifestKey := h.hybridManifestKey
	if prevManifestKey == "" {
		prevManifestKey = objstore.DefaultManifestFileName
	}
	prevManifestRaw := h.hybridManifestRaw
	h.opMu.Unlock()

	h.dbMu.Lock()
	if h.dbClosed {
		h.dbMu.Unlock()
		return replication.Watermark{}, ErrClosed
	}
	if err := ctx.Err(); err != nil {
		h.dbMu.Unlock()
		return replication.Watermark{}, err
	}

	// Capture original DB reopen metadata before closing so any swap/reopen
	// failure can cleanly restore a usable DB without permanently stranding
	// the replica in ErrClosed.
	hadHybrid := h.remoteHandle != nil

	// Close the active local DB / hybrid handle before swapping directories.
	if h.remoteHandle != nil {
		if cerr := h.remoteHandle.Close(); cerr != nil {
			h.dbMu.Unlock()
			return replication.Watermark{}, fmt.Errorf("virtuallog: close old hybrid handle for catch-up: %w", cerr)
		}
		h.remoteHandle = nil
		h.db = nil
	} else if h.db != nil {
		if cerr := h.db.Close(); cerr != nil {
			h.dbMu.Unlock()
			return replication.Watermark{}, fmt.Errorf("virtuallog: close old DB for catch-up: %w", cerr)
		}
		h.db = nil
	}

	// Once committed to swapping h.dbDir, use a bounded non-canceled context so
	// an expiring caller deadline cannot abort the swap or rollback mid-flight.
	reopenCtx, cancelReopen := dst.WithTimeout(h.world, context.WithoutCancel(ctx), defaultGCRefreshTimeout)
	defer cancelReopen()

	// rollbackAndReopen MUST be called while holding h.dbMu and always releases
	// h.dbMu before returning (and before acquiring h.opMu).
	rollbackAndReopen := func(restoreBackup bool, swapErr error) (replication.Watermark, error) {
		if restoreBackup {
			_ = os.RemoveAll(h.dbDir)
			if rerr := os.Rename(backupDir, h.dbDir); rerr != nil {
				h.dbClosed = true
				h.db = nil
				h.remoteHandle = nil
				h.dbMu.Unlock()
				return replication.Watermark{}, fmt.Errorf("%w (restore backup dir failed: %v)", swapErr, rerr)
			}
		}

		var (
			restoredHandle  *objstore.RemoteHandle
			restoredDB      *treedb.DB
			restoredApplier *replication.StateApplier
			reopenErr       error
		)
		if hadHybrid {
			prevOpts := h.hybridOpenOpts
			prevOpts.ManifestKey = prevManifestKey
			if prevOpts.DBOptions != nil {
				cp := *prevOpts.DBOptions
				prevOpts.DBOptions = &cp
			} else if h.dbOpts != nil {
				cp := *h.dbOpts
				prevOpts.DBOptions = &cp
			}
			rollbackBackend := newPinnedManifestBackend(
				h.backend,
				joinObjstoreKey(h.prefix, prevOpts.ManifestKey),
				prevManifestRaw,
			)
			restoredHandle, reopenErr = objstore.OpenHybridSnapshot(reopenCtx, h.dbDir, rollbackBackend, h.prefix, prevOpts)
			if reopenErr == nil && (restoredHandle == nil || restoredHandle.DB == nil) {
				if restoredHandle != nil {
					_ = restoredHandle.Close()
				}
				reopenErr = errors.New("rollback OpenHybridSnapshot returned nil DB")
			}
			if reopenErr == nil {
				restoredDB = restoredHandle.DB
			}
		} else {
			var dbOpts treedb.Options
			if h.dbOpts != nil {
				dbOpts = *h.dbOpts
			}
			dbOpts.Dir = h.dbDir
			restoredDB, reopenErr = treedb.Open(dbOpts)
		}
		if reopenErr == nil {
			restoredApplier, reopenErr = replication.NewStateApplier(restoredDB, h.applierOpts)
			if reopenErr != nil {
				if restoredHandle != nil {
					_ = restoredHandle.Close()
				} else {
					_ = restoredDB.Close()
				}
			}
		}
		if reopenErr != nil {
			h.dbClosed = true
			h.db = nil
			h.remoteHandle = nil
			h.dbMu.Unlock()
			return replication.Watermark{}, fmt.Errorf("%w (rollback reopen failed: %v)", swapErr, reopenErr)
		}

		restoredWM, werr := restoredApplier.AppliedWatermark(h.partitionID)
		h.remoteHandle = restoredHandle
		h.db = restoredDB
		h.applier = restoredApplier
		h.dbClosed = false
		h.dbMu.Unlock()

		var restoredApplyFn replication.ApplyFunc
		if h.applyFuncFactory != nil {
			restoredApplyFn = h.applyFuncFactory(restoredDB)
		}

		h.opMu.Lock()
		if h.applyFuncFactory != nil {
			h.applyFn = restoredApplyFn
		}
		if werr == nil {
			h.setAppliedWMLocked(restoredWM)
		}
		h.opMu.Unlock()
		return replication.Watermark{}, swapErr
	}

	if err := os.Rename(h.dbDir, backupDir); err != nil {
		return rollbackAndReopen(false, fmt.Errorf("virtuallog: backup old db dir %q for catch-up: %w", h.dbDir, err))
	}
	if err := os.Rename(stagedDBDir, h.dbDir); err != nil {
		return rollbackAndReopen(true, fmt.Errorf("virtuallog: install catch-up db dir %q: %w", h.dbDir, err))
	}

	var (
		newHandle  *objstore.RemoteHandle
		newDB      *treedb.DB
		newApplier *replication.StateApplier
	)
	if h.hybridMount {
		newHandle, err = objstore.OpenHybridSnapshot(reopenCtx, h.dbDir, h.backend, h.prefix, hybridOpts)
		if err != nil {
			return rollbackAndReopen(true, fmt.Errorf("virtuallog: reopen caught-up hybrid snapshot: %w", err))
		}
		if newHandle == nil || newHandle.DB == nil {
			if newHandle != nil {
				_ = newHandle.Close()
			}
			return rollbackAndReopen(true, fmt.Errorf("%w: reopened hybrid catch-up handle is nil", ErrInvalidConfig))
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
			return rollbackAndReopen(true, fmt.Errorf("virtuallog: reopen caught-up treedb %q: %w", h.dbDir, err))
		}
	}

	newApplier, err = replication.NewStateApplier(newDB, h.applierOpts)
	if err != nil {
		if newHandle != nil {
			_ = newHandle.Close()
		} else {
			_ = newDB.Close()
		}
		return rollbackAndReopen(true, fmt.Errorf("virtuallog: create caught-up state applier: %w", err))
	}

	reopenedWM, err := newApplier.AppliedWatermark(h.partitionID)
	if err != nil || reopenedWM != expectedSwappedWM {
		if newHandle != nil {
			_ = newHandle.Close()
		} else {
			_ = newDB.Close()
		}
		if err != nil {
			return rollbackAndReopen(true, fmt.Errorf("virtuallog: read caught-up watermark: %w", err))
		}
		return rollbackAndReopen(true, fmt.Errorf("%w: caught-up DB watermark %+v != expected %+v", replication.ErrWatermarkMismatch, reopenedWM, expectedSwappedWM))
	}

	h.remoteHandle = newHandle
	h.db = newDB
	h.applier = newApplier
	h.dbMu.Unlock()

	var newApplyFn replication.ApplyFunc
	if h.applyFuncFactory != nil {
		newApplyFn = h.applyFuncFactory(newDB)
	}

	h.opMu.Lock()
	h.lastManifest = cloneSnapshotManifest(targetManifest)
	h.setMountedSnapshotIDLocked(targetManifest.SnapshotID)
	if h.hybridMount {
		h.hybridManifestKey = hybridOpts.ManifestKey
		h.hybridManifestRaw = versionedRawBytes
	}
	if supportsCondTarget {
		h.expectedETag = targetETag
		etagCopy := targetETag
		h.etagPtr.Store(&etagCopy)
		if h.vlog != nil {
			h.vlog.UpdateManifestETag(targetETag)
		}
	} else {
		h.expectedETag = ""
		empty := ""
		h.etagPtr.Store(&empty)
		if h.vlog != nil {
			h.vlog.UpdateManifestETag("")
		}
	}
	if h.applyFuncFactory != nil {
		h.applyFn = newApplyFn
	}
	h.setAppliedWMLocked(reopenedWM)
	h.opMu.Unlock()
	return reopenedWM, nil
}

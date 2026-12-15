package virtuallog

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"

	treedb "treedb.dev"
	"treedb.dev/objstore"
	"treedb.dev/replication"
)

const defaultReplayBatchSize = 256

// PartitionHostConfig configures a Phase 0 single-owner PartitionHost.
//
// In Phase 0, each PartitionHost owns one dedicated *treedb.DB rooted at DBDir,
// matching the whole-dbDir granularity of replication.ExportSnapshotCut and
// replication.InstallSnapshotCut.
type PartitionHostConfig struct {
	PartitionID string
	OwnerID     string
	DBDir       string
	Backend     objstore.Backend
	Prefix      string
	Loglet      Loglet

	// ApplyFunc applies committed command envelopes during cold-mount tail
	// replay, catch-up before applying a newer index, and as the default when
	// Propose is called with a nil applyFn.
	ApplyFunc replication.ApplyFunc

	// ApplyFuncFactory, when non-nil, is invoked with the opened *treedb.DB
	// before cold-mount tail replay begins, taking precedence over ApplyFunc.
	// Use this when read-modify-write ApplyFuncs need to read from the opened DB.
	ApplyFuncFactory func(db *treedb.DB) replication.ApplyFunc

	// ApplierOpts configures the underlying replication.StateApplier.
	ApplierOpts replication.Options

	// DBOptions optionally customizes treedb.Open options. Dir is always
	// overridden to DBDir.
	DBOptions *treedb.Options
}

// PartitionHost mounts a single partition onto a local *treedb.DB, replays any
// committed Loglet tail records through replication.StateApplier, serves
// linearizable proposals, exports CAS-fenced snapshot cuts, and orchestrates
// Hot<->Cold epoch handoffs.
type PartitionHost struct {
	opMu sync.Mutex

	partitionID string
	ownerID     string
	dbDir       string
	backend     objstore.Backend
	prefix      string
	keyPrefix   string
	applyFn     replication.ApplyFunc

	db           *treedb.DB
	applier      *replication.StateApplier
	vlog         *VirtualLog
	expectedETag string
	closed       bool
}

// OpenPartitionHost mounts a partition from cfg.Backend/cfg.Prefix into
// cfg.DBDir, initializes a fresh DB on empty-partition mount (objstore.ErrNotFound
// -> zero Watermark and ExpectedETag == ""), opens *treedb.DB + StateApplier,
// and replays any committed tail records from cfg.Loglet above the restored
// snapshot watermark.
func OpenPartitionHost(ctx context.Context, cfg PartitionHostConfig) (*PartitionHost, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(cfg.PartitionID) == "" {
		return nil, fmt.Errorf("%w: partition_id is empty", ErrInvalidConfig)
	}
	if strings.TrimSpace(cfg.DBDir) == "" {
		return nil, fmt.Errorf("%w: db_dir is empty", ErrInvalidConfig)
	}
	if cfg.Backend == nil {
		return nil, fmt.Errorf("%w: objstore backend is nil", ErrInvalidConfig)
	}
	if cfg.Loglet == nil {
		return nil, fmt.Errorf("%w: loglet is nil", ErrNoActiveLoglet)
	}

	cleanDir := filepath.Clean(cfg.DBDir)
	var expectedETag string

	_, restoredWM, etag, installErr := replication.InstallSnapshotCutWithPrefix(
		ctx,
		cfg.Backend,
		cfg.Prefix,
		cleanDir,
		cfg.ApplierOpts.KeyPrefix,
	)
	switch {
	case installErr == nil:
		if restoredWM.PartitionID != cfg.PartitionID {
			return nil, fmt.Errorf("%w: restored snapshot partition %q != configured %q", ErrInvalidConfig, restoredWM.PartitionID, cfg.PartitionID)
		}
		if restoredWM.Epoch > cfg.Loglet.Epoch() {
			return nil, fmt.Errorf("%w: restored snapshot epoch %d > loglet epoch %d", ErrStaleEpoch, restoredWM.Epoch, cfg.Loglet.Epoch())
		}
		expectedETag = etag
	case errors.Is(installErr, objstore.ErrNotFound):
		// Verify that <prefix>/manifest.json itself is absent before treating
		// the partition as empty; if manifest.json exists (or Stat fails with
		// another error), installErr was caused by a missing metadata/segment
		// object and we MUST fail closed.
		manifestKey := joinObjstoreKey(cfg.Prefix, objstore.DefaultManifestFileName)
		if _, statErr := cfg.Backend.Stat(ctx, manifestKey); !errors.Is(statErr, objstore.ErrNotFound) {
			if statErr == nil {
				return nil, fmt.Errorf("virtuallog: install snapshot cut failed with missing snapshot object while manifest %q exists: %w", manifestKey, installErr)
			}
			return nil, fmt.Errorf("virtuallog: install snapshot cut (%w); stat manifest %q: %w", installErr, manifestKey, statErr)
		}
		// Empty-partition initial mount: start at zero Watermark with empty
		// ExpectedETag so the first ExportSnapshotCut fences creation via
		// If-None-Match: *.
		if err := os.MkdirAll(cleanDir, 0o755); err != nil {
			return nil, fmt.Errorf("virtuallog: create empty partition dir %q: %w", cleanDir, err)
		}
		expectedETag = ""
	default:
		return nil, fmt.Errorf("virtuallog: install snapshot cut: %w", installErr)
	}

	var dbOpts treedb.Options
	if cfg.DBOptions != nil {
		dbOpts = *cfg.DBOptions
	}
	dbOpts.Dir = cleanDir
	db, err := treedb.Open(dbOpts)
	if err != nil {
		return nil, fmt.Errorf("virtuallog: open treedb %q: %w", cleanDir, err)
	}

	applier, err := replication.NewStateApplier(db, cfg.ApplierOpts)
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("virtuallog: create state applier: %w", err)
	}

	vlog, err := NewVirtualLog(cfg.PartitionID, cfg.OwnerID, cfg.Loglet, expectedETag)
	if err != nil {
		_ = db.Close()
		return nil, err
	}

	applyFn := cfg.ApplyFunc
	if cfg.ApplyFuncFactory != nil {
		applyFn = cfg.ApplyFuncFactory(db)
	}

	host := &PartitionHost{
		partitionID:  cfg.PartitionID,
		ownerID:      cfg.OwnerID,
		dbDir:        cleanDir,
		backend:      cfg.Backend,
		prefix:       cfg.Prefix,
		keyPrefix:    cfg.ApplierOpts.KeyPrefix,
		applyFn:      applyFn,
		db:           db,
		applier:      applier,
		vlog:         vlog,
		expectedETag: expectedETag,
	}

	if err := host.replayFromLogletLocked(ctx, cfg.Loglet, 0); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("virtuallog: replay committed tail on mount: %w", err)
	}
	return host, nil
}

// DB returns the underlying *treedb.DB owned by this PartitionHost.
func (h *PartitionHost) DB() *treedb.DB {
	return h.db
}

// Applier returns the underlying *replication.StateApplier.
func (h *PartitionHost) Applier() *replication.StateApplier {
	return h.applier
}

// VirtualLog returns the underlying *VirtualLog.
func (h *PartitionHost) VirtualLog() *VirtualLog {
	return h.vlog
}

// Watermark returns the persisted applied watermark from TreeDB.
func (h *PartitionHost) Watermark() (replication.Watermark, error) {
	h.opMu.Lock()
	defer h.opMu.Unlock()
	if h.closed {
		return replication.Watermark{}, ErrClosed
	}
	return h.applier.AppliedWatermark(h.partitionID)
}

// CurrentETag returns the manifest ETag currently tracked for CAS-fenced
// ExportSnapshotCut operations.
func (h *PartitionHost) CurrentETag() string {
	h.opMu.Lock()
	defer h.opMu.Unlock()
	return h.expectedETag
}

// Propose appends a command envelope to the active Loglet, catches up any prior
// committed records in the epoch, and applies the command atomically through
// replication.StateApplier.
func (h *PartitionHost) Propose(
	ctx context.Context,
	idempotencyKey string,
	payload []byte,
	applyFn replication.ApplyFunc,
) (AppendResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return AppendResult{}, err
	}

	h.opMu.Lock()
	defer h.opMu.Unlock()
	if h.closed {
		return AppendResult{}, ErrClosed
	}

	fn := applyFn
	if fn == nil {
		fn = h.applyFn
	}
	if fn == nil {
		return AppendResult{}, fmt.Errorf("%w: applyFunc is nil", ErrInvalidConfig)
	}

	epoch := h.vlog.Epoch()
	payloadCopy := make([]byte, len(payload))
	copy(payloadCopy, payload)

	env := replication.CommandEnvelope{
		Version: replication.EnvelopeVersionV1,
		Watermark: replication.Watermark{
			PartitionID: h.partitionID,
			Epoch:       epoch,
		},
		IdempotencyKey: idempotencyKey,
		Payload:        payloadCopy,
	}

	committedWM, err := h.vlog.Append(ctx, env)
	if err != nil {
		return AppendResult{}, err
	}
	env.Watermark = committedWM

	// Catch up any committed entries strictly below committedWM.Index before
	// applying committedWM so StateApplier never skips an earlier committed
	// record (e.g., from a prior timed-out client or leader change).
	if committedWM.Index > 1 {
		if err := h.replayFromLogletLocked(ctx, h.vlog.ActiveLoglet(), committedWM.Index-1); err != nil {
			return AppendResult{}, err
		}
	}

	res, err := h.applier.Apply(ctx, env, fn)
	if err != nil {
		return AppendResult{}, err
	}
	return AppendResult{
		Watermark: res.Watermark,
		Response:  res.Response,
		Duplicate: res.Duplicate,
	}, nil
}

// CheckpointCut exports a consensus-watermarked whole-dbDir snapshot cut via
// replication.ExportSnapshotCut using the host's tracked ExpectedETag and
// updates ExpectedETag to the newly published ETag on success.
func (h *PartitionHost) CheckpointCut(ctx context.Context) (*objstore.SnapshotManifest, string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}

	h.opMu.Lock()
	defer h.opMu.Unlock()
	if h.closed {
		return nil, "", ErrClosed
	}
	return h.checkpointCutLocked(ctx)
}

func (h *PartitionHost) checkpointCutLocked(ctx context.Context) (*objstore.SnapshotManifest, string, error) {
	wm, err := h.applier.AppliedWatermark(h.partitionID)
	if err != nil {
		return nil, "", err
	}
	if wm.Index == 0 {
		return nil, "", fmt.Errorf("%w: cannot checkpoint empty partition with index 0", replication.ErrInvalidWatermark)
	}

	manifest, newETag, err := replication.ExportSnapshotCut(
		ctx,
		h.db,
		h.dbDir,
		h.backend,
		h.prefix,
		wm,
		replication.SnapshotCutOptions{
			ExpectedETag: h.expectedETag,
			KeyPrefix:    h.keyPrefix,
			Applier:      h.applier,
		},
	)
	if err != nil {
		return nil, "", err
	}
	h.expectedETag = newETag
	h.vlog.UpdateManifestETag(newETag)
	return manifest, newETag, nil
}

// SwitchLoglet executes a generic epoch handoff (E -> E+1) on the PartitionHost,
// sealing E, draining any unapplied tail records, exporting a CAS-fenced
// snapshot cut at E's sealed watermark, and attaching E+1.
func (h *PartitionHost) SwitchLoglet(ctx context.Context, nextFactory LogletFactory) (EpochDescriptor, error) {
	return h.switchTier(ctx, "", nextFactory)
}

// Promote transitions the PartitionHost from TierColdS3CAS (epoch E) to
// TierHotSafekeeper (epoch E+1).
func (h *PartitionHost) Promote(ctx context.Context, nextFactory LogletFactory) (EpochDescriptor, error) {
	return h.switchTier(ctx, TierHotSafekeeper, nextFactory)
}

// Demote transitions the PartitionHost from TierHotSafekeeper (epoch E) to
// TierColdS3CAS (epoch E+1).
func (h *PartitionHost) Demote(ctx context.Context, nextFactory LogletFactory) (EpochDescriptor, error) {
	return h.switchTier(ctx, TierColdS3CAS, nextFactory)
}

func (h *PartitionHost) switchTier(ctx context.Context, targetTier Tier, nextFactory LogletFactory) (EpochDescriptor, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return EpochDescriptor{}, err
	}

	h.opMu.Lock()
	defer h.opMu.Unlock()
	if h.closed {
		return EpochDescriptor{}, ErrClosed
	}

	cutFn := func(cutCtx context.Context, sealedLoglet Loglet, sealedWM replication.Watermark) (string, error) {
		if err := h.replayFromLogletLocked(cutCtx, sealedLoglet, sealedWM.Index); err != nil {
			return "", err
		}
		curWM, err := h.applier.AppliedWatermark(h.partitionID)
		if err != nil {
			return "", err
		}
		if curWM.Index == 0 {
			// Partition has no applied commands yet; nothing to snapshot.
			return h.expectedETag, nil
		}
		_, newETag, err := h.checkpointCutLocked(cutCtx)
		if err != nil {
			return "", err
		}
		return newETag, nil
	}

	var (
		desc EpochDescriptor
		err  error
	)
	switch targetTier {
	case TierHotSafekeeper:
		desc, err = h.vlog.Promote(ctx, nextFactory, cutFn)
	case TierColdS3CAS:
		desc, err = h.vlog.Demote(ctx, nextFactory, cutFn)
	default:
		desc, err = h.vlog.Handoff(ctx, nextFactory, cutFn)
	}
	if err != nil {
		return EpochDescriptor{}, err
	}

	if err := h.replayFromLogletLocked(ctx, h.vlog.ActiveLoglet(), 0); err != nil {
		return EpochDescriptor{}, err
	}
	return desc, nil
}

// replayFromLogletLocked applies committed records from loglet above the DB's
// currently persisted watermark up to maxIndex (0 means no upper bound).
func (h *PartitionHost) replayFromLogletLocked(ctx context.Context, loglet Loglet, maxIndex uint64) error {
	if loglet == nil {
		return nil
	}
	appliedWM, err := h.applier.AppliedWatermark(h.partitionID)
	if err != nil {
		return err
	}

	logletEpoch := loglet.Epoch()
	var fromIndex uint64
	switch {
	case appliedWM.Epoch > logletEpoch:
		return fmt.Errorf("%w: DB applied epoch %d > loglet epoch %d", ErrStaleEpoch, appliedWM.Epoch, logletEpoch)
	case appliedWM.Epoch == logletEpoch:
		fromIndex = appliedWM.Index + 1
	default:
		// New epoch (appliedWM.Epoch < logletEpoch) starts at index 1.
		fromIndex = 1
	}

	if maxIndex > 0 && fromIndex > maxIndex {
		return nil
	}

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		recs, err := loglet.ReadRange(ctx, fromIndex, defaultReplayBatchSize)
		if err != nil {
			return err
		}
		if len(recs) == 0 {
			return nil
		}

		progressed := false
		for _, rec := range recs {
			if rec.Watermark.Index < fromIndex {
				continue
			}
			if maxIndex > 0 && rec.Watermark.Index > maxIndex {
				return nil
			}
			if h.applyFn == nil {
				return fmt.Errorf("%w: cannot replay record at index %d without ApplyFunc", ErrInvalidConfig, rec.Watermark.Index)
			}

			env := replication.CommandEnvelope{
				Version:        replication.EnvelopeVersionV1,
				Watermark:      rec.Watermark,
				IdempotencyKey: rec.IdempotencyKey,
				Payload:        rec.Payload,
			}
			if len(rec.RawEnvelope) > 0 {
				decoded, decErr := replication.DecodeEnvelope(rec.RawEnvelope)
				if decErr != nil {
					return fmt.Errorf("virtuallog: decode raw envelope at index %d: %w", rec.Watermark.Index, decErr)
				}
				env = decoded
			}

			if _, err := h.applier.Apply(ctx, env, h.applyFn); err != nil {
				return fmt.Errorf("virtuallog: replay apply epoch %d index %d: %w", env.Watermark.Epoch, env.Watermark.Index, err)
			}
			fromIndex = rec.Watermark.Index + 1
			progressed = true
		}
		if !progressed {
			return nil
		}
		if maxIndex > 0 && fromIndex > maxIndex {
			return nil
		}
	}
}

// Close closes the VirtualLog (and its active Loglet) and the local *treedb.DB.
func (h *PartitionHost) Close() error {
	h.opMu.Lock()
	defer h.opMu.Unlock()
	if h.closed {
		return nil
	}
	h.closed = true
	var firstErr error
	if h.vlog != nil {
		if err := h.vlog.Close(); err != nil {
			firstErr = err
		}
	}
	if h.db != nil {
		if err := h.db.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func joinObjstoreKey(prefix, name string) string {
	p := strings.Trim(strings.ReplaceAll(strings.TrimSpace(prefix), "\\", "/"), "/")
	n := strings.Trim(strings.ReplaceAll(strings.TrimSpace(name), "\\", "/"), "/")
	if p == "" {
		return n
	}
	if n == "" {
		return p
	}
	return path.Join(p, n)
}

// CloseLocalOnly closes the local *treedb.DB WITHOUT closing the underlying
// Loglet. This is useful for simulating compute-owner crashes while a
// disaggregated Safekeeper quorum or S3 CAS store remains alive.
func (h *PartitionHost) CloseLocalOnly() error {
	h.opMu.Lock()
	defer h.opMu.Unlock()
	if h.closed {
		return nil
	}
	h.closed = true
	if h.db != nil {
		return h.db.Close()
	}
	return nil
}

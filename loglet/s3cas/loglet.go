package s3cas

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"treedb.dev/objstore"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/virtuallog"
)

const (
	defaultMaxWALRecords            = 64
	defaultMaxWALSegments           = 64
	defaultMaxWALBytes              = 32 << 20 // 32 MiB
	defaultMaxBatchRecords          = 64
	defaultMaxBatchBytes            = 4 << 20 // 4 MiB
	defaultMaxCompactedSegmentBytes = 8 << 20 // 8 MiB
	defaultMaxRetries               = 3
	defaultRetryBackoff             = 5 * time.Millisecond
)

// WALDepthStats reports current uncompacted WAL depth metrics for the epoch.
type WALDepthStats struct {
	Segments         int
	Records          int
	Bytes            int64
	CompactedUpTo    uint64
	LastIndex        uint64
	NeedsSnapshotCut bool
}

// CompactStats summarizes one S3 CAS WAL segment compaction pass.
type CompactStats struct {
	SegmentsPruned int
	SegmentsMerged int
	RecordsMerged  int
	BytesBefore    int64
	BytesAfter     int64
	CompactedKey   string
}

// Config configures a serverless S3 CAS Loglet backed by objstore.ConditionalBackend.
type Config struct {
	PartitionID string
	Epoch       uint64
	OwnerID     string
	Prefix      string
	Backend     objstore.Backend

	// ReadOnly opens the Loglet without claiming ownership or writing to
	// epoch_manifest.json (suitable for cold recovery / inspection).
	ReadOnly bool

	// Micro-batching knobs (zero background goroutines per partition).
	BatchWindow     time.Duration
	MaxBatchRecords int
	MaxBatchBytes   int

	// Bounded WAL depth watermark thresholds triggering non-blocking snapshot cuts.
	MaxWALRecords  int
	MaxWALSegments int
	MaxWALBytes    int64

	// AutoCompactSegments, when >= 2, automatically coalesces accumulated small
	// unpruned tail WAL segments in the active epoch once a mergeable tail run
	// reaches this count (keeping epoch_manifest.json bounded without merging
	// across snapshot pruning boundaries or repeatedly re-copying already-full
	// segments). Zero disables automatic compaction (callers may still invoke
	// CompactSegments explicitly).
	AutoCompactSegments int

	// MaxCompactedSegmentBytes caps the target byte size of a single compacted
	// WAL segment produced by CompactSegments / AutoCompactSegments so
	// already-full segments are never repeatedly re-copied on subsequent
	// compactions. Defaults to 8 MiB when <= 0.
	MaxCompactedSegmentBytes int64

	// SnapshotCutTrigger receives the watermark non-blockingly whenever
	// uncompacted WAL depth reaches MaxWALRecords, MaxWALSegments, or MaxWALBytes.
	SnapshotCutTrigger chan<- replication.Watermark

	// OnSnapshotCutNeeded is an optional non-blocking callback invoked when
	// uncompacted WAL depth reaches the configured threshold.
	OnSnapshotCutNeeded func(wm replication.Watermark)

	// Retry configuration for transient (non-412) object-store errors.
	MaxRetries   int
	RetryBackoff time.Duration

	// World optionally supplies a go-dst-kit simulation World for timers,
	// timeouts, channels, and random nonces. Nil defaults to dst.Or(nil)
	// (standard library in production, active simulated World under dsttest).
	World *dst.World
}

type pendingAppend struct {
	ctx    context.Context
	env    replication.CommandEnvelope
	result dst.Chan[appendOutcome]
}

type appendOutcome struct {
	wm  replication.Watermark
	err error
}

// Loglet implements virtuallog.Loglet over treedb.dev/objstore ConditionalBackend.
type Loglet struct {
	partitionID string
	epoch       uint64
	ownerID     string
	prefix      string
	manifestKey string
	readOnly    bool

	backend objstore.Backend
	cond    objstore.ConditionalBackend
	gwe     objstore.GetWithETagBackend
	world   *dst.World

	batchWindow              time.Duration
	maxBatchRecords          int
	maxBatchBytes            int
	maxWALRecords            int
	maxWALSegments           int
	maxWALBytes              int64
	autoCompactSegments      int
	maxCompactedSegmentBytes int64
	cutCh                    chan<- replication.Watermark
	onCutNeeded              func(replication.Watermark)
	maxRetries               int
	retryBackoff             time.Duration

	// Micro-batch queue + flush serialization (zero background goroutines).
	queueMu  dst.Mutex
	pending  []*pendingAppend
	flushing bool

	// Protected by flushMu for single-writer CAS mutations and incremental
	// O(1) manifest JSON assembly.
	flushMu         dst.Mutex
	cachedSegsJSON  []byte
	cachedSegsCount int
	cachedSegsGen   uint64
	cachedSegsValid bool
	nonceSeq        atomic.Uint64

	stateMu               dst.RWMutex
	manifest              EpochManifest
	manifestETag          string
	manifestGen           uint64
	compactedUpTo         uint64
	prunedThrough         uint64
	lastCoveredProbeCount int
	sealed                bool
	sealedPersisted       bool
	fenced                bool
	closed                bool
}

var (
	_ virtuallog.Loglet                      = (*Loglet)(nil)
	_ virtuallog.LinearizableWatermarkReader = (*Loglet)(nil)
	_ virtuallog.PartitionIDProvider         = (*Loglet)(nil)
	_ virtuallog.ReadOnlyProvider            = (*Loglet)(nil)
	_ virtuallog.SnapshotCutNotifier         = (*Loglet)(nil)
	_ virtuallog.WALPruneNotifier            = (*Loglet)(nil)
)

// SealedEpochManifestKey returns the canonical GC-safe object key for the
// immutable sealed manifest snapshot of epoch: <prefix>/wal/sealed_epoch_<epoch>.json.
func SealedEpochManifestKey(prefix string, epoch uint64) string {
	return joinPrefix(prefix, fmt.Sprintf("%s/sealed_epoch_%d.json", walSubdirName, epoch))
}

// Open constructs and initializes an S3 CAS Loglet for (cfg.PartitionID, cfg.Epoch).
//
// When cfg.ReadOnly is false, Open atomically claims or adopts epoch ownership
// via PutIfAbsent / PutIfMatch on <prefix>/wal/epoch_manifest.json. If a
// competing owner holds a newer epoch (or wins the CAS race), Open fails closed
// with virtuallog.ErrFenced (wrapping objstore.ErrPreconditionFailed on HTTP 412).
func Open(ctx context.Context, cfg Config) (*Loglet, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(cfg.PartitionID) == "" {
		return nil, fmt.Errorf("%w: partition_id is empty", virtuallog.ErrInvalidConfig)
	}
	if cfg.Epoch == 0 {
		return nil, fmt.Errorf("%w: epoch must be >= 1", virtuallog.ErrInvalidConfig)
	}
	if !cfg.ReadOnly && strings.TrimSpace(cfg.OwnerID) == "" {
		return nil, fmt.Errorf("%w: owner_id is empty", virtuallog.ErrInvalidConfig)
	}
	if cfg.Backend == nil {
		return nil, fmt.Errorf("%w: objstore backend is nil", virtuallog.ErrInvalidConfig)
	}

	cond, ok := cfg.Backend.(objstore.ConditionalBackend)
	if !ok {
		return nil, fmt.Errorf("%w: backend must implement objstore.ConditionalBackend: %w", virtuallog.ErrInvalidConfig, errors.ErrUnsupported)
	}
	gwe, ok := cfg.Backend.(objstore.GetWithETagBackend)
	if !ok {
		return nil, fmt.Errorf("%w: backend must implement objstore.GetWithETagBackend: %w", virtuallog.ErrInvalidConfig, errors.ErrUnsupported)
	}

	maxBatchRecs := cfg.MaxBatchRecords
	if maxBatchRecs <= 0 {
		maxBatchRecs = defaultMaxBatchRecords
	}
	maxBatchBytes := cfg.MaxBatchBytes
	if maxBatchBytes <= 0 {
		maxBatchBytes = defaultMaxBatchBytes
	}
	maxWALRecs := cfg.MaxWALRecords
	if maxWALRecs <= 0 {
		maxWALRecs = defaultMaxWALRecords
	}
	maxWALSegs := cfg.MaxWALSegments
	if maxWALSegs <= 0 {
		maxWALSegs = defaultMaxWALSegments
	}
	maxWALBytes := cfg.MaxWALBytes
	if maxWALBytes <= 0 {
		maxWALBytes = defaultMaxWALBytes
	}
	maxCompactBytes := cfg.MaxCompactedSegmentBytes
	if maxCompactBytes <= 0 {
		maxCompactBytes = defaultMaxCompactedSegmentBytes
	}
	maxRetries := cfg.MaxRetries
	if maxRetries < 0 {
		maxRetries = 0
	} else if maxRetries == 0 {
		maxRetries = defaultMaxRetries
	}
	retryBackoff := cfg.RetryBackoff
	if retryBackoff <= 0 {
		retryBackoff = defaultRetryBackoff
	}

	l := &Loglet{
		partitionID:              cfg.PartitionID,
		epoch:                    cfg.Epoch,
		ownerID:                  cfg.OwnerID,
		prefix:                   cfg.Prefix,
		manifestKey:              EpochManifestKey(cfg.Prefix),
		readOnly:                 cfg.ReadOnly,
		backend:                  cfg.Backend,
		cond:                     cond,
		gwe:                      gwe,
		world:                    dst.Or(cfg.World),
		batchWindow:              cfg.BatchWindow,
		maxBatchRecords:          maxBatchRecs,
		maxBatchBytes:            maxBatchBytes,
		maxWALRecords:            maxWALRecs,
		maxWALSegments:           maxWALSegs,
		maxWALBytes:              maxWALBytes,
		autoCompactSegments:      cfg.AutoCompactSegments,
		maxCompactedSegmentBytes: maxCompactBytes,
		cutCh:                    cfg.SnapshotCutTrigger,
		onCutNeeded:              cfg.OnSnapshotCutNeeded,
		maxRetries:               maxRetries,
		retryBackoff:             retryBackoff,
	}
	l.nonceSeq.Store(initRandomNonce(l.world))

	if err := l.claimOrLoadManifest(ctx); err != nil {
		return nil, err
	}
	return l, nil
}

func (l *Loglet) claimOrLoadManifest(ctx context.Context) error {
	raw, etag, err := l.getManifestWithRetry(ctx)
	if errors.Is(err, objstore.ErrNotFound) {
		if l.readOnly {
			l.manifest = EpochManifest{
				Version:     1,
				PartitionID: l.partitionID,
				Epoch:       l.epoch,
				OwnerID:     l.ownerID,
			}
			return nil
		}
		initial := EpochManifest{
			Version:     1,
			PartitionID: l.partitionID,
			Epoch:       l.epoch,
			OwnerID:     l.ownerID,
			LastIndex:   0,
		}
		enc := encodeManifestJSON(&initial)
		newETag, perr := l.putIfAbsentWithRetry(ctx, l.manifestKey, enc, "application/json")
		if perr != nil {
			if errors.Is(perr, objstore.ErrPreconditionFailed) {
				return fmt.Errorf("%w: %w", virtuallog.ErrFenced, perr)
			}
			return perr
		}
		l.manifest = initial
		l.manifestETag = newETag
		return nil
	}
	if err != nil {
		return err
	}

	var existing EpochManifest
	if err := json.Unmarshal(raw, &existing); err != nil {
		return fmt.Errorf("s3cas: decode epoch manifest: %w", err)
	}
	if existing.PartitionID != "" && existing.PartitionID != l.partitionID {
		return fmt.Errorf("%w: manifest partition %q != configured %q", virtuallog.ErrInvalidConfig, existing.PartitionID, l.partitionID)
	}

	if l.readOnly {
		if existing.Epoch > l.epoch {
			return fmt.Errorf("%w: manifest epoch %d > requested epoch %d", virtuallog.ErrStaleEpoch, existing.Epoch, l.epoch)
		}
		if existing.Epoch == l.epoch {
			l.manifest = existing
			l.manifestETag = etag
			l.sealed = existing.Sealed
		} else {
			// Future epoch (existing.Epoch < l.epoch) has not been claimed yet;
			// initialize an empty unsealed manifest for l.epoch without
			// inheriting the prior epoch's Sealed flag or segments.
			l.manifest = EpochManifest{
				Version:     1,
				PartitionID: l.partitionID,
				Epoch:       l.epoch,
			}
			l.sealed = false
		}
		return nil
	}

	switch {
	case existing.Epoch > l.epoch:
		return fmt.Errorf("%w: manifest epoch %d > requested epoch %d", virtuallog.ErrStaleEpoch, existing.Epoch, l.epoch)
	case existing.Epoch == l.epoch:
		if existing.PrevSealed != nil && existing.PrevSealed.Sealed && existing.PrevSealed.Epoch > 0 {
			prevBytes := encodeManifestJSON(existing.PrevSealed)
			if err := l.persistSealedEpochManifest(ctx, SealedEpochManifestKey(l.prefix, existing.PrevSealed.Epoch), prevBytes); err != nil {
				return fmt.Errorf("s3cas: heal sealed epoch %d manifest on reopen: %w", existing.PrevSealed.Epoch, err)
			}
		}
		if existing.Sealed {
			l.manifest = existing
			l.manifestETag = etag
			l.sealed = true
			return nil
		}
		if existing.OwnerID != l.ownerID {
			return fmt.Errorf("%w: epoch %d already owned by %q (caller %q)", virtuallog.ErrFenced, l.epoch, existing.OwnerID, l.ownerID)
		}
		l.manifest = existing
		l.manifest.PrevSealed = nil
		l.manifestETag = etag
		return nil
	default:
		// existing.Epoch < l.epoch: flush any embedded PrevSealed archive from
		// existing (e.g., epoch E-1 embedded inside epoch E) before overwriting
		// epoch_manifest.json with l.epoch so no prior epoch archive is ever lost.
		if existing.PrevSealed != nil && existing.PrevSealed.Sealed && existing.PrevSealed.Epoch > 0 {
			prevBytes := encodeManifestJSON(existing.PrevSealed)
			if err := l.persistSealedEpochManifest(ctx, SealedEpochManifestKey(l.prefix, existing.PrevSealed.Epoch), prevBytes); err != nil {
				return fmt.Errorf("s3cas: flush embedded sealed epoch %d manifest before advancing to epoch %d: %w", existing.PrevSealed.Epoch, l.epoch, err)
			}
		}
		// If the prior epoch was sealed, ensure its immutable sealed manifest
		// snapshot is persisted under <prefix>/wal/sealed_epoch_<epoch>.json
		// before rolling epoch_manifest.json to l.epoch so lagging followers can
		// still drain the retired epoch.
		if existing.Sealed {
			if err := l.persistSealedEpochManifest(ctx, SealedEpochManifestKey(l.prefix, existing.Epoch), raw); err != nil {
				return fmt.Errorf("s3cas: persist sealed epoch %d manifest before advancing to epoch %d: %w", existing.Epoch, l.epoch, err)
			}
		}
		// Claim the new epoch via CAS PutIfMatch so any stale owner holding the
		// previous ETag is immediately fenced. When rolling over an unsealed
		// predecessor, embed PrevSealed in the CAS-committed manifest so even a
		// crash between PutIfMatch and PutIfAbsent self-heals sealed_epoch_<prev>.json.
		next := EpochManifest{
			Version:     1,
			PartitionID: l.partitionID,
			Epoch:       l.epoch,
			OwnerID:     l.ownerID,
			Sealed:      false,
			LastIndex:   0,
		}
		var archBytes []byte
		if !existing.Sealed {
			archived := cloneManifest(existing)
			archived.PrevSealed = nil
			archived.Sealed = true
			archived.SealedIndex = archived.LastIndex
			archBytes = encodeManifestJSON(&archived)
			next.PrevSealed = &archived
		}
		enc := encodeManifestJSON(&next)
		newETag, perr := l.putIfMatchManifestWithRetry(ctx, enc, etag)
		if perr != nil {
			return perr
		}
		if next.PrevSealed != nil {
			if err := l.persistSealedEpochManifest(ctx, SealedEpochManifestKey(l.prefix, existing.Epoch), archBytes); err != nil {
				return fmt.Errorf("s3cas: archive superseded unsealed epoch %d manifest: %w", existing.Epoch, err)
			}
			next.PrevSealed = nil
		}
		l.manifest = next
		l.manifestETag = newETag
		return nil
	}
}

// Tier returns virtuallog.TierColdS3CAS.
func (l *Loglet) Tier() virtuallog.Tier {
	return virtuallog.TierColdS3CAS
}

// Epoch returns the monotonic epoch owned by this Loglet.
func (l *Loglet) Epoch() uint64 {
	return l.epoch
}

// PartitionID returns the partition identifier owned by this Loglet.
func (l *Loglet) PartitionID() string {
	return l.partitionID
}

// IsReadOnly reports whether this Loglet handle was opened in ReadOnly mode.
func (l *Loglet) IsReadOnly() bool {
	return l.readOnly
}

// IsWriteEligible reports whether this specific S3CAS handle is eligible to
// accept primary writes (writable, open, unsealed, and not locally fenced).
func (l *Loglet) IsWriteEligible() bool {
	if l.readOnly {
		return false
	}
	l.stateMu.RLock()
	defer l.stateMu.RUnlock()
	return !l.closed && !l.sealed && !l.fenced
}

// ManifestETag returns the currently tracked CAS ETag of epoch_manifest.json.
func (l *Loglet) ManifestETag() string {
	l.stateMu.RLock()
	defer l.stateMu.RUnlock()
	return l.manifestETag
}

// WALDepth returns current uncompacted WAL depth statistics.
func (l *Loglet) WALDepth() WALDepthStats {
	l.stateMu.RLock()
	defer l.stateMu.RUnlock()
	return l.walDepthLocked()
}

// NotifySnapshotCut advances the compacted index watermark so WALDepth
// reflects only segments strictly above upToIndex.
func (l *Loglet) NotifySnapshotCut(upToIndex uint64) {
	l.stateMu.Lock()
	if upToIndex > l.compactedUpTo {
		l.compactedUpTo = upToIndex
		l.lastCoveredProbeCount = 0
	}
	l.stateMu.Unlock()
}

// NotePrunedBefore records that immutable WAL segments covered by wm have been
// durably deleted by PruneWALBefore so subsequent CompactSegments passes skip
// fetching those deleted prefix segments without touching epoch_manifest.json
// outside the owner's CAS loop.
func (l *Loglet) NotePrunedBefore(wm replication.Watermark) {
	if wm.Epoch == 0 {
		return
	}
	l.stateMu.Lock()
	switch {
	case wm.Epoch > l.epoch:
		if l.manifest.LastIndex > l.prunedThrough {
			l.prunedThrough = l.manifest.LastIndex
			l.lastCoveredProbeCount = 0
		}
	case wm.Epoch == l.epoch:
		if wm.Index > l.prunedThrough {
			l.prunedThrough = wm.Index
			l.lastCoveredProbeCount = 0
		}
	}
	l.stateMu.Unlock()
}

func (l *Loglet) walDepthLocked() WALDepthStats {
	var segs, recs int
	var bytesCount int64
	for _, seg := range l.manifest.Segments {
		if seg.LastIndex <= l.compactedUpTo {
			continue
		}
		segs++
		recs += seg.RecordCount
		bytesCount += seg.SizeBytes
	}
	needsCut := segs >= l.maxWALSegments || recs >= l.maxWALRecords || bytesCount >= l.maxWALBytes
	return WALDepthStats{
		Segments:         segs,
		Records:          recs,
		Bytes:            bytesCount,
		CompactedUpTo:    l.compactedUpTo,
		LastIndex:        l.manifest.LastIndex,
		NeedsSnapshotCut: needsCut,
	}
}

// Append durably commits env as part of a micro-batched immutable WAL segment
// (PutIfAbsent) and CAS-fenced epoch manifest update (PutIfMatch).
func (l *Loglet) Append(ctx context.Context, env replication.CommandEnvelope) (replication.Watermark, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return replication.Watermark{}, err
	}

	if err := l.validateAppendEnvelope(&env); err != nil {
		return replication.Watermark{}, err
	}

	item := &pendingAppend{
		ctx:    ctx,
		env:    env,
		result: dst.MakeChan[appendOutcome](l.world, 1),
	}

	l.queueMu.Lock()
	l.pending = append(l.pending, item)
	isLeader := !l.flushing
	if isLeader {
		l.flushing = true
	}
	l.queueMu.Unlock()

	if isLeader {
		l.runMicroBatchFlush()
	}

	var (
		wm  replication.Watermark
		err error
	)
	dst.Select2(l.world,
		dst.OnRecv(item.result, func(out appendOutcome, _ bool) {
			wm, err = out.wm, out.err
		}),
		dst.OnDone(ctx, func() {
			err = ctx.Err()
		}),
	)
	return wm, err
}

// AppendBatch atomically commits a slice of envelopes into one immutable WAL
// segment object via PutIfAbsent + PutIfMatch.
func (l *Loglet) AppendBatch(ctx context.Context, envs []replication.CommandEnvelope) ([]replication.Watermark, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(envs) == 0 {
		return nil, nil
	}
	items := make([]*pendingAppend, len(envs))
	for i := range envs {
		env := envs[i]
		if err := l.validateAppendEnvelope(&env); err != nil {
			return nil, err
		}
		items[i] = &pendingAppend{
			ctx:    ctx,
			env:    env,
			result: dst.MakeChan[appendOutcome](l.world, 1),
		}
	}
	l.commitBatch(ctx, items)
	wms := make([]replication.Watermark, len(items))
	for i, it := range items {
		out, _ := it.result.Recv()
		if out.err != nil {
			return nil, out.err
		}
		wms[i] = out.wm
	}
	return wms, nil
}

func (l *Loglet) validateAppendEnvelope(env *replication.CommandEnvelope) error {
	// Check sealed BEFORE closed so stale writers after handoff deterministically
	// observe ErrEpochSealed.
	l.stateMu.RLock()
	sealed := l.sealed
	fenced := l.fenced
	closed := l.closed
	l.stateMu.RUnlock()

	if sealed {
		return virtuallog.ErrEpochSealed
	}
	if fenced {
		return fmt.Errorf("%w: %w", virtuallog.ErrFenced, objstore.ErrPreconditionFailed)
	}
	if closed {
		return virtuallog.ErrClosed
	}
	if l.readOnly {
		return fmt.Errorf("%w: loglet is read-only", virtuallog.ErrFenced)
	}
	if env.Watermark.PartitionID == "" {
		env.Watermark.PartitionID = l.partitionID
	} else if env.Watermark.PartitionID != l.partitionID {
		return fmt.Errorf("%w: partition %q != %q", virtuallog.ErrInvalidConfig, env.Watermark.PartitionID, l.partitionID)
	}
	if env.Watermark.Epoch == 0 {
		env.Watermark.Epoch = l.epoch
	} else if env.Watermark.Epoch < l.epoch {
		return fmt.Errorf("%w: envelope epoch %d < loglet epoch %d", virtuallog.ErrStaleEpoch, env.Watermark.Epoch, l.epoch)
	} else if env.Watermark.Epoch > l.epoch {
		return fmt.Errorf("%w: envelope epoch %d > loglet epoch %d", virtuallog.ErrFenced, env.Watermark.Epoch, l.epoch)
	}
	env.Version = replication.EnvelopeVersionV1
	if env.Payload != nil {
		cp := make([]byte, len(env.Payload))
		copy(cp, env.Payload)
		env.Payload = cp
	}
	return nil
}

func (l *Loglet) runMicroBatchFlush() {
	for {
		if l.batchWindow > 0 {
			l.queueMu.Lock()
			needWait := len(l.pending) > 0 && len(l.pending) < l.maxBatchRecords
			var waitCtx context.Context
			if needWait && len(l.pending) == 1 {
				waitCtx = l.pending[0].ctx
			}
			l.queueMu.Unlock()
			if needWait {
				timer := l.world.NewTimer(l.batchWindow)
				if waitCtx != nil {
					dst.Select2(l.world,
						dst.OnRecv(timer.C, nil),
						dst.OnDone(waitCtx, func() {
							timer.Stop()
						}),
					)
				} else {
					_, _ = timer.C.Recv()
				}
			}
		}

		l.queueMu.Lock()
		if len(l.pending) == 0 {
			l.flushing = false
			l.queueMu.Unlock()
			return
		}
		batch := l.takeBatchLocked()
		l.queueMu.Unlock()

		// Derive flushCtx strictly from the batch's own active callers so a
		// cancelled batch leader can never fail a healthy peer's append.
		active := make([]*pendingAppend, 0, len(batch))
		for _, it := range batch {
			if it.ctx != nil && it.ctx.Err() != nil {
				it.result.Send(appendOutcome{err: it.ctx.Err()})
				continue
			}
			active = append(active, it)
		}
		if len(active) == 0 {
			continue
		}

		flushCtx := dst.WithWorld(context.Background(), l.world)
		if len(active) == 1 && active[0].ctx != nil {
			flushCtx = active[0].ctx
		}
		l.commitBatch(flushCtx, active)
	}
}

func (l *Loglet) takeBatchLocked() []*pendingAppend {
	n := 0
	totalBytes := 0
	for n < len(l.pending) && n < l.maxBatchRecords {
		sz := len(l.pending[n].env.Payload) + len(l.pending[n].env.IdempotencyKey) + 64
		if n > 0 && totalBytes+sz > l.maxBatchBytes {
			break
		}
		totalBytes += sz
		n++
	}
	batch := make([]*pendingAppend, n)
	copy(batch, l.pending[:n])
	remaining := copy(l.pending, l.pending[n:])
	clear(l.pending[remaining:])
	l.pending = l.pending[:remaining]
	return batch
}

func (l *Loglet) commitBatch(ctx context.Context, batch []*pendingAppend) {
	failAll := func(err error) {
		for _, it := range batch {
			it.result.Send(appendOutcome{err: err})
		}
	}

	l.flushMu.Lock()
	defer l.flushMu.Unlock()

	l.stateMu.RLock()
	if l.sealed {
		l.stateMu.RUnlock()
		failAll(virtuallog.ErrEpochSealed)
		return
	}
	if l.fenced {
		l.stateMu.RUnlock()
		failAll(fmt.Errorf("%w: %w", virtuallog.ErrFenced, objstore.ErrPreconditionFailed))
		return
	}
	if l.closed {
		l.stateMu.RUnlock()
		failAll(virtuallog.ErrClosed)
		return
	}
	manifestVersion := l.manifest.Version
	curLastIdx := l.manifest.LastIndex
	curPrunedThrough := l.manifest.PrunedThrough
	curETag := l.manifestETag
	curSegCount := len(l.manifest.Segments)
	curGen := l.manifestGen
	if !l.cachedSegsValid || l.cachedSegsGen != curGen || l.cachedSegsCount != curSegCount {
		l.cachedSegsJSON = encodeSegmentsListBodyJSON(l.manifest.Segments)
		l.cachedSegsCount = curSegCount
		l.cachedSegsGen = curGen
		l.cachedSegsValid = true
	}
	l.stateMu.RUnlock()

	firstIdx := curLastIdx + 1
	lastIdx := firstIdx + uint64(len(batch)) - 1
	envelopes := make([]replication.CommandEnvelope, len(batch))
	for i, it := range batch {
		env := it.env
		env.Version = replication.EnvelopeVersionV1
		env.Watermark = replication.Watermark{
			PartitionID: l.partitionID,
			Epoch:       l.epoch,
			Term:        0,
			Index:       firstIdx + uint64(i),
		}
		envelopes[i] = env
	}

	segBytes, _, err := encodeSegment(envelopes)
	if err != nil {
		failAll(err)
		return
	}

	nonce := l.nextNonce()
	segKey := SegmentKey(l.prefix, l.epoch, firstIdx, lastIdx, nonce)
	if _, err := l.putIfAbsentWithRetry(ctx, segKey, segBytes, "application/octet-stream"); err != nil {
		if errors.Is(err, objstore.ErrPreconditionFailed) {
			l.stateMu.Lock()
			l.fenced = true
			l.stateMu.Unlock()
			failAll(fmt.Errorf("%w: %w", virtuallog.ErrFenced, err))
			return
		}
		failAll(err)
		return
	}

	desc := SegmentDescriptor{
		Epoch:       l.epoch,
		FirstIndex:  firstIdx,
		LastIndex:   lastIdx,
		Key:         segKey,
		SizeBytes:   int64(len(segBytes)),
		RecordCount: len(envelopes),
	}
	descJSON := appendSegmentDescriptorJSON(make([]byte, 0, 224), desc)
	encManifest := encodeIncrementalManifestJSON(
		manifestVersion,
		l.partitionID,
		l.epoch,
		l.ownerID,
		lastIdx,
		curPrunedThrough,
		l.cachedSegsJSON,
		descJSON,
	)

	newETag, err := l.putIfMatchManifestWithRetry(ctx, encManifest, curETag)
	if err != nil {
		switch {
		case errors.Is(err, virtuallog.ErrEpochSealed):
			l.stateMu.Lock()
			l.sealed = true
			l.stateMu.Unlock()
			failAll(err)
			return
		case errors.Is(err, virtuallog.ErrFenced) || errors.Is(err, objstore.ErrPreconditionFailed):
			l.stateMu.Lock()
			l.fenced = true
			l.stateMu.Unlock()
			failAll(err)
			return
		default:
			// Ambiguous transient failure after PutIfMatch retries exhausted:
			// reconcile epoch_manifest.json before failing. If our exact bytes
			// landed on the final attempt, adopt the committed ETag; if a newer
			// epoch/owner or seal took over, fail closed; otherwise leave the
			// owner unfenced so a subsequent Append can retry with a fresh nonce.
			if raw, curRemoteETag, gerr := l.gwe.GetWithETag(ctx, l.manifestKey); gerr == nil {
				if bytes.Equal(raw, encManifest) {
					newETag = curRemoteETag
					err = nil
					break
				}
				var remote EpochManifest
				if json.Unmarshal(raw, &remote) == nil {
					if remote.Epoch != l.epoch || remote.OwnerID != l.ownerID {
						l.stateMu.Lock()
						l.fenced = true
						l.stateMu.Unlock()
						failAll(fmt.Errorf("%w: %w", virtuallog.ErrFenced, err))
						return
					}
					if remote.Sealed {
						l.stateMu.Lock()
						l.sealed = true
						l.stateMu.Unlock()
						failAll(fmt.Errorf("%w: %w", virtuallog.ErrEpochSealed, err))
						return
					}
				}
			}
			if err != nil {
				failAll(err)
				return
			}
		}
	}

	if curSegCount > 0 {
		l.cachedSegsJSON = append(l.cachedSegsJSON, ',')
	}
	l.cachedSegsJSON = append(l.cachedSegsJSON, descJSON...)
	l.cachedSegsCount = curSegCount + 1

	l.stateMu.Lock()
	l.manifest.LastIndex = lastIdx
	l.manifest.Segments = append(l.manifest.Segments, desc)
	l.manifestETag = newETag
	depth := l.walDepthLocked()
	shouldAutoCompact := l.shouldAutoCompactLocked()
	l.stateMu.Unlock()

	if depth.NeedsSnapshotCut {
		lastWM := envelopes[len(envelopes)-1].Watermark
		if l.cutCh != nil {
			select {
			case l.cutCh <- lastWM:
			default:
			}
		}
		if l.onCutNeeded != nil {
			l.onCutNeeded(lastWM)
		}
	}

	for i, it := range batch {
		it.result.Send(appendOutcome{wm: envelopes[i].Watermark})
	}

	if shouldAutoCompact {
		compactCtx, cancel := dst.WithTimeout(l.world, context.WithoutCancel(ctx), 15*time.Second)
		_, _ = l.compactSegmentsLocked(compactCtx)
		cancel()
	}
}

// shouldAutoCompactLocked reports whether the active epoch has either enough
// explicitly pruned prefix descriptors to strip or a contiguous mergeable run
// of at least l.autoCompactSegments small unpruned tail segments (each under
// l.maxCompactedSegmentBytes). Caller MUST hold l.stateMu.
func (l *Loglet) shouldAutoCompactLocked() bool {
	if l.autoCompactSegments < 2 {
		return false
	}
	explicitPruned := l.manifest.PrunedThrough
	if l.prunedThrough > explicitPruned {
		explicitPruned = l.prunedThrough
	}
	boundary := explicitPruned
	if l.compactedUpTo > boundary {
		boundary = l.compactedUpTo
	}

	var (
		prunableCount int
		coveredCount  int
		runLen        int
		maxRunLen     int
		runBytes      int64
	)
	for _, seg := range l.manifest.Segments {
		if seg.Epoch != l.epoch {
			continue
		}
		if seg.LastIndex <= explicitPruned {
			prunableCount++
			if prunableCount >= l.autoCompactSegments {
				return true
			}
			continue
		}
		if seg.LastIndex <= boundary {
			// Snapshot-covered segment: never merged with unpruned tail, but
			// track count so accumulated pruned descriptors are cleaned up once
			// without spinning on still-live covered segments.
			coveredCount++
			runLen = 0
			runBytes = 0
			continue
		}
		if seg.SizeBytes >= l.maxCompactedSegmentBytes {
			// Already-full compacted segment: never re-copied.
			runLen = 0
			runBytes = 0
			continue
		}
		if runLen > 0 && runBytes+seg.SizeBytes > l.maxCompactedSegmentBytes {
			runLen = 1
			runBytes = seg.SizeBytes
		} else {
			runLen++
			runBytes += seg.SizeBytes
		}
		if runLen > maxRunLen {
			maxRunLen = runLen
		}
		if maxRunLen >= l.autoCompactSegments {
			return true
		}
	}
	if prunableCount > 0 && prunableCount+maxRunLen >= l.autoCompactSegments {
		return true
	}
	return coveredCount >= l.autoCompactSegments && coveredCount > l.lastCoveredProbeCount
}

// CompactSegments coalesces all WAL segments currently listed for this epoch
// in epoch_manifest.json into a single immutable CRC32C-verified WAL segment
// via PutIfAbsent + CAS PutIfMatch. Existing segment objects are left intact
// for in-flight readers and lagging followers until reclaimed by PruneWALBefore.
func (l *Loglet) CompactSegments(ctx context.Context) (CompactStats, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return CompactStats{}, err
	}
	if l.readOnly {
		return CompactStats{}, fmt.Errorf("%w: cannot compact read-only loglet", virtuallog.ErrFenced)
	}

	l.flushMu.Lock()
	defer l.flushMu.Unlock()
	return l.compactSegmentsLocked(ctx)
}

func (l *Loglet) compactSegmentsLocked(ctx context.Context) (CompactStats, error) {
	l.stateMu.RLock()
	if l.sealed {
		l.stateMu.RUnlock()
		return CompactStats{}, virtuallog.ErrEpochSealed
	}
	if l.fenced {
		l.stateMu.RUnlock()
		return CompactStats{}, fmt.Errorf("%w: %w", virtuallog.ErrFenced, objstore.ErrPreconditionFailed)
	}
	if l.closed {
		l.stateMu.RUnlock()
		return CompactStats{}, virtuallog.ErrClosed
	}
	curManifest := cloneManifest(l.manifest)
	curETag := l.manifestETag
	explicitPruned := curManifest.PrunedThrough
	if l.prunedThrough > explicitPruned {
		explicitPruned = l.prunedThrough
	}
	compactedUpTo := l.compactedUpTo
	l.stateMu.RUnlock()

	segs := make([]SegmentDescriptor, 0, len(curManifest.Segments))
	otherSegs := make([]SegmentDescriptor, 0)
	for _, s := range curManifest.Segments {
		if s.Epoch == l.epoch {
			segs = append(segs, s)
		} else {
			otherSegs = append(otherSegs, s)
		}
	}
	if len(segs) == 0 {
		return CompactStats{}, nil
	}
	sort.Slice(segs, func(i, j int) bool {
		return segs[i].FirstIndex < segs[j].FirstIndex
	})

	// Determine the highest index provably covered by durable state (explicit
	// NotePrunedBefore / PrunedThrough, NotifySnapshotCut, or durable
	// <prefix>/manifest.json).
	//
	// Boundary preservation invariant:
	//   1. Leading segments <= explicitPruned (or missing in S3 with
	//      LastIndex <= durableCovered) were durably pruned by PruneWALBefore
	//      and are dropped cleanly while advancing nextPrunedThrough.
	//   2. Live snapshot-covered segments (LastIndex <= durableCovered) are
	//      NEVER merged with unpruned tail segments (LastIndex > durableCovered)
	//      so PruneWALBefore can always reclaim snapshot-covered WAL cleanly.
	//   3. Within the unpruned tail, only contiguous runs of small segments
	//      (< l.maxCompactedSegmentBytes) of length >= 2 are merged (bounded by
	//      l.maxCompactedSegmentBytes) so already-full segments are never
	//      repeatedly re-copied.
	durableCovered := explicitPruned
	if compactedUpTo > durableCovered {
		durableCovered = compactedUpTo
	}
	snapIdx := l.durableSnapshotCoveredIndex(ctx, curManifest.LastIndex)
	if snapIdx > durableCovered {
		durableCovered = snapIdx
		l.stateMu.Lock()
		if snapIdx > l.compactedUpTo {
			l.compactedUpTo = snapIdx
		}
		l.stateMu.Unlock()
	}
	if len(segs) == 1 && segs[0].LastIndex > durableCovered {
		return CompactStats{}, nil
	}

	var (
		coveredSegs       = make([]SegmentDescriptor, 0)
		tailSegs          = make([]SegmentDescriptor, 0, len(segs))
		segmentsPruned    int
		nextPrunedThrough = curManifest.PrunedThrough
		seenLive          bool
	)
	for _, seg := range segs {
		if err := ctx.Err(); err != nil {
			return CompactStats{}, err
		}
		if seg.LastIndex <= explicitPruned {
			segmentsPruned++
			if seg.LastIndex > nextPrunedThrough {
				nextPrunedThrough = seg.LastIndex
			}
			continue
		}
		if seg.LastIndex <= durableCovered {
			if !seenLive {
				_, err := l.statObjectWithRetry(ctx, seg.Key)
				if err != nil {
					if errors.Is(err, objstore.ErrNotFound) {
						segmentsPruned++
						if seg.LastIndex > nextPrunedThrough {
							nextPrunedThrough = seg.LastIndex
						}
						continue
					}
					return CompactStats{}, fmt.Errorf("s3cas: stat snapshot-covered segment %q for compaction: %w", seg.Key, err)
				}
				seenLive = true
			}
			// Keep live snapshot-covered segment intact so PruneWALBefore can
			// reclaim it cleanly once lagging replicas advance.
			coveredSegs = append(coveredSegs, seg)
			continue
		}
		seenLive = true
		tailSegs = append(tailSegs, seg)
	}

	// Partition unpruned tail segments into bounded runs of small segments
	// (< l.maxCompactedSegmentBytes). Runs of length 1 and already-full
	// segments are carried forward untouched (zero Get / PutIfAbsent).
	var (
		nextSegs       = make([]SegmentDescriptor, 0, len(otherSegs)+len(coveredSegs)+len(tailSegs))
		segmentsMerged int
		totalRecords   int
		bytesBefore    int64
		bytesAfter     int64
		compactedKey   string
	)
	nextSegs = append(nextSegs, otherSegs...)
	nextSegs = append(nextSegs, coveredSegs...)

	flushTailRun := func(run []SegmentDescriptor) error {
		if len(run) == 0 {
			return nil
		}
		if len(run) == 1 {
			nextSegs = append(nextSegs, run[0])
			return nil
		}
		rawRun := make([][]byte, len(run))
		var runRawBytes int64
		for i, seg := range run {
			if err := ctx.Err(); err != nil {
				return err
			}
			raw, err := l.getObjectWithRetry(ctx, seg.Key)
			if err != nil {
				if errors.Is(err, objstore.ErrNotFound) {
					return fmt.Errorf("%w: s3cas segment %q: %w", virtuallog.ErrWALPruned, seg.Key, err)
				}
				return fmt.Errorf("s3cas: read segment %q for compaction: %w", seg.Key, err)
			}
			rawRun[i] = raw
			runRawBytes += int64(len(raw))
		}
		mergedBytes, mergedRecords, err := mergeEncodedSegments(rawRun)
		if err != nil {
			return fmt.Errorf("s3cas: merge %d segments: %w", len(run), err)
		}
		firstIdx := run[0].FirstIndex
		lastIdx := run[len(run)-1].LastIndex
		mergedKey := SegmentKey(l.prefix, l.epoch, firstIdx, lastIdx, l.nextNonce())
		if _, err := l.putIfAbsentWithRetry(ctx, mergedKey, mergedBytes, "application/octet-stream"); err != nil {
			if errors.Is(err, objstore.ErrPreconditionFailed) {
				l.stateMu.Lock()
				l.fenced = true
				l.stateMu.Unlock()
				return fmt.Errorf("%w: %w", virtuallog.ErrFenced, err)
			}
			return err
		}
		mergedDesc := SegmentDescriptor{
			Epoch:       l.epoch,
			FirstIndex:  firstIdx,
			LastIndex:   lastIdx,
			Key:         mergedKey,
			SizeBytes:   int64(len(mergedBytes)),
			RecordCount: mergedRecords,
		}
		nextSegs = append(nextSegs, mergedDesc)
		segmentsMerged += len(run)
		totalRecords += mergedRecords
		bytesBefore += runRawBytes
		bytesAfter += int64(len(mergedBytes))
		compactedKey = mergedKey
		return nil
	}

	var (
		run      []SegmentDescriptor
		runBytes int64
	)
	for _, seg := range tailSegs {
		if seg.SizeBytes >= l.maxCompactedSegmentBytes {
			if err := flushTailRun(run); err != nil {
				return CompactStats{}, err
			}
			run = run[:0]
			runBytes = 0
			nextSegs = append(nextSegs, seg)
			continue
		}
		if len(run) > 0 && runBytes+seg.SizeBytes > l.maxCompactedSegmentBytes {
			if err := flushTailRun(run); err != nil {
				return CompactStats{}, err
			}
			run = run[:0]
			runBytes = 0
		}
		run = append(run, seg)
		runBytes += seg.SizeBytes
	}
	if err := flushTailRun(run); err != nil {
		return CompactStats{}, err
	}

	if segmentsPruned == 0 && segmentsMerged == 0 {
		l.stateMu.Lock()
		l.lastCoveredProbeCount = len(coveredSegs)
		l.stateMu.Unlock()
		return CompactStats{}, nil
	}

	nextManifest := curManifest
	nextManifest.PrunedThrough = nextPrunedThrough
	nextManifest.Segments = nextSegs

	encManifest := encodeManifestJSON(&nextManifest)
	newETag, err := l.putIfMatchManifestWithRetry(ctx, encManifest, curETag)
	if err != nil {
		switch {
		case errors.Is(err, virtuallog.ErrEpochSealed):
			l.stateMu.Lock()
			l.sealed = true
			l.stateMu.Unlock()
			return CompactStats{}, err
		case errors.Is(err, virtuallog.ErrFenced) || errors.Is(err, objstore.ErrPreconditionFailed):
			l.stateMu.Lock()
			l.fenced = true
			l.stateMu.Unlock()
			return CompactStats{}, err
		default:
			if raw, curRemoteETag, gerr := l.gwe.GetWithETag(ctx, l.manifestKey); gerr == nil {
				if bytes.Equal(raw, encManifest) {
					newETag = curRemoteETag
					err = nil
					break
				}
				var remote EpochManifest
				if json.Unmarshal(raw, &remote) == nil {
					if remote.Epoch != l.epoch || remote.OwnerID != l.ownerID {
						l.stateMu.Lock()
						l.fenced = true
						l.stateMu.Unlock()
						return CompactStats{}, fmt.Errorf("%w: %w", virtuallog.ErrFenced, err)
					}
					if remote.Sealed {
						l.stateMu.Lock()
						l.sealed = true
						l.stateMu.Unlock()
						return CompactStats{}, fmt.Errorf("%w: %w", virtuallog.ErrEpochSealed, err)
					}
				}
			}
			if err != nil {
				return CompactStats{}, err
			}
		}
	}

	l.stateMu.Lock()
	l.manifest = nextManifest
	l.manifestETag = newETag
	if nextPrunedThrough > l.prunedThrough {
		l.prunedThrough = nextPrunedThrough
	}
	l.lastCoveredProbeCount = len(coveredSegs)
	l.manifestGen++
	gen := l.manifestGen
	l.stateMu.Unlock()

	l.cachedSegsJSON = encodeSegmentsListBodyJSON(nextManifest.Segments)
	l.cachedSegsCount = len(nextManifest.Segments)
	l.cachedSegsGen = gen
	l.cachedSegsValid = true

	return CompactStats{
		SegmentsPruned: segmentsPruned,
		SegmentsMerged: segmentsMerged,
		RecordsMerged:  totalRecords,
		BytesBefore:    bytesBefore,
		BytesAfter:     bytesAfter,
		CompactedKey:   compactedKey,
	}, nil
}

// durableSnapshotCoveredIndex inspects <prefix>/manifest.json (if present) and
// returns the highest index of l.epoch provably covered by a published
// objstore.SnapshotManifest for l.partitionID. Returns 0 when absent or
// unreadable (failing closed on any unverified missing segment).
func (l *Loglet) durableSnapshotCoveredIndex(ctx context.Context, epochLastIdx uint64) uint64 {
	if l.backend == nil || strings.TrimSpace(l.prefix) == "" {
		return 0
	}
	manifestKey := joinPrefix(l.prefix, objstore.DefaultManifestFileName)
	raw, err := l.getObjectWithRetry(ctx, manifestKey)
	if err != nil {
		return 0
	}
	var snap objstore.SnapshotManifest
	if err := json.Unmarshal(raw, &snap); err != nil {
		return 0
	}
	if snap.PartitionID != "" && snap.PartitionID != l.partitionID {
		return 0
	}
	if snap.ConsensusEpoch > l.epoch {
		return epochLastIdx
	}
	if snap.ConsensusEpoch == l.epoch {
		return snap.ConsensusIndex
	}
	return 0
}

// Seal marks epoch_manifest.json as sealed via CAS PutIfMatch, persists the
// immutable per-epoch sealed manifest at <prefix>/wal/sealed_epoch_<epoch>.json
// via PutIfAbsent (never overwriting an existing authoritative archive), and
// rejects all subsequent appends to this epoch.
//
// For read-only handles, Seal succeeds idempotently (returning the final sealed
// index without writing) when the epoch is already authoritatively sealed, and
// fails closed with virtuallog.ErrFenced if the epoch is still unsealed.
func (l *Loglet) Seal(ctx context.Context) (uint64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	l.flushMu.Lock()
	defer l.flushMu.Unlock()

	l.stateMu.RLock()
	closed := l.closed
	alreadySealed := l.sealed
	alreadyPersisted := l.sealedPersisted
	cachedSealed := l.manifest.Epoch == l.epoch && l.manifest.Sealed
	cachedIdx := l.manifest.LastIndex
	fenced := l.fenced
	curManifest := cloneManifest(l.manifest)
	curETag := l.manifestETag
	l.stateMu.RUnlock()

	if closed {
		return 0, virtuallog.ErrClosed
	}

	if l.readOnly {
		if cachedSealed {
			return cachedIdx, nil
		}
		manifest, found, err := l.resolveEpochManifest(ctx)
		if err != nil {
			return 0, err
		}
		if found && manifest.Epoch == l.epoch && manifest.Sealed {
			return manifest.LastIndex, nil
		}
		return 0, fmt.Errorf("%w: cannot seal read-only loglet", virtuallog.ErrFenced)
	}

	if alreadySealed && alreadyPersisted && cachedSealed {
		return cachedIdx, nil
	}
	if fenced {
		return 0, fmt.Errorf("%w: %w", virtuallog.ErrFenced, objstore.ErrPreconditionFailed)
	}

	// If this handle already observed ErrEpochSealed (e.g., via commitBatch or a
	// prior partial Seal), NEVER persist potentially stale local l.manifest bytes;
	// load the authoritative sealed manifest from remote epoch_manifest.json or
	// sealed_epoch_<epoch>.json first.
	if alreadySealed {
		authManifest, found, err := l.resolveEpochManifest(ctx)
		if err != nil {
			return 0, err
		}
		if !found || authManifest.Epoch != l.epoch || !authManifest.Sealed {
			return 0, fmt.Errorf("%w: authoritative sealed manifest for epoch %d not found", virtuallog.ErrFenced, l.epoch)
		}
		enc := encodeManifestJSON(&authManifest)
		if err := l.persistSealedEpochManifest(ctx, SealedEpochManifestKey(l.prefix, l.epoch), enc); err != nil {
			return 0, fmt.Errorf("s3cas: persist sealed epoch %d manifest: %w", l.epoch, err)
		}
		l.stateMu.Lock()
		l.manifest = cloneManifest(authManifest)
		l.manifestGen++
		l.sealed = true
		l.sealedPersisted = true
		l.stateMu.Unlock()
		return authManifest.LastIndex, nil
	}

	const maxSealCASRetries = 8
	var (
		nextManifest EpochManifest
		enc          []byte
		newETag      string
	)
	for attempt := 0; attempt < maxSealCASRetries; attempt++ {
		nextManifest = cloneManifest(curManifest)
		nextManifest.Sealed = true
		nextManifest.SealedIndex = nextManifest.LastIndex

		var err error
		enc = encodeManifestJSON(&nextManifest)

		newETag, err = l.putIfMatchManifestWithRetry(ctx, enc, curETag)
		if err == nil {
			break
		}
		if errors.Is(err, virtuallog.ErrEpochSealed) {
			l.stateMu.Lock()
			l.sealed = true
			l.stateMu.Unlock()
			if authManifest, found, rerr := l.resolveEpochManifest(ctx); rerr == nil && found && authManifest.Epoch == l.epoch && authManifest.Sealed {
				authEnc := encodeManifestJSON(&authManifest)
				if perr := l.persistSealedEpochManifest(ctx, SealedEpochManifestKey(l.prefix, l.epoch), authEnc); perr == nil {
					l.stateMu.Lock()
					l.manifest = cloneManifest(authManifest)
					l.manifestGen++
					l.sealedPersisted = true
					l.stateMu.Unlock()
				}
			}
			return 0, err
		}
		if errors.Is(err, virtuallog.ErrFenced) || errors.Is(err, objstore.ErrPreconditionFailed) {
			// Refresh the authoritative remote manifest+ETag atomically: if the
			// same epoch and owner merely appended newer entries since this
			// handle opened (e.g., an independently opened warm-standby handle
			// promoting via PromoteToPrimaryWithFactory), retry Seal against the
			// fresh ETag rather than falsely fencing the handle.
			raw, remoteETag, gerr := l.getManifestWithRetry(ctx)
			if gerr == nil {
				var remote EpochManifest
				if uerr := json.Unmarshal(raw, &remote); uerr == nil &&
					remote.PartitionID == l.partitionID && remote.Epoch == l.epoch {
					if remote.Sealed {
						authEnc := encodeManifestJSON(&remote)
						if perr := l.persistSealedEpochManifest(ctx, SealedEpochManifestKey(l.prefix, l.epoch), authEnc); perr != nil {
							return 0, fmt.Errorf("s3cas: persist sealed epoch %d manifest: %w", l.epoch, perr)
						}
						l.stateMu.Lock()
						l.manifest = cloneManifest(remote)
						l.manifestETag = remoteETag
						l.manifestGen++
						l.sealed = true
						l.sealedPersisted = true
						l.stateMu.Unlock()
						return remote.LastIndex, nil
					}
					if remote.OwnerID == l.ownerID {
						curManifest = cloneManifest(remote)
						curETag = remoteETag
						l.stateMu.Lock()
						l.manifest = cloneManifest(remote)
						l.manifestETag = remoteETag
						l.manifestGen++
						l.stateMu.Unlock()
						if attempt+1 < maxSealCASRetries {
							continue
						}
						return 0, err
					}
				}
			}
			l.stateMu.Lock()
			l.fenced = true
			l.stateMu.Unlock()
		}
		return 0, err
	}
	l.stateMu.Lock()
	l.manifest = nextManifest
	l.manifestETag = newETag
	l.manifestGen++
	l.sealed = true
	l.stateMu.Unlock()

	// Persist immutable sealed_epoch_<epoch>.json via PutIfAbsent under
	// <prefix>/wal/... so lagging followers draining this epoch after
	// epoch_manifest.json rolls to epoch+1 read the complete authoritative
	// sealed manifest and stale handles can never overwrite it.
	if err := l.persistSealedEpochManifest(ctx, SealedEpochManifestKey(l.prefix, l.epoch), enc); err != nil {
		return 0, fmt.Errorf("s3cas: persist sealed epoch %d manifest: %w", l.epoch, err)
	}

	l.stateMu.Lock()
	l.sealedPersisted = true
	l.stateMu.Unlock()
	return nextManifest.LastIndex, nil
}

// persistSealedEpochManifest writes the immutable sealed manifest snapshot
// using PutIfAbsent on conditional backends (treating ErrPreconditionFailed as
// idempotent success because the immutable archive already exists) and falling
// back to Put only on non-conditional backends.
func (l *Loglet) persistSealedEpochManifest(ctx context.Context, key string, data []byte) error {
	if l.cond != nil {
		_, err := l.putIfAbsentWithRetry(ctx, key, data, "application/json")
		if err == nil || errors.Is(err, objstore.ErrPreconditionFailed) {
			return nil
		}
		return err
	}
	return l.putObjectWithRetry(ctx, key, data, "application/json")
}

// resolveEpochManifest returns the authoritative EpochManifest for l.epoch.
// If remote epoch_manifest.json matches l.epoch and is sealed, it caches that
// sealed manifest locally. If remote epoch_manifest.json has already rolled to
// a different epoch, it serves the cached sealed manifest if present, otherwise
// loads <prefix>/wal/sealed_epoch_<epoch>.json and fails closed with ErrFenced
// if the sealed manifest is absent or invalid.
func (l *Loglet) resolveEpochManifest(ctx context.Context) (EpochManifest, bool, error) {
	rawManifest, _, err := l.getManifestWithRetry(ctx)
	if errors.Is(err, objstore.ErrNotFound) {
		return EpochManifest{}, false, nil
	}
	if err != nil {
		return EpochManifest{}, false, err
	}

	var cur EpochManifest
	if err := json.Unmarshal(rawManifest, &cur); err != nil {
		return EpochManifest{}, false, fmt.Errorf("s3cas: decode epoch manifest: %w", err)
	}
	if cur.Epoch == l.epoch {
		if cur.Sealed {
			l.stateMu.Lock()
			l.manifest = cloneManifest(cur)
			l.manifestGen++
			l.sealed = true
			l.stateMu.Unlock()
		}
		return cur, true, nil
	}
	if cur.Epoch < l.epoch {
		// Requested epoch has not been claimed yet; do NOT mark l.fenced = true
		// so this read-only handle remains usable once l.epoch becomes active.
		return EpochManifest{}, false, nil
	}

	// Remote epoch_manifest.json has rolled past l.epoch (cur.Epoch > l.epoch).
	l.stateMu.RLock()
	cached := cloneManifest(l.manifest)
	l.stateMu.RUnlock()
	if cached.Epoch == l.epoch && cached.Sealed {
		return cached, true, nil
	}

	sealedKey := SealedEpochManifestKey(l.prefix, l.epoch)
	rawSealed, err := l.getObjectWithRetry(ctx, sealedKey)
	if errors.Is(err, objstore.ErrNotFound) {
		// Crash-atomic fallback: if cur carries an embedded PrevSealed archive
		// for l.epoch (from a crash between PutIfMatch and PutIfAbsent), use it.
		if cur.PrevSealed != nil && cur.PrevSealed.Epoch == l.epoch && cur.PrevSealed.Sealed &&
			(cur.PrevSealed.PartitionID == "" || cur.PrevSealed.PartitionID == l.partitionID) {
			recovered := cloneManifest(*cur.PrevSealed)
			l.stateMu.Lock()
			l.manifest = cloneManifest(recovered)
			l.manifestGen++
			l.sealed = true
			l.stateMu.Unlock()
			return recovered, true, nil
		}
		l.stateMu.Lock()
		l.fenced = true
		l.stateMu.Unlock()
		return EpochManifest{}, false, fmt.Errorf("%w: remote manifest rolled to epoch %d and sealed manifest %q is missing", virtuallog.ErrFenced, cur.Epoch, sealedKey)
	}
	if err != nil {
		return EpochManifest{}, false, fmt.Errorf("s3cas: read sealed manifest %q: %w", sealedKey, err)
	}

	var sealed EpochManifest
	if err := json.Unmarshal(rawSealed, &sealed); err != nil {
		return EpochManifest{}, false, fmt.Errorf("s3cas: decode sealed manifest %q: %w", sealedKey, err)
	}
	if sealed.Epoch != l.epoch || !sealed.Sealed || (sealed.PartitionID != "" && sealed.PartitionID != l.partitionID) {
		l.stateMu.Lock()
		l.fenced = true
		l.stateMu.Unlock()
		return EpochManifest{}, false, fmt.Errorf("%w: invalid sealed manifest %q (partition=%q epoch=%d sealed=%v)", virtuallog.ErrFenced, sealedKey, sealed.PartitionID, sealed.Epoch, sealed.Sealed)
	}

	l.stateMu.Lock()
	l.manifest = cloneManifest(sealed)
	l.manifestGen++
	l.sealed = true
	l.stateMu.Unlock()
	return sealed, true, nil
}

// ReadRange performs cold-safe reads directly from epoch_manifest.json (or the
// immutable sealed_epoch_<epoch>.json once superseded) and the ordered WAL
// segments stored under <prefix>/wal/e<epoch>/...
func (l *Loglet) ReadRange(ctx context.Context, fromIndex uint64, limit int) ([]virtuallog.Record, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	l.stateMu.RLock()
	closed := l.closed
	l.stateMu.RUnlock()
	if closed {
		return nil, virtuallog.ErrClosed
	}

	manifest, found, err := l.resolveEpochManifest(ctx)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, nil
	}

	effectiveFrom := fromIndex
	if effectiveFrom == 0 {
		effectiveFrom = 1
	}
	if manifest.PrunedThrough > 0 && effectiveFrom <= manifest.PrunedThrough {
		return nil, fmt.Errorf("%w: s3cas epoch %d pruned through index %d (requested fromIndex %d)", virtuallog.ErrWALPruned, l.epoch, manifest.PrunedThrough, fromIndex)
	}

	segs := make([]SegmentDescriptor, 0, len(manifest.Segments))
	for _, s := range manifest.Segments {
		if s.Epoch != l.epoch {
			continue
		}
		if s.LastIndex < fromIndex {
			continue
		}
		segs = append(segs, s)
	}
	sort.Slice(segs, func(i, j int) bool {
		return segs[i].FirstIndex < segs[j].FirstIndex
	})

	var out []virtuallog.Record
	for _, seg := range segs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		rawSeg, err := l.getObjectWithRetry(ctx, seg.Key)
		if err != nil {
			if errors.Is(err, objstore.ErrNotFound) {
				return nil, fmt.Errorf("%w: s3cas segment %q: %w", virtuallog.ErrWALPruned, seg.Key, err)
			}
			return nil, fmt.Errorf("s3cas: read segment %q: %w", seg.Key, err)
		}
		recs, err := decodeSegment(rawSeg)
		if err != nil {
			return nil, fmt.Errorf("s3cas: decode segment %q: %w", seg.Key, err)
		}
		for _, rec := range recs {
			if rec.Watermark.Index < fromIndex {
				continue
			}
			out = append(out, rec)
			if limit > 0 && len(out) >= limit {
				return out, nil
			}
		}
	}
	return out, nil
}

// Watermark returns the latest committed watermark for this s3cas epoch.
// Once epoch_manifest.json rolls to a newer epoch, Watermark reads the
// authoritative sealed_epoch_<epoch>.json snapshot and fails closed with
// virtuallog.ErrFenced if it is absent and not already cached as sealed.
func (l *Loglet) Watermark(ctx context.Context) (replication.Watermark, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return replication.Watermark{}, err
	}

	l.stateMu.RLock()
	closed := l.closed
	localIdx := l.manifest.LastIndex
	l.stateMu.RUnlock()
	if closed {
		return replication.Watermark{}, virtuallog.ErrClosed
	}

	manifest, found, err := l.resolveEpochManifest(ctx)
	if err != nil {
		return replication.Watermark{}, err
	}
	if found {
		localIdx = manifest.LastIndex
	}

	return replication.Watermark{
		PartitionID: l.partitionID,
		Epoch:       l.epoch,
		Term:        0,
		Index:       localIdx,
	}, nil
}

// LinearizableWatermark reads the authoritative <prefix>/wal/epoch_manifest.json
// and verifies remote epoch state directly (never short-circuiting on a local
// handle-level l.fenced ETag conflict), failing closed with virtuallog.ErrFenced
// if remote epoch != l.epoch and virtuallog.ErrEpochSealed if sealed.
func (l *Loglet) LinearizableWatermark(ctx context.Context) (replication.Watermark, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return replication.Watermark{}, err
	}

	l.stateMu.RLock()
	closed := l.closed
	cachedSealed := l.sealed && l.manifest.Epoch == l.epoch && l.manifest.Sealed
	l.stateMu.RUnlock()
	if closed {
		return replication.Watermark{}, virtuallog.ErrClosed
	}
	if cachedSealed {
		return replication.Watermark{}, virtuallog.ErrEpochSealed
	}

	rawManifest, _, err := l.getManifestWithRetry(ctx)
	if err != nil {
		if errors.Is(err, objstore.ErrNotFound) {
			return replication.Watermark{}, fmt.Errorf("%w: epoch manifest %q not found", virtuallog.ErrFenced, l.manifestKey)
		}
		return replication.Watermark{}, err
	}

	var cur EpochManifest
	if err := json.Unmarshal(rawManifest, &cur); err != nil {
		return replication.Watermark{}, fmt.Errorf("s3cas: decode epoch manifest: %w", err)
	}
	if cur.Epoch > l.epoch {
		l.stateMu.Lock()
		l.fenced = true
		l.stateMu.Unlock()
		return replication.Watermark{}, fmt.Errorf("%w: remote manifest epoch %d > loglet epoch %d", virtuallog.ErrFenced, cur.Epoch, l.epoch)
	}
	if cur.Epoch < l.epoch {
		// Future epoch not claimed yet; return a non-fenced error without
		// poisoning l.fenced so callers (e.g., FollowEpoch / promotion fence
		// checks) never mistake an unclaimed future epoch for a retired epoch.
		return replication.Watermark{}, fmt.Errorf("s3cas: epoch %d not yet active (remote epoch %d)", l.epoch, cur.Epoch)
	}
	if cur.Sealed {
		l.stateMu.Lock()
		l.manifest = cloneManifest(cur)
		l.manifestGen++
		l.sealed = true
		l.stateMu.Unlock()
		return replication.Watermark{}, fmt.Errorf("%w: epoch %d is sealed at index %d", virtuallog.ErrEpochSealed, cur.Epoch, cur.SealedIndex)
	}

	return replication.Watermark{
		PartitionID: l.partitionID,
		Epoch:       l.epoch,
		Term:        0,
		Index:       cur.LastIndex,
	}, nil
}

// Close marks the s3cas Loglet closed.
func (l *Loglet) Close() error {
	l.stateMu.Lock()
	l.closed = true
	l.stateMu.Unlock()
	return nil
}

func (l *Loglet) getManifestWithRetry(ctx context.Context) ([]byte, string, error) {
	var lastErr error
	for attempt := 0; attempt <= l.maxRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, "", err
		}
		raw, etag, err := l.gwe.GetWithETag(ctx, l.manifestKey)
		if err == nil || errors.Is(err, objstore.ErrNotFound) {
			return raw, etag, err
		}
		lastErr = err
		if attempt < l.maxRetries {
			if err := sleepCtx(l.world, ctx, l.retryBackoff); err != nil {
				return nil, "", err
			}
		}
	}
	return nil, "", lastErr
}

func (l *Loglet) getObjectWithRetry(ctx context.Context, key string) ([]byte, error) {
	var lastErr error
	for attempt := 0; attempt <= l.maxRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		raw, err := l.backend.Get(ctx, key)
		if err == nil || errors.Is(err, objstore.ErrNotFound) {
			return raw, err
		}
		lastErr = err
		if attempt < l.maxRetries {
			if err := sleepCtx(l.world, ctx, l.retryBackoff); err != nil {
				return nil, err
			}
		}
	}
	return nil, lastErr
}

func (l *Loglet) statObjectWithRetry(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	var lastErr error
	for attempt := 0; attempt <= l.maxRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return objstore.ObjectMeta{}, err
		}
		meta, err := l.backend.Stat(ctx, key)
		if err == nil || errors.Is(err, objstore.ErrNotFound) {
			return meta, err
		}
		lastErr = err
		if attempt < l.maxRetries {
			if err := sleepCtx(l.world, ctx, l.retryBackoff); err != nil {
				return objstore.ObjectMeta{}, err
			}
		}
	}
	return objstore.ObjectMeta{}, lastErr
}

func (l *Loglet) putObjectWithRetry(ctx context.Context, key string, data []byte, contentType string) error {
	var lastErr error
	for attempt := 0; attempt <= l.maxRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := l.backend.Put(ctx, key, data, contentType)
		if err == nil {
			return nil
		}
		lastErr = err
		if attempt < l.maxRetries {
			if err := sleepCtx(l.world, ctx, l.retryBackoff); err != nil {
				return err
			}
		}
	}
	return lastErr
}

func (l *Loglet) putIfAbsentWithRetry(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	var lastErr error
	for attempt := 0; attempt <= l.maxRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		etag, err := l.cond.PutIfAbsent(ctx, key, data, contentType)
		if err == nil {
			return etag, nil
		}
		if errors.Is(err, objstore.ErrPreconditionFailed) {
			// On a retry attempt after an earlier ambiguous transient failure,
			// verify whether our exact immutable payload already landed.
			if attempt > 0 {
				existing, existingETag, gerr := l.gwe.GetWithETag(ctx, key)
				if gerr == nil && bytes.Equal(existing, data) {
					return existingETag, nil
				}
			}
			return "", err
		}
		lastErr = err
		if attempt < l.maxRetries {
			if err := sleepCtx(l.world, ctx, l.retryBackoff); err != nil {
				return "", err
			}
		}
	}
	return "", lastErr
}

func (l *Loglet) putIfMatchManifestWithRetry(
	ctx context.Context,
	data []byte,
	expectedETag string,
) (string, error) {
	var lastErr error
	for attempt := 0; attempt <= l.maxRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		newETag, err := l.cond.PutIfMatch(ctx, l.manifestKey, data, "application/json", expectedETag)
		if err == nil {
			return newETag, nil
		}
		if errors.Is(err, objstore.ErrPreconditionFailed) {
			if attempt > 0 {
				raw, curETag, gerr := l.gwe.GetWithETag(ctx, l.manifestKey)
				if gerr == nil {
					// Adopt curETag ONLY on exact byte equality with data so a
					// subsequent write or Seal can never be silently overwritten
					// by stale local l.manifest state.
					if bytes.Equal(raw, data) {
						return curETag, nil
					}
					var cur EpochManifest
					if json.Unmarshal(raw, &cur) == nil && cur.Epoch == l.epoch && cur.Sealed {
						return "", fmt.Errorf("%w: %w", virtuallog.ErrEpochSealed, err)
					}
				}
			}
			return "", fmt.Errorf("%w: %w", virtuallog.ErrFenced, err)
		}
		lastErr = err
		if attempt < l.maxRetries {
			if err := sleepCtx(l.world, ctx, l.retryBackoff); err != nil {
				return "", err
			}
		}
	}
	return "", lastErr
}

func initRandomNonce(w *dst.World) uint64 {
	var buf [8]byte
	if _, err := io.ReadFull(dst.CryptoReader(w), buf[:]); err == nil {
		if v := binary.BigEndian.Uint64(buf[:]); v != 0 {
			return v
		}
	}
	return uint64(w.Now().UnixNano()) | 1
}

func (l *Loglet) nextNonce() uint64 {
	v := l.nonceSeq.Add(1)
	if v == 0 {
		v = l.nonceSeq.Add(1)
	}
	return v
}

func cloneManifest(m EpochManifest) EpochManifest {
	out := m
	if len(m.Segments) > 0 {
		out.Segments = make([]SegmentDescriptor, len(m.Segments))
		copy(out.Segments, m.Segments)
	}
	return out
}

func sleepCtx(w *dst.World, ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := w.NewTimer(d)
	defer t.Stop()
	var err error
	dst.Select2(w,
		dst.OnRecv(t.C, nil),
		dst.OnDone(ctx, func() {
			err = ctx.Err()
		}),
	)
	return err
}

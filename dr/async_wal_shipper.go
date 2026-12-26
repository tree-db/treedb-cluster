// Package dr implements opt-in S3/R2 multi-region total-quorum-loss disaster
// recovery: zero-foreground-lock asynchronous WAL segment shipping, cross-bucket
// snapshot mirroring via objstore.MirrorSnapshot, CAS-fenced zombie region
// protection, and consistent cross-shard cutover via objstore.FailoverBackend.
package dr

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"maps"
	"path"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"treedb.dev/objstore"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/hlc"
)

const (
	drSchemaVersion          = 1
	defaultFlushInterval     = 250 * time.Millisecond
	defaultMaxBatchRecords   = 512
	defaultRingCapacity      = 4096
	maxRingCapacity          = 1 << 24
	defaultMirrorConcurrency = 8
	clusterEpochRelKey       = "wal/_cluster/epoch.json"
)

var (
	ErrObjStoreRequired   = errors.New("dr: object store DR mirror (--objstore-dr-mirror) is required")
	ErrInvalidConfig      = errors.New("dr: invalid config")
	ErrFenced             = errors.New("dr: fenced by newer DR generation")
	ErrRingFull           = errors.New("dr: async WAL ring full")
	ErrShipperClosed      = errors.New("dr: async WAL shipper closed")
	ErrIncompleteFrontier = errors.New("dr: incomplete recovery frontier")
	ErrCorruptWALSegment  = errors.New("dr: corrupt shipped WAL segment")

	drCastagnoli = crc32.MakeTable(crc32.Castagnoli)
)

// WALEntry aliases controlplane.PITRWALEntry to preserve exact MVCC commit,
// WriteIntent, TxnRecord, and ResolveIntent cross-shard replay semantics.
type WALEntry = controlplane.PITRWALEntry

type RangeBounds struct {
	RangeID  string `json:"range_id"`
	StartKey []byte `json:"start_key,omitempty"`
	EndKey   []byte `json:"end_key,omitempty"`
}

// DREpochManifest is stored strictly under <prefix>/wal/_cluster/epoch.json.
type DREpochManifest struct {
	SchemaVersion  int           `json:"schema_version"`
	ClusterID      string        `json:"cluster_id,omitempty"`
	Region         string        `json:"region,omitempty"`
	DRGeneration   uint64        `json:"dr_generation"`
	ConsensusEpoch uint64        `json:"consensus_epoch"`
	ActiveRanges   []RangeBounds `json:"active_ranges,omitempty"`
	RecoveredAtHLC hlc.Timestamp `json:"recovered_at_hlc,omitempty"`
	UpdatedAtUTC   time.Time     `json:"updated_at_utc"`
}

type DRSnapshotRef struct {
	SnapshotID     string        `json:"snapshot_id"`
	SnapshotHLC    hlc.Timestamp `json:"snapshot_hlc"`
	ManifestKey    string        `json:"manifest_key"`
	ConsensusEpoch uint64        `json:"consensus_epoch"`
	MirroredAtUTC  time.Time     `json:"mirrored_at_utc"`
}

// ShippedWALSegment describes an immutable WAL segment under <prefix>/wal/<RangeID>/g<gen>/...
type ShippedWALSegment struct {
	RangeID        string        `json:"range_id"`
	DRGeneration   uint64        `json:"dr_generation"`
	ConsensusEpoch uint64        `json:"consensus_epoch"`
	FirstIndex     uint64        `json:"first_index"`
	LastIndex      uint64        `json:"last_index"`
	MinHLC         hlc.Timestamp `json:"min_hlc"`
	MaxHLC         hlc.Timestamp `json:"max_hlc"`
	ObjectKey      string        `json:"object_key"`
	Bytes          int64         `json:"bytes"`
	CRC32C         uint32        `json:"crc32c"`
	SHA256         string        `json:"sha256"`
	RecordCount    int           `json:"record_count"`
}

// RangeDRManifest lives under <prefix>/wal/<RangeID>/dr_manifest.json (GC-safe).
type RangeDRManifest struct {
	SchemaVersion          int                 `json:"schema_version"`
	RangeID                string              `json:"range_id"`
	StartKey               []byte              `json:"start_key,omitempty"`
	EndKey                 []byte              `json:"end_key,omitempty"`
	DRGeneration           uint64              `json:"dr_generation"`
	ConsensusEpoch         uint64              `json:"consensus_epoch"`
	ShippedClosedTimestamp hlc.Timestamp       `json:"shipped_closed_timestamp"`
	LastShippedIndex       uint64              `json:"last_shipped_index"`
	BaseSnapshotID         string              `json:"base_snapshot_id,omitempty"`
	BaseSnapshotHLC        hlc.Timestamp       `json:"base_snapshot_hlc,omitempty"`
	Snapshots              []DRSnapshotRef     `json:"snapshots,omitempty"`
	Segments               []ShippedWALSegment `json:"segments,omitempty"`
	UpdatedAtUTC           time.Time           `json:"updated_at_utc"`
}

func cloneRangeDRManifest(m RangeDRManifest) RangeDRManifest {
	cp := m
	cp.StartKey = bytes.Clone(m.StartKey)
	cp.EndKey = bytes.Clone(m.EndKey)
	if m.Snapshots != nil {
		cp.Snapshots = append([]DRSnapshotRef(nil), m.Snapshots...)
	}
	if m.Segments != nil {
		cp.Segments = append([]ShippedWALSegment(nil), m.Segments...)
	}
	return cp
}

type shippedWALPayload struct {
	SchemaVersion  int           `json:"schema_version"`
	RangeID        string        `json:"range_id"`
	DRGeneration   uint64        `json:"dr_generation"`
	ConsensusEpoch uint64        `json:"consensus_epoch"`
	FirstIndex     uint64        `json:"first_index"`
	LastIndex      uint64        `json:"last_index"`
	MinHLC         hlc.Timestamp `json:"min_hlc"`
	MaxHLC         hlc.Timestamp `json:"max_hlc"`
	Entries        []WALEntry    `json:"entries"`
}

type ShipperConfig struct {
	PrimaryBackend    objstore.Backend
	DRBackend         objstore.Backend
	Prefix            string
	ClusterID         string
	Region            string
	DRGeneration      uint64
	ConsensusEpoch    uint64
	FlushInterval     time.Duration
	MaxBatchRecords   int
	RingCapacity      int
	MirrorConcurrency int
	World             *dst.World
	OnFenced          func(error)
}

type ShipperStats struct {
	RecordsEnqueued int64
	RecordsShipped  int64
	SegmentsShipped int64
	BytesShipped    int64
	PendingRecords  int64
	LastFlushLag    time.Duration
	Fenced          bool
}

type FlushResult struct {
	RecordsShipped  int
	SegmentsShipped int
	BytesShipped    int64
}

type MirrorRangeSnapshotResult struct {
	Manifest *objstore.SnapshotManifest
	Stats    objstore.MirrorStats
	ETag     string
}

type queuedItem struct {
	isClosedTS bool
	rangeID    string
	entry      WALEntry
	closedTS   hlc.Timestamp
	enqueuedAt time.Time
}

type pendingRangeQueue struct {
	entries        []WALEntry
	closedTS       hlc.Timestamp
	oldestEnqueued time.Time
}

// lockFreeWALRing is a bounded Vyukov MPSC ring so foreground Loglet.Append
// producers incur zero mutex acquisitions or blocking I/O.
type lockFreeWALRing struct {
	mask  uint64
	cap   uint64
	head  dst.Uint64
	tail  uint64
	slots []walRingSlot
}

type walRingSlot struct {
	seq  dst.Uint64
	item queuedItem
}

func newLockFreeWALRing(capacity int) *lockFreeWALRing {
	if capacity < 16 {
		capacity = defaultRingCapacity
	}
	if capacity > maxRingCapacity {
		capacity = maxRingCapacity
	}
	pow2 := uint64(1)
	for pow2 < uint64(capacity) {
		pow2 <<= 1
	}
	slots := make([]walRingSlot, pow2)
	for i := uint64(0); i < pow2; i++ {
		slots[i].seq.Store(i)
	}
	return &lockFreeWALRing{mask: pow2 - 1, cap: pow2, slots: slots}
}

func (r *lockFreeWALRing) push(it queuedItem) bool {
	pos := r.head.Load()
	for {
		slot := &r.slots[pos&r.mask]
		dif := int64(slot.seq.Load()) - int64(pos)
		if dif == 0 {
			if r.head.CompareAndSwap(pos, pos+1) {
				slot.item = it
				slot.seq.Store(pos + 1)
				return true
			}
			pos = r.head.Load()
		} else if dif < 0 {
			return false
		} else {
			pos = r.head.Load()
		}
	}
}

func (r *lockFreeWALRing) pop() (queuedItem, bool) {
	slot := &r.slots[r.tail&r.mask]
	if slot.seq.Load() != r.tail+1 {
		return queuedItem{}, false
	}
	it := slot.item
	slot.item = queuedItem{}
	slot.seq.Store(r.tail + r.cap)
	r.tail++
	return it, true
}

type rangeShipState struct {
	mirrorMu      dst.Mutex
	bounds        RangeBounds
	manifest      RangeDRManifest
	manifestETag  string
	snapPtrETag   string
	nextAutoIndex uint64
}

// AsyncWALShipper tails committed Safekeeper records from a lock-free ring on
// a dedicated background worker and mirrors snapshots via objstore.MirrorSnapshot
// with CAS zombie-region fencing.
type AsyncWALShipper struct {
	primary           objstore.Backend
	drBackend         objstore.Backend
	drCond            objstore.ConditionalBackend
	drGWE             objstore.GetWithETagBackend
	prefix            string
	clusterID         string
	region            string
	drGeneration      uint64
	consensusEpoch    uint64
	flushInterval     time.Duration
	maxBatchRecords   int
	mirrorConcurrency int
	world             *dst.World
	onFenced          func(error)

	ring *lockFreeWALRing

	fenced          dst.Bool
	closed          dst.Bool
	recordsEnqueued dst.Int64
	recordsShipped  dst.Int64
	segmentsShipped dst.Int64
	bytesShipped    dst.Int64
	pendingRecords  dst.Int64
	lastFlushLagNS  dst.Int64

	flushMu   dst.Mutex
	epochETag string
	epochMan  DREpochManifest
	ranges    map[string]*rangeShipState
	pending   map[string]*pendingRangeQueue

	bgMu     dst.Mutex
	bgCancel context.CancelFunc
	bgWG     dst.WaitGroup
}

// RangeSnapshotPrefix returns the per-range snapshot prefix under rootPrefix.
func RangeSnapshotPrefix(rootPrefix, rangeID string) string {
	return joinKey(normalizePrefix(rootPrefix), path.Join("ranges", strings.TrimSpace(rangeID)))
}

func NewAsyncWALShipper(cfg ShipperConfig) (*AsyncWALShipper, error) {
	if cfg.DRBackend == nil {
		return nil, ErrObjStoreRequired
	}
	cond, okCond := cfg.DRBackend.(objstore.ConditionalBackend)
	gwe, okGWE := cfg.DRBackend.(objstore.GetWithETagBackend)
	if !okCond || !okGWE {
		return nil, fmt.Errorf("%w: DRBackend must implement ConditionalBackend and GetWithETagBackend", ErrInvalidConfig)
	}
	drGen := max(cfg.DRGeneration, 1)
	epoch := max(cfg.ConsensusEpoch, drGen)
	flushInterval := cfg.FlushInterval
	if flushInterval <= 0 {
		flushInterval = defaultFlushInterval
	}
	maxBatch := cfg.MaxBatchRecords
	if maxBatch <= 0 {
		maxBatch = defaultMaxBatchRecords
	}
	mirrorConc := cfg.MirrorConcurrency
	if mirrorConc <= 0 {
		mirrorConc = defaultMirrorConcurrency
	}
	return &AsyncWALShipper{
		primary: cfg.PrimaryBackend, drBackend: cfg.DRBackend, drCond: cond, drGWE: gwe,
		prefix: normalizePrefix(cfg.Prefix), clusterID: strings.TrimSpace(cfg.ClusterID),
		region: strings.TrimSpace(cfg.Region), drGeneration: drGen, consensusEpoch: epoch,
		flushInterval: flushInterval, maxBatchRecords: maxBatch, mirrorConcurrency: mirrorConc,
		world: dst.Or(cfg.World), onFenced: cfg.OnFenced,
		ring:    newLockFreeWALRing(cfg.RingCapacity),
		ranges:  make(map[string]*rangeShipState),
		pending: make(map[string]*pendingRangeQueue),
	}, nil
}

func (s *AsyncWALShipper) IsFenced() bool { return s != nil && s.fenced.Load() }

func (s *AsyncWALShipper) Stats() ShipperStats {
	return ShipperStats{
		RecordsEnqueued: s.recordsEnqueued.Load(), RecordsShipped: s.recordsShipped.Load(),
		SegmentsShipped: s.segmentsShipped.Load(), BytesShipped: s.bytesShipped.Load(),
		PendingRecords: s.pendingRecords.Load(), LastFlushLag: time.Duration(s.lastFlushLagNS.Load()),
		Fenced: s.fenced.Load(),
	}
}

func (s *AsyncWALShipper) Start(ctx context.Context) {
	if s == nil {
		return
	}
	if ctx == nil {
		ctx = dst.WithWorld(context.Background(), s.world)
	}
	s.bgMu.Lock()
	defer s.bgMu.Unlock()
	if s.closed.Load() || s.fenced.Load() || s.bgCancel != nil {
		return
	}
	runCtx, cancel := dst.WithCancel(s.world, ctx)
	s.bgCancel = cancel
	s.bgWG.Add(1)
	s.world.Go(func() {
		defer s.bgWG.Done()
		for !s.closed.Load() && !s.fenced.Load() && runCtx.Err() == nil {
			t := s.world.NewTimer(s.flushInterval)
			stopped := false
			dst.Select2(s.world, dst.OnRecv(t.C, nil), dst.OnDone(runCtx, func() { stopped = true }))
			t.Stop()
			if stopped || s.closed.Load() || s.fenced.Load() {
				return
			}
			if _, err := s.FlushOnce(runCtx); errors.Is(err, ErrFenced) {
				return
			}
		}
	})
}

func (s *AsyncWALShipper) Close() error {
	if s == nil {
		return nil
	}
	s.bgMu.Lock()
	s.closed.Store(true)
	cancel := s.bgCancel
	s.bgCancel = nil
	s.bgMu.Unlock()
	if cancel != nil {
		cancel()
	}
	s.bgWG.Wait()
	return nil
}

// RegisterRange registers or adopts an active range in the CAS-fenced cluster
// DR epoch manifest and loads/updates its per-range DR manifest and snapshot
// pointer ETag so restarts and post-promotion gen-2 shippers work seamlessly.
func (s *AsyncWALShipper) RegisterRange(ctx context.Context, bounds RangeBounds, initialClosedTS hlc.Timestamp) error {
	if ctx == nil {
		ctx = dst.WithWorld(context.Background(), s.world)
	}
	if err := validateRangeID(bounds.RangeID); err != nil {
		return err
	}
	if s.fenced.Load() {
		return fmt.Errorf("%w: %w", ErrFenced, objstore.ErrPreconditionFailed)
	}
	s.flushMu.Lock()
	defer s.flushMu.Unlock()
	if err := s.ensureEpochLoadedLocked(ctx); err != nil {
		return err
	}
	cp := RangeBounds{RangeID: bounds.RangeID, StartKey: bytes.Clone(bounds.StartKey), EndKey: bytes.Clone(bounds.EndKey)}
	st, exists := s.ranges[bounds.RangeID]
	if !exists {
		loaded, err := s.loadOrInitRangeStateLocked(ctx, cp, initialClosedTS)
		if err != nil {
			return err
		}
		st = loaded
		s.ranges[bounds.RangeID] = st
	} else {
		staged := cloneRangeDRManifest(st.manifest)
		changed := false
		if staged.ShippedClosedTimestamp.Less(initialClosedTS) {
			staged.ShippedClosedTimestamp, changed = initialClosedTS, true
		}
		if !bytes.Equal(staged.StartKey, cp.StartKey) || !bytes.Equal(staged.EndKey, cp.EndKey) {
			staged.StartKey, staged.EndKey, changed = bytes.Clone(cp.StartKey), bytes.Clone(cp.EndKey), true
		}
		if changed {
			if err := s.persistStagedRangeManifestLocked(ctx, st, staged); err != nil {
				return err
			}
		}
		st.bounds = cp
	}

	updated, found := false, false
	for i := range s.epochMan.ActiveRanges {
		if s.epochMan.ActiveRanges[i].RangeID == cp.RangeID {
			found = true
			if !bytes.Equal(s.epochMan.ActiveRanges[i].StartKey, cp.StartKey) || !bytes.Equal(s.epochMan.ActiveRanges[i].EndKey, cp.EndKey) {
				s.epochMan.ActiveRanges[i], updated = cp, true
			}
			break
		}
	}
	if !found {
		s.epochMan.ActiveRanges = append(s.epochMan.ActiveRanges, cp)
		sort.Slice(s.epochMan.ActiveRanges, func(i, j int) bool { return s.epochMan.ActiveRanges[i].RangeID < s.epochMan.ActiveRanges[j].RangeID })
		updated = true
	}
	if updated {
		return s.persistEpochManifestLocked(ctx)
	}
	return nil
}

func (s *AsyncWALShipper) loadOrInitRangeStateLocked(ctx context.Context, cp RangeBounds, initialClosedTS hlc.Timestamp) (*rangeShipState, error) {
	st := &rangeShipState{bounds: cp}
	// Adopt any existing snapshot pointer ETag (and fail closed if fenced).
	ptrKey := joinKey(RangeSnapshotPrefix(s.prefix, cp.RangeID), objstore.DefaultManifestFileName)
	if snapRaw, snapETag, err := s.drGWE.GetWithETag(ctx, ptrKey); err == nil {
		var snapMan objstore.SnapshotManifest
		if uerr := json.Unmarshal(snapRaw, &snapMan); uerr != nil {
			return nil, fmt.Errorf("dr: decode existing snapshot manifest %q: %w", ptrKey, uerr)
		}
		if snapMan.ConsensusEpoch > s.consensusEpoch {
			return nil, s.tripFence(fmt.Errorf("%w: %w: snapshot manifest %q epoch %d > local %d", ErrFenced, objstore.ErrPreconditionFailed, ptrKey, snapMan.ConsensusEpoch, s.consensusEpoch))
		}
		st.snapPtrETag = strings.TrimSpace(snapETag)
	} else if !errors.Is(err, objstore.ErrNotFound) {
		return nil, fmt.Errorf("dr: load existing snapshot manifest %q: %w", ptrKey, err)
	}

	key := rangeDRManifestKey(s.prefix, cp.RangeID)
	raw, etag, err := s.drGWE.GetWithETag(ctx, key)
	if err == nil {
		var loaded RangeDRManifest
		if uerr := json.Unmarshal(raw, &loaded); uerr != nil {
			return nil, fmt.Errorf("dr: decode existing range manifest %q: %w", key, uerr)
		}
		if loaded.DRGeneration > s.drGeneration {
			return nil, s.tripFence(fmt.Errorf("%w: %w: range %s generation %d > local %d", ErrFenced, objstore.ErrPreconditionFailed, cp.RangeID, loaded.DRGeneration, s.drGeneration))
		}
		st.manifest = loaded
		st.manifestETag = strings.TrimSpace(etag)
		st.nextAutoIndex = loaded.LastShippedIndex

		staged := cloneRangeDRManifest(loaded)
		changed := false
		if staged.DRGeneration < s.drGeneration {
			staged.DRGeneration, changed = s.drGeneration, true
		}
		if staged.ConsensusEpoch < s.consensusEpoch {
			staged.ConsensusEpoch, changed = s.consensusEpoch, true
		}
		if staged.ShippedClosedTimestamp.Less(initialClosedTS) {
			staged.ShippedClosedTimestamp, changed = initialClosedTS, true
		}
		if !bytes.Equal(staged.StartKey, cp.StartKey) || !bytes.Equal(staged.EndKey, cp.EndKey) {
			staged.StartKey, staged.EndKey, changed = bytes.Clone(cp.StartKey), bytes.Clone(cp.EndKey), true
		}
		if changed {
			if err := s.persistStagedRangeManifestLocked(ctx, st, staged); err != nil {
				return nil, err
			}
		}
		return st, nil
	}
	if !errors.Is(err, objstore.ErrNotFound) {
		return nil, fmt.Errorf("dr: load existing range manifest %q: %w", key, err)
	}

	staged := RangeDRManifest{
		SchemaVersion: drSchemaVersion, RangeID: cp.RangeID,
		StartKey: bytes.Clone(cp.StartKey), EndKey: bytes.Clone(cp.EndKey),
		DRGeneration: s.drGeneration, ConsensusEpoch: s.consensusEpoch,
		ShippedClosedTimestamp: initialClosedTS, UpdatedAtUTC: s.world.Now().UTC(),
	}
	if err := s.persistStagedRangeManifestLocked(ctx, st, staged); err != nil {
		return nil, err
	}
	return st, nil
}

// Enqueue appends one WAL entry into the lock-free ring with zero mutexes.
func (s *AsyncWALShipper) Enqueue(rangeID string, entry WALEntry) error {
	if s.fenced.Load() {
		return fmt.Errorf("%w: %w", ErrFenced, objstore.ErrPreconditionFailed)
	}
	if s.closed.Load() {
		return ErrShipperClosed
	}
	if err := validateRangeID(rangeID); err != nil {
		return err
	}
	if _, _, ok := entryTimeBounds(entry); !ok {
		return fmt.Errorf("%w: WAL entry missing HLC timestamp", ErrInvalidConfig)
	}
	if !s.ring.push(queuedItem{rangeID: rangeID, entry: entry, enqueuedAt: s.world.Now()}) {
		return ErrRingFull
	}
	s.recordsEnqueued.Add(1)
	s.pendingRecords.Add(1)
	return nil
}

// AdvanceClosedTimestamp enqueues a causal ClosedTimestamp watermark update
// into the same FIFO ring as WAL entries.
func (s *AsyncWALShipper) AdvanceClosedTimestamp(rangeID string, closedTS hlc.Timestamp) error {
	if s.fenced.Load() {
		return fmt.Errorf("%w: %w", ErrFenced, objstore.ErrPreconditionFailed)
	}
	if s.closed.Load() {
		return ErrShipperClosed
	}
	if err := validateRangeID(rangeID); err != nil {
		return err
	}
	if closedTS.IsZero() {
		return fmt.Errorf("%w: non-zero closedTS is required", ErrInvalidConfig)
	}
	if !s.ring.push(queuedItem{isClosedTS: true, rangeID: rangeID, closedTS: closedTS, enqueuedAt: s.world.Now()}) {
		return ErrRingFull
	}
	return nil
}

// MirrorRangeSnapshot mirrors rangeID's latest snapshot from PrimaryBackend to
// DRBackend via objstore.MirrorSnapshot with CAS pointer-manifest fencing.
// Network blob transfers execute outside the global flushMu under a per-range
// mirrorMu so multi-range DR mirroring and WAL flushing proceed concurrently.
func (s *AsyncWALShipper) MirrorRangeSnapshot(ctx context.Context, rangeID string, snapshotHLC hlc.Timestamp) (*MirrorRangeSnapshotResult, error) {
	if ctx == nil {
		ctx = dst.WithWorld(context.Background(), s.world)
	}
	if s.primary == nil {
		return nil, fmt.Errorf("%w: PrimaryBackend is required for MirrorRangeSnapshot", ErrObjStoreRequired)
	}
	if err := validateRangeID(rangeID); err != nil {
		return nil, err
	}
	if s.fenced.Load() {
		return nil, fmt.Errorf("%w: %w", ErrFenced, objstore.ErrPreconditionFailed)
	}

	s.flushMu.Lock()
	if s.fenced.Load() {
		s.flushMu.Unlock()
		return nil, fmt.Errorf("%w: %w", ErrFenced, objstore.ErrPreconditionFailed)
	}
	st, ok := s.ranges[rangeID]
	s.flushMu.Unlock()
	if !ok {
		return nil, fmt.Errorf("%w: range %q not registered", ErrInvalidConfig, rangeID)
	}

	// Lock order: always st.mirrorMu -> s.flushMu (never reversed).
	st.mirrorMu.Lock()
	defer st.mirrorMu.Unlock()

	if err := s.verifyNotFencedMirror(ctx); err != nil {
		return nil, err
	}
	s.flushMu.Lock()
	if s.fenced.Load() {
		s.flushMu.Unlock()
		return nil, fmt.Errorf("%w: %w", ErrFenced, objstore.ErrPreconditionFailed)
	}
	expectedETag := st.snapPtrETag
	s.flushMu.Unlock()

	rangePrefix := RangeSnapshotPrefix(s.prefix, rangeID)
	fencedDst := &fencedMirrorBackend{
		inner:      s.drBackend,
		pointerKey: joinKey(rangePrefix, objstore.DefaultManifestFileName),
		publishPointerFn: func(pctx context.Context, key string, data []byte) (string, error) {
			return s.publishMirrorPointer(pctx, key, data, expectedETag)
		},
	}
	man, stats, err := objstore.MirrorSnapshot(ctx, s.primary, fencedDst, rangePrefix, objstore.MirrorOptions{
		Concurrency: s.mirrorConcurrency,
	})
	if err != nil {
		if errors.Is(err, ErrFenced) || errors.Is(err, objstore.ErrPreconditionFailed) {
			s.flushMu.Lock()
			fencedErr := s.tripFence(fmt.Errorf("%w: mirror snapshot %s: %w", ErrFenced, rangeID, err))
			s.flushMu.Unlock()
			return nil, fencedErr
		}
		return nil, fmt.Errorf("dr: mirror snapshot %s: %w", rangeID, err)
	}

	s.flushMu.Lock()
	defer s.flushMu.Unlock()
	if s.fenced.Load() {
		return nil, fmt.Errorf("%w: %w", ErrFenced, objstore.ErrPreconditionFailed)
	}
	st.snapPtrETag = fencedDst.newETag

	staged := cloneRangeDRManifest(st.manifest)
	staged.Snapshots = append(staged.Snapshots, DRSnapshotRef{
		SnapshotID: man.SnapshotID, SnapshotHLC: snapshotHLC,
		ManifestKey:    path.Join("snapshots", man.SnapshotID, objstore.DefaultManifestFileName),
		ConsensusEpoch: man.ConsensusEpoch, MirroredAtUTC: s.world.Now().UTC(),
	})
	if !snapshotHLC.IsZero() && !snapshotHLC.Less(staged.BaseSnapshotHLC) {
		staged.BaseSnapshotID, staged.BaseSnapshotHLC = man.SnapshotID, snapshotHLC
	}
	if !snapshotHLC.IsZero() && staged.ShippedClosedTimestamp.Less(snapshotHLC) {
		staged.ShippedClosedTimestamp = snapshotHLC
	}
	if err := s.persistStagedRangeManifestLocked(ctx, st, staged); err != nil {
		return nil, err
	}
	return &MirrorRangeSnapshotResult{Manifest: man, Stats: stats, ETag: st.snapPtrETag}, nil
}

// FlushOnce drains the lock-free ring into a retry-safe pending buffer and
// ships micro-batched WAL segments strictly under <prefix>/wal/<RangeID>/g<gen>/...
// Transient errors preserve unshipped entries and ClosedTimestamp updates for
// retry on the next FlushOnce; st.manifest is committed only post-persist.
func (s *AsyncWALShipper) FlushOnce(ctx context.Context) (FlushResult, error) {
	if ctx == nil {
		ctx = dst.WithWorld(context.Background(), s.world)
	}
	if s.fenced.Load() {
		return FlushResult{}, fmt.Errorf("%w: %w", ErrFenced, objstore.ErrPreconditionFailed)
	}
	s.flushMu.Lock()
	defer s.flushMu.Unlock()
	if s.fenced.Load() {
		return FlushResult{}, fmt.Errorf("%w: %w", ErrFenced, objstore.ErrPreconditionFailed)
	}

	// Drain lock-free ring into flushMu-protected pending queues so transient
	// remote errors never lose drained entries or advance ClosedTS past them.
	for {
		it, ok := s.ring.pop()
		if !ok {
			break
		}
		pq := s.pending[it.rangeID]
		if pq == nil {
			pq = &pendingRangeQueue{}
			s.pending[it.rangeID] = pq
		}
		if pq.oldestEnqueued.IsZero() || (!it.enqueuedAt.IsZero() && it.enqueuedAt.Before(pq.oldestEnqueued)) {
			pq.oldestEnqueued = it.enqueuedAt
		}
		if !it.isClosedTS {
			pq.entries = append(pq.entries, it.entry)
		} else if pq.closedTS.Less(it.closedTS) {
			pq.closedTS = it.closedTS
		}
	}
	if len(s.pending) == 0 {
		return FlushResult{}, nil
	}
	if err := s.verifyNotFencedLocked(ctx); err != nil {
		return FlushResult{}, err
	}

	var res FlushResult
	var oldestFlushed time.Time
	for _, rid := range slices.Sorted(maps.Keys(s.pending)) {
		pq := s.pending[rid]
		st, ok := s.ranges[rid]
		if !ok {
			if err := validateRangeID(rid); err != nil {
				return res, err
			}
			loaded, err := s.loadOrInitRangeStateLocked(ctx, RangeBounds{RangeID: rid}, hlc.Timestamp{})
			if err != nil {
				return res, err
			}
			st = loaded
			s.ranges[rid] = st
		}

		staged := cloneRangeDRManifest(st.manifest)
		stagedNextIdx := st.nextAutoIndex
		var rangeRecs, rangeSegs int
		var rangeBytes int64
		for i := 0; i < len(pq.entries); i += s.maxBatchRecords {
			end := min(i+s.maxBatchRecords, len(pq.entries))
			seg, nextIdx, err := s.uploadWALChunkLocked(ctx, rid, stagedNextIdx, pq.entries[i:end])
			if err != nil {
				return res, err
			}
			stagedNextIdx = nextIdx
			staged.Segments = append(staged.Segments, seg)
			staged.LastShippedIndex = max(staged.LastShippedIndex, seg.LastIndex)
			rangeRecs += seg.RecordCount
			rangeSegs++
			rangeBytes += seg.Bytes
		}
		if !pq.closedTS.IsZero() && staged.ShippedClosedTimestamp.Less(pq.closedTS) {
			staged.ShippedClosedTimestamp = pq.closedTS
		}
		if err := s.persistStagedRangeManifestLocked(ctx, st, staged); err != nil {
			return res, err
		}

		// Commit local state and clear pending queue ONLY after remote persist succeeds.
		st.nextAutoIndex = stagedNextIdx
		if len(pq.entries) > 0 {
			s.pendingRecords.Add(int64(-len(pq.entries)))
		}
		if rangeRecs > 0 {
			s.recordsShipped.Add(int64(rangeRecs))
			s.segmentsShipped.Add(int64(rangeSegs))
			s.bytesShipped.Add(rangeBytes)
		}
		res.RecordsShipped += rangeRecs
		res.SegmentsShipped += rangeSegs
		res.BytesShipped += rangeBytes
		if oldestFlushed.IsZero() || (!pq.oldestEnqueued.IsZero() && pq.oldestEnqueued.Before(oldestFlushed)) {
			oldestFlushed = pq.oldestEnqueued
		}
		delete(s.pending, rid)
	}
	if !oldestFlushed.IsZero() {
		if lag := s.world.Since(oldestFlushed); lag >= 0 {
			s.lastFlushLagNS.Store(int64(lag))
		}
	}
	return res, nil
}

func (s *AsyncWALShipper) uploadWALChunkLocked(ctx context.Context, rangeID string, curNextIdx uint64, entries []WALEntry) (ShippedWALSegment, uint64, error) {
	var minHLC, maxHLC hlc.Timestamp
	hasTS := false
	var firstIdx, lastIdx uint64
	nextIdx := curNextIdx
	normalized := make([]WALEntry, len(entries))
	for i, e := range entries {
		if e.Index == 0 {
			nextIdx++
			e.Index = nextIdx
		} else if e.Index > nextIdx {
			nextIdx = e.Index
		}
		if firstIdx == 0 || e.Index < firstIdx {
			firstIdx = e.Index
		}
		lastIdx = max(lastIdx, e.Index)
		eMin, eMax, ok := entryTimeBounds(e)
		if !ok {
			return ShippedWALSegment{}, curNextIdx, fmt.Errorf("%w: WAL entry %d missing HLC timestamp", ErrInvalidConfig, i)
		}
		if !hasTS {
			minHLC, maxHLC, hasTS = eMin, eMax, true
		} else {
			if eMin.Less(minHLC) {
				minHLC = eMin
			}
			if maxHLC.Less(eMax) {
				maxHLC = eMax
			}
		}
		normalized[i] = e
	}
	raw, err := json.Marshal(shippedWALPayload{
		SchemaVersion: drSchemaVersion, RangeID: rangeID,
		DRGeneration: s.drGeneration, ConsensusEpoch: s.consensusEpoch,
		FirstIndex: firstIdx, LastIndex: lastIdx, MinHLC: minHLC, MaxHLC: maxHLC, Entries: normalized,
	})
	if err != nil {
		return ShippedWALSegment{}, curNextIdx, fmt.Errorf("dr: marshal WAL segment: %w", err)
	}
	crcSum := crc32.Checksum(raw, drCastagnoli)
	shaSum := sha256.Sum256(raw)
	shaHex := hex.EncodeToString(shaSum[:])
	fullKey := joinKey(s.prefix, path.Join("wal", rangeID, fmt.Sprintf("g%020d", s.drGeneration),
		fmt.Sprintf("i%020d-%020d-%s.drwal", firstIdx, lastIdx, shaHex[:12])))
	if _, err := s.drCond.PutIfAbsent(ctx, fullKey, raw, "application/json"); err != nil && !errors.Is(err, objstore.ErrPreconditionFailed) {
		return ShippedWALSegment{}, curNextIdx, fmt.Errorf("dr: put WAL segment %q: %w", fullKey, err)
	}
	return ShippedWALSegment{
		RangeID: rangeID, DRGeneration: s.drGeneration, ConsensusEpoch: s.consensusEpoch,
		FirstIndex: firstIdx, LastIndex: lastIdx, MinHLC: minHLC, MaxHLC: maxHLC,
		ObjectKey: fullKey, Bytes: int64(len(raw)), CRC32C: crcSum, SHA256: shaHex, RecordCount: len(normalized),
	}, nextIdx, nil
}

func (s *AsyncWALShipper) ensureEpochLoadedLocked(ctx context.Context) error {
	if s.epochETag != "" {
		return s.verifyNotFencedLocked(ctx)
	}
	epochKey := joinKey(s.prefix, clusterEpochRelKey)
	raw, etag, err := s.drGWE.GetWithETag(ctx, epochKey)
	if err == nil {
		var loaded DREpochManifest
		if uerr := json.Unmarshal(raw, &loaded); uerr != nil {
			return fmt.Errorf("dr: decode epoch manifest %q: %w", epochKey, uerr)
		}
		if loaded.DRGeneration > s.drGeneration {
			return s.tripFence(fmt.Errorf("%w: %w: DR generation %d > local %d", ErrFenced, objstore.ErrPreconditionFailed, loaded.DRGeneration, s.drGeneration))
		}
		s.epochMan, s.epochETag = loaded, strings.TrimSpace(etag)
		needsPersist := false
		if s.epochMan.DRGeneration < s.drGeneration {
			s.epochMan.DRGeneration, needsPersist = s.drGeneration, true
		}
		if s.epochMan.ConsensusEpoch < s.consensusEpoch {
			s.epochMan.ConsensusEpoch, needsPersist = s.consensusEpoch, true
		}
		if s.region != "" && s.epochMan.Region != s.region {
			s.epochMan.Region, needsPersist = s.region, true
		}
		if needsPersist {
			return s.persistEpochManifestLocked(ctx)
		}
		return nil
	}
	if !errors.Is(err, objstore.ErrNotFound) {
		return fmt.Errorf("dr: load epoch manifest %q: %w", epochKey, err)
	}
	s.epochMan = DREpochManifest{
		SchemaVersion: drSchemaVersion, ClusterID: s.clusterID, Region: s.region,
		DRGeneration: s.drGeneration, ConsensusEpoch: s.consensusEpoch, UpdatedAtUTC: s.world.Now().UTC(),
	}
	return s.persistEpochManifestLocked(ctx)
}

// verifyNotFencedMirror checks remote DRGeneration before starting an unlocked
// snapshot blob copy and serializes any fence transition under flushMu so
// concurrent FlushOnce and snapshot pointer publications observe the fence atomically.
func (s *AsyncWALShipper) verifyNotFencedMirror(ctx context.Context) error {
	if s.fenced.Load() {
		return fmt.Errorf("%w: %w", ErrFenced, objstore.ErrPreconditionFailed)
	}
	epochKey := joinKey(s.prefix, clusterEpochRelKey)
	raw, _, err := s.drGWE.GetWithETag(ctx, epochKey)
	if err != nil {
		if errors.Is(err, objstore.ErrNotFound) {
			return nil
		}
		return fmt.Errorf("dr: check epoch manifest %q: %w", epochKey, err)
	}
	var loaded DREpochManifest
	if uerr := json.Unmarshal(raw, &loaded); uerr != nil {
		return fmt.Errorf("dr: decode epoch manifest %q: %w", epochKey, uerr)
	}
	if loaded.DRGeneration > s.drGeneration {
		s.flushMu.Lock()
		fencedErr := s.tripFence(fmt.Errorf("%w: %w: DR generation %d > local %d", ErrFenced, objstore.ErrPreconditionFailed, loaded.DRGeneration, s.drGeneration))
		s.flushMu.Unlock()
		return fencedErr
	}
	return nil
}

// publishMirrorPointer serializes the final range snapshot pointer CAS and
// remote DRGeneration check under flushMu alongside WAL publications and local
// fence transitions, while heavy immutable object blob copies stay unlocked.
func (s *AsyncWALShipper) publishMirrorPointer(ctx context.Context, key string, data []byte, expectedETag string) (string, error) {
	s.flushMu.Lock()
	defer s.flushMu.Unlock()
	if s.fenced.Load() {
		return "", fmt.Errorf("%w: %w", ErrFenced, objstore.ErrPreconditionFailed)
	}
	if err := s.verifyNotFencedLocked(ctx); err != nil {
		return "", err
	}
	etag, err := putConditional(ctx, s.drCond, key, data, expectedETag)
	if err != nil {
		if errors.Is(err, objstore.ErrPreconditionFailed) {
			return "", s.tripFence(fmt.Errorf("%w: snapshot pointer %q: %w", ErrFenced, key, err))
		}
		return "", err
	}
	return etag, nil
}

func (s *AsyncWALShipper) verifyNotFencedLocked(ctx context.Context) error {
	epochKey := joinKey(s.prefix, clusterEpochRelKey)
	raw, etag, err := s.drGWE.GetWithETag(ctx, epochKey)
	if err != nil {
		if errors.Is(err, objstore.ErrNotFound) {
			return nil
		}
		return fmt.Errorf("dr: check epoch manifest %q: %w", epochKey, err)
	}
	var loaded DREpochManifest
	if uerr := json.Unmarshal(raw, &loaded); uerr != nil {
		return fmt.Errorf("dr: decode epoch manifest %q: %w", epochKey, uerr)
	}
	if loaded.DRGeneration > s.drGeneration {
		return s.tripFence(fmt.Errorf("%w: %w: DR generation %d > local %d", ErrFenced, objstore.ErrPreconditionFailed, loaded.DRGeneration, s.drGeneration))
	}
	s.epochMan, s.epochETag = loaded, strings.TrimSpace(etag)
	return nil
}

func (s *AsyncWALShipper) persistEpochManifestLocked(ctx context.Context) error {
	s.epochMan.UpdatedAtUTC = s.world.Now().UTC()
	raw, err := json.Marshal(&s.epochMan)
	if err != nil {
		return err
	}
	key := joinKey(s.prefix, clusterEpochRelKey)
	newETag, err := putConditional(ctx, s.drCond, key, raw, s.epochETag)
	if err != nil {
		if errors.Is(err, objstore.ErrPreconditionFailed) {
			return s.tripFence(fmt.Errorf("%w: epoch manifest %q: %w", ErrFenced, key, err))
		}
		return fmt.Errorf("dr: persist epoch manifest %q: %w", key, err)
	}
	s.epochETag = newETag
	return nil
}

func (s *AsyncWALShipper) persistStagedRangeManifestLocked(ctx context.Context, st *rangeShipState, staged RangeDRManifest) error {
	staged.UpdatedAtUTC = s.world.Now().UTC()
	raw, err := json.Marshal(&staged)
	if err != nil {
		return err
	}
	key := rangeDRManifestKey(s.prefix, st.bounds.RangeID)
	newETag, err := putConditional(ctx, s.drCond, key, raw, st.manifestETag)
	if err != nil {
		if errors.Is(err, objstore.ErrPreconditionFailed) {
			return s.tripFence(fmt.Errorf("%w: range manifest %q: %w", ErrFenced, key, err))
		}
		return fmt.Errorf("dr: persist range manifest %q: %w", key, err)
	}
	st.manifest = staged
	st.manifestETag = newETag
	return nil
}

func putConditional(ctx context.Context, cond objstore.ConditionalBackend, key string, raw []byte, expectedETag string) (string, error) {
	if expectedETag == "" {
		etag, err := cond.PutIfAbsent(ctx, key, raw, "application/json")
		return strings.TrimSpace(etag), err
	}
	etag, err := cond.PutIfMatch(ctx, key, raw, "application/json", expectedETag)
	return strings.TrimSpace(etag), err
}

func (s *AsyncWALShipper) tripFence(err error) error {
	if s.fenced.CompareAndSwap(false, true) && s.onFenced != nil {
		s.onFenced(err)
	}
	return err
}

// fencedMirrorBackend wraps DRBackend for objstore.MirrorSnapshot so immutable
// snapshot blobs stream in parallel outside flushMu while pointer manifest
// updates serialize DRGeneration verification and CAS publication under flushMu.
type fencedMirrorBackend struct {
	inner            objstore.Backend
	pointerKey       string
	newETag          string
	publishPointerFn func(ctx context.Context, key string, data []byte) (string, error)
}

func (f *fencedMirrorBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	if key == f.pointerKey {
		etag, err := f.publishPointerFn(ctx, key, data)
		if err != nil {
			return err
		}
		f.newETag = etag
		return nil
	}
	return f.inner.Put(ctx, key, data, contentType)
}
func (f *fencedMirrorBackend) Get(ctx context.Context, key string) ([]byte, error) {
	return f.inner.Get(ctx, key)
}
func (f *fencedMirrorBackend) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	return f.inner.GetRange(ctx, key, off, n)
}
func (f *fencedMirrorBackend) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return f.inner.Stat(ctx, key)
}

func normalizePrefix(p string) string {
	return strings.Trim(strings.ReplaceAll(strings.TrimSpace(p), "\\", "/"), "/")
}

func joinKey(prefix, rel string) string {
	p, r := normalizePrefix(prefix), normalizePrefix(rel)
	if p == "" {
		return r
	}
	if r == "" {
		return p
	}
	return path.Join(p, r)
}

func rangeDRManifestKey(prefix, rangeID string) string {
	return joinKey(prefix, path.Join("wal", rangeID, "dr_manifest.json"))
}

func validateRangeID(id string) error {
	if id == "" || id == "." || id == ".." {
		return fmt.Errorf("%w: invalid range_id %q", ErrInvalidConfig, id)
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		ok := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
		if (i == 0 && !ok) || (!ok && c != '.' && c != '_' && c != '-') {
			return fmt.Errorf("%w: invalid range_id %q", ErrInvalidConfig, id)
		}
	}
	return nil
}

func validateActiveRanges(ranges []RangeBounds) error {
	if len(ranges) == 0 {
		return fmt.Errorf("%w: no active ranges in DR epoch manifest", ErrIncompleteFrontier)
	}
	seen := make(map[string]struct{}, len(ranges))
	for _, rb := range ranges {
		if err := validateRangeID(rb.RangeID); err != nil {
			return err
		}
		if _, dup := seen[rb.RangeID]; dup {
			return fmt.Errorf("%w: duplicate range_id %q in DR epoch manifest", ErrInvalidConfig, rb.RangeID)
		}
		seen[rb.RangeID] = struct{}{}
	}
	return nil
}

func entryTimeBounds(e WALEntry) (minTS, maxTS hlc.Timestamp, ok bool) {
	observe := func(ts hlc.Timestamp) {
		if ts.IsZero() {
			return
		}
		if !ok {
			minTS, maxTS, ok = ts, ts, true
			return
		}
		if ts.Less(minTS) {
			minTS = ts
		}
		if maxTS.Less(ts) {
			maxTS = ts
		}
	}
	observe(e.RecordTS)
	observe(e.CommitTS)
	if e.Intent != nil {
		observe(e.Intent.ProvisionalTS)
	}
	if e.TxnRecord != nil {
		observe(e.TxnRecord.CommitTS)
		observe(e.TxnRecord.ReadTS)
	}
	return minTS, maxTS, ok
}

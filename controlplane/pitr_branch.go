package controlplane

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
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	treedb "treedb.dev"
	"treedb.dev/engine/mvcc"
	"treedb.dev/objstore"

	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/txn"
)

const (
	pitrCatalogRelKey          = "meta/pitr_branch_catalog.json"
	pitrWALSchemaVersion       = 1
	defaultCloneConcurrency    = 8
	defaultPITRRetentionWindow = 24 * time.Hour
)

var (
	// ErrObjStoreRequired is returned fail-closed when PITR or zero-copy
	// CLONE DATABASE operations are invoked on a zero-S3 cluster.
	ErrObjStoreRequired = fmt.Errorf("%w: object store (--objstore) is required for PITR and zero-copy database branching", ErrInvalidArgument)

	// ErrCorruptArchivedWAL indicates a CRC32C or SHA-256 verification failure
	// while reading an archived WAL segment under <prefix>/wal/...
	ErrCorruptArchivedWAL = errors.New("controlplane: corrupt archived WAL segment")

	pitrCastagnoli = crc32.MakeTable(crc32.Castagnoli)
)

// PITRWALEntryKind identifies the record type inside an archived PITR WAL segment.
type PITRWALEntryKind uint8

const (
	WALEntryMVCCCommit PITRWALEntryKind = iota + 1
	WALEntryWriteIntent
	WALEntryTxnRecord
	WALEntryResolveIntent
)

// PITRWALEntry is one committed WAL record archived under <prefix>/wal/<RangeID>/...
type PITRWALEntry struct {
	Kind      PITRWALEntryKind `json:"kind"`
	Index     uint64           `json:"index"`
	RecordTS  hlc.Timestamp    `json:"record_ts"`
	CommitTS  hlc.Timestamp    `json:"commit_ts,omitempty"`
	TxnID     txn.TxnID        `json:"txn_id,omitempty"`
	Key       []byte           `json:"key,omitempty"`
	Value     []byte           `json:"value,omitempty"`
	Delete    bool             `json:"delete,omitempty"`
	State     txn.TxnState     `json:"state,omitempty"`
	Intent    *txn.WriteIntent `json:"intent,omitempty"`
	TxnRecord *txn.TxnRecord   `json:"txn_record,omitempty"`
}

// ArchivedWALSegment describes one immutable archived WAL segment stored
// strictly under <prefix>/wal/<RangeID>/... (GC-safe with GarbageCollectRemote).
type ArchivedWALSegment struct {
	Database    string        `json:"database"`
	RangeID     string        `json:"range_id"`
	Epoch       uint64        `json:"epoch"`
	FirstIndex  uint64        `json:"first_index"`
	LastIndex   uint64        `json:"last_index"`
	MinHLC      hlc.Timestamp `json:"min_hlc"`
	MaxHLC      hlc.Timestamp `json:"max_hlc"`
	ObjectKey   string        `json:"object_key"`
	Bytes       int64         `json:"bytes"`
	CRC32C      uint32        `json:"crc32c"`
	SHA256      string        `json:"sha256"`
	RecordCount int           `json:"record_count"`
}

type archivedWALPayload struct {
	SchemaVersion int            `json:"schema_version"`
	Database      string         `json:"database"`
	RangeID       string         `json:"range_id"`
	Epoch         uint64         `json:"epoch"`
	FirstIndex    uint64         `json:"first_index"`
	LastIndex     uint64         `json:"last_index"`
	MinHLC        hlc.Timestamp  `json:"min_hlc"`
	MaxHLC        hlc.Timestamp  `json:"max_hlc"`
	Entries       []PITRWALEntry `json:"entries"`
}

// BranchRangeDescriptor records a range's live manifest pointer and key bounds.
type BranchRangeDescriptor struct {
	RangeID     string        `json:"range_id"`
	StartKey    []byte        `json:"start_key,omitempty"`
	EndKey      []byte        `json:"end_key,omitempty"`
	Epoch       uint64        `json:"epoch"`
	ManifestKey string        `json:"manifest_key"`
	SnapshotID  string        `json:"snapshot_id"`
	SnapshotHLC hlc.Timestamp `json:"snapshot_hlc"`
}

// DatabaseBranch records a database or zero-copy clone branch in the catalog.
type DatabaseBranch struct {
	Name        string                           `json:"name"`
	ParentDB    string                           `json:"parent_db,omitempty"`
	ClonedAtHLC hlc.Timestamp                    `json:"cloned_at_hlc,omitempty"`
	CreatedAt   time.Time                        `json:"created_at"`
	Ranges      map[string]BranchRangeDescriptor `json:"ranges"`
}

// PITRSnapshotRecord records one published range snapshot for PITR and GC retention.
type PITRSnapshotRecord struct {
	Database    string                     `json:"database"`
	RangeID     string                     `json:"range_id"`
	StartKey    []byte                     `json:"start_key,omitempty"`
	EndKey      []byte                     `json:"end_key,omitempty"`
	Epoch       uint64                     `json:"epoch"`
	SnapshotID  string                     `json:"snapshot_id"`
	SnapshotHLC hlc.Timestamp              `json:"snapshot_hlc"`
	CreatedAt   time.Time                  `json:"created_at"`
	Manifest    *objstore.SnapshotManifest `json:"manifest"`
}

type pitrBranchCatalog struct {
	Version     uint64                                `json:"version"`
	Branches    map[string]*DatabaseBranch            `json:"branches"`
	Snapshots   []PITRSnapshotRecord                  `json:"snapshots"`
	WALSegments []ArchivedWALSegment                  `json:"wal_segments"`
	Manifests   map[string]*objstore.SnapshotManifest `json:"manifests"`
}

type PITRBranchConfig struct {
	Backend          objstore.Backend
	Prefix           string
	CloneConcurrency int
	World            *dst.World
	// LazyLoad defers initial catalog loading until first use so OLTP node
	// startup never blocks or fails on transient object-store catalog reads.
	LazyLoad bool
	// RefreshOnClone reloads the latest persisted catalog & ETag from Backend
	// before resolving CloneDatabaseZeroCopy and retries on ETag conflicts.
	RefreshOnClone bool
}

type PublishRangeSnapshotRequest struct {
	Database     string
	RangeID      string
	StartKey     []byte
	EndKey       []byte
	Epoch        uint64
	DB           *treedb.DB
	LocalDir     string
	PrevManifest *objstore.SnapshotManifest
	SnapshotHLC  hlc.Timestamp
}

type PublishRangeSnapshotResult struct {
	Manifest    *objstore.SnapshotManifest
	ManifestKey string
	SnapshotHLC hlc.Timestamp
}

type ArchiveWALSegmentRequest struct {
	Database   string
	RangeID    string
	Epoch      uint64
	FirstIndex uint64
	LastIndex  uint64
	Entries    []PITRWALEntry
}

type RestoreAsOfRequest struct {
	Database   string
	TargetHLC  hlc.Timestamp
	RestoreDir string
}

type RestoredRangeInfo struct {
	RangeID         string
	StartKey        []byte
	EndKey          []byte
	LocalDir        string
	BaseSnapshotID  string
	WALSegmentsUsed int
	EntriesApplied  int
}

type RestoreAsOfResult struct {
	Database             string
	TargetHLC            hlc.Timestamp
	Ranges               map[string]RestoredRangeInfo
	WALSegmentsReplayed  int
	IntentsStripped      int
	IntentsRolledForward int
	Duration             time.Duration
}

type CloneDatabaseRequest struct {
	SourceDB string
	TargetDB string
	AsOfHLC  hlc.Timestamp
}

type CloneDatabaseResult struct {
	SourceDB              string
	TargetDB              string
	ClonedAtHLC           hlc.Timestamp
	RangesCloned          int
	DataBlobBytesUploaded int64
	ManifestBytesUploaded int64
	Duration              time.Duration
	Ranges                map[string]BranchRangeDescriptor
}

type MultiRootGCOptions struct {
	PITRRetention       time.Duration
	KeepRecentSnapshots int
	PinnedSnapshotIDs   []string
	MinObjectAge        time.Duration
	DryRun              bool
	Now                 time.Time
}

type MultiRootGCStats struct {
	LiveBranches               int
	SnapshotsProtected         int
	ObjectsProtected           int
	ObjectsScanned             int
	ExpiredSnapshotsDeleted    int
	UnreferencedObjectsDeleted int
	BytesReclaimed             int64
}

// PITRBranchManager coordinates opt-in S3/R2 WAL archiving, transactionally
// atomic Point-In-Time Recovery, <1s zero-copy CLONE DATABASE branching, and
// multi-root GC protection across all live branches and PITR windows.
type PITRBranchManager struct {
	backend          objstore.Backend
	prefix           string
	cloneConcurrency int
	world            *dst.World
	lazyLoad         bool
	refreshOnClone   bool

	mu             dst.Mutex
	opCond         *dst.Cond
	activeStageOps int
	gcActive       bool
	inFlightPins   map[string]int
	catalogLoaded  bool
	catalogGen     uint64
	catalogETag    string
	catalog        pitrBranchCatalog
}

// NewPITRBranchManager constructs a PITRBranchManager, failing closed with
// ErrObjStoreRequired when cfg.Backend is nil, and failing closed if a
// persisted catalog exists but cannot be read or decoded (unless cfg.LazyLoad
// defers catalog hydration to first clone/reload).
func NewPITRBranchManager(cfg PITRBranchConfig) (*PITRBranchManager, error) {
	if cfg.Backend == nil {
		return nil, ErrObjStoreRequired
	}
	conc := cfg.CloneConcurrency
	if conc <= 0 {
		conc = defaultCloneConcurrency
	}
	m := &PITRBranchManager{
		backend:          cfg.Backend,
		prefix:           strings.Trim(strings.ReplaceAll(strings.TrimSpace(cfg.Prefix), "\\", "/"), "/"),
		cloneConcurrency: conc,
		world:            dst.Or(cfg.World),
		lazyLoad:         cfg.LazyLoad,
		refreshOnClone:   cfg.RefreshOnClone,
		inFlightPins:     make(map[string]int),
		catalog: pitrBranchCatalog{
			Branches:  make(map[string]*DatabaseBranch),
			Manifests: make(map[string]*objstore.SnapshotManifest),
		},
	}
	m.opCond = dst.NewCond(&m.mu)
	if cfg.LazyLoad {
		return m, nil
	}
	if err := m.ReloadCatalog(context.Background()); err != nil {
		return nil, err
	}
	return m, nil
}

// ReloadCatalog fetches the latest persisted catalog and ETag from Backend
// without holding m.mu across network I/O, refusing to overwrite a newer local
// commit or reload that landed while the GET was in flight.
func (m *PITRBranchManager) ReloadCatalog(ctx context.Context) error {
	if m == nil || m.backend == nil {
		return ErrObjStoreRequired
	}
	if ctx == nil {
		ctx = context.Background()
	}
	m.mu.Lock()
	startGen := m.catalogGen
	m.mu.Unlock()

	catKey := m.joinKey(pitrCatalogRelKey)
	var (
		raw  []byte
		etag string
		err  error
	)
	if gwe, ok := m.backend.(objstore.GetWithETagBackend); ok {
		raw, etag, err = gwe.GetWithETag(ctx, catKey)
	} else {
		raw, err = m.backend.Get(ctx, catKey)
	}
	if err != nil {
		if !errors.Is(err, objstore.ErrNotFound) {
			return fmt.Errorf("controlplane: load pitr catalog %q: %w", catKey, err)
		}
		m.mu.Lock()
		if m.catalogGen == startGen {
			m.catalog = pitrBranchCatalog{
				Branches:  make(map[string]*DatabaseBranch),
				Manifests: make(map[string]*objstore.SnapshotManifest),
			}
			m.catalogETag = ""
			m.catalogLoaded = true
			m.catalogGen++
		}
		m.mu.Unlock()
		return nil
	}
	if len(raw) == 0 {
		return fmt.Errorf("%w: empty pitr catalog %q", ErrInvalidArgument, catKey)
	}
	var loaded pitrBranchCatalog
	if uerr := json.Unmarshal(raw, &loaded); uerr != nil {
		return fmt.Errorf("controlplane: decode pitr catalog %q: %w", catKey, uerr)
	}
	if loaded.Branches == nil {
		loaded.Branches = make(map[string]*DatabaseBranch)
	}
	if loaded.Manifests == nil {
		loaded.Manifests = make(map[string]*objstore.SnapshotManifest)
	}
	m.mu.Lock()
	if (m.catalogGen == startGen && (!m.catalogLoaded || loaded.Version >= m.catalog.Version)) ||
		(m.catalogLoaded && loaded.Version > m.catalog.Version) {
		m.catalog = loaded
		m.catalogETag = strings.TrimSpace(etag)
		m.catalogLoaded = true
		m.catalogGen++
	}
	m.mu.Unlock()
	return nil
}

func (m *PITRBranchManager) ensureCatalogLoaded(ctx context.Context) error {
	m.mu.Lock()
	loaded := m.catalogLoaded
	m.mu.Unlock()
	if loaded {
		return nil
	}
	return m.ReloadCatalog(ctx)
}

func (m *PITRBranchManager) enterStageOp() {
	m.mu.Lock()
	for m.gcActive {
		m.opCond.Wait()
	}
	m.activeStageOps++
	m.mu.Unlock()
}

func (m *PITRBranchManager) leaveStageOp() {
	m.mu.Lock()
	m.activeStageOps--
	if m.activeStageOps == 0 {
		m.opCond.Broadcast()
	}
	m.mu.Unlock()
}

func (m *PITRBranchManager) enterGC() {
	m.mu.Lock()
	for m.gcActive || m.activeStageOps > 0 {
		m.opCond.Wait()
	}
	m.gcActive = true
	m.mu.Unlock()
}

func (m *PITRBranchManager) leaveGC() {
	m.mu.Lock()
	m.gcActive = false
	m.opCond.Broadcast()
	m.mu.Unlock()
}

func (m *PITRBranchManager) pinInFlightLocked(snapIDs []string) {
	for _, id := range snapIDs {
		if id != "" {
			m.inFlightPins[id]++
		}
	}
}

func (m *PITRBranchManager) unpinInFlight(snapIDs []string) {
	m.mu.Lock()
	for _, id := range snapIDs {
		if id == "" {
			continue
		}
		if cur := m.inFlightPins[id]; cur <= 1 {
			delete(m.inFlightPins, id)
		} else {
			m.inFlightPins[id] = cur - 1
		}
	}
	m.mu.Unlock()
}

func (m *PITRBranchManager) joinKey(rel string) string {
	r := strings.Trim(strings.ReplaceAll(strings.TrimSpace(rel), "\\", "/"), "/")
	if m.prefix == "" {
		return r
	}
	if r == "" {
		return m.prefix
	}
	return path.Join(m.prefix, r)
}

func branchManifestRelKey(dbName, rangeID string) string {
	return path.Join("branches", dbName, "ranges", rangeID, objstore.DefaultManifestFileName)
}

func (m *PITRBranchManager) persistCatalogLocked(ctx context.Context) error {
	prevVer := m.catalog.Version
	m.catalog.Version = prevVer + 1
	raw, err := json.Marshal(&m.catalog)
	if err != nil {
		m.catalog.Version = prevVer
		return fmt.Errorf("controlplane: marshal pitr catalog: %w", err)
	}
	catKey := m.joinKey(pitrCatalogRelKey)
	cond, okCond := m.backend.(objstore.ConditionalBackend)
	_, okGWE := m.backend.(objstore.GetWithETagBackend)
	if okCond && okGWE {
		var (
			newETag string
			perr    error
		)
		if m.catalogETag == "" {
			newETag, perr = cond.PutIfAbsent(ctx, catKey, raw, "application/json")
		} else {
			newETag, perr = cond.PutIfMatch(ctx, catKey, raw, "application/json", m.catalogETag)
		}
		if perr != nil {
			m.catalog.Version = prevVer
			if errors.Is(perr, objstore.ErrPreconditionFailed) {
				return fmt.Errorf("%w: pitr catalog %q: %w", ErrConflict, catKey, perr)
			}
			return fmt.Errorf("controlplane: persist pitr catalog %q: %w", catKey, perr)
		}
		m.catalogETag = strings.TrimSpace(newETag)
		m.catalogLoaded = true
		m.catalogGen++
		return nil
	}
	if err := m.backend.Put(ctx, catKey, raw, "application/json"); err != nil {
		m.catalog.Version = prevVer
		return err
	}
	m.catalogLoaded = true
	m.catalogGen++
	return nil
}

// PublishRangeSnapshot stages an incremental snapshot into shared
// <prefix>/objects/<sha256> and publishes the branch's pointer manifest at
// <prefix>/branches/<Database>/ranges/<RangeID>/manifest.json.
func (m *PITRBranchManager) PublishRangeSnapshot(ctx context.Context, req PublishRangeSnapshotRequest) (*PublishRangeSnapshotResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if m == nil || m.backend == nil {
		return nil, ErrObjStoreRequired
	}
	if err := validateSafeID("database", req.Database); err != nil {
		return nil, err
	}
	if err := validateSafeID("range_id", req.RangeID); err != nil {
		return nil, err
	}
	if req.DB == nil || strings.TrimSpace(req.LocalDir) == "" || req.SnapshotHLC.IsZero() {
		return nil, fmt.Errorf("%w: DB, LocalDir, and non-zero SnapshotHLC are required", ErrInvalidArgument)
	}

	snapID := fmt.Sprintf("snap-%s-%s-e%d-t%d-%d",
		req.Database, req.RangeID, req.Epoch, req.SnapshotHLC.WallTime, req.SnapshotHLC.Logical)

	// Hold the shared staging barrier across StageIncrementalSnapshot -> catalog
	// registration so concurrent MultiRootGC (even with MinObjectAge=0) can never
	// list or sweep freshly uploaded objects before they are registered in catalog.
	m.enterStageOp()
	defer m.leaveStageOp()

	if err := m.ensureCatalogLoaded(ctx); err != nil {
		return nil, err
	}

	manifest, err := objstore.StageIncrementalSnapshot(ctx, req.DB, req.LocalDir, m.backend, m.prefix, req.PrevManifest, objstore.PublishOptions{
		SnapshotID:     snapID,
		PartitionID:    req.RangeID,
		ConsensusEpoch: req.Epoch,
	})
	if err != nil {
		return nil, fmt.Errorf("controlplane: stage snapshot %s/%s: %w", req.Database, req.RangeID, err)
	}

	manifestRel := branchManifestRelKey(req.Database, req.RangeID)
	manifestRaw, err := json.Marshal(manifest)
	if err != nil {
		return nil, fmt.Errorf("controlplane: marshal range manifest: %w", err)
	}
	snapManifestRel := path.Join("snapshots", manifest.SnapshotID, objstore.DefaultManifestFileName)
	if err := m.backend.Put(ctx, m.joinKey(snapManifestRel), manifestRaw, "application/json"); err != nil {
		return nil, fmt.Errorf("controlplane: put snapshot manifest %q: %w", snapManifestRel, err)
	}
	if err := m.backend.Put(ctx, m.joinKey(manifestRel), manifestRaw, "application/json"); err != nil {
		return nil, fmt.Errorf("controlplane: put range manifest %q: %w", manifestRel, err)
	}

	now := m.world.Now().UTC()
	m.mu.Lock()
	defer m.mu.Unlock()
	br, ok := m.catalog.Branches[req.Database]
	if !ok {
		br = &DatabaseBranch{Name: req.Database, CreatedAt: now, Ranges: make(map[string]BranchRangeDescriptor)}
		m.catalog.Branches[req.Database] = br
	}
	br.Ranges[req.RangeID] = BranchRangeDescriptor{
		RangeID: req.RangeID, StartKey: bytes.Clone(req.StartKey), EndKey: bytes.Clone(req.EndKey),
		Epoch: req.Epoch, ManifestKey: manifestRel, SnapshotID: manifest.SnapshotID, SnapshotHLC: req.SnapshotHLC,
	}
	manifestCopy := cloneObjManifest(manifest)
	m.catalog.Manifests[manifest.SnapshotID] = manifestCopy
	m.catalog.Snapshots = append(m.catalog.Snapshots, PITRSnapshotRecord{
		Database: req.Database, RangeID: req.RangeID, StartKey: bytes.Clone(req.StartKey), EndKey: bytes.Clone(req.EndKey),
		Epoch: req.Epoch, SnapshotID: manifest.SnapshotID, SnapshotHLC: req.SnapshotHLC, CreatedAt: now, Manifest: manifestCopy,
	})
	if err := m.persistCatalogLocked(ctx); err != nil {
		return nil, err
	}
	return &PublishRangeSnapshotResult{Manifest: manifestCopy, ManifestKey: manifestRel, SnapshotHLC: req.SnapshotHLC}, nil
}

// ArchiveWALSegment archives a sealed WAL segment strictly under
// <prefix>/wal/<RangeID>/... with HLC timestamp coverage metadata and
// Castagnoli CRC32C + SHA-256 checksums.
func (m *PITRBranchManager) ArchiveWALSegment(ctx context.Context, req ArchiveWALSegmentRequest) (ArchivedWALSegment, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return ArchivedWALSegment{}, err
	}
	if m == nil || m.backend == nil {
		return ArchivedWALSegment{}, ErrObjStoreRequired
	}
	if err := validateSafeID("database", req.Database); err != nil {
		return ArchivedWALSegment{}, err
	}
	if err := validateSafeID("range_id", req.RangeID); err != nil {
		return ArchivedWALSegment{}, err
	}
	if req.Epoch == 0 || req.FirstIndex == 0 || req.LastIndex < req.FirstIndex || len(req.Entries) == 0 {
		return ArchivedWALSegment{}, fmt.Errorf("%w: invalid WAL segment bounds or empty entries", ErrInvalidArgument)
	}
	if err := m.ensureCatalogLoaded(ctx); err != nil {
		return ArchivedWALSegment{}, err
	}

	var minHLC, maxHLC hlc.Timestamp
	hasAnyTS := false
	for i, e := range req.Entries {
		eMin, eMax, ok := entryTimeBounds(e)
		if !ok {
			return ArchivedWALSegment{}, fmt.Errorf("%w: entry %d missing HLC timestamp", ErrInvalidArgument, i)
		}
		if !hasAnyTS {
			minHLC, maxHLC, hasAnyTS = eMin, eMax, true
			continue
		}
		if eMin.Less(minHLC) {
			minHLC = eMin
		}
		if maxHLC.Less(eMax) {
			maxHLC = eMax
		}
	}

	raw, err := json.Marshal(archivedWALPayload{
		SchemaVersion: pitrWALSchemaVersion, Database: req.Database, RangeID: req.RangeID,
		Epoch: req.Epoch, FirstIndex: req.FirstIndex, LastIndex: req.LastIndex,
		MinHLC: minHLC, MaxHLC: maxHLC, Entries: req.Entries,
	})
	if err != nil {
		return ArchivedWALSegment{}, fmt.Errorf("controlplane: marshal archived WAL: %w", err)
	}
	sumCRC := crc32.Checksum(raw, pitrCastagnoli)
	sumSHA := sha256.Sum256(raw)
	shaHex := hex.EncodeToString(sumSHA[:])

	relKey := path.Join("wal", req.RangeID, fmt.Sprintf("e%020d", req.Epoch),
		fmt.Sprintf("i%020d-%020d-%s.pitrwal", req.FirstIndex, req.LastIndex, shaHex[:12]))
	fullKey := m.joinKey(relKey)
	if cond, ok := m.backend.(objstore.ConditionalBackend); ok {
		if _, err := cond.PutIfAbsent(ctx, fullKey, raw, "application/json"); err != nil && !errors.Is(err, objstore.ErrPreconditionFailed) {
			return ArchivedWALSegment{}, fmt.Errorf("controlplane: archive WAL %q: %w", fullKey, err)
		}
	} else if err := m.backend.Put(ctx, fullKey, raw, "application/json"); err != nil {
		return ArchivedWALSegment{}, fmt.Errorf("controlplane: archive WAL %q: %w", fullKey, err)
	}

	seg := ArchivedWALSegment{
		Database: req.Database, RangeID: req.RangeID, Epoch: req.Epoch,
		FirstIndex: req.FirstIndex, LastIndex: req.LastIndex, MinHLC: minHLC, MaxHLC: maxHLC,
		ObjectKey: fullKey, Bytes: int64(len(raw)), CRC32C: sumCRC, SHA256: shaHex, RecordCount: len(req.Entries),
	}
	m.mu.Lock()
	m.catalog.WALSegments = append(m.catalog.WALSegments, seg)
	err = m.persistCatalogLocked(ctx)
	m.mu.Unlock()
	if err != nil {
		return ArchivedWALSegment{}, err
	}
	return seg, nil
}

// entryTimeBounds returns the min and max non-zero HLC timestamps present on e
// (considering RecordTS, CommitTS, Intent.ProvisionalTS, TxnRecord.CommitTS,
// and TxnRecord.ReadTS) so archived WAL segment MinHLC/MaxHLC coverage never
// skips a segment whose CommitTS <= TargetHLC < RecordTS.
func entryTimeBounds(e PITRWALEntry) (minTS, maxTS hlc.Timestamp, ok bool) {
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

// RestoreAsOf aliases RestoreDatabaseAsOf.
func (m *PITRBranchManager) RestoreAsOf(ctx context.Context, req RestoreAsOfRequest) (*RestoreAsOfResult, error) {
	return m.RestoreDatabaseAsOf(ctx, req)
}

type pitrIntentKey struct {
	txnID txn.TxnID
	key   string
}

type pitrRangeWork struct {
	rangeID     string
	desc        BranchRangeDescriptor
	baseSnap    *PITRSnapshotRecord
	localDir    string
	db          *treedb.DB
	mvccStore   *mvcc.Store
	intents     map[pitrIntentKey]txn.WriteIntent
	walSegsUsed int
	entries     int
}

// RestoreDatabaseAsOf restores a 100% transactionally consistent cut at
// req.TargetHLC: hydrates latest snapshot <= TargetHLC per range, replays
// archived <prefix>/wal/<RangeID>/... segments <= TargetHLC, rolls forward
// COMMITTED / complete-STAGING intents <= TargetHLC in chronological order,
// and strips all uncommitted WriteIntents across every shard.
func (m *PITRBranchManager) RestoreDatabaseAsOf(ctx context.Context, req RestoreAsOfRequest) (*RestoreAsOfResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if m == nil || m.backend == nil {
		return nil, ErrObjStoreRequired
	}
	if err := validateSafeID("database", req.Database); err != nil {
		return nil, err
	}
	if req.TargetHLC.IsZero() || strings.TrimSpace(req.RestoreDir) == "" {
		return nil, fmt.Errorf("%w: non-zero TargetHLC and RestoreDir are required", ErrInvalidArgument)
	}
	targetMVCC, err := req.TargetHLC.ToMVCCUint64()
	if err != nil {
		return nil, fmt.Errorf("%w: invalid TargetHLC: %v", ErrInvalidArgument, err)
	}
	startTime := m.world.Now()

	if err := m.ensureCatalogLoaded(ctx); err != nil {
		return nil, err
	}
	rangeIDs, rangeDescMap, baseSnaps, walByRange, err := m.snapshotRestorePlan(req.Database, req.TargetHLC)
	if err != nil {
		return nil, err
	}

	works := make(map[string]*pitrRangeWork, len(rangeIDs))
	defer func() {
		for _, rw := range works {
			if rw != nil && rw.db != nil {
				_ = rw.db.Close()
			}
		}
	}()
	if err := os.MkdirAll(req.RestoreDir, 0o755); err != nil {
		return nil, fmt.Errorf("controlplane: mkdir restore dir: %w", err)
	}

	globalTxnRecs := make(map[txn.TxnID]txn.TxnRecord)
	totalWALSegs := 0
	for _, rid := range rangeIDs {
		rDir := filepath.Join(req.RestoreDir, rid)
		if err := os.MkdirAll(rDir, 0o755); err != nil {
			return nil, fmt.Errorf("controlplane: mkdir restored range %q: %w", rid, err)
		}
		db, err := treedb.Open(treedb.OptionsFor(treedb.ProfileDurable, rDir))
		if err != nil {
			return nil, fmt.Errorf("controlplane: open restored range %q: %w", rid, err)
		}
		rw := &pitrRangeWork{
			rangeID: rid, desc: rangeDescMap[rid], baseSnap: baseSnaps[rid],
			localDir: rDir, db: db, mvccStore: mvcc.New(db),
			intents: make(map[pitrIntentKey]txn.WriteIntent),
		}
		works[rid] = rw

		if rw.baseSnap != nil && rw.baseSnap.Manifest != nil {
			if err := m.copyBaseSnapshotUpTo(ctx, rw.baseSnap.Manifest, targetMVCC, req.TargetHLC, rw.mvccStore, rw.intents, globalTxnRecs); err != nil {
				return nil, fmt.Errorf("controlplane: restore base snapshot for %s: %w", rid, err)
			}
		}
		used, err := m.replayArchivedWALs(ctx, rw, walByRange[rid], req.TargetHLC, globalTxnRecs)
		if err != nil {
			return nil, err
		}
		rw.walSegsUsed = used
		totalWALSegs += used
	}

	stripped, rolledForward, err := resolveGlobalPITRIntents(rangeIDs, works, globalTxnRecs, req.TargetHLC)
	if err != nil {
		return nil, err
	}

	restored := make(map[string]RestoredRangeInfo, len(rangeIDs))
	for _, rid := range rangeIDs {
		rw := works[rid]
		if err := rw.db.Close(); err != nil {
			return nil, fmt.Errorf("controlplane: close restored range %q: %w", rid, err)
		}
		rw.db = nil
		baseID := ""
		if rw.baseSnap != nil {
			baseID = rw.baseSnap.SnapshotID
		}
		restored[rid] = RestoredRangeInfo{
			RangeID: rid, StartKey: bytes.Clone(rw.desc.StartKey), EndKey: bytes.Clone(rw.desc.EndKey),
			LocalDir: rw.localDir, BaseSnapshotID: baseID, WALSegmentsUsed: rw.walSegsUsed, EntriesApplied: rw.entries,
		}
	}
	return &RestoreAsOfResult{
		Database: req.Database, TargetHLC: req.TargetHLC, Ranges: restored,
		WALSegmentsReplayed: totalWALSegs, IntentsStripped: stripped,
		IntentsRolledForward: rolledForward, Duration: m.world.Now().Sub(startTime),
	}, nil
}

func (m *PITRBranchManager) snapshotRestorePlan(dbName string, targetHLC hlc.Timestamp) (
	[]string, map[string]BranchRangeDescriptor, map[string]*PITRSnapshotRecord, map[string][]ArchivedWALSegment, error,
) {
	m.mu.Lock()
	defer m.mu.Unlock()
	br, ok := m.catalog.Branches[dbName]
	if !ok {
		return nil, nil, nil, nil, fmt.Errorf("%w: database %q", ErrNotFound, dbName)
	}
	rangeIDs := make([]string, 0, len(br.Ranges))
	rangeDescMap := make(map[string]BranchRangeDescriptor, len(br.Ranges))
	for rid, rd := range br.Ranges {
		rangeIDs = append(rangeIDs, rid)
		rangeDescMap[rid] = rd
	}
	sort.Strings(rangeIDs)

	baseSnaps := make(map[string]*PITRSnapshotRecord, len(rangeIDs))
	for _, s := range m.catalog.Snapshots {
		if s.Database != dbName || targetHLC.Less(s.SnapshotHLC) {
			continue
		}
		if prev := baseSnaps[s.RangeID]; prev == nil || prev.SnapshotHLC.Less(s.SnapshotHLC) {
			cp := s
			cp.Manifest = cloneObjManifest(s.Manifest)
			baseSnaps[s.RangeID] = &cp
		}
	}
	walByRange := make(map[string][]ArchivedWALSegment, len(rangeIDs))
	for _, seg := range m.catalog.WALSegments {
		if seg.Database == dbName && !targetHLC.Less(seg.MinHLC) {
			walByRange[seg.RangeID] = append(walByRange[seg.RangeID], seg)
		}
	}
	return rangeIDs, rangeDescMap, baseSnaps, walByRange, nil
}

func (m *PITRBranchManager) replayArchivedWALs(
	ctx context.Context,
	rw *pitrRangeWork,
	segs []ArchivedWALSegment,
	targetHLC hlc.Timestamp,
	globalTxnRecs map[txn.TxnID]txn.TxnRecord,
) (int, error) {
	sort.Slice(segs, func(i, j int) bool {
		if segs[i].Epoch != segs[j].Epoch {
			return segs[i].Epoch < segs[j].Epoch
		}
		if segs[i].FirstIndex != segs[j].FirstIndex {
			return segs[i].FirstIndex < segs[j].FirstIndex
		}
		if segs[i].LastIndex != segs[j].LastIndex {
			return segs[i].LastIndex < segs[j].LastIndex
		}
		return segs[i].ObjectKey < segs[j].ObjectKey
	})
	type walEntryKey struct {
		epoch uint64
		index uint64
	}
	seenEntries := make(map[walEntryKey]struct{})
	for _, seg := range segs {
		payload, err := m.loadAndVerifyWALSegment(ctx, seg)
		if err != nil {
			return 0, err
		}
		for _, e := range payload.Entries {
			if e.Index > 0 {
				ek := walEntryKey{epoch: seg.Epoch, index: e.Index}
				if _, dup := seenEntries[ek]; dup {
					continue
				}
				seenEntries[ek] = struct{}{}
			}
			switch e.Kind {
			case WALEntryMVCCCommit:
				if e.CommitTS.IsZero() || targetHLC.Less(e.CommitTS) {
					continue
				}
				cmvcc, cerr := e.CommitTS.ToMVCCUint64()
				if cerr != nil {
					return 0, cerr
				}
				if err := rw.mvccStore.CommitAt(cmvcc, []mvcc.Mutation{{Key: e.Key, Value: e.Value, Delete: e.Delete}}, mvcc.CommitRelaxed); err != nil {
					return 0, err
				}
				if !e.TxnID.IsZero() {
					delete(rw.intents, pitrIntentKey{txnID: e.TxnID, key: string(e.Key)})
				}
				rw.entries++
			case WALEntryWriteIntent:
				if e.Intent == nil || targetHLC.Less(e.RecordTS) || targetHLC.Less(e.Intent.ProvisionalTS) {
					continue
				}
				rw.intents[pitrIntentKey{txnID: e.Intent.TxnID, key: string(e.Intent.Key)}] = e.Intent.Clone()
				rw.entries++
			case WALEntryTxnRecord:
				if e.TxnRecord == nil {
					continue
				}
				if !txnRecordVisibleAtCut(e.TxnRecord, e.RecordTS, targetHLC) {
					continue
				}
				mergeObservedTxnRecord(globalTxnRecs, e.TxnRecord.Clone())
				rw.entries++
			case WALEntryResolveIntent:
				if targetHLC.Less(e.RecordTS) && (e.CommitTS.IsZero() || targetHLC.Less(e.CommitTS)) {
					continue
				}
				ik := pitrIntentKey{txnID: e.TxnID, key: string(e.Key)}
				if e.State == txn.TxnCommitted && !e.CommitTS.IsZero() && e.CommitTS.LessEq(targetHLC) {
					if in, ok := rw.intents[ik]; ok {
						cmvcc, cerr := e.CommitTS.ToMVCCUint64()
						if cerr != nil {
							return 0, cerr
						}
						if err := rw.mvccStore.CommitAt(cmvcc, []mvcc.Mutation{{Key: in.Key, Value: in.Value, Delete: in.Op == txn.IntentDelete}}, mvcc.CommitRelaxed); err != nil {
							return 0, err
						}
						delete(rw.intents, ik)
					}
				} else if e.State == txn.TxnAborted && !targetHLC.Less(e.RecordTS) {
					delete(rw.intents, ik)
				}
				rw.entries++
			}
		}
	}
	return len(segs), nil
}

func txnRecordVisibleAtCut(rec *txn.TxnRecord, recordTS, targetHLC hlc.Timestamp) bool {
	if rec == nil {
		return false
	}
	switch rec.State {
	case txn.TxnCommitted:
		// A COMMITTED record is visible at targetHLC iff its CommitTS <= targetHLC
		// (even if the asynchronous finalization log entry carried RecordTS > targetHLC).
		if !rec.CommitTS.IsZero() {
			return rec.CommitTS.LessEq(targetHLC)
		}
		return !recordTS.IsZero() && recordTS.LessEq(targetHLC)
	case txn.TxnStaging:
		if !rec.CommitTS.IsZero() && rec.CommitTS.LessEq(targetHLC) {
			return true
		}
		return !recordTS.IsZero() && recordTS.LessEq(targetHLC)
	default:
		return !recordTS.IsZero() && recordTS.LessEq(targetHLC)
	}
}

func resolveGlobalPITRIntents(
	rangeIDs []string,
	works map[string]*pitrRangeWork,
	globalTxnRecs map[txn.TxnID]txn.TxnRecord,
	targetHLC hlc.Timestamp,
) (stripped, rolledForward int, err error) {
	type item struct {
		rw     *pitrRangeWork
		intent txn.WriteIntent
	}
	intentsByTxn := make(map[txn.TxnID][]item)
	for _, rid := range rangeIDs {
		rw := works[rid]
		ikList := slices.SortedFunc(maps.Keys(rw.intents), func(a, b pitrIntentKey) int {
			if cmp := a.txnID.Compare(b.txnID); cmp != 0 {
				return cmp
			}
			return strings.Compare(a.key, b.key)
		})
		for _, ik := range ikList {
			in := rw.intents[ik]
			intentsByTxn[in.TxnID] = append(intentsByTxn[in.TxnID], item{rw: rw, intent: in})
		}
	}
	findRange := func(k []byte) *pitrRangeWork {
		for _, rid := range rangeIDs {
			rw := works[rid]
			if bytes.Compare(k, rw.desc.StartKey) >= 0 && (len(rw.desc.EndKey) == 0 || bytes.Compare(k, rw.desc.EndKey) < 0) {
				return rw
			}
		}
		return nil
	}

	type rollForward struct {
		txID     txn.TxnID
		commitTS hlc.Timestamp
		items    []item
	}
	var toCommit []rollForward
	sortedTxIDs := slices.SortedFunc(maps.Keys(intentsByTxn), func(a, b txn.TxnID) int {
		return a.Compare(b)
	})
	for _, txID := range sortedTxIDs {
		items := intentsByTxn[txID]
		rec, ok := globalTxnRecs[txID]
		committed := false
		if ok && !rec.CommitTS.IsZero() && rec.CommitTS.LessEq(targetHLC) {
			if rec.State == txn.TxnCommitted {
				committed = true
			} else if rec.State == txn.TxnStaging && len(rec.Participants) > 0 {
				cmvcc, cerr := rec.CommitTS.ToMVCCUint64()
				committed = cerr == nil
				for _, pk := range rec.Participants {
					if !committed {
						break
					}
					rw := findRange(pk)
					if rw == nil {
						committed = false
						break
					}
					if in, found := rw.intents[pitrIntentKey{txnID: txID, key: string(pk)}]; found && in.ProvisionalTS.LessEq(rec.CommitTS) {
						continue
					}
					ev, gerr := rw.mvccStore.GetAt(pk, cmvcc)
					if gerr != nil || ev.State == mvcc.Absent || ev.Timestamp != cmvcc {
						committed = false
					}
				}
			}
		}
		if committed {
			toCommit = append(toCommit, rollForward{txID: txID, commitTS: rec.CommitTS, items: items})
		} else {
			stripped += len(items)
		}
	}

	sort.Slice(toCommit, func(i, j int) bool {
		if cmp := toCommit[i].commitTS.Compare(toCommit[j].commitTS); cmp != 0 {
			return cmp < 0
		}
		return toCommit[i].txID.Compare(toCommit[j].txID) < 0
	})
	for _, rf := range toCommit {
		cmvcc, cerr := rf.commitTS.ToMVCCUint64()
		if cerr != nil {
			return 0, 0, cerr
		}
		for _, it := range rf.items {
			if cerr := it.rw.mvccStore.CommitAt(cmvcc, []mvcc.Mutation{{
				Key: it.intent.Key, Value: it.intent.Value, Delete: it.intent.Op == txn.IntentDelete,
			}}, mvcc.CommitRelaxed); cerr != nil {
				return 0, 0, cerr
			}
			rolledForward++
		}
	}
	return stripped, rolledForward, nil
}

func (m *PITRBranchManager) copyBaseSnapshotUpTo(
	ctx context.Context,
	manifest *objstore.SnapshotManifest,
	targetMVCC uint64,
	targetHLC hlc.Timestamp,
	dstMVCC *mvcc.Store,
	dstIntents map[pitrIntentKey]txn.WriteIntent,
	dstTxnRecs map[txn.TxnID]txn.TxnRecord,
) error {
	stageDir, err := os.MkdirTemp("", "treedb-pitr-base-*")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(stageDir) }()

	handle, err := objstore.OpenRemoteSnapshot(ctx, stageDir, m.backend, m.prefix, objstore.OpenOptions{
		ManifestKey: path.Join("snapshots", manifest.SnapshotID, objstore.DefaultManifestFileName),
	})
	if err != nil {
		return err
	}
	defer func() { _ = handle.Close() }()

	it, err := mvcc.New(handle.DB).IterateVersions(mvcc.VersionIteratorOptions{ReadTimestamp: targetMVCC})
	if err != nil {
		return err
	}
	defer func() { _ = it.Close() }()

	byTS := make(map[uint64][]mvcc.Mutation)
	var tsList []uint64
	// Use it.Next() (NOT it.NextKey()) so EVERY historical MVCC version <= targetMVCC
	// is preserved; otherwise an overwrite at T2.5 would hide an earlier committed
	// version at T2 needed to verify complete 1-RTT STAGING participants!
	for ; it.Valid(); it.Next() {
		ev := it.Entry()
		if ev.State == mvcc.Absent {
			continue
		}
		if _, exists := byTS[ev.Timestamp]; !exists {
			tsList = append(tsList, ev.Timestamp)
		}
		byTS[ev.Timestamp] = append(byTS[ev.Timestamp], mvcc.Mutation{
			Key: bytes.Clone(ev.Key), Value: bytes.Clone(ev.Value), Delete: ev.State != mvcc.Present,
		})
	}
	if err := it.Error(); err != nil {
		return err
	}
	sort.Slice(tsList, func(i, j int) bool { return tsList[i] < tsList[j] })
	for _, ts := range tsList {
		if err := dstMVCC.CommitAt(ts, byTS[ts], mvcc.CommitRelaxed); err != nil {
			return err
		}
	}
	intentEnd := append([]byte(txn.IntentKeyPrefix[:len(txn.IntentKeyPrefix)-1]), txn.IntentKeyPrefix[len(txn.IntentKeyPrefix)-1]+1)
	iit, err := handle.DB.Iterator([]byte(txn.IntentKeyPrefix), intentEnd)
	if err != nil {
		return fmt.Errorf("controlplane: open base snapshot intent iterator: %w", err)
	}
	for ; iit.Valid(); iit.Next() {
		in, derr := txn.DecodeWriteIntent(iit.Value())
		if derr != nil {
			_ = iit.Close()
			return fmt.Errorf("controlplane: decode base snapshot intent %x: %w", iit.Key(), derr)
		}
		if in.ProvisionalTS.LessEq(targetHLC) {
			dstIntents[pitrIntentKey{txnID: in.TxnID, key: string(in.Key)}] = in
		}
	}
	if err := iit.Error(); err != nil {
		_ = iit.Close()
		return fmt.Errorf("controlplane: iterate base snapshot intents: %w", err)
	}
	if err := iit.Close(); err != nil {
		return err
	}

	txnEnd := append([]byte(txn.TxnRecordKeyPrefix[:len(txn.TxnRecordKeyPrefix)-1]), txn.TxnRecordKeyPrefix[len(txn.TxnRecordKeyPrefix)-1]+1)
	tit, err := handle.DB.Iterator([]byte(txn.TxnRecordKeyPrefix), txnEnd)
	if err != nil {
		return fmt.Errorf("controlplane: open base snapshot txn record iterator: %w", err)
	}
	for ; tit.Valid(); tit.Next() {
		rec, derr := txn.DecodeTxnRecord(tit.Value())
		if derr != nil {
			_ = tit.Close()
			return fmt.Errorf("controlplane: decode base snapshot txn record %x: %w", tit.Key(), derr)
		}
		if rec.State == txn.TxnCommitted && !rec.CommitTS.IsZero() {
			if rec.CommitTS.LessEq(targetHLC) {
				mergeObservedTxnRecord(dstTxnRecs, rec)
			}
		} else if txnRecordVisibleAtCut(&rec, rec.ReadTS, targetHLC) || (rec.ReadTS.IsZero() && rec.CommitTS.IsZero()) {
			mergeObservedTxnRecord(dstTxnRecs, rec)
		}
	}
	if err := tit.Error(); err != nil {
		_ = tit.Close()
		return fmt.Errorf("controlplane: iterate base snapshot txn records: %w", err)
	}
	return tit.Close()
}

func (m *PITRBranchManager) loadAndVerifyWALSegment(ctx context.Context, seg ArchivedWALSegment) (*archivedWALPayload, error) {
	raw, err := m.backend.Get(ctx, seg.ObjectKey)
	if err != nil {
		return nil, fmt.Errorf("controlplane: fetch archived WAL %q: %w", seg.ObjectKey, err)
	}
	if gotCRC := crc32.Checksum(raw, pitrCastagnoli); gotCRC != seg.CRC32C {
		return nil, fmt.Errorf("%w: %q crc32c 0x%08x != 0x%08x", ErrCorruptArchivedWAL, seg.ObjectKey, gotCRC, seg.CRC32C)
	}
	sum := sha256.Sum256(raw)
	if gotSHA := hex.EncodeToString(sum[:]); !strings.EqualFold(gotSHA, seg.SHA256) {
		return nil, fmt.Errorf("%w: %q sha256 %s != %s", ErrCorruptArchivedWAL, seg.ObjectKey, gotSHA, seg.SHA256)
	}
	var payload archivedWALPayload
	if err := json.Unmarshal(raw, &payload); err != nil {
		return nil, fmt.Errorf("%w: decode %q: %v", ErrCorruptArchivedWAL, seg.ObjectKey, err)
	}
	return &payload, nil
}

func mergeObservedTxnRecord(recs map[txn.TxnID]txn.TxnRecord, next txn.TxnRecord) {
	cur, ok := recs[next.ID]
	if !ok {
		recs[next.ID] = next
		return
	}
	// Terminal states are immutable: never downgrade a terminal state or flip
	// COMMITTED <-> ABORTED.
	if cur.State.IsTerminal() {
		if next.State == cur.State && cur.CommitTS.IsZero() && !next.CommitTS.IsZero() {
			recs[next.ID] = next
		}
		return
	}
	if next.State.IsTerminal() {
		recs[next.ID] = next
		return
	}
	if stateRank(next.State) > stateRank(cur.State) {
		recs[next.ID] = next
		return
	}
	if next.State == cur.State {
		// Never let an older epoch overwrite a newer STAGING/PENDING record.
		if next.Epoch > cur.Epoch || (next.Epoch == cur.Epoch && !next.CommitTS.Less(cur.CommitTS)) {
			recs[next.ID] = next
		}
	}
}

func stateRank(s txn.TxnState) int {
	switch s {
	case txn.TxnPending:
		return 1
	case txn.TxnStaging:
		return 2
	case txn.TxnCommitted, txn.TxnAborted:
		return 3
	default:
		return 0
	}
}

// CloneDatabaseZeroCopy creates an isolated writable database branch in <1s
// via pure metadata + parallel S3 manifest publication (O(num_ranges) manifest
// puts, 0 locks on live source PartitionHosts, 0 duplicate data-blob bytes).
func (m *PITRBranchManager) CloneDatabaseZeroCopy(ctx context.Context, req CloneDatabaseRequest) (*CloneDatabaseResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if m == nil || m.backend == nil {
		return nil, ErrObjStoreRequired
	}
	if err := validateSafeID("source_db", req.SourceDB); err != nil {
		return nil, err
	}
	if err := validateSafeID("target_db", req.TargetDB); err != nil {
		return nil, err
	}
	if req.SourceDB == req.TargetDB {
		return nil, fmt.Errorf("%w: source_db and target_db must differ (%q)", ErrInvalidArgument, req.SourceDB)
	}

	maxAttempts := 1
	if m.lazyLoad || m.refreshOnClone {
		maxAttempts = 3
	}
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if m.lazyLoad || m.refreshOnClone {
			m.enterStageOp()
			rerr := m.ReloadCatalog(ctx)
			m.leaveStageOp()
			if rerr != nil {
				return nil, rerr
			}
		} else if err := m.ensureCatalogLoaded(ctx); err != nil {
			return nil, err
		}
		res, err := m.cloneDatabaseZeroCopyOnce(ctx, req)
		if err == nil {
			return res, nil
		}
		if attempt+1 < maxAttempts && errors.Is(err, ErrConflict) {
			continue
		}
		return nil, err
	}
	return nil, fmt.Errorf("%w: pitr catalog conflict retries exhausted", ErrConflict)
}

func (m *PITRBranchManager) cloneDatabaseZeroCopyOnce(ctx context.Context, req CloneDatabaseRequest) (*CloneDatabaseResult, error) {
	startTime := m.world.Now()

	type cloneSpec struct {
		desc     BranchRangeDescriptor
		manifest *objstore.SnapshotManifest
	}
	m.mu.Lock()
	if _, dup := m.catalog.Branches[req.TargetDB]; dup {
		m.mu.Unlock()
		return nil, fmt.Errorf("%w: target database %q", ErrAlreadyExists, req.TargetDB)
	}
	srcBranch, ok := m.catalog.Branches[req.SourceDB]
	if !ok {
		m.mu.Unlock()
		return nil, fmt.Errorf("%w: source database %q", ErrNotFound, req.SourceDB)
	}
	specs := make([]cloneSpec, 0, len(srcBranch.Ranges))
	pinnedIDs := make([]string, 0, len(srcBranch.Ranges))
	var effectiveHLC hlc.Timestamp
	for _, rid := range slices.Sorted(maps.Keys(srcBranch.Ranges)) {
		rd := srcBranch.Ranges[rid]
		var chosen *objstore.SnapshotManifest
		chosenHLC := rd.SnapshotHLC
		if req.AsOfHLC.IsZero() {
			chosen = cloneObjManifest(m.catalog.Manifests[rd.SnapshotID])
		} else {
			for _, s := range m.catalog.Snapshots {
				if s.Database == req.SourceDB && s.RangeID == rid && !req.AsOfHLC.Less(s.SnapshotHLC) && (chosen == nil || chosenHLC.Less(s.SnapshotHLC)) {
					chosen, chosenHLC = cloneObjManifest(s.Manifest), s.SnapshotHLC
				}
			}
		}
		if chosen == nil {
			m.mu.Unlock()
			return nil, fmt.Errorf("%w: no manifest for %s/%s at %s", ErrNotFound, req.SourceDB, rid, req.AsOfHLC)
		}
		if effectiveHLC.Less(chosenHLC) {
			effectiveHLC = chosenHLC
		}
		cp := rd
		cp.StartKey, cp.EndKey = bytes.Clone(rd.StartKey), bytes.Clone(rd.EndKey)
		cp.SnapshotID, cp.SnapshotHLC, cp.ManifestKey = chosen.SnapshotID, chosenHLC, branchManifestRelKey(req.TargetDB, rid)
		specs = append(specs, cloneSpec{desc: cp, manifest: chosen})
		pinnedIDs = append(pinnedIDs, chosen.SnapshotID)
	}
	// Pin all referenced SnapshotIDs BEFORE unlocking m.mu so concurrent
	// MultiRootGC can never delete any object referenced by this in-flight clone.
	m.pinInFlightLocked(pinnedIDs)
	m.mu.Unlock()
	defer m.unpinInFlight(pinnedIDs)

	sem := dst.MakeChan[struct{}](m.world, m.cloneConcurrency)
	var (
		wg            dst.WaitGroup
		manifestBytes atomic.Int64
		firstErr      atomic.Pointer[error]
		upMu          dst.Mutex
		uploadedKeys  []string
	)
	rollbackUploaded := func() {
		del, okDel := m.backend.(objstore.DeleteBackend)
		if !okDel {
			return
		}
		upMu.Lock()
		keys := append([]string(nil), uploadedKeys...)
		upMu.Unlock()
		sort.Strings(keys)
		cleanCtx := context.WithoutCancel(ctx)
		for _, k := range keys {
			_ = del.Delete(cleanCtx, k)
		}
	}

	for _, sp := range specs {
		sp := sp
		sem.Send(struct{}{})
		wg.Add(1)
		m.world.Go(func() {
			defer wg.Done()
			defer func() { _, _ = sem.Recv() }()
			if firstErr.Load() != nil {
				return
			}
			raw, merr := json.Marshal(sp.manifest)
			if merr != nil {
				e := fmt.Errorf("controlplane: marshal clone manifest %s: %w", sp.desc.RangeID, merr)
				firstErr.CompareAndSwap(nil, &e)
				return
			}
			fullKey := m.joinKey(sp.desc.ManifestKey)
			var perr error
			if cond, ok := m.backend.(objstore.ConditionalBackend); ok {
				_, perr = cond.PutIfAbsent(ctx, fullKey, raw, "application/json")
			} else {
				perr = m.backend.Put(ctx, fullKey, raw, "application/json")
			}
			if perr != nil {
				e := fmt.Errorf("controlplane: put clone manifest %q: %w", fullKey, perr)
				firstErr.CompareAndSwap(nil, &e)
				return
			}
			upMu.Lock()
			uploadedKeys = append(uploadedKeys, fullKey)
			upMu.Unlock()
			manifestBytes.Add(int64(len(raw)))
		})
	}
	wg.Wait()
	if ep := firstErr.Load(); ep != nil {
		rollbackUploaded()
		return nil, *ep
	}

	now := m.world.Now().UTC()
	clonedRanges := make(map[string]BranchRangeDescriptor, len(specs))
	for _, sp := range specs {
		clonedRanges[sp.desc.RangeID] = sp.desc
	}
	if !req.AsOfHLC.IsZero() {
		effectiveHLC = req.AsOfHLC
	}
	m.mu.Lock()
	if _, dup := m.catalog.Branches[req.TargetDB]; dup {
		m.mu.Unlock()
		rollbackUploaded()
		return nil, fmt.Errorf("%w: target database %q", ErrAlreadyExists, req.TargetDB)
	}
	prevSnapLen := len(m.catalog.Snapshots)
	m.catalog.Branches[req.TargetDB] = &DatabaseBranch{
		Name: req.TargetDB, ParentDB: req.SourceDB, ClonedAtHLC: effectiveHLC, CreatedAt: now, Ranges: clonedRanges,
	}
	for _, sp := range specs {
		m.catalog.Snapshots = append(m.catalog.Snapshots, PITRSnapshotRecord{
			Database: req.TargetDB, RangeID: sp.desc.RangeID, StartKey: bytes.Clone(sp.desc.StartKey), EndKey: bytes.Clone(sp.desc.EndKey),
			Epoch: sp.desc.Epoch, SnapshotID: sp.manifest.SnapshotID, SnapshotHLC: sp.desc.SnapshotHLC, CreatedAt: now, Manifest: sp.manifest,
		})
	}
	err := m.persistCatalogLocked(ctx)
	if err != nil {
		delete(m.catalog.Branches, req.TargetDB)
		m.catalog.Snapshots = m.catalog.Snapshots[:prevSnapLen]
	}
	m.mu.Unlock()
	if err != nil {
		rollbackUploaded()
		return nil, err
	}
	return &CloneDatabaseResult{
		SourceDB: req.SourceDB, TargetDB: req.TargetDB, ClonedAtHLC: effectiveHLC,
		RangesCloned: len(specs), DataBlobBytesUploaded: 0, ManifestBytesUploaded: manifestBytes.Load(),
		Duration: m.world.Now().Sub(startTime), Ranges: clonedRanges,
	}, nil
}

// PinnedSnapshotIDs returns the sorted union of all SnapshotIDs referenced by
// live branches/clones plus the active PITR retention window for objstore.GCOptions.
func (m *PITRBranchManager) PinnedSnapshotIDs(ctx context.Context, pitrRetention time.Duration) ([]string, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	if m == nil || m.backend == nil {
		return nil, ErrObjStoreRequired
	}
	if pitrRetention <= 0 {
		pitrRetention = defaultPITRRetentionWindow
	}
	if err := m.ensureCatalogLoaded(ctx); err != nil {
		return nil, err
	}
	m.mu.Lock()
	snaps, _ := m.computeProtectedRootsLocked(m.world.Now().UTC(), pitrRetention, 2, nil)
	m.mu.Unlock()
	ids := make([]string, 0, len(snaps))
	for id := range snaps {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids, nil
}

// MultiRootGC unions ALL live branch/clone manifest roots + active PITR
// retention window manifests before sweeping unreferenced <prefix>/objects/<sha256>
// blobs and expired <prefix>/snapshots/<snapID>/... archives. Never touches <prefix>/wal/...
func (m *PITRBranchManager) MultiRootGC(ctx context.Context, opts MultiRootGCOptions) (MultiRootGCStats, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return MultiRootGCStats{}, err
	}
	if m == nil || m.backend == nil {
		return MultiRootGCStats{}, ErrObjStoreRequired
	}
	lb, okList := m.backend.(objstore.ListBackend)
	db, okDel := m.backend.(objstore.DeleteBackend)
	if !okList || !okDel {
		return MultiRootGCStats{}, fmt.Errorf("controlplane: MultiRootGC requires ListBackend and DeleteBackend: %w", errors.ErrUnsupported)
	}
	now := opts.Now
	if now.IsZero() {
		now = m.world.Now().UTC()
	}
	if opts.PITRRetention < 0 {
		return MultiRootGCStats{}, fmt.Errorf("%w: PITRRetention must be >= 0", ErrInvalidArgument)
	}
	keepRecent := opts.KeepRecentSnapshots
	if keepRecent <= 0 {
		keepRecent = 2
	}

	// Hold exclusive GC barrier across listing, root union, sweeping, and
	// catalog pruning so in-flight PublishRangeSnapshot uploads can never be
	// listed and deleted before catalog registration.
	m.enterGC()
	defer m.leaveGC()

	if m.lazyLoad || m.refreshOnClone {
		if err := m.ReloadCatalog(ctx); err != nil {
			return MultiRootGCStats{}, err
		}
	} else if err := m.ensureCatalogLoaded(ctx); err != nil {
		return MultiRootGCStats{}, err
	}

	objectsPrefix, snapshotsPrefix, walPrefix := m.joinKey("objects")+"/", m.joinKey("snapshots")+"/", m.joinKey("wal")+"/"
	objEntries, err := listAllObjStore(ctx, lb, objectsPrefix)
	if err != nil {
		return MultiRootGCStats{}, err
	}
	snapEntries, err := listAllObjStore(ctx, lb, snapshotsPrefix)
	if err != nil {
		return MultiRootGCStats{}, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	protectedSnaps, protectedObjs := m.computeProtectedRootsLocked(now, opts.PITRRetention, keepRecent, opts.PinnedSnapshotIDs)
	stats := MultiRootGCStats{
		LiveBranches: len(m.catalog.Branches), SnapshotsProtected: len(protectedSnaps),
		ObjectsProtected: len(protectedObjs), ObjectsScanned: len(objEntries) + len(snapEntries),
	}
	deletedSnapIDs := make(map[string]struct{})
	sweep := func(entries []objstore.ObjectEntry, isSnap bool) error {
		for _, entry := range entries {
			if strings.HasPrefix(entry.Key, walPrefix) {
				continue
			}
			var sid string
			if isSnap {
				sid = extractSnapshotIDFromKey(snapshotsPrefix, entry.Key)
				if sid == "" {
					continue
				}
				if _, keep := protectedSnaps[sid]; keep {
					continue
				}
			} else if _, keep := protectedObjs[entry.Key]; keep {
				continue
			}
			if opts.MinObjectAge > 0 && !entry.LastModified.IsZero() && now.Sub(entry.LastModified) < opts.MinObjectAge {
				continue
			}
			if !opts.DryRun {
				if derr := db.Delete(ctx, entry.Key); derr != nil && !errors.Is(derr, objstore.ErrNotFound) {
					return fmt.Errorf("controlplane: MultiRootGC delete %q: %w", entry.Key, derr)
				}
				if isSnap && sid != "" {
					deletedSnapIDs[sid] = struct{}{}
				}
			}
			if isSnap {
				stats.ExpiredSnapshotsDeleted++
			} else {
				stats.UnreferencedObjectsDeleted++
			}
			if entry.Size > 0 {
				stats.BytesReclaimed += entry.Size
			}
		}
		return nil
	}
	if err := sweep(objEntries, false); err != nil {
		return stats, err
	}
	if err := sweep(snapEntries, true); err != nil {
		return stats, err
	}
	// Prune deleted snapshots from the catalog so future PITR/clone calls never
	// select an already-GC'd snapshot.
	if !opts.DryRun && len(deletedSnapIDs) > 0 {
		kept := m.catalog.Snapshots[:0]
		for _, s := range m.catalog.Snapshots {
			if _, gone := deletedSnapIDs[s.SnapshotID]; !gone {
				kept = append(kept, s)
			}
		}
		m.catalog.Snapshots = kept
		for _, sid := range slices.Sorted(maps.Keys(deletedSnapIDs)) {
			delete(m.catalog.Manifests, sid)
		}
		if perr := m.persistCatalogLocked(ctx); perr != nil {
			return stats, perr
		}
	}
	return stats, nil
}

func (m *PITRBranchManager) computeProtectedRootsLocked(
	now time.Time, retention time.Duration, keepRecent int, explicitPins []string,
) (map[string]struct{}, map[string]struct{}) {
	protectedSnaps := make(map[string]struct{})
	protectedObjs := make(map[string]struct{})
	protectManifest := func(man *objstore.SnapshotManifest) {
		if man == nil {
			return
		}
		if man.SnapshotID != "" {
			protectedSnaps[man.SnapshotID] = struct{}{}
		}
		if man.MetaFile != "" {
			protectedObjs[m.joinKey(man.MetaFile)] = struct{}{}
		}
		for _, seg := range man.RemoteSegments {
			if seg.ObjectKey != "" {
				protectedObjs[m.joinKey(seg.ObjectKey)] = struct{}{}
			}
		}
		for _, asset := range man.RemoteColumnAssets {
			if asset.ObjectKey != "" {
				protectedObjs[m.joinKey(asset.ObjectKey)] = struct{}{}
			}
		}
	}

	for _, dbName := range slices.Sorted(maps.Keys(m.catalog.Branches)) {
		br := m.catalog.Branches[dbName]
		for _, rid := range slices.Sorted(maps.Keys(br.Ranges)) {
			rd := br.Ranges[rid]
			if rd.SnapshotID != "" {
				protectedSnaps[rd.SnapshotID] = struct{}{}
				protectManifest(m.catalog.Manifests[rd.SnapshotID])
			}
		}
	}
	// Protect all SnapshotIDs pinned by in-flight CloneDatabaseZeroCopy / Publish ops.
	for _, pin := range slices.Sorted(maps.Keys(m.inFlightPins)) {
		if m.inFlightPins[pin] > 0 {
			protectedSnaps[pin] = struct{}{}
			protectManifest(m.catalog.Manifests[pin])
		}
	}
	for _, pin := range explicitPins {
		if trimmed := strings.TrimSpace(pin); trimmed != "" {
			protectedSnaps[trimmed] = struct{}{}
			protectManifest(m.catalog.Manifests[trimmed])
		}
	}
	cutoff := now.Add(-retention)
	type dbRangeKey struct{ db, rid string }
	grouped := make(map[dbRangeKey][]PITRSnapshotRecord)
	for _, s := range m.catalog.Snapshots {
		k := dbRangeKey{s.Database, s.RangeID}
		grouped[k] = append(grouped[k], s)
	}
	groupKeys := slices.SortedFunc(maps.Keys(grouped), func(a, b dbRangeKey) int {
		if cmp := strings.Compare(a.db, b.db); cmp != 0 {
			return cmp
		}
		return strings.Compare(a.rid, b.rid)
	})
	for _, gk := range groupKeys {
		list := grouped[gk]
		sort.Slice(list, func(i, j int) bool { return list[i].SnapshotHLC.Less(list[j].SnapshotHLC) })
		var latestBeforeCutoff *PITRSnapshotRecord
		for i := range list {
			if !list[i].CreatedAt.Before(cutoff) {
				protectManifest(list[i].Manifest)
			} else {
				latestBeforeCutoff = &list[i]
			}
		}
		if latestBeforeCutoff != nil {
			protectManifest(latestBeforeCutoff.Manifest)
		}
		for i := max(0, len(list)-keepRecent); i < len(list); i++ {
			protectManifest(list[i].Manifest)
		}
	}
	return protectedSnaps, protectedObjs
}

func extractSnapshotIDFromKey(snapshotsPrefix, key string) string {
	if !strings.HasPrefix(key, snapshotsPrefix) {
		return ""
	}
	rel := strings.TrimPrefix(key, snapshotsPrefix)
	if slash := strings.IndexByte(rel, '/'); slash > 0 {
		return rel[:slash]
	}
	return ""
}

func listAllObjStore(ctx context.Context, lb objstore.ListBackend, prefix string) ([]objstore.ObjectEntry, error) {
	var out []objstore.ObjectEntry
	var cursor string
	seen := make(map[string]struct{})
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		page, err := lb.List(ctx, prefix, cursor, 0)
		if err != nil {
			return nil, fmt.Errorf("controlplane: list %q: %w", prefix, err)
		}
		out = append(out, page.Objects...)
		if !page.Truncated {
			return out, nil
		}
		if page.NextCursor == "" || page.NextCursor == cursor {
			return nil, fmt.Errorf("controlplane: list %q stalled on cursor %q", prefix, page.NextCursor)
		}
		if _, dup := seen[page.NextCursor]; dup {
			return nil, fmt.Errorf("controlplane: list %q cursor cycle %q", prefix, page.NextCursor)
		}
		seen[page.NextCursor] = struct{}{}
		cursor = page.NextCursor
	}
}

func cloneObjManifest(in *objstore.SnapshotManifest) *objstore.SnapshotManifest {
	if in == nil {
		return nil
	}
	cp := *in
	if len(in.RemoteSegments) > 0 {
		cp.RemoteSegments = append([]objstore.RemoteObjectRef(nil), in.RemoteSegments...)
	}
	if len(in.RemoteColumnAssets) > 0 {
		cp.RemoteColumnAssets = append([]objstore.RemoteObjectRef(nil), in.RemoteColumnAssets...)
	}
	return &cp
}

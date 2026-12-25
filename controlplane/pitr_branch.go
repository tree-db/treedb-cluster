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
	"os"
	"path"
	"path/filepath"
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

	mu      dst.Mutex
	catalog pitrBranchCatalog
}

// NewPITRBranchManager constructs a PITRBranchManager, failing closed with
// ErrObjStoreRequired when cfg.Backend is nil.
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
		catalog: pitrBranchCatalog{
			Branches:  make(map[string]*DatabaseBranch),
			Manifests: make(map[string]*objstore.SnapshotManifest),
		},
	}
	if raw, err := cfg.Backend.Get(context.Background(), m.joinKey(pitrCatalogRelKey)); err == nil && len(raw) > 0 {
		var loaded pitrBranchCatalog
		if uerr := json.Unmarshal(raw, &loaded); uerr == nil {
			if loaded.Branches == nil {
				loaded.Branches = make(map[string]*DatabaseBranch)
			}
			if loaded.Manifests == nil {
				loaded.Manifests = make(map[string]*objstore.SnapshotManifest)
			}
			m.catalog = loaded
		}
	}
	return m, nil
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
	m.catalog.Version++
	raw, err := json.Marshal(&m.catalog)
	if err != nil {
		return fmt.Errorf("controlplane: marshal pitr catalog: %w", err)
	}
	return m.backend.Put(ctx, m.joinKey(pitrCatalogRelKey), raw, "application/json")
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

	var minHLC, maxHLC hlc.Timestamp
	for i, e := range req.Entries {
		ts := entryEffectiveTS(e)
		if ts.IsZero() {
			return ArchivedWALSegment{}, fmt.Errorf("%w: entry %d missing HLC timestamp", ErrInvalidArgument, i)
		}
		if i == 0 || ts.Less(minHLC) {
			minHLC = ts
		}
		if i == 0 || maxHLC.Less(ts) {
			maxHLC = ts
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

func entryEffectiveTS(e PITRWALEntry) hlc.Timestamp {
	switch {
	case !e.RecordTS.IsZero():
		return e.RecordTS
	case !e.CommitTS.IsZero():
		return e.CommitTS
	case e.Intent != nil && !e.Intent.ProvisionalTS.IsZero():
		return e.Intent.ProvisionalTS
	case e.TxnRecord != nil && !e.TxnRecord.CommitTS.IsZero():
		return e.TxnRecord.CommitTS
	case e.TxnRecord != nil:
		return e.TxnRecord.ReadTS
	default:
		return hlc.Timestamp{}
	}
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
		return segs[i].FirstIndex < segs[j].FirstIndex
	})
	for _, seg := range segs {
		payload, err := m.loadAndVerifyWALSegment(ctx, seg)
		if err != nil {
			return 0, err
		}
		for _, e := range payload.Entries {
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
				if e.TxnRecord == nil || targetHLC.Less(e.RecordTS) {
					continue
				}
				mergeObservedTxnRecord(globalTxnRecs, e.TxnRecord.Clone())
				rw.entries++
			case WALEntryResolveIntent:
				if targetHLC.Less(e.RecordTS) {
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
				} else if e.State == txn.TxnAborted {
					delete(rw.intents, ik)
				}
				rw.entries++
			}
		}
	}
	return len(segs), nil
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
		for _, in := range rw.intents {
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
	for txID, items := range intentsByTxn {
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
	for ; it.Valid(); it.NextKey() {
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
	if iit, err := handle.DB.Iterator([]byte(txn.IntentKeyPrefix), intentEnd); err == nil {
		for ; iit.Valid(); iit.Next() {
			if in, derr := txn.DecodeWriteIntent(iit.Value()); derr == nil && in.ProvisionalTS.LessEq(targetHLC) {
				dstIntents[pitrIntentKey{txnID: in.TxnID, key: string(in.Key)}] = in
			}
		}
		_ = iit.Close()
	}
	txnEnd := append([]byte(txn.TxnRecordKeyPrefix[:len(txn.TxnRecordKeyPrefix)-1]), txn.TxnRecordKeyPrefix[len(txn.TxnRecordKeyPrefix)-1]+1)
	if tit, err := handle.DB.Iterator([]byte(txn.TxnRecordKeyPrefix), txnEnd); err == nil {
		for ; tit.Valid(); tit.Next() {
			if rec, derr := txn.DecodeTxnRecord(tit.Value()); derr == nil {
				mergeObservedTxnRecord(dstTxnRecs, rec)
			}
		}
		_ = tit.Close()
	}
	return nil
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
	if !ok || stateRank(next.State) >= stateRank(cur.State) {
		recs[next.ID] = next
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
	var effectiveHLC hlc.Timestamp
	for rid, rd := range srcBranch.Ranges {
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
	}
	m.mu.Unlock()

	sort.Slice(specs, func(i, j int) bool { return specs[i].desc.RangeID < specs[j].desc.RangeID })
	sem := dst.MakeChan[struct{}](m.world, m.cloneConcurrency)
	var (
		wg            dst.WaitGroup
		manifestBytes atomic.Int64
		firstErr      atomic.Pointer[error]
	)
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
			manifestBytes.Add(int64(len(raw)))
		})
	}
	wg.Wait()
	if ep := firstErr.Load(); ep != nil {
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
		return nil, fmt.Errorf("%w: target database %q", ErrAlreadyExists, req.TargetDB)
	}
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
	m.mu.Unlock()
	if err != nil {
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
	sweep := func(entries []objstore.ObjectEntry, isSnap bool) error {
		for _, entry := range entries {
			if strings.HasPrefix(entry.Key, walPrefix) {
				continue
			}
			if isSnap {
				sid := extractSnapshotIDFromKey(snapshotsPrefix, entry.Key)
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

	for _, br := range m.catalog.Branches {
		for _, rd := range br.Ranges {
			if rd.SnapshotID != "" {
				protectedSnaps[rd.SnapshotID] = struct{}{}
				protectManifest(m.catalog.Manifests[rd.SnapshotID])
			}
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
	for _, list := range grouped {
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

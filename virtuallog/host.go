package virtuallog

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	treedb "treedb.dev"
	"treedb.dev/objstore"
	"treedb.dev/replication"
)

const (
	defaultReplayBatchSize      = 256
	defaultReplicationKeyPrefix = "__treedb_repl/"
	defaultGCRefreshTimeout     = 15 * time.Second
	proposeApplyFallbackTimeout = 2 * time.Millisecond
	maxApplyBatch               = 128
)

// PartitionHostConfig configures a Phase 0 single-owner PartitionHost.
//
// By default, each PartitionHost owns one dedicated *treedb.DB rooted at DBDir,
// matching the whole-dbDir granularity of replication.ExportSnapshotCut and
// replication.InstallSnapshotCut. Alternatively, callers can mount multiple
// partitions onto a single caller-owned *treedb.DB via SharedDB with distinct
// non-empty ApplierOpts.KeyPrefix values.
type PartitionHostConfig struct {
	PartitionID string
	OwnerID     string
	DBDir       string
	Backend     objstore.Backend
	Prefix      string
	Loglet      Loglet

	// SharedDB, when non-nil, mounts this PartitionHost onto a caller-owned
	// shared *treedb.DB instead of opening a dedicated DB rooted at DBDir.
	// Multiple partitions may share one *treedb.DB by providing distinct,
	// non-empty ApplierOpts.KeyPrefix values. When SharedDB is set:
	//   - ApplierOpts.KeyPrefix MUST be non-empty (fails closed with ErrInvalidConfig).
	//   - HybridMount MUST be false (fails closed with ErrInvalidConfig).
	//   - Backend MUST be nil (whole-DBDir snapshot restore/export is incompatible
	//     with a shared multi-partition DB; fails closed with ErrInvalidConfig).
	//   - DBDir is optional and not opened or swapped.
	//   - Close and CloseLocalOnly do NOT close SharedDB.
	SharedDB *treedb.DB

	// ApplyFunc applies committed command envelopes during cold-mount tail
	// replay, catch-up before applying a newer index, and as the default when
	// Propose is called with a nil applyFn.
	ApplyFunc replication.ApplyFunc

	// ApplyFuncFactory, when non-nil, is invoked with the opened *treedb.DB
	// before cold-mount tail replay begins, taking precedence over ApplyFunc.
	// Use this when read-modify-write ApplyFuncs need to read from the opened DB.
	ApplyFuncFactory func(db *treedb.DB) replication.ApplyFunc

	// CanBatchApply optionally reports whether env is safe to coalesce with
	// adjacent batchable envelopes into a single replication.BatchApplier
	// ApplyBatch commit. Callers MUST return false for read-modify-write
	// commands whose ApplyFunc reads mutations written by earlier commands in
	// the same batch, as well as malformed payloads. Nil disables batching and
	// applies every envelope individually.
	CanBatchApply func(env replication.CommandEnvelope) bool

	// ApplierOpts configures the underlying replication.StateApplier.
	ApplierOpts replication.Options

	// DBOptions optionally customizes treedb.Open options. Dir is always
	// overridden to DBDir.
	DBOptions *treedb.Options

	// DefaultDBProfile optionally selects a canonical public TreeDB durability
	// profile (e.g., treedb.ProfileCommandWALRelaxed,
	// treedb.ProfileCommandWALDurable, or treedb.ProfileNoWALFast) to apply via
	// treedb.ApplyProfile ONLY when opening a brand-new empty owned local DB
	// directory and DBOptions does not already set ResolvedProfile.
	//
	// Existing DB directories and restored snapshots automatically inherit their
	// persisted durability profile without triggering format mismatch errors.
	// Invalid tokens, deprecated aliases, treedb.ProfileBenchUnsafe, and
	// combining DefaultDBProfile with SharedDB fail closed upfront with
	// ErrInvalidConfig.
	DefaultDBProfile treedb.Profile

	// AllowNoSnapshotBackend permits opening a PartitionHost or replica when
	// Backend is nil (e.g., self-hosted no-S3 clusters operating directly over
	// local TreeDB directories and a Loglet). Pre-existing local watermarks are
	// still validated against PartitionID and Loglet.Epoch().
	AllowNoSnapshotBackend bool

	// HybridMount enables lazy cold-mount via objstore.OpenHybridSnapshot when
	// opening a snapshot-backed PartitionHost or replica: only meta.tar.zst is
	// downloaded upfront while immutable remote segments and column assets are
	// mounted lazily via Range GETs. Requires Backend != nil and non-empty
	// Prefix.
	HybridMount bool

	// HybridOpenOpts configures objstore.OpenHybridSnapshot when HybridMount is
	// true. When HybridOpenOpts.DBOptions is nil, DBOptions is used as a base.
	HybridOpenOpts objstore.OpenOptions

	// World optionally supplies a go-dst-kit simulation World for timers,
	// timeouts, channels, goroutines, and mutexes. Nil defaults to dst.Or(nil)
	// (standard library in production, active simulated World under dsttest).
	World *dst.World
}

type readyApplyOutcome struct {
	res AppendResult
	err error
}

type proposeApplyReq struct {
	ctx  context.Context
	env  replication.CommandEnvelope
	fn   replication.ApplyFunc
	done dst.Chan[readyApplyOutcome]
	poke dst.Chan[struct{}]
}

// PartitionHost mounts a single partition onto a local *treedb.DB, replays any
// committed Loglet tail records through replication.StateApplier, serves
// linearizable proposals, exports CAS-fenced snapshot cuts, serves consistency-
// controlled reads, and orchestrates Hot<->Cold and replica epoch transitions.
type PartitionHost struct {
	world *dst.World

	// transitionMu serializes epoch/role lifecycle transitions
	// (PromoteToPrimary, FollowEpoch, Promote, Demote, SwitchLoglet) strictly
	// outside tailMu, appendMu, and opMu.
	// Lock hierarchy: transitionMu -> tailMu -> appendMu -> opMu -> dbMu.
	transitionMu dst.Mutex

	// appendMu allows concurrent Propose Loglet.Append RPCs (RLock) while
	// ensuring epoch/role/close lifecycle transitions (Lock) drain all
	// in-flight Propose appends before sealing, switching epochs, or closing.
	// Lock hierarchy: transitionMu -> tailMu -> appendMu -> opMu -> dbMu.
	appendMu dst.RWMutex

	opMu dst.Mutex

	// Pipelined Propose local-apply coordination (guarded by opMu).
	inFlightAppends int
	nextAppendSeq   uint64
	activeAppends   map[uint64]uint64
	appendFinished  dst.Chan[struct{}] // allocated only while maintenance waits for local apply
	readyApplies    map[uint64]*proposeApplyReq
	recentEpoch     uint64
	recentResults   map[uint64]AppendResult

	partitionID          string
	ownerID              string
	dbDir                string
	backend              objstore.Backend
	prefix               string
	keyPrefix            string
	applyFn              replication.ApplyFunc
	applyFuncFactory     func(db *treedb.DB) replication.ApplyFunc
	canBatchApply        func(env replication.CommandEnvelope) bool
	batchApplierOverride replication.BatchApplier
	applierOpts          replication.Options
	dbOpts               *treedb.Options
	hybridMount          bool
	hybridOpenOpts       objstore.OpenOptions
	ownsDB               bool

	db                *treedb.DB
	remoteHandle      *objstore.RemoteHandle
	lastManifest      *objstore.SnapshotManifest
	snapIDPtr         atomic.Pointer[string]
	hybridManifestKey string
	hybridManifestRaw []byte
	pendingGCRefresh  bool
	pendingGCManifest *objstore.SnapshotManifest
	applier           *replication.StateApplier
	vlog              *VirtualLog
	vlogPtr           atomic.Pointer[VirtualLog]
	expectedETag      string
	etagPtr           atomic.Pointer[string]
	role              Role
	roleCode          atomic.Int32
	partialTransition partialTransitionKind
	closed            bool
	closeDone         dst.Chan[struct{}]

	// dbMu provides consistent point-in-time read views for Read callbacks
	// (RLock) against StateApplier mutations (Lock) and Close/CloseLocalOnly
	// (Lock). Strict global lock hierarchy: transitionMu -> tailMu -> appendMu -> opMu -> dbMu.
	dbMu     dst.RWMutex
	dbClosed bool

	// tailMu guards background tailer lifecycle state and async tail error queue
	// exclusively. Lock hierarchy: transitionMu -> tailMu -> appendMu -> opMu -> dbMu.
	tailMu        dst.Mutex
	tailInterval  time.Duration
	tailCancel    context.CancelFunc
	tailDone      dst.Chan[struct{}]
	tailRunning   bool
	onTailError   func(error)
	tailErrGen    uint64
	tailErrQueue  []queuedTailError
	tailErrActive bool
}

type queuedTailError struct {
	gen uint64
	err error
}

func roleToCode(r Role) int32 {
	if r == RoleFollower {
		return 1
	}
	return 0
}

func codeToRole(c int32) Role {
	if c == 1 {
		return RoleFollower
	}
	return RolePrimary
}

// OpenPartitionHost mounts a partition from cfg.Backend/cfg.Prefix into
// cfg.DBDir, initializes a fresh DB on empty-partition mount (objstore.ErrNotFound
// -> zero Watermark and ExpectedETag == ""), opens *treedb.DB + StateApplier,
// and replays any committed tail records from cfg.Loglet above the restored
// snapshot watermark.
func OpenPartitionHost(ctx context.Context, cfg PartitionHostConfig) (*PartitionHost, error) {
	return openPartitionHost(ctx, cfg, RolePrimary)
}

func openPartitionHost(ctx context.Context, cfg PartitionHostConfig, role Role) (*PartitionHost, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(cfg.PartitionID) == "" {
		return nil, fmt.Errorf("%w: partition_id is empty", ErrInvalidConfig)
	}
	if cfg.SharedDB != nil {
		if strings.TrimSpace(cfg.ApplierOpts.KeyPrefix) == "" {
			return nil, fmt.Errorf("%w: SharedDB requires non-empty ApplierOpts.KeyPrefix", ErrInvalidConfig)
		}
		if cfg.HybridMount {
			return nil, fmt.Errorf("%w: SharedDB cannot be combined with HybridMount", ErrInvalidConfig)
		}
		if cfg.Backend != nil {
			return nil, fmt.Errorf("%w: SharedDB cannot be combined with whole-DB snapshot Backend", ErrInvalidConfig)
		}
		if cfg.DefaultDBProfile != "" {
			return nil, fmt.Errorf("%w: SharedDB cannot be combined with DefaultDBProfile", ErrInvalidConfig)
		}
	} else {
		if strings.TrimSpace(cfg.DBDir) == "" {
			return nil, fmt.Errorf("%w: db_dir is empty", ErrInvalidConfig)
		}
		if cfg.HybridMount {
			if cfg.Backend == nil || strings.TrimSpace(cfg.Prefix) == "" {
				return nil, fmt.Errorf("%w: HybridMount requires non-nil Backend and non-empty Prefix", ErrInvalidConfig)
			}
		}
		if cfg.Backend == nil && !cfg.AllowNoSnapshotBackend {
			return nil, fmt.Errorf("%w: objstore backend is nil", ErrInvalidConfig)
		}
	}
	var normalizedDefaultProfile treedb.Profile
	if cfg.DefaultDBProfile != "" {
		norm, ok := treedb.NormalizePublicProfile(cfg.DefaultDBProfile)
		if !ok {
			return nil, fmt.Errorf("%w: invalid DefaultDBProfile %q (want command_wal_relaxed, command_wal_durable, or no_wal_fast)", ErrInvalidConfig, cfg.DefaultDBProfile)
		}
		normalizedDefaultProfile = norm
	}
	if cfg.Loglet == nil {
		return nil, fmt.Errorf("%w: loglet is nil", ErrNoActiveLoglet)
	}
	if err := validateLogletPartition(cfg.Loglet, cfg.PartitionID); err != nil {
		return nil, err
	}

	var cleanDir string
	if strings.TrimSpace(cfg.DBDir) != "" {
		cleanDir = filepath.Clean(cfg.DBDir)
	}
	ownsDB := cfg.SharedDB == nil
	var (
		expectedETag      string
		remoteHandle      *objstore.RemoteHandle
		lastManifest      *objstore.SnapshotManifest
		hybridManifestKey string
		hybridManifestRaw []byte
		snapshotInstalled bool
		db                *treedb.DB
		applier           *replication.StateApplier
	)

	if cfg.SharedDB != nil {
		db = cfg.SharedDB
		expectedETag = ""
	} else if cfg.HybridMount {
		hybridRes, err := openHybridMountedDB(ctx, cfg, cleanDir)
		if err != nil {
			return nil, err
		}
		if !hybridRes.empty {
			remoteHandle = hybridRes.handle
			db = hybridRes.handle.DB
			applier = hybridRes.applier
			lastManifest = hybridRes.manifest
			hybridManifestKey = hybridRes.manifestKey
			hybridManifestRaw = hybridRes.manifestRaw
			expectedETag = hybridRes.etag
		}
	} else if cfg.Backend != nil {
		restoredManifest, restoredWM, etag, installErr := replication.InstallSnapshotCutWithPrefix(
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
			if objstore.SupportsConditional(cfg.Backend) {
				expectedETag = etag
			}
			lastManifest = cloneSnapshotManifest(restoredManifest)
			snapshotInstalled = true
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
	} else {
		// No-S3 / local-directory mode: open or create cleanDir directly and
		// validate any pre-existing local persisted watermark below.
		if err := os.MkdirAll(cleanDir, 0o755); err != nil {
			return nil, fmt.Errorf("virtuallog: create local partition dir %q: %w", cleanDir, err)
		}
		expectedETag = ""
	}

	if db == nil {
		var dbOpts treedb.Options
		if cfg.DBOptions != nil {
			dbOpts = *cfg.DBOptions
		}
		dbOpts.Dir = cleanDir
		if normalizedDefaultProfile != "" && !snapshotInstalled && dbOpts.ResolvedProfile == "" {
			fresh, err := isEmptyOrMissingDir(cleanDir)
			if err != nil {
				return nil, fmt.Errorf("virtuallog: inspect db dir %q: %w", cleanDir, err)
			}
			if fresh {
				treedb.ApplyProfile(&dbOpts, normalizedDefaultProfile)
			}
		}
		var err error
		db, err = treedb.Open(dbOpts)
		if err != nil {
			return nil, fmt.Errorf("virtuallog: open treedb %q: %w", cleanDir, err)
		}
	}

	closeOpened := func() {
		if remoteHandle != nil {
			_ = remoteHandle.Close()
		} else if db != nil && ownsDB {
			_ = db.Close()
		}
	}

	if applier == nil {
		var err error
		applier, err = replication.NewStateApplier(db, cfg.ApplierOpts)
		if err != nil {
			closeOpened()
			return nil, fmt.Errorf("virtuallog: create state applier: %w", err)
		}
	}

	if cfg.SharedDB != nil || (cfg.Backend == nil && cfg.AllowNoSnapshotBackend) || (cfg.HybridMount && remoteHandle == nil) {
		if err := validateLocalWatermark(db, applier, cfg.ApplierOpts.KeyPrefix, cfg.PartitionID, cfg.Loglet.Epoch()); err != nil {
			closeOpened()
			return nil, err
		}
	}

	vlog, err := NewVirtualLog(cfg.PartitionID, cfg.OwnerID, cfg.Loglet, expectedETag)
	if err != nil {
		closeOpened()
		return nil, err
	}

	applyFn := cfg.ApplyFunc
	if cfg.ApplyFuncFactory != nil {
		applyFn = cfg.ApplyFuncFactory(db)
	}

	var dbOptsCopy *treedb.Options
	if cfg.DBOptions != nil {
		cp := *cfg.DBOptions
		dbOptsCopy = &cp
	}
	hybridOpenOptsCopy := cfg.HybridOpenOpts
	if hybridOpenOptsCopy.DBOptions != nil {
		cp := *hybridOpenOptsCopy.DBOptions
		hybridOpenOptsCopy.DBOptions = &cp
	}

	world := dst.Or(cfg.World)
	host := &PartitionHost{
		world:             world,
		partitionID:       cfg.PartitionID,
		ownerID:           cfg.OwnerID,
		dbDir:             cleanDir,
		backend:           cfg.Backend,
		prefix:            cfg.Prefix,
		keyPrefix:         cfg.ApplierOpts.KeyPrefix,
		applyFn:           applyFn,
		applyFuncFactory:  cfg.ApplyFuncFactory,
		canBatchApply:     cfg.CanBatchApply,
		applierOpts:       cfg.ApplierOpts,
		dbOpts:            dbOptsCopy,
		hybridMount:       cfg.HybridMount,
		hybridOpenOpts:    hybridOpenOptsCopy,
		ownsDB:            ownsDB,
		db:                db,
		remoteHandle:      remoteHandle,
		lastManifest:      lastManifest,
		hybridManifestKey: hybridManifestKey,
		hybridManifestRaw: hybridManifestRaw,
		applier:           applier,
		vlog:              vlog,
		expectedETag:      expectedETag,
		role:              role,
		closeDone:         dst.MakeChan[struct{}](world, 0),
		tailInterval:      defaultReplicaPollInterval,
		activeAppends:     make(map[uint64]uint64),
		readyApplies:      make(map[uint64]*proposeApplyReq),
		recentResults:     make(map[uint64]AppendResult),
	}
	host.vlogPtr.Store(vlog)
	host.roleCode.Store(roleToCode(role))
	etagCopy := expectedETag
	host.etagPtr.Store(&etagCopy)
	if lastManifest != nil {
		host.setMountedSnapshotIDLocked(lastManifest.SnapshotID)
	}

	if err := host.replayFromLogletLocked(ctx, cfg.Loglet, 0); err != nil {
		closeOpened()
		return nil, fmt.Errorf("virtuallog: replay committed tail on mount: %w", err)
	}
	return host, nil
}

func isEmptyOrMissingDir(dir string) (bool, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return true, nil
		}
		return false, err
	}
	return len(entries) == 0, nil
}

func validateLocalWatermark(
	db *treedb.DB,
	applier *replication.StateApplier,
	keyPrefix string,
	expectedPartitionID string,
	logletEpoch uint64,
) error {
	appliedWM, err := applier.AppliedWatermark(expectedPartitionID)
	if err != nil {
		return fmt.Errorf("virtuallog: read local watermark: %w", err)
	}
	if appliedWM.PartitionID != "" && appliedWM.PartitionID != expectedPartitionID {
		return fmt.Errorf("%w: local DB watermark partition %q != configured %q", ErrInvalidConfig, appliedWM.PartitionID, expectedPartitionID)
	}
	if appliedWM.Epoch > logletEpoch {
		return fmt.Errorf("%w: local DB watermark epoch %d > loglet epoch %d", ErrStaleEpoch, appliedWM.Epoch, logletEpoch)
	}

	// Also verify no persisted watermark for a different partition exists inside
	// this single-partition DB directory (StateApplier stores watermarks at
	// "<keyPrefix>\x00wm/<partitionID>").
	prefix := keyPrefix
	if prefix == "" {
		prefix = defaultReplicationKeyPrefix
	}
	wmPrefix := make([]byte, 0, len(prefix)+4)
	wmPrefix = append(wmPrefix, prefix...)
	wmPrefix = append(wmPrefix, 0)
	wmPrefix = append(wmPrefix, "wm/"...)

	it, err := db.Iterator(wmPrefix, prefixUpperBound(wmPrefix))
	if err != nil {
		return fmt.Errorf("virtuallog: scan local replication watermarks: %w", err)
	}
	defer func() { _ = it.Close() }()

	for ; it.Valid(); it.Next() {
		k := it.Key()
		if len(k) < len(wmPrefix) {
			continue
		}
		foundPartID := string(k[len(wmPrefix):])
		if foundPartID != expectedPartitionID {
			return fmt.Errorf("%w: local DB watermark partition %q != configured %q", ErrInvalidConfig, foundPartID, expectedPartitionID)
		}
	}
	if err := it.Error(); err != nil {
		return fmt.Errorf("virtuallog: iterate local replication watermarks: %w", err)
	}
	return nil
}

func prefixUpperBound(prefix []byte) []byte {
	for i := len(prefix) - 1; i >= 0; i-- {
		if prefix[i] < 0xff {
			end := make([]byte, i+1)
			copy(end, prefix[:i+1])
			end[i]++
			return end
		}
	}
	return nil
}

// DB returns the underlying *treedb.DB owned by this PartitionHost.
//
// Low-level escape hatch: direct access bypasses PartitionHost role guards,
// point-in-time read locking (dbMu), and lifecycle coordination. Prefer
// Propose and Read for normal operations, and never mutate DB directly on a
// RoleFollower host.
func (h *PartitionHost) DB() *treedb.DB {
	return h.db
}

// Applier returns the underlying *replication.StateApplier.
//
// Low-level escape hatch: direct Apply calls bypass PartitionHost role guards
// and dbMu read serialization. Prefer Propose for writes; read-only helpers
// such as AppliedWatermark are safe to call from inside Read or ApplyFunc
// callbacks.
func (h *PartitionHost) Applier() *replication.StateApplier {
	return h.applier
}

// VirtualLog returns the currently attached *VirtualLog without acquiring
// opMu, making it safe to inspect from inside Propose ApplyFunc or Read
// callbacks.
//
// Low-level escape hatch: callers MUST NOT invoke epoch-mutating methods
// (Handoff/Promote/Demote/Close) directly on the returned VirtualLog behind
// PartitionHost's back.
func (h *PartitionHost) VirtualLog() *VirtualLog {
	return h.vlogPtr.Load()
}

// Role returns the current replication role of this PartitionHost
// (RolePrimary or RoleFollower) without acquiring opMu.
func (h *PartitionHost) Role() Role {
	return codeToRole(h.roleCode.Load())
}

// Watermark returns the persisted applied watermark from TreeDB.
func (h *PartitionHost) Watermark() (replication.Watermark, error) {
	h.opMu.Lock()
	defer h.opMu.Unlock()
	if h.closed || h.db == nil {
		return replication.Watermark{}, ErrClosed
	}
	return h.applier.AppliedWatermark(h.partitionID)
}

// CurrentETag returns the manifest ETag currently tracked for CAS-fenced
// ExportSnapshotCut operations without acquiring opMu.
func (h *PartitionHost) CurrentETag() string {
	if p := h.etagPtr.Load(); p != nil {
		return *p
	}
	return ""
}

// MountedSnapshotID returns the SnapshotID currently mounted or last published
// by this PartitionHost without acquiring opMu (empty if no snapshot has been
// mounted or published yet). Callers coordinating remote GC across active
// hybrid replicas can pass each replica's MountedSnapshotID into
// MaintenanceConfig.ActiveSnapshotIDs or objstore.GCOptions.PinnedSnapshotIDs.
func (h *PartitionHost) MountedSnapshotID() string {
	if p := h.snapIDPtr.Load(); p != nil {
		return *p
	}
	return ""
}

func (h *PartitionHost) setMountedSnapshotIDLocked(id string) {
	trimmed := strings.TrimSpace(id)
	h.snapIDPtr.Store(&trimmed)
}

// Propose appends a command envelope to the active Loglet, catches up any prior
// committed records in the epoch, and applies the command atomically through
// replication.StateApplier.
//
// When applyFn is nil (using the host's deterministic ApplyFunc), concurrent
// Propose calls on the same PartitionHost execute Loglet.Append concurrently
// under appendMu.RLock() so Raft proposals pipeline and S3 CAS writers coalesce
// into shared micro-batches, while local StateApplier mutations execute in
// strict log order under opMu -> dbMu.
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

	// Custom per-call applyFn overrides serialize under appendMu.Lock() so a
	// non-default callback is never bypassed by peer catch-up replay.
	if applyFn != nil {
		return h.proposeSerialized(ctx, idempotencyKey, payload, applyFn)
	}

	h.appendMu.RLock()
	defer h.appendMu.RUnlock()

	h.opMu.Lock()
	if h.closed {
		h.opMu.Unlock()
		return AppendResult{}, ErrClosed
	}
	if h.role != RolePrimary {
		h.opMu.Unlock()
		return AppendResult{}, ErrReadOnlyReplica
	}
	if h.vlog == nil {
		h.opMu.Unlock()
		return AppendResult{}, ErrNoActiveLoglet
	}
	fn := h.applyFn
	if fn == nil {
		h.opMu.Unlock()
		return AppendResult{}, fmt.Errorf("%w: applyFunc is nil", ErrInvalidConfig)
	}
	vlog := h.vlog
	activeLoglet := vlog.ActiveLoglet()
	epoch := vlog.Epoch()
	appliedWM, werr := h.applier.AppliedWatermark(h.partitionID)
	if werr != nil {
		h.opMu.Unlock()
		return AppendResult{}, werr
	}
	startFloor := uint64(0)
	if appliedWM.Epoch == epoch {
		startFloor = appliedWM.Index
	}
	h.nextAppendSeq++
	callerSeq := h.nextAppendSeq
	if h.activeAppends == nil {
		h.activeAppends = make(map[uint64]uint64)
	}
	h.activeAppends[callerSeq] = startFloor
	h.inFlightAppends++
	h.opMu.Unlock()

	defer func() {
		h.opMu.Lock()
		delete(h.activeAppends, callerSeq)
		if h.appendFinished != (dst.Chan[struct{}]{}) {
			h.appendFinished.Close()
			h.appendFinished = dst.Chan[struct{}]{}
		}
		h.pruneRecentResultsLocked()
		h.opMu.Unlock()
	}()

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

	committedWM, err := vlog.Append(ctx, env)

	h.opMu.Lock()
	h.inFlightAppends--
	if err != nil {
		if h.inFlightAppends == 0 {
			h.pokeLowestReadyApplyLocked()
		}
		h.opMu.Unlock()
		return AppendResult{}, err
	}
	if h.closed {
		if h.inFlightAppends == 0 {
			h.pokeLowestReadyApplyLocked()
		}
		h.opMu.Unlock()
		return AppendResult{}, ErrClosed
	}
	if h.role != RolePrimary {
		if h.inFlightAppends == 0 {
			h.pokeLowestReadyApplyLocked()
		}
		h.opMu.Unlock()
		return AppendResult{}, ErrReadOnlyReplica
	}
	if h.vlog == nil || h.vlog.Epoch() != committedWM.Epoch {
		if h.inFlightAppends == 0 {
			h.pokeLowestReadyApplyLocked()
		}
		h.opMu.Unlock()
		return AppendResult{}, ErrFenced
	}
	if curActive := h.vlog.ActiveLoglet(); curActive != nil {
		activeLoglet = curActive
	}
	env.Watermark = committedWM
	return h.applyCommittedProposeLocked(ctx, activeLoglet, env, fn)
}

func (h *PartitionHost) proposeSerialized(
	ctx context.Context,
	idempotencyKey string,
	payload []byte,
	applyFn replication.ApplyFunc,
) (AppendResult, error) {
	h.appendMu.Lock()
	defer h.appendMu.Unlock()

	h.opMu.Lock()
	defer h.opMu.Unlock()
	if h.closed {
		return AppendResult{}, ErrClosed
	}
	if h.role != RolePrimary {
		return AppendResult{}, ErrReadOnlyReplica
	}
	if h.vlog == nil {
		return AppendResult{}, ErrNoActiveLoglet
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

	if committedWM.Index > 1 {
		if err := h.replayFromLogletLocked(ctx, h.vlog.ActiveLoglet(), committedWM.Index-1); err != nil {
			return AppendResult{}, err
		}
	}

	res, err := h.applyEnvelopeLocked(ctx, env, applyFn)
	if err != nil {
		return AppendResult{}, err
	}
	out := AppendResult{
		Watermark: res.Watermark,
		Response:  res.Response,
		Duplicate: res.Duplicate,
	}
	return out, nil
}

// applyCommittedProposeLocked applies a committed envelope in strict log order
// for pipelined Propose callers. Caller MUST hold h.opMu; this method always
// releases h.opMu before returning.
func (h *PartitionHost) applyCommittedProposeLocked(
	ctx context.Context,
	activeLoglet Loglet,
	env replication.CommandEnvelope,
	fn replication.ApplyFunc,
) (AppendResult, error) {
	idx := env.Watermark.Index
	epoch := env.Watermark.Epoch

	appliedWM, err := h.applier.AppliedWatermark(h.partitionID)
	if err != nil {
		if h.inFlightAppends == 0 {
			h.pokeLowestReadyApplyLocked()
		}
		h.opMu.Unlock()
		return AppendResult{}, err
	}
	if appliedWM.Epoch > epoch {
		if h.inFlightAppends == 0 {
			h.pokeLowestReadyApplyLocked()
		}
		h.opMu.Unlock()
		return AppendResult{}, fmt.Errorf("%w: DB applied epoch %d > committed epoch %d", ErrStaleEpoch, appliedWM.Epoch, epoch)
	}
	if appliedWM.Epoch == epoch && idx <= appliedWM.Index {
		if cached, ok := h.consumeRecentResultLocked(epoch, idx); ok {
			if h.inFlightAppends == 0 {
				h.pokeLowestReadyApplyLocked()
			}
			h.opMu.Unlock()
			return cached, nil
		}
		res, aerr := h.applyEnvelopeLocked(ctx, env, fn)
		if h.inFlightAppends == 0 {
			h.pokeLowestReadyApplyLocked()
		}
		h.opMu.Unlock()
		if aerr != nil {
			return AppendResult{}, aerr
		}
		return AppendResult{
			Watermark: res.Watermark,
			Response:  res.Response,
			Duplicate: res.Duplicate,
		}, nil
	}

	expectedNext := uint64(1)
	if appliedWM.Epoch == epoch {
		expectedNext = appliedWM.Index + 1
	}

	// Fast path: next contiguous index ready right now.
	if idx == expectedNext {
		return h.applyNowAndDrainLocked(ctx, env, fn)
	}

	// Gap with no other local Propose in flight or waiting: replay immediately.
	_, duplicateSlot := h.readyApplies[idx]
	if (h.inFlightAppends == 0 && len(h.readyApplies) == 0) || duplicateSlot {
		if idx > 1 {
			if rerr := h.replayFromLogletLocked(ctx, activeLoglet, idx-1); rerr != nil {
				h.opMu.Unlock()
				return AppendResult{}, rerr
			}
		}
		return h.applyNowAndDrainLocked(ctx, env, fn)
	}

	// Park in readyApplies so the lower-index peer (typically microseconds away
	// from acquiring opMu) can apply us in-order with zero ReadRange RPCs.
	req := &proposeApplyReq{
		ctx:  ctx,
		env:  env,
		fn:   fn,
		done: dst.MakeChan[readyApplyOutcome](h.world, 1),
		poke: dst.MakeChan[struct{}](h.world, 1),
	}
	h.readyApplies[idx] = req
	if h.inFlightAppends == 0 {
		h.pokeLowestReadyApplyLocked()
	}
	h.opMu.Unlock()

	timer := h.world.NewTimer(proposeApplyFallbackTimeout)
	defer timer.Stop()

	for {
		var (
			timedOut bool
			gotDone  bool
			doneOut  readyApplyOutcome
			canceled bool
		)
		dst.Select(h.world,
			dst.OnRecv(req.done, func(out readyApplyOutcome, _ bool) {
				gotDone = true
				doneOut = out
			}),
			dst.OnRecv(req.poke, func(struct{}, bool) {
				timedOut = false
			}),
			dst.OnRecv(timer.C, func(time.Time, bool) {
				timedOut = true
			}),
			dst.OnDone(ctx, func() {
				canceled = true
			}),
		)
		if gotDone {
			return doneOut.res, doneOut.err
		}
		if canceled {
			h.opMu.Lock()
			if out, _, got := req.done.TryRecv(); got {
				h.opMu.Unlock()
				return out.res, out.err
			}
			if cur, ok := h.readyApplies[idx]; ok && cur == req {
				delete(h.readyApplies, idx)
				if h.inFlightAppends == 0 {
					h.pokeLowestReadyApplyLocked()
				}
			}
			h.opMu.Unlock()
			return AppendResult{}, ctx.Err()
		}

		h.opMu.Lock()
		if out, _, got := req.done.TryRecv(); got {
			h.opMu.Unlock()
			return out.res, out.err
		}
		if h.closed {
			if cur, ok := h.readyApplies[idx]; ok && cur == req {
				delete(h.readyApplies, idx)
			}
			h.opMu.Unlock()
			return AppendResult{}, ErrClosed
		}
		curWM, werr := h.applier.AppliedWatermark(h.partitionID)
		if werr != nil {
			if cur, ok := h.readyApplies[idx]; ok && cur == req {
				delete(h.readyApplies, idx)
			}
			if h.inFlightAppends == 0 {
				h.pokeLowestReadyApplyLocked()
			}
			h.opMu.Unlock()
			return AppendResult{}, werr
		}
		if curWM.Epoch == epoch && idx <= curWM.Index {
			if cur, ok := h.readyApplies[idx]; ok && cur == req {
				delete(h.readyApplies, idx)
			}
			if cached, ok := h.consumeRecentResultLocked(epoch, idx); ok {
				if h.inFlightAppends == 0 {
					h.pokeLowestReadyApplyLocked()
				}
				h.opMu.Unlock()
				return cached, nil
			}
			res, aerr := h.applyEnvelopeLocked(ctx, env, fn)
			if h.inFlightAppends == 0 {
				h.pokeLowestReadyApplyLocked()
			}
			h.opMu.Unlock()
			if aerr != nil {
				return AppendResult{}, aerr
			}
			return AppendResult{
				Watermark: res.Watermark,
				Response:  res.Response,
				Duplicate: res.Duplicate,
			}, nil
		}
		curExpected := uint64(1)
		if curWM.Epoch == epoch {
			curExpected = curWM.Index + 1
		}
		if idx == curExpected {
			delete(h.readyApplies, idx)
			return h.applyNowAndDrainLocked(ctx, env, fn)
		}

		minIdx := h.minReadyApplyIndexLocked()
		if minIdx == idx && (h.inFlightAppends == 0 || timedOut) {
			delete(h.readyApplies, idx)
			if idx > 1 {
				if rerr := h.replayFromLogletLocked(ctx, activeLoglet, idx-1); rerr != nil {
					if h.inFlightAppends == 0 {
						h.pokeLowestReadyApplyLocked()
					}
					h.opMu.Unlock()
					return AppendResult{}, rerr
				}
			}
			return h.applyNowAndDrainLocked(ctx, env, fn)
		}
		if minIdx > 0 && minIdx < idx && (h.inFlightAppends == 0 || timedOut) {
			h.pokeReadyApplyLocked(minIdx)
		}
		h.opMu.Unlock()
		if timedOut {
			timer.Reset(proposeApplyFallbackTimeout)
		}
	}
}

// applyNowAndDrainLocked applies env, drains any strictly contiguous waiters in
// h.readyApplies, pokes the next lowest waiter if no appends remain in flight,
// and releases h.opMu before returning.
func (h *PartitionHost) applyNowAndDrainLocked(
	ctx context.Context,
	env replication.CommandEnvelope,
	fn replication.ApplyFunc,
) (AppendResult, error) {
	epoch := env.Watermark.Epoch
	if h.canBatchEnvelopeLocked(env) && (ctx == nil || ctx.Err() == nil) {
		var waiters []*proposeApplyReq
		peekIdx := env.Watermark.Index + 1
		for 1+len(waiters) < maxApplyBatch {
			req, ok := h.readyApplies[peekIdx]
			if !ok || req.env.Watermark.Epoch != epoch {
				break
			}
			// Never delete a cancelled waiter while peeking; leave it for
			// drainContiguousReadyAppliesLocked to handle in strict log order.
			if req.ctx != nil && req.ctx.Err() != nil {
				break
			}
			if !h.canBatchApply(req.env) {
				break
			}
			waiters = append(waiters, req)
			peekIdx++
		}
		if len(waiters) > 0 {
			envs := make([]replication.CommandEnvelope, 1+len(waiters))
			envs[0] = env
			for i, w := range waiters {
				delete(h.readyApplies, w.env.Watermark.Index)
				envs[i+1] = w.env
			}
			results, err := h.applyBatchEnvelopesLocked(ctx, envs, fn)
			if err == nil {
				out := AppendResult{
					Watermark: results[0].Watermark,
					Response:  results[0].Response,
					Duplicate: results[0].Duplicate,
				}
				for i, w := range waiters {
					r := results[i+1]
					w.done.Send(readyApplyOutcome{
						res: AppendResult{
							Watermark: r.Watermark,
							Response:  r.Response,
							Duplicate: r.Duplicate,
						},
					})
				}
				lastBatchIdx := waiters[len(waiters)-1].env.Watermark.Index
				h.drainContiguousReadyAppliesLocked(epoch, lastBatchIdx)
				if h.inFlightAppends == 0 {
					h.pokeLowestReadyApplyLocked()
				}
				h.opMu.Unlock()
				return out, nil
			}

			// Multi-item batch failed (nothing committed): fall back to strict
			// sequential 1-by-1 apply using each item's own ctx so a cancelled
			// or failing entry never fails healthy earlier or later waiters.
			headRes, headErr := h.applyEnvelopeLocked(ctx, env, fn)
			if headErr != nil {
				h.restoreOrAbortWaitersLocked(waiters, errors.Is(headErr, ErrClosed))
				if h.inFlightAppends == 0 {
					h.pokeLowestReadyApplyLocked()
				}
				h.opMu.Unlock()
				return AppendResult{}, headErr
			}
			out := AppendResult{
				Watermark: headRes.Watermark,
				Response:  headRes.Response,
				Duplicate: headRes.Duplicate,
			}
			lastAppliedIdx := env.Watermark.Index
			allApplied := true
			for i, w := range waiters {
				if w.ctx != nil && w.ctx.Err() != nil {
					w.done.Send(readyApplyOutcome{err: w.ctx.Err()})
					h.restoreOrAbortWaitersLocked(waiters[i+1:], false)
					allApplied = false
					break
				}
				wRes, wErr := h.applyEnvelopeLocked(w.ctx, w.env, w.fn)
				if wErr != nil {
					w.done.Send(readyApplyOutcome{err: wErr})
					h.restoreOrAbortWaitersLocked(waiters[i+1:], errors.Is(wErr, ErrClosed))
					allApplied = false
					break
				}
				w.done.Send(readyApplyOutcome{
					res: AppendResult{
						Watermark: wRes.Watermark,
						Response:  wRes.Response,
						Duplicate: wRes.Duplicate,
					},
				})
				lastAppliedIdx = w.env.Watermark.Index
			}
			if allApplied {
				h.drainContiguousReadyAppliesLocked(epoch, lastAppliedIdx)
			}
			if h.inFlightAppends == 0 {
				h.pokeLowestReadyApplyLocked()
			}
			h.opMu.Unlock()
			return out, nil
		}
	}

	res, err := h.applyEnvelopeLocked(ctx, env, fn)
	if err != nil {
		if h.inFlightAppends == 0 {
			h.pokeLowestReadyApplyLocked()
		}
		h.opMu.Unlock()
		return AppendResult{}, err
	}
	out := AppendResult{
		Watermark: res.Watermark,
		Response:  res.Response,
		Duplicate: res.Duplicate,
	}
	h.drainContiguousReadyAppliesLocked(epoch, env.Watermark.Index)
	if h.inFlightAppends == 0 {
		h.pokeLowestReadyApplyLocked()
	}
	h.opMu.Unlock()
	return out, nil
}

// drainContiguousReadyAppliesLocked applies strictly contiguous ready Propose
// waiters starting at lastAppliedIdx+1 while holding h.opMu.
func (h *PartitionHost) drainContiguousReadyAppliesLocked(epoch, lastAppliedIdx uint64) {
	nextIdx := lastAppliedIdx + 1
	for {
		req, ok := h.readyApplies[nextIdx]
		if !ok {
			return
		}
		if req.env.Watermark.Epoch != epoch {
			return
		}
		if req.ctx != nil && req.ctx.Err() != nil {
			delete(h.readyApplies, nextIdx)
			req.done.Send(readyApplyOutcome{err: req.ctx.Err()})
			return
		}
		if h.canBatchEnvelopeLocked(req.env) {
			batchReqs := []*proposeApplyReq{req}
			peekIdx := nextIdx + 1
			for len(batchReqs) < maxApplyBatch {
				nextReq, exists := h.readyApplies[peekIdx]
				if !exists || nextReq.env.Watermark.Epoch != epoch {
					break
				}
				// Never delete a cancelled waiter while peeking.
				if nextReq.ctx != nil && nextReq.ctx.Err() != nil {
					break
				}
				if !h.canBatchApply(nextReq.env) {
					break
				}
				batchReqs = append(batchReqs, nextReq)
				peekIdx++
			}
			if len(batchReqs) > 1 {
				envs := make([]replication.CommandEnvelope, len(batchReqs))
				for i, r := range batchReqs {
					delete(h.readyApplies, r.env.Watermark.Index)
					envs[i] = r.env
				}
				results, err := h.applyBatchEnvelopesLocked(req.ctx, envs, req.fn)
				if err == nil {
					for i, r := range batchReqs {
						res := results[i]
						r.done.Send(readyApplyOutcome{
							res: AppendResult{
								Watermark: res.Watermark,
								Response:  res.Response,
								Duplicate: res.Duplicate,
							},
						})
					}
					nextIdx = batchReqs[len(batchReqs)-1].env.Watermark.Index + 1
					continue
				}
				for i, r := range batchReqs {
					if r.ctx != nil && r.ctx.Err() != nil {
						r.done.Send(readyApplyOutcome{err: r.ctx.Err()})
						h.restoreOrAbortWaitersLocked(batchReqs[i+1:], false)
						return
					}
					res, aerr := h.applyEnvelopeLocked(r.ctx, r.env, r.fn)
					if aerr != nil {
						r.done.Send(readyApplyOutcome{err: aerr})
						h.restoreOrAbortWaitersLocked(batchReqs[i+1:], errors.Is(aerr, ErrClosed))
						return
					}
					r.done.Send(readyApplyOutcome{
						res: AppendResult{
							Watermark: res.Watermark,
							Response:  res.Response,
							Duplicate: res.Duplicate,
						},
					})
				}
				nextIdx = batchReqs[len(batchReqs)-1].env.Watermark.Index + 1
				continue
			}
		}

		delete(h.readyApplies, nextIdx)
		res, err := h.applyEnvelopeLocked(req.ctx, req.env, req.fn)
		if err != nil {
			req.done.Send(readyApplyOutcome{err: err})
			return
		}
		out := AppendResult{
			Watermark: res.Watermark,
			Response:  res.Response,
			Duplicate: res.Duplicate,
		}
		req.done.Send(readyApplyOutcome{res: out})
		nextIdx++
	}
}

func (h *PartitionHost) restoreOrAbortWaitersLocked(waiters []*proposeApplyReq, closedErr bool) {
	if len(waiters) == 0 {
		return
	}
	if h.closed || closedErr {
		for _, w := range waiters {
			w.done.Send(readyApplyOutcome{err: ErrClosed})
		}
		return
	}
	for _, w := range waiters {
		h.readyApplies[w.env.Watermark.Index] = w
	}
}

func (h *PartitionHost) minReadyApplyIndexLocked() uint64 {
	var minIdx uint64
	for idx := range h.readyApplies {
		if minIdx == 0 || idx < minIdx {
			minIdx = idx
		}
	}
	return minIdx
}

func (h *PartitionHost) pokeReadyApplyLocked(idx uint64) {
	if req, ok := h.readyApplies[idx]; ok {
		req.poke.TrySend(struct{}{})
	}
}

func (h *PartitionHost) pokeLowestReadyApplyLocked() {
	if minIdx := h.minReadyApplyIndexLocked(); minIdx > 0 {
		h.pokeReadyApplyLocked(minIdx)
	}
}

func (h *PartitionHost) abortReadyAppliesLocked(err error) {
	if len(h.readyApplies) == 0 {
		return
	}
	indices := make([]uint64, 0, len(h.readyApplies))
	for idx := range h.readyApplies {
		indices = append(indices, idx)
	}
	slices.Sort(indices)
	for _, idx := range indices {
		req := h.readyApplies[idx]
		delete(h.readyApplies, idx)
		req.done.TrySend(readyApplyOutcome{err: err})
	}
}

// recordRecentResultLocked retains the exact ApplyResult for an entry replayed
// ahead of an in-flight pipelined Propose caller so that caller never loses its
// original Response or Duplicate=false outcome even if hundreds/thousands of
// subsequent records apply before its Loglet.Append acknowledgement returns.
// Entries are only retained while at least one active Propose caller has a
// startFloor strictly below idx, and are pruned immediately as callers finish.
func (h *PartitionHost) recordRecentResultLocked(epoch, idx uint64, res AppendResult) {
	if epoch == 0 || idx == 0 {
		return
	}
	if len(h.activeAppends) == 0 {
		clear(h.recentResults)
		return
	}
	minFloor, hasActive := h.minActiveAppendFloorLocked()
	if !hasActive || idx <= minFloor {
		return
	}
	if h.recentResults == nil {
		h.recentResults = make(map[uint64]AppendResult)
	}
	if h.recentEpoch != epoch {
		clear(h.recentResults)
		h.recentEpoch = epoch
	}
	cp := res
	if len(res.Response) > 0 {
		cp.Response = append([]byte(nil), res.Response...)
	}
	h.recentResults[idx] = cp
}

func (h *PartitionHost) consumeRecentResultLocked(epoch, idx uint64) (AppendResult, bool) {
	if h.recentEpoch != epoch || h.recentResults == nil {
		return AppendResult{}, false
	}
	res, ok := h.recentResults[idx]
	if !ok {
		return AppendResult{}, false
	}
	delete(h.recentResults, idx)
	if len(res.Response) > 0 {
		res.Response = append([]byte(nil), res.Response...)
	}
	return res, true
}

func (h *PartitionHost) minActiveAppendFloorLocked() (uint64, bool) {
	if len(h.activeAppends) == 0 {
		return 0, false
	}
	var (
		minFloor uint64
		first    = true
	)
	for _, floor := range h.activeAppends {
		if first || floor < minFloor {
			minFloor = floor
			first = false
		}
	}
	return minFloor, true
}

func (h *PartitionHost) pruneRecentResultsLocked() {
	if len(h.recentResults) == 0 {
		return
	}
	minFloor, hasActive := h.minActiveAppendFloorLocked()
	if !hasActive {
		clear(h.recentResults)
		return
	}
	for idx := range h.recentResults {
		if idx <= minFloor {
			delete(h.recentResults, idx)
		}
	}
}

// applyEnvelopeLocked serializes StateApplier mutations against concurrent
// Read callbacks via dbMu.Lock() so Read sees consistent point-in-time views.
func (h *PartitionHost) applyEnvelopeLocked(
	ctx context.Context,
	env replication.CommandEnvelope,
	fn replication.ApplyFunc,
) (replication.ApplyResult, error) {
	h.dbMu.Lock()
	defer h.dbMu.Unlock()
	if h.dbClosed || h.db == nil {
		return replication.ApplyResult{}, ErrClosed
	}
	return h.applier.Apply(ctx, env, fn)
}

func (h *PartitionHost) activeBatchApplierLocked() replication.BatchApplier {
	if h.batchApplierOverride != nil {
		return h.batchApplierOverride
	}
	if h.applier == nil {
		return nil
	}
	if ba, ok := any(h.applier).(replication.BatchApplier); ok {
		return ba
	}
	return nil
}

func (h *PartitionHost) canBatchEnvelopeLocked(env replication.CommandEnvelope) bool {
	return h.canBatchApply != nil && h.activeBatchApplierLocked() != nil && h.canBatchApply(env)
}

// applyBatchEnvelopesLocked serializes a multi-envelope StateApplier.ApplyBatch
// mutation against concurrent Read callbacks via dbMu.Lock() (preserving the
// strict opMu -> dbMu lock order) so Read sees consistent point-in-time views.
// Caller MUST hold h.opMu.
func (h *PartitionHost) applyBatchEnvelopesLocked(
	ctx context.Context,
	envs []replication.CommandEnvelope,
	fn replication.ApplyFunc,
) ([]replication.ApplyResult, error) {
	if len(envs) == 0 {
		return nil, nil
	}
	h.dbMu.Lock()
	defer h.dbMu.Unlock()
	if h.dbClosed || h.db == nil {
		return nil, ErrClosed
	}
	ba := h.activeBatchApplierLocked()
	if ba == nil {
		return nil, errors.ErrUnsupported
	}
	results, err := ba.ApplyBatch(ctx, envs, fn)
	if err != nil {
		return nil, err
	}
	if len(results) != len(envs) {
		return nil, fmt.Errorf("virtuallog: batch applier returned %d results for %d envelopes", len(results), len(envs))
	}
	return results, nil
}

// applyReplayRunLocked applies a contiguous run of batchable envelopes during
// replay or follower drain while holding h.opMu. Multi-envelope runs use
// applyBatchEnvelopesLocked and fall back to sequential applyEnvelopeLocked on
// error, invoking onApplied in strict log order for every committed envelope.
func (h *PartitionHost) applyReplayRunLocked(
	ctx context.Context,
	envs []replication.CommandEnvelope,
	fn replication.ApplyFunc,
	onApplied func(env replication.CommandEnvelope, res replication.ApplyResult),
) error {
	if len(envs) == 0 {
		return nil
	}
	if len(envs) == 1 {
		res, err := h.applyEnvelopeLocked(ctx, envs[0], fn)
		if err != nil {
			return fmt.Errorf("virtuallog: replay apply epoch %d index %d: %w", envs[0].Watermark.Epoch, envs[0].Watermark.Index, err)
		}
		if onApplied != nil {
			onApplied(envs[0], res)
		}
		return nil
	}
	results, err := h.applyBatchEnvelopesLocked(ctx, envs, fn)
	if err == nil {
		if onApplied != nil {
			for i, env := range envs {
				onApplied(env, results[i])
			}
		}
		return nil
	}
	for _, env := range envs {
		res, applyErr := h.applyEnvelopeLocked(ctx, env, fn)
		if applyErr != nil {
			return fmt.Errorf("virtuallog: replay apply epoch %d index %d: %w", env.Watermark.Epoch, env.Watermark.Index, applyErr)
		}
		if onApplied != nil {
			onApplied(env, res)
		}
	}
	return nil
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
	if h.role != RolePrimary {
		return nil, "", ErrReadOnlyReplica
	}
	return h.checkpointCutLocked(ctx)
}

func (h *PartitionHost) checkpointCutLocked(ctx context.Context) (*objstore.SnapshotManifest, string, error) {
	if !h.ownsDB {
		return nil, "", fmt.Errorf("%w: %w: cannot export whole-DB snapshot cut on SharedDB host", ErrInvalidConfig, errors.ErrUnsupported)
	}
	if h.backend == nil {
		return nil, "", fmt.Errorf("%w: objstore backend is nil", ErrInvalidConfig)
	}
	if h.pendingGCRefresh {
		if err := h.reconcilePendingGCRefreshLocked(ctx); err != nil {
			return nil, "", err
		}
	}
	wm, err := h.applier.AppliedWatermark(h.partitionID)
	if err != nil {
		return nil, "", err
	}
	if wm.Index == 0 {
		return nil, "", fmt.Errorf("%w: cannot checkpoint empty partition with index 0", replication.ErrInvalidWatermark)
	}

	if h.remoteHandle != nil {
		return h.checkpointCutHybridLocked(ctx, wm)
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
	if objstore.SupportsConditional(h.backend) {
		h.expectedETag = newETag
		etagCopy := newETag
		h.etagPtr.Store(&etagCopy)
		h.vlog.UpdateManifestETag(newETag)
	} else {
		h.expectedETag = ""
		empty := ""
		h.etagPtr.Store(&empty)
		h.vlog.UpdateManifestETag("")
	}
	h.lastManifest = cloneSnapshotManifest(manifest)
	h.setMountedSnapshotIDLocked(manifest.SnapshotID)
	return cloneSnapshotManifest(manifest), newETag, nil
}

// reconcilePendingGCRefreshLocked atomically re-reads <prefix>/manifest.json
// after a previous RunRemoteGC call may have mutated GCGeneration/ETag,
// verifying that SnapshotID, MetaSHA256, PartitionID, and consensus watermark
// still match the pre-GC manifest (failing closed with ErrFenced on any
// competing publication) before refreshing h.expectedETag and clearing
// h.pendingGCRefresh.
//
// Caller MUST hold h.opMu.
func (h *PartitionHost) reconcilePendingGCRefreshLocked(ctx context.Context) error {
	if !h.pendingGCRefresh {
		return nil
	}
	if h.backend == nil || !objstore.SupportsConditional(h.backend) {
		h.pendingGCRefresh = false
		h.pendingGCManifest = nil
		return nil
	}
	gwe, ok := h.backend.(objstore.GetWithETagBackend)
	if !ok {
		return fmt.Errorf("%w: %w: conditional backend does not implement GetWithETagBackend for atomic GC ETag refresh", ErrInvalidConfig, errors.ErrUnsupported)
	}
	expected := h.pendingGCManifest
	if expected == nil {
		expected = h.lastManifest
	}
	if expected == nil {
		return fmt.Errorf("%w: missing baseline manifest for pending GC ETag reconciliation", ErrFenced)
	}

	manifestKey := joinObjstoreKey(h.prefix, objstore.DefaultManifestFileName)
	postRaw, postETag, err := gwe.GetWithETag(ctx, manifestKey)
	if err != nil {
		if errors.Is(err, objstore.ErrNotFound) {
			return fmt.Errorf("%w: remote manifest %q missing during GC ETag reconciliation: %w", ErrFenced, manifestKey, err)
		}
		return fmt.Errorf("virtuallog: reconcile post-GC manifest %q: %w", manifestKey, err)
	}
	postETag = strings.TrimSpace(postETag)
	if postETag == "" {
		return fmt.Errorf("%w: post-GC reconciliation returned empty ETag for %q", ErrInvalidConfig, manifestKey)
	}

	var postManifest objstore.SnapshotManifest
	if err := json.Unmarshal(postRaw, &postManifest); err != nil {
		return fmt.Errorf("virtuallog: post-GC decode manifest %q: %w", manifestKey, err)
	}
	if !manifestIdentityMatches(&postManifest, expected) {
		return fmt.Errorf(
			"%w: post-GC manifest %q changed concurrently (expected snapshot=%q epoch=%d index=%d; got snapshot=%q epoch=%d index=%d)",
			ErrFenced, manifestKey,
			expected.SnapshotID, expected.ConsensusEpoch, expected.ConsensusIndex,
			postManifest.SnapshotID, postManifest.ConsensusEpoch, postManifest.ConsensusIndex,
		)
	}
	if leaseID := strings.TrimSpace(postManifest.GCLeaseID); leaseID != "" {
		rawExp := strings.TrimSpace(postManifest.GCLeaseExpiresAtUTC)
		if rawExp == "" {
			return fmt.Errorf("%w: post-GC manifest %q still holds active lease %q", ErrFenced, manifestKey, leaseID)
		}
		exp, perr := time.Parse(time.RFC3339Nano, rawExp)
		if perr != nil || h.world.Now().UTC().Before(exp.UTC()) {
			return fmt.Errorf("%w: post-GC manifest %q still holds active lease %q until %s", ErrFenced, manifestKey, leaseID, rawExp)
		}
	}

	h.expectedETag = postETag
	etagCopy := postETag
	h.etagPtr.Store(&etagCopy)
	if h.vlog != nil {
		h.vlog.UpdateManifestETag(postETag)
	}
	if h.lastManifest != nil && manifestIdentityMatches(h.lastManifest, &postManifest) {
		h.lastManifest.GCGeneration = postManifest.GCGeneration
		h.lastManifest.GCLeaseID = ""
		h.lastManifest.GCLeaseExpiresAtUTC = ""
	} else {
		h.lastManifest = cloneSnapshotManifest(&postManifest)
	}
	h.setMountedSnapshotIDLocked(postManifest.SnapshotID)
	h.pendingGCRefresh = false
	h.pendingGCManifest = nil
	return nil
}

// RunRemoteGC executes reachability-based remote garbage collection
// (objstore.GarbageCollectRemote) serialized under PartitionHost's operation
// lock so GC never races with CheckpointCut or epoch switches.
//
// Because objstore.GarbageCollectRemote monotonically bumps GCGeneration on
// <prefix>/manifest.json (changing its ETag), RunRemoteGC atomically verifies
// manifest identity before and after GC via GetWithETagBackend and refreshes
// the host's tracked ExpectedETag using a bounded non-canceled cleanup context
// (retaining a reconcilable pending-GC state if the cleanup fetch fails
// transiently) so interrupted GC runs never permanently self-fence the owner
// while competing snapshot publications still fail closed with ErrFenced.
func (h *PartitionHost) RunRemoteGC(ctx context.Context, opts objstore.GCOptions) (objstore.GCStats, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return objstore.GCStats{}, err
	}

	h.opMu.Lock()
	defer h.opMu.Unlock()
	if h.closed {
		return objstore.GCStats{}, ErrClosed
	}
	if h.role != RolePrimary {
		return objstore.GCStats{}, ErrReadOnlyReplica
	}
	if h.backend == nil || strings.TrimSpace(h.prefix) == "" {
		return objstore.GCStats{}, fmt.Errorf("%w: RunRemoteGC requires non-nil Backend and non-empty Prefix", ErrInvalidConfig)
	}
	if mk := strings.TrimSpace(opts.ManifestKey); mk != "" && mk != objstore.DefaultManifestFileName {
		return objstore.GCStats{}, fmt.Errorf("%w: GCOptions.ManifestKey %q must be empty or %q", ErrInvalidConfig, mk, objstore.DefaultManifestFileName)
	}

	if h.pendingGCRefresh {
		if err := h.reconcilePendingGCRefreshLocked(ctx); err != nil {
			return objstore.GCStats{}, err
		}
	}

	manifestKey := joinObjstoreKey(h.prefix, objstore.DefaultManifestFileName)
	supportsCond := objstore.SupportsConditional(h.backend)
	var preManifest *objstore.SnapshotManifest

	if supportsCond {
		gwe, ok := h.backend.(objstore.GetWithETagBackend)
		if !ok {
			return objstore.GCStats{}, fmt.Errorf("%w: %w: conditional backend does not implement GetWithETagBackend for atomic GC ETag refresh", ErrInvalidConfig, errors.ErrUnsupported)
		}
		preRaw, preETag, err := gwe.GetWithETag(ctx, manifestKey)
		if errors.Is(err, objstore.ErrNotFound) {
			if h.expectedETag == "" && h.lastManifest == nil {
				return objstore.GCStats{}, nil
			}
			return objstore.GCStats{}, fmt.Errorf("%w: remote manifest %q missing while host tracks ETag %q: %w", ErrFenced, manifestKey, h.expectedETag, err)
		}
		if err != nil {
			return objstore.GCStats{}, fmt.Errorf("virtuallog: pre-GC fetch manifest %q: %w", manifestKey, err)
		}
		preETag = strings.TrimSpace(preETag)
		if !etagsEqual(preETag, h.expectedETag) {
			return objstore.GCStats{}, fmt.Errorf("%w: pre-GC manifest %q ETag %s != host expected %s", ErrFenced, manifestKey, preETag, h.expectedETag)
		}
		var decoded objstore.SnapshotManifest
		if err := json.Unmarshal(preRaw, &decoded); err != nil {
			return objstore.GCStats{}, fmt.Errorf("virtuallog: pre-GC decode manifest %q: %w", manifestKey, err)
		}
		if decoded.PartitionID != h.partitionID {
			return objstore.GCStats{}, fmt.Errorf("%w: pre-GC manifest partition %q != host partition %q", ErrInvalidConfig, decoded.PartitionID, h.partitionID)
		}
		preManifest = &decoded
		h.pendingGCRefresh = true
		h.pendingGCManifest = cloneSnapshotManifest(preManifest)
	} else {
		if _, err := h.backend.Stat(ctx, manifestKey); errors.Is(err, objstore.ErrNotFound) {
			if h.expectedETag == "" && h.lastManifest == nil {
				return objstore.GCStats{}, nil
			}
			return objstore.GCStats{}, fmt.Errorf("%w: remote manifest %q missing: %w", ErrFenced, manifestKey, err)
		} else if err != nil {
			return objstore.GCStats{}, fmt.Errorf("virtuallog: pre-GC stat manifest %q: %w", manifestKey, err)
		}
	}

	gcOpts := opts
	gcOpts.ManifestKey = objstore.DefaultManifestFileName
	var selfPin []string
	if preManifest != nil && strings.TrimSpace(preManifest.SnapshotID) != "" {
		selfPin = []string{preManifest.SnapshotID}
	} else if h.lastManifest != nil && strings.TrimSpace(h.lastManifest.SnapshotID) != "" {
		selfPin = []string{h.lastManifest.SnapshotID}
	}
	gcOpts.PinnedSnapshotIDs = mergePinnedSnapshotIDs(opts.PinnedSnapshotIDs, selfPin)
	stats, gcErr := objstore.GarbageCollectRemote(ctx, h.backend, h.prefix, gcOpts)

	if supportsCond {
		refreshCtx, cancel := dst.WithTimeout(h.world, context.WithoutCancel(ctx), defaultGCRefreshTimeout)
		defer cancel()
		refreshErr := h.reconcilePendingGCRefreshLocked(refreshCtx)
		if gcErr != nil {
			return stats, gcErr
		}
		if refreshErr != nil {
			return stats, refreshErr
		}
	}

	return stats, gcErr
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

	h.transitionMu.Lock()
	defer h.transitionMu.Unlock()

	h.appendMu.Lock()
	defer h.appendMu.Unlock()

	h.opMu.Lock()
	if h.closed {
		h.opMu.Unlock()
		return EpochDescriptor{}, ErrClosed
	}
	if h.role != RolePrimary {
		h.opMu.Unlock()
		return EpochDescriptor{}, ErrReadOnlyReplica
	}
	noBackend := h.backend == nil
	var activeLoglet Loglet
	if noBackend {
		curWM, err := h.applier.AppliedWatermark(h.partitionID)
		if err != nil {
			h.opMu.Unlock()
			return EpochDescriptor{}, err
		}
		if curWM.Index > 0 {
			h.opMu.Unlock()
			return EpochDescriptor{}, fmt.Errorf("%w: cannot export snapshot cut during epoch switch without objstore backend", ErrInvalidConfig)
		}
		if h.vlog != nil {
			activeLoglet = h.vlog.ActiveLoglet()
		}
	}
	h.opMu.Unlock()

	if noBackend && activeLoglet != nil {
		logWM, err := activeLoglet.Watermark(ctx)
		if err != nil {
			return EpochDescriptor{}, fmt.Errorf("virtuallog: check active loglet watermark before epoch switch: %w", err)
		}
		if logWM.Index > 0 {
			return EpochDescriptor{}, fmt.Errorf("%w: cannot export snapshot cut during epoch switch without objstore backend (active loglet has committed index %d)", ErrInvalidConfig, logWM.Index)
		}
	}

	h.opMu.Lock()
	defer h.opMu.Unlock()
	if h.closed {
		return EpochDescriptor{}, ErrClosed
	}
	if h.role != RolePrimary {
		return EpochDescriptor{}, ErrReadOnlyReplica
	}
	if h.backend == nil {
		curWM, err := h.applier.AppliedWatermark(h.partitionID)
		if err != nil {
			return EpochDescriptor{}, err
		}
		if curWM.Index > 0 {
			return EpochDescriptor{}, fmt.Errorf("%w: cannot export snapshot cut during epoch switch without objstore backend", ErrInvalidConfig)
		}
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
		reachedMax := false
		var pending []replication.CommandEnvelope
		onApplied := func(env replication.CommandEnvelope, res replication.ApplyResult) {
			h.recordRecentResultLocked(env.Watermark.Epoch, env.Watermark.Index, AppendResult{
				Watermark: res.Watermark,
				Response:  res.Response,
				Duplicate: res.Duplicate,
			})
			progressed = true
		}
		flushPending := func() error {
			if len(pending) == 0 {
				return nil
			}
			ferr := h.applyReplayRunLocked(ctx, pending, h.applyFn, onApplied)
			pending = pending[:0]
			return ferr
		}

		for _, rec := range recs {
			if rec.Watermark.Index < fromIndex {
				continue
			}
			if maxIndex > 0 && rec.Watermark.Index > maxIndex {
				reachedMax = true
				break
			}
			if h.applyFn == nil {
				if ferr := flushPending(); ferr != nil {
					return ferr
				}
				return fmt.Errorf("%w: cannot replay record at index %d without ApplyFunc", ErrInvalidConfig, rec.Watermark.Index)
			}

			env, decErr := envelopeFromRecord(rec)
			if decErr != nil {
				if ferr := flushPending(); ferr != nil {
					return ferr
				}
				return decErr
			}
			if err := validateRecordEnvelope(env, h.partitionID, logletEpoch); err != nil {
				if ferr := flushPending(); ferr != nil {
					return ferr
				}
				return err
			}

			if h.canBatchEnvelopeLocked(env) {
				pending = append(pending, env)
				fromIndex = rec.Watermark.Index + 1
				if len(pending) >= maxApplyBatch {
					if ferr := flushPending(); ferr != nil {
						return ferr
					}
				}
				continue
			}

			if ferr := flushPending(); ferr != nil {
				return ferr
			}
			res, err := h.applyEnvelopeLocked(ctx, env, h.applyFn)
			if err != nil {
				return fmt.Errorf("virtuallog: replay apply epoch %d index %d: %w", env.Watermark.Epoch, env.Watermark.Index, err)
			}
			onApplied(env, res)
			fromIndex = rec.Watermark.Index + 1
		}
		if ferr := flushPending(); ferr != nil {
			return ferr
		}
		if reachedMax {
			return nil
		}
		if !progressed {
			return nil
		}
		if maxIndex > 0 && fromIndex > maxIndex {
			return nil
		}
	}
}

// Close stops any active background tailer, closes the VirtualLog (and its
// active Loglet), and closes the local *treedb.DB.
func (h *PartitionHost) Close() error {
	return h.closeHost(false)
}

func (h *PartitionHost) closeHost(localOnly bool) error {
	h.tailMu.Lock()
	h.opMu.Lock()
	if h.closed {
		done := h.closeDone
		h.opMu.Unlock()
		h.tailMu.Unlock()
		if done != (dst.Chan[struct{}]{}) {
			_, _ = done.Recv()
		}
		return nil
	}
	h.closed = true
	h.abortReadyAppliesLocked(ErrClosed)
	h.opMu.Unlock()

	cancel := h.tailCancel
	tailDone := h.tailDone
	h.tailCancel = nil
	h.tailRunning = false
	h.tailErrGen++
	clear(h.tailErrQueue)
	h.tailErrQueue = h.tailErrQueue[:0]
	h.tailMu.Unlock()

	defer func() {
		if h.closeDone != (dst.Chan[struct{}]{}) {
			h.closeDone.Close()
		}
	}()

	// Stop background tailing strictly outside opMu.
	if cancel != nil {
		cancel()
	}
	if tailDone != (dst.Chan[struct{}]{}) {
		_, _ = tailDone.Recv()
	}

	// Barrier: wait for all in-flight pipelined Propose appends (appendMu) and
	// any in-flight opMu holder (SyncOnce/CheckpointCut) to finish before
	// closing vlog/db. No new caller can proceed past h.closed == true.
	h.appendMu.Lock()
	defer h.appendMu.Unlock()

	h.opMu.Lock()
	vlog := h.vlog
	h.opMu.Unlock()

	// Wait for any in-flight Read callbacks to finish before closing db.
	h.dbMu.Lock()
	h.dbClosed = true
	var firstErr error
	if !localOnly && vlog != nil {
		if err := vlog.Close(); err != nil {
			firstErr = err
		}
	}
	if h.remoteHandle != nil {
		if err := h.remoteHandle.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		h.remoteHandle = nil
		h.db = nil
	} else if h.db != nil {
		if h.ownsDB {
			if err := h.db.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
		h.db = nil
	}
	h.dbMu.Unlock()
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

// CloseLocalOnly stops any active background tailer and closes the local
// *treedb.DB WITHOUT closing the underlying Loglet. This is useful for
// simulating compute-owner crashes while a disaggregated Safekeeper quorum or
// S3 CAS store remains alive.
func (h *PartitionHost) CloseLocalOnly() error {
	return h.closeHost(true)
}

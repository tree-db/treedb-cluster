package virtuallog

import (
	"bytes"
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
	// Multiple partitions may share one *treedb.DB either via legacy Phase 1.5
	// per-partition ApplierOpts.KeyPrefix OR via Phase 2 unified-keyspace
	// RangeBounds (unprefixed user keys in [StartKey, EndKey) with system
	// watermarks under "\x00sys/range/<PartitionID>/"). When SharedDB is set:
	//   - Either ApplierOpts.KeyPrefix != "" OR RangeBounds != nil MUST be set
	//     (setting neither or BOTH fails closed with ErrInvalidConfig).
	//   - HybridMount MUST be false (fails closed with ErrInvalidConfig).
	//   - Backend MUST be nil on SharedDB hosts (whole-DB snapshot adapters are
	//     incompatible with shared multi-range DBs; range-scoped object-store
	//     staging is deferred to M2-5).
	//   - DBDir is optional and not opened or swapped.
	//   - Close and CloseLocalOnly do NOT close SharedDB.
	SharedDB *treedb.DB

	// RangeBounds, when non-nil, enables unified-keyspace [StartKey, EndKey)
	// multi-range hosting: StateApplier is configured with
	// UseSystemRangeNamespace=true and Bounds=RangeBounds so user keys remain
	// unprefixed in [StartKey, EndKey) while per-range consensus watermarks and
	// idempotency entries live under "\x00sys/range/<PartitionID>/".
	// Cannot be combined with a non-empty ApplierOpts.KeyPrefix.
	RangeBounds *replication.RangeBounds

	// RangeEpoch optionally records the monotonic structural RangeEpoch for
	// RangeBounds-enabled hosts (used to fence P2P range snapshot streaming).
	RangeEpoch uint64

	// RangeSnapshotSource optionally provides peer-to-peer range snapshot
	// streaming so a RangeBounds-enabled SharedDB replica encountering
	// ErrWALPruned / compacted WAL logs can hydrate [StartKey, EndKey) without
	// closing or swapping SharedDB.
	RangeSnapshotSource RangeSnapshotSource

	// ExtractRoutingKey optionally extracts a deterministic logical routing key
	// from a command payload so RangeBounds-enabled hosts can deterministically
	// fence out-of-range proposals (including non-batch CollectionManager / SQL
	// commands) on every replica after an online SplitBarrier or MergeBarrier.
	ExtractRoutingKey func(payload []byte) ([]byte, bool)

	// RequireMetaPublishOnBarrier, when true, fences new writes at RangeEpoch+1
	// with ErrPendingBarrierUnpublished until MarkSplitPublished or
	// MarkMergePublished confirms _meta Directory publication after a barrier.
	RequireMetaPublishOnBarrier bool

	// OnSplitApplied optionally registers a callback invoked immediately after a
	// SplitBarrier commits locally (including during mount/recovery log replay,
	// strictly outside dbMu and opMu).
	OnSplitApplied func(left, right RangeBoundsDescriptor)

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
	ctx     context.Context
	env     replication.CommandEnvelope
	fn      replication.ApplyFunc
	done    dst.Chan[readyApplyOutcome]
	poke    dst.Chan[struct{}]
	claimed bool
}

// PartitionHost mounts a single partition onto a local *treedb.DB, replays any
// committed Loglet tail records through replication.StateApplier, serves
// linearizable proposals, exports CAS-fenced snapshot cuts, serves consistency-
// controlled reads, and orchestrates Hot<->Cold and replica epoch transitions.
type PartitionHost struct {
	world *dst.World

	// transitionMu serializes epoch/role lifecycle transitions
	// (PromoteToPrimary, FollowEpoch, Promote, Demote, SwitchLoglet) strictly
	// outside tailMu, appendMu, applyMu, and opMu.
	// Lock hierarchy: transitionMu -> tailMu -> appendMu -> applyMu -> opMu -> dbMu.
	transitionMu dst.Mutex

	// appendMu allows concurrent Propose Loglet.Append RPCs (RLock) while
	// ensuring epoch/role/close lifecycle transitions (Lock) drain all
	// in-flight Propose appends before sealing, switching epochs, or closing.
	// Lock hierarchy: transitionMu -> tailMu -> appendMu -> applyMu -> opMu -> dbMu.
	appendMu dst.RWMutex

	// applyMu serializes all local DB applies, loglet replays, snapshot cuts,
	// remote GC manifest coordination, and DB swaps strictly outside opMu so
	// fast in-memory metadata & readyApplies handoff never blocks on disk I/O
	// or remote RPCs.
	// Lock hierarchy: transitionMu -> tailMu -> appendMu -> applyMu -> opMu -> dbMu.
	applyMu dst.Mutex

	// opMu is a fast in-memory lock only; it MUST NEVER be held across Apply,
	// ApplyBatch, ReadRange, Append, ExportSnapshotCut, GarbageCollectRemote,
	// GetWithETag, or db.Close.
	opMu dst.Mutex

	// Pipelined Propose local-apply coordination & cached watermark (guarded by opMu).
	inFlightAppends    int
	nextAppendSeq      uint64
	activeAppends      map[uint64]uint64
	appendFinished     dst.Chan[struct{}] // allocated only while maintenance waits for local apply
	readyApplies       map[uint64]*proposeApplyReq
	applyDrainerActive bool
	recentEpoch        uint64
	recentResults      map[uint64]AppendResult
	recentErrors       map[uint64]error
	appliedWM          replication.Watermark
	hasAppliedWM       bool
	appliedWMFast      atomic.Pointer[appliedWMCompact]
	safeTimeState      atomic.Pointer[safeTimeSnapshot]
	closedFlag         atomic.Bool

	partitionID                 string
	ownerID                     string
	dbDir                       string
	backend                     objstore.Backend
	prefix                      string
	keyPrefix                   string
	applyFn                     replication.ApplyFunc
	applyFuncFactory            func(db *treedb.DB) replication.ApplyFunc
	canBatchApply               func(env replication.CommandEnvelope) bool
	batchApplierOverride        replication.BatchApplier
	applierOpts                 replication.Options
	dbOpts                      *treedb.Options
	hybridMount                 bool
	hybridOpenOpts              objstore.OpenOptions
	ownsDB                      bool
	rangeBoundsEnabled          bool
	rangeBounds                 replication.RangeBounds
	rangeState                  atomic.Pointer[rangeBarrierState]
	extractRoutingKey           func(payload []byte) ([]byte, bool)
	requireMetaPublishOnBarrier bool
	onSplitApplied              func(left, right RangeBoundsDescriptor)
	onMergeApplied              func(merged RangeBoundsDescriptor, retiredRightPartID string)
	rangeSnapshotSource         RangeSnapshotSource
	rangeInstallMu              dst.Mutex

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
	steppedDown       bool
	leaderHint        string
	leaderNodeID      uint64
	partialTransition partialTransitionKind
	closed            bool
	closeDone         dst.Chan[struct{}]

	// dbMu provides consistent point-in-time read views for Read/Watermark
	// callbacks (RLock) against StateApplier mutations (Lock) and
	// Close/CloseLocalOnly (Lock).
	// Strict global lock hierarchy: transitionMu -> tailMu -> appendMu -> applyMu -> opMu -> dbMu.
	dbMu     dst.RWMutex
	dbClosed bool

	// tailMu guards background tailer lifecycle state and async tail error queue
	// exclusively. Lock hierarchy: transitionMu -> tailMu -> appendMu -> applyMu -> opMu -> dbMu.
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
	applierOpts := cfg.ApplierOpts
	hasKeyPrefix := strings.TrimSpace(applierOpts.KeyPrefix) != ""
	var (
		rangeBoundsEnabled bool
		rangeBounds        replication.RangeBounds
	)
	if cfg.RangeBounds != nil {
		if hasKeyPrefix {
			return nil, fmt.Errorf("%w: RangeBounds cannot be combined with ApplierOpts.KeyPrefix", ErrInvalidConfig)
		}
		if err := cfg.RangeBounds.Validate(); err != nil {
			return nil, fmt.Errorf("%w: invalid RangeBounds: %v", ErrInvalidConfig, err)
		}
		if applierOpts.Bounds != nil && (!bytes.Equal(applierOpts.Bounds.StartKey, cfg.RangeBounds.StartKey) || !bytes.Equal(applierOpts.Bounds.EndKey, cfg.RangeBounds.EndKey)) {
			return nil, fmt.Errorf("%w: cfg.RangeBounds conflicts with ApplierOpts.Bounds", ErrInvalidConfig)
		}
		rangeBounds = cfg.RangeBounds.Clone()
		boundsPtr := rangeBounds.Clone()
		applierOpts.UseSystemRangeNamespace = true
		applierOpts.Bounds = &boundsPtr
		rangeBoundsEnabled = true
	} else if applierOpts.UseSystemRangeNamespace || applierOpts.Bounds != nil {
		if hasKeyPrefix {
			return nil, fmt.Errorf("%w: UseSystemRangeNamespace/Bounds cannot be combined with ApplierOpts.KeyPrefix", ErrInvalidConfig)
		}
		if cfg.SharedDB != nil && (!applierOpts.UseSystemRangeNamespace || applierOpts.Bounds == nil) {
			return nil, fmt.Errorf("%w: SharedDB range mode requires both UseSystemRangeNamespace and RangeBounds", ErrInvalidConfig)
		}
		if applierOpts.Bounds != nil {
			if err := applierOpts.Bounds.Validate(); err != nil {
				return nil, fmt.Errorf("%w: invalid ApplierOpts.Bounds: %v", ErrInvalidConfig, err)
			}
			rangeBounds = applierOpts.Bounds.Clone()
			boundsPtr := rangeBounds.Clone()
			applierOpts.Bounds = &boundsPtr
			rangeBoundsEnabled = true
		}
	}

	if cfg.SharedDB != nil {
		if !hasKeyPrefix && !rangeBoundsEnabled {
			return nil, fmt.Errorf("%w: SharedDB requires either non-empty ApplierOpts.KeyPrefix or RangeBounds", ErrInvalidConfig)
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

	initialRangeEpoch := cfg.RangeEpoch
	var restoredMeta *LocalRangeMeta
	if rangeBoundsEnabled && db != nil {
		if meta, found, merr := ReadLocalRangeMeta(db, cfg.PartitionID); merr == nil && found {
			if meta.RangeEpoch > initialRangeEpoch ||
				(meta.RangeEpoch == initialRangeEpoch && (meta.Retired || meta.FrozenForMerge != nil || meta.PendingSplit != nil || meta.PendingMerge != nil || meta.LastSplit != nil || meta.LastMerge != nil)) {
				restoredMeta = &meta
				initialRangeEpoch = meta.RangeEpoch
				rangeBounds = meta.Bounds.Clone()
				boundsPtr := rangeBounds.Clone()
				applierOpts.Bounds = &boundsPtr
			}
		}
	}

	if applier == nil {
		var err error
		applier, err = replication.NewStateApplier(db, applierOpts)
		if err != nil {
			closeOpened()
			return nil, fmt.Errorf("virtuallog: create state applier: %w", err)
		}
	}

	if cfg.SharedDB != nil || (cfg.Backend == nil && cfg.AllowNoSnapshotBackend) || (cfg.HybridMount && remoteHandle == nil) {
		if err := validateLocalWatermark(db, applier, applierOpts.KeyPrefix, cfg.PartitionID, cfg.Loglet.Epoch()); err != nil {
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
		world:                       world,
		partitionID:                 cfg.PartitionID,
		ownerID:                     cfg.OwnerID,
		dbDir:                       cleanDir,
		backend:                     cfg.Backend,
		prefix:                      cfg.Prefix,
		keyPrefix:                   applierOpts.KeyPrefix,
		applyFn:                     applyFn,
		applyFuncFactory:            cfg.ApplyFuncFactory,
		canBatchApply:               cfg.CanBatchApply,
		applierOpts:                 applierOpts,
		dbOpts:                      dbOptsCopy,
		hybridMount:                 cfg.HybridMount,
		hybridOpenOpts:              hybridOpenOptsCopy,
		ownsDB:                      ownsDB,
		rangeBoundsEnabled:          rangeBoundsEnabled,
		rangeBounds:                 rangeBounds,
		extractRoutingKey:           cfg.ExtractRoutingKey,
		requireMetaPublishOnBarrier: cfg.RequireMetaPublishOnBarrier,
		onSplitApplied:              cfg.OnSplitApplied,
		rangeSnapshotSource:         cfg.RangeSnapshotSource,
		db:                          db,
		remoteHandle:                remoteHandle,
		lastManifest:                lastManifest,
		hybridManifestKey:           hybridManifestKey,
		hybridManifestRaw:           hybridManifestRaw,
		applier:                     applier,
		vlog:                        vlog,
		expectedETag:                expectedETag,
		role:                        role,
		closeDone:                   dst.MakeChan[struct{}](world, 0),
		tailInterval:                defaultReplicaPollInterval,
		activeAppends:               make(map[uint64]uint64),
		readyApplies:                make(map[uint64]*proposeApplyReq),
		recentResults:               make(map[uint64]AppendResult),
		recentErrors:                make(map[uint64]error),
	}
	host.vlogPtr.Store(vlog)
	host.roleCode.Store(roleToCode(role))
	initState := &rangeBarrierState{
		bounds: rangeBounds.Clone(),
		epoch:  initialRangeEpoch,
	}
	host.rangeState.Store(initState)
	if restoredMeta != nil {
		host.applyRestoredLocalRangeMeta(restoredMeta)
	}
	etagCopy := expectedETag
	host.etagPtr.Store(&etagCopy)
	if lastManifest != nil {
		host.setMountedSnapshotIDLocked(lastManifest.SnapshotID)
	}

	initWM, err := applier.AppliedWatermark(cfg.PartitionID)
	if err != nil {
		closeOpened()
		return nil, fmt.Errorf("virtuallog: read initial applied watermark: %w", err)
	}
	host.setAppliedWMLocked(initWM)

	if err := host.replayFromLogletUnderApplyMu(ctx, cfg.Loglet, 0); err != nil {
		if isWALPrunedErr(err) && host.canCatchUpRangeFromSnapshot() {
			if _, catchErr := host.catchUpRangeFromSnapshot(ctx, cfg.Loglet.Epoch(), initWM, true); catchErr != nil {
				closeOpened()
				return nil, fmt.Errorf("virtuallog: range snapshot catch-up on mount (%v): %w", err, catchErr)
			}
			if replayErr := host.replayFromLogletUnderApplyMu(ctx, cfg.Loglet, 0); replayErr != nil {
				closeOpened()
				return nil, fmt.Errorf("virtuallog: replay committed tail after range snapshot mount: %w", replayErr)
			}
		} else {
			closeOpened()
			return nil, fmt.Errorf("virtuallog: replay committed tail on mount: %w", err)
		}
	}
	host.refreshSafeTimeFromLoglet(cfg.Loglet)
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
	// Unified-keyspace multi-range hosts isolate each range's watermark under
	// "\x00sys/range/<partitionID>/wm" inside a shared DB that legitimately
	// contains sibling ranges' watermarks, so skip the legacy single-prefix scan.
	if applier.UsesSystemRangeNamespace() {
		return nil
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
	h.dbMu.RLock()
	defer h.dbMu.RUnlock()
	if h.dbClosed || h.db == nil || h.applier == nil {
		return replication.Watermark{}, ErrClosed
	}
	return h.applier.AppliedWatermark(h.partitionID)
}

func (h *PartitionHost) setAppliedWMLocked(wm replication.Watermark) {
	h.appliedWM = wm
	h.hasAppliedWM = true
	h.appliedWMFast.Store(&appliedWMCompact{epoch: wm.Epoch, index: wm.Index})
}

func (h *PartitionHost) advanceAppliedWMLocked(wm replication.Watermark) {
	if !h.hasAppliedWM || watermarkStrictlyAfter(wm, h.appliedWM) {
		h.appliedWM = wm
		h.hasAppliedWM = true
		h.appliedWMFast.Store(&appliedWMCompact{epoch: wm.Epoch, index: wm.Index})
	}
}

func (h *PartitionHost) appliedWatermarkUnderApplyMu() (replication.Watermark, error) {
	h.dbMu.RLock()
	defer h.dbMu.RUnlock()
	if h.dbClosed || h.db == nil || h.applier == nil {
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
// into shared micro-batches, enqueue committed results under brief opMu holds,
// and execute local StateApplier mutations in strict log order under
// applyMu -> dbMu with baton handoff so concurrent proposals never block on an
// in-flight ApplyBatch.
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
		err := h.notPrimaryErrorLocked()
		h.opMu.Unlock()
		return AppendResult{}, err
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
	startFloor := uint64(0)
	if h.appliedWM.Epoch == epoch {
		startFloor = h.appliedWM.Index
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
		if h.inFlightAppends == 0 && !h.applyDrainerActive {
			h.pokeLowestReadyApplyLocked()
		}
		h.opMu.Unlock()
		return AppendResult{}, err
	}
	if h.closed {
		if h.inFlightAppends == 0 && !h.applyDrainerActive {
			h.pokeLowestReadyApplyLocked()
		}
		h.opMu.Unlock()
		return AppendResult{}, ErrClosed
	}
	if h.role != RolePrimary {
		if h.inFlightAppends == 0 && !h.applyDrainerActive {
			h.pokeLowestReadyApplyLocked()
		}
		err := h.notPrimaryErrorLocked()
		h.opMu.Unlock()
		return AppendResult{}, err
	}
	if h.vlog == nil || h.vlog.Epoch() != committedWM.Epoch {
		if h.inFlightAppends == 0 && !h.applyDrainerActive {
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

	h.applyMu.Lock()
	defer h.applyMu.Unlock()

	h.opMu.Lock()
	if h.closed {
		h.opMu.Unlock()
		return AppendResult{}, ErrClosed
	}
	if h.role != RolePrimary {
		err := h.notPrimaryErrorLocked()
		h.opMu.Unlock()
		return AppendResult{}, err
	}
	if h.vlog == nil {
		h.opMu.Unlock()
		return AppendResult{}, ErrNoActiveLoglet
	}
	vlog := h.vlog
	epoch := vlog.Epoch()
	h.opMu.Unlock()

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
	if err != nil {
		return AppendResult{}, err
	}
	env.Watermark = committedWM

	h.opMu.Lock()
	if h.closed {
		h.opMu.Unlock()
		return AppendResult{}, ErrClosed
	}
	activeLoglet := vlog.ActiveLoglet()
	h.opMu.Unlock()

	if committedWM.Index > 1 {
		if err := h.replayFromLogletUnderApplyMu(ctx, activeLoglet, committedWM.Index-1); err != nil {
			return AppendResult{}, err
		}
	}

	res, err := h.applyEnvelopeUnderApplyMu(ctx, env, applyFn)
	if err != nil {
		if errors.Is(err, ErrRangeEpochMismatch) && res.Watermark.Index > 0 {
			h.opMu.Lock()
			h.advanceAppliedWMLocked(res.Watermark)
			h.opMu.Unlock()
		}
		return AppendResult{}, err
	}
	h.opMu.Lock()
	h.advanceAppliedWMLocked(res.Watermark)
	h.opMu.Unlock()
	out := AppendResult{
		Watermark: res.Watermark,
		Response:  res.Response,
		Duplicate: res.Duplicate,
	}
	return out, nil
}

// applyCommittedProposeLocked enqueues or drains a committed envelope in strict
// log order for pipelined Propose callers. Caller MUST hold h.opMu; this method
// always releases h.opMu before returning and never holds h.opMu across Apply,
// ApplyBatch, or ReadRange.
func (h *PartitionHost) applyCommittedProposeLocked(
	ctx context.Context,
	activeLoglet Loglet,
	env replication.CommandEnvelope,
	fn replication.ApplyFunc,
) (AppendResult, error) {
	idx := env.Watermark.Index
	epoch := env.Watermark.Epoch

	if h.appliedWM.Epoch > epoch {
		if h.inFlightAppends == 0 && !h.applyDrainerActive {
			h.pokeLowestReadyApplyLocked()
		}
		h.opMu.Unlock()
		return AppendResult{}, fmt.Errorf("%w: DB applied epoch %d > committed epoch %d", ErrStaleEpoch, h.appliedWM.Epoch, epoch)
	}
	if h.appliedWM.Epoch == epoch && idx <= h.appliedWM.Index {
		if cachedErr, ok := h.consumeRecentErrorLocked(epoch, idx); ok {
			if h.inFlightAppends == 0 && !h.applyDrainerActive {
				h.pokeLowestReadyApplyLocked()
			}
			h.opMu.Unlock()
			return AppendResult{}, cachedErr
		}
		if cached, ok := h.consumeRecentResultLocked(epoch, idx); ok {
			if h.inFlightAppends == 0 && !h.applyDrainerActive {
				h.pokeLowestReadyApplyLocked()
			}
			h.opMu.Unlock()
			return cached, nil
		}
		h.opMu.Unlock()
		h.applyMu.Lock()
		res, aerr := h.applyEnvelopeUnderApplyMu(ctx, env, fn)
		h.opMu.Lock()
		if aerr == nil {
			h.advanceAppliedWMLocked(res.Watermark)
		}
		if h.inFlightAppends == 0 && !h.applyDrainerActive {
			h.pokeLowestReadyApplyLocked()
		}
		h.opMu.Unlock()
		h.applyMu.Unlock()
		if aerr != nil {
			return AppendResult{}, aerr
		}
		return AppendResult{
			Watermark: res.Watermark,
			Response:  res.Response,
			Duplicate: res.Duplicate,
		}, nil
	}

	// Duplicate-slot defensive guard: avoid overwriting an existing waiter in
	// readyApplies by replaying/applying directly under applyMu.
	if _, duplicateSlot := h.readyApplies[idx]; duplicateSlot {
		h.opMu.Unlock()
		h.applyMu.Lock()
		if idx > 1 {
			if rerr := h.replayFromLogletUnderApplyMu(ctx, activeLoglet, idx-1); rerr != nil {
				h.opMu.Lock()
				if h.inFlightAppends == 0 && !h.applyDrainerActive {
					h.pokeLowestReadyApplyLocked()
				}
				h.opMu.Unlock()
				h.applyMu.Unlock()
				return AppendResult{}, rerr
			}
		}
		res, aerr := h.applyEnvelopeUnderApplyMu(ctx, env, fn)
		h.opMu.Lock()
		if aerr == nil {
			h.advanceAppliedWMLocked(res.Watermark)
		}
		if h.inFlightAppends == 0 && !h.applyDrainerActive {
			h.pokeLowestReadyApplyLocked()
		}
		h.opMu.Unlock()
		h.applyMu.Unlock()
		if aerr != nil {
			return AppendResult{}, aerr
		}
		return AppendResult{
			Watermark: res.Watermark,
			Response:  res.Response,
			Duplicate: res.Duplicate,
		}, nil
	}

	req := &proposeApplyReq{
		ctx:  ctx,
		env:  env,
		fn:   fn,
		done: dst.MakeChan[readyApplyOutcome](h.world, 1),
		poke: dst.MakeChan[struct{}](h.world, 1),
	}
	h.readyApplies[idx] = req

	expectedNext := uint64(1)
	if h.appliedWM.Epoch == epoch {
		expectedNext = h.appliedWM.Index + 1
	}
	shouldDrain := false
	needTimer := false
	if !h.applyDrainerActive {
		if idx == expectedNext {
			shouldDrain = true
		} else {
			minIdx := h.minReadyApplyIndexLocked()
			if minIdx == idx {
				if h.inFlightAppends == 0 {
					shouldDrain = true
				} else {
					needTimer = true
				}
			} else if h.inFlightAppends == 0 && minIdx > 0 {
				h.pokeLowestReadyApplyLocked()
			}
		}
	}
	if shouldDrain {
		h.applyDrainerActive = true
		h.opMu.Unlock()
		h.drainReadyAppliesUnderApplyMu(req, activeLoglet, false)
		if out, _, got := req.done.TryRecv(); got {
			return out.res, out.err
		}
		h.opMu.Lock()
		if !h.applyDrainerActive && h.minReadyApplyIndexLocked() == idx {
			needTimer = true
		}
		h.opMu.Unlock()
	} else {
		h.opMu.Unlock()
	}

	var timer *dst.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	armTimer := func() {
		if timer == nil {
			timer = h.world.NewTimer(proposeApplyFallbackTimeout)
		} else {
			if !timer.Stop() {
				_, _, _ = timer.C.TryRecv()
			}
			timer.Reset(proposeApplyFallbackTimeout)
		}
	}
	stopTimer := func() {
		if timer != nil {
			if !timer.Stop() {
				_, _, _ = timer.C.TryRecv()
			}
		}
	}

	for {
		var (
			timedOut bool
			gotDone  bool
			doneOut  readyApplyOutcome
			canceled bool
		)
		if needTimer {
			armTimer()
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
		} else {
			stopTimer()
			dst.Select3(h.world,
				dst.OnRecv(req.done, func(out readyApplyOutcome, _ bool) {
					gotDone = true
					doneOut = out
				}),
				dst.OnRecv(req.poke, func(struct{}, bool) {
					timedOut = false
				}),
				dst.OnDone(ctx, func() {
					canceled = true
				}),
			)
		}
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
				if !h.applyDrainerActive && len(h.readyApplies) > 0 {
					h.pokeLowestReadyApplyLocked()
				}
				h.opMu.Unlock()
				return AppendResult{}, ctx.Err()
			}
			claimed := req.claimed
			h.opMu.Unlock()
			if claimed {
				// Drainer has claimed req: block strictly on req.done (never
				// selecting on req.poke) so we avoid stale-poke spin and return
				// the exact batch result or cancellation error.
				out, _ := req.done.Recv()
				return out.res, out.err
			}
			if out, _, got := req.done.TryRecv(); got {
				return out.res, out.err
			}
			return AppendResult{}, ctx.Err()
		}

		h.opMu.Lock()
		if out, _, got := req.done.TryRecv(); got {
			h.opMu.Unlock()
			return out.res, out.err
		}
		if req.claimed {
			needTimer = false
			h.opMu.Unlock()
			continue
		}
		if h.closed {
			if cur, ok := h.readyApplies[idx]; ok && cur == req {
				delete(h.readyApplies, idx)
			}
			h.opMu.Unlock()
			return AppendResult{}, ErrClosed
		}
		if h.role != RolePrimary {
			if cur, ok := h.readyApplies[idx]; ok && cur == req {
				delete(h.readyApplies, idx)
			}
			err := h.notPrimaryErrorLocked()
			h.opMu.Unlock()
			return AppendResult{}, err
		}
		if h.vlog == nil || h.vlog.Epoch() != epoch {
			if cur, ok := h.readyApplies[idx]; ok && cur == req {
				delete(h.readyApplies, idx)
			}
			if h.vlog != nil && !h.applyDrainerActive && len(h.readyApplies) > 0 {
				h.pokeLowestReadyApplyLocked()
			}
			h.opMu.Unlock()
			return AppendResult{}, ErrFenced
		}
		if curActive := h.vlog.ActiveLoglet(); curActive != nil {
			activeLoglet = curActive
		}
		if h.appliedWM.Epoch > epoch {
			if cur, ok := h.readyApplies[idx]; ok && cur == req {
				delete(h.readyApplies, idx)
			}
			if !h.applyDrainerActive && len(h.readyApplies) > 0 {
				h.pokeLowestReadyApplyLocked()
			}
			h.opMu.Unlock()
			return AppendResult{}, fmt.Errorf("%w: DB applied epoch %d > committed epoch %d", ErrStaleEpoch, h.appliedWM.Epoch, epoch)
		}
		if h.appliedWM.Epoch == epoch && idx <= h.appliedWM.Index {
			if cur, ok := h.readyApplies[idx]; ok && cur == req {
				delete(h.readyApplies, idx)
			}
			if cachedErr, ok := h.consumeRecentErrorLocked(epoch, idx); ok {
				if !h.applyDrainerActive && len(h.readyApplies) > 0 {
					h.pokeLowestReadyApplyLocked()
				}
				h.opMu.Unlock()
				return AppendResult{}, cachedErr
			}
			if cached, ok := h.consumeRecentResultLocked(epoch, idx); ok {
				if !h.applyDrainerActive && len(h.readyApplies) > 0 {
					h.pokeLowestReadyApplyLocked()
				}
				h.opMu.Unlock()
				return cached, nil
			}
			h.opMu.Unlock()
			h.applyMu.Lock()
			res, aerr := h.applyEnvelopeUnderApplyMu(ctx, env, fn)
			h.opMu.Lock()
			if aerr == nil {
				h.advanceAppliedWMLocked(res.Watermark)
			}
			if !h.applyDrainerActive && len(h.readyApplies) > 0 {
				h.pokeLowestReadyApplyLocked()
			}
			h.opMu.Unlock()
			h.applyMu.Unlock()
			if aerr != nil {
				return AppendResult{}, aerr
			}
			return AppendResult{
				Watermark: res.Watermark,
				Response:  res.Response,
				Duplicate: res.Duplicate,
			}, nil
		}

		evicted := h.evictCancelledHeadReadyAppliesLocked()
		if out, _, got := req.done.TryRecv(); got {
			if !h.applyDrainerActive && len(h.readyApplies) > 0 {
				h.pokeLowestReadyApplyLocked()
			}
			h.opMu.Unlock()
			return out.res, out.err
		}

		curExpected := uint64(1)
		if h.appliedWM.Epoch == epoch {
			curExpected = h.appliedWM.Index + 1
		}
		minIdx := h.minReadyApplyIndexLocked()
		if !h.applyDrainerActive && (idx == curExpected || (minIdx == idx && (h.inFlightAppends == 0 || timedOut))) {
			h.applyDrainerActive = true
			h.opMu.Unlock()
			h.drainReadyAppliesUnderApplyMu(req, activeLoglet, timedOut)
			if out, _, got := req.done.TryRecv(); got {
				return out.res, out.err
			}
			h.opMu.Lock()
			needTimer = !h.applyDrainerActive && h.minReadyApplyIndexLocked() == idx
			h.opMu.Unlock()
			continue
		}
		needTimer = false
		if !h.applyDrainerActive {
			if minIdx == idx {
				needTimer = true
			} else if minIdx > 0 && minIdx < idx && (h.inFlightAppends == 0 || timedOut || evicted) {
				h.pokeReadyApplyLocked(minIdx)
			}
		}
		h.opMu.Unlock()
	}
}

// drainReadyAppliesUnderApplyMu executes ready contiguous Propose applies (and
// eligible gap replays) under h.applyMu -> h.dbMu with h.opMu unlocked across
// all disk/loglet I/O. Once selfReq completes or aborts, it clears
// applyDrainerActive and hands off the baton to the next parked waiter so the
// drainer never starves under continuous load.
//
// Caller MUST have set h.applyDrainerActive = true under h.opMu and released
// h.opMu before invoking this method.
func (h *PartitionHost) drainReadyAppliesUnderApplyMu(
	selfReq *proposeApplyReq,
	activeLoglet Loglet,
	forceGapReplay bool,
) {
	h.applyMu.Lock()
	defer h.applyMu.Unlock()

	selfDone := false
	selfIdx := selfReq.env.Watermark.Index
	var (
		replayedEpoch uint64
		replayedUpTo  uint64
	)

	for {
		h.opMu.Lock()
		if h.closed {
			h.abortReadyAppliesLocked(ErrClosed)
			h.applyDrainerActive = false
			h.opMu.Unlock()
			return
		}
		if h.role != RolePrimary {
			h.abortReadyAppliesLocked(h.notPrimaryErrorLocked())
			h.applyDrainerActive = false
			h.opMu.Unlock()
			return
		}
		if h.vlog == nil {
			h.abortReadyAppliesLocked(ErrFenced)
			h.applyDrainerActive = false
			h.opMu.Unlock()
			return
		}

		curEpoch := h.vlog.Epoch()
		if len(h.readyApplies) > 0 {
			hasStaleOrApplied := false
			for _, w := range h.readyApplies {
				if w.env.Watermark.Epoch != curEpoch ||
					(curEpoch == h.appliedWM.Epoch && w.env.Watermark.Index <= h.appliedWM.Index) {
					hasStaleOrApplied = true
					break
				}
			}
			if hasStaleOrApplied {
				indices := make([]uint64, 0, len(h.readyApplies))
				for idx := range h.readyApplies {
					indices = append(indices, idx)
				}
				slices.Sort(indices)
				var idempotentApply *proposeApplyReq
				for _, idx := range indices {
					w := h.readyApplies[idx]
					if w.env.Watermark.Epoch != curEpoch {
						delete(h.readyApplies, idx)
						w.done.TrySend(readyApplyOutcome{err: ErrFenced})
						if w == selfReq {
							selfDone = true
						}
						continue
					}
					if curEpoch == h.appliedWM.Epoch && w.env.Watermark.Index <= h.appliedWM.Index {
						if cachedErr, ok := h.consumeRecentErrorLocked(curEpoch, idx); ok {
							delete(h.readyApplies, idx)
							w.done.TrySend(readyApplyOutcome{err: cachedErr})
							if w == selfReq {
								selfDone = true
							}
							continue
						}
						if cached, ok := h.consumeRecentResultLocked(curEpoch, idx); ok {
							delete(h.readyApplies, idx)
							w.done.TrySend(readyApplyOutcome{res: cached})
							if w == selfReq {
								selfDone = true
							}
							continue
						}
						if w.ctx != nil && w.ctx.Err() != nil {
							delete(h.readyApplies, idx)
							w.done.TrySend(readyApplyOutcome{err: w.ctx.Err()})
							if w == selfReq {
								selfDone = true
							}
							continue
						}
						w.claimed = true
						delete(h.readyApplies, idx)
						idempotentApply = w
						break
					}
				}
				if idempotentApply != nil {
					h.opMu.Unlock()
					res, aerr := h.applyEnvelopeUnderApplyMu(idempotentApply.ctx, idempotentApply.env, idempotentApply.fn)
					h.opMu.Lock()
					idempotentApply.claimed = false
					if aerr != nil {
						idempotentApply.done.TrySend(readyApplyOutcome{err: aerr})
						if errors.Is(aerr, ErrClosed) {
							h.abortReadyAppliesLocked(ErrClosed)
						}
					} else {
						h.advanceAppliedWMLocked(res.Watermark)
						idempotentApply.done.TrySend(readyApplyOutcome{
							res: AppendResult{
								Watermark: res.Watermark,
								Response:  res.Response,
								Duplicate: res.Duplicate,
							},
						})
					}
					if idempotentApply == selfReq {
						selfDone = true
					}
					h.opMu.Unlock()
					continue
				}
			}
		}

		if !selfDone {
			if cur, ok := h.readyApplies[selfIdx]; !ok || cur != selfReq {
				selfDone = true
			}
		}

		// Baton handoff: once selfReq is resolved, release drainer ownership and
		// poke the next parked waiter so this caller returns immediately instead
		// of starving under continuous load.
		if selfDone {
			h.applyDrainerActive = false
			if len(h.readyApplies) > 0 {
				h.pokeLowestReadyApplyLocked()
			}
			h.opMu.Unlock()
			return
		}

		expectedNext := uint64(1)
		if h.appliedWM.Epoch == curEpoch {
			expectedNext = h.appliedWM.Index + 1
		}
		startIdx := expectedNext
		if replayedEpoch == curEpoch && replayedUpTo+1 > startIdx {
			// Gap replay up to replayedUpTo already succeeded on curEpoch:
			// any remaining indices <= replayedUpTo are non-command Raft
			// entries (leader no-ops or conf-changes) safely skipped by
			// ReadRange, so replayedUpTo+1 is ready to apply immediately.
			startIdx = replayedUpTo + 1
		}
		replayedEpoch = 0
		replayedUpTo = 0

		// Contiguous ready path.
		if req, ok := h.readyApplies[startIdx]; ok {
			if req.ctx != nil && req.ctx.Err() != nil {
				delete(h.readyApplies, startIdx)
				req.done.TrySend(readyApplyOutcome{err: req.ctx.Err()})
				if req == selfReq {
					selfDone = true
				}
				h.opMu.Unlock()
				continue
			}

			ba := h.activeBatchApplierLocked()
			var waiters []*proposeApplyReq
			if h.canBatchApply != nil && ba != nil && !IsBarrierPayload(req.env.Payload) && h.canBatchApply(req.env) {
				waiters = append(waiters, req)
				peekIdx := startIdx + 1
				for len(waiters) < maxApplyBatch {
					nextReq, exists := h.readyApplies[peekIdx]
					if !exists || nextReq.env.Watermark.Epoch != curEpoch {
						break
					}
					// Never delete a cancelled waiter while peeking; leave it to
					// be handled in strict log order so committed records are
					// never skipped.
					if nextReq.ctx != nil && nextReq.ctx.Err() != nil {
						break
					}
					if IsBarrierPayload(nextReq.env.Payload) || !h.canBatchApply(nextReq.env) {
						break
					}
					waiters = append(waiters, nextReq)
					peekIdx++
				}
			} else {
				waiters = []*proposeApplyReq{req}
			}

			for _, w := range waiters {
				w.claimed = true
				delete(h.readyApplies, w.env.Watermark.Index)
			}
			h.opMu.Unlock()

			if len(waiters) == 1 {
				w := waiters[0]
				res, err := h.applyEnvelopeUnderApplyMu(w.ctx, w.env, w.fn)
				h.opMu.Lock()
				w.claimed = false
				if err != nil {
					if errors.Is(err, ErrRangeEpochMismatch) && res.Watermark.Index > 0 {
						h.advanceAppliedWMLocked(res.Watermark)
					}
					w.done.TrySend(readyApplyOutcome{err: err})
					if errors.Is(err, ErrClosed) {
						h.abortReadyAppliesLocked(ErrClosed)
					}
				} else {
					h.advanceAppliedWMLocked(res.Watermark)
					w.done.TrySend(readyApplyOutcome{
						res: AppendResult{
							Watermark: res.Watermark,
							Response:  res.Response,
							Duplicate: res.Duplicate,
						},
					})
				}
				if w == selfReq {
					selfDone = true
				}
				h.opMu.Unlock()
				continue
			}

			envs := make([]replication.CommandEnvelope, len(waiters))
			for i, w := range waiters {
				envs[i] = w.env
			}
			results, err := h.applyBatchEnvelopesUnderApplyMu(req.ctx, ba, envs, req.fn)
			if err == nil {
				h.opMu.Lock()
				h.advanceAppliedWMLocked(results[len(results)-1].Watermark)
				for i, w := range waiters {
					w.claimed = false
					r := results[i]
					w.done.TrySend(readyApplyOutcome{
						res: AppendResult{
							Watermark: r.Watermark,
							Response:  r.Response,
							Duplicate: r.Duplicate,
						},
					})
					if w == selfReq {
						selfDone = true
					}
				}
				h.opMu.Unlock()
				continue
			}

			// Multi-item batch failed (nothing committed): fall back to strict
			// sequential 1-by-1 apply using each waiter's own ctx so a cancelled
			// or failing entry never fails healthy earlier or later waiters.
			for i, w := range waiters {
				if w.ctx != nil && w.ctx.Err() != nil {
					h.opMu.Lock()
					w.claimed = false
					w.done.TrySend(readyApplyOutcome{err: w.ctx.Err()})
					if w == selfReq {
						selfDone = true
					}
					h.restoreOrAbortWaitersLocked(waiters[i+1:], false)
					h.opMu.Unlock()
					break
				}
				wRes, wErr := h.applyEnvelopeUnderApplyMu(w.ctx, w.env, w.fn)
				if wErr != nil {
					h.opMu.Lock()
					w.claimed = false
					if errors.Is(wErr, ErrRangeEpochMismatch) && wRes.Watermark.Index > 0 {
						h.advanceAppliedWMLocked(wRes.Watermark)
					}
					w.done.TrySend(readyApplyOutcome{err: wErr})
					if w == selfReq {
						selfDone = true
					}
					h.restoreOrAbortWaitersLocked(waiters[i+1:], errors.Is(wErr, ErrClosed))
					h.opMu.Unlock()
					break
				}
				h.opMu.Lock()
				w.claimed = false
				h.advanceAppliedWMLocked(wRes.Watermark)
				w.done.TrySend(readyApplyOutcome{
					res: AppendResult{
						Watermark: wRes.Watermark,
						Response:  wRes.Response,
						Duplicate: wRes.Duplicate,
					},
				})
				if w == selfReq {
					selfDone = true
				}
				h.opMu.Unlock()
			}
			continue
		}

		// Gap replay path when eligible.
		minIdx := h.minReadyApplyIndexLocked()
		if minIdx > 0 && (h.inFlightAppends == 0 || forceGapReplay) {
			minReq := h.readyApplies[minIdx]
			if minReq.ctx != nil && minReq.ctx.Err() != nil {
				delete(h.readyApplies, minIdx)
				minReq.done.TrySend(readyApplyOutcome{err: minReq.ctx.Err()})
				if minReq == selfReq {
					selfDone = true
				}
				h.opMu.Unlock()
				continue
			}
			replayCtx := minReq.ctx
			if replayCtx == nil {
				replayCtx = context.Background()
			}
			curLoglet := activeLoglet
			if cur := h.vlog.ActiveLoglet(); cur != nil {
				curLoglet = cur
			}
			h.opMu.Unlock()

			var rerr error
			if minIdx > 1 {
				rerr = h.replayFromLogletUnderApplyMu(replayCtx, curLoglet, minIdx-1)
			}
			if rerr != nil {
				h.opMu.Lock()
				if cur, ok := h.readyApplies[minIdx]; ok && cur == minReq {
					delete(h.readyApplies, minIdx)
					minReq.done.TrySend(readyApplyOutcome{err: rerr})
					if minReq == selfReq {
						selfDone = true
					}
				}
				h.applyDrainerActive = false
				if len(h.readyApplies) > 0 {
					h.pokeLowestReadyApplyLocked()
				}
				h.opMu.Unlock()
				return
			}
			forceGapReplay = false
			if minIdx > 1 {
				replayedEpoch = curEpoch
				replayedUpTo = minIdx - 1
			}
			continue
		}

		// Idle exit: no contiguous waiter ready and not eligible for gap replay.
		h.applyDrainerActive = false
		if minIdx := h.minReadyApplyIndexLocked(); minIdx > 0 && minIdx != selfIdx {
			h.pokeLowestReadyApplyLocked()
		}
		h.opMu.Unlock()
		return
	}
}

func (h *PartitionHost) restoreOrAbortWaitersLocked(waiters []*proposeApplyReq, closedErr bool) {
	if len(waiters) == 0 {
		return
	}
	if h.closed || closedErr {
		for _, w := range waiters {
			w.claimed = false
			w.done.TrySend(readyApplyOutcome{err: ErrClosed})
		}
		return
	}
	for _, w := range waiters {
		w.claimed = false
		if w.ctx != nil && w.ctx.Err() != nil {
			w.done.TrySend(readyApplyOutcome{err: w.ctx.Err()})
			continue
		}
		if h.vlog == nil || h.vlog.Epoch() != w.env.Watermark.Epoch {
			w.done.TrySend(readyApplyOutcome{err: ErrFenced})
			continue
		}
		wIdx := w.env.Watermark.Index
		if existing, ok := h.readyApplies[wIdx]; ok && existing != w {
			// A misbehaving loglet returned a duplicate index while w was
			// claimed; abort the duplicate slot cleanly instead of silently
			// overwriting and leaking an unresolved waiter.
			dupErr := fmt.Errorf("%w: duplicate committed index %d", replication.ErrWatermarkMismatch, wIdx)
			if existing.ctx != nil && existing.ctx.Err() != nil {
				dupErr = existing.ctx.Err()
			}
			existing.done.TrySend(readyApplyOutcome{err: dupErr})
		}
		h.readyApplies[wIdx] = w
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

func (h *PartitionHost) evictCancelledHeadReadyAppliesLocked() bool {
	evicted := false
	for {
		minIdx := h.minReadyApplyIndexLocked()
		if minIdx == 0 {
			return evicted
		}
		req := h.readyApplies[minIdx]
		if req.ctx != nil && req.ctx.Err() != nil {
			delete(h.readyApplies, minIdx)
			req.done.TrySend(readyApplyOutcome{err: req.ctx.Err()})
			evicted = true
			continue
		}
		return evicted
	}
}

func (h *PartitionHost) pokeReadyApplyLocked(idx uint64) {
	if req, ok := h.readyApplies[idx]; ok {
		req.poke.TrySend(struct{}{})
	}
}

func (h *PartitionHost) pokeLowestReadyApplyLocked() {
	_ = h.evictCancelledHeadReadyAppliesLocked()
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
		clear(h.recentErrors)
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
		clear(h.recentErrors)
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

func (h *PartitionHost) recordRecentErrorLocked(epoch, idx uint64, err error) {
	if epoch == 0 || idx == 0 || err == nil {
		return
	}
	if len(h.activeAppends) == 0 {
		clear(h.recentErrors)
		return
	}
	minFloor, hasActive := h.minActiveAppendFloorLocked()
	if !hasActive || idx <= minFloor {
		return
	}
	if h.recentErrors == nil {
		h.recentErrors = make(map[uint64]error)
	}
	if h.recentEpoch != epoch {
		clear(h.recentResults)
		clear(h.recentErrors)
		h.recentEpoch = epoch
	}
	h.recentErrors[idx] = err
}

func (h *PartitionHost) consumeRecentErrorLocked(epoch, idx uint64) (error, bool) {
	if h.recentEpoch != epoch || h.recentErrors == nil {
		return nil, false
	}
	err, ok := h.recentErrors[idx]
	if !ok {
		return nil, false
	}
	delete(h.recentErrors, idx)
	return err, true
}

func (h *PartitionHost) pruneRecentResultsLocked() {
	if len(h.recentResults) == 0 && len(h.recentErrors) == 0 {
		return
	}
	minFloor, hasActive := h.minActiveAppendFloorLocked()
	if !hasActive {
		clear(h.recentResults)
		clear(h.recentErrors)
		return
	}
	for idx := range h.recentResults {
		if idx <= minFloor {
			delete(h.recentResults, idx)
		}
	}
	for idx := range h.recentErrors {
		if idx <= minFloor {
			delete(h.recentErrors, idx)
		}
	}
}

// applyEnvelopeUnderApplyMu serializes a single StateApplier.Apply mutation
// against concurrent Read/Watermark callbacks via dbMu.Lock() while the caller
// holds applyMu (with opMu unlocked in production paths).
func (h *PartitionHost) applyEnvelopeUnderApplyMu(
	ctx context.Context,
	env replication.CommandEnvelope,
	fn replication.ApplyFunc,
) (replication.ApplyResult, error) {
	if IsBarrierPayload(env.Payload) {
		return h.applyBarrierEnvelopeUnderApplyMu(ctx, env)
	}
	h.dbMu.Lock()
	defer h.dbMu.Unlock()
	if h.dbClosed || h.db == nil {
		return replication.ApplyResult{}, ErrClosed
	}
	if h.rangeBoundsEnabled {
		st := h.loadRangeState()
		if st.retired {
			if st.hint != nil && st.hint.merged != nil {
				wm, werr := h.advanceWatermarkNoopUnderDBMu(env)
				if werr != nil {
					return replication.ApplyResult{}, werr
				}
				var key []byte
				if h.extractRoutingKey != nil {
					key, _ = h.extractRoutingKey(env.Payload)
				}
				return replication.ApplyResult{Applied: false, Watermark: wm}, h.buildRangeEpochMismatchErrorFromState(st, 0, key)
			}
			return replication.ApplyResult{}, ErrRangeRetired
		}
		if h.extractRoutingKey != nil {
			if key, ok := h.extractRoutingKey(env.Payload); ok {
				if !st.bounds.ContainsKey(key) {
					wm, werr := h.advanceWatermarkNoopUnderDBMu(env)
					if werr != nil {
						return replication.ApplyResult{}, werr
					}
					return replication.ApplyResult{Applied: false, Watermark: wm}, h.buildRangeEpochMismatchErrorFromState(st, 0, key)
				}
			}
		}
	}
	res, err := h.applier.Apply(ctx, env, fn)
	if err != nil && h.rangeBoundsEnabled && errors.Is(err, replication.ErrOutOfRangeBounds) {
		wm, werr := h.advanceWatermarkNoopUnderDBMu(env)
		if werr != nil {
			return replication.ApplyResult{}, werr
		}
		var key []byte
		if h.extractRoutingKey != nil {
			key, _ = h.extractRoutingKey(env.Payload)
		}
		return replication.ApplyResult{Applied: false, Watermark: wm}, h.buildRangeEpochMismatchErrorFromState(h.loadRangeState(), 0, key)
	}
	return res, err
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

// applyBatchEnvelopesUnderApplyMu serializes a multi-envelope
// StateApplier.ApplyBatch mutation against concurrent Read/Watermark callbacks
// via dbMu.Lock() while the caller holds applyMu (with opMu unlocked in
// production paths).
func (h *PartitionHost) applyBatchEnvelopesUnderApplyMu(
	ctx context.Context,
	ba replication.BatchApplier,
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
	if ba == nil {
		return nil, errors.ErrUnsupported
	}
	if h.rangeBoundsEnabled {
		st := h.loadRangeState()
		if st.retired {
			return nil, replication.ErrOutOfRangeBounds
		}
		if h.extractRoutingKey != nil {
			for _, env := range envs {
				if key, ok := h.extractRoutingKey(env.Payload); ok && !st.bounds.ContainsKey(key) {
					return nil, replication.ErrOutOfRangeBounds
				}
			}
		}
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

// applyReplayRunUnderApplyMu applies a contiguous run of batchable envelopes
// during replay or follower drain under h.applyMu -> h.dbMu. Multi-envelope
// runs use applyBatchEnvelopesUnderApplyMu and fall back to sequential
// applyEnvelopeUnderApplyMu on error, invoking onBatch in strict log order for
// every committed envelope or batch.
func (h *PartitionHost) applyReplayRunUnderApplyMu(
	ctx context.Context,
	ba replication.BatchApplier,
	envs []replication.CommandEnvelope,
	fn replication.ApplyFunc,
	onBatch func(envs []replication.CommandEnvelope, results []replication.ApplyResult),
) error {
	return h.applyReplayRunWithMismatchUnderApplyMu(ctx, ba, envs, fn, onBatch, func(env replication.CommandEnvelope, res replication.ApplyResult, _ error) {
		if onBatch != nil {
			onBatch([]replication.CommandEnvelope{env}, []replication.ApplyResult{res})
		}
	})
}

func (h *PartitionHost) applyReplayRunWithMismatchUnderApplyMu(
	ctx context.Context,
	ba replication.BatchApplier,
	envs []replication.CommandEnvelope,
	fn replication.ApplyFunc,
	onBatch func(envs []replication.CommandEnvelope, results []replication.ApplyResult),
	onMismatch func(env replication.CommandEnvelope, res replication.ApplyResult, err error),
) error {
	if len(envs) == 0 {
		return nil
	}
	if len(envs) == 1 {
		res, err := h.applyEnvelopeUnderApplyMu(ctx, envs[0], fn)
		if err != nil {
			if errors.Is(err, ErrRangeEpochMismatch) && res.Watermark.Index > 0 {
				if onMismatch != nil {
					onMismatch(envs[0], res, err)
				}
				return nil
			}
			return fmt.Errorf("virtuallog: replay apply epoch %d index %d: %w", envs[0].Watermark.Epoch, envs[0].Watermark.Index, err)
		}
		if onBatch != nil {
			onBatch(envs, []replication.ApplyResult{res})
		}
		return nil
	}
	results, err := h.applyBatchEnvelopesUnderApplyMu(ctx, ba, envs, fn)
	if err == nil {
		if onBatch != nil {
			onBatch(envs, results)
		}
		return nil
	}
	for _, env := range envs {
		res, applyErr := h.applyEnvelopeUnderApplyMu(ctx, env, fn)
		if applyErr != nil {
			if errors.Is(applyErr, ErrRangeEpochMismatch) && res.Watermark.Index > 0 {
				if onMismatch != nil {
					onMismatch(env, res, applyErr)
				}
				continue
			}
			return fmt.Errorf("virtuallog: replay apply epoch %d index %d: %w", env.Watermark.Epoch, env.Watermark.Index, applyErr)
		}
		if onBatch != nil {
			onBatch([]replication.CommandEnvelope{env}, []replication.ApplyResult{res})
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

	h.applyMu.Lock()
	defer h.applyMu.Unlock()

	h.opMu.Lock()
	if h.closed {
		h.opMu.Unlock()
		return nil, "", ErrClosed
	}
	if h.role != RolePrimary {
		h.opMu.Unlock()
		return nil, "", ErrReadOnlyReplica
	}
	h.opMu.Unlock()
	return h.checkpointCutUnderApplyMu(ctx)
}

func (h *PartitionHost) checkpointCutUnderApplyMu(ctx context.Context) (*objstore.SnapshotManifest, string, error) {
	if !h.ownsDB {
		return nil, "", fmt.Errorf("%w: %w: cannot export whole-DB snapshot cut on SharedDB host", ErrInvalidConfig, errors.ErrUnsupported)
	}
	if h.backend == nil {
		return nil, "", fmt.Errorf("%w: objstore backend is nil", ErrInvalidConfig)
	}

	h.opMu.Lock()
	pendingGC := h.pendingGCRefresh
	h.opMu.Unlock()
	if pendingGC {
		if err := h.reconcilePendingGCRefreshUnderApplyMu(ctx); err != nil {
			return nil, "", err
		}
	}

	wm, err := h.appliedWatermarkUnderApplyMu()
	if err != nil {
		return nil, "", err
	}
	if wm.Index == 0 {
		return nil, "", fmt.Errorf("%w: cannot checkpoint empty partition with index 0", replication.ErrInvalidWatermark)
	}

	if h.remoteHandle != nil {
		return h.checkpointCutHybridUnderApplyMu(ctx, wm)
	}

	h.opMu.Lock()
	expectedETag := h.expectedETag
	h.opMu.Unlock()

	manifest, newETag, err := replication.ExportSnapshotCut(
		ctx,
		h.db,
		h.dbDir,
		h.backend,
		h.prefix,
		wm,
		replication.SnapshotCutOptions{
			ExpectedETag: expectedETag,
			KeyPrefix:    h.keyPrefix,
			Applier:      h.applier,
		},
	)
	if err != nil {
		return nil, "", err
	}

	h.opMu.Lock()
	if objstore.SupportsConditional(h.backend) {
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

// reconcilePendingGCRefreshUnderApplyMu atomically re-reads
// <prefix>/manifest.json after a previous RunRemoteGC call may have mutated
// GCGeneration/ETag, verifying that SnapshotID, MetaSHA256, PartitionID, and
// consensus watermark still match the pre-GC manifest (failing closed with
// ErrFenced on any competing publication) before refreshing h.expectedETag and
// clearing h.pendingGCRefresh.
//
// Caller MUST hold h.applyMu (with h.opMu unlocked).
func (h *PartitionHost) reconcilePendingGCRefreshUnderApplyMu(ctx context.Context) error {
	h.opMu.Lock()
	if !h.pendingGCRefresh {
		h.opMu.Unlock()
		return nil
	}
	if h.backend == nil || !objstore.SupportsConditional(h.backend) {
		h.pendingGCRefresh = false
		h.pendingGCManifest = nil
		h.opMu.Unlock()
		return nil
	}
	expected := cloneSnapshotManifest(h.pendingGCManifest)
	if expected == nil {
		expected = cloneSnapshotManifest(h.lastManifest)
	}
	h.opMu.Unlock()

	gwe, ok := h.backend.(objstore.GetWithETagBackend)
	if !ok {
		return fmt.Errorf("%w: %w: conditional backend does not implement GetWithETagBackend for atomic GC ETag refresh", ErrInvalidConfig, errors.ErrUnsupported)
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

	h.opMu.Lock()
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
	h.opMu.Unlock()
	return nil
}

// RunRemoteGC executes reachability-based remote garbage collection
// (objstore.GarbageCollectRemote) serialized under PartitionHost's applyMu
// lock so GC never races with CheckpointCut or epoch switches while keeping
// opMu unlocked across remote RPCs.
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

	h.applyMu.Lock()
	defer h.applyMu.Unlock()

	h.opMu.Lock()
	if h.closed {
		h.opMu.Unlock()
		return objstore.GCStats{}, ErrClosed
	}
	if h.role != RolePrimary {
		h.opMu.Unlock()
		return objstore.GCStats{}, ErrReadOnlyReplica
	}
	if h.backend == nil || strings.TrimSpace(h.prefix) == "" {
		h.opMu.Unlock()
		return objstore.GCStats{}, fmt.Errorf("%w: RunRemoteGC requires non-nil Backend and non-empty Prefix", ErrInvalidConfig)
	}
	if mk := strings.TrimSpace(opts.ManifestKey); mk != "" && mk != objstore.DefaultManifestFileName {
		h.opMu.Unlock()
		return objstore.GCStats{}, fmt.Errorf("%w: GCOptions.ManifestKey %q must be empty or %q", ErrInvalidConfig, mk, objstore.DefaultManifestFileName)
	}
	pendingGC := h.pendingGCRefresh
	h.opMu.Unlock()

	if pendingGC {
		if err := h.reconcilePendingGCRefreshUnderApplyMu(ctx); err != nil {
			return objstore.GCStats{}, err
		}
	}

	h.opMu.Lock()
	expectedETag := h.expectedETag
	lastManifest := cloneSnapshotManifest(h.lastManifest)
	h.opMu.Unlock()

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
			if expectedETag == "" && lastManifest == nil {
				return objstore.GCStats{}, nil
			}
			return objstore.GCStats{}, fmt.Errorf("%w: remote manifest %q missing while host tracks ETag %q: %w", ErrFenced, manifestKey, expectedETag, err)
		}
		if err != nil {
			return objstore.GCStats{}, fmt.Errorf("virtuallog: pre-GC fetch manifest %q: %w", manifestKey, err)
		}
		preETag = strings.TrimSpace(preETag)
		if !etagsEqual(preETag, expectedETag) {
			return objstore.GCStats{}, fmt.Errorf("%w: pre-GC manifest %q ETag %s != host expected %s", ErrFenced, manifestKey, preETag, expectedETag)
		}
		var decoded objstore.SnapshotManifest
		if err := json.Unmarshal(preRaw, &decoded); err != nil {
			return objstore.GCStats{}, fmt.Errorf("virtuallog: pre-GC decode manifest %q: %w", manifestKey, err)
		}
		if decoded.PartitionID != h.partitionID {
			return objstore.GCStats{}, fmt.Errorf("%w: pre-GC manifest partition %q != host partition %q", ErrInvalidConfig, decoded.PartitionID, h.partitionID)
		}
		preManifest = &decoded
		h.opMu.Lock()
		h.pendingGCRefresh = true
		h.pendingGCManifest = cloneSnapshotManifest(preManifest)
		h.opMu.Unlock()
	} else {
		if _, err := h.backend.Stat(ctx, manifestKey); errors.Is(err, objstore.ErrNotFound) {
			if expectedETag == "" && lastManifest == nil {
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
	} else if lastManifest != nil && strings.TrimSpace(lastManifest.SnapshotID) != "" {
		selfPin = []string{lastManifest.SnapshotID}
	}
	gcOpts.PinnedSnapshotIDs = mergePinnedSnapshotIDs(opts.PinnedSnapshotIDs, selfPin)
	stats, gcErr := objstore.GarbageCollectRemote(ctx, h.backend, h.prefix, gcOpts)

	if supportsCond {
		refreshCtx, cancel := dst.WithTimeout(h.world, context.WithoutCancel(ctx), defaultGCRefreshTimeout)
		defer cancel()
		refreshErr := h.reconcilePendingGCRefreshUnderApplyMu(refreshCtx)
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
		if h.appliedWM.Index > 0 {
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

	h.applyMu.Lock()
	defer h.applyMu.Unlock()

	h.opMu.Lock()
	if h.closed {
		h.opMu.Unlock()
		return EpochDescriptor{}, ErrClosed
	}
	if h.role != RolePrimary {
		h.opMu.Unlock()
		return EpochDescriptor{}, ErrReadOnlyReplica
	}
	if h.backend == nil && h.appliedWM.Index > 0 {
		h.opMu.Unlock()
		return EpochDescriptor{}, fmt.Errorf("%w: cannot export snapshot cut during epoch switch without objstore backend", ErrInvalidConfig)
	}
	vlog := h.vlog
	h.opMu.Unlock()

	cutFn := func(cutCtx context.Context, sealedLoglet Loglet, sealedWM replication.Watermark) (string, error) {
		if err := h.replayFromLogletUnderApplyMu(cutCtx, sealedLoglet, sealedWM.Index); err != nil {
			return "", err
		}
		curWM, err := h.appliedWatermarkUnderApplyMu()
		if err != nil {
			return "", err
		}
		if curWM.Index == 0 {
			// Partition has no applied commands yet; nothing to snapshot.
			h.opMu.Lock()
			etag := h.expectedETag
			h.opMu.Unlock()
			return etag, nil
		}
		_, newETag, err := h.checkpointCutUnderApplyMu(cutCtx)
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
		desc, err = vlog.Promote(ctx, nextFactory, cutFn)
	case TierColdS3CAS:
		desc, err = vlog.Demote(ctx, nextFactory, cutFn)
	default:
		desc, err = vlog.Handoff(ctx, nextFactory, cutFn)
	}
	if err != nil {
		return EpochDescriptor{}, err
	}

	if err := h.replayFromLogletUnderApplyMu(ctx, vlog.ActiveLoglet(), 0); err != nil {
		return EpochDescriptor{}, err
	}
	return desc, nil
}

// replayFromLogletUnderApplyMu applies committed records from loglet above the
// DB's currently persisted watermark up to maxIndex (0 means no upper bound)
// under h.applyMu -> h.dbMu with h.opMu unlocked across ReadRange/Apply/ApplyBatch.
func (h *PartitionHost) replayFromLogletUnderApplyMu(ctx context.Context, loglet Loglet, maxIndex uint64) error {
	return h.replayFromLoglet(ctx, loglet, maxIndex, false)
}

// replayFromLogletLocked is a compatibility wrapper for internal unit tests
// that invoke replay while already holding h.opMu.
func (h *PartitionHost) replayFromLogletLocked(ctx context.Context, loglet Loglet, maxIndex uint64) error {
	return h.replayFromLoglet(ctx, loglet, maxIndex, true)
}

func (h *PartitionHost) replayFromLoglet(ctx context.Context, loglet Loglet, maxIndex uint64, opMuHeld bool) error {
	if loglet == nil {
		return nil
	}
	appliedWM, err := h.appliedWatermarkUnderApplyMu()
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

	var (
		applyFn       replication.ApplyFunc
		canBatchApply func(replication.CommandEnvelope) bool
		ba            replication.BatchApplier
	)
	if opMuHeld {
		applyFn = h.applyFn
		canBatchApply = h.canBatchApply
		ba = h.activeBatchApplierLocked()
	} else {
		h.opMu.Lock()
		applyFn = h.applyFn
		canBatchApply = h.canBatchApply
		ba = h.activeBatchApplierLocked()
		h.opMu.Unlock()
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
		onBatch := func(envs []replication.CommandEnvelope, results []replication.ApplyResult) {
			if len(envs) == 0 {
				return
			}
			if !opMuHeld {
				h.opMu.Lock()
			}
			for i, env := range envs {
				res := results[i]
				h.recordRecentResultLocked(env.Watermark.Epoch, env.Watermark.Index, AppendResult{
					Watermark: res.Watermark,
					Response:  res.Response,
					Duplicate: res.Duplicate,
				})
			}
			h.advanceAppliedWMLocked(results[len(results)-1].Watermark)
			if !opMuHeld {
				h.opMu.Unlock()
			}
			progressed = true
		}
		onMismatch := func(env replication.CommandEnvelope, res replication.ApplyResult, mismatchErr error) {
			if !opMuHeld {
				h.opMu.Lock()
			}
			h.recordRecentErrorLocked(env.Watermark.Epoch, env.Watermark.Index, mismatchErr)
			h.advanceAppliedWMLocked(res.Watermark)
			if !opMuHeld {
				h.opMu.Unlock()
			}
			progressed = true
		}
		flushPending := func() error {
			if len(pending) == 0 {
				return nil
			}
			ferr := h.applyReplayRunWithMismatchUnderApplyMu(ctx, ba, pending, applyFn, onBatch, onMismatch)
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
			if applyFn == nil {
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

			if canBatchApply != nil && ba != nil && !IsBarrierPayload(env.Payload) && canBatchApply(env) {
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
			res, err := h.applyEnvelopeUnderApplyMu(ctx, env, applyFn)
			if err != nil {
				if errors.Is(err, ErrRangeEpochMismatch) && res.Watermark.Index > 0 {
					if !opMuHeld {
						h.opMu.Lock()
					}
					h.recordRecentErrorLocked(env.Watermark.Epoch, env.Watermark.Index, err)
					h.advanceAppliedWMLocked(res.Watermark)
					if !opMuHeld {
						h.opMu.Unlock()
					}
					progressed = true
					fromIndex = rec.Watermark.Index + 1
					continue
				}
				return fmt.Errorf("virtuallog: replay apply epoch %d index %d: %w", env.Watermark.Epoch, env.Watermark.Index, err)
			}
			onBatch([]replication.CommandEnvelope{env}, []replication.ApplyResult{res})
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
	h.closedFlag.Store(true)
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
	// any in-flight applyMu holder (Propose drainer/SyncOnce/CheckpointCut/GC/
	// catchUpFromSnapshot) to finish before closing vlog/db.
	h.appendMu.Lock()
	defer h.appendMu.Unlock()

	h.applyMu.Lock()
	defer h.applyMu.Unlock()

	h.opMu.Lock()
	h.abortReadyAppliesLocked(ErrClosed)
	vlog := h.vlog
	h.opMu.Unlock()

	// Wait for any in-flight Read/Watermark callbacks to finish before closing db.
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

package virtuallog

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	treedb "treedb.dev"
	"treedb.dev/objstore"
	"treedb.dev/replication"
)

const (
	// DefaultColdIdleThreshold is the default write-inactivity duration after
	// which a TierHot range becomes eligible for demotion to TierCold.
	DefaultColdIdleThreshold = 15 * time.Minute

	// DefaultHotPromoteQPS is the default sustained QPS threshold at or above
	// which a TierCold range is promoted back to TierHot.
	DefaultHotPromoteQPS = 10.0

	// DefaultMaxColdWALSegments is the ADR 08 mandatory upper bound on
	// uncompacted s3cas cold WAL segments so cold-mount RTO stays < 500ms.
	DefaultMaxColdWALSegments = 64

	// DefaultMaxColdWALBytes is the ADR 08 mandatory upper bound on uncompacted
	// s3cas cold WAL bytes (32 MiB) so cold-mount RTO stays < 500ms.
	DefaultMaxColdWALBytes int64 = 32 << 20

	// MaxColdWALSegmentsCap is the hard ADR 08 ceiling for cold WAL segments.
	MaxColdWALSegmentsCap = 64

	// MaxColdWALBytesCap is the hard ADR 08 ceiling for cold WAL bytes (32 MiB).
	MaxColdWALBytesCap int64 = 32 << 20

	defaultColdStagePointerThreshold = 64
)

var (
	// ErrTieringDisabled indicates that opt-in per-range Hot<->Cold auto-tiering
	// is disabled or no object-store backend is configured.
	ErrTieringDisabled = fmt.Errorf("virtuallog: per-range auto-tiering disabled: %w", errors.ErrUnsupported)

	// ErrRangeTierMetaConflict indicates a compare-and-swap conflict in
	// RangeTierMetadataStore.
	ErrRangeTierMetaConflict = errors.New("virtuallog: range tier metadata cas conflict")

	// ErrRangeTierMetaNotFound indicates no RangeTierRecord exists for the range.
	ErrRangeTierMetaNotFound = errors.New("virtuallog: range tier metadata not found")
)

// ColdBlockCacheProvider abstracts a node-wide shared RAM + NVMe disk block
// cache (implemented by *node.NodeColdCache) so virtuallog remains decoupled
// from package node.
type ColdBlockCacheProvider interface {
	RAMCache() *objstore.SharedRangeBlockCache
	DiskCache() *objstore.DiskRangeBlockCache
	BlockSize() int64
	EnforceDiskBudget() (int64, error)
}

// TierAction identifies the auto-tiering action recommended for a range.
type TierAction string

const (
	TierActionNone         TierAction = "none"
	TierActionDemoteToCold TierAction = "demote_to_cold"
	TierActionPromoteToHot TierAction = "promote_to_hot"
)

// RangeTieringPolicy configures strictly opt-in per-range Hot <-> Cold
// auto-tiering thresholds and ADR 08 bounded cold WAL depth limits.
type RangeTieringPolicy struct {
	Enabled            bool
	ColdIdleThreshold  time.Duration
	HotPromoteQPS      float64
	MaxColdWALSegments int
	MaxColdWALBytes    int64
}

// DefaultRangeTieringPolicy returns the default opt-in tiering policy
// (Enabled defaults to false so bare-metal no-S3 clusters remain 100% hot).
func DefaultRangeTieringPolicy() RangeTieringPolicy {
	return RangeTieringPolicy{
		Enabled:            false,
		ColdIdleThreshold:  DefaultColdIdleThreshold,
		HotPromoteQPS:      DefaultHotPromoteQPS,
		MaxColdWALSegments: DefaultMaxColdWALSegments,
		MaxColdWALBytes:    DefaultMaxColdWALBytes,
	}
}

// RangeActivitySnapshot captures point-in-time range activity metrics used by
// EvaluateRangeTiering.
type RangeActivitySnapshot struct {
	RangeID      string
	Tier         Tier
	LastActiveAt time.Time
	WriteQPS     float64
	ReadQPS      float64
}

// TierDecision describes the action chosen by EvaluateRangeTiering.
type TierDecision struct {
	Action TierAction
	Reason string
}

// EvaluateRangeTiering evaluates whether a single range should demote to
// TierCold, promote to TierHot, or stay on its current tier. Bare-metal
// clusters (hasObjStore == false) or disabled policies ALWAYS return
// TierActionNone without touching cold-tier paths.
func EvaluateRangeTiering(policy RangeTieringPolicy, hasObjStore bool, snap RangeActivitySnapshot, now time.Time) TierDecision {
	if !policy.Enabled || !hasObjStore {
		return TierDecision{Action: TierActionNone, Reason: "auto-tiering disabled or no objstore"}
	}
	idleThresh := policy.ColdIdleThreshold
	if idleThresh <= 0 {
		idleThresh = DefaultColdIdleThreshold
	}
	promoteQPS := policy.HotPromoteQPS
	if promoteQPS <= 0 {
		promoteQPS = DefaultHotPromoteQPS
	}

	switch snap.Tier {
	case TierHotSafekeeper:
		if snap.WriteQPS == 0 && !snap.LastActiveAt.IsZero() && now.Sub(snap.LastActiveAt) >= idleThresh {
			return TierDecision{
				Action: TierActionDemoteToCold,
				Reason: fmt.Sprintf("idle %s >= %s", now.Sub(snap.LastActiveAt), idleThresh),
			}
		}
	case TierColdS3CAS:
		if snap.WriteQPS >= promoteQPS || snap.ReadQPS >= promoteQPS {
			return TierDecision{
				Action: TierActionPromoteToHot,
				Reason: fmt.Sprintf("qps (w=%.2f,r=%.2f) >= %.2f", snap.WriteQPS, snap.ReadQPS, promoteQPS),
			}
		}
	}
	return TierDecision{Action: TierActionNone, Reason: "within steady-state bounds"}
}

// RangeTierRecord is the authoritative per-range tiering state persisted in
// _meta via CAS fencing.
type RangeTierRecord struct {
	RangeID      string                `json:"range_id"`
	PartitionID  string                `json:"partition_id"`
	Tier         Tier                  `json:"tier"`
	Epoch        uint64                `json:"epoch"`
	RangeEpoch   uint64                `json:"range_epoch"`
	ManifestETag string                `json:"manifest_etag,omitempty"`
	SnapshotID   string                `json:"snapshot_id,omitempty"`
	Watermark    replication.Watermark `json:"watermark"`
	UpdatedAt    time.Time             `json:"updated_at"`
}

// RangeTierMetadataStore abstracts CAS-fenced persistence of per-range tiering
// metadata (backed by controlplane.MetadataStore / _meta in production).
type RangeTierMetadataStore interface {
	LoadRangeTier(ctx context.Context, rangeID string) (RangeTierRecord, string, error)
	CompareAndSwapRangeTier(ctx context.Context, rangeID string, expectedToken string, next RangeTierRecord) (newToken string, err error)
}

// MemoryRangeTierMetadataStore is a thread-safe, deterministic CAS
// RangeTierMetadataStore for unit tests and go-dst-kit simulations.
type MemoryRangeTierMetadataStore struct {
	mu      dst.Mutex
	seq     uint64
	records map[string]RangeTierRecord
	tokens  map[string]string
}

var _ RangeTierMetadataStore = (*MemoryRangeTierMetadataStore)(nil)

// NewMemoryRangeTierMetadataStore constructs an empty in-memory CAS metadata store.
func NewMemoryRangeTierMetadataStore(_ *dst.World) *MemoryRangeTierMetadataStore {
	return &MemoryRangeTierMetadataStore{
		records: make(map[string]RangeTierRecord),
		tokens:  make(map[string]string),
	}
}

// LoadRangeTier returns the latest RangeTierRecord and CAS token for rangeID.
func (s *MemoryRangeTierMetadataStore) LoadRangeTier(ctx context.Context, rangeID string) (RangeTierRecord, string, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return RangeTierRecord{}, "", err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.records[rangeID]
	if !ok {
		return RangeTierRecord{}, "", ErrRangeTierMetaNotFound
	}
	return rec, s.tokens[rangeID], nil
}

// CompareAndSwapRangeTier atomically creates or updates rangeID's RangeTierRecord.
func (s *MemoryRangeTierMetadataStore) CompareAndSwapRangeTier(ctx context.Context, rangeID string, expectedToken string, next RangeTierRecord) (string, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return "", err
		}
	}
	if strings.TrimSpace(rangeID) == "" {
		return "", fmt.Errorf("%w: range_id is empty", ErrInvalidConfig)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	curTok, exists := s.tokens[rangeID]
	if expectedToken == "" {
		if exists {
			return "", fmt.Errorf("%w: range %q already exists (token %q)", ErrRangeTierMetaConflict, rangeID, curTok)
		}
	} else if !exists || curTok != expectedToken {
		return "", fmt.Errorf("%w: range %q expected token %q != current %q", ErrRangeTierMetaConflict, rangeID, expectedToken, curTok)
	}
	s.seq++
	newTok := "rt-cas-" + strconv.FormatUint(s.seq, 10)
	s.records[rangeID] = next
	s.tokens[rangeID] = newTok
	return newTok, nil
}

// TierTransitionStep identifies crash-injection checkpoints during Hot <-> Cold
// epoch handoffs for deterministic simulation testing.
type TierTransitionStep string

const (
	StepAfterHotSeal         TierTransitionStep = "after_hot_seal"
	StepAfterS3ManifestCAS   TierTransitionStep = "after_s3_manifest_cas"
	StepAfterMetaCAS         TierTransitionStep = "after_meta_cas"
	StepAfterColdMount       TierTransitionStep = "after_cold_mount"
	StepAfterColdSeal        TierTransitionStep = "after_cold_seal"
	StepAfterHydrateSharedDB TierTransitionStep = "after_hydrate_shared_db"
	StepAfterHotBoot         TierTransitionStep = "after_hot_boot"
)

// DemoteRangeConfig configures a crash-safe Hot (SharedDB+Raft) -> Cold
// (OpenHybridSnapshot + NodeColdCache + s3cas) per-range demotion and local
// NVMe reclamation.
type DemoteRangeConfig struct {
	Enabled                       bool
	RangeID                       string
	Host                          *PartitionHost
	Backend                       objstore.Backend
	Prefix                        string
	MetaStore                     RangeTierMetadataStore
	ExpectedManifestETag          *string
	RecoverExistingSealedManifest bool
	ColdCache                     ColdBlockCacheProvider
	ColdMountBaseDir              string
	ColdLogletFactory             LogletFactory
	StageDBOptions                *treedb.Options
	ColdDBOptions                 *treedb.Options
	PrefetchBlocks                int
	PruneHotWAL                   func(ctx context.Context, sealedWM replication.Watermark) error
	FaultHook                     func(step TierTransitionStep) error
	World                         *dst.World
}

// DemoteRangeResult summarizes a completed per-range Hot -> Cold demotion.
type DemoteRangeResult struct {
	RangeID         string
	RangePrefix     string
	ColdHost        *PartitionHost
	ColdMountDir    string
	Manifest        *objstore.SnapshotManifest
	ManifestETag    string
	MetaToken       string
	MetaRecord      RangeTierRecord
	SealedWatermark replication.Watermark
	PurgeStats      replication.RangePurgeStats
	MountLatency    time.Duration
}

// DemoteRangeToCold executes a crash-safe per-range Hot -> Cold epoch handoff:
//  1. Locks ONLY cfg.Host's transitionMu -> appendMu (never blocking sibling
//     hot ranges R2..RN on SharedDB).
//  2. Seals the active hot epoch and drains committed tail entries to SharedDB.
//  3. Exports a standalone range snapshot for [StartKey, EndKey) to
//     <prefix>/ranges/<RangeID>/ and publishes manifest.json via
//     objstore.PublishManifestConditional (HTTP 412 -> ErrFenced).
//  4. Atomically commits TierCold at Epoch+1 in _meta (RangeTierMetadataStore CAS).
//  5. Mounts the cold range lazily via objstore.OpenHybridSnapshot backed by
//     the shared node-wide ColdCache + s3cas loglet (WAL under <rangePrefix>/wal/...).
//  6. ONLY AFTER BOTH S3 manifest CAS AND _meta CAS succeed, calls
//     replication.PurgeRangeKeys on SharedDB and optional PruneHotWAL to
//     reclaim local NVMe space.
func DemoteRangeToCold(ctx context.Context, cfg DemoteRangeConfig) (*DemoteRangeResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !cfg.Enabled || cfg.Backend == nil {
		return nil, ErrTieringDisabled
	}
	if cfg.Host == nil {
		return nil, fmt.Errorf("%w: DemoteRangeConfig.Host is nil", ErrInvalidConfig)
	}
	if cfg.MetaStore == nil {
		return nil, fmt.Errorf("%w: DemoteRangeConfig.MetaStore is nil", ErrInvalidConfig)
	}
	if cfg.ColdLogletFactory == nil {
		return nil, fmt.Errorf("%w: DemoteRangeConfig.ColdLogletFactory is nil", ErrInvalidConfig)
	}
	if strings.TrimSpace(cfg.ColdMountBaseDir) == "" {
		return nil, fmt.Errorf("%w: DemoteRangeConfig.ColdMountBaseDir is empty", ErrInvalidConfig)
	}
	condBackend, ok := cfg.Backend.(objstore.ConditionalBackend)
	if !ok {
		return nil, fmt.Errorf("%w: %w: DemoteRangeToCold requires objstore.ConditionalBackend", ErrInvalidConfig, errors.ErrUnsupported)
	}
	gweBackend, ok := cfg.Backend.(objstore.GetWithETagBackend)
	if !ok {
		return nil, fmt.Errorf("%w: %w: DemoteRangeToCold requires objstore.GetWithETagBackend", ErrInvalidConfig, errors.ErrUnsupported)
	}

	h := cfg.Host
	if !h.rangeBoundsEnabled {
		return nil, fmt.Errorf("%w: %w: DemoteRangeToCold requires RangeBounds-enabled PartitionHost", ErrInvalidConfig, errors.ErrUnsupported)
	}
	rangeID := strings.TrimSpace(cfg.RangeID)
	if rangeID == "" {
		rangeID = h.partitionID
	}
	rangePrefix, err := RangeObjStorePrefix(cfg.Prefix, rangeID)
	if err != nil {
		return nil, err
	}
	world := cfg.World
	if world == nil {
		world = h.world
	}
	world = dst.Or(world)

	// Outer-Lock Serialization: lock ONLY this range's transitionMu -> appendMu.
	// Sibling hot ranges R2..RN on SharedDB are NEVER blocked!
	h.transitionMu.Lock()
	defer h.transitionMu.Unlock()

	h.appendMu.Lock()
	appendLocked := true
	unlockAppend := func() {
		if appendLocked {
			h.appendMu.Unlock()
			appendLocked = false
		}
	}
	defer unlockAppend()

	h.opMu.Lock()
	if h.closed {
		h.opMu.Unlock()
		return nil, ErrClosed
	}
	if h.role != RolePrimary {
		h.opMu.Unlock()
		return nil, ErrReadOnlyReplica
	}
	if h.vlog == nil {
		h.opMu.Unlock()
		return nil, ErrNoActiveLoglet
	}
	vlog := h.vlog
	curTier := vlog.Tier()
	curEpoch := vlog.Epoch()
	partID := h.partitionID
	ownerID := h.ownerID
	applyFn := h.applyFn
	applyFactory := h.applyFuncFactory
	canBatch := h.canBatchApply
	bounds := h.rangeBounds.Clone()
	rangeEpoch := h.rangeEpoch.Load()
	h.opMu.Unlock()

	if curTier != TierHotSafekeeper {
		return nil, fmt.Errorf("%w: expected %s for demotion, got %s", ErrInvalidTierTransition, TierHotSafekeeper, curTier)
	}

	metaRec, metaToken, err := cfg.MetaStore.LoadRangeTier(ctx, rangeID)
	if err != nil {
		return nil, fmt.Errorf("virtuallog: load range tier metadata for %q: %w", rangeID, err)
	}
	if metaRec.Epoch > curEpoch {
		return nil, fmt.Errorf("%w: range %q _meta epoch %d > host epoch %d", ErrFenced, rangeID, metaRec.Epoch, curEpoch)
	}
	if metaRec.Tier != TierHotSafekeeper || metaRec.Epoch != curEpoch {
		return nil, fmt.Errorf("%w: range %q _meta state (%s, e=%d) != host (%s, e=%d)", ErrInvalidTierTransition, rangeID, metaRec.Tier, metaRec.Epoch, curTier, curEpoch)
	}

	expectedManifestETag := strings.TrimSpace(metaRec.ManifestETag)
	if cfg.ExpectedManifestETag != nil {
		expectedManifestETag = strings.TrimSpace(*cfg.ExpectedManifestETag)
	}

	// Step 1: Seal hot Safekeeper epoch and drain all committed entries to SharedDB.
	sealedIdx, err := vlog.Seal(ctx)
	if err != nil {
		return nil, fmt.Errorf("virtuallog: seal hot epoch %d for %q: %w", curEpoch, rangeID, err)
	}

	h.applyMu.Lock()
	drainErr := h.replayFromLogletUnderApplyMu(ctx, vlog.ActiveLoglet(), sealedIdx)
	var sealedWM replication.Watermark
	if drainErr == nil {
		sealedWM, drainErr = h.appliedWatermarkUnderApplyMu()
	}
	h.applyMu.Unlock()
	if drainErr != nil {
		return nil, fmt.Errorf("virtuallog: drain hot epoch %d for %q: %w", curEpoch, rangeID, drainErr)
	}
	if sealedWM.Index == 0 {
		return nil, fmt.Errorf("%w: cannot demote empty range %q with index 0", replication.ErrInvalidWatermark, rangeID)
	}
	if cfg.FaultHook != nil {
		if ferr := cfg.FaultHook(StepAfterHotSeal); ferr != nil {
			return nil, ferr
		}
	}

	// Step 2: Export standalone range snapshot to <prefix>/ranges/<RangeID>/ and
	// publish manifest.json via PublishManifestConditional (HTTP 412 -> ErrFenced).
	blockSize := int64(objstore.DefaultBlockSize)
	if cfg.ColdCache != nil && cfg.ColdCache.BlockSize() > 0 {
		blockSize = cfg.ColdCache.BlockSize()
	}
	manifest, newETag, err := exportAndPublishStandaloneRangeSnapshot(
		ctx,
		h,
		cfg.Backend,
		condBackend,
		gweBackend,
		rangePrefix,
		sealedWM,
		expectedManifestETag,
		blockSize,
		cfg.StageDBOptions,
		cfg.RecoverExistingSealedManifest,
	)
	if err != nil {
		return nil, err
	}
	if cfg.FaultHook != nil {
		if ferr := cfg.FaultHook(StepAfterS3ManifestCAS); ferr != nil {
			return nil, ferr
		}
	}

	// Step 3: Atomically commit TierCold at Epoch+1 in _meta (MetadataStore CAS).
	// CRITICAL SAFETY INVARIANT: PurgeRangeKeys & PruneHotWAL MUST NOT run
	// until BOTH Step 2 (S3 CAS) AND Step 3 (_meta CAS) have succeeded!
	nextEpoch := curEpoch + 1
	nextMeta := RangeTierRecord{
		RangeID:      rangeID,
		PartitionID:  partID,
		Tier:         TierColdS3CAS,
		Epoch:        nextEpoch,
		RangeEpoch:   rangeEpoch,
		ManifestETag: newETag,
		SnapshotID:   manifest.SnapshotID,
		Watermark:    sealedWM,
		UpdatedAt:    world.Now().UTC(),
	}
	newMetaToken, err := cfg.MetaStore.CompareAndSwapRangeTier(ctx, rangeID, metaToken, nextMeta)
	if err != nil {
		if errors.Is(err, ErrRangeTierMetaConflict) {
			return nil, fmt.Errorf("%w: %w", ErrFenced, err)
		}
		return nil, fmt.Errorf("virtuallog: commit _meta TierCold for %q: %w", rangeID, err)
	}
	if cfg.FaultHook != nil {
		if ferr := cfg.FaultHook(StepAfterMetaCAS); ferr != nil {
			return nil, ferr
		}
	}

	// Step 4: Open s3cas cold Loglet at Epoch+1 and mount lazy OpenHybridSnapshot
	// backed by the shared node-wide ColdCache.
	coldLoglet, err := cfg.ColdLogletFactory(ctx, nextEpoch)
	if err != nil {
		return nil, fmt.Errorf("virtuallog: open cold loglet epoch %d for %q: %w", nextEpoch, rangeID, err)
	}
	if coldLoglet == nil {
		return nil, fmt.Errorf("%w: cold loglet factory returned nil", ErrNoActiveLoglet)
	}
	if coldLoglet.Epoch() != nextEpoch || coldLoglet.Tier() != TierColdS3CAS {
		_ = coldLoglet.Close()
		return nil, fmt.Errorf("%w: cold loglet returned (tier=%s, epoch=%d), want (%s, %d)", ErrInvalidTierTransition, coldLoglet.Tier(), coldLoglet.Epoch(), TierColdS3CAS, nextEpoch)
	}

	coldMountDir := filepath.Join(cfg.ColdMountBaseDir, fmt.Sprintf("%s-e%d-%d", rangeID, nextEpoch, world.Now().UnixNano()))
	var hybridOpts objstore.OpenOptions
	if cfg.ColdCache != nil {
		hybridOpts.RAMCache = cfg.ColdCache.RAMCache()
		hybridOpts.DiskCache = cfg.ColdCache.DiskCache()
		hybridOpts.BlockSize = cfg.ColdCache.BlockSize()
	}
	if cfg.PrefetchBlocks > 0 {
		hybridOpts.PrefetchBlocks = cfg.PrefetchBlocks
	}
	if cfg.ColdDBOptions != nil {
		cp := *cfg.ColdDBOptions
		hybridOpts.DBOptions = &cp
	}

	bCopy := bounds.Clone()
	mountStart := time.Now()
	coldHost, err := OpenPartitionHost(ctx, PartitionHostConfig{
		PartitionID:      partID,
		OwnerID:          ownerID,
		DBDir:            coldMountDir,
		Backend:          cfg.Backend,
		Prefix:           rangePrefix,
		RangeBounds:      &bCopy,
		RangeEpoch:       rangeEpoch,
		Loglet:           coldLoglet,
		ApplyFunc:        applyFn,
		ApplyFuncFactory: applyFactory,
		CanBatchApply:    canBatch,
		ApplierOpts: replication.Options{
			Bounds:                  &bCopy,
			UseSystemRangeNamespace: true,
		},
		DBOptions:      cfg.ColdDBOptions,
		HybridMount:    true,
		HybridOpenOpts: hybridOpts,
		World:          world,
	})
	mountLatency := time.Since(mountStart)
	if err != nil {
		_ = coldLoglet.Close()
		_ = os.RemoveAll(coldMountDir)
		return nil, fmt.Errorf("virtuallog: lazy cold mount %q: %w", rangeID, err)
	}
	if cfg.FaultHook != nil {
		if ferr := cfg.FaultHook(StepAfterColdMount); ferr != nil {
			_ = coldHost.Close()
			_ = os.RemoveAll(coldMountDir)
			return nil, ferr
		}
	}

	// Step 5: Reclaim local NVMe on SharedDB via PurgeRangeKeys (ONLY reached
	// after BOTH S3 manifest CAS AND _meta CAS committed!).
	h.applyMu.Lock()
	h.dbMu.Lock()
	var purgeStats replication.RangePurgeStats
	var purgeErr error
	if !h.dbClosed && h.db != nil && h.applier != nil {
		purgeStats, purgeErr = replication.PurgeRangeKeys(ctx, h.db, bounds, partID, replication.RangeSnapshotCutOptions{
			Bounds:                  bounds,
			UseSystemRangeNamespace: h.applier.UsesSystemRangeNamespace(),
			KeyPrefix:               h.keyPrefix,
			Applier:                 h.applier,
			Sync:                    true,
		})
	}
	h.dbMu.Unlock()
	h.applyMu.Unlock()
	if purgeErr != nil {
		_ = coldHost.Close()
		_ = os.RemoveAll(coldMountDir)
		return nil, fmt.Errorf("virtuallog: purge SharedDB range %q after cold handoff: %w", rangeID, purgeErr)
	}

	// Release appendMu BEFORE closing old hot host (closeHost acquires appendMu).
	// Hot vlog is already sealed so no writes can enter before Close completes.
	unlockAppend()
	_ = h.Close()

	if cfg.PruneHotWAL != nil {
		if perr := cfg.PruneHotWAL(ctx, sealedWM); perr != nil {
			return nil, fmt.Errorf("virtuallog: prune hot WAL for %q: %w", rangeID, perr)
		}
	}
	if cfg.ColdCache != nil {
		_, _ = cfg.ColdCache.EnforceDiskBudget()
	}

	return &DemoteRangeResult{
		RangeID:         rangeID,
		RangePrefix:     rangePrefix,
		ColdHost:        coldHost,
		ColdMountDir:    coldMountDir,
		Manifest:        manifest,
		ManifestETag:    newETag,
		MetaToken:       newMetaToken,
		MetaRecord:      nextMeta,
		SealedWatermark: sealedWM,
		PurgeStats:      purgeStats,
		MountLatency:    mountLatency,
	}, nil
}

// spillBuffer buffers range snapshot streams in RAM up to maxRangeStageInMemBytes
// (4 MiB) and spills to a temporary file above that so multi-GB range demotions
// and promotions never spike heap memory while remaining single-goroutine
// deterministic under go-dst-kit.
type spillBuffer struct {
	mem   []byte
	file  *os.File
	path  string
	total int64
}

func (b *spillBuffer) Write(p []byte) (int, error) {
	if b.file == nil && b.total+int64(len(p)) > maxRangeStageInMemBytes {
		f, err := os.CreateTemp("", "treedb-tier-spill-*")
		if err != nil {
			return 0, err
		}
		b.file = f
		b.path = f.Name()
		if len(b.mem) > 0 {
			if _, werr := b.file.Write(b.mem); werr != nil {
				return 0, werr
			}
			b.mem = nil
		}
	}
	if b.file != nil {
		n, err := b.file.Write(p)
		b.total += int64(n)
		return n, err
	}
	b.mem = append(b.mem, p...)
	b.total += int64(len(p))
	return len(p), nil
}

func (b *spillBuffer) reader() (io.Reader, error) {
	if b.file != nil {
		if _, err := b.file.Seek(0, io.SeekStart); err != nil {
			return nil, err
		}
		return b.file, nil
	}
	return bytes.NewReader(b.mem), nil
}

func (b *spillBuffer) close() {
	if b.file != nil {
		_ = b.file.Close()
		b.file = nil
	}
	if b.path != "" {
		_ = os.Remove(b.path)
		b.path = ""
	}
	b.mem = nil
}

func exportAndPublishStandaloneRangeSnapshot(
	ctx context.Context,
	h *PartitionHost,
	backend objstore.Backend,
	condBackend objstore.ConditionalBackend,
	gweBackend objstore.GetWithETagBackend,
	rangePrefix string,
	sealedWM replication.Watermark,
	expectedETag string,
	blockSize int64,
	stageDBOpts *treedb.Options,
	recoverExistingSealed bool,
) (*objstore.SnapshotManifest, string, error) {
	// Export [StartKey, EndKey) + \x00sys/range/<partID>/ stream from SharedDB
	// into a bounded-RAM spill buffer (4 MiB RAM, spills to temp file above).
	var streamBuf spillBuffer
	defer streamBuf.close()
	if _, err := h.ExportRangeToWriter(ctx, &streamBuf); err != nil {
		return nil, "", fmt.Errorf("virtuallog: export range stream for %q: %w", h.partitionID, err)
	}
	streamRd, err := streamBuf.reader()
	if err != nil {
		return nil, "", fmt.Errorf("virtuallog: rewind range stream for %q: %w", h.partitionID, err)
	}

	stageDir, err := os.MkdirTemp("", "treedb-range-tier-stage-*")
	if err != nil {
		return nil, "", fmt.Errorf("virtuallog: create standalone stage dir: %w", err)
	}
	defer func() { _ = os.RemoveAll(stageDir) }()

	var dbOpts treedb.Options
	if stageDBOpts != nil {
		dbOpts = *stageDBOpts
	} else {
		dbOpts = treedb.OptionsFor(treedb.ProfileDurable, stageDir)
		dbOpts.ValueLog.PointerThreshold = defaultColdStagePointerThreshold
	}
	dbOpts.Dir = stageDir

	stageDB, err := treedb.Open(dbOpts)
	if err != nil {
		return nil, "", fmt.Errorf("virtuallog: open standalone stage DB: %w", err)
	}
	defer func() { _ = stageDB.Close() }()

	bounds := h.rangeBounds.Clone()
	stageApplier, err := replication.NewStateApplier(stageDB, replication.Options{
		Bounds:                  &bounds,
		UseSystemRangeNamespace: true,
	})
	if err != nil {
		return nil, "", fmt.Errorf("virtuallog: create stage applier: %w", err)
	}
	if _, err := replication.InstallRangeSnapshotCutStream(ctx, stageDB, streamRd, replication.RangeSnapshotCutOptions{
		Bounds:                  bounds,
		UseSystemRangeNamespace: true,
		Applier:                 stageApplier,
		Sync:                    true,
	}); err != nil {
		return nil, "", fmt.Errorf("virtuallog: install range stream into stage DB: %w", err)
	}

	gotWM, err := stageApplier.AppliedWatermark(h.partitionID)
	if err != nil {
		return nil, "", fmt.Errorf("virtuallog: verify stage DB watermark: %w", err)
	}
	if gotWM != sealedWM {
		return nil, "", fmt.Errorf("%w: stage DB watermark %+v != sealed %+v", replication.ErrWatermarkMismatch, gotWM, sealedWM)
	}

	pubOpts := objstore.PublishOptions{
		BlockSize:      blockSize,
		PartitionID:    sealedWM.PartitionID,
		ConsensusEpoch: sealedWM.Epoch,
		ConsensusTerm:  sealedWM.Term,
		ConsensusIndex: sealedWM.Index,
	}
	manifest, err := objstore.StageIncrementalSnapshot(ctx, stageDB, stageDir, backend, rangePrefix, nil, pubOpts)
	if err != nil {
		return nil, "", fmt.Errorf("virtuallog: stage standalone range snapshot %q: %w", rangePrefix, err)
	}
	manifest.PartitionID = sealedWM.PartitionID
	manifest.ConsensusEpoch = sealedWM.Epoch
	manifest.ConsensusTerm = sealedWM.Term
	manifest.ConsensusIndex = sealedWM.Index

	newETag, err := objstore.PublishManifestConditional(ctx, condBackend, rangePrefix, manifest, expectedETag)
	if err != nil {
		if errors.Is(err, objstore.ErrPreconditionFailed) {
			if recoverExistingSealed {
				adopted, adoptedETag, ok := tryAdoptExactSealedManifest(ctx, gweBackend, rangePrefix, sealedWM)
				if ok {
					return adopted, adoptedETag, nil
				}
			}
			return nil, "", fmt.Errorf("%w: %w", ErrFenced, err)
		}
		return nil, "", fmt.Errorf("virtuallog: publish range manifest %q: %w", rangePrefix, err)
	}
	return cloneSnapshotManifest(manifest), strings.TrimSpace(newETag), nil
}

func tryAdoptExactSealedManifest(
	ctx context.Context,
	gwe objstore.GetWithETagBackend,
	rangePrefix string,
	sealedWM replication.Watermark,
) (*objstore.SnapshotManifest, string, bool) {
	manifestKey := path.Join(rangePrefix, objstore.DefaultManifestFileName)
	raw, etag, err := gwe.GetWithETag(ctx, manifestKey)
	if err != nil || strings.TrimSpace(etag) == "" {
		return nil, "", false
	}
	var m objstore.SnapshotManifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, "", false
	}
	if m.PartitionID == sealedWM.PartitionID &&
		m.ConsensusEpoch == sealedWM.Epoch &&
		m.ConsensusTerm == sealedWM.Term &&
		m.ConsensusIndex == sealedWM.Index {
		return cloneSnapshotManifest(&m), strings.TrimSpace(etag), true
	}
	return nil, "", false
}

// PromoteRangeConfig configures a crash-safe Cold (OpenHybridSnapshot + s3cas)
// -> Hot (SharedDB + Safekeeper Raft) per-range promotion.
type PromoteRangeConfig struct {
	Enabled          bool
	RangeID          string
	ColdHost         *PartitionHost
	ColdMountDir     string
	SharedDB         *treedb.DB
	MetaStore        RangeTierMetadataStore
	HotLogletFactory LogletFactory
	OwnerID          string
	ApplyFunc        replication.ApplyFunc
	ApplyFuncFactory func(db *treedb.DB) replication.ApplyFunc
	CanBatchApply    func(env replication.CommandEnvelope) bool
	ColdCache        ColdBlockCacheProvider
	FaultHook        func(step TierTransitionStep) error
	World            *dst.World
}

// PromoteRangeResult summarizes a completed per-range Cold -> Hot promotion.
type PromoteRangeResult struct {
	RangeID         string
	HotHost         *PartitionHost
	MetaToken       string
	MetaRecord      RangeTierRecord
	SealedWatermark replication.Watermark
	HydratedStats   replication.RangeSnapshotStats
}

// PromoteRangeToHot executes a crash-safe per-range Cold -> Hot epoch handoff:
//  1. Locks ONLY cfg.ColdHost's transitionMu -> appendMu (never blocking sibling
//     ranges on SharedDB).
//  2. Seals s3cas Epoch E and drains any remaining cold WAL tail segments.
//  3. Hydrates [StartKey, EndKey) (base hybrid snapshot + cold WAL overlay) into
//     SharedDB via replication.InstallRangeSnapshotCutStream.
//  4. Boots the Hot Loglet & PartitionHost at Epoch+1 on SharedDB.
//  5. Atomically commits TierHot in _meta via RangeTierMetadataStore CAS.
//  6. Cleanly closes the temporary OpenHybridSnapshot handle and deletes its
//     local cold mount directory.
func PromoteRangeToHot(ctx context.Context, cfg PromoteRangeConfig) (*PromoteRangeResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !cfg.Enabled {
		return nil, ErrTieringDisabled
	}
	if cfg.ColdHost == nil {
		return nil, fmt.Errorf("%w: PromoteRangeConfig.ColdHost is nil", ErrInvalidConfig)
	}
	if cfg.SharedDB == nil {
		return nil, fmt.Errorf("%w: PromoteRangeConfig.SharedDB is nil", ErrInvalidConfig)
	}
	if cfg.MetaStore == nil {
		return nil, fmt.Errorf("%w: PromoteRangeConfig.MetaStore is nil", ErrInvalidConfig)
	}
	if cfg.HotLogletFactory == nil {
		return nil, fmt.Errorf("%w: PromoteRangeConfig.HotLogletFactory is nil", ErrInvalidConfig)
	}

	ch := cfg.ColdHost
	if !ch.rangeBoundsEnabled {
		return nil, fmt.Errorf("%w: %w: PromoteRangeToHot requires RangeBounds-enabled ColdHost", ErrInvalidConfig, errors.ErrUnsupported)
	}
	rangeID := strings.TrimSpace(cfg.RangeID)
	if rangeID == "" {
		rangeID = ch.partitionID
	}
	world := cfg.World
	if world == nil {
		world = ch.world
	}
	world = dst.Or(world)

	ch.transitionMu.Lock()
	defer ch.transitionMu.Unlock()

	ch.appendMu.Lock()
	appendLocked := true
	unlockAppend := func() {
		if appendLocked {
			ch.appendMu.Unlock()
			appendLocked = false
		}
	}
	defer unlockAppend()

	ch.opMu.Lock()
	if ch.closed {
		ch.opMu.Unlock()
		return nil, ErrClosed
	}
	if ch.role != RolePrimary {
		ch.opMu.Unlock()
		return nil, ErrReadOnlyReplica
	}
	if ch.vlog == nil {
		ch.opMu.Unlock()
		return nil, ErrNoActiveLoglet
	}
	vlog := ch.vlog
	curTier := vlog.Tier()
	curEpoch := vlog.Epoch()
	partID := ch.partitionID
	ownerID := strings.TrimSpace(cfg.OwnerID)
	if ownerID == "" {
		ownerID = ch.ownerID
	}
	applyFn := cfg.ApplyFunc
	if applyFn == nil {
		applyFn = ch.applyFn
	}
	applyFactory := cfg.ApplyFuncFactory
	if applyFactory == nil {
		applyFactory = ch.applyFuncFactory
	}
	canBatch := cfg.CanBatchApply
	if canBatch == nil {
		canBatch = ch.canBatchApply
	}
	bounds := ch.rangeBounds.Clone()
	rangeEpoch := ch.rangeEpoch.Load()
	curETag := ch.expectedETag
	curSnapID := ch.MountedSnapshotID()
	ch.opMu.Unlock()

	if curTier != TierColdS3CAS {
		return nil, fmt.Errorf("%w: expected %s for promotion, got %s", ErrInvalidTierTransition, TierColdS3CAS, curTier)
	}

	metaRec, metaToken, err := cfg.MetaStore.LoadRangeTier(ctx, rangeID)
	if err != nil {
		return nil, fmt.Errorf("virtuallog: load range tier metadata for %q: %w", rangeID, err)
	}
	if metaRec.Epoch > curEpoch {
		return nil, fmt.Errorf("%w: range %q _meta epoch %d > cold host epoch %d", ErrFenced, rangeID, metaRec.Epoch, curEpoch)
	}
	if metaRec.Tier != TierColdS3CAS || metaRec.Epoch != curEpoch {
		return nil, fmt.Errorf("%w: range %q _meta state (%s, e=%d) != cold host (%s, e=%d)", ErrInvalidTierTransition, rangeID, metaRec.Tier, metaRec.Epoch, curTier, curEpoch)
	}

	// Step 1: Seal s3cas Epoch E and drain remaining cold WAL tail.
	sealedIdx, err := vlog.Seal(ctx)
	if err != nil {
		return nil, fmt.Errorf("virtuallog: seal cold epoch %d for %q: %w", curEpoch, rangeID, err)
	}

	ch.applyMu.Lock()
	drainErr := ch.replayFromLogletUnderApplyMu(ctx, vlog.ActiveLoglet(), sealedIdx)
	var sealedWM replication.Watermark
	if drainErr == nil {
		sealedWM, drainErr = ch.appliedWatermarkUnderApplyMu()
	}
	ch.applyMu.Unlock()
	if drainErr != nil {
		return nil, fmt.Errorf("virtuallog: drain cold epoch %d for %q: %w", curEpoch, rangeID, drainErr)
	}
	if cfg.FaultHook != nil {
		if ferr := cfg.FaultHook(StepAfterColdSeal); ferr != nil {
			return nil, ferr
		}
	}

	// Step 2: Hydrate [StartKey, EndKey) (base hybrid remote segments + all cold
	// s3cas WAL overlay writes) into SharedDB via InstallRangeSnapshotCutStream.
	var streamBuf spillBuffer
	defer streamBuf.close()
	if _, err := ch.ExportRangeToWriter(ctx, &streamBuf); err != nil {
		return nil, fmt.Errorf("virtuallog: export cold range %q for hydration: %w", rangeID, err)
	}
	streamRd, err := streamBuf.reader()
	if err != nil {
		return nil, fmt.Errorf("virtuallog: rewind cold range %q stream: %w", rangeID, err)
	}
	hydrateStats, err := replication.InstallRangeSnapshotCutStream(ctx, cfg.SharedDB, streamRd, replication.RangeSnapshotCutOptions{
		Bounds:                  bounds,
		UseSystemRangeNamespace: true,
		Sync:                    true,
	})
	if err != nil {
		return nil, fmt.Errorf("virtuallog: hydrate SharedDB range %q: %w", rangeID, err)
	}
	if cfg.FaultHook != nil {
		if ferr := cfg.FaultHook(StepAfterHydrateSharedDB); ferr != nil {
			return nil, ferr
		}
	}

	// Step 3: Boot Hot Loglet & PartitionHost at Epoch+1 on SharedDB.
	nextEpoch := curEpoch + 1
	hotLoglet, err := cfg.HotLogletFactory(ctx, nextEpoch)
	if err != nil {
		return nil, fmt.Errorf("virtuallog: open hot loglet epoch %d for %q: %w", nextEpoch, rangeID, err)
	}
	if hotLoglet == nil {
		return nil, fmt.Errorf("%w: hot loglet factory returned nil", ErrNoActiveLoglet)
	}
	if hotLoglet.Epoch() != nextEpoch || hotLoglet.Tier() != TierHotSafekeeper {
		_ = hotLoglet.Close()
		return nil, fmt.Errorf("%w: hot loglet returned (tier=%s, epoch=%d), want (%s, %d)", ErrInvalidTierTransition, hotLoglet.Tier(), hotLoglet.Epoch(), TierHotSafekeeper, nextEpoch)
	}

	bCopy := bounds.Clone()
	hotHost, err := OpenPartitionHost(ctx, PartitionHostConfig{
		PartitionID:            partID,
		OwnerID:                ownerID,
		SharedDB:               cfg.SharedDB,
		RangeBounds:            &bCopy,
		RangeEpoch:             rangeEpoch,
		Loglet:                 hotLoglet,
		ApplyFunc:              applyFn,
		ApplyFuncFactory:       applyFactory,
		CanBatchApply:          canBatch,
		AllowNoSnapshotBackend: true,
		World:                  world,
	})
	if err != nil {
		_ = hotLoglet.Close()
		return nil, fmt.Errorf("virtuallog: open promoted hot host for %q: %w", rangeID, err)
	}
	if cfg.FaultHook != nil {
		if ferr := cfg.FaultHook(StepAfterHotBoot); ferr != nil {
			_ = hotHost.Close()
			return nil, ferr
		}
	}

	// Step 4: Atomically commit TierHot at Epoch+1 in _meta.
	if curETag == "" {
		curETag = metaRec.ManifestETag
	}
	if curSnapID == "" {
		curSnapID = metaRec.SnapshotID
	}
	nextMeta := RangeTierRecord{
		RangeID:      rangeID,
		PartitionID:  partID,
		Tier:         TierHotSafekeeper,
		Epoch:        nextEpoch,
		RangeEpoch:   rangeEpoch,
		ManifestETag: curETag,
		SnapshotID:   curSnapID,
		Watermark:    sealedWM,
		UpdatedAt:    world.Now().UTC(),
	}
	newMetaToken, err := cfg.MetaStore.CompareAndSwapRangeTier(ctx, rangeID, metaToken, nextMeta)
	if err != nil {
		_ = hotHost.Close()
		if errors.Is(err, ErrRangeTierMetaConflict) {
			return nil, fmt.Errorf("%w: %w", ErrFenced, err)
		}
		return nil, fmt.Errorf("virtuallog: commit _meta TierHot for %q: %w", rangeID, err)
	}

	// Step 5: Release appendMu BEFORE closing ColdHost (which cleanly closes
	// OpenHybridSnapshot's RemoteHandle and s3cas loglet), then delete the
	// temporary cold mount directory.
	unlockAppend()
	_ = ch.Close()
	if trimmedDir := strings.TrimSpace(cfg.ColdMountDir); trimmedDir != "" {
		_ = os.RemoveAll(trimmedDir)
	}
	if cfg.ColdCache != nil {
		_, _ = cfg.ColdCache.EnforceDiskBudget()
	}

	return &PromoteRangeResult{
		RangeID:         rangeID,
		HotHost:         hotHost,
		MetaToken:       newMetaToken,
		MetaRecord:      nextMeta,
		SealedWatermark: sealedWM,
		HydratedStats:   hydrateStats,
	}, nil
}

// BoundedColdWALCompactorConfig configures ADR 08 mandatory non-blocking
// background COW snapshot compaction bounding uncompacted s3cas cold WAL depth
// (<= 64 segments or <= 32 MiB) so cold-mount RTO stays < 500ms.
type BoundedColdWALCompactorConfig struct {
	Host           *PartitionHost
	MaxWALSegments int
	MaxWALBytes    int64
	TriggerCh      <-chan replication.Watermark
	TriggerDstCh   dst.Chan[replication.Watermark]
	Interval       time.Duration
	PruneWAL       func(ctx context.Context, durableWM replication.Watermark) error
	RunRemoteGC    bool
	GCOptions      objstore.GCOptions
	OnCompact      func(MaintenanceCycleResult)
	OnError        func(error)
	World          *dst.World
}

// ColdWALCompactorStats reports execution counters and configured ADR 08 limits.
type ColdWALCompactorStats struct {
	Compactions        uint64
	LastCompactedWM    replication.Watermark
	LastCompactLatency time.Duration
	MaxWALSegments     int
	MaxWALBytes        int64
}

// BoundedColdWALCompactor enforces ADR 08 bounded uncompacted cold WAL depth
// via non-blocking background COW CheckpointCut + WAL pruning.
type BoundedColdWALCompactor struct {
	maxWALSegments int
	maxWALBytes    int64
	worker         *MaintenanceWorker
	triggerCh      chan replication.Watermark

	mu                 dst.Mutex
	compactions        atomic.Uint64
	lastCompactedWM    replication.Watermark
	lastCompactLatency time.Duration
}

// NewBoundedColdWALCompactor validates ADR 08 bounds and constructs a
// BoundedColdWALCompactor for a cold-mounted PartitionHost.
func NewBoundedColdWALCompactor(cfg BoundedColdWALCompactorConfig) (*BoundedColdWALCompactor, error) {
	if cfg.Host == nil {
		return nil, fmt.Errorf("%w: BoundedColdWALCompactorConfig.Host is nil", ErrInvalidConfig)
	}
	maxSegs := cfg.MaxWALSegments
	if maxSegs <= 0 {
		maxSegs = DefaultMaxColdWALSegments
	}
	if maxSegs > MaxColdWALSegmentsCap {
		return nil, fmt.Errorf("%w: MaxWALSegments %d exceeds ADR 08 cap %d", ErrInvalidConfig, maxSegs, MaxColdWALSegmentsCap)
	}
	maxBytes := cfg.MaxWALBytes
	if maxBytes <= 0 {
		maxBytes = DefaultMaxColdWALBytes
	}
	if maxBytes > MaxColdWALBytesCap {
		return nil, fmt.Errorf("%w: MaxWALBytes %d exceeds ADR 08 cap %d", ErrInvalidConfig, maxBytes, MaxColdWALBytesCap)
	}

	c := &BoundedColdWALCompactor{
		maxWALSegments: maxSegs,
		maxWALBytes:    maxBytes,
	}

	trigCh := cfg.TriggerCh
	if trigCh == nil && cfg.TriggerDstCh == (dst.Chan[replication.Watermark]{}) {
		c.triggerCh = make(chan replication.Watermark, 1)
		trigCh = c.triggerCh
	}

	worker, err := NewMaintenanceWorker(MaintenanceConfig{
		Host:         cfg.Host,
		TriggerCh:    trigCh,
		TriggerDstCh: cfg.TriggerDstCh,
		Interval:     cfg.Interval,
		PruneWAL:     cfg.PruneWAL,
		RunRemoteGC:  cfg.RunRemoteGC,
		GCOptions:    cfg.GCOptions,
		World:        cfg.World,
		OnError:      cfg.OnError,
		OnCycle: func(res MaintenanceCycleResult) {
			if !res.Skipped {
				c.compactions.Add(1)
				c.mu.Lock()
				c.lastCompactedWM = res.Watermark
				c.mu.Unlock()
			}
			if cfg.OnCompact != nil {
				cfg.OnCompact(res)
			}
		},
	})
	if err != nil {
		return nil, err
	}
	c.worker = worker
	return c, nil
}

// Start launches the non-blocking background compaction loop.
func (c *BoundedColdWALCompactor) Start(ctx context.Context) {
	if c != nil && c.worker != nil {
		c.worker.Start(ctx)
	}
}

// Stop halts the background compaction loop and waits for clean exit.
func (c *BoundedColdWALCompactor) Stop() {
	if c != nil && c.worker != nil {
		c.worker.Stop()
	}
}

// TriggerCh returns the compactor's non-blocking send channel when using the
// built-in buffered trigger queue (nil if an external TriggerCh/TriggerDstCh was supplied).
func (c *BoundedColdWALCompactor) TriggerCh() chan<- replication.Watermark {
	if c == nil {
		return nil
	}
	return c.triggerCh
}

// Trigger enqueues a non-blocking compaction signal when uncompacted s3cas WAL
// depth reaches MaxWALSegments or MaxWALBytes. Never blocks the caller.
func (c *BoundedColdWALCompactor) Trigger(wm replication.Watermark) bool {
	if c == nil || c.triggerCh == nil {
		return false
	}
	select {
	case c.triggerCh <- wm:
		return true
	default:
		return false
	}
}

// CompactOnce executes one synchronous COW cold snapshot cut + WAL prune cycle.
func (c *BoundedColdWALCompactor) CompactOnce(ctx context.Context) (MaintenanceCycleResult, error) {
	if c == nil || c.worker == nil {
		return MaintenanceCycleResult{}, ErrClosed
	}
	start := time.Now()
	res, err := c.worker.RunOnce(ctx)
	dur := time.Since(start)
	if err == nil && !res.Skipped {
		c.compactions.Add(1)
		c.mu.Lock()
		c.lastCompactedWM = res.Watermark
		c.lastCompactLatency = dur
		c.mu.Unlock()
	}
	return res, err
}

// Stats returns a point-in-time snapshot of compaction counts and ADR 08 limits.
func (c *BoundedColdWALCompactor) Stats() ColdWALCompactorStats {
	if c == nil {
		return ColdWALCompactorStats{}
	}
	c.mu.Lock()
	wm := c.lastCompactedWM
	lat := c.lastCompactLatency
	c.mu.Unlock()
	return ColdWALCompactorStats{
		Compactions:        c.compactions.Load(),
		LastCompactedWM:    wm,
		LastCompactLatency: lat,
		MaxWALSegments:     c.maxWALSegments,
		MaxWALBytes:        c.maxWALBytes,
	}
}

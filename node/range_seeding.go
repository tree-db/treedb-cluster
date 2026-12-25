package node

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"treedb.dev/objstore"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/rangedir"
	"github.com/tree-db/treedb-distributed/transport/tcp"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

const (
	defaultSeederMinIndexDelta      uint64 = 1
	defaultSeederMaxFollowerLag     uint64 = 64
	defaultSeederHydrateConcurrency        = 8
	defaultSeederUploadConcurrency         = 4
)

// HydrateSource identifies whether a replica range hydration was served from
// off-leader S3/R2 object storage or via M2-3 P2P TCP range streaming.
type HydrateSource string

const (
	HydrateSourceObjStore HydrateSource = "objstore"
	HydrateSourceP2P      HydrateSource = "p2p"
)

// StagingCandidate describes one replica eligible for off-leader range
// snapshot staging.
type StagingCandidate struct {
	NodeID       uint64
	Host         *virtuallog.PartitionHost
	IsLeader     bool
	Healthy      bool
	AppliedIndex uint64
}

// RangeSeederConfig configures opt-in S3/R2 off-leader range snapshot staging
// and parallel replica hydration with automatic M2-3 P2P TCP fallback.
type RangeSeederConfig struct {
	Manager              *RangeManager
	Backend              objstore.Backend // optional; nil keeps 100% M2-3 P2P TCP behavior
	Prefix               string
	StageInterval        time.Duration
	MinIndexDelta        uint64
	MaxFollowerLag       uint64
	TargetChunkBytes     int
	MinChunkBytes        int
	MaxChunkBytes        int
	UploadConcurrency    int
	HydrateConcurrency   int
	MaxUploadBytesPerSec int64
	MaxRetries           int
	RetryBaseDelay       time.Duration
	// PreferFollowerStaging prefers staging from a caught-up non-leader
	// follower so the OLTP leader pays 0 snapshot read/network tax. Defaults to true.
	PreferFollowerStaging *bool
	// AllowPrimaryFallback permits low-priority primary COW snapshot staging
	// ONLY when no caught-up follower exists. Defaults to true.
	AllowPrimaryFallback *bool
	// HasCaughtUpFollower optionally reports whether another non-leader replica
	// for rangeID is caught up (within MaxFollowerLag of leaderIndex) so a
	// leader node can defer staging off-leader.
	HasCaughtUpFollower func(ctx context.Context, rangeID rangedir.RangeID, leaderIndex uint64) bool
	// SafekeeperFirstIndex optionally returns the earliest uncompacted Raft
	// WAL index for rangeID so hydration verifies manifest.Index >= firstIdx.
	SafekeeperFirstIndex func(rangeID rangedir.RangeID) uint64
	OnStageError         func(rangeID rangedir.RangeID, err error)
	World                *dst.World
}

// HydrateRangeOutcome reports the source and installed watermark of a
// RangeSeeder.HydrateRange call.
type HydrateRangeOutcome struct {
	Source    HydrateSource
	Watermark replication.Watermark
	BytesRead uint64
}

type stagedRangeState struct {
	host *virtuallog.PartitionHost
	etag string
	meta *virtuallog.RangeSnapshotMetadata
	wm   replication.Watermark
}

type attachedRangeSource struct {
	host *virtuallog.PartitionHost
	src  *virtuallog.ObjStoreRangeSnapshotSource
}

// RangeSeeder coordinates opt-in off-leader S3/R2 range snapshot staging,
// parallel S3/R2 replica hydration, and seamless fallback to M2-3 P2P TCP range
// streaming when Backend == nil, manifests are absent/stale, or S3 suffers
// transient 5xx outages.
type RangeSeeder struct {
	manager              *RangeManager
	backend              objstore.Backend
	prefix               string
	stageInterval        time.Duration
	minIndexDelta        uint64
	maxFollowerLag       uint64
	targetChunkBytes     int
	minChunkBytes        int
	maxChunkBytes        int
	uploadConcurrency    int
	hydrateConcurrency   int
	maxUploadBytesPerSec int64
	maxRetries           int
	retryBaseDelay       time.Duration
	preferFollower       bool
	allowPrimaryFallback bool
	hasCaughtUpFollower  func(ctx context.Context, rangeID rangedir.RangeID, leaderIndex uint64) bool
	safekeeperFirstIdx   func(rangeID rangedir.RangeID) uint64
	onStageError         func(rangeID rangedir.RangeID, err error)
	world                *dst.World

	mu       sync.Mutex
	staged   map[rangedir.RangeID]*stagedRangeState
	sources  map[rangedir.RangeID]attachedRangeSource
	running  bool
	closed   bool
	cancelFn context.CancelFunc
	wg       dst.WaitGroup

	stagesSucceeded atomic.Uint64
	stagesSkipped   atomic.Uint64
}

// NewRangeSeeder constructs a RangeSeeder attached to cfg.Manager.
// cfg.Backend may be nil (opt-in disabled: zero S3 requirement, pure P2P TCP).
func NewRangeSeeder(cfg RangeSeederConfig) (*RangeSeeder, error) {
	if cfg.Manager == nil {
		return nil, fmt.Errorf("%w: RangeSeederConfig.Manager is nil", virtuallog.ErrInvalidConfig)
	}
	minDelta := cfg.MinIndexDelta
	if minDelta == 0 {
		minDelta = defaultSeederMinIndexDelta
	}
	maxLag := cfg.MaxFollowerLag
	if maxLag == 0 {
		maxLag = defaultSeederMaxFollowerLag
	}
	upConc := cfg.UploadConcurrency
	if upConc <= 0 {
		upConc = defaultSeederUploadConcurrency
	}
	hydConc := cfg.HydrateConcurrency
	if hydConc <= 0 {
		hydConc = defaultSeederHydrateConcurrency
	}
	preferFollower := true
	if cfg.PreferFollowerStaging != nil {
		preferFollower = *cfg.PreferFollowerStaging
	}
	allowPrimary := true
	if cfg.AllowPrimaryFallback != nil {
		allowPrimary = *cfg.AllowPrimaryFallback
	}
	world := cfg.World
	if world == nil {
		world = cfg.Manager.world
	}
	return &RangeSeeder{
		manager:              cfg.Manager,
		backend:              cfg.Backend,
		prefix:               cfg.Prefix,
		stageInterval:        cfg.StageInterval,
		minIndexDelta:        minDelta,
		maxFollowerLag:       maxLag,
		targetChunkBytes:     cfg.TargetChunkBytes,
		minChunkBytes:        cfg.MinChunkBytes,
		maxChunkBytes:        cfg.MaxChunkBytes,
		uploadConcurrency:    upConc,
		hydrateConcurrency:   hydConc,
		maxUploadBytesPerSec: cfg.MaxUploadBytesPerSec,
		maxRetries:           cfg.MaxRetries,
		retryBaseDelay:       cfg.RetryBaseDelay,
		preferFollower:       preferFollower,
		allowPrimaryFallback: allowPrimary,
		hasCaughtUpFollower:  cfg.HasCaughtUpFollower,
		safekeeperFirstIdx:   cfg.SafekeeperFirstIndex,
		onStageError:         cfg.OnStageError,
		world:                dst.Or(world),
		staged:               make(map[rangedir.RangeID]*stagedRangeState),
		sources:              make(map[rangedir.RangeID]attachedRangeSource),
	}, nil
}

// Enabled reports whether an opt-in object-store backend is configured.
func (s *RangeSeeder) Enabled() bool { return s != nil && s.backend != nil }

// StagesSucceeded returns the count of range checkpoints staged to S3/R2.
func (s *RangeSeeder) StagesSucceeded() uint64 { return s.stagesSucceeded.Load() }

// StagesSkipped returns the count of staging cycles skipped (deferred to
// follower, disabled, or below MinIndexDelta).
func (s *RangeSeeder) StagesSkipped() uint64 { return s.stagesSkipped.Load() }

// SelectStagingCandidate deterministically chooses the best replica to stage a
// range snapshot, strictly preferring a caught-up non-leader follower within
// maxFollowerLag of the leader's AppliedIndex, and falling back to a healthy
// leader/primary ONLY when no caught-up follower exists and allowPrimaryFallback
// is enabled.
func SelectStagingCandidate(candidates []StagingCandidate, maxFollowerLag uint64, allowPrimaryFallback bool) (StagingCandidate, bool) {
	if len(candidates) == 0 {
		return StagingCandidate{}, false
	}
	var leaderIdx uint64
	for _, c := range candidates {
		if c.IsLeader && c.Healthy && c.AppliedIndex > leaderIdx {
			leaderIdx = c.AppliedIndex
		}
	}

	var (
		bestFollower    StagingCandidate
		hasBestFollower bool
		bestLeader      StagingCandidate
		hasBestLeader   bool
	)
	for _, c := range candidates {
		if !c.Healthy || c.Host == nil || c.AppliedIndex == 0 {
			continue
		}
		if !c.IsLeader {
			if leaderIdx > c.AppliedIndex && leaderIdx-c.AppliedIndex > maxFollowerLag {
				continue
			}
			if !hasBestFollower ||
				c.AppliedIndex > bestFollower.AppliedIndex ||
				(c.AppliedIndex == bestFollower.AppliedIndex && c.NodeID < bestFollower.NodeID) {
				bestFollower = c
				hasBestFollower = true
			}
			continue
		}
		if !hasBestLeader ||
			c.AppliedIndex > bestLeader.AppliedIndex ||
			(c.AppliedIndex == bestLeader.AppliedIndex && c.NodeID < bestLeader.NodeID) {
			bestLeader = c
			hasBestLeader = true
		}
	}
	if hasBestFollower {
		return bestFollower, true
	}
	if allowPrimaryFallback && hasBestLeader {
		return bestLeader, true
	}
	return StagingCandidate{}, false
}

// AttachRange wires an ObjStoreRangeSnapshotSource (with M2-3's
// P2PRangeStreamClient as automatic fallback) onto a mounted RangeManager
// range. When Backend == nil, the range's existing M2-3 P2P source is left
// untouched and nil is returned.
func (s *RangeSeeder) AttachRange(rangeID rangedir.RangeID) (*virtuallog.ObjStoreRangeSnapshotSource, error) {
	s.manager.mu.RLock()
	mr := s.manager.rangesByID[rangeID]
	s.manager.mu.RUnlock()
	if mr == nil || mr.host == nil {
		return nil, tcp.ErrRangeNotFound
	}
	if s.backend == nil {
		return nil, nil
	}

	var firstIdxFn func(string) uint64
	if s.safekeeperFirstIdx != nil {
		id := rangeID
		firstIdxFn = func(string) uint64 { return s.safekeeperFirstIdx(id) }
	}
	src := virtuallog.NewObjStoreRangeSnapshotSource(virtuallog.ObjStoreRangeSnapshotSourceConfig{
		Backend:              s.backend,
		Prefix:               s.prefix,
		RangeID:              mr.partID,
		HydrateConcurrency:   s.hydrateConcurrency,
		MaxRetries:           s.maxRetries,
		RetryBaseDelay:       s.retryBaseDelay,
		SafekeeperFirstIndex: firstIdxFn,
		Fallback:             mr.streamClient,
		World:                s.world,
	})
	mr.host.SetRangeSnapshotSource(src)

	s.mu.Lock()
	if prevSrc, ok := s.sources[rangeID]; ok && prevSrc.host != mr.host {
		if prevStaged := s.staged[rangeID]; prevStaged != nil && prevStaged.host != mr.host {
			delete(s.staged, rangeID)
		}
	}
	s.sources[rangeID] = attachedRangeSource{host: mr.host, src: src}
	s.mu.Unlock()
	return src, nil
}

// AttachAllMounted attaches S3/R2 hydration + P2P fallback to all currently
// mounted ranges on Manager. Returns the number of ranges attached (0 when
// Backend == nil).
func (s *RangeSeeder) AttachAllMounted() int {
	if s.backend == nil {
		return 0
	}
	ids := s.mountedRangeIDs()
	attached := 0
	for _, id := range ids {
		if src, err := s.AttachRange(id); err == nil && src != nil {
			attached++
		}
	}
	return attached
}

// SnapshotSource returns the attached ObjStoreRangeSnapshotSource for the
// currently mounted PartitionHost of rangeID, or nil if not attached,
// remounted on a new PartitionHost, or Backend == nil.
func (s *RangeSeeder) SnapshotSource(rangeID rangedir.RangeID) *virtuallog.ObjStoreRangeSnapshotSource {
	s.manager.mu.RLock()
	mr := s.manager.rangesByID[rangeID]
	s.manager.mu.RUnlock()
	if mr == nil || mr.host == nil {
		return nil
	}
	s.mu.Lock()
	entry, ok := s.sources[rangeID]
	s.mu.Unlock()
	if !ok || entry.host != mr.host {
		return nil
	}
	return entry.src
}

func (s *RangeSeeder) mountedRangeIDs() []rangedir.RangeID {
	s.manager.mu.RLock()
	ids := make([]rangedir.RangeID, 0, len(s.manager.rangesByID))
	for id := range s.manager.rangesByID {
		ids = append(ids, id)
	}
	s.manager.mu.RUnlock()
	slices.Sort(ids)
	return ids
}

// StageRangeOnce attempts a single off-leader-preferred incremental range
// snapshot stage to S3/R2 for rangeID.
//
// Returns (nil, false, nil) when Backend == nil, when this node is the leader
// and defers to a caught-up follower, or when the range watermark has not
// advanced by MinIndexDelta since the last staged checkpoint.
func (s *RangeSeeder) StageRangeOnce(ctx context.Context, rangeID rangedir.RangeID) (*virtuallog.StageRangeSnapshotResult, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if s.backend == nil {
		s.stagesSkipped.Add(1)
		return nil, false, nil
	}

	s.manager.mu.RLock()
	mr := s.manager.rangesByID[rangeID]
	s.manager.mu.RUnlock()
	if mr == nil || mr.host == nil {
		return nil, false, tcp.ErrRangeNotFound
	}

	wm, err := mr.host.Watermark()
	if err != nil {
		return nil, false, err
	}
	if wm.Index == 0 {
		s.stagesSkipped.Add(1)
		return nil, false, nil
	}

	isLeader := false
	if mr.skLoglet != nil && mr.skLoglet.LeaderID() == s.manager.nodeID {
		isLeader = true
	} else if mr.host.Role() == virtuallog.RolePrimary {
		isLeader = true
	}

	if isLeader && s.preferFollower {
		if s.hasCaughtUpFollower != nil && s.hasCaughtUpFollower(ctx, rangeID, wm.Index) {
			s.stagesSkipped.Add(1)
			return nil, false, nil
		}
		if !s.allowPrimaryFallback {
			s.stagesSkipped.Add(1)
			return nil, false, nil
		}
	}

	s.mu.Lock()
	prev := s.staged[rangeID]
	if prev != nil && prev.host != mr.host {
		delete(s.staged, rangeID)
		prev = nil
	}
	var (
		prevETag *string
		prevMeta *virtuallog.RangeSnapshotMetadata
	)
	if prev != nil {
		if wm.Epoch == prev.wm.Epoch && (wm.Index <= prev.wm.Index || wm.Index-prev.wm.Index < s.minIndexDelta) {
			s.mu.Unlock()
			s.stagesSkipped.Add(1)
			return nil, false, nil
		}
		et := prev.etag
		prevETag = &et
		prevMeta = prev.meta
	}
	s.mu.Unlock()

	res, err := mr.host.StageRangeSnapshotObjStore(ctx, s.backend, s.prefix, virtuallog.StageRangeSnapshotOptions{
		RangeID:              mr.partID,
		ExpectedETag:         prevETag,
		PriorMetadata:        prevMeta,
		TargetChunkBytes:     s.targetChunkBytes,
		MinChunkBytes:        s.minChunkBytes,
		MaxChunkBytes:        s.maxChunkBytes,
		UploadConcurrency:    s.uploadConcurrency,
		MaxUploadBytesPerSec: s.maxUploadBytesPerSec,
		World:                s.world,
	})
	if err != nil {
		// On HTTP 412 / ErrFenced (e.g., another follower or GC bumped the
		// manifest ETag), drop only our stale cached entry so a concurrent
		// winner's freshly cached ETag is never evicted.
		if errors.Is(err, virtuallog.ErrFenced) {
			s.mu.Lock()
			if prev != nil && s.staged[rangeID] == prev {
				delete(s.staged, rangeID)
			}
			s.mu.Unlock()
		}
		return nil, false, err
	}

	s.mu.Lock()
	s.staged[rangeID] = &stagedRangeState{
		host: mr.host,
		etag: res.ETag,
		meta: res.Metadata,
		wm:   res.Metadata.Watermark,
	}
	s.mu.Unlock()
	s.stagesSucceeded.Add(1)
	return res, true, nil
}

// HydrateRange hydrates a mounted follower range from S3/R2 when Backend != nil
// and a valid manifest covers >= SafekeeperFirstIndex, falling back seamlessly
// to M2-3's P2PRangeStreamClient when Backend == nil, manifest is missing or
// stale, or S3 suffers transient 5xx outages.
func (s *RangeSeeder) HydrateRange(ctx context.Context, rangeID rangedir.RangeID) (HydrateRangeOutcome, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return HydrateRangeOutcome{}, err
	}

	s.manager.mu.RLock()
	mr := s.manager.rangesByID[rangeID]
	s.manager.mu.RUnlock()
	if mr == nil || mr.host == nil {
		return HydrateRangeOutcome{}, tcp.ErrRangeNotFound
	}

	curWM, err := mr.host.Watermark()
	if err != nil {
		return HydrateRangeOutcome{}, err
	}
	req := virtuallog.RangeSnapshotRequest{
		PartitionID:  mr.partID,
		Bounds:       mr.bounds.Clone(),
		RangeEpoch:   mr.host.RangeEpoch(),
		MinWatermark: curWM,
		MaxEpoch:     mr.desc.ConsensusEpoch,
	}

	if s.backend == nil {
		var installed replication.RangeSnapshotStats
		err := mr.streamClient.StreamRangeSnapshot(ctx, req, func(r io.Reader) error {
			st, ierr := mr.host.InstallRangeFromReader(ctx, r)
			if ierr != nil {
				return ierr
			}
			installed = st
			return nil
		})
		if err != nil {
			return HydrateRangeOutcome{}, err
		}
		return HydrateRangeOutcome{
			Source:    HydrateSourceP2P,
			Watermark: installed.Watermark,
			BytesRead: installed.TotalBytes,
		}, nil
	}

	s.mu.Lock()
	entry, ok := s.sources[rangeID]
	s.mu.Unlock()
	var src *virtuallog.ObjStoreRangeSnapshotSource
	if ok && entry.host == mr.host && entry.src != nil {
		src = entry.src
	} else {
		var aerr error
		src, aerr = s.AttachRange(rangeID)
		if aerr != nil {
			return HydrateRangeOutcome{}, aerr
		}
	}

	beforeObj := src.ObjStoreHydrations()
	beforeObjBytes := src.ObjStoreBytesRead()
	beforeFallback := src.FallbackHydrations()

	var installed replication.RangeSnapshotStats
	err = src.StreamRangeSnapshot(ctx, req, func(r io.Reader) error {
		st, ierr := mr.host.InstallRangeFromReader(ctx, r)
		if ierr != nil {
			return ierr
		}
		installed = st
		return nil
	})
	if err != nil {
		return HydrateRangeOutcome{}, err
	}

	if src.ObjStoreHydrations() > beforeObj {
		return HydrateRangeOutcome{
			Source:    HydrateSourceObjStore,
			Watermark: installed.Watermark,
			BytesRead: src.ObjStoreBytesRead() - beforeObjBytes,
		}, nil
	}
	if src.FallbackHydrations() > beforeFallback {
		return HydrateRangeOutcome{
			Source:    HydrateSourceP2P,
			Watermark: installed.Watermark,
			BytesRead: installed.TotalBytes,
		}, nil
	}
	return HydrateRangeOutcome{
		Source:    HydrateSourceP2P,
		Watermark: installed.Watermark,
		BytesRead: installed.TotalBytes,
	}, nil
}

// Start launches the optional periodic background staging loop when
// StageInterval > 0 and Backend != nil. Safe to call when disabled (no-op).
func (s *RangeSeeder) Start(ctx context.Context) {
	if s.backend == nil || s.stageInterval <= 0 {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	if s.running || s.closed {
		s.mu.Unlock()
		return
	}
	loopCtx, cancel := dst.WithCancel(s.world, ctx)
	s.cancelFn = cancel
	s.running = true
	s.mu.Unlock()

	s.wg.Add(1)
	s.world.Go(func() {
		defer s.wg.Done()
		s.backgroundLoop(loopCtx)
	})
}

func (s *RangeSeeder) backgroundLoop(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		timer := s.world.NewTimer(s.stageInterval)
		var canceled bool
		dst.Select(s.world,
			dst.OnRecv(timer.C, func(time.Time, bool) {}),
			dst.OnDone(ctx, func() {
				canceled = true
			}),
		)
		timer.Stop()
		if canceled || ctx.Err() != nil {
			return
		}
		for _, id := range s.mountedRangeIDs() {
			if ctx.Err() != nil {
				return
			}
			if _, _, err := s.StageRangeOnce(ctx, id); err != nil && s.onStageError != nil {
				s.onStageError(id, err)
			}
		}
	}
}

// Close stops any background staging loop and waits for it to exit cleanly.
func (s *RangeSeeder) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	cancel := s.cancelFn
	s.running = false
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	s.wg.Wait()
	return nil
}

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
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	treedb "treedb.dev"
	"treedb.dev/engine/mvcc"
	"treedb.dev/objstore"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/txn"
)

const (
	defaultRecoveryConcurrency = 16
	defaultPrimaryReadTimeout  = 2 * time.Second
)

type DRFrontierRequest struct {
	PrimaryBackend objstore.Backend
	DRBackend      objstore.Backend
	Prefix         string
	PrimaryTimeout time.Duration
	World          *dst.World
}

type RangeFrontierState struct {
	RangeID                string        `json:"range_id"`
	StartKey               []byte        `json:"start_key,omitempty"`
	EndKey                 []byte        `json:"end_key,omitempty"`
	DRGeneration           uint64        `json:"dr_generation"`
	ConsensusEpoch         uint64        `json:"consensus_epoch"`
	ShippedClosedTimestamp hlc.Timestamp `json:"shipped_closed_timestamp"`
	BaseSnapshotID         string        `json:"base_snapshot_id,omitempty"`
	BaseSnapshotHLC        hlc.Timestamp `json:"base_snapshot_hlc,omitempty"`
	SegmentCount           int           `json:"segment_count"`
}

type DRFrontierReport struct {
	ClusterID        string                        `json:"cluster_id,omitempty"`
	Region           string                        `json:"region,omitempty"`
	DRGeneration     uint64                        `json:"dr_generation"`
	ConsensusEpoch   uint64                        `json:"consensus_epoch"`
	SafeHLC          hlc.Timestamp                 `json:"safe_hlc"`
	LimitingRangeID  string                        `json:"limiting_range_id"`
	ActiveRangeCount int                           `json:"active_range_count"`
	Ranges           map[string]RangeFrontierState `json:"ranges"`
	FailoverStats    objstore.FailoverStats        `json:"failover_stats"`
}

type DRRecoverRequest struct {
	PrimaryBackend      objstore.Backend
	DRBackend           objstore.Backend
	Prefix              string
	Region              string
	RestoreDir          string
	DryRun              bool
	PrimaryTimeout      time.Duration
	RecoveryConcurrency int
	BootstrapStore      controlplane.MetadataStore
	World               *dst.World
}

type RecoveredRangeInfo struct {
	RangeID             string `json:"range_id"`
	StartKey            []byte `json:"start_key,omitempty"`
	EndKey              []byte `json:"end_key,omitempty"`
	LocalDir            string `json:"local_dir"`
	DRGeneration        uint64 `json:"dr_generation"`
	ConsensusEpoch      uint64 `json:"consensus_epoch"`
	BaseSnapshotID      string `json:"base_snapshot_id,omitempty"`
	WALSegmentsReplayed int    `json:"wal_segments_replayed"`
	EntriesApplied      int    `json:"entries_applied"`
}

type DRRecoverResult struct {
	DryRun               bool                          `json:"dry_run"`
	ClusterID            string                        `json:"cluster_id,omitempty"`
	Region               string                        `json:"region,omitempty"`
	SafeHLC              hlc.Timestamp                 `json:"safe_hlc"`
	LimitingRangeID      string                        `json:"limiting_range_id"`
	FencedGeneration     uint64                        `json:"fenced_generation"`
	DRGeneration         uint64                        `json:"dr_generation"`
	ConsensusEpoch       uint64                        `json:"consensus_epoch"`
	Ranges               map[string]RecoveredRangeInfo `json:"ranges"`
	WALSegmentsReplayed  int                           `json:"wal_segments_replayed"`
	IntentsRolledForward int                           `json:"intents_rolled_forward"`
	IntentsStripped      int                           `json:"intents_stripped"`
	Duration             time.Duration                 `json:"duration"`
	FailoverStats        objstore.FailoverStats        `json:"failover_stats"`
}

func buildDRReadBackend(primary, drBackend objstore.Backend, primaryTimeout time.Duration, world *dst.World) (objstore.Backend, *objstore.FailoverBackend, error) {
	if drBackend == nil {
		return nil, nil, ErrObjStoreRequired
	}
	if primary == nil {
		return drBackend, nil, nil
	}
	if primaryTimeout <= 0 {
		primaryTimeout = defaultPrimaryReadTimeout
	}
	fb, err := objstore.NewFailoverBackend(primary, drBackend, objstore.FailoverOptions{
		Cooldown: 30 * time.Second, FailureThreshold: 1,
		PrimaryTimeout: primaryTimeout, FallbackOnNotFound: true, Now: dst.Or(world).Now,
	})
	if err != nil {
		return nil, nil, fmt.Errorf("dr: build FailoverBackend: %w", err)
	}
	return fb, fb, nil
}

// ComputeConsistentDRFrontier computes T_safe = min_{r in ActiveRanges}(r.ShippedClosedTimestamp)
// without fencing or mutating the DR bucket.
func ComputeConsistentDRFrontier(ctx context.Context, req DRFrontierRequest) (*DRFrontierReport, error) {
	world := dst.Or(req.World)
	if ctx == nil {
		ctx = dst.WithWorld(context.Background(), world)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	readBackend, fb, err := buildDRReadBackend(req.PrimaryBackend, req.DRBackend, req.PrimaryTimeout, world)
	if err != nil {
		return nil, err
	}
	prefix := normalizePrefix(req.Prefix)
	epochRaw, err := readBackend.Get(ctx, joinKey(prefix, clusterEpochRelKey))
	if err != nil {
		return nil, fmt.Errorf("dr: read epoch manifest: %w", err)
	}
	var epochMan DREpochManifest
	if err := json.Unmarshal(epochRaw, &epochMan); err != nil {
		return nil, fmt.Errorf("dr: decode epoch manifest: %w", err)
	}
	if err := validateActiveRanges(epochMan.ActiveRanges); err != nil {
		return nil, err
	}
	manifests := make(map[string]RangeDRManifest, len(epochMan.ActiveRanges))
	for _, rb := range epochMan.ActiveRanges {
		raw, rerr := readBackend.Get(ctx, rangeDRManifestKey(prefix, rb.RangeID))
		if rerr != nil {
			return nil, fmt.Errorf("dr: read range manifest %s: %w", rb.RangeID, rerr)
		}
		var rm RangeDRManifest
		if uerr := json.Unmarshal(raw, &rm); uerr != nil {
			return nil, fmt.Errorf("dr: decode range manifest %s: %w", rb.RangeID, uerr)
		}
		manifests[rb.RangeID] = rm
	}
	safeHLC, limitingID, err := computeSafeFrontierFromManifests(epochMan.ActiveRanges, manifests)
	if err != nil {
		return nil, err
	}
	rangeStates := make(map[string]RangeFrontierState, len(manifests))
	for _, rb := range epochMan.ActiveRanges {
		rm := manifests[rb.RangeID]
		rangeStates[rb.RangeID] = RangeFrontierState{
			RangeID: rm.RangeID, StartKey: bytes.Clone(rb.StartKey), EndKey: bytes.Clone(rb.EndKey),
			DRGeneration: rm.DRGeneration, ConsensusEpoch: rm.ConsensusEpoch,
			ShippedClosedTimestamp: rm.ShippedClosedTimestamp, BaseSnapshotID: rm.BaseSnapshotID,
			BaseSnapshotHLC: rm.BaseSnapshotHLC, SegmentCount: len(rm.Segments),
		}
	}
	var fbStats objstore.FailoverStats
	if fb != nil {
		fbStats = fb.Stats()
	}
	return &DRFrontierReport{
		ClusterID: epochMan.ClusterID, Region: epochMan.Region,
		DRGeneration: epochMan.DRGeneration, ConsensusEpoch: epochMan.ConsensusEpoch,
		SafeHLC: safeHLC, LimitingRangeID: limitingID, ActiveRangeCount: len(epochMan.ActiveRanges),
		Ranges: rangeStates, FailoverStats: fbStats,
	}, nil
}

func computeSafeFrontierFromManifests(active []RangeBounds, manifests map[string]RangeDRManifest) (hlc.Timestamp, string, error) {
	if len(active) == 0 {
		return hlc.Timestamp{}, "", fmt.Errorf("%w: no active ranges", ErrIncompleteFrontier)
	}
	sorted := append([]RangeBounds(nil), active...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].RangeID < sorted[j].RangeID })
	var safeHLC hlc.Timestamp
	limitingID := ""
	for _, rb := range sorted {
		rm, ok := manifests[rb.RangeID]
		if !ok || rm.ShippedClosedTimestamp.IsZero() {
			return hlc.Timestamp{}, "", fmt.Errorf("%w: range %q has zero ShippedClosedTimestamp", ErrIncompleteFrontier, rb.RangeID)
		}
		if limitingID == "" || rm.ShippedClosedTimestamp.Less(safeHLC) {
			safeHLC, limitingID = rm.ShippedClosedTimestamp, rb.RangeID
		}
	}
	return safeHLC, limitingID, nil
}

type drIntentKey struct {
	txnID txn.TxnID
	key   string
}

type drRangeWork struct {
	bounds      RangeBounds
	manifest    RangeDRManifest
	baseSnap    *DRSnapshotRef
	localDir    string
	db          *treedb.DB
	mvccStore   *mvcc.Store
	intents     map[drIntentKey]txn.WriteIntent
	txnRecs     map[txn.TxnID]txn.TxnRecord
	walSegsUsed int
	entries     int
}

// ExecuteDRRecover fences the old primary generation via S3/R2 CAS, computes
// T_safe = min(ShippedClosedTimestamp), replays mirrored snapshots + WAL
// segments through objstore.FailoverBackend up to T_safe, atomically resolves
// or strips cross-shard 1-RTT Parallel Commit intents, and materializes fresh
// ConsensusEpoch+1 range directories.
func ExecuteDRRecover(ctx context.Context, req DRRecoverRequest) (*DRRecoverResult, error) {
	world := dst.Or(req.World)
	if ctx == nil {
		ctx = dst.WithWorld(context.Background(), world)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if req.DRBackend == nil {
		return nil, ErrObjStoreRequired
	}
	drCond, okCond := req.DRBackend.(objstore.ConditionalBackend)
	drGWE, okGWE := req.DRBackend.(objstore.GetWithETagBackend)
	if !okCond || !okGWE {
		return nil, fmt.Errorf("%w: DRBackend must implement ConditionalBackend and GetWithETagBackend", ErrInvalidConfig)
	}
	if !req.DryRun && strings.TrimSpace(req.RestoreDir) == "" {
		return nil, fmt.Errorf("%w: RestoreDir is required when DryRun is false", ErrInvalidConfig)
	}
	startTime := world.Now()
	prefix := normalizePrefix(req.Prefix)

	if req.DryRun {
		rep, err := ComputeConsistentDRFrontier(ctx, DRFrontierRequest{
			PrimaryBackend: req.PrimaryBackend, DRBackend: req.DRBackend,
			Prefix: prefix, PrimaryTimeout: req.PrimaryTimeout, World: world,
		})
		if err != nil {
			return nil, err
		}
		ranges := make(map[string]RecoveredRangeInfo, len(rep.Ranges))
		for rid, rs := range rep.Ranges {
			ranges[rid] = RecoveredRangeInfo{
				RangeID: rid, StartKey: bytes.Clone(rs.StartKey), EndKey: bytes.Clone(rs.EndKey),
				DRGeneration: rs.DRGeneration, ConsensusEpoch: rs.ConsensusEpoch, BaseSnapshotID: rs.BaseSnapshotID,
			}
		}
		region := strings.TrimSpace(req.Region)
		if region == "" {
			region = rep.Region
		}
		return &DRRecoverResult{
			DryRun: true, ClusterID: rep.ClusterID, Region: region, SafeHLC: rep.SafeHLC,
			LimitingRangeID: rep.LimitingRangeID, DRGeneration: rep.DRGeneration,
			ConsensusEpoch: rep.ConsensusEpoch, Ranges: ranges, Duration: world.Since(startTime),
			FailoverStats: rep.FailoverStats,
		}, nil
	}

	readBackend, fb, err := buildDRReadBackend(req.PrimaryBackend, req.DRBackend, req.PrimaryTimeout, world)
	if err != nil {
		return nil, err
	}
	epochKey := joinKey(prefix, clusterEpochRelKey)
	epochRaw, epochETag, err := drGWE.GetWithETag(ctx, epochKey)
	if err != nil {
		return nil, fmt.Errorf("dr: load epoch manifest %q: %w", epochKey, err)
	}
	var epochMan DREpochManifest
	if err := json.Unmarshal(epochRaw, &epochMan); err != nil {
		return nil, fmt.Errorf("dr: decode epoch manifest %q: %w", epochKey, err)
	}
	if err := validateActiveRanges(epochMan.ActiveRanges); err != nil {
		return nil, err
	}
	fencedGen := epochMan.DRGeneration
	nextGen := fencedGen + 1
	nextEpoch := max(epochMan.ConsensusEpoch+1, nextGen)
	targetRegion := strings.TrimSpace(req.Region)
	if targetRegion == "" {
		targetRegion = epochMan.Region
	}

	fencedEpochMan := epochMan
	fencedEpochMan.DRGeneration, fencedEpochMan.ConsensusEpoch = nextGen, nextEpoch
	fencedEpochMan.Region, fencedEpochMan.UpdatedAtUTC = targetRegion, world.Now().UTC()
	nextEpochRaw, err := json.Marshal(&fencedEpochMan)
	if err != nil {
		return nil, err
	}
	newEpochETag, err := drCond.PutIfMatch(ctx, epochKey, nextEpochRaw, "application/json", strings.TrimSpace(epochETag))
	if err != nil {
		if errors.Is(err, objstore.ErrPreconditionFailed) {
			return nil, fmt.Errorf("%w: concurrent dr-recover raced on %q: %w", ErrFenced, epochKey, err)
		}
		return nil, fmt.Errorf("dr: fence epoch manifest %q: %w", epochKey, err)
	}

	sortedRanges := append([]RangeBounds(nil), epochMan.ActiveRanges...)
	sort.Slice(sortedRanges, func(i, j int) bool { return sortedRanges[i].RangeID < sortedRanges[j].RangeID })
	frozenManifests := make(map[string]RangeDRManifest, len(sortedRanges))
	for _, rb := range sortedRanges {
		rm, ferr := fenceRangeManifest(ctx, drCond, drGWE, prefix, rb.RangeID, fencedGen, nextGen, nextEpoch, world.Now().UTC())
		if ferr != nil {
			return nil, ferr
		}
		frozenManifests[rb.RangeID] = rm
		if serr := fenceRangeSnapshotManifest(ctx, drCond, drGWE, prefix, rb.RangeID, nextGen, nextEpoch); serr != nil {
			return nil, serr
		}
	}

	safeHLC, limitingID, err := computeSafeFrontierFromManifests(sortedRanges, frozenManifests)
	if err != nil {
		return nil, err
	}
	targetMVCC, err := safeHLC.ToMVCCUint64()
	if err != nil {
		return nil, fmt.Errorf("%w: invalid SafeHLC %v: %v", ErrInvalidConfig, safeHLC, err)
	}
	fencedEpochMan.RecoveredAtHLC, fencedEpochMan.UpdatedAtUTC = safeHLC, world.Now().UTC()
	rawWithTSafe, merr := json.Marshal(&fencedEpochMan)
	if merr != nil {
		return nil, fmt.Errorf("dr: marshal epoch manifest with recovered_at_hlc: %w", merr)
	}
	updatedEpochETag, perr := drCond.PutIfMatch(ctx, epochKey, rawWithTSafe, "application/json", strings.TrimSpace(newEpochETag))
	if perr != nil {
		if errors.Is(perr, objstore.ErrPreconditionFailed) {
			return nil, fmt.Errorf("%w: concurrent dr-recover raced updating recovered_at_hlc on %q: %w", ErrFenced, epochKey, perr)
		}
		return nil, fmt.Errorf("dr: persist recovered_at_hlc on %q: %w", epochKey, perr)
	}
	newEpochETag = strings.TrimSpace(updatedEpochETag)

	if err := os.MkdirAll(req.RestoreDir, 0o755); err != nil { //dst:ok treedb.Open requires host OS paths
		return nil, fmt.Errorf("dr: mkdir restore dir: %w", err)
	}
	conc := req.RecoveryConcurrency
	if conc <= 0 {
		conc = defaultRecoveryConcurrency
	}
	conc = min(conc, len(sortedRanges))

	works := make(map[string]*drRangeWork, len(sortedRanges))
	for _, rb := range sortedRanges {
		rm := frozenManifests[rb.RangeID]
		works[rb.RangeID] = &drRangeWork{
			bounds: rb, manifest: rm, baseSnap: selectBaseSnapshot(rm, safeHLC),
			localDir: filepath.Join(req.RestoreDir, rb.RangeID),
			intents:  make(map[drIntentKey]txn.WriteIntent), txnRecs: make(map[txn.TxnID]txn.TxnRecord),
		}
	}
	committed := false
	var createdDirsMu dst.Mutex
	var createdDirs []string
	defer func() {
		for _, rid := range slices.Sorted(maps.Keys(works)) {
			if rw := works[rid]; rw != nil && rw.db != nil {
				_ = rw.db.Close()
				rw.db = nil
			}
		}
		if !committed {
			createdDirsMu.Lock()
			dirs := append([]string(nil), createdDirs...)
			createdDirsMu.Unlock()
			for _, d := range dirs {
				_ = os.RemoveAll(d) //dst:ok cleanup partial host OS range dir on recovery failure
			}
		}
	}()

	sem := dst.MakeChan[struct{}](world, conc)
	var wg dst.WaitGroup
	var firstErr dst.Pointer[error]
	for _, rb := range sortedRanges {
		rw := works[rb.RangeID]
		sem.Send(struct{}{})
		wg.Add(1)
		world.Go(func() {
			defer wg.Done()
			defer func() { _, _ = sem.Recv() }()
			if firstErr.Load() != nil {
				return
			}
			createdDirsMu.Lock()
			createdDirs = append(createdDirs, rw.localDir)
			createdDirsMu.Unlock()
			if rerr := hydrateAndReplayRange(ctx, readBackend, prefix, rw, targetMVCC, safeHLC); rerr != nil {
				firstErr.CompareAndSwap(nil, &rerr)
			}
		})
	}
	wg.Wait()
	if ep := firstErr.Load(); ep != nil {
		return nil, *ep
	}

	rangeIDs := make([]string, len(sortedRanges))
	globalTxnRecs := make(map[txn.TxnID]txn.TxnRecord)
	totalWALSegs := 0
	for i, rb := range sortedRanges {
		rangeIDs[i] = rb.RangeID
		rw := works[rb.RangeID]
		totalWALSegs += rw.walSegsUsed
		for _, txID := range slices.SortedFunc(maps.Keys(rw.txnRecs), func(a, b txn.TxnID) int { return a.Compare(b) }) {
			mergeObservedTxnRecord(globalTxnRecs, rw.txnRecs[txID])
		}
	}
	stripped, rolledForward, err := resolveGlobalDRIntents(rangeIDs, works, globalTxnRecs, safeHLC)
	if err != nil {
		return nil, err
	}

	var closeErr dst.Pointer[error]
	for _, rid := range rangeIDs {
		rw := works[rid]
		sem.Send(struct{}{})
		wg.Add(1)
		world.Go(func() {
			defer wg.Done()
			defer func() { _, _ = sem.Recv() }()
			if cerr := rw.db.Close(); cerr != nil {
				e := fmt.Errorf("dr: close recovered range %s: %w", rw.bounds.RangeID, cerr)
				closeErr.CompareAndSwap(nil, &e)
				return
			}
			rw.db = nil
		})
	}
	wg.Wait()
	if ep := closeErr.Load(); ep != nil {
		return nil, *ep
	}
	// Final generation & ETag re-verification barrier before BootstrapStore
	// promotion / returning success so an overlapping newer dr-recover can never
	// cause split-brain dual promotion.
	finalRaw, finalETag, verr := drGWE.GetWithETag(ctx, epochKey)
	if verr != nil {
		return nil, fmt.Errorf("dr: final verify epoch manifest %q: %w", epochKey, verr)
	}
	var finalEpoch DREpochManifest
	if uerr := json.Unmarshal(finalRaw, &finalEpoch); uerr != nil {
		return nil, fmt.Errorf("dr: decode final epoch manifest %q: %w", epochKey, uerr)
	}
	if finalEpoch.DRGeneration != nextGen || strings.TrimSpace(finalETag) != newEpochETag {
		return nil, fmt.Errorf("%w: superseded before DR promotion completed (gen=%d want %d)", ErrFenced, finalEpoch.DRGeneration, nextGen)
	}

	if req.BootstrapStore != nil {
		if berr := bootstrapRecoveredClusterState(ctx, req.BootstrapStore, sortedRanges, nextEpoch, world.Now().UTC()); berr != nil {
			return nil, berr
		}
	}

	recovered := make(map[string]RecoveredRangeInfo, len(rangeIDs))
	for _, rid := range rangeIDs {
		rw := works[rid]
		baseID := ""
		if rw.baseSnap != nil {
			baseID = rw.baseSnap.SnapshotID
		}
		recovered[rid] = RecoveredRangeInfo{
			RangeID: rid, StartKey: bytes.Clone(rw.bounds.StartKey), EndKey: bytes.Clone(rw.bounds.EndKey),
			LocalDir: rw.localDir, DRGeneration: nextGen, ConsensusEpoch: nextEpoch,
			BaseSnapshotID: baseID, WALSegmentsReplayed: rw.walSegsUsed, EntriesApplied: rw.entries,
		}
	}
	committed = true
	var fbStats objstore.FailoverStats
	if fb != nil {
		fbStats = fb.Stats()
	}
	return &DRRecoverResult{
		DryRun: false, ClusterID: epochMan.ClusterID, Region: targetRegion,
		SafeHLC: safeHLC, LimitingRangeID: limitingID, FencedGeneration: fencedGen,
		DRGeneration: nextGen, ConsensusEpoch: nextEpoch, Ranges: recovered,
		WALSegmentsReplayed: totalWALSegs, IntentsRolledForward: rolledForward,
		IntentsStripped: stripped, Duration: world.Since(startTime), FailoverStats: fbStats,
	}, nil
}

func fenceRangeManifest(ctx context.Context, cond objstore.ConditionalBackend, gwe objstore.GetWithETagBackend, prefix, rangeID string, fencedGen, nextGen, nextEpoch uint64, now time.Time) (RangeDRManifest, error) {
	key := rangeDRManifestKey(prefix, rangeID)
	for attempt := 0; attempt < 3; attempt++ {
		raw, etag, err := gwe.GetWithETag(ctx, key)
		if err != nil {
			return RangeDRManifest{}, fmt.Errorf("dr: load range manifest %q: %w", key, err)
		}
		var rm RangeDRManifest
		if err := json.Unmarshal(raw, &rm); err != nil {
			return RangeDRManifest{}, fmt.Errorf("dr: decode range manifest %q: %w", key, err)
		}
		if rm.DRGeneration > fencedGen {
			return RangeDRManifest{}, fmt.Errorf("%w: range %s already at generation %d > %d", ErrFenced, rangeID, rm.DRGeneration, fencedGen)
		}
		fenced := rm
		fenced.DRGeneration, fenced.ConsensusEpoch, fenced.UpdatedAtUTC = nextGen, nextEpoch, now
		outRaw, err := json.Marshal(&fenced)
		if err != nil {
			return RangeDRManifest{}, err
		}
		if _, err = cond.PutIfMatch(ctx, key, outRaw, "application/json", strings.TrimSpace(etag)); err == nil {
			return fenced, nil
		}
		if !errors.Is(err, objstore.ErrPreconditionFailed) {
			return RangeDRManifest{}, fmt.Errorf("dr: fence range manifest %q: %w", key, err)
		}
	}
	return RangeDRManifest{}, fmt.Errorf("%w: exhausted CAS retries fencing %q", ErrFenced, key)
}

func fenceRangeSnapshotManifest(ctx context.Context, cond objstore.ConditionalBackend, gwe objstore.GetWithETagBackend, prefix, rangeID string, nextGen, nextEpoch uint64) error {
	rangePrefix := RangeSnapshotPrefix(prefix, rangeID)
	ptrKey := joinKey(rangePrefix, objstore.DefaultManifestFileName)
	for attempt := 0; attempt < 3; attempt++ {
		raw, etag, err := gwe.GetWithETag(ctx, ptrKey)
		if err != nil {
			if errors.Is(err, objstore.ErrNotFound) {
				return nil
			}
			return fmt.Errorf("dr: load snapshot manifest %q: %w", ptrKey, err)
		}
		var man objstore.SnapshotManifest
		if err := json.Unmarshal(raw, &man); err != nil {
			return fmt.Errorf("dr: decode snapshot manifest %q: %w", ptrKey, err)
		}
		if man.ConsensusEpoch >= nextEpoch {
			return fmt.Errorf("%w: snapshot manifest %q already at epoch %d >= %d", ErrFenced, ptrKey, man.ConsensusEpoch, nextEpoch)
		}
		baseSnapID := man.SnapshotID
		if idx := strings.Index(baseSnapID, "-dr-g"); idx > 0 {
			baseSnapID = baseSnapID[:idx]
		}
		man.SnapshotID = fmt.Sprintf("%s-dr-g%d", baseSnapID, nextGen)
		man.ConsensusEpoch, man.GCLeaseID, man.GCLeaseExpiresAtUTC = nextEpoch, "", ""
		_, err = objstore.PublishManifestConditional(ctx, cond, rangePrefix, &man, strings.TrimSpace(etag))
		if err == nil {
			return nil
		}
		if !errors.Is(err, objstore.ErrPreconditionFailed) {
			return fmt.Errorf("dr: fence snapshot manifest %q: %w", ptrKey, err)
		}
	}
	return fmt.Errorf("%w: exhausted CAS retries fencing snapshot manifest %q", ErrFenced, ptrKey)
}

func selectBaseSnapshot(rm RangeDRManifest, targetHLC hlc.Timestamp) *DRSnapshotRef {
	var best *DRSnapshotRef
	for i := range rm.Snapshots {
		s := rm.Snapshots[i]
		if !targetHLC.Less(s.SnapshotHLC) && (best == nil || best.SnapshotHLC.Less(s.SnapshotHLC)) {
			cp := s
			best = &cp
		}
	}
	if best != nil {
		return best
	}
	for i := range rm.Snapshots {
		s := rm.Snapshots[i]
		if best == nil || s.SnapshotHLC.Less(best.SnapshotHLC) {
			cp := s
			best = &cp
		}
	}
	return best
}

func hydrateAndReplayRange(ctx context.Context, readBackend objstore.Backend, prefix string, rw *drRangeWork, targetMVCC uint64, targetHLC hlc.Timestamp) error {
	if err := os.MkdirAll(rw.localDir, 0o755); err != nil { //dst:ok treedb.Open requires host OS paths
		return fmt.Errorf("dr: mkdir restored range %q: %w", rw.bounds.RangeID, err)
	}
	db, err := treedb.Open(treedb.OptionsFor(treedb.ProfileDurable, rw.localDir))
	if err != nil {
		return fmt.Errorf("dr: open restored range %q: %w", rw.bounds.RangeID, err)
	}
	rw.db, rw.mvccStore = db, mvcc.New(db)
	if rw.baseSnap != nil {
		if err := copyBaseSnapshotUpTo(ctx, readBackend, RangeSnapshotPrefix(prefix, rw.bounds.RangeID), rw.baseSnap, targetMVCC, targetHLC, rw.mvccStore, rw.intents, rw.txnRecs); err != nil {
			return fmt.Errorf("dr: hydrate snapshot for %s: %w", rw.bounds.RangeID, err)
		}
	}
	used, err := replayShippedWALs(ctx, readBackend, rw, targetHLC)
	if err != nil {
		return err
	}
	rw.walSegsUsed = used
	return nil
}

func copyBaseSnapshotUpTo(ctx context.Context, readBackend objstore.Backend, rangePrefix string, snap *DRSnapshotRef, targetMVCC uint64, targetHLC hlc.Timestamp, dstMVCC *mvcc.Store, dstIntents map[drIntentKey]txn.WriteIntent, dstTxnRecs map[txn.TxnID]txn.TxnRecord) error {
	stageDir, err := os.MkdirTemp("", "treedb-dr-base-*") //dst:ok objstore.OpenRemoteSnapshot requires host OS paths
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(stageDir) }() //dst:ok cleanup host OS staging dir
	mKey := strings.TrimSpace(snap.ManifestKey)
	if mKey == "" {
		mKey = path.Join("snapshots", snap.SnapshotID, objstore.DefaultManifestFileName)
	}
	handle, err := objstore.OpenRemoteSnapshot(ctx, stageDir, readBackend, rangePrefix, objstore.OpenOptions{ManifestKey: mKey})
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
		return err
	}
	for ; iit.Valid(); iit.Next() {
		in, derr := txn.DecodeWriteIntent(iit.Value())
		if derr != nil {
			_ = iit.Close()
			return derr
		}
		if in.ProvisionalTS.LessEq(targetHLC) {
			dstIntents[drIntentKey{txnID: in.TxnID, key: string(in.Key)}] = in
		}
	}
	if err := iit.Error(); err != nil {
		_ = iit.Close()
		return err
	}
	if err := iit.Close(); err != nil {
		return err
	}

	txnEnd := append([]byte(txn.TxnRecordKeyPrefix[:len(txn.TxnRecordKeyPrefix)-1]), txn.TxnRecordKeyPrefix[len(txn.TxnRecordKeyPrefix)-1]+1)
	tit, err := handle.DB.Iterator([]byte(txn.TxnRecordKeyPrefix), txnEnd)
	if err != nil {
		return err
	}
	for ; tit.Valid(); tit.Next() {
		rec, derr := txn.DecodeTxnRecord(tit.Value())
		if derr != nil {
			_ = tit.Close()
			return derr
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
		return err
	}
	return tit.Close()
}

func replayShippedWALs(ctx context.Context, readBackend objstore.Backend, rw *drRangeWork, targetHLC hlc.Timestamp) (int, error) {
	var segs []ShippedWALSegment
	for _, seg := range rw.manifest.Segments {
		if !targetHLC.Less(seg.MinHLC) {
			segs = append(segs, seg)
		}
	}
	sort.Slice(segs, func(i, j int) bool {
		if segs[i].DRGeneration != segs[j].DRGeneration {
			return segs[i].DRGeneration < segs[j].DRGeneration
		}
		if segs[i].ConsensusEpoch != segs[j].ConsensusEpoch {
			return segs[i].ConsensusEpoch < segs[j].ConsensusEpoch
		}
		if segs[i].FirstIndex != segs[j].FirstIndex {
			return segs[i].FirstIndex < segs[j].FirstIndex
		}
		if segs[i].LastIndex != segs[j].LastIndex {
			return segs[i].LastIndex < segs[j].LastIndex
		}
		return segs[i].ObjectKey < segs[j].ObjectKey
	})
	type walEntryKey struct{ gen, epoch, index uint64 }
	seen := make(map[walEntryKey]struct{})
	for _, seg := range segs {
		payload, err := loadAndVerifyWALSegment(ctx, readBackend, seg)
		if err != nil {
			return 0, err
		}
		for _, e := range payload.Entries {
			if e.Index > 0 {
				ek := walEntryKey{seg.DRGeneration, seg.ConsensusEpoch, e.Index}
				if _, dup := seen[ek]; dup {
					continue
				}
				seen[ek] = struct{}{}
			}
			switch e.Kind {
			case controlplane.WALEntryMVCCCommit:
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
					delete(rw.intents, drIntentKey{txnID: e.TxnID, key: string(e.Key)})
				}
				rw.entries++
			case controlplane.WALEntryWriteIntent:
				if e.Intent == nil || targetHLC.Less(e.RecordTS) || targetHLC.Less(e.Intent.ProvisionalTS) {
					continue
				}
				rw.intents[drIntentKey{txnID: e.Intent.TxnID, key: string(e.Intent.Key)}] = e.Intent.Clone()
				rw.entries++
			case controlplane.WALEntryTxnRecord:
				if e.TxnRecord == nil || !txnRecordVisibleAtCut(e.TxnRecord, e.RecordTS, targetHLC) {
					continue
				}
				mergeObservedTxnRecord(rw.txnRecs, e.TxnRecord.Clone())
				rw.entries++
			case controlplane.WALEntryResolveIntent:
				if targetHLC.Less(e.RecordTS) && (e.CommitTS.IsZero() || targetHLC.Less(e.CommitTS)) {
					continue
				}
				ik := drIntentKey{txnID: e.TxnID, key: string(e.Key)}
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

func loadAndVerifyWALSegment(ctx context.Context, readBackend objstore.Backend, seg ShippedWALSegment) (*shippedWALPayload, error) {
	raw, err := readBackend.Get(ctx, seg.ObjectKey)
	if err != nil {
		return nil, fmt.Errorf("dr: fetch WAL segment %q: %w", seg.ObjectKey, err)
	}
	if gotCRC := crc32.Checksum(raw, drCastagnoli); gotCRC != seg.CRC32C {
		return nil, fmt.Errorf("%w: %q crc32c 0x%08x != 0x%08x", ErrCorruptWALSegment, seg.ObjectKey, gotCRC, seg.CRC32C)
	}
	sum := sha256.Sum256(raw)
	if gotSHA := hex.EncodeToString(sum[:]); !strings.EqualFold(gotSHA, seg.SHA256) {
		return nil, fmt.Errorf("%w: %q sha256 %s != %s", ErrCorruptWALSegment, seg.ObjectKey, gotSHA, seg.SHA256)
	}
	var payload shippedWALPayload
	if err := json.Unmarshal(raw, &payload); err != nil {
		return nil, fmt.Errorf("%w: decode %q: %v", ErrCorruptWALSegment, seg.ObjectKey, err)
	}
	return &payload, nil
}

func resolveGlobalDRIntents(rangeIDs []string, works map[string]*drRangeWork, globalTxnRecs map[txn.TxnID]txn.TxnRecord, targetHLC hlc.Timestamp) (stripped, rolledForward int, err error) {
	type item struct {
		rw     *drRangeWork
		intent txn.WriteIntent
	}
	intentsByTxn := make(map[txn.TxnID][]item)
	for _, rid := range rangeIDs {
		rw := works[rid]
		ikList := slices.SortedFunc(maps.Keys(rw.intents), func(a, b drIntentKey) int {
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
	findRange := func(k []byte) *drRangeWork {
		for _, rid := range rangeIDs {
			rw := works[rid]
			if bytes.Compare(k, rw.bounds.StartKey) >= 0 && (len(rw.bounds.EndKey) == 0 || bytes.Compare(k, rw.bounds.EndKey) < 0) {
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
	for _, txID := range slices.SortedFunc(maps.Keys(intentsByTxn), func(a, b txn.TxnID) int { return a.Compare(b) }) {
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
					if in, found := rw.intents[drIntentKey{txnID: txID, key: string(pk)}]; found && in.ProvisionalTS.LessEq(rec.CommitTS) {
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

func txnRecordVisibleAtCut(rec *txn.TxnRecord, recordTS, targetHLC hlc.Timestamp) bool {
	if rec == nil {
		return false
	}
	switch rec.State {
	case txn.TxnCommitted:
		if !rec.CommitTS.IsZero() {
			return rec.CommitTS.LessEq(targetHLC)
		}
		return !recordTS.IsZero() && recordTS.LessEq(targetHLC)
	case txn.TxnStaging:
		return (!rec.CommitTS.IsZero() && rec.CommitTS.LessEq(targetHLC)) || (!recordTS.IsZero() && recordTS.LessEq(targetHLC))
	default:
		return !recordTS.IsZero() && recordTS.LessEq(targetHLC)
	}
}

func mergeObservedTxnRecord(recs map[txn.TxnID]txn.TxnRecord, next txn.TxnRecord) {
	cur, ok := recs[next.ID]
	if !ok {
		recs[next.ID] = next
		return
	}
	if cur.State.IsTerminal() {
		if next.State == cur.State && cur.CommitTS.IsZero() && !next.CommitTS.IsZero() {
			recs[next.ID] = next
		}
		return
	}
	if next.State.IsTerminal() || drStateRank(next.State) > drStateRank(cur.State) {
		recs[next.ID] = next
		return
	}
	if next.State == cur.State && (next.Epoch > cur.Epoch || (next.Epoch == cur.Epoch && !next.CommitTS.Less(cur.CommitTS))) {
		recs[next.ID] = next
	}
}

func drStateRank(s txn.TxnState) int {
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

func bootstrapRecoveredClusterState(ctx context.Context, store controlplane.MetadataStore, ranges []RangeBounds, nextEpoch uint64, now time.Time) error {
	st, tok, err := store.Load(ctx)
	if err != nil {
		if !errors.Is(err, controlplane.ErrNotFound) {
			return fmt.Errorf("dr: load bootstrap cluster state: %w", err)
		}
		st, tok = controlplane.NewClusterState(), ""
	}
	st.Version++
	st.UpdatedAt = now
	for _, rb := range ranges {
		part, ok := st.Partitions[rb.RangeID]
		if !ok {
			part = &controlplane.PartitionDescriptor{PartitionID: rb.RangeID, Tier: controlplane.TierHot, State: controlplane.PartitionActive}
			st.Partitions[rb.RangeID] = part
		}
		part.Epoch, part.State = nextEpoch, controlplane.PartitionActive
		part.Version++
	}
	if _, err := store.CompareAndSwap(ctx, tok, st); err != nil {
		if errors.Is(err, controlplane.ErrConflict) {
			return fmt.Errorf("%w: bootstrap cluster state CAS conflict: %w", ErrFenced, err)
		}
		return fmt.Errorf("dr: bootstrap cluster state: %w", err)
	}
	return nil
}

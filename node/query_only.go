package node

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"treedb.dev/engine/mvcc"
	"treedb.dev/objstore"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/distexec"
	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/rangedir"
	"github.com/tree-db/treedb-distributed/txn"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

// ErrQueryOnlyReadOnly indicates a write was attempted on a stateless
// --role=query-only worker and must be routed to an active OLTP primary.
var ErrQueryOnlyReadOnly = fmt.Errorf("%w: query-only worker does not accept writes", virtuallog.ErrReadOnlyReplica)

// WriteRedirectError identifies the authoritative OLTP primary target when a
// write attempt is rejected by a stateless --role=query-only worker.
type WriteRedirectError struct {
	RangeID       rangedir.RangeID
	PrimaryNodeID uint64
	PrimaryAddr   string
}

func (e *WriteRedirectError) Error() string {
	if e == nil {
		return ErrQueryOnlyReadOnly.Error()
	}
	return fmt.Sprintf("%s (redirect range=%d primary_node=%d addr=%q)",
		ErrQueryOnlyReadOnly.Error(), e.RangeID, e.PrimaryNodeID, e.PrimaryAddr)
}

func (e *WriteRedirectError) Unwrap() []error {
	return []error{ErrQueryOnlyReadOnly, virtuallog.ErrReadOnlyReplica}
}

// QueryOnlyConfig configures a stateless --role=query-only S3/R2 analytical
// and vector read-offload worker (strictly opt-in; fails closed with
// ErrObjStoreRequired when neither Backend nor S3 is configured).
type QueryOnlyConfig struct {
	NodeID              string
	Database            string
	Backend             objstore.Backend
	S3                  S3Config
	Prefix              string
	PerRangePrefix      bool
	ManifestKeyForRange func(desc rangedir.RangeDescriptor) (prefix string, manifestKey string)
	LocalCacheDir       string
	ColdCache           *NodeColdCache
	ColdCacheConfig     NodeColdCacheConfig
	RangeCache          *rangedir.RangeCache
	PrimaryAddrResolver func(nodeID uint64) string
	WriteRouter         func(ctx context.Context, primaryNodeID uint64, primaryAddr string, key, value []byte) error
	MaxStaleness        time.Duration
	World               *dst.World
}

// QueryOnlyStats reports runtime counters for a QueryOnlyHostManager.
type QueryOnlyStats struct {
	NodeID          string
	Role            controlplane.NodeRole
	RaftVotes       uint64
	OLTPPrimaryRPCs uint64
	WALBytesWritten uint64
	MountedRanges   int
	ManifestLoads   uint64
	PagesScanned    uint64
	RowsScanned     uint64
	WritesRejected  uint64
	WritesForwarded uint64
	ColdCacheStats  NodeColdCacheStats
}

type mountedQueryRange struct {
	prefix, manifestKey, snapshotID, mountDir string
	handle                                    *objstore.RemoteHandle
	mvccStore                                 *mvcc.Store
	lastCheckedUnixNano                       atomic.Int64
	refs                                      atomic.Int64
	closing                                   atomic.Bool
	closeOnce                                 sync.Once
}

func (mr *mountedQueryRange) acquire() bool {
	for {
		if mr.closing.Load() {
			return false
		}
		cur := mr.refs.Load()
		if cur < 0 {
			return false
		}
		if mr.refs.CompareAndSwap(cur, cur+1) {
			if mr.closing.Load() {
				mr.release()
				return false
			}
			return true
		}
	}
}

func (mr *mountedQueryRange) release() {
	if mr.refs.Add(-1) == 0 && mr.closing.Load() {
		mr.destroy()
	}
}

func (mr *mountedQueryRange) markClosing() {
	mr.closing.Store(true)
	if mr.refs.Load() == 0 {
		mr.destroy()
	}
}

func (mr *mountedQueryRange) destroy() {
	mr.closeOnce.Do(func() {
		if mr.handle != nil {
			_ = mr.handle.Close()
		}
		if mr.mountDir != "" {
			_ = os.RemoveAll(mr.mountDir)
		}
	})
}

// QueryOnlyHostManager lazily mounts S3/R2 published range manifests via
// objstore.OpenHybridSnapshot + NodeColdCache and executes distexec AS OF
// SYSTEM TIME analytical GROUP BY and hybrid BM25/vector queries directly off
// object storage with zero Raft votes, zero SharedDB WAL writes, and zero OLTP
// primary CPU/IO load.
type QueryOnlyHostManager struct {
	cfg            QueryOnlyConfig
	world          *dst.World
	backend        objstore.Backend
	prefix         string
	localCacheDir  string
	ownsCacheDir   bool
	coldCache      *NodeColdCache
	ownsColdCache  bool
	pushdownExec   *distexec.ScannerPushdownExecutor
	hybridSearcher *distexec.ScannerHybridSearcher

	mu       sync.RWMutex
	mounts   map[rangedir.RangeID]*mountedQueryRange
	mountSeq atomic.Uint64
	closed   bool
	opWG     sync.WaitGroup

	manifestLoads, pagesScanned, rowsScanned, writesRejected, writesForwarded atomic.Uint64
}

var (
	_ distexec.RangeScanner        = (*QueryOnlyHostManager)(nil)
	_ distexec.PushdownExecutor    = (*QueryOnlyHostManager)(nil)
	_ distexec.HybridShardSearcher = (*QueryOnlyHostManager)(nil)
)

// NewQueryOnlyHostManager validates cfg (failing closed with ErrObjStoreRequired
// when no object store is configured) and constructs a stateless query-only manager.
func NewQueryOnlyHostManager(ctx context.Context, cfg QueryOnlyConfig) (*QueryOnlyHostManager, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	backend := cfg.Backend
	prefix := strings.Trim(strings.ReplaceAll(strings.TrimSpace(cfg.Prefix), "\\", "/"), "/")
	if backend == nil {
		if strings.TrimSpace(cfg.S3.Endpoint) == "" && strings.TrimSpace(cfg.S3.FSDir) == "" {
			return nil, fmt.Errorf("%w: QueryOnlyHostManager requires Backend or S3Config", ErrObjStoreRequired)
		}
		var err error
		if backend, err = buildObjstoreBackend(cfg.S3); err != nil {
			return nil, fmt.Errorf("query-only: build objstore backend: %w", err)
		}
		if prefix == "" {
			prefix = strings.Trim(strings.ReplaceAll(strings.TrimSpace(cfg.S3.Prefix), "\\", "/"), "/")
		}
	}

	localDir, ownsDir := strings.TrimSpace(cfg.LocalCacheDir), false
	if localDir == "" {
		tmp, err := os.MkdirTemp("", "treedb-query-only-*")
		if err != nil {
			return nil, fmt.Errorf("query-only: create scratch cache dir: %w", err)
		}
		localDir, ownsDir = tmp, true
	} else if err := os.MkdirAll(filepath.Clean(localDir), 0o755); err != nil {
		return nil, fmt.Errorf("query-only: create cache dir %q: %w", localDir, err)
	}

	coldCache, ownsColdCache := cfg.ColdCache, false
	if coldCache == nil {
		ccCfg := cfg.ColdCacheConfig
		if ccCfg.World == nil {
			ccCfg.World = cfg.World
		}
		var err error
		if coldCache, err = NewNodeColdCache(ccCfg); err != nil {
			if ownsDir {
				_ = os.RemoveAll(localDir)
			}
			return nil, fmt.Errorf("query-only: init NodeColdCache: %w", err)
		}
		ownsColdCache = true
	}

	m := &QueryOnlyHostManager{
		cfg: cfg, world: dst.Or(cfg.World), backend: backend, prefix: prefix,
		localCacheDir: filepath.Clean(localDir), ownsCacheDir: ownsDir,
		coldCache: coldCache, ownsColdCache: ownsColdCache,
		mounts: make(map[rangedir.RangeID]*mountedQueryRange),
	}
	m.pushdownExec = distexec.NewScannerPushdownExecutor(m)
	m.hybridSearcher = distexec.NewScannerHybridSearcher(m)
	return m, nil
}

func (m *QueryOnlyHostManager) Role() controlplane.NodeRole { return controlplane.NodeRoleQueryOnly }
func (m *QueryOnlyHostManager) ColdCache() *NodeColdCache {
	if m == nil {
		return nil
	}
	return m.coldCache
}

// Stats returns point-in-time counters (RaftVotes==0, OLTPPrimaryRPCs==0, WALBytesWritten==0).
func (m *QueryOnlyHostManager) Stats() QueryOnlyStats {
	if m == nil {
		return QueryOnlyStats{Role: controlplane.NodeRoleQueryOnly}
	}
	m.mu.RLock()
	mounted := len(m.mounts)
	m.mu.RUnlock()
	return QueryOnlyStats{
		NodeID: m.cfg.NodeID, Role: controlplane.NodeRoleQueryOnly,
		MountedRanges: mounted, ManifestLoads: m.manifestLoads.Load(),
		PagesScanned: m.pagesScanned.Load(), RowsScanned: m.rowsScanned.Load(),
		WritesRejected: m.writesRejected.Load(), WritesForwarded: m.writesForwarded.Load(),
		ColdCacheStats: m.coldCache.Stats(),
	}
}

// Close releases all lazily mounted OpenHybridSnapshot handles, waits for
// all active readers/mounts to exit cleanly, and closes owned caches/dirs.
func (m *QueryOnlyHostManager) Close() error {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	ids := slices.Sorted(maps.Keys(m.mounts))
	toClose := make([]*mountedQueryRange, 0, len(ids))
	for _, id := range ids {
		toClose = append(toClose, m.mounts[id])
	}
	m.mounts = make(map[rangedir.RangeID]*mountedQueryRange)
	m.mu.Unlock()

	for _, mr := range toClose {
		mr.markClosing()
	}
	// Wait for all active acquireMountedRange / ScanPage / MountRange readers
	// (and any deferred mr.destroy() calls) to finish before closing ColdCache
	// or removing localCacheDir.
	m.opWG.Wait()

	var err error
	if m.ownsColdCache && m.coldCache != nil {
		err = m.coldCache.Close()
	}
	if m.ownsCacheDir && m.localCacheDir != "" {
		_ = os.RemoveAll(m.localCacheDir)
	}
	return err
}

func (m *QueryOnlyHostManager) resolveManifestLocation(desc rangedir.RangeDescriptor) (string, string) {
	if m.cfg.ManifestKeyForRange != nil {
		return m.cfg.ManifestKeyForRange(desc)
	}
	partID := desc.PartitionID()
	if m.cfg.PerRangePrefix {
		return joinObjKey(m.prefix, path.Join("ranges", partID)), objstore.DefaultManifestFileName
	}
	if dbName := strings.TrimSpace(m.cfg.Database); dbName != "" {
		return m.prefix, path.Join("branches", dbName, "ranges", partID, objstore.DefaultManifestFileName)
	}
	return m.prefix, path.Join("ranges", partID, objstore.DefaultManifestFileName)
}

func joinObjKey(prefix, rel string) string {
	p := strings.Trim(strings.ReplaceAll(strings.TrimSpace(prefix), "\\", "/"), "/")
	r := strings.Trim(strings.ReplaceAll(strings.TrimSpace(rel), "\\", "/"), "/")
	if p == "" {
		return r
	}
	if r == "" {
		return p
	}
	return path.Join(p, r)
}

// MountRange lazily mounts (or refreshes on new SnapshotID) desc via OpenHybridSnapshot + NodeColdCache.
func (m *QueryOnlyHostManager) MountRange(ctx context.Context, desc rangedir.RangeDescriptor) (*objstore.SnapshotManifest, error) {
	mr, releaseOp, err := m.acquireMountedRange(ctx, desc, true)
	if err != nil {
		return nil, err
	}
	defer releaseOp()
	if mr.handle == nil || mr.handle.Manifest == nil {
		return nil, nil
	}
	cp := *mr.handle.Manifest
	return &cp, nil
}

func (m *QueryOnlyHostManager) acquireMountedRange(ctx context.Context, desc rangedir.RangeDescriptor, checkRefresh bool) (*mountedQueryRange, func(), error) {
	if m == nil {
		return nil, nil, virtuallog.ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	nowNano := m.world.Now().UnixNano()
	m.mu.RLock()
	if m.closed {
		m.mu.RUnlock()
		return nil, nil, virtuallog.ErrClosed
	}
	m.opWG.Add(1)
	existing := m.mounts[desc.RangeID]
	stale := false
	if existing != nil && !checkRefresh && m.cfg.MaxStaleness > 0 {
		if nowNano-existing.lastCheckedUnixNano.Load() >= int64(m.cfg.MaxStaleness) {
			stale = true
		}
	}
	if existing != nil && !checkRefresh && !stale && existing.acquire() {
		m.mu.RUnlock()
		return existing, func() {
			existing.release()
			m.opWG.Done()
		}, nil
	}
	m.mu.RUnlock()

	prefix, manifestKey := m.resolveManifestLocation(desc)
	fullKey := joinObjKey(prefix, manifestKey)
	raw, err := m.backend.Get(ctx, fullKey)
	if err != nil {
		m.opWG.Done()
		return nil, nil, fmt.Errorf("query-only: fetch manifest %q for range %d: %w", fullKey, desc.RangeID, err)
	}
	var manifest objstore.SnapshotManifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		m.opWG.Done()
		return nil, nil, fmt.Errorf("query-only: decode manifest %q: %w", fullKey, err)
	}
	m.manifestLoads.Add(1)

	if existing != nil && existing.prefix == prefix && existing.manifestKey == manifestKey && existing.snapshotID == manifest.SnapshotID {
		m.mu.RLock()
		if cur := m.mounts[desc.RangeID]; !m.closed && cur == existing && cur.acquire() {
			cur.lastCheckedUnixNano.Store(m.world.Now().UnixNano())
			m.mu.RUnlock()
			return cur, func() {
				cur.release()
				m.opWG.Done()
			}, nil
		}
		m.mu.RUnlock()
	}

	mountDir := filepath.Join(m.localCacheDir, fmt.Sprintf("r%d-%d", desc.RangeID, m.mountSeq.Add(1)))
	openOpts := m.coldCache.OpenOptions(&objstore.OpenOptions{ManifestKey: manifestKey})
	handle, err := objstore.OpenHybridSnapshot(ctx, mountDir, m.backend, prefix, openOpts)
	if err != nil {
		_ = os.RemoveAll(mountDir)
		m.opWG.Done()
		return nil, nil, fmt.Errorf("query-only: open hybrid snapshot %q for range %d: %w", fullKey, desc.RangeID, err)
	}
	fresh := &mountedQueryRange{
		prefix: prefix, manifestKey: manifestKey, snapshotID: handle.Manifest.SnapshotID,
		mountDir: mountDir, handle: handle, mvccStore: mvcc.New(handle.DB),
	}
	fresh.lastCheckedUnixNano.Store(m.world.Now().UnixNano())

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		fresh.markClosing()
		m.opWG.Done()
		return nil, nil, virtuallog.ErrClosed
	}
	if cur := m.mounts[desc.RangeID]; cur != nil && cur.prefix == prefix && cur.manifestKey == manifestKey && cur.snapshotID == fresh.snapshotID && cur.acquire() {
		cur.lastCheckedUnixNano.Store(m.world.Now().UnixNano())
		m.mu.Unlock()
		fresh.markClosing()
		return cur, func() {
			cur.release()
			m.opWG.Done()
		}, nil
	}
	prev := m.mounts[desc.RangeID]
	fresh.refs.Store(1)
	m.mounts[desc.RangeID] = fresh
	m.mu.Unlock()

	if prev != nil {
		prev.markClosing()
	}
	if m.coldCache != nil {
		_, _ = m.coldCache.EnforceDiskBudget()
	}
	return fresh, func() {
		fresh.release()
		m.opWG.Done()
	}, nil
}

// ScanPage implements distexec.RangeScanner directly off S3/R2 mounted handles + NodeColdCache.
func (m *QueryOnlyHostManager) ScanPage(ctx context.Context, req distexec.ScanPageRequest) (distexec.ScanPage, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return distexec.ScanPage{}, err
	}
	effStart := req.StartKey
	if req.HasResume {
		if nk := distexec.NextKey(req.ResumeAfter); bytes.Compare(nk, effStart) > 0 {
			effStart = nk
		}
	}
	if len(req.EndKey) > 0 && bytes.Compare(effStart, req.EndKey) >= 0 {
		return distexec.ScanPage{}, nil
	}
	mr, releaseOp, err := m.acquireMountedRange(ctx, req.Range, false)
	if err != nil {
		return distexec.ScanPage{}, err
	}
	defer releaseOp()

	readMVCC, err := req.ReadTS.ToMVCCUint64()
	if err != nil {
		return distexec.ScanPage{}, err
	}
	pageSize := req.PageSize
	if pageSize <= 0 {
		pageSize = distexec.DefaultPageSize
	}
	it, err := mr.mvccStore.IterateVersions(mvcc.VersionIteratorOptions{
		LowerBound: effStart, UpperBound: req.EndKey, ReadTimestamp: readMVCC,
	})
	if err != nil {
		return distexec.ScanPage{}, err
	}
	defer func() { _ = it.Close() }()

	rows := make([]distexec.ScanRow, 0, min(pageSize, 1024))
	var wireBytes int64
	hasMore := false
	for ; it.Valid(); it.NextKey() {
		ev := it.Entry()
		if ev.State != mvcc.Present {
			continue
		}
		if len(rows) == pageSize {
			hasMore = true
			break
		}
		ts := hlc.Timestamp{WallTime: int64(ev.Timestamp>>8) * 100, Logical: uint32(ev.Timestamp & 0xff)}
		rows = append(rows, distexec.ScanRow{Key: bytes.Clone(ev.Key), Value: bytes.Clone(ev.Value), CommitTS: ts})
		wireBytes += int64(len(ev.Key) + len(ev.Value) + hlc.EncodedBytesLen)
	}
	if err := it.Error(); err != nil {
		return distexec.ScanPage{}, err
	}
	var nextResume []byte
	if hasMore && len(rows) > 0 {
		nextResume = bytes.Clone(rows[len(rows)-1].Key)
	}
	m.pagesScanned.Add(1)
	m.rowsScanned.Add(uint64(len(rows)))
	return distexec.ScanPage{
		Rows: rows, NextResumeAfter: nextResume, HasMore: hasMore,
		WireBytes: wireBytes, RowsScanned: int64(len(rows)),
	}, nil
}

func (m *QueryOnlyHostManager) ExecuteRange(ctx context.Context, req distexec.PushdownRangeRequest) (distexec.PartialRangeResult, error) {
	return m.pushdownExec.ExecuteRange(ctx, req)
}
func (m *QueryOnlyHostManager) CollectBM25Stats(ctx context.Context, req distexec.BM25StatsRequest) (distexec.ShardBM25Stats, error) {
	return m.hybridSearcher.CollectBM25Stats(ctx, req)
}
func (m *QueryOnlyHostManager) SearchShard(ctx context.Context, req distexec.HybridShardRequest) (distexec.HybridShardResponse, error) {
	return m.hybridSearcher.SearchShard(ctx, req)
}

// ExecutePlan executes a distributed SQL/Mongo analytical plan off S3/R2 manifests + NodeColdCache.
func (m *QueryOnlyHostManager) ExecutePlan(ctx context.Context, plan *distexec.DistributedPlan) (distexec.PlanResult, error) {
	if m == nil {
		return distexec.PlanResult{}, virtuallog.ErrClosed
	}
	if plan == nil {
		return distexec.PlanResult{}, fmt.Errorf("%w: nil plan", distexec.ErrInvalidPlan)
	}
	if m.cfg.RangeCache == nil {
		return distexec.PlanResult{}, fmt.Errorf("%w: QueryOnlyConfig.RangeCache is required", virtuallog.ErrInvalidConfig)
	}
	cp := *plan
	cp.AsOfSystemTime = true
	if cp.Isolation == 0 {
		cp.Isolation = txn.IsolationSnapshot
	}
	if cp.World == nil {
		cp.World = m.world
	}
	return cp.Execute(ctx, m.cfg.RangeCache, m)
}

// ExecuteHybridSearch executes a sharded BM25 + HNSW/vector RRF search off S3/R2 manifests + NodeColdCache.
func (m *QueryOnlyHostManager) ExecuteHybridSearch(ctx context.Context, cfg distexec.HybridSearchConfig) (distexec.HybridSearchOutput, error) {
	if m == nil {
		return distexec.HybridSearchOutput{}, virtuallog.ErrClosed
	}
	if cfg.RangeCache == nil {
		cfg.RangeCache = m.cfg.RangeCache
	}
	if cfg.Searcher == nil {
		cfg.Searcher = m
	}
	cfg.AsOfSystemTime = true
	if cfg.World == nil {
		cfg.World = m.world
	}
	return distexec.DistributedHybridSearch(ctx, cfg)
}

// RouteWrite rejects accidental writes with *WriteRedirectError directing callers
// to the authoritative OLTP primary (or forwards them when WriteRouter is configured).
func (m *QueryOnlyHostManager) RouteWrite(ctx context.Context, key, value []byte) error {
	if m == nil {
		return virtuallog.ErrClosed
	}
	m.writesRejected.Add(1)
	var (
		rangeID     rangedir.RangeID
		primaryID   uint64
		primaryAddr string
	)
	if m.cfg.RangeCache != nil {
		desc, ok := m.cfg.RangeCache.Lookup(key)
		if !ok {
			if err := m.cfg.RangeCache.Refresh(ctx); err == nil {
				desc, ok = m.cfg.RangeCache.Lookup(key)
			}
		}
		if ok {
			rangeID = desc.RangeID
			primaryID = desc.LeaseholderNodeID
			if primaryID == 0 && len(desc.Voters) > 0 {
				primaryID = desc.Voters[0]
			}
			if m.cfg.PrimaryAddrResolver != nil && primaryID != 0 {
				primaryAddr = m.cfg.PrimaryAddrResolver(primaryID)
			}
		}
	}
	if m.cfg.WriteRouter != nil && primaryID != 0 {
		m.writesForwarded.Add(1)
		return m.cfg.WriteRouter(ctx, primaryID, primaryAddr, key, value)
	}
	return &WriteRedirectError{RangeID: rangeID, PrimaryNodeID: primaryID, PrimaryAddr: primaryAddr}
}

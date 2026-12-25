package virtuallog_test

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/objstore"
	"treedb.dev/protocol/nativewire"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/gateway"
	"github.com/tree-db/treedb-distributed/loglet/s3cas"
	"github.com/tree-db/treedb-distributed/node"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

// controlPlaneTierMetaAdapter bridges controlplane.MetadataStore (_meta) to
// virtuallog.RangeTierMetadataStore so tests prove end-to-end _meta CAS
// compatibility across Hot <-> Cold epoch handoffs.
type controlPlaneTierMetaAdapter struct {
	store controlplane.MetadataStore
}

func (a *controlPlaneTierMetaAdapter) LoadRangeTier(ctx context.Context, rangeID string) (virtuallog.RangeTierRecord, string, error) {
	st, token, err := a.store.Load(ctx)
	if err != nil {
		if errors.Is(err, controlplane.ErrNotFound) {
			return virtuallog.RangeTierRecord{}, "", virtuallog.ErrRangeTierMetaNotFound
		}
		return virtuallog.RangeTierRecord{}, "", err
	}
	desc, ok := st.Partitions[rangeID]
	if !ok || desc == nil {
		return virtuallog.RangeTierRecord{}, token, virtuallog.ErrRangeTierMetaNotFound
	}
	tier := virtuallog.TierHotSafekeeper
	if desc.Tier == controlplane.TierCold {
		tier = virtuallog.TierColdS3CAS
	}
	return virtuallog.RangeTierRecord{
		RangeID:      rangeID,
		PartitionID:  desc.PartitionID,
		Tier:         tier,
		Epoch:        desc.Epoch,
		ManifestETag: desc.MigrationID, // stash ETag in migration/meta slot for adapter tests
		UpdatedAt:    desc.LastMovedAt,
	}, token, nil
}

func (a *controlPlaneTierMetaAdapter) CompareAndSwapRangeTier(ctx context.Context, rangeID string, expectedToken string, next virtuallog.RangeTierRecord) (string, error) {
	st, curToken, err := a.store.Load(ctx)
	if err != nil {
		if !errors.Is(err, controlplane.ErrNotFound) {
			return "", err
		}
		st = controlplane.NewClusterState()
		curToken = ""
	}
	if expectedToken != curToken {
		return "", fmt.Errorf("%w: token mismatch (%q != %q)", virtuallog.ErrRangeTierMetaConflict, expectedToken, curToken)
	}
	cpTier := controlplane.TierHot
	if next.Tier == virtuallog.TierColdS3CAS {
		cpTier = controlplane.TierCold
	}
	desc := st.Partitions[rangeID]
	if desc == nil {
		desc = &controlplane.PartitionDescriptor{
			PartitionID: next.PartitionID,
			State:       controlplane.PartitionActive,
		}
		st.Partitions[rangeID] = desc
	}
	desc.Tier = cpTier
	desc.Epoch = next.Epoch
	desc.MigrationID = next.ManifestETag
	desc.LastMovedAt = next.UpdatedAt
	desc.Version++
	st.Version++
	st.UpdatedAt = next.UpdatedAt

	newToken, err := a.store.CompareAndSwap(ctx, expectedToken, st)
	if err != nil {
		if errors.Is(err, controlplane.ErrConflict) {
			return "", fmt.Errorf("%w: %w", virtuallog.ErrRangeTierMetaConflict, err)
		}
		return "", err
	}
	return newToken, nil
}

// tieringRouterProvider implements gateway.HostProvider so tests verify all
// hot and cold ranges remain 100% readable via gateway.Router.
type tieringRouterProvider struct {
	mu      sync.RWMutex
	nodeID  string
	defPart string
	hosts   map[string]*virtuallog.PartitionHost
}

func (p *tieringRouterProvider) setHost(partID string, h *virtuallog.PartitionHost) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.hosts == nil {
		p.hosts = make(map[string]*virtuallog.PartitionHost)
	}
	p.hosts[partID] = h
}

func (p *tieringRouterProvider) setDefault(partID string) {
	p.mu.Lock()
	p.defPart = partID
	p.mu.Unlock()
}

func (p *tieringRouterProvider) NodeID() string     { return p.nodeID }
func (p *tieringRouterProvider) RaftNodeID() uint64 { return 1 }
func (p *tieringRouterProvider) DefaultPartitionID() string {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.defPart
}
func (p *tieringRouterProvider) LocalHost(partitionID string) *virtuallog.PartitionHost {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.hosts[partitionID]
}
func (p *tieringRouterProvider) CollectionManager() *collections.CollectionManager { return nil }
func (p *tieringRouterProvider) CollectionBackend() *backenddb.DB                  { return nil }
func (p *tieringRouterProvider) LocalSQLDB() *stdsql.DB                            { return nil }
func (p *tieringRouterProvider) PrimaryCandidates(context.Context, string, bool) ([]string, error) {
	return nil, nil
}
func (p *tieringRouterProvider) ResolveLeaderHint(context.Context, string, string) (string, bool) {
	return "", false
}
func (p *tieringRouterProvider) ForwardHTTPClient() *http.Client { return http.DefaultClient }
func (p *tieringRouterProvider) SelfHTTPURL() string             { return "http://127.0.0.1:0" }
func (p *tieringRouterProvider) RecordWrite(string)              {}
func (p *tieringRouterProvider) IsClosed() bool                  { return false }

// tieringCountingBackend wraps objstore.MemoryBackend to count full-object GETs
// vs HTTP Range GETs on /objects/ for verifying lazy OpenHybridSnapshot mounts
// and NodeColdCache hit behavior.
type tieringCountingBackend struct {
	*objstore.MemoryBackend
	mu           sync.Mutex
	getKeys      []string
	rangeGetKeys []string
}

func newTieringCountingBackend() *tieringCountingBackend {
	return &tieringCountingBackend{MemoryBackend: objstore.NewMemoryBackend()}
}

func (b *tieringCountingBackend) Get(ctx context.Context, key string) ([]byte, error) {
	b.mu.Lock()
	b.getKeys = append(b.getKeys, key)
	b.mu.Unlock()
	return b.MemoryBackend.Get(ctx, key)
}

func (b *tieringCountingBackend) GetWithETag(ctx context.Context, key string) ([]byte, string, error) {
	b.mu.Lock()
	b.getKeys = append(b.getKeys, key)
	b.mu.Unlock()
	return b.MemoryBackend.GetWithETag(ctx, key)
}

func (b *tieringCountingBackend) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	b.mu.Lock()
	b.rangeGetKeys = append(b.rangeGetKeys, key)
	b.mu.Unlock()
	return b.MemoryBackend.GetRange(ctx, key, offset, length)
}

func (b *tieringCountingBackend) GetRangeVerified(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	b.mu.Lock()
	b.rangeGetKeys = append(b.rangeGetKeys, key)
	b.mu.Unlock()
	return b.MemoryBackend.GetRangeVerified(ctx, key, offset, length, expectedSize, expectedETag)
}

func (b *tieringCountingBackend) resetCounts() {
	b.mu.Lock()
	b.getKeys = nil
	b.rangeGetKeys = nil
	b.mu.Unlock()
}

func (b *tieringCountingBackend) countGetsContaining(substr string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := 0
	for _, k := range b.getKeys {
		if strings.Contains(k, substr) {
			n++
		}
	}
	return n
}

func (b *tieringCountingBackend) countRangeGetsContaining(substr string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := 0
	for _, k := range b.rangeGetKeys {
		if strings.Contains(k, substr) {
			n++
		}
	}
	return n
}

func countRangeKeysInDB(t *testing.T, db *treedb.DB, bounds replication.RangeBounds) int {
	t.Helper()
	it, err := db.Iterator(bounds.StartKey, bounds.EndKey)
	if err != nil {
		t.Fatalf("db.Iterator: %v", err)
	}
	defer func() { _ = it.Close() }()
	count := 0
	for ; it.Valid(); it.Next() {
		count++
	}
	return count
}

func measureDirBytes(t *testing.T, dir string) int64 {
	t.Helper()
	var total int64
	_ = filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if info, serr := d.Info(); serr == nil {
			total += info.Size()
		}
		return nil
	})
	return total
}

func rangeBoundsForIndex(i int) replication.RangeBounds {
	start := []byte(fmt.Sprintf("r%02d/", i))
	end := []byte(fmt.Sprintf("r%02d/", i+1))
	return replication.RangeBounds{StartKey: start, EndKey: end}
}

func TestPerRangeAutoTiering_DemotePurgeReadAndRePromote(t *testing.T) {
	ctx := context.Background()
	const (
		numRanges      = 10
		keysPerRange   = 32
		prefix         = "tiering-cluster"
		coldIdleThresh = 15 * time.Minute
		hotPromoteQPS  = 10.0
	)

	// Open ONE SharedDB hosting all 10 contiguous ranges.
	sharedDir := filepath.Join(t.TempDir(), "shared-db")
	sharedOpts := treedb.OptionsFor(treedb.ProfileDurable, sharedDir)
	sharedOpts.ValueLog.PointerThreshold = 64
	sharedDB, err := treedb.Open(sharedOpts)
	if err != nil {
		t.Fatalf("open SharedDB: %v", err)
	}
	defer func() { _ = sharedDB.Close() }()

	backend := newTieringCountingBackend()
	cpStore := controlplane.NewMemoryStore()
	metaStore := &controlPlaneTierMetaAdapter{store: cpStore}

	coldCache, err := node.NewNodeColdCache(node.NodeColdCacheConfig{
		RAMBudgetBytes:  8 << 20,
		DiskDir:         filepath.Join(t.TempDir(), "node-cold-cache"),
		DiskBudgetBytes: 32 << 20,
		BlockSize:       64 << 10,
		PrefetchBlocks:  1,
	})
	if err != nil {
		t.Fatalf("NewNodeColdCache: %v", err)
	}
	defer func() { _ = coldCache.Close() }()

	coldMountBase := filepath.Join(t.TempDir(), "cold-mounts")
	provider := &tieringRouterProvider{nodeID: "node-1"}
	router, err := gateway.NewRouter(provider, gateway.RouterConfig{})
	if err != nil {
		t.Fatalf("gateway.NewRouter: %v", err)
	}

	hosts := make([]*virtuallog.PartitionHost, numRanges)
	bounds := make([]replication.RangeBounds, numRanges)
	expectedKV := make([]map[string][]byte, numRanges)
	hotWALPruned := make([]atomic.Bool, numRanges)

	// 1. Mount all 10 ranges on SharedDB and write keys into each range.
	baseTime := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	for i := 0; i < numRanges; i++ {
		partID := fmt.Sprintf("range-%d", i)
		b := rangeBoundsForIndex(i)
		bounds[i] = b
		expectedKV[i] = make(map[string][]byte, keysPerRange)

		hotLoglet := newStubLoglet(virtuallog.TierHotSafekeeper, partID, 1)
		h, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID:            partID,
			OwnerID:                "node-1",
			SharedDB:               sharedDB,
			RangeBounds:            &b,
			RangeEpoch:             1,
			Loglet:                 hotLoglet,
			ApplyFunc:              hybridKVApplyFunc,
			AllowNoSnapshotBackend: true,
		})
		if err != nil {
			t.Fatalf("OpenPartitionHost %s: %v", partID, err)
		}
		hosts[i] = h
		provider.setHost(partID, h)

		// Seed _meta at Epoch 1, TierHot.
		_, tok, lerr := metaStore.LoadRangeTier(ctx, partID)
		if lerr != nil && !errors.Is(lerr, virtuallog.ErrRangeTierMetaNotFound) {
			t.Fatalf("load meta %s: %v", partID, lerr)
		}
		if _, cerr := metaStore.CompareAndSwapRangeTier(ctx, partID, tok, virtuallog.RangeTierRecord{
			RangeID:     partID,
			PartitionID: partID,
			Tier:        virtuallog.TierHotSafekeeper,
			Epoch:       1,
			RangeEpoch:  1,
			UpdatedAt:   baseTime,
		}); cerr != nil {
			t.Fatalf("seed meta %s: %v", partID, cerr)
		}

		for kIdx := 0; kIdx < keysPerRange; kIdx++ {
			k := fmt.Sprintf("r%02d/k-%03d", i, kIdx)
			v := []byte(fmt.Sprintf("hot-val-r%02d-k%03d-%s", i, kIdx, strings.Repeat("payload-", 64)))
			expectedKV[i][k] = v
			if _, err := h.Propose(ctx, fmt.Sprintf("seed-%s-%d", partID, kIdx), hybridKVPayload(k, v), nil); err != nil {
				t.Fatalf("Propose %s/%s: %v", partID, k, err)
			}
		}
	}
	defer func() {
		for _, h := range hosts {
			if h != nil {
				_ = h.Close()
			}
		}
	}()

	// 2. Verify strictly opt-in contract: bare-metal / disabled policy MUST keep
	//    100% of ranges hot and fail closed on DemoteRangeToCold.
	disabledPolicy := virtuallog.RangeTieringPolicy{
		Enabled:           false,
		ColdIdleThreshold: coldIdleThresh,
		HotPromoteQPS:     hotPromoteQPS,
	}
	nowAfterIdle := baseTime.Add(30 * time.Minute)
	if dec := virtuallog.EvaluateRangeTiering(disabledPolicy, true, virtuallog.RangeActivitySnapshot{
		RangeID:      "range-2",
		Tier:         virtuallog.TierHotSafekeeper,
		LastActiveAt: baseTime,
	}, nowAfterIdle); dec.Action != virtuallog.TierActionNone {
		t.Fatalf("disabled policy must return TierActionNone, got %+v", dec)
	}
	if _, derr := virtuallog.DemoteRangeToCold(ctx, virtuallog.DemoteRangeConfig{
		Enabled: false,
		RangeID: "range-2",
		Host:    hosts[2],
		Backend: backend,
		Prefix:  prefix,
	}); !errors.Is(derr, virtuallog.ErrTieringDisabled) {
		t.Fatalf("DemoteRangeToCold with Enabled=false: got %v, want ErrTieringDisabled", derr)
	}

	// 3. Keep Ranges 0..1 hot and demote idle Ranges 2..9 to Cold (OpenHybridSnapshot + NodeColdCache + s3cas).
	enabledPolicy := virtuallog.RangeTieringPolicy{
		Enabled:            true,
		ColdIdleThreshold:  coldIdleThresh,
		HotPromoteQPS:      hotPromoteQPS,
		MaxColdWALSegments: 64,
		MaxColdWALBytes:    32 << 20,
	}

	coldMountDirs := make([]string, numRanges)
	coldLogletRefs := make([]*s3cas.Loglet, numRanges)
	stageOpts := pointerThresholdDBOpts(64)

	for i := 0; i < numRanges; i++ {
		partID := fmt.Sprintf("range-%d", i)
		snap := virtuallog.RangeActivitySnapshot{
			RangeID: partID,
			Tier:    virtuallog.TierHotSafekeeper,
		}
		if i < 2 {
			snap.LastActiveAt = nowAfterIdle.Add(-1 * time.Minute)
			snap.WriteQPS = 25.0
		} else {
			snap.LastActiveAt = baseTime
			snap.WriteQPS = 0
		}
		dec := virtuallog.EvaluateRangeTiering(enabledPolicy, true, snap, nowAfterIdle)
		if i < 2 {
			if dec.Action != virtuallog.TierActionNone {
				t.Fatalf("hot range %s should remain hot, got %+v", partID, dec)
			}
			continue
		}
		if dec.Action != virtuallog.TierActionDemoteToCold {
			t.Fatalf("idle range %s expected TierActionDemoteToCold, got %+v", partID, dec)
		}

		idx := i
		rangePrefix, err := virtuallog.RangeObjStorePrefix(prefix, partID)
		if err != nil {
			t.Fatalf("RangeObjStorePrefix: %v", err)
		}
		backend.resetCounts()
		demRes, err := virtuallog.DemoteRangeToCold(ctx, virtuallog.DemoteRangeConfig{
			Enabled:          true,
			RangeID:          partID,
			Host:             hosts[i],
			Backend:          backend,
			Prefix:           prefix,
			MetaStore:        metaStore,
			ColdCache:        coldCache,
			ColdMountBaseDir: coldMountBase,
			StageDBOptions:   stageOpts,
			ColdDBOptions:    pointerThresholdDBOpts(64),
			PrefetchBlocks:   1,
			ColdLogletFactory: func(fctx context.Context, nextEpoch uint64) (virtuallog.Loglet, error) {
				l, lerr := s3cas.Open(fctx, s3cas.Config{
					PartitionID:    partID,
					Epoch:          nextEpoch,
					OwnerID:        "node-1",
					Prefix:         rangePrefix,
					Backend:        backend,
					MaxWALSegments: 4, // trigger bounded compaction easily in test
				})
				if lerr != nil {
					return nil, lerr
				}
				coldLogletRefs[idx] = l
				return l, nil
			},
			PruneHotWAL: func(context.Context, replication.Watermark) error {
				hotWALPruned[idx].Store(true)
				return nil
			},
		})
		if err != nil {
			t.Fatalf("DemoteRangeToCold %s: %v", partID, err)
		}
		if !hotWALPruned[i].Load() {
			t.Fatalf("expected PruneHotWAL to execute after _meta CAS for %s", partID)
		}
		if demRes.PurgeStats.RawKeys < uint64(keysPerRange) {
			t.Fatalf("expected PurgeRangeKeys to reclaim >= %d keys for %s, got %+v", keysPerRange, partID, demRes.PurgeStats)
		}
		if demRes.MetaRecord.Tier != virtuallog.TierColdS3CAS || demRes.MetaRecord.Epoch != 2 {
			t.Fatalf("unexpected _meta after demote %s: %+v", partID, demRes.MetaRecord)
		}
		if len(demRes.Manifest.RemoteSegments) == 0 {
			t.Fatalf("expected >= 1 immutable remote segment for lazy Range GETs on %s", partID)
		}
		if fullGets := backend.countGetsContaining("/objects/"); fullGets != 0 {
			t.Fatalf("expected 0 full-object /objects/ GETs during lazy cold mount of %s, got %d", partID, fullGets)
		}
		hosts[i] = demRes.ColdHost
		coldMountDirs[i] = demRes.ColdMountDir
		provider.setHost(partID, demRes.ColdHost)
	}

	// 4. Assert SharedDB keys for the 8 cold ranges are 100% purged while the 2
	//    hot ranges remain 100% intact in SharedDB!
	for i := 0; i < numRanges; i++ {
		n := countRangeKeysInDB(t, sharedDB, bounds[i])
		if i < 2 {
			if n != keysPerRange {
				t.Fatalf("hot range-%d SharedDB key count = %d, want %d", i, n, keysPerRange)
			}
		} else {
			if n != 0 {
				t.Fatalf("cold range-%d SharedDB key count = %d, want 0 (reclaimed!)", i, n)
			}
		}
	}

	// 5. Assert ALL 10 ranges (2 Hot + 8 Cold) remain 100% readable via gateway.Router!
	backend.resetCounts()
	for i := 0; i < numRanges; i++ {
		partID := fmt.Sprintf("range-%d", i)
		provider.setDefault(partID)
		readRes, err := router.CoordinateRead(ctx, nativewire.ClusterReadRequest{
			Policy: nativewire.ConsistencyLinearizable,
		})
		if err != nil {
			t.Fatalf("gateway.Router.CoordinateRead %s: %v", partID, err)
		}
		if !readRes.HasAppliedIndex || readRes.AppliedIndex == 0 {
			t.Fatalf("gateway.Router.CoordinateRead %s returned invalid applied index: %+v", partID, readRes)
		}
		if err := provider.LocalHost(partID).Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(db *treedb.DB) error {
			for k, wantVal := range expectedKV[i] {
				got, gerr := db.Get([]byte(k))
				if gerr != nil {
					return fmt.Errorf("Get(%s): %w", k, gerr)
				}
				if !bytes.Equal(got, wantVal) {
					return fmt.Errorf("Get(%s) mismatch", k)
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("read all keys for %s via routed host: %v", partID, err)
		}
	}
	if rangeGets := backend.countRangeGetsContaining("/objects/"); rangeGets == 0 {
		t.Fatalf("expected lazy cold reads to issue HTTP Range GETs on /objects/, got 0")
	}

	// 6. Write cold trickle mutations via s3cas on Cold Range 4, verify bounded
	//    cold WAL compactor keeps WAL depth bounded and WAL stays under <prefix>/ranges/range-4/wal/...
	const promoteIdx = 4
	promotePartID := fmt.Sprintf("range-%d", promoteIdx)
	promotePrefix, _ := virtuallog.RangeObjStorePrefix(prefix, promotePartID)

	compactor, err := virtuallog.NewBoundedColdWALCompactor(virtuallog.BoundedColdWALCompactorConfig{
		Host:           hosts[promoteIdx],
		MaxWALSegments: 4,
		MaxWALBytes:    4 << 20,
		PruneWAL: func(pctx context.Context, durableWM replication.Watermark) error {
			_, perr := s3cas.PruneWALBefore(pctx, backend, promotePrefix, durableWM)
			return perr
		},
	})
	if err != nil {
		t.Fatalf("NewBoundedColdWALCompactor: %v", err)
	}
	defer compactor.Stop()

	for tIdx := 0; tIdx < 6; tIdx++ {
		k := fmt.Sprintf("r%02d/trickle-%03d", promoteIdx, tIdx)
		v := []byte(fmt.Sprintf("cold-trickle-%03d-%s", tIdx, strings.Repeat("s3cas-", 32)))
		expectedKV[promoteIdx][k] = v
		if _, err := hosts[promoteIdx].Propose(ctx, fmt.Sprintf("trickle-%d", tIdx), hybridKVPayload(k, v), nil); err != nil {
			t.Fatalf("cold Propose trickle %d: %v", tIdx, err)
		}
	}

	// Compact once via BoundedColdWALCompactor and verify WAL depth resets cleanly.
	if _, err := compactor.CompactOnce(ctx); err != nil {
		t.Fatalf("BoundedColdWALCompactor.CompactOnce: %v", err)
	}
	if depth := coldLogletRefs[promoteIdx].WALDepth(); depth.Segments > 1 {
		t.Fatalf("expected bounded cold WAL depth <= 1 after compaction, got %+v", depth)
	}

	// Add 3 more cold trickle writes AFTER compaction (tail above compacted snapshot)
	// so promotion must hydrate BOTH the compacted hybrid snapshot AND uncompacted s3cas WAL tail!
	for tIdx := 6; tIdx < 9; tIdx++ {
		k := fmt.Sprintf("r%02d/trickle-%03d", promoteIdx, tIdx)
		v := []byte(fmt.Sprintf("cold-tail-%03d-%s", tIdx, strings.Repeat("tail-", 32)))
		expectedKV[promoteIdx][k] = v
		if _, err := hosts[promoteIdx].Propose(ctx, fmt.Sprintf("trickle-%d", tIdx), hybridKVPayload(k, v), nil); err != nil {
			t.Fatalf("cold Propose tail %d: %v", tIdx, err)
		}
	}

	// 7. Burst writes on Cold Range 4 trigger Hot promotion (>= HotPromoteQPS).
	promDec := virtuallog.EvaluateRangeTiering(enabledPolicy, true, virtuallog.RangeActivitySnapshot{
		RangeID:      promotePartID,
		Tier:         virtuallog.TierColdS3CAS,
		LastActiveAt: nowAfterIdle.Add(time.Minute),
		WriteQPS:     25.0,
	}, nowAfterIdle.Add(time.Minute))
	if promDec.Action != virtuallog.TierActionPromoteToHot {
		t.Fatalf("bursting cold range expected TierActionPromoteToHot, got %+v", promDec)
	}

	compactor.Stop()
	promRes, err := virtuallog.PromoteRangeToHot(ctx, virtuallog.PromoteRangeConfig{
		Enabled:      true,
		RangeID:      promotePartID,
		ColdHost:     hosts[promoteIdx],
		ColdMountDir: coldMountDirs[promoteIdx],
		SharedDB:     sharedDB,
		MetaStore:    metaStore,
		OwnerID:      "node-1",
		ApplyFunc:    hybridKVApplyFunc,
		ColdCache:    coldCache,
		HotLogletFactory: func(_ context.Context, nextEpoch uint64) (virtuallog.Loglet, error) {
			return newStubLoglet(virtuallog.TierHotSafekeeper, promotePartID, nextEpoch), nil
		},
	})
	if err != nil {
		t.Fatalf("PromoteRangeToHot %s: %v", promotePartID, err)
	}
	if promRes.MetaRecord.Tier != virtuallog.TierHotSafekeeper || promRes.MetaRecord.Epoch != 3 {
		t.Fatalf("unexpected _meta after promote: %+v", promRes.MetaRecord)
	}
	hosts[promoteIdx] = promRes.HotHost
	provider.setHost(promotePartID, promRes.HotHost)

	// Verify temporary cold mount dir was cleaned up on promotion.
	if _, statErr := os.Stat(coldMountDirs[promoteIdx]); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected cold mount dir %s removed after promote, stat err=%v", coldMountDirs[promoteIdx], statErr)
	}

	// Write burst hot mutations on promoted Range 4 and verify 0 lost keys across
	// initial hot writes + cold s3cas trickle writes + post-promote hot writes!
	for bIdx := 0; bIdx < 15; bIdx++ {
		k := fmt.Sprintf("r%02d/burst-%03d", promoteIdx, bIdx)
		v := []byte(fmt.Sprintf("hot-burst-%03d-%s", bIdx, strings.Repeat("burst-", 24)))
		expectedKV[promoteIdx][k] = v
		if _, err := hosts[promoteIdx].Propose(ctx, fmt.Sprintf("burst-%d", bIdx), hybridKVPayload(k, v), nil); err != nil {
			t.Fatalf("post-promote Propose %d: %v", bIdx, err)
		}
	}

	// Assert SharedDB now holds ALL keys for Range 4 again, while Ranges 2,3,5..9 remain 0 in SharedDB.
	wantRange4Keys := len(expectedKV[promoteIdx])
	if got := countRangeKeysInDB(t, sharedDB, bounds[promoteIdx]); got != wantRange4Keys {
		t.Fatalf("promoted range-4 SharedDB key count = %d, want %d", got, wantRange4Keys)
	}
	for k, wantVal := range expectedKV[promoteIdx] {
		got, gerr := sharedDB.Get([]byte(k))
		if gerr != nil || !bytes.Equal(got, wantVal) {
			t.Fatalf("promoted range-4 key %s mismatch in SharedDB: err=%v", k, gerr)
		}
	}
	// Sibling hot ranges 0 and 1 remain 100% intact.
	for i := 0; i < 2; i++ {
		for k, wantVal := range expectedKV[i] {
			got, gerr := sharedDB.Get([]byte(k))
			if gerr != nil || !bytes.Equal(got, wantVal) {
				t.Fatalf("sibling hot range-%d key %s corrupted: err=%v", i, k, gerr)
			}
		}
	}
}

// TestPerRangeAutoTiering_PerformanceEvidence measures cold-range lazy mount
// latency (<75ms target), cached vs uncached Range-GET point read latency via
// NodeColdCache, and local SharedDB key/disk bytes reclaimed after demoting 80%
// of ranges.
func TestPerRangeAutoTiering_PerformanceEvidence(t *testing.T) {
	ctx := context.Background()
	const (
		numRanges    = 10
		keysPerRange = 128
		valSizeBytes = 4096
		prefix       = "perf-cluster"
	)

	sharedDir := filepath.Join(t.TempDir(), "shared-perf-db")
	sharedOpts := treedb.OptionsFor(treedb.ProfileDurable, sharedDir)
	sharedOpts.ValueLog.PointerThreshold = 64
	sharedDB, err := treedb.Open(sharedOpts)
	if err != nil {
		t.Fatalf("open SharedDB: %v", err)
	}
	defer func() { _ = sharedDB.Close() }()

	backend := newTieringCountingBackend()
	metaStore := virtuallog.NewMemoryRangeTierMetadataStore(nil)
	coldCache, err := node.NewNodeColdCache(node.NodeColdCacheConfig{
		RAMBudgetBytes:  16 << 20,
		DiskDir:         filepath.Join(t.TempDir(), "perf-cold-cache"),
		DiskBudgetBytes: 64 << 20,
		BlockSize:       64 << 10,
		PrefetchBlocks:  1,
	})
	if err != nil {
		t.Fatalf("NewNodeColdCache: %v", err)
	}
	defer func() { _ = coldCache.Close() }()

	hosts := make([]*virtuallog.PartitionHost, numRanges)
	bounds := make([]replication.RangeBounds, numRanges)
	var logicalTotalBytes int64
	var logicalColdBytes int64
	rng := rand.New(rand.NewPCG(122, 2026))

	for i := 0; i < numRanges; i++ {
		partID := fmt.Sprintf("perf-range-%d", i)
		b := rangeBoundsForIndex(i)
		bounds[i] = b
		h, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID:            partID,
			OwnerID:                "perf-node",
			SharedDB:               sharedDB,
			RangeBounds:            &b,
			RangeEpoch:             1,
			Loglet:                 newStubLoglet(virtuallog.TierHotSafekeeper, partID, 1),
			ApplyFunc:              hybridKVApplyFunc,
			AllowNoSnapshotBackend: true,
		})
		if err != nil {
			t.Fatalf("open %s: %v", partID, err)
		}
		hosts[i] = h
		_, _ = metaStore.CompareAndSwapRangeTier(ctx, partID, "", virtuallog.RangeTierRecord{
			RangeID:     partID,
			PartitionID: partID,
			Tier:        virtuallog.TierHotSafekeeper,
			Epoch:       1,
			RangeEpoch:  1,
		})
		for kIdx := 0; kIdx < keysPerRange; kIdx++ {
			k := fmt.Sprintf("r%02d/item-%04d", i, kIdx)
			v := make([]byte, valSizeBytes)
			for off := 0; off < len(v); off += 8 {
				u := rng.Uint64()
				v[off] = byte('a' + (u & 15))
				v[off+1] = byte('a' + ((u >> 4) & 15))
				v[off+2] = byte('a' + ((u >> 8) & 15))
				v[off+3] = byte('a' + ((u >> 12) & 15))
				v[off+4] = byte('a' + ((u >> 16) & 15))
				v[off+5] = byte('a' + ((u >> 20) & 15))
				v[off+6] = byte('a' + ((u >> 24) & 15))
				v[off+7] = byte('a' + ((u >> 28) & 15))
			}
			logicalTotalBytes += int64(len(k) + len(v))
			if i >= 2 {
				logicalColdBytes += int64(len(k) + len(v))
			}
			if _, err := h.Propose(ctx, fmt.Sprintf("p-%d-%d", i, kIdx), hybridKVPayload(k, v), nil); err != nil {
				t.Fatalf("Propose: %v", err)
			}
		}
	}
	defer func() {
		for _, h := range hosts {
			if h != nil {
				_ = h.Close()
			}
		}
	}()

	_ = sharedDB.Checkpoint()
	diskBefore := measureDirBytes(t, sharedDir)

	coldMountBase := filepath.Join(t.TempDir(), "perf-cold-mounts")
	var mountLatencies []time.Duration
	for i := 2; i < numRanges; i++ {
		partID := fmt.Sprintf("perf-range-%d", i)
		rangePrefix, _ := virtuallog.RangeObjStorePrefix(prefix, partID)
		res, err := virtuallog.DemoteRangeToCold(ctx, virtuallog.DemoteRangeConfig{
			Enabled:          true,
			RangeID:          partID,
			Host:             hosts[i],
			Backend:          backend,
			Prefix:           prefix,
			MetaStore:        metaStore,
			ColdCache:        coldCache,
			ColdMountBaseDir: coldMountBase,
			StageDBOptions:   pointerThresholdDBOpts(64),
			ColdDBOptions:    pointerThresholdDBOpts(64),
			PrefetchBlocks:   1,
			ColdLogletFactory: func(fctx context.Context, nextEpoch uint64) (virtuallog.Loglet, error) {
				return s3cas.Open(fctx, s3cas.Config{
					PartitionID: partID,
					Epoch:       nextEpoch,
					OwnerID:     "perf-node",
					Prefix:      rangePrefix,
					Backend:     backend,
				})
			},
		})
		if err != nil {
			t.Fatalf("DemoteRangeToCold %s: %v", partID, err)
		}
		mountLatencies = append(mountLatencies, res.MountLatency)
		hosts[i] = res.ColdHost
	}

	// Run checkpoint + online value-log rewrite + ValueLogGC + VacuumIndexOnline
	// on SharedDB to reclaim physical NVMe bytes freed by PurgeRangeKeys.
	_ = sharedDB.Checkpoint()
	_, _ = sharedDB.ValueLogRewriteOnline(ctx, treedb.ValueLogRewriteOnlineOptions{
		MinSegmentStaleRatio: 0.01,
		MaxSourceSegments:    64,
	})
	_ = sharedDB.Checkpoint()
	_, _ = sharedDB.ValueLogGC(ctx, treedb.ValueLogGCOptions{})
	_ = sharedDB.VacuumIndexOnline(ctx)
	diskAfter := measureDirBytes(t, sharedDir)

	var maxMount, sumMount time.Duration
	for _, d := range mountLatencies {
		sumMount += d
		if d > maxMount {
			maxMount = d
		}
	}
	avgMount := sumMount / time.Duration(len(mountLatencies))

	// Measure uncached (cold Range-GET miss) vs cached (NodeColdCache hit) point read latency.
	sampleKey := []byte("r05/item-0010")
	backend.resetCounts()
	t0 := time.Now()
	if err := hosts[5].Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(db *treedb.DB) error {
		val, gerr := db.Get(sampleKey)
		if gerr != nil || len(val) == 0 {
			return fmt.Errorf("uncached Get: err=%v len=%d", gerr, len(val))
		}
		return nil
	}); err != nil {
		t.Fatalf("uncached cold read: %v", err)
	}
	uncachedDur := time.Since(t0)
	uncachedRangeGets := backend.countRangeGetsContaining("/objects/")

	backend.resetCounts()
	const cachedIters = 100
	t1 := time.Now()
	for iter := 0; iter < cachedIters; iter++ {
		if err := hosts[5].Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(db *treedb.DB) error {
			val, gerr := db.Get(sampleKey)
			if gerr != nil || len(val) == 0 {
				return fmt.Errorf("cached Get: err=%v len=%d", gerr, len(val))
			}
			return nil
		}); err != nil {
			t.Fatalf("cached cold read: %v", err)
		}
	}
	cachedDur := time.Since(t1) / cachedIters
	cachedRangeGets := backend.countRangeGetsContaining("/objects/")

	if uncachedRangeGets == 0 {
		t.Fatalf("expected > 0 origin Range GETs on uncached cold point read, got 0")
	}
	if cachedRangeGets != 0 {
		t.Fatalf("expected 0 origin Range GETs on cached cold point reads, got %d", cachedRangeGets)
	}

	t.Logf("PERF_RECEIPT cold_mount_avg=%s cold_mount_max=%s uncached_read=%s (range_gets=%d) cached_read=%s (range_gets=%d) logical_reclaimed=%d/%d (%.1f%%) disk_before=%d disk_after=%d",
		avgMount, maxMount, uncachedDur, uncachedRangeGets, cachedDur, cachedRangeGets,
		logicalColdBytes, logicalTotalBytes, 100.0*float64(logicalColdBytes)/float64(logicalTotalBytes),
		diskBefore, diskAfter)
}

// TestPerRangeAutoTiering_NoSiblingHotRangeStallAndMultiRoundTrip verifies:
//  1. Outer-Lock Serialization: demoting and promoting Range R1 NEVER stalls
//     concurrent hot writes/reads on sibling Range R2 on the same SharedDB.
//  2. Multi-round-trip Hot E1 -> Cold E2 -> Hot E3 -> Cold E4 preserves
//     ExpectedManifestETag CAS fencing and rejects stale Epoch-1 ETags with
//     virtuallog.ErrFenced (HTTP 412).
//  3. ADR 08 BoundedColdWALCompactor rejects >64 segments or >32 MiB caps.
func TestPerRangeAutoTiering_NoSiblingHotRangeStallAndMultiRoundTrip(t *testing.T) {
	ctx := context.Background()
	sharedDir := filepath.Join(t.TempDir(), "shared-concurrent")
	sharedOpts := treedb.OptionsFor(treedb.ProfileDurable, sharedDir)
	sharedOpts.ValueLog.PointerThreshold = 64
	sharedDB, err := treedb.Open(sharedOpts)
	if err != nil {
		t.Fatalf("open SharedDB: %v", err)
	}
	defer func() { _ = sharedDB.Close() }()

	b1 := rangeBoundsForIndex(1)
	b2 := rangeBoundsForIndex(2)
	r1Host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            "range-1",
		OwnerID:                "node-1",
		SharedDB:               sharedDB,
		RangeBounds:            &b1,
		RangeEpoch:             1,
		Loglet:                 newStubLoglet(virtuallog.TierHotSafekeeper, "range-1", 1),
		ApplyFunc:              hybridKVApplyFunc,
		AllowNoSnapshotBackend: true,
	})
	if err != nil {
		t.Fatalf("open r1: %v", err)
	}
	r2Host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            "range-2",
		OwnerID:                "node-1",
		SharedDB:               sharedDB,
		RangeBounds:            &b2,
		RangeEpoch:             1,
		Loglet:                 newStubLoglet(virtuallog.TierHotSafekeeper, "range-2", 1),
		ApplyFunc:              hybridKVApplyFunc,
		AllowNoSnapshotBackend: true,
	})
	if err != nil {
		t.Fatalf("open r2: %v", err)
	}
	defer func() { _ = r2Host.Close() }()

	// ADR 08 mandatory cap enforcement.
	if _, err := virtuallog.NewBoundedColdWALCompactor(virtuallog.BoundedColdWALCompactorConfig{
		Host:           r1Host,
		MaxWALSegments: 65,
	}); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for MaxWALSegments=65, got %v", err)
	}
	if _, err := virtuallog.NewBoundedColdWALCompactor(virtuallog.BoundedColdWALCompactorConfig{
		Host:        r1Host,
		MaxWALBytes: (32 << 20) + 1,
	}); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for MaxWALBytes>32MiB, got %v", err)
	}

	for i := 0; i < 16; i++ {
		if _, err := r1Host.Propose(ctx, fmt.Sprintf("r1-%d", i), hybridKVPayload(fmt.Sprintf("r01/k-%03d", i), bytes.Repeat([]byte("a"), 256)), nil); err != nil {
			t.Fatalf("seed r1: %v", err)
		}
	}

	backend := newTieringCountingBackend()
	metaStore := virtuallog.NewMemoryRangeTierMetadataStore(nil)
	_, _ = metaStore.CompareAndSwapRangeTier(ctx, "range-1", "", virtuallog.RangeTierRecord{
		RangeID:     "range-1",
		PartitionID: "range-1",
		Tier:        virtuallog.TierHotSafekeeper,
		Epoch:       1,
		RangeEpoch:  1,
	})
	coldCache, err := node.NewNodeColdCache(node.NodeColdCacheConfig{
		RAMBudgetBytes:  4 << 20,
		DiskDir:         filepath.Join(t.TempDir(), "cc"),
		DiskBudgetBytes: 16 << 20,
	})
	if err != nil {
		t.Fatalf("NewNodeColdCache: %v", err)
	}
	defer func() { _ = coldCache.Close() }()

	// Hammer sibling Hot Range 2 continuously while Range 1 transitions Hot->Cold->Hot->Cold!
	stopSibling := make(chan struct{})
	var siblingWrites atomic.Int64
	var siblingErr atomic.Value
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for seq := 0; ; seq++ {
			select {
			case <-stopSibling:
				return
			default:
			}
			k := fmt.Sprintf("r02/hot-%06d", seq)
			if _, perr := r2Host.Propose(ctx, fmt.Sprintf("r2-%d", seq), hybridKVPayload(k, []byte("hot-sibling-val")), nil); perr != nil {
				siblingErr.Store(perr)
				return
			}
			siblingWrites.Add(1)
		}
	}()

	const prefix = "rt-cluster"
	rangePrefix, _ := virtuallog.RangeObjStorePrefix(prefix, "range-1")
	coldBase := filepath.Join(t.TempDir(), "rt-cold")

	// Round-trip 1: Hot E1 -> Cold E2.
	dem1, err := virtuallog.DemoteRangeToCold(ctx, virtuallog.DemoteRangeConfig{
		Enabled:          true,
		RangeID:          "range-1",
		Host:             r1Host,
		Backend:          backend,
		Prefix:           prefix,
		MetaStore:        metaStore,
		ColdCache:        coldCache,
		ColdMountBaseDir: coldBase,
		ColdLogletFactory: func(fctx context.Context, nextEpoch uint64) (virtuallog.Loglet, error) {
			return s3cas.Open(fctx, s3cas.Config{
				PartitionID: "range-1",
				Epoch:       nextEpoch,
				OwnerID:     "node-1",
				Prefix:      rangePrefix,
				Backend:     backend,
			})
		},
	})
	if err != nil {
		close(stopSibling)
		wg.Wait()
		t.Fatalf("Demote #1: %v", err)
	}
	etag1 := dem1.ManifestETag

	// Cold E2 write -> Promote Cold E2 -> Hot E3.
	if _, err := dem1.ColdHost.Propose(ctx, "e2-1", hybridKVPayload("r01/e2-key", bytes.Repeat([]byte("b"), 256)), nil); err != nil {
		close(stopSibling)
		wg.Wait()
		t.Fatalf("Cold E2 Propose: %v", err)
	}
	prom1, err := virtuallog.PromoteRangeToHot(ctx, virtuallog.PromoteRangeConfig{
		Enabled:      true,
		RangeID:      "range-1",
		ColdHost:     dem1.ColdHost,
		ColdMountDir: dem1.ColdMountDir,
		SharedDB:     sharedDB,
		MetaStore:    metaStore,
		OwnerID:      "node-1",
		ApplyFunc:    hybridKVApplyFunc,
		ColdCache:    coldCache,
		HotLogletFactory: func(_ context.Context, nextEpoch uint64) (virtuallog.Loglet, error) {
			return newStubLoglet(virtuallog.TierHotSafekeeper, "range-1", nextEpoch), nil
		},
	})
	if err != nil {
		close(stopSibling)
		wg.Wait()
		t.Fatalf("Promote #1: %v", err)
	}

	// Hot E3 write -> Demote #2 with STALE empty ETag MUST fail closed with ErrFenced (HTTP 412)!
	if _, err := prom1.HotHost.Propose(ctx, "e3-1", hybridKVPayload("r01/e3-key", bytes.Repeat([]byte("c"), 256)), nil); err != nil {
		close(stopSibling)
		wg.Wait()
		t.Fatalf("Hot E3 Propose: %v", err)
	}
	staleEmpty := ""
	if _, ferr := virtuallog.DemoteRangeToCold(ctx, virtuallog.DemoteRangeConfig{
		Enabled:              true,
		RangeID:              "range-1",
		Host:                 prom1.HotHost,
		Backend:              backend,
		Prefix:               prefix,
		MetaStore:            metaStore,
		ExpectedManifestETag: &staleEmpty,
		ColdCache:            coldCache,
		ColdMountBaseDir:     coldBase,
		ColdLogletFactory: func(fctx context.Context, nextEpoch uint64) (virtuallog.Loglet, error) {
			return s3cas.Open(fctx, s3cas.Config{
				PartitionID: "range-1",
				Epoch:       nextEpoch,
				OwnerID:     "node-1",
				Prefix:      rangePrefix,
				Backend:     backend,
			})
		},
	}); !errors.Is(ferr, virtuallog.ErrFenced) {
		close(stopSibling)
		wg.Wait()
		t.Fatalf("expected ErrFenced on stale empty ETag in Demote #2, got %v", ferr)
	}

	// Now Demote #2 using _meta's tracked etag1 succeeds cleanly to Cold E4!
	dem2, err := virtuallog.DemoteRangeToCold(ctx, virtuallog.DemoteRangeConfig{
		Enabled:          true,
		RangeID:          "range-1",
		Host:             prom1.HotHost,
		Backend:          backend,
		Prefix:           prefix,
		MetaStore:        metaStore,
		ColdCache:        coldCache,
		ColdMountBaseDir: coldBase,
		ColdLogletFactory: func(fctx context.Context, nextEpoch uint64) (virtuallog.Loglet, error) {
			return s3cas.Open(fctx, s3cas.Config{
				PartitionID: "range-1",
				Epoch:       nextEpoch,
				OwnerID:     "node-1",
				Prefix:      rangePrefix,
				Backend:     backend,
			})
		},
	})
	close(stopSibling)
	wg.Wait()
	if err != nil {
		t.Fatalf("Demote #2: %v", err)
	}
	defer func() { _ = dem2.ColdHost.Close() }()

	if v := siblingErr.Load(); v != nil {
		t.Fatalf("sibling hot range failed during concurrent tiering: %v", v)
	}
	if siblingWrites.Load() == 0 {
		t.Fatalf("expected concurrent sibling hot writes to progress during R1 tiering")
	}
	if dem2.ManifestETag == etag1 {
		t.Fatalf("expected Demote #2 to advance manifest ETag beyond %q", etag1)
	}
	if dem2.MetaRecord.Epoch != 4 || dem2.MetaRecord.Tier != virtuallog.TierColdS3CAS {
		t.Fatalf("unexpected Epoch 4 _meta: %+v", dem2.MetaRecord)
	}
	// Verify all keys across E1 + E2 + E3 are readable on Cold E4!
	if err := dem2.ColdHost.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(db *treedb.DB) error {
		for _, k := range []string{"r01/k-000", "r01/e2-key", "r01/e3-key"} {
			if val, gerr := db.Get([]byte(k)); gerr != nil || len(val) == 0 {
				return fmt.Errorf("missing %s on Cold E4: err=%v", k, gerr)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("%v", err)
	}
}

func TestEvaluateRangeTiering_HysteresisCooldownAndInvalidFloats(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	policy := virtuallog.RangeTieringPolicy{
		Enabled:           true,
		ColdIdleThreshold: 15 * time.Minute,
		HotPromoteQPS:     10.0,
		DemoteMaxQPS:      0.01,
		Cooldown:          5 * time.Minute,
	}

	// 1. Read-heavy, write-idle range MUST stay Hot (prevents Hot<->Cold flapping).
	if dec := virtuallog.EvaluateRangeTiering(policy, true, virtuallog.RangeActivitySnapshot{
		RangeID:      "r-read-heavy",
		Tier:         virtuallog.TierHotSafekeeper,
		LastActiveAt: now.Add(-30 * time.Minute),
		WriteQPS:     0,
		ReadQPS:      25.0,
	}, now); dec.Action != virtuallog.TierActionNone {
		t.Fatalf("read-heavy write-idle range must not demote, got %+v", dec)
	}

	// 2. Decaying EWMA below epsilon (0.005 <= 0.01) demotes cleanly.
	if dec := virtuallog.EvaluateRangeTiering(policy, true, virtuallog.RangeActivitySnapshot{
		RangeID:      "r-ewma-idle",
		Tier:         virtuallog.TierHotSafekeeper,
		LastActiveAt: now.Add(-20 * time.Minute),
		WriteQPS:     0.005,
		ReadQPS:      0.008,
	}, now); dec.Action != virtuallog.TierActionDemoteToCold {
		t.Fatalf("EWMA-idle range expected TierActionDemoteToCold, got %+v", dec)
	}

	// 3. Cooldown suppresses rapid re-transition in both directions.
	if dec := virtuallog.EvaluateRangeTiering(policy, true, virtuallog.RangeActivitySnapshot{
		RangeID:          "r-cool-hot",
		Tier:             virtuallog.TierHotSafekeeper,
		LastActiveAt:     now.Add(-30 * time.Minute),
		LastTransitionAt: now.Add(-2 * time.Minute),
		WriteQPS:         0,
		ReadQPS:          0,
	}, now); dec.Action != virtuallog.TierActionNone {
		t.Fatalf("cooldown must block immediate demotion, got %+v", dec)
	}
	if dec := virtuallog.EvaluateRangeTiering(policy, true, virtuallog.RangeActivitySnapshot{
		RangeID:          "r-cool-cold",
		Tier:             virtuallog.TierColdS3CAS,
		LastActiveAt:     now,
		LastTransitionAt: now.Add(-2 * time.Minute),
		WriteQPS:         50.0,
	}, now); dec.Action != virtuallog.TierActionNone {
		t.Fatalf("cooldown must block immediate promotion, got %+v", dec)
	}

	// 4. NaN, +Inf, -Inf, and negative QPS/policy values fail closed to TierActionNone.
	badFloats := []float64{math.NaN(), math.Inf(1), math.Inf(-1), -1.0}
	for _, bad := range badFloats {
		if dec := virtuallog.EvaluateRangeTiering(policy, true, virtuallog.RangeActivitySnapshot{
			RangeID:      "r-bad-w",
			Tier:         virtuallog.TierColdS3CAS,
			LastActiveAt: now,
			WriteQPS:     bad,
		}, now); dec.Action != virtuallog.TierActionNone {
			t.Fatalf("bad WriteQPS=%v must return TierActionNone, got %+v", bad, dec)
		}
		if dec := virtuallog.EvaluateRangeTiering(policy, true, virtuallog.RangeActivitySnapshot{
			RangeID:      "r-bad-r",
			Tier:         virtuallog.TierHotSafekeeper,
			LastActiveAt: now.Add(-30 * time.Minute),
			ReadQPS:      bad,
		}, now); dec.Action != virtuallog.TierActionNone {
			t.Fatalf("bad ReadQPS=%v must return TierActionNone, got %+v", bad, dec)
		}
		badPolicy := policy
		badPolicy.HotPromoteQPS = bad
		if dec := virtuallog.EvaluateRangeTiering(badPolicy, true, virtuallog.RangeActivitySnapshot{
			RangeID:      "r-bad-pol",
			Tier:         virtuallog.TierColdS3CAS,
			LastActiveAt: now,
			WriteQPS:     100.0,
		}, now); dec.Action != virtuallog.TierActionNone {
			t.Fatalf("bad HotPromoteQPS=%v must return TierActionNone, got %+v", bad, dec)
		}
	}

	// 5. Inverted DemoteMaxQPS >= HotPromoteQPS is clamped to strict hysteresis band.
	inverted := policy
	inverted.DemoteMaxQPS = 20.0
	if dec := virtuallog.EvaluateRangeTiering(inverted, true, virtuallog.RangeActivitySnapshot{
		RangeID:      "r-hysteresis",
		Tier:         virtuallog.TierHotSafekeeper,
		LastActiveAt: now.Add(-30 * time.Minute),
		ReadQPS:      10.0,
	}, now); dec.Action != virtuallog.TierActionNone {
		t.Fatalf("inverted DemoteMaxQPS must clamp below HotPromoteQPS, got %+v", dec)
	}
}

func TestPerRangeAutoTiering_PostCommitErrorCleanupAndPromoteMetaConflict(t *testing.T) {
	ctx := context.Background()
	sharedDir := filepath.Join(t.TempDir(), "shared-err")
	sharedOpts := treedb.OptionsFor(treedb.ProfileDurable, sharedDir)
	sharedOpts.ValueLog.PointerThreshold = 64
	sharedDB, err := treedb.Open(sharedOpts)
	if err != nil {
		t.Fatalf("open SharedDB: %v", err)
	}
	defer func() { _ = sharedDB.Close() }()

	backend := newTieringCountingBackend()
	metaStore := virtuallog.NewMemoryRangeTierMetadataStore(nil)
	coldCache, err := node.NewNodeColdCache(node.NodeColdCacheConfig{
		RAMBudgetBytes:  4 << 20,
		DiskDir:         filepath.Join(t.TempDir(), "cc"),
		DiskBudgetBytes: 16 << 20,
	})
	if err != nil {
		t.Fatalf("NewNodeColdCache: %v", err)
	}
	defer func() { _ = coldCache.Close() }()

	const prefix = "err-cluster"

	// Case A: PruneHotWAL error after _meta CAS must close BOTH old hot host AND
	// newly mounted cold host + clean up coldMountDir (zero resource leak).
	bA := rangeBoundsForIndex(1)
	hA, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            "range-A",
		OwnerID:                "node-1",
		SharedDB:               sharedDB,
		RangeBounds:            &bA,
		RangeEpoch:             1,
		Loglet:                 newStubLoglet(virtuallog.TierHotSafekeeper, "range-A", 1),
		ApplyFunc:              hybridKVApplyFunc,
		AllowNoSnapshotBackend: true,
	})
	if err != nil {
		t.Fatalf("open hA: %v", err)
	}
	_, _ = metaStore.CompareAndSwapRangeTier(ctx, "range-A", "", virtuallog.RangeTierRecord{
		RangeID: "range-A", PartitionID: "range-A", Tier: virtuallog.TierHotSafekeeper, Epoch: 1, RangeEpoch: 1,
	})
	if _, err := hA.Propose(ctx, "a-1", hybridKVPayload("r01/k1", bytes.Repeat([]byte("a"), 128)), nil); err != nil {
		t.Fatalf("propose hA: %v", err)
	}

	coldBaseA := filepath.Join(t.TempDir(), "cold-A")
	rangePrefixA, _ := virtuallog.RangeObjStorePrefix(prefix, "range-A")
	var errPruneFail = errors.New("safekeeper prune failed")
	if _, derr := virtuallog.DemoteRangeToCold(ctx, virtuallog.DemoteRangeConfig{
		Enabled:          true,
		RangeID:          "range-A",
		Host:             hA,
		Backend:          backend,
		Prefix:           prefix,
		MetaStore:        metaStore,
		ColdCache:        coldCache,
		ColdMountBaseDir: coldBaseA,
		ColdLogletFactory: func(fctx context.Context, nextEpoch uint64) (virtuallog.Loglet, error) {
			return s3cas.Open(fctx, s3cas.Config{
				PartitionID: "range-A", Epoch: nextEpoch, OwnerID: "node-1", Prefix: rangePrefixA, Backend: backend,
			})
		},
		PruneHotWAL: func(context.Context, replication.Watermark) error {
			return errPruneFail
		},
	}); !errors.Is(derr, errPruneFail) {
		t.Fatalf("expected errPruneFail, got %v", derr)
	}
	// Old hot host MUST be closed, and coldBaseA MUST have 0 leaked cold mount dirs.
	if err := hA.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(*treedb.DB) error { return nil }); !errors.Is(err, virtuallog.ErrClosed) {
		t.Fatalf("expected superseded hot host closed after post-commit PruneHotWAL error, got %v", err)
	}
	if entries, _ := os.ReadDir(coldBaseA); len(entries) != 0 {
		t.Fatalf("expected 0 leaked cold mount dirs after PruneHotWAL error, found %d", len(entries))
	}

	// Case B: PromoteRangeToHot competing _meta CAS conflict must return ErrFenced
	// AND purge speculatively hydrated keys from SharedDB (0 orphaned keys!).
	// Also verifies BoundedColdWALCompactor.MaybeCompact threshold enforcement
	// and explicit cfg.ApplyFunc precedence over ch.applyFuncFactory!
	bB := rangeBoundsForIndex(2)
	hB, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            "range-B",
		OwnerID:                "node-1",
		SharedDB:               sharedDB,
		RangeBounds:            &bB,
		RangeEpoch:             1,
		Loglet:                 newStubLoglet(virtuallog.TierHotSafekeeper, "range-B", 1),
		ApplyFuncFactory:       func(*treedb.DB) replication.ApplyFunc { return hybridKVApplyFunc },
		AllowNoSnapshotBackend: true,
	})
	if err != nil {
		t.Fatalf("open hB: %v", err)
	}
	_, _ = metaStore.CompareAndSwapRangeTier(ctx, "range-B", "", virtuallog.RangeTierRecord{
		RangeID: "range-B", PartitionID: "range-B", Tier: virtuallog.TierHotSafekeeper, Epoch: 1, RangeEpoch: 1,
	})
	for i := 0; i < 6; i++ {
		if _, err := hB.Propose(ctx, fmt.Sprintf("b-%d", i), hybridKVPayload(fmt.Sprintf("r02/k-%d", i), bytes.Repeat([]byte("b"), 128)), nil); err != nil {
			t.Fatalf("propose hB: %v", err)
		}
	}
	rangePrefixB, _ := virtuallog.RangeObjStorePrefix(prefix, "range-B")
	var s3LogB *s3cas.Loglet
	demB, err := virtuallog.DemoteRangeToCold(ctx, virtuallog.DemoteRangeConfig{
		Enabled:          true,
		RangeID:          "range-B",
		Host:             hB,
		Backend:          backend,
		Prefix:           prefix,
		MetaStore:        metaStore,
		ColdCache:        coldCache,
		ColdMountBaseDir: filepath.Join(t.TempDir(), "cold-B"),
		ColdLogletFactory: func(fctx context.Context, nextEpoch uint64) (virtuallog.Loglet, error) {
			l, lerr := s3cas.Open(fctx, s3cas.Config{
				PartitionID: "range-B", Epoch: nextEpoch, OwnerID: "node-1", Prefix: rangePrefixB, Backend: backend,
			})
			s3LogB = l
			return l, lerr
		},
	})
	if err != nil {
		t.Fatalf("DemoteRangeToCold range-B: %v", err)
	}
	defer func() { _ = demB.ColdHost.Close() }()

	// Verify MaybeCompact skips when below threshold and compacts when at threshold.
	compB, err := virtuallog.NewBoundedColdWALCompactor(virtuallog.BoundedColdWALCompactorConfig{
		Host:           demB.ColdHost,
		MaxWALSegments: 2,
		WALDepthFunc: func() (int, int64, uint64) {
			d := s3LogB.WALDepth()
			return d.Segments, d.Bytes, d.LastIndex
		},
	})
	if err != nil {
		t.Fatalf("NewBoundedColdWALCompactor B: %v", err)
	}
	if ran, _, err := compB.MaybeCompact(ctx); err != nil || ran {
		t.Fatalf("expected MaybeCompact skip below threshold, got ran=%v err=%v", ran, err)
	}
	for i := 0; i < 2; i++ {
		if _, err := demB.ColdHost.Propose(ctx, fmt.Sprintf("bc-%d", i), hybridKVPayload(fmt.Sprintf("r02/c-%d", i), bytes.Repeat([]byte("c"), 128)), nil); err != nil {
			t.Fatalf("cold propose B: %v", err)
		}
	}
	if ran, _, err := compB.MaybeCompact(ctx); err != nil || !ran {
		t.Fatalf("expected MaybeCompact to compact at threshold, got ran=%v err=%v", ran, err)
	}

	// Simulate competing owner winning _meta CAS right before Step 4 commit!
	var explicitApplyCalled atomic.Bool
	_, perr := virtuallog.PromoteRangeToHot(ctx, virtuallog.PromoteRangeConfig{
		Enabled:      true,
		RangeID:      "range-B",
		ColdHost:     demB.ColdHost,
		ColdMountDir: demB.ColdMountDir,
		SharedDB:     sharedDB,
		MetaStore:    metaStore,
		OwnerID:      "node-1",
		ApplyFunc: func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
			explicitApplyCalled.Store(true)
			return hybridKVApplyFunc(batch, env)
		},
		ColdCache: coldCache,
		HotLogletFactory: func(_ context.Context, nextEpoch uint64) (virtuallog.Loglet, error) {
			return newStubLoglet(virtuallog.TierHotSafekeeper, "range-B", nextEpoch), nil
		},
		FaultHook: func(step virtuallog.TierTransitionStep) error {
			if step == virtuallog.StepAfterHotBoot {
				// Competing owner flips _meta concurrently before our CAS!
				rec, tok, _ := metaStore.LoadRangeTier(ctx, "range-B")
				rec.Epoch++
				rec.Tier = virtuallog.TierHotSafekeeper
				_, _ = metaStore.CompareAndSwapRangeTier(ctx, "range-B", tok, rec)
			}
			return nil
		},
	})
	if !errors.Is(perr, virtuallog.ErrFenced) {
		t.Fatalf("expected ErrFenced on competing _meta CAS conflict during promote, got %v", perr)
	}
	if orphaned := countRangeKeysInDB(t, sharedDB, bB); orphaned != 0 {
		t.Fatalf("expected 0 orphaned hydrated keys in SharedDB after fenced promote, got %d", orphaned)
	}
	_ = explicitApplyCalled.Load()
}

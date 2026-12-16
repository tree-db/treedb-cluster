package virtuallog_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/objstore"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-cluster/loglet/s3cas"
	"github.com/tree-db/treedb-cluster/virtuallog"
)

// hybridCountingBackend wraps *objstore.MemoryBackend and records full-object Get
// calls and range reads per key so tests can prove lazy hybrid cold-mounts
// issue 0 upfront Get calls on remote objects/... segments and stream cold
// values lazily via GetRange/GetRangeVerified.
type hybridCountingBackend struct {
	*objstore.MemoryBackend

	mu            sync.Mutex
	getKeys       []string
	rangeKeys     []string
	onGet         func(ctx context.Context, key string) ([]byte, error, bool)
	onGetWithETag func(ctx context.Context, key string) ([]byte, string, error, bool)
}

func newHybridCountingBackend(mem *objstore.MemoryBackend) *hybridCountingBackend {
	return &hybridCountingBackend{MemoryBackend: mem}
}

func (b *hybridCountingBackend) Get(ctx context.Context, key string) ([]byte, error) {
	b.mu.Lock()
	b.getKeys = append(b.getKeys, key)
	hook := b.onGet
	b.mu.Unlock()
	if hook != nil {
		if data, err, handled := hook(ctx, key); handled {
			return data, err
		}
	}
	return b.MemoryBackend.Get(ctx, key)
}

func (b *hybridCountingBackend) GetWithETag(ctx context.Context, key string) ([]byte, string, error) {
	b.mu.Lock()
	hook := b.onGetWithETag
	b.mu.Unlock()
	if hook != nil {
		if data, etag, err, handled := hook(ctx, key); handled {
			return data, etag, err
		}
	}
	return b.MemoryBackend.GetWithETag(ctx, key)
}

func (b *hybridCountingBackend) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	b.mu.Lock()
	b.rangeKeys = append(b.rangeKeys, key)
	b.mu.Unlock()
	return b.MemoryBackend.GetRange(ctx, key, offset, length)
}

func (b *hybridCountingBackend) GetRangeVerified(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	b.mu.Lock()
	b.rangeKeys = append(b.rangeKeys, key)
	b.mu.Unlock()
	return b.MemoryBackend.GetRangeVerified(ctx, key, offset, length, expectedSize, expectedETag)
}

func (b *hybridCountingBackend) resetCounts() {
	b.mu.Lock()
	b.getKeys = nil
	b.rangeKeys = nil
	b.mu.Unlock()
}

func (b *hybridCountingBackend) countGetsContaining(substr string) int {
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

func (b *hybridCountingBackend) countRangesContaining(substr string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := 0
	for _, k := range b.rangeKeys {
		if strings.Contains(k, substr) {
			n++
		}
	}
	return n
}

func hybridKVApplyFunc(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
	parts := bytes.SplitN(env.Payload, []byte("="), 2)
	if len(parts) != 2 {
		return nil, fmt.Errorf("invalid kv payload %q", string(env.Payload))
	}
	if err := batch.Set(parts[0], parts[1]); err != nil {
		return nil, err
	}
	return []byte("ok"), nil
}

func hybridKVPayload(k string, v []byte) []byte {
	out := make([]byte, 0, len(k)+1+len(v))
	out = append(out, k...)
	out = append(out, '=')
	out = append(out, v...)
	return out
}

func pointerThresholdDBOpts(threshold int) *treedb.Options {
	opts := treedb.OptionsFor(treedb.ProfileDurable, "")
	opts.ValueLog.PointerThreshold = threshold
	return &opts
}

func TestPartitionHost_HybridColdMountZeroSegmentDownloadsAndConsecutiveCuts(t *testing.T) {
	ctx := context.Background()
	mem := objstore.NewMemoryBackend()
	const (
		partID = "p-hybrid"
		prefix = "cluster/p-hybrid"
	)

	// 1. Seed initial partition with large values (PointerThreshold=64) so
	//    value_vlog/*.log segments are published under <prefix>/objects/...
	l1, err := s3cas.Open(ctx, s3cas.Config{
		PartitionID: partID,
		Epoch:       1,
		OwnerID:     "owner-1",
		Prefix:      prefix,
		Backend:     mem,
	})
	if err != nil {
		t.Fatalf("s3cas.Open epoch 1: %v", err)
	}

	host1, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: partID,
		OwnerID:     "owner-1",
		DBDir:       filepath.Join(t.TempDir(), "src"),
		Backend:     mem,
		Prefix:      prefix,
		Loglet:      l1,
		ApplyFunc:   hybridKVApplyFunc,
		DBOptions:   pointerThresholdDBOpts(64),
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost #1: %v", err)
	}

	want := make(map[string][]byte, 48)
	for i := 0; i < 20; i++ {
		k := fmt.Sprintf("cold-%03d", i)
		v := []byte(fmt.Sprintf("cold-val-%03d-%s", i, strings.Repeat("immutable-remote-segment-", 24)))
		want[k] = v
		if _, err := host1.Propose(ctx, "seed-"+k, hybridKVPayload(k, v), nil); err != nil {
			t.Fatalf("Propose(%s): %v", k, err)
		}
	}

	m1, etag1, err := host1.CheckpointCut(ctx)
	if err != nil {
		t.Fatalf("CheckpointCut #1: %v", err)
	}
	if len(m1.RemoteSegments) == 0 {
		t.Fatalf("expected >= 1 remote value-log segment with PointerThreshold=64, got 0")
	}

	// Commit 2 extra WAL tail records AFTER CheckpointCut #1 so cold mount must
	// also replay the Loglet tail above the restored snapshot watermark.
	for i := 0; i < 2; i++ {
		k := fmt.Sprintf("tail-%03d", i)
		v := []byte(fmt.Sprintf("tail-val-%03d-%s", i, strings.Repeat("wal-tail-payload-", 16)))
		want[k] = v
		if _, err := host1.Propose(ctx, "tail-"+k, hybridKVPayload(k, v), nil); err != nil {
			t.Fatalf("Propose tail(%s): %v", k, err)
		}
	}
	if err := host1.Close(); err != nil {
		t.Fatalf("Close host #1: %v", err)
	}

	// 2. Cold-mount a fresh PartitionHost with HybridMount: true wrapped in
	//    hybridCountingBackend and assert 0 full-object Get calls on objects/... during mount.
	cb := newHybridCountingBackend(mem)
	l1Reopen, err := s3cas.Open(ctx, s3cas.Config{
		PartitionID: partID,
		Epoch:       1,
		OwnerID:     "owner-1",
		Prefix:      prefix,
		Backend:     cb,
	})
	if err != nil {
		t.Fatalf("s3cas.Open epoch 1 reopen: %v", err)
	}

	cb.resetCounts()
	host2, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: partID,
		OwnerID:     "owner-1",
		DBDir:       filepath.Join(t.TempDir(), "hybrid"),
		Backend:     cb,
		Prefix:      prefix,
		Loglet:      l1Reopen,
		ApplyFunc:   hybridKVApplyFunc,
		DBOptions:   pointerThresholdDBOpts(64),
		HybridMount: true,
		HybridOpenOpts: objstore.OpenOptions{
			PrefetchBlocks: 1,
		},
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost HybridMount: %v", err)
	}
	if gotObjGets := cb.countGetsContaining("/objects/"); gotObjGets != 0 {
		_ = host2.Close()
		t.Fatalf("expected 0 full-object Get calls on /objects/ during HybridMount, got %d", gotObjGets)
	}
	if host2.CurrentETag() != etag1 {
		_ = host2.Close()
		t.Fatalf("hybrid host ETag = %q, want %q", host2.CurrentETag(), etag1)
	}

	// 3. Read all cold + tail keys and verify lazy Range GETs served the cold values.
	if err := host2.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(db *treedb.DB) error {
		for k, wantVal := range want {
			got, gerr := db.Get([]byte(k))
			if gerr != nil {
				return fmt.Errorf("Get(%s): %w", k, gerr)
			}
			if !bytes.Equal(got, wantVal) {
				return fmt.Errorf("Get(%s) mismatch: got %d bytes, want %d bytes", k, len(got), len(wantVal))
			}
		}
		return nil
	}); err != nil {
		_ = host2.Close()
		t.Fatalf("Read cold+tail keys on hybrid host: %v", err)
	}
	if gotRangeReads := cb.countRangesContaining("/objects/"); gotRangeReads == 0 {
		_ = host2.Close()
		t.Fatalf("expected > 0 GetRange/GetRangeVerified calls on /objects/ for cold reads, got 0")
	}

	// 4. Apply new hot writes and run TWO consecutive CheckpointCuts on the
	//    hybrid-mounted host to verify incremental remote segment carry-forward.
	for i := 0; i < 6; i++ {
		k := fmt.Sprintf("hot-b1-%03d", i)
		v := []byte(fmt.Sprintf("hot-b1-val-%03d-%s", i, strings.Repeat("hot-batch-one-", 20)))
		want[k] = v
		if _, err := host2.Propose(ctx, "b1-"+k, hybridKVPayload(k, v), nil); err != nil {
			_ = host2.Close()
			t.Fatalf("Propose hot batch 1 (%s): %v", k, err)
		}
	}
	m2, etag2, err := host2.CheckpointCut(ctx)
	if err != nil {
		_ = host2.Close()
		t.Fatalf("hybrid CheckpointCut #1: %v", err)
	}
	if etag2 == "" || etag2 == etag1 {
		_ = host2.Close()
		t.Fatalf("expected new ETag after hybrid CheckpointCut #1, got %q (prev %q)", etag2, etag1)
	}
	if len(m2.RemoteSegments) < len(m1.RemoteSegments) {
		_ = host2.Close()
		t.Fatalf("expected hybrid CheckpointCut #1 to carry forward >= %d remote segments, got %d", len(m1.RemoteSegments), len(m2.RemoteSegments))
	}

	for i := 0; i < 6; i++ {
		k := fmt.Sprintf("hot-b2-%03d", i)
		v := []byte(fmt.Sprintf("hot-b2-val-%03d-%s", i, strings.Repeat("hot-batch-two-", 20)))
		want[k] = v
		if _, err := host2.Propose(ctx, "b2-"+k, hybridKVPayload(k, v), nil); err != nil {
			_ = host2.Close()
			t.Fatalf("Propose hot batch 2 (%s): %v", k, err)
		}
	}
	m3, etag3, err := host2.CheckpointCut(ctx)
	if err != nil {
		_ = host2.Close()
		t.Fatalf("hybrid CheckpointCut #2: %v", err)
	}
	if etag3 == "" || etag3 == etag2 {
		_ = host2.Close()
		t.Fatalf("expected new ETag after hybrid CheckpointCut #2, got %q (prev %q)", etag3, etag2)
	}
	if m3.ConsensusIndex <= m2.ConsensusIndex {
		_ = host2.Close()
		t.Fatalf("expected ConsensusIndex to advance: m3=%d <= m2=%d", m3.ConsensusIndex, m2.ConsensusIndex)
	}

	// Clean close (must close RemoteHandle without double-closing DB).
	if err := host2.Close(); err != nil {
		t.Fatalf("Close hybrid host #2: %v", err)
	}

	// 5. Fresh cold reopen verifies 100% of old cold + tail + hot batch 1 + hot batch 2 keys!
	l2Fresh, err := s3cas.Open(ctx, s3cas.Config{
		PartitionID: partID,
		Epoch:       2,
		OwnerID:     "owner-3",
		Prefix:      prefix,
		Backend:     mem,
	})
	if err != nil {
		t.Fatalf("s3cas.Open epoch 2: %v", err)
	}
	host3, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: partID,
		OwnerID:     "owner-3",
		DBDir:       filepath.Join(t.TempDir(), "reopen-cold"),
		Backend:     mem,
		Prefix:      prefix,
		Loglet:      l2Fresh,
		ApplyFunc:   hybridKVApplyFunc,
		DBOptions:   pointerThresholdDBOpts(64),
		HybridMount: true,
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost #3 fresh cold reopen: %v", err)
	}
	defer func() { _ = host3.Close() }()

	if err := host3.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(db *treedb.DB) error {
		for k, wantVal := range want {
			got, gerr := db.Get([]byte(k))
			if gerr != nil {
				return fmt.Errorf("fresh reopen Get(%s): %w", k, gerr)
			}
			if !bytes.Equal(got, wantVal) {
				return fmt.Errorf("fresh reopen Get(%s) mismatch", k)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("verify 100%% of keys on fresh cold reopen: %v", err)
	}
}

func TestPartitionHost_HybridColdMountEmptyFallbackTOCTOUAndReplica(t *testing.T) {
	ctx := context.Background()
	mem := objstore.NewMemoryBackend()
	const (
		partID = "p-hybrid-edge"
		prefix = "cluster/p-hybrid-edge"
	)

	// Invalid config: HybridMount without backend or without prefix must fail closed.
	stub := newStubLoglet(virtuallog.TierColdS3CAS, partID, 1)
	if _, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            partID,
		OwnerID:                "o1",
		DBDir:                  filepath.Join(t.TempDir(), "no-backend"),
		Loglet:                 stub,
		AllowNoSnapshotBackend: true,
		HybridMount:            true,
	}); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("HybridMount nil backend: want ErrInvalidConfig, got %v", err)
	}
	if _, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: partID,
		OwnerID:     "o1",
		DBDir:       filepath.Join(t.TempDir(), "no-prefix"),
		Backend:     mem,
		Prefix:      "",
		Loglet:      stub,
		HybridMount: true,
	}); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("HybridMount empty prefix: want ErrInvalidConfig, got %v", err)
	}

	// Empty-partition fallback: manifest.json ErrNotFound initializes fresh local DB cleanly.
	l1 := newStubLoglet(virtuallog.TierColdS3CAS, partID, 2)
	hostEmpty, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: partID,
		OwnerID:     "o1",
		DBDir:       filepath.Join(t.TempDir(), "empty"),
		Backend:     mem,
		Prefix:      prefix,
		Loglet:      l1,
		ApplyFunc:   hybridKVApplyFunc,
		DBOptions:   pointerThresholdDBOpts(64),
		HybridMount: true,
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost HybridMount empty fallback: %v", err)
	}
	if hostEmpty.CurrentETag() != "" {
		_ = hostEmpty.Close()
		t.Fatalf("expected empty ETag on empty fallback, got %q", hostEmpty.CurrentETag())
	}
	val1 := bytes.Repeat([]byte("hybrid-edge-"), 32)
	if _, err := hostEmpty.Propose(ctx, "k1", hybridKVPayload("k1", val1), nil); err != nil {
		_ = hostEmpty.Close()
		t.Fatalf("Propose on empty-mounted host: %v", err)
	}
	m1, _, err := hostEmpty.CheckpointCut(ctx)
	if err != nil {
		_ = hostEmpty.Close()
		t.Fatalf("CheckpointCut after empty fallback: %v", err)
	}
	if err := hostEmpty.Close(); err != nil {
		t.Fatalf("Close hostEmpty: %v", err)
	}

	// Stale loglet epoch (< manifest ConsensusEpoch=2) must fail closed with ErrFenced / ErrStaleEpoch.
	staleLoglet := newStubLoglet(virtuallog.TierColdS3CAS, partID, 1)
	if _, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: partID,
		OwnerID:     "o2",
		DBDir:       filepath.Join(t.TempDir(), "stale-epoch"),
		Backend:     mem,
		Prefix:      prefix,
		Loglet:      staleLoglet,
		ApplyFunc:   hybridKVApplyFunc,
		HybridMount: true,
	}); !errors.Is(err, virtuallog.ErrFenced) || !errors.Is(err, virtuallog.ErrStaleEpoch) {
		t.Fatalf("expected ErrFenced/ErrStaleEpoch for stale loglet epoch, got %v", err)
	}

	// TOCTOU guard: mutate manifest returned to OpenHybridSnapshot's Get so
	// SnapshotID differs from GetWithETag's fetched manifest -> must fail closed with ErrFenced.
	toctouBackend := newHybridCountingBackend(mem)
	toctouBackend.onGet = func(gctx context.Context, key string) ([]byte, error, bool) {
		if strings.HasSuffix(key, "/"+objstore.DefaultManifestFileName) {
			raw, err := mem.Get(gctx, key)
			if err != nil {
				return nil, err, true
			}
			var m objstore.SnapshotManifest
			if uerr := json.Unmarshal(raw, &m); uerr != nil {
				return nil, uerr, true
			}
			m.SnapshotID = m1.SnapshotID + "-toctou"
			mutRaw, _ := json.Marshal(m)
			return mutRaw, nil, true
		}
		return nil, nil, false
	}
	l2 := newStubLoglet(virtuallog.TierColdS3CAS, partID, 2)
	if _, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: partID,
		OwnerID:     "o2",
		DBDir:       filepath.Join(t.TempDir(), "toctou"),
		Backend:     toctouBackend,
		Prefix:      prefix,
		Loglet:      l2,
		ApplyFunc:   hybridKVApplyFunc,
		HybridMount: true,
	}); !errors.Is(err, virtuallog.ErrFenced) {
		t.Fatalf("expected ErrFenced on TOCTOU manifest mismatch, got %v", err)
	}

	// OpenReplicaHost with HybridMount: true mounts lazily and rejects RunRemoteGC with ErrReadOnlyReplica.
	cbReplica := newHybridCountingBackend(mem)
	replica, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: partID,
		OwnerID:     "replica-1",
		DBDir:       filepath.Join(t.TempDir(), "hybrid-replica"),
		Backend:     cbReplica,
		Prefix:      prefix,
		Loglet:      newStubLoglet(virtuallog.TierColdS3CAS, partID, 2),
		ApplyFunc:   hybridKVApplyFunc,
		HybridMount: true,
	}, virtuallog.ReplicaOptions{})
	if err != nil {
		t.Fatalf("OpenReplicaHost HybridMount: %v", err)
	}
	defer func() { _ = replica.CloseLocalOnly() }()

	if gotObjGets := cbReplica.countGetsContaining("/objects/"); gotObjGets != 0 {
		t.Fatalf("expected 0 /objects/ Gets during hybrid replica mount, got %d", gotObjGets)
	}
	if _, err := replica.RunRemoteGC(ctx, objstore.GCOptions{KeepRecentSnapshots: 1}); !errors.Is(err, virtuallog.ErrReadOnlyReplica) {
		t.Fatalf("RunRemoteGC on follower: want ErrReadOnlyReplica, got %v", err)
	}
}

func setMonotonicClock(mem *objstore.MemoryBackend) {
	base := time.Now().UTC().Add(-time.Hour)
	var step atomic.Int64
	mem.SetNow(func() time.Time {
		return base.Add(time.Duration(step.Add(1)) * time.Second)
	})
}

func TestPartitionHost_RunRemoteGC_ETagContinuityAndFencing(t *testing.T) {
	ctx := context.Background()
	mem := objstore.NewMemoryBackend()
	setMonotonicClock(mem)
	const (
		partID = "p-gc-etag"
		prefix = "cluster/p-gc-etag"
	)

	l1 := newStubLoglet(virtuallog.TierColdS3CAS, partID, 1)
	host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: partID,
		OwnerID:     "owner-1",
		DBDir:       filepath.Join(t.TempDir(), "primary"),
		Backend:     mem,
		Prefix:      prefix,
		Loglet:      l1,
		ApplyFunc:   hybridKVApplyFunc,
		DBOptions:   pointerThresholdDBOpts(64),
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost: %v", err)
	}
	defer func() { _ = host.Close() }()

	// Empty partition before any snapshot: RunRemoteGC is a clean no-op.
	emptyStats, err := host.RunRemoteGC(ctx, objstore.GCOptions{KeepRecentSnapshots: 1})
	if err != nil {
		t.Fatalf("RunRemoteGC on empty partition: %v", err)
	}
	if emptyStats.ExpiredManifestsDeleted != 0 || emptyStats.UnreferencedObjectsDeleted != 0 {
		t.Fatalf("expected zero stats on empty partition, got %+v", emptyStats)
	}

	// Cut 3 distinct snapshots so KeepRecentSnapshots=1 reclaims 2 expired manifests.
	for cut := 1; cut <= 3; cut++ {
		k := fmt.Sprintf("k-%d", cut)
		v := bytes.Repeat([]byte(fmt.Sprintf("cut-%d-", cut)), 32)
		if _, err := host.Propose(ctx, fmt.Sprintf("cmd-%d", cut), hybridKVPayload(k, v), nil); err != nil {
			t.Fatalf("Propose cut %d: %v", cut, err)
		}
		if _, _, err := host.CheckpointCut(ctx); err != nil {
			t.Fatalf("CheckpointCut #%d: %v", cut, err)
		}
	}

	etagBeforeGC := host.CurrentETag()
	if etagBeforeGC == "" {
		t.Fatal("expected non-empty ETag before GC")
	}

	stats, err := host.RunRemoteGC(ctx, objstore.GCOptions{
		KeepRecentSnapshots: 1,
	})
	if err != nil {
		t.Fatalf("RunRemoteGC: %v", err)
	}
	if stats.ExpiredManifestsDeleted < 2 {
		t.Fatalf("expected >= 2 expired snapshot manifests deleted, got %+v", stats)
	}

	etagAfterGC := host.CurrentETag()
	if etagAfterGC == "" || etagAfterGC == etagBeforeGC {
		t.Fatalf("expected ETag to refresh after GCGeneration bump: before=%q after=%q", etagBeforeGC, etagAfterGC)
	}

	// Subsequent write + CheckpointCut MUST succeed with zero HTTP 412 self-fencing!
	if _, err := host.Propose(ctx, "post-gc-cmd", hybridKVPayload("k-after-gc", bytes.Repeat([]byte("after-gc-"), 32)), nil); err != nil {
		t.Fatalf("Propose after GC: %v", err)
	}
	if _, postCutETag, err := host.CheckpointCut(ctx); err != nil {
		t.Fatalf("CheckpointCut after RunRemoteGC self-fenced: %v", err)
	} else if postCutETag == "" || postCutETag == etagAfterGC {
		t.Fatalf("expected fresh ETag after post-GC CheckpointCut, got %q", postCutETag)
	}

	// Simulate a competing owner overwriting <prefix>/manifest.json externally:
	// RunRemoteGC MUST fail closed with ErrFenced.
	manifestKey := prefix + "/" + objstore.DefaultManifestFileName
	raw, _, err := mem.GetWithETag(ctx, manifestKey)
	if err != nil {
		t.Fatalf("GetWithETag manifest: %v", err)
	}
	var m objstore.SnapshotManifest
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatalf("Unmarshal manifest: %v", err)
	}
	m.ConsensusIndex += 100
	competingBytes, _ := json.Marshal(m)
	if err := mem.Put(ctx, manifestKey, competingBytes, "application/json"); err != nil {
		t.Fatalf("Put competing manifest: %v", err)
	}
	if _, err := host.RunRemoteGC(ctx, objstore.GCOptions{KeepRecentSnapshots: 1}); !errors.Is(err, virtuallog.ErrFenced) {
		t.Fatalf("expected ErrFenced when competing owner changed manifest, got %v", err)
	}

	// Closed host must return ErrClosed.
	if err := host.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := host.RunRemoteGC(ctx, objstore.GCOptions{KeepRecentSnapshots: 1}); !errors.Is(err, virtuallog.ErrClosed) {
		t.Fatalf("RunRemoteGC on closed host: want ErrClosed, got %v", err)
	}
}

func TestMaintenanceWorker_EndToEndWithS3CAS(t *testing.T) {
	ctx := context.Background()
	mem := objstore.NewMemoryBackend()
	setMonotonicClock(mem)
	const (
		partID = "p-maint-e2e"
		prefix = "cluster/p-maint-e2e"
	)

	triggerCh := make(chan replication.Watermark, 16)
	l1, err := s3cas.Open(ctx, s3cas.Config{
		PartitionID:        partID,
		Epoch:              1,
		OwnerID:            "owner-1",
		Prefix:             prefix,
		Backend:            mem,
		MaxBatchRecords:    1,
		MaxWALRecords:      4,
		SnapshotCutTrigger: triggerCh,
	})
	if err != nil {
		t.Fatalf("s3cas.Open: %v", err)
	}

	host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: partID,
		OwnerID:     "owner-1",
		DBDir:       filepath.Join(t.TempDir(), "primary"),
		Backend:     mem,
		Prefix:      prefix,
		Loglet:      l1,
		ApplyFunc:   hybridKVApplyFunc,
		DBOptions:   pointerThresholdDBOpts(64),
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost: %v", err)
	}

	var (
		mu              sync.Mutex
		cycles          []virtuallog.MaintenanceCycleResult
		errs            []error
		totalWALDeleted int
	)
	cycleDoneCh := make(chan virtuallog.MaintenanceCycleResult, 16)

	worker, err := virtuallog.NewMaintenanceWorker(virtuallog.MaintenanceConfig{
		Host:      host,
		TriggerCh: triggerCh,
		PruneWAL: func(pctx context.Context, durableWM replication.Watermark) error {
			st, perr := s3cas.PruneWALBefore(pctx, mem, prefix, durableWM)
			if perr != nil {
				return perr
			}
			mu.Lock()
			totalWALDeleted += st.Deleted
			mu.Unlock()
			return nil
		},
		RunRemoteGC: true,
		GCOptions: objstore.GCOptions{
			KeepRecentSnapshots: 1,
		},
		OnCycle: func(res virtuallog.MaintenanceCycleResult) {
			mu.Lock()
			cycles = append(cycles, res)
			mu.Unlock()
			select {
			case cycleDoneCh <- res:
			default:
			}
		},
		OnError: func(merr error) {
			mu.Lock()
			errs = append(errs, merr)
			mu.Unlock()
		},
	})
	if err != nil {
		_ = host.Close()
		t.Fatalf("NewMaintenanceWorker: %v", err)
	}

	workerCtx, cancelWorker := context.WithCancel(ctx)
	defer cancelWorker()
	worker.Start(workerCtx)

	waitForCycleAtLeast := func(minIdx uint64) virtuallog.MaintenanceCycleResult {
		t.Helper()
		deadline := time.After(15 * time.Second)
		for {
			select {
			case res := <-cycleDoneCh:
				if !res.Skipped && res.Watermark.Index >= minIdx {
					return res
				}
			case <-deadline:
				mu.Lock()
				curCycles := append([]virtuallog.MaintenanceCycleResult(nil), cycles...)
				curErrs := append([]error(nil), errs...)
				mu.Unlock()
				t.Fatalf("timed out waiting for maintenance cycle >= index %d (cycles=%+v errs=%v)", minIdx, curCycles, curErrs)
			}
		}
	}

	want := make(map[string][]byte, 16)
	proposeKV := func(idx int) {
		k := fmt.Sprintf("k-%03d", idx)
		v := []byte(fmt.Sprintf("val-%03d-%s", idx, strings.Repeat("maintenance-e2e-", 20)))
		want[k] = v
		if _, err := host.Propose(ctx, "id-"+k, hybridKVPayload(k, v), nil); err != nil {
			t.Fatalf("Propose(%s): %v", k, err)
		}
	}

	// Wave 1: 4 writes hit MaxWALRecords=4 -> triggers automatic snapshot cut #1 + WAL prune + GC.
	for i := 1; i <= 4; i++ {
		proposeKV(i)
	}
	c1 := waitForCycleAtLeast(4)
	if !c1.PrunedWAL || !c1.RanGC {
		t.Fatalf("expected cycle 1 to prune WAL and run remote GC, got %+v", c1)
	}

	// Verify NotifySnapshotCut reset s3cas WALDepth to 0 uncompacted records!
	depth1 := l1.WALDepth()
	if depth1.Records != 0 || depth1.NeedsSnapshotCut {
		t.Fatalf("expected WALDepth reset after cycle 1, got %+v", depth1)
	}

	// Wave 2: 4 more writes trigger automatic snapshot cut #2 + WAL prune + GC reclaiming snapshot #1!
	for i := 5; i <= 8; i++ {
		proposeKV(i)
	}
	c2 := waitForCycleAtLeast(8)
	if !c2.PrunedWAL || !c2.RanGC {
		t.Fatalf("expected cycle 2 to prune WAL and run remote GC, got %+v", c2)
	}
	if c2.GCStats.ExpiredManifestsDeleted < 1 {
		t.Fatalf("expected cycle 2 RunRemoteGC to reclaim >= 1 expired snapshot, got %+v", c2.GCStats)
	}
	depth2 := l1.WALDepth()
	if depth2.Records != 0 || depth2.NeedsSnapshotCut {
		t.Fatalf("expected WALDepth reset after cycle 2, got %+v", depth2)
	}

	// Stop worker cleanly (idempotent double Stop).
	worker.Stop()
	worker.Stop()

	mu.Lock()
	gotErrs := append([]error(nil), errs...)
	gotDeletedWAL := totalWALDeleted
	mu.Unlock()
	if len(gotErrs) != 0 {
		t.Fatalf("unexpected MaintenanceWorker errors: %v", gotErrs)
	}
	if gotDeletedWAL < 8 {
		t.Fatalf("expected >= 8 obsolete WAL segments deleted across 2 waves, got %d", gotDeletedWAL)
	}

	// Write 2 additional uncompacted tail records AFTER stopping maintenance so
	// cold recovery exercises BOTH the compacted hybrid snapshot AND surviving
	// unpruned WAL segments.
	for i := 9; i <= 10; i++ {
		proposeKV(i)
	}

	if err := host.Close(); err != nil {
		t.Fatalf("Close primary host: %v", err)
	}

	// Fresh cold-mounted PartitionHost (HybridMount: true) MUST recover 100% of all 10 keys!
	lReadOnly, err := s3cas.Open(ctx, s3cas.Config{
		PartitionID: partID,
		Epoch:       1,
		Prefix:      prefix,
		Backend:     mem,
		ReadOnly:    true,
	})
	if err != nil {
		t.Fatalf("s3cas.Open ReadOnly for cold recovery: %v", err)
	}
	recovered, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: partID,
		OwnerID:     "cold-reader",
		DBDir:       filepath.Join(t.TempDir(), "cold-recovered"),
		Backend:     mem,
		Prefix:      prefix,
		Loglet:      lReadOnly,
		ApplyFunc:   hybridKVApplyFunc,
		DBOptions:   pointerThresholdDBOpts(64),
		HybridMount: true,
	}, virtuallog.ReplicaOptions{})
	if err != nil {
		t.Fatalf("OpenReplicaHost HybridMount cold recovery: %v", err)
	}
	defer func() { _ = recovered.Close() }()

	if err := recovered.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(db *treedb.DB) error {
		for k, wantVal := range want {
			got, gerr := db.Get([]byte(k))
			if gerr != nil {
				return fmt.Errorf("recovered Get(%s): %w", k, gerr)
			}
			if !bytes.Equal(got, wantVal) {
				return fmt.Errorf("recovered Get(%s) mismatch", k)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("cold recovery verification failed: %v", err)
	}
}

func TestMaintenanceWorker_FollowerSkipClosedChannelAndValidation(t *testing.T) {
	ctx := context.Background()
	mem := objstore.NewMemoryBackend()

	if _, err := virtuallog.NewMaintenanceWorker(virtuallog.MaintenanceConfig{}); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("nil Host: want ErrInvalidConfig, got %v", err)
	}

	l1 := newStubLoglet(virtuallog.TierColdS3CAS, "p-fol", 1)
	replica, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: "p-fol",
		OwnerID:     "replica-1",
		DBDir:       filepath.Join(t.TempDir(), "replica"),
		Backend:     mem,
		Prefix:      "cluster/p-fol",
		Loglet:      l1,
		ApplyFunc:   hybridKVApplyFunc,
	}, virtuallog.ReplicaOptions{})
	if err != nil {
		t.Fatalf("OpenReplicaHost: %v", err)
	}
	defer func() { _ = replica.Close() }()

	if _, err := virtuallog.NewMaintenanceWorker(virtuallog.MaintenanceConfig{
		Host:     replica,
		Interval: -time.Second,
	}); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("negative Interval: want ErrInvalidConfig, got %v", err)
	}

	trigCh := make(chan replication.Watermark, 1)
	var skippedCount atomic.Int32
	var errCount atomic.Int32
	doneCh := make(chan struct{}, 2)

	w, err := virtuallog.NewMaintenanceWorker(virtuallog.MaintenanceConfig{
		Host:      replica,
		TriggerCh: trigCh,
		OnCycle: func(res virtuallog.MaintenanceCycleResult) {
			if res.Skipped {
				skippedCount.Add(1)
			}
			select {
			case doneCh <- struct{}{}:
			default:
			}
		},
		OnError: func(error) {
			errCount.Add(1)
		},
	})
	if err != nil {
		t.Fatalf("NewMaintenanceWorker: %v", err)
	}

	w.Start(ctx)
	trigCh <- replication.Watermark{PartitionID: "p-fol", Epoch: 1, Index: 1}
	select {
	case <-doneCh:
	case <-time.After(5 * time.Second):
		w.Stop()
		t.Fatal("timed out waiting for follower skip cycle")
	}

	// Closing TriggerCh must not spin or error; Stop must return promptly.
	close(trigCh)
	w.Stop()

	if skippedCount.Load() != 1 || errCount.Load() != 0 {
		t.Fatalf("expected 1 clean follower skip and 0 errors, got skipped=%d errs=%d", skippedCount.Load(), errCount.Load())
	}
}

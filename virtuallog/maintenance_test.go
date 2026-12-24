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

	"github.com/tree-db/treedb-distributed/loglet/s3cas"
	"github.com/tree-db/treedb-distributed/virtuallog"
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
	onDelete      func(ctx context.Context, key string) (error, bool)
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

func (b *hybridCountingBackend) Delete(ctx context.Context, key string) error {
	b.mu.Lock()
	hook := b.onDelete
	b.mu.Unlock()
	if hook != nil {
		if err, handled := hook(ctx, key); handled {
			return err
		}
	}
	return b.MemoryBackend.Delete(ctx, key)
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

func TestReplica_SnapshotCatchUpWhenWALPruned(t *testing.T) {
	for _, hybrid := range []bool{false, true} {
		name := "full-restore"
		if hybrid {
			name = "hybrid-mount"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			mem := objstore.NewMemoryBackend()
			setMonotonicClock(mem)
			partID := "p-catchup-" + name
			prefix := "cluster/" + partID

			lPrimary, err := s3cas.Open(ctx, s3cas.Config{
				PartitionID:     partID,
				Epoch:           1,
				OwnerID:         "primary-1",
				Prefix:          prefix,
				Backend:         mem,
				MaxBatchRecords: 1,
			})
			if err != nil {
				t.Fatalf("s3cas.Open primary: %v", err)
			}
			primary, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
				PartitionID: partID,
				OwnerID:     "primary-1",
				DBDir:       filepath.Join(t.TempDir(), "primary"),
				Backend:     mem,
				Prefix:      prefix,
				Loglet:      lPrimary,
				ApplyFunc:   hybridKVApplyFunc,
				DBOptions:   pointerThresholdDBOpts(64),
			})
			if err != nil {
				t.Fatalf("OpenPartitionHost primary: %v", err)
			}
			defer func() { _ = primary.Close() }()

			want := make(map[string][]byte, 26)
			writeKey := func(i int) {
				k := fmt.Sprintf("k-%03d", i)
				v := []byte(fmt.Sprintf("val-%03d-%s", i, strings.Repeat("pruned-wal-catchup-", 12)))
				want[k] = v
				if _, err := primary.Propose(ctx, "cmd-"+k, hybridKVPayload(k, v), nil); err != nil {
					t.Fatalf("Propose(%s): %v", k, err)
				}
			}

			// Primary writes keys 1..5 and cuts an initial snapshot so the hybrid
			// subtest starts with an active RemoteHandle before catching up later.
			for i := 1; i <= 5; i++ {
				writeKey(i)
			}
			if _, _, err := primary.CheckpointCut(ctx); err != nil {
				t.Fatalf("CheckpointCut at 5: %v", err)
			}

			// Follower mounts and catches up only through index 5.
			lFollower, err := s3cas.Open(ctx, s3cas.Config{
				PartitionID: partID,
				Epoch:       1,
				Prefix:      prefix,
				Backend:     mem,
				ReadOnly:    true,
			})
			if err != nil {
				t.Fatalf("s3cas.Open follower: %v", err)
			}
			follower, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
				PartitionID: partID,
				OwnerID:     "follower-1",
				DBDir:       filepath.Join(t.TempDir(), "follower"),
				Backend:     mem,
				Prefix:      prefix,
				Loglet:      lFollower,
				ApplyFunc:   hybridKVApplyFunc,
				DBOptions:   pointerThresholdDBOpts(64),
				HybridMount: hybrid,
			}, virtuallog.ReplicaOptions{})
			if err != nil {
				t.Fatalf("OpenReplicaHost follower: %v", err)
			}
			defer func() { _ = follower.Close() }()

			fWM, err := follower.Watermark()
			if err != nil || fWM.Index != 5 {
				t.Fatalf("initial follower watermark = %+v, err=%v (want index 5)", fWM, err)
			}

			// Primary writes keys 6..20, cuts snapshot at 20, and prunes WAL <= 20.
			for i := 6; i <= 20; i++ {
				writeKey(i)
			}
			m20, _, err := primary.CheckpointCut(ctx)
			if err != nil {
				t.Fatalf("CheckpointCut at 20: %v", err)
			}
			pruneStats, err := s3cas.PruneWALBefore(ctx, mem, prefix, replication.Watermark{
				PartitionID: partID,
				Epoch:       m20.ConsensusEpoch,
				Index:       m20.ConsensusIndex,
			})
			if err != nil {
				t.Fatalf("PruneWALBefore: %v", err)
			}
			if pruneStats.Deleted < 20 {
				t.Fatalf("expected >= 20 WAL segments pruned, got %+v", pruneStats)
			}

			// Confirm direct ReadRange at index 6 now returns ErrWALPruned.
			if _, rerr := lFollower.ReadRange(ctx, 6, 10); !errors.Is(rerr, virtuallog.ErrWALPruned) || !errors.Is(rerr, objstore.ErrNotFound) {
				t.Fatalf("expected ReadRange(6) to wrap ErrWALPruned + ErrNotFound, got %v", rerr)
			}

			// Primary writes keys 21..25 (surviving in WAL above pruned snapshot).
			for i := 21; i <= 25; i++ {
				writeKey(i)
			}

			// Lagging follower performs ReadLinearizable: must automatically catch up
			// from the remote snapshot at 20, drain WAL 21..25, and see all 25 keys!
			if err := follower.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}, func(db *treedb.DB) error {
				for k, wantVal := range want {
					got, gerr := db.Get([]byte(k))
					if gerr != nil {
						return fmt.Errorf("follower Get(%s): %w", k, gerr)
					}
					if !bytes.Equal(got, wantVal) {
						return fmt.Errorf("follower Get(%s) mismatch", k)
					}
				}
				return nil
			}); err != nil {
				t.Fatalf("follower ReadLinearizable after WAL prune failed: %v", err)
			}

			// Subsequent write + SyncOnce continues cleanly with zero stall.
			writeKey(26)
			wm26, err := follower.SyncOnce(ctx)
			if err != nil || wm26.Index != 26 {
				t.Fatalf("follower SyncOnce after catch-up: wm=%+v err=%v (want index 26)", wm26, err)
			}
			if err := follower.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(db *treedb.DB) error {
				got, gerr := db.Get([]byte("k-026"))
				if gerr != nil {
					return gerr
				}
				if !bytes.Equal(got, want["k-026"]) {
					return fmt.Errorf("k-026 mismatch")
				}
				return nil
			}); err != nil {
				t.Fatalf("verify k-026 on follower: %v", err)
			}
		})
	}
}

func TestMaintenanceWorker_ReplicaSafeWatermarkClamping(t *testing.T) {
	ctx := context.Background()
	mem := objstore.NewMemoryBackend()
	setMonotonicClock(mem)
	const (
		partID = "p-clamp"
		prefix = "cluster/p-clamp"
	)

	l1, err := s3cas.Open(ctx, s3cas.Config{
		PartitionID:     partID,
		Epoch:           1,
		OwnerID:         "primary-1",
		Prefix:          prefix,
		Backend:         mem,
		MaxBatchRecords: 1,
	})
	if err != nil {
		t.Fatalf("s3cas.Open: %v", err)
	}
	host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: partID,
		OwnerID:     "primary-1",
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

	for i := 1; i <= 6; i++ {
		k := fmt.Sprintf("k-%d", i)
		if _, err := host.Propose(ctx, "id-"+k, hybridKVPayload(k, []byte("val-"+k)), nil); err != nil {
			t.Fatalf("Propose(%s): %v", k, err)
		}
	}

	// Case 1: Zero ReplicaSafeWatermark skips WAL pruning while still cutting snapshot.
	wZero, err := virtuallog.NewMaintenanceWorker(virtuallog.MaintenanceConfig{
		Host: host,
		ReplicaSafeWatermark: func(context.Context) (replication.Watermark, error) {
			return replication.Watermark{}, nil
		},
		PruneWAL: func(context.Context, replication.Watermark) error {
			return errors.New("PruneWAL must not be called when ReplicaSafeWatermark has Epoch==0")
		},
	})
	if err != nil {
		t.Fatalf("NewMaintenanceWorker zero: %v", err)
	}
	resZero, err := wZero.RunOnce(ctx)
	if err != nil {
		t.Fatalf("RunOnce zero replica WM: %v", err)
	}
	if resZero.PrunedWAL || resZero.Watermark.Index != 6 {
		t.Fatalf("unexpected zero-clamp result: %+v", resZero)
	}

	// Case 2: Replica at index 3 clamps prune watermark from 6 down to 3.
	var lastPrunedWM replication.Watermark
	wClamp, err := virtuallog.NewMaintenanceWorker(virtuallog.MaintenanceConfig{
		Host: host,
		ReplicaSafeWatermark: func(context.Context) (replication.Watermark, error) {
			return replication.Watermark{PartitionID: partID, Epoch: 1, Index: 3}, nil
		},
		PruneWAL: func(pctx context.Context, wm replication.Watermark) error {
			lastPrunedWM = wm
			_, perr := s3cas.PruneWALBefore(pctx, mem, prefix, wm)
			return perr
		},
	})
	if err != nil {
		t.Fatalf("NewMaintenanceWorker clamp: %v", err)
	}
	resClamp, err := wClamp.RunOnce(ctx)
	if err != nil {
		t.Fatalf("RunOnce clamped: %v", err)
	}
	if !resClamp.PrunedWAL || resClamp.PrunedWatermark.Index != 3 || lastPrunedWM.Index != 3 {
		t.Fatalf("expected pruned watermark clamped to 3, got res=%+v last=%+v", resClamp, lastPrunedWM)
	}

	// Verify WAL segments 4..6 are still readable for a lagging follower at index 3!
	ro, err := s3cas.Open(ctx, s3cas.Config{
		PartitionID: partID,
		Epoch:       1,
		Prefix:      prefix,
		Backend:     mem,
		ReadOnly:    true,
	})
	if err != nil {
		t.Fatalf("s3cas.Open ReadOnly: %v", err)
	}
	defer func() { _ = ro.Close() }()

	recs, err := ro.ReadRange(ctx, 4, 0)
	if err != nil {
		t.Fatalf("ReadRange(4) after clamped prune: %v", err)
	}
	if len(recs) != 3 || recs[0].Watermark.Index != 4 || recs[2].Watermark.Index != 6 {
		t.Fatalf("expected records 4..6 retained, got %d records", len(recs))
	}
}

func TestPartitionHost_RunRemoteGC_InterruptedAndTransientRefreshRecovery(t *testing.T) {
	ctx := context.Background()

	t.Run("canceled-context-after-gc-mutation", func(t *testing.T) {
		mem := objstore.NewMemoryBackend()
		setMonotonicClock(mem)
		cb := newHybridCountingBackend(mem)
		const (
			partID = "p-gc-cancel"
			prefix = "cluster/p-gc-cancel"
		)

		l1 := newStubLoglet(virtuallog.TierColdS3CAS, partID, 1)
		host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID: partID,
			OwnerID:     "owner-1",
			DBDir:       filepath.Join(t.TempDir(), "primary"),
			Backend:     cb,
			Prefix:      prefix,
			Loglet:      l1,
			ApplyFunc:   hybridKVApplyFunc,
			DBOptions:   pointerThresholdDBOpts(64),
		})
		if err != nil {
			t.Fatalf("OpenPartitionHost: %v", err)
		}
		defer func() { _ = host.Close() }()

		for cut := 1; cut <= 3; cut++ {
			k := fmt.Sprintf("k-%d", cut)
			if _, err := host.Propose(ctx, "c-"+k, hybridKVPayload(k, bytes.Repeat([]byte("v"), 128)), nil); err != nil {
				t.Fatalf("Propose %d: %v", cut, err)
			}
			if _, _, err := host.CheckpointCut(ctx); err != nil {
				t.Fatalf("CheckpointCut %d: %v", cut, err)
			}
		}

		etagBefore := host.CurrentETag()
		gcCtx, cancelGC := context.WithCancel(ctx)
		cb.mu.Lock()
		cb.onDelete = func(context.Context, string) (error, bool) {
			cancelGC()
			return context.Canceled, true
		}
		cb.mu.Unlock()

		_, gcErr := host.RunRemoteGC(gcCtx, objstore.GCOptions{KeepRecentSnapshots: 1})
		if !errors.Is(gcErr, context.Canceled) {
			t.Fatalf("expected context.Canceled from interrupted GC, got %v", gcErr)
		}
		cb.mu.Lock()
		cb.onDelete = nil
		cb.mu.Unlock()

		// Even though gcCtx was canceled after GC bumped GCGeneration, the bounded
		// non-canceled cleanup refresh must have recovered the new ETag!
		if host.CurrentETag() == etagBefore {
			t.Fatalf("expected CurrentETag to refresh after interrupted GC (still %q)", etagBefore)
		}
		if _, err := host.Propose(ctx, "post-cancel", hybridKVPayload("k-post", bytes.Repeat([]byte("p"), 128)), nil); err != nil {
			t.Fatalf("Propose after canceled GC: %v", err)
		}
		if _, _, err := host.CheckpointCut(ctx); err != nil {
			t.Fatalf("CheckpointCut after canceled GC self-fenced: %v", err)
		}
	})

	t.Run("transient-post-gc-refresh-failure-reconciles-and-competing-owner-fences", func(t *testing.T) {
		mem := objstore.NewMemoryBackend()
		setMonotonicClock(mem)
		cb := newHybridCountingBackend(mem)
		const (
			partID = "p-gc-transient"
			prefix = "cluster/p-gc-transient"
		)

		l1 := newStubLoglet(virtuallog.TierColdS3CAS, partID, 1)
		host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID: partID,
			OwnerID:     "owner-1",
			DBDir:       filepath.Join(t.TempDir(), "primary"),
			Backend:     cb,
			Prefix:      prefix,
			Loglet:      l1,
			ApplyFunc:   hybridKVApplyFunc,
			DBOptions:   pointerThresholdDBOpts(64),
		})
		if err != nil {
			t.Fatalf("OpenPartitionHost: %v", err)
		}
		defer func() { _ = host.Close() }()

		for cut := 1; cut <= 3; cut++ {
			k := fmt.Sprintf("k-%d", cut)
			if _, err := host.Propose(ctx, "c-"+k, hybridKVPayload(k, bytes.Repeat([]byte("t"), 128)), nil); err != nil {
				t.Fatalf("Propose %d: %v", cut, err)
			}
			if _, _, err := host.CheckpointCut(ctx); err != nil {
				t.Fatalf("CheckpointCut %d: %v", cut, err)
			}
		}

		// Fail the 3rd GetWithETag on manifest.json (1=pre-GC, 2=inside GarbageCollectRemote, 3=post-GC refresh).
		errTransient := errors.New("transient post-GC 503")
		var manifestGets atomic.Int32
		injectThirdGetFailure := func() {
			manifestGets.Store(0)
			cb.mu.Lock()
			cb.onGetWithETag = func(gctx context.Context, key string) ([]byte, string, error, bool) {
				if strings.HasSuffix(key, "/"+objstore.DefaultManifestFileName) {
					if manifestGets.Add(1) == 3 {
						return nil, "", errTransient, true
					}
				}
				return nil, "", nil, false
			}
			cb.mu.Unlock()
		}

		injectThirdGetFailure()
		if _, err := host.RunRemoteGC(ctx, objstore.GCOptions{KeepRecentSnapshots: 1}); !errors.Is(err, errTransient) {
			t.Fatalf("expected transient error on post-GC refresh, got %v", err)
		}
		cb.mu.Lock()
		cb.onGetWithETag = nil
		cb.mu.Unlock()

		// Next CheckpointCut must reconcile pendingGCRefresh cleanly with zero 412!
		if _, err := host.Propose(ctx, "after-transient", hybridKVPayload("k-4", bytes.Repeat([]byte("q"), 128)), nil); err != nil {
			t.Fatalf("Propose after transient refresh failure: %v", err)
		}
		if _, _, err := host.CheckpointCut(ctx); err != nil {
			t.Fatalf("CheckpointCut failed to reconcile pending GC refresh: %v", err)
		}

		// Trigger a second transient post-GC refresh failure, then retry RunRemoteGC directly.
		injectThirdGetFailure()
		if _, err := host.RunRemoteGC(ctx, objstore.GCOptions{KeepRecentSnapshots: 1}); !errors.Is(err, errTransient) {
			t.Fatalf("expected second transient error on post-GC refresh, got %v", err)
		}
		cb.mu.Lock()
		cb.onGetWithETag = nil
		cb.mu.Unlock()
		if _, err := host.RunRemoteGC(ctx, objstore.GCOptions{KeepRecentSnapshots: 1}); err != nil {
			t.Fatalf("RunRemoteGC retry failed to reconcile pending GC refresh: %v", err)
		}

		// Trigger a third transient post-GC refresh failure, then simulate a competing
		// owner publishing a different snapshot while pendingGCRefresh is true:
		// BOTH CheckpointCut and RunRemoteGC MUST fail closed with ErrFenced!
		injectThirdGetFailure()
		if _, err := host.RunRemoteGC(ctx, objstore.GCOptions{KeepRecentSnapshots: 1}); !errors.Is(err, errTransient) {
			t.Fatalf("expected third transient error on post-GC refresh, got %v", err)
		}
		cb.mu.Lock()
		cb.onGetWithETag = nil
		cb.mu.Unlock()

		manifestKey := prefix + "/" + objstore.DefaultManifestFileName
		raw, _, err := mem.GetWithETag(ctx, manifestKey)
		if err != nil {
			t.Fatalf("GetWithETag: %v", err)
		}
		var m objstore.SnapshotManifest
		if err := json.Unmarshal(raw, &m); err != nil {
			t.Fatalf("Unmarshal: %v", err)
		}
		m.SnapshotID += "-competing"
		m.ConsensusIndex += 50
		compBytes, _ := json.Marshal(m)
		if err := mem.Put(ctx, manifestKey, compBytes, "application/json"); err != nil {
			t.Fatalf("Put competing manifest: %v", err)
		}

		if _, _, err := host.CheckpointCut(ctx); !errors.Is(err, virtuallog.ErrFenced) {
			t.Fatalf("expected ErrFenced on CheckpointCut when competing owner published during pendingGCRefresh, got %v", err)
		}
		if _, err := host.RunRemoteGC(ctx, objstore.GCOptions{KeepRecentSnapshots: 1}); !errors.Is(err, virtuallog.ErrFenced) {
			t.Fatalf("expected ErrFenced on RunRemoteGC when competing owner published during pendingGCRefresh, got %v", err)
		}
	})
}

func TestReplica_HybridCatchUpTransientReopenRollbackAndRetry(t *testing.T) {
	ctx := context.Background()
	mem := objstore.NewMemoryBackend()
	setMonotonicClock(mem)
	const (
		partID = "p-catchup-rollback"
		prefix = "cluster/p-catchup-rollback"
	)

	lPrimary, err := s3cas.Open(ctx, s3cas.Config{
		PartitionID:     partID,
		Epoch:           1,
		OwnerID:         "primary-1",
		Prefix:          prefix,
		Backend:         mem,
		MaxBatchRecords: 1,
	})
	if err != nil {
		t.Fatalf("s3cas.Open primary: %v", err)
	}
	primary, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: partID,
		OwnerID:     "primary-1",
		DBDir:       filepath.Join(t.TempDir(), "primary"),
		Backend:     mem,
		Prefix:      prefix,
		Loglet:      lPrimary,
		ApplyFunc:   hybridKVApplyFunc,
		DBOptions:   pointerThresholdDBOpts(64),
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost primary: %v", err)
	}
	defer func() { _ = primary.Close() }()

	want := make(map[string][]byte, 25)
	writeKey := func(i int) {
		k := fmt.Sprintf("k-%03d", i)
		v := []byte(fmt.Sprintf("val-%03d-%s", i, strings.Repeat("rollback-payload-", 12)))
		want[k] = v
		if _, err := primary.Propose(ctx, "cmd-"+k, hybridKVPayload(k, v), nil); err != nil {
			t.Fatalf("Propose(%s): %v", k, err)
		}
	}

	// Primary seeds keys 1..5 and cuts snapshot S1.
	for i := 1; i <= 5; i++ {
		writeKey(i)
	}
	if _, _, err := primary.CheckpointCut(ctx); err != nil {
		t.Fatalf("CheckpointCut S1: %v", err)
	}

	// Hybrid follower mounts S1 via hookable backend.
	cbFollower := newHybridCountingBackend(mem)
	lFollower, err := s3cas.Open(ctx, s3cas.Config{
		PartitionID: partID,
		Epoch:       1,
		Prefix:      prefix,
		Backend:     mem,
		ReadOnly:    true,
	})
	if err != nil {
		t.Fatalf("s3cas.Open follower: %v", err)
	}
	follower, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: partID,
		OwnerID:     "follower-1",
		DBDir:       filepath.Join(t.TempDir(), "follower"),
		Backend:     cbFollower,
		Prefix:      prefix,
		Loglet:      lFollower,
		ApplyFunc:   hybridKVApplyFunc,
		DBOptions:   pointerThresholdDBOpts(64),
		HybridMount: true,
	}, virtuallog.ReplicaOptions{})
	if err != nil {
		t.Fatalf("OpenReplicaHost hybrid follower: %v", err)
	}
	defer func() { _ = follower.Close() }()

	// Primary writes keys 6..20, cuts S2, prunes WAL <= 20, and writes keys 21..25.
	for i := 6; i <= 20; i++ {
		writeKey(i)
	}
	m20, _, err := primary.CheckpointCut(ctx)
	if err != nil {
		t.Fatalf("CheckpointCut S2: %v", err)
	}
	if _, err := s3cas.PruneWALBefore(ctx, mem, prefix, replication.Watermark{
		PartitionID: partID,
		Epoch:       m20.ConsensusEpoch,
		Index:       m20.ConsensusIndex,
	}); err != nil {
		t.Fatalf("PruneWALBefore: %v", err)
	}
	for i := 21; i <= 25; i++ {
		writeKey(i)
	}

	// Inject a transient failure on the 3rd Get of S2's versioned manifest:
	//   1 = Step A OpenHybridSnapshot (staging)
	//   2 = Step A capture versionedRawBytes
	//   3 = Step B OpenHybridSnapshot on h.dbDir after closing old S1 handle
	errTransientReopen := errors.New("transient hybrid reopen failure")
	versionedS2Suffix := "/snapshots/" + m20.SnapshotID + "/" + objstore.DefaultManifestFileName
	var s2Gets atomic.Int32
	cbFollower.mu.Lock()
	cbFollower.onGet = func(_ context.Context, key string) ([]byte, error, bool) {
		if strings.HasSuffix(key, versionedS2Suffix) {
			if s2Gets.Add(1) == 3 {
				return nil, errTransientReopen, true
			}
		}
		return nil, nil, false
	}
	cbFollower.mu.Unlock()

	if _, err := follower.SyncOnce(ctx); !errors.Is(err, errTransientReopen) {
		t.Fatalf("expected SyncOnce to return injected reopen error, got %v", err)
	}
	if s2Gets.Load() != 3 {
		t.Fatalf("expected exactly 3 versioned manifest Gets to trigger Step B failure, got %d", s2Gets.Load())
	}

	// Rollback MUST have restored a usable S1 DB (reads still succeed, NOT ErrClosed!).
	if err := follower.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(db *treedb.DB) error {
		for i := 1; i <= 5; i++ {
			k := fmt.Sprintf("k-%03d", i)
			got, gerr := db.Get([]byte(k))
			if gerr != nil {
				return fmt.Errorf("rollback Get(%s): %w", k, gerr)
			}
			if !bytes.Equal(got, want[k]) {
				return fmt.Errorf("rollback Get(%s) mismatch", k)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("follower should remain readable after transient catch-up reopen failure: %v", err)
	}

	// Clear transient fault and retry SyncOnce: must catch up to all 25 keys cleanly!
	cbFollower.mu.Lock()
	cbFollower.onGet = nil
	cbFollower.mu.Unlock()

	wm, err := follower.SyncOnce(ctx)
	if err != nil || wm.Index != 25 {
		t.Fatalf("retry SyncOnce after rollback: wm=%+v err=%v (want index 25)", wm, err)
	}
	if err := follower.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(db *treedb.DB) error {
		for k, wantVal := range want {
			got, gerr := db.Get([]byte(k))
			if gerr != nil {
				return fmt.Errorf("post-retry Get(%s): %w", k, gerr)
			}
			if !bytes.Equal(got, wantVal) {
				return fmt.Errorf("post-retry Get(%s) mismatch", k)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("verify 25 keys after catch-up retry: %v", err)
	}
}

func TestPartitionHost_HybridEmptyMountRejectsPopulatedDBDir(t *testing.T) {
	ctx := context.Background()
	mem := objstore.NewMemoryBackend()
	populatedDir := filepath.Join(t.TempDir(), "populated")

	// Seed populatedDir with an unrelated partition's local TreeDB.
	otherLoglet := newStubLoglet(virtuallog.TierColdS3CAS, "p-other", 1)
	otherHost, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            "p-other",
		OwnerID:                "owner-other",
		DBDir:                  populatedDir,
		Loglet:                 otherLoglet,
		ApplyFunc:              hybridKVApplyFunc,
		AllowNoSnapshotBackend: true,
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost other: %v", err)
	}
	if _, err := otherHost.Propose(ctx, "other-1", hybridKVPayload("secret", []byte("other-data")), nil); err != nil {
		_ = otherHost.Close()
		t.Fatalf("Propose other: %v", err)
	}
	if err := otherHost.Close(); err != nil {
		t.Fatalf("Close other: %v", err)
	}

	// Opening a fresh empty remote prefix with HybridMount: true into populatedDir
	// MUST fail closed instead of adopting unrelated local DB state!
	freshLoglet := newStubLoglet(virtuallog.TierColdS3CAS, "p-fresh", 1)
	if _, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: "p-fresh",
		OwnerID:     "owner-fresh",
		DBDir:       populatedDir,
		Backend:     mem,
		Prefix:      "cluster/p-fresh",
		Loglet:      freshLoglet,
		ApplyFunc:   hybridKVApplyFunc,
		HybridMount: true,
	}); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig when empty hybrid mount targets populated DBDir, got %v", err)
	}
}

// nonCondETagBackend exposes non-empty Stat and GetWithETag ETags without
// implementing objstore.ConditionalBackend.
type nonCondETagBackend struct {
	inner *objstore.MemoryBackend
}

func (b *nonCondETagBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return b.inner.Put(ctx, key, data, contentType)
}
func (b *nonCondETagBackend) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}
func (b *nonCondETagBackend) GetWithETag(ctx context.Context, key string) ([]byte, string, error) {
	return b.inner.GetWithETag(ctx, key)
}
func (b *nonCondETagBackend) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, offset, length)
}
func (b *nonCondETagBackend) GetRangeVerified(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return b.inner.GetRangeVerified(ctx, key, offset, length, expectedSize, expectedETag)
}
func (b *nonCondETagBackend) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return b.inner.Stat(ctx, key)
}

func TestPartitionHost_HybridConsecutiveCheckpointsOnNonConditionalBackendWithETags(t *testing.T) {
	ctx := context.Background()
	mem := objstore.NewMemoryBackend()
	nonCond := &nonCondETagBackend{inner: mem}
	if objstore.SupportsConditional(nonCond) {
		t.Fatal("nonCondETagBackend must not implement ConditionalBackend")
	}

	const (
		partID = "p-noncond-hybrid"
		prefix = "cluster/p-noncond-hybrid"
	)

	// 1. Seed initial snapshot on non-conditional backend that returns ETags.
	l1 := newStubLoglet(virtuallog.TierColdS3CAS, partID, 1)
	host1, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: partID,
		OwnerID:     "owner-1",
		DBDir:       filepath.Join(t.TempDir(), "src"),
		Backend:     nonCond,
		Prefix:      prefix,
		Loglet:      l1,
		ApplyFunc:   hybridKVApplyFunc,
		DBOptions:   pointerThresholdDBOpts(64),
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost #1: %v", err)
	}
	want := make(map[string][]byte, 12)
	for i := 0; i < 4; i++ {
		k := fmt.Sprintf("seed-%d", i)
		v := bytes.Repeat([]byte(fmt.Sprintf("seed-val-%d-", i)), 16)
		want[k] = v
		if _, err := host1.Propose(ctx, "s-"+k, hybridKVPayload(k, v), nil); err != nil {
			_ = host1.Close()
			t.Fatalf("Propose(%s): %v", k, err)
		}
	}
	if _, _, err := host1.CheckpointCut(ctx); err != nil {
		_ = host1.Close()
		t.Fatalf("CheckpointCut #1 on non-conditional backend: %v", err)
	}
	if host1.CurrentETag() != "" {
		_ = host1.Close()
		t.Fatalf("expected empty CAS expectedETag on non-conditional backend, got %q", host1.CurrentETag())
	}
	if err := host1.Close(); err != nil {
		t.Fatalf("Close host1: %v", err)
	}

	// 2. Hybrid cold-mount on nonCondETagBackend (which implements GetWithETagBackend)
	//    and run TWO consecutive hybrid CheckpointCuts with zero ErrUnsupported!
	l2 := newStubLoglet(virtuallog.TierColdS3CAS, partID, 2)
	host2, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: partID,
		OwnerID:     "owner-2",
		DBDir:       filepath.Join(t.TempDir(), "hybrid"),
		Backend:     nonCond,
		Prefix:      prefix,
		Loglet:      l2,
		ApplyFunc:   hybridKVApplyFunc,
		DBOptions:   pointerThresholdDBOpts(64),
		HybridMount: true,
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost hybrid on non-conditional backend: %v", err)
	}
	if host2.CurrentETag() != "" {
		_ = host2.Close()
		t.Fatalf("expected empty CAS expectedETag after hybrid mount on non-conditional backend, got %q", host2.CurrentETag())
	}

	for round := 1; round <= 2; round++ {
		k := fmt.Sprintf("hot-r%d", round)
		v := bytes.Repeat([]byte(fmt.Sprintf("hot-val-%d-", round)), 16)
		want[k] = v
		if _, err := host2.Propose(ctx, "h-"+k, hybridKVPayload(k, v), nil); err != nil {
			_ = host2.Close()
			t.Fatalf("Propose round %d: %v", round, err)
		}
		if _, _, err := host2.CheckpointCut(ctx); err != nil {
			_ = host2.Close()
			t.Fatalf("hybrid CheckpointCut round %d on non-conditional backend: %v", round, err)
		}
		if host2.CurrentETag() != "" {
			_ = host2.Close()
			t.Fatalf("expected empty CAS expectedETag after round %d, got %q", round, host2.CurrentETag())
		}
	}
	if err := host2.Close(); err != nil {
		t.Fatalf("Close host2: %v", err)
	}

	// 3. Reopen fresh hybrid host and verify all keys persisted cleanly.
	l3 := newStubLoglet(virtuallog.TierColdS3CAS, partID, 3)
	host3, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: partID,
		OwnerID:     "owner-3",
		DBDir:       filepath.Join(t.TempDir(), "verify"),
		Backend:     nonCond,
		Prefix:      prefix,
		Loglet:      l3,
		ApplyFunc:   hybridKVApplyFunc,
		DBOptions:   pointerThresholdDBOpts(64),
		HybridMount: true,
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost verify: %v", err)
	}
	defer func() { _ = host3.Close() }()

	if err := host3.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(db *treedb.DB) error {
		for k, wantVal := range want {
			got, gerr := db.Get([]byte(k))
			if gerr != nil {
				return fmt.Errorf("verify Get(%s): %w", k, gerr)
			}
			if !bytes.Equal(got, wantVal) {
				return fmt.Errorf("verify Get(%s) mismatch", k)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("verify keys on non-conditional backend reopen: %v", err)
	}
}

func TestReplica_PinnedSnapshotRetentionAndStaleRemountRecovery(t *testing.T) {
	ctx := context.Background()

	t.Run("pinned-via-MaintenanceWorker-ActiveSnapshotIDs", func(t *testing.T) {
		mem := objstore.NewMemoryBackend()
		setMonotonicClock(mem)
		const (
			partID = "p-pin-gc"
			prefix = "cluster/p-pin-gc"
		)

		lPrimary, err := s3cas.Open(ctx, s3cas.Config{
			PartitionID:     partID,
			Epoch:           1,
			OwnerID:         "primary-1",
			Prefix:          prefix,
			Backend:         mem,
			MaxBatchRecords: 1,
		})
		if err != nil {
			t.Fatalf("s3cas.Open primary: %v", err)
		}
		primary, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID: partID,
			OwnerID:     "primary-1",
			DBDir:       filepath.Join(t.TempDir(), "primary"),
			Backend:     mem,
			Prefix:      prefix,
			Loglet:      lPrimary,
			ApplyFunc:   hybridKVApplyFunc,
			DBOptions:   pointerThresholdDBOpts(64),
		})
		if err != nil {
			t.Fatalf("OpenPartitionHost primary: %v", err)
		}
		defer func() { _ = primary.Close() }()

		wantS1 := make(map[string][]byte, 8)
		for i := 1; i <= 8; i++ {
			k := fmt.Sprintf("s1-k-%02d", i)
			v := bytes.Repeat([]byte(fmt.Sprintf("s1-val-%02d-", i)), 24)
			wantS1[k] = v
			if _, err := primary.Propose(ctx, "c-"+k, hybridKVPayload(k, v), nil); err != nil {
				t.Fatalf("Propose(%s): %v", k, err)
			}
		}
		m1, _, err := primary.CheckpointCut(ctx)
		if err != nil {
			t.Fatalf("CheckpointCut S1: %v", err)
		}
		if len(m1.RemoteSegments) == 0 {
			t.Fatal("expected S1 to have >= 1 remote segment")
		}
		if primary.MountedSnapshotID() != m1.SnapshotID {
			t.Fatalf("primary MountedSnapshotID = %q, want %q", primary.MountedSnapshotID(), m1.SnapshotID)
		}

		// Hybrid replica mounts S1 with DisableDataCache: true so every cold read
		// hits object storage directly.
		lReplica, err := s3cas.Open(ctx, s3cas.Config{
			PartitionID: partID,
			Epoch:       1,
			Prefix:      prefix,
			Backend:     mem,
			ReadOnly:    true,
		})
		if err != nil {
			t.Fatalf("s3cas.Open replica: %v", err)
		}
		replica, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID:    partID,
			OwnerID:        "replica-1",
			DBDir:          filepath.Join(t.TempDir(), "replica"),
			Backend:        mem,
			Prefix:         prefix,
			Loglet:         lReplica,
			ApplyFunc:      hybridKVApplyFunc,
			DBOptions:      pointerThresholdDBOpts(64),
			HybridMount:    true,
			HybridOpenOpts: objstore.OpenOptions{DisableDataCache: true},
		}, virtuallog.ReplicaOptions{})
		if err != nil {
			t.Fatalf("OpenReplicaHost hybrid: %v", err)
		}
		defer func() { _ = replica.Close() }()

		if replica.MountedSnapshotID() != m1.SnapshotID {
			t.Fatalf("replica MountedSnapshotID = %q, want %q", replica.MountedSnapshotID(), m1.SnapshotID)
		}

		// Primary writes more data and cuts S2, then MaintenanceWorker runs S3 +
		// RunRemoteGC(KeepRecentSnapshots: 1) while pinning replica.MountedSnapshotID().
		for i := 9; i <= 16; i++ {
			k := fmt.Sprintf("s2-k-%02d", i)
			v := bytes.Repeat([]byte(fmt.Sprintf("s2-val-%02d-", i)), 24)
			if _, err := primary.Propose(ctx, "c-"+k, hybridKVPayload(k, v), nil); err != nil {
				t.Fatalf("Propose(%s): %v", k, err)
			}
		}
		m2, _, err := primary.CheckpointCut(ctx)
		if err != nil {
			t.Fatalf("CheckpointCut S2: %v", err)
		}
		for i := 17; i <= 20; i++ {
			k := fmt.Sprintf("s3-k-%02d", i)
			v := bytes.Repeat([]byte(fmt.Sprintf("s3-val-%02d-", i)), 24)
			if _, err := primary.Propose(ctx, "c-"+k, hybridKVPayload(k, v), nil); err != nil {
				t.Fatalf("Propose(%s): %v", k, err)
			}
		}

		// First verify ActiveSnapshotIDs failure fails closed (GC does NOT run).
		errPinQuery := errors.New("control-plane active snapshots unavailable")
		wFail, err := virtuallog.NewMaintenanceWorker(virtuallog.MaintenanceConfig{
			Host:        primary,
			RunRemoteGC: true,
			GCOptions:   objstore.GCOptions{KeepRecentSnapshots: 1},
			ActiveSnapshotIDs: func(context.Context) ([]string, error) {
				return nil, errPinQuery
			},
		})
		if err != nil {
			t.Fatalf("NewMaintenanceWorker fail: %v", err)
		}
		resFail, runErr := wFail.RunOnce(ctx)
		if !errors.Is(runErr, errPinQuery) || resFail.RanGC {
			t.Fatalf("expected ActiveSnapshotIDs error to fail closed without running GC: res=%+v err=%v", resFail, runErr)
		}

		// Now run MaintenanceWorker with ActiveSnapshotIDs returning replica.MountedSnapshotID().
		wPin, err := virtuallog.NewMaintenanceWorker(virtuallog.MaintenanceConfig{
			Host:        primary,
			RunRemoteGC: true,
			GCOptions:   objstore.GCOptions{KeepRecentSnapshots: 1},
			ActiveSnapshotIDs: func(context.Context) ([]string, error) {
				return []string{replica.MountedSnapshotID()}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewMaintenanceWorker pin: %v", err)
		}
		resPin, err := wPin.RunOnce(ctx)
		if err != nil || !resPin.RanGC {
			t.Fatalf("MaintenanceWorker pinned RunOnce: res=%+v err=%v", resPin, err)
		}
		// S2 (unpinned older snapshot) should be reclaimed while S1 (pinned!) survives!
		if _, statErr := mem.Stat(ctx, prefix+"/snapshots/"+m2.SnapshotID+"/"+objstore.DefaultManifestFileName); !errors.Is(statErr, objstore.ErrNotFound) {
			t.Fatalf("expected unpinned S2 manifest to be reclaimed by GC, statErr=%v", statErr)
		}
		if _, statErr := mem.Stat(ctx, prefix+"/snapshots/"+m1.SnapshotID+"/"+objstore.DefaultManifestFileName); statErr != nil {
			t.Fatalf("expected pinned S1 manifest to survive GC, statErr=%v", statErr)
		}

		// Uncached cold Read on the hybrid replica succeeds directly from S1 without remounting!
		if err := replica.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(db *treedb.DB) error {
			for k, wantVal := range wantS1 {
				got, gerr := db.Get([]byte(k))
				if gerr != nil {
					return fmt.Errorf("pinned S1 Get(%s): %w", k, gerr)
				}
				if !bytes.Equal(got, wantVal) {
					return fmt.Errorf("pinned S1 Get(%s) mismatch", k)
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("uncached cold Read on pinned hybrid replica failed: %v", err)
		}
		if replica.MountedSnapshotID() != m1.SnapshotID {
			t.Fatalf("expected replica to stay on pinned S1 %q, got %q", m1.SnapshotID, replica.MountedSnapshotID())
		}
	})

	t.Run("unpinned-gc-triggers-automatic-hybrid-remount-on-Read", func(t *testing.T) {
		mem := objstore.NewMemoryBackend()
		setMonotonicClock(mem)
		const (
			partID = "p-stale-remount"
			prefix = "cluster/p-stale-remount"
		)

		lPrimary, err := s3cas.Open(ctx, s3cas.Config{
			PartitionID:     partID,
			Epoch:           1,
			OwnerID:         "primary-1",
			Prefix:          prefix,
			Backend:         mem,
			MaxBatchRecords: 1,
		})
		if err != nil {
			t.Fatalf("s3cas.Open primary: %v", err)
		}
		primary, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID: partID,
			OwnerID:     "primary-1",
			DBDir:       filepath.Join(t.TempDir(), "primary"),
			Backend:     mem,
			Prefix:      prefix,
			Loglet:      lPrimary,
			ApplyFunc:   hybridKVApplyFunc,
			DBOptions:   pointerThresholdDBOpts(64),
		})
		if err != nil {
			t.Fatalf("OpenPartitionHost primary: %v", err)
		}
		defer func() { _ = primary.Close() }()

		want := make(map[string][]byte, 24)
		for i := 1; i <= 10; i++ {
			k := fmt.Sprintf("k-%02d", i)
			v := bytes.Repeat([]byte(fmt.Sprintf("v1-%02d-", i)), 24)
			want[k] = v
			if _, err := primary.Propose(ctx, "c-"+k, hybridKVPayload(k, v), nil); err != nil {
				t.Fatalf("Propose(%s): %v", k, err)
			}
		}
		m1, _, err := primary.CheckpointCut(ctx)
		if err != nil {
			t.Fatalf("CheckpointCut S1: %v", err)
		}
		if len(m1.RemoteSegments) == 0 {
			t.Fatal("expected S1 to have >= 1 remote segment")
		}

		// Hybrid replica mounts S1 with DisableDataCache: true so cold reads cannot
		// be satisfied from RAM cache once GC reclaims S1's segment object.
		lReplica, err := s3cas.Open(ctx, s3cas.Config{
			PartitionID: partID,
			Epoch:       1,
			Prefix:      prefix,
			Backend:     mem,
			ReadOnly:    true,
		})
		if err != nil {
			t.Fatalf("s3cas.Open replica: %v", err)
		}
		replica, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID:    partID,
			OwnerID:        "replica-1",
			DBDir:          filepath.Join(t.TempDir(), "replica"),
			Backend:        mem,
			Prefix:         prefix,
			Loglet:         lReplica,
			ApplyFunc:      hybridKVApplyFunc,
			DBOptions:      pointerThresholdDBOpts(64),
			HybridMount:    true,
			HybridOpenOpts: objstore.OpenOptions{DisableDataCache: true},
		}, virtuallog.ReplicaOptions{})
		if err != nil {
			t.Fatalf("OpenReplicaHost hybrid: %v", err)
		}
		defer func() { _ = replica.Close() }()

		// Primary writes 10 more large keys (growing the value-log segment to a new
		// content-addressed object), cuts S2, and runs unpinned RunRemoteGC(KeepRecentSnapshots: 1),
		// reclaiming S1 and its superseded segment object!
		for i := 11; i <= 20; i++ {
			k := fmt.Sprintf("k-%02d", i)
			v := bytes.Repeat([]byte(fmt.Sprintf("v2-%02d-", i)), 24)
			want[k] = v
			if _, err := primary.Propose(ctx, "c-"+k, hybridKVPayload(k, v), nil); err != nil {
				t.Fatalf("Propose(%s): %v", k, err)
			}
		}
		m2, _, err := primary.CheckpointCut(ctx)
		if err != nil {
			t.Fatalf("CheckpointCut S2: %v", err)
		}
		// Write 2 additional WAL tail records after S2, and have replica tail up to 22
		// BEFORE GC deletes S1 so we also exercise preserving WAL tail progress across remount!
		for i := 21; i <= 22; i++ {
			k := fmt.Sprintf("k-%02d", i)
			v := bytes.Repeat([]byte(fmt.Sprintf("v3-%02d-", i)), 24)
			want[k] = v
			if _, err := primary.Propose(ctx, "c-"+k, hybridKVPayload(k, v), nil); err != nil {
				t.Fatalf("Propose(%s): %v", k, err)
			}
		}
		if wm, err := replica.SyncOnce(ctx); err != nil || wm.Index != 22 {
			t.Fatalf("replica SyncOnce to 22: wm=%+v err=%v", wm, err)
		}

		gcStats, err := primary.RunRemoteGC(ctx, objstore.GCOptions{KeepRecentSnapshots: 1})
		if err != nil {
			t.Fatalf("RunRemoteGC unpinned: %v", err)
		}
		if gcStats.ExpiredManifestsDeleted < 1 {
			t.Fatalf("expected S1 manifest reclaimed by unpinned GC, got %+v", gcStats)
		}
		// Verify S1's old segment object was actually deleted from object storage.
		seg1Key := prefix + "/" + m1.RemoteSegments[0].ObjectKey
		if _, statErr := mem.Stat(ctx, seg1Key); !errors.Is(statErr, objstore.ErrNotFound) {
			t.Fatalf("expected S1 segment %q to be deleted by unpinned GC, statErr=%v", seg1Key, statErr)
		}

		// Now read S1 cold key k-01 AND WAL tail key k-22 on the hybrid replica:
		// Read encounters ErrRemoteSnapshotStale on S1's reclaimed segment,
		// automatically remounts S2, replays tail 21..22, and succeeds cleanly!
		if err := replica.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(db *treedb.DB) error {
			for _, k := range []string{"k-01", "k-10", "k-15", "k-22"} {
				got, gerr := db.Get([]byte(k))
				if gerr != nil {
					return fmt.Errorf("Read(%s): %w", k, gerr)
				}
				if !bytes.Equal(got, want[k]) {
					return fmt.Errorf("Read(%s) mismatch", k)
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("hybrid replica Read failed to auto-remount after S1 was reclaimed by GC: %v", err)
		}
		if replica.MountedSnapshotID() != m2.SnapshotID {
			t.Fatalf("expected replica MountedSnapshotID to advance to S2 %q after stale remount, got %q", m2.SnapshotID, replica.MountedSnapshotID())
		}
	})
}

func TestReplica_StaleHybridRemountPreservesMonotonicWatermarkUnderConcurrentReadSession(t *testing.T) {
	ctx := context.Background()
	mem := objstore.NewMemoryBackend()
	setMonotonicClock(mem)
	const (
		partID = "p-mono-remount"
		prefix = "cluster/p-mono-remount"
	)

	lPrimary, err := s3cas.Open(ctx, s3cas.Config{
		PartitionID:     partID,
		Epoch:           1,
		OwnerID:         "primary-1",
		Prefix:          prefix,
		Backend:         mem,
		MaxBatchRecords: 1,
	})
	if err != nil {
		t.Fatalf("s3cas.Open primary: %v", err)
	}
	primary, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: partID,
		OwnerID:     "primary-1",
		DBDir:       filepath.Join(t.TempDir(), "primary"),
		Backend:     mem,
		Prefix:      prefix,
		Loglet:      lPrimary,
		ApplyFunc:   hybridKVApplyFunc,
		DBOptions:   pointerThresholdDBOpts(64),
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost primary: %v", err)
	}
	defer func() { _ = primary.Close() }()

	want := make(map[string][]byte, 20)
	writeKey := func(i int) {
		k := fmt.Sprintf("k-%02d", i)
		v := bytes.Repeat([]byte(fmt.Sprintf("mono-v-%02d-", i)), 24)
		want[k] = v
		if _, err := primary.Propose(ctx, "c-"+k, hybridKVPayload(k, v), nil); err != nil {
			t.Fatalf("Propose(%s): %v", k, err)
		}
	}

	// 1. Primary writes 1..5 and cuts snapshot S1 (index 5).
	for i := 1; i <= 5; i++ {
		writeKey(i)
	}
	m1, _, err := primary.CheckpointCut(ctx)
	if err != nil {
		t.Fatalf("CheckpointCut S1: %v", err)
	}
	if len(m1.RemoteSegments) == 0 {
		t.Fatal("expected S1 to have >= 1 remote segment")
	}

	// 2. Hybrid follower mounts S1 with DisableDataCache: true.
	lReplica, err := s3cas.Open(ctx, s3cas.Config{
		PartitionID: partID,
		Epoch:       1,
		Prefix:      prefix,
		Backend:     mem,
		ReadOnly:    true,
	})
	if err != nil {
		t.Fatalf("s3cas.Open replica: %v", err)
	}
	replica, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:    partID,
		OwnerID:        "replica-1",
		DBDir:          filepath.Join(t.TempDir(), "replica"),
		Backend:        mem,
		Prefix:         prefix,
		Loglet:         lReplica,
		ApplyFunc:      hybridKVApplyFunc,
		DBOptions:      pointerThresholdDBOpts(64),
		HybridMount:    true,
		HybridOpenOpts: objstore.OpenOptions{DisableDataCache: true},
	}, virtuallog.ReplicaOptions{})
	if err != nil {
		t.Fatalf("OpenReplicaHost hybrid: %v", err)
	}
	defer func() { _ = replica.Close() }()

	// 3. Primary writes 6..10 and cuts S2 (index 10), then writes WAL tail 11..14.
	for i := 6; i <= 10; i++ {
		writeKey(i)
	}
	m2, _, err := primary.CheckpointCut(ctx)
	if err != nil {
		t.Fatalf("CheckpointCut S2: %v", err)
	}
	for i := 11; i <= 14; i++ {
		writeKey(i)
	}

	// 4. Follower tails through index 14 (strictly ahead of S2=10) while still mounted on S1.
	if wm, err := replica.SyncOnce(ctx); err != nil || wm.Index != 14 {
		t.Fatalf("replica SyncOnce to 14: wm=%+v err=%v", wm, err)
	}

	// 5. Primary runs unpinned GC reclaiming S1 and its superseded remote segment.
	gcStats, err := primary.RunRemoteGC(ctx, objstore.GCOptions{KeepRecentSnapshots: 1})
	if err != nil {
		t.Fatalf("RunRemoteGC unpinned: %v", err)
	}
	if gcStats.ExpiredManifestsDeleted < 1 {
		t.Fatalf("expected S1 reclaimed by unpinned GC, got %+v", gcStats)
	}
	seg1Key := prefix + "/" + m1.RemoteSegments[0].ObjectKey
	if _, statErr := mem.Stat(ctx, seg1Key); !errors.Is(statErr, objstore.ErrNotFound) {
		t.Fatalf("expected S1 segment %q deleted by GC, statErr=%v", seg1Key, statErr)
	}

	// 6. Launch concurrent ReadSession(Epoch=1, Index=14) readers + a concurrent
	//    writer/tailer advancing 15..18 while the stale-hybrid remount onto S2 runs.
	//    NO reader may EVER observe watermark < 14 or missing k-14!
	const readerCount = 8
	const readsPerReader = 12
	var wg sync.WaitGroup
	errCh := make(chan error, readerCount+1)

	// Concurrent writer advancing 15..18 and syncing follower to exercise the
	// bounded staged-replay retry loop when live watermark moves during staging.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 15; i <= 18; i++ {
			k := fmt.Sprintf("k-%02d", i)
			v := bytes.Repeat([]byte(fmt.Sprintf("mono-v-%02d-", i)), 24)
			if _, perr := primary.Propose(ctx, "c-"+k, hybridKVPayload(k, v), nil); perr != nil {
				errCh <- fmt.Errorf("concurrent Propose(%s): %w", k, perr)
				return
			}
			if _, serr := replica.SyncOnce(ctx); serr != nil {
				errCh <- fmt.Errorf("concurrent SyncOnce(%s): %w", k, serr)
				return
			}
		}
	}()

	for r := 0; r < readerCount; r++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for iter := 0; iter < readsPerReader; iter++ {
				err := replica.Read(ctx, virtuallog.ReadOptions{
					Consistency: virtuallog.ReadSession,
					MinEpoch:    1,
					MinIndex:    14,
				}, func(db *treedb.DB) error {
					// Must never observe a regressed watermark (< 14) even mid-remount!
					wm, werr := replica.Applier().AppliedWatermark(partID)
					if werr != nil {
						return fmt.Errorf("reader %d iter %d AppliedWatermark: %w", id, iter, werr)
					}
					if wm.Epoch < 1 || (wm.Epoch == 1 && wm.Index < 14) {
						return fmt.Errorf("reader %d iter %d observed regressed watermark %+v < (1,14)", id, iter, wm)
					}
					// Read both cold S1 key (k-01, triggering stale remount) and WAL-tail key (k-14).
					v1, gerr := db.Get([]byte("k-01"))
					if gerr != nil {
						return gerr
					}
					if !bytes.Equal(v1, want["k-01"]) {
						return fmt.Errorf("reader %d iter %d k-01 mismatch", id, iter)
					}
					v14, gerr := db.Get([]byte("k-14"))
					if gerr != nil {
						return gerr
					}
					if !bytes.Equal(v14, want["k-14"]) {
						return fmt.Errorf("reader %d iter %d k-14 missing or mismatch (got %d bytes)", id, iter, len(v14))
					}
					return nil
				})
				if err != nil {
					errCh <- fmt.Errorf("reader %d iter %d ReadSession: %w", id, iter, err)
					return
				}
			}
		}(r)
	}

	wg.Wait()
	close(errCh)
	for rerr := range errCh {
		t.Fatalf("concurrent monotonic remount failure: %v", rerr)
	}

	if replica.MountedSnapshotID() != m2.SnapshotID {
		t.Fatalf("expected replica mounted on S2 %q, got %q", m2.SnapshotID, replica.MountedSnapshotID())
	}
	finalWM, err := replica.SyncOnce(ctx)
	if err != nil || finalWM.Index != 18 {
		t.Fatalf("final SyncOnce: wm=%+v err=%v (want index 18)", finalWM, err)
	}
	if err := replica.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadSession, MinEpoch: 1, MinIndex: 18}, func(db *treedb.DB) error {
		for i := 1; i <= 18; i++ {
			k := fmt.Sprintf("k-%02d", i)
			wantVal := bytes.Repeat([]byte(fmt.Sprintf("mono-v-%02d-", i)), 24)
			got, gerr := db.Get([]byte(k))
			if gerr != nil {
				return fmt.Errorf("final Get(%s): %w", k, gerr)
			}
			if !bytes.Equal(got, wantVal) {
				return fmt.Errorf("final Get(%s) mismatch", k)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("final ReadSession(18) verification failed: %v", err)
	}
}

// S3 publishes a cut request before it replies to the triggering Append.
type cutBeforeReplyLoglet struct {
	*stubLoglet
	committed chan replication.Watermark
	release   chan struct{}
}

func (l *cutBeforeReplyLoglet) Append(ctx context.Context, env replication.CommandEnvelope) (replication.Watermark, error) {
	wm, err := l.stubLoglet.Append(ctx, env)
	if err == nil {
		l.committed <- wm
		select {
		case <-l.release:
		case <-ctx.Done():
			return replication.Watermark{}, ctx.Err()
		}
	}
	return wm, err
}

func TestMaintenanceTriggerWaitsForLocalApply(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	l := &cutBeforeReplyLoglet{newStubLoglet(virtuallog.TierColdS3CAS, "cut", 1), make(chan replication.Watermark, 1), make(chan struct{})}
	host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: "cut", OwnerID: "owner", DBDir: t.TempDir(), Backend: objstore.NewMemoryBackend(), Prefix: "cluster/cut", Loglet: l, ApplyFunc: hybridKVApplyFunc,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer host.Close()
	trigger := make(chan replication.Watermark)
	cycles := make(chan virtuallog.MaintenanceCycleResult, 1)
	errs := make(chan error, 1)
	w, err := virtuallog.NewMaintenanceWorker(virtuallog.MaintenanceConfig{
		Host: host, TriggerCh: trigger, OnCycle: func(res virtuallog.MaintenanceCycleResult) { cycles <- res }, OnError: func(err error) { errs <- err },
	})
	if err != nil {
		t.Fatal(err)
	}
	w.Start(ctx)
	defer w.Stop()
	done := make(chan error, 1)
	go func() {
		_, err := host.Propose(ctx, "write", hybridKVPayload("k", []byte("value")), nil)
		done <- err
		close(done)
	}()
	defer func() { cancel(); <-done }()
	var committed replication.Watermark
	select {
	case committed = <-l.committed:
	case err := <-done:
		t.Fatalf("proposal terminated before commit: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case trigger <- committed:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case c := <-cycles:
		t.Fatalf("premature cycle before local apply: %+v", c)
	case err := <-errs:
		t.Fatal(err)
	case <-time.After(100 * time.Millisecond):
	}
	close(l.release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	select {
	case c := <-cycles:
		if c.Skipped || c.Watermark != committed {
			t.Fatalf("cycle=%+v want %v", c, committed)
		}
	case err := <-errs:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

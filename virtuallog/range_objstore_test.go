package virtuallog_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/objstore"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/virtuallog"
)

// countingObjStoreBackend wraps objstore.MemoryBackend to count PUT/GET calls
// and bytes while implementing all conditional/list/delete/ETag interfaces.
type countingObjStoreBackend struct {
	*objstore.MemoryBackend
	putCalls        atomic.Int64
	putIfAbsent     atomic.Int64
	putIfAbsentHit  atomic.Int64
	putIfMatch      atomic.Int64
	putBytes        atomic.Int64
	getCalls        atomic.Int64
	getBytes        atomic.Int64
	mu              sync.Mutex
	uploadedObjKeys []string
}

func newCountingObjStoreBackend() *countingObjStoreBackend {
	return &countingObjStoreBackend{
		MemoryBackend: objstore.NewMemoryBackend(),
	}
}

func (b *countingObjStoreBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	b.putCalls.Add(1)
	b.putBytes.Add(int64(len(data)))
	return b.MemoryBackend.Put(ctx, key, data, contentType)
}

func (b *countingObjStoreBackend) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	b.putIfAbsent.Add(1)
	etag, err := b.MemoryBackend.PutIfAbsent(ctx, key, data, contentType)
	if err == nil {
		b.putBytes.Add(int64(len(data)))
		b.mu.Lock()
		b.uploadedObjKeys = append(b.uploadedObjKeys, key)
		b.mu.Unlock()
	} else if errors.Is(err, objstore.ErrPreconditionFailed) {
		b.putIfAbsentHit.Add(1)
	}
	return etag, err
}

func (b *countingObjStoreBackend) PutIfMatch(ctx context.Context, key string, data []byte, contentType, expectedETag string) (string, error) {
	b.putIfMatch.Add(1)
	etag, err := b.MemoryBackend.PutIfMatch(ctx, key, data, contentType, expectedETag)
	if err == nil {
		b.putBytes.Add(int64(len(data)))
	}
	return etag, err
}

func (b *countingObjStoreBackend) Get(ctx context.Context, key string) ([]byte, error) {
	b.getCalls.Add(1)
	data, err := b.MemoryBackend.Get(ctx, key)
	if err == nil {
		b.getBytes.Add(int64(len(data)))
	}
	return data, err
}

func (b *countingObjStoreBackend) GetWithETag(ctx context.Context, key string) ([]byte, string, error) {
	b.getCalls.Add(1)
	data, etag, err := b.MemoryBackend.GetWithETag(ctx, key)
	if err == nil {
		b.getBytes.Add(int64(len(data)))
	}
	return data, etag, err
}

// prunableMemLoglet is an in-memory Loglet supporting WAL pruning for testing
// snapshot catch-up + WAL tail replay.
type prunableMemLoglet struct {
	partitionID string
	epoch       uint64

	mu            sync.Mutex
	prunedThrough uint64
	records       []virtuallog.Record
	seen          map[string]replication.Watermark
}

func newPrunableMemLoglet(partID string, epoch uint64) *prunableMemLoglet {
	return &prunableMemLoglet{
		partitionID: partID,
		epoch:       epoch,
		seen:        make(map[string]replication.Watermark),
	}
}

func (l *prunableMemLoglet) Tier() virtuallog.Tier { return virtuallog.TierHotSafekeeper }
func (l *prunableMemLoglet) Epoch() uint64         { return l.epoch }
func (l *prunableMemLoglet) PartitionID() string   { return l.partitionID }
func (l *prunableMemLoglet) Close() error          { return nil }

func (l *prunableMemLoglet) Append(_ context.Context, env replication.CommandEnvelope) (replication.Watermark, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if env.IdempotencyKey != "" {
		if wm, ok := l.seen[env.IdempotencyKey]; ok {
			return wm, nil
		}
	}
	idx := uint64(len(l.records) + 1)
	wm := replication.Watermark{
		PartitionID: l.partitionID,
		Epoch:       l.epoch,
		Term:        1,
		Index:       idx,
	}
	l.records = append(l.records, virtuallog.Record{
		Watermark:      wm,
		IdempotencyKey: env.IdempotencyKey,
		Payload:        append([]byte(nil), env.Payload...),
	})
	if env.IdempotencyKey != "" {
		l.seen[env.IdempotencyKey] = wm
	}
	return wm, nil
}

func (l *prunableMemLoglet) ReadRange(_ context.Context, fromIndex uint64, limit int) ([]virtuallog.Record, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if fromIndex == 0 {
		fromIndex = 1
	}
	if l.prunedThrough > 0 && fromIndex <= l.prunedThrough {
		return nil, fmt.Errorf("%w: pruned through %d (requested %d)", virtuallog.ErrWALPruned, l.prunedThrough, fromIndex)
	}
	if fromIndex > uint64(len(l.records)) {
		return nil, nil
	}
	start := int(fromIndex - 1)
	end := len(l.records)
	if limit > 0 && start+limit < end {
		end = start + limit
	}
	out := make([]virtuallog.Record, 0, end-start)
	for _, rec := range l.records[start:end] {
		cp := rec
		cp.Payload = append([]byte(nil), rec.Payload...)
		out = append(out, cp)
	}
	return out, nil
}

func (l *prunableMemLoglet) Seal(_ context.Context) (uint64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return uint64(len(l.records)), nil
}

func (l *prunableMemLoglet) Watermark(_ context.Context) (replication.Watermark, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return replication.Watermark{
		PartitionID: l.partitionID,
		Epoch:       l.epoch,
		Term:        1,
		Index:       uint64(len(l.records)),
	}, nil
}

func (l *prunableMemLoglet) LinearizableWatermark(ctx context.Context) (replication.Watermark, error) {
	return l.Watermark(ctx)
}

func (l *prunableMemLoglet) PruneThrough(idx uint64) {
	l.mu.Lock()
	if idx > l.prunedThrough {
		l.prunedThrough = idx
	}
	l.mu.Unlock()
}

func (l *prunableMemLoglet) FirstIndex() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.prunedThrough + 1
}

// encodeRangeKV encodes a simple binary PUT command: [4-byte keyLen][key][val].
func encodeRangeKV(k, v []byte) []byte {
	buf := make([]byte, 4+len(k)+len(v))
	binary.BigEndian.PutUint32(buf[0:4], uint32(len(k)))
	copy(buf[4:4+len(k)], k)
	copy(buf[4+len(k):], v)
	return buf
}

func rangeKVApplyFunc(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
	if len(env.Payload) < 4 {
		return nil, errors.New("short kv payload")
	}
	klen := binary.BigEndian.Uint32(env.Payload[0:4])
	if int(4+klen) > len(env.Payload) {
		return nil, errors.New("corrupt kv payload")
	}
	k := env.Payload[4 : 4+klen]
	v := env.Payload[4+klen:]
	return nil, batch.Set(k, v)
}

type countingP2PSource struct {
	leaderHost  *virtuallog.PartitionHost
	calls       atomic.Int64
	bytesServed atomic.Int64
	disabled    atomic.Bool
}

func (s *countingP2PSource) StreamRangeSnapshot(ctx context.Context, req virtuallog.RangeSnapshotRequest, installFn func(r io.Reader) error) error {
	s.calls.Add(1)
	if s.disabled.Load() {
		return errors.New("p2p leader stream disabled")
	}
	var buf bytes.Buffer
	if _, err := s.leaderHost.ExportRangeToWriter(ctx, &buf); err != nil {
		return err
	}
	s.bytesServed.Add(int64(buf.Len()))
	return installFn(bytes.NewReader(buf.Bytes()))
}

func openTestSharedDB(t *testing.T, name string) *treedb.DB {
	t.Helper()
	dir := filepath.Join(t.TempDir(), name)
	db, err := treedb.Open(treedb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open treedb %s: %v", name, err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// TestOffLeaderRangeSeeding_ZeroLeaderStreamBytesAndDedup implements the M2-5
// start-phase TDD contract:
//   - Populate a multi-range SharedDB (Range 1 [a, m) + sibling Range 2 [m, z)).
//   - Stage an incremental range snapshot from a caught-up FOLLOWER to a
//     conditional S3-compatible test backend (<prefix>/objects/<sha256> and
//     <prefix>/ranges/<RangeID>/manifest.json via PublishManifestConditional).
//   - Mutate 5% of Range 1 keys, stage a second incremental checkpoint from the
//     follower, and verify content-addressed chunk deduplication uploads 0
//     duplicate bytes for unchanged chunks.
//   - Append WAL tail writes past checkpoint 2 and prune WAL through checkpoint 2.
//   - Boot a brand-new 4th node with leader P2P snapshot endpoint counted &
//     disabled, and assert 100% hydration from S3/R2 + WAL tail with ZERO P2P
//     snapshot bytes read from the leader and zero sibling-range corruption.
func TestOffLeaderRangeSeeding_ZeroLeaderStreamBytesAndDedup(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const (
		prefix = "cluster-prod"
		partR1 = "range-1"
		partR2 = "range-2"
	)
	boundsR1 := replication.RangeBounds{StartKey: []byte("a"), EndKey: []byte("m")}
	boundsR2 := replication.RangeBounds{StartKey: []byte("m"), EndKey: []byte("z")}

	logR1 := newPrunableMemLoglet(partR1, 1)
	logR2 := newPrunableMemLoglet(partR2, 1)

	leaderDB := openTestSharedDB(t, "leader-db")
	followerDB := openTestSharedDB(t, "follower-db")
	node4DB := openTestSharedDB(t, "node4-db")

	leaderR1, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            partR1,
		OwnerID:                "leader-1",
		SharedDB:               leaderDB,
		RangeBounds:            &boundsR1,
		RangeEpoch:             7,
		Loglet:                 logR1,
		ApplyFunc:              rangeKVApplyFunc,
		AllowNoSnapshotBackend: true,
	})
	if err != nil {
		t.Fatalf("open leaderR1: %v", err)
	}
	defer func() { _ = leaderR1.Close() }()

	leaderR2, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            partR2,
		OwnerID:                "leader-1",
		SharedDB:               leaderDB,
		RangeBounds:            &boundsR2,
		RangeEpoch:             3,
		Loglet:                 logR2,
		ApplyFunc:              rangeKVApplyFunc,
		AllowNoSnapshotBackend: true,
	})
	if err != nil {
		t.Fatalf("open leaderR2: %v", err)
	}
	defer func() { _ = leaderR2.Close() }()

	followerR1, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            partR1,
		OwnerID:                "follower-2",
		SharedDB:               followerDB,
		RangeBounds:            &boundsR1,
		RangeEpoch:             7,
		Loglet:                 logR1,
		ApplyFunc:              rangeKVApplyFunc,
		AllowNoSnapshotBackend: true,
	}, virtuallog.ReplicaOptions{AutoStartTailing: false})
	if err != nil {
		t.Fatalf("open followerR1: %v", err)
	}
	defer func() { _ = followerR1.Close() }()

	// Populate sibling Range 2 on leader AND node4 so we verify hydration never
	// touches sibling keys outside [a, m).
	if _, err := leaderR2.Propose(ctx, "r2-seed", encodeRangeKV([]byte("m/sibling-1"), []byte("sibling-keep")), nil); err != nil {
		t.Fatalf("leaderR2 propose: %v", err)
	}
	node4R2, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            partR2,
		OwnerID:                "node-4",
		SharedDB:               node4DB,
		RangeBounds:            &boundsR2,
		RangeEpoch:             3,
		Loglet:                 logR2,
		ApplyFunc:              rangeKVApplyFunc,
		AllowNoSnapshotBackend: true,
	}, virtuallog.ReplicaOptions{AutoStartTailing: false})
	if err != nil {
		t.Fatalf("open node4R2: %v", err)
	}
	defer func() { _ = node4R2.Close() }()

	// Populate Range 1 with 400 keys (~2 KiB values => ~800 KiB total).
	const totalKeys = 400
	expectedKV := make(map[string]string, totalKeys+20)
	for i := 0; i < totalKeys; i++ {
		k := fmt.Sprintf("a/key-%05d", i)
		v := fmt.Sprintf("v1-%05d-%s", i, strings.Repeat(fmt.Sprintf("%02x", i%251), 1000))
		expectedKV[k] = v
		if _, err := leaderR1.Propose(ctx, fmt.Sprintf("p1-%d", i), encodeRangeKV([]byte(k), []byte(v)), nil); err != nil {
			t.Fatalf("propose %s: %v", k, err)
		}
	}
	if _, err := followerR1.SyncOnce(ctx); err != nil {
		t.Fatalf("followerR1 SyncOnce cp1: %v", err)
	}

	backend := newCountingObjStoreBackend()

	// Stage Checkpoint #1 strictly from the FOLLOWER (zero leader snapshot reads!).
	cp1, err := followerR1.StageRangeSnapshotObjStore(ctx, backend, prefix, virtuallog.StageRangeSnapshotOptions{
		TargetChunkBytes:  32 << 10,
		MinChunkBytes:     8 << 10,
		MaxChunkBytes:     128 << 10,
		UploadConcurrency: 4,
	})
	if err != nil {
		t.Fatalf("StageRangeSnapshotObjStore cp1: %v", err)
	}
	if cp1.ETag == "" {
		t.Fatalf("expected non-empty manifest ETag after cp1")
	}
	if cp1.Stats.TotalChunks < 4 {
		t.Fatalf("expected >= 4 content-addressed chunks, got %d", cp1.Stats.TotalChunks)
	}
	if cp1.Stats.ChunksUploaded == 0 || cp1.Stats.BytesUploaded == 0 {
		t.Fatalf("expected non-zero uploaded chunks/bytes on cp1, got %+v", cp1.Stats)
	}
	// Verify manifest key layout and chunk key layout (<prefix>/objects/<sha256> and <prefix>/ranges/<RangeID>/manifest.json).
	wantManifestKey := path.Join(prefix, "ranges", partR1, objstore.DefaultManifestFileName)
	if _, err := backend.Stat(ctx, wantManifestKey); err != nil {
		t.Fatalf("expected range manifest at %q: %v", wantManifestKey, err)
	}
	for _, ch := range cp1.Metadata.Chunks {
		fullKey := path.Join(prefix, "objects", ch.SHA256)
		if ch.ObjectKey != path.Join("objects", ch.SHA256) {
			t.Fatalf("chunk object key %q != objects/%s", ch.ObjectKey, ch.SHA256)
		}
		if _, err := backend.Stat(ctx, fullKey); err != nil {
			t.Fatalf("missing content-addressed chunk %q: %v", fullKey, err)
		}
	}

	// Mutate 5% of keys (20 contiguous keys out of 400).
	for i := 0; i < totalKeys/20; i++ {
		k := fmt.Sprintf("a/key-%05d", i)
		v := fmt.Sprintf("v2-%05d-%s", i, strings.Repeat(fmt.Sprintf("%02x", (i+17)%251), 1000))
		expectedKV[k] = v
		if _, err := leaderR1.Propose(ctx, fmt.Sprintf("p2-%d", i), encodeRangeKV([]byte(k), []byte(v)), nil); err != nil {
			t.Fatalf("mutate %s: %v", k, err)
		}
	}
	if _, err := followerR1.SyncOnce(ctx); err != nil {
		t.Fatalf("followerR1 SyncOnce cp2: %v", err)
	}

	putBytesBeforeCP2 := backend.putBytes.Load()
	prevETag := cp1.ETag
	cp2, err := followerR1.StageRangeSnapshotObjStore(ctx, backend, prefix, virtuallog.StageRangeSnapshotOptions{
		ExpectedETag:      &prevETag,
		PriorMetadata:     cp1.Metadata,
		TargetChunkBytes:  32 << 10,
		MinChunkBytes:     8 << 10,
		MaxChunkBytes:     128 << 10,
		UploadConcurrency: 4,
	})
	if err != nil {
		t.Fatalf("StageRangeSnapshotObjStore cp2: %v", err)
	}
	if cp2.ETag == "" || cp2.ETag == cp1.ETag {
		t.Fatalf("expected new ETag on cp2 (got %q vs cp1 %q)", cp2.ETag, cp1.ETag)
	}
	if cp2.Stats.ChunksReused == 0 || cp2.Stats.BytesReused == 0 {
		t.Fatalf("expected substantial chunk reuse on 5%%-mutated cp2, got %+v", cp2.Stats)
	}
	reuseRatio := float64(cp2.Stats.BytesReused) / float64(cp2.Stats.BytesReused+cp2.Stats.BytesUploaded)
	if reuseRatio < 0.70 {
		t.Fatalf("expected >= 70%% chunk byte dedup on 5%%-mutated range, got %.1f%% (stats=%+v)", reuseRatio*100, cp2.Stats)
	}
	deltaPutBytes := backend.putBytes.Load() - putBytesBeforeCP2
	if deltaPutBytes > int64(cp2.Stats.TotalStreamBytes)/2 {
		t.Fatalf("expected incremental PUT bytes (%d) << full stream bytes (%d)", deltaPutBytes, cp2.Stats.TotalStreamBytes)
	}

	// Write 10 WAL tail entries AFTER cp2, then prune WAL up to cp2's index so
	// Node 4 MUST hydrate from snapshot and replay ONLY the 10-entry WAL tail.
	for i := 0; i < 10; i++ {
		k := fmt.Sprintf("a/tail-%03d", i)
		v := fmt.Sprintf("tail-val-%03d", i)
		expectedKV[k] = v
		if _, err := leaderR1.Propose(ctx, fmt.Sprintf("tail-%d", i), encodeRangeKV([]byte(k), []byte(v)), nil); err != nil {
			t.Fatalf("tail propose %s: %v", k, err)
		}
	}
	logR1.PruneThrough(cp2.Metadata.Watermark.Index)

	// Boot brand-new Node 4 with leader P2P snapshot source COUNTED & DISABLED.
	leaderP2P := &countingP2PSource{leaderHost: leaderR1}
	leaderP2P.disabled.Store(true)

	objSrc := virtuallog.NewObjStoreRangeSnapshotSource(virtuallog.ObjStoreRangeSnapshotSourceConfig{
		Backend:            backend,
		Prefix:             prefix,
		HydrateConcurrency: 8,
		SafekeeperFirstIndex: func(partitionID string) uint64 {
			return logR1.FirstIndex()
		},
		Fallback: leaderP2P,
	})

	node4R1, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            partR1,
		OwnerID:                "node-4",
		SharedDB:               node4DB,
		RangeBounds:            &boundsR1,
		RangeEpoch:             7,
		RangeSnapshotSource:    objSrc,
		Loglet:                 logR1,
		ApplyFunc:              rangeKVApplyFunc,
		AllowNoSnapshotBackend: true,
	}, virtuallog.ReplicaOptions{AutoStartTailing: false})
	if err != nil {
		t.Fatalf("open node4R1 (S3/R2 hydration + WAL tail): %v", err)
	}
	defer func() { _ = node4R1.Close() }()

	if leaderP2P.calls.Load() != 0 || leaderP2P.bytesServed.Load() != 0 {
		t.Fatalf("expected 0 leader P2P calls/bytes, got calls=%d bytes=%d", leaderP2P.calls.Load(), leaderP2P.bytesServed.Load())
	}
	if objSrc.ObjStoreHydrations() != 1 || objSrc.FallbackHydrations() != 0 {
		t.Fatalf("expected objstore=1 fallback=0 hydrations, got obj=%d fallback=%d", objSrc.ObjStoreHydrations(), objSrc.FallbackHydrations())
	}

	// Verify 100% of Range 1 keys (checkpointed + WAL tail) on Node 4.
	leaderWM, err := leaderR1.Watermark()
	if err != nil {
		t.Fatalf("leaderR1 watermark: %v", err)
	}
	node4WM, err := node4R1.Watermark()
	if err != nil {
		t.Fatalf("node4R1 watermark: %v", err)
	}
	if node4WM.Index != leaderWM.Index {
		t.Fatalf("node4 watermark index %d != leader %d", node4WM.Index, leaderWM.Index)
	}
	for k, wantV := range expectedKV {
		got, gerr := node4DB.Get([]byte(k))
		if gerr != nil || string(got) != wantV {
			t.Fatalf("node4 key %q: got=%q err=%v want=%q", k, string(got), gerr, wantV)
		}
	}
	// Verify sibling Range 2 on Node 4 remained 100% intact.
	if got, gerr := node4DB.Get([]byte("m/sibling-1")); gerr != nil || string(got) != "sibling-keep" {
		t.Fatalf("sibling range 2 corrupted on node4: got=%q err=%v", string(got), gerr)
	}
}

func TestRangeObjStore_CorruptionBoundsAndEpochFailClosed(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	const (
		prefix = "sec-cluster"
		partID = "range-5"
	)
	bounds := replication.RangeBounds{StartKey: []byte("a"), EndKey: []byte("m")}
	loglet := newPrunableMemLoglet(partID, 1)

	leaderDB := openTestSharedDB(t, "sec-leader")
	followerDB := openTestSharedDB(t, "sec-follower")

	leader, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            partID,
		OwnerID:                "leader",
		SharedDB:               leaderDB,
		RangeBounds:            &bounds,
		RangeEpoch:             5,
		Loglet:                 loglet,
		ApplyFunc:              rangeKVApplyFunc,
		AllowNoSnapshotBackend: true,
	})
	if err != nil {
		t.Fatalf("open leader: %v", err)
	}
	defer func() { _ = leader.Close() }()

	for i := 0; i < 20; i++ {
		k := fmt.Sprintf("a/sec-%03d", i)
		v := fmt.Sprintf("val-%03d-%s", i, strings.Repeat("q", 256))
		if _, err := leader.Propose(ctx, fmt.Sprintf("sec-%d", i), encodeRangeKV([]byte(k), []byte(v)), nil); err != nil {
			t.Fatalf("propose %s: %v", k, err)
		}
	}

	backend := objstore.NewMemoryBackend()
	staged, err := leader.StageRangeSnapshotObjStore(ctx, backend, prefix, virtuallog.StageRangeSnapshotOptions{
		TargetChunkBytes: 4 << 10,
		MinChunkBytes:    1 << 10,
		MaxChunkBytes:    16 << 10,
	})
	if err != nil {
		t.Fatalf("StageRangeSnapshotObjStore: %v", err)
	}
	if len(staged.Metadata.Chunks) == 0 {
		t.Fatalf("expected >= 1 chunk")
	}

	// Pre-populate followerDB with a sentinel key that must NOT be overwritten on
	// failed hydration.
	if err := followerDB.Set([]byte("a/sentinel"), []byte("untouched")); err != nil {
		t.Fatalf("seed sentinel: %v", err)
	}

	emptyLoglet := newPrunableMemLoglet(partID, 1)
	follower, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            partID,
		OwnerID:                "follower",
		SharedDB:               followerDB,
		RangeBounds:            &bounds,
		RangeEpoch:             6, // intentionally mismatched RangeEpoch (6 vs staged 5)
		Loglet:                 emptyLoglet,
		ApplyFunc:              rangeKVApplyFunc,
		AllowNoSnapshotBackend: true,
	}, virtuallog.ReplicaOptions{AutoStartTailing: false})
	if err != nil {
		t.Fatalf("open follower: %v", err)
	}
	defer func() { _ = follower.Close() }()

	// 1. Mismatched RangeEpoch fails closed with ErrFenced before mutating SharedDB.
	if _, err := follower.HydrateRangeFromObjStore(ctx, backend, prefix, virtuallog.HydrateRangeOptions{}); !errors.Is(err, virtuallog.ErrFenced) {
		t.Fatalf("expected ErrFenced on RangeEpoch mismatch, got %v", err)
	}
	if got, gerr := followerDB.Get([]byte("a/sentinel")); gerr != nil || string(got) != "untouched" {
		t.Fatalf("SharedDB mutated after RangeEpoch failure: got=%q err=%v", string(got), gerr)
	}

	// 2. Corrupt first chunk on S3 -> must fail closed with ErrCorruptEnvelope before mutating SharedDB.
	follower.SetRangeEpoch(5)
	corruptKey := path.Join(prefix, staged.Metadata.Chunks[0].ObjectKey)
	origData, err := backend.Get(ctx, corruptKey)
	if err != nil {
		t.Fatalf("get chunk: %v", err)
	}
	tampered := append([]byte(nil), origData...)
	tampered[0] ^= 0xff
	if err := backend.Put(ctx, corruptKey, tampered, "application/octet-stream"); err != nil {
		t.Fatalf("put tampered chunk: %v", err)
	}
	if _, err := follower.HydrateRangeFromObjStore(ctx, backend, prefix, virtuallog.HydrateRangeOptions{}); !errors.Is(err, replication.ErrCorruptEnvelope) {
		t.Fatalf("expected ErrCorruptEnvelope on tampered chunk, got %v", err)
	}
	if got, gerr := followerDB.Get([]byte("a/sentinel")); gerr != nil || string(got) != "untouched" {
		t.Fatalf("SharedDB mutated after corrupt chunk failure: got=%q err=%v", string(got), gerr)
	}

	// Restore valid chunk -> verify bounds mismatch fails closed.
	if err := backend.Put(ctx, corruptKey, origData, "application/octet-stream"); err != nil {
		t.Fatalf("restore chunk: %v", err)
	}
	wrongBounds := replication.RangeBounds{StartKey: []byte("a"), EndKey: []byte("n")}
	wrongBoundsDB := openTestSharedDB(t, "sec-wrong-bounds")
	wrongFollower, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            partID,
		OwnerID:                "wrong-bounds",
		SharedDB:               wrongBoundsDB,
		RangeBounds:            &wrongBounds,
		RangeEpoch:             5,
		Loglet:                 emptyLoglet,
		ApplyFunc:              rangeKVApplyFunc,
		AllowNoSnapshotBackend: true,
	}, virtuallog.ReplicaOptions{AutoStartTailing: false})
	if err != nil {
		t.Fatalf("open wrongFollower: %v", err)
	}
	defer func() { _ = wrongFollower.Close() }()
	if _, err := wrongFollower.HydrateRangeFromObjStore(ctx, backend, prefix, virtuallog.HydrateRangeOptions{}); !errors.Is(err, replication.ErrOutOfRangeBounds) {
		t.Fatalf("expected ErrOutOfRangeBounds on bounds mismatch, got %v", err)
	}
}

func TestRangeObjStore_NilBackendUsesP2PFallbackAndNonBlockingStaging(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	const partID = "range-7"
	bounds := replication.RangeBounds{StartKey: []byte("a"), EndKey: []byte("z")}
	loglet := newPrunableMemLoglet(partID, 1)

	leaderDB := openTestSharedDB(t, "p2p-leader")
	joinerDB := openTestSharedDB(t, "p2p-joiner")

	leader, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            partID,
		OwnerID:                "leader",
		SharedDB:               leaderDB,
		RangeBounds:            &bounds,
		RangeEpoch:             2,
		Loglet:                 loglet,
		ApplyFunc:              rangeKVApplyFunc,
		AllowNoSnapshotBackend: true,
	})
	if err != nil {
		t.Fatalf("open leader: %v", err)
	}
	defer func() { _ = leader.Close() }()

	for i := 0; i < 30; i++ {
		k := fmt.Sprintf("a/k-%03d", i)
		v := fmt.Sprintf("v-%03d-%s", i, strings.Repeat("w", 512))
		if _, err := leader.Propose(ctx, fmt.Sprintf("w-%d", i), encodeRangeKV([]byte(k), []byte(v)), nil); err != nil {
			t.Fatalf("propose %d: %v", i, err)
		}
	}

	// Verify concurrent foreground writes proceed smoothly while a rate-paced
	// StageRangeSnapshotObjStore is running (outer-lock audit guarantee).
	backend := objstore.NewMemoryBackend()
	stageDone := make(chan error, 1)
	go func() {
		_, serr := leader.StageRangeSnapshotObjStore(ctx, backend, "pace-test", virtuallog.StageRangeSnapshotOptions{
			TargetChunkBytes:     4 << 10,
			MinChunkBytes:        1 << 10,
			MaxChunkBytes:        8 << 10,
			MaxUploadBytesPerSec: 256 << 10, // rate-paced (~60ms for ~16 KiB)
		})
		stageDone <- serr
	}()
	for i := 30; i < 50; i++ {
		k := fmt.Sprintf("a/k-%03d", i)
		v := fmt.Sprintf("concurrent-v-%03d", i)
		if _, err := leader.Propose(ctx, fmt.Sprintf("cw-%d", i), encodeRangeKV([]byte(k), []byte(v)), nil); err != nil {
			t.Fatalf("concurrent propose %d while staging: %v", i, err)
		}
	}
	if err := <-stageDone; err != nil {
		t.Fatalf("rate-paced StageRangeSnapshotObjStore: %v", err)
	}

	// Verify Backend == nil transparently falls back to P2P with zero S3 requirement.
	wm, _ := leader.Watermark()
	loglet.PruneThrough(wm.Index)
	p2p := &countingP2PSource{leaderHost: leader}
	nilSrc := virtuallog.NewObjStoreRangeSnapshotSource(virtuallog.ObjStoreRangeSnapshotSourceConfig{
		Backend:  nil,
		Fallback: p2p,
	})
	joiner, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            partID,
		OwnerID:                "joiner",
		SharedDB:               joinerDB,
		RangeBounds:            &bounds,
		RangeEpoch:             2,
		RangeSnapshotSource:    nilSrc,
		Loglet:                 loglet,
		ApplyFunc:              rangeKVApplyFunc,
		AllowNoSnapshotBackend: true,
	}, virtuallog.ReplicaOptions{AutoStartTailing: false})
	if err != nil {
		t.Fatalf("open joiner with nil Backend: %v", err)
	}
	defer func() { _ = joiner.Close() }()

	if p2p.calls.Load() != 1 || nilSrc.FallbackHydrations() != 1 || nilSrc.ObjStoreHydrations() != 0 {
		t.Fatalf("expected P2P fallback=1 obj=0, got p2p=%d fallback=%d obj=%d", p2p.calls.Load(), nilSrc.FallbackHydrations(), nilSrc.ObjStoreHydrations())
	}
	if got, err := joinerDB.Get([]byte("a/k-049")); err != nil || string(got) != "concurrent-v-049" {
		t.Fatalf("joiner missing a/k-049: got=%q err=%v", string(got), err)
	}
}

type cancelOnChunkGetBackend struct {
	*objstore.MemoryBackend
	cancel     context.CancelFunc
	chunkCalls atomic.Int64
}

func (b *cancelOnChunkGetBackend) Get(ctx context.Context, key string) ([]byte, error) {
	if strings.Contains(key, "/objects/") {
		if b.chunkCalls.Add(1) == 1 && b.cancel != nil {
			b.cancel()
			return nil, context.Canceled
		}
	}
	return b.MemoryBackend.Get(ctx, key)
}

func TestRangeObjStore_MaliciousOverflowAndOversizedManifestRejected(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	const (
		prefix = "mal-cluster"
		partID = "range-11"
	)
	bounds := replication.RangeBounds{StartKey: []byte("a"), EndKey: []byte("m")}
	emptyLoglet := newPrunableMemLoglet(partID, 1)
	followerDB := openTestSharedDB(t, "mal-follower")
	if err := followerDB.Set([]byte("a/sentinel"), []byte("intact")); err != nil {
		t.Fatalf("seed sentinel: %v", err)
	}
	follower, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            partID,
		OwnerID:                "mal-follower",
		SharedDB:               followerDB,
		RangeBounds:            &bounds,
		RangeEpoch:             1,
		Loglet:                 emptyLoglet,
		ApplyFunc:              rangeKVApplyFunc,
		AllowNoSnapshotBackend: true,
	}, virtuallog.ReplicaOptions{AutoStartTailing: false})
	if err != nil {
		t.Fatalf("open follower: %v", err)
	}
	defer func() { _ = follower.Close() }()

	rangePrefix, err := virtuallog.RangeObjStorePrefix(prefix, partID)
	if err != nil {
		t.Fatalf("RangeObjStorePrefix: %v", err)
	}
	validSHA := strings.Repeat("a", 64)
	validObjKey := path.Join("objects", validSHA)

	publishMalicious := func(t *testing.T, meta *virtuallog.RangeSnapshotMetadata, overrideMetaBytes int64) *objstore.MemoryBackend {
		t.Helper()
		bk := objstore.NewMemoryBackend()
		metaJSON, err := json.Marshal(meta)
		if err != nil {
			t.Fatalf("marshal meta: %v", err)
		}
		sum := sha256.Sum256(metaJSON)
		metaRel := "snapshots/mal-1/range_meta.json"
		if err := bk.Put(ctx, path.Join(rangePrefix, metaRel), metaJSON, "application/json"); err != nil {
			t.Fatalf("put meta: %v", err)
		}
		metaBytes := int64(len(metaJSON))
		if overrideMetaBytes > 0 {
			metaBytes = overrideMetaBytes
		}
		m := &objstore.SnapshotManifest{
			SchemaVersion:  objstore.SnapshotManifestSchemaVersion,
			SnapshotID:     "mal-1",
			CreatedAtUTC:   time.Now().UTC().Format(time.RFC3339Nano),
			MetaFile:       metaRel,
			MetaSHA256:     hex.EncodeToString(sum[:]),
			MetaBytes:      metaBytes,
			PartitionID:    partID,
			ConsensusEpoch: 1,
			ConsensusTerm:  1,
			ConsensusIndex: 5,
		}
		mRaw, _ := json.Marshal(m)
		if err := bk.Put(ctx, path.Join(rangePrefix, objstore.DefaultManifestFileName), mRaw, "application/json"); err != nil {
			t.Fatalf("put manifest: %v", err)
		}
		return bk
	}

	// Case 1: Malicious int64-overflowing chunk sizes (must NOT panic; must fail closed).
	bkOverflow := publishMalicious(t, &virtuallog.RangeSnapshotMetadata{
		SchemaVersion:    1,
		RangeID:          partID,
		PartitionID:      partID,
		RangeEpoch:       1,
		Watermark:        replication.Watermark{PartitionID: partID, Epoch: 1, Term: 1, Index: 5},
		StartKey:         bounds.StartKey,
		EndKey:           bounds.EndKey,
		HeaderBytes:      make([]byte, 42),
		TrailerBytes:     make([]byte, 17),
		TotalStreamBytes: 59,
		Chunks: []virtuallog.RangeChunkRef{
			{ObjectKey: validObjKey, SHA256: validSHA, Bytes: math.MaxInt64, Offset: 0},
			{ObjectKey: validObjKey, SHA256: validSHA, Bytes: 1024, Offset: math.MaxInt64},
		},
	}, 0)
	if _, err := follower.HydrateRangeFromObjStore(ctx, bkOverflow, prefix, virtuallog.HydrateRangeOptions{}); !errors.Is(err, replication.ErrCorruptEnvelope) {
		t.Fatalf("expected ErrCorruptEnvelope for overflowing chunk bytes, got %v", err)
	}

	// Case 2: Zero-byte chunk rejected.
	bkZero := publishMalicious(t, &virtuallog.RangeSnapshotMetadata{
		SchemaVersion:    1,
		RangeID:          partID,
		PartitionID:      partID,
		RangeEpoch:       1,
		Watermark:        replication.Watermark{PartitionID: partID, Epoch: 1, Term: 1, Index: 5},
		StartKey:         bounds.StartKey,
		EndKey:           bounds.EndKey,
		HeaderBytes:      make([]byte, 42),
		TrailerBytes:     make([]byte, 17),
		TotalStreamBytes: 59,
		Chunks: []virtuallog.RangeChunkRef{
			{ObjectKey: validObjKey, SHA256: validSHA, Bytes: 0, Offset: 0},
		},
	}, 0)
	if _, err := follower.HydrateRangeFromObjStore(ctx, bkZero, prefix, virtuallog.HydrateRangeOptions{}); !errors.Is(err, replication.ErrCorruptEnvelope) {
		t.Fatalf("expected ErrCorruptEnvelope for zero-byte chunk, got %v", err)
	}

	// Case 3: Oversized MetaBytes in pointer manifest rejected before reading meta.
	bkBigMeta := publishMalicious(t, &virtuallog.RangeSnapshotMetadata{
		SchemaVersion: 1,
		RangeID:       partID,
		PartitionID:   partID,
		RangeEpoch:    1,
		Watermark:     replication.Watermark{PartitionID: partID, Epoch: 1, Term: 1, Index: 5},
		StartKey:      bounds.StartKey,
		EndKey:        bounds.EndKey,
		HeaderBytes:   make([]byte, 42),
		TrailerBytes:  make([]byte, 17),
	}, 128<<20)
	if _, err := follower.HydrateRangeFromObjStore(ctx, bkBigMeta, prefix, virtuallog.HydrateRangeOptions{}); !errors.Is(err, replication.ErrCorruptEnvelope) {
		t.Fatalf("expected ErrCorruptEnvelope for oversized MetaBytes, got %v", err)
	}

	// Case 4: Oversized HeaderBytes rejected.
	bkBigHdr := publishMalicious(t, &virtuallog.RangeSnapshotMetadata{
		SchemaVersion:    1,
		RangeID:          partID,
		PartitionID:      partID,
		RangeEpoch:       1,
		Watermark:        replication.Watermark{PartitionID: partID, Epoch: 1, Term: 1, Index: 5},
		StartKey:         bounds.StartKey,
		EndKey:           bounds.EndKey,
		HeaderBytes:      make([]byte, 200<<10),
		TrailerBytes:     make([]byte, 17),
		TotalStreamBytes: 200<<10 + 17,
	}, 0)
	if _, err := follower.HydrateRangeFromObjStore(ctx, bkBigHdr, prefix, virtuallog.HydrateRangeOptions{}); !errors.Is(err, replication.ErrCorruptEnvelope) {
		t.Fatalf("expected ErrCorruptEnvelope for oversized HeaderBytes, got %v", err)
	}

	// Case 5: SafekeeperFirstIndex == math.MaxUint64 does not wrap around.
	bkMaxFirst := publishMalicious(t, &virtuallog.RangeSnapshotMetadata{
		SchemaVersion:    1,
		RangeID:          partID,
		PartitionID:      partID,
		RangeEpoch:       1,
		Watermark:        replication.Watermark{PartitionID: partID, Epoch: 1, Term: 1, Index: 5},
		StartKey:         bounds.StartKey,
		EndKey:           bounds.EndKey,
		HeaderBytes:      make([]byte, 42),
		TrailerBytes:     make([]byte, 17),
		TotalStreamBytes: 59,
	}, 0)
	if _, err := follower.HydrateRangeFromObjStore(ctx, bkMaxFirst, prefix, virtuallog.HydrateRangeOptions{
		SafekeeperFirstIndex: math.MaxUint64,
	}); !errors.Is(err, virtuallog.ErrWALPruned) {
		t.Fatalf("expected ErrWALPruned for SafekeeperFirstIndex=MaxUint64, got %v", err)
	}

	if got, gerr := followerDB.Get([]byte("a/sentinel")); gerr != nil || string(got) != "intact" {
		t.Fatalf("SharedDB mutated after malicious manifests: got=%q err=%v", string(got), gerr)
	}
}

func TestRangeObjStore_CanceledContextNeverReturnsZeroStream(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	const (
		prefix = "cancel-cluster"
		partID = "range-12"
	)
	bounds := replication.RangeBounds{StartKey: []byte("a"), EndKey: []byte("m")}
	loglet := newPrunableMemLoglet(partID, 1)

	leaderDB := openTestSharedDB(t, "cancel-leader")
	followerDB := openTestSharedDB(t, "cancel-follower")

	leader, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            partID,
		OwnerID:                "leader",
		SharedDB:               leaderDB,
		RangeBounds:            &bounds,
		RangeEpoch:             1,
		Loglet:                 loglet,
		ApplyFunc:              rangeKVApplyFunc,
		AllowNoSnapshotBackend: true,
	})
	if err != nil {
		t.Fatalf("open leader: %v", err)
	}
	defer func() { _ = leader.Close() }()

	for i := 0; i < 60; i++ {
		k := fmt.Sprintf("a/k-%03d", i)
		v := strings.Repeat("c", 512)
		if _, err := leader.Propose(ctx, fmt.Sprintf("c-%d", i), encodeRangeKV([]byte(k), []byte(v)), nil); err != nil {
			t.Fatalf("propose %d: %v", i, err)
		}
	}

	mem := objstore.NewMemoryBackend()
	if _, err := leader.StageRangeSnapshotObjStore(ctx, mem, prefix, virtuallog.StageRangeSnapshotOptions{
		TargetChunkBytes: 4 << 10,
		MinChunkBytes:    1 << 10,
		MaxChunkBytes:    8 << 10,
	}); err != nil {
		t.Fatalf("StageRangeSnapshotObjStore: %v", err)
	}

	emptyLoglet := newPrunableMemLoglet(partID, 1)
	follower, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            partID,
		OwnerID:                "follower",
		SharedDB:               followerDB,
		RangeBounds:            &bounds,
		RangeEpoch:             1,
		Loglet:                 emptyLoglet,
		ApplyFunc:              rangeKVApplyFunc,
		AllowNoSnapshotBackend: true,
	}, virtuallog.ReplicaOptions{AutoStartTailing: false})
	if err != nil {
		t.Fatalf("open follower: %v", err)
	}
	defer func() { _ = follower.Close() }()

	// Pre-canceled context must fail immediately with context.Canceled.
	preCanceled, preCancel := context.WithCancel(ctx)
	preCancel()
	if _, err := follower.HydrateRangeFromObjStore(preCanceled, mem, prefix, virtuallog.HydrateRangeOptions{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled for pre-canceled ctx, got %v", err)
	}

	// Mid-download cancellation must return context.Canceled, never an all-zero unverified stream.
	midCtx, midCancel := context.WithCancel(ctx)
	cancelBk := &cancelOnChunkGetBackend{MemoryBackend: mem, cancel: midCancel}
	if _, err := follower.HydrateRangeFromObjStore(midCtx, cancelBk, prefix, virtuallog.HydrateRangeOptions{
		HydrateConcurrency: 4,
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled for mid-download cancel, got %v", err)
	}
	if got, _ := followerDB.Get([]byte("a/k-000")); len(got) != 0 {
		t.Fatalf("expected no partial data installed on canceled hydration, got %q", string(got))
	}
}

func newTestHTTPMemObjStoreServer(tb testing.TB) (*httptest.Server, *objstore.HTTPBackend) {
	tb.Helper()
	mem := objstore.NewMemoryBackend()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/")
		switch r.Method {
		case http.MethodGet:
			data, etag, err := mem.GetWithETag(r.Context(), key)
			if err != nil {
				if errors.Is(err, objstore.ErrNotFound) {
					http.NotFound(w, r)
					return
				}
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			w.Header().Set("ETag", etag)
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)
		case http.MethodPut:
			body, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			var etag string
			if r.Header.Get("If-None-Match") == "*" {
				etag, err = mem.PutIfAbsent(r.Context(), key, body, r.Header.Get("Content-Type"))
			} else if ifMatch := r.Header.Get("If-Match"); ifMatch != "" {
				etag, err = mem.PutIfMatch(r.Context(), key, body, r.Header.Get("Content-Type"), ifMatch)
			} else {
				err = mem.Put(r.Context(), key, body, r.Header.Get("Content-Type"))
				if err == nil {
					if meta, serr := mem.Stat(r.Context(), key); serr == nil {
						etag = meta.ETag
					}
				}
			}
			if err != nil {
				if errors.Is(err, objstore.ErrPreconditionFailed) {
					http.Error(w, err.Error(), http.StatusPreconditionFailed)
					return
				}
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			if etag != "" {
				w.Header().Set("ETag", etag)
			}
			w.WriteHeader(http.StatusOK)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	}))
	tb.Cleanup(srv.Close)
	return srv, objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)
}

func BenchmarkHydrateRangeFromHTTPBackend(b *testing.B) {
	ctx := context.Background()
	const (
		prefix = "bench-s3"
		partID = "range-bench-1"
	)
	bounds := replication.RangeBounds{StartKey: []byte("a"), EndKey: []byte("m")}
	loglet := newPrunableMemLoglet(partID, 1)

	leaderDir := filepath.Join(b.TempDir(), "leader")
	leaderDB, err := treedb.Open(treedb.Options{Dir: leaderDir})
	if err != nil {
		b.Fatalf("open leader db: %v", err)
	}
	defer func() { _ = leaderDB.Close() }()

	leader, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            partID,
		OwnerID:                "leader",
		SharedDB:               leaderDB,
		RangeBounds:            &bounds,
		RangeEpoch:             1,
		Loglet:                 loglet,
		ApplyFunc:              rangeKVApplyFunc,
		AllowNoSnapshotBackend: true,
	})
	if err != nil {
		b.Fatalf("open leader: %v", err)
	}
	defer func() { _ = leader.Close() }()

	// Seed ~8 MiB across 2048 x 4 KiB records (~32 x 256 KiB chunks).
	val := bytes.Repeat([]byte("S"), 4096)
	for i := 0; i < 2048; i++ {
		k := fmt.Sprintf("a/k-%06d", i)
		if _, err := leader.Propose(ctx, fmt.Sprintf("b-%d", i), encodeRangeKV([]byte(k), val), nil); err != nil {
			b.Fatalf("propose %d: %v", i, err)
		}
	}

	_, httpBackend := newTestHTTPMemObjStoreServer(b)
	staged, err := leader.StageRangeSnapshotObjStore(ctx, httpBackend, prefix, virtuallog.StageRangeSnapshotOptions{
		TargetChunkBytes: 256 << 10,
	})
	if err != nil {
		b.Fatalf("StageRangeSnapshotObjStore: %v", err)
	}

	followerDir := filepath.Join(b.TempDir(), "follower")
	followerDB, err := treedb.Open(treedb.Options{Dir: followerDir})
	if err != nil {
		b.Fatalf("open follower db: %v", err)
	}
	defer func() { _ = followerDB.Close() }()

	emptyLoglet := newPrunableMemLoglet(partID, 1)
	follower, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            partID,
		OwnerID:                "follower",
		SharedDB:               followerDB,
		RangeBounds:            &bounds,
		RangeEpoch:             1,
		Loglet:                 emptyLoglet,
		ApplyFunc:              rangeKVApplyFunc,
		AllowNoSnapshotBackend: true,
	}, virtuallog.ReplicaOptions{AutoStartTailing: false})
	if err != nil {
		b.Fatalf("open follower: %v", err)
	}
	defer func() { _ = follower.Close() }()

	b.ReportAllocs()
	b.SetBytes(int64(staged.Stats.TotalStreamBytes))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := follower.HydrateRangeFromObjStore(ctx, httpBackend, prefix, virtuallog.HydrateRangeOptions{
			HydrateConcurrency: 8,
		}); err != nil {
			b.Fatalf("HydrateRangeFromObjStore: %v", err)
		}
	}
}

func TestRangeObjStore_HTTPChunkFetchExactBoundsAndTransientRetry(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	const (
		prefix = "http-exact"
		partID = "range-http-1"
	)
	bounds := replication.RangeBounds{StartKey: []byte("a"), EndKey: []byte("m")}
	loglet := newPrunableMemLoglet(partID, 1)

	leaderDB := openTestSharedDB(t, "http-leader")
	leader, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            partID,
		OwnerID:                "leader",
		SharedDB:               leaderDB,
		RangeBounds:            &bounds,
		RangeEpoch:             1,
		Loglet:                 loglet,
		ApplyFunc:              rangeKVApplyFunc,
		AllowNoSnapshotBackend: true,
	})
	if err != nil {
		t.Fatalf("open leader: %v", err)
	}
	defer func() { _ = leader.Close() }()

	for i := 0; i < 64; i++ {
		k := fmt.Sprintf("a/k-%04d", i)
		v := strings.Repeat("H", 2048)
		if _, err := leader.Propose(ctx, fmt.Sprintf("h-%d", i), encodeRangeKV([]byte(k), []byte(v)), nil); err != nil {
			t.Fatalf("propose %d: %v", i, err)
		}
	}

	mem := objstore.NewMemoryBackend()
	var (
		fail503Once atomic.Bool
		corruptMode atomic.Int32 // 0=normal, 1=short, 2=oversize, 3=bitflip
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/")
		switch r.Method {
		case http.MethodGet:
			if strings.Contains(key, "/objects/") && fail503Once.Swap(false) {
				http.Error(w, "transient 503", http.StatusServiceUnavailable)
				return
			}
			data, etag, err := mem.GetWithETag(r.Context(), key)
			if err != nil {
				if errors.Is(err, objstore.ErrNotFound) {
					http.NotFound(w, r)
					return
				}
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			if strings.Contains(key, "/objects/") {
				switch corruptMode.Load() {
				case 1: // short chunk without Content-Length (chunked EOF)
					w.Header().Set("ETag", etag)
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write(data[:len(data)-1])
					return
				case 2: // oversize chunk
					w.Header().Set("ETag", etag)
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write(append(append([]byte(nil), data...), 0xaa))
					return
				case 3: // bitflip with exact size
					bad := append([]byte(nil), data...)
					bad[0] ^= 0xff
					w.Header().Set("ETag", etag)
					w.Header().Set("Content-Length", strconv.Itoa(len(bad)))
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write(bad)
					return
				}
			}
			w.Header().Set("ETag", etag)
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)
		case http.MethodPut:
			body, _ := io.ReadAll(r.Body)
			var etag string
			var err error
			if r.Header.Get("If-None-Match") == "*" {
				etag, err = mem.PutIfAbsent(r.Context(), key, body, r.Header.Get("Content-Type"))
			} else if ifMatch := r.Header.Get("If-Match"); ifMatch != "" {
				etag, err = mem.PutIfMatch(r.Context(), key, body, r.Header.Get("Content-Type"), ifMatch)
			} else {
				err = mem.Put(r.Context(), key, body, r.Header.Get("Content-Type"))
			}
			if err != nil {
				if errors.Is(err, objstore.ErrPreconditionFailed) {
					http.Error(w, err.Error(), http.StatusPreconditionFailed)
					return
				}
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			if etag != "" {
				w.Header().Set("ETag", etag)
			}
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer srv.Close()

	httpBackend := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)
	if _, err := leader.StageRangeSnapshotObjStore(ctx, httpBackend, prefix, virtuallog.StageRangeSnapshotOptions{
		TargetChunkBytes: 32 << 10,
		MinChunkBytes:    8 << 10,
		MaxChunkBytes:    64 << 10,
	}); err != nil {
		t.Fatalf("StageRangeSnapshotObjStore: %v", err)
	}

	followerDB := openTestSharedDB(t, "http-follower")
	follower, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            partID,
		OwnerID:                "follower",
		SharedDB:               followerDB,
		RangeBounds:            &bounds,
		RangeEpoch:             1,
		Loglet:                 newPrunableMemLoglet(partID, 1),
		ApplyFunc:              rangeKVApplyFunc,
		AllowNoSnapshotBackend: true,
	}, virtuallog.ReplicaOptions{AutoStartTailing: false})
	if err != nil {
		t.Fatalf("open follower: %v", err)
	}
	defer func() { _ = follower.Close() }()

	// 1. Short, oversize, and bit-flipped HTTP chunk responses all fail closed with ErrCorruptEnvelope.
	for _, tc := range []struct {
		name string
		mode int32
	}{
		{"short", 1},
		{"oversize", 2},
		{"bitflip", 3},
	} {
		corruptMode.Store(tc.mode)
		if _, err := follower.HydrateRangeFromObjStore(ctx, httpBackend, prefix, virtuallog.HydrateRangeOptions{
			MaxRetries:     1,
			RetryBaseDelay: time.Millisecond,
		}); !errors.Is(err, replication.ErrCorruptEnvelope) {
			t.Fatalf("mode %s: err=%v, want ErrCorruptEnvelope", tc.name, err)
		}
	}

	// 2. Transient 503 retries cleanly and hydrates 100% of keys.
	corruptMode.Store(0)
	fail503Once.Store(true)
	if _, err := follower.HydrateRangeFromObjStore(ctx, httpBackend, prefix, virtuallog.HydrateRangeOptions{
		HydrateConcurrency: 4,
		MaxRetries:         3,
		RetryBaseDelay:     time.Millisecond,
	}); err != nil {
		t.Fatalf("HydrateRangeFromObjStore after transient 503: %v", err)
	}
	if got, err := followerDB.Get([]byte("a/k-0063")); err != nil || len(got) != 2048 {
		t.Fatalf("hydrated key mismatch: len=%d err=%v", len(got), err)
	}
}

type legacyGetOnlyBackend struct {
	inner objstore.Backend
}

func (b legacyGetOnlyBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return b.inner.Put(ctx, key, data, contentType)
}
func (b legacyGetOnlyBackend) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}
func (b legacyGetOnlyBackend) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, offset, length)
}
func (b legacyGetOnlyBackend) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return b.inner.Stat(ctx, key)
}

// BenchmarkObjStoreRangeSnapshotSource_HTTPFetchChunks benchmarks S3/HTTP
// range chunk hydration through ObjStoreRangeSnapshotSource (excluding TreeDB
// write/install cost via io.Copy(io.Discard, r)) comparing the pre-sized
// HTTPBackend path against legacy Backend.Get (io.ReadAll).
func BenchmarkObjStoreRangeSnapshotSource_HTTPFetchChunks(b *testing.B) {
	ctx := context.Background()
	const (
		prefix = "bench-chunks"
		partID = "range-chunks-1"
	)
	bounds := replication.RangeBounds{StartKey: []byte("a"), EndKey: []byte("m")}
	loglet := newPrunableMemLoglet(partID, 1)

	leaderDir := filepath.Join(b.TempDir(), "leader")
	leaderDB, err := treedb.Open(treedb.Options{Dir: leaderDir})
	if err != nil {
		b.Fatalf("open leader db: %v", err)
	}
	defer func() { _ = leaderDB.Close() }()

	leader, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            partID,
		OwnerID:                "leader",
		SharedDB:               leaderDB,
		RangeBounds:            &bounds,
		RangeEpoch:             1,
		Loglet:                 loglet,
		ApplyFunc:              rangeKVApplyFunc,
		AllowNoSnapshotBackend: true,
	})
	if err != nil {
		b.Fatalf("open leader: %v", err)
	}
	defer func() { _ = leader.Close() }()

	// Seed ~8 MiB across ~32 x 256 KiB chunks.
	val := bytes.Repeat([]byte("C"), 4096)
	for i := 0; i < 2048; i++ {
		k := fmt.Sprintf("a/k-%06d", i)
		if _, err := leader.Propose(ctx, fmt.Sprintf("c-%d", i), encodeRangeKV([]byte(k), val), nil); err != nil {
			b.Fatalf("propose %d: %v", i, err)
		}
	}

	_, httpBackend := newTestHTTPMemObjStoreServer(b)
	staged, err := leader.StageRangeSnapshotObjStore(ctx, httpBackend, prefix, virtuallog.StageRangeSnapshotOptions{
		TargetChunkBytes: 256 << 10,
	})
	if err != nil {
		b.Fatalf("StageRangeSnapshotObjStore: %v", err)
	}

	req := virtuallog.RangeSnapshotRequest{
		PartitionID: partID,
		Bounds:      bounds,
		RangeEpoch:  1,
	}

	for _, tc := range []struct {
		name    string
		backend objstore.Backend
	}{
		{"PreSizedDirectHTTP", httpBackend},
		{"LegacyHTTPGetReadAll", legacyGetOnlyBackend{inner: httpBackend}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			src := virtuallog.NewObjStoreRangeSnapshotSource(virtuallog.ObjStoreRangeSnapshotSourceConfig{
				Backend:            tc.backend,
				Prefix:             prefix,
				HydrateConcurrency: 8,
			})
			b.ReportAllocs()
			b.SetBytes(int64(staged.Stats.TotalStreamBytes))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := src.StreamRangeSnapshot(ctx, req, func(r io.Reader) error {
					_, err := io.Copy(io.Discard, r)
					return err
				}); err != nil {
					b.Fatalf("StreamRangeSnapshot: %v", err)
				}
			}
		})
	}
}

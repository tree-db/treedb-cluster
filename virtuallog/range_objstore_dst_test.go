package virtuallog_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
	"treedb.dev/objstore"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/virtuallog"
)

var errS3HTTP503 = errors.New("s3: http status 503 Service Unavailable")

// faultInjectingObjStore wraps objstore.MemoryBackend to inject deterministic
// HTTP 503 outages while recording every Delete for GC safety verification.
type faultInjectingObjStore struct {
	*objstore.MemoryBackend
	fail503Remaining atomic.Int64
	always503        atomic.Bool
	mu               sync.Mutex
	deletedKeys      []string
}

func newFaultInjectingObjStore(w *dst.World) *faultInjectingObjStore {
	mem := objstore.NewMemoryBackend()
	if w != nil {
		mem.SetNow(w.Now)
	}
	return &faultInjectingObjStore{MemoryBackend: mem}
}

func (b *faultInjectingObjStore) shouldFail503() bool {
	if b.always503.Load() {
		return true
	}
	for {
		cur := b.fail503Remaining.Load()
		if cur <= 0 {
			return false
		}
		if b.fail503Remaining.CompareAndSwap(cur, cur-1) {
			return true
		}
	}
}

func (b *faultInjectingObjStore) Get(ctx context.Context, key string) ([]byte, error) {
	if b.shouldFail503() {
		return nil, errS3HTTP503
	}
	return b.MemoryBackend.Get(ctx, key)
}

func (b *faultInjectingObjStore) GetWithETag(ctx context.Context, key string) ([]byte, string, error) {
	if b.shouldFail503() {
		return nil, "", errS3HTTP503
	}
	return b.MemoryBackend.GetWithETag(ctx, key)
}

func (b *faultInjectingObjStore) Delete(ctx context.Context, key string) error {
	if err := b.MemoryBackend.Delete(ctx, key); err != nil {
		return err
	}
	b.mu.Lock()
	b.deletedKeys = append(b.deletedKeys, key)
	b.mu.Unlock()
	return nil
}

func (b *faultInjectingObjStore) DeletedKeys() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]string(nil), b.deletedKeys...)
}

// TestDST_RangeObjStore_HTTP412FencingAndP2PFallback exercises deterministic
// go-dst-kit simulations of:
//  1. Competing stale-epoch / stale-ETag range checkpoint writers -> HTTP 412
//     (objstore.ErrPreconditionFailed) mapped to virtuallog.ErrFenced.
//  2. S3 HTTP 503 outages during replica hydration -> automatic fallback to
//     M2-3 P2P range streaming with 100% state integrity.
//  3. Concurrent objstore.GarbageCollectRemote sweeps across both the range
//     prefix (<prefix>/ranges/<RangeID>) and root prefix (<prefix>) with live
//     WAL objects under <prefix>/wal/... -> 0 active WAL or range chunk
//     deletions.
func TestDST_RangeObjStore_HTTP412FencingAndP2PFallback(t *testing.T) {
	dsttest.Run(t, dsttest.Options{Seeds: 16}, func(h *dsttest.Harness) {
		w := h.World()
		markInitFenced := h.Sometimes("http412_initial_fenced")
		markStaleFenced := h.Sometimes("http412_stale_etag_fenced")
		markRaceFenced := h.Sometimes("http412_concurrent_race_fenced")
		mark503Fallback := h.Sometimes("s3_503_p2p_fallback_succeeded")
		markPostGCHydrate := h.Sometimes("post_gc_objstore_hydrate_succeeded")
		ctx := context.Background()
		const (
			prefix = "dst-cluster"
			partID = "range-9"
		)
		bounds := replication.RangeBounds{StartKey: []byte("k00"), EndKey: []byte("k99")}
		loglet := newPrunableMemLoglet(partID, 1)

		leaderDB := openTestSharedDB(t, "dst-leader")
		follower1DB := openTestSharedDB(t, "dst-follower1")
		follower2DB := openTestSharedDB(t, "dst-follower2")
		joinerDB := openTestSharedDB(t, "dst-joiner")

		leader, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID:            partID,
			OwnerID:                "leader",
			SharedDB:               leaderDB,
			RangeBounds:            &bounds,
			RangeEpoch:             4,
			Loglet:                 loglet,
			ApplyFunc:              rangeKVApplyFunc,
			AllowNoSnapshotBackend: true,
			World:                  w,
		})
		if err != nil {
			t.Fatalf("open leader: %v", err)
		}
		defer func() { _ = leader.Close() }()

		follower1, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID:            partID,
			OwnerID:                "follower-1",
			SharedDB:               follower1DB,
			RangeBounds:            &bounds,
			RangeEpoch:             4,
			Loglet:                 loglet,
			ApplyFunc:              rangeKVApplyFunc,
			AllowNoSnapshotBackend: true,
			World:                  w,
		}, virtuallog.ReplicaOptions{AutoStartTailing: false})
		if err != nil {
			t.Fatalf("open follower1: %v", err)
		}
		defer func() { _ = follower1.Close() }()

		follower2, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID:            partID,
			OwnerID:                "follower-2",
			SharedDB:               follower2DB,
			RangeBounds:            &bounds,
			RangeEpoch:             4,
			Loglet:                 loglet,
			ApplyFunc:              rangeKVApplyFunc,
			AllowNoSnapshotBackend: true,
			World:                  w,
		}, virtuallog.ReplicaOptions{AutoStartTailing: false})
		if err != nil {
			t.Fatalf("open follower2: %v", err)
		}
		defer func() { _ = follower2.Close() }()

		backend := newFaultInjectingObjStore(w)

		// Seed active WAL objects under <prefix>/wal/... (AGENTS.md Invariant #3).
		walKeys := []string{
			path.Join(prefix, "wal", "e1", "i000001-000050.wal"),
			path.Join(prefix, "wal", "e1", "epoch_manifest.json"),
		}
		for _, wk := range walKeys {
			if err := backend.Put(ctx, wk, []byte("wal-payload-"+wk), "application/octet-stream"); err != nil {
				t.Fatalf("seed wal object %s: %v", wk, err)
			}
		}

		// Write batch 1 and catch up both followers.
		for i := 0; i < 40; i++ {
			k := fmt.Sprintf("k00/item-%03d", i)
			v := fmt.Sprintf("v1-%03d-%s", i, strings.Repeat("x", 512))
			if _, err := leader.Propose(ctx, fmt.Sprintf("b1-%d", i), encodeRangeKV([]byte(k), []byte(v)), nil); err != nil {
				t.Fatalf("propose b1 %d: %v", i, err)
			}
		}
		if _, err := follower1.SyncOnce(ctx); err != nil {
			t.Fatalf("follower1 sync: %v", err)
		}
		if _, err := follower2.SyncOnce(ctx); err != nil {
			t.Fatalf("follower2 sync: %v", err)
		}

		// 1. Competing initial creation (both pass ExpectedETag == "" -> If-None-Match: *).
		emptyETag := ""
		cp1, err := follower1.StageRangeSnapshotObjStore(ctx, backend, prefix, virtuallog.StageRangeSnapshotOptions{
			ExpectedETag:     &emptyETag,
			TargetChunkBytes: 8 << 10,
			MinChunkBytes:    2 << 10,
			MaxChunkBytes:    32 << 10,
			World:            w,
		})
		if err != nil {
			t.Fatalf("follower1 initial stage: %v", err)
		}
		if _, err := follower2.StageRangeSnapshotObjStore(ctx, backend, prefix, virtuallog.StageRangeSnapshotOptions{
			ExpectedETag:     &emptyETag,
			TargetChunkBytes: 8 << 10,
			MinChunkBytes:    2 << 10,
			MaxChunkBytes:    32 << 10,
			World:            w,
		}); !errors.Is(err, virtuallog.ErrFenced) {
			t.Fatalf("expected competing initial stage to fail with ErrFenced (HTTP 412), got %v", err)
		}
		markInitFenced()

		// Advance state and test competing stale-ETag update: follower1 publishes cp2,
		// then stale follower2 attempts to publish with cp1.ETag -> ErrFenced!
		for i := 40; i < 60; i++ {
			k := fmt.Sprintf("k00/item-%03d", i)
			v := fmt.Sprintf("v2-%03d-%s", i, strings.Repeat("y", 512))
			if _, err := leader.Propose(ctx, fmt.Sprintf("b2-%d", i), encodeRangeKV([]byte(k), []byte(v)), nil); err != nil {
				t.Fatalf("propose b2 %d: %v", i, err)
			}
		}
		if _, err := follower1.SyncOnce(ctx); err != nil {
			t.Fatalf("follower1 sync b2: %v", err)
		}
		staleETag := cp1.ETag
		cp2, err := follower1.StageRangeSnapshotObjStore(ctx, backend, prefix, virtuallog.StageRangeSnapshotOptions{
			ExpectedETag:     &staleETag,
			PriorMetadata:    cp1.Metadata,
			TargetChunkBytes: 8 << 10,
			MinChunkBytes:    2 << 10,
			MaxChunkBytes:    32 << 10,
			World:            w,
		})
		if err != nil {
			t.Fatalf("follower1 cp2 stage: %v", err)
		}
		if _, err := follower2.StageRangeSnapshotObjStore(ctx, backend, prefix, virtuallog.StageRangeSnapshotOptions{
			ExpectedETag:     &staleETag,
			TargetChunkBytes: 8 << 10,
			MinChunkBytes:    2 << 10,
			MaxChunkBytes:    32 << 10,
			World:            w,
		}); !errors.Is(err, virtuallog.ErrFenced) {
			t.Fatalf("expected stale-ETag writer to fail with ErrFenced (HTTP 412), got %v", err)
		}
		markStaleFenced()

		// Also run two concurrent competing writers racing with the same stale
		// cp2.ETag (plus a concurrent GC sweep) under go-dst-kit scheduling!
		for i := 55; i < 60; i++ {
			k := fmt.Sprintf("k00/race-%03d", i)
			v := fmt.Sprintf("race-v-%03d", i)
			if _, err := leader.Propose(ctx, fmt.Sprintf("race-%d", i), encodeRangeKV([]byte(k), []byte(v)), nil); err != nil {
				t.Fatalf("propose race %d: %v", i, err)
			}
		}
		if _, err := follower1.SyncOnce(ctx); err != nil {
			t.Fatalf("follower1 sync race: %v", err)
		}
		if _, err := follower2.SyncOnce(ctx); err != nil {
			t.Fatalf("follower2 sync race: %v", err)
		}
		raceETag := cp2.ETag
		raceErrs := dst.MakeChan[error](w, 2)
		var raceWG dst.WaitGroup
		for _, host := range []*virtuallog.PartitionHost{follower1, follower2} {
			raceWG.Add(1)
			w.Go(func() {
				defer raceWG.Done()
				et := raceETag
				_, rerr := host.StageRangeSnapshotObjStore(ctx, backend, prefix, virtuallog.StageRangeSnapshotOptions{
					ExpectedETag:     &et,
					TargetChunkBytes: 8 << 10,
					MinChunkBytes:    2 << 10,
					MaxChunkBytes:    32 << 10,
					World:            w,
				})
				raceErrs.Send(rerr)
			})
		}
		raceWG.Wait()
		raceErrs.Close()
		var raceWins, raceFences int
		for {
			rerr, ok := raceErrs.Recv()
			if !ok {
				break
			}
			switch {
			case rerr == nil:
				raceWins++
			case errors.Is(rerr, virtuallog.ErrFenced):
				raceFences++
				markRaceFenced()
			default:
				t.Fatalf("unexpected concurrent stage error: %v", rerr)
			}
		}
		if raceWins != 1 || raceFences != 1 {
			t.Fatalf("expected exactly 1 winner and 1 HTTP 412 fence in concurrent race, got wins=%d fences=%d", raceWins, raceFences)
		}
		// Refresh latest ETag after concurrent race winner published.
		_, _, latestETag, err := virtuallog.FetchRangeSnapshotManifest(ctx, backend, prefix, partID)
		if err != nil {
			t.Fatalf("fetch manifest after race: %v", err)
		}
		cp2.ETag = latestETag

		// Stage cp3 so per-range GC has an older expired snapshot to sweep while
		// keeping live + recent snapshots and 100% of active chunks/WAL intact.
		for i := 60; i < 70; i++ {
			k := fmt.Sprintf("k00/item-%03d", i)
			v := fmt.Sprintf("v3-%03d-%s", i, strings.Repeat("z", 512))
			if _, err := leader.Propose(ctx, fmt.Sprintf("b3-%d", i), encodeRangeKV([]byte(k), []byte(v)), nil); err != nil {
				t.Fatalf("propose b3 %d: %v", i, err)
			}
		}
		if _, err := follower1.SyncOnce(ctx); err != nil {
			t.Fatalf("follower1 sync b3: %v", err)
		}
		w.Sleep(2 * time.Second)
		cp2ETag := cp2.ETag
		cp3, err := follower1.StageRangeSnapshotObjStore(ctx, backend, prefix, virtuallog.StageRangeSnapshotOptions{
			ExpectedETag:     &cp2ETag,
			PriorMetadata:    cp2.Metadata,
			TargetChunkBytes: 8 << 10,
			MinChunkBytes:    2 << 10,
			MaxChunkBytes:    32 << 10,
			World:            w,
		})
		if err != nil {
			t.Fatalf("follower1 cp3 stage: %v", err)
		}

		// 3. Run objstore.GarbageCollectRemote on BOTH range prefix AND root prefix.
		rangePrefix, err := virtuallog.RangeObjStorePrefix(prefix, partID)
		if err != nil {
			t.Fatalf("RangeObjStorePrefix: %v", err)
		}
		if _, err := objstore.GarbageCollectRemote(ctx, backend, rangePrefix, objstore.GCOptions{
			KeepRecentSnapshots: 1,
			World:               w,
		}); err != nil {
			t.Fatalf("GarbageCollectRemote(rangePrefix): %v", err)
		}
		// Seed a valid root-level manifest to also run GarbageCollectRemote on <prefix>.
		rootMeta := []byte("root-meta")
		rootMetaSum := sha256.Sum256(rootMeta)
		if err := backend.Put(ctx, path.Join(prefix, "snapshots", "root-1", "meta.tar.zst"), rootMeta, "application/octet-stream"); err != nil {
			t.Fatalf("seed root meta: %v", err)
		}
		rootManifest := &objstore.SnapshotManifest{
			SchemaVersion: objstore.SnapshotManifestSchemaVersion,
			SnapshotID:    "root-1",
			CreatedAtUTC:  w.Now().UTC().Format(time.RFC3339Nano),
			MetaFile:      "snapshots/root-1/meta.tar.zst",
			MetaSHA256:    hex.EncodeToString(rootMetaSum[:]),
			MetaBytes:     int64(len(rootMeta)),
		}
		if _, err := objstore.PublishManifestConditional(ctx, backend, prefix, rootManifest, ""); err != nil {
			t.Fatalf("publish root manifest: %v", err)
		}
		if _, err := objstore.GarbageCollectRemote(ctx, backend, prefix, objstore.GCOptions{
			KeepRecentSnapshots: 1,
			World:               w,
		}); err != nil {
			t.Fatalf("GarbageCollectRemote(rootPrefix): %v", err)
		}

		// Assert ZERO active WAL objects or active range chunks were deleted!
		for _, dk := range backend.DeletedKeys() {
			if strings.HasPrefix(dk, path.Join(prefix, "wal")+"/") {
				t.Fatalf("GC illegally deleted WAL object %q", dk)
			}
			if strings.HasPrefix(dk, path.Join(prefix, "objects")+"/") {
				t.Fatalf("GC illegally deleted range chunk %q", dk)
			}
		}
		for _, wk := range walKeys {
			if _, err := backend.Stat(ctx, wk); err != nil {
				t.Fatalf("WAL object %q missing after GC: %v", wk, err)
			}
		}
		for _, ch := range cp3.Metadata.Chunks {
			fullKey := path.Join(prefix, ch.ObjectKey)
			if _, err := backend.Stat(ctx, fullKey); err != nil {
				t.Fatalf("active range chunk %q missing after GC: %v", fullKey, err)
			}
		}

		// 2. S3 503 outage during joining replica hydration -> automatic P2P fallback!
		loglet.PruneThrough(cp3.Metadata.Watermark.Index)
		backend.always503.Store(true)
		p2pFallback := &countingP2PSource{leaderHost: leader}

		objSrc := virtuallog.NewObjStoreRangeSnapshotSource(virtuallog.ObjStoreRangeSnapshotSourceConfig{
			Backend:            backend,
			Prefix:             prefix,
			HydrateConcurrency: 4,
			MaxRetries:         2,
			RetryBaseDelay:     5 * time.Millisecond,
			Fallback:           p2pFallback,
			World:              w,
		})

		joiner, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID:            partID,
			OwnerID:                "joiner",
			SharedDB:               joinerDB,
			RangeBounds:            &bounds,
			RangeEpoch:             4,
			RangeSnapshotSource:    objSrc,
			Loglet:                 loglet,
			ApplyFunc:              rangeKVApplyFunc,
			AllowNoSnapshotBackend: true,
			World:                  w,
		}, virtuallog.ReplicaOptions{AutoStartTailing: false})
		if err != nil {
			t.Fatalf("joiner OpenReplicaHost during S3 503 outage should fall back to P2P: %v", err)
		}
		defer func() { _ = joiner.Close() }()

		if p2pFallback.calls.Load() != 1 || p2pFallback.bytesServed.Load() == 0 {
			t.Fatalf("expected P2P fallback to serve 1 snapshot, got calls=%d bytes=%d", p2pFallback.calls.Load(), p2pFallback.bytesServed.Load())
		}
		if objSrc.FallbackHydrations() != 1 || objSrc.TransientErrors() == 0 {
			t.Fatalf("expected fallback=1 transient>0, got fallback=%d transient=%d", objSrc.FallbackHydrations(), objSrc.TransientErrors())
		}
		if got, err := joinerDB.Get([]byte("k00/item-069")); err != nil || !strings.HasPrefix(string(got), "v3-069-") {
			t.Fatalf("joiner missing post-fallback key k00/item-069: got=%q err=%v", string(got), err)
		}
		mark503Fallback()

		// After S3 recovers from 503, verify a fresh node hydrates cleanly from S3
		// even after both GC sweeps ran!
		backend.always503.Store(false)
		postGCDB := openTestSharedDB(t, "dst-post-gc")
		p2pDisabled := &countingP2PSource{leaderHost: leader}
		p2pDisabled.disabled.Store(true)
		postGCSrc := virtuallog.NewObjStoreRangeSnapshotSource(virtuallog.ObjStoreRangeSnapshotSourceConfig{
			Backend:            backend,
			Prefix:             prefix,
			HydrateConcurrency: 4,
			Fallback:           p2pDisabled,
			World:              w,
		})
		postGCJoiner, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID:            partID,
			OwnerID:                "post-gc-joiner",
			SharedDB:               postGCDB,
			RangeBounds:            &bounds,
			RangeEpoch:             4,
			RangeSnapshotSource:    postGCSrc,
			Loglet:                 loglet,
			ApplyFunc:              rangeKVApplyFunc,
			AllowNoSnapshotBackend: true,
			World:                  w,
		}, virtuallog.ReplicaOptions{AutoStartTailing: false})
		if err != nil {
			t.Fatalf("post-GC S3 hydration failed: %v", err)
		}
		defer func() { _ = postGCJoiner.Close() }()
		if p2pDisabled.calls.Load() != 0 {
			t.Fatalf("expected 0 P2P calls on post-GC S3 hydration, got %d", p2pDisabled.calls.Load())
		}
		if got, err := postGCDB.Get([]byte("k00/item-069")); err != nil || !strings.HasPrefix(string(got), "v3-069-") {
			t.Fatalf("post-GC joiner missing k00/item-069: got=%q err=%v", string(got), err)
		}
		markPostGCHydrate()
	})
}

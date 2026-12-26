package dr

import (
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

	"github.com/tree-db/treedb-distributed/hlc"
)

// barrierMirrorBackend wraps a ConditionalBackend so object blob PUTs can
// verify that multiple MirrorRangeSnapshot calls execute in parallel without
// blocking each other on AsyncWALShipper.flushMu.
type barrierMirrorBackend struct {
	*objstore.MemoryBackend
	inFlight    atomic.Int32
	maxInFlight atomic.Int32
	putDelay    time.Duration
}

func (b *barrierMirrorBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	if strings.Contains(key, "/objects/") {
		cur := b.inFlight.Add(1)
		for {
			prev := b.maxInFlight.Load()
			if cur <= prev || b.maxInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}
		time.Sleep(b.putDelay)
		b.inFlight.Add(-1)
	}
	return b.MemoryBackend.Put(ctx, key, data, contentType)
}

func TestAsyncWALShipper_MirrorRangeSnapshot_ParallelAcrossRanges(t *testing.T) {
	ctx := context.Background()
	primary := objstore.NewMemoryBackend()
	drBack := &barrierMirrorBackend{
		MemoryBackend: objstore.NewMemoryBackend(),
		putDelay:      25 * time.Millisecond,
	}

	shipper, err := NewAsyncWALShipper(ShipperConfig{
		PrimaryBackend:    primary,
		DRBackend:         drBack,
		Prefix:            "dr-par",
		ClusterID:         "c1",
		Region:            "us-east",
		DRGeneration:      1,
		ConsensusEpoch:    1,
		MirrorConcurrency: 1,
	})
	if err != nil {
		t.Fatalf("NewAsyncWALShipper: %v", err)
	}
	defer func() { _ = shipper.Close() }()

	const numRanges = 6
	baseTS := hlc.Timestamp{WallTime: time.Now().UnixNano(), Logical: 1}
	root := t.TempDir()
	for i := 0; i < numRanges; i++ {
		rid := fmt.Sprintf("r-%02d", i)
		dir := filepath.Join(root, rid)
		db, err := treedb.Open(treedb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("open %s: %v", rid, err)
		}
		if err := db.Set([]byte(fmt.Sprintf("%s/k1", rid)), []byte(strings.Repeat("v", 256))); err != nil {
			_ = db.Close()
			t.Fatalf("set %s: %v", rid, err)
		}
		if err := db.Checkpoint(); err != nil {
			_ = db.Close()
			t.Fatalf("checkpoint %s: %v", rid, err)
		}
		rangePrefix := RangeSnapshotPrefix("dr-par", rid)
		man, err := objstore.StageIncrementalSnapshot(ctx, db, dir, primary, rangePrefix, nil, objstore.PublishOptions{
			SnapshotID:     fmt.Sprintf("snap-%s", rid),
			PartitionID:    rid,
			ConsensusEpoch: 1,
		})
		_ = db.Close()
		if err != nil {
			t.Fatalf("StageIncrementalSnapshot %s: %v", rid, err)
		}
		if _, err := objstore.PublishManifestConditional(ctx, primary, rangePrefix, man, ""); err != nil {
			t.Fatalf("PublishManifestConditional %s: %v", rid, err)
		}
		if err := shipper.RegisterRange(ctx, RangeBounds{RangeID: rid}, baseTS); err != nil {
			t.Fatalf("RegisterRange %s: %v", rid, err)
		}
	}

	var wg sync.WaitGroup
	errCh := make(chan error, numRanges)
	for i := 0; i < numRanges; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			rid := fmt.Sprintf("r-%02d", idx)
			if _, err := shipper.MirrorRangeSnapshot(ctx, rid, baseTS); err != nil {
				errCh <- fmt.Errorf("mirror %s: %w", rid, err)
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	if got := drBack.maxInFlight.Load(); got < 2 {
		t.Fatalf("expected concurrent object PUTs across ranges (maxInFlight >= 2), got %d (flushMu still serialized network copy)", got)
	}
	t.Logf("observed max concurrent range snapshot blob PUTs across %d ranges: %d", numRanges, drBack.maxInFlight.Load())
}

// pauseOnceMirrorBackend pauses the first object blob PUT for targetRange so a
// test can advance the cluster DRGeneration and trigger a fence on another range
// while the first range is mid-copy, verifying publishMirrorPointer blocks the
// post-fence pointer CAS cleanly.
type pauseOnceMirrorBackend struct {
	*objstore.MemoryBackend
	targetRange string
	entered     chan struct{}
	release     chan struct{}
	once        sync.Once
}

func (b *pauseOnceMirrorBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	if strings.Contains(key, "/"+b.targetRange+"/objects/") {
		b.once.Do(func() {
			close(b.entered)
			<-b.release
		})
	}
	return b.MemoryBackend.Put(ctx, key, data, contentType)
}

func TestAsyncWALShipper_MirrorRangeSnapshot_SerializesFenceWithPointerPublish(t *testing.T) {
	ctx := context.Background()
	primary := objstore.NewMemoryBackend()
	drBack := &pauseOnceMirrorBackend{
		MemoryBackend: objstore.NewMemoryBackend(),
		targetRange:   "r-00",
		entered:       make(chan struct{}),
		release:       make(chan struct{}),
	}

	shipper, err := NewAsyncWALShipper(ShipperConfig{
		PrimaryBackend:    primary,
		DRBackend:         drBack,
		Prefix:            "dr-fence",
		ClusterID:         "c1",
		Region:            "us-east",
		DRGeneration:      1,
		ConsensusEpoch:    1,
		MirrorConcurrency: 1,
	})
	if err != nil {
		t.Fatalf("NewAsyncWALShipper: %v", err)
	}
	defer func() { _ = shipper.Close() }()

	baseTS := hlc.Timestamp{WallTime: time.Now().UnixNano(), Logical: 1}
	root := t.TempDir()
	for _, rid := range []string{"r-00", "r-01"} {
		dir := filepath.Join(root, rid)
		db, err := treedb.Open(treedb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("open %s: %v", rid, err)
		}
		if err := db.Set([]byte(rid+"/k1"), []byte(strings.Repeat("x", 256))); err != nil {
			_ = db.Close()
			t.Fatalf("set %s: %v", rid, err)
		}
		if err := db.Checkpoint(); err != nil {
			_ = db.Close()
			t.Fatalf("checkpoint %s: %v", rid, err)
		}
		rangePrefix := RangeSnapshotPrefix("dr-fence", rid)
		man, err := objstore.StageIncrementalSnapshot(ctx, db, dir, primary, rangePrefix, nil, objstore.PublishOptions{
			SnapshotID:     "snap-" + rid,
			PartitionID:    rid,
			ConsensusEpoch: 1,
		})
		_ = db.Close()
		if err != nil {
			t.Fatalf("stage %s: %v", rid, err)
		}
		if _, err := objstore.PublishManifestConditional(ctx, primary, rangePrefix, man, ""); err != nil {
			t.Fatalf("publish %s: %v", rid, err)
		}
		if err := shipper.RegisterRange(ctx, RangeBounds{RangeID: rid}, baseTS); err != nil {
			t.Fatalf("RegisterRange %s: %v", rid, err)
		}
	}

	var releaseOnce sync.Once
	releasePause := func() {
		releaseOnce.Do(func() { close(drBack.release) })
	}
	t.Cleanup(releasePause)

	r0Done := make(chan error, 1)
	go func() {
		_, merr := shipper.MirrorRangeSnapshot(ctx, "r-00", baseTS)
		r0Done <- merr
	}()

	// Wait until r-00 has passed its initial pre-copy fence check and is mid-blob copy.
	select {
	case <-drBack.entered:
	case err := <-r0Done:
		t.Fatalf("r-00 returned before reaching upload hook: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for r-00 upload hook")
	}

	// Advance the remote DR epoch generation to simulate failover, then trip
	// local fencing via r-01.
	epochKey := joinKey("dr-fence", clusterEpochRelKey)
	raw, etag, err := drBack.GetWithETag(ctx, epochKey)
	if err != nil {
		t.Fatalf("GetWithETag epoch: %v", err)
	}
	var ep DREpochManifest
	if err := json.Unmarshal(raw, &ep); err != nil {
		t.Fatalf("unmarshal epoch: %v", err)
	}
	ep.DRGeneration = 2
	updated, err := json.Marshal(&ep)
	if err != nil {
		t.Fatalf("marshal epoch: %v", err)
	}
	if _, err := drBack.PutIfMatch(ctx, epochKey, updated, "application/json", etag); err != nil {
		t.Fatalf("advance DRGeneration: %v", err)
	}

	r1Done := make(chan error, 1)
	go func() {
		_, merr := shipper.MirrorRangeSnapshot(ctx, "r-01", baseTS)
		r1Done <- merr
	}()
	select {
	case err := <-r1Done:
		if !errors.Is(err, ErrFenced) {
			t.Fatalf("r-01 MirrorRangeSnapshot err=%v, want ErrFenced", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for r-01 MirrorRangeSnapshot (flushMu blocked by paused r-00)")
	}
	if !shipper.IsFenced() {
		t.Fatalf("expected shipper to be fenced after r-01 detected DRGeneration=2")
	}

	// Release r-00; its pointer manifest publish MUST fail closed with ErrFenced
	// and must not write r-00's pointer manifest to DRBackend.
	releasePause()
	select {
	case err := <-r0Done:
		if !errors.Is(err, ErrFenced) {
			t.Fatalf("r-00 MirrorRangeSnapshot err=%v, want ErrFenced", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for r-00 MirrorRangeSnapshot after releasing pause")
	}
	ptrKey := joinKey(RangeSnapshotPrefix("dr-fence", "r-00"), objstore.DefaultManifestFileName)
	if _, err := drBack.Stat(ctx, ptrKey); !errors.Is(err, objstore.ErrNotFound) {
		t.Fatalf("fenced r-00 unexpectedly published snapshot pointer %q (stat err=%v)", ptrKey, err)
	}
}

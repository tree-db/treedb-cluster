package dr

import (
	"context"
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

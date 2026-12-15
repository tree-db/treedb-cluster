package s3cas_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"treedb.dev/objstore"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-cluster/loglet/s3cas"
	"github.com/tree-db/treedb-cluster/virtuallog"
)

func TestS3CAS_KeyLayoutMicroBatchAndSeal(t *testing.T) {
	ctx := context.Background()
	backend := objstore.NewMemoryBackend()
	const prefix = "tenant/p7"

	if got := s3cas.EpochManifestKey(prefix); got != "tenant/p7/wal/epoch_manifest.json" {
		t.Fatalf("EpochManifestKey = %q", got)
	}
	if got := s3cas.SegmentKey(prefix, 3, 10, 15); got != "tenant/p7/wal/e00000000000000000003/i00000000000000000010-00000000000000000015.wal" {
		t.Fatalf("SegmentKey = %q", got)
	}

	l, err := s3cas.Open(ctx, s3cas.Config{
		PartitionID: "p7",
		Epoch:       1,
		OwnerID:     "owner-1",
		Prefix:      prefix,
		Backend:     backend,
		BatchWindow: 15 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = l.Close() }()

	// Concurrent appends within BatchWindow should micro-batch cleanly into fewer
	// segments than total appends, preserving strictly contiguous indices.
	const n = 8
	var wg sync.WaitGroup
	errs := make(chan error, n)
	indices := make(chan uint64, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			wm, aerr := l.Append(ctx, replication.CommandEnvelope{
				Watermark:      replication.Watermark{PartitionID: "p7", Epoch: 1},
				IdempotencyKey: fmt.Sprintf("mb-%d", i),
				Payload:        []byte(fmt.Sprintf("val-%d", i)),
			})
			if aerr != nil {
				errs <- aerr
				return
			}
			indices <- wm.Index
		}(i)
	}
	wg.Wait()
	close(errs)
	close(indices)

	for err := range errs {
		t.Fatalf("concurrent Append error: %v", err)
	}
	seen := make(map[uint64]bool, n)
	for idx := range indices {
		seen[idx] = true
	}
	if len(seen) != n {
		t.Fatalf("expected %d distinct indices, got %d", n, len(seen))
	}
	for i := uint64(1); i <= n; i++ {
		if !seen[i] {
			t.Fatalf("missing index %d in micro-batch", i)
		}
	}

	// Verify all WAL objects live under <prefix>/wal/...
	page, err := backend.List(ctx, prefix+"/wal/", "", 100)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	segCount := 0
	for _, obj := range page.Objects {
		if !strings.HasPrefix(obj.Key, prefix+"/wal/") {
			t.Fatalf("unexpected WAL key outside prefix/wal/: %q", obj.Key)
		}
		if strings.HasSuffix(obj.Key, ".wal") {
			segCount++
		}
	}
	if segCount == 0 {
		t.Fatalf("expected at least 1 immutable .wal segment")
	}

	// Seal epoch and verify subsequent appends return ErrEpochSealed.
	lastIdx, err := l.Seal(ctx)
	if err != nil || lastIdx != n {
		t.Fatalf("Seal: lastIdx=%d err=%v (want %d)", lastIdx, err, n)
	}
	if _, err := l.Append(ctx, replication.CommandEnvelope{
		Watermark: replication.Watermark{PartitionID: "p7", Epoch: 1},
		Payload:   []byte("after-seal"),
	}); !errors.Is(err, virtuallog.ErrEpochSealed) {
		t.Fatalf("expected ErrEpochSealed after Seal, got %v", err)
	}
}

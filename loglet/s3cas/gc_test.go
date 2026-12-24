package s3cas_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"treedb.dev/objstore"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/loglet/s3cas"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

func TestPruneWALBefore_MultiEpochNonWALImmunityAndColdRecovery(t *testing.T) {
	ctx := context.Background()
	backend := objstore.NewMemoryBackend()
	const prefix = "tenant/p-gc"

	// Epoch 1: append 4 records in two batches and seal.
	l1, err := s3cas.Open(ctx, s3cas.Config{
		PartitionID: "p-gc",
		Epoch:       1,
		OwnerID:     "owner-1",
		Prefix:      prefix,
		Backend:     backend,
	})
	if err != nil {
		t.Fatalf("Open epoch 1: %v", err)
	}
	if _, err := l1.AppendBatch(ctx, []replication.CommandEnvelope{
		{Watermark: replication.Watermark{PartitionID: "p-gc", Epoch: 1}, Payload: []byte("e1-1")},
		{Watermark: replication.Watermark{PartitionID: "p-gc", Epoch: 1}, Payload: []byte("e1-2")},
	}); err != nil {
		t.Fatalf("AppendBatch e1 #1: %v", err)
	}
	if _, err := l1.AppendBatch(ctx, []replication.CommandEnvelope{
		{Watermark: replication.Watermark{PartitionID: "p-gc", Epoch: 1}, Payload: []byte("e1-3")},
		{Watermark: replication.Watermark{PartitionID: "p-gc", Epoch: 1}, Payload: []byte("e1-4")},
	}); err != nil {
		t.Fatalf("AppendBatch e1 #2: %v", err)
	}
	if _, err := l1.Seal(ctx); err != nil {
		t.Fatalf("Seal epoch 1: %v", err)
	}
	if err := l1.Close(); err != nil {
		t.Fatalf("Close epoch 1: %v", err)
	}

	// Epoch 2: append 6 records across 3 distinct 2-record segments:
	//   seg1: i1-2 (will be pruned when durableWM.Index=3)
	//   seg2: i3-4 (straddles durableWM.Index=3 -> MUST be kept!)
	//   seg3: i5-6 (strictly newer -> MUST be kept!)
	l2, err := s3cas.Open(ctx, s3cas.Config{
		PartitionID: "p-gc",
		Epoch:       2,
		OwnerID:     "owner-2",
		Prefix:      prefix,
		Backend:     backend,
	})
	if err != nil {
		t.Fatalf("Open epoch 2: %v", err)
	}
	for batchIdx := 0; batchIdx < 3; batchIdx++ {
		if _, err := l2.AppendBatch(ctx, []replication.CommandEnvelope{
			{Watermark: replication.Watermark{PartitionID: "p-gc", Epoch: 2}, Payload: []byte(fmt.Sprintf("e2-%d", batchIdx*2+1))},
			{Watermark: replication.Watermark{PartitionID: "p-gc", Epoch: 2}, Payload: []byte(fmt.Sprintf("e2-%d", batchIdx*2+2))},
		}); err != nil {
			t.Fatalf("AppendBatch e2 #%d: %v", batchIdx+1, err)
		}
	}
	if err := l2.Close(); err != nil {
		t.Fatalf("Close epoch 2: %v", err)
	}

	// Plant non-WAL and malformed keys under <prefix>/wal/ that MUST NOT be deleted.
	immuneKeys := []string{
		prefix + "/wal/notes.txt",
		prefix + "/wal/e00000000000000000001/readme.txt",
		prefix + "/wal/e00000000000000000001/i0-5.wal",
		prefix + "/wal/e00000000000000000001/i5-3.wal",
		prefix + "/wal/e00000000000000000001/sub/i1-2.wal",
		prefix + "/wal/e00000000000000000000/i1-2.wal",
		prefix + "/wal/e+1/i1-2.wal",
		prefix + "/wal/e1/i1-2-zzzz.wal",
	}
	for _, k := range immuneKeys {
		if err := backend.Put(ctx, k, []byte("keep-me"), "application/octet-stream"); err != nil {
			t.Fatalf("Put(%q): %v", k, err)
		}
	}

	// Also plant an explicit nonce=0 epoch-1 segment to verify nonce-less parsing.
	noNonceE1Key := s3cas.SegmentKey(prefix, 1, 99, 100, 0)
	if err := backend.Put(ctx, noNonceE1Key, []byte("old-no-nonce-seg"), "application/octet-stream"); err != nil {
		t.Fatalf("Put(%q): %v", noNonceE1Key, err)
	}

	stats, err := s3cas.PruneWALBefore(ctx, backend, prefix, replication.Watermark{
		PartitionID: "p-gc",
		Epoch:       2,
		Index:       3,
	})
	if err != nil {
		t.Fatalf("PruneWALBefore: %v", err)
	}

	// Expected deleted: 2 epoch-1 segments + 1 no-nonce epoch-1 segment + 1 epoch-2 segment (i1-2) = 4.
	if stats.Deleted != 4 {
		t.Fatalf("stats.Deleted = %d, want 4 (stats=%+v)", stats.Deleted, stats)
	}
	if stats.Listed != stats.Deleted+stats.Skipped {
		t.Fatalf("Listed (%d) != Deleted (%d) + Skipped (%d)", stats.Listed, stats.Deleted, stats.Skipped)
	}
	if stats.BytesFreed <= 0 {
		t.Fatalf("expected BytesFreed > 0, got %d", stats.BytesFreed)
	}

	// Verify epoch_manifest.json, sealed_epoch_1.json, and all immune keys survive.
	mustSurvive := append([]string{
		s3cas.EpochManifestKey(prefix),
		s3cas.SealedEpochManifestKey(prefix, 1),
	}, immuneKeys...)
	for _, k := range mustSurvive {
		if _, err := backend.Stat(ctx, k); err != nil {
			t.Fatalf("expected protected key %q to survive WAL pruning, got %v", k, err)
		}
	}

	// Verify no-nonce old segment was deleted.
	if _, err := backend.Stat(ctx, noNonceE1Key); !errors.Is(err, objstore.ErrNotFound) {
		t.Fatalf("expected %q to be deleted, got err=%v", noNonceE1Key, err)
	}

	// Cold recovery above durableWM.Index=3 (fromIndex=4) must return records 4, 5, 6 cleanly.
	ro, err := s3cas.Open(ctx, s3cas.Config{
		PartitionID: "p-gc",
		Epoch:       2,
		Prefix:      prefix,
		Backend:     backend,
		ReadOnly:    true,
	})
	if err != nil {
		t.Fatalf("Open ReadOnly epoch 2: %v", err)
	}
	defer func() { _ = ro.Close() }()

	recs, err := ro.ReadRange(ctx, 4, 0)
	if err != nil {
		t.Fatalf("ReadRange(from=4) after prune: %v", err)
	}
	if len(recs) != 3 {
		t.Fatalf("got %d records, want 3 (indices 4,5,6)", len(recs))
	}
	for i, wantIdx := range []uint64{4, 5, 6} {
		wantPayload := fmt.Sprintf("e2-%d", wantIdx)
		if recs[i].Watermark.Index != wantIdx || string(recs[i].Payload) != wantPayload {
			t.Fatalf("rec[%d] = (idx=%d payload=%q), want (idx=%d payload=%q)",
				i, recs[i].Watermark.Index, string(recs[i].Payload), wantIdx, wantPayload)
		}
	}
}

type pagedListBackend struct {
	*objstore.MemoryBackend
	pageSize int
	listCall int
}

func (b *pagedListBackend) List(ctx context.Context, prefix, cursor string, _ int) (objstore.ListPage, error) {
	b.listCall++
	return b.MemoryBackend.List(ctx, prefix, cursor, b.pageSize)
}

func TestPruneWALBefore_PaginatedListing(t *testing.T) {
	ctx := context.Background()
	mem := objstore.NewMemoryBackend()
	const prefix = "cluster/p-paged"

	// Create 7 WAL segments across epochs 1 and 2 + epoch_manifest.json.
	if err := mem.Put(ctx, s3cas.EpochManifestKey(prefix), []byte(`{"version":1}`), "application/json"); err != nil {
		t.Fatalf("Put manifest: %v", err)
	}
	for i := uint64(1); i <= 4; i++ {
		k := s3cas.SegmentKey(prefix, 1, i, i, i)
		if err := mem.Put(ctx, k, []byte("e1-seg"), "application/octet-stream"); err != nil {
			t.Fatalf("Put %q: %v", k, err)
		}
	}
	for i := uint64(1); i <= 3; i++ {
		k := s3cas.SegmentKey(prefix, 2, i, i, i)
		if err := mem.Put(ctx, k, []byte("e2-seg"), "application/octet-stream"); err != nil {
			t.Fatalf("Put %q: %v", k, err)
		}
	}

	paged := &pagedListBackend{MemoryBackend: mem, pageSize: 2}
	stats, err := s3cas.PruneWALBefore(ctx, paged, prefix, replication.Watermark{
		PartitionID: "p-paged",
		Epoch:       2,
		Index:       2,
	})
	if err != nil {
		t.Fatalf("PruneWALBefore paginated: %v", err)
	}
	if paged.listCall < 4 {
		t.Fatalf("expected >= 4 paginated List calls with pageSize=2, got %d", paged.listCall)
	}
	// 4 from epoch 1 + 2 from epoch 2 (i1, i2) = 6 deleted; epoch_manifest + e2/i3 = 2 skipped.
	if stats.Listed != 8 || stats.Deleted != 6 || stats.Skipped != 2 {
		t.Fatalf("unexpected paginated stats: %+v", stats)
	}

	// Verify only epoch_manifest.json and e2/i3 remain.
	rem, err := mem.List(ctx, prefix+"/wal/", "", 100)
	if err != nil {
		t.Fatalf("List remaining: %v", err)
	}
	if len(rem.Objects) != 2 {
		t.Fatalf("expected 2 remaining objects, got %d: %+v", len(rem.Objects), rem.Objects)
	}
}

type brokenCursorBackend struct {
	*objstore.MemoryBackend
	mode  string
	calls int
}

func (b *brokenCursorBackend) List(_ context.Context, prefix, cursor string, _ int) (objstore.ListPage, error) {
	b.calls++
	switch b.mode {
	case "empty":
		return objstore.ListPage{
			Objects:    []objstore.ObjectEntry{{Key: s3cas.SegmentKey(strings.TrimSuffix(prefix, "/wal/"), 1, 1, 1, 1), Size: 10}},
			Truncated:  true,
			NextCursor: "",
		}, nil
	case "same":
		return objstore.ListPage{
			Objects:    []objstore.ObjectEntry{{Key: s3cas.SegmentKey(strings.TrimSuffix(prefix, "/wal/"), 1, 1, 1, 1), Size: 10}},
			Truncated:  true,
			NextCursor: cursor,
		}, nil
	default: // cycle
		next := "tok-a"
		if cursor == "tok-a" {
			next = "tok-b"
		} else if cursor == "tok-b" {
			next = "tok-a"
		}
		return objstore.ListPage{
			Objects:    []objstore.ObjectEntry{{Key: s3cas.SegmentKey(strings.TrimSuffix(prefix, "/wal/"), 1, 1, 1, 1), Size: 10}},
			Truncated:  true,
			NextCursor: next,
		}, nil
	}
}

func TestPruneWALBefore_CursorGuardsFailClosedWithoutDeletions(t *testing.T) {
	ctx := context.Background()
	const prefix = "cluster/p-cursor"
	segKey := s3cas.SegmentKey(prefix, 1, 1, 1, 1)

	for _, mode := range []string{"empty", "same", "cycle"} {
		t.Run(mode, func(t *testing.T) {
			mem := objstore.NewMemoryBackend()
			if err := mem.Put(ctx, segKey, []byte("payload"), "application/octet-stream"); err != nil {
				t.Fatalf("Put: %v", err)
			}
			b := &brokenCursorBackend{MemoryBackend: mem, mode: mode}
			stats, err := s3cas.PruneWALBefore(ctx, b, prefix, replication.Watermark{
				PartitionID: "p-cursor",
				Epoch:       2,
				Index:       1,
			})
			if err == nil {
				t.Fatalf("expected cursor guard error for mode=%s", mode)
			}
			if stats.Deleted != 0 {
				t.Fatalf("expected 0 deletions on list failure, got %d", stats.Deleted)
			}
			if _, statErr := mem.Stat(ctx, segKey); statErr != nil {
				t.Fatalf("segment should not have been deleted on list error: %v", statErr)
			}
		})
	}
}

// backendWithoutListDelete implements only objstore.Backend (no ListBackend/DeleteBackend).
type backendWithoutListDelete struct {
	inner objstore.Backend
}

func (b *backendWithoutListDelete) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return b.inner.Put(ctx, key, data, contentType)
}
func (b *backendWithoutListDelete) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}
func (b *backendWithoutListDelete) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, offset, length)
}
func (b *backendWithoutListDelete) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return b.inner.Stat(ctx, key)
}

func TestPruneWALBefore_ValidationAndUnsupportedBackend(t *testing.T) {
	ctx := context.Background()
	mem := objstore.NewMemoryBackend()

	if _, err := s3cas.PruneWALBefore(ctx, nil, "p/1", replication.Watermark{Epoch: 1, Index: 1}); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("nil backend: want ErrInvalidConfig, got %v", err)
	}
	if _, err := s3cas.PruneWALBefore(ctx, mem, "", replication.Watermark{Epoch: 1, Index: 1}); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("empty prefix: want ErrInvalidConfig, got %v", err)
	}
	if _, err := s3cas.PruneWALBefore(ctx, mem, "bad/../prefix", replication.Watermark{Epoch: 1, Index: 1}); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("traversal prefix: want ErrInvalidConfig, got %v", err)
	}
	if _, err := s3cas.PruneWALBefore(ctx, mem, "p/1", replication.Watermark{Epoch: 0, Index: 5}); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("epoch 0: want ErrInvalidConfig, got %v", err)
	}

	plain := &backendWithoutListDelete{inner: mem}
	if _, err := s3cas.PruneWALBefore(ctx, plain, "p/1", replication.Watermark{Epoch: 1, Index: 1}); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("unsupported backend: want errors.ErrUnsupported, got %v", err)
	}
}

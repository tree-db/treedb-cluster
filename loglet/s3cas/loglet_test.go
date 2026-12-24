package s3cas_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"treedb.dev/objstore"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/loglet/s3cas"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

func TestS3CAS_KeyLayoutMicroBatchAndSeal(t *testing.T) {
	ctx := context.Background()
	backend := objstore.NewMemoryBackend()
	const prefix = "tenant/p7"

	if got := s3cas.EpochManifestKey(prefix); got != "tenant/p7/wal/epoch_manifest.json" {
		t.Fatalf("EpochManifestKey = %q", got)
	}
	if got := s3cas.SegmentKey(prefix, 3, 10, 15, 0); got != "tenant/p7/wal/e00000000000000000003/i00000000000000000010-00000000000000000015.wal" {
		t.Fatalf("SegmentKey(nonce=0) = %q", got)
	}
	if got := s3cas.SegmentKey(prefix, 3, 10, 15, 0xabcdef0123456789); got != "tenant/p7/wal/e00000000000000000003/i00000000000000000010-00000000000000000015-abcdef0123456789.wal" {
		t.Fatalf("SegmentKey(nonce!=0) = %q", got)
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

type hookBackend struct {
	*objstore.MemoryBackend
	onPutIfAbsent func(ctx context.Context, key string, data []byte, contentType string) (string, error, bool)
	onPutIfMatch  func(ctx context.Context, key string, data []byte, contentType, expectedETag string) (string, error, bool)
}

func (b *hookBackend) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	if b.onPutIfAbsent != nil {
		if etag, err, handled := b.onPutIfAbsent(ctx, key, data, contentType); handled {
			return etag, err
		}
	}
	return b.MemoryBackend.PutIfAbsent(ctx, key, data, contentType)
}

func (b *hookBackend) PutIfMatch(ctx context.Context, key string, data []byte, contentType, expectedETag string) (string, error) {
	if b.onPutIfMatch != nil {
		if etag, err, handled := b.onPutIfMatch(ctx, key, data, contentType, expectedETag); handled {
			return etag, err
		}
	}
	return b.MemoryBackend.PutIfMatch(ctx, key, data, contentType, expectedETag)
}

func TestS3CAS_AmbiguousPostWriteRetryFailsClosedWhenManifestAdvancedOrSealed(t *testing.T) {
	ctx := context.Background()
	errTransient := errors.New("transient 503")

	for _, tc := range []struct {
		name         string
		mutateRemote func(m *s3cas.EpochManifest)
		wantErr      error
	}{
		{
			name: "externally-sealed-after-ambiguous-write",
			mutateRemote: func(m *s3cas.EpochManifest) {
				m.Sealed = true
				m.SealedIndex = m.LastIndex
			},
			wantErr: virtuallog.ErrEpochSealed,
		},
		{
			name: "externally-advanced-index-after-ambiguous-write",
			mutateRemote: func(m *s3cas.EpochManifest) {
				m.LastIndex += 5
			},
			wantErr: virtuallog.ErrFenced,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := objstore.NewMemoryBackend()
			injected := false
			hb := &hookBackend{MemoryBackend: mem}
			hb.onPutIfMatch = func(pctx context.Context, key string, data []byte, ct, expectedETag string) (string, error, bool) {
				if !injected && strings.HasSuffix(key, "epoch_manifest.json") {
					injected = true
					// Commit caller's write, then immediately mutate remote manifest
					// externally and return a transient error to trigger retry.
					newETag, err := mem.PutIfMatch(pctx, key, data, ct, expectedETag)
					if err != nil {
						return "", err, true
					}
					var cur s3cas.EpochManifest
					if uerr := json.Unmarshal(data, &cur); uerr != nil {
						return "", uerr, true
					}
					tc.mutateRemote(&cur)
					mutRaw, _ := json.Marshal(cur)
					if _, perr := mem.PutIfMatch(pctx, key, mutRaw, ct, newETag); perr != nil {
						return "", perr, true
					}
					return "", errTransient, true
				}
				return "", nil, false
			}

			l, err := s3cas.Open(ctx, s3cas.Config{
				PartitionID:  "p-ambig",
				Epoch:        1,
				OwnerID:      "owner-1",
				Prefix:       "cluster/p-ambig",
				Backend:      hb,
				MaxRetries:   2,
				RetryBackoff: time.Millisecond,
			})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer func() { _ = l.Close() }()

			_, err = l.Append(ctx, replication.CommandEnvelope{
				Watermark:      replication.Watermark{PartitionID: "p-ambig", Epoch: 1},
				IdempotencyKey: "k1",
				Payload:        []byte("v1"),
			})
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("expected %v on diverged manifest retry, got %v", tc.wantErr, err)
			}
		})
	}
}

func TestS3CAS_CancelledBatchLeaderDoesNotFailHealthyPeer(t *testing.T) {
	mem := objstore.NewMemoryBackend()
	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	var calls int
	var mu sync.Mutex

	hb := &hookBackend{
		MemoryBackend: mem,
		onPutIfAbsent: func(pctx context.Context, key string, data []byte, ct string) (string, error, bool) {
			if strings.HasSuffix(key, ".wal") {
				mu.Lock()
				calls++
				c := calls
				mu.Unlock()
				if c == 1 {
					close(firstStarted)
					<-releaseFirst
				}
			}
			return "", nil, false
		},
	}

	l, err := s3cas.Open(context.Background(), s3cas.Config{
		PartitionID:     "p-cancel",
		Epoch:           1,
		OwnerID:         "owner-1",
		Prefix:          "cluster/p-cancel",
		Backend:         hb,
		MaxBatchRecords: 1,
		BatchWindow:     0,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = l.Close() }()

	leaderCtx, cancelLeader := context.WithCancel(context.Background())
	leaderDone := make(chan error, 1)
	go func() {
		_, aerr := l.Append(leaderCtx, replication.CommandEnvelope{
			Watermark: replication.Watermark{PartitionID: "p-cancel", Epoch: 1},
			Payload:   []byte("leader"),
		})
		leaderDone <- aerr
	}()

	<-firstStarted

	// Queue a healthy peer while batch 1 (leader) is in-flight so the peer
	// becomes a single-item batch 2 flushed by the leader goroutine.
	peerDone := make(chan error, 1)
	go func() {
		_, aerr := l.Append(context.Background(), replication.CommandEnvelope{
			Watermark: replication.Watermark{PartitionID: "p-cancel", Epoch: 1},
			Payload:   []byte("healthy-peer"),
		})
		peerDone <- aerr
	}()

	// Give peer goroutine time to enqueue into l.pending, then cancel leaderCtx
	// before releasing batch 1.
	time.Sleep(20 * time.Millisecond)
	cancelLeader()
	close(releaseFirst)

	if err := <-peerDone; err != nil {
		t.Fatalf("healthy peer single-item batch must NOT fail with leader's cancelled ctx, got: %v", err)
	}
	<-leaderDone

	recs, err := l.ReadRange(context.Background(), 1, 0)
	if err != nil {
		t.Fatalf("ReadRange: %v", err)
	}
	foundPeer := false
	for _, r := range recs {
		if string(r.Payload) == "healthy-peer" {
			foundPeer = true
		}
	}
	if !foundPeer {
		t.Fatalf("expected healthy-peer record to be durably committed, got %+v", recs)
	}
}

func TestS3CAS_TransientPutIfMatchFailureDoesNotSelfFenceOwner(t *testing.T) {
	ctx := context.Background()
	mem := objstore.NewMemoryBackend()
	errTransient := errors.New("transient manifest 503")

	var mu sync.Mutex
	failRemaining := 2 // exhausts MaxRetries=1 (1 initial + 1 retry)
	hb := &hookBackend{
		MemoryBackend: mem,
		onPutIfMatch: func(pctx context.Context, key string, data []byte, ct, expectedETag string) (string, error, bool) {
			if strings.HasSuffix(key, "epoch_manifest.json") {
				mu.Lock()
				if failRemaining > 0 {
					failRemaining--
					mu.Unlock()
					return "", errTransient, true
				}
				mu.Unlock()
			}
			return "", nil, false
		},
	}

	l, err := s3cas.Open(ctx, s3cas.Config{
		PartitionID:  "p-orphan",
		Epoch:        1,
		OwnerID:      "owner-1",
		Prefix:       "cluster/p-orphan",
		Backend:      hb,
		MaxRetries:   1,
		RetryBackoff: time.Millisecond,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = l.Close() }()

	// First append writes an immutable WAL segment via PutIfAbsent, then
	// exhausts PutIfMatch retries on transient 503s (leaving an orphan segment).
	_, err = l.Append(ctx, replication.CommandEnvelope{
		Watermark: replication.Watermark{PartitionID: "p-orphan", Epoch: 1},
		Payload:   []byte("attempt-1"),
	})
	if !errors.Is(err, errTransient) {
		t.Fatalf("expected transient error on attempt 1, got %v", err)
	}

	// Subsequent append by the SAME healthy owner MUST succeed with a fresh
	// nonce segment key and MUST NOT self-fence on the orphaned segment key!
	wm, err := l.Append(ctx, replication.CommandEnvelope{
		Watermark: replication.Watermark{PartitionID: "p-orphan", Epoch: 1},
		Payload:   []byte("attempt-2"),
	})
	if err != nil {
		t.Fatalf("healthy owner self-fenced after transient PutIfMatch failure: %v", err)
	}
	if wm.Index != 1 {
		t.Fatalf("expected committed index 1 after orphan recovery, got %+v", wm)
	}

	recs, err := l.ReadRange(ctx, 1, 0)
	if err != nil {
		t.Fatalf("ReadRange: %v", err)
	}
	if len(recs) != 1 || string(recs[0].Payload) != "attempt-2" {
		t.Fatalf("unexpected committed records: %+v", recs)
	}
}

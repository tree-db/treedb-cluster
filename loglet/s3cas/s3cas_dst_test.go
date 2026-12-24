package s3cas_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
	"treedb.dev/objstore"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/loglet/s3cas"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

var errDSTTransient503 = errors.New("dst: simulated HTTP 503 Service Unavailable")

// faultingObjStore wraps objstore.MemoryBackend and injects deterministic
// transient 503 failures (before or after the underlying mutation) using w.Rand().
type faultingObjStore struct {
	inner *objstore.MemoryBackend

	mu         sync.Mutex
	failBefore float64
	failAfter  float64
	enabled    bool

	injectedBefore atomic.Int64
	injectedAfter  atomic.Int64
	conflicts412   atomic.Int64
}

func newFaultingObjStore(failBefore, failAfter float64) *faultingObjStore {
	return &faultingObjStore{
		inner:      objstore.NewMemoryBackend(),
		failBefore: failBefore,
		failAfter:  failAfter,
		enabled:    true,
	}
}

func (f *faultingObjStore) setEnabled(v bool) {
	f.mu.Lock()
	f.enabled = v
	f.mu.Unlock()
}

func (f *faultingObjStore) shouldFail(w *dst.World, prob float64) bool {
	if prob <= 0 || w == nil {
		return false
	}
	f.mu.Lock()
	on := f.enabled
	f.mu.Unlock()
	if !on {
		return false
	}
	return w.Rand().Float64() < prob
}

func (f *faultingObjStore) Put(ctx context.Context, key string, data []byte, contentType string) error {
	w := dst.FromContext(ctx)
	if w == nil {
		w = dst.Current()
	}
	if f.shouldFail(w, f.failBefore) {
		f.injectedBefore.Add(1)
		return errDSTTransient503
	}
	if err := f.inner.Put(ctx, key, data, contentType); err != nil {
		return err
	}
	if f.shouldFail(w, f.failAfter) {
		f.injectedAfter.Add(1)
		return errDSTTransient503
	}
	return nil
}

func (f *faultingObjStore) Get(ctx context.Context, key string) ([]byte, error) {
	w := dst.FromContext(ctx)
	if w == nil {
		w = dst.Current()
	}
	if f.shouldFail(w, f.failBefore) {
		f.injectedBefore.Add(1)
		return nil, errDSTTransient503
	}
	return f.inner.Get(ctx, key)
}

func (f *faultingObjStore) GetWithETag(ctx context.Context, key string) ([]byte, string, error) {
	w := dst.FromContext(ctx)
	if w == nil {
		w = dst.Current()
	}
	if f.shouldFail(w, f.failBefore) {
		f.injectedBefore.Add(1)
		return nil, "", errDSTTransient503
	}
	return f.inner.GetWithETag(ctx, key)
}

func (f *faultingObjStore) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	w := dst.FromContext(ctx)
	if w == nil {
		w = dst.Current()
	}
	if f.shouldFail(w, f.failBefore) {
		f.injectedBefore.Add(1)
		return nil, errDSTTransient503
	}
	return f.inner.GetRange(ctx, key, offset, length)
}

func (f *faultingObjStore) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	w := dst.FromContext(ctx)
	if w == nil {
		w = dst.Current()
	}
	if f.shouldFail(w, f.failBefore) {
		f.injectedBefore.Add(1)
		return objstore.ObjectMeta{}, errDSTTransient503
	}
	return f.inner.Stat(ctx, key)
}

func (f *faultingObjStore) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	w := dst.FromContext(ctx)
	if w == nil {
		w = dst.Current()
	}
	if f.shouldFail(w, f.failBefore) {
		f.injectedBefore.Add(1)
		return "", errDSTTransient503
	}
	etag, err := f.inner.PutIfAbsent(ctx, key, data, contentType)
	if err != nil {
		if errors.Is(err, objstore.ErrPreconditionFailed) {
			f.conflicts412.Add(1)
		}
		return "", err
	}
	if f.shouldFail(w, f.failAfter) {
		f.injectedAfter.Add(1)
		return "", errDSTTransient503
	}
	return etag, nil
}

func (f *faultingObjStore) PutIfMatch(ctx context.Context, key string, data []byte, contentType, expectedETag string) (string, error) {
	w := dst.FromContext(ctx)
	if w == nil {
		w = dst.Current()
	}
	if f.shouldFail(w, f.failBefore) {
		f.injectedBefore.Add(1)
		return "", errDSTTransient503
	}
	etag, err := f.inner.PutIfMatch(ctx, key, data, contentType, expectedETag)
	if err != nil {
		if errors.Is(err, objstore.ErrPreconditionFailed) {
			f.conflicts412.Add(1)
		}
		return "", err
	}
	if f.shouldFail(w, f.failAfter) {
		f.injectedAfter.Add(1)
		return "", errDSTTransient503
	}
	return etag, nil
}

func (f *faultingObjStore) List(ctx context.Context, prefix, cursor string, limit int) (objstore.ListPage, error) {
	return f.inner.List(ctx, prefix, cursor, limit)
}

func (f *faultingObjStore) Delete(ctx context.Context, key string) error {
	return f.inner.Delete(ctx, key)
}

func listAllKeys(ctx context.Context, b *objstore.MemoryBackend, prefix string) ([]string, error) {
	var keys []string
	cursor := ""
	for {
		page, err := b.List(ctx, prefix, cursor, 1000)
		if err != nil {
			return nil, err
		}
		for _, obj := range page.Objects {
			keys = append(keys, obj.Key)
		}
		if page.NextCursor == "" {
			return keys, nil
		}
		cursor = page.NextCursor
	}
}

func TestS3CAS_DST_ConcurrentAppendSealFaults(t *testing.T) {
	opts := dsttest.Options{
		Seeds: 500,
	}

	dsttest.Run(t, opts, func(h *dsttest.Harness) {
		appendSucceeded := h.Sometimes("append_succeeded")

		const (
			partID = "p-dst"
			epoch  = uint64(1)
			prefix = "tenant/p-dst"
		)

		store := newFaultingObjStore(0.08, 0.05)

		// Track every acknowledged write (wm.Index -> idempotencyKey/payload) across restarts.
		var (
			ackedMu sync.Mutex
			acked   = make(map[uint64]string)
			nextSeq atomic.Int64
		)

		checkStoreKeysAndReads := func(w *dst.World, label string, wantSeal bool) error {
			ctx := dst.WithWorld(context.Background(), w)
			// Temporarily disable fault injection for invariant verification.
			store.setEnabled(false)
			defer store.setEnabled(true)

			// Verify ALL objects live strictly under <prefix>/wal/ (GC safety invariant).
			keys, err := listAllKeys(ctx, store.inner, prefix+"/")
			if err != nil {
				return fmt.Errorf("%s: listAllKeys: %w", label, err)
			}
			for _, k := range keys {
				if !strings.HasPrefix(k, prefix+"/wal/") {
					return fmt.Errorf("%s: WAL object escaped GC-safe prefix %q: %q", label, prefix+"/wal/", k)
				}
			}

			// Open ReadOnly and inspect full log history.
			ro, err := s3cas.Open(ctx, s3cas.Config{
				PartitionID: partID,
				Epoch:       epoch,
				Prefix:      prefix,
				Backend:     store.inner,
				ReadOnly:    true,
				World:       w,
			})
			if err != nil {
				if errors.Is(err, objstore.ErrNotFound) {
					return nil
				}
				return fmt.Errorf("%s: Open ReadOnly: %w", label, err)
			}
			defer func() { _ = ro.Close() }()

			recs, err := ro.ReadRange(ctx, 1, 10000)
			if err != nil {
				return fmt.Errorf("%s: ReadRange: %w", label, err)
			}

			seenKeys := make(map[string]uint64, len(recs))
			byIdx := make(map[uint64]string, len(recs))
			for i, rec := range recs {
				wantIdx := uint64(i + 1)
				if rec.Watermark.Index != wantIdx {
					return fmt.Errorf("%s: non-contiguous index at pos %d: got %d want %d", label, i, rec.Watermark.Index, wantIdx)
				}
				if rec.Watermark.Epoch != epoch {
					return fmt.Errorf("%s: wrong epoch at idx %d: got %d want %d", label, wantIdx, rec.Watermark.Epoch, epoch)
				}
				if prev, dup := seenKeys[rec.IdempotencyKey]; dup {
					return fmt.Errorf("%s: duplicate idempotency key %q at indices %d and %d", label, rec.IdempotencyKey, prev, wantIdx)
				}
				seenKeys[rec.IdempotencyKey] = wantIdx
				byIdx[wantIdx] = string(rec.Payload)
			}

			ackedMu.Lock()
			for idx, payload := range acked {
				got, ok := byIdx[idx]
				if !ok {
					ackedMu.Unlock()
					return fmt.Errorf("%s: LOST acknowledged record at idx %d (payload=%q, logLen=%d)", label, idx, payload, len(recs))
				}
				if got != payload {
					ackedMu.Unlock()
					return fmt.Errorf("%s: CORRUPTED record at idx %d: got %q want %q", label, idx, got, payload)
				}
			}
			ackedMu.Unlock()

			if wantSeal {
				sealedKey := s3cas.SealedEpochManifestKey(prefix, epoch)
				raw, gerr := store.inner.Get(ctx, sealedKey)
				if gerr != nil {
					return fmt.Errorf("%s: missing sealed epoch manifest %q: %w", label, sealedKey, gerr)
				}
				var sm s3cas.EpochManifest
				if uerr := json.Unmarshal(raw, &sm); uerr != nil {
					return fmt.Errorf("%s: unmarshal sealed manifest: %w", label, uerr)
				}
				if !sm.Sealed {
					return fmt.Errorf("%s: sealed manifest does not have Sealed=true", label)
				}
				if sm.LastIndex != uint64(len(recs)) {
					return fmt.Errorf("%s: sealed manifest LastIndex=%d != read len=%d", label, sm.LastIndex, len(recs))
				}
			}
			return nil
		}

		h.Host("cluster", func(w *dst.World) {
			ctx := dst.WithWorld(context.Background(), w)
			const restarts = 3
			var sealed bool

			const ownerID = "writer-1"
			for r := 0; r < restarts && !sealed; r++ {
				l, err := s3cas.Open(ctx, s3cas.Config{
					PartitionID:         partID,
					Epoch:               epoch,
					OwnerID:             ownerID,
					Prefix:              prefix,
					Backend:             store,
					BatchWindow:         time.Duration(w.Rand().IntN(4)) * time.Millisecond,
					MaxBatchRecords:     4,
					MaxRetries:          4,
					RetryBackoff:        time.Millisecond,
					AutoCompactSegments: 3 + w.Rand().IntN(3),
					World:               w,
				})
				if err != nil {
					if errors.Is(err, virtuallog.ErrEpochSealed) {
						sealed = true
						break
					}
					continue
				}

				// Run 4 concurrent goroutines: 2 appenders + 1 reader/compactor + 1 concurrent sealer
				// (all running while fault injection remains enabled).
				const writers = 2
				workers := writers + 1
				runSealWorker := r == restarts-1 || w.Rand().IntN(3) == 0
				if runSealWorker {
					workers++
				}
				doneCh := dst.MakeChan[struct{}](w, workers)
				var (
					sealMu     dst.Mutex
					sealedIdx  uint64
					sealResult bool
				)

				for g := 0; g < writers; g++ {
					gID := g
					w.Go(func() {
						defer doneCh.Send(struct{}{})
						ops := 4 + w.Rand().IntN(4)
						for op := 0; op < ops; op++ {
							seq := nextSeq.Add(1)
							key := fmt.Sprintf("r%d-g%d-op%d-s%d", r, gID, op, seq)
							payload := fmt.Sprintf("payload-%s", key)
							env := replication.CommandEnvelope{
								Watermark:      replication.Watermark{PartitionID: partID, Epoch: epoch},
								IdempotencyKey: key,
								Payload:        []byte(payload),
							}
							var (
								wm   replication.Watermark
								aerr error
							)
							if w.Rand().IntN(4) == 0 {
								wms, berr := l.AppendBatch(ctx, []replication.CommandEnvelope{env})
								if berr == nil && len(wms) == 1 {
									wm = wms[0]
								}
								aerr = berr
							} else {
								wm, aerr = l.Append(ctx, env)
							}
							if aerr == nil {
								appendSucceeded()
								ackedMu.Lock()
								if prev, exists := acked[wm.Index]; exists && prev != payload {
									ackedMu.Unlock()
									h.Failf("duplicate conflicting ack at idx %d: %q vs %q", wm.Index, prev, payload)
									return
								}
								acked[wm.Index] = payload
								ackedMu.Unlock()
							} else if !errors.Is(aerr, errDSTTransient503) &&
								!errors.Is(aerr, virtuallog.ErrFenced) &&
								!errors.Is(aerr, virtuallog.ErrEpochSealed) &&
								!errors.Is(aerr, virtuallog.ErrStaleEpoch) {
								h.Failf("unexpected Append error: %v", aerr)
								return
							}
							if w.Rand().IntN(5) == 0 {
								w.Sleep(time.Millisecond)
							}
						}
					})
				}

				// Concurrent reader + occasional segment compaction.
				w.Go(func() {
					defer doneCh.Send(struct{}{})
					for i := 0; i < 4; i++ {
						// Snapshot acknowledged records before ReadRange so every
						// successful read is verified against durable prior acks.
						ackedMu.Lock()
						snap := make(map[uint64]string, len(acked))
						for k, v := range acked {
							snap[k] = v
						}
						ackedMu.Unlock()

						const readLimit = 100
						recs, rerr := l.ReadRange(ctx, 1, readLimit)
						if rerr != nil {
							if !errors.Is(rerr, errDSTTransient503) &&
								!errors.Is(rerr, virtuallog.ErrFenced) &&
								!errors.Is(rerr, virtuallog.ErrEpochSealed) &&
								!errors.Is(rerr, objstore.ErrNotFound) {
								h.Failf("unexpected ReadRange error: %v", rerr)
								return
							}
						} else {
							byIdx := make(map[uint64]string, len(recs))
							for j, rec := range recs {
								wantIdx := uint64(j + 1)
								if rec.Watermark.Index != wantIdx {
									h.Failf("concurrent ReadRange non-contiguous index at pos %d: got %d want %d", j, rec.Watermark.Index, wantIdx)
									return
								}
								byIdx[wantIdx] = string(rec.Payload)
							}
							for idx, wantPayload := range snap {
								if idx > readLimit {
									continue // beyond requested page limit
								}
								got, ok := byIdx[idx]
								if !ok || got != wantPayload {
									h.Failf("concurrent ReadRange missing/corrupt acked idx %d: ok=%v got=%q want=%q (recs=%d)", idx, ok, got, wantPayload, len(recs))
									return
								}
							}
						}
						if w.Rand().IntN(2) == 0 {
							_, _ = l.CompactSegments(ctx)
						}
						w.Sleep(time.Millisecond)
					}
				})

				if runSealWorker {
					w.Go(func() {
						defer doneCh.Send(struct{}{})
						w.Sleep(time.Duration(w.Rand().IntN(3)) * time.Millisecond)
						idx, serr := l.Seal(ctx)
						if serr == nil {
							sealMu.Lock()
							sealResult = true
							sealedIdx = idx
							sealMu.Unlock()
						} else if errors.Is(serr, virtuallog.ErrEpochSealed) {
							sealMu.Lock()
							sealResult = true
							sealMu.Unlock()
						}
					})
				}

				for i := 0; i < workers; i++ {
					doneCh.Recv()
				}

				sealMu.Lock()
				gotSeal := sealResult
				gotSealedIdx := sealedIdx
				sealMu.Unlock()
				if gotSeal {
					sealed = true
					if gotSealedIdx > 0 {
						ackedMu.Lock()
						for idx := range acked {
							if idx > gotSealedIdx {
								ackedMu.Unlock()
								h.Failf("acknowledged write idx %d exceeded concurrent Seal index %d", idx, gotSealedIdx)
								_ = l.Close()
								return
							}
						}
						ackedMu.Unlock()
					}
				}
				_ = l.Close()

				// Simulate crash recovery check between restarts.
				if err := checkStoreKeysAndReads(w, fmt.Sprintf("after-restart-%d", r), false); err != nil {
					h.Fail(err)
					return
				}
			}

			// Ensure epoch seals cleanly after faults heal and verify final invariants.
			store.setEnabled(false)
			if !sealed {
				l, err := s3cas.Open(ctx, s3cas.Config{
					PartitionID: partID,
					Epoch:       epoch,
					OwnerID:     "writer-1",
					Prefix:      prefix,
					Backend:     store.inner,
					World:       w,
				})
				if err == nil {
					if _, serr := l.Seal(ctx); serr != nil && !errors.Is(serr, virtuallog.ErrEpochSealed) {
						h.Failf("final Seal failed: %v", serr)
					}
					_ = l.Close()
				} else if !errors.Is(err, virtuallog.ErrEpochSealed) {
					h.Failf("final Open for Seal failed: %v", err)
				}
			}

			if err := checkStoreKeysAndReads(w, "final", true); err != nil {
				h.Fail(err)
			}
		})

		h.Final("wal_gc_safety_and_linearizability", func(w *dst.World) error {
			store.setEnabled(false)
			ctx := context.Background()
			keys, err := listAllKeys(ctx, store.inner, prefix+"/")
			if err != nil {
				return err
			}
			for _, k := range keys {
				if !strings.HasPrefix(k, prefix+"/wal/") {
					return fmt.Errorf("non-WAL key found under prefix: %q", k)
				}
			}
			return nil
		})
	})
}

func TestS3CAS_DST_CompetingWritersCAS(t *testing.T) {
	opts := dsttest.Options{
		Seeds: 500,
	}

	dsttest.Run(t, opts, func(h *dsttest.Harness) {
		competingAppendSucceeded := h.Sometimes("competing_append_succeeded")
		casConflictOrFenced := h.Sometimes("cas_conflict_or_fenced")

		const (
			partID = "p-race"
			epoch  = uint64(2)
			prefix = "tenant/p-race"
		)

		store := newFaultingObjStore(0.05, 0.04)

		var (
			ackedMu sync.Mutex
			acked   = make(map[uint64]string)
		)

		h.Host("cluster", func(w *dst.World) {
			ctx := dst.WithWorld(context.Background(), w)

			// 1. Distinct-owner fencing assertion: a rival owner MUST be fenced on Open.
			ownerA, err := s3cas.Open(ctx, s3cas.Config{
				PartitionID:  partID,
				Epoch:        epoch,
				OwnerID:      "owner-a",
				Prefix:       prefix,
				Backend:      store.inner,
				MaxRetries:   1,
				RetryBackoff: time.Millisecond,
				World:        w,
			})
			if err != nil {
				h.Failf("initial Open(owner-a) failed: %v", err)
				return
			}
			if _, rivalErr := s3cas.Open(ctx, s3cas.Config{
				PartitionID:  partID,
				Epoch:        epoch,
				OwnerID:      "owner-rival",
				Prefix:       prefix,
				Backend:      store.inner,
				MaxRetries:   1,
				RetryBackoff: time.Millisecond,
				World:        w,
			}); !errors.Is(rivalErr, virtuallog.ErrFenced) {
				_ = ownerA.Close()
				h.Failf("expected ErrFenced for rival owner, got %v", rivalErr)
				return
			}

			// 2. Same-owner split-brain CAS contention: close ownerA, then open two
			// live handles with the same OwnerID against the same initial manifest
			// ETag (fault-free setup) and race appends under fault injection.
			_ = ownerA.Close()
			store.setEnabled(false)
			h1, err1 := s3cas.Open(ctx, s3cas.Config{
				PartitionID:  partID,
				Epoch:        epoch,
				OwnerID:      "owner-a",
				Prefix:       prefix,
				Backend:      store,
				MaxRetries:   2,
				RetryBackoff: time.Millisecond,
				World:        w,
			})
			h2, err2 := s3cas.Open(ctx, s3cas.Config{
				PartitionID:  partID,
				Epoch:        epoch,
				OwnerID:      "owner-a",
				Prefix:       prefix,
				Backend:      store,
				MaxRetries:   2,
				RetryBackoff: time.Millisecond,
				World:        w,
			})
			if err1 != nil || err2 != nil {
				if h1 != nil {
					_ = h1.Close()
				}
				if h2 != nil {
					_ = h2.Close()
				}
				h.Failf("Open same-owner handles failed: err1=%v err2=%v", err1, err2)
				return
			}
			store.setEnabled(true)

			handles := []*s3cas.Loglet{h1, h2}
			var sawFencedOrConflict atomic.Bool
			done := dst.MakeChan[struct{}](w, 2)
			for wi := 0; wi < 2; wi++ {
				handleIdx := wi
				l := handles[wi]
				writerID := fmt.Sprintf("handle-%d", handleIdx)
				w.Go(func() {
					defer done.Send(struct{}{})
					defer func() { _ = l.Close() }()

					for op := 0; op < 6; op++ {
						key := fmt.Sprintf("%s-op%d", writerID, op)
						payload := fmt.Sprintf("val-%s", key)
						wm, aerr := l.Append(ctx, replication.CommandEnvelope{
							Watermark:      replication.Watermark{PartitionID: partID, Epoch: epoch},
							IdempotencyKey: key,
							Payload:        []byte(payload),
						})
						if aerr == nil {
							competingAppendSucceeded()
							ackedMu.Lock()
							if prev, exists := acked[wm.Index]; exists && prev != payload {
								ackedMu.Unlock()
								h.Failf("split-brain conflicting commit at idx %d: %q vs %q", wm.Index, prev, payload)
								return
							}
							acked[wm.Index] = payload
							ackedMu.Unlock()
						} else if errors.Is(aerr, virtuallog.ErrFenced) || errors.Is(aerr, virtuallog.ErrEpochSealed) {
							casConflictOrFenced()
							sawFencedOrConflict.Store(true)
						} else if !errors.Is(aerr, errDSTTransient503) {
							h.Failf("unexpected competing Append error: %v", aerr)
							return
						}
						if op == 3 && w.Rand().IntN(3) == 0 {
							_, _ = l.Seal(ctx)
						}
						w.Sleep(time.Millisecond)
					}
				})
			}

			done.Recv()
			done.Recv()

			// Whenever both handles attempted writes against the same initial manifest,
			// at least one HTTP 412 conflict or ErrFenced/ErrEpochSealed must occur
			// (unless every write on one handle failed with transient 503).
			if store.conflicts412.Load() == 0 && !sawFencedOrConflict.Load() && len(acked) >= 2 {
				h.Failf("expected HTTP 412 CAS conflict or ErrFenced between same-owner handles (acked=%d)", len(acked))
				return
			}

			// Heal faults and verify strict linearizable state.
			store.setEnabled(false)
			ro, err := s3cas.Open(ctx, s3cas.Config{
				PartitionID: partID,
				Epoch:       epoch,
				Prefix:      prefix,
				Backend:     store.inner,
				ReadOnly:    true,
				World:       w,
			})
			if err != nil {
				if errors.Is(err, objstore.ErrNotFound) {
					return
				}
				h.Failf("ReadOnly Open failed: %v", err)
				return
			}
			defer func() { _ = ro.Close() }()

			recs, err := ro.ReadRange(ctx, 1, 1000)
			if err != nil {
				h.Failf("ReadRange failed: %v", err)
				return
			}

			byIdx := make(map[uint64]string, len(recs))
			seen := make(map[string]uint64, len(recs))
			for i, rec := range recs {
				want := uint64(i + 1)
				if rec.Watermark.Index != want {
					h.Failf("non-contiguous index: got %d want %d", rec.Watermark.Index, want)
					return
				}
				if prev, dup := seen[rec.IdempotencyKey]; dup {
					h.Failf("duplicate idempotency key %q at %d and %d", rec.IdempotencyKey, prev, want)
					return
				}
				seen[rec.IdempotencyKey] = want
				byIdx[want] = string(rec.Payload)
			}

			ackedMu.Lock()
			for idx, payload := range acked {
				got, ok := byIdx[idx]
				if !ok || got != payload {
					ackedMu.Unlock()
					h.Failf("acked idx %d mismatch: ok=%v got=%q want=%q", idx, ok, got, payload)
					return
				}
			}
			ackedMu.Unlock()
		})
	})
}

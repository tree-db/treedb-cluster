package virtuallog_test

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
	treedb "treedb.dev"
	"treedb.dev/objstore"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/loglet/s3cas"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

func encodeTestKV(k, v string) []byte {
	buf := make([]byte, 4+len(k)+len(v))
	binary.BigEndian.PutUint32(buf[:4], uint32(len(k)))
	copy(buf[4:4+len(k)], k)
	copy(buf[4+len(k):], v)
	return buf
}

func decodeTestKV(payload []byte) (string, string, error) {
	if len(payload) < 4 {
		return "", "", errors.New("short kv payload")
	}
	klen := int(binary.BigEndian.Uint32(payload[:4]))
	if 4+klen > len(payload) {
		return "", "", errors.New("truncated kv payload")
	}
	return string(payload[4 : 4+klen]), string(payload[4+klen:]), nil
}

func testKVApplyFn(prefix string) replication.ApplyFunc {
	return func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
		k, v, err := decodeTestKV(env.Payload)
		if err != nil {
			return nil, err
		}
		if err := batch.Set([]byte(prefix+k), []byte(v)); err != nil {
			return nil, err
		}
		return []byte("resp:" + k + "=" + v), nil
	}
}

func TestPartitionHost_PipelinedProposeCoalescesS3CASMicroBatch(t *testing.T) {
	ctx := context.Background()
	backend := objstore.NewMemoryBackend()
	const prefix = "cluster/p-pipe-s3"

	s3l, err := s3cas.Open(ctx, s3cas.Config{
		PartitionID: "p-pipe-s3",
		Epoch:       1,
		OwnerID:     "owner-1",
		Prefix:      prefix,
		Backend:     backend,
		BatchWindow: 25 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("s3cas.Open: %v", err)
	}

	host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            "p-pipe-s3",
		OwnerID:                "owner-1",
		DBDir:                  filepath.Join(t.TempDir(), "db"),
		Loglet:                 s3l,
		AllowNoSnapshotBackend: true,
		ApplyFunc:              testKVApplyFn("kv/"),
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost: %v", err)
	}
	defer func() { _ = host.Close() }()

	const writers = 32
	start := make(chan struct{})
	type result struct {
		i   int
		res virtuallog.AppendResult
		err error
	}
	results := make(chan result, writers)

	var wg sync.WaitGroup
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			k := fmt.Sprintf("k-%02d", i)
			v := fmt.Sprintf("v-%02d", i)
			res, perr := host.Propose(ctx, "idem-"+k, encodeTestKV(k, v), nil)
			results <- result{i: i, res: res, err: perr}
		}(i)
	}
	close(start)
	wg.Wait()
	close(results)

	seenIdx := make(map[uint64]bool, writers)
	for r := range results {
		if r.err != nil {
			t.Fatalf("Propose(%d) error: %v", r.i, r.err)
		}
		if r.res.Duplicate {
			t.Fatalf("Propose(%d) unexpectedly marked Duplicate=true (wm=%+v)", r.i, r.res.Watermark)
		}
		wantResp := fmt.Sprintf("resp:k-%02d=v-%02d", r.i, r.i)
		if string(r.res.Response) != wantResp {
			t.Fatalf("Propose(%d) response = %q, want %q", r.i, string(r.res.Response), wantResp)
		}
		if r.res.Watermark.Epoch != 1 || r.res.Watermark.Index == 0 || r.res.Watermark.Index > writers {
			t.Fatalf("Propose(%d) unexpected watermark: %+v", r.i, r.res.Watermark)
		}
		if seenIdx[r.res.Watermark.Index] {
			t.Fatalf("duplicate watermark index %d", r.res.Watermark.Index)
		}
		seenIdx[r.res.Watermark.Index] = true
	}
	if len(seenIdx) != writers {
		t.Fatalf("expected %d unique indices, got %d", writers, len(seenIdx))
	}

	// Verify all 32 keys are present in TreeDB via Read.
	if err := host.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(db *treedb.DB) error {
		for i := 0; i < writers; i++ {
			k := fmt.Sprintf("kv/k-%02d", i)
			want := fmt.Sprintf("v-%02d", i)
			got, gerr := db.Get([]byte(k))
			if gerr != nil {
				return fmt.Errorf("Get(%q): %w", k, gerr)
			}
			if string(got) != want {
				return fmt.Errorf("Get(%q) = %q, want %q", k, string(got), want)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("Read verify: %v", err)
	}

	// Verify concurrent Propose actually pipelined into s3cas micro-batches
	// (strictly fewer .wal segments than 32 individual writes).
	page, err := backend.List(ctx, prefix+"/wal/", "", 100)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	walSegs := 0
	for _, obj := range page.Objects {
		if strings.HasSuffix(obj.Key, ".wal") {
			walSegs++
		}
	}
	if walSegs == 0 || walSegs >= writers/2 {
		t.Fatalf("expected pipelined Propose to coalesce into < %d .wal segments, got %d", writers/2, walSegs)
	}

	// Verify idempotency deduplication still returns Duplicate=true and cached Response.
	dupRes, err := host.Propose(ctx, "idem-k-00", encodeTestKV("k-00", "v-00"), nil)
	if err != nil {
		t.Fatalf("duplicate Propose: %v", err)
	}
	if !dupRes.Duplicate || string(dupRes.Response) != "resp:k-00=v-00" {
		t.Fatalf("expected Duplicate=true and cached response, got %+v", dupRes)
	}
}

type outOfOrderLoglet struct {
	*stubLoglet
	holdIdx1       chan struct{}
	idx1Committed  chan struct{}
	dstHoldIdx1    dst.Chan[struct{}]
	dstIdx1Commit  dst.Chan[struct{}]
	world          *dst.World
	readRangeCalls atomic.Int64
	appendDelay    time.Duration
}

func (l *outOfOrderLoglet) Append(ctx context.Context, env replication.CommandEnvelope) (replication.Watermark, error) {
	if l.appendDelay > 0 {
		select {
		case <-time.After(l.appendDelay):
		case <-ctx.Done():
			return replication.Watermark{}, ctx.Err()
		}
	}
	wm, err := l.stubLoglet.Append(ctx, env)
	if err != nil {
		return wm, err
	}
	if wm.Index == 1 {
		if l.dstHoldIdx1 != (dst.Chan[struct{}]{}) {
			if l.dstIdx1Commit != (dst.Chan[struct{}]{}) {
				l.dstIdx1Commit.TrySend(struct{}{})
			}
			var canceled bool
			dst.Select2(dst.Or(l.world),
				dst.OnRecv(l.dstHoldIdx1, nil),
				dst.OnDone(ctx, func() { canceled = true }),
			)
			if canceled {
				return replication.Watermark{}, ctx.Err()
			}
		} else if l.holdIdx1 != nil {
			if l.idx1Committed != nil {
				select {
				case l.idx1Committed <- struct{}{}:
				default:
				}
			}
			select {
			case <-l.holdIdx1:
			case <-ctx.Done():
				return replication.Watermark{}, ctx.Err()
			}
		}
	}
	return wm, nil
}

func (l *outOfOrderLoglet) ReadRange(ctx context.Context, fromIndex uint64, limit int) ([]virtuallog.Record, error) {
	l.readRangeCalls.Add(1)
	return l.stubLoglet.ReadRange(ctx, fromIndex, limit)
}

func TestPartitionHost_PipelinedProposeOutOfOrderWakeupZeroReadRangeAndGapReplay(t *testing.T) {
	dbDir := filepath.Join(t.TempDir(), "db")
	res := dsttest.RunSeed(1, dsttest.Options{
		ExactTime:         true,
		DeterminismChecks: -1,
	}, func(h *dsttest.Harness) {
		h.Host("ooo", func(w *dst.World) {
			ctx := dst.WithWorld(context.Background(), w)
			l := &outOfOrderLoglet{
				stubLoglet:    newStubLoglet(virtuallog.TierHotSafekeeper, "p-ooo", 1),
				dstHoldIdx1:   dst.MakeChan[struct{}](w, 0),
				dstIdx1Commit: dst.MakeChan[struct{}](w, 1),
				world:         w,
			}

			host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
				PartitionID:            "p-ooo",
				OwnerID:                "owner-1",
				DBDir:                  dbDir,
				Loglet:                 l,
				AllowNoSnapshotBackend: true,
				ApplyFunc:              testKVApplyFn("kv/"),
				World:                  w,
			})
			if err != nil {
				h.Failf("OpenPartitionHost: %v", err)
				return
			}
			defer func() { _ = host.Close() }()

			// Reset ReadRange count after initial mount replay.
			l.readRangeCalls.Store(0)

			// Start index 1 first; it commits to the loglet and pauses before returning.
			type outcome struct {
				res virtuallog.AppendResult
				err error
			}
			ch1 := dst.MakeChan[outcome](w, 1)
			w.Go(func() {
				res, perr := host.Propose(ctx, "i1", encodeTestKV("k1", "v1"), nil)
				ch1.Send(outcome{res: res, err: perr})
			})
			_, _ = l.dstIdx1Commit.Recv()

			// Launch indices 2, 3, 4 while index 1 is still returning from Append.
			chs := make([]dst.Chan[outcome], 3)
			for i := 0; i < 3; i++ {
				chs[i] = dst.MakeChan[outcome](w, 1)
				idx := i
				k := fmt.Sprintf("k%d", i+2)
				v := fmt.Sprintf("v%d", i+2)
				w.Go(func() {
					res, perr := host.Propose(ctx, "i"+k, encodeTestKV(k, v), nil)
					chs[idx].Send(outcome{res: res, err: perr})
				})
			}

			// Advance simulated time strictly below proposeApplyFallbackTimeout (2ms)
			// so peers 2, 3, 4 finish Append and park in readyApplies without any
			// wall-clock sleep or real-time 2ms fallback timer race.
			w.Sleep(1 * time.Millisecond)
			if wm, werr := l.Watermark(ctx); werr != nil || wm.Index != 4 {
				l.dstHoldIdx1.Close()
				h.Failf("expected indices 1..4 appended before releasing idx 1, got wm=%+v err=%v", wm, werr)
				return
			}
			l.dstHoldIdx1.Close()

			o1, _ := ch1.Recv()
			if o1.err != nil || o1.res.Watermark.Index != 1 || o1.res.Duplicate || string(o1.res.Response) != "resp:k1=v1" {
				h.Failf("idx 1 unexpected outcome: %+v", o1)
				return
			}
			for i, ch := range chs {
				o, _ := ch.Recv()
				if o.err != nil {
					h.Failf("peer %d error: %v", i, o.err)
					return
				}
				if o.res.Duplicate {
					h.Failf("peer %d unexpectedly Duplicate=true: %+v", i, o.res)
					return
				}
				wantResp := fmt.Sprintf("resp:k%d=v%d", i+2, i+2)
				if string(o.res.Response) != wantResp {
					h.Failf("peer %d resp=%q want %q", i, string(o.res.Response), wantResp)
					return
				}
			}

			// Zero ReadRange calls should have been needed when index 1 returned promptly.
			if calls := l.readRangeCalls.Load(); calls != 0 {
				h.Failf("expected 0 ReadRange calls during ordered local apply, got %d", calls)
				return
			}

			// Now inject a committed gap directly into the loglet (simulating a previously
			// timed-out caller whose command committed at index 5) and propose index 6 & 7
			// concurrently. Fallback gap replay MUST replay index 5 and apply 6 & 7 cleanly.
			if _, err := l.stubLoglet.Append(ctx, replication.CommandEnvelope{
				Version:        replication.EnvelopeVersionV1,
				Watermark:      replication.Watermark{PartitionID: "p-ooo", Epoch: 1},
				IdempotencyKey: "gap-5",
				Payload:        encodeTestKV("k5", "v5"),
			}); err != nil {
				h.Failf("direct gap Append: %v", err)
				return
			}

			errs := dst.MakeChan[error](w, 2)
			for i := 6; i <= 7; i++ {
				i := i
				w.Go(func() {
					k := fmt.Sprintf("k%d", i)
					v := fmt.Sprintf("v%d", i)
					res, perr := host.Propose(ctx, "i"+k, encodeTestKV(k, v), nil)
					if perr != nil {
						errs.Send(perr)
						return
					}
					wantResp := fmt.Sprintf("resp:%s=%s", k, v)
					if string(res.Response) != wantResp || res.Duplicate {
						errs.Send(fmt.Errorf("k%d unexpected res=%+v", i, res))
						return
					}
					errs.Send(nil)
				})
			}
			for i := 0; i < 2; i++ {
				if e, _ := errs.Recv(); e != nil {
					h.Failf("post-gap Propose failed: %v", e)
					return
				}
			}

			if err := host.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(db *treedb.DB) error {
				v5, gerr := db.Get([]byte("kv/k5"))
				if gerr != nil || string(v5) != "v5" {
					return fmt.Errorf("expected replayed gap k5=v5, got %q err=%v", string(v5), gerr)
				}
				return nil
			}); err != nil {
				h.Failf("gap verify: %v", err)
				return
			}
		})
	}, nil)
	if res.Err != nil {
		t.Fatalf("dsttest.RunSeed failed (kind=%s): %v", res.Kind, res.Err)
	}
}

func TestPartitionHost_PipelinedProposeConcurrentWithDemotePromoteAndClose(t *testing.T) {
	ctx := context.Background()
	backend := objstore.NewMemoryBackend()
	const prefix = "cluster/p-race-life"

	l1 := &outOfOrderLoglet{
		stubLoglet:  newStubLoglet(virtuallog.TierHotSafekeeper, "p-race-life", 1),
		appendDelay: 500 * time.Microsecond,
	}
	host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: "p-race-life",
		OwnerID:     "owner-1",
		DBDir:       filepath.Join(t.TempDir(), "db"),
		Backend:     backend,
		Prefix:      prefix,
		Loglet:      l1,
		ApplyFunc:   testKVApplyFn("kv/"),
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost: %v", err)
	}

	// Seed 1 write so CheckpointCut during Demote has non-zero index.
	if _, err := host.Propose(ctx, "seed", encodeTestKV("seed", "0"), nil); err != nil {
		t.Fatalf("seed Propose: %v", err)
	}

	var ackMu sync.Mutex
	acked := make(map[string]string)
	stopWriters := make(chan struct{})
	var writerWG sync.WaitGroup
	var unexpectedErr atomic.Value

	const writers = 12
	for w := 0; w < writers; w++ {
		writerWG.Add(1)
		go func(w int) {
			defer writerWG.Done()
			for seq := 0; ; seq++ {
				select {
				case <-stopWriters:
					return
				default:
				}
				k := fmt.Sprintf("w%02d-%04d", w, seq)
				v := fmt.Sprintf("val-%d-%d", w, seq)
				res, perr := host.Propose(ctx, "id-"+k, encodeTestKV(k, v), nil)
				if perr != nil {
					if errors.Is(perr, virtuallog.ErrClosed) ||
						errors.Is(perr, virtuallog.ErrEpochSealed) ||
						errors.Is(perr, virtuallog.ErrFenced) {
						if errors.Is(perr, virtuallog.ErrClosed) {
							return
						}
						continue
					}
					unexpectedErr.CompareAndSwap(nil, perr)
					return
				}
				if string(res.Response) != "resp:"+k+"="+v {
					unexpectedErr.CompareAndSwap(nil, fmt.Errorf("bad resp for %s: %q", k, string(res.Response)))
					return
				}
				ackMu.Lock()
				acked[k] = v
				ackMu.Unlock()
			}
		}(w)
	}

	time.Sleep(15 * time.Millisecond)

	// Demote Hot (epoch 1) -> Cold (epoch 2) while 12 writers are actively pipelining.
	desc2, err := host.Demote(ctx, func(_ context.Context, nextEpoch uint64) (virtuallog.Loglet, error) {
		return &outOfOrderLoglet{
			stubLoglet:  newStubLoglet(virtuallog.TierColdS3CAS, "p-race-life", nextEpoch),
			appendDelay: 500 * time.Microsecond,
		}, nil
	})
	if err != nil {
		t.Fatalf("Demote: %v", err)
	}
	if desc2.Epoch != 2 || desc2.Tier != virtuallog.TierColdS3CAS {
		t.Fatalf("unexpected desc2: %+v", desc2)
	}

	time.Sleep(15 * time.Millisecond)

	// Promote Cold (epoch 2) -> Hot (epoch 3) while 12 writers continue.
	desc3, err := host.Promote(ctx, func(_ context.Context, nextEpoch uint64) (virtuallog.Loglet, error) {
		return &outOfOrderLoglet{
			stubLoglet:  newStubLoglet(virtuallog.TierHotSafekeeper, "p-race-life", nextEpoch),
			appendDelay: 500 * time.Microsecond,
		}, nil
	})
	if err != nil {
		t.Fatalf("Promote: %v", err)
	}
	if desc3.Epoch != 3 || desc3.Tier != virtuallog.TierHotSafekeeper {
		t.Fatalf("unexpected desc3: %+v", desc3)
	}

	time.Sleep(15 * time.Millisecond)

	// Verify all acknowledged writes so far are durably readable BEFORE Close.
	ackMu.Lock()
	snapshotAcked := make(map[string]string, len(acked))
	for k, v := range acked {
		snapshotAcked[k] = v
	}
	ackMu.Unlock()
	if len(snapshotAcked) == 0 {
		t.Fatalf("expected at least some acknowledged writes during concurrent transitions")
	}
	if err := host.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(db *treedb.DB) error {
		for k, want := range snapshotAcked {
			got, gerr := db.Get([]byte("kv/" + k))
			if gerr != nil || string(got) != want {
				return fmt.Errorf("acked key %q = %q (err=%v), want %q", k, string(got), gerr, want)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("verify acked writes: %v", err)
	}

	// Close while writers are still actively firing Propose! Close MUST NOT hang.
	closeDone := make(chan error, 1)
	go func() {
		closeDone <- host.Close()
	}()
	select {
	case cerr := <-closeDone:
		if cerr != nil {
			t.Fatalf("Close: %v", cerr)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("Close hung while concurrent Propose writers were active")
	}

	close(stopWriters)
	writerWG.Wait()

	if uerr := unexpectedErr.Load(); uerr != nil {
		t.Fatalf("unexpected writer error: %v", uerr)
	}
}

type linearizableStubLoglet struct {
	*stubLoglet
}

func (l *linearizableStubLoglet) LinearizableWatermark(_ context.Context) (replication.Watermark, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return replication.Watermark{}, virtuallog.ErrClosed
	}
	if l.sealed {
		return replication.Watermark{}, virtuallog.ErrEpochSealed
	}
	return replication.Watermark{
		PartitionID: l.partID,
		Epoch:       l.epoch,
		Term:        1,
		Index:       uint64(len(l.records)),
	}, nil
}

type prunedReadLoglet struct {
	*linearizableStubLoglet
	prunedBelow uint64
}

func (l *prunedReadLoglet) ReadRange(ctx context.Context, fromIndex uint64, limit int) ([]virtuallog.Record, error) {
	if fromIndex <= l.prunedBelow {
		return nil, virtuallog.ErrWALPruned
	}
	return l.linearizableStubLoglet.ReadRange(ctx, fromIndex, limit)
}

func TestPartitionHost_SharedDB_32PartitionsLifecycleAndIsolation(t *testing.T) {
	ctx := context.Background()
	sharedDB, err := treedb.Open(treedb.Options{Dir: filepath.Join(t.TempDir(), "shared")})
	if err != nil {
		t.Fatalf("treedb.Open shared: %v", err)
	}
	defer func() { _ = sharedDB.Close() }()

	// Fail-closed validation checks for SharedDB.
	if _, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: "p-bad-empty-prefix",
		OwnerID:     "o1",
		SharedDB:    sharedDB,
		Loglet:      newStubLoglet(virtuallog.TierHotSafekeeper, "p-bad-empty-prefix", 1),
		ApplyFunc:   testKVApplyFn("bad/"),
	}); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for SharedDB with empty KeyPrefix, got %v", err)
	}

	if _, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: "p-bad-hybrid",
		OwnerID:     "o1",
		SharedDB:    sharedDB,
		HybridMount: true,
		Backend:     objstore.NewMemoryBackend(),
		Prefix:      "cluster/p-bad-hybrid",
		ApplierOpts: replication.Options{KeyPrefix: "bad-hybrid/"},
		Loglet:      newStubLoglet(virtuallog.TierHotSafekeeper, "p-bad-hybrid", 1),
		ApplyFunc:   testKVApplyFn("bad-hybrid/"),
	}); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for SharedDB with HybridMount, got %v", err)
	}

	if _, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: "p-bad-backend",
		OwnerID:     "o1",
		SharedDB:    sharedDB,
		Backend:     objstore.NewMemoryBackend(),
		Prefix:      "cluster/p-bad-backend",
		ApplierOpts: replication.Options{KeyPrefix: "bad-backend/"},
		Loglet:      newStubLoglet(virtuallog.TierHotSafekeeper, "p-bad-backend", 1),
		ApplyFunc:   testKVApplyFn("bad-backend/"),
	}); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for SharedDB with Backend, got %v", err)
	}

	// Mount 32 partitions onto ONE shared *treedb.DB with unique KeyPrefixes.
	const numParts = 32
	const opsPerPart = 8
	hosts := make([]*virtuallog.PartitionHost, numParts)
	loglets := make([]*linearizableStubLoglet, numParts)

	for p := 0; p < numParts; p++ {
		pid := fmt.Sprintf("p-%02d", p)
		kp := fmt.Sprintf("repl/%s/", pid)
		dp := fmt.Sprintf("data/%s/", pid)
		l := &linearizableStubLoglet{stubLoglet: newStubLoglet(virtuallog.TierHotSafekeeper, pid, 1)}
		h, oerr := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID: pid,
			OwnerID:     "shared-owner",
			SharedDB:    sharedDB,
			ApplierOpts: replication.Options{KeyPrefix: kp},
			Loglet:      l,
			ApplyFunc:   testKVApplyFn(dp),
		})
		if oerr != nil {
			t.Fatalf("OpenPartitionHost(%s): %v", pid, oerr)
		}
		hosts[p] = h
		loglets[p] = l
	}

	// Concurrent Propose + Read + Watermark across all 32 partitions on the single DB.
	var wg sync.WaitGroup
	errs := make(chan error, numParts*opsPerPart)
	for p := 0; p < numParts; p++ {
		for i := 0; i < opsPerPart; i++ {
			wg.Add(1)
			go func(p, i int) {
				defer wg.Done()
				k := fmt.Sprintf("k-%02d", i)
				v := fmt.Sprintf("p%02d-v%02d", p, i)
				res, perr := hosts[p].Propose(ctx, fmt.Sprintf("id-%d-%d", p, i), encodeTestKV(k, v), nil)
				if perr != nil {
					errs <- fmt.Errorf("p%02d Propose(%d): %w", p, i, perr)
					return
				}
				wantResp := fmt.Sprintf("resp:%s=%s", k, v)
				if string(res.Response) != wantResp {
					errs <- fmt.Errorf("p%02d Propose(%d) resp=%q want %q", p, i, string(res.Response), wantResp)
					return
				}
				if rerr := hosts[p].Read(ctx, virtuallog.ReadOptions{
					Consistency: virtuallog.ReadSession,
					MinEpoch:    res.Watermark.Epoch,
					MinIndex:    res.Watermark.Index,
				}, func(db *treedb.DB) error {
					got, gerr := db.Get([]byte(fmt.Sprintf("data/p-%02d/%s", p, k)))
					if gerr != nil {
						return gerr
					}
					if string(got) != v {
						return fmt.Errorf("read %q = %q, want %q", k, string(got), v)
					}
					return nil
				}); rerr != nil {
					errs <- fmt.Errorf("p%02d Read(%d): %w", p, i, rerr)
				}
			}(p, i)
		}
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Fatalf("concurrent SharedDB error: %v", e)
	}

	// Opening another partition reusing p-00's KeyPrefix MUST fail closed AND leave sharedDB open!
	if _, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: "p-collision",
		OwnerID:     "o2",
		SharedDB:    sharedDB,
		ApplierOpts: replication.Options{KeyPrefix: "repl/p-00/"},
		Loglet:      newStubLoglet(virtuallog.TierHotSafekeeper, "p-collision", 1),
		ApplyFunc:   testKVApplyFn("data/p-collision/"),
	}); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig on KeyPrefix collision, got %v", err)
	}

	// CheckpointCut on a SharedDB host MUST fail closed with ErrInvalidConfig + ErrUnsupported.
	if _, _, err := hosts[0].CheckpointCut(ctx); !errors.Is(err, virtuallog.ErrInvalidConfig) || !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("expected ErrInvalidConfig+ErrUnsupported from SharedDB CheckpointCut, got %v", err)
	}

	// Verify Replica lifecycle on a SharedDB: OpenReplicaHost -> SyncOnce -> FollowEpoch -> PromoteToPrimary!
	replicaSharedDB, err := treedb.Open(treedb.Options{Dir: filepath.Join(t.TempDir(), "replica-shared")})
	if err != nil {
		t.Fatalf("treedb.Open replica-shared: %v", err)
	}
	defer func() { _ = replicaSharedDB.Close() }()

	replica, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: "p-00",
		OwnerID:     "replica-owner",
		SharedDB:    replicaSharedDB,
		ApplierOpts: replication.Options{KeyPrefix: "repl/p-00/"},
		Loglet:      loglets[0],
		ApplyFunc:   testKVApplyFn("data/p-00/"),
	}, virtuallog.ReplicaOptions{})
	if err != nil {
		t.Fatalf("OpenReplicaHost(SharedDB): %v", err)
	}

	wm, err := replica.Watermark()
	if err != nil || wm.Epoch != 1 || wm.Index != opsPerPart {
		t.Fatalf("replica initial watermark = %+v (err=%v), want epoch=1 index=%d", wm, err, opsPerPart)
	}

	// Seal epoch 1, create epoch 2, FollowEpoch on replica.
	if _, err := loglets[0].Seal(ctx); err != nil {
		t.Fatalf("Seal epoch 1: %v", err)
	}
	l2 := &linearizableStubLoglet{stubLoglet: newStubLoglet(virtuallog.TierHotSafekeeper, "p-00", 2)}
	if _, err := l2.Append(ctx, replication.CommandEnvelope{
		Version:        replication.EnvelopeVersionV1,
		Watermark:      replication.Watermark{PartitionID: "p-00", Epoch: 2},
		IdempotencyKey: "e2-1",
		Payload:        encodeTestKV("k-e2", "v-e2"),
	}); err != nil {
		t.Fatalf("Append epoch 2: %v", err)
	}
	if err := replica.FollowEpoch(ctx, l2); err != nil {
		t.Fatalf("FollowEpoch(SharedDB): %v", err)
	}

	// Promote replica from epoch 2 -> epoch 3 and verify it becomes writable!
	l3 := &linearizableStubLoglet{stubLoglet: newStubLoglet(virtuallog.TierHotSafekeeper, "p-00", 3)}
	if err := replica.PromoteToPrimary(ctx, l3); err != nil {
		t.Fatalf("PromoteToPrimary(SharedDB): %v", err)
	}
	if _, err := replica.Propose(ctx, "e3-1", encodeTestKV("k-e3", "v-e3"), nil); err != nil {
		t.Fatalf("promoted SharedDB Propose: %v", err)
	}
	if err := replica.Close(); err != nil {
		t.Fatalf("replica.Close: %v", err)
	}
	// Verify replicaSharedDB is STILL OPEN and readable after replica.Close()!
	if got, err := replicaSharedDB.Get([]byte("data/p-00/k-e3")); err != nil || string(got) != "v-e3" {
		t.Fatalf("replicaSharedDB Get(k-e3) = %q (err=%v), want v-e3", string(got), err)
	}

	// Verify catchUpFromSnapshot fails closed when a SharedDB replica hits ErrWALPruned.
	prunedLoglet := &prunedReadLoglet{
		linearizableStubLoglet: &linearizableStubLoglet{
			stubLoglet: newStubLoglet(virtuallog.TierHotSafekeeper, "p-pruned", 1),
		},
		prunedBelow: 0,
	}
	prunedReplica, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: "p-pruned",
		OwnerID:     "replica-pruned",
		SharedDB:    replicaSharedDB,
		ApplierOpts: replication.Options{KeyPrefix: "repl/p-pruned/"},
		Loglet:      prunedLoglet,
		ApplyFunc:   testKVApplyFn("data/p-pruned/"),
	}, virtuallog.ReplicaOptions{})
	if err != nil {
		t.Fatalf("OpenReplicaHost(pruned): %v", err)
	}
	prunedLoglet.prunedBelow = 10
	if _, err := prunedReplica.SyncOnce(ctx); !errors.Is(err, virtuallog.ErrWALPruned) || !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("expected ErrWALPruned wrapping ErrUnsupported on SharedDB snapshot catch-up, got %v", err)
	}
	_ = prunedReplica.Close()

	// Close all 32 primary hosts (half Close, half CloseLocalOnly).
	for p := 0; p < numParts; p++ {
		if p%2 == 0 {
			if cerr := hosts[p].Close(); cerr != nil {
				t.Fatalf("hosts[%d].Close: %v", p, cerr)
			}
		} else {
			if cerr := hosts[p].CloseLocalOnly(); cerr != nil {
				t.Fatalf("hosts[%d].CloseLocalOnly: %v", p, cerr)
			}
		}
		if _, werr := hosts[p].Watermark(); !errors.Is(werr, virtuallog.ErrClosed) {
			t.Fatalf("closed host[%d].Watermark() = %v, want ErrClosed", p, werr)
		}
	}

	// The caller-owned sharedDB MUST remain open and contain all 32*8 keys intact!
	for p := 0; p < numParts; p++ {
		for i := 0; i < opsPerPart; i++ {
			k := fmt.Sprintf("data/p-%02d/k-%02d", p, i)
			want := fmt.Sprintf("p%02d-v%02d", p, i)
			got, gerr := sharedDB.Get([]byte(k))
			if gerr != nil || string(got) != want {
				t.Fatalf("sharedDB.Get(%q) after host closes = %q (err=%v), want %q", k, string(got), gerr, want)
			}
		}
	}
}

func TestMaintenanceWorker_NotifiesWALPruneAndBoundsS3CASManifest(t *testing.T) {
	ctx := context.Background()
	backend := objstore.NewMemoryBackend()
	const (
		partID = "p-maint-prune-notify"
		prefix = "cluster/p-maint-prune-notify"
	)

	s3l, err := s3cas.Open(ctx, s3cas.Config{
		PartitionID:         partID,
		Epoch:               1,
		OwnerID:             "owner-1",
		Prefix:              prefix,
		Backend:             backend,
		AutoCompactSegments: 8,
	})
	if err != nil {
		t.Fatalf("s3cas.Open: %v", err)
	}

	host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: partID,
		OwnerID:     "owner-1",
		DBDir:       filepath.Join(t.TempDir(), "db"),
		Backend:     backend,
		Prefix:      prefix,
		Loglet:      s3l,
		ApplyFunc:   testKVApplyFn("kv/"),
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost: %v", err)
	}
	defer func() { _ = host.Close() }()

	mw, err := virtuallog.NewMaintenanceWorker(virtuallog.MaintenanceConfig{
		Host: host,
		PruneWAL: func(pctx context.Context, durableWM replication.Watermark) error {
			_, perr := s3cas.PruneWALBefore(pctx, backend, prefix, durableWM)
			return perr
		},
	})
	if err != nil {
		t.Fatalf("NewMaintenanceWorker: %v", err)
	}

	// Run 2 maintenance cycles of 4 appends each (8 total pruned descriptors, tail always < 8).
	for wave := 0; wave < 2; wave++ {
		for i := 1; i <= 4; i++ {
			idx := wave*4 + i
			k := fmt.Sprintf("k-%02d", idx)
			v := fmt.Sprintf("v-%02d", idx)
			if _, err := host.Propose(ctx, "id-"+k, encodeTestKV(k, v), nil); err != nil {
				t.Fatalf("Propose(%s): %v", k, err)
			}
		}
		res, err := mw.RunOnce(ctx)
		if err != nil || !res.PrunedWAL {
			t.Fatalf("RunOnce wave %d: res=%+v err=%v", wave, res, err)
		}
	}

	// Wave 1's NotePrunedBefore(4) + wave 2's 4 tail writes already reached
	// AutoCompactSegments=8 on write 8, stripping 1..4 (PrunedThrough>=4) and
	// bounding the manifest well below 8 segments even after write 9!
	if _, err := host.Propose(ctx, "id-k-09", encodeTestKV("k-09", "v-09"), nil); err != nil {
		t.Fatalf("Propose(k-09): %v", err)
	}
	rawManifest, err := backend.Get(ctx, s3cas.EpochManifestKey(prefix))
	if err != nil {
		t.Fatalf("Get epoch manifest: %v", err)
	}
	var em s3cas.EpochManifest
	if err := json.Unmarshal(rawManifest, &em); err != nil {
		t.Fatalf("Unmarshal epoch manifest: %v", err)
	}
	if em.PrunedThrough < 4 || len(em.Segments) > 2 {
		t.Fatalf("expected MaintenanceWorker prune notification + auto-compact to bound manifest (PrunedThrough>=4, Segments<=2), got %+v", em)
	}

	// Explicit CompactSegments immediately strips the remaining pruned [5..8]
	// descriptor recorded by wave 2's NotePrunedBefore(8).
	cstats, err := s3l.CompactSegments(ctx)
	if err != nil {
		t.Fatalf("CompactSegments: %v", err)
	}
	if cstats.SegmentsPruned == 0 && em.PrunedThrough < 8 {
		t.Fatalf("expected remaining pruned prefix to be stripped, stats=%+v", cstats)
	}
	rawFinal, err := backend.Get(ctx, s3cas.EpochManifestKey(prefix))
	if err != nil {
		t.Fatalf("Get final epoch manifest: %v", err)
	}
	var emFinal s3cas.EpochManifest
	if err := json.Unmarshal(rawFinal, &emFinal); err != nil {
		t.Fatalf("Unmarshal final epoch manifest: %v", err)
	}
	if emFinal.PrunedThrough != 8 || len(emFinal.Segments) != 1 || emFinal.Segments[0].FirstIndex != 9 || emFinal.Segments[0].LastIndex != 9 {
		t.Fatalf("expected final PrunedThrough=8 and 1 segment [9..9], got %+v", emFinal)
	}
}

func TestPartitionHost_PipelinedProposeDelayedAckBeyond512RetainsOriginalResult(t *testing.T) {
	ctx := context.Background()
	l := &outOfOrderLoglet{
		stubLoglet:    newStubLoglet(virtuallog.TierHotSafekeeper, "p-delayed-600", 1),
		holdIdx1:      make(chan struct{}),
		idx1Committed: make(chan struct{}, 1),
	}

	host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            "p-delayed-600",
		OwnerID:                "owner-1",
		DBDir:                  filepath.Join(t.TempDir(), "db"),
		Loglet:                 l,
		AllowNoSnapshotBackend: true,
		ApplyFunc:              testKVApplyFn("kv/"),
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost: %v", err)
	}
	defer func() { _ = host.Close() }()

	// Launch an early Propose with EMPTY idempotencyKey whose Loglet.Append
	// acknowledgement is delayed until >600 subsequent records have been
	// replayed and applied ahead of it.
	type outcome struct {
		res virtuallog.AppendResult
		err error
	}
	delayedCh := make(chan outcome, 1)
	go func() {
		res, perr := host.Propose(ctx, "", encodeTestKV("delayed-k1", "secret-v1"), nil)
		delayedCh <- outcome{res: res, err: perr}
	}()
	<-l.idx1Committed

	// Replay >600 subsequent records via SyncOnce/drainLogletUnlocked (putting
	// >600 replayed results into recentResults while index 1 is still pending)
	// plus a follow-up Propose, well beyond the old 512 cap!
	const followCount = 620
	for i := 2; i <= followCount; i++ {
		k := fmt.Sprintf("k-%04d", i)
		v := fmt.Sprintf("v-%04d", i)
		if _, aerr := l.stubLoglet.Append(ctx, replication.CommandEnvelope{
			Version:   replication.EnvelopeVersionV1,
			Watermark: replication.Watermark{PartitionID: "p-delayed-600", Epoch: 1},
			Payload:   encodeTestKV(k, v),
		}); aerr != nil {
			t.Fatalf("direct Append(%d): %v", i, aerr)
		}
	}
	if wm, err := host.SyncOnce(ctx); err != nil || wm.Index != followCount {
		t.Fatalf("SyncOnce: wm=%+v err=%v (want index %d)", wm, err, followCount)
	}
	resTail, perr := host.Propose(ctx, "", encodeTestKV("tail-key", "tail-val"), nil)
	if perr != nil || resTail.Duplicate || string(resTail.Response) != "resp:tail-key=tail-val" || resTail.Watermark.Index != followCount+1 {
		t.Fatalf("tail Propose unexpected res=%+v err=%v", resTail, perr)
	}

	// Release the delayed Append ack for index 1 and verify it STILL receives
	// its exact original Response, Watermark.Index=1, and Duplicate=false!
	close(l.holdIdx1)
	got := <-delayedCh
	if got.err != nil {
		t.Fatalf("delayed Propose error: %v", got.err)
	}
	if got.res.Duplicate {
		t.Fatalf("delayed Propose falsely marked Duplicate=true: %+v", got.res)
	}
	if got.res.Watermark.Epoch != 1 || got.res.Watermark.Index != 1 {
		t.Fatalf("delayed Propose watermark = %+v, want epoch=1 index=1", got.res.Watermark)
	}
	if string(got.res.Response) != "resp:delayed-k1=secret-v1" {
		t.Fatalf("delayed Propose response = %q, want %q", string(got.res.Response), "resp:delayed-k1=secret-v1")
	}
}

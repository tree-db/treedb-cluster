package virtuallog

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
	treedb "treedb.dev"
	"treedb.dev/replication"
)

func TestPartitionHost_ProposeEnqueuesAndCoalescesWhileApplyInFlight(t *testing.T) {
	t.Run("single_apply_in_flight_coalesces_15_waiters", func(t *testing.T) {
		dbDir := filepath.Join(t.TempDir(), "db")
		completed := false
		res := dsttest.RunSeed(1, dsttest.Options{
			ExactTime:         true,
			DeterminismChecks: -1,
		}, func(h *dsttest.Harness) {
			h.Host("single-inflight", func(w *dst.World) {
				ctx := dst.WithWorld(context.Background(), w)
				l := newBatchTestLoglet("p-rp5-single", 1)

				apply1Started := dst.MakeChan[struct{}](w, 1)
				releaseApply1 := dst.MakeChan[struct{}](w, 0)
				var releaseOnce sync.Once
				release := func() { releaseOnce.Do(func() { releaseApply1.Close() }) }

				host, err := OpenPartitionHost(ctx, PartitionHostConfig{
					PartitionID:            "p-rp5-single",
					OwnerID:                "owner-1",
					DBDir:                  dbDir,
					Loglet:                 l,
					AllowNoSnapshotBackend: true,
					ApplyFuncFactory: func(db *treedb.DB) replication.ApplyFunc {
						base := makeBatchTestApplyFunc(db)
						return func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
							if env.Watermark.Index == 1 {
								apply1Started.TrySend(struct{}{})
								_, _ = releaseApply1.Recv()
							}
							return base(batch, env)
						}
					},
					CanBatchApply: testCanBatchCmd,
					World:         w,
				})
				if err != nil {
					h.Failf("OpenPartitionHost: %v", err)
					return
				}
				defer func() {
					release()
					_ = host.Close()
				}()

				spy := &spyBatchApplier{inner: host.applier}
				host.opMu.Lock()
				host.batchApplierOverride = spy
				host.opMu.Unlock()

				type outcome struct {
					res AppendResult
					err error
				}
				const total = 16
				outs := make([]dst.Chan[outcome], total)
				for i := range outs {
					outs[i] = dst.MakeChan[outcome](w, 1)
				}

				// Worker 1 commits index 1 and blocks inside Apply(1).
				w.Go(func() {
					r, perr := host.Propose(ctx, "rp5-1", encodeBatchTestCmd(testBatchOpBlind, "k1", "v1"), nil)
					outs[0].Send(outcome{res: r, err: perr})
				})
				_, _ = apply1Started.Recv()

				// While Apply(1) is blocked in-flight, workers 2..16 MUST enter
				// Propose, complete vlog.Append, and enqueue into readyApplies
				// without blocking on opMu.
				for i := 2; i <= total; i++ {
					i := i
					w.Go(func() {
						k := fmt.Sprintf("k%d", i)
						v := fmt.Sprintf("v%d", i)
						r, perr := host.Propose(ctx, "rp5-"+k, encodeBatchTestCmd(testBatchOpBlind, k, v), nil)
						outs[i-1].Send(outcome{res: r, err: perr})
					})
				}

				// Poll in tiny steps (< 2ms fallback timeout) for all 15 peers to
				// enqueue into readyApplies while Apply(1) is still blocked.
				enqueued := false
				for step := 0; step < 50; step++ {
					host.opMu.Lock()
					n := len(host.readyApplies)
					host.opMu.Unlock()
					if n == total-1 {
						enqueued = true
						break
					}
					w.Sleep(20 * time.Microsecond)
				}
				if !enqueued {
					host.opMu.Lock()
					got := len(host.readyApplies)
					host.opMu.Unlock()
					release()
					h.Failf("expected all %d concurrent Propose callers to enqueue in readyApplies while Apply(1) is in flight, got %d", total-1, got)
					return
				}

				// Release Apply(1): worker 1 returns immediately via baton
				// handoff while batch #2 applies ALL 15 entries [2..16] in ONE
				// ApplyBatch call.
				release()

				o0, _ := outs[0].Recv()
				if o0.err != nil || o0.res.Watermark.Index != 1 || string(o0.res.Response) != "blind:k1=v1" {
					h.Failf("Propose(1) unexpected: %+v", o0)
					return
				}
				seenIdxs := make([]bool, total+1)
				seenIdxs[1] = true
				for i := 1; i < total; i++ {
					o, _ := outs[i].Recv()
					if o.err != nil {
						h.Failf("Propose(%d) err: %v", i+1, o.err)
						return
					}
					if o.res.Watermark.Index < 2 || o.res.Watermark.Index > total {
						h.Failf("Propose(%d) index=%d out of [2..%d]", i+1, o.res.Watermark.Index, total)
						return
					}
					if seenIdxs[o.res.Watermark.Index] {
						h.Failf("duplicate committed index %d", o.res.Watermark.Index)
						return
					}
					seenIdxs[o.res.Watermark.Index] = true
					wantResp := fmt.Sprintf("blind:k%d=v%d", i+1, i+1)
					if string(o.res.Response) != wantResp {
						h.Failf("Propose(%d) resp=%q, want %q", i+1, string(o.res.Response), wantResp)
						return
					}
				}

				sizes, idxs := spy.snapshot()
				if len(sizes) != 1 || sizes[0] != total-1 {
					h.Failf("expected 1 ApplyBatch call of size %d for [2..16], got sizes=%v idxs=%v", total-1, sizes, idxs)
					return
				}
				for i := 0; i < total-1; i++ {
					if idxs[0][i] != uint64(i+2) {
						h.Failf("batch idxs=%v, want [2..16]", idxs[0])
						return
					}
				}
				completed = true
			})
		}, nil)
		if res.Err != nil {
			t.Fatalf("dsttest.RunSeed failed (kind=%s): %v", res.Kind, res.Err)
		}
		if !completed {
			t.Fatalf("host goroutine stalled/deadlocked before completing (opMu held across in-flight Apply)")
		}
	})

	t.Run("batch_apply_in_flight_coalesces_15_waiters_and_baton_hands_off", func(t *testing.T) {
		dbDir := filepath.Join(t.TempDir(), "db")
		completed := false
		res := dsttest.RunSeed(1, dsttest.Options{
			ExactTime:         true,
			DeterminismChecks: -1,
		}, func(h *dsttest.Harness) {
			h.Host("batch-inflight", func(w *dst.World) {
				ctx := dst.WithWorld(context.Background(), w)
				l := newBatchTestLoglet("p-rp5-batch", 1)
				l.holdIdx = 1
				l.world = w
				l.dstHoldCh = dst.MakeChan[struct{}](w, 0)
				l.dstIdxCommitted = dst.MakeChan[struct{}](w, 1)

				var releaseHoldOnce sync.Once
				releaseHold := func() { releaseHoldOnce.Do(func() { l.dstHoldCh.Close() }) }

				batch1Started := dst.MakeChan[struct{}](w, 1)
				releaseBatch1 := dst.MakeChan[struct{}](w, 0)
				var releaseBatch1Once sync.Once
				unblockBatch1 := func() { releaseBatch1Once.Do(func() { releaseBatch1.Close() }) }

				host, err := OpenPartitionHost(ctx, PartitionHostConfig{
					PartitionID:            "p-rp5-batch",
					OwnerID:                "owner-1",
					DBDir:                  dbDir,
					Loglet:                 l,
					AllowNoSnapshotBackend: true,
					ApplyFuncFactory:       makeBatchTestApplyFunc,
					CanBatchApply:          testCanBatchCmd,
					World:                  w,
				})
				if err != nil {
					h.Failf("OpenPartitionHost: %v", err)
					return
				}
				defer func() {
					releaseHold()
					unblockBatch1()
					_ = host.Close()
				}()

				spy := &spyBatchApplier{
					inner: host.applier,
					onBatchCall: func(callNum int, _ context.Context, _ []replication.CommandEnvelope) error {
						if callNum == 1 {
							batch1Started.TrySend(struct{}{})
							_, _ = releaseBatch1.Recv()
						}
						return nil
					},
				}
				host.opMu.Lock()
				host.batchApplierOverride = spy
				host.opMu.Unlock()

				type outcome struct {
					res AppendResult
					err error
				}
				const batch1Size = 2
				const batch2Size = 15
				const total = batch1Size + batch2Size
				outs := make([]dst.Chan[outcome], total)
				for i := range outs {
					outs[i] = dst.MakeChan[outcome](w, 1)
				}

				// Form batch #1 = [1, 2] by holding index 1 briefly until index 2 parks.
				w.Go(func() {
					r, perr := host.Propose(ctx, "b-1", encodeBatchTestCmd(testBatchOpBlind, "k1", "v1"), nil)
					outs[0].Send(outcome{res: r, err: perr})
				})
				_, _ = l.dstIdxCommitted.Recv()

				w.Go(func() {
					r, perr := host.Propose(ctx, "b-2", encodeBatchTestCmd(testBatchOpBlind, "k2", "v2"), nil)
					outs[1].Send(outcome{res: r, err: perr})
				})
				if !waitForReadyAppliesDST(h, w, host, 1) {
					return
				}
				releaseHold()
				_, _ = batch1Started.Recv()

				// While batch #1 ([1,2]) is blocked inside ApplyBatch, launch
				// 15 more Propose callers [3..17] and prove ALL 15 enqueue into
				// readyApplies without waiting for ApplyBatch #1.
				for i := batch1Size + 1; i <= total; i++ {
					i := i
					w.Go(func() {
						k := fmt.Sprintf("k%d", i)
						v := fmt.Sprintf("v%d", i)
						r, perr := host.Propose(ctx, "b-"+k, encodeBatchTestCmd(testBatchOpBlind, k, v), nil)
						outs[i-1].Send(outcome{res: r, err: perr})
					})
				}
				if !waitForReadyAppliesDST(h, w, host, batch2Size) {
					unblockBatch1()
					return
				}

				unblockBatch1()

				seenIdxs := make([]bool, total+1)
				for i := 0; i < total; i++ {
					o, _ := outs[i].Recv()
					if o.err != nil {
						h.Failf("Propose(%d) err: %v", i+1, o.err)
						return
					}
					idx := o.res.Watermark.Index
					if i < batch1Size {
						if idx != uint64(i+1) {
							h.Failf("Propose(%d) index=%d, want %d", i+1, idx, i+1)
							return
						}
					} else if idx < batch1Size+1 || idx > total {
						h.Failf("Propose(%d) index=%d out of [%d..%d]", i+1, idx, batch1Size+1, total)
						return
					}
					if seenIdxs[idx] {
						h.Failf("duplicate committed index %d", idx)
						return
					}
					seenIdxs[idx] = true
					wantResp := fmt.Sprintf("blind:k%d=v%d", i+1, i+1)
					if string(o.res.Response) != wantResp {
						h.Failf("Propose(%d) resp=%q, want %q", i+1, string(o.res.Response), wantResp)
						return
					}
				}

				sizes, idxs := spy.snapshot()
				if len(sizes) != 2 || sizes[0] != batch1Size || sizes[1] != batch2Size {
					h.Failf("expected ApplyBatch sizes [%d %d], got sizes=%v idxs=%v", batch1Size, batch2Size, sizes, idxs)
					return
				}
				for i := 0; i < batch2Size; i++ {
					if idxs[1][i] != uint64(i+batch1Size+1) {
						h.Failf("batch #2 idxs=%v, want [%d..%d]", idxs[1], batch1Size+1, total)
						return
					}
				}
				completed = true
			})
		}, nil)
		if res.Err != nil {
			t.Fatalf("dsttest.RunSeed failed (kind=%s): %v", res.Kind, res.Err)
		}
		if !completed {
			t.Fatalf("host goroutine stalled/deadlocked before completing (opMu held across in-flight ApplyBatch)")
		}
	})
}

func TestPartitionHost_ProposeContinuousLoadNoDrainerStarvation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	l := newBatchTestLoglet("p-rp5-nostarve", 1)
	var inBatch atomic.Bool
	host, err := OpenPartitionHost(ctx, PartitionHostConfig{
		PartitionID:            "p-rp5-nostarve",
		OwnerID:                "owner-1",
		DBDir:                  filepath.Join(t.TempDir(), "db"),
		Loglet:                 l,
		AllowNoSnapshotBackend: true,
		ApplyFuncFactory: func(db *treedb.DB) replication.ApplyFunc {
			base := makeBatchTestApplyFunc(db)
			return func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
				if !inBatch.Load() {
					time.Sleep(150 * time.Microsecond)
				}
				return base(batch, env)
			}
		},
		CanBatchApply: testCanBatchCmd,
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost: %v", err)
	}
	defer func() { _ = host.Close() }()

	spy := &spyBatchApplier{
		inner: host.applier,
		onBatchCall: func(_ int, _ context.Context, _ []replication.CommandEnvelope) error {
			inBatch.Store(true)
			time.Sleep(150 * time.Microsecond)
			return nil
		},
	}
	// Reset inBatch after inner ApplyBatch completes via thin wrapper.
	wrapper := &flagResetBatchApplier{inner: spy, flag: &inBatch}
	host.opMu.Lock()
	host.batchApplierOverride = wrapper
	host.opMu.Unlock()

	const (
		workers      = 16
		opsPerWorker = 40
	)
	var (
		wg         sync.WaitGroup
		firstErr   atomic.Value
		maxOpNanos atomic.Int64
		workerDone [workers]atomic.Int64
	)

	wg.Add(workers)
	for w := 0; w < workers; w++ {
		w := w
		go func() {
			defer wg.Done()
			for i := 0; i < opsPerWorker; i++ {
				k := fmt.Sprintf("w%02d-k%03d", w, i)
				v := fmt.Sprintf("v%03d", i)
				start := time.Now()
				res, perr := host.Propose(ctx, "", encodeBatchTestCmd(testBatchOpBlind, k, v), nil)
				dur := time.Since(start).Nanoseconds()
				for {
					prev := maxOpNanos.Load()
					if dur <= prev || maxOpNanos.CompareAndSwap(prev, dur) {
						break
					}
				}
				if perr != nil {
					firstErr.CompareAndSwap(nil, perr)
					return
				}
				want := fmt.Sprintf("blind:%s=%s", k, v)
				if string(res.Response) != want {
					firstErr.CompareAndSwap(nil, fmt.Errorf("worker %d op %d resp=%q want %q", w, i, string(res.Response), want))
					return
				}
				workerDone[w].Add(1)
			}
		}()
	}
	wg.Wait()

	if ev := firstErr.Load(); ev != nil {
		t.Fatalf("Propose error under continuous load: %v", ev)
	}
	for w := 0; w < workers; w++ {
		if got := workerDone[w].Load(); got != opsPerWorker {
			t.Fatalf("worker %d completed %d ops, want %d", w, got, opsPerWorker)
		}
	}

	sizes, _ := spy.snapshot()
	totalBatched := 0
	maxBatch := 0
	for _, sz := range sizes {
		totalBatched += sz
		if sz > maxBatch {
			maxBatch = sz
		}
	}
	if maxBatch < 4 {
		t.Fatalf("expected coalescing under continuous c=%d load (maxBatch >= 4), got maxBatch=%d sizes=%v", workers, maxBatch, sizes)
	}
	if maxDur := time.Duration(maxOpNanos.Load()); maxDur > 2*time.Second {
		t.Fatalf("detected potential drainer starvation: max single-op latency %s > 2s (batches=%d totalBatched=%d)", maxDur, len(sizes), totalBatched)
	}

	wm, err := host.Watermark()
	if err != nil || wm.Index != workers*opsPerWorker {
		t.Fatalf("final watermark=%+v err=%v, want index %d", wm, err, workers*opsPerWorker)
	}
}

func TestPartitionHost_ProposeCancelledWhileClaimedByInFlightBatch(t *testing.T) {
	t.Run("batch_succeeds_with_preloaded_poke_no_spin", func(t *testing.T) {
		dbDir := filepath.Join(t.TempDir(), "db")
		completed := false
		res := dsttest.RunSeed(1, dsttest.Options{
			ExactTime:         true,
			DeterminismChecks: -1,
		}, func(h *dsttest.Harness) {
			h.Host("cancel-claimed-ok", func(w *dst.World) {
				ctx := dst.WithWorld(context.Background(), w)
				l := newBatchTestLoglet("p-rp5-claimed-ok", 1)
				l.holdIdx = 1
				l.world = w
				l.dstHoldCh = dst.MakeChan[struct{}](w, 0)
				l.dstIdxCommitted = dst.MakeChan[struct{}](w, 1)

				var releaseHoldOnce sync.Once
				releaseHold := func() { releaseHoldOnce.Do(func() { l.dstHoldCh.Close() }) }

				batchStarted := dst.MakeChan[struct{}](w, 1)
				releaseBatch := dst.MakeChan[struct{}](w, 0)
				var releaseBatchOnce sync.Once
				unblockBatch := func() { releaseBatchOnce.Do(func() { releaseBatch.Close() }) }

				host, err := OpenPartitionHost(ctx, PartitionHostConfig{
					PartitionID:            "p-rp5-claimed-ok",
					OwnerID:                "owner-1",
					DBDir:                  dbDir,
					Loglet:                 l,
					AllowNoSnapshotBackend: true,
					ApplyFuncFactory:       makeBatchTestApplyFunc,
					CanBatchApply:          testCanBatchCmd,
					World:                  w,
				})
				if err != nil {
					h.Failf("OpenPartitionHost: %v", err)
					return
				}
				defer func() {
					releaseHold()
					unblockBatch()
					_ = host.Close()
				}()

				spy := &spyBatchApplier{
					inner: host.applier,
					onBatchCall: func(callNum int, _ context.Context, _ []replication.CommandEnvelope) error {
						if callNum == 1 {
							batchStarted.TrySend(struct{}{})
							_, _ = releaseBatch.Recv()
						}
						return nil
					},
				}
				host.opMu.Lock()
				host.batchApplierOverride = spy
				host.opMu.Unlock()

				type outcome struct {
					res AppendResult
					err error
				}
				outs := make([]dst.Chan[outcome], 4)
				for i := range outs {
					outs[i] = dst.MakeChan[outcome](w, 1)
				}

				ctx2, cancel2 := dst.WithCancel(w, ctx)
				defer cancel2()

				w.Go(func() {
					r, perr := host.Propose(ctx, "ok-1", encodeBatchTestCmd(testBatchOpBlind, "k1", "v1"), nil)
					outs[0].Send(outcome{res: r, err: perr})
				})
				_, _ = l.dstIdxCommitted.Recv()

				for i := 2; i <= 4; i++ {
					i := i
					c := ctx
					if i == 2 {
						c = ctx2
					}
					w.Go(func() {
						k := fmt.Sprintf("k%d", i)
						v := fmt.Sprintf("v%d", i)
						r, perr := host.Propose(c, "ok-"+k, encodeBatchTestCmd(testBatchOpBlind, k, v), nil)
						outs[i-1].Send(outcome{res: r, err: perr})
					})
					if !waitForReadyAppliesDST(h, w, host, i-1) {
						return
					}
				}

				// Grab pointer to req2 before releasing hold so we can pre-load
				// req2.poke while req2 is claimed by the in-flight batch.
				host.opMu.Lock()
				req2 := host.readyApplies[2]
				host.opMu.Unlock()

				releaseHold()
				_, _ = batchStarted.Recv()

				// Pre-load req2.poke and cancel ctx2 while batch #1 holds
				// applyMu -> dbMu. Propose(2) must not spin on stale poke and
				// must block strictly on req2.done until batch #1 completes.
				if req2 != nil {
					req2.poke.TrySend(struct{}{})
				}
				cancel2()
				w.Sleep(500 * time.Microsecond)

				unblockBatch()

				for i := 0; i < 4; i++ {
					o, _ := outs[i].Recv()
					if o.err != nil {
						h.Failf("Propose(%d) err: %v (batch succeeded while claimed)", i+1, o.err)
						return
					}
					want := fmt.Sprintf("blind:k%d=v%d", i+1, i+1)
					if string(o.res.Response) != want || o.res.Watermark.Index != uint64(i+1) {
						h.Failf("Propose(%d) outcome=%+v, want %q at idx %d", i+1, o, want, i+1)
						return
					}
				}

				host.opMu.Lock()
				activeLen := len(host.activeAppends)
				readyLen := len(host.readyApplies)
				host.opMu.Unlock()
				if activeLen != 0 || readyLen != 0 {
					h.Failf("expected empty activeAppends/readyApplies, got active=%d ready=%d", activeLen, readyLen)
					return
				}
				completed = true
			})
		}, nil)
		if res.Err != nil {
			t.Fatalf("dsttest.RunSeed failed (kind=%s): %v", res.Kind, res.Err)
		}
		if !completed {
			t.Fatalf("host goroutine stalled/deadlocked before completing")
		}
	})

	t.Run("batch_fails_and_falls_back_with_preloaded_poke", func(t *testing.T) {
		dbDir := filepath.Join(t.TempDir(), "db")
		completed := false
		res := dsttest.RunSeed(1, dsttest.Options{
			ExactTime:         true,
			DeterminismChecks: -1,
		}, func(h *dsttest.Harness) {
			h.Host("cancel-claimed-fb", func(w *dst.World) {
				ctx := dst.WithWorld(context.Background(), w)
				l := newBatchTestLoglet("p-rp5-claimed-fb", 1)
				l.holdIdx = 1
				l.world = w
				l.dstHoldCh = dst.MakeChan[struct{}](w, 0)
				l.dstIdxCommitted = dst.MakeChan[struct{}](w, 1)

				var releaseHoldOnce sync.Once
				releaseHold := func() { releaseHoldOnce.Do(func() { l.dstHoldCh.Close() }) }

				batchStarted := dst.MakeChan[struct{}](w, 1)
				releaseBatch := dst.MakeChan[struct{}](w, 0)
				var releaseBatchOnce sync.Once
				unblockBatch := func() { releaseBatchOnce.Do(func() { releaseBatch.Close() }) }

				host, err := OpenPartitionHost(ctx, PartitionHostConfig{
					PartitionID:            "p-rp5-claimed-fb",
					OwnerID:                "owner-1",
					DBDir:                  dbDir,
					Loglet:                 l,
					AllowNoSnapshotBackend: true,
					ApplyFuncFactory:       makeBatchTestApplyFunc,
					CanBatchApply:          testCanBatchCmd,
					World:                  w,
				})
				if err != nil {
					h.Failf("OpenPartitionHost: %v", err)
					return
				}
				defer func() {
					releaseHold()
					unblockBatch()
					_ = host.Close()
				}()

				spy := &spyBatchApplier{
					inner: host.applier,
					onBatchCall: func(callNum int, _ context.Context, _ []replication.CommandEnvelope) error {
						if callNum == 1 {
							batchStarted.TrySend(struct{}{})
							_, _ = releaseBatch.Recv()
							return errors.New("injected batch failure during claimed cancel")
						}
						return nil
					},
				}
				host.opMu.Lock()
				host.batchApplierOverride = spy
				host.opMu.Unlock()

				type outcome struct {
					res AppendResult
					err error
				}
				outs := make([]dst.Chan[outcome], 4)
				for i := range outs {
					outs[i] = dst.MakeChan[outcome](w, 1)
				}

				ctx3, cancel3 := dst.WithCancel(w, ctx)
				defer cancel3()

				w.Go(func() {
					r, perr := host.Propose(ctx, "fb-1", encodeBatchTestCmd(testBatchOpBlind, "k1", "v1"), nil)
					outs[0].Send(outcome{res: r, err: perr})
				})
				_, _ = l.dstIdxCommitted.Recv()

				for i := 2; i <= 4; i++ {
					i := i
					c := ctx
					if i == 3 {
						c = ctx3
					}
					w.Go(func() {
						k := fmt.Sprintf("k%d", i)
						v := fmt.Sprintf("v%d", i)
						r, perr := host.Propose(c, "fb-"+k, encodeBatchTestCmd(testBatchOpBlind, k, v), nil)
						outs[i-1].Send(outcome{res: r, err: perr})
					})
					if !waitForReadyAppliesDST(h, w, host, i-1) {
						return
					}
				}

				host.opMu.Lock()
				req3 := host.readyApplies[3]
				host.opMu.Unlock()

				releaseHold()
				_, _ = batchStarted.Recv()

				if req3 != nil {
					req3.poke.TrySend(struct{}{})
				}
				cancel3()
				w.Sleep(500 * time.Microsecond)

				unblockBatch()

				for _, idx := range []int{0, 1, 3} {
					o, _ := outs[idx].Recv()
					if o.err != nil {
						h.Failf("healthy caller %d failed: %v", idx+1, o.err)
						return
					}
					want := fmt.Sprintf("blind:k%d=v%d", idx+1, idx+1)
					if string(o.res.Response) != want || o.res.Watermark.Index != uint64(idx+1) {
						h.Failf("caller %d outcome=%+v, want %q", idx+1, o, want)
						return
					}
				}
				o2, _ := outs[2].Recv()
				if !errors.Is(o2.err, context.Canceled) {
					h.Failf("expected claimed cancelled waiter 3 to receive context.Canceled, got %+v", o2)
					return
				}

				if err := host.Read(ctx, ReadOptions{Consistency: ReadEventual}, func(db *treedb.DB) error {
					for i := 1; i <= 4; i++ {
						got, gerr := db.Get([]byte(fmt.Sprintf("kv/k%d", i)))
						if gerr != nil || string(got) != fmt.Sprintf("v%d", i) {
							return fmt.Errorf("kv/k%d = %q (err=%v), want v%d", i, string(got), gerr, i)
						}
					}
					return nil
				}); err != nil {
					h.Failf("Read verify: %v", err)
					return
				}

				host.opMu.Lock()
				activeLen := len(host.activeAppends)
				readyLen := len(host.readyApplies)
				host.opMu.Unlock()
				if activeLen != 0 || readyLen != 0 {
					h.Failf("expected empty activeAppends/readyApplies, got active=%d ready=%d", activeLen, readyLen)
					return
				}
				completed = true
			})
		}, nil)
		if res.Err != nil {
			t.Fatalf("dsttest.RunSeed failed (kind=%s): %v", res.Kind, res.Err)
		}
		if !completed {
			t.Fatalf("host goroutine stalled/deadlocked before completing")
		}
	})
}

func TestPartitionHost_ProposeCancelledHeadStillReplaysBeforeNextIndex(t *testing.T) {
	dbDir := filepath.Join(t.TempDir(), "db")
	completed := false
	res := dsttest.RunSeed(1, dsttest.Options{
		ExactTime:         true,
		DeterminismChecks: -1,
	}, func(h *dsttest.Harness) {
		h.Host("cancel-head-replay", func(w *dst.World) {
			ctx := dst.WithWorld(context.Background(), w)
			l := newBatchTestLoglet("p-rp5-head-replay", 1)
			l.holdIdx = 1
			l.world = w
			l.dstHoldCh = dst.MakeChan[struct{}](w, 0)
			l.dstIdxCommitted = dst.MakeChan[struct{}](w, 1)

			var releaseHoldOnce sync.Once
			releaseHold := func() { releaseHoldOnce.Do(func() { l.dstHoldCh.Close() }) }

			host, err := OpenPartitionHost(ctx, PartitionHostConfig{
				PartitionID:            "p-rp5-head-replay",
				OwnerID:                "owner-1",
				DBDir:                  dbDir,
				Loglet:                 l,
				AllowNoSnapshotBackend: true,
				ApplyFuncFactory:       makeBatchTestApplyFunc,
				CanBatchApply:          testCanBatchCmd,
				World:                  w,
			})
			if err != nil {
				h.Failf("OpenPartitionHost: %v", err)
				return
			}
			defer func() {
				releaseHold()
				_ = host.Close()
			}()

			type outcome struct {
				res AppendResult
				err error
			}
			out1 := dst.MakeChan[outcome](w, 1)
			out3 := dst.MakeChan[outcome](w, 1)

			// Index 1 commits blind write x=v1 and holds.
			w.Go(func() {
				r, perr := host.Propose(ctx, "hr-1", encodeBatchTestCmd(testBatchOpBlind, "x", "v1"), nil)
				out1.Send(outcome{res: r, err: perr})
			})
			_, _ = l.dstIdxCommitted.Recv()

			// Index 2 is committed in loglet (x=v2) and parked in readyApplies
			// with an already-cancelled ctx so when index 1 finishes, index 2
			// is the head waiter (expectedNext == 2) with ctx.Err() != nil.
			env2 := replication.CommandEnvelope{
				Version:        replication.EnvelopeVersionV1,
				Watermark:      replication.Watermark{PartitionID: "p-rp5-head-replay", Epoch: 1},
				IdempotencyKey: "hr-2",
				Payload:        encodeBatchTestCmd(testBatchOpBlind, "x", "v2"),
			}
			wm2, err := l.appendDirect(env2)
			if err != nil || wm2.Index != 2 {
				h.Failf("appendDirect(2): wm=%+v err=%v", wm2, err)
				return
			}
			env2.Watermark = wm2
			cancel2Ctx, cancel2 := dst.WithCancel(w, ctx)
			cancel2()
			req2 := &proposeApplyReq{
				ctx:  cancel2Ctx,
				env:  env2,
				fn:   host.applyFn,
				done: dst.MakeChan[readyApplyOutcome](host.world, 1),
				poke: dst.MakeChan[struct{}](host.world, 1),
			}
			host.opMu.Lock()
			host.readyApplies[2] = req2
			host.opMu.Unlock()

			// Index 3 is an RMW on key x: MUST see x=="v2" (proving committed
			// index 2 was replayed before index 3 applied, NOT skipped!).
			w.Go(func() {
				r, perr := host.Propose(ctx, "hr-3", encodeBatchTestCmd(testBatchOpRMW, "x", "after2"), nil)
				out3.Send(outcome{res: r, err: perr})
			})
			if !waitForReadyAppliesDST(h, w, host, 2) {
				return
			}

			releaseHold()

			o1, _ := out1.Recv()
			o2, _ := req2.done.Recv()
			o3, _ := out3.Recv()
			if o1.err != nil || string(o1.res.Response) != "blind:x=v1" {
				h.Failf("idx 1 unexpected: %+v", o1)
				return
			}
			if !errors.Is(o2.err, context.Canceled) {
				h.Failf("idx 2 expected context.Canceled, got %+v", o2)
				return
			}
			if o3.err != nil || string(o3.res.Response) != "rmw:v2->v2+after2" || o3.res.Watermark.Index != 3 {
				h.Failf("idx 3 expected rmw:v2->v2+after2 (proving idx 2 replayed), got %+v", o3)
				return
			}

			if err := host.Read(ctx, ReadOptions{Consistency: ReadEventual}, func(db *treedb.DB) error {
				got, gerr := db.Get([]byte("kv/x"))
				if gerr != nil || string(got) != "v2+after2" {
					return fmt.Errorf("kv/x = %q (err=%v), want v2+after2", string(got), gerr)
				}
				return nil
			}); err != nil {
				h.Failf("Read verify: %v", err)
				return
			}
			completed = true
		})
	}, nil)
	if res.Err != nil {
		t.Fatalf("dsttest.RunSeed failed (kind=%s): %v", res.Kind, res.Err)
	}
	if !completed {
		t.Fatalf("host goroutine stalled/deadlocked before completing")
	}
}

func TestPartitionHost_PokedCancelledHeadHandsBatonToParkedSuccessor(t *testing.T) {
	// Test both:
	// 1. Direct deterministic interleaving where G1 finishes Apply(1) and pokes
	//    G2 while ctx2 is cancelled before G2 reaches evictCancelledHeadReadyAppliesLocked.
	// 2. Multi-seed race between G1 baton handoff and cancel2() so dst.Select3
	//    exercises both OnRecv(req.poke) and OnDone(ctx).
	for seed := uint64(1); seed <= 16; seed++ {
		seed := seed
		dbDir := filepath.Join(t.TempDir(), fmt.Sprintf("db-seed-%d", seed))
		completed := false
		res := dsttest.RunSeed(seed, dsttest.Options{
			ExactTime:         true,
			DeterminismChecks: -1,
		}, func(h *dsttest.Harness) {
			h.Host("poked-cancel-baton", func(w *dst.World) {
				ctx := dst.WithWorld(context.Background(), w)
				l := newBatchTestLoglet("p-rp5-poked-cancel", 1)

				apply1Started := dst.MakeChan[struct{}](w, 1)
				releaseApply1 := dst.MakeChan[struct{}](w, 0)
				var releaseOnce sync.Once
				release := func() { releaseOnce.Do(func() { releaseApply1.Close() }) }

				host, err := OpenPartitionHost(ctx, PartitionHostConfig{
					PartitionID:            "p-rp5-poked-cancel",
					OwnerID:                "owner-1",
					DBDir:                  dbDir,
					Loglet:                 l,
					AllowNoSnapshotBackend: true,
					ApplyFuncFactory: func(db *treedb.DB) replication.ApplyFunc {
						base := makeBatchTestApplyFunc(db)
						return func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
							if env.Watermark.Index == 1 {
								apply1Started.TrySend(struct{}{})
								_, _ = releaseApply1.Recv()
							}
							return base(batch, env)
						}
					},
					CanBatchApply: testCanBatchCmd,
					World:         w,
				})
				if err != nil {
					h.Failf("OpenPartitionHost: %v", err)
					return
				}
				defer func() {
					release()
					_ = host.Close()
				}()

				type outcome struct {
					res AppendResult
					err error
				}
				out1 := dst.MakeChan[outcome](w, 0)
				out2 := dst.MakeChan[outcome](w, 1)
				out3 := dst.MakeChan[outcome](w, 1)

				ctx2, cancel2 := dst.WithCancel(w, ctx)
				defer cancel2()

				// G1 holds Apply(1) (applyDrainerActive == true, inFlightAppends == 0).
				w.Go(func() {
					r, perr := host.Propose(ctx, "pcb-1", encodeBatchTestCmd(testBatchOpBlind, "x", "v1"), nil)
					out1.Send(outcome{res: r, err: perr})
				})
				_, _ = apply1Started.Recv()

				// G2 (idx=2) commits x=v2 and parks with needTimer == false.
				w.Go(func() {
					r, perr := host.Propose(ctx2, "pcb-2", encodeBatchTestCmd(testBatchOpBlind, "x", "v2"), nil)
					out2.Send(outcome{res: r, err: perr})
				})
				if !waitForReadyAppliesDST(h, w, host, 1) {
					return
				}

				// G3 (idx=3) commits RMW on x and parks with needTimer == false.
				w.Go(func() {
					r, perr := host.Propose(ctx, "pcb-3", encodeBatchTestCmd(testBatchOpRMW, "x", "after2"), nil)
					out3.Send(outcome{res: r, err: perr})
				})
				if !waitForReadyAppliesDST(h, w, host, 2) {
					return
				}

				// Release Apply(1). G1 hands off the baton by poking G2 while
				// ctx2 is still live; cancel ctx2 concurrently as G1 completes
				// so G2 wakes on req2.poke with ctx2.Err() != nil and evicts
				// itself via evictCancelledHeadReadyAppliesLocked().
				release()
				o1, _ := out1.Recv()
				cancel2()

				if o1.err != nil || o1.res.Watermark.Index != 1 || string(o1.res.Response) != "blind:x=v1" {
					h.Failf("seed=%d idx 1 unexpected: %+v", seed, o1)
					return
				}

				// G3 MUST NOT hang; whether G2 applied before cancel2 or was
				// cancelled and evicted, committed index 2 MUST be applied/replayed
				// before index 3 executes its RMW on x.
				o2, _ := out2.Recv()
				o3, _ := out3.Recv()
				if o2.err != nil && !errors.Is(o2.err, context.Canceled) {
					h.Failf("seed=%d idx 2 unexpected err: %v", seed, o2.err)
					return
				}
				if o3.err != nil || o3.res.Watermark.Index != 3 || string(o3.res.Response) != "rmw:v2->v2+after2" {
					h.Failf("seed=%d idx 3 expected rmw:v2->v2+after2 at idx 3, got %+v", seed, o3)
					return
				}

				if err := host.Read(ctx, ReadOptions{Consistency: ReadEventual}, func(db *treedb.DB) error {
					got, gerr := db.Get([]byte("kv/x"))
					if gerr != nil || string(got) != "v2+after2" {
						return fmt.Errorf("kv/x = %q (err=%v), want v2+after2", string(got), gerr)
					}
					return nil
				}); err != nil {
					h.Failf("seed=%d Read verify: %v", seed, err)
					return
				}
				completed = true
			})
		}, nil)
		if res.Err != nil {
			t.Fatalf("seed=%d dsttest.RunSeed failed (kind=%s): %v", seed, res.Kind, res.Err)
		}
		if !completed {
			t.Fatalf("seed=%d host goroutine stalled/deadlocked (missed baton handoff from evicted cancelled head)", seed)
		}
	}
}

func TestPartitionHost_EvictedCancelledHeadReArmsFallbackTimerWithInFlightAppend(t *testing.T) {
	dbDir := filepath.Join(t.TempDir(), "db")
	completed := false
	res := dsttest.RunSeed(1, dsttest.Options{
		ExactTime:         true,
		DeterminismChecks: -1,
	}, func(h *dsttest.Harness) {
		h.Host("evicted-head-rearm-timer", func(w *dst.World) {
			ctx := dst.WithWorld(context.Background(), w)
			l := newBatchTestLoglet("p-rp5-rearm-timer", 1)
			l.holdIdx = 1
			l.world = w
			l.dstHoldCh = dst.MakeChan[struct{}](w, 0)
			l.dstIdxCommitted = dst.MakeChan[struct{}](w, 1)

			var releaseHoldOnce sync.Once
			releaseHold := func() { releaseHoldOnce.Do(func() { l.dstHoldCh.Close() }) }

			host, err := OpenPartitionHost(ctx, PartitionHostConfig{
				PartitionID:            "p-rp5-rearm-timer",
				OwnerID:                "owner-1",
				DBDir:                  dbDir,
				Loglet:                 l,
				AllowNoSnapshotBackend: true,
				ApplyFuncFactory:       makeBatchTestApplyFunc,
				CanBatchApply:          testCanBatchCmd,
				World:                  w,
			})
			if err != nil {
				h.Failf("OpenPartitionHost: %v", err)
				return
			}
			defer func() {
				releaseHold()
				_ = host.Close()
			}()

			type outcome struct {
				res AppendResult
				err error
			}
			out1 := dst.MakeChan[outcome](w, 1)
			out3 := dst.MakeChan[outcome](w, 1)
			out4 := dst.MakeChan[outcome](w, 1)

			// G1 commits index 1 (x=v1) and stalls inside l.Append so
			// host.inFlightAppends == 1 throughout the eviction sequence.
			w.Go(func() {
				r, perr := host.Propose(ctx, "rt-1", encodeBatchTestCmd(testBatchOpBlind, "x", "v1"), nil)
				out1.Send(outcome{res: r, err: perr})
			})
			_, _ = l.dstIdxCommitted.Recv()

			// Index 2 (x=v2) is committed in loglet and parked as the head waiter
			// in readyApplies[2] (initially live so G3 and G4 park with
			// needTimer == false behind head index 2).
			env2 := replication.CommandEnvelope{
				Version:        replication.EnvelopeVersionV1,
				Watermark:      replication.Watermark{PartitionID: "p-rp5-rearm-timer", Epoch: 1},
				IdempotencyKey: "rt-2",
				Payload:        encodeBatchTestCmd(testBatchOpBlind, "x", "v2"),
			}
			wm2, err := l.appendDirect(env2)
			if err != nil || wm2.Index != 2 {
				h.Failf("appendDirect(2): wm=%+v err=%v", wm2, err)
				return
			}
			env2.Watermark = wm2
			ctx2, cancel2 := dst.WithCancel(w, ctx)
			defer cancel2()
			req2 := &proposeApplyReq{
				ctx:  ctx2,
				env:  env2,
				fn:   host.applyFn,
				done: dst.MakeChan[readyApplyOutcome](host.world, 1),
				poke: dst.MakeChan[struct{}](host.world, 1),
			}
			host.opMu.Lock()
			host.readyApplies[2] = req2
			host.opMu.Unlock()

			// G3 (idx=3) commits RMW on x and parks with needTimer == false.
			w.Go(func() {
				r, perr := host.Propose(ctx, "rt-3", encodeBatchTestCmd(testBatchOpRMW, "x", "after2"), nil)
				out3.Send(outcome{res: r, err: perr})
			})
			if !waitForReadyAppliesDST(h, w, host, 2) {
				return
			}

			// G4 (idx=4) commits blind write y=v4 and parks with needTimer == false.
			w.Go(func() {
				r, perr := host.Propose(ctx, "rt-4", encodeBatchTestCmd(testBatchOpBlind, "y", "v4"), nil)
				out4.Send(outcome{res: r, err: perr})
			})
			if !waitForReadyAppliesDST(h, w, host, 3) {
				return
			}

			host.opMu.Lock()
			req4 := host.readyApplies[4]
			inFlight := host.inFlightAppends
			host.opMu.Unlock()
			if req4 == nil || inFlight != 1 {
				h.Failf("expected req4 parked with inFlightAppends=1, got req4=%v inFlight=%d", req4 != nil, inFlight)
				return
			}

			// Cancel head idx=2 and wake higher waiter idx=4 via poke while
			// inFlightAppends == 1. G4 evicts idx=2 and MUST poke the new head
			// idx=3 so G3 arms its fallback timer and completes promptly even
			// while idx=1 remains stalled in l.Append.
			cancel2()
			req4.poke.TrySend(struct{}{})

			o2, _ := req2.done.Recv()
			if !errors.Is(o2.err, context.Canceled) {
				h.Failf("idx 2 expected context.Canceled, got %+v", o2)
				return
			}

			o3, _ := out3.Recv()
			if o3.err != nil || o3.res.Watermark.Index != 3 || string(o3.res.Response) != "rmw:v2->v2+after2" {
				h.Failf("idx 3 expected rmw:v2->v2+after2 at idx 3, got %+v", o3)
				return
			}
			o4, _ := out4.Recv()
			if o4.err != nil || o4.res.Watermark.Index != 4 || string(o4.res.Response) != "blind:y=v4" {
				h.Failf("idx 4 expected blind:y=v4 at idx 4, got %+v", o4)
				return
			}

			// Release stalled idx=1 Append; it must receive its cached replay
			// result cleanly.
			releaseHold()
			o1, _ := out1.Recv()
			if o1.err != nil || o1.res.Watermark.Index != 1 || string(o1.res.Response) != "blind:x=v1" || o1.res.Duplicate {
				h.Failf("idx 1 expected blind:x=v1 Duplicate=false at idx 1, got %+v", o1)
				return
			}

			if err := host.Read(ctx, ReadOptions{Consistency: ReadEventual}, func(db *treedb.DB) error {
				gx, gerr := db.Get([]byte("kv/x"))
				if gerr != nil || string(gx) != "v2+after2" {
					return fmt.Errorf("kv/x = %q (err=%v), want v2+after2", string(gx), gerr)
				}
				gy, gerr := db.Get([]byte("kv/y"))
				if gerr != nil || string(gy) != "v4" {
					return fmt.Errorf("kv/y = %q (err=%v), want v4", string(gy), gerr)
				}
				return nil
			}); err != nil {
				h.Failf("Read verify: %v", err)
				return
			}
			completed = true
		})
	}, nil)
	if res.Err != nil {
		t.Fatalf("dsttest.RunSeed failed (kind=%s): %v", res.Kind, res.Err)
	}
	if !completed {
		t.Fatalf("host goroutine stalled/deadlocked (lost fallback timer after head eviction with inFlightAppends > 0)")
	}
}

func TestPartitionHost_RestoreOrAbortWaitersDuplicateSlotDoesNotLeak(t *testing.T) {
	ctx := context.Background()
	l := newBatchTestLoglet("p-rp5-dup-restore", 1)
	host, err := OpenPartitionHost(ctx, PartitionHostConfig{
		PartitionID:            "p-rp5-dup-restore",
		OwnerID:                "owner-1",
		DBDir:                  filepath.Join(t.TempDir(), "db"),
		Loglet:                 l,
		AllowNoSnapshotBackend: true,
		ApplyFuncFactory:       makeBatchTestApplyFunc,
		CanBatchApply:          testCanBatchCmd,
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost: %v", err)
	}
	defer func() { _ = host.Close() }()

	orig := &proposeApplyReq{
		ctx:     ctx,
		env:     replication.CommandEnvelope{Watermark: replication.Watermark{PartitionID: "p-rp5-dup-restore", Epoch: 1, Index: 5}},
		claimed: true,
		done:    dst.MakeChan[readyApplyOutcome](host.world, 1),
		poke:    dst.MakeChan[struct{}](host.world, 1),
	}
	dup := &proposeApplyReq{
		ctx:  ctx,
		env:  replication.CommandEnvelope{Watermark: replication.Watermark{PartitionID: "p-rp5-dup-restore", Epoch: 1, Index: 5}},
		done: dst.MakeChan[readyApplyOutcome](host.world, 1),
		poke: dst.MakeChan[struct{}](host.world, 1),
	}
	staleEpoch := &proposeApplyReq{
		ctx:     ctx,
		env:     replication.CommandEnvelope{Watermark: replication.Watermark{PartitionID: "p-rp5-dup-restore", Epoch: 99, Index: 6}},
		claimed: true,
		done:    dst.MakeChan[readyApplyOutcome](host.world, 1),
		poke:    dst.MakeChan[struct{}](host.world, 1),
	}
	otherEpochOccupant := &proposeApplyReq{
		ctx:  ctx,
		env:  replication.CommandEnvelope{Watermark: replication.Watermark{PartitionID: "p-rp5-dup-restore", Epoch: 1, Index: 6}},
		done: dst.MakeChan[readyApplyOutcome](host.world, 1),
		poke: dst.MakeChan[struct{}](host.world, 1),
	}

	host.opMu.Lock()
	host.readyApplies[5] = dup
	host.readyApplies[6] = otherEpochOccupant
	host.restoreOrAbortWaitersLocked([]*proposeApplyReq{orig, staleEpoch}, false)
	slot5 := host.readyApplies[5]
	slot6 := host.readyApplies[6]
	host.opMu.Unlock()

	if slot5 != orig {
		t.Fatalf("expected original waiter restored to slot 5, got %v", slot5)
	}
	if orig.claimed {
		t.Fatalf("expected restored waiter claimed=false")
	}
	dupOut, _, gotDup := dup.done.TryRecv()
	if !gotDup || !errors.Is(dupOut.err, replication.ErrWatermarkMismatch) {
		t.Fatalf("expected duplicate slot occupant to receive ErrWatermarkMismatch, got got=%v out=%+v", gotDup, dupOut)
	}

	if slot6 != otherEpochOccupant {
		t.Fatalf("expected current-epoch occupant at slot 6 preserved, got %v", slot6)
	}
	staleOut, _, gotStale := staleEpoch.done.TryRecv()
	if !gotStale || !errors.Is(staleOut.err, ErrFenced) {
		t.Fatalf("expected stale-epoch waiter to receive ErrFenced, got got=%v out=%+v", gotStale, staleOut)
	}
}

type sparseIndexLoglet struct {
	mu       sync.Mutex
	partID   string
	epoch    uint64
	nextIdx  uint64
	skipIdxs map[uint64]bool
	records  []Record
}

func (l *sparseIndexLoglet) Tier() Tier    { return TierHotSafekeeper }
func (l *sparseIndexLoglet) Epoch() uint64 { return l.epoch }

func (l *sparseIndexLoglet) Append(_ context.Context, env replication.CommandEnvelope) (replication.Watermark, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for {
		l.nextIdx++
		if !l.skipIdxs[l.nextIdx] {
			break
		}
	}
	wm := replication.Watermark{
		PartitionID: l.partID,
		Epoch:       l.epoch,
		Term:        1,
		Index:       l.nextIdx,
	}
	env.Version = replication.EnvelopeVersionV1
	env.Watermark = wm
	raw, err := replication.EncodeEnvelope(env)
	if err != nil {
		return replication.Watermark{}, err
	}
	l.records = append(l.records, Record{
		Watermark:      wm,
		IdempotencyKey: env.IdempotencyKey,
		Payload:        append([]byte(nil), env.Payload...),
		RawEnvelope:    raw,
	})
	return wm, nil
}

func (l *sparseIndexLoglet) ReadRange(_ context.Context, fromIndex uint64, limit int) ([]Record, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []Record
	for _, r := range l.records {
		if r.Watermark.Index < fromIndex {
			continue
		}
		out = append(out, r)
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, nil
}

func (l *sparseIndexLoglet) Seal(_ context.Context) (uint64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.nextIdx, nil
}

func (l *sparseIndexLoglet) Watermark(_ context.Context) (replication.Watermark, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return replication.Watermark{
		PartitionID: l.partID,
		Epoch:       l.epoch,
		Term:        1,
		Index:       l.nextIdx,
	}, nil
}

func (l *sparseIndexLoglet) Close() error { return nil }

func TestPartitionHost_ProposeSparseRaftIndices(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Skip Raft index 1 (leader election no-op) and index 4 (mid-epoch conf-change).
	l := &sparseIndexLoglet{
		partID:   "p-rp5-sparse",
		epoch:    1,
		skipIdxs: map[uint64]bool{1: true, 4: true},
	}
	host, err := OpenPartitionHost(ctx, PartitionHostConfig{
		PartitionID:            "p-rp5-sparse",
		OwnerID:                "owner-1",
		DBDir:                  filepath.Join(t.TempDir(), "db"),
		Loglet:                 l,
		AllowNoSnapshotBackend: true,
		ApplyFuncFactory:       makeBatchTestApplyFunc,
		CanBatchApply:          testCanBatchCmd,
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost: %v", err)
	}
	defer func() { _ = host.Close() }()

	wantIdxs := []uint64{2, 3, 5, 6}
	for i, wantIdx := range wantIdxs {
		k := fmt.Sprintf("k%d", i+1)
		v := fmt.Sprintf("v%d", i+1)
		res, perr := host.Propose(ctx, "sp-"+k, encodeBatchTestCmd(testBatchOpBlind, k, v), nil)
		if perr != nil {
			t.Fatalf("Propose(%d) err: %v", i+1, perr)
		}
		if res.Watermark.Index != wantIdx {
			t.Fatalf("Propose(%d) index=%d, want %d", i+1, res.Watermark.Index, wantIdx)
		}
	}

	wm, err := host.Watermark()
	if err != nil || wm.Index != 6 {
		t.Fatalf("final Watermark=%+v err=%v, want index 6", wm, err)
	}
}

type flagResetBatchApplier struct {
	inner replication.BatchApplier
	flag  *atomic.Bool
}

func (f *flagResetBatchApplier) ApplyBatch(
	ctx context.Context,
	envs []replication.CommandEnvelope,
	fn replication.ApplyFunc,
) ([]replication.ApplyResult, error) {
	defer f.flag.Store(false)
	return f.inner.ApplyBatch(ctx, envs, fn)
}

type slowSyncBatchApplier struct {
	inner      replication.BatchApplier
	syncDelay  time.Duration
	inBatch    *atomic.Bool
	batchCalls atomic.Int64
	batchEnvs  atomic.Int64
}

func (s *slowSyncBatchApplier) ApplyBatch(
	ctx context.Context,
	envs []replication.CommandEnvelope,
	fn replication.ApplyFunc,
) ([]replication.ApplyResult, error) {
	s.inBatch.Store(true)
	defer s.inBatch.Store(false)
	time.Sleep(s.syncDelay)
	s.batchCalls.Add(1)
	s.batchEnvs.Add(int64(len(envs)))
	return s.inner.ApplyBatch(ctx, envs, fn)
}

func BenchmarkPartitionHost_Propose_SlowSync_c64(b *testing.B) {
	const syncDelay = 500 * time.Microsecond

	cases := []struct {
		name     string
		canBatch func(replication.CommandEnvelope) bool
	}{
		{name: "SingleApply_c64", canBatch: nil},
		{name: "BatchApply_c64", canBatch: testCanBatchCmd},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			ctx := context.Background()
			l := newBatchTestLoglet("p-bench-slowsync", 1)
			var (
				inBatch     atomic.Bool
				singleCalls atomic.Int64
			)
			host, err := OpenPartitionHost(ctx, PartitionHostConfig{
				PartitionID:            "p-bench-slowsync",
				OwnerID:                "owner-1",
				DBDir:                  filepath.Join(b.TempDir(), "db"),
				Loglet:                 l,
				AllowNoSnapshotBackend: true,
				ApplyFuncFactory: func(db *treedb.DB) replication.ApplyFunc {
					base := makeBatchTestApplyFunc(db)
					return func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
						if !inBatch.Load() {
							time.Sleep(syncDelay)
							singleCalls.Add(1)
						}
						return base(batch, env)
					}
				},
				CanBatchApply: tc.canBatch,
			})
			if err != nil {
				b.Fatalf("OpenPartitionHost: %v", err)
			}
			defer func() { _ = host.Close() }()

			slowBatch := &slowSyncBatchApplier{
				inner:     host.applier,
				syncDelay: syncDelay,
				inBatch:   &inBatch,
			}
			host.opMu.Lock()
			host.batchApplierOverride = slowBatch
			host.opMu.Unlock()

			const workers = 64
			payloads := make([][]byte, workers)
			for w := 0; w < workers; w++ {
				payloads[w] = encodeBatchTestCmd(testBatchOpBlind, fmt.Sprintf("slow-k-%02d", w), "0123456789abcdef0123456789abcdef")
			}

			var nextOp atomic.Int64
			var firstErr atomic.Value

			b.ResetTimer()
			var wg sync.WaitGroup
			wg.Add(workers)
			for w := 0; w < workers; w++ {
				payload := payloads[w]
				go func() {
					defer wg.Done()
					for {
						idx := nextOp.Add(1)
						if idx > int64(b.N) {
							return
						}
						if _, perr := host.Propose(ctx, "", payload, nil); perr != nil {
							firstErr.CompareAndSwap(nil, perr)
							return
						}
					}
				}()
			}
			wg.Wait()
			b.StopTimer()

			if errVal := firstErr.Load(); errVal != nil {
				b.Fatalf("Propose error: %v", errVal)
			}
			if sec := b.Elapsed().Seconds(); sec > 0 {
				b.ReportMetric(float64(b.N)/sec, "ops/s")
			}
			totalCommits := singleCalls.Load() + slowBatch.batchCalls.Load()
			if totalCommits > 0 {
				b.ReportMetric(float64(b.N)/float64(totalCommits), "envs/commit")
			}
		})
	}
}

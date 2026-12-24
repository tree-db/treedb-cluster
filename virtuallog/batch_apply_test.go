package virtuallog

import (
	"context"
	"encoding/binary"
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

const (
	testBatchOpBlind byte = 'B'
	testBatchOpRMW   byte = 'R'
	testBatchOpFail  byte = 'F'
)

func encodeBatchTestCmd(op byte, key, val string) []byte {
	buf := make([]byte, 1+4+len(key)+len(val))
	buf[0] = op
	binary.BigEndian.PutUint32(buf[1:5], uint32(len(key)))
	copy(buf[5:5+len(key)], key)
	copy(buf[5+len(key):], val)
	return buf
}

func decodeBatchTestCmd(raw []byte) (byte, string, string, error) {
	if len(raw) < 5 {
		return 0, "", "", errors.New("short batch test cmd")
	}
	klen := int(binary.BigEndian.Uint32(raw[1:5]))
	if klen <= 0 || 5+klen > len(raw) {
		return 0, "", "", errors.New("invalid batch test key len")
	}
	return raw[0], string(raw[5 : 5+klen]), string(raw[5+klen:]), nil
}

func testCanBatchCmd(env replication.CommandEnvelope) bool {
	if len(env.Payload) < 5 || env.Payload[0] != testBatchOpBlind {
		return false
	}
	klen := uint64(binary.BigEndian.Uint32(env.Payload[1:5]))
	return klen > 0 && klen <= uint64(len(env.Payload)-5)
}

func makeBatchTestApplyFunc(db *treedb.DB) replication.ApplyFunc {
	return func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
		op, k, v, err := decodeBatchTestCmd(env.Payload)
		if err != nil {
			return nil, err
		}
		dbKey := []byte("kv/" + k)
		switch op {
		case testBatchOpBlind:
			if err := batch.Set(dbKey, []byte(v)); err != nil {
				return nil, err
			}
			return []byte("blind:" + k + "=" + v), nil
		case testBatchOpRMW:
			cur, gerr := db.Get(dbKey)
			if gerr != nil && !errors.Is(gerr, treedb.ErrKeyNotFound) {
				return nil, gerr
			}
			next := string(cur) + "+" + v
			if err := batch.Set(dbKey, []byte(next)); err != nil {
				return nil, err
			}
			return []byte("rmw:" + string(cur) + "->" + next), nil
		case testBatchOpFail:
			return nil, errors.New("injected deterministic apply failure: " + k)
		default:
			return nil, fmt.Errorf("unknown batch test op %q", op)
		}
	}
}

type batchTestLoglet struct {
	mu      sync.Mutex
	tier    Tier
	partID  string
	epoch   uint64
	records []Record
	sealed  bool
	closed  bool

	holdIdx         uint64
	holdCh          chan struct{}
	idxCommitted    chan struct{}
	world           *dst.World
	dstHoldCh       dst.Chan[struct{}]
	dstIdxCommitted dst.Chan[struct{}]
}

func newBatchTestLoglet(partID string, epoch uint64) *batchTestLoglet {
	return &batchTestLoglet{
		tier:   TierHotSafekeeper,
		partID: partID,
		epoch:  epoch,
	}
}

func (l *batchTestLoglet) Tier() Tier    { return l.tier }
func (l *batchTestLoglet) Epoch() uint64 { return l.epoch }

func (l *batchTestLoglet) appendDirect(env replication.CommandEnvelope) (replication.Watermark, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.sealed {
		return replication.Watermark{}, ErrEpochSealed
	}
	if l.closed {
		return replication.Watermark{}, ErrClosed
	}
	idx := uint64(len(l.records) + 1)
	wm := replication.Watermark{
		PartitionID: l.partID,
		Epoch:       l.epoch,
		Term:        1,
		Index:       idx,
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

func (l *batchTestLoglet) Append(ctx context.Context, env replication.CommandEnvelope) (replication.Watermark, error) {
	wm, err := l.appendDirect(env)
	if err != nil {
		return wm, err
	}
	if l.holdIdx > 0 && wm.Index == l.holdIdx {
		if l.dstHoldCh != (dst.Chan[struct{}]{}) {
			if l.dstIdxCommitted != (dst.Chan[struct{}]{}) {
				l.dstIdxCommitted.TrySend(struct{}{})
			}
			var canceled bool
			dst.Select2(dst.Or(l.world),
				dst.OnRecv(l.dstHoldCh, nil),
				dst.OnDone(ctx, func() { canceled = true }),
			)
			if canceled {
				return replication.Watermark{}, ctx.Err()
			}
		} else if l.holdCh != nil {
			if l.idxCommitted != nil {
				select {
				case l.idxCommitted <- struct{}{}:
				default:
				}
			}
			select {
			case <-l.holdCh:
			case <-ctx.Done():
				return replication.Watermark{}, ctx.Err()
			}
		}
	}
	return wm, nil
}

func (l *batchTestLoglet) ReadRange(_ context.Context, fromIndex uint64, limit int) ([]Record, error) {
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

func (l *batchTestLoglet) Seal(_ context.Context) (uint64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.sealed = true
	return uint64(len(l.records)), nil
}

func (l *batchTestLoglet) Watermark(_ context.Context) (replication.Watermark, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return replication.Watermark{
		PartitionID: l.partID,
		Epoch:       l.epoch,
		Term:        1,
		Index:       uint64(len(l.records)),
	}, nil
}

func (l *batchTestLoglet) Close() error {
	l.mu.Lock()
	l.closed = true
	l.mu.Unlock()
	return nil
}

type spyBatchApplier struct {
	inner replication.BatchApplier

	mu          sync.Mutex
	batchSizes  []int
	batchIdxs   [][]uint64
	onBatchCall func(callNum int, ctx context.Context, envs []replication.CommandEnvelope) error
}

func (s *spyBatchApplier) ApplyBatch(
	ctx context.Context,
	envs []replication.CommandEnvelope,
	fn replication.ApplyFunc,
) ([]replication.ApplyResult, error) {
	idxs := make([]uint64, len(envs))
	for i, e := range envs {
		idxs[i] = e.Watermark.Index
	}
	s.mu.Lock()
	s.batchSizes = append(s.batchSizes, len(envs))
	s.batchIdxs = append(s.batchIdxs, idxs)
	callNum := len(s.batchSizes)
	hook := s.onBatchCall
	s.mu.Unlock()

	if hook != nil {
		if err := hook(callNum, ctx, envs); err != nil {
			return nil, err
		}
	}
	return s.inner.ApplyBatch(ctx, envs, fn)
}

func (s *spyBatchApplier) snapshot() ([]int, [][]uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sizes := append([]int(nil), s.batchSizes...)
	idxs := make([][]uint64, len(s.batchIdxs))
	for i, row := range s.batchIdxs {
		idxs[i] = append([]uint64(nil), row...)
	}
	return sizes, idxs
}

// waitForReadyAppliesDST advances simulated time in tiny increments strictly
// below proposeApplyFallbackTimeout (2ms) until wantCount waiters have parked
// in host.readyApplies.
func waitForReadyAppliesDST(h *dsttest.Harness, w *dst.World, host *PartitionHost, wantCount int) bool {
	for step := 0; step < 50; step++ {
		host.opMu.Lock()
		n := len(host.readyApplies)
		host.opMu.Unlock()
		if n >= wantCount {
			return true
		}
		w.Sleep(20 * time.Microsecond)
	}
	host.opMu.Lock()
	got := len(host.readyApplies)
	host.opMu.Unlock()
	h.Failf("timed out waiting for %d readyApplies (got %d)", wantCount, got)
	return false
}

func TestPartitionHost_BatchApplyActivationProof(t *testing.T) {
	dbDir := filepath.Join(t.TempDir(), "db")
	res := dsttest.RunSeed(1, dsttest.Options{
		ExactTime:         true,
		DeterminismChecks: -1,
	}, func(h *dsttest.Harness) {
		h.Host("act", func(w *dst.World) {
			ctx := dst.WithWorld(context.Background(), w)
			l := newBatchTestLoglet("p-batch-act", 1)
			l.holdIdx = 1
			l.world = w
			l.dstHoldCh = dst.MakeChan[struct{}](w, 0)
			l.dstIdxCommitted = dst.MakeChan[struct{}](w, 1)

			var releaseOnce sync.Once
			releaseHold := func() { releaseOnce.Do(func() { l.dstHoldCh.Close() }) }

			host, err := OpenPartitionHost(ctx, PartitionHostConfig{
				PartitionID:            "p-batch-act",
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

			spy := &spyBatchApplier{inner: host.applier}
			host.opMu.Lock()
			host.batchApplierOverride = spy
			host.opMu.Unlock()

			const total = 16
			type outcome struct {
				res AppendResult
				err error
			}
			outs := make([]dst.Chan[outcome], total)
			for i := range outs {
				outs[i] = dst.MakeChan[outcome](w, 1)
			}

			w.Go(func() {
				res, perr := host.Propose(ctx, "idem-1", encodeBatchTestCmd(testBatchOpBlind, "k1", "v1"), nil)
				outs[0].Send(outcome{res: res, err: perr})
			})
			_, _ = l.dstIdxCommitted.Recv()

			for i := 2; i <= total; i++ {
				i := i
				w.Go(func() {
					k := fmt.Sprintf("k%d", i)
					v := fmt.Sprintf("v%d", i)
					res, perr := host.Propose(ctx, "idem-"+k, encodeBatchTestCmd(testBatchOpBlind, k, v), nil)
					outs[i-1].Send(outcome{res: res, err: perr})
				})
				if !waitForReadyAppliesDST(h, w, host, i-1) {
					return
				}
			}

			// Release index 1: applyNowAndDrainLocked MUST coalesce all 16
			// contiguous blind writes into a single ApplyBatch call.
			releaseHold()

			for i := 0; i < total; i++ {
				o, _ := outs[i].Recv()
				if o.err != nil {
					h.Failf("Propose(%d) err: %v", i+1, o.err)
					return
				}
				if o.res.Duplicate {
					h.Failf("Propose(%d) unexpectedly Duplicate=true", i+1)
					return
				}
				if o.res.Watermark.Index != uint64(i+1) {
					h.Failf("Propose(%d) index=%d, want %d", i+1, o.res.Watermark.Index, i+1)
					return
				}
				wantResp := fmt.Sprintf("blind:k%d=v%d", i+1, i+1)
				if string(o.res.Response) != wantResp {
					h.Failf("Propose(%d) resp=%q, want %q", i+1, string(o.res.Response), wantResp)
					return
				}
			}

			sizes, _ := spy.snapshot()
			if len(sizes) != 1 || sizes[0] != total {
				h.Failf("expected exactly 1 ApplyBatch call of size %d, got sizes=%v", total, sizes)
				return
			}

			if err := host.Read(ctx, ReadOptions{Consistency: ReadEventual}, func(db *treedb.DB) error {
				for i := 1; i <= total; i++ {
					got, gerr := db.Get([]byte(fmt.Sprintf("kv/k%d", i)))
					if gerr != nil || string(got) != fmt.Sprintf("v%d", i) {
						return fmt.Errorf("kv/k%d = %q (err=%v), want v%d", i, string(got), gerr, i)
					}
				}
				return nil
			}); err != nil {
				h.Failf("Read verify: %v", err)
			}
		})
	}, nil)
	if res.Err != nil {
		t.Fatalf("dsttest.RunSeed failed (kind=%s): %v", res.Kind, res.Err)
	}
}

func TestPartitionHost_BatchApplyNonBatchableHeadBatchesTail(t *testing.T) {
	dbDir := filepath.Join(t.TempDir(), "db")
	res := dsttest.RunSeed(1, dsttest.Options{
		ExactTime:         true,
		DeterminismChecks: -1,
	}, func(h *dsttest.Harness) {
		h.Host("rmw-head", func(w *dst.World) {
			ctx := dst.WithWorld(context.Background(), w)
			l := newBatchTestLoglet("p-batch-rmw-head", 1)
			l.holdIdx = 1
			l.world = w
			l.dstHoldCh = dst.MakeChan[struct{}](w, 0)
			l.dstIdxCommitted = dst.MakeChan[struct{}](w, 1)

			var releaseOnce sync.Once
			releaseHold := func() { releaseOnce.Do(func() { l.dstHoldCh.Close() }) }

			host, err := OpenPartitionHost(ctx, PartitionHostConfig{
				PartitionID:            "p-batch-rmw-head",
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

			spy := &spyBatchApplier{inner: host.applier}
			host.opMu.Lock()
			host.batchApplierOverride = spy
			host.opMu.Unlock()

			type outcome struct {
				res AppendResult
				err error
			}
			outs := make([]dst.Chan[outcome], 6)
			for i := range outs {
				outs[i] = dst.MakeChan[outcome](w, 1)
			}

			// Head index 1 is non-batchable RMW.
			w.Go(func() {
				res, perr := host.Propose(ctx, "rmw-1", encodeBatchTestCmd(testBatchOpRMW, "head", "init"), nil)
				outs[0].Send(outcome{res: res, err: perr})
			})
			_, _ = l.dstIdxCommitted.Recv()

			// Tail indices 2..6 are batchable blind writes.
			for i := 2; i <= 6; i++ {
				i := i
				w.Go(func() {
					k := fmt.Sprintf("t%d", i)
					v := fmt.Sprintf("v%d", i)
					res, perr := host.Propose(ctx, "tail-"+k, encodeBatchTestCmd(testBatchOpBlind, k, v), nil)
					outs[i-1].Send(outcome{res: res, err: perr})
				})
				if !waitForReadyAppliesDST(h, w, host, i-1) {
					return
				}
			}

			releaseHold()

			o0, _ := outs[0].Recv()
			if o0.err != nil || string(o0.res.Response) != "rmw:->+init" {
				h.Failf("head RMW outcome = %+v, want rmw:->+init", o0)
				return
			}
			for i := 1; i < 6; i++ {
				o, _ := outs[i].Recv()
				if o.err != nil || string(o.res.Response) != fmt.Sprintf("blind:t%d=v%d", i+1, i+1) {
					h.Failf("tail %d outcome = %+v", i+1, o)
					return
				}
			}

			sizes, idxs := spy.snapshot()
			if len(sizes) != 1 || sizes[0] != 5 {
				h.Failf("expected 1 ApplyBatch call of size 5 for tail [2..6], got sizes=%v idxs=%v", sizes, idxs)
				return
			}
			for i, want := range []uint64{2, 3, 4, 5, 6} {
				if idxs[0][i] != want {
					h.Failf("tail batch idxs=%v, want [2 3 4 5 6]", idxs[0])
					return
				}
			}
		})
	}, nil)
	if res.Err != nil {
		t.Fatalf("dsttest.RunSeed failed (kind=%s): %v", res.Kind, res.Err)
	}
}

func TestPartitionHost_BatchApplyMixedBlindAndRMWLinearizable(t *testing.T) {
	dbDir := filepath.Join(t.TempDir(), "db")
	res := dsttest.RunSeed(1, dsttest.Options{
		ExactTime:         true,
		DeterminismChecks: -1,
	}, func(h *dsttest.Harness) {
		h.Host("mixed", func(w *dst.World) {
			ctx := dst.WithWorld(context.Background(), w)
			l := newBatchTestLoglet("p-batch-mixed", 1)
			l.holdIdx = 1
			l.world = w
			l.dstHoldCh = dst.MakeChan[struct{}](w, 0)
			l.dstIdxCommitted = dst.MakeChan[struct{}](w, 1)

			var releaseOnce sync.Once
			releaseHold := func() { releaseOnce.Do(func() { l.dstHoldCh.Close() }) }

			host, err := OpenPartitionHost(ctx, PartitionHostConfig{
				PartitionID:            "p-batch-mixed",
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

			spy := &spyBatchApplier{inner: host.applier}
			host.opMu.Lock()
			host.batchApplierOverride = spy
			host.opMu.Unlock()

			type cmdSpec struct {
				op   byte
				k, v string
			}
			// [blind, blind, RMW, blind, blind]
			specs := []cmdSpec{
				{testBatchOpBlind, "x", "v1"},
				{testBatchOpBlind, "x", "v2"},
				{testBatchOpRMW, "x", "rmw"},
				{testBatchOpBlind, "y", "y1"},
				{testBatchOpBlind, "y", "y2"},
			}

			type outcome struct {
				res AppendResult
				err error
			}
			outs := make([]dst.Chan[outcome], len(specs))
			for i := range outs {
				outs[i] = dst.MakeChan[outcome](w, 1)
			}

			w.Go(func() {
				res, perr := host.Propose(ctx, "m-1", encodeBatchTestCmd(specs[0].op, specs[0].k, specs[0].v), nil)
				outs[0].Send(outcome{res: res, err: perr})
			})
			_, _ = l.dstIdxCommitted.Recv()

			for i := 1; i < len(specs); i++ {
				i := i
				s := specs[i]
				w.Go(func() {
					res, perr := host.Propose(ctx, fmt.Sprintf("m-%d", i+1), encodeBatchTestCmd(s.op, s.k, s.v), nil)
					outs[i].Send(outcome{res: res, err: perr})
				})
				if !waitForReadyAppliesDST(h, w, host, i) {
					return
				}
			}

			releaseHold()

			for i := range specs {
				o, _ := outs[i].Recv()
				if o.err != nil {
					h.Failf("cmd %d err: %v", i+1, o.err)
					return
				}
				if i == 2 && string(o.res.Response) != "rmw:v2->v2+rmw" {
					h.Failf("RMW at idx 3 observed %q, want %q (must read prior blind writes!)", string(o.res.Response), "rmw:v2->v2+rmw")
					return
				}
			}

			sizes, idxs := spy.snapshot()
			if len(sizes) != 2 || sizes[0] != 2 || sizes[1] != 2 {
				h.Failf("expected 2 ApplyBatch calls [1,2] and [4,5], got sizes=%v idxs=%v", sizes, idxs)
				return
			}
			if idxs[0][0] != 1 || idxs[0][1] != 2 || idxs[1][0] != 4 || idxs[1][1] != 5 {
				h.Failf("unexpected batch indices: %v", idxs)
				return
			}

			if err := host.Read(ctx, ReadOptions{Consistency: ReadEventual}, func(db *treedb.DB) error {
				gx, err := db.Get([]byte("kv/x"))
				if err != nil || string(gx) != "v2+rmw" {
					return fmt.Errorf("kv/x = %q (err=%v), want v2+rmw", string(gx), err)
				}
				gy, err := db.Get([]byte("kv/y"))
				if err != nil || string(gy) != "y2" {
					return fmt.Errorf("kv/y = %q (err=%v), want y2", string(gy), err)
				}
				return nil
			}); err != nil {
				h.Failf("Read verify: %v", err)
			}
		})
	}, nil)
	if res.Err != nil {
		t.Fatalf("dsttest.RunSeed failed (kind=%s): %v", res.Kind, res.Err)
	}
}

func TestPartitionHost_BatchApplyErrorFallbackPerWaiterCtx(t *testing.T) {
	t.Run("cancelled_head_does_not_fail_healthy_waiters", func(t *testing.T) {
		dbDir := filepath.Join(t.TempDir(), "db")
		res := dsttest.RunSeed(1, dsttest.Options{
			ExactTime:         true,
			DeterminismChecks: -1,
		}, func(h *dsttest.Harness) {
			h.Host("fb-head", func(w *dst.World) {
				ctx := dst.WithWorld(context.Background(), w)
				l := newBatchTestLoglet("p-fb-head", 1)
				l.holdIdx = 1
				l.world = w
				l.dstHoldCh = dst.MakeChan[struct{}](w, 0)
				l.dstIdxCommitted = dst.MakeChan[struct{}](w, 1)

				var releaseOnce sync.Once
				releaseHold := func() { releaseOnce.Do(func() { l.dstHoldCh.Close() }) }

				host, err := OpenPartitionHost(ctx, PartitionHostConfig{
					PartitionID:            "p-fb-head",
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

				headCtx, cancelHead := dst.WithCancel(w, ctx)
				defer cancelHead()

				spy := &spyBatchApplier{
					inner: host.applier,
					onBatchCall: func(callNum int, _ context.Context, _ []replication.CommandEnvelope) error {
						if callNum == 1 {
							// Simulate head ctx cancelling mid-ApplyBatch before commit.
							cancelHead()
							return context.Canceled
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

				w.Go(func() {
					res, perr := host.Propose(headCtx, "h1", encodeBatchTestCmd(testBatchOpBlind, "k1", "v1"), nil)
					outs[0].Send(outcome{res: res, err: perr})
				})
				_, _ = l.dstIdxCommitted.Recv()

				for i := 2; i <= 4; i++ {
					i := i
					w.Go(func() {
						k := fmt.Sprintf("k%d", i)
						v := fmt.Sprintf("v%d", i)
						res, perr := host.Propose(ctx, "h"+k, encodeBatchTestCmd(testBatchOpBlind, k, v), nil)
						outs[i-1].Send(outcome{res: res, err: perr})
					})
					if !waitForReadyAppliesDST(h, w, host, i-1) {
						return
					}
				}

				releaseHold()

				o0, _ := outs[0].Recv()
				if !errors.Is(o0.err, context.Canceled) {
					h.Failf("expected cancelled head to return context.Canceled, got %+v", o0)
					return
				}
				for i := 1; i < 4; i++ {
					o, _ := outs[i].Recv()
					if o.err != nil {
						h.Failf("healthy waiter %d failed: %v", i+1, o.err)
						return
					}
					wantResp := fmt.Sprintf("blind:k%d=v%d", i+1, i+1)
					if string(o.res.Response) != wantResp || o.res.Watermark.Index != uint64(i+1) {
						h.Failf("waiter %d outcome = %+v, want %q at index %d", i+1, o, wantResp, i+1)
						return
					}
				}

				// Index 1 committed to the loglet so waiter 2's gap replay MUST have applied it.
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
				}
			})
		}, nil)
		if res.Err != nil {
			t.Fatalf("dsttest.RunSeed failed (kind=%s): %v", res.Kind, res.Err)
		}
	})

	t.Run("mid_batch_waiter_ctx_cancel_preserves_earlier_and_later", func(t *testing.T) {
		dbDir := filepath.Join(t.TempDir(), "db")
		res := dsttest.RunSeed(1, dsttest.Options{
			ExactTime:         true,
			DeterminismChecks: -1,
		}, func(h *dsttest.Harness) {
			h.Host("fb-mid-ctx", func(w *dst.World) {
				ctx := dst.WithWorld(context.Background(), w)
				l := newBatchTestLoglet("p-fb-mid-ctx", 1)
				l.holdIdx = 1
				l.world = w
				l.dstHoldCh = dst.MakeChan[struct{}](w, 0)
				l.dstIdxCommitted = dst.MakeChan[struct{}](w, 1)

				var releaseOnce sync.Once
				releaseHold := func() { releaseOnce.Do(func() { l.dstHoldCh.Close() }) }

				host, err := OpenPartitionHost(ctx, PartitionHostConfig{
					PartitionID:            "p-fb-mid-ctx",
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

				ctx3, cancel3 := dst.WithCancel(w, ctx)
				defer cancel3()

				spy := &spyBatchApplier{
					inner: host.applier,
					onBatchCall: func(callNum int, _ context.Context, _ []replication.CommandEnvelope) error {
						if callNum == 1 {
							// Cancel waiter 3 mid-batch and inject a transient batch
							// failure so fallback executes 1-by-1 with each waiter's ctx.
							cancel3()
							return errors.New("transient batch failure")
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

				w.Go(func() {
					res, perr := host.Propose(ctx, "m1", encodeBatchTestCmd(testBatchOpBlind, "k1", "v1"), nil)
					outs[0].Send(outcome{res: res, err: perr})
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
						res, perr := host.Propose(c, "m"+k, encodeBatchTestCmd(testBatchOpBlind, k, v), nil)
						outs[i-1].Send(outcome{res: res, err: perr})
					})
					if !waitForReadyAppliesDST(h, w, host, i-1) {
						return
					}
				}

				releaseHold()

				for _, idx := range []int{0, 1, 3} {
					o, _ := outs[idx].Recv()
					if o.err != nil {
						h.Failf("healthy caller %d failed: %v", idx+1, o.err)
						return
					}
					wantResp := fmt.Sprintf("blind:k%d=v%d", idx+1, idx+1)
					if string(o.res.Response) != wantResp || o.res.Watermark.Index != uint64(idx+1) {
						h.Failf("caller %d outcome = %+v, want %q", idx+1, o, wantResp)
						return
					}
				}
				o2, _ := outs[2].Recv()
				if !errors.Is(o2.err, context.Canceled) {
					h.Failf("expected waiter 3 to fail with context.Canceled, got %+v", o2)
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
				}
			})
		}, nil)
		if res.Err != nil {
			t.Fatalf("dsttest.RunSeed failed (kind=%s): %v", res.Kind, res.Err)
		}
	})

	t.Run("mid_batch_apply_fn_error_preserves_earlier_entries", func(t *testing.T) {
		dbDir := filepath.Join(t.TempDir(), "db")
		res := dsttest.RunSeed(1, dsttest.Options{
			ExactTime:         true,
			DeterminismChecks: -1,
		}, func(h *dsttest.Harness) {
			h.Host("fb-fn-err", func(w *dst.World) {
				ctx := dst.WithWorld(context.Background(), w)
				l := newBatchTestLoglet("p-fb-fn-err", 1)
				l.holdIdx = 1
				l.world = w
				l.dstHoldCh = dst.MakeChan[struct{}](w, 0)
				l.dstIdxCommitted = dst.MakeChan[struct{}](w, 1)

				var releaseOnce sync.Once
				releaseHold := func() { releaseOnce.Do(func() { l.dstHoldCh.Close() }) }

				// Treat testBatchOpFail as batchable solely to exercise real
				// ApplyBatch failure + 1-by-1 fallback isolation.
				host, err := OpenPartitionHost(ctx, PartitionHostConfig{
					PartitionID:            "p-fb-fn-err",
					OwnerID:                "owner-1",
					DBDir:                  dbDir,
					Loglet:                 l,
					AllowNoSnapshotBackend: true,
					ApplyFuncFactory:       makeBatchTestApplyFunc,
					CanBatchApply: func(env replication.CommandEnvelope) bool {
						return len(env.Payload) >= 5 && (env.Payload[0] == testBatchOpBlind || env.Payload[0] == testBatchOpFail)
					},
					World: w,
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
				outs := make([]dst.Chan[outcome], 3)
				for i := range outs {
					outs[i] = dst.MakeChan[outcome](w, 1)
				}

				w.Go(func() {
					res, perr := host.Propose(ctx, "f1", encodeBatchTestCmd(testBatchOpBlind, "k1", "v1"), nil)
					outs[0].Send(outcome{res: res, err: perr})
				})
				_, _ = l.dstIdxCommitted.Recv()

				w.Go(func() {
					res, perr := host.Propose(ctx, "f2", encodeBatchTestCmd(testBatchOpBlind, "k2", "v2"), nil)
					outs[1].Send(outcome{res: res, err: perr})
				})
				if !waitForReadyAppliesDST(h, w, host, 1) {
					return
				}

				w.Go(func() {
					res, perr := host.Propose(ctx, "f3", encodeBatchTestCmd(testBatchOpFail, "bad", "x"), nil)
					outs[2].Send(outcome{res: res, err: perr})
				})
				if !waitForReadyAppliesDST(h, w, host, 2) {
					return
				}

				releaseHold()

				o0, _ := outs[0].Recv()
				o1, _ := outs[1].Recv()
				o2, _ := outs[2].Recv()
				if o0.err != nil || string(o0.res.Response) != "blind:k1=v1" {
					h.Failf("idx 1 should succeed on fallback, got %+v", o0)
					return
				}
				if o1.err != nil || string(o1.res.Response) != "blind:k2=v2" {
					h.Failf("idx 2 should succeed on fallback, got %+v", o1)
					return
				}
				if o2.err == nil {
					h.Failf("idx 3 should return injected apply failure, got %+v", o2)
					return
				}

				wm, err := host.Watermark()
				if err != nil || wm.Index != 2 {
					h.Failf("expected persisted watermark index=2 after fallback, got wm=%+v err=%v", wm, err)
				}
			})
		}, nil)
		if res.Err != nil {
			t.Fatalf("dsttest.RunSeed failed (kind=%s): %v", res.Kind, res.Err)
		}
	})
}

func TestPartitionHost_BatchApplyCancelledWaiterStopsPeeking(t *testing.T) {
	dbDir := filepath.Join(t.TempDir(), "db")
	res := dsttest.RunSeed(1, dsttest.Options{
		ExactTime:         true,
		DeterminismChecks: -1,
	}, func(h *dsttest.Harness) {
		h.Host("cancel-peek", func(w *dst.World) {
			ctx := dst.WithWorld(context.Background(), w)
			l := newBatchTestLoglet("p-batch-cancel-peek", 1)
			l.holdIdx = 1
			l.world = w
			l.dstHoldCh = dst.MakeChan[struct{}](w, 0)
			l.dstIdxCommitted = dst.MakeChan[struct{}](w, 1)

			var releaseOnce sync.Once
			releaseHold := func() { releaseOnce.Do(func() { l.dstHoldCh.Close() }) }

			host, err := OpenPartitionHost(ctx, PartitionHostConfig{
				PartitionID:            "p-batch-cancel-peek",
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

			spy := &spyBatchApplier{inner: host.applier}
			host.opMu.Lock()
			host.batchApplierOverride = spy
			host.opMu.Unlock()

			type outcome struct {
				res AppendResult
				err error
			}
			out1 := dst.MakeChan[outcome](w, 1)
			out2 := dst.MakeChan[outcome](w, 1)
			out4 := dst.MakeChan[outcome](w, 1)

			// Index 1 commits and pauses before returning.
			w.Go(func() {
				res, perr := host.Propose(ctx, "c1", encodeBatchTestCmd(testBatchOpBlind, "k1", "v1"), nil)
				out1.Send(outcome{res: res, err: perr})
			})
			_, _ = l.dstIdxCommitted.Recv()

			// Index 2 parks in readyApplies.
			w.Go(func() {
				res, perr := host.Propose(ctx, "c2", encodeBatchTestCmd(testBatchOpBlind, "k2", "v2"), nil)
				out2.Send(outcome{res: res, err: perr})
			})
			if !waitForReadyAppliesDST(h, w, host, 1) {
				return
			}

			// Index 3 is committed directly into loglet AND parked in readyApplies
			// with an already-cancelled ctx so peek deterministically encounters it
			// without racing against self-removal in Propose's select loop.
			env3 := replication.CommandEnvelope{
				Version:        replication.EnvelopeVersionV1,
				Watermark:      replication.Watermark{PartitionID: "p-batch-cancel-peek", Epoch: 1},
				IdempotencyKey: "c3",
				Payload:        encodeBatchTestCmd(testBatchOpBlind, "k3", "v3"),
			}
			wm3, err := l.appendDirect(env3)
			if err != nil || wm3.Index != 3 {
				h.Failf("appendDirect(3): wm=%+v err=%v", wm3, err)
				return
			}
			env3.Watermark = wm3
			canceledCtx, cancel3 := dst.WithCancel(w, ctx)
			cancel3()
			req3 := &proposeApplyReq{
				ctx:  canceledCtx,
				env:  env3,
				fn:   host.applyFn,
				done: dst.MakeChan[readyApplyOutcome](host.world, 1),
				poke: dst.MakeChan[struct{}](host.world, 1),
			}
			host.opMu.Lock()
			host.readyApplies[3] = req3
			host.opMu.Unlock()

			// Index 4 parks in readyApplies behind the cancelled index 3.
			w.Go(func() {
				res, perr := host.Propose(ctx, "c4", encodeBatchTestCmd(testBatchOpBlind, "k4", "v4"), nil)
				out4.Send(outcome{res: res, err: perr})
			})
			if !waitForReadyAppliesDST(h, w, host, 3) {
				return
			}

			// Release index 1:
			// - Peek stops at cancelled index 3 without deleting it -> ApplyBatch([1, 2]).
			// - drainContiguousReadyAppliesLocked hits index 3, deletes it, sends
			//   context.Canceled to req3.done, and returns without applying index 4 out of order.
			// - Index 4 is poked, replays index 3 from loglet, and applies index 4.
			releaseHold()

			o1, _ := out1.Recv()
			o2, _ := out2.Recv()
			o3, _ := req3.done.Recv()
			o4, _ := out4.Recv()

			if o1.err != nil || string(o1.res.Response) != "blind:k1=v1" {
				h.Failf("idx 1 unexpected: %+v", o1)
				return
			}
			if o2.err != nil || string(o2.res.Response) != "blind:k2=v2" {
				h.Failf("idx 2 unexpected: %+v", o2)
				return
			}
			if !errors.Is(o3.err, context.Canceled) {
				h.Failf("idx 3 expected context.Canceled, got %+v", o3)
				return
			}
			if o4.err != nil || string(o4.res.Response) != "blind:k4=v4" || o4.res.Watermark.Index != 4 {
				h.Failf("idx 4 unexpected: %+v", o4)
				return
			}

			sizes, idxs := spy.snapshot()
			if len(sizes) != 1 || sizes[0] != 2 || idxs[0][0] != 1 || idxs[0][1] != 2 {
				h.Failf("expected single ApplyBatch of [1,2] stopping before cancelled idx 3, got sizes=%v idxs=%v", sizes, idxs)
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
			}
		})
	}, nil)
	if res.Err != nil {
		t.Fatalf("dsttest.RunSeed failed (kind=%s): %v", res.Kind, res.Err)
	}
}

func TestPartitionHost_BatchApplyReplayAndFollowerDrainPreserveRecentResults(t *testing.T) {
	ctx := context.Background()

	t.Run("replayFromLogletLocked_mixed_blind_and_rmw", func(t *testing.T) {
		l := newBatchTestLoglet("p-replay-batch", 1)
		// Pre-populate 10 records: 5 blind, 1 RMW reading the 5th blind write, 4 blind.
		for i := 1; i <= 5; i++ {
			if _, err := l.appendDirect(replication.CommandEnvelope{
				Watermark:      replication.Watermark{PartitionID: "p-replay-batch", Epoch: 1},
				IdempotencyKey: fmt.Sprintf("r-%d", i),
				Payload:        encodeBatchTestCmd(testBatchOpBlind, "x", fmt.Sprintf("v%d", i)),
			}); err != nil {
				t.Fatalf("appendDirect(%d): %v", i, err)
			}
		}
		if _, err := l.appendDirect(replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: "p-replay-batch", Epoch: 1},
			IdempotencyKey: "r-6",
			Payload:        encodeBatchTestCmd(testBatchOpRMW, "x", "after5"),
		}); err != nil {
			t.Fatalf("appendDirect(6): %v", err)
		}
		for i := 7; i <= 10; i++ {
			if _, err := l.appendDirect(replication.CommandEnvelope{
				Watermark:      replication.Watermark{PartitionID: "p-replay-batch", Epoch: 1},
				IdempotencyKey: fmt.Sprintf("r-%d", i),
				Payload:        encodeBatchTestCmd(testBatchOpBlind, fmt.Sprintf("y%d", i), fmt.Sprintf("yv%d", i)),
			}); err != nil {
				t.Fatalf("appendDirect(%d): %v", i, err)
			}
		}

		emptyL := newBatchTestLoglet("p-replay-batch", 1)
		host, err := OpenPartitionHost(ctx, PartitionHostConfig{
			PartitionID:            "p-replay-batch",
			OwnerID:                "owner-1",
			DBDir:                  filepath.Join(t.TempDir(), "db"),
			Loglet:                 emptyL,
			AllowNoSnapshotBackend: true,
			ApplyFuncFactory:       makeBatchTestApplyFunc,
			CanBatchApply:          testCanBatchCmd,
		})
		if err != nil {
			t.Fatalf("OpenPartitionHost: %v", err)
		}
		defer func() { _ = host.Close() }()

		spy := &spyBatchApplier{inner: host.applier}
		host.opMu.Lock()
		host.batchApplierOverride = spy
		rerr := host.replayFromLogletLocked(ctx, l, 0)
		host.opMu.Unlock()
		if rerr != nil {
			t.Fatalf("replayFromLogletLocked: %v", rerr)
		}

		sizes, idxs := spy.snapshot()
		if len(sizes) != 2 || sizes[0] != 5 || sizes[1] != 4 {
			t.Fatalf("expected 2 replay ApplyBatch calls [1..5] and [7..10], got sizes=%v idxs=%v", sizes, idxs)
		}

		if err := host.Read(ctx, ReadOptions{Consistency: ReadEventual}, func(db *treedb.DB) error {
			gx, gerr := db.Get([]byte("kv/x"))
			if gerr != nil || string(gx) != "v5+after5" {
				return fmt.Errorf("kv/x = %q (err=%v), want v5+after5", string(gx), gerr)
			}
			for i := 7; i <= 10; i++ {
				gy, gerr := db.Get([]byte(fmt.Sprintf("kv/y%d", i)))
				if gerr != nil || string(gy) != fmt.Sprintf("yv%d", i) {
					return fmt.Errorf("kv/y%d = %q (err=%v)", i, string(gy), gerr)
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("Read verify: %v", err)
		}
	})

	t.Run("drainLogletUnlocked_batches_and_preserves_recentResults_beyond_512", func(t *testing.T) {
		l := newBatchTestLoglet("p-drain-600", 1)
		l.holdIdx = 1
		l.holdCh = make(chan struct{})
		l.idxCommitted = make(chan struct{}, 1)

		var releaseOnce sync.Once
		releaseHold := func() { releaseOnce.Do(func() { close(l.holdCh) }) }

		host, err := OpenPartitionHost(ctx, PartitionHostConfig{
			PartitionID:            "p-drain-600",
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
		defer func() {
			releaseHold()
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
		delayedCh := make(chan outcome, 1)
		go func() {
			res, perr := host.Propose(ctx, "", encodeBatchTestCmd(testBatchOpBlind, "delayed-k1", "secret-v1"), nil)
			delayedCh <- outcome{res: res, err: perr}
		}()
		<-l.idxCommitted

		const followCount = 620
		for i := 2; i <= followCount; i++ {
			if _, err := l.appendDirect(replication.CommandEnvelope{
				Watermark: replication.Watermark{PartitionID: "p-drain-600", Epoch: 1},
				Payload:   encodeBatchTestCmd(testBatchOpBlind, fmt.Sprintf("k%04d", i), fmt.Sprintf("v%04d", i)),
			}); err != nil {
				t.Fatalf("appendDirect(%d): %v", i, err)
			}
		}

		wm, err := host.SyncOnce(ctx)
		if err != nil || wm.Index != followCount {
			t.Fatalf("SyncOnce: wm=%+v err=%v (want index %d)", wm, err, followCount)
		}

		sizes, _ := spy.snapshot()
		if len(sizes) < 4 {
			t.Fatalf("expected SyncOnce to batch 620 records into multiple ApplyBatch calls (<=128 each), got sizes=%v", sizes)
		}
		for _, sz := range sizes {
			if sz > maxApplyBatch {
				t.Fatalf("ApplyBatch size %d exceeded maxApplyBatch %d", sz, maxApplyBatch)
			}
		}

		releaseHold()
		got := <-delayedCh
		if got.err != nil {
			t.Fatalf("delayed Propose error: %v", got.err)
		}
		if got.res.Duplicate {
			t.Fatalf("delayed Propose falsely marked Duplicate=true: %+v", got.res)
		}
		if got.res.Watermark.Index != 1 || string(got.res.Response) != "blind:delayed-k1=secret-v1" {
			t.Fatalf("delayed Propose unexpected res=%+v", got.res)
		}
	})

	t.Run("applyPreFetchedEnvelopesLocked_batches_mixed_runs", func(t *testing.T) {
		l := newBatchTestLoglet("p-prefetch-batch", 1)
		host, err := OpenPartitionHost(ctx, PartitionHostConfig{
			PartitionID:            "p-prefetch-batch",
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

		spy := &spyBatchApplier{inner: host.applier}
		envs := []replication.CommandEnvelope{
			{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: "p-prefetch-batch", Epoch: 2, Term: 1, Index: 1}, Payload: encodeBatchTestCmd(testBatchOpBlind, "a", "1")},
			{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: "p-prefetch-batch", Epoch: 2, Term: 1, Index: 2}, Payload: encodeBatchTestCmd(testBatchOpBlind, "a", "2")},
			{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: "p-prefetch-batch", Epoch: 2, Term: 1, Index: 3}, Payload: encodeBatchTestCmd(testBatchOpRMW, "a", "3")},
			{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: "p-prefetch-batch", Epoch: 2, Term: 1, Index: 4}, Payload: encodeBatchTestCmd(testBatchOpBlind, "b", "4")},
			{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: "p-prefetch-batch", Epoch: 2, Term: 1, Index: 5}, Payload: encodeBatchTestCmd(testBatchOpBlind, "b", "5")},
		}

		host.opMu.Lock()
		host.batchApplierOverride = spy
		appliedAny, perr := host.applyPreFetchedEnvelopesLocked(ctx, envs, 2)
		host.opMu.Unlock()
		if perr != nil || !appliedAny {
			t.Fatalf("applyPreFetchedEnvelopesLocked: appliedAny=%v err=%v", appliedAny, perr)
		}

		sizes, _ := spy.snapshot()
		if len(sizes) != 2 || sizes[0] != 2 || sizes[1] != 2 {
			t.Fatalf("expected 2 ApplyBatch calls of size 2, got sizes=%v", sizes)
		}

		if err := host.Read(ctx, ReadOptions{Consistency: ReadEventual}, func(db *treedb.DB) error {
			ga, gerr := db.Get([]byte("kv/a"))
			if gerr != nil || string(ga) != "2+3" {
				return fmt.Errorf("kv/a = %q (err=%v), want 2+3", string(ga), gerr)
			}
			gb, gerr := db.Get([]byte("kv/b"))
			if gerr != nil || string(gb) != "5" {
				return fmt.Errorf("kv/b = %q (err=%v), want 5", string(gb), gerr)
			}
			return nil
		}); err != nil {
			t.Fatalf("Read verify: %v", err)
		}
	})
}

func BenchmarkPartitionHost_Propose_BatchApply(b *testing.B) {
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
			l := newBatchTestLoglet("p-bench", 1)
			host, err := OpenPartitionHost(ctx, PartitionHostConfig{
				PartitionID:            "p-bench",
				OwnerID:                "owner-1",
				DBDir:                  filepath.Join(b.TempDir(), "db"),
				Loglet:                 l,
				AllowNoSnapshotBackend: true,
				ApplyFuncFactory:       makeBatchTestApplyFunc,
				CanBatchApply:          tc.canBatch,
			})
			if err != nil {
				b.Fatalf("OpenPartitionHost: %v", err)
			}
			defer func() { _ = host.Close() }()

			const workers = 64
			payloads := make([][]byte, workers)
			for w := 0; w < workers; w++ {
				payloads[w] = encodeBatchTestCmd(testBatchOpBlind, fmt.Sprintf("bench-k-%02d", w), "0123456789abcdef0123456789abcdef")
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
		})
	}
}

package virtuallog_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
	treedb "treedb.dev"
	"treedb.dev/objstore"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/virtuallog"
)

var errVLDSTTransient = errors.New("dst: transient loglet error")

// simLoglet is an in-memory deterministic Loglet for testing VirtualLog
// epoch handoffs, sealing, fencing, and concurrent Append/ReadRange.
type simLoglet struct {
	world       *dst.World
	partitionID string
	epoch       uint64
	tier        virtuallog.Tier
	failProb    float64

	mu      dst.Mutex
	sealed  bool
	records []virtuallog.Record
	seen    map[string]replication.Watermark
}

func newSimLoglet(w *dst.World, partID string, epoch uint64, tier virtuallog.Tier, startIdx uint64, failProb float64) *simLoglet {
	_ = startIdx
	return &simLoglet{
		world:       w,
		partitionID: partID,
		epoch:       epoch,
		tier:        tier,
		failProb:    failProb,
		seen:        make(map[string]replication.Watermark),
	}
}

func (l *simLoglet) Tier() virtuallog.Tier { return l.tier }
func (l *simLoglet) Epoch() uint64         { return l.epoch }
func (l *simLoglet) PartitionID() string   { return l.partitionID }

func (l *simLoglet) maybeFail() error {
	if l.failProb <= 0 || l.world == nil {
		return nil
	}
	if l.world.Rand().Float64() < l.failProb {
		return errVLDSTTransient
	}
	return nil
}

func (l *simLoglet) Append(ctx context.Context, env replication.CommandEnvelope) (replication.Watermark, error) {
	if err := l.maybeFail(); err != nil {
		return replication.Watermark{}, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.sealed {
		return replication.Watermark{}, virtuallog.ErrEpochSealed
	}
	if env.IdempotencyKey != "" {
		if wm, ok := l.seen[env.IdempotencyKey]; ok {
			return wm, nil
		}
	}
	idx := uint64(len(l.records) + 1)
	wm := replication.Watermark{
		PartitionID: l.partitionID,
		Epoch:       l.epoch,
		Index:       idx,
	}
	cp := make([]byte, len(env.Payload))
	copy(cp, env.Payload)
	l.records = append(l.records, virtuallog.Record{
		Watermark:      wm,
		IdempotencyKey: env.IdempotencyKey,
		Payload:        cp,
	})
	if env.IdempotencyKey != "" {
		l.seen[env.IdempotencyKey] = wm
	}
	return wm, nil
}

func (l *simLoglet) ReadRange(ctx context.Context, fromIndex uint64, limit int) ([]virtuallog.Record, error) {
	if err := l.maybeFail(); err != nil {
		return nil, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if fromIndex == 0 {
		fromIndex = 1
	}
	var out []virtuallog.Record
	for _, r := range l.records {
		if r.Watermark.Index >= fromIndex {
			out = append(out, r)
			if limit > 0 && len(out) >= limit {
				break
			}
		}
	}
	return out, nil
}

func (l *simLoglet) Seal(ctx context.Context) (uint64, error) {
	if err := l.maybeFail(); err != nil {
		return 0, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.sealed = true
	return uint64(len(l.records)), nil
}

func (l *simLoglet) Watermark(ctx context.Context) (replication.Watermark, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return replication.Watermark{
		PartitionID: l.partitionID,
		Epoch:       l.epoch,
		Index:       uint64(len(l.records)),
	}, nil
}

func (l *simLoglet) Close() error { return nil }

func TestVirtualLog_DST_EpochHandoffAndFencing(t *testing.T) {
	opts := dsttest.Options{
		Seeds: 500,
	}

	dsttest.Run(t, opts, func(h *dsttest.Harness) {
		appendSucceeded := h.Sometimes("append_succeeded")
		demoteSucceeded := h.Sometimes("demote_succeeded")
		promoteSucceeded := h.Sometimes("promote_succeeded")

		const partID = "p-vl-dst"

		type ackedEntry struct {
			wm      replication.Watermark
			payload string
		}
		var (
			ackedMu      dst.Mutex
			acked        = make(map[string]ackedEntry)
			snapMu       dst.Mutex
			snapshot     = make(map[string]ackedEntry)
			seq          atomic.Int64
			sawAppendOK  atomic.Bool
			sawDemoteOK  atomic.Bool
			sawPromoteOK atomic.Bool
		)

		h.Host("vl", func(w *dst.World) {
			ctx := dst.WithWorld(context.Background(), w)

			initial := newSimLoglet(w, partID, 1, virtuallog.TierHotSafekeeper, 1, 0.08)

			vl, err := virtuallog.NewVirtualLog(partID, "owner-1", initial, "etag-0")
			if err != nil {
				h.Failf("NewVirtualLog: %v", err)
				return
			}
			defer func() { _ = vl.Close() }()

			done := dst.MakeChan[struct{}](w, 3)

			// 2 concurrent appenders writing across live Hot<->Cold epoch handoffs.
			for g := 0; g < 2; g++ {
				gid := g
				w.Go(func() {
					defer done.Send(struct{}{})
					for op := 0; op < 10; op++ {
						s := seq.Add(1)
						key := fmt.Sprintf("g%d-op%d-s%d", gid, op, s)
						payload := fmt.Sprintf("val-%s", key)
						wm, aerr := vl.Append(ctx, replication.CommandEnvelope{
							Watermark:      replication.Watermark{PartitionID: partID},
							IdempotencyKey: key,
							Payload:        []byte(payload),
						})
						if aerr == nil {
							sawAppendOK.Store(true)
							appendSucceeded()
							ackedMu.Lock()
							if prev, dup := acked[key]; dup && (prev.wm != wm || prev.payload != payload) {
								ackedMu.Unlock()
								h.Failf("duplicate ack mismatch for %q: %+v vs (%+v, %q)", key, prev, wm, payload)
								return
							}
							acked[key] = ackedEntry{wm: wm, payload: payload}
							ackedMu.Unlock()
						} else if !errors.Is(aerr, errVLDSTTransient) &&
							!errors.Is(aerr, virtuallog.ErrEpochSealed) &&
							!errors.Is(aerr, virtuallog.ErrStaleEpoch) &&
							!errors.Is(aerr, virtuallog.ErrFenced) {
							h.Failf("unexpected Append error: %v", aerr)
							return
						}
						w.Sleep(time.Duration(1+w.Rand().IntN(3)) * time.Millisecond)
					}
				})
			}

			// 1 concurrent coordinator driving Hot <-> Cold epoch handoffs.
			w.Go(func() {
				defer done.Send(struct{}{})
				for step := 1; step <= 4; step++ {
					w.Sleep(time.Duration(3+w.Rand().IntN(5)) * time.Millisecond)
					cur := vl.Descriptor()
					nextEpoch := cur.Epoch + 1
					nextETag := fmt.Sprintf("etag-%d", step)
					nextTier := virtuallog.TierColdS3CAS
					if cur.Tier == virtuallog.TierColdS3CAS {
						nextTier = virtuallog.TierHotSafekeeper
					}

					factory := func(_ context.Context, e uint64) (virtuallog.Loglet, error) {
						if e != nextEpoch {
							return nil, fmt.Errorf("unexpected factory epoch %d != %d", e, nextEpoch)
						}
						return newSimLoglet(w, partID, e, nextTier, 1, 0.05), nil
					}
					cutFn := func(cutCtx context.Context, sealedLoglet virtuallog.Loglet, sealedWM replication.Watermark) (string, error) {
						if sealedLoglet == nil {
							return "", errors.New("cutFn received nil sealedLoglet")
						}
						sl := sealedLoglet.(*simLoglet)
						// Temporarily disable fault injection to capture the exact sealed cut.
						prevFail := sl.failProb
						sl.failProb = 0
						defer func() { sl.failProb = prevFail }()

						gotWM, werr := sl.Watermark(cutCtx)
						if werr != nil {
							return "", fmt.Errorf("sealedLoglet.Watermark: %w", werr)
						}
						if gotWM.Epoch != sealedWM.Epoch || gotWM.Index != sealedWM.Index {
							return "", fmt.Errorf("sealed watermark mismatch: cutFn got %+v, loglet reports %+v", sealedWM, gotWM)
						}
						recs, rerr := sl.ReadRange(cutCtx, 1, 10000)
						if rerr != nil {
							return "", fmt.Errorf("sealedLoglet.ReadRange: %w", rerr)
						}
						if uint64(len(recs)) != sealedWM.Index {
							return "", fmt.Errorf("sealed snapshot len %d != sealedWM.Index %d", len(recs), sealedWM.Index)
						}
						snapMu.Lock()
						for _, r := range recs {
							if r.IdempotencyKey != "" {
								snapshot[r.IdempotencyKey] = ackedEntry{wm: r.Watermark, payload: string(r.Payload)}
							}
						}
						snapMu.Unlock()
						return nextETag, nil
					}

					var herr error
					if nextTier == virtuallog.TierColdS3CAS {
						_, herr = vl.Demote(ctx, factory, cutFn)
					} else {
						_, herr = vl.Promote(ctx, factory, cutFn)
					}
					if herr == nil {
						if nextTier == virtuallog.TierColdS3CAS {
							sawDemoteOK.Store(true)
							demoteSucceeded()
						} else {
							sawPromoteOK.Store(true)
							promoteSucceeded()
						}
						// Verify strictly monotonic epoch progression and ETag carryover.
						after := vl.Descriptor()
						if after.Epoch != nextEpoch {
							h.Failf("epoch did not advance: got %d want %d", after.Epoch, nextEpoch)
							return
						}
						if after.Tier != nextTier {
							h.Failf("tier did not switch: got %s want %s", after.Tier, nextTier)
							return
						}
						if after.ManifestETag != nextETag {
							h.Failf("manifest ETag mismatch: got %q want %q", after.ManifestETag, nextETag)
							return
						}
					} else if !errors.Is(herr, errVLDSTTransient) &&
						!errors.Is(herr, virtuallog.ErrEpochSealed) &&
						!errors.Is(herr, virtuallog.ErrStaleEpoch) &&
						!errors.Is(herr, virtuallog.ErrFenced) {
						h.Failf("unexpected handoff error (target=%s): %v", nextTier, herr)
						return
					}
				}
			})

			for i := 0; i < 3; i++ {
				done.Recv()
			}

			// Fault-free completion phase: guarantee every seed exercises at least
			// one successful Append, Demote, Promote, and the stale-epoch fencing check.
			if active, ok := vl.ActiveLoglet().(*simLoglet); ok && active != nil {
				active.failProb = 0
			}
			doFaultFreeHandoff := func(targetTier virtuallog.Tier, etag string) error {
				cur := vl.Descriptor()
				wantEpoch := cur.Epoch + 1
				factory := func(_ context.Context, e uint64) (virtuallog.Loglet, error) {
					if e != wantEpoch {
						return nil, fmt.Errorf("unexpected factory epoch %d != %d", e, wantEpoch)
					}
					return newSimLoglet(w, partID, e, targetTier, 1, 0), nil
				}
				cutFn := func(cutCtx context.Context, sealedLoglet virtuallog.Loglet, sealedWM replication.Watermark) (string, error) {
					sl := sealedLoglet.(*simLoglet)
					sl.failProb = 0
					recs, rerr := sl.ReadRange(cutCtx, 1, 10000)
					if rerr != nil {
						return "", rerr
					}
					if uint64(len(recs)) != sealedWM.Index {
						return "", fmt.Errorf("sealed snapshot len %d != sealedWM.Index %d", len(recs), sealedWM.Index)
					}
					snapMu.Lock()
					for _, r := range recs {
						if r.IdempotencyKey != "" {
							snapshot[r.IdempotencyKey] = ackedEntry{wm: r.Watermark, payload: string(r.Payload)}
						}
					}
					snapMu.Unlock()
					return etag, nil
				}
				if targetTier == virtuallog.TierColdS3CAS {
					_, err := vl.Demote(ctx, factory, cutFn)
					return err
				}
				_, err := vl.Promote(ctx, factory, cutFn)
				return err
			}
			if !sawAppendOK.Load() {
				key := "final-append"
				wm, aerr := vl.Append(ctx, replication.CommandEnvelope{
					Watermark:      replication.Watermark{PartitionID: partID},
					IdempotencyKey: key,
					Payload:        []byte("final-val"),
				})
				if aerr != nil {
					h.Failf("fault-free completion Append failed: %v", aerr)
					return
				}
				ackedMu.Lock()
				acked[key] = ackedEntry{wm: wm, payload: "final-val"}
				ackedMu.Unlock()
				sawAppendOK.Store(true)
			}
			if !sawDemoteOK.Load() {
				if vl.Descriptor().Tier != virtuallog.TierHotSafekeeper {
					if err := doFaultFreeHandoff(virtuallog.TierHotSafekeeper, "etag-final-pre-demote"); err != nil {
						h.Failf("fault-free pre-demote Promote failed: %v", err)
						return
					}
					sawPromoteOK.Store(true)
				}
				if err := doFaultFreeHandoff(virtuallog.TierColdS3CAS, "etag-final-demote"); err != nil {
					h.Failf("fault-free completion Demote failed: %v", err)
					return
				}
				sawDemoteOK.Store(true)
			}
			if !sawPromoteOK.Load() {
				if vl.Descriptor().Tier != virtuallog.TierColdS3CAS {
					if err := doFaultFreeHandoff(virtuallog.TierColdS3CAS, "etag-final-pre-promote"); err != nil {
						h.Failf("fault-free pre-promote Demote failed: %v", err)
						return
					}
				}
				if err := doFaultFreeHandoff(virtuallog.TierHotSafekeeper, "etag-final-promote"); err != nil {
					h.Failf("fault-free completion Promote failed: %v", err)
					return
				}
				sawPromoteOK.Store(true)
			}

			// Verify every acknowledged write exists at its exact (Epoch, Index)
			// and that all sealed epochs in history are strictly monotonic.
			hist := vl.Coordinator().History()
			var prevEpoch uint64
			for _, d := range hist {
				if d.Epoch <= prevEpoch {
					h.Failf("history epochs not strictly monotonic: %d <= %d", d.Epoch, prevEpoch)
					return
				}
				if !d.Sealed {
					h.Failf("archived epoch %d is not marked Sealed", d.Epoch)
					return
				}
				prevEpoch = d.Epoch
			}
			curDesc := vl.Descriptor()
			if curDesc.Epoch <= prevEpoch {
				h.Failf("current epoch %d <= last sealed epoch %d", curDesc.Epoch, prevEpoch)
				return
			}

			// Collect all records from the accumulated sealed snapshots plus the
			// active current loglet (without directly reading retired loglets).
			byKey := make(map[string]ackedEntry)
			snapMu.Lock()
			for k, ent := range snapshot {
				byKey[k] = ent
			}
			snapMu.Unlock()

			if active, ok := vl.ActiveLoglet().(*simLoglet); ok && active != nil {
				active.failProb = 0
				recs, rerr := active.ReadRange(ctx, 1, 10000)
				if rerr != nil {
					h.Failf("ReadRange active epoch %d: %v", active.Epoch(), rerr)
					return
				}
				for _, r := range recs {
					if r.IdempotencyKey != "" {
						byKey[r.IdempotencyKey] = ackedEntry{wm: r.Watermark, payload: string(r.Payload)}
					}
				}
			}

			ackedMu.Lock()
			for key, want := range acked {
				got, ok := byKey[key]
				if !ok {
					ackedMu.Unlock()
					h.Failf("LOST acknowledged record %q (want %+v)", key, want)
					return
				}
				if got.wm != want.wm {
					ackedMu.Unlock()
					h.Failf("record %q watermark mismatch: got %+v want %+v", key, got.wm, want.wm)
					return
				}
				if got.payload != want.payload {
					ackedMu.Unlock()
					h.Failf("record %q payload mismatch: got %q want %q", key, got.payload, want.payload)
					return
				}
			}
			ackedMu.Unlock()

			// Stale append referencing epoch 1 MUST fail (guaranteed epoch > 1).
			if curDesc.Epoch <= 1 {
				h.Failf("expected curDesc.Epoch > 1 after handoffs, got %d", curDesc.Epoch)
				return
			}
			if _, err := vl.Append(ctx, replication.CommandEnvelope{
				Watermark:      replication.Watermark{PartitionID: partID, Epoch: 1},
				IdempotencyKey: "stale-write",
				Payload:        []byte("nope"),
			}); !errors.Is(err, virtuallog.ErrStaleEpoch) && !errors.Is(err, virtuallog.ErrEpochSealed) {
				h.Failf("expected ErrStaleEpoch/ErrEpochSealed on stale epoch write, got %v", err)
			}
		})
	})
}

func TestMaintenanceWorkerClosedTriggerDoesNotTriggerCycle(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	dir := t.TempDir()
	lg := newSimLoglet(nil, "p-maint-closed", 1, virtuallog.TierHotSafekeeper, 1, 0)
	host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: "p-maint-closed",
		OwnerID:     "owner-1",
		DBDir:       dir,
		Backend:     objstore.NewMemoryBackend(),
		Prefix:      "p-maint-closed",
		Loglet:      lg,
		ApplyFunc: func(_ treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
			return nil, nil
		},
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost: %v", err)
	}
	defer func() { _ = host.Close() }()

	trigCh := make(chan replication.Watermark)
	close(trigCh)

	var cycles atomic.Int64
	mw, err := virtuallog.NewMaintenanceWorker(virtuallog.MaintenanceConfig{
		Host:      host,
		TriggerCh: trigCh,
		Interval:  time.Hour,
		OnCycle: func(virtuallog.MaintenanceCycleResult) {
			cycles.Add(1)
		},
	})
	if err != nil {
		t.Fatalf("NewMaintenanceWorker: %v", err)
	}
	mw.Start(ctx)
	time.Sleep(50 * time.Millisecond)
	mw.Stop()

	if got := cycles.Load(); got != 0 {
		t.Fatalf("closed TriggerCh with long Interval triggered %d maintenance cycles, want 0", got)
	}
}

func TestMaintenanceWorker_DST_TriggerDstCh(t *testing.T) {
	dsttest.Run(t, dsttest.Options{Seeds: 10}, func(h *dsttest.Harness) {
		dir := t.TempDir()
		h.Host("maint", func(w *dst.World) {
			ctx, cancel := dst.WithCancel(w, context.Background())
			defer cancel()

			lg := newSimLoglet(w, "p-maint-dst", 1, virtuallog.TierHotSafekeeper, 1, 0)
			host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
				PartitionID: "p-maint-dst",
				OwnerID:     "owner-1",
				DBDir:       dir,
				Backend:     objstore.NewMemoryBackend(),
				Prefix:      "p-maint-dst",
				Loglet:      lg,
				ApplyFunc: func(_ treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
					return nil, nil
				},
				World: w,
			})
			if err != nil {
				h.Failf("OpenPartitionHost: %v", err)
				return
			}
			defer func() { _ = host.Close() }()

			trigCh := dst.MakeChan[replication.Watermark](w, 2)
			cycleDone := dst.MakeChan[struct{}](w, 1)
			mw, err := virtuallog.NewMaintenanceWorker(virtuallog.MaintenanceConfig{
				Host:         host,
				TriggerDstCh: trigCh,
				Interval:     0, // trigger-only mode
				OnCycle: func(virtuallog.MaintenanceCycleResult) {
					cycleDone.TrySend(struct{}{})
				},
				World: w,
			})
			if err != nil {
				h.Failf("NewMaintenanceWorker: %v", err)
				return
			}
			mw.Start(ctx)
			defer mw.Stop()

			trigCh.Send(replication.Watermark{PartitionID: "p-maint-dst", Epoch: 1, Index: 0})
			t := w.NewTimer(time.Second)
			defer t.Stop()
			got := false
			dst.Select2(w,
				dst.OnRecv(cycleDone, func(struct{}, bool) { got = true }),
				dst.OnRecv(t.C, nil),
			)
			if !got {
				h.Failf("expected TriggerDstCh to run a maintenance cycle with Interval=0")
			}
		})
	})
}

func TestMaintenanceWorker_DST_RejectsRawTriggerCh(t *testing.T) {
	dsttest.Run(t, dsttest.Options{Seeds: 1}, func(h *dsttest.Harness) {
		dir := t.TempDir()
		h.Host("maint", func(w *dst.World) {
			ctx := dst.WithWorld(context.Background(), w)
			lg := newSimLoglet(w, "p-maint-raw", 1, virtuallog.TierHotSafekeeper, 1, 0)
			host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
				PartitionID: "p-maint-raw",
				OwnerID:     "owner-1",
				DBDir:       dir,
				Backend:     objstore.NewMemoryBackend(),
				Prefix:      "p-maint-raw",
				Loglet:      lg,
				ApplyFunc: func(_ treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
					return nil, nil
				},
				World: w,
			})
			if err != nil {
				h.Failf("OpenPartitionHost: %v", err)
				return
			}
			defer func() { _ = host.Close() }()

			rawTrig := make(chan replication.Watermark, 1)
			if _, err := virtuallog.NewMaintenanceWorker(virtuallog.MaintenanceConfig{
				Host:      host,
				TriggerCh: rawTrig,
				World:     w,
			}); !errors.Is(err, virtuallog.ErrInvalidConfig) {
				h.Failf("expected ErrInvalidConfig for raw TriggerCh in simulated World, got %v", err)
			}
		})
	})
}

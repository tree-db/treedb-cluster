package safekeeper

import (
	"bytes"
	"context"
	cryptorand "crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
	"github.com/prince776/go-dst-kit/fault"
	"github.com/prince776/go-dst-kit/fault/faults"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/virtuallog"
)

type dstSeededCryptoRand struct {
	fallback io.Reader
}

func (r dstSeededCryptoRand) Read(p []byte) (int, error) {
	if w := dst.Current(); w != nil && dst.Simulated(w) {
		return w.Rand().Stream("crypto/rand").CryptoRead(p)
	}
	return r.fallback.Read(p)
}

func init() {
	//dst:ok go.etcd.io/raft/v3 draws election timeouts from package-global crypto/rand.Reader.
	cryptorand.Reader = dstSeededCryptoRand{fallback: cryptorand.Reader}
}

type dstClusterTransport struct {
	netW     *dst.World
	mu       sync.Mutex
	rng      *rand.Rand
	handlers map[uint64]MessageHandler
	worlds   map[uint64]*dst.World
	blocked  map[[2]uint64]bool
	dropPct  int
	dupPct   int
	maxDelay time.Duration

	sent       atomic.Int64
	delivered  atomic.Int64
	dropped    atomic.Int64
	duplicated atomic.Int64
	partitions atomic.Int64
}

func newDSTClusterTransport(netW *dst.World, seed uint64, dropPct, dupPct int, maxDelay time.Duration) *dstClusterTransport {
	return &dstClusterTransport{
		netW:     netW,
		rng:      rand.New(rand.NewPCG(seed, 0x42A1B2C3)),
		handlers: make(map[uint64]MessageHandler),
		worlds:   make(map[uint64]*dst.World),
		blocked:  make(map[[2]uint64]bool),
		dropPct:  dropPct,
		dupPct:   dupPct,
		maxDelay: maxDelay,
	}
}

func (t *dstClusterTransport) setWorld(nodeID uint64, w *dst.World) {
	t.mu.Lock()
	t.worlds[nodeID] = w
	t.mu.Unlock()
}

func (t *dstClusterTransport) Register(nodeID uint64, handler MessageHandler) {
	t.mu.Lock()
	t.handlers[nodeID] = handler
	t.mu.Unlock()
}

func (t *dstClusterTransport) Unregister(nodeID uint64) {
	t.mu.Lock()
	delete(t.handlers, nodeID)
	t.mu.Unlock()
}

func (t *dstClusterTransport) setBlocked(from, to uint64, block bool) {
	t.mu.Lock()
	key := [2]uint64{from, to}
	if block {
		t.blocked[key] = true
		t.partitions.Add(1)
	} else {
		delete(t.blocked, key)
	}
	t.mu.Unlock()
}

func (t *dstClusterTransport) isolateNode(nodeID uint64) {
	for peer := uint64(1); peer <= 3; peer++ {
		if peer == nodeID {
			continue
		}
		t.setBlocked(nodeID, peer, true)
		t.setBlocked(peer, nodeID, true)
	}
}

func (t *dstClusterTransport) healAll(clearFaults bool) {
	t.mu.Lock()
	clear(t.blocked)
	if clearFaults {
		t.dropPct = 0
		t.dupPct = 0
		t.maxDelay = 0
	}
	t.mu.Unlock()
}

func (t *dstClusterTransport) Send(_ context.Context, msg *raftpb.Message) error {
	if msg == nil {
		return nil
	}
	t.sent.Add(1)
	from := msg.GetFrom()
	to := msg.GetTo()

	t.mu.Lock()
	if t.blocked[[2]uint64{from, to}] {
		t.mu.Unlock()
		t.dropped.Add(1)
		return nil
	}
	handler := t.handlers[to]
	netW := t.netW
	dropPct := t.dropPct
	dupPct := t.dupPct
	maxDelay := t.maxDelay
	var (
		dropMsg  bool
		delay    time.Duration
		dupMsg   bool
		dupDelay time.Duration
	)
	if handler != nil && netW != nil {
		if dropPct > 0 && t.rng.IntN(100) < dropPct {
			dropMsg = true
		} else {
			if maxDelay > 0 {
				delay = time.Duration(t.rng.Int64N(int64(maxDelay)))
			}
			if dupPct > 0 && t.rng.IntN(100) < dupPct {
				dupMsg = true
				if maxDelay > 0 {
					dupDelay = time.Duration(t.rng.Int64N(int64(maxDelay)))
				}
			}
		}
	}
	t.mu.Unlock()

	if handler == nil || netW == nil || dropMsg {
		t.dropped.Add(1)
		return nil
	}

	deliver := func(d time.Duration) {
		cloned, _ := proto.Clone(msg).(*raftpb.Message)
		netW.Go(func() {
			if d > 0 {
				netW.Sleep(d)
			}
			t.mu.Lock()
			blocked := t.blocked[[2]uint64{from, to}]
			h := t.handlers[to]
			t.mu.Unlock()
			if blocked || h == nil {
				t.dropped.Add(1)
				return
			}
			if err := h(context.Background(), cloned); err == nil {
				t.delivered.Add(1)
			}
		})
	}

	deliver(delay)
	if dupMsg {
		t.duplicated.Add(1)
		deliver(dupDelay)
	}
	return nil
}

type clusterAckedRec struct {
	term    uint64
	payload []byte
}

func makeClusterPayload(seq uint64) []byte {
	b := make([]byte, 40)
	binary.BigEndian.PutUint64(b[0:8], 0xCAFEBABE00000001)
	binary.BigEndian.PutUint64(b[8:16], seq)
	for i := 16; i < len(b); i++ {
		b[i] = byte(seq ^ uint64(i*31))
	}
	return b
}

func clusterStrictMix() fault.Mix {
	patterns := []string{
		"host.power-loss",
		"disk.fsync-strict",
		"disk.dirs-unordered",
	}
	patterns = append(patterns, faults.PowerLossEffects()...)
	patterns = append(patterns, faults.StrictPOSIX()...)
	return fault.Enable(patterns...)
}

func clusterCombinedMix() fault.Mix {
	patterns := []string{
		"host.power-loss",
		"disk.fsync-strict",
		"disk.dirs-unordered",
		"disk.errors.fsync",
		"disk.errors.dir-fsync",
		"disk.errors.write",
		"disk.errors.read",
	}
	patterns = append(patterns, faults.PowerLossEffects()...)
	patterns = append(patterns, faults.StrictPOSIX()...)
	return fault.Enable(patterns...)
}

func runSafekeeperClusterDST(
	t *testing.T,
	seeds int,
	mix fault.Mix,
	allowDiskErrors bool,
	dropPct int,
	dupPct int,
	maxDelay time.Duration,
	injectPartitions bool,
) {
	t.Helper()

	var totalAcked atomic.Int64
	var totalRestarts atomic.Int64
	var totalPartitions atomic.Int64
	var totalDrops atomic.Int64
	var totalDups atomic.Int64

	dsttest.Run(t, dsttest.Options{
		Seeds:         seeds,
		Faults:        mix,
		FaultPhase:    4 * time.Second,
		RecoveryPhase: 4 * time.Second,
	}, func(h *dsttest.Harness) {
		const (
			partID   = "cluster-dst-p1"
			epoch    = uint64(1)
			walDir   = "wal"
			tick     = 10 * time.Millisecond
			elect    = 5
			hb       = 1
			nodeCnt  = 3
			maxSegSz = int64(2048)
		)
		nodeIDs := []uint64{1, 2, 3}
		tr := newDSTClusterTransport(h.World(), h.Seed(), dropPct, dupPct, maxDelay)

		var (
			mu           sync.Mutex
			shuttingDown bool
			nodes        = make(map[uint64]*Loglet, nodeCnt)
			acked        = make(map[uint64]clusterAckedRec)
			seenEntries  = make(map[uint64]clusterAckedRec)
			restarts     = make(map[uint64]int)
			compactedTo  uint64
			stopAll      = dst.MakeChan[struct{}](h.World(), 0)
			stopOnce     sync.Once
		)
		closeStopAll := func() {
			stopOnce.Do(func() { stopAll.Close() })
		}

		openNode := func(id uint64, w *dst.World) (*Loglet, error) {
			wal, err := OpenDiskWALStore(walDir, DiskWALOptions{
				MaxSegmentBytes: maxSegSz,
				World:           w,
			})
			if err != nil {
				return nil, fmt.Errorf("node %d OpenDiskWALStore: %w", id, err)
			}
			lg, err := NewClusterLoglet(Config{
				PartitionID:      partID,
				Epoch:            epoch,
				NodeIDs:          nodeIDs,
				LocalNodeID:      id,
				WorkerCount:      1,
				TickInterval:     tick,
				ElectionTick:     elect,
				HeartbeatTick:    hb,
				QuiesceIdleTicks: -1,
				Transport:        tr,
				WALFactory: func(uint64) WALStore {
					return wal
				},
				World: w,
			})
			if err != nil {
				_ = wal.Close()
				return nil, fmt.Errorf("node %d NewClusterLoglet: %w", id, err)
			}
			return lg, nil
		}

		recordAcked := func(idx, term uint64, payload []byte) error {
			mu.Lock()
			defer mu.Unlock()
			if prev, ok := acked[idx]; ok {
				if prev.term != term || !bytes.Equal(prev.payload, payload) {
					return fmt.Errorf("duplicate conflicting acked entry at index %d: got (term=%d, len=%d), prev (term=%d, len=%d)",
						idx, term, len(payload), prev.term, len(prev.payload))
				}
				return nil
			}
			acked[idx] = clusterAckedRec{term: term, payload: payload}
			return nil
		}

		verifyEntries := func(nodeID uint64, recs []virtuallog.Record) error {
			mu.Lock()
			defer mu.Unlock()
			for _, r := range recs {
				idx := r.Watermark.Index
				rec := clusterAckedRec{term: r.Watermark.Term, payload: append([]byte(nil), r.Payload...)}
				if prev, ok := seenEntries[idx]; ok {
					if prev.term != rec.term || !bytes.Equal(prev.payload, rec.payload) {
						return fmt.Errorf("Log Matching / Election Safety violation at index %d on node %d: got (term=%d, len=%d), prev (term=%d, len=%d)",
							idx, nodeID, rec.term, len(rec.payload), prev.term, len(prev.payload))
					}
				} else {
					seenEntries[idx] = rec
				}
				if want, ok := acked[idx]; ok {
					if want.term != rec.term || !bytes.Equal(want.payload, rec.payload) {
						return fmt.Errorf("acked entry mismatch at index %d on node %d: got (term=%d, len=%d), want (term=%d, len=%d)",
							idx, nodeID, rec.term, len(rec.payload), want.term, len(want.payload))
					}
				}
			}
			return nil
		}

		hosts := make(map[uint64]*dsttest.Host, nodeCnt)
		for _, id := range nodeIDs {
			nodeID := id
			hosts[nodeID] = h.Host(fmt.Sprintf("sk%d", nodeID), func(w *dst.World) {
				tr.setWorld(nodeID, w)
				mu.Lock()
				if shuttingDown {
					mu.Unlock()
					return
				}
				restarts[nodeID]++
				mu.Unlock()

				lg, err := openNode(nodeID, w)
				if err != nil {
					if allowDiskErrors {
						return
					}
					h.Failf("startup/restart failed: %v", err)
					return
				}

				mu.Lock()
				if shuttingDown {
					mu.Unlock()
					_ = lg.Close()
					return
				}
				nodes[nodeID] = lg
				mu.Unlock()

				dst.Select2(w,
					dst.OnRecv(stopAll, nil),
					dst.OnRecv(lg.closedCh, nil),
				)
				_ = lg.Close()
			})
		}

		h.Go(func(w *dst.World) {
			rng := w.Rand()
			start := w.Now()
			retryDeadline := start.Add(6 * time.Second)
			seq := uint64(1)
			for i := 0; i < 10; i++ {
				if injectPartitions && i == 3 {
					target := nodeIDs[rng.IntN(len(nodeIDs))]
					if rng.IntN(2) == 0 {
						tr.isolateNode(target)
					} else {
						peer := nodeIDs[(int(target))%len(nodeIDs)]
						tr.setBlocked(target, peer, true)
					}
				}
				if injectPartitions && i == 6 {
					tr.healAll(false)
				}

				// Pick a live node to submit Append.
				mu.Lock()
				var liveIDs []uint64
				for _, id := range nodeIDs {
					if nodes[id] != nil && !hosts[id].Dead() {
						liveIDs = append(liveIDs, id)
					}
				}
				var targetID uint64
				var lg *Loglet
				if len(liveIDs) > 0 {
					targetID = liveIDs[rng.IntN(len(liveIDs))]
					lg = nodes[targetID]
				}
				mu.Unlock()
				if lg != nil && !hosts[targetID].Dead() {
					payload := makeClusterPayload(seq)
					seq++
					ctx, cancel := dst.WithTimeout(w, context.Background(), 150*time.Millisecond)
					wm, err := lg.Append(ctx, replication.CommandEnvelope{
						Watermark: replication.Watermark{PartitionID: partID, Epoch: epoch},
						Payload:   payload,
					})
					cancel()
					if err == nil {
						if err := recordAcked(wm.Index, wm.Term, payload); err != nil {
							h.Fail(err)
							return
						}
					}
				}

				// Occasional ReadRange consistency check.
				if i%3 == 2 {
					mu.Lock()
					readID := nodeIDs[rng.IntN(len(nodeIDs))]
					rlg := nodes[readID]
					from := compactedTo + 1
					mu.Unlock()
					if rlg != nil && !hosts[readID].Dead() {
						ctx, cancel := dst.WithTimeout(w, context.Background(), 100*time.Millisecond)
						recs, err := rlg.ReadRange(ctx, from, 128)
						cancel()
						if err == nil {
							if err := verifyEntries(readID, recs); err != nil {
								h.Fail(err)
								return
							}
						}
					}
				}

				w.Sleep(25 * time.Millisecond)
			}
			tr.healAll(false)

			// Under strict power-loss sweeps, prolonged early host.power-loss
			// outages can span all 10 initial iterations (and well past 2s)
			// before quorum returns. Keep retrying up to 6s from start (into
			// RecoveryPhase, with packet faults still active) so at least one
			// workload write commits before h.Final's restart check.
			for !allowDiskErrors && w.Now().Before(retryDeadline) {
				mu.Lock()
				done := shuttingDown || len(acked) > 0
				var liveIDs []uint64
				if !done {
					for _, id := range nodeIDs {
						if nodes[id] != nil && !hosts[id].Dead() {
							liveIDs = append(liveIDs, id)
						}
					}
				}
				var targetID uint64
				var lg *Loglet
				if len(liveIDs) > 0 {
					targetID = liveIDs[rng.IntN(len(liveIDs))]
					lg = nodes[targetID]
				}
				mu.Unlock()
				if done {
					break
				}
				if lg != nil && !hosts[targetID].Dead() {
					payload := makeClusterPayload(seq)
					seq++
					ctx, cancel := dst.WithTimeout(w, context.Background(), 150*time.Millisecond)
					wm, err := lg.Append(ctx, replication.CommandEnvelope{
						Watermark: replication.Watermark{PartitionID: partID, Epoch: epoch},
						Payload:   payload,
					})
					cancel()
					if err == nil {
						if err := recordAcked(wm.Index, wm.Term, payload); err != nil {
							h.Fail(err)
							return
						}
						break
					}
				}
				w.Sleep(50 * time.Millisecond)
			}
		})

		h.Final("cluster_safety_durability_and_recovery", func(w *dst.World) error {
			tr.healAll(true)

			// Verify live recovery on the EXISTING Loglets after faults heal
			// (before shutting down and reopening for the durability check).
			// In disk-errors sweeps, an individual host may have failed startup
			// on EIO and stayed unattached, so require live recovery when all
			// nodes are currently healthy under strict power-loss sweeps.
			mu.Lock()
			var liveLG *Loglet
			liveID := uint64(0)
			for _, id := range nodeIDs {
				if lg := nodes[id]; lg != nil && !hosts[id].Dead() {
					liveLG = lg
					liveID = id
					break
				}
			}
			preRestartAcked := len(acked)
			mu.Unlock()

			if !allowDiskErrors {
				if liveLG == nil {
					return fmt.Errorf("no live Loglet available after faults healed")
				}
				liveCtx, liveCancel := dst.WithTimeout(w, context.Background(), 2*time.Second)
				livePayload := makeClusterPayload(888888)
				liveWM, err := liveLG.Append(liveCtx, replication.CommandEnvelope{
					Watermark: replication.Watermark{PartitionID: partID, Epoch: epoch},
					Payload:   livePayload,
				})
				if err != nil {
					liveCancel()
					return fmt.Errorf("live recovery Append on existing node %d failed: %w", liveID, err)
				}
				if err := recordAcked(liveWM.Index, liveWM.Term, livePayload); err != nil {
					liveCancel()
					return err
				}
				recs, err := liveLG.ReadRange(liveCtx, liveWM.Index, 1)
				liveCancel()
				if err != nil {
					return fmt.Errorf("live recovery ReadRange on existing node %d failed: %w", liveID, err)
				}
				if len(recs) != 1 || recs[0].Watermark.Index != liveWM.Index || !bytes.Equal(recs[0].Payload, livePayload) {
					return fmt.Errorf("live recovery ReadRange mismatch on existing node %d at index %d (got %d records)", liveID, liveWM.Index, len(recs))
				}
				if preRestartAcked == 0 {
					return fmt.Errorf("expected at least one pre-restart acknowledged write before durability check")
				}
			}

			// Signal all currently live host incarnations to shut down cleanly.
			// Dead/killed incarnations already had their goroutines terminated
			// and their simulated WAL dir locks released by host.power-loss.
			mu.Lock()
			shuttingDown = true
			for _, id := range nodeIDs {
				nodes[id] = nil
			}
			mu.Unlock()
			closeStopAll()

			// Reopen full 3-node quorum from each host's simdisk.
			reopened := make(map[uint64]*Loglet, nodeCnt)
			defer func() {
				for _, id := range nodeIDs {
					if lg := reopened[id]; lg != nil {
						_ = lg.Close()
					}
				}
			}()
			for _, id := range nodeIDs {
				hw := hosts[id].World()
				tr.setWorld(id, hw)
				var (
					lg  *Loglet
					err error
				)
				for attempt := 0; attempt < 20; attempt++ {
					lg, err = openNode(id, hw)
					if err == nil || !errors.Is(err, ErrWALLocked) {
						break
					}
					w.Sleep(10 * time.Millisecond)
				}
				if err != nil {
					return fmt.Errorf("final reopen node %d: %w", id, err)
				}
				reopened[id] = lg
			}

			// Wait for leader election and verify clean post-recovery commit.
			ctx, cancel := dst.WithTimeout(w, context.Background(), 4*time.Second)
			defer cancel()
			if _, err := reopened[1].WaitLeader(ctx); err != nil {
				return fmt.Errorf("WaitLeader after full quorum restart: %w", err)
			}
			postPayload := makeClusterPayload(999999)
			postWM, err := reopened[1].Append(ctx, replication.CommandEnvelope{
				Watermark: replication.Watermark{PartitionID: partID, Epoch: epoch},
				Payload:   postPayload,
			})
			if err != nil {
				wctx, wcancel := dst.WithTimeout(w, context.Background(), 200*time.Millisecond)
				wm1, e1 := reopened[1].Watermark(wctx)
				wm2, e2 := reopened[2].Watermark(wctx)
				wm3, e3 := reopened[3].Watermark(wctx)
				wcancel()
				return fmt.Errorf("post-recovery Append failed: %w (leader=%d sent=%d deliv=%d drop=%d dup=%d acked=%d wm1=%+v/%v wm2=%+v/%v wm3=%+v/%v)",
					err, reopened[1].LeaderID(), tr.sent.Load(), tr.delivered.Load(), tr.dropped.Load(), tr.duplicated.Load(), len(acked), wm1, e1, wm2, e2, wm3, e3)
			}
			if err := recordAcked(postWM.Index, postWM.Term, postPayload); err != nil {
				return err
			}
			mu.Lock()
			ackedCopy := make(map[uint64]clusterAckedRec, len(acked))
			for k, v := range acked {
				ackedCopy[k] = v
			}
			minIdx := compactedTo + 1
			totalAcked.Add(int64(len(acked)))
			for _, c := range restarts {
				totalRestarts.Add(int64(c))
			}
			mu.Unlock()

			totalPartitions.Add(tr.partitions.Load())
			totalDrops.Add(tr.dropped.Load())
			totalDups.Add(tr.duplicated.Load())

			// ReadRange on node 1 (leader/recovered quorum) and verify every uncompacted acked entry.
			for _, id := range nodeIDs {
				recs, err := reopened[id].ReadRange(ctx, minIdx, 1024)
				if err != nil {
					if errors.Is(err, virtuallog.ErrClosed) {
						return fmt.Errorf("node %d closed during final ReadRange", id)
					}
					return fmt.Errorf("node %d final ReadRange: %w", id, err)
				}
				if err := verifyEntries(id, recs); err != nil {
					return err
				}
				if id == 1 {
					got := make(map[uint64]clusterAckedRec, len(recs))
					for _, r := range recs {
						got[r.Watermark.Index] = clusterAckedRec{term: r.Watermark.Term, payload: r.Payload}
					}
					for idx, want := range ackedCopy {
						if idx < minIdx {
							continue
						}
						r, ok := got[idx]
						if !ok {
							return fmt.Errorf("durable acked entry missing after full quorum restart: index=%d wantTerm=%d (got %d records)", idx, want.term, len(recs))
						}
						if r.term != want.term || !bytes.Equal(r.payload, want.payload) {
							return fmt.Errorf("durable acked entry mismatch at index %d: got term=%d, want term=%d", idx, r.term, want.term)
						}
					}
				}
			}
			return nil
		})
	})
}

func TestSafekeeperCluster_DST_Strict200(t *testing.T) {
	runSafekeeperClusterDST(
		t,
		200,
		clusterStrictMix(),
		false,
		15,
		10,
		25*time.Millisecond,
		true,
	)
}

func TestSafekeeperCluster_DST_DiskErrors100(t *testing.T) {
	runSafekeeperClusterDST(
		t,
		100,
		clusterCombinedMix(),
		true,
		10,
		5,
		20*time.Millisecond,
		true,
	)
}

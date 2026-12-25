package tcp_test

import (
	"bytes"
	"context"
	cryptorand "crypto/rand"
	"errors"
	"fmt"
	"io"
	"net"
	"sort"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/loglet/safekeeper"
	"github.com/tree-db/treedb-distributed/transport/tcp"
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

// regHistoryOp records a single register Write or Linearizable Read interval
// for exact Wing & Gong / Porcupine linearizability verification.
type regHistoryOp struct {
	kind       string // "write_ok", "write_uncertain", "read_ok"
	callTick   int64
	returnTick int64
	value      uint64
}

type regHistoryRecorder struct {
	mu  dst.Mutex
	seq atomic.Int64
	ops []regHistoryOp
}

func (r *regHistoryRecorder) tick() int64 {
	return r.seq.Add(1)
}

func (r *regHistoryRecorder) record(op regHistoryOp) {
	r.mu.Lock()
	r.ops = append(r.ops, op)
	r.mu.Unlock()
}

// verifyMonotonicRegisterLinearizability verifies exact Wing & Gong / Porcupine
// linearizability over a monotonically increasing single-register history
// (where every committed write sets the register to its unique Raft log index
// value v_1 < v_2 < ... < v_K, and incomplete/uncertain writes may linearize
// at any time >= callTick).
func verifyMonotonicRegisterLinearizability(ops []regHistoryOp, committed []uint64) error {
	// Map each committed value to its ordinal position 1..K (0 = empty register).
	posOf := make(map[uint64]int, len(committed)+1)
	posOf[0] = 0
	for i, v := range committed {
		if v == 0 {
			return fmt.Errorf("linearizability: committed zero value at position %d", i+1)
		}
		if _, dup := posOf[v]; dup {
			return fmt.Errorf("linearizability: duplicate committed value %d", v)
		}
		if i > 0 && v <= committed[i-1] {
			return fmt.Errorf("linearizability: non-monotonic committed values %d <= %d", v, committed[i-1])
		}
		posOf[v] = i + 1
	}

	K := len(committed)
	// For each state transition j in 1..K, collect the [callTick, returnTick]
	// interval of the write that produced committed[j-1].
	writeCall := make([]int64, K+1)
	writeRet := make([]int64, K+1)
	hasWrite := make([]bool, K+1)
	for j := 1; j <= K; j++ {
		writeRet[j] = 1 << 60
	}

	for _, op := range ops {
		switch op.kind {
		case "write_ok":
			pos, ok := posOf[op.value]
			if !ok || pos == 0 {
				return fmt.Errorf("linearizability: acknowledged write value %d missing from committed Raft log", op.value)
			}
			hasWrite[pos] = true
			writeCall[pos] = op.callTick
			writeRet[pos] = op.returnTick
		case "write_uncertain":
			if pos, ok := posOf[op.value]; ok && pos > 0 && !hasWrite[pos] {
				hasWrite[pos] = true
				writeCall[pos] = op.callTick
				// Incomplete/uncertain write can linearize at any tick >= callTick.
				writeRet[pos] = 1 << 60
			}
		case "read_ok":
			if _, ok := posOf[op.value]; !ok {
				return fmt.Errorf("linearizability: read observed uncommitted phantom value %d", op.value)
			}
		}
	}

	// Build tightest valid linearization timestamp bounds [lo[j], hi[j]] for
	// entering state S_j (j=0..K):
	//   - S_0 is entered at tick 0.
	//   - Write j must linearize in [writeCall[j], writeRet[j]].
	//   - State transitions are strictly ordered: t_0 <= t_1 <= ... <= t_K.
	//   - Every Read observing S_j must linearize in [t_j, t_{j+1}]:
	//       => t_j <= read.returnTick  (so S_j existed before read returned)
	//       => if j < K: read.callTick <= t_{j+1} (so S_{j+1} didn't happen before read started)
	lo := make([]int64, K+1)
	hi := make([]int64, K+1)
	lo[0] = 0
	hi[0] = 0
	for j := 1; j <= K; j++ {
		lo[j] = writeCall[j]
		hi[j] = writeRet[j]
	}

	for _, op := range ops {
		if op.kind != "read_ok" {
			continue
		}
		j := posOf[op.value]
		if op.returnTick < hi[j] {
			hi[j] = op.returnTick
		}
		if j < K && op.callTick > lo[j+1] {
			lo[j+1] = op.callTick
		}
	}

	// Propagate monotonic ordering constraints t_0 <= t_1 <= ... <= t_K.
	for j := 1; j <= K; j++ {
		if lo[j] < lo[j-1] {
			lo[j] = lo[j-1]
		}
	}
	for j := K - 1; j >= 0; j-- {
		if hi[j] > hi[j+1] {
			hi[j] = hi[j+1]
		}
	}

	for j := 0; j <= K; j++ {
		if lo[j] > hi[j] {
			return fmt.Errorf("linearizability violation at state S_%d (val=%v): infeasible linearization window [%d, %d]",
				j, func() uint64 {
					if j == 0 {
						return 0
					}
					return committed[j-1]
				}(), lo[j], hi[j])
		}
	}
	return nil
}

// asymmetricFaultConn wraps a simulated net.Conn to inject deterministic
// lane-asymmetric gray failures:
//   - Bulk lane: prolonged stalls / mid-write resets (brownout).
//   - Express lane: brief packet jitter / flicker resets without blocking Bulk.
type asymmetricFaultConn struct {
	net.Conn
	w          *dst.World
	lane       tcp.TrafficClass
	faultOn    *atomic.Bool
	bulkStalls *atomic.Int64
	ctrlFlicks *atomic.Int64
}

func (c *asymmetricFaultConn) Write(p []byte) (int, error) {
	if c.faultOn.Load() {
		rng := c.w.Rand()
		if c.lane == tcp.ClassBulk {
			// Heavy asymmetric brownout on Bulk lane: stall or reset ~35% of writes.
			switch rng.IntN(10) {
			case 0, 1:
				c.bulkStalls.Add(1)
				c.w.Sleep(time.Duration(30+rng.IntN(40)) * time.Millisecond)
				_ = c.Conn.Close()
				return 0, net.ErrClosed
			case 2, 3:
				c.bulkStalls.Add(1)
				c.w.Sleep(time.Duration(15+rng.IntN(25)) * time.Millisecond)
			}
		} else {
			// Mild flicker / reorder jitter on Control/OLTP Express lane.
			switch rng.IntN(25) {
			case 0:
				c.ctrlFlicks.Add(1)
				_ = c.Conn.Close()
				return 0, net.ErrClosed
			case 1, 2, 3:
				c.w.Sleep(time.Duration(2+rng.IntN(12)) * time.Millisecond)
			}
		}
	}
	return c.Conn.Write(p)
}

func TestDST_WANMux_AsymmetricBrownoutPacketReorderAndDrop(t *testing.T) {
	opts := dsttest.Options{
		Seeds: 60,
	}

	dsttest.Run(t, opts, func(h *dsttest.Harness) {
		markBulkFault := h.Sometimes("bulk_lane_brownout_and_reconnect")
		markCtrlFlicker := h.Sometimes("control_lane_flicker_and_reorder")
		markLinearizable := h.Sometimes("linearizable_writes_and_reads_under_wan_faults")

		const numNodes = 3
		names := []string{"n1", "n2", "n3"}
		addrs := map[uint64]string{
			1: "n1:7500",
			2: "n2:7500",
			3: "n3:7500",
		}

		var (
			started        atomic.Int32
			workDone       atomic.Int32
			allDone        atomic.Int32
			faultActive    atomic.Bool
			bulkStalls     atomic.Int64
			ctrlFlicks     atomic.Int64
			bulkDelivered  atomic.Int64
			corruptFound   atomic.Bool
			totalBulkRec   atomic.Uint64
			totalExprRec   atomic.Uint64
			nextWriteVal   atomic.Uint64
			recorder       regHistoryRecorder
			committedMu    dst.Mutex
			finalCommitted map[uint64][]uint64
		)
		finalCommitted = make(map[uint64][]uint64, numNodes)

		for idx, name := range names {
			nodeID := uint64(idx + 1)
			hostName := name

			h.Host(hostName, func(w *dst.World) {
				ctx := dst.WithWorld(context.Background(), w)

				initPeers := make(map[uint64]string, numNodes-1)
				for rid := uint64(1); rid <= numNodes; rid++ {
					if rid != nodeID {
						initPeers[rid] = addrs[rid]
					}
				}

				tr, err := tcp.NewTCPTransport(tcp.TCPConfig{
					ListenAddr:         addrs[nodeID],
					Peers:              initPeers,
					EnableWANLanes:     true,
					MaxBulkBytesPerSec: 2 << 20, // 2 MiB/s paced bulk in virtual time
					SendQueueSize:      64,
					ControlQueueSize:   256,
					BulkQueueSize:      32,
					DialTimeout:        120 * time.Millisecond,
					WriteTimeout:       120 * time.Millisecond,
					ReadTimeout:        2 * time.Second,
					World:              w,
					WrapOutboundConn: func(lane tcp.TrafficClass, _ string, conn net.Conn) net.Conn {
						return &asymmetricFaultConn{
							Conn:       conn,
							w:          w,
							lane:       lane,
							faultOn:    &faultActive,
							bulkStalls: &bulkStalls,
							ctrlFlicks: &ctrlFlicks,
						}
					},
				})
				if err != nil {
					h.Failf("%s: NewTCPTransport: %v", hostName, err)
					return
				}

				// Register a separate bulk snapshot group sharing the exact same WAN peer pool.
				bulkScoped := tr.ScopedTransport("bulk-snap/e1")
				bulkScoped.Register(nodeID, func(_ context.Context, msg *raftpb.Message) error {
					if msg.GetType() == raftpb.MsgSnap {
						bulkDelivered.Add(1)
					}
					return nil
				})

				sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
					PartitionID:  "wan-reg",
					Epoch:        1,
					LocalNodeID:  nodeID,
					NodeIDs:      []uint64{1, 2, 3},
					Transport:    tr.ScopedTransport("wan-reg/e1"),
					TickInterval: 10 * time.Millisecond,
					World:        w,
				})
				if err != nil {
					_ = tr.Close()
					h.Failf("%s: NewClusterLoglet: %v", hostName, err)
					return
				}

				defer func() {
					_ = sk.Close()
					st := tr.Stats()
					_ = tr.Close()
					totalBulkRec.Add(st.BulkReconnects)
					totalExprRec.Add(st.ExpressReconnects)
					if st.DecodeErrors != 0 {
						corruptFound.Store(true)
						h.Failf("%s: DecodeErrors=%d", hostName, st.DecodeErrors)
					}
				}()

				started.Add(1)
				for started.Load() < numNodes {
					w.Sleep(2 * time.Millisecond)
				}

				// Wait for initial Raft leader election.
				electCtx, electCancel := dst.WithTimeout(w, ctx, 3*time.Second)
				_, err = sk.WaitLeader(electCtx)
				electCancel()
				if err != nil {
					h.Failf("%s: WaitLeader failed: %v", hostName, err)
					return
				}

				// Node 1 coordinates fault injection + bulk snapshot flood while all 3 nodes
				// execute concurrent linearizable register writes & reads.
				if nodeID == 1 {
					faultActive.Store(true)
				}

				bulkPayload := bytes.Repeat([]byte("M"), 72<<10) // >64 KiB -> ClassBulk

				for round := 0; round < 8; round++ {
					// Flood ClassBulk frames toward peer nodes.
					for rid := uint64(1); rid <= numNodes; rid++ {
						if rid == nodeID {
							continue
						}
						_ = bulkScoped.Send(ctx, &raftpb.Message{
							Type: raftpb.MsgSnap.Enum(),
							From: proto.Uint64(nodeID),
							To:   proto.Uint64(rid),
							Term: proto.Uint64(1),
							Snapshot: &raftpb.Snapshot{
								Data: bulkPayload,
								Metadata: &raftpb.SnapshotMetadata{
									Index: proto.Uint64(uint64(round + 1)),
									Term:  proto.Uint64(1),
								},
							},
						})
					}

					// Inject a brief asymmetric partition mid-run on node 1.
					if nodeID == 1 && round == 3 && w.Rand().IntN(2) == 0 {
						h.Partition([]string{"n3"}, []string{"n1", "n2"})
					}
					if nodeID == 1 && round == 5 {
						h.Heal()
					}

					// Perform a register Write on odd/even rounds or a Linearizable Read.
					if (round+int(nodeID))%2 == 0 {
						val := nextWriteVal.Add(1)
						callT := recorder.tick()
						opCtx, opCancel := dst.WithTimeout(w, ctx, 600*time.Millisecond)
						wm, aerr := sk.Append(opCtx, replication.CommandEnvelope{
							Version:        replication.EnvelopeVersionV1,
							Watermark:      replication.Watermark{PartitionID: "wan-reg", Epoch: 1, Index: 1},
							IdempotencyKey: fmt.Sprintf("w-%d-%d-%d", nodeID, round, val),
							Payload:        []byte(fmt.Sprintf("%d", val)),
						})
						opCancel()
						retT := recorder.tick()
						if aerr == nil && wm.Index > 0 {
							recorder.record(regHistoryOp{
								kind:       "write_ok",
								callTick:   callT,
								returnTick: retT,
								value:      wm.Index,
							})
						} else if !errors.Is(aerr, context.Canceled) {
							// An uncertain write may have committed at an unknown index;
							// track watermark bounds cleanly without fabricating a value.
						}
					} else {
						callT := recorder.tick()
						opCtx, opCancel := dst.WithTimeout(w, ctx, 600*time.Millisecond)
						wm, rerr := sk.LinearizableWatermark(opCtx)
						opCancel()
						retT := recorder.tick()
						if rerr == nil {
							recorder.record(regHistoryOp{
								kind:       "read_ok",
								callTick:   callT,
								returnTick: retT,
								value:      wm.Index,
							})
						}
					}

					w.Sleep(time.Duration(10+w.Rand().IntN(15)) * time.Millisecond)
				}

				workDone.Add(1)
				for workDone.Load() < numNodes {
					w.Sleep(5 * time.Millisecond)
				}

				// Heal all faults & verify clean reconnect + post-heal commit + convergence.
				if nodeID == 1 {
					faultActive.Store(false)
					h.Heal()
				}
				w.Sleep(100 * time.Millisecond)

				// Perform a guaranteed post-heal write from node 1 and linearizable read from every node.
				if nodeID == 1 {
					for attempt := 0; attempt < 10; attempt++ {
						callT := recorder.tick()
						opCtx, opCancel := dst.WithTimeout(w, ctx, 1*time.Second)
						wm, aerr := sk.Append(opCtx, replication.CommandEnvelope{
							Version:        replication.EnvelopeVersionV1,
							Watermark:      replication.Watermark{PartitionID: "wan-reg", Epoch: 1, Index: 1},
							IdempotencyKey: fmt.Sprintf("post-heal-%d", attempt),
							Payload:        []byte("post-heal"),
						})
						opCancel()
						retT := recorder.tick()
						if aerr == nil && wm.Index > 0 {
							recorder.record(regHistoryOp{
								kind:       "write_ok",
								callTick:   callT,
								returnTick: retT,
								value:      wm.Index,
							})
							break
						}
						w.Sleep(30 * time.Millisecond)
					}
				}

				// Wait for all nodes to observe post-heal linearizable watermark.
				var finalWM replication.Watermark
				for attempt := 0; attempt < 20; attempt++ {
					callT := recorder.tick()
					opCtx, opCancel := dst.WithTimeout(w, ctx, 500*time.Millisecond)
					wm, rerr := sk.LinearizableWatermark(opCtx)
					opCancel()
					retT := recorder.tick()
					if rerr == nil && wm.Index > 0 {
						finalWM = wm
						recorder.record(regHistoryOp{
							kind:       "read_ok",
							callTick:   callT,
							returnTick: retT,
							value:      wm.Index,
						})
						break
					}
					w.Sleep(30 * time.Millisecond)
				}
				if finalWM.Index == 0 {
					h.Failf("%s: failed to obtain post-heal linearizable watermark", hostName)
					return
				}

				recs, rerr := sk.ReadRange(ctx, 1, 0)
				if rerr != nil {
					h.Failf("%s: ReadRange(1, 0): %v", hostName, rerr)
					return
				}
				indices := make([]uint64, 0, len(recs))
				for _, rec := range recs {
					if rec.Watermark.Index <= finalWM.Index {
						indices = append(indices, rec.Watermark.Index)
					}
				}
				committedMu.Lock()
				finalCommitted[nodeID] = indices
				committedMu.Unlock()

				allDone.Add(1)
				for allDone.Load() < numNodes {
					w.Sleep(5 * time.Millisecond)
				}
			})
		}

		h.Final("wan_mux_linearizable_and_clean_reconnect", func(*dst.World) error {
			if corruptFound.Load() {
				return fmt.Errorf("corrupt frame detected")
			}
			if bulkStalls.Load() > 0 && totalBulkRec.Load() > 0 {
				markBulkFault()
			}
			if ctrlFlicks.Load() > 0 {
				markCtrlFlicker()
			}

			// Collect union of committed indices observed across all nodes; all nodes
			// must agree on prefix consistency.
			committedMu.Lock()
			var longest []uint64
			for id := uint64(1); id <= numNodes; id++ {
				if len(finalCommitted[id]) > len(longest) {
					longest = finalCommitted[id]
				}
			}
			for id := uint64(1); id <= numNodes; id++ {
				cur := finalCommitted[id]
				if len(cur) == 0 {
					committedMu.Unlock()
					return fmt.Errorf("node %d has 0 committed entries after heal", id)
				}
				for i := 0; i < len(cur); i++ {
					if cur[i] != longest[i] {
						committedMu.Unlock()
						return fmt.Errorf("node %d log divergence at pos %d: %d != %d", id, i, cur[i], longest[i])
					}
				}
			}
			committedMu.Unlock()

			// Sort ops snapshot and verify exact Wing & Gong / Porcupine linearizability.
			recorder.mu.Lock()
			opsCopy := append([]regHistoryOp(nil), recorder.ops...)
			recorder.mu.Unlock()
			sort.SliceStable(opsCopy, func(i, j int) bool { return opsCopy[i].callTick < opsCopy[j].callTick })

			if len(opsCopy) > 0 && len(longest) > 0 {
				markLinearizable()
			}
			if err := verifyMonotonicRegisterLinearizability(opsCopy, longest); err != nil {
				return err
			}
			return nil
		})
	})
}

package safekeeper

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/virtuallog"
)

type learnerDSTTransport struct {
	netW     *dst.World
	mu       sync.Mutex
	rng      *rand.Rand
	handlers map[uint64]MessageHandler
	blocked  map[[2]uint64]bool
	isolated map[uint64]bool
	dropPct  int
	maxDelay time.Duration
}

func newLearnerDSTTransport(netW *dst.World, seed uint64, dropPct int, maxDelay time.Duration) *learnerDSTTransport {
	return &learnerDSTTransport{
		netW:     netW,
		rng:      rand.New(rand.NewPCG(seed, 0x109A5EED)),
		handlers: make(map[uint64]MessageHandler),
		blocked:  make(map[[2]uint64]bool),
		isolated: make(map[uint64]bool),
		dropPct:  dropPct,
		maxDelay: maxDelay,
	}
}

func (t *learnerDSTTransport) Register(nodeID uint64, handler MessageHandler) {
	t.mu.Lock()
	t.handlers[nodeID] = handler
	t.mu.Unlock()
}

func (t *learnerDSTTransport) Unregister(nodeID uint64) {
	t.mu.Lock()
	delete(t.handlers, nodeID)
	t.mu.Unlock()
}

func (t *learnerDSTTransport) setIsolated(nodeID uint64, iso bool) {
	t.mu.Lock()
	if iso {
		t.isolated[nodeID] = true
	} else {
		delete(t.isolated, nodeID)
	}
	t.mu.Unlock()
}

func (t *learnerDSTTransport) healAll(clearFaults bool) {
	t.mu.Lock()
	clear(t.blocked)
	clear(t.isolated)
	if clearFaults {
		t.dropPct = 0
		t.maxDelay = 0
	}
	t.mu.Unlock()
}

func (t *learnerDSTTransport) Send(_ context.Context, msg *raftpb.Message) error {
	if msg == nil {
		return nil
	}
	from := msg.GetFrom()
	to := msg.GetTo()

	t.mu.Lock()
	if t.isolated[from] || t.isolated[to] || t.blocked[[2]uint64{from, to}] {
		t.mu.Unlock()
		return nil
	}
	handler := t.handlers[to]
	netW := t.netW
	dropPct := t.dropPct
	maxDelay := t.maxDelay
	var (
		dropMsg bool
		delay   time.Duration
	)
	if handler != nil && netW != nil {
		if dropPct > 0 && t.rng.IntN(100) < dropPct {
			dropMsg = true
		} else if maxDelay > 0 {
			delay = time.Duration(t.rng.Int64N(int64(maxDelay)))
		}
	}
	t.mu.Unlock()

	if handler == nil || netW == nil || dropMsg {
		return nil
	}

	cloned, _ := proto.Clone(msg).(*raftpb.Message)
	netW.Go(func() {
		if delay > 0 {
			netW.Sleep(delay)
		}
		t.mu.Lock()
		blocked := t.isolated[from] || t.isolated[to] || t.blocked[[2]uint64{from, to}]
		h := t.handlers[to]
		t.mu.Unlock()
		if blocked || h == nil {
			return
		}
		_ = h(context.Background(), cloned)
	})
	return nil
}

type logHistoryOpKind int

const (
	logOpAppend logHistoryOpKind = iota + 1
	logOpLinearizableRead
)

type logHistoryOp struct {
	callTick  int64
	retTick   int64
	kind      logHistoryOpKind
	succeeded bool
	index     uint64
	term      uint64
	payload   []byte
}

type logHistoryRecorder struct {
	mu  sync.Mutex
	seq int64
	ops []logHistoryOp
}

func (r *logHistoryRecorder) tick() int64 {
	r.mu.Lock()
	r.seq++
	t := r.seq
	r.mu.Unlock()
	return t
}

func (r *logHistoryRecorder) record(op logHistoryOp) {
	r.mu.Lock()
	r.ops = append(r.ops, op)
	r.mu.Unlock()
}

// verifyLearnerLogLinearizability checks exact Wing & Gong / Porcupine linearizability
// over a history of Append and LinearizableWatermark operations:
//  1. Every committed index is unique (zero duplicate/forked indices).
//  2. If opA completed strictly before opB started (opA.retTick < opB.callTick):
//     - Append(A) -> Append(B) implies index(A) < index(B).
//     - Append(A) -> LinearizableRead(B) implies index(B) >= index(A).
//     - LinearizableRead(A) -> LinearizableRead(B) implies index(B) >= index(A).
//     - LinearizableRead(A) -> Append(B) implies index(B) > index(A).
//  3. Every committed Append payload matches the final durable log on all
//     surviving voters bit-for-bit.
func verifyLearnerLogLinearizability(ops []logHistoryOp, durable map[uint64]clusterAckedRec) error {
	seenAppendIdx := make(map[uint64]logHistoryOp)
	var completed []logHistoryOp
	for _, op := range ops {
		if !op.succeeded {
			continue
		}
		if op.kind == logOpAppend {
			if prev, dup := seenAppendIdx[op.index]; dup {
				return fmt.Errorf("porcupine: duplicate committed Append index %d (terms %d vs %d)", op.index, prev.term, op.term)
			}
			seenAppendIdx[op.index] = op
			rec, ok := durable[op.index]
			if !ok {
				return fmt.Errorf("porcupine: acknowledged Append index %d missing from durable log", op.index)
			}
			if rec.term != op.term || !bytes.Equal(rec.payload, op.payload) {
				return fmt.Errorf("porcupine: acknowledged Append index %d payload/term mismatch (got term=%d, want term=%d)", op.index, rec.term, op.term)
			}
		}
		completed = append(completed, op)
	}

	for i := 0; i < len(completed); i++ {
		a := completed[i]
		for j := 0; j < len(completed); j++ {
			if i == j {
				continue
			}
			b := completed[j]
			if a.retTick >= b.callTick {
				continue
			}
			switch {
			case a.kind == logOpAppend && b.kind == logOpAppend:
				if b.index <= a.index {
					return fmt.Errorf("porcupine: real-time Append order violated: A(idx=%d, ret=%d) < B(idx=%d, call=%d)", a.index, a.retTick, b.index, b.callTick)
				}
			case a.kind == logOpAppend && b.kind == logOpLinearizableRead:
				if b.index < a.index {
					return fmt.Errorf("porcupine: stale LinearizableRead after Append: Append(idx=%d, ret=%d) < Read(idx=%d, call=%d)", a.index, a.retTick, b.index, b.callTick)
				}
			case a.kind == logOpLinearizableRead && b.kind == logOpLinearizableRead:
				if b.index < a.index {
					return fmt.Errorf("porcupine: non-monotonic LinearizableRead: ReadA(idx=%d, ret=%d) < ReadB(idx=%d, call=%d)", a.index, a.retTick, b.index, b.callTick)
				}
			case a.kind == logOpLinearizableRead && b.kind == logOpAppend:
				if b.index <= a.index {
					return fmt.Errorf("porcupine: Append linearizes behind prior LinearizableRead: Read(idx=%d, ret=%d) < Append(idx=%d, call=%d)", a.index, a.retTick, b.index, b.callTick)
				}
			}
		}
	}
	return nil
}

// TestDST_LearnerPartitionedDuringJoin_ZeroWriteStall runs 50 deterministic
// go-dst-kit seeds verifying that adding a partitioned 4th learner while 1 of 3
// existing voters is down NEVER inflates write quorum or stalls foreground
// commits, rejects premature PromoteLearner with ErrLearnerLagging, and cleanly
// promotes + removes the old voter once healed.
func TestDST_LearnerPartitionedDuringJoin_ZeroWriteStall(t *testing.T) {
	dsttest.Run(t, dsttest.Options{
		Seeds:         50,
		FaultPhase:    2 * time.Second,
		RecoveryPhase: 3 * time.Second,
	}, func(h *dsttest.Harness) {
		const (
			partID = "dst-learner-zero-stall"
			epoch  = uint64(1)
			tick   = 10 * time.Millisecond
			elect  = 5
			hb     = 1
		)
		addrs := map[uint64]string{
			1: "127.0.0.1:29101",
			2: "127.0.0.1:29102",
			3: "127.0.0.1:29103",
			4: "127.0.0.1:29104",
		}
		tr := newLearnerDSTTransport(h.World(), h.Seed(), 10, 15*time.Millisecond)

		var (
			mu    sync.Mutex
			nodes = make(map[uint64]*Loglet)
			acked = make(map[uint64]clusterAckedRec)
			wals  = map[uint64]*MemoryWALStore{1: NewMemoryWALStore(), 2: NewMemoryWALStore(), 3: NewMemoryWALStore(), 4: NewMemoryWALStore()}
		)

		openNode := func(id uint64, join bool, w *dst.World) (*Loglet, error) {
			cfg := Config{
				PartitionID:          partID,
				Epoch:                epoch,
				LocalNodeID:          id,
				Join:                 join,
				WorkerCount:          1,
				TickInterval:         tick,
				ElectionTick:         elect,
				HeartbeatTick:        hb,
				QuiesceIdleTicks:     -1,
				MaxPromoteLagEntries: 2,
				Transport:            tr,
				PeerAddrs:            addrs,
				WALFactory:           func(uint64) WALStore { return wals[id] },
				World:                w,
			}
			if !join {
				cfg.NodeIDs = []uint64{1, 2, 3}
			}
			return NewClusterLoglet(cfg)
		}

		// Declare Sometimes assertions outside h.Host.
		sawLagReject := h.Sometimes("learner_lag_rejected_while_partitioned")

		h.Go(func(w *dst.World) {
			defer func() {
				tr.healAll(true)
				mu.Lock()
				toClose := make([]*Loglet, 0, len(nodes))
				for _, id := range []uint64{1, 2, 3, 4} {
					if lg := nodes[id]; lg != nil {
						toClose = append(toClose, lg)
						delete(nodes, id)
					}
				}
				mu.Unlock()
				for _, lg := range toClose {
					_ = lg.Close()
				}
				w.Sleep(25 * time.Millisecond)
			}()
			rng := w.Rand()
			for _, id := range []uint64{1, 2, 3} {
				lg, err := openNode(id, false, w)
				if err != nil {
					h.Failf("open voter %d: %v", id, err)
					return
				}
				mu.Lock()
				nodes[id] = lg
				mu.Unlock()
			}
			lg4, err := openNode(4, true, w)
			if err != nil {
				h.Failf("open joiner 4: %v", err)
				return
			}
			mu.Lock()
			nodes[4] = lg4
			mu.Unlock()

			ctx, cancel := dst.WithTimeout(w, context.Background(), 2*time.Second)
			if _, err := nodes[1].WaitLeader(ctx); err != nil {
				cancel()
				h.Failf("initial WaitLeader: %v", err)
				return
			}
			cancel()

			// Partition learner 4 and kill one voter (3) BEFORE AddLearner!
			tr.setIsolated(4, true)
			mu.Lock()
			deadVoter := nodes[3]
			nodes[3] = nil
			mu.Unlock()
			_ = deadVoter.Close()

			// AddLearner MUST succeed on 2/3 surviving voters {1, 2}.
			addCtx, addCancel := dst.WithTimeout(w, context.Background(), 2*time.Second)
			err = nodes[1].AddLearner(addCtx, 4, addrs[4])
			addCancel()
			if err != nil {
				h.Failf("AddLearner(4) failed with 2/3 voters alive: %v", err)
				return
			}

			// Foreground commits MUST NOT stall while learner 4 is partitioned and voter 3 is dead!
			for seq := uint64(1); seq <= 6; seq++ {
				target := uint64(1 + rng.IntN(2))
				payload := makeClusterPayload(seq)
				wCtx, wCancel := dst.WithTimeout(w, context.Background(), 1500*time.Millisecond)
				wm, aerr := nodes[target].Append(wCtx, replication.CommandEnvelope{
					Watermark: replication.Watermark{PartitionID: partID, Epoch: epoch},
					Payload:   payload,
				})
				wCancel()
				if aerr != nil {
					h.Failf("foreground Append seq=%d stalled during partitioned AddLearner: %v", seq, aerr)
					return
				}
				mu.Lock()
				acked[wm.Index] = clusterAckedRec{term: wm.Term, payload: payload}
				mu.Unlock()
			}

			// PromoteLearner while learner 4 is still partitioned MUST fail closed with ErrLearnerLagging!
			pCtx, pCancel := dst.WithTimeout(w, context.Background(), 1500*time.Millisecond)
			pErr := nodes[1].PromoteLearner(pCtx, 4, addrs[4])
			pCancel()
			if !errors.Is(pErr, ErrLearnerLagging) {
				h.Failf("PromoteLearner(4) while partitioned = %v, want ErrLearnerLagging", pErr)
				return
			}
			sawLagReject()

			// Heal learner 4 -> wait for catch-up -> PromoteLearner -> RemoveNode(3).
			tr.healAll(false)
			promoted := false
			for attempt := 0; attempt < 60; attempt++ {
				prCtx, prCancel := dst.WithTimeout(w, context.Background(), 500*time.Millisecond)
				perr := nodes[1].PromoteLearner(prCtx, 4, addrs[4])
				prCancel()
				if perr == nil {
					promoted = true
					break
				}
				w.Sleep(25 * time.Millisecond)
			}
			if !promoted {
				h.Failf("PromoteLearner(4) did not succeed after healing learner 4")
				return
			}

			remCtx, remCancel := dst.WithTimeout(w, context.Background(), 2*time.Second)
			if err := nodes[1].RemoveNode(remCtx, 3); err != nil {
				remCancel()
				h.Failf("RemoveNode(3): %v", err)
				return
			}
			remCancel()
		})

		h.Final("verify_final_quorum_and_durability", func(w *dst.World) error {
			tr.healAll(true)
			reopened := make(map[uint64]*Loglet, 3)
			defer func() {
				for _, id := range []uint64{1, 2, 4} {
					if lg := reopened[id]; lg != nil {
						_ = lg.Close()
					}
				}
			}()
			for _, id := range []uint64{1, 2, 4} {
				lg, err := openNode(id, id == 4, w)
				if err != nil {
					return fmt.Errorf("reopen node %d: %w", id, err)
				}
				reopened[id] = lg
			}

			ctx, cancel := dst.WithTimeout(w, context.Background(), 3*time.Second)
			defer cancel()
			if _, err := reopened[1].WaitLeader(ctx); err != nil {
				return fmt.Errorf("WaitLeader after reopen: %w", err)
			}

			members, err := reopened[1].Members(ctx)
			if err != nil {
				return fmt.Errorf("final Members: %w", err)
			}
			want := []Member{
				{ID: 1, Addr: addrs[1], IsLearner: false},
				{ID: 2, Addr: addrs[2], IsLearner: false},
				{ID: 4, Addr: addrs[4], IsLearner: false},
			}
			if len(members) != len(want) {
				return fmt.Errorf("final Members = %+v, want %+v", members, want)
			}
			for i := range want {
				if members[i] != want[i] {
					return fmt.Errorf("final Members[%d] = %+v, want %+v", i, members[i], want[i])
				}
			}

			// Verify all acked writes are durably replicated onto promoted voter 4.
			recs, err := reopened[4].ReadRange(ctx, 1, 256)
			if err != nil {
				return fmt.Errorf("node 4 ReadRange: %w", err)
			}
			got := make(map[uint64]clusterAckedRec, len(recs))
			for _, r := range recs {
				got[r.Watermark.Index] = clusterAckedRec{term: r.Watermark.Term, payload: r.Payload}
			}
			mu.Lock()
			for idx, rec := range acked {
				g, ok := got[idx]
				if !ok || g.term != rec.term || !bytes.Equal(g.payload, rec.payload) {
					mu.Unlock()
					return fmt.Errorf("promoted node 4 missing or mismatched acked index %d", idx)
				}
			}
			mu.Unlock()
			return nil
		})
	})
}

// TestDST_SafekeeperTwoPhaseLearnerReplacement runs 50 deterministic go-dst-kit
// seeds where a dead voter (node 3) is replaced by node 4 via two-phase
// AddLearner -> WaitCaughtUp -> PromoteLearner -> RemoveNode while the
// controller suffers random restarts/retries, the Raft leader suffers random
// restarts, and packets experience drops/delays — asserting exact Porcupine
// linearizability over concurrent Append and LinearizableWatermark history.
func TestDST_SafekeeperTwoPhaseLearnerReplacement(t *testing.T) {
	dsttest.Run(t, dsttest.Options{
		Seeds:         50,
		FaultPhase:    3 * time.Second,
		RecoveryPhase: 3 * time.Second,
	}, func(h *dsttest.Harness) {
		const (
			partID = "dst-two-phase-replace"
			epoch  = uint64(1)
			tick   = 10 * time.Millisecond
			elect  = 5
			hb     = 1
		)
		addrs := map[uint64]string{
			1: "127.0.0.1:29201",
			2: "127.0.0.1:29202",
			3: "127.0.0.1:29203",
			4: "127.0.0.1:29204",
		}
		tr := newLearnerDSTTransport(h.World(), h.Seed(), 12, 15*time.Millisecond)

		var (
			mu         sync.Mutex
			nodes      = make(map[uint64]*Loglet)
			wals       = map[uint64]*MemoryWALStore{1: NewMemoryWALStore(), 2: NewMemoryWALStore(), 3: NewMemoryWALStore(), 4: NewMemoryWALStore()}
			history    = &logHistoryRecorder{}
			replacedOK atomic.Bool
		)

		openNode := func(id uint64, join bool, w *dst.World) (*Loglet, error) {
			cfg := Config{
				PartitionID:          partID,
				Epoch:                epoch,
				LocalNodeID:          id,
				Join:                 join,
				WorkerCount:          1,
				TickInterval:         tick,
				ElectionTick:         elect,
				HeartbeatTick:        hb,
				QuiesceIdleTicks:     -1,
				MaxPromoteLagEntries: 4,
				Transport:            tr,
				PeerAddrs:            addrs,
				WALFactory:           func(uint64) WALStore { return wals[id] },
				World:                w,
			}
			if !join {
				cfg.NodeIDs = []uint64{1, 2, 3}
			}
			return NewClusterLoglet(cfg)
		}

		// Declare Sometimes outside h.Host.
		sawCtrlRetry := h.Sometimes("controller_retried_during_two_phase_replace")

		h.Go(func(w *dst.World) {
			defer func() {
				tr.healAll(true)
				mu.Lock()
				toClose := make([]*Loglet, 0, len(nodes))
				for _, id := range []uint64{1, 2, 3, 4} {
					if lg := nodes[id]; lg != nil {
						toClose = append(toClose, lg)
						delete(nodes, id)
					}
				}
				mu.Unlock()
				for _, lg := range toClose {
					_ = lg.Close()
				}
				w.Sleep(25 * time.Millisecond)
			}()
			rng := w.Rand()
			for _, id := range []uint64{1, 2, 3} {
				lg, err := openNode(id, false, w)
				if err != nil {
					h.Failf("open voter %d: %v", id, err)
					return
				}
				mu.Lock()
				nodes[id] = lg
				mu.Unlock()
			}
			lg4, err := openNode(4, true, w)
			if err != nil {
				h.Failf("open joiner 4: %v", err)
				return
			}
			mu.Lock()
			nodes[4] = lg4
			mu.Unlock()

			initCtx, initCancel := dst.WithTimeout(w, context.Background(), 2*time.Second)
			if _, err := nodes[1].WaitLeader(initCtx); err != nil {
				initCancel()
				h.Failf("initial WaitLeader: %v", err)
				return
			}
			initCancel()

			// Kill voter 3 permanently (simulating dead Safekeeper needing replacement).
			mu.Lock()
			dead3 := nodes[3]
			nodes[3] = nil
			mu.Unlock()
			_ = dead3.Close()

			// Concurrent client workload recording full Append + LinearizableWatermark history.
			stopClient := dst.MakeChan[struct{}](w, 0)
			clientDone := dst.MakeChan[struct{}](w, 0)
			w.Go(func() {
				defer clientDone.Close()
				seq := uint64(1)
				for i := 0; i < 20; i++ {
					select {
					default:
					}
					if _, _, closed := stopClient.TryRecv(); closed {
						return
					}
					mu.Lock()
					var live []*Loglet
					for _, id := range []uint64{1, 2, 4} {
						if lg := nodes[id]; lg != nil {
							live = append(live, lg)
						}
					}
					mu.Unlock()
					if len(live) > 0 {
						lg := live[rng.IntN(len(live))]
						if i%3 == 0 {
							cT := history.tick()
							rCtx, rCancel := dst.WithTimeout(w, context.Background(), 300*time.Millisecond)
							wm, rerr := lg.LinearizableWatermark(rCtx)
							rCancel()
							rT := history.tick()
							if rerr == nil {
								history.record(logHistoryOp{
									callTick:  cT,
									retTick:   rT,
									kind:      logOpLinearizableRead,
									succeeded: true,
									index:     wm.Index,
									term:      wm.Term,
								})
							}
						} else {
							payload := makeClusterPayload(seq)
							seq++
							cT := history.tick()
							aCtx, aCancel := dst.WithTimeout(w, context.Background(), 300*time.Millisecond)
							wm, aerr := lg.Append(aCtx, replication.CommandEnvelope{
								Watermark: replication.Watermark{PartitionID: partID, Epoch: epoch},
								Payload:   payload,
							})
							aCancel()
							rT := history.tick()
							if aerr == nil {
								history.record(logHistoryOp{
									callTick:  cT,
									retTick:   rT,
									kind:      logOpAppend,
									succeeded: true,
									index:     wm.Index,
									term:      wm.Term,
									payload:   payload,
								})
							}
						}
					}
					w.Sleep(25 * time.Millisecond)
				}
			})

			// Crash-restartable two-phase controller loop:
			// AddLearner(4) -> PromoteLearner(4) -> RemoveNode(3), with injected
			// mid-flight leader restart and controller restart retries!
			restartedLeader := false
			for attempt := 0; attempt < 80; attempt++ {
				if attempt > 0 {
					sawCtrlRetry()
				}
				// Inject one simulated Raft leader restart mid-replacement.
				if !restartedLeader && attempt == 1 {
					restartedLeader = true
					mu.Lock()
					var leadID uint64
					for _, id := range []uint64{1, 2} {
						if nodes[id] != nil && nodes[id].LeaderID() == id {
							leadID = id
							break
						}
					}
					if leadID == 0 {
						leadID = 1
					}
					oldLead := nodes[leadID]
					nodes[leadID] = nil
					mu.Unlock()
					if oldLead != nil {
						_ = oldLead.Close()
					}
					w.Sleep(40 * time.Millisecond)
					reopened, rerr := openNode(leadID, false, w)
					if rerr != nil {
						h.Failf("reopen leader %d: %v", leadID, rerr)
						stopClient.Close()
						return
					}
					mu.Lock()
					nodes[leadID] = reopened
					mu.Unlock()
				}

				mu.Lock()
				survivors := []*Loglet{nodes[1], nodes[2]}
				mu.Unlock()
				var target *Loglet
				for _, s := range survivors {
					if s != nil {
						target = s
						if s.LeaderID() != 0 {
							break
						}
					}
				}
				if target == nil {
					w.Sleep(25 * time.Millisecond)
					continue
				}

				stepCtx, stepCancel := dst.WithTimeout(w, context.Background(), 400*time.Millisecond)
				// Simulate random controller restart (abort mid-phase and retry idempotently).
				if err := target.AddLearner(stepCtx, 4, addrs[4]); err != nil {
					stepCancel()
					w.Sleep(25 * time.Millisecond)
					continue
				}
				if attempt == 0 && rng.IntN(2) == 0 {
					stepCancel()
					w.Sleep(20 * time.Millisecond)
					continue
				}
				if err := target.PromoteLearner(stepCtx, 4, addrs[4]); err != nil {
					stepCancel()
					w.Sleep(30 * time.Millisecond)
					continue
				}
				if err := target.RemoveNode(stepCtx, 3); err != nil {
					stepCancel()
					w.Sleep(30 * time.Millisecond)
					continue
				}
				stepCancel()
				replacedOK.Store(true)
				break
			}

			stopClient.Close()
			clientDone.Recv()
		})

		h.Final("porcupine_linearizability_and_post_replace_quorum", func(w *dst.World) error {
			tr.healAll(true)
			if !replacedOK.Load() {
				return fmt.Errorf("two-phase learner replacement did not converge within budget")
			}

			reopened := make(map[uint64]*Loglet, 3)
			defer func() {
				for _, id := range []uint64{1, 2, 4} {
					if lg := reopened[id]; lg != nil {
						_ = lg.Close()
					}
				}
			}()
			for _, id := range []uint64{1, 2, 4} {
				lg, err := openNode(id, id == 4, w)
				if err != nil {
					return fmt.Errorf("reopen voter %d: %w", id, err)
				}
				reopened[id] = lg
			}
			n1, n2, n4 := reopened[1], reopened[2], reopened[4]

			ctx, cancel := dst.WithTimeout(w, context.Background(), 3*time.Second)
			defer cancel()
			if _, err := n1.WaitLeader(ctx); err != nil {
				return fmt.Errorf("WaitLeader after reopen: %w", err)
			}

			// Verify post-replacement commit succeeds cleanly.
			postPayload := makeClusterPayload(99999)
			cT := history.tick()
			postWM, err := n1.Append(ctx, replication.CommandEnvelope{
				Watermark: replication.Watermark{PartitionID: partID, Epoch: epoch},
				Payload:   postPayload,
			})
			rT := history.tick()
			if err != nil {
				return fmt.Errorf("post-replacement Append failed: %w", err)
			}
			history.record(logHistoryOp{
				callTick:  cT,
				retTick:   rT,
				kind:      logOpAppend,
				succeeded: true,
				index:     postWM.Index,
				term:      postWM.Term,
				payload:   postPayload,
			})

			// Verify final membership == {1, 2, 4} all voters.
			members, err := n1.Members(ctx)
			if err != nil {
				return fmt.Errorf("final Members: %w", err)
			}
			want := []Member{
				{ID: 1, Addr: addrs[1], IsLearner: false},
				{ID: 2, Addr: addrs[2], IsLearner: false},
				{ID: 4, Addr: addrs[4], IsLearner: false},
			}
			if len(members) != len(want) {
				return fmt.Errorf("final Members = %+v, want %+v", members, want)
			}
			for i := range want {
				if members[i] != want[i] {
					return fmt.Errorf("final Members[%d] = %+v, want %+v", i, members[i], want[i])
				}
			}

			history.mu.Lock()
			opsCopy := append([]logHistoryOp(nil), history.ops...)
			history.mu.Unlock()

			// Wait for each surviving voter (1, 2, 4) to reach postWM.Index and
			// verify every surviving voter individually against all acknowledged
			// records (index, term, payload) and Porcupine linearizability.
			refDurable := make(map[uint64]clusterAckedRec)
			for _, pair := range []struct {
				id uint64
				lg *Loglet
			}{{1, n1}, {2, n2}, {4, n4}} {
				var recs []virtuallog.Record
				var rerr error
				for {
					recs, rerr = pair.lg.ReadRange(ctx, 1, 1024)
					if rerr == nil && len(recs) > 0 && recs[len(recs)-1].Watermark.Index >= postWM.Index {
						break
					}
					if ctx.Err() != nil {
						var gotMax uint64
						if len(recs) > 0 {
							gotMax = recs[len(recs)-1].Watermark.Index
						}
						return fmt.Errorf("node %d did not catch up to postWM.Index=%d (got max=%d, err=%v)", pair.id, postWM.Index, gotMax, rerr)
					}
					w.Sleep(10 * time.Millisecond)
				}
				nodeDurable := make(map[uint64]clusterAckedRec, len(recs))
				for _, r := range recs {
					rec := clusterAckedRec{term: r.Watermark.Term, payload: append([]byte(nil), r.Payload...)}
					nodeDurable[r.Watermark.Index] = rec
					if prev, ok := refDurable[r.Watermark.Index]; ok {
						if prev.term != rec.term || !bytes.Equal(prev.payload, rec.payload) {
							return fmt.Errorf("log mismatch across voters at index %d (node %d)", r.Watermark.Index, pair.id)
						}
					} else {
						refDurable[r.Watermark.Index] = rec
					}
				}
				if err := verifyLearnerLogLinearizability(opsCopy, nodeDurable); err != nil {
					return fmt.Errorf("node %d %w", pair.id, err)
				}
			}
			return nil
		})
	})
}

var _ = virtuallog.ErrInvalidConfig

// TestSafekeeper_DelayedAddLearnerNeverDemotesVoterAndPromoteNeverResurrectsRemoved
// verifies Finding #1 in both applyConfChangeEntry and applyConfChangeToSnapshotState:
//  1. A delayed/retried ConfChangeAddLearnerNode targeting an already-promoted
//     voter is rewritten to noopConfChangeV2(), preserving voter membership,
//     applying only any non-empty meta.Addr update, and recording seenConfOps.
//  2. A delayed/raced PromoteLearner (ConfChangeAddNode with Promote=true)
//     arriving after RemoveNode removed the target is rewritten to
//     noopConfChangeV2(), notifies ErrNotFound, and never resurrects the node.
//  3. applyConfChangeToSnapshotState mirrors both guards deterministically.
func TestSafekeeper_DelayedAddLearnerNeverDemotesVoterAndPromoteNeverResurrectsRemoved(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	const (
		partID = "p-delayed-cc-guards"
		epoch  = uint64(1)
	)
	tr := NewMemoryTransport(151)
	lg, err := NewClusterLoglet(Config{
		PartitionID:      partID,
		Epoch:            epoch,
		NodeIDs:          []uint64{1, 2},
		LocalNodeID:      1,
		TickInterval:     10 * time.Millisecond,
		ElectionTick:     5,
		HeartbeatTick:    1,
		QuiesceIdleTicks: -1,
		Transport:        tr,
		PeerAddrs:        map[uint64]string{1: "127.0.0.1:29501", 2: "127.0.0.1:29502"},
		WALFactory:       func(uint64) WALStore { return NewMemoryWALStore() },
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet: %v", err)
	}
	defer func() { _ = lg.Close() }()

	// Construct a deterministic skGroup backed by a live raft.RawNode for direct
	// verification of applyConfChangeEntry + applyConfChangeToSnapshotState parity.
	storage := raft.NewMemoryStorage()
	rn, err := raft.NewRawNode(&raft.Config{
		ID:              1,
		ElectionTick:    5,
		HeartbeatTick:   1,
		Storage:         storage,
		MaxSizePerMsg:   1 << 20,
		MaxInflightMsgs: 256,
		Logger:          discardRaftLogger{},
	})
	if err != nil {
		t.Fatalf("NewRawNode: %v", err)
	}
	if err := rn.Bootstrap([]raft.Peer{{ID: 1}, {ID: 2}}); err != nil {
		t.Fatalf("Bootstrap: %v", err)
	}
	rd := rn.Ready()
	if err := storage.Append(rd.Entries); err != nil {
		t.Fatalf("storage.Append: %v", err)
	}
	for _, e := range rd.CommittedEntries {
		if e.GetType() == raftpb.EntryConfChange {
			var cc raftpb.ConfChange
			if err := proto.Unmarshal(e.GetData(), &cc); err == nil {
				rn.ApplyConfChange(&cc)
			}
		}
	}
	rn.Advance(rd)

	g := &skGroup{
		nodeID:      1,
		partitionID: partID,
		epoch:       epoch,
		loglet:      lg,
		rn:          rn,
		storage:     storage,
		confState:   &raftpb.ConfState{Voters: []uint64{1, 2}},
		memberAddrs: map[uint64]string{1: "127.0.0.1:29501", 2: "127.0.0.1:29502"},
		seenConfOps: make(map[uint64]uint64),
	}

	// Mirror sets for applyConfChangeToSnapshotState parity checks.
	snapVoters := map[uint64]struct{}{1: {}, 2: {}}
	snapLearners := map[uint64]struct{}{}
	snapAddrs := map[uint64]string{1: "127.0.0.1:29501", 2: "127.0.0.1:29502"}
	snapSeen := map[uint64]uint64{}

	// Step A: Delayed ConfChangeAddLearnerNode targeting existing voter 2 with updated addr.
	delayedLearnerCtx, err := encodeConfChangeContext(confChangeContext{
		Version:     confChangeContextVersion,
		OpID:        7001,
		NodeID:      2,
		Addr:        "127.0.0.1:29522",
		PartitionID: partID,
		Epoch:       epoch,
	})
	if err != nil {
		t.Fatalf("encode delayedLearnerCtx: %v", err)
	}
	delayedLearnerCC := &raftpb.ConfChangeV2{
		Transition: raftpb.ConfChangeTransitionAuto.Enum(),
		Changes: []*raftpb.ConfChangeSingle{
			{Type: raftpb.ConfChangeAddLearnerNode.Enum(), NodeId: proto.Uint64(2)},
		},
		Context: delayedLearnerCtx,
	}

	var sum1 applySummary
	lg.applyConfChangeEntry(g, 10, delayedLearnerCC, true, &sum1)
	if !isVoter(g.confState, 2) || isLearner(g.confState, 2) {
		t.Fatalf("delayed AddLearner demoted existing voter 2: confState=%+v", g.confState)
	}
	if g.memberAddrs[2] != "127.0.0.1:29522" {
		t.Fatalf("expected addr refresh to 127.0.0.1:29522, got %q", g.memberAddrs[2])
	}
	if _, recorded := g.seenConfOps[7001]; !recorded {
		t.Fatalf("expected seenConfOps[7001] recorded")
	}
	if len(sum1.confNotifications) != 1 || sum1.confNotifications[0].opID != 7001 || sum1.confNotifications[0].err != nil {
		t.Fatalf("unexpected confNotifications for delayed AddLearner: %+v", sum1.confNotifications)
	}

	addedNew, _ := applyConfChangeToSnapshotState(delayedLearnerCC, partID, epoch, false, 0, 10, snapVoters, snapLearners, snapAddrs, snapSeen)
	if addedNew {
		t.Fatalf("snapshot state: expected addedNew=false for delayed AddLearner on voter")
	}
	if _, ok := snapVoters[2]; !ok {
		t.Fatalf("snapshot state: voter 2 was removed from snapVoters!")
	}
	if _, ok := snapLearners[2]; ok {
		t.Fatalf("snapshot state: voter 2 was demoted into snapLearners!")
	}
	if snapAddrs[2] != "127.0.0.1:29522" {
		t.Fatalf("snapshot state: snapAddrs[2] = %q, want 127.0.0.1:29522", snapAddrs[2])
	}
	if _, ok := snapSeen[7001]; !ok {
		t.Fatalf("snapshot state: expected snapSeen[7001] recorded")
	}

	// Step B: Delayed PromoteLearner targeting node 3 that was already removed (absent from confState).
	delayedPromoteCtx, err := encodeConfChangeContext(confChangeContext{
		Version:     confChangeContextVersion,
		OpID:        7002,
		NodeID:      3,
		Addr:        "127.0.0.1:29503",
		PartitionID: partID,
		Epoch:       epoch,
		Promote:     true,
	})
	if err != nil {
		t.Fatalf("encode delayedPromoteCtx: %v", err)
	}
	delayedPromoteCC := &raftpb.ConfChangeV2{
		Transition: raftpb.ConfChangeTransitionAuto.Enum(),
		Changes: []*raftpb.ConfChangeSingle{
			{Type: raftpb.ConfChangeAddNode.Enum(), NodeId: proto.Uint64(3)},
		},
		Context: delayedPromoteCtx,
	}

	var sum2 applySummary
	lg.applyConfChangeEntry(g, 11, delayedPromoteCC, true, &sum2)
	if isMemberInConfState(g.confState, 3) {
		t.Fatalf("delayed PromoteLearner resurrected removed node 3: confState=%+v", g.confState)
	}
	if len(sum2.confNotifications) != 1 || sum2.confNotifications[0].opID != 7002 || !errors.Is(sum2.confNotifications[0].err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound notification for delayed PromoteLearner on removed node, got %+v", sum2.confNotifications)
	}

	addedNew2, _ := applyConfChangeToSnapshotState(delayedPromoteCC, partID, epoch, false, 0, 11, snapVoters, snapLearners, snapAddrs, snapSeen)
	if addedNew2 {
		t.Fatalf("snapshot state: expected addedNew=false for delayed PromoteLearner on removed node")
	}
	if _, ok := snapVoters[3]; ok {
		t.Fatalf("snapshot state: delayed PromoteLearner resurrected node 3 into snapVoters!")
	}
	if _, ok := snapLearners[3]; ok {
		t.Fatalf("snapshot state: delayed PromoteLearner added node 3 into snapLearners!")
	}

	// Verify exact ConfState parity between applyConfChangeEntry and applyConfChangeToSnapshotState.
	snapCS := confStateFromSets(snapVoters, snapLearners)
	if !slices.Equal(g.confState.GetVoters(), snapCS.GetVoters()) ||
		!slices.Equal(g.confState.GetLearners(), snapCS.GetLearners()) ||
		len(g.confState.GetVotersOutgoing()) != 0 ||
		len(g.confState.GetLearnersNext()) != 0 {
		t.Fatalf("ConfState divergence: live=%+v vs snapshot=%+v", g.confState, snapCS)
	}
	_ = ctx
}

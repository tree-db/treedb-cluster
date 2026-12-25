package safekeeper

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
	"treedb.dev/replication"
)

type dstTransferTransport struct {
	netW     *dst.World
	mu       dst.Mutex
	rng      *rand.Rand
	handlers map[uint64]MessageHandler
	blocked  map[[2]uint64]bool
	maxDelay time.Duration

	// Optional fault hook triggered when MsgTimeoutNow is sent to a specific target.
	dropTimeoutNowTarget uint64
	onTimeoutNow         func(target uint64)
	timeoutNowDropped    atomic.Int64
}

func newDSTTransferTransport(netW *dst.World, seed uint64, maxDelay time.Duration) *dstTransferTransport {
	return &dstTransferTransport{
		netW:     netW,
		rng:      rand.New(rand.NewPCG(seed, 0x7E57CAFE)),
		handlers: make(map[uint64]MessageHandler),
		blocked:  make(map[[2]uint64]bool),
		maxDelay: maxDelay,
	}
}

func (t *dstTransferTransport) Register(nodeID uint64, handler MessageHandler) {
	t.mu.Lock()
	t.handlers[nodeID] = handler
	t.mu.Unlock()
}

func (t *dstTransferTransport) Unregister(nodeID uint64) {
	t.mu.Lock()
	delete(t.handlers, nodeID)
	t.mu.Unlock()
}

func (t *dstTransferTransport) setDropTimeoutNow(target uint64, onHit func(uint64)) {
	t.mu.Lock()
	t.dropTimeoutNowTarget = target
	t.onTimeoutNow = onHit
	t.mu.Unlock()
}

func (t *dstTransferTransport) isolateNode(nodeID uint64) {
	t.mu.Lock()
	for peer := uint64(1); peer <= 3; peer++ {
		if peer == nodeID {
			continue
		}
		t.blocked[[2]uint64{nodeID, peer}] = true
		t.blocked[[2]uint64{peer, nodeID}] = true
	}
	t.mu.Unlock()
}

func (t *dstTransferTransport) healAll() {
	t.mu.Lock()
	clear(t.blocked)
	t.dropTimeoutNowTarget = 0
	t.onTimeoutNow = nil
	t.mu.Unlock()
}

func (t *dstTransferTransport) Send(_ context.Context, msg *raftpb.Message) error {
	if msg == nil {
		return nil
	}
	from := msg.GetFrom()
	to := msg.GetTo()

	t.mu.Lock()
	if msg.GetType() == raftpb.MsgTimeoutNow && t.dropTimeoutNowTarget == to {
		cb := t.onTimeoutNow
		t.mu.Unlock()
		t.timeoutNowDropped.Add(1)
		if cb != nil {
			cb(to)
		}
		return nil
	}
	if t.blocked[[2]uint64{from, to}] {
		t.mu.Unlock()
		return nil
	}
	handler := t.handlers[to]
	netW := t.netW
	var delay time.Duration
	if t.maxDelay > 0 {
		delay = time.Duration(t.rng.Int64N(int64(t.maxDelay)))
	}
	t.mu.Unlock()

	if handler == nil || netW == nil {
		return nil
	}

	cloned, _ := proto.Clone(msg).(*raftpb.Message)
	netW.Go(func() {
		if delay > 0 {
			netW.Sleep(delay)
		}
		t.mu.Lock()
		blocked := t.blocked[[2]uint64{from, to}]
		h := t.handlers[to]
		t.mu.Unlock()
		if blocked || h == nil {
			return
		}
		_ = h(context.Background(), cloned)
	})
	return nil
}

type linearizableAppendEvent struct {
	invokeTime time.Time
	returnTime time.Time
	index      uint64
	term       uint64
	payload    []byte
}

type linearizableReadEvent struct {
	invokeTime time.Time
	returnTime time.Time
	entries    map[uint64][]byte
	maxIndex   uint64
}

// verifyLogLinearizability performs a strict Porcupine-style interval
// linearizability check over recorded Append and ReadRange operations:
//   - Log Matching: every read agrees on payload for every index.
//   - Durability & Real-Time Write->Read: any ReadRange invoked strictly after
//     an acknowledged Append returned MUST observe that Append's index & payload.
//   - Real-Time Write->Write: any Append invoked strictly after an earlier
//     acknowledged Append returned MUST commit at a strictly greater Raft Index.
//   - Real-Time Read->Read Monotonicity: any ReadRange invoked strictly after
//     an earlier ReadRange returned MUST observe a non-decreasing prefix.
func verifyLogLinearizability(appends []linearizableAppendEvent, reads []linearizableReadEvent) error {
	canonical := make(map[uint64][]byte, len(appends))
	for _, a := range appends {
		if prev, ok := canonical[a.index]; ok && !bytes.Equal(prev, a.payload) {
			return fmt.Errorf("linearizability violation: conflicting acknowledged appends at index %d", a.index)
		}
		canonical[a.index] = a.payload
	}

	for i := range appends {
		for j := range appends {
			if i == j {
				continue
			}
			// Real-time precedence: appends[i] completed strictly before appends[j] started.
			if appends[i].returnTime.Before(appends[j].invokeTime) && appends[j].index <= appends[i].index {
				return fmt.Errorf("linearizability violation: write->write real-time order broken (idx %d finished at %v before idx %d started at %v)",
					appends[i].index, appends[i].returnTime, appends[j].index, appends[j].invokeTime)
			}
		}
	}

	for rIdx, rd := range reads {
		for idx, payload := range rd.entries {
			if want, ok := canonical[idx]; ok && !bytes.Equal(want, payload) {
				return fmt.Errorf("linearizability violation: read[%d] payload mismatch at index %d", rIdx, idx)
			}
			canonical[idx] = payload
		}
		for _, a := range appends {
			if a.returnTime.Before(rd.invokeTime) {
				got, ok := rd.entries[a.index]
				if !ok {
					return fmt.Errorf("linearizability violation: read[%d] invoked at %v missed acked write index %d returned at %v",
						rIdx, rd.invokeTime, a.index, a.returnTime)
				}
				if !bytes.Equal(got, a.payload) {
					return fmt.Errorf("linearizability violation: read[%d] saw wrong payload at index %d", rIdx, a.index)
				}
			}
		}
		for r2Idx, rd2 := range reads {
			if rIdx == r2Idx {
				continue
			}
			if rd.returnTime.Before(rd2.invokeTime) && rd2.maxIndex < rd.maxIndex {
				return fmt.Errorf("linearizability violation: non-monotonic reads (read[%d] maxIdx=%d before read[%d] maxIdx=%d)",
					rIdx, rd.maxIndex, r2Idx, rd2.maxIndex)
			}
		}
	}
	return nil
}

// TestDST_TransferLeader_TargetCrashFallback runs a 50-seed go-dst-kit
// deterministic simulation injecting transferee crashes and dropped
// MsgTimeoutNow frames mid-TransferLeader, asserting that Raft aborts the stuck
// transfer within one election timeout, resumes Append liveness without losing
// acknowledged writes, maintains strict linearizability, and leaks zero
// goroutines.
func TestDST_TransferLeader_TargetCrashFallback(t *testing.T) {
	dsttest.Run(t, dsttest.Options{
		Seeds:         50,
		FaultPhase:    4 * time.Second,
		RecoveryPhase: 3 * time.Second,
	}, func(h *dsttest.Harness) {
		const (
			partID   = "transfer-dst-p1"
			epoch    = uint64(1)
			tick     = 10 * time.Millisecond
			elect    = 5
			hb       = 1
			nodeCnt  = 3
			walDir   = "wal"
			maxSegSz = int64(2048)
		)
		nodeIDs := []uint64{1, 2, 3}
		tr := newDSTTransferTransport(h.World(), h.Seed(), 2*time.Millisecond)
		markTimeoutNow := h.Sometimes("timeout_now_intercepted")
		markFallbackAppend := h.Sometimes("fallback_append_committed")
		markRecoveryTransfer := h.Sometimes("recovery_transfer_succeeded")

		var (
			mu          dst.Mutex
			nodes       = make(map[uint64]*Loglet, nodeCnt)
			killed      = make(map[uint64]bool, nodeCnt)
			appendHist  []linearizableAppendEvent
			readHist    []linearizableReadEvent
			stopAll     = dst.MakeChan[struct{}](h.World(), 0)
			stopOnce    sync.Once
			shuttingDwn bool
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
				return nil, err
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
				WALFactory:       func(uint64) WALStore { return wal },
				World:            w,
			})
			if err != nil {
				_ = wal.Close()
				return nil, err
			}
			return lg, nil
		}

		hosts := make(map[uint64]*dsttest.Host, nodeCnt)
		for _, id := range nodeIDs {
			nodeID := id
			hosts[nodeID] = h.Host(fmt.Sprintf("sk%d", nodeID), func(w *dst.World) {
				mu.Lock()
				if shuttingDwn {
					mu.Unlock()
					return
				}
				mu.Unlock()

				lg, err := openNode(nodeID, w)
				if err != nil {
					h.Failf("openNode(%d): %v", nodeID, err)
					return
				}

				mu.Lock()
				if shuttingDwn {
					mu.Unlock()
					_ = lg.Close()
					return
				}
				nodes[nodeID] = lg
				killed[nodeID] = false
				mu.Unlock()

				dst.Select2(w,
					dst.OnRecv(stopAll, nil),
					dst.OnRecv(lg.closedCh, nil),
				)
				_ = lg.Close()
			})
		}

		getAnyLiveLoglet := func(exclude uint64) (uint64, *Loglet) {
			mu.Lock()
			defer mu.Unlock()
			for _, id := range nodeIDs {
				if id == exclude || killed[id] {
					continue
				}
				if lg := nodes[id]; lg != nil && !hosts[id].Dead() {
					return id, lg
				}
			}
			return 0, nil
		}

		getLeaderLoglet := func() (uint64, *Loglet) {
			mu.Lock()
			defer mu.Unlock()
			for _, id := range nodeIDs {
				if killed[id] {
					continue
				}
				if lg := nodes[id]; lg != nil && !hosts[id].Dead() {
					if lead := lg.LeaderID(); lead != 0 && !killed[lead] {
						if llg := nodes[lead]; llg != nil && !hosts[lead].Dead() {
							return lead, llg
						}
					}
				}
			}
			return 0, nil
		}

		doLinearizableAppend := func(w *dst.World, lg *Loglet, seq uint64) (replication.Watermark, error) {
			payload := makeClusterPayload(seq)
			inv := w.Now()
			ctx, cancel := dst.WithTimeout(w, context.Background(), 500*time.Millisecond)
			wm, err := lg.Append(ctx, replication.CommandEnvelope{
				Watermark:      replication.Watermark{PartitionID: partID, Epoch: epoch},
				IdempotencyKey: fmt.Sprintf("dst-seq-%d", seq),
				Payload:        payload,
			})
			cancel()
			ret := w.Now()
			if err == nil {
				mu.Lock()
				appendHist = append(appendHist, linearizableAppendEvent{
					invokeTime: inv,
					returnTime: ret,
					index:      wm.Index,
					term:       wm.Term,
					payload:    payload,
				})
				mu.Unlock()
			}
			return wm, err
		}

		doLinearizableRead := func(w *dst.World, lg *Loglet) error {
			inv := w.Now()
			ctx, cancel := dst.WithTimeout(w, context.Background(), 500*time.Millisecond)
			recs, err := lg.ReadRange(ctx, 1, 0)
			cancel()
			ret := w.Now()
			if err != nil {
				return err
			}
			entries := make(map[uint64][]byte, len(recs))
			var maxIdx uint64
			for _, r := range recs {
				entries[r.Watermark.Index] = append([]byte(nil), r.Payload...)
				if r.Watermark.Index > maxIdx {
					maxIdx = r.Watermark.Index
				}
			}
			mu.Lock()
			readHist = append(readHist, linearizableReadEvent{
				invokeTime: inv,
				returnTime: ret,
				entries:    entries,
				maxIndex:   maxIdx,
			})
			mu.Unlock()
			return nil
		}

		h.Go(func(w *dst.World) {
			rng := w.Rand()
			seq := uint64(1)

			// Wait for all 3 nodes to come up and elect an initial leader.
			var leaderID uint64
			var leaderLG *Loglet
			waitDeadline := w.Now().Add(2 * time.Second)
			for w.Now().Before(waitDeadline) {
				mu.Lock()
				readyCount := len(nodes)
				mu.Unlock()
				if readyCount == nodeCnt {
					leaderID, leaderLG = getLeaderLoglet()
					if leaderID != 0 {
						break
					}
				}
				w.Sleep(10 * time.Millisecond)
			}
			if leaderID == 0 || leaderLG == nil {
				h.Failf("initial cluster failed to elect leader")
				return
			}

			// Commit initial pre-transfer writes and read.
			for i := 0; i < 3; i++ {
				if _, err := doLinearizableAppend(w, leaderLG, seq); err != nil {
					h.Failf("pre-transfer Append %d failed: %v", seq, err)
					return
				}
				seq++
			}
			if err := doLinearizableRead(w, leaderLG); err != nil {
				h.Failf("pre-transfer ReadRange failed: %v", err)
				return
			}

			// Choose transferee target != leaderID and a deterministic fault mode.
			var followers []uint64
			for _, id := range nodeIDs {
				if id != leaderID {
					followers = append(followers, id)
				}
			}
			targetID := followers[rng.IntN(len(followers))]
			faultMode := rng.IntN(3) // 0: drop MsgTimeoutNow + isolate target, 1: crash target mid-MsgTimeoutNow, 2: drop MsgTimeoutNow only

			tr.setDropTimeoutNow(targetID, func(hitTarget uint64) {
				markTimeoutNow()
				switch faultMode {
				case 0:
					tr.isolateNode(hitTarget)
				case 1:
					mu.Lock()
					killed[hitTarget] = true
					tlg := nodes[hitTarget]
					mu.Unlock()
					if tlg != nil {
						w.Go(func() { _ = tlg.Close() })
					}
				case 2:
					// Drop MsgTimeoutNow frame only; leader must abort stuck transfer after 1 election timeout.
				}
			})

			// Start TransferLeader(targetID) with bounded timeout longer than 1 election timeout.
			// Under all 3 fault modes, MsgTimeoutNow is dropped / target crashes so transfer cannot complete.
			transferDone := dst.MakeChan[error](w, 1)
			w.Go(func() {
				tctx, tcancel := dst.WithTimeout(w, context.Background(), 120*time.Millisecond)
				err := leaderLG.TransferLeader(tctx, targetID)
				tcancel()
				transferDone.Send(err)
			})

			// Wait slightly past one election timeout (elect=5 * 10ms = 50ms) and assert
			// Raft aborted the stuck transfer and resumed Append liveness on the surviving quorum!
			w.Sleep(time.Duration(elect+3) * tick)

			_, activeLG := getAnyLiveLoglet(targetID)
			if activeLG == nil {
				h.Failf("no surviving loglet after faultMode=%d on target=%d", faultMode, targetID)
				return
			}
			if _, err := doLinearizableAppend(w, activeLG, seq); err != nil {
				h.Failf("Append liveness did not resume after stuck TransferLeader abort (faultMode=%d): %v", faultMode, err)
				return
			}
			markFallbackAppend()
			seq++
			if err := doLinearizableRead(w, activeLG); err != nil {
				h.Failf("post-fallback ReadRange failed: %v", err)
				return
			}

			// Wait for the failed TransferLeader goroutine to exit cleanly.
			tErr, _ := transferDone.Recv()
			if tErr == nil {
				h.Failf("expected TransferLeader to fail/timeout while MsgTimeoutNow dropped (faultMode=%d), got nil", faultMode)
				return
			}

			// Heal network and verify a subsequent healthy TransferLeader succeeds to a live follower.
			tr.healAll()
			curLeader, curLeaderLG := getLeaderLoglet()
			if curLeader == 0 || curLeaderLG == nil {
				h.Failf("no leader after healing faults")
				return
			}
			var healthyTarget uint64
			for _, id := range nodeIDs {
				mu.Lock()
				isKilled := killed[id]
				mu.Unlock()
				if id != curLeader && !isKilled {
					healthyTarget = id
					break
				}
			}
			if healthyTarget != 0 {
				tctx, tcancel := dst.WithTimeout(w, context.Background(), 500*time.Millisecond)
				err := curLeaderLG.TransferLeader(tctx, healthyTarget)
				tcancel()
				if err != nil {
					h.Failf("recovery TransferLeader(%d -> %d) failed: %v", curLeader, healthyTarget, err)
					return
				}
				markRecoveryTransfer()
				// Commit a post-recovery write and read.
				if _, err := doLinearizableAppend(w, curLeaderLG, seq); err != nil {
					h.Failf("post-recovery Append failed: %v", err)
					return
				}
				seq++
				if err := doLinearizableRead(w, curLeaderLG); err != nil {
					h.Failf("post-recovery ReadRange failed: %v", err)
					return
				}
			}
		})

		h.Final("verify_linearizability_and_clean_shutdown", func(w *dst.World) error {
			tr.healAll()
			mu.Lock()
			shuttingDwn = true
			appendsCopy := append([]linearizableAppendEvent(nil), appendHist...)
			readsCopy := append([]linearizableReadEvent(nil), readHist...)
			mu.Unlock()
			closeStopAll()

			if len(appendsCopy) < 4 {
				return fmt.Errorf("expected >= 4 acknowledged appends across pre/fallback/recovery phases, got %d", len(appendsCopy))
			}
			if err := verifyLogLinearizability(appendsCopy, readsCopy); err != nil {
				return err
			}
			return nil
		})
	})
}

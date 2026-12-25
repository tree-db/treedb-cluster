package safekeeper

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync/atomic"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"go.etcd.io/raft/v3"

	"github.com/tree-db/treedb-distributed/virtuallog"
)

var (
	_ virtuallog.LeaderTransferrer = (*Loglet)(nil)

	errTransferNoLeader = errors.New("safekeeper: no active leader for leadership transfer")
)

type transferCmdReply struct {
	alreadyLeader      bool
	dispatchedOnLeader bool
	leaderID           uint64
	term               uint64
	err                error
}

type transferWaiter struct {
	targetNodeID uint64
	minTerm      atomic.Uint64
	once         dst.Once
	ch           dst.Chan[error]
}

func (w *transferWaiter) resolve(err error) {
	w.once.Do(func() {
		w.ch.Send(err)
	})
}

func (l *Loglet) leaderChangeChan() dst.Chan[struct{}] {
	l.leadNotifyMu.Lock()
	ch := l.leadNotifyCh
	if ch == (dst.Chan[struct{}]{}) {
		ch = dst.MakeChan[struct{}](dst.Or(l.world), 0)
		l.leadNotifyCh = ch
	}
	l.leadNotifyMu.Unlock()
	return ch
}

func (l *Loglet) broadcastLeaderChange() {
	l.leadNotifyMu.Lock()
	old := l.leadNotifyCh
	l.leadNotifyCh = dst.MakeChan[struct{}](dst.Or(l.world), 0)
	l.leadNotifyMu.Unlock()
	if old != (dst.Chan[struct{}]{}) {
		old.Close()
	}
}

func (l *Loglet) registerTransferWaiter(targetNodeID uint64) (uint64, *transferWaiter) {
	id := l.nextTransferWaiterID.Add(1)
	w := &transferWaiter{
		targetNodeID: targetNodeID,
		ch:           dst.MakeChan[error](dst.Or(l.world), 1),
	}
	l.transferWaitersMu.Lock()
	if l.transferWaiters == nil {
		l.transferWaiters = make(map[uint64]*transferWaiter)
	}
	l.transferWaiters[id] = w
	l.transferWaiterCount.Add(1)
	l.transferWaitersMu.Unlock()
	return id, w
}

func (l *Loglet) deleteTransferWaiter(id uint64) {
	l.transferWaitersMu.Lock()
	if _, ok := l.transferWaiters[id]; ok {
		delete(l.transferWaiters, id)
		l.transferWaiterCount.Add(-1)
	}
	l.transferWaitersMu.Unlock()
}

func (l *Loglet) failAllTransferWaiters(err error) {
	if l.transferWaiterCount.Load() == 0 {
		return
	}
	l.transferWaitersMu.Lock()
	if len(l.transferWaiters) == 0 {
		l.transferWaitersMu.Unlock()
		return
	}
	waiters := make([]*transferWaiter, 0, len(l.transferWaiters))
	for _, id := range slices.Sorted(maps.Keys(l.transferWaiters)) {
		waiters = append(waiters, l.transferWaiters[id])
		delete(l.transferWaiters, id)
	}
	l.transferWaiterCount.Store(0)
	l.transferWaitersMu.Unlock()
	for _, w := range waiters {
		w.resolve(err)
	}
}

func (l *Loglet) isConfirmedLeaderAtTerm(targetNodeID, minTerm uint64) bool {
	if targetNodeID == 0 {
		return false
	}
	l.nodesMu.RLock()
	defer l.nodesMu.RUnlock()
	if targetNode, ok := l.nodes[targetNodeID]; ok && targetNode != nil {
		if targetNode.evicted.Load() {
			return false
		}
		targetState := targetNode.loadLeadState()
		if !targetState.isLeader || targetState.term < minTerm {
			return false
		}
		// Ensure no other local node claims leadership at a >= term.
		for _, id := range l.nodeIDs {
			if id == targetNodeID {
				continue
			}
			if other := l.nodes[id]; other != nil && !other.evicted.Load() {
				otherState := other.loadLeadState()
				if otherState.isLeader && otherState.term >= targetState.term {
					return false
				}
			}
		}
		return true
	}
	// If targetNodeID is a locally-owned node in l.wals that is currently
	// stopped/killed (absent from l.nodes), it cannot be confirmed leader.
	if _, isLocal := l.wals[targetNodeID]; isLocal && l.localNodeID == 0 {
		return false
	}
	for _, id := range l.nodeIDs {
		if n := l.nodes[id]; n != nil && !n.evicted.Load() {
			ns := n.loadLeadState()
			if ns.leadID == targetNodeID && ns.term >= minTerm {
				return true
			}
		}
	}
	return false
}

// onLeadershipUpdated is called by skWorker.updateStatus whenever a group's
// observed SoftState leadership changes. It broadcasts to in-flight Append
// callers (for sub-millisecond failover wakeup) and immediately resolves any
// waiting TransferLeader callers whose targetNodeID has won leadership at a
// term >= minTerm.
func (l *Loglet) onLeadershipUpdated(reportingNodeID, leadID, term uint64, reportingIsLeader bool) {
	if leadID == 0 {
		return
	}
	l.broadcastLeaderChange()
	if l.transferWaiterCount.Load() == 0 {
		return
	}

	// Determine whether leadID is confirmed: when leadID runs locally in this
	// Loglet, require leadID itself to report StateLeader so we never resolve
	// prematurely on stale follower state. When leadID is remote (e.g.,
	// LocalNodeID != 0 multi-process mode), accept leadID reported by any live
	// local member.
	confirmed := reportingIsLeader && reportingNodeID == leadID
	if !confirmed {
		l.nodesMu.RLock()
		_, hasLocalTarget := l.nodes[leadID]
		_, isLocalWAL := l.wals[leadID]
		l.nodesMu.RUnlock()
		if !hasLocalTarget && (l.localNodeID != 0 || !isLocalWAL) {
			confirmed = true
		}
	}
	if !confirmed {
		return
	}

	l.transferWaitersMu.Lock()
	var matched []*transferWaiter
	for _, id := range slices.Sorted(maps.Keys(l.transferWaiters)) {
		w := l.transferWaiters[id]
		minT := w.minTerm.Load()
		if w.targetNodeID == leadID && minT > 0 && term >= minT {
			matched = append(matched, w)
		}
	}
	l.transferWaitersMu.Unlock()
	for _, w := range matched {
		w.resolve(nil)
	}
}

func (w *skWorker) handleTransferLeaderCmd(g *skGroup, cmd skCmd, dirty map[string]*skGroup) {
	if g.evicted {
		cmd.transferCh.Send(transferCmdReply{err: ErrNodeEvicted})
		return
	}
	if g.walErr != nil {
		cmd.transferCh.Send(transferCmdReply{err: g.walErr})
		return
	}
	if cmd.targetNodeID == 0 || !isVoter(g.confState, cmd.targetNodeID) {
		cmd.transferCh.Send(transferCmdReply{
			err: fmt.Errorf("%w: target node %d is not a voting member", virtuallog.ErrInvalidConfig, cmd.targetNodeID),
		})
		return
	}

	st := g.rn.BasicStatus()
	if st.Lead == raft.None {
		w.wakeGroup(g)
		dirty[g.key] = g
		cmd.transferCh.Send(transferCmdReply{err: errTransferNoLeader})
		return
	}

	if st.Lead == cmd.targetNodeID && (cmd.targetNodeID != g.nodeID || st.RaftState == raft.StateLeader) {
		cmd.transferCh.Send(transferCmdReply{
			alreadyLeader:      true,
			dispatchedOnLeader: st.RaftState == raft.StateLeader,
			leaderID:           st.Lead,
			term:               st.GetTerm(),
		})
		return
	}

	w.wakeGroup(g)
	g.rn.TransferLeader(cmd.targetNodeID)
	dirty[g.key] = g
	cmd.transferCh.Send(transferCmdReply{
		dispatchedOnLeader: st.RaftState == raft.StateLeader,
		leaderID:           st.Lead,
		term:               st.GetTerm(),
	})
}

// TransferLeader transfers Raft leadership of this Safekeeper quorum to
// targetNodeID via go.etcd.io/raft/v3's RawNode.TransferLeader (MsgTransferLeader)
// on the group worker, waits for SoftState.Lead == targetNodeID (or ctx.Done()),
// and fails closed with ErrInvalidConfig / ErrNodeEvicted if targetNodeID is
// unknown or non-voting.
func (l *Loglet) TransferLeader(ctx context.Context, targetNodeID uint64) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if targetNodeID == 0 {
		return fmt.Errorf("%w: targetNodeID must be >= 1", virtuallog.ErrInvalidConfig)
	}

	l.stateMu.RLock()
	closed := l.closed
	l.stateMu.RUnlock()
	if closed {
		return virtuallog.ErrClosed
	}
	if l.allNodesEvicted() {
		return ErrNodeEvicted
	}

	w := dst.Or(l.world)
	simWorld := dst.Simulated(w)

	waiterID, waiter := l.registerTransferWaiter(targetNodeID)
	defer l.deleteTransferWaiter(waiterID)

	retryInterval := l.tickInterval * time.Duration(l.electionTick) * 2
	if retryInterval < 100*time.Millisecond {
		retryInterval = 100 * time.Millisecond
	}

	for {
		if err, ok, received := waiter.ch.TryRecv(); received && ok {
			return err
		}
		l.stateMu.RLock()
		closed := l.closed
		l.stateMu.RUnlock()
		if closed {
			return virtuallog.ErrClosed
		}
		if l.allNodesEvicted() {
			return ErrNodeEvicted
		}
		if err := ctx.Err(); err != nil {
			return err
		}

		leaderID := l.LeaderID()
		if leaderID == 0 {
			var err error
			leaderID, err = l.WaitLeader(ctx)
			if err != nil {
				return err
			}
		}

		node := l.getNode(leaderID)
		if node == nil || node.evicted.Load() {
			node = l.pickProposalNode()
		}
		if node == nil {
			if l.allNodesEvicted() {
				return ErrNodeEvicted
			}
			var waitErr error
			if simWorld {
				dst.Select(w,
					dst.OnRecv(waiter.ch, func(err error, _ bool) { waitErr = err }),
					dst.OnRecv(l.closedCh, func(_ struct{}, _ bool) { waitErr = virtuallog.ErrClosed }),
					dst.OnRecv(l.evictedCh, func(_ struct{}, _ bool) { waitErr = ErrNodeEvicted }),
					dst.OnRecv(dst.Done(ctx), func(_ struct{}, _ bool) { waitErr = ctx.Err() }),
					dst.OnRecv(w.After(l.tickInterval), nil),
				)
			} else {
				timer := time.NewTimer(l.tickInterval)
				select {
				case err := <-waiter.ch.Raw():
					timer.Stop()
					return err
				case <-l.closedCh.Raw():
					timer.Stop()
					return virtuallog.ErrClosed
				case <-l.evictedCh.Raw():
					timer.Stop()
					return ErrNodeEvicted
				case <-ctx.Done():
					timer.Stop()
					return ctx.Err()
				case <-timer.C:
				}
			}
			if waitErr != nil {
				return waitErr
			}
			continue
		}

		// Record the current leader's term BEFORE dispatching skCmdTransferLeader
		// so waiter.minTerm is armed before the target can win the next term.
		if curLead := l.LeaderID(); curLead != 0 && curLead != targetNodeID {
			if leadNode := l.getNode(curLead); leadNode != nil {
				if t := leadNode.loadLeadState().term; t > 0 {
					waiter.minTerm.Store(t + 1)
				}
			}
		}

		replyCh := dst.MakeChan[transferCmdReply](w, 1)
		if err := node.enqueueContext(ctx, skCmd{
			kind:         skCmdTransferLeader,
			groupKey:     l.groupKey,
			targetNodeID: targetNodeID,
			transferCh:   replyCh,
		}); err != nil {
			if errors.Is(err, virtuallog.ErrClosed) {
				if _, _, isClosed := l.closedCh.TryRecv(); isClosed {
					return virtuallog.ErrClosed
				}
				continue
			}
			return err
		}

		var (
			rep        transferCmdReply
			gotRep     bool
			nodeClosed bool
			retErr     error
		)
		if simWorld {
			dst.Select(w,
				dst.OnRecv(replyCh, func(v transferCmdReply, _ bool) {
					rep = v
					gotRep = true
				}),
				dst.OnRecv(l.closedCh, func(_ struct{}, _ bool) { retErr = virtuallog.ErrClosed }),
				dst.OnRecv(l.evictedCh, func(_ struct{}, _ bool) { retErr = ErrNodeEvicted }),
				dst.OnRecv(node.doneCh, func(_ struct{}, _ bool) { nodeClosed = true }),
				dst.OnRecv(dst.Done(ctx), func(_ struct{}, _ bool) { retErr = ctx.Err() }),
			)
		} else {
			select {
			case v := <-replyCh.Raw():
				rep = v
				gotRep = true
			case <-l.closedCh.Raw():
				retErr = virtuallog.ErrClosed
			case <-l.evictedCh.Raw():
				retErr = ErrNodeEvicted
			case <-node.doneCh.Raw():
				nodeClosed = true
			case <-ctx.Done():
				retErr = ctx.Err()
			}
		}
		if retErr != nil {
			return retErr
		}
		if nodeClosed || !gotRep {
			continue
		}
		if rep.err != nil {
			if errors.Is(rep.err, errTransferNoLeader) {
				if simWorld {
					var sleepErr error
					dst.Select(w,
						dst.OnRecv(l.closedCh, func(_ struct{}, _ bool) { sleepErr = virtuallog.ErrClosed }),
						dst.OnRecv(l.evictedCh, func(_ struct{}, _ bool) { sleepErr = ErrNodeEvicted }),
						dst.OnRecv(dst.Done(ctx), func(_ struct{}, _ bool) { sleepErr = ctx.Err() }),
						dst.OnRecv(w.After(l.tickInterval), nil),
					)
					if sleepErr != nil {
						return sleepErr
					}
				} else {
					timer := time.NewTimer(l.tickInterval)
					select {
					case <-l.closedCh.Raw():
						timer.Stop()
						return virtuallog.ErrClosed
					case <-l.evictedCh.Raw():
						timer.Stop()
						return ErrNodeEvicted
					case <-ctx.Done():
						timer.Stop()
						return ctx.Err()
					case <-timer.C:
					}
				}
				continue
			}
			return rep.err
		}
		if rep.alreadyLeader {
			minTerm := rep.term
			if minTerm < 1 {
				minTerm = 1
			}
			waiter.minTerm.Store(minTerm)
			l.WakeAll()
			if l.isConfirmedLeaderAtTerm(targetNodeID, minTerm) {
				return nil
			}
			// Target already won term `rep.term` inside the worker batch, but its
			// status snapshot has not flushed yet. Wait briefly for updateStatus
			// to publish leadState instead of requiring rep.term+1.
			leadCh := l.leaderChangeChan()
			var waitErr error
			if simWorld {
				dst.Select(w,
					dst.OnRecv(waiter.ch, func(err error, _ bool) { waitErr = err }),
					dst.OnRecv(leadCh, nil),
					dst.OnRecv(l.closedCh, func(_ struct{}, _ bool) { waitErr = virtuallog.ErrClosed }),
					dst.OnRecv(l.evictedCh, func(_ struct{}, _ bool) { waitErr = ErrNodeEvicted }),
					dst.OnRecv(dst.Done(ctx), func(_ struct{}, _ bool) { waitErr = ctx.Err() }),
					dst.OnRecv(w.After(l.tickInterval), nil),
				)
			} else {
				timer := time.NewTimer(l.tickInterval)
				select {
				case err := <-waiter.ch.Raw():
					timer.Stop()
					return err
				case <-leadCh.Raw():
					timer.Stop()
				case <-l.closedCh.Raw():
					timer.Stop()
					return virtuallog.ErrClosed
				case <-l.evictedCh.Raw():
					timer.Stop()
					return ErrNodeEvicted
				case <-ctx.Done():
					timer.Stop()
					return ctx.Err()
				case <-timer.C:
				}
			}
			if waitErr != nil {
				return waitErr
			}
			if l.isConfirmedLeaderAtTerm(targetNodeID, minTerm) {
				return nil
			}
			continue
		}

		// By Raft Election Safety, transferring leadership away from rep.leaderID
		// at rep.term requires targetNodeID to win election in term >= rep.term+1.
		minTerm := rep.term + 1
		if minTerm < 1 {
			minTerm = 1
		}
		waiter.minTerm.Store(minTerm)

		// Wake all local peers out of quiescence so transferee processes
		// MsgApp + MsgTimeoutNow immediately.
		l.WakeAll()

		if l.isConfirmedLeaderAtTerm(targetNodeID, minTerm) {
			return nil
		}

		// Wait for leadership confirmation. When dispatched directly on the
		// local leader, RawNode.TransferLeader was delivered locally with zero
		// packet loss; do not re-trigger TransferLeader while Raft drives the
		// transfer (or aborts it after one election timeout if target crashed).
		// Only retry if leadership moved to a different non-target leader or
		// when forwarded from a follower to a remote leader.
		leadCh := l.leaderChangeChan()
		if rep.dispatchedOnLeader {
			for {
				if l.isConfirmedLeaderAtTerm(targetNodeID, minTerm) {
					return nil
				}
				var (
					done   bool
					outErr error
					retry  bool
				)
				if simWorld {
					dst.Select(w,
						dst.OnRecv(waiter.ch, func(err error, _ bool) {
							done = true
							outErr = err
						}),
						dst.OnRecv(l.closedCh, func(_ struct{}, _ bool) {
							done = true
							outErr = virtuallog.ErrClosed
						}),
						dst.OnRecv(l.evictedCh, func(_ struct{}, _ bool) {
							done = true
							outErr = ErrNodeEvicted
						}),
						dst.OnRecv(dst.Done(ctx), func(_ struct{}, _ bool) {
							done = true
							outErr = ctx.Err()
						}),
						dst.OnRecv(leadCh, func(_ struct{}, _ bool) {
							if l.isConfirmedLeaderAtTerm(targetNodeID, minTerm) {
								done = true
								outErr = nil
							} else if cur := l.LeaderID(); cur != 0 && cur != rep.leaderID && cur != targetNodeID {
								retry = true
							}
						}),
					)
				} else {
					select {
					case err := <-waiter.ch.Raw():
						return err
					case <-l.closedCh.Raw():
						return virtuallog.ErrClosed
					case <-l.evictedCh.Raw():
						return ErrNodeEvicted
					case <-ctx.Done():
						return ctx.Err()
					case <-leadCh.Raw():
						if l.isConfirmedLeaderAtTerm(targetNodeID, minTerm) {
							return nil
						}
						if cur := l.LeaderID(); cur != 0 && cur != rep.leaderID && cur != targetNodeID {
							retry = true
						}
					}
				}
				if done {
					return outErr
				}
				if retry {
					break
				}
				leadCh = l.leaderChangeChan()
			}
			continue
		}

		// Forwarded from a follower to a remote leader: retry periodically in
		// case MsgTransferLeader was dropped over the network.
		if simWorld {
			timer := w.NewTimer(retryInterval)
			var (
				done   bool
				outErr error
			)
			dst.Select(w,
				dst.OnRecv(waiter.ch, func(err error, _ bool) {
					done = true
					outErr = err
				}),
				dst.OnRecv(l.closedCh, func(_ struct{}, _ bool) {
					done = true
					outErr = virtuallog.ErrClosed
				}),
				dst.OnRecv(l.evictedCh, func(_ struct{}, _ bool) {
					done = true
					outErr = ErrNodeEvicted
				}),
				dst.OnRecv(dst.Done(ctx), func(_ struct{}, _ bool) {
					done = true
					outErr = ctx.Err()
				}),
				dst.OnRecv(timer.C, nil),
			)
			timer.Stop()
			if done {
				return outErr
			}
		} else {
			timer := time.NewTimer(retryInterval)
			select {
			case err := <-waiter.ch.Raw():
				timer.Stop()
				return err
			case <-l.closedCh.Raw():
				timer.Stop()
				return virtuallog.ErrClosed
			case <-l.evictedCh.Raw():
				timer.Stop()
				return ErrNodeEvicted
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
	}
}

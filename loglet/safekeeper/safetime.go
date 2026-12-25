package safekeeper

import (
	"encoding/binary"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"github.com/tree-db/treedb-distributed/virtuallog"
)

const (
	// DefaultSafeTimeCloseWindow is the default lag behind the leader's wall
	// clock at which Closed Timestamps (SafeTime) are closed when quorum
	// heartbeat leases are healthy.
	DefaultSafeTimeCloseWindow = 200 * time.Millisecond

	safeTimeCtxMagic = "TDST"
	// magic(4) + closedTS(8) + requiredApplyIdx(8) + term(8) + probeSentNs(8)
	safeTimeCtxBytes = 4 + 8 + 8 + 8 + 8
)

var _ virtuallog.SafeTimeProvider = (*Loglet)(nil)

func encodeSafeTimeContext(closedTS int64, reqIndex, term uint64, probeSentNs int64) []byte {
	buf := make([]byte, safeTimeCtxBytes)
	copy(buf[0:4], safeTimeCtxMagic)
	binary.BigEndian.PutUint64(buf[4:12], uint64(closedTS))
	binary.BigEndian.PutUint64(buf[12:20], reqIndex)
	binary.BigEndian.PutUint64(buf[20:28], term)
	binary.BigEndian.PutUint64(buf[28:36], uint64(probeSentNs))
	return buf
}

func decodeSafeTimeContext(raw []byte) (closedTS int64, reqIndex, term uint64, probeSentNs int64, ok bool) {
	if len(raw) != safeTimeCtxBytes || string(raw[0:4]) != safeTimeCtxMagic {
		return 0, 0, 0, 0, false
	}
	closedTS = int64(binary.BigEndian.Uint64(raw[4:12]))
	reqIndex = binary.BigEndian.Uint64(raw[12:20])
	term = binary.BigEndian.Uint64(raw[20:28])
	probeSentNs = int64(binary.BigEndian.Uint64(raw[28:36]))
	if term == 0 || closedTS < 0 || probeSentNs <= 0 {
		return 0, 0, 0, 0, false
	}
	return closedTS, reqIndex, term, probeSentNs, true
}

// SafeTimeFrontier returns the highest quorum-confirmed closed-timestamp
// frontier observed by any live local Raft member of this Loglet using a
// lock-free atomic snapshot read (0 allocations, 0 Raft RPCs).
func (l *Loglet) SafeTimeFrontier() virtuallog.SafeTimeFrontier {
	if l == nil {
		return virtuallog.SafeTimeFrontier{}
	}
	if p := l.safeTimeFrontier.Load(); p != nil {
		return *p
	}
	return virtuallog.SafeTimeFrontier{}
}

func (l *Loglet) publishSafeTimeFrontier(term uint64, closedTS int64, reqIndex uint64) {
	if closedTS <= 0 || term == 0 {
		return
	}
	for {
		cur := l.safeTimeFrontier.Load()
		nextReq := reqIndex
		if cur != nil {
			// Strictly reject older terms so a deposed/partitioned leader can
			// NEVER overwrite or advance a higher term's frontier.
			if term < cur.Term {
				return
			}
			// Enforce strict monotonicity of ClosedTimestampUnixNano across
			// leadership changes and never regress RequiredApplyIndex.
			if closedTS < cur.ClosedTimestampUnixNano {
				return
			}
			if nextReq < cur.RequiredApplyIndex {
				nextReq = cur.RequiredApplyIndex
			}
			if term == cur.Term && closedTS == cur.ClosedTimestampUnixNano && nextReq <= cur.RequiredApplyIndex {
				return
			}
		}
		next := &virtuallog.SafeTimeFrontier{
			Epoch:                   l.epoch,
			Term:                    term,
			ClosedTimestampUnixNano: closedTS,
			RequiredApplyIndex:      nextReq,
		}
		if l.safeTimeFrontier.CompareAndSwap(cur, next) {
			return
		}
	}
}

// safeTimeLeaseDuration computes the conservative leader quorum lease duration
// strictly smaller than (ElectionTick - 1) * TickInterval minus a 25%
// clock-drift safety margin so election-tick phase quantization and bounded
// clock drift can never allow an old leader's closed-timestamp lease to overlap
// a newly elected higher-term leader.
func (l *Loglet) safeTimeLeaseDuration() time.Duration {
	if l.electionTick <= 1 || l.tickInterval <= 0 {
		return 0
	}
	effectiveElection := time.Duration(l.electionTick-1) * l.tickInterval
	// Reserve 25% of effective election timeout as clock-drift safety margin.
	lease := (effectiveElection * 3) / 4
	if lease <= 0 {
		return 0
	}
	return lease
}

func isVotingMemberInConfState(cs *raftpb.ConfState, id uint64) bool {
	if cs == nil || id == 0 {
		return false
	}
	for _, v := range cs.GetVoters() {
		if v == id {
			return true
		}
	}
	for _, v := range cs.GetVotersOutgoing() {
		if v == id {
			return true
		}
	}
	return false
}

func voterGroupQuorumFresh(voters []uint64, selfID uint64, ackSendNs map[uint64]int64, nowNs, leaseNs int64) bool {
	if len(voters) == 0 {
		return true
	}
	quorum := len(voters)/2 + 1
	acked := 0
	for _, vid := range voters {
		if vid == selfID {
			acked++
			continue
		}
		if sentNs, ok := ackSendNs[vid]; ok && sentNs > 0 && nowNs >= sentNs && nowNs-sentNs <= leaseNs {
			acked++
		}
	}
	return acked >= quorum
}

// extractSafeTimeHeartbeatResp strips a piggybacked TDST probe context from an
// inbound MsgHeartbeatResp before passing the message to go.etcd.io/raft/v3 so
// Raft's own ReadIndex ack tracking is completely unaffected, returning the
// echoed (probeTerm, probeSentNs) without mutating the caller's message.
func (w *skWorker) extractSafeTimeHeartbeatResp(m *raftpb.Message) (stepMsg *raftpb.Message, probeTerm uint64, probeSentNs int64, hasProbe bool) {
	if m == nil || m.GetType() != raftpb.MsgHeartbeatResp || len(m.GetContext()) == 0 {
		return m, 0, 0, false
	}
	_, _, term, sentNs, ok := decodeSafeTimeContext(m.GetContext())
	if !ok {
		return m, 0, 0, false
	}
	stripped, _ := proto.Clone(m).(*raftpb.Message)
	if stripped == nil {
		return m, 0, 0, false
	}
	stripped.Context = nil
	return stripped, term, sentNs, true
}

// recordSafeTimeHeartbeatAck updates send-time-anchored quorum heartbeat
// tracking on the Raft leader STRICTLY AFTER g.rn.Step(msg) has processed msg.
// It verifies msg is a non-rejected MsgHeartbeatResp for the leader's exact
// current term echoing a probe sent by this leader in this term, preventing
// delayed responses or higher-term rejections from extending a stale lease.
func (w *skWorker) recordSafeTimeHeartbeatAck(g *skGroup, msg *raftpb.Message, probeTerm uint64, probeSentNs int64) {
	if g == nil || msg == nil || g.evicted || g.sealed || g.walErr != nil {
		return
	}
	if msg.GetType() != raftpb.MsgHeartbeatResp || msg.GetReject() || probeSentNs <= 0 {
		return
	}
	st := g.rn.BasicStatus()
	if st.RaftState != raft.StateLeader {
		return
	}
	// MsgTimeoutNow bypasses CheckQuorum election-timeout lease guards on
	// peers: invalidate the leader's lease immediately while a leadership
	// transfer is active.
	if st.LeadTransferee != raft.None {
		clear(g.safeTimePeerAckNs)
		return
	}
	term := st.GetTerm()
	if term == 0 || msg.GetTerm() != term || probeTerm != term {
		return
	}
	from := msg.GetFrom()
	if from == 0 || !isVotingMemberInConfState(g.confState, from) {
		return
	}
	if g.safeTimePeerAckTerm != term {
		g.safeTimePeerAckTerm = term
		g.safeTimePeerAckNs = make(map[uint64]int64, len(g.confState.GetVoters())+len(g.confState.GetVotersOutgoing()))
	}
	if g.safeTimePeerAckNs == nil {
		g.safeTimePeerAckNs = make(map[uint64]int64, len(g.confState.GetVoters())+len(g.confState.GetVotersOutgoing()))
	}
	if probeSentNs > g.safeTimePeerAckNs[from] {
		g.safeTimePeerAckNs[from] = probeSentNs
	}
}

// maybeAdvanceLeaderSafeTime advances the leader's closed-timestamp frontier
// ONLY AFTER flushDirty has applied all committed entries, and ONLY when:
//  1. This node is the live, unsealed, non-evicted Raft leader in term T.
//  2. Raft §8 rule: g.appliedTerm == T (this leader has committed & applied
//     at least one entry in its current term, ensuring all prior-term committed
//     entries are known) AND g.appliedIndex >= st.Commit && g.appliedIndex >= g.commitIndex.
//  3. A strict majority of voters in ConfState.Voters (and ConfState.VotersOutgoing
//     during joint consensus) have echoed a Term-T heartbeat probe sent within
//     safeTimeLeaseDuration (< (ElectionTick-1)*TickInterval minus drift margin).
func (w *skWorker) maybeAdvanceLeaderSafeTime(g *skGroup, nowNs int64) {
	if g == nil || g.evicted || g.sealed || g.walErr != nil {
		return
	}
	st := g.rn.BasicStatus()
	if st.RaftState != raft.StateLeader {
		return
	}
	// MsgTimeoutNow bypasses election-timeout lease guards on peers: invalidate
	// the leader's quorum lease immediately while a leadership transfer is
	// active so a newly transferred leader can never overlap this leader's
	// ClosedTimestamp window.
	if st.LeadTransferee != raft.None {
		clear(g.safeTimePeerAckNs)
		return
	}
	term := st.GetTerm()
	if term == 0 {
		return
	}
	// Raft §8 safety: never close timestamps before committing & applying an
	// entry in the leader's own term, nor while applied state lags st.Commit.
	if g.appliedTerm != term || g.appliedIndex < st.GetCommit() || g.appliedIndex < g.commitIndex {
		return
	}
	voters := g.confState.GetVoters()
	if len(voters) == 0 {
		return
	}
	leaseNs := int64(g.loglet.safeTimeLeaseDuration())
	if leaseNs <= 0 {
		return
	}
	if g.safeTimePeerAckTerm != term {
		g.safeTimePeerAckTerm = term
		g.safeTimePeerAckNs = make(map[uint64]int64, len(voters)+len(g.confState.GetVotersOutgoing()))
	}
	if !voterGroupQuorumFresh(voters, g.nodeID, g.safeTimePeerAckNs, nowNs, leaseNs) {
		return
	}
	if outgoing := g.confState.GetVotersOutgoing(); len(outgoing) > 0 {
		if !voterGroupQuorumFresh(outgoing, g.nodeID, g.safeTimePeerAckNs, nowNs, leaseNs) {
			return
		}
	}

	closeWindowNs := int64(g.loglet.safeTimeCloseWindow)
	if closeWindowNs <= 0 {
		closeWindowNs = int64(DefaultSafeTimeCloseWindow)
	}
	closedTS := nowNs - closeWindowNs
	if closedTS <= 0 {
		return
	}
	reqIndex := g.lastCmdWM.Index

	if prev := g.loglet.SafeTimeFrontier(); prev.Term > term || prev.ClosedTimestampUnixNano > closedTS {
		return
	} else if prev.Term == term && prev.ClosedTimestampUnixNano == closedTS && reqIndex <= prev.RequiredApplyIndex {
		return
	} else if reqIndex < prev.RequiredApplyIndex {
		reqIndex = prev.RequiredApplyIndex
	}

	if g.safeTimeTerm > term {
		return
	}
	if reqIndex < g.safeTimeReqIndex {
		reqIndex = g.safeTimeReqIndex
	}
	g.safeTimeClosedTS = closedTS
	g.safeTimeReqIndex = reqIndex
	g.safeTimeTerm = term
	g.loglet.publishSafeTimeFrontier(term, closedTS, reqIndex)
}

// attachSafeTimeToOutboundHeartbeat piggybacks the leader's send-time probe
// timestamp and latest quorum-confirmed (ClosedTimestampUnixNano,
// RequiredApplyIndex, Term) onto outgoing MsgHeartbeat messages when Raft has
// not already populated Context for a ReadIndex barrier (zero extra network
// packets, zero disk WAL overhead). Followers leave Context intact so
// go.etcd.io/raft/v3 echoes the probe timestamp back in MsgHeartbeatResp.
func (w *skWorker) attachSafeTimeToOutboundHeartbeat(g *skGroup, m *raftpb.Message) {
	if g == nil || m == nil || g.evicted || g.sealed || g.walErr != nil {
		return
	}
	if m.GetType() != raftpb.MsgHeartbeat || len(m.GetContext()) != 0 {
		return
	}
	st := g.rn.BasicStatus()
	term := st.GetTerm()
	if st.RaftState != raft.StateLeader || st.LeadTransferee != raft.None || term == 0 || m.GetTerm() != term {
		if st.LeadTransferee != raft.None {
			clear(g.safeTimePeerAckNs)
		}
		return
	}
	nowNs := dst.Or(g.loglet.world).Now().UnixNano()
	if nowNs <= 0 {
		return
	}
	var closedTS int64
	var reqIndex uint64
	if g.safeTimeClosedTS > 0 && g.safeTimeTerm == term {
		closedTS = g.safeTimeClosedTS
		reqIndex = g.safeTimeReqIndex
	}
	m.Context = encodeSafeTimeContext(closedTS, reqIndex, term, nowNs)
}

// observeInboundHeartbeatSafeTime extracts a leader's closed-timestamp frontier
// piggybacked onto an inbound MsgHeartbeat on a follower. It leaves m.Context
// intact so go.etcd.io/raft/v3's handleHeartbeat echoes the probe timestamp
// back in MsgHeartbeatResp for send-time-anchored lease verification.
func (w *skWorker) observeInboundHeartbeatSafeTime(g *skGroup, m *raftpb.Message) {
	if g == nil || m == nil || g.evicted || g.sealed || g.walErr != nil {
		return
	}
	if m.GetType() != raftpb.MsgHeartbeat || len(m.GetContext()) == 0 {
		return
	}
	closedTS, reqIdx, term, _, ok := decodeSafeTimeContext(m.GetContext())
	if !ok || closedTS <= 0 {
		return
	}
	st := g.rn.BasicStatus()
	// Reject any message whose Raft term does not match the encoded payload
	// term, or that comes from a term older than local Raft or observed SafeTime.
	if m.GetTerm() != term || term < st.GetTerm() || term < g.safeTimeTerm {
		return
	}
	if closedTS < g.safeTimeClosedTS {
		return
	}
	if reqIdx < g.safeTimeReqIndex {
		reqIdx = g.safeTimeReqIndex
	}
	if closedTS > g.safeTimeClosedTS || reqIdx > g.safeTimeReqIndex || term > g.safeTimeTerm {
		g.safeTimeClosedTS = closedTS
		g.safeTimeReqIndex = reqIdx
		g.safeTimeTerm = term
	}
	g.loglet.publishSafeTimeFrontier(term, closedTS, reqIdx)
}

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
	safeTimeCtxBytes = 4 + 8 + 8 + 8 // magic + closedTS(int64) + requiredApplyIdx(uint64) + term(uint64)
)

var _ virtuallog.SafeTimeProvider = (*Loglet)(nil)

func encodeSafeTimeContext(closedTS int64, reqIndex, term uint64) []byte {
	buf := make([]byte, safeTimeCtxBytes)
	copy(buf[0:4], safeTimeCtxMagic)
	binary.BigEndian.PutUint64(buf[4:12], uint64(closedTS))
	binary.BigEndian.PutUint64(buf[12:20], reqIndex)
	binary.BigEndian.PutUint64(buf[20:28], term)
	return buf
}

func decodeSafeTimeContext(raw []byte) (closedTS int64, reqIndex, term uint64, ok bool) {
	if len(raw) != safeTimeCtxBytes || string(raw[0:4]) != safeTimeCtxMagic {
		return 0, 0, 0, false
	}
	closedTS = int64(binary.BigEndian.Uint64(raw[4:12]))
	reqIndex = binary.BigEndian.Uint64(raw[12:20])
	term = binary.BigEndian.Uint64(raw[20:28])
	if closedTS <= 0 || term == 0 {
		return 0, 0, 0, false
	}
	return closedTS, reqIndex, term, true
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
	next := &virtuallog.SafeTimeFrontier{
		Epoch:                   l.epoch,
		Term:                    term,
		ClosedTimestampUnixNano: closedTS,
		RequiredApplyIndex:      reqIndex,
	}
	for {
		cur := l.safeTimeFrontier.Load()
		if cur != nil {
			// Enforce strict monotonicity of ClosedTimestampUnixNano across
			// leadership changes and never regress RequiredApplyIndex for an
			// equal closed timestamp.
			if closedTS < cur.ClosedTimestampUnixNano {
				return
			}
			if closedTS == cur.ClosedTimestampUnixNano && reqIndex <= cur.RequiredApplyIndex && term <= cur.Term {
				return
			}
			if reqIndex < cur.RequiredApplyIndex {
				next.RequiredApplyIndex = cur.RequiredApplyIndex
			}
		}
		if l.safeTimeFrontier.CompareAndSwap(cur, next) {
			return
		}
	}
}

// safeTimeLeaseDuration computes the conservative leader quorum lease duration
// strictly smaller than ElectionTimeout minus a clock-drift guard so a newly
// elected leader in a higher term never overlaps an old leader's closed
// timestamp lease.
func (l *Loglet) safeTimeLeaseDuration() time.Duration {
	electionTimeout := l.tickInterval * time.Duration(l.electionTick)
	if electionTimeout <= 0 {
		electionTimeout = 100 * time.Millisecond
	}
	// Reserve at least 25% of election timeout as clock-drift safety margin.
	lease := (electionTimeout * 3) / 4
	if lease < l.tickInterval {
		lease = l.tickInterval
	}
	return lease
}

// recordSafeTimeHeartbeatAck updates quorum heartbeat tracking on the Raft
// leader when receiving MsgHeartbeatResp or MsgAppResp from a voting peer, and
// advances the leader's closed timestamp once a strict majority of voters has
// acknowledged within safeTimeLeaseDuration.
func (w *skWorker) recordSafeTimeHeartbeatAck(g *skGroup, msg *raftpb.Message) {
	if g == nil || msg == nil || g.evicted || g.sealed || g.walErr != nil {
		return
	}
	mt := msg.GetType()
	if mt != raftpb.MsgHeartbeatResp && mt != raftpb.MsgAppResp {
		return
	}
	st := g.rn.BasicStatus()
	if st.RaftState != raft.StateLeader {
		return
	}
	term := st.GetTerm()
	if term == 0 {
		return
	}
	from := msg.GetFrom()
	if from == 0 || !isVoter(g.confState, from) {
		return
	}
	nowNs := dst.Or(g.loglet.world).Now().UnixNano()
	if g.safeTimePeerAckTerm != term {
		g.safeTimePeerAckTerm = term
		g.safeTimePeerAckNs = make(map[uint64]int64, len(g.confState.GetVoters()))
	}
	if g.safeTimePeerAckNs == nil {
		g.safeTimePeerAckNs = make(map[uint64]int64, len(g.confState.GetVoters()))
	}
	g.safeTimePeerAckNs[from] = nowNs
	g.safeTimePeerAckNs[g.nodeID] = nowNs

	w.maybeAdvanceLeaderSafeTime(g, st, nowNs)
}

func (w *skWorker) maybeAdvanceLeaderSafeTime(g *skGroup, st raft.BasicStatus, nowNs int64) {
	if g == nil || g.evicted || g.sealed || g.walErr != nil {
		return
	}
	if st.RaftState != raft.StateLeader {
		return
	}
	term := st.GetTerm()
	if term == 0 {
		return
	}
	voters := g.confState.GetVoters()
	if len(voters) == 0 {
		return
	}
	quorum := len(voters)/2 + 1
	leaseNs := int64(g.loglet.safeTimeLeaseDuration())

	if g.safeTimePeerAckTerm != term {
		g.safeTimePeerAckTerm = term
		g.safeTimePeerAckNs = make(map[uint64]int64, len(voters))
	}
	g.safeTimePeerAckNs[g.nodeID] = nowNs

	acked := 0
	for _, vid := range voters {
		if ts, ok := g.safeTimePeerAckNs[vid]; ok && nowNs-ts <= leaseNs {
			acked++
		}
	}
	if acked < quorum {
		return
	}

	if g.appliedIndex < g.commitIndex {
		return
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
	// Never regress closed timestamp across leader changes/terms.
	if prev := g.loglet.SafeTimeFrontier(); prev.ClosedTimestampUnixNano >= closedTS {
		if prev.ClosedTimestampUnixNano > closedTS {
			return
		}
		if reqIndex <= prev.RequiredApplyIndex && term <= prev.Term {
			return
		}
	}
	g.safeTimeClosedTS = closedTS
	g.safeTimeReqIndex = reqIndex
	g.safeTimeTerm = term
	g.loglet.publishSafeTimeFrontier(term, closedTS, reqIndex)
}

// attachSafeTimeToOutboundHeartbeat piggybacks the leader's quorum-confirmed
// (ClosedTimestampUnixNano, RequiredApplyIndex, Term) onto outgoing
// MsgHeartbeat messages when Raft has not already populated Context for a
// ReadIndex barrier (zero extra network packets, zero disk WAL overhead).
func (w *skWorker) attachSafeTimeToOutboundHeartbeat(g *skGroup, m *raftpb.Message) {
	if g == nil || m == nil || g.evicted || g.sealed || g.walErr != nil {
		return
	}
	if m.GetType() != raftpb.MsgHeartbeat || len(m.GetContext()) != 0 {
		return
	}
	if g.safeTimeClosedTS <= 0 || g.safeTimeTerm == 0 {
		return
	}
	st := g.rn.BasicStatus()
	if st.RaftState != raft.StateLeader || st.GetTerm() != g.safeTimeTerm {
		return
	}
	m.Context = encodeSafeTimeContext(g.safeTimeClosedTS, g.safeTimeReqIndex, g.safeTimeTerm)
}

// observeInboundHeartbeatSafeTime extracts a leader's closed-timestamp frontier
// piggybacked onto an inbound MsgHeartbeat on a follower and returns a
// message with the custom context stripped before passing the heartbeat to
// go.etcd.io/raft/v3 so Raft's own ReadIndex heartbeat-context matching is
// completely unaffected (without mutating the caller's message in place).
func (w *skWorker) observeInboundHeartbeatSafeTime(g *skGroup, m *raftpb.Message) *raftpb.Message {
	if g == nil || m == nil || m.GetType() != raftpb.MsgHeartbeat || len(m.GetContext()) == 0 {
		return m
	}
	closedTS, reqIdx, term, ok := decodeSafeTimeContext(m.GetContext())
	if !ok {
		return m
	}
	// Return a cloned copy with Context cleared before stepping into etcd/raft
	// so Raft treats this as a normal heartbeat without echoing our payload in
	// MsgHeartbeatResp.
	stripped, _ := proto.Clone(m).(*raftpb.Message)
	if stripped == nil {
		return m
	}
	stripped.Context = nil
	if g.evicted || g.sealed || g.walErr != nil {
		return stripped
	}
	st := g.rn.BasicStatus()
	if m.GetTerm() < st.GetTerm() || term < st.GetTerm() {
		return stripped
	}
	if closedTS > g.safeTimeClosedTS || (closedTS == g.safeTimeClosedTS && reqIdx > g.safeTimeReqIndex) {
		g.safeTimeClosedTS = closedTS
		g.safeTimeReqIndex = reqIdx
		g.safeTimeTerm = term
	}
	g.loglet.publishSafeTimeFrontier(term, closedTS, reqIdx)
	return stripped
}

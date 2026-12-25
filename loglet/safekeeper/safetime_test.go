package safekeeper

import (
	"testing"
	"time"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func TestSafeTime_LeaseDurationAccountsForTickQuantization(t *testing.T) {
	l := &Loglet{tickInterval: 10 * time.Millisecond, electionTick: 2}
	// Effective election timeout = (2-1)*10ms = 10ms; 75% = 7.5ms < 10ms.
	got := l.safeTimeLeaseDuration()
	if got <= 0 || got >= 10*time.Millisecond {
		t.Fatalf("ElectionTick=2 lease = %v, want strictly in (0, 10ms)", got)
	}
	l1 := &Loglet{tickInterval: 10 * time.Millisecond, electionTick: 1}
	if got1 := l1.safeTimeLeaseDuration(); got1 != 0 {
		t.Fatalf("ElectionTick=1 lease = %v, want 0 (disabled)", got1)
	}
}

func TestSafeTime_JointConsensusRequiresBothQuorums(t *testing.T) {
	now := int64(1_000_000_000)
	lease := int64(50_000_000)
	// Node 1 is leader; Voters = {1,2,3}, VotersOutgoing = {1,4,5}.
	// Ack from node 2 satisfies Voters ({1,2}) but NOT VotersOutgoing ({1}).
	acks := map[uint64]int64{
		2: now - 10_000_000,
	}
	if !voterGroupQuorumFresh([]uint64{1, 2, 3}, 1, acks, now, lease) {
		t.Fatalf("expected Voters quorum satisfied")
	}
	if voterGroupQuorumFresh([]uint64{1, 4, 5}, 1, acks, now, lease) {
		t.Fatalf("expected VotersOutgoing quorum NOT satisfied without node 4 or 5")
	}
	// Delayed ack from node 4 (sent 100ms ago > 50ms lease) must NOT count!
	acks[4] = now - 100_000_000
	if voterGroupQuorumFresh([]uint64{1, 4, 5}, 1, acks, now, lease) {
		t.Fatalf("expected stale send-time ack from node 4 to be rejected")
	}
	// Fresh send-time ack from node 4 satisfies both quorums.
	acks[4] = now - 5_000_000
	if !voterGroupQuorumFresh([]uint64{1, 4, 5}, 1, acks, now, lease) {
		t.Fatalf("expected fresh send-time ack from node 4 to satisfy VotersOutgoing")
	}
}

func TestSafeTime_PublishFrontierRejectsOlderTermAndMonotonicReqIdx(t *testing.T) {
	l := &Loglet{epoch: 1}
	l.publishSafeTimeFrontier(5, 1000, 50)
	// Stale term 4 with higher closedTS and lower reqIdx MUST be rejected.
	l.publishSafeTimeFrontier(4, 2000, 40)
	got := l.SafeTimeFrontier()
	if got.Term != 5 || got.ClosedTimestampUnixNano != 1000 || got.RequiredApplyIndex != 50 {
		t.Fatalf("stale term corrupted frontier: got %+v", got)
	}
	// Higher term 6 with higher closedTS advances cleanly and never regresses reqIdx.
	l.publishSafeTimeFrontier(6, 1500, 45)
	got = l.SafeTimeFrontier()
	if got.Term != 6 || got.ClosedTimestampUnixNano != 1500 || got.RequiredApplyIndex != 50 {
		t.Fatalf("frontier did not clamp RequiredApplyIndex monotonically: got %+v", got)
	}
}

func TestSafeTime_ExtractAndRejectStaleOrRejectedHeartbeatResp(t *testing.T) {
	w := &skWorker{}
	ctxPayload := encodeSafeTimeContext(500, 10, 3, 900)
	raw := &raftpb.Message{
		Type:    raftpb.MsgHeartbeatResp.Enum(),
		From:    proto.Uint64(2),
		To:      proto.Uint64(1),
		Term:    proto.Uint64(3),
		Context: ctxPayload,
	}
	stripped, pTerm, pSent, ok := w.extractSafeTimeHeartbeatResp(raw)
	if !ok || pTerm != 3 || pSent != 900 {
		t.Fatalf("extractSafeTimeHeartbeatResp = (%d, %d, %v), want (3, 900, true)", pTerm, pSent, ok)
	}
	if len(stripped.GetContext()) != 0 {
		t.Fatalf("expected stripped Context to be empty, got %d bytes", len(stripped.GetContext()))
	}
	if len(raw.GetContext()) != safeTimeCtxBytes {
		t.Fatalf("expected original raw message Context to remain unmutated")
	}

	// Build a minimal single-node leader RawNode to verify Raft §8 appliedTerm
	// and rejected/mismatched-term checks.
	storage := raft.NewMemoryStorage()
	rn, err := raft.NewRawNode(&raft.Config{
		ID:              1,
		ElectionTick:    10,
		HeartbeatTick:   1,
		Storage:         storage,
		MaxSizePerMsg:   1 << 20,
		MaxInflightMsgs: 256,
		Logger:          discardRaftLogger{},
	})
	if err != nil {
		t.Fatalf("NewRawNode: %v", err)
	}
	if err := rn.Bootstrap([]raft.Peer{{ID: 1}}); err != nil {
		t.Fatalf("Bootstrap: %v", err)
	}
	var commitIdx uint64
	drain := func() {
		for rn.HasReady() {
			rd := rn.Ready()
			if len(rd.Entries) > 0 {
				_ = storage.Append(rd.Entries)
			}
			if !raft.IsEmptyHardState(rd.HardState) {
				_ = storage.SetHardState(rd.HardState)
			}
			for _, e := range rd.CommittedEntries {
				if e.GetType() == raftpb.EntryConfChange {
					var cc raftpb.ConfChange
					if proto.Unmarshal(e.GetData(), &cc) == nil {
						rn.ApplyConfChange(cc.AsV2())
					}
				}
				commitIdx = e.GetIndex()
			}
			rn.Advance(rd)
		}
	}
	drain()
	_ = rn.Campaign()
	drain()
	st := rn.BasicStatus()
	if st.RaftState != raft.StateLeader {
		t.Fatalf("expected StateLeader, got %v", st.RaftState)
	}

	l := &Loglet{
		epoch:               1,
		tickInterval:        10 * time.Millisecond,
		electionTick:        10,
		safeTimeCloseWindow: 20 * time.Millisecond,
	}
	g := &skGroup{
		nodeID:       1,
		loglet:       l,
		rn:           rn,
		confState:    &raftpb.ConfState{Voters: []uint64{1, 2, 3}},
		commitIndex:  commitIdx,
		appliedIndex: commitIdx,
		appliedTerm:  0, // deliberately NOT yet applied in current term!
	}

	// 1. Rejected MsgHeartbeatResp must be ignored.
	rejMsg := &raftpb.Message{
		Type:   raftpb.MsgHeartbeatResp.Enum(),
		From:   proto.Uint64(2),
		Term:   proto.Uint64(st.GetTerm()),
		Reject: proto.Bool(true),
	}
	w.recordSafeTimeHeartbeatAck(g, rejMsg, st.GetTerm(), time.Now().UnixNano())
	if len(g.safeTimePeerAckNs) != 0 {
		t.Fatalf("rejected MsgHeartbeatResp should not record peer ack")
	}

	// 2. Wrong-term MsgHeartbeatResp must be ignored.
	wrongTerm := &raftpb.Message{
		Type: raftpb.MsgHeartbeatResp.Enum(),
		From: proto.Uint64(2),
		Term: proto.Uint64(st.GetTerm() + 1),
	}
	w.recordSafeTimeHeartbeatAck(g, wrongTerm, st.GetTerm(), time.Now().UnixNano())
	if len(g.safeTimePeerAckNs) != 0 {
		t.Fatalf("higher-term MsgHeartbeatResp should not record peer ack")
	}

	// 3. Valid ack recorded, but Raft §8 blocks SafeTime until g.appliedTerm == st.GetTerm().
	nowNs := time.Now().UnixNano()
	validMsg := &raftpb.Message{
		Type: raftpb.MsgHeartbeatResp.Enum(),
		From: proto.Uint64(2),
		Term: proto.Uint64(st.GetTerm()),
	}
	w.recordSafeTimeHeartbeatAck(g, validMsg, st.GetTerm(), nowNs)
	w.maybeAdvanceLeaderSafeTime(g, nowNs)
	if f := l.SafeTimeFrontier(); f.ClosedTimestampUnixNano != 0 {
		t.Fatalf("expected SafeTime blocked until appliedTerm == leader term, got %+v", f)
	}

	// 4. Once current-term entry is applied, SafeTime advances cleanly!
	g.appliedTerm = st.GetTerm()
	w.maybeAdvanceLeaderSafeTime(g, nowNs)
	if f := l.SafeTimeFrontier(); f.ClosedTimestampUnixNano <= 0 {
		t.Fatalf("expected SafeTime to advance once appliedTerm == term and quorum fresh")
	}
}

package safekeeper_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/raft/v3/raftpb"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/loglet/safekeeper"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

func waitLearnerPromoted(t *testing.T, ctx context.Context, sk *safekeeper.Loglet, nodeID uint64, addr string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		var err error
		if addr != "" {
			err = sk.PromoteLearner(ctx, nodeID, addr)
		} else {
			err = sk.PromoteLearner(ctx, nodeID)
		}
		if err == nil {
			return
		}
		if !errors.Is(err, safekeeper.ErrLearnerLagging) {
			t.Fatalf("PromoteLearner(%d) unexpected error: %v", nodeID, err)
		}
		if time.Now().After(deadline) {
			t.Fatalf("PromoteLearner(%d) timed out waiting for catch-up: %v", nodeID, err)
		}
		time.Sleep(15 * time.Millisecond)
	}
}

// TestSafekeeper_LearnerDoesNotBlockQuorumWhenKilled verifies the core M1-3
// non-voting Raft Learner contract:
//  1. AddLearner adds node 3 as a non-voting learner (Member.IsLearner == true).
//  2. Killing the learner leaves 2/2 voters alive and foreground Append commits
//     succeed without quorum inflation.
//  3. PromoteLearner fails closed with ErrLearnerLagging while the learner is
//     behind/offline and ErrNotFound for unknown member IDs.
//  4. Stopping 1 of 2 voters while the learner is alive fails to commit (proving
//     the learner cannot cast Raft votes).
//  5. Once caught up, PromoteLearner upgrades node 3 to a full voter
//     (IsLearner == false) so 2/3 voters ({1, 3}) can commit with node 2 stopped.
//  6. ErrLastVoter counts strictly voting members (!IsLearner), and learner
//     membership persists across snapshot compaction and reopen.
func TestSafekeeper_LearnerDoesNotBlockQuorumWhenKilled(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const (
		partID = "p-learner-quorum"
		epoch  = uint64(1)
	)
	tr := safekeeper.NewMemoryTransport(109)
	walDir1 := filepath.Join(t.TempDir(), "n1")
	walDir2 := filepath.Join(t.TempDir(), "n2")
	walDir3 := filepath.Join(t.TempDir(), "n3")

	openNode := func(nodeID uint64, walDir string, join bool) *safekeeper.Loglet {
		wal, err := safekeeper.OpenDiskWALStore(walDir, safekeeper.DiskWALOptions{DisableSync: true})
		if err != nil {
			t.Fatalf("OpenDiskWALStore(%d): %v", nodeID, err)
		}
		cfg := safekeeper.Config{
			PartitionID:          partID,
			Epoch:                epoch,
			LocalNodeID:          nodeID,
			Join:                 join,
			TickInterval:         10 * time.Millisecond,
			ElectionTick:         5,
			HeartbeatTick:        1,
			QuiesceIdleTicks:     -1,
			MaxPromoteLagEntries: 4,
			Transport:            tr,
			WALFactory:           func(uint64) safekeeper.WALStore { return wal },
		}
		if !join {
			cfg.NodeIDs = []uint64{1, 2}
			cfg.PeerAddrs = map[uint64]string{1: "127.0.0.1:19101", 2: "127.0.0.1:19102"}
		} else {
			cfg.PeerAddrs = map[uint64]string{1: "127.0.0.1:19101", 2: "127.0.0.1:19102", 3: "127.0.0.1:19103"}
		}
		lg, err := safekeeper.NewClusterLoglet(cfg)
		if err != nil {
			_ = wal.Close()
			t.Fatalf("NewClusterLoglet(%d): %v", nodeID, err)
		}
		return lg
	}

	n1 := openNode(1, walDir1, false)
	defer func() {
		if n1 != nil {
			_ = n1.Close()
		}
	}()
	n2 := openNode(2, walDir2, false)
	defer func() {
		if n2 != nil {
			_ = n2.Close()
		}
	}()

	if _, err := n1.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}
	mustAppendRecords(t, ctx, n1, partID, epoch, "pre", 1, 10)

	// Start node 3 in join mode, then add it as a non-voting learner.
	n3 := openNode(3, walDir3, true)
	defer func() {
		if n3 != nil {
			_ = n3.Close()
		}
	}()

	if err := n1.AddLearner(ctx, 3, "127.0.0.1:19103"); err != nil {
		t.Fatalf("AddLearner(3): %v", err)
	}
	// Idempotent AddLearner on existing learner at same addr must succeed.
	if err := n1.AddLearner(ctx, 3, "127.0.0.1:19103"); err != nil {
		t.Fatalf("idempotent AddLearner(3): %v", err)
	}
	// Idempotent AddLearner on existing voter must be a no-op (never demote voter).
	if err := n1.AddLearner(ctx, 1, "127.0.0.1:19101"); err != nil {
		t.Fatalf("idempotent AddLearner on voter(1): %v", err)
	}

	members, err := n1.Members(ctx)
	if err != nil {
		t.Fatalf("Members after AddLearner: %v", err)
	}
	wantLearners := []safekeeper.Member{
		{ID: 1, Addr: "127.0.0.1:19101", IsLearner: false},
		{ID: 2, Addr: "127.0.0.1:19102", IsLearner: false},
		{ID: 3, Addr: "127.0.0.1:19103", IsLearner: true},
	}
	assertMembersEqual(t, members, wantLearners)

	// Verify PromoteLearner fails closed with ErrNotFound for unknown member ID.
	if err := n1.PromoteLearner(ctx, 99); !errors.Is(err, safekeeper.ErrNotFound) {
		t.Fatalf("PromoteLearner(99) = %v, want ErrNotFound", err)
	}

	// Kill learner node 3 and append > MaxPromoteLagEntries records.
	// 2/2 voters remain alive -> commits MUST succeed with zero stall!
	if err := n3.Close(); err != nil {
		t.Fatalf("close learner n3: %v", err)
	}
	n3 = nil

	mustAppendRecords(t, ctx, n1, partID, epoch, "while-learner-dead", 1, 10)

	// PromoteLearner MUST fail closed with ErrLearnerLagging while node 3 is behind.
	if err := n1.PromoteLearner(ctx, 3); !errors.Is(err, safekeeper.ErrLearnerLagging) {
		t.Fatalf("PromoteLearner(3) while killed/lagging = %v, want ErrLearnerLagging", err)
	}

	// Reopen learner node 3 and verify it catches up.
	n3 = openNode(3, walDir3, true)
	waitReadRangeCount(t, ctx, n3, 1, 20)

	// Stop 1 voter (node 2) while voter 1 + learner 3 remain alive:
	// 1/2 voters + 1 learner MUST NOT be able to commit (learner cannot vote!).
	if err := n2.Close(); err != nil {
		t.Fatalf("close voter n2: %v", err)
	}
	n2 = nil

	stallCtx, stallCancel := context.WithTimeout(ctx, 350*time.Millisecond)
	_, stallErr := n1.Append(stallCtx, replication.CommandEnvelope{
		Watermark: replication.Watermark{PartitionID: partID, Epoch: epoch},
		Payload:   []byte("must-not-commit-without-voter-quorum"),
	})
	stallCancel()
	if stallErr == nil {
		t.Fatalf("expected Append to fail with 1/2 voters + 1 learner, but it committed!")
	}

	// Restart voter node 2 -> 2/2 voter quorum restored, learner 3 catches up,
	// and PromoteLearner upgrades node 3 to full voter.
	n2 = openNode(2, walDir2, false)
	if _, err := n1.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader after voter 2 restart: %v", err)
	}
	waitLearnerPromoted(t, ctx, n1, 3, "")

	membersAfterPromote, err := n1.Members(ctx)
	if err != nil {
		t.Fatalf("Members after PromoteLearner: %v", err)
	}
	wantVoters := []safekeeper.Member{
		{ID: 1, Addr: "127.0.0.1:19101", IsLearner: false},
		{ID: 2, Addr: "127.0.0.1:19102", IsLearner: false},
		{ID: 3, Addr: "127.0.0.1:19103", IsLearner: false},
	}
	assertMembersEqual(t, membersAfterPromote, wantVoters)

	// Now kill voter 2 again: with node 3 promoted to voter, {1, 3} is a 2/3
	// voter quorum so Append MUST now succeed!
	if err := n2.Close(); err != nil {
		t.Fatalf("close voter n2 post-promote: %v", err)
	}
	n2 = nil
	mustAppendRecords(t, ctx, n1, partID, epoch, "post-promote-2of3", 1, 5)
	waitReadRangeCount(t, ctx, n3, 1, 25)
}

// TestSafekeeper_AddLearnerNoQuorumInflationAndPromote verifies that adding a
// partitioned 4th learner to a 3-voter group does not inflate write quorum
// (even when 1 of 3 existing voters is stopped, 2/3 voters still commit),
// enforces ErrLastVoter strictly on voters, and persists ConfState.Learners
// across compaction + full cluster reopen.
func TestSafekeeper_AddLearnerNoQuorumInflationAndPromote(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const (
		partID = "p-learner-no-inflate"
		epoch  = uint64(1)
	)
	tr := safekeeper.NewMemoryTransport(110)
	walDirs := map[uint64]string{
		1: filepath.Join(t.TempDir(), "n1"),
		2: filepath.Join(t.TempDir(), "n2"),
		3: filepath.Join(t.TempDir(), "n3"),
		4: filepath.Join(t.TempDir(), "n4"),
	}
	allAddrs := map[uint64]string{
		1: "127.0.0.1:19201",
		2: "127.0.0.1:19202",
		3: "127.0.0.1:19203",
		4: "127.0.0.1:19204",
	}

	openNode := func(nodeID uint64, join bool) *safekeeper.Loglet {
		wal, err := safekeeper.OpenDiskWALStore(walDirs[nodeID], safekeeper.DiskWALOptions{DisableSync: true})
		if err != nil {
			t.Fatalf("OpenDiskWALStore(%d): %v", nodeID, err)
		}
		cfg := safekeeper.Config{
			PartitionID:          partID,
			Epoch:                epoch,
			LocalNodeID:          nodeID,
			Join:                 join,
			TickInterval:         10 * time.Millisecond,
			ElectionTick:         5,
			HeartbeatTick:        1,
			QuiesceIdleTicks:     -1,
			MaxPromoteLagEntries: 4,
			Transport:            tr,
			PeerAddrs:            allAddrs,
			WALFactory:           func(uint64) safekeeper.WALStore { return wal },
		}
		if !join {
			cfg.NodeIDs = []uint64{1, 2, 3}
		}
		lg, err := safekeeper.NewClusterLoglet(cfg)
		if err != nil {
			_ = wal.Close()
			t.Fatalf("NewClusterLoglet(%d): %v", nodeID, err)
		}
		return lg
	}

	n1 := openNode(1, false)
	n2 := openNode(2, false)
	n3 := openNode(3, false)
	n4 := openNode(4, true)
	defer func() {
		if n1 != nil {
			_ = n1.Close()
		}
		if n2 != nil {
			_ = n2.Close()
		}
		if n3 != nil {
			_ = n3.Close()
		}
		if n4 != nil {
			_ = n4.Close()
		}
	}()

	if _, err := n1.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}
	mustAppendRecords(t, ctx, n1, partID, epoch, "seed", 1, 8)

	// Partition learner 4 BEFORE adding it, AND stop voter 3!
	// If node 4 were added as a voter (4 voters -> quorum 3), losing voter 3 +
	// partitioned node 4 would leave only 2/4 voters and STALL ALL WRITES!
	// With AddLearner, quorum stays 2/3 voters ({1, 2}) -> ZERO WRITE STALL!
	tr.Isolate(4)
	if err := n3.Close(); err != nil {
		t.Fatalf("close voter 3: %v", err)
	}
	n3 = nil

	if err := n1.AddLearner(ctx, 4, allAddrs[4]); err != nil {
		t.Fatalf("AddLearner(4) with voter 3 down and learner 4 partitioned: %v", err)
	}

	// Foreground commits MUST keep flowing with 2/3 voters ({1, 2}) alive!
	wms := mustAppendRecords(t, ctx, n1, partID, epoch, "no-quorum-inflation", 1, 10)
	lastIdx := wms[len(wms)-1].Index

	// PromoteLearner MUST fail closed with ErrLearnerLagging while node 4 is partitioned.
	if err := n1.PromoteLearner(ctx, 4, allAddrs[4]); !errors.Is(err, safekeeper.ErrLearnerLagging) {
		t.Fatalf("PromoteLearner(4) while partitioned = %v, want ErrLearnerLagging", err)
	}

	// Verify ConfState.Learners persists across snapshot compaction & full reopen!
	waitCompactBefore(t, ctx, n1, lastIdx-2)
	waitCompactBefore(t, ctx, n2, lastIdx-2)
	_ = n1.Close()
	_ = n2.Close()
	n1 = openNode(1, false)
	n2 = openNode(2, false)
	if _, err := n1.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader after reopen: %v", err)
	}
	reopenedMembers, err := n1.Members(ctx)
	if err != nil {
		t.Fatalf("Members after reopen: %v", err)
	}
	foundLearner4 := false
	for _, m := range reopenedMembers {
		if m.ID == 4 && m.IsLearner {
			foundLearner4 = true
		}
	}
	if !foundLearner4 {
		t.Fatalf("expected node 4 to remain persisted as learner after compaction+reopen, got %+v", reopenedMembers)
	}

	// Heal learner 4 -> catches up via snapshot + tail -> PromoteLearner succeeds -> RemoveNode(3) succeeds!
	tr.Heal()
	waitLearnerPromoted(t, ctx, n1, 4, allAddrs[4])
	if err := n1.RemoveNode(ctx, 3); err != nil {
		t.Fatalf("RemoveNode(3): %v", err)
	}
	finalMembers, err := n1.Members(ctx)
	if err != nil {
		t.Fatalf("final Members: %v", err)
	}
	assertMembersEqual(t, finalMembers, []safekeeper.Member{
		{ID: 1, Addr: allAddrs[1], IsLearner: false},
		{ID: 2, Addr: allAddrs[2], IsLearner: false},
		{ID: 4, Addr: allAddrs[4], IsLearner: false},
	})

	// Also verify ErrLastVoter counts strictly voters (1 voter + 1 learner).
	if err := n1.RemoveNode(ctx, 2); err != nil {
		t.Fatalf("RemoveNode(2): %v", err)
	}
	if err := n1.RemoveNode(ctx, 4); err != nil {
		t.Fatalf("RemoveNode(4): %v", err)
	}
	// Now only voter 1 remains. Add learner 5, then attempt to remove voter 1.
	if err := n1.AddLearner(ctx, 5, "127.0.0.1:19205"); err != nil {
		t.Fatalf("AddLearner(5): %v", err)
	}
	if err := n1.RemoveNode(ctx, 1); !errors.Is(err, safekeeper.ErrLastVoter) || !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("RemoveNode(last voter 1) with learner 5 present = %v, want ErrLastVoter + ErrInvalidConfig", err)
	}
	// Removing learner 5 while voter 1 remains MUST succeed.
	if err := n1.RemoveNode(ctx, 5); err != nil {
		t.Fatalf("RemoveNode(learner 5) failed: %v", err)
	}
}

// TestSafekeeper_FollowerForwardedPromoteLearnerRejections verifies Finding #5:
// invoking PromoteLearner on a verified non-leader follower propagates
// ErrLearnerLagging and ErrNotFound promptly from the live Raft leader via
// MsgReadIndexResp, and succeeds once the learner catches up.
func TestSafekeeper_FollowerForwardedPromoteLearnerRejections(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	const (
		partID = "p-follower-promote-fwd"
		epoch  = uint64(1)
	)
	tr := safekeeper.NewMemoryTransport(152)
	allAddrs := map[uint64]string{
		1: "127.0.0.1:19601",
		2: "127.0.0.1:19602",
		3: "127.0.0.1:19603",
		4: "127.0.0.1:19604",
	}
	openNode := func(id uint64, join bool) *safekeeper.Loglet {
		cfg := safekeeper.Config{
			PartitionID:          partID,
			Epoch:                epoch,
			LocalNodeID:          id,
			Join:                 join,
			TickInterval:         10 * time.Millisecond,
			ElectionTick:         5,
			HeartbeatTick:        1,
			QuiesceIdleTicks:     -1,
			MaxPromoteLagEntries: 2,
			Transport:            tr,
			PeerAddrs:            allAddrs,
			WALFactory:           func(uint64) safekeeper.WALStore { return safekeeper.NewMemoryWALStore() },
		}
		if !join {
			cfg.NodeIDs = []uint64{1, 2, 3}
		}
		lg, err := safekeeper.NewClusterLoglet(cfg)
		if err != nil {
			t.Fatalf("NewClusterLoglet(%d): %v", id, err)
		}
		return lg
	}

	nodes := map[uint64]*safekeeper.Loglet{
		1: openNode(1, false),
		2: openNode(2, false),
		3: openNode(3, false),
	}
	defer func() {
		for _, lg := range nodes {
			if lg != nil {
				_ = lg.Close()
			}
		}
	}()

	leadID, err := nodes[1].WaitLeader(ctx)
	if err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}
	mustAppendRecords(t, ctx, nodes[leadID], partID, epoch, "seed", 1, 6)

	// Add offline/partitioned learner 4 first.
	tr.Isolate(4)
	if err := nodes[leadID].AddLearner(ctx, 4, allAddrs[4]); err != nil {
		t.Fatalf("AddLearner(4): %v", err)
	}

	// Explicitly pick a verified non-leader follower (follower.LeaderID() != 0 && != id).
	var (
		followerID uint64
		follower   *safekeeper.Loglet
	)
	deadline := time.Now().Add(5 * time.Second)
	for follower == nil && time.Now().Before(deadline) {
		for _, id := range []uint64{1, 2, 3} {
			curLead := nodes[id].LeaderID()
			if curLead != 0 && curLead != id {
				followerID = id
				follower = nodes[id]
				break
			}
		}
		if follower == nil {
			time.Sleep(15 * time.Millisecond)
		}
	}
	if follower == nil {
		t.Fatalf("failed to find verified non-leader follower")
	}

	// 1. Follower-forwarded PromoteLearner on offline learner 4 MUST fail
	// promptly with ErrLearnerLagging (not context.DeadlineExceeded!).
	lagStart := time.Now()
	lagCtx, lagCancel := context.WithTimeout(ctx, 2*time.Second)
	lagErr := follower.PromoteLearner(lagCtx, 4, allAddrs[4])
	lagCancel()
	if !errors.Is(lagErr, safekeeper.ErrLearnerLagging) {
		t.Fatalf("follower %d (leader=%d) PromoteLearner(4 offline) = %v, want ErrLearnerLagging", followerID, follower.LeaderID(), lagErr)
	}
	if elapsed := time.Since(lagStart); elapsed > 1*time.Second {
		t.Fatalf("follower-forwarded ErrLearnerLagging took too long (%s); expected prompt MsgReadIndexResp rejection", elapsed)
	}

	// 2. Follower-forwarded PromoteLearner on unknown node 99 MUST return ErrNotFound promptly.
	nfErr := follower.PromoteLearner(ctx, 99)
	if !errors.Is(nfErr, safekeeper.ErrNotFound) {
		t.Fatalf("follower %d PromoteLearner(99) = %v, want ErrNotFound", followerID, nfErr)
	}

	// 3. Bring learner 4 online, heal, and verify follower-forwarded PromoteLearner succeeds!
	nodes[4] = openNode(4, true)
	tr.Heal()
	waitLearnerPromoted(t, ctx, follower, 4, allAddrs[4])

	members, err := follower.Members(ctx)
	if err != nil {
		t.Fatalf("Members after follower-forwarded promote: %v", err)
	}
	foundVoter4 := false
	for _, m := range members {
		if m.ID == 4 && !m.IsLearner {
			foundVoter4 = true
		}
	}
	if !foundVoter4 {
		t.Fatalf("expected node 4 promoted to voter via follower %d, got %+v", followerID, members)
	}
}

type throttledJoinTransport struct {
	base           *safekeeper.MemoryTransport
	throttledID    uint64
	throttleDelay  time.Duration
	blockThrottled atomic.Bool
}

func (t *throttledJoinTransport) Register(nodeID uint64, h safekeeper.MessageHandler) {
	t.base.Register(nodeID, h)
}

func (t *throttledJoinTransport) Unregister(nodeID uint64) {
	t.base.Unregister(nodeID)
}

func (t *throttledJoinTransport) Send(ctx context.Context, msg *raftpb.Message) error {
	if msg != nil && (msg.GetTo() == t.throttledID || msg.GetFrom() == t.throttledID) {
		if t.blockThrottled.Load() {
			return nil
		}
		if t.throttleDelay > 0 {
			go func(m *raftpb.Message) {
				time.Sleep(t.throttleDelay)
				_ = t.base.Send(context.Background(), m)
			}(msg)
			return nil
		}
	}
	return t.base.Send(ctx, msg)
}

// BenchmarkSafekeeper_AppendDuringThrottledJoin compares foreground Append p50/p99
// latency on a 3-voter Safekeeper group (with 1 voter temporarily down) while a
// 4th replica joins over a slow/throttled link:
//   - Baseline_3Voters: 3 voters (1 down, 2/3 alive), no joiner
//   - DirectAddVoter_Throttled4th: direct AddVoter inflates quorum 2/3 -> 3/4,
//     forcing every foreground Append to wait on the throttled 4th node
//   - AddLearner_Throttled4th: AddLearner keeps voter quorum at 2/3, achieving
//     zero quorum-stall p99 spike while the learner catches up in the background.
func BenchmarkSafekeeper_AppendDuringThrottledJoin(b *testing.B) {
	const throttleDelay = 12 * time.Millisecond

	runMode := func(b *testing.B, mode string) {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()

		const (
			partID = "bench-learner-join"
			epoch  = uint64(1)
		)
		baseTr := safekeeper.NewMemoryTransport(109)
		tr := &throttledJoinTransport{
			base:          baseTr,
			throttledID:   4,
			throttleDelay: throttleDelay,
		}
		allAddrs := map[uint64]string{
			1: "127.0.0.1:19501",
			2: "127.0.0.1:19502",
			3: "127.0.0.1:19503",
			4: "127.0.0.1:19504",
		}
		openMemNode := func(id uint64, join bool) *safekeeper.Loglet {
			cfg := safekeeper.Config{
				PartitionID:      partID,
				Epoch:            epoch,
				LocalNodeID:      id,
				Join:             join,
				TickInterval:     5 * time.Millisecond,
				ElectionTick:     5,
				HeartbeatTick:    1,
				QuiesceIdleTicks: -1,
				Transport:        tr,
				PeerAddrs:        allAddrs,
				WALFactory:       func(uint64) safekeeper.WALStore { return safekeeper.NewMemoryWALStore() },
			}
			if !join {
				cfg.NodeIDs = []uint64{1, 2, 3}
			}
			lg, err := safekeeper.NewClusterLoglet(cfg)
			if err != nil {
				b.Fatalf("NewClusterLoglet(%d): %v", id, err)
			}
			return lg
		}

		n1 := openMemNode(1, false)
		n2 := openMemNode(2, false)
		n3 := openMemNode(3, false)
		n4 := openMemNode(4, true)
		defer func() {
			_ = n1.Close()
			_ = n2.Close()
			if n3 != nil {
				_ = n3.Close()
			}
			_ = n4.Close()
		}()

		if _, err := n1.WaitLeader(ctx); err != nil {
			b.Fatalf("WaitLeader: %v", err)
		}
		// Seed initial commits, then take voter 3 offline to simulate replacing
		// a failed voter while a 4th replica joins over a slow link.
		for i := 0; i < 4; i++ {
			if _, err := n1.Append(ctx, replication.CommandEnvelope{
				Watermark: replication.Watermark{PartitionID: partID, Epoch: epoch},
				Payload:   []byte(fmt.Sprintf("seed-%d", i)),
			}); err != nil {
				b.Fatalf("seed Append: %v", err)
			}
		}
		_ = n3.Close()
		n3 = nil

		switch mode {
		case "DirectAddVoter_Throttled4th":
			if err := n1.AddVoter(ctx, 4, allAddrs[4]); err != nil {
				b.Fatalf("AddVoter(4): %v", err)
			}
		case "AddLearner_Throttled4th":
			if err := n1.AddLearner(ctx, 4, allAddrs[4]); err != nil {
				b.Fatalf("AddLearner(4): %v", err)
			}
		}

		latencies := make([]time.Duration, 0, b.N)
		var mu sync.Mutex
		payload := make([]byte, 256)
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			t0 := time.Now()
			if _, err := n1.Append(ctx, replication.CommandEnvelope{
				Watermark: replication.Watermark{PartitionID: partID, Epoch: epoch},
				Payload:   payload,
			}); err != nil {
				b.Fatalf("Append(%d): %v", i, err)
			}
			mu.Lock()
			latencies = append(latencies, time.Since(t0))
			mu.Unlock()
		}
		b.StopTimer()

		if len(latencies) > 0 {
			slices.Sort(latencies)
			p50 := latencies[len(latencies)/2]
			p99Idx := (len(latencies)*99+99)/100 - 1
			if p99Idx < 0 {
				p99Idx = 0
			}
			if p99Idx >= len(latencies) {
				p99Idx = len(latencies) - 1
			}
			p99 := latencies[p99Idx]
			b.ReportMetric(float64(p50.Microseconds()), "p50_us/op")
			b.ReportMetric(float64(p99.Microseconds()), "p99_us/op")
			b.ReportMetric(float64(latencies[len(latencies)-1].Microseconds()), "max_us/op")
		}
	}

	b.Run("Baseline_3Voters", func(b *testing.B) { runMode(b, "Baseline_3Voters") })
	b.Run("DirectAddVoter_Throttled4th", func(b *testing.B) { runMode(b, "DirectAddVoter_Throttled4th") })
	b.Run("AddLearner_Throttled4th", func(b *testing.B) { runMode(b, "AddLearner_Throttled4th") })
}

package safekeeper

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/realworld"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
	"treedb.dev/replication"
)

func mustMarshalCCV2Entry(t *testing.T, idx uint64, typ raftpb.ConfChangeType, nodeID uint64, ctxPayload confChangeContext) *raftpb.Entry {
	t.Helper()
	rawCtx, err := encodeConfChangeContext(ctxPayload)
	if err != nil {
		t.Fatalf("encodeConfChangeContext(idx=%d): %v", idx, err)
	}
	cc := &raftpb.ConfChangeV2{
		Transition: raftpb.ConfChangeTransitionAuto.Enum(),
		Changes: []*raftpb.ConfChangeSingle{
			{
				Type:   typ.Enum(),
				NodeId: proto.Uint64(nodeID),
			},
		},
		Context: rawCtx,
	}
	rawCC, err := proto.Marshal(cc)
	if err != nil {
		t.Fatalf("marshal ConfChangeV2(idx=%d): %v", idx, err)
	}
	return &raftpb.Entry{
		Term:  proto.Uint64(1),
		Index: proto.Uint64(idx),
		Type:  raftpb.EntryConfChangeV2.Enum(),
		Data:  rawCC,
	}
}

func TestSafekeeper_ConfChange_SeenConfOpsDeterministicAcrossCompaction(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const (
		partID            = "cc-seen-ops-det"
		epoch      uint64 = 1
		oldestHuge uint64 = math.MaxUint64 - 1 // Oldest op with huge numeric ID -> must evict deterministically
		dupOpID    uint64 = 7                  // Small numeric opID within 4096-op window -> must stay & suppress retry
		invOpID    uint64 = 8                  // Intervening RemoveNode(4)
		newestTiny uint64 = 5                  // Newest op with tiny numeric ID -> must stay
		earlyOps          = 100                // Pushes oldestHuge past maxSeenConfOps
		recentOps         = maxSeenConfOps - 10
	)

	bootCC, err := proto.Marshal(&raftpb.ConfChange{
		Type:   raftpb.ConfChangeAddNode.Enum(),
		NodeId: proto.Uint64(1),
	})
	if err != nil {
		t.Fatalf("marshal bootstrap CC: %v", err)
	}

	// Build a deterministic log with > maxSeenConfOps committed conf changes:
	//   1: bootstrap AddNode(1)
	//   2: UpdateNode(1) [opID=oldestHuge] (evicted once len > maxSeenConfOps)
	//   3..(2+earlyOps): UpdateNode(1) [early filler ops]
	//   dupIdx: AddNode(4, "addr4") [opID=dupOpID]
	//   invIdx: RemoveNode(4) [opID=invOpID] (intervening inverse change)
	//   recent filler ops (last has opID=newestTiny, addr="127.0.0.1:49999")
	//   compactIdx: EntryNormal no-op
	//   retryIdx: duplicate retry AddNode(4, "addr4") [opID=dupOpID]
	var entries []*raftpb.Entry
	nextIdx := uint64(1)
	entries = append(entries, &raftpb.Entry{
		Term:  proto.Uint64(1),
		Index: proto.Uint64(nextIdx),
		Type:  raftpb.EntryConfChange.Enum(),
		Data:  bootCC,
	})
	nextIdx++

	entries = append(entries, mustMarshalCCV2Entry(t, nextIdx, raftpb.ConfChangeUpdateNode, 1, confChangeContext{
		OpID:        oldestHuge,
		NodeID:      1,
		Addr:        "127.0.0.1:40001",
		PartitionID: partID,
		Epoch:       epoch,
	}))
	nextIdx++

	for i := 0; i < earlyOps; i++ {
		entries = append(entries, mustMarshalCCV2Entry(t, nextIdx, raftpb.ConfChangeUpdateNode, 1, confChangeContext{
			OpID:        uint64(50_000 + i),
			NodeID:      1,
			Addr:        "127.0.0.1:40001",
			PartitionID: partID,
			Epoch:       epoch,
		}))
		nextIdx++
	}

	dupCommitIdx := nextIdx
	entries = append(entries, mustMarshalCCV2Entry(t, nextIdx, raftpb.ConfChangeAddNode, 4, confChangeContext{
		OpID:        dupOpID,
		NodeID:      4,
		Addr:        "127.0.0.1:40004",
		PartitionID: partID,
		Epoch:       epoch,
	}))
	nextIdx++

	entries = append(entries, mustMarshalCCV2Entry(t, nextIdx, raftpb.ConfChangeRemoveNode, 4, confChangeContext{
		OpID:        invOpID,
		NodeID:      4,
		PartitionID: partID,
		Epoch:       epoch,
	}))
	nextIdx++

	var newestCommitIdx uint64
	for i := 0; i < recentOps; i++ {
		opID := uint64(100_000 + i)
		addr := "127.0.0.1:40001"
		if i == recentOps-1 {
			opID = newestTiny
			addr = "127.0.0.1:49999"
			newestCommitIdx = nextIdx
		}
		entries = append(entries, mustMarshalCCV2Entry(t, nextIdx, raftpb.ConfChangeUpdateNode, 1, confChangeContext{
			OpID:        opID,
			NodeID:      1,
			Addr:        addr,
			PartitionID: partID,
			Epoch:       epoch,
		}))
		nextIdx++
	}

	compactIdx := nextIdx
	entries = append(entries, &raftpb.Entry{
		Term:  proto.Uint64(1),
		Index: proto.Uint64(compactIdx),
		Type:  raftpb.EntryNormal.Enum(),
	})
	nextIdx++

	retryIdx := nextIdx
	entries = append(entries, mustMarshalCCV2Entry(t, retryIdx, raftpb.ConfChangeAddNode, 4, confChangeContext{
		OpID:        dupOpID,
		NodeID:      4,
		Addr:        "127.0.0.1:40004",
		PartitionID: partID,
		Epoch:       epoch,
	}))

	hs := &raftpb.HardState{
		Term:   proto.Uint64(1),
		Vote:   proto.Uint64(1),
		Commit: proto.Uint64(retryIdx),
	}

	seedWAL := func(dir string) {
		t.Helper()
		w, err := OpenDiskWALStore(dir, DiskWALOptions{DisableSync: true})
		if err != nil {
			t.Fatalf("OpenDiskWALStore(%s): %v", dir, err)
		}
		if err := w.Save(hs, nil, entries); err != nil {
			_ = w.Close()
			t.Fatalf("wal.Save(%s): %v", dir, err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("wal.Close(%s): %v", dir, err)
		}
	}

	openLoglet := func(dir string) *Loglet {
		t.Helper()
		w, err := OpenDiskWALStore(dir, DiskWALOptions{DisableSync: true})
		if err != nil {
			t.Fatalf("OpenDiskWALStore(reopen %s): %v", dir, err)
		}
		sk, err := NewClusterLoglet(Config{
			PartitionID:   partID,
			Epoch:         epoch,
			NodeIDs:       []uint64{1},
			LocalNodeID:   1,
			TickInterval:  10 * time.Millisecond,
			ElectionTick:  8,
			HeartbeatTick: 1,
			Transport:     NewMemoryTransport(808),
			WALFactory:    func(uint64) WALStore { return w },
		})
		if err != nil {
			_ = w.Close()
			t.Fatalf("NewClusterLoglet(%s): %v", dir, err)
		}
		return sk
	}

	// Replica A: compacts at compactIdx and restarts from compacted DiskWALStore.
	dirA := filepath.Join(t.TempDir(), "replica-a")
	seedWAL(dirA)
	skA1 := openLoglet(dirA)
	if _, err := skA1.WaitLeader(ctx); err != nil {
		_ = skA1.Close()
		t.Fatalf("skA1.WaitLeader: %v", err)
	}
	if err := skA1.CompactBefore(ctx, compactIdx); err != nil {
		_ = skA1.Close()
		t.Fatalf("skA1.CompactBefore(%d): %v", compactIdx, err)
	}
	if err := skA1.Close(); err != nil {
		t.Fatalf("skA1.Close: %v", err)
	}

	// Inspect Replica A's persisted snapshot metadata directly.
	wCheckA, err := OpenDiskWALStore(dirA, DiskWALOptions{DisableSync: true})
	if err != nil {
		t.Fatalf("OpenDiskWALStore(check A): %v", err)
	}
	stA, err := wCheckA.Load()
	_ = wCheckA.Close()
	if err != nil {
		t.Fatalf("wCheckA.Load: %v", err)
	}
	metaA, err := decodeSnapshotMeta(stA.Snapshot.GetData())
	if err != nil {
		t.Fatalf("decodeSnapshotMeta(A): %v", err)
	}
	snapOpsA := confOpIndexMap(metaA)
	if len(snapOpsA) != maxSeenConfOps {
		t.Fatalf("snapshot seenConfOps len = %d, want %d", len(snapOpsA), maxSeenConfOps)
	}
	if idx, ok := snapOpsA[dupOpID]; !ok || idx != dupCommitIdx {
		t.Fatalf("expected dupOpID=%d (commitIdx=%d) in snapshot, got ok=%v idx=%d", dupOpID, dupCommitIdx, ok, idx)
	}
	if idx, ok := snapOpsA[newestTiny]; !ok || idx != newestCommitIdx {
		t.Fatalf("expected newestTiny=%d (commitIdx=%d) in snapshot, got ok=%v idx=%d", newestTiny, newestCommitIdx, ok, idx)
	}
	if _, ok := snapOpsA[oldestHuge]; ok {
		t.Fatalf("expected oldestHuge=%d evicted deterministically by commit index", oldestHuge)
	}

	// Reopen Replica A (compacted) and open Replica B (never compacted).
	skA2 := openLoglet(dirA)
	defer func() { _ = skA2.Close() }()
	dirB := filepath.Join(t.TempDir(), "replica-b")
	seedWAL(dirB)
	skB := openLoglet(dirB)
	defer func() { _ = skB.Close() }()

	if _, err := skA2.WaitLeader(ctx); err != nil {
		t.Fatalf("skA2.WaitLeader: %v", err)
	}
	if _, err := skB.WaitLeader(ctx); err != nil {
		t.Fatalf("skB.WaitLeader: %v", err)
	}

	wantMembers := []Member{{ID: 1, Addr: "127.0.0.1:49999"}}
	gotA, err := skA2.Members(ctx)
	if err != nil {
		t.Fatalf("skA2.Members: %v", err)
	}
	gotB, err := skB.Members(ctx)
	if err != nil {
		t.Fatalf("skB.Members: %v", err)
	}
	if !slices.Equal(gotA, wantMembers) || !slices.Equal(gotB, wantMembers) {
		t.Fatalf("Members mismatch: A=%+v B=%+v want=%+v", gotA, gotB, wantMembers)
	}

	// Verify Replica A (compacted + restarted) and Replica B (uncompacted) hold
	// bit-for-bit identical seenConfOps maps by snapshotting both at retryIdx.
	if err := skA2.CompactBefore(ctx, retryIdx); err != nil {
		t.Fatalf("skA2.CompactBefore(retryIdx): %v", err)
	}
	if err := skB.CompactBefore(ctx, retryIdx); err != nil {
		t.Fatalf("skB.CompactBefore(retryIdx): %v", err)
	}
	_ = skA2.Close()
	_ = skB.Close()

	loadSnapOps := func(dir string) map[uint64]uint64 {
		t.Helper()
		w, err := OpenDiskWALStore(dir, DiskWALOptions{DisableSync: true})
		if err != nil {
			t.Fatalf("OpenDiskWALStore(%s): %v", dir, err)
		}
		st, err := w.Load()
		_ = w.Close()
		if err != nil {
			t.Fatalf("Load(%s): %v", dir, err)
		}
		meta, err := decodeSnapshotMeta(st.Snapshot.GetData())
		if err != nil {
			t.Fatalf("decodeSnapshotMeta(%s): %v", dir, err)
		}
		return confOpIndexMap(meta)
	}
	opsA := loadSnapOps(dirA)
	opsB := loadSnapOps(dirB)
	if !maps.Equal(opsA, opsB) {
		t.Fatalf("compacted vs uncompacted seenConfOps diverged: len(A)=%d len(B)=%d", len(opsA), len(opsB))
	}
}

type mockPeerUpdater struct {
	mu          sync.Mutex
	peers       map[uint64]string
	failNextAdd map[uint64]int
	failNextRem map[uint64]int
	addAttempts int
	remAttempts int
}

func newMockPeerUpdater() *mockPeerUpdater {
	return &mockPeerUpdater{
		peers:       make(map[uint64]string),
		failNextAdd: make(map[uint64]int),
		failNextRem: make(map[uint64]int),
	}
}

func (m *mockPeerUpdater) AddPeer(nodeID uint64, addr string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.addAttempts++
	if rem := m.failNextAdd[nodeID]; rem > 0 {
		m.failNextAdd[nodeID] = rem - 1
		return errors.New("injected AddPeer failure")
	}
	m.peers[nodeID] = addr
	return nil
}

func (m *mockPeerUpdater) RemovePeer(nodeID uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.remAttempts++
	if rem := m.failNextRem[nodeID]; rem > 0 {
		m.failNextRem[nodeID] = rem - 1
		return errors.New("injected RemovePeer failure")
	}
	delete(m.peers, nodeID)
	return nil
}

func (m *mockPeerUpdater) get(nodeID uint64) (string, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	addr, ok := m.peers[nodeID]
	return addr, ok
}

func TestSafekeeper_ConfChange_ProvisionalRollbackPreservesConcurrentlyCommittedRoute(t *testing.T) {
	pu := newMockPeerUpdater()
	l := &Loglet{
		peerUpdater:         pu,
		committedRoutes:     make(map[uint64]string),
		appliedRoutesByNode: make(map[uint64]map[uint64]string),
		provisionalRoutes:   make(map[uint64]provisionalPeerRoute),
	}

	// 1. Concurrent race between rollback of op1 and commit of peer 4:
	// regardless of scheduling order, peer 4's committed route MUST survive!
	for iter := 0; iter < 200; iter++ {
		nodeID := uint64(100 + iter)
		op1 := uint64(1000 + iter)
		added, err := l.beginProvisionalPeerRoute(op1, nodeID, "127.0.0.1:60004")
		if err != nil || !added {
			t.Fatalf("iter %d beginProvisionalPeerRoute: added=%v err=%v", iter, added, err)
		}
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			l.commitPeerRouteAdd(1, nodeID, "127.0.0.1:60004", pu, false)
		}()
		go func() {
			defer wg.Done()
			l.rollbackProvisionalPeerRoute(op1, nodeID)
		}()
		wg.Wait()

		if addr, ok := pu.get(nodeID); !ok || addr != "127.0.0.1:60004" {
			t.Fatalf("iter %d: committed route lost under concurrent rollback: got (%q, %v)", iter, addr, ok)
		}
	}

	// 2. Stale rollback for op1 MUST NOT clobber a newer provisional route op2.
	const peerID uint64 = 999
	if added, err := l.beginProvisionalPeerRoute(1, peerID, "127.0.0.1:60001"); err != nil || !added {
		t.Fatalf("beginProvisionalPeerRoute(op1): added=%v err=%v", added, err)
	}
	if added, err := l.beginProvisionalPeerRoute(2, peerID, "127.0.0.1:60002"); err != nil || !added {
		t.Fatalf("beginProvisionalPeerRoute(op2): added=%v err=%v", added, err)
	}
	l.rollbackProvisionalPeerRoute(1, peerID)
	if addr, ok := pu.get(peerID); !ok || addr != "127.0.0.1:60002" {
		t.Fatalf("stale op1 rollback clobbered active op2 provisional route: got (%q, %v)", addr, ok)
	}
	l.rollbackProvisionalPeerRoute(2, peerID)
	if _, ok := pu.get(peerID); ok {
		t.Fatalf("active op2 rollback failed to clear uncommitted provisional route")
	}
}

func TestSafekeeper_ConfChange_PerUpdaterRouteRetryConvergence(t *testing.T) {
	u1 := newMockPeerUpdater()
	u2 := newMockPeerUpdater()
	u1.failNextAdd[4] = 1
	u1.failNextRem[4] = 1

	l := &Loglet{
		committedRoutes:      make(map[uint64]string),
		appliedRoutesByNode:  map[uint64]map[uint64]string{1: {}, 2: {}},
		scopedUpdaters:       make(map[uint64]PeerUpdater),
		scopedInstalledPeers: make(map[uint64]map[uint64]struct{}),
		provisionalRoutes:    make(map[uint64]provisionalPeerRoute),
	}

	// Phase 1 (Add): updater 1 fails once while updater 2 succeeds.
	// peerRouteRetryPending MUST stay true until updater 1 also converges!
	l.commitPeerRouteAdd(1, 4, "127.0.0.1:60004", u1, true)
	if !l.peerRouteRetryPending.Load() {
		t.Fatalf("expected peerRouteRetryPending=true after u1 AddPeer failure")
	}
	l.commitPeerRouteAdd(2, 4, "127.0.0.1:60004", u2, true)
	if !l.peerRouteRetryPending.Load() {
		t.Fatalf("expected peerRouteRetryPending to remain true after u2 succeeded while u1 still lagged")
	}
	if _, ok := u1.get(4); ok {
		t.Fatalf("expected u1 not to have peer 4 before retry")
	}
	if addr, ok := u2.get(4); !ok || addr != "127.0.0.1:60004" {
		t.Fatalf("expected u2 to have peer 4, got (%q, %v)", addr, ok)
	}

	// Reconciling u2 alone must NOT clear peerRouteRetryPending while u1 lags.
	l.reconcileCommittedPeerRoutes(2, u2, true)
	if !l.peerRouteRetryPending.Load() {
		t.Fatalf("reconciling already-converged u2 prematurely cleared peerRouteRetryPending")
	}

	// Reconciling u1 succeeds and clears peerRouteRetryPending.
	l.reconcileCommittedPeerRoutes(1, u1, true)
	if l.peerRouteRetryPending.Load() {
		t.Fatalf("expected peerRouteRetryPending=false after both u1 and u2 converged on add")
	}
	if addr, ok := u1.get(4); !ok || addr != "127.0.0.1:60004" {
		t.Fatalf("expected u1 to converge to peer 4 addr, got (%q, %v)", addr, ok)
	}

	// Phase 2 (Remove): updater 1 fails RemovePeer once while updater 2 succeeds.
	l.commitPeerRouteRemove(1, 4, u1, true)
	if !l.peerRouteRetryPending.Load() {
		t.Fatalf("expected peerRouteRetryPending=true after u1 RemovePeer failure")
	}
	l.commitPeerRouteRemove(2, 4, u2, true)
	if !l.peerRouteRetryPending.Load() {
		t.Fatalf("expected peerRouteRetryPending to remain true after u2 removed peer 4 while u1 failed")
	}
	if _, ok := u2.get(4); ok {
		t.Fatalf("expected u2 to have removed peer 4")
	}
	if _, ok := u1.get(4); !ok {
		t.Fatalf("expected u1 to still hold peer 4 before removal retry")
	}

	// Reconciling u1 completes removal and clears peerRouteRetryPending.
	l.reconcileCommittedPeerRoutes(1, u1, true)
	if l.peerRouteRetryPending.Load() {
		t.Fatalf("expected peerRouteRetryPending=false after both u1 and u2 converged on remove")
	}
	if _, ok := u1.get(4); ok {
		t.Fatalf("expected u1 to have removed peer 4 after reconciliation")
	}

	// Phase 3 (Race check): concurrent add/reconcile across both updaters.
	var wg sync.WaitGroup
	for iter := 0; iter < 50; iter++ {
		id := uint64(500 + iter)
		addr := fmt.Sprintf("127.0.0.1:%d", 61000+iter)
		u1.mu.Lock()
		u1.failNextAdd[id] = 1
		u1.mu.Unlock()
		wg.Add(2)
		go func() {
			defer wg.Done()
			l.commitPeerRouteAdd(1, id, addr, u1, true)
			l.reconcileCommittedPeerRoutes(1, u1, true)
		}()
		go func() {
			defer wg.Done()
			l.commitPeerRouteAdd(2, id, addr, u2, true)
			l.reconcileCommittedPeerRoutes(2, u2, true)
		}()
		wg.Wait()
		if got, ok := u1.get(id); !ok || got != addr {
			t.Fatalf("concurrent iter %d: u1 missing peer %d, got (%q, %v)", iter, id, got, ok)
		}
		if got, ok := u2.get(id); !ok || got != addr {
			t.Fatalf("concurrent iter %d: u2 missing peer %d, got (%q, %v)", iter, id, got, ok)
		}
	}
}

func TestSafekeeper_ConfChange_SubmitHonorsContextCancellation(t *testing.T) {
	// Create a dummy skNode whose single worker inbox is full and never drained
	// to prove submitConfChangeToNode respects ctx.Done() instead of hanging.
	rw := realworld.Default()
	w := &skWorker{
		inbox:  dst.MakeChan[skCmd](rw, 1),
		stopCh: dst.MakeChan[struct{}](rw, 0),
		doneCh: dst.MakeChan[struct{}](rw, 0),
	}
	w.inbox.Send(skCmd{kind: skCmdWake}) // Fill inbox completely.

	node := &skNode{
		id:      1,
		world:   rw,
		workers: []*skWorker{w},
	}
	binding := &skNodeBinding{
		node:     node,
		id:       1,
		groupKey: "p1#1",
		doneCh:   dst.MakeChan[struct{}](rw, 0),
	}
	l := &Loglet{
		groupKey: "p1#1",
	}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := l.submitConfChangeToNode(ctx, binding, noopConfChangeV2())
	elapsed := time.Since(start)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("submitConfChangeToNode(full inbox) err=%v, want context.DeadlineExceeded", err)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("submitConfChangeToNode blocked for %v past 50ms ctx deadline", elapsed)
	}
}

func TestSafekeeper_ConfChange_RetainedRecordPropIDRestoredBeyondSeenOutcomeCap(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	const (
		partID         = "cc-retained-propid-restore"
		epoch          = uint64(1)
		retainedPropID = uint64(0xdeadbeef12345678)
		retainedIdx    = uint64(15)
		snapIdx        = uint64(20)
	)

	// Build a snapshot meta whose SeenOutcomes is filled to maxCompactedSeenProps
	// with OTHER proposal IDs (simulating retainedPropID being evicted from the
	// bounded SeenOutcomes table), while RetainedRecords carries retainedPropID.
	outcomes := make([]snapshotPropOutcome, maxCompactedSeenProps)
	for i := 0; i < maxCompactedSeenProps; i++ {
		outcomes[i] = snapshotPropOutcome{
			PropID: uint64(i + 1),
			Term:   2,
			Index:  uint64(100 + i),
		}
	}
	meta := safekeeperSnapshotMeta{
		Version:            safekeeperSnapshotMetaVersion,
		PartitionID:        partID,
		Epoch:              epoch,
		CompactedIndex:     10,
		LastMemberAddIndex: snapIdx,
		SeenOutcomes:       outcomes,
		RetainedRecords: []snapshotRetainedRecord{
			{
				PropID:         retainedPropID,
				Term:           2,
				Index:          retainedIdx,
				IdempotencyKey: []byte("retained-k"),
				Payload:        []byte("retained-v"),
			},
		},
		MemberAddrs: map[uint64]string{1: "127.0.0.1:68001"},
	}

	// 1. Direct check: propOutcomeMap restores retainedPropID from RetainedRecords.
	restored := propOutcomeMap(meta, partID, epoch)
	wm, ok := restored[retainedPropID]
	if !ok {
		t.Fatalf("propOutcomeMap did not restore retainedPropID %x from RetainedRecords", retainedPropID)
	}
	if wm.PartitionID != partID || wm.Epoch != epoch || wm.Term != 2 || wm.Index != retainedIdx {
		t.Fatalf("restored watermark = %+v, want (part=%s epoch=%d term=2 idx=%d)", wm, partID, epoch, retainedIdx)
	}

	// 2. End-to-end WAL reload check: seed a DiskWALStore with a snapshot where
	// retainedPropID exists ONLY in RetainedRecords (absent from SeenOutcomes/
	// SeenProps) plus a duplicate retry entry at snapIdx+1 carrying retainedPropID.
	// Reloading the Loglet MUST deduplicate the retry so ReadRange(11) returns
	// only the original retained record at retainedIdx!
	smallMeta := safekeeperSnapshotMeta{
		Version:            safekeeperSnapshotMetaVersion,
		PartitionID:        partID,
		Epoch:              epoch,
		CompactedIndex:     10,
		LastMemberAddIndex: snapIdx,
		LastCmdWM:          wm,
		RetainedRecords:    meta.RetainedRecords,
		MemberAddrs:        map[uint64]string{1: "127.0.0.1:68001"},
	}
	snapBytes, err := encodeSnapshotMeta(smallMeta)
	if err != nil {
		t.Fatalf("encodeSnapshotMeta: %v", err)
	}
	dupFrame, err := encodeCommandFrame(retainedPropID, replication.CommandEnvelope{
		Watermark:      replication.Watermark{PartitionID: partID, Epoch: epoch},
		IdempotencyKey: "retained-k",
		Payload:        []byte("retained-v"),
	})
	if err != nil {
		t.Fatalf("encodeCommandFrame: %v", err)
	}

	dir := t.TempDir()
	w, err := OpenDiskWALStore(dir, DiskWALOptions{DisableSync: true})
	if err != nil {
		t.Fatalf("OpenDiskWALStore: %v", err)
	}
	snap := &raftpb.Snapshot{
		Data: snapBytes,
		Metadata: &raftpb.SnapshotMetadata{
			Index:     proto.Uint64(snapIdx),
			Term:      proto.Uint64(2),
			ConfState: &raftpb.ConfState{Voters: []uint64{1}},
		},
	}
	dupEntry := &raftpb.Entry{
		Term:  proto.Uint64(2),
		Index: proto.Uint64(snapIdx + 1),
		Type:  raftpb.EntryNormal.Enum(),
		Data:  dupFrame,
	}
	hs := &raftpb.HardState{
		Term:   proto.Uint64(2),
		Vote:   proto.Uint64(1),
		Commit: proto.Uint64(snapIdx + 1),
	}
	if err := w.Save(hs, snap, []*raftpb.Entry{dupEntry}); err != nil {
		_ = w.Close()
		t.Fatalf("WAL.Save: %v", err)
	}
	_ = w.Close()

	w2, err := OpenDiskWALStore(dir, DiskWALOptions{DisableSync: true})
	if err != nil {
		t.Fatalf("reopen DiskWALStore: %v", err)
	}
	sk, err := NewClusterLoglet(Config{
		PartitionID:   partID,
		Epoch:         epoch,
		NodeIDs:       []uint64{1},
		LocalNodeID:   1,
		TickInterval:  10 * time.Millisecond,
		ElectionTick:  8,
		HeartbeatTick: 1,
		Transport:     NewMemoryTransport(812),
		WALFactory:    func(uint64) WALStore { return w2 },
	})
	if err != nil {
		_ = w2.Close()
		t.Fatalf("NewClusterLoglet: %v", err)
	}
	defer func() { _ = sk.Close() }()

	if _, err := sk.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}
	recs, err := sk.ReadRange(ctx, 11, 0)
	if err != nil {
		t.Fatalf("ReadRange(11): %v", err)
	}
	if len(recs) != 1 || recs[0].Watermark.Index != retainedIdx {
		t.Fatalf("expected duplicate retry to be deduplicated leaving 1 record at index %d; got %d records: %+v",
			retainedIdx, len(recs), recs)
	}
}

func TestSafekeeper_ConfChange_ExactTransferSnapshotBudgetProjection(t *testing.T) {
	const (
		partID = "cc-exact-budget"
		epoch  = uint64(1)
	)

	storage := raft.NewMemoryStorage()
	initSnapMeta := safekeeperSnapshotMeta{
		Version:        safekeeperSnapshotMetaVersion,
		PartitionID:    partID,
		Epoch:          epoch,
		CompactedIndex: 10,
		MemberAddrs:    map[uint64]string{1: "127.0.0.1:70001"},
	}
	initSnapBytes, err := encodeSnapshotMeta(initSnapMeta)
	if err != nil {
		t.Fatalf("encodeSnapshotMeta: %v", err)
	}
	initCS := &raftpb.ConfState{Voters: []uint64{1, 2, 3}}
	if err := storage.ApplySnapshot(&raftpb.Snapshot{
		Data: initSnapBytes,
		Metadata: &raftpb.SnapshotMetadata{
			Index:     proto.Uint64(10),
			Term:      proto.Uint64(2),
			ConfState: initCS,
		},
	}); err != nil {
		t.Fatalf("ApplySnapshot: %v", err)
	}

	// Add 2 pending UNAPPLIED commands in g.storage at indices 11 and 12 (so
	// SeenOutcomes, LastCmdWM, and RetainedRecords all change when they apply).
	frame11, err := encodeCommandFrame(11001, replication.CommandEnvelope{
		Watermark:      replication.Watermark{PartitionID: partID, Epoch: epoch},
		IdempotencyKey: "k-11",
		Payload:        []byte("payload-eleven-0123456789"),
	})
	if err != nil {
		t.Fatalf("encodeCommandFrame(11): %v", err)
	}
	frame12, err := encodeCommandFrame(12002, replication.CommandEnvelope{
		Watermark:      replication.Watermark{PartitionID: partID, Epoch: epoch},
		IdempotencyKey: "k-12",
		Payload:        []byte("payload-twelve-abcdefghij"),
	})
	if err != nil {
		t.Fatalf("encodeCommandFrame(12): %v", err)
	}
	if err := storage.Append([]*raftpb.Entry{
		{Term: proto.Uint64(2), Index: proto.Uint64(11), Type: raftpb.EntryNormal.Enum(), Data: frame11},
		{Term: proto.Uint64(2), Index: proto.Uint64(12), Type: raftpb.EntryNormal.Enum(), Data: frame12},
	}); err != nil {
		t.Fatalf("storage.Append: %v", err)
	}
	if err := storage.SetHardState(&raftpb.HardState{
		Term:   proto.Uint64(2),
		Vote:   proto.Uint64(1),
		Commit: proto.Uint64(10),
	}); err != nil {
		t.Fatalf("SetHardState: %v", err)
	}

	rn, err := raft.NewRawNode(&raft.Config{
		ID:              1,
		ElectionTick:    10,
		HeartbeatTick:   1,
		Storage:         storage,
		Applied:         10,
		MaxSizePerMsg:   1 << 20,
		MaxInflightMsgs: 256,
		Logger:          discardRaftLogger{},
	})
	if err != nil {
		t.Fatalf("NewRawNode: %v", err)
	}

	l := &Loglet{
		partitionID: partID,
		epoch:       epoch,
		waiters:     make(map[uint64]*propWaiter),
	}
	g := &skGroup{
		nodeID:               1,
		partitionID:          partID,
		epoch:                epoch,
		loglet:               l,
		rn:                   rn,
		storage:              storage,
		confState:            initCS,
		compactedIndex:       10,
		compactedConfState:   initCS,
		appliedIndex:         10,
		commitIndex:          10,
		memberAddrs:          map[uint64]string{1: "127.0.0.1:70001"},
		seenConfOps:          make(map[uint64]uint64),
		compactedSeenConfOps: make(map[uint64]uint64),
		seenProps:            make(map[uint64]replication.Watermark),
		compactedSeenProps:   make(map[uint64]replication.Watermark),
		seenPropFirstIdx:     make(map[uint64]uint64),
		snapMeta:             initSnapMeta,
	}

	// Build a ConfChangeV2 adding voter 4 with a long address (long enough that
	// a hardcoded 128-byte slack would NOT match exact serialized size!).
	longAddr := "safekeeper-node-4-very-long-hostname-for-exact-projection-test.internal.cluster.example:64404"
	ccCtx, err := encodeConfChangeContext(confChangeContext{
		Version:     confChangeContextVersion,
		OpID:        987654321,
		NodeID:      4,
		Addr:        longAddr,
		PartitionID: partID,
		Epoch:       epoch,
	})
	if err != nil {
		t.Fatalf("encodeConfChangeContext: %v", err)
	}
	cc := &raftpb.ConfChangeV2{
		Transition: raftpb.ConfChangeTransitionAuto.Enum(),
		Changes: []*raftpb.ConfChangeSingle{
			{Type: raftpb.ConfChangeAddNode.Enum(), NodeId: proto.Uint64(4)},
		},
		Context: ccCtx,
	}

	// Compute the exact serialized transfer snapshot produced after entries 11,
	// 12, and cc (at index 13) apply.
	ccRaw, err := proto.Marshal(cc)
	if err != nil {
		t.Fatalf("proto.Marshal(cc): %v", err)
	}
	postStorage := raft.NewMemoryStorage()
	_ = postStorage.ApplySnapshot(&raftpb.Snapshot{
		Data: initSnapBytes,
		Metadata: &raftpb.SnapshotMetadata{
			Index:     proto.Uint64(10),
			Term:      proto.Uint64(2),
			ConfState: initCS,
		},
	})
	_ = postStorage.Append([]*raftpb.Entry{
		{Term: proto.Uint64(2), Index: proto.Uint64(11), Type: raftpb.EntryNormal.Enum(), Data: frame11},
		{Term: proto.Uint64(2), Index: proto.Uint64(12), Type: raftpb.EntryNormal.Enum(), Data: frame12},
		{Term: proto.Uint64(2), Index: proto.Uint64(13), Type: raftpb.EntryConfChangeV2.Enum(), Data: ccRaw},
	})
	gPost := &skGroup{
		nodeID:               1,
		partitionID:          partID,
		epoch:                epoch,
		loglet:               l,
		storage:              postStorage,
		confState:            &raftpb.ConfState{Voters: []uint64{1, 2, 3, 4}},
		compactedIndex:       10,
		compactedConfState:   initCS,
		appliedIndex:         13,
		commitIndex:          13,
		lastMemberAddIndex:   13,
		lastCmdWM:            replication.Watermark{PartitionID: partID, Epoch: epoch, Term: 2, Index: 12},
		memberAddrs:          map[uint64]string{1: "127.0.0.1:70001", 4: longAddr},
		seenConfOps:          map[uint64]uint64{987654321: 13},
		compactedSeenConfOps: make(map[uint64]uint64),
		seenProps: map[uint64]replication.Watermark{
			11001: {PartitionID: partID, Epoch: epoch, Term: 2, Index: 11},
			12002: {PartitionID: partID, Epoch: epoch, Term: 2, Index: 12},
		},
		compactedSeenProps: make(map[uint64]replication.Watermark),
		seenPropFirstIdx:   map[uint64]uint64{11001: 11, 12002: 12},
		snapMeta:           initSnapMeta,
	}
	actualBytes, _, err := l.buildTransferSnapshotPayload(gPost, 13)
	if err != nil {
		t.Fatalf("buildTransferSnapshotPayload(actual): %v", err)
	}
	exactSize := len(actualBytes)

	// Tight budget check: limit == exactSize - 1 MUST fail closed with
	// ErrTransferSnapshotTooLarge, and limit == exactSize MUST pass!
	l.maxTransferSnapshotBytes = exactSize - 1
	if err := l.checkTransferSnapshotBudget(g, cc, nil); !errors.Is(err, ErrTransferSnapshotTooLarge) {
		t.Fatalf("checkTransferSnapshotBudget(limit=%d = exactSize-1) err=%v, want ErrTransferSnapshotTooLarge", exactSize-1, err)
	}
	l.maxTransferSnapshotBytes = exactSize
	if err := l.checkTransferSnapshotBudget(g, cc, nil); err != nil {
		t.Fatalf("checkTransferSnapshotBudget(limit=%d = exactSize) err=%v, want nil", exactSize, err)
	}
}

func TestSafekeeper_ConfChange_ProvisionalRollbackRestoresSeedPeerRoute(t *testing.T) {
	pu := newMockPeerUpdater()
	const (
		peerID   = uint64(4)
		seedAddr = "127.0.0.1:76404"
		provAddr = "127.0.0.1:76999"
	)
	_ = pu.AddPeer(peerID, seedAddr)

	l := &Loglet{
		peerUpdater:         pu,
		seedPeerAddrs:       map[uint64]string{peerID: seedAddr},
		committedRoutes:     make(map[uint64]string),
		appliedRoutesByNode: make(map[uint64]map[uint64]string),
		provisionalRoutes:   make(map[uint64]provisionalPeerRoute),
	}

	added, err := l.beginProvisionalPeerRoute(42, peerID, provAddr)
	if err != nil || !added {
		t.Fatalf("beginProvisionalPeerRoute: added=%v err=%v", added, err)
	}
	if addr, ok := pu.get(peerID); !ok || addr != provAddr {
		t.Fatalf("expected provisional addr %q, got (%q, %v)", provAddr, addr, ok)
	}

	// Rolling back a failed AddVoter MUST restore the preconfigured seed route
	// via AddPeer rather than deleting it via RemovePeer!
	l.rollbackProvisionalPeerRoute(42, peerID)
	if addr, ok := pu.get(peerID); !ok || addr != seedAddr {
		t.Fatalf("rollback did not restore seed route %q: got (%q, %v)", seedAddr, addr, ok)
	}
	pu.mu.Lock()
	remAttempts := pu.remAttempts
	pu.mu.Unlock()
	if remAttempts != 0 {
		t.Fatalf("expected rollback with seedPeerAddrs to call AddPeer (not RemovePeer), got remAttempts=%d", remAttempts)
	}
}

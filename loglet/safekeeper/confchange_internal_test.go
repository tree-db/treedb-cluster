package safekeeper

import (
	"context"
	"errors"
	"maps"
	"math"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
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
	mu    sync.Mutex
	peers map[uint64]string
}

func newMockPeerUpdater() *mockPeerUpdater {
	return &mockPeerUpdater{peers: make(map[uint64]string)}
}

func (m *mockPeerUpdater) AddPeer(nodeID uint64, addr string) error {
	m.mu.Lock()
	m.peers[nodeID] = addr
	m.mu.Unlock()
	return nil
}

func (m *mockPeerUpdater) RemovePeer(nodeID uint64) error {
	m.mu.Lock()
	delete(m.peers, nodeID)
	m.mu.Unlock()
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
		peerUpdater:       pu,
		committedRoutes:   make(map[uint64]string),
		appliedRoutes:     make(map[uint64]string),
		provisionalRoutes: make(map[uint64]provisionalPeerRoute),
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
			l.commitPeerRouteAdd(nodeID, "127.0.0.1:60004", pu)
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

func TestSafekeeper_ConfChange_SubmitHonorsContextCancellation(t *testing.T) {
	// Create a dummy skNode whose single worker inbox is full and never drained
	// to prove submitConfChangeToNode respects ctx.Done() instead of hanging.
	w := &skWorker{
		inbox:  make(chan skCmd, 1),
		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
	}
	w.inbox <- skCmd{kind: skCmdWake} // Fill inbox completely.

	node := &skNode{
		id:      1,
		workers: []*skWorker{w},
	}
	binding := &skNodeBinding{
		node:     node,
		id:       1,
		groupKey: "p1#1",
		doneCh:   make(chan struct{}),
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

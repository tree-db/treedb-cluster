package safekeeper

import (
	"context"
	"math"
	"path/filepath"
	"slices"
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

func TestSafekeeper_ConfChange_SeenConfOpsCommitOrderAndSuffixPinning(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const (
		partID            = "cc-seen-ops-pin"
		epoch      uint64 = 1
		dupOpID    uint64 = 7                  // Small numeric opID referenced in retained WAL suffix
		invOpID    uint64 = 8                  // Intervening RemoveNode(4)
		oldestHuge uint64 = math.MaxUint64 - 1 // Oldest unpinned op with huge numeric ID (must evict)
		newestTiny uint64 = 5                  // Newest unpinned op with tiny numeric ID (must retain)
		extraOps          = maxCompactedSeenConfOps + 64
	)

	dir := filepath.Join(t.TempDir(), "n1")
	wal, err := OpenDiskWALStore(dir, DiskWALOptions{DisableSync: true})
	if err != nil {
		t.Fatalf("OpenDiskWALStore: %v", err)
	}

	// Build a deterministic WAL with >4096 committed conf changes:
	//   1: bootstrap AddNode(1)
	//   2: AddNode(4, "addr4") [opID=dupOpID]
	//   3: RemoveNode(4) [opID=invOpID] (intervening inverse change)
	//   4: UpdateNode(1) [opID=oldestHuge] (oldest unpinned; huge numeric ID)
	//   5..(4+extraOps): UpdateNode(1) [last has opID=newestTiny, addr="v-latest"]
	//   compactIdx = 4 + extraOps + 1: EntryNormal no-op
	//   retryIdx   = compactIdx + 1: duplicate retry AddNode(4, "addr4") [opID=dupOpID]
	bootCC, err := proto.Marshal(&raftpb.ConfChange{
		Type:   raftpb.ConfChangeAddNode.Enum(),
		NodeId: proto.Uint64(1),
	})
	if err != nil {
		t.Fatalf("marshal bootstrap CC: %v", err)
	}

	totalEntries := 4 + extraOps + 2
	entries := make([]*raftpb.Entry, 0, totalEntries)
	entries = append(entries, &raftpb.Entry{
		Term:  proto.Uint64(1),
		Index: proto.Uint64(1),
		Type:  raftpb.EntryConfChange.Enum(),
		Data:  bootCC,
	})
	entries = append(entries, mustMarshalCCV2Entry(t, 2, raftpb.ConfChangeAddNode, 4, confChangeContext{
		OpID:        dupOpID,
		NodeID:      4,
		Addr:        "127.0.0.1:40004",
		PartitionID: partID,
		Epoch:       epoch,
	}))
	entries = append(entries, mustMarshalCCV2Entry(t, 3, raftpb.ConfChangeRemoveNode, 4, confChangeContext{
		OpID:        invOpID,
		NodeID:      4,
		PartitionID: partID,
		Epoch:       epoch,
	}))
	entries = append(entries, mustMarshalCCV2Entry(t, 4, raftpb.ConfChangeUpdateNode, 1, confChangeContext{
		OpID:        oldestHuge,
		NodeID:      1,
		Addr:        "127.0.0.1:40001",
		PartitionID: partID,
		Epoch:       epoch,
	}))

	for i := 0; i < extraOps; i++ {
		idx := uint64(5 + i)
		opID := uint64(100_000 + i)
		addr := "127.0.0.1:40001"
		if i == extraOps-1 {
			opID = newestTiny
			addr = "127.0.0.1:49999"
		}
		entries = append(entries, mustMarshalCCV2Entry(t, idx, raftpb.ConfChangeUpdateNode, 1, confChangeContext{
			OpID:        opID,
			NodeID:      1,
			Addr:        addr,
			PartitionID: partID,
			Epoch:       epoch,
		}))
	}

	compactIdx := uint64(4 + extraOps + 1)
	retryIdx := compactIdx + 1
	entries = append(entries, &raftpb.Entry{
		Term:  proto.Uint64(1),
		Index: proto.Uint64(compactIdx),
		Type:  raftpb.EntryNormal.Enum(),
	})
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
	if err := wal.Save(hs, nil, entries); err != nil {
		_ = wal.Close()
		t.Fatalf("wal.Save: %v", err)
	}
	if err := wal.Close(); err != nil {
		t.Fatalf("wal.Close: %v", err)
	}

	openLoglet := func() *Loglet {
		t.Helper()
		w, err := OpenDiskWALStore(dir, DiskWALOptions{DisableSync: true})
		if err != nil {
			t.Fatalf("OpenDiskWALStore(reopen): %v", err)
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
			t.Fatalf("NewClusterLoglet: %v", err)
		}
		return sk
	}

	// Open 1: verify initial replay deduplicated retryIdx and compact through
	// compactIdx while retryIdx remains in the retained WAL suffix.
	sk1 := openLoglet()
	if _, err := sk1.WaitLeader(ctx); err != nil {
		_ = sk1.Close()
		t.Fatalf("sk1.WaitLeader: %v", err)
	}
	wantMembers := []Member{{ID: 1, Addr: "127.0.0.1:49999"}}
	got1, err := sk1.Members(ctx)
	if err != nil {
		_ = sk1.Close()
		t.Fatalf("sk1.Members: %v", err)
	}
	if !slices.Equal(got1, wantMembers) {
		_ = sk1.Close()
		t.Fatalf("sk1.Members = %+v, want %+v", got1, wantMembers)
	}
	if err := sk1.CompactBefore(ctx, compactIdx); err != nil {
		_ = sk1.Close()
		t.Fatalf("sk1.CompactBefore(%d): %v", compactIdx, err)
	}
	if err := sk1.Close(); err != nil {
		t.Fatalf("sk1.Close: %v", err)
	}

	// Inspect the persisted snapshot metadata directly to verify BOTH suffix
	// pinning AND deterministic commit-index eviction.
	wCheck, err := OpenDiskWALStore(dir, DiskWALOptions{DisableSync: true})
	if err != nil {
		t.Fatalf("OpenDiskWALStore(check): %v", err)
	}
	stCheck, err := wCheck.Load()
	_ = wCheck.Close()
	if err != nil {
		t.Fatalf("wCheck.Load: %v", err)
	}
	if stCheck.Snapshot == nil || stCheck.Snapshot.GetMetadata().GetIndex() != compactIdx {
		t.Fatalf("persisted snapshot index = %d, want %d", stCheck.Snapshot.GetMetadata().GetIndex(), compactIdx)
	}
	meta, err := decodeSnapshotMeta(stCheck.Snapshot.GetData())
	if err != nil {
		t.Fatalf("decodeSnapshotMeta: %v", err)
	}
	opMap := confOpIndexMap(meta)
	if commitIdx, ok := opMap[dupOpID]; !ok || commitIdx != 2 {
		t.Fatalf("expected suffix-pinned dupOpID=%d (commitIdx=2) in snapshot, got ok=%v commitIdx=%d", dupOpID, ok, commitIdx)
	}
	if commitIdx, ok := opMap[newestTiny]; !ok || commitIdx != uint64(4+extraOps) {
		t.Fatalf("expected newestTiny=%d (commitIdx=%d) retained by commit order, got ok=%v commitIdx=%d",
			newestTiny, 4+extraOps, ok, commitIdx)
	}
	if _, ok := opMap[oldestHuge]; ok {
		t.Fatalf("expected oldestHuge=%d (commitIdx=4) evicted by commit order, but it was retained", oldestHuge)
	}

	// Open 2: reopen from compacted DiskWALStore; replaying retained WAL suffix
	// entry retryIdx (duplicate AddNode(4) with opID=dupOpID) MUST be suppressed
	// and MUST NOT resurrect node 4!
	sk2 := openLoglet()
	defer func() { _ = sk2.Close() }()
	if _, err := sk2.WaitLeader(ctx); err != nil {
		t.Fatalf("sk2.WaitLeader: %v", err)
	}
	got2, err := sk2.Members(ctx)
	if err != nil {
		t.Fatalf("sk2.Members after compacted restart: %v", err)
	}
	if !slices.Equal(got2, wantMembers) {
		t.Fatalf("sk2.Members after compacted restart = %+v, want %+v (node 4 must not resurrect)", got2, wantMembers)
	}
}

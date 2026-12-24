package safekeeper_test

import (
	"bytes"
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

func mustAppendRecords(
	t *testing.T,
	ctx context.Context,
	sk *safekeeper.Loglet,
	partID string,
	epoch uint64,
	prefix string,
	start, count int,
) []replication.Watermark {
	t.Helper()
	wms := make([]replication.Watermark, 0, count)
	for i := 0; i < count; i++ {
		n := start + i
		wm, err := sk.Append(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: partID, Epoch: epoch},
			IdempotencyKey: fmt.Sprintf("%s-%d", prefix, n),
			Payload:        []byte(fmt.Sprintf("%s-payload-%d", prefix, n)),
		})
		if err != nil {
			t.Fatalf("Append(%s-%d): %v", prefix, n, err)
		}
		wms = append(wms, wm)
	}
	return wms
}

func assertMembersEqual(t *testing.T, got, want []safekeeper.Member) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Fatalf("Members() = %+v, want %+v", got, want)
	}
}

func waitCompactBefore(t *testing.T, ctx context.Context, sk *safekeeper.Loglet, upToIndex uint64) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		err := sk.CompactBefore(ctx, upToIndex)
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("CompactBefore(%d) timed out: last err=%v", upToIndex, err)
		}
		time.Sleep(15 * time.Millisecond)
	}
}

func waitReadRangeCount(t *testing.T, ctx context.Context, sk *safekeeper.Loglet, fromIndex uint64, want int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		recs, err := sk.ReadRange(ctx, fromIndex, 0)
		if err == nil && len(recs) >= want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("ReadRange(%d) timed out waiting for %d records: got %d err=%v", fromIndex, want, len(recs), err)
		}
		time.Sleep(15 * time.Millisecond)
	}
}

type recordingPeerTransport struct {
	safekeeper.Transport
	mu      sync.Mutex
	peers   map[uint64]string
	added   []safekeeper.Member
	removed []uint64
	addErr  error
}

func newRecordingPeerTransport(base safekeeper.Transport) *recordingPeerTransport {
	return &recordingPeerTransport{
		Transport: base,
		peers:     make(map[uint64]string),
	}
}

func (r *recordingPeerTransport) AddPeer(nodeID uint64, addr string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.addErr != nil {
		return r.addErr
	}
	r.peers[nodeID] = addr
	r.added = append(r.added, safekeeper.Member{ID: nodeID, Addr: addr})
	return nil
}

func (r *recordingPeerTransport) RemovePeer(nodeID uint64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.peers, nodeID)
	r.removed = append(r.removed, nodeID)
	return nil
}

func (r *recordingPeerTransport) peerAddr(nodeID uint64) (string, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	addr, ok := r.peers[nodeID]
	return addr, ok
}

func (r *recordingPeerTransport) snapshotCounts() (added int, removed int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.added), len(r.removed)
}

var (
	_ safekeeper.Transport   = (*recordingPeerTransport)(nil)
	_ safekeeper.PeerUpdater = (*recordingPeerTransport)(nil)
)

func TestSafekeeper_ConfChange_AddAndRemoveRollingReplacement(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const (
		partID = "cc-rolling"
		epoch  = uint64(1)
	)
	tr := safekeeper.NewMemoryTransport(101)
	initAddrs := map[uint64]string{
		1: "127.0.0.1:17401",
		2: "127.0.0.1:17402",
		3: "127.0.0.1:17403",
	}

	nodes := make(map[uint64]*safekeeper.Loglet, 4)
	for _, id := range []uint64{1, 2, 3} {
		sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
			PartitionID:   partID,
			Epoch:         epoch,
			NodeIDs:       []uint64{1, 2, 3},
			LocalNodeID:   id,
			PeerAddrs:     initAddrs,
			TickInterval:  10 * time.Millisecond,
			ElectionTick:  8,
			HeartbeatTick: 1,
			Transport:     tr,
		})
		if err != nil {
			t.Fatalf("NewClusterLoglet(node %d): %v", id, err)
		}
		nodes[id] = sk
		defer func(l *safekeeper.Loglet) { _ = l.Close() }(sk)
	}

	leaderID, err := nodes[1].WaitLeader(ctx)
	if err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}

	// Ensure initial membership and addresses are visible.
	gotMembers, err := nodes[leaderID].Members(ctx)
	if err != nil {
		t.Fatalf("initial Members: %v", err)
	}
	assertMembersEqual(t, gotMembers, []safekeeper.Member{
		{ID: 1, Addr: "127.0.0.1:17401"},
		{ID: 2, Addr: "127.0.0.1:17402"},
		{ID: 3, Addr: "127.0.0.1:17403"},
	})

	// Phase 1: write initial records.
	expectedCount := 0
	mustAppendRecords(t, ctx, nodes[leaderID], partID, epoch, "pre", 1, 10)
	expectedCount += 10

	// Start concurrent live writes targeting surviving node 2 during the
	// 3 -> 4 -> 3 rolling replacement to prove zero lost writes and race safety.
	bgNode := nodes[2]
	var bgStop atomic.Bool
	var bgDone sync.WaitGroup
	var bgCommitted atomic.Int64
	bgErrCh := make(chan error, 1)
	bgDone.Add(1)
	go func() {
		defer bgDone.Done()
		seq := 0
		for !bgStop.Load() {
			seq++
			wCtx, wCancel := context.WithTimeout(ctx, 5*time.Second)
			_, err := bgNode.Append(wCtx, replication.CommandEnvelope{
				Watermark:      replication.Watermark{PartitionID: partID, Epoch: epoch},
				IdempotencyKey: fmt.Sprintf("bg-%d", seq),
				Payload:        []byte(fmt.Sprintf("bg-payload-%d", seq)),
			})
			wCancel()
			if err != nil {
				select {
				case bgErrCh <- fmt.Errorf("background Append bg-%d: %w", seq, err):
				default:
				}
				return
			}
			bgCommitted.Add(1)
			time.Sleep(5 * time.Millisecond)
		}
	}()

	// Phase 2: start brand-new joiner node 4 (Join: true) and admit via AddVoter.
	sk4, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:   partID,
		Epoch:         epoch,
		LocalNodeID:   4,
		PeerAddrs:     initAddrs,
		Join:          true,
		TickInterval:  10 * time.Millisecond,
		ElectionTick:  8,
		HeartbeatTick: 1,
		Transport:     tr,
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet(joiner 4): %v", err)
	}
	nodes[4] = sk4
	defer func() { _ = sk4.Close() }()

	if err := nodes[leaderID].AddVoter(ctx, 4, "127.0.0.1:17404"); err != nil {
		t.Fatalf("AddVoter(4): %v", err)
	}

	wantFour := []safekeeper.Member{
		{ID: 1, Addr: "127.0.0.1:17401"},
		{ID: 2, Addr: "127.0.0.1:17402"},
		{ID: 3, Addr: "127.0.0.1:17403"},
		{ID: 4, Addr: "127.0.0.1:17404"},
	}
	gotMembers, err = sk4.Members(ctx)
	if err != nil {
		t.Fatalf("sk4.Members after AddVoter(4): %v", err)
	}
	assertMembersEqual(t, gotMembers, wantFour)

	// Write more records across the 4-node quorum.
	mustAppendRecords(t, ctx, sk4, partID, epoch, "mid", 1, 10)
	expectedCount += 10

	// Phase 3: remove node 1 (even if node 1 IS the current Raft leader!).
	// If node 1 happens to be leader, call RemoveNode directly on node 1 to
	// exercise leader self-removal + clean eviction.
	curLeader, err := nodes[2].WaitLeader(ctx)
	if err != nil {
		t.Fatalf("WaitLeader before RemoveNode(1): %v", err)
	}
	removeTarget := nodes[curLeader]
	if err := removeTarget.RemoveNode(ctx, 1); err != nil {
		t.Fatalf("RemoveNode(1) via leader %d: %v", curLeader, err)
	}

	// Wait for evicted node 1 to observe its own removal via read-only Members,
	// then verify further writes are cleanly rejected with ErrNodeEvicted
	// without panicking or mutating the log.
	evictDeadline := time.Now().Add(5 * time.Second)
	for {
		evictCtx, evictCancel := context.WithTimeout(ctx, 500*time.Millisecond)
		_, evErr := nodes[1].Members(evictCtx)
		evictCancel()
		if errors.Is(evErr, safekeeper.ErrNodeEvicted) {
			break
		}
		if time.Now().After(evictDeadline) {
			t.Fatalf("expected ErrNodeEvicted on evicted node 1 Members(), got %v", evErr)
		}
		time.Sleep(15 * time.Millisecond)
	}
	evictAppendCtx, evictAppendCancel := context.WithTimeout(ctx, 500*time.Millisecond)
	_, evAppendErr := nodes[1].Append(evictAppendCtx, replication.CommandEnvelope{
		Watermark: replication.Watermark{PartitionID: partID, Epoch: epoch},
		Payload:   []byte("after-evict"),
	})
	evictAppendCancel()
	if !errors.Is(evAppendErr, safekeeper.ErrNodeEvicted) {
		t.Fatalf("expected ErrNodeEvicted on evicted node 1 Append(), got %v", evAppendErr)
	}

	// Confirm linearizable membership on surviving node 2 (which ensures a live
	// leader in {2, 3, 4} is elected and serving quorum ReadIndex), then verify
	// the active leader is no longer evicted node 1 and write more records.
	wantThree := []safekeeper.Member{
		{ID: 2, Addr: "127.0.0.1:17402"},
		{ID: 3, Addr: "127.0.0.1:17403"},
		{ID: 4, Addr: "127.0.0.1:17404"},
	}
	m2, err := nodes[2].Members(ctx)
	if err != nil {
		t.Fatalf("node 2 Members after RemoveNode(1): %v", err)
	}
	assertMembersEqual(t, m2, wantThree)

	newLeader, err := nodes[2].WaitLeader(ctx)
	if err != nil {
		t.Fatalf("WaitLeader after RemoveNode(1): %v", err)
	}
	if newLeader == 1 {
		t.Fatalf("evicted node 1 should no longer be leader")
	}

	postWMs := mustAppendRecords(t, ctx, nodes[3], partID, epoch, "post", 1, 10)
	expectedCount += 10

	bgStop.Store(true)
	bgDone.Wait()
	select {
	case bgErr := <-bgErrCh:
		t.Fatalf("concurrent write failed during rolling replacement: %v", bgErr)
	default:
	}
	expectedCount += int(bgCommitted.Load())

	// Verify Members() == {2, 3, 4} on all surviving nodes.
	for _, id := range []uint64{2, 3, 4} {
		m, err := nodes[id].Members(ctx)
		if err != nil {
			t.Fatalf("node %d Members(): %v", id, err)
		}
		assertMembersEqual(t, m, wantThree)
	}

	// Verify 100% of records are readable via ReadRange and linearizable Watermark matches.
	linWM, err := sk4.LinearizableWatermark(ctx)
	if err != nil {
		t.Fatalf("sk4.LinearizableWatermark: %v", err)
	}
	if linWM.Index < postWMs[len(postWMs)-1].Index {
		t.Fatalf("LinearizableWatermark=%+v < last post write %+v", linWM, postWMs[len(postWMs)-1])
	}
	recs, err := sk4.ReadRange(ctx, 1, 0)
	if err != nil {
		t.Fatalf("sk4.ReadRange: %v", err)
	}
	if len(recs) != expectedCount {
		t.Fatalf("ReadRange returned %d records, want %d", len(recs), expectedCount)
	}
	if recs[len(recs)-1].Watermark != linWM {
		t.Fatalf("last ReadRange watermark %+v != LinearizableWatermark %+v", recs[len(recs)-1].Watermark, linWM)
	}
}

func TestSafekeeper_ConfChange_PersistsAcrossDiskWALAndGroupWALRestart(t *testing.T) {
	t.Run("DiskWALStore", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		const (
			partID = "cc-diskwal-restart"
			epoch  = uint64(1)
		)
		baseDir := t.TempDir()
		nodeDir := func(id uint64) string {
			return filepath.Join(baseDir, fmt.Sprintf("node-%d", id))
		}
		initAddrs := map[uint64]string{
			1: "127.0.0.1:27401",
			2: "127.0.0.1:27402",
			3: "127.0.0.1:27403",
		}

		openNode := func(tr *safekeeper.MemoryTransport, id uint64, nodeIDs []uint64, peerAddrs map[uint64]string, join bool) *safekeeper.Loglet {
			t.Helper()
			w, err := safekeeper.OpenDiskWALStore(nodeDir(id), safekeeper.DiskWALOptions{DisableSync: true})
			if err != nil {
				t.Fatalf("OpenDiskWALStore(%d): %v", id, err)
			}
			sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
				PartitionID:   partID,
				Epoch:         epoch,
				NodeIDs:       nodeIDs,
				LocalNodeID:   id,
				PeerAddrs:     peerAddrs,
				Join:          join,
				TickInterval:  10 * time.Millisecond,
				ElectionTick:  8,
				HeartbeatTick: 1,
				Transport:     tr,
				WALFactory:    func(uint64) safekeeper.WALStore { return w },
			})
			if err != nil {
				_ = w.Close()
				t.Fatalf("NewClusterLoglet(%d): %v", id, err)
			}
			return sk
		}

		// Generation 1: bootstrap {1,2,3}, add 4, remove 1.
		tr1 := safekeeper.NewMemoryTransport(201)
		n1 := openNode(tr1, 1, []uint64{1, 2, 3}, initAddrs, false)
		n2 := openNode(tr1, 2, []uint64{1, 2, 3}, initAddrs, false)
		n3 := openNode(tr1, 3, []uint64{1, 2, 3}, initAddrs, false)

		if _, err := n1.WaitLeader(ctx); err != nil {
			t.Fatalf("gen1 WaitLeader: %v", err)
		}
		mustAppendRecords(t, ctx, n2, partID, epoch, "g1-a", 1, 5)

		// Establish consensus-replicated addresses for existing voter 2 and
		// newly joined voter 4 (node 3 stays seed-only until seed fallback).
		if err := n2.AddVoter(ctx, 2, "127.0.0.1:27402"); err != nil {
			t.Fatalf("AddVoter(2, consensus addr): %v", err)
		}

		n4 := openNode(tr1, 4, nil, initAddrs, true)
		if err := n2.AddVoter(ctx, 4, "127.0.0.1:27404"); err != nil {
			t.Fatalf("AddVoter(4): %v", err)
		}
		mustAppendRecords(t, ctx, n4, partID, epoch, "g1-b", 1, 5)

		if err := n2.RemoveNode(ctx, 1); err != nil {
			t.Fatalf("RemoveNode(1): %v", err)
		}
		g1Last := mustAppendRecords(t, ctx, n3, partID, epoch, "g1-c", 1, 5)

		// Ensure all surviving nodes have applied up through g1Last before closing.
		for id, l := range map[uint64]*safekeeper.Loglet{2: n2, 3: n3, 4: n4} {
			if _, err := l.Members(ctx); err != nil {
				t.Fatalf("gen1 node %d Members: %v", id, err)
			}
		}
		_ = n1.Close()
		_ = n2.Close()
		_ = n3.Close()
		_ = n4.Close()

		// Without local PeerAddrs on reopen, consensus-replicated addresses for
		// 2 and 4 persist via WAL/snapshot while bootstrap-only peer 3 has "".
		wantMembers := []safekeeper.Member{
			{ID: 2, Addr: "127.0.0.1:27402"},
			{ID: 3, Addr: ""},
			{ID: 4, Addr: "127.0.0.1:27404"},
		}

		// Generation 2 (pre-compaction restart): reopen {2,3,4} WITHOUT PeerAddrs.
		tr2 := safekeeper.NewMemoryTransport(202)
		r2 := openNode(tr2, 2, []uint64{2, 3, 4}, nil, false)
		r3 := openNode(tr2, 3, []uint64{2, 3, 4}, nil, false)
		r4 := openNode(tr2, 4, nil, nil, true)

		if _, err := r2.WaitLeader(ctx); err != nil {
			t.Fatalf("gen2 WaitLeader: %v", err)
		}
		for id, l := range map[uint64]*safekeeper.Loglet{2: r2, 3: r3, 4: r4} {
			m, err := l.Members(ctx)
			if err != nil {
				t.Fatalf("gen2 node %d Members: %v", id, err)
			}
			assertMembersEqual(t, m, wantMembers)
		}
		recs2, err := r4.ReadRange(ctx, 1, 0)
		if err != nil {
			t.Fatalf("gen2 ReadRange: %v", err)
		}
		if len(recs2) != 15 {
			t.Fatalf("gen2 ReadRange got %d records, want 15", len(recs2))
		}
		g2WMs := mustAppendRecords(t, ctx, r4, partID, epoch, "g2", 1, 5)

		// Compact past ALL conf changes and g1 records on every surviving node.
		compactIdx := g1Last[len(g1Last)-1].Index
		for _, l := range []*safekeeper.Loglet{r2, r3, r4} {
			waitCompactBefore(t, ctx, l, compactIdx)
		}
		_ = r2.Close()
		_ = r3.Close()
		_ = r4.Close()

		// Generation 3 (post-compaction restart): reopen {2,3,4} from compacted snapshots.
		tr3 := safekeeper.NewMemoryTransport(203)
		c2 := openNode(tr3, 2, []uint64{2, 3, 4}, nil, false)
		c3 := openNode(tr3, 3, []uint64{2, 3, 4}, nil, false)
		c4 := openNode(tr3, 4, nil, nil, true)
		defer func() {
			_ = c2.Close()
			_ = c3.Close()
			_ = c4.Close()
		}()

		if _, err := c4.WaitLeader(ctx); err != nil {
			t.Fatalf("gen3 WaitLeader: %v", err)
		}
		for id, l := range map[uint64]*safekeeper.Loglet{2: c2, 3: c3, 4: c4} {
			m, err := l.Members(ctx)
			if err != nil {
				t.Fatalf("gen3 node %d Members: %v", id, err)
			}
			assertMembersEqual(t, m, wantMembers)
		}
		wm3, err := c2.LinearizableWatermark(ctx)
		if err != nil {
			t.Fatalf("gen3 LinearizableWatermark: %v", err)
		}
		if wm3 != g2WMs[len(g2WMs)-1] {
			t.Fatalf("gen3 Watermark=%+v, want %+v", wm3, g2WMs[len(g2WMs)-1])
		}
		tailRecs, err := c4.ReadRange(ctx, compactIdx+1, 0)
		if err != nil {
			t.Fatalf("gen3 tail ReadRange: %v", err)
		}
		if len(tailRecs) != 5 {
			t.Fatalf("gen3 tail ReadRange got %d records, want 5", len(tailRecs))
		}
		mustAppendRecords(t, ctx, c3, partID, epoch, "g3", 1, 3)
	})

	t.Run("GroupWALStoreAndEngine", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		const (
			partID = "cc-groupwal-restart"
			epoch  = uint64(2)
		)
		baseDir := t.TempDir()
		nodeDir := func(id uint64) string {
			return filepath.Join(baseDir, fmt.Sprintf("gnode-%d", id))
		}
		initAddrs := map[uint64]string{
			1: "127.0.0.1:28401",
			2: "127.0.0.1:28402",
			3: "127.0.0.1:28403",
		}

		type engineNode struct {
			gwal   *safekeeper.GroupWALStore
			engine *safekeeper.Engine
			loglet *safekeeper.Loglet
		}
		openEngineNode := func(tr *safekeeper.MemoryTransport, id uint64, nodeIDs []uint64, peerAddrs map[uint64]string, join bool) *engineNode {
			t.Helper()
			gw, err := safekeeper.OpenGroupWALStore(nodeDir(id), safekeeper.DiskWALOptions{DisableSync: true})
			if err != nil {
				t.Fatalf("OpenGroupWALStore(%d): %v", id, err)
			}
			eng, err := safekeeper.NewEngine(safekeeper.EngineConfig{
				LocalNodeID:  id,
				Workers:      2,
				TickInterval: 10 * time.Millisecond,
				WALStore:     gw,
				Transport:    tr,
			})
			if err != nil {
				_ = gw.Close()
				t.Fatalf("NewEngine(%d): %v", id, err)
			}
			l, err := eng.OpenLoglet(ctx, safekeeper.Config{
				PartitionID:   partID,
				Epoch:         epoch,
				NodeIDs:       nodeIDs,
				PeerAddrs:     peerAddrs,
				Join:          join,
				ElectionTick:  8,
				HeartbeatTick: 1,
			})
			if err != nil {
				_ = eng.Close()
				_ = gw.Close()
				t.Fatalf("Engine.OpenLoglet(%d): %v", id, err)
			}
			return &engineNode{gwal: gw, engine: eng, loglet: l}
		}
		closeEngineNode := func(en *engineNode) {
			if en == nil {
				return
			}
			_ = en.loglet.Close()
			_ = en.engine.Close()
			_ = en.gwal.Close()
		}

		// Generation 1: bootstrap {1,2,3}, add joiner 4 on Engine+GroupWALStore, remove 1.
		tr1 := safekeeper.NewMemoryTransport(301)
		e1 := openEngineNode(tr1, 1, []uint64{1, 2, 3}, initAddrs, false)
		e2 := openEngineNode(tr1, 2, []uint64{1, 2, 3}, initAddrs, false)
		e3 := openEngineNode(tr1, 3, []uint64{1, 2, 3}, initAddrs, false)

		if _, err := e1.loglet.WaitLeader(ctx); err != nil {
			t.Fatalf("gen1 WaitLeader: %v", err)
		}
		mustAppendRecords(t, ctx, e2.loglet, partID, epoch, "eg1-a", 1, 5)

		if err := e2.loglet.AddVoter(ctx, 2, "127.0.0.1:28402"); err != nil {
			t.Fatalf("AddVoter(2, consensus addr): %v", err)
		}

		e4 := openEngineNode(tr1, 4, nil, initAddrs, true)
		if err := e2.loglet.AddVoter(ctx, 4, "127.0.0.1:28404"); err != nil {
			t.Fatalf("AddVoter(4): %v", err)
		}
		mustAppendRecords(t, ctx, e4.loglet, partID, epoch, "eg1-b", 1, 5)
		if err := e3.loglet.RemoveNode(ctx, 1); err != nil {
			t.Fatalf("RemoveNode(1): %v", err)
		}
		g1Last := mustAppendRecords(t, ctx, e4.loglet, partID, epoch, "eg1-c", 1, 5)
		for _, en := range []*engineNode{e2, e3, e4} {
			if _, err := en.loglet.Members(ctx); err != nil {
				t.Fatalf("gen1 Members: %v", err)
			}
		}
		closeEngineNode(e1)
		closeEngineNode(e2)
		closeEngineNode(e3)
		closeEngineNode(e4)

		wantMembers := []safekeeper.Member{
			{ID: 2, Addr: "127.0.0.1:28402"},
			{ID: 3, Addr: ""},
			{ID: 4, Addr: "127.0.0.1:28404"},
		}

		// Generation 2 (pre-compaction restart on Engine + GroupWALStore).
		tr2 := safekeeper.NewMemoryTransport(302)
		r2 := openEngineNode(tr2, 2, []uint64{2, 3, 4}, nil, false)
		r3 := openEngineNode(tr2, 3, []uint64{2, 3, 4}, nil, false)
		r4 := openEngineNode(tr2, 4, nil, nil, true)

		if _, err := r2.loglet.WaitLeader(ctx); err != nil {
			t.Fatalf("gen2 WaitLeader: %v", err)
		}
		for id, en := range map[uint64]*engineNode{2: r2, 3: r3, 4: r4} {
			m, err := en.loglet.Members(ctx)
			if err != nil {
				t.Fatalf("gen2 node %d Members: %v", id, err)
			}
			assertMembersEqual(t, m, wantMembers)
		}
		g2WMs := mustAppendRecords(t, ctx, r4.loglet, partID, epoch, "eg2", 1, 5)

		// Compact past conf changes on every surviving node.
		compactIdx := g1Last[len(g1Last)-1].Index
		for _, en := range []*engineNode{r2, r3, r4} {
			waitCompactBefore(t, ctx, en.loglet, compactIdx)
		}
		closeEngineNode(r2)
		closeEngineNode(r3)
		closeEngineNode(r4)

		// Generation 3 (post-compaction restart on Engine + GroupWALStore).
		tr3 := safekeeper.NewMemoryTransport(303)
		c2 := openEngineNode(tr3, 2, []uint64{2, 3, 4}, nil, false)
		c3 := openEngineNode(tr3, 3, []uint64{2, 3, 4}, nil, false)
		c4 := openEngineNode(tr3, 4, nil, nil, true)
		defer func() {
			closeEngineNode(c2)
			closeEngineNode(c3)
			closeEngineNode(c4)
		}()

		if _, err := c4.loglet.WaitLeader(ctx); err != nil {
			t.Fatalf("gen3 WaitLeader: %v", err)
		}
		for id, en := range map[uint64]*engineNode{2: c2, 3: c3, 4: c4} {
			m, err := en.loglet.Members(ctx)
			if err != nil {
				t.Fatalf("gen3 node %d Members: %v", id, err)
			}
			assertMembersEqual(t, m, wantMembers)
		}
		wm3, err := c3.loglet.LinearizableWatermark(ctx)
		if err != nil {
			t.Fatalf("gen3 LinearizableWatermark: %v", err)
		}
		if wm3 != g2WMs[len(g2WMs)-1] {
			t.Fatalf("gen3 Watermark=%+v, want %+v", wm3, g2WMs[len(g2WMs)-1])
		}
		tailRecs, err := c4.loglet.ReadRange(ctx, compactIdx+1, 0)
		if err != nil {
			t.Fatalf("gen3 tail ReadRange: %v", err)
		}
		if len(tailRecs) != 5 {
			t.Fatalf("gen3 tail ReadRange got %d records, want 5", len(tailRecs))
		}
		mustAppendRecords(t, ctx, c2.loglet, partID, epoch, "eg3", 1, 3)
	})
}

func TestSafekeeper_ConfChange_JoinerCatchesUpPastCompactedWAL(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const (
		partID = "cc-joiner-snap"
		epoch  = uint64(1)
	)
	tr := safekeeper.NewMemoryTransport(404)
	initAddrs := map[uint64]string{
		1: "127.0.0.1:37401",
		2: "127.0.0.1:37402",
		3: "127.0.0.1:37403",
	}

	nodes := make(map[uint64]*safekeeper.Loglet, 4)
	for _, id := range []uint64{1, 2, 3} {
		dir := filepath.Join(t.TempDir(), fmt.Sprintf("n%d", id))
		w, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{DisableSync: true})
		if err != nil {
			t.Fatalf("OpenDiskWALStore(%d): %v", id, err)
		}
		sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
			PartitionID:   partID,
			Epoch:         epoch,
			NodeIDs:       []uint64{1, 2, 3},
			LocalNodeID:   id,
			PeerAddrs:     initAddrs,
			TickInterval:  10 * time.Millisecond,
			ElectionTick:  8,
			HeartbeatTick: 1,
			Transport:     tr,
			WALFactory:    func(uint64) safekeeper.WALStore { return w },
		})
		if err != nil {
			_ = w.Close()
			t.Fatalf("NewClusterLoglet(%d): %v", id, err)
		}
		nodes[id] = sk
		defer func(l *safekeeper.Loglet) { _ = l.Close() }(sk)
	}

	if _, err := nodes[1].WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}

	// Write 20 records and compact through record 15 on ALL 3 nodes so any new
	// joiner MUST receive a Raft snapshot + tail entries to catch up.
	wms := mustAppendRecords(t, ctx, nodes[1], partID, epoch, "init", 1, 20)
	compactIdx := wms[14].Index // 15th record
	for _, id := range []uint64{1, 2, 3} {
		waitCompactBefore(t, ctx, nodes[id], compactIdx)
	}

	// Start brand-new joiner node 4 with fresh DiskWALStore.
	dir4 := filepath.Join(t.TempDir(), "n4")
	w4, err := safekeeper.OpenDiskWALStore(dir4, safekeeper.DiskWALOptions{DisableSync: true})
	if err != nil {
		t.Fatalf("OpenDiskWALStore(4): %v", err)
	}
	sk4, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:   partID,
		Epoch:         epoch,
		LocalNodeID:   4,
		PeerAddrs:     initAddrs,
		Join:          true,
		TickInterval:  10 * time.Millisecond,
		ElectionTick:  8,
		HeartbeatTick: 1,
		Transport:     tr,
		WALFactory:    func(uint64) safekeeper.WALStore { return w4 },
	})
	if err != nil {
		_ = w4.Close()
		t.Fatalf("NewClusterLoglet(joiner 4): %v", err)
	}
	nodes[4] = sk4
	defer func() { _ = sk4.Close() }()

	if err := nodes[1].AddVoter(ctx, 4, "127.0.0.1:37404"); err != nil {
		t.Fatalf("AddVoter(4): %v", err)
	}

	// Verify joiner 4 immediately catches up past the compacted WAL via snapshot
	// to reflect all 20 pre-join committed writes.
	preJoinWM, err := sk4.LinearizableWatermark(ctx)
	if err != nil {
		t.Fatalf("sk4.LinearizableWatermark after snapshot catch-up: %v", err)
	}
	if preJoinWM != wms[len(wms)-1] {
		t.Fatalf("sk4 pre-join Watermark=%+v, want %+v", preJoinWM, wms[len(wms)-1])
	}

	// Write 5 more records as WAL tail after join, then remove node 2 -> quorum is {1, 3, 4}.
	tailWMs := mustAppendRecords(t, ctx, sk4, partID, epoch, "tail", 21, 5)
	if err := nodes[1].RemoveNode(ctx, 2); err != nil {
		t.Fatalf("RemoveNode(2): %v", err)
	}

	// Shut down node 3 completely so ONLY {1, 4} remain alive out of {1, 3, 4}:
	// subsequent writes MUST require node 4's quorum participation to commit!
	if err := nodes[3].Close(); err != nil {
		t.Fatalf("close node 3: %v", err)
	}
	finalWMs := mustAppendRecords(t, ctx, sk4, partID, epoch, "quorum4", 26, 5)
	lastWM := finalWMs[len(finalWMs)-1]

	// Verify node 4 membership, watermark, snapshot compaction boundary, and tail records.
	gotMembers, err := sk4.Members(ctx)
	if err != nil {
		t.Fatalf("sk4.Members: %v", err)
	}
	assertMembersEqual(t, gotMembers, []safekeeper.Member{
		{ID: 1, Addr: "127.0.0.1:37401"},
		{ID: 3, Addr: "127.0.0.1:37403"},
		{ID: 4, Addr: "127.0.0.1:37404"},
	})

	linWM, err := sk4.LinearizableWatermark(ctx)
	if err != nil {
		t.Fatalf("sk4.LinearizableWatermark: %v", err)
	}
	if linWM != lastWM {
		t.Fatalf("sk4.LinearizableWatermark=%+v, want %+v", linWM, lastWM)
	}

	if _, err := sk4.ReadRange(ctx, 1, 0); !errors.Is(err, safekeeper.ErrCompacted) {
		t.Fatalf("expected ErrCompacted for compacted prefix on joiner, got %v", err)
	}
	tailRecs, err := sk4.ReadRange(ctx, tailWMs[0].Index, 0)
	if err != nil {
		t.Fatalf("sk4.ReadRange(tail): %v", err)
	}
	// 5 records from tail (21..25) + 5 records from quorum4 (26..30) = 10.
	if len(tailRecs) != 10 {
		t.Fatalf("sk4 tail ReadRange got %d records, want 10", len(tailRecs))
	}
	if tailRecs[len(tailRecs)-1].Watermark != lastWM {
		t.Fatalf("last tail record watermark %+v != %+v", tailRecs[len(tailRecs)-1].Watermark, lastWM)
	}
}

func TestSafekeeper_ConfChange_RejectsRemovingLastVoter(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:   "cc-single",
		Epoch:         1,
		NodeIDs:       []uint64{1},
		PeerAddrs:     map[uint64]string{1: "127.0.0.1:47401"},
		TickInterval:  10 * time.Millisecond,
		ElectionTick:  8,
		HeartbeatTick: 1,
		Transport:     safekeeper.NewMemoryTransport(505),
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet(single): %v", err)
	}
	defer func() { _ = sk.Close() }()

	if _, err := sk.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}

	// Reject nodeID == 0.
	if err := sk.AddVoter(ctx, 0, "127.0.0.1:47400"); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("AddVoter(0) err=%v, want ErrInvalidConfig", err)
	}
	if err := sk.RemoveNode(ctx, 0); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("RemoveNode(0) err=%v, want ErrInvalidConfig", err)
	}

	// Reject removing the sole voter.
	err = sk.RemoveNode(ctx, 1)
	if !errors.Is(err, safekeeper.ErrLastVoter) || !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("RemoveNode(last voter) err=%v, want both ErrLastVoter and ErrInvalidConfig", err)
	}

	// Cluster remains completely healthy after rejection.
	m, err := sk.Members(ctx)
	if err != nil {
		t.Fatalf("Members: %v", err)
	}
	assertMembersEqual(t, m, []safekeeper.Member{{ID: 1, Addr: "127.0.0.1:47401"}})
	mustAppendRecords(t, ctx, sk, "cc-single", 1, "ok", 1, 2)
}

func TestSafekeeper_ConfChange_IdempotencyPeerUpdaterAndRollback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	const (
		partID = "cc-hooks"
		epoch  = uint64(1)
	)
	baseTr := safekeeper.NewMemoryTransport(606)
	recTr := newRecordingPeerTransport(baseTr)

	sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:   partID,
		Epoch:         epoch,
		NodeIDs:       []uint64{1, 2, 3},
		PeerAddrs:     map[uint64]string{1: "127.0.0.1:57401", 2: "127.0.0.1:57402", 3: "127.0.0.1:57403"},
		TickInterval:  10 * time.Millisecond,
		ElectionTick:  8,
		HeartbeatTick: 1,
		Transport:     recTr, // Auto-detected as PeerUpdater!
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet: %v", err)
	}
	defer func() { _ = sk.Close() }()

	if _, err := sk.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}

	// Joiner 4 uses baseTr so messages route cleanly.
	sk4, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:   partID,
		Epoch:         epoch,
		LocalNodeID:   4,
		PeerAddrs:     map[uint64]string{1: "127.0.0.1:57401", 2: "127.0.0.1:57402", 3: "127.0.0.1:57403"},
		Join:          true,
		TickInterval:  10 * time.Millisecond,
		ElectionTick:  8,
		HeartbeatTick: 1,
		Transport:     baseTr,
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet(joiner 4): %v", err)
	}
	defer func() { _ = sk4.Close() }()

	// AddVoter(4) invokes auto-detected PeerUpdater.AddPeer.
	if err := sk.AddVoter(ctx, 4, "127.0.0.1:57404"); err != nil {
		t.Fatalf("AddVoter(4): %v", err)
	}
	if addr, ok := recTr.peerAddr(4); !ok || addr != "127.0.0.1:57404" {
		t.Fatalf("PeerUpdater peer 4 = (%q, %v), want (127.0.0.1:57404, true)", addr, ok)
	}

	// Idempotent AddVoter with same addr succeeds cleanly.
	if err := sk.AddVoter(ctx, 4, "127.0.0.1:57404"); err != nil {
		t.Fatalf("idempotent AddVoter(4, same addr): %v", err)
	}

	// Updating addr for existing voter commits and updates Members() + PeerUpdater.
	if err := sk.AddVoter(ctx, 4, "127.0.0.1:57499"); err != nil {
		t.Fatalf("AddVoter(4, updated addr): %v", err)
	}
	if addr, ok := recTr.peerAddr(4); !ok || addr != "127.0.0.1:57499" {
		t.Fatalf("PeerUpdater updated peer 4 = (%q, %v), want (127.0.0.1:57499, true)", addr, ok)
	}
	m, err := sk4.Members(ctx)
	if err != nil {
		t.Fatalf("sk4.Members after addr update: %v", err)
	}
	assertMembersEqual(t, m, []safekeeper.Member{
		{ID: 1, Addr: "127.0.0.1:57401"},
		{ID: 2, Addr: "127.0.0.1:57402"},
		{ID: 3, Addr: "127.0.0.1:57403"},
		{ID: 4, Addr: "127.0.0.1:57499"},
	})

	// Removing a non-existent node is idempotent.
	if err := sk.RemoveNode(ctx, 99); err != nil {
		t.Fatalf("RemoveNode(99): %v", err)
	}

	// Removing node 4 invokes PeerUpdater.RemovePeer(4).
	if err := sk.RemoveNode(ctx, 4); err != nil {
		t.Fatalf("RemoveNode(4): %v", err)
	}
	if _, ok := recTr.peerAddr(4); ok {
		t.Fatalf("expected PeerUpdater.RemovePeer(4) to clear peer 4")
	}

	// Verify pre-propose AddPeer rollback when quorum cannot commit (partitioned / ctx cancelled).
	baseTr.SetDropPredicate(func(msg *raftpb.Message) bool {
		return msg.GetType() == raftpb.MsgApp || msg.GetType() == raftpb.MsgAppResp
	})
	shortCtx, shortCancel := context.WithTimeout(ctx, 250*time.Millisecond)
	addErr := sk.AddVoter(shortCtx, 5, "127.0.0.1:57405")
	shortCancel()
	if !errors.Is(addErr, context.DeadlineExceeded) {
		baseTr.Heal()
		t.Fatalf("expected DeadlineExceeded when replication blocked, got %v", addErr)
	}
	if _, ok := recTr.peerAddr(5); ok {
		baseTr.Heal()
		t.Fatalf("expected pre-propose AddPeer(5) to roll back when uncommitted")
	}
	baseTr.Heal()

	// Verify Join without LocalNodeID is rejected.
	if _, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID: partID,
		Epoch:       epoch,
		Join:        true,
	}); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("Join without LocalNodeID err=%v, want ErrInvalidConfig", err)
	}

	// Verify concurrent AddVoter/RemoveNode serialize cleanly without race or error.
	sk6, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:   partID,
		Epoch:         epoch,
		LocalNodeID:   6,
		Join:          true,
		TickInterval:  10 * time.Millisecond,
		ElectionTick:  8,
		HeartbeatTick: 1,
		Transport:     baseTr,
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet(joiner 6): %v", err)
	}
	defer func() { _ = sk6.Close() }()

	var wg sync.WaitGroup
	errCh := make(chan error, 2)
	wg.Add(2)
	go func() {
		defer wg.Done()
		if err := sk.AddVoter(ctx, 6, "127.0.0.1:57406"); err != nil {
			errCh <- fmt.Errorf("concurrent AddVoter(6): %w", err)
		}
	}()
	go func() {
		defer wg.Done()
		if err := sk.RemoveNode(ctx, 5); err != nil {
			errCh <- fmt.Errorf("concurrent RemoveNode(5): %w", err)
		}
	}()
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	added, removed := recTr.snapshotCounts()
	if added == 0 || removed == 0 {
		t.Fatalf("expected non-zero PeerUpdater add/remove counts, got added=%d removed=%d", added, removed)
	}
}

func TestSafekeeper_ConfChange_AddVoterAfterCompactPreservesUncompactedCommands(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const (
		partID = "cc-preserve-uncompacted"
		epoch  = uint64(1)
	)
	baseDir := t.TempDir()
	nodeDir := func(id uint64) string {
		return filepath.Join(baseDir, fmt.Sprintf("n%d", id))
	}

	openNode := func(tr *safekeeper.MemoryTransport, id uint64, nodeIDs []uint64, join bool) *safekeeper.Loglet {
		t.Helper()
		w, err := safekeeper.OpenDiskWALStore(nodeDir(id), safekeeper.DiskWALOptions{DisableSync: true})
		if err != nil {
			t.Fatalf("OpenDiskWALStore(%d): %v", id, err)
		}
		sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
			PartitionID:   partID,
			Epoch:         epoch,
			NodeIDs:       nodeIDs,
			LocalNodeID:   id,
			Join:          join,
			TickInterval:  10 * time.Millisecond,
			ElectionTick:  8,
			HeartbeatTick: 1,
			Transport:     tr,
			WALFactory:    func(uint64) safekeeper.WALStore { return w },
		})
		if err != nil {
			_ = w.Close()
			t.Fatalf("NewClusterLoglet(%d): %v", id, err)
		}
		return sk
	}

	tr1 := safekeeper.NewMemoryTransport(701)
	n1 := openNode(tr1, 1, []uint64{1, 2, 3}, false)
	n2 := openNode(tr1, 2, []uint64{1, 2, 3}, false)
	n3 := openNode(tr1, 3, []uint64{1, 2, 3}, false)

	if _, err := n1.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}

	// Write 5 records with all 3 nodes online, then shut down node 3 so its WAL
	// lags behind the upcoming compaction boundary K and MUST catch up via MsgSnap.
	mustAppendRecords(t, ctx, n1, partID, epoch, "compacted", 1, 5)
	if err := n3.Close(); err != nil {
		t.Fatalf("Close lagging node 3: %v", err)
	}

	// Write 5 more records and compact live nodes {1, 2} strictly through K.
	wms1Tail := mustAppendRecords(t, ctx, n1, partID, epoch, "compacted", 6, 5)
	compactK := wms1Tail[len(wms1Tail)-1].Index
	for _, l := range []*safekeeper.Loglet{n1, n2} {
		waitCompactBefore(t, ctx, l, compactK)
	}

	// Append 10 uncompacted commands strictly after K (K+1..K+10).
	wms2 := mustAppendRecords(t, ctx, n1, partID, epoch, "retained", 11, 10)

	// Start fresh joiner 4 and admit via AddVoter (refreshes transfer snapshot
	// at J = appliedIndex carrying CompactedIndex = K and RetainedRecords = wms2).
	n4 := openNode(tr1, 4, nil, true)
	if err := n1.AddVoter(ctx, 4, "127.0.0.1:47404"); err != nil {
		t.Fatalf("AddVoter(4): %v", err)
	}

	// Restart lagging existing follower 3 from its old WAL so it ALSO catches up
	// via the transfer snapshot at J.
	n3 = openNode(tr1, 3, []uint64{1, 2, 3}, false)

	// Append 2 post-join commands so snapshot receivers serve BOTH snapshot-retained
	// records (K .. J] AND post-snapshot storage records (J .. committed] seamlessly.
	wms3 := mustAppendRecords(t, ctx, n1, partID, epoch, "postjoin", 21, 2)
	wantAll := append(append([]replication.Watermark(nil), wms2...), wms3...)

	// ALL 4 nodes (leaders/voters 1 & 2, lagging follower 3, AND fresh joiner 4)
	// must read EVERY uncompacted command from K+1 with zero ErrCompacted!
	for id, l := range map[uint64]*safekeeper.Loglet{1: n1, 2: n2, 3: n3, 4: n4} {
		wm, err := l.LinearizableWatermark(ctx)
		if err != nil {
			t.Fatalf("live node %d LinearizableWatermark: %v", id, err)
		}
		if wm != wantAll[len(wantAll)-1] {
			t.Fatalf("live node %d Watermark=%+v, want %+v", id, wm, wantAll[len(wantAll)-1])
		}
		if _, err := l.ReadRange(ctx, compactK, 0); !errors.Is(err, safekeeper.ErrCompacted) {
			t.Fatalf("live node %d ReadRange(%d) err=%v, want ErrCompacted", id, compactK, err)
		}
		recs, err := l.ReadRange(ctx, compactK+1, 0)
		if err != nil {
			t.Fatalf("live node %d ReadRange(%d): %v", id, compactK+1, err)
		}
		if len(recs) != len(wantAll) {
			t.Fatalf("live node %d ReadRange(%d) returned %d records, want %d", id, compactK+1, len(recs), len(wantAll))
		}
		for i, wantWM := range wantAll {
			if recs[i].Watermark != wantWM {
				t.Fatalf("live node %d rec[%d] watermark=%+v, want %+v", id, i, recs[i].Watermark, wantWM)
			}
		}
	}

	// Also verify partial CompactBefore strictly inside the snapshot-retained
	// window (K < partialC < J) trims RetainedRecords on joiner 4 cleanly and
	// persists across restart.
	partialC := wms2[2].Index // 3rd retained command (13th overall)
	waitCompactBefore(t, ctx, n4, partialC)
	if _, err := n4.ReadRange(ctx, partialC, 0); !errors.Is(err, safekeeper.ErrCompacted) {
		t.Fatalf("live node 4 ReadRange(partialC=%d) err=%v, want ErrCompacted", partialC, err)
	}
	trimmedRecs, err := n4.ReadRange(ctx, partialC+1, 0)
	if err != nil {
		t.Fatalf("live node 4 ReadRange(partialC+1=%d): %v", partialC+1, err)
	}
	wantTrimmed := wantAll[3:] // 7 remaining retained + 2 postjoin = 9
	if len(trimmedRecs) != len(wantTrimmed) {
		t.Fatalf("live node 4 ReadRange(partialC+1) got %d records, want %d", len(trimmedRecs), len(wantTrimmed))
	}

	// Close and reopen ALL 4 nodes from DiskWALStore and re-verify ReadRange
	// after crash/restart recovery on leaders, lagging follower 3, AND joiner 4!
	_ = n4.Close()
	_ = n1.Close()
	_ = n2.Close()
	_ = n3.Close()

	tr2 := safekeeper.NewMemoryTransport(702)
	r1 := openNode(tr2, 1, []uint64{1, 2, 3}, false)
	r2 := openNode(tr2, 2, []uint64{1, 2, 3}, false)
	r3 := openNode(tr2, 3, []uint64{1, 2, 3}, false)
	r4 := openNode(tr2, 4, nil, true)
	defer func() {
		_ = r1.Close()
		_ = r2.Close()
		_ = r3.Close()
		_ = r4.Close()
	}()

	if _, err := r1.WaitLeader(ctx); err != nil {
		t.Fatalf("reopen WaitLeader: %v", err)
	}
	for id, l := range map[uint64]*safekeeper.Loglet{1: r1, 2: r2, 3: r3} {
		recs, err := l.ReadRange(ctx, compactK+1, 0)
		if err != nil {
			t.Fatalf("reopened node %d ReadRange(%d): %v", id, compactK+1, err)
		}
		if len(recs) != len(wantAll) {
			t.Fatalf("reopened node %d ReadRange(%d) returned %d records, want %d", id, compactK+1, len(recs), len(wantAll))
		}
		for i, wantWM := range wantAll {
			if recs[i].Watermark != wantWM {
				t.Fatalf("reopened node %d rec[%d] watermark=%+v, want %+v", id, i, recs[i].Watermark, wantWM)
			}
		}
	}
	if _, err := r4.ReadRange(ctx, partialC, 0); !errors.Is(err, safekeeper.ErrCompacted) {
		t.Fatalf("reopened node 4 ReadRange(partialC=%d) err=%v, want ErrCompacted", partialC, err)
	}
	reopenTrimmed, err := r4.ReadRange(ctx, partialC+1, 0)
	if err != nil {
		t.Fatalf("reopened node 4 ReadRange(partialC+1=%d): %v", partialC+1, err)
	}
	if len(reopenTrimmed) != len(wantTrimmed) {
		t.Fatalf("reopened node 4 ReadRange(partialC+1) got %d records, want %d", len(reopenTrimmed), len(wantTrimmed))
	}
	for i, wantWM := range wantTrimmed {
		if reopenTrimmed[i].Watermark != wantWM {
			t.Fatalf("reopened node 4 rec[%d] watermark=%+v, want %+v", i, reopenTrimmed[i].Watermark, wantWM)
		}
	}
}

func TestSafekeeper_ConfChange_OfflineJoinerCatchesUpAfterEarlierCompactBefore(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const (
		partID = "cc-offline-joiner-hist-compact"
		epoch  = uint64(1)
	)
	baseDir := t.TempDir()
	nodeDir := func(id uint64) string {
		return filepath.Join(baseDir, fmt.Sprintf("n%d", id))
	}

	openNode := func(tr *safekeeper.MemoryTransport, id uint64, nodeIDs []uint64, join bool) *safekeeper.Loglet {
		t.Helper()
		w, err := safekeeper.OpenDiskWALStore(nodeDir(id), safekeeper.DiskWALOptions{DisableSync: true})
		if err != nil {
			t.Fatalf("OpenDiskWALStore(%d): %v", id, err)
		}
		sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
			PartitionID:   partID,
			Epoch:         epoch,
			NodeIDs:       nodeIDs,
			LocalNodeID:   id,
			Join:          join,
			TickInterval:  10 * time.Millisecond,
			ElectionTick:  8,
			HeartbeatTick: 1,
			Transport:     tr,
			WALFactory:    func(uint64) safekeeper.WALStore { return w },
		})
		if err != nil {
			_ = w.Close()
			t.Fatalf("NewClusterLoglet(%d): %v", id, err)
		}
		return sk
	}

	tr := safekeeper.NewMemoryTransport(703)
	n1 := openNode(tr, 1, []uint64{1, 2, 3}, false)
	n2 := openNode(tr, 2, []uint64{1, 2, 3}, false)
	n3 := openNode(tr, 3, []uint64{1, 2, 3}, false)
	defer func() {
		_ = n1.Close()
		_ = n2.Close()
		_ = n3.Close()
	}()

	if _, err := n1.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}

	// Write 15 records BEFORE any compaction.
	wmsPre := mustAppendRecords(t, ctx, n1, partID, epoch, "pre", 1, 15)

	// Admit OFFLINE voter 4 BEFORE any compaction (node 4 is not running yet!).
	if err := n1.AddVoter(ctx, 4, "127.0.0.1:47504"); err != nil {
		t.Fatalf("AddVoter(4 while offline): %v", err)
	}

	// Write 5 more records after admission.
	wmsPost := mustAppendRecords(t, ctx, n1, partID, epoch, "post", 16, 5)

	// Compact at an EARLIER command index C < admissionIndex!
	compactC := wmsPre[9].Index // 10th record, strictly before AddVoter(4)
	for _, l := range []*safekeeper.Loglet{n1, n2, n3} {
		waitCompactBefore(t, ctx, l, compactC)
	}

	// Now start offline joiner node 4: it MUST receive a transfer snapshot whose
	// ConfState includes node 4 (NOT the historical ConfState at compactC!) and
	// catch up cleanly.
	n4 := openNode(tr, 4, nil, true)
	defer func() { _ = n4.Close() }()

	gotMembers, err := n4.Members(ctx)
	if err != nil {
		t.Fatalf("n4.Members: %v", err)
	}
	assertMembersEqual(t, gotMembers, []safekeeper.Member{
		{ID: 1},
		{ID: 2},
		{ID: 3},
		{ID: 4, Addr: "127.0.0.1:47504"},
	})
	wm4, err := n4.LinearizableWatermark(ctx)
	if err != nil {
		t.Fatalf("n4.LinearizableWatermark: %v", err)
	}
	if wm4 != wmsPost[len(wmsPost)-1] {
		t.Fatalf("n4 Watermark=%+v, want %+v", wm4, wmsPost[len(wmsPost)-1])
	}

	// Verify writes through node 4 succeed AND existing nodes still retain ALL
	// uncompacted commands after compactC (5 pre + 5 post + 3 live = 13).
	wmsLive := mustAppendRecords(t, ctx, n4, partID, epoch, "live", 21, 3)
	recs1, err := n1.ReadRange(ctx, compactC+1, 0)
	if err != nil {
		t.Fatalf("n1.ReadRange(%d): %v", compactC+1, err)
	}
	if len(recs1) != 13 {
		t.Fatalf("n1.ReadRange(%d) returned %d records, want 13", compactC+1, len(recs1))
	}
	if recs1[len(recs1)-1].Watermark != wmsLive[len(wmsLive)-1] {
		t.Fatalf("last record watermark=%+v, want %+v", recs1[len(recs1)-1].Watermark, wmsLive[len(wmsLive)-1])
	}
}

func TestSafekeeper_ConfChange_BootstrapLogDeterministicAcrossDifferingPeerAddrs(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	const (
		partID = "cc-det-bootstrap"
		epoch  = uint64(1)
	)
	baseDir := t.TempDir()
	nodeDirs := map[uint64]string{
		1: filepath.Join(baseDir, "n1"),
		2: filepath.Join(baseDir, "n2"),
		3: filepath.Join(baseDir, "n3"),
	}
	// Deliberately give each replica a DIFFERENT local Config.PeerAddrs map.
	differingAddrs := map[uint64]map[uint64]string{
		1: {1: "10.0.0.1:7401", 2: "10.0.0.2:7402"},
		2: {2: "192.168.1.2:7402", 3: "192.168.1.3:7403"},
		3: nil,
	}

	tr := safekeeper.NewMemoryTransport(704)
	nodes := make(map[uint64]*safekeeper.Loglet, 3)
	for _, id := range []uint64{1, 2, 3} {
		w, err := safekeeper.OpenDiskWALStore(nodeDirs[id], safekeeper.DiskWALOptions{DisableSync: true})
		if err != nil {
			t.Fatalf("OpenDiskWALStore(%d): %v", id, err)
		}
		sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
			PartitionID:   partID,
			Epoch:         epoch,
			NodeIDs:       []uint64{1, 2, 3},
			LocalNodeID:   id,
			PeerAddrs:     differingAddrs[id],
			TickInterval:  10 * time.Millisecond,
			ElectionTick:  8,
			HeartbeatTick: 1,
			Transport:     tr,
			WALFactory:    func(uint64) safekeeper.WALStore { return w },
		})
		if err != nil {
			_ = w.Close()
			t.Fatalf("NewClusterLoglet(%d): %v", id, err)
		}
		nodes[id] = sk
	}

	if _, err := nodes[1].WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}
	mustAppendRecords(t, ctx, nodes[1], partID, epoch, "det", 1, 5)
	for _, id := range []uint64{1, 2, 3} {
		if _, err := nodes[id].Members(ctx); err != nil {
			t.Fatalf("node %d Members: %v", id, err)
		}
	}
	for _, id := range []uint64{1, 2, 3} {
		_ = nodes[id].Close()
	}

	// Load all 3 WALs directly and verify bootstrap entries 1..3 are byte-for-byte
	// identical across all replicas regardless of differing Config.PeerAddrs.
	var ref [3]*raftpb.Entry
	for _, id := range []uint64{1, 2, 3} {
		w, err := safekeeper.OpenDiskWALStore(nodeDirs[id], safekeeper.DiskWALOptions{DisableSync: true})
		if err != nil {
			t.Fatalf("reopen DiskWALStore(%d): %v", id, err)
		}
		st, err := w.Load()
		_ = w.Close()
		if err != nil {
			t.Fatalf("Load WAL(%d): %v", id, err)
		}
		if len(st.Entries) < 3 {
			t.Fatalf("node %d WAL has only %d entries, want >= 3", id, len(st.Entries))
		}
		for i := 0; i < 3; i++ {
			e := st.Entries[i]
			if id == 1 {
				ref[i] = e
				continue
			}
			if e.GetIndex() != ref[i].GetIndex() || e.GetTerm() != ref[i].GetTerm() ||
				e.GetType() != ref[i].GetType() || !slices.Equal(e.GetData(), ref[i].GetData()) {
				t.Fatalf("divergent bootstrap entry %d between node 1 and node %d: got (%d,%d,%v,%x), want (%d,%d,%v,%x)",
					i+1, id, e.GetIndex(), e.GetTerm(), e.GetType(), e.GetData(),
					ref[i].GetIndex(), ref[i].GetTerm(), ref[i].GetType(), ref[i].GetData())
			}
		}
	}
}

func TestSafekeeper_ConfChange_ExistingVoterAddrUpdatePreservesRouteOnTimeout(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	const (
		partID = "cc-2voter-addr-update"
		epoch  = uint64(1)
	)
	baseTr := safekeeper.NewMemoryTransport(705)
	recTr1 := newRecordingPeerTransport(baseTr)
	initAddrs := map[uint64]string{
		1: "127.0.0.1:58401",
		2: "127.0.0.1:58402",
	}

	n1, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:   partID,
		Epoch:         epoch,
		NodeIDs:       []uint64{1, 2},
		LocalNodeID:   1,
		PeerAddrs:     initAddrs,
		TickInterval:  10 * time.Millisecond,
		ElectionTick:  8,
		HeartbeatTick: 1,
		Transport:     recTr1,
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet(1): %v", err)
	}
	defer func() { _ = n1.Close() }()

	n2, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:   partID,
		Epoch:         epoch,
		NodeIDs:       []uint64{1, 2},
		LocalNodeID:   2,
		PeerAddrs:     initAddrs,
		TickInterval:  10 * time.Millisecond,
		ElectionTick:  8,
		HeartbeatTick: 1,
		Transport:     baseTr,
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet(2): %v", err)
	}
	defer func() { _ = n2.Close() }()

	if _, err := n1.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}
	// Verify initial route for peer 2 is registered from seed PeerAddrs.
	if addr, ok := recTr1.peerAddr(2); !ok || addr != "127.0.0.1:58402" {
		t.Fatalf("initial peer 2 route = (%q, %v), want (127.0.0.1:58402, true)", addr, ok)
	}
	addedBefore, removedBefore := recTr1.snapshotCounts()

	// Block replication so updating existing voter 2's address cannot commit.
	baseTr.SetDropPredicate(func(msg *raftpb.Message) bool {
		return msg.GetType() == raftpb.MsgApp || msg.GetType() == raftpb.MsgAppResp
	})
	shortCtx, shortCancel := context.WithTimeout(ctx, 250*time.Millisecond)
	updErr := n1.AddVoter(shortCtx, 2, "127.0.0.1:59999")
	shortCancel()
	if !errors.Is(updErr, context.DeadlineExceeded) {
		baseTr.Heal()
		t.Fatalf("expected DeadlineExceeded when replication blocked, got %v", updErr)
	}

	// Existing voter's committed route MUST NOT have been pre-mutated or rolled
	// back/removed on timeout!
	addedAfter, removedAfter := recTr1.snapshotCounts()
	if addedAfter != addedBefore || removedAfter != removedBefore {
		baseTr.Heal()
		t.Fatalf("PeerUpdater mutated during uncommitted existing-voter addr update: added %d->%d, removed %d->%d",
			addedBefore, addedAfter, removedBefore, removedAfter)
	}
	if addr, ok := recTr1.peerAddr(2); !ok || addr != "127.0.0.1:58402" {
		baseTr.Heal()
		t.Fatalf("existing peer 2 route clobbered on timeout: got (%q, %v), want (127.0.0.1:58402, true)", addr, ok)
	}

	// Heal network: 2-voter quorum stays connected, commits the addr update (or
	// a fresh update), and updates PeerUpdater on commit.
	baseTr.Heal()
	mustAppendRecords(t, ctx, n1, partID, epoch, "post-heal", 1, 3)
	if err := n1.AddVoter(ctx, 2, "127.0.0.1:59999"); err != nil {
		t.Fatalf("AddVoter(2, new addr after heal): %v", err)
	}
	if addr, ok := recTr1.peerAddr(2); !ok || addr != "127.0.0.1:59999" {
		t.Fatalf("committed peer 2 route = (%q, %v), want (127.0.0.1:59999, true)", addr, ok)
	}
	m2, err := n2.Members(ctx)
	if err != nil {
		t.Fatalf("n2.Members: %v", err)
	}
	assertMembersEqual(t, m2, []safekeeper.Member{
		{ID: 1, Addr: "127.0.0.1:58401"},
		{ID: 2, Addr: "127.0.0.1:59999"},
	})
}

func TestSafekeeper_ConfChange_ReadRangeMetadataOnlyRetainedWindow(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const (
		partID = "cc-meta-only-retained"
		epoch  = uint64(1)
	)
	baseDir := t.TempDir()
	nodeDir := func(id uint64) string {
		return filepath.Join(baseDir, fmt.Sprintf("n%d", id))
	}
	openNode := func(tr *safekeeper.MemoryTransport, id uint64, nodeIDs []uint64, join bool) *safekeeper.Loglet {
		t.Helper()
		w, err := safekeeper.OpenDiskWALStore(nodeDir(id), safekeeper.DiskWALOptions{DisableSync: true})
		if err != nil {
			t.Fatalf("OpenDiskWALStore(%d): %v", id, err)
		}
		sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
			PartitionID:   partID,
			Epoch:         epoch,
			NodeIDs:       nodeIDs,
			LocalNodeID:   id,
			Join:          join,
			TickInterval:  10 * time.Millisecond,
			ElectionTick:  8,
			HeartbeatTick: 1,
			Transport:     tr,
			WALFactory:    func(uint64) safekeeper.WALStore { return w },
		})
		if err != nil {
			_ = w.Close()
			t.Fatalf("NewClusterLoglet(%d): %v", id, err)
		}
		return sk
	}

	tr1 := safekeeper.NewMemoryTransport(801)
	n1 := openNode(tr1, 1, []uint64{1, 2, 3}, false)
	n2 := openNode(tr1, 2, []uint64{1, 2, 3}, false)
	n3 := openNode(tr1, 3, []uint64{1, 2, 3}, false)

	if _, err := n1.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}

	// Write 5 records and compact strictly through C = wms1[4].Index.
	wms1 := mustAppendRecords(t, ctx, n1, partID, epoch, "pre", 1, 5)
	compactC := wms1[len(wms1)-1].Index
	for _, l := range []*safekeeper.Loglet{n1, n2, n3} {
		waitCompactBefore(t, ctx, l, compactC)
	}

	// Immediately admit joiner 4 with NO commands between compactC and AddVoter
	// so the transfer snapshot window (compactC .. J] contains ONLY ConfChange
	// metadata (zero command records -> empty RetainedRecords).
	n4 := openNode(tr1, 4, nil, true)
	if err := n1.AddVoter(ctx, 4, "127.0.0.1:60404"); err != nil {
		t.Fatalf("AddVoter(4): %v", err)
	}

	// Append subsequent commands strictly after AddVoter(4).
	postWMs := mustAppendRecords(t, ctx, n1, partID, epoch, "post", 6, 4)

	// Joiner 4 must return ErrCompacted for compactC, and MUST succeed on
	// ReadRange(compactC+1) returning all subsequent commands (NOT ErrCompacted!).
	if _, err := n4.ReadRange(ctx, compactC, 0); !errors.Is(err, safekeeper.ErrCompacted) {
		t.Fatalf("live n4.ReadRange(compactC=%d) err=%v, want ErrCompacted", compactC, err)
	}
	recs, err := n4.ReadRange(ctx, compactC+1, 0)
	if err != nil {
		t.Fatalf("live n4.ReadRange(compactC+1=%d): %v", compactC+1, err)
	}
	if len(recs) != len(postWMs) {
		t.Fatalf("live n4.ReadRange(compactC+1) got %d records, want %d", len(recs), len(postWMs))
	}
	for i, wantWM := range postWMs {
		if recs[i].Watermark != wantWM {
			t.Fatalf("live n4 rec[%d] watermark=%+v, want %+v", i, recs[i].Watermark, wantWM)
		}
	}

	// Verify the same invariant holds after full DiskWALStore restart.
	_ = n1.Close()
	_ = n2.Close()
	_ = n3.Close()
	_ = n4.Close()

	tr2 := safekeeper.NewMemoryTransport(802)
	r1 := openNode(tr2, 1, []uint64{1, 2, 3}, false)
	r2 := openNode(tr2, 2, []uint64{1, 2, 3}, false)
	r3 := openNode(tr2, 3, []uint64{1, 2, 3}, false)
	r4 := openNode(tr2, 4, nil, true)
	defer func() {
		_ = r1.Close()
		_ = r2.Close()
		_ = r3.Close()
		_ = r4.Close()
	}()

	if _, err := r4.WaitLeader(ctx); err != nil {
		t.Fatalf("reopen WaitLeader: %v", err)
	}
	if _, err := r4.ReadRange(ctx, compactC, 0); !errors.Is(err, safekeeper.ErrCompacted) {
		t.Fatalf("reopened n4.ReadRange(compactC=%d) err=%v, want ErrCompacted", compactC, err)
	}
	reopenRecs, err := r4.ReadRange(ctx, compactC+1, 0)
	if err != nil {
		t.Fatalf("reopened n4.ReadRange(compactC+1=%d): %v", compactC+1, err)
	}
	if len(reopenRecs) != len(postWMs) {
		t.Fatalf("reopened n4.ReadRange(compactC+1) got %d records, want %d", len(reopenRecs), len(postWMs))
	}
}

func TestSafekeeper_ConfChange_SnapshotInstallRemovesDepartedPeerRoutes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const (
		partID = "cc-snap-remove-departed"
		epoch  = uint64(1)
	)
	baseDir := t.TempDir()
	nodeDir := func(id uint64) string {
		return filepath.Join(baseDir, fmt.Sprintf("n%d", id))
	}
	initAddrs := map[uint64]string{
		1: "127.0.0.1:61401",
		2: "127.0.0.1:61402",
		3: "127.0.0.1:61403",
	}
	baseTr := safekeeper.NewMemoryTransport(803)

	openNode := func(id uint64, tr safekeeper.Transport, nodeIDs []uint64, peerAddrs map[uint64]string, join bool) *safekeeper.Loglet {
		t.Helper()
		w, err := safekeeper.OpenDiskWALStore(nodeDir(id), safekeeper.DiskWALOptions{DisableSync: true})
		if err != nil {
			t.Fatalf("OpenDiskWALStore(%d): %v", id, err)
		}
		sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
			PartitionID:   partID,
			Epoch:         epoch,
			NodeIDs:       nodeIDs,
			LocalNodeID:   id,
			PeerAddrs:     peerAddrs,
			Join:          join,
			TickInterval:  10 * time.Millisecond,
			ElectionTick:  8,
			HeartbeatTick: 1,
			Transport:     tr,
			WALFactory:    func(uint64) safekeeper.WALStore { return w },
		})
		if err != nil {
			_ = w.Close()
			t.Fatalf("NewClusterLoglet(%d): %v", id, err)
		}
		return sk
	}

	n1 := openNode(1, baseTr, []uint64{1, 2, 3}, initAddrs, false)
	n2 := openNode(2, baseTr, []uint64{1, 2, 3}, initAddrs, false)
	recTr3Init := newRecordingPeerTransport(baseTr)
	n3 := openNode(3, recTr3Init, []uint64{1, 2, 3}, initAddrs, false)
	defer func() {
		_ = n1.Close()
		_ = n2.Close()
	}()

	if _, err := n1.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}
	mustAppendRecords(t, ctx, n1, partID, epoch, "init", 1, 3)

	// Shut down node 3 so it misses AddVoter(4) and RemoveNode(2).
	if err := n3.Close(); err != nil {
		t.Fatalf("Close node 3: %v", err)
	}

	// Admit node 4, remove node 2, write records, and compact {1, 4} past the
	// removal so node 3 MUST catch up via MsgSnap carrying {1, 3, 4}.
	n4 := openNode(4, baseTr, nil, initAddrs, true)
	defer func() { _ = n4.Close() }()
	if err := n1.AddVoter(ctx, 4, "127.0.0.1:61404"); err != nil {
		t.Fatalf("AddVoter(4): %v", err)
	}
	if err := n1.RemoveNode(ctx, 2); err != nil {
		t.Fatalf("RemoveNode(2): %v", err)
	}
	wmsPost := mustAppendRecords(t, ctx, n1, partID, epoch, "post", 4, 5)
	compactIdx := wmsPost[len(wmsPost)-1].Index
	for _, l := range []*safekeeper.Loglet{n1, n4} {
		waitCompactBefore(t, ctx, l, compactIdx)
	}

	// Reopen lagging node 3 with a recording transport seeded with old {1,2,3}:
	// before snapshot install it holds peer 2; after snapshot install it MUST
	// remove obsolete peer 2 and register active peer 4!
	recTr3 := newRecordingPeerTransport(baseTr)
	n3Reopen := openNode(3, recTr3, []uint64{1, 2, 3}, initAddrs, false)
	defer func() { _ = n3Reopen.Close() }()

	gotMembers, err := n3Reopen.Members(ctx)
	if err != nil {
		t.Fatalf("n3Reopen.Members: %v", err)
	}
	assertMembersEqual(t, gotMembers, []safekeeper.Member{
		{ID: 1, Addr: "127.0.0.1:61401"},
		{ID: 3, Addr: "127.0.0.1:61403"},
		{ID: 4, Addr: "127.0.0.1:61404"},
	})

	if _, stillHas2 := recTr3.peerAddr(2); stillHas2 {
		t.Fatalf("expected snapshot install on lagging node 3 to remove departed peer 2 route")
	}
	if addr4, has4 := recTr3.peerAddr(4); !has4 || addr4 != "127.0.0.1:61404" {
		t.Fatalf("expected snapshot install on lagging node 3 to add peer 4 route, got (%q, %v)", addr4, has4)
	}
}

func TestSafekeeper_ConfChange_IdempotentNoOpsDoNotMutatePeerRoutes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	const (
		partID = "cc-idempotent-noop-routes"
		epoch  = uint64(1)
	)
	baseTr := safekeeper.NewMemoryTransport(804)
	recTr := newRecordingPeerTransport(baseTr)

	sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:   partID,
		Epoch:         epoch,
		NodeIDs:       []uint64{1, 2, 3},
		TickInterval:  10 * time.Millisecond,
		ElectionTick:  8,
		HeartbeatTick: 1,
		Transport:     recTr,
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet: %v", err)
	}
	defer func() { _ = sk.Close() }()

	if _, err := sk.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}

	sk4, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:   partID,
		Epoch:         epoch,
		LocalNodeID:   4,
		Join:          true,
		TickInterval:  10 * time.Millisecond,
		ElectionTick:  8,
		HeartbeatTick: 1,
		Transport:     baseTr,
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet(4): %v", err)
	}
	defer func() { _ = sk4.Close() }()

	if err := sk.AddVoter(ctx, 4, "127.0.0.1:62404"); err != nil {
		t.Fatalf("AddVoter(4): %v", err)
	}
	// Ensure all 3 local nodes in sk have applied AddVoter(4) before snapshotting
	// PeerUpdater call counts.
	if _, err := sk.Members(ctx); err != nil {
		t.Fatalf("Members: %v", err)
	}
	time.Sleep(30 * time.Millisecond)

	addedBefore, removedBefore := recTr.snapshotCounts()

	// Idempotent AddVoter (same addr) and idempotent RemoveNode (absent node)
	// MUST NOT mutate PeerUpdater routes from the caller goroutine.
	if err := sk.AddVoter(ctx, 4, "127.0.0.1:62404"); err != nil {
		t.Fatalf("idempotent AddVoter(4): %v", err)
	}
	if err := sk.RemoveNode(ctx, 99); err != nil {
		t.Fatalf("idempotent RemoveNode(99): %v", err)
	}

	addedAfter, removedAfter := recTr.snapshotCounts()
	if addedAfter != addedBefore || removedAfter != removedBefore {
		t.Fatalf("idempotent conf-change no-ops mutated PeerUpdater: added %d->%d, removed %d->%d",
			addedBefore, addedAfter, removedBefore, removedAfter)
	}
}

func TestSafekeeper_ConfChange_TransferSnapshotSizeBudgetFailClosedAndRecoversAfterCompact(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const (
		partID = "cc-transfer-snap-budget"
		epoch  = uint64(1)
	)
	baseTr := safekeeper.NewMemoryTransport(805)
	recTr := newRecordingPeerTransport(baseTr)

	sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:              partID,
		Epoch:                    epoch,
		NodeIDs:                  []uint64{1, 2, 3},
		TickInterval:             10 * time.Millisecond,
		ElectionTick:             8,
		HeartbeatTick:            1,
		MaxTransferSnapshotBytes: 2048, // Tight 2 KiB cap to trigger budget check
		Transport:                recTr,
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet: %v", err)
	}
	defer func() { _ = sk.Close() }()

	if _, err := sk.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}

	// Compact once so g.compactedIndex > 0 (new joiners will need a transfer snapshot).
	wmsPre := mustAppendRecords(t, ctx, sk, partID, epoch, "pre", 1, 3)
	waitCompactBefore(t, ctx, sk, wmsPre[len(wmsPre)-1].Index)

	// Append uncompacted payloads exceeding the 2 KiB transfer snapshot budget.
	bigPayload := bytes.Repeat([]byte("A"), 512)
	var latestWM replication.Watermark
	for i := 1; i <= 6; i++ {
		wm, err := sk.Append(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: partID, Epoch: epoch},
			IdempotencyKey: fmt.Sprintf("big-%d", i),
			Payload:        bigPayload,
		})
		if err != nil {
			t.Fatalf("Append big-%d: %v", i, err)
		}
		latestWM = wm
	}

	sk4, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:              partID,
		Epoch:                    epoch,
		LocalNodeID:              4,
		Join:                     true,
		TickInterval:             10 * time.Millisecond,
		ElectionTick:             8,
		HeartbeatTick:            1,
		MaxTransferSnapshotBytes: 2048,
		Transport:                baseTr,
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet(4): %v", err)
	}
	defer func() { _ = sk4.Close() }()

	// AddVoter(4) MUST fail closed with ErrTransferSnapshotTooLarge without
	// admitting node 4 or leaving behind a stale provisional peer route.
	if err := sk.AddVoter(ctx, 4, "127.0.0.1:63404"); !errors.Is(err, safekeeper.ErrTransferSnapshotTooLarge) {
		t.Fatalf("AddVoter(4) with oversized retained tail err=%v, want ErrTransferSnapshotTooLarge", err)
	}
	if _, ok := recTr.peerAddr(4); ok {
		t.Fatalf("expected provisional peer route for 4 to roll back on ErrTransferSnapshotTooLarge")
	}
	mBefore, err := sk.Members(ctx)
	if err != nil {
		t.Fatalf("Members before compact: %v", err)
	}
	assertMembersEqual(t, mBefore, []safekeeper.Member{{ID: 1}, {ID: 2}, {ID: 3}})

	// Compact through latestWM so the retained tail shrinks within budget, then
	// retry AddVoter(4): it must now succeed cleanly!
	waitCompactBefore(t, ctx, sk, latestWM.Index)
	if err := sk.AddVoter(ctx, 4, "127.0.0.1:63404"); err != nil {
		t.Fatalf("AddVoter(4) after CompactBefore: %v", err)
	}
	mAfter, err := sk4.Members(ctx)
	if err != nil {
		t.Fatalf("sk4.Members: %v", err)
	}
	assertMembersEqual(t, mAfter, []safekeeper.Member{
		{ID: 1},
		{ID: 2},
		{ID: 3},
		{ID: 4, Addr: "127.0.0.1:63404"},
	})
}

func TestSafekeeper_ConfChange_LeaderRejectsOversizedFollowerForwardedAddVoter(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const (
		partID = "cc-forwarded-snap-budget"
		epoch  = uint64(1)
	)
	tr := safekeeper.NewMemoryTransport(806)
	nodes := make(map[uint64]*safekeeper.Loglet, 4)
	for _, id := range []uint64{1, 2, 3} {
		sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
			PartitionID:              partID,
			Epoch:                    epoch,
			NodeIDs:                  []uint64{1, 2, 3},
			LocalNodeID:              id,
			TickInterval:             10 * time.Millisecond,
			ElectionTick:             8,
			HeartbeatTick:            1,
			MaxTransferSnapshotBytes: 2048,
			Transport:                tr,
		})
		if err != nil {
			t.Fatalf("NewClusterLoglet(%d): %v", id, err)
		}
		nodes[id] = sk
		defer func(l *safekeeper.Loglet) { _ = l.Close() }(sk)
	}

	leaderID, err := nodes[1].WaitLeader(ctx)
	if err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}
	var followerID uint64
	for _, id := range []uint64{1, 2, 3} {
		if id != leaderID {
			followerID = id
			break
		}
	}

	// Compact ONLY the leader so leader has g.compactedIndex > 0 while followerID
	// remains uncompacted (g.compactedIndex == 0).
	wmsPre := mustAppendRecords(t, ctx, nodes[leaderID], partID, epoch, "pre", 1, 3)
	waitCompactBefore(t, ctx, nodes[leaderID], wmsPre[len(wmsPre)-1].Index)

	// Append > 2 KiB of uncompacted payloads (leader is over transfer snapshot
	// budget; follower is uncompacted so it forwards MsgProp to leader).
	bigPayload := bytes.Repeat([]byte("B"), 512)
	var latestWM replication.Watermark
	for i := 1; i <= 6; i++ {
		wm, err := nodes[leaderID].Append(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: partID, Epoch: epoch},
			IdempotencyKey: fmt.Sprintf("fbig-%d", i),
			Payload:        bigPayload,
		})
		if err != nil {
			t.Fatalf("Append fbig-%d: %v", i, err)
		}
		latestWM = wm
	}

	sk4, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:              partID,
		Epoch:                    epoch,
		LocalNodeID:              4,
		Join:                     true,
		TickInterval:             10 * time.Millisecond,
		ElectionTick:             8,
		HeartbeatTick:            1,
		MaxTransferSnapshotBytes: 2048,
		Transport:                tr,
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet(4): %v", err)
	}
	defer func() { _ = sk4.Close() }()

	// Propose AddVoter(4) via the UNCOMPACTED follower: the leader MUST reject
	// the forwarded MsgProp AND immediately propagate ErrTransferSnapshotTooLarge
	// back to the proposing follower without waiting for a timeout!
	start := time.Now()
	addErr := nodes[followerID].AddVoter(ctx, 4, "127.0.0.1:64404")
	if !errors.Is(addErr, safekeeper.ErrTransferSnapshotTooLarge) {
		t.Fatalf("follower-forwarded AddVoter(4) err=%v, want ErrTransferSnapshotTooLarge", addErr)
	}
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("follower-forwarded rejection took %v; expected immediate propagation", elapsed)
	}

	// Verify node 4 was NOT admitted to the cluster.
	mBefore, err := nodes[leaderID].Members(ctx)
	if err != nil {
		t.Fatalf("leader Members: %v", err)
	}
	assertMembersEqual(t, mBefore, []safekeeper.Member{{ID: 1}, {ID: 2}, {ID: 3}})

	// Once the leader compacts through latestWM, follower-forwarded AddVoter(4)
	// succeeds cleanly!
	waitCompactBefore(t, ctx, nodes[leaderID], latestWM.Index)
	if err := nodes[followerID].AddVoter(ctx, 4, "127.0.0.1:64404"); err != nil {
		t.Fatalf("follower-forwarded AddVoter(4) after leader CompactBefore: %v", err)
	}
	mAfter, err := sk4.Members(ctx)
	if err != nil {
		t.Fatalf("sk4.Members: %v", err)
	}
	assertMembersEqual(t, mAfter, []safekeeper.Member{
		{ID: 1},
		{ID: 2},
		{ID: 3},
		{ID: 4, Addr: "127.0.0.1:64404"},
	})
}

type failOncePeerTransport struct {
	safekeeper.Transport
	mu         sync.Mutex
	failNodeID uint64
	failedOnce bool
	peers      map[uint64]string
	attempts   int
}

func newFailOncePeerTransport(base safekeeper.Transport, failNodeID uint64) *failOncePeerTransport {
	return &failOncePeerTransport{
		Transport:  base,
		failNodeID: failNodeID,
		peers:      make(map[uint64]string),
	}
}

func (f *failOncePeerTransport) AddPeer(nodeID uint64, addr string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if nodeID == f.failNodeID {
		f.attempts++
		if !f.failedOnce {
			f.failedOnce = true
			return errors.New("transient AddPeer failure")
		}
	}
	f.peers[nodeID] = addr
	return nil
}

func (f *failOncePeerTransport) RemovePeer(nodeID uint64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.peers, nodeID)
	return nil
}

func (f *failOncePeerTransport) peerAddr(nodeID uint64) (string, bool, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	addr, ok := f.peers[nodeID]
	return addr, ok, f.attempts
}

var (
	_ safekeeper.Transport   = (*failOncePeerTransport)(nil)
	_ safekeeper.PeerUpdater = (*failOncePeerTransport)(nil)
)

func TestSafekeeper_ConfChange_FailedCommittedAddPeerSelfHeals(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	const (
		partID = "cc-addpeer-selfheal"
		epoch  = uint64(1)
	)
	baseTr := safekeeper.NewMemoryTransport(807)
	failTr2 := newFailOncePeerTransport(baseTr, 4)

	n1, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:   partID,
		Epoch:         epoch,
		NodeIDs:       []uint64{1, 2, 3},
		LocalNodeID:   1,
		TickInterval:  10 * time.Millisecond,
		ElectionTick:  8,
		HeartbeatTick: 1,
		Transport:     baseTr,
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet(1): %v", err)
	}
	defer func() { _ = n1.Close() }()

	// Node 2's PeerUpdater fails its VERY FIRST committed AddPeer(4) call once,
	// then succeeds on subsequent retry.
	n2, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:   partID,
		Epoch:         epoch,
		NodeIDs:       []uint64{1, 2, 3},
		LocalNodeID:   2,
		TickInterval:  10 * time.Millisecond,
		ElectionTick:  8,
		HeartbeatTick: 1,
		Transport:     failTr2,
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet(2): %v", err)
	}
	defer func() { _ = n2.Close() }()

	n3, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:   partID,
		Epoch:         epoch,
		NodeIDs:       []uint64{1, 2, 3},
		LocalNodeID:   3,
		TickInterval:  10 * time.Millisecond,
		ElectionTick:  8,
		HeartbeatTick: 1,
		Transport:     baseTr,
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet(3): %v", err)
	}
	defer func() { _ = n3.Close() }()

	if _, err := n1.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}

	n4, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:   partID,
		Epoch:         epoch,
		LocalNodeID:   4,
		Join:          true,
		TickInterval:  10 * time.Millisecond,
		ElectionTick:  8,
		HeartbeatTick: 1,
		Transport:     baseTr,
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet(4): %v", err)
	}
	defer func() { _ = n4.Close() }()

	// Propose AddVoter(4) on n1 so n2 invokes AddPeer(4) ONLY on committed apply.
	if err := n1.AddVoter(ctx, 4, "127.0.0.1:65404"); err != nil {
		t.Fatalf("AddVoter(4): %v", err)
	}

	// Node 2 must automatically reconcile its failed AddPeer(4) on subsequent
	// ticks and install peer 4's authoritative committed address!
	deadline := time.Now().Add(5 * time.Second)
	for {
		addr, ok, attempts := failTr2.peerAddr(4)
		if ok && addr == "127.0.0.1:65404" && attempts >= 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("node 2 failed to self-heal AddPeer(4): ok=%v addr=%q attempts=%d", ok, addr, attempts)
		}
		time.Sleep(15 * time.Millisecond)
	}
}

func TestSafekeeper_ConfChange_PendingUnappliedCommandsCountTowardSnapshotBudget(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const (
		partID = "cc-pending-unapplied-budget"
		epoch  = uint64(1)
	)
	tr := safekeeper.NewMemoryTransport(808)
	nodes := make(map[uint64]*safekeeper.Loglet, 3)
	for _, id := range []uint64{1, 2, 3} {
		sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
			PartitionID:              partID,
			Epoch:                    epoch,
			NodeIDs:                  []uint64{1, 2, 3},
			LocalNodeID:              id,
			TickInterval:             10 * time.Millisecond,
			ElectionTick:             8,
			HeartbeatTick:            1,
			MaxTransferSnapshotBytes: 2048,
			Transport:                tr,
		})
		if err != nil {
			t.Fatalf("NewClusterLoglet(%d): %v", id, err)
		}
		nodes[id] = sk
		defer func(l *safekeeper.Loglet) { _ = l.Close() }(sk)
	}

	leaderID, err := nodes[1].WaitLeader(ctx)
	if err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}
	wmsPre := mustAppendRecords(t, ctx, nodes[leaderID], partID, epoch, "pre", 1, 3)
	compactIdx := wmsPre[len(wmsPre)-1].Index
	for _, id := range []uint64{1, 2, 3} {
		waitCompactBefore(t, ctx, nodes[id], compactIdx)
	}

	// Drop MsgAppResp (while allowing MsgHeartbeat/MsgHeartbeatResp so the
	// leader retains quorum and linearizable ReadIndex succeeds) so large
	// command proposals sit UNAPPLIED in the leader's Raft log!
	tr.SetDropPredicate(func(msg *raftpb.Message) bool {
		return msg.GetType() == raftpb.MsgAppResp
	})

	bigPayload := bytes.Repeat([]byte("P"), 512)
	const pendingCount = 6
	errCh := make(chan error, pendingCount)
	for i := 1; i <= pendingCount; i++ {
		i := i
		go func() {
			_, err := nodes[leaderID].AppendToNode(ctx, leaderID, replication.CommandEnvelope{
				Watermark:      replication.Watermark{PartitionID: partID, Epoch: epoch},
				IdempotencyKey: fmt.Sprintf("pending-%d", i),
				Payload:        bigPayload,
			})
			errCh <- err
		}()
	}
	// Allow the leader's worker to receive and buffer the unapplied proposals.
	time.Sleep(80 * time.Millisecond)

	// Even though appliedIndex == compactIdx (zero commands applied since
	// compaction!), AddVoter(4) MUST account for the pending unapplied commands
	// in g.storage/Ready and fail closed with ErrTransferSnapshotTooLarge!
	addErr := nodes[leaderID].AddVoter(ctx, 4, "127.0.0.1:65504")
	tr.Heal()
	if !errors.Is(addErr, safekeeper.ErrTransferSnapshotTooLarge) {
		t.Fatalf("AddVoter(4) with pending unapplied commands err=%v, want ErrTransferSnapshotTooLarge", addErr)
	}

	// All 6 pending appends must commit cleanly once MsgAppResp heals.
	for i := 0; i < pendingCount; i++ {
		if err := <-errCh; err != nil {
			t.Fatalf("pending append %d failed after heal: %v", i+1, err)
		}
	}
	members, err := nodes[leaderID].Members(ctx)
	if err != nil {
		t.Fatalf("Members: %v", err)
	}
	assertMembersEqual(t, members, []safekeeper.Member{{ID: 1}, {ID: 2}, {ID: 3}})
}

// scopedEngineTransport wraps MemoryTransport and implements both default
// unscoped routes (AddPeer/RemovePeer) and group-scoped routes
// (AddScopedPeer/RemoveScopedPeer, mirroring transport.TCPTransport).
type scopedEngineTransport struct {
	*safekeeper.MemoryTransport
	mu           sync.Mutex
	defaultPeers map[uint64]string
	scopedPeers  map[string]map[uint64]string
}

func newScopedEngineTransport(base *safekeeper.MemoryTransport) *scopedEngineTransport {
	return &scopedEngineTransport{
		MemoryTransport: base,
		defaultPeers:    make(map[uint64]string),
		scopedPeers:     make(map[string]map[uint64]string),
	}
}

func (s *scopedEngineTransport) AddPeer(nodeID uint64, addr string) {
	s.mu.Lock()
	s.defaultPeers[nodeID] = addr
	s.mu.Unlock()
}

func (s *scopedEngineTransport) RemovePeer(nodeID uint64) {
	s.mu.Lock()
	delete(s.defaultPeers, nodeID)
	s.mu.Unlock()
}

func (s *scopedEngineTransport) AddScopedPeer(groupKey string, nodeID uint64, addr string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	m := s.scopedPeers[groupKey]
	if m == nil {
		m = make(map[uint64]string)
		s.scopedPeers[groupKey] = m
	}
	m[nodeID] = addr
}

func (s *scopedEngineTransport) RemoveScopedPeer(groupKey string, nodeID uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if m := s.scopedPeers[groupKey]; m != nil {
		delete(m, nodeID)
		if len(m) == 0 {
			delete(s.scopedPeers, groupKey)
		}
	}
}

func (s *scopedEngineTransport) snapshotScoped(groupKey string) map[uint64]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[uint64]string)
	for k, v := range s.scopedPeers[groupKey] {
		out[k] = v
	}
	return out
}

func (s *scopedEngineTransport) defaultPeerAddr(nodeID uint64) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	addr, ok := s.defaultPeers[nodeID]
	return addr, ok
}

func TestSafekeeper_ConfChange_ScopedPeerRoutesCleanedUpOnTeardownAndEviction(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const (
		partID   = "cc-scoped-cleanup"
		epoch    = uint64(1)
		groupKey = "cc-scoped-cleanup#1"
	)
	baseTr := safekeeper.NewMemoryTransport(809)
	initAddrs := map[uint64]string{
		1: "127.0.0.1:66401",
		2: "127.0.0.1:66402",
		3: "127.0.0.1:66403",
	}

	transports := make(map[uint64]*scopedEngineTransport, 4)
	engines := make(map[uint64]*safekeeper.Engine, 4)
	loglets := make(map[uint64]*safekeeper.Loglet, 4)

	startEngineNode := func(id uint64, nodeIDs []uint64, join bool) {
		t.Helper()
		st := newScopedEngineTransport(baseTr)
		// Seed a caller-owned default route that MUST survive group teardown/eviction.
		st.AddPeer(99, "127.0.0.1:66999")
		transports[id] = st

		eng, err := safekeeper.NewEngine(safekeeper.EngineConfig{
			LocalNodeID:  id,
			Workers:      2,
			TickInterval: 10 * time.Millisecond,
			Transport:    st,
		})
		if err != nil {
			t.Fatalf("NewEngine(%d): %v", id, err)
		}
		engines[id] = eng

		sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
			PartitionID:   partID,
			Epoch:         epoch,
			NodeIDs:       nodeIDs,
			LocalNodeID:   id,
			PeerAddrs:     initAddrs,
			Join:          join,
			TickInterval:  10 * time.Millisecond,
			ElectionTick:  8,
			HeartbeatTick: 1,
			Engine:        eng,
		})
		if err != nil {
			t.Fatalf("NewClusterLoglet(%d): %v", id, err)
		}
		loglets[id] = sk
	}

	defer func() {
		for _, l := range loglets {
			if l != nil {
				_ = l.Close()
			}
		}
		for _, e := range engines {
			if e != nil {
				_ = e.Close()
			}
		}
	}()

	for _, id := range []uint64{1, 2, 3} {
		startEngineNode(id, []uint64{1, 2, 3}, false)
	}
	if _, err := loglets[1].WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}

	// Verify initial scoped peer routes were installed on node 3.
	if got := transports[3].snapshotScoped(groupKey); len(got) != 2 {
		t.Fatalf("node 3 initial scoped routes = %+v, want 2 peers {1,2}", got)
	}

	// Admit joiner 4 on a shared Engine with scoped routes.
	startEngineNode(4, nil, true)
	if err := loglets[1].AddVoter(ctx, 4, "127.0.0.1:66404"); err != nil {
		t.Fatalf("AddVoter(4): %v", err)
	}
	if _, err := loglets[4].Members(ctx); err != nil {
		t.Fatalf("node 4 Members: %v", err)
	}
	if got := transports[4].snapshotScoped(groupKey); len(got) == 0 {
		t.Fatalf("expected node 4 to have dynamically installed scoped routes before Close")
	}

	// Remove the leader through its own Loglet. Its proposal waiter observes
	// local application of the removal. A quorum can remove a follower
	// without that follower ever receiving the final commit notification.
	victim, err := loglets[1].WaitLeader(ctx)
	if err != nil {
		t.Fatalf("WaitLeader before self-removal: %v", err)
	}
	other := uint64(4)
	if victim == other {
		other = 3
	}
	if got := transports[victim].snapshotScoped(groupKey); len(got) == 0 {
		t.Fatalf("node %d has no scoped routes before eviction", victim)
	}
	if err := loglets[victim].RemoveNode(ctx, victim); err != nil {
		t.Fatalf("RemoveNode(%d): %v", victim, err)
	}
	evictCtx, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	for {
		probe, end := context.WithTimeout(evictCtx, 500*time.Millisecond)
		_, err := loglets[victim].Members(probe)
		end()
		if errors.Is(err, safekeeper.ErrNodeEvicted) {
			break
		}
		if evictCtx.Err() != nil {
			t.Fatalf("node %d did not reach ErrNodeEvicted: last err=%v", victim, err)
		}
		time.Sleep(15 * time.Millisecond)
	}
	checkClean := func(id uint64) {
		t.Helper()
		if got := transports[id].snapshotScoped(groupKey); len(got) != 0 {
			t.Fatalf("node %d leaked scoped routes for %s: %+v", id, groupKey, got)
		}
		if addr, ok := transports[id].defaultPeerAddr(99); !ok || addr != "127.0.0.1:66999" {
			t.Fatalf("node %d clobbered caller-owned default route 99: (%q, %v)", id, addr, ok)
		}
	}
	checkClean(victim)

	// Independently verify teardown of a surviving Loglet.
	if got := transports[other].snapshotScoped(groupKey); len(got) == 0 {
		t.Fatalf("node %d has no scoped routes before Close", other)
	}
	if err := loglets[other].Close(); err != nil {
		t.Fatalf("Close node %d: %v", other, err)
	}
	loglets[other] = nil
	checkClean(other)
}

func TestSafekeeper_ConfChange_TransferSnapshotAtLastConfChangeIndexExcludesPostAdmissionCommands(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const (
		partID  = "cc-transfer-snap-at-last-cc"
		epoch   = uint64(1)
		snapCap = 2048
	)
	baseDir := t.TempDir()
	nodeDir := func(id uint64) string {
		return filepath.Join(baseDir, fmt.Sprintf("n%d", id))
	}
	openNode := func(tr *safekeeper.MemoryTransport, id uint64, nodeIDs []uint64, join bool) *safekeeper.Loglet {
		t.Helper()
		w, err := safekeeper.OpenDiskWALStore(nodeDir(id), safekeeper.DiskWALOptions{DisableSync: true})
		if err != nil {
			t.Fatalf("OpenDiskWALStore(%d): %v", id, err)
		}
		sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
			PartitionID:              partID,
			Epoch:                    epoch,
			NodeIDs:                  nodeIDs,
			LocalNodeID:              id,
			Join:                     join,
			TickInterval:             10 * time.Millisecond,
			ElectionTick:             8,
			HeartbeatTick:            1,
			MaxTransferSnapshotBytes: snapCap,
			Transport:                tr,
			WALFactory:               func(uint64) safekeeper.WALStore { return w },
		})
		if err != nil {
			_ = w.Close()
			t.Fatalf("NewClusterLoglet(%d): %v", id, err)
		}
		return sk
	}

	tr1 := safekeeper.NewMemoryTransport(810)
	n1 := openNode(tr1, 1, []uint64{1, 2, 3}, false)
	n2 := openNode(tr1, 2, []uint64{1, 2, 3}, false)
	n3 := openNode(tr1, 3, []uint64{1, 2, 3}, false)

	if _, err := n1.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}

	// 1. Compact all 3 replicas at K.
	wmsPre := mustAppendRecords(t, ctx, n1, partID, epoch, "pre", 1, 3)
	compactK := wmsPre[len(wmsPre)-1].Index
	for _, l := range []*safekeeper.Loglet{n1, n2, n3} {
		waitCompactBefore(t, ctx, l, compactK)
	}

	// 2. Append 2 small commands within the 2 KiB snapshot budget, then admit
	// OFFLINE voter 4 at index A (node 4 is not started yet; 3/4 quorum commits).
	wmsMid := mustAppendRecords(t, ctx, n1, partID, epoch, "mid", 1, 2)
	if err := n1.AddVoter(ctx, 4, "127.0.0.1:67404"); err != nil {
		t.Fatalf("AddVoter(4) while offline: %v", err)
	}

	// 3. After admission index A, append 8 large commands (4 KiB raw / >5.5 KiB
	// JSON > 2 KiB MaxTransferSnapshotBytes). These MUST NOT bloat the transfer
	// snapshot on live or restarted replicas!
	bigPayload := bytes.Repeat([]byte("Z"), 512)
	wmsPost := make([]replication.Watermark, 0, 8)
	for i := 1; i <= 8; i++ {
		wm, err := n1.Append(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: partID, Epoch: epoch},
			IdempotencyKey: fmt.Sprintf("post-big-%d", i),
			Payload:        bigPayload,
		})
		if err != nil {
			t.Fatalf("Append post-big-%d: %v", i, err)
		}
		wmsPost = append(wmsPost, wm)
	}
	wantAll := append(append([]replication.Watermark(nil), wmsMid...), wmsPost...)
	lastBigIdx := wmsPost[len(wmsPost)-1].Index

	// Wait until all 3 replicas have durably applied through lastBigIdx, then
	// restart all 3 existing replicas from their DiskWALStores.
	for _, l := range []*safekeeper.Loglet{n1, n2, n3} {
		waitReadRangeCount(t, ctx, l, compactK+1, len(wantAll))
	}
	_ = n1.Close()
	_ = n2.Close()
	_ = n3.Close()

	tr2 := safekeeper.NewMemoryTransport(811)
	r1 := openNode(tr2, 1, []uint64{1, 2, 3}, false)
	r2 := openNode(tr2, 2, []uint64{1, 2, 3}, false)
	r3 := openNode(tr2, 3, []uint64{1, 2, 3}, false)
	defer func() {
		_ = r1.Close()
		_ = r2.Close()
		_ = r3.Close()
	}()
	if _, err := r1.WaitLeader(ctx); err != nil {
		t.Fatalf("reopened WaitLeader: %v", err)
	}

	// 4. Now start offline joiner 4: restarted replicas MUST serve a bounded
	// transfer snapshot at lastConfChangeIndex (<= snapCap, strictly < lastBigIdx)
	// and stream all 8 large post-admission commands via chunked MsgApp!
	n4 := openNode(tr2, 4, nil, true)
	m4, err := n4.Members(ctx)
	if err != nil {
		_ = n4.Close()
		t.Fatalf("n4.Members: %v", err)
	}
	assertMembersEqual(t, m4, []safekeeper.Member{
		{ID: 1},
		{ID: 2},
		{ID: 3},
		{ID: 4, Addr: "127.0.0.1:67404"},
	})
	if _, err := n4.ReadRange(ctx, compactK, 0); !errors.Is(err, safekeeper.ErrCompacted) {
		_ = n4.Close()
		t.Fatalf("n4.ReadRange(compactK=%d) err=%v, want ErrCompacted", compactK, err)
	}
	recs4, err := n4.ReadRange(ctx, compactK+1, 0)
	if err != nil {
		_ = n4.Close()
		t.Fatalf("n4.ReadRange(compactK+1=%d): %v", compactK+1, err)
	}
	if len(recs4) != len(wantAll) {
		_ = n4.Close()
		t.Fatalf("n4.ReadRange(compactK+1) got %d records, want %d", len(recs4), len(wantAll))
	}
	for i, wantWM := range wantAll {
		if recs4[i].Watermark != wantWM {
			_ = n4.Close()
			t.Fatalf("n4 rec[%d] watermark=%+v, want %+v", i, recs4[i].Watermark, wantWM)
		}
	}
	if err := n4.Close(); err != nil {
		t.Fatalf("Close n4: %v", err)
	}

	// Verify node 4's persisted WAL snapshot was built at lastConfChangeIndex
	// (strictly before post-admission commands) and stayed within snapCap!
	w4, err := safekeeper.OpenDiskWALStore(nodeDir(4), safekeeper.DiskWALOptions{DisableSync: true})
	if err != nil {
		t.Fatalf("OpenDiskWALStore(4): %v", err)
	}
	st4, err := w4.Load()
	_ = w4.Close()
	if err != nil {
		t.Fatalf("Load WAL 4: %v", err)
	}
	if st4.Snapshot == nil || st4.Snapshot.GetMetadata().GetIndex() == 0 {
		t.Fatalf("expected node 4 WAL to hold transfer snapshot")
	}
	snapIdx4 := st4.Snapshot.GetMetadata().GetIndex()
	if snapIdx4 >= wmsPost[0].Index || snapIdx4 >= lastBigIdx {
		t.Fatalf("transfer snapshot index=%d included post-admission commands (first post=%d, last=%d); want index == lastConfChangeIndex < %d",
			snapIdx4, wmsPost[0].Index, lastBigIdx, wmsPost[0].Index)
	}
	if len(st4.Snapshot.GetData()) > snapCap {
		t.Fatalf("transfer snapshot data size=%d exceeded MaxTransferSnapshotBytes=%d", len(st4.Snapshot.GetData()), snapCap)
	}
}

func TestSafekeeper_ConfChange_CompactBeforePreAdmissionFailsClosedWhenTransferSnapshotTooLarge(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const (
		partID  = "cc-compact-preadmit-budget"
		epoch   = uint64(1)
		snapCap = 2048
	)
	baseDir := t.TempDir()
	nodeDir := func(id uint64) string {
		return filepath.Join(baseDir, fmt.Sprintf("n%d", id))
	}
	openNode := func(tr *safekeeper.MemoryTransport, id uint64, nodeIDs []uint64, join bool, capBytes int) *safekeeper.Loglet {
		t.Helper()
		w, err := safekeeper.OpenDiskWALStore(nodeDir(id), safekeeper.DiskWALOptions{DisableSync: true})
		if err != nil {
			t.Fatalf("OpenDiskWALStore(%d): %v", id, err)
		}
		sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
			PartitionID:              partID,
			Epoch:                    epoch,
			NodeIDs:                  nodeIDs,
			LocalNodeID:              id,
			Join:                     join,
			TickInterval:             10 * time.Millisecond,
			ElectionTick:             8,
			HeartbeatTick:            1,
			MaxTransferSnapshotBytes: capBytes,
			Transport:                tr,
			WALFactory:               func(uint64) safekeeper.WALStore { return w },
		})
		if err != nil {
			_ = w.Close()
			t.Fatalf("NewClusterLoglet(%d): %v", id, err)
		}
		return sk
	}

	// Open with default 8 MiB budget first so offline voter 4 can be admitted
	// with 3 KiB of uncompacted records, then restart with tightened 2 KiB cap
	// to exercise handleCompact's defensive pre-admission preflight!
	tr := safekeeper.NewMemoryTransport(813)
	n1Init := openNode(tr, 1, []uint64{1, 2, 3}, false, 0)
	n2Init := openNode(tr, 2, []uint64{1, 2, 3}, false, 0)
	n3Init := openNode(tr, 3, []uint64{1, 2, 3}, false, 0)

	if _, err := n1Init.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}

	// 1. Append 3 small commands (compactC = wmsPre[2].Index), then 6 large
	// commands (3 KiB raw > 2 KiB snapCap) while compactedIndex == 0.
	wmsPre := mustAppendRecords(t, ctx, n1Init, partID, epoch, "pre", 1, 3)
	compactC := wmsPre[len(wmsPre)-1].Index

	bigPayload := bytes.Repeat([]byte("M"), 512)
	wmsMid := make([]replication.Watermark, 0, 6)
	for i := 1; i <= 6; i++ {
		wm, err := n1Init.Append(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: partID, Epoch: epoch},
			IdempotencyKey: fmt.Sprintf("mid-big-%d", i),
			Payload:        bigPayload,
		})
		if err != nil {
			t.Fatalf("Append mid-big-%d: %v", i, err)
		}
		wmsMid = append(wmsMid, wm)
	}
	wantAll := append(append([]replication.Watermark(nil), wmsPre...), wmsMid...)

	// 2. Admit OFFLINE voter 4 at index A while compactedIndex == 0 under default
	// 8 MiB budget, then restart {1, 2, 3} with tightened snapCap=2048.
	if err := n1Init.AddVoter(ctx, 4, "127.0.0.1:68404"); err != nil {
		t.Fatalf("AddVoter(4) while offline and uncompacted: %v", err)
	}
	for _, l := range []*safekeeper.Loglet{n1Init, n2Init, n3Init} {
		if _, err := l.Members(ctx); err != nil {
			t.Fatalf("Members after AddVoter(4): %v", err)
		}
	}
	_ = n1Init.Close()
	_ = n2Init.Close()
	_ = n3Init.Close()

	tr2 := safekeeper.NewMemoryTransport(820)
	n1 := openNode(tr2, 1, []uint64{1, 2, 3}, false, snapCap)
	n2 := openNode(tr2, 2, []uint64{1, 2, 3}, false, snapCap)
	n3 := openNode(tr2, 3, []uint64{1, 2, 3}, false, snapCap)
	defer func() {
		_ = n1.Close()
		_ = n2.Close()
		_ = n3.Close()
	}()
	if _, err := n1.WaitLeader(ctx); err != nil {
		t.Fatalf("reopened WaitLeader: %v", err)
	}

	// 3. Attempting CompactBefore(compactC) where (compactC .. A] exceeds
	// MaxTransferSnapshotBytes MUST fail closed with ErrTransferSnapshotTooLarge
	// BEFORE mutating WAL or MemoryStorage!
	for idx, l := range []*safekeeper.Loglet{n1, n2, n3} {
		err := l.CompactBefore(ctx, compactC)
		if !errors.Is(err, safekeeper.ErrTransferSnapshotTooLarge) {
			t.Fatalf("node %d CompactBefore(compactC=%d) err=%v, want ErrTransferSnapshotTooLarge", idx+1, compactC, err)
		}
	}

	// Verify WAL and MemoryStorage remained completely uncompacted (index 1 readable).
	recs1, err := n1.ReadRange(ctx, 1, 0)
	if err != nil {
		t.Fatalf("n1.ReadRange(1) after rejected CompactBefore: %v", err)
	}
	if len(recs1) != len(wantAll) {
		t.Fatalf("n1.ReadRange(1) got %d records, want %d", len(recs1), len(wantAll))
	}

	// 4. Start offline voter 4: because WAL/storage were never compacted, voter 4
	// catches up cleanly via MsgApp and reads all records from index 1!
	n4 := openNode(tr2, 4, nil, true, snapCap)
	defer func() { _ = n4.Close() }()

	m4, err := n4.Members(ctx)
	if err != nil {
		t.Fatalf("n4.Members: %v", err)
	}
	assertMembersEqual(t, m4, []safekeeper.Member{
		{ID: 1},
		{ID: 2},
		{ID: 3},
		{ID: 4, Addr: "127.0.0.1:68404"},
	})
	recs4, err := n4.ReadRange(ctx, 1, 0)
	if err != nil {
		t.Fatalf("n4.ReadRange(1): %v", err)
	}
	if len(recs4) != len(wantAll) {
		t.Fatalf("n4.ReadRange(1) got %d records, want %d", len(recs4), len(wantAll))
	}
	for i, wantWM := range wantAll {
		if recs4[i].Watermark != wantWM {
			t.Fatalf("n4 rec[%d] watermark=%+v, want %+v", i, recs4[i].Watermark, wantWM)
		}
	}

	// 5. Compacting at a post-admission index (>= A) succeeds cleanly because
	// the snapshot ConfState already includes voter 4!
	postWMs := mustAppendRecords(t, ctx, n1, partID, epoch, "post", 1, 1)
	waitCompactBefore(t, ctx, n1, postWMs[0].Index)
}

func TestSafekeeper_ConfChange_AddressUpdateAfterAdmissionDoesNotAdvanceTransferSnapshot(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const (
		partID  = "cc-addr-update-keeps-add-snap"
		epoch   = uint64(1)
		snapCap = 2048
	)
	baseDir := t.TempDir()
	nodeDir := func(id uint64) string {
		return filepath.Join(baseDir, fmt.Sprintf("n%d", id))
	}
	openNode := func(tr *safekeeper.MemoryTransport, id uint64, nodeIDs []uint64, join bool) *safekeeper.Loglet {
		t.Helper()
		w, err := safekeeper.OpenDiskWALStore(nodeDir(id), safekeeper.DiskWALOptions{DisableSync: true})
		if err != nil {
			t.Fatalf("OpenDiskWALStore(%d): %v", id, err)
		}
		sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
			PartitionID:              partID,
			Epoch:                    epoch,
			NodeIDs:                  nodeIDs,
			LocalNodeID:              id,
			Join:                     join,
			TickInterval:             10 * time.Millisecond,
			ElectionTick:             8,
			HeartbeatTick:            1,
			MaxTransferSnapshotBytes: snapCap,
			Transport:                tr,
			WALFactory:               func(uint64) safekeeper.WALStore { return w },
		})
		if err != nil {
			_ = w.Close()
			t.Fatalf("NewClusterLoglet(%d): %v", id, err)
		}
		return sk
	}

	tr1 := safekeeper.NewMemoryTransport(814)
	n1 := openNode(tr1, 1, []uint64{1, 2, 3}, false)
	n2 := openNode(tr1, 2, []uint64{1, 2, 3}, false)
	n3 := openNode(tr1, 3, []uint64{1, 2, 3}, false)
	if _, err := n1.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}

	// 1. Compact {1,2,3} at K, append 2 small commands, then admit offline voter 4 at A.
	wmsPre := mustAppendRecords(t, ctx, n1, partID, epoch, "pre", 1, 3)
	compactK := wmsPre[len(wmsPre)-1].Index
	for _, l := range []*safekeeper.Loglet{n1, n2, n3} {
		waitCompactBefore(t, ctx, l, compactK)
	}
	wmsMid := mustAppendRecords(t, ctx, n1, partID, epoch, "mid", 1, 2)
	if err := n1.AddVoter(ctx, 4, "127.0.0.1:69404"); err != nil {
		t.Fatalf("AddVoter(4) while offline: %v", err)
	}

	// 2. Append 8 large commands exceeding snapCap, THEN perform an address-only
	// update on existing voter 2! The address update MUST NOT advance
	// lastMemberAddIndex past the 8 large commands!
	bigPayload := bytes.Repeat([]byte("U"), 512)
	wmsPost := make([]replication.Watermark, 0, 8)
	for i := 1; i <= 8; i++ {
		wm, err := n1.Append(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: partID, Epoch: epoch},
			IdempotencyKey: fmt.Sprintf("post-u-%d", i),
			Payload:        bigPayload,
		})
		if err != nil {
			t.Fatalf("Append post-u-%d: %v", i, err)
		}
		wmsPost = append(wmsPost, wm)
	}
	if err := n1.AddVoter(ctx, 2, "127.0.0.1:69402"); err != nil {
		t.Fatalf("AddVoter(2, updated addr): %v", err)
	}

	wantAll := append(append([]replication.Watermark(nil), wmsMid...), wmsPost...)
	for _, l := range []*safekeeper.Loglet{n1, n2, n3} {
		waitReadRangeCount(t, ctx, l, compactK+1, len(wantAll))
		if _, err := l.Members(ctx); err != nil {
			t.Fatalf("Members before restart: %v", err)
		}
	}
	_ = n1.Close()
	_ = n2.Close()
	_ = n3.Close()

	// 3. Restart {1,2,3} and start offline voter 4: transfer snapshot MUST stay
	// anchored at A (<= snapCap), and post-admission commands + voter 2's address
	// update stream cleanly via MsgApp!
	tr2 := safekeeper.NewMemoryTransport(815)
	r1 := openNode(tr2, 1, []uint64{1, 2, 3}, false)
	r2 := openNode(tr2, 2, []uint64{1, 2, 3}, false)
	r3 := openNode(tr2, 3, []uint64{1, 2, 3}, false)
	defer func() {
		_ = r1.Close()
		_ = r2.Close()
		_ = r3.Close()
	}()
	if _, err := r1.WaitLeader(ctx); err != nil {
		t.Fatalf("reopened WaitLeader: %v", err)
	}

	n4 := openNode(tr2, 4, nil, true)
	m4, err := n4.Members(ctx)
	if err != nil {
		_ = n4.Close()
		t.Fatalf("n4.Members: %v", err)
	}
	assertMembersEqual(t, m4, []safekeeper.Member{
		{ID: 1},
		{ID: 2, Addr: "127.0.0.1:69402"},
		{ID: 3},
		{ID: 4, Addr: "127.0.0.1:69404"},
	})
	recs4, err := n4.ReadRange(ctx, compactK+1, 0)
	if err != nil {
		_ = n4.Close()
		t.Fatalf("n4.ReadRange(compactK+1): %v", err)
	}
	if len(recs4) != len(wantAll) {
		_ = n4.Close()
		t.Fatalf("n4.ReadRange got %d records, want %d", len(recs4), len(wantAll))
	}
	_ = n4.Close()

	w4, err := safekeeper.OpenDiskWALStore(nodeDir(4), safekeeper.DiskWALOptions{DisableSync: true})
	if err != nil {
		t.Fatalf("OpenDiskWALStore(4): %v", err)
	}
	st4, err := w4.Load()
	_ = w4.Close()
	if err != nil {
		t.Fatalf("Load WAL 4: %v", err)
	}
	if st4.Snapshot == nil || st4.Snapshot.GetMetadata().GetIndex() >= wmsPost[0].Index {
		t.Fatalf("expected transfer snapshot anchored at member-add index < %d, got %v",
			wmsPost[0].Index, st4.Snapshot.GetMetadata().GetIndex())
	}
	if len(st4.Snapshot.GetData()) > snapCap {
		t.Fatalf("transfer snapshot size=%d exceeded snapCap=%d", len(st4.Snapshot.GetData()), snapCap)
	}
}

func TestSafekeeper_ConfChange_NonUTF8IdempotencyKeyPreservedAcrossTransferSnapshotAndRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const (
		partID = "cc-nonutf8-idemp"
		epoch  = uint64(1)
	)
	nonUTF8Key := string([]byte{0xff, 0x00, 0xfe, 'k', 0x80})
	payload := []byte{0xde, 0xad, 0xbe, 0xef, 0x00, 0xff}

	baseDir := t.TempDir()
	nodeDir := func(id uint64) string {
		return filepath.Join(baseDir, fmt.Sprintf("n%d", id))
	}
	openNode := func(tr *safekeeper.MemoryTransport, id uint64, nodeIDs []uint64, join bool) *safekeeper.Loglet {
		t.Helper()
		w, err := safekeeper.OpenDiskWALStore(nodeDir(id), safekeeper.DiskWALOptions{DisableSync: true})
		if err != nil {
			t.Fatalf("OpenDiskWALStore(%d): %v", id, err)
		}
		sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
			PartitionID:   partID,
			Epoch:         epoch,
			NodeIDs:       nodeIDs,
			LocalNodeID:   id,
			Join:          join,
			TickInterval:  10 * time.Millisecond,
			ElectionTick:  8,
			HeartbeatTick: 1,
			Transport:     tr,
			WALFactory:    func(uint64) safekeeper.WALStore { return w },
		})
		if err != nil {
			_ = w.Close()
			t.Fatalf("NewClusterLoglet(%d): %v", id, err)
		}
		return sk
	}

	tr1 := safekeeper.NewMemoryTransport(816)
	n1 := openNode(tr1, 1, []uint64{1, 2, 3}, false)
	n2 := openNode(tr1, 2, []uint64{1, 2, 3}, false)
	n3 := openNode(tr1, 3, []uint64{1, 2, 3}, false)
	defer func() {
		_ = n1.Close()
		_ = n2.Close()
		_ = n3.Close()
	}()
	if _, err := n1.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}

	// Compact at K, then append a record with arbitrary non-UTF-8 IdempotencyKey
	// bytes in the retained uncompacted window (K .. A].
	wmsPre := mustAppendRecords(t, ctx, n1, partID, epoch, "pre", 1, 2)
	compactK := wmsPre[len(wmsPre)-1].Index
	for _, l := range []*safekeeper.Loglet{n1, n2, n3} {
		waitCompactBefore(t, ctx, l, compactK)
	}

	wmBin, err := n1.Append(ctx, replication.CommandEnvelope{
		Watermark:      replication.Watermark{PartitionID: partID, Epoch: epoch},
		IdempotencyKey: nonUTF8Key,
		Payload:        payload,
	})
	if err != nil {
		t.Fatalf("Append non-UTF-8 key: %v", err)
	}
	recsLeader, err := n1.ReadRange(ctx, compactK+1, 0)
	if err != nil || len(recsLeader) != 1 {
		t.Fatalf("leader ReadRange: len=%d err=%v", len(recsLeader), err)
	}
	wantRec := recsLeader[0]
	if wantRec.Watermark != wmBin || wantRec.IdempotencyKey != nonUTF8Key {
		t.Fatalf("leader rec mismatch: got (%+v, %x), want (%+v, %x)", wantRec.Watermark, []byte(wantRec.IdempotencyKey), wmBin, []byte(nonUTF8Key))
	}

	// Admit joiner 4 so it receives the retained record via transfer snapshot.
	n4 := openNode(tr1, 4, nil, true)
	if err := n1.AddVoter(ctx, 4, "127.0.0.1:69504"); err != nil {
		_ = n4.Close()
		t.Fatalf("AddVoter(4): %v", err)
	}
	recs4, err := n4.ReadRange(ctx, compactK+1, 0)
	if err != nil || len(recs4) != 1 {
		_ = n4.Close()
		t.Fatalf("live n4 ReadRange: len=%d err=%v", len(recs4), err)
	}
	if recs4[0].IdempotencyKey != nonUTF8Key {
		_ = n4.Close()
		t.Fatalf("live n4 corrupted non-UTF-8 IdempotencyKey: got %x, want %x", []byte(recs4[0].IdempotencyKey), []byte(nonUTF8Key))
	}
	if !bytes.Equal(recs4[0].RawEnvelope, wantRec.RawEnvelope) {
		_ = n4.Close()
		t.Fatalf("live n4 RawEnvelope mismatch: got %x, want %x", recs4[0].RawEnvelope, wantRec.RawEnvelope)
	}

	// Restart joiner 4 from its DiskWALStore and verify byte-for-byte preservation.
	if err := n4.Close(); err != nil {
		t.Fatalf("Close n4: %v", err)
	}
	n4Reopen := openNode(tr1, 4, nil, true)
	defer func() { _ = n4Reopen.Close() }()
	recs4Reopen, err := n4Reopen.ReadRange(ctx, compactK+1, 0)
	if err != nil || len(recs4Reopen) != 1 {
		t.Fatalf("reopened n4 ReadRange: len=%d err=%v", len(recs4Reopen), err)
	}
	if recs4Reopen[0].IdempotencyKey != nonUTF8Key {
		t.Fatalf("reopened n4 corrupted non-UTF-8 IdempotencyKey: got %x, want %x", []byte(recs4Reopen[0].IdempotencyKey), []byte(nonUTF8Key))
	}
	if !bytes.Equal(recs4Reopen[0].RawEnvelope, wantRec.RawEnvelope) {
		t.Fatalf("reopened n4 RawEnvelope mismatch: got %x, want %x", recs4Reopen[0].RawEnvelope, wantRec.RawEnvelope)
	}
}

func TestSafekeeper_ConfChange_TransferFloorAllowsLaggingSuccessorToBootstrapJoiner(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const (
		partID  = "cc-transfer-floor-failover"
		epoch   = uint64(1)
		snapCap = 2048
	)
	baseDir := t.TempDir()
	nodeDir := func(id uint64) string {
		return filepath.Join(baseDir, fmt.Sprintf("n%d", id))
	}
	tr := safekeeper.NewMemoryTransport(817)
	openNode := func(id uint64, nodeIDs []uint64, join bool) *safekeeper.Loglet {
		t.Helper()
		w, err := safekeeper.OpenDiskWALStore(nodeDir(id), safekeeper.DiskWALOptions{DisableSync: true})
		if err != nil {
			t.Fatalf("OpenDiskWALStore(%d): %v", id, err)
		}
		sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
			PartitionID:              partID,
			Epoch:                    epoch,
			NodeIDs:                  nodeIDs,
			LocalNodeID:              id,
			Join:                     join,
			TickInterval:             10 * time.Millisecond,
			ElectionTick:             8,
			HeartbeatTick:            1,
			MaxTransferSnapshotBytes: snapCap,
			Transport:                tr,
			WALFactory:               func(uint64) safekeeper.WALStore { return w },
		})
		if err != nil {
			_ = w.Close()
			t.Fatalf("NewClusterLoglet(%d): %v", id, err)
		}
		return sk
	}

	nodes := map[uint64]*safekeeper.Loglet{
		1: openNode(1, []uint64{1, 2, 3}, false),
		2: openNode(2, []uint64{1, 2, 3}, false),
		3: openNode(3, []uint64{1, 2, 3}, false),
	}
	defer func() {
		for _, l := range nodes {
			if l != nil {
				_ = l.Close()
			}
		}
	}()

	leaderID, err := nodes[1].WaitLeader(ctx)
	if err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}
	var followers []uint64
	for _, id := range []uint64{1, 2, 3} {
		if id != leaderID {
			followers = append(followers, id)
		}
	}

	// 1. Compact ALL 3 replicas at K.
	wmsPre := mustAppendRecords(t, ctx, nodes[leaderID], partID, epoch, "pre", 1, 2)
	compactK := wmsPre[len(wmsPre)-1].Index
	for _, id := range []uint64{1, 2, 3} {
		waitCompactBefore(t, ctx, nodes[id], compactK)
	}

	// 2. Append 6 large commands (> 2 KiB snapCap), then compact ONLY the leader
	// through M while followers remain at compactedIndex == K!
	bigPayload := bytes.Repeat([]byte("F"), 512)
	wmsBig := make([]replication.Watermark, 0, 6)
	for i := 1; i <= 6; i++ {
		wm, err := nodes[leaderID].Append(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: partID, Epoch: epoch},
			IdempotencyKey: fmt.Sprintf("floor-big-%d", i),
			Payload:        bigPayload,
		})
		if err != nil {
			t.Fatalf("Append floor-big-%d: %v", i, err)
		}
		wmsBig = append(wmsBig, wm)
	}
	compactM := wmsBig[len(wmsBig)-1].Index
	waitCompactBefore(t, ctx, nodes[leaderID], compactM)

	// 3. Admit OFFLINE voter 4 on leader: leader stamps TransferFloor=M in
	// confChangeContext. Verify followers apply it while keeping their local
	// compactedIndex=K (so local ReadRange(K+1) still returns all 6 big commands).
	if err := nodes[leaderID].AddVoter(ctx, 4, "127.0.0.1:71404"); err != nil {
		t.Fatalf("AddVoter(4) on compacted leader: %v", err)
	}
	for _, fid := range followers {
		m, err := nodes[fid].Members(ctx)
		if err != nil {
			t.Fatalf("follower %d Members: %v", fid, err)
		}
		assertMembersEqual(t, m, []safekeeper.Member{
			{ID: 1},
			{ID: 2},
			{ID: 3},
			{ID: 4, Addr: "127.0.0.1:71404"},
		})
		recsF, err := nodes[fid].ReadRange(ctx, compactK+1, 0)
		if err != nil || len(recsF) != len(wmsBig) {
			t.Fatalf("follower %d local ReadRange(K+1) got len=%d err=%v, want %d (local WAL should stay untouched)", fid, len(recsF), err, len(wmsBig))
		}
	}

	// 4. Kill the admitting leader! Start offline voter 4 so {followers[0],
	// followers[1], 4} elects one of the lagging followers as successor leader
	// and bootstraps voter 4 using the TransferFloor=M bounded snapshot!
	if err := nodes[leaderID].Close(); err != nil {
		t.Fatalf("Close old leader %d: %v", leaderID, err)
	}
	nodes[leaderID] = nil

	n4 := openNode(4, nil, true)
	nodes[4] = n4

	successorLeader, err := n4.WaitLeader(ctx)
	if err != nil {
		t.Fatalf("n4.WaitLeader after old leader failover: %v", err)
	}
	if successorLeader == leaderID {
		t.Fatalf("expected new leader != killed leader %d", leaderID)
	}
	m4, err := n4.Members(ctx)
	if err != nil {
		t.Fatalf("n4.Members: %v", err)
	}
	assertMembersEqual(t, m4, []safekeeper.Member{
		{ID: 1},
		{ID: 2},
		{ID: 3},
		{ID: 4, Addr: "127.0.0.1:71404"},
	})

	// Append post-failover command and verify joiner 4 catches up and serves it.
	postWMs := mustAppendRecords(t, ctx, nodes[followers[0]], partID, epoch, "post-failover", 1, 2)
	if _, err := n4.ReadRange(ctx, compactM, 0); !errors.Is(err, safekeeper.ErrCompacted) {
		t.Fatalf("n4.ReadRange(compactM=%d) err=%v, want ErrCompacted", compactM, err)
	}
	recs4, err := n4.ReadRange(ctx, compactM+1, 0)
	if err != nil {
		t.Fatalf("n4.ReadRange(compactM+1): %v", err)
	}
	if len(recs4) != len(postWMs) {
		t.Fatalf("n4.ReadRange(compactM+1) got %d records, want %d", len(recs4), len(postWMs))
	}
	for i, wantWM := range postWMs {
		if recs4[i].Watermark != wantWM {
			t.Fatalf("n4 post rec[%d] watermark=%+v, want %+v", i, recs4[i].Watermark, wantWM)
		}
	}
}

func TestSafekeeper_ConfChange_CompactBeforeFailsClosedWithPendingUncommittedAddVoter(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const (
		partID  = "cc-compact-pending-addvoter"
		epoch   = uint64(1)
		snapCap = 2048
	)
	tr := safekeeper.NewMemoryTransport(818)
	// Only node 1 has the budget for proposing the oversized change.
	// Permit its election while all peers can still respond and replicate.
	tr.SetDropPredicate(func(msg *raftpb.Message) bool {
		return msg.GetFrom() != 1 && (msg.GetType() == raftpb.MsgVote || msg.GetType() == raftpb.MsgPreVote)
	})
	defer tr.Heal()
	nodes := make(map[uint64]*safekeeper.Loglet, 4)
	// Node 1 has a generous budget so it accepts proposing AddVoter(4) while
	// nodes 2 and 3 enforce a tighter 2 KiB cap. When MsgAppResp is dropped,
	// MsgApp still delivers the uncommitted EntryConfChangeV2 to followers 2/3,
	// exercising handleCompact's pending uncommitted AddVoter preflight!
	for _, id := range []uint64{1, 2, 3} {
		capBytes := snapCap
		if id == 1 {
			capBytes = 16384
		}
		sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
			PartitionID:              partID,
			Epoch:                    epoch,
			NodeIDs:                  []uint64{1, 2, 3},
			LocalNodeID:              id,
			TickInterval:             10 * time.Millisecond,
			ElectionTick:             8,
			HeartbeatTick:            1,
			MaxTransferSnapshotBytes: capBytes,
			Transport:                tr,
		})
		if err != nil {
			t.Fatalf("NewClusterLoglet(%d): %v", id, err)
		}
		nodes[id] = sk
		defer func(l *safekeeper.Loglet) { _ = l.Close() }(sk)
	}

	if leaderID, err := nodes[1].WaitLeader(ctx); err != nil || leaderID != 1 {
		t.Fatalf("elect node 1: leader=%d err=%v", leaderID, err)
	}
	tr.Heal()

	// 1. Append 2 small commands (compactC) + 6 large commands (> 2 KiB cap)
	// while compactedIndex == 0.
	wmsPre := mustAppendRecords(t, ctx, nodes[1], partID, epoch, "pre", 1, 2)
	compactC := wmsPre[len(wmsPre)-1].Index

	bigPayload := bytes.Repeat([]byte("Q"), 512)
	wmsMid := make([]replication.Watermark, 0, 6)
	for i := 1; i <= 6; i++ {
		wm, err := nodes[1].Append(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: partID, Epoch: epoch},
			IdempotencyKey: fmt.Sprintf("pend-big-%d", i),
			Payload:        bigPayload,
		})
		if err != nil {
			t.Fatalf("Append pend-big-%d: %v", i, err)
		}
		wmsMid = append(wmsMid, wm)
	}
	wantAll := append(append([]replication.Watermark(nil), wmsPre...), wmsMid...)
	// Ensure follower 2 has applied through compactC + all mid commands.
	waitReadRangeCount(t, ctx, nodes[2], 1, len(wantAll))

	// 2. Drop MsgAppResp (while allowing MsgApp + heartbeats so leader 1 stays
	// leader and delivers the uncommitted EntryConfChangeV2 to follower 2!).
	// Wait for follower 2's acknowledgement of the actual configuration
	// entry. The memory transport serializes predicate calls under its mutex.
	replicated := make(chan struct{}, 1)
	var pending uint64
	tr.SetDropPredicate(func(msg *raftpb.Message) bool {
		if msg.GetType() == raftpb.MsgApp && msg.GetFrom() == 1 && msg.GetTo() == 2 {
			for _, entry := range msg.GetEntries() {
				if entry.GetType() == raftpb.EntryConfChangeV2 {
					pending = entry.GetIndex()
				}
			}
		}
		if msg.GetType() != raftpb.MsgAppResp {
			return false
		}
		if pending != 0 && msg.GetFrom() == 2 && msg.GetTo() == 1 && !msg.GetReject() && msg.GetIndex() >= pending {
			select {
			case replicated <- struct{}{}:
			default:
			}
		}
		return true
	})
	addDone := make(chan error, 1)
	go func() {
		addDone <- nodes[1].AddVoter(ctx, 4, "127.0.0.1:72404")
	}()
	select {
	case <-replicated:
	case err := <-addDone:
		t.Fatalf("AddVoter returned before pending entry replicated: %v", err)
	case <-ctx.Done():
		t.Fatalf("pending AddVoter did not reach follower 2: %v", ctx.Err())
	}

	// 3. CompactBefore(compactC) on follower 2 (cap=2048) MUST detect the
	// pending uncommitted EntryConfChangeV2 in g.storage and fail closed with
	// ErrTransferSnapshotTooLarge BEFORE mutating WAL or MemoryStorage!
	compactErr := nodes[2].CompactBefore(ctx, compactC)
	tr.Heal()
	if !errors.Is(compactErr, safekeeper.ErrTransferSnapshotTooLarge) {
		t.Fatalf("follower 2 CompactBefore(%d) with pending uncommitted AddVoter(4) err=%v, want ErrTransferSnapshotTooLarge", compactC, compactErr)
	}
	if err := <-addDone; err != nil {
		t.Fatalf("pending AddVoter(4) after heal: %v", err)
	}

	// Verify follower 2 stayed uncompacted and joiner 4 catches up from index 1.
	n4, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:              partID,
		Epoch:                    epoch,
		LocalNodeID:              4,
		Join:                     true,
		TickInterval:             10 * time.Millisecond,
		ElectionTick:             8,
		HeartbeatTick:            1,
		MaxTransferSnapshotBytes: snapCap,
		Transport:                tr,
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet(4): %v", err)
	}
	defer func() { _ = n4.Close() }()

	recs4, err := n4.ReadRange(ctx, 1, 0)
	if err != nil {
		t.Fatalf("n4.ReadRange(1): %v", err)
	}
	if len(recs4) != len(wantAll) {
		t.Fatalf("n4.ReadRange(1) got %d records, want %d", len(recs4), len(wantAll))
	}
}

func TestSafekeeper_ConfChange_FailedAddresslessAddVoterPreservesPreconfiguredRoute(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	const (
		partID = "cc-addrless-preserve-route"
		epoch  = uint64(1)
	)
	baseTr := safekeeper.NewMemoryTransport(819)
	recTr1 := newRecordingPeerTransport(baseTr)
	// Preconfigure a standalone transport route for peer 4 before AddVoter.
	if err := recTr1.AddPeer(4, "127.0.0.1:73404"); err != nil {
		t.Fatalf("preconfigure AddPeer(4): %v", err)
	}

	n1, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:   partID,
		Epoch:         epoch,
		NodeIDs:       []uint64{1, 2},
		LocalNodeID:   1,
		TickInterval:  10 * time.Millisecond,
		ElectionTick:  8,
		HeartbeatTick: 1,
		Transport:     recTr1,
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet(1): %v", err)
	}
	defer func() { _ = n1.Close() }()

	n2, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:   partID,
		Epoch:         epoch,
		NodeIDs:       []uint64{1, 2},
		LocalNodeID:   2,
		TickInterval:  10 * time.Millisecond,
		ElectionTick:  8,
		HeartbeatTick: 1,
		Transport:     baseTr,
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet(2): %v", err)
	}
	defer func() { _ = n2.Close() }()

	if _, err := n1.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}
	addedBefore, removedBefore := recTr1.snapshotCounts()

	// Block replication so addressless AddVoter(4, "") times out.
	baseTr.SetDropPredicate(func(msg *raftpb.Message) bool {
		return msg.GetType() == raftpb.MsgApp || msg.GetType() == raftpb.MsgAppResp
	})
	shortCtx, shortCancel := context.WithTimeout(ctx, 250*time.Millisecond)
	addErr := n1.AddVoter(shortCtx, 4, "")
	shortCancel()
	if !errors.Is(addErr, context.DeadlineExceeded) {
		baseTr.Heal()
		t.Fatalf("expected DeadlineExceeded on blocked addressless AddVoter(4), got %v", addErr)
	}

	// Failed addressless AddVoter MUST NOT call AddPeer or RemovePeer on the
	// preconfigured route for peer 4!
	addedAfter, removedAfter := recTr1.snapshotCounts()
	if addedAfter != addedBefore || removedAfter != removedBefore {
		baseTr.Heal()
		t.Fatalf("addressless AddVoter mutated PeerUpdater: added %d->%d, removed %d->%d",
			addedBefore, addedAfter, removedBefore, removedAfter)
	}
	if addr, ok := recTr1.peerAddr(4); !ok || addr != "127.0.0.1:73404" {
		baseTr.Heal()
		t.Fatalf("preconfigured route for peer 4 lost on failed addressless AddVoter: (%q, %v)", addr, ok)
	}

	// Heal and let addressless AddVoter(4, "") commit: preconfigured route MUST
	// still remain intact (never overwritten with empty string).
	baseTr.Heal()
	n4, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:   partID,
		Epoch:         epoch,
		LocalNodeID:   4,
		Join:          true,
		TickInterval:  10 * time.Millisecond,
		ElectionTick:  8,
		HeartbeatTick: 1,
		Transport:     baseTr,
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet(4): %v", err)
	}
	defer func() { _ = n4.Close() }()

	if err := n1.AddVoter(ctx, 4, ""); err != nil {
		t.Fatalf("addressless AddVoter(4) after heal: %v", err)
	}
	if addr, ok := recTr1.peerAddr(4); !ok || addr != "127.0.0.1:73404" {
		t.Fatalf("preconfigured route for peer 4 clobbered on committed addressless AddVoter: (%q, %v)", addr, ok)
	}
}

func TestSafekeeper_ConfChange_UncompactedLeaderEnforcesBudgetForCompactedFollower(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const (
		partID  = "cc-uncompacted-leader-budget"
		epoch   = uint64(1)
		snapCap = 2048
	)
	tr := safekeeper.NewMemoryTransport(821)
	nodes := make(map[uint64]*safekeeper.Loglet, 4)
	for _, id := range []uint64{1, 2, 3} {
		sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
			PartitionID:              partID,
			Epoch:                    epoch,
			NodeIDs:                  []uint64{1, 2, 3},
			LocalNodeID:              id,
			TickInterval:             10 * time.Millisecond,
			ElectionTick:             8,
			HeartbeatTick:            1,
			MaxTransferSnapshotBytes: snapCap,
			Transport:                tr,
		})
		if err != nil {
			t.Fatalf("NewClusterLoglet(%d): %v", id, err)
		}
		nodes[id] = sk
		defer func(l *safekeeper.Loglet) { _ = l.Close() }(sk)
	}

	leaderID, err := nodes[1].WaitLeader(ctx)
	if err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}
	var followerID uint64
	for _, id := range []uint64{1, 2, 3} {
		if id != leaderID {
			followerID = id
			break
		}
	}

	// Compact ONLY the follower at K; leader stays completely uncompacted (0).
	wmsPre := mustAppendRecords(t, ctx, nodes[leaderID], partID, epoch, "pre", 1, 2)
	compactK := wmsPre[len(wmsPre)-1].Index
	waitCompactBefore(t, ctx, nodes[followerID], compactK)

	// Append 6 large commands (> 2 KiB cap). Even though leader.compactedIndex == 0,
	// the leader MUST enforce MaxTransferSnapshotBytes so compacted followerID
	// cannot be stranded with an oversized admission snapshot!
	bigPayload := bytes.Repeat([]byte("L"), 512)
	var latestWM replication.Watermark
	for i := 1; i <= 6; i++ {
		wm, err := nodes[leaderID].Append(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: partID, Epoch: epoch},
			IdempotencyKey: fmt.Sprintf("uncomp-big-%d", i),
			Payload:        bigPayload,
		})
		if err != nil {
			t.Fatalf("Append uncomp-big-%d: %v", i, err)
		}
		latestWM = wm
	}

	if err := nodes[leaderID].AddVoter(ctx, 4, "127.0.0.1:74404"); !errors.Is(err, safekeeper.ErrTransferSnapshotTooLarge) {
		t.Fatalf("uncompacted leader AddVoter(4) err=%v, want ErrTransferSnapshotTooLarge", err)
	}

	// After leader compacts through M = latestWM.Index, AddVoter(4) succeeds
	// (stamping TransferFloor = M) and voter 4 catches up cleanly!
	waitCompactBefore(t, ctx, nodes[leaderID], latestWM.Index)
	n4, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:              partID,
		Epoch:                    epoch,
		LocalNodeID:              4,
		Join:                     true,
		TickInterval:             10 * time.Millisecond,
		ElectionTick:             8,
		HeartbeatTick:            1,
		MaxTransferSnapshotBytes: snapCap,
		Transport:                tr,
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet(4): %v", err)
	}
	defer func() { _ = n4.Close() }()

	if err := nodes[leaderID].AddVoter(ctx, 4, "127.0.0.1:74404"); err != nil {
		t.Fatalf("AddVoter(4) after leader CompactBefore: %v", err)
	}
	m4, err := n4.Members(ctx)
	if err != nil {
		t.Fatalf("n4.Members: %v", err)
	}
	assertMembersEqual(t, m4, []safekeeper.Member{
		{ID: 1},
		{ID: 2},
		{ID: 3},
		{ID: 4, Addr: "127.0.0.1:74404"},
	})
}

func TestSafekeeper_ConfChange_JoinerRetriesFailedSeedPeerRoutes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	const (
		partID = "cc-joiner-seed-retry"
		epoch  = uint64(1)
	)
	baseTr := safekeeper.NewMemoryTransport(822)
	failTr4 := newFailOncePeerTransport(baseTr, 1)

	// Start a fresh Join: true replica whose PeerUpdater fails the initial
	// seed AddPeer(1, ...) once at startup. Ticks must automatically retry and
	// install the seed route for peer 1!
	n4, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:   partID,
		Epoch:         epoch,
		LocalNodeID:   4,
		Join:          true,
		PeerAddrs:     map[uint64]string{1: "127.0.0.1:75401", 2: "127.0.0.1:75402"},
		TickInterval:  10 * time.Millisecond,
		ElectionTick:  8,
		HeartbeatTick: 1,
		Transport:     failTr4,
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet(4): %v", err)
	}
	defer func() { _ = n4.Close() }()

	deadline := time.Now().Add(5 * time.Second)
	for {
		addr, ok, attempts := failTr4.peerAddr(1)
		if ok && addr == "127.0.0.1:75401" && attempts >= 2 {
			break
		}
		if ctx.Err() != nil || time.Now().After(deadline) {
			t.Fatalf("joiner 4 did not retry failed seed AddPeer(1): ok=%v addr=%q attempts=%d", ok, addr, attempts)
		}
		time.Sleep(15 * time.Millisecond)
	}
}

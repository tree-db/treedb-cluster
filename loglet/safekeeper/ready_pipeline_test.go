package safekeeper_test

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/loglet/safekeeper"
)

type hookedWALStore struct {
	inner *safekeeper.MemoryWALStore

	mu   sync.Mutex
	hook func(hs *raftpb.HardState, snap *raftpb.Snapshot, entries []*raftpb.Entry)
}

func newHookedWALStore() *hookedWALStore {
	return &hookedWALStore{inner: safekeeper.NewMemoryWALStore()}
}

func (w *hookedWALStore) SetHook(fn func(hs *raftpb.HardState, snap *raftpb.Snapshot, entries []*raftpb.Entry)) {
	w.mu.Lock()
	w.hook = fn
	w.mu.Unlock()
}

func (w *hookedWALStore) Save(hs *raftpb.HardState, snap *raftpb.Snapshot, entries []*raftpb.Entry) error {
	w.mu.Lock()
	fn := w.hook
	w.mu.Unlock()
	if fn != nil {
		fn(hs, snap, entries)
	}
	return w.inner.Save(hs, snap, entries)
}

func (w *hookedWALStore) Load() (safekeeper.WALState, error) {
	return w.inner.Load()
}

func (w *hookedWALStore) Close() error {
	return w.inner.Close()
}

type observingTransport struct {
	base *safekeeper.MemoryTransport

	mu     sync.RWMutex
	onSend func(msg *raftpb.Message)
	onRecv func(nodeID uint64, msg *raftpb.Message)
}

func newObservingTransport(seed int64) *observingTransport {
	return &observingTransport{
		base: safekeeper.NewMemoryTransport(seed),
	}
}

func (t *observingTransport) SetObservers(onSend func(*raftpb.Message), onRecv func(uint64, *raftpb.Message)) {
	t.mu.Lock()
	t.onSend = onSend
	t.onRecv = onRecv
	t.mu.Unlock()
}

func (t *observingTransport) Register(nodeID uint64, handler safekeeper.MessageHandler) {
	t.base.Register(nodeID, func(ctx context.Context, msg *raftpb.Message) error {
		t.mu.RLock()
		fn := t.onRecv
		t.mu.RUnlock()
		if fn != nil {
			fn(nodeID, msg)
		}
		return handler(ctx, msg)
	})
}

func (t *observingTransport) Unregister(nodeID uint64) {
	t.base.Unregister(nodeID)
}

func (t *observingTransport) Send(ctx context.Context, msg *raftpb.Message) error {
	t.mu.RLock()
	fn := t.onSend
	t.mu.RUnlock()
	if fn != nil {
		fn(msg)
	}
	return t.base.Send(ctx, msg)
}

func TestSafekeeper_SingleNodeCommitDoesNotWaitForTick(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:   "sk-1n-notick",
		Epoch:         1,
		NodeIDs:       []uint64{1},
		TickInterval:  500 * time.Millisecond,
		ElectionTick:  2,
		HeartbeatTick: 1,
		Transport:     safekeeper.NewMemoryTransport(11),
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet: %v", err)
	}
	defer func() { _ = sk.Close() }()

	if _, err := sk.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}

	var prevIdx uint64
	for i := 0; i < 5; i++ {
		start := time.Now()
		wm, err := sk.Append(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: "sk-1n-notick", Epoch: 1},
			IdempotencyKey: fmt.Sprintf("k-%d", i),
			Payload:        []byte(fmt.Sprintf("payload-%d", i)),
		})
		elapsed := time.Since(start)
		if err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
		if wm.Index <= prevIdx {
			t.Fatalf("Append %d: non-monotonic index %d <= %d", i, wm.Index, prevIdx)
		}
		prevIdx = wm.Index
		if elapsed >= 100*time.Millisecond {
			t.Fatalf("Append %d took %v (want < 100ms with 500ms TickInterval; stalled waiting for Raft tick)", i, elapsed)
		}
	}
}

func TestSafekeeper_LeaderSendsMsgAppBeforeWALSaveCompletes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	transport := newObservingTransport(22)
	wals := map[uint64]*hookedWALStore{
		1: newHookedWALStore(),
		2: newHookedWALStore(),
		3: newHookedWALStore(),
	}

	sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:   "sk-leader-presend",
		Epoch:         1,
		NodeIDs:       []uint64{1, 2, 3},
		TickInterval:  20 * time.Millisecond,
		ElectionTick:  25,
		HeartbeatTick: 2,
		Transport:     transport,
		WALFactory: func(nodeID uint64) safekeeper.WALStore {
			return wals[nodeID]
		},
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet: %v", err)
	}
	defer func() { _ = sk.Close() }()

	leader, err := sk.WaitLeader(ctx)
	if err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}

	// Warm up one committed write so initial election Term/Vote is durably
	// persisted on the leader and both followers transition into StateReplicate.
	var warmupAckMu sync.Mutex
	warmupAcked := make(map[uint64]bool, 2)
	var warmupIndex atomic.Uint64
	bothFollowersAckedCh := make(chan struct{})
	var bothAckedOnce sync.Once
	transport.SetObservers(
		nil,
		func(nodeID uint64, msg *raftpb.Message) {
			if nodeID != leader || msg.GetType() != raftpb.MsgAppResp || msg.GetReject() {
				return
			}
			want := warmupIndex.Load()
			if want == 0 || msg.GetIndex() < want {
				return
			}
			warmupAckMu.Lock()
			if msg.GetFrom() != leader {
				warmupAcked[msg.GetFrom()] = true
				if len(warmupAcked) >= 2 {
					bothAckedOnce.Do(func() { close(bothFollowersAckedCh) })
				}
			}
			warmupAckMu.Unlock()
		},
	)

	warmupWM, err := sk.Append(ctx, replication.CommandEnvelope{
		Watermark:      replication.Watermark{PartitionID: "sk-leader-presend", Epoch: 1},
		IdempotencyKey: "warmup",
		Payload:        []byte("warmup"),
	})
	if err != nil {
		t.Fatalf("warmup Append: %v", err)
	}
	warmupIndex.Store(warmupWM.Index)
	// Also check if both followers already persisted warmupWM.Index before
	// warmupIndex was stored, and wait until the leader has received MsgAppResp
	// from both followers (ensuring neither follower remains in StateProbe).
	if err := func() error {
		deadline := time.Now().Add(5 * time.Second)
		for {
			select {
			case <-bothFollowersAckedCh:
				return nil
			case <-time.After(10 * time.Millisecond):
			}
			// Check whether both followers already acked by verifying WAL + sending a tiny second warmup if needed.
			allPersisted := true
			for _, id := range []uint64{1, 2, 3} {
				if id == leader {
					continue
				}
				fst, lerr := wals[id].Load()
				if lerr != nil {
					return lerr
				}
				var lastIdx uint64
				if len(fst.Entries) > 0 {
					lastIdx = fst.Entries[len(fst.Entries)-1].GetIndex()
				}
				if lastIdx < warmupWM.Index || fst.HardState.GetCommit() < warmupWM.Index {
					allPersisted = false
					break
				}
			}
			if allPersisted {
				return nil
			}
			if time.Now().After(deadline) {
				return fmt.Errorf("timed out waiting for both followers to replicate warmup index %d", warmupWM.Index)
			}
		}
	}(); err != nil {
		t.Fatal(err)
	}
	transport.SetObservers(nil, nil)

	leaderWAL := wals[leader]
	st, err := leaderWAL.Load()
	if err != nil {
		t.Fatalf("leaderWAL.Load: %v", err)
	}
	if raft.IsEmptyHardState(st.HardState) || st.HardState.GetTerm() == 0 {
		t.Fatalf("expected non-empty persisted leader HardState after warmup, got %+v", st.HardState)
	}
	savedTerm := st.HardState.GetTerm()
	savedVote := st.HardState.GetVote()

	saveEnteredCh := make(chan struct{})
	releaseSaveCh := make(chan struct{})
	var releaseOnce sync.Once
	releaseSave := func() {
		releaseOnce.Do(func() { close(releaseSaveCh) })
	}
	// LIFO defer: unblock WALStore.Save before sk.Close() runs.
	defer releaseSave()

	var saveOnce sync.Once
	leaderWAL.SetHook(func(hs *raftpb.HardState, snap *raftpb.Snapshot, entries []*raftpb.Entry) {
		if len(entries) == 0 || !raft.IsEmptySnap(snap) {
			return
		}
		if !raft.IsEmptyHardState(hs) && (hs.GetTerm() != savedTerm || hs.GetVote() != savedVote) {
			return
		}
		// Ensure this Save carries an entry strictly after warmupWM.Index.
		hasPostWarmup := false
		for _, e := range entries {
			if e.GetIndex() > warmupWM.Index {
				hasPostWarmup = true
				break
			}
		}
		if !hasPostWarmup {
			return
		}
		saveOnce.Do(func() {
			close(saveEnteredCh)
			<-releaseSaveCh
		})
	})

	followerGotMsgAppCh := make(chan struct{})
	var msgAppOnce sync.Once
	var dupMu sync.Mutex
	perFollowerEntrySends := make(map[uint64]int)
	transport.SetObservers(
		func(msg *raftpb.Message) {
			if msg.GetFrom() != leader || msg.GetType() != raftpb.MsgApp {
				return
			}
			for _, e := range msg.GetEntries() {
				if e.GetIndex() > warmupWM.Index {
					dupMu.Lock()
					perFollowerEntrySends[msg.GetTo()]++
					dupMu.Unlock()
					break
				}
			}
		},
		func(nodeID uint64, msg *raftpb.Message) {
			if nodeID == leader || msg.GetFrom() != leader || msg.GetType() != raftpb.MsgApp {
				return
			}
			for _, e := range msg.GetEntries() {
				if e.GetIndex() > warmupWM.Index {
					msgAppOnce.Do(func() { close(followerGotMsgAppCh) })
					return
				}
			}
		},
	)

	type appendResult struct {
		wm  replication.Watermark
		err error
	}
	appendDone := make(chan appendResult, 1)
	go func() {
		wm, err := sk.Append(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: "sk-leader-presend", Epoch: 1},
			IdempotencyKey: "pipelined-1",
			Payload:        []byte("pipelined-payload"),
		})
		appendDone <- appendResult{wm: wm, err: err}
	}()

	select {
	case <-saveEnteredCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for leader WALStore.Save to be entered")
	}

	// Leader's WALStore.Save is currently blocked on releaseSaveCh.
	// Follower MUST receive MsgApp before leader's WALStore.Save unblocks.
	select {
	case <-followerGotMsgAppCh:
	case <-time.After(300 * time.Millisecond):
		t.Fatal("follower did not receive MsgApp before leader WALStore.Save completed")
	}

	releaseSave()

	res := <-appendDone
	if res.err != nil {
		t.Fatalf("pipelined Append failed: %v", res.err)
	}
	if res.wm.Index <= warmupWM.Index {
		t.Fatalf("pipelined Append index %d <= warmup index %d", res.wm.Index, warmupWM.Index)
	}

	// Verify leader did not duplicate-send MsgApp for the entry within the same Ready.
	dupMu.Lock()
	for followerID, count := range perFollowerEntrySends {
		if count != 1 {
			dupMu.Unlock()
			t.Fatalf("leader sent MsgApp carrying index > %d to follower %d %d times, want 1 (duplicate send)",
				warmupWM.Index, followerID, count)
		}
	}
	dupMu.Unlock()
}

func TestSafekeeper_FollowerPersistsBeforeSendingResponses(t *testing.T) {
	t.Run("MsgAppResp", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()

		transport := newObservingTransport(33)
		wals := map[uint64]*hookedWALStore{
			1: newHookedWALStore(),
			2: newHookedWALStore(),
			3: newHookedWALStore(),
		}

		sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
			PartitionID:   "sk-follower-appresp",
			Epoch:         1,
			NodeIDs:       []uint64{1, 2, 3},
			TickInterval:  20 * time.Millisecond,
			ElectionTick:  25,
			HeartbeatTick: 2,
			Transport:     transport,
			WALFactory: func(nodeID uint64) safekeeper.WALStore {
				return wals[nodeID]
			},
		})
		if err != nil {
			t.Fatalf("NewClusterLoglet: %v", err)
		}
		defer func() { _ = sk.Close() }()

		leader, err := sk.WaitLeader(ctx)
		if err != nil {
			t.Fatalf("WaitLeader: %v", err)
		}
		var followerID uint64
		for _, id := range []uint64{1, 2, 3} {
			if id != leader {
				followerID = id
				break
			}
		}

		// Use AppendToNode on the elected leader so initial leadCh updates from
		// other nodes cannot trigger a duplicate warmup proposal at
		// warmupWM.Index+1 (which would already be persisted before SetHook).
		warmupWM, err := sk.AppendToNode(ctx, leader, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: "sk-follower-appresp", Epoch: 1},
			IdempotencyKey: "warmup",
			Payload:        []byte("warmup"),
		})
		if err != nil {
			t.Fatalf("warmup AppendToNode: %v", err)
		}

		saveEnteredCh := make(chan struct{})
		releaseSaveCh := make(chan struct{})
		var releaseOnce sync.Once
		var unblocked atomic.Bool
		releaseSave := func() {
			unblocked.Store(true)
			releaseOnce.Do(func() { close(releaseSaveCh) })
		}
		defer releaseSave()

		var saveOnce sync.Once
		wals[followerID].SetHook(func(hs *raftpb.HardState, snap *raftpb.Snapshot, entries []*raftpb.Entry) {
			hasNew := false
			for _, e := range entries {
				if e.GetIndex() > warmupWM.Index {
					hasNew = true
					break
				}
			}
			if !hasNew {
				return
			}
			saveOnce.Do(func() {
				close(saveEnteredCh)
				<-releaseSaveCh
			})
		})

		var prematureAppResp atomic.Int64
		postUnblockAppRespCh := make(chan struct{})
		var postUnblockOnce sync.Once
		transport.SetObservers(func(msg *raftpb.Message) {
			if msg.GetFrom() != followerID || msg.GetType() != raftpb.MsgAppResp || msg.GetReject() {
				return
			}
			if msg.GetIndex() <= warmupWM.Index {
				return
			}
			if !unblocked.Load() {
				prematureAppResp.Add(1)
			} else {
				postUnblockOnce.Do(func() { close(postUnblockAppRespCh) })
			}
		}, nil)

		appendErrCh := make(chan error, 1)
		go func() {
			_, err := sk.AppendToNode(ctx, leader, replication.CommandEnvelope{
				Watermark:      replication.Watermark{PartitionID: "sk-follower-appresp", Epoch: 1},
				IdempotencyKey: "follower-check",
				Payload:        []byte("follower-payload"),
			})
			appendErrCh <- err
		}()

		select {
		case <-saveEnteredCh:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for follower WALStore.Save to be entered")
		}

		time.Sleep(100 * time.Millisecond)
		if got := prematureAppResp.Load(); got != 0 {
			t.Fatalf("follower %d sent %d MsgAppResp(s) for index > %d before WALStore.Save completed",
				followerID, got, warmupWM.Index)
		}

		releaseSave()

		if err := <-appendErrCh; err != nil {
			t.Fatalf("Append failed: %v", err)
		}
		select {
		case <-postUnblockAppRespCh:
		case <-time.After(5 * time.Second):
			t.Fatalf("follower %d did not send MsgAppResp after WALStore.Save completed", followerID)
		}
	})

	t.Run("MsgHeartbeatResp", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()

		transport := newObservingTransport(44)
		wals := map[uint64]*hookedWALStore{
			1: newHookedWALStore(),
			2: newHookedWALStore(),
			3: newHookedWALStore(),
		}

		sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
			PartitionID:   "sk-follower-hbr",
			Epoch:         1,
			NodeIDs:       []uint64{1, 2, 3},
			TickInterval:  20 * time.Millisecond,
			ElectionTick:  25,
			HeartbeatTick: 5,
			Transport:     transport,
			WALFactory: func(nodeID uint64) safekeeper.WALStore {
				return wals[nodeID]
			},
		})
		if err != nil {
			t.Fatalf("NewClusterLoglet: %v", err)
		}
		defer func() { _ = sk.Close() }()

		leader, err := sk.WaitLeader(ctx)
		if err != nil {
			t.Fatalf("WaitLeader: %v", err)
		}
		var followerID, otherFollower uint64
		for _, id := range []uint64{1, 2, 3} {
			if id == leader {
				continue
			}
			if followerID == 0 {
				followerID = id
			} else {
				otherFollower = id
			}
		}

		// Control message delivery so followerID deterministically persists
		// wmN.Index with Commit < wmN.Index and learns Commit == wmN.Index
		// exclusively via the contextual ReadIndex MsgHeartbeat:
		//  1. Drop MsgAppResp from otherFollower while appending warmup and
		//     wmN so the leader can only advance Commit after followerID
		//     itself persists and acks each entry (preventing otherFollower
		//     from committing wmN.Index early and causing a non-empty MsgApp
		//     to followerID to already carry Commit == wmN.Index).
		//  2. After warmup, drop empty commit-only MsgApp messages and all
		//     periodic MsgHeartbeat messages to followerID (including SafeTime
		//     "TDST"-tagged periodic probes) until the WAL hook is armed, and
		//     keep dropping periodic heartbeats so only the ReadIndex
		//     MsgHeartbeat advances followerID's Commit to wmN.Index.
		var blockFollowerCommit atomic.Bool
		var allowReadIndexHB atomic.Bool
		transport.base.SetDropPredicate(func(m *raftpb.Message) bool {
			if m.GetFrom() == otherFollower && m.GetType() == raftpb.MsgAppResp {
				return true
			}
			if !blockFollowerCommit.Load() || m.GetTo() != followerID {
				return false
			}
			if m.GetType() == raftpb.MsgApp && len(m.GetEntries()) == 0 {
				return true
			}
			if m.GetType() == raftpb.MsgHeartbeat {
				if !allowReadIndexHB.Load() {
					return true
				}
				// Periodic heartbeats have either an empty context or a
				// 36-byte SafeTime probe context ("TDST" + 4x uint64).
				hbCtx := m.GetContext()
				if len(hbCtx) == 0 || (len(hbCtx) == 36 && string(hbCtx[:4]) == "TDST") {
					return true
				}
			}
			return false
		})
		defer transport.base.SetDropPredicate(nil)

		// Warm up so election settles and followerID transitions to
		// StateReplicate (since otherFollower's MsgAppResp is dropped).
		// Use AppendToNode on leader so leadCh updates during startup cannot
		// enqueue duplicate proposals at wmN.Index+1.
		if _, err := sk.AppendToNode(ctx, leader, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: "sk-follower-hbr", Epoch: 1},
			IdempotencyKey: "warmup",
			Payload:        []byte("warmup"),
		}); err != nil {
			t.Fatalf("warmup AppendToNode: %v", err)
		}

		blockFollowerCommit.Store(true)

		wmN, err := sk.AppendToNode(ctx, leader, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: "sk-follower-hbr", Epoch: 1},
			IdempotencyKey: "commit-via-hb",
			Payload:        []byte("commit-via-hb"),
		})
		if err != nil {
			t.Fatalf("AppendToNode commit-via-hb: %v", err)
		}

		// Wait until followerID has persisted entry wmN.Index in its WAL (with Commit < wmN.Index).
		deadline := time.Now().Add(5 * time.Second)
		for {
			st, err := wals[followerID].Load()
			if err != nil {
				t.Fatalf("follower WAL Load: %v", err)
			}
			var lastIdx uint64
			if len(st.Entries) > 0 {
				lastIdx = st.Entries[len(st.Entries)-1].GetIndex()
			}
			if lastIdx >= wmN.Index {
				if st.HardState.GetCommit() >= wmN.Index {
					t.Fatalf("expected follower commit < %d before heartbeat, got %d", wmN.Index, st.HardState.GetCommit())
				}
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for follower %d to persist entry %d", followerID, wmN.Index)
			}
			time.Sleep(5 * time.Millisecond)
		}

		saveEnteredCh := make(chan struct{})
		releaseSaveCh := make(chan struct{})
		var releaseOnce sync.Once
		var unblocked atomic.Bool
		releaseSave := func() {
			unblocked.Store(true)
			releaseOnce.Do(func() { close(releaseSaveCh) })
		}
		defer releaseSave()

		var saveOnce sync.Once
		wals[followerID].SetHook(func(hs *raftpb.HardState, snap *raftpb.Snapshot, entries []*raftpb.Entry) {
			if raft.IsEmptyHardState(hs) || hs.GetCommit() < wmN.Index {
				return
			}
			saveOnce.Do(func() {
				close(saveEnteredCh)
				<-releaseSaveCh
			})
		})

		var hbMu sync.Mutex
		var targetCtx []byte
		var prematureHBResp int
		postUnblockHBRespCh := make(chan struct{})
		var postUnblockOnce sync.Once
		transport.SetObservers(
			func(msg *raftpb.Message) {
				if msg.GetFrom() != followerID || msg.GetType() != raftpb.MsgHeartbeatResp {
					return
				}
				hbMu.Lock()
				match := len(targetCtx) > 0 && bytes.Equal(msg.GetContext(), targetCtx)
				if match && !unblocked.Load() {
					prematureHBResp++
				}
				hbMu.Unlock()
				if match && unblocked.Load() {
					postUnblockOnce.Do(func() { close(postUnblockHBRespCh) })
				}
			},
			func(nodeID uint64, msg *raftpb.Message) {
				if nodeID != followerID || msg.GetType() != raftpb.MsgHeartbeat {
					return
				}
				if msg.GetCommit() >= wmN.Index && len(msg.GetContext()) > 0 {
					hbMu.Lock()
					if len(targetCtx) == 0 {
						targetCtx = append([]byte(nil), msg.GetContext()...)
					}
					hbMu.Unlock()
				}
			},
		)

		allowReadIndexHB.Store(true)

		readErrCh := make(chan error, 1)
		go func() {
			_, err := sk.LinearizableWatermark(ctx)
			readErrCh <- err
		}()

		select {
		case <-saveEnteredCh:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for follower WALStore.Save on heartbeat commit advance")
		}

		time.Sleep(100 * time.Millisecond)
		hbMu.Lock()
		gotPremature := prematureHBResp
		hbMu.Unlock()
		if gotPremature != 0 {
			t.Fatalf("follower %d sent %d MsgHeartbeatResp(s) before WALStore.Save completed", followerID, gotPremature)
		}

		releaseSave()
		transport.base.SetDropPredicate(nil)

		if err := <-readErrCh; err != nil {
			t.Fatalf("LinearizableWatermark failed: %v", err)
		}
		select {
		case <-postUnblockHBRespCh:
		case <-time.After(5 * time.Second):
			t.Fatalf("follower %d did not send MsgHeartbeatResp after WALStore.Save completed", followerID)
		}
	})

	t.Run("MsgVoteResp", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()

		transport := newObservingTransport(55)
		wals := map[uint64]*hookedWALStore{
			1: newHookedWALStore(),
			2: newHookedWALStore(),
			3: newHookedWALStore(),
		}

		voteSaveEnteredCh := make(chan struct{})
		releaseVoteSaveCh := make(chan struct{})
		var releaseOnce sync.Once
		var unblocked atomic.Bool
		releaseVoteSave := func() {
			unblocked.Store(true)
			releaseOnce.Do(func() { close(releaseVoteSaveCh) })
		}
		defer releaseVoteSave()

		var voteMu sync.Mutex
		var blockedVoterID uint64
		var blockedVoteTerm uint64
		var prematureVoteResp int
		postUnblockVoteRespCh := make(chan struct{})
		var postUnblockOnce sync.Once
		var voteHookOnce sync.Once

		// Track all MsgVoteResp sent before unblock in case a buggy follower sends
		// MsgVoteResp immediately BEFORE entering WALStore.Save.
		type voteRespKey struct {
			from uint64
			term uint64
		}
		earlyVoteResps := make(map[voteRespKey]int)

		transport.SetObservers(func(msg *raftpb.Message) {
			if msg.GetType() != raftpb.MsgVoteResp || msg.GetReject() {
				return
			}
			voteMu.Lock()
			if !unblocked.Load() {
				earlyVoteResps[voteRespKey{from: msg.GetFrom(), term: msg.GetTerm()}]++
				if blockedVoterID != 0 && msg.GetFrom() == blockedVoterID && msg.GetTerm() == blockedVoteTerm {
					prematureVoteResp++
				}
				voteMu.Unlock()
				return
			}
			match := blockedVoterID != 0 && msg.GetFrom() == blockedVoterID && msg.GetTerm() == blockedVoteTerm
			voteMu.Unlock()
			if match {
				postUnblockOnce.Do(func() { close(postUnblockVoteRespCh) })
			}
		}, nil)

		for _, id := range []uint64{1, 2, 3} {
			nodeID := id
			wals[nodeID].SetHook(func(hs *raftpb.HardState, snap *raftpb.Snapshot, entries []*raftpb.Entry) {
				if raft.IsEmptyHardState(hs) || hs.GetVote() == 0 || hs.GetVote() == nodeID {
					return
				}
				voteHookOnce.Do(func() {
					voteMu.Lock()
					blockedVoterID = nodeID
					blockedVoteTerm = hs.GetTerm()
					voteMu.Unlock()
					close(voteSaveEnteredCh)
					<-releaseVoteSaveCh
				})
			})
		}

		sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
			PartitionID:   "sk-follower-voteresp",
			Epoch:         1,
			NodeIDs:       []uint64{1, 2, 3},
			TickInterval:  20 * time.Millisecond,
			ElectionTick:  15,
			HeartbeatTick: 2,
			Transport:     transport,
			WALFactory: func(nodeID uint64) safekeeper.WALStore {
				return wals[nodeID]
			},
		})
		if err != nil {
			releaseVoteSave()
			t.Fatalf("NewClusterLoglet: %v", err)
		}
		defer func() {
			releaseVoteSave()
			_ = sk.Close()
		}()

		select {
		case <-voteSaveEnteredCh:
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for follower vote WALStore.Save")
		}

		time.Sleep(100 * time.Millisecond)

		voteMu.Lock()
		voter := blockedVoterID
		term := blockedVoteTerm
		earlyCount := earlyVoteResps[voteRespKey{from: voter, term: term}]
		premature := prematureVoteResp
		voteMu.Unlock()
		if earlyCount != 0 || premature != 0 {
			t.Fatalf("follower %d sent MsgVoteResp for term %d before WALStore.Save completed (early=%d premature=%d)",
				voter, term, earlyCount, premature)
		}

		releaseVoteSave()

		select {
		case <-postUnblockVoteRespCh:
		case <-time.After(5 * time.Second):
			t.Fatalf("follower %d did not send MsgVoteResp for term %d after WALStore.Save completed", voter, term)
		}
		if _, err := sk.WaitLeader(ctx); err != nil {
			t.Fatalf("WaitLeader after vote unblock: %v", err)
		}
	})
}

func BenchmarkSafekeeper_Append_1Node(b *testing.B) {
	payload := bytes.Repeat([]byte("a"), 256)

	for _, walMode := range []string{"MemWAL", "DiskWAL"} {
		for _, concurrency := range []int{1, 64} {
			name := fmt.Sprintf("%s/c=%d", walMode, concurrency)
			b.Run(name, func(b *testing.B) {
				ctx := context.Background()
				cfg := safekeeper.Config{
					PartitionID:   "bench-1n",
					Epoch:         1,
					NodeIDs:       []uint64{1},
					TickInterval:  10 * time.Millisecond,
					ElectionTick:  8,
					HeartbeatTick: 1,
					Transport:     safekeeper.NewMemoryTransport(901),
				}
				if walMode == "DiskWAL" {
					dir := b.TempDir()
					dw, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{})
					if err != nil {
						b.Fatalf("OpenDiskWALStore: %v", err)
					}
					cfg.WALFactory = func(uint64) safekeeper.WALStore { return dw }
				}

				sk, err := safekeeper.NewClusterLoglet(cfg)
				if err != nil {
					b.Fatalf("NewClusterLoglet: %v", err)
				}
				defer func() { _ = sk.Close() }()

				if _, err := sk.WaitLeader(ctx); err != nil {
					b.Fatalf("WaitLeader: %v", err)
				}
				// Warm up 1 write so election settles outside measurement.
				if _, err := sk.Append(ctx, replication.CommandEnvelope{
					Watermark: replication.Watermark{PartitionID: "bench-1n", Epoch: 1},
					Payload:   payload,
				}); err != nil {
					b.Fatalf("warmup Append: %v", err)
				}

				latencies := make([]time.Duration, b.N)
				env := replication.CommandEnvelope{
					Watermark: replication.Watermark{PartitionID: "bench-1n", Epoch: 1},
					Payload:   payload,
				}

				b.ReportAllocs()
				b.ResetTimer()
				startWall := time.Now()
				if concurrency == 1 {
					for i := 0; i < b.N; i++ {
						t0 := time.Now()
						if _, err := sk.Append(ctx, env); err != nil {
							b.Fatalf("Append %d: %v", i, err)
						}
						latencies[i] = time.Since(t0)
					}
				} else {
					var next atomic.Int64
					var errOnce sync.Once
					var firstErr error
					var wg sync.WaitGroup
					wg.Add(concurrency)
					for w := 0; w < concurrency; w++ {
						go func() {
							defer wg.Done()
							for {
								idx := next.Add(1) - 1
								if idx >= int64(b.N) {
									return
								}
								t0 := time.Now()
								if _, err := sk.Append(ctx, env); err != nil {
									errOnce.Do(func() { firstErr = err })
									return
								}
								latencies[idx] = time.Since(t0)
							}
						}()
					}
					wg.Wait()
					if firstErr != nil {
						b.Fatalf("Append: %v", firstErr)
					}
				}
				wallElapsed := time.Since(startWall)
				b.StopTimer()

				if len(latencies) > 0 {
					slices.Sort(latencies)
					p50 := latencies[(len(latencies)-1)*50/100]
					p99 := latencies[(len(latencies)-1)*99/100]
					b.ReportMetric(float64(p50)/float64(time.Millisecond), "p50-ms")
					b.ReportMetric(float64(p99)/float64(time.Millisecond), "p99-ms")
					if wallElapsed > 0 {
						b.ReportMetric(float64(b.N)/wallElapsed.Seconds(), "ops/s")
					}
				}
			})
		}
	}
}

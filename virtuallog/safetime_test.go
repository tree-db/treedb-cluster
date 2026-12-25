package virtuallog_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/loglet/safekeeper"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

type safeTimeKVPayload struct {
	Key string `json:"k"`
	Val string `json:"v"`
}

func safeTimeKVApply(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
	var p safeTimeKVPayload
	if err := json.Unmarshal(env.Payload, &p); err != nil {
		return nil, err
	}
	return []byte(p.Val), batch.Set([]byte(p.Key), []byte(p.Val))
}

func encodeSafeTimeKV(k, v string) []byte {
	b, _ := json.Marshal(safeTimeKVPayload{Key: k, Val: v})
	return b
}

// countingSafeTimeLoglet wraps a real safekeeper.Loglet so tests can prove
// ReadBoundedStaleness issues ZERO LinearizableWatermark (ReadIndex) RPCs on
// caught-up followers, and can simulate network partitions severing the
// follower's SafeTime / ReadIndex reachability.
type countingSafeTimeLoglet struct {
	*safekeeper.Loglet
	linearizableCalls atomic.Int64
	blockLinearizable atomic.Bool
	freezeSafeTime    atomic.Bool
	frozenFrontier    atomic.Pointer[virtuallog.SafeTimeFrontier]
}

func (c *countingSafeTimeLoglet) LinearizableWatermark(ctx context.Context) (replication.Watermark, error) {
	c.linearizableCalls.Add(1)
	if c.blockLinearizable.Load() {
		return replication.Watermark{}, errors.New("simulated ReadIndex link severed")
	}
	return c.Loglet.LinearizableWatermark(ctx)
}

func (c *countingSafeTimeLoglet) SafeTimeFrontier() virtuallog.SafeTimeFrontier {
	if c.freezeSafeTime.Load() {
		if p := c.frozenFrontier.Load(); p != nil {
			return *p
		}
		return virtuallog.SafeTimeFrontier{}
	}
	f := c.Loglet.SafeTimeFrontier()
	c.frozenFrontier.Store(&f)
	return f
}

func TestReadConsistencyStringIncludesBoundedStaleness(t *testing.T) {
	if got := virtuallog.ReadBoundedStaleness.String(); got != "bounded_staleness" {
		t.Fatalf("ReadBoundedStaleness.String() = %q, want %q", got, "bounded_staleness")
	}
}

func TestFollowerRead_BoundedStalenessZeroLeaderRPCs(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Create a 3-node Safekeeper quorum with Closed-Timestamp emission enabled.
	tr := safekeeper.NewMemoryTransport(1)
	sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:         "p-safetime",
		Epoch:               1,
		NodeIDs:             []uint64{1, 2, 3},
		TickInterval:        5 * time.Millisecond,
		ElectionTick:        10,
		HeartbeatTick:       1,
		QuiesceIdleTicks:    -1, // keep heartbeats flowing for closed-timestamp updates
		Transport:           tr,
		SafeTimeCloseWindow: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet: %v", err)
	}
	defer func() { _ = sk.Close() }()

	if _, err := sk.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}

	wrapped := &countingSafeTimeLoglet{Loglet: sk}

	primary, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            "p-safetime",
		OwnerID:                "primary-1",
		DBDir:                  filepath.Join(t.TempDir(), "primary"),
		Loglet:                 sk,
		ApplyFunc:              safeTimeKVApply,
		AllowNoSnapshotBackend: true,
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost: %v", err)
	}
	defer func() { _ = primary.CloseLocalOnly() }()

	follower, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            "p-safetime",
		OwnerID:                "follower-1",
		DBDir:                  filepath.Join(t.TempDir(), "follower"),
		Loglet:                 wrapped,
		ApplyFunc:              safeTimeKVApply,
		AllowNoSnapshotBackend: true,
	}, virtuallog.ReplicaOptions{
		PollInterval:     5 * time.Millisecond,
		AutoStartTailing: true,
	})
	if err != nil {
		t.Fatalf("OpenReplicaHost: %v", err)
	}
	defer func() { _ = follower.CloseLocalOnly() }()

	// Write keys on primary.
	var lastWM replication.Watermark
	for i := 0; i < 5; i++ {
		res, err := primary.Propose(ctx, fmt.Sprintf("k-%d", i), encodeSafeTimeKV(fmt.Sprintf("k-%d", i), fmt.Sprintf("v-%d", i)), nil)
		if err != nil {
			t.Fatalf("Propose %d: %v", i, err)
		}
		lastWM = res.Watermark
	}

	// Wait until follower's local SafeTime advances past the closed-timestamp tick
	// and has applied all 5 writes (up to lastWM.Index, which includes bootstrap
	// Raft conf-change + leader no-op indices).
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if follower.SafeTimeUnixNano() > 0 && follower.AppliedIndex() >= lastWM.Index {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if follower.SafeTimeUnixNano() <= 0 || follower.AppliedIndex() < lastWM.Index {
		t.Fatalf("follower did not catch up (safeTime=%d appliedIndex=%d want>=%d)",
			follower.SafeTimeUnixNano(), follower.AppliedIndex(), lastWM.Index)
	}

	// Sever the follower -> leader ReadIndex link completely and verify
	// ReadBoundedStaleness succeeds locally with ZERO LinearizableWatermark RPCs!
	wrapped.blockLinearizable.Store(true)
	wrapped.linearizableCalls.Store(0)

	var gotVal string
	err = follower.Read(ctx, virtuallog.ReadOptions{
		Consistency:  virtuallog.ReadBoundedStaleness,
		MaxStaleness: 2 * time.Second,
	}, func(db *treedb.DB) error {
		v, gerr := db.Get([]byte("k-4"))
		if gerr != nil {
			return gerr
		}
		gotVal = string(v)
		return nil
	})
	if err != nil {
		t.Fatalf("ReadBoundedStaleness failed despite fresh SafeTime: %v", err)
	}
	if gotVal != "v-4" {
		t.Fatalf("ReadBoundedStaleness got %q, want %q", gotVal, "v-4")
	}
	if calls := wrapped.linearizableCalls.Load(); calls != 0 {
		t.Fatalf("ReadBoundedStaleness made %d LinearizableWatermark RPCs, want 0", calls)
	}

	// Now partition/freeze the follower's SafeTime frontier past MaxStaleness
	// and verify it fails closed (cannot serve stale data when ReadIndex is also severed).
	wrapped.freezeSafeTime.Store(true)
	time.Sleep(80 * time.Millisecond)

	staleCtx, staleCancel := context.WithTimeout(ctx, 120*time.Millisecond)
	defer staleCancel()
	err = follower.Read(staleCtx, virtuallog.ReadOptions{
		Consistency:  virtuallog.ReadBoundedStaleness,
		MaxStaleness: 30 * time.Millisecond,
	}, func(db *treedb.DB) error {
		return nil
	})
	if err == nil {
		t.Fatalf("expected ReadBoundedStaleness to fail closed when partitioned past MaxStaleness")
	}

	// Restore ReadIndex link (while SafeTime stays frozen) and verify it cleanly
	// falls back to ReadLinearizable instead of returning stale data.
	wrapped.blockLinearizable.Store(false)
	var fallbackVal string
	if err := follower.Read(ctx, virtuallog.ReadOptions{
		Consistency:  virtuallog.ReadBoundedStaleness,
		MaxStaleness: 30 * time.Millisecond,
	}, func(db *treedb.DB) error {
		v, gerr := db.Get([]byte("k-4"))
		if gerr != nil {
			return gerr
		}
		fallbackVal = string(v)
		return nil
	}); err != nil {
		t.Fatalf("ReadBoundedStaleness fallback to ReadLinearizable failed: %v", err)
	}
	if fallbackVal != "v-4" {
		t.Fatalf("fallback got %q, want %q", fallbackVal, "v-4")
	}
	if wrapped.linearizableCalls.Load() == 0 {
		t.Fatalf("expected fallback to invoke LinearizableWatermark when SafeTime lagged past MaxStaleness")
	}
}

func TestFollowerRead_BoundedStalenessAcrossDistinctNodeLoglets(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Start 3 distinct single-node Safekeeper Loglets sharing ONLY a Transport
	// so followers receive Closed Timestamps exclusively via Raft MsgHeartbeat
	// piggybacking (no shared Go struct / memory).
	tr := safekeeper.NewMemoryTransport(7)
	nodes := make([]*safekeeper.Loglet, 3)
	for i := 0; i < 3; i++ {
		id := uint64(i + 1)
		sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
			PartitionID:         "p-safetime-distinct",
			Epoch:               1,
			NodeIDs:             []uint64{1, 2, 3},
			LocalNodeID:         id,
			TickInterval:        5 * time.Millisecond,
			ElectionTick:        10,
			HeartbeatTick:       1,
			QuiesceIdleTicks:    -1,
			Transport:           tr,
			SafeTimeCloseWindow: 20 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewClusterLoglet node %d: %v", id, err)
		}
		nodes[i] = sk
		defer func(l *safekeeper.Loglet) { _ = l.Close() }(sk)
	}

	leaderID, err := nodes[0].WaitLeader(ctx)
	if err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}
	leaderSK := nodes[leaderID-1]
	followerID := (leaderID % 3) + 1
	followerSK := nodes[followerID-1]

	primary, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            "p-safetime-distinct",
		OwnerID:                "primary",
		DBDir:                  filepath.Join(t.TempDir(), "primary"),
		Loglet:                 leaderSK,
		ApplyFunc:              safeTimeKVApply,
		AllowNoSnapshotBackend: true,
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost: %v", err)
	}
	defer func() { _ = primary.CloseLocalOnly() }()

	follower, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            "p-safetime-distinct",
		OwnerID:                "follower",
		DBDir:                  filepath.Join(t.TempDir(), "follower"),
		Loglet:                 followerSK,
		ApplyFunc:              safeTimeKVApply,
		AllowNoSnapshotBackend: true,
	}, virtuallog.ReplicaOptions{
		PollInterval:     5 * time.Millisecond,
		AutoStartTailing: true,
	})
	if err != nil {
		t.Fatalf("OpenReplicaHost: %v", err)
	}
	defer func() { _ = follower.CloseLocalOnly() }()

	if _, err := primary.Propose(ctx, "k1", encodeSafeTimeKV("alpha", "one"), nil); err != nil {
		t.Fatalf("Propose: %v", err)
	}

	// Wait for the distinct follower node to learn SafeTime via MsgHeartbeat.
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		if follower.SafeTimeUnixNano() > 0 && follower.AppliedIndex() >= 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if follower.SafeTimeUnixNano() <= 0 {
		t.Fatalf("distinct follower node %d did not receive SafeTime via MsgHeartbeat", followerID)
	}

	// Now truly isolate the follower node at the Transport layer!
	// 1. A ReadBoundedStaleness within MaxStaleness MUST still succeed locally
	//    with zero network RPCs (even while isolated!).
	tr.Isolate(followerID)
	var got string
	if err := follower.Read(ctx, virtuallog.ReadOptions{
		Consistency:  virtuallog.ReadBoundedStaleness,
		MaxStaleness: 2 * time.Second,
	}, func(db *treedb.DB) error {
		v, gerr := db.Get([]byte("alpha"))
		if gerr != nil {
			return gerr
		}
		got = string(v)
		return nil
	}); err != nil {
		t.Fatalf("isolated follower ReadBoundedStaleness within MaxStaleness failed: %v", err)
	}
	if got != "one" {
		t.Fatalf("got %q, want %q", got, "one")
	}

	// 2. Once wall time advances past MaxStaleness while isolated, the follower
	//    MUST fail closed (SafeTime stops advancing + ReadLinearizable fallback
	//    cannot reach quorum).
	time.Sleep(80 * time.Millisecond)
	failCtx, failCancel := context.WithTimeout(ctx, 150*time.Millisecond)
	defer failCancel()
	if err := follower.Read(failCtx, virtuallog.ReadOptions{
		Consistency:  virtuallog.ReadBoundedStaleness,
		MaxStaleness: 30 * time.Millisecond,
	}, func(db *treedb.DB) error {
		return nil
	}); err == nil {
		t.Fatalf("expected isolated follower ReadBoundedStaleness to fail closed past MaxStaleness")
	}
	tr.Heal()
}

func TestFollowerRead_SafeTimeEdgeCases_SealedFutureAsOfZeroStalenessQuiesceAndFollowEpoch(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Use DEFAULT QuiesceIdleTicks (NOT -1) to verify quiescent WakeAll recovery!
	tr := safekeeper.NewMemoryTransport(11)
	sk1, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:         "p-edge-st",
		Epoch:               1,
		NodeIDs:             []uint64{1, 2, 3},
		TickInterval:        5 * time.Millisecond,
		ElectionTick:        8,
		HeartbeatTick:       1,
		Transport:           tr,
		SafeTimeCloseWindow: 15 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet epoch 1: %v", err)
	}
	defer func() { _ = sk1.Close() }()
	if _, err := sk1.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}

	wrapped := &countingSafeTimeLoglet{Loglet: sk1}
	primary, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            "p-edge-st",
		OwnerID:                "p1",
		DBDir:                  filepath.Join(t.TempDir(), "p1"),
		Loglet:                 sk1,
		ApplyFunc:              safeTimeKVApply,
		AllowNoSnapshotBackend: true,
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost: %v", err)
	}
	defer func() { _ = primary.CloseLocalOnly() }()

	follower, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            "p-edge-st",
		OwnerID:                "f1",
		DBDir:                  filepath.Join(t.TempDir(), "f1"),
		Loglet:                 wrapped,
		ApplyFunc:              safeTimeKVApply,
		AllowNoSnapshotBackend: true,
	}, virtuallog.ReplicaOptions{
		PollInterval:     5 * time.Millisecond,
		AutoStartTailing: true,
	})
	if err != nil {
		t.Fatalf("OpenReplicaHost: %v", err)
	}
	defer func() { _ = follower.CloseLocalOnly() }()

	res, err := primary.Propose(ctx, "k0", encodeSafeTimeKV("k", "v0"), nil)
	if err != nil {
		t.Fatalf("Propose: %v", err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if follower.SafeTimeUnixNano() > 0 && follower.AppliedIndex() >= res.Watermark.Index {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if follower.SafeTimeUnixNano() <= 0 {
		t.Fatalf("expected positive SafeTime on follower")
	}

	// 1. MaxStaleness == 0 && AsOfUnixNano == 0 short-circuits directly to ReadLinearizable.
	wrapped.linearizableCalls.Store(0)
	if err := follower.Read(ctx, virtuallog.ReadOptions{
		Consistency: virtuallog.ReadBoundedStaleness,
	}, func(db *treedb.DB) error { return nil }); err != nil {
		t.Fatalf("zero-staleness ReadBoundedStaleness: %v", err)
	}
	if wrapped.linearizableCalls.Load() == 0 {
		t.Fatalf("expected MaxStaleness==0 to short-circuit to ReadLinearizable")
	}

	// 2. Future AsOfUnixNano MUST fail closed (never fall back to ReadLinearizable at Now).
	futureCtx, futureCancel := context.WithTimeout(ctx, 60*time.Millisecond)
	defer futureCancel()
	wrapped.linearizableCalls.Store(0)
	err = follower.Read(futureCtx, virtuallog.ReadOptions{
		Consistency:  virtuallog.ReadBoundedStaleness,
		AsOfUnixNano: time.Now().Add(10 * time.Second).UnixNano(),
	}, func(db *treedb.DB) error { return nil })
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("future AsOfUnixNano err = %v, want context.DeadlineExceeded", err)
	}
	if wrapped.linearizableCalls.Load() != 0 {
		t.Fatalf("future AsOfUnixNano must not fall back to ReadLinearizable before Now >= AsOfUnixNano")
	}

	// 3. Quiescent WakeAll: wait past default quiesce (24 ticks * 5ms = 120ms)
	//    and confirm ReadBoundedStaleness wakes the group cleanly.
	time.Sleep(200 * time.Millisecond)
	if err := follower.Read(ctx, virtuallog.ReadOptions{
		Consistency:  virtuallog.ReadBoundedStaleness,
		MaxStaleness: 80 * time.Millisecond,
	}, func(db *treedb.DB) error {
		v, gerr := db.Get([]byte("k"))
		if gerr != nil || string(v) != "v0" {
			return fmt.Errorf("unexpected value %q err=%v", string(v), gerr)
		}
		return nil
	}); err != nil {
		t.Fatalf("quiesced ReadBoundedStaleness failed: %v", err)
	}

	// 4. Sealed epoch fast-path rejection: once VirtualLog is sealed, even a
	//    generous MaxStaleness MUST fail closed with ErrEpochSealed!
	if _, err := follower.VirtualLog().Seal(ctx); err != nil {
		t.Fatalf("VirtualLog.Seal: %v", err)
	}
	err = follower.Read(ctx, virtuallog.ReadOptions{
		Consistency:  virtuallog.ReadBoundedStaleness,
		MaxStaleness: 10 * time.Second,
	}, func(db *treedb.DB) error { return nil })
	if !errors.Is(err, virtuallog.ErrEpochSealed) {
		t.Fatalf("sealed epoch ReadBoundedStaleness err = %v, want ErrEpochSealed", err)
	}

	// 5. Cross-epoch FollowEpoch isolation: epoch 1 SafeTime MUST NOT leak into epoch 2.
	tr2 := safekeeper.NewMemoryTransport(22)
	sk2, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:         "p-edge-st",
		Epoch:               2,
		NodeIDs:             []uint64{1, 2, 3},
		TickInterval:        5 * time.Millisecond,
		ElectionTick:        8,
		HeartbeatTick:       1,
		Transport:           tr2,
		SafeTimeCloseWindow: 15 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet epoch 2: %v", err)
	}
	defer func() { _ = sk2.Close() }()
	if _, err := sk2.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader epoch 2: %v", err)
	}
	wrapped2 := &countingSafeTimeLoglet{Loglet: sk2}
	wrapped2.freezeSafeTime.Store(true) // keep epoch 2 SafeTime frozen at 0!
	if err := follower.FollowEpoch(ctx, wrapped2); err != nil {
		t.Fatalf("FollowEpoch(epoch 2): %v", err)
	}
	if st := follower.SafeTimeUnixNano(); st != 0 {
		t.Fatalf("epoch 1 SafeTime leaked into epoch 2 after FollowEpoch: got %d, want 0", st)
	}
}

func TestFollowerRead_BoundedStalenessPreservesWildcardMinIndex(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	tr := safekeeper.NewMemoryTransport(33)
	sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:         "p-wildcard-minidx",
		Epoch:               1,
		NodeIDs:             []uint64{1, 2, 3},
		TickInterval:        5 * time.Millisecond,
		ElectionTick:        8,
		HeartbeatTick:       1,
		QuiesceIdleTicks:    -1,
		Transport:           tr,
		SafeTimeCloseWindow: 15 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet: %v", err)
	}
	defer func() { _ = sk.Close() }()
	if _, err := sk.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}

	primary, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            "p-wildcard-minidx",
		OwnerID:                "p1",
		DBDir:                  filepath.Join(t.TempDir(), "p1"),
		Loglet:                 sk,
		ApplyFunc:              safeTimeKVApply,
		AllowNoSnapshotBackend: true,
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost: %v", err)
	}
	defer func() { _ = primary.CloseLocalOnly() }()

	// Open follower WITHOUT background tailing so we control its local applied index.
	follower, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            "p-wildcard-minidx",
		OwnerID:                "f1",
		DBDir:                  filepath.Join(t.TempDir(), "f1"),
		Loglet:                 sk,
		ApplyFunc:              safeTimeKVApply,
		AllowNoSnapshotBackend: true,
	}, virtuallog.ReplicaOptions{
		AutoStartTailing: false,
	})
	if err != nil {
		t.Fatalf("OpenReplicaHost: %v", err)
	}
	defer func() { _ = follower.CloseLocalOnly() }()

	res1, err := primary.Propose(ctx, "w1", encodeSafeTimeKV("k", "v1"), nil)
	if err != nil {
		t.Fatalf("Propose 1: %v", err)
	}
	// Sync follower to w1 and let SafeTime advance on epoch 1.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := follower.SyncOnce(ctx); err != nil {
			t.Fatalf("SyncOnce: %v", err)
		}
		if follower.SafeTimeUnixNano() > 0 && follower.AppliedIndex() >= res1.Watermark.Index {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if follower.SafeTimeUnixNano() <= 0 {
		t.Fatalf("expected positive SafeTime on follower")
	}

	// Write w2 on primary (follower has NOT synced w2 yet, though its SafeTime is fresh!).
	res2, err := primary.Propose(ctx, "w2", encodeSafeTimeKV("k", "v2"), nil)
	if err != nil {
		t.Fatalf("Propose 2: %v", err)
	}
	if follower.AppliedIndex() >= res2.Watermark.Index {
		t.Fatalf("expected follower index %d < res2 index %d before Read", follower.AppliedIndex(), res2.Watermark.Index)
	}

	// ReadBoundedStaleness with wildcard MinEpoch: 0 and MinIndex: res2.Watermark.Index
	// MUST NOT serve stale "v1" from the SafeTime fast path; it must wait/sync to res2!
	var got string
	if err := follower.Read(ctx, virtuallog.ReadOptions{
		Consistency:  virtuallog.ReadBoundedStaleness,
		MaxStaleness: 5 * time.Second,
		MinEpoch:     0,
		MinIndex:     res2.Watermark.Index,
	}, func(db *treedb.DB) error {
		v, gerr := db.Get([]byte("k"))
		if gerr != nil {
			return gerr
		}
		got = string(v)
		return nil
	}); err != nil {
		t.Fatalf("ReadBoundedStaleness(MinEpoch=0, MinIndex=%d): %v", res2.Watermark.Index, err)
	}
	if got != "v2" {
		t.Fatalf("wildcard MinIndex was dropped on SafeTime fast path! got %q, want %q", got, "v2")
	}
}

func BenchmarkFollowerRead_SafeTimeFastPath(b *testing.B) {
	ctx := context.Background()
	tr := safekeeper.NewMemoryTransport(1)
	sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:         "p-bench-st",
		Epoch:               1,
		NodeIDs:             []uint64{1, 2, 3},
		TickInterval:        5 * time.Millisecond,
		ElectionTick:        10,
		HeartbeatTick:       1,
		QuiesceIdleTicks:    -1,
		Transport:           tr,
		SafeTimeCloseWindow: 10 * time.Millisecond,
	})
	if err != nil {
		b.Fatalf("NewClusterLoglet: %v", err)
	}
	defer func() { _ = sk.Close() }()
	if _, err := sk.WaitLeader(ctx); err != nil {
		b.Fatalf("WaitLeader: %v", err)
	}

	primary, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            "p-bench-st",
		OwnerID:                "p1",
		DBDir:                  filepath.Join(b.TempDir(), "p"),
		Loglet:                 sk,
		ApplyFunc:              safeTimeKVApply,
		AllowNoSnapshotBackend: true,
	})
	if err != nil {
		b.Fatalf("primary: %v", err)
	}
	defer func() { _ = primary.CloseLocalOnly() }()
	if _, err := primary.Propose(ctx, "seed", encodeSafeTimeKV("hot", "value"), nil); err != nil {
		b.Fatalf("Propose: %v", err)
	}

	follower, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            "p-bench-st",
		OwnerID:                "f1",
		DBDir:                  filepath.Join(b.TempDir(), "f"),
		Loglet:                 sk,
		ApplyFunc:              safeTimeKVApply,
		AllowNoSnapshotBackend: true,
	}, virtuallog.ReplicaOptions{
		PollInterval:     5 * time.Millisecond,
		AutoStartTailing: true,
	})
	if err != nil {
		b.Fatalf("follower: %v", err)
	}
	defer func() { _ = follower.CloseLocalOnly() }()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if follower.SafeTimeUnixNano() > 0 && follower.AppliedIndex() >= 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	b.Run("SafeTimeCheckAtomic", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if follower.SafeTimeUnixNano() <= 0 {
				b.Fatal("expected positive safeTime")
			}
		}
	})

	b.Run("ReadBoundedStaleness_Local", func(b *testing.B) {
		b.ReportAllocs()
		opts := virtuallog.ReadOptions{
			Consistency:  virtuallog.ReadBoundedStaleness,
			MaxStaleness: 5 * time.Second,
		}
		for i := 0; i < b.N; i++ {
			if err := follower.Read(ctx, opts, func(db *treedb.DB) error {
				_, err := db.Get([]byte("hot"))
				return err
			}); err != nil {
				b.Fatalf("ReadBoundedStaleness: %v", err)
			}
		}
	})

	b.Run("ReadLinearizable_ReadIndex", func(b *testing.B) {
		b.ReportAllocs()
		opts := virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}
		for i := 0; i < b.N; i++ {
			if err := follower.Read(ctx, opts, func(db *treedb.DB) error {
				_, err := db.Get([]byte("hot"))
				return err
			}); err != nil {
				b.Fatalf("ReadLinearizable: %v", err)
			}
		}
	})
}

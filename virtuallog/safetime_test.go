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

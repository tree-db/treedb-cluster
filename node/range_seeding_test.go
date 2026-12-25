package node

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/objstore"

	"github.com/tree-db/treedb-distributed/rangedir"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

func TestSelectStagingCandidate_PrefersCaughtUpFollower(t *testing.T) {
	t.Parallel()

	dummy := &virtuallog.PartitionHost{}
	candidates := []StagingCandidate{
		{NodeID: 1, Host: dummy, IsLeader: true, Healthy: true, AppliedIndex: 1000},
		{NodeID: 2, Host: dummy, IsLeader: false, Healthy: true, AppliedIndex: 990},
		{NodeID: 3, Host: dummy, IsLeader: false, Healthy: true, AppliedIndex: 998},
	}

	// Must pick caught-up follower with highest AppliedIndex (Node 3), NEVER leader (Node 1).
	picked, ok := SelectStagingCandidate(candidates, 64, true)
	if !ok || picked.NodeID != 3 || picked.IsLeader {
		t.Fatalf("expected follower node 3, got ok=%v picked=%+v", ok, picked)
	}

	// When all followers are lagging beyond maxFollowerLag, fall back to leader if allowed.
	lagging := []StagingCandidate{
		{NodeID: 1, Host: dummy, IsLeader: true, Healthy: true, AppliedIndex: 1000},
		{NodeID: 2, Host: dummy, IsLeader: false, Healthy: true, AppliedIndex: 800},
	}
	picked, ok = SelectStagingCandidate(lagging, 64, true)
	if !ok || picked.NodeID != 1 || !picked.IsLeader {
		t.Fatalf("expected primary fallback node 1 when followers lag, got ok=%v picked=%+v", ok, picked)
	}

	// When allowPrimaryFallback is false and followers lag, pick nothing.
	if _, ok := SelectStagingCandidate(lagging, 64, false); ok {
		t.Fatalf("expected no candidate when followers lag and primary fallback is disabled")
	}

	// Overflow check: maxFollowerLag == math.MaxUint64 must not wrap around.
	picked, ok = SelectStagingCandidate(lagging, math.MaxUint64, false)
	if !ok || picked.NodeID != 2 || picked.IsLeader {
		t.Fatalf("expected follower node 2 when maxFollowerLag=MaxUint64, got ok=%v picked=%+v", ok, picked)
	}
}

func TestRangeSeeder_RemoveAndRemountRefreshesSourceAndStagedState(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	desc := rangedir.RangeDescriptor{
		RangeID:        1,
		StartKey:       []byte("a"),
		EndKey:         []byte("z"),
		RangeEpoch:     1,
		ConsensusEpoch: 1,
		Voters:         []uint64{1},
	}

	rmLeader, err := NewRangeManager(ctx, RangeManagerConfig{
		NodeID:           1,
		OwnerID:          "leader-1",
		DataDir:          filepath.Join(t.TempDir(), "l1"),
		RaftAddr:         "127.0.0.1:0",
		P2PStreamAddr:    "127.0.0.1:0",
		EngineWorkers:    2,
		ApplyFuncFactory: makeRangeTestApplyFunc,
		CanBatchApply:    canBatchKVCommand,
	})
	if err != nil {
		t.Fatalf("NewRangeManager leader: %v", err)
	}
	defer func() { _ = rmLeader.Close() }()
	if _, err := rmLeader.MountRange(ctx, MountRangeConfig{Descriptor: desc, Role: virtuallog.RolePrimary}); err != nil {
		t.Fatalf("mount leader range: %v", err)
	}
	for i := 0; i < 10; i++ {
		payload, _ := encodeKVCommand(kvOpPut, fmt.Sprintf("a/k-%02d", i), []byte(fmt.Sprintf("v-%02d", i)))
		if _, err := rmLeader.Host(1).Propose(ctx, fmt.Sprintf("p-%d", i), payload, nil); err != nil {
			t.Fatalf("propose %d: %v", i, err)
		}
	}

	backend := &failing503Backend{MemoryBackend: objstore.NewMemoryBackend()}
	leaderSeeder, err := NewRangeSeeder(RangeSeederConfig{
		Manager: rmLeader,
		Backend: backend,
		Prefix:  "remount-test",
	})
	if err != nil {
		t.Fatalf("NewRangeSeeder leader: %v", err)
	}
	defer func() { _ = leaderSeeder.Close() }()
	if _, staged, err := leaderSeeder.StageRangeOnce(ctx, 1); err != nil || !staged {
		t.Fatalf("stage leader range: staged=%v err=%v", staged, err)
	}

	rmJoiner, err := NewRangeManager(ctx, RangeManagerConfig{
		NodeID:           2,
		OwnerID:          "joiner-2",
		DataDir:          filepath.Join(t.TempDir(), "j2"),
		RaftAddr:         "127.0.0.1:0",
		P2PStreamAddr:    "127.0.0.1:0",
		EngineWorkers:    2,
		ApplyFuncFactory: makeRangeTestApplyFunc,
		CanBatchApply:    canBatchKVCommand,
	})
	if err != nil {
		t.Fatalf("NewRangeManager joiner: %v", err)
	}
	defer func() { _ = rmJoiner.Close() }()
	rmJoiner.SetPeerAddr(1, rmLeader.RaftAddr(), rmLeader.StreamAddr())

	joinerDesc := desc.Clone()
	joinerDesc.Voters = []uint64{2}
	if _, err := rmJoiner.MountRange(ctx, MountRangeConfig{
		Descriptor:       joinerDesc,
		Role:             virtuallog.RoleFollower,
		AutoStartTailing: false,
	}); err != nil {
		t.Fatalf("initial mount joiner: %v", err)
	}

	joinerSeeder, err := NewRangeSeeder(RangeSeederConfig{
		Manager:        rmJoiner,
		Backend:        backend,
		Prefix:         "remount-test",
		MaxRetries:     1,
		RetryBaseDelay: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewRangeSeeder joiner: %v", err)
	}
	defer func() { _ = joinerSeeder.Close() }()

	oldSrc, err := joinerSeeder.AttachRange(1)
	if err != nil || oldSrc == nil {
		t.Fatalf("initial AttachRange: src=%v err=%v", oldSrc, err)
	}

	// RemoveRange + re-MountRange creates a brand-new PartitionHost & P2PRangeStreamClient.
	if err := rmJoiner.RemoveRange(ctx, 1); err != nil {
		t.Fatalf("RemoveRange: %v", err)
	}
	if _, err := rmJoiner.MountRange(ctx, MountRangeConfig{
		Descriptor:       joinerDesc,
		Role:             virtuallog.RoleFollower,
		AutoStartTailing: false,
	}); err != nil {
		t.Fatalf("re-MountRange: %v", err)
	}

	// SnapshotSource MUST NOT return the stale source from the removed PartitionHost!
	if stale := joinerSeeder.SnapshotSource(1); stale != nil {
		t.Fatalf("expected SnapshotSource(1) == nil after RemoveRange + re-MountRange, got %p", stale)
	}

	// Force S3 503 so HydrateRange MUST re-attach a fresh ObjStoreRangeSnapshotSource
	// bound to the NEW PartitionHost/streamClient and fall back to P2P cleanly!
	backend.fail503.Store(true)
	out, err := joinerSeeder.HydrateRange(ctx, 1)
	if err != nil {
		t.Fatalf("HydrateRange after remount: %v", err)
	}
	if out.Source != HydrateSourceP2P {
		t.Fatalf("expected HydrateSourceP2P after remount under 503, got %s", out.Source)
	}
	newSrc := joinerSeeder.SnapshotSource(1)
	if newSrc == nil || newSrc == oldSrc {
		t.Fatalf("expected fresh ObjStoreRangeSnapshotSource after remount (old=%p new=%p)", oldSrc, newSrc)
	}
	if got, gerr := rmJoiner.DB().Get([]byte("a/k-09")); gerr != nil || string(got) != "v-09" {
		t.Fatalf("remounted joiner missing a/k-09: got=%q err=%v", string(got), gerr)
	}
}

type failing503Backend struct {
	*objstore.MemoryBackend
	fail503 atomic.Bool
}

func (b *failing503Backend) Get(ctx context.Context, key string) ([]byte, error) {
	if b.fail503.Load() {
		return nil, errors.New("s3: 503 Service Unavailable")
	}
	return b.MemoryBackend.Get(ctx, key)
}

func (b *failing503Backend) GetWithETag(ctx context.Context, key string) ([]byte, string, error) {
	if b.fail503.Load() {
		return nil, "", errors.New("s3: 503 Service Unavailable")
	}
	return b.MemoryBackend.GetWithETag(ctx, key)
}

func TestRangeSeeder_OffLeaderStageHydrateAndP2PFallback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	desc := rangedir.RangeDescriptor{
		RangeID:        1,
		StartKey:       []byte("a"),
		EndKey:         []byte("z"),
		RangeEpoch:     1,
		ConsensusEpoch: 1,
		Voters:         []uint64{1, 2, 3},
	}

	rms := make([]*RangeManager, 3)
	for i := 0; i < 3; i++ {
		rm, err := NewRangeManager(ctx, RangeManagerConfig{
			NodeID:           uint64(i + 1),
			OwnerID:          fmt.Sprintf("node-%d", i+1),
			DataDir:          filepath.Join(t.TempDir(), fmt.Sprintf("n%d", i+1)),
			RaftAddr:         "127.0.0.1:0",
			P2PStreamAddr:    "127.0.0.1:0",
			EngineWorkers:    2,
			TickInterval:     10 * time.Millisecond,
			ElectionTick:     8,
			HeartbeatTick:    1,
			PollInterval:     15 * time.Millisecond,
			ApplyFuncFactory: makeRangeTestApplyFunc,
			CanBatchApply:    canBatchKVCommand,
		})
		if err != nil {
			t.Fatalf("NewRangeManager %d: %v", i+1, err)
		}
		rms[i] = rm
	}
	defer func() {
		for _, rm := range rms {
			if rm != nil {
				_ = rm.Close()
			}
		}
	}()

	for i, rm := range rms {
		for j, peer := range rms {
			if i != j {
				rm.SetPeerAddr(uint64(j+1), peer.RaftAddr(), peer.StreamAddr())
			}
		}
	}

	var mountWG sync.WaitGroup
	mountErrs := make(chan error, 3)
	for i, rm := range rms {
		role := virtuallog.RoleFollower
		if i == 0 {
			role = virtuallog.RolePrimary
		}
		mountWG.Add(1)
		go func(idx int, mgr *RangeManager, r virtuallog.Role) {
			defer mountWG.Done()
			if _, err := mgr.MountRange(ctx, MountRangeConfig{
				Descriptor:       desc,
				Role:             r,
				AutoStartTailing: r == virtuallog.RoleFollower,
			}); err != nil {
				mountErrs <- fmt.Errorf("node %d mount: %w", idx+1, err)
			}
		}(i, rm, role)
	}
	mountWG.Wait()
	close(mountErrs)
	for err := range mountErrs {
		t.Fatalf("%v", err)
	}

	// Write 80 keys on Node 1 (leader).
	h1 := rms[0].Host(1)
	var lastIdx uint64
	for i := 0; i < 80; i++ {
		k := fmt.Sprintf("a/key-%03d", i)
		v := fmt.Sprintf("val-%03d-%s", i, strings.Repeat("v", 512))
		payload, err := encodeKVCommand(kvOpPut, k, []byte(v))
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		res, err := h1.Propose(ctx, fmt.Sprintf("seed-%d", i), payload, nil)
		if err != nil {
			t.Fatalf("propose %d: %v", i, err)
		}
		lastIdx = res.Watermark.Index
	}

	// Wait for follower Node 2 to catch up.
	if err := rms[1].Host(1).Read(ctx, virtuallog.ReadOptions{
		Consistency: virtuallog.ReadSession,
		MinEpoch:    1,
		MinIndex:    lastIdx,
	}, func(*treedb.DB) error { return nil }); err != nil {
		t.Fatalf("follower node 2 catch up: %v", err)
	}

	backend := &failing503Backend{MemoryBackend: objstore.NewMemoryBackend()}

	// Leader seeder defers staging when a caught-up follower exists.
	leaderSeeder, err := NewRangeSeeder(RangeSeederConfig{
		Manager: rms[0],
		Backend: backend,
		Prefix:  "seeder-cluster",
		HasCaughtUpFollower: func(context.Context, rangedir.RangeID, uint64) bool {
			return true
		},
	})
	if err != nil {
		t.Fatalf("NewRangeSeeder leader: %v", err)
	}
	defer func() { _ = leaderSeeder.Close() }()
	if _, staged, err := leaderSeeder.StageRangeOnce(ctx, 1); err != nil || staged {
		t.Fatalf("expected leader seeder to defer to caught-up follower, got staged=%v err=%v", staged, err)
	}

	// Follower Node 2 stages the range snapshot off-leader.
	followerSeeder, err := NewRangeSeeder(RangeSeederConfig{
		Manager:          rms[1],
		Backend:          backend,
		Prefix:           "seeder-cluster",
		TargetChunkBytes: 8 << 10,
	})
	if err != nil {
		t.Fatalf("NewRangeSeeder follower: %v", err)
	}
	defer func() { _ = followerSeeder.Close() }()
	res, staged, err := followerSeeder.StageRangeOnce(ctx, 1)
	if err != nil || !staged || res == nil {
		t.Fatalf("follower StageRangeOnce: staged=%v err=%v", staged, err)
	}

	// Boot Node 4 (with S3 enabled) -> must hydrate from S3/R2 with 0 leader P2P streams!
	rm4, err := NewRangeManager(ctx, RangeManagerConfig{
		NodeID:           4,
		OwnerID:          "node-4",
		DataDir:          filepath.Join(t.TempDir(), "n4"),
		RaftAddr:         "127.0.0.1:0",
		P2PStreamAddr:    "127.0.0.1:0",
		EngineWorkers:    2,
		TickInterval:     10 * time.Millisecond,
		ElectionTick:     8,
		HeartbeatTick:    1,
		PollInterval:     15 * time.Millisecond,
		ApplyFuncFactory: makeRangeTestApplyFunc,
		CanBatchApply:    canBatchKVCommand,
	})
	if err != nil {
		t.Fatalf("NewRangeManager node 4: %v", err)
	}
	defer func() { _ = rm4.Close() }()
	rm4.SetPeerAddr(1, rms[0].RaftAddr(), rms[0].StreamAddr())
	if _, err := rm4.MountRange(ctx, MountRangeConfig{
		Descriptor: rangedir.RangeDescriptor{
			RangeID:        1,
			StartKey:       []byte("a"),
			EndKey:         []byte("z"),
			RangeEpoch:     1,
			ConsensusEpoch: 1,
			Voters:         []uint64{4},
		},
		Role:             virtuallog.RoleFollower,
		AutoStartTailing: false,
	}); err != nil {
		t.Fatalf("mount range on node 4: %v", err)
	}

	seeder4, err := NewRangeSeeder(RangeSeederConfig{
		Manager:            rm4,
		Backend:            backend,
		Prefix:             "seeder-cluster",
		HydrateConcurrency: 8,
		MaxRetries:         2,
		RetryBaseDelay:     5 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewRangeSeeder node 4: %v", err)
	}
	defer func() { _ = seeder4.Close() }()

	outcome, err := seeder4.HydrateRange(ctx, 1)
	if err != nil {
		t.Fatalf("node 4 HydrateRange (S3): %v", err)
	}
	if outcome.Source != HydrateSourceObjStore {
		t.Fatalf("expected HydrateSourceObjStore, got %s", outcome.Source)
	}
	if rms[0].StreamsServed() != 0 {
		t.Fatalf("expected 0 leader P2P streams served during S3 hydration, got %d", rms[0].StreamsServed())
	}
	if got, gerr := rm4.DB().Get([]byte("a/key-079")); gerr != nil || !strings.HasPrefix(string(got), "val-079-") {
		t.Fatalf("node 4 missing a/key-079 after S3 hydration: got=%q err=%v", string(got), gerr)
	}

	// Boot Node 5 with S3 returning 503 -> must automatically fall back to M2-3 P2P TCP!
	backend.fail503.Store(true)
	rm5, err := NewRangeManager(ctx, RangeManagerConfig{
		NodeID:           5,
		OwnerID:          "node-5",
		DataDir:          filepath.Join(t.TempDir(), "n5"),
		RaftAddr:         "127.0.0.1:0",
		P2PStreamAddr:    "127.0.0.1:0",
		EngineWorkers:    2,
		TickInterval:     10 * time.Millisecond,
		ElectionTick:     8,
		HeartbeatTick:    1,
		PollInterval:     15 * time.Millisecond,
		ApplyFuncFactory: makeRangeTestApplyFunc,
		CanBatchApply:    canBatchKVCommand,
	})
	if err != nil {
		t.Fatalf("NewRangeManager node 5: %v", err)
	}
	defer func() { _ = rm5.Close() }()
	rm5.SetPeerAddr(1, rms[0].RaftAddr(), rms[0].StreamAddr())
	if _, err := rm5.MountRange(ctx, MountRangeConfig{
		Descriptor: rangedir.RangeDescriptor{
			RangeID:        1,
			StartKey:       []byte("a"),
			EndKey:         []byte("z"),
			RangeEpoch:     1,
			ConsensusEpoch: 1,
			Voters:         []uint64{5},
		},
		Role:             virtuallog.RoleFollower,
		AutoStartTailing: false,
	}); err != nil {
		t.Fatalf("mount range on node 5: %v", err)
	}
	seeder5, err := NewRangeSeeder(RangeSeederConfig{
		Manager:        rm5,
		Backend:        backend,
		Prefix:         "seeder-cluster",
		MaxRetries:     1,
		RetryBaseDelay: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewRangeSeeder node 5: %v", err)
	}
	defer func() { _ = seeder5.Close() }()
	outcome5, err := seeder5.HydrateRange(ctx, 1)
	if err != nil {
		t.Fatalf("node 5 HydrateRange (503 -> P2P fallback): %v", err)
	}
	if outcome5.Source != HydrateSourceP2P {
		t.Fatalf("expected HydrateSourceP2P fallback during 503 outage, got %s", outcome5.Source)
	}
	if rms[0].StreamsServed() != 1 {
		t.Fatalf("expected 1 leader P2P stream served on 503 fallback, got %d", rms[0].StreamsServed())
	}
	if got, gerr := rm5.DB().Get([]byte("a/key-079")); gerr != nil || !strings.HasPrefix(string(got), "val-079-") {
		t.Fatalf("node 5 missing a/key-079 after P2P fallback: got=%q err=%v", string(got), gerr)
	}
}

// TestHelper_M2_5_JoinerSubprocess is invoked as an isolated child OS process
// by BenchmarkM2_5_Hydrate4Replicas_P2PVsObjStore so joining replicas' DB
// writes and Go GC do not share heap/scheduler state with the OLTP leader.
func TestHelper_M2_5_JoinerSubprocess(t *testing.T) {
	if os.Getenv("TREEDB_M2_5_JOINER_HELPER") != "1" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	nodeID, err := strconv.ParseUint(os.Getenv("TREEDB_M2_5_NODE_ID"), 10, 64)
	if err != nil {
		t.Fatalf("parse node id: %v", err)
	}
	dataDir := os.Getenv("TREEDB_M2_5_DATA_DIR")
	leaderRaft := os.Getenv("TREEDB_M2_5_LEADER_RAFT")
	leaderStream := os.Getenv("TREEDB_M2_5_LEADER_STREAM")
	objDir := os.Getenv("TREEDB_M2_5_OBJ_DIR")

	rm, err := NewRangeManager(ctx, RangeManagerConfig{
		NodeID:           nodeID,
		OwnerID:          fmt.Sprintf("joiner-%d", nodeID),
		DataDir:          dataDir,
		RaftAddr:         "127.0.0.1:0",
		P2PStreamAddr:    "127.0.0.1:0",
		EngineWorkers:    1,
		ApplyFuncFactory: makeRangeTestApplyFunc,
		CanBatchApply:    canBatchKVCommand,
	})
	if err != nil {
		t.Fatalf("NewRangeManager joiner: %v", err)
	}
	defer func() { _ = rm.Close() }()
	rm.SetPeerAddr(1, leaderRaft, leaderStream)
	if _, err := rm.MountRange(ctx, MountRangeConfig{
		Descriptor: rangedir.RangeDescriptor{
			RangeID:        1,
			StartKey:       []byte("a"),
			EndKey:         []byte("z"),
			RangeEpoch:     1,
			ConsensusEpoch: 1,
			Voters:         []uint64{nodeID},
		},
		Role:             virtuallog.RoleFollower,
		AutoStartTailing: false,
	}); err != nil {
		t.Fatalf("MountRange joiner: %v", err)
	}

	var bk objstore.Backend
	if objDir != "" {
		bk, err = objstore.NewFSBackend(objDir)
		if err != nil {
			t.Fatalf("NewFSBackend: %v", err)
		}
	}
	seeder, err := NewRangeSeeder(RangeSeederConfig{
		Manager:            rm,
		Backend:            bk,
		Prefix:             "bench-cluster",
		HydrateConcurrency: 8,
	})
	if err != nil {
		t.Fatalf("NewRangeSeeder: %v", err)
	}
	defer func() { _ = seeder.Close() }()

	out, err := seeder.HydrateRange(ctx, 1)
	if err != nil {
		t.Fatalf("HydrateRange: %v", err)
	}
	wantSrc := HydrateSourceP2P
	if objDir != "" {
		wantSrc = HydrateSourceObjStore
	}
	if out.Source != wantSrc {
		t.Fatalf("hydrate source=%s want %s", out.Source, wantSrc)
	}
}

func readProcSelfIO() (rchar, readBytes int64) {
	raw, err := os.ReadFile("/proc/self/io")
	if err != nil {
		return -1, -1
	}
	rchar, readBytes = -1, -1
	for _, line := range strings.Split(string(raw), "\n") {
		switch {
		case strings.HasPrefix(line, "rchar:"):
			if v, err := strconv.ParseInt(strings.TrimSpace(strings.TrimPrefix(line, "rchar:")), 10, 64); err == nil {
				rchar = v
			}
		case strings.HasPrefix(line, "read_bytes:"):
			if v, err := strconv.ParseInt(strings.TrimSpace(strings.TrimPrefix(line, "read_bytes:")), 10, 64); err == nil {
				readBytes = v
			}
		}
	}
	return rchar, readBytes
}

// BenchmarkM2_5_Hydrate4Replicas_P2PVsObjStore measures leader snapshot bytes
// sent, leader OS rchar delta, and foreground OLTP write p99 latency while
// hydrating 4 isolated replica processes of a 256 MiB range: P2P TCP from
// leader vs off-leader S3/R2 hydration.
func BenchmarkM2_5_Hydrate4Replicas_P2PVsObjStore(b *testing.B) {
	ctx := context.Background()
	const (
		valBytes = 16 << 10 // 16 KiB values
		numKeys  = 16384    // 256 MiB dataset (16384 * 16 KiB)
		replicas = 4
	)

	testBin, err := os.Executable()
	if err != nil {
		b.Fatalf("os.Executable: %v", err)
	}

	desc := rangedir.RangeDescriptor{
		RangeID:        1,
		StartKey:       []byte("a"),
		EndKey:         []byte("z"),
		RangeEpoch:     1,
		ConsensusEpoch: 1,
		Voters:         []uint64{1, 2},
	}

	rmLeader, err := NewRangeManager(ctx, RangeManagerConfig{
		NodeID:           1,
		OwnerID:          "bench-leader",
		DataDir:          filepath.Join(b.TempDir(), "leader"),
		RaftAddr:         "127.0.0.1:0",
		P2PStreamAddr:    "127.0.0.1:0",
		EngineWorkers:    2,
		TickInterval:     10 * time.Millisecond,
		ElectionTick:     8,
		HeartbeatTick:    1,
		PollInterval:     10 * time.Millisecond,
		ApplyFuncFactory: makeRangeTestApplyFunc,
		CanBatchApply:    canBatchKVCommand,
	})
	if err != nil {
		b.Fatalf("NewRangeManager leader: %v", err)
	}
	defer func() { _ = rmLeader.Close() }()

	rmFollower, err := NewRangeManager(ctx, RangeManagerConfig{
		NodeID:           2,
		OwnerID:          "bench-follower",
		DataDir:          filepath.Join(b.TempDir(), "follower"),
		RaftAddr:         "127.0.0.1:0",
		P2PStreamAddr:    "127.0.0.1:0",
		EngineWorkers:    2,
		TickInterval:     10 * time.Millisecond,
		ElectionTick:     8,
		HeartbeatTick:    1,
		PollInterval:     10 * time.Millisecond,
		ApplyFuncFactory: makeRangeTestApplyFunc,
		CanBatchApply:    canBatchKVCommand,
	})
	if err != nil {
		b.Fatalf("NewRangeManager follower: %v", err)
	}
	defer func() { _ = rmFollower.Close() }()

	rmLeader.SetPeerAddr(2, rmFollower.RaftAddr(), rmFollower.StreamAddr())
	rmFollower.SetPeerAddr(1, rmLeader.RaftAddr(), rmLeader.StreamAddr())

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, _ = rmLeader.MountRange(ctx, MountRangeConfig{Descriptor: desc, Role: virtuallog.RolePrimary})
	}()
	go func() {
		defer wg.Done()
		_, _ = rmFollower.MountRange(ctx, MountRangeConfig{Descriptor: desc, Role: virtuallog.RoleFollower, AutoStartTailing: true})
	}()
	wg.Wait()

	hLeader := rmLeader.Host(1)
	hFollower := rmFollower.Host(1)
	if hLeader == nil || hFollower == nil {
		b.Fatalf("failed to mount leader/follower range")
	}

	// Bulk-seed 256 MiB into both leader & follower SharedDBs at consistent watermark.
	valTemplate := make([]byte, valBytes)
	for i := range valTemplate {
		valTemplate[i] = byte((i*31 + 7) & 0xff)
	}
	seedDB := func(db *treedb.DB) {
		batch := db.NewBatch()
		defer func() { _ = batch.Close() }()
		for i := 0; i < numKeys; i++ {
			k := fmt.Sprintf("a/bulk-%06d", i)
			v := append([]byte(nil), valTemplate...)
			v[0] = byte(i)
			v[1] = byte(i >> 8)
			if err := batch.Set([]byte(k), v); err != nil {
				b.Fatalf("batch set: %v", err)
			}
			if (i+1)%256 == 0 {
				if err := batch.Write(); err != nil {
					b.Fatalf("batch write: %v", err)
				}
				_ = batch.Close()
				batch = db.NewBatch()
			}
		}
		if err := batch.Write(); err != nil {
			b.Fatalf("batch final write: %v", err)
		}
	}
	seedDB(rmLeader.DB())
	seedDB(rmFollower.DB())
	// Flush/checkpoint both DBs so background compaction of the 256 MiB seed
	// finishes cleanly before baseline, S3/R2, and P2P OLTP latency measurements.
	if err := rmLeader.DB().Checkpoint(); err != nil {
		b.Fatalf("leader checkpoint: %v", err)
	}
	if err := rmFollower.DB().Checkpoint(); err != nil {
		b.Fatalf("follower checkpoint: %v", err)
	}

	initPayload, _ := encodeKVCommand(kvOpPut, "a/watermark-init", []byte("ready"))
	initRes, err := hLeader.Propose(ctx, "bench-init", initPayload, nil)
	if err != nil {
		b.Fatalf("propose init: %v", err)
	}
	if err := hFollower.Read(ctx, virtuallog.ReadOptions{
		Consistency: virtuallog.ReadSession,
		MinEpoch:    1,
		MinIndex:    initRes.Watermark.Index,
	}, func(*treedb.DB) error { return nil }); err != nil {
		b.Fatalf("follower sync init: %v", err)
	}

	// Stage the 256 MiB range snapshot off-leader from the FOLLOWER into an
	// objstore directory isolated from the leader's local NVMe when /dev/shm is available.
	joinerRoot := b.TempDir()
	if st, err := os.Stat("/dev/shm"); err == nil && st.IsDir() {
		if shmDir, serr := os.MkdirTemp("/dev/shm", "treedb-m2-5-bench-*"); serr == nil {
			joinerRoot = shmDir
			b.Cleanup(func() { _ = os.RemoveAll(shmDir) })
		}
	}
	objDir := filepath.Join(joinerRoot, "s3-r2-store")
	fsBackend, err := objstore.NewFSBackend(objDir)
	if err != nil {
		b.Fatalf("NewFSBackend: %v", err)
	}
	followerSeeder, err := NewRangeSeeder(RangeSeederConfig{
		Manager:           rmFollower,
		Backend:           fsBackend,
		Prefix:            "bench-cluster",
		TargetChunkBytes:  1 << 20, // 1 MiB chunks
		UploadConcurrency: 4,
	})
	if err != nil {
		b.Fatalf("NewRangeSeeder: %v", err)
	}
	defer func() { _ = followerSeeder.Close() }()
	stageRes, staged, err := followerSeeder.StageRangeOnce(ctx, 1)
	if err != nil || !staged {
		b.Fatalf("follower StageRangeOnce: staged=%v err=%v", staged, err)
	}

	measureOLTP := func(stopCh <-chan struct{}) (p50, p99 time.Duration, ops int) {
		var lats []time.Duration
		i := 0
		for {
			select {
			case <-stopCh:
				if len(lats) == 0 {
					return 0, 0, 0
				}
				slices.Sort(lats)
				p50Idx := int(float64(len(lats)-1) * 0.50)
				p99Idx := int(float64(len(lats)-1) * 0.99)
				return lats[p50Idx], lats[p99Idx], len(lats)
			default:
				k := fmt.Sprintf("a/oltp-%08d", i)
				payload, _ := encodeKVCommand(kvOpPut, k, []byte("oltp-v"))
				t0 := time.Now()
				if _, err := hLeader.Propose(ctx, fmt.Sprintf("oltp-%d-%d", time.Now().UnixNano(), i), payload, nil); err == nil {
					lats = append(lats, time.Since(t0))
				}
				i++
			}
		}
	}

	// Warm up leader WAL & TreeDB caches before baseline measurement.
	for i := 0; i < 256; i++ {
		payload, _ := encodeKVCommand(kvOpPut, fmt.Sprintf("a/warmup-%04d", i), []byte("w"))
		if _, err := hLeader.Propose(ctx, fmt.Sprintf("warmup-%d", i), payload, nil); err != nil {
			b.Fatalf("warmup propose: %v", err)
		}
	}

	runMode := func(name string, useObjStore bool) (leaderStreams uint64, leaderSnapBytes uint64, leaderRcharDelta, leaderDiskReadDelta int64, hydrateDur time.Duration, oltpP50, oltpP99 time.Duration, oltpOps int) {
		baseTmp := filepath.Join(joinerRoot, name)
		_ = os.MkdirAll(baseTmp, 0o755)
		streamsBefore := rmLeader.StreamsServed()
		rcharBefore, diskBefore := readProcSelfIO()

		stopOLTP := make(chan struct{})
		oltpDone := make(chan struct{})
		go func() {
			oltpP50, oltpP99, oltpOps = measureOLTP(stopOLTP)
			close(oltpDone)
		}()

		tasksetPath, _ := exec.LookPath("taskset")
		t0 := time.Now()
		var hwg sync.WaitGroup
		for i := 0; i < replicas; i++ {
			hwg.Add(1)
			go func(idx int) {
				defer hwg.Done()
				var cmd *exec.Cmd
				if tasksetPath != "" {
					// Pin joiner processes to upper cores (4-9) when available so
					// separate-host CPU isolation is approximated on 10-core Linux.
					cmd = exec.CommandContext(ctx, tasksetPath, "-c", "4-9", testBin, "-test.run=^TestHelper_M2_5_JoinerSubprocess$", "-test.count=1")
				} else {
					cmd = exec.CommandContext(ctx, testBin, "-test.run=^TestHelper_M2_5_JoinerSubprocess$", "-test.count=1")
				}
				env := append(os.Environ(),
					"GOMAXPROCS=1",
					"TMPDIR="+baseTmp,
					"TREEDB_M2_5_JOINER_HELPER=1",
					fmt.Sprintf("TREEDB_M2_5_NODE_ID=%d", 20+idx),
					"TREEDB_M2_5_DATA_DIR="+filepath.Join(baseTmp, fmt.Sprintf("j%d", idx)),
					"TREEDB_M2_5_LEADER_RAFT="+rmLeader.RaftAddr(),
					"TREEDB_M2_5_LEADER_STREAM="+rmLeader.StreamAddr(),
				)
				if useObjStore {
					env = append(env, "TREEDB_M2_5_OBJ_DIR="+objDir)
				}
				cmd.Env = env
				if out, err := cmd.CombinedOutput(); err != nil {
					b.Errorf("%s joiner %d failed: %v\n%s", name, idx, err, string(out))
				}
			}(i)
		}
		hwg.Wait()
		hydrateDur = time.Since(t0)
		close(stopOLTP)
		<-oltpDone

		rcharAfter, diskAfter := readProcSelfIO()
		if rcharBefore >= 0 && rcharAfter >= rcharBefore {
			leaderRcharDelta = rcharAfter - rcharBefore
		}
		if diskBefore >= 0 && diskAfter >= diskBefore {
			leaderDiskReadDelta = diskAfter - diskBefore
		}
		leaderStreams = rmLeader.StreamsServed() - streamsBefore
		if !useObjStore {
			leaderSnapBytes = leaderStreams * stageRes.Stats.TotalStreamBytes
		}
		return leaderStreams, leaderSnapBytes, leaderRcharDelta, leaderDiskReadDelta, hydrateDur, oltpP50, oltpP99, oltpOps
	}

	b.ResetTimer()
	// Measure baseline OLTP p99 with no hydration.
	baseRchar0, baseDisk0 := readProcSelfIO()
	stopBase := make(chan struct{})
	var baseP50, baseP99 time.Duration
	var baseOps int
	baseDone := make(chan struct{})
	go func() {
		baseP50, baseP99, baseOps = measureOLTP(stopBase)
		close(baseDone)
	}()
	time.Sleep(3 * time.Second)
	close(stopBase)
	<-baseDone
	baseRchar1, baseDisk1 := readProcSelfIO()
	baseRchar := max(int64(0), baseRchar1-baseRchar0)
	baseDisk := max(int64(0), baseDisk1-baseDisk0)

	s3Streams, s3Bytes, s3Rchar, s3Disk, s3Dur, s3P50, s3P99, s3Ops := runMode("objstore", true)
	p2pStreams, p2pBytes, p2pRchar, p2pDisk, p2pDur, p2pP50, p2pP99, p2pOps := runMode("p2p", false)

	p2pDeltaPct := 0.0
	s3DeltaPct := 0.0
	if baseP99 > 0 {
		p2pDeltaPct = (float64(p2pP99-baseP99) / float64(baseP99)) * 100
		s3DeltaPct = (float64(s3P99-baseP99) / float64(baseP99)) * 100
	}
	b.Logf("M2-5 Multi-Process Bench (range=%.1f MiB, %d replicas, %d chunks):\n"+
		"  Baseline (no hydration): OLTP p50=%s p99=%s (%d ops, proc_rchar=%.1f MiB, disk_read=%.1f MiB)\n"+
		"  P2P TCP from leader:     leader_streams=%d leader_snap_sent=%.1f MiB proc_rchar=%.1f MiB disk_read=%.1f MiB hydrate_dur=%s OLTP p50=%s p99=%s (%+.1f%%, %d ops)\n"+
		"  Off-Leader S3/R2:        leader_streams=%d leader_snap_sent=%.1f MiB proc_rchar=%.1f MiB disk_read=%.1f MiB hydrate_dur=%s OLTP p50=%s p99=%s (%+.1f%%, %d ops)",
		float64(stageRes.Stats.TotalStreamBytes)/(1<<20), replicas, stageRes.Stats.TotalChunks,
		baseP50, baseP99, baseOps, float64(baseRchar)/(1<<20), float64(baseDisk)/(1<<20),
		p2pStreams, float64(p2pBytes)/(1<<20), float64(p2pRchar)/(1<<20), float64(p2pDisk)/(1<<20), p2pDur, p2pP50, p2pP99, p2pDeltaPct, p2pOps,
		s3Streams, float64(s3Bytes)/(1<<20), float64(s3Rchar)/(1<<20), float64(s3Disk)/(1<<20), s3Dur, s3P50, s3P99, s3DeltaPct, s3Ops,
	)
}

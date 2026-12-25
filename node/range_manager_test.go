package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/loglet/safekeeper"
	"github.com/tree-db/treedb-distributed/rangedir"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

func makeRangeTestApplyFunc(db *treedb.DB) replication.ApplyFunc {
	return func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
		op, key, val, err := decodeKVCommand(env.Payload)
		if err != nil {
			return nil, err
		}
		if op == kvOpDelete {
			return nil, batch.Delete([]byte(key))
		}
		return nil, batch.Set([]byte(key), val)
	}
}

func makeContiguousRanges(count int) []rangedir.RangeDescriptor {
	out := make([]rangedir.RangeDescriptor, count)
	for i := 0; i < count; i++ {
		start := []byte(fmt.Sprintf("k%04d", i*10))
		end := []byte(fmt.Sprintf("k%04d", (i+1)*10))
		out[i] = rangedir.RangeDescriptor{
			RangeID:        rangedir.RangeID(i + 1),
			StartKey:       start,
			EndKey:         end,
			RangeEpoch:     1,
			ConsensusEpoch: 1,
		}
	}
	return out
}

func countOpenFDs(t *testing.T) int {
	t.Helper()
	for _, dir := range []string{"/proc/self/fd", "/dev/fd"} {
		entries, err := os.ReadDir(dir)
		if err == nil {
			return len(entries)
		}
	}
	return -1
}

// TestSharedDB_MultiRangeP2PCatchUpAndReplicaRemoval implements the M2-3
// start-phase TDD contract:
//   - Host 8 contiguous ranges [k00..k80) on ONE SharedDB + ONE safekeeper.Engine
//   - ONE GroupWALStore across 3 nodes (ModeSelfHosted, ZERO S3).
//   - Compact WAL on Range 3 while Node 3 is down.
//   - Restart Node 3 and verify Range 3 catches up via P2P TCP range streaming
//     while sibling Ranges 1,2,4..8 take concurrent writes with 0 errors and 0
//     cross-range key corruption.
//   - Remove Range 3 from Node 3 and verify PurgeRangeKeys cleans ONLY [k20, k30)
//     without closing SharedDB or touching sibling ranges.
func TestSharedDB_MultiRangeP2PCatchUpAndReplicaRemoval(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// 8 contiguous ranges [k00, k10), [k10, k20), ..., [k70, k80).
	descs := make([]rangedir.RangeDescriptor, 8)
	for i := 0; i < 8; i++ {
		descs[i] = rangedir.RangeDescriptor{
			RangeID:        rangedir.RangeID(i + 1),
			StartKey:       []byte(fmt.Sprintf("k%02d", i*10)),
			EndKey:         []byte(fmt.Sprintf("k%02d", (i+1)*10)),
			RangeEpoch:     1,
			ConsensusEpoch: 1,
			Voters:         []uint64{1, 2, 3},
		}
	}

	dirs := make([]string, 3)
	for i := range dirs {
		dirs[i] = filepath.Join(t.TempDir(), fmt.Sprintf("node-%d", i+1))
	}

	// Start 3 RangeManagers with loopback ephemeral TCP ports, then wire peer addrs.
	rms := make([]*RangeManager, 3)
	for i := 0; i < 3; i++ {
		rm, err := NewRangeManager(ctx, RangeManagerConfig{
			NodeID:           uint64(i + 1),
			OwnerID:          fmt.Sprintf("node-%d", i+1),
			DataDir:          dirs[i],
			RaftAddr:         "127.0.0.1:0",
			P2PStreamAddr:    "127.0.0.1:0",
			EngineWorkers:    4,
			TickInterval:     10 * time.Millisecond,
			ElectionTick:     8,
			HeartbeatTick:    1,
			PollInterval:     15 * time.Millisecond,
			ApplyFuncFactory: makeRangeTestApplyFunc,
			CanBatchApply:    canBatchKVCommand,
		})
		if err != nil {
			t.Fatalf("NewRangeManager node %d: %v", i+1, err)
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

	raftAddrs := map[uint64]string{
		1: rms[0].RaftAddr(),
		2: rms[1].RaftAddr(),
		3: rms[2].RaftAddr(),
	}
	streamAddrs := map[uint64]string{
		1: rms[0].StreamAddr(),
		2: rms[1].StreamAddr(),
		3: rms[2].StreamAddr(),
	}
	for i, rm := range rms {
		id := uint64(i + 1)
		for peerID, addr := range raftAddrs {
			if peerID != id {
				rm.SetPeerAddr(peerID, addr, streamAddrs[peerID])
			}
		}
	}

	// Mount all 8 ranges across all 3 nodes concurrently (Node 1 primary, Nodes 2 & 3
	// followers) so each 3-voter Raft quorum elects its leader immediately.
	{
		var mountWG sync.WaitGroup
		mountErrs := make(chan error, len(descs)*len(rms))
		for _, desc := range descs {
			for i, rm := range rms {
				role := virtuallog.RoleFollower
				if i == 0 {
					role = virtuallog.RolePrimary
				}
				mountWG.Add(1)
				go func(nodeIdx int, mgr *RangeManager, d rangedir.RangeDescriptor, r virtuallog.Role) {
					defer mountWG.Done()
					if _, err := mgr.MountRange(ctx, MountRangeConfig{
						Descriptor:       d,
						Role:             r,
						AutoStartTailing: r == virtuallog.RoleFollower,
					}); err != nil {
						mountErrs <- fmt.Errorf("node %d MountRange(%d): %w", nodeIdx+1, d.RangeID, err)
					}
				}(i, rm, desc, role)
			}
		}
		mountWG.Wait()
		close(mountErrs)
		for merr := range mountErrs {
			t.Fatalf("%v", merr)
		}
	}

	// Wait for Raft leaders on all 8 ranges and write initial baseline keys.
	for rIdx, desc := range descs {
		h1 := rms[0].Host(desc.RangeID)
		if h1 == nil {
			t.Fatalf("node 1 missing host for range %d", desc.RangeID)
		}
		for kIdx := 0; kIdx < 5; kIdx++ {
			k := fmt.Sprintf("k%02d/base-%02d", rIdx*10, kIdx)
			v := fmt.Sprintf("val-r%d-b%d", desc.RangeID, kIdx)
			payload, err := encodeKVCommand(kvOpPut, k, []byte(v))
			if err != nil {
				t.Fatalf("encodeKVCommand: %v", err)
			}
			res, err := h1.Propose(ctx, fmt.Sprintf("base-%d-%d", desc.RangeID, kIdx), payload, nil)
			if err != nil {
				t.Fatalf("range %d base Propose(%s): %v", desc.RangeID, k, err)
			}
			// Ensure Node 3 applied baseline before going down.
			h3 := rms[2].Host(desc.RangeID)
			if err := h3.Read(ctx, virtuallog.ReadOptions{
				Consistency: virtuallog.ReadSession,
				MinEpoch:    res.Watermark.Epoch,
				MinIndex:    res.Watermark.Index,
			}, func(db *treedb.DB) error {
				got, gerr := db.Get([]byte(k))
				if gerr != nil || string(got) != v {
					return fmt.Errorf("node3 baseline %s=%q (err=%v), want %q", k, string(got), gerr, v)
				}
				return nil
			}); err != nil {
				t.Fatalf("node 3 baseline verify range %d: %v", desc.RangeID, err)
			}
		}
	}

	// Remember Node 3's bound addresses so restart rebinds cleanly.
	node3RaftAddr := rms[2].RaftAddr()
	node3StreamAddr := rms[2].StreamAddr()

	// Shut down Node 3 completely (simulating offline replica).
	if err := rms[2].Close(); err != nil {
		t.Fatalf("close node 3: %v", err)
	}
	rms[2] = nil

	// While Node 3 is down, write 30 new keys to Range 3 ([k20, k30)) and compact
	// the Safekeeper WAL on Nodes 1 & 2 past Node 3's persisted watermark!
	h1r3 := rms[0].Host(3)
	var compactTargetWM replication.Watermark
	for i := 0; i < 30; i++ {
		k := fmt.Sprintf("k20/offline-%03d", i)
		v := fmt.Sprintf("offline-v-%03d", i)
		payload, _ := encodeKVCommand(kvOpPut, k, []byte(v))
		res, err := h1r3.Propose(ctx, fmt.Sprintf("r3-off-%d", i), payload, nil)
		if err != nil {
			t.Fatalf("Range 3 offline Propose %d: %v", i, err)
		}
		compactTargetWM = res.Watermark
	}
	// Ensure Node 2 applied all 30 writes before compacting WAL on Nodes 1 & 2.
	if err := rms[1].Host(3).Read(ctx, virtuallog.ReadOptions{
		Consistency: virtuallog.ReadSession,
		MinEpoch:    compactTargetWM.Epoch,
		MinIndex:    compactTargetWM.Index,
	}, func(db *treedb.DB) error { return nil }); err != nil {
		t.Fatalf("node 2 sync range 3 before compact: %v", err)
	}
	for _, nodeIdx := range []int{0, 1} {
		if err := rms[nodeIdx].CompactRangeWAL(ctx, 3, compactTargetWM.Index); err != nil {
			t.Fatalf("node %d CompactRangeWAL(range=3, idx=%d): %v", nodeIdx+1, compactTargetWM.Index, err)
		}
	}

	// Write 5 more post-compaction tail keys to Range 3 so Node 3 must BOTH
	// hydrate via P2P range streaming AND resume Safekeeper WAL tailing!
	var finalR3WM replication.Watermark
	for i := 0; i < 5; i++ {
		k := fmt.Sprintf("k20/tail-%03d", i)
		v := fmt.Sprintf("tail-v-%03d", i)
		payload, _ := encodeKVCommand(kvOpPut, k, []byte(v))
		res, err := h1r3.Propose(ctx, fmt.Sprintf("r3-tail-%d", i), payload, nil)
		if err != nil {
			t.Fatalf("Range 3 post-compact tail Propose %d: %v", i, err)
		}
		finalR3WM = res.Watermark
	}

	// Launch concurrent writes across sibling Ranges 1, 2, 4, 5, 6, 7, 8 while
	// Node 3 restarts and catches up Range 3 via P2P TCP range streaming!
	stopSibling := make(chan struct{})
	var siblingWG sync.WaitGroup
	var siblingErr atomic.Pointer[error]
	var siblingWrites atomic.Int64
	siblingExpected := make([]sync.Map, 8)

	for _, rID := range []int{1, 2, 4, 5, 6, 7, 8} {
		siblingWG.Add(1)
		go func(rid int) {
			defer siblingWG.Done()
			h := rms[0].Host(rangedir.RangeID(rid))
			for seq := 0; ; seq++ {
				select {
				case <-stopSibling:
					return
				default:
				}
				k := fmt.Sprintf("k%02d/conc-%05d", (rid-1)*10, seq)
				v := fmt.Sprintf("sib-r%d-%05d", rid, seq)
				payload, _ := encodeKVCommand(kvOpPut, k, []byte(v))
				if _, err := h.Propose(ctx, fmt.Sprintf("sib-%d-%d", rid, seq), payload, nil); err != nil {
					if ctx.Err() == nil {
						e := fmt.Errorf("sibling range %d concurrent Propose %d: %w", rid, seq, err)
						siblingErr.CompareAndSwap(nil, &e)
					}
					return
				}
				siblingExpected[rid-1].Store(k, v)
				siblingWrites.Add(1)
				if seq >= 20 {
					time.Sleep(2 * time.Millisecond)
				}
			}
		}(rID)
	}

	// Restart Node 3 on the same DataDir (one SharedDB + one GroupWALStore).
	rm3, err := NewRangeManager(ctx, RangeManagerConfig{
		NodeID:           3,
		OwnerID:          "node-3",
		DataDir:          dirs[2],
		RaftAddr:         node3RaftAddr,
		P2PStreamAddr:    node3StreamAddr,
		Peers:            map[uint64]string{1: raftAddrs[1], 2: raftAddrs[2]},
		PeerStreamAddrs:  map[uint64]string{1: streamAddrs[1], 2: streamAddrs[2]},
		EngineWorkers:    4,
		TickInterval:     10 * time.Millisecond,
		ElectionTick:     8,
		HeartbeatTick:    1,
		PollInterval:     15 * time.Millisecond,
		ApplyFuncFactory: makeRangeTestApplyFunc,
		CanBatchApply:    canBatchKVCommand,
	})
	if err != nil {
		close(stopSibling)
		siblingWG.Wait()
		t.Fatalf("restart NewRangeManager node 3: %v", err)
	}
	rms[2] = rm3

	// Mount all 8 ranges on restarted Node 3. Range 3 MUST catch up via P2P TCP
	// range snapshot streaming and resume WAL tailing without closing SharedDB!
	sharedDBPtrBefore := rm3.DB()
	for _, desc := range descs {
		if _, err := rm3.MountRange(ctx, MountRangeConfig{
			Descriptor:       desc,
			Role:             virtuallog.RoleFollower,
			AutoStartTailing: true,
		}); err != nil {
			close(stopSibling)
			siblingWG.Wait()
			t.Fatalf("restarted node 3 MountRange(%d): %v", desc.RangeID, err)
		}
	}

	// Verify Node 3's Range 3 caught up through BOTH the compacted P2P snapshot
	// keys AND the post-compaction WAL tail keys!
	h3r3 := rm3.Host(3)
	if err := h3r3.Read(ctx, virtuallog.ReadOptions{
		Consistency: virtuallog.ReadSession,
		MinEpoch:    finalR3WM.Epoch,
		MinIndex:    finalR3WM.Index,
	}, func(db *treedb.DB) error {
		for i := 0; i < 30; i++ {
			k := fmt.Sprintf("k20/offline-%03d", i)
			want := fmt.Sprintf("offline-v-%03d", i)
			got, gerr := db.Get([]byte(k))
			if gerr != nil || string(got) != want {
				return fmt.Errorf("Range 3 P2P key %s=%q (err=%v), want %q", k, string(got), gerr, want)
			}
		}
		for i := 0; i < 5; i++ {
			k := fmt.Sprintf("k20/tail-%03d", i)
			want := fmt.Sprintf("tail-v-%03d", i)
			got, gerr := db.Get([]byte(k))
			if gerr != nil || string(got) != want {
				return fmt.Errorf("Range 3 tail key %s=%q (err=%v), want %q", k, string(got), gerr, want)
			}
		}
		return nil
	}); err != nil {
		close(stopSibling)
		siblingWG.Wait()
		t.Fatalf("Range 3 catch-up verify on Node 3: %v", err)
	}

	// Stop sibling writers and verify ZERO errors and ZERO cross-range corruption!
	close(stopSibling)
	siblingWG.Wait()
	if ep := siblingErr.Load(); ep != nil {
		t.Fatalf("concurrent sibling write failed: %v", *ep)
	}
	if siblingWrites.Load() == 0 {
		t.Fatalf("expected concurrent sibling writes to execute")
	}
	if rm3.DB() != sharedDBPtrBefore {
		t.Fatalf("Node 3 SharedDB pointer changed during Range 3 catch-up")
	}
	if served := rms[0].StreamsServed() + rms[1].StreamsServed(); served == 0 {
		t.Fatalf("expected P2P range snapshot stream to be served by Node 1 or Node 2 for compacted Range 3, got 0 streams")
	}

	// Verify all sibling ranges on Node 3 converged cleanly with zero cross-range corruption.
	for _, rID := range []int{1, 2, 4, 5, 6, 7, 8} {
		wm1, err := rms[0].Host(rangedir.RangeID(rID)).Watermark()
		if err != nil {
			t.Fatalf("node 1 watermark range %d: %v", rID, err)
		}
		if err := rm3.Host(rangedir.RangeID(rID)).Read(ctx, virtuallog.ReadOptions{
			Consistency: virtuallog.ReadSession,
			MinEpoch:    wm1.Epoch,
			MinIndex:    wm1.Index,
		}, func(db *treedb.DB) error {
			var checkErr error
			siblingExpected[rID-1].Range(func(k, v any) bool {
				got, gerr := db.Get([]byte(k.(string)))
				if gerr != nil || string(got) != v.(string) {
					checkErr = fmt.Errorf("sibling range %d key %s=%q (err=%v), want %q", rID, k, string(got), gerr, v)
					return false
				}
				return true
			})
			return checkErr
		}); err != nil {
			t.Fatalf("verify sibling range %d on node 3: %v", rID, err)
		}
	}

	// Remove Range 3 replica from Node 3 and assert PurgeRangeKeys cleans ONLY [k20, k30)
	// while SharedDB stays open and Ranges 1,2,4..8 remain 100% intact!
	if err := rm3.RemoveRange(ctx, 3); err != nil {
		t.Fatalf("RemoveRange(3) on node 3: %v", err)
	}
	if rm3.Host(3) != nil {
		t.Fatalf("expected Range 3 host to be nil after RemoveRange")
	}
	it, err := rm3.DB().Iterator([]byte("k20"), []byte("k30"))
	if err != nil {
		t.Fatalf("Iterator [k20, k30) after RemoveRange: %v", err)
	}
	leftover := 0
	for ; it.Valid(); it.Next() {
		leftover++
	}
	_ = it.Close()
	if leftover != 0 {
		t.Fatalf("expected 0 keys remaining in [k20, k30) after PurgeRangeKeys, got %d", leftover)
	}

	// Verify sibling Ranges 1, 2, 4..8 are still completely intact on Node 3's SharedDB!
	for _, rID := range []int{1, 2, 4, 5, 6, 7, 8} {
		k := fmt.Sprintf("k%02d/base-00", (rID-1)*10)
		want := fmt.Sprintf("val-r%d-b0", rID)
		got, gerr := rm3.DB().Get([]byte(k))
		if gerr != nil || string(got) != want {
			t.Fatalf("sibling range %d damaged after Range 3 purge: %s=%q (err=%v), want %q", rID, k, string(got), gerr, want)
		}
	}
}

// TestSharedDB_500RangesResourceBudget verifies hosting 500 active ranges on
// ONE SharedDB + ONE safekeeper.Engine + ONE GroupWALStore stays within flat
// OS FD and bounded goroutine budgets.
func TestSharedDB_500RangesResourceBudget(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	const numRanges = 500
	baseGoroutines := runtime.NumGoroutine()
	baseFDs := countOpenFDs(t)

	rm, err := NewRangeManager(ctx, RangeManagerConfig{
		NodeID:           1,
		OwnerID:          "dense-node-1",
		DataDir:          filepath.Join(t.TempDir(), "dense-500"),
		RaftAddr:         "127.0.0.1:0",
		P2PStreamAddr:    "127.0.0.1:0",
		EngineWorkers:    8,
		TickInterval:     20 * time.Millisecond,
		ElectionTick:     5,
		HeartbeatTick:    1,
		ApplyFuncFactory: makeRangeTestApplyFunc,
		CanBatchApply:    canBatchKVCommand,
	})
	if err != nil {
		t.Fatalf("NewRangeManager: %v", err)
	}
	defer func() { _ = rm.Close() }()

	descs := makeContiguousRanges(numRanges)
	for i := range descs {
		descs[i].Voters = []uint64{1}
		if _, err := rm.MountRange(ctx, MountRangeConfig{
			Descriptor: descs[i],
			Role:       virtuallog.RolePrimary,
		}); err != nil {
			t.Fatalf("MountRange(%d): %v", descs[i].RangeID, err)
		}
	}

	// Write 1 key into every single one of the 500 ranges concurrently.
	var wg sync.WaitGroup
	sem := make(chan struct{}, 32)
	errCh := make(chan error, numRanges)
	for i, desc := range descs {
		wg.Add(1)
		sem <- struct{}{}
		go func(idx int, d rangedir.RangeDescriptor) {
			defer wg.Done()
			defer func() { <-sem }()
			h := rm.Host(d.RangeID)
			k := fmt.Sprintf("k%04d/v0", idx*10)
			payload, _ := encodeKVCommand(kvOpPut, k, []byte(fmt.Sprintf("val-%d", idx)))
			if _, perr := h.Propose(ctx, fmt.Sprintf("dense-%d", idx), payload, nil); perr != nil {
				errCh <- fmt.Errorf("range %d Propose: %w", d.RangeID, perr)
			}
		}(i, desc)
	}
	wg.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatalf("500-range concurrent write error: %v", e)
	}

	activeGoroutines := runtime.NumGoroutine() - baseGoroutines
	activeFDs := countOpenFDs(t) - baseFDs
	t.Logf("500 active ranges on 1 SharedDB + 1 safekeeper.Engine: deltaGoroutines=%d deltaFDs=%d engineGroups=%d",
		activeGoroutines, activeFDs, rm.Engine().GroupCount())

	if rm.Engine().GroupCount() != numRanges {
		t.Fatalf("Engine().GroupCount() = %d, want %d", rm.Engine().GroupCount(), numRanges)
	}
	// Goroutines MUST remain O(workers), far below O(500)!
	if activeGoroutines > 200 {
		t.Fatalf("goroutine budget exceeded for 500 ranges: delta=%d (want <= 200, O(workers))", activeGoroutines)
	}
	if baseFDs >= 0 && activeFDs > 128 {
		t.Fatalf("FD budget exceeded for 500 ranges: delta=%d (want <= 128, O(1) SharedDB + GroupWALStore)", activeFDs)
	}
}

// TestAdminAPI_ZeroS3EpochGreaterThanOneMountAndPromote verifies node/admin_api.go
// allows Epoch > 1 range mounts and unmounted promotions when objBackend == nil
// via P2P TCP range streaming + Safekeeper WAL, while still failing closed when
// PeerStreamAddrs is absent.
func TestAdminAPI_ZeroS3EpochGreaterThanOneMountAndPromote(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Start a standalone SafekeeperServer for hot WAL (no S3!).
	skSrv, err := NewSafekeeperServer(SafekeeperServerConfig{
		NodeID:   1,
		DataDir:  filepath.Join(t.TempDir(), "sk1"),
		HTTPAddr: "127.0.0.1:0",
		RaftAddr: "127.0.0.1:0",
		Peers:    map[uint64]string{1: "127.0.0.1:0"},
	})
	if err != nil {
		t.Fatalf("NewSafekeeperServer: %v", err)
	}
	defer func() { _ = skSrv.Close(context.Background()) }()

	// Seed a source RangeManager hosting range "range-1" at Epoch=1 with keys in [k00, k10).
	srcRM, err := NewRangeManager(ctx, RangeManagerConfig{
		NodeID:           10,
		OwnerID:          "src-peer",
		DataDir:          filepath.Join(t.TempDir(), "src-rm"),
		RaftAddr:         "127.0.0.1:0",
		P2PStreamAddr:    "127.0.0.1:0",
		EngineWorkers:    2,
		ApplyFuncFactory: makeRangeTestApplyFunc,
		CanBatchApply:    canBatchKVCommand,
	})
	if err != nil {
		t.Fatalf("NewRangeManager src: %v", err)
	}
	defer func() { _ = srcRM.Close() }()

	desc := rangedir.RangeDescriptor{
		RangeID:        1,
		StartKey:       []byte("k00"),
		EndKey:         []byte("k10"),
		RangeEpoch:     3,
		ConsensusEpoch: 1,
		Voters:         []uint64{10},
	}
	srcHost, err := srcRM.MountRange(ctx, MountRangeConfig{
		Descriptor: desc,
		Role:       virtuallog.RolePrimary,
	})
	if err != nil {
		t.Fatalf("src MountRange: %v", err)
	}
	for i := 0; i < 6; i++ {
		k := fmt.Sprintf("k00/p2p-%02d", i)
		payload, _ := encodeKVCommand(kvOpPut, k, []byte(fmt.Sprintf("v-%02d", i)))
		if _, err := srcHost.Propose(ctx, fmt.Sprintf("src-%d", i), payload, nil); err != nil {
			t.Fatalf("src Propose %d: %v", i, err)
		}
	}

	srcWM, err := srcHost.Watermark()
	if err != nil {
		t.Fatalf("srcHost.Watermark: %v", err)
	}

	// Dynamic compute node with ZERO S3 backend!
	dynNode, err := NewNode(ctx, NodeConfig{
		Mode:               ModeCloudHot,
		ControlPlaneNodeID: "dyn-no-s3",
		ControlPlaneURL:    "http://127.0.0.1:1", // dynamic mode marker; AdminMount called directly
		OwnerID:            "dyn-owner",
		DataDir:            filepath.Join(t.TempDir(), "dyn-node"),
		HTTPAddr:           "127.0.0.1:0",
	})
	if err != nil {
		t.Fatalf("NewNode dynamic zero-S3: %v", err)
	}
	defer func() { _ = dynNode.Close(context.Background()) }()

	// 1. Without PeerStreamAddrs, Epoch > 1 with objBackend == nil MUST STILL fail closed!
	if _, err := dynNode.AdminMount(ctx, AdminMountRequest{
		PartitionID:     "range-1",
		Epoch:           2,
		Tier:            controlplane.TierHot,
		Role:            virtuallog.RolePrimary,
		SafekeeperAddrs: []string{skSrv.HTTPURL()},
	}); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for Epoch>1 zero-S3 mount without PeerStreamAddrs, got %v", err)
	}

	// 2. With PeerStreamAddrs + RangeBoundsSet, Epoch=2 zero-S3 AdminMount MUST succeed via P2P range streaming!
	st, err := dynNode.AdminMount(ctx, AdminMountRequest{
		PartitionID:     "range-1",
		Epoch:           2,
		Tier:            controlplane.TierHot,
		Role:            virtuallog.RolePrimary,
		SafekeeperAddrs: []string{skSrv.HTTPURL()},
		StartKey:        []byte("k00"),
		EndKey:          []byte("k10"),
		RangeBoundsSet:  true,
		RangeEpoch:      3,
		PeerStreamAddrs: []string{srcRM.StreamAddr()},
	})
	if err != nil {
		t.Fatalf("zero-S3 AdminMount Epoch=2 via P2P range stream: %v", err)
	}
	if st.Epoch != 2 || st.Watermark != srcWM {
		t.Fatalf("unexpected AdminMount status: %+v (want Epoch=2 Watermark=%+v)", st, srcWM)
	}

	// Verify hydrated keys exist locally on dynNode!
	mp := dynNode.getPartition("range-1")
	if mp == nil || mp.host == nil {
		t.Fatalf("range-1 not mounted on dynNode")
	}
	if err := mp.host.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(db *treedb.DB) error {
		for i := 0; i < 6; i++ {
			k := fmt.Sprintf("k00/p2p-%02d", i)
			want := fmt.Sprintf("v-%02d", i)
			got, gerr := db.Get([]byte(k))
			if gerr != nil || string(got) != want {
				return fmt.Errorf("dynNode %s=%q (err=%v), want %q", k, string(got), gerr, want)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("verify hydrated keys on dynNode: %v", err)
	}

	// 3. Unmounted zero-S3 AdminPromoteReplica at NextEpoch=3 with PeerStreamAddrs MUST succeed!
	dynNode2, err := NewNode(ctx, NodeConfig{
		Mode:               ModeCloudHot,
		ControlPlaneNodeID: "dyn-no-s3-2",
		ControlPlaneURL:    "http://127.0.0.1:1",
		OwnerID:            "dyn-owner-2",
		DataDir:            filepath.Join(t.TempDir(), "dyn-node-2"),
		HTTPAddr:           "127.0.0.1:0",
	})
	if err != nil {
		t.Fatalf("NewNode dynamic zero-S3 #2: %v", err)
	}
	defer func() { _ = dynNode2.Close(context.Background()) }()

	st2, err := dynNode2.AdminPromoteReplica(ctx, AdminPromoteReplicaRequest{
		PartitionID:     "range-1",
		PrevEpoch:       2,
		NextEpoch:       3,
		Tier:            controlplane.TierHot,
		SafekeeperAddrs: []string{skSrv.HTTPURL()},
		StartKey:        []byte("k00"),
		EndKey:          []byte("k10"),
		RangeBoundsSet:  true,
		RangeEpoch:      3,
		PeerStreamAddrs: []string{srcRM.StreamAddr()},
	})
	if err != nil {
		t.Fatalf("zero-S3 AdminPromoteReplica NextEpoch=3 via P2P range stream: %v", err)
	}
	if st2.Epoch != 3 || st2.Role != virtuallog.RolePrimary {
		t.Fatalf("unexpected AdminPromoteReplica status: %+v", st2)
	}
}

// TestSharedDB_RangeBoundsConfigValidation verifies PartitionHostConfig fails
// closed on ambiguous or missing SharedDB isolation config while preserving
// legacy KeyPrefix and new RangeBounds modes.
func TestSharedDB_RangeBoundsConfigValidation(t *testing.T) {
	ctx := context.Background()
	db, err := treedb.Open(treedb.Options{Dir: filepath.Join(t.TempDir(), "shared")})
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	rm, err := NewRangeManager(ctx, RangeManagerConfig{
		NodeID:           1,
		DataDir:          filepath.Join(t.TempDir(), "rm-val"),
		SharedDB:         db,
		ApplyFuncFactory: makeRangeTestApplyFunc,
	})
	if err != nil {
		t.Fatalf("NewRangeManager: %v", err)
	}
	defer func() { _ = rm.Close() }()

	skLoglet, err := rm.Engine().OpenLoglet(ctx, safekeeper.Config{
		PartitionID: "p-val",
		Epoch:       1,
		NodeIDs:     []uint64{1},
		LocalNodeID: 1,
	})
	if err != nil {
		t.Fatalf("OpenLoglet: %v", err)
	}
	defer func() { _ = skLoglet.Close() }()

	// 1. Neither KeyPrefix nor RangeBounds -> ErrInvalidConfig.
	if _, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: "p-val",
		OwnerID:     "o1",
		SharedDB:    db,
		Loglet:      skLoglet,
		ApplyFunc:   makeRangeTestApplyFunc(db),
	}); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig when SharedDB has neither KeyPrefix nor RangeBounds, got %v", err)
	}

	// 2. BOTH KeyPrefix AND RangeBounds -> ErrInvalidConfig (ambiguous).
	b := replication.RangeBounds{StartKey: []byte("a"), EndKey: []byte("z")}
	if _, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: "p-val",
		OwnerID:     "o1",
		SharedDB:    db,
		RangeBounds: &b,
		ApplierOpts: replication.Options{KeyPrefix: "legacy/"},
		Loglet:      skLoglet,
		ApplyFunc:   makeRangeTestApplyFunc(db),
	}); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig when BOTH KeyPrefix and RangeBounds are set, got %v", err)
	}

	// 3. Invalid RangeBounds (StartKey >= EndKey) -> ErrInvalidConfig.
	bad := replication.RangeBounds{StartKey: []byte("z"), EndKey: []byte("a")}
	if _, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: "p-val",
		OwnerID:     "o1",
		SharedDB:    db,
		RangeBounds: &bad,
		Loglet:      skLoglet,
		ApplyFunc:   makeRangeTestApplyFunc(db),
	}); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for inverted RangeBounds, got %v", err)
	}
}

type blockingExportWriter struct {
	startedOnce sync.Once
	started     chan struct{}
	release     chan struct{}
	buf         bytes.Buffer
}

func (w *blockingExportWriter) Write(p []byte) (int, error) {
	w.startedOnce.Do(func() { close(w.started) })
	<-w.release
	return w.buf.Write(p)
}

// TestSharedDB_OuterLockAudit_ExportNeverBlocksSiblingRanges directly verifies
// that a stalled P2P range snapshot export on Range 1 NEVER blocks concurrent
// Propose writes or Read operations on sibling Range 2 (or even Range 1 itself
// once its point-in-time COW snapshot is captured).
func TestSharedDB_OuterLockAudit_ExportNeverBlocksSiblingRanges(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	rm, err := NewRangeManager(ctx, RangeManagerConfig{
		NodeID:           1,
		OwnerID:          "lock-audit-1",
		DataDir:          filepath.Join(t.TempDir(), "lock-audit"),
		RaftAddr:         "127.0.0.1:0",
		P2PStreamAddr:    "127.0.0.1:0",
		EngineWorkers:    4,
		ApplyFuncFactory: makeRangeTestApplyFunc,
		CanBatchApply:    canBatchKVCommand,
	})
	if err != nil {
		t.Fatalf("NewRangeManager: %v", err)
	}
	defer func() { _ = rm.Close() }()

	h1, err := rm.MountRange(ctx, MountRangeConfig{
		Descriptor: rangedir.RangeDescriptor{RangeID: 1, StartKey: []byte("k00"), EndKey: []byte("k10"), RangeEpoch: 1, ConsensusEpoch: 1, Voters: []uint64{1}},
		Role:       virtuallog.RolePrimary,
	})
	if err != nil {
		t.Fatalf("MountRange 1: %v", err)
	}
	h2, err := rm.MountRange(ctx, MountRangeConfig{
		Descriptor: rangedir.RangeDescriptor{RangeID: 2, StartKey: []byte("k10"), EndKey: []byte("k20"), RangeEpoch: 1, ConsensusEpoch: 1, Voters: []uint64{1}},
		Role:       virtuallog.RolePrimary,
	})
	if err != nil {
		t.Fatalf("MountRange 2: %v", err)
	}

	// Write enough data (~128 KiB) into Range 1 so ExportRangeToWriter flushes
	// into our blocking writer mid-stream.
	blob := bytes.Repeat([]byte("Z"), 4096)
	for i := 0; i < 32; i++ {
		payload, _ := encodeKVCommand(kvOpPut, fmt.Sprintf("k00/b-%03d", i), blob)
		if _, err := h1.Propose(ctx, fmt.Sprintf("r1-%d", i), payload, nil); err != nil {
			t.Fatalf("seed r1[%d]: %v", i, err)
		}
	}

	bw := &blockingExportWriter{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	exportDone := make(chan error, 1)
	go func() {
		_, eerr := h1.ExportRangeToWriter(ctx, bw)
		exportDone <- eerr
	}()

	// Wait until Range 1's export is actively blocked mid-stream!
	select {
	case <-bw.started:
	case err := <-exportDone:
		t.Fatalf("export finished unexpectedly early: %v", err)
	case <-ctx.Done():
		t.Fatalf("timed out waiting for export to reach blocking writer")
	}

	// While Range 1's export is stalled mid-stream, sibling Range 2 AND Range 1
	// itself MUST continue accepting Propose writes and Reads with zero stall!
	for i := 0; i < 20; i++ {
		k2 := fmt.Sprintf("k10/sib-%03d", i)
		p2, _ := encodeKVCommand(kvOpPut, k2, []byte("ok"))
		if _, err := h2.Propose(ctx, fmt.Sprintf("r2-%d", i), p2, nil); err != nil {
			close(bw.release)
			t.Fatalf("sibling Range 2 Propose stalled/failed during Range 1 export: %v", err)
		}
		if err := h2.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(db *treedb.DB) error {
			got, gerr := db.Get([]byte(k2))
			if gerr != nil || string(got) != "ok" {
				return fmt.Errorf("got %q err %v", string(got), gerr)
			}
			return nil
		}); err != nil {
			close(bw.release)
			t.Fatalf("sibling Range 2 Read failed during Range 1 export: %v", err)
		}
	}
	// Range 1 itself can also take writes while its COW snapshot streams!
	p1New, _ := encodeKVCommand(kvOpPut, "k00/concurrent-after-snap", []byte("post-snap"))
	if _, err := h1.Propose(ctx, "r1-post-snap", p1New, nil); err != nil {
		close(bw.release)
		t.Fatalf("Range 1 concurrent Propose failed during its own COW snapshot stream: %v", err)
	}

	close(bw.release)
	if err := <-exportDone; err != nil {
		t.Fatalf("ExportRangeToWriter failed after release: %v", err)
	}
	if bw.buf.Len() == 0 {
		t.Fatalf("expected non-empty exported range snapshot stream")
	}
}

func readProcessRSSMiB() float64 {
	raw, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return -1
	}
	for _, line := range strings.Split(string(raw), "\n") {
		if strings.HasPrefix(line, "VmRSS:") {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				if kb, err := strconv.ParseFloat(fields[1], 64); err == nil {
					return kb / 1024.0
				}
			}
		}
	}
	return -1
}

// BenchmarkSharedDB_500Ranges measures steady-state RSS, FD count, goroutines,
// and concurrent multi-range write throughput across 500 active ranges hosted
// on ONE SharedDB + ONE safekeeper.Engine + ONE GroupWALStore.
func BenchmarkSharedDB_500Ranges(b *testing.B) {
	ctx := context.Background()
	const numRanges = 500

	baseFDs := -1
	if entries, err := os.ReadDir("/proc/self/fd"); err == nil {
		baseFDs = len(entries)
	}
	baseGoroutines := runtime.NumGoroutine()

	rm, err := NewRangeManager(ctx, RangeManagerConfig{
		NodeID:           1,
		OwnerID:          "bench-500",
		DataDir:          filepath.Join(b.TempDir(), "bench-500"),
		RaftAddr:         "127.0.0.1:0",
		P2PStreamAddr:    "127.0.0.1:0",
		EngineWorkers:    8,
		TickInterval:     20 * time.Millisecond,
		ElectionTick:     5,
		HeartbeatTick:    1,
		ApplyFuncFactory: makeRangeTestApplyFunc,
		CanBatchApply:    canBatchKVCommand,
	})
	if err != nil {
		b.Fatalf("NewRangeManager: %v", err)
	}
	defer func() { _ = rm.Close() }()

	descs := makeContiguousRanges(numRanges)
	hosts := make([]*virtuallog.PartitionHost, numRanges)
	for i := range descs {
		descs[i].Voters = []uint64{1}
		h, err := rm.MountRange(ctx, MountRangeConfig{
			Descriptor: descs[i],
			Role:       virtuallog.RolePrimary,
		})
		if err != nil {
			b.Fatalf("MountRange(%d): %v", i+1, err)
		}
		hosts[i] = h
	}

	val := bytes.Repeat([]byte("X"), 128)
	var seq atomic.Uint64
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			id := seq.Add(1)
			rIdx := int(id % numRanges)
			k := fmt.Sprintf("k%04d/w-%09d", rIdx*10, id)
			payload, _ := encodeKVCommand(kvOpPut, k, val)
			if _, err := hosts[rIdx].Propose(ctx, fmt.Sprintf("bw-%d", id), payload, nil); err != nil {
				b.Errorf("Propose range %d: %v", rIdx+1, err)
				return
			}
		}
	})
	b.StopTimer()
	elapsed := b.Elapsed()

	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	deltaGoroutines := runtime.NumGoroutine() - baseGoroutines
	deltaFDs := -1
	if baseFDs >= 0 {
		if entries, err := os.ReadDir("/proc/self/fd"); err == nil {
			deltaFDs = len(entries) - baseFDs
		}
	}
	if elapsed > 0 {
		b.ReportMetric(float64(b.N)/elapsed.Seconds(), "writes/s")
	}
	if rss := readProcessRSSMiB(); rss >= 0 {
		b.ReportMetric(rss, "rss_MiB")
	}
	b.ReportMetric(float64(ms.HeapAlloc)/(1024*1024), "heap_MiB")
	b.ReportMetric(float64(deltaGoroutines), "delta_goroutines")
	if deltaFDs >= 0 {
		b.ReportMetric(float64(deltaFDs), "delta_fds")
	}
}

// BenchmarkP2PRangeStreamThroughputAndSiblingP99 measures P2P TCP range
// snapshot streaming throughput (MB/s) AND foreground sibling-range write p99
// latency during active range snapshot export/install on SharedDB.
func BenchmarkP2PRangeStreamThroughputAndSiblingP99(b *testing.B) {
	ctx := context.Background()
	srcRM, err := NewRangeManager(ctx, RangeManagerConfig{
		NodeID:           1,
		OwnerID:          "bench-src",
		DataDir:          filepath.Join(b.TempDir(), "src"),
		RaftAddr:         "127.0.0.1:0",
		P2PStreamAddr:    "127.0.0.1:0",
		EngineWorkers:    4,
		ApplyFuncFactory: makeRangeTestApplyFunc,
		CanBatchApply:    canBatchKVCommand,
	})
	if err != nil {
		b.Fatalf("src NewRangeManager: %v", err)
	}
	defer func() { _ = srcRM.Close() }()

	dstRM, err := NewRangeManager(ctx, RangeManagerConfig{
		NodeID:           2,
		OwnerID:          "bench-dst",
		DataDir:          filepath.Join(b.TempDir(), "dst"),
		RaftAddr:         "127.0.0.1:0",
		P2PStreamAddr:    "127.0.0.1:0",
		EngineWorkers:    4,
		ApplyFuncFactory: makeRangeTestApplyFunc,
		CanBatchApply:    canBatchKVCommand,
	})
	if err != nil {
		b.Fatalf("dst NewRangeManager: %v", err)
	}
	defer func() { _ = dstRM.Close() }()

	r1Desc := rangedir.RangeDescriptor{RangeID: 1, StartKey: []byte("k00"), EndKey: []byte("k10"), RangeEpoch: 1, ConsensusEpoch: 1, Voters: []uint64{1}}
	r2Desc := rangedir.RangeDescriptor{RangeID: 2, StartKey: []byte("k10"), EndKey: []byte("k20"), RangeEpoch: 1, ConsensusEpoch: 1, Voters: []uint64{1}}
	srcR1, err := srcRM.MountRange(ctx, MountRangeConfig{Descriptor: r1Desc, Role: virtuallog.RolePrimary})
	if err != nil {
		b.Fatalf("mount src r1: %v", err)
	}
	srcR2, err := srcRM.MountRange(ctx, MountRangeConfig{Descriptor: r2Desc, Role: virtuallog.RolePrimary})
	if err != nil {
		b.Fatalf("mount src r2: %v", err)
	}

	// Populate Range 1 with ~8 MiB (2048 x 4 KiB keys).
	val4K := bytes.Repeat([]byte("A"), 4096)
	for i := 0; i < 2048; i++ {
		k := fmt.Sprintf("k00/blob-%05d", i)
		payload, _ := encodeKVCommand(kvOpPut, k, val4K)
		if _, err := srcR1.Propose(ctx, fmt.Sprintf("seed-%d", i), payload, nil); err != nil {
			b.Fatalf("seed r1[%d]: %v", i, err)
		}
	}

	// Prepare dst Range 1 applier.
	r1Bounds := replication.RangeBounds{StartKey: []byte("k00"), EndKey: []byte("k10")}
	dstApplier, err := replication.NewStateApplier(dstRM.DB(), replication.Options{
		UseSystemRangeNamespace: true,
		Bounds:                  &r1Bounds,
	})
	if err != nil {
		b.Fatalf("dst applier: %v", err)
	}

	// Measure foreground sibling-range (Range 2) write p99 latency concurrently during P2P stream!
	stopSib := make(chan struct{})
	var sibMu sync.Mutex
	var sibLatencies []time.Duration
	var sibWG sync.WaitGroup
	sibWG.Add(1)
	go func() {
		defer sibWG.Done()
		smallVal := []byte("sibling-probe")
		for seq := 0; ; seq++ {
			select {
			case <-stopSib:
				return
			default:
			}
			k := fmt.Sprintf("k10/probe-%07d", seq)
			payload, _ := encodeKVCommand(kvOpPut, k, smallVal)
			t0 := time.Now()
			if _, err := srcR2.Propose(ctx, fmt.Sprintf("sibp-%d", seq), payload, nil); err != nil {
				return
			}
			d := time.Since(t0)
			sibMu.Lock()
			sibLatencies = append(sibLatencies, d)
			sibMu.Unlock()
		}
	}()

	var totalBytes uint64
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		stats, err := dstRM.PullRangeSnapshotFromPeer(ctx, srcRM.StreamAddr(), r1Desc, dstApplier)
		if err != nil {
			close(stopSib)
			sibWG.Wait()
			b.Fatalf("PullRangeSnapshotFromPeer: %v", err)
		}
		totalBytes += stats.TotalBytes
	}
	elapsed := b.Elapsed()
	b.StopTimer()
	close(stopSib)
	sibWG.Wait()

	if elapsed > 0 && totalBytes > 0 {
		mbPerSec := (float64(totalBytes) / (1024 * 1024)) / elapsed.Seconds()
		b.ReportMetric(mbPerSec, "MB/s")
	}
	sibMu.Lock()
	if len(sibLatencies) > 0 {
		slices.Sort(sibLatencies)
		p99 := sibLatencies[(len(sibLatencies)*99)/100]
		b.ReportMetric(float64(p99.Microseconds())/1000.0, "sibling_p99_ms")
	}
	sibMu.Unlock()
}

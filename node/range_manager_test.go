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
	"treedb.dev/objstore"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/loglet/safekeeper"
	"github.com/tree-db/treedb-distributed/rangedir"
	"github.com/tree-db/treedb-distributed/transport/tcp"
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

	// 4. SharedDB + RangeBounds + Backend != nil -> fail closed until M2-5.
	if _, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: "p-val",
		OwnerID:     "o1",
		SharedDB:    db,
		RangeBounds: &b,
		Backend:     objstore.NewMemoryBackend(),
		Prefix:      "cluster/p-val",
		Loglet:      skLoglet,
		ApplyFunc:   makeRangeTestApplyFunc(db),
	}); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for SharedDB + RangeBounds + Backend != nil, got %v", err)
	}
}

// TestSharedDB_InstallRangePreCommitValidationRejectsWithoutMutatingDB verifies
// that InstallRangeFromReader validates PartitionID, Epoch <= active loglet
// epoch, and non-regression of applied watermark BEFORE mutating SharedDB.
func TestSharedDB_InstallRangePreCommitValidationRejectsWithoutMutatingDB(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Build a follower SharedDB with Range 1 already at (Epoch=1, Index>=5) and existing keys.
	rm, err := NewRangeManager(ctx, RangeManagerConfig{
		NodeID:           1,
		OwnerID:          "precommit-node",
		DataDir:          filepath.Join(t.TempDir(), "rm"),
		EngineWorkers:    2,
		ApplyFuncFactory: makeRangeTestApplyFunc,
		CanBatchApply:    canBatchKVCommand,
	})
	if err != nil {
		t.Fatalf("NewRangeManager: %v", err)
	}
	defer func() { _ = rm.Close() }()

	bounds := replication.RangeBounds{StartKey: []byte("k00"), EndKey: []byte("k10")}
	skLoglet, err := rm.Engine().OpenLoglet(ctx, safekeeper.Config{
		PartitionID: "range-1",
		Epoch:       1,
		NodeIDs:     []uint64{1},
		LocalNodeID: 1,
	})
	if err != nil {
		t.Fatalf("OpenLoglet: %v", err)
	}
	defer func() { _ = skLoglet.Close() }()

	// Commit 5 entries through Raft so follower applies indices up to >= 5.
	for i := 1; i <= 5; i++ {
		payload, _ := encodeKVCommand(kvOpPut, fmt.Sprintf("k00/exist-%02d", i), []byte(fmt.Sprintf("orig-%02d", i)))
		if _, err := skLoglet.Append(ctx, replication.CommandEnvelope{
			Version:        replication.EnvelopeVersionV1,
			Watermark:      replication.Watermark{PartitionID: "range-1", Epoch: 1},
			IdempotencyKey: fmt.Sprintf("init-%d", i),
			Payload:        payload,
		}); err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
	}

	follower, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            "range-1",
		OwnerID:                "follower-1",
		SharedDB:               rm.DB(),
		RangeBounds:            &bounds,
		RangeEpoch:             2,
		Loglet:                 skLoglet,
		ApplyFuncFactory:       makeRangeTestApplyFunc,
		CanBatchApply:          canBatchKVCommand,
		AllowNoSnapshotBackend: true,
	}, virtuallog.ReplicaOptions{})
	if err != nil {
		t.Fatalf("OpenReplicaHost: %v", err)
	}
	defer func() { _ = follower.Close() }()

	origWM, err := follower.Watermark()
	if err != nil || origWM.Index < 5 {
		t.Fatalf("initial follower watermark = %+v (err=%v), want index >= 5", origWM, err)
	}

	// Helper to synthesize a valid ExportRangeSnapshotCutStream byte buffer for any (partID, epoch, index).
	buildStream := func(partID string, epoch, index uint64, key, val string) []byte {
		tmpDB, oerr := treedb.Open(treedb.Options{Dir: filepath.Join(t.TempDir(), fmt.Sprintf("src-%s-%d-%d", partID, epoch, index))})
		if oerr != nil {
			t.Fatalf("open src db: %v", oerr)
		}
		defer func() { _ = tmpDB.Close() }()
		bCopy := bounds.Clone()
		ap, aerr := replication.NewStateApplier(tmpDB, replication.Options{
			UseSystemRangeNamespace: true,
			Bounds:                  &bCopy,
		})
		if aerr != nil {
			t.Fatalf("NewStateApplier: %v", aerr)
		}
		wm := replication.Watermark{PartitionID: partID, Epoch: epoch, Term: 1, Index: index}
		if _, aerr := ap.Apply(ctx, replication.CommandEnvelope{
			Version:        replication.EnvelopeVersionV1,
			Watermark:      wm,
			IdempotencyKey: fmt.Sprintf("k-%s-%d-%d", partID, epoch, index),
			Payload:        []byte(val),
		}, func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
			return nil, batch.Set([]byte(key), env.Payload)
		}); aerr != nil {
			t.Fatalf("Apply src: %v", aerr)
		}
		var buf bytes.Buffer
		if _, eerr := replication.ExportRangeSnapshotCutStream(ctx, tmpDB, &buf, wm, replication.RangeSnapshotCutOptions{
			Bounds:                  bounds.Clone(),
			UseSystemRangeNamespace: true,
			Applier:                 ap,
		}); eerr != nil {
			t.Fatalf("ExportRangeSnapshotCutStream: %v", eerr)
		}
		return buf.Bytes()
	}

	verifyUnchanged := func(label string) {
		t.Helper()
		wm, werr := follower.Watermark()
		if werr != nil || wm != origWM {
			t.Fatalf("%s: follower watermark mutated to %+v (err=%v), want %+v", label, wm, werr, origWM)
		}
		for i := 1; i <= 5; i++ {
			k := fmt.Sprintf("k00/exist-%02d", i)
			want := fmt.Sprintf("orig-%02d", i)
			got, gerr := rm.DB().Get([]byte(k))
			if gerr != nil || string(got) != want {
				t.Fatalf("%s: existing key %s damaged: got %q (err=%v), want %q", label, k, string(got), gerr, want)
			}
		}
		if has, gerr := rm.DB().Has([]byte("k00/poison")); gerr != nil || has {
			t.Fatalf("%s: poison key leaked into SharedDB (has=%v err=%v)", label, has, gerr)
		}
	}

	// (a) Wrong partition ID MUST fail closed BEFORE purging/mutating SharedDB!
	wrongPartStream := buildStream("range-999", 1, origWM.Index+10, "k00/poison", "bad-part")
	if _, err := follower.InstallRangeFromReader(ctx, bytes.NewReader(wrongPartStream)); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for wrong partition stream, got %v", err)
	}
	verifyUnchanged("wrong-partition")

	// (b) Future epoch (Epoch=5 > active loglet Epoch=1) MUST fail closed BEFORE mutating SharedDB!
	futureEpochStream := buildStream("range-1", 5, 1, "k00/poison", "bad-epoch")
	if _, err := follower.InstallRangeFromReader(ctx, bytes.NewReader(futureEpochStream)); !errors.Is(err, virtuallog.ErrStaleEpoch) {
		t.Fatalf("expected ErrStaleEpoch for future epoch stream, got %v", err)
	}
	verifyUnchanged("future-epoch")

	// (c) Regressing watermark (Index=2 < origWM.Index) MUST fail closed BEFORE mutating SharedDB!
	staleWMStream := buildStream("range-1", 1, 2, "k00/poison", "stale-wm")
	if _, err := follower.InstallRangeFromReader(ctx, bytes.NewReader(staleWMStream)); !errors.Is(err, virtuallog.ErrStaleEpoch) {
		t.Fatalf("expected ErrStaleEpoch for regressing watermark stream, got %v", err)
	}
	verifyUnchanged("regressing-watermark")
}

// TestSharedDB_ConcurrentMountAndRemoveOverlapIsolation verifies RangeManager
// fences concurrent overlapping MountRange calls and in-flight RemoveRange
// PurgeRangeKeys spans against race/TOCTOU collisions.
func TestSharedDB_ConcurrentMountAndRemoveOverlapIsolation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	rm, err := NewRangeManager(ctx, RangeManagerConfig{
		NodeID:           1,
		OwnerID:          "overlap-node",
		DataDir:          filepath.Join(t.TempDir(), "overlap"),
		EngineWorkers:    4,
		ApplyFuncFactory: makeRangeTestApplyFunc,
		CanBatchApply:    canBatchKVCommand,
	})
	if err != nil {
		t.Fatalf("NewRangeManager: %v", err)
	}
	defer func() { _ = rm.Close() }()

	// Race 8 concurrent MountRange calls on overlapping spans [a0, b0) / [a5, b5) / same RangeID.
	const racers = 8
	start := make(chan struct{})
	var succeeded atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < racers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			desc := rangedir.RangeDescriptor{
				RangeID:        rangedir.RangeID(idx + 1),
				StartKey:       []byte(fmt.Sprintf("a%d", idx%2)),
				EndKey:         []byte("b9"),
				RangeEpoch:     1,
				ConsensusEpoch: 1,
				Voters:         []uint64{1},
			}
			if _, merr := rm.MountRange(ctx, MountRangeConfig{
				Descriptor: desc,
				Role:       virtuallog.RolePrimary,
			}); merr == nil {
				succeeded.Add(1)
			}
		}(i)
	}
	close(start)
	wg.Wait()

	if got := succeeded.Load(); got != 1 {
		t.Fatalf("expected exactly 1 winning overlapping MountRange, got %d", got)
	}
	if got := rm.RangeCount(); got != 1 {
		t.Fatalf("expected RangeCount() == 1, got %d", got)
	}

	// Find the winning range, populate keys, remove it while concurrently
	// attempting overlapping remounts, and verify clean post-removal remount!
	var winnerID rangedir.RangeID
	for i := 1; i <= racers; i++ {
		if h := rm.Host(rangedir.RangeID(i)); h != nil {
			winnerID = rangedir.RangeID(i)
			for k := 0; k < 20; k++ {
				payload, _ := encodeKVCommand(kvOpPut, fmt.Sprintf("a5/key-%03d", k), []byte("val"))
				if _, err := h.Propose(ctx, fmt.Sprintf("p-%d", k), payload, nil); err != nil {
					t.Fatalf("Propose: %v", err)
				}
			}
			break
		}
	}
	if winnerID == 0 {
		t.Fatalf("could not locate winning mounted range")
	}

	removeDone := make(chan error, 1)
	go func() {
		removeDone <- rm.RemoveRange(ctx, winnerID)
	}()

	// Attempt concurrent duplicate RemoveRange (must wait idempotently and return nil).
	if err := rm.RemoveRange(ctx, winnerID); err != nil {
		t.Fatalf("concurrent duplicate RemoveRange: %v", err)
	}
	if err := <-removeDone; err != nil {
		t.Fatalf("RemoveRange: %v", err)
	}

	// After RemoveRange finishes, mounting a fresh non-conflicting range on the
	// cleaned span MUST succeed cleanly with 0 leftover keys!
	reHost, err := rm.MountRange(ctx, MountRangeConfig{
		Descriptor: rangedir.RangeDescriptor{
			RangeID:        winnerID,
			StartKey:       []byte("a0"),
			EndKey:         []byte("b9"),
			RangeEpoch:     2,
			ConsensusEpoch: 2,
			Voters:         []uint64{1},
		},
		Role: virtuallog.RolePrimary,
	})
	if err != nil {
		t.Fatalf("remount after RemoveRange: %v", err)
	}
	if err := reHost.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(db *treedb.DB) error {
		if has, gerr := db.Has([]byte("a5/key-000")); gerr != nil || has {
			return fmt.Errorf("expected purged key a5/key-000 absent after remount, got has=%v err=%v", has, gerr)
		}
		return nil
	}); err != nil {
		t.Fatalf("verify clean remount: %v", err)
	}
}

// TestDedicatedDB_ZeroS3RangeBoundsLiveWALCompactionCatchUp verifies that a
// dedicated-DB (SharedDB == nil) zero-S3 RoleFollower host configured with
// RangeBounds + RangeSnapshotSource catches up cleanly via P2P range streaming
// when it encounters live WAL compaction during SyncOnce.
func TestDedicatedDB_ZeroS3RangeBoundsLiveWALCompactionCatchUp(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Start a 1-node source RangeManager serving range-1 over P2PRangeStreamServer.
	srcRM, err := NewRangeManager(ctx, RangeManagerConfig{
		NodeID:           1,
		OwnerID:          "src-ded",
		DataDir:          filepath.Join(t.TempDir(), "src"),
		EngineWorkers:    2,
		ApplyFuncFactory: makeRangeTestApplyFunc,
		CanBatchApply:    canBatchKVCommand,
	})
	if err != nil {
		t.Fatalf("src NewRangeManager: %v", err)
	}
	defer func() { _ = srcRM.Close() }()

	desc := rangedir.RangeDescriptor{
		RangeID:        1,
		StartKey:       []byte("k00"),
		EndKey:         []byte("k10"),
		RangeEpoch:     1,
		ConsensusEpoch: 1,
		Voters:         []uint64{1},
	}
	srcHost, err := srcRM.MountRange(ctx, MountRangeConfig{
		Descriptor: desc,
		Role:       virtuallog.RolePrimary,
	})
	if err != nil {
		t.Fatalf("src MountRange: %v", err)
	}

	// Write baseline 3 keys so both primary and dedicated-DB follower start at index >= 3.
	for i := 0; i < 3; i++ {
		payload, _ := encodeKVCommand(kvOpPut, fmt.Sprintf("k00/base-%02d", i), []byte(fmt.Sprintf("b-%02d", i)))
		if _, err := srcHost.Propose(ctx, fmt.Sprintf("b-%d", i), payload, nil); err != nil {
			t.Fatalf("base Propose %d: %v", i, err)
		}
	}

	// Open a dedicated-DB (SharedDB == nil, Backend == nil) RoleFollower sharing
	// srcHost's Loglet + pointing RangeSnapshotSource at srcRM's P2P stream server.
	bounds := replication.RangeBounds{StartKey: []byte("k00"), EndKey: []byte("k10")}
	streamCli := tcp.NewP2PRangeStreamClient(tcp.P2PRangeStreamClientConfig{
		PeerAddrs: []string{srcRM.StreamAddr()},
	})
	dedFollower, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            "range-1",
		OwnerID:                "ded-follower",
		DBDir:                  filepath.Join(t.TempDir(), "ded-follower-db"),
		RangeBounds:            &bounds,
		RangeEpoch:             1,
		RangeSnapshotSource:    streamCli,
		Loglet:                 srcHost.VirtualLog().ActiveLoglet(),
		ApplyFuncFactory:       makeRangeTestApplyFunc,
		CanBatchApply:          canBatchKVCommand,
		AllowNoSnapshotBackend: true,
	}, virtuallog.ReplicaOptions{})
	if err != nil {
		t.Fatalf("OpenReplicaHost dedicated-DB zero-S3: %v", err)
	}
	defer func() { _ = dedFollower.CloseLocalOnly() }()

	// Write 15 more keys and compact WAL on srcRM past the follower's watermark!
	var compactWM replication.Watermark
	for i := 0; i < 15; i++ {
		payload, _ := encodeKVCommand(kvOpPut, fmt.Sprintf("k00/comp-%02d", i), []byte(fmt.Sprintf("c-%02d", i)))
		res, err := srcHost.Propose(ctx, fmt.Sprintf("c-%d", i), payload, nil)
		if err != nil {
			t.Fatalf("comp Propose %d: %v", i, err)
		}
		compactWM = res.Watermark
	}
	if err := srcRM.CompactRangeWAL(ctx, 1, compactWM.Index); err != nil {
		t.Fatalf("CompactRangeWAL: %v", err)
	}
	// Write 3 post-compaction tail keys.
	var finalWM replication.Watermark
	for i := 0; i < 3; i++ {
		payload, _ := encodeKVCommand(kvOpPut, fmt.Sprintf("k00/tail-%02d", i), []byte(fmt.Sprintf("t-%02d", i)))
		res, err := srcHost.Propose(ctx, fmt.Sprintf("t-%d", i), payload, nil)
		if err != nil {
			t.Fatalf("tail Propose %d: %v", i, err)
		}
		finalWM = res.Watermark
	}

	// Live SyncOnce on dedicated-DB zero-S3 follower MUST catch up via P2P range
	// streaming AND replay the post-compaction WAL tail!
	gotWM, err := dedFollower.SyncOnce(ctx)
	if err != nil {
		t.Fatalf("dedicated-DB zero-S3 SyncOnce after live WAL compaction: %v", err)
	}
	if gotWM != finalWM {
		t.Fatalf("dedicated-DB follower watermark = %+v, want %+v", gotWM, finalWM)
	}
	if srcRM.StreamsServed() == 0 {
		t.Fatalf("expected P2P stream to be served for dedicated-DB zero-S3 catch-up")
	}
	if err := dedFollower.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(db *treedb.DB) error {
		got, gerr := db.Get([]byte("k00/comp-14"))
		if gerr != nil || string(got) != "c-14" {
			return fmt.Errorf("comp-14 = %q (err=%v)", string(got), gerr)
		}
		got, gerr = db.Get([]byte("k00/tail-02"))
		if gerr != nil || string(got) != "t-02" {
			return fmt.Errorf("tail-02 = %q (err=%v)", string(got), gerr)
		}
		return nil
	}); err != nil {
		t.Fatalf("verify dedicated-DB follower data: %v", err)
	}
}

// TestAdminAPI_PromoteReplicaRejectsInvalidPrevEpoch verifies upfront
// fail-closed validation when PrevEpoch >= NextEpoch AND verifies that
// zero-S3 unmounted AdminPromoteReplica drains committed PrevEpoch Safekeeper
// writes on top of the P2P-hydrated range snapshot before opening NextEpoch.
func TestAdminAPI_PromoteReplicaRejectsInvalidPrevEpoch(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	skSrv, err := NewSafekeeperServer(SafekeeperServerConfig{
		NodeID:   1,
		DataDir:  filepath.Join(t.TempDir(), "sk-prev"),
		HTTPAddr: "127.0.0.1:0",
		RaftAddr: "127.0.0.1:0",
		Peers:    map[uint64]string{1: "127.0.0.1:0"},
	})
	if err != nil {
		t.Fatalf("NewSafekeeperServer: %v", err)
	}
	defer func() { _ = skSrv.Close(context.Background()) }()

	// Seed a source peer at Epoch=1 with base keys in [k00, k10).
	srcRM, err := NewRangeManager(ctx, RangeManagerConfig{
		NodeID:           11,
		OwnerID:          "src-prev",
		DataDir:          filepath.Join(t.TempDir(), "src-prev"),
		EngineWorkers:    2,
		ApplyFuncFactory: makeRangeTestApplyFunc,
		CanBatchApply:    canBatchKVCommand,
	})
	if err != nil {
		t.Fatalf("NewRangeManager src: %v", err)
	}
	defer func() { _ = srcRM.Close() }()

	srcHost, err := srcRM.MountRange(ctx, MountRangeConfig{
		Descriptor: rangedir.RangeDescriptor{
			RangeID:        1,
			StartKey:       []byte("k00"),
			EndKey:         []byte("k10"),
			RangeEpoch:     1,
			ConsensusEpoch: 1,
			Voters:         []uint64{11},
		},
		Role: virtuallog.RolePrimary,
	})
	if err != nil {
		t.Fatalf("src MountRange: %v", err)
	}
	basePayload, _ := encodeKVCommand(kvOpPut, "k00/from-e1", []byte("e1-val"))
	if _, err := srcHost.Propose(ctx, "e1-k", basePayload, nil); err != nil {
		t.Fatalf("src Propose: %v", err)
	}

	// Append a committed Epoch-2 write directly onto skSrv (ahead of the Epoch-1 P2P snapshot).
	// Note: Node's default makeNodeApplyFunc writes KV keys under "kv/<key>", so use a key
	// inside [k00, k10) via a valid range [kv/, kw) or verify with the matching range!
	dynNode, err := NewNode(ctx, NodeConfig{
		Mode:               ModeCloudHot,
		ControlPlaneNodeID: "dyn-prev-check",
		ControlPlaneURL:    "http://127.0.0.1:1",
		OwnerID:            "dyn-owner",
		DataDir:            filepath.Join(t.TempDir(), "dyn-prev"),
		HTTPAddr:           "127.0.0.1:0",
	})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	defer func() { _ = dynNode.Close(context.Background()) }()

	// 1. PrevEpoch >= NextEpoch MUST fail closed upfront with ErrInvalidConfig.
	for _, prev := range []uint64{3, 4} {
		if _, err := dynNode.AdminPromoteReplica(ctx, AdminPromoteReplicaRequest{
			PartitionID:     "range-1",
			PrevEpoch:       prev,
			NextEpoch:       3,
			Tier:            controlplane.TierHot,
			SafekeeperAddrs: []string{skSrv.HTTPURL()},
			StartKey:        []byte("k00"),
			EndKey:          []byte("k10"),
			RangeBoundsSet:  true,
			PeerStreamAddrs: []string{srcRM.StreamAddr()},
		}); !errors.Is(err, virtuallog.ErrInvalidConfig) {
			t.Fatalf("PrevEpoch=%d >= NextEpoch=3: expected ErrInvalidConfig, got %v", prev, err)
		}
	}

	// 2. Append an Epoch-2 write whose "kv/..." key falls inside [k00, kz) and verify
	// unmounted zero-S3 AdminPromoteReplica(PrevEpoch=2, NextEpoch=3) drains Epoch 2
	// completely on top of the Epoch-1 P2P snapshot!
	srcHost2, err := srcRM.MountRange(ctx, MountRangeConfig{
		Descriptor: rangedir.RangeDescriptor{
			RangeID:        2,
			StartKey:       []byte("ka"),
			EndKey:         []byte("kz"),
			RangeEpoch:     1,
			ConsensusEpoch: 1,
			Voters:         []uint64{11},
		},
		Role: virtuallog.RolePrimary,
	})
	if err != nil {
		t.Fatalf("src MountRange 2: %v", err)
	}
	p1, _ := encodeKVCommand(kvOpPut, "ka-e1", []byte("v1"))
	if _, err := srcHost2.Propose(ctx, "r2-e1", p1, nil); err != nil {
		t.Fatalf("src2 Propose: %v", err)
	}
	rsl2, err := NewRemoteSafekeeperLoglet(ctx, RemoteSafekeeperConfig{
		PartitionID: "range-2",
		Epoch:       2,
		Addrs:       []string{skSrv.HTTPURL()},
	})
	if err != nil {
		t.Fatalf("NewRemoteSafekeeperLoglet e2: %v", err)
	}
	e2Payload, _ := encodeKVCommand(kvOpPut, "e2-only", []byte("drained-e2"))
	e2WM, err := rsl2.Append(ctx, replication.CommandEnvelope{
		Version:        replication.EnvelopeVersionV1,
		Watermark:      replication.Watermark{PartitionID: "range-2", Epoch: 2},
		IdempotencyKey: "r2-e2-1",
		Payload:        e2Payload,
	})
	_ = rsl2.Close()
	if err != nil {
		t.Fatalf("append e2: %v", err)
	}

	st, err := dynNode.AdminPromoteReplica(ctx, AdminPromoteReplicaRequest{
		PartitionID:     "range-2",
		PrevEpoch:       2,
		NextEpoch:       3,
		Tier:            controlplane.TierHot,
		SafekeeperAddrs: []string{skSrv.HTTPURL()},
		StartKey:        []byte("ka"),
		EndKey:          []byte("kz"),
		RangeBoundsSet:  true,
		RangeEpoch:      1,
		PeerStreamAddrs: []string{srcRM.StreamAddr()},
	})
	if err != nil {
		t.Fatalf("AdminPromoteReplica with PrevEpoch=2 drain: %v", err)
	}
	if st.Epoch != 3 || st.Watermark.Epoch != 2 || st.Watermark.Index < e2WM.Index {
		t.Fatalf("expected drained Epoch-2 watermark >= %+v under Epoch 3, got %+v", e2WM, st)
	}
	mp := dynNode.getPartition("range-2")
	if err := mp.host.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(db *treedb.DB) error {
		got, gerr := db.Get([]byte("kv/e2-only"))
		if gerr != nil || string(got) != "drained-e2" {
			return fmt.Errorf("kv/e2-only = %q (err=%v), want drained-e2", string(got), gerr)
		}
		return nil
	}); err != nil {
		t.Fatalf("verify drained Epoch-2 write on dynNode: %v", err)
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

// TestRangeManager_RemoveRange_DeadQuorumReturnsQuickly verifies that removing a
// 3-voter range after losing quorum (2 of 3 peers closed/unreachable) does NOT
// hang in linearizable skLoglet.Watermark(ctx) / WaitLeader and returns cleanly
// in < 1s.
func TestRangeManager_RemoveRange_DeadQuorumReturnsQuickly(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	desc := rangedir.RangeDescriptor{
		RangeID:        1,
		StartKey:       []byte("k00"),
		EndKey:         []byte("k10"),
		RangeEpoch:     1,
		ConsensusEpoch: 1,
		Voters:         []uint64{1, 2, 3},
	}

	rms := make([]*RangeManager, 3)
	for i := 0; i < 3; i++ {
		rm, err := NewRangeManager(ctx, RangeManagerConfig{
			NodeID:           uint64(i + 1),
			OwnerID:          fmt.Sprintf("deadq-node-%d", i+1),
			DataDir:          filepath.Join(t.TempDir(), fmt.Sprintf("node-%d", i+1)),
			RaftAddr:         "127.0.0.1:0",
			P2PStreamAddr:    "127.0.0.1:0",
			EngineWorkers:    2,
			TickInterval:     10 * time.Millisecond,
			ElectionTick:     5,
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

	for i, rm := range rms {
		id := uint64(i + 1)
		for j, peer := range rms {
			peerID := uint64(j + 1)
			if peerID != id {
				rm.SetPeerAddr(peerID, peer.RaftAddr(), peer.StreamAddr())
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
				mountErrs <- fmt.Errorf("node %d MountRange: %w", idx+1, err)
			}
		}(i, rm, role)
	}
	mountWG.Wait()
	close(mountErrs)
	for merr := range mountErrs {
		t.Fatalf("%v", merr)
	}

	// Commit a few writes while all 3 voters are alive so local watermark > 0.
	h0 := rms[0].Host(desc.RangeID)
	if h0 == nil {
		t.Fatalf("node 1 missing host for range 1")
	}
	for i := 0; i < 3; i++ {
		payload, _ := encodeKVCommand(kvOpPut, fmt.Sprintf("k00/key-%d", i), []byte("v"))
		if _, err := h0.Propose(ctx, fmt.Sprintf("dq-%d", i), payload, nil); err != nil {
			t.Fatalf("Propose(%d): %v", i, err)
		}
	}

	// Kill peers 2 and 3 so node 1 loses quorum permanently.
	_ = rms[1].Close()
	rms[1] = nil
	_ = rms[2].Close()
	rms[2] = nil

	// Wait past election timeout so node 1 has no active leader quorum.
	time.Sleep(120 * time.Millisecond)

	remCtx, remCancel := context.WithTimeout(ctx, 1*time.Second)
	defer remCancel()
	start := time.Now()
	err := rms[0].RemoveRange(remCtx, desc.RangeID)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("RemoveRange on dead quorum failed after %v: %v", elapsed, err)
	}
	if elapsed >= 1*time.Second {
		t.Fatalf("RemoveRange on dead quorum took %v, want < 1s", elapsed)
	}
	if rms[0].Host(desc.RangeID) != nil {
		t.Fatalf("expected range 1 to be unmounted after RemoveRange")
	}
	if got, gerr := rms[0].DB().Get([]byte("k00/key-0")); gerr == nil && len(got) > 0 {
		t.Fatalf("expected range 1 keys to be purged after RemoveRange, got %q", string(got))
	}
}

// TestRangeManager_SortedSpanOverlapRejection verifies that the O(log R) sorted
// span index enforces exact interval overlap rejection across predecessor,
// successor, full-span, unbounded-end, identical-start, adjacent-ok, remove,
// and UpdateRangeBounds transitions.
func TestRangeManager_SortedSpanOverlapRejection(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	rm, err := NewRangeManager(ctx, RangeManagerConfig{
		NodeID:           1,
		OwnerID:          "span-overlap-test",
		DataDir:          filepath.Join(t.TempDir(), "span-overlap"),
		RaftAddr:         "127.0.0.1:0",
		P2PStreamAddr:    "127.0.0.1:0",
		EngineWorkers:    2,
		ApplyFuncFactory: makeRangeTestApplyFunc,
		CanBatchApply:    canBatchKVCommand,
	})
	if err != nil {
		t.Fatalf("NewRangeManager: %v", err)
	}
	defer func() { _ = rm.Close() }()

	mount := func(id rangedir.RangeID, start, end string) error {
		var s, e []byte
		if start != "" {
			s = []byte(start)
		}
		if end != "" {
			e = []byte(end)
		}
		_, merr := rm.MountRange(ctx, MountRangeConfig{
			Descriptor: rangedir.RangeDescriptor{
				RangeID:        id,
				StartKey:       s,
				EndKey:         e,
				RangeEpoch:     1,
				ConsensusEpoch: 1,
				Voters:         []uint64{1},
			},
			Role: virtuallog.RolePrimary,
		})
		return merr
	}

	// Mount non-contiguous ranges out of order: [d, g), [m, p), [a, c).
	if err := mount(10, "d", "g"); err != nil {
		t.Fatalf("mount [d,g): %v", err)
	}
	if err := mount(20, "m", "p"); err != nil {
		t.Fatalf("mount [m,p): %v", err)
	}
	if err := mount(30, "a", "c"); err != nil {
		t.Fatalf("mount [a,c): %v", err)
	}

	// Exact overlap cases that MUST be rejected with ErrInvalidConfig.
	overlaps := []struct {
		name       string
		id         rangedir.RangeID
		start, end string
	}{
		{"same-start", 100, "d", "e"},
		{"inside-predecessor", 101, "e", "f"},
		{"pred-tail-overlap", 102, "f", "h"},
		{"succ-head-overlap", 103, "k", "n"},
		{"bridges-multiple", 104, "b", "o"},
		{"full-keyspace", 105, "", ""},
		{"unbounded-end-overlaps-succ", 106, "h", ""},
		{"empty-start-overlaps-first", 107, "", "b"},
	}
	for _, tc := range overlaps {
		err := mount(tc.id, tc.start, tc.end)
		if !errors.Is(err, virtuallog.ErrInvalidConfig) {
			t.Fatalf("overlap case %s [%q,%q): err=%v, want ErrInvalidConfig", tc.name, tc.start, tc.end, err)
		}
	}

	// Adjacent and gap intervals MUST succeed: ["", a), [c, d), [g, m), [p, +inf).
	if err := mount(40, "", "a"); err != nil {
		t.Fatalf("mount [\"\",a): %v", err)
	}
	if err := mount(50, "c", "d"); err != nil {
		t.Fatalf("mount [c,d): %v", err)
	}
	if err := mount(60, "g", "m"); err != nil {
		t.Fatalf("mount [g,m): %v", err)
	}
	if err := mount(70, "p", ""); err != nil {
		t.Fatalf("mount [p,\"\"): %v", err)
	}

	// Now full keyspace is covered; any additional interval must be rejected.
	if err := mount(108, "q", "r"); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("expected overlap with [p,+inf), got %v", err)
	}

	// Shrink range 60 [g, m) -> [g, j) via UpdateRangeBounds, then mount [j, m) cleanly.
	if err := rm.UpdateRangeBounds(60, []byte("g"), []byte("j"), 2); err != nil {
		t.Fatalf("UpdateRangeBounds(60 -> [g,j)): %v", err)
	}
	if err := mount(61, "j", "m"); err != nil {
		t.Fatalf("mount [j,m) after split shrink: %v", err)
	}
	// Expanding range 60 back across [j, m) must fail without corrupting index.
	if err := rm.UpdateRangeBounds(60, []byte("g"), []byte("k"), 3); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("expected UpdateRangeBounds overlap error, got %v", err)
	}

	// Remove range 61 [j, m) and re-expand range 60 -> [g, m) (merge).
	if err := rm.RemoveRange(ctx, 61); err != nil {
		t.Fatalf("RemoveRange(61): %v", err)
	}
	if err := rm.UpdateRangeBounds(60, []byte("g"), []byte("m"), 3); err != nil {
		t.Fatalf("UpdateRangeBounds(60 -> [g,m)) after remove: %v", err)
	}
}

// BenchmarkRangeManager_Mount2000Ranges measures mounting 2,000 contiguous
// ranges onto one RangeManager to benchmark MountRange overlap checking.
func BenchmarkRangeManager_Mount2000Ranges(b *testing.B) {
	ctx := context.Background()
	const numRanges = 2000
	descs := make([]rangedir.RangeDescriptor, numRanges)
	for i := 0; i < numRanges; i++ {
		descs[i] = rangedir.RangeDescriptor{
			RangeID:        rangedir.RangeID(i + 1),
			StartKey:       []byte(fmt.Sprintf("k%06d", i*10)),
			EndKey:         []byte(fmt.Sprintf("k%06d", (i+1)*10)),
			RangeEpoch:     1,
			ConsensusEpoch: 1,
			Voters:         []uint64{1},
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		b.StopTimer()
		rm, err := NewRangeManager(ctx, RangeManagerConfig{
			NodeID:           1,
			OwnerID:          "bench-mount-2000",
			DataDir:          filepath.Join(b.TempDir(), fmt.Sprintf("m2000-%d", iter)),
			RaftAddr:         "127.0.0.1:0",
			P2PStreamAddr:    "127.0.0.1:0",
			EngineWorkers:    4,
			TickInterval:     50 * time.Millisecond,
			ElectionTick:     5,
			HeartbeatTick:    1,
			ApplyFuncFactory: makeRangeTestApplyFunc,
			CanBatchApply:    canBatchKVCommand,
		})
		if err != nil {
			b.Fatalf("NewRangeManager: %v", err)
		}
		b.StartTimer()
		for i := range descs {
			if _, err := rm.MountRange(ctx, MountRangeConfig{
				Descriptor: descs[i],
				Role:       virtuallog.RolePrimary,
			}); err != nil {
				b.Fatalf("MountRange(%d): %v", i+1, err)
			}
		}
		b.StopTimer()
		_ = rm.Close()
	}
}

// BenchmarkRangeSpanIndex_OverlapCheck2000 directly benchmarks the O(log R)
// sorted span index against an O(R) linear map scan across 2,000 mounted ranges.
func BenchmarkRangeSpanIndex_OverlapCheck2000(b *testing.B) {
	const numRanges = 2000
	descs := make([]rangedir.RangeDescriptor, numRanges)
	for i := 0; i < numRanges; i++ {
		descs[i] = rangedir.RangeDescriptor{
			RangeID:        rangedir.RangeID(i + 1),
			StartKey:       []byte(fmt.Sprintf("k%06d", i*10)),
			EndKey:         []byte(fmt.Sprintf("k%06d", (i+1)*10)),
			RangeEpoch:     1,
			ConsensusEpoch: 1,
		}
	}

	b.Run("O_logR_SortedSpanIndex_Mount2000", func(b *testing.B) {
		b.ReportAllocs()
		for iter := 0; iter < b.N; iter++ {
			var idx rangeSpanIndex
			for i := range descs {
				d := descs[i]
				pos, _, overlaps := idx.findOverlap(d.StartKey, d.EndKey)
				if overlaps {
					b.Fatalf("unexpected overlap at %d", i)
				}
				idx.insertAt(pos, rangeSpanEntry{
					startKey: d.StartKey,
					endKey:   d.EndKey,
					rangeID:  d.RangeID,
					state:    rangeSpanMounted,
				})
			}
		}
	})

	b.Run("O_R_LinearMapScan_Mount2000", func(b *testing.B) {
		b.ReportAllocs()
		for iter := 0; iter < b.N; iter++ {
			m := make(map[rangedir.RangeID]rangedir.RangeDescriptor, numRanges)
			for i := range descs {
				d := descs[i]
				for _, existing := range m {
					if existing.OverlapsSpan(d.StartKey, d.EndKey) {
						b.Fatalf("unexpected overlap at %d", i)
					}
				}
				m[d.RangeID] = d
			}
		}
	})
}

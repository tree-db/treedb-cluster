package safekeeper_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	"go.etcd.io/raft/v3/raftpb"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/loglet/safekeeper"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

func TestDiskWALStore_MustSyncFsyncElisionAndFsyncCount(t *testing.T) {
	dir := t.TempDir()
	wal, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{})
	if err != nil {
		t.Fatalf("OpenDiskWALStore: %v", err)
	}

	if got := wal.FsyncCount(); got != 0 {
		t.Fatalf("initial FsyncCount = %d, want 0", got)
	}

	// Empty Save is a complete no-op.
	if err := wal.Save(nil, nil, nil); err != nil {
		t.Fatalf("empty Save: %v", err)
	}
	if got := wal.FsyncCount(); got != 0 {
		t.Fatalf("FsyncCount after empty Save = %d, want 0", got)
	}

	// 1. Initial HardState + entry must sync (1 fsync).
	if err := wal.Save(makeHS(1, 1, 1), nil, []*raftpb.Entry{
		makeEntry(1, 1, []byte("e1")),
		makeEntry(1, 2, []byte("e2")),
		makeEntry(1, 3, []byte("e3")),
	}); err != nil {
		t.Fatalf("Save entries: %v", err)
	}
	if got := wal.FsyncCount(); got != 1 {
		t.Fatalf("FsyncCount after entry batch = %d, want 1", got)
	}

	// 2. Identical HardState-only Save is a complete no-op (0 writes, 0 fsyncs).
	if err := wal.Save(makeHS(1, 1, 1), nil, nil); err != nil {
		t.Fatalf("Save identical HS: %v", err)
	}
	if got := wal.FsyncCount(); got != 1 {
		t.Fatalf("FsyncCount after identical HS = %d, want 1", got)
	}

	// 3. Commit-only HardState advances must NOT call os.File.Sync().
	for c := uint64(2); c <= 3; c++ {
		if err := wal.Save(makeHS(1, 1, c), nil, nil); err != nil {
			t.Fatalf("Save commit-only HS (%d): %v", c, err)
		}
	}
	if got := wal.FsyncCount(); got != 1 {
		t.Fatalf("FsyncCount after commit-only HS updates = %d, want 1 (fsync elided)", got)
	}

	// Load must reflect the page-cache commit-only HardState update.
	st, err := wal.Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if st.HardState.GetCommit() != 3 {
		t.Fatalf("loaded Commit = %d, want 3", st.HardState.GetCommit())
	}

	// 4. Vote change MUST sync.
	if err := wal.Save(makeHS(1, 2, 3), nil, nil); err != nil {
		t.Fatalf("Save vote change: %v", err)
	}
	if got := wal.FsyncCount(); got != 2 {
		t.Fatalf("FsyncCount after vote change = %d, want 2", got)
	}

	// 5. Term change MUST sync.
	if err := wal.Save(makeHS(2, 2, 3), nil, nil); err != nil {
		t.Fatalf("Save term change: %v", err)
	}
	if got := wal.FsyncCount(); got != 3 {
		t.Fatalf("FsyncCount after term change = %d, want 3", got)
	}

	// 6. Snapshot MUST sync.
	snap := makeSnap(2, 2, []byte("snap"), []uint64{1, 2, 3})
	if err := wal.Save(makeHS(2, 2, 3), snap, nil); err != nil {
		t.Fatalf("Save snapshot: %v", err)
	}
	if got := wal.FsyncCount(); got != 4 {
		t.Fatalf("FsyncCount after snapshot = %d, want 4", got)
	}

	// Another commit-only update before Close should be flushed cleanly on Close.
	if err := wal.Save(makeHS(2, 2, 3), nil, []*raftpb.Entry{makeEntry(2, 3, []byte("e3-t2"))}); err != nil {
		t.Fatalf("Save e3-t2: %v", err)
	}
	if err := wal.Save(makeHS(2, 2, 3), nil, nil); err != nil {
		t.Fatalf("Save duplicate HS: %v", err)
	}
	if got := wal.FsyncCount(); got != 5 {
		t.Fatalf("FsyncCount before Close = %d, want 5", got)
	}
	if err := wal.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// Close with no unsynced trailing writes does not do a redundant fsync.
	if got := wal.FsyncCount(); got != 5 {
		t.Fatalf("FsyncCount after Close = %d, want 5", got)
	}

	// Reopen and verify persisted state.
	wal2, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{})
	if err != nil {
		t.Fatalf("reopen DiskWALStore: %v", err)
	}
	defer func() { _ = wal2.Close() }()
	st2, err := wal2.Load()
	if err != nil {
		t.Fatalf("Load reopened: %v", err)
	}
	if st2.HardState.GetTerm() != 2 || st2.HardState.GetVote() != 2 || st2.HardState.GetCommit() != 3 {
		t.Fatalf("reopened HardState = %+v, want term=2 vote=2 commit=3", st2.HardState)
	}
	if st2.Snapshot == nil || st2.Snapshot.GetMetadata().GetIndex() != 2 {
		t.Fatalf("reopened Snapshot = %+v, want index=2", st2.Snapshot)
	}
	if len(st2.Entries) != 1 || string(st2.Entries[0].GetData()) != "e3-t2" {
		t.Fatalf("reopened Entries = %+v, want [e3-t2]", st2.Entries)
	}

	// DisableSync: true MUST keep FsyncCount == 0.
	noSyncDir := t.TempDir()
	noSyncWAL, err := safekeeper.OpenDiskWALStore(noSyncDir, safekeeper.DiskWALOptions{DisableSync: true})
	if err != nil {
		t.Fatalf("OpenDiskWALStore DisableSync: %v", err)
	}
	if err := noSyncWAL.Save(makeHS(1, 1, 1), nil, []*raftpb.Entry{makeEntry(1, 1, []byte("ns"))}); err != nil {
		t.Fatalf("noSync Save: %v", err)
	}
	if err := noSyncWAL.Close(); err != nil {
		t.Fatalf("noSync Close: %v", err)
	}
	if got := noSyncWAL.FsyncCount(); got != 0 {
		t.Fatalf("DisableSync FsyncCount = %d, want 0", got)
	}
}

func TestSafekeeper_DiskWAL_MustSyncFsyncBudget(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	wals := make(map[uint64]*safekeeper.DiskWALStore, 3)
	for _, id := range []uint64{1, 2, 3} {
		w, err := safekeeper.OpenDiskWALStore(filepath.Join(t.TempDir(), fmt.Sprintf("n%d", id)), safekeeper.DiskWALOptions{})
		if err != nil {
			t.Fatalf("OpenDiskWALStore node %d: %v", id, err)
		}
		wals[id] = w
	}

	sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID: "mustsync-budget",
		Epoch:       1,
		NodeIDs:     []uint64{1, 2, 3},
		// Use a generous election timeout (2s; initial election still completes
		// immediately via NewClusterLoglet's startup campaign nudge) so real
		// disk fsync or CI scheduling stalls during the 40-write budget window
		// do not trigger spurious Raft elections or sk.Append client retries.
		TickInterval:  20 * time.Millisecond,
		ElectionTick:  100,
		HeartbeatTick: 1,
		Transport:     safekeeper.NewMemoryTransport(101),
		WALFactory:    func(id uint64) safekeeper.WALStore { return wals[id] },
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet: %v", err)
	}
	defer func() { _ = sk.Close() }()

	type walSnapshot struct {
		fsyncs  int64
		lastIdx uint64
		term    uint64
		commit  uint64
	}
	waitWALSettled := func(label string, minIndex, minTerm uint64) map[uint64]walSnapshot {
		t.Helper()
		const (
			pollInterval = 10 * time.Millisecond
			quietChecks  = 3 // 3 consecutive unchanged 10ms intervals (30ms quiet)
			timeout      = 5 * time.Second
		)
		deadline := time.Now().Add(timeout)
		reached := make(map[uint64]bool, len(wals))
		prev := make(map[uint64]int64, len(wals))
		stableIntervals := 0
		ticker := time.NewTicker(pollInterval)
		defer ticker.Stop()

		for {
			allReached := true
			for id, w := range wals {
				if reached[id] {
					continue
				}
				st, err := w.Load()
				if err != nil {
					t.Fatalf("%s: node %d WAL Load: %v", label, id, err)
				}
				var lastIdx uint64
				if n := len(st.Entries); n > 0 {
					lastIdx = st.Entries[n-1].GetIndex()
				}
				if lastIdx >= minIndex && st.HardState.GetCommit() >= lastIdx && st.HardState.GetTerm() >= minTerm {
					reached[id] = true
				} else {
					allReached = false
				}
			}

			if allReached {
				if len(prev) == 0 {
					for id, w := range wals {
						prev[id] = w.FsyncCount()
					}
					stableIntervals = 0
				} else {
					changed := false
					for id, w := range wals {
						cur := w.FsyncCount()
						if cur != prev[id] {
							prev[id] = cur
							changed = true
						}
					}
					if changed {
						stableIntervals = 0
					} else {
						stableIntervals++
						if stableIntervals >= quietChecks {
							snaps := make(map[uint64]walSnapshot, len(wals))
							raced := false
							for id, w := range wals {
								st, err := w.Load()
								if err != nil {
									t.Fatalf("%s: node %d final WAL Load: %v", label, id, err)
								}
								cur := w.FsyncCount()
								if cur != prev[id] {
									prev[id] = cur
									raced = true
									break
								}
								var lastIdx uint64
								if n := len(st.Entries); n > 0 {
									lastIdx = st.Entries[n-1].GetIndex()
								}
								if lastIdx < minIndex || st.HardState.GetCommit() < lastIdx || st.HardState.GetTerm() < minTerm {
									reached[id] = false
									raced = true
									break
								}
								snaps[id] = walSnapshot{
									fsyncs:  cur,
									lastIdx: lastIdx,
									term:    st.HardState.GetTerm(),
									commit:  st.HardState.GetCommit(),
								}
							}
							if !raced {
								return snaps
							}
							stableIntervals = 0
						}
					}
				}
			} else {
				clear(prev)
				stableIntervals = 0
			}

			if time.Now().After(deadline) {
				counts := make(map[uint64]int64, len(wals))
				for id, w := range wals {
					counts[id] = w.FsyncCount()
				}
				t.Fatalf("%s: timed out waiting for WAL quiescence (minIndex=%d minTerm=%d reached=%v fsyncs=%v)",
					label, minIndex, minTerm, reached, counts)
			}
			select {
			case <-ctx.Done():
				t.Fatalf("%s: context done waiting for WAL quiescence: %v", label, ctx.Err())
			case <-ticker.C:
			}
		}
	}

	leader, err := sk.WaitLeader(ctx)
	if err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}
	// Warm up one write directly on the elected leader so initial election,
	// no-op commit fsyncs, and follower status updates settle without startup
	// leadCh updates triggering a duplicate warmup proposal.
	warmupWM, err := sk.AppendToNode(ctx, leader, replication.CommandEnvelope{
		Watermark: replication.Watermark{PartitionID: "mustsync-budget", Epoch: 1},
		Payload:   []byte("warmup"),
	})
	if err != nil {
		t.Fatalf("warmup AppendToNode: %v", err)
	}
	// Wait until all 3 nodes have persisted/committed the warmup entry and
	// fsync counts remain quiescent before snapshotting the baseline.
	before := waitWALSettled("warmup", warmupWM.Index, warmupWM.Term)

	const numWrites = 40
	payload := bytes.Repeat([]byte("m"), 256)
	var lastWM replication.Watermark
	for i := 0; i < numWrites; i++ {
		wm, err := sk.Append(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: "mustsync-budget", Epoch: 1},
			IdempotencyKey: fmt.Sprintf("k-%d", i),
			Payload:        payload,
		})
		if err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
		lastWM = wm
	}
	after := waitWALSettled("post-writes", lastWM.Index, lastWM.Term)

	for _, id := range []uint64{1, 2, 3} {
		if after[id].lastIdx < before[id].lastIdx || after[id].term < before[id].term {
			t.Fatalf("node %d WAL regressed: before=%+v after=%+v", id, before[id], after[id])
		}
		fsyncDelta := after[id].fsyncs - before[id].fsyncs
		entryDelta := int64(after[id].lastIdx - before[id].lastIdx)
		termDelta := int64(after[id].term - before[id].term)
		if entryDelta < numWrites {
			t.Fatalf("node %d persisted entry delta = %d, want >= %d (before=%+v after=%+v)",
				id, entryDelta, numWrites, before[id], after[id])
		}
		if fsyncDelta <= 0 {
			t.Fatalf("node %d fsync delta = %d, want > 0", id, fsyncDelta)
		}
		// With MustSync elision, each persisted log entry does <= 1 fsync per
		// node (commit-only HardState updates do not trigger a second fsync).
		// If an extreme host stall still triggers a Raft term advance, each
		// term change can add at most 2 MustSync fsyncs (Term/Vote HardState +
		// conflict-overwritten uncommitted tail), while un-elided commit-only
		// fsyncs still blow past this budget (~2 * numWrites).
		maxAllowed := entryDelta + 2*termDelta
		if fsyncDelta > maxAllowed {
			t.Fatalf("node %d fsync delta = %d > maxAllowed %d (writes=%d entries=%d termDelta=%d); commit-only fsyncs were not elided",
				id, fsyncDelta, maxAllowed, numWrites, entryDelta, termDelta)
		}
	}
}

func TestGroupWALStore_RoundTripCrashReopenTornTailAndCorruption(t *testing.T) {
	dir := t.TempDir()
	gwal, err := safekeeper.OpenGroupWALStore(dir, safekeeper.DiskWALOptions{})
	if err != nil {
		t.Fatalf("OpenGroupWALStore: %v", err)
	}

	// Second concurrent writer must be rejected with ErrWALLocked.
	if _, err := safekeeper.OpenGroupWALStore(dir, safekeeper.DiskWALOptions{}); !errors.Is(err, safekeeper.ErrWALLocked) {
		t.Fatalf("expected ErrWALLocked for concurrent writer, got %v", err)
	}

	gA := gwal.ForGroup("part-a#1")
	gB := gwal.ForGroup("part-b#1")

	if err := gA.Save(makeHS(1, 1, 2), nil, []*raftpb.Entry{
		makeEntry(1, 1, []byte("a1")),
		makeEntry(1, 2, []byte("a2")),
		makeEntry(1, 3, []byte("a3-old")),
	}); err != nil {
		t.Fatalf("gA Save 1: %v", err)
	}
	if err := gB.Save(makeHS(1, 2, 1), nil, []*raftpb.Entry{
		makeEntry(1, 1, []byte("b1")),
		makeEntry(1, 2, []byte("b2")),
	}); err != nil {
		t.Fatalf("gB Save 1: %v", err)
	}
	// Term conflict suffix overwrite on gA.
	if err := gA.Save(makeHS(2, 2, 3), nil, []*raftpb.Entry{
		makeEntry(2, 3, []byte("a3-new")),
	}); err != nil {
		t.Fatalf("gA Save 2: %v", err)
	}
	// Commit-only HardState update on gB must not increment FsyncCount.
	fsyncBeforeCommitOnly := gwal.FsyncCount()
	if err := gB.Save(makeHS(1, 2, 2), nil, nil); err != nil {
		t.Fatalf("gB commit-only Save: %v", err)
	}
	if gwal.FsyncCount() != fsyncBeforeCommitOnly {
		t.Fatalf("GroupWALStore FsyncCount incremented on commit-only HS (%d -> %d)", fsyncBeforeCommitOnly, gwal.FsyncCount())
	}

	// Closing a per-group handle must NOT close the parent GroupWALStore.
	if err := gA.Close(); err != nil {
		t.Fatalf("gA Close: %v", err)
	}
	if err := gA.Save(makeHS(2, 2, 3), nil, []*raftpb.Entry{makeEntry(2, 4, []byte("x"))}); !errors.Is(err, virtuallog.ErrClosed) {
		t.Fatalf("expected ErrClosed on closed handle, got %v", err)
	}
	// gB and a fresh handle for part-a#1 still work!
	stAOpen, err := gwal.ForGroup("part-a#1").Load()
	if err != nil {
		t.Fatalf("reattached gA Load: %v", err)
	}
	if len(stAOpen.Entries) != 3 || string(stAOpen.Entries[2].GetData()) != "a3-new" {
		t.Fatalf("unexpected open gA entries: %+v", stAOpen.Entries)
	}

	if err := gwal.Close(); err != nil {
		t.Fatalf("gwal Close: %v", err)
	}

	// Append a torn trailing partial header to the active segment and verify
	// OpenGroupWALStore truncates it cleanly without losing committed frames.
	segs := listSegFiles(t, dir)
	if len(segs) != 1 {
		t.Fatalf("expected 1 segment, got %v", segs)
	}
	segPath := filepath.Join(dir, segs[0])
	origRaw, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	torn := append(append([]byte(nil), origRaw...), 'S', 'K', 'G', 'W', 1, 1) // 6-byte torn header
	if err := os.WriteFile(segPath, torn, 0o644); err != nil {
		t.Fatalf("WriteFile torn tail: %v", err)
	}

	gwal2, err := safekeeper.OpenGroupWALStore(dir, safekeeper.DiskWALOptions{})
	if err != nil {
		t.Fatalf("OpenGroupWALStore after torn tail: %v", err)
	}
	stA, err := gwal2.ForGroup("part-a#1").Load()
	if err != nil {
		t.Fatalf("gA Load after reopen: %v", err)
	}
	if len(stA.Entries) != 3 || string(stA.Entries[2].GetData()) != "a3-new" || stA.HardState.GetTerm() != 2 {
		t.Fatalf("unexpected reopened gA state: hs=%+v ents=%d", stA.HardState, len(stA.Entries))
	}
	stB, err := gwal2.ForGroup("part-b#1").Load()
	if err != nil {
		t.Fatalf("gB Load after reopen: %v", err)
	}
	if len(stB.Entries) != 2 || stB.HardState.GetCommit() != 2 {
		t.Fatalf("unexpected reopened gB state: hs=%+v ents=%d", stB.HardState, len(stB.Entries))
	}
	if err := gwal2.Close(); err != nil {
		t.Fatalf("gwal2 Close: %v", err)
	}

	// Flip a byte inside the first frame body -> must fail closed with ErrCorruptWAL.
	corruptRaw, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatalf("ReadFile for corrupt test: %v", err)
	}
	corruptRaw[20] ^= 0xff
	if err := os.WriteFile(segPath, corruptRaw, 0o644); err != nil {
		t.Fatalf("WriteFile corrupt: %v", err)
	}
	if _, err := safekeeper.OpenGroupWALStore(dir, safekeeper.DiskWALOptions{}); !errors.Is(err, safekeeper.ErrCorruptWAL) {
		t.Fatalf("expected ErrCorruptWAL on corrupted frame, got %v", err)
	}
}

func TestGroupWALStore_MultiGroupCompactionAndSegmentGC(t *testing.T) {
	dir := t.TempDir()
	gwal, err := safekeeper.OpenGroupWALStore(dir, safekeeper.DiskWALOptions{
		MaxSegmentBytes: 1024,
	})
	if err != nil {
		t.Fatalf("OpenGroupWALStore: %v", err)
	}

	g1 := gwal.ForGroup("p1#1")
	g2 := gwal.ForGroup("p2#1")
	gIdle := gwal.ForGroup("idle#1")

	// Idle metadata-only group writes only a HardState in segment 1.
	if err := gIdle.Save(makeHS(3, 2, 0), nil, nil); err != nil {
		t.Fatalf("gIdle Save: %v", err)
	}

	payload := bytes.Repeat([]byte("z"), 300)
	for i := uint64(1); i <= 12; i++ {
		if err := g1.Save(makeHS(1, 1, i), nil, []*raftpb.Entry{makeEntry(1, i, payload)}); err != nil {
			t.Fatalf("g1 Save %d: %v", i, err)
		}
		if err := g2.Save(makeHS(1, 1, i), nil, []*raftpb.Entry{makeEntry(1, i, payload)}); err != nil {
			t.Fatalf("g2 Save %d: %v", i, err)
		}
	}

	segsBefore := listSegFiles(t, dir)
	if len(segsBefore) < 4 {
		t.Fatalf("expected >= 4 segments before compaction, got %d (%v)", len(segsBefore), segsBefore)
	}

	// Reject compacting beyond saved snapshot.
	if err := g1.Compact(10); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig compacting beyond snapshot, got %v", err)
	}

	// Compact ONLY g1 through index 10. Because g2 still has uncompacted
	// entries in segment 1, old segments must NOT be deleted yet!
	if err := g1.SaveCompactSnapshot(makeHS(1, 1, 12), makeSnap(1, 10, []byte("g1-s10"), []uint64{1, 2, 3})); err != nil {
		t.Fatalf("g1 SaveCompactSnapshot: %v", err)
	}
	if err := g1.Compact(10); err != nil {
		t.Fatalf("g1 Compact(10): %v", err)
	}
	segsAfterG1 := listSegFiles(t, dir)
	if segsAfterG1[0] != segsBefore[0] {
		t.Fatalf("segment %s was deleted while g2 still needed it! remaining=%v", segsBefore[0], segsAfterG1)
	}

	// Now compact g2 through index 10 as well. Idle metadata-only group gIdle
	// should be carried forward automatically and all old segments reclaimed!
	if err := g2.SaveCompactSnapshot(makeHS(1, 1, 12), makeSnap(1, 10, []byte("g2-s10"), []uint64{1, 2, 3})); err != nil {
		t.Fatalf("g2 SaveCompactSnapshot: %v", err)
	}
	if err := g2.Compact(10); err != nil {
		t.Fatalf("g2 Compact(10): %v", err)
	}
	segsAfterBoth := listSegFiles(t, dir)
	if segsAfterBoth[0] == segsBefore[0] {
		t.Fatalf("expected old segment %s to be reclaimed after both g1 & g2 compacted, remaining=%v", segsBefore[0], segsAfterBoth)
	}

	if err := gwal.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen and verify ALL 3 groups (g1, g2, gIdle) recovered completely!
	gwal2, err := safekeeper.OpenGroupWALStore(dir, safekeeper.DiskWALOptions{MaxSegmentBytes: 1024})
	if err != nil {
		t.Fatalf("reopen GroupWALStore after multi-group GC: %v", err)
	}
	defer func() { _ = gwal2.Close() }()

	st1, err := gwal2.ForGroup("p1#1").Load()
	if err != nil {
		t.Fatalf("g1 Load: %v", err)
	}
	if st1.Snapshot.GetMetadata().GetIndex() != 10 || len(st1.Entries) != 2 || st1.Entries[0].GetIndex() != 11 || st1.Entries[1].GetIndex() != 12 {
		t.Fatalf("unexpected g1 state after GC reopen: snap=%v len(ents)=%d", st1.Snapshot.GetMetadata().GetIndex(), len(st1.Entries))
	}

	st2, err := gwal2.ForGroup("p2#1").Load()
	if err != nil {
		t.Fatalf("g2 Load: %v", err)
	}
	if st2.Snapshot.GetMetadata().GetIndex() != 10 || len(st2.Entries) != 2 || st2.Entries[0].GetIndex() != 11 || st2.Entries[1].GetIndex() != 12 {
		t.Fatalf("unexpected g2 state after GC reopen: snap=%v len(ents)=%d", st2.Snapshot.GetMetadata().GetIndex(), len(st2.Entries))
	}

	stIdle, err := gwal2.ForGroup("idle#1").Load()
	if err != nil {
		t.Fatalf("gIdle Load: %v", err)
	}
	if stIdle.HardState.GetTerm() != 3 || stIdle.HardState.GetVote() != 2 || len(stIdle.Entries) != 0 {
		t.Fatalf("unexpected gIdle state after GC reopen: hs=%+v ents=%d", stIdle.HardState, len(stIdle.Entries))
	}
}

func TestGroupWALStore_ConcurrentGroupCommitCoalescing(t *testing.T) {
	dir := t.TempDir()
	gwal, err := safekeeper.OpenGroupWALStore(dir, safekeeper.DiskWALOptions{})
	if err != nil {
		t.Fatalf("OpenGroupWALStore: %v", err)
	}

	const (
		numGroups       = 32
		writesPerGroup  = 16
		totalSyncWrites = numGroups * writesPerGroup
	)
	payload := bytes.Repeat([]byte("c"), 512)

	startBarrier := make(chan struct{})
	var wg sync.WaitGroup
	errCh := make(chan error, numGroups)

	for g := 0; g < numGroups; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			h := gwal.ForGroup(fmt.Sprintf("p-%02d#1", gid))
			<-startBarrier
			for i := uint64(1); i <= writesPerGroup; i++ {
				if err := h.Save(makeHS(1, 1, i), nil, []*raftpb.Entry{makeEntry(1, i, payload)}); err != nil {
					errCh <- fmt.Errorf("group %d write %d: %w", gid, i, err)
					return
				}
			}
		}(g)
	}

	close(startBarrier)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent Save failed: %v", err)
	}

	fsyncs := gwal.FsyncCount()
	t.Logf("GroupWALStore coalesced %d sync writes across %d concurrent groups into %d fsyncs (%.1fx reduction)",
		totalSyncWrites, numGroups, fsyncs, float64(totalSyncWrites)/float64(max(fsyncs, 1)))
	if fsyncs <= 0 {
		t.Fatalf("expected FsyncCount > 0, got %d", fsyncs)
	}
	if fsyncs >= totalSyncWrites {
		t.Fatalf("expected group-commit coalescing (fsyncs=%d < totalWrites=%d)", fsyncs, totalSyncWrites)
	}

	if err := gwal.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen and verify all 32 groups x 16 entries survived intact.
	gwal2, err := safekeeper.OpenGroupWALStore(dir, safekeeper.DiskWALOptions{})
	if err != nil {
		t.Fatalf("reopen GroupWALStore: %v", err)
	}
	defer func() { _ = gwal2.Close() }()

	for g := 0; g < numGroups; g++ {
		st, err := gwal2.ForGroup(fmt.Sprintf("p-%02d#1", g)).Load()
		if err != nil {
			t.Fatalf("Load group %d: %v", g, err)
		}
		if len(st.Entries) != writesPerGroup {
			t.Fatalf("group %d entries = %d, want %d", g, len(st.Entries), writesPerGroup)
		}
		if st.Entries[writesPerGroup-1].GetIndex() != writesPerGroup {
			t.Fatalf("group %d last index = %d, want %d", g, st.Entries[writesPerGroup-1].GetIndex(), writesPerGroup)
		}
	}
}

func TestSafekeeper_ReadRange_OLimitAllocsAndDedupCorrectness(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:   "readrange-olimit",
		Epoch:         1,
		NodeIDs:       []uint64{1, 2, 3},
		TickInterval:  10 * time.Millisecond,
		ElectionTick:  8,
		HeartbeatTick: 1,
		Transport:     safekeeper.NewMemoryTransport(202),
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet: %v", err)
	}
	defer func() { _ = sk.Close() }()

	if _, err := sk.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}

	payload := bytes.Repeat([]byte("r"), 4096)
	appendN := func(start, count int) uint64 {
		var lastIdx uint64
		for i := start; i < start+count; i++ {
			wm, err := sk.Append(ctx, replication.CommandEnvelope{
				Watermark:      replication.Watermark{PartitionID: "readrange-olimit", Epoch: 1},
				IdempotencyKey: fmt.Sprintf("k-%d", i),
				Payload:        payload,
			})
			if err != nil {
				t.Fatalf("Append %d: %v", i, err)
			}
			lastIdx = wm.Index
		}
		return lastIdx
	}

	// Phase 1: measure ReadRange(tail, 16) allocations with ~100 entries in log.
	last100 := appendN(0, 100)
	from100 := last100 - 15
	recs100, err := sk.ReadRange(ctx, from100, 16)
	if err != nil || len(recs100) != 16 {
		t.Fatalf("ReadRange@100: len=%d err=%v", len(recs100), err)
	}
	allocsAt100 := testing.AllocsPerRun(5, func() {
		recs, err := sk.ReadRange(ctx, from100, 16)
		if err != nil || len(recs) != 16 {
			t.Fatalf("ReadRange@100 run: len=%d err=%v", len(recs), err)
		}
	})

	// Phase 2: grow log by 10x to ~1,000 entries and re-measure ReadRange(tail, 16).
	last1000 := appendN(100, 900)
	from1000 := last1000 - 15
	recs1000, err := sk.ReadRange(ctx, from1000, 16)
	if err != nil || len(recs1000) != 16 {
		t.Fatalf("ReadRange@1000: len=%d err=%v", len(recs1000), err)
	}
	allocsAt1000 := testing.AllocsPerRun(5, func() {
		recs, err := sk.ReadRange(ctx, from1000, 16)
		if err != nil || len(recs) != 16 {
			t.Fatalf("ReadRange@1000 run: len=%d err=%v", len(recs), err)
		}
	})

	t.Logf("ReadRange(tail, limit=16) allocs/op: @100=%.1f, @1000=%.1f", allocsAt100, allocsAt1000)
	// With O(N) full-log scan, allocs at N=1000 would be ~10x higher than at N=100.
	// With O(limit) jump + seenPropFirstIdx, allocs must stay essentially flat.
	if allocsAt1000 > allocsAt100*2.0+50 {
		t.Fatalf("ReadRange allocations grew with log length (O(N) regression): @100=%.1f, @1000=%.1f", allocsAt100, allocsAt1000)
	}

	// Verify exact tail record contents.
	if recs1000[0].IdempotencyKey != "k-984" || recs1000[15].IdempotencyKey != "k-999" {
		t.Fatalf("unexpected tail keys: first=%q last=%q", recs1000[0].IdempotencyKey, recs1000[15].IdempotencyKey)
	}
}

func TestSafekeeper_SharedEngine_100PartitionsFlatGoroutinesAndO1WALFDs(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	const (
		numPartitions  = 100
		workersPerNode = 4
	)

	transport := safekeeper.NewMemoryTransport(303)
	gwals := make(map[uint64]*safekeeper.GroupWALStore, 3)
	engines := make(map[uint64]*safekeeper.Engine, 3)

	for _, id := range []uint64{1, 2, 3} {
		gw, err := safekeeper.OpenGroupWALStore(filepath.Join(t.TempDir(), fmt.Sprintf("node-%d", id)), safekeeper.DiskWALOptions{
			DisableSync: true, // test focuses on goroutines, FDs, and 100-partition multiplexing
		})
		if err != nil {
			t.Fatalf("OpenGroupWALStore node %d: %v", id, err)
		}
		gwals[id] = gw

		eng, err := safekeeper.NewEngine(safekeeper.EngineConfig{
			LocalNodeID:  id,
			Workers:      workersPerNode,
			TickInterval: 10 * time.Millisecond,
			WALStore:     gw,
			Transport:    transport,
		})
		if err != nil {
			t.Fatalf("NewEngine node %d: %v", id, err)
		}
		engines[id] = eng
	}
	defer func() {
		for _, eng := range engines {
			_ = eng.Close()
		}
		for _, gw := range gwals {
			_ = gw.Close()
		}
	}()

	// Let engine workers settle and record baseline goroutines with 3 engines running.
	runtime.GC()
	time.Sleep(20 * time.Millisecond)
	baseGoroutines := runtime.NumGoroutine()

	loglets := make([]*safekeeper.Loglet, numPartitions)
	for p := 0; p < numPartitions; p++ {
		sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
			PartitionID:   fmt.Sprintf("part-%03d", p),
			Epoch:         1,
			NodeIDs:       []uint64{1, 2, 3},
			ElectionTick:  8,
			HeartbeatTick: 1,
			Engines:       engines,
		})
		if err != nil {
			t.Fatalf("NewClusterLoglet part-%03d: %v", p, err)
		}
		loglets[p] = sk
	}

	// Verify all 3 engines report 100 attached groups.
	for id, eng := range engines {
		if got := eng.GroupCount(); got != numPartitions {
			t.Fatalf("engine %d GroupCount = %d, want %d", id, got, numPartitions)
		}
	}

	// Verify goroutine count stayed completely flat (O(workers), NOT O(100 partitions))!
	afterOpenGoroutines := runtime.NumGoroutine()
	goroutineDelta := afterOpenGoroutines - baseGoroutines
	t.Logf("100 partitions on 3 shared Engines (4 workers each): baseGoroutines=%d afterOpen=%d delta=%d",
		baseGoroutines, afterOpenGoroutines, goroutineDelta)
	if goroutineDelta > 30 {
		t.Fatalf("goroutines grew by %d when opening %d partitions on shared Engines (expected O(workers) flat goroutines)",
			goroutineDelta, numPartitions)
	}

	// Append and ReadRange concurrently across all 100 partitions!
	var wg sync.WaitGroup
	errCh := make(chan error, numPartitions)
	for p := 0; p < numPartitions; p++ {
		wg.Add(1)
		go func(idx int, sk *safekeeper.Loglet) {
			defer wg.Done()
			if _, err := sk.WaitLeader(ctx); err != nil {
				errCh <- fmt.Errorf("part-%03d WaitLeader: %w", idx, err)
				return
			}
			key := fmt.Sprintf("part-%03d-k1", idx)
			val := fmt.Sprintf("part-%03d-v1", idx)
			wm, err := sk.Append(ctx, replication.CommandEnvelope{
				Watermark:      replication.Watermark{PartitionID: sk.PartitionID(), Epoch: 1},
				IdempotencyKey: key,
				Payload:        []byte(val),
			})
			if err != nil {
				errCh <- fmt.Errorf("part-%03d Append: %w", idx, err)
				return
			}
			recs, err := sk.ReadRange(ctx, wm.Index, 10)
			if err != nil {
				errCh <- fmt.Errorf("part-%03d ReadRange: %w", idx, err)
				return
			}
			if len(recs) != 1 || string(recs[0].Payload) != val {
				errCh <- fmt.Errorf("part-%03d unexpected recs: %+v", idx, recs)
				return
			}
		}(p, loglets[p])
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("shared Engine 100-partition op failed: %v", err)
	}

	// Verify O(1) WAL segments per node across all 100 partitions!
	for id, gw := range gwals {
		if segs := gw.SegmentCount(); segs != 1 {
			t.Fatalf("node %d GroupWALStore SegmentCount = %d, want 1 (O(1) WAL FDs across 100 partitions)", id, segs)
		}
	}

	// Also verify single-node Engine.OpenLoglet API works seamlessly.
	singleL1, err := engines[1].OpenLoglet(ctx, safekeeper.Config{
		PartitionID: "single-engine-api",
		Epoch:       1,
		NodeIDs:     []uint64{1, 2, 3},
	})
	if err != nil {
		t.Fatalf("engines[1].OpenLoglet: %v", err)
	}
	singleL2, err := engines[2].OpenLoglet(ctx, safekeeper.Config{
		PartitionID: "single-engine-api",
		Epoch:       1,
		NodeIDs:     []uint64{1, 2, 3},
	})
	if err != nil {
		t.Fatalf("engines[2].OpenLoglet: %v", err)
	}
	singleL3, err := engines[3].OpenLoglet(ctx, safekeeper.Config{
		PartitionID: "single-engine-api",
		Epoch:       1,
		NodeIDs:     []uint64{1, 2, 3},
	})
	if err != nil {
		t.Fatalf("engines[3].OpenLoglet: %v", err)
	}
	if _, err := singleL1.WaitLeader(ctx); err != nil {
		t.Fatalf("singleL1 WaitLeader: %v", err)
	}
	if _, err := singleL1.Append(ctx, replication.CommandEnvelope{
		Watermark: replication.Watermark{PartitionID: "single-engine-api", Epoch: 1},
		Payload:   []byte("via-openloglet"),
	}); err != nil {
		t.Fatalf("singleL1 Append: %v", err)
	}
	_ = singleL1.Close()
	_ = singleL2.Close()
	_ = singleL3.Close()

	// Cleanly close all 100 loglets and verify Engine.GroupCount returns to 0.
	for _, sk := range loglets {
		if err := sk.Close(); err != nil {
			t.Fatalf("Loglet Close: %v", err)
		}
	}
	for id, eng := range engines {
		if got := eng.GroupCount(); got != 0 {
			t.Fatalf("engine %d GroupCount after closing all loglets = %d, want 0", id, got)
		}
	}
}

func TestSafekeeper_MaxRetainedEntries_BoundsMemoryStorageAndSurvivesReopen(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	walDirs := map[uint64]string{
		1: filepath.Join(t.TempDir(), "n1"),
		2: filepath.Join(t.TempDir(), "n2"),
		3: filepath.Join(t.TempDir(), "n3"),
	}
	openWals := func() map[uint64]*safekeeper.DiskWALStore {
		m := make(map[uint64]*safekeeper.DiskWALStore, 3)
		for id, dir := range walDirs {
			w, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{DisableSync: true})
			if err != nil {
				t.Fatalf("OpenDiskWALStore(%d): %v", id, err)
			}
			m[id] = w
		}
		return m
	}

	wals1 := openWals()
	sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:        "bounded-rss",
		Epoch:              1,
		NodeIDs:            []uint64{1, 2, 3},
		TickInterval:       10 * time.Millisecond,
		ElectionTick:       8,
		HeartbeatTick:      1,
		MaxRetainedEntries: 64,
		Transport:          safekeeper.NewMemoryTransport(404),
		WALFactory:         func(id uint64) safekeeper.WALStore { return wals1[id] },
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet: %v", err)
	}
	if _, err := sk.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}

	payload := bytes.Repeat([]byte("b"), 4096)
	var firstWM, lastWM replication.Watermark
	for i := 0; i < 250; i++ {
		wm, err := sk.Append(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: "bounded-rss", Epoch: 1},
			IdempotencyKey: fmt.Sprintf("b-%d", i),
			Payload:        payload,
		})
		if err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
		if i == 0 {
			firstWM = wm
		}
		lastWM = wm
	}

	// Early entries must have been compacted automatically.
	if _, err := sk.ReadRange(ctx, firstWM.Index, 1); !errors.Is(err, safekeeper.ErrCompacted) {
		t.Fatalf("expected ErrCompacted for firstWM index %d with MaxRetainedEntries=64, got %v", firstWM.Index, err)
	}

	// Tail entries must still be readable.
	tailRecs, err := sk.ReadRange(ctx, lastWM.Index-9, 10)
	if err != nil || len(tailRecs) != 10 {
		t.Fatalf("tail ReadRange: len=%d err=%v", len(tailRecs), err)
	}
	if tailRecs[9].IdempotencyKey != "b-249" {
		t.Fatalf("unexpected last tail key %q, want b-249", tailRecs[9].IdempotencyKey)
	}

	if err := sk.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen from disk WALs and verify watermark and tail records survive!
	wals2 := openWals()
	sk2, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:        "bounded-rss",
		Epoch:              1,
		NodeIDs:            []uint64{1, 2, 3},
		TickInterval:       10 * time.Millisecond,
		ElectionTick:       8,
		HeartbeatTick:      1,
		MaxRetainedEntries: 64,
		Transport:          safekeeper.NewMemoryTransport(405),
		WALFactory:         func(id uint64) safekeeper.WALStore { return wals2[id] },
	})
	if err != nil {
		t.Fatalf("reopen NewClusterLoglet: %v", err)
	}
	defer func() { _ = sk2.Close() }()
	if _, err := sk2.WaitLeader(ctx); err != nil {
		t.Fatalf("reopen WaitLeader: %v", err)
	}
	wm2, err := sk2.Watermark(ctx)
	if err != nil || wm2.Index != lastWM.Index {
		t.Fatalf("reopen Watermark = %+v (err=%v), want index %d", wm2, err, lastWM.Index)
	}
	tailRecs2, err := sk2.ReadRange(ctx, lastWM.Index-9, 10)
	if err != nil || len(tailRecs2) != 10 || tailRecs2[9].IdempotencyKey != "b-249" {
		t.Fatalf("reopen tail ReadRange: len=%d err=%v", len(tailRecs2), err)
	}
}

func TestEngine_CloseUnblocksInFlightAttachedLogletOperations(t *testing.T) {
	eng, err := safekeeper.NewEngine(safekeeper.EngineConfig{
		LocalNodeID:  1,
		Workers:      2,
		TickInterval: 10 * time.Millisecond,
		Transport:    safekeeper.NewMemoryTransport(606),
	})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}

	// Open two loglets on a 3-node quorum with only node 1 running locally so
	// WaitLeader, Append, ReadRange, Watermark, and Seal all remain blocked
	// until Engine.Close() detaches and closes them.
	l1, err := eng.OpenLoglet(context.Background(), safekeeper.Config{
		PartitionID:   "close-unblock-1",
		Epoch:         1,
		NodeIDs:       []uint64{1, 2, 3},
		ElectionTick:  8,
		HeartbeatTick: 1,
	})
	if err != nil {
		t.Fatalf("OpenLoglet l1: %v", err)
	}
	l2, err := eng.OpenLoglet(context.Background(), safekeeper.Config{
		PartitionID:   "close-unblock-2",
		Epoch:         1,
		NodeIDs:       []uint64{1, 2, 3},
		ElectionTick:  8,
		HeartbeatTick: 1,
	})
	if err != nil {
		t.Fatalf("OpenLoglet l2: %v", err)
	}

	type opResult struct {
		name string
		err  error
	}
	resCh := make(chan opResult, 5)
	started := make(chan struct{}, 5)

	go func() {
		started <- struct{}{}
		_, err := l1.WaitLeader(context.Background())
		resCh <- opResult{name: "WaitLeader", err: err}
	}()
	go func() {
		started <- struct{}{}
		_, err := l1.Append(context.Background(), replication.CommandEnvelope{
			Watermark: replication.Watermark{PartitionID: "close-unblock-1", Epoch: 1},
			Payload:   []byte("inflight"),
		})
		resCh <- opResult{name: "Append", err: err}
	}()
	go func() {
		started <- struct{}{}
		_, err := l1.ReadRange(context.Background(), 1, 10)
		resCh <- opResult{name: "ReadRange", err: err}
	}()
	go func() {
		started <- struct{}{}
		_, err := l1.Watermark(context.Background())
		resCh <- opResult{name: "Watermark", err: err}
	}()
	go func() {
		started <- struct{}{}
		_, err := l2.Seal(context.Background())
		resCh <- opResult{name: "Seal", err: err}
	}()

	for i := 0; i < 5; i++ {
		<-started
	}
	time.Sleep(40 * time.Millisecond)

	deadline := time.After(3 * time.Second)
	closeErrCh := make(chan error, 1)
	go func() {
		closeErrCh <- eng.Close()
	}()

	select {
	case err := <-closeErrCh:
		if err != nil {
			t.Fatalf("Engine.Close: %v", err)
		}
	case <-deadline:
		t.Fatal("timed out waiting for Engine.Close() to return")
	}

	for i := 0; i < 5; i++ {
		select {
		case res := <-resCh:
			if !errors.Is(res.err, virtuallog.ErrClosed) {
				t.Fatalf("%s returned %v, want virtuallog.ErrClosed", res.name, res.err)
			}
		case <-deadline:
			t.Fatalf("timed out waiting for in-flight loglet operations to unblock after Engine.Close() (completed %d/5)", i)
		}
	}

	// Idempotent Loglet.Close() after Engine.Close() must return nil.
	if err := l1.Close(); err != nil {
		t.Fatalf("l1.Close after Engine.Close: %v", err)
	}
	if err := l2.Close(); err != nil {
		t.Fatalf("l2.Close after Engine.Close: %v", err)
	}
}

func TestGroupWALStore_LoadMultiSegmentReplayClosesSegmentFiles(t *testing.T) {
	dir := t.TempDir()
	gwal, err := safekeeper.OpenGroupWALStore(dir, safekeeper.DiskWALOptions{
		MaxSegmentBytes: 256,
		DisableSync:     true,
	})
	if err != nil {
		t.Fatalf("OpenGroupWALStore: %v", err)
	}
	defer func() { _ = gwal.Close() }()

	gMain := gwal.ForGroup("multi-seg#1")
	gOther := gwal.ForGroup("other#1")

	const totalEntries = 30
	payload := bytes.Repeat([]byte("s"), 200)
	for i := uint64(1); i <= totalEntries; i++ {
		if err := gMain.Save(makeHS(1, 1, i), nil, []*raftpb.Entry{
			makeEntry(1, i, append([]byte(fmt.Sprintf("%03d:", i)), payload...)),
		}); err != nil {
			t.Fatalf("gMain Save %d: %v", i, err)
		}
		if err := gOther.Save(makeHS(1, 2, i), nil, []*raftpb.Entry{
			makeEntry(1, i, []byte("other")),
		}); err != nil {
			t.Fatalf("gOther Save %d: %v", i, err)
		}
	}

	if segs := gwal.SegmentCount(); segs < 15 {
		t.Fatalf("expected >= 15 rotated segments, got %d", segs)
	}

	// Exercise loadGroup on the live store across all rotated segments twice.
	for pass := 0; pass < 2; pass++ {
		st, err := gMain.Load()
		if err != nil {
			t.Fatalf("pass %d Load: %v", pass, err)
		}
		if st.HardState.GetCommit() != totalEntries {
			t.Fatalf("pass %d Commit = %d, want %d", pass, st.HardState.GetCommit(), totalEntries)
		}
		if len(st.Entries) != totalEntries {
			t.Fatalf("pass %d len(Entries) = %d, want %d", pass, len(st.Entries), totalEntries)
		}
		for i := uint64(1); i <= totalEntries; i++ {
			e := st.Entries[i-1]
			wantPrefix := fmt.Sprintf("%03d:", i)
			if e.GetIndex() != i || !bytes.HasPrefix(e.GetData(), []byte(wantPrefix)) {
				t.Fatalf("pass %d entry %d mismatch: idx=%d prefix=%q", pass, i, e.GetIndex(), string(e.GetData()[:4]))
			}
		}
	}
}

func TestGroupWALStore_SaveCompactSnapshotNilHSPreservesHardState(t *testing.T) {
	dir := t.TempDir()
	gwal, err := safekeeper.OpenGroupWALStore(dir, safekeeper.DiskWALOptions{})
	if err != nil {
		t.Fatalf("OpenGroupWALStore: %v", err)
	}

	g := gwal.ForGroup("nil-hs-snap#1")
	ents := []*raftpb.Entry{
		makeEntry(2, 1, []byte("e1")),
		makeEntry(2, 2, []byte("e2")),
		makeEntry(2, 3, []byte("e3")),
		makeEntry(2, 4, []byte("e4")),
		makeEntry(2, 5, []byte("e5")),
	}
	if err := g.Save(makeHS(2, 1, 5), nil, ents); err != nil {
		t.Fatalf("Save entries + HS: %v", err)
	}
	// SaveCompactSnapshot with nil HardState must NOT allow pruning to discard
	// the earlier HardState frame on reopen / subsequent replay.
	if err := g.SaveCompactSnapshot(nil, makeSnap(2, 5, []byte("snap-5"), []uint64{1, 2, 3})); err != nil {
		t.Fatalf("SaveCompactSnapshot(nil, snap): %v", err)
	}
	if err := gwal.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	gwal2, err := safekeeper.OpenGroupWALStore(dir, safekeeper.DiskWALOptions{})
	if err != nil {
		t.Fatalf("reopen GroupWALStore: %v", err)
	}
	defer func() { _ = gwal2.Close() }()

	h2 := gwal2.ForGroup("nil-hs-snap#1")
	// Pass 1 consumes startup recovery cache; Pass 2 replays via frameLocs.
	for pass := 1; pass <= 2; pass++ {
		st, err := h2.Load()
		if err != nil {
			t.Fatalf("pass %d Load: %v", pass, err)
		}
		if st.HardState == nil || st.HardState.GetTerm() != 2 || st.HardState.GetVote() != 1 || st.HardState.GetCommit() != 5 {
			t.Fatalf("pass %d lost HardState: got %+v, want term=2 vote=1 commit=5", pass, st.HardState)
		}
		if st.Snapshot == nil || st.Snapshot.GetMetadata().GetIndex() != 5 {
			t.Fatalf("pass %d unexpected Snapshot: %+v", pass, st.Snapshot)
		}
	}
}

func TestSafekeeper_ReadRange_MathMaxIntLimitAndDupPropIDAcrossFromIndex(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	baseDir := t.TempDir()
	nodeDirs := map[uint64]string{
		1: filepath.Join(baseDir, "n1"),
		2: filepath.Join(baseDir, "n2"),
		3: filepath.Join(baseDir, "n3"),
	}

	openCluster := func(seed int64) *safekeeper.Loglet {
		t.Helper()
		sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
			PartitionID:   "readrange-dup-maxint",
			Epoch:         1,
			NodeIDs:       []uint64{1, 2, 3},
			TickInterval:  10 * time.Millisecond,
			ElectionTick:  8,
			HeartbeatTick: 1,
			Transport:     safekeeper.NewMemoryTransport(seed),
			WALFactory: func(nodeID uint64) safekeeper.WALStore {
				wal, err := safekeeper.OpenDiskWALStore(nodeDirs[nodeID], safekeeper.DiskWALOptions{DisableSync: true})
				if err != nil {
					panic(err)
				}
				return wal
			},
		})
		if err != nil {
			t.Fatalf("NewClusterLoglet: %v", err)
		}
		return sk
	}

	sk1 := openCluster(701)
	if _, err := sk1.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader phase 1: %v", err)
	}
	wm1, err := sk1.Append(ctx, replication.CommandEnvelope{
		Watermark:      replication.Watermark{PartitionID: "readrange-dup-maxint", Epoch: 1},
		IdempotencyKey: "k-1",
		Payload:        []byte("cmd-1"),
	})
	if err != nil {
		t.Fatalf("Append cmd-1: %v", err)
	}
	wm2, err := sk1.Append(ctx, replication.CommandEnvelope{
		Watermark:      replication.Watermark{PartitionID: "readrange-dup-maxint", Epoch: 1},
		IdempotencyKey: "k-2",
		Payload:        []byte("cmd-2"),
	})
	if err != nil {
		t.Fatalf("Append cmd-2: %v", err)
	}
	if err := sk1.Close(); err != nil {
		t.Fatalf("Close sk1: %v", err)
	}

	// Inject a committed duplicate of cmd-1 (identical propID/frame) at dupIdx = wm2.Index+1
	// into every node's WAL, then reopen and verify ReadRange(ctx, dupIdx, 10) skips dupIdx!
	dupIdx := wm2.Index + 1
	var cmd1Data []byte
	var maxTerm uint64
	var refEntries []*raftpb.Entry
	for _, id := range []uint64{1, 2, 3} {
		wal, err := safekeeper.OpenDiskWALStore(nodeDirs[id], safekeeper.DiskWALOptions{DisableSync: true})
		if err != nil {
			t.Fatalf("OpenDiskWALStore(%d): %v", id, err)
		}
		st, err := wal.Load()
		_ = wal.Close()
		if err != nil {
			t.Fatalf("Load(%d): %v", id, err)
		}
		if st.HardState.GetTerm() > maxTerm {
			maxTerm = st.HardState.GetTerm()
		}
		for _, e := range st.Entries {
			if e.GetIndex() == wm1.Index && len(cmd1Data) == 0 {
				cmd1Data = append([]byte(nil), e.GetData()...)
			}
		}
		if len(st.Entries) > len(refEntries) {
			refEntries = st.Entries
		}
	}
	if len(cmd1Data) == 0 {
		t.Fatalf("failed to locate cmd-1 frame at index %d", wm1.Index)
	}
	if maxTerm == 0 {
		maxTerm = wm1.Term
	}
	dupEntry := makeEntry(maxTerm, dupIdx, cmd1Data)
	for _, id := range []uint64{1, 2, 3} {
		wal, err := safekeeper.OpenDiskWALStore(nodeDirs[id], safekeeper.DiskWALOptions{DisableSync: true})
		if err != nil {
			t.Fatalf("reopen DiskWALStore(%d): %v", id, err)
		}
		entries := append(append([]*raftpb.Entry(nil), refEntries...), dupEntry)
		if err := wal.Save(makeHS(maxTerm, id, dupIdx), nil, entries); err != nil {
			_ = wal.Close()
			t.Fatalf("inject dup entry on node %d: %v", id, err)
		}
		_ = wal.Close()
	}

	sk2 := openCluster(702)
	defer func() { _ = sk2.Close() }()
	if _, err := sk2.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader phase 2: %v", err)
	}
	wm3, err := sk2.Append(ctx, replication.CommandEnvelope{
		Watermark:      replication.Watermark{PartitionID: "readrange-dup-maxint", Epoch: 1},
		IdempotencyKey: "k-3",
		Payload:        []byte("cmd-3"),
	})
	if err != nil {
		t.Fatalf("Append cmd-3: %v", err)
	}

	// ReadRange starting AT dupIdx (> wm1.Index) must still suppress the duplicate
	// propID from wm1.Index using seenPropFirstIdx and return ONLY cmd-3!
	tailRecs, err := sk2.ReadRange(ctx, dupIdx, 10)
	if err != nil {
		t.Fatalf("ReadRange(dupIdx=%d): %v", dupIdx, err)
	}
	if len(tailRecs) != 1 || tailRecs[0].Watermark.Index != wm3.Index || tailRecs[0].IdempotencyKey != "k-3" {
		t.Fatalf("expected only cmd-3 at index %d (duplicate at %d suppressed), got %+v", wm3.Index, dupIdx, tailRecs)
	}

	// ReadRange with limit == math.MaxInt must never overflow uint64 or panic.
	allRecs, err := sk2.ReadRange(ctx, 1, math.MaxInt)
	if err != nil {
		t.Fatalf("ReadRange(1, math.MaxInt): %v", err)
	}
	if len(allRecs) != 3 || allRecs[0].IdempotencyKey != "k-1" || allRecs[1].IdempotencyKey != "k-2" || allRecs[2].IdempotencyKey != "k-3" {
		t.Fatalf("unexpected records from ReadRange(1, math.MaxInt): %+v", allRecs)
	}
}

type unscopedDummyTransport struct{}

func (unscopedDummyTransport) Register(uint64, safekeeper.MessageHandler)  {}
func (unscopedDummyTransport) Unregister(uint64)                           {}
func (unscopedDummyTransport) Send(context.Context, *raftpb.Message) error { return nil }

func TestEngine_RejectsNonScopedSharedTransport(t *testing.T) {
	if _, err := safekeeper.NewEngine(safekeeper.EngineConfig{
		LocalNodeID: 1,
		Transport:   unscopedDummyTransport{},
	}); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for non-ScopedTransportProvider shared transport, got %v", err)
	}
}

func BenchmarkReadRangeTail(b *testing.B) {
	ctx := context.Background()
	sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:   "bench-readrange",
		Epoch:         1,
		NodeIDs:       []uint64{1, 2, 3},
		TickInterval:  5 * time.Millisecond,
		ElectionTick:  8,
		HeartbeatTick: 1,
		Transport:     safekeeper.NewMemoryTransport(505),
	})
	if err != nil {
		b.Fatalf("NewClusterLoglet: %v", err)
	}
	defer func() { _ = sk.Close() }()
	if _, err := sk.WaitLeader(ctx); err != nil {
		b.Fatalf("WaitLeader: %v", err)
	}

	payload := bytes.Repeat([]byte("p"), 4096)
	var lastIdx uint64
	for i := 0; i < 2000; i++ {
		wm, err := sk.Append(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: "bench-readrange", Epoch: 1},
			IdempotencyKey: fmt.Sprintf("k-%d", i),
			Payload:        payload,
		})
		if err != nil {
			b.Fatalf("Append %d: %v", i, err)
		}
		lastIdx = wm.Index
	}
	fromIdx := lastIdx - 15

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		recs, err := sk.ReadRange(ctx, fromIdx, 16)
		if err != nil || len(recs) != 16 {
			b.Fatalf("ReadRange: len=%d err=%v", len(recs), err)
		}
	}
}

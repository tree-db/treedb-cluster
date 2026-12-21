package safekeeper

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"testing"

	"go.etcd.io/raft/v3/raftpb"
)

func listCompactTestSegs(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir(%q): %v", dir, err)
	}
	var segs []string
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), "wal-") && strings.HasSuffix(e.Name(), ".seg") {
			segs = append(segs, e.Name())
		}
	}
	sort.Strings(segs)
	return segs
}

func countRemovedSegs(t *testing.T, dir string, initialSegs []string) int {
	t.Helper()
	cur := listCompactTestSegs(t, dir)
	curSet := make(map[string]struct{}, len(cur))
	for _, s := range cur {
		curSet[s] = struct{}{}
	}
	removed := 0
	for _, s := range initialSegs {
		if _, ok := curSet[s]; !ok {
			removed++
		}
	}
	return removed
}

func makeCompactTestEntry(term, index uint64, data []byte) *raftpb.Entry {
	typ := raftpb.EntryNormal
	return &raftpb.Entry{
		Term:  &term,
		Index: &index,
		Type:  &typ,
		Data:  data,
	}
}

func makeCompactTestHS(term, vote, commit uint64) *raftpb.HardState {
	return &raftpb.HardState{
		Term:   &term,
		Vote:   &vote,
		Commit: &commit,
	}
}

func makeCompactTestSnap(term, index uint64, data []byte) *raftpb.Snapshot {
	return &raftpb.Snapshot{
		Data: data,
		Metadata: &raftpb.SnapshotMetadata{
			Term:  &term,
			Index: &index,
		},
	}
}

func withSyncDirHook(t *testing.T, fn func(dir string) error) {
	t.Helper()
	orig := syncDirFn
	syncDirFn = fn
	t.Cleanup(func() {
		syncDirFn = orig
	})
}

func TestDiskWALStoreCompactSyncsPerUnlinkAndRecovers(t *testing.T) {
	dir := t.TempDir()
	wal, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: 1024})
	if err != nil {
		t.Fatalf("OpenDiskWALStore: %v", err)
	}
	defer func() { _ = wal.Close() }()

	payload := bytes.Repeat([]byte("d"), 600)
	for i := uint64(1); i <= 6; i++ {
		if err := wal.Save(
			makeCompactTestHS(1, 1, i),
			nil,
			[]*raftpb.Entry{makeCompactTestEntry(1, i, payload)},
		); err != nil {
			t.Fatalf("Save %d: %v", i, err)
		}
	}
	if err := wal.SaveCompactSnapshot(
		makeCompactTestHS(1, 1, 6),
		makeCompactTestSnap(1, 6, []byte("snap-6")),
	); err != nil {
		t.Fatalf("SaveCompactSnapshot: %v", err)
	}

	initialSegs := listCompactTestSegs(t, dir)
	if len(initialSegs) < 4 {
		t.Fatalf("expected >= 4 segments before Compact, got %d: %v", len(initialSegs), initialSegs)
	}

	var firstCallRemoved int
	syncCalls := 0
	withSyncDirHook(t, func(d string) error {
		syncCalls++
		firstCallRemoved = countRemovedSegs(t, d, initialSegs)
		return syscall.EIO
	})

	err = wal.Compact(6)
	if !errors.Is(err, syscall.EIO) {
		t.Fatalf("expected syscall.EIO from Compact, got %v", err)
	}
	if syncCalls != 1 {
		t.Fatalf("expected 1 syncDir call on failing Compact, got %d", syncCalls)
	}
	if firstCallRemoved != 1 {
		t.Fatalf("expected exactly 1 segment unlinked before first syncDir, got %d (initial=%v)", firstCallRemoved, initialSegs)
	}
	if !wal.pendingCompactDirSync {
		t.Fatalf("expected pendingCompactDirSync=true after failed syncDir")
	}
	// Already-unlinked oldest segment must be dropped from wal.segments so retry never double-deletes it.
	if len(wal.segments) == 0 || filepath.Base(wal.segments[0].path) == initialSegs[0] {
		t.Fatalf("expected unlinked segment %s dropped from wal.segments, got %v", initialSegs[0], wal.segments)
	}

	// Retry Compact with a working syncDir that checks per-unlink ordering.
	prevRemoved := firstCallRemoved
	var retryCalls int
	var retryDeltas []int
	withSyncDirHook(t, func(d string) error {
		retryCalls++
		removed := countRemovedSegs(t, d, initialSegs)
		retryDeltas = append(retryDeltas, removed-prevRemoved)
		prevRemoved = removed
		return syncDir(d)
	})

	if err := wal.Compact(6); err != nil {
		t.Fatalf("retry Compact: %v", err)
	}
	if wal.pendingCompactDirSync {
		t.Fatalf("expected pendingCompactDirSync=false after successful retry")
	}
	if retryCalls == 0 {
		t.Fatalf("expected retry Compact to call syncDir")
	}
	// First retry syncDir must flush pendingCompactDirSync BEFORE unlinking any new segment.
	if retryDeltas[0] != 0 {
		t.Fatalf("expected first retry syncDir to flush pending dir sync before unlinking next segment, got delta=%d (deltas=%v)", retryDeltas[0], retryDeltas)
	}
	for i := 1; i < len(retryDeltas); i++ {
		if retryDeltas[i] > 1 {
			t.Fatalf("retry syncDir call %d saw %d unlinks since previous sync (deltas=%v)", i, retryDeltas[i], retryDeltas)
		}
	}
	if finalRemoved := countRemovedSegs(t, dir, initialSegs); finalRemoved != prevRemoved {
		t.Fatalf("expected final unlink to be synced: removed=%d lastSynced=%d", finalRemoved, prevRemoved)
	}

	finalSegs := listCompactTestSegs(t, dir)
	if len(finalSegs) != 1 {
		t.Fatalf("expected 1 active segment after Compact retry, got %v", finalSegs)
	}
	if err := wal.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: 1024})
	if err != nil {
		t.Fatalf("reopen DiskWALStore after Compact retry: %v", err)
	}
	_ = reopened.Close()
}

func TestDiskWALStoreCompactSyncsPerUnlinkNormal(t *testing.T) {
	dir := t.TempDir()
	wal, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: 1024})
	if err != nil {
		t.Fatalf("OpenDiskWALStore: %v", err)
	}
	defer func() { _ = wal.Close() }()

	payload := bytes.Repeat([]byte("n"), 600)
	for i := uint64(1); i <= 6; i++ {
		if err := wal.Save(
			makeCompactTestHS(1, 1, i),
			nil,
			[]*raftpb.Entry{makeCompactTestEntry(1, i, payload)},
		); err != nil {
			t.Fatalf("Save %d: %v", i, err)
		}
	}
	if err := wal.SaveCompactSnapshot(
		makeCompactTestHS(1, 1, 6),
		makeCompactTestSnap(1, 6, []byte("snap-6")),
	); err != nil {
		t.Fatalf("SaveCompactSnapshot: %v", err)
	}

	initialSegs := listCompactTestSegs(t, dir)
	if len(initialSegs) < 4 {
		t.Fatalf("expected >= 4 segments before Compact, got %d: %v", len(initialSegs), initialSegs)
	}

	prevRemoved := 0
	syncCalls := 0
	withSyncDirHook(t, func(d string) error {
		syncCalls++
		// Measure removed segments from initialSegs directly so a newly rotated
		// checkpoint segment never masks multiple unlinks before the first syncDir.
		removed := countRemovedSegs(t, d, initialSegs)
		delta := removed - prevRemoved
		if delta != 1 {
			t.Errorf("syncDir call %d: expected exactly 1 unlink since previous sync, got delta=%d (prevRemoved=%d removed=%d)", syncCalls, delta, prevRemoved, removed)
		}
		prevRemoved = removed
		return syncDir(d)
	})

	if err := wal.Compact(6); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	if finalRemoved := countRemovedSegs(t, dir, initialSegs); finalRemoved != prevRemoved {
		t.Fatalf("expected final unlink to be synced: removed=%d lastSynced=%d", finalRemoved, prevRemoved)
	}
	finalSegs := listCompactTestSegs(t, dir)
	if len(finalSegs) != 1 {
		t.Fatalf("expected 1 active segment after Compact, got %v", finalSegs)
	}
	// At least len(initialSegs)-1 superseded segments existed before Compact rotated a new active segment.
	if syncCalls < len(initialSegs)-1 {
		t.Fatalf("expected >= %d syncDir calls (one per unlink), got %d", len(initialSegs)-1, syncCalls)
	}
}

func assertGroupSegBySeqConsistent(t *testing.T, gw *GroupWALStore) {
	t.Helper()
	if len(gw.segBySeq) != len(gw.segments) {
		t.Fatalf("segBySeq len (%d) != segments len (%d)", len(gw.segBySeq), len(gw.segments))
	}
	for _, seg := range gw.segments {
		got, ok := gw.segBySeq[seg.seq]
		if !ok || got.path != seg.path {
			t.Fatalf("segBySeq missing or mismatched seq %d: got=%v want=%v", seg.seq, got, seg)
		}
	}
}

func TestGroupWALStoreCompactSyncsPerUnlinkAndRecovers(t *testing.T) {
	dir := t.TempDir()
	gw, err := OpenGroupWALStore(dir, DiskWALOptions{MaxSegmentBytes: 1024})
	if err != nil {
		t.Fatalf("OpenGroupWALStore: %v", err)
	}
	defer func() { _ = gw.Close() }()

	gs := gw.ForGroup("g1")
	payload := bytes.Repeat([]byte("g"), 600)
	for i := uint64(1); i <= 6; i++ {
		if err := gs.Save(
			makeCompactTestHS(1, 1, i),
			nil,
			[]*raftpb.Entry{makeCompactTestEntry(1, i, payload)},
		); err != nil {
			t.Fatalf("Save %d: %v", i, err)
		}
	}
	if err := gs.SaveCompactSnapshot(
		makeCompactTestHS(1, 1, 6),
		makeCompactTestSnap(1, 6, []byte("snap-6")),
	); err != nil {
		t.Fatalf("SaveCompactSnapshot: %v", err)
	}

	initialSegs := listCompactTestSegs(t, dir)
	if len(initialSegs) < 4 {
		t.Fatalf("expected >= 4 segments before Compact, got %d: %v", len(initialSegs), initialSegs)
	}

	var firstCallRemoved int
	syncCalls := 0
	withSyncDirHook(t, func(d string) error {
		syncCalls++
		firstCallRemoved = countRemovedSegs(t, d, initialSegs)
		return syscall.EIO
	})

	err = gs.Compact(6)
	if !errors.Is(err, syscall.EIO) {
		t.Fatalf("expected syscall.EIO from GroupWALStore Compact, got %v", err)
	}
	if syncCalls != 1 {
		t.Fatalf("expected 1 syncDir call on failing Compact, got %d", syncCalls)
	}
	if firstCallRemoved != 1 {
		t.Fatalf("expected exactly 1 segment unlinked before first syncDir, got %d (initial=%v)", firstCallRemoved, initialSegs)
	}
	if !gw.pendingCompactDirSync {
		t.Fatalf("expected pendingCompactDirSync=true after failed syncDir")
	}
	if len(gw.segments) == 0 || filepath.Base(gw.segments[0].path) == initialSegs[0] {
		t.Fatalf("expected unlinked segment %s dropped from gw.segments, got %v", initialSegs[0], gw.segments)
	}
	assertGroupSegBySeqConsistent(t, gw)

	// Retry Compact with a working syncDir verifying per-unlink ordering.
	prevRemoved := firstCallRemoved
	var retryCalls int
	var retryDeltas []int
	withSyncDirHook(t, func(d string) error {
		retryCalls++
		removed := countRemovedSegs(t, d, initialSegs)
		retryDeltas = append(retryDeltas, removed-prevRemoved)
		prevRemoved = removed
		return syncDir(d)
	})

	if err := gs.Compact(6); err != nil {
		t.Fatalf("retry GroupWALStore Compact: %v", err)
	}
	if gw.pendingCompactDirSync {
		t.Fatalf("expected pendingCompactDirSync=false after successful retry")
	}
	assertGroupSegBySeqConsistent(t, gw)
	if retryCalls == 0 {
		t.Fatalf("expected retry Compact to call syncDir")
	}
	if retryDeltas[0] != 0 {
		t.Fatalf("expected first retry syncDir to flush pending dir sync before unlinking next segment, got delta=%d (deltas=%v)", retryDeltas[0], retryDeltas)
	}
	for i := 1; i < len(retryDeltas); i++ {
		if retryDeltas[i] > 1 {
			t.Fatalf("retry syncDir call %d saw %d unlinks since previous sync (deltas=%v)", i, retryDeltas[i], retryDeltas)
		}
	}
	if finalRemoved := countRemovedSegs(t, dir, initialSegs); finalRemoved != prevRemoved {
		t.Fatalf("expected final unlink to be synced: removed=%d lastSynced=%d", finalRemoved, prevRemoved)
	}

	finalSegs := listCompactTestSegs(t, dir)
	if len(finalSegs) != 1 {
		t.Fatalf("expected 1 active segment after GroupWALStore Compact retry, got %v", finalSegs)
	}
	if err := gw.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := OpenGroupWALStore(dir, DiskWALOptions{MaxSegmentBytes: 1024})
	if err != nil {
		t.Fatalf("reopen GroupWALStore after Compact retry: %v", err)
	}
	_ = reopened.Close()
}

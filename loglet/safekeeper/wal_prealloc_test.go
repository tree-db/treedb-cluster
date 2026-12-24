package safekeeper

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"github.com/tree-db/treedb-distributed/virtuallog"
)

func makePreallocTestHS(term, vote, commit uint64) *raftpb.HardState {
	return &raftpb.HardState{
		Term:   proto.Uint64(term),
		Vote:   proto.Uint64(vote),
		Commit: proto.Uint64(commit),
	}
}

func makePreallocTestEntry(term, index uint64, data []byte) *raftpb.Entry {
	return &raftpb.Entry{
		Term:  proto.Uint64(term),
		Index: proto.Uint64(index),
		Type:  raftpb.EntryNormal.Enum(),
		Data:  data,
	}
}

func TestDiskWALStore_PreallocLiveLoadAndShortZeroTail(t *testing.T) {
	dir := t.TempDir()
	const maxSegBytes = int64(4096)

	store, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
	if err != nil {
		t.Fatalf("OpenDiskWALStore: %v", err)
	}
	defer func() { _ = store.Close() }()

	if err := store.Save(
		makePreallocTestHS(1, 1, 1),
		nil,
		[]*raftpb.Entry{makePreallocTestEntry(1, 1, []byte("live-load-1"))},
	); err != nil {
		t.Fatalf("Save 1: %v", err)
	}

	store.mu.Lock()
	segPath := store.segments[0].path
	activeSize := store.activeSize
	preallocSize := store.activePreallocSize
	store.mu.Unlock()

	if runtime.GOOS == "linux" && preallocSize > 0 {
		if preallocSize != maxSegBytes {
			t.Fatalf("activePreallocSize = %d, want %d", preallocSize, maxSegBytes)
		}
		fi, err := os.Stat(segPath)
		if err != nil {
			t.Fatalf("Stat active segment: %v", err)
		}
		if fi.Size() != maxSegBytes {
			t.Fatalf("open preallocated segment size = %d, want %d", fi.Size(), maxSegBytes)
		}
	}

	// Live Load() on open store must succeed and NOT truncate the preallocated segment.
	st, err := store.Load()
	if err != nil {
		t.Fatalf("live Load: %v", err)
	}
	if len(st.Entries) != 1 || string(st.Entries[0].GetData()) != "live-load-1" {
		t.Fatalf("unexpected live Load state: %+v", st)
	}
	if runtime.GOOS == "linux" && preallocSize > 0 {
		fi, err := os.Stat(segPath)
		if err != nil {
			t.Fatalf("Stat after live Load: %v", err)
		}
		if fi.Size() != maxSegBytes {
			t.Fatalf("live Load mutated preallocated segment size: got %d, want %d", fi.Size(), maxSegBytes)
		}
	}

	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	validFrameBytes, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatalf("ReadFile after Close: %v", err)
	}
	if int64(len(validFrameBytes)) != activeSize {
		t.Fatalf("closed segment size = %d, want %d", len(validFrameBytes), activeSize)
	}

	fsys := dst.Or(nil).FS()

	// Test scanSegmentFile with all-zero tails of lengths 1..13 (< walFrameHeaderBytes)
	// as well as >= walFrameHeaderBytes, for both allowTruncate=false and allowTruncate=true.
	for _, tailLen := range []int{1, 5, 13, 14, 64} {
		t.Run(fmt.Sprintf("zero_tail_%dB", tailLen), func(t *testing.T) {
			p := filepath.Join(t.TempDir(), segmentFilename(1))
			padded := append(append([]byte(nil), validFrameBytes...), make([]byte, tailLen)...)
			if err := os.WriteFile(p, padded, 0o644); err != nil {
				t.Fatalf("WriteFile: %v", err)
			}

			// allowTruncate=false (live Load path): must succeed without mutating file.
			acc := newWALReplayAcc()
			validSz, maxIdx, err := scanSegmentFile(fsys, p, 1, true, true, false, false, acc)
			if err != nil {
				t.Fatalf("scanSegmentFile(allowTruncate=false, tail=%d): %v", tailLen, err)
			}
			if validSz != activeSize || maxIdx != 1 {
				t.Fatalf("validSz=%d maxIdx=%d, want %d / 1", validSz, maxIdx, activeSize)
			}
			fi, err := os.Stat(p)
			if err != nil {
				t.Fatalf("Stat: %v", err)
			}
			if fi.Size() != int64(len(padded)) {
				t.Fatalf("allowTruncate=false mutated file size: got %d, want %d", fi.Size(), len(padded))
			}

			// allowTruncate=true (Open recovery path): must succeed and truncate to activeSize.
			acc2 := newWALReplayAcc()
			validSz2, maxIdx2, err := scanSegmentFile(fsys, p, 1, true, true, true, false, acc2)
			if err != nil {
				t.Fatalf("scanSegmentFile(allowTruncate=true, tail=%d): %v", tailLen, err)
			}
			if validSz2 != activeSize || maxIdx2 != 1 {
				t.Fatalf("validSz2=%d maxIdx2=%d, want %d / 1", validSz2, maxIdx2, activeSize)
			}
			fi2, err := os.Stat(p)
			if err != nil {
				t.Fatalf("Stat after truncate: %v", err)
			}
			if fi2.Size() != activeSize {
				t.Fatalf("allowTruncate=true file size = %d, want %d", fi2.Size(), activeSize)
			}
		})
	}

	// Non-zero tail (< walFrameHeaderBytes and >= walFrameHeaderBytes) MUST fail closed
	// when allowTruncate=false, and non-zero >= walFrameHeaderBytes MUST fail closed even
	// when allowTruncate=true.
	for _, tail := range [][]byte{{0x01, 0x00, 0x00, 0x00, 0x00}, bytes.Repeat([]byte{0xab}, 20)} {
		p := filepath.Join(t.TempDir(), segmentFilename(1))
		corrupt := append(append([]byte(nil), validFrameBytes...), tail...)
		if err := os.WriteFile(p, corrupt, 0o644); err != nil {
			t.Fatalf("WriteFile corrupt: %v", err)
		}
		if _, _, err := scanSegmentFile(fsys, p, 1, true, true, false, false, newWALReplayAcc()); !errors.Is(err, ErrCorruptWAL) {
			t.Fatalf("expected ErrCorruptWAL for non-zero tail len=%d (allowTruncate=false), got %v", len(tail), err)
		}
	}

	// Non-final segment (isLast=false) with all-zero tail MUST fail closed.
	for _, tailLen := range []int{5, 32} {
		p := filepath.Join(t.TempDir(), segmentFilename(1))
		padded := append(append([]byte(nil), validFrameBytes...), make([]byte, tailLen)...)
		if err := os.WriteFile(p, padded, 0o644); err != nil {
			t.Fatalf("WriteFile non-final: %v", err)
		}
		if _, _, err := scanSegmentFile(fsys, p, 1, true, false, true, false, newWALReplayAcc()); !errors.Is(err, ErrCorruptWAL) {
			t.Fatalf("expected ErrCorruptWAL for non-final zero tail len=%d, got %v", tailLen, err)
		}
	}

	// Sole compacted base segment (seq > 1, isFirst=true, isLast=true) all-zero at off==0 MUST fail closed.
	for _, zeroLen := range []int{5, 64} {
		p := filepath.Join(t.TempDir(), segmentFilename(2))
		if err := os.WriteFile(p, make([]byte, zeroLen), 0o644); err != nil {
			t.Fatalf("WriteFile zero compacted base: %v", err)
		}
		if _, _, err := scanSegmentFile(fsys, p, 2, true, true, true, false, newWALReplayAcc()); !errors.Is(err, ErrCorruptWAL) {
			t.Fatalf("expected ErrCorruptWAL for zeroed compacted base seq=2 len=%d, got %v", zeroLen, err)
		}
	}
}

func TestWALStore_CrashRecoveryAbandonPreallocatedSegment(t *testing.T) {
	t.Run("disk_wal", func(t *testing.T) {
		dir := t.TempDir()
		const maxSegBytes = int64(8192)
		store, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("OpenDiskWALStore: %v", err)
		}

		for i := uint64(1); i <= 3; i++ {
			if err := store.Save(
				makePreallocTestHS(1, 1, i),
				nil,
				[]*raftpb.Entry{makePreallocTestEntry(1, i, []byte(fmt.Sprintf("crash-rec-%d", i)))},
			); err != nil {
				t.Fatalf("Save %d: %v", i, err)
			}
		}

		// Simulate abrupt process crash: release OS handles WITHOUT calling store.Close()
		// so the preallocated zero tail remains on disk.
		store.mu.Lock()
		segPath := store.segments[len(store.segments)-1].path
		expectedValidSize := store.activeSize
		preallocSize := store.activePreallocSize
		activeF := store.activeFile
		lockF := store.lockFile
		store.activeFile = nil
		store.lockFile = nil
		store.closed = true
		store.mu.Unlock()
		_ = activeF.Close()
		_ = unlockWALDir(lockF)

		// On non-Linux (no fallocate), append a synthetic preallocated zero tail so
		// crash recovery of preallocated zero tails is tested on all platforms.
		if preallocSize == 0 {
			raw, err := os.ReadFile(segPath)
			if err != nil {
				t.Fatalf("ReadFile: %v", err)
			}
			padded := append(raw, make([]byte, int(maxSegBytes)-len(raw))...)
			if err := os.WriteFile(segPath, padded, 0o644); err != nil {
				t.Fatalf("WriteFile synthetic zero tail: %v", err)
			}
		}

		fiCrashed, err := os.Stat(segPath)
		if err != nil {
			t.Fatalf("Stat crashed segment: %v", err)
		}
		if fiCrashed.Size() != maxSegBytes {
			t.Fatalf("crashed segment size = %d, want %d", fiCrashed.Size(), maxSegBytes)
		}

		reopened, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("reopen after crash: %v", err)
		}
		st, err := reopened.Load()
		if err != nil {
			_ = reopened.Close()
			t.Fatalf("Load after crash reopen: %v", err)
		}
		if len(st.Entries) != 3 || string(st.Entries[2].GetData()) != "crash-rec-3" || st.HardState.GetCommit() != 3 {
			_ = reopened.Close()
			t.Fatalf("unexpected recovered state: hs=%+v entries=%d", st.HardState, len(st.Entries))
		}
		if err := reopened.Close(); err != nil {
			t.Fatalf("Close after reopen: %v", err)
		}
		fiClean, err := os.Stat(segPath)
		if err != nil {
			t.Fatalf("Stat after clean Close: %v", err)
		}
		if fiClean.Size() != expectedValidSize {
			t.Fatalf("closed recovered segment size = %d, want %d", fiClean.Size(), expectedValidSize)
		}
	})

	t.Run("group_wal", func(t *testing.T) {
		dir := t.TempDir()
		const maxSegBytes = int64(8192)
		store, err := OpenGroupWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("OpenGroupWALStore: %v", err)
		}

		gA := store.ForGroup("ga#1")
		gB := store.ForGroup("gb#1")
		if err := gA.Save(makePreallocTestHS(1, 1, 1), nil, []*raftpb.Entry{makePreallocTestEntry(1, 1, []byte("ga-1"))}); err != nil {
			t.Fatalf("gA Save: %v", err)
		}
		if err := gB.Save(makePreallocTestHS(1, 2, 1), nil, []*raftpb.Entry{makePreallocTestEntry(1, 1, []byte("gb-1"))}); err != nil {
			t.Fatalf("gB Save: %v", err)
		}

		// Abandon without Close().
		store.mu.Lock()
		segPath := store.segments[len(store.segments)-1].path
		expectedValidSize := store.activeSize
		preallocSize := store.activePreallocSize
		activeF := store.activeFile
		lockF := store.lockFile
		store.activeFile = nil
		store.lockFile = nil
		store.closed = true
		store.mu.Unlock()
		_ = activeF.Close()
		_ = unlockWALDir(lockF)

		if preallocSize == 0 {
			raw, err := os.ReadFile(segPath)
			if err != nil {
				t.Fatalf("ReadFile: %v", err)
			}
			padded := append(raw, make([]byte, int(maxSegBytes)-len(raw))...)
			if err := os.WriteFile(segPath, padded, 0o644); err != nil {
				t.Fatalf("WriteFile synthetic zero tail: %v", err)
			}
		}

		reopened, err := OpenGroupWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("reopen GroupWALStore after crash: %v", err)
		}
		stA, err := reopened.ForGroup("ga#1").Load()
		if err != nil {
			_ = reopened.Close()
			t.Fatalf("gA Load: %v", err)
		}
		stB, err := reopened.ForGroup("gb#1").Load()
		if err != nil {
			_ = reopened.Close()
			t.Fatalf("gB Load: %v", err)
		}
		if len(stA.Entries) != 1 || string(stA.Entries[0].GetData()) != "ga-1" {
			_ = reopened.Close()
			t.Fatalf("unexpected gA recovered entries: %+v", stA.Entries)
		}
		if len(stB.Entries) != 1 || string(stB.Entries[0].GetData()) != "gb-1" {
			_ = reopened.Close()
			t.Fatalf("unexpected gB recovered entries: %+v", stB.Entries)
		}
		if err := reopened.Close(); err != nil {
			t.Fatalf("Close reopened GroupWALStore: %v", err)
		}
		fiClean, err := os.Stat(segPath)
		if err != nil {
			t.Fatalf("Stat after clean Close: %v", err)
		}
		if fiClean.Size() != expectedValidSize {
			t.Fatalf("closed recovered group WAL segment size = %d, want %d", fiClean.Size(), expectedValidSize)
		}

		// Also verify scanGroupSegmentFile short (< walFrameHeaderBytes) all-zero tail
		// and fail-closed rejection on wiped compacted base (seq > 1) and non-zero tails.
		validBytes, err := os.ReadFile(segPath)
		if err != nil {
			t.Fatalf("ReadFile validBytes: %v", err)
		}
		fsys := dst.Or(nil).FS()
		for _, tailLen := range []int{1, 7, 13} {
			p := filepath.Join(t.TempDir(), segmentFilename(1))
			padded := append(append([]byte(nil), validBytes...), make([]byte, tailLen)...)
			if err := os.WriteFile(p, padded, 0o644); err != nil {
				t.Fatalf("WriteFile short zero tail: %v", err)
			}
			accs := make(map[string]*walReplayAcc)
			groups := make(map[string]*groupWALState)
			gotSz, _, err := scanGroupSegmentFile(fsys, p, 1, true, true, false, false, accs, groups)
			if err != nil {
				t.Fatalf("scanGroupSegmentFile(allowTruncate=false, tail=%d): %v", tailLen, err)
			}
			if gotSz != expectedValidSize {
				t.Fatalf("scanGroupSegmentFile valid size = %d, want %d", gotSz, expectedValidSize)
			}
		}

		pZeroBase := filepath.Join(t.TempDir(), segmentFilename(2))
		if err := os.WriteFile(pZeroBase, make([]byte, 7), 0o644); err != nil {
			t.Fatalf("WriteFile zero group base: %v", err)
		}
		if _, _, err := scanGroupSegmentFile(fsys, pZeroBase, 2, true, true, true, false, make(map[string]*walReplayAcc), make(map[string]*groupWALState)); !errors.Is(err, ErrCorruptWAL) {
			t.Fatalf("expected ErrCorruptWAL for zeroed compacted group base seq=2, got %v", err)
		}

		pBadTail := filepath.Join(t.TempDir(), segmentFilename(1))
		if err := os.WriteFile(pBadTail, append(append([]byte(nil), validBytes...), 0xde, 0xad, 0xbe), 0o644); err != nil {
			t.Fatalf("WriteFile bad tail: %v", err)
		}
		if _, _, err := scanGroupSegmentFile(fsys, pBadTail, 1, true, true, false, false, make(map[string]*walReplayAcc), make(map[string]*groupWALState)); !errors.Is(err, ErrCorruptWAL) {
			t.Fatalf("expected ErrCorruptWAL for non-zero short tail (allowTruncate=false), got %v", err)
		}
	})
}

func TestWALStore_RotateAndCloseTruncatePreallocatedSegments(t *testing.T) {
	t.Run("disk_wal", func(t *testing.T) {
		dir := t.TempDir()
		const maxSegBytes = int64(1024)
		store, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("OpenDiskWALStore: %v", err)
		}

		payload := bytes.Repeat([]byte("r"), 400)
		for i := uint64(1); i <= 6; i++ {
			if err := store.Save(
				makePreallocTestHS(1, 1, i),
				nil,
				[]*raftpb.Entry{makePreallocTestEntry(1, i, payload)},
			); err != nil {
				_ = store.Close()
				t.Fatalf("Save %d: %v", i, err)
			}
		}

		// While store is STILL OPEN, every rotated (non-final) segment must be
		// truncated to exact written bytes (no trailing preallocated zeros).
		store.mu.Lock()
		segPaths := make([]string, len(store.segments))
		for i, seg := range store.segments {
			segPaths[i] = seg.path
		}
		finalActiveSize := store.activeSize
		store.mu.Unlock()

		if len(segPaths) < 3 {
			_ = store.Close()
			t.Fatalf("expected >= 3 segments after rotation, got %d", len(segPaths))
		}
		fsys := dst.Or(nil).FS()
		for i := 0; i < len(segPaths)-1; i++ {
			fi, err := os.Stat(segPaths[i])
			if err != nil {
				_ = store.Close()
				t.Fatalf("Stat non-final segment %d: %v", i, err)
			}
			if fi.Size() >= maxSegBytes {
				_ = store.Close()
				t.Fatalf("non-final segment %d size = %d, expected truncated < %d", i, fi.Size(), maxSegBytes)
			}
			// Strict non-final scan must succeed with zero trailing bytes.
			if _, _, err := scanSegmentFile(fsys, segPaths[i], uint64(i+1), i == 0, false, false, false, newWALReplayAcc()); err != nil {
				_ = store.Close()
				t.Fatalf("strict non-final scan segment %d failed: %v", i, err)
			}
		}

		if err := store.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		fiLast, err := os.Stat(segPaths[len(segPaths)-1])
		if err != nil {
			t.Fatalf("Stat final segment after Close: %v", err)
		}
		if fiLast.Size() != finalActiveSize {
			t.Fatalf("final segment size after Close = %d, want %d", fiLast.Size(), finalActiveSize)
		}

		// DisableSync: true must NOT preallocate.
		noSyncDir := t.TempDir()
		ns, err := OpenDiskWALStore(noSyncDir, DiskWALOptions{MaxSegmentBytes: maxSegBytes, DisableSync: true})
		if err != nil {
			t.Fatalf("OpenDiskWALStore DisableSync: %v", err)
		}
		ns.mu.Lock()
		nsPrealloc := ns.activePreallocSize
		nsPath := ns.segments[0].path
		ns.mu.Unlock()
		if nsPrealloc != 0 {
			_ = ns.Close()
			t.Fatalf("DisableSync activePreallocSize = %d, want 0", nsPrealloc)
		}
		if fi, err := os.Stat(nsPath); err != nil || fi.Size() != 0 {
			_ = ns.Close()
			t.Fatalf("DisableSync initial segment size = %v (err=%v), want 0", fi.Size(), err)
		}
		_ = ns.Close()
	})

	t.Run("group_wal", func(t *testing.T) {
		dir := t.TempDir()
		const maxSegBytes = int64(1024)
		store, err := OpenGroupWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("OpenGroupWALStore: %v", err)
		}

		g := store.ForGroup("rot#1")
		payload := bytes.Repeat([]byte("g"), 400)
		for i := uint64(1); i <= 6; i++ {
			if err := g.Save(
				makePreallocTestHS(1, 1, i),
				nil,
				[]*raftpb.Entry{makePreallocTestEntry(1, i, payload)},
			); err != nil {
				_ = store.Close()
				t.Fatalf("Save %d: %v", i, err)
			}
		}

		store.mu.Lock()
		segPaths := make([]string, len(store.segments))
		for i, seg := range store.segments {
			segPaths[i] = seg.path
		}
		finalActiveSize := store.activeSize
		store.mu.Unlock()

		if len(segPaths) < 3 {
			_ = store.Close()
			t.Fatalf("expected >= 3 group WAL segments, got %d", len(segPaths))
		}
		fsys := dst.Or(nil).FS()
		for i := 0; i < len(segPaths)-1; i++ {
			fi, err := os.Stat(segPaths[i])
			if err != nil {
				_ = store.Close()
				t.Fatalf("Stat non-final group segment %d: %v", i, err)
			}
			if fi.Size() >= maxSegBytes {
				_ = store.Close()
				t.Fatalf("non-final group segment %d size = %d, expected truncated < %d", i, fi.Size(), maxSegBytes)
			}
			if _, _, err := scanGroupSegmentFile(fsys, segPaths[i], uint64(i+1), i == 0, false, false, false, make(map[string]*walReplayAcc), make(map[string]*groupWALState)); err != nil {
				_ = store.Close()
				t.Fatalf("strict non-final scan group segment %d failed: %v", i, err)
			}
		}

		if err := store.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		fiLast, err := os.Stat(segPaths[len(segPaths)-1])
		if err != nil {
			t.Fatalf("Stat final group segment after Close: %v", err)
		}
		if fiLast.Size() != finalActiveSize {
			t.Fatalf("final group segment size after Close = %d, want %d", fiLast.Size(), finalActiveSize)
		}

		// DisableSync: true must NOT preallocate.
		noSyncDir := t.TempDir()
		ns, err := OpenGroupWALStore(noSyncDir, DiskWALOptions{MaxSegmentBytes: maxSegBytes, DisableSync: true})
		if err != nil {
			t.Fatalf("OpenGroupWALStore DisableSync: %v", err)
		}
		ns.mu.Lock()
		nsPrealloc := ns.activePreallocSize
		ns.mu.Unlock()
		if nsPrealloc != 0 {
			_ = ns.Close()
			t.Fatalf("DisableSync GroupWALStore activePreallocSize = %d, want 0", nsPrealloc)
		}
		_ = ns.Close()
	})
}

type syncCountWrapperFile struct {
	dst.File
	syncCalls    atomic.Int64
	failNextSync atomic.Bool
	failNextWr   atomic.Bool
}

func (f *syncCountWrapperFile) Write(p []byte) (int, error) {
	if f.failNextWr.CompareAndSwap(true, false) {
		return 0, errors.New("injected write error")
	}
	return f.File.Write(p)
}

func (f *syncCountWrapperFile) Sync() error {
	f.syncCalls.Add(1)
	if f.failNextSync.CompareAndSwap(true, false) {
		return errors.New("injected sync error")
	}
	return f.File.Sync()
}

func TestWALStore_OversizedSingleFrameFallsBackToFullSync(t *testing.T) {
	const maxSegBytes = int64(512)
	bigPayload := bytes.Repeat([]byte("O"), 2048)

	t.Run("disk_wal", func(t *testing.T) {
		dir := t.TempDir()
		store, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("OpenDiskWALStore: %v", err)
		}
		// Verify an oversized frame > maxSegmentBytes bypasses fdatasync, falls
		// back to full f.Sync(), and recovers cleanly on real *os.File.
		if err := store.Save(
			makePreallocTestHS(1, 1, 1),
			nil,
			[]*raftpb.Entry{makePreallocTestEntry(1, 1, bigPayload)},
		); err != nil {
			_ = store.Close()
			t.Fatalf("Save oversized frame: %v", err)
		}
		if got := store.FsyncCount(); got != 1 {
			_ = store.Close()
			t.Fatalf("FsyncCount = %d, want 1", got)
		}
		store.mu.Lock()
		segPath := store.segments[0].path
		activeSize := store.activeSize
		store.mu.Unlock()
		if activeSize <= maxSegBytes {
			_ = store.Close()
			t.Fatalf("expected activeSize > %d for oversized frame, got %d", maxSegBytes, activeSize)
		}
		if err := store.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		fi, err := os.Stat(segPath)
		if err != nil {
			t.Fatalf("Stat: %v", err)
		}
		if fi.Size() != activeSize {
			t.Fatalf("oversized segment size after Close = %d, want %d", fi.Size(), activeSize)
		}

		reopened, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("reopen oversized DiskWALStore: %v", err)
		}
		defer func() { _ = reopened.Close() }()
		st, err := reopened.Load()
		if err != nil {
			t.Fatalf("Load reopened oversized: %v", err)
		}
		if len(st.Entries) != 1 || !bytes.Equal(st.Entries[0].GetData(), bigPayload) {
			t.Fatalf("oversized payload mismatch after reopen (len=%d)", len(st.Entries))
		}
	})

	t.Run("group_wal", func(t *testing.T) {
		dir := t.TempDir()
		store, err := OpenGroupWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("OpenGroupWALStore: %v", err)
		}
		if err := store.ForGroup("big#1").Save(
			makePreallocTestHS(1, 1, 1),
			nil,
			[]*raftpb.Entry{makePreallocTestEntry(1, 1, bigPayload)},
		); err != nil {
			_ = store.Close()
			t.Fatalf("GroupWALStore Save oversized frame: %v", err)
		}
		if got := store.FsyncCount(); got != 1 {
			_ = store.Close()
			t.Fatalf("FsyncCount = %d, want 1", got)
		}
		store.mu.Lock()
		segPath := store.segments[0].path
		activeSize := store.activeSize
		store.mu.Unlock()
		if activeSize <= maxSegBytes {
			_ = store.Close()
			t.Fatalf("expected activeSize > %d, got %d", maxSegBytes, activeSize)
		}
		if err := store.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		fi, err := os.Stat(segPath)
		if err != nil {
			t.Fatalf("Stat: %v", err)
		}
		if fi.Size() != activeSize {
			t.Fatalf("oversized group segment size after Close = %d, want %d", fi.Size(), activeSize)
		}

		reopened, err := OpenGroupWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("reopen oversized GroupWALStore: %v", err)
		}
		defer func() { _ = reopened.Close() }()
		st, err := reopened.ForGroup("big#1").Load()
		if err != nil {
			t.Fatalf("Load reopened oversized group: %v", err)
		}
		if len(st.Entries) != 1 || !bytes.Equal(st.Entries[0].GetData(), bigPayload) {
			t.Fatalf("oversized group payload mismatch after reopen (len=%d)", len(st.Entries))
		}
	})

	t.Run("syncWALData_fallback", func(t *testing.T) {
		f, err := os.CreateTemp(t.TempDir(), "sync-fallback-*")
		if err != nil {
			t.Fatalf("CreateTemp: %v", err)
		}
		defer func() { _ = f.Close() }()

		w := &syncCountWrapperFile{File: f}
		if err := syncWALData(dst.Or(nil), w, false); err != nil {
			t.Fatalf("syncWALData(useDataSync=false): %v", err)
		}
		if err := syncWALData(dst.Or(nil), w, true); err != nil {
			t.Fatalf("syncWALData(non-SyscallConn): %v", err)
		}
		if got := w.syncCalls.Load(); got != 2 {
			t.Fatalf("fallback f.Sync() calls = %d, want 2", got)
		}
	})
}

func TestWALStore_RollbackTruncateSyncedOnRotateAndClose(t *testing.T) {
	const maxSegBytes = int64(4096)

	t.Run("disk_wal_rollback_then_rotate", func(t *testing.T) {
		dir := t.TempDir()
		store, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("OpenDiskWALStore: %v", err)
		}
		defer func() { _ = store.Close() }()

		if err := store.Save(
			makePreallocTestHS(1, 1, 1),
			nil,
			[]*raftpb.Entry{makePreallocTestEntry(1, 1, []byte("disk-rb-1"))},
		); err != nil {
			t.Fatalf("Save 1: %v", err)
		}

		store.mu.Lock()
		wrapped := &syncCountWrapperFile{File: store.activeFile}
		store.activeFile = wrapped
		store.activePreallocSize = maxSegBytes
		seg1Path := store.segments[0].path
		wantSeg1Size := store.activeSize
		// Inject a write failure on Save 2 so appendFrameLocked -> rollbackActiveLocked runs.
		wrapped.failNextWr.Store(true)
		store.mu.Unlock()

		fsyncBefore := store.FsyncCount()
		if err := store.Save(
			makePreallocTestHS(1, 1, 2),
			nil,
			[]*raftpb.Entry{makePreallocTestEntry(1, 2, []byte("disk-rb-fail"))},
		); err == nil {
			t.Fatalf("expected injected write failure on Save 2")
		}

		store.mu.Lock()
		if store.activePreallocSize != 0 {
			store.mu.Unlock()
			t.Fatalf("after rollback: activePreallocSize = %d, want 0", store.activePreallocSize)
		}
		if !store.activeTruncateUnsynced {
			store.mu.Unlock()
			t.Fatalf("after rollback: activeTruncateUnsynced = false, want true")
		}
		if store.unsynced {
			store.mu.Unlock()
			t.Fatalf("after rollback: unsynced = true, want false")
		}
		syncBeforeRotate := wrapped.syncCalls.Load()
		err = store.rotateLocked()
		truncUnsyncedAfter := store.activeTruncateUnsynced
		segCount := len(store.segments)
		store.mu.Unlock()

		if err != nil {
			t.Fatalf("rotateLocked after rollback: %v", err)
		}
		if got := wrapped.syncCalls.Load(); got != syncBeforeRotate+1 {
			t.Fatalf("outgoing segment Sync() calls = %d, want %d", got, syncBeforeRotate+1)
		}
		if truncUnsyncedAfter {
			t.Fatalf("activeTruncateUnsynced = true after rotateLocked, want false")
		}
		if got := store.FsyncCount(); got != fsyncBefore {
			t.Fatalf("FsyncCount incremented on clean-unsynced rotate truncate sync: got %d, want %d", got, fsyncBefore)
		}
		if segCount != 2 {
			t.Fatalf("segment count = %d, want 2", segCount)
		}
		fi, err := os.Stat(seg1Path)
		if err != nil {
			t.Fatalf("Stat seg1: %v", err)
		}
		if fi.Size() != wantSeg1Size {
			t.Fatalf("rotated seg1 size = %d, want %d", fi.Size(), wantSeg1Size)
		}
	})

	t.Run("disk_wal_rotate_sync_failure_and_close_paths", func(t *testing.T) {
		// Case 1: rotateLocked Truncate succeeds then Sync fails -> clears activePreallocSize
		// and marks activeTruncateUnsynced=true so retry syncs cleanly.
		dir := t.TempDir()
		store, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("OpenDiskWALStore: %v", err)
		}
		if err := store.Save(
			makePreallocTestHS(1, 1, 1),
			nil,
			[]*raftpb.Entry{makePreallocTestEntry(1, 1, []byte("disk-rot-fail"))},
		); err != nil {
			_ = store.Close()
			t.Fatalf("Save 1: %v", err)
		}

		store.mu.Lock()
		wrapped := &syncCountWrapperFile{File: store.activeFile}
		wrapped.failNextSync.Store(true)
		store.activeFile = wrapped
		store.activePreallocSize = maxSegBytes
		err = store.rotateLocked()
		preallocAfterFail := store.activePreallocSize
		truncUnsyncedAfterFail := store.activeTruncateUnsynced
		store.mu.Unlock()
		if err == nil {
			_ = store.Close()
			t.Fatalf("expected rotateLocked Sync error")
		}
		if preallocAfterFail != 0 || !truncUnsyncedAfterFail {
			_ = store.Close()
			t.Fatalf("after rotate Sync failure: activePreallocSize=%d activeTruncateUnsynced=%v, want 0/true", preallocAfterFail, truncUnsyncedAfterFail)
		}
		// Subsequent full-sync Save (since activePreallocSize==0) must clear activeTruncateUnsynced.
		if err := store.Save(
			makePreallocTestHS(1, 1, 2),
			nil,
			[]*raftpb.Entry{makePreallocTestEntry(1, 2, []byte("disk-after-fail"))},
		); err != nil {
			_ = store.Close()
			t.Fatalf("Save 2 after failed rotate: %v", err)
		}
		store.mu.Lock()
		truncAfterSave := store.activeTruncateUnsynced
		store.mu.Unlock()
		if truncAfterSave {
			_ = store.Close()
			t.Fatalf("activeTruncateUnsynced = true after full Sync Save, want false")
		}

		// Clean Close with no rollback and unsynced==false (even with active preallocation)
		// must NOT call Sync() or bump FsyncCount().
		store.mu.Lock()
		store.activePreallocSize = maxSegBytes
		store.mu.Unlock()
		fsyncBeforeClose := store.FsyncCount()
		syncBeforeClose := wrapped.syncCalls.Load()
		if err := store.Close(); err != nil {
			t.Fatalf("clean Close: %v", err)
		}
		if got := wrapped.syncCalls.Load(); got != syncBeforeClose {
			t.Fatalf("clean Close called Sync(): got %d, want %d", got, syncBeforeClose)
		}
		if got := store.FsyncCount(); got != fsyncBeforeClose {
			t.Fatalf("clean Close incremented FsyncCount: got %d, want %d", got, fsyncBeforeClose)
		}

		// Case 2: rollback followed by Close() MUST call Sync() without bumping FsyncCount().
		dir2 := t.TempDir()
		store2, err := OpenDiskWALStore(dir2, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("OpenDiskWALStore 2: %v", err)
		}
		if err := store2.Save(
			makePreallocTestHS(1, 1, 1),
			nil,
			[]*raftpb.Entry{makePreallocTestEntry(1, 1, []byte("disk-rb-close"))},
		); err != nil {
			_ = store2.Close()
			t.Fatalf("Save 1: %v", err)
		}
		store2.mu.Lock()
		wrapped2 := &syncCountWrapperFile{File: store2.activeFile}
		store2.activeFile = wrapped2
		store2.activePreallocSize = maxSegBytes
		store2.rollbackActiveLocked(errors.New("injected"))
		store2.mu.Unlock()

		fsyncBeforeClose2 := store2.FsyncCount()
		if err := store2.Close(); err != nil {
			t.Fatalf("Close after rollback: %v", err)
		}
		if got := wrapped2.syncCalls.Load(); got != 1 {
			t.Fatalf("Close after rollback Sync() calls = %d, want 1", got)
		}
		if got := store2.FsyncCount(); got != fsyncBeforeClose2 {
			t.Fatalf("Close after rollback incremented FsyncCount: got %d, want %d", got, fsyncBeforeClose2)
		}
	})

	t.Run("group_wal_rollback_then_rotate", func(t *testing.T) {
		dir := t.TempDir()
		store, err := OpenGroupWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("OpenGroupWALStore: %v", err)
		}
		defer func() { _ = store.Close() }()

		g := store.ForGroup("rb#1")
		if err := g.Save(
			makePreallocTestHS(1, 1, 1),
			nil,
			[]*raftpb.Entry{makePreallocTestEntry(1, 1, []byte("group-rb-1"))},
		); err != nil {
			t.Fatalf("Save 1: %v", err)
		}

		store.mu.Lock()
		wrapped := &syncCountWrapperFile{File: store.activeFile}
		store.activeFile = wrapped
		store.activePreallocSize = maxSegBytes
		seg1Path := store.segments[0].path
		wantSeg1Size := store.activeSize
		// Inject write error on Save 2 so flushOneBatchLocked ioErr rollback runs.
		wrapped.failNextWr.Store(true)
		store.mu.Unlock()

		fsyncBefore := store.FsyncCount()
		if err := g.Save(
			makePreallocTestHS(1, 1, 2),
			nil,
			[]*raftpb.Entry{makePreallocTestEntry(1, 2, []byte("group-rb-fail"))},
		); err == nil {
			t.Fatalf("expected injected write failure on GroupWALStore Save 2")
		}

		store.mu.Lock()
		if store.activePreallocSize != 0 {
			store.mu.Unlock()
			t.Fatalf("after flushOneBatchLocked rollback: activePreallocSize = %d, want 0", store.activePreallocSize)
		}
		if !store.activeTruncateUnsynced {
			store.mu.Unlock()
			t.Fatalf("after flushOneBatchLocked rollback: activeTruncateUnsynced = false, want true")
		}
		if store.unsynced {
			store.mu.Unlock()
			t.Fatalf("after flushOneBatchLocked rollback: unsynced = true, want false")
		}
		syncBeforeRotate := wrapped.syncCalls.Load()
		err = store.rotateLocked()
		truncUnsyncedAfter := store.activeTruncateUnsynced
		segCount := len(store.segments)
		store.mu.Unlock()

		if err != nil {
			t.Fatalf("GroupWALStore rotateLocked after rollback: %v", err)
		}
		if got := wrapped.syncCalls.Load(); got != syncBeforeRotate+1 {
			t.Fatalf("outgoing group segment Sync() calls = %d, want %d", got, syncBeforeRotate+1)
		}
		if truncUnsyncedAfter {
			t.Fatalf("GroupWALStore activeTruncateUnsynced = true after rotateLocked, want false")
		}
		if got := store.FsyncCount(); got != fsyncBefore {
			t.Fatalf("GroupWALStore FsyncCount incremented on clean-unsynced rotate truncate sync: got %d, want %d", got, fsyncBefore)
		}
		if segCount != 2 {
			t.Fatalf("group segment count = %d, want 2", segCount)
		}
		fi, err := os.Stat(seg1Path)
		if err != nil {
			t.Fatalf("Stat group seg1: %v", err)
		}
		if fi.Size() != wantSeg1Size {
			t.Fatalf("rotated group seg1 size = %d, want %d", fi.Size(), wantSeg1Size)
		}
	})

	t.Run("group_wal_rotate_sync_failure_and_close_paths", func(t *testing.T) {
		dir := t.TempDir()
		store, err := OpenGroupWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("OpenGroupWALStore: %v", err)
		}
		g := store.ForGroup("rotfail#1")
		if err := g.Save(
			makePreallocTestHS(1, 1, 1),
			nil,
			[]*raftpb.Entry{makePreallocTestEntry(1, 1, []byte("group-rot-fail"))},
		); err != nil {
			_ = store.Close()
			t.Fatalf("Save 1: %v", err)
		}

		store.mu.Lock()
		wrapped := &syncCountWrapperFile{File: store.activeFile}
		wrapped.failNextSync.Store(true)
		store.activeFile = wrapped
		store.activePreallocSize = maxSegBytes
		err = store.rotateLocked()
		preallocAfterFail := store.activePreallocSize
		truncUnsyncedAfterFail := store.activeTruncateUnsynced
		store.mu.Unlock()
		if err == nil {
			_ = store.Close()
			t.Fatalf("expected GroupWALStore rotateLocked Sync error")
		}
		if preallocAfterFail != 0 || !truncUnsyncedAfterFail {
			_ = store.Close()
			t.Fatalf("after group rotate Sync failure: activePreallocSize=%d activeTruncateUnsynced=%v, want 0/true", preallocAfterFail, truncUnsyncedAfterFail)
		}
		if err := g.Save(
			makePreallocTestHS(1, 1, 2),
			nil,
			[]*raftpb.Entry{makePreallocTestEntry(1, 2, []byte("group-after-fail"))},
		); err != nil {
			_ = store.Close()
			t.Fatalf("Save 2 after failed rotate: %v", err)
		}
		store.mu.Lock()
		truncAfterSave := store.activeTruncateUnsynced
		store.mu.Unlock()
		if truncAfterSave {
			_ = store.Close()
			t.Fatalf("GroupWALStore activeTruncateUnsynced = true after full Sync Save, want false")
		}

		// Clean Close with no rollback and unsynced==false (even with active preallocation)
		// must NOT call Sync() or bump FsyncCount().
		store.mu.Lock()
		store.activePreallocSize = maxSegBytes
		store.mu.Unlock()
		fsyncBeforeClose := store.FsyncCount()
		syncBeforeClose := wrapped.syncCalls.Load()
		if err := store.Close(); err != nil {
			t.Fatalf("clean GroupWALStore Close: %v", err)
		}
		if got := wrapped.syncCalls.Load(); got != syncBeforeClose {
			t.Fatalf("clean GroupWALStore Close called Sync(): got %d, want %d", got, syncBeforeClose)
		}
		if got := store.FsyncCount(); got != fsyncBeforeClose {
			t.Fatalf("clean GroupWALStore Close incremented FsyncCount: got %d, want %d", got, fsyncBeforeClose)
		}

		// Rollback followed by Close() MUST call Sync() without bumping FsyncCount().
		dir2 := t.TempDir()
		store2, err := OpenGroupWALStore(dir2, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("OpenGroupWALStore 2: %v", err)
		}
		if err := store2.ForGroup("rbc#1").Save(
			makePreallocTestHS(1, 1, 1),
			nil,
			[]*raftpb.Entry{makePreallocTestEntry(1, 1, []byte("group-rb-close"))},
		); err != nil {
			_ = store2.Close()
			t.Fatalf("Save 1: %v", err)
		}
		store2.mu.Lock()
		wrapped2 := &syncCountWrapperFile{File: store2.activeFile}
		store2.activeFile = wrapped2
		store2.activePreallocSize = maxSegBytes
		store2.rollbackActiveLocked(errors.New("injected"))
		store2.mu.Unlock()

		fsyncBeforeClose2 := store2.FsyncCount()
		if err := store2.Close(); err != nil {
			t.Fatalf("GroupWALStore Close after rollback: %v", err)
		}
		if got := wrapped2.syncCalls.Load(); got != 1 {
			t.Fatalf("GroupWALStore Close after rollback Sync() calls = %d, want 1", got)
		}
		if got := store2.FsyncCount(); got != fsyncBeforeClose2 {
			t.Fatalf("GroupWALStore Close after rollback incremented FsyncCount: got %d, want %d", got, fsyncBeforeClose2)
		}
	})
}

func TestWALStore_TornWriteIntoPreallocatedZeroTail(t *testing.T) {
	const maxSegBytes = int64(8192)
	padToPrealloc := func(prefix []byte) []byte {
		if int64(len(prefix)) >= maxSegBytes {
			t.Fatalf("prefix len %d >= maxSegBytes %d", len(prefix), maxSegBytes)
		}
		out := make([]byte, maxSegBytes)
		copy(out, prefix)
		return out
	}

	t.Run("disk_wal", func(t *testing.T) {
		seedDir := t.TempDir()
		store, err := OpenDiskWALStore(seedDir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("OpenDiskWALStore seed: %v", err)
		}
		if err := store.Save(
			makePreallocTestHS(1, 1, 1),
			nil,
			[]*raftpb.Entry{makePreallocTestEntry(1, 1, []byte("valid-frame-1"))},
		); err != nil {
			_ = store.Close()
			t.Fatalf("Save 1: %v", err)
		}
		if err := store.Close(); err != nil {
			t.Fatalf("Close after frame 1: %v", err)
		}
		segName := segmentFilename(1)
		frame1Bytes, err := os.ReadFile(filepath.Join(seedDir, segName))
		if err != nil {
			t.Fatalf("ReadFile frame 1: %v", err)
		}

		store, err = OpenDiskWALStore(seedDir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("reopen seed: %v", err)
		}
		if err := store.Save(
			makePreallocTestHS(1, 1, 2),
			nil,
			[]*raftpb.Entry{makePreallocTestEntry(1, 2, bytes.Repeat([]byte("p"), 256))},
		); err != nil {
			_ = store.Close()
			t.Fatalf("Save 2: %v", err)
		}
		if err := store.Close(); err != nil {
			t.Fatalf("Close after frame 2: %v", err)
		}
		bothFrames, err := os.ReadFile(filepath.Join(seedDir, segName))
		if err != nil {
			t.Fatalf("ReadFile bothFrames: %v", err)
		}
		frame2Bytes := bothFrames[len(frame1Bytes):]
		if binary.BigEndian.Uint32(frame2Bytes[len(frame2Bytes)-4:]) == 0 {
			t.Fatalf("unexpected zero trailer CRC on seed frame 2")
		}

		recoverable := []struct {
			name   string
			prefix []byte
		}{
			{
				name:   "torn_2B_header",
				prefix: append(append([]byte(nil), frame1Bytes...), frame2Bytes[:2]...),
			},
			{
				name:   "torn_6B_header",
				prefix: append(append([]byte(nil), frame1Bytes...), frame2Bytes[:6]...),
			},
			{
				name:   "torn_12B_partial_hdrcrc",
				prefix: append(append([]byte(nil), frame1Bytes...), frame2Bytes[:12]...),
			},
			{
				name:   "torn_payload_zero_trailer",
				prefix: append(append([]byte(nil), frame1Bytes...), frame2Bytes[:walFrameHeaderBytes+32]...),
			},
		}

		for _, tc := range recoverable {
			t.Run(tc.name, func(t *testing.T) {
				dir := t.TempDir()
				segPath := filepath.Join(dir, segName)
				if err := os.WriteFile(segPath, padToPrealloc(tc.prefix), 0o644); err != nil {
					t.Fatalf("WriteFile: %v", err)
				}
				reopened, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
				if err != nil {
					t.Fatalf("OpenDiskWALStore(%s): %v", tc.name, err)
				}
				st, err := reopened.Load()
				if err != nil {
					_ = reopened.Close()
					t.Fatalf("Load: %v", err)
				}
				if st.HardState.GetCommit() != 1 || len(st.Entries) != 1 || string(st.Entries[0].GetData()) != "valid-frame-1" {
					_ = reopened.Close()
					t.Fatalf("unexpected recovered state: hs=%+v entries=%+v", st.HardState, st.Entries)
				}
				if err := reopened.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}
				fi, err := os.Stat(segPath)
				if err != nil {
					t.Fatalf("Stat: %v", err)
				}
				if fi.Size() != int64(len(frame1Bytes)) {
					t.Fatalf("recovered seg size = %d, want %d", fi.Size(), len(frame1Bytes))
				}
			})
		}

		corruptCases := []struct {
			name   string
			mutate func(f2 []byte)
		}{
			{
				name: "corrupt_payload_nonzero_crc_fails_closed",
				mutate: func(f2 []byte) {
					f2[walFrameHeaderBytes+10] ^= 0x55
				},
			},
			{
				name: "corrupt_crc_nonzero_fails_closed",
				mutate: func(f2 []byte) {
					f2[len(f2)-1] ^= 0xff
					if binary.BigEndian.Uint32(f2[len(f2)-4:]) == 0 {
						f2[len(f2)-1] ^= 0x01
					}
				},
			},
			{
				name: "corrupt_payloadlen_bitflip_fails_closed",
				mutate: func(f2 []byte) {
					f2[6] ^= 0x01
				},
			},
		}

		for _, tc := range corruptCases {
			t.Run(tc.name, func(t *testing.T) {
				dir := t.TempDir()
				segPath := filepath.Join(dir, segName)
				f2Copy := append([]byte(nil), frame2Bytes...)
				tc.mutate(f2Copy)
				content := padToPrealloc(append(append([]byte(nil), frame1Bytes...), f2Copy...))
				if err := os.WriteFile(segPath, content, 0o644); err != nil {
					t.Fatalf("WriteFile: %v", err)
				}
				if _, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes}); !errors.Is(err, ErrCorruptWAL) {
					t.Fatalf("expected ErrCorruptWAL for %s, got %v", tc.name, err)
				}
				fi, err := os.Stat(segPath)
				if err != nil {
					t.Fatalf("Stat: %v", err)
				}
				if fi.Size() != maxSegBytes {
					t.Fatalf("corrupt segment was unexpectedly truncated: size=%d want=%d", fi.Size(), maxSegBytes)
				}
			})
		}
	})

	t.Run("group_wal", func(t *testing.T) {
		seedDir := t.TempDir()
		store, err := OpenGroupWALStore(seedDir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("OpenGroupWALStore seed: %v", err)
		}
		if err := store.ForGroup("torn#1").Save(
			makePreallocTestHS(1, 1, 1),
			nil,
			[]*raftpb.Entry{makePreallocTestEntry(1, 1, []byte("valid-group-frame-1"))},
		); err != nil {
			_ = store.Close()
			t.Fatalf("Save 1: %v", err)
		}
		if err := store.Close(); err != nil {
			t.Fatalf("Close after frame 1: %v", err)
		}
		segName := segmentFilename(1)
		frame1Bytes, err := os.ReadFile(filepath.Join(seedDir, segName))
		if err != nil {
			t.Fatalf("ReadFile frame 1: %v", err)
		}

		store, err = OpenGroupWALStore(seedDir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("reopen seed: %v", err)
		}
		if err := store.ForGroup("torn#1").Save(
			makePreallocTestHS(1, 1, 2),
			nil,
			[]*raftpb.Entry{makePreallocTestEntry(1, 2, bytes.Repeat([]byte("q"), 256))},
		); err != nil {
			_ = store.Close()
			t.Fatalf("Save 2: %v", err)
		}
		if err := store.Close(); err != nil {
			t.Fatalf("Close after frame 2: %v", err)
		}
		bothFrames, err := os.ReadFile(filepath.Join(seedDir, segName))
		if err != nil {
			t.Fatalf("ReadFile bothFrames: %v", err)
		}
		frame2Bytes := bothFrames[len(frame1Bytes):]
		if binary.BigEndian.Uint32(frame2Bytes[len(frame2Bytes)-4:]) == 0 {
			t.Fatalf("unexpected zero trailer CRC on seed group frame 2")
		}

		recoverable := []struct {
			name   string
			prefix []byte
		}{
			{
				name:   "torn_2B_header",
				prefix: append(append([]byte(nil), frame1Bytes...), frame2Bytes[:2]...),
			},
			{
				name:   "torn_6B_header",
				prefix: append(append([]byte(nil), frame1Bytes...), frame2Bytes[:6]...),
			},
			{
				name:   "torn_12B_partial_hdrcrc",
				prefix: append(append([]byte(nil), frame1Bytes...), frame2Bytes[:12]...),
			},
			{
				name:   "torn_payload_zero_trailer",
				prefix: append(append([]byte(nil), frame1Bytes...), frame2Bytes[:walFrameHeaderBytes+32]...),
			},
		}

		for _, tc := range recoverable {
			t.Run(tc.name, func(t *testing.T) {
				dir := t.TempDir()
				segPath := filepath.Join(dir, segName)
				if err := os.WriteFile(segPath, padToPrealloc(tc.prefix), 0o644); err != nil {
					t.Fatalf("WriteFile: %v", err)
				}
				reopened, err := OpenGroupWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
				if err != nil {
					t.Fatalf("OpenGroupWALStore(%s): %v", tc.name, err)
				}
				st, err := reopened.ForGroup("torn#1").Load()
				if err != nil {
					_ = reopened.Close()
					t.Fatalf("Load: %v", err)
				}
				if st.HardState.GetCommit() != 1 || len(st.Entries) != 1 || string(st.Entries[0].GetData()) != "valid-group-frame-1" {
					_ = reopened.Close()
					t.Fatalf("unexpected recovered group state: hs=%+v entries=%+v", st.HardState, st.Entries)
				}
				if err := reopened.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}
				fi, err := os.Stat(segPath)
				if err != nil {
					t.Fatalf("Stat: %v", err)
				}
				if fi.Size() != int64(len(frame1Bytes)) {
					t.Fatalf("recovered group seg size = %d, want %d", fi.Size(), len(frame1Bytes))
				}
			})
		}

		corruptCases := []struct {
			name   string
			mutate func(f2 []byte)
		}{
			{
				name: "corrupt_payload_nonzero_crc_fails_closed",
				mutate: func(f2 []byte) {
					f2[walFrameHeaderBytes+10] ^= 0x55
				},
			},
			{
				name: "corrupt_crc_nonzero_fails_closed",
				mutate: func(f2 []byte) {
					f2[len(f2)-1] ^= 0xff
					if binary.BigEndian.Uint32(f2[len(f2)-4:]) == 0 {
						f2[len(f2)-1] ^= 0x01
					}
				},
			},
			{
				name: "corrupt_payloadlen_bitflip_fails_closed",
				mutate: func(f2 []byte) {
					f2[6] ^= 0x01
				},
			},
		}

		for _, tc := range corruptCases {
			t.Run(tc.name, func(t *testing.T) {
				dir := t.TempDir()
				segPath := filepath.Join(dir, segName)
				f2Copy := append([]byte(nil), frame2Bytes...)
				tc.mutate(f2Copy)
				content := padToPrealloc(append(append([]byte(nil), frame1Bytes...), f2Copy...))
				if err := os.WriteFile(segPath, content, 0o644); err != nil {
					t.Fatalf("WriteFile: %v", err)
				}
				if _, err := OpenGroupWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes}); !errors.Is(err, ErrCorruptWAL) {
					t.Fatalf("expected ErrCorruptWAL for %s, got %v", tc.name, err)
				}
				fi, err := os.Stat(segPath)
				if err != nil {
					t.Fatalf("Stat: %v", err)
				}
				if fi.Size() != maxSegBytes {
					t.Fatalf("corrupt group segment was unexpectedly truncated: size=%d want=%d", fi.Size(), maxSegBytes)
				}
			})
		}
	})
}

func BenchmarkDiskWALStore_SaveSync(b *testing.B) {
	benchmarkDiskWALStoreSaveSync(b, 256)
}

func BenchmarkDiskWALStore_SaveSync_16KB(b *testing.B) {
	benchmarkDiskWALStoreSaveSync(b, 16<<10)
}

func benchmarkDiskWALStoreSaveSync(b *testing.B, payloadBytes int) {
	dir := b.TempDir()
	store, err := OpenDiskWALStore(dir, DiskWALOptions{})
	if err != nil {
		b.Fatalf("OpenDiskWALStore: %v", err)
	}
	defer func() { _ = store.Close() }()

	payload := bytes.Repeat([]byte("w"), payloadBytes)
	latencies := make([]time.Duration, 0, b.N)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		idx := uint64(i + 1)
		hs := makePreallocTestHS(1, 1, idx)
		ent := makePreallocTestEntry(1, idx, payload)
		t0 := time.Now()
		if err := store.Save(hs, nil, []*raftpb.Entry{ent}); err != nil {
			b.Fatalf("Save %d: %v", idx, err)
		}
		latencies = append(latencies, time.Since(t0))
	}
	b.StopTimer()

	if len(latencies) > 0 {
		slices.Sort(latencies)
		p50 := latencies[len(latencies)*50/100]
		p95 := latencies[len(latencies)*95/100]
		p99 := latencies[len(latencies)*99/100]
		b.ReportMetric(float64(p50.Microseconds())/1000.0, "p50_ms")
		b.ReportMetric(float64(p95.Microseconds())/1000.0, "p95_ms")
		b.ReportMetric(float64(p99.Microseconds())/1000.0, "p99_ms")
		b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/s")
	}
}

func TestDiskWALStore_ChunkedZeroFillGrowthAndReopen(t *testing.T) {
	const maxSegBytes = int64(2 << 20) // 2 MiB
	dir := t.TempDir()

	var probeCalls atomic.Int64
	origProbe := probeWALPwritev2DSyncFn
	probeWALPwritev2DSyncFn = func(w *dst.World, f dst.File, offset int64) (bool, error) {
		probeCalls.Add(1)
		return origProbe(w, f, offset)
	}
	t.Cleanup(func() { probeWALPwritev2DSyncFn = origProbe })

	store, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
	if err != nil {
		t.Fatalf("OpenDiskWALStore: %v", err)
	}

	store.mu.Lock()
	segPath := store.segments[0].path
	initPrealloc := store.activePreallocSize
	initProbed := store.activeDSyncProbed
	store.mu.Unlock()

	if runtime.GOOS == "linux" {
		if initPrealloc != initialWALZeroFillBytes {
			_ = store.Close()
			t.Fatalf("initial activePreallocSize = %d, want %d", initPrealloc, initialWALZeroFillBytes)
		}
		if !initProbed || probeCalls.Load() != 1 {
			_ = store.Close()
			t.Fatalf("initial probe state: activeDSyncProbed=%v probeCalls=%d, want true/1", initProbed, probeCalls.Load())
		}
		fi, err := os.Stat(segPath)
		if err != nil {
			_ = store.Close()
			t.Fatalf("Stat initial segment: %v", err)
		}
		if fi.Size() != initialWALZeroFillBytes {
			_ = store.Close()
			t.Fatalf("initial segment file size = %d, want %d", fi.Size(), initialWALZeroFillBytes)
		}
	}

	payload := bytes.Repeat([]byte("c"), 64<<10) // 64 KiB per Save
	var saveCount int64
	var idx uint64
	saveOne := func() {
		idx++
		saveCount++
		if err := store.Save(
			makePreallocTestHS(1, 1, idx),
			nil,
			[]*raftpb.Entry{makePreallocTestEntry(1, idx, payload)},
		); err != nil {
			_ = store.Close()
			t.Fatalf("Save %d: %v", idx, err)
		}
	}

	// Cross 256 KiB boundary (5 * ~64 KiB ~= 320 KiB) -> should grow to 1 MiB.
	for i := 0; i < 5; i++ {
		saveOne()
	}
	store.mu.Lock()
	prealloc1M := store.activePreallocSize
	segCountAfter1M := len(store.segments)
	store.mu.Unlock()
	if segCountAfter1M != 1 {
		_ = store.Close()
		t.Fatalf("unexpected rotation at 320 KiB: segments=%d", segCountAfter1M)
	}
	if runtime.GOOS == "linux" {
		if prealloc1M != 1<<20 {
			_ = store.Close()
			t.Fatalf("after 256 KiB boundary: activePreallocSize = %d, want %d", prealloc1M, 1<<20)
		}
		fi, err := os.Stat(segPath)
		if err != nil {
			_ = store.Close()
			t.Fatalf("Stat after 1 MiB growth: %v", err)
		}
		if fi.Size() != 1<<20 {
			_ = store.Close()
			t.Fatalf("file size after 1 MiB growth = %d, want %d", fi.Size(), 1<<20)
		}
		if got := probeCalls.Load(); got != 1 {
			_ = store.Close()
			t.Fatalf("RWF_DSYNC re-probed on chunk extension: probeCalls=%d, want 1", got)
		}
	}

	// Cross 1 MiB boundary (17 * ~64 KiB ~= 1.09 MiB) -> should grow to 2 MiB.
	for i := 0; i < 12; i++ {
		saveOne()
	}
	store.mu.Lock()
	prealloc2M := store.activePreallocSize
	activeBeforeClose := store.activeSize
	store.mu.Unlock()
	if runtime.GOOS == "linux" {
		if prealloc2M != maxSegBytes {
			_ = store.Close()
			t.Fatalf("after 1 MiB boundary: activePreallocSize = %d, want %d", prealloc2M, maxSegBytes)
		}
		fi, err := os.Stat(segPath)
		if err != nil {
			_ = store.Close()
			t.Fatalf("Stat after 2 MiB growth: %v", err)
		}
		if fi.Size() != maxSegBytes {
			_ = store.Close()
			t.Fatalf("file size after 2 MiB growth = %d, want %d", fi.Size(), maxSegBytes)
		}
		if got := probeCalls.Load(); got != 1 {
			_ = store.Close()
			t.Fatalf("RWF_DSYNC re-probed on 2 MiB extension: probeCalls=%d, want 1", got)
		}
	}
	if got := store.FsyncCount(); got != saveCount {
		_ = store.Close()
		t.Fatalf("FsyncCount = %d, want %d (extension f.Sync must not increment FsyncCount)", got, saveCount)
	}

	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	fiClosed, err := os.Stat(segPath)
	if err != nil {
		t.Fatalf("Stat after Close: %v", err)
	}
	if fiClosed.Size() != activeBeforeClose {
		t.Fatalf("closed segment size = %d, want %d", fiClosed.Size(), activeBeforeClose)
	}

	// Reopen and verify zero-fill tail [lastValidSize, reopenTarget) does not disturb existing frames.
	reopened, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
	if err != nil {
		t.Fatalf("reopen DiskWALStore: %v", err)
	}
	if runtime.GOOS == "linux" {
		wantReopenTarget := reopenWALZeroFillTarget(activeBeforeClose, maxSegBytes)
		reopened.mu.Lock()
		gotPrealloc := reopened.activePreallocSize
		gotProbed := reopened.activeDSyncProbed
		reopened.mu.Unlock()
		if gotPrealloc != wantReopenTarget {
			_ = reopened.Close()
			t.Fatalf("reopened activePreallocSize = %d, want %d", gotPrealloc, wantReopenTarget)
		}
		if !gotProbed {
			_ = reopened.Close()
			t.Fatalf("reopened activeDSyncProbed = false, want true")
		}
	}

	st, err := reopened.Load()
	if err != nil {
		_ = reopened.Close()
		t.Fatalf("Load after reopen: %v", err)
	}
	if uint64(len(st.Entries)) != idx || st.HardState.GetCommit() != idx {
		_ = reopened.Close()
		t.Fatalf("recovered entries=%d commit=%d, want %d", len(st.Entries), st.HardState.GetCommit(), idx)
	}

	// Append one more entry after reopen and verify clean truncation on Close.
	idx++
	if err := reopened.Save(
		makePreallocTestHS(1, 1, idx),
		nil,
		[]*raftpb.Entry{makePreallocTestEntry(1, idx, []byte("after-reopen"))},
	); err != nil {
		_ = reopened.Close()
		t.Fatalf("Save after reopen: %v", err)
	}
	reopened.mu.Lock()
	finalActiveSize := reopened.activeSize
	reopened.mu.Unlock()
	if err := reopened.Close(); err != nil {
		t.Fatalf("Close reopened: %v", err)
	}
	fiFinal, err := os.Stat(segPath)
	if err != nil {
		t.Fatalf("Stat final: %v", err)
	}
	if fiFinal.Size() != finalActiveSize {
		t.Fatalf("final closed size = %d, want %d", fiFinal.Size(), finalActiveSize)
	}

	verifyStore, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
	if err != nil {
		t.Fatalf("reopen verify: %v", err)
	}
	defer func() { _ = verifyStore.Close() }()
	st2, err := verifyStore.Load()
	if err != nil {
		t.Fatalf("Load verify: %v", err)
	}
	if uint64(len(st2.Entries)) != idx || string(st2.Entries[len(st2.Entries)-1].GetData()) != "after-reopen" {
		t.Fatalf("verify state mismatch: len=%d last=%q", len(st2.Entries), st2.Entries[len(st2.Entries)-1].GetData())
	}
}

func TestGroupWALStore_ChunkedZeroFillGrowthAndReopen(t *testing.T) {
	const maxSegBytes = int64(2 << 20) // 2 MiB
	dir := t.TempDir()

	var probeCalls atomic.Int64
	origProbe := probeWALPwritev2DSyncFn
	probeWALPwritev2DSyncFn = func(w *dst.World, f dst.File, offset int64) (bool, error) {
		probeCalls.Add(1)
		return origProbe(w, f, offset)
	}
	t.Cleanup(func() { probeWALPwritev2DSyncFn = origProbe })

	store, err := OpenGroupWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
	if err != nil {
		t.Fatalf("OpenGroupWALStore: %v", err)
	}

	store.mu.Lock()
	segPath := store.segments[0].path
	initPrealloc := store.activePreallocSize
	store.mu.Unlock()

	if runtime.GOOS == "linux" {
		if initPrealloc != initialWALZeroFillBytes {
			_ = store.Close()
			t.Fatalf("initial group activePreallocSize = %d, want %d", initPrealloc, initialWALZeroFillBytes)
		}
		if got := probeCalls.Load(); got != 1 {
			_ = store.Close()
			t.Fatalf("initial group probeCalls = %d, want 1", got)
		}
	}

	g := store.ForGroup("chunk#1")
	payload := bytes.Repeat([]byte("g"), 64<<10)
	var saveCount int64
	var idx uint64
	saveOne := func() {
		idx++
		saveCount++
		if err := g.Save(
			makePreallocTestHS(1, 1, idx),
			nil,
			[]*raftpb.Entry{makePreallocTestEntry(1, idx, payload)},
		); err != nil {
			_ = store.Close()
			t.Fatalf("group Save %d: %v", idx, err)
		}
	}

	// Cross 256 KiB -> 1 MiB.
	for i := 0; i < 5; i++ {
		saveOne()
	}
	if runtime.GOOS == "linux" {
		store.mu.Lock()
		got := store.activePreallocSize
		store.mu.Unlock()
		if got != 1<<20 {
			_ = store.Close()
			t.Fatalf("group activePreallocSize after 256 KiB = %d, want %d", got, 1<<20)
		}
		if probeCalls.Load() != 1 {
			_ = store.Close()
			t.Fatalf("group RWF_DSYNC re-probed on 1 MiB growth: %d", probeCalls.Load())
		}
	}

	// Cross 1 MiB -> 2 MiB.
	for i := 0; i < 12; i++ {
		saveOne()
	}
	store.mu.Lock()
	prealloc2M := store.activePreallocSize
	activeBeforeClose := store.activeSize
	store.mu.Unlock()
	if runtime.GOOS == "linux" {
		if prealloc2M != maxSegBytes {
			_ = store.Close()
			t.Fatalf("group activePreallocSize after 1 MiB = %d, want %d", prealloc2M, maxSegBytes)
		}
		if probeCalls.Load() != 1 {
			_ = store.Close()
			t.Fatalf("group RWF_DSYNC re-probed on 2 MiB growth: %d", probeCalls.Load())
		}
	}
	if got := store.FsyncCount(); got != saveCount {
		_ = store.Close()
		t.Fatalf("group FsyncCount = %d, want %d", got, saveCount)
	}

	if err := store.Close(); err != nil {
		t.Fatalf("Close group store: %v", err)
	}
	fiClosed, err := os.Stat(segPath)
	if err != nil {
		t.Fatalf("Stat closed group segment: %v", err)
	}
	if fiClosed.Size() != activeBeforeClose {
		t.Fatalf("closed group segment size = %d, want %d", fiClosed.Size(), activeBeforeClose)
	}

	reopened, err := OpenGroupWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
	if err != nil {
		t.Fatalf("reopen GroupWALStore: %v", err)
	}
	st, err := reopened.ForGroup("chunk#1").Load()
	if err != nil {
		_ = reopened.Close()
		t.Fatalf("Load reopened group: %v", err)
	}
	if uint64(len(st.Entries)) != idx || st.HardState.GetCommit() != idx {
		_ = reopened.Close()
		t.Fatalf("reopened group entries=%d commit=%d, want %d", len(st.Entries), st.HardState.GetCommit(), idx)
	}
	idx++
	if err := reopened.ForGroup("chunk#1").Save(
		makePreallocTestHS(1, 1, idx),
		nil,
		[]*raftpb.Entry{makePreallocTestEntry(1, idx, []byte("group-after-reopen"))},
	); err != nil {
		_ = reopened.Close()
		t.Fatalf("Save after group reopen: %v", err)
	}
	reopened.mu.Lock()
	finalActiveSize := reopened.activeSize
	reopened.mu.Unlock()
	if err := reopened.Close(); err != nil {
		t.Fatalf("Close reopened group store: %v", err)
	}
	fiFinal, err := os.Stat(segPath)
	if err != nil {
		t.Fatalf("Stat final group segment: %v", err)
	}
	if fiFinal.Size() != finalActiveSize {
		t.Fatalf("final closed group segment size = %d, want %d", fiFinal.Size(), finalActiveSize)
	}
}

func TestWALStore_RWFDSyncProbeFallbackAndCursorSafety(t *testing.T) {
	t.Run("probe_unsupported_fallback_disk_and_group", func(t *testing.T) {
		origProbe := probeWALPwritev2DSyncFn
		probeWALPwritev2DSyncFn = func(_ *dst.World, _ dst.File, _ int64) (bool, error) {
			return false, nil
		}
		t.Cleanup(func() { probeWALPwritev2DSyncFn = origProbe })

		// DiskWALStore
		dir := t.TempDir()
		ds, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: 8192})
		if err != nil {
			t.Fatalf("OpenDiskWALStore: %v", err)
		}
		if runtime.GOOS == "linux" {
			ds.mu.Lock()
			if !ds.activeDSyncProbed || ds.activeUseDSync {
				ds.mu.Unlock()
				_ = ds.Close()
				t.Fatalf("disk probe fallback state: probed=%v useDSync=%v, want true/false", ds.activeDSyncProbed, ds.activeUseDSync)
			}
			ds.mu.Unlock()
		}
		if err := ds.Save(makePreallocTestHS(1, 1, 1), nil, []*raftpb.Entry{makePreallocTestEntry(1, 1, []byte("fdatasync-fallback"))}); err != nil {
			_ = ds.Close()
			t.Fatalf("DiskWALStore Save: %v", err)
		}
		if err := ds.Close(); err != nil {
			t.Fatalf("DiskWALStore Close: %v", err)
		}
		ds2, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: 8192})
		if err != nil {
			t.Fatalf("reopen DiskWALStore: %v", err)
		}
		st, err := ds2.Load()
		_ = ds2.Close()
		if err != nil || len(st.Entries) != 1 || string(st.Entries[0].GetData()) != "fdatasync-fallback" {
			t.Fatalf("DiskWALStore fallback recovery failed: err=%v st=%+v", err, st)
		}

		// GroupWALStore
		gdir := t.TempDir()
		gs, err := OpenGroupWALStore(gdir, DiskWALOptions{MaxSegmentBytes: 8192})
		if err != nil {
			t.Fatalf("OpenGroupWALStore: %v", err)
		}
		if runtime.GOOS == "linux" {
			gs.mu.Lock()
			if !gs.activeDSyncProbed || gs.activeUseDSync {
				gs.mu.Unlock()
				_ = gs.Close()
				t.Fatalf("group probe fallback state: probed=%v useDSync=%v, want true/false", gs.activeDSyncProbed, gs.activeUseDSync)
			}
			gs.mu.Unlock()
		}
		if err := gs.ForGroup("fb#1").Save(makePreallocTestHS(1, 1, 1), nil, []*raftpb.Entry{makePreallocTestEntry(1, 1, []byte("group-fdatasync-fallback"))}); err != nil {
			_ = gs.Close()
			t.Fatalf("GroupWALStore Save: %v", err)
		}
		if err := gs.Close(); err != nil {
			t.Fatalf("GroupWALStore Close: %v", err)
		}
		gs2, err := OpenGroupWALStore(gdir, DiskWALOptions{MaxSegmentBytes: 8192})
		if err != nil {
			t.Fatalf("reopen GroupWALStore: %v", err)
		}
		gst, err := gs2.ForGroup("fb#1").Load()
		_ = gs2.Close()
		if err != nil || len(gst.Entries) != 1 || string(gst.Entries[0].GetData()) != "group-fdatasync-fallback" {
			t.Fatalf("GroupWALStore fallback recovery failed: err=%v st=%+v", err, gst)
		}
	})

	t.Run("probe_hard_io_error_propagates", func(t *testing.T) {
		if runtime.GOOS != "linux" {
			t.Skip("Linux-only zero-fill probe path")
		}
		injected := errors.New("injected probe EIO")
		origProbe := probeWALPwritev2DSyncFn
		probeWALPwritev2DSyncFn = func(_ *dst.World, _ dst.File, _ int64) (bool, error) {
			return false, injected
		}
		t.Cleanup(func() { probeWALPwritev2DSyncFn = origProbe })

		dir := t.TempDir()
		if _, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: 8192}); !errors.Is(err, injected) {
			t.Fatalf("expected OpenDiskWALStore probe error %v, got %v", injected, err)
		}
		// Failed segment creation must have cleaned up wal-0000000000000001.seg.
		if _, err := os.Stat(filepath.Join(dir, segmentFilename(1))); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected failed segment to be removed, stat err=%v", err)
		}
	})

	t.Run("probe_errno_classification", func(t *testing.T) {
		if runtime.GOOS != "linux" {
			t.Skip("Linux-only pwritev2(RWF_DSYNC) errno classification")
		}
		f, err := os.CreateTemp(t.TempDir(), "probe-errno-*")
		if err != nil {
			t.Fatalf("CreateTemp: %v", err)
		}
		defer func() { _ = f.Close() }()

		orig := probePwritev2DSyncFn
		t.Cleanup(func() { probePwritev2DSyncFn = orig })

		for _, unsupportedErr := range []error{syscall.EOPNOTSUPP, syscall.EINVAL, syscall.ENOSYS, syscall.EPERM} {
			probePwritev2DSyncFn = func(_ int, _ []byte, _ int64) error {
				return unsupportedErr
			}
			supported, err := probeWALPwritev2DSync(dst.Or(nil), f, 0)
			if err != nil || supported {
				t.Fatalf("probeWALPwritev2DSync(%v) = (%v, %v), want (false, nil)", unsupportedErr, supported, err)
			}
		}

		probePwritev2DSyncFn = func(_ int, _ []byte, _ int64) error {
			return syscall.EIO
		}
		supported, err := probeWALPwritev2DSync(dst.Or(nil), f, 0)
		if !errors.Is(err, syscall.EIO) || supported {
			t.Fatalf("probeWALPwritev2DSync(EIO) = (%v, %v), want (false, EIO)", supported, err)
		}
	})

	t.Run("wrapper_after_pwritev2_seeks_explicitly", func(t *testing.T) {
		dir := t.TempDir()
		store, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: 8192})
		if err != nil {
			t.Fatalf("OpenDiskWALStore: %v", err)
		}
		if err := store.Save(makePreallocTestHS(1, 1, 1), nil, []*raftpb.Entry{makePreallocTestEntry(1, 1, []byte("frame-one"))}); err != nil {
			_ = store.Close()
			t.Fatalf("Save 1: %v", err)
		}
		// Wrap activeFile in syncCountWrapperFile (which does not implement SyscallConn).
		// On Linux, Save 1 used pwritev2/pwrite, leaving the OS file offset at 0.
		// writeAndSyncWALFrameAt must seek explicitly to activeSize before writeFull.
		store.mu.Lock()
		wrapped := &syncCountWrapperFile{File: store.activeFile}
		store.activeFile = wrapped
		store.mu.Unlock()

		if err := store.Save(makePreallocTestHS(1, 1, 2), nil, []*raftpb.Entry{makePreallocTestEntry(1, 2, []byte("frame-two"))}); err != nil {
			_ = store.Close()
			t.Fatalf("Save 2 via wrapper: %v", err)
		}
		if wrapped.syncCalls.Load() != 1 {
			_ = store.Close()
			t.Fatalf("expected 1 fallback Sync() call on wrapper, got %d", wrapped.syncCalls.Load())
		}
		if err := store.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		reopened, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: 8192})
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		defer func() { _ = reopened.Close() }()
		st, err := reopened.Load()
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		if len(st.Entries) != 2 || string(st.Entries[0].GetData()) != "frame-one" || string(st.Entries[1].GetData()) != "frame-two" {
			t.Fatalf("expected both frames intact after wrapper write, got %+v", st.Entries)
		}
	})
}

type failTruncateWrapperFile struct {
	dst.File
	truncErr error
}

func (f *failTruncateWrapperFile) Truncate(int64) error {
	return f.truncErr
}

func TestWALStore_ZeroFillSpaceExhaustedFallbackAndPoisoning(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Linux-only written-extent ENOSPC/EDQUOT fallback")
	}

	t.Run("disk_rotate_enospc_on_pwrite_and_sync_then_reset_on_next_rotate", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			onSync  bool
			errCode error
		}{
			{name: "pwrite_enospc", onSync: false, errCode: syscall.ENOSPC},
			{name: "sync_edquot", onSync: true, errCode: syscall.EDQUOT},
		} {
			t.Run(tc.name, func(t *testing.T) {
				dir := t.TempDir()
				origZero := zeroFillWALRangeFn
				origSync := syncWALPreallocFn
				var failOnce atomic.Bool
				failOnce.Store(true)
				if tc.onSync {
					syncWALPreallocFn = func(f dst.File) error {
						if failOnce.CompareAndSwap(true, false) {
							return tc.errCode
						}
						return origSync(f)
					}
				} else {
					zeroFillWALRangeFn = func(w *dst.World, f dst.File, from, to int64) (bool, error) {
						if failOnce.CompareAndSwap(true, false) {
							return false, tc.errCode
						}
						return origZero(w, f, from, to)
					}
				}
				t.Cleanup(func() {
					zeroFillWALRangeFn = origZero
					syncWALPreallocFn = origSync
				})

				store, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: 4096})
				if err != nil {
					t.Fatalf("OpenDiskWALStore should fall back cleanly on %s: %v", tc.name, err)
				}
				store.mu.Lock()
				gotPrealloc := store.activePreallocSize
				gotDisabled := store.activePreallocDisabled
				gotTruncUnsynced := store.activeTruncateUnsynced
				gotUseDSync := store.activeUseDSync
				seg1Path := store.segments[0].path
				store.mu.Unlock()
				if gotPrealloc != 0 || !gotDisabled || !gotTruncUnsynced || gotUseDSync {
					_ = store.Close()
					t.Fatalf("unexpected fallback state: prealloc=%d disabled=%v truncUnsynced=%v useDSync=%v",
						gotPrealloc, gotDisabled, gotTruncUnsynced, gotUseDSync)
				}

				fi, err := os.Stat(seg1Path)
				if err != nil || fi.Size() != 0 {
					_ = store.Close()
					t.Fatalf("expected rolled-back segment size 0, got size=%v err=%v", fi, err)
				}

				// Save must succeed via unreserved write + full f.Sync() and clear activeTruncateUnsynced.
				if err := store.Save(makePreallocTestHS(1, 1, 1), nil, []*raftpb.Entry{makePreallocTestEntry(1, 1, []byte("after-enospc"))}); err != nil {
					_ = store.Close()
					t.Fatalf("Save after ENOSPC fallback: %v", err)
				}
				store.mu.Lock()
				if store.activeTruncateUnsynced {
					store.mu.Unlock()
					_ = store.Close()
					t.Fatalf("expected activeTruncateUnsynced=false after full-sync Save")
				}
				// Rotating to a new segment must reset activePreallocDisabled and re-enable written-extent prealloc.
				err = store.rotateLocked()
				seg2Prealloc := store.activePreallocSize
				seg2Disabled := store.activePreallocDisabled
				store.mu.Unlock()
				if err != nil {
					_ = store.Close()
					t.Fatalf("rotateLocked: %v", err)
				}
				if seg2Disabled || seg2Prealloc != 4096 {
					_ = store.Close()
					t.Fatalf("new rotated segment did not reset prealloc state: disabled=%v prealloc=%d", seg2Disabled, seg2Prealloc)
				}
				if err := store.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}

				reopened, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: 4096})
				if err != nil {
					t.Fatalf("reopen: %v", err)
				}
				st, err := reopened.Load()
				_ = reopened.Close()
				if err != nil || len(st.Entries) != 1 || string(st.Entries[0].GetData()) != "after-enospc" {
					t.Fatalf("recovery after ENOSPC fallback failed: err=%v st=%+v", err, st)
				}
			})
		}
	})

	t.Run("mid_segment_extension_enospc_disk_and_group", func(t *testing.T) {
		const maxSegBytes = int64(2 << 20)
		payload := bytes.Repeat([]byte("e"), 64<<10)

		// DiskWALStore mid-segment delalloc ENOSPC on extension f.Sync().
		dir := t.TempDir()
		ds, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("OpenDiskWALStore: %v", err)
		}
		// 3 * ~64 KiB ~= 192 KiB (< 256 KiB initial chunk).
		for i := uint64(1); i <= 3; i++ {
			if err := ds.Save(makePreallocTestHS(1, 1, i), nil, []*raftpb.Entry{makePreallocTestEntry(1, i, payload)}); err != nil {
				_ = ds.Close()
				t.Fatalf("Save %d: %v", i, err)
			}
		}
		ds.mu.Lock()
		preBefore := ds.activePreallocSize
		ds.mu.Unlock()
		if preBefore != initialWALZeroFillBytes {
			_ = ds.Close()
			t.Fatalf("expected activePreallocSize=%d before boundary crossing, got %d", initialWALZeroFillBytes, preBefore)
		}
		origSync := syncWALPreallocFn
		t.Cleanup(func() { syncWALPreallocFn = origSync })
		func() {
			syncWALPreallocFn = func(_ dst.File) error { return syscall.ENOSPC }
			defer func() { syncWALPreallocFn = origSync }()
			// Save 4 crosses 256 KiB -> extension f.Sync() returns ENOSPC -> rolls back & falls back cleanly.
			err = ds.Save(makePreallocTestHS(1, 1, 4), nil, []*raftpb.Entry{makePreallocTestEntry(1, 4, payload)})
		}()
		if err != nil {
			_ = ds.Close()
			t.Fatalf("Save 4 should survive extension ENOSPC: %v", err)
		}
		ds.mu.Lock()
		gotPrealloc := ds.activePreallocSize
		gotDisabled := ds.activePreallocDisabled
		gotUseDSync := ds.activeUseDSync
		ds.mu.Unlock()
		if gotPrealloc != 0 || !gotDisabled || gotUseDSync {
			_ = ds.Close()
			t.Fatalf("unexpected DiskWALStore post-ENOSPC state: prealloc=%d disabled=%v useDSync=%v",
				gotPrealloc, gotDisabled, gotUseDSync)
		}
		if err := ds.Close(); err != nil {
			t.Fatalf("DiskWALStore Close: %v", err)
		}
		ds2, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("reopen DiskWALStore: %v", err)
		}
		st, err := ds2.Load()
		_ = ds2.Close()
		if err != nil || len(st.Entries) != 4 {
			t.Fatalf("DiskWALStore recovery after mid-segment ENOSPC failed: err=%v entries=%d", err, len(st.Entries))
		}

		// GroupWALStore mid-segment delalloc EDQUOT on extension f.Sync().
		gdir := t.TempDir()
		gs, err := OpenGroupWALStore(gdir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("OpenGroupWALStore: %v", err)
		}
		gh := gs.ForGroup("enospc#1")
		for i := uint64(1); i <= 3; i++ {
			if err := gh.Save(makePreallocTestHS(1, 1, i), nil, []*raftpb.Entry{makePreallocTestEntry(1, i, payload)}); err != nil {
				_ = gs.Close()
				t.Fatalf("group Save %d: %v", i, err)
			}
		}
		gs.mu.Lock()
		gPreBefore := gs.activePreallocSize
		gs.mu.Unlock()
		if gPreBefore != initialWALZeroFillBytes {
			_ = gs.Close()
			t.Fatalf("expected group activePreallocSize=%d before boundary crossing, got %d", initialWALZeroFillBytes, gPreBefore)
		}
		func() {
			syncWALPreallocFn = func(_ dst.File) error { return syscall.EDQUOT }
			defer func() { syncWALPreallocFn = origSync }()
			err = gh.Save(makePreallocTestHS(1, 1, 4), nil, []*raftpb.Entry{makePreallocTestEntry(1, 4, payload)})
		}()
		if err != nil {
			_ = gs.Close()
			t.Fatalf("group Save 4 should survive extension EDQUOT: %v", err)
		}
		gs.mu.Lock()
		gPrealloc := gs.activePreallocSize
		gDisabled := gs.activePreallocDisabled
		gUseDSync := gs.activeUseDSync
		gs.mu.Unlock()
		if gPrealloc != 0 || !gDisabled || gUseDSync {
			_ = gs.Close()
			t.Fatalf("unexpected GroupWALStore post-EDQUOT state: prealloc=%d disabled=%v useDSync=%v",
				gPrealloc, gDisabled, gUseDSync)
		}
		if err := gs.Close(); err != nil {
			t.Fatalf("GroupWALStore Close: %v", err)
		}
		gs2, err := OpenGroupWALStore(gdir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("reopen GroupWALStore: %v", err)
		}
		gst, err := gs2.ForGroup("enospc#1").Load()
		_ = gs2.Close()
		if err != nil || len(gst.Entries) != 4 {
			t.Fatalf("GroupWALStore recovery after mid-segment EDQUOT failed: err=%v entries=%d", err, len(gst.Entries))
		}
	})

	t.Run("ensurePrealloc_truncate_failure_poisons_store", func(t *testing.T) {
		dir := t.TempDir()
		store, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: 2 << 20})
		if err != nil {
			t.Fatalf("OpenDiskWALStore: %v", err)
		}
		defer func() { _ = store.Close() }()

		origZero := zeroFillWALRangeFn
		zeroFillWALRangeFn = func(_ *dst.World, _ dst.File, _, _ int64) (bool, error) {
			return false, syscall.ENOSPC
		}
		t.Cleanup(func() { zeroFillWALRangeFn = origZero })

		store.mu.Lock()
		origFile := store.activeFile
		store.activeFile = &failTruncateWrapperFile{File: origFile, truncErr: errors.New("injected truncate failure")}
		err = store.ensurePreallocLocked(initialWALZeroFillBytes + 1024)
		poisoned := store.poisoned
		store.activeFile = origFile
		store.mu.Unlock()

		if err == nil || poisoned == nil {
			t.Fatalf("expected ensurePreallocLocked to poison store on truncate failure: err=%v poisoned=%v", err, poisoned)
		}
	})
}

func legacyEncodeBatchPayload(t *testing.T, hs *raftpb.HardState, hasNewHS bool, snap *raftpb.Snapshot, hasSnap bool, entries []*raftpb.Entry) []byte {
	t.Helper()
	var snapRaw, hsRaw []byte
	var err error
	if hasSnap {
		snapRaw, err = proto.Marshal(snap)
		if err != nil {
			t.Fatalf("marshal snap: %v", err)
		}
	}
	if hasNewHS {
		hsRaw, err = proto.Marshal(hs)
		if err != nil {
			t.Fatalf("marshal hs: %v", err)
		}
	}
	entryRaws := make([][]byte, len(entries))
	total := 4 + len(snapRaw) + 4 + len(hsRaw) + 4
	for i, e := range entries {
		raw, err := proto.Marshal(e)
		if err != nil {
			t.Fatalf("marshal entry %d: %v", i, err)
		}
		entryRaws[i] = raw
		total += 4 + len(raw)
	}
	buf := make([]byte, total)
	pos := 0
	binary.BigEndian.PutUint32(buf[pos:pos+4], uint32(len(snapRaw)))
	pos += 4
	pos += copy(buf[pos:], snapRaw)
	binary.BigEndian.PutUint32(buf[pos:pos+4], uint32(len(hsRaw)))
	pos += 4
	pos += copy(buf[pos:], hsRaw)
	binary.BigEndian.PutUint32(buf[pos:pos+4], uint32(len(entryRaws)))
	pos += 4
	for _, raw := range entryRaws {
		binary.BigEndian.PutUint32(buf[pos:pos+4], uint32(len(raw)))
		pos += 4
		pos += copy(buf[pos:], raw)
	}
	return buf
}

func TestEncodeBatchWALFrame_ByteIdenticalParity(t *testing.T) {
	makeSnap := func(idx, term uint64, data []byte) *raftpb.Snapshot {
		return &raftpb.Snapshot{
			Data: data,
			Metadata: &raftpb.SnapshotMetadata{
				Index: proto.Uint64(idx),
				Term:  proto.Uint64(term),
			},
		}
	}

	manyEntries := make([]*raftpb.Entry, 80) // > 64 stack entryLensStack
	for i := range manyEntries {
		manyEntries[i] = makePreallocTestEntry(2, uint64(i+1), []byte(fmt.Sprintf("entry-%03d", i+1)))
	}

	cases := []struct {
		name     string
		hs       *raftpb.HardState
		hasNewHS bool
		snap     *raftpb.Snapshot
		hasSnap  bool
		entries  []*raftpb.Entry
		wantMax  uint64
	}{
		{
			name:     "hardstate_only",
			hs:       makePreallocTestHS(3, 2, 10),
			hasNewHS: true,
		},
		{
			name:     "snapshot_and_hardstate",
			hs:       makePreallocTestHS(4, 1, 50),
			hasNewHS: true,
			snap:     makeSnap(50, 4, []byte("snapshot-bytes")),
			hasSnap:  true,
		},
		{
			name:    "entries_only",
			entries: []*raftpb.Entry{makePreallocTestEntry(1, 7, []byte("solo-entry"))},
			wantMax: 7,
		},
		{
			name:     "full_batch_with_snap_hs_and_entries",
			hs:       makePreallocTestHS(5, 3, 103),
			hasNewHS: true,
			snap:     makeSnap(100, 5, bytes.Repeat([]byte("S"), 512)),
			hasSnap:  true,
			entries: []*raftpb.Entry{
				makePreallocTestEntry(5, 101, []byte("a")),
				makePreallocTestEntry(5, 102, bytes.Repeat([]byte("b"), 4096)),
				makePreallocTestEntry(5, 103, nil),
			},
			wantMax: 103,
		},
		{
			name:     "large_entry_count_exceeds_stack_lens",
			hs:       makePreallocTestHS(2, 1, 80),
			hasNewHS: true,
			entries:  manyEntries,
			wantMax:  80,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			legacyPayload := legacyEncodeBatchPayload(t, tc.hs, tc.hasNewHS, tc.snap, tc.hasSnap, tc.entries)

			// 1. DiskWALStore frame parity
			wantDisk, err := encodeWALFrame(walFrameKindBatch, legacyPayload)
			if err != nil {
				t.Fatalf("legacy encodeWALFrame: %v", err)
			}
			gotDisk, hsRaw, snapRaw, maxIdx, err := encodeBatchWALFrame(tc.hs, tc.hasNewHS, tc.snap, tc.hasSnap, tc.entries)
			if err != nil {
				t.Fatalf("encodeBatchWALFrame: %v", err)
			}
			if !bytes.Equal(gotDisk, wantDisk) {
				t.Fatalf("DiskWALStore frame mismatch (got %d bytes, want %d bytes)", len(gotDisk), len(wantDisk))
			}
			if maxIdx != tc.wantMax {
				t.Fatalf("batchMaxEntryIdx = %d, want %d", maxIdx, tc.wantMax)
			}
			if tc.hasNewHS {
				wantHS, _ := proto.Marshal(tc.hs)
				if !bytes.Equal(hsRaw, wantHS) {
					t.Fatalf("hsRaw mismatch")
				}
			} else if len(hsRaw) != 0 {
				t.Fatalf("unexpected non-empty hsRaw")
			}
			if tc.hasSnap {
				wantSnap, _ := proto.Marshal(tc.snap)
				if !bytes.Equal(snapRaw, wantSnap) {
					t.Fatalf("snapRaw mismatch")
				}
			} else if len(snapRaw) != 0 {
				t.Fatalf("unexpected non-empty snapRaw")
			}

			// 2. GroupWALStore frame parity
			const gk = "part-42#epoch-7"
			wantGroup, err := encodeGroupWALFrame(walFrameKindBatch, gk, legacyPayload)
			if err != nil {
				t.Fatalf("legacy encodeGroupWALFrame: %v", err)
			}
			gotGroup, gHSRaw, gSnapRaw, gMaxIdx, err := encodeGroupBatchWALFrame(gk, tc.hs, tc.hasNewHS, tc.snap, tc.hasSnap, tc.entries)
			if err != nil {
				t.Fatalf("encodeGroupBatchWALFrame: %v", err)
			}
			if !bytes.Equal(gotGroup, wantGroup) {
				t.Fatalf("GroupWALStore frame mismatch (got %d bytes, want %d bytes)", len(gotGroup), len(wantGroup))
			}
			if gMaxIdx != tc.wantMax {
				t.Fatalf("group batchMaxEntryIdx = %d, want %d", gMaxIdx, tc.wantMax)
			}
			if !bytes.Equal(gHSRaw, hsRaw) || !bytes.Equal(gSnapRaw, snapRaw) {
				t.Fatalf("group hsRaw/snapRaw mismatch vs disk")
			}
		})
	}

	// Empty groupKey must fail with virtuallog.ErrInvalidConfig.
	if _, _, _, _, err := encodeGroupBatchWALFrame("", makePreallocTestHS(1, 1, 1), true, nil, false, nil); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for empty groupKey, got %v", err)
	}

	// Verify latestHS does not pin a large WAL frame backing array in DiskWALStore or GroupWALStore.
	largeData := bytes.Repeat([]byte("x"), 32<<10)
	dir := t.TempDir()
	ds, err := OpenDiskWALStore(dir, DiskWALOptions{})
	if err != nil {
		t.Fatalf("OpenDiskWALStore: %v", err)
	}
	if err := ds.Save(makePreallocTestHS(1, 1, 1), nil, []*raftpb.Entry{makePreallocTestEntry(1, 1, largeData)}); err != nil {
		_ = ds.Close()
		t.Fatalf("DiskWALStore Save: %v", err)
	}
	ds.mu.Lock()
	hsCap := cap(ds.latestHS)
	ds.mu.Unlock()
	_ = ds.Close()
	if hsCap >= 1024 {
		t.Fatalf("DiskWALStore latestHS pinned large frame backing array: cap=%d", hsCap)
	}

	gdir := t.TempDir()
	gs, err := OpenGroupWALStore(gdir, DiskWALOptions{})
	if err != nil {
		t.Fatalf("OpenGroupWALStore: %v", err)
	}
	if err := gs.ForGroup("pin#1").Save(makePreallocTestHS(1, 1, 1), nil, []*raftpb.Entry{makePreallocTestEntry(1, 1, largeData)}); err != nil {
		_ = gs.Close()
		t.Fatalf("GroupWALStore Save: %v", err)
	}
	gs.mu.Lock()
	gHSCap := cap(gs.groups["pin#1"].latestHS)
	gs.mu.Unlock()
	_ = gs.Close()
	if gHSCap >= 1024 {
		t.Fatalf("GroupWALStore latestHS pinned large frame backing array: cap=%d", gHSCap)
	}
}

func TestWALStore_UnsyncedCommitOnlyForcesFullFdatasyncBeforeRWFDSync(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Linux-only pwritev2(RWF_DSYNC) vs fdatasync flush barrier test")
	}

	const maxSegBytes = int64(64 << 10)

	t.Run("disk_wal", func(t *testing.T) {
		var dsyncCalls, fdatasyncCalls atomic.Int64
		origObs := onLinuxWALSyncMode
		onLinuxWALSyncMode = func(usedDSync bool) {
			if usedDSync {
				dsyncCalls.Add(1)
			} else {
				fdatasyncCalls.Add(1)
			}
		}
		t.Cleanup(func() { onLinuxWALSyncMode = origObs })

		dir := t.TempDir()
		store, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("OpenDiskWALStore: %v", err)
		}
		store.mu.Lock()
		supportsDSync := store.activeUseDSync
		store.mu.Unlock()
		if !supportsDSync {
			_ = store.Close()
			t.Skip("filesystem does not support pwritev2(RWF_DSYNC)")
		}

		// Save 1: synced write on clean segment -> uses RWF_DSYNC fast path.
		if err := store.Save(
			makePreallocTestHS(1, 1, 1),
			nil,
			[]*raftpb.Entry{makePreallocTestEntry(1, 1, []byte("e1"))},
		); err != nil {
			_ = store.Close()
			t.Fatalf("Save 1: %v", err)
		}
		if dsyncCalls.Load() != 1 || fdatasyncCalls.Load() != 0 {
			_ = store.Close()
			t.Fatalf("after Save 1: dsync=%d fdatasync=%d, want 1/0", dsyncCalls.Load(), fdatasyncCalls.Load())
		}

		// Save 2: commit-only HardState update (no entries, same Term/Vote) -> unsynced write.
		if err := store.Save(makePreallocTestHS(1, 1, 2), nil, nil); err != nil {
			_ = store.Close()
			t.Fatalf("Save 2 (commit-only): %v", err)
		}
		store.mu.Lock()
		unsyncedAfterCommitOnly := store.unsynced
		store.mu.Unlock()
		if !unsyncedAfterCommitOnly {
			_ = store.Close()
			t.Fatalf("expected store.unsynced=true after commit-only Save")
		}
		if dsyncCalls.Load() != 1 || fdatasyncCalls.Load() != 0 {
			_ = store.Close()
			t.Fatalf("commit-only Save unexpectedly synced: dsync=%d fdatasync=%d", dsyncCalls.Load(), fdatasyncCalls.Load())
		}

		// Save 3: synced write while prior commit-only frame is unsynced -> MUST bypass
		// RWF_DSYNC and execute full-file fdatasync so [0, offset) is durably flushed.
		if err := store.Save(
			makePreallocTestHS(1, 1, 2),
			nil,
			[]*raftpb.Entry{makePreallocTestEntry(1, 2, []byte("e2"))},
		); err != nil {
			_ = store.Close()
			t.Fatalf("Save 3: %v", err)
		}
		store.mu.Lock()
		unsyncedAfterFlush := store.unsynced
		store.mu.Unlock()
		if unsyncedAfterFlush {
			_ = store.Close()
			t.Fatalf("expected store.unsynced=false after Save 3")
		}
		if dsyncCalls.Load() != 1 || fdatasyncCalls.Load() != 1 {
			_ = store.Close()
			t.Fatalf("Save 3 must bypass RWF_DSYNC and run fdatasync: dsync=%d fdatasync=%d, want 1/1", dsyncCalls.Load(), fdatasyncCalls.Load())
		}

		// Save 4: next synced write on now-clean segment -> resumes RWF_DSYNC fast path.
		if err := store.Save(
			makePreallocTestHS(1, 1, 3),
			nil,
			[]*raftpb.Entry{makePreallocTestEntry(1, 3, []byte("e3"))},
		); err != nil {
			_ = store.Close()
			t.Fatalf("Save 4: %v", err)
		}
		if dsyncCalls.Load() != 2 || fdatasyncCalls.Load() != 1 {
			_ = store.Close()
			t.Fatalf("Save 4 must resume RWF_DSYNC: dsync=%d fdatasync=%d, want 2/1", dsyncCalls.Load(), fdatasyncCalls.Load())
		}

		if err := store.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		reopened, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		st, err := reopened.Load()
		_ = reopened.Close()
		if err != nil || len(st.Entries) != 3 || st.HardState.GetCommit() != 3 {
			t.Fatalf("reopen state mismatch: err=%v entries=%d commit=%d", err, len(st.Entries), st.HardState.GetCommit())
		}
	})

	t.Run("group_wal", func(t *testing.T) {
		var dsyncCalls, fdatasyncCalls atomic.Int64
		origObs := onLinuxWALSyncMode
		onLinuxWALSyncMode = func(usedDSync bool) {
			if usedDSync {
				dsyncCalls.Add(1)
			} else {
				fdatasyncCalls.Add(1)
			}
		}
		t.Cleanup(func() { onLinuxWALSyncMode = origObs })

		dir := t.TempDir()
		store, err := OpenGroupWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("OpenGroupWALStore: %v", err)
		}
		store.mu.Lock()
		supportsDSync := store.activeUseDSync
		store.mu.Unlock()
		if !supportsDSync {
			_ = store.Close()
			t.Skip("filesystem does not support pwritev2(RWF_DSYNC)")
		}

		g := store.ForGroup("dsync-flush#1")

		// Save 1: synced write on clean segment -> uses RWF_DSYNC fast path.
		if err := g.Save(
			makePreallocTestHS(1, 1, 1),
			nil,
			[]*raftpb.Entry{makePreallocTestEntry(1, 1, []byte("g1"))},
		); err != nil {
			_ = store.Close()
			t.Fatalf("group Save 1: %v", err)
		}
		if dsyncCalls.Load() != 1 || fdatasyncCalls.Load() != 0 {
			_ = store.Close()
			t.Fatalf("after group Save 1: dsync=%d fdatasync=%d, want 1/0", dsyncCalls.Load(), fdatasyncCalls.Load())
		}

		// Save 2: commit-only HardState update -> unsynced write.
		if err := g.Save(makePreallocTestHS(1, 1, 2), nil, nil); err != nil {
			_ = store.Close()
			t.Fatalf("group Save 2 (commit-only): %v", err)
		}
		store.mu.Lock()
		unsyncedAfterCommitOnly := store.unsynced
		store.mu.Unlock()
		if !unsyncedAfterCommitOnly {
			_ = store.Close()
			t.Fatalf("expected group store.unsynced=true after commit-only Save")
		}
		if dsyncCalls.Load() != 1 || fdatasyncCalls.Load() != 0 {
			_ = store.Close()
			t.Fatalf("group commit-only Save unexpectedly synced: dsync=%d fdatasync=%d", dsyncCalls.Load(), fdatasyncCalls.Load())
		}

		// Save 3: synced write while unsynced == true -> MUST bypass RWF_DSYNC and run fdatasync.
		if err := g.Save(
			makePreallocTestHS(1, 1, 2),
			nil,
			[]*raftpb.Entry{makePreallocTestEntry(1, 2, []byte("g2"))},
		); err != nil {
			_ = store.Close()
			t.Fatalf("group Save 3: %v", err)
		}
		store.mu.Lock()
		unsyncedAfterFlush := store.unsynced
		store.mu.Unlock()
		if unsyncedAfterFlush {
			_ = store.Close()
			t.Fatalf("expected group store.unsynced=false after Save 3")
		}
		if dsyncCalls.Load() != 1 || fdatasyncCalls.Load() != 1 {
			_ = store.Close()
			t.Fatalf("group Save 3 must bypass RWF_DSYNC and run fdatasync: dsync=%d fdatasync=%d, want 1/1", dsyncCalls.Load(), fdatasyncCalls.Load())
		}

		// Save 4: next synced write on clean segment -> resumes RWF_DSYNC fast path.
		if err := g.Save(
			makePreallocTestHS(1, 1, 3),
			nil,
			[]*raftpb.Entry{makePreallocTestEntry(1, 3, []byte("g3"))},
		); err != nil {
			_ = store.Close()
			t.Fatalf("group Save 4: %v", err)
		}
		if dsyncCalls.Load() != 2 || fdatasyncCalls.Load() != 1 {
			_ = store.Close()
			t.Fatalf("group Save 4 must resume RWF_DSYNC: dsync=%d fdatasync=%d, want 2/1", dsyncCalls.Load(), fdatasyncCalls.Load())
		}

		if err := store.Close(); err != nil {
			t.Fatalf("Close group store: %v", err)
		}
		reopened, err := OpenGroupWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("reopen group store: %v", err)
		}
		st, err := reopened.ForGroup("dsync-flush#1").Load()
		_ = reopened.Close()
		if err != nil || len(st.Entries) != 3 || st.HardState.GetCommit() != 3 {
			t.Fatalf("reopen group state mismatch: err=%v entries=%d commit=%d", err, len(st.Entries), st.HardState.GetCommit())
		}
	})
}

func TestWALStore_PreallocSyncErrorWithUnsyncedPrefixPoisons(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Linux-only written-extent mid-segment prealloc sync test")
	}

	const maxSegBytes = int64(2 << 20)
	payload := bytes.Repeat([]byte("u"), 64<<10)

	t.Run("disk_wal", func(t *testing.T) {
		dir := t.TempDir()
		ds, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("OpenDiskWALStore: %v", err)
		}
		defer func() { _ = ds.Close() }()

		// 3 * ~64 KiB ~= 192 KiB (< 256 KiB initial chunk).
		for i := uint64(1); i <= 3; i++ {
			if err := ds.Save(makePreallocTestHS(1, 1, i), nil, []*raftpb.Entry{makePreallocTestEntry(1, i, payload)}); err != nil {
				t.Fatalf("Save %d: %v", i, err)
			}
		}
		// Append an unsynced commit-only HardState frame -> ds.unsynced == true.
		if err := ds.Save(makePreallocTestHS(1, 1, 4), nil, nil); err != nil {
			t.Fatalf("commit-only Save: %v", err)
		}
		ds.mu.Lock()
		unsyncedBefore := ds.unsynced
		preBefore := ds.activePreallocSize
		ds.mu.Unlock()
		if !unsyncedBefore || preBefore != initialWALZeroFillBytes {
			t.Fatalf("precondition mismatch: unsynced=%v prealloc=%d, want true/%d", unsyncedBefore, preBefore, initialWALZeroFillBytes)
		}

		origSync := syncWALPreallocFn
		t.Cleanup(func() { syncWALPreallocFn = origSync })
		func() {
			syncWALPreallocFn = func(_ dst.File) error { return syscall.ENOSPC }
			defer func() { syncWALPreallocFn = origSync }()
			// Save 4 crosses 256 KiB -> extension f.Sync() fails with ENOSPC while unsynced==true.
			// Must NOT swallow ENOSPC as a fallback; must return error and poison the store.
			err = ds.Save(makePreallocTestHS(1, 1, 4), nil, []*raftpb.Entry{makePreallocTestEntry(1, 4, payload)})
		}()
		if !errors.Is(err, syscall.ENOSPC) {
			t.Fatalf("expected ENOSPC error from prealloc sync with unsynced prefix, got %v", err)
		}
		ds.mu.Lock()
		poisoned := ds.poisoned
		ds.mu.Unlock()
		if poisoned == nil {
			t.Fatalf("expected DiskWALStore to be poisoned after unsynced prealloc sync failure")
		}
		if retryErr := ds.Save(makePreallocTestHS(1, 1, 5), nil, []*raftpb.Entry{makePreallocTestEntry(1, 5, []byte("retry"))}); retryErr == nil {
			t.Fatalf("expected subsequent Save on poisoned DiskWALStore to fail")
		}
	})

	t.Run("group_wal", func(t *testing.T) {
		dir := t.TempDir()
		gs, err := OpenGroupWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("OpenGroupWALStore: %v", err)
		}
		defer func() { _ = gs.Close() }()

		gh := gs.ForGroup("unsynced-poison#1")
		for i := uint64(1); i <= 3; i++ {
			if err := gh.Save(makePreallocTestHS(1, 1, i), nil, []*raftpb.Entry{makePreallocTestEntry(1, i, payload)}); err != nil {
				t.Fatalf("group Save %d: %v", i, err)
			}
		}
		if err := gh.Save(makePreallocTestHS(1, 1, 4), nil, nil); err != nil {
			t.Fatalf("group commit-only Save: %v", err)
		}
		gs.mu.Lock()
		unsyncedBefore := gs.unsynced
		preBefore := gs.activePreallocSize
		gs.mu.Unlock()
		if !unsyncedBefore || preBefore != initialWALZeroFillBytes {
			t.Fatalf("group precondition mismatch: unsynced=%v prealloc=%d, want true/%d", unsyncedBefore, preBefore, initialWALZeroFillBytes)
		}

		origSync := syncWALPreallocFn
		t.Cleanup(func() { syncWALPreallocFn = origSync })
		func() {
			syncWALPreallocFn = func(_ dst.File) error { return syscall.ENOSPC }
			defer func() { syncWALPreallocFn = origSync }()
			err = gh.Save(makePreallocTestHS(1, 1, 4), nil, []*raftpb.Entry{makePreallocTestEntry(1, 4, payload)})
		}()
		if !errors.Is(err, syscall.ENOSPC) {
			t.Fatalf("expected ENOSPC error from group prealloc sync with unsynced prefix, got %v", err)
		}
		gs.mu.Lock()
		poisoned := gs.poisoned
		gs.mu.Unlock()
		if poisoned == nil {
			t.Fatalf("expected GroupWALStore to be poisoned after unsynced prealloc sync failure")
		}
		if retryErr := gh.Save(makePreallocTestHS(1, 1, 5), nil, []*raftpb.Entry{makePreallocTestEntry(1, 5, []byte("retry"))}); retryErr == nil {
			t.Fatalf("expected subsequent Save on poisoned GroupWALStore to fail")
		}
	})
}

func TestGroupWALStore_MidSegmentGrowthDoesNotHoldMutex(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Linux-only written-extent mid-segment growth concurrency test")
	}

	const maxSegBytes = int64(2 << 20)
	payload := bytes.Repeat([]byte("m"), 64<<10)

	dir := t.TempDir()
	gs, err := OpenGroupWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
	if err != nil {
		t.Fatalf("OpenGroupWALStore: %v", err)
	}
	defer func() { _ = gs.Close() }()

	ghA := gs.ForGroup("grow-a#1")
	for i := uint64(1); i <= 3; i++ {
		if err := ghA.Save(makePreallocTestHS(1, 1, i), nil, []*raftpb.Entry{makePreallocTestEntry(1, i, payload)}); err != nil {
			t.Fatalf("Save %d: %v", i, err)
		}
	}
	// Mark unsynced via commit-only Save so we also verify successful growth
	// clears unsynced and allows the immediately following batch write to use RWF_DSYNC.
	if err := ghA.Save(makePreallocTestHS(1, 1, 4), nil, nil); err != nil {
		t.Fatalf("commit-only Save: %v", err)
	}

	inGrowth := make(chan struct{})
	releaseGrowth := make(chan struct{})
	origSync := syncWALPreallocFn
	t.Cleanup(func() { syncWALPreallocFn = origSync })
	syncWALPreallocFn = func(f dst.File) error {
		close(inGrowth)
		<-releaseGrowth
		return origSync(f)
	}

	var dsyncCalls, fdatasyncCalls atomic.Int64
	origObs := onLinuxWALSyncMode
	t.Cleanup(func() { onLinuxWALSyncMode = origObs })
	onLinuxWALSyncMode = func(usedDSync bool) {
		if usedDSync {
			dsyncCalls.Add(1)
		} else {
			fdatasyncCalls.Add(1)
		}
	}

	saveDone := make(chan error, 1)
	go func() {
		saveDone <- ghA.Save(makePreallocTestHS(1, 1, 4), nil, []*raftpb.Entry{makePreallocTestEntry(1, 4, payload)})
	}()

	select {
	case <-inGrowth:
	case <-time.After(5 * time.Second):
		close(releaseGrowth)
		<-saveDone
		t.Fatalf("timed out waiting for mid-segment growth syncWALPreallocFn")
	}

	// While growth I/O is blocked, s.mu MUST be unlocked so concurrent callers
	// can acquire s.mu (and enqueue into s.pending) without blocking on disk I/O.
	lockDone := make(chan struct{})
	go func() {
		gs.mu.Lock()
		gs.mu.Unlock()
		close(lockDone)
	}()
	select {
	case <-lockDone:
	case <-time.After(2 * time.Second):
		close(releaseGrowth)
		<-saveDone
		t.Fatalf("GroupWALStore held s.mu across mid-segment growth I/O")
	}

	close(releaseGrowth)
	if err := <-saveDone; err != nil {
		t.Fatalf("Save across growth failed: %v", err)
	}

	gs.mu.Lock()
	gotPrealloc := gs.activePreallocSize
	gotUnsynced := gs.unsynced
	supportsDSync := gs.activeUseDSync
	gs.mu.Unlock()
	if gotPrealloc != 1<<20 || gotUnsynced {
		t.Fatalf("post-growth state mismatch: prealloc=%d unsynced=%v, want %d/false", gotPrealloc, gotUnsynced, 1<<20)
	}
	if supportsDSync && (dsyncCalls.Load() != 1 || fdatasyncCalls.Load() != 0) {
		t.Fatalf("post-growth batch write should reuse RWF_DSYNC after growth f.Sync cleared unsynced: dsync=%d fdatasync=%d", dsyncCalls.Load(), fdatasyncCalls.Load())
	}
}

// buildExactSizeEntryPayload returns a byte slice payload whose encoded WAL
// batch frame (with the given HardState, entry index, and optional groupKey)
// has exact total byte length wantFrameBytes.
func buildExactSizeEntryPayload(t *testing.T, groupKey string, hs *raftpb.HardState, idx uint64, wantFrameBytes int64) []byte {
	t.Helper()
	encodeLen := func(dataLen int) int64 {
		e := makePreallocTestEntry(1, idx, bytes.Repeat([]byte("z"), dataLen))
		var frame []byte
		var err error
		if groupKey == "" {
			frame, _, _, _, err = encodeBatchWALFrame(hs, true, nil, false, []*raftpb.Entry{e})
		} else {
			frame, _, _, _, err = encodeGroupBatchWALFrame(groupKey, hs, true, nil, false, []*raftpb.Entry{e})
		}
		if err != nil {
			t.Fatalf("encode frame (dataLen=%d): %v", dataLen, err)
		}
		return int64(len(frame))
	}
	baseLen := encodeLen(0)
	if wantFrameBytes < baseLen {
		t.Fatalf("wantFrameBytes %d < minimum frame size %d", wantFrameBytes, baseLen)
	}
	guess := int(wantFrameBytes - baseLen)
	for attempt := 0; attempt < 8; attempt++ {
		got := encodeLen(guess)
		if got == wantFrameBytes {
			return bytes.Repeat([]byte("z"), guess)
		}
		guess += int(wantFrameBytes - got)
		if guess < 0 {
			t.Fatalf("cannot construct exact frame of %d bytes", wantFrameBytes)
		}
	}
	t.Fatalf("failed to converge on exact frame size %d (last got=%d)", wantFrameBytes, encodeLen(guess))
	return nil
}

func TestWALStore_ExactBoundaryZeroGuardTornTailRecovery(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Linux-only written-extent zero-guard boundary test")
	}

	cases := []struct {
		name            string
		maxSegBytes     int64
		boundaryTarget  int64
		wantMinPrealloc int64
	}{
		{
			name:            "exact_256KiB_chunk_boundary",
			maxSegBytes:     2 << 20,
			boundaryTarget:  initialWALZeroFillBytes,
			wantMinPrealloc: 1 << 20,
		},
		{
			name:            "exact_maxSegmentBytes_boundary",
			maxSegBytes:     4096,
			boundaryTarget:  4096,
			wantMinPrealloc: 4096 + walZeroGuardBytes,
		},
	}

	for _, tc := range cases {
		t.Run("disk_"+tc.name, func(t *testing.T) {
			dir := t.TempDir()
			ds, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: tc.maxSegBytes})
			if err != nil {
				t.Fatalf("OpenDiskWALStore: %v", err)
			}
			if err := ds.Save(makePreallocTestHS(1, 1, 1), nil, []*raftpb.Entry{makePreallocTestEntry(1, 1, []byte("seed-1"))}); err != nil {
				_ = ds.Close()
				t.Fatalf("Save 1: %v", err)
			}
			ds.mu.Lock()
			frame1End := ds.activeSize
			segPath := ds.segments[0].path
			ds.mu.Unlock()

			hs2 := makePreallocTestHS(1, 1, 2)
			payload2 := buildExactSizeEntryPayload(t, "", hs2, 2, tc.boundaryTarget-frame1End)
			if err := ds.Save(hs2, nil, []*raftpb.Entry{makePreallocTestEntry(1, 2, payload2)}); err != nil {
				_ = ds.Close()
				t.Fatalf("Save 2 (exact boundary): %v", err)
			}

			ds.mu.Lock()
			gotActive := ds.activeSize
			gotPrealloc := ds.activePreallocSize
			activeF := ds.activeFile
			lockF := ds.lockFile
			ds.activeFile = nil
			ds.lockFile = nil
			ds.closed = true
			ds.mu.Unlock()
			_ = activeF.Close()
			_ = unlockWALDir(lockF)

			if gotActive != tc.boundaryTarget {
				t.Fatalf("activeSize = %d, want exact boundary %d", gotActive, tc.boundaryTarget)
			}
			if gotPrealloc < tc.wantMinPrealloc {
				t.Fatalf("activePreallocSize = %d, want >= %d (must leave non-empty zero guard)", gotPrealloc, tc.wantMinPrealloc)
			}

			// Simulate a torn write of frame 2: intact header + partial body, zeroed remainder + trailer.
			raw, err := os.ReadFile(segPath)
			if err != nil {
				t.Fatalf("ReadFile: %v", err)
			}
			if int64(len(raw)) <= tc.boundaryTarget {
				t.Fatalf("segment file size = %d, want > boundary %d for zero guard", len(raw), tc.boundaryTarget)
			}
			clearStart := frame1End + walFrameHeaderBytes + 16
			clear(raw[clearStart:tc.boundaryTarget])
			if err := os.WriteFile(segPath, raw, 0o644); err != nil {
				t.Fatalf("WriteFile torn frame: %v", err)
			}

			reopened, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: tc.maxSegBytes})
			if err != nil {
				t.Fatalf("reopen after torn exact-boundary frame failed: %v", err)
			}
			st, err := reopened.Load()
			if err != nil {
				_ = reopened.Close()
				t.Fatalf("Load: %v", err)
			}
			if len(st.Entries) != 1 || string(st.Entries[0].GetData()) != "seed-1" {
				_ = reopened.Close()
				t.Fatalf("unexpected recovered state: entries=%d", len(st.Entries))
			}
			if err := reopened.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			fi, err := os.Stat(segPath)
			if err != nil || fi.Size() != frame1End {
				t.Fatalf("recovered segment size = %v (err=%v), want %d", fi, err, frame1End)
			}
		})

		t.Run("group_"+tc.name, func(t *testing.T) {
			const gk = "exact-bound#1"
			dir := t.TempDir()
			gs, err := OpenGroupWALStore(dir, DiskWALOptions{MaxSegmentBytes: tc.maxSegBytes})
			if err != nil {
				t.Fatalf("OpenGroupWALStore: %v", err)
			}
			gh := gs.ForGroup(gk)
			if err := gh.Save(makePreallocTestHS(1, 1, 1), nil, []*raftpb.Entry{makePreallocTestEntry(1, 1, []byte("gseed-1"))}); err != nil {
				_ = gs.Close()
				t.Fatalf("group Save 1: %v", err)
			}
			gs.mu.Lock()
			frame1End := gs.activeSize
			segPath := gs.segments[0].path
			gs.mu.Unlock()

			hs2 := makePreallocTestHS(1, 1, 2)
			payload2 := buildExactSizeEntryPayload(t, gk, hs2, 2, tc.boundaryTarget-frame1End)
			if err := gh.Save(hs2, nil, []*raftpb.Entry{makePreallocTestEntry(1, 2, payload2)}); err != nil {
				_ = gs.Close()
				t.Fatalf("group Save 2 (exact boundary): %v", err)
			}

			gs.mu.Lock()
			gotActive := gs.activeSize
			gotPrealloc := gs.activePreallocSize
			activeF := gs.activeFile
			lockF := gs.lockFile
			gs.activeFile = nil
			gs.lockFile = nil
			gs.closed = true
			gs.mu.Unlock()
			_ = activeF.Close()
			_ = unlockWALDir(lockF)

			if gotActive != tc.boundaryTarget {
				t.Fatalf("group activeSize = %d, want exact boundary %d", gotActive, tc.boundaryTarget)
			}
			if gotPrealloc < tc.wantMinPrealloc {
				t.Fatalf("group activePreallocSize = %d, want >= %d", gotPrealloc, tc.wantMinPrealloc)
			}

			raw, err := os.ReadFile(segPath)
			if err != nil {
				t.Fatalf("ReadFile: %v", err)
			}
			if int64(len(raw)) <= tc.boundaryTarget {
				t.Fatalf("group segment file size = %d, want > boundary %d", len(raw), tc.boundaryTarget)
			}
			clearStart := frame1End + walFrameHeaderBytes + 16
			clear(raw[clearStart:tc.boundaryTarget])
			if err := os.WriteFile(segPath, raw, 0o644); err != nil {
				t.Fatalf("WriteFile torn group frame: %v", err)
			}

			reopened, err := OpenGroupWALStore(dir, DiskWALOptions{MaxSegmentBytes: tc.maxSegBytes})
			if err != nil {
				t.Fatalf("reopen group after torn exact-boundary frame failed: %v", err)
			}
			st, err := reopened.ForGroup(gk).Load()
			if err != nil {
				_ = reopened.Close()
				t.Fatalf("group Load: %v", err)
			}
			if len(st.Entries) != 1 || string(st.Entries[0].GetData()) != "gseed-1" {
				_ = reopened.Close()
				t.Fatalf("unexpected recovered group state: entries=%d", len(st.Entries))
			}
			if err := reopened.Close(); err != nil {
				t.Fatalf("group Close: %v", err)
			}
			fi, err := os.Stat(segPath)
			if err != nil || fi.Size() != frame1End {
				t.Fatalf("recovered group segment size = %v (err=%v), want %d", fi, err, frame1End)
			}
		})
	}
}

func TestWALStore_CommitOnlyBoundaryCrossingSkipsPreallocSync(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Linux-only written-extent commit-only boundary test")
	}

	const maxSegBytes = int64(2 << 20)

	t.Run("disk_wal_defer_flush_on_nil_hs_save_and_close_and_crash", func(t *testing.T) {
		// Case 1: commit-only crossing 256 KiB skips prealloc sync, preserves
		// zero guard on disk, serves consistent live Load(), and flushes on a
		// subsequent synced Save(nil, nil, entry2) with hs == nil.
		dir := t.TempDir()
		ds, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("OpenDiskWALStore: %v", err)
		}

		hs1 := makePreallocTestHS(1, 1, 1)
		payload1 := buildExactSizeEntryPayload(t, "", hs1, 1, initialWALZeroFillBytes-10)
		if err := ds.Save(hs1, nil, []*raftpb.Entry{makePreallocTestEntry(1, 1, payload1)}); err != nil {
			_ = ds.Close()
			t.Fatalf("Save 1: %v", err)
		}
		ds.mu.Lock()
		preBefore := ds.activePreallocSize
		sizeBefore := ds.activeSize
		segPath := ds.segments[0].path
		ds.mu.Unlock()
		if preBefore != initialWALZeroFillBytes || sizeBefore != initialWALZeroFillBytes-10 {
			_ = ds.Close()
			t.Fatalf("setup mismatch: prealloc=%d size=%d", preBefore, sizeBefore)
		}

		var preallocSyncCalls atomic.Int64
		origSync := syncWALPreallocFn
		t.Cleanup(func() { syncWALPreallocFn = origSync })
		syncWALPreallocFn = func(f dst.File) error {
			preallocSyncCalls.Add(1)
			return origSync(f)
		}

		if err := ds.Save(makePreallocTestHS(1, 1, 2), nil, nil); err != nil {
			_ = ds.Close()
			t.Fatalf("commit-only Save crossing 256 KiB: %v", err)
		}
		if got := preallocSyncCalls.Load(); got != 0 {
			_ = ds.Close()
			t.Fatalf("commit-only Save called syncWALPreallocFn %d times, want 0", got)
		}
		ds.mu.Lock()
		sizeAfterCommitOnly := ds.activeSize
		hasDeferred := len(ds.deferredCommitFrame) > 0
		ds.mu.Unlock()
		if sizeAfterCommitOnly != initialWALZeroFillBytes-10 || !hasDeferred {
			_ = ds.Close()
			t.Fatalf("expected deferred commit frame preserving zero guard: size=%d hasDeferred=%v", sizeAfterCommitOnly, hasDeferred)
		}
		fi, err := os.Stat(segPath)
		if err != nil || fi.Size() != initialWALZeroFillBytes {
			_ = ds.Close()
			t.Fatalf("zero guard altered on disk: size=%v err=%v, want %d", fi, err, initialWALZeroFillBytes)
		}

		// Live Load() must reflect the deferred HardState commit index (2).
		liveSt, err := ds.Load()
		if err != nil || liveSt.HardState.GetCommit() != 2 || len(liveSt.Entries) != 1 {
			_ = ds.Close()
			t.Fatalf("live Load mismatch with deferred commit: err=%v commit=%d entries=%d", err, liveSt.HardState.GetCommit(), len(liveSt.Entries))
		}

		// Subsequent synced Save with hs == nil MUST prepend and flush the deferred commit frame.
		if err := ds.Save(nil, nil, []*raftpb.Entry{makePreallocTestEntry(1, 2, []byte("post-commit-only"))}); err != nil {
			_ = ds.Close()
			t.Fatalf("synced Save 2 (hs==nil): %v", err)
		}
		if got := preallocSyncCalls.Load(); got != 1 {
			_ = ds.Close()
			t.Fatalf("synced Save 2 preallocSyncCalls = %d, want 1", got)
		}
		ds.mu.Lock()
		preAfter := ds.activePreallocSize
		deferredAfter := len(ds.deferredCommitFrame)
		ds.mu.Unlock()
		if preAfter != 1<<20 || deferredAfter != 0 {
			_ = ds.Close()
			t.Fatalf("post synced Save state mismatch: prealloc=%d deferredLen=%d", preAfter, deferredAfter)
		}

		if err := ds.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		reopened, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		st, err := reopened.Load()
		_ = reopened.Close()
		if err != nil || len(st.Entries) != 2 || st.HardState.GetCommit() != 2 || string(st.Entries[1].GetData()) != "post-commit-only" {
			t.Fatalf("reopen state mismatch: err=%v entries=%d commit=%d", err, len(st.Entries), st.HardState.GetCommit())
		}

		// Case 2: sudden crash immediately after boundary-crossing commit-only Save
		// (abandon without Close) must reopen cleanly with zero ErrCorruptWAL.
		crashDir := t.TempDir()
		dsCrash, err := OpenDiskWALStore(crashDir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("OpenDiskWALStore crash: %v", err)
		}
		if err := dsCrash.Save(hs1, nil, []*raftpb.Entry{makePreallocTestEntry(1, 1, payload1)}); err != nil {
			_ = dsCrash.Close()
			t.Fatalf("crash Save 1: %v", err)
		}
		if err := dsCrash.Save(makePreallocTestHS(1, 1, 2), nil, nil); err != nil {
			_ = dsCrash.Close()
			t.Fatalf("crash commit-only Save: %v", err)
		}
		dsCrash.mu.Lock()
		af, lf := dsCrash.activeFile, dsCrash.lockFile
		dsCrash.activeFile, dsCrash.lockFile, dsCrash.closed = nil, nil, true
		dsCrash.mu.Unlock()
		_ = af.Close()
		_ = unlockWALDir(lf)

		recCrash, err := OpenDiskWALStore(crashDir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("reopen after crash with deferred commit-only Save failed: %v", err)
		}
		recSt, err := recCrash.Load()
		_ = recCrash.Close()
		if err != nil || len(recSt.Entries) != 1 || recSt.HardState.GetCommit() != 1 {
			t.Fatalf("unexpected crash recovery state: err=%v entries=%d commit=%d", err, len(recSt.Entries), recSt.HardState.GetCommit())
		}

		// Case 3: clean Close() immediately after deferred commit-only Save flushes it durably.
		closeDir := t.TempDir()
		dsClose, err := OpenDiskWALStore(closeDir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("OpenDiskWALStore close: %v", err)
		}
		// Seed 2 entries whose total is just below 256 KiB so commit=2 is valid after Close().
		if err := dsClose.Save(makePreallocTestHS(1, 1, 1), nil, []*raftpb.Entry{
			makePreallocTestEntry(1, 1, []byte("e1")),
			makePreallocTestEntry(1, 2, bytes.Repeat([]byte("e"), int(initialWALZeroFillBytes)-256)),
		}); err != nil {
			_ = dsClose.Close()
			t.Fatalf("close Save 1: %v", err)
		}
		dsClose.mu.Lock()
		remToBound := initialWALZeroFillBytes - dsClose.activeSize
		dsClose.mu.Unlock()
		if remToBound > 10 {
			pPad := buildExactSizeEntryPayload(t, "", makePreallocTestHS(1, 1, 1), 3, remToBound-10)
			if err := dsClose.Save(makePreallocTestHS(1, 1, 1), nil, []*raftpb.Entry{makePreallocTestEntry(1, 3, pPad)}); err != nil {
				_ = dsClose.Close()
				t.Fatalf("close Save pad: %v", err)
			}
		}
		if err := dsClose.Save(makePreallocTestHS(1, 1, 2), nil, nil); err != nil {
			_ = dsClose.Close()
			t.Fatalf("close deferred commit-only Save: %v", err)
		}
		if err := dsClose.Close(); err != nil {
			t.Fatalf("clean Close with deferred commit-only Save: %v", err)
		}
		recClose, err := OpenDiskWALStore(closeDir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("reopen after clean Close: %v", err)
		}
		rcSt, err := recClose.Load()
		_ = recClose.Close()
		if err != nil || rcSt.HardState.GetCommit() != 2 {
			t.Fatalf("deferred commit-only Save not persisted on clean Close: err=%v commit=%d", err, rcSt.HardState.GetCommit())
		}
	})

	t.Run("group_wal_defer_flush_on_nil_hs_save_and_close_and_crash", func(t *testing.T) {
		const gk = "commit-only-bound#1"
		dir := t.TempDir()
		gs, err := OpenGroupWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("OpenGroupWALStore: %v", err)
		}
		gh := gs.ForGroup(gk)

		hs1 := makePreallocTestHS(1, 1, 1)
		payload1 := buildExactSizeEntryPayload(t, gk, hs1, 1, initialWALZeroFillBytes-10)
		if err := gh.Save(hs1, nil, []*raftpb.Entry{makePreallocTestEntry(1, 1, payload1)}); err != nil {
			_ = gs.Close()
			t.Fatalf("group Save 1: %v", err)
		}
		gs.mu.Lock()
		preBefore := gs.activePreallocSize
		sizeBefore := gs.activeSize
		segPath := gs.segments[0].path
		gs.mu.Unlock()
		if preBefore != initialWALZeroFillBytes || sizeBefore != initialWALZeroFillBytes-10 {
			_ = gs.Close()
			t.Fatalf("group setup mismatch: prealloc=%d size=%d", preBefore, sizeBefore)
		}

		var preallocSyncCalls atomic.Int64
		origSync := syncWALPreallocFn
		t.Cleanup(func() { syncWALPreallocFn = origSync })
		syncWALPreallocFn = func(f dst.File) error {
			preallocSyncCalls.Add(1)
			return origSync(f)
		}

		if err := gh.Save(makePreallocTestHS(1, 1, 2), nil, nil); err != nil {
			_ = gs.Close()
			t.Fatalf("group commit-only Save crossing 256 KiB: %v", err)
		}
		if got := preallocSyncCalls.Load(); got != 0 {
			_ = gs.Close()
			t.Fatalf("group commit-only Save called syncWALPreallocFn %d times, want 0", got)
		}
		gs.mu.Lock()
		sizeAfterCommitOnly := gs.activeSize
		defCount := gs.deferredCommitCount
		gs.mu.Unlock()
		if sizeAfterCommitOnly != initialWALZeroFillBytes-10 || defCount != 1 {
			_ = gs.Close()
			t.Fatalf("group expected deferred commit preserving zero guard: size=%d defCount=%d", sizeAfterCommitOnly, defCount)
		}
		fi, err := os.Stat(segPath)
		if err != nil || fi.Size() != initialWALZeroFillBytes {
			_ = gs.Close()
			t.Fatalf("group zero guard altered on disk: size=%v err=%v, want %d", fi, err, initialWALZeroFillBytes)
		}

		liveSt, err := gh.Load()
		if err != nil || liveSt.HardState.GetCommit() != 2 || len(liveSt.Entries) != 1 {
			_ = gs.Close()
			t.Fatalf("group live Load mismatch: err=%v commit=%d entries=%d", err, liveSt.HardState.GetCommit(), len(liveSt.Entries))
		}

		// Synced Save with hs == nil MUST prepend and flush the deferred commit frame.
		if err := gh.Save(nil, nil, []*raftpb.Entry{makePreallocTestEntry(1, 2, []byte("gpost-commit-only"))}); err != nil {
			_ = gs.Close()
			t.Fatalf("group synced Save 2 (hs==nil): %v", err)
		}
		if got := preallocSyncCalls.Load(); got != 1 {
			_ = gs.Close()
			t.Fatalf("group synced Save 2 preallocSyncCalls = %d, want 1", got)
		}
		gs.mu.Lock()
		preAfter := gs.activePreallocSize
		defCountAfter := gs.deferredCommitCount
		gs.mu.Unlock()
		if preAfter != 1<<20 || defCountAfter != 0 {
			_ = gs.Close()
			t.Fatalf("group post synced Save state mismatch: prealloc=%d defCount=%d", preAfter, defCountAfter)
		}

		if err := gs.Close(); err != nil {
			t.Fatalf("group Close: %v", err)
		}
		reopened, err := OpenGroupWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("reopen group: %v", err)
		}
		st, err := reopened.ForGroup(gk).Load()
		_ = reopened.Close()
		if err != nil || len(st.Entries) != 2 || st.HardState.GetCommit() != 2 || string(st.Entries[1].GetData()) != "gpost-commit-only" {
			t.Fatalf("reopen group state mismatch: err=%v entries=%d commit=%d", err, len(st.Entries), st.HardState.GetCommit())
		}

		// Sudden crash immediately after deferred commit-only Save -> clean reopen.
		crashDir := t.TempDir()
		gsCrash, err := OpenGroupWALStore(crashDir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("OpenGroupWALStore crash: %v", err)
		}
		ghCrash := gsCrash.ForGroup(gk)
		if err := ghCrash.Save(hs1, nil, []*raftpb.Entry{makePreallocTestEntry(1, 1, payload1)}); err != nil {
			_ = gsCrash.Close()
			t.Fatalf("group crash Save 1: %v", err)
		}
		if err := ghCrash.Save(makePreallocTestHS(1, 1, 2), nil, nil); err != nil {
			_ = gsCrash.Close()
			t.Fatalf("group crash commit-only Save: %v", err)
		}
		gsCrash.mu.Lock()
		af, lf := gsCrash.activeFile, gsCrash.lockFile
		gsCrash.activeFile, gsCrash.lockFile, gsCrash.closed = nil, nil, true
		gsCrash.mu.Unlock()
		_ = af.Close()
		_ = unlockWALDir(lf)

		recCrash, err := OpenGroupWALStore(crashDir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("reopen group after crash with deferred commit-only Save failed: %v", err)
		}
		recSt, err := recCrash.ForGroup(gk).Load()
		_ = recCrash.Close()
		if err != nil || len(recSt.Entries) != 1 || recSt.HardState.GetCommit() != 1 {
			t.Fatalf("unexpected group crash recovery state: err=%v entries=%d commit=%d", err, len(recSt.Entries), recSt.HardState.GetCommit())
		}

		// Clean Close() immediately after deferred commit-only Save persists Commit=2.
		closeDir := t.TempDir()
		gsClose, err := OpenGroupWALStore(closeDir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("OpenGroupWALStore close: %v", err)
		}
		ghClose := gsClose.ForGroup(gk)
		if err := ghClose.Save(makePreallocTestHS(1, 1, 1), nil, []*raftpb.Entry{
			makePreallocTestEntry(1, 1, []byte("ge1")),
			makePreallocTestEntry(1, 2, bytes.Repeat([]byte("g"), int(initialWALZeroFillBytes)-256)),
		}); err != nil {
			_ = gsClose.Close()
			t.Fatalf("group close Save 1: %v", err)
		}
		gsClose.mu.Lock()
		remToBound := initialWALZeroFillBytes - gsClose.activeSize
		gsClose.mu.Unlock()
		if remToBound > 10 {
			pPad := buildExactSizeEntryPayload(t, gk, makePreallocTestHS(1, 1, 1), 3, remToBound-10)
			if err := ghClose.Save(makePreallocTestHS(1, 1, 1), nil, []*raftpb.Entry{makePreallocTestEntry(1, 3, pPad)}); err != nil {
				_ = gsClose.Close()
				t.Fatalf("group close Save pad: %v", err)
			}
		}
		if err := ghClose.Save(makePreallocTestHS(1, 1, 2), nil, nil); err != nil {
			_ = gsClose.Close()
			t.Fatalf("group close deferred commit-only Save: %v", err)
		}
		if err := gsClose.Close(); err != nil {
			t.Fatalf("group clean Close with deferred commit-only Save: %v", err)
		}
		recClose, err := OpenGroupWALStore(closeDir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("reopen group after clean Close: %v", err)
		}
		rcSt, err := recClose.ForGroup(gk).Load()
		_ = recClose.Close()
		if err != nil || rcSt.HardState.GetCommit() != 2 {
			t.Fatalf("group deferred commit-only Save not persisted on clean Close: err=%v commit=%d", err, rcSt.HardState.GetCommit())
		}
	})
}

func TestWALStore_ReopenPrefixSyncSafetyAndDSyncFastPath(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Linux-only reopen prealloc sync and RWF_DSYNC fast-path test")
	}

	const maxSegBytes = int64(64 << 10)

	t.Run("disk_wal", func(t *testing.T) {
		dir := t.TempDir()
		ds, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("OpenDiskWALStore seed: %v", err)
		}
		if err := ds.Save(makePreallocTestHS(1, 1, 1), nil, []*raftpb.Entry{makePreallocTestEntry(1, 1, []byte("reopen-1"))}); err != nil {
			_ = ds.Close()
			t.Fatalf("seed Save: %v", err)
		}
		if err := ds.Close(); err != nil {
			t.Fatalf("seed Close: %v", err)
		}

		// (a) Reopening a clean non-empty segment (scanSynced == false) where
		// reopen syncWALPreallocFn fails with ENOSPC MUST fail OpenDiskWALStore
		// (must NOT swallow the writeback error).
		origSync := syncWALPreallocFn
		t.Cleanup(func() { syncWALPreallocFn = origSync })
		var openErr error
		func() {
			syncWALPreallocFn = func(_ dst.File) error { return syscall.ENOSPC }
			defer func() { syncWALPreallocFn = origSync }()
			_, openErr = OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		}()
		if !errors.Is(openErr, syscall.ENOSPC) {
			t.Fatalf("OpenDiskWALStore must surface ENOSPC when unsynced prefix reopen sync fails, got %v", openErr)
		}

		// (b) Normal reopen where syncWALPreallocFn succeeds MUST clear unsynced
		// so the very first fitting synced write uses RWF_DSYNC directly.
		var dsyncCalls, fdatasyncCalls atomic.Int64
		origObs := onLinuxWALSyncMode
		t.Cleanup(func() { onLinuxWALSyncMode = origObs })
		onLinuxWALSyncMode = func(usedDSync bool) {
			if usedDSync {
				dsyncCalls.Add(1)
			} else {
				fdatasyncCalls.Add(1)
			}
		}

		reopened, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("OpenDiskWALStore normal reopen: %v", err)
		}
		defer func() { _ = reopened.Close() }()
		reopened.mu.Lock()
		gotUnsynced := reopened.unsynced
		supportsDSync := reopened.activeUseDSync
		reopened.mu.Unlock()
		if gotUnsynced {
			t.Fatalf("expected reopened.unsynced=false after successful reopen prealloc sync")
		}
		if err := reopened.Save(makePreallocTestHS(1, 1, 2), nil, []*raftpb.Entry{makePreallocTestEntry(1, 2, []byte("reopen-2"))}); err != nil {
			t.Fatalf("first Save after reopen: %v", err)
		}
		if supportsDSync && (dsyncCalls.Load() != 1 || fdatasyncCalls.Load() != 0) {
			t.Fatalf("first synced write after clean reopen should use RWF_DSYNC: dsync=%d fdatasync=%d", dsyncCalls.Load(), fdatasyncCalls.Load())
		}
	})

	t.Run("group_wal", func(t *testing.T) {
		const gk = "reopen-sync#1"
		dir := t.TempDir()
		gs, err := OpenGroupWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("OpenGroupWALStore seed: %v", err)
		}
		if err := gs.ForGroup(gk).Save(makePreallocTestHS(1, 1, 1), nil, []*raftpb.Entry{makePreallocTestEntry(1, 1, []byte("greopen-1"))}); err != nil {
			_ = gs.Close()
			t.Fatalf("group seed Save: %v", err)
		}
		if err := gs.Close(); err != nil {
			t.Fatalf("group seed Close: %v", err)
		}

		origSync := syncWALPreallocFn
		t.Cleanup(func() { syncWALPreallocFn = origSync })
		var openErr error
		func() {
			syncWALPreallocFn = func(_ dst.File) error { return syscall.ENOSPC }
			defer func() { syncWALPreallocFn = origSync }()
			_, openErr = OpenGroupWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		}()
		if !errors.Is(openErr, syscall.ENOSPC) {
			t.Fatalf("OpenGroupWALStore must surface ENOSPC when unsynced prefix reopen sync fails, got %v", openErr)
		}

		var dsyncCalls, fdatasyncCalls atomic.Int64
		origObs := onLinuxWALSyncMode
		t.Cleanup(func() { onLinuxWALSyncMode = origObs })
		onLinuxWALSyncMode = func(usedDSync bool) {
			if usedDSync {
				dsyncCalls.Add(1)
			} else {
				fdatasyncCalls.Add(1)
			}
		}

		reopened, err := OpenGroupWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("OpenGroupWALStore normal reopen: %v", err)
		}
		defer func() { _ = reopened.Close() }()
		reopened.mu.Lock()
		gotUnsynced := reopened.unsynced
		supportsDSync := reopened.activeUseDSync
		reopened.mu.Unlock()
		if gotUnsynced {
			t.Fatalf("expected group reopened.unsynced=false after successful reopen prealloc sync")
		}
		if err := reopened.ForGroup(gk).Save(makePreallocTestHS(1, 1, 2), nil, []*raftpb.Entry{makePreallocTestEntry(1, 2, []byte("greopen-2"))}); err != nil {
			t.Fatalf("group first Save after reopen: %v", err)
		}
		if supportsDSync && (dsyncCalls.Load() != 1 || fdatasyncCalls.Load() != 0) {
			t.Fatalf("group first synced write after clean reopen should use RWF_DSYNC: dsync=%d fdatasync=%d", dsyncCalls.Load(), fdatasyncCalls.Load())
		}
	})
}

func TestWALStore_CloseDeferredCommitRotateAndErrorSafety(t *testing.T) {
	const maxSegBytes = int64(4096)

	t.Run("disk_wal_close_rotates_and_handles_rotate_failure", func(t *testing.T) {
		// Case 1: deferredCommitFrame exceeds maxSegmentBytes -> Close() rotates
		// cleanly to segment 2 and persists the deferred commit index.
		dir := t.TempDir()
		ds, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("OpenDiskWALStore: %v", err)
		}
		if err := ds.Save(makePreallocTestHS(1, 1, 1), nil, []*raftpb.Entry{
			makePreallocTestEntry(1, 1, []byte("e1")),
			makePreallocTestEntry(1, 2, bytes.Repeat([]byte("a"), 3600)),
		}); err != nil {
			_ = ds.Close()
			t.Fatalf("Save 1: %v", err)
		}
		ds.mu.Lock()
		rem := maxSegBytes - ds.activeSize
		ds.mu.Unlock()
		pad := buildExactSizeEntryPayload(t, "", makePreallocTestHS(1, 1, 1), 3, rem-10)
		if err := ds.Save(makePreallocTestHS(1, 1, 1), nil, []*raftpb.Entry{makePreallocTestEntry(1, 3, pad)}); err != nil {
			_ = ds.Close()
			t.Fatalf("Save pad: %v", err)
		}
		if err := ds.Save(makePreallocTestHS(1, 1, 2), nil, nil); err != nil {
			_ = ds.Close()
			t.Fatalf("deferred commit-only Save: %v", err)
		}
		ds.mu.Lock()
		hasDef := len(ds.deferredCommitFrame) > 0
		ds.mu.Unlock()
		if !hasDef {
			_ = ds.Close()
			t.Fatalf("expected deferredCommitFrame to be populated")
		}
		if err := ds.Close(); err != nil {
			t.Fatalf("Close with rotating deferredCommitFrame: %v", err)
		}
		reopened, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("reopen after rotating Close: %v", err)
		}
		st, err := reopened.Load()
		reopened.mu.Lock()
		segCount := len(reopened.segments)
		reopened.mu.Unlock()
		_ = reopened.Close()
		if err != nil || st.HardState.GetCommit() != 2 || len(st.Entries) != 3 || segCount != 2 {
			t.Fatalf("unexpected reopened state: err=%v commit=%d entries=%d segs=%d", err, st.HardState.GetCommit(), len(st.Entries), segCount)
		}

		// Case 2: Close() flushes deferredCommitFrame and rotateLocked() fails
		// after setting activeFile=nil -> must NOT panic, must return error, and
		// must release lockFile so immediate reopen succeeds.
		dir2 := t.TempDir()
		ds2, err := OpenDiskWALStore(dir2, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("OpenDiskWALStore 2: %v", err)
		}
		if err := ds2.Save(makePreallocTestHS(1, 1, 1), nil, []*raftpb.Entry{
			makePreallocTestEntry(1, 1, []byte("e1")),
			makePreallocTestEntry(1, 2, bytes.Repeat([]byte("b"), 3600)),
		}); err != nil {
			_ = ds2.Close()
			t.Fatalf("Save 1 (dir2): %v", err)
		}
		ds2.mu.Lock()
		rem2 := maxSegBytes - ds2.activeSize
		ds2.mu.Unlock()
		pad2 := buildExactSizeEntryPayload(t, "", makePreallocTestHS(1, 1, 1), 3, rem2-10)
		if err := ds2.Save(makePreallocTestHS(1, 1, 1), nil, []*raftpb.Entry{makePreallocTestEntry(1, 3, pad2)}); err != nil {
			_ = ds2.Close()
			t.Fatalf("Save pad (dir2): %v", err)
		}
		if err := ds2.Save(makePreallocTestHS(1, 1, 2), nil, nil); err != nil {
			_ = ds2.Close()
			t.Fatalf("deferred commit-only Save (dir2): %v", err)
		}

		injected := errors.New("injected close rotate failure")
		origSync := syncWALPreallocFn
		origProbe := probeWALPwritev2DSyncFn
		t.Cleanup(func() {
			syncWALPreallocFn = origSync
			probeWALPwritev2DSyncFn = origProbe
		})
		if runtime.GOOS == "linux" {
			probeWALPwritev2DSyncFn = func(_ *dst.World, _ dst.File, _ int64) (bool, error) {
				return false, injected
			}
		} else {
			// On non-Linux, force rotateLocked to fail on segment creation by making dir read-only.
			if err := os.Chmod(dir2, 0o555); err != nil {
				t.Fatalf("Chmod dir2: %v", err)
			}
			t.Cleanup(func() { _ = os.Chmod(dir2, 0o755) })
		}
		closeErr := ds2.Close()
		probeWALPwritev2DSyncFn = origProbe
		if runtime.GOOS != "linux" {
			_ = os.Chmod(dir2, 0o755)
		}
		if closeErr == nil {
			t.Fatalf("expected Close() to return rotation error")
		}
		if runtime.GOOS == "linux" && !errors.Is(closeErr, injected) {
			t.Fatalf("expected Close() error to wrap %v, got %v", injected, closeErr)
		}
		// Lock file must have been released cleanly so immediate reopen succeeds.
		reopened2, err := OpenDiskWALStore(dir2, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("reopen after failed Close() rotate (lockFile must be released): %v", err)
		}
		st2, err := reopened2.Load()
		_ = reopened2.Close()
		if err != nil || len(st2.Entries) != 3 {
			t.Fatalf("reopen2 Load mismatch: err=%v entries=%d", err, len(st2.Entries))
		}
	})

	t.Run("group_wal_close_rotates_and_handles_rotate_failure", func(t *testing.T) {
		const gk = "close-rot#1"

		// Case 1: clean rotation on Close() persists deferredCommitFrame.
		dir := t.TempDir()
		gs, err := OpenGroupWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("OpenGroupWALStore: %v", err)
		}
		gh := gs.ForGroup(gk)
		if err := gh.Save(makePreallocTestHS(1, 1, 1), nil, []*raftpb.Entry{
			makePreallocTestEntry(1, 1, []byte("ge1")),
			makePreallocTestEntry(1, 2, bytes.Repeat([]byte("a"), 3500)),
		}); err != nil {
			_ = gs.Close()
			t.Fatalf("group Save 1: %v", err)
		}
		gs.mu.Lock()
		rem := maxSegBytes - gs.activeSize
		gs.mu.Unlock()
		pad := buildExactSizeEntryPayload(t, gk, makePreallocTestHS(1, 1, 1), 3, rem-10)
		if err := gh.Save(makePreallocTestHS(1, 1, 1), nil, []*raftpb.Entry{makePreallocTestEntry(1, 3, pad)}); err != nil {
			_ = gs.Close()
			t.Fatalf("group Save pad: %v", err)
		}
		if err := gh.Save(makePreallocTestHS(1, 1, 2), nil, nil); err != nil {
			_ = gs.Close()
			t.Fatalf("group deferred commit-only Save: %v", err)
		}
		gs.mu.Lock()
		defCount := gs.deferredCommitCount
		gs.mu.Unlock()
		if defCount != 1 {
			_ = gs.Close()
			t.Fatalf("expected group deferredCommitCount=1, got %d", defCount)
		}
		if err := gs.Close(); err != nil {
			t.Fatalf("GroupWALStore Close with rotating deferredCommitFrame: %v", err)
		}
		reopened, err := OpenGroupWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("reopen group after rotating Close: %v", err)
		}
		st, err := reopened.ForGroup(gk).Load()
		segCount := reopened.SegmentCount()
		_ = reopened.Close()
		if err != nil || st.HardState.GetCommit() != 2 || len(st.Entries) != 3 || segCount != 2 {
			t.Fatalf("unexpected reopened group state: err=%v commit=%d entries=%d segs=%d", err, st.HardState.GetCommit(), len(st.Entries), segCount)
		}

		// Case 2: Close() flushes deferredCommitFrame and rotateLocked() fails
		// after setting activeFile=nil -> must NOT panic, must unlock s.mu,
		// must return error, and must release lockFile.
		dir2 := t.TempDir()
		gs2, err := OpenGroupWALStore(dir2, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("OpenGroupWALStore 2: %v", err)
		}
		gh2 := gs2.ForGroup(gk)
		if err := gh2.Save(makePreallocTestHS(1, 1, 1), nil, []*raftpb.Entry{
			makePreallocTestEntry(1, 1, []byte("ge1")),
			makePreallocTestEntry(1, 2, bytes.Repeat([]byte("b"), 3500)),
		}); err != nil {
			_ = gs2.Close()
			t.Fatalf("group Save 1 (dir2): %v", err)
		}
		gs2.mu.Lock()
		rem2 := maxSegBytes - gs2.activeSize
		gs2.mu.Unlock()
		pad2 := buildExactSizeEntryPayload(t, gk, makePreallocTestHS(1, 1, 1), 3, rem2-10)
		if err := gh2.Save(makePreallocTestHS(1, 1, 1), nil, []*raftpb.Entry{makePreallocTestEntry(1, 3, pad2)}); err != nil {
			_ = gs2.Close()
			t.Fatalf("group Save pad (dir2): %v", err)
		}
		if err := gh2.Save(makePreallocTestHS(1, 1, 2), nil, nil); err != nil {
			_ = gs2.Close()
			t.Fatalf("group deferred commit-only Save (dir2): %v", err)
		}

		injected := errors.New("injected group close rotate failure")
		origProbe := probeWALPwritev2DSyncFn
		t.Cleanup(func() { probeWALPwritev2DSyncFn = origProbe })
		if runtime.GOOS == "linux" {
			probeWALPwritev2DSyncFn = func(_ *dst.World, _ dst.File, _ int64) (bool, error) {
				return false, injected
			}
		} else {
			if err := os.Chmod(dir2, 0o555); err != nil {
				t.Fatalf("Chmod group dir2: %v", err)
			}
			t.Cleanup(func() { _ = os.Chmod(dir2, 0o755) })
		}
		closeErr := gs2.Close()
		probeWALPwritev2DSyncFn = origProbe
		if runtime.GOOS != "linux" {
			_ = os.Chmod(dir2, 0o755)
		}
		if closeErr == nil {
			t.Fatalf("expected GroupWALStore Close() to return rotation error")
		}
		if runtime.GOOS == "linux" && !errors.Is(closeErr, injected) {
			t.Fatalf("expected GroupWALStore Close() error to wrap %v, got %v", injected, closeErr)
		}
		// Verify s.mu is unlocked (idempotent Close returns nil without deadlock)
		// and lockFile was released (immediate reopen succeeds).
		if err := gs2.Close(); err != nil {
			t.Fatalf("second idempotent GroupWALStore Close() failed: %v", err)
		}
		reopened2, err := OpenGroupWALStore(dir2, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("reopen group after failed Close() rotate (lockFile must be released): %v", err)
		}
		st2, err := reopened2.ForGroup(gk).Load()
		_ = reopened2.Close()
		if err != nil || len(st2.Entries) != 3 {
			t.Fatalf("reopen2 group Load mismatch: err=%v entries=%d", err, len(st2.Entries))
		}
	})

	t.Run("close_with_nil_activeFile_flushes_deferred_commit", func(t *testing.T) {
		// DiskWALStore: simulate earlier failed Save rotation leaving activeFile==nil
		// while a deferredCommitFrame is present; Close() must open a fresh segment
		// and durably flush the deferred commit.
		dir := t.TempDir()
		ds, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("OpenDiskWALStore: %v", err)
		}
		if err := ds.Save(makePreallocTestHS(1, 1, 1), nil, []*raftpb.Entry{
			makePreallocTestEntry(1, 1, []byte("e1")),
			makePreallocTestEntry(1, 2, bytes.Repeat([]byte("n"), 3600)),
		}); err != nil {
			_ = ds.Close()
			t.Fatalf("Save 1: %v", err)
		}
		ds.mu.Lock()
		rem := maxSegBytes - ds.activeSize
		ds.mu.Unlock()
		pad := buildExactSizeEntryPayload(t, "", makePreallocTestHS(1, 1, 1), 3, rem-10)
		if err := ds.Save(makePreallocTestHS(1, 1, 1), nil, []*raftpb.Entry{makePreallocTestEntry(1, 3, pad)}); err != nil {
			_ = ds.Close()
			t.Fatalf("Save pad: %v", err)
		}
		if err := ds.Save(makePreallocTestHS(1, 1, 2), nil, nil); err != nil {
			_ = ds.Close()
			t.Fatalf("deferred commit-only Save: %v", err)
		}
		// Close outgoing segment cleanly and set activeFile = nil (simulating failed rotateLocked).
		ds.mu.Lock()
		if ds.activePreallocSize > ds.activeSize {
			_ = ds.activeFile.Truncate(ds.activeSize)
			_ = ds.activeFile.Sync()
		}
		_ = ds.activeFile.Close()
		ds.activeFile = nil
		ds.activeSize = 0
		ds.activePreallocSize = 0
		ds.mu.Unlock()

		if err := ds.Close(); err != nil {
			t.Fatalf("Close with nil activeFile + deferredCommitFrame: %v", err)
		}
		reopened, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("reopen after nil-activeFile Close: %v", err)
		}
		st, err := reopened.Load()
		_ = reopened.Close()
		if err != nil || st.HardState.GetCommit() != 2 || len(st.Entries) != 3 {
			t.Fatalf("reopen state mismatch: err=%v commit=%d entries=%d", err, st.HardState.GetCommit(), len(st.Entries))
		}

		// GroupWALStore: same nil-activeFile + deferredCommitFrame Close() check.
		const gk = "nil-active#1"
		gdir := t.TempDir()
		gs, err := OpenGroupWALStore(gdir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("OpenGroupWALStore: %v", err)
		}
		gh := gs.ForGroup(gk)
		if err := gh.Save(makePreallocTestHS(1, 1, 1), nil, []*raftpb.Entry{
			makePreallocTestEntry(1, 1, []byte("ge1")),
			makePreallocTestEntry(1, 2, bytes.Repeat([]byte("n"), 3500)),
		}); err != nil {
			_ = gs.Close()
			t.Fatalf("group Save 1: %v", err)
		}
		gs.mu.Lock()
		grem := maxSegBytes - gs.activeSize
		gs.mu.Unlock()
		gpad := buildExactSizeEntryPayload(t, gk, makePreallocTestHS(1, 1, 1), 3, grem-10)
		if err := gh.Save(makePreallocTestHS(1, 1, 1), nil, []*raftpb.Entry{makePreallocTestEntry(1, 3, gpad)}); err != nil {
			_ = gs.Close()
			t.Fatalf("group Save pad: %v", err)
		}
		if err := gh.Save(makePreallocTestHS(1, 1, 2), nil, nil); err != nil {
			_ = gs.Close()
			t.Fatalf("group deferred commit-only Save: %v", err)
		}
		gs.mu.Lock()
		if gs.activePreallocSize > gs.activeSize {
			_ = gs.activeFile.Truncate(gs.activeSize)
			_ = gs.activeFile.Sync()
		}
		_ = gs.activeFile.Close()
		gs.activeFile = nil
		gs.activeSize = 0
		gs.activePreallocSize = 0
		gs.mu.Unlock()

		if err := gs.Close(); err != nil {
			t.Fatalf("GroupWALStore Close with nil activeFile + deferredCommitFrame: %v", err)
		}
		greopened, err := OpenGroupWALStore(gdir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("reopen group after nil-activeFile Close: %v", err)
		}
		gst, err := greopened.ForGroup(gk).Load()
		_ = greopened.Close()
		if err != nil || gst.HardState.GetCommit() != 2 || len(gst.Entries) != 3 {
			t.Fatalf("reopen group state mismatch: err=%v commit=%d entries=%d", err, gst.HardState.GetCommit(), len(gst.Entries))
		}
	})

	t.Run("close_with_poisoned_store_and_deferred_commit_returns_poison_and_releases_lock", func(t *testing.T) {
		injectedPoison := errors.New("injected store poison")

		// DiskWALStore
		dir := t.TempDir()
		ds, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("OpenDiskWALStore: %v", err)
		}
		if err := ds.Save(makePreallocTestHS(1, 1, 1), nil, []*raftpb.Entry{
			makePreallocTestEntry(1, 1, []byte("e1")),
			makePreallocTestEntry(1, 2, bytes.Repeat([]byte("p"), 3600)),
		}); err != nil {
			_ = ds.Close()
			t.Fatalf("Save 1: %v", err)
		}
		ds.mu.Lock()
		rem := maxSegBytes - ds.activeSize
		ds.mu.Unlock()
		pad := buildExactSizeEntryPayload(t, "", makePreallocTestHS(1, 1, 1), 3, rem-10)
		if err := ds.Save(makePreallocTestHS(1, 1, 1), nil, []*raftpb.Entry{makePreallocTestEntry(1, 3, pad)}); err != nil {
			_ = ds.Close()
			t.Fatalf("Save pad: %v", err)
		}
		if err := ds.Save(makePreallocTestHS(1, 1, 2), nil, nil); err != nil {
			_ = ds.Close()
			t.Fatalf("deferred commit-only Save: %v", err)
		}
		ds.mu.Lock()
		ds.poisoned = injectedPoison
		ds.mu.Unlock()

		if err := ds.Close(); !errors.Is(err, injectedPoison) {
			t.Fatalf("DiskWALStore Close() with poisoned deferred commit = %v, want %v", err, injectedPoison)
		}
		reopened, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("reopen DiskWALStore after poisoned Close (lockFile must be released): %v", err)
		}
		st, err := reopened.Load()
		_ = reopened.Close()
		if err != nil || len(st.Entries) != 3 {
			t.Fatalf("reopen DiskWALStore state mismatch: err=%v entries=%d", err, len(st.Entries))
		}

		// GroupWALStore
		const gk = "poison-close#1"
		gdir := t.TempDir()
		gs, err := OpenGroupWALStore(gdir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("OpenGroupWALStore: %v", err)
		}
		gh := gs.ForGroup(gk)
		if err := gh.Save(makePreallocTestHS(1, 1, 1), nil, []*raftpb.Entry{
			makePreallocTestEntry(1, 1, []byte("ge1")),
			makePreallocTestEntry(1, 2, bytes.Repeat([]byte("p"), 3500)),
		}); err != nil {
			_ = gs.Close()
			t.Fatalf("group Save 1: %v", err)
		}
		gs.mu.Lock()
		grem := maxSegBytes - gs.activeSize
		gs.mu.Unlock()
		gpad := buildExactSizeEntryPayload(t, gk, makePreallocTestHS(1, 1, 1), 3, grem-10)
		if err := gh.Save(makePreallocTestHS(1, 1, 1), nil, []*raftpb.Entry{makePreallocTestEntry(1, 3, gpad)}); err != nil {
			_ = gs.Close()
			t.Fatalf("group Save pad: %v", err)
		}
		if err := gh.Save(makePreallocTestHS(1, 1, 2), nil, nil); err != nil {
			_ = gs.Close()
			t.Fatalf("group deferred commit-only Save: %v", err)
		}
		gs.mu.Lock()
		gs.poisoned = injectedPoison
		gs.mu.Unlock()

		if err := gs.Close(); !errors.Is(err, injectedPoison) {
			t.Fatalf("GroupWALStore Close() with poisoned deferred commit = %v, want %v", err, injectedPoison)
		}
		greopened, err := OpenGroupWALStore(gdir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("reopen GroupWALStore after poisoned Close (lockFile must be released): %v", err)
		}
		gst, err := greopened.ForGroup(gk).Load()
		_ = greopened.Close()
		if err != nil || len(gst.Entries) != 3 {
			t.Fatalf("reopen GroupWALStore state mismatch: err=%v entries=%d", err, len(gst.Entries))
		}
	})
}

func TestWALStore_OversizedWriteZeroGuardTornTailRecovery(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Linux-only written-extent oversized physical-EOF test")
	}

	// Oversized appends (endOffset > maxSegmentBytes) truncate away any
	// preallocated zero tail before writing via full f.Sync(), preserving
	// physical EOF so tears after 0, 1, 2, or 3 CRC trailer bytes recover
	// cleanly while a complete frame with a corrupted CRC at EOF fails closed.
	t.Run("disk_oversized_at_256KiB", func(t *testing.T) {
		const maxSegBytes = int64(64 << 10)
		seedDir := t.TempDir()
		ds, err := OpenDiskWALStore(seedDir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("OpenDiskWALStore: %v", err)
		}
		hs1 := makePreallocTestHS(1, 1, 1)
		payload1 := buildExactSizeEntryPayload(t, "", hs1, 1, initialWALZeroFillBytes)
		if err := ds.Save(hs1, nil, []*raftpb.Entry{makePreallocTestEntry(1, 1, payload1)}); err != nil {
			_ = ds.Close()
			t.Fatalf("Save oversized 256 KiB frame: %v", err)
		}
		ds.mu.Lock()
		gotActive := ds.activeSize
		gotPrealloc := ds.activePreallocSize
		segPath := ds.segments[0].path
		ds.mu.Unlock()
		if gotActive != initialWALZeroFillBytes {
			_ = ds.Close()
			t.Fatalf("activeSize = %d, want %d", gotActive, initialWALZeroFillBytes)
		}
		if gotPrealloc != 0 {
			_ = ds.Close()
			t.Fatalf("oversized activePreallocSize = %d, want 0 (physical EOF preserved)", gotPrealloc)
		}
		fiOpen, err := os.Stat(segPath)
		if err != nil || fiOpen.Size() != initialWALZeroFillBytes {
			_ = ds.Close()
			t.Fatalf("oversized open file size = %v (err=%v), want exact physical EOF %d", fiOpen, err, initialWALZeroFillBytes)
		}
		if err := ds.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		fullFrame, err := os.ReadFile(segPath)
		if err != nil {
			t.Fatalf("ReadFile: %v", err)
		}

		// Tears after 0, 1, 2, and 3 bytes of the 4-byte CRC trailer leave physical EOF < frameEnd -> clean recovery.
		for _, k := range []int{0, 1, 2, 3} {
			t.Run(fmt.Sprintf("torn_after_%d_trailer_bytes", k), func(t *testing.T) {
				dir := t.TempDir()
				p := filepath.Join(dir, segmentFilename(1))
				if err := os.WriteFile(p, fullFrame[:len(fullFrame)-4+k], 0o644); err != nil {
					t.Fatalf("WriteFile: %v", err)
				}
				reopened, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
				if err != nil {
					t.Fatalf("reopen after %d-byte torn trailer failed: %v", k, err)
				}
				st, err := reopened.Load()
				_ = reopened.Close()
				if err != nil || len(st.Entries) != 0 {
					t.Fatalf("expected clean empty recovery, got err=%v entries=%d", err, len(st.Entries))
				}
			})
		}

		// Complete oversized frame at physical EOF with corrupted CRC MUST fail closed.
		t.Run("complete_corrupt_crc_fails_closed", func(t *testing.T) {
			dir := t.TempDir()
			p := filepath.Join(dir, segmentFilename(1))
			corrupt := append([]byte(nil), fullFrame...)
			corrupt[len(corrupt)-1] ^= 0xff
			if err := os.WriteFile(p, corrupt, 0o644); err != nil {
				t.Fatalf("WriteFile: %v", err)
			}
			if _, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes}); !errors.Is(err, ErrCorruptWAL) {
				t.Fatalf("expected ErrCorruptWAL for corrupt oversized frame at physical EOF, got %v", err)
			}
		})
	})

	t.Run("group_oversized_batch_frame_at_256KiB", func(t *testing.T) {
		const maxSegBytes = int64(64 << 10)
		const gkA = "oversize-a#1"
		const gkB = "oversize-b#1"
		seedDir := t.TempDir()
		gs, err := OpenGroupWALStore(seedDir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("OpenGroupWALStore: %v", err)
		}
		hsA := makePreallocTestHS(1, 1, 1)
		pA := buildExactSizeEntryPayload(t, gkA, hsA, 1, initialWALZeroFillBytes)
		frameA, hsRawA, _, maxA, err := encodeGroupBatchWALFrame(gkA, hsA, true, nil, false, []*raftpb.Entry{makePreallocTestEntry(1, 1, pA)})
		if err != nil {
			_ = gs.Close()
			t.Fatalf("encode frameA: %v", err)
		}
		hsB := makePreallocTestHS(1, 2, 1)
		frameB, hsRawB, _, maxB, err := encodeGroupBatchWALFrame(gkB, hsB, true, nil, false, []*raftpb.Entry{makePreallocTestEntry(1, 1, []byte("tail-b"))})
		if err != nil {
			_ = gs.Close()
			t.Fatalf("encode frameB: %v", err)
		}

		gs.mu.Lock()
		gs.getOrCreateGroupLocked(gkA).inflight++
		gs.getOrCreateGroupLocked(gkB).inflight++
		reqA := &groupWriteReq{groupKey: gkA, frame: frameA, mustSync: true, hasHS: true, hsRaw: bytes.Clone(hsRawA), hsTerm: 1, hsVote: 1, hsCommit: 1, batchMaxEntry: maxA}
		reqB := &groupWriteReq{groupKey: gkB, frame: frameB, mustSync: true, hasHS: true, hsRaw: bytes.Clone(hsRawB), hsTerm: 1, hsVote: 2, hsCommit: 1, batchMaxEntry: maxB}
		gs.pending = []*groupWriteReq{reqA, reqB}
		gs.flushing = true
		gs.flushOneBatchLocked()
		gs.flushing = false
		gotActive := gs.activeSize
		gotPrealloc := gs.activePreallocSize
		segPath := gs.segments[0].path
		gs.mu.Unlock()

		if reqA.err != nil || reqB.err != nil {
			_ = gs.Close()
			t.Fatalf("oversized batch flush failed: reqA=%v reqB=%v", reqA.err, reqB.err)
		}
		wantActive := int64(len(frameA) + len(frameB))
		if gotActive != wantActive || gotPrealloc != 0 {
			_ = gs.Close()
			t.Fatalf("oversized group state mismatch: active=%d (want %d) prealloc=%d (want 0)",
				gotActive, wantActive, gotPrealloc)
		}
		fiOpen, err := os.Stat(segPath)
		if err != nil || fiOpen.Size() != wantActive {
			_ = gs.Close()
			t.Fatalf("oversized group open file size = %v (err=%v), want exact physical EOF %d", fiOpen, err, wantActive)
		}
		if err := gs.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		fullBatch, err := os.ReadFile(segPath)
		if err != nil {
			t.Fatalf("ReadFile: %v", err)
		}

		// Tears in frameA (ending at 256 KiB) after 0, 1, 2, and 3 trailer bytes -> clean recovery.
		for _, k := range []int{0, 1, 2, 3} {
			t.Run(fmt.Sprintf("frameA_torn_after_%d_trailer_bytes", k), func(t *testing.T) {
				dir := t.TempDir()
				p := filepath.Join(dir, segmentFilename(1))
				if err := os.WriteFile(p, fullBatch[:len(frameA)-4+k], 0o644); err != nil {
					t.Fatalf("WriteFile: %v", err)
				}
				reopened, err := OpenGroupWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
				if err != nil {
					t.Fatalf("reopen group after %d-byte torn frameA trailer failed: %v", k, err)
				}
				stA, err := reopened.ForGroup(gkA).Load()
				_ = reopened.Close()
				if err != nil || len(stA.Entries) != 0 {
					t.Fatalf("expected clean empty recovery, got err=%v entries=%d", err, len(stA.Entries))
				}
			})
		}

		// Complete oversized batch at physical EOF with corrupted trailing CRC MUST fail closed.
		t.Run("complete_corrupt_crc_fails_closed", func(t *testing.T) {
			dir := t.TempDir()
			p := filepath.Join(dir, segmentFilename(1))
			corrupt := append([]byte(nil), fullBatch...)
			corrupt[len(corrupt)-1] ^= 0xff
			if err := os.WriteFile(p, corrupt, 0o644); err != nil {
				t.Fatalf("WriteFile: %v", err)
			}
			if _, err := OpenGroupWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes}); !errors.Is(err, ErrCorruptWAL) {
				t.Fatalf("expected ErrCorruptWAL for corrupt oversized group batch at physical EOF, got %v", err)
			}
		})
	})
}

func TestWALStore_OversizedTruncateRetryAndPoisonPaths(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Linux-only written-extent oversized prealloc truncate path test")
	}

	const maxSegBytes = int64(4096)
	oversizedPayload := bytes.Repeat([]byte("O"), 8192)

	t.Run("sync_fails_once_clean_prefix_then_retry_syncs_truncate_before_write", func(t *testing.T) {
		dir := t.TempDir()
		ds, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("OpenDiskWALStore: %v", err)
		}

		injected := errors.New("injected oversized truncate sync error")
		var syncCalls atomic.Int64
		origSync := syncWALPreallocFn
		t.Cleanup(func() { syncWALPreallocFn = origSync })
		syncWALPreallocFn = func(f dst.File) error {
			if syncCalls.Add(1) == 1 {
				return injected
			}
			return origSync(f)
		}

		// First attempt: activeSize==0, activePreallocSize==4096, unsynced==false.
		// Truncate(0) succeeds -> syncWALPreallocFn fails -> returns error without poisoning,
		// leaving activePreallocSize==0 and activeTruncateUnsynced==true.
		err = ds.Save(makePreallocTestHS(1, 1, 1), nil, []*raftpb.Entry{makePreallocTestEntry(1, 1, oversizedPayload)})
		if !errors.Is(err, injected) {
			_ = ds.Close()
			t.Fatalf("first oversized Save err = %v, want %v", err, injected)
		}
		ds.mu.Lock()
		poisoned := ds.poisoned
		preallocAfterFail := ds.activePreallocSize
		truncUnsyncedAfterFail := ds.activeTruncateUnsynced
		ds.mu.Unlock()
		if poisoned != nil || preallocAfterFail != 0 || !truncUnsyncedAfterFail {
			_ = ds.Close()
			t.Fatalf("post-fail state mismatch: poisoned=%v prealloc=%d truncUnsynced=%v, want nil/0/true",
				poisoned, preallocAfterFail, truncUnsyncedAfterFail)
		}
		if got := syncCalls.Load(); got != 1 {
			_ = ds.Close()
			t.Fatalf("syncWALPreallocFn calls after first attempt = %d, want 1", got)
		}

		// Retry: activePreallocSize==0 but activeTruncateUnsynced==true -> MUST invoke
		// syncWALPreallocFn a second time to durably sync the prior truncation before writing!
		if err := ds.Save(makePreallocTestHS(1, 1, 1), nil, []*raftpb.Entry{makePreallocTestEntry(1, 1, oversizedPayload)}); err != nil {
			_ = ds.Close()
			t.Fatalf("retry oversized Save failed: %v", err)
		}
		if got := syncCalls.Load(); got != 2 {
			_ = ds.Close()
			t.Fatalf("syncWALPreallocFn calls after retry = %d, want 2 (must re-sync unsynced truncate)", got)
		}
		ds.mu.Lock()
		truncUnsyncedAfterRetry := ds.activeTruncateUnsynced
		ds.mu.Unlock()
		if truncUnsyncedAfterRetry {
			_ = ds.Close()
			t.Fatalf("expected activeTruncateUnsynced=false after retry")
		}
		if err := ds.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		reopened, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("reopen after retry: %v", err)
		}
		st, err := reopened.Load()
		_ = reopened.Close()
		if err != nil || len(st.Entries) != 1 || !bytes.Equal(st.Entries[0].GetData(), oversizedPayload) {
			t.Fatalf("reopen state mismatch: err=%v entries=%d", err, len(st.Entries))
		}
	})

	t.Run("sync_fails_with_unsynced_prefix_poisons_store", func(t *testing.T) {
		dir := t.TempDir()
		ds, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("OpenDiskWALStore: %v", err)
		}
		defer func() { _ = ds.Close() }()

		injected := errors.New("injected unsynced oversized truncate sync error")
		origSync := syncWALPreallocFn
		t.Cleanup(func() { syncWALPreallocFn = origSync })
		syncWALPreallocFn = func(_ dst.File) error { return injected }

		ds.mu.Lock()
		ds.unsynced = true
		err = ds.ensurePreallocLocked(maxSegBytes + 2048)
		poisoned := ds.poisoned
		ds.mu.Unlock()

		if !errors.Is(err, injected) || poisoned == nil {
			t.Fatalf("expected poisoned error wrapping %v, got err=%v poisoned=%v", injected, err, poisoned)
		}
		if retryErr := ds.Save(makePreallocTestHS(1, 1, 1), nil, []*raftpb.Entry{makePreallocTestEntry(1, 1, []byte("retry"))}); retryErr == nil {
			t.Fatalf("expected subsequent Save on poisoned store to fail")
		}
	})

	t.Run("truncate_failure_poisons_store", func(t *testing.T) {
		dir := t.TempDir()
		ds, err := OpenDiskWALStore(dir, DiskWALOptions{MaxSegmentBytes: maxSegBytes})
		if err != nil {
			t.Fatalf("OpenDiskWALStore: %v", err)
		}
		defer func() { _ = ds.Close() }()

		truncErr := errors.New("injected oversized truncate failure")
		ds.mu.Lock()
		origFile := ds.activeFile
		ds.activeFile = &failTruncateWrapperFile{File: origFile, truncErr: truncErr}
		err = ds.ensurePreallocLocked(maxSegBytes + 2048)
		poisoned := ds.poisoned
		ds.activeFile = origFile
		ds.mu.Unlock()

		if !errors.Is(err, truncErr) || poisoned == nil {
			t.Fatalf("expected poisoned error wrapping %v, got err=%v poisoned=%v", truncErr, err, poisoned)
		}
		if retryErr := ds.Save(makePreallocTestHS(1, 1, 1), nil, []*raftpb.Entry{makePreallocTestEntry(1, 1, []byte("retry"))}); retryErr == nil {
			t.Fatalf("expected subsequent Save on poisoned store to fail")
		}
	})
}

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
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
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
	dir := b.TempDir()
	store, err := OpenDiskWALStore(dir, DiskWALOptions{})
	if err != nil {
		b.Fatalf("OpenDiskWALStore: %v", err)
	}
	defer func() { _ = store.Close() }()

	payload := bytes.Repeat([]byte("w"), 256)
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

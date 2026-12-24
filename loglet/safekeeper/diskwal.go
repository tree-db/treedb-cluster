package safekeeper

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/prince776/go-dst-kit/dst"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"github.com/tree-db/treedb-distributed/virtuallog"
)

const (
	defaultDiskWALMaxSegmentBytes int64 = 16 << 20  // 16 MiB
	initialWALZeroFillBytes       int64 = 256 << 10 // 256 KiB
	walZeroFillGrowthFactor       int64 = 4
	walZeroGuardBytes             int64 = 4 << 10 // 4 KiB zero tail guard when a frame fills maxSegmentBytes

	walFormatVersion byte = 1

	walFrameKindBatch             byte = 0x01
	walFrameKindCompactCheckpoint byte = 0x02

	walFrameHeaderPrefixBytes = 4 + 1 + 1 + 4                 // magic + version + kind + payloadLen
	walFrameHeaderBytes       = walFrameHeaderPrefixBytes + 4 // prefix + header crc32 (IEEE)
	walFrameTrailerBytes      = 4                             // body crc32c
	walFrameMinBytes          = walFrameHeaderBytes + walFrameTrailerBytes

	walSegPrefix = "wal-"
	walSegSuffix = ".seg"
)

var (
	walMagic                = []byte{'S', 'K', 'W', 'L'}
	walCRC32CTable          = crc32.MakeTable(crc32.Castagnoli)
	zeroFillWALRangeFn      = zeroFillWALRange
	probeWALPwritev2DSyncFn = probeWALPwritev2DSync
	syncWALPreallocFn       = func(f dst.File) error { return f.Sync() }
)

// DiskWALOptions configures an on-disk segmented Safekeeper WALStore.
type DiskWALOptions struct {
	// MaxSegmentBytes controls the approximate byte size threshold at which the
	// active WAL segment rotates to a new numbered file. Defaults to 16 MiB
	// when <= 0.
	MaxSegmentBytes int64

	// DisableSync disables per-Save and per-Compact fsync calls when true.
	// By default (false), Save enforces Raft MustSync durability semantics
	// (calling file.Sync() when entries, snapshots, or HardState Term/Vote
	// change, while eliding fsync on commit-index-only HardState updates),
	// CompactCheckpoint calls file.Sync(), and segment creation, rotation,
	// and deletion fsync the parent directory.
	DisableSync bool

	// World optionally selects the dst.World (filesystem, synchronization) used
	// by the WAL store. When nil, dst.Or(nil) resolves to the real OS World in
	// production and the active simulated World under dsttest.
	World *dst.World
}

type diskWALSegment struct {
	seq           uint64
	path          string
	maxEntryIndex uint64
}

// DiskWALStore is a crash-safe, fsync-batched, segmented on-disk WALStore with
// atomic single-frame CRC32C batch persistence, torn-tail recovery, and
// checkpoint-guarded segment compaction.
type DiskWALStore struct {
	dir             string
	maxSegmentBytes int64
	disableSync     bool
	world           *dst.World
	fs              dst.FS

	mu                     dst.Mutex
	closed                 bool
	poisoned               error
	lockFile               dst.File
	segments               []*diskWALSegment
	lastSeq                uint64
	activeFile             dst.File
	activeSize             int64
	activePreallocSize     int64
	activePreallocDisabled bool
	activeUseDSync         bool
	activeDSyncProbed      bool
	activeTruncateUnsynced bool
	deferredCommitFrame    []byte
	latestHS               []byte
	hasHS                  bool
	lastHSTerm             uint64
	lastHSVote             uint64
	lastHSCommit           uint64
	latestSnap             []byte
	latestSnapIndex        uint64
	lastCheckpointValid    bool
	lastCheckpointUpTo     uint64
	lastCheckpointHS       []byte
	lastCheckpointSnap     []byte
	pendingCompactDirSync  bool
	unsynced               bool
	fsyncCount             atomic.Int64
}

// FsyncCount returns the number of successful WAL segment durability syscalls
// (fdatasync on preallocated Linux segments or fsync via os.File.Sync)
// performed during steady-state operations after open.
// Always 0 when DisableSync is true.
func (s *DiskWALStore) FsyncCount() int64 {
	return s.fsyncCount.Load()
}

var (
	_ WALStore            = (*DiskWALStore)(nil)
	_ CompactableWALStore = (*DiskWALStore)(nil)
)

func ensureDirDurable(w *dst.World, dir string, disableSync bool) error {
	fsys := w.FS()
	cleanDir := filepath.Clean(dir)
	var toSync []string
	cur := cleanDir
	for {
		if _, err := fsys.Stat(cur); err == nil {
			break
		} else if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("safekeeper diskwal: stat %q: %w", cur, err)
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		toSync = append(toSync, parent)
		cur = parent
	}
	if err := fsys.MkdirAll(cleanDir, 0o755); err != nil {
		return fmt.Errorf("safekeeper diskwal: mkdir %q: %w", cleanDir, err)
	}
	if !disableSync {
		if err := syncDirW(w, cleanDir); err != nil {
			return fmt.Errorf("safekeeper diskwal: sync dir %q: %w", cleanDir, err)
		}
		parent := filepath.Dir(cleanDir)
		if parent != cleanDir {
			if err := syncDirW(w, parent); err != nil {
				return fmt.Errorf("safekeeper diskwal: sync parent dir %q: %w", parent, err)
			}
		}
		for _, p := range toSync {
			if p == parent {
				continue
			}
			if err := syncDirW(w, p); err != nil {
				return fmt.Errorf("safekeeper diskwal: sync ancestor dir %q: %w", p, err)
			}
		}
	}
	return nil
}

// OpenDiskWALStore opens or creates a segmented DiskWALStore in dir, acquiring
// an exclusive directory lock, validating all persisted segments, and
// truncating any torn trailing frame at EOF of the last segment. Corrupt or
// truncated frames in earlier segments, missing interior segments, or corrupt
// frames followed by further bytes fail closed with ErrCorruptWAL.
func OpenDiskWALStore(dir string, opts DiskWALOptions) (*DiskWALStore, error) {
	if strings.TrimSpace(dir) == "" {
		return nil, fmt.Errorf("%w: disk WAL dir is empty", virtuallog.ErrInvalidConfig)
	}
	w := dst.Or(opts.World)
	fsys := w.FS()
	if err := ensureDirDurable(w, dir, opts.DisableSync); err != nil {
		return nil, err
	}

	lockFile, err := lockWALDir(w, dir)
	if err != nil {
		return nil, err
	}
	releaseLockOnErr := true
	defer func() {
		if releaseLockOnErr {
			_ = unlockWALDir(lockFile)
		}
	}()

	maxSeg := opts.MaxSegmentBytes
	if maxSeg <= 0 {
		maxSeg = defaultDiskWALMaxSegmentBytes
	}

	s := &DiskWALStore{
		dir:             dir,
		maxSegmentBytes: maxSeg,
		disableSync:     opts.DisableSync,
		world:           w,
		fs:              fsys,
		lockFile:        lockFile,
	}

	segs, err := discoverWALSegments(fsys, dir)
	if err != nil {
		return nil, err
	}

	if len(segs) == 0 {
		if err := s.rotateLocked(); err != nil {
			return nil, err
		}
		releaseLockOnErr = false
		return s, nil
	}

	acc := newWALReplayAcc()
	var lastValidSize int64
	var scanSynced bool
	for i, seg := range segs {
		isFirst := i == 0
		isLast := i == len(segs)-1
		validSize, maxIdx, didSync, err := scanSegmentFileWithLimit(fsys, seg.path, seg.seq, isFirst, isLast, isLast, s.disableSync, -1, acc)
		if err != nil {
			return nil, err
		}
		seg.maxEntryIndex = maxIdx
		if isLast {
			lastValidSize = validSize
			scanSynced = didSync
		}
	}
	if len(segs) > 0 && segs[0].seq > 1 && acc.snap == nil && acc.hs == nil {
		return nil, fmt.Errorf("%w: compacted WAL base segment %q contains no checkpoint state", ErrCorruptWAL, segs[0].path)
	}
	if _, err := acc.toWALState(); err != nil {
		return nil, err
	}

	lastSeg := segs[len(segs)-1]
	f, err := fsys.OpenFile(lastSeg.path, os.O_WRONLY, 0o644)
	if err != nil {
		return nil, fmt.Errorf("safekeeper diskwal: open active segment %q: %w", lastSeg.path, err)
	}
	prefixSynced := lastValidSize == 0 || scanSynced
	var preallocSize int64
	var preallocDisabled bool
	var useDSync bool
	var dsyncProbed bool
	var truncUnsynced bool
	if !s.disableSync && lastValidSize < s.maxSegmentBytes {
		target := reopenWALZeroFillTarget(lastValidSize, s.maxSegmentBytes)
		written, zErr := zeroFillWALRangeFn(s.world, f, lastValidSize, target)
		if zErr != nil {
			if isWALSpaceExhaustedErr(zErr) {
				if truncErr := f.Truncate(lastValidSize); truncErr != nil {
					_ = f.Close()
					return nil, fmt.Errorf("safekeeper diskwal: rollback preallocated active segment %q: %w", lastSeg.path, truncErr)
				}
				preallocDisabled = true
				truncUnsynced = true
			} else {
				_ = f.Truncate(lastValidSize)
				_ = f.Close()
				return nil, fmt.Errorf("safekeeper diskwal: preallocate active segment %q: %w", lastSeg.path, zErr)
			}
		} else if written {
			if syncErr := syncWALPreallocFn(f); syncErr != nil {
				if !prefixSynced {
					// Whole-file f.Sync() failed while the reopened non-empty
					// segment prefix was not yet synced; never swallow ENOSPC/EDQUOT.
					_ = f.Truncate(lastValidSize)
					_ = f.Close()
					return nil, fmt.Errorf("safekeeper diskwal: sync preallocated active segment %q: %w", lastSeg.path, syncErr)
				}
				if isWALSpaceExhaustedErr(syncErr) {
					if truncErr := f.Truncate(lastValidSize); truncErr != nil {
						_ = f.Close()
						return nil, fmt.Errorf("safekeeper diskwal: rollback preallocated active segment %q: %w", lastSeg.path, truncErr)
					}
					preallocDisabled = true
					truncUnsynced = true
				} else {
					_ = f.Truncate(lastValidSize)
					_ = f.Close()
					return nil, fmt.Errorf("safekeeper diskwal: sync preallocated active segment %q: %w", lastSeg.path, syncErr)
				}
			} else {
				prefixSynced = true
				preallocSize = target
				if target > lastValidSize {
					supported, probeErr := probeWALPwritev2DSyncFn(s.world, f, lastValidSize)
					if probeErr != nil {
						_ = f.Close()
						return nil, fmt.Errorf("safekeeper diskwal: probe RWF_DSYNC active segment %q: %w", lastSeg.path, probeErr)
					}
					useDSync = supported
					dsyncProbed = true
				}
			}
		}
	}
	if _, err := f.Seek(lastValidSize, io.SeekStart); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("safekeeper diskwal: seek active segment %q: %w", lastSeg.path, err)
	}

	s.segments = segs
	s.lastSeq = lastSeg.seq
	s.activeFile = f
	s.activeSize = lastValidSize
	s.activePreallocSize = preallocSize
	s.activePreallocDisabled = preallocDisabled
	s.activeUseDSync = useDSync
	s.activeDSyncProbed = dsyncProbed
	s.activeTruncateUnsynced = truncUnsynced
	s.unsynced = !s.disableSync && lastValidSize > 0 && !prefixSynced
	s.latestHS = append([]byte(nil), acc.hsRaw...)
	if acc.hs != nil && !raft.IsEmptyHardState(acc.hs) {
		s.hasHS = true
		s.lastHSTerm = acc.hs.GetTerm()
		s.lastHSVote = acc.hs.GetVote()
		s.lastHSCommit = acc.hs.GetCommit()
	}
	s.latestSnap = append([]byte(nil), acc.snapRaw...)
	if acc.snap != nil {
		s.latestSnapIndex = acc.snap.GetMetadata().GetIndex()
	}
	releaseLockOnErr = false
	return s, nil
}

// Save atomically persists hs, snap, and entries in a single CRC32C-checksummed
// batch frame. Following Raft MustSync durability semantics, os.File.Sync() is
// executed only when entries, snapshot, or HardState Term/Vote changed; identical
// HardState-only calls are a no-op and commit-index-only HardState updates write
// to the OS page cache without calling os.File.Sync().
func (s *DiskWALStore) Save(hs *raftpb.HardState, snap *raftpb.Snapshot, entries []*raftpb.Entry) error {
	hasSnap := !raft.IsEmptySnap(snap)
	hasEntries := len(entries) > 0
	hasNewHS := !raft.IsEmptyHardState(hs)

	if !hasSnap && !hasEntries && !hasNewHS {
		return nil
	}

	// Fast no-op check for identical HardState-only updates before marshaling.
	if !hasSnap && !hasEntries && hasNewHS {
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return virtuallog.ErrClosed
		}
		if s.poisoned != nil {
			err := s.poisoned
			s.mu.Unlock()
			return err
		}
		if s.hasHS &&
			hs.GetTerm() == s.lastHSTerm &&
			hs.GetVote() == s.lastHSVote &&
			hs.GetCommit() == s.lastHSCommit {
			s.mu.Unlock()
			return nil
		}
		s.mu.Unlock()
	}

	var snapIdx uint64
	if hasSnap {
		snapIdx = snap.GetMetadata().GetIndex()
	}
	frame, hsRaw, snapRaw, batchMaxEntryIdx, err := encodeBatchWALFrame(hs, hasNewHS, snap, hasSnap, entries)
	if err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return virtuallog.ErrClosed
	}
	if s.poisoned != nil {
		return s.poisoned
	}

	if !hasSnap && !hasEntries && hasNewHS &&
		s.hasHS &&
		hs.GetTerm() == s.lastHSTerm &&
		hs.GetVote() == s.lastHSVote &&
		hs.GetCommit() == s.lastHSCommit {
		return nil
	}

	mustSync := hasSnap || hasEntries || !s.hasHS ||
		(hasNewHS && (hs.GetTerm() != s.lastHSTerm || hs.GetVote() != s.lastHSVote))

	// Never let an unsynced commit-only HardState consume the trailing zero
	// guard of a preallocated segment or force a synchronous rotation/growth.
	// Defer it in memory until the next synced append, compaction, or Close().
	if !mustSync && !s.disableSync &&
		((s.activePreallocSize > 0 && s.activeSize+int64(len(frame)) >= s.activePreallocSize) ||
			(s.activeSize > 0 && s.activeSize+int64(len(frame)) > s.maxSegmentBytes)) {
		s.deferredCommitFrame = frame
		if len(hsRaw) > 0 {
			s.latestHS = bytes.Clone(hsRaw)
			s.hasHS = true
			s.lastHSTerm = hs.GetTerm()
			s.lastHSVote = hs.GetVote()
			s.lastHSCommit = hs.GetCommit()
		}
		s.lastCheckpointValid = false
		return nil
	}

	writeBuf := frame
	if mustSync && len(s.deferredCommitFrame) > 0 && !hasNewHS {
		writeBuf = make([]byte, len(s.deferredCommitFrame)+len(frame))
		copy(writeBuf, s.deferredCommitFrame)
		copy(writeBuf[len(s.deferredCommitFrame):], frame)
	}

	if s.activeFile == nil || (s.activeSize > 0 && s.activeSize+int64(len(writeBuf)) > s.maxSegmentBytes) {
		if err := s.rotateLocked(); err != nil {
			return err
		}
	}

	if err := s.appendFrameLocked(writeBuf, mustSync); err != nil {
		return err
	}
	if mustSync || hasNewHS {
		s.deferredCommitFrame = nil
	}

	activeSeg := s.segments[len(s.segments)-1]
	if batchMaxEntryIdx > activeSeg.maxEntryIndex {
		activeSeg.maxEntryIndex = batchMaxEntryIdx
	}
	if len(snapRaw) > 0 {
		s.latestSnap = bytes.Clone(snapRaw)
		s.latestSnapIndex = snapIdx
	}
	if len(hsRaw) > 0 {
		s.latestHS = bytes.Clone(hsRaw)
		s.hasHS = true
		s.lastHSTerm = hs.GetTerm()
		s.lastHSVote = hs.GetVote()
		s.lastHSCommit = hs.GetCommit()
	}
	s.lastCheckpointValid = false
	return nil
}

// Load reconstructs the full persisted WALState by replaying all on-disk
// segments in sequence order. Load works both on an already-open DiskWALStore
// (e.g., KillNode -> RestartNode) and after Close() -> OpenDiskWALStore.
func (s *DiskWALStore) Load() (WALState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return WALState{}, virtuallog.ErrClosed
	}

	acc := newWALReplayAcc()
	for i, seg := range s.segments {
		isFirst := i == 0
		isLast := i == len(s.segments)-1
		maxBytes := int64(-1)
		if isLast && s.activeFile != nil {
			maxBytes = s.activeSize
		}
		// Load on an already-open DiskWALStore is strictly read-only: never
		// truncate or mutate the active segment behind activeFile/activeSize.
		_, maxIdx, _, err := scanSegmentFileWithLimit(s.fs, seg.path, seg.seq, isFirst, isLast, false, s.disableSync, maxBytes, acc)
		if err != nil {
			return WALState{}, err
		}
		seg.maxEntryIndex = maxIdx
	}

	if len(s.segments) > 0 && s.segments[0].seq > 1 && acc.snap == nil && acc.hs == nil {
		return WALState{}, fmt.Errorf("%w: compacted WAL base segment %q contains no checkpoint state", ErrCorruptWAL, s.segments[0].path)
	}
	st, err := acc.toWALState()
	if err != nil {
		return WALState{}, err
	}
	if len(s.deferredCommitFrame) > 0 && len(s.latestHS) > 0 {
		hs := &raftpb.HardState{}
		if err := proto.Unmarshal(s.latestHS, hs); err != nil {
			return WALState{}, fmt.Errorf("%w: unmarshal deferred hardstate: %v", ErrCorruptWAL, err)
		}
		st.HardState = hs
	} else {
		s.latestHS = append([]byte(nil), acc.hsRaw...)
		if acc.hs != nil && !raft.IsEmptyHardState(acc.hs) {
			s.hasHS = true
			s.lastHSTerm = acc.hs.GetTerm()
			s.lastHSVote = acc.hs.GetVote()
			s.lastHSCommit = acc.hs.GetCommit()
		} else {
			s.hasHS = false
			s.lastHSTerm = 0
			s.lastHSVote = 0
			s.lastHSCommit = 0
		}
	}
	s.latestSnap = append([]byte(nil), acc.snapRaw...)
	if acc.snap != nil {
		s.latestSnapIndex = acc.snap.GetMetadata().GetIndex()
	} else {
		s.latestSnapIndex = 0
	}
	return st, nil
}

// SaveCompactSnapshot atomically persists a locally created compaction snapshot
// and HardState using a CompactCheckpoint frame so replay discards only entries
// <= snap.Metadata.Index while preserving valid retained entries > snapIdx.
func (s *DiskWALStore) SaveCompactSnapshot(hs *raftpb.HardState, snap *raftpb.Snapshot) error {
	var hsRaw []byte
	var snapRaw []byte
	var snapIdx uint64

	if !raft.IsEmptySnap(snap) {
		raw, err := proto.Marshal(snap)
		if err != nil {
			return fmt.Errorf("safekeeper diskwal: marshal compact snapshot: %w", err)
		}
		snapRaw = raw
		snapIdx = snap.GetMetadata().GetIndex()
	}
	if !raft.IsEmptyHardState(hs) {
		raw, err := proto.Marshal(hs)
		if err != nil {
			return fmt.Errorf("safekeeper diskwal: marshal compact hardstate: %w", err)
		}
		hsRaw = raw
	}
	if len(hsRaw) == 0 && len(snapRaw) == 0 {
		return nil
	}

	payload, err := encodeCompactCheckpointPayload(snapIdx, hsRaw, snapRaw)
	if err != nil {
		return err
	}
	frame, err := encodeWALFrame(walFrameKindCompactCheckpoint, payload)
	if err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return virtuallog.ErrClosed
	}
	if s.poisoned != nil {
		return s.poisoned
	}

	writeBuf := frame
	if len(s.deferredCommitFrame) > 0 && len(hsRaw) == 0 {
		writeBuf = make([]byte, len(s.deferredCommitFrame)+len(frame))
		copy(writeBuf, s.deferredCommitFrame)
		copy(writeBuf[len(s.deferredCommitFrame):], frame)
	}

	if s.activeFile == nil || (s.activeSize > 0 && s.activeSize+int64(len(writeBuf)) > s.maxSegmentBytes) {
		if err := s.rotateLocked(); err != nil {
			return err
		}
	}
	if err := s.appendFrameLocked(writeBuf, true); err != nil {
		return err
	}
	s.deferredCommitFrame = nil
	if len(snapRaw) > 0 {
		s.latestSnap = snapRaw
		s.latestSnapIndex = snapIdx
	}
	if len(hsRaw) > 0 {
		s.latestHS = hsRaw
		s.hasHS = true
		s.lastHSTerm = hs.GetTerm()
		s.lastHSVote = hs.GetVote()
		s.lastHSCommit = hs.GetCommit()
	}
	s.lastCheckpointValid = false
	return nil
}

// Compact durably writes a CompactCheckpoint frame carrying the latest
// HardState and Snapshot into a fresh active segment (fsync'd + dir-synced)
// BEFORE unlinking older segments whose maxEntryIndex <= upToIndex.
// Rejects upToIndex > saved snapshot index so entries not covered by a
// persisted snapshot are never discarded.
func (s *DiskWALStore) Compact(upToIndex uint64) error {
	if upToIndex == 0 {
		return nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return virtuallog.ErrClosed
	}
	if s.poisoned != nil {
		return s.poisoned
	}
	if upToIndex > s.latestSnapIndex {
		return fmt.Errorf("%w: cannot compact index %d beyond saved snapshot index %d",
			virtuallog.ErrInvalidConfig, upToIndex, s.latestSnapIndex)
	}

	alreadyCheckpointed := s.lastCheckpointValid &&
		s.lastCheckpointUpTo >= upToIndex &&
		bytes.Equal(s.lastCheckpointSnap, s.latestSnap) &&
		bytes.Equal(s.lastCheckpointHS, s.latestHS)

	if !alreadyCheckpointed {
		payload, err := encodeCompactCheckpointPayload(upToIndex, s.latestHS, s.latestSnap)
		if err != nil {
			return err
		}
		frame, err := encodeWALFrame(walFrameKindCompactCheckpoint, payload)
		if err != nil {
			return err
		}

		// Rotate to a fresh active segment ONLY when the current active segment
		// already has data (reusing an empty active segment prevents leaving a
		// 0-byte interior segment behind while still placing the checkpoint in a
		// segment that will never be unlinked).
		if s.activeFile == nil || s.activeSize > 0 {
			if err := s.rotateLocked(); err != nil {
				return err
			}
		}
		if err := s.appendFrameLocked(frame, true); err != nil {
			return err
		}
		s.deferredCommitFrame = nil

		s.lastCheckpointValid = true
		s.lastCheckpointUpTo = upToIndex
		s.lastCheckpointHS = append([]byte(nil), s.latestHS...)
		s.lastCheckpointSnap = append([]byte(nil), s.latestSnap...)
	}

	if s.pendingCompactDirSync && !s.disableSync {
		if err := compactSyncDirW(s.world, s.dir); err != nil {
			return fmt.Errorf("safekeeper diskwal: sync dir after compact: %w", err)
		}
		s.pendingCompactDirSync = false
	}

	// Only unlink a contiguous oldest prefix of superseded segments so a later
	// segment carrying a Raft term-conflict suffix truncation is never removed
	// while an earlier segment containing overwritten entries still exists.
	// Sync the directory after each unlink when !disableSync so an out-of-order
	// directory writeback or crash cannot persist a later unlink without an
	// earlier one, which would leave a gap and fail reopen with ErrCorruptWAL.
	removeCount := 0
	for i := 0; i < len(s.segments)-1; i++ {
		if s.segments[i].maxEntryIndex > upToIndex {
			break
		}
		if err := s.fs.Remove(s.segments[i].path); err != nil && !errors.Is(err, os.ErrNotExist) {
			s.segments = s.segments[removeCount:]
			return fmt.Errorf("safekeeper diskwal: remove compacted segment %q: %w", s.segments[0].path, err)
		}
		removeCount++
		if !s.disableSync {
			if err := compactSyncDirW(s.world, s.dir); err != nil {
				s.segments = s.segments[removeCount:]
				s.pendingCompactDirSync = true
				return fmt.Errorf("safekeeper diskwal: sync dir after compact: %w", err)
			}
		}
	}
	if removeCount > 0 {
		s.segments = s.segments[removeCount:]
		if s.disableSync {
			s.pendingCompactDirSync = true
		}
	}
	return nil
}

// Close flushes and closes the active WAL segment file and releases the
// exclusive directory lock. Calling Close more than once is safe and returns nil.
func (s *DiskWALStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true

	var firstErr error
	if len(s.deferredCommitFrame) > 0 {
		if s.poisoned != nil {
			firstErr = s.poisoned
		} else {
			deferred := s.deferredCommitFrame
			if s.activeFile == nil || (s.activeSize > 0 && s.activeSize+int64(len(deferred)) > s.maxSegmentBytes) {
				if err := s.rotateLocked(); err != nil && firstErr == nil {
					firstErr = err
				}
			}
			if firstErr == nil && s.activeFile != nil {
				if err := s.appendFrameLocked(deferred, true); err != nil && firstErr == nil {
					firstErr = err
				} else if err == nil {
					s.deferredCommitFrame = nil
				}
			}
		}
	}
	if f := s.activeFile; f != nil {
		activeSize := s.activeSize
		preallocSize := s.activePreallocSize
		truncateUnsynced := s.activeTruncateUnsynced
		s.activeFile = nil
		s.activePreallocSize = 0
		s.activePreallocDisabled = false
		s.activeUseDSync = false
		s.activeDSyncProbed = false
		s.activeTruncateUnsynced = false
		if preallocSize > activeSize {
			if err := f.Truncate(activeSize); err != nil && firstErr == nil {
				firstErr = err
			}
		}
		if !s.disableSync && (s.unsynced || truncateUnsynced) {
			if err := f.Sync(); err != nil && firstErr == nil {
				firstErr = err
			} else if err == nil {
				if s.unsynced {
					s.fsyncCount.Add(1)
					s.unsynced = false
				}
			}
		}
		if err := f.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if s.lockFile != nil {
		lf := s.lockFile
		s.lockFile = nil
		if err := unlockWALDir(lf); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (s *DiskWALStore) rollbackActiveLocked(cause error) {
	truncErr := s.activeFile.Truncate(s.activeSize)
	_, seekErr := s.activeFile.Seek(s.activeSize, io.SeekStart)
	s.activePreallocSize = 0
	s.activeUseDSync = false
	s.activeDSyncProbed = false
	s.activeTruncateUnsynced = true
	if truncErr != nil || seekErr != nil {
		s.poisoned = fmt.Errorf("safekeeper diskwal: poisoned after rollback failure (cause=%v, truncate=%v, seek=%v)", cause, truncErr, seekErr)
	}
}

type walPreallocState struct {
	preallocSize     int64
	preallocDisabled bool
	useDSync         bool
	dsyncProbed      bool
	truncateUnsynced bool
	unsynced         bool
}

func extendWALPrealloc(
	errPrefix string,
	w *dst.World,
	f dst.File,
	activeSize int64,
	endOffset int64,
	maxSegmentBytes int64,
	disableSync bool,
	st *walPreallocState,
) (poisonErr error, err error) {
	if disableSync || f == nil {
		return nil, nil
	}
	// For oversized appends exceeding maxSegmentBytes, truncate away any
	// preallocated zero tail back to activeSize and sync before writing via
	// full f.Sync(). Preserving physical EOF guarantees any partial/torn write
	// (including after 0, 1, 2, or 3 CRC trailer bytes) ends short of total
	// frame length and recovers cleanly while a complete corrupt frame at EOF
	// still fails closed.
	if endOffset > maxSegmentBytes {
		if st.preallocSize > activeSize || st.truncateUnsynced {
			wasUnsynced := st.unsynced
			if st.preallocSize > activeSize {
				if truncErr := f.Truncate(activeSize); truncErr != nil {
					st.preallocSize = 0
					st.useDSync = false
					st.dsyncProbed = false
					st.truncateUnsynced = true
					pErr := fmt.Errorf("%s: poisoned after truncating prealloc tail before oversized write: %w", errPrefix, truncErr)
					return pErr, pErr
				}
				st.preallocSize = 0
				st.useDSync = false
				st.dsyncProbed = false
				st.truncateUnsynced = true
			}
			if syncErr := syncWALPreallocFn(f); syncErr != nil {
				if wasUnsynced {
					pErr := fmt.Errorf("%s: poisoned after syncing truncated segment with unsynced prefix before oversized write: %w", errPrefix, syncErr)
					return pErr, pErr
				}
				return nil, fmt.Errorf("%s: sync truncated segment before oversized write: %w", errPrefix, syncErr)
			}
			st.truncateUnsynced = false
			st.unsynced = false
		}
		return nil, nil
	}
	if st.preallocDisabled {
		return nil, nil
	}
	// Reserve a non-empty zero guard past endOffset so torn-tail recovery
	// (frameEnd < len(data) && isAllZero(data[frameEnd:])) always distinguishes
	// a partial frame write into preallocated zeros from corruption at EOF.
	if endOffset > math.MaxInt64-1 {
		return nil, nil
	}
	required := endOffset + 1
	if required <= st.preallocSize {
		return nil, nil
	}
	fromOffset := activeSize
	if st.preallocSize > fromOffset {
		fromOffset = st.preallocSize
	}
	var target int64
	if required <= maxSegmentBytes {
		target = nextWALZeroFillTarget(st.preallocSize, required, maxSegmentBytes)
	} else if maxSegmentBytes <= math.MaxInt64-walZeroGuardBytes {
		target = maxSegmentBytes + walZeroGuardBytes
	} else {
		target = required
	}
	if target <= fromOffset {
		return nil, nil
	}

	written, zErr := zeroFillWALRangeFn(w, f, fromOffset, target)
	if zErr != nil {
		truncErr := f.Truncate(activeSize)
		st.preallocSize = 0
		st.useDSync = false
		st.dsyncProbed = false
		st.truncateUnsynced = true
		if truncErr != nil {
			pErr := fmt.Errorf("%s: poisoned after prealloc rollback failure (cause=%v, truncate=%v)", errPrefix, zErr, truncErr)
			return pErr, pErr
		}
		if isWALSpaceExhaustedErr(zErr) {
			st.preallocDisabled = true
			return nil, nil
		}
		return nil, fmt.Errorf("%s: extend preallocated segment: %w", errPrefix, zErr)
	}
	if !written {
		return nil, nil
	}

	wasUnsynced := st.unsynced
	if syncErr := syncWALPreallocFn(f); syncErr != nil {
		truncErr := f.Truncate(activeSize)
		st.preallocSize = 0
		st.useDSync = false
		st.dsyncProbed = false
		st.truncateUnsynced = true
		if wasUnsynced {
			// Whole-file f.Sync() failed while earlier acknowledged frames in
			// [0, activeSize) were unsynced; writeback of that prefix may have
			// failed. Never swallow ENOSPC/EDQUOT as a fallback — poison the
			// store so no subsequent retry can acknowledge durability.
			pErr := fmt.Errorf("%s: poisoned after prealloc sync failure with unsynced prefix (truncate=%v): %w", errPrefix, truncErr, syncErr)
			return pErr, pErr
		}
		if truncErr != nil {
			pErr := fmt.Errorf("%s: poisoned after prealloc rollback failure (cause=%v, truncate=%v)", errPrefix, syncErr, truncErr)
			return pErr, pErr
		}
		if isWALSpaceExhaustedErr(syncErr) {
			st.preallocDisabled = true
			return nil, nil
		}
		return nil, fmt.Errorf("%s: sync extended preallocated segment: %w", errPrefix, syncErr)
	}

	st.preallocSize = target
	st.truncateUnsynced = false
	st.unsynced = false
	if !st.dsyncProbed && target > fromOffset {
		supported, probeErr := probeWALPwritev2DSyncFn(w, f, fromOffset)
		if probeErr != nil {
			st.useDSync = false
			st.dsyncProbed = false
			return nil, fmt.Errorf("%s: probe RWF_DSYNC: %w", errPrefix, probeErr)
		}
		st.useDSync = supported
		st.dsyncProbed = true
	}
	return nil, nil
}

func (s *DiskWALStore) ensurePreallocLocked(endOffset int64) error {
	st := walPreallocState{
		preallocSize:     s.activePreallocSize,
		preallocDisabled: s.activePreallocDisabled,
		useDSync:         s.activeUseDSync,
		dsyncProbed:      s.activeDSyncProbed,
		truncateUnsynced: s.activeTruncateUnsynced,
		unsynced:         s.unsynced,
	}
	poisonErr, err := extendWALPrealloc("safekeeper diskwal", s.world, s.activeFile, s.activeSize, endOffset, s.maxSegmentBytes, s.disableSync, &st)
	s.activePreallocSize = st.preallocSize
	s.activePreallocDisabled = st.preallocDisabled
	s.activeUseDSync = st.useDSync
	s.activeDSyncProbed = st.dsyncProbed
	s.activeTruncateUnsynced = st.truncateUnsynced
	s.unsynced = st.unsynced
	if poisonErr != nil {
		s.poisoned = poisonErr
	}
	return err
}

func (s *DiskWALStore) appendFrameLocked(frame []byte, mustSync bool) error {
	startOff := s.activeSize
	endOffset := startOff + int64(len(frame))
	if mustSync {
		if err := s.ensurePreallocLocked(endOffset); err != nil {
			return err
		}
	}
	useDataSync := endOffset < s.activePreallocSize
	// Linux pwritev2(RWF_DSYNC) only flushes [startOff, endOffset) via
	// vfs_fsync_range. Bypass it whenever earlier frames in [0, startOff) are
	// unsynced so full-file fdatasync/fsync flushes prior dirty pages before
	// clearing s.unsynced.
	useDSync := useDataSync && s.activeUseDSync && !s.unsynced
	if err := writeAndSyncWALFrameAt(s.world, s.activeFile, frame, startOff, mustSync, s.disableSync, useDataSync, useDSync); err != nil {
		s.rollbackActiveLocked(err)
		return fmt.Errorf("safekeeper diskwal: write frame: %w", err)
	}
	if mustSync && !s.disableSync {
		s.fsyncCount.Add(1)
		s.unsynced = false
		if !useDataSync {
			s.activeTruncateUnsynced = false
		}
	} else {
		s.unsynced = true
		if endOffset > s.activePreallocSize {
			s.activeTruncateUnsynced = true
		}
	}
	s.activeSize = endOffset
	return nil
}

func (s *DiskWALStore) rotateLocked() error {
	if s.activeFile != nil {
		if s.activePreallocSize > s.activeSize {
			if err := s.activeFile.Truncate(s.activeSize); err != nil {
				return fmt.Errorf("safekeeper diskwal: truncate closing segment: %w", err)
			}
			s.activePreallocSize = 0
			s.activeUseDSync = false
			s.activeDSyncProbed = false
			s.activeTruncateUnsynced = true
		}
		if !s.disableSync && (s.unsynced || s.activeTruncateUnsynced) {
			if err := s.activeFile.Sync(); err != nil {
				return fmt.Errorf("safekeeper diskwal: sync closing segment: %w", err)
			}
			if s.unsynced {
				s.fsyncCount.Add(1)
				s.unsynced = false
			}
			s.activeTruncateUnsynced = false
		}
		f := s.activeFile
		s.activeFile = nil
		s.activeSize = 0
		s.activePreallocSize = 0
		s.activePreallocDisabled = false
		s.activeUseDSync = false
		s.activeDSyncProbed = false
		s.activeTruncateUnsynced = false
		s.unsynced = false
		if err := f.Close(); err != nil {
			return fmt.Errorf("safekeeper diskwal: close rotating segment: %w", err)
		}
	}

	nextSeq := s.lastSeq + 1
	path := filepath.Join(s.dir, segmentFilename(nextSeq))
	f, err := s.fs.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("safekeeper diskwal: create segment %q: %w", path, err)
	}
	var preallocSize int64
	var preallocDisabled bool
	var useDSync bool
	var dsyncProbed bool
	var truncUnsynced bool
	if !s.disableSync {
		target := nextWALZeroFillTarget(0, 0, s.maxSegmentBytes)
		written, err := zeroFillWALRangeFn(s.world, f, 0, target)
		if err == nil && written {
			err = syncWALPreallocFn(f)
		}
		if err != nil {
			if isWALSpaceExhaustedErr(err) {
				if truncErr := f.Truncate(0); truncErr != nil {
					_ = f.Close()
					if rmErr := s.fs.Remove(path); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
						s.poisoned = fmt.Errorf("safekeeper diskwal: poisoned after failed rotation prealloc rollback cleanup %q: %v (truncate: %v, cause: %v)", path, rmErr, truncErr, err)
					}
					return fmt.Errorf("safekeeper diskwal: rollback preallocated segment %q: %w", path, truncErr)
				}
				preallocDisabled = true
				truncUnsynced = true
			} else {
				_ = f.Close()
				if rmErr := s.fs.Remove(path); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
					s.poisoned = fmt.Errorf("safekeeper diskwal: poisoned after failed rotation prealloc cleanup %q: %v (prealloc: %v)", path, rmErr, err)
				}
				return fmt.Errorf("safekeeper diskwal: preallocate segment %q: %w", path, err)
			}
		} else if written {
			preallocSize = target
			if target > 0 {
				supported, probeErr := probeWALPwritev2DSyncFn(s.world, f, 0)
				if probeErr != nil {
					_ = f.Close()
					if rmErr := s.fs.Remove(path); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
						s.poisoned = fmt.Errorf("safekeeper diskwal: poisoned after failed rotation probe cleanup %q: %v (probe: %v)", path, rmErr, probeErr)
					}
					return fmt.Errorf("safekeeper diskwal: probe RWF_DSYNC for segment %q: %w", path, probeErr)
				}
				useDSync = supported
				dsyncProbed = true
			}
		}
		if err := syncDirW(s.world, s.dir); err != nil {
			_ = f.Close()
			if rmErr := s.fs.Remove(path); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
				s.poisoned = fmt.Errorf("safekeeper diskwal: poisoned after failed rotation cleanup %q: %v (dir sync: %v)", path, rmErr, err)
			}
			return fmt.Errorf("safekeeper diskwal: sync dir for segment %q: %w", path, err)
		}
	}

	s.lastSeq = nextSeq
	s.activeFile = f
	s.activeSize = 0
	s.activePreallocSize = preallocSize
	s.activePreallocDisabled = preallocDisabled
	s.activeUseDSync = useDSync
	s.activeDSyncProbed = dsyncProbed
	s.activeTruncateUnsynced = truncUnsynced
	s.unsynced = false
	s.lastCheckpointValid = false
	s.segments = append(s.segments, &diskWALSegment{
		seq:  nextSeq,
		path: path,
	})
	return nil
}

func nextWALZeroFillTarget(curPrealloc, needed, maxSeg int64) int64 {
	if maxSeg <= 0 {
		return 0
	}
	target := curPrealloc
	if target <= 0 {
		target = initialWALZeroFillBytes
	} else if target > maxSeg/walZeroFillGrowthFactor {
		target = maxSeg
	} else {
		target *= walZeroFillGrowthFactor
		if target < initialWALZeroFillBytes {
			target = initialWALZeroFillBytes
		}
	}
	for target < needed && target < maxSeg {
		if target > maxSeg/walZeroFillGrowthFactor {
			target = maxSeg
			break
		}
		target *= walZeroFillGrowthFactor
	}
	if target > maxSeg {
		target = maxSeg
	}
	return target
}

func reopenWALZeroFillTarget(lastValidSize, maxSeg int64) int64 {
	if maxSeg <= 0 || lastValidSize >= maxSeg {
		return lastValidSize
	}
	target := initialWALZeroFillBytes
	if lastValidSize > 0 {
		if lastValidSize > maxSeg-initialWALZeroFillBytes {
			target = maxSeg
		} else if sum := lastValidSize + initialWALZeroFillBytes; sum > target {
			target = sum
		}
	}
	if target > maxSeg {
		target = maxSeg
	}
	return target
}

func segmentFilename(seq uint64) string {
	return fmt.Sprintf("%s%016d%s", walSegPrefix, seq, walSegSuffix)
}

func parseSegmentFilename(name string) (uint64, bool) {
	if !strings.HasPrefix(name, walSegPrefix) || !strings.HasSuffix(name, walSegSuffix) {
		return 0, false
	}
	numStr := name[len(walSegPrefix) : len(name)-len(walSegSuffix)]
	if len(numStr) != 16 {
		return 0, false
	}
	seq, err := strconv.ParseUint(numStr, 10, 64)
	if err != nil || seq == 0 || segmentFilename(seq) != name {
		return 0, false
	}
	return seq, true
}

func discoverWALSegments(fsys dst.FS, dir string) ([]*diskWALSegment, error) {
	entries, err := fsys.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("safekeeper diskwal: readdir %q: %w", dir, err)
	}
	var segs []*diskWALSegment
	for _, de := range entries {
		if de.IsDir() {
			continue
		}
		seq, ok := parseSegmentFilename(de.Name())
		if !ok {
			continue
		}
		segs = append(segs, &diskWALSegment{
			seq:  seq,
			path: filepath.Join(dir, de.Name()),
		})
	}
	slices.SortFunc(segs, func(a, b *diskWALSegment) int {
		if a.seq < b.seq {
			return -1
		}
		if a.seq > b.seq {
			return 1
		}
		return 0
	})
	// Prefix compaction may start at any positive sequence number, but interior
	// gaps indicate missing WAL segments and must fail closed.
	for i := 1; i < len(segs); i++ {
		if segs[i].seq != segs[i-1].seq+1 {
			return nil, fmt.Errorf("%w: missing WAL segment(s) between %s and %s",
				ErrCorruptWAL, segmentFilename(segs[i-1].seq), segmentFilename(segs[i].seq))
		}
	}
	return segs, nil
}

func encodeWALFrame(kind byte, payload []byte) ([]byte, error) {
	if uint64(len(payload)) > math.MaxUint32 {
		return nil, fmt.Errorf("safekeeper diskwal: frame payload too large (%d bytes)", len(payload))
	}
	frame := make([]byte, walFrameHeaderBytes+len(payload)+walFrameTrailerBytes)
	copy(frame[0:4], walMagic)
	frame[4] = walFormatVersion
	frame[5] = kind
	binary.BigEndian.PutUint32(frame[6:10], uint32(len(payload)))
	hdrCRC := crc32.ChecksumIEEE(frame[0:walFrameHeaderPrefixBytes])
	binary.BigEndian.PutUint32(frame[walFrameHeaderPrefixBytes:walFrameHeaderBytes], hdrCRC)
	copy(frame[walFrameHeaderBytes:walFrameHeaderBytes+len(payload)], payload)
	bodyCRC := crc32.Checksum(frame[:walFrameHeaderBytes+len(payload)], walCRC32CTable)
	binary.BigEndian.PutUint32(frame[walFrameHeaderBytes+len(payload):], bodyCRC)
	return frame, nil
}

func encodeBatchWALFrame(
	hs *raftpb.HardState,
	hasNewHS bool,
	snap *raftpb.Snapshot,
	hasSnap bool,
	entries []*raftpb.Entry,
) (frame, hsRaw, snapRaw []byte, batchMaxEntryIdx uint64, err error) {
	return encodeBatchWALFrameWithHeader(walMagic, walFormatVersion, "", hs, hasNewHS, snap, hasSnap, entries)
}

func encodeBatchWALFrameWithHeader(
	magic []byte,
	version byte,
	groupKey string,
	hs *raftpb.HardState,
	hasNewHS bool,
	snap *raftpb.Snapshot,
	hasSnap bool,
	entries []*raftpb.Entry,
) (frame, hsRaw, snapRaw []byte, batchMaxEntryIdx uint64, err error) {
	errPrefix := "safekeeper diskwal"
	if len(groupKey) > 0 {
		errPrefix = "safekeeper groupwal"
	}

	var snapLen int
	if hasSnap {
		snapLen = proto.Size(snap)
		if uint64(snapLen) > math.MaxUint32 {
			return nil, nil, nil, 0, fmt.Errorf("%s: batch component exceeds uint32 length", errPrefix)
		}
	}
	var hsLen int
	if hasNewHS {
		hsLen = proto.Size(hs)
		if uint64(hsLen) > math.MaxUint32 {
			return nil, nil, nil, 0, fmt.Errorf("%s: batch component exceeds uint32 length", errPrefix)
		}
	}
	if uint64(len(entries)) > math.MaxUint32 {
		return nil, nil, nil, 0, fmt.Errorf("%s: batch component exceeds uint32 length", errPrefix)
	}

	var payloadLen uint64
	if len(groupKey) > 0 {
		payloadLen = 4 + uint64(len(groupKey))
	}
	payloadLen += 4 + uint64(snapLen) + 4 + uint64(hsLen) + 4

	var entryLensStack [64]int
	var entryLens []int
	if len(entries) <= len(entryLensStack) {
		entryLens = entryLensStack[:len(entries)]
	} else {
		entryLens = make([]int, len(entries))
	}
	for i, e := range entries {
		sz := proto.Size(e)
		if uint64(sz) > math.MaxUint32 {
			return nil, nil, nil, 0, fmt.Errorf("%s: entry exceeds uint32 length", errPrefix)
		}
		entryLens[i] = sz
		payloadLen += 4 + uint64(sz)
		if idx := e.GetIndex(); idx > batchMaxEntryIdx {
			batchMaxEntryIdx = idx
		}
	}
	if payloadLen > math.MaxUint32-walFrameMinBytes {
		return nil, nil, nil, 0, fmt.Errorf("%s: frame payload too large (%d bytes)", errPrefix, payloadLen)
	}

	totalLen := walFrameHeaderBytes + int(payloadLen) + walFrameTrailerBytes
	frame = make([]byte, walFrameHeaderBytes, totalLen)
	copy(frame[0:4], magic)
	frame[4] = version
	frame[5] = walFrameKindBatch
	binary.BigEndian.PutUint32(frame[6:10], uint32(payloadLen))
	hdrCRC := crc32.ChecksumIEEE(frame[0:walFrameHeaderPrefixBytes])
	binary.BigEndian.PutUint32(frame[walFrameHeaderPrefixBytes:walFrameHeaderBytes], hdrCRC)

	if len(groupKey) > 0 {
		frame = binary.BigEndian.AppendUint32(frame, uint32(len(groupKey)))
		frame = append(frame, groupKey...)
	}

	var mo proto.MarshalOptions
	frame = binary.BigEndian.AppendUint32(frame, uint32(snapLen))
	var snapStart, snapEnd int
	if hasSnap {
		snapStart = len(frame)
		frame, err = mo.MarshalAppend(frame, snap)
		if err != nil {
			return nil, nil, nil, 0, fmt.Errorf("%s: marshal snapshot: %w", errPrefix, err)
		}
		snapEnd = len(frame)
		if snapEnd-snapStart != snapLen {
			return nil, nil, nil, 0, fmt.Errorf("%s: snapshot marshal size mismatch (got %d, want %d)", errPrefix, snapEnd-snapStart, snapLen)
		}
	}

	frame = binary.BigEndian.AppendUint32(frame, uint32(hsLen))
	var hsStart, hsEnd int
	if hasNewHS {
		hsStart = len(frame)
		frame, err = mo.MarshalAppend(frame, hs)
		if err != nil {
			return nil, nil, nil, 0, fmt.Errorf("%s: marshal hardstate: %w", errPrefix, err)
		}
		hsEnd = len(frame)
		if hsEnd-hsStart != hsLen {
			return nil, nil, nil, 0, fmt.Errorf("%s: hardstate marshal size mismatch (got %d, want %d)", errPrefix, hsEnd-hsStart, hsLen)
		}
	}

	frame = binary.BigEndian.AppendUint32(frame, uint32(len(entries)))
	for i, e := range entries {
		wantLen := entryLens[i]
		frame = binary.BigEndian.AppendUint32(frame, uint32(wantLen))
		start := len(frame)
		frame, err = mo.MarshalAppend(frame, e)
		if err != nil {
			return nil, nil, nil, 0, fmt.Errorf("%s: marshal entry %d: %w", errPrefix, e.GetIndex(), err)
		}
		if len(frame)-start != wantLen {
			return nil, nil, nil, 0, fmt.Errorf("%s: entry %d marshal size mismatch (got %d, want %d)", errPrefix, e.GetIndex(), len(frame)-start, wantLen)
		}
	}

	if len(frame) != walFrameHeaderBytes+int(payloadLen) {
		return nil, nil, nil, 0, fmt.Errorf("%s: encoded payload size mismatch (got %d, want %d)", errPrefix, len(frame)-walFrameHeaderBytes, payloadLen)
	}

	bodyCRC := crc32.Checksum(frame, walCRC32CTable)
	frame = binary.BigEndian.AppendUint32(frame, bodyCRC)

	if hsEnd > hsStart {
		hsRaw = frame[hsStart:hsEnd]
	}
	if snapEnd > snapStart {
		snapRaw = frame[snapStart:snapEnd]
	}
	return frame, hsRaw, snapRaw, batchMaxEntryIdx, nil
}

func encodeCompactCheckpointPayload(compactedUpTo uint64, hsRaw, snapRaw []byte) ([]byte, error) {
	if uint64(len(snapRaw)) > math.MaxUint32 || uint64(len(hsRaw)) > math.MaxUint32 {
		return nil, errors.New("safekeeper diskwal: checkpoint component exceeds uint32 length")
	}
	buf := make([]byte, 8+4+len(snapRaw)+4+len(hsRaw))
	pos := 0
	binary.BigEndian.PutUint64(buf[pos:pos+8], compactedUpTo)
	pos += 8
	binary.BigEndian.PutUint32(buf[pos:pos+4], uint32(len(snapRaw)))
	pos += 4
	pos += copy(buf[pos:], snapRaw)
	binary.BigEndian.PutUint32(buf[pos:pos+4], uint32(len(hsRaw)))
	pos += 4
	copy(buf[pos:], hsRaw)
	return buf, nil
}

type decodedWALFrame struct {
	kind          byte
	compactedUpTo uint64
	hs            *raftpb.HardState
	hsRaw         []byte
	snap          *raftpb.Snapshot
	snapRaw       []byte
	entries       []*raftpb.Entry
}

func decodeWALPayload(kind byte, payload []byte) (decodedWALFrame, error) {
	pos := 0
	readU32 := func() (uint32, bool) {
		if len(payload)-pos < 4 {
			return 0, false
		}
		v := binary.BigEndian.Uint32(payload[pos : pos+4])
		pos += 4
		return v, true
	}
	readBytes := func(n uint32) ([]byte, bool) {
		if uint64(len(payload)-pos) < uint64(n) {
			return nil, false
		}
		b := payload[pos : pos+int(n)]
		pos += int(n)
		return b, true
	}

	out := decodedWALFrame{kind: kind}
	switch kind {
	case walFrameKindCompactCheckpoint:
		if len(payload)-pos < 8 {
			return decodedWALFrame{}, fmt.Errorf("%w: truncated compact checkpoint", ErrCorruptWAL)
		}
		out.compactedUpTo = binary.BigEndian.Uint64(payload[pos : pos+8])
		pos += 8

		snapLen, ok := readU32()
		if !ok {
			return decodedWALFrame{}, fmt.Errorf("%w: truncated checkpoint snapshot length", ErrCorruptWAL)
		}
		snapRaw, ok := readBytes(snapLen)
		if !ok {
			return decodedWALFrame{}, fmt.Errorf("%w: truncated checkpoint snapshot", ErrCorruptWAL)
		}
		hsLen, ok := readU32()
		if !ok {
			return decodedWALFrame{}, fmt.Errorf("%w: truncated checkpoint hardstate length", ErrCorruptWAL)
		}
		hsRaw, ok := readBytes(hsLen)
		if !ok {
			return decodedWALFrame{}, fmt.Errorf("%w: truncated checkpoint hardstate", ErrCorruptWAL)
		}
		if pos != len(payload) {
			return decodedWALFrame{}, fmt.Errorf("%w: trailing bytes in compact checkpoint payload", ErrCorruptWAL)
		}
		if len(snapRaw) > 0 {
			snap := &raftpb.Snapshot{}
			if err := proto.Unmarshal(snapRaw, snap); err != nil {
				return decodedWALFrame{}, fmt.Errorf("%w: unmarshal checkpoint snapshot: %v", ErrCorruptWAL, err)
			}
			out.snap = snap
			out.snapRaw = append([]byte(nil), snapRaw...)
		}
		if len(hsRaw) > 0 {
			hs := &raftpb.HardState{}
			if err := proto.Unmarshal(hsRaw, hs); err != nil {
				return decodedWALFrame{}, fmt.Errorf("%w: unmarshal checkpoint hardstate: %v", ErrCorruptWAL, err)
			}
			out.hs = hs
			out.hsRaw = append([]byte(nil), hsRaw...)
		}
		return out, nil

	case walFrameKindBatch:
		snapLen, ok := readU32()
		if !ok {
			return decodedWALFrame{}, fmt.Errorf("%w: truncated batch snapshot length", ErrCorruptWAL)
		}
		snapRaw, ok := readBytes(snapLen)
		if !ok {
			return decodedWALFrame{}, fmt.Errorf("%w: truncated batch snapshot", ErrCorruptWAL)
		}
		hsLen, ok := readU32()
		if !ok {
			return decodedWALFrame{}, fmt.Errorf("%w: truncated batch hardstate length", ErrCorruptWAL)
		}
		hsRaw, ok := readBytes(hsLen)
		if !ok {
			return decodedWALFrame{}, fmt.Errorf("%w: truncated batch hardstate", ErrCorruptWAL)
		}
		entryCount, ok := readU32()
		if !ok {
			return decodedWALFrame{}, fmt.Errorf("%w: truncated batch entry count", ErrCorruptWAL)
		}
		if uint64(entryCount)*4 > uint64(len(payload)-pos) {
			return decodedWALFrame{}, fmt.Errorf("%w: impossible batch entry count %d", ErrCorruptWAL, entryCount)
		}
		entries := make([]*raftpb.Entry, 0, entryCount)
		for i := uint32(0); i < entryCount; i++ {
			eLen, ok := readU32()
			if !ok {
				return decodedWALFrame{}, fmt.Errorf("%w: truncated batch entry length", ErrCorruptWAL)
			}
			eRaw, ok := readBytes(eLen)
			if !ok {
				return decodedWALFrame{}, fmt.Errorf("%w: truncated batch entry payload", ErrCorruptWAL)
			}
			e := &raftpb.Entry{}
			if err := proto.Unmarshal(eRaw, e); err != nil {
				return decodedWALFrame{}, fmt.Errorf("%w: unmarshal batch entry: %v", ErrCorruptWAL, err)
			}
			entries = append(entries, e)
		}
		if pos != len(payload) {
			return decodedWALFrame{}, fmt.Errorf("%w: trailing bytes in batch payload", ErrCorruptWAL)
		}
		if len(snapRaw) > 0 {
			snap := &raftpb.Snapshot{}
			if err := proto.Unmarshal(snapRaw, snap); err != nil {
				return decodedWALFrame{}, fmt.Errorf("%w: unmarshal batch snapshot: %v", ErrCorruptWAL, err)
			}
			out.snap = snap
			out.snapRaw = append([]byte(nil), snapRaw...)
		}
		if len(hsRaw) > 0 {
			hs := &raftpb.HardState{}
			if err := proto.Unmarshal(hsRaw, hs); err != nil {
				return decodedWALFrame{}, fmt.Errorf("%w: unmarshal batch hardstate: %v", ErrCorruptWAL, err)
			}
			out.hs = hs
			out.hsRaw = append([]byte(nil), hsRaw...)
		}
		out.entries = entries
		return out, nil

	default:
		return decodedWALFrame{}, fmt.Errorf("%w: unknown frame kind 0x%02x", ErrCorruptWAL, kind)
	}
}

type walReplayAcc struct {
	hs       *raftpb.HardState
	hsRaw    []byte
	snap     *raftpb.Snapshot
	snapRaw  []byte
	entries  map[uint64]*raftpb.Entry
	maxIndex uint64
}

func newWALReplayAcc() *walReplayAcc {
	return &walReplayAcc{
		entries: make(map[uint64]*raftpb.Entry),
	}
}

func (a *walReplayAcc) apply(frame decodedWALFrame) {
	if frame.snap != nil && !raft.IsEmptySnap(frame.snap) {
		a.snap = frame.snap
		a.snapRaw = frame.snapRaw
		snapIdx := frame.snap.GetMetadata().GetIndex()
		if frame.kind == walFrameKindBatch {
			// Remote snapshot installation (Save from Raft Ready) replaces the
			// entire prior log, discarding any divergent uncommitted suffix
			// above snapIdx—mirroring raft.MemoryStorage.ApplySnapshot.
			clear(a.entries)
			a.maxIndex = snapIdx
		} else {
			// Local compaction checkpoint drops only entries <= snapIdx while
			// preserving valid retained entries strictly after snapIdx.
			for idx := range a.entries {
				if idx <= snapIdx {
					delete(a.entries, idx)
				}
			}
			if snapIdx > a.maxIndex {
				a.maxIndex = snapIdx
			}
		}
	}
	if frame.kind == walFrameKindCompactCheckpoint && frame.compactedUpTo > 0 {
		for idx := range a.entries {
			if idx <= frame.compactedUpTo {
				delete(a.entries, idx)
			}
		}
		if frame.compactedUpTo > a.maxIndex {
			a.maxIndex = frame.compactedUpTo
		}
	}
	if len(frame.entries) > 0 {
		first := frame.entries[0].GetIndex()
		// Honor Raft term-conflict suffix truncation without O(N^2) scanning on
		// sequential WAL batches.
		if first <= a.maxIndex {
			if a.maxIndex-first < uint64(len(a.entries)) {
				for idx := first; idx <= a.maxIndex; idx++ {
					delete(a.entries, idx)
				}
			} else {
				for idx := range a.entries {
					if idx >= first {
						delete(a.entries, idx)
					}
				}
			}
			if first > 0 {
				a.maxIndex = first - 1
			} else {
				a.maxIndex = 0
			}
		}
		for _, e := range frame.entries {
			idx := e.GetIndex()
			a.entries[idx] = e
			if idx > a.maxIndex {
				a.maxIndex = idx
			}
		}
	}
	if frame.hs != nil && !raft.IsEmptyHardState(frame.hs) {
		a.hs = frame.hs
		a.hsRaw = frame.hsRaw
	}
}

func (a *walReplayAcc) toWALState() (WALState, error) {
	var st WALState
	if a.hs != nil {
		st.HardState = a.hs
	}
	if a.snap != nil {
		st.Snapshot = a.snap
	}
	var snapIdx uint64
	if st.Snapshot != nil {
		snapIdx = st.Snapshot.GetMetadata().GetIndex()
	}
	if len(a.entries) > 0 {
		indices := make([]uint64, 0, len(a.entries))
		for idx := range a.entries {
			indices = append(indices, idx)
		}
		slices.Sort(indices)

		wantFirst := snapIdx + 1
		if indices[0] != wantFirst {
			return WALState{}, fmt.Errorf("%w: non-contiguous WAL entry start %d (want %d after snapshot %d)",
				ErrCorruptWAL, indices[0], wantFirst, snapIdx)
		}
		for i := 1; i < len(indices); i++ {
			if indices[i] != indices[i-1]+1 {
				return WALState{}, fmt.Errorf("%w: gap in recovered WAL entries between %d and %d",
					ErrCorruptWAL, indices[i-1], indices[i])
			}
		}

		st.Entries = make([]*raftpb.Entry, len(indices))
		for i, idx := range indices {
			st.Entries[i] = a.entries[idx]
		}
	}
	if commit := st.HardState.GetCommit(); commit > snapIdx {
		if len(st.Entries) == 0 || st.Entries[len(st.Entries)-1].GetIndex() < commit {
			var lastIdx uint64
			if len(st.Entries) > 0 {
				lastIdx = st.Entries[len(st.Entries)-1].GetIndex()
			}
			return WALState{}, fmt.Errorf("%w: committed index %d exceeds recovered WAL entries (last=%d, snap=%d)",
				ErrCorruptWAL, commit, lastIdx, snapIdx)
		}
	}
	return st, nil
}

func isAllZero(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}

// isTornHeaderPrefixIntoZeros reports whether a 14-byte WAL frame header slice
// is consistent with a torn write into a preallocated zero-filled tail:
//   - Tear within bytes 0..5 (magic, version, kind): every byte before the first
//     zero matches the expected magic/version prefix, and all remaining bytes
//     in the 14-byte header are zero.
//   - Tear within bytes 6..13 (payloadLen, hdrCRC): bytes 0..5 form a valid
//     magic/version/kind prefix, and the header CRC32 is either all zero
//     (tear before hdrCRC) or ends with a zero byte (tear within hdrCRC).
//
// Callers MUST additionally verify that the segment has a non-empty all-zero
// preallocated tail after the 14-byte header and that tail truncation is
// permitted at this offset.
func isTornHeaderPrefixIntoZeros(hdr []byte, magic []byte, version byte) bool {
	if len(hdr) != walFrameHeaderBytes || len(magic) != 4 {
		return false
	}
	for i := 0; i < 6; i++ {
		if hdr[i] == 0 {
			return i > 0 && isAllZero(hdr[i:])
		}
		switch {
		case i < 4:
			if hdr[i] != magic[i] {
				return false
			}
		case i == 4:
			if hdr[4] != version {
				return false
			}
		case i == 5:
			if hdr[5] != walFrameKindBatch && hdr[5] != walFrameKindCompactCheckpoint {
				return false
			}
		}
	}
	return hdr[walFrameHeaderBytes-1] == 0
}

func scanSegmentFile(fsys dst.FS, path string, seq uint64, isFirst bool, isLast bool, allowTruncate bool, disableSync bool, acc *walReplayAcc) (int64, uint64, error) {
	validSize, maxIdx, _, err := scanSegmentFileWithLimit(fsys, path, seq, isFirst, isLast, allowTruncate, disableSync, -1, acc)
	return validSize, maxIdx, err
}

func scanSegmentFileWithLimit(fsys dst.FS, path string, seq uint64, isFirst bool, isLast bool, allowTruncate bool, disableSync bool, maxBytes int64, acc *walReplayAcc) (int64, uint64, bool, error) {
	data, err := readFileFSWithLimit(fsys, path, maxBytes)
	if err != nil {
		return 0, 0, false, fmt.Errorf("safekeeper diskwal: read segment %q: %w", path, err)
	}
	if len(data) == 0 {
		if !isLast {
			return 0, 0, false, fmt.Errorf("%w: empty non-final WAL segment %q", ErrCorruptWAL, path)
		}
		return 0, 0, false, nil
	}

	// Only allow torn-tail truncation during OpenDiskWALStore recovery
	// (allowTruncate==true) on the last segment, and never at offset 0 of a
	// compacted base segment (seq > 1 and first surviving segment), because
	// doing so would silently wipe the sole surviving compaction checkpoint.
	allowZeroTailAt := func(off int) bool {
		if !isLast {
			return false
		}
		if off == 0 && isFirst && seq > 1 {
			return false
		}
		return true
	}
	canTruncateTailAt := func(off int) bool {
		return allowTruncate && allowZeroTailAt(off)
	}

	off := 0
	var maxEntryIdx uint64
	truncated := false

	for off < len(data) {
		rem := len(data) - off
		if rem < walFrameHeaderBytes {
			if allowZeroTailAt(off) && isAllZero(data[off:]) {
				if allowTruncate {
					truncated = true
				}
				break
			}
			if !canTruncateTailAt(off) {
				return 0, 0, false, fmt.Errorf("%w: truncated header in segment %q at offset %d", ErrCorruptWAL, path, off)
			}
			truncated = true
			break
		}

		validHeader := bytes.Equal(data[off:off+4], walMagic) &&
			data[off+4] == walFormatVersion &&
			(data[off+5] == walFrameKindBatch || data[off+5] == walFrameKindCompactCheckpoint)

		if !validHeader {
			if allowZeroTailAt(off) && isAllZero(data[off:]) {
				if allowTruncate {
					truncated = true
				}
				break
			}
			if canTruncateTailAt(off) &&
				len(data) > off+walFrameHeaderBytes &&
				isAllZero(data[off+walFrameHeaderBytes:]) &&
				isTornHeaderPrefixIntoZeros(data[off:off+walFrameHeaderBytes], walMagic, walFormatVersion) {
				truncated = true
				break
			}
			return 0, 0, false, fmt.Errorf("%w: invalid frame header in segment %q at offset %d", ErrCorruptWAL, path, off)
		}

		wantHdrCRC := binary.BigEndian.Uint32(data[off+walFrameHeaderPrefixBytes : off+walFrameHeaderBytes])
		gotHdrCRC := crc32.ChecksumIEEE(data[off : off+walFrameHeaderPrefixBytes])
		if gotHdrCRC != wantHdrCRC {
			if canTruncateTailAt(off) &&
				len(data) > off+walFrameHeaderBytes &&
				isAllZero(data[off+walFrameHeaderBytes:]) &&
				isTornHeaderPrefixIntoZeros(data[off:off+walFrameHeaderBytes], walMagic, walFormatVersion) {
				truncated = true
				break
			}
			// A complete header whose header CRC32 fails indicates corruption
			// (e.g., bit-flip in payloadLen on a synced final frame), never a
			// recoverable torn payload write.
			return 0, 0, false, fmt.Errorf("%w: header crc32 mismatch in segment %q at offset %d (got 0x%08x, want 0x%08x)", ErrCorruptWAL, path, off, gotHdrCRC, wantHdrCRC)
		}

		kind := data[off+5]
		payloadLen := uint64(binary.BigEndian.Uint32(data[off+6 : off+10]))
		total := uint64(walFrameHeaderBytes) + payloadLen + uint64(walFrameTrailerBytes)

		if total > uint64(rem) {
			if !canTruncateTailAt(off) {
				return 0, 0, false, fmt.Errorf("%w: truncated frame in segment %q at offset %d (need %d bytes, have %d)", ErrCorruptWAL, path, off, total, rem)
			}
			if hasSubsequentValidFrame(data, off+4) {
				return 0, 0, false, fmt.Errorf("%w: corrupt frame length followed by valid frame in segment %q at offset %d", ErrCorruptWAL, path, off)
			}
			truncated = true
			break
		}

		frameEnd := off + int(total)
		payloadStart := off + walFrameHeaderBytes
		payloadEnd := frameEnd - walFrameTrailerBytes
		wantCRC := binary.BigEndian.Uint32(data[payloadEnd:frameEnd])
		gotCRC := crc32.Checksum(data[off:payloadEnd], walCRC32CTable)
		if gotCRC != wantCRC {
			if canTruncateTailAt(off) &&
				frameEnd < len(data) &&
				isAllZero(data[frameEnd:]) &&
				wantCRC == 0 {
				truncated = true
				break
			}
			// Complete frame with bad CRC must fail closed (never silently roll
			// back a potentially synced HardState vote/term frame).
			return 0, 0, false, fmt.Errorf("%w: crc32c mismatch in segment %q at offset %d (got 0x%08x, want 0x%08x)", ErrCorruptWAL, path, off, gotCRC, wantCRC)
		}

		decoded, err := decodeWALPayload(kind, data[payloadStart:payloadEnd])
		if err != nil {
			return 0, 0, false, fmt.Errorf("%w: decode frame in segment %q at offset %d: %v", ErrCorruptWAL, path, off, err)
		}

		acc.apply(decoded)
		for _, e := range decoded.entries {
			if idx := e.GetIndex(); idx > maxEntryIdx {
				maxEntryIdx = idx
			}
		}
		off = frameEnd
	}

	didSync := false
	if truncated && allowTruncate {
		f, err := fsys.OpenFile(path, os.O_WRONLY, 0o644)
		if err != nil {
			return 0, 0, false, fmt.Errorf("safekeeper diskwal: open %q for torn-tail truncate: %w", path, err)
		}
		truncErr := f.Truncate(int64(off))
		var syncErr error
		if truncErr == nil && !disableSync {
			syncErr = f.Sync()
			if syncErr == nil {
				didSync = true
			}
		}
		closeErr := f.Close()
		if truncErr != nil {
			return 0, 0, false, fmt.Errorf("safekeeper diskwal: truncate torn tail %q: %w", path, truncErr)
		}
		if syncErr != nil {
			return 0, 0, false, fmt.Errorf("safekeeper diskwal: sync torn-tail truncate %q: %w", path, syncErr)
		}
		if closeErr != nil {
			return 0, 0, false, fmt.Errorf("safekeeper diskwal: close after torn-tail truncate %q: %w", path, closeErr)
		}
	}

	return int64(off), maxEntryIdx, didSync, nil
}

// hasSubsequentValidFrame scans data[start:] for any complete, CRC32C-verified
// WAL frame, allowing torn-tail recovery to distinguish a genuinely truncated
// trailing frame from a corrupted mid-segment header or length field.
func hasSubsequentValidFrame(data []byte, start int) bool {
	if start >= len(data) {
		return false
	}
	pos := start
	for pos < len(data) {
		rel := bytes.Index(data[pos:], walMagic)
		if rel < 0 {
			return false
		}
		cand := pos + rel
		rem := len(data) - cand
		if rem < walFrameMinBytes {
			return false
		}
		if data[cand+4] == walFormatVersion &&
			(data[cand+5] == walFrameKindBatch || data[cand+5] == walFrameKindCompactCheckpoint) {
			wantHdrCRC := binary.BigEndian.Uint32(data[cand+walFrameHeaderPrefixBytes : cand+walFrameHeaderBytes])
			if crc32.ChecksumIEEE(data[cand:cand+walFrameHeaderPrefixBytes]) != wantHdrCRC {
				pos = cand + 1
				continue
			}
			payloadLen := uint64(binary.BigEndian.Uint32(data[cand+6 : cand+10]))
			total := uint64(walFrameHeaderBytes) + payloadLen + uint64(walFrameTrailerBytes)
			if total <= uint64(rem) {
				frameEnd := cand + int(total)
				payloadEnd := frameEnd - walFrameTrailerBytes
				wantCRC := binary.BigEndian.Uint32(data[payloadEnd:frameEnd])
				if crc32.Checksum(data[cand:payloadEnd], walCRC32CTable) == wantCRC {
					if _, err := decodeWALPayload(data[cand+5], data[cand+walFrameHeaderBytes:payloadEnd]); err == nil {
						return true
					}
				}
			}
		}
		pos = cand + 1
	}
	return false
}

func writeFull(w io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := w.Write(data)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}

var syncDirFn = syncDir

func compactSyncDirW(w *dst.World, dir string) error {
	w = dst.Or(w)
	if !dst.Simulated(w) {
		return syncDirFn(dir)
	}
	return syncDirW(w, dir)
}

func syncDirW(w *dst.World, dir string) error {
	w = dst.Or(w)
	if !dst.Simulated(w) {
		return syncDir(dir)
	}
	f, err := dst.Open(w.FS(), dir)
	if err != nil {
		return err
	}
	syncErr := f.Sync()
	closeErr := f.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

func readFileFS(fsys dst.FS, path string) ([]byte, error) {
	return readFileFSWithLimit(fsys, path, -1)
}

func readFileFSWithLimit(fsys dst.FS, path string, maxBytes int64) ([]byte, error) {
	f, err := fsys.OpenFile(path, os.O_RDONLY, 0)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	if maxBytes >= 0 {
		return io.ReadAll(io.LimitReader(f, maxBytes))
	}
	return io.ReadAll(f)
}

func syncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := f.Sync()
	closeErr := f.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

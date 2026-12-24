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
	"strings"
	"sync/atomic"

	"github.com/prince776/go-dst-kit/dst"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"github.com/tree-db/treedb-distributed/virtuallog"
)

const (
	groupWALFormatVersion byte = 1
)

var groupWALMagic = []byte{'S', 'K', 'G', 'W'}

type groupFrameLoc struct {
	segSeq       uint64
	offset       int64
	length       uint32
	maxEntryIdx  uint64
	isCheckpoint bool
	hasHS        bool
	hasSnap      bool
}

type groupWALState struct {
	latestHS            []byte
	hasHS               bool
	lastHSTerm          uint64
	lastHSVote          uint64
	lastHSCommit        uint64
	latestSnap          []byte
	latestSnapIndex     uint64
	compactedUpTo       uint64
	lastCheckpointValid bool
	lastCheckpointUpTo  uint64
	lastCheckpointHS    []byte
	lastCheckpointSnap  []byte
	frameLocs           []groupFrameLoc
	deferredCommitFrame []byte
	recovered           *WALState
	inflight            int
}

type groupWriteReq struct {
	groupKey      string
	frame         []byte
	mustSync      bool
	hasHS         bool
	hsRaw         []byte
	hsTerm        uint64
	hsVote        uint64
	hsCommit      uint64
	hasSnap       bool
	snapRaw       []byte
	snapIdx       uint64
	batchMaxEntry uint64
	isCompactSnap bool
	compactUpTo   uint64
	finished      bool
	err           error
}

// GroupWALStore is a shared, crash-safe, group-commit segmented WAL per
// Safekeeper node that multiplexes arbitrary Raft groupKeys over one exclusive
// LOCK file and one active CRC32/CRC32C segmented WAL (O(1) open file
// descriptors regardless of partition count).
//
// Concurrent Save calls across distinct partitions automatically coalesce into
// a single buffered write and a single os.File.Sync() per batch while keeping
// the batch queue unlocked during the slow disk fsync syscall.
type GroupWALStore struct {
	dir             string
	maxSegmentBytes int64
	disableSync     bool
	world           *dst.World
	fs              dst.FS

	mu                     dst.Mutex
	flushCond              *dst.Cond
	closed                 bool
	poisoned               error
	lockFile               dst.File
	flushing               bool
	pending                []*groupWriteReq
	segments               []*diskWALSegment
	segBySeq               map[uint64]*diskWALSegment
	lastSeq                uint64
	activeFile             dst.File
	activeSize             int64
	activePreallocSize     int64
	activePreallocDisabled bool
	activeUseDSync         bool
	activeDSyncProbed      bool
	activeTruncateUnsynced bool
	deferredCommitCount    int
	unsynced               bool
	pendingCompactDirSync  bool
	groups                 map[string]*groupWALState
	fsyncCount             atomic.Int64
}

// OpenGroupWALStore opens or creates a multiplexed GroupWALStore in dir,
// acquiring an exclusive LOCK file, validating all persisted segments once,
// truncating any torn trailing frame at EOF of the last segment, and building
// per-group in-memory state indexes so ForGroup(k).Load() executes in
// O(entries-of-group) without re-scanning disk per partition.
func OpenGroupWALStore(dir string, opts DiskWALOptions) (*GroupWALStore, error) {
	if strings.TrimSpace(dir) == "" {
		return nil, fmt.Errorf("%w: group WAL dir is empty", virtuallog.ErrInvalidConfig)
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

	s := &GroupWALStore{
		dir:             dir,
		maxSegmentBytes: maxSeg,
		disableSync:     opts.DisableSync,
		world:           w,
		fs:              fsys,
		lockFile:        lockFile,
		segBySeq:        make(map[uint64]*diskWALSegment),
		groups:          make(map[string]*groupWALState),
	}
	s.flushCond = dst.NewCond(&s.mu)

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

	accs := make(map[string]*walReplayAcc)
	var lastValidSize int64
	var scanSynced bool
	for i, seg := range segs {
		isFirst := i == 0
		isLast := i == len(segs)-1
		validSize, maxIdx, didSync, err := scanGroupSegmentFileWithSync(fsys, seg.path, seg.seq, isFirst, isLast, isLast, s.disableSync, accs, s.groups)
		if err != nil {
			return nil, err
		}
		seg.maxEntryIndex = maxIdx
		if isLast {
			lastValidSize = validSize
			scanSynced = didSync
		}
	}
	if len(segs) > 0 && segs[0].seq > 1 && len(accs) == 0 {
		return nil, fmt.Errorf("%w: compacted group WAL base segment %q contains no checkpoint state", ErrCorruptWAL, segs[0].path)
	}

	for groupKey, acc := range accs {
		st, err := acc.toWALState()
		if err != nil {
			return nil, fmt.Errorf("%w: group %q: %v", ErrCorruptWAL, groupKey, err)
		}
		gs := s.getOrCreateGroupLocked(groupKey)
		gs.latestHS = append([]byte(nil), acc.hsRaw...)
		if acc.hs != nil && !raft.IsEmptyHardState(acc.hs) {
			gs.hasHS = true
			gs.lastHSTerm = acc.hs.GetTerm()
			gs.lastHSVote = acc.hs.GetVote()
			gs.lastHSCommit = acc.hs.GetCommit()
		}
		gs.latestSnap = append([]byte(nil), acc.snapRaw...)
		if acc.snap != nil {
			gs.latestSnapIndex = acc.snap.GetMetadata().GetIndex()
		}
		if gs.compactedUpTo > 0 {
			pruneGroupFrameLocs(gs, gs.compactedUpTo)
		}
		stCopy := st
		gs.recovered = &stCopy
	}

	lastSeg := segs[len(segs)-1]
	f, err := fsys.OpenFile(lastSeg.path, os.O_WRONLY, 0o644)
	if err != nil {
		return nil, fmt.Errorf("safekeeper groupwal: open active segment %q: %w", lastSeg.path, err)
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
					return nil, fmt.Errorf("safekeeper groupwal: rollback preallocated active segment %q: %w", lastSeg.path, truncErr)
				}
				preallocDisabled = true
				truncUnsynced = true
			} else {
				_ = f.Truncate(lastValidSize)
				_ = f.Close()
				return nil, fmt.Errorf("safekeeper groupwal: preallocate active segment %q: %w", lastSeg.path, zErr)
			}
		} else if written {
			if syncErr := syncWALPreallocFn(f); syncErr != nil {
				if !prefixSynced {
					// Whole-file f.Sync() failed while the reopened non-empty
					// segment prefix was not yet synced; never swallow ENOSPC/EDQUOT.
					_ = f.Truncate(lastValidSize)
					_ = f.Close()
					return nil, fmt.Errorf("safekeeper groupwal: sync preallocated active segment %q: %w", lastSeg.path, syncErr)
				}
				if isWALSpaceExhaustedErr(syncErr) {
					if truncErr := f.Truncate(lastValidSize); truncErr != nil {
						_ = f.Close()
						return nil, fmt.Errorf("safekeeper groupwal: rollback preallocated active segment %q: %w", lastSeg.path, truncErr)
					}
					preallocDisabled = true
					truncUnsynced = true
				} else {
					_ = f.Truncate(lastValidSize)
					_ = f.Close()
					return nil, fmt.Errorf("safekeeper groupwal: sync preallocated active segment %q: %w", lastSeg.path, syncErr)
				}
			} else {
				prefixSynced = true
				preallocSize = target
				if target > lastValidSize {
					supported, probeErr := probeWALPwritev2DSyncFn(s.world, f, lastValidSize)
					if probeErr != nil {
						_ = f.Close()
						return nil, fmt.Errorf("safekeeper groupwal: probe RWF_DSYNC active segment %q: %w", lastSeg.path, probeErr)
					}
					useDSync = supported
					dsyncProbed = true
				}
			}
		}
	}
	if _, err := f.Seek(lastValidSize, io.SeekStart); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("safekeeper groupwal: seek active segment %q: %w", lastSeg.path, err)
	}

	s.segments = segs
	for _, seg := range segs {
		s.segBySeq[seg.seq] = seg
	}
	s.lastSeq = lastSeg.seq
	s.activeFile = f
	s.activeSize = lastValidSize
	s.activePreallocSize = preallocSize
	s.activePreallocDisabled = preallocDisabled
	s.activeUseDSync = useDSync
	s.activeDSyncProbed = dsyncProbed
	s.activeTruncateUnsynced = truncUnsynced
	s.unsynced = !s.disableSync && lastValidSize > 0 && !prefixSynced
	releaseLockOnErr = false
	return s, nil
}

// FsyncCount returns the total number of successful WAL segment durability
// syscalls (fdatasync on preallocated Linux segments or fsync via os.File.Sync)
// performed during steady-state operations after open.
// Always 0 when DisableSync is true.
func (s *GroupWALStore) FsyncCount() int64 {
	return s.fsyncCount.Load()
}

// SegmentCount returns the number of on-disk WAL segments currently tracked by
// this GroupWALStore.
func (s *GroupWALStore) SegmentCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.segments)
}

// ForGroup returns a lightweight per-group CompactableWALStore handle backed
// by s. Calling Close() on the returned handle detaches only that handle and
// does not close s or discard the group's persisted WAL state.
func (s *GroupWALStore) ForGroup(groupKey string) CompactableWALStore {
	return &groupWALHandle{
		parent:   s,
		groupKey: groupKey,
	}
}

// Close flushes any queued writes, syncs the active segment if unsynced writes
// remain and sync is enabled, closes the active segment file, and releases the
// exclusive LOCK file. Close is idempotent.
func (s *GroupWALStore) Close() error {
	s.mu.Lock()
	for s.flushing {
		s.flushCond.Wait()
	}
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	if len(s.pending) > 0 {
		s.flushing = true
		for len(s.pending) > 0 {
			s.flushOneBatchLocked()
		}
		s.flushing = false
	}
	s.closed = true
	s.flushCond.Broadcast()

	var firstErr error
	if s.deferredCommitCount > 0 {
		if s.poisoned != nil {
			firstErr = s.poisoned
		} else {
			keys := make([]string, 0, s.deferredCommitCount)
			for gk, gs := range s.groups {
				if len(gs.deferredCommitFrame) > 0 {
					keys = append(keys, gk)
				}
			}
			slices.Sort(keys)
			var totalDeferred int
			for _, gk := range keys {
				totalDeferred += len(s.groups[gk].deferredCommitFrame)
			}
			if totalDeferred > 0 {
				if s.activeFile == nil || (s.activeSize > 0 && s.activeSize+int64(totalDeferred) > s.maxSegmentBytes) {
					if err := s.rotateLocked(); err != nil && firstErr == nil {
						firstErr = err
					}
				}
				if firstErr == nil && s.activeFile != nil {
					buf := make([]byte, totalDeferred)
					pos := 0
					for _, gk := range keys {
						pos += copy(buf[pos:], s.groups[gk].deferredCommitFrame)
					}
					if err := s.appendFrameSyncLocked(buf); err != nil && firstErr == nil {
						firstErr = err
					} else if err == nil {
						for _, gk := range keys {
							s.groups[gk].deferredCommitFrame = nil
						}
						s.deferredCommitCount = 0
					}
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
	s.mu.Unlock()
	return firstErr
}

type groupWALHandle struct {
	parent   *GroupWALStore
	groupKey string
	closed   atomic.Bool
}

var (
	_ WALStore            = (*groupWALHandle)(nil)
	_ CompactableWALStore = (*groupWALHandle)(nil)
)

func (h *groupWALHandle) checkReady() error {
	if h.closed.Load() {
		return virtuallog.ErrClosed
	}
	if h.groupKey == "" {
		return fmt.Errorf("%w: group WAL key is empty", virtuallog.ErrInvalidConfig)
	}
	return nil
}

func (h *groupWALHandle) Save(hs *raftpb.HardState, snap *raftpb.Snapshot, entries []*raftpb.Entry) error {
	if err := h.checkReady(); err != nil {
		return err
	}
	return h.parent.saveGroup(h.groupKey, hs, snap, entries)
}

func (h *groupWALHandle) Load() (WALState, error) {
	if err := h.checkReady(); err != nil {
		return WALState{}, err
	}
	return h.parent.loadGroup(h.groupKey)
}

func (h *groupWALHandle) SaveCompactSnapshot(hs *raftpb.HardState, snap *raftpb.Snapshot) error {
	if err := h.checkReady(); err != nil {
		return err
	}
	return h.parent.saveGroupCompactSnapshot(h.groupKey, hs, snap)
}

func (h *groupWALHandle) Compact(upToIndex uint64) error {
	if err := h.checkReady(); err != nil {
		return err
	}
	return h.parent.compactGroup(h.groupKey, upToIndex)
}

func (h *groupWALHandle) Close() error {
	h.closed.Store(true)
	return nil
}

func (s *GroupWALStore) getOrCreateGroupLocked(groupKey string) *groupWALState {
	gs := s.groups[groupKey]
	if gs == nil {
		gs = &groupWALState{}
		s.groups[groupKey] = gs
	}
	return gs
}

func (s *GroupWALStore) saveGroup(groupKey string, hs *raftpb.HardState, snap *raftpb.Snapshot, entries []*raftpb.Entry) error {
	hasSnap := !raft.IsEmptySnap(snap)
	hasEntries := len(entries) > 0
	hasNewHS := !raft.IsEmptyHardState(hs)

	if !hasSnap && !hasEntries && !hasNewHS {
		return nil
	}

	// Fast no-op check before marshaling when only an unchanged HardState arrived.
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
		if gs := s.groups[groupKey]; gs != nil && gs.inflight == 0 && gs.hasHS &&
			hs.GetTerm() == gs.lastHSTerm &&
			hs.GetVote() == gs.lastHSVote &&
			hs.GetCommit() == gs.lastHSCommit {
			s.mu.Unlock()
			return nil
		}
		s.mu.Unlock()
	}

	var snapIdx uint64
	if hasSnap {
		snapIdx = snap.GetMetadata().GetIndex()
	}
	frame, hsRaw, snapRaw, batchMaxEntryIdx, err := encodeGroupBatchWALFrame(groupKey, hs, hasNewHS, snap, hasSnap, entries)
	if err != nil {
		return err
	}

	req := &groupWriteReq{
		groupKey:      groupKey,
		frame:         frame,
		hasHS:         hasNewHS,
		hsRaw:         bytes.Clone(hsRaw),
		hasSnap:       hasSnap,
		snapRaw:       bytes.Clone(snapRaw),
		snapIdx:       snapIdx,
		batchMaxEntry: batchMaxEntryIdx,
	}
	if hasNewHS {
		req.hsTerm = hs.GetTerm()
		req.hsVote = hs.GetVote()
		req.hsCommit = hs.GetCommit()
	}

	return s.submitWriteReq(req, hasEntries)
}

func (s *GroupWALStore) saveGroupCompactSnapshot(groupKey string, hs *raftpb.HardState, snap *raftpb.Snapshot) error {
	hasSnap := !raft.IsEmptySnap(snap)
	hasNewHS := !raft.IsEmptyHardState(hs)
	if !hasSnap && !hasNewHS {
		return nil
	}

	var hsRaw []byte
	var snapRaw []byte
	var snapIdx uint64
	if hasSnap {
		raw, err := proto.Marshal(snap)
		if err != nil {
			return fmt.Errorf("safekeeper groupwal: marshal compact snapshot: %w", err)
		}
		snapRaw = raw
		snapIdx = snap.GetMetadata().GetIndex()
	}
	if hasNewHS {
		raw, err := proto.Marshal(hs)
		if err != nil {
			return fmt.Errorf("safekeeper groupwal: marshal compact hardstate: %w", err)
		}
		hsRaw = raw
	}

	inner, err := encodeCompactCheckpointPayload(snapIdx, hsRaw, snapRaw)
	if err != nil {
		return err
	}
	frame, err := encodeGroupWALFrame(walFrameKindCompactCheckpoint, groupKey, inner)
	if err != nil {
		return err
	}

	req := &groupWriteReq{
		groupKey:      groupKey,
		frame:         frame,
		mustSync:      true,
		hasHS:         hasNewHS,
		hsRaw:         hsRaw,
		hasSnap:       hasSnap,
		snapRaw:       snapRaw,
		snapIdx:       snapIdx,
		isCompactSnap: true,
		compactUpTo:   snapIdx,
	}
	if hasNewHS {
		req.hsTerm = hs.GetTerm()
		req.hsVote = hs.GetVote()
		req.hsCommit = hs.GetCommit()
	}

	return s.submitWriteReq(req, false)
}

func (s *GroupWALStore) submitWriteReq(req *groupWriteReq, hasEntries bool) error {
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

	gs := s.getOrCreateGroupLocked(req.groupKey)
	if !req.isCompactSnap && !req.hasSnap && !hasEntries && req.hasHS {
		if gs.inflight == 0 && gs.hasHS &&
			req.hsTerm == gs.lastHSTerm &&
			req.hsVote == gs.lastHSVote &&
			req.hsCommit == gs.lastHSCommit {
			s.mu.Unlock()
			return nil
		}
		if gs.inflight == 0 && gs.hasHS &&
			req.hsTerm == gs.lastHSTerm &&
			req.hsVote == gs.lastHSVote {
			req.mustSync = false
		} else {
			req.mustSync = true
		}
	} else {
		req.mustSync = true
	}

	gs.inflight++
	s.pending = append(s.pending, req)

	// Starvation-free 1-batch-per-turn group-commit handoff: the first arrival
	// becomes leader for ONE batch (which includes req), unlocks s.mu during
	// the slow disk write + os.File.Sync(), marks all requests in that batch
	// finished, broadcasts flushCond to hand off leadership to any newly queued
	// batch, and immediately returns its own result.
	for !req.finished {
		if !s.flushing {
			s.flushing = true
			s.flushOneBatchLocked()
			s.flushing = false
			s.flushCond.Broadcast()
			break
		}
		s.flushCond.Wait()
	}
	err := req.err
	s.mu.Unlock()
	return err
}

// flushOneBatchLocked flushes a single coalesced snapshot of s.pending.
// MUST be called with s.mu held and s.flushing == true; returns with s.mu held.
func (s *GroupWALStore) flushOneBatchLocked() {
	if len(s.pending) == 0 {
		return
	}
	batch := s.pending
	s.pending = nil

	if s.closed {
		s.failBatchLocked(batch, virtuallog.ErrClosed)
		return
	}
	if s.poisoned != nil {
		s.failBatchLocked(batch, s.poisoned)
		return
	}

	var totalBytes int64
	needSync := false
	for _, req := range batch {
		totalBytes += int64(len(req.frame))
		if req.mustSync {
			needSync = true
		}
	}

	// Never let an unsynced commit-only batch consume the trailing zero guard
	// of a preallocated segment or force a synchronous rotation/growth. Defer
	// each group's commit-only HardState frame in memory until the next synced
	// batch, compaction, or Close().
	if !needSync && !s.disableSync &&
		((s.activePreallocSize > 0 && s.activeSize+totalBytes >= s.activePreallocSize) ||
			(s.activeSize > 0 && s.activeSize+totalBytes > s.maxSegmentBytes)) {
		for _, req := range batch {
			gs := s.groups[req.groupKey]
			if gs != nil {
				gs.inflight--
				gs.recovered = nil
				if len(gs.deferredCommitFrame) == 0 {
					s.deferredCommitCount++
				}
				gs.deferredCommitFrame = req.frame
				if req.hasHS {
					gs.latestHS = req.hsRaw
					gs.hasHS = true
					gs.lastHSTerm = req.hsTerm
					gs.lastHSVote = req.hsVote
					gs.lastHSCommit = req.hsCommit
				}
				gs.lastCheckpointValid = false
			}
			req.err = nil
			req.finished = true
		}
		return
	}

	type deferredGroupFrame struct {
		state *groupWALState
		frame []byte
	}
	var deferredToWrite []deferredGroupFrame
	var deferredSuperseded []*groupWALState
	if needSync && s.deferredCommitCount > 0 {
		batchHasHS := make(map[string]struct{}, len(batch))
		for _, req := range batch {
			if req.hasHS {
				batchHasHS[req.groupKey] = struct{}{}
			}
		}
		keys := make([]string, 0, s.deferredCommitCount)
		for gk, gs := range s.groups {
			if len(gs.deferredCommitFrame) > 0 {
				keys = append(keys, gk)
			}
		}
		slices.Sort(keys)
		for _, gk := range keys {
			gs := s.groups[gk]
			if _, ok := batchHasHS[gk]; ok {
				deferredSuperseded = append(deferredSuperseded, gs)
				continue
			}
			deferredToWrite = append(deferredToWrite, deferredGroupFrame{
				state: gs,
				frame: gs.deferredCommitFrame,
			})
			totalBytes += int64(len(gs.deferredCommitFrame))
		}
	}

	if s.activeFile == nil || (s.activeSize > 0 && s.activeSize+totalBytes > s.maxSegmentBytes) {
		if err := s.rotateLocked(); err != nil {
			s.failBatchLocked(batch, err)
			return
		}
	}

	f := s.activeFile
	startOff := s.activeSize
	segSeq := s.lastSeq
	maxSegBytes := s.maxSegmentBytes
	disableSync := s.disableSync
	world := s.world
	preallocState := walPreallocState{
		preallocSize:     s.activePreallocSize,
		preallocDisabled: s.activePreallocDisabled,
		useDSync:         s.activeUseDSync,
		dsyncProbed:      s.activeDSyncProbed,
		truncateUnsynced: s.activeTruncateUnsynced,
		unsynced:         s.unsynced,
	}

	// Unlock s.mu across both optional segment-growth zero-fill/sync and the
	// batch write+sync so concurrent partitions accumulate into the next
	// coalesced batch with zero lock contention. s.flushing == true guarantees
	// exclusive ownership of activeFile and active* prealloc/sync state.
	s.mu.Unlock()

	if needSync {
		poisonErr, preallocErr := extendWALPrealloc(
			"safekeeper groupwal",
			world,
			f,
			startOff,
			startOff+totalBytes,
			maxSegBytes,
			disableSync,
			&preallocState,
		)
		if preallocErr != nil {
			s.mu.Lock()
			s.activePreallocSize = preallocState.preallocSize
			s.activePreallocDisabled = preallocState.preallocDisabled
			s.activeUseDSync = preallocState.useDSync
			s.activeDSyncProbed = preallocState.dsyncProbed
			s.activeTruncateUnsynced = preallocState.truncateUnsynced
			s.unsynced = preallocState.unsynced
			if poisonErr != nil {
				s.poisoned = poisonErr
			}
			s.failBatchLocked(batch, preallocErr)
			return
		}
	}

	useDataSync := startOff+totalBytes < preallocState.preallocSize
	// Linux pwritev2(RWF_DSYNC) only flushes [startOff, startOff+totalBytes).
	// If segment growth just succeeded above, preallocState.unsynced was cleared
	// by whole-file f.Sync(); otherwise bypass RWF_DSYNC whenever prior frames
	// in [0, startOff) remain unsynced so full-file fdatasync/fsync flushes all
	// earlier dirty pages before clearing s.unsynced.
	useDSync := useDataSync && preallocState.useDSync && !preallocState.unsynced

	var batchBuf []byte
	if len(deferredToWrite) == 0 && len(batch) == 1 {
		batchBuf = batch[0].frame
	} else {
		batchBuf = make([]byte, int(totalBytes))
		pos := 0
		for _, d := range deferredToWrite {
			pos += copy(batchBuf[pos:], d.frame)
		}
		for _, req := range batch {
			pos += copy(batchBuf[pos:], req.frame)
		}
	}

	var ioErr error
	if err := writeAndSyncWALFrameAt(world, f, batchBuf, startOff, needSync, disableSync, useDataSync, useDSync); err != nil {
		ioErr = fmt.Errorf("safekeeper groupwal: write batch: %w", err)
	} else if needSync && !disableSync {
		s.fsyncCount.Add(1)
	}

	var truncErr, seekErr error
	if ioErr != nil {
		truncErr = f.Truncate(startOff)
		_, seekErr = f.Seek(startOff, io.SeekStart)
	}

	s.mu.Lock()
	s.activePreallocSize = preallocState.preallocSize
	s.activePreallocDisabled = preallocState.preallocDisabled
	s.activeUseDSync = preallocState.useDSync
	s.activeDSyncProbed = preallocState.dsyncProbed
	s.activeTruncateUnsynced = preallocState.truncateUnsynced
	s.unsynced = preallocState.unsynced
	if ioErr != nil {
		s.activePreallocSize = 0
		s.activeUseDSync = false
		s.activeDSyncProbed = false
		s.activeTruncateUnsynced = true
		if truncErr != nil || seekErr != nil {
			s.poisoned = fmt.Errorf("safekeeper groupwal: poisoned after rollback failure (cause=%v, truncate=%v, seek=%v)", ioErr, truncErr, seekErr)
		}
		s.failBatchLocked(batch, ioErr)
		return
	}

	s.activeSize = startOff + totalBytes
	if needSync && !disableSync {
		s.unsynced = false
		if !useDataSync {
			s.activeTruncateUnsynced = false
		}
	} else {
		s.unsynced = true
		if s.activeSize > s.activePreallocSize {
			s.activeTruncateUnsynced = true
		}
	}

	activeSeg := s.segments[len(s.segments)-1]
	relOff := startOff
	for _, d := range deferredToWrite {
		og := d.state
		og.recovered = nil
		og.frameLocs = append(og.frameLocs, groupFrameLoc{
			segSeq: segSeq,
			offset: relOff,
			length: uint32(len(d.frame)),
			hasHS:  true,
		})
		if len(og.deferredCommitFrame) > 0 {
			og.deferredCommitFrame = nil
			s.deferredCommitCount--
		}
		relOff += int64(len(d.frame))
	}
	for _, og := range deferredSuperseded {
		if len(og.deferredCommitFrame) > 0 {
			og.deferredCommitFrame = nil
			s.deferredCommitCount--
		}
	}
	for _, req := range batch {
		gs := s.groups[req.groupKey]
		if gs != nil {
			gs.inflight--
			gs.recovered = nil
			gs.frameLocs = append(gs.frameLocs, groupFrameLoc{
				segSeq:       segSeq,
				offset:       relOff,
				length:       uint32(len(req.frame)),
				maxEntryIdx:  req.batchMaxEntry,
				isCheckpoint: req.isCompactSnap,
				hasHS:        req.hasHS,
				hasSnap:      req.hasSnap,
			})
			if req.batchMaxEntry > activeSeg.maxEntryIndex {
				activeSeg.maxEntryIndex = req.batchMaxEntry
			}
			if req.hasSnap {
				gs.latestSnap = req.snapRaw
				gs.latestSnapIndex = req.snapIdx
			}
			if req.hasHS {
				gs.latestHS = req.hsRaw
				gs.hasHS = true
				gs.lastHSTerm = req.hsTerm
				gs.lastHSVote = req.hsVote
				gs.lastHSCommit = req.hsCommit
				if len(gs.deferredCommitFrame) > 0 {
					gs.deferredCommitFrame = nil
					s.deferredCommitCount--
				}
			}
			if req.isCompactSnap && req.compactUpTo > gs.compactedUpTo {
				gs.compactedUpTo = req.compactUpTo
			}
			gs.lastCheckpointValid = false
		}
		relOff += int64(len(req.frame))
		req.err = nil
		req.finished = true
	}
}

func (s *GroupWALStore) failBatchLocked(batch []*groupWriteReq, err error) {
	for _, req := range batch {
		if gs := s.groups[req.groupKey]; gs != nil && gs.inflight > 0 {
			gs.inflight--
		}
		req.err = err
		req.finished = true
	}
}

func (s *GroupWALStore) loadGroup(groupKey string) (WALState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for s.flushing {
		s.flushCond.Wait()
	}
	if s.closed {
		return WALState{}, virtuallog.ErrClosed
	}
	if len(s.pending) > 0 {
		s.flushing = true
		s.flushOneBatchLocked()
		s.flushing = false
		s.flushCond.Broadcast()
	}

	gs := s.groups[groupKey]
	if gs == nil {
		return WALState{}, nil
	}
	if gs.recovered != nil {
		st := *gs.recovered
		// Release the startup replay cache once consumed so Raft MemoryStorage
		// is the sole owner of live entry payloads.
		gs.recovered = nil
		return st, nil
	}
	if len(gs.frameLocs) == 0 && len(gs.deferredCommitFrame) == 0 {
		return WALState{}, nil
	}

	acc := newWALReplayAcc()
	var curFile dst.File
	var curSeq uint64
	defer func() {
		if curFile != nil {
			_ = curFile.Close()
		}
	}()

	for _, loc := range gs.frameLocs {
		seg := s.segBySeq[loc.segSeq]
		if seg == nil {
			return WALState{}, fmt.Errorf("%w: group %q references missing segment seq %d", ErrCorruptWAL, groupKey, loc.segSeq)
		}
		if curFile == nil || loc.segSeq != curSeq {
			if curFile != nil {
				_ = curFile.Close()
				curFile = nil
			}
			f, err := dst.Open(s.fs, seg.path)
			if err != nil {
				return WALState{}, fmt.Errorf("safekeeper groupwal: open segment %q for load: %w", seg.path, err)
			}
			curFile = f
			curSeq = loc.segSeq
		}
		raw := make([]byte, loc.length)
		if _, err := curFile.ReadAt(raw, loc.offset); err != nil {
			return WALState{}, fmt.Errorf("%w: read group %q frame at seg %d off %d: %v", ErrCorruptWAL, groupKey, loc.segSeq, loc.offset, err)
		}
		gk, decoded, err := decodeCompleteGroupFrame(raw)
		if err != nil {
			return WALState{}, err
		}
		if gk != groupKey {
			return WALState{}, fmt.Errorf("%w: group frame mismatch at seg %d off %d (got %q, want %q)", ErrCorruptWAL, loc.segSeq, loc.offset, gk, groupKey)
		}
		acc.apply(decoded)
	}

	st, err := acc.toWALState()
	if err != nil {
		return WALState{}, fmt.Errorf("%w: group %q: %v", ErrCorruptWAL, groupKey, err)
	}
	if len(gs.deferredCommitFrame) > 0 && len(gs.latestHS) > 0 {
		hs := &raftpb.HardState{}
		if err := proto.Unmarshal(gs.latestHS, hs); err != nil {
			return WALState{}, fmt.Errorf("%w: group %q unmarshal deferred hardstate: %v", ErrCorruptWAL, groupKey, err)
		}
		st.HardState = hs
	} else {
		gs.latestHS = append([]byte(nil), acc.hsRaw...)
		if acc.hs != nil && !raft.IsEmptyHardState(acc.hs) {
			gs.hasHS = true
			gs.lastHSTerm = acc.hs.GetTerm()
			gs.lastHSVote = acc.hs.GetVote()
			gs.lastHSCommit = acc.hs.GetCommit()
		}
	}
	gs.latestSnap = append([]byte(nil), acc.snapRaw...)
	if acc.snap != nil {
		gs.latestSnapIndex = acc.snap.GetMetadata().GetIndex()
	} else {
		gs.latestSnapIndex = 0
	}
	return st, nil
}

func (s *GroupWALStore) compactGroup(groupKey string, upToIndex uint64) error {
	if upToIndex == 0 {
		return nil
	}

	s.mu.Lock()
	for s.flushing {
		s.flushCond.Wait()
	}
	if s.closed {
		s.mu.Unlock()
		return virtuallog.ErrClosed
	}
	if s.poisoned != nil {
		err := s.poisoned
		s.mu.Unlock()
		return err
	}

	s.flushing = true
	defer func() {
		s.flushing = false
		s.flushCond.Broadcast()
		s.mu.Unlock()
	}()

	if len(s.pending) > 0 {
		s.flushOneBatchLocked()
	}
	if s.poisoned != nil {
		return s.poisoned
	}

	gs := s.groups[groupKey]
	var snapIdx uint64
	if gs != nil {
		snapIdx = gs.latestSnapIndex
	}
	if gs == nil || upToIndex > snapIdx {
		return fmt.Errorf("%w: cannot compact index %d beyond saved snapshot index %d",
			virtuallog.ErrInvalidConfig, upToIndex, snapIdx)
	}

	alreadyCheckpointed := gs.lastCheckpointValid &&
		gs.lastCheckpointUpTo >= upToIndex &&
		bytes.Equal(gs.lastCheckpointSnap, gs.latestSnap) &&
		bytes.Equal(gs.lastCheckpointHS, gs.latestHS)

	if !alreadyCheckpointed {
		inner, err := encodeCompactCheckpointPayload(upToIndex, gs.latestHS, gs.latestSnap)
		if err != nil {
			return err
		}
		frame, err := encodeGroupWALFrame(walFrameKindCompactCheckpoint, groupKey, inner)
		if err != nil {
			return err
		}

		// Rotate to a fresh active segment when the current active segment has
		// data so the checkpoint sits cleanly ahead of older segments eligible
		// for GC while avoiding 0-byte interior segments.
		if s.activeFile == nil || s.activeSize > 0 {
			if err := s.rotateLocked(); err != nil {
				return err
			}
		}

		off := s.activeSize
		if err := s.appendFrameSyncLocked(frame); err != nil {
			return err
		}

		gs.recovered = nil
		gs.frameLocs = append(gs.frameLocs, groupFrameLoc{
			segSeq:       s.lastSeq,
			offset:       off,
			length:       uint32(len(frame)),
			maxEntryIdx:  0,
			isCheckpoint: true,
			hasHS:        len(gs.latestHS) > 0,
			hasSnap:      len(gs.latestSnap) > 0,
		})
		gs.lastCheckpointValid = true
		gs.lastCheckpointUpTo = upToIndex
		gs.lastCheckpointHS = append([]byte(nil), gs.latestHS...)
		gs.lastCheckpointSnap = append([]byte(nil), gs.latestSnap...)
		if len(gs.deferredCommitFrame) > 0 {
			gs.deferredCommitFrame = nil
			s.deferredCommitCount--
		}
	}

	if upToIndex > gs.compactedUpTo {
		gs.compactedUpTo = upToIndex
	}

	// Prune the contiguous oldest prefix of gs.frameLocs superseded by upToIndex
	// (preserving any term-conflict suffix truncation and always keeping the
	// trailing checkpoint frame).
	pruneGroupFrameLocs(gs, gs.compactedUpTo)

	// Carry forward any other groups whose frames in older segments contain no
	// uncompacted entries (e.g., metadata-only or already-compacted groups) so
	// idle groups do not pin superseded segments indefinitely.
	if len(s.segments) > 1 {
		activeSegSeq := s.segments[len(s.segments)-1].seq
		type carryItem struct {
			key   string
			state *groupWALState
			frame []byte
		}
		var carries []carryItem
		var totalCarryBytes int
		for gk, og := range s.groups {
			if gk == groupKey || len(og.frameLocs) == 0 || og.frameLocs[0].segSeq >= activeSegSeq {
				continue
			}
			if !groupHasOnlyCompactedFrames(og) {
				continue
			}
			inner, err := encodeCompactCheckpointPayload(og.compactedUpTo, og.latestHS, og.latestSnap)
			if err != nil {
				return err
			}
			frame, err := encodeGroupWALFrame(walFrameKindCompactCheckpoint, gk, inner)
			if err != nil {
				return err
			}
			carries = append(carries, carryItem{key: gk, state: og, frame: frame})
			totalCarryBytes += len(frame)
		}
		if len(carries) > 0 {
			if s.activeFile == nil {
				if err := s.rotateLocked(); err != nil {
					return err
				}
			}
			buf := make([]byte, totalCarryBytes)
			pos := 0
			for _, c := range carries {
				pos += copy(buf[pos:], c.frame)
			}
			startOff := s.activeSize
			if err := s.appendFrameSyncLocked(buf); err != nil {
				return err
			}
			relOff := startOff
			for _, c := range carries {
				og := c.state
				og.recovered = nil
				og.frameLocs = []groupFrameLoc{{
					segSeq:       s.lastSeq,
					offset:       relOff,
					length:       uint32(len(c.frame)),
					maxEntryIdx:  0,
					isCheckpoint: true,
					hasHS:        len(og.latestHS) > 0,
					hasSnap:      len(og.latestSnap) > 0,
				}}
				og.lastCheckpointValid = true
				og.lastCheckpointUpTo = og.compactedUpTo
				og.lastCheckpointHS = append([]byte(nil), og.latestHS...)
				og.lastCheckpointSnap = append([]byte(nil), og.latestSnap...)
				if len(og.deferredCommitFrame) > 0 {
					og.deferredCommitFrame = nil
					s.deferredCommitCount--
				}
				relOff += int64(len(c.frame))
			}
		}
	}

	// Determine the oldest segment still required by ANY known group.
	minLiveSegSeq := s.segments[len(s.segments)-1].seq
	for _, og := range s.groups {
		if len(og.frameLocs) > 0 && og.frameLocs[0].segSeq < minLiveSegSeq {
			minLiveSegSeq = og.frameLocs[0].segSeq
		}
	}

	if s.pendingCompactDirSync && !s.disableSync {
		if err := compactSyncDirW(s.world, s.dir); err != nil {
			return fmt.Errorf("safekeeper groupwal: sync dir after compact: %w", err)
		}
		s.pendingCompactDirSync = false
	}

	// Unlink contiguous oldest segments strictly below minLiveSegSeq (never
	// deleting the active segment or any segment still needed by any group).
	// Sync the directory after each unlink when !disableSync so an out-of-order
	// directory writeback or crash cannot persist a later unlink without an
	// earlier one, which would leave a gap and fail reopen with ErrCorruptWAL.
	removeCount := 0
	for i := 0; i < len(s.segments)-1; i++ {
		if s.segments[i].seq >= minLiveSegSeq {
			break
		}
		if err := s.fs.Remove(s.segments[i].path); err != nil && !errors.Is(err, os.ErrNotExist) {
			s.segments = s.segments[removeCount:]
			return fmt.Errorf("safekeeper groupwal: remove compacted segment %q: %w", s.segments[0].path, err)
		}
		delete(s.segBySeq, s.segments[i].seq)
		removeCount++
		if !s.disableSync {
			if err := compactSyncDirW(s.world, s.dir); err != nil {
				s.segments = s.segments[removeCount:]
				s.pendingCompactDirSync = true
				return fmt.Errorf("safekeeper groupwal: sync dir after compact: %w", err)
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

func pruneGroupFrameLocs(gs *groupWALState, upToIndex uint64) {
	if len(gs.frameLocs) <= 1 {
		return
	}
	// Never prune past the last checkpoint, nor past the latest frame carrying
	// HardState or Snapshot (e.g., when SaveCompactSnapshot(nil, snap) did not
	// include HardState, the earlier HardState frame must be retained until a
	// full CompactCheckpoint supersedes both).
	stopIdx := -1
	for i := len(gs.frameLocs) - 1; i >= 0; i-- {
		if gs.frameLocs[i].isCheckpoint {
			stopIdx = i
			break
		}
	}
	if stopIdx <= 0 {
		return
	}
	if len(gs.latestHS) > 0 {
		lastHS := -1
		for i := len(gs.frameLocs) - 1; i >= 0; i-- {
			if gs.frameLocs[i].hasHS {
				lastHS = i
				break
			}
		}
		if lastHS >= 0 && lastHS < stopIdx {
			stopIdx = lastHS
		}
	}
	if len(gs.latestSnap) > 0 {
		lastSnap := -1
		for i := len(gs.frameLocs) - 1; i >= 0; i-- {
			if gs.frameLocs[i].hasSnap {
				lastSnap = i
				break
			}
		}
		if lastSnap >= 0 && lastSnap < stopIdx {
			stopIdx = lastSnap
		}
	}
	if stopIdx <= 0 {
		return
	}
	prune := 0
	for i := 0; i < stopIdx; i++ {
		if gs.frameLocs[i].maxEntryIdx > upToIndex {
			break
		}
		prune++
	}
	if prune > 0 {
		rem := make([]groupFrameLoc, len(gs.frameLocs)-prune)
		copy(rem, gs.frameLocs[prune:])
		gs.frameLocs = rem
	}
}

func groupHasOnlyCompactedFrames(gs *groupWALState) bool {
	for _, loc := range gs.frameLocs {
		if loc.maxEntryIdx > gs.compactedUpTo {
			return false
		}
	}
	return true
}

func (s *GroupWALStore) rollbackActiveLocked(cause error) {
	truncErr := s.activeFile.Truncate(s.activeSize)
	_, seekErr := s.activeFile.Seek(s.activeSize, io.SeekStart)
	s.activePreallocSize = 0
	s.activeUseDSync = false
	s.activeDSyncProbed = false
	s.activeTruncateUnsynced = true
	if truncErr != nil || seekErr != nil {
		s.poisoned = fmt.Errorf("safekeeper groupwal: poisoned after rollback failure (cause=%v, truncate=%v, seek=%v)", cause, truncErr, seekErr)
	}
}

func (s *GroupWALStore) ensurePreallocLocked(endOffset int64) error {
	st := walPreallocState{
		preallocSize:     s.activePreallocSize,
		preallocDisabled: s.activePreallocDisabled,
		useDSync:         s.activeUseDSync,
		dsyncProbed:      s.activeDSyncProbed,
		truncateUnsynced: s.activeTruncateUnsynced,
		unsynced:         s.unsynced,
	}
	poisonErr, err := extendWALPrealloc("safekeeper groupwal", s.world, s.activeFile, s.activeSize, endOffset, s.maxSegmentBytes, s.disableSync, &st)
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

func (s *GroupWALStore) appendFrameSyncLocked(buf []byte) error {
	startOff := s.activeSize
	endOffset := startOff + int64(len(buf))
	if err := s.ensurePreallocLocked(endOffset); err != nil {
		return err
	}
	useDataSync := endOffset < s.activePreallocSize
	useDSync := useDataSync && s.activeUseDSync && !s.unsynced
	if err := writeAndSyncWALFrameAt(s.world, s.activeFile, buf, startOff, true, s.disableSync, useDataSync, useDSync); err != nil {
		s.rollbackActiveLocked(err)
		return fmt.Errorf("safekeeper groupwal: write frame: %w", err)
	}
	if !s.disableSync {
		s.fsyncCount.Add(1)
		s.unsynced = false
		if !useDataSync {
			s.activeTruncateUnsynced = false
		}
	} else {
		s.unsynced = true
	}
	s.activeSize = endOffset
	return nil
}

func (s *GroupWALStore) rotateLocked() error {
	if s.activeFile != nil {
		if s.activePreallocSize > s.activeSize {
			if err := s.activeFile.Truncate(s.activeSize); err != nil {
				return fmt.Errorf("safekeeper groupwal: truncate closing segment: %w", err)
			}
			s.activePreallocSize = 0
			s.activeUseDSync = false
			s.activeDSyncProbed = false
			s.activeTruncateUnsynced = true
		}
		if !s.disableSync && (s.unsynced || s.activeTruncateUnsynced) {
			if err := s.activeFile.Sync(); err != nil {
				return fmt.Errorf("safekeeper groupwal: sync closing segment: %w", err)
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
			return fmt.Errorf("safekeeper groupwal: close rotating segment: %w", err)
		}
	}

	nextSeq := s.lastSeq + 1
	path := filepath.Join(s.dir, segmentFilename(nextSeq))
	f, err := s.fs.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("safekeeper groupwal: create segment %q: %w", path, err)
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
						s.poisoned = fmt.Errorf("safekeeper groupwal: poisoned after failed rotation prealloc rollback cleanup %q: %v (truncate: %v, cause: %v)", path, rmErr, truncErr, err)
					}
					return fmt.Errorf("safekeeper groupwal: rollback preallocated segment %q: %w", path, truncErr)
				}
				preallocDisabled = true
				truncUnsynced = true
			} else {
				_ = f.Close()
				if rmErr := s.fs.Remove(path); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
					s.poisoned = fmt.Errorf("safekeeper groupwal: poisoned after failed rotation prealloc cleanup %q: %v (prealloc: %v)", path, rmErr, err)
				}
				return fmt.Errorf("safekeeper groupwal: preallocate segment %q: %w", path, err)
			}
		} else if written {
			preallocSize = target
			if target > 0 {
				supported, probeErr := probeWALPwritev2DSyncFn(s.world, f, 0)
				if probeErr != nil {
					_ = f.Close()
					if rmErr := s.fs.Remove(path); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
						s.poisoned = fmt.Errorf("safekeeper groupwal: poisoned after failed rotation probe cleanup %q: %v (probe: %v)", path, rmErr, probeErr)
					}
					return fmt.Errorf("safekeeper groupwal: probe RWF_DSYNC for segment %q: %w", path, probeErr)
				}
				useDSync = supported
				dsyncProbed = true
			}
		}
		if err := syncDirW(s.world, s.dir); err != nil {
			_ = f.Close()
			if rmErr := s.fs.Remove(path); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
				s.poisoned = fmt.Errorf("safekeeper groupwal: poisoned after failed rotation cleanup %q: %v (dir sync: %v)", path, rmErr, err)
			}
			return fmt.Errorf("safekeeper groupwal: sync dir for segment %q: %w", path, err)
		}
	}

	seg := &diskWALSegment{
		seq:  nextSeq,
		path: path,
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
	s.segments = append(s.segments, seg)
	s.segBySeq[nextSeq] = seg
	return nil
}

func encodeGroupBatchWALFrame(
	groupKey string,
	hs *raftpb.HardState,
	hasNewHS bool,
	snap *raftpb.Snapshot,
	hasSnap bool,
	entries []*raftpb.Entry,
) (frame, hsRaw, snapRaw []byte, batchMaxEntryIdx uint64, err error) {
	if len(groupKey) == 0 {
		return nil, nil, nil, 0, fmt.Errorf("%w: group key is empty", virtuallog.ErrInvalidConfig)
	}
	if uint64(len(groupKey)) > math.MaxUint32 {
		return nil, nil, nil, 0, fmt.Errorf("safekeeper groupwal: group key too large (%d bytes)", len(groupKey))
	}
	return encodeBatchWALFrameWithHeader(groupWALMagic, groupWALFormatVersion, groupKey, hs, hasNewHS, snap, hasSnap, entries)
}

func encodeGroupWALFrame(kind byte, groupKey string, innerPayload []byte) ([]byte, error) {
	if len(groupKey) == 0 {
		return nil, fmt.Errorf("%w: group key is empty", virtuallog.ErrInvalidConfig)
	}
	if uint64(len(groupKey)) > math.MaxUint32 {
		return nil, fmt.Errorf("safekeeper groupwal: group key too large (%d bytes)", len(groupKey))
	}
	payloadLen := uint64(4) + uint64(len(groupKey)) + uint64(len(innerPayload))
	if payloadLen > math.MaxUint32-walFrameMinBytes {
		return nil, fmt.Errorf("safekeeper groupwal: frame payload too large (%d bytes)", payloadLen)
	}
	frame := make([]byte, walFrameHeaderBytes+int(payloadLen)+walFrameTrailerBytes)
	copy(frame[0:4], groupWALMagic)
	frame[4] = groupWALFormatVersion
	frame[5] = kind
	binary.BigEndian.PutUint32(frame[6:10], uint32(payloadLen))
	hdrCRC := crc32.ChecksumIEEE(frame[0:walFrameHeaderPrefixBytes])
	binary.BigEndian.PutUint32(frame[walFrameHeaderPrefixBytes:walFrameHeaderBytes], hdrCRC)

	pos := walFrameHeaderBytes
	binary.BigEndian.PutUint32(frame[pos:pos+4], uint32(len(groupKey)))
	pos += 4
	pos += copy(frame[pos:], groupKey)
	pos += copy(frame[pos:], innerPayload)

	bodyCRC := crc32.Checksum(frame[:pos], walCRC32CTable)
	binary.BigEndian.PutUint32(frame[pos:], bodyCRC)
	return frame, nil
}

func decodeGroupWALPayload(kind byte, payload []byte) (string, decodedWALFrame, error) {
	if len(payload) < 4 {
		return "", decodedWALFrame{}, fmt.Errorf("%w: truncated group key length", ErrCorruptWAL)
	}
	gkLen := binary.BigEndian.Uint32(payload[0:4])
	if gkLen == 0 || uint64(len(payload)-4) < uint64(gkLen) {
		return "", decodedWALFrame{}, fmt.Errorf("%w: invalid group key length %d", ErrCorruptWAL, gkLen)
	}
	groupKey := string(payload[4 : 4+int(gkLen)])
	inner, err := decodeWALPayload(kind, payload[4+int(gkLen):])
	if err != nil {
		return "", decodedWALFrame{}, err
	}
	return groupKey, inner, nil
}

func decodeCompleteGroupFrame(raw []byte) (string, decodedWALFrame, error) {
	if len(raw) < walFrameMinBytes {
		return "", decodedWALFrame{}, fmt.Errorf("%w: truncated group WAL frame (%d bytes)", ErrCorruptWAL, len(raw))
	}
	if !bytes.Equal(raw[0:4], groupWALMagic) || raw[4] != groupWALFormatVersion {
		return "", decodedWALFrame{}, fmt.Errorf("%w: invalid group WAL frame magic/version", ErrCorruptWAL)
	}
	wantHdrCRC := binary.BigEndian.Uint32(raw[walFrameHeaderPrefixBytes:walFrameHeaderBytes])
	gotHdrCRC := crc32.ChecksumIEEE(raw[0:walFrameHeaderPrefixBytes])
	if gotHdrCRC != wantHdrCRC {
		return "", decodedWALFrame{}, fmt.Errorf("%w: group WAL header crc32 mismatch", ErrCorruptWAL)
	}
	kind := raw[5]
	payloadLen := uint64(binary.BigEndian.Uint32(raw[6:10]))
	total := uint64(walFrameHeaderBytes) + payloadLen + uint64(walFrameTrailerBytes)
	if total != uint64(len(raw)) {
		return "", decodedWALFrame{}, fmt.Errorf("%w: group WAL frame length mismatch (got %d, want %d)", ErrCorruptWAL, len(raw), total)
	}
	payloadEnd := len(raw) - walFrameTrailerBytes
	wantCRC := binary.BigEndian.Uint32(raw[payloadEnd:])
	gotCRC := crc32.Checksum(raw[:payloadEnd], walCRC32CTable)
	if gotCRC != wantCRC {
		return "", decodedWALFrame{}, fmt.Errorf("%w: group WAL body crc32c mismatch", ErrCorruptWAL)
	}
	return decodeGroupWALPayload(kind, raw[walFrameHeaderBytes:payloadEnd])
}

func scanGroupSegmentFile(
	fsys dst.FS,
	path string,
	seq uint64,
	isFirst bool,
	isLast bool,
	allowTruncate bool,
	disableSync bool,
	accs map[string]*walReplayAcc,
	groups map[string]*groupWALState,
) (int64, uint64, error) {
	validSize, maxIdx, _, err := scanGroupSegmentFileWithSync(fsys, path, seq, isFirst, isLast, allowTruncate, disableSync, accs, groups)
	return validSize, maxIdx, err
}

func scanGroupSegmentFileWithSync(
	fsys dst.FS,
	path string,
	seq uint64,
	isFirst bool,
	isLast bool,
	allowTruncate bool,
	disableSync bool,
	accs map[string]*walReplayAcc,
	groups map[string]*groupWALState,
) (int64, uint64, bool, error) {
	data, err := readFileFS(fsys, path)
	if err != nil {
		return 0, 0, false, fmt.Errorf("safekeeper groupwal: read segment %q: %w", path, err)
	}
	if len(data) == 0 {
		if !isLast {
			return 0, 0, false, fmt.Errorf("%w: empty non-final group WAL segment %q", ErrCorruptWAL, path)
		}
		return 0, 0, false, nil
	}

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
	var segMaxEntryIdx uint64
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
				return 0, 0, false, fmt.Errorf("%w: truncated header in group WAL segment %q at offset %d", ErrCorruptWAL, path, off)
			}
			truncated = true
			break
		}

		validHeader := bytes.Equal(data[off:off+4], groupWALMagic) &&
			data[off+4] == groupWALFormatVersion &&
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
				isTornHeaderPrefixIntoZeros(data[off:off+walFrameHeaderBytes], groupWALMagic, groupWALFormatVersion) {
				truncated = true
				break
			}
			return 0, 0, false, fmt.Errorf("%w: invalid frame header in group WAL segment %q at offset %d", ErrCorruptWAL, path, off)
		}

		wantHdrCRC := binary.BigEndian.Uint32(data[off+walFrameHeaderPrefixBytes : off+walFrameHeaderBytes])
		gotHdrCRC := crc32.ChecksumIEEE(data[off : off+walFrameHeaderPrefixBytes])
		if gotHdrCRC != wantHdrCRC {
			if canTruncateTailAt(off) &&
				len(data) > off+walFrameHeaderBytes &&
				isAllZero(data[off+walFrameHeaderBytes:]) &&
				isTornHeaderPrefixIntoZeros(data[off:off+walFrameHeaderBytes], groupWALMagic, groupWALFormatVersion) {
				truncated = true
				break
			}
			return 0, 0, false, fmt.Errorf("%w: header crc32 mismatch in group WAL segment %q at offset %d (got 0x%08x, want 0x%08x)", ErrCorruptWAL, path, off, gotHdrCRC, wantHdrCRC)
		}

		kind := data[off+5]
		payloadLen := uint64(binary.BigEndian.Uint32(data[off+6 : off+10]))
		total := uint64(walFrameHeaderBytes) + payloadLen + uint64(walFrameTrailerBytes)

		if total > uint64(rem) {
			if !canTruncateTailAt(off) {
				return 0, 0, false, fmt.Errorf("%w: truncated frame in group WAL segment %q at offset %d (need %d bytes, have %d)", ErrCorruptWAL, path, off, total, rem)
			}
			if hasSubsequentValidGroupFrame(data, off+4) {
				return 0, 0, false, fmt.Errorf("%w: corrupt frame length followed by valid frame in group WAL segment %q at offset %d", ErrCorruptWAL, path, off)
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
			return 0, 0, false, fmt.Errorf("%w: crc32c mismatch in group WAL segment %q at offset %d (got 0x%08x, want 0x%08x)", ErrCorruptWAL, path, off, gotCRC, wantCRC)
		}

		groupKey, decoded, err := decodeGroupWALPayload(kind, data[payloadStart:payloadEnd])
		if err != nil {
			return 0, 0, false, fmt.Errorf("%w: decode frame in group WAL segment %q at offset %d: %v", ErrCorruptWAL, path, off, err)
		}

		acc := accs[groupKey]
		if acc == nil {
			acc = newWALReplayAcc()
			accs[groupKey] = acc
		}
		acc.apply(decoded)

		var frameMaxEntryIdx uint64
		for _, e := range decoded.entries {
			if idx := e.GetIndex(); idx > frameMaxEntryIdx {
				frameMaxEntryIdx = idx
			}
		}
		if frameMaxEntryIdx > segMaxEntryIdx {
			segMaxEntryIdx = frameMaxEntryIdx
		}

		gs := groups[groupKey]
		if gs == nil {
			gs = &groupWALState{}
			groups[groupKey] = gs
		}
		if kind == walFrameKindCompactCheckpoint && decoded.compactedUpTo > gs.compactedUpTo {
			gs.compactedUpTo = decoded.compactedUpTo
		}
		gs.frameLocs = append(gs.frameLocs, groupFrameLoc{
			segSeq:       seq,
			offset:       int64(off),
			length:       uint32(total),
			maxEntryIdx:  frameMaxEntryIdx,
			isCheckpoint: kind == walFrameKindCompactCheckpoint,
			hasHS:        len(decoded.hsRaw) > 0,
			hasSnap:      len(decoded.snapRaw) > 0,
		})

		off = frameEnd
	}

	didSync := false
	if truncated && allowTruncate {
		f, err := fsys.OpenFile(path, os.O_WRONLY, 0o644)
		if err != nil {
			return 0, 0, false, fmt.Errorf("safekeeper groupwal: open %q for torn-tail truncate: %w", path, err)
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
			return 0, 0, false, fmt.Errorf("safekeeper groupwal: truncate torn tail %q: %w", path, truncErr)
		}
		if syncErr != nil {
			return 0, 0, false, fmt.Errorf("safekeeper groupwal: sync torn-tail truncate %q: %w", path, syncErr)
		}
		if closeErr != nil {
			return 0, 0, false, fmt.Errorf("safekeeper groupwal: close after torn-tail truncate %q: %w", path, closeErr)
		}
	}

	return int64(off), segMaxEntryIdx, didSync, nil
}

func hasSubsequentValidGroupFrame(data []byte, start int) bool {
	if start >= len(data) {
		return false
	}
	pos := start
	for pos < len(data) {
		rel := bytes.Index(data[pos:], groupWALMagic)
		if rel < 0 {
			return false
		}
		cand := pos + rel
		rem := len(data) - cand
		if rem < walFrameMinBytes {
			return false
		}
		if data[cand+4] == groupWALFormatVersion &&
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
					if _, _, err := decodeGroupWALPayload(data[cand+5], data[cand+walFrameHeaderBytes:payloadEnd]); err == nil {
						return true
					}
				}
			}
		}
		pos = cand + 1
	}
	return false
}

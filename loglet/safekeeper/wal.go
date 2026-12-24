package safekeeper

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"sort"
	"sync"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/virtuallog"
)

var (
	// ErrCorruptWAL indicates that a persisted WAL segment contains corrupt or
	// non-trailing truncated framing data.
	ErrCorruptWAL = errors.New("safekeeper: corrupt WAL")

	// ErrCompacted indicates that requested Raft log entries have already been
	// compacted away by a snapshot.
	ErrCompacted = errors.New("safekeeper: log entries compacted")

	// ErrWALLocked indicates that another writer already holds the exclusive
	// directory lock on the target DiskWALStore directory.
	ErrWALLocked = errors.New("safekeeper: WAL directory already locked")
)

const (
	frameKindCommand byte = 0x01
	frameKindSeal    byte = 0x02

	commandFrameHeaderBytes = 1 + 8     // kind + propID
	sealFrameBytes          = 1 + 8 + 8 // kind + propID + epoch
)

// WALState is the durable Raft WAL state loaded when restarting a Safekeeper node.
type WALState struct {
	HardState *raftpb.HardState
	Snapshot  *raftpb.Snapshot
	Entries   []*raftpb.Entry
}

// WALStore persists Raft HardState, Snapshot, and Entries durably across
// Safekeeper node crashes and restarts.
type WALStore interface {
	Save(hs *raftpb.HardState, snap *raftpb.Snapshot, entries []*raftpb.Entry) error
	Load() (WALState, error)
	Close() error
}

// CompactableWALStore is an optional extension implemented by WALStore backends
// that support local snapshot-backed log compaction. SaveCompactSnapshot
// persists a locally created snapshot and HardState while preserving retained
// entries strictly after snap.Metadata.Index (unlike WALStore.Save with a
// remote snapshot, which replaces the log and discards any divergent suffix).
// Compact then reclaims persisted entries/segments at or below upToIndex.
type CompactableWALStore interface {
	WALStore
	SaveCompactSnapshot(hs *raftpb.HardState, snap *raftpb.Snapshot) error
	Compact(upToIndex uint64) error
}

const (
	// memWALMaxSlabPayloadBytes is the maximum individual entry payload size
	// packed into a shared batch slab. Larger payloads are cloned independently
	// so partial compaction or rollback never pins a large discarded payload.
	memWALMaxSlabPayloadBytes = 256
	// memWALMaxSlabBytes bounds worst-case small-payload retention per slab.
	memWALMaxSlabBytes = 4096
	// memWALMaxSlabEntries bounds clonedEntryAlloc slab retention per batch.
	memWALMaxSlabEntries = 64
)

type clonedEntryAlloc struct {
	entry raftpb.Entry
	term  uint64
	index uint64
	typ   raftpb.EntryType
}

func cloneRaftEntryInto(dst *clonedEntryAlloc, src *raftpb.Entry, data []byte) *raftpb.Entry {
	if src == nil {
		return nil
	}
	if src.Term != nil {
		dst.term = *src.Term
		dst.entry.Term = &dst.term
	}
	if src.Index != nil {
		dst.index = *src.Index
		dst.entry.Index = &dst.index
	}
	if src.Type != nil {
		dst.typ = *src.Type
		dst.entry.Type = &dst.typ
	}
	if len(src.Data) > 0 {
		copy(data, src.Data)
		dst.entry.Data = data
	} else if src.Data != nil {
		dst.entry.Data = []byte{}
	}
	if u := src.ProtoReflect().GetUnknown(); len(u) > 0 {
		dst.entry.ProtoReflect().SetUnknown(bytes.Clone(u))
	}
	return &dst.entry
}

// cloneRaftEntry returns a deep copy of e, isolating all proto2 pointer scalar
// fields (Term, Index, Type), payload bytes, and unknown protobuf fields.
func cloneRaftEntry(e *raftpb.Entry) *raftpb.Entry {
	if e == nil {
		return nil
	}
	var data []byte
	if len(e.Data) > 0 {
		data = make([]byte, len(e.Data))
	}
	return cloneRaftEntryInto(&clonedEntryAlloc{}, e, data)
}

type clonedHardStateAlloc struct {
	hs     raftpb.HardState
	term   uint64
	vote   uint64
	commit uint64
}

func copyHardStateInto(dst *clonedHardStateAlloc, src *raftpb.HardState) *raftpb.HardState {
	dst.hs.Term = nil
	dst.hs.Vote = nil
	dst.hs.Commit = nil
	if src.Term != nil {
		dst.term = *src.Term
		dst.hs.Term = &dst.term
	}
	if src.Vote != nil {
		dst.vote = *src.Vote
		dst.hs.Vote = &dst.vote
	}
	if src.Commit != nil {
		dst.commit = *src.Commit
		dst.hs.Commit = &dst.commit
	}
	if u := src.ProtoReflect().GetUnknown(); len(u) > 0 {
		dst.hs.ProtoReflect().SetUnknown(bytes.Clone(u))
	} else if len(dst.hs.ProtoReflect().GetUnknown()) > 0 {
		dst.hs.ProtoReflect().SetUnknown(nil)
	}
	return &dst.hs
}

// cloneHardState returns a zero-reflection deep copy of hs, isolating all three
// proto2 *uint64 scalar pointer fields (Term, Vote, Commit).
func cloneHardState(hs *raftpb.HardState) *raftpb.HardState {
	if hs == nil {
		return nil
	}
	var alloc clonedHardStateAlloc
	return copyHardStateInto(&alloc, hs)
}

func cloneSnapshot(snap *raftpb.Snapshot) *raftpb.Snapshot {
	if snap == nil {
		return nil
	}
	return proto.Clone(snap).(*raftpb.Snapshot)
}

func isStrictlyAscending(entries []*raftpb.Entry) bool {
	for i := 1; i < len(entries); i++ {
		if entries[i].GetIndex() <= entries[i-1].GetIndex() {
			return false
		}
	}
	return true
}

// MemoryWALStore is an in-memory durable WALStore that survives node crashes
// and restarts while cloning protobuf state defensively.
type MemoryWALStore struct {
	mu              sync.Mutex
	hs              *raftpb.HardState
	hsAlloc         clonedHardStateAlloc
	snap            *raftpb.Snapshot
	latestSnapIndex uint64
	entries         []*raftpb.Entry
}

var (
	_ WALStore            = (*MemoryWALStore)(nil)
	_ CompactableWALStore = (*MemoryWALStore)(nil)
)

// NewMemoryWALStore constructs an empty MemoryWALStore.
func NewMemoryWALStore() *MemoryWALStore {
	return &MemoryWALStore{}
}

func (s *MemoryWALStore) maybeShrinkEntriesLocked() {
	rem := len(s.entries)
	if cap(s.entries) > 1024 && rem*4 < cap(s.entries) {
		shrunk := make([]*raftpb.Entry, rem)
		copy(shrunk, s.entries)
		s.entries = shrunk
	}
}

func releaseDiscardedEntries(discarded []*raftpb.Entry) {
	for _, e := range discarded {
		if e != nil {
			*e = raftpb.Entry{}
		}
	}
}

func (s *MemoryWALStore) pruneEntriesUpToLocked(cutoff uint64) {
	if len(s.entries) == 0 {
		return
	}
	keep := sort.Search(len(s.entries), func(i int) bool {
		return s.entries[i].GetIndex() > cutoff
	})
	if keep == 0 {
		return
	}
	releaseDiscardedEntries(s.entries[:keep])
	rem := copy(s.entries, s.entries[keep:])
	clear(s.entries[rem:])
	s.entries = s.entries[:rem]
	s.maybeShrinkEntriesLocked()
}

func isLargeEntryForSlab(e *raftpb.Entry) bool {
	return len(e.Data) > memWALMaxSlabPayloadBytes || len(e.ProtoReflect().GetUnknown()) > memWALMaxSlabPayloadBytes
}

func nextSmallEntrySlabCount(entries []*raftpb.Entry) int {
	count := 0
	for _, e := range entries {
		if e == nil || isLargeEntryForSlab(e) {
			continue
		}
		count++
		if count == memWALMaxSlabEntries {
			break
		}
	}
	return count
}

func nextSmallPayloadSlabSize(entries []*raftpb.Entry) int {
	total := 0
	for _, e := range entries {
		if e == nil || isLargeEntryForSlab(e) {
			continue
		}
		n := len(e.Data)
		if n == 0 {
			continue
		}
		if total+n > memWALMaxSlabBytes {
			break
		}
		total += n
	}
	return total
}

func (s *MemoryWALStore) appendClonedEntriesLocked(entries []*raftpb.Entry) {
	if len(entries) == 1 {
		s.entries = append(s.entries, cloneRaftEntry(entries[0]))
		return
	}
	s.entries = slices.Grow(s.entries, len(entries))
	var (
		allocs   []clonedEntryAlloc
		allocIdx int
		slab     []byte
		slabOff  int
	)
	for i, e := range entries {
		if e == nil {
			s.entries = append(s.entries, nil)
			continue
		}
		if isLargeEntryForSlab(e) {
			s.entries = append(s.entries, cloneRaftEntry(e))
			continue
		}
		if allocIdx == len(allocs) {
			allocs = make([]clonedEntryAlloc, nextSmallEntrySlabCount(entries[i:]))
			allocIdx = 0
		}
		dst := &allocs[allocIdx]
		allocIdx++

		var d []byte
		if n := len(e.Data); n > 0 {
			if slabOff+n > len(slab) {
				slab = make([]byte, nextSmallPayloadSlabSize(entries[i:]))
				slabOff = 0
			}
			d = slab[slabOff : slabOff+n : slabOff+n]
			slabOff += n
		}
		s.entries = append(s.entries, cloneRaftEntryInto(dst, e, d))
	}
}

// Save atomically persists hs, snap, and entries into the in-memory WAL.
// When snap is non-empty (remote snapshot installation from Raft Ready), all
// prior entries—including any divergent uncommitted suffix above snapIdx—are
// discarded before appending entries from the same batch, mirroring
// raft.MemoryStorage.ApplySnapshot.
func (s *MemoryWALStore) Save(hs *raftpb.HardState, snap *raftpb.Snapshot, entries []*raftpb.Entry) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if !raft.IsEmptySnap(snap) {
		s.snap = cloneSnapshot(snap)
		s.latestSnapIndex = snap.GetMetadata().GetIndex()
		releaseDiscardedEntries(s.entries)
		clear(s.entries)
		s.entries = s.entries[:0]
		s.maybeShrinkEntriesLocked()
	}

	if len(entries) > 0 {
		ascending := isStrictlyAscending(entries)
		if ascending && (len(s.entries) == 0 || entries[0].GetIndex() > s.entries[len(s.entries)-1].GetIndex()) {
			s.appendClonedEntriesLocked(entries)
		} else {
			first := entries[0].GetIndex()
			cut := sort.Search(len(s.entries), func(i int) bool {
				return s.entries[i].GetIndex() >= first
			})
			if cut < len(s.entries) {
				releaseDiscardedEntries(s.entries[cut:])
				clear(s.entries[cut:])
				s.entries = s.entries[:cut]
			}
			if ascending {
				s.appendClonedEntriesLocked(entries)
			} else {
				for _, e := range entries {
					idx := e.GetIndex()
					cloned := cloneRaftEntry(e)
					n := len(s.entries)
					if n == 0 || idx > s.entries[n-1].GetIndex() {
						s.entries = append(s.entries, cloned)
						continue
					}
					pos := sort.Search(n, func(i int) bool {
						return s.entries[i].GetIndex() >= idx
					})
					if pos < n && s.entries[pos].GetIndex() == idx {
						if prev := s.entries[pos]; prev != nil {
							*prev = raftpb.Entry{}
						}
						s.entries[pos] = cloned
					} else {
						s.entries = slices.Insert(s.entries, pos, cloned)
					}
				}
			}
			s.maybeShrinkEntriesLocked()
		}
	}

	if !raft.IsEmptyHardState(hs) {
		s.hs = copyHardStateInto(&s.hsAlloc, hs)
	}
	return nil
}

// Load reconstructs a defensive copy of the persisted WALState in index order.
func (s *MemoryWALStore) Load() (WALState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	var st WALState
	if s.hs != nil {
		st.HardState = cloneHardState(s.hs)
	}
	if s.snap != nil {
		st.Snapshot = cloneSnapshot(s.snap)
	}
	if len(s.entries) > 0 {
		st.Entries = make([]*raftpb.Entry, len(s.entries))
		for i, e := range s.entries {
			st.Entries[i] = cloneRaftEntry(e)
		}
	}
	return st, nil
}

// SaveCompactSnapshot persists a locally created compaction snapshot and
// HardState while preserving retained entries with index > snap.Metadata.Index.
func (s *MemoryWALStore) SaveCompactSnapshot(hs *raftpb.HardState, snap *raftpb.Snapshot) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if !raft.IsEmptySnap(snap) {
		s.snap = cloneSnapshot(snap)
		snapIdx := snap.GetMetadata().GetIndex()
		s.latestSnapIndex = snapIdx
		s.pruneEntriesUpToLocked(snapIdx)
	}
	if !raft.IsEmptyHardState(hs) {
		s.hs = copyHardStateInto(&s.hsAlloc, hs)
	}
	return nil
}

// Compact removes persisted entries with index <= upToIndex while preserving
// the latest HardState and Snapshot. Rejects any upToIndex > saved snapshot
// index so callers can never compact away entries not covered by a snapshot.
func (s *MemoryWALStore) Compact(upToIndex uint64) error {
	if upToIndex == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if upToIndex > s.latestSnapIndex {
		return fmt.Errorf("%w: cannot compact index %d beyond saved snapshot index %d",
			virtuallog.ErrInvalidConfig, upToIndex, s.latestSnapIndex)
	}

	s.pruneEntriesUpToLocked(upToIndex)
	return nil
}

// Close is a no-op for MemoryWALStore so crashed nodes can restart from it.
func (s *MemoryWALStore) Close() error {
	return nil
}

func encodeCommandFrame(propID uint64, env replication.CommandEnvelope) ([]byte, error) {
	wireEnv := env
	wireEnv.Version = replication.EnvelopeVersionV1
	// replication.EncodeEnvelope requires Index >= 1; actual Raft Term and
	// Index are stamped upon commit.
	if wireEnv.Watermark.Index == 0 {
		wireEnv.Watermark.Index = 1
	}
	rawEnv, err := replication.EncodeEnvelope(wireEnv)
	if err != nil {
		return nil, err
	}
	buf := make([]byte, commandFrameHeaderBytes+len(rawEnv))
	buf[0] = frameKindCommand
	binary.BigEndian.PutUint64(buf[1:9], propID)
	copy(buf[9:], rawEnv)
	return buf, nil
}

func encodeSealFrame(propID, epoch uint64) []byte {
	buf := make([]byte, sealFrameBytes)
	buf[0] = frameKindSeal
	binary.BigEndian.PutUint64(buf[1:9], propID)
	binary.BigEndian.PutUint64(buf[9:17], epoch)
	return buf
}

type decodedFrame struct {
	kind   byte
	propID uint64
	epoch  uint64
	env    replication.CommandEnvelope
}

func decodeFrame(raw []byte) (decodedFrame, error) {
	if len(raw) == 0 {
		return decodedFrame{}, errors.New("safekeeper: empty frame")
	}
	switch raw[0] {
	case frameKindCommand:
		if len(raw) <= commandFrameHeaderBytes {
			return decodedFrame{}, fmt.Errorf("safekeeper: truncated command frame (%d bytes)", len(raw))
		}
		propID := binary.BigEndian.Uint64(raw[1:9])
		env, err := replication.DecodeEnvelope(raw[9:])
		if err != nil {
			return decodedFrame{}, err
		}
		return decodedFrame{
			kind:   frameKindCommand,
			propID: propID,
			epoch:  env.Watermark.Epoch,
			env:    env,
		}, nil
	case frameKindSeal:
		if len(raw) != sealFrameBytes {
			return decodedFrame{}, fmt.Errorf("safekeeper: invalid seal frame length %d", len(raw))
		}
		return decodedFrame{
			kind:   frameKindSeal,
			propID: binary.BigEndian.Uint64(raw[1:9]),
			epoch:  binary.BigEndian.Uint64(raw[9:17]),
		}, nil
	default:
		return decodedFrame{}, fmt.Errorf("safekeeper: unknown frame kind 0x%02x", raw[0])
	}
}

// peekCommandPropID extracts propID from a command frame header without
// decoding the inner CommandEnvelope payload.
func peekCommandPropID(raw []byte) (uint64, bool) {
	if len(raw) <= commandFrameHeaderBytes || raw[0] != frameKindCommand {
		return 0, false
	}
	return binary.BigEndian.Uint64(raw[1:9]), true
}

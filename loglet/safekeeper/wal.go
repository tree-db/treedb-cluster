package safekeeper

import (
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"sync"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"treedb.dev/replication"

	"github.com/tree-db/treedb-cluster/virtuallog"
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

// MemoryWALStore is an in-memory durable WALStore that survives node crashes
// and restarts while cloning protobuf state defensively.
type MemoryWALStore struct {
	mu              sync.Mutex
	hs              []byte
	snap            []byte
	latestSnapIndex uint64
	entries         map[uint64][]byte
	maxIndex        uint64
}

var (
	_ WALStore            = (*MemoryWALStore)(nil)
	_ CompactableWALStore = (*MemoryWALStore)(nil)
)

// NewMemoryWALStore constructs an empty MemoryWALStore.
func NewMemoryWALStore() *MemoryWALStore {
	return &MemoryWALStore{
		entries: make(map[uint64][]byte),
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
		raw, err := proto.Marshal(snap)
		if err != nil {
			return fmt.Errorf("safekeeper wal: marshal snapshot: %w", err)
		}
		s.snap = raw
		snapIdx := snap.GetMetadata().GetIndex()
		s.latestSnapIndex = snapIdx
		clear(s.entries)
		s.maxIndex = snapIdx
	}

	if len(entries) > 0 {
		first := entries[0].GetIndex()
		// Truncate any conflicting suffix from a superseded term without
		// scanning the entire map on sequential appends.
		if first <= s.maxIndex {
			if s.maxIndex-first < uint64(len(s.entries)) {
				for idx := first; idx <= s.maxIndex; idx++ {
					delete(s.entries, idx)
				}
			} else {
				for idx := range s.entries {
					if idx >= first {
						delete(s.entries, idx)
					}
				}
			}
			if first > 0 {
				s.maxIndex = first - 1
			} else {
				s.maxIndex = 0
			}
		}
		for _, e := range entries {
			raw, err := proto.Marshal(e)
			if err != nil {
				return fmt.Errorf("safekeeper wal: marshal entry %d: %w", e.GetIndex(), err)
			}
			idx := e.GetIndex()
			s.entries[idx] = raw
			if idx > s.maxIndex {
				s.maxIndex = idx
			}
		}
	}

	if !raft.IsEmptyHardState(hs) {
		raw, err := proto.Marshal(hs)
		if err != nil {
			return fmt.Errorf("safekeeper wal: marshal hardstate: %w", err)
		}
		s.hs = raw
	}
	return nil
}

// Load reconstructs a defensive copy of the persisted WALState in index order.
func (s *MemoryWALStore) Load() (WALState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	var st WALState
	if len(s.hs) > 0 {
		hs := &raftpb.HardState{}
		if err := proto.Unmarshal(s.hs, hs); err != nil {
			return WALState{}, fmt.Errorf("safekeeper wal: unmarshal hardstate: %w", err)
		}
		st.HardState = hs
	}
	if len(s.snap) > 0 {
		snap := &raftpb.Snapshot{}
		if err := proto.Unmarshal(s.snap, snap); err != nil {
			return WALState{}, fmt.Errorf("safekeeper wal: unmarshal snapshot: %w", err)
		}
		st.Snapshot = snap
	}

	if len(s.entries) > 0 {
		indices := make([]uint64, 0, len(s.entries))
		for idx := range s.entries {
			indices = append(indices, idx)
		}
		slices.Sort(indices)
		st.Entries = make([]*raftpb.Entry, 0, len(indices))
		for _, idx := range indices {
			raw := s.entries[idx]
			e := &raftpb.Entry{}
			if err := proto.Unmarshal(raw, e); err != nil {
				return WALState{}, fmt.Errorf("safekeeper wal: unmarshal entry %d: %w", idx, err)
			}
			st.Entries = append(st.Entries, e)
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
		raw, err := proto.Marshal(snap)
		if err != nil {
			return fmt.Errorf("safekeeper wal: marshal compact snapshot: %w", err)
		}
		s.snap = raw
		snapIdx := snap.GetMetadata().GetIndex()
		s.latestSnapIndex = snapIdx
		var newMax uint64 = snapIdx
		for idx := range s.entries {
			if idx <= snapIdx {
				delete(s.entries, idx)
				continue
			}
			if idx > newMax {
				newMax = idx
			}
		}
		s.maxIndex = newMax
	}
	if !raft.IsEmptyHardState(hs) {
		raw, err := proto.Marshal(hs)
		if err != nil {
			return fmt.Errorf("safekeeper wal: marshal hardstate: %w", err)
		}
		s.hs = raw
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

	newMax := s.latestSnapIndex
	for idx := range s.entries {
		if idx <= upToIndex {
			delete(s.entries, idx)
			continue
		}
		if idx > newMax {
			newMax = idx
		}
	}
	s.maxIndex = newMax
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

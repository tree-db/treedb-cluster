package safekeeper

import (
	"encoding/binary"
	"errors"
	"fmt"
	"sync"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"treedb.dev/replication"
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

// MemoryWALStore is an in-memory durable WALStore that survives node crashes
// and restarts while cloning protobuf state defensively.
type MemoryWALStore struct {
	mu       sync.Mutex
	hs       []byte
	snap     []byte
	entries  map[uint64][]byte
	maxIndex uint64
}

var _ WALStore = (*MemoryWALStore)(nil)

// NewMemoryWALStore constructs an empty MemoryWALStore.
func NewMemoryWALStore() *MemoryWALStore {
	return &MemoryWALStore{
		entries: make(map[uint64][]byte),
	}
}

// Save atomically persists hs, snap, and entries into the in-memory WAL.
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
		for idx := range s.entries {
			if idx <= snapIdx {
				delete(s.entries, idx)
			}
		}
		if snapIdx > s.maxIndex {
			s.maxIndex = snapIdx
		}
	}

	if len(entries) > 0 {
		first := entries[0].GetIndex()
		// Truncate any conflicting suffix from a superseded term.
		for idx := range s.entries {
			if idx >= first {
				delete(s.entries, idx)
			}
		}
		if first > 0 && first-1 < s.maxIndex {
			s.maxIndex = first - 1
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
		var minIdx uint64
		for idx := range s.entries {
			if minIdx == 0 || idx < minIdx {
				minIdx = idx
			}
		}
		st.Entries = make([]*raftpb.Entry, 0, len(s.entries))
		for idx := minIdx; idx <= s.maxIndex; idx++ {
			raw, ok := s.entries[idx]
			if !ok {
				continue
			}
			e := &raftpb.Entry{}
			if err := proto.Unmarshal(raw, e); err != nil {
				return WALState{}, fmt.Errorf("safekeeper wal: unmarshal entry %d: %w", idx, err)
			}
			st.Entries = append(st.Entries, e)
		}
	}
	return st, nil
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

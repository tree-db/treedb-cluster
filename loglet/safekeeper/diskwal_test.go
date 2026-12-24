package safekeeper_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/loglet/safekeeper"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

func makeHS(term, vote, commit uint64) *raftpb.HardState {
	return &raftpb.HardState{
		Term:   proto.Uint64(term),
		Vote:   proto.Uint64(vote),
		Commit: proto.Uint64(commit),
	}
}

func makeEntry(term, index uint64, data []byte) *raftpb.Entry {
	return &raftpb.Entry{
		Term:  proto.Uint64(term),
		Index: proto.Uint64(index),
		Type:  raftpb.EntryNormal.Enum(),
		Data:  data,
	}
}

func makeSnap(term, index uint64, data []byte, voters []uint64) *raftpb.Snapshot {
	return &raftpb.Snapshot{
		Data: data,
		Metadata: &raftpb.SnapshotMetadata{
			Index: proto.Uint64(index),
			Term:  proto.Uint64(term),
			ConfState: &raftpb.ConfState{
				Voters: voters,
			},
		},
	}
}

func listSegFiles(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir(%q): %v", dir, err)
	}
	var names []string
	for _, de := range entries {
		if !de.IsDir() && strings.HasPrefix(de.Name(), "wal-") && strings.HasSuffix(de.Name(), ".seg") {
			names = append(names, de.Name())
		}
	}
	slices.Sort(names)
	return names
}

func TestDiskWALStore_RoundTripAndTermConflictOverwrite(t *testing.T) {
	dir := t.TempDir()
	wal, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{})
	if err != nil {
		t.Fatalf("OpenDiskWALStore: %v", err)
	}

	// Empty WAL loads cleanly.
	empty, err := wal.Load()
	if err != nil {
		t.Fatalf("Load empty: %v", err)
	}
	if empty.HardState != nil || empty.Snapshot != nil || len(empty.Entries) != 0 {
		t.Fatalf("expected empty WALState, got %+v", empty)
	}

	// Save HardState + Entries in term 1.
	hs1 := makeHS(1, 1, 1)
	ents1 := []*raftpb.Entry{
		makeEntry(1, 1, []byte("e1")),
		makeEntry(1, 2, []byte("e2-old")),
		makeEntry(1, 3, []byte("e3-old")),
	}
	if err := wal.Save(hs1, nil, ents1); err != nil {
		t.Fatalf("Save batch 1: %v", err)
	}

	// Load on already-open store (KillNode -> RestartNode path).
	stOpen, err := wal.Load()
	if err != nil {
		t.Fatalf("Load open: %v", err)
	}
	if stOpen.HardState.GetTerm() != 1 || stOpen.HardState.GetCommit() != 1 || len(stOpen.Entries) != 3 {
		t.Fatalf("unexpected open WALState: hs=%+v len(entries)=%d", stOpen.HardState, len(stOpen.Entries))
	}

	// Overwrite suffix starting at index 2 with term 2 (Raft conflict truncation).
	hs2 := makeHS(2, 2, 2)
	ents2 := []*raftpb.Entry{
		makeEntry(2, 2, []byte("e2-new")),
	}
	if err := wal.Save(hs2, nil, ents2); err != nil {
		t.Fatalf("Save batch 2 (conflict overwrite): %v", err)
	}

	// Close and reopen from disk.
	if err := wal.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// Second Close is idempotent.
	if err := wal.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}

	wal2, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{})
	if err != nil {
		t.Fatalf("reopen OpenDiskWALStore: %v", err)
	}
	defer func() { _ = wal2.Close() }()

	st, err := wal2.Load()
	if err != nil {
		t.Fatalf("Load reopened: %v", err)
	}
	if st.HardState.GetTerm() != 2 || st.HardState.GetVote() != 2 || st.HardState.GetCommit() != 2 {
		t.Fatalf("unexpected HardState after reopen: %+v", st.HardState)
	}
	if len(st.Entries) != 2 {
		t.Fatalf("expected 2 entries after term-conflict suffix truncation, got %d", len(st.Entries))
	}
	if st.Entries[0].GetIndex() != 1 || string(st.Entries[0].GetData()) != "e1" {
		t.Fatalf("unexpected entry 0: %+v", st.Entries[0])
	}
	if st.Entries[1].GetIndex() != 2 || st.Entries[1].GetTerm() != 2 || string(st.Entries[1].GetData()) != "e2-new" {
		t.Fatalf("unexpected entry 1: %+v", st.Entries[1])
	}

	// Save a snapshot at index 2 + subsequent entry 3, reopen and verify.
	snap := makeSnap(2, 2, []byte("snap-meta"), []uint64{1, 2, 3})
	hs3 := makeHS(2, 2, 3)
	ents3 := []*raftpb.Entry{
		makeEntry(2, 3, []byte("e3-after-snap")),
	}
	if err := wal2.Save(hs3, snap, ents3); err != nil {
		t.Fatalf("Save snapshot + entry 3: %v", err)
	}
	if err := wal2.Close(); err != nil {
		t.Fatalf("Close wal2: %v", err)
	}

	wal3, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{})
	if err != nil {
		t.Fatalf("reopen wal3: %v", err)
	}
	defer func() { _ = wal3.Close() }()

	st3, err := wal3.Load()
	if err != nil {
		t.Fatalf("Load wal3: %v", err)
	}
	if st3.Snapshot == nil || st3.Snapshot.GetMetadata().GetIndex() != 2 || string(st3.Snapshot.GetData()) != "snap-meta" {
		t.Fatalf("unexpected Snapshot after reopen: %+v", st3.Snapshot)
	}
	if len(st3.Entries) != 1 || st3.Entries[0].GetIndex() != 3 || string(st3.Entries[0].GetData()) != "e3-after-snap" {
		t.Fatalf("unexpected Entries after snapshot reopen: %+v", st3.Entries)
	}
}

func TestDiskWALStore_TornTailTruncationAtEOF(t *testing.T) {
	cases := []struct {
		name      string
		mutateEOF func(raw []byte, frame2Start int) []byte
	}{
		{
			name: "partial_header_at_eof",
			mutateEOF: func(raw []byte, frame2Start int) []byte {
				// Keep frame 1 + 6 bytes of frame 2 header.
				return raw[:frame2Start+6]
			},
		},
		{
			name: "partial_payload_at_eof",
			mutateEOF: func(raw []byte, frame2Start int) []byte {
				// Truncate 5 bytes off the end of frame 2.
				return raw[:len(raw)-5]
			},
		},
		{
			name: "zero_padded_tail_at_eof",
			mutateEOF: func(raw []byte, frame2Start int) []byte {
				// Trailing zero-filled preallocated tail bytes after frame 1.
				return append(append([]byte(nil), raw[:frame2Start]...), make([]byte, 32)...)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			wal, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{})
			if err != nil {
				t.Fatalf("OpenDiskWALStore: %v", err)
			}
			if err := wal.Save(
				makeHS(1, 1, 1),
				nil,
				[]*raftpb.Entry{makeEntry(1, 1, []byte("valid-1"))},
			); err != nil {
				t.Fatalf("Save 1: %v", err)
			}
			if err := wal.Close(); err != nil {
				t.Fatalf("Close after frame 1: %v", err)
			}
			segs := listSegFiles(t, dir)
			if len(segs) != 1 {
				t.Fatalf("expected 1 segment, got %v", segs)
			}
			segPath := filepath.Join(dir, segs[0])
			fi1, err := os.Stat(segPath)
			if err != nil {
				t.Fatalf("Stat after frame 1: %v", err)
			}
			frame2Start := int(fi1.Size())

			wal, err = safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{})
			if err != nil {
				t.Fatalf("reopen before frame 2: %v", err)
			}
			if err := wal.Save(
				makeHS(1, 1, 2),
				nil,
				[]*raftpb.Entry{makeEntry(1, 2, bytes.Repeat([]byte("b"), 128))},
			); err != nil {
				t.Fatalf("Save 2: %v", err)
			}
			if err := wal.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			raw, err := os.ReadFile(segPath)
			if err != nil {
				t.Fatalf("ReadFile: %v", err)
			}
			mutated := tc.mutateEOF(raw, frame2Start)
			if err := os.WriteFile(segPath, mutated, 0o644); err != nil {
				t.Fatalf("WriteFile mutated: %v", err)
			}

			reopened, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{})
			if err != nil {
				t.Fatalf("OpenDiskWALStore after torn tail: %v", err)
			}

			st, err := reopened.Load()
			if err != nil {
				_ = reopened.Close()
				t.Fatalf("Load after torn tail: %v", err)
			}
			if st.HardState.GetCommit() != 1 || len(st.Entries) != 1 || string(st.Entries[0].GetData()) != "valid-1" {
				_ = reopened.Close()
				t.Fatalf("unexpected state after torn-tail recovery: hs=%+v entries=%+v", st.HardState, st.Entries)
			}
			if err := reopened.Close(); err != nil {
				t.Fatalf("Close after torn-tail recovery: %v", err)
			}

			// Segment file must be truncated back to exact end of frame 1.
			fiAfter, err := os.Stat(segPath)
			if err != nil {
				t.Fatalf("Stat after recovery: %v", err)
			}
			if fiAfter.Size() != int64(frame2Start) {
				t.Fatalf("segment size after torn-tail recovery = %d, want %d", fiAfter.Size(), frame2Start)
			}

			reopened2, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{})
			if err != nil {
				t.Fatalf("reopen2 after torn-tail recovery: %v", err)
			}
			defer func() { _ = reopened2.Close() }()

			// Appending new frames after torn-tail truncation must work cleanly.
			if err := reopened2.Save(
				makeHS(1, 1, 2),
				nil,
				[]*raftpb.Entry{makeEntry(1, 2, []byte("valid-2-after-recover"))},
			); err != nil {
				t.Fatalf("Save after recovery: %v", err)
			}
			st2, err := reopened2.Load()
			if err != nil {
				t.Fatalf("Load after post-recovery Save: %v", err)
			}
			if len(st2.Entries) != 2 || string(st2.Entries[1].GetData()) != "valid-2-after-recover" {
				t.Fatalf("unexpected entries after post-recovery Save: %+v", st2.Entries)
			}
		})
	}
}

func TestDiskWALStore_MidFileAndEarlierSegmentCorruptionFailsClosed(t *testing.T) {
	t.Run("mid_segment_payload_corruption", func(t *testing.T) {
		dir := t.TempDir()
		wal, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{})
		if err != nil {
			t.Fatalf("OpenDiskWALStore: %v", err)
		}
		for i := uint64(1); i <= 3; i++ {
			if err := wal.Save(
				makeHS(1, 0, i),
				nil,
				[]*raftpb.Entry{makeEntry(1, i, []byte(fmt.Sprintf("rec-%d", i)))},
			); err != nil {
				t.Fatalf("Save %d: %v", i, err)
			}
		}
		_ = wal.Close()

		segPath := filepath.Join(dir, listSegFiles(t, dir)[0])
		raw, err := os.ReadFile(segPath)
		if err != nil {
			t.Fatalf("ReadFile: %v", err)
		}
		// Flip a payload byte in frame 1 (followed by frames 2 and 3).
		raw[15] ^= 0x55
		if err := os.WriteFile(segPath, raw, 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}

		if _, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{}); !errors.Is(err, safekeeper.ErrCorruptWAL) {
			t.Fatalf("expected ErrCorruptWAL for mid-segment payload corruption, got %v", err)
		}
	})

	t.Run("mid_segment_magic_corruption", func(t *testing.T) {
		dir := t.TempDir()
		wal, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{})
		if err != nil {
			t.Fatalf("OpenDiskWALStore: %v", err)
		}
		for i := uint64(1); i <= 3; i++ {
			if err := wal.Save(
				makeHS(1, 0, i),
				nil,
				[]*raftpb.Entry{makeEntry(1, i, []byte(fmt.Sprintf("rec-%d", i)))},
			); err != nil {
				t.Fatalf("Save %d: %v", i, err)
			}
		}
		_ = wal.Close()

		segPath := filepath.Join(dir, listSegFiles(t, dir)[0])
		raw, err := os.ReadFile(segPath)
		if err != nil {
			t.Fatalf("ReadFile: %v", err)
		}
		raw[0] = 'X' // Corrupt magic of frame 1 while frames 2 and 3 remain valid.
		if err := os.WriteFile(segPath, raw, 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}

		if _, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{}); !errors.Is(err, safekeeper.ErrCorruptWAL) {
			t.Fatalf("expected ErrCorruptWAL for mid-segment magic corruption, got %v", err)
		}
	})

	t.Run("mid_segment_length_corruption", func(t *testing.T) {
		dir := t.TempDir()
		wal, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{})
		if err != nil {
			t.Fatalf("OpenDiskWALStore: %v", err)
		}
		for i := uint64(1); i <= 3; i++ {
			if err := wal.Save(
				makeHS(1, 0, i),
				nil,
				[]*raftpb.Entry{makeEntry(1, i, []byte(fmt.Sprintf("rec-%d", i)))},
			); err != nil {
				t.Fatalf("Save %d: %v", i, err)
			}
		}
		_ = wal.Close()

		segPath := filepath.Join(dir, listSegFiles(t, dir)[0])
		raw, err := os.ReadFile(segPath)
		if err != nil {
			t.Fatalf("ReadFile: %v", err)
		}
		// Corrupt frame 1 payloadLen to huge value while frames 2 and 3 remain valid.
		binary.BigEndian.PutUint32(raw[6:10], 0x7fffffff)
		if err := os.WriteFile(segPath, raw, 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}

		if _, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{}); !errors.Is(err, safekeeper.ErrCorruptWAL) {
			t.Fatalf("expected ErrCorruptWAL for mid-segment length corruption, got %v", err)
		}
	})

	t.Run("mid_segment_length_landing_at_eof", func(t *testing.T) {
		dir := t.TempDir()
		wal, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{})
		if err != nil {
			t.Fatalf("OpenDiskWALStore: %v", err)
		}
		for i := uint64(1); i <= 2; i++ {
			if err := wal.Save(
				makeHS(1, 0, i),
				nil,
				[]*raftpb.Entry{makeEntry(1, i, []byte(fmt.Sprintf("rec-%d", i)))},
			); err != nil {
				t.Fatalf("Save %d: %v", i, err)
			}
		}
		_ = wal.Close()

		segPath := filepath.Join(dir, listSegFiles(t, dir)[0])
		raw, err := os.ReadFile(segPath)
		if err != nil {
			t.Fatalf("ReadFile: %v", err)
		}
		origSize := len(raw)
		// Corrupt frame 1's payloadLen so its computed end lands exactly at EOF
		// (14B header + payloadLen + 4B crc == len(raw)) while frame 2 remains
		// intact inside the file. Must fail closed instead of truncating frame 2!
		binary.BigEndian.PutUint32(raw[6:10], uint32(len(raw)-18))
		if err := os.WriteFile(segPath, raw, 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}

		if _, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{}); !errors.Is(err, safekeeper.ErrCorruptWAL) {
			t.Fatalf("expected ErrCorruptWAL when corrupted length lands at EOF over valid frame 2, got %v", err)
		}
		fi, err := os.Stat(segPath)
		if err != nil {
			t.Fatalf("Stat: %v", err)
		}
		if fi.Size() != int64(origSize) {
			t.Fatalf("corrupt segment was unexpectedly truncated: size=%d want=%d", fi.Size(), origSize)
		}
	})

	t.Run("earlier_segment_truncation_fails_closed", func(t *testing.T) {
		dir := t.TempDir()
		wal, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{MaxSegmentBytes: 1024})
		if err != nil {
			t.Fatalf("OpenDiskWALStore: %v", err)
		}
		payload := bytes.Repeat([]byte("x"), 600)
		for i := uint64(1); i <= 6; i++ {
			if err := wal.Save(
				makeHS(1, 0, i),
				nil,
				[]*raftpb.Entry{makeEntry(1, i, payload)},
			); err != nil {
				t.Fatalf("Save %d: %v", i, err)
			}
		}
		_ = wal.Close()

		segs := listSegFiles(t, dir)
		if len(segs) < 2 {
			t.Fatalf("expected multiple segments, got %v", segs)
		}
		seg1Path := filepath.Join(dir, segs[0])
		raw, err := os.ReadFile(seg1Path)
		if err != nil {
			t.Fatalf("ReadFile seg1: %v", err)
		}
		// Truncate 3 bytes off the end of segment 1 (NOT the last segment).
		if err := os.WriteFile(seg1Path, raw[:len(raw)-3], 0o644); err != nil {
			t.Fatalf("WriteFile truncated seg1: %v", err)
		}

		if _, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{MaxSegmentBytes: 1024}); !errors.Is(err, safekeeper.ErrCorruptWAL) {
			t.Fatalf("expected ErrCorruptWAL for earlier-segment truncation, got %v", err)
		}
	})

	t.Run("interior_missing_segment_fails_closed", func(t *testing.T) {
		dir := t.TempDir()
		wal, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{MaxSegmentBytes: 1024})
		if err != nil {
			t.Fatalf("OpenDiskWALStore: %v", err)
		}
		payload := bytes.Repeat([]byte("m"), 600)
		for i := uint64(1); i <= 10; i++ {
			if err := wal.Save(
				makeHS(1, 0, i),
				nil,
				[]*raftpb.Entry{makeEntry(1, i, payload)},
			); err != nil {
				t.Fatalf("Save %d: %v", i, err)
			}
		}
		if err := wal.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		segs := listSegFiles(t, dir)
		if len(segs) < 3 {
			t.Fatalf("expected >= 3 segments, got %v", segs)
		}
		if err := os.Remove(filepath.Join(dir, segs[1])); err != nil {
			t.Fatalf("Remove middle segment %s: %v", segs[1], err)
		}

		if _, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{MaxSegmentBytes: 1024}); !errors.Is(err, safekeeper.ErrCorruptWAL) {
			t.Fatalf("expected ErrCorruptWAL when interior segment %s is missing, got %v", segs[1], err)
		}
	})

	t.Run("middle_segment_truncated_to_zero_fails_closed", func(t *testing.T) {
		dir := t.TempDir()
		wal, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{MaxSegmentBytes: 1024})
		if err != nil {
			t.Fatalf("OpenDiskWALStore: %v", err)
		}
		payload := bytes.Repeat([]byte("z"), 600)
		for i := uint64(1); i <= 10; i++ {
			if err := wal.Save(
				makeHS(1, 0, i),
				nil,
				[]*raftpb.Entry{makeEntry(1, i, payload)},
			); err != nil {
				t.Fatalf("Save %d: %v", i, err)
			}
		}
		if err := wal.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		segs := listSegFiles(t, dir)
		if len(segs) < 3 {
			t.Fatalf("expected >= 3 segments, got %v", segs)
		}
		if err := os.Truncate(filepath.Join(dir, segs[1]), 0); err != nil {
			t.Fatalf("Truncate middle segment %s: %v", segs[1], err)
		}

		if _, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{MaxSegmentBytes: 1024}); !errors.Is(err, safekeeper.ErrCorruptWAL) {
			t.Fatalf("expected ErrCorruptWAL when middle segment %s is truncated to 0 bytes, got %v", segs[1], err)
		}
	})

	t.Run("empty_interior_hardstate_segment_fails_closed", func(t *testing.T) {
		dir := t.TempDir()
		wal, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{MaxSegmentBytes: 16})
		if err != nil {
			t.Fatalf("OpenDiskWALStore: %v", err)
		}
		// Segment 1 contains only a HardState vote/term frame (no entries).
		if err := wal.Save(makeHS(1, 2, 0), nil, nil); err != nil {
			t.Fatalf("Save HardState seg 1: %v", err)
		}
		// Segment 2 rotates and stores entry 1 + commit 1.
		if err := wal.Save(makeHS(1, 2, 1), nil, []*raftpb.Entry{makeEntry(1, 1, []byte("e1"))}); err != nil {
			t.Fatalf("Save entry seg 2: %v", err)
		}
		if err := wal.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		segs := listSegFiles(t, dir)
		if len(segs) != 2 {
			t.Fatalf("expected 2 segments, got %v", segs)
		}
		if err := os.Truncate(filepath.Join(dir, segs[0]), 0); err != nil {
			t.Fatalf("Truncate interior HardState segment %s: %v", segs[0], err)
		}

		if _, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{MaxSegmentBytes: 16}); !errors.Is(err, safekeeper.ErrCorruptWAL) {
			t.Fatalf("expected ErrCorruptWAL for 0-byte interior HardState segment, got %v", err)
		}
	})

	t.Run("complete_final_frame_bad_crc_fails_closed", func(t *testing.T) {
		dir := t.TempDir()
		wal, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{})
		if err != nil {
			t.Fatalf("OpenDiskWALStore: %v", err)
		}
		if err := wal.Save(makeHS(1, 1, 1), nil, []*raftpb.Entry{makeEntry(1, 1, []byte("e1"))}); err != nil {
			t.Fatalf("Save 1: %v", err)
		}
		if err := wal.Save(makeHS(2, 2, 1), nil, nil); err != nil {
			t.Fatalf("Save 2 (HardState vote): %v", err)
		}
		if err := wal.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		segPath := filepath.Join(dir, listSegFiles(t, dir)[0])
		raw, err := os.ReadFile(segPath)
		if err != nil {
			t.Fatalf("ReadFile: %v", err)
		}
		origSize := len(raw)
		raw[len(raw)-1] ^= 0xff // Flip CRC byte of complete final frame.
		if err := os.WriteFile(segPath, raw, 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}

		if _, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{}); !errors.Is(err, safekeeper.ErrCorruptWAL) {
			t.Fatalf("expected ErrCorruptWAL for complete final frame with invalid CRC, got %v", err)
		}
		fi, err := os.Stat(segPath)
		if err != nil {
			t.Fatalf("Stat: %v", err)
		}
		if fi.Size() != int64(origSize) {
			t.Fatalf("complete final frame with bad CRC was truncated: size=%d want=%d", fi.Size(), origSize)
		}
	})

	t.Run("final_frame_payloadlen_bitflip_fails_closed", func(t *testing.T) {
		dir := t.TempDir()
		wal, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{})
		if err != nil {
			t.Fatalf("OpenDiskWALStore: %v", err)
		}
		if err := wal.Save(makeHS(1, 1, 1), nil, []*raftpb.Entry{makeEntry(1, 1, []byte("e1"))}); err != nil {
			t.Fatalf("Save 1: %v", err)
		}
		if err := wal.Close(); err != nil {
			t.Fatalf("Close after Save 1: %v", err)
		}
		segPath := filepath.Join(dir, listSegFiles(t, dir)[0])
		fi1, err := os.Stat(segPath)
		if err != nil {
			t.Fatalf("Stat after frame 1: %v", err)
		}
		frame2Start := int(fi1.Size())

		wal, err = safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{})
		if err != nil {
			t.Fatalf("reopen before Save 2: %v", err)
		}
		if err := wal.Save(makeHS(2, 2, 1), nil, nil); err != nil {
			t.Fatalf("Save 2 (HardState vote): %v", err)
		}
		if err := wal.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		raw, err := os.ReadFile(segPath)
		if err != nil {
			t.Fatalf("ReadFile: %v", err)
		}
		origSize := len(raw)
		// Flip a high bit ONLY in frame 2's payloadLen field so declared length
		// exceeds EOF; the header CRC32 MUST catch this and fail closed instead
		// of truncating a synced HardState vote frame!
		raw[frame2Start+6] ^= 0x01
		if err := os.WriteFile(segPath, raw, 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}

		if _, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{}); !errors.Is(err, safekeeper.ErrCorruptWAL) {
			t.Fatalf("expected ErrCorruptWAL for final frame payloadLen bit-flip, got %v", err)
		}
		fi, err := os.Stat(segPath)
		if err != nil {
			t.Fatalf("Stat: %v", err)
		}
		if fi.Size() != int64(origSize) {
			t.Fatalf("corrupt final frame payloadLen was truncated: size=%d want=%d", fi.Size(), origSize)
		}
	})

	t.Run("sole_compaction_checkpoint_corruption_fails_closed", func(t *testing.T) {
		dir := t.TempDir()
		wal, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{MaxSegmentBytes: 1024})
		if err != nil {
			t.Fatalf("OpenDiskWALStore: %v", err)
		}
		payload := bytes.Repeat([]byte("c"), 512)
		for i := uint64(1); i <= 6; i++ {
			if err := wal.Save(
				makeHS(1, 1, i),
				nil,
				[]*raftpb.Entry{makeEntry(1, i, payload)},
			); err != nil {
				t.Fatalf("Save %d: %v", i, err)
			}
		}
		if err := wal.SaveCompactSnapshot(makeHS(1, 1, 6), makeSnap(1, 6, []byte("cp-6"), []uint64{1, 2, 3})); err != nil {
			t.Fatalf("SaveCompactSnapshot: %v", err)
		}
		if err := wal.Compact(6); err != nil {
			t.Fatalf("Compact(6): %v", err)
		}
		if err := wal.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		segs := listSegFiles(t, dir)
		if len(segs) != 1 || segs[0] == "wal-0000000000000001.seg" {
			t.Fatalf("expected sole compacted segment with seq > 1, got %v", segs)
		}
		solePath := filepath.Join(dir, segs[0])
		raw, err := os.ReadFile(solePath)
		if err != nil {
			t.Fatalf("ReadFile sole segment: %v", err)
		}
		origSize := len(raw)
		raw[len(raw)-1] ^= 0xff // Corrupt CRC of sole compaction checkpoint at offset 0.
		if err := os.WriteFile(solePath, raw, 0o644); err != nil {
			t.Fatalf("WriteFile corrupt sole segment: %v", err)
		}

		if _, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{MaxSegmentBytes: 1024}); !errors.Is(err, safekeeper.ErrCorruptWAL) {
			t.Fatalf("expected ErrCorruptWAL when sole compaction checkpoint is corrupted, got %v", err)
		}
		fi, err := os.Stat(solePath)
		if err != nil {
			t.Fatalf("Stat sole segment: %v", err)
		}
		if fi.Size() != int64(origSize) {
			t.Fatalf("corrupt sole compaction checkpoint was truncated: size=%d want=%d", fi.Size(), origSize)
		}
	})
}

func TestWALStore_CompactBeyondSavedSnapshotRejected(t *testing.T) {
	t.Run("memory_wal", func(t *testing.T) {
		mem := safekeeper.NewMemoryWALStore()
		for i := uint64(1); i <= 5; i++ {
			if err := mem.Save(makeHS(1, 1, i), nil, []*raftpb.Entry{makeEntry(1, i, []byte("v"))}); err != nil {
				t.Fatalf("Save %d: %v", i, err)
			}
		}
		// Reject before any snapshot is saved.
		if err := mem.Compact(3); !errors.Is(err, virtuallog.ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig compacting without snapshot, got %v", err)
		}
		if err := mem.SaveCompactSnapshot(makeHS(1, 1, 5), makeSnap(1, 3, nil, []uint64{1, 2, 3})); err != nil {
			t.Fatalf("SaveCompactSnapshot(3): %v", err)
		}
		// Reject compacting past saved snapshot index 3.
		if err := mem.Compact(4); !errors.Is(err, virtuallog.ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig compacting past snapshot 3, got %v", err)
		}
		st, err := mem.Load()
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		if len(st.Entries) != 2 || st.Entries[0].GetIndex() != 4 || st.Entries[1].GetIndex() != 5 {
			t.Fatalf("expected entries 4..5 intact after rejected Compact(4), got %+v", st.Entries)
		}
	})

	t.Run("disk_wal", func(t *testing.T) {
		dir := t.TempDir()
		wal, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{MaxSegmentBytes: 1024})
		if err != nil {
			t.Fatalf("OpenDiskWALStore: %v", err)
		}
		defer func() { _ = wal.Close() }()

		for i := uint64(1); i <= 5; i++ {
			if err := wal.Save(makeHS(1, 1, i), nil, []*raftpb.Entry{makeEntry(1, i, bytes.Repeat([]byte("d"), 300))}); err != nil {
				t.Fatalf("Save %d: %v", i, err)
			}
		}
		// Reject before any snapshot is saved.
		if err := wal.Compact(3); !errors.Is(err, virtuallog.ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig compacting DiskWAL without snapshot, got %v", err)
		}
		if err := wal.SaveCompactSnapshot(makeHS(1, 1, 5), makeSnap(1, 3, nil, []uint64{1, 2, 3})); err != nil {
			t.Fatalf("SaveCompactSnapshot(3): %v", err)
		}
		// Reject compacting past saved snapshot index 3.
		if err := wal.Compact(4); !errors.Is(err, virtuallog.ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig compacting DiskWAL past snapshot 3, got %v", err)
		}
		st, err := wal.Load()
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		if len(st.Entries) != 2 || st.Entries[0].GetIndex() != 4 || st.Entries[1].GetIndex() != 5 {
			t.Fatalf("expected entries 4..5 intact after rejected DiskWAL Compact(4), got %+v", st.Entries)
		}
	})
}

func TestDiskWALStore_ConcurrentSecondWriterRejected(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "nested", "wal")
	wal1, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{})
	if err != nil {
		t.Fatalf("OpenDiskWALStore #1: %v", err)
	}

	if _, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{}); !errors.Is(err, safekeeper.ErrWALLocked) {
		_ = wal1.Close()
		t.Fatalf("expected ErrWALLocked on concurrent second writer, got %v", err)
	}

	if err := wal1.Close(); err != nil {
		t.Fatalf("Close #1: %v", err)
	}

	wal2, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{})
	if err != nil {
		t.Fatalf("OpenDiskWALStore #2 after Close: %v", err)
	}
	if err := wal2.Close(); err != nil {
		t.Fatalf("Close #2: %v", err)
	}
}

func TestDiskWALStore_CompactIdempotentDoesNotRotateRedundantly(t *testing.T) {
	dir := t.TempDir()
	wal, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{MaxSegmentBytes: 1024})
	if err != nil {
		t.Fatalf("OpenDiskWALStore: %v", err)
	}
	defer func() { _ = wal.Close() }()

	payload := bytes.Repeat([]byte("r"), 512)
	for i := uint64(1); i <= 6; i++ {
		if err := wal.Save(makeHS(1, 1, i), nil, []*raftpb.Entry{makeEntry(1, i, payload)}); err != nil {
			t.Fatalf("Save %d: %v", i, err)
		}
	}
	if err := wal.SaveCompactSnapshot(makeHS(1, 1, 6), makeSnap(1, 6, nil, []uint64{1, 2, 3})); err != nil {
		t.Fatalf("SaveCompactSnapshot: %v", err)
	}
	if err := wal.Compact(6); err != nil {
		t.Fatalf("Compact #1: %v", err)
	}
	segs1 := listSegFiles(t, dir)

	// Calling Compact(6) again with unchanged state must not rotate a new segment.
	if err := wal.Compact(6); err != nil {
		t.Fatalf("Compact #2: %v", err)
	}
	segs2 := listSegFiles(t, dir)
	if !slices.Equal(segs1, segs2) {
		t.Fatalf("redundant Compact rotated segment: before=%v after=%v", segs1, segs2)
	}
}

func TestDiskWALStore_CompactReusesEmptyActiveSegmentWithoutLeavingZeroInterior(t *testing.T) {
	dir := t.TempDir()
	wal, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{MaxSegmentBytes: 1024})
	if err != nil {
		t.Fatalf("OpenDiskWALStore: %v", err)
	}

	payload := bytes.Repeat([]byte("e"), 400)
	for i := uint64(1); i <= 6; i++ {
		if err := wal.Save(makeHS(1, 1, i), nil, []*raftpb.Entry{makeEntry(1, i, payload)}); err != nil {
			t.Fatalf("Save %d: %v", i, err)
		}
	}
	// Persist a local compaction snapshot at index 3 (retaining entries 4..6).
	if err := wal.SaveCompactSnapshot(makeHS(1, 1, 6), makeSnap(1, 3, []byte("snap-3"), []uint64{1, 2, 3})); err != nil {
		t.Fatalf("SaveCompactSnapshot(3): %v", err)
	}
	if err := wal.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Simulate an empty trailing segment left after crash/torn-tail rollback of
	// a newly rotated segment's first frame (e.g., wal-000...N+1.seg with 0 bytes).
	segsBefore := listSegFiles(t, dir)
	nextSegName := fmt.Sprintf("wal-%016d.seg", len(segsBefore)+1)
	if err := os.WriteFile(filepath.Join(dir, nextSegName), nil, 0o644); err != nil {
		t.Fatalf("create empty trailing segment %s: %v", nextSegName, err)
	}

	// Reopen sees the empty final segment (activeSize == 0). Compact(3) MUST
	// write the CompactCheckpoint into that empty active segment rather than
	// rotating past it and turning it into an illegal 0-byte interior segment!
	wal2, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{MaxSegmentBytes: 1024})
	if err != nil {
		t.Fatalf("reopen with empty final segment: %v", err)
	}
	if err := wal2.Compact(3); err != nil {
		_ = wal2.Close()
		t.Fatalf("Compact(3) with empty active segment: %v", err)
	}
	stOpen, err := wal2.Load()
	if err != nil {
		_ = wal2.Close()
		t.Fatalf("Load after Compact(3): %v", err)
	}
	if len(stOpen.Entries) != 3 || stOpen.Entries[0].GetIndex() != 4 || stOpen.Entries[2].GetIndex() != 6 {
		_ = wal2.Close()
		t.Fatalf("unexpected open entries after Compact(3): %+v", stOpen.Entries)
	}
	if err := wal2.Close(); err != nil {
		t.Fatalf("Close wal2: %v", err)
	}

	// Full reopen must succeed cleanly (no 0-byte interior segment ErrCorruptWAL!).
	wal3, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{MaxSegmentBytes: 1024})
	if err != nil {
		t.Fatalf("reopen after Compact(3): %v", err)
	}
	defer func() { _ = wal3.Close() }()

	st, err := wal3.Load()
	if err != nil {
		t.Fatalf("Load after reopen: %v", err)
	}
	if st.Snapshot.GetMetadata().GetIndex() != 3 || len(st.Entries) != 3 || st.Entries[0].GetIndex() != 4 || st.Entries[2].GetIndex() != 6 {
		t.Fatalf("unexpected state after reopen: snap=%+v entries=%+v", st.Snapshot, st.Entries)
	}
}

func TestDiskWALStore_RotationAndCompactReclaimsSegments(t *testing.T) {
	dir := t.TempDir()
	wal, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{
		MaxSegmentBytes: 2048,
	})
	if err != nil {
		t.Fatalf("OpenDiskWALStore: %v", err)
	}

	payload := bytes.Repeat([]byte("p"), 512)
	for i := uint64(1); i <= 20; i++ {
		if err := wal.Save(
			makeHS(1, 1, i),
			nil,
			[]*raftpb.Entry{makeEntry(1, i, payload)},
		); err != nil {
			t.Fatalf("Save %d: %v", i, err)
		}
	}

	segsBefore := listSegFiles(t, dir)
	if len(segsBefore) < 4 {
		t.Fatalf("expected >= 4 rotated segments before compact, got %d (%v)", len(segsBefore), segsBefore)
	}

	// Persist local compaction snapshot at index 14 first, then Compact(14).
	snap := makeSnap(1, 14, []byte("snap-14"), []uint64{1, 2, 3})
	if err := wal.SaveCompactSnapshot(makeHS(1, 1, 20), snap); err != nil {
		t.Fatalf("SaveCompactSnapshot: %v", err)
	}
	if err := wal.Compact(14); err != nil {
		t.Fatalf("Compact(14): %v", err)
	}

	segsAfter := listSegFiles(t, dir)
	if len(segsAfter) >= len(segsBefore) {
		t.Fatalf("expected Compact to delete superseded segments: before=%d (%v), after=%d (%v)", len(segsBefore), segsBefore, len(segsAfter), segsAfter)
	}

	// Verify reopen after compaction preserves HardState, Snapshot, and entries 15..20.
	if err := wal.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	wal2, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{MaxSegmentBytes: 2048})
	if err != nil {
		t.Fatalf("reopen after Compact: %v", err)
	}
	defer func() { _ = wal2.Close() }()

	st, err := wal2.Load()
	if err != nil {
		t.Fatalf("Load after Compact reopen: %v", err)
	}
	if st.HardState.GetCommit() != 20 {
		t.Fatalf("HardState.Commit = %d, want 20", st.HardState.GetCommit())
	}
	if st.Snapshot == nil || st.Snapshot.GetMetadata().GetIndex() != 14 || string(st.Snapshot.GetData()) != "snap-14" {
		t.Fatalf("unexpected Snapshot after Compact reopen: %+v", st.Snapshot)
	}
	if len(st.Entries) != 6 {
		t.Fatalf("expected 6 remaining entries (15..20), got %d", len(st.Entries))
	}
	for i, e := range st.Entries {
		wantIdx := uint64(15 + i)
		if e.GetIndex() != wantIdx {
			t.Fatalf("entry[%d].Index = %d, want %d", i, e.GetIndex(), wantIdx)
		}
	}

	// Compact everything up through 20; only the fresh checkpoint segment should remain.
	snap20 := makeSnap(1, 20, []byte("snap-20"), []uint64{1, 2, 3})
	if err := wal2.SaveCompactSnapshot(makeHS(1, 1, 20), snap20); err != nil {
		t.Fatalf("SaveCompactSnapshot snap20: %v", err)
	}
	if err := wal2.Compact(20); err != nil {
		t.Fatalf("Compact(20): %v", err)
	}
	segsFinal := listSegFiles(t, dir)
	if len(segsFinal) != 1 {
		t.Fatalf("expected exactly 1 active checkpoint segment after full compact, got %v", segsFinal)
	}
	stFinal, err := wal2.Load()
	if err != nil {
		t.Fatalf("Load after full compact: %v", err)
	}
	if stFinal.HardState.GetCommit() != 20 || stFinal.Snapshot.GetMetadata().GetIndex() != 20 || len(stFinal.Entries) != 0 {
		t.Fatalf("unexpected state after full compact: hs=%+v snap=%+v entries=%d", stFinal.HardState, stFinal.Snapshot, len(stFinal.Entries))
	}
}

func TestDiskWALStore_CompactPrefixOnlyPreservesTermConflictTruncation(t *testing.T) {
	dir := t.TempDir()
	wal, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{
		MaxSegmentBytes: 256,
	})
	if err != nil {
		t.Fatalf("OpenDiskWALStore: %v", err)
	}

	// Segment 1: entries 1..6 in term 1 (maxEntryIndex = 6).
	if err := wal.Save(
		makeHS(1, 0, 3),
		nil,
		[]*raftpb.Entry{
			makeEntry(1, 1, bytes.Repeat([]byte("a"), 64)),
			makeEntry(1, 2, bytes.Repeat([]byte("a"), 64)),
			makeEntry(1, 3, bytes.Repeat([]byte("a"), 64)),
			makeEntry(1, 4, bytes.Repeat([]byte("a"), 64)),
			makeEntry(1, 5, bytes.Repeat([]byte("a"), 64)),
			makeEntry(1, 6, bytes.Repeat([]byte("a"), 64)),
		},
	); err != nil {
		t.Fatalf("Save seg 1: %v", err)
	}

	// Segment 2 (rotated): overwrites index 4 in term 2, truncating 5..6 (maxEntryIndex = 4).
	if err := wal.Save(
		makeHS(2, 0, 4),
		nil,
		[]*raftpb.Entry{
			makeEntry(2, 4, []byte("term2-idx4")),
		},
	); err != nil {
		t.Fatalf("Save seg 2: %v", err)
	}
	if len(listSegFiles(t, dir)) < 2 {
		t.Fatalf("expected rotation to >= 2 segments")
	}

	// Compact(4): seg 1 has maxEntryIndex=6 > 4, so seg 2 (maxEntryIndex=4) MUST NOT
	// be unlinked out-of-order, otherwise stale term-1 entries 5..6 would resurrect!
	snap4 := makeSnap(2, 4, nil, []uint64{1, 2, 3})
	if err := wal.SaveCompactSnapshot(makeHS(2, 0, 4), snap4); err != nil {
		t.Fatalf("SaveCompactSnapshot snap4: %v", err)
	}
	if err := wal.Compact(4); err != nil {
		t.Fatalf("Compact(4): %v", err)
	}
	_ = wal.Close()

	wal2, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{MaxSegmentBytes: 256})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = wal2.Close() }()

	st, err := wal2.Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if len(st.Entries) != 0 {
		t.Fatalf("stale term-1 entries resurrected after Compact(4): %+v", st.Entries)
	}
}

func TestDiskWALStore_RemoteSnapshotInstallDiscardsDivergentSuffix(t *testing.T) {
	t.Run("diskwal_remote_snap_discards_suffix_across_reopen", func(t *testing.T) {
		dir := t.TempDir()
		wal, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{MaxSegmentBytes: 512})
		if err != nil {
			t.Fatalf("OpenDiskWALStore: %v", err)
		}

		// Follower has entries 1..15 from old term 1 (including divergent uncommitted suffix 10..15).
		for i := uint64(1); i <= 15; i++ {
			if err := wal.Save(
				makeHS(1, 1, 5),
				nil,
				[]*raftpb.Entry{makeEntry(1, i, []byte(fmt.Sprintf("divergent-t1-%02d", i)))},
			); err != nil {
				t.Fatalf("Save %d: %v", i, err)
			}
		}

		// Remote leader installs snapshot at index 8 (term 2) via Save(hs, snap, nil).
		remoteSnap := makeSnap(2, 8, []byte("remote-snap-8"), []uint64{1, 2, 3})
		if err := wal.Save(makeHS(2, 2, 8), remoteSnap, nil); err != nil {
			t.Fatalf("Save remote snapshot: %v", err)
		}
		if err := wal.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		wal2, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{MaxSegmentBytes: 512})
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		defer func() { _ = wal2.Close() }()

		st, err := wal2.Load()
		if err != nil {
			t.Fatalf("Load after reopen: %v", err)
		}
		if st.Snapshot == nil || st.Snapshot.GetMetadata().GetIndex() != 8 || st.Snapshot.GetMetadata().GetTerm() != 2 {
			t.Fatalf("unexpected Snapshot after remote install reopen: %+v", st.Snapshot)
		}
		if len(st.Entries) != 0 {
			t.Fatalf("divergent suffix 10..15 resurrected after remote snapshot install: %+v", st.Entries)
		}
		if st.HardState.GetTerm() != 2 || st.HardState.GetCommit() != 8 {
			t.Fatalf("unexpected HardState after remote install reopen: %+v", st.HardState)
		}
	})

	t.Run("diskwal_remote_snap_with_new_entries_discards_old_suffix", func(t *testing.T) {
		dir := t.TempDir()
		wal, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{MaxSegmentBytes: 512})
		if err != nil {
			t.Fatalf("OpenDiskWALStore: %v", err)
		}

		for i := uint64(1); i <= 15; i++ {
			if err := wal.Save(
				makeHS(1, 1, 5),
				nil,
				[]*raftpb.Entry{makeEntry(1, i, []byte(fmt.Sprintf("old-t1-%02d", i)))},
			); err != nil {
				t.Fatalf("Save %d: %v", i, err)
			}
		}

		// Remote snapshot at 8 + leader's new entry 9 in the same Ready batch.
		remoteSnap := makeSnap(2, 8, []byte("remote-snap-8"), []uint64{1, 2, 3})
		if err := wal.Save(makeHS(2, 2, 9), remoteSnap, []*raftpb.Entry{makeEntry(2, 9, []byte("leader-t2-09"))}); err != nil {
			t.Fatalf("Save remote snapshot + entry 9: %v", err)
		}
		_ = wal.Close()

		wal2, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{MaxSegmentBytes: 512})
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		defer func() { _ = wal2.Close() }()

		st, err := wal2.Load()
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		if len(st.Entries) != 1 || st.Entries[0].GetIndex() != 9 || st.Entries[0].GetTerm() != 2 || string(st.Entries[0].GetData()) != "leader-t2-09" {
			t.Fatalf("expected only new entry 9 after remote snap install, got %+v", st.Entries)
		}
	})

	t.Run("memwal_remote_snap_discards_suffix_while_compact_preserves", func(t *testing.T) {
		mem := safekeeper.NewMemoryWALStore()
		for i := uint64(1); i <= 15; i++ {
			if err := mem.Save(makeHS(1, 1, 5), nil, []*raftpb.Entry{makeEntry(1, i, []byte(fmt.Sprintf("e-%d", i)))}); err != nil {
				t.Fatalf("Save %d: %v", i, err)
			}
		}
		// Local compaction snapshot at 6 preserves 7..15.
		if err := mem.SaveCompactSnapshot(makeHS(1, 1, 6), makeSnap(1, 6, nil, []uint64{1, 2, 3})); err != nil {
			t.Fatalf("SaveCompactSnapshot(6): %v", err)
		}
		stCompact, err := mem.Load()
		if err != nil {
			t.Fatalf("Load after compact snap: %v", err)
		}
		if len(stCompact.Entries) != 9 || stCompact.Entries[0].GetIndex() != 7 || stCompact.Entries[8].GetIndex() != 15 {
			t.Fatalf("expected entries 7..15 preserved after SaveCompactSnapshot(6), got %d", len(stCompact.Entries))
		}
		// Remote snapshot install at 8 discards 9..15.
		if err := mem.Save(makeHS(2, 2, 8), makeSnap(2, 8, nil, []uint64{1, 2, 3}), nil); err != nil {
			t.Fatalf("Save remote snap(8): %v", err)
		}
		stRemote, err := mem.Load()
		if err != nil {
			t.Fatalf("Load after remote snap: %v", err)
		}
		if len(stRemote.Entries) != 0 {
			t.Fatalf("expected divergent suffix 9..15 discarded after MemoryWALStore.Save(remoteSnap), got %+v", stRemote.Entries)
		}
	})
}

func compactWhenCaughtUp(t *testing.T, ctx context.Context, sk *safekeeper.Loglet, upToIndex uint64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		err := sk.CompactBefore(ctx, upToIndex)
		if err == nil {
			return
		}
		if !strings.Contains(err.Error(), "exceeds applied index") || time.Now().After(deadline) {
			t.Fatalf("CompactBefore(%d): %v", upToIndex, err)
		}
		sk.WakeAll()
		time.Sleep(15 * time.Millisecond)
	}
}

func TestSafekeeper_DiskWAL_EndToEnd_RestartCompactReopen(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	baseDir := t.TempDir()
	nodeDirs := map[uint64]string{
		1: filepath.Join(baseDir, "node-1"),
		2: filepath.Join(baseDir, "node-2"),
		3: filepath.Join(baseDir, "node-3"),
	}

	openCluster := func(seed int64) *safekeeper.Loglet {
		t.Helper()
		sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
			PartitionID:   "sk-disk-e2e",
			Epoch:         3,
			NodeIDs:       []uint64{1, 2, 3},
			TickInterval:  10 * time.Millisecond,
			ElectionTick:  8,
			HeartbeatTick: 1,
			Transport:     safekeeper.NewMemoryTransport(seed),
			WALFactory: func(nodeID uint64) safekeeper.WALStore {
				wal, err := safekeeper.OpenDiskWALStore(nodeDirs[nodeID], safekeeper.DiskWALOptions{
					MaxSegmentBytes: 1536,
				})
				if err != nil {
					panic(fmt.Sprintf("OpenDiskWALStore node %d: %v", nodeID, err))
				}
				return wal
			},
		})
		if err != nil {
			t.Fatalf("NewClusterLoglet: %v", err)
		}
		return sk
	}

	// Phase 1: Write 12 records, KillNode + RestartNode a follower, write 4 more.
	sk1 := openCluster(101)
	leader, err := sk1.WaitLeader(ctx)
	if err != nil {
		t.Fatalf("WaitLeader phase 1: %v", err)
	}

	var wms []replication.Watermark
	payloadPad := strings.Repeat("v", 256)
	for i := 1; i <= 12; i++ {
		wm, err := sk1.Append(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: "sk-disk-e2e", Epoch: 3},
			IdempotencyKey: fmt.Sprintf("k-%d", i),
			Payload:        []byte(fmt.Sprintf("rec-%02d-%s", i, payloadPad)),
		})
		if err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
		wms = append(wms, wm)
	}

	var victim uint64 = 1
	if leader == 1 {
		victim = 2
	}
	if err := sk1.KillNode(victim); err != nil {
		t.Fatalf("KillNode(%d): %v", victim, err)
	}
	for i := 13; i <= 16; i++ {
		wm, err := sk1.Append(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: "sk-disk-e2e", Epoch: 3},
			IdempotencyKey: fmt.Sprintf("k-%d", i),
			Payload:        []byte(fmt.Sprintf("rec-%02d-%s", i, payloadPad)),
		})
		if err != nil {
			t.Fatalf("Append %d while node %d down: %v", i, victim, err)
		}
		wms = append(wms, wm)
	}
	if err := sk1.RestartNode(victim); err != nil {
		t.Fatalf("RestartNode(%d): %v", victim, err)
	}
	if err := sk1.Close(); err != nil {
		t.Fatalf("Close sk1: %v", err)
	}

	// Phase 2: Full cold reopen from DiskWALStore dirs into a fresh Loglet.
	// Appending immediately proves boot-unique propID never collides with seenProps!
	sk2 := openCluster(202)
	if _, err := sk2.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader phase 2: %v", err)
	}
	for i := 17; i <= 20; i++ {
		wm, err := sk2.Append(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: "sk-disk-e2e", Epoch: 3},
			IdempotencyKey: fmt.Sprintf("k-%d", i),
			Payload:        []byte(fmt.Sprintf("rec-%02d-%s", i, payloadPad)),
		})
		if err != nil {
			t.Fatalf("Append %d after reopen: %v", i, err)
		}
		wms = append(wms, wm)
	}

	recsAll, err := sk2.ReadRange(ctx, 1, 0)
	if err != nil {
		t.Fatalf("ReadRange all after reopen: %v", err)
	}
	if len(recsAll) != 20 {
		t.Fatalf("expected 20 records after reopen, got %d", len(recsAll))
	}

	// Phase 3: Snapshot-backed CompactBefore through record 12's Raft index.
	compactIdx := wms[11].Index
	segsBefore := listSegFiles(t, nodeDirs[1])
	compactWhenCaughtUp(t, ctx, sk2, compactIdx)

	// Compaction must reject reads below compactIdx+1 with ErrCompacted.
	if _, err := sk2.ReadRange(ctx, 1, 0); !errors.Is(err, safekeeper.ErrCompacted) {
		t.Fatalf("expected ErrCompacted for ReadRange(1), got %v", err)
	}
	if _, err := sk2.ReadRange(ctx, compactIdx, 0); !errors.Is(err, safekeeper.ErrCompacted) {
		t.Fatalf("expected ErrCompacted for ReadRange(%d), got %v", compactIdx, err)
	}

	// Reads at compactIdx+1 must return exact remaining records (13..20).
	recsAfterCompact, err := sk2.ReadRange(ctx, compactIdx+1, 0)
	if err != nil {
		t.Fatalf("ReadRange(%d): %v", compactIdx+1, err)
	}
	if len(recsAfterCompact) != 8 {
		t.Fatalf("expected 8 records after compactIdx, got %d", len(recsAfterCompact))
	}
	for i, r := range recsAfterCompact {
		wantKey := fmt.Sprintf("k-%d", 13+i)
		if r.IdempotencyKey != wantKey || r.Watermark != wms[12+i] {
			t.Fatalf("record[%d] mismatch: got key=%q wm=%+v, want key=%q wm=%+v",
				i, r.IdempotencyKey, r.Watermark, wantKey, wms[12+i])
		}
	}

	// Verify oldest superseded segments were actually unlinked on disk.
	segsAfter := listSegFiles(t, nodeDirs[1])
	if slices.Contains(segsAfter, segsBefore[0]) {
		t.Fatalf("expected oldest segment %s to be deleted after CompactBefore: before=%v after=%v", segsBefore[0], segsBefore, segsAfter)
	}
	if len(segsAfter) >= len(segsBefore) {
		t.Fatalf("expected node-1 segments to shrink after CompactBefore: before=%d (%v) after=%d (%v)", len(segsBefore), segsBefore, len(segsAfter), segsAfter)
	}

	if err := sk2.Close(); err != nil {
		t.Fatalf("Close sk2: %v", err)
	}

	// Phase 4: Reopen from compacted DiskWALStore, verify ErrCompacted + Watermark + continued appends!
	sk3 := openCluster(303)
	defer func() { _ = sk3.Close() }()
	if _, err := sk3.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader phase 4: %v", err)
	}

	if _, err := sk3.ReadRange(ctx, compactIdx, 0); !errors.Is(err, safekeeper.ErrCompacted) {
		t.Fatalf("expected ErrCompacted after compacted reopen, got %v", err)
	}
	gotWM, err := sk3.Watermark(ctx)
	if err != nil || gotWM != wms[19] {
		t.Fatalf("Watermark after compacted reopen = %+v (err=%v), want %+v", gotWM, err, wms[19])
	}

	// Continue appending after compacted reopen.
	wm21, err := sk3.Append(ctx, replication.CommandEnvelope{
		Watermark:      replication.Watermark{PartitionID: "sk-disk-e2e", Epoch: 3},
		IdempotencyKey: "k-21",
		Payload:        []byte("rec-21-post-compact-reopen"),
	})
	if err != nil {
		t.Fatalf("Append 21 after compacted reopen: %v", err)
	}
	if wm21.Index <= wms[19].Index {
		t.Fatalf("expected monotonically increasing index after reopen: %d <= %d", wm21.Index, wms[19].Index)
	}

	recsFinal, err := sk3.ReadRange(ctx, compactIdx+1, 0)
	if err != nil {
		t.Fatalf("ReadRange final: %v", err)
	}
	if len(recsFinal) != 9 || recsFinal[8].IdempotencyKey != "k-21" || recsFinal[8].Watermark != wm21 {
		t.Fatalf("unexpected final records: len=%d last=%+v", len(recsFinal), recsFinal[len(recsFinal)-1])
	}
}

func TestSafekeeper_DiskWAL_SealedCompactedRestartPreservesMetadata(t *testing.T) {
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
			PartitionID:   "sk-seal-compact",
			Epoch:         5,
			NodeIDs:       []uint64{1, 2, 3},
			TickInterval:  10 * time.Millisecond,
			ElectionTick:  8,
			HeartbeatTick: 1,
			Transport:     safekeeper.NewMemoryTransport(seed),
			WALFactory: func(nodeID uint64) safekeeper.WALStore {
				wal, err := safekeeper.OpenDiskWALStore(nodeDirs[nodeID], safekeeper.DiskWALOptions{
					MaxSegmentBytes: 4096,
				})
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

	sk1 := openCluster(11)
	if _, err := sk1.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}

	var lastWM replication.Watermark
	for i := 1; i <= 5; i++ {
		wm, err := sk1.Append(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: "sk-seal-compact", Epoch: 5},
			IdempotencyKey: fmt.Sprintf("s-%d", i),
			Payload:        []byte(fmt.Sprintf("sealed-val-%d", i)),
		})
		if err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
		lastWM = wm
	}

	sealedIdx, err := sk1.Seal(ctx)
	if err != nil || sealedIdx != lastWM.Index {
		t.Fatalf("Seal: idx=%d err=%v (want %d)", sealedIdx, err, lastWM.Index)
	}

	// Compact PAST the seal barrier index (seal barrier is at lastWM.Index + 1).
	compactWhenCaughtUp(t, ctx, sk1, lastWM.Index+1)
	if err := sk1.Close(); err != nil {
		t.Fatalf("Close sk1: %v", err)
	}

	// Reopen from compacted sealed snapshot and verify metadata restoration.
	sk2 := openCluster(22)
	defer func() { _ = sk2.Close() }()

	if _, err := sk2.Append(ctx, replication.CommandEnvelope{
		Watermark: replication.Watermark{PartitionID: "sk-seal-compact", Epoch: 5},
		Payload:   []byte("must-reject"),
	}); !errors.Is(err, virtuallog.ErrEpochSealed) {
		t.Fatalf("expected ErrEpochSealed after compacted sealed reopen, got %v", err)
	}

	gotWM, err := sk2.Watermark(ctx)
	if err != nil || gotWM != lastWM {
		t.Fatalf("Watermark after compacted sealed reopen = %+v (err=%v), want %+v", gotWM, err, lastWM)
	}

	if _, err := sk2.ReadRange(ctx, 1, 0); !errors.Is(err, safekeeper.ErrCompacted) {
		t.Fatalf("expected ErrCompacted for ReadRange(1), got %v", err)
	}
}

func TestSafekeeper_DiskWAL_DuplicatePropIDSuppressedAcrossCompactionAndReopen(t *testing.T) {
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
			PartitionID:   "sk-dup-compact",
			Epoch:         1,
			NodeIDs:       []uint64{1, 2, 3},
			TickInterval:  10 * time.Millisecond,
			ElectionTick:  8,
			HeartbeatTick: 1,
			Transport:     safekeeper.NewMemoryTransport(seed),
			WALFactory: func(nodeID uint64) safekeeper.WALStore {
				wal, err := safekeeper.OpenDiskWALStore(nodeDirs[nodeID], safekeeper.DiskWALOptions{
					MaxSegmentBytes: 4096,
				})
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

	// Phase 1: Append cmd-1 at index i, then cleanly close.
	sk1 := openCluster(11)
	if _, err := sk1.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader phase 1: %v", err)
	}
	wm1, err := sk1.Append(ctx, replication.CommandEnvelope{
		Watermark:      replication.Watermark{PartitionID: "sk-dup-compact", Epoch: 1},
		IdempotencyKey: "k-1",
		Payload:        []byte("cmd-1"),
	})
	if err != nil {
		t.Fatalf("Append cmd-1: %v", err)
	}
	if err := sk1.Close(); err != nil {
		t.Fatalf("Close sk1: %v", err)
	}

	// Inject a committed Raft retry duplicate of cmd-1 (exact same propID/frame)
	// at index wm1.Index+1 into every node's WAL, simulating a leader retry.
	dupIdx := wm1.Index + 1
	var prefixEntries []*raftpb.Entry
	var cmd1Data []byte
	var cmd1Term uint64
	var maxTerm uint64
	for _, id := range []uint64{1, 2, 3} {
		wal, err := safekeeper.OpenDiskWALStore(nodeDirs[id], safekeeper.DiskWALOptions{MaxSegmentBytes: 4096})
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
		if cmd1Data == nil {
			for _, e := range st.Entries {
				if e.GetIndex() == wm1.Index {
					cmd1Data = append([]byte(nil), e.GetData()...)
					cmd1Term = e.GetTerm()
					for _, pe := range st.Entries {
						if pe.GetIndex() <= wm1.Index {
							prefixEntries = append(prefixEntries, pe)
						}
					}
					break
				}
			}
		}
	}
	if len(cmd1Data) == 0 || len(prefixEntries) == 0 {
		t.Fatalf("failed to find committed entry %d in quorum WALs", wm1.Index)
	}
	entsWithDup := append(prefixEntries, makeEntry(cmd1Term, dupIdx, cmd1Data))
	for _, id := range []uint64{1, 2, 3} {
		wal, err := safekeeper.OpenDiskWALStore(nodeDirs[id], safekeeper.DiskWALOptions{MaxSegmentBytes: 4096})
		if err != nil {
			t.Fatalf("OpenDiskWALStore(%d): %v", id, err)
		}
		st, err := wal.Load()
		if err != nil {
			_ = wal.Close()
			t.Fatalf("Load(%d): %v", id, err)
		}
		hs := makeHS(maxTerm, st.HardState.GetVote(), dupIdx)
		if err := wal.Save(hs, nil, entsWithDup); err != nil {
			_ = wal.Close()
			t.Fatalf("Save dup entry on node %d: %v", id, err)
		}
		if err := wal.Close(); err != nil {
			t.Fatalf("Close wal %d: %v", id, err)
		}
	}

	// Phase 2: Reopen, append cmd-2, verify duplicate at dupIdx is suppressed,
	// then compact through wm1.Index (removing the original entry while leaving
	// the duplicate at dupIdx in the retained suffix!).
	sk2 := openCluster(22)
	if _, err := sk2.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader phase 2: %v", err)
	}
	wm2, err := sk2.Append(ctx, replication.CommandEnvelope{
		Watermark:      replication.Watermark{PartitionID: "sk-dup-compact", Epoch: 1},
		IdempotencyKey: "k-2",
		Payload:        []byte("cmd-2"),
	})
	if err != nil {
		t.Fatalf("Append cmd-2: %v", err)
	}

	recsBefore, err := sk2.ReadRange(ctx, wm1.Index, 0)
	if err != nil {
		t.Fatalf("ReadRange before compact: %v", err)
	}
	if len(recsBefore) != 2 || string(recsBefore[0].Payload) != "cmd-1" || string(recsBefore[1].Payload) != "cmd-2" {
		t.Fatalf("expected [cmd-1, cmd-2] before compact, got %+v", recsBefore)
	}

	compactWhenCaughtUp(t, ctx, sk2, wm1.Index)

	// After compacting through wm1.Index, ReadRange(dupIdx, 0) MUST NOT re-emit
	// the duplicate entry at dupIdx!
	recsAfter, err := sk2.ReadRange(ctx, dupIdx, 0)
	if err != nil {
		t.Fatalf("ReadRange after compact: %v", err)
	}
	if len(recsAfter) != 1 || recsAfter[0].Watermark != wm2 || string(recsAfter[0].Payload) != "cmd-2" {
		t.Fatalf("duplicate propID leaked after compaction! got %+v, want only cmd-2 (%+v)", recsAfter, wm2)
	}
	if err := sk2.Close(); err != nil {
		t.Fatalf("Close sk2: %v", err)
	}

	// Phase 3: Reopen from compacted DiskWALStore; duplicate at dupIdx MUST STILL
	// remain suppressed because SeenProps was persisted in raftpb.Snapshot.Data!
	sk3 := openCluster(33)
	defer func() { _ = sk3.Close() }()
	if _, err := sk3.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader phase 3: %v", err)
	}
	recsReopen, err := sk3.ReadRange(ctx, dupIdx, 0)
	if err != nil {
		t.Fatalf("ReadRange after compacted reopen: %v", err)
	}
	if len(recsReopen) != 1 || recsReopen[0].Watermark != wm2 || string(recsReopen[0].Payload) != "cmd-2" {
		t.Fatalf("duplicate propID leaked after compacted reopen! got %+v, want only cmd-2 (%+v)", recsReopen, wm2)
	}
}

func TestSafekeeper_DiskWAL_SnapshotPartitionAndEpochMismatchFenced(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	baseDir := t.TempDir()
	nodeDirs := map[uint64]string{
		1: filepath.Join(baseDir, "n1"),
		2: filepath.Join(baseDir, "n2"),
		3: filepath.Join(baseDir, "n3"),
	}

	makeFactory := func() func(uint64) safekeeper.WALStore {
		return func(nodeID uint64) safekeeper.WALStore {
			wal, err := safekeeper.OpenDiskWALStore(nodeDirs[nodeID], safekeeper.DiskWALOptions{
				MaxSegmentBytes: 4096,
			})
			if err != nil {
				panic(err)
			}
			return wal
		}
	}

	sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:   "sk-part-a",
		Epoch:         2,
		NodeIDs:       []uint64{1, 2, 3},
		TickInterval:  10 * time.Millisecond,
		ElectionTick:  8,
		HeartbeatTick: 1,
		Transport:     safekeeper.NewMemoryTransport(401),
		WALFactory:    makeFactory(),
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet initial: %v", err)
	}
	if _, err := sk.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}
	wm, err := sk.Append(ctx, replication.CommandEnvelope{
		Watermark:      replication.Watermark{PartitionID: "sk-part-a", Epoch: 2},
		IdempotencyKey: "m-1",
		Payload:        []byte("val-1"),
	})
	if err != nil {
		t.Fatalf("Append: %v", err)
	}
	compactWhenCaughtUp(t, ctx, sk, wm.Index)
	if err := sk.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopening compacted WAL under a different epoch must fail closed with ErrFenced.
	if skBadEpoch, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:   "sk-part-a",
		Epoch:         3,
		NodeIDs:       []uint64{1, 2, 3},
		TickInterval:  10 * time.Millisecond,
		ElectionTick:  8,
		HeartbeatTick: 1,
		Transport:     safekeeper.NewMemoryTransport(402),
		WALFactory:    makeFactory(),
	}); !errors.Is(err, virtuallog.ErrFenced) {
		if skBadEpoch != nil {
			_ = skBadEpoch.Close()
		}
		t.Fatalf("expected ErrFenced reopening compacted WAL under wrong epoch, got %v", err)
	}

	// Reopening compacted WAL under a different partition must fail closed with ErrFenced.
	if skBadPart, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:   "sk-part-b",
		Epoch:         2,
		NodeIDs:       []uint64{1, 2, 3},
		TickInterval:  10 * time.Millisecond,
		ElectionTick:  8,
		HeartbeatTick: 1,
		Transport:     safekeeper.NewMemoryTransport(403),
		WALFactory:    makeFactory(),
	}); !errors.Is(err, virtuallog.ErrFenced) {
		if skBadPart != nil {
			_ = skBadPart.Close()
		}
		t.Fatalf("expected ErrFenced reopening compacted WAL under wrong partition, got %v", err)
	}
}

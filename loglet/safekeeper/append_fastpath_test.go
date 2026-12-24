package safekeeper

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/virtuallog"
)

func makeFastPathTestHS(term, vote, commit uint64) *raftpb.HardState {
	return &raftpb.HardState{
		Term:   proto.Uint64(term),
		Vote:   proto.Uint64(vote),
		Commit: proto.Uint64(commit),
	}
}

func makeFastPathTestEntry(term, index uint64, data []byte) *raftpb.Entry {
	return &raftpb.Entry{
		Term:  proto.Uint64(term),
		Index: proto.Uint64(index),
		Type:  raftpb.EntryNormal.Enum(),
		Data:  data,
	}
}

func makeFastPathTestSnap(term, index uint64, data []byte, voters []uint64) *raftpb.Snapshot {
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

func TestMemoryWALStore_SliceIsolationTruncationCompactionAndSparse(t *testing.T) {
	// 1. Nil and nil-field preservation in clone helpers.
	if got := cloneRaftEntry(nil); got != nil {
		t.Fatalf("cloneRaftEntry(nil) = %+v, want nil", got)
	}
	if got := cloneHardState(nil); got != nil {
		t.Fatalf("cloneHardState(nil) = %+v, want nil", got)
	}
	partialEntry := &raftpb.Entry{Index: proto.Uint64(7)}
	clonedPartial := cloneRaftEntry(partialEntry)
	if clonedPartial.Term != nil || clonedPartial.Type != nil || clonedPartial.Data != nil {
		t.Fatalf("expected nil fields preserved on cloneRaftEntry, got %+v", clonedPartial)
	}
	if clonedPartial.GetIndex() != 7 || clonedPartial.Index == partialEntry.Index {
		t.Fatalf("expected isolated Index pointer = 7, got %+v", clonedPartial)
	}
	partialHS := &raftpb.HardState{Term: proto.Uint64(3)}
	clonedPartialHS := cloneHardState(partialHS)
	if clonedPartialHS.Vote != nil || clonedPartialHS.Commit != nil {
		t.Fatalf("expected nil Vote/Commit preserved on cloneHardState, got %+v", clonedPartialHS)
	}
	if clonedPartialHS.GetTerm() != 3 || clonedPartialHS.Term == partialHS.Term {
		t.Fatalf("expected isolated Term pointer = 3, got %+v", clonedPartialHS)
	}

	mem := NewMemoryWALStore()

	// 2. Deep proto2 pointer isolation across Save and Load.
	hs := makeFastPathTestHS(2, 1, 2)
	e1 := makeFastPathTestEntry(2, 1, []byte("entry-1"))
	e2 := makeFastPathTestEntry(2, 2, []byte("entry-2"))
	if err := mem.Save(hs, nil, []*raftpb.Entry{e1, e2}); err != nil {
		t.Fatalf("Save initial: %v", err)
	}
	mem.mu.Lock()
	if cap(mem.entries[0].Data) != len(mem.entries[0].Data) {
		mem.mu.Unlock()
		t.Fatalf("expected 3-index full-slice cap isolation on batch-cloned entry Data: len=%d cap=%d",
			len(mem.entries[0].Data), cap(mem.entries[0].Data))
	}
	mem.mu.Unlock()

	// Mutate caller-owned proto2 pointer scalars and byte slices after Save.
	*e1.Term = 99
	*e1.Index = 999
	*e1.Type = raftpb.EntryConfChangeV2
	e1.Data[0] = 'X'
	*hs.Term = 88
	*hs.Vote = 77
	*hs.Commit = 66

	st, err := mem.Load()
	if err != nil {
		t.Fatalf("Load after caller mutation: %v", err)
	}
	if st.HardState.GetTerm() != 2 || st.HardState.GetVote() != 1 || st.HardState.GetCommit() != 2 {
		t.Fatalf("HardState leaked caller mutation: %+v", st.HardState)
	}
	if len(st.Entries) != 2 {
		t.Fatalf("len(Entries) = %d, want 2", len(st.Entries))
	}
	if st.Entries[0].GetTerm() != 2 || st.Entries[0].GetIndex() != 1 || st.Entries[0].GetType() != raftpb.EntryNormal || string(st.Entries[0].Data) != "entry-1" {
		t.Fatalf("Entry[0] leaked caller mutation: %+v", st.Entries[0])
	}

	// Mutate loaded proto2 pointer scalars and byte slices after Load.
	*st.Entries[0].Term = 55
	*st.Entries[0].Index = 555
	st.Entries[0].Data[0] = 'Z'
	*st.HardState.Term = 44
	*st.HardState.Commit = 33

	st2, err := mem.Load()
	if err != nil {
		t.Fatalf("second Load: %v", err)
	}
	if st2.HardState.GetTerm() != 2 || st2.HardState.GetCommit() != 2 {
		t.Fatalf("HardState leaked Load mutation: %+v", st2.HardState)
	}
	if st2.Entries[0].GetTerm() != 2 || st2.Entries[0].GetIndex() != 1 || string(st2.Entries[0].Data) != "entry-1" {
		t.Fatalf("Entry[0] leaked Load mutation: %+v", st2.Entries[0])
	}

	// 3. Conflicting-term rollback truncation.
	if err := mem.Save(makeFastPathTestHS(2, 1, 2), nil, []*raftpb.Entry{
		makeFastPathTestEntry(2, 3, []byte("e3-t2")),
		makeFastPathTestEntry(2, 4, []byte("e4-t2")),
		makeFastPathTestEntry(2, 5, []byte("e5-t2")),
		makeFastPathTestEntry(2, 6, []byte("e6-t2")),
	}); err != nil {
		t.Fatalf("Save 3..6: %v", err)
	}
	// Overwrite from index 4 with term 3; indices 4..6 must be truncated first.
	if err := mem.Save(makeFastPathTestHS(3, 2, 4), nil, []*raftpb.Entry{
		makeFastPathTestEntry(3, 4, []byte("e4-t3")),
		makeFastPathTestEntry(3, 5, []byte("e5-t3")),
	}); err != nil {
		t.Fatalf("Save rollback 4..5: %v", err)
	}
	st, err = mem.Load()
	if err != nil {
		t.Fatalf("Load after rollback: %v", err)
	}
	if len(st.Entries) != 5 {
		t.Fatalf("len(Entries) after rollback = %d, want 5", len(st.Entries))
	}
	wantPayloads := []string{"entry-1", "entry-2", "e3-t2", "e4-t3", "e5-t3"}
	wantTerms := []uint64{2, 2, 2, 3, 3}
	for i, e := range st.Entries {
		if e.GetIndex() != uint64(i+1) || e.GetTerm() != wantTerms[i] || string(e.Data) != wantPayloads[i] {
			t.Fatalf("entry[%d] = (idx=%d term=%d data=%q), want (idx=%d term=%d data=%q)",
				i, e.GetIndex(), e.GetTerm(), string(e.Data), i+1, wantTerms[i], wantPayloads[i])
		}
	}

	// 4. Compact error guard before snapshot, then SaveCompactSnapshot preserving suffix.
	if err := mem.Compact(3); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("Compact(3) without snapshot = %v, want ErrInvalidConfig", err)
	}
	if err := mem.Compact(0); err != nil {
		t.Fatalf("Compact(0) = %v, want nil", err)
	}
	compactSnap := makeFastPathTestSnap(2, 3, []byte("snap-3"), []uint64{1, 2, 3})
	if err := mem.SaveCompactSnapshot(makeFastPathTestHS(3, 2, 5), compactSnap); err != nil {
		t.Fatalf("SaveCompactSnapshot(3): %v", err)
	}
	// Mutate caller snapshot after SaveCompactSnapshot to prove snapshot isolation.
	compactSnap.Data[0] = '!'
	*compactSnap.Metadata.Index = 9999

	if err := mem.Compact(4); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("Compact(4) past snap 3 = %v, want ErrInvalidConfig", err)
	}
	st, err = mem.Load()
	if err != nil {
		t.Fatalf("Load after SaveCompactSnapshot: %v", err)
	}
	if st.Snapshot.GetMetadata().GetIndex() != 3 || string(st.Snapshot.Data) != "snap-3" {
		t.Fatalf("Snapshot corrupted or leaked mutation: %+v", st.Snapshot)
	}
	if len(st.Entries) != 2 || st.Entries[0].GetIndex() != 4 || st.Entries[1].GetIndex() != 5 {
		t.Fatalf("SaveCompactSnapshot must preserve suffix 4..5, got %+v", st.Entries)
	}

	// 5. Backing-array shrink on SaveCompactSnapshot and Compact.
	shrinkMem := NewMemoryWALStore()
	batch := make([]*raftpb.Entry, 2100)
	for i := range batch {
		batch[i] = makeFastPathTestEntry(1, uint64(i+1), []byte("x"))
	}
	if err := shrinkMem.Save(makeFastPathTestHS(1, 1, 2100), nil, batch); err != nil {
		t.Fatalf("Save 2100 entries: %v", err)
	}
	shrinkMem.mu.Lock()
	capBefore := cap(shrinkMem.entries)
	shrinkMem.mu.Unlock()
	if capBefore <= 1024 {
		t.Fatalf("expected cap > 1024 before compaction, got %d", capBefore)
	}
	if err := shrinkMem.SaveCompactSnapshot(makeFastPathTestHS(1, 1, 2100), makeFastPathTestSnap(1, 2050, nil, []uint64{1})); err != nil {
		t.Fatalf("SaveCompactSnapshot(2050): %v", err)
	}
	shrinkMem.mu.Lock()
	lenAfterSnap := len(shrinkMem.entries)
	capAfterSnap := cap(shrinkMem.entries)
	shrinkMem.mu.Unlock()
	if lenAfterSnap != 50 || capAfterSnap >= capBefore || capAfterSnap > 1024 {
		t.Fatalf("expected backing array shrink on SaveCompactSnapshot: len=%d cap=%d (before=%d)", lenAfterSnap, capAfterSnap, capBefore)
	}

	// Also exercise explicit Compact() shrinking when entries <= latestSnapIndex exist.
	compactShrinkMem := NewMemoryWALStore()
	if err := compactShrinkMem.Save(makeFastPathTestHS(1, 1, 2000), makeFastPathTestSnap(1, 2000, nil, []uint64{1}), nil); err != nil {
		t.Fatalf("Save snap@2000: %v", err)
	}
	if err := compactShrinkMem.Save(nil, nil, batch[:2050]); err != nil {
		t.Fatalf("Save 1..2050: %v", err)
	}
	if err := compactShrinkMem.Compact(2000); err != nil {
		t.Fatalf("Compact(2000): %v", err)
	}
	compactShrinkMem.mu.Lock()
	cLen := len(compactShrinkMem.entries)
	cCap := cap(compactShrinkMem.entries)
	compactShrinkMem.mu.Unlock()
	if cLen != 50 || cCap > 1024 {
		t.Fatalf("expected backing array shrink on Compact(2000): len=%d cap=%d", cLen, cCap)
	}
	st, err = compactShrinkMem.Load()
	if err != nil {
		t.Fatalf("Load after Compact(2000): %v", err)
	}
	if len(st.Entries) != 50 || st.Entries[0].GetIndex() != 2001 || st.Entries[49].GetIndex() != 2050 {
		t.Fatalf("unexpected entries after Compact(2000): len=%d first=%d last=%d",
			len(st.Entries), st.Entries[0].GetIndex(), st.Entries[len(st.Entries)-1].GetIndex())
	}

	// 6. Remote snapshot Save discards divergent suffix above snapIdx and appends batch entries.
	if err := compactShrinkMem.Save(
		makeFastPathTestHS(2, 1, 2010),
		makeFastPathTestSnap(2, 2010, []byte("remote"), []uint64{1}),
		[]*raftpb.Entry{makeFastPathTestEntry(2, 2011, []byte("post-remote"))},
	); err != nil {
		t.Fatalf("Save remote snapshot: %v", err)
	}
	st, err = compactShrinkMem.Load()
	if err != nil {
		t.Fatalf("Load after remote snapshot: %v", err)
	}
	if len(st.Entries) != 1 || st.Entries[0].GetIndex() != 2011 || string(st.Entries[0].Data) != "post-remote" {
		t.Fatalf("remote snapshot did not discard divergent suffix cleanly: %+v", st.Entries)
	}

	// 7. Sparse, duplicate, and out-of-order synthetic saves.
	sparse := NewMemoryWALStore()
	if err := sparse.Save(nil, nil, []*raftpb.Entry{
		makeFastPathTestEntry(1, 1, []byte("a1")),
		makeFastPathTestEntry(1, 5, []byte("a5")),
		makeFastPathTestEntry(1, 10, []byte("a10")),
	}); err != nil {
		t.Fatalf("Save sparse initial: %v", err)
	}
	// Truncate >= 7 and append 7, 12.
	if err := sparse.Save(nil, nil, []*raftpb.Entry{
		makeFastPathTestEntry(2, 7, []byte("b7")),
		makeFastPathTestEntry(2, 12, []byte("b12")),
	}); err != nil {
		t.Fatalf("Save sparse overlap: %v", err)
	}
	// Duplicate index in same batch: last write wins.
	if err := sparse.Save(nil, nil, []*raftpb.Entry{
		makeFastPathTestEntry(3, 7, []byte("c7-first")),
		makeFastPathTestEntry(3, 7, []byte("c7-last")),
	}); err != nil {
		t.Fatalf("Save duplicate indices: %v", err)
	}
	// Out-of-order synthetic batch: truncates >= 10 (no-op), inserts 10, 3, 8 in sorted order.
	if err := sparse.Save(nil, nil, []*raftpb.Entry{
		makeFastPathTestEntry(4, 10, []byte("d10")),
		makeFastPathTestEntry(4, 3, []byte("d3")),
		makeFastPathTestEntry(4, 8, []byte("d8")),
	}); err != nil {
		t.Fatalf("Save out-of-order indices: %v", err)
	}
	st, err = sparse.Load()
	if err != nil {
		t.Fatalf("Load sparse: %v", err)
	}
	type wantRec struct {
		idx  uint64
		data string
	}
	wantSparse := []wantRec{
		{1, "a1"},
		{3, "d3"},
		{5, "a5"},
		{7, "c7-last"},
		{8, "d8"},
		{10, "d10"},
	}
	if len(st.Entries) != len(wantSparse) {
		t.Fatalf("sparse len = %d, want %d: %+v", len(st.Entries), len(wantSparse), st.Entries)
	}
	for i, w := range wantSparse {
		if st.Entries[i].GetIndex() != w.idx || string(st.Entries[i].Data) != w.data {
			t.Fatalf("sparse[%d] = (idx=%d data=%q), want (idx=%d data=%q)",
				i, st.Entries[i].GetIndex(), string(st.Entries[i].Data), w.idx, w.data)
		}
	}
}

func TestMemoryWALStore_BoundedPayloadSlabAndLargePayloadIsolation(t *testing.T) {
	mem := NewMemoryWALStore()

	// 1. Multi-entry batch mixing small (16 B) and large (>256 B) siblings:
	// large entry must NOT share either the Data buffer OR the clonedEntryAlloc
	// struct slab with small siblings, so compacting away the large entry releases
	// both its struct and payload buffer immediately.
	smallPayload1 := []byte("0123456789abcdef")
	largePayload := bytes.Repeat([]byte("L"), 16*1024)
	smallPayload2 := []byte("fedcba9876543210")
	if err := mem.Save(makeFastPathTestHS(1, 1, 3), nil, []*raftpb.Entry{
		makeFastPathTestEntry(1, 1, smallPayload1),
		makeFastPathTestEntry(1, 2, largePayload),
		makeFastPathTestEntry(1, 3, smallPayload2),
	}); err != nil {
		t.Fatalf("Save mixed small+large+small batch: %v", err)
	}

	mem.mu.Lock()
	smallEntry1 := mem.entries[0]
	largeEntry := mem.entries[1]
	smallEntry2 := mem.entries[2]

	// Small siblings 1 and 3 are packed consecutively in a 2-element clonedEntryAlloc slab.
	smallStruct1 := uintptr(unsafe.Pointer(smallEntry1))
	smallStruct2 := uintptr(unsafe.Pointer(smallEntry2))
	largeStruct := uintptr(unsafe.Pointer(largeEntry))
	allocStride := unsafe.Sizeof(clonedEntryAlloc{})
	if smallStruct2 != smallStruct1+allocStride {
		mem.mu.Unlock()
		t.Fatalf("expected small siblings packed consecutively in clonedEntryAlloc slab: s1=0x%x s2=0x%x stride=%d",
			smallStruct1, smallStruct2, allocStride)
	}
	slabStructEnd := smallStruct1 + 2*allocStride
	if largeStruct >= smallStruct1 && largeStruct < slabStructEnd {
		mem.mu.Unlock()
		t.Fatalf("large entry shares small clonedEntryAlloc struct slab: slab=[0x%x, 0x%x) large=0x%x",
			smallStruct1, slabStructEnd, largeStruct)
	}

	// Verify Data backing arrays are also disjoint.
	largeDataStart := uintptr(unsafe.Pointer(unsafe.SliceData(largeEntry.Data)))
	largeDataEnd := largeDataStart + uintptr(cap(largeEntry.Data))
	tinyDataStart := uintptr(unsafe.Pointer(unsafe.SliceData(smallEntry2.Data)))
	mem.mu.Unlock()
	if tinyDataStart >= largeDataStart && tinyDataStart < largeDataEnd {
		t.Fatalf("tiny sibling shares large payload backing array: large=[0x%x, 0x%x) tiny=0x%x",
			largeDataStart, largeDataEnd, tinyDataStart)
	}

	// Compact entries 1..2; discarded internal entries must have Data zeroed
	// (defense-in-depth) and surviving entry 3 must remain intact.
	if err := mem.SaveCompactSnapshot(makeFastPathTestHS(1, 1, 3), makeFastPathTestSnap(1, 2, nil, []uint64{1})); err != nil {
		t.Fatalf("SaveCompactSnapshot(2): %v", err)
	}
	if smallEntry1.Data != nil || largeEntry.Data != nil {
		t.Fatalf("expected discarded internal entries zeroed on compaction: small1=%v large=%v",
			smallEntry1.Data != nil, largeEntry.Data != nil)
	}
	mem.mu.Lock()
	if len(mem.entries) != 1 || cap(mem.entries[0].Data) != len(smallPayload2) {
		mem.mu.Unlock()
		t.Fatalf("expected surviving tiny entry with exact cap=%d, got len(entries)=%d cap=%d",
			len(smallPayload2), len(mem.entries), cap(mem.entries[0].Data))
	}
	mem.mu.Unlock()
	st, err := mem.Load()
	if err != nil {
		t.Fatalf("Load after compacting large entry: %v", err)
	}
	if len(st.Entries) != 1 || !bytes.Equal(st.Entries[0].Data, smallPayload2) {
		t.Fatalf("surviving tiny entry mismatch: %+v", st.Entries)
	}

	// 2. Large batch of 40 x 256 B small payloads (> memWALMaxSlabBytes):
	// small payloads must be split across <= 4 KiB slabs (16 entries per slab).
	slabMem := NewMemoryWALStore()
	const count = 40
	batch := make([]*raftpb.Entry, count)
	for i := 0; i < count; i++ {
		batch[i] = makeFastPathTestEntry(1, uint64(i+1), bytes.Repeat([]byte{byte(i + 1)}, memWALMaxSlabPayloadBytes))
	}
	if err := slabMem.Save(makeFastPathTestHS(1, 1, count), nil, batch); err != nil {
		t.Fatalf("Save 40x256B batch: %v", err)
	}
	slabMem.mu.Lock()
	s0 := uintptr(unsafe.Pointer(unsafe.SliceData(slabMem.entries[0].Data)))
	s15 := uintptr(unsafe.Pointer(unsafe.SliceData(slabMem.entries[15].Data)))
	s16 := uintptr(unsafe.Pointer(unsafe.SliceData(slabMem.entries[16].Data)))
	slabMem.mu.Unlock()

	if span := s15 - s0 + memWALMaxSlabPayloadBytes; span != memWALMaxSlabBytes {
		t.Fatalf("expected first 16x256B entries packed in one 4 KiB slab, got span=%d", span)
	}
	if s16 >= s0 && s16 < s0+memWALMaxSlabBytes {
		t.Fatalf("entry 16 unexpectedly overlapped first 4 KiB slab: s0=0x%x s16=0x%x", s0, s16)
	}
}

func TestMemoryWALStore_PreservesUnknownProtobufFields(t *testing.T) {
	mem := NewMemoryWALStore()

	// Build valid raw protobuf unknown fields (field 99 bytes, field 100 varint).
	var entryUnknown []byte
	entryUnknown = protowire.AppendTag(entryUnknown, 99, protowire.BytesType)
	entryUnknown = protowire.AppendString(entryUnknown, "unknown-entry-meta")
	wantEntryUnknown := bytes.Clone(entryUnknown)

	var hsUnknown []byte
	hsUnknown = protowire.AppendTag(hsUnknown, 100, protowire.VarintType)
	hsUnknown = protowire.AppendVarint(hsUnknown, 123456789)
	wantHSUnknown := bytes.Clone(hsUnknown)

	hs := makeFastPathTestHS(2, 1, 2)
	hs.ProtoReflect().SetUnknown(hsUnknown)

	e1 := makeFastPathTestEntry(2, 1, []byte("e1"))
	e1.ProtoReflect().SetUnknown(entryUnknown)
	e2 := makeFastPathTestEntry(2, 2, []byte("e2"))
	e2.ProtoReflect().SetUnknown(bytes.Clone(entryUnknown))

	// Save a multi-entry batch (exercises appendClonedEntriesLocked + copyHardStateInto).
	if err := mem.Save(hs, nil, []*raftpb.Entry{e1, e2}); err != nil {
		t.Fatalf("Save with unknown fields: %v", err)
	}
	// Mutate caller's unknown byte buffers to prove deep isolation on Save.
	entryUnknown[len(entryUnknown)-1] ^= 0xff
	hsUnknown[len(hsUnknown)-1] ^= 0xff

	st, err := mem.Load()
	if err != nil {
		t.Fatalf("Load #1: %v", err)
	}
	if got := st.HardState.ProtoReflect().GetUnknown(); !bytes.Equal(got, wantHSUnknown) {
		t.Fatalf("HardState unknown fields = %x, want %x", got, wantHSUnknown)
	}
	if len(st.Entries) != 2 {
		t.Fatalf("len(Entries) = %d, want 2", len(st.Entries))
	}
	for i, e := range st.Entries {
		if got := e.ProtoReflect().GetUnknown(); !bytes.Equal(got, wantEntryUnknown) {
			t.Fatalf("Entry[%d] unknown fields = %x, want %x", i, got, wantEntryUnknown)
		}
	}

	// Mutate loaded unknown byte slices to prove deep isolation on Load.
	loadedHSU := st.HardState.ProtoReflect().GetUnknown()
	loadedHSU[len(loadedHSU)-1] ^= 0xff
	loadedE0U := st.Entries[0].ProtoReflect().GetUnknown()
	loadedE0U[len(loadedE0U)-1] ^= 0xff

	st2, err := mem.Load()
	if err != nil {
		t.Fatalf("Load #2: %v", err)
	}
	if got := st2.HardState.ProtoReflect().GetUnknown(); !bytes.Equal(got, wantHSUnknown) {
		t.Fatalf("HardState unknown fields leaked Load mutation: %x vs %x", got, wantHSUnknown)
	}
	if got := st2.Entries[0].ProtoReflect().GetUnknown(); !bytes.Equal(got, wantEntryUnknown) {
		t.Fatalf("Entry[0] unknown fields leaked Load mutation: %x vs %x", got, wantEntryUnknown)
	}

	// Single-entry Save (exercises cloneRaftEntry directly) + HardState overwrite
	// WITHOUT unknown fields must clear stale unknown bytes from HardState.
	e3 := makeFastPathTestEntry(2, 3, []byte("e3"))
	e3.ProtoReflect().SetUnknown(bytes.Clone(wantEntryUnknown))
	if err := mem.Save(makeFastPathTestHS(2, 1, 3), nil, []*raftpb.Entry{e3}); err != nil {
		t.Fatalf("Save overwrite HS without unknown fields: %v", err)
	}
	st3, err := mem.Load()
	if err != nil {
		t.Fatalf("Load #3: %v", err)
	}
	if got := st3.HardState.ProtoReflect().GetUnknown(); len(got) != 0 {
		t.Fatalf("expected stale HardState unknown fields cleared, got %x", got)
	}
	if got := st3.Entries[2].ProtoReflect().GetUnknown(); !bytes.Equal(got, wantEntryUnknown) {
		t.Fatalf("Entry[2] single-entry unknown fields = %x, want %x", got, wantEntryUnknown)
	}
}

func TestSafekeeper_AppendFastPath_NoDuplicateRetryWhileQueued(t *testing.T) {
	dsttest.Run(t, dsttest.Options{
		Seeds: 2,
	}, func(h *dsttest.Harness) {
		w := h.World()
		h.Sometimes("no-dup-while-queued")
		h.Sometimes("peer-wake-coalesced")
		h.Sometimes("grace-interval-after-propose")
		h.Sometimes("retry-after-handled")
		h.Sometimes("immediate-retry-after-rejected")
		h.Sometimes("retry-after-node-stop")

		ctx, cancel := dst.WithTimeout(w, context.Background(), 10*time.Second)
		defer cancel()

		// Build a minimal 2-node Loglet wired to stub worker inboxes we drain
		// manually: node 1 is the attempted leader (stalled in WAL flush), and
		// node 2 is a peer that should receive coalesced wakeups.
		makeStubNode := func(id uint64, isLeader bool) (*skWorker, *skNodeBinding) {
			wk := &skWorker{
				inbox:  dst.MakeChan[skCmd](w, 64),
				tickCh: dst.MakeChan[struct{}](w, 1),
				stopCh: dst.MakeChan[struct{}](w, 0),
				doneCh: dst.MakeChan[struct{}](w, 0),
			}
			node := &skNode{
				id:         id,
				world:      w,
				workers:    []*skWorker{wk},
				stopTickCh: dst.MakeChan[struct{}](w, 0),
				tickDoneCh: dst.MakeChan[struct{}](w, 0),
				doneCh:     dst.MakeChan[struct{}](w, 0),
			}
			wk.node = node
			binding := &skNodeBinding{
				node:     node,
				id:       id,
				groupKey: "rp8-queued-dedup/1",
				doneCh:   dst.MakeChan[struct{}](w, 0),
			}
			binding.isLeader.Store(isLeader)
			binding.leadID.Store(1)
			return wk, binding
		}

		wk1, binding1 := makeStubNode(1, true)
		wk2, binding2 := makeStubNode(2, false)

		l := &Loglet{
			partitionID:  "rp8-queued-dedup",
			epoch:        1,
			groupKey:     "rp8-queued-dedup/1",
			nodeIDs:      []uint64{1, 2},
			tickInterval: 10 * time.Millisecond,
			electionTick: 10, // retryInterval = 100ms (well above DST step jitter)
			world:        w,
			nodes:        map[uint64]*skNodeBinding{1: binding1, 2: binding2},
			waiters:      make(map[uint64]*propWaiter),
			closedCh:     dst.MakeChan[struct{}](w, 0),
			evictedCh:    dst.MakeChan[struct{}](w, 0),
		}

		resCh1 := dst.MakeChan[error](w, 1)
		resCh2 := dst.MakeChan[error](w, 1)
		startAppend := func(key string, resCh dst.Chan[error]) {
			w.Go(func() {
				_, err := l.Append(ctx, replication.CommandEnvelope{
					Watermark:      replication.Watermark{PartitionID: "rp8-queued-dedup", Epoch: 1},
					IdempotencyKey: key,
					Payload:        []byte("payload"),
				})
				resCh.Send(err)
			})
		}
		startAppend("k-dedup-1", resCh1)
		startAppend("k-dedup-2", resCh2)

		// 1. Wait for both initial skCmdPropose commands to land in wk1.inbox.
		var firstCmds []skCmd
		for len(firstCmds) < 2 {
			cmd, ok := wk1.inbox.Recv()
			if !ok {
				h.Failf("inbox1 closed unexpectedly before initial proposes")
				return
			}
			if cmd.kind == skCmdPropose {
				firstCmds = append(firstCmds, cmd)
			}
		}
		for i, c := range firstCmds {
			if c.proposeHandled == nil || c.proposeAttempt != 1 {
				h.Failf("unexpected first propose[%d] tracking: ptr=%v attempt=%d", i, c.proposeHandled, c.proposeAttempt)
				return
			}
		}

		// 2. Advance simulated time past 3 retry intervals while both proposals
		// are STILL queued on node 1:
		// - node 1 must receive ZERO duplicate skCmdPropose AND ZERO skCmdWake
		// - peer node 2 must receive exactly ONE coalesced skCmdWake (not 6!)
		w.Sleep(350 * time.Millisecond)
		for {
			cmd, ok, received := wk1.inbox.TryRecv()
			if !received || !ok {
				break
			}
			if cmd.kind == skCmdPropose {
				h.Failf("duplicate skCmdPropose enqueued while attempt 1 still queued (attempt=%d)", cmd.proposeAttempt)
				return
			}
			if cmd.kind == skCmdWake {
				h.Failf("redundant skCmdWake enqueued on attemptedNode while proposal still queued")
				return
			}
		}
		h.Mark("no-dup-while-queued")

		var peerWakes []skCmd
		for {
			cmd, ok, received := wk2.inbox.TryRecv()
			if !received || !ok {
				break
			}
			if cmd.kind == skCmdWake {
				peerWakes = append(peerWakes, cmd)
			}
		}
		if len(peerWakes) != 1 || peerWakes[0].wakeFlag == nil {
			h.Failf("expected exactly 1 coalesced skCmdWake on peer node 2, got %d", len(peerWakes))
			return
		}
		// Simulate peer worker handling the coalesced wake, clearing wakePending,
		// so a subsequent retry tick can issue a fresh coalesced wake.
		peerWakes[0].wakeFlag.Store(false)
		w.Sleep(150 * time.Millisecond)
		reWakeCount := 0
		for {
			cmd, ok, received := wk2.inbox.TryRecv()
			if !received || !ok {
				break
			}
			if cmd.kind == skCmdWake {
				reWakeCount++
				if cmd.wakeFlag != nil {
					cmd.wakeFlag.Store(false)
				}
			}
		}
		if reWakeCount != 1 {
			h.Failf("expected 1 fresh peer skCmdWake after clearing wakePending, got %d", reWakeCount)
			return
		}
		h.Mark("peer-wake-coalesced")

		// 3. Mark attempt 1 accepted by Raft (proposed=true) just before a retry
		// tick. The first retry tick must honor the full post-Propose grace
		// interval (NO immediate duplicate skCmdPropose), and only the following
		// retry interval should enqueue attempt 2.
		markProposeHandled(firstCmds[0].proposeHandled, firstCmds[0].proposeAttempt, true)
		// Sleep ~1 retryInterval (100ms < 2*retryInterval): the first
		// post-handle tick consumes waitGraceAfterHandle without enqueuing attempt 2.
		w.Sleep(95 * time.Millisecond)
		for {
			cmd, ok, received := wk1.inbox.TryRecv()
			if !received || !ok {
				break
			}
			if cmd.kind == skCmdPropose {
				h.Failf("unexpected immediate retry before full post-Propose grace interval (attempt=%d)", cmd.proposeAttempt)
				return
			}
		}
		h.Mark("grace-interval-after-propose")

		// Advance past the post-Propose grace interval (with margin for DST step
		// jitter): now attempt 2 MUST be enqueued.
		w.Sleep(180 * time.Millisecond)
		var secondCmd skCmd
		foundSecond := false
		for {
			cmd, ok, received := wk1.inbox.TryRecv()
			if !received || !ok {
				break
			}
			if cmd.kind == skCmdPropose && cmd.proposeAttempt == 2 {
				secondCmd = cmd
				foundSecond = true
				break
			}
		}
		if !foundSecond {
			h.Failf("expected retry attempt 2 after post-Propose grace interval")
			return
		}
		h.Mark("retry-after-handled")

		// 3b. Mark attempt 1 rejected (proposed=false) on the second appender
		// while node 1 is still live and attached. Unlike proposed=true, the
		// very next single retry tick MUST immediately enqueue attempt 2
		// without consuming a grace interval.
		markProposeHandled(firstCmds[1].proposeHandled, firstCmds[1].proposeAttempt, false)
		w.Sleep(140 * time.Millisecond)
		var rejectedRetryCmd skCmd
		foundRejectedRetry := false
		for {
			cmd, ok, received := wk1.inbox.TryRecv()
			if !received || !ok {
				break
			}
			if cmd.kind == skCmdPropose && cmd.proposeHandled == firstCmds[1].proposeHandled && cmd.proposeAttempt == 2 {
				rejectedRetryCmd = cmd
				foundRejectedRetry = true
				break
			}
		}
		if !foundRejectedRetry {
			h.Failf("expected immediate retry attempt 2 on next tick after proposed=false on live node")
			return
		}
		h.Mark("immediate-retry-after-rejected")

		// 4. Simulate worker shutdown draining attempt 2 via failCmdClosed + node
		// detachment; verify both Appends exit cleanly on Close.
		failCmdClosed(secondCmd)
		failCmdClosed(rejectedRetryCmd)
		binding1.markDetached()
		if (secondCmd.proposeHandled.Load() >> 1) < 2 {
			h.Failf("failCmdClosed did not mark attempt 2 handled: got seq=%d", secondCmd.proposeHandled.Load()>>1)
			return
		}
		h.Mark("retry-after-node-stop")

		l.stateMu.Lock()
		l.closed = true
		l.stateMu.Unlock()
		l.closedCh.Close()

		for i, ch := range []dst.Chan[error]{resCh1, resCh2} {
			gotErr, _ := ch.Recv()
			if !errors.Is(gotErr, virtuallog.ErrClosed) {
				h.Failf("Append[%d] exit err = %v, want ErrClosed", i, gotErr)
				return
			}
		}
	})
}

func TestSafekeeper_AppendFastPath_FollowerProposeAndSealing(t *testing.T) {
	t.Run("follower_propose_does_not_set_leader_grace_bit", func(t *testing.T) {
		dsttest.Run(t, dsttest.Options{
			Seeds: 2,
		}, func(h *dsttest.Harness) {
			w := h.World()
			h.Sometimes("follower-propose-no-grace-bit")
			h.Sometimes("leader-propose-sets-grace-bit")

			ctx, cancel := dst.WithTimeout(w, context.Background(), 20*time.Second)
			defer cancel()

			tr := newDSTClusterTransport(w, h.Seed(), 0, 0, time.Millisecond)
			sk, err := NewClusterLoglet(Config{
				PartitionID:      "rp8-follower-grace",
				Epoch:            1,
				NodeIDs:          []uint64{1, 2, 3},
				WorkerCount:      1,
				TickInterval:     10 * time.Millisecond,
				ElectionTick:     5,
				HeartbeatTick:    1,
				QuiesceIdleTicks: -1,
				Transport:        tr,
				World:            w,
			})
			if err != nil {
				h.Failf("NewClusterLoglet: %v", err)
				return
			}
			defer func() { _ = sk.Close() }()

			leader, err := sk.WaitLeader(ctx)
			if err != nil {
				h.Failf("WaitLeader: %v", err)
				return
			}
			follower := uint64(1)
			if follower == leader {
				follower = 2
			}

			rawFrame, err := encodeCommandFrame(sk.allocPropID(), replication.CommandEnvelope{
				Watermark: replication.Watermark{PartitionID: "rp8-follower-grace", Epoch: 1},
				Payload:   []byte("follower-check"),
			})
			if err != nil {
				h.Failf("encodeCommandFrame: %v", err)
				return
			}

			// Propose on follower: even when g.rn.Propose returns nil (forwarding
			// MsgProp), proposedAsLeader must be false (bit 0 == 0) so Append
			// does not delay retry by a leader grace interval.
			var followerCounter atomic.Uint64
			followerErrCh := dst.MakeChan[error](w, 1)
			if !sk.getNode(follower).enqueue(skCmd{
				kind:           skCmdPropose,
				groupKey:       sk.groupKey,
				data:           rawFrame,
				propErrCh:      followerErrCh,
				proposeHandled: &followerCounter,
				proposeAttempt: 1,
			}) {
				h.Failf("follower enqueue failed")
				return
			}
			if _, ok := followerErrCh.Recv(); !ok {
				h.Failf("follower errCh closed")
				return
			}
			fv := followerCounter.Load()
			if (fv>>1) != 1 || (fv&1) != 0 {
				h.Failf("follower propose must set seq=1, grace=0; got seq=%d grace=%d", fv>>1, fv&1)
				return
			}
			h.Mark("follower-propose-no-grace-bit")

			// Propose on leader: g.rn.Propose returns nil as StateLeader, setting
			// grace bit == 1.
			var leaderCounter atomic.Uint64
			leaderErrCh := dst.MakeChan[error](w, 1)
			if !sk.getNode(leader).enqueue(skCmd{
				kind:           skCmdPropose,
				groupKey:       sk.groupKey,
				data:           rawFrame,
				propErrCh:      leaderErrCh,
				proposeHandled: &leaderCounter,
				proposeAttempt: 1,
			}) {
				h.Failf("leader enqueue failed")
				return
			}
			if err, _ := leaderErrCh.Recv(); err != nil {
				h.Failf("leader propose err = %v", err)
				return
			}
			lv := leaderCounter.Load()
			if (lv>>1) != 1 || (lv&1) != 1 {
				h.Failf("leader propose must set seq=1, grace=1; got seq=%d grace=%d", lv>>1, lv&1)
				return
			}
			h.Mark("leader-propose-sets-grace-bit")
		})
	})

	t.Run("in_flight_append_not_aborted_by_sealing", func(t *testing.T) {
		dsttest.Run(t, dsttest.Options{
			Seeds: 2,
		}, func(h *dsttest.Harness) {
			w := h.World()
			h.Sometimes("new-append-rejected-while-sealing")
			h.Sometimes("inflight-append-committed-while-sealing")

			ctx, cancel := dst.WithTimeout(w, context.Background(), 10*time.Second)
			defer cancel()

			wk := &skWorker{
				inbox:  dst.MakeChan[skCmd](w, 64),
				tickCh: dst.MakeChan[struct{}](w, 1),
				stopCh: dst.MakeChan[struct{}](w, 0),
				doneCh: dst.MakeChan[struct{}](w, 0),
			}
			node := &skNode{
				id:         1,
				world:      w,
				workers:    []*skWorker{wk},
				stopTickCh: dst.MakeChan[struct{}](w, 0),
				tickDoneCh: dst.MakeChan[struct{}](w, 0),
				doneCh:     dst.MakeChan[struct{}](w, 0),
			}
			wk.node = node
			binding := &skNodeBinding{
				node:     node,
				id:       1,
				groupKey: "rp8-sealing/1",
				doneCh:   dst.MakeChan[struct{}](w, 0),
			}
			binding.isLeader.Store(true)
			binding.leadID.Store(1)

			l := &Loglet{
				partitionID:  "rp8-sealing",
				epoch:        1,
				groupKey:     "rp8-sealing/1",
				nodeIDs:      []uint64{1},
				tickInterval: 10 * time.Millisecond,
				electionTick: 5,
				world:        w,
				nodes:        map[uint64]*skNodeBinding{1: binding},
				waiters:      make(map[uint64]*propWaiter),
				closedCh:     dst.MakeChan[struct{}](w, 0),
				evictedCh:    dst.MakeChan[struct{}](w, 0),
			}

			type appendRes struct {
				wm  replication.Watermark
				err error
			}
			resCh := dst.MakeChan[appendRes](w, 1)
			w.Go(func() {
				wm, err := l.Append(ctx, replication.CommandEnvelope{
					Watermark:      replication.Watermark{PartitionID: "rp8-sealing", Epoch: 1},
					IdempotencyKey: "in-flight-before-seal",
					Payload:        []byte("ordered-before-seal"),
				})
				resCh.Send(appendRes{wm: wm, err: err})
			})

			// Wait for the in-flight append to enqueue its proposal.
			var firstCmd skCmd
			for {
				cmd, ok := wk.inbox.Recv()
				if !ok {
					h.Failf("inbox closed unexpectedly")
					return
				}
				if cmd.kind == skCmdPropose {
					firstCmd = cmd
					break
				}
			}
			propID, ok := peekCommandPropID(firstCmd.data)
			if !ok {
				h.Failf("failed to peek propID from command frame")
				return
			}
			markProposeHandled(firstCmd.proposeHandled, firstCmd.proposeAttempt, true)

			// Transition Loglet into l.sealing (Seal started, not yet committed).
			l.stateMu.Lock()
			l.sealing = true
			l.stateMu.Unlock()

			// A brand-new Append (attemptSeq == 0) must still be rejected immediately.
			if _, err := l.Append(ctx, replication.CommandEnvelope{
				Watermark: replication.Watermark{PartitionID: "rp8-sealing", Epoch: 1},
				Payload:   []byte("new-during-sealing"),
			}); !errors.Is(err, virtuallog.ErrEpochSealed) {
				h.Failf("new Append while sealing = %v, want ErrEpochSealed", err)
				return
			}
			h.Mark("new-append-rejected-while-sealing")

			// Advance past 2 retry intervals: the already-enqueued Append must NOT
			// abort with ErrEpochSealed and must NOT enqueue duplicate proposals.
			w.Sleep(130 * time.Millisecond)
			if got, _, received := resCh.TryRecv(); received {
				h.Failf("already-enqueued Append exited prematurely while sealing: %+v", got)
				return
			}
			for {
				cmd, ok, received := wk.inbox.TryRecv()
				if !received || !ok {
					break
				}
				if cmd.kind == skCmdPropose {
					h.Failf("unexpected duplicate skCmdPropose enqueued while sealing")
					return
				}
			}

			// Now commit the already-enqueued proposal (ordered before the seal barrier)
			// and verify Append returns its committed watermark cleanly.
			wantWM := replication.Watermark{PartitionID: "rp8-sealing", Epoch: 1, Term: 2, Index: 7}
			l.notifyWaiter(propID, propOutcome{wm: wantWM})
			got, _ := resCh.Recv()
			if got.err != nil || got.wm != wantWM {
				h.Failf("in-flight Append outcome = (%+v, %v), want (%+v, nil)", got.wm, got.err, wantWM)
				return
			}
			h.Mark("inflight-append-committed-while-sealing")
		})
	})

	t.Run("ctx_cancelled_while_inbox_full", func(t *testing.T) {
		dsttest.Run(t, dsttest.Options{
			Seeds: 2,
		}, func(h *dsttest.Harness) {
			w := h.World()
			h.Sometimes("ctx-canceled-on-full-inbox")

			ctx, cancel := dst.WithCancel(w, context.Background())
			defer cancel()

			wk := &skWorker{
				inbox:  dst.MakeChan[skCmd](w, 1),
				tickCh: dst.MakeChan[struct{}](w, 1),
				stopCh: dst.MakeChan[struct{}](w, 0),
				doneCh: dst.MakeChan[struct{}](w, 0),
			}
			// Fill inbox completely so enqueueContext blocks until ctx cancels.
			wk.inbox.Send(skCmd{kind: skCmdWake, groupKey: "rp8-full-inbox/1"})

			node := &skNode{
				id:         1,
				world:      w,
				workers:    []*skWorker{wk},
				stopTickCh: dst.MakeChan[struct{}](w, 0),
				tickDoneCh: dst.MakeChan[struct{}](w, 0),
				doneCh:     dst.MakeChan[struct{}](w, 0),
			}
			wk.node = node
			binding := &skNodeBinding{
				node:     node,
				id:       1,
				groupKey: "rp8-full-inbox/1",
				doneCh:   dst.MakeChan[struct{}](w, 0),
			}
			binding.isLeader.Store(true)
			binding.leadID.Store(1)

			l := &Loglet{
				partitionID:  "rp8-full-inbox",
				epoch:        1,
				groupKey:     "rp8-full-inbox/1",
				nodeIDs:      []uint64{1},
				tickInterval: 10 * time.Millisecond,
				electionTick: 5,
				world:        w,
				nodes:        map[uint64]*skNodeBinding{1: binding},
				waiters:      make(map[uint64]*propWaiter),
				closedCh:     dst.MakeChan[struct{}](w, 0),
				evictedCh:    dst.MakeChan[struct{}](w, 0),
			}

			errCh := dst.MakeChan[error](w, 1)
			w.Go(func() {
				_, err := l.Append(ctx, replication.CommandEnvelope{
					Watermark: replication.Watermark{PartitionID: "rp8-full-inbox", Epoch: 1},
					Payload:   []byte("blocked-on-full-inbox"),
				})
				errCh.Send(err)
			})

			w.Sleep(15 * time.Millisecond)
			cancel()

			gotErr, _ := errCh.Recv()
			if !errors.Is(gotErr, context.Canceled) {
				h.Failf("Append on full inbox after cancel = %v, want context.Canceled", gotErr)
				return
			}
			h.Mark("ctx-canceled-on-full-inbox")
		})
	})
}

func TestSafekeeper_AppendFastPath_EvictionAndFailover(t *testing.T) {
	t.Run("dst_leader_failover_and_close", func(t *testing.T) {
		dsttest.Run(t, dsttest.Options{
			Seeds: 3,
		}, func(h *dsttest.Harness) {
			w := h.World()
			h.Sometimes("append-failover-committed")
			h.Sometimes("append-closed-rejected")
			ctx, cancel := dst.WithTimeout(w, context.Background(), 30*time.Second)
			defer cancel()

			tr := newDSTClusterTransport(w, h.Seed(), 0, 0, time.Millisecond)
			sk, err := NewClusterLoglet(Config{
				PartitionID:      "rp8-dst-failover",
				Epoch:            1,
				NodeIDs:          []uint64{1, 2, 3},
				WorkerCount:      1,
				TickInterval:     10 * time.Millisecond,
				ElectionTick:     5,
				HeartbeatTick:    1,
				QuiesceIdleTicks: -1,
				Transport:        tr,
				World:            w,
			})
			if err != nil {
				h.Failf("NewClusterLoglet: %v", err)
				return
			}
			defer func() { _ = sk.Close() }()

			leader, err := sk.WaitLeader(ctx)
			if err != nil {
				h.Failf("WaitLeader: %v", err)
				return
			}

			// Initial Append on targetNodeID == 0 fire-and-forget path.
			wm1, err := sk.Append(ctx, replication.CommandEnvelope{
				Watermark:      replication.Watermark{PartitionID: "rp8-dst-failover", Epoch: 1},
				IdempotencyKey: "pre-failover",
				Payload:        []byte("before-kill"),
			})
			if err != nil {
				h.Failf("pre-failover Append: %v", err)
				return
			}

			// Directly exercise zero-propErrCh missing-group guard on skWorker.
			if n := sk.getNode(leader); n != nil {
				_ = n.enqueue(skCmd{
					kind:     skCmdPropose,
					groupKey: "nonexistent-group",
					data:     []byte("noop"),
				})
			}

			// Kill the leader so subsequent Appends must fail over via simRetryTimer.
			if err := sk.KillNode(leader); err != nil {
				h.Failf("KillNode(%d): %v", leader, err)
				return
			}

			wm2, err := sk.Append(ctx, replication.CommandEnvelope{
				Watermark:      replication.Watermark{PartitionID: "rp8-dst-failover", Epoch: 1},
				IdempotencyKey: "post-failover",
				Payload:        []byte("after-kill"),
			})
			if err != nil {
				h.Failf("post-failover Append: %v", err)
				return
			}
			if wm2.Index <= wm1.Index {
				h.Failf("expected monotonic index across failover: wm1=%+v wm2=%+v", wm1, wm2)
				return
			}
			h.Mark("append-failover-committed")

			// Close the loglet and verify Append returns ErrClosed cleanly.
			if err := sk.Close(); err != nil {
				h.Failf("Close: %v", err)
				return
			}
			if _, err := sk.Append(ctx, replication.CommandEnvelope{
				Watermark: replication.Watermark{PartitionID: "rp8-dst-failover", Epoch: 1},
				Payload:   []byte("after-close"),
			}); !errors.Is(err, virtuallog.ErrClosed) {
				h.Failf("Append after Close = %v, want ErrClosed", err)
				return
			}
			h.Mark("append-closed-rejected")
		})
	})

	t.Run("dst_node_eviction", func(t *testing.T) {
		dsttest.Run(t, dsttest.Options{
			Seeds: 3,
		}, func(h *dsttest.Harness) {
			w := h.World()
			h.Sometimes("evicted-append-rejected")
			h.Sometimes("surviving-quorum-append-ok")
			ctx, cancel := dst.WithTimeout(w, context.Background(), 30*time.Second)
			defer cancel()

			tr := newDSTClusterTransport(w, h.Seed(), 0, 0, time.Millisecond)
			nodeIDs := []uint64{1, 2, 3}
			nodes := make(map[uint64]*Loglet, len(nodeIDs))
			for _, id := range nodeIDs {
				lg, err := NewClusterLoglet(Config{
					PartitionID:      "rp8-dst-evict",
					Epoch:            1,
					NodeIDs:          nodeIDs,
					LocalNodeID:      id,
					WorkerCount:      1,
					TickInterval:     10 * time.Millisecond,
					ElectionTick:     5,
					HeartbeatTick:    1,
					QuiesceIdleTicks: -1,
					Transport:        tr,
					World:            w,
				})
				if err != nil {
					h.Failf("NewClusterLoglet(%d): %v", id, err)
					return
				}
				nodes[id] = lg
				defer func(l *Loglet) { _ = l.Close() }(lg)
			}

			// Self-remove the current leader so the victim deterministically
			// applies its own ConfChangeRemoveNode and enters ErrNodeEvicted.
			victim, err := nodes[1].WaitLeader(ctx)
			if err != nil {
				h.Failf("WaitLeader: %v", err)
				return
			}
			survivor := uint64(1)
			if survivor == victim {
				survivor = 2
			}
			if err := nodes[victim].RemoveNode(ctx, victim); err != nil {
				h.Failf("RemoveNode(%d): %v", victim, err)
				return
			}

			// Wait until the evicted node observes eviction.
			var evErr error
			for attempt := 0; attempt < 200; attempt++ {
				probeCtx, probeCancel := dst.WithTimeout(w, ctx, 500*time.Millisecond)
				_, evErr = nodes[victim].Members(probeCtx)
				probeCancel()
				if errors.Is(evErr, ErrNodeEvicted) {
					break
				}
				w.Sleep(20 * time.Millisecond)
			}
			if !errors.Is(evErr, ErrNodeEvicted) {
				h.Failf("victim node %d did not observe eviction: last Members err=%v", victim, evErr)
				return
			}

			// Directly exercise zero-propErrCh evicted-group guard on skWorker.
			if n := nodes[victim].getNode(victim); n != nil {
				_ = n.enqueue(skCmd{
					kind:     skCmdPropose,
					groupKey: nodes[victim].groupKey,
					data:     []byte("evicted-fire-and-forget"),
				})
			}

			// Fire-and-forget Append (targetNodeID == 0) on evicted node returns ErrNodeEvicted.
			if _, err := nodes[victim].Append(ctx, replication.CommandEnvelope{
				Watermark: replication.Watermark{PartitionID: "rp8-dst-evict", Epoch: 1},
				Payload:   []byte("evicted-append"),
			}); !errors.Is(err, ErrNodeEvicted) {
				h.Failf("Append on evicted node %d = %v, want ErrNodeEvicted", victim, err)
				return
			}

			// Synchronous AppendToNode (targetNodeID != 0) must still report ErrNodeEvicted.
			if _, err := nodes[victim].AppendToNode(ctx, victim, replication.CommandEnvelope{
				Watermark: replication.Watermark{PartitionID: "rp8-dst-evict", Epoch: 1},
				Payload:   []byte("evicted-append-to-node"),
			}); !errors.Is(err, ErrNodeEvicted) {
				h.Failf("AppendToNode on evicted node %d = %v, want ErrNodeEvicted", victim, err)
				return
			}
			h.Mark("evicted-append-rejected")

			// Remaining quorum still elects a new leader and commits via fast path.
			if _, err := nodes[survivor].Append(ctx, replication.CommandEnvelope{
				Watermark: replication.Watermark{PartitionID: "rp8-dst-evict", Epoch: 1},
				Payload:   []byte("post-eviction-ok"),
			}); err != nil {
				h.Failf("Append on surviving node %d: %v", survivor, err)
				return
			}
			h.Mark("surviving-quorum-append-ok")
		})
	})

	t.Run("real_world_pooled_timer_concurrent_failover_and_close", func(t *testing.T) {
		// LIFO cleanup order: sk.Close() and cancel() run BEFORE wg.Wait(),
		// guaranteeing every spawned goroutine exits even on early t.Fatalf.
		var wg sync.WaitGroup
		defer wg.Wait()

		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()

		marker := []byte("barrier-failover-append")
		baseTr := NewMemoryTransport(101)
		intercept := &failoverInterceptTransport{
			base:         baseTr,
			marker:       marker,
			interceptedC: make(chan struct{}),
		}

		sk, err := NewClusterLoglet(Config{
			PartitionID:   "rp8-real-failover",
			Epoch:         1,
			NodeIDs:       []uint64{1, 2, 3},
			TickInterval:  10 * time.Millisecond,
			ElectionTick:  6,
			HeartbeatTick: 1,
			Transport:     intercept,
		})
		if err != nil {
			t.Fatalf("NewClusterLoglet: %v", err)
		}
		defer func() { _ = sk.Close() }()

		if _, err := sk.WaitLeader(ctx); err != nil {
			t.Fatalf("WaitLeader: %v", err)
		}

		// Ensure the cluster is actively committing before arming the barrier.
		if _, err := sk.Append(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: "rp8-real-failover", Epoch: 1},
			IdempotencyKey: "warmup",
			Payload:        []byte("warmup-payload"),
		}); err != nil {
			t.Fatalf("warmup Append: %v", err)
		}

		// Arm the transport interceptor for whichever leader proposes the
		// barrier append, holding its MsgApp uncommitted on that leader until
		// KillNode(killedLeader) triggers election + pooled retryTimer retry.
		intercept.arm()

		type barrierResult struct {
			wm  replication.Watermark
			err error
		}
		barrierDone := make(chan barrierResult, 1)
		wg.Add(1)
		go func() {
			defer wg.Done()
			wm, err := sk.Append(ctx, replication.CommandEnvelope{
				Watermark:      replication.Watermark{PartitionID: "rp8-real-failover", Epoch: 1},
				IdempotencyKey: "barrier-key",
				Payload:        marker,
			})
			barrierDone <- barrierResult{wm: wm, err: err}
		}()

		// Deterministically wait until whichever leader proposes the barrier
		// append has its MsgApp intercepted (zero wall-clock sleep; fail fast
		// if barrierDone arrives unexpectedly early).
		select {
		case <-intercept.interceptedC:
		case res := <-barrierDone:
			t.Fatalf("barrier Append returned unexpectedly before failover: wm=%+v err=%v", res.wm, res.err)
		case <-ctx.Done():
			t.Fatalf("timed out waiting for barrier append MsgApp")
		}
		killedLeader := intercept.interceptedLeader.Load()
		killedTerm := intercept.interceptedTerm.Load()

		// Launch concurrent writers right as we kill the intercepted leader to
		// exercise lazy pooled retryTimer acquisition, reset, and release.
		const workers = 16
		const perWorker = 8
		errCh := make(chan error, workers*perWorker)
		for g := 0; g < workers; g++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				for i := 0; i < perWorker; i++ {
					if _, err := sk.Append(ctx, replication.CommandEnvelope{
						Watermark:      replication.Watermark{PartitionID: "rp8-real-failover", Epoch: 1},
						IdempotencyKey: fmt.Sprintf("w%d-%d", id, i),
						Payload:        []byte("concurrent-payload"),
					}); err != nil {
						errCh <- err
						return
					}
				}
			}(g)
		}
		if err := sk.KillNode(killedLeader); err != nil {
			t.Fatalf("KillNode(%d): %v", killedLeader, err)
		}

		// Verify the exact barrier append retried via the pooled retryTimer
		// and committed in a strictly higher Raft term on the new leader.
		barrierRes := <-barrierDone
		if barrierRes.err != nil {
			t.Fatalf("barrier Append across failover failed: %v", barrierRes.err)
		}
		if barrierRes.wm.Term <= killedTerm {
			t.Fatalf("expected barrier Append to commit in a higher term after failover: got term %d <= killed leader term %d",
				barrierRes.wm.Term, killedTerm)
		}

		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatalf("concurrent Append across failover failed: %v", err)
		}

		if err := sk.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if _, err := sk.Append(ctx, replication.CommandEnvelope{
			Watermark: replication.Watermark{PartitionID: "rp8-real-failover", Epoch: 1},
			Payload:   []byte("closed"),
		}); !errors.Is(err, virtuallog.ErrClosed) {
			t.Fatalf("Append after Close = %v, want ErrClosed", err)
		}
	})
}

type failoverInterceptTransport struct {
	base              *MemoryTransport
	marker            []byte
	armed             atomic.Bool
	interceptedLeader atomic.Uint64
	interceptedTerm   atomic.Uint64
	intercepted       sync.Once
	interceptedC      chan struct{}
}

func (f *failoverInterceptTransport) arm() {
	f.armed.Store(true)
}

func (f *failoverInterceptTransport) Register(nodeID uint64, handler MessageHandler) {
	f.base.Register(nodeID, handler)
}

func (f *failoverInterceptTransport) Unregister(nodeID uint64) {
	f.base.Unregister(nodeID)
}

func (f *failoverInterceptTransport) Send(ctx context.Context, msg *raftpb.Message) error {
	if f.armed.Load() && msg != nil && msg.GetType() == raftpb.MsgApp {
		from := msg.GetFrom()
		for _, e := range msg.Entries {
			if bytes.Contains(e.Data, f.marker) {
				if f.interceptedLeader.CompareAndSwap(0, from) {
					f.interceptedTerm.Store(msg.GetTerm())
					f.intercepted.Do(func() { close(f.interceptedC) })
					return nil
				}
				if f.interceptedLeader.Load() == from {
					return nil
				}
				break
			}
		}
	}
	return f.base.Send(ctx, msg)
}

func BenchmarkSafekeeper_Append_MemWAL_c64(b *testing.B) {
	ctx := context.Background()
	payload := bytes.Repeat([]byte("a"), 256)

	sk, err := NewClusterLoglet(Config{
		PartitionID:   "bench-memwal-c64",
		Epoch:         1,
		NodeIDs:       []uint64{1},
		TickInterval:  10 * time.Millisecond,
		ElectionTick:  8,
		HeartbeatTick: 1,
		Transport:     NewMemoryTransport(902),
	})
	if err != nil {
		b.Fatalf("NewClusterLoglet: %v", err)
	}
	defer func() { _ = sk.Close() }()

	if _, err := sk.WaitLeader(ctx); err != nil {
		b.Fatalf("WaitLeader: %v", err)
	}
	env := replication.CommandEnvelope{
		Watermark: replication.Watermark{PartitionID: "bench-memwal-c64", Epoch: 1},
		Payload:   payload,
	}
	if _, err := sk.Append(ctx, env); err != nil {
		b.Fatalf("warmup Append: %v", err)
	}

	const concurrency = 64
	latencies := make([]time.Duration, b.N)

	b.ReportAllocs()
	b.ResetTimer()
	startWall := time.Now()

	var next atomic.Int64
	var errOnce sync.Once
	var firstErr error
	var wg sync.WaitGroup
	wg.Add(concurrency)
	for w := 0; w < concurrency; w++ {
		go func() {
			defer wg.Done()
			for {
				idx := next.Add(1) - 1
				if idx >= int64(b.N) {
					return
				}
				t0 := time.Now()
				if _, err := sk.Append(ctx, env); err != nil {
					errOnce.Do(func() { firstErr = err })
					return
				}
				latencies[idx] = time.Since(t0)
			}
		}()
	}
	wg.Wait()
	wallElapsed := time.Since(startWall)
	b.StopTimer()

	if firstErr != nil {
		b.Fatalf("Append: %v", firstErr)
	}
	if len(latencies) > 0 {
		slices.Sort(latencies)
		p50 := latencies[(len(latencies)-1)*50/100]
		p99 := latencies[(len(latencies)-1)*99/100]
		b.ReportMetric(float64(p50)/float64(time.Millisecond), "p50-ms")
		b.ReportMetric(float64(p99)/float64(time.Millisecond), "p99-ms")
		if wallElapsed > 0 {
			b.ReportMetric(float64(b.N)/wallElapsed.Seconds(), "ops/s")
		}
	}
}

func BenchmarkMemoryWALStore_Save(b *testing.B) {
	payload := bytes.Repeat([]byte("w"), 256)

	for _, batchSize := range []int{1, 16} {
		b.Run(fmt.Sprintf("batch=%d", batchSize), func(b *testing.B) {
			store := NewMemoryWALStore()
			term := uint64(1)
			vote := uint64(1)
			commit := uint64(0)
			hs := &raftpb.HardState{
				Term:   &term,
				Vote:   &vote,
				Commit: &commit,
			}
			indices := make([]uint64, batchSize)
			entries := make([]*raftpb.Entry, batchSize)
			typ := raftpb.EntryNormal
			for j := 0; j < batchSize; j++ {
				entries[j] = &raftpb.Entry{
					Term:  &term,
					Index: &indices[j],
					Type:  &typ,
					Data:  payload,
				}
			}

			var idx uint64
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if idx >= 4096 {
					store = NewMemoryWALStore()
					idx = 0
				}
				for j := 0; j < batchSize; j++ {
					idx++
					indices[j] = idx
				}
				commit = idx
				if err := store.Save(hs, nil, entries); err != nil {
					b.Fatalf("Save: %v", err)
				}
			}
		})
	}
}

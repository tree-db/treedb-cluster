package virtuallog

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	treedb "treedb.dev"
	"treedb.dev/replication"
)

const (
	barrierPayloadVersionV1 byte = 1
	barrierOpSplit          byte = 1
	barrierOpMerge          byte = 2

	sysRangeWMMagic = "TWM1"
	sysRangeWMBytes = 4 + 8*5
)

var (
	// barrierPayloadMagic starts with 0x00 so barrier commands are strictly
	// disjoint from KV (0x01) and gateway ('G') payloads.
	barrierPayloadMagic = [4]byte{0x00, 'T', 'S', 'M'}

	// ErrRangeEpochMismatch indicates a proposal targeted a stale RangeEpoch,
	// a key outside this host's active [StartKey, EndKey), or a merged range.
	ErrRangeEpochMismatch = errors.New("virtuallog: range epoch mismatch")

	// ErrRangeRetired indicates a range has been frozen/sealed for merge or
	// retired and no longer accepts writes.
	ErrRangeRetired = errors.New("virtuallog: range retired")

	// ErrPendingBarrierUnpublished indicates a SplitBarrier or MergeBarrier
	// committed in Raft and applied locally, awaiting _meta Directory
	// publication before serving writes at the new RangeEpoch.
	ErrPendingBarrierUnpublished = errors.New("virtuallog: pending split/merge barrier awaits metadata publication")

	// ErrRightRangeNotDrained indicates a replica attempted to apply a
	// MergeBarrier on R_left before R_right finished draining its sealed WAL up
	// to (RightSealedEpoch, RightSealedIndex). Retryable once R_right drains.
	ErrRightRangeNotDrained = errors.New("virtuallog: merge right range not yet drained to sealed watermark")
)

// RangeBoundsDescriptor is a consensus-agnostic range routing hint returned in
// RangeEpochMismatchError after a committed split or merge so callers can heal
// RangeCache and retry in 1 hop (<1 ms).
type RangeBoundsDescriptor struct {
	PartitionID string                  `json:"partition_id"`
	RangeID     uint64                  `json:"range_id,omitempty"`
	Bounds      replication.RangeBounds `json:"bounds"`
	RangeEpoch  uint64                  `json:"range_epoch"`
}

func (d RangeBoundsDescriptor) clone() RangeBoundsDescriptor {
	cp := d
	cp.Bounds = d.Bounds.Clone()
	return cp
}

// RangeEpochMismatchError carries the host's updated {Left, Right} (after a
// split) or {Merged} (after a committed merge) routing descriptors so gateways
// heal RangeCache without a _meta round-trip.
type RangeEpochMismatchError struct {
	PartitionID   string
	ExpectedEpoch uint64
	ActualEpoch   uint64
	Left          RangeBoundsDescriptor
	Right         *RangeBoundsDescriptor
	Merged        *RangeBoundsDescriptor
	Key           []byte
}

func (e *RangeEpochMismatchError) Error() string {
	if e == nil {
		return ErrRangeEpochMismatch.Error()
	}
	return fmt.Sprintf("%s: partition=%q req_epoch=%d actual_epoch=%d key=%s left=[%s,%s)",
		ErrRangeEpochMismatch.Error(), e.PartitionID, e.ExpectedEpoch, e.ActualEpoch,
		hex.EncodeToString(e.Key), hex.EncodeToString(e.Left.Bounds.StartKey), formatRangeEndHex(e.Left.Bounds.EndKey))
}

// Unwrap exposes ErrRangeEpochMismatch for errors.Is matching.
func (e *RangeEpochMismatchError) Unwrap() error { return ErrRangeEpochMismatch }

func formatRangeEndHex(end []byte) string {
	if len(end) == 0 {
		return "+inf"
	}
	return hex.EncodeToString(end)
}

// SplitBarrierPayload is the deterministic Raft barrier command committed on
// R_parent to split [StartKey, EndKey) at SplitKey into R_parent =
// [StartKey, SplitKey) and NewPartitionID = [SplitKey, EndKey) at
// NextRangeEpoch with zero user-key copies.
type SplitBarrierPayload struct {
	ParentPartitionID string `json:"parent_partition_id"`
	NewPartitionID    string `json:"new_partition_id"`
	NewRangeID        uint64 `json:"new_range_id"`
	SplitKey          []byte `json:"split_key"`
	NextRangeEpoch    uint64 `json:"next_range_epoch"`
}

// MergeBarrierPayload is the deterministic Raft barrier command committed on
// R_left to atomically expand [A, B) to [A, C) at NextRangeEpoch and retire
// adjacent co-located R_right = [B, C) with zero user-key copies.
// RightSealedEpoch / RightSealedIndex carry R_right's sealed WAL watermark so
// lagging followers fail closed with ErrRightRangeNotDrained until R_right has
// drained all committed records into SharedDB before R_left expands over [B, C).
type MergeBarrierPayload struct {
	LeftPartitionID  string `json:"left_partition_id"`
	RightPartitionID string `json:"right_partition_id"`
	RightRangeID     uint64 `json:"right_range_id"`
	RightStartKey    []byte `json:"right_start_key"`
	RightEndKey      []byte `json:"right_end_key,omitempty"`
	RightSealedEpoch uint64 `json:"right_sealed_epoch,omitempty"`
	RightSealedIndex uint64 `json:"right_sealed_index,omitempty"`
	NextRangeEpoch   uint64 `json:"next_range_epoch"`
}

// FrozenMergeState is persisted on R_right when FreezeForMerge seals and drains
// R_right before R_left commits MergeBarrier. It enables RecoverAllPending to
// automatically finish an interrupted merge after a leader crash without
// advertising uncommitted epoch N+1 to clients.
type FrozenMergeState struct {
	LeftPartitionID  string `json:"left_partition_id"`
	LeftRangeID      uint64 `json:"left_range_id"`
	RightSealedEpoch uint64 `json:"right_sealed_epoch"`
	RightSealedIndex uint64 `json:"right_sealed_index"`
}

// SplitApplyResult summarizes an applied SplitBarrier transition.
type SplitApplyResult struct {
	Watermark     replication.Watermark
	Left          RangeBoundsDescriptor
	Right         RangeBoundsDescriptor
	ApplyDuration time.Duration
	Duplicate     bool
}

// MergeApplyResult summarizes an applied MergeBarrier transition.
type MergeApplyResult struct {
	Watermark     replication.Watermark
	Merged        RangeBoundsDescriptor
	RetiredRight  string
	ApplyDuration time.Duration
	Duplicate     bool
}

// LocalRangeMeta is persisted atomically under "\x00sys/range/<partID>/\x00meta"
// inside the same treedb.Batch as the range watermark(s) so crash-restart
// immediately restores post-split/post-merge bounds and pending _meta
// publications idempotently.
type LocalRangeMeta struct {
	PartitionID    string                  `json:"partition_id"`
	Bounds         replication.RangeBounds `json:"bounds"`
	RangeEpoch     uint64                  `json:"range_epoch"`
	Retired        bool                    `json:"retired,omitempty"`
	FrozenForMerge *FrozenMergeState       `json:"frozen_for_merge,omitempty"`
	MergedInto     *RangeBoundsDescriptor  `json:"merged_into,omitempty"`
	PendingSplit   *SplitBarrierPayload    `json:"pending_split,omitempty"`
	PendingMerge   *MergeBarrierPayload    `json:"pending_merge,omitempty"`
	LastSplit      *SplitBarrierPayload    `json:"last_split,omitempty"`
	LastMerge      *MergeBarrierPayload    `json:"last_merge,omitempty"`
}

type rangeTransitionHint struct {
	left   RangeBoundsDescriptor
	right  *RangeBoundsDescriptor
	merged *RangeBoundsDescriptor
}

type pendingBarrierState struct {
	split *SplitBarrierPayload
	merge *MergeBarrierPayload
}

// rangeBarrierState packs all structural range routing state into ONE immutable
// snapshot published via atomic.Pointer so ProposeWithRangeCheck, RangeBounds,
// RangeEpoch, and error builders never observe torn split/merge state.
type rangeBarrierState struct {
	bounds      replication.RangeBounds
	epoch       uint64
	retired     bool
	frozenMerge *FrozenMergeState
	hint        *rangeTransitionHint
	pending     *pendingBarrierState
}

func (s *rangeBarrierState) clone() rangeBarrierState {
	if s == nil {
		return rangeBarrierState{}
	}
	cp := rangeBarrierState{
		bounds:  s.bounds.Clone(),
		epoch:   s.epoch,
		retired: s.retired,
	}
	if s.frozenMerge != nil {
		fm := *s.frozenMerge
		cp.frozenMerge = &fm
	}
	if s.hint != nil {
		h := &rangeTransitionHint{left: s.hint.left.clone()}
		if s.hint.right != nil {
			r := s.hint.right.clone()
			h.right = &r
		}
		if s.hint.merged != nil {
			m := s.hint.merged.clone()
			h.merged = &m
		}
		cp.hint = h
	}
	if s.pending != nil {
		cp.pending = &pendingBarrierState{
			split: cloneSplitPayload(s.pending.split),
			merge: cloneMergePayload(s.pending.merge),
		}
	}
	return cp
}

func (h *PartitionHost) loadRangeState() *rangeBarrierState {
	if st := h.rangeState.Load(); st != nil {
		return st
	}
	return &rangeBarrierState{bounds: h.rangeBounds.Clone()}
}

// updateRangeStateLocked atomically clones and updates h.rangeState under opMu.
// Caller MUST hold h.opMu.
func (h *PartitionHost) updateRangeStateLocked(fn func(next *rangeBarrierState)) {
	next := h.loadRangeState().clone()
	fn(&next)
	h.rangeState.Store(&next)
}

// IsBarrierPayload reports whether raw is an encoded SplitBarrierPayload or
// MergeBarrierPayload.
func IsBarrierPayload(raw []byte) bool {
	return len(raw) >= 6 &&
		raw[0] == barrierPayloadMagic[0] &&
		raw[1] == barrierPayloadMagic[1] &&
		raw[2] == barrierPayloadMagic[2] &&
		raw[3] == barrierPayloadMagic[3] &&
		raw[4] == barrierPayloadVersionV1 &&
		(raw[5] == barrierOpSplit || raw[5] == barrierOpMerge)
}

// EncodeSplitBarrierPayload encodes p into a deterministic wire payload.
func EncodeSplitBarrierPayload(p SplitBarrierPayload) ([]byte, error) {
	if strings.TrimSpace(p.ParentPartitionID) == "" || strings.TrimSpace(p.NewPartitionID) == "" {
		return nil, fmt.Errorf("%w: split barrier requires non-empty parent and new partition IDs", ErrInvalidConfig)
	}
	if p.ParentPartitionID == p.NewPartitionID {
		return nil, fmt.Errorf("%w: split barrier new partition ID equals parent %q", ErrInvalidConfig, p.ParentPartitionID)
	}
	if len(p.SplitKey) == 0 || p.SplitKey[0] == 0x00 {
		return nil, fmt.Errorf("%w: split key must be non-empty and not start with NUL", ErrInvalidConfig)
	}
	if p.NextRangeEpoch == 0 {
		return nil, fmt.Errorf("%w: split barrier NextRangeEpoch must be >= 1", ErrInvalidConfig)
	}
	body, err := json.Marshal(p)
	if err != nil {
		return nil, fmt.Errorf("virtuallog: encode split barrier: %w", err)
	}
	out := make([]byte, 6+len(body))
	copy(out[0:4], barrierPayloadMagic[:])
	out[4] = barrierPayloadVersionV1
	out[5] = barrierOpSplit
	copy(out[6:], body)
	return out, nil
}

// DecodeSplitBarrierPayload decodes a SplitBarrierPayload if raw is a split barrier.
func DecodeSplitBarrierPayload(raw []byte) (SplitBarrierPayload, bool, error) {
	if !IsBarrierPayload(raw) || raw[5] != barrierOpSplit {
		return SplitBarrierPayload{}, false, nil
	}
	var p SplitBarrierPayload
	if err := json.Unmarshal(raw[6:], &p); err != nil {
		return SplitBarrierPayload{}, true, fmt.Errorf("%w: decode split barrier: %v", replication.ErrCorruptEnvelope, err)
	}
	return p, true, nil
}

// EncodeMergeBarrierPayload encodes p into a deterministic wire payload.
func EncodeMergeBarrierPayload(p MergeBarrierPayload) ([]byte, error) {
	if strings.TrimSpace(p.LeftPartitionID) == "" || strings.TrimSpace(p.RightPartitionID) == "" {
		return nil, fmt.Errorf("%w: merge barrier requires non-empty left and right partition IDs", ErrInvalidConfig)
	}
	if p.LeftPartitionID == p.RightPartitionID {
		return nil, fmt.Errorf("%w: merge barrier left and right partition IDs match (%q)", ErrInvalidConfig, p.LeftPartitionID)
	}
	if len(p.RightStartKey) == 0 || p.RightStartKey[0] == 0x00 {
		return nil, fmt.Errorf("%w: merge barrier right start key must be non-empty and not start with NUL", ErrInvalidConfig)
	}
	if len(p.RightEndKey) > 0 && (p.RightEndKey[0] == 0x00 || bytes.Compare(p.RightStartKey, p.RightEndKey) >= 0) {
		return nil, fmt.Errorf("%w: merge barrier invalid right bounds", ErrInvalidConfig)
	}
	if p.NextRangeEpoch == 0 {
		return nil, fmt.Errorf("%w: merge barrier NextRangeEpoch must be >= 1", ErrInvalidConfig)
	}
	body, err := json.Marshal(p)
	if err != nil {
		return nil, fmt.Errorf("virtuallog: encode merge barrier: %w", err)
	}
	out := make([]byte, 6+len(body))
	copy(out[0:4], barrierPayloadMagic[:])
	out[4] = barrierPayloadVersionV1
	out[5] = barrierOpMerge
	copy(out[6:], body)
	return out, nil
}

// DecodeMergeBarrierPayload decodes a MergeBarrierPayload if raw is a merge barrier.
func DecodeMergeBarrierPayload(raw []byte) (MergeBarrierPayload, bool, error) {
	if !IsBarrierPayload(raw) || raw[5] != barrierOpMerge {
		return MergeBarrierPayload{}, false, nil
	}
	var p MergeBarrierPayload
	if err := json.Unmarshal(raw[6:], &p); err != nil {
		return MergeBarrierPayload{}, true, fmt.Errorf("%w: decode merge barrier: %v", replication.ErrCorruptEnvelope, err)
	}
	return p, true, nil
}

func sysRangeWMKey(partitionID string) []byte {
	k := make([]byte, 0, len(replication.SystemRangePrefix)+len(partitionID)+4)
	k = append(k, replication.SystemRangePrefix...)
	k = append(k, partitionID...)
	k = append(k, '/', 0, 'w', 'm')
	return k
}

func sysRangeMetaKey(partitionID string) []byte {
	k := make([]byte, 0, len(replication.SystemRangePrefix)+len(partitionID)+6)
	k = append(k, replication.SystemRangePrefix...)
	k = append(k, partitionID...)
	k = append(k, '/', 0, 'm', 'e', 't', 'a')
	return k
}

type rawWMMeta struct {
	epoch    uint64
	term     uint64
	index    uint64
	idemHead uint64
	idemTail uint64
}

func encodeRawWM(m rawWMMeta) []byte {
	buf := make([]byte, sysRangeWMBytes)
	copy(buf[0:4], sysRangeWMMagic)
	binary.BigEndian.PutUint64(buf[4:12], m.epoch)
	binary.BigEndian.PutUint64(buf[12:20], m.term)
	binary.BigEndian.PutUint64(buf[20:28], m.index)
	binary.BigEndian.PutUint64(buf[28:36], m.idemHead)
	binary.BigEndian.PutUint64(buf[36:44], m.idemTail)
	return buf
}

func decodeRawWM(raw []byte) (rawWMMeta, error) {
	if len(raw) != sysRangeWMBytes || string(raw[0:4]) != sysRangeWMMagic {
		return rawWMMeta{}, fmt.Errorf("%w: corrupt watermark metadata (%d bytes)", replication.ErrCorruptEnvelope, len(raw))
	}
	return rawWMMeta{
		epoch:    binary.BigEndian.Uint64(raw[4:12]),
		term:     binary.BigEndian.Uint64(raw[12:20]),
		index:    binary.BigEndian.Uint64(raw[20:28]),
		idemHead: binary.BigEndian.Uint64(raw[28:36]),
		idemTail: binary.BigEndian.Uint64(raw[36:44]),
	}, nil
}

func readRawWM(db *treedb.DB, partitionID string) (rawWMMeta, bool, error) {
	raw, err := db.Get(sysRangeWMKey(partitionID))
	if err != nil {
		if errors.Is(err, treedb.ErrKeyNotFound) {
			return rawWMMeta{}, false, nil
		}
		return rawWMMeta{}, false, err
	}
	if len(raw) == 0 {
		return rawWMMeta{}, false, nil
	}
	m, err := decodeRawWM(raw)
	if err != nil {
		return rawWMMeta{}, false, err
	}
	return m, true, nil
}

func wmReachesSealed(wm replication.Watermark, wantEpoch, wantIndex uint64) bool {
	if wantEpoch == 0 && wantIndex == 0 {
		return true
	}
	if wm.Epoch > wantEpoch {
		return true
	}
	return wm.Epoch == wantEpoch && wm.Index >= wantIndex
}

func rawWMAtLeast(m rawWMMeta, has bool, wantEpoch, wantIndex uint64) bool {
	if wantEpoch == 0 && wantIndex == 0 {
		return true
	}
	if !has {
		return wantIndex == 0
	}
	if m.epoch > wantEpoch {
		return true
	}
	return m.epoch == wantEpoch && m.index >= wantIndex
}

// ReadLocalRangeMeta reads the persisted local structural metadata for
// partitionID from db ("\x00sys/range/<partitionID>/\x00meta").
func ReadLocalRangeMeta(db *treedb.DB, partitionID string) (LocalRangeMeta, bool, error) {
	if db == nil || strings.TrimSpace(partitionID) == "" {
		return LocalRangeMeta{}, false, nil
	}
	raw, err := db.Get(sysRangeMetaKey(partitionID))
	if err != nil {
		if errors.Is(err, treedb.ErrKeyNotFound) {
			return LocalRangeMeta{}, false, nil
		}
		return LocalRangeMeta{}, false, err
	}
	if len(raw) == 0 {
		return LocalRangeMeta{}, false, nil
	}
	var m LocalRangeMeta
	if err := json.Unmarshal(raw, &m); err != nil {
		return LocalRangeMeta{}, false, fmt.Errorf("%w: decode local range meta: %v", replication.ErrCorruptEnvelope, err)
	}
	return m, true, nil
}

func parseRangeIDFromPartitionID(partID string) uint64 {
	const prefix = "range-"
	if !strings.HasPrefix(partID, prefix) {
		return 0
	}
	id, err := strconv.ParseUint(partID[len(prefix):], 10, 64)
	if err != nil {
		return 0
	}
	return id
}

func cloneSplitPayload(p *SplitBarrierPayload) *SplitBarrierPayload {
	if p == nil {
		return nil
	}
	cp := *p
	cp.SplitKey = append([]byte(nil), p.SplitKey...)
	return &cp
}

func cloneMergePayload(p *MergeBarrierPayload) *MergeBarrierPayload {
	if p == nil {
		return nil
	}
	cp := *p
	cp.RightStartKey = append([]byte(nil), p.RightStartKey...)
	if len(p.RightEndKey) > 0 {
		cp.RightEndKey = append([]byte(nil), p.RightEndKey...)
	} else {
		cp.RightEndKey = nil
	}
	return &cp
}

func (h *PartitionHost) applyRestoredLocalRangeMeta(m *LocalRangeMeta) {
	if m == nil {
		return
	}
	next := &rangeBarrierState{
		bounds:  m.Bounds.Clone(),
		epoch:   m.RangeEpoch,
		retired: m.Retired,
	}
	if m.FrozenForMerge != nil {
		fm := *m.FrozenForMerge
		next.frozenMerge = &fm
	}
	if m.PendingSplit != nil || m.PendingMerge != nil {
		next.pending = &pendingBarrierState{
			split: cloneSplitPayload(m.PendingSplit),
			merge: cloneMergePayload(m.PendingMerge),
		}
	}
	if m.MergedInto != nil {
		merged := m.MergedInto.clone()
		next.hint = &rangeTransitionHint{
			left: RangeBoundsDescriptor{
				PartitionID: h.partitionID,
				RangeID:     parseRangeIDFromPartitionID(h.partitionID),
				Bounds:      m.Bounds.Clone(),
				RangeEpoch:  m.RangeEpoch,
			},
			merged: &merged,
		}
	} else if m.LastSplit != nil {
		leftDesc := RangeBoundsDescriptor{
			PartitionID: h.partitionID,
			RangeID:     parseRangeIDFromPartitionID(h.partitionID),
			Bounds:      m.Bounds.Clone(),
			RangeEpoch:  m.RangeEpoch,
		}
		var rightPtr *RangeBoundsDescriptor
		if rm, ok, _ := ReadLocalRangeMeta(h.db, m.LastSplit.NewPartitionID); ok {
			rd := RangeBoundsDescriptor{
				PartitionID: m.LastSplit.NewPartitionID,
				RangeID:     m.LastSplit.NewRangeID,
				Bounds:      rm.Bounds.Clone(),
				RangeEpoch:  rm.RangeEpoch,
			}
			rightPtr = &rd
		}
		next.hint = &rangeTransitionHint{
			left:  leftDesc,
			right: rightPtr,
		}
	}
	h.rangeState.Store(next)
}

// LocalRangeMeta returns the persisted local structural metadata for this host.
func (h *PartitionHost) LocalRangeMeta() (LocalRangeMeta, bool, error) {
	h.dbMu.RLock()
	defer h.dbMu.RUnlock()
	if h.dbClosed || h.db == nil {
		return LocalRangeMeta{}, false, ErrClosed
	}
	return ReadLocalRangeMeta(h.db, h.partitionID)
}

// IsRetired reports whether this range host was frozen/retired by a merge.
func (h *PartitionHost) IsRetired() bool {
	return h.loadRangeState().retired
}

// FrozenForMergeState returns the persisted freeze state if this right range
// was frozen for a merge that has not yet been retired from _meta.
func (h *PartitionHost) FrozenForMergeState() (*FrozenMergeState, bool) {
	st := h.loadRangeState()
	if st.frozenMerge == nil {
		return nil, false
	}
	cp := *st.frozenMerge
	return &cp, true
}

// PendingSplitBarrier returns any SplitBarrier committed & applied locally that
// has not yet been confirmed published in _meta Directory.
func (h *PartitionHost) PendingSplitBarrier() (*SplitBarrierPayload, bool) {
	st := h.loadRangeState()
	if st.pending == nil || st.pending.split == nil {
		return nil, false
	}
	return cloneSplitPayload(st.pending.split), true
}

// PendingMergeBarrier returns any MergeBarrier committed & applied locally that
// has not yet been confirmed published in _meta Directory.
func (h *PartitionHost) PendingMergeBarrier() (*MergeBarrierPayload, bool) {
	st := h.loadRangeState()
	if st.pending == nil || st.pending.merge == nil {
		return nil, false
	}
	return cloneMergePayload(st.pending.merge), true
}

// SetSplitAppliedHook registers an optional callback invoked after a
// SplitBarrier commits locally (called strictly outside dbMu and opMu).
func (h *PartitionHost) SetSplitAppliedHook(fn func(left, right RangeBoundsDescriptor)) {
	h.opMu.Lock()
	h.onSplitApplied = fn
	h.opMu.Unlock()
}

// SetMergeAppliedHook registers an optional callback invoked after a
// MergeBarrier commits locally (called strictly outside dbMu and opMu).
func (h *PartitionHost) SetMergeAppliedHook(fn func(merged RangeBoundsDescriptor, retiredRightPartID string)) {
	h.opMu.Lock()
	h.onMergeApplied = fn
	h.opMu.Unlock()
}

// MarkMergedInto updates a retired right-hand host's in-memory hint with the
// committed MergedInto descriptor AFTER R_left commits MergeBarrier so brief
// in-flight references redirect in 1 hop instead of waiting for _meta refresh.
func (h *PartitionHost) MarkMergedInto(merged RangeBoundsDescriptor) {
	mergedCopy := merged.clone()
	h.opMu.Lock()
	h.updateRangeStateLocked(func(next *rangeBarrierState) {
		next.retired = true
		next.frozenMerge = nil
		if mergedCopy.RangeEpoch > next.epoch {
			next.epoch = mergedCopy.RangeEpoch
		}
		next.hint = &rangeTransitionHint{
			left: RangeBoundsDescriptor{
				PartitionID: h.partitionID,
				RangeID:     parseRangeIDFromPartitionID(h.partitionID),
				Bounds:      next.bounds.Clone(),
				RangeEpoch:  next.epoch,
			},
			merged: &mergedCopy,
		}
	})
	h.opMu.Unlock()
}

func (h *PartitionHost) buildRangeEpochMismatchErrorFromState(st *rangeBarrierState, expectedEpoch uint64, key []byte) *RangeEpochMismatchError {
	if st == nil {
		st = h.loadRangeState()
	}
	leftDesc := RangeBoundsDescriptor{
		PartitionID: h.partitionID,
		RangeID:     parseRangeIDFromPartitionID(h.partitionID),
		Bounds:      st.bounds.Clone(),
		RangeEpoch:  st.epoch,
	}
	var rightPtr, mergedPtr *RangeBoundsDescriptor
	if st.hint != nil {
		if st.hint.merged != nil {
			cp := st.hint.merged.clone()
			mergedPtr = &cp
		}
		if st.hint.right != nil && st.hint.left.RangeEpoch == st.epoch {
			cp := st.hint.right.clone()
			rightPtr = &cp
		}
	}
	var keyCopy []byte
	if len(key) > 0 {
		keyCopy = append([]byte(nil), key...)
	}
	return &RangeEpochMismatchError{
		PartitionID:   h.partitionID,
		ExpectedEpoch: expectedEpoch,
		ActualEpoch:   st.epoch,
		Left:          leftDesc,
		Right:         rightPtr,
		Merged:        mergedPtr,
		Key:           keyCopy,
	}
}

func (h *PartitionHost) commitBatchUnderDBMu(batch treedb.Batch) error {
	if h.applierOpts.Sync {
		return batch.WriteSync()
	}
	return batch.Write()
}

// advanceWatermarkNoopUnderDBMu advances ONLY this partition's persisted
// watermark to env.Watermark (writing 0 user keys!) when a post-split/post-merge
// committed log entry is deterministically fenced out of bounds.
// Caller MUST hold h.applyMu and h.dbMu.Lock().
func (h *PartitionHost) advanceWatermarkNoopUnderDBMu(env replication.CommandEnvelope) (replication.Watermark, error) {
	if h.db == nil || h.dbClosed {
		return replication.Watermark{}, ErrClosed
	}
	cur, hasCur, err := readRawWM(h.db, h.partitionID)
	if err != nil {
		return replication.Watermark{}, err
	}
	if hasCur {
		if env.Watermark.Epoch < cur.epoch {
			return replication.Watermark{}, fmt.Errorf("%w: partition %q epoch %d < applied epoch %d",
				ErrStaleEpoch, h.partitionID, env.Watermark.Epoch, cur.epoch)
		}
		if cur.epoch == env.Watermark.Epoch && env.Watermark.Index <= cur.index {
			return replication.Watermark{
				PartitionID: h.partitionID,
				Epoch:       cur.epoch,
				Term:        cur.term,
				Index:       cur.index,
			}, nil
		}
	}
	next := cur
	next.epoch = env.Watermark.Epoch
	next.term = env.Watermark.Term
	next.index = env.Watermark.Index

	batch := h.db.NewBatch()
	if batch == nil {
		return replication.Watermark{}, treedb.ErrClosed
	}
	defer func() { _ = batch.Close() }()
	if err := batch.Set(sysRangeWMKey(h.partitionID), encodeRawWM(next)); err != nil {
		return replication.Watermark{}, err
	}
	if err := h.commitBatchUnderDBMu(batch); err != nil {
		return replication.Watermark{}, err
	}
	return replication.Watermark{
		PartitionID: h.partitionID,
		Epoch:       next.epoch,
		Term:        next.term,
		Index:       next.index,
	}, nil
}

// ProposeWithRangeCheck performs a single-load, lock-free atomic check against
// {bounds, epoch, retired, pending, hint} before proposing through Propose.
// If the range splits or merges while the proposal is queued behind a barrier,
// the apply phase deterministically returns *RangeEpochMismatchError carrying
// the new {Left, Right} or {Merged} descriptors with zero mutated user keys.
func (h *PartitionHost) ProposeWithRangeCheck(
	ctx context.Context,
	expectedRangeEpoch uint64,
	key []byte,
	idempotencyKey string,
	payload []byte,
	applyFn replication.ApplyFunc,
) (AppendResult, error) {
	if h.rangeBoundsEnabled {
		st := h.loadRangeState()
		if st.retired {
			if st.hint != nil && st.hint.merged != nil {
				return AppendResult{}, h.buildRangeEpochMismatchErrorFromState(st, expectedRangeEpoch, key)
			}
			return AppendResult{}, ErrRangeRetired
		}
		if h.requireMetaPublishOnBarrier && st.pending != nil && (st.pending.split != nil || st.pending.merge != nil) {
			return AppendResult{}, ErrPendingBarrierUnpublished
		}
		if expectedRangeEpoch > 0 && st.epoch != expectedRangeEpoch {
			return AppendResult{}, h.buildRangeEpochMismatchErrorFromState(st, expectedRangeEpoch, key)
		}
		if len(key) > 0 && !st.bounds.ContainsKey(key) {
			return AppendResult{}, h.buildRangeEpochMismatchErrorFromState(st, expectedRangeEpoch, key)
		}
	}
	return h.Propose(ctx, idempotencyKey, payload, applyFn)
}

// ProposeSplitBarrier validates p against this host's current RangeBounds,
// commits SplitBarrier through this host's active Loglet, and atomically applies
// the O(1) zero-copy metadata cut (updating R_parent bounds + watermark and
// writing R_right's initial watermark Epoch=1, Index=0 in one treedb.Batch).
func (h *PartitionHost) ProposeSplitBarrier(ctx context.Context, p SplitBarrierPayload) (SplitApplyResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return SplitApplyResult{}, err
	}
	if !h.rangeBoundsEnabled {
		return SplitApplyResult{}, fmt.Errorf("%w: SplitBarrier requires RangeBounds-enabled PartitionHost", ErrInvalidConfig)
	}
	if p.ParentPartitionID == "" {
		p.ParentPartitionID = h.partitionID
	}
	if p.ParentPartitionID != h.partitionID {
		return SplitApplyResult{}, fmt.Errorf("%w: split barrier parent %q != host %q", ErrInvalidConfig, p.ParentPartitionID, h.partitionID)
	}
	if p.NewRangeID == 0 {
		p.NewRangeID = parseRangeIDFromPartitionID(p.NewPartitionID)
	}
	st := h.loadRangeState()
	if p.NextRangeEpoch == 0 {
		p.NextRangeEpoch = st.epoch + 1
	}

	if err := validateSplitKeyWithinBounds(st.bounds, p.SplitKey); err != nil {
		return SplitApplyResult{}, err
	}

	encoded, err := EncodeSplitBarrierPayload(p)
	if err != nil {
		return SplitApplyResult{}, err
	}

	idemKey := fmt.Sprintf("__split_barrier:%s:%d:%x", p.NewPartitionID, p.NextRangeEpoch, p.SplitKey)
	res, err := h.Propose(ctx, idemKey, encoded, nil)
	if err != nil {
		return SplitApplyResult{}, err
	}

	var out SplitApplyResult
	if len(res.Response) > 0 {
		if err := json.Unmarshal(res.Response, &out); err != nil {
			return SplitApplyResult{}, fmt.Errorf("virtuallog: decode split apply response: %w", err)
		}
	}
	out.Watermark = res.Watermark
	out.Duplicate = res.Duplicate
	return out, nil
}

// ProposeMergeBarrier commits MergeBarrier through R_left's active Loglet and
// atomically expands R_left's bounds to [left.StartKey, p.RightEndKey) at
// p.NextRangeEpoch while marking R_right retired in one treedb.Batch with zero
// user-key copies.
func (h *PartitionHost) ProposeMergeBarrier(ctx context.Context, p MergeBarrierPayload) (MergeApplyResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return MergeApplyResult{}, err
	}
	if !h.rangeBoundsEnabled {
		return MergeApplyResult{}, fmt.Errorf("%w: MergeBarrier requires RangeBounds-enabled PartitionHost", ErrInvalidConfig)
	}
	if p.LeftPartitionID == "" {
		p.LeftPartitionID = h.partitionID
	}
	if p.LeftPartitionID != h.partitionID {
		return MergeApplyResult{}, fmt.Errorf("%w: merge barrier left %q != host %q", ErrInvalidConfig, p.LeftPartitionID, h.partitionID)
	}
	if p.RightRangeID == 0 {
		p.RightRangeID = parseRangeIDFromPartitionID(p.RightPartitionID)
	}
	st := h.loadRangeState()
	if len(st.bounds.EndKey) == 0 || !bytes.Equal(st.bounds.EndKey, p.RightStartKey) {
		return MergeApplyResult{}, fmt.Errorf("%w: merge barrier right start %x != left end %x",
			ErrInvalidConfig, p.RightStartKey, st.bounds.EndKey)
	}
	if p.NextRangeEpoch <= st.epoch {
		return MergeApplyResult{}, fmt.Errorf("%w: merge barrier NextRangeEpoch %d <= current %d",
			ErrStaleEpoch, p.NextRangeEpoch, st.epoch)
	}

	encoded, err := EncodeMergeBarrierPayload(p)
	if err != nil {
		return MergeApplyResult{}, err
	}

	idemKey := fmt.Sprintf("__merge_barrier:%s:%d", p.RightPartitionID, p.NextRangeEpoch)
	res, err := h.Propose(ctx, idemKey, encoded, nil)
	if err != nil {
		return MergeApplyResult{}, err
	}

	var out MergeApplyResult
	if len(res.Response) > 0 {
		if err := json.Unmarshal(res.Response, &out); err != nil {
			return MergeApplyResult{}, fmt.Errorf("virtuallog: decode merge apply response: %w", err)
		}
	}
	out.Watermark = res.Watermark
	out.Duplicate = res.Duplicate
	return out, nil
}

// FreezeForMerge seals this right-hand range's active Loglet, drains every
// committed record up to the sealed watermark into SharedDB, verifies that the
// persisted DB watermark has reached the sealed watermark, and atomically
// persists Retired + FrozenForMerge metadata WITHOUT bumping RangeEpoch or
// advertising an uncommitted MergedInto descriptor.
//
// FreezeForMerge is idempotent if re-invoked during crash recovery.
func (h *PartitionHost) FreezeForMerge(ctx context.Context, leftPartitionID string, leftRangeID uint64) (replication.Watermark, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return replication.Watermark{}, err
	}
	if !h.rangeBoundsEnabled {
		return replication.Watermark{}, fmt.Errorf("%w: FreezeForMerge requires RangeBounds-enabled PartitionHost", ErrInvalidConfig)
	}
	if strings.TrimSpace(leftPartitionID) == "" {
		return replication.Watermark{}, fmt.Errorf("%w: FreezeForMerge requires non-empty leftPartitionID", ErrInvalidConfig)
	}

	// Lock hierarchy: appendMu -> applyMu -> opMu -> dbMu.
	h.appendMu.Lock()
	defer h.appendMu.Unlock()

	h.applyMu.Lock()
	defer h.applyMu.Unlock()

	h.opMu.Lock()
	if h.closed {
		h.opMu.Unlock()
		return replication.Watermark{}, ErrClosed
	}
	var activeLoglet Loglet
	if h.vlog != nil {
		activeLoglet = h.vlog.ActiveLoglet()
	}
	h.opMu.Unlock()

	var (
		sealedEpoch uint64
		sealedIdx   uint64
	)
	if activeLoglet != nil {
		sealedEpoch = activeLoglet.Epoch()
		idx, err := activeLoglet.Seal(ctx)
		if err != nil {
			if !errors.Is(err, ErrEpochSealed) {
				return replication.Watermark{}, fmt.Errorf("virtuallog: seal right range %q for merge: %w", h.partitionID, err)
			}
			// Already sealed on a prior attempt: fetch authoritative sealed watermark!
			wm, werr := activeLoglet.Watermark(ctx)
			if werr != nil {
				return replication.Watermark{}, fmt.Errorf("virtuallog: read sealed right range %q watermark: %w", h.partitionID, werr)
			}
			if wm.Epoch > 0 {
				sealedEpoch = wm.Epoch
			}
			idx = wm.Index
		}
		sealedIdx = idx
		if err := h.replayFromLogletUnderApplyMu(ctx, activeLoglet, sealedIdx); err != nil {
			return replication.Watermark{}, fmt.Errorf("virtuallog: drain sealed right range %q: %w", h.partitionID, err)
		}
	}

	h.dbMu.Lock()
	if h.dbClosed || h.db == nil {
		h.dbMu.Unlock()
		return replication.Watermark{}, ErrClosed
	}
	curWM, err := h.applier.AppliedWatermark(h.partitionID)
	if err != nil {
		h.dbMu.Unlock()
		return replication.Watermark{}, err
	}
	if sealedIdx > 0 && !wmReachesSealed(curWM, sealedEpoch, sealedIdx) {
		h.dbMu.Unlock()
		return replication.Watermark{}, fmt.Errorf("%w: right range %q applied watermark (%d,%d) behind sealed (%d,%d)",
			ErrRightRangeNotDrained, h.partitionID, curWM.Epoch, curWM.Index, sealedEpoch, sealedIdx)
	}
	// If the range had zero writes, preserve sealedEpoch/0 as the sealed watermark.
	if curWM.Epoch == 0 && sealedEpoch > 0 {
		curWM.PartitionID = h.partitionID
		curWM.Epoch = sealedEpoch
	}

	st := h.loadRangeState()
	frozen := FrozenMergeState{
		LeftPartitionID:  leftPartitionID,
		LeftRangeID:      leftRangeID,
		RightSealedEpoch: curWM.Epoch,
		RightSealedIndex: curWM.Index,
	}
	meta := LocalRangeMeta{
		PartitionID:    h.partitionID,
		Bounds:         st.bounds.Clone(),
		RangeEpoch:     st.epoch, // Keep current epoch; do NOT publish uncommitted N+1!
		Retired:        true,
		FrozenForMerge: &frozen,
	}
	metaRaw, err := json.Marshal(meta)
	if err != nil {
		h.dbMu.Unlock()
		return replication.Watermark{}, fmt.Errorf("virtuallog: encode frozen right meta: %w", err)
	}
	batch := h.db.NewBatch()
	if batch == nil {
		h.dbMu.Unlock()
		return replication.Watermark{}, treedb.ErrClosed
	}
	if err := batch.Set(sysRangeMetaKey(h.partitionID), metaRaw); err != nil {
		_ = batch.Close()
		h.dbMu.Unlock()
		return replication.Watermark{}, err
	}
	if err := h.commitBatchUnderDBMu(batch); err != nil {
		_ = batch.Close()
		h.dbMu.Unlock()
		return replication.Watermark{}, err
	}
	_ = batch.Close()
	h.dbMu.Unlock()

	h.opMu.Lock()
	h.updateRangeStateLocked(func(next *rangeBarrierState) {
		next.retired = true
		fmCopy := frozen
		next.frozenMerge = &fmCopy
		// Do NOT set hint.merged before MergeBarrier commits on R_left!
		next.hint = nil
	})
	h.abortReadyAppliesLocked(ErrRangeRetired)
	h.opMu.Unlock()

	return curWM, nil
}

// MarkSplitPublished clears the persisted PendingSplit flag after _meta
// Directory confirms CommitSplitDescriptors, allowing RangeEpoch+1 writes when
// RequireMetaPublishOnBarrier is enabled.
func (h *PartitionHost) MarkSplitPublished(ctx context.Context, rangeEpoch uint64) error {
	return h.clearPendingBarrier(ctx, true, rangeEpoch)
}

// MarkMergePublished clears the persisted PendingMerge flag after _meta
// Directory confirms CommitMergeDescriptors.
func (h *PartitionHost) MarkMergePublished(ctx context.Context, rangeEpoch uint64) error {
	return h.clearPendingBarrier(ctx, false, rangeEpoch)
}

func (h *PartitionHost) clearPendingBarrier(ctx context.Context, isSplit bool, rangeEpoch uint64) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	h.applyMu.Lock()
	defer h.applyMu.Unlock()

	h.dbMu.Lock()
	if h.dbClosed || h.db == nil {
		h.dbMu.Unlock()
		return ErrClosed
	}
	meta, found, err := ReadLocalRangeMeta(h.db, h.partitionID)
	if err != nil {
		h.dbMu.Unlock()
		return err
	}
	if !found {
		h.dbMu.Unlock()
		h.opMu.Lock()
		h.updateRangeStateLocked(func(next *rangeBarrierState) { next.pending = nil })
		h.opMu.Unlock()
		return nil
	}
	changed := false
	if isSplit && meta.PendingSplit != nil && (rangeEpoch == 0 || meta.PendingSplit.NextRangeEpoch <= rangeEpoch) {
		meta.PendingSplit = nil
		changed = true
	}
	if !isSplit && meta.PendingMerge != nil && (rangeEpoch == 0 || meta.PendingMerge.NextRangeEpoch <= rangeEpoch) {
		meta.PendingMerge = nil
		changed = true
	}
	if changed {
		raw, err := json.Marshal(meta)
		if err != nil {
			h.dbMu.Unlock()
			return err
		}
		batch := h.db.NewBatch()
		if batch == nil {
			h.dbMu.Unlock()
			return treedb.ErrClosed
		}
		if err := batch.Set(sysRangeMetaKey(h.partitionID), raw); err != nil {
			_ = batch.Close()
			h.dbMu.Unlock()
			return err
		}
		if err := h.commitBatchUnderDBMu(batch); err != nil {
			_ = batch.Close()
			h.dbMu.Unlock()
			return err
		}
		_ = batch.Close()
	}
	h.dbMu.Unlock()

	h.opMu.Lock()
	h.updateRangeStateLocked(func(next *rangeBarrierState) {
		if meta.PendingSplit == nil && meta.PendingMerge == nil {
			next.pending = nil
		} else {
			next.pending = &pendingBarrierState{
				split: cloneSplitPayload(meta.PendingSplit),
				merge: cloneMergePayload(meta.PendingMerge),
			}
		}
	})
	h.opMu.Unlock()
	return nil
}

func validateSplitKeyWithinBounds(bounds replication.RangeBounds, splitKey []byte) error {
	if len(splitKey) == 0 || splitKey[0] == 0x00 {
		return fmt.Errorf("%w: split key must be non-empty and not start with NUL", ErrInvalidConfig)
	}
	if bytes.Compare(splitKey, bounds.StartKey) <= 0 {
		return fmt.Errorf("%w: split key %x must be strictly greater than StartKey %x",
			ErrInvalidConfig, splitKey, bounds.StartKey)
	}
	if len(bounds.EndKey) > 0 && bytes.Compare(splitKey, bounds.EndKey) >= 0 {
		return fmt.Errorf("%w: split key %x must be strictly less than EndKey %x",
			ErrInvalidConfig, splitKey, bounds.EndKey)
	}
	return nil
}

// applyBarrierEnvelopeUnderApplyMu executes SplitBarrier or MergeBarrier
// atomically under h.applyMu (with h.opMu unlocked), writing ONLY O(1)
// "\x00sys/range/..." metadata keys in one treedb.Batch with zero user-key copies.
func (h *PartitionHost) applyBarrierEnvelopeUnderApplyMu(
	ctx context.Context,
	env replication.CommandEnvelope,
) (replication.ApplyResult, error) {
	if !h.rangeBoundsEnabled {
		return replication.ApplyResult{}, fmt.Errorf("%w: barrier envelope requires RangeBounds-enabled PartitionHost", ErrInvalidConfig)
	}
	if p, ok, err := DecodeSplitBarrierPayload(env.Payload); ok {
		if err != nil {
			return replication.ApplyResult{}, err
		}
		return h.applySplitBarrierUnderApplyMu(ctx, env, p)
	}
	if p, ok, err := DecodeMergeBarrierPayload(env.Payload); ok {
		if err != nil {
			return replication.ApplyResult{}, err
		}
		return h.applyMergeBarrierUnderApplyMu(ctx, env, p)
	}
	return replication.ApplyResult{}, fmt.Errorf("%w: unknown barrier payload", replication.ErrCorruptEnvelope)
}

func (h *PartitionHost) applySplitBarrierUnderApplyMu(
	_ context.Context,
	env replication.CommandEnvelope,
	p SplitBarrierPayload,
) (replication.ApplyResult, error) {
	applyStart := time.Now()

	h.dbMu.Lock()
	if h.dbClosed || h.db == nil {
		h.dbMu.Unlock()
		return replication.ApplyResult{}, ErrClosed
	}

	curWM, hasCurWM, err := readRawWM(h.db, h.partitionID)
	if err != nil {
		h.dbMu.Unlock()
		return replication.ApplyResult{}, err
	}
	st := h.loadRangeState()
	curBounds := st.bounds.Clone()
	curEpoch := st.epoch

	// Idempotent duplicate replay vs stale racing split check.
	if (hasCurWM && curWM.epoch == env.Watermark.Epoch && env.Watermark.Index <= curWM.index) ||
		curEpoch >= p.NextRangeEpoch {
		existingMeta, hasMeta, _ := ReadLocalRangeMeta(h.db, h.partitionID)
		sameSplit := hasMeta && existingMeta.LastSplit != nil &&
			existingMeta.LastSplit.NewPartitionID == p.NewPartitionID &&
			existingMeta.LastSplit.NextRangeEpoch == p.NextRangeEpoch &&
			bytes.Equal(existingMeta.LastSplit.SplitKey, p.SplitKey)
		if curEpoch >= p.NextRangeEpoch && !sameSplit && !(hasCurWM && curWM.epoch == env.Watermark.Epoch && env.Watermark.Index <= curWM.index) {
			wm, werr := h.advanceWatermarkNoopUnderDBMu(env)
			h.dbMu.Unlock()
			if werr != nil {
				return replication.ApplyResult{}, werr
			}
			return replication.ApplyResult{Applied: false, Watermark: wm}, h.buildRangeEpochMismatchErrorFromState(st, p.NextRangeEpoch-1, p.SplitKey)
		}
		leftDesc := RangeBoundsDescriptor{
			PartitionID: h.partitionID,
			RangeID:     parseRangeIDFromPartitionID(h.partitionID),
			Bounds:      curBounds,
			RangeEpoch:  curEpoch,
		}
		rightBounds := replication.RangeBounds{
			StartKey: append([]byte(nil), p.SplitKey...),
			EndKey:   append([]byte(nil), curBounds.EndKey...),
		}
		if rm, ok, _ := ReadLocalRangeMeta(h.db, p.NewPartitionID); ok {
			rightBounds = rm.Bounds.Clone()
		}
		rightDesc := RangeBoundsDescriptor{
			PartitionID: p.NewPartitionID,
			RangeID:     p.NewRangeID,
			Bounds:      rightBounds,
			RangeEpoch:  max(curEpoch, p.NextRangeEpoch),
		}
		wm := env.Watermark
		if hasCurWM && curWM.epoch == env.Watermark.Epoch && env.Watermark.Index <= curWM.index {
			wm = replication.Watermark{
				PartitionID: h.partitionID,
				Epoch:       curWM.epoch,
				Term:        curWM.term,
				Index:       curWM.index,
			}
		} else {
			if _, werr := h.advanceWatermarkNoopUnderDBMu(env); werr != nil {
				h.dbMu.Unlock()
				return replication.ApplyResult{}, werr
			}
		}
		h.dbMu.Unlock()
		resp, _ := json.Marshal(SplitApplyResult{
			Watermark:     wm,
			Left:          leftDesc,
			Right:         rightDesc,
			ApplyDuration: time.Since(applyStart),
			Duplicate:     true,
		})
		return replication.ApplyResult{
			Applied:   false,
			Duplicate: true,
			Watermark: wm,
			Response:  resp,
		}, nil
	}

	if err := validateSplitKeyWithinBounds(curBounds, p.SplitKey); err != nil {
		h.dbMu.Unlock()
		return replication.ApplyResult{}, err
	}

	leftBounds := replication.RangeBounds{
		StartKey: append([]byte(nil), curBounds.StartKey...),
		EndKey:   append([]byte(nil), p.SplitKey...),
	}
	rightBounds := replication.RangeBounds{
		StartKey: append([]byte(nil), p.SplitKey...),
		EndKey:   append([]byte(nil), curBounds.EndKey...),
	}

	parentWM := curWM
	parentWM.epoch = env.Watermark.Epoch
	parentWM.term = env.Watermark.Term
	parentWM.index = env.Watermark.Index

	splitCopy := cloneSplitPayload(&p)
	leftMeta := LocalRangeMeta{
		PartitionID:  h.partitionID,
		Bounds:       leftBounds.Clone(),
		RangeEpoch:   p.NextRangeEpoch,
		PendingSplit: splitCopy,
		LastSplit:    splitCopy,
	}
	leftMetaRaw, err := json.Marshal(leftMeta)
	if err != nil {
		h.dbMu.Unlock()
		return replication.ApplyResult{}, err
	}

	// Preserve R_right's existing watermark/meta on crash replay if R_right
	// already started serving writes.
	_, rightHasWM, err := readRawWM(h.db, p.NewPartitionID)
	if err != nil {
		h.dbMu.Unlock()
		return replication.ApplyResult{}, err
	}
	existingRightMeta, rightHasMeta, err := ReadLocalRangeMeta(h.db, p.NewPartitionID)
	if err != nil {
		h.dbMu.Unlock()
		return replication.ApplyResult{}, err
	}

	var rightMetaRaw []byte
	if !rightHasMeta || existingRightMeta.RangeEpoch < p.NextRangeEpoch {
		rightMeta := LocalRangeMeta{
			PartitionID: p.NewPartitionID,
			Bounds:      rightBounds.Clone(),
			RangeEpoch:  p.NextRangeEpoch,
		}
		rightMetaRaw, err = json.Marshal(rightMeta)
		if err != nil {
			h.dbMu.Unlock()
			return replication.ApplyResult{}, err
		}
	}

	// Single atomic treedb.Batch: 0 user keys copied, O(1) metadata cut!
	batch := h.db.NewBatch()
	if batch == nil {
		h.dbMu.Unlock()
		return replication.ApplyResult{}, treedb.ErrClosed
	}
	if err := batch.Set(sysRangeWMKey(h.partitionID), encodeRawWM(parentWM)); err != nil {
		_ = batch.Close()
		h.dbMu.Unlock()
		return replication.ApplyResult{}, err
	}
	if err := batch.Set(sysRangeMetaKey(h.partitionID), leftMetaRaw); err != nil {
		_ = batch.Close()
		h.dbMu.Unlock()
		return replication.ApplyResult{}, err
	}
	if !rightHasWM {
		initRightWM := rawWMMeta{epoch: 1, term: 0, index: 0}
		if err := batch.Set(sysRangeWMKey(p.NewPartitionID), encodeRawWM(initRightWM)); err != nil {
			_ = batch.Close()
			h.dbMu.Unlock()
			return replication.ApplyResult{}, err
		}
	}
	if len(rightMetaRaw) > 0 {
		if err := batch.Set(sysRangeMetaKey(p.NewPartitionID), rightMetaRaw); err != nil {
			_ = batch.Close()
			h.dbMu.Unlock()
			return replication.ApplyResult{}, err
		}
	}
	if err := h.commitBatchUnderDBMu(batch); err != nil {
		_ = batch.Close()
		h.dbMu.Unlock()
		return replication.ApplyResult{}, err
	}
	_ = batch.Close()

	// Rebuild R_parent's StateApplier in-place with narrowed bounds [StartKey, SplitKey).
	newApplierOpts := h.applierOpts
	lbPtr := leftBounds.Clone()
	newApplierOpts.Bounds = &lbPtr
	newApplier, err := replication.NewStateApplier(h.db, newApplierOpts)
	if err != nil {
		h.dbMu.Unlock()
		return replication.ApplyResult{}, fmt.Errorf("virtuallog: rebuild state applier after split: %w", err)
	}
	h.applier = newApplier
	h.applierOpts = newApplierOpts
	h.rangeBounds = leftBounds.Clone()
	h.dbMu.Unlock()

	leftDesc := RangeBoundsDescriptor{
		PartitionID: h.partitionID,
		RangeID:     parseRangeIDFromPartitionID(h.partitionID),
		Bounds:      leftBounds.Clone(),
		RangeEpoch:  p.NextRangeEpoch,
	}
	rightDesc := RangeBoundsDescriptor{
		PartitionID: p.NewPartitionID,
		RangeID:     p.NewRangeID,
		Bounds:      rightBounds.Clone(),
		RangeEpoch:  p.NextRangeEpoch,
	}

	// Single atomic publication of {bounds, epoch, hint, pending} — never torn!
	h.opMu.Lock()
	rdCopy := rightDesc.clone()
	h.updateRangeStateLocked(func(next *rangeBarrierState) {
		next.bounds = leftBounds.Clone()
		next.epoch = p.NextRangeEpoch
		next.hint = &rangeTransitionHint{
			left:  leftDesc.clone(),
			right: &rdCopy,
		}
		next.pending = &pendingBarrierState{split: splitCopy}
	})
	hook := h.onSplitApplied
	h.opMu.Unlock()

	applyDur := time.Since(applyStart)

	if hook != nil {
		hook(leftDesc.clone(), rightDesc.clone())
	}

	resp, err := json.Marshal(SplitApplyResult{
		Watermark:     env.Watermark,
		Left:          leftDesc,
		Right:         rightDesc,
		ApplyDuration: applyDur,
		Duplicate:     false,
	})
	if err != nil {
		return replication.ApplyResult{}, err
	}
	return replication.ApplyResult{
		Applied:   true,
		Duplicate: false,
		Watermark: env.Watermark,
		Response:  resp,
	}, nil
}

func (h *PartitionHost) applyMergeBarrierUnderApplyMu(
	_ context.Context,
	env replication.CommandEnvelope,
	p MergeBarrierPayload,
) (replication.ApplyResult, error) {
	applyStart := time.Now()

	h.dbMu.Lock()
	if h.dbClosed || h.db == nil {
		h.dbMu.Unlock()
		return replication.ApplyResult{}, ErrClosed
	}

	curWM, hasCurWM, err := readRawWM(h.db, h.partitionID)
	if err != nil {
		h.dbMu.Unlock()
		return replication.ApplyResult{}, err
	}
	st := h.loadRangeState()
	curBounds := st.bounds.Clone()
	curEpoch := st.epoch

	// Crash-idempotent replay guard (distinguishing genuine replay vs stale racing merge).
	if (hasCurWM && curWM.epoch == env.Watermark.Epoch && env.Watermark.Index <= curWM.index) ||
		curEpoch >= p.NextRangeEpoch {
		existingMeta, hasMeta, _ := ReadLocalRangeMeta(h.db, h.partitionID)
		sameMerge := hasMeta && existingMeta.LastMerge != nil &&
			existingMeta.LastMerge.RightPartitionID == p.RightPartitionID &&
			existingMeta.LastMerge.NextRangeEpoch == p.NextRangeEpoch
		if curEpoch >= p.NextRangeEpoch && !sameMerge && !(hasCurWM && curWM.epoch == env.Watermark.Epoch && env.Watermark.Index <= curWM.index) {
			wm, werr := h.advanceWatermarkNoopUnderDBMu(env)
			h.dbMu.Unlock()
			if werr != nil {
				return replication.ApplyResult{}, werr
			}
			return replication.ApplyResult{Applied: false, Watermark: wm}, h.buildRangeEpochMismatchErrorFromState(st, p.NextRangeEpoch-1, p.RightStartKey)
		}
		mergedDesc := RangeBoundsDescriptor{
			PartitionID: h.partitionID,
			RangeID:     parseRangeIDFromPartitionID(h.partitionID),
			Bounds:      curBounds,
			RangeEpoch:  curEpoch,
		}
		wm := env.Watermark
		if hasCurWM && curWM.epoch == env.Watermark.Epoch && env.Watermark.Index <= curWM.index {
			wm = replication.Watermark{
				PartitionID: h.partitionID,
				Epoch:       curWM.epoch,
				Term:        curWM.term,
				Index:       curWM.index,
			}
		} else {
			if _, werr := h.advanceWatermarkNoopUnderDBMu(env); werr != nil {
				h.dbMu.Unlock()
				return replication.ApplyResult{}, werr
			}
		}
		h.dbMu.Unlock()
		resp, _ := json.Marshal(MergeApplyResult{
			Watermark:     wm,
			Merged:        mergedDesc,
			RetiredRight:  p.RightPartitionID,
			ApplyDuration: time.Since(applyStart),
			Duplicate:     true,
		})
		return replication.ApplyResult{
			Applied:   false,
			Duplicate: true,
			Watermark: wm,
			Response:  resp,
		}, nil
	}

	if len(curBounds.EndKey) == 0 || !bytes.Equal(curBounds.EndKey, p.RightStartKey) {
		h.dbMu.Unlock()
		return replication.ApplyResult{}, fmt.Errorf("%w: merge barrier right start %x != left end %x",
			ErrInvalidConfig, p.RightStartKey, curBounds.EndKey)
	}

	// Follower / replica drain safety fence: refuse to expand R_left over [B, C)
	// until R_right on this SharedDB has applied at least (RightSealedEpoch,
	// RightSealedIndex), preventing lagging R_right replays from overwriting
	// newer post-merge R_left writes!
	if p.RightSealedIndex > 0 || p.RightSealedEpoch > 0 {
		rightWM, hasRightWM, rerr := readRawWM(h.db, p.RightPartitionID)
		if rerr != nil {
			h.dbMu.Unlock()
			return replication.ApplyResult{}, rerr
		}
		if !rawWMAtLeast(rightWM, hasRightWM, p.RightSealedEpoch, p.RightSealedIndex) {
			h.dbMu.Unlock()
			return replication.ApplyResult{}, fmt.Errorf("%w: right %q local watermark (%d,%d) < sealed (%d,%d)",
				ErrRightRangeNotDrained, p.RightPartitionID, rightWM.epoch, rightWM.index, p.RightSealedEpoch, p.RightSealedIndex)
		}
	}

	mergedBounds := replication.RangeBounds{
		StartKey: append([]byte(nil), curBounds.StartKey...),
		EndKey:   append([]byte(nil), p.RightEndKey...),
	}
	if err := mergedBounds.Validate(); err != nil {
		h.dbMu.Unlock()
		return replication.ApplyResult{}, fmt.Errorf("%w: merged bounds invalid: %v", ErrInvalidConfig, err)
	}

	leftWM := curWM
	leftWM.epoch = env.Watermark.Epoch
	leftWM.term = env.Watermark.Term
	leftWM.index = env.Watermark.Index

	mergeCopy := cloneMergePayload(&p)
	leftMeta := LocalRangeMeta{
		PartitionID:  h.partitionID,
		Bounds:       mergedBounds.Clone(),
		RangeEpoch:   p.NextRangeEpoch,
		PendingMerge: mergeCopy,
		LastMerge:    mergeCopy,
	}
	leftMetaRaw, err := json.Marshal(leftMeta)
	if err != nil {
		h.dbMu.Unlock()
		return replication.ApplyResult{}, err
	}

	mergedDesc := RangeBoundsDescriptor{
		PartitionID: h.partitionID,
		RangeID:     parseRangeIDFromPartitionID(h.partitionID),
		Bounds:      mergedBounds.Clone(),
		RangeEpoch:  p.NextRangeEpoch,
	}
	mergedPtr := mergedDesc.clone()
	rightMeta := LocalRangeMeta{
		PartitionID: p.RightPartitionID,
		Bounds: replication.RangeBounds{
			StartKey: append([]byte(nil), p.RightStartKey...),
			EndKey:   append([]byte(nil), p.RightEndKey...),
		},
		RangeEpoch: p.NextRangeEpoch,
		Retired:    true,
		MergedInto: &mergedPtr,
	}
	rightMetaRaw, err := json.Marshal(rightMeta)
	if err != nil {
		h.dbMu.Unlock()
		return replication.ApplyResult{}, err
	}

	// Single atomic treedb.Batch: expand R_left + retire R_right, 0 user keys copied!
	batch := h.db.NewBatch()
	if batch == nil {
		h.dbMu.Unlock()
		return replication.ApplyResult{}, treedb.ErrClosed
	}
	if err := batch.Set(sysRangeWMKey(h.partitionID), encodeRawWM(leftWM)); err != nil {
		_ = batch.Close()
		h.dbMu.Unlock()
		return replication.ApplyResult{}, err
	}
	if err := batch.Set(sysRangeMetaKey(h.partitionID), leftMetaRaw); err != nil {
		_ = batch.Close()
		h.dbMu.Unlock()
		return replication.ApplyResult{}, err
	}
	if err := batch.Set(sysRangeMetaKey(p.RightPartitionID), rightMetaRaw); err != nil {
		_ = batch.Close()
		h.dbMu.Unlock()
		return replication.ApplyResult{}, err
	}
	if err := h.commitBatchUnderDBMu(batch); err != nil {
		_ = batch.Close()
		h.dbMu.Unlock()
		return replication.ApplyResult{}, err
	}
	_ = batch.Close()

	newApplierOpts := h.applierOpts
	mbPtr := mergedBounds.Clone()
	newApplierOpts.Bounds = &mbPtr
	newApplier, err := replication.NewStateApplier(h.db, newApplierOpts)
	if err != nil {
		h.dbMu.Unlock()
		return replication.ApplyResult{}, fmt.Errorf("virtuallog: rebuild state applier after merge: %w", err)
	}
	h.applier = newApplier
	h.applierOpts = newApplierOpts
	h.rangeBounds = mergedBounds.Clone()
	h.dbMu.Unlock()

	h.opMu.Lock()
	h.updateRangeStateLocked(func(next *rangeBarrierState) {
		next.bounds = mergedBounds.Clone()
		next.epoch = p.NextRangeEpoch
		next.hint = &rangeTransitionHint{
			left:   mergedDesc.clone(),
			merged: &mergedPtr,
		}
		next.pending = &pendingBarrierState{merge: mergeCopy}
	})
	hook := h.onMergeApplied
	h.opMu.Unlock()

	applyDur := time.Since(applyStart)
	if hook != nil {
		hook(mergedDesc.clone(), p.RightPartitionID)
	}

	resp, err := json.Marshal(MergeApplyResult{
		Watermark:     env.Watermark,
		Merged:        mergedDesc,
		RetiredRight:  p.RightPartitionID,
		ApplyDuration: applyDur,
		Duplicate:     false,
	})
	if err != nil {
		return replication.ApplyResult{}, err
	}
	return replication.ApplyResult{
		Applied:   true,
		Duplicate: false,
		Watermark: env.Watermark,
		Response:  resp,
	}, nil
}

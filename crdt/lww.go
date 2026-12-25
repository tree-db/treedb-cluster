package crdt

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"unsafe"

	"github.com/tree-db/treedb-distributed/hlc"
)

const (
	codecVersion1       byte = 1
	codecMagicWholeRow  byte = 0x01
	codecMagicFieldLWW  byte = 0x02
	codecMagicPNCounter byte = 0x03
	codecMagicORSet     byte = 0x04
)

var (
	// ErrInvalidEncoding indicates a malformed, truncated, or mismatched CRDT binary payload.
	ErrInvalidEncoding = errors.New("crdt: invalid binary encoding")
	// ErrInvalidJSON indicates a payload is not a valid JSON object or field value.
	ErrInvalidJSON = errors.New("crdt: invalid JSON object")
)

// OriginStamp is a total-order causal version identifier combining an HLC
// timestamp with deterministic (RegionID, NodeID) tie-breakers.
// The zero OriginStamp{} is the unique minimum (bottom) element strictly less
// than every non-zero OriginStamp, including stamps with negative WallTime.
type OriginStamp struct {
	Timestamp hlc.Timestamp
	RegionID  string
	NodeID    uint64
}

// IsZero reports whether s is the zero OriginStamp (the lattice bottom element).
func (s OriginStamp) IsZero() bool { return s == (OriginStamp{}) }

// Equal reports whether s and other are identical across all components.
func (s OriginStamp) Equal(other OriginStamp) bool { return s == other }

// Compare returns -1, 0, or +1 under the strict total order where zero
// OriginStamp{} is the unique minimum element and all non-zero stamps are
// ordered by (Timestamp.WallTime, Timestamp.Logical, RegionID, NodeID).
func (s OriginStamp) Compare(other OriginStamp) int {
	return compareStampPtr(&s, &other)
}

func compareStampPtr(s, other *OriginStamp) int {
	sw, ow := s.Timestamp.WallTime, other.Timestamp.WallTime
	if sw > 0 && ow > 0 && sw != ow {
		if sw < ow {
			return -1
		}
		return 1
	}
	return compareOriginStampSlow(s, other)
}

func compareOriginStampSlow(s, other *OriginStamp) int {
	sZero, oZero := s.IsZero(), other.IsZero()
	if sZero || oZero {
		if sZero && oZero {
			return 0
		}
		if sZero {
			return -1
		}
		return 1
	}
	switch {
	case s.Timestamp.WallTime < other.Timestamp.WallTime:
		return -1
	case s.Timestamp.WallTime > other.Timestamp.WallTime:
		return 1
	case s.Timestamp.Logical < other.Timestamp.Logical:
		return -1
	case s.Timestamp.Logical > other.Timestamp.Logical:
		return 1
	case s.RegionID < other.RegionID:
		return -1
	case s.RegionID > other.RegionID:
		return 1
	case s.NodeID < other.NodeID:
		return -1
	case s.NodeID > other.NodeID:
		return 1
	default:
		return 0
	}
}

func maxStamp(a, b OriginStamp) OriginStamp {
	if a.Compare(b) >= 0 {
		return a
	}
	return b
}

func supersededByRowDelete(stamp, rowDel OriginStamp) bool {
	return !rowDel.IsZero() && stamp.Compare(rowDel) <= 0
}

// WholeRowLWW is a whole-row HLC Last-Write-Wins register with tombstone preservation.
type WholeRowLWW struct {
	Stamp   OriginStamp
	Deleted bool
	Payload []byte
}

// Clone returns a deep copy of w in canonical form.
func (w WholeRowLWW) Clone() WholeRowLWW {
	if w.Deleted {
		return WholeRowLWW{Stamp: w.Stamp, Deleted: true}
	}
	return WholeRowLWW{Stamp: w.Stamp, Payload: cloneBytes(w.Payload)}
}

// MergeWholeRow computes the bit-deterministic join-semilattice merge of two
// WholeRowLWW registers (highest OriginStamp wins; ties break by Deleted > live, then Payload).
func MergeWholeRow(a, b WholeRowLWW) WholeRowLWW {
	c := a.Stamp.Compare(b.Stamp)
	if c == 0 {
		if a.Deleted != b.Deleted {
			if a.Deleted {
				return a.Clone()
			}
			return b.Clone()
		}
		if !a.Deleted {
			c = bytes.Compare(a.Payload, b.Payload)
		}
	}
	if c >= 0 {
		return a.Clone()
	}
	return b.Clone()
}

// CompactWholeRow purges a tombstone strictly older than safeGlobalHLC.
func CompactWholeRow(row WholeRowLWW, safeGlobalHLC hlc.Timestamp) (WholeRowLWW, bool) {
	if row.Deleted && row.Stamp.Timestamp.Less(safeGlobalHLC) {
		return WholeRowLWW{}, true
	}
	return row.Clone(), false
}

// EncodeWholeRow returns the canonical deterministic binary encoding of row.
func EncodeWholeRow(row WholeRowLWW) []byte {
	dst := appendOriginStamp(append(make([]byte, 0, 32+len(row.Stamp.RegionID)+len(row.Payload)), codecMagicWholeRow, codecVersion1), row.Stamp)
	if row.Deleted {
		return append(dst, 1)
	}
	return appendBytes(append(dst, 0), row.Payload)
}

// DecodeWholeRow decodes a WholeRowLWW encoded by EncodeWholeRow.
func DecodeWholeRow(raw []byte) (WholeRowLWW, error) {
	r := newBinReader(raw, codecMagicWholeRow)
	stamp, flag := r.stamp(), r.byte()
	var payload []byte
	if flag == 0 {
		payload = cloneBytes(r.bytesSlice())
	} else if flag != 1 {
		r.fail("invalid deleted flag")
	}
	if err := r.done(); err != nil {
		return WholeRowLWW{}, err
	}
	return WholeRowLWW{Stamp: stamp, Deleted: flag == 1, Payload: payload}, nil
}

type fieldScratchBank struct {
	fields []FieldEntry
	valBuf []byte
}

type orSetScratchBank struct {
	entries []ORSetEntry
	tags    []OriginStamp
	removed []ORSetTombstone
	elemBuf []byte
}

// MergeScratch holds double-buffered, caller-owned ping-pong scratch banks
// enabling lock-free, zero-allocation hot-path merges across FieldLWWEnvelope,
// PNCounter, and ORSet, including accumulator folds such as acc = s.Merge*(acc, delta).
//
// Returned values borrow memory from one of two internal scratch banks and remain
// valid for the next merge on the same MergeScratch instance (the second subsequent
// merge of the same CRDT type reuses that bank). Call Clone() or Encode*() before
// retaining a merged result beyond that two-bank window.
type MergeScratch struct {
	fieldBank [2]fieldScratchBank
	fieldIdx  uint8
	slotBank  [2][]PNCounterSlot
	slotIdx   uint8
	orBank    [2]orSetScratchBank
	orIdx     uint8
}

func sliceCapBounds[T any](bank []T) (start, end uintptr, ok bool) {
	if cap(bank) == 0 {
		return 0, 0, false
	}
	full := bank[:cap(bank)]
	return uintptr(unsafe.Pointer(&full[0])), uintptr(unsafe.Pointer(&full[len(full)-1])), true
}

func sliceOverlapsRange[T any](a []T, bStart, bEnd uintptr) bool {
	if len(a) == 0 {
		return false
	}
	aStart := uintptr(unsafe.Pointer(&a[0]))
	aEnd := uintptr(unsafe.Pointer(&a[len(a)-1]))
	return aStart <= bEnd && bStart <= aEnd
}

func slicesOverlap[T any](a, bank []T) bool {
	if bStart, bEnd, ok := sliceCapBounds(bank); ok {
		return sliceOverlapsRange(a, bStart, bEnd)
	}
	return false
}

func allocBuf[T any](buf []T, n int) []T {
	if cap(buf) < n {
		return make([]T, 0, n)
	}
	return buf[:0]
}

func nilIfEmpty[T any](s []T) []T {
	if len(s) == 0 {
		return nil
	}
	return s
}

func cloneBytes(b []byte) []byte {
	if len(b) == 0 {
		return nil
	}
	out := make([]byte, len(b))
	copy(out, b)
	return out
}

func appendOriginStamp(dst []byte, s OriginStamp) []byte {
	return binary.BigEndian.AppendUint64(appendString(s.Timestamp.AppendBytes(dst), s.RegionID), s.NodeID)
}

func appendString(dst []byte, s string) []byte {
	return append(binary.AppendUvarint(dst, uint64(len(s))), s...)
}
func appendBytes(dst []byte, b []byte) []byte {
	return append(binary.AppendUvarint(dst, uint64(len(b))), b...)
}

type binReader struct {
	src []byte
	err error
}

func newBinReader(raw []byte, wantMagic byte) binReader {
	if len(raw) < 2 || raw[0] != wantMagic || raw[1] != codecVersion1 {
		return binReader{err: fmt.Errorf("%w: bad header", ErrInvalidEncoding)}
	}
	return binReader{src: raw[2:]}
}

func (r *binReader) fail(msg string) {
	if r.err == nil {
		r.err = fmt.Errorf("%w: %s", ErrInvalidEncoding, msg)
	}
}

func (r *binReader) take(n int) []byte {
	if r.err != nil || len(r.src) < n {
		r.fail("unexpected EOF")
		return nil
	}
	b := r.src[:n]
	r.src = r.src[n:]
	return b
}

func (r *binReader) byte() byte {
	if b := r.take(1); b != nil {
		return b[0]
	}
	return 0
}

func (r *binReader) uvarint() uint64 {
	if r.err != nil {
		return 0
	}
	v, n := binary.Uvarint(r.src)
	if n <= 0 {
		r.fail("invalid varint")
		return 0
	}
	r.src = r.src[n:]
	return v
}

func (r *binReader) count() int {
	if v := r.uvarint(); r.err == nil && v <= uint64(len(r.src)) {
		return int(v)
	}
	r.fail("count exceeds payload")
	return 0
}

func (r *binReader) uint64() uint64 {
	if b := r.take(8); b != nil {
		return binary.BigEndian.Uint64(b)
	}
	return 0
}

func (r *binReader) bytesSlice() []byte { return r.take(r.count()) }
func (r *binReader) str() string        { return string(r.bytesSlice()) }

func (r *binReader) hlcTS() hlc.Timestamp {
	rawTS := r.take(hlc.EncodedBytesLen)
	if r.err != nil {
		return hlc.Timestamp{}
	}
	ts, err := hlc.DecodeBytes(rawTS)
	if err != nil {
		r.fail(err.Error())
		return hlc.Timestamp{}
	}
	return ts
}

func (r *binReader) stamp() OriginStamp {
	ts := r.hlcTS()
	if r.err != nil {
		return OriginStamp{}
	}
	return OriginStamp{Timestamp: ts, RegionID: r.str(), NodeID: r.uint64()}
}

func (r *binReader) done() error {
	if r.err == nil && len(r.src) != 0 {
		r.fail("trailing bytes")
	}
	return r.err
}

package crdt

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"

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
type OriginStamp struct {
	Timestamp hlc.Timestamp
	RegionID  string
	NodeID    uint64
}

// IsZero reports whether s is the zero OriginStamp.
func (s OriginStamp) IsZero() bool { return s == (OriginStamp{}) }

// Equal reports whether s and other are identical across all components.
func (s OriginStamp) Equal(other OriginStamp) bool { return s == other }

// Compare returns -1, 0, or +1 under the strict total order
// (Timestamp.WallTime, Timestamp.Logical, RegionID, NodeID).
func (s OriginStamp) Compare(other OriginStamp) int {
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

func maxOptionalStamp(a, b OriginStamp) OriginStamp {
	if a.IsZero() {
		return b
	}
	if b.IsZero() || a.Compare(b) >= 0 {
		return a
	}
	return b
}

func supersededByRowDelete(stamp, rowDel OriginStamp) bool {
	return !rowDel.IsZero() && (stamp.IsZero() || stamp.Compare(rowDel) <= 0)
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

// MergeScratch holds reusable, caller-owned scratch buffers enabling lock-free,
// zero-allocation hot-path merges across FieldLWWEnvelope, PNCounter, and ORSet.
type MergeScratch struct {
	fields    []FieldEntry
	valBuf    []byte
	slots     []PNCounterSlot
	orEntries []ORSetEntry
	orTags    []OriginStamp
	orRemoved []OriginStamp
	orElemBuf []byte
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

func (r *binReader) stamp() OriginStamp {
	rawTS := r.take(hlc.EncodedBytesLen)
	if r.err != nil {
		return OriginStamp{}
	}
	ts, err := hlc.DecodeBytes(rawTS)
	if err != nil {
		r.fail(err.Error())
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

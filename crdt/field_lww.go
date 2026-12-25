package crdt

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/tree-db/treedb-distributed/hlc"
)

// FieldValue represents a single field's CRDT timestamp, tombstone bit, and
// format-agnostic value bytes (JSON, BSON, RowSchema, or raw binary).
type FieldValue struct {
	Stamp   OriginStamp
	Deleted bool
	Value   []byte
}

// FieldEntry binds a field name to its CRDT value in canonical sorted-slice order.
type FieldEntry struct {
	Name    string
	Stamp   OriginStamp
	Deleted bool
	Value   []byte
}

// FieldLWWEnvelope represents a row's field-level HLC-LWW CRDT state.
type FieldLWWEnvelope struct {
	RowDeleteStamp OriginStamp
	Fields         []FieldEntry
}

func cmpFieldName(a, b FieldEntry) int          { return cmp.Compare(a.Name, b.Name) }
func cmpFieldTarget(f FieldEntry, k string) int { return cmp.Compare(f.Name, k) }

// NewFieldLWW constructs a canonical FieldLWWEnvelope from format-agnostic raw field bytes.
func NewFieldLWW(fields map[string][]byte, stamp OriginStamp) FieldLWWEnvelope {
	if len(fields) == 0 {
		return FieldLWWEnvelope{}
	}
	entries, total := make([]FieldEntry, 0, len(fields)), 0
	for name, val := range fields {
		entries = append(entries, FieldEntry{Name: name, Stamp: stamp, Value: val})
		total += len(val)
	}
	slices.SortFunc(entries, cmpFieldName)
	copyFieldValuesInto(entries, total, nil)
	return FieldLWWEnvelope{Fields: entries}
}

// FromJSON parses a top-level JSON object into a canonical FieldLWWEnvelope.
func FromJSON(raw []byte, stamp OriginStamp) (FieldLWWEnvelope, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return FieldLWWEnvelope{}, fmt.Errorf("%w: expected top-level JSON object", ErrInvalidJSON)
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &obj); err != nil {
		return FieldLWWEnvelope{}, fmt.Errorf("%w: %v", ErrInvalidJSON, err)
	}
	entries := make([]FieldEntry, 0, len(obj))
	var compactBuf bytes.Buffer
	for k, v := range obj {
		compactBuf.Reset()
		if err := json.Compact(&compactBuf, v); err != nil {
			return FieldLWWEnvelope{}, fmt.Errorf("%w: field %q: %v", ErrInvalidJSON, k, err)
		}
		entries = append(entries, FieldEntry{Name: k, Stamp: stamp, Value: cloneBytes(compactBuf.Bytes())})
	}
	slices.SortFunc(entries, cmpFieldName)
	return FieldLWWEnvelope{Fields: nilIfEmpty(entries)}, nil
}

// Clone returns a deep copy of e in canonical form.
func (e FieldLWWEnvelope) Clone() FieldLWWEnvelope { return MergeFieldLWW(e, FieldLWWEnvelope{}) }

// IsDeleted reports whether RowDeleteStamp is non-zero and no live (!Deleted)
// field survives with Stamp > RowDeleteStamp.
func (e FieldLWWEnvelope) IsDeleted() bool {
	if e.RowDeleteStamp.IsZero() {
		return false
	}
	for i := range e.Fields {
		if f := &e.Fields[i]; !f.Deleted && !supersededByRowDelete(f.Stamp, e.RowDeleteStamp) {
			return false
		}
	}
	return true
}

// GetField returns a defensive copy of field name's entry if present and not superseded.
func (e FieldLWWEnvelope) GetField(name string) (FieldEntry, bool) {
	e = ensureCanonicalFieldLWW(e)
	if idx, ok := slices.BinarySearchFunc(e.Fields, name, cmpFieldTarget); ok {
		f := e.Fields[idx]
		f.Value = cloneBytes(f.Value)
		return f, true
	}
	return FieldEntry{}, false
}

// Field returns a defensive copy of a live field's value bytes, or (nil, false).
func (e FieldLWWEnvelope) Field(name string) ([]byte, bool) {
	if f, ok := e.GetField(name); ok && !f.Deleted {
		return f.Value, true
	}
	return nil, false
}

// SetField applies a field update to e using semilattice ordering.
func (e *FieldLWWEnvelope) SetField(name string, value []byte, stamp OriginStamp) {
	e.applyFieldEntry(FieldEntry{Name: name, Stamp: stamp, Value: cloneBytes(value)})
}

// DeleteField applies a field-level tombstone to e using semilattice ordering.
func (e *FieldLWWEnvelope) DeleteField(name string, stamp OriginStamp) {
	e.applyFieldEntry(FieldEntry{Name: name, Stamp: stamp, Deleted: true})
}

func (e *FieldLWWEnvelope) applyFieldEntry(entry FieldEntry) {
	*e = ensureCanonicalFieldLWW(*e)
	if supersededByRowDelete(entry.Stamp, e.RowDeleteStamp) {
		return
	}
	if entry.Deleted {
		entry.Value = nil
	}
	if idx, ok := slices.BinarySearchFunc(e.Fields, entry.Name, cmpFieldTarget); ok {
		if compareFieldEntry(&entry, &e.Fields[idx]) > 0 {
			e.Fields[idx] = entry
		}
	} else {
		e.Fields = slices.Insert(e.Fields, idx, entry)
	}
}

// DeleteRow records a whole-row delete tombstone at stamp and drops superseded fields.
func (e *FieldLWWEnvelope) DeleteRow(stamp OriginStamp) {
	*e = MergeFieldLWW(*e, FieldLWWEnvelope{RowDeleteStamp: stamp})
}

// MaterializeJSON emits a deterministic canonical JSON object of live fields
// sorted lexicographically by Name, or (nil, nil) if IsDeleted() is true.
func (e FieldLWWEnvelope) MaterializeJSON() ([]byte, error) {
	e = ensureCanonicalFieldLWW(e)
	if e.IsDeleted() {
		return nil, nil
	}
	var buf bytes.Buffer
	buf.WriteByte('{')
	for i := range e.Fields {
		if f := &e.Fields[i]; !f.Deleted {
			if !json.Valid(f.Value) {
				return nil, fmt.Errorf("%w: field %q has non-JSON value", ErrInvalidJSON, f.Name)
			}
			if buf.Len() > 1 {
				buf.WriteByte(',')
			}
			keyBytes, err := json.Marshal(f.Name)
			if err != nil {
				return nil, fmt.Errorf("%w: %v", ErrInvalidJSON, err)
			}
			buf.Write(keyBytes)
			buf.WriteByte(':')
			buf.Write(f.Value)
		}
	}
	buf.WriteByte('}')
	return buf.Bytes(), nil
}

// MaterializeMap returns a fresh map of live field names to defensive value copies,
// or nil when IsDeleted() is true.
func (e FieldLWWEnvelope) MaterializeMap() map[string][]byte {
	e = ensureCanonicalFieldLWW(e)
	if e.IsDeleted() {
		return nil
	}
	out := make(map[string][]byte, len(e.Fields))
	for i := range e.Fields {
		if f := &e.Fields[i]; !f.Deleted {
			out[f.Name] = cloneBytes(f.Value)
		}
	}
	return out
}

// CompactMetadata prunes field tombstones and superseded RowDeleteStamp values
// strictly older than safeGlobalHLC. Returns pruned count and purgeable=true
// when a fully deleted row tombstone can be physically removed from storage.
func (e *FieldLWWEnvelope) CompactMetadata(safeGlobalHLC hlc.Timestamp) (pruned int, purgeable bool) {
	*e = ensureCanonicalFieldLWW(*e)
	wasDeleted := e.IsDeleted()
	kept := e.Fields[:0]
	for _, f := range e.Fields {
		if f.Deleted && f.Stamp.Timestamp.Less(safeGlobalHLC) {
			pruned++
			continue
		}
		kept = append(kept, f)
	}
	e.Fields = nilIfEmpty(kept)
	if !e.RowDeleteStamp.IsZero() && e.RowDeleteStamp.Timestamp.Less(safeGlobalHLC) && (!wasDeleted || len(e.Fields) == 0) {
		e.RowDeleteStamp = OriginStamp{}
		pruned++
		purgeable = wasDeleted
	}
	return pruned, purgeable
}

func compareFieldEntry(a, b *FieldEntry) int {
	if c := a.Stamp.Compare(b.Stamp); c != 0 {
		return c
	}
	if a.Deleted != b.Deleted {
		if a.Deleted {
			return 1
		}
		return -1
	}
	return bytes.Compare(a.Value, b.Value)
}

func ensureCanonicalFieldLWW(e FieldLWWEnvelope) FieldLWWEnvelope {
	rowDel, hasDel := e.RowDeleteStamp, !e.RowDeleteStamp.IsZero()
	for i := range e.Fields {
		f := &e.Fields[i]
		if (i > 0 && e.Fields[i-1].Name >= f.Name) || (f.Deleted && len(f.Value) != 0) || (hasDel && supersededByRowDelete(f.Stamp, rowDel)) {
			return normalizeFieldLWW(e)
		}
	}
	return e
}

func normalizeFieldLWW(e FieldLWWEnvelope) FieldLWWEnvelope {
	tmp := make([]FieldEntry, 0, len(e.Fields))
	for _, f := range e.Fields {
		if supersededByRowDelete(f.Stamp, e.RowDeleteStamp) {
			continue
		}
		if f.Deleted {
			f.Value = nil
		}
		tmp = append(tmp, f)
	}
	slices.SortFunc(tmp, cmpFieldName)
	dedup := tmp[:0]
	for i := range tmp {
		if n := len(dedup); n > 0 && dedup[n-1].Name == tmp[i].Name {
			if compareFieldEntry(&tmp[i], &dedup[n-1]) > 0 {
				dedup[n-1] = tmp[i]
			}
			continue
		}
		dedup = append(dedup, tmp[i])
	}
	return FieldLWWEnvelope{RowDeleteStamp: e.RowDeleteStamp, Fields: nilIfEmpty(dedup)}
}

// MergeFieldLWW computes the bit-deterministic join-semilattice merge of two FieldLWWEnvelopes.
func MergeFieldLWW(a, b FieldLWWEnvelope) FieldLWWEnvelope { return mergeFieldLWW(nil, a, b) }

// MergeFieldLWW merges two FieldLWWEnvelopes reusing scratch buffers in s.
func (s *MergeScratch) MergeFieldLWW(a, b FieldLWWEnvelope) FieldLWWEnvelope {
	return mergeFieldLWW(s, a, b)
}

func mergeFieldLWW(s *MergeScratch, a, b FieldLWWEnvelope) FieldLWWEnvelope {
	outDel := maxOptionalStamp(a.RowDeleteStamp, b.RowDeleteStamp)
	var base []FieldEntry
	var valBase []byte
	if s != nil {
		base, valBase = s.fields, s.valBuf
	}
	fields, total, ok := mergeFieldSlicesFast(allocBuf(base, max(len(a.Fields), len(b.Fields))), a.Fields, b.Fields, outDel)
	if !ok {
		a, b = normalizeFieldLWW(a), normalizeFieldLWW(b)
		fields, total, _ = mergeFieldSlicesFast(allocBuf(base, max(len(a.Fields), len(b.Fields))), a.Fields, b.Fields, outDel)
	}
	arena := copyFieldValuesInto(fields, total, valBase)
	if s != nil {
		s.fields, s.valBuf = fields, arena
	}
	return FieldLWWEnvelope{RowDeleteStamp: outDel, Fields: nilIfEmpty(fields)}
}

func mergeFieldSlicesFast(dst, af, bf []FieldEntry, outDel OriginStamp) ([]FieldEntry, int, bool) {
	hasDel, i, j, total := !outDel.IsZero(), 0, 0, 0
	for i < len(af) || j < len(bf) {
		c := 0
		if i == len(af) {
			c = 1
		} else if j == len(bf) {
			c = -1
		} else if af[i].Name != bf[j].Name {
			if af[i].Name < bf[j].Name {
				c = -1
			} else {
				c = 1
			}
		}
		var win *FieldEntry
		if c <= 0 {
			fa := &af[i]
			if (i > 0 && af[i-1].Name >= fa.Name) || (fa.Deleted && len(fa.Value) != 0) {
				return nil, 0, false
			}
			win, i = fa, i+1
		}
		if c >= 0 {
			fb := &bf[j]
			if (j > 0 && bf[j-1].Name >= fb.Name) || (fb.Deleted && len(fb.Value) != 0) {
				return nil, 0, false
			}
			if win == nil || compareFieldEntry(fb, win) > 0 {
				win = fb
			}
			j++
		}
		if !hasDel || !supersededByRowDelete(win.Stamp, outDel) {
			total += len(win.Value)
			dst = append(dst, *win)
		}
	}
	return dst, total, true
}

func copyFieldValuesInto(fields []FieldEntry, total int, base []byte) []byte {
	if total == 0 {
		for i := range fields {
			fields[i].Value = nil
		}
		return base
	}
	arena := allocBuf(base, total)[:total]
	off := 0
	for i := range fields {
		if n := len(fields[i].Value); n > 0 {
			copy(arena[off:off+n], fields[i].Value)
			fields[i].Value = arena[off : off+n : off+n]
			off += n
		} else {
			fields[i].Value = nil
		}
	}
	return arena
}

// EncodeFieldLWW returns the canonical deterministic binary encoding of env.
func EncodeFieldLWW(env FieldLWWEnvelope) []byte {
	env = ensureCanonicalFieldLWW(env)
	dst := binary.AppendUvarint(appendOriginStamp(append(make([]byte, 0, 32+len(env.Fields)*48), codecMagicFieldLWW, codecVersion1), env.RowDeleteStamp), uint64(len(env.Fields)))
	for i := range env.Fields {
		f := &env.Fields[i]
		dst = appendOriginStamp(appendString(dst, f.Name), f.Stamp)
		if f.Deleted {
			dst = append(dst, 1)
		} else {
			dst = appendBytes(append(dst, 0), f.Value)
		}
	}
	return dst
}

// DecodeFieldLWW decodes a FieldLWWEnvelope encoded by EncodeFieldLWW.
func DecodeFieldLWW(raw []byte) (FieldLWWEnvelope, error) {
	r := newBinReader(raw, codecMagicFieldLWW)
	rowDel, count := r.stamp(), r.count()
	fields, total := nilIfEmpty(make([]FieldEntry, count)), 0
	for i := 0; i < count && r.err == nil; i++ {
		name, stamp, flag := r.str(), r.stamp(), r.byte()
		if flag == 1 {
			fields[i] = FieldEntry{Name: name, Stamp: stamp, Deleted: true}
		} else if flag == 0 {
			val := r.bytesSlice()
			fields[i], total = FieldEntry{Name: name, Stamp: stamp, Value: val}, total+len(val)
		} else {
			r.fail("invalid field flag")
		}
	}
	if err := r.done(); err != nil {
		return FieldLWWEnvelope{}, err
	}
	copyFieldValuesInto(fields, total, nil)
	return ensureCanonicalFieldLWW(FieldLWWEnvelope{RowDeleteStamp: rowDel, Fields: fields}), nil
}

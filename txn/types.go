// Package txn implements TreeDB's distributed transaction conflict-resolution
// and provisional-storage engine: co-located TxnRecords, MVCC Write Intents,
// 256-stripe Key/Span LatchManager, event-driven IntentWaitQueue, Wound-Wait
// deadlock prevention, and coordinator-crash Heartbeat TTL recovery.
package txn

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/tree-db/treedb-distributed/hlc"
)

const (
	DefaultTxnHeartbeatInterval = 1 * time.Second
	DefaultTxnHeartbeatTTL      = 5 * time.Second

	// System prefixes under \x00sys/ (disjoint from \x00TDBMVCC\x01) preserving
	// user-key lexicographical ordering for O(1) range splits.
	IntentKeyPrefix    = "\x00sys/intent/"
	TxnRecordKeyPrefix = "\x00sys/txn/"

	codecVersionV1 byte = 0x01
)

var (
	ErrTxnAborted     = errors.New("txn: transaction aborted")
	ErrTxnWounded     = errors.New("txn: transaction wounded")
	ErrWriteTooOld    = errors.New("txn: write timestamp older than committed version")
	ErrReadRestart    = errors.New("txn: serializable read must restart")
	ErrIntentConflict = errors.New("txn: write intent conflict")
	ErrTxnNotFound    = errors.New("txn: transaction record not found")
	ErrInvalidRecord  = errors.New("txn: invalid record")
	ErrInvalidConfig  = errors.New("txn: invalid configuration")
)

// TxnID is a 128-bit globally unique transaction identifier.
type TxnID [16]byte

func (id TxnID) String() string                 { return hex.EncodeToString(id[:]) }
func (id TxnID) IsZero() bool                   { return id == (TxnID{}) }
func (id TxnID) Compare(other TxnID) int        { return bytes.Compare(id[:], other[:]) }
func (id TxnID) MarshalText() ([]byte, error)   { return []byte(id.String()), nil }
func (id TxnID) MarshalBinary() ([]byte, error) { return bytes.Clone(id[:]), nil }
func (id *TxnID) UnmarshalText(t []byte) error  { p, err := ParseTxnID(string(t)); *id = p; return err }
func (id *TxnID) UnmarshalBinary(d []byte) error {
	if len(d) != len(*id) {
		return fmt.Errorf("%w: txn id len %d", ErrInvalidRecord, len(d))
	}
	copy(id[:], d)
	return nil
}

func ParseTxnID(s string) (TxnID, error) {
	var id TxnID
	b, err := hex.DecodeString(s)
	if err != nil || len(b) != len(id) {
		return TxnID{}, fmt.Errorf("%w: txn id %q", ErrInvalidRecord, s)
	}
	copy(id[:], b)
	return id, nil
}

// IsolationLevel selects SSI vs SI semantics.
type IsolationLevel uint8

const (
	IsolationSerializable IsolationLevel = iota
	IsolationSnapshot
)

var isolationNames = [...]string{"SERIALIZABLE", "SNAPSHOT"}

func (l IsolationLevel) String() string               { return enumStr(int(l), isolationNames[:], "IsolationLevel") }
func (l IsolationLevel) MarshalText() ([]byte, error) { return marshalEnum(int(l), isolationNames[:]) }
func (l *IsolationLevel) UnmarshalText(t []byte) error {
	switch string(t) {
	case "SERIALIZABLE", "SSI":
		*l = IsolationSerializable
	case "SNAPSHOT", "SI":
		*l = IsolationSnapshot
	default:
		return fmt.Errorf("%w: isolation %q", ErrInvalidRecord, t)
	}
	return nil
}

// TxnState is the authoritative lifecycle state persisted in a TxnRecord.
type TxnState uint8

const (
	TxnPending TxnState = iota
	TxnStaging
	TxnCommitted
	TxnAborted
)

var txnStateNames = [...]string{"PENDING", "STAGING", "COMMITTED", "ABORTED"}

func (s TxnState) IsTerminal() bool             { return s == TxnCommitted || s == TxnAborted }
func (s TxnState) String() string               { return enumStr(int(s), txnStateNames[:], "TxnState") }
func (s TxnState) MarshalText() ([]byte, error) { return marshalEnum(int(s), txnStateNames[:]) }
func (s *TxnState) UnmarshalText(t []byte) error {
	idx, err := unmarshalEnum(string(t), txnStateNames[:])
	if err == nil {
		*s = TxnState(idx)
	}
	return err
}

// IntentOp selects a provisional PUT or DELETE mutation.
type IntentOp uint8

const (
	IntentPut IntentOp = iota
	IntentDelete
)

var intentOpNames = [...]string{"PUT", "DELETE"}

func (op IntentOp) String() string               { return enumStr(int(op), intentOpNames[:], "IntentOp") }
func (op IntentOp) MarshalText() ([]byte, error) { return marshalEnum(int(op), intentOpNames[:]) }
func (op *IntentOp) UnmarshalText(t []byte) error {
	idx, err := unmarshalEnum(string(t), intentOpNames[:])
	if err == nil {
		*op = IntentOp(idx)
	}
	return err
}

// TxnRecord is the authoritative status record under \x00sys/txn/<AnchorKey>\x00<TxnID>.
type TxnRecord struct {
	ID            TxnID          `json:"id"`
	AnchorKey     []byte         `json:"anchor_key"`
	State         TxnState       `json:"state"`
	Isolation     IsolationLevel `json:"isolation"`
	Priority      uint64         `json:"priority"`
	Epoch         uint32         `json:"epoch"`
	ReadTS        hlc.Timestamp  `json:"read_ts"`
	CommitTS      hlc.Timestamp  `json:"commit_ts"`
	LastHeartbeat hlc.Timestamp  `json:"last_heartbeat"`
	Participants  [][]byte       `json:"participants,omitempty"`
}

func (r TxnRecord) Clone() TxnRecord {
	cp := r
	cp.AnchorKey = bytes.Clone(r.AnchorKey)
	if len(r.Participants) > 0 {
		cp.Participants = make([][]byte, len(r.Participants))
		for i, p := range r.Participants {
			cp.Participants[i] = bytes.Clone(p)
		}
	}
	return cp
}

func (r TxnRecord) MarshalBinary() ([]byte, error) {
	if r.State > TxnAborted || r.Isolation > IsolationSnapshot {
		return nil, fmt.Errorf("%w: state=%d isolation=%d", ErrInvalidRecord, r.State, r.Isolation)
	}
	buf := make([]byte, 0, 96+len(r.AnchorKey)+len(r.Participants)*16)
	buf = append(buf, codecVersionV1)
	buf = append(buf, r.ID[:]...)
	buf = append(buf, byte(r.State), byte(r.Isolation))
	buf = binary.BigEndian.AppendUint64(buf, r.Priority)
	buf = binary.BigEndian.AppendUint32(buf, r.Epoch)
	buf = r.LastHeartbeat.AppendBytes(r.CommitTS.AppendBytes(r.ReadTS.AppendBytes(buf)))
	buf = appendLenBytes(buf, r.AnchorKey)
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(r.Participants)))
	for _, p := range r.Participants {
		buf = appendLenBytes(buf, p)
	}
	return buf, nil
}

func DecodeTxnRecord(raw []byte) (TxnRecord, error) {
	if len(raw) < 39+3*hlc.EncodedBytesLen || raw[0] != codecVersionV1 {
		return TxnRecord{}, fmt.Errorf("%w: malformed TxnRecord", ErrInvalidRecord)
	}
	var r TxnRecord
	copy(r.ID[:], raw[1:17])
	r.State, r.Isolation = TxnState(raw[17]), IsolationLevel(raw[18])
	if r.State > TxnAborted || r.Isolation > IsolationSnapshot {
		return TxnRecord{}, fmt.Errorf("%w: state/isolation", ErrInvalidRecord)
	}
	r.Priority, r.Epoch = binary.BigEndian.Uint64(raw[19:27]), binary.BigEndian.Uint32(raw[27:31])
	rd := binReader{b: raw, off: 31}
	r.ReadTS, r.CommitTS, r.LastHeartbeat = rd.ts(), rd.ts(), rd.ts()
	r.AnchorKey = rd.bytes()
	if n := int(rd.u32()); rd.err == nil && n > 0 {
		if n > (len(raw)-rd.off)/4 {
			return TxnRecord{}, fmt.Errorf("%w: participants %d", ErrInvalidRecord, n)
		}
		r.Participants = make([][]byte, n)
		for i := range r.Participants {
			r.Participants[i] = rd.bytes()
		}
	}
	if rd.err != nil || rd.off != len(raw) {
		return TxnRecord{}, fmt.Errorf("%w: TxnRecord decode", ErrInvalidRecord)
	}
	return r, nil
}

// WriteIntent is a provisional mutation stored under \x00sys/intent/<Key>.
type WriteIntent struct {
	TxnID         TxnID         `json:"txn_id"`
	AnchorKey     []byte        `json:"anchor_key"`
	Epoch         uint32        `json:"epoch"`
	Priority      uint64        `json:"priority"`
	ProvisionalTS hlc.Timestamp `json:"provisional_ts"`
	Op            IntentOp      `json:"op"`
	Key           []byte        `json:"key"`
	Value         []byte        `json:"value,omitempty"`
}

func (w WriteIntent) Clone() WriteIntent {
	cp := w
	cp.AnchorKey, cp.Key, cp.Value = bytes.Clone(w.AnchorKey), bytes.Clone(w.Key), bytes.Clone(w.Value)
	return cp
}

func (w WriteIntent) MarshalBinary() ([]byte, error) {
	if w.Op > IntentDelete {
		return nil, fmt.Errorf("%w: intent op %d", ErrInvalidRecord, w.Op)
	}
	buf := make([]byte, 0, 64+len(w.AnchorKey)+len(w.Key)+len(w.Value))
	buf = append(buf, codecVersionV1)
	buf = append(buf, w.TxnID[:]...)
	buf = binary.BigEndian.AppendUint32(buf, w.Epoch)
	buf = binary.BigEndian.AppendUint64(buf, w.Priority)
	buf = append(w.ProvisionalTS.AppendBytes(buf), byte(w.Op))
	return appendLenBytes(appendLenBytes(appendLenBytes(buf, w.AnchorKey), w.Key), w.Value), nil
}

func DecodeWriteIntent(raw []byte) (WriteIntent, error) {
	if len(raw) < 42+hlc.EncodedBytesLen || raw[0] != codecVersionV1 {
		return WriteIntent{}, fmt.Errorf("%w: malformed WriteIntent", ErrInvalidRecord)
	}
	var w WriteIntent
	copy(w.TxnID[:], raw[1:17])
	w.Epoch, w.Priority = binary.BigEndian.Uint32(raw[17:21]), binary.BigEndian.Uint64(raw[21:29])
	rd := binReader{b: raw, off: 29}
	w.ProvisionalTS = rd.ts()
	w.Op = IntentOp(rd.b[rd.off])
	rd.off++
	if w.Op > IntentDelete {
		return WriteIntent{}, fmt.Errorf("%w: intent op %d", ErrInvalidRecord, w.Op)
	}
	w.AnchorKey, w.Key, w.Value = rd.bytes(), rd.bytes(), rd.bytes()
	if rd.err != nil || rd.off != len(raw) {
		return WriteIntent{}, fmt.Errorf("%w: WriteIntent decode", ErrInvalidRecord)
	}
	return w, nil
}

func EncodeIntentKey(userKey []byte) []byte {
	out := make([]byte, len(IntentKeyPrefix)+len(userKey))
	copy(out, IntentKeyPrefix)
	copy(out[len(IntentKeyPrefix):], userKey)
	return out
}

func DecodeIntentKey(raw []byte) ([]byte, bool) {
	if len(raw) < len(IntentKeyPrefix) || string(raw[:len(IntentKeyPrefix)]) != IntentKeyPrefix {
		return nil, false
	}
	return bytes.Clone(raw[len(IntentKeyPrefix):]), true
}

// EncodeTxnRecordKey encodes (anchorKey, id) under \x00sys/txn/<escaped>\x00\x00<id>.
// Every 0x00 byte inside anchorKey is escaped as 0x00 0x01 and terminated by
// 0x00 0x00 so raw byte order strictly preserves (anchorKey, id) ordering for
// arbitrary binary keys.
func EncodeTxnRecordKey(anchorKey []byte, id TxnID) []byte {
	zeros := bytes.Count(anchorKey, []byte{0x00})
	out := make([]byte, 0, len(TxnRecordKeyPrefix)+len(anchorKey)+zeros+2+len(id))
	out = append(out, TxnRecordKeyPrefix...)
	for _, b := range anchorKey {
		if b == 0x00 {
			out = append(out, 0x00, 0x01)
		} else {
			out = append(out, b)
		}
	}
	out = append(out, 0x00, 0x00)
	out = append(out, id[:]...)
	return out
}

func DecodeTxnRecordKey(raw []byte) ([]byte, TxnID, bool) {
	termOff := len(raw) - len(TxnID{}) - 2
	if termOff < len(TxnRecordKeyPrefix) ||
		string(raw[:len(TxnRecordKeyPrefix)]) != TxnRecordKeyPrefix ||
		raw[termOff] != 0x00 || raw[termOff+1] != 0x00 {
		return nil, TxnID{}, false
	}
	esc := raw[len(TxnRecordKeyPrefix):termOff]
	anchor := make([]byte, 0, len(esc))
	for i := 0; i < len(esc); i++ {
		if esc[i] == 0x00 {
			if i+1 >= len(esc) || esc[i+1] != 0x01 {
				return nil, TxnID{}, false
			}
			anchor = append(anchor, 0x00)
			i++
		} else {
			anchor = append(anchor, esc[i])
		}
	}
	var id TxnID
	copy(id[:], raw[termOff+2:])
	return anchor, id, true
}

type binReader struct {
	b   []byte
	off int
	err error
}

func (r *binReader) u32() uint32 {
	if r.err != nil || r.off+4 > len(r.b) {
		r.err = ErrInvalidRecord
		return 0
	}
	v := binary.BigEndian.Uint32(r.b[r.off : r.off+4])
	r.off += 4
	return v
}

func (r *binReader) ts() hlc.Timestamp {
	if r.err != nil || r.off+hlc.EncodedBytesLen > len(r.b) {
		r.err = ErrInvalidRecord
		return hlc.Timestamp{}
	}
	t, err := hlc.DecodeBytes(r.b[r.off : r.off+hlc.EncodedBytesLen])
	r.off += hlc.EncodedBytesLen
	if err != nil {
		r.err = err
	}
	return t
}

func (r *binReader) bytes() []byte {
	n := int(r.u32())
	if r.err != nil || r.off+n > len(r.b) {
		r.err = ErrInvalidRecord
		return nil
	}
	if n == 0 {
		return nil
	}
	out := bytes.Clone(r.b[r.off : r.off+n])
	r.off += n
	return out
}

func enumStr(v int, names []string, kind string) string {
	if v >= 0 && v < len(names) {
		return names[v]
	}
	return fmt.Sprintf("%s(%d)", kind, v)
}

func marshalEnum(v int, names []string) ([]byte, error) {
	if v < 0 || v >= len(names) {
		return nil, fmt.Errorf("%w: enum %d", ErrInvalidRecord, v)
	}
	return []byte(names[v]), nil
}

func unmarshalEnum(s string, names []string) (int, error) {
	for i, n := range names {
		if s == n {
			return i, nil
		}
	}
	return 0, fmt.Errorf("%w: enum %q", ErrInvalidRecord, s)
}

func appendLenBytes(dst, b []byte) []byte {
	return append(binary.BigEndian.AppendUint32(dst, uint32(len(b))), b...)
}

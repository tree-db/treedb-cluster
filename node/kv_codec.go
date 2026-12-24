package node

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"unicode/utf8"

	treedb "treedb.dev"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/virtuallog"
)

const (
	kvCommandVersionV1 byte = 1
	kvCommandHeaderLen      = 1 + 1 + 4 // version + op + keyLen
	listKeyPrefix           = "list/"
)

// txnAppendApplyEnvelope wraps either a successful list-append transaction
// result or a deterministic logical rejection (so malformed payloads or
// corrupt list bytes never wedge replication.StateApplier log replay).
type txnAppendApplyEnvelope struct {
	Ops   []JepsenTxnAppendOpResponse `json:"ops,omitempty"`
	Error string                      `json:"error,omitempty"`
}

type kvOp byte

const (
	kvOpPut       kvOp = 1
	kvOpDelete    kvOp = 2
	kvOpCAS       kvOp = 3
	kvOpTxnAppend kvOp = 4
)

type casCommandPayload struct {
	Key            string `json:"key"`
	ExpectedExists bool   `json:"expected_exists"`
	ExpectedValue  []byte `json:"expected_value,omitempty"`
	NewValue       []byte `json:"new_value"`
}

type txnAppendCmdOp struct {
	Type  string `json:"type"` // "r" or "append"
	Key   string `json:"key"`
	Value int64  `json:"value,omitempty"`
}

type txnAppendCmdPayload struct {
	Ops []txnAppendCmdOp `json:"ops"`
}

// encodeKVCommand serializes a KV mutation in compact binary form
// ([version:1B][op:1B][keyLen:4B big-endian][key][value]) to avoid base64 JSON
// payload inflation before envelope and Safekeeper framing.
func encodeKVCommand(op kvOp, key string, val []byte) ([]byte, error) {
	if key == "" {
		return nil, fmt.Errorf("%w: kv command key is empty", virtuallog.ErrInvalidConfig)
	}
	if uint64(len(key)) > math.MaxUint32 {
		return nil, fmt.Errorf("%w: kv command key length %d exceeds uint32", virtuallog.ErrInvalidConfig, len(key))
	}
	buf := make([]byte, kvCommandHeaderLen+len(key)+len(val))
	buf[0] = kvCommandVersionV1
	buf[1] = byte(op)
	binary.BigEndian.PutUint32(buf[2:6], uint32(len(key)))
	copy(buf[6:6+len(key)], key)
	copy(buf[6+len(key):], val)
	return buf, nil
}

func decodeKVCommand(raw []byte) (kvOp, string, []byte, error) {
	if len(raw) < kvCommandHeaderLen {
		return 0, "", nil, fmt.Errorf("kv apply: truncated command (%d bytes)", len(raw))
	}
	if raw[0] != kvCommandVersionV1 {
		return 0, "", nil, fmt.Errorf("kv apply: unsupported command version %d", raw[0])
	}
	op := kvOp(raw[1])
	keyLen := int(binary.BigEndian.Uint32(raw[2:6]))
	if keyLen <= 0 || kvCommandHeaderLen+keyLen > len(raw) {
		return 0, "", nil, fmt.Errorf("kv apply: invalid key length %d for payload size %d", keyLen, len(raw))
	}
	key := string(raw[kvCommandHeaderLen : kvCommandHeaderLen+keyLen])
	val := raw[kvCommandHeaderLen+keyLen:]
	return op, key, val, nil
}

// canBatchKVCommand reports whether env carries a well-formed blind-write KV
// command (kvOpPut or kvOpDelete) that is safe to coalesce into a single
// replication.BatchApplier ApplyBatch commit. RMW commands (kvOpCAS,
// kvOpTxnAppend) and any truncated or malformed payload return false.
func canBatchKVCommand(env replication.CommandEnvelope) bool {
	raw := env.Payload
	if len(raw) < kvCommandHeaderLen || raw[0] != kvCommandVersionV1 {
		return false
	}
	op := kvOp(raw[1])
	if op != kvOpPut && op != kvOpDelete {
		return false
	}
	keyLen := uint64(binary.BigEndian.Uint32(raw[2:6]))
	return keyLen > 0 && keyLen <= uint64(len(raw)-kvCommandHeaderLen)
}

func encodeCASCommand(key string, expectedExists bool, expectedVal, newVal []byte) ([]byte, error) {
	if key == "" {
		return nil, fmt.Errorf("%w: cas key is empty", virtuallog.ErrInvalidConfig)
	}
	rawJSON, err := json.Marshal(casCommandPayload{
		Key:            key,
		ExpectedExists: expectedExists,
		ExpectedValue:  expectedVal,
		NewValue:       newVal,
	})
	if err != nil {
		return nil, fmt.Errorf("encode cas command: %w", err)
	}
	buf := make([]byte, 2+len(rawJSON))
	buf[0] = kvCommandVersionV1
	buf[1] = byte(kvOpCAS)
	copy(buf[2:], rawJSON)
	return buf, nil
}

func encodeTxnAppendCommand(ops []txnAppendCmdOp) ([]byte, error) {
	if len(ops) == 0 {
		return nil, fmt.Errorf("%w: txn append ops is empty", virtuallog.ErrInvalidConfig)
	}
	for i, op := range ops {
		if op.Key == "" || !utf8.ValidString(op.Key) {
			return nil, fmt.Errorf("%w: txn op[%d] key must be non-empty valid UTF-8", virtuallog.ErrInvalidConfig, i)
		}
		if op.Type != "r" && op.Type != "append" {
			return nil, fmt.Errorf("%w: txn op[%d] invalid type %q", virtuallog.ErrInvalidConfig, i, op.Type)
		}
	}
	rawJSON, err := json.Marshal(txnAppendCmdPayload{Ops: ops})
	if err != nil {
		return nil, fmt.Errorf("encode txn append command: %w", err)
	}
	buf := make([]byte, 2+len(rawJSON))
	buf[0] = kvCommandVersionV1
	buf[1] = byte(kvOpTxnAppend)
	copy(buf[2:], rawJSON)
	return buf, nil
}

func encodeCASResult(swapped, actualExists bool, actualVal []byte) []byte {
	buf := make([]byte, 2+len(actualVal))
	if swapped {
		buf[0] = 1
	}
	if actualExists {
		buf[1] = 1
	}
	copy(buf[2:], actualVal)
	return buf
}

func decodeCASResult(raw []byte) (swapped bool, actualVal []byte, actualExists bool, ok bool) {
	if len(raw) < 2 {
		return false, nil, false, false
	}
	swapped = raw[0] != 0
	actualExists = raw[1] != 0
	if actualExists {
		actualVal = append([]byte(nil), raw[2:]...)
	}
	return swapped, actualVal, actualExists, true
}

func encodeInt64List(vals []int64) []byte {
	buf := make([]byte, 8*len(vals))
	for i, v := range vals {
		binary.BigEndian.PutUint64(buf[i*8:(i+1)*8], uint64(v))
	}
	return buf
}

func decodeInt64List(raw []byte) ([]int64, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	if len(raw)%8 != 0 {
		return nil, fmt.Errorf("kv apply: corrupt int64 list length %d", len(raw))
	}
	n := len(raw) / 8
	out := make([]int64, n)
	for i := 0; i < n; i++ {
		out[i] = int64(binary.BigEndian.Uint64(raw[i*8 : (i+1)*8]))
	}
	return out, nil
}

func makeKVDBKey(key string) []byte {
	dbKey := make([]byte, len(kvKeyPrefix)+len(key))
	copy(dbKey, kvKeyPrefix)
	copy(dbKey[len(kvKeyPrefix):], key)
	return dbKey
}

func makeListDBKey(key string) []byte {
	dbKey := make([]byte, len(listKeyPrefix)+len(key))
	copy(dbKey, listKeyPrefix)
	copy(dbKey[len(listKeyPrefix):], key)
	return dbKey
}

func encodeTxnApplyRejection(msg string) []byte {
	raw, err := json.Marshal(txnAppendApplyEnvelope{Error: msg})
	if err != nil {
		return []byte(`{"error":"txn apply rejected"}`)
	}
	return raw
}

func decodeTxnApplyResponse(raw []byte) ([]JepsenTxnAppendOpResponse, string, error) {
	if len(raw) == 0 {
		return nil, "", errors.New("empty txn append apply response")
	}
	// Support both wrapped envelope (current) and bare JSON array (legacy).
	if raw[0] == '{' {
		var env txnAppendApplyEnvelope
		if err := json.Unmarshal(raw, &env); err != nil {
			return nil, "", err
		}
		if env.Error != "" {
			return nil, env.Error, nil
		}
		return env.Ops, "", nil
	}
	var ops []JepsenTxnAppendOpResponse
	if err := json.Unmarshal(raw, &ops); err != nil {
		return nil, "", err
	}
	return ops, "", nil
}

func makeKVApplyFunc(db *treedb.DB) replication.ApplyFunc {
	return func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
		raw := env.Payload
		if len(raw) < 2 {
			return nil, fmt.Errorf("kv apply: truncated command (%d bytes)", len(raw))
		}
		if raw[0] != kvCommandVersionV1 {
			return nil, fmt.Errorf("kv apply: unsupported command version %d", raw[0])
		}
		switch kvOp(raw[1]) {
		case kvOpPut, kvOpDelete:
			op, key, val, err := decodeKVCommand(raw)
			if err != nil {
				return nil, err
			}
			dbKey := makeKVDBKey(key)
			if op == kvOpPut {
				if err := batch.Set(dbKey, val); err != nil {
					return nil, err
				}
				return nil, nil
			}
			if err := batch.Delete(dbKey); err != nil {
				return nil, err
			}
			return nil, nil

		case kvOpCAS:
			if db == nil {
				return nil, fmt.Errorf("kv apply: db is nil for CAS")
			}
			var cmd casCommandPayload
			if err := json.Unmarshal(raw[2:], &cmd); err != nil {
				return nil, fmt.Errorf("kv apply: decode cas payload: %w", err)
			}
			if cmd.Key == "" {
				return nil, fmt.Errorf("%w: cas key is empty", virtuallog.ErrInvalidConfig)
			}
			dbKey := makeKVDBKey(cmd.Key)
			curVal, err := db.GetAppend(dbKey, nil)
			curExists := true
			if err != nil {
				if errors.Is(err, treedb.ErrKeyNotFound) {
					curExists = false
					curVal = nil
				} else {
					return nil, err
				}
			}
			matches := curExists == cmd.ExpectedExists && (!cmd.ExpectedExists || bytes.Equal(curVal, cmd.ExpectedValue))
			if !matches {
				return encodeCASResult(false, curExists, curVal), nil
			}
			newVal := cmd.NewValue
			if newVal == nil {
				newVal = []byte{}
			}
			if err := batch.Set(dbKey, newVal); err != nil {
				return nil, err
			}
			return encodeCASResult(true, true, newVal), nil

		case kvOpTxnAppend:
			if db == nil {
				return nil, fmt.Errorf("kv apply: db is nil for txn append")
			}
			var cmd txnAppendCmdPayload
			if err := json.Unmarshal(raw[2:], &cmd); err != nil {
				// Logical decode error: return deterministic rejection response
				// with nil error so committed log replay never wedges.
				return encodeTxnApplyRejection(fmt.Sprintf("decode txn append payload: %v", err)), nil
			}
			out := make([]JepsenTxnAppendOpResponse, len(cmd.Ops))
			lists := make(map[string][]int64)
			dirtyKeys := make(map[string]struct{})
			loadList := func(k string) ([]int64, string, error) {
				if cached, ok := lists[k]; ok {
					return cached, "", nil
				}
				curRaw, gerr := db.GetAppend(makeListDBKey(k), nil)
				if gerr != nil {
					if errors.Is(gerr, treedb.ErrKeyNotFound) {
						lists[k] = nil
						return nil, "", nil
					}
					return nil, "", gerr
				}
				vals, derr := decodeInt64List(curRaw)
				if derr != nil {
					return nil, derr.Error(), nil
				}
				lists[k] = vals
				return vals, "", nil
			}
			for i, op := range cmd.Ops {
				if op.Key == "" || !utf8.ValidString(op.Key) {
					return encodeTxnApplyRejection(fmt.Sprintf("op[%d]: invalid key", i)), nil
				}
				cur, rejectMsg, err := loadList(op.Key)
				if err != nil {
					return nil, err
				}
				if rejectMsg != "" {
					return encodeTxnApplyRejection(rejectMsg), nil
				}
				switch strings.ToLower(strings.TrimSpace(op.Type)) {
				case "r", "read":
					cp := make([]int64, len(cur))
					copy(cp, cur)
					out[i] = JepsenTxnAppendOpResponse{
						Type:   "r",
						Key:    op.Key,
						Result: &cp,
					}
				case "append":
					lists[op.Key] = append(cur, op.Value)
					dirtyKeys[op.Key] = struct{}{}
					v := op.Value
					out[i] = JepsenTxnAppendOpResponse{
						Type:  "append",
						Key:   op.Key,
						Value: &v,
					}
				default:
					return encodeTxnApplyRejection(fmt.Sprintf("unsupported txn op type %q", op.Type)), nil
				}
			}
			sortedDirty := make([]string, 0, len(dirtyKeys))
			for k := range dirtyKeys {
				sortedDirty = append(sortedDirty, k)
			}
			sort.Strings(sortedDirty)
			for _, k := range sortedDirty {
				if err := batch.Set(makeListDBKey(k), encodeInt64List(lists[k])); err != nil {
					return nil, err
				}
			}
			respBytes, err := json.Marshal(txnAppendApplyEnvelope{Ops: out})
			if err != nil {
				return nil, fmt.Errorf("kv apply: marshal txn append response: %w", err)
			}
			return respBytes, nil

		default:
			return nil, fmt.Errorf("%w: unsupported kv op %d", virtuallog.ErrInvalidConfig, raw[1])
		}
	}
}

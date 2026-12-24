// Package sim provides a seeded deterministic simulation and fault-injection
// harness for github.com/tree-db/treedb-distributed.
package sim

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"sync"

	treedb "treedb.dev"
	"treedb.dev/objstore"
	"treedb.dev/replication"
)

// ErrInjectedTransient simulates a transient HTTP 503 object-store failure.
var ErrInjectedTransient = errors.New("sim: injected transient object-store 503 error")

// KVOp is a deterministic key-value operation used to verify linearizable apply
// and idempotency (including non-idempotent append operations).
type KVOp struct {
	Op    string `json:"op"` // "put", "delete", "append"
	Key   string `json:"key"`
	Value string `json:"value,omitempty"`
}

// EncodeKVOp marshals op deterministically as JSON.
func EncodeKVOp(op KVOp) []byte {
	raw, err := json.Marshal(op)
	if err != nil {
		panic(err)
	}
	return raw
}

// NewKVApplyFunc returns a deterministic replication.ApplyFunc executing KVOp
// commands against db inside StateApplier's atomic batch.
func NewKVApplyFunc(db *treedb.DB) replication.ApplyFunc {
	return func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
		var op KVOp
		if err := json.Unmarshal(env.Payload, &op); err != nil {
			return nil, fmt.Errorf("sim: decode kv op: %w", err)
		}
		key := []byte("kv/" + op.Key)
		switch op.Op {
		case "put":
			if err := batch.Set(key, []byte(op.Value)); err != nil {
				return nil, err
			}
			return []byte("ok:" + op.Value), nil
		case "delete":
			if err := batch.Delete(key); err != nil {
				return nil, err
			}
			return []byte("deleted"), nil
		case "append":
			cur, err := db.Get(key)
			if err != nil && !errors.Is(err, treedb.ErrKeyNotFound) {
				return nil, err
			}
			next := string(cur) + op.Value
			if err := batch.Set(key, []byte(next)); err != nil {
				return nil, err
			}
			return []byte(next), nil
		default:
			return nil, fmt.Errorf("sim: unknown kv op %q", op.Op)
		}
	}
}

// KVModel is a sequential reference state machine for verifying linearizable
// execution and zero lost/duplicate writes.
type KVModel struct {
	mu   sync.Mutex
	data map[string]string
}

// NewKVModel creates an empty reference KVModel.
func NewKVModel() *KVModel {
	return &KVModel{data: make(map[string]string)}
}

// Apply transitions the reference model according to op and returns the
// expected deterministic response.
func (m *KVModel) Apply(op KVOp) string {
	m.mu.Lock()
	defer m.mu.Unlock()
	switch op.Op {
	case "put":
		m.data[op.Key] = op.Value
		return "ok:" + op.Value
	case "delete":
		delete(m.data, op.Key)
		return "deleted"
	case "append":
		next := m.data[op.Key] + op.Value
		m.data[op.Key] = next
		return next
	default:
		panic(fmt.Sprintf("sim: unknown kv op %q", op.Op))
	}
}

// VerifyDB asserts that every key in the reference model matches db exactly and
// that no unexpected kv/ keys exist in db.
func (m *KVModel) VerifyDB(db *treedb.DB) error {
	m.mu.Lock()
	expected := make(map[string]string, len(m.data))
	for k, v := range m.data {
		expected[k] = v
	}
	m.mu.Unlock()

	for k, want := range expected {
		got, err := db.Get([]byte("kv/" + k))
		if err != nil {
			return fmt.Errorf("sim verify: key %q missing or error: %w", k, err)
		}
		if string(got) != want {
			return fmt.Errorf("sim verify: key %q = %q, want %q", k, string(got), want)
		}
	}

	it, err := db.Iterator([]byte("kv/"), []byte("kv0"))
	if err != nil {
		return fmt.Errorf("sim verify: iterator: %w", err)
	}
	defer func() { _ = it.Close() }()

	seen := 0
	for ; it.Valid(); it.Next() {
		k := string(it.Key())
		if len(k) < 3 || k[:3] != "kv/" {
			continue
		}
		logicalKey := k[3:]
		want, ok := expected[logicalKey]
		if !ok {
			return fmt.Errorf("sim verify: unexpected extra key %q = %q in DB", logicalKey, string(it.Value()))
		}
		if string(it.Value()) != want {
			return fmt.Errorf("sim verify: key %q = %q, want %q", logicalKey, string(it.Value()), want)
		}
		seen++
	}
	if err := it.Error(); err != nil {
		return fmt.Errorf("sim verify: iterator error: %w", err)
	}
	if seen != len(expected) {
		return fmt.Errorf("sim verify: DB has %d kv/ keys, model expects %d", seen, len(expected))
	}
	return nil
}

// FaultyBackendStats records fault-injection and CAS conflict statistics.
type FaultyBackendStats struct {
	PutIfAbsentCalls        int
	PutIfMatchCalls         int
	Conflict412Count        int
	TransientErrorsInjected int
}

// FaultyBackend wraps *objstore.MemoryBackend to inject deterministic transient
// failures (both pre-write and ambiguous post-write 503s) and track HTTP 412
// ErrPreconditionFailed conflicts.
type FaultyBackend struct {
	inner *objstore.MemoryBackend

	mu                   sync.Mutex
	rng                  *rand.Rand
	failNextPutIfAbsent  int
	failAfterPutIfAbsent int
	failNextPutIfMatch   int
	failAfterPutIfMatch  int
	transientProb        float64
	stats                FaultyBackendStats
}

var (
	_ objstore.Backend              = (*FaultyBackend)(nil)
	_ objstore.VerifiedRangeBackend = (*FaultyBackend)(nil)
	_ objstore.GetWithETagBackend   = (*FaultyBackend)(nil)
	_ objstore.ConditionalBackend   = (*FaultyBackend)(nil)
	_ objstore.DeleteBackend        = (*FaultyBackend)(nil)
	_ objstore.ListBackend          = (*FaultyBackend)(nil)
	_ objstore.StreamingPutBackend  = (*FaultyBackend)(nil)
)

// NewFaultyBackend wraps a fresh objstore.MemoryBackend with deterministic seed.
func NewFaultyBackend(seed int64) *FaultyBackend {
	return &FaultyBackend{
		inner: objstore.NewMemoryBackend(),
		rng:   rand.New(rand.NewSource(seed)),
	}
}

// InjectPutIfAbsentFailures causes the next n PutIfAbsent calls to return
// ErrInjectedTransient before mutating storage (or after mutating when
// failAfterWrite is true, simulating an ambiguous S3 timeout).
func (b *FaultyBackend) InjectPutIfAbsentFailures(n int, failAfterWrite bool) {
	b.mu.Lock()
	if failAfterWrite {
		b.failAfterPutIfAbsent += n
	} else {
		b.failNextPutIfAbsent += n
	}
	b.mu.Unlock()
}

// InjectPutIfMatchFailures causes the next n PutIfMatch calls to return
// ErrInjectedTransient before mutating storage (or after mutating when
// failAfterWrite is true).
func (b *FaultyBackend) InjectPutIfMatchFailures(n int, failAfterWrite bool) {
	b.mu.Lock()
	if failAfterWrite {
		b.failAfterPutIfMatch += n
	} else {
		b.failNextPutIfMatch += n
	}
	b.mu.Unlock()
}

// SetTransientProb configures a deterministic probability of injecting
// ErrInjectedTransient on conditional puts.
func (b *FaultyBackend) SetTransientProb(p float64) {
	b.mu.Lock()
	b.transientProb = p
	b.mu.Unlock()
}

// Stats returns a snapshot of backend counters.
func (b *FaultyBackend) Stats() FaultyBackendStats {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.stats
}

func (b *FaultyBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return b.inner.Put(ctx, key, data, contentType)
}

func (b *FaultyBackend) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}

func (b *FaultyBackend) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, offset, length)
}

func (b *FaultyBackend) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return b.inner.Stat(ctx, key)
}

func (b *FaultyBackend) GetRangeVerified(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return b.inner.GetRangeVerified(ctx, key, offset, length, expectedSize, expectedETag)
}

func (b *FaultyBackend) GetWithETag(ctx context.Context, key string) ([]byte, string, error) {
	return b.inner.GetWithETag(ctx, key)
}

func (b *FaultyBackend) Delete(ctx context.Context, key string) error {
	return b.inner.Delete(ctx, key)
}

func (b *FaultyBackend) List(ctx context.Context, prefix, cursor string, maxKeys int) (objstore.ListPage, error) {
	return b.inner.List(ctx, prefix, cursor, maxKeys)
}

func (b *FaultyBackend) PutReader(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return b.inner.PutReader(ctx, key, r, size, contentType)
}

func (b *FaultyBackend) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	b.mu.Lock()
	b.stats.PutIfAbsentCalls++
	if b.failNextPutIfAbsent > 0 {
		b.failNextPutIfAbsent--
		b.stats.TransientErrorsInjected++
		b.mu.Unlock()
		return "", ErrInjectedTransient
	}
	failAfter := false
	if b.failAfterPutIfAbsent > 0 {
		b.failAfterPutIfAbsent--
		failAfter = true
	} else if b.transientProb > 0 && b.rng.Float64() < b.transientProb {
		b.stats.TransientErrorsInjected++
		b.mu.Unlock()
		return "", ErrInjectedTransient
	}
	b.mu.Unlock()

	etag, err := b.inner.PutIfAbsent(ctx, key, data, contentType)
	if errors.Is(err, objstore.ErrPreconditionFailed) {
		b.mu.Lock()
		b.stats.Conflict412Count++
		b.mu.Unlock()
		return "", err
	}
	if err == nil && failAfter {
		b.mu.Lock()
		b.stats.TransientErrorsInjected++
		b.mu.Unlock()
		return "", ErrInjectedTransient
	}
	return etag, err
}

func (b *FaultyBackend) PutIfMatch(ctx context.Context, key string, data []byte, contentType, expectedETag string) (string, error) {
	b.mu.Lock()
	b.stats.PutIfMatchCalls++
	if b.failNextPutIfMatch > 0 {
		b.failNextPutIfMatch--
		b.stats.TransientErrorsInjected++
		b.mu.Unlock()
		return "", ErrInjectedTransient
	}
	failAfter := false
	if b.failAfterPutIfMatch > 0 {
		b.failAfterPutIfMatch--
		failAfter = true
	} else if b.transientProb > 0 && b.rng.Float64() < b.transientProb {
		b.stats.TransientErrorsInjected++
		b.mu.Unlock()
		return "", ErrInjectedTransient
	}
	b.mu.Unlock()

	etag, err := b.inner.PutIfMatch(ctx, key, data, contentType, expectedETag)
	if errors.Is(err, objstore.ErrPreconditionFailed) {
		b.mu.Lock()
		b.stats.Conflict412Count++
		b.mu.Unlock()
		return "", err
	}
	if err == nil && failAfter {
		b.mu.Lock()
		b.stats.TransientErrorsInjected++
		b.mu.Unlock()
		return "", ErrInjectedTransient
	}
	return etag, err
}

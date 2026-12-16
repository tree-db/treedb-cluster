// Package safekeeper implements the primary Hot 3-AZ OLTP Loglet backed by a
// disaggregated WAL-only go.etcd.io/raft/v3 Safekeeper quorum.
package safekeeper

import (
	"context"
	"math/rand"
	"sync"

	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// MessageHandler delivers an inbound Raft message to a local Safekeeper node.
type MessageHandler func(ctx context.Context, msg *raftpb.Message) error

// Transport routes Raft protocol messages between Safekeeper nodes.
type Transport interface {
	Register(nodeID uint64, handler MessageHandler)
	Unregister(nodeID uint64)
	Send(ctx context.Context, msg *raftpb.Message) error
}

// ScopedTransportProvider is optionally implemented by Transport backends
// (such as MemoryTransport and transport/tcp.TCPTransport) that multiplex
// multiple Raft groups over one shared Transport instance.
type ScopedTransportProvider interface {
	ScopedTransport(groupKey string) Transport
}

// TransportStats tracks message routing and fault-injection counts.
type TransportStats struct {
	Sent      uint64
	Delivered uint64
	Dropped   uint64
	Reordered uint64
}

type memHandlerKey struct {
	groupKey string
	nodeID   uint64
}

type memReorderItem struct {
	groupKey string
	msg      *raftpb.Message
}

// MemoryTransport is a deterministic, thread-safe in-memory Transport with
// fault-injection hooks for network partitions, node isolation, seeded message
// drops, and seeded message reordering. It also implements
// ScopedTransportProvider so multiple Raft groups can share one transport.
type MemoryTransport struct {
	mu       sync.Mutex
	handlers map[memHandlerKey]MessageHandler

	isolated map[uint64]bool
	groupA   map[uint64]bool
	groupB   map[uint64]bool

	dropRate float64
	dropPred func(*raftpb.Message) bool
	reorder  bool
	maxBuf   int
	reorderQ []memReorderItem
	rng      *rand.Rand
	stats    TransportStats
}

var (
	_ Transport               = (*MemoryTransport)(nil)
	_ ScopedTransportProvider = (*MemoryTransport)(nil)
)

// NewMemoryTransport constructs a MemoryTransport with a deterministic PRNG seed.
func NewMemoryTransport(seed int64) *MemoryTransport {
	return &MemoryTransport{
		handlers: make(map[memHandlerKey]MessageHandler),
		isolated: make(map[uint64]bool),
		groupA:   make(map[uint64]bool),
		groupB:   make(map[uint64]bool),
		rng:      rand.New(rand.NewSource(seed)),
	}
}

// ScopedTransport returns a Transport view multiplexed onto t for groupKey.
func (t *MemoryTransport) ScopedTransport(groupKey string) Transport {
	return &scopedMemoryTransport{
		parent:   t,
		groupKey: groupKey,
	}
}

type scopedMemoryTransport struct {
	parent   *MemoryTransport
	groupKey string
}

var _ Transport = (*scopedMemoryTransport)(nil)

func (s *scopedMemoryTransport) Register(nodeID uint64, handler MessageHandler) {
	s.parent.registerScoped(s.groupKey, nodeID, handler)
}

func (s *scopedMemoryTransport) Unregister(nodeID uint64) {
	s.parent.unregisterScoped(s.groupKey, nodeID)
}

func (s *scopedMemoryTransport) Send(ctx context.Context, msg *raftpb.Message) error {
	return s.parent.sendScoped(ctx, s.groupKey, msg)
}

// Register binds nodeID to handler on the default (unscoped) group.
func (t *MemoryTransport) Register(nodeID uint64, handler MessageHandler) {
	t.registerScoped("", nodeID, handler)
}

// Unregister removes nodeID from routing on the default (unscoped) group.
func (t *MemoryTransport) Unregister(nodeID uint64) {
	t.unregisterScoped("", nodeID)
}

func (t *MemoryTransport) registerScoped(groupKey string, nodeID uint64, handler MessageHandler) {
	t.mu.Lock()
	t.handlers[memHandlerKey{groupKey: groupKey, nodeID: nodeID}] = handler
	t.mu.Unlock()
}

func (t *MemoryTransport) unregisterScoped(groupKey string, nodeID uint64) {
	t.mu.Lock()
	delete(t.handlers, memHandlerKey{groupKey: groupKey, nodeID: nodeID})
	t.mu.Unlock()
}

// Isolate disconnects nodeID from all other nodes (drops traffic in both directions).
func (t *MemoryTransport) Isolate(nodeID uint64) {
	t.mu.Lock()
	t.isolated[nodeID] = true
	t.mu.Unlock()
}

// Partition splits groupA and groupB so messages crossing between them are dropped.
func (t *MemoryTransport) Partition(groupA, groupB []uint64) {
	t.mu.Lock()
	clear(t.groupA)
	clear(t.groupB)
	for _, id := range groupA {
		t.groupA[id] = true
	}
	for _, id := range groupB {
		t.groupB[id] = true
	}
	t.mu.Unlock()
}

// SetDropRate configures a deterministic message drop probability in [0, 1].
func (t *MemoryTransport) SetDropRate(rate float64) {
	t.mu.Lock()
	if rate < 0 {
		rate = 0
	}
	if rate > 1 {
		rate = 1
	}
	t.dropRate = rate
	t.mu.Unlock()
}

// SetDropPredicate installs an optional custom drop predicate.
func (t *MemoryTransport) SetDropPredicate(fn func(*raftpb.Message) bool) {
	t.mu.Lock()
	t.dropPred = fn
	t.mu.Unlock()
}

// SetReorder enables or disables deterministic message buffering and shuffling.
func (t *MemoryTransport) SetReorder(enabled bool, maxBuffer int) {
	t.mu.Lock()
	t.reorder = enabled
	if maxBuffer <= 0 {
		maxBuffer = 8
	}
	t.maxBuf = maxBuffer
	var flush []memReorderItem
	if !enabled && len(t.reorderQ) > 0 {
		flush = t.reorderQ
		t.reorderQ = nil
	}
	t.mu.Unlock()

	for _, item := range flush {
		t.deliverNow(context.Background(), item.groupKey, item.msg)
	}
}

// FlushReordered delivers all buffered reordered messages in deterministic
// shuffled order.
func (t *MemoryTransport) FlushReordered(ctx context.Context) {
	t.mu.Lock()
	if len(t.reorderQ) == 0 {
		t.mu.Unlock()
		return
	}
	batch := t.reorderQ
	t.reorderQ = nil
	t.shuffleLocked(batch)
	t.mu.Unlock()

	for _, item := range batch {
		t.deliverNow(ctx, item.groupKey, item.msg)
	}
}

// Heal clears all isolation, partition, drop, and reorder faults and flushes
// any buffered reordered messages.
func (t *MemoryTransport) Heal() {
	t.mu.Lock()
	clear(t.isolated)
	clear(t.groupA)
	clear(t.groupB)
	t.dropRate = 0
	t.dropPred = nil
	t.reorder = false
	flush := t.reorderQ
	t.reorderQ = nil
	t.mu.Unlock()

	for _, item := range flush {
		t.deliverNow(context.Background(), item.groupKey, item.msg)
	}
}

// Stats returns a snapshot of transport counters.
func (t *MemoryTransport) Stats() TransportStats {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.stats
}

// Send routes msg to its destination node on the default (unscoped) group
// after applying configured faults.
func (t *MemoryTransport) Send(ctx context.Context, msg *raftpb.Message) error {
	return t.sendScoped(ctx, "", msg)
}

func (t *MemoryTransport) sendScoped(ctx context.Context, groupKey string, msg *raftpb.Message) error {
	if msg == nil {
		return nil
	}
	cloned, ok := proto.Clone(msg).(*raftpb.Message)
	if !ok {
		return nil
	}

	t.mu.Lock()
	t.stats.Sent++
	from := cloned.GetFrom()
	to := cloned.GetTo()

	if t.isBlockedLocked(from, to) {
		t.stats.Dropped++
		t.mu.Unlock()
		return nil
	}
	if t.dropPred != nil && t.dropPred(cloned) {
		t.stats.Dropped++
		t.mu.Unlock()
		return nil
	}
	if t.dropRate > 0 && t.rng.Float64() < t.dropRate {
		t.stats.Dropped++
		t.mu.Unlock()
		return nil
	}

	if t.reorder {
		t.reorderQ = append(t.reorderQ, memReorderItem{groupKey: groupKey, msg: cloned})
		t.stats.Reordered++
		if len(t.reorderQ) < t.maxBuf {
			t.mu.Unlock()
			return nil
		}
		batch := t.reorderQ
		t.reorderQ = nil
		t.shuffleLocked(batch)
		t.mu.Unlock()
		for _, item := range batch {
			t.deliverNow(ctx, item.groupKey, item.msg)
		}
		return nil
	}
	handler := t.handlers[memHandlerKey{groupKey: groupKey, nodeID: to}]
	if handler == nil {
		t.stats.Dropped++
		t.mu.Unlock()
		return nil
	}
	t.stats.Delivered++
	t.mu.Unlock()

	return handler(ctx, cloned)
}

func (t *MemoryTransport) deliverNow(ctx context.Context, groupKey string, msg *raftpb.Message) {
	if msg == nil {
		return
	}
	t.mu.Lock()
	from := msg.GetFrom()
	to := msg.GetTo()
	if t.isBlockedLocked(from, to) {
		t.stats.Dropped++
		t.mu.Unlock()
		return
	}
	handler := t.handlers[memHandlerKey{groupKey: groupKey, nodeID: to}]
	if handler == nil {
		t.stats.Dropped++
		t.mu.Unlock()
		return
	}
	t.stats.Delivered++
	t.mu.Unlock()

	_ = handler(ctx, msg)
}

func (t *MemoryTransport) isBlockedLocked(from, to uint64) bool {
	if from == to {
		return false
	}
	if t.isolated[from] || t.isolated[to] {
		return true
	}
	if (t.groupA[from] && t.groupB[to]) || (t.groupB[from] && t.groupA[to]) {
		return true
	}
	return false
}

func (t *MemoryTransport) shuffleLocked(items []memReorderItem) {
	for i := len(items) - 1; i > 0; i-- {
		j := t.rng.Intn(i + 1)
		items[i], items[j] = items[j], items[i]
	}
}

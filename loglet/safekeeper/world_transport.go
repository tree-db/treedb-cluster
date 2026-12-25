package safekeeper

import (
	"context"
	"math/rand/v2"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// WorldTransport is a go-dst-kit World-native in-memory Transport (using
// dst.Mutex, w.Go, and a seeded PRNG) supporting deterministic message delays,
// reordering, and node isolation for deterministic simulation tests.
type WorldTransport struct {
	w        *dst.World
	mu       dst.Mutex
	rng      *rand.Rand
	handlers map[uint64]MessageHandler
	isolated map[uint64]bool
	maxDelay time.Duration
	reorder  bool
	queue    []*raftpb.Message
}

var _ Transport = (*WorldTransport)(nil)

// NewWorldTransport constructs a deterministic World-native Transport.
func NewWorldTransport(w *dst.World, seed uint64, maxDelay time.Duration) *WorldTransport {
	return &WorldTransport{
		w:        dst.Or(w),
		rng:      rand.New(rand.NewPCG(seed, 0x5AFE713E)),
		handlers: make(map[uint64]MessageHandler),
		isolated: make(map[uint64]bool),
		maxDelay: maxDelay,
	}
}

// Register binds nodeID to handler.
func (t *WorldTransport) Register(nodeID uint64, handler MessageHandler) {
	t.mu.Lock()
	t.handlers[nodeID] = handler
	t.mu.Unlock()
}

// Unregister removes nodeID from routing.
func (t *WorldTransport) Unregister(nodeID uint64) {
	t.mu.Lock()
	delete(t.handlers, nodeID)
	t.mu.Unlock()
}

// Isolate disconnects nodeID from all peers.
func (t *WorldTransport) Isolate(nodeID uint64) {
	t.mu.Lock()
	t.isolated[nodeID] = true
	t.mu.Unlock()
}

// Heal clears all node isolation faults.
func (t *WorldTransport) Heal() {
	t.mu.Lock()
	clear(t.isolated)
	t.mu.Unlock()
}

// SetReorder enables buffering or disables and flushes buffered messages in
// deterministic shuffled order.
func (t *WorldTransport) SetReorder(enabled bool) {
	t.mu.Lock()
	t.reorder = enabled
	var flush []*raftpb.Message
	if !enabled && len(t.queue) > 0 {
		flush = t.queue
		t.queue = nil
		for i := len(flush) - 1; i > 0; i-- {
			j := t.rng.IntN(i + 1)
			flush[i], flush[j] = flush[j], flush[i]
		}
	}
	t.mu.Unlock()
	for _, m := range flush {
		t.deliver(m)
	}
}

// Send delivers msg according to isolation, reordering, and delay rules.
func (t *WorldTransport) Send(_ context.Context, msg *raftpb.Message) error {
	if msg == nil {
		return nil
	}
	cloned, _ := proto.Clone(msg).(*raftpb.Message)
	if cloned == nil {
		return nil
	}
	t.mu.Lock()
	if t.isolated[cloned.GetFrom()] || t.isolated[cloned.GetTo()] {
		t.mu.Unlock()
		return nil
	}
	if t.reorder && len(t.queue) < 16 {
		t.queue = append(t.queue, cloned)
		t.mu.Unlock()
		return nil
	}
	delay := time.Duration(0)
	if t.maxDelay > 0 {
		delay = time.Duration(t.rng.Int64N(int64(t.maxDelay) + 1))
	}
	h := t.handlers[cloned.GetTo()]
	t.mu.Unlock()
	if h == nil {
		return nil
	}
	if delay > 0 {
		t.w.Go(func() {
			t.w.Sleep(delay)
			t.deliver(cloned)
		})
		return nil
	}
	return h(context.Background(), cloned)
}

func (t *WorldTransport) deliver(msg *raftpb.Message) {
	t.mu.Lock()
	if t.isolated[msg.GetFrom()] || t.isolated[msg.GetTo()] {
		t.mu.Unlock()
		return
	}
	h := t.handlers[msg.GetTo()]
	t.mu.Unlock()
	if h != nil {
		_ = h(context.Background(), msg)
	}
}

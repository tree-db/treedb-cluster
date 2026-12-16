package safekeeper

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tree-db/treedb-cluster/virtuallog"
)

const (
	defaultEngineMaxWorkers = 8
	defaultEngineInboxSize  = 4096
)

// EngineConfig configures a shared multi-partition Safekeeper Engine hosting
// one local Raft node ID with a bounded worker pool, a single shared tick loop,
// and optional shared GroupWALStore and Transport.
type EngineConfig struct {
	// LocalNodeID is the Raft member ID hosted by this Engine (must be >= 1).
	LocalNodeID uint64

	// Workers sets the bounded worker-pool size shared across all hosted Raft
	// groups. Defaults to min(8, max(1, runtime.GOMAXPROCS(0))).
	Workers int

	// TickInterval sets the shared Raft tick period for all hosted groups.
	// Defaults to 10ms.
	TickInterval time.Duration

	// WALStore optionally provides a shared GroupWALStore for all groups opened
	// on this Engine (each group attaches via WALStore.ForGroup(groupKey)).
	WALStore *GroupWALStore

	// Transport optionally provides a shared Transport (typically a
	// ScopedTransportProvider such as *MemoryTransport or *tcp.TCPTransport).
	Transport Transport
}

type engineAttachment struct {
	loglet  *Loglet
	nodeID  uint64
	binding *skNodeBinding
}

// Engine hosts arbitrary numbers of Safekeeper Loglet Raft groups for a single
// LocalNodeID on one bounded worker pool, one shared tick loop, and an optional
// shared GroupWALStore (O(workers) goroutines and O(1) WAL file descriptors
// regardless of partition count).
type Engine struct {
	localNodeID  uint64
	workers      int
	tickInterval time.Duration
	walStore     *GroupWALStore
	transport    Transport

	node *skNode

	mu       sync.Mutex
	attached map[string]engineAttachment
	closed   atomic.Bool
}

// NewEngine creates and starts a shared multi-partition Safekeeper Engine.
func NewEngine(cfg EngineConfig) (*Engine, error) {
	if cfg.LocalNodeID == 0 {
		return nil, fmt.Errorf("%w: engine LocalNodeID must be >= 1", virtuallog.ErrInvalidConfig)
	}
	if cfg.Transport != nil {
		if _, ok := cfg.Transport.(ScopedTransportProvider); !ok {
			return nil, fmt.Errorf("%w: shared Engine Transport must implement ScopedTransportProvider", virtuallog.ErrInvalidConfig)
		}
	}
	workers := cfg.Workers
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
		if workers <= 0 {
			workers = 1
		}
		if workers > defaultEngineMaxWorkers {
			workers = defaultEngineMaxWorkers
		}
	}
	tickInterval := cfg.TickInterval
	if tickInterval <= 0 {
		tickInterval = 10 * time.Millisecond
	}

	node := newSKNode(cfg.LocalNodeID, workers, defaultEngineInboxSize, tickInterval)
	return &Engine{
		localNodeID:  cfg.LocalNodeID,
		workers:      workers,
		tickInterval: tickInterval,
		walStore:     cfg.WALStore,
		transport:    cfg.Transport,
		node:         node,
		attached:     make(map[string]engineAttachment),
	}, nil
}

// LocalNodeID returns the Raft member ID hosted by this Engine.
func (e *Engine) LocalNodeID() uint64 {
	return e.localNodeID
}

// Workers returns the bounded worker-pool size of this Engine.
func (e *Engine) Workers() int {
	return e.workers
}

// GroupCount returns the number of Safekeeper Raft groups currently attached
// to this Engine.
func (e *Engine) GroupCount() int {
	e.mu.Lock()
	n := len(e.attached)
	e.mu.Unlock()
	return n
}

// OpenLoglet opens and attaches a Loglet for (cfg.PartitionID, cfg.Epoch) onto
// this shared Engine in single-node mode (LocalNodeID == e.LocalNodeID()).
func (e *Engine) OpenLoglet(ctx context.Context, cfg Config) (*Loglet, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if e.closed.Load() {
		return nil, virtuallog.ErrClosed
	}
	if cfg.LocalNodeID != 0 && cfg.LocalNodeID != e.localNodeID {
		return nil, fmt.Errorf("%w: config LocalNodeID %d does not match engine LocalNodeID %d",
			virtuallog.ErrInvalidConfig, cfg.LocalNodeID, e.localNodeID)
	}
	if cfg.Engine != nil && cfg.Engine != e {
		return nil, fmt.Errorf("%w: config already bound to a different Engine", virtuallog.ErrInvalidConfig)
	}
	if len(cfg.Engines) > 0 {
		return nil, fmt.Errorf("%w: cannot combine Engine.OpenLoglet with Config.Engines", virtuallog.ErrInvalidConfig)
	}
	cfg.Engine = e
	cfg.LocalNodeID = e.localNodeID
	return newClusterLoglet(ctx, cfg)
}

// Close shuts down the Engine's shared worker pool and tick loop cleanly with
// zero goroutine leaks. Any attached groups are detached and loglets with no
// remaining live local nodes are closed so in-flight Append, Seal, WaitLeader,
// ReadRange, and Watermark callers unblock immediately with
// virtuallog.ErrClosed. Caller-supplied WALStore and Transport instances are
// not closed by Engine.Close.
func (e *Engine) Close() error {
	e.mu.Lock()
	if e.closed.Swap(true) {
		e.mu.Unlock()
		return nil
	}
	attachments := make([]engineAttachment, 0, len(e.attached))
	for k, att := range e.attached {
		attachments = append(attachments, att)
		delete(e.attached, k)
	}
	e.mu.Unlock()

	e.node.stop()

	for _, att := range attachments {
		if att.loglet != nil {
			att.loglet.detachClosedEngine(att.nodeID, att.binding)
		}
	}
	return nil
}

func (e *Engine) attachGroup(ctx context.Context, g *skGroup, registerTransport func()) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	e.mu.Lock()
	if e.closed.Load() {
		e.mu.Unlock()
		return virtuallog.ErrClosed
	}
	e.mu.Unlock()

	errCh := make(chan error, 1)
	if !e.node.enqueue(skCmd{
		kind:     skCmdAddGroup,
		groupKey: g.key,
		group:    g,
		addErrCh: errCh,
	}) {
		return virtuallog.ErrClosed
	}

	var addErr error
	select {
	case addErr = <-errCh:
	case <-e.node.doneCh:
		return virtuallog.ErrClosed
	case <-ctx.Done():
		// Wait for the enqueued add command to settle so we never leave an
		// orphaned group inside the worker if it succeeded concurrently.
		select {
		case settledErr := <-errCh:
			if settledErr == nil {
				e.detachGroup(g.key)
			}
		case <-e.node.doneCh:
		}
		return ctx.Err()
	}
	if addErr != nil {
		return addErr
	}

	e.mu.Lock()
	if e.closed.Load() {
		e.mu.Unlock()
		return virtuallog.ErrClosed
	}
	if err := ctx.Err(); err != nil {
		e.mu.Unlock()
		e.detachGroup(g.key)
		return err
	}
	if registerTransport != nil {
		registerTransport()
	}
	e.attached[g.key] = engineAttachment{
		loglet:  g.loglet,
		nodeID:  g.nodeID,
		binding: g.binding,
	}
	e.mu.Unlock()
	return nil
}

func (e *Engine) detachGroup(groupKey string) {
	e.mu.Lock()
	delete(e.attached, groupKey)
	e.mu.Unlock()

	doneCh := make(chan struct{})
	if !e.node.enqueue(skCmd{
		kind:         skCmdRemoveGroup,
		groupKey:     groupKey,
		removeDoneCh: doneCh,
	}) {
		return
	}
	select {
	case <-doneCh:
	case <-e.node.doneCh:
	}
}

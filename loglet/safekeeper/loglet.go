package safekeeper

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"treedb.dev/replication"

	"github.com/tree-db/treedb-cluster/virtuallog"
)

// Config configures a disaggregated WAL-only Safekeeper Loglet quorum.
type Config struct {
	PartitionID string
	Epoch       uint64

	// NodeIDs lists the Raft member IDs in the Safekeeper quorum.
	// Defaults to []uint64{1, 2, 3}.
	NodeIDs []uint64

	// LocalNodeID, when non-zero, starts ONLY that single Raft member locally
	// (while keeping all NodeIDs as Raft voting peers), enabling multi-process
	// Safekeeper deployments where peer nodes run in separate OS processes
	// communicating via Transport. When 0, all NodeIDs run locally in-process.
	LocalNodeID uint64

	// WorkerCount sets the sharded worker-pool size per Safekeeper node.
	// Defaults to 2.
	WorkerCount int

	// TickInterval controls how often active (non-quiescent) Raft groups tick.
	// Defaults to 10ms.
	TickInterval time.Duration

	// ElectionTick and HeartbeatTick configure go.etcd.io/raft/v3 timeouts.
	// Defaults to ElectionTick=10 and HeartbeatTick=1.
	ElectionTick  int
	HeartbeatTick int

	// QuiesceIdleTicks configures how many idle ticks must elapse before a
	// caught-up Raft group enters quiescence (skipping ticks until woken).
	// Defaults to ElectionTick * 3; set < 0 to disable quiescence.
	QuiesceIdleTicks int

	// Transport routes Raft messages between Safekeeper nodes.
	// Defaults to NewMemoryTransport(1).
	Transport Transport

	// WALFactory optionally provides a custom durable WALStore per nodeID.
	// Defaults to NewMemoryWALStore().
	WALFactory func(nodeID uint64) WALStore
}

type discardRaftLogger struct{}

func (discardRaftLogger) Debug(...interface{})          {}
func (discardRaftLogger) Debugf(string, ...interface{}) {}
func (discardRaftLogger) Error(...interface{})          {}
func (discardRaftLogger) Errorf(string, ...interface{}) {}
func (discardRaftLogger) Info(...interface{})           {}
func (discardRaftLogger) Infof(string, ...interface{})  {}
func (discardRaftLogger) Warning(...interface{})        {}
func (discardRaftLogger) Warningf(string, ...interface{}) {
}
func (discardRaftLogger) Fatal(v ...interface{})            { panic(fmt.Sprint(v...)) }
func (discardRaftLogger) Fatalf(f string, v ...interface{}) { panic(fmt.Sprintf(f, v...)) }
func (discardRaftLogger) Panic(v ...interface{})            { panic(fmt.Sprint(v...)) }
func (discardRaftLogger) Panicf(f string, v ...interface{}) { panic(fmt.Sprintf(f, v...)) }

type propOutcome struct {
	wm  replication.Watermark
	err error
}

type propWaiter struct {
	once   sync.Once
	ch     chan propOutcome
	isSeal bool
}

func (w *propWaiter) resolve(out propOutcome) {
	w.once.Do(func() {
		w.ch <- out
	})
}

type readIndexReply struct {
	index uint64
	err   error
}

type readRangeReply struct {
	records []virtuallog.Record
	err     error
}

type wmReply struct {
	wm               replication.Watermark
	commitIndex      uint64
	sealed           bool
	sealBarrierIndex uint64
	err              error
}

type deferredNotification struct {
	propID uint64
	out    propOutcome
	isSeal bool
}

type applySummary struct {
	notifications    []deferredNotification
	sealed           bool
	sealBarrierIndex uint64
	sealedCmdIndex   uint64
}

type skCmdKind uint8

const (
	skCmdStep skCmdKind = iota + 1
	skCmdPropose
	skCmdReadIndex
	skCmdReadRange
	skCmdWatermark
	skCmdWake
	skCmdCampaign
	skCmdCompact
	skCmdCancelRead
)

type readCtxKey [16]byte

type skCmd struct {
	kind         skCmdKind
	groupKey     string
	msg          *raftpb.Message
	data         []byte
	fromIndex    uint64
	limit        int
	readCtx      readCtxKey
	compactIndex uint64
	propErrCh    chan error
	readIdxCh    chan readIndexReply
	rangeCh      chan readRangeReply
	wmCh         chan wmReply
	compactErrCh chan error
}

type pendingRead struct {
	ch        chan readIndexReply
	leadID    uint64
	readIndex uint64
	ready     bool
}

const (
	safekeeperSnapshotMetaVersion uint32 = 1
	storageScanBatchBytes         uint64 = 64 << 20
	maxCompactedSeenProps         int    = 65536
)

type snapshotPropOutcome struct {
	PropID uint64 `json:"prop_id"`
	Term   uint64 `json:"term"`
	Index  uint64 `json:"index"`
}

type safekeeperSnapshotMeta struct {
	Version          uint32                `json:"v"`
	PartitionID      string                `json:"partition_id"`
	Epoch            uint64                `json:"epoch"`
	LastCmdWM        replication.Watermark `json:"last_cmd_wm"`
	Sealed           bool                  `json:"sealed"`
	SealBarrierIndex uint64                `json:"seal_barrier_index"`
	SeenProps        []uint64              `json:"seen_props,omitempty"`
	SeenOutcomes     []snapshotPropOutcome `json:"seen_outcomes,omitempty"`
}

// sortedPropOutcomes returns bounded proposal deduplication metadata for a
// snapshot. When outcomes carry watermark indices (all current proposals),
// SeenProps is omitted to avoid duplicating proposal IDs in serialized JSON.
// Any proposal ID present in pinned (active in-flight waiters or retained
// Raft suffix entries) is NEVER evicted; remaining capacity up to
// maxCompactedSeenProps retains the most recent entries ordered by Raft Index.
func sortedPropOutcomes(seen map[uint64]replication.Watermark, pinned map[uint64]struct{}) ([]uint64, []snapshotPropOutcome) {
	if len(seen) == 0 {
		return nil, nil
	}
	var pinnedOutcomes []snapshotPropOutcome
	var unpinnedOutcomes []snapshotPropOutcome
	var pinnedLegacy []uint64
	var unpinnedLegacy []uint64
	for id, wm := range seen {
		_, isPinned := pinned[id]
		if wm.Index > 0 {
			po := snapshotPropOutcome{
				PropID: id,
				Term:   wm.Term,
				Index:  wm.Index,
			}
			if isPinned {
				pinnedOutcomes = append(pinnedOutcomes, po)
			} else {
				unpinnedOutcomes = append(unpinnedOutcomes, po)
			}
		} else if isPinned {
			pinnedLegacy = append(pinnedLegacy, id)
		} else {
			unpinnedLegacy = append(unpinnedLegacy, id)
		}
	}

	budget := maxCompactedSeenProps - len(pinnedOutcomes) - len(pinnedLegacy)
	if budget < 0 {
		budget = 0
	}
	if len(unpinnedOutcomes) > budget {
		// Retain the most recent unpinned entries by Raft Index.
		slices.SortFunc(unpinnedOutcomes, func(a, b snapshotPropOutcome) int {
			if a.Index != b.Index {
				if a.Index > b.Index {
					return -1
				}
				return 1
			}
			if a.PropID > b.PropID {
				return -1
			}
			if a.PropID < b.PropID {
				return 1
			}
			return 0
		})
		unpinnedOutcomes = unpinnedOutcomes[:budget]
	}
	outcomes := make([]snapshotPropOutcome, 0, len(pinnedOutcomes)+len(unpinnedOutcomes))
	outcomes = append(outcomes, pinnedOutcomes...)
	outcomes = append(outcomes, unpinnedOutcomes...)
	if len(outcomes) > 0 {
		slices.SortFunc(outcomes, func(a, b snapshotPropOutcome) int {
			if a.PropID < b.PropID {
				return -1
			}
			if a.PropID > b.PropID {
				return 1
			}
			return 0
		})
	}

	remLegacy := budget - len(unpinnedOutcomes)
	if remLegacy < 0 {
		remLegacy = 0
	}
	if len(unpinnedLegacy) > remLegacy {
		slices.Sort(unpinnedLegacy)
		unpinnedLegacy = unpinnedLegacy[len(unpinnedLegacy)-remLegacy:]
	}
	var legacyOnly []uint64
	if len(pinnedLegacy) > 0 || len(unpinnedLegacy) > 0 {
		legacyOnly = make([]uint64, 0, len(pinnedLegacy)+len(unpinnedLegacy))
		legacyOnly = append(legacyOnly, pinnedLegacy...)
		legacyOnly = append(legacyOnly, unpinnedLegacy...)
		slices.Sort(legacyOnly)
	}
	return legacyOnly, outcomes
}

func propOutcomeMap(meta safekeeperSnapshotMeta, partitionID string, epoch uint64) map[uint64]replication.Watermark {
	n := len(meta.SeenProps)
	if len(meta.SeenOutcomes) > n {
		n = len(meta.SeenOutcomes)
	}
	out := make(map[uint64]replication.Watermark, n)
	for _, id := range meta.SeenProps {
		out[id] = replication.Watermark{}
	}
	for _, po := range meta.SeenOutcomes {
		out[po.PropID] = replication.Watermark{
			PartitionID: partitionID,
			Epoch:       epoch,
			Term:        po.Term,
			Index:       po.Index,
		}
	}
	return out
}

func clonePropOutcomeMap(src map[uint64]replication.Watermark) map[uint64]replication.Watermark {
	out := make(map[uint64]replication.Watermark, len(src))
	for id, wm := range src {
		out[id] = wm
	}
	return out
}

func encodeSnapshotMeta(meta safekeeperSnapshotMeta) ([]byte, error) {
	meta.Version = safekeeperSnapshotMetaVersion
	if len(meta.SeenProps) > 0 {
		dedup := append([]uint64(nil), meta.SeenProps...)
		slices.Sort(dedup)
		meta.SeenProps = slices.Compact(dedup)
	}
	if len(meta.SeenOutcomes) > 0 {
		dedup := append([]snapshotPropOutcome(nil), meta.SeenOutcomes...)
		slices.SortFunc(dedup, func(a, b snapshotPropOutcome) int {
			if a.PropID < b.PropID {
				return -1
			}
			if a.PropID > b.PropID {
				return 1
			}
			return 0
		})
		meta.SeenOutcomes = slices.CompactFunc(dedup, func(a, b snapshotPropOutcome) bool {
			return a.PropID == b.PropID
		})
	}
	raw, err := json.Marshal(meta)
	if err != nil {
		return nil, fmt.Errorf("safekeeper: marshal snapshot metadata: %w", err)
	}
	return raw, nil
}

func decodeSnapshotMeta(data []byte) (safekeeperSnapshotMeta, error) {
	if len(data) == 0 {
		return safekeeperSnapshotMeta{}, nil
	}
	var meta safekeeperSnapshotMeta
	if err := json.Unmarshal(data, &meta); err != nil {
		return safekeeperSnapshotMeta{}, fmt.Errorf("safekeeper: unmarshal snapshot metadata: %w", err)
	}
	if meta.Version != safekeeperSnapshotMetaVersion {
		return safekeeperSnapshotMeta{}, fmt.Errorf("safekeeper: unsupported snapshot metadata version %d", meta.Version)
	}
	return meta, nil
}

func (l *Loglet) validateSnapshotMeta(meta safekeeperSnapshotMeta) error {
	if meta.Version == 0 {
		return nil
	}
	if meta.PartitionID != l.partitionID || meta.Epoch != l.epoch {
		return fmt.Errorf("%w: snapshot metadata has (%q, epoch %d), want (%q, epoch %d)",
			virtuallog.ErrFenced, meta.PartitionID, meta.Epoch, l.partitionID, l.epoch)
	}
	return nil
}

type skGroup struct {
	key                string
	nodeID             uint64
	partitionID        string
	epoch              uint64
	rn                 *raft.RawNode
	storage            *raft.MemoryStorage
	wal                WALStore
	confState          *raftpb.ConfState
	snapMeta           safekeeperSnapshotMeta
	appliedIndex       uint64
	commitIndex        uint64
	sealed             bool
	sealBarrierIndex   uint64
	lastCmdWM          replication.Watermark
	compactedSeenProps map[uint64]replication.Watermark
	seenProps          map[uint64]replication.Watermark
	idleTicks          int
	quiescent          bool
	walErr             error
	pendingReads       map[readCtxKey]*pendingRead
}

type skWorker struct {
	node     *skNode
	shardIdx int
	inbox    chan skCmd
	groups   map[string]*skGroup
	stopCh   chan struct{}
	doneCh   chan struct{}
}

type skNode struct {
	loglet *Loglet
	id     uint64
	wal    WALStore

	mu      sync.Mutex
	stopped bool
	workers []*skWorker
	doneCh  chan struct{}

	isLeader     atomic.Bool
	leadID       atomic.Uint64
	quiescent    atomic.Bool
	commitIndex  atomic.Uint64
	appliedIndex atomic.Uint64
}

// Loglet implements virtuallog.Loglet over a disaggregated WAL-only
// go.etcd.io/raft/v3 Safekeeper quorum.
type Loglet struct {
	partitionID      string
	epoch            uint64
	groupKey         string
	nodeIDs          []uint64
	localNodeID      uint64
	peers            []raft.Peer
	workerCount      int
	tickInterval     time.Duration
	electionTick     int
	heartbeatTick    int
	quiesceIdleTicks int
	transport        Transport

	nodesMu sync.RWMutex
	nodes   map[uint64]*skNode
	wals    map[uint64]WALStore

	stateMu          sync.RWMutex
	sealing          bool
	sealed           bool
	sealBarrierIndex uint64
	sealedCmdIndex   uint64
	closed           bool
	closedCh         chan struct{}

	waitersMu  sync.Mutex
	waiters    map[uint64]*propWaiter
	propIDMask uint64
	nextPropID atomic.Uint64
	nextReadID atomic.Uint64
}

var (
	_ virtuallog.Loglet                      = (*Loglet)(nil)
	_ virtuallog.LinearizableWatermarkReader = (*Loglet)(nil)
	_ virtuallog.PartitionIDProvider         = (*Loglet)(nil)
)

func newBootPropIDMask() (uint64, error) {
	var buf [8]byte
	for {
		if _, err := rand.Read(buf[:]); err != nil {
			return 0, fmt.Errorf("safekeeper: generate boot propID mask: %w", err)
		}
		if mask := binary.BigEndian.Uint64(buf[:]); mask != 0 {
			return mask, nil
		}
	}
}

func (l *Loglet) allocPropID() uint64 {
	for {
		if id := l.propIDMask ^ l.nextPropID.Add(1); id != 0 {
			return id
		}
	}
}

// NewClusterLoglet creates and starts a disaggregated WAL-only Safekeeper
// quorum Loglet for (cfg.PartitionID, cfg.Epoch).
func NewClusterLoglet(cfg Config) (*Loglet, error) {
	if strings.TrimSpace(cfg.PartitionID) == "" {
		return nil, fmt.Errorf("%w: partition_id is empty", virtuallog.ErrInvalidConfig)
	}
	if cfg.Epoch == 0 {
		return nil, fmt.Errorf("%w: epoch must be >= 1", virtuallog.ErrInvalidConfig)
	}
	nodeIDs := cfg.NodeIDs
	if len(nodeIDs) == 0 {
		nodeIDs = []uint64{1, 2, 3}
	}
	seen := make(map[uint64]struct{}, len(nodeIDs))
	peers := make([]raft.Peer, 0, len(nodeIDs))
	cleanIDs := make([]uint64, 0, len(nodeIDs))
	for _, id := range nodeIDs {
		if id == 0 {
			return nil, fmt.Errorf("%w: node ID must be >= 1", virtuallog.ErrInvalidConfig)
		}
		if _, dup := seen[id]; dup {
			return nil, fmt.Errorf("%w: duplicate node ID %d", virtuallog.ErrInvalidConfig, id)
		}
		seen[id] = struct{}{}
		cleanIDs = append(cleanIDs, id)
		peers = append(peers, raft.Peer{ID: id})
	}
	startIDs := cleanIDs
	if cfg.LocalNodeID != 0 {
		if _, ok := seen[cfg.LocalNodeID]; !ok {
			return nil, fmt.Errorf("%w: local_node_id %d not in node_ids", virtuallog.ErrInvalidConfig, cfg.LocalNodeID)
		}
		startIDs = []uint64{cfg.LocalNodeID}
	}

	workerCount := cfg.WorkerCount
	if workerCount <= 0 {
		workerCount = 2
	}
	tickInterval := cfg.TickInterval
	if tickInterval <= 0 {
		tickInterval = 10 * time.Millisecond
	}
	electionTick := cfg.ElectionTick
	if electionTick <= 0 {
		electionTick = 10
	}
	heartbeatTick := cfg.HeartbeatTick
	if heartbeatTick <= 0 {
		heartbeatTick = 1
	}
	if heartbeatTick >= electionTick {
		return nil, fmt.Errorf("%w: HeartbeatTick (%d) must be < ElectionTick (%d)", virtuallog.ErrInvalidConfig, heartbeatTick, electionTick)
	}
	quiesceIdleTicks := cfg.QuiesceIdleTicks
	if quiesceIdleTicks == 0 {
		quiesceIdleTicks = electionTick * 3
	}
	transport := cfg.Transport
	if transport == nil {
		transport = NewMemoryTransport(1)
	}
	walFactory := cfg.WALFactory
	if walFactory == nil {
		walFactory = func(uint64) WALStore { return NewMemoryWALStore() }
	}
	propIDMask, err := newBootPropIDMask()
	if err != nil {
		return nil, err
	}

	l := &Loglet{
		partitionID:      cfg.PartitionID,
		epoch:            cfg.Epoch,
		groupKey:         fmt.Sprintf("%s#%d", cfg.PartitionID, cfg.Epoch),
		nodeIDs:          cleanIDs,
		localNodeID:      cfg.LocalNodeID,
		peers:            peers,
		workerCount:      workerCount,
		tickInterval:     tickInterval,
		electionTick:     electionTick,
		heartbeatTick:    heartbeatTick,
		quiesceIdleTicks: quiesceIdleTicks,
		transport:        transport,
		nodes:            make(map[uint64]*skNode, len(startIDs)),
		wals:             make(map[uint64]WALStore, len(startIDs)),
		waiters:          make(map[uint64]*propWaiter),
		propIDMask:       propIDMask,
		closedCh:         make(chan struct{}),
	}

	for _, id := range startIDs {
		wal := walFactory(id)
		l.wals[id] = wal
		node, err := l.startNodeLocked(id, wal)
		if err != nil {
			_ = l.Close()
			return nil, err
		}
		l.nodes[id] = node
	}

	// Nudge node 1 to campaign promptly so fresh clusters elect rapidly.
	if first := l.nodes[cleanIDs[0]]; first != nil {
		first.enqueue(skCmd{kind: skCmdCampaign, groupKey: l.groupKey})
	}
	return l, nil
}

// Tier returns virtuallog.TierHotSafekeeper.
func (l *Loglet) Tier() virtuallog.Tier {
	return virtuallog.TierHotSafekeeper
}

// Epoch returns the monotonic epoch owned by this Safekeeper Loglet.
func (l *Loglet) Epoch() uint64 {
	return l.epoch
}

// PartitionID returns the partition identifier owned by this Safekeeper Loglet.
func (l *Loglet) PartitionID() string {
	return l.partitionID
}

// Transport returns the configured Transport.
func (l *Loglet) Transport() Transport {
	return l.transport
}

// NodeIDs returns a copy of all configured Safekeeper member node IDs.
func (l *Loglet) NodeIDs() []uint64 {
	out := make([]uint64, len(l.nodeIDs))
	copy(out, l.nodeIDs)
	return out
}

// LiveNodeIDs returns the IDs of currently running Safekeeper nodes.
func (l *Loglet) LiveNodeIDs() []uint64 {
	l.nodesMu.RLock()
	defer l.nodesMu.RUnlock()
	out := make([]uint64, 0, len(l.nodes))
	for _, id := range l.nodeIDs {
		if l.nodes[id] != nil {
			out = append(out, id)
		}
	}
	return out
}

// LeaderID returns the currently elected Raft leader node ID, or 0 if unknown.
// In single-node multi-process mode (Config.LocalNodeID != 0), this returns the
// known remote leader ID even though that leader does not run in this process.
func (l *Loglet) LeaderID() uint64 {
	l.nodesMu.RLock()
	defer l.nodesMu.RUnlock()
	for _, id := range l.nodeIDs {
		if n := l.nodes[id]; n != nil && n.isLeader.Load() {
			return id
		}
	}
	for _, id := range l.nodeIDs {
		if n := l.nodes[id]; n != nil {
			if lead := n.leadID.Load(); lead != 0 {
				if l.localNodeID != 0 || l.nodes[lead] != nil {
					return lead
				}
			}
		}
	}
	return 0
}

// WaitLeader blocks until a quorum leader is elected, the Loglet closes, or ctx expires.
func (l *Loglet) WaitLeader(ctx context.Context) (uint64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	ticker := time.NewTicker(l.tickInterval)
	defer ticker.Stop()
	for {
		select {
		case <-l.closedCh:
			return 0, virtuallog.ErrClosed
		default:
		}
		if id := l.LeaderID(); id != 0 {
			return id, nil
		}
		l.WakeAll()
		select {
		case <-l.closedCh:
			return 0, virtuallog.ErrClosed
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-ticker.C:
		}
	}
}

// QuiescentNodes returns the number of currently live nodes whose Raft group is
// quiescent (skipping periodic ticks).
func (l *Loglet) QuiescentNodes() int {
	l.nodesMu.RLock()
	defer l.nodesMu.RUnlock()
	count := 0
	for _, n := range l.nodes {
		if n != nil && n.quiescent.Load() {
			count++
		}
	}
	return count
}

// WakeAll wakes all live Safekeeper nodes out of quiescence without blocking
// (a full worker inbox already guarantees the worker is awake and active).
func (l *Loglet) WakeAll() {
	l.nodesMu.RLock()
	defer l.nodesMu.RUnlock()
	for _, n := range l.nodes {
		if n != nil {
			n.tryEnqueue(skCmd{kind: skCmdWake, groupKey: l.groupKey})
		}
	}
}

// KillNode abruptly stops nodeID's worker pool and unregisters it from the
// Transport while preserving its durable WALStore for later RestartNode.
func (l *Loglet) KillNode(nodeID uint64) error {
	l.nodesMu.Lock()
	node, ok := l.nodes[nodeID]
	if !ok || node == nil {
		l.nodesMu.Unlock()
		return fmt.Errorf("safekeeper: node %d is not running", nodeID)
	}
	delete(l.nodes, nodeID)
	l.nodesMu.Unlock()

	l.transport.Unregister(nodeID)
	node.stop()
	return nil
}

// RestartNode restarts a previously killed nodeID from its durable WALStore.
func (l *Loglet) RestartNode(nodeID uint64) error {
	l.stateMu.RLock()
	closed := l.closed
	l.stateMu.RUnlock()
	if closed {
		return virtuallog.ErrClosed
	}

	l.nodesMu.Lock()
	defer l.nodesMu.Unlock()
	if l.nodes[nodeID] != nil {
		return fmt.Errorf("safekeeper: node %d is already running", nodeID)
	}
	wal, ok := l.wals[nodeID]
	if !ok || wal == nil {
		return fmt.Errorf("safekeeper: unknown node %d", nodeID)
	}
	node, err := l.startNodeLocked(nodeID, wal)
	if err != nil {
		return err
	}
	l.nodes[nodeID] = node
	return nil
}

// Append durably commits env through the Safekeeper Raft quorum and returns
// the committed replication.Watermark carrying exact (PartitionID, Epoch, Term, Index).
func (l *Loglet) Append(ctx context.Context, env replication.CommandEnvelope) (replication.Watermark, error) {
	return l.appendInternal(ctx, 0, env)
}

// AppendToNode submits env exclusively to targetNodeID without automatic
// failover to other nodes. This is intended for deterministic fault-injection
// tests verifying that an isolated minority leader cannot commit writes.
func (l *Loglet) AppendToNode(ctx context.Context, targetNodeID uint64, env replication.CommandEnvelope) (replication.Watermark, error) {
	if targetNodeID == 0 {
		return replication.Watermark{}, fmt.Errorf("%w: targetNodeID must be >= 1", virtuallog.ErrInvalidConfig)
	}
	return l.appendInternal(ctx, targetNodeID, env)
}

func (l *Loglet) appendInternal(ctx context.Context, targetNodeID uint64, env replication.CommandEnvelope) (replication.Watermark, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return replication.Watermark{}, err
	}

	// Check sealed BEFORE closed so stale writers holding a reference to a
	// sealed (and subsequently closed) epoch always observe ErrEpochSealed.
	l.stateMu.RLock()
	if l.sealed || l.sealing {
		l.stateMu.RUnlock()
		return replication.Watermark{}, virtuallog.ErrEpochSealed
	}
	if l.closed {
		l.stateMu.RUnlock()
		return replication.Watermark{}, virtuallog.ErrClosed
	}
	l.stateMu.RUnlock()

	if env.Watermark.PartitionID == "" {
		env.Watermark.PartitionID = l.partitionID
	} else if env.Watermark.PartitionID != l.partitionID {
		return replication.Watermark{}, fmt.Errorf("%w: partition %q != %q", virtuallog.ErrInvalidConfig, env.Watermark.PartitionID, l.partitionID)
	}
	if env.Watermark.Epoch == 0 {
		env.Watermark.Epoch = l.epoch
	} else if env.Watermark.Epoch < l.epoch {
		return replication.Watermark{}, fmt.Errorf("%w: envelope epoch %d < loglet epoch %d", virtuallog.ErrStaleEpoch, env.Watermark.Epoch, l.epoch)
	} else if env.Watermark.Epoch > l.epoch {
		return replication.Watermark{}, fmt.Errorf("%w: envelope epoch %d > loglet epoch %d", virtuallog.ErrFenced, env.Watermark.Epoch, l.epoch)
	}

	propID := l.allocPropID()
	rawFrame, err := encodeCommandFrame(propID, env)
	if err != nil {
		return replication.Watermark{}, err
	}

	waiter := l.registerWaiter(propID, false)
	defer l.deleteWaiter(propID)

	if targetNodeID != 0 {
		node := l.getNode(targetNodeID)
		if node == nil {
			return replication.Watermark{}, fmt.Errorf("safekeeper: target node %d is not running", targetNodeID)
		}
		if err := l.submitProposalToNode(ctx, node, rawFrame); err != nil {
			return replication.Watermark{}, err
		}
		select {
		case out := <-waiter.ch:
			return out.wm, out.err
		case <-ctx.Done():
			return replication.Watermark{}, ctx.Err()
		}
	}

	retryInterval := l.tickInterval * time.Duration(l.electionTick)
	if retryInterval < 50*time.Millisecond {
		retryInterval = 50 * time.Millisecond
	}
	retryTimer := time.NewTimer(retryInterval)
	defer retryTimer.Stop()

	for {
		// Check waiter.ch BEFORE l.sealed/l.closed so an already-committed
		// append whose outcome is buffered never falsely returns ErrEpochSealed.
		select {
		case out := <-waiter.ch:
			return out.wm, out.err
		default:
		}

		l.stateMu.RLock()
		if l.sealed || l.sealing {
			l.stateMu.RUnlock()
			select {
			case out := <-waiter.ch:
				return out.wm, out.err
			default:
			}
			return replication.Watermark{}, virtuallog.ErrEpochSealed
		}
		if l.closed {
			l.stateMu.RUnlock()
			select {
			case out := <-waiter.ch:
				return out.wm, out.err
			default:
			}
			return replication.Watermark{}, virtuallog.ErrClosed
		}
		l.stateMu.RUnlock()

		node := l.pickProposalNode()
		if node != nil {
			_ = l.submitProposalToNode(ctx, node, rawFrame)
		}

		retryTimer.Reset(retryInterval)
		select {
		case out := <-waiter.ch:
			return out.wm, out.err
		case <-l.closedCh:
			return replication.Watermark{}, virtuallog.ErrClosed
		case <-ctx.Done():
			return replication.Watermark{}, ctx.Err()
		case <-retryTimer.C:
			// Wake all nodes in case quorum is quiescent or leader changed.
			l.WakeAll()
		}
	}
}

// Seal durably commits a seal barrier entry in the Safekeeper Raft log,
// rejecting any subsequent appends to this epoch, and returns the last
// committed command index <= sealBarrierIndex.
func (l *Loglet) Seal(ctx context.Context) (uint64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	l.stateMu.Lock()
	if l.sealed {
		idx := l.sealedCmdIndex
		l.stateMu.Unlock()
		return idx, nil
	}
	if l.closed {
		l.stateMu.Unlock()
		return 0, virtuallog.ErrClosed
	}
	l.sealing = true
	l.stateMu.Unlock()

	propID := l.allocPropID()
	rawFrame := encodeSealFrame(propID, l.epoch)
	waiter := l.registerWaiter(propID, true)
	defer l.deleteWaiter(propID)

	retryInterval := l.tickInterval * time.Duration(l.electionTick)
	if retryInterval < 50*time.Millisecond {
		retryInterval = 50 * time.Millisecond
	}
	retryTimer := time.NewTimer(retryInterval)
	defer retryTimer.Stop()

	for {
		node := l.pickProposalNode()
		if node != nil {
			_ = l.submitProposalToNode(ctx, node, rawFrame)
		}
		retryTimer.Reset(retryInterval)
		select {
		case out := <-waiter.ch:
			if out.err != nil {
				l.stateMu.Lock()
				if !l.sealed {
					l.sealing = false
				}
				l.stateMu.Unlock()
				return 0, out.err
			}
			l.stateMu.Lock()
			l.sealed = true
			l.sealing = false
			l.sealedCmdIndex = out.wm.Index
			l.stateMu.Unlock()
			return out.wm.Index, nil
		case <-l.closedCh:
			l.stateMu.Lock()
			if !l.sealed {
				l.sealing = false
			}
			l.stateMu.Unlock()
			return 0, virtuallog.ErrClosed
		case <-ctx.Done():
			l.stateMu.Lock()
			if !l.sealed {
				l.sealing = false
			}
			l.stateMu.Unlock()
			return 0, ctx.Err()
		case <-retryTimer.C:
			l.WakeAll()
		}
	}
}

// ReadRange returns up to limit committed command records with Index >= fromIndex.
// Leader-election no-op entries, conf-change entries, and seal barriers are
// skipped cleanly while preserving exact Raft (Term, Index) watermarks.
func (l *Loglet) ReadRange(ctx context.Context, fromIndex uint64, limit int) ([]virtuallog.Record, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	l.stateMu.RLock()
	closed := l.closed
	sealed := l.sealed
	l.stateMu.RUnlock()
	if closed {
		return nil, virtuallog.ErrClosed
	}

	node, err := l.linearizableReadNode(ctx, sealed)
	if err != nil {
		return nil, err
	}

	replyCh := make(chan readRangeReply, 1)
	if err := node.enqueueContext(ctx, skCmd{
		kind:      skCmdReadRange,
		groupKey:  l.groupKey,
		fromIndex: fromIndex,
		limit:     limit,
		rangeCh:   replyCh,
	}); err != nil {
		return nil, err
	}
	select {
	case rep := <-replyCh:
		return rep.records, rep.err
	case <-node.doneCh:
		return nil, virtuallog.ErrClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Watermark returns the latest committed command watermark in this Safekeeper epoch.
func (l *Loglet) Watermark(ctx context.Context) (replication.Watermark, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return replication.Watermark{}, err
	}
	l.stateMu.RLock()
	closed := l.closed
	sealed := l.sealed
	l.stateMu.RUnlock()
	if closed {
		return replication.Watermark{}, virtuallog.ErrClosed
	}

	node, err := l.linearizableReadNode(ctx, sealed)
	if err != nil {
		return replication.Watermark{}, err
	}

	replyCh := make(chan wmReply, 1)
	if err := node.enqueueContext(ctx, skCmd{
		kind:     skCmdWatermark,
		groupKey: l.groupKey,
		wmCh:     replyCh,
	}); err != nil {
		return replication.Watermark{}, err
	}
	select {
	case rep := <-replyCh:
		if rep.err != nil {
			return replication.Watermark{}, rep.err
		}
		wm := rep.wm
		if wm.PartitionID == "" {
			wm.PartitionID = l.partitionID
		}
		if wm.Epoch == 0 {
			wm.Epoch = l.epoch
		}
		return wm, nil
	case <-node.doneCh:
		return replication.Watermark{}, virtuallog.ErrClosed
	case <-ctx.Done():
		return replication.Watermark{}, ctx.Err()
	}
}

// LinearizableWatermark performs a live Raft ReadIndex quorum check (never
// bypassing ReadIndex) and returns the latest committed command watermark
// while this epoch is active. If the epoch is already sealed or becomes sealed
// by the confirmed ReadIndex, LinearizableWatermark returns
// virtuallog.ErrEpochSealed.
func (l *Loglet) LinearizableWatermark(ctx context.Context) (replication.Watermark, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return replication.Watermark{}, err
	}
	l.stateMu.RLock()
	if l.sealed {
		l.stateMu.RUnlock()
		return replication.Watermark{}, virtuallog.ErrEpochSealed
	}
	if l.closed {
		l.stateMu.RUnlock()
		return replication.Watermark{}, virtuallog.ErrClosed
	}
	l.stateMu.RUnlock()

	node, err := l.linearizableReadNode(ctx, false)
	if err != nil {
		return replication.Watermark{}, err
	}

	replyCh := make(chan wmReply, 1)
	if err := node.enqueueContext(ctx, skCmd{
		kind:     skCmdWatermark,
		groupKey: l.groupKey,
		wmCh:     replyCh,
	}); err != nil {
		return replication.Watermark{}, err
	}
	select {
	case rep := <-replyCh:
		if rep.err != nil {
			return replication.Watermark{}, rep.err
		}
		if rep.sealed {
			return replication.Watermark{}, virtuallog.ErrEpochSealed
		}
		l.stateMu.RLock()
		sealed := l.sealed
		l.stateMu.RUnlock()
		if sealed {
			return replication.Watermark{}, virtuallog.ErrEpochSealed
		}
		wm := rep.wm
		if wm.PartitionID == "" {
			wm.PartitionID = l.partitionID
		}
		if wm.Epoch == 0 {
			wm.Epoch = l.epoch
		}
		return wm, nil
	case <-node.doneCh:
		return replication.Watermark{}, virtuallog.ErrClosed
	case <-ctx.Done():
		return replication.Watermark{}, ctx.Err()
	}
}

// CompactBefore persists a Raft snapshot carrying safekeeper metadata at
// upToIndex on every live local node before compacting raft.MemoryStorage and
// reclaiming superseded WAL segments (when the WALStore implements
// CompactableWALStore). All Raft storage mutations execute strictly on each
// node's worker goroutine.
func (l *Loglet) CompactBefore(ctx context.Context, upToIndex uint64) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if upToIndex == 0 {
		return fmt.Errorf("%w: upToIndex must be >= 1", virtuallog.ErrInvalidConfig)
	}
	l.stateMu.RLock()
	closed := l.closed
	l.stateMu.RUnlock()
	if closed {
		return virtuallog.ErrClosed
	}

	l.nodesMu.RLock()
	liveNodes := make([]*skNode, 0, len(l.nodes))
	for _, id := range l.nodeIDs {
		if n := l.nodes[id]; n != nil {
			liveNodes = append(liveNodes, n)
		}
	}
	l.nodesMu.RUnlock()
	if len(liveNodes) == 0 {
		return virtuallog.ErrClosed
	}

	for _, node := range liveNodes {
		errCh := make(chan error, 1)
		if err := node.enqueueContext(ctx, skCmd{
			kind:         skCmdCompact,
			groupKey:     l.groupKey,
			compactIndex: upToIndex,
			compactErrCh: errCh,
		}); err != nil {
			return err
		}
		select {
		case err := <-errCh:
			if err != nil {
				return err
			}
		case <-l.closedCh:
			return virtuallog.ErrClosed
		case <-node.doneCh:
			return virtuallog.ErrClosed
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// Close shuts down all Safekeeper node worker pools cleanly with zero goroutine leaks.
func (l *Loglet) Close() error {
	l.stateMu.Lock()
	if l.closed {
		l.stateMu.Unlock()
		return nil
	}
	l.closed = true
	close(l.closedCh)
	l.stateMu.Unlock()

	l.nodesMu.Lock()
	nodes := make([]*skNode, 0, len(l.nodes))
	for id, n := range l.nodes {
		if n != nil {
			nodes = append(nodes, n)
		}
		delete(l.nodes, id)
	}
	l.nodesMu.Unlock()

	// Signal stop on ALL nodes first (preventing sequential shutdown blocking),
	// then wait for all worker pools to drain and exit.
	for _, n := range nodes {
		l.transport.Unregister(n.id)
		n.signalStop()
	}
	for _, n := range nodes {
		n.waitStop()
	}

	l.waitersMu.Lock()
	for id, w := range l.waiters {
		w.resolve(propOutcome{err: virtuallog.ErrClosed})
		delete(l.waiters, id)
	}
	l.waitersMu.Unlock()

	l.nodesMu.Lock()
	for _, wal := range l.wals {
		if wal != nil {
			_ = wal.Close()
		}
	}
	l.nodesMu.Unlock()
	return nil
}

func (l *Loglet) linearizableReadNode(ctx context.Context, sealed bool) (*skNode, error) {
	if sealed {
		// Once sealed, NEVER return a lagging node whose commit/applied index
		// is below sealBarrierIndex; wait until a caught-up live node exists or
		// ctx expires.
		ticker := time.NewTicker(l.tickInterval)
		defer ticker.Stop()
		for {
			l.stateMu.RLock()
			closed := l.closed
			barrierIdx := l.sealBarrierIndex
			l.stateMu.RUnlock()
			if closed {
				return nil, virtuallog.ErrClosed
			}

			l.nodesMu.RLock()
			liveCount := 0
			var best *skNode
			var bestCommit uint64
			for _, id := range l.nodeIDs {
				n := l.nodes[id]
				if n == nil {
					continue
				}
				liveCount++
				ci := n.commitIndex.Load()
				ai := n.appliedIndex.Load()
				if ci < barrierIdx || ai < barrierIdx {
					continue
				}
				if best == nil || ci > bestCommit {
					best = n
					bestCommit = ci
				}
			}
			l.nodesMu.RUnlock()

			if best != nil {
				return best, nil
			}
			if liveCount == 0 {
				return nil, virtuallog.ErrClosed
			}
			l.WakeAll()
			select {
			case <-l.closedCh:
				return nil, virtuallog.ErrClosed
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-ticker.C:
			}
		}
	}

	retryInterval := l.tickInterval * 4
	if retryInterval < 20*time.Millisecond {
		retryInterval = 20 * time.Millisecond
	}
	for {
		leaderID, err := l.WaitLeader(ctx)
		if err != nil {
			return nil, err
		}
		node := l.getNode(leaderID)
		if node == nil {
			// In single-node multi-process mode (LocalNodeID != 0), the Raft
			// leader may run in a remote process; forward MsgReadIndex through
			// our local follower node (go.etcd.io/raft/v3 handles forwarding).
			node = l.pickProposalNode()
		}
		if node == nil {
			select {
			case <-l.closedCh:
				return nil, virtuallog.ErrClosed
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(l.tickInterval):
			}
			continue
		}
		var readCtx readCtxKey
		binary.BigEndian.PutUint64(readCtx[0:8], l.propIDMask)
		binary.BigEndian.PutUint64(readCtx[8:16], l.nextReadID.Add(1))
		ch := make(chan readIndexReply, 1)
		if err := node.enqueueContext(ctx, skCmd{
			kind:      skCmdReadIndex,
			groupKey:  l.groupKey,
			readCtx:   readCtx,
			readIdxCh: ch,
		}); err != nil {
			if errors.Is(err, virtuallog.ErrClosed) {
				select {
				case <-l.closedCh:
					return nil, virtuallog.ErrClosed
				default:
					continue
				}
			}
			return nil, err
		}
		timer := time.NewTimer(retryInterval * 5)
		select {
		case rep := <-ch:
			timer.Stop()
			if rep.err == nil {
				return node, nil
			}
			select {
			case <-l.closedCh:
				return nil, virtuallog.ErrClosed
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(l.tickInterval):
			}
		case <-l.closedCh:
			timer.Stop()
			return nil, virtuallog.ErrClosed
		case <-node.doneCh:
			timer.Stop()
		case <-ctx.Done():
			timer.Stop()
			node.tryEnqueue(skCmd{
				kind:     skCmdCancelRead,
				groupKey: l.groupKey,
				readCtx:  readCtx,
			})
			return nil, ctx.Err()
		case <-timer.C:
			node.tryEnqueue(skCmd{
				kind:     skCmdCancelRead,
				groupKey: l.groupKey,
				readCtx:  readCtx,
			})
			l.WakeAll()
		}
	}
}

func (l *Loglet) getNode(id uint64) *skNode {
	l.nodesMu.RLock()
	defer l.nodesMu.RUnlock()
	return l.nodes[id]
}

func (l *Loglet) pickProposalNode() *skNode {
	if leaderID := l.LeaderID(); leaderID != 0 {
		if n := l.getNode(leaderID); n != nil {
			return n
		}
	}
	l.nodesMu.RLock()
	defer l.nodesMu.RUnlock()
	for _, id := range l.nodeIDs {
		if n := l.nodes[id]; n != nil {
			return n
		}
	}
	return nil
}

func (l *Loglet) submitProposalToNode(ctx context.Context, node *skNode, rawFrame []byte) error {
	errCh := make(chan error, 1)
	if !node.enqueue(skCmd{
		kind:      skCmdPropose,
		groupKey:  l.groupKey,
		data:      rawFrame,
		propErrCh: errCh,
	}) {
		return virtuallog.ErrClosed
	}
	select {
	case err := <-errCh:
		return err
	case <-node.doneCh:
		return virtuallog.ErrClosed
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (l *Loglet) registerWaiter(propID uint64, isSeal bool) *propWaiter {
	w := &propWaiter{
		ch:     make(chan propOutcome, 1),
		isSeal: isSeal,
	}
	l.waitersMu.Lock()
	l.waiters[propID] = w
	l.waitersMu.Unlock()
	return w
}

func (l *Loglet) deleteWaiter(propID uint64) {
	l.waitersMu.Lock()
	delete(l.waiters, propID)
	l.waitersMu.Unlock()
}

func (l *Loglet) notifyWaiter(propID uint64, out propOutcome) {
	l.waitersMu.Lock()
	w := l.waiters[propID]
	l.waitersMu.Unlock()
	if w != nil {
		w.resolve(out)
	}
}

func (l *Loglet) resolveSnapshotCommandWaiters(outcomes map[uint64]replication.Watermark) {
	if len(outcomes) == 0 {
		return
	}
	l.waitersMu.Lock()
	if len(l.waiters) == 0 {
		l.waitersMu.Unlock()
		return
	}
	var resolved []deferredNotification
	for propID, w := range l.waiters {
		if w.isSeal {
			continue
		}
		wm, ok := outcomes[propID]
		if !ok {
			continue
		}
		if wm.Index > 0 {
			resolved = append(resolved, deferredNotification{
				propID: propID,
				out:    propOutcome{wm: wm},
			})
		} else {
			resolved = append(resolved, deferredNotification{
				propID: propID,
				out:    propOutcome{err: errors.New("safekeeper: proposal committed before snapshot without watermark outcome")},
			})
		}
	}
	l.waitersMu.Unlock()
	for _, n := range resolved {
		l.notifyWaiter(n.propID, n.out)
	}
}

func (l *Loglet) resolveSnapshotSealWaiters(sealedWM replication.Watermark) {
	l.waitersMu.Lock()
	if len(l.waiters) == 0 {
		l.waitersMu.Unlock()
		return
	}
	var resolved []deferredNotification
	for propID, w := range l.waiters {
		if w.isSeal {
			resolved = append(resolved, deferredNotification{
				propID: propID,
				out:    propOutcome{wm: sealedWM},
				isSeal: true,
			})
		}
	}
	l.waitersMu.Unlock()
	for _, n := range resolved {
		l.notifyWaiter(n.propID, n.out)
	}
}

func (l *Loglet) startNodeLocked(nodeID uint64, wal WALStore) (*skNode, error) {
	storage := raft.NewMemoryStorage()
	st, err := wal.Load()
	if err != nil {
		return nil, fmt.Errorf("safekeeper: load wal for node %d: %w", nodeID, err)
	}
	var snapIndex uint64
	var snapMeta safekeeperSnapshotMeta
	if !raft.IsEmptySnap(st.Snapshot) {
		meta, err := decodeSnapshotMeta(st.Snapshot.GetData())
		if err != nil {
			return nil, fmt.Errorf("safekeeper: decode wal snapshot metadata on node %d: %w", nodeID, err)
		}
		if err := l.validateSnapshotMeta(meta); err != nil {
			return nil, fmt.Errorf("safekeeper: validate wal snapshot metadata on node %d: %w", nodeID, err)
		}
		if err := storage.ApplySnapshot(st.Snapshot); err != nil {
			return nil, fmt.Errorf("safekeeper: apply wal snapshot on node %d: %w", nodeID, err)
		}
		snapIndex = st.Snapshot.GetMetadata().GetIndex()
		snapMeta = meta
	}
	if len(st.Entries) > 0 {
		entriesToAppend := st.Entries
		if snapIndex > 0 {
			filtered := make([]*raftpb.Entry, 0, len(st.Entries))
			for _, e := range st.Entries {
				if e.GetIndex() > snapIndex {
					filtered = append(filtered, e)
				}
			}
			entriesToAppend = filtered
		}
		if len(entriesToAppend) > 0 {
			if err := storage.Append(entriesToAppend); err != nil {
				return nil, fmt.Errorf("safekeeper: append wal entries on node %d: %w", nodeID, err)
			}
		}
	}
	if !raft.IsEmptyHardState(st.HardState) {
		if err := storage.SetHardState(st.HardState); err != nil {
			return nil, fmt.Errorf("safekeeper: set wal hardstate on node %d: %w", nodeID, err)
		}
	}

	lastIdx, _ := storage.LastIndex()
	needBootstrap := st.HardState == nil && lastIdx == 0 && snapIndex == 0

	rcfg := &raft.Config{
		ID:                        nodeID,
		ElectionTick:              l.electionTick,
		HeartbeatTick:             l.heartbeatTick,
		Storage:                   storage,
		Applied:                   snapIndex,
		MaxSizePerMsg:             1 << 20,
		MaxInflightMsgs:           256,
		CheckQuorum:               true,
		PreVote:                   true,
		DisableProposalForwarding: false,
		Logger:                    discardRaftLogger{},
	}
	rn, err := raft.NewRawNode(rcfg)
	if err != nil {
		return nil, fmt.Errorf("safekeeper: NewRawNode %d: %w", nodeID, err)
	}
	if needBootstrap {
		if err := rn.Bootstrap(l.peers); err != nil {
			return nil, fmt.Errorf("safekeeper: Bootstrap %d: %w", nodeID, err)
		}
	}

	compactedSeen := propOutcomeMap(snapMeta, l.partitionID, l.epoch)
	g := &skGroup{
		key:                l.groupKey,
		nodeID:             nodeID,
		partitionID:        l.partitionID,
		epoch:              l.epoch,
		rn:                 rn,
		storage:            storage,
		wal:                wal,
		snapMeta:           snapMeta,
		appliedIndex:       snapIndex,
		commitIndex:        snapIndex,
		sealed:             snapMeta.Sealed,
		sealBarrierIndex:   snapMeta.SealBarrierIndex,
		lastCmdWM:          snapMeta.LastCmdWM,
		compactedSeenProps: compactedSeen,
		seenProps:          clonePropOutcomeMap(compactedSeen),
		pendingReads:       make(map[readCtxKey]*pendingRead),
	}
	if g.sealed {
		l.stateMu.Lock()
		if !l.sealed {
			l.sealed = true
			l.sealing = false
			l.sealBarrierIndex = g.sealBarrierIndex
			l.sealedCmdIndex = g.lastCmdWM.Index
		}
		l.stateMu.Unlock()
	}
	if st.HardState != nil && st.HardState.GetCommit() > g.commitIndex {
		g.commitIndex = st.HardState.GetCommit()
	}
	if _, cs, err := storage.InitialState(); err == nil && cs != nil && len(cs.Voters) > 0 {
		g.confState = cs
	} else {
		voters := make([]uint64, len(l.peers))
		for i, p := range l.peers {
			voters[i] = p.ID
		}
		g.confState = &raftpb.ConfState{Voters: voters}
	}

	// Reconstruct local applied state for any already-committed entries in WAL
	// on restart so ReadRange/Watermark reflect durable state immediately.
	if g.commitIndex > g.appliedIndex {
		firstIdx, err := storage.FirstIndex()
		if err != nil {
			return nil, fmt.Errorf("safekeeper: first index on node %d: %w", nodeID, err)
		}
		startIdx := snapIndex + 1
		if firstIdx > startIdx {
			startIdx = firstIdx
		}
		for cur := startIdx; cur <= g.commitIndex; {
			ents, err := storage.Entries(cur, g.commitIndex+1, storageScanBatchBytes)
			if err != nil || len(ents) == 0 {
				break
			}
			summary := l.applyCommittedEntries(g, ents, false)
			if summary.sealed {
				l.stateMu.Lock()
				if !l.sealed {
					l.sealed = true
					l.sealing = false
					l.sealBarrierIndex = summary.sealBarrierIndex
					l.sealedCmdIndex = summary.sealedCmdIndex
				}
				l.stateMu.Unlock()
			}
			lastSeen := ents[len(ents)-1].GetIndex()
			if lastSeen < cur {
				break
			}
			cur = lastSeen + 1
		}
	}

	node := &skNode{
		loglet:  l,
		id:      nodeID,
		wal:     wal,
		workers: make([]*skWorker, l.workerCount),
		doneCh:  make(chan struct{}),
	}
	node.commitIndex.Store(g.commitIndex)
	node.appliedIndex.Store(g.appliedIndex)

	targetShard := shardForKey(l.groupKey, l.workerCount)
	for i := 0; i < l.workerCount; i++ {
		w := &skWorker{
			node:     node,
			shardIdx: i,
			inbox:    make(chan skCmd, 1024),
			groups:   make(map[string]*skGroup),
			stopCh:   make(chan struct{}),
			doneCh:   make(chan struct{}),
		}
		if i == targetShard {
			w.groups[l.groupKey] = g
		}
		node.workers[i] = w
		go w.run()
	}

	// Non-blocking transport delivery prevents AB-BA deadlocks if two nodes'
	// worker inboxes fill simultaneously; Raft retransmits dropped messages.
	l.transport.Register(nodeID, func(ctx context.Context, msg *raftpb.Message) error {
		node.tryEnqueue(skCmd{
			kind:     skCmdStep,
			groupKey: l.groupKey,
			msg:      msg,
		})
		return nil
	})
	return node, nil
}

func shardForKey(key string, shards int) int {
	if shards <= 1 {
		return 0
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return int(h.Sum32() % uint32(shards))
}

func failCmdClosed(cmd skCmd) {
	if cmd.propErrCh != nil {
		cmd.propErrCh <- virtuallog.ErrClosed
	}
	if cmd.readIdxCh != nil {
		cmd.readIdxCh <- readIndexReply{err: virtuallog.ErrClosed}
	}
	if cmd.rangeCh != nil {
		cmd.rangeCh <- readRangeReply{err: virtuallog.ErrClosed}
	}
	if cmd.wmCh != nil {
		cmd.wmCh <- wmReply{err: virtuallog.ErrClosed}
	}
	if cmd.compactErrCh != nil {
		cmd.compactErrCh <- virtuallog.ErrClosed
	}
}

func (n *skNode) tryEnqueue(cmd skCmd) bool {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return false
	}
	w := n.workers[shardForKey(cmd.groupKey, len(n.workers))]
	n.mu.Unlock()

	select {
	case w.inbox <- cmd:
		return true
	default:
		return false
	}
}

func (n *skNode) enqueueContext(ctx context.Context, cmd skCmd) error {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return virtuallog.ErrClosed
	}
	w := n.workers[shardForKey(cmd.groupKey, len(n.workers))]
	stopCh := w.stopCh
	n.mu.Unlock()

	select {
	case w.inbox <- cmd:
		return nil
	case <-stopCh:
		return virtuallog.ErrClosed
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (n *skNode) enqueue(cmd skCmd) bool {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return false
	}
	w := n.workers[shardForKey(cmd.groupKey, len(n.workers))]
	stopCh := w.stopCh
	n.mu.Unlock()

	select {
	case w.inbox <- cmd:
		return true
	case <-stopCh:
		return false
	}
}

func (n *skNode) signalStop() []*skWorker {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return nil
	}
	n.stopped = true
	workers := n.workers
	n.mu.Unlock()

	for _, w := range workers {
		close(w.stopCh)
	}
	return workers
}

func (n *skNode) waitStop() {
	n.mu.Lock()
	workers := n.workers
	n.mu.Unlock()

	for _, w := range workers {
		<-w.doneCh
		for {
			select {
			case cmd := <-w.inbox:
				failCmdClosed(cmd)
			default:
				goto nextWorker
			}
		}
	nextWorker:
	}
	n.isLeader.Store(false)
	n.leadID.Store(0)
	n.quiescent.Store(false)
	select {
	case <-n.doneCh:
	default:
		close(n.doneCh)
	}
}

func (n *skNode) stop() {
	n.signalStop()
	n.waitStop()
}

func (w *skWorker) run() {
	defer close(w.doneCh)
	ticker := time.NewTicker(w.node.loglet.tickInterval)
	defer ticker.Stop()

	dirty := make(map[string]*skGroup, len(w.groups))
	// Flush initial bootstrap Ready state immediately.
	for k, g := range w.groups {
		dirty[k] = g
	}
	w.flushDirty(dirty)

	for {
		select {
		case <-w.stopCh:
			for _, g := range w.groups {
				for id, pr := range g.pendingReads {
					pr.ch <- readIndexReply{err: virtuallog.ErrClosed}
					delete(g.pendingReads, id)
				}
			}
			for {
				select {
				case cmd := <-w.inbox:
					failCmdClosed(cmd)
				default:
					return
				}
			}
		case cmd := <-w.inbox:
			w.handleCmd(cmd, dirty)
			// Drain additional queued commands before flushing Ready batches.
		drain:
			for i := 0; i < 64; i++ {
				select {
				case next := <-w.inbox:
					w.handleCmd(next, dirty)
				default:
					break drain
				}
			}
			w.flushDirty(dirty)
		case <-ticker.C:
			for k, g := range w.groups {
				if g.walErr != nil || g.quiescent {
					continue
				}
				g.rn.Tick()
				dirty[k] = g
			}
			w.flushDirty(dirty)
			for _, g := range w.groups {
				if g.walErr != nil || g.quiescent {
					continue
				}
				w.maybeQuiesce(g)
			}
		}
	}
}

func (w *skWorker) wakeGroup(g *skGroup) {
	g.idleTicks = 0
	if g.quiescent {
		g.quiescent = false
		w.node.quiescent.Store(false)
	}
}

func (w *skWorker) maybeQuiesce(g *skGroup) {
	threshold := w.node.loglet.quiesceIdleTicks
	if threshold < 0 {
		return
	}
	st := g.rn.BasicStatus()
	if st.Lead == 0 || g.commitIndex == 0 || g.appliedIndex < g.commitIndex || len(g.pendingReads) > 0 || g.rn.HasReady() {
		g.idleTicks = 0
		return
	}
	if st.RaftState == raft.StateLeader {
		for _, pr := range g.rn.Status().Progress {
			if pr.Match < g.commitIndex {
				g.idleTicks = 0
				return
			}
		}
	}
	g.idleTicks++
	if g.idleTicks >= threshold {
		g.quiescent = true
		w.node.quiescent.Store(true)
	}
}

func (w *skWorker) handleCmd(cmd skCmd, dirty map[string]*skGroup) {
	g, ok := w.groups[cmd.groupKey]
	if !ok {
		switch cmd.kind {
		case skCmdPropose:
			cmd.propErrCh <- virtuallog.ErrNoActiveLoglet
		case skCmdReadIndex:
			cmd.readIdxCh <- readIndexReply{err: virtuallog.ErrNoActiveLoglet}
		case skCmdReadRange:
			cmd.rangeCh <- readRangeReply{err: virtuallog.ErrNoActiveLoglet}
		case skCmdWatermark:
			cmd.wmCh <- wmReply{err: virtuallog.ErrNoActiveLoglet}
		case skCmdCompact:
			cmd.compactErrCh <- virtuallog.ErrNoActiveLoglet
		}
		return
	}

	switch cmd.kind {
	case skCmdStep:
		if cmd.msg != nil && g.walErr == nil {
			mt := cmd.msg.GetType()
			isHeartbeat := mt == raftpb.MsgHeartbeat || mt == raftpb.MsgHeartbeatResp
			if !isHeartbeat {
				w.wakeGroup(g)
			} else if g.quiescent {
				// Wake on heartbeat only if another peer is still active.
				g.quiescent = false
				w.node.quiescent.Store(false)
			}
			_ = g.rn.Step(cmd.msg)
			dirty[g.key] = g
		}
	case skCmdWake:
		w.wakeGroup(g)
		dirty[g.key] = g
	case skCmdCampaign:
		if g.walErr == nil {
			w.wakeGroup(g)
			_ = g.rn.Campaign()
			dirty[g.key] = g
		}
	case skCmdPropose:
		if g.walErr != nil {
			cmd.propErrCh <- g.walErr
			return
		}
		w.wakeGroup(g)
		err := g.rn.Propose(cmd.data)
		dirty[g.key] = g
		cmd.propErrCh <- err
	case skCmdReadIndex:
		if g.walErr != nil {
			cmd.readIdxCh <- readIndexReply{err: g.walErr}
			return
		}
		w.wakeGroup(g)
		st := g.rn.BasicStatus()
		if st.Lead == raft.None {
			cmd.readIdxCh <- readIndexReply{err: errors.New("safekeeper: no leader")}
			return
		}
		reqCtx := cmd.readCtx
		g.pendingReads[reqCtx] = &pendingRead{
			ch:     cmd.readIdxCh,
			leadID: st.Lead,
		}
		g.rn.ReadIndex(reqCtx[:])
		dirty[g.key] = g
	case skCmdReadRange:
		recs, err := w.node.loglet.readCommittedRecords(g, cmd.fromIndex, cmd.limit)
		cmd.rangeCh <- readRangeReply{records: recs, err: err}
	case skCmdWatermark:
		cmd.wmCh <- wmReply{
			wm:               g.lastCmdWM,
			commitIndex:      g.commitIndex,
			sealed:           g.sealed,
			sealBarrierIndex: g.sealBarrierIndex,
		}
	case skCmdCompact:
		// Flush any pending Raft Ready state (including unstable entries from
		// earlier skCmdStep/skCmdPropose commands in the same drain batch) into
		// g.storage before collecting suffix compaction pins and snapshotting.
		if g.rn.HasReady() {
			dirty[cmd.groupKey] = g
		}
		if len(dirty) > 0 {
			w.flushDirty(dirty)
		}
		cmd.compactErrCh <- w.handleCompact(g, cmd.compactIndex)
	case skCmdCancelRead:
		delete(g.pendingReads, cmd.readCtx)
	}
}

func (w *skWorker) handleCompact(g *skGroup, upToIndex uint64) error {
	if g.walErr != nil {
		return g.walErr
	}
	if upToIndex == 0 {
		return fmt.Errorf("%w: upToIndex must be >= 1", virtuallog.ErrInvalidConfig)
	}
	if upToIndex > g.appliedIndex {
		return fmt.Errorf("safekeeper: compact index %d exceeds applied index %d on node %d", upToIndex, g.appliedIndex, g.nodeID)
	}

	curSnap, err := g.storage.Snapshot()
	if err != nil {
		return fmt.Errorf("safekeeper: read current snapshot on node %d: %w", g.nodeID, err)
	}
	existingSnapIdx := curSnap.GetMetadata().GetIndex()
	if upToIndex <= existingSnapIdx {
		if cw, ok := g.wal.(CompactableWALStore); ok {
			return cw.Compact(existingSnapIdx)
		}
		return nil
	}

	meta, err := w.node.loglet.snapshotMetaAtIndex(g, upToIndex)
	if err != nil {
		return fmt.Errorf("safekeeper: compute snapshot metadata at %d on node %d: %w", upToIndex, g.nodeID, err)
	}
	metaBytes, err := encodeSnapshotMeta(meta)
	if err != nil {
		return err
	}

	snapTerm, err := g.storage.Term(upToIndex)
	if err != nil {
		return fmt.Errorf("safekeeper: read term at %d on node %d: %w", upToIndex, g.nodeID, err)
	}
	hs, _, err := g.storage.InitialState()
	if err != nil {
		return fmt.Errorf("safekeeper: read hardstate before compact on node %d: %w", g.nodeID, err)
	}

	// Build the candidate snapshot WITHOUT mutating g.storage so a recoverable
	// WAL save error leaves the Raft worker healthy and CompactBefore retryable.
	csCopy, _ := proto.Clone(g.confState).(*raftpb.ConfState)
	snap := &raftpb.Snapshot{
		Data: metaBytes,
		Metadata: &raftpb.SnapshotMetadata{
			Index:     proto.Uint64(upToIndex),
			Term:      proto.Uint64(snapTerm),
			ConfState: csCopy,
		},
	}

	// Persist the compaction snapshot (and latest HardState) durably to WAL
	// FIRST before mutating g.storage or removing superseded segments.
	// CompactableWALStore.SaveCompactSnapshot uses a compaction checkpoint record
	// so retained entries > upToIndex are preserved (distinct from remote
	// snapshot installation via WALStore.Save, which discards divergent suffixes).
	if cw, ok := g.wal.(CompactableWALStore); ok {
		if err := cw.SaveCompactSnapshot(hs, snap); err != nil {
			return fmt.Errorf("safekeeper: persist compact snapshot at %d on node %d: %w", upToIndex, g.nodeID, err)
		}
	} else {
		var retained []*raftpb.Entry
		lastIdx, err := g.storage.LastIndex()
		if err != nil {
			return fmt.Errorf("safekeeper: read last index before compact on node %d: %w", g.nodeID, err)
		}
		for cur := upToIndex + 1; cur <= lastIdx; {
			ents, err := g.storage.Entries(cur, lastIdx+1, storageScanBatchBytes)
			if err != nil {
				return fmt.Errorf("safekeeper: read retained entries before compact on node %d: %w", g.nodeID, err)
			}
			if len(ents) == 0 {
				break
			}
			retained = append(retained, ents...)
			lastSeen := ents[len(ents)-1].GetIndex()
			if lastSeen < cur {
				break
			}
			cur = lastSeen + 1
		}
		if err := g.wal.Save(hs, snap, retained); err != nil {
			return fmt.Errorf("safekeeper: persist snapshot at %d on node %d: %w", upToIndex, g.nodeID, err)
		}
	}

	if _, err := g.storage.CreateSnapshot(upToIndex, g.confState, metaBytes); err != nil {
		return fmt.Errorf("safekeeper: create snapshot at %d on node %d: %w", upToIndex, g.nodeID, err)
	}
	if err := g.storage.Compact(upToIndex); err != nil && !errors.Is(err, raft.ErrCompacted) {
		return fmt.Errorf("safekeeper: compact memory storage at %d on node %d: %w", upToIndex, g.nodeID, err)
	}
	g.snapMeta = meta
	g.compactedSeenProps = propOutcomeMap(meta, w.node.loglet.partitionID, w.node.loglet.epoch)
	if len(g.seenProps) > maxCompactedSeenProps {
		for id, wm := range g.seenProps {
			if wm.Index <= upToIndex {
				if _, kept := g.compactedSeenProps[id]; !kept {
					delete(g.seenProps, id)
				}
			}
		}
	}

	if cw, ok := g.wal.(CompactableWALStore); ok {
		if err := cw.Compact(upToIndex); err != nil {
			return fmt.Errorf("safekeeper: compact wal at %d on node %d: %w", upToIndex, g.nodeID, err)
		}
	}
	return nil
}

func (l *Loglet) collectPinnedPropIDs(g *skGroup, upToIndex uint64) (map[uint64]struct{}, error) {
	var pinned map[uint64]struct{}
	addPinned := func(id uint64) {
		if pinned == nil {
			pinned = make(map[uint64]struct{})
		}
		pinned[id] = struct{}{}
	}

	l.waitersMu.Lock()
	for propID, w := range l.waiters {
		if !w.isSeal {
			addPinned(propID)
		}
	}
	l.waitersMu.Unlock()

	lastIdx, err := g.storage.LastIndex()
	if err != nil {
		return nil, err
	}
	for cur := upToIndex + 1; cur <= lastIdx; {
		entries, err := g.storage.Entries(cur, lastIdx+1, storageScanBatchBytes)
		if err != nil {
			return nil, err
		}
		if len(entries) == 0 {
			break
		}
		for _, e := range entries {
			if e.GetType() != raftpb.EntryNormal || len(e.GetData()) == 0 {
				continue
			}
			frame, err := decodeFrame(e.GetData())
			if err != nil || frame.kind != frameKindCommand {
				continue
			}
			addPinned(frame.propID)
		}
		lastSeen := entries[len(entries)-1].GetIndex()
		if lastSeen < cur {
			break
		}
		cur = lastSeen + 1
	}
	return pinned, nil
}

func (l *Loglet) snapshotMetaAtIndex(g *skGroup, upToIndex uint64) (safekeeperSnapshotMeta, error) {
	pinned, err := l.collectPinnedPropIDs(g, upToIndex)
	if err != nil {
		return safekeeperSnapshotMeta{}, err
	}
	if upToIndex == g.appliedIndex {
		seenProps, seenOutcomes := sortedPropOutcomes(g.seenProps, pinned)
		return safekeeperSnapshotMeta{
			Version:          safekeeperSnapshotMetaVersion,
			PartitionID:      l.partitionID,
			Epoch:            l.epoch,
			LastCmdWM:        g.lastCmdWM,
			Sealed:           g.sealed,
			SealBarrierIndex: g.sealBarrierIndex,
			SeenProps:        seenProps,
			SeenOutcomes:     seenOutcomes,
		}, nil
	}
	meta := g.snapMeta
	meta.Version = safekeeperSnapshotMetaVersion
	meta.PartitionID = l.partitionID
	meta.Epoch = l.epoch
	seenProps := clonePropOutcomeMap(g.compactedSeenProps)

	firstIdx, err := g.storage.FirstIndex()
	if err != nil {
		return safekeeperSnapshotMeta{}, err
	}
	if upToIndex < firstIdx {
		meta.SeenProps, meta.SeenOutcomes = sortedPropOutcomes(seenProps, pinned)
		return meta, nil
	}
	for cur := firstIdx; cur <= upToIndex; {
		entries, err := g.storage.Entries(cur, upToIndex+1, storageScanBatchBytes)
		if err != nil {
			return safekeeperSnapshotMeta{}, err
		}
		if len(entries) == 0 {
			return safekeeperSnapshotMeta{}, fmt.Errorf("safekeeper: missing storage entries at index %d (target %d)", cur, upToIndex)
		}
		for _, e := range entries {
			idx := e.GetIndex()
			if e.GetType() != raftpb.EntryNormal || len(e.GetData()) == 0 {
				continue
			}
			frame, err := decodeFrame(e.GetData())
			if err != nil {
				continue
			}
			switch frame.kind {
			case frameKindSeal:
				if frame.epoch != l.epoch {
					continue
				}
				if !meta.Sealed {
					meta.Sealed = true
					meta.SealBarrierIndex = idx
				}
			case frameKindCommand:
				if meta.Sealed && idx > meta.SealBarrierIndex {
					continue
				}
				if frame.env.Watermark.PartitionID != l.partitionID || frame.env.Watermark.Epoch != l.epoch {
					continue
				}
				if _, dup := seenProps[frame.propID]; dup {
					continue
				}
				wm := replication.Watermark{
					PartitionID: l.partitionID,
					Epoch:       l.epoch,
					Term:        e.GetTerm(),
					Index:       idx,
				}
				seenProps[frame.propID] = wm
				meta.LastCmdWM = wm
			}
		}
		lastSeen := entries[len(entries)-1].GetIndex()
		if lastSeen < cur {
			return safekeeperSnapshotMeta{}, fmt.Errorf("safekeeper: non-advancing storage scan at index %d", lastSeen)
		}
		cur = lastSeen + 1
	}
	meta.SeenProps, meta.SeenOutcomes = sortedPropOutcomes(seenProps, pinned)
	return meta, nil
}

func (w *skWorker) flushDirty(dirty map[string]*skGroup) {
	for k, g := range dirty {
		delete(dirty, k)
		if g.walErr != nil {
			continue
		}
		if !g.rn.HasReady() {
			w.updateStatus(g)
			continue
		}
		rd := g.rn.Ready()

		var snapMeta safekeeperSnapshotMeta
		var hasSnapMeta bool
		if !raft.IsEmptySnap(rd.Snapshot) {
			meta, err := decodeSnapshotMeta(rd.Snapshot.GetData())
			if err != nil {
				g.walErr = err
				for id, pr := range g.pendingReads {
					pr.ch <- readIndexReply{err: err}
					delete(g.pendingReads, id)
				}
				continue
			}
			if err := w.node.loglet.validateSnapshotMeta(meta); err != nil {
				g.walErr = err
				for id, pr := range g.pendingReads {
					pr.ch <- readIndexReply{err: err}
					delete(g.pendingReads, id)
				}
				continue
			}
			snapMeta = meta
			hasSnapMeta = meta.Version != 0
		}

		if err := g.wal.Save(rd.HardState, rd.Snapshot, rd.Entries); err != nil {
			g.walErr = err
			for id, pr := range g.pendingReads {
				pr.ch <- readIndexReply{err: err}
				delete(g.pendingReads, id)
			}
			continue
		}

		var snapSealed bool
		var snapSealBarrier uint64
		var snapSealedCmdIdx uint64
		var snapOutcomes map[uint64]replication.Watermark
		if !raft.IsEmptySnap(rd.Snapshot) {
			_ = g.storage.ApplySnapshot(rd.Snapshot)
			if cs := rd.Snapshot.GetMetadata().GetConfState(); cs != nil {
				g.confState = cs
			}
			if hasSnapMeta {
				g.snapMeta = snapMeta
				snapOutcomes = propOutcomeMap(snapMeta, w.node.loglet.partitionID, w.node.loglet.epoch)
				g.compactedSeenProps = snapOutcomes
				for id, wm := range snapOutcomes {
					if existing, ok := g.seenProps[id]; !ok || (existing.Index == 0 && wm.Index > 0) {
						g.seenProps[id] = wm
					}
				}
				if snapMeta.LastCmdWM.Index >= g.lastCmdWM.Index {
					g.lastCmdWM = snapMeta.LastCmdWM
				}
				if snapMeta.Sealed && !g.sealed {
					g.sealed = true
					g.sealBarrierIndex = snapMeta.SealBarrierIndex
					snapSealed = true
					snapSealBarrier = snapMeta.SealBarrierIndex
					snapSealedCmdIdx = g.lastCmdWM.Index
				}
			}
			if idx := rd.Snapshot.GetMetadata().GetIndex(); idx > g.appliedIndex {
				g.appliedIndex = idx
			}
			if idx := rd.Snapshot.GetMetadata().GetIndex(); idx > g.commitIndex {
				g.commitIndex = idx
			}
		}
		if len(rd.Entries) > 0 {
			_ = g.storage.Append(rd.Entries)
		}
		if !raft.IsEmptyHardState(rd.HardState) {
			_ = g.storage.SetHardState(rd.HardState)
			if c := rd.HardState.GetCommit(); c > g.commitIndex {
				g.commitIndex = c
			}
		}

		type snapReport struct {
			to     uint64
			status raft.SnapshotStatus
		}
		var snapReports []snapReport
		for _, m := range rd.Messages {
			if m.GetTo() == 0 || m.GetTo() == g.nodeID {
				continue
			}
			sendErr := w.node.loglet.transport.Send(context.Background(), m)
			if m.GetType() == raftpb.MsgSnap {
				status := raft.SnapshotFinish
				if sendErr != nil {
					status = raft.SnapshotFailure
				}
				snapReports = append(snapReports, snapReport{to: m.GetTo(), status: status})
			}
		}

		var summary applySummary
		if len(rd.CommittedEntries) > 0 {
			summary = w.node.loglet.applyCommittedEntries(g, rd.CommittedEntries, true)
		}

		for _, rs := range rd.ReadStates {
			if len(rs.RequestCtx) == len(readCtxKey{}) {
				var rid readCtxKey
				copy(rid[:], rs.RequestCtx)
				if pr, ok := g.pendingReads[rid]; ok {
					pr.readIndex = rs.Index
					pr.ready = true
				}
			}
		}
		for id, pr := range g.pendingReads {
			if pr.ready && g.appliedIndex >= pr.readIndex {
				pr.ch <- readIndexReply{index: pr.readIndex}
				delete(g.pendingReads, id)
			}
		}

		g.rn.Advance(rd)
		for _, sr := range snapReports {
			g.rn.ReportSnapshot(sr.to, sr.status)
		}
		w.updateStatus(g)

		// Resolve committed command proposal waiters BEFORE publishing l.sealed
		// so an Append retry loop can never observe l.sealed==true before its
		// committed outcome is buffered in waiter.ch. Publish l.sealed and
		// l.sealBarrierIndex BEFORE resolving Seal waiters so immediate post-Seal
		// ReadRange/Watermark calls never observe a zero sealBarrierIndex.
		for _, n := range summary.notifications {
			if !n.isSeal {
				w.node.loglet.notifyWaiter(n.propID, n.out)
			}
		}
		if hasSnapMeta && len(snapOutcomes) > 0 {
			w.node.loglet.resolveSnapshotCommandWaiters(snapOutcomes)
		}

		if snapSealed && !summary.sealed {
			summary.sealed = true
			summary.sealBarrierIndex = snapSealBarrier
			summary.sealedCmdIndex = snapSealedCmdIdx
		}
		if summary.sealed {
			w.node.loglet.stateMu.Lock()
			if !w.node.loglet.sealed {
				w.node.loglet.sealed = true
				w.node.loglet.sealing = false
				w.node.loglet.sealBarrierIndex = summary.sealBarrierIndex
				w.node.loglet.sealedCmdIndex = summary.sealedCmdIndex
			}
			w.node.loglet.stateMu.Unlock()
		}
		for _, n := range summary.notifications {
			if n.isSeal {
				w.node.loglet.notifyWaiter(n.propID, n.out)
			}
		}
		if hasSnapMeta && snapMeta.Sealed {
			w.node.loglet.resolveSnapshotSealWaiters(g.lastCmdWM)
		}

		if len(g.pendingReads) > 0 {
			curLead := w.node.leadID.Load()
			for id, pr := range g.pendingReads {
				if curLead == raft.None || (pr.leadID != 0 && curLead != pr.leadID) {
					pr.ch <- readIndexReply{err: errors.New("safekeeper: leader lost or changed during read index")}
					delete(g.pendingReads, id)
				}
			}
		}
	}
}

func (w *skWorker) updateStatus(g *skGroup) {
	st := g.rn.BasicStatus()
	w.node.isLeader.Store(st.RaftState == raft.StateLeader)
	w.node.leadID.Store(st.Lead)
	w.node.commitIndex.Store(g.commitIndex)
	w.node.appliedIndex.Store(g.appliedIndex)
}

func (l *Loglet) applyCommittedEntries(g *skGroup, entries []*raftpb.Entry, notify bool) applySummary {
	var summary applySummary
	for _, e := range entries {
		idx := e.GetIndex()
		if idx <= g.appliedIndex {
			continue
		}
		switch e.GetType() {
		case raftpb.EntryConfChange:
			cc := &raftpb.ConfChange{}
			if proto.Unmarshal(e.GetData(), cc) == nil {
				if cs := g.rn.ApplyConfChange(cc); cs != nil {
					g.confState = cs
				}
			}
		case raftpb.EntryConfChangeV2:
			cc := &raftpb.ConfChangeV2{}
			if proto.Unmarshal(e.GetData(), cc) == nil {
				if cs := g.rn.ApplyConfChange(cc); cs != nil {
					g.confState = cs
				}
			}
		case raftpb.EntryNormal:
			data := e.GetData()
			if len(data) == 0 {
				// Raft leader-election no-op entry: skip cleanly while
				// preserving exact Raft indices on subsequent command entries.
				break
			}
			frame, err := decodeFrame(data)
			if err != nil {
				break
			}
			switch frame.kind {
			case frameKindSeal:
				if frame.epoch != l.epoch {
					break
				}
				if !g.sealed {
					g.sealed = true
					g.sealBarrierIndex = idx
				}
				if !summary.sealed {
					summary.sealed = true
					summary.sealBarrierIndex = g.sealBarrierIndex
					summary.sealedCmdIndex = g.lastCmdWM.Index
				}
				if notify {
					summary.notifications = append(summary.notifications, deferredNotification{
						propID: frame.propID,
						out:    propOutcome{wm: g.lastCmdWM},
						isSeal: true,
					})
				}
			case frameKindCommand:
				if g.sealed && idx > g.sealBarrierIndex {
					if notify {
						summary.notifications = append(summary.notifications, deferredNotification{
							propID: frame.propID,
							out:    propOutcome{err: virtuallog.ErrEpochSealed},
						})
					}
					break
				}
				if frame.env.Watermark.PartitionID != l.partitionID || frame.env.Watermark.Epoch != l.epoch {
					if notify {
						summary.notifications = append(summary.notifications, deferredNotification{
							propID: frame.propID,
							out:    propOutcome{err: virtuallog.ErrFenced},
						})
					}
					break
				}
				if _, dup := g.seenProps[frame.propID]; dup {
					break
				}
				wm := replication.Watermark{
					PartitionID: l.partitionID,
					Epoch:       l.epoch,
					Term:        e.GetTerm(),
					Index:       idx,
				}
				g.seenProps[frame.propID] = wm
				g.lastCmdWM = wm
				if notify {
					summary.notifications = append(summary.notifications, deferredNotification{
						propID: frame.propID,
						out:    propOutcome{wm: wm},
					})
				}
			}
		}
		g.appliedIndex = idx
		if idx > g.commitIndex {
			g.commitIndex = idx
		}
	}
	return summary
}

func (l *Loglet) readCommittedRecords(g *skGroup, fromIndex uint64, limit int) ([]virtuallog.Record, error) {
	maxIndex := g.commitIndex
	if g.sealed && g.sealBarrierIndex > 0 && g.sealBarrierIndex < maxIndex {
		maxIndex = g.sealBarrierIndex
	}
	if maxIndex == 0 {
		return nil, nil
	}
	firstIdx, err := g.storage.FirstIndex()
	if err != nil {
		return nil, err
	}
	snap, err := g.storage.Snapshot()
	if err != nil {
		return nil, err
	}
	snapIdx := snap.GetMetadata().GetIndex()
	if fromIndex > 0 && fromIndex < firstIdx && snapIdx > 0 {
		return nil, fmt.Errorf("%w: requested index %d < first available index %d (compacted through %d)", ErrCompacted, fromIndex, firstIdx, snapIdx)
	}
	if firstIdx > maxIndex {
		return nil, nil
	}

	suffixSeen := make(map[uint64]struct{})
	var out []virtuallog.Record
	done := false
	for cur := firstIdx; cur <= maxIndex && !done; {
		entries, err := g.storage.Entries(cur, maxIndex+1, storageScanBatchBytes)
		if err != nil {
			if errors.Is(err, raft.ErrCompacted) {
				return nil, fmt.Errorf("%w: %v", ErrCompacted, err)
			}
			return nil, err
		}
		if len(entries) == 0 {
			break
		}
		for _, e := range entries {
			idx := e.GetIndex()
			if g.sealed && idx > g.sealBarrierIndex {
				done = true
				break
			}
			if e.GetType() != raftpb.EntryNormal || len(e.GetData()) == 0 {
				continue
			}
			frame, err := decodeFrame(e.GetData())
			if err != nil || frame.kind != frameKindCommand {
				continue
			}
			if frame.env.Watermark.PartitionID != l.partitionID || frame.env.Watermark.Epoch != l.epoch {
				return nil, fmt.Errorf("%w: committed entry at index %d has (%q, epoch %d), want (%q, epoch %d)",
					virtuallog.ErrFenced, idx, frame.env.Watermark.PartitionID, frame.env.Watermark.Epoch, l.partitionID, l.epoch)
			}
			if _, inCompact := g.compactedSeenProps[frame.propID]; inCompact {
				continue
			}
			if _, dup := suffixSeen[frame.propID]; dup {
				continue
			}
			suffixSeen[frame.propID] = struct{}{}

			if idx < fromIndex {
				continue
			}
			env := frame.env
			env.Version = replication.EnvelopeVersionV1
			env.Watermark = replication.Watermark{
				PartitionID: l.partitionID,
				Epoch:       l.epoch,
				Term:        e.GetTerm(),
				Index:       idx,
			}
			rawEnv, err := replication.EncodeEnvelope(env)
			if err != nil {
				return nil, err
			}
			payloadCopy := make([]byte, len(env.Payload))
			copy(payloadCopy, env.Payload)
			out = append(out, virtuallog.Record{
				Watermark:      env.Watermark,
				IdempotencyKey: env.IdempotencyKey,
				Payload:        payloadCopy,
				RawEnvelope:    rawEnv,
			})
			if limit > 0 && len(out) >= limit {
				done = true
				break
			}
		}
		lastSeen := entries[len(entries)-1].GetIndex()
		if lastSeen < cur {
			break
		}
		cur = lastSeen + 1
	}
	return out, nil
}

package safekeeper

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/virtuallog"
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
	// When nil and an Engine with a GroupWALStore is configured, each group
	// automatically attaches via Engine.WALStore.ForGroup(groupKey). Otherwise
	// defaults to NewMemoryWALStore().
	WALFactory func(nodeID uint64) WALStore

	// Engine optionally binds this Loglet to a shared per-node Safekeeper Engine
	// (single-node mode: LocalNodeID defaults to Engine.LocalNodeID()).
	Engine *Engine

	// Engines optionally maps local nodeIDs to shared Safekeeper Engines,
	// allowing an in-process multi-node Loglet quorum to share bounded worker
	// pools and GroupWALStores across many partitions.
	Engines map[uint64]*Engine

	// MaxRetainedEntries, when > 0, is a strictly opt-in retention bound that
	// triggers automatic post-commit local Raft snapshot compaction once
	// uncompacted applied entries exceed MaxRetainedEntries (plus a batch
	// hysteresis margin), bounding in-memory raft.MemoryStorage payload RSS
	// during sustained write bursts. Because local compaction discards older
	// log entries (ReadRange for compacted indices returns ErrCompacted), enable
	// this ONLY when callers/deployments support snapshot catch-up for lagging
	// readers and followers. Defaults to 0 (disabled; entries are retained
	// until CompactBefore is called explicitly).
	MaxRetainedEntries uint64

	// MaxTransferSnapshotBytes bounds the maximum serialized metadata payload
	// (including retained uncompacted command records) permitted when admitting
	// a new voter via AddVoter after a prior compaction. Defaults to
	// DefaultMaxTransferSnapshotBytes (8 MiB) when <= 0 so transfer snapshots
	// stay safely within TCPTransport's 16 MiB frame limit.
	MaxTransferSnapshotBytes int

	// MaxPromoteLagEntries bounds how many Raft log entries a non-voting
	// learner may lag behind the leader's CommitIndex before PromoteLearner
	// permits promotion to a full voter. Defaults to
	// DefaultMaxPromoteLagEntries (64) when 0; set < 0 to require exact
	// zero-lag catch-up (Match >= CommitIndex).
	MaxPromoteLagEntries int

	// PeerAddrs optionally maps initial NodeIDs (or seed peers when Join is
	// true) to local fallback network addresses for PeerUpdater routing and
	// Members() reporting before consensus-replicated addresses are established
	// via AddVoter. PeerAddrs is never encoded into bootstrap Raft log entries
	// so replicas with different local address maps never diverge at bootstrap.
	PeerAddrs map[uint64]string

	// PeerUpdater optionally receives AddPeer/RemovePeer notifications when
	// Raft membership changes are proposed or committed. When nil, Loglet
	// automatically detects if Transport implements PeerUpdater (or
	// AddPeer/RemovePeer).
	PeerUpdater PeerUpdater

	// Join, when true, starts LocalNodeID as a brand-new joining replica of an
	// existing Safekeeper quorum without bootstrapping an initial Raft log.
	// Requires LocalNodeID != 0 (or Engine != nil). Once the existing cluster
	// admits LocalNodeID via AddVoter, the joiner catches up via leader
	// snapshot and/or WAL tail and becomes a full voting member.
	Join bool

	// SafeTimeCloseWindow configures the closed-timestamp lag behind the
	// leader's wall clock emitted piggybacked onto Raft heartbeats for local
	// ReadBoundedStaleness follower reads. Defaults to DefaultSafeTimeCloseWindow
	// (200ms) when <= 0.
	SafeTimeCloseWindow time.Duration

	// InitialCampaignNodeID, when non-zero, designates the specific voting
	// member that should call Campaign() immediately upon startup instead of
	// the default NodeIDs[0]. In single-node mode (LocalNodeID != 0), setting
	// this to a remote peer's ID starts the local node passively without
	// emitting a premature Vote request before the designated successor opens
	// the group. Ignored when Join or DisableInitialCampaign is true.
	InitialCampaignNodeID uint64

	// DisableInitialCampaign, when true, suppresses the startup Campaign()
	// nudge on all local nodes (useful when pre-opening a passive follower for
	// a planned successor epoch before the target primary opens and campaigns).
	DisableInitialCampaign bool

	// World optionally selects the dst.World (goroutines, timers, channels,
	// mutexes) used by this Loglet. When nil, dst.Or(nil) resolves to the real
	// OS World in production and the active simulated World under dsttest.
	World *dst.World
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
	once           dst.Once
	ch             dst.Chan[propOutcome]
	isSeal         bool
	proposeHandled atomic.Uint64
}

func encodeProposeHandled(attempt uint64, proposed bool) uint64 {
	v := attempt << 1
	if proposed {
		v |= 1
	}
	return v
}

func markProposeHandled(counter *atomic.Uint64, attempt uint64, proposed bool) {
	if counter == nil || attempt == 0 {
		return
	}
	val := encodeProposeHandled(attempt, proposed)
	for {
		cur := counter.Load()
		if cur >= val {
			return
		}
		if counter.CompareAndSwap(cur, val) {
			return
		}
	}
}

func (w *propWaiter) resolve(out propOutcome) {
	w.once.Do(func() {
		w.ch.Send(out)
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
	notifications     []deferredNotification
	confNotifications []confNotification
	peerUpdates       []peerUpdate
	confChanged       bool
	sealed            bool
	sealBarrierIndex  uint64
	sealedCmdIndex    uint64
}

type skCmdKind uint8

const (
	skCmdStep skCmdKind = iota + 1
	skCmdPropose
	skCmdProposeConfChange
	skCmdReadIndex
	skCmdReadRange
	skCmdWatermark
	skCmdMembers
	skCmdWake
	skCmdCampaign
	skCmdCompact
	skCmdTransferLeader
	skCmdCancelRead
	skCmdAddGroup
	skCmdRemoveGroup
)

type readCtxKey [16]byte

type skCmd struct {
	kind           skCmdKind
	groupKey       string
	ctx            context.Context
	group          *skGroup
	msg            *raftpb.Message
	data           []byte
	confChange     *raftpb.ConfChangeV2
	fromIndex      uint64
	limit          int
	readCtx        readCtxKey
	compactIndex   uint64
	targetNodeID   uint64
	propErrCh      dst.Chan[error]
	proposeHandled *atomic.Uint64
	proposeAttempt uint64
	wakeFlag       *atomic.Bool
	readIdxCh      dst.Chan[readIndexReply]
	rangeCh        dst.Chan[readRangeReply]
	wmCh           dst.Chan[wmReply]
	membersCh      dst.Chan[membersReply]
	compactErrCh   dst.Chan[error]
	transferCh     dst.Chan[transferCmdReply]
	addErrCh       dst.Chan[error]
	removeDoneCh   dst.Chan[struct{}]
}

type pendingRead struct {
	ch        dst.Chan[readIndexReply]
	leadID    uint64
	readIndex uint64
	ready     bool
	deferred  bool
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

type snapshotRetainedRecord struct {
	PropID         uint64 `json:"prop_id,omitempty"`
	Term           uint64 `json:"term"`
	Index          uint64 `json:"index"`
	IdempotencyKey []byte `json:"idempotency_key,omitempty"`
	Payload        []byte `json:"payload,omitempty"`
}

type safekeeperSnapshotMeta struct {
	Version                    uint32                   `json:"v"`
	PartitionID                string                   `json:"partition_id"`
	Epoch                      uint64                   `json:"epoch"`
	LastCmdWM                  replication.Watermark    `json:"last_cmd_wm"`
	Sealed                     bool                     `json:"sealed"`
	SealBarrierIndex           uint64                   `json:"seal_barrier_index"`
	CompactedIndex             uint64                   `json:"compacted_index,omitempty"`
	LastMemberAddIndex         uint64                   `json:"last_member_add_index,omitempty"`
	LastMemberAddTransferFloor uint64                   `json:"last_member_add_transfer_floor,omitempty"`
	RetainedRecords            []snapshotRetainedRecord `json:"retained_records,omitempty"`
	SeenProps                  []uint64                 `json:"seen_props,omitempty"`
	SeenOutcomes               []snapshotPropOutcome    `json:"seen_outcomes,omitempty"`
	MemberAddrs                map[uint64]string        `json:"member_addrs,omitempty"`
	SeenConfOps                []uint64                 `json:"seen_conf_ops,omitempty"`
	SeenConfOpEntries          []snapshotConfOp         `json:"seen_conf_op_entries,omitempty"`
}

func filterRetainedRecords(src []snapshotRetainedRecord, afterIndex, upToIndex uint64) []snapshotRetainedRecord {
	if len(src) == 0 {
		return nil
	}
	var out []snapshotRetainedRecord
	for _, r := range src {
		if r.Index <= afterIndex || (upToIndex > 0 && r.Index > upToIndex) {
			continue
		}
		cp := r
		if len(r.IdempotencyKey) > 0 {
			cp.IdempotencyKey = append([]byte(nil), r.IdempotencyKey...)
		}
		if len(r.Payload) > 0 {
			cp.Payload = append([]byte(nil), r.Payload...)
		}
		out = append(out, cp)
	}
	if len(out) > 1 {
		slices.SortFunc(out, func(a, b snapshotRetainedRecord) int {
			if a.Index < b.Index {
				return -1
			}
			if a.Index > b.Index {
				return 1
			}
			return 0
		})
	}
	return out
}

func (l *Loglet) materializeRetainedRecord(sr snapshotRetainedRecord) (virtuallog.Record, error) {
	payloadCopy := make([]byte, len(sr.Payload))
	copy(payloadCopy, sr.Payload)
	idempKey := string(sr.IdempotencyKey)
	wm := replication.Watermark{
		PartitionID: l.partitionID,
		Epoch:       l.epoch,
		Term:        sr.Term,
		Index:       sr.Index,
	}
	env := replication.CommandEnvelope{
		Version:        replication.EnvelopeVersionV1,
		Watermark:      wm,
		IdempotencyKey: idempKey,
		Payload:        payloadCopy,
	}
	rawEnv, err := replication.EncodeEnvelope(env)
	if err != nil {
		return virtuallog.Record{}, err
	}
	return virtuallog.Record{
		Watermark:      wm,
		IdempotencyKey: idempKey,
		Payload:        payloadCopy,
		RawEnvelope:    rawEnv,
	}, nil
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
	n += len(meta.RetainedRecords)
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
	for _, rec := range meta.RetainedRecords {
		if rec.PropID == 0 {
			continue
		}
		if existing, ok := out[rec.PropID]; !ok || existing.Index == 0 {
			out[rec.PropID] = replication.Watermark{
				PartitionID: partitionID,
				Epoch:       epoch,
				Term:        rec.Term,
				Index:       rec.Index,
			}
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
	if len(meta.MemberAddrs) > 0 {
		clean := cloneMemberAddrs(meta.MemberAddrs)
		if len(clean) == 0 {
			meta.MemberAddrs = nil
		} else {
			meta.MemberAddrs = clean
		}
	}
	if len(meta.SeenConfOps) > 0 {
		dedup := append([]uint64(nil), meta.SeenConfOps...)
		slices.Sort(dedup)
		meta.SeenConfOps = slices.Compact(dedup)
	}
	if len(meta.SeenConfOpEntries) > 0 {
		dedup := append([]snapshotConfOp(nil), meta.SeenConfOpEntries...)
		slices.SortFunc(dedup, func(a, b snapshotConfOp) int {
			if a.OpID < b.OpID {
				return -1
			}
			if a.OpID > b.OpID {
				return 1
			}
			return 0
		})
		meta.SeenConfOpEntries = slices.CompactFunc(dedup, func(a, b snapshotConfOp) bool {
			return a.OpID == b.OpID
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
	key                        string
	nodeID                     uint64
	partitionID                string
	epoch                      uint64
	loglet                     *Loglet
	binding                    *skNodeBinding
	rn                         *raft.RawNode
	storage                    *raft.MemoryStorage
	wal                        WALStore
	confState                  *raftpb.ConfState
	compactedIndex             uint64
	compactedConfState         *raftpb.ConfState
	lastMemberAddIndex         uint64
	lastMemberAddTransferFloor uint64
	snapshotRetainedRecords    []snapshotRetainedRecord
	memberAddrs                map[uint64]string
	seenConfOps                map[uint64]uint64
	compactedSeenConfOps       map[uint64]uint64
	peerUpdater                PeerUpdater
	peerUpdaterScoped          bool
	evicted                    bool
	evictionHandled            bool
	snapMeta                   safekeeperSnapshotMeta
	appliedIndex               uint64
	appliedTerm                uint64
	commitIndex                uint64
	lastSavedTerm              uint64
	lastSavedVote              uint64
	sealed                     bool
	sealBarrierIndex           uint64
	lastCmdWM                  replication.Watermark
	compactedSeenProps         map[uint64]replication.Watermark
	seenProps                  map[uint64]replication.Watermark
	seenPropFirstIdx           map[uint64]uint64
	idleTicks                  int
	quiescent                  bool
	walErr                     error
	pendingWALCompactIdx       uint64
	pendingReads               map[readCtxKey]*pendingRead

	safeTimePeerAckTerm uint64
	safeTimePeerAckNs   map[uint64]int64
	safeTimeClosedTS    int64
	safeTimeReqIndex    uint64
	safeTimeTerm        uint64
}

type skWorker struct {
	node     *skNode
	shardIdx int
	inbox    dst.Chan[skCmd]
	tickCh   dst.Chan[struct{}]
	groups   map[string]*skGroup
	stopCh   dst.Chan[struct{}]
	doneCh   dst.Chan[struct{}]
}

type skNode struct {
	id           uint64
	tickInterval time.Duration
	world        *dst.World

	mu         dst.Mutex
	stopped    bool
	doneClosed bool
	workers    []*skWorker
	stopTickCh dst.Chan[struct{}]
	tickDoneCh dst.Chan[struct{}]
	doneCh     dst.Chan[struct{}]
}

func worldGo(w *dst.World, fn func()) {
	w = dst.Or(w)
	if !dst.Simulated(w) {
		go fn()
		return
	}
	w.Go(fn)
}

type nodeLeadState struct {
	leadID   uint64
	term     uint64
	isLeader bool
}

var zeroNodeLeadState = &nodeLeadState{}

type skNodeBinding struct {
	node       *skNode
	engine     *Engine
	shared     bool
	id         uint64
	groupKey   string
	transport  Transport
	doneCh     dst.Chan[struct{}]
	detachOnce dst.Once
	unregOnce  dst.Once

	leadState    atomic.Pointer[nodeLeadState]
	quiescent    atomic.Bool
	evicted      atomic.Bool
	wakePending  atomic.Bool
	commitIndex  atomic.Uint64
	appliedIndex atomic.Uint64
}

func (b *skNodeBinding) loadLeadState() nodeLeadState {
	if s := b.leadState.Load(); s != nil {
		return *s
	}
	return nodeLeadState{}
}

func (b *skNodeBinding) storeLeadState(leadID, term uint64, isLeader bool) nodeLeadState {
	next := zeroNodeLeadState
	if leadID != 0 || term != 0 || isLeader {
		next = &nodeLeadState{leadID: leadID, term: term, isLeader: isLeader}
	}
	if prev := b.leadState.Swap(next); prev != nil {
		return *prev
	}
	return nodeLeadState{}
}

func (b *skNodeBinding) markEvicted() {
	b.evicted.Store(true)
	b.leadState.Store(zeroNodeLeadState)
	b.quiescent.Store(false)
}

func (b *skNodeBinding) unregisterTransport() {
	b.unregOnce.Do(func() {
		if b.transport != nil {
			b.transport.Unregister(b.id)
		}
	})
}

func (b *skNodeBinding) markDetached() {
	b.leadState.Store(zeroNodeLeadState)
	b.quiescent.Store(false)
	b.wakePending.Store(false)
	b.detachOnce.Do(func() {
		b.doneCh.Close()
	})
}

func (b *skNodeBinding) tryWake(groupKey string) bool {
	if !b.wakePending.CompareAndSwap(false, true) {
		return false
	}
	if !b.tryEnqueue(skCmd{
		kind:     skCmdWake,
		groupKey: groupKey,
		wakeFlag: &b.wakePending,
	}) {
		b.wakePending.Store(false)
		return false
	}
	return true
}

func (b *skNodeBinding) tryEnqueue(cmd skCmd) bool {
	return b.node.tryEnqueue(cmd)
}

func (b *skNodeBinding) enqueueContext(ctx context.Context, cmd skCmd) error {
	return b.node.enqueueContext(ctx, cmd)
}

func (b *skNodeBinding) enqueue(cmd skCmd) bool {
	return b.node.enqueue(cmd)
}

// Loglet implements virtuallog.Loglet over a disaggregated WAL-only
// go.etcd.io/raft/v3 Safekeeper quorum.
type Loglet struct {
	partitionID              string
	epoch                    uint64
	groupKey                 string
	nodeIDs                  []uint64
	localNodeID              uint64
	join                     bool
	seedPeerAddrs            map[uint64]string
	peerUpdater              PeerUpdater
	peers                    []raft.Peer
	workerCount              int
	tickInterval             time.Duration
	electionTick             int
	heartbeatTick            int
	quiesceIdleTicks         int
	safeTimeCloseWindow      time.Duration
	safeTimeFrontier         atomic.Pointer[virtuallog.SafeTimeFrontier]
	maxRetainedEntries       uint64
	maxTransferSnapshotBytes int
	maxPromoteLagEntries     int
	transport                Transport
	cfgTransport             Transport
	world                    *dst.World
	engines                  map[uint64]*Engine

	nodesMu dst.RWMutex
	nodes   map[uint64]*skNodeBinding
	wals    map[uint64]WALStore

	stateMu          dst.RWMutex
	sealing          bool
	sealed           bool
	sealBarrierIndex uint64
	sealedCmdIndex   uint64
	closed           bool
	closedCh         dst.Chan[struct{}]

	evictedOnce dst.Once
	evictedCh   dst.Chan[struct{}]

	confChangeSem dst.Chan[struct{}]
	confWaitersMu dst.Mutex
	confWaiters   map[uint64]*confWaiter

	peerRouteMu           dst.Mutex
	committedRoutes       map[uint64]string
	appliedRoutesByNode   map[uint64]map[uint64]string
	pendingSeedRoutes     map[uint64]map[uint64]string
	scopedUpdaters        map[uint64]PeerUpdater
	scopedInstalledPeers  map[uint64]map[uint64]struct{}
	cleanedRouteNodes     map[uint64]struct{}
	provisionalRoutes     map[uint64]provisionalPeerRoute
	peerRouteRetryPending atomic.Bool

	waitersMu  dst.Mutex
	waiters    map[uint64]*propWaiter
	propIDMask uint64
	nextPropID atomic.Uint64
	nextReadID atomic.Uint64

	transferWaitersMu    dst.Mutex
	transferWaiters      map[uint64]*transferWaiter
	transferWaiterCount  atomic.Int32
	nextTransferWaiterID atomic.Uint64

	leadNotifyMu dst.Mutex
	leadNotifyCh dst.Chan[struct{}]
}

var (
	_ virtuallog.Loglet                      = (*Loglet)(nil)
	_ virtuallog.LinearizableWatermarkReader = (*Loglet)(nil)
	_ virtuallog.PartitionIDProvider         = (*Loglet)(nil)
)

func newBootPropIDMask() (uint64, error) {
	return newBootPropIDMaskForWorld(nil)
}

func newBootPropIDMaskForWorld(w *dst.World) (uint64, error) {
	w = dst.Or(w)
	if dst.Simulated(w) {
		rng := w.Rand()
		for {
			if mask := rng.Uint64(); mask != 0 {
				return mask, nil
			}
		}
	}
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
	return newClusterLoglet(context.Background(), cfg)
}

func newClusterLoglet(ctx context.Context, cfg Config) (*Loglet, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(cfg.PartitionID) == "" {
		return nil, fmt.Errorf("%w: partition_id is empty", virtuallog.ErrInvalidConfig)
	}
	if cfg.Epoch == 0 {
		return nil, fmt.Errorf("%w: epoch must be >= 1", virtuallog.ErrInvalidConfig)
	}
	if cfg.Engine != nil && len(cfg.Engines) > 0 {
		return nil, fmt.Errorf("%w: cannot specify both Engine and Engines", virtuallog.ErrInvalidConfig)
	}
	localNodeID := cfg.LocalNodeID
	var engines map[uint64]*Engine
	if cfg.Engine != nil {
		if cfg.Engine.closed.Load() {
			return nil, virtuallog.ErrClosed
		}
		if localNodeID == 0 {
			localNodeID = cfg.Engine.localNodeID
		} else if localNodeID != cfg.Engine.localNodeID {
			return nil, fmt.Errorf("%w: local_node_id %d does not match engine LocalNodeID %d",
				virtuallog.ErrInvalidConfig, localNodeID, cfg.Engine.localNodeID)
		}
		engines = map[uint64]*Engine{localNodeID: cfg.Engine}
	} else if len(cfg.Engines) > 0 {
		engines = make(map[uint64]*Engine, len(cfg.Engines))
		for id, eng := range cfg.Engines {
			if eng == nil {
				continue
			}
			if eng.closed.Load() {
				return nil, virtuallog.ErrClosed
			}
			if eng.localNodeID != id {
				return nil, fmt.Errorf("%w: Engines[%d] has LocalNodeID %d",
					virtuallog.ErrInvalidConfig, id, eng.localNodeID)
			}
			engines[id] = eng
		}
	}

	if cfg.Join && localNodeID == 0 {
		return nil, fmt.Errorf("%w: Join requires LocalNodeID >= 1 (or Engine)", virtuallog.ErrInvalidConfig)
	}

	nodeIDs := cfg.NodeIDs
	if len(nodeIDs) == 0 && !cfg.Join {
		nodeIDs = []uint64{1, 2, 3}
	}
	seedPeerAddrs := cloneMemberAddrs(cfg.PeerAddrs)

	seen := make(map[uint64]struct{}, len(nodeIDs)+1)
	peers := make([]raft.Peer, 0, len(nodeIDs))
	cleanIDs := make([]uint64, 0, len(nodeIDs)+1)
	for _, id := range nodeIDs {
		if id == 0 {
			return nil, fmt.Errorf("%w: node ID must be >= 1", virtuallog.ErrInvalidConfig)
		}
		if _, dup := seen[id]; dup {
			return nil, fmt.Errorf("%w: duplicate node ID %d", virtuallog.ErrInvalidConfig, id)
		}
		seen[id] = struct{}{}
		cleanIDs = append(cleanIDs, id)
		if !cfg.Join {
			// Keep bootstrap EntryConfChange payloads strictly deterministic
			// across all replicas (never embed local Config.PeerAddrs).
			peers = append(peers, raft.Peer{ID: id})
		}
	}

	startIDs := cleanIDs
	if localNodeID != 0 {
		if _, ok := seen[localNodeID]; !ok {
			if !cfg.Join {
				return nil, fmt.Errorf("%w: local_node_id %d not in node_ids", virtuallog.ErrInvalidConfig, localNodeID)
			}
			seen[localNodeID] = struct{}{}
			cleanIDs = append(cleanIDs, localNodeID)
		}
		startIDs = []uint64{localNodeID}
	}
	if !cfg.Join && cfg.InitialCampaignNodeID != 0 {
		if _, ok := seen[cfg.InitialCampaignNodeID]; !ok {
			return nil, fmt.Errorf("%w: initial_campaign_node_id %d not in node_ids", virtuallog.ErrInvalidConfig, cfg.InitialCampaignNodeID)
		}
	}

	workerCount := cfg.WorkerCount
	if workerCount <= 0 {
		workerCount = 2
	}
	tickInterval := cfg.TickInterval
	if tickInterval <= 0 {
		if cfg.Engine != nil {
			tickInterval = cfg.Engine.tickInterval
		} else {
			for _, id := range startIDs {
				if eng := engines[id]; eng != nil {
					tickInterval = eng.tickInterval
					break
				}
			}
		}
		if tickInterval <= 0 {
			tickInterval = 10 * time.Millisecond
		}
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

	groupKey := fmt.Sprintf("%s#%d", cfg.PartitionID, cfg.Epoch)
	usingEngines := len(engines) > 0

	defaultTransport := cfg.Transport
	if defaultTransport == nil && usingEngines {
		for _, id := range startIDs {
			if eng := engines[id]; eng != nil && eng.transport != nil {
				defaultTransport = eng.transport
				break
			}
		}
	}
	if defaultTransport == nil {
		defaultTransport = NewMemoryTransport(1)
	}
	logletTransport := defaultTransport
	if usingEngines {
		if stp, ok := defaultTransport.(ScopedTransportProvider); ok {
			logletTransport = stp.ScopedTransport(groupKey)
		}
	}

	w := dst.Or(cfg.World)
	propIDMask, err := newBootPropIDMaskForWorld(w)
	if err != nil {
		return nil, err
	}

	maxTransferSnapBytes := cfg.MaxTransferSnapshotBytes
	if maxTransferSnapBytes <= 0 {
		maxTransferSnapBytes = DefaultMaxTransferSnapshotBytes
	}

	safeTimeCloseWindow := cfg.SafeTimeCloseWindow
	if safeTimeCloseWindow <= 0 {
		safeTimeCloseWindow = DefaultSafeTimeCloseWindow
	}

	l := &Loglet{
		partitionID:              cfg.PartitionID,
		epoch:                    cfg.Epoch,
		groupKey:                 groupKey,
		nodeIDs:                  cleanIDs,
		localNodeID:              localNodeID,
		join:                     cfg.Join,
		seedPeerAddrs:            seedPeerAddrs,
		peerUpdater:              cfg.PeerUpdater,
		peers:                    peers,
		workerCount:              workerCount,
		tickInterval:             tickInterval,
		electionTick:             electionTick,
		heartbeatTick:            heartbeatTick,
		quiesceIdleTicks:         quiesceIdleTicks,
		safeTimeCloseWindow:      safeTimeCloseWindow,
		maxRetainedEntries:       cfg.MaxRetainedEntries,
		maxTransferSnapshotBytes: maxTransferSnapBytes,
		maxPromoteLagEntries:     cfg.MaxPromoteLagEntries,
		transport:                logletTransport,
		cfgTransport:             cfg.Transport,
		world:                    w,
		engines:                  engines,
		nodes:                    make(map[uint64]*skNodeBinding, len(startIDs)),
		wals:                     make(map[uint64]WALStore, len(startIDs)),
		confChangeSem:            dst.MakeChan[struct{}](w, 1),
		confWaiters:              make(map[uint64]*confWaiter),
		committedRoutes:          make(map[uint64]string),
		appliedRoutesByNode:      make(map[uint64]map[uint64]string),
		pendingSeedRoutes:        make(map[uint64]map[uint64]string),
		scopedUpdaters:           make(map[uint64]PeerUpdater),
		scopedInstalledPeers:     make(map[uint64]map[uint64]struct{}),
		cleanedRouteNodes:        make(map[uint64]struct{}),
		provisionalRoutes:        make(map[uint64]provisionalPeerRoute),
		waiters:                  make(map[uint64]*propWaiter),
		propIDMask:               propIDMask,
		closedCh:                 dst.MakeChan[struct{}](w, 0),
		evictedCh:                dst.MakeChan[struct{}](w, 0),
		transferWaiters:          make(map[uint64]*transferWaiter),
		leadNotifyCh:             dst.MakeChan[struct{}](w, 0),
	}

	for _, id := range startIDs {
		if err := ctx.Err(); err != nil {
			_ = l.Close()
			return nil, err
		}
		var wal WALStore
		if cfg.WALFactory != nil {
			wal = cfg.WALFactory(id)
		} else if eng := engines[id]; eng != nil && eng.walStore != nil {
			wal = eng.walStore.ForGroup(groupKey)
		} else {
			wal = NewMemoryWALStore()
		}
		l.nodesMu.Lock()
		l.wals[id] = wal
		if err := ctx.Err(); err != nil {
			l.nodesMu.Unlock()
			_ = l.Close()
			return nil, err
		}
		binding, err := l.startNodeLocked(ctx, id, wal)
		if err != nil {
			l.nodesMu.Unlock()
			_ = l.Close()
			return nil, err
		}
		l.nodes[id] = binding
		l.nodesMu.Unlock()
	}

	l.stateMu.RLock()
	closed := l.closed
	l.stateMu.RUnlock()
	if closed {
		return nil, virtuallog.ErrClosed
	}

	if l.allNodesEvicted() {
		l.evictedOnce.Do(func() {
			l.evictedCh.Close()
		})
	}

	// Nudge the designated (or first) non-evicted voting node to campaign
	// promptly so fresh clusters elect rapidly. Never nudge a fresh joining
	// replica (Config.Join == true) or when DisableInitialCampaign is set.
	if !l.join && !cfg.DisableInitialCampaign && len(cleanIDs) > 0 {
		campaignID := cfg.InitialCampaignNodeID
		if campaignID == 0 {
			campaignID = cleanIDs[0]
		}
		l.nodesMu.RLock()
		target := l.nodes[campaignID]
		l.nodesMu.RUnlock()
		if target != nil && !target.evicted.Load() {
			target.enqueue(skCmd{kind: skCmdCampaign, groupKey: l.groupKey})
		}
	}
	return l, nil
}

// NudgeCampaign nudges the local voting member (or NodeIDs[0] in multi-node
// mode) to start an election immediately if no leader is currently known.
// Safe to call idempotently on an already-open group: if a leader already
// exists, the worker ignores the nudge without disrupting leadership.
func (l *Loglet) NudgeCampaign() {
	if l.join || l.LeaderID() != 0 {
		return
	}
	l.stateMu.RLock()
	closed := l.closed
	l.stateMu.RUnlock()
	if closed {
		return
	}
	campaignID := l.localNodeID
	if campaignID == 0 && len(l.nodeIDs) > 0 {
		campaignID = l.nodeIDs[0]
	}
	if campaignID == 0 {
		return
	}
	l.nodesMu.RLock()
	target := l.nodes[campaignID]
	l.nodesMu.RUnlock()
	if target != nil && !target.evicted.Load() {
		target.tryEnqueue(skCmd{kind: skCmdCampaign, groupKey: l.groupKey})
	}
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

// LiveNodeIDs returns the IDs of currently running, non-evicted Safekeeper nodes.
func (l *Loglet) LiveNodeIDs() []uint64 {
	l.nodesMu.RLock()
	defer l.nodesMu.RUnlock()
	out := make([]uint64, 0, len(l.nodes))
	for _, id := range l.nodeIDs {
		if n := l.nodes[id]; n != nil && !n.evicted.Load() {
			out = append(out, id)
		}
	}
	return out
}

// LeaderID returns the currently elected Raft leader node ID, or 0 if unknown.
// In single-node multi-process mode (Config.LocalNodeID != 0) or when a remote
// dynamically joined peer leads the quorum, this returns the known remote
// leader ID even though that leader does not run in this Loglet.
func (l *Loglet) LeaderID() uint64 {
	l.nodesMu.RLock()
	defer l.nodesMu.RUnlock()
	var (
		bestID   uint64
		bestTerm uint64
	)
	for _, id := range l.nodeIDs {
		if n := l.nodes[id]; n != nil && !n.evicted.Load() {
			ls := n.loadLeadState()
			if ls.isLeader && (bestID == 0 || ls.term > bestTerm) {
				bestID = id
				bestTerm = ls.term
			}
		}
	}
	if bestID != 0 {
		return bestID
	}
	for _, id := range l.nodeIDs {
		if n := l.nodes[id]; n != nil && !n.evicted.Load() {
			ls := n.loadLeadState()
			if ls.leadID != 0 {
				_, isLocal := l.wals[ls.leadID]
				if l.localNodeID != 0 || !isLocal || (l.nodes[ls.leadID] != nil && !l.nodes[ls.leadID].evicted.Load()) {
					if bestID == 0 || ls.term > bestTerm {
						bestID = ls.leadID
						bestTerm = ls.term
					}
				}
			}
		}
	}
	return bestID
}

// WaitLeader blocks until a quorum leader is elected, the Loglet closes or is
// evicted, or ctx expires.
func (l *Loglet) WaitLeader(ctx context.Context) (uint64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	w := dst.Or(l.world)
	if dst.Simulated(w) {
		ticker := w.NewTicker(l.tickInterval)
		defer ticker.Stop()
		doneCh := dst.Done(ctx)
		closedCh := l.closedCh
		evictedCh := l.evictedCh
		for {
			leadCh := l.leaderChangeChan()
			if _, _, closed := l.closedCh.TryRecv(); closed {
				return 0, virtuallog.ErrClosed
			}
			if _, _, evicted := l.evictedCh.TryRecv(); evicted {
				return 0, ErrNodeEvicted
			}
			if id := l.LeaderID(); id != 0 {
				return id, nil
			}
			if l.allNodesEvicted() {
				return 0, ErrNodeEvicted
			}
			l.WakeAll()
			var retErr error
			dst.Select(w,
				dst.OnRecv(closedCh, func(_ struct{}, _ bool) { retErr = virtuallog.ErrClosed }),
				dst.OnRecv(evictedCh, func(_ struct{}, _ bool) { retErr = ErrNodeEvicted }),
				dst.OnRecv(doneCh, func(_ struct{}, _ bool) { retErr = ctx.Err() }),
				dst.OnRecv(leadCh, nil),
				dst.OnRecv(ticker.C, nil),
			)
			if retErr != nil {
				return 0, retErr
			}
		}
	}
	ticker := time.NewTicker(l.tickInterval)
	defer ticker.Stop()
	for {
		leadCh := l.leaderChangeChan()
		select {
		case <-l.closedCh.Raw():
			return 0, virtuallog.ErrClosed
		case <-l.evictedCh.Raw():
			return 0, ErrNodeEvicted
		default:
		}
		if id := l.LeaderID(); id != 0 {
			return id, nil
		}
		if l.allNodesEvicted() {
			return 0, ErrNodeEvicted
		}
		l.WakeAll()
		select {
		case <-l.closedCh.Raw():
			return 0, virtuallog.ErrClosed
		case <-l.evictedCh.Raw():
			return 0, ErrNodeEvicted
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-leadCh.Raw():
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
// Outstanding wake commands per node binding are coalesced so concurrent
// retry timers cannot flood worker inboxes under backlog.
func (l *Loglet) WakeAll() {
	l.wakeAllExcept(nil)
}

func (l *Loglet) wakeAllExcept(skip *skNodeBinding) {
	l.nodesMu.RLock()
	defer l.nodesMu.RUnlock()
	for _, id := range slices.Sorted(maps.Keys(l.nodes)) {
		if n := l.nodes[id]; n != nil && n != skip {
			n.tryWake(l.groupKey)
		}
	}
}

// KillNode abruptly stops nodeID's worker pool (or detaches this group from a
// shared Engine) and unregisters it from the Transport while preserving its
// durable WALStore for later RestartNode.
func (l *Loglet) KillNode(nodeID uint64) error {
	l.nodesMu.Lock()
	binding, ok := l.nodes[nodeID]
	if !ok || binding == nil {
		l.nodesMu.Unlock()
		return fmt.Errorf("safekeeper: node %d is not running", nodeID)
	}
	delete(l.nodes, nodeID)
	l.nodesMu.Unlock()

	binding.unregisterTransport()
	if binding.shared {
		binding.engine.detachGroup(binding.groupKey)
	} else {
		binding.node.stop()
	}
	binding.markDetached()
	l.cleanupNodePeerRoutes(nodeID)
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
	node, err := l.startNodeLocked(context.Background(), nodeID, wal)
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
	if l.allNodesEvicted() {
		return replication.Watermark{}, ErrNodeEvicted
	}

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

	w := dst.Or(l.world)
	if targetNodeID != 0 {
		node := l.getNode(targetNodeID)
		if node == nil {
			return replication.Watermark{}, fmt.Errorf("safekeeper: target node %d is not running", targetNodeID)
		}
		if err := l.submitProposalToNode(ctx, node, rawFrame); err != nil {
			return replication.Watermark{}, err
		}
		var (
			out    propOutcome
			ctxErr error
		)
		dst.Select2(w,
			dst.OnRecv(waiter.ch, func(v propOutcome, _ bool) { out = v }),
			dst.OnRecv(dst.Done(ctx), func(_ struct{}, _ bool) { ctxErr = ctx.Err() }),
		)
		if ctxErr != nil {
			return replication.Watermark{}, ctxErr
		}
		return out.wm, out.err
	}

	retryInterval := l.tickInterval * time.Duration(l.electionTick)
	if retryInterval < 50*time.Millisecond {
		retryInterval = 50 * time.Millisecond
	}
	simWorld := dst.Simulated(w)
	var retryTimer *time.Timer
	var simRetryTimer *dst.Timer
	if simWorld {
		simRetryTimer = w.NewTimer(retryInterval)
		defer simRetryTimer.Stop()
	} else {
		defer func() {
			if retryTimer != nil {
				releaseRetryTimer(retryTimer)
			}
		}()
	}

	var attemptedNode *skNodeBinding
	var attemptSeq uint64
	var everEnqueued bool
	var waitGraceAfterHandle bool
	retryWake := func() {
		if attemptedNode != nil && (waiter.proposeHandled.Load()>>1) < attemptSeq {
			if _, _, detached := attemptedNode.doneCh.TryRecv(); !detached {
				l.wakeAllExcept(attemptedNode)
				return
			}
		}
		l.WakeAll()
	}
	for {
		// Check waiter.ch BEFORE l.sealed/l.closed so an already-committed
		// append whose outcome is buffered never falsely returns ErrEpochSealed.
		if out, ok, received := waiter.ch.TryRecv(); received && ok {
			return out.wm, out.err
		}

		l.stateMu.RLock()
		sealed := l.sealed
		sealing := l.sealing
		closed := l.closed
		l.stateMu.RUnlock()
		if sealed || (sealing && !everEnqueued) {
			if out, ok, received := waiter.ch.TryRecv(); received && ok {
				return out.wm, out.err
			}
			return replication.Watermark{}, virtuallog.ErrEpochSealed
		}
		if closed {
			if out, ok, received := waiter.ch.TryRecv(); received && ok {
				return out.wm, out.err
			}
			return replication.Watermark{}, virtuallog.ErrClosed
		}
		if l.allNodesEvicted() {
			if out, ok, received := waiter.ch.TryRecv(); received && ok {
				return out.wm, out.err
			}
			return replication.Watermark{}, ErrNodeEvicted
		}

		// Capture leadership notification channel BEFORE picking/submitting a
		// proposal so we never miss a fast TransferLeader transition that
		// finishes before we enter select below.
		leadCh := l.leaderChangeChan()

		// Do not re-enqueue a duplicate proposal while a previous fire-and-forget
		// attempt is still queued in attemptedNode's worker inbox, while a Seal is
		// in-flight for an already-enqueued attempt, or during the one-interval
		// commit grace period after Raft accepts it on the leader.
		skipEnqueue := sealing
		if attemptedNode != nil {
			if _, _, detached := attemptedNode.doneCh.TryRecv(); detached {
				attemptedNode = nil
				waitGraceAfterHandle = false
			} else if !skipEnqueue {
				handled := waiter.proposeHandled.Load()
				handledSeq := handled >> 1
				if handledSeq < attemptSeq {
					if curLeader := l.LeaderID(); curLeader == 0 || curLeader == attemptedNode.id {
						skipEnqueue = true
					}
				} else if handledSeq == attemptSeq && (handled&1) != 0 && waitGraceAfterHandle {
					waitGraceAfterHandle = false
					if curLeader := l.LeaderID(); curLeader == 0 || curLeader == attemptedNode.id {
						skipEnqueue = true
					}
				}
			}
		}
		if !skipEnqueue {
			node := l.pickProposalNode()
			if node != nil {
				attemptSeq++
				// Fire-and-forget enqueue avoids allocating a per-Append reply
				// channel and waiting for a synchronous skWorker round-trip when
				// targetNodeID == 0; commit outcomes arrive on waiter.ch while
				// failover, eviction, and closure are handled by the select below.
				if err := node.enqueueContext(ctx, skCmd{
					kind:           skCmdPropose,
					groupKey:       l.groupKey,
					data:           rawFrame,
					proposeHandled: &waiter.proposeHandled,
					proposeAttempt: attemptSeq,
				}); err == nil {
					attemptedNode = node
					everEnqueued = true
					waitGraceAfterHandle = true
				} else {
					markProposeHandled(&waiter.proposeHandled, attemptSeq, false)
					attemptedNode = nil
					waitGraceAfterHandle = false
					if ctxErr := ctx.Err(); ctxErr != nil {
						if out, ok, received := waiter.ch.TryRecv(); received && ok {
							return out.wm, out.err
						}
						return replication.Watermark{}, ctxErr
					}
				}
			}
		}

		if simWorld {
			simRetryTimer.Reset(retryInterval)
			var (
				gotOut bool
				outVal propOutcome
				retErr error
			)
			dst.Select(w,
				dst.OnRecv(waiter.ch, func(v propOutcome, _ bool) {
					gotOut = true
					outVal = v
				}),
				dst.OnRecv(l.closedCh, func(_ struct{}, _ bool) {
					retErr = virtuallog.ErrClosed
				}),
				dst.OnRecv(l.evictedCh, func(_ struct{}, _ bool) {
					if out, ok, received := waiter.ch.TryRecv(); received && ok {
						gotOut = true
						outVal = out
					} else {
						retErr = ErrNodeEvicted
					}
				}),
				dst.OnRecv(dst.Done(ctx), func(_ struct{}, _ bool) {
					retErr = ctx.Err()
				}),
				dst.OnRecv(leadCh, nil),
				dst.OnRecv(simRetryTimer.C, func(_ time.Time, _ bool) {
					retryWake()
				}),
			)
			if gotOut {
				return outVal.wm, outVal.err
			}
			if retErr != nil {
				return replication.Watermark{}, retErr
			}
			continue
		}

		if retryTimer == nil {
			retryTimer = acquireRetryTimer(retryInterval)
		} else {
			retryTimer.Reset(retryInterval)
		}
		select {
		case out := <-waiter.ch.Raw():
			return out.wm, out.err
		case <-l.closedCh.Raw():
			return replication.Watermark{}, virtuallog.ErrClosed
		case <-l.evictedCh.Raw():
			if out, ok, received := waiter.ch.TryRecv(); received && ok {
				return out.wm, out.err
			}
			return replication.Watermark{}, ErrNodeEvicted
		case <-ctx.Done():
			return replication.Watermark{}, ctx.Err()
		case <-leadCh.Raw():
			// Fast wakeup on leadership change (e.g., TransferLeader) so
			// in-flight proposals dropped during leadTransferee re-submit to
			// the new leader in <1ms instead of waiting for retryTimer.
		case <-retryTimer.C:
			// Wake peers (skipping attemptedNode while its proposal is still queued)
			// in case quorum is quiescent or leader changed.
			retryWake()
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
	w := dst.Or(l.world)
	simWorld := dst.Simulated(w)
	var retryTimer *time.Timer
	var simRetryTimer *dst.Timer
	if simWorld {
		simRetryTimer = w.NewTimer(retryInterval)
		defer simRetryTimer.Stop()
	} else {
		retryTimer = time.NewTimer(retryInterval)
		defer retryTimer.Stop()
	}

	for {
		node := l.pickProposalNode()
		if node != nil {
			_ = l.submitProposalToNode(ctx, node, rawFrame)
		}
		if simWorld {
			simRetryTimer.Reset(retryInterval)
			var (
				gotOut bool
				outVal propOutcome
				retErr error
			)
			dst.Select(w,
				dst.OnRecv(waiter.ch, func(v propOutcome, _ bool) {
					gotOut = true
					outVal = v
				}),
				dst.OnRecv(l.closedCh, func(_ struct{}, _ bool) {
					retErr = virtuallog.ErrClosed
				}),
				dst.OnRecv(l.evictedCh, func(_ struct{}, _ bool) {
					retErr = ErrNodeEvicted
				}),
				dst.OnRecv(dst.Done(ctx), func(_ struct{}, _ bool) {
					retErr = ctx.Err()
				}),
				dst.OnRecv(simRetryTimer.C, func(_ time.Time, _ bool) {
					l.WakeAll()
				}),
			)
			if gotOut {
				if outVal.err != nil {
					l.stateMu.Lock()
					if !l.sealed {
						l.sealing = false
					}
					l.stateMu.Unlock()
					return 0, outVal.err
				}
				l.stateMu.Lock()
				l.sealed = true
				l.sealing = false
				l.sealedCmdIndex = outVal.wm.Index
				l.stateMu.Unlock()
				return outVal.wm.Index, nil
			}
			if retErr != nil {
				l.stateMu.Lock()
				if !l.sealed {
					l.sealing = false
				}
				l.stateMu.Unlock()
				return 0, retErr
			}
			continue
		}
		retryTimer.Reset(retryInterval)
		select {
		case out := <-waiter.ch.Raw():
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
		case <-l.closedCh.Raw():
			l.stateMu.Lock()
			if !l.sealed {
				l.sealing = false
			}
			l.stateMu.Unlock()
			return 0, virtuallog.ErrClosed
		case <-l.evictedCh.Raw():
			l.stateMu.Lock()
			if !l.sealed {
				l.sealing = false
			}
			l.stateMu.Unlock()
			return 0, ErrNodeEvicted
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

	replyCh := dst.MakeChan[readRangeReply](l.world, 1)
	if err := node.enqueueContext(ctx, skCmd{
		kind:      skCmdReadRange,
		groupKey:  l.groupKey,
		ctx:       ctx,
		fromIndex: fromIndex,
		limit:     limit,
		rangeCh:   replyCh,
	}); err != nil {
		return nil, err
	}
	var (
		gotRep     readRangeReply
		nodeClosed bool
		ctxErr     error
	)
	dst.Select3(l.world,
		dst.OnRecv(replyCh, func(v readRangeReply, _ bool) { gotRep = v }),
		dst.OnRecv(node.doneCh, func(_ struct{}, _ bool) { nodeClosed = true }),
		dst.OnRecv(dst.Done(ctx), func(_ struct{}, _ bool) { ctxErr = ctx.Err() }),
	)
	if nodeClosed {
		return nil, virtuallog.ErrClosed
	}
	if ctxErr != nil {
		return nil, ctxErr
	}
	return gotRep.records, gotRep.err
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

	replyCh := dst.MakeChan[wmReply](l.world, 1)
	if err := node.enqueueContext(ctx, skCmd{
		kind:     skCmdWatermark,
		groupKey: l.groupKey,
		wmCh:     replyCh,
	}); err != nil {
		return replication.Watermark{}, err
	}
	var (
		rep        wmReply
		nodeClosed bool
		ctxErr     error
	)
	dst.Select3(l.world,
		dst.OnRecv(replyCh, func(v wmReply, _ bool) { rep = v }),
		dst.OnRecv(node.doneCh, func(_ struct{}, _ bool) { nodeClosed = true }),
		dst.OnRecv(dst.Done(ctx), func(_ struct{}, _ bool) { ctxErr = ctx.Err() }),
	)
	if nodeClosed {
		return replication.Watermark{}, virtuallog.ErrClosed
	}
	if ctxErr != nil {
		return replication.Watermark{}, ctxErr
	}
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
	if l.allNodesEvicted() {
		return replication.Watermark{}, ErrNodeEvicted
	}

	node, err := l.linearizableReadNode(ctx, false)
	if err != nil {
		return replication.Watermark{}, err
	}

	replyCh := dst.MakeChan[wmReply](l.world, 1)
	if err := node.enqueueContext(ctx, skCmd{
		kind:     skCmdWatermark,
		groupKey: l.groupKey,
		wmCh:     replyCh,
	}); err != nil {
		return replication.Watermark{}, err
	}
	var (
		rep        wmReply
		nodeClosed bool
		ctxErr     error
	)
	dst.Select3(l.world,
		dst.OnRecv(replyCh, func(v wmReply, _ bool) { rep = v }),
		dst.OnRecv(node.doneCh, func(_ struct{}, _ bool) { nodeClosed = true }),
		dst.OnRecv(dst.Done(ctx), func(_ struct{}, _ bool) { ctxErr = ctx.Err() }),
	)
	if nodeClosed {
		return replication.Watermark{}, virtuallog.ErrClosed
	}
	if ctxErr != nil {
		return replication.Watermark{}, ctxErr
	}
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
	liveNodes := make([]*skNodeBinding, 0, len(l.nodes))
	hasEvicted := false
	for _, id := range l.nodeIDs {
		if n := l.nodes[id]; n != nil {
			if n.evicted.Load() {
				hasEvicted = true
				continue
			}
			liveNodes = append(liveNodes, n)
		}
	}
	l.nodesMu.RUnlock()
	if len(liveNodes) == 0 {
		if hasEvicted {
			return ErrNodeEvicted
		}
		return virtuallog.ErrClosed
	}

	for _, node := range liveNodes {
		errCh := dst.MakeChan[error](l.world, 1)
		if err := node.enqueueContext(ctx, skCmd{
			kind:         skCmdCompact,
			groupKey:     l.groupKey,
			compactIndex: upToIndex,
			compactErrCh: errCh,
		}); err != nil {
			return err
		}
		var (
			gotErr error
			closed bool
			ctxErr error
		)
		dst.Select(l.world,
			dst.OnRecv(errCh, func(v error, _ bool) { gotErr = v }),
			dst.OnRecv(l.closedCh, func(_ struct{}, _ bool) { closed = true }),
			dst.OnRecv(node.doneCh, func(_ struct{}, _ bool) { closed = true }),
			dst.OnRecv(dst.Done(ctx), func(_ struct{}, _ bool) { ctxErr = ctx.Err() }),
		)
		if closed {
			return virtuallog.ErrClosed
		}
		if ctxErr != nil {
			return ctxErr
		}
		if gotErr != nil {
			return gotErr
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
	l.closedCh.Close()
	l.stateMu.Unlock()

	l.nodesMu.Lock()
	nodes := make([]*skNodeBinding, 0, len(l.nodes))
	for _, id := range slices.Sorted(maps.Keys(l.nodes)) {
		if n := l.nodes[id]; n != nil {
			nodes = append(nodes, n)
		}
		delete(l.nodes, id)
	}
	l.nodesMu.Unlock()

	// Signal stop on ALL standalone nodes first (preventing sequential shutdown
	// blocking) and detach shared-Engine groups cleanly, then wait for all
	// standalone worker pools to drain and exit.
	for _, n := range nodes {
		n.unregisterTransport()
		if n.shared {
			n.engine.detachGroup(n.groupKey)
			n.markDetached()
		} else {
			n.node.signalStop()
		}
	}
	for _, n := range nodes {
		if !n.shared {
			n.node.waitStop()
			n.markDetached()
		}
		l.cleanupNodePeerRoutes(n.id)
	}

	l.waitersMu.Lock()
	for _, id := range slices.Sorted(maps.Keys(l.waiters)) {
		l.waiters[id].resolve(propOutcome{err: virtuallog.ErrClosed})
		delete(l.waiters, id)
	}
	l.waitersMu.Unlock()

	l.confWaitersMu.Lock()
	for _, id := range slices.Sorted(maps.Keys(l.confWaiters)) {
		l.confWaiters[id].resolve(virtuallog.ErrClosed)
		delete(l.confWaiters, id)
	}
	l.confWaitersMu.Unlock()

	l.failAllTransferWaiters(virtuallog.ErrClosed)

	l.nodesMu.Lock()
	for _, id := range slices.Sorted(maps.Keys(l.wals)) {
		if wal := l.wals[id]; wal != nil {
			_ = wal.Close()
		}
	}
	l.nodesMu.Unlock()
	return nil
}

// detachClosedEngine removes a node binding whose backing shared Engine has
// closed. When no live local nodes remain attached to this Loglet, the Loglet
// itself is closed so any in-flight Append, Seal, WaitLeader, ReadRange, or
// Watermark callers unblock immediately with virtuallog.ErrClosed.
func (l *Loglet) detachClosedEngine(nodeID uint64, binding *skNodeBinding) {
	l.nodesMu.Lock()
	if cur, ok := l.nodes[nodeID]; ok && cur == binding {
		delete(l.nodes, nodeID)
	}
	remaining := len(l.nodes)
	l.nodesMu.Unlock()

	if binding != nil {
		binding.unregisterTransport()
		binding.markDetached()
	}
	l.cleanupNodePeerRoutes(nodeID)
	if remaining == 0 {
		_ = l.Close()
	}
}

func (l *Loglet) linearizableReadNode(ctx context.Context, sealed bool) (*skNodeBinding, error) {
	w := dst.Or(l.world)
	simWorld := dst.Simulated(w)
	if sealed && simWorld {
		ticker := w.NewTicker(l.tickInterval)
		defer ticker.Stop()
		doneCh := dst.Done(ctx)
		closedCh := l.closedCh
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
			hasEvicted := false
			var best *skNodeBinding
			var bestCommit uint64
			for _, id := range l.nodeIDs {
				n := l.nodes[id]
				if n == nil {
					continue
				}
				if n.evicted.Load() {
					hasEvicted = true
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
				if hasEvicted {
					return nil, ErrNodeEvicted
				}
				return nil, virtuallog.ErrClosed
			}
			l.WakeAll()
			var retErr error
			dst.Select3(w,
				dst.OnRecv(closedCh, func(_ struct{}, _ bool) { retErr = virtuallog.ErrClosed }),
				dst.OnRecv(doneCh, func(_ struct{}, _ bool) { retErr = ctx.Err() }),
				dst.OnRecv(ticker.C, nil),
			)
			if retErr != nil {
				return nil, retErr
			}
		}
	}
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
			hasEvicted := false
			var best *skNodeBinding
			var bestCommit uint64
			for _, id := range l.nodeIDs {
				n := l.nodes[id]
				if n == nil {
					continue
				}
				if n.evicted.Load() {
					hasEvicted = true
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
				if hasEvicted {
					return nil, ErrNodeEvicted
				}
				return nil, virtuallog.ErrClosed
			}
			l.WakeAll()
			select {
			case <-l.closedCh.Raw():
				return nil, virtuallog.ErrClosed
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-ticker.C:
			}
		}
	}

	if simWorld {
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
			if node == nil || node.evicted.Load() {
				node = l.pickProposalNode()
			}
			if node == nil {
				if l.allNodesEvicted() {
					return nil, ErrNodeEvicted
				}
				var retErr error
				dst.Select(w,
					dst.OnRecv(l.closedCh, func(_ struct{}, _ bool) { retErr = virtuallog.ErrClosed }),
					dst.OnRecv(l.evictedCh, func(_ struct{}, _ bool) { retErr = ErrNodeEvicted }),
					dst.OnRecv(dst.Done(ctx), func(_ struct{}, _ bool) { retErr = ctx.Err() }),
					dst.OnRecv(w.After(l.tickInterval), nil),
				)
				if retErr != nil {
					return nil, retErr
				}
				continue
			}
			var readCtx readCtxKey
			binary.BigEndian.PutUint64(readCtx[0:8], l.propIDMask)
			binary.BigEndian.PutUint64(readCtx[8:16], l.nextReadID.Add(1))
			ch := dst.MakeChan[readIndexReply](w, 1)
			if err := node.enqueueContext(ctx, skCmd{
				kind:      skCmdReadIndex,
				groupKey:  l.groupKey,
				readCtx:   readCtx,
				readIdxCh: ch,
			}); err != nil {
				if errors.Is(err, virtuallog.ErrClosed) {
					if _, _, closed := l.closedCh.TryRecv(); closed {
						return nil, virtuallog.ErrClosed
					}
					continue
				}
				return nil, err
			}
			timer := w.NewTimer(retryInterval * 5)
			var (
				gotNode *skNodeBinding
				retErr  error
				retry   bool
			)
			dst.Select(w,
				dst.OnRecv(ch, func(rep readIndexReply, _ bool) {
					if rep.err == nil {
						gotNode = node
					} else {
						retry = true
					}
				}),
				dst.OnRecv(l.closedCh, func(_ struct{}, _ bool) { retErr = virtuallog.ErrClosed }),
				dst.OnRecv(l.evictedCh, func(_ struct{}, _ bool) { retErr = ErrNodeEvicted }),
				dst.OnRecv(node.doneCh, nil),
				dst.OnRecv(dst.Done(ctx), func(_ struct{}, _ bool) {
					node.tryEnqueue(skCmd{
						kind:     skCmdCancelRead,
						groupKey: l.groupKey,
						readCtx:  readCtx,
					})
					retErr = ctx.Err()
				}),
				dst.OnRecv(timer.C, func(_ time.Time, _ bool) {
					node.tryEnqueue(skCmd{
						kind:     skCmdCancelRead,
						groupKey: l.groupKey,
						readCtx:  readCtx,
					})
				}),
			)
			timer.Stop()
			if gotNode != nil {
				return gotNode, nil
			}
			if retErr != nil {
				return nil, retErr
			}
			if retry {
				dst.Select(w,
					dst.OnRecv(l.closedCh, func(_ struct{}, _ bool) { retErr = virtuallog.ErrClosed }),
					dst.OnRecv(dst.Done(ctx), func(_ struct{}, _ bool) { retErr = ctx.Err() }),
					dst.OnRecv(w.After(l.tickInterval), nil),
				)
				if retErr != nil {
					return nil, retErr
				}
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
		if node == nil || node.evicted.Load() {
			// In single-node multi-process mode (LocalNodeID != 0) or when a
			// remote dynamically joined peer leads, forward MsgReadIndex through
			// an active local follower node (go.etcd.io/raft/v3 handles forwarding).
			node = l.pickProposalNode()
		}
		if node == nil {
			if l.allNodesEvicted() {
				return nil, ErrNodeEvicted
			}
			select {
			case <-l.closedCh.Raw():
				return nil, virtuallog.ErrClosed
			case <-l.evictedCh.Raw():
				return nil, ErrNodeEvicted
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(l.tickInterval):
			}
			continue
		}
		var readCtx readCtxKey
		binary.BigEndian.PutUint64(readCtx[0:8], l.propIDMask)
		binary.BigEndian.PutUint64(readCtx[8:16], l.nextReadID.Add(1))
		ch := dst.MakeChan[readIndexReply](l.world, 1)
		if err := node.enqueueContext(ctx, skCmd{
			kind:      skCmdReadIndex,
			groupKey:  l.groupKey,
			readCtx:   readCtx,
			readIdxCh: ch,
		}); err != nil {
			if errors.Is(err, virtuallog.ErrClosed) {
				select {
				case <-l.closedCh.Raw():
					return nil, virtuallog.ErrClosed
				default:
					continue
				}
			}
			return nil, err
		}
		timer := time.NewTimer(retryInterval * 5)
		select {
		case rep := <-ch.Raw():
			timer.Stop()
			if rep.err == nil {
				return node, nil
			}
			select {
			case <-l.closedCh.Raw():
				return nil, virtuallog.ErrClosed
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(l.tickInterval):
			}
		case <-l.closedCh.Raw():
			timer.Stop()
			return nil, virtuallog.ErrClosed
		case <-l.evictedCh.Raw():
			timer.Stop()
			return nil, ErrNodeEvicted
		case <-node.doneCh.Raw():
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

func (l *Loglet) getNode(id uint64) *skNodeBinding {
	l.nodesMu.RLock()
	defer l.nodesMu.RUnlock()
	return l.nodes[id]
}

func (l *Loglet) pickProposalNode() *skNodeBinding {
	if leaderID := l.LeaderID(); leaderID != 0 {
		if n := l.getNode(leaderID); n != nil && !n.evicted.Load() {
			return n
		}
	}
	l.nodesMu.RLock()
	defer l.nodesMu.RUnlock()
	for _, id := range l.nodeIDs {
		if n := l.nodes[id]; n != nil && !n.evicted.Load() {
			return n
		}
	}
	return nil
}

// retryTimerPool recycles real-world *time.Timer instances for appendInternal
// retry waits. It is never touched when dst.Simulated(w) is true.
var retryTimerPool sync.Pool

func acquireRetryTimer(d time.Duration) *time.Timer {
	if v := retryTimerPool.Get(); v != nil {
		t := v.(*time.Timer)
		t.Reset(d)
		return t
	}
	return time.NewTimer(d)
}

func releaseRetryTimer(t *time.Timer) {
	if !t.Stop() {
		select {
		case <-t.C:
		default:
		}
	}
	retryTimerPool.Put(t)
}

func (l *Loglet) submitProposalToNode(ctx context.Context, node *skNodeBinding, rawFrame []byte) error {
	errCh := dst.MakeChan[error](l.world, 1)
	if !node.enqueue(skCmd{
		kind:      skCmdPropose,
		groupKey:  l.groupKey,
		data:      rawFrame,
		propErrCh: errCh,
	}) {
		return virtuallog.ErrClosed
	}
	var (
		gotErr error
		closed bool
		ctxErr error
	)
	dst.Select3(l.world,
		dst.OnRecv(errCh, func(v error, _ bool) { gotErr = v }),
		dst.OnRecv(node.doneCh, func(_ struct{}, _ bool) { closed = true }),
		dst.OnRecv(dst.Done(ctx), func(_ struct{}, _ bool) { ctxErr = ctx.Err() }),
	)
	if closed {
		return virtuallog.ErrClosed
	}
	if ctxErr != nil {
		return ctxErr
	}
	return gotErr
}

func (l *Loglet) registerWaiter(propID uint64, isSeal bool) *propWaiter {
	w := &propWaiter{
		ch:     dst.MakeChan[propOutcome](l.world, 1),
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
	for _, propID := range slices.Sorted(maps.Keys(l.waiters)) {
		w := l.waiters[propID]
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
	for _, propID := range slices.Sorted(maps.Keys(l.waiters)) {
		if l.waiters[propID].isSeal {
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

func (l *Loglet) transportForNode(nodeID uint64) Transport {
	if l.cfgTransport != nil {
		if len(l.engines) > 0 {
			if stp, ok := l.cfgTransport.(ScopedTransportProvider); ok {
				return stp.ScopedTransport(l.groupKey)
			}
		}
		return l.cfgTransport
	}
	if eng := l.engines[nodeID]; eng != nil && eng.transport != nil {
		if stp, ok := eng.transport.(ScopedTransportProvider); ok {
			return stp.ScopedTransport(l.groupKey)
		}
		return eng.transport
	}
	return l.transport
}

func (l *Loglet) startNodeLocked(ctx context.Context, nodeID uint64, wal WALStore) (*skNodeBinding, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	storage := raft.NewMemoryStorage()
	st, err := wal.Load()
	if err != nil {
		return nil, fmt.Errorf("safekeeper: load wal for node %d: %w", nodeID, err)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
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
	needBootstrap := !l.join && st.HardState == nil && lastIdx == 0 && snapIndex == 0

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
		StepDownOnRemoval:         true,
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

	nodeTransport := l.transportForNode(nodeID)
	nodePeerUpdater, nodePeerUpdaterScoped := l.peerUpdaterForNode(nodeID, nodeTransport)
	eng := l.engines[nodeID]

	compactedSeen := propOutcomeMap(snapMeta, l.partitionID, l.epoch)
	compactedConfOps := confOpIndexMap(snapMeta)
	effectiveCompactedIndex := snapIndex
	if snapIndex > 0 && snapMeta.CompactedIndex > 0 && snapMeta.CompactedIndex < snapIndex {
		effectiveCompactedIndex = snapMeta.CompactedIndex
	}
	retainedSnapRecs := filterRetainedRecords(snapMeta.RetainedRecords, effectiveCompactedIndex, snapIndex)
	var initialAddrs map[uint64]string
	if snapIndex > 0 {
		initialAddrs = cloneMemberAddrs(snapMeta.MemberAddrs)
	} else {
		initialAddrs = make(map[uint64]string)
	}
	g := &skGroup{
		key:                        l.groupKey,
		nodeID:                     nodeID,
		partitionID:                l.partitionID,
		epoch:                      l.epoch,
		loglet:                     l,
		rn:                         rn,
		storage:                    storage,
		wal:                        wal,
		compactedIndex:             effectiveCompactedIndex,
		lastMemberAddIndex:         snapMeta.LastMemberAddIndex,
		lastMemberAddTransferFloor: snapMeta.LastMemberAddTransferFloor,
		snapshotRetainedRecords:    retainedSnapRecs,
		memberAddrs:                initialAddrs,
		seenConfOps:                cloneConfOpIndexMap(compactedConfOps),
		compactedSeenConfOps:       compactedConfOps,
		peerUpdater:                nodePeerUpdater,
		peerUpdaterScoped:          nodePeerUpdaterScoped,
		snapMeta:                   snapMeta,
		appliedIndex:               snapIndex,
		appliedTerm:                st.Snapshot.GetMetadata().GetTerm(),
		commitIndex:                snapIndex,
		sealed:                     snapMeta.Sealed,
		sealBarrierIndex:           snapMeta.SealBarrierIndex,
		lastCmdWM:                  snapMeta.LastCmdWM,
		compactedSeenProps:         compactedSeen,
		seenProps:                  clonePropOutcomeMap(compactedSeen),
		seenPropFirstIdx:           make(map[uint64]uint64),
		pendingReads:               make(map[readCtxKey]*pendingRead),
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
	if !raft.IsEmptyHardState(st.HardState) {
		g.lastSavedTerm = st.HardState.GetTerm()
		g.lastSavedVote = st.HardState.GetVote()
	}
	if initHS, cs, err := storage.InitialState(); err == nil {
		if g.lastSavedTerm == 0 && g.lastSavedVote == 0 && !raft.IsEmptyHardState(initHS) {
			g.lastSavedTerm = initHS.GetTerm()
			g.lastSavedVote = initHS.GetVote()
		}
		if cs != nil && (len(cs.Voters) > 0 || len(cs.VotersOutgoing) > 0 || len(cs.Learners) > 0) {
			csClone, _ := proto.Clone(cs).(*raftpb.ConfState)
			g.confState = csClone
			if snapIndex > 0 {
				csCompactClone, _ := proto.Clone(cs).(*raftpb.ConfState)
				g.compactedConfState = csCompactClone
			}
		} else if needBootstrap {
			voters := make([]uint64, len(l.peers))
			for i, p := range l.peers {
				voters[i] = p.ID
			}
			g.confState = &raftpb.ConfState{Voters: voters}
		} else {
			g.confState = &raftpb.ConfState{}
		}
	} else if needBootstrap {
		voters := make([]uint64, len(l.peers))
		for i, p := range l.peers {
			voters[i] = p.ID
		}
		g.confState = &raftpb.ConfState{Voters: voters}
	} else {
		g.confState = &raftpb.ConfState{}
	}

	// Reconstruct local applied state (including committed ConfChange /
	// ConfChangeV2 entries) on restart so ConfState, MemberAddrs, ReadRange,
	// and Watermark reflect durable state immediately.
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

	if !g.evicted && !l.join && snapIndex > 0 && !isMemberInConfState(g.confState, nodeID) {
		g.evicted = true
	}

	// If WAL already has a compacted snapshot and committed entries exist past
	// snapIndex (e.g., an AddVoter admitted an offline joiner after compaction),
	// refresh the in-memory Raft transfer snapshot to g.appliedIndex WITHOUT
	// compacting storage entries or advancing WAL compaction so ReadRange retains
	// all uncompacted commands while joiners receive an up-to-date ConfState.
	if g.compactedIndex > 0 && g.appliedIndex > g.compactedIndex && !g.evicted {
		l.refreshTransferSnapshot(g)
	}

	// Sync known remote peer addresses (consensus addresses taking precedence
	// over local seed fallback addresses) into PeerUpdater on startup / restart.
	if !g.evicted {
		l.peerRouteMu.Lock()
		delete(l.cleanedRouteNodes, nodeID)
		var applied map[uint64]string
		if nodePeerUpdater != nil {
			applied = l.appliedRoutesForNodeLocked(nodeID)
		}
		synced := make(map[uint64]struct{})
		for id, addr := range g.memberAddrs {
			if id == nodeID {
				continue
			}
			l.committedRoutes[id] = addr
			if nodePeerUpdater != nil {
				if addr == "" {
					applied[id] = addr
				} else if err := nodePeerUpdater.AddPeer(id, addr); err == nil {
					applied[id] = addr
					l.recordScopedPeerLocked(nodeID, id, nodePeerUpdater, nodePeerUpdaterScoped)
				} else {
					l.peerRouteRetryPending.Store(true)
				}
			}
			synced[id] = struct{}{}
		}
		for id, addr := range l.seedPeerAddrs {
			if id == nodeID || addr == "" {
				continue
			}
			if _, ok := synced[id]; ok {
				continue
			}
			if l.join || isMemberInConfState(g.confState, id) {
				inCS := isMemberInConfState(g.confState, id)
				if inCS {
					l.committedRoutes[id] = addr
				}
				if nodePeerUpdater != nil {
					if err := nodePeerUpdater.AddPeer(id, addr); err == nil {
						l.recordScopedPeerLocked(nodeID, id, nodePeerUpdater, nodePeerUpdaterScoped)
						if inCS {
							applied[id] = addr
						}
					} else if inCS {
						l.peerRouteRetryPending.Store(true)
					} else {
						if l.pendingSeedRoutes == nil {
							l.pendingSeedRoutes = make(map[uint64]map[uint64]string)
						}
						if l.pendingSeedRoutes[nodeID] == nil {
							l.pendingSeedRoutes[nodeID] = make(map[uint64]string)
						}
						l.pendingSeedRoutes[nodeID][id] = addr
						l.peerRouteRetryPending.Store(true)
					}
				}
			}
		}
		l.peerRouteMu.Unlock()
	}

	binding := &skNodeBinding{
		engine:    eng,
		shared:    eng != nil,
		id:        nodeID,
		groupKey:  l.groupKey,
		transport: nodeTransport,
		doneCh:    dst.MakeChan[struct{}](l.world, 0),
	}
	binding.commitIndex.Store(g.commitIndex)
	binding.appliedIndex.Store(g.appliedIndex)
	initiallyEvicted := g.evicted
	if initiallyEvicted {
		g.evictionHandled = true
		binding.markEvicted()
	}
	g.binding = binding

	// Non-blocking transport delivery prevents AB-BA deadlocks if two nodes'
	// worker inboxes fill simultaneously; Raft retransmits dropped messages.
	registerTransport := func() {
		if initiallyEvicted {
			return
		}
		nodeTransport.Register(nodeID, func(ctx context.Context, msg *raftpb.Message) error {
			binding.tryEnqueue(skCmd{
				kind:     skCmdStep,
				groupKey: l.groupKey,
				msg:      msg,
			})
			return nil
		})
	}

	if eng != nil {
		binding.node = eng.node
		l.nodes[nodeID] = binding
		if err := eng.attachGroup(ctx, g, registerTransport); err != nil {
			if l.nodes[nodeID] == binding {
				delete(l.nodes, nodeID)
			}
			l.cleanupNodePeerRoutes(nodeID)
			return nil, err
		}
	} else {
		if err := ctx.Err(); err != nil {
			l.cleanupNodePeerRoutes(nodeID)
			return nil, err
		}
		node := newSKNodeWithInitialGroup(l.world, nodeID, l.workerCount, 1024, l.tickInterval, g)
		binding.node = node
		registerTransport()
	}

	return binding, nil
}

func newSKNode(w *dst.World, id uint64, workerCount int, inboxSize int, tickInterval time.Duration) *skNode {
	return newSKNodeWithInitialGroup(w, id, workerCount, inboxSize, tickInterval, nil)
}

func newSKNodeWithInitialGroup(w *dst.World, id uint64, workerCount int, inboxSize int, tickInterval time.Duration, initial *skGroup) *skNode {
	w = dst.Or(w)
	if workerCount <= 0 {
		workerCount = 1
	}
	if inboxSize <= 0 {
		inboxSize = 1024
	}
	if tickInterval <= 0 {
		tickInterval = 10 * time.Millisecond
	}
	node := &skNode{
		id:           id,
		tickInterval: tickInterval,
		world:        w,
		workers:      make([]*skWorker, workerCount),
		stopTickCh:   dst.MakeChan[struct{}](w, 0),
		tickDoneCh:   dst.MakeChan[struct{}](w, 0),
		doneCh:       dst.MakeChan[struct{}](w, 0),
	}
	targetShard := -1
	if initial != nil {
		targetShard = shardForKey(initial.key, workerCount)
	}
	for i := 0; i < workerCount; i++ {
		wk := &skWorker{
			node:     node,
			shardIdx: i,
			inbox:    dst.MakeChan[skCmd](w, inboxSize),
			tickCh:   dst.MakeChan[struct{}](w, 1),
			groups:   make(map[string]*skGroup),
			stopCh:   dst.MakeChan[struct{}](w, 0),
			doneCh:   dst.MakeChan[struct{}](w, 0),
		}
		if i == targetShard && initial != nil {
			wk.groups[initial.key] = initial
		}
		node.workers[i] = wk
		worldGo(w, wk.run)
	}
	worldGo(w, node.runTicker)
	return node
}

func (n *skNode) runTicker() {
	defer n.tickDoneCh.Close()
	ticker := n.world.NewTicker(n.tickInterval)
	defer ticker.Stop()
	for {
		stopped := false
		dst.Select2(n.world,
			dst.OnRecv(n.stopTickCh, func(_ struct{}, _ bool) {
				stopped = true
			}),
			dst.OnRecv(ticker.C, func(_ time.Time, _ bool) {
				for _, wk := range n.workers {
					wk.tickCh.TrySend(struct{}{})
				}
			}),
		)
		if stopped {
			return
		}
	}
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
	markProposeHandled(cmd.proposeHandled, cmd.proposeAttempt, false)
	if cmd.wakeFlag != nil {
		cmd.wakeFlag.Store(false)
	}
	if cmd.propErrCh != (dst.Chan[error]{}) {
		cmd.propErrCh.Send(virtuallog.ErrClosed)
	}
	if cmd.readIdxCh != (dst.Chan[readIndexReply]{}) {
		cmd.readIdxCh.Send(readIndexReply{err: virtuallog.ErrClosed})
	}
	if cmd.rangeCh != (dst.Chan[readRangeReply]{}) {
		cmd.rangeCh.Send(readRangeReply{err: virtuallog.ErrClosed})
	}
	if cmd.wmCh != (dst.Chan[wmReply]{}) {
		cmd.wmCh.Send(wmReply{err: virtuallog.ErrClosed})
	}
	if cmd.membersCh != (dst.Chan[membersReply]{}) {
		cmd.membersCh.Send(membersReply{err: virtuallog.ErrClosed})
	}
	if cmd.compactErrCh != (dst.Chan[error]{}) {
		cmd.compactErrCh.Send(virtuallog.ErrClosed)
	}
	if cmd.transferCh != (dst.Chan[transferCmdReply]{}) {
		cmd.transferCh.Send(transferCmdReply{err: virtuallog.ErrClosed})
	}
	if cmd.addErrCh != (dst.Chan[error]{}) {
		cmd.addErrCh.Send(virtuallog.ErrClosed)
	}
	if cmd.removeDoneCh != (dst.Chan[struct{}]{}) {
		cmd.removeDoneCh.Close()
	}
}

func (n *skNode) tryEnqueue(cmd skCmd) bool {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return false
	}
	wk := n.workers[shardForKey(cmd.groupKey, len(n.workers))]
	n.mu.Unlock()

	return wk.inbox.TrySend(cmd)
}

func (n *skNode) enqueueContext(ctx context.Context, cmd skCmd) error {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return virtuallog.ErrClosed
	}
	wk := n.workers[shardForKey(cmd.groupKey, len(n.workers))]
	stopCh := wk.stopCh
	n.mu.Unlock()

	var err error
	dst.Select3(n.world,
		dst.OnSend(wk.inbox, cmd, nil),
		dst.OnRecv(stopCh, func(_ struct{}, _ bool) { err = virtuallog.ErrClosed }),
		dst.OnRecv(dst.Done(ctx), func(_ struct{}, _ bool) { err = ctx.Err() }),
	)
	return err
}

func (n *skNode) enqueue(cmd skCmd) bool {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return false
	}
	wk := n.workers[shardForKey(cmd.groupKey, len(n.workers))]
	stopCh := wk.stopCh
	n.mu.Unlock()

	ok := false
	dst.Select2(n.world,
		dst.OnSend(wk.inbox, cmd, func() { ok = true }),
		dst.OnRecv(stopCh, nil),
	)
	return ok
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

	n.stopTickCh.Close()
	for _, wk := range workers {
		wk.stopCh.Close()
	}
	return workers
}

func (n *skNode) waitStop() {
	n.mu.Lock()
	workers := n.workers
	n.mu.Unlock()

	n.tickDoneCh.Recv()
	for _, wk := range workers {
		wk.doneCh.Recv()
		for {
			cmd, ok, received := wk.inbox.TryRecv()
			if !received || !ok {
				break
			}
			failCmdClosed(cmd)
		}
	}
	n.mu.Lock()
	shouldClose := !n.doneClosed
	n.doneClosed = true
	n.mu.Unlock()
	if shouldClose {
		n.doneCh.Close()
	}
}

func (n *skNode) stop() {
	n.signalStop()
	n.waitStop()
}

func (w *skWorker) run() {
	defer w.doneCh.Close()

	dirty := make(map[string]*skGroup, len(w.groups))
	// Flush initial bootstrap Ready state immediately.
	for k, g := range w.groups {
		dirty[k] = g
	}
	w.flushDirty(dirty)

	for {
		stopped := false
		dst.Select3(w.node.world,
			dst.OnRecv(w.stopCh, func(_ struct{}, _ bool) {
				stopped = true
			}),
			dst.OnRecv(w.inbox, func(cmd skCmd, _ bool) {
				w.handleCmd(cmd, dirty)
				// Drain additional queued commands before flushing Ready batches.
				for i := 0; i < 256; i++ {
					next, ok, received := w.inbox.TryRecv()
					if !received || !ok {
						break
					}
					w.handleCmd(next, dirty)
				}
				w.flushDirty(dirty)
			}),
			dst.OnRecv(w.tickCh, func(_ struct{}, _ bool) {
				groupKeys := slices.Sorted(maps.Keys(w.groups))
				for _, k := range groupKeys {
					g := w.groups[k]
					if g.walErr != nil || g.evicted {
						continue
					}
					w.retryPendingWALCompact(g)
					if g.peerUpdater != nil && g.loglet.peerRouteRetryPending.Load() {
						g.loglet.reconcileCommittedPeerRoutes(g.nodeID, g.peerUpdater, g.peerUpdaterScoped)
					}
					if g.quiescent {
						continue
					}
					g.rn.Tick()
					dirty[k] = g
				}
				w.flushDirty(dirty)
				for _, k := range slices.Sorted(maps.Keys(w.groups)) {
					g := w.groups[k]
					if g.walErr != nil || g.evicted || g.quiescent {
						continue
					}
					w.maybeQuiesce(g)
				}
			}),
		)
		if stopped {
			for _, k := range slices.Sorted(maps.Keys(w.groups)) {
				g := w.groups[k]
				if g.binding != nil {
					g.binding.unregisterTransport()
					g.binding.markDetached()
				}
				failPendingReads(g.pendingReads, virtuallog.ErrClosed)
			}
			for {
				cmd, ok, received := w.inbox.TryRecv()
				if !received || !ok {
					return
				}
				failCmdClosed(cmd)
			}
		}
	}
}

func (w *skWorker) wakeGroup(g *skGroup) {
	g.idleTicks = 0
	if g.quiescent {
		g.quiescent = false
		g.binding.quiescent.Store(false)
	}
}

func (w *skWorker) maybeQuiesce(g *skGroup) {
	threshold := g.loglet.quiesceIdleTicks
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
		g.binding.quiescent.Store(true)
	}
}

func (w *skWorker) handleCmd(cmd skCmd, dirty map[string]*skGroup) {
	switch cmd.kind {
	case skCmdAddGroup:
		if cmd.group == nil {
			cmd.addErrCh.Send(fmt.Errorf("%w: nil group", virtuallog.ErrInvalidConfig))
			return
		}
		if _, dup := w.groups[cmd.groupKey]; dup {
			cmd.addErrCh.Send(fmt.Errorf("%w: group %q already registered on node %d", virtuallog.ErrInvalidConfig, cmd.groupKey, w.node.id))
			return
		}
		w.groups[cmd.groupKey] = cmd.group
		dirty[cmd.groupKey] = cmd.group
		cmd.addErrCh.Send(nil)
		return
	case skCmdRemoveGroup:
		if g, ok := w.groups[cmd.groupKey]; ok {
			delete(w.groups, cmd.groupKey)
			delete(dirty, cmd.groupKey)
			failPendingReads(g.pendingReads, virtuallog.ErrClosed)
			if g.binding != nil {
				g.binding.markDetached()
			}
		}
		if cmd.removeDoneCh != (dst.Chan[struct{}]{}) {
			cmd.removeDoneCh.Close()
		}
		return
	}

	g, ok := w.groups[cmd.groupKey]
	if !ok {
		switch cmd.kind {
		case skCmdWake:
			if cmd.wakeFlag != nil {
				cmd.wakeFlag.Store(false)
			}
		case skCmdPropose, skCmdProposeConfChange:
			markProposeHandled(cmd.proposeHandled, cmd.proposeAttempt, false)
			if cmd.propErrCh != (dst.Chan[error]{}) {
				cmd.propErrCh.Send(virtuallog.ErrNoActiveLoglet)
			}
		case skCmdReadIndex:
			cmd.readIdxCh.Send(readIndexReply{err: virtuallog.ErrNoActiveLoglet})
		case skCmdReadRange:
			cmd.rangeCh.Send(readRangeReply{err: virtuallog.ErrNoActiveLoglet})
		case skCmdWatermark:
			cmd.wmCh.Send(wmReply{err: virtuallog.ErrNoActiveLoglet})
		case skCmdMembers:
			cmd.membersCh.Send(membersReply{err: virtuallog.ErrNoActiveLoglet})
		case skCmdCompact:
			cmd.compactErrCh.Send(virtuallog.ErrNoActiveLoglet)
		case skCmdTransferLeader:
			cmd.transferCh.Send(transferCmdReply{err: virtuallog.ErrNoActiveLoglet})
		}
		return
	}

	switch cmd.kind {
	case skCmdStep:
		if cmd.msg != nil && g.walErr == nil && !g.evicted {
			// Intercept leader-originated conf-change rejection notices carried
			// over MsgReadIndexResp BEFORE g.rn.Step so followers wake their
			// AddVoter caller immediately with ErrTransferSnapshotTooLarge.
			if cmd.msg.GetType() == raftpb.MsgReadIndexResp {
				if opID, code, ok := decodeConfRejectContext(cmd.msg.GetContext()); ok {
					switch code {
					case confRejectCodeTransferSnapshotTooLarge:
						g.loglet.notifyConfWaiter(opID, fmt.Errorf("%w: leader node %d rejected AddVoter because projected transfer snapshot exceeds MaxTransferSnapshotBytes; call CompactBefore before AddVoter",
							ErrTransferSnapshotTooLarge, cmd.msg.GetFrom()))
					case confRejectCodeLearnerLagging:
						g.loglet.notifyConfWaiter(opID, fmt.Errorf("%w: leader node %d rejected PromoteLearner because learner is lagging",
							ErrLearnerLagging, cmd.msg.GetFrom()))
					case confRejectCodeMemberNotFound:
						g.loglet.notifyConfWaiter(opID, fmt.Errorf("%w: leader node %d rejected PromoteLearner because member is not in group",
							ErrNotFound, cmd.msg.GetFrom()))
					}
					return
				}
			}
			// Enforce MaxTransferSnapshotBytes and stamp TransferFloor on the
			// Raft leader for EVERY follower-forwarded ConfChange adding a new
			// member (even when g.compactedIndex == 0!) so every compacted or
			// uncompacted replica is guaranteed a bounded admission snapshot.
			stepMsg := cmd.msg
			if stepMsg.GetType() == raftpb.MsgProp && g.rn.BasicStatus().RaftState == raft.StateLeader && msgHasConfChange(stepMsg) {
				if g.rn.HasReady() {
					dirty[g.key] = g
				}
				if len(dirty) > 0 {
					w.flushDirty(dirty)
				}
				if g.walErr != nil || g.evicted {
					return
				}
				if g.rn.BasicStatus().RaftState == raft.StateLeader {
					var rejected bool
					stepMsg, rejected = g.loglet.prepareOrRejectForwardedConfChange(g, stepMsg)
					if rejected {
						return
					}
				}
			}
			mt := stepMsg.GetType()
			var (
				hbProbeTerm   uint64
				hbProbeSentNs int64
				hasHBProbe    bool
			)
			if mt == raftpb.MsgHeartbeat {
				w.observeInboundHeartbeatSafeTime(g, stepMsg)
			} else if mt == raftpb.MsgHeartbeatResp {
				stepMsg, hbProbeTerm, hbProbeSentNs, hasHBProbe = w.extractSafeTimeHeartbeatResp(stepMsg)
			}
			isHeartbeat := mt == raftpb.MsgHeartbeat || mt == raftpb.MsgHeartbeatResp
			if !isHeartbeat {
				w.wakeGroup(g)
			} else if g.quiescent {
				// Wake on heartbeat only if another peer is still active.
				g.quiescent = false
				g.binding.quiescent.Store(false)
			}
			_ = g.rn.Step(stepMsg)
			if hasHBProbe {
				w.recordSafeTimeHeartbeatAck(g, stepMsg, hbProbeTerm, hbProbeSentNs)
			}
			dirty[g.key] = g
		}
	case skCmdWake:
		if cmd.wakeFlag != nil {
			cmd.wakeFlag.Store(false)
		}
		if g.evicted {
			return
		}
		w.wakeGroup(g)
		dirty[g.key] = g
	case skCmdCampaign:
		if g.walErr == nil && !g.evicted && isVoter(g.confState, g.nodeID) && g.rn.BasicStatus().Lead == raft.None {
			w.wakeGroup(g)
			_ = g.rn.Campaign()
			dirty[g.key] = g
		}
	case skCmdPropose:
		if g.evicted {
			markProposeHandled(cmd.proposeHandled, cmd.proposeAttempt, false)
			if cmd.propErrCh != (dst.Chan[error]{}) {
				cmd.propErrCh.Send(ErrNodeEvicted)
			}
			return
		}
		if g.walErr != nil {
			markProposeHandled(cmd.proposeHandled, cmd.proposeAttempt, false)
			if cmd.propErrCh != (dst.Chan[error]{}) {
				cmd.propErrCh.Send(g.walErr)
			}
			return
		}
		w.wakeGroup(g)
		err := g.rn.Propose(cmd.data)
		dirty[g.key] = g
		proposedAsLeader := err == nil && g.rn.BasicStatus().RaftState == raft.StateLeader
		markProposeHandled(cmd.proposeHandled, cmd.proposeAttempt, proposedAsLeader)
		if cmd.propErrCh != (dst.Chan[error]{}) {
			cmd.propErrCh.Send(err)
		}
	case skCmdProposeConfChange:
		if g.evicted {
			cmd.propErrCh.Send(ErrNodeEvicted)
			return
		}
		if g.walErr != nil {
			cmd.propErrCh.Send(g.walErr)
			return
		}
		if g.sealed {
			cmd.propErrCh.Send(virtuallog.ErrEpochSealed)
			return
		}
		if wouldRemoveAllVoters(g.confState, cmd.confChange) {
			cmd.propErrCh.Send(fmt.Errorf("%w: %w", virtuallog.ErrInvalidConfig, ErrLastVoter))
			return
		}
		if g.rn.BasicStatus().RaftState == raft.StateLeader &&
			(isPromoteConfChange(cmd.confChange) || addsNewMember(g.confState, cmd.confChange)) {
			// Flush pending Ready state first so queued command proposals and
			// freshly processed follower/learner MsgAppResp progress updates in
			// g.rn's Ready state are reflected before checkPromoteLearnerReady
			// and checkTransferSnapshotBudget. Enforce on the leader even when
			// g.compactedIndex == 0 so every compacted follower's tail
			// (max(K, M) .. A] <= (M .. A] <= MaxTransferSnapshotBytes.
			if g.rn.HasReady() {
				dirty[cmd.groupKey] = g
			}
			if len(dirty) > 0 {
				w.flushDirty(dirty)
			}
			if g.evicted {
				cmd.propErrCh.Send(ErrNodeEvicted)
				return
			}
			if g.walErr != nil {
				cmd.propErrCh.Send(g.walErr)
				return
			}
			if g.sealed {
				cmd.propErrCh.Send(virtuallog.ErrEpochSealed)
				return
			}
			if wouldRemoveAllVoters(g.confState, cmd.confChange) {
				cmd.propErrCh.Send(fmt.Errorf("%w: %w", virtuallog.ErrInvalidConfig, ErrLastVoter))
				return
			}
			if g.rn.BasicStatus().RaftState == raft.StateLeader {
				if err := g.loglet.checkPromoteLearnerReady(g, cmd.confChange); err != nil {
					cmd.propErrCh.Send(err)
					return
				}
				if addsNewMember(g.confState, cmd.confChange) {
					if g.compactedIndex > 0 {
						cmd.confChange = stampConfChangeTransferFloor(cmd.confChange, g.compactedIndex)
					}
					if err := g.loglet.checkTransferSnapshotBudget(g, cmd.confChange, nil); err != nil {
						cmd.propErrCh.Send(err)
						return
					}
				}
			}
		}
		w.wakeGroup(g)
		err := g.rn.ProposeConfChange(cmd.confChange)
		dirty[g.key] = g
		cmd.propErrCh.Send(err)
	case skCmdReadIndex:
		if g.evicted {
			cmd.readIdxCh.Send(readIndexReply{err: ErrNodeEvicted})
			return
		}
		if g.walErr != nil {
			cmd.readIdxCh.Send(readIndexReply{err: g.walErr})
			return
		}
		w.wakeGroup(g)
		st := g.rn.BasicStatus()
		if st.Lead == raft.None {
			cmd.readIdxCh.Send(readIndexReply{err: errors.New("safekeeper: no leader")})
			return
		}
		reqCtx := cmd.readCtx
		pr := &pendingRead{
			ch:     cmd.readIdxCh,
			leadID: st.Lead,
		}
		g.pendingReads[reqCtx] = pr
		// go.etcd.io/raft/v3 silently drops MsgReadIndex on a newly elected
		// leader until the leader commits an entry in its current term (its
		// election no-op). Defer rn.ReadIndex until g.appliedTerm >= st.Term
		// so linearizable reads complete immediately once the no-op commits
		// instead of waiting for the 200ms client retry timer.
		if st.RaftState == raft.StateLeader && g.appliedTerm < st.GetTerm() {
			pr.deferred = true
		} else {
			g.rn.ReadIndex(reqCtx[:])
		}
		dirty[g.key] = g
	case skCmdReadRange:
		recs, err := g.loglet.readCommittedRecords(cmd.ctx, g, cmd.fromIndex, cmd.limit)
		cmd.rangeCh.Send(readRangeReply{records: recs, err: err})
	case skCmdWatermark:
		cmd.wmCh.Send(wmReply{
			wm:               g.lastCmdWM,
			commitIndex:      g.commitIndex,
			sealed:           g.sealed,
			sealBarrierIndex: g.sealBarrierIndex,
		})
	case skCmdMembers:
		if g.evicted {
			cmd.membersCh.Send(membersReply{err: ErrNodeEvicted})
			return
		}
		cmd.membersCh.Send(membersReply{
			members:        membersFromConfState(g.confState, g.memberAddrs, g.loglet.seedPeerAddrs),
			consensusAddrs: cloneMemberAddrs(g.memberAddrs),
		})
	case skCmdCompact:
		if g.evicted {
			cmd.compactErrCh.Send(ErrNodeEvicted)
			return
		}
		// Flush any pending Raft Ready state (including unstable entries from
		// earlier skCmdStep/skCmdPropose commands in the same drain batch) into
		// g.storage before collecting suffix compaction pins and snapshotting.
		if g.rn.HasReady() {
			dirty[cmd.groupKey] = g
		}
		if len(dirty) > 0 {
			w.flushDirty(dirty)
		}
		cmd.compactErrCh.Send(w.handleCompact(g, cmd.compactIndex))
	case skCmdTransferLeader:
		w.handleTransferLeaderCmd(g, cmd, dirty)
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
	existingTransferSnapIdx := curSnap.GetMetadata().GetIndex()
	firstIdx, err := g.storage.FirstIndex()
	if err != nil {
		return fmt.Errorf("safekeeper: read first index before compact on node %d: %w", g.nodeID, err)
	}
	var storageBaseIdx uint64
	if firstIdx > 0 {
		storageBaseIdx = firstIdx - 1
	}

	if upToIndex <= g.compactedIndex {
		if cw, ok := g.wal.(CompactableWALStore); ok && storageBaseIdx > 0 {
			if err := cw.Compact(storageBaseIdx); err != nil {
				if storageBaseIdx > g.pendingWALCompactIdx {
					g.pendingWALCompactIdx = storageBaseIdx
				}
				return err
			}
			if storageBaseIdx >= g.pendingWALCompactIdx {
				g.pendingWALCompactIdx = 0
			}
		}
		if g.appliedIndex > existingTransferSnapIdx {
			g.loglet.refreshTransferSnapshot(g)
		}
		return nil
	}

	// Case B: node installed a transfer snapshot at storageBaseIdx > g.compactedIndex
	// carrying retained records for (g.compactedIndex .. storageBaseIdx], and the
	// caller is compacting strictly inside that retained window (upToIndex < storageBaseIdx).
	// Trim the retained snapshot records and persist the updated compaction boundary
	// into the snapshot at storageBaseIdx without attempting to compact g.storage below
	// storageBaseIdx.
	if upToIndex < storageBaseIdx {
		trimmed := filterRetainedRecords(g.snapshotRetainedRecords, upToIndex, storageBaseIdx)
		updatedMeta := g.snapMeta
		updatedMeta.Version = safekeeperSnapshotMetaVersion
		updatedMeta.PartitionID = g.loglet.partitionID
		updatedMeta.Epoch = g.loglet.epoch
		updatedMeta.CompactedIndex = upToIndex
		updatedMeta.RetainedRecords = trimmed
		metaBytes, err := encodeSnapshotMeta(updatedMeta)
		if err != nil {
			return err
		}
		snapTerm, err := g.storage.Term(storageBaseIdx)
		if err != nil {
			return fmt.Errorf("safekeeper: read base snapshot term at %d on node %d: %w", storageBaseIdx, g.nodeID, err)
		}
		hs, _, err := g.storage.InitialState()
		if err != nil {
			return fmt.Errorf("safekeeper: read hardstate before retained trim on node %d: %w", g.nodeID, err)
		}
		csCopy, _ := proto.Clone(g.compactedConfState).(*raftpb.ConfState)
		if csCopy == nil {
			csCopy, _ = proto.Clone(curSnap.GetMetadata().GetConfState()).(*raftpb.ConfState)
		}
		snap := &raftpb.Snapshot{
			Data: metaBytes,
			Metadata: &raftpb.SnapshotMetadata{
				Index:     proto.Uint64(storageBaseIdx),
				Term:      proto.Uint64(snapTerm),
				ConfState: csCopy,
			},
		}
		if cw, ok := g.wal.(CompactableWALStore); ok {
			if err := cw.SaveCompactSnapshot(hs, snap); err != nil {
				return fmt.Errorf("safekeeper: persist trimmed snapshot at %d on node %d: %w", storageBaseIdx, g.nodeID, err)
			}
		} else {
			var retained []*raftpb.Entry
			lastIdx, err := g.storage.LastIndex()
			if err != nil {
				return fmt.Errorf("safekeeper: read last index before retained trim on node %d: %w", g.nodeID, err)
			}
			for cur := storageBaseIdx + 1; cur <= lastIdx; {
				ents, err := g.storage.Entries(cur, lastIdx+1, storageScanBatchBytes)
				if err != nil {
					return fmt.Errorf("safekeeper: read retained entries before trim on node %d: %w", g.nodeID, err)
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
				return fmt.Errorf("safekeeper: persist trimmed snapshot at %d on node %d: %w", storageBaseIdx, g.nodeID, err)
			}
		}
		g.compactedIndex = upToIndex
		g.snapshotRetainedRecords = trimmed
		g.snapMeta = updatedMeta
		if g.appliedIndex > storageBaseIdx {
			g.loglet.refreshTransferSnapshot(g)
		}
		if cw, ok := g.wal.(CompactableWALStore); ok {
			if err := cw.Compact(storageBaseIdx); err != nil {
				if storageBaseIdx > g.pendingWALCompactIdx {
					g.pendingWALCompactIdx = storageBaseIdx
				}
				return fmt.Errorf("safekeeper: compact wal at %d on node %d: %w", storageBaseIdx, g.nodeID, err)
			}
			if storageBaseIdx >= g.pendingWALCompactIdx {
				g.pendingWALCompactIdx = 0
			}
		}
		return nil
	}

	meta, csAtIdx, err := g.loglet.snapshotMetaAtIndex(g, upToIndex)
	if err != nil {
		return fmt.Errorf("safekeeper: compute snapshot metadata at %d on node %d: %w", upToIndex, g.nodeID, err)
	}
	// Preflight transfer snapshot budget BEFORE mutating WAL or g.storage when
	// compacting a pre-admission prefix — covering BOTH already-applied member
	// additions AND pending uncommitted member additions in g.storage so neither
	// an offline nor an in-flight joiner can ever be stranded above
	// MaxTransferSnapshotBytes.
	if err := g.loglet.preflightCompactTransferSnapshot(g, upToIndex, csAtIdx); err != nil {
		return err
	}
	meta.CompactedIndex = upToIndex
	meta.RetainedRecords = nil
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
	csCopy, _ := proto.Clone(csAtIdx).(*raftpb.ConfState)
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

	if upToIndex > existingTransferSnapIdx {
		if _, err := g.storage.CreateSnapshot(upToIndex, csAtIdx, metaBytes); err != nil {
			return fmt.Errorf("safekeeper: create snapshot at %d on node %d: %w", upToIndex, g.nodeID, err)
		}
	}
	if err := g.storage.Compact(upToIndex); err != nil && !errors.Is(err, raft.ErrCompacted) {
		return fmt.Errorf("safekeeper: compact memory storage at %d on node %d: %w", upToIndex, g.nodeID, err)
	}
	g.compactedIndex = upToIndex
	g.compactedConfState = csCopy
	g.snapshotRetainedRecords = nil
	g.snapMeta = meta
	g.compactedSeenProps = propOutcomeMap(meta, g.loglet.partitionID, g.loglet.epoch)
	g.compactedSeenConfOps = confOpIndexMap(meta)
	for id, firstIdx := range g.seenPropFirstIdx {
		if firstIdx <= upToIndex {
			delete(g.seenPropFirstIdx, id)
		}
	}
	if len(g.seenProps) > maxCompactedSeenProps {
		for id, wm := range g.seenProps {
			if wm.Index <= upToIndex {
				if _, kept := g.compactedSeenProps[id]; !kept {
					delete(g.seenProps, id)
				}
			}
		}
	}

	// Keep the in-memory Raft transfer snapshot at g.lastMemberAddIndex (WITHOUT
	// compacting retained memory entries or advancing WAL compaction) whenever
	// g.confState contains members absent from curSnap so any lagging or offline
	// voter admitted after upToIndex always receives a snapshot whose
	// Metadata.ConfState includes it along with all retained commands.
	if g.appliedIndex > upToIndex {
		g.loglet.refreshTransferSnapshot(g)
	}

	if cw, ok := g.wal.(CompactableWALStore); ok {
		if err := cw.Compact(upToIndex); err != nil {
			if upToIndex > g.pendingWALCompactIdx {
				g.pendingWALCompactIdx = upToIndex
			}
			return fmt.Errorf("safekeeper: compact wal at %d on node %d: %w", upToIndex, g.nodeID, err)
		}
		if upToIndex >= g.pendingWALCompactIdx {
			g.pendingWALCompactIdx = 0
		}
	}
	return nil
}

// collectRetainedCommandRecords collects all committed, deduplicated command
// records strictly in (afterIndex .. upToIndex] from g.snapshotRetainedRecords
// and g.storage so transfer snapshots preserve the full uncompacted command tail
// for joiners and lagging followers.
func (l *Loglet) collectRetainedCommandRecords(g *skGroup, afterIndex, upToIndex uint64) ([]snapshotRetainedRecord, error) {
	recs, _, err := l.collectRetainedCommandRecordsWithSeen(g, afterIndex, upToIndex)
	return recs, err
}

func (l *Loglet) collectRetainedCommandRecordsWithSeen(g *skGroup, afterIndex, upToIndex uint64) ([]snapshotRetainedRecord, map[uint64]struct{}, error) {
	if upToIndex <= afterIndex {
		return nil, nil, nil
	}
	out := filterRetainedRecords(g.snapshotRetainedRecords, afterIndex, upToIndex)

	firstIdx, err := g.storage.FirstIndex()
	if err != nil {
		return nil, nil, err
	}
	start := afterIndex + 1
	if firstIdx > start {
		start = firstIdx
	}
	if start > upToIndex {
		return out, nil, nil
	}
	maxIdx := upToIndex
	if g.sealed && g.sealBarrierIndex > 0 && g.sealBarrierIndex < maxIdx {
		maxIdx = g.sealBarrierIndex
	}
	var unappliedSeen map[uint64]struct{}
	for cur := start; cur <= maxIdx; {
		entries, err := g.storage.Entries(cur, maxIdx+1, storageScanBatchBytes)
		if err != nil {
			return nil, nil, err
		}
		if len(entries) == 0 {
			break
		}
		for _, e := range entries {
			idx := e.GetIndex()
			if g.sealed && idx > g.sealBarrierIndex {
				return out, unappliedSeen, nil
			}
			if e.GetType() != raftpb.EntryNormal || len(e.GetData()) == 0 {
				continue
			}
			if idx > g.appliedIndex {
				frame, err := decodeFrame(e.GetData())
				if err != nil {
					continue
				}
				if frame.kind == frameKindSeal && frame.epoch == l.epoch {
					return out, unappliedSeen, nil
				}
				if frame.kind != frameKindCommand {
					continue
				}
				if frame.env.Watermark.PartitionID != l.partitionID || frame.env.Watermark.Epoch != l.epoch {
					continue
				}
				if _, inCompact := g.compactedSeenProps[frame.propID]; inCompact {
					continue
				}
				if _, alreadySeen := g.seenProps[frame.propID]; alreadySeen {
					continue
				}
				if unappliedSeen != nil {
					if _, dup := unappliedSeen[frame.propID]; dup {
						continue
					}
				} else {
					unappliedSeen = make(map[uint64]struct{})
				}
				unappliedSeen[frame.propID] = struct{}{}
				var idempCopy []byte
				if len(frame.env.IdempotencyKey) > 0 {
					idempCopy = []byte(frame.env.IdempotencyKey)
				}
				var payloadCopy []byte
				if len(frame.env.Payload) > 0 {
					payloadCopy = append([]byte(nil), frame.env.Payload...)
				}
				out = append(out, snapshotRetainedRecord{
					PropID:         frame.propID,
					Term:           e.GetTerm(),
					Index:          idx,
					IdempotencyKey: idempCopy,
					Payload:        payloadCopy,
				})
				continue
			}
			propID, ok := peekCommandPropID(e.GetData())
			if !ok {
				continue
			}
			if _, inCompact := g.compactedSeenProps[propID]; inCompact {
				continue
			}
			if firstSeen, seen := g.seenPropFirstIdx[propID]; seen && firstSeen < idx {
				continue
			}
			frame, err := decodeFrame(e.GetData())
			if err != nil || frame.kind != frameKindCommand {
				continue
			}
			if frame.env.Watermark.PartitionID != l.partitionID || frame.env.Watermark.Epoch != l.epoch {
				continue
			}
			var idempCopy []byte
			if len(frame.env.IdempotencyKey) > 0 {
				idempCopy = []byte(frame.env.IdempotencyKey)
			}
			var payloadCopy []byte
			if len(frame.env.Payload) > 0 {
				payloadCopy = append([]byte(nil), frame.env.Payload...)
			}
			out = append(out, snapshotRetainedRecord{
				PropID:         frame.propID,
				Term:           e.GetTerm(),
				Index:          idx,
				IdempotencyKey: idempCopy,
				Payload:        payloadCopy,
			})
		}
		lastSeen := entries[len(entries)-1].GetIndex()
		if lastSeen < cur {
			break
		}
		cur = lastSeen + 1
	}
	return out, unappliedSeen, nil
}

func msgHasConfChange(msg *raftpb.Message) bool {
	if msg == nil {
		return false
	}
	for _, e := range msg.GetEntries() {
		switch e.GetType() {
		case raftpb.EntryConfChange, raftpb.EntryConfChangeV2:
			return true
		}
	}
	return false
}

func (l *Loglet) buildTransferSnapshotPayload(g *skGroup, targetIdx uint64) ([]byte, *raftpb.ConfState, error) {
	return l.buildTransferSnapshotPayloadWithCompacted(g, g.compactedIndex, targetIdx)
}

func (l *Loglet) buildTransferSnapshotPayloadWithCompacted(g *skGroup, compactedIdx, targetIdx uint64) ([]byte, *raftpb.ConfState, error) {
	meta, csAtTarget, err := l.snapshotMetaAtIndex(g, targetIdx)
	if err != nil {
		return nil, nil, err
	}
	retained, err := l.collectRetainedCommandRecords(g, compactedIdx, targetIdx)
	if err != nil {
		return nil, nil, err
	}
	meta.CompactedIndex = compactedIdx
	meta.RetainedRecords = retained
	metaBytes, err := encodeSnapshotMeta(meta)
	if err != nil {
		return nil, nil, err
	}
	return metaBytes, csAtTarget, nil
}

func (l *Loglet) preflightCompactTransferSnapshot(g *skGroup, upToIndex uint64, csAtIdx *raftpb.ConfState) error {
	limit := l.maxTransferSnapshotBytes
	if limit <= 0 {
		return nil
	}

	// Scan pending unapplied g.storage entries (g.appliedIndex .. lastIdx] for
	// any ConfChange / ConfChangeV2 adding a member absent from csAtIdx.
	var pendingAddIdx uint64
	pendingFloor := g.lastMemberAddTransferFloor
	if lastIdx, err := g.storage.LastIndex(); err == nil && lastIdx > g.appliedIndex {
		simVoters := make(map[uint64]struct{})
		simLearners := make(map[uint64]struct{})
		if g.confState != nil {
			for _, id := range g.confState.GetVoters() {
				simVoters[id] = struct{}{}
			}
			for _, id := range g.confState.GetLearners() {
				simLearners[id] = struct{}{}
			}
		}
		simAddrs := cloneMemberAddrs(g.memberAddrs)
		simConfOps := cloneConfOpIndexMap(g.seenConfOps)
		simSealed := g.sealed
		simSealBarrier := g.sealBarrierIndex

		for cur := g.appliedIndex + 1; cur <= lastIdx; {
			entries, err := g.storage.Entries(cur, lastIdx+1, storageScanBatchBytes)
			if err != nil {
				return fmt.Errorf("safekeeper: scan pending entries before compact on node %d: %w", g.nodeID, err)
			}
			if len(entries) == 0 {
				break
			}
			for _, e := range entries {
				idx := e.GetIndex()
				switch e.GetType() {
				case raftpb.EntryConfChange:
					c := &raftpb.ConfChange{}
					if proto.Unmarshal(e.GetData(), c) == nil {
						ccV2 := c.AsV2()
						addedNew, tf := applyConfChangeToSnapshotState(ccV2, l.partitionID, l.epoch, simSealed, simSealBarrier, idx, simVoters, simLearners, simAddrs, simConfOps)
						if addedNew && addsNewMember(csAtIdx, ccV2) {
							if idx > pendingAddIdx {
								pendingAddIdx = idx
							}
							if tf > pendingFloor {
								pendingFloor = tf
							}
						}
					}
				case raftpb.EntryConfChangeV2:
					c := &raftpb.ConfChangeV2{}
					if proto.Unmarshal(e.GetData(), c) == nil {
						addedNew, tf := applyConfChangeToSnapshotState(c, l.partitionID, l.epoch, simSealed, simSealBarrier, idx, simVoters, simLearners, simAddrs, simConfOps)
						if addedNew && addsNewMember(csAtIdx, c) {
							if idx > pendingAddIdx {
								pendingAddIdx = idx
							}
							if tf > pendingFloor {
								pendingFloor = tf
							}
						}
					}
				case raftpb.EntryNormal:
					if len(e.GetData()) > 0 {
						if frame, err := decodeFrame(e.GetData()); err == nil && frame.kind == frameKindSeal && frame.epoch == l.epoch && !simSealed {
							simSealed = true
							simSealBarrier = idx
						}
					}
				}
			}
			lastSeen := entries[len(entries)-1].GetIndex()
			if lastSeen < cur {
				break
			}
			cur = lastSeen + 1
		}
	}

	if pendingAddIdx > upToIndex {
		effectiveFloor := upToIndex
		if pendingFloor > effectiveFloor {
			effectiveFloor = pendingFloor
		}
		if effectiveFloor > pendingAddIdx {
			effectiveFloor = pendingAddIdx
		}
		metaBytes, err := l.projectTransferSnapshotPayload(g, effectiveFloor, pendingAddIdx, nil, nil)
		if err != nil {
			return fmt.Errorf("safekeeper: preflight pending transfer snapshot at %d (compacted %d) on node %d: %w", pendingAddIdx, effectiveFloor, g.nodeID, err)
		}
		if len(metaBytes) > limit {
			return fmt.Errorf("%w: compacting through %d before pending member addition at %d requires transfer snapshot %d bytes exceeding limit %d bytes; compact through at least %d",
				ErrTransferSnapshotTooLarge, upToIndex, pendingAddIdx, len(metaBytes), limit, pendingAddIdx)
		}
		return nil
	}

	if hasMembersNotIn(g.confState, csAtIdx) {
		targetIdx := g.lastMemberAddIndex
		if targetIdx == 0 || targetIdx > g.appliedIndex {
			targetIdx = g.appliedIndex
		}
		if targetIdx > upToIndex {
			effectiveFloor := upToIndex
			if g.lastMemberAddTransferFloor > effectiveFloor {
				effectiveFloor = g.lastMemberAddTransferFloor
			}
			if effectiveFloor > targetIdx {
				effectiveFloor = targetIdx
			}
			transferBytes, _, err := l.buildTransferSnapshotPayloadWithCompacted(g, effectiveFloor, targetIdx)
			if err != nil {
				return fmt.Errorf("safekeeper: preflight transfer snapshot at %d (compacted %d) on node %d: %w", targetIdx, effectiveFloor, g.nodeID, err)
			}
			if len(transferBytes) > limit {
				return fmt.Errorf("%w: compacting through %d before member addition at %d requires transfer snapshot %d bytes exceeding limit %d bytes; compact through at least %d",
					ErrTransferSnapshotTooLarge, upToIndex, targetIdx, len(transferBytes), limit, targetIdx)
			}
		}
	}
	return nil
}

func (l *Loglet) projectTransferSnapshotPayload(
	g *skGroup,
	compactedIdx uint64,
	scanEnd uint64,
	extraCC *raftpb.ConfChangeV2,
	precedingEntries []*raftpb.Entry,
) ([]byte, error) {
	seenProps := clonePropOutcomeMap(g.seenProps)
	seenConfOps := cloneConfOpIndexMap(g.seenConfOps)
	memberAddrs := cloneMemberAddrs(g.memberAddrs)
	voters := make(map[uint64]struct{})
	learners := make(map[uint64]struct{})
	if g.confState != nil {
		for _, id := range g.confState.GetVoters() {
			voters[id] = struct{}{}
		}
		for _, id := range g.confState.GetLearners() {
			learners[id] = struct{}{}
		}
	}
	lastCmdWM := g.lastCmdWM
	sealed := g.sealed
	sealBarrierIndex := g.sealBarrierIndex
	lastMemberAddIndex := g.lastMemberAddIndex
	lastMemberAddTransferFloor := g.lastMemberAddTransferFloor

	retained, err := l.collectRetainedCommandRecords(g, compactedIdx, g.appliedIndex)
	if err != nil {
		return nil, err
	}

	currentTerm := g.rn.BasicStatus().GetTerm()
	applyPendingEntry := func(e *raftpb.Entry, fallbackIdx uint64) {
		idx := e.GetIndex()
		if idx == 0 {
			idx = fallbackIdx
		}
		term := e.GetTerm()
		if term == 0 {
			term = currentTerm
		}
		switch e.GetType() {
		case raftpb.EntryConfChange:
			c := &raftpb.ConfChange{}
			if proto.Unmarshal(e.GetData(), c) == nil {
				if addedNew, tf := applyConfChangeToSnapshotState(c.AsV2(), l.partitionID, l.epoch, sealed, sealBarrierIndex, idx, voters, learners, memberAddrs, seenConfOps); addedNew {
					if idx > lastMemberAddIndex {
						lastMemberAddIndex = idx
					}
					if tf > lastMemberAddTransferFloor {
						lastMemberAddTransferFloor = tf
					}
				}
			}
			return
		case raftpb.EntryConfChangeV2:
			c := &raftpb.ConfChangeV2{}
			if proto.Unmarshal(e.GetData(), c) == nil {
				if addedNew, tf := applyConfChangeToSnapshotState(c, l.partitionID, l.epoch, sealed, sealBarrierIndex, idx, voters, learners, memberAddrs, seenConfOps); addedNew {
					if idx > lastMemberAddIndex {
						lastMemberAddIndex = idx
					}
					if tf > lastMemberAddTransferFloor {
						lastMemberAddTransferFloor = tf
					}
				}
			}
			return
		case raftpb.EntryNormal:
		default:
			return
		}
		if len(e.GetData()) == 0 {
			return
		}
		frame, err := decodeFrame(e.GetData())
		if err != nil {
			return
		}
		switch frame.kind {
		case frameKindSeal:
			if frame.epoch != l.epoch {
				return
			}
			if !sealed {
				sealed = true
				sealBarrierIndex = idx
			}
		case frameKindCommand:
			if sealed && idx > sealBarrierIndex {
				return
			}
			if frame.env.Watermark.PartitionID != l.partitionID || frame.env.Watermark.Epoch != l.epoch {
				return
			}
			if _, dup := seenProps[frame.propID]; dup {
				return
			}
			wm := replication.Watermark{
				PartitionID: l.partitionID,
				Epoch:       l.epoch,
				Term:        term,
				Index:       idx,
			}
			seenProps[frame.propID] = wm
			lastCmdWM = wm
			if idx > compactedIdx {
				var idempCopy []byte
				if len(frame.env.IdempotencyKey) > 0 {
					idempCopy = []byte(frame.env.IdempotencyKey)
				}
				var payloadCopy []byte
				if len(frame.env.Payload) > 0 {
					payloadCopy = append([]byte(nil), frame.env.Payload...)
				}
				retained = append(retained, snapshotRetainedRecord{
					PropID:         frame.propID,
					Term:           term,
					Index:          idx,
					IdempotencyKey: idempCopy,
					Payload:        payloadCopy,
				})
			}
		}
	}

	if scanEnd > g.appliedIndex {
		for cur := g.appliedIndex + 1; cur <= scanEnd; {
			entries, err := g.storage.Entries(cur, scanEnd+1, storageScanBatchBytes)
			if err != nil {
				return nil, err
			}
			if len(entries) == 0 {
				break
			}
			for _, e := range entries {
				applyPendingEntry(e, e.GetIndex())
			}
			lastSeen := entries[len(entries)-1].GetIndex()
			if lastSeen < cur {
				break
			}
			cur = lastSeen + 1
		}
	}

	nextIdx := scanEnd + 1
	for _, e := range precedingEntries {
		idx := e.GetIndex()
		if idx == 0 {
			idx = nextIdx
		}
		applyPendingEntry(e, idx)
		if idx >= nextIdx {
			nextIdx = idx + 1
		}
	}

	if extraCC != nil {
		projectedCCIdx := nextIdx
		if addedNew, tf := applyConfChangeToSnapshotState(extraCC, l.partitionID, l.epoch, sealed, sealBarrierIndex, projectedCCIdx, voters, learners, memberAddrs, seenConfOps); addedNew {
			if projectedCCIdx > lastMemberAddIndex {
				lastMemberAddIndex = projectedCCIdx
			}
			if tf > lastMemberAddTransferFloor {
				lastMemberAddTransferFloor = tf
			}
		}
	}

	var pinnedProps map[uint64]struct{}
	l.waitersMu.Lock()
	for propID, w := range l.waiters {
		if !w.isSeal {
			if pinnedProps == nil {
				pinnedProps = make(map[uint64]struct{})
			}
			pinnedProps[propID] = struct{}{}
		}
	}
	l.waitersMu.Unlock()

	seenLegacy, seenOutcomes := sortedPropOutcomes(seenProps, pinnedProps)
	seenConfLegacy, seenConfEntries := encodeConfOpEntries(seenConfOps)
	projectedMeta := safekeeperSnapshotMeta{
		Version:                    safekeeperSnapshotMetaVersion,
		PartitionID:                l.partitionID,
		Epoch:                      l.epoch,
		LastCmdWM:                  lastCmdWM,
		Sealed:                     sealed,
		SealBarrierIndex:           sealBarrierIndex,
		CompactedIndex:             compactedIdx,
		LastMemberAddIndex:         lastMemberAddIndex,
		LastMemberAddTransferFloor: lastMemberAddTransferFloor,
		RetainedRecords:            retained,
		SeenProps:                  seenLegacy,
		SeenOutcomes:               seenOutcomes,
		MemberAddrs:                memberAddrs,
		SeenConfOps:                seenConfLegacy,
		SeenConfOpEntries:          seenConfEntries,
	}
	return encodeSnapshotMeta(projectedMeta)
}

func (l *Loglet) checkTransferSnapshotBudget(g *skGroup, cc *raftpb.ConfChangeV2, precedingEntries []*raftpb.Entry) error {
	limit := l.maxTransferSnapshotBytes
	if limit <= 0 {
		return nil
	}
	scanEnd := g.appliedIndex
	if lastIdx, err := g.storage.LastIndex(); err == nil && lastIdx > scanEnd {
		scanEnd = lastIdx
	}
	effectiveFloor := g.compactedIndex
	if g.lastMemberAddTransferFloor > effectiveFloor {
		effectiveFloor = g.lastMemberAddTransferFloor
	}
	if cc != nil {
		if meta, ok := decodeConfChangeContext(cc.GetContext()); ok && meta.TransferFloor > effectiveFloor {
			effectiveFloor = meta.TransferFloor
		}
	}
	metaBytes, err := l.projectTransferSnapshotPayload(g, effectiveFloor, scanEnd, cc, precedingEntries)
	if err != nil {
		return err
	}
	if len(metaBytes) > limit {
		return fmt.Errorf("%w: projected transfer snapshot %d bytes exceeds limit %d bytes (compacted through %d, applied %d, last %d); call CompactBefore before AddVoter",
			ErrTransferSnapshotTooLarge, len(metaBytes), limit, effectiveFloor, g.appliedIndex, scanEnd)
	}
	return nil
}

func (l *Loglet) prepareOrRejectForwardedConfChange(g *skGroup, msg *raftpb.Message) (*raftpb.Message, bool) {
	if msg == nil {
		return msg, false
	}
	outMsg := msg
	cloned := false
	entries := msg.GetEntries()
	for i, e := range entries {
		var ccV2 *raftpb.ConfChangeV2
		switch e.GetType() {
		case raftpb.EntryConfChangeV2:
			cc := &raftpb.ConfChangeV2{}
			if proto.Unmarshal(e.GetData(), cc) != nil {
				continue
			}
			ccV2 = cc
		case raftpb.EntryConfChange:
			cc := &raftpb.ConfChange{}
			if proto.Unmarshal(e.GetData(), cc) != nil {
				continue
			}
			ccV2 = cc.AsV2()
		default:
			continue
		}
		if err := l.checkPromoteLearnerReady(g, ccV2); err != nil {
			if meta, ok := decodeConfChangeContext(ccV2.GetContext()); ok && meta.OpID != 0 {
				l.notifyConfWaiter(meta.OpID, err)
				code := confRejectCodeLearnerLagging
				if errors.Is(err, ErrNotFound) {
					code = confRejectCodeMemberNotFound
				}
				if from := msg.GetFrom(); from != 0 && from != g.nodeID && g.binding != nil && g.binding.transport != nil {
					rejMsg := &raftpb.Message{
						Type:    raftpb.MsgReadIndexResp.Enum(),
						From:    proto.Uint64(g.nodeID),
						To:      proto.Uint64(from),
						Context: encodeConfRejectContext(meta.OpID, code),
					}
					_ = g.binding.transport.Send(context.Background(), rejMsg)
				}
			}
			return nil, true
		}
		if !addsNewMember(g.confState, ccV2) {
			continue
		}
		ccStamped := stampConfChangeTransferFloor(ccV2, g.compactedIndex)
		if err := l.checkTransferSnapshotBudget(g, ccStamped, entries[:i]); err != nil {
			if meta, ok := decodeConfChangeContext(ccStamped.GetContext()); ok && meta.OpID != 0 {
				l.notifyConfWaiter(meta.OpID, err)
				if from := msg.GetFrom(); from != 0 && from != g.nodeID && g.binding != nil && g.binding.transport != nil {
					rejMsg := &raftpb.Message{
						Type:    raftpb.MsgReadIndexResp.Enum(),
						From:    proto.Uint64(g.nodeID),
						To:      proto.Uint64(from),
						Context: encodeConfRejectContext(meta.OpID, confRejectCodeTransferSnapshotTooLarge),
					}
					_ = g.binding.transport.Send(context.Background(), rejMsg)
				}
			}
			return nil, true
		}
		if ccStamped != ccV2 {
			if raw, err := proto.Marshal(ccStamped); err == nil {
				if !cloned {
					outMsg, _ = proto.Clone(msg).(*raftpb.Message)
					cloned = true
				}
				if outMsg != nil && i < len(outMsg.Entries) {
					outMsg.Entries[i].Type = raftpb.EntryConfChangeV2.Enum()
					outMsg.Entries[i].Data = raw
				}
			}
		}
	}
	return outMsg, false
}

// refreshTransferSnapshot advances ONLY the in-memory Raft transfer snapshot
// (g.storage.CreateSnapshot) to g.lastMemberAddIndex (falling back to
// g.appliedIndex only when lastMemberAddIndex == 0), with ConfState at that
// index, CompactedIndex = g.compactedIndex, and RetainedRecords covering ONLY
// (g.compactedIndex .. targetIdx], while preserving all uncompacted entries
// back to g.compactedIndex+1 in both raft.MemoryStorage and WALStore.
// Commands, address-only updates, and removals committed AFTER the latest
// member addition (targetIdx+1 .. appliedIndex] are never bundled into the
// transfer snapshot and instead stream to joiners via normal chunked MsgApp.
func (l *Loglet) refreshTransferSnapshot(g *skGroup) {
	if g.compactedIndex == 0 || g.evicted || g.walErr != nil || g.appliedIndex == 0 {
		return
	}
	curSnap, err := g.storage.Snapshot()
	if err != nil {
		return
	}
	// Only advance the in-memory transfer snapshot past g.compactedIndex when
	// g.confState contains a member absent from the current transfer snapshot
	// (e.g., an offline or newly admitted joiner after a compacted prefix).
	// When all members are already present, keep the snapshot at the exact
	// compaction boundary so lagging existing peers replay all post-compaction
	// entries via MsgApp without skipping them.
	if !hasMembersNotIn(g.confState, curSnap.GetMetadata().GetConfState()) {
		return
	}
	targetIdx := g.lastMemberAddIndex
	if targetIdx == 0 || targetIdx > g.appliedIndex {
		targetIdx = g.appliedIndex
	}
	if targetIdx <= curSnap.GetMetadata().GetIndex() {
		return
	}
	lastIdx, err := g.storage.LastIndex()
	if err != nil || targetIdx > lastIdx {
		return
	}
	transferCompactedIdx := g.compactedIndex
	if g.lastMemberAddTransferFloor > transferCompactedIdx {
		transferCompactedIdx = g.lastMemberAddTransferFloor
	}
	if transferCompactedIdx > targetIdx {
		transferCompactedIdx = targetIdx
	}
	metaBytes, csAtTarget, err := l.buildTransferSnapshotPayloadWithCompacted(g, transferCompactedIdx, targetIdx)
	if err != nil {
		return
	}
	if l.maxTransferSnapshotBytes > 0 && len(metaBytes) > l.maxTransferSnapshotBytes {
		return
	}
	_, _ = g.storage.CreateSnapshot(targetIdx, csAtTarget, metaBytes)
}

func (w *skWorker) retryPendingWALCompact(g *skGroup) {
	if g.pendingWALCompactIdx == 0 || g.walErr != nil {
		return
	}
	cw, ok := g.wal.(CompactableWALStore)
	if !ok {
		g.pendingWALCompactIdx = 0
		return
	}
	target := g.pendingWALCompactIdx
	if err := cw.Compact(target); err == nil && target >= g.pendingWALCompactIdx {
		g.pendingWALCompactIdx = 0
	}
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
			if propID, ok := peekCommandPropID(e.GetData()); ok {
				addPinned(propID)
			}
		}
		lastSeen := entries[len(entries)-1].GetIndex()
		if lastSeen < cur {
			break
		}
		cur = lastSeen + 1
	}
	return pinned, nil
}

func (l *Loglet) snapshotMetaAtIndex(g *skGroup, upToIndex uint64) (safekeeperSnapshotMeta, *raftpb.ConfState, error) {
	pinnedProps, err := l.collectPinnedPropIDs(g, upToIndex)
	if err != nil {
		return safekeeperSnapshotMeta{}, nil, err
	}
	if upToIndex == g.appliedIndex {
		seenProps, seenOutcomes := sortedPropOutcomes(g.seenProps, pinnedProps)
		seenConfLegacy, seenConfEntries := encodeConfOpEntries(g.seenConfOps)
		csCopy, _ := proto.Clone(g.confState).(*raftpb.ConfState)
		return safekeeperSnapshotMeta{
			Version:                    safekeeperSnapshotMetaVersion,
			PartitionID:                l.partitionID,
			Epoch:                      l.epoch,
			LastCmdWM:                  g.lastCmdWM,
			Sealed:                     g.sealed,
			SealBarrierIndex:           g.sealBarrierIndex,
			LastMemberAddIndex:         g.lastMemberAddIndex,
			LastMemberAddTransferFloor: g.lastMemberAddTransferFloor,
			SeenProps:                  seenProps,
			SeenOutcomes:               seenOutcomes,
			MemberAddrs:                cloneMemberAddrs(g.memberAddrs),
			SeenConfOps:                seenConfLegacy,
			SeenConfOpEntries:          seenConfEntries,
		}, csCopy, nil
	}
	meta := g.snapMeta
	meta.Version = safekeeperSnapshotMetaVersion
	meta.PartitionID = l.partitionID
	meta.Epoch = l.epoch
	meta.CompactedIndex = 0
	meta.RetainedRecords = nil
	seenProps := clonePropOutcomeMap(g.compactedSeenProps)
	seenConfOps := cloneConfOpIndexMap(g.compactedSeenConfOps)

	voters := make(map[uint64]struct{})
	learners := make(map[uint64]struct{})
	var memberAddrs map[uint64]string
	if g.compactedIndex > 0 {
		if baseCS := g.compactedConfState; baseCS != nil {
			for _, id := range baseCS.GetVoters() {
				voters[id] = struct{}{}
			}
			for _, id := range baseCS.GetLearners() {
				learners[id] = struct{}{}
			}
		}
		memberAddrs = cloneMemberAddrs(g.snapMeta.MemberAddrs)
	} else {
		memberAddrs = make(map[uint64]string)
	}

	firstIdx, err := g.storage.FirstIndex()
	if err != nil {
		return safekeeperSnapshotMeta{}, nil, err
	}
	if upToIndex < firstIdx {
		meta.SeenProps, meta.SeenOutcomes = sortedPropOutcomes(seenProps, pinnedProps)
		meta.MemberAddrs = cloneMemberAddrs(memberAddrs)
		meta.SeenConfOps, meta.SeenConfOpEntries = encodeConfOpEntries(seenConfOps)
		cs := confStateFromSets(voters, learners)
		if len(cs.Voters) == 0 && g.confState != nil {
			cs, _ = proto.Clone(g.confState).(*raftpb.ConfState)
		}
		return meta, cs, nil
	}
	for cur := firstIdx; cur <= upToIndex; {
		entries, err := g.storage.Entries(cur, upToIndex+1, storageScanBatchBytes)
		if err != nil {
			return safekeeperSnapshotMeta{}, nil, err
		}
		if len(entries) == 0 {
			return safekeeperSnapshotMeta{}, nil, fmt.Errorf("safekeeper: missing storage entries at index %d (target %d)", cur, upToIndex)
		}
		for _, e := range entries {
			idx := e.GetIndex()
			switch e.GetType() {
			case raftpb.EntryConfChange:
				cc := &raftpb.ConfChange{}
				if proto.Unmarshal(e.GetData(), cc) == nil {
					if addedNew, tf := applyConfChangeToSnapshotState(cc.AsV2(), l.partitionID, l.epoch, meta.Sealed, meta.SealBarrierIndex, idx, voters, learners, memberAddrs, seenConfOps); addedNew {
						if idx > meta.LastMemberAddIndex {
							meta.LastMemberAddIndex = idx
						}
						if tf > meta.LastMemberAddTransferFloor {
							meta.LastMemberAddTransferFloor = tf
						}
					}
				}
				continue
			case raftpb.EntryConfChangeV2:
				cc := &raftpb.ConfChangeV2{}
				if proto.Unmarshal(e.GetData(), cc) == nil {
					if addedNew, tf := applyConfChangeToSnapshotState(cc, l.partitionID, l.epoch, meta.Sealed, meta.SealBarrierIndex, idx, voters, learners, memberAddrs, seenConfOps); addedNew {
						if idx > meta.LastMemberAddIndex {
							meta.LastMemberAddIndex = idx
						}
						if tf > meta.LastMemberAddTransferFloor {
							meta.LastMemberAddTransferFloor = tf
						}
					}
				}
				continue
			case raftpb.EntryNormal:
			default:
				continue
			}
			if len(e.GetData()) == 0 {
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
			return safekeeperSnapshotMeta{}, nil, fmt.Errorf("safekeeper: non-advancing storage scan at index %d", lastSeen)
		}
		cur = lastSeen + 1
	}
	meta.SeenProps, meta.SeenOutcomes = sortedPropOutcomes(seenProps, pinnedProps)
	meta.MemberAddrs = cloneMemberAddrs(memberAddrs)
	meta.SeenConfOps, meta.SeenConfOpEntries = encodeConfOpEntries(seenConfOps)
	cs := confStateFromSets(voters, learners)
	if len(cs.Voters) == 0 && g.confState != nil {
		cs, _ = proto.Clone(g.confState).(*raftpb.ConfState)
	}
	return meta, cs, nil
}

func sortedPendingReadKeys(pending map[readCtxKey]*pendingRead) []readCtxKey {
	return slices.SortedFunc(maps.Keys(pending), func(a, b readCtxKey) int {
		return bytes.Compare(a[:], b[:])
	})
}

func failPendingReads(pending map[readCtxKey]*pendingRead, err error) {
	if len(pending) == 0 {
		return
	}
	for _, id := range sortedPendingReadKeys(pending) {
		pending[id].ch.Send(readIndexReply{err: err})
		delete(pending, id)
	}
}

const maxReadyIters = 16

func isLeaderPreSendMsg(m *raftpb.Message) bool {
	if m == nil {
		return false
	}
	switch m.GetType() {
	case raftpb.MsgApp, raftpb.MsgHeartbeat:
		return true
	default:
		return false
	}
}

func (w *skWorker) flushDirty(dirty map[string]*skGroup) {
	for len(dirty) > 0 {
		for _, k := range slices.Sorted(maps.Keys(dirty)) {
			g := dirty[k]
			delete(dirty, k)
			if g.walErr != nil || g.evictionHandled {
				continue
			}
			for iter := 0; iter < maxReadyIters; iter++ {
				if g.walErr != nil || g.evictionHandled {
					break
				}
				if !g.rn.HasReady() {
					if iter == 0 {
						w.updateStatus(g)
						w.maybeAdvanceLeaderSafeTime(g, dst.Or(g.loglet.world).Now().UnixNano())
					}
					break
				}
				rd := g.rn.Ready()
				l := g.loglet
				if len(rd.Messages) > 1 && dst.Simulated(l.world) {
					slices.SortStableFunc(rd.Messages, func(a, b *raftpb.Message) int {
						if a.GetTo() != b.GetTo() {
							if a.GetTo() < b.GetTo() {
								return -1
							}
							return 1
						}
						if a.GetType() != b.GetType() {
							if a.GetType() < b.GetType() {
								return -1
							}
							return 1
						}
						if a.GetIndex() < b.GetIndex() {
							return -1
						}
						if a.GetIndex() > b.GetIndex() {
							return 1
						}
						return 0
					})
				}

				var snapMeta safekeeperSnapshotMeta
				var hasSnapMeta bool
				if !raft.IsEmptySnap(rd.Snapshot) {
					meta, err := decodeSnapshotMeta(rd.Snapshot.GetData())
					if err != nil {
						g.walErr = err
						failPendingReads(g.pendingReads, err)
						break
					}
					if err := l.validateSnapshotMeta(meta); err != nil {
						g.walErr = err
						failPendingReads(g.pendingReads, err)
						break
					}
					snapMeta = meta
					hasSnapMeta = meta.Version != 0
				}

				needWALSave := !raft.IsEmptyHardState(rd.HardState) || !raft.IsEmptySnap(rd.Snapshot) || len(rd.Entries) > 0
				canPreSendLeader := needWALSave &&
					len(rd.Messages) > 0 &&
					g.rn.BasicStatus().RaftState == raft.StateLeader &&
					raft.IsEmptySnap(rd.Snapshot) &&
					(raft.IsEmptyHardState(rd.HardState) ||
						(rd.HardState.GetTerm() == g.lastSavedTerm && rd.HardState.GetVote() == g.lastSavedVote))

				var preSent []bool
				var preSentAll bool
				if canPreSendLeader {
					preSentAll = true
					for i, m := range rd.Messages {
						if m.GetTo() == 0 || m.GetTo() == g.nodeID {
							continue
						}
						if isLeaderPreSendMsg(m) {
							if m.GetType() == raftpb.MsgHeartbeat {
								w.attachSafeTimeToOutboundHeartbeat(g, m)
							}
							_ = g.binding.transport.Send(context.Background(), m)
							if preSent != nil {
								preSent[i] = true
							}
						} else if preSentAll {
							preSentAll = false
							preSent = make([]bool, len(rd.Messages))
							for j := 0; j < i; j++ {
								mj := rd.Messages[j]
								if mj.GetTo() != 0 && mj.GetTo() != g.nodeID && isLeaderPreSendMsg(mj) {
									preSent[j] = true
								}
							}
						}
					}
				}

				if needWALSave {
					if err := g.wal.Save(rd.HardState, rd.Snapshot, rd.Entries); err != nil {
						g.walErr = err
						failPendingReads(g.pendingReads, err)
						break
					}
					if !raft.IsEmptyHardState(rd.HardState) {
						g.lastSavedTerm = rd.HardState.GetTerm()
						g.lastSavedVote = rd.HardState.GetVote()
					}
				}

				var snapSealed bool
				var snapSealBarrier uint64
				var snapSealedCmdIdx uint64
				var snapOutcomes map[uint64]replication.Watermark
				var snapPeerUpdates []peerUpdate
				if !raft.IsEmptySnap(rd.Snapshot) {
					prevConfState := g.confState
					prevMemberAddrs := g.memberAddrs
					_ = g.storage.ApplySnapshot(rd.Snapshot)
					clear(g.seenPropFirstIdx)
					snapIdx := rd.Snapshot.GetMetadata().GetIndex()
					effectiveCompactedIdx := snapIdx
					if hasSnapMeta && snapMeta.CompactedIndex > 0 && snapMeta.CompactedIndex < snapIdx {
						effectiveCompactedIdx = snapMeta.CompactedIndex
					}
					g.compactedIndex = effectiveCompactedIdx
					if cs := rd.Snapshot.GetMetadata().GetConfState(); cs != nil {
						csClone, _ := proto.Clone(cs).(*raftpb.ConfState)
						g.confState = csClone
						csCompactClone, _ := proto.Clone(cs).(*raftpb.ConfState)
						g.compactedConfState = csCompactClone
					}
					// Remove obsolete peer routes for any remote member present prior to
					// snapshot install that is absent from the newly installed ConfState.
					for _, depID := range departedRemoteMembers(g.nodeID, prevConfState, g.confState, prevMemberAddrs) {
						snapPeerUpdates = append(snapPeerUpdates, peerUpdate{
							nodeID: depID,
							remove: true,
						})
					}
					if hasSnapMeta {
						g.snapMeta = snapMeta
						g.lastMemberAddIndex = snapMeta.LastMemberAddIndex
						g.lastMemberAddTransferFloor = snapMeta.LastMemberAddTransferFloor
						g.snapshotRetainedRecords = filterRetainedRecords(snapMeta.RetainedRecords, effectiveCompactedIdx, snapIdx)
						snapOutcomes = propOutcomeMap(snapMeta, l.partitionID, l.epoch)
						g.compactedSeenProps = snapOutcomes
						for id, wm := range snapOutcomes {
							if existing, ok := g.seenProps[id]; !ok || (existing.Index == 0 && wm.Index > 0) {
								g.seenProps[id] = wm
							}
						}
						g.memberAddrs = cloneMemberAddrs(snapMeta.MemberAddrs)
						g.compactedSeenConfOps = confOpIndexMap(snapMeta)
						// Adopt the exact deterministic seenConfOps state from the snapshot.
						g.seenConfOps = cloneConfOpIndexMap(g.compactedSeenConfOps)
						for _, id := range slices.Sorted(maps.Keys(g.memberAddrs)) {
							addr := g.memberAddrs[id]
							if id != g.nodeID && addr != "" && isMemberInConfState(g.confState, id) {
								snapPeerUpdates = append(snapPeerUpdates, peerUpdate{
									nodeID: id,
									addr:   addr,
									remove: false,
								})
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
					} else {
						g.snapshotRetainedRecords = nil
					}
					if snapIdx > g.appliedIndex {
						g.appliedIndex = snapIdx
						g.appliedTerm = rd.Snapshot.GetMetadata().GetTerm()
					}
					if snapIdx > g.commitIndex {
						g.commitIndex = snapIdx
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
				if !preSentAll {
					for i, m := range rd.Messages {
						if preSent != nil && preSent[i] {
							continue
						}
						if m.GetTo() == 0 || m.GetTo() == g.nodeID {
							continue
						}
						if m.GetType() == raftpb.MsgHeartbeat {
							w.attachSafeTimeToOutboundHeartbeat(g, m)
						}
						sendErr := g.binding.transport.Send(context.Background(), m)
						if m.GetType() == raftpb.MsgSnap {
							status := raft.SnapshotFinish
							if sendErr != nil {
								status = raft.SnapshotFailure
							}
							snapReports = append(snapReports, snapReport{to: m.GetTo(), status: status})
						}
					}
				}

				var summary applySummary
				if len(rd.CommittedEntries) > 0 {
					summary = l.applyCommittedEntries(g, rd.CommittedEntries, true)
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
				if len(g.pendingReads) > 0 {
					for _, id := range sortedPendingReadKeys(g.pendingReads) {
						pr := g.pendingReads[id]
						if pr.ready && g.appliedIndex >= pr.readIndex {
							pr.ch.Send(readIndexReply{index: pr.readIndex})
							delete(g.pendingReads, id)
						}
					}
				}

				g.rn.Advance(rd)
				for _, sr := range snapReports {
					g.rn.ReportSnapshot(sr.to, sr.status)
				}
				w.updateStatus(g)
				if len(g.pendingReads) > 0 {
					st := g.rn.BasicStatus()
					issuedDeferred := false
					for _, id := range sortedPendingReadKeys(g.pendingReads) {
						pr := g.pendingReads[id]
						if !pr.deferred {
							continue
						}
						if st.RaftState != raft.StateLeader || st.Lead != pr.leadID {
							pr.ch.Send(readIndexReply{err: errors.New("safekeeper: leader changed before read index")})
							delete(g.pendingReads, id)
							continue
						}
						if g.appliedTerm >= st.GetTerm() {
							pr.deferred = false
							g.rn.ReadIndex(id[:])
							issuedDeferred = true
						}
					}
					if issuedDeferred {
						dirty[g.key] = g
					}
				}
				w.maybeAdvanceLeaderSafeTime(g, dst.Or(g.loglet.world).Now().UnixNano())

				// If the log prefix was previously compacted (g.compactedIndex > 0) and
				// membership just changed, refresh ONLY the in-memory Raft transfer
				// snapshot to g.appliedIndex (NEVER compacting retained memory entries
				// or WAL segments) so go.etcd.io/raft/v3 joiners catching up via MsgSnap
				// always receive a Snapshot.Metadata.ConfState containing them while
				// ReadRange and crash recovery retain all uncompacted command payloads.
				if summary.confChanged && g.compactedIndex > 0 {
					l.refreshTransferSnapshot(g)
				}

				// Apply transport PeerUpdater hooks BEFORE resolving conf-change waiters
				// so callers returning from AddVoter/RemoveNode observe updated peer routes.
				// Route transitions are serialized under l.peerRouteMu with provisional
				// rollbacks so a timed-out AddVoter never clobbers a committed route.
				for _, pu := range snapPeerUpdates {
					if pu.remove {
						l.commitPeerRouteRemove(g.nodeID, pu.nodeID, g.peerUpdater, g.peerUpdaterScoped)
					} else {
						l.commitPeerRouteAdd(g.nodeID, pu.nodeID, pu.addr, g.peerUpdater, g.peerUpdaterScoped)
					}
				}
				for _, pu := range summary.peerUpdates {
					if pu.remove {
						l.commitPeerRouteRemove(g.nodeID, pu.nodeID, g.peerUpdater, g.peerUpdaterScoped)
					} else {
						l.commitPeerRouteAdd(g.nodeID, pu.nodeID, pu.addr, g.peerUpdater, g.peerUpdaterScoped)
					}
				}

				// Resolve conf-change waiters BEFORE local self-eviction fails unrelated
				// waiters so a leader removing itself resolves its own RemoveNode call
				// cleanly with nil.
				for _, cn := range summary.confNotifications {
					l.notifyConfWaiter(cn.opID, cn.err)
				}
				if hasSnapMeta && (len(snapMeta.SeenConfOps) > 0 || len(snapMeta.SeenConfOpEntries) > 0) {
					l.resolveSnapshotConfWaiters(snapMeta)
				}

				// Resolve committed command proposal waiters BEFORE publishing l.sealed
				// so an Append retry loop can never observe l.sealed==true before its
				// committed outcome is buffered in waiter.ch. Publish l.sealed and
				// l.sealBarrierIndex BEFORE resolving Seal waiters so immediate post-Seal
				// ReadRange/Watermark calls never observe a zero sealBarrierIndex.
				for _, n := range summary.notifications {
					if !n.isSeal {
						l.notifyWaiter(n.propID, n.out)
					}
				}
				if hasSnapMeta && len(snapOutcomes) > 0 {
					l.resolveSnapshotCommandWaiters(snapOutcomes)
				}

				if snapSealed && !summary.sealed {
					summary.sealed = true
					summary.sealBarrierIndex = snapSealBarrier
					summary.sealedCmdIndex = snapSealedCmdIdx
				}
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
				for _, n := range summary.notifications {
					if n.isSeal {
						l.notifyWaiter(n.propID, n.out)
					}
				}
				if hasSnapMeta && snapMeta.Sealed {
					l.resolveSnapshotSealWaiters(g.lastCmdWM)
				}

				if g.evicted && !g.evictionHandled {
					g.evictionHandled = true
					g.binding.unregisterTransport()
					l.cleanupNodePeerRoutes(g.nodeID)
					g.binding.markEvicted()
					failPendingReads(g.pendingReads, ErrNodeEvicted)
					l.onNodeEvicted(g.nodeID)
					break
				}

				if len(g.pendingReads) > 0 {
					curLead := g.binding.loadLeadState().leadID
					for _, id := range sortedPendingReadKeys(g.pendingReads) {
						pr := g.pendingReads[id]
						if curLead == raft.None || (pr.leadID != 0 && curLead != pr.leadID) {
							pr.ch.Send(readIndexReply{err: errors.New("safekeeper: leader lost or changed during read index")})
							delete(g.pendingReads, id)
						}
					}
				}

				w.retryPendingWALCompact(g)
				if maxRetained := l.maxRetainedEntries; maxRetained > 0 && g.walErr == nil && g.appliedIndex > maxRetained {
					if firstIdx, err := g.storage.FirstIndex(); err == nil && g.appliedIndex >= firstIdx {
						retained := g.appliedIndex - firstIdx + 1
						margin := maxRetained / 4
						if margin < 64 {
							margin = 64
						}
						if retained >= maxRetained+margin {
							target := g.appliedIndex - maxRetained
							if target >= firstIdx {
								_ = w.handleCompact(g, target)
							}
						}
					}
				}
			}
			if g.walErr == nil && !g.evictionHandled && g.rn.HasReady() {
				dirty[k] = g
			}
		}
	}
}

func (w *skWorker) updateStatus(g *skGroup) {
	if g.evicted {
		if g.evictionHandled {
			g.binding.markEvicted()
		} else {
			g.binding.leadState.Store(zeroNodeLeadState)
			g.binding.quiescent.Store(false)
		}
		g.binding.commitIndex.Store(g.commitIndex)
		g.binding.appliedIndex.Store(g.appliedIndex)
		return
	}
	st := g.rn.BasicStatus()
	lead := st.Lead
	if lead != 0 && len(g.confState.GetVoters()) > 0 && !isMemberInConfState(g.confState, lead) {
		lead = 0
	}
	isLeader := st.RaftState == raft.StateLeader
	term := st.GetTerm()
	prev := g.binding.storeLeadState(lead, term, isLeader)
	g.binding.commitIndex.Store(g.commitIndex)
	g.binding.appliedIndex.Store(g.appliedIndex)
	if lead != 0 && (lead != prev.leadID || term > prev.term || (isLeader && !prev.isLeader)) {
		g.loglet.onLeadershipUpdated(g.nodeID, lead, term, isLeader)
	}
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
				l.applyConfChangeEntry(g, idx, cc.AsV2(), notify, &summary)
			}
		case raftpb.EntryConfChangeV2:
			cc := &raftpb.ConfChangeV2{}
			if proto.Unmarshal(e.GetData(), cc) == nil {
				l.applyConfChangeEntry(g, idx, cc, notify, &summary)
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
				if existing, dup := g.seenProps[frame.propID]; dup {
					if _, inCompact := g.compactedSeenProps[frame.propID]; !inCompact {
						if _, hasFirst := g.seenPropFirstIdx[frame.propID]; !hasFirst && existing.Index > 0 {
							g.seenPropFirstIdx[frame.propID] = existing.Index
						}
					}
					break
				}
				wm := replication.Watermark{
					PartitionID: l.partitionID,
					Epoch:       l.epoch,
					Term:        e.GetTerm(),
					Index:       idx,
				}
				g.seenProps[frame.propID] = wm
				g.seenPropFirstIdx[frame.propID] = idx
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
		g.appliedTerm = e.GetTerm()
		if idx > g.commitIndex {
			g.commitIndex = idx
		}
	}
	return summary
}

func (l *Loglet) readCommittedRecords(ctx context.Context, g *skGroup, fromIndex uint64, limit int) ([]virtuallog.Record, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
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
	if fromIndex > 0 && g.compactedIndex > 0 && fromIndex <= g.compactedIndex {
		return nil, fmt.Errorf("%w: requested index %d <= compacted index %d", ErrCompacted, fromIndex, g.compactedIndex)
	}

	start := firstIdx
	if g.compactedIndex > 0 && g.compactedIndex+1 < start {
		start = g.compactedIndex + 1
	}
	if fromIndex > start {
		start = fromIndex
	}
	if start > maxIndex {
		return nil, nil
	}

	var out []virtuallog.Record
	if limit > 0 {
		capHint := limit
		if avail := maxIndex - start + 1; avail < uint64(capHint) {
			capHint = int(avail)
		}
		if capHint > 1024 {
			capHint = 1024
		}
		if capHint > 0 {
			out = make([]virtuallog.Record, 0, capHint)
		}
	}

	// Serve any uncompacted command records carried by an installed transfer
	// snapshot (strictly in (g.compactedIndex .. firstIdx-1]) before scanning
	// g.storage entries from firstIdx onward.
	for _, sr := range g.snapshotRetainedRecords {
		if sr.Index < start {
			continue
		}
		if sr.Index >= firstIdx || sr.Index > maxIndex {
			break
		}
		if g.sealed && sr.Index > g.sealBarrierIndex {
			return out, nil
		}
		rec, err := l.materializeRetainedRecord(sr)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
		if limit > 0 && len(out) >= limit {
			return out, nil
		}
	}

	storageStart := start
	if firstIdx > storageStart {
		storageStart = firstIdx
	}
	if storageStart > maxIndex {
		return out, nil
	}

	// Normal path: g.appliedIndex >= maxIndex, so g.seenPropFirstIdx covers all
	// committed entries in [firstIdx .. maxIndex] and we jump directly to
	// max(firstIdx, fromIndex) in O(limit). If a tiny unapplied committed window
	// exists (maxIndex > g.appliedIndex), start at min(storageStart, g.appliedIndex+1)
	// and deduplicate only that unapplied tail locally.
	scanStart := storageStart
	var unappliedSeen map[uint64]struct{}
	if maxIndex > g.appliedIndex {
		if g.appliedIndex+1 < scanStart {
			scanStart = g.appliedIndex + 1
		}
		unappliedSeen = make(map[uint64]struct{})
	}

	done := false
	for cur := scanStart; cur <= maxIndex && !done; {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		avail := maxIndex - cur + 1
		batchHi := maxIndex + 1
		if limit > 0 {
			want := uint64(limit - len(out))
			var span uint64
			if want >= avail || want > avail/2 {
				span = avail
			} else {
				span = want * 2
				if span < 16 {
					span = 16
				}
				if span > avail {
					span = avail
				}
			}
			batchHi = cur + span
		}
		entries, err := g.storage.Entries(cur, batchHi, storageScanBatchBytes)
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
			if e.GetType() != raftpb.EntryNormal {
				continue
			}
			data := e.GetData()
			if len(data) == 0 {
				continue
			}
			propID, ok := peekCommandPropID(data)
			if !ok {
				continue
			}
			if _, inCompact := g.compactedSeenProps[propID]; inCompact {
				continue
			}
			if firstSeen, seen := g.seenPropFirstIdx[propID]; seen && firstSeen < idx {
				continue
			}
			if unappliedSeen != nil && idx > g.appliedIndex {
				if _, dup := unappliedSeen[propID]; dup {
					continue
				}
				unappliedSeen[propID] = struct{}{}
			}
			if idx < start {
				continue
			}

			frame, err := decodeFrame(data)
			if err != nil || frame.kind != frameKindCommand {
				continue
			}
			if frame.env.Watermark.PartitionID != l.partitionID || frame.env.Watermark.Epoch != l.epoch {
				return nil, fmt.Errorf("%w: committed entry at index %d has (%q, epoch %d), want (%q, epoch %d)",
					virtuallog.ErrFenced, idx, frame.env.Watermark.PartitionID, frame.env.Watermark.Epoch, l.partitionID, l.epoch)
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

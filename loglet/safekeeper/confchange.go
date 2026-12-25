package safekeeper

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
	"google.golang.org/protobuf/proto"

	"github.com/tree-db/treedb-distributed/virtuallog"
)

var (
	// ErrLastVoter indicates a RemoveNode request attempted to remove the last
	// remaining voting member from the Safekeeper Raft quorum.
	ErrLastVoter = errors.New("safekeeper: cannot remove last remaining voter")

	// ErrNodeEvicted indicates that the local Safekeeper node(s) have been
	// removed from the Raft quorum via a committed membership change.
	ErrNodeEvicted = errors.New("safekeeper: local node evicted from quorum")

	// ErrTransferSnapshotTooLarge indicates that admitting a new voter after a
	// prior compaction would require a transfer snapshot carrying retained
	// uncompacted records larger than Config.MaxTransferSnapshotBytes; callers
	// should checkpoint and call CompactBefore before retrying AddVoter.
	ErrTransferSnapshotTooLarge = errors.New("safekeeper: transfer snapshot exceeds maximum size")

	// ErrLearnerLagging indicates that PromoteLearner was rejected because the
	// target non-voting learner's replicated Match index lags behind the
	// leader's CommitIndex by more than Config.MaxPromoteLagEntries (or has not
	// yet completed initial snapshot/log catch-up).
	ErrLearnerLagging = errors.New("safekeeper: learner lagging behind commit index")

	// ErrNotFound indicates that the requested member node ID is not present in
	// the Safekeeper Raft group's configuration.
	ErrNotFound = errors.New("safekeeper: member not found")
)

// DefaultMaxTransferSnapshotBytes is the default maximum serialized metadata
// size (including retained uncompacted command records) permitted for a Raft
// transfer snapshot when admitting a new voter past a compacted prefix. It
// stays safely within TCPTransport's 16 MiB frame limit.
const DefaultMaxTransferSnapshotBytes = 8 << 20

// DefaultMaxPromoteLagEntries is the default maximum lag (commitIndex - match)
// permitted when PromoteLearner upgrades a non-voting learner to a full voter.
const DefaultMaxPromoteLagEntries uint64 = 64

// Member describes a Raft member (voter or non-voting learner) of a Safekeeper
// group.
type Member struct {
	ID        uint64 `json:"id"`
	Addr      string `json:"addr,omitempty"`
	IsLearner bool   `json:"is_learner,omitempty"`
}

// PeerUpdater is an optional hook invoked when Safekeeper Raft membership
// changes so network transports can dynamically add or remove peer routes.
// If Config.PeerUpdater is nil and the configured Transport implements
// PeerUpdater, Loglet automatically detects and uses it.
type PeerUpdater interface {
	AddPeer(nodeID uint64, addr string) error
	RemovePeer(nodeID uint64) error
}

type voidPeerUpdater interface {
	AddPeer(nodeID uint64, addr string)
	RemovePeer(nodeID uint64)
}

type voidScopedPeerUpdater interface {
	AddScopedPeer(groupKey string, nodeID uint64, addr string)
	RemoveScopedPeer(groupKey string, nodeID uint64)
}

type voidPeerUpdaterAdapter struct {
	u voidPeerUpdater
}

func (a voidPeerUpdaterAdapter) AddPeer(nodeID uint64, addr string) error {
	if addr == "" {
		return nil
	}
	a.u.AddPeer(nodeID, addr)
	return nil
}

func (a voidPeerUpdaterAdapter) RemovePeer(nodeID uint64) error {
	a.u.RemovePeer(nodeID)
	return nil
}

type voidScopedPeerUpdaterAdapter struct {
	u        voidScopedPeerUpdater
	groupKey string
}

func (a voidScopedPeerUpdaterAdapter) AddPeer(nodeID uint64, addr string) error {
	if addr == "" {
		return nil
	}
	a.u.AddScopedPeer(a.groupKey, nodeID, addr)
	return nil
}

func (a voidScopedPeerUpdaterAdapter) RemovePeer(nodeID uint64) error {
	a.u.RemoveScopedPeer(a.groupKey, nodeID)
	return nil
}

const (
	confChangeContextVersion uint32 = 1
	maxSeenConfOps           int    = 4096

	confRejectContextMagic                 = "SKCCREJ1"
	confRejectCodeTransferSnapshotTooLarge = byte(1)
	confRejectCodeLearnerLagging           = byte(2)
	confRejectCodeMemberNotFound           = byte(3)
)

func encodeConfRejectContext(opID uint64, code byte) []byte {
	buf := make([]byte, len(confRejectContextMagic)+1+8)
	copy(buf, confRejectContextMagic)
	buf[len(confRejectContextMagic)] = code
	binary.BigEndian.PutUint64(buf[len(confRejectContextMagic)+1:], opID)
	return buf
}

func decodeConfRejectContext(ctx []byte) (opID uint64, code byte, ok bool) {
	if len(ctx) != len(confRejectContextMagic)+1+8 {
		return 0, 0, false
	}
	if string(ctx[:len(confRejectContextMagic)]) != confRejectContextMagic {
		return 0, 0, false
	}
	return binary.BigEndian.Uint64(ctx[len(confRejectContextMagic)+1:]), ctx[len(confRejectContextMagic)], true
}

type confChangeContext struct {
	Version       uint32 `json:"v"`
	OpID          uint64 `json:"op_id,omitempty"`
	NodeID        uint64 `json:"node_id"`
	Addr          string `json:"addr,omitempty"`
	PartitionID   string `json:"partition_id"`
	Epoch         uint64 `json:"epoch"`
	TransferFloor uint64 `json:"tf,omitempty"`
	Promote       bool   `json:"promote,omitempty"`
}

func stampConfChangeTransferFloor(cc *raftpb.ConfChangeV2, floor uint64) *raftpb.ConfChangeV2 {
	if cc == nil || floor == 0 {
		return cc
	}
	meta, ok := decodeConfChangeContext(cc.GetContext())
	if !ok || meta.TransferFloor >= floor {
		return cc
	}
	meta.TransferFloor = floor
	raw, err := encodeConfChangeContext(meta)
	if err != nil {
		return cc
	}
	cloned, _ := proto.Clone(cc).(*raftpb.ConfChangeV2)
	cloned.Context = raw
	return cloned
}

type snapshotConfOp struct {
	OpID  uint64 `json:"op_id"`
	Index uint64 `json:"index"`
}

type provisionalPeerRoute struct {
	opID uint64
	addr string
}

func encodeConfChangeContext(c confChangeContext) ([]byte, error) {
	c.Version = confChangeContextVersion
	raw, err := json.Marshal(c)
	if err != nil {
		return nil, fmt.Errorf("safekeeper: marshal conf change context: %w", err)
	}
	return raw, nil
}

func decodeConfChangeContext(data []byte) (confChangeContext, bool) {
	if len(data) == 0 {
		return confChangeContext{}, false
	}
	var c confChangeContext
	if err := json.Unmarshal(data, &c); err != nil {
		return confChangeContext{}, false
	}
	if c.Version != confChangeContextVersion {
		return confChangeContext{}, false
	}
	return c, true
}

type confWaiter struct {
	once dst.Once
	ch   dst.Chan[error]
}

func (w *confWaiter) resolve(err error) {
	w.once.Do(func() {
		w.ch.Send(err)
	})
}

type confNotification struct {
	opID uint64
	err  error
}

type peerUpdate struct {
	nodeID uint64
	addr   string
	remove bool
}

type membersReply struct {
	members        []Member
	consensusAddrs map[uint64]string
	err            error
}

func noopConfChangeV2() *raftpb.ConfChangeV2 {
	return &raftpb.ConfChangeV2{
		Transition: raftpb.ConfChangeTransitionAuto.Enum(),
		Changes: []*raftpb.ConfChangeSingle{
			{
				Type:   raftpb.ConfChangeUpdateNode.Enum(),
				NodeId: proto.Uint64(0),
			},
		},
	}
}

func cloneMemberAddrs(src map[uint64]string) map[uint64]string {
	if len(src) == 0 {
		return make(map[uint64]string)
	}
	out := make(map[uint64]string, len(src))
	for id, addr := range src {
		if id != 0 && addr != "" {
			out[id] = addr
		}
	}
	return out
}

func confOpIndexMap(meta safekeeperSnapshotMeta) map[uint64]uint64 {
	n := len(meta.SeenConfOps)
	if len(meta.SeenConfOpEntries) > n {
		n = len(meta.SeenConfOpEntries)
	}
	out := make(map[uint64]uint64, n)
	for _, id := range meta.SeenConfOps {
		if id != 0 {
			out[id] = 0
		}
	}
	for _, entry := range meta.SeenConfOpEntries {
		if entry.OpID != 0 {
			out[entry.OpID] = entry.Index
		}
	}
	return out
}

func cloneConfOpIndexMap(src map[uint64]uint64) map[uint64]uint64 {
	out := make(map[uint64]uint64, len(src))
	for id, idx := range src {
		if id != 0 {
			out[id] = idx
		}
	}
	return out
}

// recordSeenConfOpDeterministic records opID at commitIdx into the replicated
// state machine's seenConfOps map and deterministically evicts the oldest entry
// by (commitIndex, opID) whenever len(seen) exceeds maxSeenConfOps. Because
// every replica executes this in identical committed Raft log order (and local
// compaction never mutates or re-prunes seenConfOps), every replica maintains
// bit-for-bit identical seenConfOps regardless of compaction or restarts.
func recordSeenConfOpDeterministic(seen map[uint64]uint64, opID uint64, commitIdx uint64) {
	if opID == 0 {
		return
	}
	seen[opID] = commitIdx
	for len(seen) > maxSeenConfOps {
		var oldestID uint64
		var oldestIdx uint64
		first := true
		for id, idx := range seen {
			if first || idx < oldestIdx || (idx == oldestIdx && id < oldestID) {
				oldestID = id
				oldestIdx = idx
				first = false
			}
		}
		delete(seen, oldestID)
	}
}

// encodeConfOpEntries serializes the exact deterministic seenConfOps map
// without pruning or local-state dependence.
func encodeConfOpEntries(seen map[uint64]uint64) ([]uint64, []snapshotConfOp) {
	if len(seen) == 0 {
		return nil, nil
	}
	var legacy []uint64
	var entries []snapshotConfOp
	for id, idx := range seen {
		if id == 0 {
			continue
		}
		if idx > 0 {
			entries = append(entries, snapshotConfOp{OpID: id, Index: idx})
		} else {
			legacy = append(legacy, id)
		}
	}
	if len(entries) > 0 {
		slices.SortFunc(entries, func(a, b snapshotConfOp) int {
			if a.OpID < b.OpID {
				return -1
			}
			if a.OpID > b.OpID {
				return 1
			}
			return 0
		})
	}
	if len(legacy) > 0 {
		slices.Sort(legacy)
	}
	return legacy, entries
}

func isVoter(cs *raftpb.ConfState, nodeID uint64) bool {
	if cs == nil || nodeID == 0 {
		return false
	}
	for _, id := range cs.GetVoters() {
		if id == nodeID {
			return true
		}
	}
	for _, id := range cs.GetVotersOutgoing() {
		if id == nodeID {
			return true
		}
	}
	return false
}

func isMemberInConfState(cs *raftpb.ConfState, nodeID uint64) bool {
	if isVoter(cs, nodeID) {
		return true
	}
	if cs == nil || nodeID == 0 {
		return false
	}
	for _, id := range cs.GetLearners() {
		if id == nodeID {
			return true
		}
	}
	for _, id := range cs.GetLearnersNext() {
		if id == nodeID {
			return true
		}
	}
	return false
}

// hasMembersNotIn reports whether current contains any member ID (voter or
// learner) that is absent from base.
func hasMembersNotIn(current, base *raftpb.ConfState) bool {
	if current == nil {
		return false
	}
	for _, set := range [][]uint64{
		current.GetVoters(),
		current.GetVotersOutgoing(),
		current.GetLearners(),
		current.GetLearnersNext(),
	} {
		for _, id := range set {
			if id != 0 && !isMemberInConfState(base, id) {
				return true
			}
		}
	}
	return false
}

func addsNewMember(cs *raftpb.ConfState, cc *raftpb.ConfChangeV2) bool {
	if cc == nil {
		return false
	}
	for _, ch := range cc.GetChanges() {
		nid := ch.GetNodeId()
		if nid == 0 {
			continue
		}
		if ch.GetType() == raftpb.ConfChangeAddNode || ch.GetType() == raftpb.ConfChangeAddLearnerNode {
			if !isMemberInConfState(cs, nid) {
				return true
			}
		}
	}
	return false
}

func departedRemoteMembers(selfID uint64, prevCS, newCS *raftpb.ConfState, prevAddrs map[uint64]string) []uint64 {
	var departed []uint64
	seen := make(map[uint64]struct{})
	check := func(id uint64) {
		if id == 0 || id == selfID {
			return
		}
		if _, dup := seen[id]; dup {
			return
		}
		seen[id] = struct{}{}
		if !isMemberInConfState(newCS, id) {
			departed = append(departed, id)
		}
	}
	if prevCS != nil {
		for _, set := range [][]uint64{
			prevCS.GetVoters(),
			prevCS.GetVotersOutgoing(),
			prevCS.GetLearners(),
			prevCS.GetLearnersNext(),
		} {
			for _, id := range set {
				check(id)
			}
		}
	}
	for id := range prevAddrs {
		check(id)
	}
	slices.Sort(departed)
	return departed
}

func wouldRemoveAllVoters(cs *raftpb.ConfState, cc *raftpb.ConfChangeV2) bool {
	if cc == nil || len(cc.GetChanges()) == 0 {
		return false
	}
	voters := make(map[uint64]struct{})
	if cs != nil {
		for _, id := range cs.GetVoters() {
			voters[id] = struct{}{}
		}
	}
	hadRemoval := false
	for _, ch := range cc.GetChanges() {
		nid := ch.GetNodeId()
		if nid == 0 {
			continue
		}
		switch ch.GetType() {
		case raftpb.ConfChangeAddNode:
			voters[nid] = struct{}{}
		case raftpb.ConfChangeRemoveNode, raftpb.ConfChangeAddLearnerNode:
			delete(voters, nid)
			hadRemoval = true
		}
	}
	return hadRemoval && len(voters) == 0
}

func isLearner(cs *raftpb.ConfState, nodeID uint64) bool {
	if cs == nil || nodeID == 0 || isVoter(cs, nodeID) {
		return false
	}
	for _, id := range cs.GetLearners() {
		if id == nodeID {
			return true
		}
	}
	for _, id := range cs.GetLearnersNext() {
		if id == nodeID {
			return true
		}
	}
	return false
}

func membersFromConfState(cs *raftpb.ConfState, addrs map[uint64]string, seedAddrs map[uint64]string) []Member {
	if cs == nil {
		return nil
	}
	capHint := len(cs.GetVoters()) + len(cs.GetVotersOutgoing()) + len(cs.GetLearners()) + len(cs.GetLearnersNext())
	roleByID := make(map[uint64]bool, capHint) // true = learner, false = voter
	ids := make([]uint64, 0, capHint)
	addMember := func(id uint64, learner bool) {
		if id == 0 {
			return
		}
		if prevLearner, ok := roleByID[id]; ok {
			if prevLearner && !learner {
				roleByID[id] = false
			}
			return
		}
		roleByID[id] = learner
		ids = append(ids, id)
	}
	for _, id := range cs.GetVoters() {
		addMember(id, false)
	}
	for _, id := range cs.GetVotersOutgoing() {
		addMember(id, false)
	}
	for _, id := range cs.GetLearners() {
		addMember(id, true)
	}
	for _, id := range cs.GetLearnersNext() {
		addMember(id, true)
	}
	slices.Sort(ids)
	out := make([]Member, len(ids))
	for i, id := range ids {
		addr := addrs[id]
		if addr == "" {
			addr = seedAddrs[id]
		}
		out[i] = Member{
			ID:        id,
			Addr:      addr,
			IsLearner: roleByID[id],
		}
	}
	return out
}

type nodePeerUpdaterBinding struct {
	nodeID   uint64
	updater  PeerUpdater
	isScoped bool
}

func (l *Loglet) peerUpdaterForNode(nodeID uint64, nodeTransport Transport) (PeerUpdater, bool) {
	if l.peerUpdater != nil {
		return l.peerUpdater, false
	}
	var base Transport
	if l.cfgTransport != nil {
		base = l.cfgTransport
	} else if eng := l.engines[nodeID]; eng != nil && eng.transport != nil {
		base = eng.transport
	} else {
		base = l.transport
	}
	if pu, ok := nodeTransport.(PeerUpdater); ok && pu != nil {
		// If nodeTransport is a distinct group-scoped transport derived from
		// ScopedTransportProvider, routes installed on it are group-scoped.
		if len(l.engines) > 0 && nodeTransport != base {
			return pu, true
		}
		if len(l.engines) > 0 {
			if vspu, ok := base.(voidScopedPeerUpdater); ok && vspu != nil {
				return voidScopedPeerUpdaterAdapter{u: vspu, groupKey: l.groupKey}, true
			}
		}
		return pu, false
	}
	if len(l.engines) > 0 {
		if vspu, ok := base.(voidScopedPeerUpdater); ok && vspu != nil {
			return voidScopedPeerUpdaterAdapter{u: vspu, groupKey: l.groupKey}, true
		}
	}
	if pu, ok := base.(PeerUpdater); ok && pu != nil {
		return pu, false
	}
	if vpu, ok := nodeTransport.(voidPeerUpdater); ok && vpu != nil {
		return voidPeerUpdaterAdapter{u: vpu}, false
	}
	if vpu, ok := base.(voidPeerUpdater); ok && vpu != nil {
		return voidPeerUpdaterAdapter{u: vpu}, false
	}
	return nil, false
}

func (l *Loglet) allNodePeerUpdaters() []nodePeerUpdaterBinding {
	l.nodesMu.RLock()
	nodes := make([]*skNodeBinding, 0, len(l.nodes))
	for _, n := range l.nodes {
		if n != nil && !n.evicted.Load() {
			nodes = append(nodes, n)
		}
	}
	l.nodesMu.RUnlock()

	if l.peerUpdater != nil {
		if len(nodes) == 0 {
			return []nodePeerUpdaterBinding{{nodeID: l.localNodeID, updater: l.peerUpdater, isScoped: false}}
		}
		return []nodePeerUpdaterBinding{{nodeID: nodes[0].id, updater: l.peerUpdater, isScoped: false}}
	}

	var out []nodePeerUpdaterBinding
	seen := make(map[any]struct{}, len(nodes))
	for _, n := range nodes {
		pu, isScoped := l.peerUpdaterForNode(n.id, n.transport)
		if pu == nil {
			continue
		}
		if !isScoped {
			if rt := reflect.TypeOf(pu); rt != nil && rt.Comparable() {
				if _, dup := seen[pu]; dup {
					continue
				}
				seen[pu] = struct{}{}
			}
		}
		out = append(out, nodePeerUpdaterBinding{nodeID: n.id, updater: pu, isScoped: isScoped})
	}
	return out
}

func (l *Loglet) appliedRoutesForNodeLocked(localNodeID uint64) map[uint64]string {
	if l.appliedRoutesByNode == nil {
		l.appliedRoutesByNode = make(map[uint64]map[uint64]string)
	}
	m := l.appliedRoutesByNode[localNodeID]
	if m == nil {
		m = make(map[uint64]string)
		l.appliedRoutesByNode[localNodeID] = m
	}
	return m
}

func (l *Loglet) recordScopedPeerLocked(localNodeID, remoteNodeID uint64, pu PeerUpdater, isScoped bool) {
	if !isScoped || pu == nil || remoteNodeID == 0 {
		return
	}
	if l.scopedUpdaters == nil {
		l.scopedUpdaters = make(map[uint64]PeerUpdater)
	}
	l.scopedUpdaters[localNodeID] = pu
	if l.scopedInstalledPeers == nil {
		l.scopedInstalledPeers = make(map[uint64]map[uint64]struct{})
	}
	peers := l.scopedInstalledPeers[localNodeID]
	if peers == nil {
		peers = make(map[uint64]struct{})
		l.scopedInstalledPeers[localNodeID] = peers
	}
	peers[remoteNodeID] = struct{}{}
}

func (l *Loglet) clearScopedPeerLocked(localNodeID, remoteNodeID uint64) {
	if peers := l.scopedInstalledPeers[localNodeID]; peers != nil {
		delete(peers, remoteNodeID)
	}
}

func (l *Loglet) allUpdatersConvergedLocked() bool {
	for localNodeID, applied := range l.appliedRoutesByNode {
		for remoteID, committedAddr := range l.committedRoutes {
			if remoteID == localNodeID {
				continue
			}
			appliedAddr, ok := applied[remoteID]
			if !ok || appliedAddr != committedAddr {
				return false
			}
		}
		for remoteID := range applied {
			if remoteID == localNodeID {
				continue
			}
			if _, committed := l.committedRoutes[remoteID]; committed {
				continue
			}
			if _, prov := l.provisionalRoutes[remoteID]; prov {
				continue
			}
			return false
		}
	}
	for _, seeds := range l.pendingSeedRoutes {
		if len(seeds) > 0 {
			return false
		}
	}
	return true
}

// cleanupNodePeerRoutes removes localNodeID from per-updater convergence
// tracking and tears down any dynamically installed group-scoped peer routes
// while leaving caller-owned unscoped default routes untouched. MUST be called
// only after the local group is stopped/detached or marked evicted.
func (l *Loglet) cleanupNodePeerRoutes(localNodeID uint64) {
	l.peerRouteMu.Lock()
	defer l.peerRouteMu.Unlock()

	if l.cleanedRouteNodes == nil {
		l.cleanedRouteNodes = make(map[uint64]struct{})
	}
	l.cleanedRouteNodes[localNodeID] = struct{}{}
	delete(l.appliedRoutesByNode, localNodeID)
	delete(l.pendingSeedRoutes, localNodeID)
	pu := l.scopedUpdaters[localNodeID]
	delete(l.scopedUpdaters, localNodeID)
	peers := l.scopedInstalledPeers[localNodeID]
	delete(l.scopedInstalledPeers, localNodeID)

	if pu != nil && len(peers) > 0 {
		ids := make([]uint64, 0, len(peers))
		for id := range peers {
			ids = append(ids, id)
		}
		slices.Sort(ids)
		for _, id := range ids {
			_ = pu.RemovePeer(id)
		}
	}
	if l.allUpdatersConvergedLocked() {
		l.peerRouteRetryPending.Store(false)
	}
}

// beginProvisionalPeerRoute registers a provisional peer route for opID under
// l.peerRouteMu so concurrent committed route updates and deferred rollbacks
// are strictly serialized. Returns (true, nil) if a provisional route was
// installed and should be rolled back on uncommitted failure.
func (l *Loglet) beginProvisionalPeerRoute(opID uint64, nodeID uint64, addr string) (bool, error) {
	if addr == "" || (l.localNodeID != 0 && nodeID == l.localNodeID) {
		return false, nil
	}
	updaters := l.allNodePeerUpdaters()

	l.peerRouteMu.Lock()
	defer l.peerRouteMu.Unlock()
	if _, committed := l.committedRoutes[nodeID]; committed {
		return false, nil
	}
	var added []nodePeerUpdaterBinding
	for _, b := range updaters {
		if b.nodeID != 0 && b.nodeID == nodeID {
			continue
		}
		if _, cleaned := l.cleanedRouteNodes[b.nodeID]; cleaned {
			continue
		}
		if err := b.updater.AddPeer(nodeID, addr); err != nil {
			seedAddr := l.seedPeerAddrs[nodeID]
			for _, prev := range added {
				if seedAddr != "" {
					if rerr := prev.updater.AddPeer(nodeID, seedAddr); rerr == nil {
						l.recordScopedPeerLocked(prev.nodeID, nodeID, prev.updater, prev.isScoped)
					}
					continue
				}
				_ = prev.updater.RemovePeer(nodeID)
				if prev.isScoped {
					l.clearScopedPeerLocked(prev.nodeID, nodeID)
				}
			}
			return false, fmt.Errorf("safekeeper: pre-propose AddPeer(%d, %q): %w", nodeID, addr, err)
		}
		l.recordScopedPeerLocked(b.nodeID, nodeID, b.updater, b.isScoped)
		added = append(added, b)
	}
	if l.provisionalRoutes == nil {
		l.provisionalRoutes = make(map[uint64]provisionalPeerRoute)
	}
	l.provisionalRoutes[nodeID] = provisionalPeerRoute{opID: opID, addr: addr}
	return true, nil
}

// rollbackProvisionalPeerRoute removes a provisional peer route ONLY if nodeID
// has not been committed in the meantime and opID still owns the active
// provisional slot.
func (l *Loglet) rollbackProvisionalPeerRoute(opID uint64, nodeID uint64) {
	if l.localNodeID != 0 && nodeID == l.localNodeID {
		return
	}
	updaters := l.allNodePeerUpdaters()

	l.peerRouteMu.Lock()
	defer l.peerRouteMu.Unlock()
	if _, committed := l.committedRoutes[nodeID]; committed {
		if prov, ok := l.provisionalRoutes[nodeID]; ok && prov.opID == opID {
			delete(l.provisionalRoutes, nodeID)
		}
		return
	}
	prov, ok := l.provisionalRoutes[nodeID]
	if !ok || prov.opID != opID {
		return
	}
	delete(l.provisionalRoutes, nodeID)
	seedAddr := l.seedPeerAddrs[nodeID]
	for _, b := range updaters {
		if b.nodeID != 0 && b.nodeID == nodeID {
			continue
		}
		if seedAddr != "" {
			if err := b.updater.AddPeer(nodeID, seedAddr); err == nil {
				l.recordScopedPeerLocked(b.nodeID, nodeID, b.updater, b.isScoped)
			}
			continue
		}
		if err := b.updater.RemovePeer(nodeID); err == nil && b.isScoped {
			l.clearScopedPeerLocked(b.nodeID, nodeID)
		}
	}
}

func (l *Loglet) clearPendingSeedRouteLocked(localNodeID, remoteNodeID uint64) {
	if seeds := l.pendingSeedRoutes[localNodeID]; seeds != nil {
		delete(seeds, remoteNodeID)
		if len(seeds) == 0 {
			delete(l.pendingSeedRoutes, localNodeID)
		}
	}
}

func (l *Loglet) commitPeerRouteAdd(localNodeID, nodeID uint64, addr string, pu PeerUpdater, isScoped bool) {
	l.peerRouteMu.Lock()
	defer l.peerRouteMu.Unlock()
	l.clearPendingSeedRouteLocked(localNodeID, nodeID)
	if addr == "" {
		delete(l.provisionalRoutes, nodeID)
		if l.allUpdatersConvergedLocked() {
			l.peerRouteRetryPending.Store(false)
		}
		return
	}
	if l.committedRoutes == nil {
		l.committedRoutes = make(map[uint64]string)
	}
	l.committedRoutes[nodeID] = addr
	delete(l.provisionalRoutes, nodeID)
	if pu == nil {
		if l.allUpdatersConvergedLocked() {
			l.peerRouteRetryPending.Store(false)
		}
		return
	}
	applied := l.appliedRoutesForNodeLocked(localNodeID)
	if err := pu.AddPeer(nodeID, addr); err == nil {
		applied[nodeID] = addr
		l.recordScopedPeerLocked(localNodeID, nodeID, pu, isScoped)
		if l.allUpdatersConvergedLocked() {
			l.peerRouteRetryPending.Store(false)
		}
	} else {
		if cur, ok := applied[nodeID]; ok && cur == addr {
			delete(applied, nodeID)
		}
		l.peerRouteRetryPending.Store(true)
	}
}

func (l *Loglet) commitPeerRouteRemove(localNodeID, nodeID uint64, pu PeerUpdater, isScoped bool) {
	l.peerRouteMu.Lock()
	defer l.peerRouteMu.Unlock()
	delete(l.committedRoutes, nodeID)
	l.clearPendingSeedRouteLocked(localNodeID, nodeID)
	if _, hasProv := l.provisionalRoutes[nodeID]; hasProv {
		return
	}
	if pu == nil {
		if applied := l.appliedRoutesByNode[localNodeID]; applied != nil {
			delete(applied, nodeID)
		}
		if l.allUpdatersConvergedLocked() {
			l.peerRouteRetryPending.Store(false)
		}
		return
	}
	applied := l.appliedRoutesForNodeLocked(localNodeID)
	if err := pu.RemovePeer(nodeID); err == nil {
		delete(applied, nodeID)
		if isScoped {
			l.clearScopedPeerLocked(localNodeID, nodeID)
		}
		if l.allUpdatersConvergedLocked() {
			l.peerRouteRetryPending.Store(false)
		}
	} else {
		if _, ok := applied[nodeID]; !ok {
			applied[nodeID] = ""
		}
		l.peerRouteRetryPending.Store(true)
	}
}

func (l *Loglet) reconcileCommittedPeerRoutes(selfNodeID uint64, pu PeerUpdater, isScoped bool) {
	if pu == nil || !l.peerRouteRetryPending.Load() {
		return
	}
	l.peerRouteMu.Lock()
	defer l.peerRouteMu.Unlock()

	applied := l.appliedRoutesForNodeLocked(selfNodeID)
	for id, addr := range l.committedRoutes {
		if id == selfNodeID {
			continue
		}
		if appliedAddr, ok := applied[id]; ok && appliedAddr == addr {
			continue
		}
		if err := pu.AddPeer(id, addr); err == nil {
			applied[id] = addr
			l.recordScopedPeerLocked(selfNodeID, id, pu, isScoped)
		}
	}
	for id := range applied {
		if id == selfNodeID {
			continue
		}
		if _, committed := l.committedRoutes[id]; committed {
			continue
		}
		if _, prov := l.provisionalRoutes[id]; prov {
			continue
		}
		if err := pu.RemovePeer(id); err == nil {
			delete(applied, id)
			if isScoped {
				l.clearScopedPeerLocked(selfNodeID, id)
			}
		}
	}
	if seeds := l.pendingSeedRoutes[selfNodeID]; len(seeds) > 0 {
		for id, addr := range seeds {
			if id == selfNodeID {
				delete(seeds, id)
				continue
			}
			if _, committed := l.committedRoutes[id]; committed {
				delete(seeds, id)
				continue
			}
			if err := pu.AddPeer(id, addr); err == nil {
				l.recordScopedPeerLocked(selfNodeID, id, pu, isScoped)
				delete(seeds, id)
			}
		}
		if len(seeds) == 0 {
			delete(l.pendingSeedRoutes, selfNodeID)
		}
	}
	if l.allUpdatersConvergedLocked() {
		l.peerRouteRetryPending.Store(false)
	}
}

func (l *Loglet) reconcileCommittedRouteForNode(nodeID uint64) {
	if !l.peerRouteRetryPending.Load() {
		return
	}
	if l.localNodeID != 0 && nodeID == l.localNodeID {
		return
	}
	updaters := l.allNodePeerUpdaters()
	if len(updaters) == 0 {
		return
	}

	l.peerRouteMu.Lock()
	defer l.peerRouteMu.Unlock()
	committedAddr, ok := l.committedRoutes[nodeID]
	if !ok {
		return
	}
	for _, b := range updaters {
		if b.nodeID == nodeID {
			continue
		}
		if _, cleaned := l.cleanedRouteNodes[b.nodeID]; cleaned {
			continue
		}
		applied := l.appliedRoutesForNodeLocked(b.nodeID)
		if appliedAddr, has := applied[nodeID]; has && appliedAddr == committedAddr {
			continue
		}
		if err := b.updater.AddPeer(nodeID, committedAddr); err == nil {
			applied[nodeID] = committedAddr
			l.recordScopedPeerLocked(b.nodeID, nodeID, b.updater, b.isScoped)
		}
	}
	if l.allUpdatersConvergedLocked() {
		l.peerRouteRetryPending.Store(false)
	}
}

func (l *Loglet) registerConfWaiter(opID uint64) *confWaiter {
	w := &confWaiter{
		ch: dst.MakeChan[error](dst.Or(l.world), 1),
	}
	l.confWaitersMu.Lock()
	l.confWaiters[opID] = w
	l.confWaitersMu.Unlock()
	return w
}

func (l *Loglet) deleteConfWaiter(opID uint64) {
	l.confWaitersMu.Lock()
	delete(l.confWaiters, opID)
	l.confWaitersMu.Unlock()
}

func (l *Loglet) notifyConfWaiter(opID uint64, err error) {
	l.confWaitersMu.Lock()
	w := l.confWaiters[opID]
	l.confWaitersMu.Unlock()
	if w != nil {
		w.resolve(err)
	}
}

func (l *Loglet) resolveSnapshotConfWaiters(meta safekeeperSnapshotMeta) {
	if len(meta.SeenConfOps) == 0 && len(meta.SeenConfOpEntries) == 0 {
		return
	}
	l.confWaitersMu.Lock()
	if len(l.confWaiters) == 0 {
		l.confWaitersMu.Unlock()
		return
	}
	var resolved []uint64
	for _, opID := range meta.SeenConfOps {
		if _, ok := l.confWaiters[opID]; ok {
			resolved = append(resolved, opID)
		}
	}
	for _, entry := range meta.SeenConfOpEntries {
		if _, ok := l.confWaiters[entry.OpID]; ok {
			resolved = append(resolved, entry.OpID)
		}
	}
	l.confWaitersMu.Unlock()
	for _, opID := range resolved {
		l.notifyConfWaiter(opID, nil)
	}
}

func (l *Loglet) allNodesEvicted() bool {
	l.nodesMu.RLock()
	defer l.nodesMu.RUnlock()
	if len(l.nodes) == 0 {
		return false
	}
	hasEvicted := false
	for _, n := range l.nodes {
		if n == nil {
			continue
		}
		if !n.evicted.Load() {
			return false
		}
		hasEvicted = true
	}
	return hasEvicted
}

func (l *Loglet) onNodeEvicted(nodeID uint64) {
	if l.allNodesEvicted() {
		l.evictedOnce.Do(func() {
			l.evictedCh.Close()
		})
		l.waitersMu.Lock()
		for _, id := range slices.Sorted(maps.Keys(l.waiters)) {
			l.waiters[id].resolve(propOutcome{err: ErrNodeEvicted})
			delete(l.waiters, id)
		}
		l.waitersMu.Unlock()

		l.confWaitersMu.Lock()
		for _, id := range slices.Sorted(maps.Keys(l.confWaiters)) {
			l.confWaiters[id].resolve(ErrNodeEvicted)
			delete(l.confWaiters, id)
		}
		l.confWaitersMu.Unlock()
		return
	}
	l.WakeAll()
}

// Members performs a linearizable Raft ReadIndex check and returns all current
// committed members (both voters and non-voting learners, sorted by ID)
// together with their recorded network addresses.
func (l *Loglet) Members(ctx context.Context) ([]Member, error) {
	rep, err := l.linearizableMembersReply(ctx)
	if err != nil {
		return nil, err
	}
	return rep.members, nil
}

func (l *Loglet) linearizableMembersReply(ctx context.Context) (membersReply, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return membersReply{}, err
	}
	l.stateMu.RLock()
	closed := l.closed
	sealed := l.sealed
	l.stateMu.RUnlock()
	if closed {
		return membersReply{}, virtuallog.ErrClosed
	}
	if l.allNodesEvicted() {
		return membersReply{}, ErrNodeEvicted
	}

	node, err := l.linearizableReadNode(ctx, sealed)
	if err != nil {
		return membersReply{}, err
	}

	w := dst.Or(l.world)
	replyCh := dst.MakeChan[membersReply](w, 1)
	if err := node.enqueueContext(ctx, skCmd{
		kind:      skCmdMembers,
		groupKey:  l.groupKey,
		membersCh: replyCh,
	}); err != nil {
		return membersReply{}, err
	}
	var (
		rep    membersReply
		retErr error
	)
	dst.Select(w,
		dst.OnRecv(replyCh, func(v membersReply, _ bool) {
			rep = v
			retErr = v.err
		}),
		dst.OnRecv(node.doneCh, func(_ struct{}, _ bool) { retErr = virtuallog.ErrClosed }),
		dst.OnRecv(l.evictedCh, func(_ struct{}, _ bool) { retErr = ErrNodeEvicted }),
		dst.OnRecv(dst.Done(ctx), func(_ struct{}, _ bool) { retErr = ctx.Err() }),
	)
	if retErr != nil {
		return rep, retErr
	}
	return rep, nil
}

// AddVoter durably adds nodeID (at optional network address addr) as a voting
// member of the Safekeeper Raft quorum via ConfChangeV2 and waits until the
// configuration change commits and applies.
//
// AddVoter is idempotent: if nodeID is already a voter with the same
// consensus-replicated addr (or addr is empty), AddVoter returns nil without
// proposing a duplicate change. If nodeID is already a voter and addr differs
// from its consensus-replicated address, AddVoter commits a ConfChangeV2
// updating the recorded address on every replica while keeping the existing
// transport route active until commit.
func (l *Loglet) AddVoter(ctx context.Context, nodeID uint64, addr string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if nodeID == 0 {
		return fmt.Errorf("%w: nodeID must be >= 1", virtuallog.ErrInvalidConfig)
	}
	l.stateMu.RLock()
	if l.sealed || l.sealing {
		l.stateMu.RUnlock()
		return virtuallog.ErrEpochSealed
	}
	if l.closed {
		l.stateMu.RUnlock()
		return virtuallog.ErrClosed
	}
	l.stateMu.RUnlock()
	if l.allNodesEvicted() {
		return ErrNodeEvicted
	}

	// Serialize pending membership changes (one in-flight per Loglet).
	var semErr error
	acquired := false
	dst.Select(dst.Or(l.world),
		dst.OnSend(l.confChangeSem, struct{}{}, func() { acquired = true }),
		dst.OnRecv(l.closedCh, func(_ struct{}, _ bool) { semErr = virtuallog.ErrClosed }),
		dst.OnRecv(l.evictedCh, func(_ struct{}, _ bool) { semErr = ErrNodeEvicted }),
		dst.OnRecv(dst.Done(ctx), func(_ struct{}, _ bool) { semErr = ctx.Err() }),
	)
	if !acquired {
		return semErr
	}
	defer func() { l.confChangeSem.Recv() }()

	rep, err := l.linearizableMembersReply(ctx)
	if err != nil {
		return err
	}
	var (
		isExistingMember bool
		isExistingVoter  bool
	)
	for _, m := range rep.members {
		if m.ID == nodeID {
			isExistingMember = true
			if !m.IsLearner {
				isExistingVoter = true
			}
			break
		}
	}
	consensusAddr := rep.consensusAddrs[nodeID]
	if isExistingVoter && (addr == "" || consensusAddr == addr) {
		if l.peerRouteRetryPending.Load() {
			l.reconcileCommittedRouteForNode(nodeID)
		}
		return nil
	}

	opID := l.allocPropID()

	// Register a provisional peer route before proposing ONLY for genuinely new
	// members so Raft can replicate to them immediately. Existing members
	// (voters or learners) updating their role/address keep their committed
	// route active until the ConfChangeV2 commits and applies. Rollback is
	// strictly serialized with committed route updates under peerRouteMu so a
	// timed-out AddVoter can never remove a concurrently committed route.
	provisionalAdded := false
	if !isExistingMember {
		added, err := l.beginProvisionalPeerRoute(opID, nodeID, addr)
		if err != nil {
			return err
		}
		provisionalAdded = added
	}
	rollbackPeer := true
	defer func() {
		if !provisionalAdded || !rollbackPeer {
			return
		}
		l.rollbackProvisionalPeerRoute(opID, nodeID)
	}()

	ccCtx, err := encodeConfChangeContext(confChangeContext{
		Version:     confChangeContextVersion,
		OpID:        opID,
		NodeID:      nodeID,
		Addr:        addr,
		PartitionID: l.partitionID,
		Epoch:       l.epoch,
		Promote:     isExistingMember && !isExistingVoter,
	})
	if err != nil {
		return err
	}
	cc := &raftpb.ConfChangeV2{
		Transition: raftpb.ConfChangeTransitionAuto.Enum(),
		Changes: []*raftpb.ConfChangeSingle{
			{
				Type:   raftpb.ConfChangeAddNode.Enum(),
				NodeId: proto.Uint64(nodeID),
			},
		},
		Context: ccCtx,
	}

	if err := l.proposeAndWaitConfChange(ctx, opID, cc); err != nil {
		return err
	}
	rollbackPeer = false
	return nil
}

// AddLearner durably adds nodeID (at optional network address addr) as a
// non-voting Raft Learner via ConfChangeAddLearnerNode and waits until the
// configuration change commits and applies. Adding a learner never inflates
// the voting quorum size.
//
// AddLearner is idempotent: if nodeID is already a learner or voter at the
// same consensus-replicated addr (or addr is empty), AddLearner returns nil
// without proposing a duplicate change. If nodeID is already a voter and addr
// differs, AddLearner updates the recorded address via ConfChangeUpdateNode
// without demoting the voter.
func (l *Loglet) AddLearner(ctx context.Context, nodeID uint64, addr string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if nodeID == 0 {
		return fmt.Errorf("%w: nodeID must be >= 1", virtuallog.ErrInvalidConfig)
	}
	l.stateMu.RLock()
	if l.sealed || l.sealing {
		l.stateMu.RUnlock()
		return virtuallog.ErrEpochSealed
	}
	if l.closed {
		l.stateMu.RUnlock()
		return virtuallog.ErrClosed
	}
	l.stateMu.RUnlock()
	if l.allNodesEvicted() {
		return ErrNodeEvicted
	}

	var semErr error
	acquired := false
	dst.Select(dst.Or(l.world),
		dst.OnSend(l.confChangeSem, struct{}{}, func() { acquired = true }),
		dst.OnRecv(l.closedCh, func(_ struct{}, _ bool) { semErr = virtuallog.ErrClosed }),
		dst.OnRecv(l.evictedCh, func(_ struct{}, _ bool) { semErr = ErrNodeEvicted }),
		dst.OnRecv(dst.Done(ctx), func(_ struct{}, _ bool) { semErr = ctx.Err() }),
	)
	if !acquired {
		return semErr
	}
	defer func() { l.confChangeSem.Recv() }()

	rep, err := l.linearizableMembersReply(ctx)
	if err != nil {
		return err
	}
	var (
		isExistingMember bool
		isExistingVoter  bool
	)
	for _, m := range rep.members {
		if m.ID == nodeID {
			isExistingMember = true
			if !m.IsLearner {
				isExistingVoter = true
			}
			break
		}
	}
	consensusAddr := rep.consensusAddrs[nodeID]
	if isExistingMember && (addr == "" || consensusAddr == addr) {
		if l.peerRouteRetryPending.Load() {
			l.reconcileCommittedRouteForNode(nodeID)
		}
		return nil
	}

	opID := l.allocPropID()
	provisionalAdded := false
	if !isExistingMember {
		added, err := l.beginProvisionalPeerRoute(opID, nodeID, addr)
		if err != nil {
			return err
		}
		provisionalAdded = added
	}
	rollbackPeer := true
	defer func() {
		if !provisionalAdded || !rollbackPeer {
			return
		}
		l.rollbackProvisionalPeerRoute(opID, nodeID)
	}()

	ccType := raftpb.ConfChangeAddLearnerNode
	if isExistingVoter {
		// Never demote an existing voter when only refreshing its address.
		ccType = raftpb.ConfChangeUpdateNode
	}

	ccCtx, err := encodeConfChangeContext(confChangeContext{
		Version:     confChangeContextVersion,
		OpID:        opID,
		NodeID:      nodeID,
		Addr:        addr,
		PartitionID: l.partitionID,
		Epoch:       l.epoch,
	})
	if err != nil {
		return err
	}
	cc := &raftpb.ConfChangeV2{
		Transition: raftpb.ConfChangeTransitionAuto.Enum(),
		Changes: []*raftpb.ConfChangeSingle{
			{
				Type:   ccType.Enum(),
				NodeId: proto.Uint64(nodeID),
			},
		},
		Context: ccCtx,
	}

	if err := l.proposeAndWaitConfChange(ctx, opID, cc); err != nil {
		return err
	}
	rollbackPeer = false
	return nil
}

// PromoteLearner upgrades an existing non-voting Raft Learner to a full voting
// member via ConfChangeAddNode after verifying on the Raft leader that the
// learner's replicated Match index is caught up within
// Config.MaxPromoteLagEntries of the leader's CommitIndex.
//
// PromoteLearner fails closed with ErrNotFound if nodeID is not in the group,
// and with ErrLearnerLagging if the learner has not caught up (or is still
// receiving a snapshot). Promoting a node that is already a voter is idempotent
// and returns nil (updating its recorded address if an optional non-empty addr
// differs).
func (l *Loglet) PromoteLearner(ctx context.Context, nodeID uint64, addr ...string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if nodeID == 0 {
		return fmt.Errorf("%w: nodeID must be >= 1", virtuallog.ErrInvalidConfig)
	}
	if len(addr) > 1 {
		return fmt.Errorf("%w: PromoteLearner accepts at most one optional addr", virtuallog.ErrInvalidConfig)
	}
	targetAddr := ""
	if len(addr) == 1 {
		targetAddr = addr[0]
	}

	l.stateMu.RLock()
	if l.sealed || l.sealing {
		l.stateMu.RUnlock()
		return virtuallog.ErrEpochSealed
	}
	if l.closed {
		l.stateMu.RUnlock()
		return virtuallog.ErrClosed
	}
	l.stateMu.RUnlock()
	if l.allNodesEvicted() {
		return ErrNodeEvicted
	}

	var semErr error
	acquired := false
	dst.Select(dst.Or(l.world),
		dst.OnSend(l.confChangeSem, struct{}{}, func() { acquired = true }),
		dst.OnRecv(l.closedCh, func(_ struct{}, _ bool) { semErr = virtuallog.ErrClosed }),
		dst.OnRecv(l.evictedCh, func(_ struct{}, _ bool) { semErr = ErrNodeEvicted }),
		dst.OnRecv(dst.Done(ctx), func(_ struct{}, _ bool) { semErr = ctx.Err() }),
	)
	if !acquired {
		return semErr
	}
	defer func() { l.confChangeSem.Recv() }()

	rep, err := l.linearizableMembersReply(ctx)
	if err != nil {
		return err
	}
	var (
		foundMember bool
		isTargetLnr bool
	)
	for _, m := range rep.members {
		if m.ID == nodeID {
			foundMember = true
			isTargetLnr = m.IsLearner
			break
		}
	}
	if !foundMember {
		return fmt.Errorf("%w: node %d is not a member of group (%s, epoch %d)", ErrNotFound, nodeID, l.partitionID, l.epoch)
	}
	consensusAddr := rep.consensusAddrs[nodeID]
	if !isTargetLnr && (targetAddr == "" || consensusAddr == targetAddr) {
		if l.peerRouteRetryPending.Load() {
			l.reconcileCommittedRouteForNode(nodeID)
		}
		return nil
	}

	opID := l.allocPropID()
	ccCtx, err := encodeConfChangeContext(confChangeContext{
		Version:     confChangeContextVersion,
		OpID:        opID,
		NodeID:      nodeID,
		Addr:        targetAddr,
		PartitionID: l.partitionID,
		Epoch:       l.epoch,
		Promote:     true,
	})
	if err != nil {
		return err
	}
	cc := &raftpb.ConfChangeV2{
		Transition: raftpb.ConfChangeTransitionAuto.Enum(),
		Changes: []*raftpb.ConfChangeSingle{
			{
				Type:   raftpb.ConfChangeAddNode.Enum(),
				NodeId: proto.Uint64(nodeID),
			},
		},
		Context: ccCtx,
	}

	return l.proposeAndWaitConfChange(ctx, opID, cc)
}

func (l *Loglet) effectiveMaxPromoteLagEntries() uint64 {
	if l.maxPromoteLagEntries < 0 {
		return 0
	}
	if l.maxPromoteLagEntries == 0 {
		return DefaultMaxPromoteLagEntries
	}
	return uint64(l.maxPromoteLagEntries)
}

func (l *Loglet) checkPromoteLearnerReady(g *skGroup, cc *raftpb.ConfChangeV2) error {
	if cc == nil {
		return nil
	}
	meta, ok := decodeConfChangeContext(cc.GetContext())
	if !ok || !meta.Promote {
		return nil
	}
	nodeID := meta.NodeID
	if nodeID == 0 {
		for _, ch := range cc.GetChanges() {
			if ch.GetNodeId() != 0 {
				nodeID = ch.GetNodeId()
				break
			}
		}
	}
	if nodeID == 0 {
		return nil
	}
	if !isMemberInConfState(g.confState, nodeID) {
		return fmt.Errorf("%w: node %d is not a member of group (%s, epoch %d)", ErrNotFound, nodeID, l.partitionID, l.epoch)
	}
	if isVoter(g.confState, nodeID) {
		return nil
	}

	st := g.rn.Status()
	commitIdx := g.commitIndex
	if sc := st.GetCommit(); sc > commitIdx {
		commitIdx = sc
	}
	pr, hasPr := st.Progress[nodeID]
	if !hasPr {
		return fmt.Errorf("%w: learner %d has no replication progress yet (commit=%d)", ErrLearnerLagging, nodeID, commitIdx)
	}
	if pr.State == tracker.StateSnapshot {
		return fmt.Errorf("%w: learner %d is installing snapshot (match=%d, commit=%d)", ErrLearnerLagging, nodeID, pr.Match, commitIdx)
	}
	if commitIdx > 0 && pr.Match == 0 {
		return fmt.Errorf("%w: learner %d match=0 behind commit=%d", ErrLearnerLagging, nodeID, commitIdx)
	}
	maxLag := l.effectiveMaxPromoteLagEntries()
	if commitIdx > maxLag && pr.Match < commitIdx-maxLag {
		return fmt.Errorf("%w: learner %d match=%d lags commit=%d by %d > max %d", ErrLearnerLagging, nodeID, pr.Match, commitIdx, commitIdx-pr.Match, maxLag)
	}
	return nil
}

// RemoveNode durably removes nodeID (voter or non-voting learner) from the
// Safekeeper Raft group via ConfChangeV2 and waits until the configuration
// change commits and applies.
//
// RemoveNode rejects removing the last remaining voting member (!IsLearner)
// with an error matching both virtuallog.ErrInvalidConfig and ErrLastVoter.
// Removing a nodeID that is not currently in the group is idempotent and
// returns nil.
func (l *Loglet) RemoveNode(ctx context.Context, nodeID uint64) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if nodeID == 0 {
		return fmt.Errorf("%w: nodeID must be >= 1", virtuallog.ErrInvalidConfig)
	}
	l.stateMu.RLock()
	if l.sealed || l.sealing {
		l.stateMu.RUnlock()
		return virtuallog.ErrEpochSealed
	}
	if l.closed {
		l.stateMu.RUnlock()
		return virtuallog.ErrClosed
	}
	l.stateMu.RUnlock()
	if l.allNodesEvicted() {
		return ErrNodeEvicted
	}

	// Serialize pending membership changes (one in-flight per Loglet).
	var semErr error
	acquired := false
	dst.Select(dst.Or(l.world),
		dst.OnSend(l.confChangeSem, struct{}{}, func() { acquired = true }),
		dst.OnRecv(l.closedCh, func(_ struct{}, _ bool) { semErr = virtuallog.ErrClosed }),
		dst.OnRecv(l.evictedCh, func(_ struct{}, _ bool) { semErr = ErrNodeEvicted }),
		dst.OnRecv(dst.Done(ctx), func(_ struct{}, _ bool) { semErr = ctx.Err() }),
	)
	if !acquired {
		return semErr
	}
	defer func() { l.confChangeSem.Recv() }()

	members, err := l.Members(ctx)
	if err != nil {
		return err
	}
	found := false
	voterCount := 0
	isTargetVoter := false
	for _, m := range members {
		if !m.IsLearner {
			voterCount++
		}
		if m.ID == nodeID {
			found = true
			isTargetVoter = !m.IsLearner
		}
	}
	if !found {
		return nil
	}
	if isTargetVoter && voterCount <= 1 {
		return fmt.Errorf("%w: %w", virtuallog.ErrInvalidConfig, ErrLastVoter)
	}

	opID := l.allocPropID()
	ccCtx, err := encodeConfChangeContext(confChangeContext{
		Version:     confChangeContextVersion,
		OpID:        opID,
		NodeID:      nodeID,
		PartitionID: l.partitionID,
		Epoch:       l.epoch,
	})
	if err != nil {
		return err
	}
	cc := &raftpb.ConfChangeV2{
		Transition: raftpb.ConfChangeTransitionAuto.Enum(),
		Changes: []*raftpb.ConfChangeSingle{
			{
				Type:   raftpb.ConfChangeRemoveNode.Enum(),
				NodeId: proto.Uint64(nodeID),
			},
		},
		Context: ccCtx,
	}

	return l.proposeAndWaitConfChange(ctx, opID, cc)
}

func (l *Loglet) proposeAndWaitConfChange(ctx context.Context, opID uint64, cc *raftpb.ConfChangeV2) error {
	waiter := l.registerConfWaiter(opID)
	defer l.deleteConfWaiter(opID)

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
		if err, ok, received := waiter.ch.TryRecv(); received && ok {
			return err
		}

		l.stateMu.RLock()
		if l.sealed || l.sealing {
			l.stateMu.RUnlock()
			if err, ok, received := waiter.ch.TryRecv(); received && ok {
				return err
			}
			return virtuallog.ErrEpochSealed
		}
		if l.closed {
			l.stateMu.RUnlock()
			if err, ok, received := waiter.ch.TryRecv(); received && ok {
				return err
			}
			return virtuallog.ErrClosed
		}
		l.stateMu.RUnlock()

		if l.allNodesEvicted() {
			if err, ok, received := waiter.ch.TryRecv(); received && ok {
				return err
			}
			return ErrNodeEvicted
		}

		node := l.pickProposalNode()
		if node != nil {
			ccClone, _ := proto.Clone(cc).(*raftpb.ConfChangeV2)
			if err := l.submitConfChangeToNode(ctx, node, ccClone); err != nil {
				if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
					if werr, ok, received := waiter.ch.TryRecv(); received && ok {
						return werr
					}
					return err
				}
				if errors.Is(err, ErrLastVoter) || errors.Is(err, ErrTransferSnapshotTooLarge) || errors.Is(err, ErrLearnerLagging) || errors.Is(err, ErrNotFound) || errors.Is(err, virtuallog.ErrInvalidConfig) || errors.Is(err, virtuallog.ErrEpochSealed) {
					return err
				}
				if errors.Is(err, ErrNodeEvicted) && l.allNodesEvicted() {
					if werr, ok, received := waiter.ch.TryRecv(); received && ok {
						return werr
					}
					return ErrNodeEvicted
				}
			}
		}

		if simWorld {
			simRetryTimer.Reset(retryInterval)
			var (
				gotErr bool
				resErr error
			)
			dst.Select(w,
				dst.OnRecv(waiter.ch, func(v error, _ bool) {
					gotErr = true
					resErr = v
				}),
				dst.OnRecv(l.closedCh, func(_ struct{}, _ bool) {
					gotErr = true
					if err, ok, received := waiter.ch.TryRecv(); received && ok {
						resErr = err
					} else {
						resErr = virtuallog.ErrClosed
					}
				}),
				dst.OnRecv(l.evictedCh, func(_ struct{}, _ bool) {
					gotErr = true
					if err, ok, received := waiter.ch.TryRecv(); received && ok {
						resErr = err
					} else {
						resErr = ErrNodeEvicted
					}
				}),
				dst.OnRecv(dst.Done(ctx), func(_ struct{}, _ bool) {
					gotErr = true
					if err, ok, received := waiter.ch.TryRecv(); received && ok {
						resErr = err
					} else {
						resErr = ctx.Err()
					}
				}),
				dst.OnRecv(simRetryTimer.C, func(_ time.Time, _ bool) {
					l.WakeAll()
				}),
			)
			if gotErr {
				return resErr
			}
			continue
		}

		retryTimer.Reset(retryInterval)
		select {
		case err := <-waiter.ch.Raw():
			return err
		case <-l.closedCh.Raw():
			if err, ok, received := waiter.ch.TryRecv(); received && ok {
				return err
			}
			return virtuallog.ErrClosed
		case <-l.evictedCh.Raw():
			if err, ok, received := waiter.ch.TryRecv(); received && ok {
				return err
			}
			return ErrNodeEvicted
		case <-ctx.Done():
			if err, ok, received := waiter.ch.TryRecv(); received && ok {
				return err
			}
			return ctx.Err()
		case <-retryTimer.C:
			l.WakeAll()
		}
	}
}

func (l *Loglet) submitConfChangeToNode(ctx context.Context, node *skNodeBinding, cc *raftpb.ConfChangeV2) error {
	w := dst.Or(l.world)
	errCh := dst.MakeChan[error](w, 1)
	if err := node.enqueueContext(ctx, skCmd{
		kind:       skCmdProposeConfChange,
		groupKey:   l.groupKey,
		confChange: cc,
		propErrCh:  errCh,
	}); err != nil {
		return err
	}
	var (
		gotErr error
		closed bool
		ctxErr error
	)
	dst.Select3(w,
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

func isPromoteConfChange(cc *raftpb.ConfChangeV2) bool {
	if cc == nil {
		return false
	}
	meta, ok := decodeConfChangeContext(cc.GetContext())
	return ok && meta.Promote
}

func targetNodeIDForConfChange(cc *raftpb.ConfChangeV2, meta confChangeContext, hasMeta bool) uint64 {
	if hasMeta && meta.NodeID != 0 {
		return meta.NodeID
	}
	if cc == nil {
		return 0
	}
	for _, ch := range cc.GetChanges() {
		if ch.GetNodeId() != 0 {
			return ch.GetNodeId()
		}
	}
	return 0
}

func (l *Loglet) applyConfChangeEntry(g *skGroup, idx uint64, cc *raftpb.ConfChangeV2, notify bool, summary *applySummary) {
	if cc == nil {
		return
	}
	meta, hasMeta := decodeConfChangeContext(cc.GetContext())
	if hasMeta {
		if meta.PartitionID != l.partitionID || meta.Epoch != l.epoch {
			if cs := g.rn.ApplyConfChange(noopConfChangeV2()); cs != nil {
				g.confState = cs
			}
			if notify && meta.OpID != 0 {
				summary.confNotifications = append(summary.confNotifications, confNotification{
					opID: meta.OpID,
					err:  virtuallog.ErrFenced,
				})
			}
			return
		}
		if g.sealed && idx > g.sealBarrierIndex {
			if cs := g.rn.ApplyConfChange(noopConfChangeV2()); cs != nil {
				g.confState = cs
			}
			if notify && meta.OpID != 0 {
				summary.confNotifications = append(summary.confNotifications, confNotification{
					opID: meta.OpID,
					err:  virtuallog.ErrEpochSealed,
				})
			}
			return
		}
		if meta.OpID != 0 {
			if _, dup := g.seenConfOps[meta.OpID]; dup {
				if cs := g.rn.ApplyConfChange(noopConfChangeV2()); cs != nil {
					g.confState = cs
				}
				if notify {
					summary.confNotifications = append(summary.confNotifications, confNotification{
						opID: meta.OpID,
						err:  nil,
					})
				}
				return
			}
		}
	}

	// Guard 1: Prevent a delayed/retried AddLearner from demoting an existing
	// voter back into a non-voting learner. Rewrite to noopConfChangeV2(),
	// apply only any non-empty meta.Addr update, and record seenConfOps.
	learnerTargetsExistingVoter := false
	for _, ch := range cc.GetChanges() {
		if ch.GetType() == raftpb.ConfChangeAddLearnerNode && ch.GetNodeId() != 0 && isVoter(g.confState, ch.GetNodeId()) {
			learnerTargetsExistingVoter = true
			break
		}
	}
	if learnerTargetsExistingVoter {
		if cs := g.rn.ApplyConfChange(noopConfChangeV2()); cs != nil {
			g.confState = cs
		}
		if hasMeta && meta.OpID != 0 {
			recordSeenConfOpDeterministic(g.seenConfOps, meta.OpID, idx)
		}
		for _, ch := range cc.GetChanges() {
			nid := ch.GetNodeId()
			if nid == 0 {
				continue
			}
			addr := ""
			if hasMeta && (meta.NodeID == 0 || meta.NodeID == nid) {
				addr = meta.Addr
			}
			if addr != "" {
				g.memberAddrs[nid] = addr
				summary.confChanged = true
				if nid != g.nodeID && notify {
					summary.peerUpdates = append(summary.peerUpdates, peerUpdate{
						nodeID: nid,
						addr:   addr,
						remove: false,
					})
				}
			}
		}
		if notify && hasMeta && meta.OpID != 0 {
			summary.confNotifications = append(summary.confNotifications, confNotification{
				opID: meta.OpID,
				err:  nil,
			})
		}
		return
	}

	// Guard 2: Prevent a delayed/raced PromoteLearner from resurrecting a
	// member that was already removed before apply time.
	if hasMeta && meta.Promote {
		targetID := targetNodeIDForConfChange(cc, meta, hasMeta)
		if targetID != 0 && !isMemberInConfState(g.confState, targetID) {
			if cs := g.rn.ApplyConfChange(noopConfChangeV2()); cs != nil {
				g.confState = cs
			}
			if notify && meta.OpID != 0 {
				summary.confNotifications = append(summary.confNotifications, confNotification{
					opID: meta.OpID,
					err:  fmt.Errorf("%w: node %d is not a member of group (%s, epoch %d)", ErrNotFound, targetID, l.partitionID, l.epoch),
				})
			}
			return
		}
	}

	if wouldRemoveAllVoters(g.confState, cc) {
		if cs := g.rn.ApplyConfChange(noopConfChangeV2()); cs != nil {
			g.confState = cs
		}
		if notify && hasMeta && meta.OpID != 0 {
			summary.confNotifications = append(summary.confNotifications, confNotification{
				opID: meta.OpID,
				err:  fmt.Errorf("%w: %w", virtuallog.ErrInvalidConfig, ErrLastVoter),
			})
		}
		return
	}

	addedNew := addsNewMember(g.confState, cc)
	if cs := g.rn.ApplyConfChange(cc); cs != nil {
		g.confState = cs
	}
	if addedNew {
		if idx > g.lastMemberAddIndex {
			g.lastMemberAddIndex = idx
		}
		if hasMeta && meta.TransferFloor > 0 {
			tf := meta.TransferFloor
			if tf > idx {
				tf = idx
			}
			if tf > g.lastMemberAddTransferFloor {
				g.lastMemberAddTransferFloor = tf
			}
		}
	}
	if hasMeta && meta.OpID != 0 {
		recordSeenConfOpDeterministic(g.seenConfOps, meta.OpID, idx)
	}

	for _, ch := range cc.GetChanges() {
		nid := ch.GetNodeId()
		if nid == 0 {
			continue
		}
		summary.confChanged = true
		switch ch.GetType() {
		case raftpb.ConfChangeAddNode, raftpb.ConfChangeAddLearnerNode, raftpb.ConfChangeUpdateNode:
			addr := ""
			if hasMeta && (meta.NodeID == 0 || meta.NodeID == nid) {
				addr = meta.Addr
			}
			if addr != "" {
				g.memberAddrs[nid] = addr
			}
			if nid == g.nodeID {
				g.evicted = false
			} else if notify {
				effectiveAddr := addr
				if effectiveAddr == "" {
					effectiveAddr = g.memberAddrs[nid]
				}
				if effectiveAddr != "" || (hasMeta && meta.OpID != 0) {
					summary.peerUpdates = append(summary.peerUpdates, peerUpdate{
						nodeID: nid,
						addr:   effectiveAddr,
						remove: false,
					})
				}
			}
		case raftpb.ConfChangeRemoveNode:
			delete(g.memberAddrs, nid)
			if nid == g.nodeID && !isMemberInConfState(g.confState, g.nodeID) {
				g.evicted = true
			} else if notify {
				summary.peerUpdates = append(summary.peerUpdates, peerUpdate{
					nodeID: nid,
					remove: true,
				})
			}
		}
	}

	if notify && hasMeta && meta.OpID != 0 {
		summary.confNotifications = append(summary.confNotifications, confNotification{
			opID: meta.OpID,
			err:  nil,
		})
	}
}

func applyConfChangeToSnapshotState(
	cc *raftpb.ConfChangeV2,
	partitionID string,
	epoch uint64,
	sealed bool,
	sealBarrierIndex uint64,
	idx uint64,
	voters map[uint64]struct{},
	learners map[uint64]struct{},
	memberAddrs map[uint64]string,
	seenConfOps map[uint64]uint64,
) (bool, uint64) {
	if cc == nil {
		return false, 0
	}
	meta, hasMeta := decodeConfChangeContext(cc.GetContext())
	if hasMeta {
		if meta.PartitionID != partitionID || meta.Epoch != epoch {
			return false, 0
		}
		if sealed && idx > sealBarrierIndex {
			return false, 0
		}
		if meta.OpID != 0 {
			if _, dup := seenConfOps[meta.OpID]; dup {
				return false, 0
			}
		}
	}

	// Mirror applyConfChangeEntry Guard 1: a delayed AddLearner targeting an
	// existing voter never demotes it; record seenConfOps and apply addr only.
	learnerTargetsExistingVoter := false
	for _, ch := range cc.GetChanges() {
		if ch.GetType() == raftpb.ConfChangeAddLearnerNode && ch.GetNodeId() != 0 {
			if _, inVoters := voters[ch.GetNodeId()]; inVoters {
				learnerTargetsExistingVoter = true
				break
			}
		}
	}
	if learnerTargetsExistingVoter {
		if hasMeta && meta.OpID != 0 {
			recordSeenConfOpDeterministic(seenConfOps, meta.OpID, idx)
		}
		for _, ch := range cc.GetChanges() {
			nid := ch.GetNodeId()
			if nid == 0 {
				continue
			}
			if hasMeta && (meta.NodeID == 0 || meta.NodeID == nid) && meta.Addr != "" {
				memberAddrs[nid] = meta.Addr
			}
		}
		return false, 0
	}

	// Mirror applyConfChangeEntry Guard 2: a delayed PromoteLearner never
	// resurrects a node absent from both voters and learners.
	if hasMeta && meta.Promote {
		targetID := targetNodeIDForConfChange(cc, meta, hasMeta)
		if targetID != 0 {
			_, inVoters := voters[targetID]
			_, inLearners := learners[targetID]
			if !inVoters && !inLearners {
				return false, 0
			}
		}
	}

	// Simulate voter check so we mirror applyConfChangeEntry's last-voter guard.
	nextVoters := make(map[uint64]struct{}, len(voters))
	for id := range voters {
		nextVoters[id] = struct{}{}
	}
	hadRemoval := false
	for _, ch := range cc.GetChanges() {
		nid := ch.GetNodeId()
		if nid == 0 {
			continue
		}
		switch ch.GetType() {
		case raftpb.ConfChangeAddNode:
			nextVoters[nid] = struct{}{}
		case raftpb.ConfChangeRemoveNode, raftpb.ConfChangeAddLearnerNode:
			delete(nextVoters, nid)
			hadRemoval = true
		}
	}
	if hadRemoval && len(nextVoters) == 0 {
		return false, 0
	}

	if hasMeta && meta.OpID != 0 {
		recordSeenConfOpDeterministic(seenConfOps, meta.OpID, idx)
	}
	addedNew := false
	for _, ch := range cc.GetChanges() {
		nid := ch.GetNodeId()
		if nid == 0 {
			continue
		}
		switch ch.GetType() {
		case raftpb.ConfChangeAddNode:
			_, inVoters := voters[nid]
			_, inLearners := learners[nid]
			if !inVoters && !inLearners {
				addedNew = true
			}
			voters[nid] = struct{}{}
			delete(learners, nid)
			if hasMeta && (meta.NodeID == 0 || meta.NodeID == nid) && meta.Addr != "" {
				memberAddrs[nid] = meta.Addr
			}
		case raftpb.ConfChangeAddLearnerNode:
			_, inVoters := voters[nid]
			_, inLearners := learners[nid]
			if !inVoters && !inLearners {
				addedNew = true
			}
			learners[nid] = struct{}{}
			delete(voters, nid)
			if hasMeta && (meta.NodeID == 0 || meta.NodeID == nid) && meta.Addr != "" {
				memberAddrs[nid] = meta.Addr
			}
		case raftpb.ConfChangeUpdateNode:
			if hasMeta && (meta.NodeID == 0 || meta.NodeID == nid) && meta.Addr != "" {
				memberAddrs[nid] = meta.Addr
			}
		case raftpb.ConfChangeRemoveNode:
			delete(voters, nid)
			delete(learners, nid)
			delete(memberAddrs, nid)
		}
	}
	var tf uint64
	if addedNew && hasMeta && meta.TransferFloor > 0 {
		tf = meta.TransferFloor
		if tf > idx {
			tf = idx
		}
	}
	return addedNew, tf
}

func confStateFromSets(voters, learners map[uint64]struct{}) *raftpb.ConfState {
	cs := &raftpb.ConfState{}
	if len(voters) > 0 {
		v := make([]uint64, 0, len(voters))
		for id := range voters {
			v = append(v, id)
		}
		slices.Sort(v)
		cs.Voters = v
	}
	if len(learners) > 0 {
		lr := make([]uint64, 0, len(learners))
		for id := range learners {
			lr = append(lr, id)
		}
		slices.Sort(lr)
		cs.Learners = lr
	}
	return cs
}

package safekeeper

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sync"
	"time"

	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"github.com/tree-db/treedb-cluster/virtuallog"
)

var (
	// ErrLastVoter indicates a RemoveNode request attempted to remove the last
	// remaining voting member from the Safekeeper Raft quorum.
	ErrLastVoter = errors.New("safekeeper: cannot remove last remaining voter")

	// ErrNodeEvicted indicates that the local Safekeeper node(s) have been
	// removed from the Raft quorum via a committed membership change.
	ErrNodeEvicted = errors.New("safekeeper: local node evicted from quorum")
)

// Member describes a Raft voting member of a Safekeeper quorum.
type Member struct {
	ID   uint64 `json:"id"`
	Addr string `json:"addr,omitempty"`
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
	maxCompactedSeenConfOps  int    = 4096
)

type confChangeContext struct {
	Version     uint32 `json:"v"`
	OpID        uint64 `json:"op_id,omitempty"`
	NodeID      uint64 `json:"node_id"`
	Addr        string `json:"addr,omitempty"`
	PartitionID string `json:"partition_id"`
	Epoch       uint64 `json:"epoch"`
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
	once sync.Once
	ch   chan error
}

func (w *confWaiter) resolve(err error) {
	w.once.Do(func() {
		w.ch <- err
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
	members []Member
	err     error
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

func confOpSet(ids []uint64) map[uint64]struct{} {
	out := make(map[uint64]struct{}, len(ids))
	for _, id := range ids {
		if id != 0 {
			out[id] = struct{}{}
		}
	}
	return out
}

func cloneConfOpSet(src map[uint64]struct{}) map[uint64]struct{} {
	out := make(map[uint64]struct{}, len(src))
	for id := range src {
		out[id] = struct{}{}
	}
	return out
}

func sortedConfOps(ops map[uint64]struct{}) []uint64 {
	if len(ops) == 0 {
		return nil
	}
	out := make([]uint64, 0, len(ops))
	for id := range ops {
		if id != 0 {
			out = append(out, id)
		}
	}
	slices.Sort(out)
	if len(out) > maxCompactedSeenConfOps {
		out = out[len(out)-maxCompactedSeenConfOps:]
	}
	return out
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

func membersFromConfState(cs *raftpb.ConfState, addrs map[uint64]string) []Member {
	if cs == nil {
		return nil
	}
	seen := make(map[uint64]struct{}, len(cs.GetVoters())+len(cs.GetVotersOutgoing()))
	ids := make([]uint64, 0, len(cs.GetVoters())+len(cs.GetVotersOutgoing()))
	for _, id := range cs.GetVoters() {
		if id == 0 {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	for _, id := range cs.GetVotersOutgoing() {
		if id == 0 {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	slices.Sort(ids)
	out := make([]Member, len(ids))
	for i, id := range ids {
		out[i] = Member{
			ID:   id,
			Addr: addrs[id],
		}
	}
	return out
}

func (l *Loglet) peerUpdaterForNode(nodeID uint64, nodeTransport Transport) PeerUpdater {
	if l.peerUpdater != nil {
		return l.peerUpdater
	}
	if pu, ok := nodeTransport.(PeerUpdater); ok && pu != nil {
		return pu
	}
	var base Transport
	if l.cfgTransport != nil {
		base = l.cfgTransport
	} else if eng := l.engines[nodeID]; eng != nil && eng.transport != nil {
		base = eng.transport
	} else {
		base = l.transport
	}
	if pu, ok := base.(PeerUpdater); ok && pu != nil {
		return pu
	}
	if len(l.engines) > 0 {
		if vspu, ok := base.(voidScopedPeerUpdater); ok && vspu != nil {
			return voidScopedPeerUpdaterAdapter{u: vspu, groupKey: l.groupKey}
		}
	}
	if vpu, ok := nodeTransport.(voidPeerUpdater); ok && vpu != nil {
		return voidPeerUpdaterAdapter{u: vpu}
	}
	if vpu, ok := base.(voidPeerUpdater); ok && vpu != nil {
		return voidPeerUpdaterAdapter{u: vpu}
	}
	return nil
}

func (l *Loglet) allPeerUpdaters() []PeerUpdater {
	if l.peerUpdater != nil {
		return []PeerUpdater{l.peerUpdater}
	}
	l.nodesMu.RLock()
	nodes := make([]*skNodeBinding, 0, len(l.nodes))
	for _, n := range l.nodes {
		if n != nil && !n.evicted.Load() {
			nodes = append(nodes, n)
		}
	}
	l.nodesMu.RUnlock()

	var out []PeerUpdater
	seen := make(map[any]struct{}, len(nodes))
	for _, n := range nodes {
		pu := l.peerUpdaterForNode(n.id, n.transport)
		if pu == nil {
			continue
		}
		if rt := reflect.TypeOf(pu); rt != nil && rt.Comparable() {
			if _, dup := seen[pu]; dup {
				continue
			}
			seen[pu] = struct{}{}
		}
		out = append(out, pu)
	}
	return out
}

func (l *Loglet) preProposeAddPeer(nodeID uint64, addr string) error {
	if l.localNodeID != 0 && nodeID == l.localNodeID {
		return nil
	}
	updaters := l.allPeerUpdaters()
	var added []PeerUpdater
	for _, pu := range updaters {
		if err := pu.AddPeer(nodeID, addr); err != nil {
			for _, prev := range added {
				_ = prev.RemovePeer(nodeID)
			}
			return fmt.Errorf("safekeeper: pre-propose AddPeer(%d, %q): %w", nodeID, addr, err)
		}
		added = append(added, pu)
	}
	return nil
}

func (l *Loglet) notifyAllPeerUpdatersAdd(nodeID uint64, addr string) {
	if l.localNodeID != 0 && nodeID == l.localNodeID {
		return
	}
	for _, pu := range l.allPeerUpdaters() {
		_ = pu.AddPeer(nodeID, addr)
	}
}

func (l *Loglet) notifyAllPeerUpdatersRemove(nodeID uint64) {
	if l.localNodeID != 0 && nodeID == l.localNodeID {
		return
	}
	for _, pu := range l.allPeerUpdaters() {
		_ = pu.RemovePeer(nodeID)
	}
}

func (l *Loglet) registerConfWaiter(opID uint64) *confWaiter {
	w := &confWaiter{
		ch: make(chan error, 1),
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

func (l *Loglet) resolveSnapshotConfWaiters(seenOps []uint64) {
	if len(seenOps) == 0 {
		return
	}
	l.confWaitersMu.Lock()
	if len(l.confWaiters) == 0 {
		l.confWaitersMu.Unlock()
		return
	}
	var resolved []uint64
	for _, opID := range seenOps {
		if _, ok := l.confWaiters[opID]; ok {
			resolved = append(resolved, opID)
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
			close(l.evictedCh)
		})
		l.waitersMu.Lock()
		for id, w := range l.waiters {
			w.resolve(propOutcome{err: ErrNodeEvicted})
			delete(l.waiters, id)
		}
		l.waitersMu.Unlock()

		l.confWaitersMu.Lock()
		for id, w := range l.confWaiters {
			w.resolve(ErrNodeEvicted)
			delete(l.confWaiters, id)
		}
		l.confWaitersMu.Unlock()
		return
	}
	l.WakeAll()
}

// Members performs a linearizable Raft ReadIndex check and returns the current
// committed voting members (sorted by ID) together with their recorded network
// addresses.
func (l *Loglet) Members(ctx context.Context) ([]Member, error) {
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
	if l.allNodesEvicted() {
		return nil, ErrNodeEvicted
	}

	node, err := l.linearizableReadNode(ctx, sealed)
	if err != nil {
		return nil, err
	}

	replyCh := make(chan membersReply, 1)
	if err := node.enqueueContext(ctx, skCmd{
		kind:      skCmdMembers,
		groupKey:  l.groupKey,
		membersCh: replyCh,
	}); err != nil {
		return nil, err
	}
	select {
	case rep := <-replyCh:
		return rep.members, rep.err
	case <-node.doneCh:
		return nil, virtuallog.ErrClosed
	case <-l.evictedCh:
		return nil, ErrNodeEvicted
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (l *Loglet) membersLocalBestEffort(ctx context.Context) ([]Member, error) {
	node := l.pickProposalNode()
	if node == nil {
		if l.allNodesEvicted() {
			return nil, ErrNodeEvicted
		}
		return nil, virtuallog.ErrClosed
	}
	replyCh := make(chan membersReply, 1)
	if err := node.enqueueContext(ctx, skCmd{
		kind:      skCmdMembers,
		groupKey:  l.groupKey,
		membersCh: replyCh,
	}); err != nil {
		return nil, err
	}
	select {
	case rep := <-replyCh:
		return rep.members, rep.err
	case <-node.doneCh:
		return nil, virtuallog.ErrClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// AddVoter durably adds nodeID (at optional network address addr) as a voting
// member of the Safekeeper Raft quorum via ConfChangeV2 and waits until the
// configuration change commits and applies.
//
// AddVoter is idempotent: if nodeID is already a voter with the same addr (or
// addr is empty), AddVoter returns nil without proposing a duplicate change.
// If nodeID is already a voter with a different non-empty addr, AddVoter
// commits a ConfChangeV2 updating the recorded address on every replica.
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
	select {
	case l.confChangeSem <- struct{}{}:
		defer func() { <-l.confChangeSem }()
	case <-l.closedCh:
		return virtuallog.ErrClosed
	case <-l.evictedCh:
		return ErrNodeEvicted
	case <-ctx.Done():
		return ctx.Err()
	}

	members, err := l.Members(ctx)
	if err != nil {
		return err
	}
	var hadOldMember bool
	var oldAddr string
	for _, m := range members {
		if m.ID == nodeID {
			hadOldMember = true
			oldAddr = m.Addr
			break
		}
	}
	if hadOldMember && (addr == "" || oldAddr == addr) {
		targetAddr := oldAddr
		if addr != "" {
			targetAddr = addr
		}
		if targetAddr != "" {
			_ = l.preProposeAddPeer(nodeID, targetAddr)
		}
		return nil
	}

	// Register the peer route before proposing so Raft can replicate to the new
	// voter immediately; roll back if the conf change does not commit.
	preAdded := false
	if err := l.preProposeAddPeer(nodeID, addr); err != nil {
		return err
	}
	preAdded = true
	rollbackPeer := true
	defer func() {
		if !preAdded || !rollbackPeer {
			return
		}
		checkCtx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		if cur, err := l.membersLocalBestEffort(checkCtx); err == nil {
			for _, m := range cur {
				if m.ID == nodeID && (addr == "" || m.Addr == addr) {
					return
				}
			}
		}
		if !hadOldMember {
			l.notifyAllPeerUpdatersRemove(nodeID)
		} else if oldAddr != addr {
			l.notifyAllPeerUpdatersAdd(nodeID, oldAddr)
		}
	}()

	opID := l.allocPropID()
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

// RemoveNode durably removes nodeID from the Safekeeper Raft quorum via
// ConfChangeV2 and waits until the configuration change commits and applies.
//
// RemoveNode rejects removing the last remaining voting member with an error
// matching both virtuallog.ErrInvalidConfig and ErrLastVoter. Removing a nodeID
// that is not currently in Voters is idempotent and returns nil.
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
	select {
	case l.confChangeSem <- struct{}{}:
		defer func() { <-l.confChangeSem }()
	case <-l.closedCh:
		return virtuallog.ErrClosed
	case <-l.evictedCh:
		return ErrNodeEvicted
	case <-ctx.Done():
		return ctx.Err()
	}

	members, err := l.Members(ctx)
	if err != nil {
		return err
	}
	found := false
	for _, m := range members {
		if m.ID == nodeID {
			found = true
			break
		}
	}
	if !found {
		l.notifyAllPeerUpdatersRemove(nodeID)
		return nil
	}
	if len(members) <= 1 {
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
	retryTimer := time.NewTimer(retryInterval)
	defer retryTimer.Stop()

	for {
		select {
		case err := <-waiter.ch:
			return err
		default:
		}

		l.stateMu.RLock()
		if l.sealed || l.sealing {
			l.stateMu.RUnlock()
			select {
			case err := <-waiter.ch:
				return err
			default:
			}
			return virtuallog.ErrEpochSealed
		}
		if l.closed {
			l.stateMu.RUnlock()
			select {
			case err := <-waiter.ch:
				return err
			default:
			}
			return virtuallog.ErrClosed
		}
		l.stateMu.RUnlock()

		if l.allNodesEvicted() {
			select {
			case err := <-waiter.ch:
				return err
			default:
			}
			return ErrNodeEvicted
		}

		node := l.pickProposalNode()
		if node != nil {
			ccClone, _ := proto.Clone(cc).(*raftpb.ConfChangeV2)
			if err := l.submitConfChangeToNode(ctx, node, ccClone); err != nil {
				if errors.Is(err, ErrLastVoter) || errors.Is(err, virtuallog.ErrInvalidConfig) || errors.Is(err, virtuallog.ErrEpochSealed) {
					return err
				}
				if errors.Is(err, ErrNodeEvicted) && l.allNodesEvicted() {
					select {
					case werr := <-waiter.ch:
						return werr
					default:
					}
					return ErrNodeEvicted
				}
			}
		}

		retryTimer.Reset(retryInterval)
		select {
		case err := <-waiter.ch:
			return err
		case <-l.closedCh:
			select {
			case err := <-waiter.ch:
				return err
			default:
			}
			return virtuallog.ErrClosed
		case <-l.evictedCh:
			select {
			case err := <-waiter.ch:
				return err
			default:
			}
			return ErrNodeEvicted
		case <-ctx.Done():
			return ctx.Err()
		case <-retryTimer.C:
			l.WakeAll()
		}
	}
}

func (l *Loglet) submitConfChangeToNode(ctx context.Context, node *skNodeBinding, cc *raftpb.ConfChangeV2) error {
	errCh := make(chan error, 1)
	if !node.enqueue(skCmd{
		kind:       skCmdProposeConfChange,
		groupKey:   l.groupKey,
		confChange: cc,
		propErrCh:  errCh,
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

	if cs := g.rn.ApplyConfChange(cc); cs != nil {
		g.confState = cs
	}
	if hasMeta && meta.OpID != 0 {
		g.seenConfOps[meta.OpID] = struct{}{}
	}

	for _, ch := range cc.GetChanges() {
		nid := ch.GetNodeId()
		if nid == 0 {
			continue
		}
		switch ch.GetType() {
		case raftpb.ConfChangeAddNode, raftpb.ConfChangeAddLearnerNode, raftpb.ConfChangeUpdateNode:
			if ch.GetType() == raftpb.ConfChangeAddNode || ch.GetType() == raftpb.ConfChangeAddLearnerNode {
				if nid != g.nodeID {
					summary.addedMember = true
				}
			}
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
	seenConfOps map[uint64]struct{},
) {
	if cc == nil {
		return
	}
	meta, hasMeta := decodeConfChangeContext(cc.GetContext())
	if hasMeta {
		if meta.PartitionID != partitionID || meta.Epoch != epoch {
			return
		}
		if sealed && idx > sealBarrierIndex {
			return
		}
		if meta.OpID != 0 {
			if _, dup := seenConfOps[meta.OpID]; dup {
				return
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
		return
	}

	if hasMeta && meta.OpID != 0 {
		seenConfOps[meta.OpID] = struct{}{}
	}
	for _, ch := range cc.GetChanges() {
		nid := ch.GetNodeId()
		if nid == 0 {
			continue
		}
		switch ch.GetType() {
		case raftpb.ConfChangeAddNode:
			voters[nid] = struct{}{}
			delete(learners, nid)
			if hasMeta && (meta.NodeID == 0 || meta.NodeID == nid) && meta.Addr != "" {
				memberAddrs[nid] = meta.Addr
			}
		case raftpb.ConfChangeAddLearnerNode:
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

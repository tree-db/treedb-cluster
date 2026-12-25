package tcp

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"net"
	"sort"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"go.etcd.io/raft/v3/raftpb"
)

// TrafficClass identifies the WAN transport priority class for an outbound message.
type TrafficClass uint8

const (
	// ClassControl carries Raft heartbeats, SafeTime probes, elections, ReadIndex,
	// and leadership transfer frames on the express non-droppable priority ring.
	ClassControl TrafficClass = iota
	// ClassOLTP carries foreground Raft proposals and small appends (<= 64 KiB)
	// on the express socket behind ClassControl.
	ClassOLTP
	// ClassBulk carries Raft snapshots (MsgSnap), large appends (> 64 KiB), and
	// chunked range-snapshot transfers on a separate token-bucket-paced Bulk socket.
	ClassBulk
)

// String returns a human-readable label for the traffic class.
func (c TrafficClass) String() string {
	switch c {
	case ClassControl:
		return "control"
	case ClassOLTP:
		return "oltp"
	case ClassBulk:
		return "bulk"
	default:
		return "unknown"
	}
}

const (
	// DefaultOLTPMaxPayloadBytes separates ClassOLTP (<= 64 KiB) from ClassBulk (> 64 KiB).
	DefaultOLTPMaxPayloadBytes = 64 << 10
	// DefaultControlQueueSize is the minimum bounded priority ring size for ClassControl.
	DefaultControlQueueSize = 2048
	// DefaultWANControlBufferBytes is the default outbound Express socket SO_SNDBUF hint.
	DefaultWANControlBufferBytes = 512 << 10
	// DefaultWANBulkBufferBytes is the default high-BDP Bulk socket SO_SNDBUF/SO_RCVBUF hint.
	DefaultWANBulkBufferBytes = 4 << 20

	maxExpressCoalesceBytes = 64 << 10
	hbProbeExpireTimeout    = 5 * time.Second
	hbProbeRingCap          = 256
)

// ClassifyRaftMessage deterministically classifies a Raft message into
// ClassControl, ClassOLTP, or ClassBulk.
func ClassifyRaftMessage(msg *raftpb.Message) TrafficClass {
	if msg == nil {
		return ClassControl
	}
	switch msg.GetType() {
	case raftpb.MsgHeartbeat,
		raftpb.MsgHeartbeatResp,
		raftpb.MsgReadIndex,
		raftpb.MsgReadIndexResp,
		raftpb.MsgVote,
		raftpb.MsgVoteResp,
		raftpb.MsgPreVote,
		raftpb.MsgPreVoteResp,
		raftpb.MsgTransferLeader,
		raftpb.MsgTimeoutNow,
		raftpb.MsgCheckQuorum,
		raftpb.MsgBeat,
		raftpb.MsgHup,
		raftpb.MsgUnreachable,
		raftpb.MsgSnapStatus,
		raftpb.MsgForgetLeader:
		return ClassControl
	case raftpb.MsgSnap:
		return ClassBulk
	case raftpb.MsgApp, raftpb.MsgProp:
		if raftPayloadBytes(msg) > DefaultOLTPMaxPayloadBytes {
			return ClassBulk
		}
		return ClassOLTP
	case raftpb.MsgAppResp:
		return ClassOLTP
	default:
		if raftPayloadBytes(msg) > DefaultOLTPMaxPayloadBytes {
			return ClassBulk
		}
		return ClassOLTP
	}
}

func raftPayloadBytes(msg *raftpb.Message) int {
	total := len(msg.GetContext())
	if snap := msg.GetSnapshot(); snap != nil {
		total += len(snap.GetData())
	}
	for _, e := range msg.GetEntries() {
		total += len(e.GetData())
	}
	return total
}

type frameRing struct {
	buf              []outboundFrame
	head, tail, size int
}

func newFrameRing(capacity int) frameRing {
	if capacity < 1 {
		capacity = 1
	}
	return frameRing{buf: make([]outboundFrame, capacity)}
}

func (r *frameRing) pushOverwrite(f outboundFrame) (evicted bool) {
	if r.size == len(r.buf) {
		r.buf[r.head].release()
		r.buf[r.head] = outboundFrame{}
		r.head = (r.head + 1) % len(r.buf)
		r.size--
		evicted = true
	}
	r.buf[r.tail] = f
	r.tail = (r.tail + 1) % len(r.buf)
	r.size++
	return evicted
}

func (r *frameRing) pushDropNew(f outboundFrame) bool {
	if r.size == len(r.buf) {
		return false
	}
	r.buf[r.tail] = f
	r.tail = (r.tail + 1) % len(r.buf)
	r.size++
	return true
}

func (r *frameRing) pop() (outboundFrame, bool) {
	if r.size == 0 {
		return outboundFrame{}, false
	}
	f := r.buf[r.head]
	r.buf[r.head] = outboundFrame{}
	r.head = (r.head + 1) % len(r.buf)
	r.size--
	return f, true
}

func (r *frameRing) drainAndRelease() {
	for r.size > 0 {
		f, _ := r.pop()
		f.release()
	}
}

// laneConn manages one lane's independent net.Conn lifecycle with its own connMu.
type laneConn struct {
	ctx        context.Context
	cancel     context.CancelFunc
	done       dst.Chan[struct{}]
	connMu     dst.Mutex
	activeConn net.Conn
	stopped    bool
}

func (lc *laneConn) stopConn() {
	lc.cancel()
	lc.connMu.Lock()
	lc.stopped = true
	c := lc.activeConn
	lc.activeConn = nil
	lc.connMu.Unlock()
	if c != nil {
		_ = c.Close()
	}
}

func (lc *laneConn) setConn(c net.Conn) bool {
	lc.connMu.Lock()
	if lc.stopped {
		lc.connMu.Unlock()
		if c != nil {
			_ = c.Close()
		}
		return false
	}
	prev := lc.activeConn
	lc.activeConn = c
	lc.connMu.Unlock()
	if prev != nil && prev != c {
		_ = prev.Close()
	}
	return true
}

func (lc *laneConn) closeConn() {
	lc.connMu.Lock()
	c := lc.activeConn
	lc.activeConn = nil
	lc.connMu.Unlock()
	if c != nil {
		_ = c.Close()
	}
}

type expressLane struct {
	laneConn
	addr        string
	qMu         dst.Mutex
	controlRing frameRing
	oltpRing    frameRing
	closed      bool
	notifyCh    dst.Chan[struct{}]
}

func (l *expressLane) stop() {
	l.qMu.Lock()
	l.closed = true
	l.controlRing.drainAndRelease()
	l.oltpRing.drainAndRelease()
	l.qMu.Unlock()
	l.stopConn()
}

func (l *expressLane) enqueueControl(f outboundFrame) (enqueued, evicted bool) {
	l.qMu.Lock()
	if l.closed {
		l.qMu.Unlock()
		f.release()
		return false, false
	}
	evicted = l.controlRing.pushOverwrite(f)
	l.qMu.Unlock()
	l.notifyCh.TrySend(struct{}{})
	return true, evicted
}

func (l *expressLane) enqueueOLTP(f outboundFrame) bool {
	l.qMu.Lock()
	if l.closed {
		l.qMu.Unlock()
		f.release()
		return false
	}
	ok := l.oltpRing.pushDropNew(f)
	l.qMu.Unlock()
	if !ok {
		f.release()
		return false
	}
	l.notifyCh.TrySend(struct{}{})
	return true
}

func (l *expressLane) popNext() (outboundFrame, TrafficClass, bool) {
	l.qMu.Lock()
	if f, ok := l.controlRing.pop(); ok {
		l.qMu.Unlock()
		return f, ClassControl, true
	}
	if f, ok := l.oltpRing.pop(); ok {
		l.qMu.Unlock()
		return f, ClassOLTP, true
	}
	l.qMu.Unlock()
	return outboundFrame{}, ClassControl, false
}

func (l *expressLane) popForCoalesce(class TrafficClass) (outboundFrame, bool) {
	l.qMu.Lock()
	defer l.qMu.Unlock()
	if class == ClassControl {
		return l.controlRing.pop()
	}
	if l.controlRing.size > 0 {
		return outboundFrame{}, false
	}
	return l.oltpRing.pop()
}

func (l *expressLane) drainAndRelease() {
	l.qMu.Lock()
	l.controlRing.drainAndRelease()
	l.oltpRing.drainAndRelease()
	l.qMu.Unlock()
}

type bulkLane struct {
	laneConn
	addr string
	ch   dst.Chan[outboundFrame]
}

type multiLanePeer struct {
	key     handlerKey
	addr    string
	express *expressLane
	bulk    *bulkLane

	// Bounded FIFO probe ring for a single selected non-TDST Raft group per peer.
	// Because Express runs over a single ordered TCP stream, matching sends and
	// responses in FIFO order for one group yields exact RTTs even with hundreds
	// of multiplexed groups or when congested RTT exceeds the heartbeat interval.
	hbProbeMu           dst.Mutex
	hbProbeSelected     bool
	hbProbeGroup        string
	hbProbeRing         [hbProbeRingCap]int64
	hbProbeHead         int
	hbProbeSize         int
	hbProbeSkipHead     int
	hbProbeLastActiveNs int64
}

func (p *multiLanePeer) resetHBProbe() {
	p.hbProbeMu.Lock()
	p.hbProbeSelected = false
	p.hbProbeGroup = ""
	p.hbProbeHead = 0
	p.hbProbeSize = 0
	p.hbProbeSkipHead = 0
	p.hbProbeLastActiveNs = 0
	p.hbProbeMu.Unlock()
}

func (p *multiLanePeer) recordHBProbeSend(groupKey string, nowNs int64) {
	p.hbProbeMu.Lock()
	defer p.hbProbeMu.Unlock()
	if p.hbProbeSize > 0 && nowNs-p.hbProbeRing[p.hbProbeHead] > int64(hbProbeExpireTimeout) {
		// Stale unacknowledged probe (e.g. dropped or group stopped): reset selection.
		p.hbProbeSelected = false
		p.hbProbeGroup = ""
		p.hbProbeHead = 0
		p.hbProbeSize = 0
		p.hbProbeSkipHead = 0
	}
	if !p.hbProbeSelected || (p.hbProbeSize == 0 && p.hbProbeSkipHead == 0 && nowNs-p.hbProbeLastActiveNs > int64(hbProbeExpireTimeout)) {
		p.hbProbeSelected = true
		p.hbProbeGroup = groupKey
		p.hbProbeHead = 0
		p.hbProbeSize = 0
		p.hbProbeSkipHead = 0
	}
	if p.hbProbeGroup != groupKey {
		return
	}
	p.hbProbeLastActiveNs = nowNs
	if p.hbProbeSize == hbProbeRingCap {
		// Evict oldest timestamp and skip its matching response on receipt so
		// 1-to-1 FIFO pairing remains exact after burst overflows.
		p.hbProbeHead = (p.hbProbeHead + 1) % hbProbeRingCap
		p.hbProbeSize--
		p.hbProbeSkipHead++
	}
	tail := (p.hbProbeHead + p.hbProbeSize) % hbProbeRingCap
	p.hbProbeRing[tail] = nowNs
	p.hbProbeSize++
}

func (p *multiLanePeer) consumeHBProbeResp(groupKey string, nowNs int64) int64 {
	p.hbProbeMu.Lock()
	defer p.hbProbeMu.Unlock()
	if !p.hbProbeSelected || p.hbProbeGroup != groupKey {
		return 0
	}
	p.hbProbeLastActiveNs = nowNs
	if p.hbProbeSkipHead > 0 {
		p.hbProbeSkipHead--
		return 0
	}
	if p.hbProbeSize == 0 {
		return 0
	}
	sentNs := p.hbProbeRing[p.hbProbeHead]
	p.hbProbeHead = (p.hbProbeHead + 1) % hbProbeRingCap
	p.hbProbeSize--
	return sentNs
}

func (p *multiLanePeer) stop()     { p.express.stop(); p.bulk.stopConn() }
func (p *multiLanePeer) waitDone() { _, _ = p.express.done.Recv(); _, _ = p.bulk.done.Recv() }

// MultiLanePeerPool manages per-peer Express (ClassControl + ClassOLTP) and
// Bulk (ClassBulk) TCP/mTLS lane pairs with independent queues, locks, and sockets.
type MultiLanePeerPool struct {
	parent *TCPTransport
	mu     dst.RWMutex
	peers  map[handlerKey]*multiLanePeer
}

func newMultiLanePeerPool(parent *TCPTransport) *MultiLanePeerPool {
	return &MultiLanePeerPool{parent: parent, peers: make(map[handlerKey]*multiLanePeer)}
}

func (pool *MultiLanePeerPool) Add(key handlerKey, addr string) {
	t := pool.parent
	if t.isClosed() {
		return
	}
	exprCtx, exprCancel := dst.WithCancel(t.world, t.ctx)
	bulkCtx, bulkCancel := dst.WithCancel(t.world, t.ctx)
	peer := &multiLanePeer{
		key:  key,
		addr: addr,
		express: &expressLane{
			laneConn:    laneConn{ctx: exprCtx, cancel: exprCancel, done: dst.MakeChan[struct{}](t.world, 0)},
			addr:        addr,
			controlRing: newFrameRing(t.controlQueueSize),
			oltpRing:    newFrameRing(t.sendQueueSize),
			notifyCh:    dst.MakeChan[struct{}](t.world, 1),
		},
		bulk: &bulkLane{
			laneConn: laneConn{ctx: bulkCtx, cancel: bulkCancel, done: dst.MakeChan[struct{}](t.world, 0)},
			addr:     addr,
			ch:       dst.MakeChan[outboundFrame](t.world, t.bulkQueueSize),
		},
	}

	pool.mu.Lock()
	if t.isClosed() {
		pool.mu.Unlock()
		exprCancel()
		bulkCancel()
		return
	}
	old := pool.peers[key]
	pool.peers[key] = peer
	t.wg.Add(2)
	pool.mu.Unlock()

	if old != nil {
		old.stop()
		old.waitDone()
	}
	t.world.Go(func() { t.expressWriteLoop(peer) })
	t.world.Go(func() { t.bulkWriteLoop(peer) })
}

func (pool *MultiLanePeerPool) Remove(key handlerKey) {
	pool.mu.Lock()
	old := pool.peers[key]
	delete(pool.peers, key)
	pool.mu.Unlock()
	if old != nil {
		old.stop()
		old.waitDone()
	}
}

func (pool *MultiLanePeerPool) Lookup(groupKey string, nodeID uint64) *multiLanePeer {
	pool.mu.RLock()
	p := pool.peers[handlerKey{groupKey: groupKey, nodeID: nodeID}]
	if p == nil && groupKey != "" {
		p = pool.peers[handlerKey{groupKey: "", nodeID: nodeID}]
	}
	pool.mu.RUnlock()
	return p
}

func (pool *MultiLanePeerPool) StopAll() {
	pool.mu.Lock()
	keys := make([]handlerKey, 0, len(pool.peers))
	for k := range pool.peers {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].groupKey != keys[j].groupKey {
			return keys[i].groupKey < keys[j].groupKey
		}
		return keys[i].nodeID < keys[j].nodeID
	})
	for _, k := range keys {
		pool.peers[k].stop()
	}
	pool.mu.Unlock()
}

// tuneOutboundLaneSocket tunes write-only outbound peer sockets (TCP_NODELAY
// on Express, SO_SNDBUF hints per lane) without clamping SO_RCVBUF.
func tuneOutboundLaneSocket(conn net.Conn, lane TrafficClass, controlBufBytes, bulkBufBytes int) {
	if conn == nil {
		return
	}
	raw := conn
	if tc, ok := conn.(*tls.Conn); ok {
		raw = tc.NetConn()
	}
	tcpConn, ok := raw.(*net.TCPConn)
	if !ok {
		return
	}
	if lane != ClassBulk {
		_ = tcpConn.SetNoDelay(true)
		if controlBufBytes > 0 {
			_ = tcpConn.SetWriteBuffer(controlBufBytes)
		}
		return
	}
	if bulkBufBytes > 0 {
		_ = tcpConn.SetWriteBuffer(bulkBufBytes)
	}
}

// tuneInboundLaneSocket tunes accepted read-only inbound WAN sockets. Because
// both Express and high-BDP Bulk outbound lanes dial the same listener,
// SO_RCVBUF uses bulkBufBytes (when > 0; < 0 leaves OS autotuning untouched) so
// high-BDP Bulk receive windows are never clamped to Express control size.
func tuneInboundLaneSocket(conn net.Conn, bulkBufBytes int) {
	if conn == nil {
		return
	}
	raw := conn
	if tc, ok := conn.(*tls.Conn); ok {
		raw = tc.NetConn()
	}
	tcpConn, ok := raw.(*net.TCPConn)
	if !ok {
		return
	}
	_ = tcpConn.SetNoDelay(true)
	if bulkBufBytes > 0 {
		_ = tcpConn.SetReadBuffer(bulkBufBytes)
	}
}

func (t *TCPTransport) dialLanePeer(ctx context.Context, addr string, lane TrafficClass) (net.Conn, error) {
	conn, err := t.dialPeer(ctx, addr)
	if err != nil {
		return nil, err
	}
	tuneOutboundLaneSocket(conn, lane, t.wanControlBufBytes, t.wanBulkBufBytes)
	if t.wrapOutboundConn != nil {
		conn = t.wrapOutboundConn(lane, addr, conn)
	}
	return conn, nil
}

func (t *TCPTransport) writeAllConn(c net.Conn, data []byte) error {
	if t.writeTimeout > 0 {
		_ = c.SetWriteDeadline(t.world.Now().Add(t.writeTimeout))
	}
	for len(data) > 0 {
		n, err := c.Write(data)
		if err != nil {
			return err
		}
		data = data[n:]
	}
	return nil
}

func (t *TCPTransport) recordLaneReconnect(lane TrafficClass) {
	t.reconnects.Add(1)
	if lane == ClassBulk {
		t.bulkReconnects.Add(1)
	} else {
		t.expressReconnects.Add(1)
	}
}

func (t *TCPTransport) recordClassDrops(class TrafficClass, n uint64) {
	t.dropped.Add(n)
	switch class {
	case ClassControl:
		t.controlDropped.Add(n)
	case ClassOLTP:
		t.oltpDropped.Add(n)
	default:
		t.bulkDropped.Add(n)
	}
}

func (t *TCPTransport) ensureLaneConn(lc *laneConn, conn *net.Conn, addr string, laneClass, dropClass TrafficClass, backoff *time.Duration) (connected, stopped bool) {
	if *conn != nil {
		return true, false
	}
	c, err := t.dialLanePeer(lc.ctx, addr, laneClass)
	if err != nil {
		if lc.ctx.Err() != nil {
			return false, true
		}
		t.recordClassDrops(dropClass, 1)
		t.recordLaneReconnect(laneClass)
		timer := t.world.NewTimer(*backoff)
		dst.Select3(t.world,
			dst.OnRecv(timer.C, nil),
			dst.OnDone(lc.ctx, func() { timer.Stop(); stopped = true }),
			dst.OnRecv(t.doneCh, func(struct{}, bool) { timer.Stop(); stopped = true }),
		)
		if stopped {
			return false, true
		}
		*backoff *= 2
		if *backoff > maxReconnectBackoff {
			*backoff = maxReconnectBackoff
		}
		return false, false
	}
	if !lc.setConn(c) {
		return false, true
	}
	*conn = c
	*backoff = minReconnectBackoff
	return true, false
}

func (t *TCPTransport) writeLaneWithReconnect(lc *laneConn, conn *net.Conn, addr string, laneClass, dropClass TrafficClass, dropCount uint64, writeFn func(net.Conn) error) (stopped bool) {
	if err := writeFn(*conn); err == nil {
		return false
	}
	lc.closeConn()
	*conn = nil
	if lc.ctx.Err() != nil {
		return true
	}
	t.recordLaneReconnect(laneClass)
	c, dialErr := t.dialLanePeer(lc.ctx, addr, laneClass)
	if dialErr != nil {
		if lc.ctx.Err() != nil {
			return true
		}
		t.recordClassDrops(dropClass, dropCount)
		return false
	}
	if !lc.setConn(c) {
		return true
	}
	*conn = c
	if retryErr := writeFn(*conn); retryErr != nil {
		lc.closeConn()
		*conn = nil
		if lc.ctx.Err() != nil {
			return true
		}
		t.recordClassDrops(dropClass, dropCount)
	}
	return false
}

func appendCoalesceCap(dstBuf, src []byte, maxCap int) []byte {
	need := len(dstBuf) + len(src)
	if cap(dstBuf) < need {
		newCap := cap(dstBuf) * 2
		if newCap < need {
			newCap = need
		}
		if newCap > maxCap {
			newCap = maxCap
		}
		grown := make([]byte, len(dstBuf), newCap)
		copy(grown, dstBuf)
		dstBuf = grown
	}
	return append(dstBuf, src...)
}

func (t *TCPTransport) sendScopedWAN(ctx context.Context, groupKey string, msg *raftpb.Message) error {
	class := ClassifyRaftMessage(msg)
	switch class {
	case ClassControl:
		t.controlSent.Add(1)
	case ClassOLTP:
		t.oltpSent.Add(1)
	default:
		t.bulkSent.Add(1)
	}

	peer := t.wanPool.Lookup(groupKey, msg.GetTo())
	if peer == nil {
		t.mu.RLock()
		localHandler := t.handlers[handlerKey{groupKey: groupKey, nodeID: msg.GetTo()}]
		t.mu.RUnlock()
		if localHandler != nil {
			t.delivered.Add(1)
			localCtx, cancel := dst.WithCancel(t.world, t.ctx)
			var stopAfter func() bool
			if ctx != nil && ctx.Done() != nil {
				stopAfter = dst.AfterDone(ctx, cancel)
			}
			err := localHandler(localCtx, msg)
			if stopAfter != nil {
				stopAfter()
			}
			cancel()
			return err
		}
		t.recordClassDrops(class, 1)
		return nil
	}

	frame, err := encodeFramePooled(groupKey, msg, t.maxFrameBytes)
	if err != nil {
		t.recordClassDrops(class, 1)
		return err
	}
	if t.isClosed() {
		frame.release()
		t.recordClassDrops(class, 1)
		return nil
	}

	switch class {
	case ClassControl:
		if peer.express.ctx.Err() != nil {
			frame.release()
			t.recordClassDrops(ClassControl, 1)
			return nil
		}
		if msg.GetType() == raftpb.MsgHeartbeat {
			if _, hasTDST := parseSafeTimeProbeSentNs(msg.GetContext()); !hasTDST {
				peer.recordHBProbeSend(groupKey, t.world.Now().UnixNano())
			}
		}
		enqueued, evicted := peer.express.enqueueControl(frame)
		if !enqueued {
			peer.resetHBProbe()
			t.recordClassDrops(ClassControl, 1)
			return nil
		}
		if evicted {
			t.controlEvicted.Add(1)
			peer.resetHBProbe()
		}
	case ClassOLTP:
		if peer.express.ctx.Err() != nil {
			frame.release()
			t.recordClassDrops(ClassOLTP, 1)
			return nil
		}
		if !peer.express.enqueueOLTP(frame) {
			t.recordClassDrops(ClassOLTP, 1)
		}
	default:
		if peer.bulk.ctx.Err() != nil {
			frame.release()
			t.recordClassDrops(ClassBulk, 1)
			return nil
		}
		if !peer.bulk.ch.TrySend(frame) {
			frame.release()
			t.recordClassDrops(ClassBulk, 1)
		}
	}
	return nil
}

func parseSafeTimeProbeSentNs(raw []byte) (int64, bool) {
	if len(raw) != 36 || raw[0] != 'T' || raw[1] != 'D' || raw[2] != 'S' || raw[3] != 'T' {
		return 0, false
	}
	sentNs := int64(binary.BigEndian.Uint64(raw[28:36]))
	if sentNs <= 0 {
		return 0, false
	}
	return sentNs, true
}

func (t *TCPTransport) observeHeartbeatRespRTT(groupKey string, msg *raftpb.Message) {
	if t.bulkPacer == nil || t.wanPool == nil || msg.GetType() != raftpb.MsgHeartbeatResp {
		return
	}
	nowNs := t.world.Now().UnixNano()
	var sentNs int64
	if probeNs, ok := parseSafeTimeProbeSentNs(msg.GetContext()); ok {
		sentNs = probeNs
	} else if peer := t.wanPool.Lookup(groupKey, msg.GetFrom()); peer != nil {
		sentNs = peer.consumeHBProbeResp(groupKey, nowNs)
	}
	if sentNs <= 0 {
		return
	}
	if nowNs > sentNs {
		rtt := time.Duration(nowNs - sentNs)
		if rtt > 0 && rtt < 30*time.Second {
			t.bulkPacer.ObserveControlRTT(rtt)
		}
	}
}

func (t *TCPTransport) expressWriteLoop(peer *multiLanePeer) {
	lane := peer.express
	defer t.wg.Done()
	defer lane.done.Close()
	defer lane.closeConn()

	var (
		conn           net.Conn
		backoff        = minReconnectBackoff
		pendingControl outboundFrame
		pendingOLTP    outboundFrame
		coalesceBuf    []byte
	)
	defer func() {
		pendingControl.release()
		pendingOLTP.release()
		lane.drainAndRelease()
	}()

	for {
		if t.isClosed() || lane.ctx.Err() != nil {
			return
		}
		var (
			frame outboundFrame
			class TrafficClass
			ok    bool
		)
		if pendingControl.data != nil {
			frame, class, pendingControl, ok = pendingControl, ClassControl, outboundFrame{}, true
		} else if ctrlFrame, gotCtrl := lane.popForCoalesce(ClassControl); gotCtrl {
			frame, class, ok = ctrlFrame, ClassControl, true
		} else if pendingOLTP.data != nil {
			frame, class, pendingOLTP, ok = pendingOLTP, ClassOLTP, outboundFrame{}, true
		} else {
			frame, class, ok = lane.popNext()
		}
		if !ok {
			stop := false
			dst.Select3(t.world,
				dst.OnRecv(t.doneCh, func(struct{}, bool) { stop = true }),
				dst.OnDone(lane.ctx, func() { stop = true }),
				dst.OnRecv(lane.notifyCh, nil),
			)
			if stop {
				return
			}
			continue
		}

		connected, stopped := t.ensureLaneConn(&lane.laneConn, &conn, lane.addr, ClassControl, class, &backoff)
		if !connected {
			frame.release()
			if class == ClassControl {
				peer.resetHBProbe()
			}
			if stopped {
				return
			}
			continue
		}

		frameCount := uint64(1)
		totalBytes := len(frame.data)
		payload := frame.data
		if totalBytes <= maxExpressCoalesceBytes {
			if cap(coalesceBuf) > maxExpressCoalesceBytes {
				coalesceBuf = nil
			}
			coalesceBuf = coalesceBuf[:0]
			for frameCount < maxCoalesceFrames {
				next, gotNext := lane.popForCoalesce(class)
				if !gotNext {
					break
				}
				if totalBytes+len(next.data) > maxExpressCoalesceBytes {
					if class == ClassControl {
						pendingControl = next
					} else {
						pendingOLTP = next
					}
					break
				}
				if frameCount == 1 {
					coalesceBuf = appendCoalesceCap(coalesceBuf, frame.data, maxExpressCoalesceBytes)
					frame.release()
				}
				coalesceBuf = appendCoalesceCap(coalesceBuf, next.data, maxExpressCoalesceBytes)
				totalBytes += len(next.data)
				next.release()
				frameCount++
			}
			if frameCount > 1 {
				payload = coalesceBuf
			}
		}

		prevConn := conn
		stopped = t.writeLaneWithReconnect(&lane.laneConn, &conn, lane.addr, ClassControl, class, frameCount, func(c net.Conn) error {
			return t.writeAllConn(c, payload)
		})
		if conn != prevConn {
			peer.resetHBProbe()
		}
		frame.release()
		if stopped {
			return
		}
		if cap(coalesceBuf) > maxExpressCoalesceBytes {
			coalesceBuf = nil
		} else {
			coalesceBuf = coalesceBuf[:0]
		}
	}
}

func (t *TCPTransport) bulkWriteLoop(peer *multiLanePeer) {
	lane := peer.bulk
	defer t.wg.Done()
	defer lane.done.Close()
	defer lane.closeConn()

	var (
		conn    net.Conn
		backoff = minReconnectBackoff
	)
	defer func() {
		for {
			f, ok, received := lane.ch.TryRecv()
			if !received || !ok {
				break
			}
			f.release()
		}
	}()
	writePaced := func(c net.Conn, data []byte) error {
		chunkSize := DefaultBulkChunkBytes
		if t.bulkPacer != nil {
			chunkSize = t.bulkPacer.ChunkSize()
		}
		for len(data) > 0 {
			take := len(data)
			if take > chunkSize {
				take = chunkSize
			}
			if t.bulkPacer != nil {
				if err := t.bulkPacer.Wait(lane.ctx, take); err != nil {
					return err
				}
			}
			if err := t.writeAllConn(c, data[:take]); err != nil {
				return err
			}
			data = data[take:]
		}
		return nil
	}

	for {
		if t.isClosed() || lane.ctx.Err() != nil {
			return
		}
		var (
			frame outboundFrame
			stop  bool
		)
		dst.Select3(t.world,
			dst.OnRecv(t.doneCh, func(struct{}, bool) { stop = true }),
			dst.OnDone(lane.ctx, func() { stop = true }),
			dst.OnRecv(lane.ch, func(f outboundFrame, ok bool) {
				if !ok {
					stop = true
					return
				}
				frame = f
			}),
		)
		if stop || lane.ctx.Err() != nil {
			frame.release()
			return
		}

		connected, stopped := t.ensureLaneConn(&lane.laneConn, &conn, lane.addr, ClassBulk, ClassBulk, &backoff)
		if !connected {
			frame.release()
			if stopped {
				return
			}
			continue
		}

		stopped = t.writeLaneWithReconnect(&lane.laneConn, &conn, lane.addr, ClassBulk, ClassBulk, 1, func(c net.Conn) error {
			return writePaced(c, frame.data)
		})
		frame.release()
		if stopped {
			return
		}
	}
}

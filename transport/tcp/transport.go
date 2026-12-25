package tcp

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"sort"
	"sync/atomic"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"go.etcd.io/raft/v3/raftpb"

	"github.com/tree-db/treedb-distributed/loglet/safekeeper"
	"github.com/tree-db/treedb-distributed/transport/tlsconfig"
)

const (
	defaultSendQueueSize    = 1024
	maxCoalesceFrames       = 64
	maxCoalesceBytes        = 256 << 10
	defaultDialTimeout      = 2 * time.Second
	defaultWriteTimeout     = 5 * time.Second
	defaultHandshakeTimeout = 5 * time.Second
	defaultReadTimeout      = 60 * time.Second
	defaultMaxInboundConns  = 1024
	minReconnectBackoff     = 20 * time.Millisecond
	maxReconnectBackoff     = 250 * time.Millisecond
)

// PeerAuthorizer optionally authenticates/authorizes inbound Raft messages
// before dispatch. When TLSConfig is configured on the listener, state is the
// negotiated TLS ConnectionState (or nil for plaintext trusted-network links).
// Returning a non-nil error drops the message and closes the connection.
type PeerAuthorizer func(state *tls.ConnectionState, groupKey string, msg *raftpb.Message) error

// RolePeerAuthorizer returns a PeerAuthorizer that requires inbound Raft
// messages to arrive over a mutually-authenticated TLS connection whose
// verified peer leaf certificate carries one of allowedRoles.
func RolePeerAuthorizer(allowedRoles ...tlsconfig.Role) PeerAuthorizer {
	roles := append([]tlsconfig.Role(nil), allowedRoles...)
	return func(state *tls.ConnectionState, _ string, _ *raftpb.Message) error {
		_, err := tlsconfig.AuthorizeConnectionState(state, roles...)
		return err
	}
}

// TCPConfig configures a multi-host framed TCP/TLS Raft transport.
//
// Security note: plaintext listeners (TLSConfig == nil) do not authenticate
// peers and are intended only for trusted private networks or loopback tests.
// Exposed listeners should configure mutual TLS (TLSConfig + ClientTLSConfig)
// and a PeerAuthorizer.
type TCPConfig struct {
	// ListenAddr is the TCP address to bind (e.g., "127.0.0.1:0" or ":7400").
	ListenAddr string
	// TLSConfig, when non-nil, wraps the inbound listener with TLS.
	TLSConfig *tls.Config
	// ClientTLSConfig, when non-nil, wraps outbound peer connections with TLS.
	ClientTLSConfig *tls.Config
	// GetClientTLSConfig, when non-nil, is invoked per outbound dial to obtain
	// a fresh *tls.Config for the dialed peer host:port (enabling hot-reloaded
	// CA pools and native DNS+IP SAN verification without InsecureSkipVerify).
	GetClientTLSConfig func(addr string) (*tls.Config, error)
	// Peers maps remote Raft node IDs to their default (unscoped) TCP host:port
	// addresses. Group-specific overrides can be registered via AddScopedPeer.
	Peers map[uint64]string
	// SendQueueSize bounds buffered outbound frames per peer. Full queues drop
	// frames non-blockingly so Raft workers never stall or deadlock.
	SendQueueSize int
	// DialTimeout bounds outbound peer TCP dial attempts.
	DialTimeout time.Duration
	// WriteTimeout bounds each outbound frame write.
	WriteTimeout time.Duration
	// HandshakeTimeout bounds inbound TLS handshakes (defaults to 5s).
	HandshakeTimeout time.Duration
	// ReadTimeout bounds idle/incomplete inbound frame reads (defaults to 60s).
	// Healthy persistent Raft peers send heartbeats far more frequently; stalled
	// sockets are closed and dropped.
	ReadTimeout time.Duration
	// MaxInboundConns caps concurrent accepted inbound TCP connections
	// (defaults to 1024).
	MaxInboundConns int
	// MaxFrameBytes bounds the encoded protobuf payload length per frame
	// (defaults to DefaultMaxFrameBytes = 16 MiB). Callers proposing entries into
	// Raft must ensure encoded frames do not exceed this limit.
	MaxFrameBytes int
	// PeerAuthorizer optionally validates each inbound Raft message (and its TLS
	// peer state) before dispatching to a registered handler.
	PeerAuthorizer PeerAuthorizer
	// World optionally supplies a go-dst-kit simulation World for networking
	// (simnet), goroutines, channels, timers, and mutexes. Nil defaults to
	// dst.Or(nil) (standard library in production, active simulated World
	// under dsttest).
	World *dst.World
	// EnableWANLanes enables WAN-multiplexed dual-lane peer pools per remote peer:
	// an Express TCP/mTLS socket (TCP_NODELAY, ClassControl strictly ahead of
	// ClassOLTP) and an independent token-bucket-paced Bulk socket (ClassBulk).
	// False preserves the legacy single-lane FIFO peerSender path.
	EnableWANLanes bool
	// MaxBulkBytesPerSec caps aggregate ClassBulk throughput in bytes/sec when
	// EnableWANLanes is true (<= 0 disables pacing while keeping lane isolation).
	MaxBulkBytesPerSec int64
	// BulkPacer optionally supplies an external shared *BulkPacer (e.g. shared
	// with P2PRangeStreamServer). When nil and EnableWANLanes is true, a pacer
	// is constructed from MaxBulkBytesPerSec and World.
	BulkPacer *BulkPacer
	// ControlQueueSize sets the bounded non-droppable priority ring capacity for
	// ClassControl per peer when EnableWANLanes is true (defaults to max(SendQueueSize, 2048)).
	ControlQueueSize int
	// BulkQueueSize sets the outbound ClassBulk queue capacity per peer when
	// EnableWANLanes is true (defaults to SendQueueSize).
	BulkQueueSize int
	// WANControlBufferBytes overrides the outbound Express socket SO_SNDBUF
	// hint when EnableWANLanes is true (0 uses DefaultWANControlBufferBytes; <0 disables).
	WANControlBufferBytes int
	// WANBulkBufferBytes overrides the outbound Bulk socket SO_SNDBUF and
	// inbound WAN socket SO_RCVBUF hint for high-BDP WAN links when
	// EnableWANLanes is true (0 uses DefaultWANBulkBufferBytes; <0 leaves OS autotuning intact).
	WANBulkBufferBytes int
	// WrapOutboundConn optionally wraps each newly dialed lane connection
	// (used by deterministic fault-injection tests to simulate asymmetric
	// per-lane gray failures).
	WrapOutboundConn func(lane TrafficClass, addr string, conn net.Conn) net.Conn
}

// TCPTransportStats snapshots transport delivery and fault counters.
type TCPTransportStats struct {
	Sent                 uint64
	Delivered            uint64
	Dropped              uint64
	Reconnects           uint64
	DecodeErrors         uint64
	ControlSent          uint64
	OLTPSent             uint64
	BulkSent             uint64
	ControlDropped       uint64
	OLTPDropped          uint64
	BulkDropped          uint64
	ControlEvicted       uint64
	ExpressReconnects    uint64
	BulkReconnects       uint64
	BulkPacedBytes       uint64
	BulkCongestionEvents uint64
}

type handlerKey struct {
	groupKey string
	nodeID   uint64
}

type peerSender struct {
	key    handlerKey
	addr   string
	ch     dst.Chan[outboundFrame]
	ctx    context.Context
	cancel context.CancelFunc
	done   dst.Chan[struct{}]

	connMu     dst.Mutex
	activeConn net.Conn
	stopped    bool
}

func (p *peerSender) stop() {
	p.cancel()
	p.connMu.Lock()
	p.stopped = true
	c := p.activeConn
	p.activeConn = nil
	p.connMu.Unlock()
	if c != nil {
		_ = c.Close()
	}
}

func (p *peerSender) setConn(c net.Conn) bool {
	p.connMu.Lock()
	if p.stopped {
		p.connMu.Unlock()
		if c != nil {
			_ = c.Close()
		}
		return false
	}
	prev := p.activeConn
	p.activeConn = c
	p.connMu.Unlock()
	if prev != nil && prev != c {
		_ = prev.Close()
	}
	return true
}

func (p *peerSender) closeConn() {
	p.connMu.Lock()
	c := p.activeConn
	p.activeConn = nil
	p.connMu.Unlock()
	if c != nil {
		_ = c.Close()
	}
}

// TCPTransport implements safekeeper.Transport over persistent framed TCP/TLS
// connections and supports multiplexing multiple Raft groups (partitions and
// epochs) over one listener via ScopedTransport(groupKey).
type TCPTransport struct {
	world              *dst.World
	ln                 net.Listener
	addr               string
	clientTLSConfig    *tls.Config
	getClientTLSConfig func(addr string) (*tls.Config, error)
	sendQueueSize      int
	dialTimeout        time.Duration
	writeTimeout       time.Duration
	handshakeTimeout   time.Duration
	readTimeout        time.Duration
	maxFrameBytes      int
	authorizer         PeerAuthorizer
	inboundSem         dst.Chan[struct{}]

	enableWANLanes     bool
	controlQueueSize   int
	bulkQueueSize      int
	wanControlBufBytes int
	wanBulkBufBytes    int
	wrapOutboundConn   func(lane TrafficClass, addr string, conn net.Conn) net.Conn
	bulkPacer          *BulkPacer
	wanPool            *MultiLanePeerPool

	mu       dst.RWMutex
	handlers map[handlerKey]safekeeper.MessageHandler
	peers    map[handlerKey]*peerSender

	connMu dst.Mutex
	conns  map[net.Conn]struct{}

	ctx       context.Context
	cancel    context.CancelFunc
	doneCh    dst.Chan[struct{}]
	closeOnce dst.Once
	wg        dst.WaitGroup

	sent              atomic.Uint64
	delivered         atomic.Uint64
	dropped           atomic.Uint64
	reconnects        atomic.Uint64
	decodeErrors      atomic.Uint64
	controlSent       atomic.Uint64
	oltpSent          atomic.Uint64
	bulkSent          atomic.Uint64
	controlDropped    atomic.Uint64
	oltpDropped       atomic.Uint64
	bulkDropped       atomic.Uint64
	controlEvicted    atomic.Uint64
	expressReconnects atomic.Uint64
	bulkReconnects    atomic.Uint64
}

var _ safekeeper.Transport = (*TCPTransport)(nil)

func validateServerTLSConfig(cfg *tls.Config) error {
	if cfg == nil {
		return nil
	}
	if len(cfg.Certificates) == 0 && cfg.GetCertificate == nil && cfg.GetConfigForClient == nil {
		return errors.New("tls: neither Certificates, GetCertificate, nor GetConfigForClient set in Config")
	}
	return nil
}

// NewTCPTransport binds a TCP/TLS listener and starts background inbound and
// per-peer outbound loops.
func NewTCPTransport(cfg TCPConfig) (*TCPTransport, error) {
	listenAddr := cfg.ListenAddr
	if listenAddr == "" {
		listenAddr = "127.0.0.1:0"
	}
	sendQueueSize := cfg.SendQueueSize
	if sendQueueSize <= 0 {
		sendQueueSize = defaultSendQueueSize
	}
	dialTimeout := cfg.DialTimeout
	if dialTimeout <= 0 {
		dialTimeout = defaultDialTimeout
	}
	writeTimeout := cfg.WriteTimeout
	if writeTimeout <= 0 {
		writeTimeout = defaultWriteTimeout
	}
	handshakeTimeout := cfg.HandshakeTimeout
	if handshakeTimeout <= 0 {
		handshakeTimeout = defaultHandshakeTimeout
	}
	readTimeout := cfg.ReadTimeout
	if readTimeout <= 0 {
		readTimeout = defaultReadTimeout
	}
	maxInboundConns := cfg.MaxInboundConns
	if maxInboundConns <= 0 {
		maxInboundConns = defaultMaxInboundConns
	}
	maxFrameBytes := cfg.MaxFrameBytes
	if maxFrameBytes <= 0 {
		maxFrameBytes = DefaultMaxFrameBytes
	}

	if err := validateServerTLSConfig(cfg.TLSConfig); err != nil {
		return nil, fmt.Errorf("tcp transport: %w", err)
	}

	world := dst.Or(cfg.World)
	var (
		ln  net.Listener
		err error
	)
	ln, err = world.Net().Listen("tcp", listenAddr)
	if err == nil && cfg.TLSConfig != nil {
		srvCfg := cfg.TLSConfig.Clone()
		if dst.Simulated(world) {
			if srvCfg.Time == nil {
				srvCfg.Time = world.Now
			}
			if origGetConfig := srvCfg.GetConfigForClient; origGetConfig != nil {
				srvCfg.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
					selected, err := origGetConfig(hello)
					if err != nil || selected == nil {
						return selected, err
					}
					cloned := selected.Clone()
					if cloned.Time == nil {
						cloned.Time = world.Now
					}
					return cloned, nil
				}
			}
		}
		ln = tls.NewListener(ln, srvCfg)
	}
	if err != nil {
		return nil, fmt.Errorf("tcp transport: listen %q: %w", listenAddr, err)
	}

	var clientTLSConfig *tls.Config
	if cfg.ClientTLSConfig != nil {
		clientTLSConfig = cfg.ClientTLSConfig.Clone()
	}

	ctx, cancel := dst.WithCancel(world, context.Background())
	controlQueueSize := cfg.ControlQueueSize
	if controlQueueSize <= 0 {
		controlQueueSize = sendQueueSize
		if controlQueueSize < DefaultControlQueueSize {
			controlQueueSize = DefaultControlQueueSize
		}
	}
	bulkQueueSize := cfg.BulkQueueSize
	if bulkQueueSize <= 0 {
		bulkQueueSize = sendQueueSize
	}
	wanControlBufBytes := cfg.WANControlBufferBytes
	if wanControlBufBytes == 0 {
		wanControlBufBytes = DefaultWANControlBufferBytes
	}
	wanBulkBufBytes := cfg.WANBulkBufferBytes
	if wanBulkBufBytes == 0 {
		wanBulkBufBytes = DefaultWANBulkBufferBytes
	}
	bulkPacer := cfg.BulkPacer
	if bulkPacer == nil && (cfg.EnableWANLanes || cfg.MaxBulkBytesPerSec > 0) {
		bulkPacer = NewBulkPacer(BulkPacerConfig{
			MaxBytesPerSec: cfg.MaxBulkBytesPerSec,
			World:          world,
		})
	}

	t := &TCPTransport{
		world:              world,
		ln:                 ln,
		addr:               ln.Addr().String(),
		clientTLSConfig:    clientTLSConfig,
		getClientTLSConfig: cfg.GetClientTLSConfig,
		sendQueueSize:      sendQueueSize,
		dialTimeout:        dialTimeout,
		writeTimeout:       writeTimeout,
		handshakeTimeout:   handshakeTimeout,
		readTimeout:        readTimeout,
		maxFrameBytes:      maxFrameBytes,
		authorizer:         cfg.PeerAuthorizer,
		inboundSem:         dst.MakeChan[struct{}](world, maxInboundConns),
		enableWANLanes:     cfg.EnableWANLanes,
		controlQueueSize:   controlQueueSize,
		bulkQueueSize:      bulkQueueSize,
		wanControlBufBytes: wanControlBufBytes,
		wanBulkBufBytes:    wanBulkBufBytes,
		wrapOutboundConn:   cfg.WrapOutboundConn,
		bulkPacer:          bulkPacer,
		handlers:           make(map[handlerKey]safekeeper.MessageHandler),
		peers:              make(map[handlerKey]*peerSender),
		conns:              make(map[net.Conn]struct{}),
		ctx:                ctx,
		cancel:             cancel,
		doneCh:             dst.MakeChan[struct{}](world, 0),
	}
	if cfg.EnableWANLanes {
		t.wanPool = newMultiLanePeerPool(t)
	}

	peerIDs := make([]uint64, 0, len(cfg.Peers))
	for id, addr := range cfg.Peers {
		if id == 0 || addr == "" {
			continue
		}
		peerIDs = append(peerIDs, id)
	}
	sort.Slice(peerIDs, func(i, j int) bool { return peerIDs[i] < peerIDs[j] })
	for _, id := range peerIDs {
		t.AddPeer(id, cfg.Peers[id])
	}

	t.wg.Add(1)
	world.Go(t.acceptLoop)
	return t, nil
}

// Addr returns the listener's bound host:port address.
func (t *TCPTransport) Addr() string {
	return t.addr
}

// MaxFrameBytes returns the configured maximum Raft protobuf payload size.
func (t *TCPTransport) MaxFrameBytes() int {
	return t.maxFrameBytes
}

// BulkPacer returns the transport's RTT-aware bulk bandwidth pacer (non-nil
// when EnableWANLanes or MaxBulkBytesPerSec is configured), allowing callers
// such as P2PRangeStreamServer to share a single node-wide bulk budget.
func (t *TCPTransport) BulkPacer() *BulkPacer {
	return t.bulkPacer
}

// ObserveControlRTT feeds an external ClassControl RTT measurement into the
// transport's BulkPacer for dynamic congestion backoff.
func (t *TCPTransport) ObserveControlRTT(rtt time.Duration) {
	if t.bulkPacer != nil {
		t.bulkPacer.ObserveControlRTT(rtt)
	}
}

// Stats returns a snapshot of transport counters.
func (t *TCPTransport) Stats() TCPTransportStats {
	st := TCPTransportStats{
		Sent:              t.sent.Load(),
		Delivered:         t.delivered.Load(),
		Dropped:           t.dropped.Load(),
		Reconnects:        t.reconnects.Load(),
		DecodeErrors:      t.decodeErrors.Load(),
		ControlSent:       t.controlSent.Load(),
		OLTPSent:          t.oltpSent.Load(),
		BulkSent:          t.bulkSent.Load(),
		ControlDropped:    t.controlDropped.Load(),
		OLTPDropped:       t.oltpDropped.Load(),
		BulkDropped:       t.bulkDropped.Load(),
		ControlEvicted:    t.controlEvicted.Load(),
		ExpressReconnects: t.expressReconnects.Load(),
		BulkReconnects:    t.bulkReconnects.Load(),
	}
	if t.bulkPacer != nil {
		pst := t.bulkPacer.Stats()
		st.BulkPacedBytes = pst.BytesPaced
		st.BulkCongestionEvents = pst.CongestionEvents
	}
	return st
}

// AddPeer registers or replaces the default (unscoped) outbound address for
// remote nodeID. Any previous writer for nodeID is stopped and joined before
// AddPeer returns.
func (t *TCPTransport) AddPeer(nodeID uint64, addr string) {
	t.AddScopedPeer("", nodeID, addr)
}

// AddScopedPeer registers or replaces the outbound address for (groupKey, nodeID).
// When sending for a groupKey, scoped routes take precedence over unscoped
// AddPeer routes. Any previous writer for the same (groupKey, nodeID) is
// stopped and joined before AddScopedPeer returns.
func (t *TCPTransport) isClosed() bool {
	_, _, got := t.doneCh.TryRecv()
	return got
}

func (t *TCPTransport) AddScopedPeer(groupKey string, nodeID uint64, addr string) {
	if nodeID == 0 || addr == "" {
		return
	}
	if t.isClosed() {
		return
	}

	key := handlerKey{groupKey: groupKey, nodeID: nodeID}
	if t.enableWANLanes && t.wanPool != nil {
		t.wanPool.Add(key, addr)
		return
	}
	psCtx, psCancel := dst.WithCancel(t.world, t.ctx)
	ps := &peerSender{
		key:    key,
		addr:   addr,
		ch:     dst.MakeChan[outboundFrame](t.world, t.sendQueueSize),
		ctx:    psCtx,
		cancel: psCancel,
		done:   dst.MakeChan[struct{}](t.world, 0),
	}

	t.mu.Lock()
	if t.isClosed() {
		t.mu.Unlock()
		psCancel()
		return
	}
	old := t.peers[key]
	t.peers[key] = ps
	t.wg.Add(1)
	t.mu.Unlock()

	if old != nil {
		old.stop()
		_, _ = old.done.Recv()
	}
	t.world.Go(func() { t.peerWriteLoop(ps) })
}

// RemovePeer disconnects and stops outbound delivery for the default (unscoped)
// route of nodeID, waiting for the writer goroutine to exit before returning.
func (t *TCPTransport) RemovePeer(nodeID uint64) {
	t.RemoveScopedPeer("", nodeID)
}

// RemoveScopedPeer disconnects and stops outbound delivery for (groupKey, nodeID),
// waiting for the writer goroutine to exit before returning.
func (t *TCPTransport) RemoveScopedPeer(groupKey string, nodeID uint64) {
	key := handlerKey{groupKey: groupKey, nodeID: nodeID}
	if t.enableWANLanes && t.wanPool != nil {
		t.wanPool.Remove(key)
		return
	}
	t.mu.Lock()
	old := t.peers[key]
	delete(t.peers, key)
	t.mu.Unlock()
	if old != nil {
		old.stop()
		_, _ = old.done.Recv()
	}
}

// ScopedTransport returns a safekeeper.Transport view multiplexed under groupKey.
// Multiple partitions and epochs can safely share one TCPTransport listener by
// assigning each Raft group a unique groupKey (e.g., "p1/e1", "p1/e2").
func (t *TCPTransport) ScopedTransport(groupKey string) safekeeper.Transport {
	return &scopedTransport{
		parent:   t,
		groupKey: groupKey,
	}
}

// Register binds nodeID for the default empty groupKey.
func (t *TCPTransport) Register(nodeID uint64, handler safekeeper.MessageHandler) {
	t.registerScoped("", nodeID, handler)
}

// Unregister removes nodeID for the default empty groupKey.
func (t *TCPTransport) Unregister(nodeID uint64) {
	t.unregisterScoped("", nodeID)
}

// Send enqueues msg for non-blocking delivery under the default empty groupKey.
func (t *TCPTransport) Send(ctx context.Context, msg *raftpb.Message) error {
	return t.sendScoped(ctx, "", msg)
}

type scopedTransport struct {
	parent   *TCPTransport
	groupKey string
}

func (s *scopedTransport) Register(nodeID uint64, handler safekeeper.MessageHandler) {
	s.parent.registerScoped(s.groupKey, nodeID, handler)
}

func (s *scopedTransport) Unregister(nodeID uint64) {
	s.parent.unregisterScoped(s.groupKey, nodeID)
}

func (s *scopedTransport) Send(ctx context.Context, msg *raftpb.Message) error {
	return s.parent.sendScoped(ctx, s.groupKey, msg)
}

func (t *TCPTransport) registerScoped(groupKey string, nodeID uint64, handler safekeeper.MessageHandler) {
	t.mu.Lock()
	t.handlers[handlerKey{groupKey: groupKey, nodeID: nodeID}] = handler
	t.mu.Unlock()
}

func (t *TCPTransport) unregisterScoped(groupKey string, nodeID uint64) {
	t.mu.Lock()
	delete(t.handlers, handlerKey{groupKey: groupKey, nodeID: nodeID})
	t.mu.Unlock()
}

func (t *TCPTransport) sendScoped(ctx context.Context, groupKey string, msg *raftpb.Message) error {
	if msg == nil {
		return nil
	}
	t.sent.Add(1)

	if t.isClosed() {
		t.dropped.Add(1)
		return nil
	}

	if t.enableWANLanes && t.wanPool != nil {
		return t.sendScopedWAN(ctx, groupKey, msg)
	}

	t.mu.RLock()
	ps := t.peers[handlerKey{groupKey: groupKey, nodeID: msg.GetTo()}]
	if ps == nil && groupKey != "" {
		ps = t.peers[handlerKey{groupKey: "", nodeID: msg.GetTo()}]
	}
	localHandler := t.handlers[handlerKey{groupKey: groupKey, nodeID: msg.GetTo()}]
	t.mu.RUnlock()

	if ps == nil {
		// Allow local delivery (e.g., self-directed message) if registered locally.
		// Propagate transport shutdown cancellation (t.ctx) into the local handler
		// context so Close() cancels local handlers identically to inbound handlers.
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
		t.dropped.Add(1)
		return nil
	}

	frame, err := encodeFramePooled(groupKey, msg, t.maxFrameBytes)
	if err != nil {
		t.dropped.Add(1)
		return err
	}

	// Strictly non-blocking enqueue; peer.ch is never closed so concurrent Sends
	// never panic even racing with Close() or RemovePeer().
	if ps.ctx.Err() != nil || t.isClosed() {
		frame.release()
		t.dropped.Add(1)
		return nil
	}
	if !ps.ch.TrySend(frame) {
		frame.release()
		t.dropped.Add(1)
	}
	return nil
}

// Close shuts down the listener, cancels inbound handler contexts, closes all
// active inbound connections, and waits for all inbound/outbound goroutines to
// exit cleanly without leaks.
//
// Registered MessageHandlers receive a context cancelled by Close(); handlers
// must honor context cancellation and must not synchronously call Close() from
// within a handler callback.
func (t *TCPTransport) Close() error {
	var closeErr error
	t.closeOnce.Do(func() {
		t.doneCh.Close()
		t.cancel()
		if t.ln != nil {
			closeErr = t.ln.Close()
		}
		if t.wanPool != nil {
			t.wanPool.StopAll()
		}
		t.mu.Lock()
		peerKeys := make([]handlerKey, 0, len(t.peers))
		for k := range t.peers {
			peerKeys = append(peerKeys, k)
		}
		sort.Slice(peerKeys, func(i, j int) bool {
			if peerKeys[i].groupKey != peerKeys[j].groupKey {
				return peerKeys[i].groupKey < peerKeys[j].groupKey
			}
			return peerKeys[i].nodeID < peerKeys[j].nodeID
		})
		for _, k := range peerKeys {
			t.peers[k].stop()
		}
		t.mu.Unlock()

		t.connMu.Lock()
		conns := make([]net.Conn, 0, len(t.conns))
		for c := range t.conns {
			conns = append(conns, c)
		}
		sort.Slice(conns, func(i, j int) bool {
			li, lj := "", ""
			if a := conns[i].LocalAddr(); a != nil {
				li = a.String()
			}
			if a := conns[j].LocalAddr(); a != nil {
				lj = a.String()
			}
			if li != lj {
				return li < lj
			}
			ri, rj := "", ""
			if a := conns[i].RemoteAddr(); a != nil {
				ri = a.String()
			}
			if a := conns[j].RemoteAddr(); a != nil {
				rj = a.String()
			}
			return ri < rj
		})
		for _, c := range conns {
			_ = c.Close()
		}
		t.connMu.Unlock()

		t.wg.Wait()
	})
	return closeErr
}

func (t *TCPTransport) trackConn(c net.Conn) bool {
	t.connMu.Lock()
	defer t.connMu.Unlock()
	if t.isClosed() {
		return false
	}
	t.conns[c] = struct{}{}
	return true
}

func (t *TCPTransport) untrackConn(c net.Conn) {
	t.connMu.Lock()
	delete(t.conns, c)
	t.connMu.Unlock()
}

func (t *TCPTransport) acceptLoop() {
	defer t.wg.Done()
	for {
		conn, err := t.ln.Accept()
		if err != nil {
			if t.isClosed() || errors.Is(err, net.ErrClosed) {
				return
			}
			t.world.Sleep(10 * time.Millisecond)
			continue
		}
		if !t.inboundSem.TrySend(struct{}{}) {
			t.dropped.Add(1)
			_ = conn.Close()
			continue
		}
		if !t.trackConn(conn) {
			_, _ = t.inboundSem.Recv()
			_ = conn.Close()
			return
		}
		t.wg.Add(1)
		t.world.Go(func() { t.handleInboundConn(conn) })
	}
}

// handshakeWithWorld runs tc.HandshakeContext without spawning an untracked
// stdlib context.AfterFunc goroutine when running under a simulated dst.World.
func handshakeWithWorld(w *dst.World, ctx context.Context, tc *tls.Conn) error {
	if !dst.Simulated(w) {
		return tc.HandshakeContext(ctx)
	}
	if ctx.Done() != nil {
		stop := dst.AfterDone(ctx, func() { _ = tc.NetConn().Close() })
		defer stop()
	}
	err := tc.HandshakeContext(context.WithoutCancel(ctx))
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	return err
}

func (t *TCPTransport) handleInboundConn(conn net.Conn) {
	defer t.wg.Done()
	defer func() {
		t.untrackConn(conn)
		_ = conn.Close()
		_, _ = t.inboundSem.Recv()
	}()

	var tlsState *tls.ConnectionState
	if tc, ok := conn.(*tls.Conn); ok {
		hsCtx, hsCancel := dst.WithTimeout(t.world, t.ctx, t.handshakeTimeout)
		err := handshakeWithWorld(t.world, hsCtx, tc)
		hsCancel()
		if err != nil {
			t.dropped.Add(1)
			return
		}
		st := tc.ConnectionState()
		tlsState = &st
	}
	if t.enableWANLanes {
		tuneInboundLaneSocket(conn, t.wanBulkBufBytes)
	}

	br := bufio.NewReaderSize(conn, 64*1024)
	var (
		readScratch    []byte
		lastGroupKey   string
		lastDeadlineAt time.Time
	)
	for {
		if t.readTimeout > 0 {
			if br.Buffered() == 0 {
				now := t.world.Now()
				_ = conn.SetReadDeadline(now.Add(t.readTimeout))
				lastDeadlineAt = now
			} else if now := t.world.Now(); lastDeadlineAt.IsZero() || now.Sub(lastDeadlineAt) >= t.readTimeout/4 {
				_ = conn.SetReadDeadline(now.Add(t.readTimeout))
				lastDeadlineAt = now
			}
		}
		groupKey, msg, err := readFrameWithScratch(br, t.maxFrameBytes, &readScratch, &lastGroupKey)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed) || t.isClosed() {
				return
			}
			if errors.Is(err, ErrCorruptFrame) || errors.Is(err, ErrFrameTooLarge) {
				t.decodeErrors.Add(1)
			}
			return
		}

		if t.authorizer != nil {
			if err := t.authorizer(tlsState, groupKey, msg); err != nil {
				t.dropped.Add(1)
				return
			}
		}

		t.observeHeartbeatRespRTT(groupKey, msg)

		t.mu.RLock()
		handler := t.handlers[handlerKey{groupKey: groupKey, nodeID: msg.GetTo()}]
		t.mu.RUnlock()
		if handler == nil {
			t.dropped.Add(1)
			continue
		}
		t.delivered.Add(1)
		_ = handler(t.ctx, msg)
	}
}

func (t *TCPTransport) dialPeer(ctx context.Context, addr string) (net.Conn, error) {
	dialCtx, cancel := dst.WithTimeout(t.world, ctx, t.dialTimeout)
	defer cancel()
	raw, err := t.world.Net().DialContext(dialCtx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	var cfg *tls.Config
	switch {
	case t.getClientTLSConfig != nil:
		var cerr error
		cfg, cerr = t.getClientTLSConfig(addr)
		if cerr != nil {
			_ = raw.Close()
			return nil, cerr
		}
		if cfg != nil {
			cfg = cfg.Clone()
		}
	case t.clientTLSConfig != nil:
		cfg = t.clientTLSConfig.Clone()
	}
	if cfg != nil {
		if dst.Simulated(t.world) && cfg.Time == nil {
			cfg.Time = t.world.Now
		}
		dialHost := cfg.ServerName
		if dialHost == "" {
			if host, _, herr := net.SplitHostPort(addr); herr == nil {
				cfg.ServerName = host
				dialHost = host
			}
		}
		tc := tls.Client(raw, cfg)
		if err := handshakeWithWorld(t.world, dialCtx, tc); err != nil {
			_ = raw.Close()
			return nil, err
		}
		if dialHost != "" && cfg.InsecureSkipVerify {
			st := tc.ConnectionState()
			if len(st.PeerCertificates) == 0 {
				_ = tc.Close()
				return nil, errors.New("tcp transport: peer presented no TLS certificates")
			}
			if verr := st.PeerCertificates[0].VerifyHostname(dialHost); verr != nil {
				_ = tc.Close()
				return nil, fmt.Errorf("tcp transport: verify peer host %q: %w", dialHost, verr)
			}
		}
		return tc, nil
	}
	return raw, nil
}

func (t *TCPTransport) peerWriteLoop(ps *peerSender) {
	defer t.wg.Done()
	defer ps.done.Close()
	defer ps.closeConn()

	var (
		conn         net.Conn
		backoff      = minReconnectBackoff
		pendingFrame outboundFrame
		coalesceBuf  []byte
	)
	defer func() {
		pendingFrame.release()
		for {
			f, ok, received := ps.ch.TryRecv()
			if !received || !ok {
				break
			}
			f.release()
		}
	}()
	closeConn := func() {
		if conn != nil {
			ps.closeConn()
			conn = nil
		}
	}

	writeAll := func(c net.Conn, data []byte) error {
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

	for {
		// Check cancellation before consuming any queued frame so a stopped
		// writer never starts another dial or write on the old route.
		if t.isClosed() || ps.ctx.Err() != nil {
			return
		}

		var (
			frame outboundFrame
			stop  bool
		)
		if pendingFrame.data != nil {
			frame = pendingFrame
			pendingFrame = outboundFrame{}
		} else {
			dst.Select3(t.world,
				dst.OnRecv(t.doneCh, func(struct{}, bool) { stop = true }),
				dst.OnDone(ps.ctx, func() { stop = true }),
				dst.OnRecv(ps.ch, func(f outboundFrame, ok bool) {
					if !ok {
						stop = true
						return
					}
					frame = f
				}),
			)
			if stop {
				frame.release()
				return
			}
			if ps.ctx.Err() != nil {
				frame.release()
				return
			}
		}

		// Establish connection BEFORE coalescing additional queued frames so a
		// failed dial drops/accounts only the single dequeued frame.
		if conn == nil {
			c, err := t.dialPeer(ps.ctx, ps.addr)
			if err != nil {
				frame.release()
				if ps.ctx.Err() != nil {
					return
				}
				t.dropped.Add(1)
				t.reconnects.Add(1)
				timer := t.world.NewTimer(backoff)
				dst.Select3(t.world,
					dst.OnRecv(timer.C, nil),
					dst.OnDone(ps.ctx, func() {
						timer.Stop()
						stop = true
					}),
					dst.OnRecv(t.doneCh, func(struct{}, bool) {
						timer.Stop()
						stop = true
					}),
				)
				if stop {
					return
				}
				backoff *= 2
				if backoff > maxReconnectBackoff {
					backoff = maxReconnectBackoff
				}
				continue
			}
			if !ps.setConn(c) {
				frame.release()
				return
			}
			conn = c
			backoff = minReconnectBackoff
		}

		// Non-blockingly coalesce already-queued frames into one contiguous
		// write so both plaintext TCP and mTLS 1.3 emit a single write/record
		// per burst. Oversized single frames (> maxCoalesceBytes, up to
		// maxFrameBytes) bypass coalescing and write directly with zero copy.
		frameCount := 1
		totalBytes := len(frame.data)
		payload := frame.data
		chClosed := false
		if totalBytes <= maxCoalesceBytes {
			if cap(coalesceBuf) > maxCoalesceBytes {
				coalesceBuf = nil
			}
			coalesceBuf = coalesceBuf[:0]
			for frameCount < maxCoalesceFrames {
				next, ok, received := ps.ch.TryRecv()
				if !received {
					break
				}
				if !ok {
					next.release()
					if ps.ctx.Err() != nil || t.isClosed() {
						frame.release()
						return
					}
					chClosed = true
					break
				}
				if totalBytes+len(next.data) > maxCoalesceBytes {
					pendingFrame = next
					break
				}
				if frameCount == 1 {
					need := totalBytes + len(next.data)
					if cap(coalesceBuf) < need {
						newCap := cap(coalesceBuf) * 2
						if newCap < need {
							newCap = need
						}
						if newCap > maxCoalesceBytes {
							newCap = maxCoalesceBytes
						}
						coalesceBuf = make([]byte, 0, newCap)
					}
					coalesceBuf = append(coalesceBuf, frame.data...)
					frame.release()
				} else if need := totalBytes + len(next.data); cap(coalesceBuf) < need {
					newCap := cap(coalesceBuf) * 2
					if newCap < need {
						newCap = need
					}
					if newCap > maxCoalesceBytes {
						newCap = maxCoalesceBytes
					}
					grown := make([]byte, len(coalesceBuf), newCap)
					copy(grown, coalesceBuf)
					coalesceBuf = grown
				}
				coalesceBuf = append(coalesceBuf, next.data...)
				totalBytes += len(next.data)
				next.release()
				frameCount++
			}
			if frameCount > 1 {
				payload = coalesceBuf
			}
		}

		if err := writeAll(conn, payload); err != nil {
			closeConn()
			if ps.ctx.Err() != nil {
				frame.release()
				return
			}
			t.reconnects.Add(1)
			// One immediate reconnect attempt for the current batch before dropping.
			c, dialErr := t.dialPeer(ps.ctx, ps.addr)
			if dialErr != nil {
				frame.release()
				if ps.ctx.Err() != nil {
					return
				}
				t.dropped.Add(uint64(frameCount))
			} else {
				if !ps.setConn(c) {
					frame.release()
					return
				}
				conn = c
				if retryErr := writeAll(conn, payload); retryErr != nil {
					closeConn()
					frame.release()
					if ps.ctx.Err() != nil {
						return
					}
					t.dropped.Add(uint64(frameCount))
				}
			}
		}
		frame.release()

		if cap(coalesceBuf) > maxCoalesceBytes {
			coalesceBuf = nil
		} else {
			coalesceBuf = coalesceBuf[:0]
		}
		if chClosed && pendingFrame.data == nil {
			return
		}
	}
}

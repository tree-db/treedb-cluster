package tcp

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"go.etcd.io/raft/v3/raftpb"

	"github.com/tree-db/treedb-cluster/loglet/safekeeper"
)

const (
	defaultSendQueueSize    = 256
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
}

// TCPTransportStats snapshots transport delivery and fault counters.
type TCPTransportStats struct {
	Sent         uint64
	Delivered    uint64
	Dropped      uint64
	Reconnects   uint64
	DecodeErrors uint64
}

type handlerKey struct {
	groupKey string
	nodeID   uint64
}

type peerSender struct {
	key    handlerKey
	addr   string
	ch     chan []byte
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}

	connMu     sync.Mutex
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
	ln               net.Listener
	addr             string
	clientTLSConfig  *tls.Config
	sendQueueSize    int
	dialTimeout      time.Duration
	writeTimeout     time.Duration
	handshakeTimeout time.Duration
	readTimeout      time.Duration
	maxFrameBytes    int
	authorizer       PeerAuthorizer
	inboundSem       chan struct{}

	mu       sync.RWMutex
	handlers map[handlerKey]safekeeper.MessageHandler
	peers    map[handlerKey]*peerSender

	connMu sync.Mutex
	conns  map[net.Conn]struct{}

	ctx       context.Context
	cancel    context.CancelFunc
	doneCh    chan struct{}
	closeOnce sync.Once
	wg        sync.WaitGroup

	sent         atomic.Uint64
	delivered    atomic.Uint64
	dropped      atomic.Uint64
	reconnects   atomic.Uint64
	decodeErrors atomic.Uint64
}

var _ safekeeper.Transport = (*TCPTransport)(nil)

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

	var (
		ln  net.Listener
		err error
	)
	if cfg.TLSConfig != nil {
		ln, err = tls.Listen("tcp", listenAddr, cfg.TLSConfig.Clone())
	} else {
		ln, err = net.Listen("tcp", listenAddr)
	}
	if err != nil {
		return nil, fmt.Errorf("tcp transport: listen %q: %w", listenAddr, err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	t := &TCPTransport{
		ln:               ln,
		addr:             ln.Addr().String(),
		clientTLSConfig:  cfg.ClientTLSConfig,
		sendQueueSize:    sendQueueSize,
		dialTimeout:      dialTimeout,
		writeTimeout:     writeTimeout,
		handshakeTimeout: handshakeTimeout,
		readTimeout:      readTimeout,
		maxFrameBytes:    maxFrameBytes,
		authorizer:       cfg.PeerAuthorizer,
		inboundSem:       make(chan struct{}, maxInboundConns),
		handlers:         make(map[handlerKey]safekeeper.MessageHandler),
		peers:            make(map[handlerKey]*peerSender),
		conns:            make(map[net.Conn]struct{}),
		ctx:              ctx,
		cancel:           cancel,
		doneCh:           make(chan struct{}),
	}

	for id, addr := range cfg.Peers {
		if id == 0 || addr == "" {
			continue
		}
		t.AddPeer(id, addr)
	}

	t.wg.Add(1)
	go t.acceptLoop()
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

// Stats returns a snapshot of transport counters.
func (t *TCPTransport) Stats() TCPTransportStats {
	return TCPTransportStats{
		Sent:         t.sent.Load(),
		Delivered:    t.delivered.Load(),
		Dropped:      t.dropped.Load(),
		Reconnects:   t.reconnects.Load(),
		DecodeErrors: t.decodeErrors.Load(),
	}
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
func (t *TCPTransport) AddScopedPeer(groupKey string, nodeID uint64, addr string) {
	if nodeID == 0 || addr == "" {
		return
	}
	select {
	case <-t.doneCh:
		return
	default:
	}

	key := handlerKey{groupKey: groupKey, nodeID: nodeID}
	psCtx, psCancel := context.WithCancel(t.ctx)
	ps := &peerSender{
		key:    key,
		addr:   addr,
		ch:     make(chan []byte, t.sendQueueSize),
		ctx:    psCtx,
		cancel: psCancel,
		done:   make(chan struct{}),
	}

	t.mu.Lock()
	select {
	case <-t.doneCh:
		t.mu.Unlock()
		psCancel()
		return
	default:
	}
	old := t.peers[key]
	t.peers[key] = ps
	t.wg.Add(1)
	t.mu.Unlock()

	if old != nil {
		old.stop()
		<-old.done
	}
	go t.peerWriteLoop(ps)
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
	t.mu.Lock()
	old := t.peers[key]
	delete(t.peers, key)
	t.mu.Unlock()
	if old != nil {
		old.stop()
		<-old.done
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

	select {
	case <-t.doneCh:
		t.dropped.Add(1)
		return nil
	default:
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
			localCtx, cancel := context.WithCancel(t.ctx)
			var stopAfter func() bool
			if ctx != nil && ctx.Done() != nil {
				stopAfter = context.AfterFunc(ctx, cancel)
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

	frame, err := encodeFrame(groupKey, msg, t.maxFrameBytes)
	if err != nil {
		t.dropped.Add(1)
		return err
	}

	// Strictly non-blocking enqueue; peer.ch is never closed so concurrent Sends
	// never panic even racing with Close() or RemovePeer().
	select {
	case <-ps.ctx.Done():
		t.dropped.Add(1)
		return nil
	case <-t.doneCh:
		t.dropped.Add(1)
		return nil
	default:
	}
	select {
	case ps.ch <- frame:
		return nil
	case <-ps.ctx.Done():
		t.dropped.Add(1)
		return nil
	case <-t.doneCh:
		t.dropped.Add(1)
		return nil
	default:
		t.dropped.Add(1)
		return nil
	}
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
		close(t.doneCh)
		t.cancel()
		if t.ln != nil {
			closeErr = t.ln.Close()
		}
		t.mu.Lock()
		for _, ps := range t.peers {
			ps.stop()
		}
		t.mu.Unlock()

		t.connMu.Lock()
		for c := range t.conns {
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
	select {
	case <-t.doneCh:
		return false
	default:
		t.conns[c] = struct{}{}
		return true
	}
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
			select {
			case <-t.doneCh:
				return
			default:
				if errors.Is(err, net.ErrClosed) {
					return
				}
				time.Sleep(10 * time.Millisecond)
				continue
			}
		}
		select {
		case t.inboundSem <- struct{}{}:
		default:
			t.dropped.Add(1)
			_ = conn.Close()
			continue
		}
		if !t.trackConn(conn) {
			<-t.inboundSem
			_ = conn.Close()
			return
		}
		t.wg.Add(1)
		go t.handleInboundConn(conn)
	}
}

func (t *TCPTransport) handleInboundConn(conn net.Conn) {
	defer t.wg.Done()
	defer func() {
		t.untrackConn(conn)
		_ = conn.Close()
		<-t.inboundSem
	}()

	var tlsState *tls.ConnectionState
	if tc, ok := conn.(*tls.Conn); ok {
		hsCtx, hsCancel := context.WithTimeout(t.ctx, t.handshakeTimeout)
		err := tc.HandshakeContext(hsCtx)
		hsCancel()
		if err != nil {
			t.dropped.Add(1)
			return
		}
		st := tc.ConnectionState()
		tlsState = &st
	}

	br := bufio.NewReaderSize(conn, 64*1024)
	for {
		if t.readTimeout > 0 {
			_ = conn.SetReadDeadline(time.Now().Add(t.readTimeout))
		}
		groupKey, msg, err := readFrame(br, t.maxFrameBytes)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed) {
				return
			}
			select {
			case <-t.doneCh:
				return
			default:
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
	dialer := &net.Dialer{Timeout: t.dialTimeout}
	if t.clientTLSConfig != nil {
		td := &tls.Dialer{
			NetDialer: dialer,
			Config:    t.clientTLSConfig.Clone(),
		}
		return td.DialContext(ctx, "tcp", addr)
	}
	return dialer.DialContext(ctx, "tcp", addr)
}

func (t *TCPTransport) peerWriteLoop(ps *peerSender) {
	defer t.wg.Done()
	defer close(ps.done)
	defer ps.closeConn()

	var (
		conn    net.Conn
		backoff = minReconnectBackoff
	)
	closeConn := func() {
		if conn != nil {
			ps.closeConn()
			conn = nil
		}
	}

	writeAll := func(c net.Conn, data []byte) error {
		if t.writeTimeout > 0 {
			_ = c.SetWriteDeadline(time.Now().Add(t.writeTimeout))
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
		select {
		case <-t.doneCh:
			return
		case <-ps.ctx.Done():
			return
		default:
		}

		select {
		case <-t.doneCh:
			return
		case <-ps.ctx.Done():
			return
		case frame := <-ps.ch:
			if ps.ctx.Err() != nil {
				return
			}
			if conn == nil {
				c, err := t.dialPeer(ps.ctx, ps.addr)
				if err != nil {
					if ps.ctx.Err() != nil {
						return
					}
					t.dropped.Add(1)
					t.reconnects.Add(1)
					timer := time.NewTimer(backoff)
					select {
					case <-timer.C:
					case <-ps.ctx.Done():
						timer.Stop()
						return
					case <-t.doneCh:
						timer.Stop()
						return
					}
					backoff *= 2
					if backoff > maxReconnectBackoff {
						backoff = maxReconnectBackoff
					}
					continue
				}
				if !ps.setConn(c) {
					return
				}
				conn = c
				backoff = minReconnectBackoff
			}

			if err := writeAll(conn, frame); err != nil {
				closeConn()
				if ps.ctx.Err() != nil {
					return
				}
				t.reconnects.Add(1)
				// One immediate reconnect attempt for the current frame before dropping.
				c, dialErr := t.dialPeer(ps.ctx, ps.addr)
				if dialErr != nil {
					if ps.ctx.Err() != nil {
						return
					}
					t.dropped.Add(1)
					continue
				}
				if !ps.setConn(c) {
					return
				}
				conn = c
				if retryErr := writeAll(conn, frame); retryErr != nil {
					closeConn()
					t.dropped.Add(1)
				}
			}
		}
	}
}

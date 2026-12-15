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
	defaultSendQueueSize = 256
	defaultDialTimeout   = 2 * time.Second
	defaultWriteTimeout  = 5 * time.Second
	minReconnectBackoff  = 20 * time.Millisecond
	maxReconnectBackoff  = 250 * time.Millisecond
)

// TCPConfig configures a multi-host framed TCP/TLS Raft transport.
type TCPConfig struct {
	// ListenAddr is the TCP address to bind (e.g., "127.0.0.1:0" or ":7400").
	ListenAddr string
	// TLSConfig, when non-nil, wraps the inbound listener with TLS.
	TLSConfig *tls.Config
	// ClientTLSConfig, when non-nil, wraps outbound peer connections with TLS.
	ClientTLSConfig *tls.Config
	// Peers maps remote Raft node IDs to their TCP host:port addresses.
	Peers map[uint64]string
	// SendQueueSize bounds buffered outbound frames per peer. Full queues drop
	// frames non-blockingly so Raft workers never stall or deadlock.
	SendQueueSize int
	// DialTimeout bounds outbound peer TCP dial attempts.
	DialTimeout time.Duration
	// WriteTimeout bounds each outbound frame write.
	WriteTimeout time.Duration
	// MaxFrameBytes bounds the encoded protobuf payload length per frame.
	MaxFrameBytes int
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
	nodeID uint64
	addr   string
	ch     chan []byte
	stopCh chan struct{}
	once   sync.Once
}

func (p *peerSender) stop() {
	p.once.Do(func() {
		close(p.stopCh)
	})
}

// TCPTransport implements safekeeper.Transport over persistent framed TCP/TLS
// connections and supports multiplexing multiple Raft groups (partitions and
// epochs) over one listener via ScopedTransport(groupKey).
type TCPTransport struct {
	ln              net.Listener
	addr            string
	clientTLSConfig *tls.Config
	sendQueueSize   int
	dialTimeout     time.Duration
	writeTimeout    time.Duration
	maxFrameBytes   int

	mu       sync.RWMutex
	handlers map[handlerKey]safekeeper.MessageHandler
	peers    map[uint64]*peerSender

	connMu sync.Mutex
	conns  map[net.Conn]struct{}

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

	t := &TCPTransport{
		ln:              ln,
		addr:            ln.Addr().String(),
		clientTLSConfig: cfg.ClientTLSConfig,
		sendQueueSize:   sendQueueSize,
		dialTimeout:     dialTimeout,
		writeTimeout:    writeTimeout,
		maxFrameBytes:   maxFrameBytes,
		handlers:        make(map[handlerKey]safekeeper.MessageHandler),
		peers:           make(map[uint64]*peerSender),
		conns:           make(map[net.Conn]struct{}),
		doneCh:          make(chan struct{}),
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

// AddPeer registers or replaces the outbound address for remote nodeID.
func (t *TCPTransport) AddPeer(nodeID uint64, addr string) {
	if nodeID == 0 || addr == "" {
		return
	}
	select {
	case <-t.doneCh:
		return
	default:
	}

	ps := &peerSender{
		nodeID: nodeID,
		addr:   addr,
		ch:     make(chan []byte, t.sendQueueSize),
		stopCh: make(chan struct{}),
	}

	t.mu.Lock()
	select {
	case <-t.doneCh:
		t.mu.Unlock()
		return
	default:
	}
	old := t.peers[nodeID]
	t.peers[nodeID] = ps
	t.wg.Add(1)
	t.mu.Unlock()

	if old != nil {
		old.stop()
	}
	go t.peerWriteLoop(ps)
}

// RemovePeer disconnects and stops outbound delivery for nodeID.
func (t *TCPTransport) RemovePeer(nodeID uint64) {
	t.mu.Lock()
	old := t.peers[nodeID]
	delete(t.peers, nodeID)
	t.mu.Unlock()
	if old != nil {
		old.stop()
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
	ps := t.peers[msg.GetTo()]
	localHandler := t.handlers[handlerKey{groupKey: groupKey, nodeID: msg.GetTo()}]
	t.mu.RUnlock()

	if ps == nil {
		// Allow local delivery (e.g., self-directed message) if registered locally.
		if localHandler != nil {
			t.delivered.Add(1)
			return localHandler(ctx, msg)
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
	case ps.ch <- frame:
		return nil
	case <-ps.stopCh:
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

// Close shuts down the listener, all active inbound connections, and all
// outbound peer writer goroutines cleanly without goroutine leaks.
func (t *TCPTransport) Close() error {
	var closeErr error
	t.closeOnce.Do(func() {
		close(t.doneCh)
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
		if !t.trackConn(conn) {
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
	}()

	br := bufio.NewReaderSize(conn, 64*1024)
	for {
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

		t.mu.RLock()
		handler := t.handlers[handlerKey{groupKey: groupKey, nodeID: msg.GetTo()}]
		t.mu.RUnlock()
		if handler == nil {
			t.dropped.Add(1)
			continue
		}
		t.delivered.Add(1)
		_ = handler(context.Background(), msg)
	}
}

func (t *TCPTransport) dialPeer(addr string) (net.Conn, error) {
	dialer := &net.Dialer{Timeout: t.dialTimeout}
	if t.clientTLSConfig != nil {
		return tls.DialWithDialer(dialer, "tcp", addr, t.clientTLSConfig.Clone())
	}
	return dialer.Dial("tcp", addr)
}

func (t *TCPTransport) peerWriteLoop(ps *peerSender) {
	defer t.wg.Done()

	var (
		conn    net.Conn
		backoff = minReconnectBackoff
	)
	closeConn := func() {
		if conn != nil {
			_ = conn.Close()
			conn = nil
		}
	}
	defer closeConn()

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
		select {
		case <-t.doneCh:
			return
		case <-ps.stopCh:
			return
		case frame := <-ps.ch:
			if conn == nil {
				c, err := t.dialPeer(ps.addr)
				if err != nil {
					t.dropped.Add(1)
					t.reconnects.Add(1)
					timer := time.NewTimer(backoff)
					select {
					case <-timer.C:
					case <-ps.stopCh:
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
				conn = c
				backoff = minReconnectBackoff
			}

			if err := writeAll(conn, frame); err != nil {
				closeConn()
				t.reconnects.Add(1)
				// One immediate reconnect attempt for the current frame before dropping.
				c, dialErr := t.dialPeer(ps.addr)
				if dialErr != nil {
					t.dropped.Add(1)
					continue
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

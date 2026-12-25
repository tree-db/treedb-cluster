package tcp

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	treedb "treedb.dev"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/transport/tlsconfig"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

const (
	rangeWireMagic       = "TDRS"
	rangeWireVersion     = byte(1)
	rangeWireHeaderBytes = 4 + 1 + 1 + 2 + 4 // magic(4) + ver(1) + type(1) + flags(2) + payloadLen(4)
	rangeWireCRCBytes    = 4

	// RangeFrameRequest is sent by the client to request a range snapshot cut.
	RangeFrameRequest byte = 1
	// RangeFrameHeader is sent by the server with verified range metadata before data chunks.
	RangeFrameHeader byte = 2
	// RangeFrameData carries a bounded chunk of replication.ExportRangeSnapshotCutStream bytes.
	RangeFrameData byte = 3
	// RangeFrameEOF terminates a verified stream with total bytes, final RangeEpoch, and stream CRC32C.
	RangeFrameEOF byte = 4
	// RangeFrameError aborts a stream with a structured fencing or transport error code.
	RangeFrameError byte = 5

	// DefaultRangeStreamChunkBytes is the default payload size per RangeFrameData packet (256 KiB).
	DefaultRangeStreamChunkBytes = 256 << 10
	// DefaultRangeStreamMaxFrameBytes caps any single frame payload (4 MiB).
	DefaultRangeStreamMaxFrameBytes = 4 << 20
	// DefaultRangeStreamMaxConcurrent bounds concurrent inbound stream handlers on a server.
	DefaultRangeStreamMaxConcurrent = 32

	defaultRangeDialTimeout      = 5 * time.Second
	defaultRangeHandshakeTimeout = 5 * time.Second
	defaultRangeReadTimeout      = 30 * time.Second
	defaultRangeWriteTimeout     = 30 * time.Second
)

var (
	// ErrRangeEpochMismatch indicates a RangeEpoch fence mismatch before or during streaming.
	ErrRangeEpochMismatch = errors.New("tcp range stream: range epoch mismatch")
	// ErrRangeNotFound indicates the requested range is not hosted by the peer.
	ErrRangeNotFound = errors.New("tcp range stream: range not found")
	// ErrRangeBoundsMismatch indicates the peer's [StartKey, EndKey) bounds differ from requested.
	ErrRangeBoundsMismatch = errors.New("tcp range stream: range bounds mismatch")
	// ErrRangeStreamAborted indicates the TCP range stream was interrupted or aborted before EOF.
	ErrRangeStreamAborted = errors.New("tcp range stream: stream aborted")
)

// RangeSnapshotMeta describes a locally hosted range available for P2P TCP streaming.
type RangeSnapshotMeta struct {
	PartitionID string
	Bounds      replication.RangeBounds
	RangeEpoch  uint64
	Watermark   replication.Watermark
}

// RangeSnapshotProvider resolves locally hosted ranges and streams their
// point-in-time replication.ExportRangeSnapshotCutStream bytes.
type RangeSnapshotProvider interface {
	RangeSnapshotMeta(partitionID string) (RangeSnapshotMeta, error)
	ExportRangeSnapshot(ctx context.Context, partitionID string, w io.Writer) (replication.RangeSnapshotStats, error)
}

// RangeStreamRequest is the client->server request payload in RangeFrameRequest.
type RangeStreamRequest struct {
	PartitionID string `json:"partition_id"`
	StartKey    []byte `json:"start_key,omitempty"`
	EndKey      []byte `json:"end_key,omitempty"`
	RangeEpoch  uint64 `json:"range_epoch,omitempty"`
	MaxEpoch    uint64 `json:"max_epoch,omitempty"`
}

// RangeStreamHeader is the server->client response header in RangeFrameHeader.
type RangeStreamHeader struct {
	PartitionID string                `json:"partition_id"`
	StartKey    []byte                `json:"start_key,omitempty"`
	EndKey      []byte                `json:"end_key,omitempty"`
	RangeEpoch  uint64                `json:"range_epoch"`
	Watermark   replication.Watermark `json:"watermark"`
}

type rangeStreamEOFPayload struct {
	TotalBytes      uint64 `json:"total_bytes"`
	FinalRangeEpoch uint64 `json:"final_range_epoch"`
	StreamCRC32C    uint32 `json:"stream_crc32c"`
}

type rangeStreamErrorPayload struct {
	Code             string `json:"code"`
	Message          string `json:"message"`
	ActualRangeEpoch uint64 `json:"actual_range_epoch,omitempty"`
}

// P2PRangeStreamServerConfig configures a framed TCP/mTLS peer-to-peer range
// snapshot streaming server.
type P2PRangeStreamServerConfig struct {
	ListenAddr           string
	Provider             RangeSnapshotProvider
	ChunkBytes           int
	MaxFrameBytes        int
	MaxConcurrentStreams int
	HandshakeTimeout     time.Duration
	ReadTimeout          time.Duration
	WriteTimeout         time.Duration
	TLSConfig            *tls.Config
	AllowedClientRoles   []tlsconfig.Role
	World                *dst.World
	// BulkPacer optionally paces outbound RangeFrameData chunks using a shared
	// RTT-aware ClassBulk token bucket (e.g. from TCPTransport.BulkPacer()).
	BulkPacer *BulkPacer
	// MaxBulkBytesPerSec creates a dedicated BulkPacer when BulkPacer is nil
	// and > 0, capping outbound range snapshot throughput.
	MaxBulkBytesPerSec int64
	// BeforeFrameWrite is an optional hook invoked immediately before each
	// outbound frame is written to conn (used by deterministic fault-injection
	// tests to trigger mid-stream resets or concurrent RangeEpoch bumps).
	BeforeFrameWrite func(frameIdx int, frameType byte, conn net.Conn) error
}

// P2PRangeStreamServer serves per-range [StartKey, EndKey) snapshot cuts over
// framed TCP/mTLS connections with per-frame CRC32C checksums, bounded chunks,
// TCP backpressure, and RangeEpoch fencing.
type P2PRangeStreamServer struct {
	world            *dst.World
	provider         RangeSnapshotProvider
	ln               net.Listener
	addr             string
	chunkBytes       int
	maxFrameBytes    int
	handshakeTimeout time.Duration
	readTimeout      time.Duration
	writeTimeout     time.Duration
	allowedRoles     []tlsconfig.Role
	bulkPacer        *BulkPacer
	beforeFrameWrite func(frameIdx int, frameType byte, conn net.Conn) error
	sem              dst.Chan[struct{}]

	ctx       context.Context
	cancel    context.CancelFunc
	closeOnce dst.Once
	wg        dst.WaitGroup

	connMu        dst.Mutex
	conns         map[net.Conn]struct{}
	streamsServed atomic.Uint64
}

// NewP2PRangeStreamServer binds a framed TCP/mTLS listener and starts serving
// P2P range snapshot requests.
func NewP2PRangeStreamServer(cfg P2PRangeStreamServerConfig) (*P2PRangeStreamServer, error) {
	if cfg.Provider == nil {
		return nil, errors.New("tcp range stream server: provider is nil")
	}
	if err := validateServerTLSConfig(cfg.TLSConfig); err != nil {
		return nil, fmt.Errorf("tcp range stream server: %w", err)
	}
	if len(cfg.AllowedClientRoles) > 0 && cfg.TLSConfig == nil {
		return nil, errors.New("tcp range stream server: AllowedClientRoles requires TLSConfig")
	}
	listenAddr := cfg.ListenAddr
	if listenAddr == "" {
		listenAddr = "127.0.0.1:0"
	}
	maxFrameBytes := cfg.MaxFrameBytes
	if maxFrameBytes <= 0 {
		maxFrameBytes = DefaultRangeStreamMaxFrameBytes
	}
	chunkBytes := cfg.ChunkBytes
	if chunkBytes <= 0 {
		chunkBytes = DefaultRangeStreamChunkBytes
	}
	if chunkBytes > maxFrameBytes {
		chunkBytes = maxFrameBytes
	}
	maxConcurrent := cfg.MaxConcurrentStreams
	if maxConcurrent <= 0 {
		maxConcurrent = DefaultRangeStreamMaxConcurrent
	}
	handshakeTimeout := cfg.HandshakeTimeout
	if handshakeTimeout <= 0 {
		handshakeTimeout = defaultRangeHandshakeTimeout
	}
	readTimeout := cfg.ReadTimeout
	if readTimeout <= 0 {
		readTimeout = defaultRangeReadTimeout
	}
	writeTimeout := cfg.WriteTimeout
	if writeTimeout <= 0 {
		writeTimeout = defaultRangeWriteTimeout
	}

	world := dst.Or(cfg.World)
	bulkPacer := cfg.BulkPacer
	if bulkPacer == nil && cfg.MaxBulkBytesPerSec > 0 {
		bulkPacer = NewBulkPacer(BulkPacerConfig{
			MaxBytesPerSec: cfg.MaxBulkBytesPerSec,
			World:          world,
		})
	}
	if cfg.ChunkBytes <= 0 && bulkPacer != nil {
		chunkBytes = bulkPacer.ChunkSize()
		if chunkBytes > maxFrameBytes {
			chunkBytes = maxFrameBytes
		}
	}
	ln, err := world.Net().Listen("tcp", listenAddr)
	if err == nil && cfg.TLSConfig != nil {
		srvCfg := cfg.TLSConfig.Clone()
		if dst.Simulated(world) {
			if srvCfg.Time == nil {
				srvCfg.Time = world.Now
			}
			if origGetConfig := srvCfg.GetConfigForClient; origGetConfig != nil {
				srvCfg.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
					selected, cerr := origGetConfig(hello)
					if cerr != nil || selected == nil {
						return selected, cerr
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
		return nil, fmt.Errorf("tcp range stream server: listen %q: %w", listenAddr, err)
	}

	ctx, cancel := dst.WithCancel(world, context.Background())
	s := &P2PRangeStreamServer{
		world:            world,
		provider:         cfg.Provider,
		ln:               ln,
		addr:             ln.Addr().String(),
		chunkBytes:       chunkBytes,
		maxFrameBytes:    maxFrameBytes,
		handshakeTimeout: handshakeTimeout,
		readTimeout:      readTimeout,
		writeTimeout:     writeTimeout,
		allowedRoles:     append([]tlsconfig.Role(nil), cfg.AllowedClientRoles...),
		bulkPacer:        bulkPacer,
		beforeFrameWrite: cfg.BeforeFrameWrite,
		sem:              dst.MakeChan[struct{}](world, maxConcurrent),
		ctx:              ctx,
		cancel:           cancel,
		conns:            make(map[net.Conn]struct{}),
	}

	s.wg.Add(1)
	world.Go(func() {
		defer s.wg.Done()
		s.acceptLoop()
	})
	return s, nil
}

// Addr returns the listener's bound host:port address.
func (s *P2PRangeStreamServer) Addr() string {
	return s.addr
}

// StreamsServed returns the number of range snapshot streams successfully
// completed (EOF emitted) by this server.
func (s *P2PRangeStreamServer) StreamsServed() uint64 {
	return s.streamsServed.Load()
}

// Close shuts down the listener, closes active stream connections, and waits
// for all handlers to exit cleanly.
func (s *P2PRangeStreamServer) Close() error {
	var closeErr error
	s.closeOnce.Do(func() {
		s.cancel()
		closeErr = s.ln.Close()
		s.connMu.Lock()
		for c := range s.conns {
			_ = c.Close()
		}
		s.connMu.Unlock()
		s.wg.Wait()
	})
	return closeErr
}

func (s *P2PRangeStreamServer) trackConn(c net.Conn) bool {
	s.connMu.Lock()
	defer s.connMu.Unlock()
	if s.ctx.Err() != nil {
		return false
	}
	s.conns[c] = struct{}{}
	return true
}

func (s *P2PRangeStreamServer) untrackConn(c net.Conn) {
	s.connMu.Lock()
	delete(s.conns, c)
	s.connMu.Unlock()
}

func (s *P2PRangeStreamServer) acceptLoop() {
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			if s.ctx.Err() != nil {
				return
			}
			continue
		}
		if !s.sem.TrySend(struct{}{}) {
			_ = conn.Close()
			continue
		}
		if !s.trackConn(conn) {
			_, _, _ = s.sem.TryRecv()
			_ = conn.Close()
			continue
		}
		s.wg.Add(1)
		s.world.Go(func() {
			defer s.wg.Done()
			defer func() { _, _, _ = s.sem.TryRecv() }()
			defer s.untrackConn(conn)
			defer func() { _ = conn.Close() }()
			s.handleConn(conn)
		})
	}
}

func (s *P2PRangeStreamServer) handleConn(conn net.Conn) {
	if tc, ok := conn.(*tls.Conn); ok {
		hsCtx, hsCancel := dst.WithTimeout(s.world, s.ctx, s.handshakeTimeout)
		err := handshakeWithWorld(s.world, hsCtx, tc)
		hsCancel()
		if err != nil {
			return
		}
		if len(s.allowedRoles) > 0 {
			st := tc.ConnectionState()
			if _, err := tlsconfig.AuthorizeConnectionState(&st, s.allowedRoles...); err != nil {
				return
			}
		}
	}

	br := bufio.NewReaderSize(conn, 64<<10)
	bw := bufio.NewWriterSize(conn, 64<<10)
	frameIdx := 0

	writeFrame := func(frameType byte, payload []byte) error {
		if s.beforeFrameWrite != nil {
			if err := s.beforeFrameWrite(frameIdx, frameType, conn); err != nil {
				return err
			}
		}
		frameIdx++
		if s.writeTimeout > 0 {
			_ = conn.SetWriteDeadline(s.world.Now().Add(s.writeTimeout))
		}
		if err := writeRangeFrame(bw, frameType, payload, s.maxFrameBytes); err != nil {
			return err
		}
		return bw.Flush()
	}

	sendErr := func(code, msg string, actualEpoch uint64) {
		raw, _ := json.Marshal(rangeStreamErrorPayload{
			Code:             code,
			Message:          msg,
			ActualRangeEpoch: actualEpoch,
		})
		_ = writeFrame(RangeFrameError, raw)
	}

	if s.readTimeout > 0 {
		_ = conn.SetReadDeadline(s.world.Now().Add(s.readTimeout))
	}
	fType, reqPayload, err := readRangeFrame(br, s.maxFrameBytes)
	if err != nil {
		return
	}
	if fType != RangeFrameRequest {
		sendErr("invalid_request", fmt.Sprintf("expected request frame, got %d", fType), 0)
		return
	}
	var req RangeStreamRequest
	if err := json.Unmarshal(reqPayload, &req); err != nil {
		sendErr("invalid_request", fmt.Sprintf("decode request: %v", err), 0)
		return
	}
	if strings.TrimSpace(req.PartitionID) == "" {
		sendErr("invalid_request", "partition_id is empty", 0)
		return
	}

	meta, err := s.provider.RangeSnapshotMeta(req.PartitionID)
	if err != nil {
		if errors.Is(err, ErrRangeNotFound) {
			sendErr("not_found", err.Error(), 0)
		} else {
			sendErr("internal", err.Error(), 0)
		}
		return
	}
	if req.RangeEpoch > 0 && meta.RangeEpoch != req.RangeEpoch {
		sendErr("epoch_mismatch",
			fmt.Sprintf("requested range epoch %d != actual %d", req.RangeEpoch, meta.RangeEpoch),
			meta.RangeEpoch)
		return
	}
	if !bytes.Equal(req.StartKey, meta.Bounds.StartKey) || !bytes.Equal(req.EndKey, meta.Bounds.EndKey) {
		sendErr("bounds_mismatch",
			fmt.Sprintf("requested bounds [%x,%x) != actual [%x,%x)", req.StartKey, req.EndKey, meta.Bounds.StartKey, meta.Bounds.EndKey),
			meta.RangeEpoch)
		return
	}
	if req.MaxEpoch > 0 && meta.Watermark.Epoch > req.MaxEpoch {
		sendErr("epoch_mismatch",
			fmt.Sprintf("source consensus epoch %d > requested max epoch %d", meta.Watermark.Epoch, req.MaxEpoch),
			meta.RangeEpoch)
		return
	}

	hdrBytes, err := json.Marshal(RangeStreamHeader{
		PartitionID: meta.PartitionID,
		StartKey:    meta.Bounds.StartKey,
		EndKey:      meta.Bounds.EndKey,
		RangeEpoch:  meta.RangeEpoch,
		Watermark:   meta.Watermark,
	})
	if err != nil {
		sendErr("internal", err.Error(), meta.RangeEpoch)
		return
	}
	if err := writeFrame(RangeFrameHeader, hdrBytes); err != nil {
		return
	}

	cw := &rangeChunkFrameWriter{
		chunkBytes: s.chunkBytes,
		buf:        make([]byte, 0, s.chunkBytes),
		crc:        crc32.New(castagnoliTable),
		startEpoch: meta.RangeEpoch,
		partID:     req.PartitionID,
		provider:   s.provider,
		writeData: func(chunk []byte) error {
			if s.bulkPacer != nil {
				if err := s.bulkPacer.Wait(s.ctx, len(chunk)); err != nil {
					return err
				}
			}
			return writeFrame(RangeFrameData, chunk)
		},
	}

	exportStats, exportErr := s.provider.ExportRangeSnapshot(s.ctx, req.PartitionID, cw)
	if exportErr != nil {
		if errors.Is(exportErr, ErrRangeEpochMismatch) {
			curEpoch := meta.RangeEpoch
			if curMeta, merr := s.provider.RangeSnapshotMeta(req.PartitionID); merr == nil {
				curEpoch = curMeta.RangeEpoch
			}
			sendErr("epoch_mismatch", exportErr.Error(), curEpoch)
		} else {
			sendErr("internal", exportErr.Error(), meta.RangeEpoch)
		}
		return
	}
	if err := cw.Flush(); err != nil {
		if errors.Is(err, ErrRangeEpochMismatch) {
			curEpoch := meta.RangeEpoch
			if curMeta, merr := s.provider.RangeSnapshotMeta(req.PartitionID); merr == nil {
				curEpoch = curMeta.RangeEpoch
			}
			sendErr("epoch_mismatch", err.Error(), curEpoch)
		}
		return
	}

	// Enforce MaxEpoch, PartitionID, and Bounds consistently against the
	// actually exported snapshot watermark before emitting RangeFrameEOF so
	// header metadata and exported bytes can never drift past req.MaxEpoch.
	if req.MaxEpoch > 0 && exportStats.Watermark.Epoch > req.MaxEpoch {
		sendErr("epoch_mismatch",
			fmt.Sprintf("exported consensus epoch %d > requested max epoch %d", exportStats.Watermark.Epoch, req.MaxEpoch),
			meta.RangeEpoch)
		return
	}
	if exportStats.Watermark.PartitionID != "" && exportStats.Watermark.PartitionID != req.PartitionID {
		sendErr("internal",
			fmt.Sprintf("exported partition %q != requested %q", exportStats.Watermark.PartitionID, req.PartitionID),
			meta.RangeEpoch)
		return
	}
	if !bytes.Equal(exportStats.Bounds.StartKey, req.StartKey) || !bytes.Equal(exportStats.Bounds.EndKey, req.EndKey) {
		sendErr("bounds_mismatch",
			fmt.Sprintf("exported bounds [%x,%x) != requested [%x,%x)", exportStats.Bounds.StartKey, exportStats.Bounds.EndKey, req.StartKey, req.EndKey),
			meta.RangeEpoch)
		return
	}

	// Final RangeEpoch fence check immediately before emitting RangeFrameEOF.
	postMeta, err := s.provider.RangeSnapshotMeta(req.PartitionID)
	if err != nil {
		sendErr("internal", err.Error(), meta.RangeEpoch)
		return
	}
	if postMeta.RangeEpoch != meta.RangeEpoch {
		sendErr("epoch_mismatch",
			fmt.Sprintf("range epoch changed during stream (%d -> %d)", meta.RangeEpoch, postMeta.RangeEpoch),
			postMeta.RangeEpoch)
		return
	}

	eofBytes, err := json.Marshal(rangeStreamEOFPayload{
		TotalBytes:      cw.totalBytes,
		FinalRangeEpoch: meta.RangeEpoch,
		StreamCRC32C:    cw.crc.Sum32(),
	})
	if err != nil {
		return
	}
	if err := writeFrame(RangeFrameEOF, eofBytes); err == nil {
		s.streamsServed.Add(1)
	}
}

type rangeChunkFrameWriter struct {
	chunkBytes int
	buf        []byte
	crc        hash.Hash32
	totalBytes uint64
	startEpoch uint64
	partID     string
	provider   RangeSnapshotProvider
	writeData  func(chunk []byte) error
}

func (w *rangeChunkFrameWriter) checkEpoch() error {
	if w.startEpoch == 0 {
		return nil
	}
	meta, err := w.provider.RangeSnapshotMeta(w.partID)
	if err != nil {
		return err
	}
	if meta.RangeEpoch != w.startEpoch {
		return fmt.Errorf("%w: sender epoch changed mid-stream (%d -> %d)", ErrRangeEpochMismatch, w.startEpoch, meta.RangeEpoch)
	}
	return nil
}

func (w *rangeChunkFrameWriter) Write(p []byte) (int, error) {
	written := 0
	for len(p) > 0 {
		avail := w.chunkBytes - len(w.buf)
		if avail <= 0 {
			if err := w.Flush(); err != nil {
				return written, err
			}
			avail = w.chunkBytes
		}
		take := len(p)
		if take > avail {
			take = avail
		}
		w.buf = append(w.buf, p[:take]...)
		p = p[take:]
		written += take
		if len(w.buf) >= w.chunkBytes {
			if err := w.Flush(); err != nil {
				return written, err
			}
		}
	}
	return written, nil
}

func (w *rangeChunkFrameWriter) Flush() error {
	if len(w.buf) == 0 {
		return nil
	}
	if err := w.checkEpoch(); err != nil {
		return err
	}
	if err := w.writeData(w.buf); err != nil {
		return err
	}
	_, _ = w.crc.Write(w.buf)
	w.totalBytes += uint64(len(w.buf))
	w.buf = w.buf[:0]
	return nil
}

// P2PRangeStreamClientConfig configures a framed TCP/mTLS range snapshot client.
type P2PRangeStreamClientConfig struct {
	PeerAddrs          []string
	TLSConfig          *tls.Config
	CertBundle         *tlsconfig.DynamicCertBundle
	TLSClientOpts      tlsconfig.ClientOptions
	GetClientTLSConfig func(addr string) (*tls.Config, error)
	DialTimeout        time.Duration
	ReadTimeout        time.Duration
	WriteTimeout       time.Duration
	MaxFrameBytes      int
	World              *dst.World
	// CheckLocalEpoch optionally returns the receiver's current local RangeEpoch
	// right before EOF commit; if it differs from the requested RangeEpoch, the
	// stream aborts with ErrRangeEpochMismatch before any keys are written.
	CheckLocalEpoch func() uint64
}

// P2PRangeStreamClient streams verified range snapshot cuts over framed TCP/mTLS
// from healthy peers and implements virtuallog.RangeSnapshotSource.
type P2PRangeStreamClient struct {
	world              *dst.World
	mu                 sync.RWMutex
	peerAddrs          []string
	tlsConfig          *tls.Config
	certBundle         *tlsconfig.DynamicCertBundle
	tlsClientOpts      tlsconfig.ClientOptions
	getClientTLSConfig func(addr string) (*tls.Config, error)
	dialTimeout        time.Duration
	readTimeout        time.Duration
	writeTimeout       time.Duration
	maxFrameBytes      int
	checkLocalEpoch    func() uint64
}

var _ virtuallog.RangeSnapshotSource = (*P2PRangeStreamClient)(nil)

// NewP2PRangeStreamClient constructs a P2PRangeStreamClient.
func NewP2PRangeStreamClient(cfg P2PRangeStreamClientConfig) *P2PRangeStreamClient {
	dialTimeout := cfg.DialTimeout
	if dialTimeout <= 0 {
		dialTimeout = defaultRangeDialTimeout
	}
	readTimeout := cfg.ReadTimeout
	if readTimeout <= 0 {
		readTimeout = defaultRangeReadTimeout
	}
	writeTimeout := cfg.WriteTimeout
	if writeTimeout <= 0 {
		writeTimeout = defaultRangeWriteTimeout
	}
	maxFrameBytes := cfg.MaxFrameBytes
	if maxFrameBytes <= 0 {
		maxFrameBytes = DefaultRangeStreamMaxFrameBytes
	}
	var tlsCfg *tls.Config
	if cfg.TLSConfig != nil {
		tlsCfg = cfg.TLSConfig.Clone()
	}
	addrs := make([]string, 0, len(cfg.PeerAddrs))
	for _, a := range cfg.PeerAddrs {
		if trimmed := strings.TrimSpace(a); trimmed != "" {
			addrs = append(addrs, trimmed)
		}
	}
	return &P2PRangeStreamClient{
		world:              dst.Or(cfg.World),
		peerAddrs:          addrs,
		tlsConfig:          tlsCfg,
		certBundle:         cfg.CertBundle,
		tlsClientOpts:      cfg.TLSClientOpts,
		getClientTLSConfig: cfg.GetClientTLSConfig,
		dialTimeout:        dialTimeout,
		readTimeout:        readTimeout,
		writeTimeout:       writeTimeout,
		maxFrameBytes:      maxFrameBytes,
		checkLocalEpoch:    cfg.CheckLocalEpoch,
	}
}

// SetPeerAddrs atomically replaces the peer P2P stream addresses used by
// StreamRangeSnapshot failover.
func (c *P2PRangeStreamClient) SetPeerAddrs(addrs []string) {
	clean := make([]string, 0, len(addrs))
	for _, a := range addrs {
		if trimmed := strings.TrimSpace(a); trimmed != "" {
			clean = append(clean, trimmed)
		}
	}
	c.mu.Lock()
	c.peerAddrs = clean
	c.mu.Unlock()
}

func (c *P2PRangeStreamClient) snapshotPeerAddrs() []string {
	c.mu.RLock()
	out := append([]string(nil), c.peerAddrs...)
	c.mu.RUnlock()
	return out
}

func (c *P2PRangeStreamClient) dial(ctx context.Context, addr string) (net.Conn, error) {
	dialCtx, cancel := dst.WithTimeout(c.world, ctx, c.dialTimeout)
	defer cancel()

	if c.certBundle != nil && !dst.Simulated(c.world) {
		return c.certBundle.DialTLSContext(c.dialTimeout, c.tlsClientOpts)(dialCtx, "tcp", addr)
	}

	rawConn, err := c.world.Net().DialContext(dialCtx, "tcp", addr)
	if err != nil {
		return nil, err
	}

	var clientTLS *tls.Config
	switch {
	case c.certBundle != nil:
		clientTLS, err = c.certBundle.ClientTLSConfigForAddr(addr, c.tlsClientOpts)
		if err != nil {
			_ = rawConn.Close()
			return nil, err
		}
	case c.getClientTLSConfig != nil:
		clientTLS, err = c.getClientTLSConfig(addr)
		if err != nil {
			_ = rawConn.Close()
			return nil, err
		}
	case c.tlsConfig != nil:
		clientTLS = c.tlsConfig.Clone()
	}

	if clientTLS == nil {
		return rawConn, nil
	}
	if dst.Simulated(c.world) && clientTLS.Time == nil {
		clientTLS.Time = c.world.Now
	}
	if clientTLS.ServerName == "" {
		if host, _, herr := net.SplitHostPort(addr); herr == nil {
			clientTLS.ServerName = host
		}
	}
	tc := tls.Client(rawConn, clientTLS)
	if err := handshakeWithWorld(c.world, dialCtx, tc); err != nil {
		_ = rawConn.Close()
		return nil, err
	}
	return tc, nil
}

// FetchAndInstall connects to addr, requests req, streams and checksum-verifies
// all chunks, fences RangeEpoch (both sender-side and receiver-side via
// checkLocalEpoch), and atomically installs [StartKey, EndKey) into db via
// replication.InstallRangeSnapshotCutStream.
func (c *P2PRangeStreamClient) FetchAndInstall(
	ctx context.Context,
	addr string,
	req RangeStreamRequest,
	db *treedb.DB,
	opts replication.RangeSnapshotCutOptions,
	checkLocalEpoch func() uint64,
) (replication.RangeSnapshotStats, error) {
	var stats replication.RangeSnapshotStats
	err := c.streamFromPeer(ctx, addr, req, replication.Watermark{}, checkLocalEpoch, func(r io.Reader) error {
		st, ierr := replication.InstallRangeSnapshotCutStream(ctx, db, r, opts)
		if ierr != nil {
			return ierr
		}
		stats = st
		return nil
	})
	if err != nil {
		return replication.RangeSnapshotStats{}, err
	}
	return stats, nil
}

// StreamRangeSnapshot implements virtuallog.RangeSnapshotSource, trying
// configured PeerAddrs until a healthy peer streams and verifies the requested
// range snapshot cut.
func (c *P2PRangeStreamClient) StreamRangeSnapshot(
	ctx context.Context,
	req virtuallog.RangeSnapshotRequest,
	installFn func(r io.Reader) error,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if installFn == nil {
		return fmt.Errorf("%w: installFn is nil", virtuallog.ErrInvalidConfig)
	}
	addrs := c.snapshotPeerAddrs()
	if len(addrs) == 0 {
		return fmt.Errorf("%w: no peer range stream addresses configured", ErrRangeStreamAborted)
	}

	wireReq := RangeStreamRequest{
		PartitionID: req.PartitionID,
		StartKey:    req.Bounds.StartKey,
		EndKey:      req.Bounds.EndKey,
		RangeEpoch:  req.RangeEpoch,
		MaxEpoch:    req.MaxEpoch,
	}

	var lastErr error
	for _, addr := range addrs {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := c.streamFromPeer(ctx, addr, wireReq, req.MinWatermark, c.checkLocalEpoch, installFn)
		if err == nil {
			return nil
		}
		// Never silently retry structural fencing errors across peers.
		if errors.Is(err, ErrRangeEpochMismatch) || errors.Is(err, ErrRangeBoundsMismatch) || ctx.Err() != nil {
			return err
		}
		lastErr = err
	}
	return lastErr
}

func (c *P2PRangeStreamClient) streamFromPeer(
	ctx context.Context,
	addr string,
	req RangeStreamRequest,
	minWM replication.Watermark,
	checkLocalEpoch func() uint64,
	installFn func(r io.Reader) error,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if strings.TrimSpace(addr) == "" {
		return fmt.Errorf("%w: peer address is empty", ErrRangeStreamAborted)
	}
	if checkLocalEpoch != nil && req.RangeEpoch > 0 {
		if cur := checkLocalEpoch(); cur != req.RangeEpoch {
			return fmt.Errorf("%w: local range epoch %d != requested %d", ErrRangeEpochMismatch, cur, req.RangeEpoch)
		}
	}

	conn, err := c.dial(ctx, addr)
	if err != nil {
		return fmt.Errorf("tcp range stream dial %s: %w", addr, err)
	}
	defer func() { _ = conn.Close() }()

	// Cancel blocked reads promptly on ctx.Done().
	stopCancel := make(chan struct{})
	doneCancel := make(chan struct{})
	if ctx.Done() != nil && !dst.Simulated(c.world) {
		go func() {
			defer close(doneCancel)
			select {
			case <-ctx.Done():
				_ = conn.SetDeadline(time.Now())
				_ = conn.Close()
			case <-stopCancel:
			}
		}()
		defer func() {
			close(stopCancel)
			<-doneCancel
		}()
	}

	reqBytes, err := json.Marshal(req)
	if err != nil {
		return fmt.Errorf("tcp range stream marshal request: %w", err)
	}
	if c.writeTimeout > 0 {
		_ = conn.SetWriteDeadline(c.world.Now().Add(c.writeTimeout))
	}
	bw := bufio.NewWriterSize(conn, 4096)
	if err := writeRangeFrame(bw, RangeFrameRequest, reqBytes, c.maxFrameBytes); err != nil {
		return fmt.Errorf("%w: write request: %v", ErrRangeStreamAborted, err)
	}
	if err := bw.Flush(); err != nil {
		return fmt.Errorf("%w: flush request: %v", ErrRangeStreamAborted, err)
	}

	br := bufio.NewReaderSize(conn, 64<<10)
	if c.readTimeout > 0 {
		_ = conn.SetReadDeadline(c.world.Now().Add(c.readTimeout))
	}
	fType, payload, err := readRangeFrame(br, c.maxFrameBytes)
	if err != nil {
		return fmt.Errorf("%w: read header frame: %v", ErrRangeStreamAborted, err)
	}
	if fType == RangeFrameError {
		return decodeRangeErrorFrame(payload)
	}
	if fType != RangeFrameHeader {
		return fmt.Errorf("%w: expected header frame, got %d", ErrCorruptFrame, fType)
	}

	var hdr RangeStreamHeader
	if err := json.Unmarshal(payload, &hdr); err != nil {
		return fmt.Errorf("%w: decode header frame: %v", ErrCorruptFrame, err)
	}
	if hdr.PartitionID != req.PartitionID {
		return fmt.Errorf("%w: response partition %q != requested %q", ErrCorruptFrame, hdr.PartitionID, req.PartitionID)
	}
	if !bytes.Equal(hdr.StartKey, req.StartKey) || !bytes.Equal(hdr.EndKey, req.EndKey) {
		return fmt.Errorf("%w: response bounds [%x,%x) != requested [%x,%x)",
			ErrRangeBoundsMismatch, hdr.StartKey, hdr.EndKey, req.StartKey, req.EndKey)
	}
	if req.RangeEpoch > 0 && hdr.RangeEpoch != req.RangeEpoch {
		return fmt.Errorf("%w: response range epoch %d != requested %d", ErrRangeEpochMismatch, hdr.RangeEpoch, req.RangeEpoch)
	}
	if req.MaxEpoch > 0 && hdr.Watermark.Epoch > req.MaxEpoch {
		return fmt.Errorf("%w: response consensus epoch %d > max epoch %d", ErrRangeEpochMismatch, hdr.Watermark.Epoch, req.MaxEpoch)
	}
	if minWM.Index > 0 {
		ahead := hdr.Watermark.Epoch > minWM.Epoch || (hdr.Watermark.Epoch == minWM.Epoch && hdr.Watermark.Index > minWM.Index)
		if !ahead {
			return fmt.Errorf("%w: peer range snapshot watermark %+v is not ahead of local watermark %+v",
				virtuallog.ErrWALPruned, hdr.Watermark, minWM)
		}
	}

	expectedEpoch := req.RangeEpoch
	if expectedEpoch == 0 {
		expectedEpoch = hdr.RangeEpoch
	}
	reader := &rangeStreamReader{
		world:           c.world,
		conn:            conn,
		br:              br,
		readTimeout:     c.readTimeout,
		maxFrameBytes:   c.maxFrameBytes,
		expectedEpoch:   expectedEpoch,
		checkLocalEpoch: checkLocalEpoch,
		crc:             crc32.New(castagnoliTable),
	}

	installErr := installFn(reader)
	// Preserve concrete fencing/transport error recorded by reader over
	// downstream generic ErrCorruptEnvelope wrappers from InstallRangeSnapshotCutStream.
	if reader.stickyErr != nil && !errors.Is(reader.stickyErr, io.EOF) {
		return reader.stickyErr
	}
	return installErr
}

type rangeStreamReader struct {
	world           *dst.World
	conn            net.Conn
	br              *bufio.Reader
	readTimeout     time.Duration
	maxFrameBytes   int
	expectedEpoch   uint64
	checkLocalEpoch func() uint64
	crc             hash.Hash32
	totalBytes      uint64
	buf             []byte
	eofVerified     bool
	stickyErr       error
}

func (r *rangeStreamReader) Read(p []byte) (int, error) {
	if len(r.buf) > 0 {
		n := copy(p, r.buf)
		r.buf = r.buf[n:]
		return n, nil
	}
	if r.stickyErr != nil {
		return 0, r.stickyErr
	}
	if r.eofVerified {
		return 0, io.EOF
	}

	for {
		if r.readTimeout > 0 {
			_ = r.conn.SetReadDeadline(r.world.Now().Add(r.readTimeout))
		}
		fType, payload, err := readRangeFrame(r.br, r.maxFrameBytes)
		if err != nil {
			wrapped := fmt.Errorf("%w: %w", ErrRangeStreamAborted, err)
			if errors.Is(err, io.EOF) {
				wrapped = fmt.Errorf("%w: %w", ErrRangeStreamAborted, io.ErrUnexpectedEOF)
			}
			r.stickyErr = wrapped
			return 0, wrapped
		}
		switch fType {
		case RangeFrameData:
			if len(payload) == 0 {
				continue
			}
			_, _ = r.crc.Write(payload)
			r.totalBytes += uint64(len(payload))
			n := copy(p, payload)
			if n < len(payload) {
				r.buf = payload[n:]
			}
			return n, nil

		case RangeFrameError:
			ferr := decodeRangeErrorFrame(payload)
			r.stickyErr = ferr
			return 0, ferr

		case RangeFrameEOF:
			var eof rangeStreamEOFPayload
			if err := json.Unmarshal(payload, &eof); err != nil {
				ferr := fmt.Errorf("%w: decode EOF frame: %v", ErrCorruptFrame, err)
				r.stickyErr = ferr
				return 0, ferr
			}
			if eof.TotalBytes != r.totalBytes {
				ferr := fmt.Errorf("%w: EOF byte count mismatch (got %d want %d)", ErrCorruptFrame, r.totalBytes, eof.TotalBytes)
				r.stickyErr = ferr
				return 0, ferr
			}
			if gotCRC := r.crc.Sum32(); eof.StreamCRC32C != gotCRC {
				ferr := fmt.Errorf("%w: EOF stream crc32c mismatch (got 0x%08x want 0x%08x)", ErrCorruptFrame, gotCRC, eof.StreamCRC32C)
				r.stickyErr = ferr
				return 0, ferr
			}
			if r.expectedEpoch > 0 && eof.FinalRangeEpoch != r.expectedEpoch {
				ferr := fmt.Errorf("%w: EOF final epoch %d != expected %d", ErrRangeEpochMismatch, eof.FinalRangeEpoch, r.expectedEpoch)
				r.stickyErr = ferr
				return 0, ferr
			}
			// Receiver-side concurrent RangeEpoch fence immediately before signaling EOF
			// so InstallRangeSnapshotCutStream aborts with ZERO keys written to SharedDB!
			if r.checkLocalEpoch != nil && r.expectedEpoch > 0 {
				if cur := r.checkLocalEpoch(); cur != r.expectedEpoch {
					ferr := fmt.Errorf("%w: local range epoch bumped mid-stream (%d -> %d)", ErrRangeEpochMismatch, r.expectedEpoch, cur)
					r.stickyErr = ferr
					return 0, ferr
				}
			}
			r.eofVerified = true
			return 0, io.EOF

		default:
			ferr := fmt.Errorf("%w: unexpected range stream frame type %d", ErrCorruptFrame, fType)
			r.stickyErr = ferr
			return 0, ferr
		}
	}
}

func decodeRangeErrorFrame(payload []byte) error {
	var ep rangeStreamErrorPayload
	if err := json.Unmarshal(payload, &ep); err != nil {
		return fmt.Errorf("%w: decode error frame: %v", ErrCorruptFrame, err)
	}
	switch ep.Code {
	case "epoch_mismatch":
		return fmt.Errorf("%w: %s (actual_epoch=%d)", ErrRangeEpochMismatch, ep.Message, ep.ActualRangeEpoch)
	case "not_found":
		return fmt.Errorf("%w: %s", ErrRangeNotFound, ep.Message)
	case "bounds_mismatch":
		return fmt.Errorf("%w: %s", ErrRangeBoundsMismatch, ep.Message)
	default:
		return fmt.Errorf("%w: %s: %s", ErrRangeStreamAborted, ep.Code, ep.Message)
	}
}

func writeRangeFrame(w io.Writer, frameType byte, payload []byte, maxFrameBytes int) error {
	if maxFrameBytes <= 0 {
		maxFrameBytes = DefaultRangeStreamMaxFrameBytes
	}
	if len(payload) > maxFrameBytes {
		return fmt.Errorf("%w: range stream payload length %d > %d", ErrFrameTooLarge, len(payload), maxFrameBytes)
	}
	var hdr [rangeWireHeaderBytes]byte
	copy(hdr[0:4], rangeWireMagic)
	hdr[4] = rangeWireVersion
	hdr[5] = frameType
	binary.BigEndian.PutUint16(hdr[6:8], 0)
	binary.BigEndian.PutUint32(hdr[8:12], uint32(len(payload)))

	h := crc32.New(castagnoliTable)
	_, _ = h.Write(hdr[:])
	if len(payload) > 0 {
		_, _ = h.Write(payload)
	}
	var crcBuf [rangeWireCRCBytes]byte
	binary.BigEndian.PutUint32(crcBuf[:], h.Sum32())

	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	if len(payload) > 0 {
		if _, err := w.Write(payload); err != nil {
			return err
		}
	}
	_, err := w.Write(crcBuf[:])
	return err
}

func readRangeFrame(r io.Reader, maxFrameBytes int) (byte, []byte, error) {
	if maxFrameBytes <= 0 {
		maxFrameBytes = DefaultRangeStreamMaxFrameBytes
	}
	var hdr [rangeWireHeaderBytes]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return 0, nil, err
	}
	if string(hdr[0:4]) != rangeWireMagic {
		return 0, nil, fmt.Errorf("%w: invalid range stream magic %q", ErrCorruptFrame, hdr[0:4])
	}
	if hdr[4] != rangeWireVersion {
		return 0, nil, fmt.Errorf("%w: unsupported range stream version %d", ErrCorruptFrame, hdr[4])
	}
	frameType := hdr[5]
	payloadLen := int(binary.BigEndian.Uint32(hdr[8:12]))
	if payloadLen < 0 || payloadLen > maxFrameBytes {
		return 0, nil, fmt.Errorf("%w: range stream payload length %d > %d", ErrFrameTooLarge, payloadLen, maxFrameBytes)
	}

	buf := make([]byte, payloadLen+rangeWireCRCBytes)
	if _, err := io.ReadFull(r, buf); err != nil {
		return 0, nil, err
	}
	payload := buf[:payloadLen]
	wantCRC := binary.BigEndian.Uint32(buf[payloadLen:])
	h := crc32.New(castagnoliTable)
	_, _ = h.Write(hdr[:])
	if len(payload) > 0 {
		_, _ = h.Write(payload)
	}
	if gotCRC := h.Sum32(); gotCRC != wantCRC {
		return 0, nil, fmt.Errorf("%w: range stream frame crc32c mismatch (got 0x%08x want 0x%08x)", ErrCorruptFrame, gotCRC, wantCRC)
	}
	return frameType, payload, nil
}

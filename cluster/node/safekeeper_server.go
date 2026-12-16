package node

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"treedb.dev/replication"

	"github.com/tree-db/treedb-cluster/loglet/safekeeper"
	"github.com/tree-db/treedb-cluster/transport/tcp"
	"github.com/tree-db/treedb-cluster/virtuallog"
)

const (
	errCodeEpochSealed     = "epoch_sealed"
	errCodeFenced          = "fenced"
	errCodeStaleEpoch      = "stale_epoch"
	errCodeReadOnlyReplica = "read_only_replica"
	errCodeInvalidRequest  = "invalid_request"
	errCodeClosed          = "closed"
	errCodeTimeout         = "timeout"
	errCodeInternal        = "internal"

	defaultReadRangeLimit = 256
	maxReadRangeLimit     = 4096
)

type apiErrorResponse struct {
	Code  string `json:"code"`
	Error string `json:"error"`
}

type safekeeperAppendRequest struct {
	Version        uint8                 `json:"version,omitempty"`
	Watermark      replication.Watermark `json:"watermark,omitempty"`
	IdempotencyKey string                `json:"idempotency_key,omitempty"`
	Payload        []byte                `json:"payload"`
}

type safekeeperWatermarkResponse struct {
	Watermark replication.Watermark `json:"watermark"`
}

type safekeeperSealResponse struct {
	LastIndex uint64 `json:"last_index"`
}

type safekeeperRecordJSON struct {
	Watermark      replication.Watermark `json:"watermark"`
	IdempotencyKey string                `json:"idempotency_key,omitempty"`
	Payload        []byte                `json:"payload,omitempty"`
	RawEnvelope    []byte                `json:"raw_envelope,omitempty"`
}

type safekeeperReadResponse struct {
	Records []safekeeperRecordJSON `json:"records"`
}

// SafekeeperStatus describes the local status of a (partition, epoch) Raft group
// hosted by a SafekeeperServer.
type SafekeeperStatus struct {
	NodeID      uint64   `json:"node_id"`
	PartitionID string   `json:"partition_id"`
	Epoch       uint64   `json:"epoch"`
	LeaderID    uint64   `json:"leader_id"`
	NodeIDs     []uint64 `json:"node_ids"`
	LiveNodeIDs []uint64 `json:"live_node_ids"`
}

type logletKey struct {
	partition string
	epoch     uint64
}

type logletEntry struct {
	ready  chan struct{}
	loglet *safekeeper.Loglet
	err    error
}

// SafekeeperServer is a standalone disaggregated Raft WAL daemon (Mode B)
// hosting on-demand (partition, epoch) safekeeper.Loglet instances backed by
// DiskWALStore and a groupKey-multiplexed TCPTransport.
type SafekeeperServer struct {
	cfg        SafekeeperServerConfig
	transport  *tcp.TCPTransport
	httpLn     net.Listener
	httpSrv    *http.Server
	baseCtx    context.Context
	baseCancel context.CancelFunc

	mu      sync.Mutex
	closed  bool
	entries map[logletKey]*logletEntry

	closeOnce sync.Once
	closeErr  error
}

// NewSafekeeperServer starts a standalone SafekeeperServer listening on
// cfg.RaftAddr (TCP Raft) and cfg.HTTPAddr (HTTP/JSON API).
func NewSafekeeperServer(cfg SafekeeperServerConfig) (*SafekeeperServer, error) {
	normCfg, err := cfg.withDefaultsAndValidate()
	if err != nil {
		return nil, err
	}
	walRoot := filepath.Join(normCfg.DataDir, "wal")
	if err := os.MkdirAll(walRoot, 0o755); err != nil {
		return nil, fmt.Errorf("safekeeper server: create wal root %q: %w", walRoot, err)
	}

	transport, err := tcp.NewTCPTransport(tcp.TCPConfig{
		ListenAddr: normCfg.RaftAddr,
		Peers:      filterRemotePeers(normCfg.NodeID, normCfg.Peers),
	})
	if err != nil {
		return nil, fmt.Errorf("safekeeper server: start tcp transport: %w", err)
	}

	httpLn, err := net.Listen("tcp", normCfg.HTTPAddr)
	if err != nil {
		_ = transport.Close()
		return nil, fmt.Errorf("safekeeper server: listen http %q: %w", normCfg.HTTPAddr, err)
	}

	baseCtx, baseCancel := context.WithCancel(context.Background())
	s := &SafekeeperServer{
		cfg:        normCfg,
		transport:  transport,
		httpLn:     httpLn,
		baseCtx:    baseCtx,
		baseCancel: baseCancel,
		entries:    make(map[logletKey]*logletEntry),
	}

	if err := s.reopenPersistedLoglets(); err != nil {
		baseCancel()
		_ = httpLn.Close()
		s.closeAllLoglets()
		_ = transport.Close()
		return nil, err
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", s.handleHealthz)
	mux.HandleFunc("/v1/safekeeper/", s.handleSafekeeper)

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hasEncodedPathTraversal(r.URL.RawPath) {
			writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, "invalid encoded path characters")
			return
		}
		mux.ServeHTTP(w, r)
	})

	s.httpSrv = &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: normCfg.ReadHeaderTimeout,
		BaseContext:       func(net.Listener) context.Context { return baseCtx },
	}

	go func() {
		_ = s.httpSrv.Serve(httpLn)
	}()

	return s, nil
}

// HTTPAddr returns the bound HTTP listener address (host:port).
func (s *SafekeeperServer) HTTPAddr() string {
	return s.httpLn.Addr().String()
}

// HTTPURL returns the base HTTP URL of the server.
func (s *SafekeeperServer) HTTPURL() string {
	return "http://" + s.HTTPAddr()
}

// RaftAddr returns the bound TCP Raft transport address (host:port).
func (s *SafekeeperServer) RaftAddr() string {
	return s.transport.Addr()
}

// Close gracefully shuts down the HTTP server, closes all hosted safekeeper
// loglets, and closes the underlying TCPTransport.
func (s *SafekeeperServer) Close(ctx context.Context) error {
	if ctx == nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
	}
	s.closeOnce.Do(func() {
		s.baseCancel()
		if s.httpSrv != nil {
			if err := s.httpSrv.Shutdown(ctx); err != nil {
				s.closeErr = err
				_ = s.httpSrv.Close()
			}
		}
		s.closeAllLoglets()
		if s.transport != nil {
			if err := s.transport.Close(); err != nil && s.closeErr == nil {
				s.closeErr = err
			}
		}
	})
	return s.closeErr
}

func (s *SafekeeperServer) closeAllLoglets() {
	s.mu.Lock()
	s.closed = true
	entries := make([]*logletEntry, 0, len(s.entries))
	for k, e := range s.entries {
		entries = append(entries, e)
		delete(s.entries, k)
	}
	s.mu.Unlock()

	for _, e := range entries {
		<-e.ready
		if e.loglet != nil {
			_ = e.loglet.Close()
		}
	}
}

func (s *SafekeeperServer) reopenPersistedLoglets() error {
	walRoot := filepath.Join(s.cfg.DataDir, "wal")
	partDirs, err := os.ReadDir(walRoot)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("safekeeper server: scan wal root %q: %w", walRoot, err)
	}
	for _, pEntry := range partDirs {
		if !pEntry.IsDir() {
			continue
		}
		partition := pEntry.Name()
		if err := ValidatePartitionID(partition); err != nil {
			continue
		}
		epochDirs, err := os.ReadDir(filepath.Join(walRoot, partition))
		if err != nil {
			return fmt.Errorf("safekeeper server: scan partition wal dir %q: %w", partition, err)
		}
		for _, eEntry := range epochDirs {
			if !eEntry.IsDir() {
				continue
			}
			name := eEntry.Name()
			if !strings.HasPrefix(name, "e") {
				continue
			}
			epoch, parseErr := strconv.ParseUint(strings.TrimPrefix(name, "e"), 10, 64)
			if parseErr != nil || epoch == 0 || fmt.Sprintf("e%d", epoch) != name {
				continue
			}
			if _, err := s.getOrCreateLoglet(partition, epoch); err != nil {
				return fmt.Errorf("safekeeper server: reopen (%s, epoch %d): %w", partition, epoch, err)
			}
		}
	}
	return nil
}

func (s *SafekeeperServer) getOrCreateLoglet(partition string, epoch uint64) (*safekeeper.Loglet, error) {
	if err := ValidatePartitionID(partition); err != nil {
		return nil, err
	}
	if epoch == 0 {
		return nil, fmt.Errorf("%w: epoch must be >= 1", virtuallog.ErrInvalidConfig)
	}
	key := logletKey{partition: partition, epoch: epoch}

	for {
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return nil, virtuallog.ErrClosed
		}
		if existing, ok := s.entries[key]; ok {
			s.mu.Unlock()
			<-existing.ready
			if existing.err != nil {
				return nil, existing.err
			}
			return existing.loglet, nil
		}
		entry := &logletEntry{ready: make(chan struct{})}
		s.entries[key] = entry
		s.mu.Unlock()

		loglet, err := s.openLoglet(partition, epoch)

		s.mu.Lock()
		if err != nil {
			entry.err = err
			if s.entries[key] == entry {
				delete(s.entries, key)
			}
			close(entry.ready)
			s.mu.Unlock()
			return nil, err
		}
		if s.closed {
			entry.err = virtuallog.ErrClosed
			if s.entries[key] == entry {
				delete(s.entries, key)
			}
			close(entry.ready)
			s.mu.Unlock()
			_ = loglet.Close()
			return nil, virtuallog.ErrClosed
		}
		entry.loglet = loglet
		close(entry.ready)
		s.mu.Unlock()
		return loglet, nil
	}
}

func (s *SafekeeperServer) openLoglet(partition string, epoch uint64) (*safekeeper.Loglet, error) {
	walRoot := filepath.Join(s.cfg.DataDir, "wal")
	walDir := filepath.Join(walRoot, partition, fmt.Sprintf("e%d", epoch))
	rel, err := filepath.Rel(walRoot, walDir)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return nil, fmt.Errorf("%w: wal path escapes root", virtuallog.ErrInvalidConfig)
	}

	diskWAL, err := safekeeper.OpenDiskWALStore(walDir, safekeeper.DiskWALOptions{
		DisableSync: s.cfg.DisableWALSync,
	})
	if err != nil {
		return nil, fmt.Errorf("open disk wal %q: %w", walDir, err)
	}

	groupKey := fmt.Sprintf("%s/e%d", partition, epoch)
	sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:   partition,
		Epoch:         epoch,
		NodeIDs:       s.cfg.NodeIDs,
		LocalNodeID:   s.cfg.NodeID,
		TickInterval:  s.cfg.TickInterval,
		ElectionTick:  s.cfg.ElectionTick,
		HeartbeatTick: s.cfg.HeartbeatTick,
		Transport:     s.transport.ScopedTransport(groupKey),
		WALFactory: func(uint64) safekeeper.WALStore {
			return diskWAL
		},
	})
	if err != nil {
		_ = diskWAL.Close()
		return nil, err
	}
	return sk, nil
}

func (s *SafekeeperServer) handleHealthz(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":    "ok",
		"node_id":   s.cfg.NodeID,
		"raft_addr": s.RaftAddr(),
	})
}

func (s *SafekeeperServer) handleSafekeeper(w http.ResponseWriter, r *http.Request) {
	partition, epoch, action, err := parseSafekeeperPath(r.URL.Path, r.URL.RawPath)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, err.Error())
		return
	}

	sk, err := s.getOrCreateLoglet(partition, epoch)
	if err != nil {
		writeMappedError(w, err)
		return
	}

	ctx := r.Context()
	switch action {
	case "append":
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
			return
		}
		var req safekeeperAppendRequest
		if err := decodeJSONBody(w, r, s.cfg.MaxBodyBytes, &req); err != nil {
			writeBodyDecodeError(w, err)
			return
		}
		ver := req.Version
		if ver == 0 {
			ver = replication.EnvelopeVersionV1
		}
		wm := req.Watermark
		if wm.PartitionID == "" {
			wm.PartitionID = partition
		} else if wm.PartitionID != partition {
			writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, fmt.Sprintf("watermark partition %q != path partition %q", wm.PartitionID, partition))
			return
		}
		if wm.Epoch == 0 {
			wm.Epoch = epoch
		} else if wm.Epoch != epoch {
			writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, fmt.Sprintf("watermark epoch %d != path epoch %d", wm.Epoch, epoch))
			return
		}
		env := replication.CommandEnvelope{
			Version:        ver,
			Watermark:      wm,
			IdempotencyKey: req.IdempotencyKey,
			Payload:        req.Payload,
		}
		committedWM, err := sk.Append(ctx, env)
		if err != nil {
			writeMappedError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, safekeeperWatermarkResponse{Watermark: committedWM})

	case "read":
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
			return
		}
		q := r.URL.Query()
		var from uint64 = 1
		if rawFrom := strings.TrimSpace(q.Get("from")); rawFrom != "" {
			v, parseErr := strconv.ParseUint(rawFrom, 10, 64)
			if parseErr != nil {
				writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, fmt.Sprintf("invalid from parameter %q", rawFrom))
				return
			}
			from = v
		}
		limit := defaultReadRangeLimit
		if rawLimit := strings.TrimSpace(q.Get("limit")); rawLimit != "" {
			v, parseErr := strconv.Atoi(rawLimit)
			if parseErr != nil || v <= 0 {
				writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, fmt.Sprintf("invalid limit parameter %q", rawLimit))
				return
			}
			if v > maxReadRangeLimit {
				v = maxReadRangeLimit
			}
			limit = v
		}
		recs, err := sk.ReadRange(ctx, from, limit)
		if err != nil {
			writeMappedError(w, err)
			return
		}
		rawResp, err := encodePaginatedReadResponse(recs, s.cfg.MaxReadResponseBytes)
		if err != nil {
			writeAPIError(w, http.StatusInternalServerError, errCodeInternal, err.Error())
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(rawResp)

	case "seal":
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
			return
		}
		lastIdx, err := sk.Seal(ctx)
		if err != nil {
			writeMappedError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, safekeeperSealResponse{LastIndex: lastIdx})

	case "watermark":
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
			return
		}
		wm, err := sk.Watermark(ctx)
		if err != nil {
			writeMappedError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, safekeeperWatermarkResponse{Watermark: wm})

	case "linearizable-watermark":
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
			return
		}
		wm, err := sk.LinearizableWatermark(ctx)
		if err != nil {
			writeMappedError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, safekeeperWatermarkResponse{Watermark: wm})

	case "status":
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
			return
		}
		writeJSON(w, http.StatusOK, SafekeeperStatus{
			NodeID:      s.cfg.NodeID,
			PartitionID: partition,
			Epoch:       epoch,
			LeaderID:    sk.LeaderID(),
			NodeIDs:     sk.NodeIDs(),
			LiveNodeIDs: sk.LiveNodeIDs(),
		})

	default:
		writeAPIError(w, http.StatusNotFound, errCodeInvalidRequest, fmt.Sprintf("unknown safekeeper action %q", action))
	}
}

func hasEncodedPathTraversal(rawPath string) bool {
	if rawPath == "" {
		return false
	}
	lowerRaw := strings.ToLower(rawPath)
	return strings.Contains(lowerRaw, "%2f") || strings.Contains(lowerRaw, "%5c") || strings.Contains(lowerRaw, "%00") || strings.Contains(lowerRaw, "..")
}

func parseSafekeeperPath(urlPath, rawPath string) (partition string, epoch uint64, action string, err error) {
	const prefix = "/v1/safekeeper/"
	if hasEncodedPathTraversal(rawPath) {
		return "", 0, "", errors.New("invalid encoded path characters")
	}
	if !strings.HasPrefix(urlPath, prefix) {
		return "", 0, "", errors.New("invalid safekeeper path")
	}
	rest := strings.TrimPrefix(urlPath, prefix)
	parts := strings.Split(rest, "/")
	if len(parts) != 3 {
		return "", 0, "", errors.New("expected /v1/safekeeper/{partition}/{epoch}/{action}")
	}
	partition = parts[0]
	if err := ValidatePartitionID(partition); err != nil {
		return "", 0, "", err
	}
	epochStr := parts[1]
	epoch, parseErr := strconv.ParseUint(epochStr, 10, 64)
	if parseErr != nil || epoch == 0 || strconv.FormatUint(epoch, 10) != epochStr {
		return "", 0, "", fmt.Errorf("invalid epoch %q", epochStr)
	}
	action = parts[2]
	if action == "" {
		return "", 0, "", errors.New("empty action")
	}
	return partition, epoch, action, nil
}

func filterRemotePeers(localNodeID uint64, peers map[uint64]string) map[uint64]string {
	out := make(map[uint64]string, len(peers))
	for id, addr := range peers {
		if id == localNodeID || id == 0 || strings.TrimSpace(addr) == "" {
			continue
		}
		out[id] = strings.TrimSpace(addr)
	}
	return out
}

func decodeJSONBody(w http.ResponseWriter, r *http.Request, maxBytes int64, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
	dec := json.NewDecoder(r.Body)
	if err := dec.Decode(dst); err != nil {
		return err
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("unexpected trailing JSON data")
		}
		return err
	}
	return nil
}

func writeBodyDecodeError(w http.ResponseWriter, err error) {
	var maxErr *http.MaxBytesError
	if errors.As(err, &maxErr) {
		writeAPIError(w, http.StatusRequestEntityTooLarge, errCodeInvalidRequest, "request body too large")
		return
	}
	writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, fmt.Sprintf("invalid JSON body: %v", err))
}

func writeMappedError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, virtuallog.ErrEpochSealed):
		writeAPIError(w, http.StatusConflict, errCodeEpochSealed, err.Error())
	case errors.Is(err, virtuallog.ErrFenced):
		writeAPIError(w, http.StatusPreconditionFailed, errCodeFenced, err.Error())
	case errors.Is(err, virtuallog.ErrStaleEpoch):
		writeAPIError(w, http.StatusConflict, errCodeStaleEpoch, err.Error())
	case errors.Is(err, virtuallog.ErrReadOnlyReplica):
		writeAPIError(w, http.StatusConflict, errCodeReadOnlyReplica, err.Error())
	case errors.Is(err, virtuallog.ErrClosed):
		writeAPIError(w, http.StatusServiceUnavailable, errCodeClosed, err.Error())
	case errors.Is(err, virtuallog.ErrInvalidConfig),
		errors.Is(err, replication.ErrInvalidWatermark),
		errors.Is(err, replication.ErrInvalidIdempotency):
		writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, err.Error())
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		writeAPIError(w, http.StatusGatewayTimeout, errCodeTimeout, err.Error())
	default:
		writeAPIError(w, http.StatusInternalServerError, errCodeInternal, err.Error())
	}
}

func writeAPIError(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, apiErrorResponse{
		Code:  code,
		Error: msg,
	})
}

func encodePaginatedReadResponse(recs []virtuallog.Record, maxBytes int) ([]byte, error) {
	if maxBytes <= 0 {
		maxBytes = defaultMaxReadResponseBytes
	}
	var buf bytes.Buffer
	buf.WriteString(`{"records":[`)
	// Account for closing `]}`.
	const closingBytes = 2
	included := 0
	for _, rec := range recs {
		var item safekeeperRecordJSON
		if len(rec.RawEnvelope) > 0 {
			// Avoid duplicating Payload + IdempotencyKey on the wire when
			// RawEnvelope already carries the full authenticated envelope.
			item = safekeeperRecordJSON{
				Watermark:   rec.Watermark,
				RawEnvelope: rec.RawEnvelope,
			}
		} else {
			item = safekeeperRecordJSON{
				Watermark:      rec.Watermark,
				IdempotencyKey: rec.IdempotencyKey,
				Payload:        rec.Payload,
			}
		}
		itemBytes, err := json.Marshal(item)
		if err != nil {
			return nil, fmt.Errorf("marshal read record: %w", err)
		}
		sepBytes := 0
		if included > 0 {
			sepBytes = 1
		}
		// Always return at least 1 record when recs is non-empty so progress never stalls.
		if included > 0 && buf.Len()+sepBytes+len(itemBytes)+closingBytes > maxBytes {
			break
		}
		if included > 0 {
			buf.WriteByte(',')
		}
		buf.Write(itemBytes)
		included++
	}
	buf.WriteString(`]}`)
	return buf.Bytes(), nil
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	raw, err := json.Marshal(v)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(raw)
}

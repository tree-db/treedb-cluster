package node

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/loglet/safekeeper"
	"github.com/tree-db/treedb-distributed/transport/tcp"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

const (
	errCodeEpochSealed     = "epoch_sealed"
	errCodeFenced          = "fenced"
	errCodeStaleEpoch      = "stale_epoch"
	errCodeReadOnlyReplica = "read_only_replica"
	errCodeNotLeader       = "not_leader"
	errCodeInvalidRequest  = "invalid_request"
	errCodeNotFound        = "not_found"
	errCodeNodeEvicted     = "node_evicted"
	errCodeLearnerLagging  = "learner_lagging"
	errCodeClosed          = "closed"
	errCodeTimeout         = "timeout"
	errCodeInternal        = "internal"

	defaultReadRangeLimit = 256
	maxReadRangeLimit     = 4096
	groupMetaFileName     = "group_meta.json"
)

type apiErrorResponse struct {
	Code         string `json:"code"`
	Error        string `json:"error"`
	Irreversible bool   `json:"irreversible,omitempty"`
	LeaderHint   string `json:"leader_hint,omitempty"`
	LeaderID     uint64 `json:"leader_id,omitempty"`
}

type safekeeperTransferLeaderRequest struct {
	TargetNodeID uint64 `json:"target_node_id"`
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

// SafekeeperHealthResponse is returned by GET /v1/health on SafekeeperServer.
type SafekeeperHealthResponse struct {
	OK         bool   `json:"ok"`
	Status     string `json:"status"`
	NodeID     string `json:"node_id"`
	RaftNodeID uint64 `json:"raft_node_id"`
	AZ         string `json:"az,omitempty"`
	RaftAddr   string `json:"raft_addr"`
	HTTPURL    string `json:"http_url"`
	AdminURL   string `json:"admin_url,omitempty"`
}

// SafekeeperOpenGroupRequest is the JSON body for POST /v1/safekeeper/open-group.
type SafekeeperOpenGroupRequest struct {
	PartitionID            string            `json:"partition_id"`
	Epoch                  uint64            `json:"epoch"`
	Peers                  map[uint64]string `json:"peers,omitempty"`
	NodeIDs                []uint64          `json:"node_ids,omitempty"`
	Join                   *bool             `json:"join,omitempty"`
	InitialCampaignNodeID  uint64            `json:"initial_campaign_node_id,omitempty"`
	DisableInitialCampaign bool              `json:"disable_initial_campaign,omitempty"`
}

// SafekeeperAddVoterRequest is the JSON body for POST /v1/safekeeper/add-voter.
type SafekeeperAddVoterRequest struct {
	PartitionID string `json:"partition_id"`
	Epoch       uint64 `json:"epoch"`
	NodeID      uint64 `json:"node_id"`
	Addr        string `json:"addr"`
}

// SafekeeperAddLearnerRequest is the JSON body for POST /v1/safekeeper/add-learner.
type SafekeeperAddLearnerRequest struct {
	PartitionID string `json:"partition_id"`
	Epoch       uint64 `json:"epoch"`
	NodeID      uint64 `json:"node_id"`
	Addr        string `json:"addr"`
}

// SafekeeperPromoteLearnerRequest is the JSON body for POST /v1/safekeeper/promote-learner.
type SafekeeperPromoteLearnerRequest struct {
	PartitionID string `json:"partition_id"`
	Epoch       uint64 `json:"epoch"`
	NodeID      uint64 `json:"node_id"`
	Addr        string `json:"addr,omitempty"`
}

// SafekeeperRemoveNodeRequest is the JSON body for POST /v1/safekeeper/remove-node.
type SafekeeperRemoveNodeRequest struct {
	PartitionID string `json:"partition_id"`
	Epoch       uint64 `json:"epoch"`
	NodeID      uint64 `json:"node_id"`
}

// SafekeeperMembersResponse is returned by GET /v1/safekeeper/members.
type SafekeeperMembersResponse struct {
	PartitionID string              `json:"partition_id"`
	Epoch       uint64              `json:"epoch"`
	LeaderID    uint64              `json:"leader_id"`
	Members     []safekeeper.Member `json:"members"`
}

type persistedGroupMeta struct {
	NodeIDs []uint64          `json:"node_ids,omitempty"`
	Peers   map[uint64]string `json:"peers,omitempty"`
	Join    bool              `json:"join,omitempty"`
}

type scopedTCPPeerUpdater struct {
	tr       *tcp.TCPTransport
	groupKey string
}

func (u *scopedTCPPeerUpdater) AddPeer(nodeID uint64, addr string) error {
	if addr == "" {
		return nil
	}
	u.tr.AddScopedPeer(u.groupKey, nodeID, addr)
	return nil
}

func (u *scopedTCPPeerUpdater) RemovePeer(nodeID uint64) error {
	u.tr.RemoveScopedPeer(u.groupKey, nodeID)
	return nil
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
	tls        *nodeTLSState
	transport  *tcp.TCPTransport
	httpLn     net.Listener
	httpSrv    *http.Server
	adminLn    net.Listener
	adminSrv   *http.Server
	cpClient   *controlplane.Client
	baseCtx    context.Context
	baseCancel context.CancelFunc
	bgWG       sync.WaitGroup

	mu      sync.Mutex
	metaMu  sync.Mutex
	closed  bool
	entries map[logletKey]*logletEntry

	closeOnce sync.Once
	closeErr  error
}

// NewSafekeeperServer starts a standalone SafekeeperServer listening on
// cfg.RaftAddr (TCP Raft), cfg.HTTPAddr (HTTP/JSON API), and optional
// cfg.AdminAddr (admin HTTP/JSON API).
func NewSafekeeperServer(cfg SafekeeperServerConfig) (*SafekeeperServer, error) {
	normCfg, err := cfg.withDefaultsAndValidate()
	if err != nil {
		return nil, err
	}
	walRoot := filepath.Join(normCfg.DataDir, "wal")
	if err := os.MkdirAll(walRoot, 0o755); err != nil {
		return nil, fmt.Errorf("safekeeper server: create wal root %q: %w", walRoot, err)
	}

	tlsState, err := initSafekeeperTLS(normCfg)
	if err != nil {
		return nil, err
	}

	transport, err := tcp.NewTCPTransport(tcp.TCPConfig{
		ListenAddr:         normCfg.RaftAddr,
		Peers:              filterRemotePeers(normCfg.NodeID, normCfg.Peers),
		TLSConfig:          tlsState.raftServerTLS(),
		GetClientTLSConfig: tlsState.raftClientTLSFactory(),
		PeerAuthorizer:     tlsState.raftAuthorizer(),
	})
	if err != nil {
		_ = tlsState.Close()
		return nil, fmt.Errorf("safekeeper server: start tcp transport: %w", err)
	}

	httpLn, err := net.Listen("tcp", normCfg.HTTPAddr)
	if err != nil {
		_ = transport.Close()
		_ = tlsState.Close()
		return nil, fmt.Errorf("safekeeper server: listen http %q: %w", normCfg.HTTPAddr, err)
	}
	httpLn = tlsState.wrapListener(httpLn)

	var adminLn net.Listener
	if normCfg.AdminAddr != "" && normCfg.AdminAddr != normCfg.HTTPAddr {
		adminLn, err = net.Listen("tcp", normCfg.AdminAddr)
		if err != nil {
			_ = httpLn.Close()
			_ = transport.Close()
			_ = tlsState.Close()
			return nil, fmt.Errorf("safekeeper server: listen admin %q: %w", normCfg.AdminAddr, err)
		}
		adminLn = tlsState.wrapListener(adminLn)
	}

	var cpClient *controlplane.Client
	if normCfg.ControlPlaneURL != "" {
		cpClient, err = controlplane.NewClient(normCfg.ControlPlaneURL, controlplane.ClientConfig{
			HTTPClient: tlsState.controlPlaneHTTPClient(5 * time.Second),
			Timeout:    5 * time.Second,
		})
		if err != nil {
			if adminLn != nil {
				_ = adminLn.Close()
			}
			_ = httpLn.Close()
			_ = transport.Close()
			_ = tlsState.Close()
			return nil, fmt.Errorf("safekeeper server: init controlplane client: %w", err)
		}
	}

	baseCtx, baseCancel := context.WithCancel(context.Background())
	s := &SafekeeperServer{
		cfg:        normCfg,
		tls:        tlsState,
		transport:  transport,
		httpLn:     httpLn,
		adminLn:    adminLn,
		cpClient:   cpClient,
		baseCtx:    baseCtx,
		baseCancel: baseCancel,
		entries:    make(map[logletKey]*logletEntry),
	}

	if err := s.reopenPersistedLoglets(); err != nil {
		baseCancel()
		if adminLn != nil {
			_ = adminLn.Close()
		}
		_ = httpLn.Close()
		s.closeAllLoglets()
		_ = transport.Close()
		_ = tlsState.Close()
		return nil, err
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", s.handleHealthz)
	mux.HandleFunc("/v1/health", s.handleV1Health)
	mux.HandleFunc("/admin/transfer-leader", s.withAdminAuth(s.handleTransferLeader))
	mux.HandleFunc("/admin/drain", s.withAdminAuth(s.handleDrainNode))
	mux.HandleFunc("/v1/admin/transfer-leader", s.withAdminAuth(s.handleV1AdminTransferLeader))
	mux.HandleFunc("/v1/admin/drain", s.withAdminAuth(s.handleV1AdminDrain))
	mux.HandleFunc("/v1/safekeeper/open-group", s.withAdminAuth(s.handleOpenGroup))
	mux.HandleFunc("/v1/safekeeper/add-voter", s.withAdminAuth(s.handleAddVoter))
	mux.HandleFunc("/v1/safekeeper/add-learner", s.withAdminAuth(s.handleAddLearner))
	mux.HandleFunc("/v1/safekeeper/promote-learner", s.withAdminAuth(s.handlePromoteLearner))
	mux.HandleFunc("/v1/safekeeper/remove-node", s.withAdminAuth(s.handleRemoveNode))
	mux.HandleFunc("/v1/safekeeper/members", s.withAdminAuth(s.handleMembers))
	mux.HandleFunc("/v1/safekeeper/", s.handleSafekeeper)

	handler := tlsState.wrapSafekeeperHTTP(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hasEncodedPathTraversal(r.URL.RawPath) {
			writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, "invalid encoded path characters")
			return
		}
		mux.ServeHTTP(w, r)
	}))

	s.httpSrv = &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: normCfg.ReadHeaderTimeout,
		BaseContext:       func(net.Listener) context.Context { return baseCtx },
	}

	go func() {
		_ = s.httpSrv.Serve(httpLn)
	}()

	if adminLn != nil {
		s.adminSrv = &http.Server{
			Handler:           handler,
			ReadHeaderTimeout: normCfg.ReadHeaderTimeout,
			BaseContext:       func(net.Listener) context.Context { return baseCtx },
		}
		go func() {
			_ = s.adminSrv.Serve(adminLn)
		}()
	}

	if s.cpClient != nil {
		s.startControlPlaneHeartbeat()
	}

	return s, nil
}

// HTTPAddr returns the bound HTTP listener address (host:port).
func (s *SafekeeperServer) HTTPAddr() string {
	return s.httpLn.Addr().String()
}

// HTTPURL returns the base HTTP(S) URL of the server.
func (s *SafekeeperServer) HTTPURL() string {
	return s.tls.scheme() + "://" + s.HTTPAddr()
}

// AdminURL returns the bound admin HTTP(S) base URL (or HTTPURL if no separate
// admin listener is configured).
func (s *SafekeeperServer) AdminURL() string {
	if s.adminLn != nil {
		return s.tls.scheme() + "://" + s.adminLn.Addr().String()
	}
	return s.HTTPURL()
}

// AdvertiseHTTPURL returns the advertised HTTP/Admin URL registered with the
// control plane.
func (s *SafekeeperServer) AdvertiseHTTPURL() string {
	if s.cfg.AdvertiseAdminAddr != "" {
		return s.cfg.AdvertiseAdminAddr
	}
	return s.AdminURL()
}

// RaftAddr returns the bound TCP Raft transport address (host:port).
func (s *SafekeeperServer) RaftAddr() string {
	return s.transport.Addr()
}

// AdvertiseRaftAddr returns the advertised Raft TCP address registered with
// the control plane.
func (s *SafekeeperServer) AdvertiseRaftAddr() string {
	if s.cfg.AdvertiseRaftAddr != "" {
		return s.cfg.AdvertiseRaftAddr
	}
	return s.RaftAddr()
}

// ControlPlaneNodeID returns the string node ID used with the control plane.
func (s *SafekeeperServer) ControlPlaneNodeID() string {
	return s.cfg.ControlPlaneNodeID
}

func (s *SafekeeperServer) startControlPlaneHeartbeat() {
	regInfo := controlplane.NodeInfo{
		NodeID:         s.cfg.ControlPlaneNodeID,
		AZ:             s.cfg.AZ,
		Addr:           s.AdvertiseHTTPURL(),
		SafekeeperAddr: s.AdvertiseRaftAddr(),
		Role:           controlplane.NodeRoleSafekeeper,
	}

	// Best-effort initial registration before returning so callers immediately
	// see the node in ListNodes when control plane is already running.
	registered := false
	regCtx, cancel := context.WithTimeout(s.baseCtx, 2*time.Second)
	if _, err := s.cpClient.RegisterNode(regCtx, regInfo); err == nil {
		registered = true
	}
	cancel()

	s.bgWG.Add(1)
	go func() {
		defer s.bgWG.Done()
		ticker := time.NewTicker(s.cfg.HeartbeatInterval)
		defer ticker.Stop()
		for {
			select {
			case <-s.baseCtx.Done():
				return
			case <-ticker.C:
				hbCtx, hbCancel := context.WithTimeout(s.baseCtx, 3*time.Second)
				if !registered {
					if _, err := s.cpClient.RegisterNode(hbCtx, regInfo); err == nil {
						registered = true
					}
					hbCancel()
					continue
				}
				_, err := s.cpClient.Heartbeat(hbCtx, controlplane.HeartbeatRequest{
					NodeID: s.cfg.ControlPlaneNodeID,
				})
				if errors.Is(err, controlplane.ErrNotFound) {
					if _, rerr := s.cpClient.RegisterNode(hbCtx, regInfo); rerr == nil {
						registered = true
					} else {
						registered = false
					}
				}
				hbCancel()
			}
		}
	}()
}

// Close gracefully shuts down the HTTP servers, heartbeat goroutine, hosted
// safekeeper loglets, and the underlying TCPTransport.
func (s *SafekeeperServer) Close(ctx context.Context) error {
	if ctx == nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
	}
	s.closeOnce.Do(func() {
		s.baseCancel()
		s.bgWG.Wait()
		if s.adminSrv != nil {
			if err := s.adminSrv.Shutdown(ctx); err != nil {
				s.closeErr = err
				_ = s.adminSrv.Close()
			}
		}
		if s.httpSrv != nil {
			if err := s.httpSrv.Shutdown(ctx); err != nil && s.closeErr == nil {
				s.closeErr = err
				_ = s.httpSrv.Close()
			} else if err != nil {
				_ = s.httpSrv.Close()
			}
		}
		s.closeAllLoglets()
		if s.transport != nil {
			if err := s.transport.Close(); err != nil && s.closeErr == nil {
				s.closeErr = err
			}
		}
		if s.tls != nil {
			if err := s.tls.Close(); err != nil && s.closeErr == nil {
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
			if _, err := s.openOrGetLoglet(partition, epoch, nil, false); err != nil {
				return fmt.Errorf("safekeeper server: reopen (%s, epoch %d): %w", partition, epoch, err)
			}
		}
	}
	return nil
}

func (s *SafekeeperServer) walDirFor(partition string, epoch uint64) (string, error) {
	walRoot := filepath.Join(s.cfg.DataDir, "wal")
	walDir := filepath.Join(walRoot, partition, fmt.Sprintf("e%d", epoch))
	rel, err := filepath.Rel(walRoot, walDir)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("%w: wal path escapes root", virtuallog.ErrInvalidConfig)
	}
	return walDir, nil
}

func loadPersistedGroupMeta(walDir string) (*persistedGroupMeta, error) {
	raw, err := os.ReadFile(filepath.Join(walDir, groupMetaFileName))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	var meta persistedGroupMeta
	if err := json.Unmarshal(raw, &meta); err != nil {
		return nil, err
	}
	return &meta, nil
}

func savePersistedGroupMeta(walDir string, meta persistedGroupMeta) error {
	if err := os.MkdirAll(walDir, 0o755); err != nil {
		return err
	}
	raw, err := json.Marshal(meta)
	if err != nil {
		return err
	}
	tmpPath := filepath.Join(walDir, groupMetaFileName+".tmp")
	finalPath := filepath.Join(walDir, groupMetaFileName)
	if err := os.WriteFile(tmpPath, raw, 0o644); err != nil {
		return err
	}
	return os.Rename(tmpPath, finalPath)
}

func (s *SafekeeperServer) getOrCreateLoglet(partition string, epoch uint64) (*safekeeper.Loglet, error) {
	return s.openOrGetLoglet(partition, epoch, nil, true)
}

type openGroupOptions struct {
	initialCampaignNodeID  uint64
	disableInitialCampaign bool
}

// OpenGroup dynamically opens or attaches a (partition, epoch) Raft group on
// this SafekeeperServer (supporting both bootstrap peers and join: true).
func (s *SafekeeperServer) OpenGroup(req SafekeeperOpenGroupRequest) (*safekeeper.Loglet, error) {
	if err := ValidatePartitionID(req.PartitionID); err != nil {
		return nil, err
	}
	if req.Epoch == 0 {
		return nil, fmt.Errorf("%w: epoch must be >= 1", virtuallog.ErrInvalidConfig)
	}
	join := s.cfg.Join
	if req.Join != nil {
		join = *req.Join
	}
	mergedPeers := make(map[uint64]string, len(s.cfg.Peers)+len(req.Peers))
	for id, addr := range s.cfg.Peers {
		mergedPeers[id] = addr
	}
	for id, addr := range req.Peers {
		if id == 0 {
			return nil, fmt.Errorf("%w: peer node ID must be >= 1", virtuallog.ErrInvalidConfig)
		}
		trimmed := strings.TrimSpace(addr)
		if trimmed == "" {
			return nil, fmt.Errorf("%w: peer %d has empty address", virtuallog.ErrInvalidConfig, id)
		}
		mergedPeers[id] = trimmed
	}
	var nodeIDs []uint64
	if !join {
		var err error
		if len(req.NodeIDs) > 0 || len(req.Peers) > 0 {
			nodeIDs, err = resolveNodeIDs(s.cfg.NodeID, mergedPeers, req.NodeIDs)
		} else {
			nodeIDs = append([]uint64(nil), s.cfg.NodeIDs...)
		}
		if err != nil {
			return nil, err
		}
		if req.InitialCampaignNodeID != 0 && !slices.Contains(nodeIDs, req.InitialCampaignNodeID) {
			return nil, fmt.Errorf("%w: initial_campaign_node_id %d not in node_ids %v",
				virtuallog.ErrInvalidConfig, req.InitialCampaignNodeID, nodeIDs)
		}
	}
	meta := &persistedGroupMeta{
		NodeIDs: nodeIDs,
		Peers:   mergedPeers,
		Join:    join,
	}
	return s.openOrGetLogletWithOpts(req.PartitionID, req.Epoch, meta, false, openGroupOptions{
		initialCampaignNodeID:  req.InitialCampaignNodeID,
		disableInitialCampaign: req.DisableInitialCampaign,
	})
}

func (s *SafekeeperServer) getExistingLoglet(partition string, epoch uint64) (*safekeeper.Loglet, error) {
	if err := ValidatePartitionID(partition); err != nil {
		return nil, err
	}
	if epoch == 0 {
		return nil, fmt.Errorf("%w: epoch must be >= 1", virtuallog.ErrInvalidConfig)
	}
	key := logletKey{partition: partition, epoch: epoch}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, virtuallog.ErrClosed
	}
	existing, ok := s.entries[key]
	s.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("%w: safekeeper group (%s, epoch %d)", controlplane.ErrNotFound, partition, epoch)
	}
	<-existing.ready
	if existing.err != nil {
		return nil, existing.err
	}
	return existing.loglet, nil
}

func (s *SafekeeperServer) openOrGetLoglet(partition string, epoch uint64, explicitMeta *persistedGroupMeta, guardUnopenedJoin bool) (*safekeeper.Loglet, error) {
	return s.openOrGetLogletWithOpts(partition, epoch, explicitMeta, guardUnopenedJoin, openGroupOptions{})
}

func (s *SafekeeperServer) openOrGetLogletWithOpts(partition string, epoch uint64, explicitMeta *persistedGroupMeta, guardUnopenedJoin bool, opts openGroupOptions) (*safekeeper.Loglet, error) {
	if err := ValidatePartitionID(partition); err != nil {
		return nil, err
	}
	if epoch == 0 {
		return nil, fmt.Errorf("%w: epoch must be >= 1", virtuallog.ErrInvalidConfig)
	}
	key := logletKey{partition: partition, epoch: epoch}
	groupKey := fmt.Sprintf("%s/e%d", partition, epoch)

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
			// Idempotently persist and install any newly provided peer routes
			// BEFORE acknowledging HTTP 200 so restarts preserve updated addrs.
			if explicitMeta != nil {
				walDir, werr := s.walDirFor(partition, epoch)
				if werr != nil {
					return nil, werr
				}
				merged, merr := s.persistUpdatedGroupMeta(walDir, *explicitMeta)
				if merr != nil {
					return nil, merr
				}
				for id, addr := range filterRemotePeers(s.cfg.NodeID, merged.Peers) {
					s.transport.AddScopedPeer(groupKey, id, addr)
				}
			}
			if !opts.disableInitialCampaign && opts.initialCampaignNodeID == s.cfg.NodeID && existing.loglet != nil {
				existing.loglet.NudgeCampaign()
			}
			return existing.loglet, nil
		}
		entry := &logletEntry{ready: make(chan struct{})}
		s.entries[key] = entry
		s.mu.Unlock()

		loglet, err := s.openLoglet(partition, epoch, explicitMeta, guardUnopenedJoin, opts)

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

func (s *SafekeeperServer) openLoglet(partition string, epoch uint64, explicitMeta *persistedGroupMeta, guardUnopenedJoin bool, opts openGroupOptions) (*safekeeper.Loglet, error) {
	walDir, err := s.walDirFor(partition, epoch)
	if err != nil {
		return nil, err
	}

	s.metaMu.Lock()
	persisted, metaErr := loadPersistedGroupMeta(walDir)
	if metaErr != nil {
		s.metaMu.Unlock()
		return nil, fmt.Errorf("load group meta %q: %w", walDir, metaErr)
	}

	var meta persistedGroupMeta
	switch {
	case explicitMeta != nil:
		meta = *explicitMeta
		if err := savePersistedGroupMeta(walDir, meta); err != nil {
			s.metaMu.Unlock()
			return nil, fmt.Errorf("save group meta %q: %w", walDir, err)
		}
	case persisted != nil:
		meta = *persisted
	default:
		if guardUnopenedJoin && (s.cfg.Join || s.cfg.ControlPlaneURL != "") {
			s.metaMu.Unlock()
			return nil, fmt.Errorf("%w: safekeeper group (%s, epoch %d) not initialized via open-group", controlplane.ErrNotFound, partition, epoch)
		}
		meta = persistedGroupMeta{
			NodeIDs: append([]uint64(nil), s.cfg.NodeIDs...),
			Peers:   s.cfg.Peers,
			Join:    s.cfg.Join,
		}
	}
	s.metaMu.Unlock()

	diskWAL, err := safekeeper.OpenDiskWALStore(walDir, safekeeper.DiskWALOptions{
		DisableSync: s.cfg.DisableWALSync,
	})
	if err != nil {
		return nil, fmt.Errorf("open disk wal %q: %w", walDir, err)
	}

	groupKey := fmt.Sprintf("%s/e%d", partition, epoch)
	peerAddrs := make(map[uint64]string, len(meta.Peers)+1)
	for id, addr := range meta.Peers {
		if id != 0 && strings.TrimSpace(addr) != "" {
			peerAddrs[id] = strings.TrimSpace(addr)
		}
	}
	if selfRaft := s.AdvertiseRaftAddr(); selfRaft != "" {
		if _, hasSelf := peerAddrs[s.cfg.NodeID]; !hasSelf {
			peerAddrs[s.cfg.NodeID] = selfRaft
		}
	}
	for id, addr := range filterRemotePeers(s.cfg.NodeID, peerAddrs) {
		s.transport.AddScopedPeer(groupKey, id, addr)
	}

	sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:            partition,
		Epoch:                  epoch,
		NodeIDs:                meta.NodeIDs,
		LocalNodeID:            s.cfg.NodeID,
		PeerAddrs:              peerAddrs,
		PeerUpdater:            &scopedTCPPeerUpdater{tr: s.transport, groupKey: groupKey},
		Join:                   meta.Join,
		TickInterval:           s.cfg.TickInterval,
		ElectionTick:           s.cfg.ElectionTick,
		HeartbeatTick:          s.cfg.HeartbeatTick,
		InitialCampaignNodeID:  opts.initialCampaignNodeID,
		DisableInitialCampaign: opts.disableInitialCampaign,
		Transport:              s.transport.ScopedTransport(groupKey),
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

func (s *SafekeeperServer) withAdminAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.cfg.AdminBearerToken != "" {
			const bearerPrefix = "Bearer "
			auth := strings.TrimSpace(r.Header.Get("Authorization"))
			if len(auth) <= len(bearerPrefix) || !strings.EqualFold(auth[:len(bearerPrefix)], bearerPrefix) {
				w.Header().Set("WWW-Authenticate", `Bearer realm="treedb-safekeeper"`)
				writeAPIError(w, http.StatusUnauthorized, "unauthorized", "missing or invalid bearer token")
				return
			}
			token := strings.TrimSpace(auth[len(bearerPrefix):])
			if subtle.ConstantTimeCompare([]byte(token), []byte(s.cfg.AdminBearerToken)) != 1 {
				w.Header().Set("WWW-Authenticate", `Bearer realm="treedb-safekeeper"`)
				writeAPIError(w, http.StatusUnauthorized, "unauthorized", "invalid bearer token")
				return
			}
		}
		next(w, r)
	}
}

func (s *SafekeeperServer) persistUpdatedGroupMeta(walDir string, incoming persistedGroupMeta) (persistedGroupMeta, error) {
	s.metaMu.Lock()
	defer s.metaMu.Unlock()

	persisted, err := loadPersistedGroupMeta(walDir)
	if err != nil {
		return persistedGroupMeta{}, fmt.Errorf("load group meta %q: %w", walDir, err)
	}
	merged := persistedGroupMeta{
		NodeIDs: append([]uint64(nil), incoming.NodeIDs...),
		Peers:   make(map[uint64]string, len(incoming.Peers)),
		Join:    incoming.Join,
	}
	if persisted != nil {
		if len(merged.NodeIDs) == 0 {
			merged.NodeIDs = append([]uint64(nil), persisted.NodeIDs...)
		}
		merged.Join = persisted.Join
		for id, addr := range persisted.Peers {
			merged.Peers[id] = addr
		}
	}
	for id, addr := range incoming.Peers {
		if id > 0 && strings.TrimSpace(addr) != "" {
			merged.Peers[id] = strings.TrimSpace(addr)
		}
	}
	if err := savePersistedGroupMeta(walDir, merged); err != nil {
		return persistedGroupMeta{}, fmt.Errorf("save group meta %q: %w", walDir, err)
	}
	return merged, nil
}

func (s *SafekeeperServer) handleV1Health(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
		return
	}
	writeJSON(w, http.StatusOK, SafekeeperHealthResponse{
		OK:         true,
		Status:     "ok",
		NodeID:     s.cfg.ControlPlaneNodeID,
		RaftNodeID: s.cfg.NodeID,
		AZ:         s.cfg.AZ,
		RaftAddr:   s.AdvertiseRaftAddr(),
		HTTPURL:    s.HTTPURL(),
		AdminURL:   s.AdvertiseHTTPURL(),
	})
}

func (s *SafekeeperServer) handleOpenGroup(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
		return
	}
	var req SafekeeperOpenGroupRequest
	if err := decodeJSONBody(w, r, defaultAdminMaxBodyBytes, &req); err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	sk, err := s.OpenGroup(req)
	if err != nil {
		writeMappedError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, SafekeeperStatus{
		NodeID:      s.cfg.NodeID,
		PartitionID: req.PartitionID,
		Epoch:       req.Epoch,
		LeaderID:    sk.LeaderID(),
		NodeIDs:     sk.NodeIDs(),
		LiveNodeIDs: sk.LiveNodeIDs(),
	})
}

func (s *SafekeeperServer) handleAddVoter(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
		return
	}
	var req SafekeeperAddVoterRequest
	if err := decodeJSONBody(w, r, defaultAdminMaxBodyBytes, &req); err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	if err := ValidatePartitionID(req.PartitionID); err != nil {
		writeMappedError(w, err)
		return
	}
	if req.Epoch == 0 || req.NodeID == 0 {
		writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, "epoch and node_id must be >= 1")
		return
	}
	sk, err := s.getOrCreateLoglet(req.PartitionID, req.Epoch)
	if err != nil {
		writeMappedError(w, err)
		return
	}
	if err := sk.AddVoter(r.Context(), req.NodeID, strings.TrimSpace(req.Addr)); err != nil {
		writeMappedError(w, err)
		return
	}
	members, _ := sk.Members(r.Context())
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":           true,
		"partition_id": req.PartitionID,
		"epoch":        req.Epoch,
		"members":      members,
	})
}

func (s *SafekeeperServer) handleAddLearner(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
		return
	}
	var req SafekeeperAddLearnerRequest
	if err := decodeJSONBody(w, r, defaultAdminMaxBodyBytes, &req); err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	if err := ValidatePartitionID(req.PartitionID); err != nil {
		writeMappedError(w, err)
		return
	}
	if req.Epoch == 0 || req.NodeID == 0 {
		writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, "epoch and node_id must be >= 1")
		return
	}
	sk, err := s.getOrCreateLoglet(req.PartitionID, req.Epoch)
	if err != nil {
		writeMappedError(w, err)
		return
	}
	if err := sk.AddLearner(r.Context(), req.NodeID, strings.TrimSpace(req.Addr)); err != nil {
		writeMappedError(w, err)
		return
	}
	members, _ := sk.Members(r.Context())
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":           true,
		"partition_id": req.PartitionID,
		"epoch":        req.Epoch,
		"members":      members,
	})
}

func (s *SafekeeperServer) handlePromoteLearner(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
		return
	}
	var req SafekeeperPromoteLearnerRequest
	if err := decodeJSONBody(w, r, defaultAdminMaxBodyBytes, &req); err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	if err := ValidatePartitionID(req.PartitionID); err != nil {
		writeMappedError(w, err)
		return
	}
	if req.Epoch == 0 || req.NodeID == 0 {
		writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, "epoch and node_id must be >= 1")
		return
	}
	sk, err := s.getOrCreateLoglet(req.PartitionID, req.Epoch)
	if err != nil {
		writeMappedError(w, err)
		return
	}
	var promoteErr error
	if trimmedAddr := strings.TrimSpace(req.Addr); trimmedAddr != "" {
		promoteErr = sk.PromoteLearner(r.Context(), req.NodeID, trimmedAddr)
	} else {
		promoteErr = sk.PromoteLearner(r.Context(), req.NodeID)
	}
	if promoteErr != nil {
		writeMappedError(w, promoteErr)
		return
	}
	members, _ := sk.Members(r.Context())
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":           true,
		"partition_id": req.PartitionID,
		"epoch":        req.Epoch,
		"members":      members,
	})
}

func (s *SafekeeperServer) handleRemoveNode(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
		return
	}
	var req SafekeeperRemoveNodeRequest
	if err := decodeJSONBody(w, r, defaultAdminMaxBodyBytes, &req); err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	if err := ValidatePartitionID(req.PartitionID); err != nil {
		writeMappedError(w, err)
		return
	}
	if req.Epoch == 0 || req.NodeID == 0 {
		writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, "epoch and node_id must be >= 1")
		return
	}
	sk, err := s.getOrCreateLoglet(req.PartitionID, req.Epoch)
	if err != nil {
		writeMappedError(w, err)
		return
	}
	if err := sk.RemoveNode(r.Context(), req.NodeID); err != nil {
		writeMappedError(w, err)
		return
	}
	members, _ := sk.Members(r.Context())
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":           true,
		"partition_id": req.PartitionID,
		"epoch":        req.Epoch,
		"members":      members,
	})
}

func (s *SafekeeperServer) handleMembers(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
		return
	}
	q := r.URL.Query()
	partition := strings.TrimSpace(q.Get("partition"))
	if partition == "" {
		partition = strings.TrimSpace(q.Get("partition_id"))
	}
	if err := ValidatePartitionID(partition); err != nil {
		writeMappedError(w, err)
		return
	}
	epochStr := strings.TrimSpace(q.Get("epoch"))
	epoch, err := strconv.ParseUint(epochStr, 10, 64)
	if err != nil || epoch == 0 {
		writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, fmt.Sprintf("invalid epoch %q", epochStr))
		return
	}
	sk, err := s.getExistingLoglet(partition, epoch)
	if err != nil {
		// Fall back to getOrCreateLoglet ONLY for legacy static servers
		// (non-joiner, no ControlPlaneURL).
		if !s.cfg.Join && s.cfg.ControlPlaneURL == "" {
			sk, err = s.getOrCreateLoglet(partition, epoch)
		}
		if err != nil {
			writeMappedError(w, err)
			return
		}
	}
	members, err := sk.Members(r.Context())
	if err != nil {
		writeMappedError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, SafekeeperMembersResponse{
		PartitionID: partition,
		Epoch:       epoch,
		LeaderID:    sk.LeaderID(),
		Members:     members,
	})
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

	case "transfer-leader":
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
			return
		}
		var req safekeeperTransferLeaderRequest
		if err := decodeJSONBody(w, r, defaultAdminMaxBodyBytes, &req); err != nil {
			writeBodyDecodeError(w, err)
			return
		}
		if err := sk.TransferLeader(ctx, req.TargetNodeID); err != nil {
			writeMappedError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, AdminTransferLeaderResponse{
			OK:           true,
			PartitionID:  partition,
			Epoch:        epoch,
			LeaderID:     sk.LeaderID(),
			TargetNodeID: req.TargetNodeID,
		})

	case "status":
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
			return
		}
		if r.URL.Query().Get("campaign") == "1" {
			sk.NudgeCampaign()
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
	irreversible := controlplane.IsIrreversibleTransition(err)
	var nle *virtuallog.NotLeaderError
	if errors.As(err, &nle) {
		if nle.LeaderHint != "" {
			w.Header().Set("X-TreeDB-Leader-Hint", nle.LeaderHint)
		}
		if nle.LeaderNodeID != 0 {
			w.Header().Set("X-TreeDB-Leader-ID", strconv.FormatUint(nle.LeaderNodeID, 10))
		}
		writeJSON(w, http.StatusConflict, apiErrorResponse{
			Code:         errCodeNotLeader,
			Error:        err.Error(),
			Irreversible: irreversible,
			LeaderHint:   nle.LeaderHint,
			LeaderID:     nle.LeaderNodeID,
		})
		return
	}
	switch {
	case errors.Is(err, virtuallog.ErrNotLeader):
		writeAPIErrorWithFlag(w, http.StatusConflict, errCodeNotLeader, err.Error(), irreversible)
	case errors.Is(err, controlplane.ErrNotFound), errors.Is(err, safekeeper.ErrNotFound):
		writeAPIErrorWithFlag(w, http.StatusNotFound, errCodeNotFound, err.Error(), irreversible)
	case errors.Is(err, safekeeper.ErrLearnerLagging):
		writeAPIErrorWithFlag(w, http.StatusConflict, errCodeLearnerLagging, err.Error(), irreversible)
	case errors.Is(err, safekeeper.ErrNodeEvicted):
		writeAPIErrorWithFlag(w, http.StatusConflict, errCodeNodeEvicted, err.Error(), irreversible)
	case errors.Is(err, safekeeper.ErrLastVoter):
		writeAPIErrorWithFlag(w, http.StatusBadRequest, errCodeInvalidRequest, err.Error(), irreversible)
	case errors.Is(err, safekeeper.ErrTransferSnapshotTooLarge):
		writeAPIErrorWithFlag(w, http.StatusRequestEntityTooLarge, errCodeInvalidRequest, err.Error(), irreversible)
	case errors.Is(err, virtuallog.ErrEpochSealed):
		writeAPIErrorWithFlag(w, http.StatusConflict, errCodeEpochSealed, err.Error(), irreversible)
	case errors.Is(err, virtuallog.ErrFenced):
		writeAPIErrorWithFlag(w, http.StatusPreconditionFailed, errCodeFenced, err.Error(), irreversible)
	case errors.Is(err, virtuallog.ErrStaleEpoch):
		writeAPIErrorWithFlag(w, http.StatusConflict, errCodeStaleEpoch, err.Error(), irreversible)
	case errors.Is(err, virtuallog.ErrReadOnlyReplica):
		writeAPIErrorWithFlag(w, http.StatusConflict, errCodeReadOnlyReplica, err.Error(), irreversible)
	case errors.Is(err, virtuallog.ErrClosed):
		writeAPIErrorWithFlag(w, http.StatusServiceUnavailable, errCodeClosed, err.Error(), irreversible)
	case errors.Is(err, virtuallog.ErrInvalidConfig),
		errors.Is(err, errors.ErrUnsupported),
		errors.Is(err, controlplane.ErrInvalidArgument),
		errors.Is(err, replication.ErrInvalidWatermark),
		errors.Is(err, replication.ErrInvalidIdempotency):
		writeAPIErrorWithFlag(w, http.StatusBadRequest, errCodeInvalidRequest, err.Error(), irreversible)
	case errors.Is(err, controlplane.ErrConflict):
		writeAPIErrorWithFlag(w, http.StatusConflict, errCodeStaleEpoch, err.Error(), irreversible)
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		writeAPIErrorWithFlag(w, http.StatusGatewayTimeout, errCodeTimeout, err.Error(), irreversible)
	default:
		writeAPIErrorWithFlag(w, http.StatusInternalServerError, errCodeInternal, err.Error(), irreversible)
	}
}

func writeAPIError(w http.ResponseWriter, status int, code, msg string) {
	writeAPIErrorWithFlag(w, status, code, msg, false)
}

func writeAPIErrorWithFlag(w http.ResponseWriter, status int, code, msg string, irreversible bool) {
	writeJSON(w, status, apiErrorResponse{
		Code:         code,
		Error:        msg,
		Irreversible: irreversible,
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

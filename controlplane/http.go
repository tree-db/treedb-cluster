package controlplane

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	defaultReadHeaderTimeout = 5 * time.Second
	defaultReadTimeout       = 30 * time.Second
	defaultWriteTimeout      = 30 * time.Second
	defaultIdleTimeout       = 60 * time.Second
	defaultMaxBodyBytes      = 1 << 20 // 1 MiB
	defaultClientTimeout     = 30 * time.Second
	defaultMaxResponseBytes  = 8 << 20 // 8 MiB

	// HeaderLeaderURL carries the HTTP base URL of the active control-plane
	// Raft leader when the Server is backed by a LeaderAwareStore.
	HeaderLeaderURL = "X-TreeDB-Leader-URL"

	headerForwardedHops = "X-TreeDB-Forwarded-Hops"
	maxForwardedHops    = 3
)

// LeaderForwardMode selects how a non-leader control-plane HTTP server handles
// API requests when backed by a LeaderAwareStore (e.g., MetaRaftStore).
type LeaderForwardMode string

const (
	// LeaderForwardProxy transparently reverse-proxies non-leader requests to
	// the active Raft leader and attaches X-TreeDB-Leader-URL on responses.
	LeaderForwardProxy LeaderForwardMode = "proxy"

	// LeaderForwardRedirect returns 307 Temporary Redirect with Location and
	// X-TreeDB-Leader-URL pointing to the active Raft leader.
	LeaderForwardRedirect LeaderForwardMode = "redirect"
)

// ServerConfig configures the pure-Go HTTP/JSON Control Plane Server.
type ServerConfig struct {
	Addr              string
	ReadHeaderTimeout time.Duration
	ReadTimeout       time.Duration
	WriteTimeout      time.Duration
	IdleTimeout       time.Duration
	MaxBodyBytes      int64
	LeaderForwardMode LeaderForwardMode
	ProxyHTTPClient   *http.Client
}

// CreatePartitionRequest is the JSON request body for POST /v1/partitions.
type CreatePartitionRequest struct {
	PartitionID string `json:"partition_id"`
	Tier        Tier   `json:"tier"`
}

// MigrateTierRequest is the JSON request body for POST /v1/partitions/{id}/migrate.
type MigrateTierRequest struct {
	TargetTier Tier `json:"target_tier"`
}

type listNodesResponse struct {
	Nodes []*NodeInfo `json:"nodes"`
}

type listPartitionsResponse struct {
	Partitions []*PartitionDescriptor `json:"partitions"`
}

type reconcileResponse struct {
	Actions []PlanAction `json:"actions"`
}

type healthResponse struct {
	Status    string `json:"status"`
	IsLeader  *bool  `json:"is_leader,omitempty"`
	LeaderURL string `json:"leader_url,omitempty"`
}

type apiErrorBody struct {
	Error     string `json:"error"`
	Code      string `json:"code"`
	LeaderURL string `json:"leader_url,omitempty"`
}

// APIError is returned by Client when the Control Plane server responds with a
// non-2xx HTTP status code. Unwrap returns the matching sentinel error when
// applicable (e.g., ErrNotFound, ErrConflict, ErrInvalidArgument).
type APIError struct {
	StatusCode int
	Code       string
	Message    string
	Sentinel   error
}

func (e *APIError) Error() string {
	if e == nil {
		return ""
	}
	if e.Code != "" {
		return fmt.Sprintf("controlplane api error (%d %s): %s", e.StatusCode, e.Code, e.Message)
	}
	return fmt.Sprintf("controlplane api error (%d): %s", e.StatusCode, e.Message)
}

// Unwrap returns the matching controlplane sentinel error, if any.
func (e *APIError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Sentinel
}

// Server exposes a Controller over a pure-Go HTTP/JSON API.
type Server struct {
	ctrl         *Controller
	mux          *http.ServeMux
	handler      http.Handler
	httpServer   *http.Server
	maxBodyBytes int64
	forwardMode  LeaderForwardMode
	proxyClient  *http.Client
}

// NewServer constructs a Control Plane HTTP Server backed by ctrl.
func NewServer(ctrl *Controller, cfg ServerConfig) (*Server, error) {
	if ctrl == nil {
		return nil, fmt.Errorf("%w: controller is nil", ErrInvalidArgument)
	}
	if cfg.ReadHeaderTimeout <= 0 {
		cfg.ReadHeaderTimeout = defaultReadHeaderTimeout
	}
	if cfg.ReadTimeout <= 0 {
		cfg.ReadTimeout = defaultReadTimeout
	}
	if cfg.WriteTimeout <= 0 {
		cfg.WriteTimeout = defaultWriteTimeout
	}
	if cfg.IdleTimeout <= 0 {
		cfg.IdleTimeout = defaultIdleTimeout
	}
	if cfg.MaxBodyBytes <= 0 {
		cfg.MaxBodyBytes = defaultMaxBodyBytes
	}

	forwardMode := cfg.LeaderForwardMode
	switch forwardMode {
	case "", LeaderForwardProxy:
		forwardMode = LeaderForwardProxy
	case LeaderForwardRedirect:
	default:
		return nil, fmt.Errorf("%w: invalid leader_forward_mode %q", ErrInvalidArgument, forwardMode)
	}

	proxyClient := cfg.ProxyHTTPClient
	if proxyClient == nil {
		proxyClient = &http.Client{
			Timeout: defaultClientTimeout,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
			Transport: &http.Transport{
				Proxy: http.ProxyFromEnvironment,
				DialContext: (&net.Dialer{
					Timeout:   5 * time.Second,
					KeepAlive: 30 * time.Second,
				}).DialContext,
				MaxIdleConns:          32,
				MaxIdleConnsPerHost:   16,
				IdleConnTimeout:       60 * time.Second,
				ResponseHeaderTimeout: 15 * time.Second,
			},
		}
	}

	s := &Server{
		ctrl:         ctrl,
		mux:          http.NewServeMux(),
		maxBodyBytes: cfg.MaxBodyBytes,
		forwardMode:  forwardMode,
		proxyClient:  proxyClient,
	}
	s.registerRoutes()
	s.handler = s.WrapLeaderForward(s.mux)

	s.httpServer = &http.Server{
		Addr:              cfg.Addr,
		Handler:           s.handler,
		ReadHeaderTimeout: cfg.ReadHeaderTimeout,
		ReadTimeout:       cfg.ReadTimeout,
		WriteTimeout:      cfg.WriteTimeout,
		IdleTimeout:       cfg.IdleTimeout,
	}
	return s, nil
}

func (s *Server) registerRoutes() {
	s.mux.HandleFunc("GET /v1/health", s.handleHealth)
	s.mux.HandleFunc("POST /v1/nodes/register", s.handleRegisterNode)
	s.mux.HandleFunc("POST /v1/nodes/heartbeat", s.handleHeartbeat)
	s.mux.HandleFunc("GET /v1/nodes", s.handleListNodes)
	s.mux.HandleFunc("POST /v1/partitions", s.handleCreatePartition)
	s.mux.HandleFunc("GET /v1/partitions", s.handleListPartitions)
	s.mux.HandleFunc("GET /v1/partitions/{id}", s.handleGetPartition)
	s.mux.HandleFunc("GET /v1/partitions/{id}/route", s.handleRoutePartition)
	s.mux.HandleFunc("POST /v1/partitions/{id}/migrate", s.handleMigrateTier)
	s.mux.HandleFunc("POST /v1/reconcile", s.handleReconcile)
}

// ServeHTTP implements http.Handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.handler.ServeHTTP(w, r)
}

// Handler returns the Server's http.Handler (including automatic leader
// forwarding when backed by a LeaderAwareStore).
func (s *Server) Handler() http.Handler {
	return s.handler
}

// WrapLeaderForward wraps next with automatic non-leader forwarding (proxy or
// 307 redirect + X-TreeDB-Leader-URL) when the Controller's MetadataStore
// implements LeaderAwareStore. Health checks (/v1/health) are always served
// locally so probes can inspect node readiness and leader metadata.
func (s *Server) WrapLeaderForward(next http.Handler) http.Handler {
	if next == nil {
		return s.mux
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/health" {
			next.ServeHTTP(w, r)
			return
		}
		las, ok := s.ctrl.Store().(LeaderAwareStore)
		if !ok || las.IsLeader() {
			if ok {
				if leaderURL := strings.TrimRight(strings.TrimSpace(las.LeaderURL()), "/"); leaderURL != "" {
					w.Header().Set(HeaderLeaderURL, leaderURL)
				}
			}
			next.ServeHTTP(w, r)
			return
		}
		s.forwardToLeader(w, r, las)
	})
}

// validateLeaderBaseURL validates that raw is an explicit http/https base URL
// with a host and no userinfo, opaque component, query, or fragment.
func validateLeaderBaseURL(raw string) (*url.URL, error) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return nil, err
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("unsupported scheme %q (want http or https)", u.Scheme)
	}
	if u.Host == "" || u.User != nil || u.Opaque != "" || u.RawQuery != "" || u.Fragment != "" {
		return nil, fmt.Errorf("must be a clean http(s)://host[:port] base URL")
	}
	return u, nil
}

func isHopByHopHeader(name string) bool {
	switch strings.ToLower(name) {
	case "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
		"te", "trailer", "trailers", "transfer-encoding", "upgrade", "content-length":
		return true
	default:
		return false
	}
}

func (s *Server) forwardToLeader(w http.ResponseWriter, r *http.Request, las LeaderAwareStore) {
	leaderURL := strings.TrimRight(strings.TrimSpace(las.LeaderURL()), "/")
	if leaderURL == "" {
		writeJSON(w, http.StatusServiceUnavailable, apiErrorBody{
			Error: ErrNotLeader.Error() + ": no active leader elected",
			Code:  "not_leader",
		})
		return
	}
	parsedLeader, err := validateLeaderBaseURL(leaderURL)
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, apiErrorBody{
			Error: ErrNotLeader.Error() + ": invalid leader URL configured",
			Code:  "not_leader",
		})
		return
	}
	cleanLeaderURL := strings.TrimRight(parsedLeader.String(), "/")
	w.Header().Set(HeaderLeaderURL, cleanLeaderURL)

	// Reject opaque request targets (e.g. "GET http:@attacker/...") and non-root
	// paths fail-closed before constructing any upstream or Location URL.
	if r.URL == nil || r.URL.Opaque != "" || !strings.HasPrefix(r.URL.Path, "/") {
		writeJSON(w, http.StatusBadRequest, apiErrorBody{
			Error:     "invalid request target for leader forwarding",
			Code:      "invalid_argument",
			LeaderURL: cleanLeaderURL,
		})
		return
	}

	hops := 0
	if rawHops := strings.TrimSpace(r.Header.Get(headerForwardedHops)); rawHops != "" {
		parsedHops, hopErr := strconv.Atoi(rawHops)
		if hopErr != nil || parsedHops < 0 {
			writeJSON(w, http.StatusBadRequest, apiErrorBody{
				Error:     "invalid leader forward hop header",
				Code:      "invalid_argument",
				LeaderURL: cleanLeaderURL,
			})
			return
		}
		hops = parsedHops
	}
	if hops >= maxForwardedHops {
		writeJSON(w, http.StatusServiceUnavailable, apiErrorBody{
			Error:     ErrNotLeader.Error() + ": exceeded leader forward hop limit",
			Code:      "not_leader",
			LeaderURL: cleanLeaderURL,
		})
		return
	}

	targetURL := *parsedLeader
	targetURL.Path = strings.TrimRight(parsedLeader.Path, "/") + r.URL.Path
	if r.URL.RawPath != "" && strings.HasPrefix(r.URL.RawPath, "/") {
		targetURL.RawPath = strings.TrimRight(parsedLeader.Path, "/") + r.URL.RawPath
	} else {
		targetURL.RawPath = ""
	}
	targetURL.RawQuery = r.URL.RawQuery
	targetURL.Fragment = ""
	if targetURL.Scheme != parsedLeader.Scheme || targetURL.Host != parsedLeader.Host || targetURL.User != nil {
		writeJSON(w, http.StatusBadRequest, apiErrorBody{
			Error:     "invalid leader forward target",
			Code:      "invalid_argument",
			LeaderURL: cleanLeaderURL,
		})
		return
	}
	target := targetURL.String()

	if s.forwardMode == LeaderForwardRedirect {
		w.Header().Set("Location", target)
		writeJSON(w, http.StatusTemporaryRedirect, apiErrorBody{
			Error:     ErrNotLeader.Error(),
			Code:      "not_leader",
			LeaderURL: cleanLeaderURL,
		})
		return
	}

	// Transparent internal proxy to the active Raft leader.
	var bodyReader io.Reader
	if r.Body != nil && r.Method != http.MethodGet && r.Method != http.MethodHead {
		raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, s.maxBodyBytes))
		if err != nil {
			var maxErr *http.MaxBytesError
			if errors.As(err, &maxErr) {
				s.writeError(w, maxErr)
				return
			}
			s.writeError(w, fmt.Errorf("%w: read proxy request body: %v", ErrInvalidArgument, err))
			return
		}
		bodyReader = bytes.NewReader(raw)
	}

	proxyReq, err := http.NewRequestWithContext(r.Context(), r.Method, target, bodyReader)
	if err != nil {
		writeJSON(w, http.StatusBadGateway, apiErrorBody{
			Error:     fmt.Sprintf("controlplane: build leader proxy request: %v", err),
			Code:      "not_leader",
			LeaderURL: cleanLeaderURL,
		})
		return
	}
	if ct := r.Header.Get("Content-Type"); ct != "" {
		proxyReq.Header.Set("Content-Type", ct)
	}
	if acc := r.Header.Get("Accept"); acc != "" {
		proxyReq.Header.Set("Accept", acc)
	}
	if auth := r.Header.Get("Authorization"); auth != "" {
		proxyReq.Header.Set("Authorization", auth)
	}
	proxyReq.Header.Set(headerForwardedHops, strconv.Itoa(hops+1))

	resp, err := s.proxyClient.Do(proxyReq)
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, apiErrorBody{
			Error:     fmt.Sprintf("controlplane: leader proxy failed: %v", err),
			Code:      "not_leader",
			LeaderURL: cleanLeaderURL,
		})
		return
	}
	defer func() { _ = resp.Body.Close() }()

	respBody, err := io.ReadAll(io.LimitReader(resp.Body, defaultMaxResponseBytes+1))
	if err != nil {
		writeJSON(w, http.StatusBadGateway, apiErrorBody{
			Error:     fmt.Sprintf("controlplane: read leader proxy response: %v", err),
			Code:      "not_leader",
			LeaderURL: cleanLeaderURL,
		})
		return
	}
	if int64(len(respBody)) > defaultMaxResponseBytes {
		writeJSON(w, http.StatusBadGateway, apiErrorBody{
			Error:     "controlplane: leader proxy response exceeded size limit",
			Code:      "not_leader",
			LeaderURL: cleanLeaderURL,
		})
		return
	}
	connHopHeaders := make(map[string]struct{})
	for _, connVal := range resp.Header.Values("Connection") {
		for _, tok := range strings.Split(connVal, ",") {
			if name := strings.ToLower(strings.TrimSpace(tok)); name != "" {
				connHopHeaders[name] = struct{}{}
			}
		}
	}
	for k, vals := range resp.Header {
		if isHopByHopHeader(k) {
			continue
		}
		if _, listed := connHopHeaders[strings.ToLower(k)]; listed {
			continue
		}
		if strings.EqualFold(k, HeaderLeaderURL) {
			continue
		}
		w.Header().Del(k)
		for _, v := range vals {
			w.Header().Add(k, v)
		}
	}
	// Check for cleanLeaderURL vs targetURL. Note that net/http.Server leaves
	// HeaderLeaderURL untouched when set before WriteHeader.
	upstreamLeader := strings.TrimRight(strings.TrimSpace(resp.Header.Get(HeaderLeaderURL)), "/")
	if upstreamLeader != "" {
		w.Header().Set(HeaderLeaderURL, upstreamLeader)
	} else {
		w.Header().Set(HeaderLeaderURL, cleanLeaderURL)
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = w.Write(respBody)
}

// Serve serves HTTP requests on listener ln until Close is called.
func (s *Server) Serve(ln net.Listener) error {
	err := s.httpServer.Serve(ln)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// ListenAndServe listens on ServerConfig.Addr and serves HTTP requests.
func (s *Server) ListenAndServe() error {
	err := s.httpServer.ListenAndServe()
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// Close gracefully shuts down the HTTP server using ctx (or immediately closes
// if ctx is nil).
func (s *Server) Close(ctx context.Context) error {
	if s.httpServer == nil {
		return nil
	}
	if ctx == nil {
		return s.httpServer.Close()
	}
	return s.httpServer.Shutdown(ctx)
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	resp := healthResponse{Status: "ok"}
	if las, ok := s.ctrl.Store().(LeaderAwareStore); ok {
		isLead := las.IsLeader()
		leaderURL := strings.TrimRight(strings.TrimSpace(las.LeaderURL()), "/")
		resp.IsLeader = &isLead
		resp.LeaderURL = leaderURL
		if leaderURL != "" {
			w.Header().Set(HeaderLeaderURL, leaderURL)
		}
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleRegisterNode(w http.ResponseWriter, r *http.Request) {
	var req NodeInfo
	if err := s.decodeJSONBody(w, r, &req); err != nil {
		s.writeError(w, err)
		return
	}
	node, err := s.ctrl.RegisterNode(r.Context(), req)
	if err != nil {
		s.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, node)
}

func (s *Server) handleHeartbeat(w http.ResponseWriter, r *http.Request) {
	var req HeartbeatRequest
	if err := s.decodeJSONBody(w, r, &req); err != nil {
		s.writeError(w, err)
		return
	}
	node, err := s.ctrl.Heartbeat(r.Context(), req)
	if err != nil {
		s.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, node)
}

func (s *Server) handleListNodes(w http.ResponseWriter, r *http.Request) {
	nodes, err := s.ctrl.ListNodes(r.Context())
	if err != nil {
		s.writeError(w, err)
		return
	}
	if nodes == nil {
		nodes = []*NodeInfo{}
	}
	writeJSON(w, http.StatusOK, listNodesResponse{Nodes: nodes})
}

func (s *Server) handleCreatePartition(w http.ResponseWriter, r *http.Request) {
	var req CreatePartitionRequest
	if err := s.decodeJSONBody(w, r, &req); err != nil {
		s.writeError(w, err)
		return
	}
	part, err := s.ctrl.CreatePartition(r.Context(), req.PartitionID, req.Tier)
	if err != nil {
		s.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, part)
}

func (s *Server) handleListPartitions(w http.ResponseWriter, r *http.Request) {
	parts, err := s.ctrl.ListPartitions(r.Context())
	if err != nil {
		s.writeError(w, err)
		return
	}
	if parts == nil {
		parts = []*PartitionDescriptor{}
	}
	writeJSON(w, http.StatusOK, listPartitionsResponse{Partitions: parts})
}

func (s *Server) handleGetPartition(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	part, err := s.ctrl.GetPartition(r.Context(), id)
	if err != nil {
		s.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, part)
}

func (s *Server) handleRoutePartition(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	route, err := s.ctrl.RoutePartition(r.Context(), id)
	if err != nil {
		s.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, route)
}

func (s *Server) handleMigrateTier(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var req MigrateTierRequest
	if err := s.decodeJSONBody(w, r, &req); err != nil {
		s.writeError(w, err)
		return
	}
	part, err := s.ctrl.MigrateTier(r.Context(), id, req.TargetTier)
	if err != nil {
		s.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, part)
}

func (s *Server) handleReconcile(w http.ResponseWriter, r *http.Request) {
	actions, err := s.ctrl.ReconcileOnce(r.Context())
	if err != nil {
		s.writeError(w, err)
		return
	}
	if actions == nil {
		actions = []PlanAction{}
	}
	writeJSON(w, http.StatusOK, reconcileResponse{Actions: actions})
}

func (s *Server) decodeJSONBody(w http.ResponseWriter, r *http.Request, dst any) error {
	if r.Body == nil {
		return fmt.Errorf("%w: empty request body", ErrInvalidArgument)
	}
	limited := http.MaxBytesReader(w, r.Body, s.maxBodyBytes)
	raw, err := io.ReadAll(limited)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			return maxErr
		}
		return fmt.Errorf("%w: read request body: %v", ErrInvalidArgument, err)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return fmt.Errorf("%w: decode json body: %v", ErrInvalidArgument, err)
	}
	var extra struct{}
	if err := dec.Decode(&extra); err != io.EOF {
		return fmt.Errorf("%w: trailing data in json body", ErrInvalidArgument)
	}
	return nil
}

func (s *Server) writeError(w http.ResponseWriter, err error) {
	var maxErr *http.MaxBytesError
	switch {
	case errors.As(err, &maxErr):
		writeJSON(w, http.StatusRequestEntityTooLarge, apiErrorBody{
			Error: err.Error(),
			Code:  "body_too_large",
		})
	case errors.Is(err, ErrInvalidArgument):
		writeJSON(w, http.StatusBadRequest, apiErrorBody{
			Error: err.Error(),
			Code:  "invalid_argument",
		})
	case errors.Is(err, ErrNotFound):
		writeJSON(w, http.StatusNotFound, apiErrorBody{
			Error: err.Error(),
			Code:  "not_found",
		})
	case errors.Is(err, ErrAlreadyExists):
		writeJSON(w, http.StatusConflict, apiErrorBody{
			Error: err.Error(),
			Code:  "already_exists",
		})
	case errors.Is(err, ErrMigrationInProgress):
		writeJSON(w, http.StatusConflict, apiErrorBody{
			Error: err.Error(),
			Code:  "migration_in_progress",
		})
	case errors.Is(err, ErrNoCapacity):
		writeJSON(w, http.StatusConflict, apiErrorBody{
			Error: err.Error(),
			Code:  "no_capacity",
		})
	case errors.Is(err, ErrConflict):
		writeJSON(w, http.StatusConflict, apiErrorBody{
			Error: err.Error(),
			Code:  "conflict",
		})
	case errors.Is(err, ErrNotLeader):
		var leaderURL string
		if las, ok := s.ctrl.Store().(LeaderAwareStore); ok {
			leaderURL = strings.TrimRight(strings.TrimSpace(las.LeaderURL()), "/")
			if leaderURL != "" {
				w.Header().Set(HeaderLeaderURL, leaderURL)
			}
		}
		writeJSON(w, http.StatusServiceUnavailable, apiErrorBody{
			Error:     err.Error(),
			Code:      "not_leader",
			LeaderURL: leaderURL,
		})
	case errors.Is(err, ErrUnsupportedOperation):
		writeJSON(w, http.StatusNotImplemented, apiErrorBody{
			Error: err.Error(),
			Code:  "unsupported_operation",
		})
	default:
		writeJSON(w, http.StatusInternalServerError, apiErrorBody{
			Error: err.Error(),
			Code:  "internal",
		})
	}
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	raw, err := json.Marshal(payload)
	if err != nil {
		http.Error(w, `{"error":"marshal response failed","code":"internal"}`, http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write(raw)
}

// ClientConfig configures a Control Plane HTTP Client.
type ClientConfig struct {
	HTTPClient            *http.Client
	Timeout               time.Duration
	DialTimeout           time.Duration
	ResponseHeaderTimeout time.Duration
}

// Client is a pure-Go HTTP/JSON client for the Control Plane Server.
type Client struct {
	baseURL string
	http    *http.Client
}

// NewClient constructs a Control Plane HTTP Client targeting baseURL.
func NewClient(baseURL string, cfg ClientConfig) (*Client, error) {
	baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if baseURL == "" {
		return nil, fmt.Errorf("%w: base_url is empty", ErrInvalidArgument)
	}
	parsed, err := url.Parse(baseURL)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return nil, fmt.Errorf("%w: invalid base_url %q", ErrInvalidArgument, baseURL)
	}

	httpClient := cfg.HTTPClient
	if httpClient == nil {
		timeout := cfg.Timeout
		if timeout <= 0 {
			timeout = defaultClientTimeout
		}
		dialTimeout := cfg.DialTimeout
		if dialTimeout <= 0 {
			dialTimeout = 5 * time.Second
		}
		respHdrTimeout := cfg.ResponseHeaderTimeout
		if respHdrTimeout <= 0 {
			respHdrTimeout = 15 * time.Second
		}
		transport := &http.Transport{
			Proxy: http.ProxyFromEnvironment,
			DialContext: (&net.Dialer{
				Timeout:   dialTimeout,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			ForceAttemptHTTP2:     true,
			MaxIdleConns:          64,
			MaxIdleConnsPerHost:   32,
			IdleConnTimeout:       60 * time.Second,
			TLSHandshakeTimeout:   5 * time.Second,
			ResponseHeaderTimeout: respHdrTimeout,
		}
		httpClient = &http.Client{
			Transport: transport,
			Timeout:   timeout,
		}
	}

	return &Client{
		baseURL: baseURL,
		http:    httpClient,
	}, nil
}

// Health calls GET /v1/health.
func (c *Client) Health(ctx context.Context) error {
	var resp healthResponse
	if err := c.doJSON(ctx, http.MethodGet, "/v1/health", nil, &resp); err != nil {
		return err
	}
	if resp.Status != "ok" {
		return fmt.Errorf("controlplane: unexpected health status %q", resp.Status)
	}
	return nil
}

// RegisterNode calls POST /v1/nodes/register.
func (c *Client) RegisterNode(ctx context.Context, info NodeInfo) (*NodeInfo, error) {
	var out NodeInfo
	if err := c.doJSON(ctx, http.MethodPost, "/v1/nodes/register", info, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Heartbeat calls POST /v1/nodes/heartbeat.
func (c *Client) Heartbeat(ctx context.Context, req HeartbeatRequest) (*NodeInfo, error) {
	var out NodeInfo
	if err := c.doJSON(ctx, http.MethodPost, "/v1/nodes/heartbeat", req, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// ListNodes calls GET /v1/nodes.
func (c *Client) ListNodes(ctx context.Context) ([]*NodeInfo, error) {
	var out listNodesResponse
	if err := c.doJSON(ctx, http.MethodGet, "/v1/nodes", nil, &out); err != nil {
		return nil, err
	}
	return out.Nodes, nil
}

// CreatePartition calls POST /v1/partitions.
func (c *Client) CreatePartition(ctx context.Context, partID string, tier Tier) (*PartitionDescriptor, error) {
	var out PartitionDescriptor
	err := c.doJSON(ctx, http.MethodPost, "/v1/partitions", CreatePartitionRequest{
		PartitionID: partID,
		Tier:        tier,
	}, &out)
	if err != nil {
		return nil, err
	}
	return &out, nil
}

// ListPartitions calls GET /v1/partitions.
func (c *Client) ListPartitions(ctx context.Context) ([]*PartitionDescriptor, error) {
	var out listPartitionsResponse
	if err := c.doJSON(ctx, http.MethodGet, "/v1/partitions", nil, &out); err != nil {
		return nil, err
	}
	return out.Partitions, nil
}

// GetPartition calls GET /v1/partitions/{id}.
func (c *Client) GetPartition(ctx context.Context, partID string) (*PartitionDescriptor, error) {
	var out PartitionDescriptor
	if err := c.doJSON(ctx, http.MethodGet, "/v1/partitions/"+url.PathEscape(partID), nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// RoutePartition calls GET /v1/partitions/{id}/route.
func (c *Client) RoutePartition(ctx context.Context, partID string) (*PartitionRoute, error) {
	var out PartitionRoute
	if err := c.doJSON(ctx, http.MethodGet, "/v1/partitions/"+url.PathEscape(partID)+"/route", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// MigrateTier calls POST /v1/partitions/{id}/migrate.
func (c *Client) MigrateTier(ctx context.Context, partID string, targetTier Tier) (*PartitionDescriptor, error) {
	var out PartitionDescriptor
	err := c.doJSON(ctx, http.MethodPost, "/v1/partitions/"+url.PathEscape(partID)+"/migrate", MigrateTierRequest{
		TargetTier: targetTier,
	}, &out)
	if err != nil {
		return nil, err
	}
	return &out, nil
}

// Reconcile calls POST /v1/reconcile.
func (c *Client) Reconcile(ctx context.Context) ([]PlanAction, error) {
	var out reconcileResponse
	if err := c.doJSON(ctx, http.MethodPost, "/v1/reconcile", nil, &out); err != nil {
		return nil, err
	}
	return out.Actions, nil
}

func (c *Client) doJSON(ctx context.Context, method, path string, reqBody any, respOut any) error {
	if ctx == nil {
		ctx = context.Background()
	}

	var body io.Reader
	if reqBody != nil {
		raw, err := json.Marshal(reqBody)
		if err != nil {
			return fmt.Errorf("controlplane client: encode request: %w", err)
		}
		body = bytes.NewReader(raw)
	}

	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, body)
	if err != nil {
		return fmt.Errorf("controlplane client: build request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()

	rawResp, err := io.ReadAll(io.LimitReader(resp.Body, defaultMaxResponseBytes))
	if err != nil {
		return fmt.Errorf("controlplane client: read response: %w", err)
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return decodeAPIError(resp.StatusCode, rawResp)
	}
	if respOut != nil && len(rawResp) > 0 {
		if err := json.Unmarshal(rawResp, respOut); err != nil {
			return fmt.Errorf("controlplane client: decode response: %w", err)
		}
	}
	return nil
}

func decodeAPIError(status int, raw []byte) error {
	var body apiErrorBody
	_ = json.Unmarshal(raw, &body)
	msg := strings.TrimSpace(body.Error)
	if msg == "" {
		msg = strings.TrimSpace(string(raw))
	}
	if msg == "" {
		msg = http.StatusText(status)
	}
	return &APIError{
		StatusCode: status,
		Code:       body.Code,
		Message:    msg,
		Sentinel:   sentinelForAPIError(status, body.Code),
	}
}

func sentinelForAPIError(status int, code string) error {
	switch code {
	case "invalid_argument":
		return ErrInvalidArgument
	case "not_found":
		return ErrNotFound
	case "already_exists":
		return ErrAlreadyExists
	case "conflict":
		return ErrConflict
	case "no_capacity":
		return ErrNoCapacity
	case "migration_in_progress":
		return ErrMigrationInProgress
	case "not_leader":
		return ErrNotLeader
	case "unsupported_operation":
		return ErrUnsupportedOperation
	}
	switch status {
	case http.StatusBadRequest:
		return ErrInvalidArgument
	case http.StatusNotFound:
		return ErrNotFound
	case http.StatusConflict:
		return ErrConflict
	default:
		return nil
	}
}

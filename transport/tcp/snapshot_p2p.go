package tcp

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"treedb.dev/objstore"

	"github.com/tree-db/treedb-distributed/transport/tlsconfig"
)

const (
	defaultReadHeaderTimeout = 10 * time.Second
	defaultPutReadTimeout    = 60 * time.Second
	defaultMaxPutBytes       = 256 << 20 // 256 MiB
	defaultDialTimeoutP2P    = 10 * time.Second
	defaultRespHeaderTimeout = 30 * time.Second
)

// P2PSnapshotServerConfig configures a peer-to-peer HTTP snapshot server
// backed by a local objstore.Backend (e.g., objstore.FSBackend) for No-S3
// Mode A clusters.
type P2PSnapshotServerConfig struct {
	ListenAddr        string
	Backend           objstore.Backend
	AllowWrites       bool
	MaxPutBytes       int64
	ReadHeaderTimeout time.Duration
	// PutReadTimeout bounds elapsed time to read a PUT request body when
	// AllowWrites is enabled (defaults to 60s).
	PutReadTimeout time.Duration
	TLSConfig      *tls.Config
	// AllowedClientRoles, when non-empty, requires every HTTP request to present
	// a verified mTLS peer certificate carrying one of these TreeDB SAN roles.
	AllowedClientRoles []tlsconfig.Role
	// World optionally supplies a go-dst-kit simulation World for networking
	// and deadlines. Nil defaults to dst.Or(nil).
	World *dst.World
}

// P2PSnapshotServer serves snapshot manifests and immutable objects over HTTP
// directly from a local objstore.Backend so lagging peers can catch up without
// requiring S3.
type P2PSnapshotServer struct {
	world          *dst.World
	backend        objstore.Backend
	allowWrites    bool
	maxPutBytes    int64
	putReadTimeout time.Duration
	ln             net.Listener
	srv            *http.Server
	scheme         string
	addr           string
}

// NewP2PSnapshotServer starts an HTTP/HTTPS peer-to-peer snapshot server.
func NewP2PSnapshotServer(cfg P2PSnapshotServerConfig) (*P2PSnapshotServer, error) {
	if cfg.Backend == nil {
		return nil, errors.New("p2p snapshot server: backend is nil")
	}
	if objstore.SupportsConditional(cfg.Backend) {
		if _, ok := cfg.Backend.(objstore.GetWithETagBackend); !ok {
			return nil, errors.New("p2p snapshot server: conditional backend must implement objstore.GetWithETagBackend for atomic data+ETag serving")
		}
	}
	listenAddr := cfg.ListenAddr
	if listenAddr == "" {
		listenAddr = "127.0.0.1:0"
	}
	readHeaderTimeout := cfg.ReadHeaderTimeout
	if readHeaderTimeout <= 0 {
		readHeaderTimeout = defaultReadHeaderTimeout
	}
	putReadTimeout := cfg.PutReadTimeout
	if putReadTimeout <= 0 {
		putReadTimeout = defaultPutReadTimeout
	}
	maxPutBytes := cfg.MaxPutBytes
	if maxPutBytes <= 0 {
		maxPutBytes = defaultMaxPutBytes
	}

	if err := validateServerTLSConfig(cfg.TLSConfig); err != nil {
		return nil, fmt.Errorf("p2p snapshot server: %w", err)
	}
	if len(cfg.AllowedClientRoles) > 0 && cfg.TLSConfig == nil {
		return nil, errors.New("p2p snapshot server: AllowedClientRoles requires TLSConfig")
	}

	world := dst.Or(cfg.World)
	if dst.Simulated(world) {
		return nil, errors.New("p2p snapshot server: simulated dst.World is not supported with net/http.Server (spawns untracked goroutines); use a real World or dsthttp")
	}
	var (
		ln     net.Listener
		err    error
		scheme = "http"
	)
	ln, err = world.Net().Listen("tcp", listenAddr)
	if err == nil && cfg.TLSConfig != nil {
		scheme = "https"
		ln = tls.NewListener(ln, cfg.TLSConfig.Clone())
	}
	if err != nil {
		return nil, fmt.Errorf("p2p snapshot server: listen %q: %w", listenAddr, err)
	}

	s := &P2PSnapshotServer{
		world:          world,
		backend:        cfg.Backend,
		allowWrites:    cfg.AllowWrites,
		maxPutBytes:    maxPutBytes,
		putReadTimeout: putReadTimeout,
		ln:             ln,
		scheme:         scheme,
		addr:           ln.Addr().String(),
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/obj", s.handleObj)
	var handler http.Handler = mux
	if len(cfg.AllowedClientRoles) > 0 {
		handler = tlsconfig.RequireRoleMiddleware(true, cfg.AllowedClientRoles...)(mux)
	}
	s.srv = &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: readHeaderTimeout,
	}

	world.Go(func() {
		_ = s.srv.Serve(ln)
	})
	return s, nil
}

// Addr returns the listener's bound host:port address.
func (s *P2PSnapshotServer) Addr() string {
	return s.addr
}

// URL returns the base HTTP/HTTPS URL of the server.
func (s *P2PSnapshotServer) URL() string {
	return s.scheme + "://" + s.addr
}

// Close gracefully shuts down the HTTP snapshot server.
func (s *P2PSnapshotServer) Close(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	return s.srv.Shutdown(ctx)
}

func validateP2PKey(raw string) (string, error) {
	if raw == "" {
		return "", errors.New("empty key")
	}
	if strings.HasPrefix(raw, "/") || strings.Contains(raw, "\\") {
		return "", fmt.Errorf("invalid key %q", raw)
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] < 0x20 || raw[i] == 0x7f {
			return "", fmt.Errorf("control character in key %q", raw)
		}
	}
	for _, seg := range strings.Split(raw, "/") {
		if seg == ".." || seg == "." || seg == "" {
			return "", fmt.Errorf("invalid path segment in key %q", raw)
		}
	}
	return raw, nil
}

func parseSingleByteRange(hdr string) (start, end int64, ok bool) {
	hdr = strings.TrimSpace(hdr)
	if !strings.HasPrefix(hdr, "bytes=") {
		return 0, 0, false
	}
	spec := strings.TrimPrefix(hdr, "bytes=")
	if strings.Contains(spec, ",") {
		return 0, 0, false
	}
	parts := strings.SplitN(spec, "-", 2)
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return 0, 0, false
	}
	s, err1 := strconv.ParseInt(parts[0], 10, 64)
	e, err2 := strconv.ParseInt(parts[1], 10, 64)
	if err1 != nil || err2 != nil || s < 0 || e < s {
		return 0, 0, false
	}
	return s, e, true
}

func (s *P2PSnapshotServer) handleObj(w http.ResponseWriter, r *http.Request) {
	key, err := validateP2PKey(r.URL.Query().Get("key"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	ctx := r.Context()

	switch r.Method {
	case http.MethodHead:
		meta, err := s.backend.Stat(ctx, key)
		if errors.Is(err, objstore.ErrNotFound) {
			http.NotFound(w, r)
			return
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if meta.ETag != "" {
			w.Header().Set("ETag", formatETagHeader(meta.ETag))
		}
		w.Header().Set("Content-Length", strconv.FormatInt(meta.Size, 10))
		w.WriteHeader(http.StatusOK)

	case http.MethodGet:
		if rng := r.Header.Get("Range"); rng != "" {
			start, end, ok := parseSingleByteRange(rng)
			if !ok {
				http.Error(w, "invalid Range header", http.StatusRequestedRangeNotSatisfiable)
				return
			}
			var length int64
			if end-start == math.MaxInt64 {
				length = math.MaxInt64
			} else {
				length = end - start + 1
			}
			var (
				data      []byte
				totalSize int64
				etag      string
			)
			if vrb, ok := s.backend.(objstore.VerifiedRangeBackend); ok {
				// Derive range bytes, total size, and ETag atomically from one
				// backend representation snapshot (no racy separate Stat call).
				resp, err := vrb.GetRangeVerified(ctx, key, start, length, -1, "")
				if errors.Is(err, objstore.ErrNotFound) {
					http.NotFound(w, r)
					return
				}
				if errors.Is(err, objstore.ErrRemoteSnapshotStale) {
					http.Error(w, "range out of bounds", http.StatusRequestedRangeNotSatisfiable)
					return
				}
				if err != nil {
					http.Error(w, err.Error(), http.StatusInternalServerError)
					return
				}
				data = resp.Data
				totalSize = resp.TotalSize
				etag = resp.ETag
			} else {
				var full []byte
				if gwe, ok := s.backend.(objstore.GetWithETagBackend); ok {
					full, etag, err = gwe.GetWithETag(ctx, key)
				} else {
					full, err = s.backend.Get(ctx, key)
					etag = ""
				}
				if errors.Is(err, objstore.ErrNotFound) {
					http.NotFound(w, r)
					return
				}
				if err != nil {
					http.Error(w, err.Error(), http.StatusInternalServerError)
					return
				}
				totalSize = int64(len(full))
				if totalSize <= 0 || start >= totalSize {
					w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", totalSize))
					http.Error(w, "range out of bounds", http.StatusRequestedRangeNotSatisfiable)
					return
				}
				if end >= totalSize {
					end = totalSize - 1
				}
				data = full[start : end+1]
			}
			if len(data) == 0 {
				w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", totalSize))
				http.Error(w, "range out of bounds", http.StatusRequestedRangeNotSatisfiable)
				return
			}
			if etag != "" {
				w.Header().Set("ETag", formatETagHeader(etag))
			}
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, start+int64(len(data))-1, totalSize))
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(data)
			return
		}

		var (
			data []byte
			etag string
		)
		if gwe, ok := s.backend.(objstore.GetWithETagBackend); ok {
			data, etag, err = gwe.GetWithETag(ctx, key)
		} else {
			// Never synthesize an ETag via a separate Stat() call after Get():
			// a concurrent publish between Get and Stat would pair old bytes
			// with a newer ETag. Return an empty ETag instead.
			data, err = s.backend.Get(ctx, key)
			etag = ""
		}
		if errors.Is(err, objstore.ErrNotFound) {
			http.NotFound(w, r)
			return
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if etag != "" {
			w.Header().Set("ETag", formatETagHeader(etag))
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(data)

	case http.MethodPut:
		if !s.allowWrites {
			http.Error(w, "writes disabled on read-only P2P snapshot server", http.StatusForbidden)
			return
		}
		if s.putReadTimeout > 0 {
			rc := http.NewResponseController(w)
			_ = rc.SetReadDeadline(s.world.Now().Add(s.putReadTimeout))
		}
		r.Body = http.MaxBytesReader(w, r.Body, s.maxPutBytes)
		data, err := io.ReadAll(r.Body)
		if err != nil {
			var maxErr *http.MaxBytesError
			if errors.As(err, &maxErr) {
				http.Error(w, "payload too large", http.StatusRequestEntityTooLarge)
				return
			}
			var netErr net.Error
			if errors.As(err, &netErr) && netErr.Timeout() {
				http.Error(w, "request body read timeout", http.StatusRequestTimeout)
				return
			}
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		ct := r.Header.Get("Content-Type")
		if ct == "" {
			ct = "application/octet-stream"
		}
		if err := s.backend.Put(ctx, key, data, ct); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		// Never synthesize a PUT response ETag via a separate Stat() call, which
		// could observe a newer concurrent overwrite.
		w.WriteHeader(http.StatusOK)

	default:
		w.Header().Set("Allow", "GET, HEAD, PUT")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func formatETagHeader(etag string) string {
	trimmed := strings.TrimSpace(etag)
	if trimmed == "" {
		return ""
	}
	if strings.HasPrefix(trimmed, "\"") && strings.HasSuffix(trimmed, "\"") {
		return trimmed
	}
	return "\"" + strings.Trim(trimmed, "\"") + "\""
}

func cleanETagHeader(etag string) string {
	trimmed := strings.TrimSpace(etag)
	trimmed = strings.TrimPrefix(trimmed, "W/")
	return strings.Trim(trimmed, "\"")
}

// P2PSnapshotClient implements objstore.Backend and objstore.GetWithETagBackend
// against a remote P2PSnapshotServer so replication.InstallSnapshotCut works
// peer-to-peer with zero S3 dependency.
type P2PSnapshotClient struct {
	baseURL string
	client  *http.Client
}

var (
	_ objstore.Backend            = (*P2PSnapshotClient)(nil)
	_ objstore.GetWithETagBackend = (*P2PSnapshotClient)(nil)
)

// NewP2PSnapshotHTTPClient builds a bounded *http.Client suitable for
// P2PSnapshotClient (with no whole-transfer timeout so large snapshots rely on
// request contexts). When tlsCfg is non-nil, HTTPS connections use tlsCfg.
func NewP2PSnapshotHTTPClient(tlsCfg *tls.Config) *http.Client {
	// Use phase-specific transport timeouts without a fixed whole-transfer
	// http.Client.Timeout so large snapshot downloads rely on the caller's
	// context deadline rather than failing after 30s mid-body.
	var tr *http.Transport
	if base, ok := http.DefaultTransport.(*http.Transport); ok {
		tr = base.Clone()
	} else {
		tr = &http.Transport{}
	}
	tr.DialContext = (&net.Dialer{
		Timeout:   defaultDialTimeoutP2P,
		KeepAlive: 30 * time.Second,
	}).DialContext
	tr.TLSHandshakeTimeout = defaultDialTimeoutP2P
	tr.ResponseHeaderTimeout = defaultRespHeaderTimeout
	if tlsCfg != nil {
		tr.TLSClientConfig = tlsCfg.Clone()
	}
	return &http.Client{
		Transport: tr,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

// NewP2PSnapshotClientWithTLS constructs a P2PSnapshotClient configured with
// tlsCfg (or plaintext defaults when tlsCfg is nil).
func NewP2PSnapshotClientWithTLS(baseURL string, tlsCfg *tls.Config) (*P2PSnapshotClient, error) {
	return NewP2PSnapshotClient(baseURL, NewP2PSnapshotHTTPClient(tlsCfg))
}

// NewP2PSnapshotHTTPClientWithBundle builds a bounded *http.Client backed by
// bundle.DialTLSContext so every new HTTPS connection verifies DNS+IP SANs
// natively against hot-reloaded RootCAs with a bounded handshake timeout.
func NewP2PSnapshotHTTPClientWithBundle(bundle *tlsconfig.DynamicCertBundle, opts tlsconfig.ClientOptions) *http.Client {
	hc := NewP2PSnapshotHTTPClient(nil)
	if bundle == nil {
		return hc
	}
	if tr, ok := hc.Transport.(*http.Transport); ok {
		tr.DialTLSContext = bundle.DialTLSContext(defaultDialTimeoutP2P, opts)
	}
	return hc
}

// NewP2PSnapshotClientWithBundle constructs a P2PSnapshotClient using
// bundle.DialTLSContext for native DNS+IP SAN verification and CA hot-reload.
func NewP2PSnapshotClientWithBundle(baseURL string, bundle *tlsconfig.DynamicCertBundle, opts tlsconfig.ClientOptions) (*P2PSnapshotClient, error) {
	return NewP2PSnapshotClient(baseURL, NewP2PSnapshotHTTPClientWithBundle(bundle, opts))
}

// NewP2PSnapshotClient constructs a P2PSnapshotClient targeting baseURL.
func NewP2PSnapshotClient(baseURL string, client *http.Client) (*P2PSnapshotClient, error) {
	trimmed := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if trimmed == "" {
		return nil, errors.New("p2p snapshot client: baseURL is empty")
	}
	parsed, err := url.Parse(trimmed)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" ||
		parsed.RawQuery != "" || parsed.Fragment != "" || parsed.ForceQuery || strings.ContainsAny(trimmed, "?#") {
		return nil, fmt.Errorf("p2p snapshot client: invalid baseURL %q", baseURL)
	}
	if client == nil {
		client = NewP2PSnapshotHTTPClient(nil)
	}
	return &P2PSnapshotClient{
		baseURL: trimmed,
		client:  client,
	}, nil
}

func (c *P2PSnapshotClient) objURL(key string) (string, error) {
	clean, err := validateP2PKey(key)
	if err != nil {
		return "", fmt.Errorf("p2p snapshot client: %w", err)
	}
	return c.baseURL + "/obj?key=" + url.QueryEscape(clean), nil
}

// Put uploads an object to a P2PSnapshotServer configured with AllowWrites=true.
func (c *P2PSnapshotClient) Put(ctx context.Context, key string, data []byte, contentType string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	u, err := c.objURL(key)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, u, bytes.NewReader(data))
	if err != nil {
		return err
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusCreated || resp.StatusCode == http.StatusNoContent {
		if resp.Request != nil && resp.Request.Method != http.MethodPut {
			return fmt.Errorf("p2p snapshot client: PUT %q redirected to %s (write not acknowledged)", key, resp.Request.Method)
		}
		return nil
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
	return fmt.Errorf("p2p snapshot client: PUT %q: status %d: %s", key, resp.StatusCode, strings.TrimSpace(string(body)))
}

// Get downloads the full object for key.
func (c *P2PSnapshotClient) Get(ctx context.Context, key string) ([]byte, error) {
	data, _, err := c.GetWithETag(ctx, key)
	return data, err
}

// GetWithETag downloads the full object and its response ETag atomically.
func (c *P2PSnapshotClient) GetWithETag(ctx context.Context, key string) ([]byte, string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	u, err := c.objURL(key)
	if err != nil {
		return nil, "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, "", err
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, "", objstore.ErrNotFound
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return nil, "", fmt.Errorf("p2p snapshot client: GET %q: status %d: %s", key, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var data []byte
	if resp.ContentLength >= 0 && resp.ContentLength <= 64<<20 {
		data = make([]byte, resp.ContentLength)
		if _, err := io.ReadFull(resp.Body, data); err != nil {
			return nil, "", err
		}
	} else {
		data, err = io.ReadAll(resp.Body)
		if err != nil {
			return nil, "", err
		}
	}
	return data, cleanETagHeader(resp.Header.Get("ETag")), nil
}

// GetRange downloads [offset, offset+length) via HTTP Range / 206 Partial Content.
func (c *P2PSnapshotClient) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if offset < 0 || length < 0 {
		return nil, fmt.Errorf("p2p snapshot client: invalid range offset=%d length=%d", offset, length)
	}
	if length == 0 {
		return []byte{}, nil
	}
	u, err := c.objURL(key)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", offset, offset+length-1))
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, objstore.ErrNotFound
	}
	if resp.StatusCode != http.StatusPartialContent {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return nil, fmt.Errorf("p2p snapshot client: GET range %q: expected 206, got %d: %s", key, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	crStart, crEnd, crTotal, err := parseContentRangeHeader(resp.Header.Get("Content-Range"))
	if err != nil {
		return nil, fmt.Errorf("p2p snapshot client: GET range %q: %w", key, err)
	}
	if crStart != offset || crEnd < crStart || crEnd >= crTotal {
		return nil, fmt.Errorf("p2p snapshot client: GET range %q: Content-Range %d-%d/%d does not match requested offset %d", key, crStart, crEnd, crTotal, offset)
	}
	wantLen := crEnd - crStart + 1
	if wantLen > length {
		return nil, fmt.Errorf("p2p snapshot client: GET range %q: Content-Range span %d exceeds requested length %d", key, wantLen, length)
	}
	data := make([]byte, wantLen)
	n, err := io.ReadFull(resp.Body, data)
	if err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, fmt.Errorf("p2p snapshot client: GET range %q: body length %d != Content-Range span %d", key, n, wantLen)
		}
		return nil, err
	}
	var extra [1]byte
	if en, eerr := resp.Body.Read(extra[:]); en > 0 {
		return nil, fmt.Errorf("p2p snapshot client: GET range %q: body length > Content-Range span %d", key, wantLen)
	} else if eerr != nil && !errors.Is(eerr, io.EOF) {
		return nil, eerr
	}
	return data, nil
}

func parseContentRangeHeader(hdr string) (start, end, total int64, err error) {
	h := strings.TrimSpace(hdr)
	if !strings.HasPrefix(h, "bytes ") {
		return 0, 0, 0, fmt.Errorf("invalid Content-Range %q", hdr)
	}
	rest := strings.TrimSpace(strings.TrimPrefix(h, "bytes "))
	slash := strings.IndexByte(rest, '/')
	if slash <= 0 || slash == len(rest)-1 {
		return 0, 0, 0, fmt.Errorf("invalid Content-Range %q", hdr)
	}
	rangePart := rest[:slash]
	totalPart := rest[slash+1:]
	dash := strings.IndexByte(rangePart, '-')
	if dash <= 0 || dash == len(rangePart)-1 {
		return 0, 0, 0, fmt.Errorf("invalid Content-Range %q", hdr)
	}
	start, err = strconv.ParseInt(rangePart[:dash], 10, 64)
	if err != nil || start < 0 {
		return 0, 0, 0, fmt.Errorf("invalid Content-Range start in %q", hdr)
	}
	end, err = strconv.ParseInt(rangePart[dash+1:], 10, 64)
	if err != nil || end < start {
		return 0, 0, 0, fmt.Errorf("invalid Content-Range end in %q", hdr)
	}
	total, err = strconv.ParseInt(totalPart, 10, 64)
	if err != nil || total <= 0 || end >= total {
		return 0, 0, 0, fmt.Errorf("invalid Content-Range total in %q", hdr)
	}
	return start, end, total, nil
}

// Stat returns size and ETag metadata for key via HTTP HEAD.
func (c *P2PSnapshotClient) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	u, err := c.objURL(key)
	if err != nil {
		return objstore.ObjectMeta{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, u, nil)
	if err != nil {
		return objstore.ObjectMeta{}, err
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return objstore.ObjectMeta{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return objstore.ObjectMeta{}, objstore.ErrNotFound
	}
	if resp.StatusCode != http.StatusOK {
		return objstore.ObjectMeta{}, fmt.Errorf("p2p snapshot client: HEAD %q: status %d", key, resp.StatusCode)
	}
	size := resp.ContentLength
	if size < 0 {
		if rawLen := resp.Header.Get("Content-Length"); rawLen != "" {
			if parsed, parseErr := strconv.ParseInt(rawLen, 10, 64); parseErr == nil {
				size = parsed
			}
		}
	}
	return objstore.ObjectMeta{
		Size: size,
		ETag: cleanETagHeader(resp.Header.Get("ETag")),
	}, nil
}

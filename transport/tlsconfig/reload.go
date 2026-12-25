// Package tlsconfig provides pure-Go TLS 1.3 configuration, lock-free atomic
// X.509 certificate and CA bundle hot-reloading, and SAN role-based peer
// authorization for TreeDB cluster channels.
package tlsconfig

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	// DefaultReloadCheckInterval is the default background polling interval used
	// by DynamicCertBundle to detect rotated certificates/CA bundles on disk.
	DefaultReloadCheckInterval = 5 * time.Second

	defaultTLSHandshakeTimeout = 5 * time.Second
)

// AlertAccessDenied is the RFC 8446 TLS 1.3 access_denied(49) alert code.
const AlertAccessDenied = tls.AlertError(49)

// Role identifies the cluster authorization role encoded in an X.509 SAN.
type Role string

const (
	RoleNode         Role = "node"
	RoleSafekeeper   Role = "safekeeper"
	RoleControlPlane Role = "controlplane"
	RoleClient       Role = "client"
)

var (
	// ErrInvalidConfig is returned when TLS file paths or flags are inconsistent.
	ErrInvalidConfig = errors.New("tlsconfig: invalid TLS configuration")
	// ErrMissingIdentity is returned when a peer certificate has no valid TreeDB SAN role.
	ErrMissingIdentity = errors.New("tlsconfig: peer certificate missing treedb role SAN")
	// ErrUnauthorizedRole is returned when a peer certificate role is not permitted.
	ErrUnauthorizedRole = errors.New("tlsconfig: peer certificate role unauthorized")
)

// Identity represents a parsed TreeDB cluster identity from an X.509 SAN.
type Identity struct {
	Role Role
	ID   string
	Raw  string
}

// RoleAuthError reports a peer role authorization failure while also unwrapping
// to AlertAccessDenied so crypto/tls emits an RFC 8446 access_denied alert.
type RoleAuthError struct {
	Sentinel error
	Detail   string
}

func (e *RoleAuthError) Error() string {
	if e == nil {
		return ""
	}
	if e.Detail != "" {
		return e.Sentinel.Error() + ": " + e.Detail
	}
	return e.Sentinel.Error()
}

func (e *RoleAuthError) Unwrap() []error {
	if e == nil {
		return nil
	}
	return []error{e.Sentinel, AlertAccessDenied}
}

// ParseRole parses a canonical TreeDB TLS role name.
func ParseRole(raw string) (Role, bool) {
	return parseRoleExact(strings.TrimSpace(raw))
}

func parseRoleExact(raw string) (Role, bool) {
	switch Role(strings.ToLower(raw)) {
	case RoleNode:
		return RoleNode, true
	case RoleSafekeeper:
		return RoleSafekeeper, true
	case RoleControlPlane:
		return RoleControlPlane, true
	case RoleClient:
		return RoleClient, true
	default:
		return "", false
	}
}

func isValidIDSegment(id string) bool {
	if id == "" || id == "." || id == ".." {
		return false
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		if c <= 0x20 || c >= 0x7f || c == '/' || c == '\\' {
			return false
		}
	}
	return true
}

func isValidSPIFFETrustDomain(host string) bool {
	if host == "" || len(host) > 255 {
		return false
	}
	for i := 0; i < len(host); i++ {
		c := host[i]
		isLower := c >= 'a' && c <= 'z'
		isDigit := c >= '0' && c <= '9'
		if !isLower && !isDigit && c != '.' && c != '-' && c != '_' {
			return false
		}
	}
	if host[0] == '.' || host[len(host)-1] == '.' || strings.Contains(host, "..") {
		return false
	}
	return true
}

func isValidRFC1123Label(label string) bool {
	if len(label) == 0 || len(label) > 63 {
		return false
	}
	isAlnum := func(c byte) bool {
		return (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')
	}
	if !isAlnum(label[0]) || !isAlnum(label[len(label)-1]) {
		return false
	}
	for i := 1; i < len(label)-1; i++ {
		c := label[i]
		if !isAlnum(c) && c != '-' {
			return false
		}
	}
	return true
}

// FormatRoleURI formats the canonical URI SAN identity:
// treedb://role/{node|safekeeper|controlplane|client}/<id>.
func FormatRoleURI(role Role, id string) string {
	return "treedb://role/" + string(role) + "/" + id
}

// ParseRoleURI parses a TreeDB URI SAN (treedb://role/<role>/<id>) or
// SPIFFE URI SAN (spiffe://<trust-domain>/role/<role>/<id>).
func ParseRoleURI(raw string) (Identity, bool) {
	if raw == "" || strings.TrimSpace(raw) != raw {
		return Identity{}, false
	}
	u, err := url.Parse(raw)
	if err != nil {
		return Identity{}, false
	}
	return parseRoleParsedURI(u, raw)
}

func parseRoleParsedURI(u *url.URL, raw string) (Identity, bool) {
	if u == nil || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.Opaque != "" {
		return Identity{}, false
	}
	// Reject percent-encoded path tricks (e.g. %20, %2f, %2e).
	if u.RawPath != "" && u.RawPath != u.Path {
		return Identity{}, false
	}
	scheme := strings.ToLower(u.Scheme)
	switch scheme {
	case "treedb":
		if !strings.EqualFold(u.Host, "role") || strings.ContainsRune(u.Host, ':') {
			return Identity{}, false
		}
		if !strings.HasPrefix(u.Path, "/") {
			return Identity{}, false
		}
		trimmed := strings.TrimPrefix(u.Path, "/")
		slash := strings.IndexByte(trimmed, '/')
		if slash <= 0 || slash == len(trimmed)-1 {
			return Identity{}, false
		}
		rolePart := trimmed[:slash]
		idPart := trimmed[slash+1:]
		if !isValidIDSegment(idPart) {
			return Identity{}, false
		}
		role, ok := parseRoleExact(rolePart)
		if !ok {
			return Identity{}, false
		}
		if raw == "" {
			raw = u.String()
		}
		return Identity{Role: role, ID: idPart, Raw: raw}, true

	case "spiffe":
		if !isValidSPIFFETrustDomain(u.Host) {
			return Identity{}, false
		}
		if !strings.HasPrefix(u.Path, "/role/") {
			return Identity{}, false
		}
		rest := strings.TrimPrefix(u.Path, "/role/")
		slash := strings.IndexByte(rest, '/')
		if slash <= 0 || slash == len(rest)-1 {
			return Identity{}, false
		}
		rolePart := rest[:slash]
		idPart := rest[slash+1:]
		if !isValidIDSegment(idPart) {
			return Identity{}, false
		}
		role, ok := parseRoleExact(rolePart)
		if !ok {
			return Identity{}, false
		}
		if raw == "" {
			raw = u.String()
		}
		return Identity{Role: role, ID: idPart, Raw: raw}, true

	default:
		return Identity{}, false
	}
}

// ParseRoleDNS parses a strict RFC-1123 DNS SAN fallback of the form:
//   - <id>.<role>.treedb
//   - <id>.<role>.treedb.internal
//   - <id>.<role>.treedb.local
//
// Wildcards (*), empty/malformed labels (..), whitespace, and non-RFC-1123
// characters are rejected.
func ParseRoleDNS(dns string) (Identity, bool) {
	if dns == "" || strings.TrimSpace(dns) != dns {
		return Identity{}, false
	}
	lower := strings.ToLower(dns)
	if strings.HasSuffix(lower, ".") {
		lower = strings.TrimSuffix(lower, ".")
	}
	if lower == "" || strings.HasPrefix(lower, ".") || strings.HasSuffix(lower, ".") {
		return Identity{}, false
	}
	var prefix string
	switch {
	case strings.HasSuffix(lower, ".treedb.internal"):
		prefix = strings.TrimSuffix(lower, ".treedb.internal")
	case strings.HasSuffix(lower, ".treedb.local"):
		prefix = strings.TrimSuffix(lower, ".treedb.local")
	case strings.HasSuffix(lower, ".treedb"):
		prefix = strings.TrimSuffix(lower, ".treedb")
	default:
		return Identity{}, false
	}
	dot := strings.LastIndexByte(prefix, '.')
	if dot <= 0 || dot == len(prefix)-1 {
		return Identity{}, false
	}
	idPart := prefix[:dot]
	rolePart := prefix[dot+1:]
	role, ok := parseRoleExact(rolePart)
	if !ok {
		return Identity{}, false
	}
	// Validate every DNS label in idPart strictly under RFC 1123 (rejects '*', '..', etc.).
	start := 0
	for i := 0; i <= len(idPart); i++ {
		if i == len(idPart) || idPart[i] == '.' {
			if !isValidRFC1123Label(idPart[start:i]) {
				return Identity{}, false
			}
			start = i + 1
		}
	}
	return Identity{Role: role, ID: idPart, Raw: dns}, true
}

// ExtractIdentities returns all TreeDB role identities present in cert's URI
// and DNS SANs.
func ExtractIdentities(cert *x509.Certificate) []Identity {
	if cert == nil {
		return nil
	}
	var out []Identity
	for _, u := range cert.URIs {
		if id, ok := parseRoleParsedURI(u, ""); ok {
			out = append(out, id)
		}
	}
	for _, dns := range cert.DNSNames {
		if id, ok := ParseRoleDNS(dns); ok {
			out = append(out, id)
		}
	}
	return out
}

func roleAllowed(r Role, allowed []Role) bool {
	for _, a := range allowed {
		if r == a {
			return true
		}
	}
	return false
}

// AuthorizeCert verifies that cert carries a consistent TreeDB role SAN
// matching allowedRoles. When explicit treedb:// or spiffe:// URI SANs are
// present, authorization uses ONLY those explicit URI SANs (ignoring DNS SAN
// fallbacks). Conflicting role SANs fail closed. On the authorized fast path it
// performs zero heap allocations.
func AuthorizeCert(cert *x509.Certificate, allowedRoles ...Role) (Identity, error) {
	if cert == nil {
		return Identity{}, &RoleAuthError{Sentinel: ErrMissingIdentity, Detail: "nil peer certificate"}
	}
	if len(allowedRoles) == 0 {
		return Identity{}, &RoleAuthError{Sentinel: ErrUnauthorizedRole, Detail: "no allowed roles configured"}
	}

	// Pass 1: Explicit URI SANs take strict precedence over DNS fallbacks.
	var (
		uriFound bool
		uriIdent Identity
	)
	for _, u := range cert.URIs {
		if id, ok := parseRoleParsedURI(u, ""); ok {
			if !uriFound {
				uriFound = true
				uriIdent = id
			} else if id.Role != uriIdent.Role {
				return Identity{}, &RoleAuthError{
					Sentinel: ErrUnauthorizedRole,
					Detail:   fmt.Sprintf("conflicting URI role SANs %q and %q", uriIdent.Role, id.Role),
				}
			}
		}
	}
	if uriFound {
		if roleAllowed(uriIdent.Role, allowedRoles) {
			return uriIdent, nil
		}
		return Identity{}, &RoleAuthError{
			Sentinel: ErrUnauthorizedRole,
			Detail:   fmt.Sprintf("role %q not in allowed %v", uriIdent.Role, allowedRoles),
		}
	}

	// Pass 2: DNS SAN fallback when no explicit role URI SAN is present.
	var (
		dnsFound bool
		dnsIdent Identity
	)
	for _, dns := range cert.DNSNames {
		if id, ok := ParseRoleDNS(dns); ok {
			if !dnsFound {
				dnsFound = true
				dnsIdent = id
			} else if id.Role != dnsIdent.Role {
				return Identity{}, &RoleAuthError{
					Sentinel: ErrUnauthorizedRole,
					Detail:   fmt.Sprintf("conflicting DNS role SANs %q and %q", dnsIdent.Role, id.Role),
				}
			}
		}
	}
	if dnsFound {
		if roleAllowed(dnsIdent.Role, allowedRoles) {
			return dnsIdent, nil
		}
		return Identity{}, &RoleAuthError{
			Sentinel: ErrUnauthorizedRole,
			Detail:   fmt.Sprintf("role %q not in allowed %v", dnsIdent.Role, allowedRoles),
		}
	}

	return Identity{}, &RoleAuthError{Sentinel: ErrMissingIdentity, Detail: fmt.Sprintf("subject=%q", cert.Subject.CommonName)}
}

// AuthorizeConnectionState verifies the cryptographically verified leaf
// certificate in state against allowedRoles.
func AuthorizeConnectionState(state *tls.ConnectionState, allowedRoles ...Role) (Identity, error) {
	if state == nil {
		return Identity{}, &RoleAuthError{Sentinel: ErrMissingIdentity, Detail: "plaintext connection"}
	}
	if len(state.VerifiedChains) == 0 || len(state.VerifiedChains[0]) == 0 {
		return Identity{}, &RoleAuthError{Sentinel: ErrMissingIdentity, Detail: "unverified peer certificate chain"}
	}
	return AuthorizeCert(state.VerifiedChains[0][0], allowedRoles...)
}

// Config configures a DynamicCertBundle.
type Config struct {
	CertFile            string                           `json:"cert_file,omitempty"`
	KeyFile             string                           `json:"key_file,omitempty"`
	CAFile              string                           `json:"ca_file,omitempty"`
	RequireClientCert   bool                             `json:"require_client_cert,omitempty"`
	ServerName          string                           `json:"server_name,omitempty"`
	ReloadCheckInterval time.Duration                    `json:"reload_check_interval,omitempty"`
	EnableSIGHUP        bool                             `json:"enable_sighup,omitempty"`
	Now                 func() time.Time                 `json:"-"`
	Logger              func(format string, args ...any) `json:"-"`
}

// Enabled reports whether any TLS parameter is configured.
func (c Config) Enabled() bool {
	return strings.TrimSpace(c.CertFile) != "" ||
		strings.TrimSpace(c.KeyFile) != "" ||
		strings.TrimSpace(c.CAFile) != "" ||
		c.RequireClientCert
}

// Validate checks that TLS file paths and flags form a coherent configuration.
func (c Config) Validate() error {
	if !c.Enabled() {
		return nil
	}
	cert := strings.TrimSpace(c.CertFile)
	key := strings.TrimSpace(c.KeyFile)
	ca := strings.TrimSpace(c.CAFile)
	if (cert == "") != (key == "") {
		return fmt.Errorf("%w: cert_file and key_file must both be set together", ErrInvalidConfig)
	}
	if c.RequireClientCert {
		if cert == "" || key == "" {
			return fmt.Errorf("%w: require_client_cert requires cert_file and key_file", ErrInvalidConfig)
		}
		if ca == "" {
			return fmt.Errorf("%w: require_client_cert requires ca_file", ErrInvalidConfig)
		}
	}
	return nil
}

// ServerOptions customizes a server *tls.Config built by DynamicCertBundle.
type ServerOptions struct {
	// RequireClientCert overrides Config.RequireClientCert when non-nil.
	RequireClientCert *bool
	// AllowedClientRoles, when non-empty, rejects peer handshakes whose
	// verified leaf certificate lacks one of the listed SAN roles with
	// AlertAccessDenied.
	AllowedClientRoles []Role
	// NextProtos optionally sets ALPN protocols.
	NextProtos []string
}

// ClientOptions customizes a client *tls.Config or DialTLSContext built by
// DynamicCertBundle.
type ClientOptions struct {
	// ServerName overrides Config.ServerName when non-empty.
	ServerName string
	// AllowedServerRoles, when non-empty, rejects server certificates whose
	// verified leaf lacks one of the listed SAN roles.
	AllowedServerRoles []Role
	// NextProtos optionally sets ALPN protocols.
	NextProtos []string
	// HandshakeTimeout bounds TLS handshakes inside DialTLSContext (defaults to 5s).
	HandshakeTimeout time.Duration
}

type certSnapshot struct {
	cert               *tls.Certificate
	leaf               *x509.Certificate
	caPool             *x509.CertPool
	ticketKey          [32]byte
	clientSessionCache tls.ClientSessionCache
	digest             [32]byte
	loadedAt           time.Time
	generation         uint64
}

type cachedServerTLS struct {
	gen uint64
	cfg *tls.Config
}

type dynamicSessionCache struct {
	b *DynamicCertBundle
}

func (c dynamicSessionCache) Get(sessionKey string) (*tls.ClientSessionState, bool) {
	if c.b == nil {
		return nil, false
	}
	snap := c.b.snap.Load()
	if snap == nil || snap.clientSessionCache == nil {
		return nil, false
	}
	return snap.clientSessionCache.Get(sessionKey)
}

func (c dynamicSessionCache) Put(sessionKey string, cs *tls.ClientSessionState) {
	if c.b == nil {
		return
	}
	snap := c.b.snap.Load()
	if snap == nil || snap.clientSessionCache == nil {
		return
	}
	snap.clientSessionCache.Put(sessionKey, cs)
}

// DynamicCertBundle manages an atomically hot-reloaded X.509 certificate,
// private key, and optional root CA pool backed by a lock-free atomic.Pointer.
type DynamicCertBundle struct {
	cfg  Config
	snap atomic.Pointer[certSnapshot]

	reloadMu sync.Mutex

	ctx       context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	closeOnce sync.Once
}

// NewDynamicCertBundle loads the initial X.509 keypair and CA bundle from disk
// and optionally starts background hot-reload watching (polling + SIGHUP).
func NewDynamicCertBundle(cfg Config) (*DynamicCertBundle, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if !cfg.Enabled() {
		return nil, fmt.Errorf("%w: empty TLS configuration", ErrInvalidConfig)
	}
	norm := cfg
	norm.CertFile = strings.TrimSpace(norm.CertFile)
	norm.KeyFile = strings.TrimSpace(norm.KeyFile)
	norm.CAFile = strings.TrimSpace(norm.CAFile)
	norm.ServerName = strings.TrimSpace(norm.ServerName)
	if norm.ReloadCheckInterval == 0 {
		norm.ReloadCheckInterval = DefaultReloadCheckInterval
	}

	ctx, cancel := context.WithCancel(context.Background())
	b := &DynamicCertBundle{
		cfg:    norm,
		ctx:    ctx,
		cancel: cancel,
	}

	if err := b.Reload(); err != nil {
		cancel()
		return nil, err
	}

	if norm.ReloadCheckInterval > 0 || norm.EnableSIGHUP {
		b.startWatcher()
	}
	return b, nil
}

func (b *DynamicCertBundle) now() time.Time {
	if b != nil && b.cfg.Now != nil {
		return b.cfg.Now()
	}
	return time.Now()
}

func (b *DynamicCertBundle) logf(format string, args ...any) {
	if b != nil && b.cfg.Logger != nil {
		b.cfg.Logger(format, args...)
	}
}

func (b *DynamicCertBundle) startWatcher() {
	var sighupCh chan os.Signal
	if b.cfg.EnableSIGHUP {
		sighupCh = make(chan os.Signal, 1)
		signal.Notify(sighupCh, syscall.SIGHUP)
	}

	b.wg.Add(1)
	go func() {
		defer b.wg.Done()
		if sighupCh != nil {
			defer signal.Stop(sighupCh)
		}
		var tickCh <-chan time.Time
		if b.cfg.ReloadCheckInterval > 0 {
			ticker := time.NewTicker(b.cfg.ReloadCheckInterval)
			defer ticker.Stop()
			tickCh = ticker.C
		}
		for {
			select {
			case <-b.ctx.Done():
				return
			case <-tickCh:
				if err := b.Reload(); err != nil {
					b.logf("tlsconfig: background reload rejected (retaining previous valid cert): %v", err)
				}
			case <-sighupCh:
				if err := b.Reload(); err != nil {
					b.logf("tlsconfig: SIGHUP reload rejected (retaining previous valid cert): %v", err)
				}
			}
		}
	}()
}

// Close stops background hot-reload watchers and waits for cleanup.
func (b *DynamicCertBundle) Close() error {
	if b == nil {
		return nil
	}
	b.closeOnce.Do(func() {
		b.cancel()
		b.wg.Wait()
	})
	return nil
}

func computeBundleDigest(certPEM, keyPEM, caPEM []byte) [32]byte {
	h := sha256.New()
	var lenBuf [8]byte
	for _, part := range [][]byte{certPEM, keyPEM, caPEM} {
		binary.BigEndian.PutUint64(lenBuf[:], uint64(len(part)))
		_, _ = h.Write(lenBuf[:])
		_, _ = h.Write(part)
	}
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

// Reload reads the configured cert, key, and CA files from disk and atomically
// swaps the active certSnapshot if their contents changed and parse cleanly.
// Each reload rotates both the server session ticket key and the client session
// cache so stale TLS 1.3 resumption tickets can never bypass a revoked CA or
// rotated certificate. Any read, parse, or keypair mismatch error leaves the
// previous valid snapshot intact.
func (b *DynamicCertBundle) Reload() error {
	if b == nil {
		return fmt.Errorf("%w: bundle is nil", ErrInvalidConfig)
	}
	b.reloadMu.Lock()
	defer b.reloadMu.Unlock()

	var (
		certPEM []byte
		keyPEM  []byte
		caPEM   []byte
		err     error
	)
	if b.cfg.CertFile != "" {
		certPEM, err = os.ReadFile(b.cfg.CertFile)
		if err != nil {
			return fmt.Errorf("tlsconfig: read cert %q: %w", b.cfg.CertFile, err)
		}
		keyPEM, err = os.ReadFile(b.cfg.KeyFile)
		if err != nil {
			return fmt.Errorf("tlsconfig: read key %q: %w", b.cfg.KeyFile, err)
		}
	}
	if b.cfg.CAFile != "" {
		caPEM, err = os.ReadFile(b.cfg.CAFile)
		if err != nil {
			return fmt.Errorf("tlsconfig: read ca %q: %w", b.cfg.CAFile, err)
		}
	}

	digest := computeBundleDigest(certPEM, keyPEM, caPEM)
	cur := b.snap.Load()
	if cur != nil && cur.digest == digest {
		return nil
	}

	var (
		certPtr *tls.Certificate
		leaf    *x509.Certificate
	)
	if b.cfg.CertFile != "" {
		pair, err := tls.X509KeyPair(certPEM, keyPEM)
		if err != nil {
			return fmt.Errorf("tlsconfig: parse keypair (%q, %q): %w", b.cfg.CertFile, b.cfg.KeyFile, err)
		}
		if len(pair.Certificate) == 0 {
			return fmt.Errorf("tlsconfig: certificate %q contains no certificates", b.cfg.CertFile)
		}
		parsedLeaf, err := x509.ParseCertificate(pair.Certificate[0])
		if err != nil {
			return fmt.Errorf("tlsconfig: parse leaf cert %q: %w", b.cfg.CertFile, err)
		}
		pair.Leaf = parsedLeaf
		certPtr = &pair
		leaf = parsedLeaf
	}

	var caPool *x509.CertPool
	if b.cfg.CAFile != "" {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caPEM) {
			return fmt.Errorf("tlsconfig: parse ca bundle %q: no valid PEM certificates found", b.cfg.CAFile)
		}
		caPool = pool
	}

	var ticketKey [32]byte
	if _, err := rand.Read(ticketKey[:]); err != nil {
		return fmt.Errorf("tlsconfig: generate session ticket key: %w", err)
	}

	var nextGen uint64 = 1
	if cur != nil {
		nextGen = cur.generation + 1
	}
	next := &certSnapshot{
		cert:               certPtr,
		leaf:               leaf,
		caPool:             caPool,
		ticketKey:          ticketKey,
		clientSessionCache: tls.NewLRUClientSessionCache(64),
		digest:             digest,
		loadedAt:           b.now(),
		generation:         nextGen,
	}
	b.snap.Store(next)
	return nil
}

// CurrentLeaf returns the currently active parsed leaf certificate (lock-free).
func (b *DynamicCertBundle) CurrentLeaf() *x509.Certificate {
	if b == nil {
		return nil
	}
	if snap := b.snap.Load(); snap != nil {
		return snap.leaf
	}
	return nil
}

// Generation returns the monotonically increasing reload generation counter (lock-free).
func (b *DynamicCertBundle) Generation() uint64 {
	if b == nil {
		return 0
	}
	if snap := b.snap.Load(); snap != nil {
		return snap.generation
	}
	return 0
}

// CACertPool returns the currently active CA certificate pool (lock-free).
func (b *DynamicCertBundle) CACertPool() *x509.CertPool {
	if b == nil {
		return nil
	}
	if snap := b.snap.Load(); snap != nil {
		return snap.caPool
	}
	return nil
}

// GetCertificate implements tls.Config.GetCertificate via a lock-free atomic load.
func (b *DynamicCertBundle) GetCertificate(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	if b == nil {
		return nil, fmt.Errorf("%w: bundle is nil", ErrInvalidConfig)
	}
	snap := b.snap.Load()
	if snap == nil || snap.cert == nil {
		return nil, fmt.Errorf("%w: no server certificate loaded", ErrInvalidConfig)
	}
	return snap.cert, nil
}

// GetClientCertificate implements tls.Config.GetClientCertificate via a lock-free atomic load.
func (b *DynamicCertBundle) GetClientCertificate(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
	if b == nil {
		return nil, fmt.Errorf("%w: bundle is nil", ErrInvalidConfig)
	}
	snap := b.snap.Load()
	if snap == nil || snap.cert == nil {
		return &tls.Certificate{}, nil
	}
	return snap.cert, nil
}

// ServerTLSConfig returns a TLS 1.3 *tls.Config that atomically serves the
// latest hot-reloaded server certificate, client CA pool, and per-snapshot
// session ticket key without mutex contention during concurrent handshakes.
func (b *DynamicCertBundle) ServerTLSConfig(opts ServerOptions) *tls.Config {
	requireClient := b.cfg.RequireClientCert
	if opts.RequireClientCert != nil {
		requireClient = *opts.RequireClientCert
	}
	allowedRoles := append([]Role(nil), opts.AllowedClientRoles...)
	nextProtos := append([]string(nil), opts.NextProtos...)

	var cached atomic.Pointer[cachedServerTLS]

	buildForSnap := func(snap *certSnapshot) (*tls.Config, error) {
		if snap == nil || snap.cert == nil {
			return nil, fmt.Errorf("%w: no server certificate loaded", ErrInvalidConfig)
		}
		if requireClient && snap.caPool == nil {
			return nil, fmt.Errorf("%w: client certificate authentication requires a CA bundle", ErrInvalidConfig)
		}

		clientAuth := tls.NoClientCert
		switch {
		case requireClient:
			clientAuth = tls.RequireAndVerifyClientCert
		case snap.caPool != nil:
			clientAuth = tls.VerifyClientCertIfGiven
		}

		cfg := &tls.Config{
			MinVersion:   tls.VersionTLS13,
			Certificates: []tls.Certificate{*snap.cert},
			ClientCAs:    snap.caPool,
			ClientAuth:   clientAuth,
			NextProtos:   nextProtos,
		}
		if b.cfg.Now != nil {
			cfg.Time = b.cfg.Now
		}
		cfg.SetSessionTicketKeys([][32]byte{snap.ticketKey})
		if len(allowedRoles) > 0 {
			cfg.VerifyConnection = func(cs tls.ConnectionState) error {
				if !requireClient && len(cs.PeerCertificates) == 0 {
					return nil
				}
				_, err := AuthorizeConnectionState(&cs, allowedRoles...)
				return err
			}
		}
		return cfg, nil
	}

	outer := &tls.Config{
		MinVersion:     tls.VersionTLS13,
		GetCertificate: b.GetCertificate,
		NextProtos:     nextProtos,
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
			snap := b.snap.Load()
			if snap == nil {
				return nil, fmt.Errorf("%w: no server certificate loaded", ErrInvalidConfig)
			}
			if c := cached.Load(); c != nil && c.gen == snap.generation {
				return c.cfg, nil
			}
			built, err := buildForSnap(snap)
			if err != nil {
				return nil, err
			}
			cached.Store(&cachedServerTLS{gen: snap.generation, cfg: built})
			return built, nil
		},
	}
	if b.cfg.Now != nil {
		outer.Time = b.cfg.Now
	}
	return outer
}

// ClientTLSConfigForAddr builds a per-dial TLS 1.3 *tls.Config for addr
// (host:port or bare host/IP) using standard Go crypto/tls certificate, DNS
// SAN, and IP SAN verification against the latest hot-reloaded CA pool and
// per-snapshot ClientSessionCache (zero InsecureSkipVerify).
func (b *DynamicCertBundle) ClientTLSConfigForAddr(addr string, opts ClientOptions) (*tls.Config, error) {
	if b == nil {
		return nil, fmt.Errorf("%w: bundle is nil", ErrInvalidConfig)
	}
	snap := b.snap.Load()
	var (
		roots        *x509.CertPool
		sessionCache tls.ClientSessionCache
	)
	if snap != nil {
		roots = snap.caPool
		sessionCache = snap.clientSessionCache
	}
	if roots == nil && b.cfg.CAFile != "" {
		return nil, fmt.Errorf("%w: CA pool not loaded", ErrInvalidConfig)
	}

	targetHost := strings.TrimSpace(opts.ServerName)
	if targetHost == "" {
		targetHost = b.cfg.ServerName
	}
	if targetHost == "" {
		if host, _, herr := net.SplitHostPort(strings.TrimSpace(addr)); herr == nil {
			targetHost = host
		} else {
			targetHost = strings.TrimSpace(addr)
		}
	}
	if targetHost == "" {
		return nil, fmt.Errorf("%w: missing target host/ServerName for TLS verification", ErrInvalidConfig)
	}

	allowedRoles := append([]Role(nil), opts.AllowedServerRoles...)
	nextProtos := append([]string(nil), opts.NextProtos...)

	cfg := &tls.Config{
		MinVersion:           tls.VersionTLS13,
		ServerName:           targetHost,
		RootCAs:              roots,
		GetClientCertificate: b.GetClientCertificate,
		ClientSessionCache:   sessionCache,
		NextProtos:           nextProtos,
	}
	if b.cfg.Now != nil {
		cfg.Time = b.cfg.Now
	}
	if len(allowedRoles) > 0 {
		cfg.VerifyConnection = func(cs tls.ConnectionState) error {
			_, err := AuthorizeConnectionState(&cs, allowedRoles...)
			return err
		}
	}
	return cfg, nil
}

// ClientTLSConfig returns a reusable TLS 1.3 *tls.Config for callers that need
// a static *tls.Config (e.g., DNS-named peers or explicit ServerName). For
// IP-literal peers (where TLS SNI strips the IP from cs.ServerName), callers
// MUST either set opts.ServerName explicitly or prefer ClientTLSConfigForAddr /
// DialTLSContext; missing ServerName fails closed.
func (b *DynamicCertBundle) ClientTLSConfig(opts ClientOptions) *tls.Config {
	serverName := strings.TrimSpace(opts.ServerName)
	if serverName == "" {
		serverName = b.cfg.ServerName
	}
	allowedRoles := append([]Role(nil), opts.AllowedServerRoles...)
	nextProtos := append([]string(nil), opts.NextProtos...)

	cfg := &tls.Config{
		MinVersion:           tls.VersionTLS13,
		ServerName:           serverName,
		GetClientCertificate: b.GetClientCertificate,
		ClientSessionCache:   dynamicSessionCache{b: b},
		NextProtos:           nextProtos,
		// Dynamic CA hot-reload on a static *tls.Config requires verifying the
		// chain against the latest atomic CA pool in VerifyConnection. Empty
		// dnsName fails closed so IP-literal peers cannot skip SAN checks.
		InsecureSkipVerify: true,
		VerifyConnection: func(cs tls.ConnectionState) error {
			if len(cs.PeerCertificates) == 0 {
				return errors.New("tlsconfig: server presented no certificates")
			}
			snap := b.snap.Load()
			var roots *x509.CertPool
			if snap != nil {
				roots = snap.caPool
			}
			if roots == nil && b.cfg.CAFile != "" {
				return fmt.Errorf("%w: CA pool not loaded", ErrInvalidConfig)
			}
			dnsName := cs.ServerName
			if dnsName == "" {
				dnsName = serverName
			}
			if dnsName == "" {
				return errors.New("tlsconfig: missing ServerName for peer verification (use ClientTLSConfigForAddr or DialTLSContext for IP-literal peers)")
			}
			intermediates := x509.NewCertPool()
			for _, cert := range cs.PeerCertificates[1:] {
				intermediates.AddCert(cert)
			}
			verifyOpts := x509.VerifyOptions{
				Roots:         roots,
				Intermediates: intermediates,
				DNSName:       dnsName,
				CurrentTime:   b.now(),
				KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
			}
			chains, err := cs.PeerCertificates[0].Verify(verifyOpts)
			if err != nil {
				return err
			}
			if len(chains) == 0 || len(chains[0]) == 0 {
				return errors.New("tlsconfig: server certificate chain verification returned empty chain")
			}
			if len(allowedRoles) > 0 {
				if _, err := AuthorizeCert(chains[0][0], allowedRoles...); err != nil {
					return err
				}
			}
			return nil
		},
	}
	if b.cfg.Now != nil {
		cfg.Time = b.cfg.Now
	}
	return cfg
}

// RequireRoleMiddleware returns an HTTP middleware that enforces peer X.509
// SAN role authorization on requests. When requireAuth is true, missing or
// unauthorized client certificates fail closed with HTTP 403 Forbidden. When
// requireAuth is false, presented client certificates are still checked.
func RequireRoleMiddleware(requireAuth bool, allowedRoles ...Role) func(http.Handler) http.Handler {
	roles := append([]Role(nil), allowedRoles...)
	return func(next http.Handler) http.Handler {
		if next == nil {
			return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				writeForbiddenJSON(w, "handler unavailable")
			})
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !requireAuth && (r.TLS == nil || len(r.TLS.PeerCertificates) == 0) {
				next.ServeHTTP(w, r)
				return
			}
			if _, err := AuthorizeConnectionState(r.TLS, roles...); err != nil {
				writeForbiddenJSON(w, err.Error())
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

func writeForbiddenJSON(w http.ResponseWriter, msg string) {
	raw, err := json.Marshal(struct {
		Code  string `json:"code"`
		Error string `json:"error"`
	}{
		Code:  "forbidden",
		Error: msg,
	})
	if err != nil {
		http.Error(w, `{"code":"forbidden","error":"unauthorized peer role"}`, http.StatusForbidden)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusForbidden)
	_, _ = w.Write(raw)
}

// DialTLSContext returns a DialTLSContext function suitable for http.Transport
// that atomically loads the latest hot-reloaded CA pool, client certificate,
// and per-snapshot ClientSessionCache on every new TLS 1.3 handshake using
// standard Go crypto/tls DNS+IP SAN verification and a bounded handshake
// timeout.
func (b *DynamicCertBundle) DialTLSContext(dialTimeout time.Duration, opts ClientOptions) func(ctx context.Context, network, addr string) (net.Conn, error) {
	if dialTimeout <= 0 {
		dialTimeout = 5 * time.Second
	}
	hsTimeout := opts.HandshakeTimeout
	if hsTimeout <= 0 {
		hsTimeout = defaultTLSHandshakeTimeout
	}
	dialer := &net.Dialer{
		Timeout:   dialTimeout,
		KeepAlive: 30 * time.Second,
	}

	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		raw, err := dialer.DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		tlsCfg, err := b.ClientTLSConfigForAddr(addr, opts)
		if err != nil {
			_ = raw.Close()
			return nil, err
		}
		hsCtx, cancel := context.WithTimeout(ctx, hsTimeout)
		defer cancel()
		tc := tls.Client(raw, tlsCfg)
		if err := tc.HandshakeContext(hsCtx); err != nil {
			_ = raw.Close()
			return nil, err
		}
		return tc, nil
	}
}

// NewHTTPClient builds a bounded *http.Client using tlsCfg (or plaintext if
// tlsCfg is nil) with redirects disabled for safe cluster RPCs.
func NewHTTPClient(tlsCfg *tls.Config, dialTimeout, respHeaderTimeout, timeout time.Duration) *http.Client {
	if dialTimeout <= 0 {
		dialTimeout = 5 * time.Second
	}
	if respHeaderTimeout <= 0 {
		respHeaderTimeout = 15 * time.Second
	}
	var tr *http.Transport
	if base, ok := http.DefaultTransport.(*http.Transport); ok {
		tr = base.Clone()
	} else {
		tr = &http.Transport{}
	}
	tr.DialContext = (&net.Dialer{
		Timeout:   dialTimeout,
		KeepAlive: 30 * time.Second,
	}).DialContext
	tr.TLSHandshakeTimeout = defaultTLSHandshakeTimeout
	tr.ResponseHeaderTimeout = respHeaderTimeout
	if tlsCfg != nil {
		tr.TLSClientConfig = tlsCfg.Clone()
	}
	return &http.Client{
		Transport: tr,
		Timeout:   timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

// NewBundleHTTPClient builds a bounded *http.Client backed by bundle's
// DialTLSContext so every new HTTPS connection uses standard Go TLS 1.3
// hostname/IP verification against the latest hot-reloaded CA pool, client
// certificate, and per-snapshot session cache with a bounded handshake timeout.
func NewBundleHTTPClient(bundle *DynamicCertBundle, opts ClientOptions, dialTimeout, respHeaderTimeout, timeout time.Duration) *http.Client {
	hc := NewHTTPClient(nil, dialTimeout, respHeaderTimeout, timeout)
	if bundle == nil {
		return hc
	}
	if tr, ok := hc.Transport.(*http.Transport); ok {
		tr.DialTLSContext = bundle.DialTLSContext(dialTimeout, opts)
	}
	return hc
}

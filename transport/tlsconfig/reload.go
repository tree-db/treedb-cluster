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

// DefaultReloadCheckInterval is the default background polling interval used
// by DynamicCertBundle to detect rotated certificates/CA bundles on disk.
const DefaultReloadCheckInterval = 5 * time.Second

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
	switch Role(strings.ToLower(strings.TrimSpace(raw))) {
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

// FormatRoleURI formats the canonical URI SAN identity:
// treedb://role/{node|safekeeper|controlplane|client}/<id>.
func FormatRoleURI(role Role, id string) string {
	return "treedb://role/" + string(role) + "/" + id
}

// ParseRoleURI parses a TreeDB URI SAN (treedb://role/<role>/<id>) or
// SPIFFE URI SAN (spiffe://<trust-domain>/role/<role>/<id>).
func ParseRoleURI(raw string) (Identity, bool) {
	u, err := url.Parse(raw)
	if err != nil {
		return Identity{}, false
	}
	return parseRoleParsedURI(u, raw)
}

func parseRoleParsedURI(u *url.URL, raw string) (Identity, bool) {
	if u == nil || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Opaque != "" {
		return Identity{}, false
	}
	scheme := strings.ToLower(u.Scheme)
	switch scheme {
	case "treedb":
		if !strings.EqualFold(u.Host, "role") {
			return Identity{}, false
		}
		trimmed := strings.TrimPrefix(u.Path, "/")
		slash := strings.IndexByte(trimmed, '/')
		if slash <= 0 || slash == len(trimmed)-1 {
			return Identity{}, false
		}
		rolePart := trimmed[:slash]
		idPart := trimmed[slash+1:]
		if strings.ContainsRune(idPart, '/') || strings.TrimSpace(idPart) != idPart || idPart == "" {
			return Identity{}, false
		}
		role, ok := ParseRole(rolePart)
		if !ok {
			return Identity{}, false
		}
		if raw == "" {
			raw = u.String()
		}
		return Identity{Role: role, ID: idPart, Raw: raw}, true

	case "spiffe":
		if u.Host == "" {
			return Identity{}, false
		}
		trimmed := strings.TrimPrefix(u.Path, "/")
		if !strings.HasPrefix(trimmed, "role/") {
			return Identity{}, false
		}
		rest := strings.TrimPrefix(trimmed, "role/")
		slash := strings.IndexByte(rest, '/')
		if slash <= 0 || slash == len(rest)-1 {
			return Identity{}, false
		}
		rolePart := rest[:slash]
		idPart := rest[slash+1:]
		if strings.ContainsRune(idPart, '/') || strings.TrimSpace(idPart) != idPart || idPart == "" {
			return Identity{}, false
		}
		role, ok := ParseRole(rolePart)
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

// ParseRoleDNS parses a DNS SAN fallback of the form:
//   - <id>.<role>.treedb
//   - <id>.<role>.treedb.internal
//   - <id>.<role>.treedb.local
func ParseRoleDNS(dns string) (Identity, bool) {
	trimmed := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(dns), "."))
	if trimmed == "" {
		return Identity{}, false
	}
	var prefix string
	switch {
	case strings.HasSuffix(trimmed, ".treedb.internal"):
		prefix = strings.TrimSuffix(trimmed, ".treedb.internal")
	case strings.HasSuffix(trimmed, ".treedb.local"):
		prefix = strings.TrimSuffix(trimmed, ".treedb.local")
	case strings.HasSuffix(trimmed, ".treedb"):
		prefix = strings.TrimSuffix(trimmed, ".treedb")
	default:
		return Identity{}, false
	}
	dot := strings.LastIndexByte(prefix, '.')
	if dot <= 0 || dot == len(prefix)-1 {
		return Identity{}, false
	}
	idPart := prefix[:dot]
	rolePart := prefix[dot+1:]
	if idPart == "" || strings.ContainsRune(idPart, ' ') {
		return Identity{}, false
	}
	role, ok := ParseRole(rolePart)
	if !ok {
		return Identity{}, false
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

// AuthorizeCert verifies that cert carries at least one TreeDB role SAN
// matching allowedRoles. On the authorized fast path it performs zero heap
// allocations.
func AuthorizeCert(cert *x509.Certificate, allowedRoles ...Role) (Identity, error) {
	if cert == nil {
		return Identity{}, &RoleAuthError{Sentinel: ErrMissingIdentity, Detail: "nil peer certificate"}
	}
	if len(allowedRoles) == 0 {
		return Identity{}, &RoleAuthError{Sentinel: ErrUnauthorizedRole, Detail: "no allowed roles configured"}
	}
	foundAny := false
	var firstRole Role
	for _, u := range cert.URIs {
		if id, ok := parseRoleParsedURI(u, ""); ok {
			if !foundAny {
				foundAny = true
				firstRole = id.Role
			}
			if roleAllowed(id.Role, allowedRoles) {
				return id, nil
			}
		}
	}
	for _, dns := range cert.DNSNames {
		if id, ok := ParseRoleDNS(dns); ok {
			if !foundAny {
				foundAny = true
				firstRole = id.Role
			}
			if roleAllowed(id.Role, allowedRoles) {
				return id, nil
			}
		}
	}
	if !foundAny {
		return Identity{}, &RoleAuthError{Sentinel: ErrMissingIdentity, Detail: fmt.Sprintf("subject=%q", cert.Subject.CommonName)}
	}
	return Identity{}, &RoleAuthError{
		Sentinel: ErrUnauthorizedRole,
		Detail:   fmt.Sprintf("role %q not in allowed %v", firstRole, allowedRoles),
	}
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

// ClientOptions customizes a client *tls.Config built by DynamicCertBundle.
type ClientOptions struct {
	// ServerName overrides Config.ServerName when non-empty.
	ServerName string
	// AllowedServerRoles, when non-empty, rejects server certificates whose
	// verified leaf lacks one of the listed SAN roles.
	AllowedServerRoles []Role
	// NextProtos optionally sets ALPN protocols.
	NextProtos []string
}

type certSnapshot struct {
	cert       *tls.Certificate
	leaf       *x509.Certificate
	caPool     *x509.CertPool
	digest     [32]byte
	loadedAt   time.Time
	generation uint64
}

type cachedServerTLS struct {
	gen uint64
	cfg *tls.Config
}

// DynamicCertBundle manages an atomically hot-reloaded X.509 certificate,
// private key, and optional root CA pool backed by a lock-free atomic.Pointer.
type DynamicCertBundle struct {
	cfg        Config
	snap       atomic.Pointer[certSnapshot]
	ticketKeys [][32]byte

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

	var ticketKey [32]byte
	if _, err := rand.Read(ticketKey[:]); err != nil {
		return nil, fmt.Errorf("tlsconfig: generate session ticket key: %w", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	b := &DynamicCertBundle{
		cfg:        norm,
		ticketKeys: [][32]byte{ticketKey},
		ctx:        ctx,
		cancel:     cancel,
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
// Any read, parse, or keypair mismatch error leaves the previous valid
// snapshot intact.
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

	var nextGen uint64 = 1
	if cur != nil {
		nextGen = cur.generation + 1
	}
	next := &certSnapshot{
		cert:       certPtr,
		leaf:       leaf,
		caPool:     caPool,
		digest:     digest,
		loadedAt:   b.now(),
		generation: nextGen,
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
	if snap == nil {
		return &tls.Certificate{}, nil
	}
	if snap.cert == nil {
		return &tls.Certificate{}, nil
	}
	return snap.cert, nil
}

// ServerTLSConfig returns a TLS 1.3 *tls.Config that atomically serves the
// latest hot-reloaded server certificate and client CA pool without mutex
// contention during concurrent handshakes.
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
		if len(b.ticketKeys) > 0 {
			cfg.SetSessionTicketKeys(b.ticketKeys)
		}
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

// ClientTLSConfig returns a TLS 1.3 *tls.Config that atomically presents the
// latest hot-reloaded client certificate and verifies server certificates
// against the latest hot-reloaded CA bundle and optional server SAN roles.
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
		ClientSessionCache:   tls.NewLRUClientSessionCache(64),
		NextProtos:           nextProtos,
		// Standard verification is superseded by VerifyConnection below so that
		// hot-reloaded CA bundles take effect dynamically without rebuilding
		// client transports. VerifyConnection performs full x509 chain, EKU,
		// hostname/IP, and optional SAN role verification and fails closed.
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
			intermediates := x509.NewCertPool()
			for _, cert := range cs.PeerCertificates[1:] {
				intermediates.AddCert(cert)
			}
			dnsName := cs.ServerName
			if dnsName == "" {
				dnsName = serverName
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
// that atomically loads the latest hot-reloaded CA pool and client certificate
// on every new TLS 1.3 handshake using standard Go crypto/tls verification
// (verifying both DNS SANs and IP SANs against the dialed host) plus optional
// server SAN role enforcement.
func (b *DynamicCertBundle) DialTLSContext(dialTimeout time.Duration, opts ClientOptions) func(ctx context.Context, network, addr string) (net.Conn, error) {
	if dialTimeout <= 0 {
		dialTimeout = 5 * time.Second
	}
	dialer := &net.Dialer{
		Timeout:   dialTimeout,
		KeepAlive: 30 * time.Second,
	}
	serverNameOverride := strings.TrimSpace(opts.ServerName)
	if serverNameOverride == "" {
		serverNameOverride = b.cfg.ServerName
	}
	allowedRoles := append([]Role(nil), opts.AllowedServerRoles...)
	nextProtos := append([]string(nil), opts.NextProtos...)
	sessionCache := tls.NewLRUClientSessionCache(64)

	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		raw, err := dialer.DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		snap := b.snap.Load()
		var roots *x509.CertPool
		if snap != nil {
			roots = snap.caPool
		}
		if roots == nil && b.cfg.CAFile != "" {
			_ = raw.Close()
			return nil, fmt.Errorf("%w: CA pool not loaded", ErrInvalidConfig)
		}
		targetHost := serverNameOverride
		if targetHost == "" {
			if host, _, herr := net.SplitHostPort(addr); herr == nil {
				targetHost = host
			}
		}
		tlsCfg := &tls.Config{
			MinVersion:           tls.VersionTLS13,
			ServerName:           targetHost,
			RootCAs:              roots,
			GetClientCertificate: b.GetClientCertificate,
			ClientSessionCache:   sessionCache,
			NextProtos:           nextProtos,
		}
		if b.cfg.Now != nil {
			tlsCfg.Time = b.cfg.Now
		}
		if len(allowedRoles) > 0 {
			tlsCfg.VerifyConnection = func(cs tls.ConnectionState) error {
				_, err := AuthorizeConnectionState(&cs, allowedRoles...)
				return err
			}
		}
		tc := tls.Client(raw, tlsCfg)
		if err := tc.HandshakeContext(ctx); err != nil {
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
	tr.TLSHandshakeTimeout = 5 * time.Second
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
// hostname/IP verification against the latest hot-reloaded CA pool and client
// certificate.
func NewBundleHTTPClient(bundle *DynamicCertBundle, opts ClientOptions, dialTimeout, respHeaderTimeout, timeout time.Duration) *http.Client {
	if bundle == nil {
		return NewHTTPClient(nil, dialTimeout, respHeaderTimeout, timeout)
	}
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
	tr.DialTLSContext = bundle.DialTLSContext(dialTimeout, opts)
	tr.TLSHandshakeTimeout = 5 * time.Second
	tr.ResponseHeaderTimeout = respHeaderTimeout
	return &http.Client{
		Transport: tr,
		Timeout:   timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

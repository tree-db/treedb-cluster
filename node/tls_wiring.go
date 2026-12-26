package node

import (
	"crypto/tls"
	"fmt"
	"log"
	"net"
	"net/http"
	"path"
	"strings"
	"time"

	"github.com/tree-db/treedb-distributed/transport/tcp"
	"github.com/tree-db/treedb-distributed/transport/tlsconfig"
)

type nodeTLSState struct {
	bundle            *tlsconfig.DynamicCertBundle
	requireClientCert bool
	raftRoles         []tlsconfig.Role
	p2pRoles          []tlsconfig.Role
	httpServerRoles   []tlsconfig.Role
	skClientRoles     []tlsconfig.Role
	cpClientRoles     []tlsconfig.Role
	nodeClientRoles   []tlsconfig.Role
}

func initNodeTLS(cfg NodeConfig) (*nodeTLSState, error) {
	if !cfg.TLS.Enabled() {
		return nil, nil
	}
	tlsCfg := cfg.TLS.toTLSConfig()
	tlsCfg.EnableSIGHUP = true
	tlsCfg.Logger = log.Printf
	bundle, err := tlsconfig.NewDynamicCertBundle(tlsCfg)
	if err != nil {
		return nil, fmt.Errorf("node: init TLS bundle: %w", err)
	}
	return &nodeTLSState{
		bundle:            bundle,
		requireClientCert: cfg.TLS.RequireClientCert,
		raftRoles:         []tlsconfig.Role{tlsconfig.RoleNode, tlsconfig.RoleSafekeeper},
		p2pRoles:          []tlsconfig.Role{tlsconfig.RoleNode, tlsconfig.RoleSafekeeper, tlsconfig.RoleControlPlane},
		httpServerRoles:   []tlsconfig.Role{tlsconfig.RoleNode, tlsconfig.RoleSafekeeper, tlsconfig.RoleControlPlane, tlsconfig.RoleClient},
		skClientRoles:     []tlsconfig.Role{tlsconfig.RoleSafekeeper, tlsconfig.RoleNode},
		cpClientRoles:     []tlsconfig.Role{tlsconfig.RoleControlPlane},
		nodeClientRoles:   []tlsconfig.Role{tlsconfig.RoleNode},
	}, nil
}

func initSafekeeperTLS(cfg SafekeeperServerConfig) (*nodeTLSState, error) {
	if !cfg.TLS.Enabled() {
		return nil, nil
	}
	tlsCfg := cfg.TLS.toTLSConfig()
	tlsCfg.EnableSIGHUP = true
	tlsCfg.Logger = log.Printf
	bundle, err := tlsconfig.NewDynamicCertBundle(tlsCfg)
	if err != nil {
		return nil, fmt.Errorf("safekeeper server: init TLS bundle: %w", err)
	}
	return &nodeTLSState{
		bundle:            bundle,
		requireClientCert: cfg.TLS.RequireClientCert,
		raftRoles:         []tlsconfig.Role{tlsconfig.RoleSafekeeper, tlsconfig.RoleNode},
		httpServerRoles:   []tlsconfig.Role{tlsconfig.RoleNode, tlsconfig.RoleSafekeeper, tlsconfig.RoleControlPlane},
		cpClientRoles:     []tlsconfig.Role{tlsconfig.RoleControlPlane},
	}, nil
}

func (t *nodeTLSState) enabled() bool {
	return t != nil && t.bundle != nil
}

func (t *nodeTLSState) hasCA() bool {
	return t.enabled() && t.bundle.CACertPool() != nil
}

func (t *nodeTLSState) scheme() string {
	if t.enabled() {
		return "https"
	}
	return "http"
}

func (t *nodeTLSState) Close() error {
	if !t.enabled() {
		return nil
	}
	return t.bundle.Close()
}

func (t *nodeTLSState) raftServerTLS() *tls.Config {
	if !t.enabled() {
		return nil
	}
	reqClient := t.requireClientCert || t.hasCA()
	var allowed []tlsconfig.Role
	if reqClient {
		allowed = t.raftRoles
	}
	return t.bundle.ServerTLSConfig(tlsconfig.ServerOptions{
		RequireClientCert:  &reqClient,
		AllowedClientRoles: allowed,
	})
}

func (t *nodeTLSState) raftClientTLSFactory() func(addr string) (*tls.Config, error) {
	if !t.enabled() {
		return nil
	}
	var allowed []tlsconfig.Role
	if t.requireClientCert || t.hasCA() {
		allowed = t.raftRoles
	}
	opts := tlsconfig.ClientOptions{
		AllowedServerRoles: allowed,
	}
	return func(addr string) (*tls.Config, error) {
		return t.bundle.ClientTLSConfigForAddr(addr, opts)
	}
}

func (t *nodeTLSState) raftAuthorizer() tcp.PeerAuthorizer {
	if !t.enabled() || (!t.requireClientCert && !t.hasCA()) {
		return nil
	}
	return tcp.RolePeerAuthorizer(t.raftRoles...)
}

func (t *nodeTLSState) p2pServerTLS() *tls.Config {
	if !t.enabled() {
		return nil
	}
	reqClient := t.requireClientCert || t.hasCA()
	var allowed []tlsconfig.Role
	if reqClient {
		allowed = t.p2pRoles
	}
	return t.bundle.ServerTLSConfig(tlsconfig.ServerOptions{
		RequireClientCert:  &reqClient,
		AllowedClientRoles: allowed,
	})
}

func (t *nodeTLSState) p2pAllowedRoles() []tlsconfig.Role {
	if !t.enabled() || (!t.requireClientCert && !t.hasCA()) {
		return nil
	}
	return append([]tlsconfig.Role(nil), t.p2pRoles...)
}

func (t *nodeTLSState) p2pHTTPClient() *http.Client {
	if !t.enabled() {
		return nil
	}
	var allowed []tlsconfig.Role
	if t.requireClientCert || t.hasCA() {
		allowed = t.p2pRoles
	}
	return tcp.NewP2PSnapshotHTTPClientWithBundle(t.bundle, tlsconfig.ClientOptions{
		AllowedServerRoles: allowed,
	})
}

func (t *nodeTLSState) httpServerTLS() *tls.Config {
	if !t.enabled() {
		return nil
	}
	reqClient := t.requireClientCert
	var allowed []tlsconfig.Role
	if reqClient || t.hasCA() {
		allowed = t.httpServerRoles
	}
	return t.bundle.ServerTLSConfig(tlsconfig.ServerOptions{
		RequireClientCert:  &reqClient,
		AllowedClientRoles: allowed,
	})
}

func (t *nodeTLSState) wrapListener(ln net.Listener) net.Listener {
	if !t.enabled() || ln == nil {
		return ln
	}
	return tls.NewListener(ln, t.httpServerTLS())
}

func (t *nodeTLSState) controlPlaneHTTPClient(timeout time.Duration) *http.Client {
	if !t.enabled() {
		return nil
	}
	var allowed []tlsconfig.Role
	if t.requireClientCert || t.hasCA() {
		allowed = t.cpClientRoles
	}
	return tlsconfig.NewBundleHTTPClient(
		t.bundle,
		tlsconfig.ClientOptions{AllowedServerRoles: allowed},
		5*time.Second,
		15*time.Second,
		timeout,
	)
}

func (t *nodeTLSState) safekeeperHTTPClient() *http.Client {
	if !t.enabled() {
		return nil
	}
	var allowed []tlsconfig.Role
	if t.requireClientCert || t.hasCA() {
		allowed = t.skClientRoles
	}
	return tlsconfig.NewBundleHTTPClient(
		t.bundle,
		tlsconfig.ClientOptions{AllowedServerRoles: allowed},
		defaultRemoteDialTimeout,
		defaultRemoteRespHeaderTimeout,
		0,
	)
}

func (t *nodeTLSState) protocolServerTLS() *tls.Config {
	if !t.enabled() {
		return nil
	}
	return t.httpServerTLS()
}

func (t *nodeTLSState) forwardHTTPClient() *http.Client {
	if !t.enabled() {
		c := newBoundedHTTPClient(2*time.Second, 30*time.Second)
		c.CheckRedirect = func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		}
		return c
	}
	var allowed []tlsconfig.Role
	if t.requireClientCert || t.hasCA() {
		allowed = t.nodeClientRoles
	}
	c := tlsconfig.NewBundleHTTPClient(
		t.bundle,
		tlsconfig.ClientOptions{AllowedServerRoles: allowed},
		2*time.Second,
		30*time.Second,
		0,
	)
	c.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return c
}

func (t *nodeTLSState) wrapNodeHTTP(next http.Handler) http.Handler {
	if !t.enabled() {
		return next
	}
	enforceAdmin := t.requireClientCert || t.hasCA()
	adminMW := tlsconfig.RequireRoleMiddleware(enforceAdmin, tlsconfig.RoleControlPlane, tlsconfig.RoleNode)
	nodePeerMW := tlsconfig.RequireRoleMiddleware(enforceAdmin, tlsconfig.RoleNode)
	dataMW := tlsconfig.RequireRoleMiddleware(t.requireClientCert, tlsconfig.RoleClient, tlsconfig.RoleNode, tlsconfig.RoleControlPlane)
	healthMW := tlsconfig.RequireRoleMiddleware(t.requireClientCert, tlsconfig.RoleClient, tlsconfig.RoleNode, tlsconfig.RoleSafekeeper, tlsconfig.RoleControlPlane)

	adminHandler := adminMW(next)
	nodePeerHandler := nodePeerMW(next)
	dataHandler := dataMW(next)
	healthHandler := healthMW(next)

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := path.Clean(r.URL.Path)
		switch {
		case p == "/v1/gateway/submit",
			p == "/v1/async-crdt/replicate",
			p == "/v1/async-crdt/merkle":
			nodePeerHandler.ServeHTTP(w, r)
		case p == "/admin", strings.HasPrefix(p, "/admin/"),
			p == "/v1/admin", strings.HasPrefix(p, "/v1/admin/"):
			adminHandler.ServeHTTP(w, r)
		case p == "/healthz", p == "/v1/health":
			healthHandler.ServeHTTP(w, r)
		default:
			dataHandler.ServeHTTP(w, r)
		}
	})
}

func (t *nodeTLSState) wrapSafekeeperHTTP(next http.Handler) http.Handler {
	if !t.enabled() {
		return next
	}
	enforcePeer := t.requireClientCert || t.hasCA()
	adminMW := tlsconfig.RequireRoleMiddleware(enforcePeer, tlsconfig.RoleControlPlane, tlsconfig.RoleSafekeeper)
	walMW := tlsconfig.RequireRoleMiddleware(enforcePeer, tlsconfig.RoleNode, tlsconfig.RoleSafekeeper, tlsconfig.RoleControlPlane)
	healthMW := tlsconfig.RequireRoleMiddleware(t.requireClientCert, tlsconfig.RoleNode, tlsconfig.RoleSafekeeper, tlsconfig.RoleControlPlane)

	adminHandler := adminMW(next)
	walHandler := walMW(next)
	healthHandler := healthMW(next)

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := path.Clean(r.URL.Path)
		switch {
		case p == "/v1/safekeeper/open-group",
			p == "/v1/safekeeper/add-voter",
			p == "/v1/safekeeper/remove-node",
			p == "/v1/safekeeper/members",
			p == "/admin", strings.HasPrefix(p, "/admin/"),
			p == "/v1/admin", strings.HasPrefix(p, "/v1/admin/"):
			adminHandler.ServeHTTP(w, r)
		case p == "/healthz", p == "/v1/health":
			healthHandler.ServeHTTP(w, r)
		default:
			walHandler.ServeHTTP(w, r)
		}
	})
}

// TLSBundle returns the Node's active DynamicCertBundle, or nil in plaintext mode.
func (n *Node) TLSBundle() *tlsconfig.DynamicCertBundle {
	if n == nil || n.tls == nil {
		return nil
	}
	return n.tls.bundle
}

// TLSBundle returns the SafekeeperServer's active DynamicCertBundle, or nil in plaintext mode.
func (s *SafekeeperServer) TLSBundle() *tlsconfig.DynamicCertBundle {
	if s == nil || s.tls == nil {
		return nil
	}
	return s.tls.bundle
}

// WrapControlPlaneHTTP wraps a Control Plane HTTP handler with X.509 SAN role
// authorization when bundle is non-nil (returns next unchanged in plaintext mode).
func WrapControlPlaneHTTP(bundle *tlsconfig.DynamicCertBundle, requireClientCert bool, next http.Handler) http.Handler {
	if bundle == nil {
		return next
	}
	enforceWrite := requireClientCert || bundle.CACertPool() != nil
	healthHandler := tlsconfig.RequireRoleMiddleware(requireClientCert, tlsconfig.RoleControlPlane, tlsconfig.RoleNode, tlsconfig.RoleSafekeeper, tlsconfig.RoleClient)(next)
	readHandler := tlsconfig.RequireRoleMiddleware(requireClientCert, tlsconfig.RoleControlPlane, tlsconfig.RoleNode, tlsconfig.RoleSafekeeper, tlsconfig.RoleClient)(next)
	nodeRegHandler := tlsconfig.RequireRoleMiddleware(enforceWrite, tlsconfig.RoleNode, tlsconfig.RoleSafekeeper, tlsconfig.RoleControlPlane)(next)
	cpAdminHandler := tlsconfig.RequireRoleMiddleware(enforceWrite, tlsconfig.RoleControlPlane)(next)

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := path.Clean(r.URL.Path)
		switch {
		case p == "/v1/health":
			healthHandler.ServeHTTP(w, r)
		case p == "/v1/nodes/register" || p == "/v1/nodes/heartbeat":
			nodeRegHandler.ServeHTTP(w, r)
		case r.Method == http.MethodGet && (p == "/v1/nodes" || p == "/v1/partitions" || strings.HasPrefix(p, "/v1/partitions/")):
			readHandler.ServeHTTP(w, r)
		default:
			cpAdminHandler.ServeHTTP(w, r)
		}
	})
}

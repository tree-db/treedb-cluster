package node

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/transport/tcp"
	"github.com/tree-db/treedb-distributed/transport/tlsconfig"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

type clusterTestPKI struct {
	caCert *x509.Certificate
	caKey  ed25519.PrivateKey
	caPEM  []byte
	serial atomic.Int64
}

func newClusterTestPKI(t *testing.T, cn string) *clusterTestPKI {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate CA key: %v", err)
	}
	now := time.Now().Add(-time.Minute)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             now,
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, pub, priv)
	if err != nil {
		t.Fatalf("create CA cert: %v", err)
	}
	caCert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse CA cert: %v", err)
	}
	p := &clusterTestPKI{
		caCert: caCert,
		caKey:  priv,
		caPEM:  pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
	}
	p.serial.Store(500)
	return p
}

func (p *clusterTestPKI) issue(t *testing.T, role tlsconfig.Role, id string) (certPEM, keyPEM []byte, serial *big.Int) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	serial = big.NewInt(p.serial.Add(1))
	u, err := url.Parse(tlsconfig.FormatRoleURI(role, id))
	if err != nil {
		t.Fatalf("parse role URI: %v", err)
	}
	now := time.Now().Add(-time.Minute)
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: id},
		NotBefore:    now,
		NotAfter:     now.Add(2 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
		URIs:         []*url.URL{u},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, p.caCert, pub, p.caKey)
	if err != nil {
		t.Fatalf("create leaf cert: %v", err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatalf("marshal leaf key: %v", err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}),
		serial
}

func writeFileAtomic(t *testing.T, path string, data []byte) {
	t.Helper()
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		t.Fatalf("write temp %s: %v", tmp, err)
	}
	if err := os.Rename(tmp, path); err != nil {
		t.Fatalf("rename %s -> %s: %v", tmp, path, err)
	}
}

func TestNodeConfig_TLSValidationAndJSONConfig(t *testing.T) {
	dir := t.TempDir()

	// 1. Plaintext config remains valid with zero TLS settings.
	plainCfg := NodeConfig{
		Mode:        ModeSelfHosted,
		NodeID:      1,
		PartitionID: "p-plain",
		Epoch:       1,
		DataDir:     filepath.Join(dir, "plain"),
	}
	if _, err := plainCfg.withDefaultsAndValidate(); err != nil {
		t.Fatalf("plaintext NodeConfig unexpectedly rejected: %v", err)
	}

	// 2. Partial TLS configs fail closed with virtuallog.ErrInvalidConfig.
	badTLSConfigs := []struct {
		name string
		tls  TLSConfig
	}{
		{"cert_without_key", TLSConfig{CertFile: "/tmp/a.crt"}},
		{"key_without_cert", TLSConfig{KeyFile: "/tmp/a.key"}},
		{"require_client_without_ca", TLSConfig{CertFile: "/tmp/a.crt", KeyFile: "/tmp/a.key", RequireClientCert: true}},
		{"ca_only_on_server", TLSConfig{CAFile: "/tmp/ca.pem"}},
	}
	for _, tc := range badTLSConfigs {
		t.Run(tc.name, func(t *testing.T) {
			nc := plainCfg
			nc.TLS = tc.tls
			if _, err := nc.withDefaultsAndValidate(); !errors.Is(err, virtuallog.ErrInvalidConfig) {
				t.Fatalf("NodeConfig(%s) err = %v, want ErrInvalidConfig", tc.name, err)
			}
			sc := SafekeeperServerConfig{
				NodeID:  1,
				DataDir: filepath.Join(dir, "sk-"+tc.name),
				TLS:     tc.tls,
			}
			if _, err := sc.withDefaultsAndValidate(); !errors.Is(err, virtuallog.ErrInvalidConfig) {
				t.Fatalf("SafekeeperServerConfig(%s) err = %v, want ErrInvalidConfig", tc.name, err)
			}
		})
	}

	// 3. JSON config decoding preserves TLS fields cleanly.
	cfgPath := filepath.Join(dir, "node.json")
	rawJSON := `{
		"mode": "selfhosted",
		"node_id": 1,
		"partition_id": "p-json",
		"epoch": 1,
		"data_dir": "/tmp/node-json",
		"tls": {
			"cert_file": "/etc/treedb/node.crt",
			"key_file": "/etc/treedb/node.key",
			"ca_file": "/etc/treedb/ca.pem",
			"require_client_cert": true
		}
	}`
	writeFileAtomic(t, cfgPath, []byte(rawJSON))
	var loaded NodeConfig
	if err := LoadJSONConfig(cfgPath, &loaded); err != nil {
		t.Fatalf("LoadJSONConfig: %v", err)
	}
	if !loaded.TLS.Enabled() || !loaded.TLS.RequireClientCert || loaded.TLS.CertFile != "/etc/treedb/node.crt" || loaded.TLS.CAFile != "/etc/treedb/ca.pem" {
		t.Fatalf("unexpected decoded TLS config: %+v", loaded.TLS)
	}
}

func TestClusterMTLS_EndToEnd_UnauthorizedRejectedAndLiveCertRotation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()

	dir := t.TempDir()
	pki := newClusterTestPKI(t, "treedb-e2e-ca")
	roguePKI := newClusterTestPKI(t, "rogue-ca")

	caPath := filepath.Join(dir, "ca.pem")
	writeFileAtomic(t, caPath, pki.caPEM)
	rogueCAPath := filepath.Join(dir, "rogue-ca.pem")
	writeFileAtomic(t, rogueCAPath, roguePKI.caPEM)

	type entityPaths struct {
		certPath string
		keyPath  string
		role     tlsconfig.Role
		id       string
	}
	makeEntity := func(role tlsconfig.Role, id string) entityPaths {
		cPEM, kPEM, _ := pki.issue(t, role, id)
		cp := filepath.Join(dir, id+".crt")
		kp := filepath.Join(dir, id+".key")
		writeFileAtomic(t, cp, cPEM)
		writeFileAtomic(t, kp, kPEM)
		return entityPaths{certPath: cp, keyPath: kp, role: role, id: id}
	}

	cpEnt := makeEntity(tlsconfig.RoleControlPlane, "cp-1")
	skEnts := []entityPaths{
		makeEntity(tlsconfig.RoleSafekeeper, "sk-1"),
		makeEntity(tlsconfig.RoleSafekeeper, "sk-2"),
		makeEntity(tlsconfig.RoleSafekeeper, "sk-3"),
	}
	nodeEnt := makeEntity(tlsconfig.RoleNode, "node-1")
	selfNodeEnt := makeEntity(tlsconfig.RoleNode, "node-self")
	clientEnt := makeEntity(tlsconfig.RoleClient, "client-1")

	rogueCert, rogueKey, _ := roguePKI.issue(t, tlsconfig.RoleControlPlane, "rogue-cp")
	rogueCertPath := filepath.Join(dir, "rogue.crt")
	rogueKeyPath := filepath.Join(dir, "rogue.key")
	writeFileAtomic(t, rogueCertPath, rogueCert)
	writeFileAtomic(t, rogueKeyPath, rogueKey)

	// 1. Start mTLS 1.3 Control Plane server.
	cpBundle, err := tlsconfig.NewDynamicCertBundle(tlsconfig.Config{
		CertFile:            cpEnt.certPath,
		KeyFile:             cpEnt.keyPath,
		CAFile:              caPath,
		RequireClientCert:   true,
		ReloadCheckInterval: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("cpBundle: %v", err)
	}
	defer func() { _ = cpBundle.Close() }()

	store := controlplane.NewMemoryStore()
	remoteExec, err := NewRemoteClusterExecutor(RemoteClusterExecutorConfig{
		Store: store,
		HTTPClient: tlsconfig.NewBundleHTTPClient(
			cpBundle,
			tlsconfig.ClientOptions{
				AllowedServerRoles: []tlsconfig.Role{tlsconfig.RoleNode, tlsconfig.RoleSafekeeper},
			},
			3*time.Second, 15*time.Second, 0,
		),
	})
	if err != nil {
		t.Fatalf("NewRemoteClusterExecutor: %v", err)
	}
	ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store:    store,
		Executor: remoteExec,
	})
	if err != nil {
		t.Fatalf("NewController: %v", err)
	}
	cpSrv, err := controlplane.NewServer(ctrl, controlplane.ServerConfig{})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	rawCPLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("cp listen: %v", err)
	}
	reqTrue := true
	cpTLSLn := tls.NewListener(rawCPLn, cpBundle.ServerTLSConfig(tlsconfig.ServerOptions{
		RequireClientCert: &reqTrue,
		AllowedClientRoles: []tlsconfig.Role{
			tlsconfig.RoleControlPlane,
			tlsconfig.RoleNode,
			tlsconfig.RoleSafekeeper,
			tlsconfig.RoleClient,
		},
	}))
	cpHTTP := &http.Server{
		Handler:           WrapControlPlaneHTTP(cpBundle, true, cpSrv.Handler()),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() { _ = cpHTTP.Serve(cpTLSLn) }()
	defer func() { _ = cpHTTP.Close() }()
	cpURL := "https://" + rawCPLn.Addr().String()

	// 2. Start 3-node mTLS 1.3 SafekeeperServer pool registering with Control Plane over mTLS.
	var (
		skPeers    map[uint64]string
		skServers  []*SafekeeperServer
		skHTTPURLs []string
	)
	for attempt := 1; attempt <= maxBindRetryAttempts; attempt++ {
		skRaftAddrs := reserveLoopbackAddrs(t, 3)
		skPeers = map[uint64]string{
			1: skRaftAddrs[0],
			2: skRaftAddrs[1],
			3: skRaftAddrs[2],
		}
		skServers = make([]*SafekeeperServer, 3)
		skHTTPURLs = make([]string, 3)
		var startErr error
		for i := 0; i < 3; i++ {
			skSrv, err := NewSafekeeperServer(SafekeeperServerConfig{
				NodeID:             uint64(i + 1),
				ControlPlaneNodeID: skEnts[i].id,
				ControlPlaneURL:    cpURL,
				AZ:                 fmt.Sprintf("az-%d", i+1),
				HTTPAddr:           "127.0.0.1:0",
				RaftAddr:           skRaftAddrs[i],
				DataDir:            filepath.Join(dir, fmt.Sprintf("sk-attempt-%d-%d", attempt, i+1)),
				Peers:              skPeers,
				DisableWALSync:     true,
				HeartbeatInterval:  200 * time.Millisecond,
				TLS: TLSConfig{
					CertFile:            skEnts[i].certPath,
					KeyFile:             skEnts[i].keyPath,
					CAFile:              caPath,
					RequireClientCert:   true,
					ReloadCheckInterval: 20 * time.Millisecond,
				},
			})
			if err != nil {
				startErr = fmt.Errorf("NewSafekeeperServer(%d): %w", i+1, err)
				break
			}
			skServers[i] = skSrv
			skHTTPURLs[i] = skSrv.HTTPURL()
			if !strings.HasPrefix(skHTTPURLs[i], "https://") {
				for _, s := range skServers {
					if s != nil {
						_ = s.Close(context.Background())
					}
				}
				t.Fatalf("SafekeeperServer %d HTTPURL = %q, want https://", i+1, skHTTPURLs[i])
			}
		}
		if startErr == nil {
			break
		}
		for _, s := range skServers {
			if s != nil {
				_ = s.Close(context.Background())
			}
		}
		if !isAddrInUseErr(startErr) || attempt == maxBindRetryAttempts {
			t.Fatal(startErr)
		}
		t.Logf("retrying mTLS safekeeper pool startup (attempt %d/%d) after ephemeral port bind conflict: %v", attempt+1, maxBindRetryAttempts, startErr)
	}
	for _, skSrv := range skServers {
		defer func(s *SafekeeperServer) { _ = s.Close(context.Background()) }(skSrv)
	}

	// Open group (p-mtls, epoch 1) via ControlPlane-authenticated HTTP client.
	cpAdminHTTP := tlsconfig.NewBundleHTTPClient(cpBundle, tlsconfig.ClientOptions{}, 2*time.Second, 10*time.Second, 10*time.Second)
	joinFalse := false
	openReqBody, _ := json.Marshal(SafekeeperOpenGroupRequest{
		PartitionID: "p-mtls",
		Epoch:       1,
		Peers:       skPeers,
		NodeIDs:     []uint64{1, 2, 3},
		Join:        &joinFalse,
	})
	for i, u := range skHTTPURLs {
		resp, err := cpAdminHTTP.Post(u+"/v1/safekeeper/open-group", "application/json", bytes.NewReader(openReqBody))
		if err != nil {
			t.Fatalf("open-group on sk-%d over mTLS: %v", i+1, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("open-group sk-%d status = %d, want 200", i+1, resp.StatusCode)
		}
	}

	// 3. Start mTLS 1.3 ModeCloudHot Node backed by the 3-node mTLS Safekeeper pool.
	s3Dir := filepath.Join(dir, "s3-fs")
	hotNode, err := NewNode(ctx, NodeConfig{
		Mode:               ModeCloudHot,
		NodeID:             10,
		ControlPlaneNodeID: nodeEnt.id,
		ControlPlaneURL:    cpURL,
		AZ:                 "az-1",
		PartitionID:        "p-mtls",
		Epoch:              1,
		Role:               virtuallog.RolePrimary,
		DataDir:            filepath.Join(dir, "node-hot"),
		HTTPAddr:           "127.0.0.1:0",
		SafekeeperAddrs:    skHTTPURLs,
		S3:                 S3Config{FSDir: s3Dir},
		HeartbeatInterval:  200 * time.Millisecond,
		TLS: TLSConfig{
			CertFile:            nodeEnt.certPath,
			KeyFile:             nodeEnt.keyPath,
			CAFile:              caPath,
			RequireClientCert:   true,
			ReloadCheckInterval: 20 * time.Millisecond,
		},
	})
	if err != nil {
		t.Fatalf("NewNode(ModeCloudHot mTLS): %v", err)
	}
	defer func() { _ = hotNode.Close(context.Background()) }()
	if !strings.HasPrefix(hotNode.HTTPURL(), "https://") {
		t.Fatalf("hotNode.HTTPURL() = %q, want https://", hotNode.HTTPURL())
	}

	// 4. Start mTLS 1.3 ModeSelfHosted Node with P2P snapshot server enabled.
	selfNode, err := NewNode(ctx, NodeConfig{
		Mode:           ModeSelfHosted,
		NodeID:         1,
		PartitionID:    "p-self",
		Epoch:          1,
		Role:           virtuallog.RolePrimary,
		DataDir:        filepath.Join(dir, "node-self"),
		HTTPAddr:       "127.0.0.1:0",
		RaftAddr:       "127.0.0.1:0",
		P2PAddr:        "127.0.0.1:0",
		DisableWALSync: true,
		TLS: TLSConfig{
			CertFile:            selfNodeEnt.certPath,
			KeyFile:             selfNodeEnt.keyPath,
			CAFile:              caPath,
			RequireClientCert:   true,
			ReloadCheckInterval: 20 * time.Millisecond,
		},
	})
	if err != nil {
		t.Fatalf("NewNode(ModeSelfHosted mTLS): %v", err)
	}
	defer func() { _ = selfNode.Close(context.Background()) }()
	if !strings.HasPrefix(selfNode.P2PSnapshotURL(), "https://") {
		t.Fatalf("selfNode.P2PSnapshotURL() = %q, want https://", selfNode.P2PSnapshotURL())
	}

	// Wait until Control Plane sees all 4 mTLS-registered nodes (3 safekeepers + 1 compute node).
	cpClient, err := controlplane.NewClient(cpURL, controlplane.ClientConfig{HTTPClient: cpAdminHTTP})
	if err != nil {
		t.Fatalf("controlplane.NewClient: %v", err)
	}
	regDeadline := time.Now().Add(5 * time.Second)
	for {
		nodes, err := cpClient.ListNodes(ctx)
		if err == nil && len(nodes) >= 4 {
			break
		}
		if time.Now().After(regDeadline) {
			t.Fatalf("timed out waiting for 4 mTLS nodes to register with controlplane (got %d, err=%v)", len(nodes), err)
		}
		time.Sleep(50 * time.Millisecond)
	}

	// Build client-role, node-role, and rogue HTTP clients.
	clientBundle, err := tlsconfig.NewDynamicCertBundle(tlsconfig.Config{
		CertFile:            clientEnt.certPath,
		KeyFile:             clientEnt.keyPath,
		CAFile:              caPath,
		RequireClientCert:   true,
		ReloadCheckInterval: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("clientBundle: %v", err)
	}
	defer func() { _ = clientBundle.Close() }()

	clientHTTP := tlsconfig.NewBundleHTTPClient(clientBundle, tlsconfig.ClientOptions{}, 2*time.Second, 10*time.Second, 10*time.Second)
	nodeHTTP := tlsconfig.NewBundleHTTPClient(hotNode.TLSBundle(), tlsconfig.ClientOptions{}, 2*time.Second, 10*time.Second, 10*time.Second)

	rogueBundle, err := tlsconfig.NewDynamicCertBundle(tlsconfig.Config{
		CertFile:            rogueCertPath,
		KeyFile:             rogueKeyPath,
		CAFile:              caPath,
		RequireClientCert:   true,
		ReloadCheckInterval: -1,
	})
	if err != nil {
		t.Fatalf("rogueBundle: %v", err)
	}
	defer func() { _ = rogueBundle.Close() }()
	rogueHTTP := tlsconfig.NewBundleHTTPClient(rogueBundle, tlsconfig.ClientOptions{}, 2*time.Second, 5*time.Second, 5*time.Second)

	// 5. Authorized client-role KV PUT + GET over mTLS 1.3 -> 200 OK.
	putReq, _ := http.NewRequestWithContext(ctx, http.MethodPut, hotNode.HTTPURL()+"/kv/k1", strings.NewReader("v1-before-rot"))
	putResp, err := clientHTTP.Do(putReq)
	if err != nil {
		t.Fatalf("client PUT /kv/k1: %v", err)
	}
	_ = putResp.Body.Close()
	if putResp.StatusCode != http.StatusOK {
		t.Fatalf("client PUT /kv/k1 status = %d, want 200", putResp.StatusCode)
	}
	getResp, err := clientHTTP.Get(hotNode.HTTPURL() + "/kv/k1")
	if err != nil {
		t.Fatalf("client GET /kv/k1: %v", err)
	}
	gotBody, _ := io.ReadAll(getResp.Body)
	_ = getResp.Body.Close()
	if getResp.StatusCode != http.StatusOK || string(gotBody) != "v1-before-rot" {
		t.Fatalf("client GET /kv/k1 = (%d, %q), want (200, v1-before-rot)", getResp.StatusCode, string(gotBody))
	}

	// 6. Unauthorized role rejections (fail closed with HTTP 403 or TLS handshake rejection):
	// 6a. Client-role cert on Node /admin/status (and path-traversal/double-slash variants) -> HTTP 403!
	for _, adminPath := range []string{"/admin/status", "//admin/status", "/kv/../admin/status"} {
		resp, err := clientHTTP.Get(hotNode.HTTPURL() + adminPath)
		if err != nil {
			t.Fatalf("client GET %s: %v", adminPath, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden {
			t.Fatalf("client GET %s status = %d, want 403", adminPath, resp.StatusCode)
		}
	}

	// 6b. Node-role cert on Node /admin/status -> HTTP 200!
	resp, err := nodeHTTP.Get(hotNode.HTTPURL() + "/admin/status")
	if err != nil {
		t.Fatalf("node GET /admin/status: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("node GET /admin/status status = %d, want 200", resp.StatusCode)
	}

	// 6c. Client-role cert on ControlPlane admin mutation (POST /v1/partitions & POST /v1/nodes/register) -> HTTP 403!
	resp, err = clientHTTP.Post(cpURL+"/v1/partitions", "application/json", strings.NewReader(`{"partition_id":"p-denied","tier":"cold"}`))
	if err != nil {
		t.Fatalf("client POST /v1/partitions: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("client POST /v1/partitions status = %d, want 403", resp.StatusCode)
	}
	resp, err = clientHTTP.Post(cpURL+"/v1/nodes/register", "application/json", strings.NewReader(`{"node_id":"rogue","az":"az-1","addr":"https://127.0.0.1:9999","role":"compute"}`))
	if err != nil {
		t.Fatalf("client POST /v1/nodes/register: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("client POST /v1/nodes/register status = %d, want 403", resp.StatusCode)
	}

	// 6d. Client-role cert on SafekeeperServer HTTP -> TLS handshake rejection (or 403)!
	if skResp, skErr := clientHTTP.Get(skHTTPURLs[0] + "/v1/health"); skErr == nil {
		_ = skResp.Body.Close()
		t.Fatalf("expected client-role cert to fail TLS handshake on SafekeeperServer, got HTTP %d", skResp.StatusCode)
	}

	// 6e. Node-role cert on SafekeeperServer admin endpoint (/v1/safekeeper/open-group) -> HTTP 403!
	resp, err = nodeHTTP.Post(skHTTPURLs[0]+"/v1/safekeeper/open-group", "application/json", bytes.NewReader(openReqBody))
	if err != nil {
		t.Fatalf("node POST /v1/safekeeper/open-group: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("node POST /v1/safekeeper/open-group status = %d, want 403", resp.StatusCode)
	}

	// 6f. Client-role cert on P2PSnapshotServer -> TLS handshake rejection!
	p2pClientDenied, err := tcp.NewP2PSnapshotClientWithBundle(selfNode.P2PSnapshotURL(), clientBundle, tlsconfig.ClientOptions{})
	if err != nil {
		t.Fatalf("NewP2PSnapshotClientWithTLS(client): %v", err)
	}
	if _, err := p2pClientDenied.Stat(ctx, "p-self/manifest.json"); err == nil {
		t.Fatal("expected client-role cert to be rejected by P2PSnapshotServer")
	}

	// 6g. Rogue CA cert rejected at TLS handshake everywhere!
	for _, targetURL := range []string{hotNode.HTTPURL() + "/healthz", skHTTPURLs[0] + "/healthz", cpURL + "/v1/health"} {
		if r, rerr := rogueHTTP.Get(targetURL); rerr == nil {
			_ = r.Body.Close()
			t.Fatalf("expected rogue CA cert to fail TLS handshake on %s, got HTTP %d", targetURL, r.StatusCode)
		}
	}

	// 7. Live certificate rotation across ALL daemons (ControlPlane, 3 Safekeepers, Node, Client) with ZERO downtime!
	rotateEntity := func(ent entityPaths) *big.Int {
		cPEM, kPEM, ser := pki.issue(t, ent.role, ent.id)
		writeFileAtomic(t, ent.certPath, cPEM)
		writeFileAtomic(t, ent.keyPath, kPEM)
		return ser
	}
	wantCPSer := rotateEntity(cpEnt)
	wantNodeSer := rotateEntity(nodeEnt)
	wantSKSer := make([]*big.Int, 3)
	for i := 0; i < 3; i++ {
		wantSKSer[i] = rotateEntity(skEnts[i])
	}
	wantClientSer := rotateEntity(clientEnt)

	waitBundle := func(name string, b *tlsconfig.DynamicCertBundle, want *big.Int) {
		t.Helper()
		deadline := time.Now().Add(4 * time.Second)
		for b.CurrentLeaf().SerialNumber.Cmp(want) != 0 {
			if time.Now().After(deadline) {
				t.Fatalf("%s did not hot-reload to serial %s (stuck at %s)", name, want, b.CurrentLeaf().SerialNumber)
			}
			time.Sleep(15 * time.Millisecond)
		}
	}
	waitBundle("cp-1", cpBundle, wantCPSer)
	waitBundle("node-1", hotNode.TLSBundle(), wantNodeSer)
	for i := 0; i < 3; i++ {
		waitBundle(skEnts[i].id, skServers[i].TLSBundle(), wantSKSer[i])
	}
	waitBundle("client-1", clientBundle, wantClientSer)

	// Verify fresh TLS 1.3 connections to ControlPlane, Node, and Safekeeper present the rotated serials!
	probeServerSerial := func(name, targetURL string, bundle *tlsconfig.DynamicCertBundle, want *big.Int) {
		t.Helper()
		tr := &http.Transport{
			DisableKeepAlives: true,
			DialTLSContext:    bundle.DialTLSContext(2*time.Second, tlsconfig.ClientOptions{}),
		}
		hc := &http.Client{Transport: tr, Timeout: 5 * time.Second}
		resp, err := hc.Get(targetURL)
		if err != nil {
			t.Fatalf("probe %s (%s) after cert rotation: %v", name, targetURL, err)
		}
		_ = resp.Body.Close()
		if resp.TLS == nil || resp.TLS.Version != tls.VersionTLS13 {
			t.Fatalf("probe %s negotiated non-TLS1.3: %+v", name, resp.TLS)
		}
		gotSer := resp.TLS.PeerCertificates[0].SerialNumber
		if gotSer.Cmp(want) != 0 {
			t.Fatalf("probe %s server cert serial = %s, want rotated %s", name, gotSer, want)
		}
	}
	probeServerSerial("cp-1", cpURL+"/v1/health", clientBundle, wantCPSer)
	probeServerSerial("node-1", hotNode.HTTPURL()+"/healthz", clientBundle, wantNodeSer)
	probeServerSerial("sk-1", skHTTPURLs[0]+"/healthz", hotNode.TLSBundle(), wantSKSer[0])

	// Verify zero-downtime KV write & read through Node -> 3-node mTLS Safekeeper quorum after rotation!
	putReq2, _ := http.NewRequestWithContext(ctx, http.MethodPut, hotNode.HTTPURL()+"/kv/k2", strings.NewReader("v2-after-rot"))
	putResp2, err := clientHTTP.Do(putReq2)
	if err != nil {
		t.Fatalf("post-rotation PUT /kv/k2: %v", err)
	}
	_ = putResp2.Body.Close()
	if putResp2.StatusCode != http.StatusOK {
		t.Fatalf("post-rotation PUT /kv/k2 status = %d, want 200", putResp2.StatusCode)
	}
	for k, wantV := range map[string]string{"k1": "v1-before-rot", "k2": "v2-after-rot"} {
		r, err := clientHTTP.Get(hotNode.HTTPURL() + "/kv/" + k)
		if err != nil {
			t.Fatalf("post-rotation GET /kv/%s: %v", k, err)
		}
		b, _ := io.ReadAll(r.Body)
		_ = r.Body.Close()
		if r.StatusCode != http.StatusOK || string(b) != wantV {
			t.Fatalf("post-rotation GET /kv/%s = (%d, %q), want (200, %q)", k, r.StatusCode, string(b), wantV)
		}
	}
}

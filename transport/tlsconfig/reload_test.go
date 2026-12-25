package tlsconfig_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"github.com/tree-db/treedb-distributed/loglet/safekeeper"
	"github.com/tree-db/treedb-distributed/transport/tcp"
	"github.com/tree-db/treedb-distributed/transport/tlsconfig"
	"treedb.dev/objstore"
)

type testPKI struct {
	caCert  *x509.Certificate
	caKey   ed25519.PrivateKey
	caPEM   []byte
	nextSer atomic.Int64
}

func newTestPKI(t *testing.T, cn string) *testPKI {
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
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse CA cert: %v", err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	p := &testPKI{caCert: cert, caKey: priv, caPEM: caPEM}
	p.nextSer.Store(100)
	return p
}

func (p *testPKI) issueCert(t *testing.T, role tlsconfig.Role, id string, dnsNames []string) (certPEM, keyPEM []byte, serial *big.Int) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate leaf key: %v", err)
	}
	serial = big.NewInt(p.nextSer.Add(1))
	now := time.Now().Add(-time.Minute)

	var uris []*url.URL
	if role != "" {
		u, err := url.Parse(tlsconfig.FormatRoleURI(role, id))
		if err != nil {
			t.Fatalf("parse role URI: %v", err)
		}
		uris = append(uris, u)
	}

	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: id},
		NotBefore:    now,
		NotAfter:     now.Add(2 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     append([]string{"localhost"}, dnsNames...),
		URIs:         uris,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, p.caCert, pub, p.caKey)
	if err != nil {
		t.Fatalf("create leaf cert: %v", err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatalf("marshal leaf key: %v", err)
	}
	certPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM = pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	return certPEM, keyPEM, serial
}

func writeAtomicFile(t *testing.T, path string, data []byte) {
	t.Helper()
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		t.Fatalf("write temp %s: %v", tmp, err)
	}
	if err := os.Rename(tmp, path); err != nil {
		t.Fatalf("rename %s -> %s: %v", tmp, path, err)
	}
}

func TestDynamicCertBundle_HotReloadAndRoleAuth(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	dir := t.TempDir()
	pki := newTestPKI(t, "treedb-test-ca")
	caFile := filepath.Join(dir, "ca.pem")
	writeAtomicFile(t, caFile, pki.caPEM)

	// Issue initial certs for 3 Raft nodes, 1 control plane, and 1 client.
	type certFiles struct {
		certPath string
		keyPath  string
		serial   *big.Int
	}
	makeEntity := func(name string, role tlsconfig.Role, id string) certFiles {
		cPEM, kPEM, ser := pki.issueCert(t, role, id, nil)
		cp := filepath.Join(dir, name+".crt")
		kp := filepath.Join(dir, name+".key")
		writeAtomicFile(t, cp, cPEM)
		writeAtomicFile(t, kp, kPEM)
		return certFiles{certPath: cp, keyPath: kp, serial: ser}
	}

	nodeFiles := make(map[uint64]certFiles)
	nodeBundles := make(map[uint64]*tlsconfig.DynamicCertBundle)
	for _, id := range []uint64{1, 2, 3} {
		cf := makeEntity(fmt.Sprintf("node-%d", id), tlsconfig.RoleNode, fmt.Sprintf("node-%d", id))
		nodeFiles[id] = cf
		b, err := tlsconfig.NewDynamicCertBundle(tlsconfig.Config{
			CertFile:            cf.certPath,
			KeyFile:             cf.keyPath,
			CAFile:              caFile,
			RequireClientCert:   true,
			ReloadCheckInterval: 25 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewDynamicCertBundle(node-%d): %v", id, err)
		}
		nodeBundles[id] = b
		defer func(b *tlsconfig.DynamicCertBundle) { _ = b.Close() }(b)
	}

	cpFiles := makeEntity("cp-1", tlsconfig.RoleControlPlane, "cp-1")
	cpBundle, err := tlsconfig.NewDynamicCertBundle(tlsconfig.Config{
		CertFile:            cpFiles.certPath,
		KeyFile:             cpFiles.keyPath,
		CAFile:              caFile,
		RequireClientCert:   true,
		ReloadCheckInterval: 25 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewDynamicCertBundle(cp): %v", err)
	}
	defer func() { _ = cpBundle.Close() }()

	clientFiles := makeEntity("client-1", tlsconfig.RoleClient, "client-1")
	clientBundle, err := tlsconfig.NewDynamicCertBundle(tlsconfig.Config{
		CertFile:            clientFiles.certPath,
		KeyFile:             clientFiles.keyPath,
		CAFile:              caFile,
		RequireClientCert:   true,
		ReloadCheckInterval: 25 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewDynamicCertBundle(client): %v", err)
	}
	defer func() { _ = clientBundle.Close() }()

	// 1. Start 3-node mTLS 1.3 Raft TCPTransport cluster accepting only RoleNode.
	transports := make(map[uint64]*tcp.TCPTransport)
	for _, id := range []uint64{1, 2, 3} {
		b := nodeBundles[id]
		tr, err := tcp.NewTCPTransport(tcp.TCPConfig{
			ListenAddr: "127.0.0.1:0",
			TLSConfig: b.ServerTLSConfig(tlsconfig.ServerOptions{
				AllowedClientRoles: []tlsconfig.Role{tlsconfig.RoleNode},
			}),
			GetClientTLSConfig: func(addr string) (*tls.Config, error) {
				return b.ClientTLSConfigForAddr(addr, tlsconfig.ClientOptions{
					AllowedServerRoles: []tlsconfig.Role{tlsconfig.RoleNode},
				})
			},
			PeerAuthorizer: tcp.RolePeerAuthorizer(tlsconfig.RoleNode),
		})
		if err != nil {
			t.Fatalf("NewTCPTransport(%d): %v", id, err)
		}
		transports[id] = tr
		defer func(tr *tcp.TCPTransport) { _ = tr.Close() }(tr)
	}
	for _, fromID := range []uint64{1, 2, 3} {
		for _, toID := range []uint64{1, 2, 3} {
			if fromID != toID {
				transports[fromID].AddPeer(toID, transports[toID].Addr())
			}
		}
	}

	// Verify 3-node Raft quorum elects leader over mTLS 1.3.
	router := &testMultiRouter{scoped: map[uint64]safekeeper.Transport{
		1: transports[1].ScopedTransport("p1/e1"),
		2: transports[2].ScopedTransport("p1/e1"),
		3: transports[3].ScopedTransport("p1/e1"),
	}}
	sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:  "p1",
		Epoch:        1,
		NodeIDs:      []uint64{1, 2, 3},
		Transport:    router,
		TickInterval: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet: %v", err)
	}
	defer func() { _ = sk.Close() }()
	if _, err := sk.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader over mTLS 1.3: %v", err)
	}

	// 2. Verify TLS 1.2 client is rejected (strict TLS 1.3 enforcement).
	tls12Cfg, err := nodeBundles[1].ClientTLSConfigForAddr(transports[2].Addr(), tlsconfig.ClientOptions{})
	if err != nil {
		t.Fatalf("ClientTLSConfigForAddr(tls12): %v", err)
	}
	tls12Cfg.MinVersion = tls.VersionTLS12
	tls12Cfg.MaxVersion = tls.VersionTLS12
	if conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 2 * time.Second}, "tcp", transports[2].Addr(), tls12Cfg); err == nil {
		_ = conn.Close()
		t.Fatal("expected TLS 1.2 connection to be rejected by TLS 1.3 server")
	}

	// 3. Verify client-role certificate is rejected from joining Raft TCPTransport!
	clientDialCfg, err := clientBundle.ClientTLSConfigForAddr(transports[1].Addr(), tlsconfig.ClientOptions{})
	if err != nil {
		t.Fatalf("ClientTLSConfigForAddr(client): %v", err)
	}
	if conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 2 * time.Second}, "tcp", transports[1].Addr(), clientDialCfg); err == nil {
		// In TLS 1.3, server alert after client cert verification may be observed on first Read.
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		buf := make([]byte, 1)
		_, rerr := conn.Read(buf)
		_ = conn.Close()
		if rerr == nil {
			t.Fatal("expected client-role cert to be rejected by Raft TCPTransport")
		}
	}

	// 4. Verify control-plane HTTPS endpoint enforces role auth (403 for client role on admin).
	cpMux := http.NewServeMux()
	cpMux.Handle("/admin/status", tlsconfig.RequireRoleMiddleware(true, tlsconfig.RoleControlPlane, tlsconfig.RoleNode)(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		}),
	))
	cpSrv := httptest.NewUnstartedServer(cpMux)
	cpSrv.TLS = cpBundle.ServerTLSConfig(tlsconfig.ServerOptions{
		AllowedClientRoles: []tlsconfig.Role{tlsconfig.RoleControlPlane, tlsconfig.RoleNode, tlsconfig.RoleClient},
	})
	cpSrv.StartTLS()
	defer cpSrv.Close()

	clientHTTP := tlsconfig.NewBundleHTTPClient(clientBundle, tlsconfig.ClientOptions{
		AllowedServerRoles: []tlsconfig.Role{tlsconfig.RoleControlPlane},
	}, 2*time.Second, 5*time.Second, 5*time.Second)
	resp, err := clientHTTP.Get(cpSrv.URL + "/admin/status")
	if err != nil {
		t.Fatalf("client GET /admin/status: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("client-role GET /admin/status status = %d, want 403", resp.StatusCode)
	}

	// Node-role cert MUST succeed on /admin/status.
	nodeHTTP := tlsconfig.NewBundleHTTPClient(nodeBundles[1], tlsconfig.ClientOptions{
		AllowedServerRoles: []tlsconfig.Role{tlsconfig.RoleControlPlane},
	}, 2*time.Second, 5*time.Second, 5*time.Second)
	resp2, err := nodeHTTP.Get(cpSrv.URL + "/admin/status")
	if err != nil {
		t.Fatalf("node GET /admin/status: %v", err)
	}
	_ = resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("node-role GET /admin/status status = %d, want 200", resp2.StatusCode)
	}

	// 5. Rotate node-1 cert atomically on disk and verify live reload & new serial number!
	oldSerial := nodeBundles[1].CurrentLeaf().SerialNumber
	newCertPEM, newKeyPEM, wantNewSerial := pki.issueCert(t, tlsconfig.RoleNode, "node-1", nil)
	if oldSerial.Cmp(wantNewSerial) == 0 {
		t.Fatal("expected distinct rotated serial number")
	}
	writeAtomicFile(t, nodeFiles[1].certPath, newCertPEM)
	writeAtomicFile(t, nodeFiles[1].keyPath, newKeyPEM)

	deadline := time.Now().Add(3 * time.Second)
	for nodeBundles[1].CurrentLeaf().SerialNumber.Cmp(wantNewSerial) != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for hot-reload: got serial %s, want %s",
				nodeBundles[1].CurrentLeaf().SerialNumber, wantNewSerial)
		}
		time.Sleep(15 * time.Millisecond)
	}

	// New TLS connection to node-1 MUST observe the rotated certificate serial number!
	probeCfg, err := nodeBundles[2].ClientTLSConfigForAddr(transports[1].Addr(), tlsconfig.ClientOptions{
		AllowedServerRoles: []tlsconfig.Role{tlsconfig.RoleNode},
	})
	if err != nil {
		t.Fatalf("ClientTLSConfigForAddr(probe): %v", err)
	}
	probeConn, err := tls.DialWithDialer(&net.Dialer{Timeout: 2 * time.Second}, "tcp", transports[1].Addr(), probeCfg)
	if err != nil {
		t.Fatalf("dial node-1 after cert rotation: %v", err)
	}
	gotSerial := probeConn.ConnectionState().PeerCertificates[0].SerialNumber
	_ = probeConn.Close()
	if gotSerial.Cmp(wantNewSerial) != 0 {
		t.Fatalf("new connection peer cert serial = %s, want %s", gotSerial, wantNewSerial)
	}

	// 6. Write corrupt PEM to disk and verify Reload fails closed while keeping the valid cert!
	writeAtomicFile(t, nodeFiles[1].certPath, []byte("-----BEGIN CERTIFICATE-----\nCORRUPT!\n-----END CERTIFICATE-----\n"))
	if err := nodeBundles[1].Reload(); err == nil {
		t.Fatal("expected Reload() to fail on corrupt PEM")
	}
	if cur := nodeBundles[1].CurrentLeaf().SerialNumber; cur.Cmp(wantNewSerial) != 0 {
		t.Fatalf("corrupt PEM overwrote active cert: got %s, want %s", cur, wantNewSerial)
	}

	// Mismatched cert/key pair must also fail closed and retain last valid cert.
	otherCertPEM, _, _ := pki.issueCert(t, tlsconfig.RoleNode, "node-1", nil)
	writeAtomicFile(t, nodeFiles[1].certPath, otherCertPEM)
	if err := nodeBundles[1].Reload(); err == nil {
		t.Fatal("expected Reload() to fail on mismatched cert/key pair")
	}
	if cur := nodeBundles[1].CurrentLeaf().SerialNumber; cur.Cmp(wantNewSerial) != 0 {
		t.Fatalf("mismatched keypair overwrote active cert: got %s, want %s", cur, wantNewSerial)
	}

	// Truncating CA bundle to 0 bytes must fail closed and retain last valid CA pool.
	writeAtomicFile(t, nodeFiles[1].certPath, newCertPEM)
	writeAtomicFile(t, caFile, nil)
	if err := nodeBundles[1].Reload(); err == nil {
		t.Fatal("expected Reload() to fail on truncated empty CA file")
	}
	if nodeBundles[1].CACertPool() == nil {
		t.Fatal("truncated empty CA file cleared active CA pool")
	}
	writeAtomicFile(t, caFile, pki.caPEM)

	// Verify DNS SAN fallback identity parsing as well.
	dnsCertPEM, dnsKeyPEM, _ := pki.issueCert(t, "", "sk-dns", []string{"sk-7.safekeeper.treedb"})
	pair, err := tls.X509KeyPair(dnsCertPEM, dnsKeyPEM)
	if err != nil {
		t.Fatalf("parse DNS SAN keypair: %v", err)
	}
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil {
		t.Fatalf("parse DNS SAN leaf: %v", err)
	}
	ident, err := tlsconfig.AuthorizeCert(leaf, tlsconfig.RoleSafekeeper)
	if err != nil {
		t.Fatalf("AuthorizeCert(DNS SAN): %v", err)
	}
	if ident.Role != tlsconfig.RoleSafekeeper || ident.ID != "sk-7" {
		t.Fatalf("unexpected DNS SAN identity: %+v", ident)
	}
	if _, err := tlsconfig.AuthorizeCert(leaf, tlsconfig.RoleControlPlane); !errors.Is(err, tlsconfig.ErrUnauthorizedRole) {
		t.Fatalf("expected ErrUnauthorizedRole for wrong role, got %v", err)
	}
}

func TestDynamicCertBundle_CAHotReloadAndConcurrentHandshakes(t *testing.T) {
	dir := t.TempDir()
	ca1 := newTestPKI(t, "ca-1")
	ca2 := newTestPKI(t, "ca-2")

	caFile := filepath.Join(dir, "ca.pem")
	writeAtomicFile(t, caFile, ca1.caPEM)

	srvCert1, srvKey1, _ := ca1.issueCert(t, tlsconfig.RoleNode, "srv-1", nil)
	srvCertPath := filepath.Join(dir, "srv.crt")
	srvKeyPath := filepath.Join(dir, "srv.key")
	writeAtomicFile(t, srvCertPath, srvCert1)
	writeAtomicFile(t, srvKeyPath, srvKey1)

	cliCert1, cliKey1, _ := ca1.issueCert(t, tlsconfig.RoleNode, "cli-1", nil)
	cliCertPath := filepath.Join(dir, "cli.crt")
	cliKeyPath := filepath.Join(dir, "cli.key")
	writeAtomicFile(t, cliCertPath, cliCert1)
	writeAtomicFile(t, cliKeyPath, cliKey1)

	srvBundle, err := tlsconfig.NewDynamicCertBundle(tlsconfig.Config{
		CertFile:            srvCertPath,
		KeyFile:             srvKeyPath,
		CAFile:              caFile,
		RequireClientCert:   true,
		ReloadCheckInterval: 15 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("srvBundle: %v", err)
	}
	defer func() { _ = srvBundle.Close() }()

	cliBundle, err := tlsconfig.NewDynamicCertBundle(tlsconfig.Config{
		CertFile:            cliCertPath,
		KeyFile:             cliKeyPath,
		CAFile:              caFile,
		RequireClientCert:   true,
		ReloadCheckInterval: 15 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("cliBundle: %v", err)
	}
	defer func() { _ = cliBundle.Close() }()

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	srv.TLS = srvBundle.ServerTLSConfig(tlsconfig.ServerOptions{
		AllowedClientRoles: []tlsconfig.Role{tlsconfig.RoleNode},
	})
	srv.StartTLS()
	defer srv.Close()

	// Phase 1: CA1 works.
	hc := tlsconfig.NewBundleHTTPClient(cliBundle, tlsconfig.ClientOptions{
		AllowedServerRoles: []tlsconfig.Role{tlsconfig.RoleNode},
	}, 2*time.Second, 5*time.Second, 5*time.Second)
	if resp, err := hc.Get(srv.URL); err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("initial CA1 request failed: resp=%v err=%v", resp, err)
	} else {
		_ = resp.Body.Close()
	}

	// Phase 2: Rotate CA bundle on disk to CA1+CA2, rotate server & client certs to CA2,
	// then cut over CA bundle to CA2-only — all without restarting server or client!
	dualCA := append(append([]byte(nil), ca1.caPEM...), ca2.caPEM...)
	writeAtomicFile(t, caFile, dualCA)
	if err := srvBundle.Reload(); err != nil {
		t.Fatalf("srvBundle dual-CA reload: %v", err)
	}
	if err := cliBundle.Reload(); err != nil {
		t.Fatalf("cliBundle dual-CA reload: %v", err)
	}

	srvCert2, srvKey2, srvSer2 := ca2.issueCert(t, tlsconfig.RoleNode, "srv-1", nil)
	cliCert2, cliKey2, _ := ca2.issueCert(t, tlsconfig.RoleNode, "cli-1", nil)
	writeAtomicFile(t, srvCertPath, srvCert2)
	writeAtomicFile(t, srvKeyPath, srvKey2)
	writeAtomicFile(t, cliCertPath, cliCert2)
	writeAtomicFile(t, cliKeyPath, cliKey2)
	if err := srvBundle.Reload(); err != nil {
		t.Fatalf("srvBundle CA2 cert reload: %v", err)
	}
	if err := cliBundle.Reload(); err != nil {
		t.Fatalf("cliBundle CA2 cert reload: %v", err)
	}

	// Cut over CA file to CA2-only.
	writeAtomicFile(t, caFile, ca2.caPEM)
	if err := srvBundle.Reload(); err != nil {
		t.Fatalf("srvBundle CA2-only reload: %v", err)
	}
	if err := cliBundle.Reload(); err != nil {
		t.Fatalf("cliBundle CA2-only reload: %v", err)
	}

	// Concurrent handshakes + concurrent reloads under -race!
	freshTr := &http.Transport{
		DisableKeepAlives: true,
		DialTLSContext: cliBundle.DialTLSContext(2*time.Second, tlsconfig.ClientOptions{
			AllowedServerRoles: []tlsconfig.Role{tlsconfig.RoleNode},
		}),
	}
	freshHC := &http.Client{Transport: freshTr, Timeout: 5 * time.Second}
	errCh := make(chan error, 16)
	for g := 0; g < 8; g++ {
		go func() {
			for i := 0; i < 4; i++ {
				resp, err := freshHC.Get(srv.URL)
				if err != nil {
					errCh <- err
					return
				}
				ser := resp.TLS.PeerCertificates[0].SerialNumber
				_ = resp.Body.Close()
				if resp.StatusCode != http.StatusOK || ser.Cmp(srvSer2) != 0 {
					errCh <- fmt.Errorf("unexpected status=%d serial=%s want=%s", resp.StatusCode, ser, srvSer2)
					return
				}
			}
			errCh <- nil
		}()
	}
	for i := 0; i < 8; i++ {
		_ = srvBundle.Reload()
		_ = cliBundle.Reload()
	}
	for g := 0; g < 8; g++ {
		if err := <-errCh; err != nil {
			t.Fatalf("concurrent handshake under CA2 failed: %v", err)
		}
	}
}

func TestParseRoleURIAndDNS(t *testing.T) {
	goodURIs := []struct {
		raw  string
		role tlsconfig.Role
		id   string
	}{
		{"treedb://role/node/node-1", tlsconfig.RoleNode, "node-1"},
		{"treedb://role/safekeeper/sk-east-1", tlsconfig.RoleSafekeeper, "sk-east-1"},
		{"treedb://role/controlplane/cp-0", tlsconfig.RoleControlPlane, "cp-0"},
		{"treedb://role/client/app-42", tlsconfig.RoleClient, "app-42"},
		{"spiffe://treedb.prod/role/safekeeper/sk-9", tlsconfig.RoleSafekeeper, "sk-9"},
	}
	for _, tc := range goodURIs {
		got, ok := tlsconfig.ParseRoleURI(tc.raw)
		if !ok || got.Role != tc.role || got.ID != tc.id {
			t.Fatalf("ParseRoleURI(%q) = (%+v, %v), want (%s, %s, true)", tc.raw, got, ok, tc.role, tc.id)
		}
	}

	badURIs := []string{
		"",
		" treedb://role/node/a",
		"treedb://role/node/a ",
		"treedb://role/admin/a",
		"treedb://role/node/",
		"treedb://role/node/.",
		"treedb://role/node/..",
		"treedb://role/node/a/b",
		"treedb://role/node/a?x=1",
		"treedb://role/node/a?",
		"treedb://role/%20node/a",
		"treedb://role/node/%2e%2e",
		"treedb://role:443/node/a",
		"treedb://wrong/node/a",
		"https://role/node/a",
		"spiffe:///role/node/a",
		"spiffe://cluster.local:443/role/node/a",
		"spiffe://cluster.local/role/node/..",
	}
	for _, raw := range badURIs {
		if got, ok := tlsconfig.ParseRoleURI(raw); ok {
			t.Fatalf("ParseRoleURI(%q) unexpectedly succeeded: %+v", raw, got)
		}
	}

	goodDNS := []struct {
		raw  string
		role tlsconfig.Role
		id   string
	}{
		{"node-1.node.treedb", tlsconfig.RoleNode, "node-1"},
		{"sk-2.safekeeper.treedb.internal", tlsconfig.RoleSafekeeper, "sk-2"},
		{"cp-1.controlplane.treedb.local", tlsconfig.RoleControlPlane, "cp-1"},
		{"sub.node-1.node.treedb.", tlsconfig.RoleNode, "sub.node-1"},
	}
	for _, tc := range goodDNS {
		got, ok := tlsconfig.ParseRoleDNS(tc.raw)
		if !ok || got.Role != tc.role || got.ID != tc.id {
			t.Fatalf("ParseRoleDNS(%q) = (%+v, %v), want (%s, %s, true)", tc.raw, got, ok, tc.role, tc.id)
		}
	}

	badDNS := []string{
		"",
		"*.node.treedb",
		"a.*.node.treedb",
		"a..b.node.treedb",
		".node-1.node.treedb",
		"-bad.node.treedb",
		"bad-.node.treedb",
		"bad_char.node.treedb",
		" node-1.node.treedb",
		"node-1.node.treedb ",
		"node-1.node.treedb..",
	}
	for _, raw := range badDNS {
		if got, ok := tlsconfig.ParseRoleDNS(raw); ok {
			t.Fatalf("ParseRoleDNS(%q) unexpectedly succeeded: %+v", raw, got)
		}
	}
}

func TestAuthorizeCert_URIPrecedenceAndConflictingRoles(t *testing.T) {
	uClient, _ := url.Parse("treedb://role/client/app-1")
	uNode, _ := url.Parse("treedb://role/node/node-1")

	// Cert has explicit client URI SAN AND a node DNS SAN fallback:
	// explicit URI SAN MUST take strict precedence (cannot escalate to node!).
	certURIOverDNS := &x509.Certificate{
		URIs:     []*url.URL{uClient},
		DNSNames: []string{"node-1.node.treedb"},
	}
	if _, err := tlsconfig.AuthorizeCert(certURIOverDNS, tlsconfig.RoleNode); !errors.Is(err, tlsconfig.ErrUnauthorizedRole) {
		t.Fatalf("expected URI SAN to override DNS fallback and reject RoleNode, got %v", err)
	}
	if id, err := tlsconfig.AuthorizeCert(certURIOverDNS, tlsconfig.RoleClient); err != nil || id.Role != tlsconfig.RoleClient {
		t.Fatalf("expected RoleClient to match explicit URI SAN, got (%+v, %v)", id, err)
	}

	// Conflicting explicit URI SAN roles MUST fail closed.
	certConflictingURI := &x509.Certificate{
		URIs: []*url.URL{uClient, uNode},
	}
	if _, err := tlsconfig.AuthorizeCert(certConflictingURI, tlsconfig.RoleNode, tlsconfig.RoleClient); !errors.Is(err, tlsconfig.ErrUnauthorizedRole) {
		t.Fatalf("expected conflicting URI SAN roles to fail closed, got %v", err)
	}

	// Conflicting DNS SAN roles (when no URI SANs) MUST fail closed.
	certConflictingDNS := &x509.Certificate{
		DNSNames: []string{"c1.client.treedb", "n1.node.treedb"},
	}
	if _, err := tlsconfig.AuthorizeCert(certConflictingDNS, tlsconfig.RoleNode, tlsconfig.RoleClient); !errors.Is(err, tlsconfig.ErrUnauthorizedRole) {
		t.Fatalf("expected conflicting DNS SAN roles to fail closed, got %v", err)
	}
}

func TestDynamicCertBundle_IPLiteralMissingSANRejected(t *testing.T) {
	dir := t.TempDir()
	pki := newTestPKI(t, "ip-san-ca")
	caFile := filepath.Join(dir, "ca.pem")
	writeAtomicFile(t, caFile, pki.caPEM)

	// Issue a server cert signed by the trusted CA with RoleNode URI SAN and
	// DNS SAN "wrong-host.example" — deliberately MISSING the 127.0.0.1 IP SAN!
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("gen key: %v", err)
	}
	uNode, _ := url.Parse(tlsconfig.FormatRoleURI(tlsconfig.RoleNode, "no-ip-san"))
	now := time.Now().Add(-time.Minute)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(9001),
		Subject:      pkix.Name{CommonName: "no-ip-san"},
		NotBefore:    now,
		NotAfter:     now.Add(2 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		DNSNames:     []string{"wrong-host.example"},
		URIs:         []*url.URL{uNode},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, pki.caCert, pub, pki.caKey)
	if err != nil {
		t.Fatalf("create no-ip cert: %v", err)
	}
	kDER, _ := x509.MarshalPKCS8PrivateKey(priv)
	srvCertPath := filepath.Join(dir, "srv-noip.crt")
	srvKeyPath := filepath.Join(dir, "srv-noip.key")
	writeAtomicFile(t, srvCertPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
	writeAtomicFile(t, srvKeyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: kDER}))

	cliCert, cliKey, _ := pki.issueCert(t, tlsconfig.RoleNode, "cli-1", nil)
	cliCertPath := filepath.Join(dir, "cli.crt")
	cliKeyPath := filepath.Join(dir, "cli.key")
	writeAtomicFile(t, cliCertPath, cliCert)
	writeAtomicFile(t, cliKeyPath, cliKey)

	srvBundle, err := tlsconfig.NewDynamicCertBundle(tlsconfig.Config{
		CertFile: srvCertPath, KeyFile: srvKeyPath, CAFile: caFile, RequireClientCert: true, ReloadCheckInterval: -1,
	})
	if err != nil {
		t.Fatalf("srvBundle: %v", err)
	}
	defer func() { _ = srvBundle.Close() }()

	cliBundle, err := tlsconfig.NewDynamicCertBundle(tlsconfig.Config{
		CertFile: cliCertPath, KeyFile: cliKeyPath, CAFile: caFile, RequireClientCert: true, ReloadCheckInterval: -1,
	})
	if err != nil {
		t.Fatalf("cliBundle: %v", err)
	}
	defer func() { _ = cliBundle.Close() }()

	// 1. HTTPS server (127.0.0.1) via NewBundleHTTPClient MUST reject missing 127.0.0.1 IP SAN!
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	srv.TLS = srvBundle.ServerTLSConfig(tlsconfig.ServerOptions{
		AllowedClientRoles: []tlsconfig.Role{tlsconfig.RoleNode},
	})
	srv.StartTLS()
	defer srv.Close()

	hc := tlsconfig.NewBundleHTTPClient(cliBundle, tlsconfig.ClientOptions{
		AllowedServerRoles: []tlsconfig.Role{tlsconfig.RoleNode},
	}, 2*time.Second, 5*time.Second, 5*time.Second)
	if resp, err := hc.Get(srv.URL); err == nil {
		_ = resp.Body.Close()
		t.Fatal("expected NewBundleHTTPClient to reject server cert missing 127.0.0.1 IP SAN")
	}

	// 2. P2PSnapshotClientWithBundle MUST reject missing 127.0.0.1 IP SAN!
	p2pSrv, err := tcp.NewP2PSnapshotServer(tcp.P2PSnapshotServerConfig{
		ListenAddr:         "127.0.0.1:0",
		Backend:            objstore.NewMemoryBackend(),
		TLSConfig:          srvBundle.ServerTLSConfig(tlsconfig.ServerOptions{AllowedClientRoles: []tlsconfig.Role{tlsconfig.RoleNode}}),
		AllowedClientRoles: []tlsconfig.Role{tlsconfig.RoleNode},
	})
	if err != nil {
		t.Fatalf("NewP2PSnapshotServer: %v", err)
	}
	defer func() { _ = p2pSrv.Close(context.Background()) }()

	p2pCli, err := tcp.NewP2PSnapshotClientWithBundle(p2pSrv.URL(), cliBundle, tlsconfig.ClientOptions{
		AllowedServerRoles: []tlsconfig.Role{tlsconfig.RoleNode},
	})
	if err != nil {
		t.Fatalf("NewP2PSnapshotClientWithBundle: %v", err)
	}
	if _, err := p2pCli.Stat(context.Background(), "p1/manifest.json"); err == nil {
		t.Fatal("expected P2PSnapshotClientWithBundle to reject server cert missing 127.0.0.1 IP SAN")
	}

	// 3. Static ClientTLSConfig without ServerName dialing IP literal MUST also fail closed!
	staticHC := tlsconfig.NewHTTPClient(cliBundle.ClientTLSConfig(tlsconfig.ClientOptions{
		AllowedServerRoles: []tlsconfig.Role{tlsconfig.RoleNode},
	}), 2*time.Second, 5*time.Second, 5*time.Second)
	if resp, err := staticHC.Get(srv.URL); err == nil {
		_ = resp.Body.Close()
		t.Fatal("expected static ClientTLSConfig to fail closed on IP literal without explicit ServerName")
	}
}

func TestDynamicCertBundle_SessionResumptionInvalidatedOnCARotation(t *testing.T) {
	dir := t.TempDir()
	ca1 := newTestPKI(t, "resume-ca-1")
	ca2 := newTestPKI(t, "resume-ca-2")

	// Server starts with CA1 cert + CA1 trust store.
	srvCAFile := filepath.Join(dir, "srv-ca.pem")
	writeAtomicFile(t, srvCAFile, ca1.caPEM)
	srvCert1, srvKey1, _ := ca1.issueCert(t, tlsconfig.RoleNode, "srv-1", nil)
	srvCertPath := filepath.Join(dir, "srv.crt")
	srvKeyPath := filepath.Join(dir, "srv.key")
	writeAtomicFile(t, srvCertPath, srvCert1)
	writeAtomicFile(t, srvKeyPath, srvKey1)

	// Client 1 stays on CA1 cert and trusts CA1+CA2 so it can still verify the
	// server after server rotates to CA2, proving rejection is specifically due
	// to server revoking CA1 and invalidating session tickets!
	dualCAFile := filepath.Join(dir, "dual-ca.pem")
	writeAtomicFile(t, dualCAFile, append(append([]byte(nil), ca1.caPEM...), ca2.caPEM...))
	cli1Cert, cli1Key, _ := ca1.issueCert(t, tlsconfig.RoleNode, "cli-1", nil)
	cli1CertPath := filepath.Join(dir, "cli1.crt")
	cli1KeyPath := filepath.Join(dir, "cli1.key")
	writeAtomicFile(t, cli1CertPath, cli1Cert)
	writeAtomicFile(t, cli1KeyPath, cli1Key)

	srvBundle, err := tlsconfig.NewDynamicCertBundle(tlsconfig.Config{
		CertFile: srvCertPath, KeyFile: srvKeyPath, CAFile: srvCAFile, RequireClientCert: true, ReloadCheckInterval: -1,
	})
	if err != nil {
		t.Fatalf("srvBundle: %v", err)
	}
	defer func() { _ = srvBundle.Close() }()

	cli1Bundle, err := tlsconfig.NewDynamicCertBundle(tlsconfig.Config{
		CertFile: cli1CertPath, KeyFile: cli1KeyPath, CAFile: dualCAFile, RequireClientCert: true, ReloadCheckInterval: -1,
	})
	if err != nil {
		t.Fatalf("cli1Bundle: %v", err)
	}
	defer func() { _ = cli1Bundle.Close() }()

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	srv.TLS = srvBundle.ServerTLSConfig(tlsconfig.ServerOptions{
		AllowedClientRoles: []tlsconfig.Role{tlsconfig.RoleNode},
	})
	srv.StartTLS()
	defer srv.Close()

	// Reuse ONE http.Client (with DisableKeepAlives so every GET does a new TLS
	// handshake exercising TLS 1.3 session ticket resumption!).
	cli1HTTP := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			DisableKeepAlives: true,
			DialTLSContext: cli1Bundle.DialTLSContext(2*time.Second, tlsconfig.ClientOptions{
				AllowedServerRoles: []tlsconfig.Role{tlsconfig.RoleNode},
			}),
		},
	}

	// First request establishes session and receives TLS 1.3 NewSessionTicket.
	resp, err := cli1HTTP.Get(srv.URL)
	if err != nil {
		t.Fatalf("initial CA1 request: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("initial status = %d, want 200", resp.StatusCode)
	}
	// Second request confirms steady-state TLS 1.3 session resumption works!
	resumed := false
	for i := 0; i < 3; i++ {
		r2, err := cli1HTTP.Get(srv.URL)
		if err != nil {
			t.Fatalf("steady-state reconnect %d: %v", i, err)
		}
		if r2.TLS != nil && r2.TLS.DidResume {
			resumed = true
		}
		_ = r2.Body.Close()
		if resumed {
			break
		}
	}
	if !resumed {
		t.Fatal("expected TLS 1.3 session resumption on steady-state reconnect before CA rotation")
	}

	// Part A (server-side revocation): Server rotates CA trust store to CA2-only!
	// Even with cli1HTTP holding a valid session ticket from before rotation,
	// server's rotated session ticket key MUST force full handshake & REJECT CA1 client!
	writeAtomicFile(t, srvCAFile, ca2.caPEM)
	if err := srvBundle.Reload(); err != nil {
		t.Fatalf("srvBundle CA2-only reload: %v", err)
	}
	if r3, err := cli1HTTP.Get(srv.URL); err == nil {
		_ = r3.Body.Close()
		t.Fatalf("revoked CA1 client unexpectedly bypassed server CA rotation (status=%d didResume=%v)",
			r3.StatusCode, r3.TLS != nil && r3.TLS.DidResume)
	}

	// Part B (client-side revocation): Restore server to CA1, establish fresh
	// resumed session from cli2 (initially trusting CA1+CA2), then rotate cli2's
	// CA bundle to CA2-only and confirm cli2's existing http.Client REJECTS CA1 server!
	writeAtomicFile(t, srvCAFile, ca1.caPEM)
	if err := srvBundle.Reload(); err != nil {
		t.Fatalf("srvBundle restore CA1: %v", err)
	}
	cli2CAFile := filepath.Join(dir, "cli2-ca.pem")
	writeAtomicFile(t, cli2CAFile, append(append([]byte(nil), ca1.caPEM...), ca2.caPEM...))
	cli2Bundle, err := tlsconfig.NewDynamicCertBundle(tlsconfig.Config{
		CertFile: cli1CertPath, KeyFile: cli1KeyPath, CAFile: cli2CAFile, RequireClientCert: true, ReloadCheckInterval: -1,
	})
	if err != nil {
		t.Fatalf("cli2Bundle: %v", err)
	}
	defer func() { _ = cli2Bundle.Close() }()

	cli2HTTP := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			DisableKeepAlives: true,
			DialTLSContext: cli2Bundle.DialTLSContext(2*time.Second, tlsconfig.ClientOptions{
				AllowedServerRoles: []tlsconfig.Role{tlsconfig.RoleNode},
			}),
		},
	}
	for i := 0; i < 2; i++ {
		r, err := cli2HTTP.Get(srv.URL)
		if err != nil {
			t.Fatalf("cli2 pre-revocation request %d: %v", i, err)
		}
		_ = r.Body.Close()
	}

	// Rotate cli2's CA trust store to CA2-only (revoking CA1).
	writeAtomicFile(t, cli2CAFile, ca2.caPEM)
	if err := cli2Bundle.Reload(); err != nil {
		t.Fatalf("cli2Bundle CA2-only reload: %v", err)
	}
	if r, err := cli2HTTP.Get(srv.URL); err == nil {
		_ = r.Body.Close()
		t.Fatalf("client with revoked CA1 unexpectedly resumed session with CA1 server (didResume=%v)",
			r.TLS != nil && r.TLS.DidResume)
	}
}

func TestDynamicCertBundle_DialTLSContextHandshakeTimeout(t *testing.T) {
	dir := t.TempDir()
	pki := newTestPKI(t, "timeout-ca")
	caFile := filepath.Join(dir, "ca.pem")
	writeAtomicFile(t, caFile, pki.caPEM)
	cPEM, kPEM, _ := pki.issueCert(t, tlsconfig.RoleNode, "cli-timeout", nil)
	certPath := filepath.Join(dir, "cli.crt")
	keyPath := filepath.Join(dir, "cli.key")
	writeAtomicFile(t, certPath, cPEM)
	writeAtomicFile(t, keyPath, kPEM)

	bundle, err := tlsconfig.NewDynamicCertBundle(tlsconfig.Config{
		CertFile: certPath, KeyFile: keyPath, CAFile: caFile, RequireClientCert: true, ReloadCheckInterval: -1,
	})
	if err != nil {
		t.Fatalf("NewDynamicCertBundle: %v", err)
	}
	defer func() { _ = bundle.Close() }()

	// Raw TCP listener that accepts and stalls forever without speaking TLS.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	defer func() { _ = ln.Close() }()
	accepted := make(chan net.Conn, 2)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			accepted <- c
		}
	}()
	defer func() {
		for {
			select {
			case c := <-accepted:
				_ = c.Close()
			default:
				return
			}
		}
	}()

	// Intentionally set http.Client.Timeout = 0 (unbounded) and pass
	// context.Background() to prove DialTLSContext's HandshakeTimeout bounds the hang!
	hc := tlsconfig.NewBundleHTTPClient(bundle, tlsconfig.ClientOptions{
		HandshakeTimeout: 150 * time.Millisecond,
	}, 2*time.Second, 0, 0)

	start := time.Now()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "https://"+ln.Addr().String()+"/healthz", nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	resp, err := hc.Do(req)
	elapsed := time.Since(start)
	if err == nil {
		_ = resp.Body.Close()
		t.Fatal("expected stalled TLS handshake to fail with timeout")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded, got %v", err)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("stalled TLS handshake took %v, expected bounded ~150ms", elapsed)
	}
}

type testMultiRouter struct {
	scoped map[uint64]safekeeper.Transport
}

func (r *testMultiRouter) Register(nodeID uint64, handler safekeeper.MessageHandler) {
	if st := r.scoped[nodeID]; st != nil {
		st.Register(nodeID, handler)
	}
}

func (r *testMultiRouter) Unregister(nodeID uint64) {
	if st := r.scoped[nodeID]; st != nil {
		st.Unregister(nodeID)
	}
}

func (r *testMultiRouter) Send(ctx context.Context, msg *raftpb.Message) error {
	if st := r.scoped[msg.GetFrom()]; st != nil {
		return st.Send(ctx, msg)
	}
	return nil
}

var _ = proto.Uint64

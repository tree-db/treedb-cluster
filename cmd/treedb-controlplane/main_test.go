package main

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
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/dr"
	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/transport/tlsconfig"
	"treedb.dev/objstore"
)

func TestControlPlaneMux_CreateAndMigrateTierAlias(t *testing.T) {
	store := controlplane.NewMemoryStore()
	ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store:    store,
		Executor: controlplane.NoopExecutor{},
	})
	if err != nil {
		t.Fatalf("NewController: %v", err)
	}
	cpSrv, err := controlplane.NewServer(ctrl, controlplane.ServerConfig{})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	srv := httptest.NewServer(buildControlPlaneMux(ctrl, cpSrv, nil))
	defer srv.Close()

	client, err := controlplane.NewClient(srv.URL, controlplane.ClientConfig{})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	if err := client.Health(t.Context()); err != nil {
		t.Fatalf("Health: %v", err)
	}

	// Register 3 combined nodes across 3 AZs.
	for i, az := range []string{"az-1", "az-2", "az-3"} {
		_, err := client.RegisterNode(t.Context(), controlplane.NodeInfo{
			NodeID:         "n" + string(rune('1'+i)),
			AZ:             az,
			Addr:           "http://127.0.0.1:8080",
			SafekeeperAddr: "127.0.0.1:7400",
			Role:           controlplane.NodeRoleCombined,
		})
		if err != nil {
			t.Fatalf("RegisterNode %d: %v", i, err)
		}
	}

	part, err := client.CreatePartition(t.Context(), "p1", controlplane.TierHot)
	if err != nil {
		t.Fatalf("CreatePartition: %v", err)
	}
	if part.Epoch != 1 || part.Tier != controlplane.TierHot {
		t.Fatalf("unexpected partition: %+v", part)
	}

	// Verify /v1/partitions/{id}/migrate-tier alias works identically to /migrate.
	body, _ := json.Marshal(controlplane.MigrateTierRequest{TargetTier: controlplane.TierCold})
	resp, err := http.Post(srv.URL+"/v1/partitions/p1/migrate-tier", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("POST migrate-tier: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST migrate-tier status = %d, want 200", resp.StatusCode)
	}
	var updated controlplane.PartitionDescriptor
	if err := json.NewDecoder(resp.Body).Decode(&updated); err != nil {
		t.Fatalf("decode migrate-tier response: %v", err)
	}
	if updated.Tier != controlplane.TierCold || updated.Epoch != 2 {
		t.Fatalf("unexpected migrated partition: %+v", updated)
	}
}

// TestMetaRaftHelperProcess is an internal helper entrypoint re-execed by
// TestControlPlane_ThreeProcessMetaRaftSIGKILLFailover so the multi-process
// SIGKILL test spawns real OS processes without invoking `go build`.
func TestMetaRaftHelperProcess(t *testing.T) {
	if os.Getenv("TREEDB_CP_METARAFT_HELPER") != "1" {
		return
	}
	var args []string
	for i, a := range os.Args {
		if a == "--" {
			args = os.Args[i+1:]
			break
		}
	}
	if err := run(args); err != nil {
		fmt.Fprintf(os.Stderr, "helper run failed: %v\n", err)
		os.Exit(1)
	}
	os.Exit(0)
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type controlPlaneHealthResp struct {
	Status    string `json:"status"`
	IsLeader  *bool  `json:"is_leader"`
	LeaderURL string `json:"leader_url"`
}

func reserveFreeAddrs(t *testing.T, n int) []string {
	t.Helper()
	listeners := make([]net.Listener, 0, n)
	addrs := make([]string, 0, n)
	defer func() {
		for _, ln := range listeners {
			_ = ln.Close()
		}
	}()
	for i := 0; i < n; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("reserveFreeAddrs(%d/%d): %v", i+1, n, err)
		}
		listeners = append(listeners, ln)
		addrs = append(addrs, ln.Addr().String())
	}
	return addrs
}

func reserveFreeAddr(t *testing.T) string {
	t.Helper()
	return reserveFreeAddrs(t, 1)[0]
}

// waitThreeProcessClusterReady waits until all 3 control-plane subprocesses have
// bound their HTTP(S) listeners and report status="ok", exactly one process is
// the active Meta-Raft leader, and at least one follower has discovered that
// exact leader URL. Waiting for all 3 listeners eliminates startup races where
// 2/3 quorum elects a leader before the 3rd process binds HTTP or where a
// startup leadership shift redirects/proxies toward an unready peer.
func waitThreeProcessClusterReady(
	t *testing.T,
	httpClient *http.Client,
	scheme string,
	httpAddrs []string,
	requireTLS13 bool,
	timeout time.Duration,
	outputs []*syncBuffer,
) (leaderIdx, followerIdx int) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		allReady := true
		leader := -1
		leaderCount := 0
		healths := make([]controlPlaneHealthResp, len(httpAddrs))
		for i, addr := range httpAddrs {
			resp, err := httpClient.Get(scheme + "://" + addr + "/v1/health")
			if err != nil {
				allReady = false
				break
			}
			var hr controlPlaneHealthResp
			_ = json.NewDecoder(resp.Body).Decode(&hr)
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
			ver := uint16(0)
			if resp.TLS != nil {
				ver = resp.TLS.Version
			}
			statusCode := resp.StatusCode
			_ = resp.Body.Close()

			if statusCode != http.StatusOK || hr.Status != "ok" || (requireTLS13 && ver != tls.VersionTLS13) {
				allReady = false
				break
			}
			healths[i] = hr
			if hr.IsLeader != nil && *hr.IsLeader {
				leader = i
				leaderCount++
			}
		}
		if allReady && leaderCount == 1 && leader >= 0 {
			wantLeaderURL := scheme + "://" + httpAddrs[leader]
			for offset := 1; offset < len(httpAddrs); offset++ {
				cand := (leader + offset) % len(httpAddrs)
				hr := healths[cand]
				if (hr.IsLeader == nil || !*hr.IsLeader) && hr.LeaderURL == wantLeaderURL {
					return leader, cand
				}
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	var diag strings.Builder
	for i, out := range outputs {
		if out != nil {
			fmt.Fprintf(&diag, "\n[%d] %s", i+1, out.String())
		}
	}
	t.Fatalf("timed out waiting for 3-process MetaRaft cluster readiness (%s); outputs:%s", scheme, diag.String())
	return -1, -1
}

func TestControlPlane_ThreeProcessMetaRaftSIGKILLFailover(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}

	ports := reserveFreeAddrs(t, 6)
	httpAddrs := make([]string, 3)
	raftAddrs := make([]string, 3)
	raftPeerEntries := make([]string, 3)
	httpPeerEntries := make([]string, 3)
	for i := 0; i < 3; i++ {
		httpAddrs[i] = ports[2*i]
		raftAddrs[i] = ports[2*i+1]
		raftPeerEntries[i] = fmt.Sprintf("%d=%s", i+1, raftAddrs[i])
		httpPeerEntries[i] = fmt.Sprintf("%d=http://%s", i+1, httpAddrs[i])
	}
	raftPeersFlag := strings.Join(raftPeerEntries, ",")
	httpPeersFlag := strings.Join(httpPeerEntries, ",")

	procs := make([]*exec.Cmd, 3)
	outputs := make([]*syncBuffer, 3)
	for i := 0; i < 3; i++ {
		dataDir := filepath.Join(t.TempDir(), fmt.Sprintf("cp-proc-%d", i+1))
		cmd := exec.Command(exe,
			"-test.run=^TestMetaRaftHelperProcess$",
			"--",
			"-store=metaraft",
			"-data-dir="+dataDir,
			"-listen="+httpAddrs[i],
			"-raft-node-id="+fmt.Sprintf("%d", i+1),
			"-raft-addr="+raftAddrs[i],
			"-raft-peers="+raftPeersFlag,
			"-http-peers="+httpPeersFlag,
			"-executor=noop",
			"-reconcile-interval=100ms",
			"-raft-disable-sync=true",
		)
		cmd.Env = append(os.Environ(), "TREEDB_CP_METARAFT_HELPER=1")
		buf := &syncBuffer{}
		outputs[i] = buf
		cmd.Stdout = buf
		cmd.Stderr = buf
		if err := cmd.Start(); err != nil {
			t.Fatalf("start process %d: %v", i+1, err)
		}
		procs[i] = cmd
		procIdx := i
		t.Cleanup(func() {
			if procs[procIdx] != nil && procs[procIdx].Process != nil {
				_ = procs[procIdx].Process.Kill()
				_ = procs[procIdx].Wait()
			}
		})
	}

	httpClient := &http.Client{Timeout: 2 * time.Second}

	findLeaderProc := func(excludeIdx int, timeout time.Duration) int {
		deadline := time.Now().Add(timeout)
		for time.Now().Before(deadline) {
			for i := 0; i < 3; i++ {
				if i == excludeIdx || procs[i] == nil {
					continue
				}
				resp, err := httpClient.Get("http://" + httpAddrs[i] + "/v1/health")
				if err != nil {
					continue
				}
				var hr controlPlaneHealthResp
				_ = json.NewDecoder(resp.Body).Decode(&hr)
				_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
				statusCode := resp.StatusCode
				_ = resp.Body.Close()
				if statusCode == http.StatusOK && hr.Status == "ok" && hr.IsLeader != nil && *hr.IsLeader {
					return i
				}
			}
			time.Sleep(50 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for 3-process MetaRaft leader (exclude=%d); outputs:\n[1] %s\n[2] %s\n[3] %s",
			excludeIdx, outputs[0].String(), outputs[1].String(), outputs[2].String())
		return -1
	}

	leaderIdx, followerIdx := waitThreeProcessClusterReady(t, httpClient, "http", httpAddrs, false, 15*time.Second, outputs)

	// Send writes through a FOLLOWER HTTP endpoint to verify transparent leader
	// forwarding across real OS processes.
	followerClient, err := controlplane.NewClient("http://"+httpAddrs[followerIdx], controlplane.ClientConfig{Timeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("NewClient follower: %v", err)
	}
	for i, az := range []string{"az-1", "az-2", "az-3"} {
		if _, err := followerClient.RegisterNode(ctx, controlplane.NodeInfo{
			NodeID:             fmt.Sprintf("n%d", i+1),
			AZ:                 az,
			Addr:               fmt.Sprintf("http://127.0.0.1:%d", 8100+i),
			SafekeeperAddr:     fmt.Sprintf("127.0.0.1:%d", 7500+i),
			Role:               controlplane.NodeRoleCombined,
			CapacityPartitions: 32,
		}); err != nil {
			t.Fatalf("RegisterNode %d via follower process: %v", i+1, err)
		}
	}
	created, err := followerClient.CreatePartition(ctx, "p-sigkill-1", controlplane.TierHot)
	if err != nil {
		t.Fatalf("CreatePartition via follower process: %v", err)
	}
	if created.Epoch != 1 {
		t.Fatalf("unexpected initial partition: %+v", created)
	}

	// Hard-kill the leader OS process with SIGKILL!
	if err := procs[leaderIdx].Process.Signal(syscall.SIGKILL); err != nil {
		t.Fatalf("SIGKILL leader process %d: %v", leaderIdx+1, err)
	}
	_ = procs[leaderIdx].Wait()
	procs[leaderIdx] = nil

	// Wait for one of the 2 surviving OS processes to assume Meta-Raft leadership.
	newLeaderIdx := findLeaderProc(leaderIdx, 15*time.Second)
	newLeaderClient, err := controlplane.NewClient("http://"+httpAddrs[newLeaderIdx], controlplane.ClientConfig{Timeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("NewClient new leader: %v", err)
	}

	// Verify pre-SIGKILL metadata is 100% intact on the new leader process.
	got, err := newLeaderClient.GetPartition(ctx, "p-sigkill-1")
	if err != nil {
		t.Fatalf("GetPartition after SIGKILL failover: %v", err)
	}
	if got.PartitionID != "p-sigkill-1" || got.Epoch != 1 {
		t.Fatalf("unexpected partition after SIGKILL failover: %+v", got)
	}

	// Verify the surviving 2/3 quorum continues accepting new mutations!
	created2, err := newLeaderClient.CreatePartition(ctx, "p-sigkill-2", controlplane.TierCold)
	if err != nil {
		t.Fatalf("CreatePartition on surviving 2/3 quorum: %v", err)
	}
	if created2.PartitionID != "p-sigkill-2" || created2.Tier != controlplane.TierCold {
		t.Fatalf("unexpected post-failover partition: %+v", created2)
	}
}

func TestControlPlane_mTLSFlagsAndRoleAuth(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	dir := t.TempDir()
	caPub, caPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("gen CA key: %v", err)
	}
	now := time.Now().Add(-time.Minute)
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "cp-cli-ca"},
		NotBefore:             now,
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, caPub, caPriv)
	if err != nil {
		t.Fatalf("create CA: %v", err)
	}
	caCert, _ := x509.ParseCertificate(caDER)
	caPath := filepath.Join(dir, "ca.pem")
	if err := os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), 0o600); err != nil {
		t.Fatalf("write ca: %v", err)
	}

	writeRoleCert := func(name string, role tlsconfig.Role, ser int64) (string, string) {
		pub, priv, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatalf("gen key: %v", err)
		}
		u, _ := url.Parse(tlsconfig.FormatRoleURI(role, name))
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(ser),
			Subject:      pkix.Name{CommonName: name},
			NotBefore:    now,
			NotAfter:     now.Add(2 * time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature,
			ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
			IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
			DNSNames:     []string{"localhost"},
			URIs:         []*url.URL{u},
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, pub, caPriv)
		if err != nil {
			t.Fatalf("create leaf: %v", err)
		}
		kDER, _ := x509.MarshalPKCS8PrivateKey(priv)
		cp := filepath.Join(dir, name+".crt")
		kp := filepath.Join(dir, name+".key")
		_ = os.WriteFile(cp, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600)
		_ = os.WriteFile(kp, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: kDER}), 0o600)
		return cp, kp
	}

	cpCert, cpKey := writeRoleCert("cp-1", tlsconfig.RoleControlPlane, 10)
	cliCert, cliKey := writeRoleCert("client-1", tlsconfig.RoleClient, 11)

	// Invalid partial TLS flags must fail fast.
	if err := run([]string{"-tls-cert=" + cpCert}); err == nil {
		t.Fatal("expected partial -tls-cert without -tls-key to fail")
	}

	// Launch real treedb-controlplane subprocess with -tls-* flags.
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	listenAddr := reserveFreeAddr(t)
	cmd := exec.Command(exe,
		"-test.run=^TestMetaRaftHelperProcess$",
		"--",
		"-store=memory",
		"-executor=noop",
		"-listen="+listenAddr,
		"-reconcile-interval=0",
		"-tls-cert="+cpCert,
		"-tls-key="+cpKey,
		"-tls-ca="+caPath,
		"-tls-require-client-cert=true",
		"-tls-reload-interval=50ms",
	)
	cmd.Env = append(os.Environ(), "TREEDB_CP_METARAFT_HELPER=1")
	var out syncBuffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	if err := cmd.Start(); err != nil {
		t.Fatalf("start controlplane: %v", err)
	}
	t.Cleanup(func() {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})

	cpBundle, err := tlsconfig.NewDynamicCertBundle(tlsconfig.Config{
		CertFile: cpCert, KeyFile: cpKey, CAFile: caPath, RequireClientCert: true, ReloadCheckInterval: -1,
	})
	if err != nil {
		t.Fatalf("cpBundle: %v", err)
	}
	defer func() { _ = cpBundle.Close() }()

	cliBundle, err := tlsconfig.NewDynamicCertBundle(tlsconfig.Config{
		CertFile: cliCert, KeyFile: cliKey, CAFile: caPath, RequireClientCert: true, ReloadCheckInterval: -1,
	})
	if err != nil {
		t.Fatalf("cliBundle: %v", err)
	}
	defer func() { _ = cliBundle.Close() }()

	cpHTTP := tlsconfig.NewBundleHTTPClient(cpBundle, tlsconfig.ClientOptions{
		AllowedServerRoles: []tlsconfig.Role{tlsconfig.RoleControlPlane},
	}, 2*time.Second, 5*time.Second, 5*time.Second)
	cliHTTP := tlsconfig.NewBundleHTTPClient(cliBundle, tlsconfig.ClientOptions{
		AllowedServerRoles: []tlsconfig.Role{tlsconfig.RoleControlPlane},
	}, 2*time.Second, 5*time.Second, 5*time.Second)

	baseURL := "https://" + listenAddr
	deadline := time.Now().Add(10 * time.Second)
	for {
		resp, err := cpHTTP.Get(baseURL + "/v1/health")
		if err == nil {
			ver := resp.TLS.Version
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK && ver == tls.VersionTLS13 {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for mTLS controlplane: err=%v output=%s", err, out.String())
		}
		time.Sleep(30 * time.Millisecond)
	}

	// Client-role cert can read /v1/health but gets HTTP 403 on POST /v1/partitions.
	resp, err := cliHTTP.Get(baseURL + "/v1/health")
	if err != nil {
		t.Fatalf("client GET /v1/health: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("client GET /v1/health status = %d, want 200", resp.StatusCode)
	}
	resp, err = cliHTTP.Post(baseURL+"/v1/partitions", "application/json", strings.NewReader(`{"partition_id":"p-x","tier":"cold"}`))
	if err != nil {
		t.Fatalf("client POST /v1/partitions: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("client POST /v1/partitions status = %d, want 403", resp.StatusCode)
	}

	// ControlPlane-role cert succeeds creating metadata via controlplane.Client.
	client, err := controlplane.NewClient(baseURL, controlplane.ClientConfig{HTTPClient: cpHTTP})
	if err != nil {
		t.Fatalf("controlplane.NewClient: %v", err)
	}
	if _, err := client.RegisterNode(ctx, controlplane.NodeInfo{
		NodeID: "n1", AZ: "az-1", Addr: "https://127.0.0.1:8080", Role: controlplane.NodeRoleCompute,
	}); err != nil {
		t.Fatalf("RegisterNode over mTLS 1.3: %v", err)
	}
}

func TestControlPlane_ThreeProcessMetaRaftMTLSLeaderForwarding(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	dir := t.TempDir()
	caPub, caPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("gen CA key: %v", err)
	}
	now := time.Now().Add(-time.Minute)
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "metaraft-mtls-ca"},
		NotBefore:             now,
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, caPub, caPriv)
	if err != nil {
		t.Fatalf("create CA: %v", err)
	}
	caCert, _ := x509.ParseCertificate(caDER)
	caPath := filepath.Join(dir, "ca.pem")
	if err := os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), 0o600); err != nil {
		t.Fatalf("write ca: %v", err)
	}

	writeRoleCert := func(name string, role tlsconfig.Role, ser int64) (string, string) {
		pub, priv, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatalf("gen key: %v", err)
		}
		u, _ := url.Parse(tlsconfig.FormatRoleURI(role, name))
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(ser),
			Subject:      pkix.Name{CommonName: name},
			NotBefore:    now,
			NotAfter:     now.Add(2 * time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature,
			ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
			IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
			DNSNames:     []string{"localhost"},
			URIs:         []*url.URL{u},
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, pub, caPriv)
		if err != nil {
			t.Fatalf("create leaf: %v", err)
		}
		kDER, _ := x509.MarshalPKCS8PrivateKey(priv)
		cp := filepath.Join(dir, name+".crt")
		kp := filepath.Join(dir, name+".key")
		_ = os.WriteFile(cp, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600)
		_ = os.WriteFile(kp, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: kDER}), 0o600)
		return cp, kp
	}

	cpCerts := make([]string, 3)
	cpKeys := make([]string, 3)
	for i := 0; i < 3; i++ {
		cpCerts[i], cpKeys[i] = writeRoleCert(fmt.Sprintf("cp-%d", i+1), tlsconfig.RoleControlPlane, int64(100+i))
	}
	cliCert, cliKey := writeRoleCert("client-fwd", tlsconfig.RoleClient, 200)

	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}

	ports := reserveFreeAddrs(t, 6)
	httpAddrs := make([]string, 3)
	raftAddrs := make([]string, 3)
	raftPeerEntries := make([]string, 3)
	httpPeerEntries := make([]string, 3)
	for i := 0; i < 3; i++ {
		httpAddrs[i] = ports[2*i]
		raftAddrs[i] = ports[2*i+1]
		raftPeerEntries[i] = fmt.Sprintf("%d=%s", i+1, raftAddrs[i])
		httpPeerEntries[i] = fmt.Sprintf("%d=https://%s", i+1, httpAddrs[i])
	}
	raftPeersFlag := strings.Join(raftPeerEntries, ",")
	httpPeersFlag := strings.Join(httpPeerEntries, ",")

	procs := make([]*exec.Cmd, 3)
	outputs := make([]*syncBuffer, 3)
	for i := 0; i < 3; i++ {
		dataDir := filepath.Join(dir, fmt.Sprintf("cp-mtls-proc-%d", i+1))
		cmd := exec.Command(exe,
			"-test.run=^TestMetaRaftHelperProcess$",
			"--",
			"-store=metaraft",
			"-data-dir="+dataDir,
			"-listen="+httpAddrs[i],
			"-raft-node-id="+fmt.Sprintf("%d", i+1),
			"-raft-addr="+raftAddrs[i],
			"-raft-peers="+raftPeersFlag,
			"-http-peers="+httpPeersFlag,
			"-leader-forward=proxy",
			"-executor=noop",
			"-reconcile-interval=100ms",
			"-raft-disable-sync=true",
			"-tls-cert="+cpCerts[i],
			"-tls-key="+cpKeys[i],
			"-tls-ca="+caPath,
			"-tls-require-client-cert=true",
			"-tls-reload-interval=100ms",
		)
		cmd.Env = append(os.Environ(), "TREEDB_CP_METARAFT_HELPER=1")
		buf := &syncBuffer{}
		outputs[i] = buf
		cmd.Stdout = buf
		cmd.Stderr = buf
		if err := cmd.Start(); err != nil {
			t.Fatalf("start mTLS controlplane %d: %v", i+1, err)
		}
		procs[i] = cmd
		procIdx := i
		t.Cleanup(func() {
			if procs[procIdx] != nil && procs[procIdx].Process != nil {
				_ = procs[procIdx].Process.Kill()
				_ = procs[procIdx].Wait()
			}
		})
	}

	cpBundle, err := tlsconfig.NewDynamicCertBundle(tlsconfig.Config{
		CertFile: cpCerts[0], KeyFile: cpKeys[0], CAFile: caPath, RequireClientCert: true, ReloadCheckInterval: -1,
	})
	if err != nil {
		t.Fatalf("cpBundle: %v", err)
	}
	defer func() { _ = cpBundle.Close() }()

	cliBundle, err := tlsconfig.NewDynamicCertBundle(tlsconfig.Config{
		CertFile: cliCert, KeyFile: cliKey, CAFile: caPath, RequireClientCert: true, ReloadCheckInterval: -1,
	})
	if err != nil {
		t.Fatalf("cliBundle: %v", err)
	}
	defer func() { _ = cliBundle.Close() }()

	cpHTTP := tlsconfig.NewBundleHTTPClient(cpBundle, tlsconfig.ClientOptions{
		AllowedServerRoles: []tlsconfig.Role{tlsconfig.RoleControlPlane},
	}, 2*time.Second, 5*time.Second, 5*time.Second)
	cliHTTP := tlsconfig.NewBundleHTTPClient(cliBundle, tlsconfig.ClientOptions{
		AllowedServerRoles: []tlsconfig.Role{tlsconfig.RoleControlPlane},
	}, 2*time.Second, 5*time.Second, 5*time.Second)

	leaderIdx, followerIdx := waitThreeProcessClusterReady(t, cpHTTP, "https", httpAddrs, true, 15*time.Second, outputs)
	followerURL := "https://" + httpAddrs[followerIdx]
	leaderURL := "https://" + httpAddrs[leaderIdx]

	// 1. RoleClient sending an admin mutation (POST /v1/partitions) to a FOLLOWER
	// MUST be rejected with HTTP 403 BEFORE the follower proxies to the leader!
	deniedResp, err := cliHTTP.Post(followerURL+"/v1/partitions", "application/json", strings.NewReader(`{"partition_id":"p-client-denied","tier":"cold"}`))
	if err != nil {
		t.Fatalf("client POST /v1/partitions to follower: %v", err)
	}
	_ = deniedResp.Body.Close()
	if deniedResp.StatusCode != http.StatusForbidden {
		t.Fatalf("client POST /v1/partitions to follower status = %d, want 403 (must reject before leader proxy)", deniedResp.StatusCode)
	}

	// 2. RoleControlPlane sending RegisterNode + CreatePartition to the FOLLOWER
	// MUST transparently forward over mTLS 1.3 proxyHTTPClient to the leader!
	followerClient, err := controlplane.NewClient(followerURL, controlplane.ClientConfig{HTTPClient: cpHTTP})
	if err != nil {
		t.Fatalf("NewClient(follower): %v", err)
	}
	for i, az := range []string{"az-1", "az-2", "az-3"} {
		if _, err := followerClient.RegisterNode(ctx, controlplane.NodeInfo{
			NodeID:             fmt.Sprintf("n-mtls-%d", i+1),
			AZ:                 az,
			Addr:               fmt.Sprintf("https://127.0.0.1:%d", 9100+i),
			SafekeeperAddr:     fmt.Sprintf("127.0.0.1:%d", 9400+i),
			Role:               controlplane.NodeRoleCombined,
			CapacityPartitions: 16,
		}); err != nil {
			t.Fatalf("RegisterNode %d via mTLS follower proxy: %v", i+1, err)
		}
	}
	part, err := followerClient.CreatePartition(ctx, "p-mtls-fwd", controlplane.TierHot)
	if err != nil {
		t.Fatalf("CreatePartition via mTLS follower proxy: %v", err)
	}
	if part.PartitionID != "p-mtls-fwd" || part.Epoch != 1 {
		t.Fatalf("unexpected forwarded partition: %+v", part)
	}

	// Verify the created partition is readable directly from the leader over mTLS 1.3
	// and that the denied client mutation never reached the leader!
	leaderClient, err := controlplane.NewClient(leaderURL, controlplane.ClientConfig{HTTPClient: cpHTTP})
	if err != nil {
		t.Fatalf("NewClient(leader): %v", err)
	}
	got, err := leaderClient.GetPartition(ctx, "p-mtls-fwd")
	if err != nil {
		t.Fatalf("GetPartition on leader: %v", err)
	}
	if got.PartitionID != "p-mtls-fwd" {
		t.Fatalf("unexpected partition on leader: %+v", got)
	}
	if _, err := leaderClient.GetPartition(ctx, "p-client-denied"); err == nil {
		t.Fatal("denied client partition unexpectedly reached leader!")
	}
}

func TestCLI_DRRecoverDryRunAndExecute(t *testing.T) {
	ctx := t.Context()
	workDir := t.TempDir()
	drDir := filepath.Join(workDir, "dr-bucket")
	if err := os.MkdirAll(drDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	drBackend, err := objstore.NewFSBackend(drDir)
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}

	// Missing --objstore-dr-mirror MUST fail closed with ErrObjStoreRequired.
	var emptyOut bytes.Buffer
	if err := runDRRecover([]string{"--dry-run"}, &emptyOut); err == nil {
		t.Fatalf("expected error when --objstore-dr-mirror is omitted")
	}

	// Trailing positional args (e.g., typo before --dry-run) MUST fail closed
	// with ErrInvalidConfig rather than silently executing a live cutover!
	if err := runDRRecover([]string{"--objstore-dr-mirror", "file://" + drDir, "oops", "--dry-run"}, &emptyOut); err == nil {
		t.Fatalf("expected error on unexpected trailing positional argument")
	}
	// Conflicting --prefix and --objstore-prefix MUST fail closed.
	if err := runDRRecover([]string{
		"--objstore-dr-mirror", "file://" + drDir,
		"--prefix", "p1",
		"--objstore-prefix", "p2",
		"--dry-run",
	}, &emptyOut); err == nil {
		t.Fatalf("expected error on conflicting --prefix and --objstore-prefix")
	}

	// Seed a 2-range DR mirror state with asymmetric closed timestamps.
	prefix := "cli-dr-test"
	shipper, err := dr.NewAsyncWALShipper(dr.ShipperConfig{
		DRBackend:      drBackend,
		Prefix:         prefix,
		ClusterID:      "cli-bank",
		Region:         "us-east",
		DRGeneration:   1,
		ConsensusEpoch: 1,
	})
	if err != nil {
		t.Fatalf("NewAsyncWALShipper: %v", err)
	}
	defer func() { _ = shipper.Close() }()

	t1 := hlc.Timestamp{WallTime: 1_700_000_000_100_000_000, Logical: 1}
	t2 := hlc.Timestamp{WallTime: 1_700_000_000_600_000_000, Logical: 1}
	if err := shipper.RegisterRange(ctx, dr.RangeBounds{RangeID: "range-01", EndKey: []byte("m")}, t1); err != nil {
		t.Fatalf("RegisterRange(range-01): %v", err)
	}
	if err := shipper.RegisterRange(ctx, dr.RangeBounds{RangeID: "range-02", StartKey: []byte("m")}, t1); err != nil {
		t.Fatalf("RegisterRange(range-02): %v", err)
	}
	if err := shipper.Enqueue("range-01", dr.WALEntry{
		Kind: controlplane.WALEntryMVCCCommit, Index: 1, RecordTS: t1, CommitTS: t1,
		Key: []byte("a-acct"), Value: []byte("500"),
	}); err != nil {
		t.Fatalf("Enqueue range-01: %v", err)
	}
	if err := shipper.Enqueue("range-02", dr.WALEntry{
		Kind: controlplane.WALEntryMVCCCommit, Index: 1, RecordTS: t1, CommitTS: t1,
		Key: []byte("z-acct"), Value: []byte("500"),
	}); err != nil {
		t.Fatalf("Enqueue range-02: %v", err)
	}
	_ = shipper.AdvanceClosedTimestamp("range-01", t2)
	_ = shipper.AdvanceClosedTimestamp("range-02", t1)
	if _, err := shipper.FlushOnce(ctx); err != nil {
		t.Fatalf("FlushOnce: %v", err)
	}

	// 1. --dry-run emits structured JSON receipt WITHOUT fencing/mutating DR bucket.
	var dryOut bytes.Buffer
	if err := runDRRecover([]string{
		"--objstore-dr-mirror", "file://" + drDir,
		"--prefix", prefix,
		"--region", "eu-central",
		"--dry-run",
	}, &dryOut); err != nil {
		t.Fatalf("runDRRecover(--dry-run): %v", err)
	}
	var dryReceipt drRecoverReceipt
	if err := json.Unmarshal(dryOut.Bytes(), &dryReceipt); err != nil {
		t.Fatalf("unmarshal dry-run JSON %q: %v", dryOut.String(), err)
	}
	if !dryReceipt.DryRun || dryReceipt.TSafe != t1 || dryReceipt.DRGeneration != 1 || dryReceipt.FencedGeneration != 0 || dryReceipt.RecoveredRanges != 2 {
		t.Fatalf("unexpected dry-run receipt: %+v", dryReceipt)
	}

	// 2. Execute mode fences generation 1 -> 2 and recovers both ranges to restoreDir.
	restoreDir := filepath.Join(workDir, "restored")
	var execOut bytes.Buffer
	if err := runDRRecover([]string{
		"--objstore-dr-mirror", "file://" + drDir,
		"--prefix", prefix,
		"--region", "eu-central",
		"--restore-dir", restoreDir,
	}, &execOut); err != nil {
		t.Fatalf("runDRRecover(execute): %v", err)
	}
	var execReceipt drRecoverReceipt
	if err := json.Unmarshal(execOut.Bytes(), &execReceipt); err != nil {
		t.Fatalf("unmarshal execute JSON %q: %v", execOut.String(), err)
	}
	if execReceipt.DryRun || execReceipt.TSafe != t1 || execReceipt.FencedGeneration != 1 || execReceipt.DRGeneration != 2 || execReceipt.ConsensusEpoch != 2 || execReceipt.RecoveredRanges != 2 {
		t.Fatalf("unexpected execute receipt: %+v", execReceipt)
	}
	if _, err := os.Stat(filepath.Join(restoreDir, "range-01")); err != nil {
		t.Fatalf("missing restored range-01: %v", err)
	}
	if _, err := os.Stat(filepath.Join(restoreDir, "range-02")); err != nil {
		t.Fatalf("missing restored range-02: %v", err)
	}
}

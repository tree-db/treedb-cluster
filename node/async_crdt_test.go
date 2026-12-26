package node

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/objstore"

	"github.com/tree-db/treedb-distributed/asyncmm"
	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/crdt"
	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/transport/tlsconfig"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

func TestNode_AsyncCRDT_ValidationAndDisabled501(t *testing.T) {
	ctx := t.Context()

	t.Run("disabled_by_default_returns_501_and_405", func(t *testing.T) {
		n, err := NewNode(ctx, NodeConfig{
			Mode:               ModeSelfHosted,
			NodeID:             1,
			PartitionID:        "p-ac-disabled",
			DataDir:            t.TempDir(),
			HTTPAddr:           "127.0.0.1:0",
			DisableP2PSnapshot: true,
			DisableWALSync:     true,
		})
		if err != nil {
			t.Fatalf("NewNode: %v", err)
		}
		defer func() { _ = n.Close(context.Background()) }()

		if n.AsyncCRDT() != nil {
			t.Fatal("expected AsyncCRDT() == nil when disabled")
		}
		if _, err := n.RepairAsyncCRDTPeer(ctx, "eu-west"); !errors.Is(err, virtuallog.ErrInvalidConfig) {
			t.Fatalf("RepairAsyncCRDTPeer when disabled = %v, want ErrInvalidConfig", err)
		}

		client := &http.Client{Timeout: 5 * time.Second}
		for _, ep := range []string{"/v1/async-crdt/write", "/v1/async-crdt/replicate", "/v1/async-crdt/merkle"} {
			resp, err := client.Post(n.HTTPURL()+ep, "application/json", strings.NewReader(`{}`))
			if err != nil {
				t.Fatalf("POST %s: %v", ep, err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusNotImplemented {
				t.Fatalf("POST %s status = %d, want 501", ep, resp.StatusCode)
			}

			getResp, err := client.Get(n.HTTPURL() + ep)
			if err != nil {
				t.Fatalf("GET %s: %v", ep, err)
			}
			_ = getResp.Body.Close()
			if getResp.StatusCode != http.StatusMethodNotAllowed {
				t.Fatalf("GET %s status = %d, want 405", ep, getResp.StatusCode)
			}
		}

		statsResp, err := client.Get(n.HTTPURL() + "/v1/async-crdt/stats")
		if err != nil {
			t.Fatalf("GET /v1/async-crdt/stats: %v", err)
		}
		_ = statsResp.Body.Close()
		if statsResp.StatusCode != http.StatusNotImplemented {
			t.Fatalf("GET /v1/async-crdt/stats status = %d, want 501", statsResp.StatusCode)
		}
		postStats, err := client.Post(n.HTTPURL()+"/v1/async-crdt/stats", "application/json", strings.NewReader(`{}`))
		if err != nil {
			t.Fatalf("POST /v1/async-crdt/stats: %v", err)
		}
		_ = postStats.Body.Close()
		if postStats.StatusCode != http.StatusMethodNotAllowed {
			t.Fatalf("POST /v1/async-crdt/stats status = %d, want 405", postStats.StatusCode)
		}
	})

	t.Run("invalid_async_crdt_configs_fail_closed", func(t *testing.T) {
		neg := -5 * time.Second
		cases := []struct {
			name string
			cfg  NodeConfig
		}{
			{
				name: "policy_without_region",
				cfg: NodeConfig{
					Mode:               ModeSelfHosted,
					NodeID:             1,
					PartitionID:        "p-ac-inv1",
					DataDir:            t.TempDir(),
					DisableP2PSnapshot: true,
					AsyncCRDT:          AsyncCRDTConfig{Policy: "LWW_FIELD"},
				},
			},
			{
				name: "invalid_policy",
				cfg: NodeConfig{
					Mode:               ModeSelfHosted,
					NodeID:             1,
					PartitionID:        "p-ac-inv2",
					DataDir:            t.TempDir(),
					DisableP2PSnapshot: true,
					AsyncCRDT:          AsyncCRDTConfig{Region: "us-east", Policy: "BOGUS"},
				},
			},
			{
				name: "negative_repair_interval",
				cfg: NodeConfig{
					Mode:               ModeSelfHosted,
					NodeID:             1,
					PartitionID:        "p-ac-inv3",
					DataDir:            t.TempDir(),
					DisableP2PSnapshot: true,
					AsyncCRDT:          AsyncCRDTConfig{Region: "us-east", RepairInterval: &neg},
				},
			},
			{
				name: "self_peer_region",
				cfg: NodeConfig{
					Mode:               ModeSelfHosted,
					NodeID:             1,
					PartitionID:        "p-ac-inv4",
					DataDir:            t.TempDir(),
					DisableP2PSnapshot: true,
					AsyncCRDT: AsyncCRDTConfig{
						Region: "us-east",
						Peers:  map[string]string{"us-east": "http://127.0.0.1:8081"},
					},
				},
			},
			{
				name: "invalid_peer_url",
				cfg: NodeConfig{
					Mode:               ModeSelfHosted,
					NodeID:             1,
					PartitionID:        "p-ac-inv5",
					DataDir:            t.TempDir(),
					DisableP2PSnapshot: true,
					AsyncCRDT: AsyncCRDTConfig{
						Region: "us-east",
						Peers:  map[string]string{"eu-west": "ftp://bad-scheme"},
					},
				},
			},
			{
				name: "query_only_disallows_async_crdt",
				cfg: NodeConfig{
					Mode:        ModeCloudCold,
					PartitionID: "p-ac-qo",
					Role:        RoleQueryOnly,
					DataDir:     t.TempDir(),
					S3:          S3Config{FSDir: t.TempDir()},
					AsyncCRDT:   AsyncCRDTConfig{Region: "us-east"},
				},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, err := NewNode(ctx, tc.cfg)
				if !errors.Is(err, virtuallog.ErrInvalidConfig) {
					t.Fatalf("%s: expected ErrInvalidConfig, got %v", tc.name, err)
				}
			})
		}

		// ParseAsyncCRDTPeers rejects malformed and duplicate conflicting entries.
		if _, err := ParseAsyncCRDTPeers("us-east=http://127.0.0.1:8081,us-east=http://127.0.0.1:8082", "http"); !errors.Is(err, virtuallog.ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig for conflicting peer URLs, got %v", err)
		}
		if _, err := ParseAsyncCRDTPeers("=http://127.0.0.1:8081", "http"); !errors.Is(err, virtuallog.ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig for empty peer region, got %v", err)
		}
	})
}

func TestNode_AsyncCRDT_TwoNodeHTTPConvergeAndMerkleRepair(t *testing.T) {
	ctx := t.Context()

	t.Run("lww_field_shipping_and_merkle_repair_over_http", func(t *testing.T) {
		// Reserve two ephemeral loopback HTTP ports so both nodes know each other's URLs at boot.
		ln1, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen1: %v", err)
		}
		addr1 := ln1.Addr().String()
		_ = ln1.Close()

		ln2, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen2: %v", err)
		}
		addr2 := ln2.Addr().String()
		_ = ln2.Close()

		repairInt := 60 * time.Millisecond
		n1, err := NewNode(ctx, NodeConfig{
			Mode:               ModeSelfHosted,
			NodeID:             1,
			PartitionID:        "p-ac-east",
			DataDir:            t.TempDir(),
			HTTPAddr:           addr1,
			DisableP2PSnapshot: true,
			DisableWALSync:     true,
			AsyncCRDT: AsyncCRDTConfig{
				Region:         "us-east",
				Table:          "profiles",
				Policy:         "LWW_FIELD",
				Peers:          map[string]string{"eu-west": "http://" + addr2},
				RepairInterval: &repairInt,
			},
		})
		if err != nil {
			t.Fatalf("NewNode(n1): %v", err)
		}
		defer func() { _ = n1.Close(context.Background()) }()

		n2, err := NewNode(ctx, NodeConfig{
			Mode:               ModeSelfHosted,
			NodeID:             2,
			PartitionID:        "p-ac-west",
			DataDir:            t.TempDir(),
			HTTPAddr:           addr2,
			DisableP2PSnapshot: true,
			DisableWALSync:     true,
			AsyncCRDT: AsyncCRDTConfig{
				Region:         "eu-west",
				Table:          "profiles",
				Policy:         "LWW_FIELD",
				Peers:          map[string]string{"us-east": "http://" + addr1},
				RepairInterval: &repairInt,
			},
		})
		if err != nil {
			t.Fatalf("NewNode(n2): %v", err)
		}
		defer func() { _ = n2.Close(context.Background()) }()

		client := &http.Client{Timeout: 5 * time.Second}

		// Concurrent disjoint field updates on same key across us-east and eu-west.
		resp1, body1 := doJSONPost(t, client, n1.HTTPURL()+"/v1/async-crdt/write", AsyncCRDTWriteRequest{
			Key:    "user/42",
			Fields: map[string]json.RawMessage{"name": json.RawMessage(`"Alice"`), "tier": json.RawMessage(`"pro"`)},
		})
		if resp1.StatusCode != http.StatusOK {
			t.Fatalf("n1 write status=%d body=%s", resp1.StatusCode, string(body1))
		}
		resp2, body2 := doJSONPost(t, client, n2.HTTPURL()+"/v1/async-crdt/write", AsyncCRDTWriteRequest{
			Key:    "user/42",
			Fields: map[string]json.RawMessage{"city": json.RawMessage(`"Berlin"`), "active": json.RawMessage(`true`)},
		})
		if resp2.StatusCode != http.StatusOK {
			t.Fatalf("n2 write status=%d body=%s", resp2.StatusCode, string(body2))
		}

		// Wait for bit-identical convergence across both nodes.
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			v1, ok1 := n1.AsyncCRDT().Get([]byte("user/42"))
			v2, ok2 := n2.AsyncCRDT().Get([]byte("user/42"))
			if ok1 && ok2 && bytes.Equal(v1, v2) {
				env, decErr := crdt.DecodeFieldLWW(v1)
				if decErr == nil && len(env.Fields) == 4 {
					break
				}
			}
			time.Sleep(20 * time.Millisecond)
		}
		v1, ok1 := n1.AsyncCRDT().Get([]byte("user/42"))
		v2, ok2 := n2.AsyncCRDT().Get([]byte("user/42"))
		if !ok1 || !ok2 || !bytes.Equal(v1, v2) {
			t.Fatalf("nodes did not converge bit-identically: ok1=%v ok2=%v len1=%d len2=%d", ok1, ok2, len(v1), len(v2))
		}
		env, err := crdt.DecodeFieldLWW(v1)
		if err != nil {
			t.Fatalf("DecodeFieldLWW: %v", err)
		}
		if len(env.Fields) != 4 {
			t.Fatalf("expected 4 merged fields (active, city, name, tier), got %d: %+v", len(env.Fields), env.Fields)
		}

		// Verify GET /v1/async-crdt/stats reports 0 echo loops.
		statsResp, err := client.Get(n1.HTTPURL() + "/v1/async-crdt/stats")
		if err != nil {
			t.Fatalf("GET /v1/async-crdt/stats: %v", err)
		}
		var st AsyncCRDTStatsResponse
		if err := json.NewDecoder(statsResp.Body).Decode(&st); err != nil {
			_ = statsResp.Body.Close()
			t.Fatalf("decode stats: %v", err)
		}
		_ = statsResp.Body.Close()
		if st.EchoesSuppressedTotal != 0 || st.LocalWritesTotal < 1 {
			t.Fatalf("unexpected stats on n1: %+v", st)
		}

		// Now simulate WAL-gap divergence: inject a key directly into n1's
		// shipper via ApplyMerkleRepairEntries (which does NOT append to
		// outbound WAL) so ONLY periodic DiffAndRepairBuckets over HTTP
		// /v1/async-crdt/merkle can heal n2!
		gapEnv := crdt.NewFieldLWW(
			map[string][]byte{"recovered": []byte(`"via-merkle"`)},
			crdt.OriginStamp{Timestamp: n1.Clock().Now(), RegionID: "us-east", NodeID: 1},
		)
		gapBytes := crdt.EncodeFieldLWW(gapEnv)
		if _, _, err := n1.AsyncCRDT().ApplyMerkleRepairEntries(ctx, []asyncmm.KVEntry{
			{Key: []byte("user/merkle-healed"), Value: gapBytes},
		}); err != nil {
			t.Fatalf("inject gap entry into n1: %v", err)
		}

		deadline = time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			g2, ok := n2.AsyncCRDT().Get([]byte("user/merkle-healed"))
			if ok && bytes.Equal(g2, gapBytes) {
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
		g2, ok := n2.AsyncCRDT().Get([]byte("user/merkle-healed"))
		if !ok || !bytes.Equal(g2, gapBytes) {
			t.Fatalf("periodic HTTP Merkle repair did not heal n2: ok=%v", ok)
		}
		if n1.AsyncCRDT().MerkleDigest().Root != n2.AsyncCRDT().MerkleDigest().Root {
			t.Fatalf("Merkle roots still diverged after periodic repair")
		}
	})

	t.Run("composite_crdt_pncounter_and_orset_converge", func(t *testing.T) {
		ln1, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen1: %v", err)
		}
		addr1 := ln1.Addr().String()
		_ = ln1.Close()

		ln2, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen2: %v", err)
		}
		addr2 := ln2.Addr().String()
		_ = ln2.Close()

		zeroInt := time.Duration(0)
		n1, err := NewNode(ctx, NodeConfig{
			Mode:               ModeSelfHosted,
			NodeID:             1,
			PartitionID:        "p-crdt-1",
			DataDir:            t.TempDir(),
			HTTPAddr:           addr1,
			DisableP2PSnapshot: true,
			DisableWALSync:     true,
			AsyncCRDT: AsyncCRDTConfig{
				Region:         "us-east",
				Table:          "carts",
				Policy:         "CRDT",
				Peers:          map[string]string{"eu-west": "http://" + addr2},
				RepairInterval: &zeroInt,
			},
		})
		if err != nil {
			t.Fatalf("NewNode(n1): %v", err)
		}
		defer func() { _ = n1.Close(context.Background()) }()

		n2, err := NewNode(ctx, NodeConfig{
			Mode:               ModeSelfHosted,
			NodeID:             2,
			PartitionID:        "p-crdt-2",
			DataDir:            t.TempDir(),
			HTTPAddr:           addr2,
			DisableP2PSnapshot: true,
			DisableWALSync:     true,
			AsyncCRDT: AsyncCRDTConfig{
				Region:         "eu-west",
				Table:          "carts",
				Policy:         "CRDT",
				Peers:          map[string]string{"us-east": "http://" + addr1},
				RepairInterval: &zeroInt,
			},
		})
		if err != nil {
			t.Fatalf("NewNode(n2): %v", err)
		}
		defer func() { _ = n2.Close(context.Background()) }()

		client := &http.Client{Timeout: 5 * time.Second}
		for i := 0; i < 3; i++ {
			r1, b1 := doJSONPost(t, client, n1.HTTPURL()+"/v1/async-crdt/write", AsyncCRDTWriteRequest{
				Key:      "cart/1",
				Counters: map[string]int64{"clicks": 5},
				SetAdds:  map[string][]string{"items": {"sku-east"}},
			})
			if r1.StatusCode != http.StatusOK {
				t.Fatalf("n1 crdt write status=%d body=%s", r1.StatusCode, string(b1))
			}
			r2, b2 := doJSONPost(t, client, n2.HTTPURL()+"/v1/async-crdt/write", AsyncCRDTWriteRequest{
				Key:      "cart/1",
				Counters: map[string]int64{"clicks": 7},
				SetAdds:  map[string][]string{"items": {"sku-west"}},
			})
			if r2.StatusCode != http.StatusOK {
				t.Fatalf("n2 crdt write status=%d body=%s", r2.StatusCode, string(b2))
			}
		}

		// Verify explicit on-demand RepairAsyncCRDTPeer works even with repair_interval=0.
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			v1, ok1 := n1.AsyncCRDT().Get([]byte("cart/1"))
			v2, ok2 := n2.AsyncCRDT().Get([]byte("cart/1"))
			if ok1 && ok2 && bytes.Equal(v1, v2) {
				if comp, derr := asyncmm.DecodeCompositeCRDT(v1); derr == nil && comp.Counters["clicks"].Value() == 36 {
					break
				}
			}
			_, _ = n1.RepairAsyncCRDTPeer(ctx, "eu-west")
			time.Sleep(25 * time.Millisecond)
		}
		v1, _ := n1.AsyncCRDT().Get([]byte("cart/1"))
		v2, _ := n2.AsyncCRDT().Get([]byte("cart/1"))
		if !bytes.Equal(v1, v2) {
			t.Fatalf("composite CRDT did not converge bit-identically")
		}
		comp, err := asyncmm.DecodeCompositeCRDT(v1)
		if err != nil {
			t.Fatalf("DecodeCompositeCRDT: %v", err)
		}
		if got := comp.Counters["clicks"].Value(); got != 36 {
			t.Fatalf("PN-Counter clicks = %d, want 36 (3*5 + 3*7)", got)
		}
		elems := comp.Sets["items"].Elements()
		if len(elems) != 2 {
			t.Fatalf("OR-Set items = %q, want 2 elements", elems)
		}
	})
}

func TestNode_AsyncCRDT_MerkleHTTPErrorFailsClosed(t *testing.T) {
	ctx := t.Context()

	var failMode atomic.Int32 // 1 = fail digest with 500, 2 = valid diverged digest then fail buckets with 500
	failMode.Store(1)

	fakePeer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/async-crdt/replicate" {
			http.Error(w, "simulated partition", http.StatusServiceUnavailable)
			return
		}
		if r.URL.Path != "/v1/async-crdt/merkle" {
			http.NotFound(w, r)
			return
		}
		var req AsyncCRDTMerkleRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mode := failMode.Load()
		if req.Op == "digest" {
			if mode == 1 {
				http.Error(w, "injected digest 500", http.StatusInternalServerError)
				return
			}
			// Return an empty tree digest (which diverges from our local non-empty tree).
			emptyDigest := encodeMerkleDigestWire(asyncmm.NewRangeMerkleTree().Digest())
			writeJSON(w, http.StatusOK, AsyncCRDTMerkleResponse{Op: "digest", Region: "eu-west", Digest: &emptyDigest})
			return
		}
		if req.Op == "buckets" {
			http.Error(w, "injected buckets 500", http.StatusInternalServerError)
			return
		}
		http.Error(w, "unexpected apply after buckets error", http.StatusInternalServerError)
	}))
	defer fakePeer.Close()

	zeroInt := time.Duration(0)
	n, err := NewNode(ctx, NodeConfig{
		Mode:               ModeSelfHosted,
		NodeID:             1,
		PartitionID:        "p-ac-err",
		DataDir:            t.TempDir(),
		HTTPAddr:           "127.0.0.1:0",
		DisableP2PSnapshot: true,
		DisableWALSync:     true,
		AsyncCRDT: AsyncCRDTConfig{
			Region:         "us-east",
			Table:          "items",
			Policy:         "LWW_FIELD",
			Peers:          map[string]string{"eu-west": fakePeer.URL},
			RepairInterval: &zeroInt,
		},
	})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	defer func() { _ = n.Close(context.Background()) }()

	// Commit one local key so local tree is non-empty and diverges from empty remote digest.
	client := &http.Client{Timeout: 5 * time.Second}
	resp, body := doJSONPost(t, client, n.HTTPURL()+"/v1/async-crdt/write", AsyncCRDTWriteRequest{
		Key:    "k1",
		Fields: map[string]json.RawMessage{"v": json.RawMessage(`1`)},
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("write status=%d body=%s", resp.StatusCode, string(body))
	}

	// Case 1: HTTP 500 on "op":"digest" -> must fail closed BEFORE DiffAndRepairBuckets.
	if _, err := n.RepairAsyncCRDTPeer(ctx, "eu-west"); err == nil {
		t.Fatal("expected RepairAsyncCRDTPeer to fail on digest HTTP 500")
	}

	// Case 2: Valid diverged digest, then HTTP 500 on "op":"buckets" ->
	// httpMerklePeerAdapter + failClosedLocalMerklePeer MUST abort WITHOUT
	// calling local ApplyMerkleRepairEntries or bumping MerkleSyncsTotal.
	failMode.Store(2)
	if _, err := n.RepairAsyncCRDTPeer(ctx, "eu-west"); err == nil || !strings.Contains(err.Error(), "injected buckets 500") {
		t.Fatalf("expected RepairAsyncCRDTPeer to fail on buckets HTTP 500, got %v", err)
	}

	stats := n.AsyncCRDT().LagStats()
	if stats.MerkleSyncsTotal != 0 {
		t.Fatalf("MerkleSyncsTotal = %d after failed HTTP repair rounds, want 0 (must fail closed)", stats.MerkleSyncsTotal)
	}
	if n.asyncCRDT.repairErrorsTotal.Load() != 2 {
		t.Fatalf("repairErrorsTotal = %d, want 2", n.asyncCRDT.repairErrorsTotal.Load())
	}
}

func TestNode_AsyncCRDT_MTLSNodeRoleEnforcement(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	pki := newClusterTestPKI(t, "treedb-ac-mtls-ca")
	caFile := filepath.Join(dir, "ca.pem")
	writeFileAtomic(t, caFile, pki.caPEM)
	nodeCertPEM, nodeKeyPEM, _ := pki.issue(t, tlsconfig.RoleNode, "ac-mtls-node")
	nodeCert := filepath.Join(dir, "node.crt")
	nodeKey := filepath.Join(dir, "node.key")
	writeFileAtomic(t, nodeCert, nodeCertPEM)
	writeFileAtomic(t, nodeKey, nodeKeyPEM)

	clientCertPEM, clientKeyPEM, _ := pki.issue(t, tlsconfig.RoleClient, "ac-mtls-client")
	clientCert := filepath.Join(dir, "client.crt")
	clientKey := filepath.Join(dir, "client.key")
	writeFileAtomic(t, clientCert, clientCertPEM)
	writeFileAtomic(t, clientKey, clientKeyPEM)

	zeroInt := time.Duration(0)
	n, err := NewNode(ctx, NodeConfig{
		Mode:               ModeSelfHosted,
		NodeID:             1,
		PartitionID:        "p-ac-mtls",
		DataDir:            t.TempDir(),
		HTTPAddr:           "127.0.0.1:0",
		DisableP2PSnapshot: true,
		DisableWALSync:     true,
		TLS: TLSConfig{
			CertFile:          nodeCert,
			KeyFile:           nodeKey,
			CAFile:            caFile,
			RequireClientCert: true,
		},
		AsyncCRDT: AsyncCRDTConfig{
			Region:         "us-east",
			Table:          "profiles",
			Policy:         "LWW_FIELD",
			RepairInterval: &zeroInt,
		},
	})
	if err != nil {
		t.Fatalf("NewNode(mTLS): %v", err)
	}
	defer func() { _ = n.Close(context.Background()) }()

	makeClient := func(certFile, keyFile string) *http.Client {
		t.Helper()
		pair, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			t.Fatalf("LoadX509KeyPair: %v", err)
		}
		pool := x509.NewCertPool()
		pool.AppendCertsFromPEM(pki.caPEM)
		return &http.Client{
			Timeout: 5 * time.Second,
			Transport: &http.Transport{
				TLSClientConfig: &tls.Config{
					MinVersion:   tls.VersionTLS13,
					RootCAs:      pool,
					Certificates: []tls.Certificate{pair},
				},
			},
		}
	}

	clientRoleHTTP := makeClient(clientCert, clientKey)
	nodeRoleHTTP := makeClient(nodeCert, nodeKey)

	// RoleClient is ALLOWED on /v1/async-crdt/write and /v1/async-crdt/stats.
	wResp, wBody := doJSONPost(t, clientRoleHTTP, n.HTTPURL()+"/v1/async-crdt/write", AsyncCRDTWriteRequest{
		Key:    "k-mtls",
		Fields: map[string]json.RawMessage{"ok": json.RawMessage(`true`)},
	})
	if wResp.StatusCode != http.StatusOK {
		t.Fatalf("RoleClient write status=%d body=%s, want 200", wResp.StatusCode, string(wBody))
	}
	sResp, err := clientRoleHTTP.Get(n.HTTPURL() + "/v1/async-crdt/stats")
	if err != nil {
		t.Fatalf("RoleClient stats: %v", err)
	}
	_ = sResp.Body.Close()
	if sResp.StatusCode != http.StatusOK {
		t.Fatalf("RoleClient stats status=%d, want 200", sResp.StatusCode)
	}

	// RoleClient MUST be REJECTED (403 Forbidden) on node-only /v1/async-crdt/{replicate,merkle}.
	for _, ep := range []string{"/v1/async-crdt/replicate", "/v1/async-crdt/merkle"} {
		resp, err := clientRoleHTTP.Post(n.HTTPURL()+ep, "application/json", strings.NewReader(`{"op":"digest"}`))
		if err != nil {
			t.Fatalf("RoleClient POST %s: %v", ep, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden {
			t.Fatalf("RoleClient POST %s status=%d, want 403 Forbidden", ep, resp.StatusCode)
		}
	}

	// RoleNode is ALLOWED on /v1/async-crdt/merkle.
	mResp, mBody := doJSONPost(t, nodeRoleHTTP, n.HTTPURL()+"/v1/async-crdt/merkle", AsyncCRDTMerkleRequest{Op: "digest"})
	if mResp.StatusCode != http.StatusOK {
		t.Fatalf("RoleNode merkle status=%d body=%s, want 200", mResp.StatusCode, string(mBody))
	}
}

func TestNode_OptInBranchManager_CloneDatabase(t *testing.T) {
	ctx := t.Context()

	// Minimal pgwire SimpleQuery helper for testing standalone Node PGAddr.
	runPGSimpleQuery := func(t *testing.T, addr, query string) (string, error) {
		t.Helper()
		conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
		if err != nil {
			t.Fatalf("dial pgwire %s: %v", addr, err)
		}
		defer func() { _ = conn.Close() }()
		r := bufio.NewReader(conn)
		w := bufio.NewWriter(conn)

		var startup bytes.Buffer
		_ = binary.Write(&startup, binary.BigEndian, uint32(196608))
		startup.WriteString("user\x00treedb\x00database\x00treedb\x00\x00")
		var shdr [4]byte
		binary.BigEndian.PutUint32(shdr[:], uint32(4+startup.Len()))
		_, _ = w.Write(shdr[:])
		_, _ = w.Write(startup.Bytes())
		_ = w.Flush()

		readMsg := func() (byte, []byte, error) {
			var hdr [5]byte
			if _, err := io.ReadFull(r, hdr[:]); err != nil {
				return 0, nil, err
			}
			n := int(binary.BigEndian.Uint32(hdr[1:5]))
			body := make([]byte, n-4)
			if len(body) > 0 {
				if _, err := io.ReadFull(r, body); err != nil {
					return 0, nil, err
				}
			}
			return hdr[0], body, nil
		}
		for {
			mt, body, err := readMsg()
			if err != nil {
				t.Fatalf("pg startup read: %v", err)
			}
			if mt == 'E' {
				t.Fatalf("pg startup error: %s", string(body))
			}
			if mt == 'Z' {
				break
			}
		}

		var qhdr [5]byte
		qhdr[0] = 'Q'
		binary.BigEndian.PutUint32(qhdr[1:5], uint32(4+len(query)+1))
		_, _ = w.Write(qhdr[:])
		_, _ = w.WriteString(query)
		_ = w.WriteByte(0)
		_ = w.Flush()

		var tag string
		var qErr error
		for {
			mt, body, err := readMsg()
			if err != nil {
				return "", err
			}
			switch mt {
			case 'C':
				tag = strings.TrimSuffix(string(body), "\x00")
			case 'E':
				qErr = fmt.Errorf("pg error: %q", string(body))
			case 'Z':
				return tag, qErr
			}
		}
	}

	t.Run("zero_s3_selfhosted_leaves_branch_manager_nil_and_fails_closed_0A000", func(t *testing.T) {
		n, err := NewNode(ctx, NodeConfig{
			Mode:               ModeSelfHosted,
			NodeID:             1,
			PartitionID:        "p-zero-s3",
			DataDir:            t.TempDir(),
			HTTPAddr:           "127.0.0.1:0",
			PGAddr:             "127.0.0.1:0",
			DisableP2PSnapshot: true,
			DisableWALSync:     true,
		})
		if err != nil {
			t.Fatalf("NewNode: %v", err)
		}
		defer func() { _ = n.Close(context.Background()) }()

		if n.BranchManager() != nil {
			t.Fatal("expected BranchManager() == nil on zero-S3 ModeSelfHosted")
		}
		_, qErr := runPGSimpleQuery(t, n.PGAddr(), "CLONE DATABASE prod TO denied;")
		if qErr == nil || !strings.Contains(qErr.Error(), "0A000") {
			t.Fatalf("expected SQLSTATE 0A000 on zero-S3 node, got %v", qErr)
		}
	})

	t.Run("selfhosted_with_invalid_s3_endpoint_fails_closed_at_startup", func(t *testing.T) {
		_, err := NewNode(ctx, NodeConfig{
			Mode:               ModeSelfHosted,
			NodeID:             1,
			PartitionID:        "p-bad-s3-ep",
			DataDir:            t.TempDir(),
			DisableP2PSnapshot: true,
			S3: S3Config{
				Endpoint: "ftp://invalid-endpoint",
			},
		})
		if !errors.Is(err, virtuallog.ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig for invalid S3.Endpoint on ModeSelfHosted, got %v", err)
		}
	})

	t.Run("selfhosted_with_opt_in_objstore_wires_branch_manager_for_pgwire_clone", func(t *testing.T) {
		s3Dir := t.TempDir()
		n, err := NewNode(ctx, NodeConfig{
			Mode:               ModeSelfHosted,
			NodeID:             1,
			PartitionID:        "p-with-s3",
			DataDir:            t.TempDir(),
			HTTPAddr:           "127.0.0.1:0",
			PGAddr:             "127.0.0.1:0",
			DisableP2PSnapshot: true,
			DisableWALSync:     true,
			S3: S3Config{
				FSDir:  s3Dir,
				Prefix: "cluster-clone",
			},
		})
		if err != nil {
			t.Fatalf("NewNode(with S3): %v", err)
		}
		defer func() { _ = n.Close(context.Background()) }()

		bm := n.BranchManager()
		if bm == nil {
			t.Fatal("expected BranchManager() != nil when S3.FSDir is configured")
		}

		// Publish a source snapshot into prod and execute CLONE DATABASE over live node PGAddr!
		srcDir := filepath.Join(t.TempDir(), "src-db")
		db, err := treedb.Open(treedb.Options{Dir: srcDir, MemtableMode: "cow_btree"})
		if err != nil {
			t.Fatalf("treedb.Open: %v", err)
		}
		if err := db.Set([]byte("acct/1"), []byte("100")); err != nil {
			_ = db.Close()
			t.Fatalf("db.Set: %v", err)
		}
		if err := db.Checkpoint(); err != nil {
			_ = db.Close()
			t.Fatalf("db.Checkpoint: %v", err)
		}
		_, err = bm.PublishRangeSnapshot(ctx, controlplane.PublishRangeSnapshotRequest{
			Database:    "prod",
			RangeID:     "range-1",
			Epoch:       1,
			DB:          db,
			LocalDir:    srcDir,
			SnapshotHLC: hlc.Timestamp{WallTime: time.Now().UTC().UnixNano(), Logical: 1},
		})
		_ = db.Close()
		if err != nil {
			t.Fatalf("PublishRangeSnapshot: %v", err)
		}

		if _, err := runPGSimpleQuery(t, n.PGAddr(), "CLONE DATABASE prod TO preview_pr42;"); err != nil {
			t.Fatalf("pgwire CLONE DATABASE on opt-in S3 node failed: %v", err)
		}
		// Duplicate target fails with SQLSTATE 42P04.
		if _, err := runPGSimpleQuery(t, n.PGAddr(), "CLONE DATABASE prod TO preview_pr42;"); err == nil || !strings.Contains(err.Error(), "42P04") {
			t.Fatalf("expected SQLSTATE 42P04 on duplicate clone, got %v", err)
		}
	})

	t.Run("external_catalog_update_visible_without_restart", func(t *testing.T) {
		s3Dir := t.TempDir()
		n, err := NewNode(ctx, NodeConfig{
			Mode:               ModeSelfHosted,
			NodeID:             1,
			PartitionID:        "p-ext-cat",
			DataDir:            t.TempDir(),
			HTTPAddr:           "127.0.0.1:0",
			PGAddr:             "127.0.0.1:0",
			DisableP2PSnapshot: true,
			DisableWALSync:     true,
			S3: S3Config{
				FSDir:  s3Dir,
				Prefix: "ext-clone",
			},
		})
		if err != nil {
			t.Fatalf("NewNode: %v", err)
		}
		defer func() { _ = n.Close(context.Background()) }()

		// External process publishes "prod" AFTER n has already started.
		extBackend, err := objstore.NewFSBackend(s3Dir)
		if err != nil {
			t.Fatalf("NewFSBackend: %v", err)
		}
		extBM, err := controlplane.NewPITRBranchManager(controlplane.PITRBranchConfig{
			Backend: extBackend,
			Prefix:  "ext-clone",
		})
		if err != nil {
			t.Fatalf("ext NewPITRBranchManager: %v", err)
		}
		srcDir := filepath.Join(t.TempDir(), "ext-src")
		db, err := treedb.Open(treedb.Options{Dir: srcDir, MemtableMode: "cow_btree"})
		if err != nil {
			t.Fatalf("treedb.Open: %v", err)
		}
		_ = db.Set([]byte("k1"), []byte("v1"))
		_ = db.Checkpoint()
		_, err = extBM.PublishRangeSnapshot(ctx, controlplane.PublishRangeSnapshotRequest{
			Database:    "prod",
			RangeID:     "r1",
			Epoch:       1,
			DB:          db,
			LocalDir:    srcDir,
			SnapshotHLC: hlc.Timestamp{WallTime: time.Now().UTC().UnixNano(), Logical: 1},
		})
		_ = db.Close()
		if err != nil {
			t.Fatalf("ext PublishRangeSnapshot: %v", err)
		}

		// Running node reloads latest catalog on CLONE without restart.
		if _, err := runPGSimpleQuery(t, n.PGAddr(), "CLONE DATABASE prod TO fresh_clone;"); err != nil {
			t.Fatalf("CLONE DATABASE after external publish failed: %v", err)
		}
	})

	t.Run("corrupt_catalog_does_not_block_oltp_startup", func(t *testing.T) {
		s3Dir := t.TempDir()
		badCatPath := filepath.Join(s3Dir, "broken-cat", "meta", "pitr_branch_catalog.json")
		if err := os.MkdirAll(filepath.Dir(badCatPath), 0o755); err != nil {
			t.Fatalf("mkdir: %v", err)
		}
		if err := os.WriteFile(badCatPath, []byte("{corrupt-json"), 0o644); err != nil {
			t.Fatalf("write corrupt catalog: %v", err)
		}
		n, err := NewNode(ctx, NodeConfig{
			Mode:               ModeSelfHosted,
			NodeID:             1,
			PartitionID:        "p-corrupt-cat",
			DataDir:            t.TempDir(),
			HTTPAddr:           "127.0.0.1:0",
			PGAddr:             "127.0.0.1:0",
			DisableP2PSnapshot: true,
			DisableWALSync:     true,
			S3: S3Config{
				FSDir:  s3Dir,
				Prefix: "broken-cat",
			},
		})
		if err != nil {
			t.Fatalf("OLTP startup must not fail on corrupt optional clone catalog: %v", err)
		}
		defer func() { _ = n.Close(context.Background()) }()

		// CLONE fails cleanly at query time while OLTP stays up.
		if _, qErr := runPGSimpleQuery(t, n.PGAddr(), "CLONE DATABASE prod TO fail_clone;"); qErr == nil {
			t.Fatal("expected CLONE DATABASE to fail on corrupt catalog")
		}
	})

	t.Run("lazy_branch_manager_preserves_catalog_on_non_clone_ops", func(t *testing.T) {
		s3Dir := t.TempDir()
		// Seed "prod" from an external manager before starting node.
		extBackend, err := objstore.NewFSBackend(s3Dir)
		if err != nil {
			t.Fatalf("NewFSBackend: %v", err)
		}
		extBM, err := controlplane.NewPITRBranchManager(controlplane.PITRBranchConfig{
			Backend: extBackend,
			Prefix:  "lazy-gc-safe",
		})
		if err != nil {
			t.Fatalf("ext NewPITRBranchManager: %v", err)
		}
		srcDir := filepath.Join(t.TempDir(), "gc-src")
		db, err := treedb.Open(treedb.Options{Dir: srcDir, MemtableMode: "cow_btree"})
		if err != nil {
			t.Fatalf("treedb.Open: %v", err)
		}
		_ = db.Set([]byte("k1"), []byte("v1"))
		_ = db.Checkpoint()
		pubRes, err := extBM.PublishRangeSnapshot(ctx, controlplane.PublishRangeSnapshotRequest{
			Database:    "prod",
			RangeID:     "r1",
			Epoch:       1,
			DB:          db,
			LocalDir:    srcDir,
			SnapshotHLC: hlc.Timestamp{WallTime: time.Now().UTC().UnixNano(), Logical: 1},
		})
		_ = db.Close()
		if err != nil {
			t.Fatalf("ext PublishRangeSnapshot: %v", err)
		}

		// Start node with LazyLoad: true and invoke PinnedSnapshotIDs + MultiRootGC BEFORE any CLONE.
		n, err := NewNode(ctx, NodeConfig{
			Mode:               ModeSelfHosted,
			NodeID:             1,
			PartitionID:        "p-lazy-gc",
			DataDir:            t.TempDir(),
			HTTPAddr:           "127.0.0.1:0",
			DisableP2PSnapshot: true,
			DisableWALSync:     true,
			S3: S3Config{
				FSDir:  s3Dir,
				Prefix: "lazy-gc-safe",
			},
		})
		if err != nil {
			t.Fatalf("NewNode: %v", err)
		}
		defer func() { _ = n.Close(context.Background()) }()

		pinned, err := n.BranchManager().PinnedSnapshotIDs(ctx, time.Hour)
		if err != nil {
			t.Fatalf("PinnedSnapshotIDs: %v", err)
		}
		if len(pinned) != 1 || pinned[0] != pubRes.Manifest.SnapshotID {
			t.Fatalf("lazy PinnedSnapshotIDs = %v, want [%s]", pinned, pubRes.Manifest.SnapshotID)
		}
		gcStats, err := n.BranchManager().MultiRootGC(ctx, controlplane.MultiRootGCOptions{
			PITRRetention:       time.Hour,
			KeepRecentSnapshots: 2,
			MinObjectAge:        0,
		})
		if err != nil {
			t.Fatalf("MultiRootGC: %v", err)
		}
		if gcStats.LiveBranches < 1 || gcStats.UnreferencedObjectsDeleted != 0 {
			t.Fatalf("lazy MultiRootGC must protect live catalog: %+v", gcStats)
		}
	})
}

func TestNode_AsyncCRDT_DurableRestartAndWALPruning(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	dataDir := t.TempDir()
	zeroInterval := time.Duration(0)

	startSingle := func() *Node {
		n, err := NewNode(ctx, NodeConfig{
			Mode:               ModeSelfHosted,
			NodeID:             1,
			PartitionID:        "p-durable-crdt",
			DataDir:            dataDir,
			HTTPAddr:           "127.0.0.1:0",
			DisableP2PSnapshot: true,
			DisableWALSync:     false,
			AsyncCRDT: AsyncCRDTConfig{
				Region:         "us-east",
				Table:          "profiles",
				Policy:         "LWW_FIELD",
				RepairInterval: &zeroInterval,
			},
		})
		if err != nil {
			t.Fatalf("NewNode: %v", err)
		}
		return n
	}

	n1 := startSingle()
	resp, body := doJSONPost(t, http.DefaultClient, n1.HTTPURL()+"/v1/async-crdt/write", AsyncCRDTWriteRequest{
		Key:    "user/durable",
		Fields: map[string]json.RawMessage{"name": json.RawMessage(`"alice"`)},
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("write status = %d body=%s", resp.StatusCode, string(body))
	}

	// With zero peers, outbound WAL must be pruned immediately (WALFirstSeq == LocalHeadSeq+1).
	st1 := n1.AsyncCRDT().LagStats()
	if st1.LocalHeadSeq != 1 || st1.WALFirstSeq != 2 {
		t.Fatalf("expected immediate WAL pruning with 0 peers: head=%d walFirst=%d", st1.LocalHeadSeq, st1.WALFirstSeq)
	}
	if err := n1.Close(context.Background()); err != nil {
		t.Fatalf("n1.Close: %v", err)
	}

	// Restart node on same DataDir: key and monotonic LocalHeadSeq must survive!
	n2 := startSingle()
	defer func() { _ = n2.Close(context.Background()) }()
	if _, ok := n2.AsyncCRDT().Get([]byte("user/durable")); !ok {
		t.Fatal("acknowledged CRDT write lost across restart")
	}
	st2 := n2.AsyncCRDT().LagStats()
	if st2.LocalHeadSeq != 1 {
		t.Fatalf("LocalHeadSeq after restart = %d, want 1", st2.LocalHeadSeq)
	}
	resp2, body2 := doJSONPost(t, http.DefaultClient, n2.HTTPURL()+"/v1/async-crdt/write", AsyncCRDTWriteRequest{
		Key:    "user/durable-2",
		Fields: map[string]json.RawMessage{"name": json.RawMessage(`"bob"`)},
	})
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("write2 status = %d body=%s", resp2.StatusCode, string(body2))
	}
	var wr AsyncCRDTWriteResponse
	_ = json.Unmarshal(body2, &wr)
	if wr.Seq != 2 {
		t.Fatalf("next seq after restart = %d, want 2", wr.Seq)
	}
	_ = n2.Close(context.Background())

	// Opening same DataDir with a different table must fail closed (scope binding).
	if _, err := NewNode(ctx, NodeConfig{
		Mode:               ModeSelfHosted,
		NodeID:             1,
		PartitionID:        "p-durable-crdt",
		DataDir:            dataDir,
		HTTPAddr:           "127.0.0.1:0",
		DisableP2PSnapshot: true,
		DisableWALSync:     true,
		AsyncCRDT: AsyncCRDTConfig{
			Region:         "us-east",
			Table:          "different_table",
			Policy:         "LWW_FIELD",
			RepairInterval: &zeroInterval,
		},
	}); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig on persisted scope mismatch, got %v", err)
	}
}

func TestNode_AsyncCRDT_MerkleScopeWireLimitAndPartialFailure(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	zeroInterval := time.Duration(0)

	// 1. Table/policy mismatch on Merkle must be rejected with HTTP 400.
	nA, err := NewNode(ctx, NodeConfig{
		Mode:               ModeSelfHosted,
		NodeID:             1,
		PartitionID:        "p-scope",
		DataDir:            t.TempDir(),
		HTTPAddr:           "127.0.0.1:0",
		DisableP2PSnapshot: true,
		DisableWALSync:     true,
		MaxBodyBytes:       16 << 10,
		AsyncCRDT: AsyncCRDTConfig{
			Region:         "us-east",
			Table:          "table_a",
			Policy:         "LWW_ROW",
			RepairInterval: &zeroInterval,
		},
	})
	if err != nil {
		t.Fatalf("NewNode(nA): %v", err)
	}
	defer func() { _ = nA.Close(context.Background()) }()

	badTableResp, _ := doJSONPost(t, http.DefaultClient, nA.HTTPURL()+"/v1/async-crdt/merkle", AsyncCRDTMerkleRequest{
		Op:      "buckets",
		Table:   "table_b",
		Policy:  asyncmm.ConflictPolicyLWWRow,
		Buckets: []uint8{0},
	})
	if badTableResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("mismatched table merkle status = %d, want 400", badTableResp.StatusCode)
	}

	missingScopeResp, _ := doJSONPost(t, http.DefaultClient, nA.HTTPURL()+"/v1/async-crdt/merkle", AsyncCRDTMerkleRequest{
		Op:      "apply",
		Entries: nil,
	})
	if missingScopeResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("missing table/policy on merkle apply status = %d, want 400", missingScopeResp.StatusCode)
	}

	// 2. Oversized write (including cumulative LWW_FIELD growth) must fail closed with 413.
	bigVal := strings.Repeat("x", 10<<10) // > 40% of 16 KiB MaxBodyBytes
	bigResp, _ := doJSONPost(t, http.DefaultClient, nA.HTTPURL()+"/v1/async-crdt/write", AsyncCRDTWriteRequest{
		Key:   "big",
		Value: bigVal,
	})
	if bigResp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized CRDT write status = %d, want 413", bigResp.StatusCode)
	}

	nField, err := NewNode(ctx, NodeConfig{
		Mode:               ModeSelfHosted,
		NodeID:             1,
		PartitionID:        "p-field-budget",
		DataDir:            t.TempDir(),
		HTTPAddr:           "127.0.0.1:0",
		DisableP2PSnapshot: true,
		DisableWALSync:     true,
		MaxBodyBytes:       12 << 10, // safe single raw ~4.8 KiB
		AsyncCRDT: AsyncCRDTConfig{
			Region:         "us-east",
			Table:          "profiles",
			Policy:         "LWW_FIELD",
			RepairInterval: &zeroInterval,
		},
	})
	if err != nil {
		t.Fatalf("NewNode(nField): %v", err)
	}
	defer func() { _ = nField.Close(context.Background()) }()

	chunkStr := fmt.Sprintf("%q", strings.Repeat("a", 2500))
	f1, _ := doJSONPost(t, http.DefaultClient, nField.HTTPURL()+"/v1/async-crdt/write", AsyncCRDTWriteRequest{
		Key:    "cumul",
		Fields: map[string]json.RawMessage{"f1": json.RawMessage(chunkStr)},
	})
	if f1.StatusCode != http.StatusOK {
		t.Fatalf("first LWW_FIELD write status = %d, want 200", f1.StatusCode)
	}
	f2, _ := doJSONPost(t, http.DefaultClient, nField.HTTPURL()+"/v1/async-crdt/write", AsyncCRDTWriteRequest{
		Key:    "cumul",
		Fields: map[string]json.RawMessage{"f2": json.RawMessage(chunkStr)},
	})
	if f2.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("cumulative LWW_FIELD write exceeding wire budget status = %d, want 413", f2.StatusCode)
	}

	// 3. Remote apply failure AFTER local apply must NOT increment MerkleSyncsTotal.
	remotePeer, _ := asyncmm.NewPeerReplicationShipper(asyncmm.ShipperConfig{
		Table:       "table_a",
		LocalRegion: "eu-west",
		LocalNodeID: 2,
		Policy:      asyncmm.ConflictPolicyLWWRow,
	})
	_, _ = remotePeer.ApplyLocalWrite(ctx, []byte("from-remote"), crdt.EncodeWholeRow(crdt.WholeRowLWW{
		Stamp:   crdt.OriginStamp{Timestamp: hlc.Timestamp{WallTime: 100, Logical: 1}, RegionID: "eu-west", NodeID: 2},
		Payload: []byte("rv"),
	}))

	failApplySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req AsyncCRDTMerkleRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		switch req.Op {
		case "digest":
			d := encodeMerkleDigestWire(remotePeer.MerkleDigest())
			writeJSON(w, http.StatusOK, AsyncCRDTMerkleResponse{Op: "digest", Region: "eu-west", Digest: &d})
		case "buckets":
			writeJSON(w, http.StatusOK, AsyncCRDTMerkleResponse{
				Op:      "buckets",
				Region:  "eu-west",
				Entries: encodeMerkleEntriesWire(remotePeer.BucketEntries(req.Buckets)),
			})
		case "apply":
			http.Error(w, "injected remote apply failure", http.StatusInternalServerError)
		}
	}))
	defer failApplySrv.Close()

	nLocal, err := NewNode(ctx, NodeConfig{
		Mode:               ModeSelfHosted,
		NodeID:             1,
		PartitionID:        "p-partial-fail",
		DataDir:            t.TempDir(),
		HTTPAddr:           "127.0.0.1:0",
		DisableP2PSnapshot: true,
		DisableWALSync:     true,
		AsyncCRDT: AsyncCRDTConfig{
			Region:         "us-east",
			Table:          "table_a",
			Policy:         "LWW_ROW",
			Peers:          map[string]string{"eu-west": failApplySrv.URL},
			RepairInterval: &zeroInterval,
		},
	})
	if err != nil {
		t.Fatalf("NewNode(nLocal): %v", err)
	}
	defer func() { _ = nLocal.Close(context.Background()) }()

	// Seed local key so remote apply is required.
	wResp, _ := doJSONPost(t, http.DefaultClient, nLocal.HTTPURL()+"/v1/async-crdt/write", AsyncCRDTWriteRequest{
		Key:   "from-local",
		Value: "lv",
	})
	if wResp.StatusCode != http.StatusOK {
		t.Fatalf("seed local write status = %d", wResp.StatusCode)
	}

	if _, err := nLocal.RepairAsyncCRDTPeer(ctx, "eu-west"); err == nil {
		t.Fatal("expected RepairAsyncCRDTPeer to fail when remote apply returns 500")
	}
	if st := nLocal.AsyncCRDT().LagStats(); st.MerkleSyncsTotal != 0 {
		t.Fatalf("MerkleSyncsTotal = %d after failed remote apply, want 0", st.MerkleSyncsTotal)
	}

	// 4. Mismatched receiver_region in replicate ack must be rejected without advancing cursor.
	wrongRegionSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, AsyncCRDTReplicateResponse{
			ReceiverRegion: "ap-south", // wrong region!
			AckedSeq:       1,
			Applied:        1,
		})
	}))
	defer wrongRegionSrv.Close()

	nWrong, err := NewNode(ctx, NodeConfig{
		Mode:               ModeSelfHosted,
		NodeID:             1,
		PartitionID:        "p-wrong-region",
		DataDir:            t.TempDir(),
		HTTPAddr:           "127.0.0.1:0",
		DisableP2PSnapshot: true,
		DisableWALSync:     true,
		AsyncCRDT: AsyncCRDTConfig{
			Region:         "us-east",
			Table:          "table_a",
			Policy:         "LWW_ROW",
			Peers:          map[string]string{"eu-west": wrongRegionSrv.URL},
			RepairInterval: &zeroInterval,
		},
	})
	if err != nil {
		t.Fatalf("NewNode(nWrong): %v", err)
	}
	defer func() { _ = nWrong.Close(context.Background()) }()

	wrWrong, _ := doJSONPost(t, http.DefaultClient, nWrong.HTTPURL()+"/v1/async-crdt/write", AsyncCRDTWriteRequest{
		Key:   "k1",
		Value: "v1",
	})
	if wrWrong.StatusCode != http.StatusOK {
		t.Fatalf("write status=%d", wrWrong.StatusCode)
	}
	if _, serr := nWrong.AsyncCRDT().ShipOnce(ctx, "eu-west"); serr == nil {
		t.Fatal("expected ShipOnce to reject mismatched receiver_region")
	}
	if st := nWrong.AsyncCRDT().LagStats(); st.Peers["eu-west"].LastAckedSeq != 0 {
		t.Fatalf("LastAckedSeq = %d after mismatched receiver_region, want 0", st.Peers["eu-west"].LastAckedSeq)
	}

	// 5. Enlarged 2-region merged LWW_FIELD entry + multi-page bucket repair across 3rd region.
	nR1, err := NewNode(ctx, NodeConfig{
		Mode:               ModeSelfHosted,
		NodeID:             1,
		PartitionID:        "p-r1",
		DataDir:            t.TempDir(),
		HTTPAddr:           "127.0.0.1:0",
		DisableP2PSnapshot: true,
		DisableWALSync:     true,
		MaxBodyBytes:       12 << 10, // safe single raw ~4.8 KiB
		AsyncCRDT: AsyncCRDTConfig{
			Region:         "us-east",
			Table:          "profiles",
			Policy:         "LWW_FIELD",
			RepairInterval: &zeroInterval,
		},
	})
	if err != nil {
		t.Fatalf("NewNode(nR1): %v", err)
	}
	defer func() { _ = nR1.Close(context.Background()) }()

	// Region 1 writes f1 (~2500 B), then receives disjoint f2 (~2500 B) via remote merge
	// so merged entry (~5.2 KiB) exceeds single-entry wire budget (~4.8 KiB), PLUS extra keys for paging!
	val2500 := fmt.Sprintf("%q", strings.Repeat("b", 2500))
	r1W, _ := doJSONPost(t, http.DefaultClient, nR1.HTTPURL()+"/v1/async-crdt/write", AsyncCRDTWriteRequest{
		Key:    "shared/profile",
		Fields: map[string]json.RawMessage{"f1": json.RawMessage(val2500)},
	})
	if r1W.StatusCode != http.StatusOK {
		t.Fatalf("r1 write status=%d", r1W.StatusCode)
	}
	r2Delta := crdt.EncodeFieldLWW(crdt.NewFieldLWW(
		map[string][]byte{"f2": []byte(val2500)},
		crdt.OriginStamp{Timestamp: hlc.Timestamp{WallTime: time.Now().UnixNano(), Logical: 1}, RegionID: "eu-west", NodeID: 2},
	))
	if _, err := nR1.AsyncCRDT().ApplyRemoteMergeBatch(ctx, asyncmm.ReplicationBatch{
		Table:        "profiles",
		OriginRegion: "eu-west",
		Policy:       asyncmm.ConflictPolicyLWWField,
		MinSeq:       1,
		MaxSeq:       1,
		Mutations: []asyncmm.Mutation{{
			Seq:          1,
			OriginRegion: "eu-west",
			OriginNodeID: 2,
			Key:          []byte("shared/profile"),
			Value:        r2Delta,
			HLC:          hlc.Timestamp{WallTime: time.Now().UnixNano(), Logical: 1},
		}},
	}); err != nil {
		t.Fatalf("r1 remote merge f2: %v", err)
	}
	for i := 0; i < 6; i++ {
		resp, _ := doJSONPost(t, http.DefaultClient, nR1.HTTPURL()+"/v1/async-crdt/write", AsyncCRDTWriteRequest{
			Key:    fmt.Sprintf("extra/k%02d", i),
			Fields: map[string]json.RawMessage{"pad": json.RawMessage(fmt.Sprintf("%q", strings.Repeat("p", 1200)))},
		})
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("r1 extra write %d status=%d", i, resp.StatusCode)
		}
	}

	// Region 3 pulls from Region 1 via Merkle repair (exercising BOTH pull-side fragment splitting + multi-page pagination!).
	nR3, err := NewNode(ctx, NodeConfig{
		Mode:               ModeSelfHosted,
		NodeID:             3,
		PartitionID:        "p-r3",
		DataDir:            t.TempDir(),
		HTTPAddr:           "127.0.0.1:0",
		DisableP2PSnapshot: true,
		DisableWALSync:     true,
		MaxBodyBytes:       12 << 10,
		AsyncCRDT: AsyncCRDTConfig{
			Region:         "ap-south",
			Table:          "profiles",
			Policy:         "LWW_FIELD",
			Peers:          map[string]string{"us-east": nR1.HTTPURL()},
			RepairInterval: &zeroInterval,
		},
	})
	if err != nil {
		t.Fatalf("NewNode(nR3): %v", err)
	}
	defer func() { _ = nR3.Close(context.Background()) }()

	if _, err := nR3.RepairAsyncCRDTPeer(ctx, "us-east"); err != nil {
		t.Fatalf("Region 3 pull Merkle repair of enlarged merged entry + paged buckets failed: %v", err)
	}
	if nR3.AsyncCRDT().MerkleDigest().Root != nR1.AsyncCRDT().MerkleDigest().Root {
		t.Fatal("Region 3 Merkle root mismatch after paged + fragmented repair")
	}
}

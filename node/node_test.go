package node

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/virtuallog"
)

func TestValidatePartitionID_RejectsTraversalAndControlChars(t *testing.T) {
	invalid := []string{
		"",
		" ",
		" p1",
		"p1 ",
		".",
		"..",
		"../secret",
		"a/b",
		`a\b`,
		"a..b",
		"bad\x00part",
		"bad\npart",
		"bad\x7fpart",
		string([]byte{0xff, 0xfe}),
	}
	for _, p := range invalid {
		if err := ValidatePartitionID(p); err == nil {
			t.Errorf("ValidatePartitionID(%q) = nil, want error", p)
		}
	}

	valid := []string{"p0", "partition-1", "tenant_42.shard", "alphaNumeric123"}
	for _, p := range valid {
		if err := ValidatePartitionID(p); err != nil {
			t.Errorf("ValidatePartitionID(%q) unexpected error: %v", p, err)
		}
	}
}

func TestParseSafekeeperPath_RejectsEncodedTraversal(t *testing.T) {
	cases := []struct {
		urlPath string
		rawPath string
	}{
		{"/v1/safekeeper/../1/status", ""},
		{"/v1/safekeeper/a/b/1/status", ""},
		{"/v1/safekeeper/p1/0/status", ""},
		{"/v1/safekeeper/p1/01/status", ""},
		{"/v1/safekeeper/p1/1/status", "/v1/safekeeper/p1%2f..%2fetc/1/status"},
		{"/v1/safekeeper/p1/1/status", "/v1/safekeeper/p1%5cfoo/1/status"},
		{"/v1/safekeeper/p1/1/status", "/v1/safekeeper/p1%00/1/status"},
	}
	for _, tc := range cases {
		if _, _, _, err := parseSafekeeperPath(tc.urlPath, tc.rawPath); err == nil {
			t.Errorf("parseSafekeeperPath(%q, %q) = nil, want error", tc.urlPath, tc.rawPath)
		}
	}
}

func TestSafekeeperServer_AndRemoteLoglet_ErrorFidelityAndFailover(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Spin up a 3-node SafekeeperServer cluster in-process to test under -race.
	servers, urls := startInProcessSafekeeperServers(t, 0)

	// Verify HTTP path traversal is rejected with 400 Bad Request.
	resp, err := http.Get(urls[0] + "/v1/safekeeper/..%2Fescape/1/status")
	if err != nil {
		t.Fatalf("GET traversal path: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("traversal status = %d, want 400", resp.StatusCode)
	}

	rl, err := NewRemoteSafekeeperLoglet(ctx, RemoteSafekeeperConfig{
		PartitionID: "p-unit",
		Epoch:       1,
		Addrs:       urls,
	})
	if err != nil {
		t.Fatalf("NewRemoteSafekeeperLoglet: %v", err)
	}
	defer func() { _ = rl.Close() }()

	if rl.PartitionID() != "p-unit" || rl.Epoch() != 1 || rl.Tier() != virtuallog.TierHotSafekeeper {
		t.Fatalf("unexpected loglet metadata: part=%q epoch=%d tier=%q", rl.PartitionID(), rl.Epoch(), rl.Tier())
	}

	wm1, err := rl.Append(ctx, replication.CommandEnvelope{
		IdempotencyKey: "k1",
		Payload:        []byte("payload-1"),
	})
	if err != nil {
		t.Fatalf("Append 1: %v", err)
	}
	if wm1.Index == 0 || wm1.Epoch != 1 || wm1.PartitionID != "p-unit" {
		t.Fatalf("unexpected watermark 1: %+v", wm1)
	}

	// Shut down server 0 (first in URL list) and verify transparent failover.
	if err := servers[0].Close(ctx); err != nil {
		t.Fatalf("Close server 0: %v", err)
	}

	wm2, err := rl.Append(ctx, replication.CommandEnvelope{
		IdempotencyKey: "k2",
		Payload:        []byte("payload-2"),
	})
	if err != nil {
		t.Fatalf("Append 2 after failover: %v", err)
	}
	if wm2.Index <= wm1.Index {
		t.Fatalf("wm2.Index=%d <= wm1.Index=%d", wm2.Index, wm1.Index)
	}

	lwm, err := rl.LinearizableWatermark(ctx)
	if err != nil {
		t.Fatalf("LinearizableWatermark: %v", err)
	}
	if lwm.Index < wm2.Index {
		t.Fatalf("LinearizableWatermark index=%d < %d", lwm.Index, wm2.Index)
	}

	recs, err := rl.ReadRange(ctx, 1, 100)
	if err != nil {
		t.Fatalf("ReadRange: %v", err)
	}
	if len(recs) != 2 {
		t.Fatalf("ReadRange returned %d records, want 2", len(recs))
	}

	// Seal epoch 1 and verify deterministic ErrEpochSealed on Append and LinearizableWatermark.
	sealedIdx, err := rl.Seal(ctx)
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if sealedIdx < wm2.Index {
		t.Fatalf("sealedIdx=%d < wm2.Index=%d", sealedIdx, wm2.Index)
	}

	if _, err := rl.Append(ctx, replication.CommandEnvelope{
		IdempotencyKey: "k3",
		Payload:        []byte("after-seal"),
	}); !errors.Is(err, virtuallog.ErrEpochSealed) {
		t.Fatalf("Append after Seal = %v, want ErrEpochSealed", err)
	}

	if _, err := rl.LinearizableWatermark(ctx); !errors.Is(err, virtuallog.ErrEpochSealed) {
		t.Fatalf("LinearizableWatermark after Seal = %v, want ErrEpochSealed", err)
	}
}

func TestRemoteSafekeeperLoglet_DoesNotRetryDeterministicProtocolErrors(t *testing.T) {
	var hits1, hits2 int
	srv1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/safekeeper/p1/1/status" {
			writeJSON(w, http.StatusOK, SafekeeperStatus{NodeID: 1, PartitionID: "p1", Epoch: 1})
			return
		}
		hits1++
		writeAPIError(w, http.StatusPreconditionFailed, errCodeFenced, "fenced by epoch 2")
	}))
	defer srv1.Close()

	srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/safekeeper/p1/1/status" {
			writeJSON(w, http.StatusOK, SafekeeperStatus{NodeID: 2, PartitionID: "p1", Epoch: 1})
			return
		}
		hits2++
		writeJSON(w, http.StatusOK, safekeeperWatermarkResponse{})
	}))
	defer srv2.Close()

	rl, err := NewRemoteSafekeeperLoglet(context.Background(), RemoteSafekeeperConfig{
		PartitionID: "p1",
		Epoch:       1,
		Addrs:       []string{srv1.URL, srv2.URL},
	})
	if err != nil {
		t.Fatalf("NewRemoteSafekeeperLoglet: %v", err)
	}
	defer func() { _ = rl.Close() }()

	_, err = rl.LinearizableWatermark(context.Background())
	if !errors.Is(err, virtuallog.ErrFenced) {
		t.Fatalf("LinearizableWatermark = %v, want ErrFenced", err)
	}
	if hits1 != 1 || hits2 != 0 {
		t.Fatalf("deterministic 412 should not fail over: hits1=%d hits2=%d", hits1, hits2)
	}
}

func TestNode_InProcess_KVAndAdminAPI(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	s3Srv := newTestS3HTTPServer()
	defer s3Srv.Close()

	n, err := NewNode(ctx, NodeConfig{
		Mode:        ModeCloudCold,
		OwnerID:     "unit-cold-1",
		PartitionID: "p-kv",
		Epoch:       1,
		Role:        virtuallog.RolePrimary,
		DataDir:     filepath.Join(t.TempDir(), "node"),
		HTTPAddr:    "127.0.0.1:0",
		S3: S3Config{
			Endpoint: s3Srv.URL(),
			Prefix:   "cluster/p-kv",
		},
	})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	defer func() { _ = n.Close(context.Background()) }()

	// Missing key returns 404.
	resp, err := http.Get(n.HTTPURL() + "/kv/missing")
	if err != nil {
		t.Fatalf("GET missing: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("GET missing status = %d, want 404", resp.StatusCode)
	}

	// PUT empty value distinguishes present empty key from 404.
	putReq, _ := http.NewRequest(http.MethodPut, n.HTTPURL()+"/kv/empty", bytes.NewReader(nil))
	putReq.Header.Set("Idempotency-Key", "idem-empty-1")
	putResp, err := http.DefaultClient.Do(putReq)
	if err != nil {
		t.Fatalf("PUT empty: %v", err)
	}
	_ = putResp.Body.Close()
	if putResp.StatusCode != http.StatusOK {
		t.Fatalf("PUT empty status = %d, want 200", putResp.StatusCode)
	}

	getEmpty, err := http.Get(n.HTTPURL() + "/kv/empty?consistency=linearizable")
	if err != nil {
		t.Fatalf("GET empty: %v", err)
	}
	emptyBody, _ := io.ReadAll(getEmpty.Body)
	_ = getEmpty.Body.Close()
	if getEmpty.StatusCode != http.StatusOK || len(emptyBody) != 0 {
		t.Fatalf("GET empty = status %d len=%d, want 200 len=0", getEmpty.StatusCode, len(emptyBody))
	}

	// Idempotent duplicate PUT returns Duplicate=true.
	putDupReq, _ := http.NewRequest(http.MethodPut, n.HTTPURL()+"/kv/empty", bytes.NewReader(nil))
	putDupReq.Header.Set("Idempotency-Key", "idem-empty-1")
	putDupResp, err := http.DefaultClient.Do(putDupReq)
	if err != nil {
		t.Fatalf("PUT duplicate: %v", err)
	}
	var dupOut KVWriteResponse
	_ = json.NewDecoder(putDupResp.Body).Decode(&dupOut)
	_ = putDupResp.Body.Close()
	if putDupResp.StatusCode != http.StatusOK || !dupOut.Duplicate {
		t.Fatalf("duplicate PUT = status %d duplicate=%v, want 200 true", putDupResp.StatusCode, dupOut.Duplicate)
	}

	// DELETE key then GET returns 404.
	delReq, _ := http.NewRequest(http.MethodDelete, n.HTTPURL()+"/kv/empty", nil)
	delResp, err := http.DefaultClient.Do(delReq)
	if err != nil {
		t.Fatalf("DELETE empty: %v", err)
	}
	_ = delResp.Body.Close()
	if delResp.StatusCode != http.StatusOK {
		t.Fatalf("DELETE empty status = %d, want 200", delResp.StatusCode)
	}

	getDeleted, err := http.Get(n.HTTPURL() + "/kv/empty")
	if err != nil {
		t.Fatalf("GET deleted: %v", err)
	}
	_ = getDeleted.Body.Close()
	if getDeleted.StatusCode != http.StatusNotFound {
		t.Fatalf("GET deleted status = %d, want 404", getDeleted.StatusCode)
	}

	// Open a follower in ModeCloudCold and verify PUT fails with 409 Conflict (ErrReadOnlyReplica).
	follower, err := NewNode(ctx, NodeConfig{
		Mode:        ModeCloudCold,
		OwnerID:     "unit-cold-follower",
		PartitionID: "p-kv",
		Epoch:       1,
		Role:        virtuallog.RoleFollower,
		DataDir:     filepath.Join(t.TempDir(), "follower"),
		HTTPAddr:    "127.0.0.1:0",
		S3: S3Config{
			Endpoint: s3Srv.URL(),
			Prefix:   "cluster/p-kv",
		},
	})
	if err != nil {
		t.Fatalf("NewNode follower: %v", err)
	}
	defer func() { _ = follower.Close(context.Background()) }()

	roReq, _ := http.NewRequest(http.MethodPut, follower.HTTPURL()+"/kv/ro", bytes.NewReader([]byte("nope")))
	roResp, err := http.DefaultClient.Do(roReq)
	if err != nil {
		t.Fatalf("PUT follower: %v", err)
	}
	_ = roResp.Body.Close()
	if roResp.StatusCode != http.StatusConflict {
		t.Fatalf("PUT follower status = %d, want 409", roResp.StatusCode)
	}
}

func startInProcessSafekeeperPool(t *testing.T, maxReadRespBytes int) []string {
	t.Helper()
	_, urls := startInProcessSafekeeperServers(t, maxReadRespBytes)
	return urls
}

// Bind each server directly on port zero. Closing a probe listener before
// startup lets another Raft or HTTP listener claim the same port. These
// servers have fresh WAL directories and no control plane, so the first
// group opens only after we return the URLs to the caller.
func startInProcessSafekeeperServers(t *testing.T, maxReadRespBytes int) ([]*SafekeeperServer, []string) {
	t.Helper()
	servers := make([]*SafekeeperServer, 3)
	urls := make([]string, 3)
	for i := 0; i < 3; i++ {
		srv, err := NewSafekeeperServer(SafekeeperServerConfig{
			NodeID:               uint64(i + 1),
			HTTPAddr:             "127.0.0.1:0",
			RaftAddr:             "127.0.0.1:0",
			DataDir:              filepath.Join(t.TempDir(), fmt.Sprintf("sk%d", i+1)),
			NodeIDs:              []uint64{1, 2, 3},
			DisableWALSync:       true,
			MaxReadResponseBytes: maxReadRespBytes,
		})
		if err != nil {
			t.Fatalf("NewSafekeeperServer %d: %v", i+1, err)
		}
		servers[i] = srv
		urls[i] = srv.HTTPURL()
		t.Cleanup(func() {
			_ = srv.Close(context.Background())
		})
	}
	for _, srv := range servers {
		// Match the static server configuration, including both default
		// TCP routes and the metadata used to seed scoped group routes.
		srv.metaMu.Lock()
		for _, peer := range servers {
			id, addr := peer.cfg.NodeID, peer.RaftAddr()
			srv.cfg.Peers[id] = addr
			if peer != srv {
				srv.transport.AddPeer(id, addr)
			}
		}
		srv.metaMu.Unlock()
	}
	return servers, urls
}

// Regression test for Codex P1 #4940237499:
// Checkpoint in Epoch 1 -> write extra uncheckpointed Epoch 1 key -> promote
// to Epoch 2 -> write Epoch 2 key -> restart in Epoch 2 BEFORE cutting an
// Epoch 2 checkpoint -> verify BOTH the uncheckpointed Epoch 1 key and Epoch 2
// key are recovered across both ModeCloudHot and ModeCloudCold.
func TestNode_RestartAfterPromotion_RecoversUncheckpointedPredecessorEpoch(t *testing.T) {
	t.Run("cloud-hot", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
		defer cancel()

		skURLs := startInProcessSafekeeperPool(t, 0)
		s3Srv := newTestS3HTTPServer()
		defer s3Srv.Close()

		mkCfg := func(owner string, epoch uint64, role virtuallog.Role, dir string) NodeConfig {
			return NodeConfig{
				Mode:            ModeCloudHot,
				OwnerID:         owner,
				PartitionID:     "p-rec-hot",
				Epoch:           epoch,
				Role:            role,
				DataDir:         dir,
				HTTPAddr:        "127.0.0.1:0",
				SafekeeperAddrs: skURLs,
				S3: S3Config{
					Endpoint: s3Srv.URL(),
					Prefix:   "cluster/p-rec-hot",
				},
			}
		}

		dir1 := filepath.Join(t.TempDir(), "n1")
		n1, err := NewNode(ctx, mkCfg("hot-1", 1, virtuallog.RolePrimary, dir1))
		if err != nil {
			t.Fatalf("NewNode n1: %v", err)
		}
		kvPutHTTP(t, n1.HTTPURL(), "k-e1-snap", "v-e1-snap")
		if _, _, _, err := n1.Checkpoint(ctx); err != nil {
			t.Fatalf("n1 Checkpoint: %v", err)
		}
		// Extra Epoch 1 write committed AFTER Epoch 1 checkpoint (uncheckpointed).
		kvPutHTTP(t, n1.HTTPURL(), "k-e1-tail", "v-e1-tail")

		dir2 := filepath.Join(t.TempDir(), "n2")
		n2, err := NewNode(ctx, mkCfg("hot-2", 1, virtuallog.RoleFollower, dir2))
		if err != nil {
			t.Fatalf("NewNode n2: %v", err)
		}
		if _, err := n2.Promote(ctx, 2); err != nil {
			t.Fatalf("n2 Promote(2): %v", err)
		}
		// Write an Epoch 2 key WITHOUT cutting an Epoch 2 checkpoint.
		kvPutHTTP(t, n2.HTTPURL(), "k-e2-only", "v-e2-only")

		_ = n1.Close(ctx)
		_ = n2.Close(ctx)

		// Restart on the SAME non-empty data_dir (exercises both Fix 1 & Fix 4).
		n3, err := NewNode(ctx, mkCfg("hot-2", 2, virtuallog.RolePrimary, dir2))
		if err != nil {
			t.Fatalf("NewNode n3 restart in epoch 2: %v", err)
		}
		defer func() { _ = n3.Close(context.Background()) }()

		for k, want := range map[string]string{
			"k-e1-snap": "v-e1-snap",
			"k-e1-tail": "v-e1-tail",
			"k-e2-only": "v-e2-only",
		} {
			got, status := kvGetHTTP(t, n3.HTTPURL(), k, "consistency=linearizable")
			if status != http.StatusOK || got != want {
				t.Fatalf("cloud-hot recovered GET %s: status=%d got=%q, want 200 %q", k, status, got, want)
			}
		}

		// Verify recovered Epoch 2 primary can accept new writes and checkpoint.
		kvPutHTTP(t, n3.HTTPURL(), "k-e2-after", "v-e2-after")
		if _, _, _, err := n3.Checkpoint(ctx); err != nil {
			t.Fatalf("n3 Checkpoint after recovery: %v", err)
		}
	})

	t.Run("cloud-cold", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
		defer cancel()

		s3Srv := newTestS3HTTPServer()
		defer s3Srv.Close()

		mkCfg := func(owner string, epoch uint64, role virtuallog.Role, dir string) NodeConfig {
			return NodeConfig{
				Mode:        ModeCloudCold,
				OwnerID:     owner,
				PartitionID: "p-rec-cold",
				Epoch:       epoch,
				Role:        role,
				DataDir:     dir,
				HTTPAddr:    "127.0.0.1:0",
				S3: S3Config{
					Endpoint: s3Srv.URL(),
					Prefix:   "cluster/p-rec-cold",
				},
			}
		}

		dir1 := filepath.Join(t.TempDir(), "c1")
		c1, err := NewNode(ctx, mkCfg("cold-1", 1, virtuallog.RolePrimary, dir1))
		if err != nil {
			t.Fatalf("NewNode c1: %v", err)
		}
		kvPutHTTP(t, c1.HTTPURL(), "cold-e1-snap", "v-e1-snap")
		if _, _, _, err := c1.Checkpoint(ctx); err != nil {
			t.Fatalf("c1 Checkpoint: %v", err)
		}
		// Uncheckpointed Epoch 1 write.
		kvPutHTTP(t, c1.HTTPURL(), "cold-e1-tail", "v-e1-tail")

		dir2 := filepath.Join(t.TempDir(), "c2")
		c2, err := NewNode(ctx, mkCfg("cold-2", 1, virtuallog.RoleFollower, dir2))
		if err != nil {
			t.Fatalf("NewNode c2: %v", err)
		}
		if _, err := c2.Promote(ctx, 2); err != nil {
			t.Fatalf("c2 Promote(2): %v", err)
		}
		kvPutHTTP(t, c2.HTTPURL(), "cold-e2-only", "v-e2-only")

		_ = c1.Close(ctx)
		_ = c2.Close(ctx)

		// Restart in Epoch 2 on a fresh empty data_dir before any Epoch 2 checkpoint.
		c3, err := NewNode(ctx, mkCfg("cold-2", 2, virtuallog.RolePrimary, filepath.Join(t.TempDir(), "c3")))
		if err != nil {
			t.Fatalf("NewNode c3 restart in epoch 2: %v", err)
		}
		defer func() { _ = c3.Close(context.Background()) }()

		for k, want := range map[string]string{
			"cold-e1-snap": "v-e1-snap",
			"cold-e1-tail": "v-e1-tail",
			"cold-e2-only": "v-e2-only",
		} {
			got, status := kvGetHTTP(t, c3.HTTPURL(), k, "consistency=linearizable")
			if status != http.StatusOK || got != want {
				t.Fatalf("cloud-cold recovered GET %s: status=%d got=%q, want 200 %q", k, status, got, want)
			}
		}

		kvPutHTTP(t, c3.HTTPURL(), "cold-e2-after", "v-e2-after")
		if _, _, _, err := c3.Checkpoint(ctx); err != nil {
			t.Fatalf("c3 Checkpoint after recovery: %v", err)
		}
	})
}

// Regression test for Codex P1 #4940237504 (server-side & client-side WAL read
// pagination without duplicating Payload + RawEnvelope) and Codex P2 #4940251285
// (aligning 8 MiB KV PUT limit with binary kvCommand + Safekeeper 24 MiB limit
// + 16 MiB TCPTransport frame limit).
func TestRemoteSafekeeper_ReadPaginationAndLargePayloadLimits(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	// Cap server /read response to 512 KiB so multiple 256 KiB records MUST paginate.
	skURLs := startInProcessSafekeeperPool(t, 512<<10)
	s3Srv := newTestS3HTTPServer()
	defer s3Srv.Close()

	primary, err := NewNode(ctx, NodeConfig{
		Mode:            ModeCloudHot,
		OwnerID:         "big-primary",
		PartitionID:     "p-big",
		Epoch:           1,
		Role:            virtuallog.RolePrimary,
		DataDir:         filepath.Join(t.TempDir(), "primary"),
		HTTPAddr:        "127.0.0.1:0",
		SafekeeperAddrs: skURLs,
		S3: S3Config{
			Endpoint: s3Srv.URL(),
			Prefix:   "cluster/p-big",
		},
	})
	if err != nil {
		t.Fatalf("NewNode primary: %v", err)
	}
	defer func() { _ = primary.Close(context.Background()) }()

	// 1. Write 6 × 256 KiB values (exceeding the 512 KiB /read page cap).
	const numChunkKeys = 6
	chunkVals := make([][]byte, numChunkKeys)
	for i := 0; i < numChunkKeys; i++ {
		chunkVals[i] = bytes.Repeat([]byte{byte('a' + i)}, 256<<10)
		req, err := http.NewRequest(http.MethodPut, fmt.Sprintf("%s/kv/chunk-%d", primary.HTTPURL(), i), bytes.NewReader(chunkVals[i]))
		if err != nil {
			t.Fatalf("new PUT chunk-%d: %v", i, err)
		}
		resp, err := (&http.Client{Timeout: 20 * time.Second}).Do(req)
		if err != nil {
			t.Fatalf("PUT chunk-%d: %v", i, err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("PUT chunk-%d status=%d body=%s", i, resp.StatusCode, string(body))
		}
	}

	// 2. Write an exact 8 MiB value (the max accepted KV PUT body) and verify it
	// round-trips cleanly through Node -> RemoteSafekeeperLoglet -> SafekeeperServer
	// -> TCPTransport without HTTP 413 or frame-size failure!
	bigVal := bytes.Repeat([]byte("Z"), defaultMaxBodyBytes)
	bigReq, err := http.NewRequest(http.MethodPut, primary.HTTPURL()+"/kv/big-8m", bytes.NewReader(bigVal))
	if err != nil {
		t.Fatalf("new PUT big-8m: %v", err)
	}
	bigResp, err := (&http.Client{Timeout: 60 * time.Second}).Do(bigReq)
	if err != nil {
		t.Fatalf("PUT big-8m: %v", err)
	}
	bigBody, _ := io.ReadAll(bigResp.Body)
	_ = bigResp.Body.Close()
	if bigResp.StatusCode != http.StatusOK {
		t.Fatalf("PUT 8 MiB value failed: status=%d body=%s", bigResp.StatusCode, string(bigBody))
	}

	// Verify 8 MiB + 1 byte is rejected cleanly with 413 Request Entity Too Large.
	overVal := make([]byte, defaultMaxBodyBytes+1)
	overReq, _ := http.NewRequest(http.MethodPut, primary.HTTPURL()+"/kv/too-big", bytes.NewReader(overVal))
	overResp, err := (&http.Client{Timeout: 15 * time.Second}).Do(overReq)
	if err != nil {
		t.Fatalf("PUT too-big: %v", err)
	}
	_ = overResp.Body.Close()
	if overResp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("PUT >8 MiB status = %d, want 413", overResp.StatusCode)
	}

	// 3. Verify RemoteSafekeeperLoglet.ReadRange paginates across multiple pages
	// (respecting server's 512 KiB cap while still returning the single 8 MiB record).
	rl, err := NewRemoteSafekeeperLoglet(ctx, RemoteSafekeeperConfig{
		PartitionID: "p-big",
		Epoch:       1,
		Addrs:       skURLs,
	})
	if err != nil {
		t.Fatalf("NewRemoteSafekeeperLoglet: %v", err)
	}
	defer func() { _ = rl.Close() }()

	var (
		fromIdx  uint64 = 1
		pages    int
		totalRec int
	)
	for {
		recs, err := rl.ReadRange(ctx, fromIdx, 100)
		if err != nil {
			t.Fatalf("paginated ReadRange(from=%d): %v", fromIdx, err)
		}
		if len(recs) == 0 {
			break
		}
		pages++
		totalRec += len(recs)
		fromIdx = recs[len(recs)-1].Watermark.Index + 1
	}
	if totalRec != numChunkKeys+1 {
		t.Fatalf("paginated ReadRange returned %d records, want %d", totalRec, numChunkKeys+1)
	}
	if pages < 4 {
		t.Fatalf("expected multi-page server pagination (>=4 pages), got %d pages", pages)
	}

	// 4. Verify a fresh follower PartitionHost replays ALL paginated records
	// including the 8 MiB value with exact byte-for-byte fidelity!
	follower, err := NewNode(ctx, NodeConfig{
		Mode:            ModeCloudHot,
		OwnerID:         "big-follower",
		PartitionID:     "p-big",
		Epoch:           1,
		Role:            virtuallog.RoleFollower,
		DataDir:         filepath.Join(t.TempDir(), "follower"),
		HTTPAddr:        "127.0.0.1:0",
		SafekeeperAddrs: skURLs,
		S3: S3Config{
			Endpoint: s3Srv.URL(),
			Prefix:   "cluster/p-big",
		},
	})
	if err != nil {
		t.Fatalf("NewNode follower replay: %v", err)
	}
	defer func() { _ = follower.Close(context.Background()) }()

	for i := 0; i < numChunkKeys; i++ {
		got, status := kvGetHTTP(t, follower.HTTPURL(), fmt.Sprintf("chunk-%d", i), "consistency=linearizable")
		if status != http.StatusOK || !bytes.Equal([]byte(got), chunkVals[i]) {
			t.Fatalf("follower chunk-%d mismatch: status=%d len=%d want=%d", i, status, len(got), len(chunkVals[i]))
		}
	}
	gotBig, bigStatus := kvGetHTTP(t, follower.HTTPURL(), "big-8m", "consistency=linearizable")
	if bigStatus != http.StatusOK || !bytes.Equal([]byte(gotBig), bigVal) {
		t.Fatalf("follower big-8m mismatch: status=%d len=%d want=%d", bigStatus, len(gotBig), len(bigVal))
	}

	// 5. Verify client-side limit halving when client MaxResponseBytes is tighter
	// than the server's page size.
	skURLsLargePage := startInProcessSafekeeperPool(t, 16<<20)
	rlWriter, err := NewRemoteSafekeeperLoglet(ctx, RemoteSafekeeperConfig{
		PartitionID: "p-halve",
		Epoch:       1,
		Addrs:       skURLsLargePage,
	})
	if err != nil {
		t.Fatalf("NewRemoteSafekeeperLoglet writer: %v", err)
	}
	defer func() { _ = rlWriter.Close() }()
	for i := 0; i < 6; i++ {
		if _, err := rlWriter.Append(ctx, replication.CommandEnvelope{
			IdempotencyKey: fmt.Sprintf("h-%d", i),
			Payload:        bytes.Repeat([]byte("H"), 150<<10),
		}); err != nil {
			t.Fatalf("Append h-%d: %v", i, err)
		}
	}

	rlTight, err := NewRemoteSafekeeperLoglet(ctx, RemoteSafekeeperConfig{
		PartitionID:      "p-halve",
		Epoch:            1,
		Addrs:            skURLsLargePage,
		MaxResponseBytes: 350 << 10, // Fits 1 record (~200 KiB base64) but not all 6 (~1.2 MiB)
	})
	if err != nil {
		t.Fatalf("NewRemoteSafekeeperLoglet tight: %v", err)
	}
	defer func() { _ = rlTight.Close() }()

	recs, err := rlTight.ReadRange(ctx, 1, 64)
	if err != nil {
		t.Fatalf("tight client ReadRange limit-halving failed: %v", err)
	}
	if len(recs) == 0 || len(recs) >= 6 {
		t.Fatalf("expected halved page (1..5 records), got %d", len(recs))
	}
}

// Regression test for Codex P2 #4940355724:
// Starting a second Node with the same dataDir while the first Node is still
// running MUST fail closed with ErrDataDirLocked BEFORE prepareCloudDBDir can
// delete the live node's db/ directory.
func TestNode_DataDirLockPreventsConcurrentDeletion(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	s3Srv := newTestS3HTTPServer()
	defer s3Srv.Close()

	sharedDir := filepath.Join(t.TempDir(), "shared-node")
	cfg := NodeConfig{
		Mode:        ModeCloudCold,
		OwnerID:     "lock-owner-1",
		PartitionID: "p-lock",
		Epoch:       1,
		Role:        virtuallog.RolePrimary,
		DataDir:     sharedDir,
		HTTPAddr:    "127.0.0.1:0",
		S3: S3Config{
			Endpoint: s3Srv.URL(),
			Prefix:   "cluster/p-lock",
		},
	}

	n1, err := NewNode(ctx, cfg)
	if err != nil {
		t.Fatalf("NewNode n1: %v", err)
	}
	kvPutHTTP(t, n1.HTTPURL(), "k1", "v1")
	if _, _, _, err := n1.Checkpoint(ctx); err != nil {
		t.Fatalf("n1 Checkpoint: %v", err)
	}

	// Attempt to start a second Node on the exact same DataDir while n1 is live.
	n2, err := NewNode(ctx, cfg)
	if !errors.Is(err, ErrDataDirLocked) {
		if n2 != nil {
			_ = n2.Close(ctx)
		}
		_ = n1.Close(ctx)
		t.Fatalf("concurrent NewNode on same DataDir = %v, want ErrDataDirLocked", err)
	}

	// Verify n1's db/ directory was NOT deleted and n1 continues serving reads & writes.
	empty, err := isDirMissingOrEmpty(filepath.Join(sharedDir, "db"))
	if err != nil || empty {
		_ = n1.Close(ctx)
		t.Fatalf("live node db/ directory corrupted or deleted: empty=%v err=%v", empty, err)
	}
	if got, status := kvGetHTTP(t, n1.HTTPURL(), "k1", "consistency=linearizable"); status != http.StatusOK || got != "v1" {
		_ = n1.Close(ctx)
		t.Fatalf("live node GET k1 after rejected second open: status=%d got=%q, want 200 v1", status, got)
	}
	kvPutHTTP(t, n1.HTTPURL(), "k2", "v2")

	// Closing n1 releases the lock so a clean restart on the same DataDir succeeds.
	if err := n1.Close(ctx); err != nil {
		t.Fatalf("Close n1: %v", err)
	}

	n3, err := NewNode(ctx, cfg)
	if err != nil {
		t.Fatalf("NewNode n3 after n1 Close: %v", err)
	}
	defer func() { _ = n3.Close(context.Background()) }()

	for k, want := range map[string]string{"k1": "v1", "k2": "v2"} {
		got, status := kvGetHTTP(t, n3.HTTPURL(), k, "consistency=linearizable")
		if status != http.StatusOK || got != want {
			t.Fatalf("restarted node GET %s: status=%d got=%q, want 200 %q", k, status, got, want)
		}
	}
}

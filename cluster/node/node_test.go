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

	"github.com/tree-db/treedb-cluster/virtuallog"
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
	raftAddrs := []string{
		reserveLoopbackAddr(t),
		reserveLoopbackAddr(t),
		reserveLoopbackAddr(t),
	}
	peers := map[uint64]string{
		1: raftAddrs[0],
		2: raftAddrs[1],
		3: raftAddrs[2],
	}

	servers := make([]*SafekeeperServer, 3)
	urls := make([]string, 3)
	for i := 0; i < 3; i++ {
		srv, err := NewSafekeeperServer(SafekeeperServerConfig{
			NodeID:         uint64(i + 1),
			HTTPAddr:       "127.0.0.1:0",
			RaftAddr:       raftAddrs[i],
			DataDir:        filepath.Join(t.TempDir(), fmt.Sprintf("sk%d", i+1)),
			Peers:          peers,
			DisableWALSync: true,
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

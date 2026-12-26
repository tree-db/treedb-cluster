package node

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

func startInProcessControlPlane(t *testing.T, heartbeatCounter *atomic.Int64) (*httptest.Server, *controlplane.Controller) {
	t.Helper()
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
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if heartbeatCounter != nil && r.Method == http.MethodPost && r.URL.Path == "/v1/nodes/heartbeat" {
			heartbeatCounter.Add(1)
		}
		cpSrv.ServeHTTP(w, r)
	}))
	t.Cleanup(ts.Close)
	return ts, ctrl
}

func TestNode_LocalityAndClockSourceValidation(t *testing.T) {
	t.Run("invalid_locality_fails_closed", func(t *testing.T) {
		badLocalities := []string{
			"bad-format",
			"region=",
			"=us-east",
			"region=us east",
			"region=us-east,region=us-west",
			"region=us-east,REGION=us-west",
			" ",
		}
		for _, loc := range badLocalities {
			cfg := NodeConfig{
				Mode:        ModeSelfHosted,
				NodeID:      1,
				PartitionID: "p0",
				DataDir:     t.TempDir(),
				Locality:    loc,
			}
			_, err := cfg.withDefaultsAndValidate()
			if !errors.Is(err, virtuallog.ErrInvalidConfig) {
				t.Fatalf("locality=%q: expected ErrInvalidConfig, got %v", loc, err)
			}
			n, nerr := NewNode(context.Background(), cfg)
			if n != nil {
				_ = n.Close(context.Background())
			}
			if !errors.Is(nerr, virtuallog.ErrInvalidConfig) {
				t.Fatalf("NewNode(locality=%q): expected ErrInvalidConfig, got %v", loc, nerr)
			}
		}
	})

	t.Run("invalid_clock_source_fails_closed", func(t *testing.T) {
		for _, src := range []string{"gps", "atomic", "invalid"} {
			cfg := NodeConfig{
				Mode:        ModeSelfHosted,
				NodeID:      1,
				PartitionID: "p0",
				DataDir:     t.TempDir(),
				ClockSource: src,
			}
			_, err := cfg.withDefaultsAndValidate()
			if !errors.Is(err, virtuallog.ErrInvalidConfig) {
				t.Fatalf("clock_source=%q: expected ErrInvalidConfig, got %v", src, err)
			}
		}
	})

	t.Run("negative_clock_max_offset_fails_closed", func(t *testing.T) {
		cfg := NodeConfig{
			Mode:           ModeSelfHosted,
			NodeID:         1,
			PartitionID:    "p0",
			DataDir:        t.TempDir(),
			ClockMaxOffset: -10 * time.Millisecond,
		}
		_, err := cfg.withDefaultsAndValidate()
		if !errors.Is(err, virtuallog.ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig for negative clock_max_offset, got %v", err)
		}
	})

	t.Run("locality_zone_derives_az_before_az1_fallback", func(t *testing.T) {
		cfg := NodeConfig{
			ControlPlaneURL:    "http://127.0.0.1:9000",
			ControlPlaneNodeID: "node-1",
			DataDir:            t.TempDir(),
			Locality:           "region=us-east,zone=us-east-1a",
		}
		norm, err := cfg.withDefaultsAndValidate()
		if err != nil {
			t.Fatalf("withDefaultsAndValidate: %v", err)
		}
		if norm.AZ != "us-east-1a" {
			t.Fatalf("expected AZ derived from locality zone to be %q, got %q", "us-east-1a", norm.AZ)
		}
		if norm.Locality != "region=us-east,zone=us-east-1a" {
			t.Fatalf("unexpected normalized locality: %q", norm.Locality)
		}
		if norm.ClockSource != string(hlc.ClockSourceNTP) {
			t.Fatalf("expected default clock_source %q, got %q", hlc.ClockSourceNTP, norm.ClockSource)
		}
		if norm.ClockMaxOffset != hlc.DefaultMaxOffset {
			t.Fatalf("expected default clock_max_offset %s, got %s", hlc.DefaultMaxOffset, norm.ClockMaxOffset)
		}
	})

	t.Run("explicit_az_preserved_and_region_only_falls_back_to_az1", func(t *testing.T) {
		// Explicit AZ preserved alongside locality.
		cfgExplicit := NodeConfig{
			ControlPlaneURL:    "http://127.0.0.1:9000",
			ControlPlaneNodeID: "node-1",
			AZ:                 "custom-az",
			DataDir:            t.TempDir(),
			Locality:           "region=us-east,zone=us-east-1a",
		}
		normExplicit, err := cfgExplicit.withDefaultsAndValidate()
		if err != nil {
			t.Fatalf("explicit AZ validate: %v", err)
		}
		if normExplicit.AZ != "custom-az" {
			t.Fatalf("expected explicit AZ %q preserved, got %q", "custom-az", normExplicit.AZ)
		}

		// Region-only locality with ControlPlaneURL falls back to az-1.
		cfgRegionOnly := NodeConfig{
			ControlPlaneURL:    "http://127.0.0.1:9000",
			ControlPlaneNodeID: "node-2",
			DataDir:            t.TempDir(),
			Locality:           "region=us-east",
		}
		normRegionOnly, err := cfgRegionOnly.withDefaultsAndValidate()
		if err != nil {
			t.Fatalf("region-only validate: %v", err)
		}
		if normRegionOnly.AZ != "az-1" {
			t.Fatalf("expected fallback AZ %q when locality has no zone, got %q", "az-1", normRegionOnly.AZ)
		}

		// Empty locality with explicit AZ preserves legacy AZ-only behavior.
		cfgAZOnly := NodeConfig{
			ControlPlaneURL:    "http://127.0.0.1:9000",
			ControlPlaneNodeID: "node-3",
			AZ:                 "az-2",
			DataDir:            t.TempDir(),
		}
		normAZOnly, err := cfgAZOnly.withDefaultsAndValidate()
		if err != nil {
			t.Fatalf("az-only validate: %v", err)
		}
		if normAZOnly.AZ != "az-2" || normAZOnly.Locality != "" {
			t.Fatalf("expected az-only preserved, got az=%q locality=%q", normAZOnly.AZ, normAZOnly.Locality)
		}
	})

	t.Run("auto_clock_source_falls_back_gracefully_and_clockbound_fails_closed_without_shm", func(t *testing.T) {
		ctx := context.Background()
		n, err := NewNode(ctx, NodeConfig{
			Mode:               ModeSelfHosted,
			NodeID:             1,
			PartitionID:        "p-auto",
			DataDir:            t.TempDir(),
			DisableP2PSnapshot: true,
			DisableWALSync:     true,
			ClockSource:        "auto",
			ClockMaxOffset:     150 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewNode(clock_source=auto): %v", err)
		}
		defer func() { _ = n.Close(context.Background()) }()

		if n.Clock() == nil {
			t.Fatal("expected non-nil Node.Clock()")
		}
		if n.Clock().MaxOffset() != 150*time.Millisecond {
			t.Fatalf("expected clock max offset 150ms, got %s", n.Clock().MaxOffset())
		}
		if n.OffsetMonitor() == nil {
			t.Fatal("expected non-nil Node.OffsetMonitor()")
		}
		switch n.ClockSourceName() {
		case "ntp", "ptp", "clockbound":
		default:
			t.Fatalf("unexpected resolved ClockSourceName %q", n.ClockSourceName())
		}

		if _, statErr := os.Stat(hlc.DefaultClockBoundShmPath); statErr != nil {
			cbNode, cbErr := NewNode(ctx, NodeConfig{
				Mode:               ModeSelfHosted,
				NodeID:             1,
				PartitionID:        "p-cb",
				DataDir:            t.TempDir(),
				DisableP2PSnapshot: true,
				DisableWALSync:     true,
				ClockSource:        "clockbound",
			})
			if cbNode != nil {
				_ = cbNode.Close(context.Background())
			}
			if cbErr == nil {
				t.Fatalf("expected clockbound to fail closed when %s is absent", hlc.DefaultClockBoundShmPath)
			}
		}
	})
}

func TestNode_LocalityRegisteredWithControlPlane(t *testing.T) {
	cpSrv, ctrl := startInProcessControlPlane(t, nil)

	ctx := context.Background()
	n, err := NewNode(ctx, NodeConfig{
		ControlPlaneURL:    cpSrv.URL,
		ControlPlaneNodeID: "node-east-1",
		Locality:           "region=us-east,zone=us-east-1a",
		ClockSource:        "ntp",
		ClockMaxOffset:     200 * time.Millisecond,
		HeartbeatInterval:  50 * time.Millisecond,
		DataDir:            t.TempDir(),
	})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	defer func() { _ = n.Close(context.Background()) }()

	if got := n.Locality().String(); got != "region=us-east,zone=us-east-1a" {
		t.Fatalf("Node.Locality() = %q, want %q", got, "region=us-east,zone=us-east-1a")
	}
	if n.ClockSourceName() != "ntp" {
		t.Fatalf("Node.ClockSourceName() = %q, want %q", n.ClockSourceName(), "ntp")
	}

	// Verify Control Plane received AZ derived from locality zone AND full Locality.
	var registered *controlplane.NodeInfo
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		nodes, lerr := ctrl.ListNodes(ctx)
		if lerr == nil {
			for _, nd := range nodes {
				if nd != nil && nd.NodeID == "node-east-1" {
					registered = nd
					break
				}
			}
		}
		if registered != nil {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if registered == nil {
		t.Fatal("node-east-1 was not registered with Control Plane")
	}
	if registered.AZ != "us-east-1a" {
		t.Fatalf("registered NodeInfo.AZ = %q, want %q (must not fall back to az-1)", registered.AZ, "us-east-1a")
	}
	if got := registered.Locality.String(); got != "region=us-east,zone=us-east-1a" {
		t.Fatalf("registered NodeInfo.Locality = %q, want %q", got, "region=us-east,zone=us-east-1a")
	}
	if registered.EffectiveRegion() != "us-east" || registered.EffectiveAZ() != "us-east-1a" {
		t.Fatalf("unexpected effective locality: region=%q az=%q", registered.EffectiveRegion(), registered.EffectiveAZ())
	}

	// Verify /healthz reports healthy status, clock_source, clock_fenced=false, and locality.
	resp, err := http.Get(n.HTTPURL() + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /healthz status = %d, want 200 (body=%s)", resp.StatusCode, string(body))
	}
	var hz map[string]any
	if err := json.Unmarshal(body, &hz); err != nil {
		t.Fatalf("decode /healthz: %v (%s)", err, string(body))
	}
	if hz["status"] != "ok" || hz["clock_source"] != "ntp" || hz["clock_fenced"] != false || hz["locality"] != "region=us-east,zone=us-east-1a" {
		t.Fatalf("unexpected /healthz body: %+v", hz)
	}

	// Verify /v1/health includes additive optional fields while keeping backward-compatible fields.
	v1Resp, err := http.Get(n.HTTPURL() + "/v1/health")
	if err != nil {
		t.Fatalf("GET /v1/health: %v", err)
	}
	v1Body, _ := io.ReadAll(v1Resp.Body)
	_ = v1Resp.Body.Close()
	if v1Resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/health status = %d, want 200 (body=%s)", v1Resp.StatusCode, string(v1Body))
	}
	var v1Health JepsenHealthResponse
	if err := json.Unmarshal(v1Body, &v1Health); err != nil {
		t.Fatalf("decode /v1/health: %v (%s)", err, string(v1Body))
	}
	if !v1Health.OK || v1Health.Status != "ok" || v1Health.ClockSource != "ntp" || v1Health.ClockFenced || v1Health.Locality != "region=us-east,zone=us-east-1a" {
		t.Fatalf("unexpected /v1/health payload: %+v", v1Health)
	}
}

func TestNode_OffsetMonitorSelfFencesHealthz(t *testing.T) {
	var hbCount atomic.Int64
	cpSrv, _ := startInProcessControlPlane(t, &hbCount)

	ctx := context.Background()
	n, err := NewNode(ctx, NodeConfig{
		ControlPlaneURL:    cpSrv.URL,
		ControlPlaneNodeID: "node-drift-1",
		Locality:           "region=us-west,zone=us-west-2a",
		ClockSource:        "ntp",
		ClockMaxOffset:     250 * time.Millisecond,
		HeartbeatInterval:  40 * time.Millisecond,
		DataDir:            t.TempDir(),
	})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	defer func() { _ = n.Close(context.Background()) }()

	// Wait for at least one healthy heartbeat so we know the loop is active.
	deadline := time.Now().Add(3 * time.Second)
	for hbCount.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if hbCount.Load() == 0 {
		t.Fatal("expected at least one healthy heartbeat before clock drift")
	}

	// Inject drifted peer samples and trigger CheckHealthy to self-fence.
	now := time.Now()
	n.OffsetMonitor().RecordPeerSample("peer-1", 500*time.Millisecond, 2*time.Millisecond, now)
	n.OffsetMonitor().RecordPeerSample("peer-2", 520*time.Millisecond, 2*time.Millisecond, now)
	if checkErr := n.OffsetMonitor().CheckHealthy(now); !errors.Is(checkErr, hlc.ErrSelfFenced) {
		t.Fatalf("expected ErrSelfFenced, got %v", checkErr)
	}
	if !n.OffsetMonitor().IsFenced() {
		t.Fatal("expected OffsetMonitor.IsFenced() == true")
	}

	// Both /healthz and /v1/health MUST return HTTP 503 Service Unavailable with
	// ok=false, status="clock_fenced", clock_fenced=true.
	resp, err := http.Get(n.HTTPURL() + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("fenced GET /healthz status = %d, want 503 (body=%s)", resp.StatusCode, string(body))
	}
	var hz map[string]any
	if err := json.Unmarshal(body, &hz); err != nil {
		t.Fatalf("decode fenced /healthz: %v (%s)", err, string(body))
	}
	if hz["ok"] != false || hz["status"] != "clock_fenced" || hz["clock_fenced"] != true || hz["clock_source"] != "ntp" || hz["locality"] != "region=us-west,zone=us-west-2a" {
		t.Fatalf("unexpected fenced /healthz payload: %+v", hz)
	}

	v1Resp, err := http.Get(n.HTTPURL() + "/v1/health")
	if err != nil {
		t.Fatalf("GET /v1/health: %v", err)
	}
	v1Body, _ := io.ReadAll(v1Resp.Body)
	_ = v1Resp.Body.Close()
	if v1Resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("fenced GET /v1/health status = %d, want 503 (body=%s)", v1Resp.StatusCode, string(v1Body))
	}
	var v1Health JepsenHealthResponse
	if err := json.Unmarshal(v1Body, &v1Health); err != nil {
		t.Fatalf("decode fenced /v1/health: %v (%s)", err, string(v1Body))
	}
	if v1Health.OK || v1Health.Status != "clock_fenced" || !v1Health.ClockFenced || v1Health.ClockSource != "ntp" || v1Health.Locality != "region=us-west,zone=us-west-2a" {
		t.Fatalf("unexpected fenced /v1/health payload: %+v", v1Health)
	}

	// Confirm heartbeat loop skips healthy heartbeats once fenced.
	time.Sleep(80 * time.Millisecond) // let any in-flight pre-fence tick finish
	before := hbCount.Load()
	time.Sleep(200 * time.Millisecond) // ~5 heartbeat intervals
	after := hbCount.Load()
	if after != before {
		t.Fatalf("expected fenced node to stop sending heartbeats, count increased from %d to %d", before, after)
	}

	// Also verify health endpoint itself transitions OffsetMonitor to fenced
	// via CheckHealthy(time.Now()) when fresh drifted samples are recorded.
	n2, err := NewNode(ctx, NodeConfig{
		Mode:               ModeSelfHosted,
		NodeID:             1,
		PartitionID:        "p-probe-fence",
		DataDir:            t.TempDir(),
		DisableP2PSnapshot: true,
		DisableWALSync:     true,
	})
	if err != nil {
		t.Fatalf("NewNode(n2): %v", err)
	}
	defer func() { _ = n2.Close(context.Background()) }()

	now2 := time.Now()
	n2.OffsetMonitor().RecordPeerSample("peer-a", -500*time.Millisecond, 2*time.Millisecond, now2)
	n2.OffsetMonitor().RecordPeerSample("peer-b", -510*time.Millisecond, 2*time.Millisecond, now2)
	if n2.OffsetMonitor().IsFenced() {
		t.Fatal("expected n2 not yet fenced before CheckHealthy")
	}
	resp2, err := http.Get(n2.HTTPURL() + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz on n2: %v", err)
	}
	_ = resp2.Body.Close()
	if resp2.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected /healthz to trigger CheckHealthy and return 503, got %d", resp2.StatusCode)
	}
	if !n2.OffsetMonitor().IsFenced() {
		t.Fatal("expected /healthz probe to latch OffsetMonitor.IsFenced() == true")
	}
}

func TestNode_ProductionPeerClockProbeLatchesFenceAndRejectsTraffic(t *testing.T) {
	// Spin up two mock peer /healthz servers reporting a +500ms skewed wall clock
	// (exceeding MaxOffset=250ms * 0.80 = 200ms). Do NOT call RecordPeerSample directly.
	makeSkewedPeer := func() *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/healthz" {
				http.NotFound(w, r)
				return
			}
			skewedNS := time.Now().UTC().Add(500 * time.Millisecond).UnixNano()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok":           true,
				"wall_time_ns": skewedNS,
			})
		}))
	}
	peer2 := makeSkewedPeer()
	defer peer2.Close()
	peer3 := makeSkewedPeer()
	defer peer3.Close()

	ctx := context.Background()
	n, err := NewNode(ctx, NodeConfig{
		Mode:               ModeSelfHosted,
		NodeID:             1,
		PartitionID:        "p-prod-skew",
		DataDir:            t.TempDir(),
		DisableP2PSnapshot: true,
		DisableWALSync:     true,
		ClockSource:        "ntp",
		ClockMaxOffset:     250 * time.Millisecond,
		HeartbeatInterval:  50 * time.Millisecond,
		PeerHTTPAddrs: map[uint64]string{
			2: peer2.URL,
			3: peer3.URL,
		},
	})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	defer func() { _ = n.Close(context.Background()) }()

	// Wait for the background production peer clock monitor to latch the fence.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if n.OffsetMonitor().IsFenced() {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !n.OffsetMonitor().IsFenced() {
		t.Fatal("expected production peer clock monitor to automatically latch fence from skewed peers")
	}

	// Verify /healthz returns 503 with wall_time_ns present.
	hzResp, err := http.Get(n.HTTPURL() + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz: %v", err)
	}
	hzBody, _ := io.ReadAll(hzResp.Body)
	_ = hzResp.Body.Close()
	if hzResp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("GET /healthz status = %d, want 503 (%s)", hzResp.StatusCode, string(hzBody))
	}
	var hzJSON map[string]any
	if err := json.Unmarshal(hzBody, &hzJSON); err != nil {
		t.Fatalf("unmarshal /healthz: %v", err)
	}
	if wt, ok := hzJSON["wall_time_ns"].(float64); !ok || wt <= 0 {
		t.Fatalf("expected positive wall_time_ns in /healthz, got %v", hzJSON["wall_time_ns"])
	}

	// Verify BOTH reads and writes are rejected at HTTP data-plane admission with 503.
	putReq, err := http.NewRequest(http.MethodPut, n.HTTPURL()+"/kv/fenced-key", strings.NewReader("val"))
	if err != nil {
		t.Fatalf("NewRequest PUT: %v", err)
	}
	putResp, err := http.DefaultClient.Do(putReq)
	if err != nil {
		t.Fatalf("PUT /kv/fenced-key: %v", err)
	}
	_ = putResp.Body.Close()
	if putResp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("PUT /kv/fenced-key status = %d, want 503", putResp.StatusCode)
	}

	getResp, err := http.Get(n.HTTPURL() + "/kv/fenced-key")
	if err != nil {
		t.Fatalf("GET /kv/fenced-key: %v", err)
	}
	_ = getResp.Body.Close()
	if getResp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("GET /kv/fenced-key status = %d, want 503", getResp.StatusCode)
	}

	v1ReadResp, err := http.Post(n.HTTPURL()+"/v1/kv/read", "application/json", strings.NewReader(`{"partition":"p-prod-skew","key":"k"}`))
	if err != nil {
		t.Fatalf("POST /v1/kv/read: %v", err)
	}
	_ = v1ReadResp.Body.Close()
	if v1ReadResp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("POST /v1/kv/read status = %d, want 503", v1ReadResp.StatusCode)
	}

	v1WriteResp, err := http.Post(n.HTTPURL()+"/v1/kv/write", "application/json", strings.NewReader(`{"partition":"p-prod-skew","key":"k","value":"v"}`))
	if err != nil {
		t.Fatalf("POST /v1/kv/write: %v", err)
	}
	_ = v1WriteResp.Body.Close()
	if v1WriteResp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("POST /v1/kv/write status = %d, want 503", v1WriteResp.StatusCode)
	}

	// Verify wire-protocol gateway HostProvider also rejects traffic once fenced.
	if !(*nodeGatewayProvider)(n).IsClosed() {
		t.Fatal("expected nodeGatewayProvider.IsClosed() == true when clock-fenced")
	}
}

func TestNode_PeerClockMonitor_DedupRemovedPeersAndLatePeerInstall(t *testing.T) {
	ctx := context.Background()

	makePeer := func(skew time.Duration, delay time.Duration) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if delay > 0 {
				select {
				case <-time.After(delay):
				case <-r.Context().Done():
					return
				}
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok":           true,
				"wall_time_ns": time.Now().UTC().Add(skew).UnixNano(),
			})
		}))
	}

	t.Run("deduplicates_same_endpoint_across_static_and_controlplane", func(t *testing.T) {
		cpSrv, ctrl := startInProcessControlPlane(t, nil)
		skewed := makePeer(600*time.Millisecond, 0)
		defer skewed.Close()
		if _, err := ctrl.RegisterNode(ctx, controlplane.NodeInfo{
			NodeID: "cp-skewed-peer",
			AZ:     "az-1",
			Addr:   skewed.URL,
			Role:   controlplane.NodeRoleCompute,
		}); err != nil {
			t.Fatalf("RegisterNode: %v", err)
		}

		n, err := NewNode(ctx, NodeConfig{
			ControlPlaneURL:    cpSrv.URL,
			ControlPlaneNodeID: "node-dedup-self",
			DataDir:            t.TempDir(),
			ClockMaxOffset:     250 * time.Millisecond,
			HeartbeatInterval:  50 * time.Millisecond,
			PeerHTTPAddrs:      map[uint64]string{2: skewed.URL},
		})
		if err != nil {
			t.Fatalf("NewNode: %v", err)
		}
		defer func() { _ = n.Close(context.Background()) }()

		targets, auth := n.collectPeerClockTargets(ctx)
		if !auth {
			t.Fatal("expected authoritative target list")
		}
		if len(targets) != 1 {
			t.Fatalf("expected 1 deduplicated peer target, got %+v", targets)
		}
		time.Sleep(200 * time.Millisecond)
		if n.isClockFencedFast() {
			t.Fatal("single physical skewed peer must NOT cast 2 votes and fence healthy node")
		}
	})

	t.Run("replacing_single_skewed_peer_purges_removed_peer_and_does_not_fence", func(t *testing.T) {
		skewA := makePeer(600*time.Millisecond, 0)
		defer skewA.Close()
		skewB := makePeer(600*time.Millisecond, 0)
		defer skewB.Close()

		n, err := NewNode(ctx, NodeConfig{
			Mode:               ModeSelfHosted,
			NodeID:             1,
			PartitionID:        "p-replace-peer",
			DataDir:            t.TempDir(),
			DisableP2PSnapshot: true,
			DisableWALSync:     true,
			ClockMaxOffset:     250 * time.Millisecond,
			HeartbeatInterval:  50 * time.Millisecond,
			PeerHTTPAddrs:      map[uint64]string{2: skewA.URL},
		})
		if err != nil {
			t.Fatalf("NewNode: %v", err)
		}
		defer func() { _ = n.Close(context.Background()) }()

		time.Sleep(150 * time.Millisecond)
		// Replace sole peer 2 with sole peer 3 — neither config ever had 2 peers!
		n.SetPeerHTTPAddrs(map[uint64]string{3: skewB.URL})
		time.Sleep(200 * time.Millisecond)
		if n.isClockFencedFast() {
			t.Fatal("replacing sole skewed peer with another sole skewed peer must NOT accumulate 2 votes and fence")
		}
	})

	t.Run("late_SetPeerHTTPAddrs_starts_monitor_and_fences_with_two_skewed_peers", func(t *testing.T) {
		skew1 := makePeer(600*time.Millisecond, 0)
		defer skew1.Close()
		skew2 := makePeer(600*time.Millisecond, 0)
		defer skew2.Close()

		// Start with empty PeerHTTPAddrs and no ControlPlane.
		n, err := NewNode(ctx, NodeConfig{
			Mode:               ModeSelfHosted,
			NodeID:             1,
			PartitionID:        "p-late-peers",
			DataDir:            t.TempDir(),
			DisableP2PSnapshot: true,
			DisableWALSync:     true,
			ClockMaxOffset:     250 * time.Millisecond,
			HeartbeatInterval:  50 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewNode: %v", err)
		}
		defer func() { _ = n.Close(context.Background()) }()

		// Install peers after startup via SetPeerHTTPAddrs.
		n.SetPeerHTTPAddrs(map[uint64]string{2: skew1.URL, 3: skew2.URL})
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			if n.isClockFencedFast() {
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
		if !n.isClockFencedFast() {
			t.Fatal("expected monitor started by SetPeerHTTPAddrs to latch clock fence")
		}
	})

	t.Run("partial_round_does_not_prematurely_fence_when_healthy_majority_is_slower", func(t *testing.T) {
		// 2 fast skewed peers + 2 slightly slower healthy peers -> no strict majority skewed!
		skew1 := makePeer(600*time.Millisecond, 0)
		defer skew1.Close()
		skew2 := makePeer(600*time.Millisecond, 0)
		defer skew2.Close()
		ok1 := makePeer(0, 120*time.Millisecond)
		defer ok1.Close()
		ok2 := makePeer(0, 120*time.Millisecond)
		defer ok2.Close()

		n, err := NewNode(ctx, NodeConfig{
			Mode:               ModeSelfHosted,
			NodeID:             1,
			PartitionID:        "p-partial-round",
			DataDir:            t.TempDir(),
			DisableP2PSnapshot: true,
			DisableWALSync:     true,
			ClockMaxOffset:     250 * time.Millisecond,
			HeartbeatInterval:  200 * time.Millisecond,
			PeerHTTPAddrs: map[uint64]string{
				2: skew1.URL,
				3: skew2.URL,
				4: ok1.URL,
				5: ok2.URL,
			},
		})
		if err != nil {
			t.Fatalf("NewNode: %v", err)
		}
		defer func() { _ = n.Close(context.Background()) }()

		// Poll /kv/probe during the probe round — must NEVER fence prematurely!
		for i := 0; i < 10; i++ {
			if n.isClockFencedFast() {
				t.Fatal("partial probe round prematurely latched fence before slower healthy peers responded")
			}
			time.Sleep(35 * time.Millisecond)
		}
	})

	t.Run("direct_offset_monitor_fence_sets_lockfree_flag_and_close_races_cleanly", func(t *testing.T) {
		n, err := NewNode(ctx, NodeConfig{
			Mode:               ModeSelfHosted,
			NodeID:             1,
			PartitionID:        "p-close-race",
			DataDir:            t.TempDir(),
			DisableP2PSnapshot: true,
			DisableWALSync:     true,
			ClockMaxOffset:     250 * time.Millisecond,
			HeartbeatInterval:  10 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewNode: %v", err)
		}
		if n.isClockFencedFast() {
			t.Fatal("expected healthy node not fenced")
		}
		now := time.Now()
		n.OffsetMonitor().RecordPeerSample("p-1", 600*time.Millisecond, 2*time.Millisecond, now)
		n.OffsetMonitor().RecordPeerSample("p-2", 610*time.Millisecond, 2*time.Millisecond, now)
		if err := n.OffsetMonitor().CheckHealthy(now); err == nil {
			t.Fatal("expected CheckHealthy to return ErrSelfFenced")
		}
		// OnSelfFence must have flipped the lock-free atomic immediately.
		if !n.isClockFencedFast() {
			t.Fatal("expected lock-free isClockFencedFast() == true immediately after OffsetMonitor.CheckHealthy")
		}

		// Concurrently race SetPeerHTTPAddrs against Close() (must not violate WaitGroup under -race).
		peer := makePeer(0, 0)
		defer peer.Close()
		done := make(chan struct{})
		go func() {
			defer close(done)
			for i := 0; i < 32; i++ {
				n.SetPeerHTTPAddrs(map[uint64]string{2: peer.URL})
			}
		}()
		if err := n.Close(context.Background()); err != nil {
			t.Fatalf("Close: %v", err)
		}
		<-done
	})
}

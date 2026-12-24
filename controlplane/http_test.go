package controlplane_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/tree-db/treedb-distributed/controlplane"
)

func startTestHTTPServer(t *testing.T, ctrl *controlplane.Controller, maxBodyBytes int64) (*controlplane.Server, *controlplane.Client, string) {
	t.Helper()
	srv, err := controlplane.NewServer(ctrl, controlplane.ServerConfig{
		ReadHeaderTimeout: 2 * time.Second,
		MaxBodyBytes:      maxBodyBytes,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Serve(ln)
	}()

	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Close(closeCtx)
		if serr := <-errCh; serr != nil {
			t.Errorf("server exit error: %v", serr)
		}
	})

	baseURL := "http://" + ln.Addr().String()
	client, err := controlplane.NewClient(baseURL, controlplane.ClientConfig{
		Timeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	return srv, client, baseURL
}

func TestHTTP_ServerClientRoundTripAndErrorCodes(t *testing.T) {
	ctx := context.Background()
	clk := newTestClock(time.Date(2026, 12, 16, 16, 0, 0, 0, time.UTC))
	ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store: controlplane.NewMemoryStore(),
		Clock: clk.Now,
	})
	if err != nil {
		t.Fatalf("NewController: %v", err)
	}

	_, client, baseURL := startTestHTTPServer(t, ctrl, 4096)

	// 1. GET /v1/health
	if err := client.Health(ctx); err != nil {
		t.Fatalf("Health: %v", err)
	}

	// 2. Empty lists work cleanly.
	nodes, err := client.ListNodes(ctx)
	if err != nil || len(nodes) != 0 {
		t.Fatalf("expected 0 initial nodes, got len=%d err=%v", len(nodes), err)
	}
	parts, err := client.ListPartitions(ctx)
	if err != nil || len(parts) != 0 {
		t.Fatalf("expected 0 initial partitions, got len=%d err=%v", len(parts), err)
	}

	// 3. 409 Conflict (ErrNoCapacity) when creating partition with no nodes.
	if _, err := client.CreatePartition(ctx, "p-empty", controlplane.TierHot); !errors.Is(err, controlplane.ErrNoCapacity) {
		t.Fatalf("expected ErrNoCapacity (409), got %v", err)
	}

	// 4. POST /v1/nodes/register across 3 AZs + GET /v1/nodes.
	for i, az := range []string{"az-a", "az-b", "az-c"} {
		reg, err := client.RegisterNode(ctx, controlplane.NodeInfo{
			NodeID:             fmt.Sprintf("n%d", i+1),
			AZ:                 az,
			Addr:               fmt.Sprintf("10.0.%d.1:7000", i+1),
			SafekeeperAddr:     fmt.Sprintf("10.0.%d.1:7100", i+1),
			Role:               controlplane.NodeRoleCombined,
			CapacityPartitions: 32,
			DiskCapacityBytes:  1000,
		})
		if err != nil {
			t.Fatalf("RegisterNode n%d: %v", i+1, err)
		}
		if reg.Health != controlplane.NodeHealthy {
			t.Fatalf("expected healthy registered node, got %+v", reg)
		}
	}

	nodes, err = client.ListNodes(ctx)
	if err != nil || len(nodes) != 3 {
		t.Fatalf("ListNodes: got len=%d err=%v", len(nodes), err)
	}

	// 5. POST /v1/nodes/heartbeat + 404 on unknown node.
	hb, err := client.Heartbeat(ctx, controlplane.HeartbeatRequest{
		NodeID:        "n1",
		DiskUsedBytes: 250,
	})
	if err != nil || hb.DiskUsedBytes != 250 {
		t.Fatalf("Heartbeat n1: got %+v err=%v", hb, err)
	}
	if _, err := client.Heartbeat(ctx, controlplane.HeartbeatRequest{NodeID: "missing-node"}); !errors.Is(err, controlplane.ErrNotFound) {
		t.Fatalf("expected ErrNotFound (404) for unknown heartbeat node, got %v", err)
	}

	// 6. POST /v1/partitions + duplicate 409 + GET /v1/partitions + GET /v1/partitions/{id}.
	created, err := client.CreatePartition(ctx, "orders-p1", controlplane.TierHot)
	if err != nil {
		t.Fatalf("CreatePartition: %v", err)
	}
	if created.Epoch != 1 || created.Tier != controlplane.TierHot || len(created.SafekeeperNodeIDs) != 3 {
		t.Fatalf("unexpected created partition: %+v", created)
	}
	if _, err := client.CreatePartition(ctx, "orders-p1", controlplane.TierHot); !errors.Is(err, controlplane.ErrAlreadyExists) {
		t.Fatalf("expected ErrAlreadyExists (409) on duplicate partition, got %v", err)
	}

	parts, err = client.ListPartitions(ctx)
	if err != nil || len(parts) != 1 || parts[0].PartitionID != "orders-p1" {
		t.Fatalf("ListPartitions: got %+v err=%v", parts, err)
	}

	got, err := client.GetPartition(ctx, "orders-p1")
	if err != nil || got.PartitionID != "orders-p1" {
		t.Fatalf("GetPartition: got %+v err=%v", got, err)
	}
	if _, err := client.GetPartition(ctx, "no-such-part"); !errors.Is(err, controlplane.ErrNotFound) {
		t.Fatalf("expected ErrNotFound (404) on missing partition, got %v", err)
	}

	// 7. GET /v1/partitions/{id}/route + 404 on unknown partition.
	route, err := client.RoutePartition(ctx, "orders-p1")
	if err != nil {
		t.Fatalf("RoutePartition: %v", err)
	}
	if route.Primary == nil || route.Primary.Addr == "" || len(route.Replicas) != 2 || len(route.Safekeepers) != 3 {
		t.Fatalf("unexpected route: %+v", route)
	}
	if _, err := client.RoutePartition(ctx, "no-such-part"); !errors.Is(err, controlplane.ErrNotFound) {
		t.Fatalf("expected ErrNotFound (404) on missing route, got %v", err)
	}

	// 8. POST /v1/partitions/{id}/migrate (hot -> cold -> hot) + 400 on invalid tier.
	cold, err := client.MigrateTier(ctx, "orders-p1", controlplane.TierCold)
	if err != nil {
		t.Fatalf("MigrateTier -> cold: %v", err)
	}
	if cold.Tier != controlplane.TierCold || cold.Epoch != 2 {
		t.Fatalf("expected cold epoch=2, got %+v", cold)
	}
	hot, err := client.MigrateTier(ctx, "orders-p1", controlplane.TierHot)
	if err != nil {
		t.Fatalf("MigrateTier -> hot: %v", err)
	}
	if hot.Tier != controlplane.TierHot || hot.Epoch != 3 {
		t.Fatalf("expected hot epoch=3, got %+v", hot)
	}
	if _, err := client.MigrateTier(ctx, "orders-p1", controlplane.Tier("invalid")); !errors.Is(err, controlplane.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument (400) for invalid tier, got %v", err)
	}

	// 9. POST /v1/reconcile.
	actions, err := client.Reconcile(ctx)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if len(actions) != 0 {
		t.Fatalf("expected 0 actions on healthy steady-state cluster, got %+v", actions)
	}

	// 10. Raw HTTP 400 (malformed JSON / unknown field) and 413 (oversized body).
	resp, err := http.Post(baseURL+"/v1/partitions", "application/json", bytes.NewBufferString(`{"partition_id":"p2","unknown_field":123}`))
	if err != nil {
		t.Fatalf("raw POST unknown field: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for unknown JSON field, got %d", resp.StatusCode)
	}

	bigPayload := bytes.Repeat([]byte("a"), 8192)
	resp2, err := http.Post(baseURL+"/v1/partitions", "application/json", bytes.NewReader(bigPayload))
	if err != nil {
		t.Fatalf("raw POST oversized body: %v", err)
	}
	_ = resp2.Body.Close()
	if resp2.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 for oversized body, got %d", resp2.StatusCode)
	}
}

func TestHTTP_ConcurrentHeartbeatsAndRoutingLookups(t *testing.T) {
	ctx := context.Background()
	ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store: controlplane.NewMemoryStore(),
	})
	if err != nil {
		t.Fatalf("NewController: %v", err)
	}

	_, client, _ := startTestHTTPServer(t, ctrl, 0)

	for i, az := range []string{"az-a", "az-b", "az-c"} {
		if _, err := client.RegisterNode(ctx, controlplane.NodeInfo{
			NodeID:             fmt.Sprintf("n%d", i+1),
			AZ:                 az,
			Addr:               fmt.Sprintf("10.1.%d.1:7000", i+1),
			SafekeeperAddr:     fmt.Sprintf("10.1.%d.1:7100", i+1),
			Role:               controlplane.NodeRoleCombined,
			CapacityPartitions: 64,
			DiskCapacityBytes:  10000,
		}); err != nil {
			t.Fatalf("RegisterNode: %v", err)
		}
	}
	for i := 0; i < 4; i++ {
		if _, err := client.CreatePartition(ctx, fmt.Sprintf("part-%d", i), controlplane.TierHot); err != nil {
			t.Fatalf("CreatePartition: %v", err)
		}
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 64)

	// Concurrent heartbeat writers.
	for i := 0; i < 3; i++ {
		nodeID := fmt.Sprintf("n%d", i+1)
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				if _, err := client.Heartbeat(ctx, controlplane.HeartbeatRequest{
					NodeID:        nodeID,
					DiskUsedBytes: uint64(100 + j*10),
				}); err != nil {
					errCh <- fmt.Errorf("heartbeat %s/%d: %w", nodeID, j, err)
					return
				}
			}
		}()
	}

	// Concurrent route & partition readers.
	for i := 0; i < 6; i++ {
		partID := fmt.Sprintf("part-%d", i%4)
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 25; j++ {
				route, err := client.RoutePartition(ctx, partID)
				if err != nil {
					errCh <- fmt.Errorf("route %s/%d: %w", partID, j, err)
					return
				}
				if route.Primary == nil || route.PartitionID != partID {
					errCh <- fmt.Errorf("invalid route for %s: %+v", partID, route)
					return
				}
			}
		}()
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent HTTP request failed: %v", err)
	}
}

package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/tree-db/treedb-distributed/controlplane"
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

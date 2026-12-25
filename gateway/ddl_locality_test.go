package gateway_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/gateway"
)

func seedThreeRegionStore(t *testing.T) *controlplane.MemoryStore {
	t.Helper()
	st := controlplane.NewClusterState()
	now := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	specs := []struct {
		id, region, zone string
		role             controlplane.NodeRole
	}{
		{"use-1", "us-east", "us-east-1a", controlplane.NodeRoleCombined},
		{"use-2", "us-east", "us-east-1b", controlplane.NodeRoleCombined},
		{"use-3", "us-east", "us-east-1c", controlplane.NodeRoleCombined},
		{"usw-1", "us-west", "us-west-2a", controlplane.NodeRoleCombined},
		{"usw-2", "us-west", "us-west-2b", controlplane.NodeRoleCombined},
		{"usw-3", "us-west", "us-west-2c", controlplane.NodeRoleCombined},
		{"euc-w1", "eu-central", "eu-central-1a", controlplane.NodeRoleSafekeeper},
		{"euc-w2", "eu-central", "eu-central-1b", controlplane.NodeRoleSafekeeper},
		{"euc-w3", "eu-central", "eu-central-1c", controlplane.NodeRoleSafekeeper},
	}
	for _, s := range specs {
		loc, err := controlplane.ParseLocality(fmt.Sprintf("region=%s,zone=%s", s.region, s.zone))
		if err != nil {
			t.Fatalf("ParseLocality: %v", err)
		}
		st.Nodes[s.id] = &controlplane.NodeInfo{
			NodeID:             s.id,
			AZ:                 s.zone,
			Locality:           loc,
			Role:               s.role,
			CapacityPartitions: 1000,
			DiskCapacityBytes:  100 << 30,
			LastHeartbeat:      now,
			Health:             controlplane.NodeHealthy,
		}
	}
	store := controlplane.NewMemoryStore()
	if _, err := store.CompareAndSwap(context.Background(), "", st); err != nil {
		t.Fatalf("seed CompareAndSwap: %v", err)
	}
	return store
}

func TestDDL_SetLocalityEndToEnd(t *testing.T) {
	ctx := context.Background()
	store := seedThreeRegionStore(t)

	// 1. SQL DDL for all 4 placement modes + ALTER DATABASE SURVIVE {ZONE | REGION}.
	cases := []struct {
		ddl          string
		wantTarget   string
		wantMode     controlplane.PlacementMode
		wantSurvival controlplane.SurvivalGoal
		wantRegion   string
		wantCol      string
	}{
		{
			ddl:          "ALTER TABLE orders SET LOCALITY REGIONAL IN 'us-east';",
			wantTarget:   "orders",
			wantMode:     controlplane.PlacementModeRegional,
			wantSurvival: controlplane.SurvivalGoalZone,
			wantRegion:   "us-east",
		},
		{
			ddl:          "ALTER TABLE users SET LOCALITY REGIONAL BY ROW;",
			wantTarget:   "users",
			wantMode:     controlplane.PlacementModeRegionalByRow,
			wantSurvival: controlplane.SurvivalGoalZone,
			wantCol:      "region",
		},
		{
			ddl:          "ALTER TABLE events SET LOCALITY REGIONAL BY ROW AS home_region",
			wantTarget:   "events",
			wantMode:     controlplane.PlacementModeRegionalByRow,
			wantSurvival: controlplane.SurvivalGoalZone,
			wantCol:      "home_region",
		},
		{
			ddl:          "ALTER TABLE config_flags SET LOCALITY GLOBAL",
			wantTarget:   "config_flags",
			wantMode:     controlplane.PlacementModeGlobal,
			wantSurvival: controlplane.SurvivalGoalZone,
		},
		{
			ddl:          "ALTER DATABASE analytics SURVIVE ZONE FAILURE",
			wantTarget:   "db:analytics",
			wantMode:     controlplane.PlacementModeRegional,
			wantSurvival: controlplane.SurvivalGoalZone,
		},
		{
			ddl:          "ALTER DATABASE payments SURVIVE REGION FAILURE;",
			wantTarget:   "db:payments",
			wantMode:     controlplane.PlacementModeMultiRegion,
			wantSurvival: controlplane.SurvivalGoalRegion,
		},
	}

	for _, tc := range cases {
		pol, err := gateway.ApplyLocalityDDL(ctx, store, tc.ddl)
		if err != nil {
			t.Fatalf("ApplyLocalityDDL(%q): %v", tc.ddl, err)
		}
		if pol.Target != tc.wantTarget {
			t.Errorf("DDL %q: target = %q, want %q", tc.ddl, pol.Target, tc.wantTarget)
		}
		if pol.Mode != tc.wantMode {
			t.Errorf("DDL %q: mode = %q, want %q", tc.ddl, pol.Mode, tc.wantMode)
		}
		if pol.SurvivalGoal != tc.wantSurvival {
			t.Errorf("DDL %q: survival = %q, want %q", tc.ddl, pol.SurvivalGoal, tc.wantSurvival)
		}
		if tc.wantRegion != "" && pol.PrimaryRegion != tc.wantRegion {
			t.Errorf("DDL %q: primary_region = %q, want %q", tc.ddl, pol.PrimaryRegion, tc.wantRegion)
		}
		if tc.wantCol != "" && pol.RegionColumn != tc.wantCol {
			t.Errorf("DDL %q: region_column = %q, want %q", tc.ddl, pol.RegionColumn, tc.wantCol)
		}

		// Verify atomic persistence in _meta ClusterState.
		loaded, err := gateway.GetPlacementPolicy(ctx, store, tc.wantTarget)
		if err != nil {
			t.Fatalf("GetPlacementPolicy(%q): %v", tc.wantTarget, err)
		}
		if loaded.Mode != tc.wantMode || loaded.Version != pol.Version {
			t.Fatalf("persisted policy mismatch: got %+v, want mode=%s ver=%d", loaded, tc.wantMode, pol.Version)
		}
	}

	// 2. Mongo / Native collection placement options.
	collPol, err := gateway.ApplyCollectionPlacementPolicy(ctx, store, gateway.CollectionPlacementOptions{
		Database:        "shop",
		Collection:      "carts",
		Mode:            controlplane.PlacementModeMultiRegion,
		SurvivalGoal:    controlplane.SurvivalGoalRegion,
		PrimaryRegion:   "us-east",
		SecondaryRegion: "us-west",
		WitnessRegion:   "eu-central",
	})
	if err != nil {
		t.Fatalf("ApplyCollectionPlacementPolicy: %v", err)
	}
	if collPol.Target != "shop.carts" || collPol.Mode != controlplane.PlacementModeMultiRegion {
		t.Fatalf("unexpected collection policy: %+v", collPol)
	}

	// 3. Concurrent CAS updates retry cleanly without lost updates.
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			ddl := fmt.Sprintf("ALTER TABLE t_conc_%d SET LOCALITY REGIONAL IN 'us-west'", idx)
			if _, err := gateway.ApplyLocalityDDL(ctx, store, ddl); err != nil {
				errs <- err
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent ApplyLocalityDDL error: %v", err)
	}
	for i := 0; i < 8; i++ {
		if _, err := gateway.GetPlacementPolicy(ctx, store, fmt.Sprintf("t_conc_%d", i)); err != nil {
			t.Fatalf("concurrent policy t_conc_%d lost: %v", i, err)
		}
	}

	// 4. Fail-closed on malformed SQL DDL & insufficient regions for SURVIVE REGION.
	for _, bad := range []string{
		"",
		"SELECT 1",
		"ALTER TABLE '' SET LOCALITY GLOBAL",
		"ALTER TABLE \"\" SET LOCALITY GLOBAL",
		"ALTER TABLE \"shop\".\"\" SET LOCALITY GLOBAL",
		"ALTER TABLE orders SET LOCALITY",
		"ALTER TABLE orders SET LOCALITY REGIONAL IN",
		"ALTER TABLE orders SET LOCALITY REGIONAL IN ''",
		"ALTER TABLE orders SET LOCALITY REGIONAL IN 'us-east",
		"ALTER TABLE orders SET LOCALITY REGIONAL BY ROW AS ''",
		"ALTER TABLE orders SET LOCALITY UNKNOWN_MODE",
		"ALTER DATABASE '' SURVIVE ZONE FAILURE",
		"ALTER DATABASE \"\" SURVIVE REGION FAILURE",
		"ALTER DATABASE db SURVIVE PLANET FAILURE",
	} {
		if _, err := gateway.ApplyLocalityDDL(ctx, store, bad); err == nil {
			t.Errorf("ApplyLocalityDDL(%q) unexpectedly succeeded", bad)
		}
	}

	// Schema-qualified quoted table name `"shop"."orders"` unquotes cleanly per segment.
	qualPol, err := gateway.ApplyLocalityDDL(ctx, store, `ALTER TABLE "shop"."orders" SET LOCALITY REGIONAL IN 'us-east'`)
	if err != nil {
		t.Fatalf("ApplyLocalityDDL schema-qualified quoted table: %v", err)
	}
	if qualPol.Target != "shop.orders" {
		t.Fatalf("schema-qualified target = %q, want shop.orders", qualPol.Target)
	}

	// Verify ALTER TABLE ... SET LOCALITY MULTI REGION SURVIVE REGION FAILURE parses and persists cleanly.
	mrTbl, err := gateway.ApplyLocalityDDL(ctx, store, "ALTER TABLE ledger_entries SET LOCALITY MULTI REGION SURVIVE REGION FAILURE")
	if err != nil {
		t.Fatalf("ApplyLocalityDDL MULTI REGION table: %v", err)
	}
	if mrTbl.Mode != controlplane.PlacementModeMultiRegion || mrTbl.SurvivalGoal != controlplane.SurvivalGoalRegion {
		t.Fatalf("unexpected MULTI REGION table policy: %+v", mrTbl)
	}

	// 2-region store must reject SURVIVE REGION DDL fail-closed with ErrInsufficientRegions.
	st2, _, err := store.Load(ctx)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	for id, n := range st2.Nodes {
		if n.EffectiveRegion() == "eu-central" {
			delete(st2.Nodes, id)
		}
	}
	twoRegStore := controlplane.NewMemoryStore()
	if _, err := twoRegStore.CompareAndSwap(ctx, "", st2); err != nil {
		t.Fatalf("seed 2-reg store: %v", err)
	}
	if _, err := gateway.ApplyLocalityDDL(ctx, twoRegStore, "ALTER DATABASE critical SURVIVE REGION FAILURE"); !errors.Is(err, controlplane.ErrInsufficientRegions) {
		t.Fatalf("2-region SURVIVE REGION DDL err = %v, want ErrInsufficientRegions", err)
	}
}

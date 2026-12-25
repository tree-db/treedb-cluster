package controlplane_test

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"math/rand"
	"testing"
	"time"

	"github.com/tree-db/treedb-distributed/controlplane"
)

func TestDecayEWMA_ExactAndEdgeCases(t *testing.T) {
	// Exact 1-window step: alpha = 1 - exp(-1).
	got := controlplane.DecayEWMA(0, 100, 10*time.Second, 10*time.Second)
	want := 100 * (1 - math.Exp(-1))
	if math.Abs(got-want) > 1e-12 {
		t.Fatalf("DecayEWMA(0, 100, 10s, 10s) = %.15f, want %.15f", got, want)
	}

	// Exact pure decay over 1 window with 0 sample.
	got2 := controlplane.DecayEWMA(got, 0, 10*time.Second, 10*time.Second)
	want2 := got * math.Exp(-1)
	if math.Abs(got2-want2) > 1e-12 {
		t.Fatalf("DecayEWMA(got, 0, 10s, 10s) = %.15f, want %.15f", got2, want2)
	}

	// Slow 5m window over 10s tick.
	gotSlow := controlplane.DecayEWMA(0, 100, 10*time.Second, 5*time.Minute)
	wantSlow := 100 * (1 - math.Exp(-10.0/300.0))
	if math.Abs(gotSlow-wantSlow) > 1e-12 {
		t.Fatalf("DecayEWMA(0, 100, 10s, 5m) = %.15f, want %.15f", gotSlow, wantSlow)
	}

	// dt <= 0 preserves prev.
	if v := controlplane.DecayEWMA(42.5, 100, 0, 10*time.Second); v != 42.5 {
		t.Fatalf("dt=0: got %v, want 42.5", v)
	}
	if v := controlplane.DecayEWMA(42.5, 100, -5*time.Second, 10*time.Second); v != 42.5 {
		t.Fatalf("dt<0: got %v, want 42.5", v)
	}

	// window <= 0 adapts immediately to sample.
	if v := controlplane.DecayEWMA(42.5, 99.0, 2*time.Second, 0); v != 99.0 {
		t.Fatalf("window=0: got %v, want 99.0", v)
	}

	// NaN / Inf inputs never poison output.
	for _, tc := range []struct {
		prev, sample float64
	}{
		{math.NaN(), 10},
		{10, math.NaN()},
		{math.Inf(1), 10},
		{10, math.Inf(-1)},
		{math.NaN(), math.Inf(1)},
	} {
		v := controlplane.DecayEWMA(tc.prev, tc.sample, 2*time.Second, 10*time.Second)
		if math.IsNaN(v) || math.IsInf(v, 0) {
			t.Fatalf("DecayEWMA(%v, %v) returned non-finite %v", tc.prev, tc.sample, v)
		}
	}
}

func TestRangeLoadStats_ValidateAndNormalizeOriginRegions(t *testing.T) {
	// 10 named regions -> normalized to top 8 + "_other".
	rs := controlplane.RangeLoadStats{
		RangeID:    7,
		RangeEpoch: 2,
		OriginRegionQPS: map[string]float64{
			"us-east-1":      100,
			"us-west-2":      90,
			"eu-west-1":      80,
			"eu-central-1":   70,
			"ap-southeast-1": 60,
			"ap-northeast-1": 50,
			"sa-east-1":      40,
			"ca-central-1":   30,
			"me-south-1":     20,
			"af-south-1":     10,
		},
	}

	// Unnormalized >8 named regions fails Validate.
	if err := rs.Validate(); !errors.Is(err, controlplane.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for >8 named regions, got %v", err)
	}

	rs.NormalizeOriginRegions()
	if err := rs.Validate(); err != nil {
		t.Fatalf("Validate after NormalizeOriginRegions: %v", err)
	}
	if len(rs.OriginRegionQPS) != controlplane.MaxOriginRegionBuckets+1 {
		t.Fatalf("expected %d buckets (8 named + _other), got %d: %v",
			controlplane.MaxOriginRegionBuckets+1, len(rs.OriginRegionQPS), rs.OriginRegionQPS)
	}
	if got := rs.OriginRegionQPS[controlplane.OriginRegionOther]; math.Abs(got-30) > 1e-9 {
		t.Fatalf("_other QPS = %v, want 30 (20+10)", got)
	}
	if _, ok := rs.OriginRegionQPS["me-south-1"]; ok {
		t.Fatalf("expected me-south-1 to overflow into _other")
	}
	if _, ok := rs.OriginRegionQPS["af-south-1"]; ok {
		t.Fatalf("expected af-south-1 to overflow into _other")
	}

	// Invalid RangeID and negative/NaN fields fail Validate.
	badCases := []controlplane.RangeLoadStats{
		{RangeID: 0},
		{RangeID: 1, ReadQPS10s: -1},
		{RangeID: 1, WriteQPS5m: math.NaN()},
		{RangeID: 1, CPUNanosPerSec: math.Inf(1)},
		{RangeID: 1, LastActiveUnixNano: -5},
		{RangeID: 1, OriginRegionQPS: map[string]float64{"": 5}},
		{RangeID: 1, OriginRegionQPS: map[string]float64{"us-east-1": -2}},
	}
	for i, bc := range badCases {
		if err := bc.Validate(); !errors.Is(err, controlplane.ErrInvalidArgument) {
			t.Fatalf("badCases[%d]: expected ErrInvalidArgument, got %v", i, err)
		}
	}
}

func TestControlPlane_StaleEpochTelemetryIgnored(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }

	store := controlplane.NewMemoryStore()
	ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store: store,
		Clock: clock,
	})
	if err != nil {
		t.Fatalf("NewController: %v", err)
	}

	for _, n := range []controlplane.NodeInfo{
		{NodeID: "n1", AZ: "az-a", Role: controlplane.NodeRoleCombined, CapacityPartitions: 100},
		{NodeID: "n2", AZ: "az-b", Role: controlplane.NodeRoleCombined, CapacityPartitions: 100},
		{NodeID: "n3", AZ: "az-c", Role: controlplane.NodeRoleCombined, CapacityPartitions: 100},
	} {
		if _, err := ctrl.RegisterNode(ctx, n); err != nil {
			t.Fatalf("RegisterNode(%s): %v", n.NodeID, err)
		}
	}
	part, err := ctrl.CreatePartition(ctx, "p1", controlplane.TierHot)
	if err != nil {
		t.Fatalf("CreatePartition: %v", err)
	}

	const rangeID uint64 = 42
	tFresh := now.UnixNano()
	tNewerWall := now.Add(30 * time.Second).UnixNano()
	tOlderWall := now.Add(-10 * time.Second).UnixNano()

	// Active primary reports epoch 5 telemetry + node capacity.
	_, err = ctrl.Heartbeat(ctx, controlplane.HeartbeatRequest{
		NodeID: part.PrimaryNodeID,
		Capacity: &controlplane.NodeCapacityStats{
			DiskUsedBytes:  40 << 30,
			DiskTotalBytes: 100 << 30,
			CPULoadRatio:   0.62,
			RangeCount:     12,
		},
		RangeTelemetry: []controlplane.RangeLoadStats{
			{
				RangeID:            rangeID,
				PartitionID:        "p1",
				RangeEpoch:         5,
				ApproxSizeBytes:    64 << 20,
				ReadQPS10s:         250,
				ReadQPS5m:          200,
				WriteQPS10s:        90,
				WriteQPS5m:         75,
				WriteBytesPerSec:   128 << 10,
				CPUNanosPerSec:     5_000_000,
				LastActiveUnixNano: tFresh,
				OriginRegionQPS:    map[string]float64{"us-east-1": 340},
			},
		},
	})
	if err != nil {
		t.Fatalf("Heartbeat fresh epoch 5: %v", err)
	}

	// Delayed heartbeat from deposed primary with stale epoch 4 (even with later wall clock!)
	// MUST be ignored and MUST NOT overwrite epoch 5 metrics.
	deposedNode := "n1"
	if deposedNode == part.PrimaryNodeID {
		deposedNode = "n2"
	}
	_, err = ctrl.Heartbeat(ctx, controlplane.HeartbeatRequest{
		NodeID: deposedNode,
		RangeTelemetry: []controlplane.RangeLoadStats{
			{
				RangeID:            rangeID,
				PartitionID:        "p1",
				RangeEpoch:         4,
				ApproxSizeBytes:    1 << 20,
				ReadQPS10s:         9999,
				WriteQPS10s:        8888,
				LastActiveUnixNano: tNewerWall,
				OriginRegionQPS:    map[string]float64{"eu-west-1": 18887},
			},
		},
		RangeTelemetryDelta: true,
	})
	if err != nil {
		t.Fatalf("Heartbeat stale epoch 4: %v", err)
	}

	// Delayed heartbeat for SAME epoch 5 but older LastActiveUnixNano MUST also be ignored.
	_, err = ctrl.Heartbeat(ctx, controlplane.HeartbeatRequest{
		NodeID: part.PrimaryNodeID,
		RangeTelemetry: []controlplane.RangeLoadStats{
			{
				RangeID:            rangeID,
				PartitionID:        "p1",
				RangeEpoch:         5,
				ApproxSizeBytes:    2 << 20,
				ReadQPS10s:         1,
				LastActiveUnixNano: tOlderWall,
			},
		},
		RangeTelemetryDelta: true,
	})
	if err != nil {
		t.Fatalf("Heartbeat older timestamp same epoch 5: %v", err)
	}

	st, _, err := store.Load(ctx)
	if err != nil {
		t.Fatalf("store.Load: %v", err)
	}
	got, ok := st.RangeStats[rangeID]
	if !ok {
		t.Fatalf("expected RangeStats[%d] to exist", rangeID)
	}
	if got.RangeEpoch != 5 || got.ReadQPS10s != 250 || got.ApproxSizeBytes != 64<<20 {
		t.Fatalf("stale telemetry overwrote state.RangeStats: got %+v", got)
	}
	if p := st.Partitions["p1"]; p == nil || p.RangeLoad == nil || p.RangeLoad.RangeEpoch != 5 || p.RangeLoad.ReadQPS10s != 250 {
		t.Fatalf("stale telemetry overwrote PartitionDescriptor.RangeLoad: got %+v", p)
	}
	if n := st.Nodes[part.PrimaryNodeID]; n == nil || n.Capacity == nil || n.Capacity.RangeCount != 12 || n.Capacity.CPULoadRatio != 0.62 {
		t.Fatalf("NodeInfo.Capacity not persisted: got %+v", n)
	}

	// Delta heartbeat reporting another range MUST NOT erase idle rangeID=42.
	_, err = ctrl.Heartbeat(ctx, controlplane.HeartbeatRequest{
		NodeID: part.PrimaryNodeID,
		RangeTelemetry: []controlplane.RangeLoadStats{
			{
				RangeID:            99,
				RangeEpoch:         1,
				ApproxSizeBytes:    16 << 20,
				ReadQPS10s:         15,
				LastActiveUnixNano: tNewerWall,
			},
		},
		RangeTelemetryDelta: true,
	})
	if err != nil {
		t.Fatalf("Heartbeat delta range 99: %v", err)
	}
	st, _, err = store.Load(ctx)
	if err != nil {
		t.Fatalf("store.Load after delta: %v", err)
	}
	if _, ok := st.RangeStats[rangeID]; !ok {
		t.Fatalf("delta heartbeat erased unchanged range %d", rangeID)
	}
	if got99, ok := st.RangeStats[99]; !ok || got99.ReadQPS10s != 15 {
		t.Fatalf("delta heartbeat did not persist range 99: got %+v ok=%v", got99, ok)
	}

	// Deterministic seeded shuffle of delayed/reordered heartbeats across epochs 1..10:
	// highest (RangeEpoch, LastActiveUnixNano) must always win regardless of delivery order.
	rng := rand.New(rand.NewSource(1202026))
	type sample struct {
		epoch uint64
		ts    int64
		qps   float64
	}
	var samples []sample
	for ep := uint64(1); ep <= 10; ep++ {
		for k := int64(1); k <= 5; k++ {
			samples = append(samples, sample{
				epoch: ep,
				ts:    now.UnixNano() + k*int64(time.Second),
				qps:   float64(ep*100 + uint64(k)),
			})
		}
	}
	rng.Shuffle(len(samples), func(i, j int) { samples[i], samples[j] = samples[j], samples[i] })

	simState := controlplane.NewClusterState()
	for _, s := range samples {
		controlplane.ApplyRangeTelemetryToState(simState, "", nil, []controlplane.RangeLoadStats{
			{
				RangeID:            777,
				RangeEpoch:         s.epoch,
				ReadQPS10s:         s.qps,
				LastActiveUnixNano: s.ts,
			},
		}, false)
	}
	finalStats := simState.RangeStats[777]
	if finalStats.RangeEpoch != 10 || finalStats.LastActiveUnixNano != now.UnixNano()+5*int64(time.Second) || finalStats.ReadQPS10s != 1005 {
		t.Fatalf("shuffled epoch replay converged to wrong state: got %+v", finalStats)
	}
}

func TestClusterState_ClonePreservesRangeLoadStats(t *testing.T) {
	orig := controlplane.NewClusterState()
	orig.Nodes["n1"] = &controlplane.NodeInfo{
		NodeID: "n1",
		AZ:     "az-a",
		Role:   controlplane.NodeRoleCombined,
		Capacity: &controlplane.NodeCapacityStats{
			DiskUsedBytes:  10 << 30,
			DiskTotalBytes: 100 << 30,
			CPULoadRatio:   0.45,
			RangeCount:     25,
		},
	}
	orig.Partitions["p1"] = &controlplane.PartitionDescriptor{
		PartitionID: "p1",
		Tier:        controlplane.TierHot,
		Epoch:       3,
		RangeLoad: &controlplane.RangeLoadStats{
			RangeID:            11,
			PartitionID:        "p1",
			RangeEpoch:         4,
			ApproxSizeBytes:    32 << 20,
			ReadQPS10s:         120.5,
			WriteQPS10s:        45.2,
			LastActiveUnixNano: 123456789,
			OriginRegionQPS:    map[string]float64{"us-east-1": 165.7},
		},
	}
	orig.RangeStats = map[uint64]controlplane.RangeLoadStats{
		11: orig.Partitions["p1"].RangeLoad.Clone(),
	}

	cp := orig.Clone()

	// Mutate every cloned field and map entry.
	cp.Nodes["n1"].Capacity.DiskUsedBytes = 99 << 30
	cp.Nodes["n1"].Capacity.RangeCount = 999
	cp.Partitions["p1"].RangeLoad.ReadQPS10s = 0
	cp.Partitions["p1"].RangeLoad.OriginRegionQPS["us-east-1"] = 0
	cp.Partitions["p1"].RangeLoad.OriginRegionQPS["eu-west-1"] = 500
	rs := cp.RangeStats[11]
	rs.OriginRegionQPS["us-east-1"] = 0
	rs.ReadQPS10s = 0
	cp.RangeStats[11] = rs
	cp.RangeStats[999] = controlplane.RangeLoadStats{RangeID: 999}

	// Verify original is completely unaffected.
	if orig.Nodes["n1"].Capacity.DiskUsedBytes != 10<<30 || orig.Nodes["n1"].Capacity.RangeCount != 25 {
		t.Fatalf("orig NodeInfo.Capacity mutated through clone: %+v", orig.Nodes["n1"].Capacity)
	}
	if orig.Partitions["p1"].RangeLoad.ReadQPS10s != 120.5 {
		t.Fatalf("orig PartitionDescriptor.RangeLoad mutated: %+v", orig.Partitions["p1"].RangeLoad)
	}
	if orig.Partitions["p1"].RangeLoad.OriginRegionQPS["us-east-1"] != 165.7 || len(orig.Partitions["p1"].RangeLoad.OriginRegionQPS) != 1 {
		t.Fatalf("orig PartitionDescriptor.RangeLoad.OriginRegionQPS mutated: %+v", orig.Partitions["p1"].RangeLoad.OriginRegionQPS)
	}
	if orig.RangeStats[11].ReadQPS10s != 120.5 || orig.RangeStats[11].OriginRegionQPS["us-east-1"] != 165.7 {
		t.Fatalf("orig ClusterState.RangeStats mutated: %+v", orig.RangeStats[11])
	}
	if len(orig.RangeStats) != 1 {
		t.Fatalf("orig ClusterState.RangeStats map mutated: len=%d", len(orig.RangeStats))
	}

	// Verify JSON omitempty backward compatibility on empty state.
	empty := controlplane.NewClusterState()
	raw, err := json.Marshal(empty)
	if err != nil {
		t.Fatalf("json.Marshal(empty): %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("json.Unmarshal: %v", err)
	}
	if _, exists := decoded["range_stats"]; exists {
		t.Fatalf("expected empty range_stats to be omitted from JSON, got %s", string(raw))
	}
}

func TestRangeTelemetry_ReviewRegressions(t *testing.T) {
	// (a) NormalizeOriginRegions deduplicates & sums trimmed keys before top-K sorting.
	rs := controlplane.RangeLoadStats{
		RangeID:    12,
		RangeEpoch: 1,
		OriginRegionQPS: map[string]float64{
			"us-east-1":      10,
			" us-east-1 ":    15,
			"\tus-east-1\n":  5,
			"   ":            7,
			" _other ":       3,
			"eu-west-1":      12,
			"eu-central-1":   11,
			"us-west-2":      9,
			"ap-southeast-1": 8,
			"ap-northeast-1": 6,
			"sa-east-1":      5,
			"ca-central-1":   4,
			"me-south-1":     2,
		},
	}
	rs.NormalizeOriginRegions()
	if err := rs.Validate(); err != nil {
		t.Fatalf("Validate after NormalizeOriginRegions: %v", err)
	}
	if got := rs.OriginRegionQPS["us-east-1"]; math.Abs(got-30) > 1e-9 {
		t.Fatalf("trimmed us-east-1 QPS = %v, want 30", got)
	}
	// Whitespace-only (7) + " _other " (3) + overflow me-south-1 (2) = 12.
	if got := rs.OriginRegionQPS[controlplane.OriginRegionOther]; math.Abs(got-12) > 1e-9 {
		t.Fatalf("_other QPS = %v, want 12 (7+3+2)", got)
	}
	if _, exists := rs.OriginRegionQPS["me-south-1"]; exists {
		t.Fatalf("expected me-south-1 to overflow into _other")
	}

	// (c) Idle-range zero-QPS decay accepted at equal (RangeEpoch, LastActiveUnixNano).
	active := controlplane.RangeLoadStats{
		RangeID:            55,
		RangeEpoch:         3,
		ReadQPS10s:         120,
		WriteQPS10s:        40,
		LastActiveUnixNano: 1_000_000,
	}
	decayed := controlplane.RangeLoadStats{
		RangeID:            55,
		RangeEpoch:         3,
		ReadQPS10s:         0,
		WriteQPS10s:        0,
		LastActiveUnixNano: 1_000_000,
	}
	merged, ok := controlplane.MergeRangeLoadStats(active, decayed)
	if !ok || merged.ReadQPS10s != 0 || merged.WriteQPS10s != 0 {
		t.Fatalf("expected idle decay at equal (RangeEpoch, LastActiveUnixNano) to be accepted, got ok=%v merged=%+v", ok, merged)
	}

	// Mismatched RangeID in MergeRangeLoadStats does not falsely fence incoming by unrelated existing RangeEpoch.
	other := controlplane.RangeLoadStats{RangeID: 99, RangeEpoch: 1, ReadQPS10s: 25}
	mergedOther, ok := controlplane.MergeRangeLoadStats(active, other)
	if !ok || mergedOther.RangeID != 99 || mergedOther.RangeEpoch != 1 {
		t.Fatalf("expected distinct RangeID merge to succeed, got ok=%v merged=%+v", ok, mergedOther)
	}

	// (d) Multi-node full snapshot (RangeTelemetryDelta: false) from Node A preserves Node B's state.RangeStats.
	ctx := context.Background()
	now := time.Date(2026, 12, 25, 11, 0, 0, 0, time.UTC)
	store := controlplane.NewMemoryStore()
	ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store: store,
		Clock: func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewController: %v", err)
	}
	for _, nid := range []string{"node-a", "node-b"} {
		if _, err := ctrl.RegisterNode(ctx, controlplane.NodeInfo{
			NodeID: nid, AZ: "az-a", Role: controlplane.NodeRoleCombined, CapacityPartitions: 100,
		}); err != nil {
			t.Fatalf("RegisterNode(%s): %v", nid, err)
		}
	}
	if _, err := ctrl.Heartbeat(ctx, controlplane.HeartbeatRequest{
		NodeID: "node-b",
		RangeTelemetry: []controlplane.RangeLoadStats{
			{RangeID: 200, RangeEpoch: 2, ReadQPS10s: 77, LastActiveUnixNano: now.UnixNano()},
		},
		RangeTelemetryDelta: false,
	}); err != nil {
		t.Fatalf("Heartbeat node-b: %v", err)
	}
	if _, err := ctrl.Heartbeat(ctx, controlplane.HeartbeatRequest{
		NodeID: "node-a",
		RangeTelemetry: []controlplane.RangeLoadStats{
			{RangeID: 100, RangeEpoch: 1, ReadQPS10s: 33, LastActiveUnixNano: now.UnixNano()},
		},
		RangeTelemetryDelta: false,
	}); err != nil {
		t.Fatalf("Heartbeat node-a: %v", err)
	}
	st, _, err := store.Load(ctx)
	if err != nil {
		t.Fatalf("store.Load: %v", err)
	}
	if gotB, ok := st.RangeStats[200]; !ok || gotB.ReadQPS10s != 77 {
		t.Fatalf("node-a full snapshot erased/corrupted node-b range 200: got %+v ok=%v", gotB, ok)
	}
	if gotA, ok := st.RangeStats[100]; !ok || gotA.ReadQPS10s != 33 {
		t.Fatalf("node-a full snapshot did not persist range 100: got %+v ok=%v", gotA, ok)
	}

	// Non-primary node heartbeat MUST NOT overwrite active primary's PartitionDescriptor.RangeLoad.
	partState := controlplane.NewClusterState()
	partState.Partitions["p-owned"] = &controlplane.PartitionDescriptor{
		PartitionID:   "p-owned",
		PrimaryNodeID: "node-a",
		RangeLoad:     &controlplane.RangeLoadStats{RangeID: 300, PartitionID: "p-owned", RangeEpoch: 2, ReadQPS10s: 50},
	}
	controlplane.ApplyRangeTelemetryToState(partState, "node-b", nil, []controlplane.RangeLoadStats{
		{RangeID: 300, PartitionID: "p-owned", RangeEpoch: 9, ReadQPS10s: 9999, LastActiveUnixNano: now.UnixNano()},
	}, false)
	if partState.Partitions["p-owned"].RangeLoad.ReadQPS10s != 50 || partState.Partitions["p-owned"].RangeLoad.RangeEpoch != 2 {
		t.Fatalf("non-primary node-b overwrote node-a partition RangeLoad: %+v", partState.Partitions["p-owned"].RangeLoad)
	}

	// (e) NodeCapacityStats.Validate rejects NaN, +Inf, -Inf, negative CPULoadRatio, and negative RangeCount
	// on both RegisterNode and Heartbeat.
	badCaps := []controlplane.NodeCapacityStats{
		{CPULoadRatio: math.NaN(), RangeCount: 1},
		{CPULoadRatio: math.Inf(1), RangeCount: 1},
		{CPULoadRatio: math.Inf(-1), RangeCount: 1},
		{CPULoadRatio: -0.01, RangeCount: 1},
		{CPULoadRatio: 0.5, RangeCount: -1},
	}
	for i, bc := range badCaps {
		if err := bc.Validate(); !errors.Is(err, controlplane.ErrInvalidArgument) {
			t.Fatalf("badCaps[%d] (%+v): expected ErrInvalidArgument, got %v", i, bc, err)
		}
		if _, err := ctrl.RegisterNode(ctx, controlplane.NodeInfo{
			NodeID: "node-bad-cap", AZ: "az-a", Role: controlplane.NodeRoleCombined, Capacity: &bc,
		}); !errors.Is(err, controlplane.ErrInvalidArgument) {
			t.Fatalf("RegisterNode badCaps[%d]: expected ErrInvalidArgument, got %v", i, err)
		}
		if _, err := ctrl.Heartbeat(ctx, controlplane.HeartbeatRequest{
			NodeID:   "node-a",
			Capacity: &bc,
		}); !errors.Is(err, controlplane.ErrInvalidArgument) {
			t.Fatalf("Heartbeat badCaps[%d]: expected ErrInvalidArgument, got %v", i, err)
		}
	}
}

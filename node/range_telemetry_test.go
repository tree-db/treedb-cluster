package node_test

import (
	"encoding/json"
	"fmt"
	"math"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/node"
)

func TestRangeTelemetry_EWMADecaySplitInheritanceAndLocalityTopK(t *testing.T) {
	simNow := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	collector := node.NewRangeMetricsCollector(node.RangeMetricsConfig{
		Clock: func() time.Time { return simNow },
	})

	const (
		parentID    uint64 = 100
		leftID      uint64 = 101
		rightID     uint64 = 102
		initialSize uint64 = 128 << 20
	)
	collector.RegisterRange(parentID, "p-alpha", 1, initialSize)

	// Simulate 10s of bursty traffic across 10 distinct regions (exceeding max 8 named buckets).
	// Regions 1..8 get 100, 90, 80, 70, 60, 50, 40, 30 ops; regions 9..10 get 20, 10 ops -> overflow into "_other".
	regions := []struct {
		name  string
		reads int
		write int
	}{
		{"us-east-1", 80, 20},
		{"us-west-2", 70, 20},
		{"eu-west-1", 60, 20},
		{"eu-central-1", 50, 20},
		{"ap-southeast-1", 45, 15},
		{"ap-northeast-1", 40, 10},
		{"sa-east-1", 30, 10},
		{"ca-central-1", 25, 5},
		{"me-south-1", 15, 5},
		{"af-south-1", 8, 2},
	}

	simNow = simNow.Add(10 * time.Second)
	var totalReads, totalWrites int
	const (
		bytesPerWrite uint64 = 512
		cpuPerRead    uint64 = 400
		cpuPerWrite   uint64 = 1200
	)
	for _, r := range regions {
		for i := 0; i < r.reads; i++ {
			collector.RecordRead(parentID, r.name, cpuPerRead)
			totalReads++
		}
		for i := 0; i < r.write; i++ {
			collector.RecordWrite(parentID, r.name, bytesPerWrite, cpuPerWrite)
			totalWrites++
		}
	}

	stats, isDelta := collector.BuildHeartbeatPayload(simNow)
	if isDelta {
		t.Fatalf("expected full snapshot for 1 range, got isDelta=true")
	}
	if len(stats) != 1 {
		t.Fatalf("expected 1 range stat, got %d", len(stats))
	}
	s := stats[0]
	if err := s.Validate(); err != nil {
		t.Fatalf("RangeLoadStats.Validate: %v", err)
	}

	dt := 10 * time.Second
	wantRead10s := controlplane.DecayEWMA(0, float64(totalReads)/dt.Seconds(), dt, controlplane.DefaultFastEWMAWindow)
	wantRead5m := controlplane.DecayEWMA(0, float64(totalReads)/dt.Seconds(), dt, controlplane.DefaultSlowEWMAWindow)
	wantWrite10s := controlplane.DecayEWMA(0, float64(totalWrites)/dt.Seconds(), dt, controlplane.DefaultFastEWMAWindow)
	wantWrite5m := controlplane.DecayEWMA(0, float64(totalWrites)/dt.Seconds(), dt, controlplane.DefaultSlowEWMAWindow)
	wantWriteBytes := controlplane.DecayEWMA(0, float64(uint64(totalWrites)*bytesPerWrite)/dt.Seconds(), dt, controlplane.DefaultFastEWMAWindow)
	wantCPU := controlplane.DecayEWMA(0, float64(uint64(totalReads)*cpuPerRead+uint64(totalWrites)*cpuPerWrite)/dt.Seconds(), dt, controlplane.DefaultFastEWMAWindow)

	assertNear(t, "ReadQPS10s", s.ReadQPS10s, wantRead10s, 1e-6)
	assertNear(t, "ReadQPS5m", s.ReadQPS5m, wantRead5m, 1e-6)
	assertNear(t, "WriteQPS10s", s.WriteQPS10s, wantWrite10s, 1e-6)
	assertNear(t, "WriteQPS5m", s.WriteQPS5m, wantWrite5m, 1e-6)
	assertNear(t, "WriteBytesPerSec", s.WriteBytesPerSec, wantWriteBytes, 1e-6)
	assertNear(t, "CPUNanosPerSec", s.CPUNanosPerSec, wantCPU, 1e-4)
	if s.ApproxSizeBytes != initialSize {
		t.Fatalf("ApproxSizeBytes = %d, want %d", s.ApproxSizeBytes, initialSize)
	}
	if s.LastActiveUnixNano != simNow.UnixNano() {
		t.Fatalf("LastActiveUnixNano = %d, want %d", s.LastActiveUnixNano, simNow.UnixNano())
	}

	// Verify 9+ region overflow capping: max 8 named buckets + "_other".
	if len(s.OriginRegionQPS) != controlplane.MaxOriginRegionBuckets+1 {
		t.Fatalf("OriginRegionQPS len = %d, want %d (8 named + _other): %v",
			len(s.OriginRegionQPS), controlplane.MaxOriginRegionBuckets+1, s.OriginRegionQPS)
	}
	wantOther := controlplane.DecayEWMA(0, float64(20+10)/dt.Seconds(), dt, controlplane.DefaultFastEWMAWindow)
	assertNear(t, "OriginRegionQPS[_other]", s.OriginRegionQPS[controlplane.OriginRegionOther], wantOther, 1e-6)
	if _, ok := s.OriginRegionQPS["me-south-1"]; ok {
		t.Fatalf("expected 9th region me-south-1 to overflow into _other")
	}
	if _, ok := s.OriginRegionQPS["af-south-1"]; ok {
		t.Fatalf("expected 10th region af-south-1 to overflow into _other")
	}

	// Advance another 10s with ZERO traffic and verify exact exponential decay.
	simNow = simNow.Add(10 * time.Second)
	stats2, _ := collector.BuildHeartbeatPayload(simNow)
	s2 := stats2[0]
	wantDecayedRead10s := controlplane.DecayEWMA(wantRead10s, 0, dt, controlplane.DefaultFastEWMAWindow)
	wantDecayedRead5m := controlplane.DecayEWMA(wantRead5m, 0, dt, controlplane.DefaultSlowEWMAWindow)
	assertNear(t, "decayed ReadQPS10s", s2.ReadQPS10s, wantDecayedRead10s, 1e-6)
	assertNear(t, "decayed ReadQPS5m", s2.ReadQPS5m, wantDecayedRead5m, 1e-6)
	// Idle interval must not advance LastActiveUnixNano.
	if s2.LastActiveUnixNano != s.LastActiveUnixNano {
		t.Fatalf("idle interval advanced LastActiveUnixNano: got %d, want %d", s2.LastActiveUnixNano, s.LastActiveUnixNano)
	}

	// Split half-inheritance: parentID -> leftID + rightID at epoch 2.
	left, right, ok := collector.SplitRange(parentID, leftID, rightID, 2)
	if !ok {
		t.Fatalf("SplitRange(%d -> %d, %d) returned ok=false", parentID, leftID, rightID)
	}
	for name, child := range map[string]controlplane.RangeLoadStats{"left": left, "right": right} {
		if child.RangeEpoch != 2 {
			t.Fatalf("%s RangeEpoch = %d, want 2", name, child.RangeEpoch)
		}
		if child.ApproxSizeBytes != initialSize/2 {
			t.Fatalf("%s ApproxSizeBytes = %d, want %d", name, child.ApproxSizeBytes, initialSize/2)
		}
		assertNear(t, name+".ReadQPS10s", child.ReadQPS10s, s2.ReadQPS10s/2, 1e-6)
		assertNear(t, name+".ReadQPS5m", child.ReadQPS5m, s2.ReadQPS5m/2, 1e-6)
		assertNear(t, name+".WriteQPS10s", child.WriteQPS10s, s2.WriteQPS10s/2, 1e-6)
		assertNear(t, name+".WriteQPS5m", child.WriteQPS5m, s2.WriteQPS5m/2, 1e-6)
		assertNear(t, name+".WriteBytesPerSec", child.WriteBytesPerSec, s2.WriteBytesPerSec/2, 1e-6)
		assertNear(t, name+".CPUNanosPerSec", child.CPUNanosPerSec, s2.CPUNanosPerSec/2, 1e-4)
		assertNear(t, name+".OriginRegionQPS[us-east-1]", child.OriginRegionQPS["us-east-1"], s2.OriginRegionQPS["us-east-1"]/2, 1e-6)
		assertNear(t, name+".OriginRegionQPS[_other]", child.OriginRegionQPS[controlplane.OriginRegionOther], s2.OriginRegionQPS[controlplane.OriginRegionOther]/2, 1e-6)
	}

	// Verify parent is replaced by left & right in subsequent heartbeat.
	postSplit, _ := collector.BuildHeartbeatPayload(simNow)
	if len(postSplit) != 2 {
		t.Fatalf("expected 2 child ranges after split, got %d", len(postSplit))
	}
	if postSplit[0].RangeID != leftID || postSplit[1].RangeID != rightID {
		t.Fatalf("unexpected range IDs after split: %d, %d", postSplit[0].RangeID, postSplit[1].RangeID)
	}

	// Verify in-place left split (leftID reused as left child, new right child 103).
	inPlaceLeft, inPlaceRight, ok := collector.SplitRange(leftID, leftID, 103, 3)
	if !ok {
		t.Fatalf("in-place SplitRange failed")
	}
	if inPlaceLeft.RangeID != leftID || inPlaceRight.RangeID != 103 || inPlaceLeft.ApproxSizeBytes != initialSize/4 || inPlaceRight.ApproxSizeBytes != initialSize/4 {
		t.Fatalf("unexpected in-place split children: left=%+v right=%+v", inPlaceLeft, inPlaceRight)
	}
}

func TestRangeTelemetry_DeltaHeartbeatBounded2000Ranges(t *testing.T) {
	simNow := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	collector := node.NewRangeMetricsCollector(node.RangeMetricsConfig{
		Clock: func() time.Time { return simNow },
	})

	const (
		totalRanges = 2000
		hotRanges   = 40
	)
	for id := uint64(1); id <= totalRanges; id++ {
		collector.RegisterRange(id, fmt.Sprintf("p-%04d", id), 1, 64<<20)
	}

	// Drain initial sync into ClusterState and confirm EVERY heartbeat stays < 512 KiB.
	state := controlplane.NewClusterState()
	for tick := 0; tick < 10 && len(state.RangeStats) < totalRanges; tick++ {
		simNow = simNow.Add(2 * time.Second)
		batch, isDelta := collector.BuildHeartbeatPayload(simNow)
		if !isDelta {
			t.Fatalf("expected isDelta=true for %d ranges (> %d)", totalRanges, controlplane.DeltaHeartbeatThreshold)
		}
		raw, err := json.Marshal(controlplane.HeartbeatRequest{
			NodeID:              "n1",
			RangeTelemetry:      batch,
			RangeTelemetryDelta: isDelta,
		})
		if err != nil {
			t.Fatalf("json.Marshal tick %d: %v", tick, err)
		}
		if len(raw) >= controlplane.MaxHeartbeatPayloadBytes {
			t.Fatalf("tick %d payload %d bytes >= %d limit", tick, len(raw), controlplane.MaxHeartbeatPayloadBytes)
		}
		controlplane.ApplyRangeTelemetryToState(state, "n1", nil, batch, !isDelta)
	}
	if len(state.RangeStats) != totalRanges {
		t.Fatalf("expected all %d ranges synced to ClusterState, got %d", totalRanges, len(state.RangeStats))
	}

	// Steady-state tick: only 40 hot ranges receive traffic; 1,960 remain idle.
	simNow = simNow.Add(2 * time.Second)
	for id := uint64(1); id <= hotRanges; id++ {
		for k := 0; k < 200; k++ {
			collector.RecordRead(id, "us-east-1", 500)
			collector.RecordWrite(id, "us-west-2", 256, 900)
		}
	}
	deltaBatch, isDelta := collector.BuildHeartbeatPayload(simNow)
	if !isDelta {
		t.Fatalf("expected delta heartbeat in steady state")
	}
	if len(deltaBatch) != hotRanges {
		t.Fatalf("expected exactly %d changed ranges in delta heartbeat, got %d", hotRanges, len(deltaBatch))
	}
	raw, err := json.Marshal(controlplane.HeartbeatRequest{
		NodeID:              "n1",
		RangeTelemetry:      deltaBatch,
		RangeTelemetryDelta: isDelta,
	})
	if err != nil {
		t.Fatalf("json.Marshal steady-state delta: %v", err)
	}
	if len(raw) >= controlplane.MaxHeartbeatPayloadBytes {
		t.Fatalf("steady-state delta payload %d bytes >= %d limit", len(raw), controlplane.MaxHeartbeatPayloadBytes)
	}

	// Applying delta must preserve all 2,000 ranges in ClusterState.
	controlplane.ApplyRangeTelemetryToState(state, "n1", nil, deltaBatch, !isDelta)
	if len(state.RangeStats) != totalRanges {
		t.Fatalf("ClusterState lost idle ranges after delta: got %d, want %d", len(state.RangeStats), totalRanges)
	}
	if state.RangeStats[1].ReadQPS10s <= 0 {
		t.Fatalf("hot range 1 did not update in ClusterState: %+v", state.RangeStats[1])
	}

	// Worst-case storm: all 2,000 ranges mutate simultaneously; payload must still stay < 512 KiB.
	simNow = simNow.Add(2 * time.Second)
	for id := uint64(1); id <= totalRanges; id++ {
		collector.RecordWrite(id, "us-east-1", 1024, 900)
		collector.RecordRead(id, "eu-west-1", 400)
	}
	stormBatch, stormDelta := collector.BuildHeartbeatPayload(simNow)
	if !stormDelta {
		t.Fatalf("expected delta mode during 2,000-range storm")
	}
	stormRaw, err := json.Marshal(controlplane.HeartbeatRequest{
		NodeID:              "n1",
		RangeTelemetry:      stormBatch,
		RangeTelemetryDelta: stormDelta,
	})
	if err != nil {
		t.Fatalf("json.Marshal storm: %v", err)
	}
	if len(stormRaw) >= controlplane.MaxHeartbeatPayloadBytes {
		t.Fatalf("storm payload %d bytes >= %d limit", len(stormRaw), controlplane.MaxHeartbeatPayloadBytes)
	}
}

func TestRangeTelemetry_ConcurrentRecordSplitAndRollupRace(t *testing.T) {
	collector := node.NewRangeMetricsCollector(node.RangeMetricsConfig{})
	for id := uint64(1); id <= 16; id++ {
		collector.RegisterRange(id, fmt.Sprintf("p-%d", id), 1, 32<<20)
	}

	regions := []string{
		"us-east-1", "us-west-2", "eu-west-1", "eu-central-1",
		"ap-southeast-1", "ap-northeast-1", "sa-east-1", "ca-central-1",
		"me-south-1", "af-south-1",
	}

	var (
		wg       sync.WaitGroup
		stopOnce sync.Once
	)
	stop := make(chan struct{})
	closeStop := func() { stopOnce.Do(func() { close(stop) }) }
	defer closeStop()

	// 8 concurrent readers/writers hammering active ranges and overflowing region buckets.
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			i := 0
			for {
				select {
				case <-stop:
					return
				default:
				}
				rid := uint64((worker+i)%24) + 1
				reg := regions[(worker+i)%len(regions)]
				if i&1 == 0 {
					collector.RecordRead(rid, reg, 300)
				} else {
					collector.RecordWrite(rid, reg, 256, 700)
				}
				i++
			}
		}(g)
	}

	// Concurrent heartbeat rollups, size/epoch updates, and range splits.
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer closeStop()
		now := time.Now().UTC()
		for tick := 0; tick < 20; tick++ {
			now = now.Add(2 * time.Second)
			stats, _ := collector.BuildHeartbeatPayload(now)
			for _, rs := range stats {
				if err := rs.Validate(); err != nil {
					t.Errorf("invalid RangeLoadStats during concurrent rollup: %v (%+v)", err, rs)
					return
				}
			}
			collector.UpdateRangeSize(uint64(tick%16+1), uint64(64+tick)<<20)
			collector.UpdateRangeEpoch(uint64(tick%16+1), uint64(tick+2))
			if tick == 5 {
				collector.SplitRange(1, 17, 18, 10)
			}
			if tick == 10 {
				collector.SplitRange(2, 2, 19, 11)
			}
		}
	}()

	wg.Wait()
	if _, ok := collector.SnapshotRange(17); !ok {
		t.Fatalf("expected split child range 17 to exist")
	}
	if _, ok := collector.SnapshotRange(19); !ok {
		t.Fatalf("expected in-place split child range 19 to exist")
	}
}

func TestRangeTelemetry_WhitespaceOriginAndNonPositiveDeltaPreservation(t *testing.T) {
	simNow := time.Date(2026, 12, 25, 13, 0, 0, 0, time.UTC)
	collector := node.NewRangeMetricsCollector(node.RangeMetricsConfig{
		Clock: func() time.Time { return simNow },
	})
	collector.RegisterRange(1, "p1", 1, 16<<20)

	// (a) Whitespace-only and padded origin regions must normalize cleanly and never fail Validate().
	simNow = simNow.Add(10 * time.Second)
	for i := 0; i < 20; i++ {
		collector.RecordRead(1, "   ", 100)
		collector.RecordRead(1, "\t\n", 100)
		collector.RecordRead(1, " us-east-1 ", 100)
		collector.RecordWrite(1, "us-east-1", 64, 200)
		collector.RecordRead(1, " _other ", 100)
	}
	stats, _ := collector.BuildHeartbeatPayload(simNow)
	if len(stats) != 1 {
		t.Fatalf("expected 1 stat, got %d", len(stats))
	}
	if err := stats[0].Validate(); err != nil {
		t.Fatalf("Validate failed with whitespace/padded regions: %v (%+v)", err, stats[0])
	}
	if len(stats[0].OriginRegionQPS) != 2 {
		t.Fatalf("expected only us-east-1 and _other buckets, got %v", stats[0].OriginRegionQPS)
	}
	wantUSEast := controlplane.DecayEWMA(0, 40.0/10.0, 10*time.Second, controlplane.DefaultFastEWMAWindow)
	assertNear(t, "OriginRegionQPS[us-east-1]", stats[0].OriginRegionQPS["us-east-1"], wantUSEast, 1e-6)
	wantOther := controlplane.DecayEWMA(0, 20.0/10.0, 10*time.Second, controlplane.DefaultFastEWMAWindow)
	assertNear(t, "OriginRegionQPS[_other]", stats[0].OriginRegionQPS[controlplane.OriginRegionOther], wantOther, 1e-6)

	// (b) Ops recorded before a dt == 0 rollup and a backward NTP clock step (dt < 0)
	// MUST be preserved and accounted for on the next positive-dt rollup.
	prevRead10s := stats[0].ReadQPS10s
	for i := 0; i < 100; i++ {
		collector.RecordRead(1, "us-east-1", 500)
	}
	// Same-tick rollup (dt == 0) and backward clock step (dt == -5s).
	sameTick, _ := collector.BuildHeartbeatPayload(simNow)
	assertNear(t, "same-tick ReadQPS10s unchanged", sameTick[0].ReadQPS10s, prevRead10s, 1e-9)
	backward, _ := collector.BuildHeartbeatPayload(simNow.Add(-5 * time.Second))
	assertNear(t, "backward-clock ReadQPS10s unchanged", backward[0].ReadQPS10s, prevRead10s, 1e-9)

	// Next positive dt (+10s) must drain all 100 preserved reads!
	simNow = simNow.Add(10 * time.Second)
	nextStats, _ := collector.BuildHeartbeatPayload(simNow)
	wantNextRead10s := controlplane.DecayEWMA(prevRead10s, 100.0/10.0, 10*time.Second, controlplane.DefaultFastEWMAWindow)
	assertNear(t, "preserved ReadQPS10s after dt<=0", nextStats[0].ReadQPS10s, wantNextRead10s, 1e-6)

	// Custom small MaxPayloadBytes must be enforced even when rangeCount <= DeltaThreshold.
	smallCollector := node.NewRangeMetricsCollector(node.RangeMetricsConfig{
		DeltaThreshold:  500,
		MaxPayloadBytes: 1200,
		Clock:           func() time.Time { return simNow },
	})
	for id := uint64(1); id <= 10; id++ {
		smallCollector.RegisterRange(id, fmt.Sprintf("p-%d", id), 1, 8<<20)
	}
	batch, isDelta := smallCollector.BuildHeartbeatPayload(simNow.Add(2 * time.Second))
	if !isDelta {
		t.Fatalf("expected small MaxPayloadBytes to switch to bounded delta mode even for 10 ranges")
	}
	raw, err := json.Marshal(controlplane.HeartbeatRequest{
		NodeID:              "n1",
		RangeTelemetry:      batch,
		RangeTelemetryDelta: isDelta,
	})
	if err != nil {
		t.Fatalf("json.Marshal small payload: %v", err)
	}
	if len(raw) > 1200 {
		t.Fatalf("small MaxPayloadBytes violated: got %d bytes > 1200", len(raw))
	}
}

func BenchmarkRangeTelemetry_RecordOp(b *testing.B) {
	b.Run("Serial", func(b *testing.B) {
		collector := node.NewRangeMetricsCollector(node.RangeMetricsConfig{})
		collector.RegisterRange(1, "p1", 1, 64<<20)
		// Warm origin region slots once.
		collector.RecordRead(1, "us-east-1", 250)
		collector.RecordWrite(1, "us-west-2", 128, 600)

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if i&1 == 0 {
				collector.RecordRead(1, "us-east-1", 250)
			} else {
				collector.RecordWrite(1, "us-west-2", 128, 600)
			}
		}
	})

	b.Run("Parallel64_SingleHotRange", func(b *testing.B) {
		collector := node.NewRangeMetricsCollector(node.RangeMetricsConfig{})
		collector.RegisterRange(1, "p1", 1, 64<<20)
		collector.RecordRead(1, "us-east-1", 250)
		collector.RecordWrite(1, "us-west-2", 128, 600)

		p := runtime.GOMAXPROCS(0)
		par := 64 / p
		if par < 1 {
			par = 1
		}
		b.SetParallelism(par)
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			i := 0
			for pb.Next() {
				if i&1 == 0 {
					collector.RecordRead(1, "us-east-1", 250)
				} else {
					collector.RecordWrite(1, "us-west-2", 128, 600)
				}
				i++
			}
		})
	})

	b.Run("Parallel64_MultiRange", func(b *testing.B) {
		collector := node.NewRangeMetricsCollector(node.RangeMetricsConfig{})
		const numRanges = 64
		for id := uint64(1); id <= numRanges; id++ {
			collector.RegisterRange(id, "p1", 1, 64<<20)
			collector.RecordRead(id, "us-east-1", 250)
			collector.RecordWrite(id, "us-west-2", 128, 600)
		}

		p := runtime.GOMAXPROCS(0)
		par := 64 / p
		if par < 1 {
			par = 1
		}
		b.SetParallelism(par)
		var workerSeq atomic.Uint64
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			rid := (workerSeq.Add(1)-1)%numRanges + 1
			i := 0
			for pb.Next() {
				if i&1 == 0 {
					collector.RecordRead(rid, "us-east-1", 250)
				} else {
					collector.RecordWrite(rid, "us-west-2", 128, 600)
				}
				i++
			}
		})
	})
}

func BenchmarkHeartbeatEncode_2000Ranges(b *testing.B) {
	simNow := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	collector := node.NewRangeMetricsCollector(node.RangeMetricsConfig{})

	const (
		totalRanges = 2000
		hotRanges   = 50
	)
	for id := uint64(1); id <= totalRanges; id++ {
		collector.RegisterRange(id, "", 1, 64<<20)
	}
	// Complete initial baseline sync so benchmark measures steady-state 2,000-range heartbeat encoding.
	for tick := 0; tick < 10; tick++ {
		simNow = simNow.Add(2 * time.Second)
		batch, _ := collector.BuildHeartbeatPayload(simNow)
		if len(batch) == 0 {
			break
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	var totalBytes int64
	for i := 0; i < b.N; i++ {
		simNow = simNow.Add(2 * time.Second)
		// Simulate 50 hot ranges with varying traffic each heartbeat interval.
		ops := 50 + (i%10)*25
		for id := uint64(1); id <= hotRanges; id++ {
			for k := 0; k < ops; k++ {
				collector.RecordRead(id, "us-east-1", 400)
			}
			collector.RecordWrite(id, "us-west-2", 4096, 1200)
		}
		stats, isDelta := collector.BuildHeartbeatPayload(simNow)
		raw, err := json.Marshal(controlplane.HeartbeatRequest{
			NodeID:              "n-bench-1",
			RangeTelemetry:      stats,
			RangeTelemetryDelta: isDelta,
		})
		if err != nil {
			b.Fatalf("json.Marshal: %v", err)
		}
		if len(raw) >= controlplane.MaxHeartbeatPayloadBytes {
			b.Fatalf("payload %d bytes exceeded %d limit", len(raw), controlplane.MaxHeartbeatPayloadBytes)
		}
		totalBytes += int64(len(raw))
	}
	b.ReportMetric(float64(totalBytes)/float64(b.N), "payload_bytes/op")
}

func assertNear(t *testing.T, label string, got, want, tol float64) {
	t.Helper()
	if math.Abs(got-want) > tol {
		t.Fatalf("%s = %.10f, want %.10f (diff %.10g > tol %.10g)", label, got, want, math.Abs(got-want), tol)
	}
}

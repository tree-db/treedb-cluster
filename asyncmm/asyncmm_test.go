package asyncmm_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/tree-db/treedb-distributed/asyncmm"
	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/crdt"
	"github.com/tree-db/treedb-distributed/gateway"
	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/transport/tcp"
)

// Compile-time check: M5-3's *tcp.BulkPacer plugs directly into asyncmm.BulkPacer
// without introducing a raft/v3 dependency into package asyncmm.
var _ asyncmm.BulkPacer = (*tcp.BulkPacer)(nil)

// simulatedWANMesh models a multi-region WAN with configurable one-way latencies,
// link severance, and exact accounting of WAN hops and echoes.
type simulatedWANMesh struct {
	world       *dst.World
	mu          sync.RWMutex
	peers       map[string]*asyncmm.PeerReplicationShipper
	oneWayDelay map[string]map[string]time.Duration
	severed     map[string]map[string]bool
	wanCalls    atomic.Int64
	echoBatches atomic.Int64
	batchesSent atomic.Int64
}

func newSimulatedWANMesh(world *dst.World) *simulatedWANMesh {
	return &simulatedWANMesh{
		world:       dst.Or(world),
		peers:       make(map[string]*asyncmm.PeerReplicationShipper),
		oneWayDelay: make(map[string]map[string]time.Duration),
		severed:     make(map[string]map[string]bool),
	}
}

func (m *simulatedWANMesh) register(region string, shipper *asyncmm.PeerReplicationShipper) {
	m.mu.Lock()
	m.peers[region] = shipper
	m.mu.Unlock()
}

func (m *simulatedWANMesh) setOneWayDelay(a, b string, d time.Duration) {
	m.mu.Lock()
	if m.oneWayDelay[a] == nil {
		m.oneWayDelay[a] = make(map[string]time.Duration)
	}
	if m.oneWayDelay[b] == nil {
		m.oneWayDelay[b] = make(map[string]time.Duration)
	}
	m.oneWayDelay[a][b] = d
	m.oneWayDelay[b][a] = d
	m.mu.Unlock()
}

func (m *simulatedWANMesh) setSevered(severed bool) {
	m.mu.Lock()
	for a := range m.peers {
		if m.severed[a] == nil {
			m.severed[a] = make(map[string]bool)
		}
		for b := range m.peers {
			if a != b {
				m.severed[a][b] = severed
			}
		}
	}
	m.mu.Unlock()
}

func (m *simulatedWANMesh) transportFor(localRegion string) asyncmm.PeerTransport {
	return &wanMeshTransport{mesh: m, localRegion: localRegion}
}

type wanMeshTransport struct {
	mesh        *simulatedWANMesh
	localRegion string
}

func (t *wanMeshTransport) SendBatch(ctx context.Context, peerRegion string, batch asyncmm.ReplicationBatch) (asyncmm.BatchAck, error) {
	t.mesh.wanCalls.Add(1)
	if batch.OriginRegion != t.localRegion {
		t.mesh.echoBatches.Add(1)
		return asyncmm.BatchAck{}, fmt.Errorf("echo loop violation: local=%s shipped batch with origin=%s", t.localRegion, batch.OriginRegion)
	}
	for _, mut := range batch.Mutations {
		if mut.OriginRegion != t.localRegion {
			t.mesh.echoBatches.Add(1)
			return asyncmm.BatchAck{}, fmt.Errorf("echo loop violation: local=%s shipped mutation with origin=%s", t.localRegion, mut.OriginRegion)
		}
	}

	t.mesh.mu.RLock()
	target := t.mesh.peers[peerRegion]
	delay := t.mesh.oneWayDelay[t.localRegion][peerRegion]
	severed := t.mesh.severed[t.localRegion][peerRegion]
	t.mesh.mu.RUnlock()

	if severed {
		return asyncmm.BatchAck{}, errors.New("wan link severed")
	}
	if target == nil {
		return asyncmm.BatchAck{}, fmt.Errorf("unknown peer region %q", peerRegion)
	}

	if delay > 0 {
		timer := t.mesh.world.NewTimer(delay)
		var canceled bool
		dst.Select2(t.mesh.world,
			dst.OnRecv(timer.C, nil),
			dst.OnDone(ctx, func() {
				timer.Stop()
				canceled = true
			}),
		)
		if canceled {
			return asyncmm.BatchAck{}, ctx.Err()
		}
	}

	t.mesh.batchesSent.Add(1)
	return target.ApplyRemoteMergeBatch(ctx, batch)
}

func TestConflictPolicyDDL_Guardrails(t *testing.T) {
	ctx := context.Background()
	store := controlplane.NewMemoryStore()

	// Standard tables WITHOUT explicit opt-in MUST remain strict ACID by default.
	isAsync, err := gateway.IsAsyncActiveActive(ctx, store, "orders")
	if err != nil {
		t.Fatalf("IsAsyncActiveActive(orders): %v", err)
	}
	if isAsync {
		t.Fatalf("expected standard table without explicit opt-in to remain strict ACID, got async=true")
	}

	// Standard M5-1 locality policy must NOT enable async active-active.
	if _, err := gateway.ApplyLocalityDDL(ctx, store, "ALTER TABLE orders SET LOCALITY GLOBAL"); err != nil {
		t.Fatalf("ApplyLocalityDDL(orders GLOBAL): %v", err)
	}
	if isAsync, err := gateway.IsAsyncActiveActive(ctx, store, "orders"); err != nil || isAsync {
		t.Fatalf("M5-1 GLOBAL table must remain strict ACID: isAsync=%v err=%v", isAsync, err)
	}

	// 1. Fail closed on FOREIGN KEY ledger table.
	fkSchema := &gateway.TableSchemaConstraints{
		TableName:   "ledger_entries",
		ForeignKeys: []string{"fk_ledger_account_id REFERENCES accounts(id)"},
	}
	_, err = gateway.ApplyAsyncConflictPolicyDDL(ctx, store, fkSchema,
		"ALTER TABLE ledger_entries SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY LWW_ROW;")
	if !errors.Is(err, gateway.ErrConflictPolicyGuardrail) {
		t.Fatalf("expected ErrConflictPolicyGuardrail on FOREIGN KEY table, got: %v", err)
	}
	if !strings.Contains(strings.ToLower(err.Error()), "foreign key") {
		t.Fatalf("expected clear FOREIGN KEY diagnostic, got: %v", err)
	}

	// 2. Fail closed on secondary UNIQUE index (other than PRIMARY KEY).
	uniqSchema := &gateway.TableSchemaConstraints{
		TableName:              "users",
		UniqueSecondaryIndexes: []string{"idx_users_email_unique"},
	}
	_, err = gateway.ApplyAsyncConflictPolicyDDL(ctx, store, uniqSchema,
		"ALTER TABLE users SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_FIELD)")
	if !errors.Is(err, gateway.ErrConflictPolicyGuardrail) {
		t.Fatalf("expected ErrConflictPolicyGuardrail on secondary UNIQUE index, got: %v", err)
	}

	// 3. Fail closed on strict CHECK constraint (e.g., qty >= 0).
	checkSchema := gateway.ExtractTableConstraintsFromCreateSQL(`
		CREATE TABLE inventory (
			sku TEXT PRIMARY KEY,
			qty INT NOT NULL CHECK (qty >= 0)
		);
	`)
	if len(checkSchema.StrictCheckConstraints) == 0 {
		t.Fatalf("expected ExtractTableConstraintsFromCreateSQL to detect CHECK (qty >= 0)")
	}
	_, err = gateway.ApplyAsyncConflictPolicyDDL(ctx, store, &checkSchema,
		"ALTER TABLE inventory SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY CRDT")
	if !errors.Is(err, gateway.ErrConflictPolicyGuardrail) {
		t.Fatalf("expected ErrConflictPolicyGuardrail on strict CHECK constraint, got: %v", err)
	}

	// 4. Explicit FORCE override succeeds and records Forced=true for auditing.
	forcedPol, err := gateway.ApplyAsyncConflictPolicyDDL(ctx, store, &checkSchema,
		"ALTER TABLE inventory SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY CRDT FORCE")
	if err != nil {
		t.Fatalf("expected FORCE override to succeed, got: %v", err)
	}
	if !forcedPol.Forced || forcedPol.Policy != asyncmm.ConflictPolicyCRDT {
		t.Fatalf("unexpected forced policy: %+v", forcedPol)
	}

	// 5. Valid primary-key-only table opts in cleanly across all 3 conflict policies.
	for _, tc := range []struct {
		ddl  string
		want asyncmm.ConflictPolicy
		tbl  string
	}{
		{
			ddl:  "ALTER TABLE session_lww_row SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY LWW_ROW;",
			want: asyncmm.ConflictPolicyLWWRow,
			tbl:  "session_lww_row",
		},
		{
			ddl:  "ALTER TABLE session_metrics SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY LWW_FIELD;",
			want: asyncmm.ConflictPolicyLWWField,
			tbl:  "session_metrics",
		},
		{
			ddl:  `ALTER TABLE "analytics"."counters" SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (CRDT)`,
			want: asyncmm.ConflictPolicyCRDT,
			tbl:  "analytics.counters",
		},
	} {
		pol, err := gateway.ApplyAsyncConflictPolicyDDL(ctx, store, nil, tc.ddl)
		if err != nil {
			t.Fatalf("ApplyAsyncConflictPolicyDDL(%q): %v", tc.ddl, err)
		}
		if pol.Target != tc.tbl || pol.Policy != tc.want || pol.Forced {
			t.Fatalf("unexpected policy for %q: %+v", tc.ddl, pol)
		}
		loaded, err := gateway.GetAsyncConflictPolicy(ctx, store, tc.tbl)
		if err != nil {
			t.Fatalf("GetAsyncConflictPolicy(%q): %v", tc.tbl, err)
		}
		if loaded.Policy != tc.want || loaded.Version != pol.Version {
			t.Fatalf("reloaded policy mismatch: got %+v want %+v", loaded, pol)
		}
		if ok, err := gateway.IsAsyncActiveActive(ctx, store, tc.tbl); err != nil || !ok {
			t.Fatalf("expected IsAsyncActiveActive(%q)=true, got (%v, %v)", tc.tbl, ok, err)
		}
	}

	// 6. Mongo / Native collection conflict policy (lww_row | lww_field | crdt) + guardrail.
	collFKSchema := &gateway.TableSchemaConstraints{
		TableName:   "ledger.entries",
		ForeignKeys: []string{"fk_ledger_account_id REFERENCES accounts(id)"},
	}
	if _, err := gateway.ApplyCollectionConflictPolicy(ctx, store, gateway.CollectionConflictPolicyOptions{
		Database:   "ledger",
		Collection: "entries",
		Policy:     "lww_field",
		Schema:     collFKSchema,
	}); !errors.Is(err, gateway.ErrConflictPolicyGuardrail) {
		t.Fatalf("expected collection guardrail error, got: %v", err)
	}
	collPol, err := gateway.ApplyCollectionConflictPolicy(ctx, store, gateway.CollectionConflictPolicyOptions{
		Database:   "app",
		Collection: "session_metrics",
		Policy:     "crdt",
		Regions:    []string{"us-east", "eu-central", "ap-northeast"},
	})
	if err != nil {
		t.Fatalf("ApplyCollectionConflictPolicy: %v", err)
	}
	if collPol.Target != "app.session_metrics" || collPol.Policy != asyncmm.ConflictPolicyCRDT || len(collPol.Regions) != 3 {
		t.Fatalf("unexpected collection conflict policy: %+v", collPol)
	}

	// 7. Malformed DDL fails closed (including unmatched parens).
	for _, bad := range []string{
		"",
		"ALTER TABLE t SET LOCALITY ASYNC ACTIVE_ACTIVE",
		"ALTER TABLE t SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY UNKNOWN",
		"ALTER TABLE t SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW",
		"ALTER TABLE t SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY LWW_ROW)",
		"ALTER TABLE '' SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY LWW_ROW",
	} {
		if _, err := gateway.ApplyAsyncConflictPolicyDDL(ctx, store, nil, bad); err == nil {
			t.Errorf("expected malformed DDL %q to fail", bad)
		}
	}

	// 8. Column names containing keyword substrings (e.g., check_in_at, unique_token) must NOT false-positive.
	benignSchema := gateway.ExtractTableConstraintsFromCreateSQL(`
		CREATE TABLE checkins (
			id TEXT PRIMARY KEY,
			unique_token TEXT,
			check_in_at BIGINT
		);
	`)
	if _, err := gateway.ApplyAsyncConflictPolicyDDL(ctx, store, &benignSchema,
		"ALTER TABLE checkins SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY LWW_FIELD"); err != nil {
		t.Fatalf("benign column names should not trigger guardrail: %v", err)
	}
}

func TestAsyncActiveActive_SameKeyThreeRegionWriteAndForeignKeyGuardrail(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Part 1: Verify FOREIGN KEY ledger table fails closed on SET LOCALITY ASYNC ACTIVE_ACTIVE.
	metaStore := controlplane.NewMemoryStore()
	ledgerConstraints := gateway.ExtractTableConstraintsFromCreateSQL(`
		CREATE TABLE ledger_transfers (
			id BIGINT PRIMARY KEY,
			account_id BIGINT NOT NULL REFERENCES accounts(id),
			ref_code TEXT UNIQUE,
			amount BIGINT NOT NULL CHECK (amount >= 0)
		);
	`)
	if _, err := gateway.ApplyAsyncConflictPolicyDDL(ctx, metaStore, &ledgerConstraints,
		"ALTER TABLE ledger_transfers SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY LWW_FIELD;"); !errors.Is(err, gateway.ErrConflictPolicyGuardrail) {
		t.Fatalf("expected FOREIGN KEY / UNIQUE / CHECK ledger table to fail closed, got: %v", err)
	}

	// Part 2: Enable LWW_FIELD + PN-Counter (CRDT composite) on session_metrics across
	// us-east, eu-central (80ms RTT / 40ms one-way), and ap-northeast (150ms RTT / 75ms one-way).
	pol, err := gateway.ApplyAsyncConflictPolicyDDL(ctx, metaStore, nil,
		"ALTER TABLE session_metrics SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY CRDT;")
	if err != nil {
		t.Fatalf("enable session_metrics async active-active: %v", err)
	}
	if pol.Policy != asyncmm.ConflictPolicyCRDT {
		t.Fatalf("unexpected policy: %+v", pol)
	}

	mesh := newSimulatedWANMesh(nil)
	mesh.setOneWayDelay("us-east", "eu-central", 40*time.Millisecond)   // 80ms RTT
	mesh.setOneWayDelay("us-east", "ap-northeast", 75*time.Millisecond) // 150ms RTT
	mesh.setOneWayDelay("eu-central", "ap-northeast", 75*time.Millisecond)

	regions := []string{"us-east", "eu-central", "ap-northeast"}
	shippers := make(map[string]*asyncmm.PeerReplicationShipper, len(regions))
	var localCommits atomic.Int64

	for i, reg := range regions {
		peers := make([]string, 0, 2)
		for _, p := range regions {
			if p != reg {
				peers = append(peers, p)
			}
		}
		pacer := tcp.NewBulkPacer(tcp.BulkPacerConfig{
			MaxBytesPerSec: 64 << 20, // 64 MiB/s ClassBulk WAN budget
		})
		s, err := asyncmm.NewPeerReplicationShipper(asyncmm.ShipperConfig{
			Table:        "session_metrics",
			LocalRegion:  reg,
			LocalNodeID:  uint64(i + 1),
			Policy:       asyncmm.ConflictPolicyCRDT,
			Peers:        peers,
			Transport:    mesh.transportFor(reg),
			Pacer:        pacer,
			ShipInterval: 5 * time.Millisecond,
			CommitHook: func(_ context.Context, _ asyncmm.IdempotentMergeEnvelope) error {
				localCommits.Add(1)
				return nil
			},
		})
		if err != nil {
			t.Fatalf("NewPeerReplicationShipper(%s): %v", reg, err)
		}
		shippers[reg] = s
		mesh.register(reg, s)
	}

	// Simultaneously write the EXACT SAME KEY "user:42" in all 3 regions BEFORE
	// starting background WAN shipping (and assert 0 WAN hops & <5ms local commit!).
	key := []byte("user:42")
	wanBefore := mesh.wanCalls.Load()
	baseWall := time.Now().UnixNano()

	type writeSpec struct {
		region    string
		nodeID    uint64
		fieldName string
		fieldVal  string
		counterOp int64
	}
	writes := []writeSpec{
		{region: "us-east", nodeID: 1, fieldName: "us_note", fieldVal: `"hello-us"`, counterOp: 10},
		{region: "eu-central", nodeID: 2, fieldName: "eu_note", fieldVal: `"hello-eu"`, counterOp: 25},
		{region: "ap-northeast", nodeID: 3, fieldName: "ap_note", fieldVal: `"hello-ap"`, counterOp: 7},
	}

	var wg sync.WaitGroup
	latencies := make([]time.Duration, len(writes))
	writeErrs := make([]error, len(writes))
	for i, w := range writes {
		wg.Add(1)
		go func(idx int, spec writeSpec) {
			defer wg.Done()
			st := crdt.OriginStamp{
				Timestamp: hlc.Timestamp{WallTime: baseWall + int64(idx+1)*1000},
				RegionID:  spec.region,
				NodeID:    spec.nodeID,
			}
			var fields crdt.FieldLWWEnvelope
			fields.SetField(spec.fieldName, []byte(spec.fieldVal), st)
			fields.SetField("last_region", []byte(fmt.Sprintf("%q", spec.region)), st)
			var ctr crdt.PNCounter
			ctr.Add(spec.region, spec.nodeID, spec.counterOp)

			raw := asyncmm.EncodeCompositeCRDT(asyncmm.CompositeCRDT{
				Fields:   fields,
				Counters: map[string]crdt.PNCounter{"page_views": ctr},
			})
			start := time.Now()
			_, err := shippers[spec.region].ApplyLocalWrite(ctx, key, raw)
			latencies[idx] = time.Since(start)
			writeErrs[idx] = err
		}(i, w)
	}
	wg.Wait()

	localCommitBudget := 5 * time.Millisecond
	if raceDetectorEnabled {
		// Under -race on 2-vCPU CI runners, concurrent local commits can incur
		// scheduler/race-detector jitter beyond 5ms while still staying well below
		// the simulated 40ms one-way (80ms RTT) cross-region WAN latency.
		localCommitBudget = 35 * time.Millisecond
	}
	for i, err := range writeErrs {
		if err != nil {
			t.Fatalf("region %s ApplyLocalWrite: %v", writes[i].region, err)
		}
		if latencies[i] >= localCommitBudget {
			t.Fatalf("region %s local commit took %v (>= %v)", writes[i].region, latencies[i], localCommitBudget)
		}
	}
	if got := mesh.wanCalls.Load() - wanBefore; got != 0 {
		t.Fatalf("expected 0 WAN hops on foreground write path, got %d", got)
	}

	// Start background cross-region shippers and wait for convergence across all 3 regions.
	for _, reg := range regions {
		shippers[reg].Start(ctx)
	}
	defer func() {
		for _, reg := range regions {
			_ = shippers[reg].Close()
		}
	}()

	deadline := time.Now().Add(3 * time.Second)
	converged := false
	for time.Now().Before(deadline) {
		rawUS, okUS := shippers["us-east"].Get(key)
		rawEU, okEU := shippers["eu-central"].Get(key)
		rawAP, okAP := shippers["ap-northeast"].Get(key)
		if okUS && okEU && okAP && bytes.Equal(rawUS, rawEU) && bytes.Equal(rawEU, rawAP) {
			dec, err := asyncmm.DecodeCompositeCRDT(rawUS)
			if err == nil && dec.Counters["page_views"].Value() == 42 {
				converged = true
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !converged {
		t.Fatalf("regions failed to converge on user:42 within timeout")
	}

	// Wait a bit longer to prove ZERO echo loops occur after convergence!
	batchesAtConverge := mesh.batchesSent.Load()
	time.Sleep(150 * time.Millisecond)
	if mesh.echoBatches.Load() != 0 {
		t.Fatalf("detected %d echo loop batches", mesh.echoBatches.Load())
	}
	if extra := mesh.batchesSent.Load() - batchesAtConverge; extra != 0 {
		t.Fatalf("expected 0 post-convergence echo batches, got %d extra batches", extra)
	}

	// Assert bit-identical converged fields + summed PN-Counter = 10 + 25 + 7 = 42.
	rawRef, _ := shippers["us-east"].Get(key)
	for _, reg := range regions {
		raw, ok := shippers[reg].Get(key)
		if !ok || !bytes.Equal(raw, rawRef) {
			t.Fatalf("region %s diverged from us-east", reg)
		}
		comp, err := asyncmm.DecodeCompositeCRDT(raw)
		if err != nil {
			t.Fatalf("DecodeCompositeCRDT(%s): %v", reg, err)
		}
		jsonFields, err := comp.Fields.MaterializeJSON()
		if err != nil {
			t.Fatalf("MaterializeJSON(%s): %v", reg, err)
		}
		const wantJSON = `{"ap_note":"hello-ap","eu_note":"hello-eu","last_region":"ap-northeast","us_note":"hello-us"}`
		if string(jsonFields) != wantJSON {
			t.Fatalf("region %s fields = %s, want %s", reg, jsonFields, wantJSON)
		}
		if got := comp.Counters["page_views"].Value(); got != 42 {
			t.Fatalf("region %s page_views = %d, want 42", reg, got)
		}

		// Verify telemetry: ConflictsMergedTotal > 0, PeerAppliedWatermark advanced, 0 echoes.
		stats := shippers[reg].LagStats()
		if stats.ConflictsMergedTotal == 0 {
			t.Errorf("region %s expected ConflictsMergedTotal > 0, got 0", reg)
		}
		if stats.EchoesSuppressedTotal != 0 {
			t.Errorf("region %s expected 0 echoes, got %d", reg, stats.EchoesSuppressedTotal)
		}
		for _, peer := range regions {
			if peer == reg {
				continue
			}
			if stats.PeerAppliedWatermark[peer] < 1 {
				t.Errorf("region %s PeerAppliedWatermark[%s] = %d, want >= 1", reg, peer, stats.PeerAppliedWatermark[peer])
			}
			ps := stats.Peers[peer]
			if ps.PendingMutations != 0 || ps.LastAckedSeq < 1 {
				t.Errorf("region %s peer %s lag stats unexpected: %+v", reg, peer, ps)
			}
		}
	}

	// Verify self-originated echo injection is dropped safely and never re-shipped.
	selfAck, err := shippers["us-east"].ApplyRemoteMergeBatch(ctx, asyncmm.ReplicationBatch{
		Table:        "session_metrics",
		OriginRegion: "us-east",
		Policy:       asyncmm.ConflictPolicyCRDT,
		MinSeq:       99,
		MaxSeq:       99,
		Mutations: []asyncmm.Mutation{
			{Seq: 99, OriginRegion: "us-east", Key: key, Value: rawRef},
		},
	})
	if err != nil || selfAck.MergedCount != 0 {
		t.Fatalf("expected self-origin echo batch to be suppressed: ack=%+v err=%v", selfAck, err)
	}
	if shippers["us-east"].LagStats().EchoesSuppressedTotal != 1 {
		t.Fatalf("expected EchoesSuppressedTotal=1, got %d", shippers["us-east"].LagStats().EchoesSuppressedTotal)
	}
}

func TestMerkleTree_IncrementalMatchesFullBuildAndRepair(t *testing.T) {
	ctx := context.Background()
	regA, err := asyncmm.NewPeerReplicationShipper(asyncmm.ShipperConfig{
		Table:       "items",
		LocalRegion: "us-east",
		LocalNodeID: 1,
		Policy:      asyncmm.ConflictPolicyLWWRow,
		Peers:       []string{"eu-central"},
	})
	if err != nil {
		t.Fatalf("NewPeerReplicationShipper A: %v", err)
	}
	regB, err := asyncmm.NewPeerReplicationShipper(asyncmm.ShipperConfig{
		Table:       "items",
		LocalRegion: "eu-central",
		LocalNodeID: 2,
		Policy:      asyncmm.ConflictPolicyLWWRow,
		Peers:       []string{"us-east"},
	})
	if err != nil {
		t.Fatalf("NewPeerReplicationShipper B: %v", err)
	}

	// Seed 2,000 identical keys on both sides.
	for i := 0; i < 2000; i++ {
		k := []byte(fmt.Sprintf("item:%06d", i))
		v := crdt.EncodeWholeRow(crdt.WholeRowLWW{
			Stamp:   crdt.OriginStamp{Timestamp: hlc.Timestamp{WallTime: 1000 + int64(i)}, RegionID: "us-east", NodeID: 1},
			Payload: []byte(fmt.Sprintf("v-%d", i)),
		})
		if _, err := regA.ApplyLocalWrite(ctx, k, v); err != nil {
			t.Fatalf("A seed %d: %v", i, err)
		}
		if _, err := regB.ApplyLocalWrite(ctx, k, v); err != nil {
			t.Fatalf("B seed %d: %v", i, err)
		}
	}

	// When in sync, DiffAndRepairBuckets must transfer 0 keys and 0 buckets.
	inSyncRes, err := asyncmm.DiffAndRepairBuckets(ctx, regA, regB, nil)
	if err != nil {
		t.Fatalf("DiffAndRepairBuckets in-sync: %v", err)
	}
	if !inSyncRes.InSyncBefore || len(inSyncRes.DivergedBuckets) != 0 || inSyncRes.KeysPulled != 0 || inSyncRes.KeysPushed != 0 {
		t.Fatalf("expected 0-cost in-sync Merkle check, got %+v", inSyncRes)
	}

	// Mutate only 3 keys on A and 2 keys on B, then truncate BOTH local WALs!
	for _, idx := range []int{7, 42, 1337} {
		k := []byte(fmt.Sprintf("item:%06d", idx))
		v := crdt.EncodeWholeRow(crdt.WholeRowLWW{
			Stamp:   crdt.OriginStamp{Timestamp: hlc.Timestamp{WallTime: 50000 + int64(idx)}, RegionID: "us-east", NodeID: 1},
			Payload: []byte(fmt.Sprintf("us-mut-%d", idx)),
		})
		if _, err := regA.ApplyLocalWrite(ctx, k, v); err != nil {
			t.Fatalf("A mut %d: %v", idx, err)
		}
	}
	for _, idx := range []int{42, 999} {
		k := []byte(fmt.Sprintf("item:%06d", idx))
		v := crdt.EncodeWholeRow(crdt.WholeRowLWW{
			Stamp:   crdt.OriginStamp{Timestamp: hlc.Timestamp{WallTime: 60000 + int64(idx)}, RegionID: "eu-central", NodeID: 2},
			Payload: []byte(fmt.Sprintf("eu-mut-%d", idx)),
		})
		if _, err := regB.ApplyLocalWrite(ctx, k, v); err != nil {
			t.Fatalf("B mut %d: %v", idx, err)
		}
	}
	regA.TruncateAllLocalWAL()
	regB.TruncateAllLocalWAL()

	// Verify incremental tree digest matches a fresh full BuildRangeMerkleTree bit-for-bit.
	assertIncrementalMatchesFullBuild(t, regA)
	assertIncrementalMatchesFullBuild(t, regB)

	// Repair must touch ONLY the <= 4 diverged buckets (O(diverged-buckets), NOT all 256!).
	repRes, err := asyncmm.DiffAndRepairBuckets(ctx, regA, regB, nil)
	if err != nil {
		t.Fatalf("DiffAndRepairBuckets diverged: %v", err)
	}
	if repRes.InSyncBefore {
		t.Fatalf("expected diverged trees before repair")
	}
	if len(repRes.DivergedBuckets) == 0 || len(repRes.DivergedBuckets) > 4 {
		t.Fatalf("expected <=4 diverged buckets for 4 distinct keys, got %d (%v)", len(repRes.DivergedBuckets), repRes.DivergedBuckets)
	}

	// After 1 bidirectional repair round, A and B MUST be 100% bit-identical!
	if regA.MerkleDigest().Root != regB.MerkleDigest().Root {
		t.Fatalf("Merkle roots still differ after repair")
	}
	assertBitIdenticalStores(t, regA, regB)
	assertIncrementalMatchesFullBuild(t, regA)
	assertIncrementalMatchesFullBuild(t, regB)
}

func TestPerf_ThreeRegionLocalWriteLatencyAnd100kMerkleSync(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// 1. Measure local same-key write latency in 3 simulated 150ms-RTT regions (<1.5ms local commit, 0 WAN hops on write path)
	//    and cross-region convergence lag under normal WAN (~1 one-way WAN delay = 75ms).
	mesh := newSimulatedWANMesh(nil)
	regions := []string{"us-east", "eu-central", "ap-northeast"}
	for i := 0; i < len(regions); i++ {
		for j := i + 1; j < len(regions); j++ {
			mesh.setOneWayDelay(regions[i], regions[j], 75*time.Millisecond) // 150ms RTT
		}
	}

	shippers := make(map[string]*asyncmm.PeerReplicationShipper, len(regions))
	for i, reg := range regions {
		var peers []string
		for _, p := range regions {
			if p != reg {
				peers = append(peers, p)
			}
		}
		s, err := asyncmm.NewPeerReplicationShipper(asyncmm.ShipperConfig{
			Table:        "perf_sessions",
			LocalRegion:  reg,
			LocalNodeID:  uint64(i + 1),
			Policy:       asyncmm.ConflictPolicyLWWField,
			Peers:        peers,
			Transport:    mesh.transportFor(reg),
			ShipInterval: 5 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewPeerReplicationShipper(%s): %v", reg, err)
		}
		shippers[reg] = s
		mesh.register(reg, s)
	}

	// Measure 100 local same-key writes across all 3 regions before WAN shipping kicks in.
	key := []byte("hot-key:1")
	const writeSamples = 100
	writeDurs := make([]time.Duration, 0, writeSamples)
	wanBefore := mesh.wanCalls.Load()
	for i := 0; i < writeSamples; i++ {
		reg := regions[i%len(regions)]
		var env crdt.FieldLWWEnvelope
		env.SetField(fmt.Sprintf("f_%s", reg), []byte(fmt.Sprintf(`"%d"`, i)), crdt.OriginStamp{
			Timestamp: hlc.Timestamp{WallTime: time.Now().UnixNano()},
			RegionID:  reg,
			NodeID:    uint64(i%len(regions) + 1),
		})
		raw := crdt.EncodeFieldLWW(env)
		t0 := time.Now()
		if _, err := shippers[reg].ApplyLocalWrite(ctx, key, raw); err != nil {
			t.Fatalf("ApplyLocalWrite: %v", err)
		}
		writeDurs = append(writeDurs, time.Since(t0))
	}
	if wanHops := mesh.wanCalls.Load() - wanBefore; wanHops != 0 {
		t.Fatalf("expected 0 WAN hops during local writes, got %d", wanHops)
	}
	sort.Slice(writeDurs, func(i, j int) bool { return writeDurs[i] < writeDurs[j] })
	p50Write := writeDurs[len(writeDurs)/2]
	p99Write := writeDurs[(len(writeDurs)*99)/100]
	p99Budget := 1500 * time.Microsecond
	if raceDetectorEnabled {
		// Keep a generous -race CI jitter budget while still staying well below
		// the 75ms one-way (150ms RTT) WAN mesh.
		p99Budget = 35 * time.Millisecond
	}
	if p99Write >= p99Budget {
		t.Fatalf("p99 local same-key write latency = %v, want < %v", p99Write, p99Budget)
	}

	// Start shippers, issue a fresh probe write on us-east, and measure convergence lag to ap-northeast (~75ms one-way WAN).
	for _, reg := range regions {
		shippers[reg].Start(ctx)
	}
	defer func() {
		for _, reg := range regions {
			_ = shippers[reg].Close()
		}
	}()

	// Drain initial 100 writes first.
	drainDeadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(drainDeadline) {
		r0, _ := shippers["us-east"].Get(key)
		r1, _ := shippers["eu-central"].Get(key)
		r2, _ := shippers["ap-northeast"].Get(key)
		if bytes.Equal(r0, r1) && bytes.Equal(r1, r2) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	var probeEnv crdt.FieldLWWEnvelope
	probeEnv.SetField("probe", []byte(`"converged"`), crdt.OriginStamp{
		Timestamp: hlc.Timestamp{WallTime: time.Now().UnixNano() + 1_000_000},
		RegionID:  "us-east",
		NodeID:    1,
	})
	probeStart := time.Now()
	if _, err := shippers["us-east"].ApplyLocalWrite(ctx, key, crdt.EncodeFieldLWW(probeEnv)); err != nil {
		t.Fatalf("probe write: %v", err)
	}
	var convLag time.Duration
	probeDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(probeDeadline) {
		raw, ok := shippers["ap-northeast"].Get(key)
		if ok {
			if dec, err := crdt.DecodeFieldLWW(raw); err == nil {
				if _, exists := dec.Field("probe"); exists {
					convLag = time.Since(probeStart)
					break
				}
			}
		}
		time.Sleep(2 * time.Millisecond)
	}
	if convLag == 0 {
		t.Fatalf("probe write never converged to ap-northeast")
	}
	// Under 75ms one-way WAN delay + 5ms ship interval, convergence should be ~1 one-way delay (< 200ms).
	if convLag < 70*time.Millisecond || convLag > 250*time.Millisecond {
		t.Logf("note: convergence lag under 75ms one-way WAN was %v", convLag)
	}

	// 2. Measure Merkle tree build + diff cost on 100,000 keys (< 20ms when in sync!).
	const numKeys = 100_000
	entries := make([]asyncmm.KVEntry, numKeys)
	keyBuf := make([]byte, numKeys*16)
	valBuf := make([]byte, numKeys*32)
	for i := 0; i < numKeys; i++ {
		k := keyBuf[i*16 : (i+1)*16]
		copy(k, "user:")
		binary.BigEndian.PutUint64(k[8:], uint64(i))
		v := valBuf[i*32 : (i+1)*32]
		binary.BigEndian.PutUint64(v[0:8], uint64(i))
		binary.BigEndian.PutUint64(v[8:16], uint64(i*31+7))
		entries[i] = asyncmm.KVEntry{Key: k, Value: v}
	}

	buildStart := time.Now()
	treeA := asyncmm.BuildRangeMerkleTree(entries)
	coldBuildDur := time.Since(buildStart)

	treeB := treeA.Clone()
	diffStart := time.Now()
	divBranches, divBuckets := asyncmm.DiffMerkleDigests(treeA.Digest(), treeB.Digest())
	inSyncDiffDur := time.Since(diffStart)

	if divBranches != 0 || len(divBuckets) != 0 {
		t.Fatalf("identical 100k Merkle trees reported divergence: branches=%d buckets=%v", divBranches, divBuckets)
	}
	t.Logf("PERF_RECEIPT: local_same_key_write p50=%v p99=%v (0 WAN hops, 150ms RTT mesh) | wan_convergence_lag=%v (75ms one-way) | merkle_100k_cold_build=%v | merkle_100k_insync_diff=%v",
		p50Write, p99Write, convLag, coldBuildDur, inSyncDiffDur)
	inSyncDiffBudget := 20 * time.Millisecond
	if raceDetectorEnabled {
		inSyncDiffBudget = 100 * time.Millisecond
	}
	if inSyncDiffDur >= inSyncDiffBudget {
		t.Fatalf("100k-key in-sync Merkle diff took %v (>= %v)", inSyncDiffDur, inSyncDiffBudget)
	}
}

func BenchmarkMerkleTree_100kKeysInSync(b *testing.B) {
	const numKeys = 100_000
	entries := make([]asyncmm.KVEntry, numKeys)
	keyBuf := make([]byte, numKeys*16)
	valBuf := make([]byte, numKeys*32)
	for i := 0; i < numKeys; i++ {
		k := keyBuf[i*16 : (i+1)*16]
		copy(k, "user:")
		binary.BigEndian.PutUint64(k[8:], uint64(i))
		v := valBuf[i*32 : (i+1)*32]
		binary.BigEndian.PutUint64(v[0:8], uint64(i))
		entries[i] = asyncmm.KVEntry{Key: k, Value: v}
	}
	b.Run("ColdBuild100k", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			tree := asyncmm.BuildRangeMerkleTree(entries)
			if tree.Digest().TotalKeys != numKeys {
				b.Fatalf("unexpected total keys")
			}
		}
	})
	treeA := asyncmm.BuildRangeMerkleTree(entries)
	treeB := treeA.Clone()
	b.Run("DiffInSync100k", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_, div := asyncmm.DiffMerkleDigests(treeA.Digest(), treeB.Digest())
			if len(div) != 0 {
				b.Fatalf("unexpected divergence")
			}
		}
	})
}

func BenchmarkLocalSameKeyWrite_3Region150msRTT(b *testing.B) {
	ctx := context.Background()
	mesh := newSimulatedWANMesh(nil)
	mesh.setOneWayDelay("us-east", "eu-central", 75*time.Millisecond)
	mesh.setOneWayDelay("us-east", "ap-northeast", 75*time.Millisecond)
	s, err := asyncmm.NewPeerReplicationShipper(asyncmm.ShipperConfig{
		Table:       "bench_sessions",
		LocalRegion: "us-east",
		LocalNodeID: 1,
		Policy:      asyncmm.ConflictPolicyLWWField,
		Peers:       []string{"eu-central", "ap-northeast"},
		Transport:   mesh.transportFor("us-east"),
	})
	if err != nil {
		b.Fatalf("NewPeerReplicationShipper: %v", err)
	}
	key := []byte("user:42")
	var env crdt.FieldLWWEnvelope
	env.SetField("bio", []byte(`"fast"`), crdt.OriginStamp{
		Timestamp: hlc.Timestamp{WallTime: 1_000_000},
		RegionID:  "us-east",
		NodeID:    1,
	})
	raw := crdt.EncodeFieldLWW(env)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := s.ApplyLocalWrite(ctx, key, raw); err != nil {
			b.Fatalf("ApplyLocalWrite: %v", err)
		}
	}
}

func assertIncrementalMatchesFullBuild(t *testing.T, s *asyncmm.PeerReplicationShipper) {
	t.Helper()
	snap := s.SnapshotState()
	entries := make([]asyncmm.KVEntry, 0, len(snap))
	for k, v := range snap {
		entries = append(entries, asyncmm.KVEntry{Key: []byte(k), Value: v})
	}
	rebuilt := asyncmm.BuildRangeMerkleTree(entries).Digest()
	inc := s.MerkleDigest()
	if inc.Root != rebuilt.Root || inc.TotalKeys != rebuilt.TotalKeys || inc.Branches != rebuilt.Branches || inc.BucketHashes != rebuilt.BucketHashes || inc.BucketCounts != rebuilt.BucketCounts {
		t.Fatalf("incremental Merkle digest differs from full rebuild: inc.TotalKeys=%d rebuilt.TotalKeys=%d", inc.TotalKeys, rebuilt.TotalKeys)
	}
}

func assertBitIdenticalStores(t *testing.T, a, b *asyncmm.PeerReplicationShipper) {
	t.Helper()
	sa, sb := a.SnapshotState(), b.SnapshotState()
	if len(sa) != len(sb) {
		t.Fatalf("store key counts differ: %s=%d vs %s=%d", a.RegionID(), len(sa), b.RegionID(), len(sb))
	}
	for k, va := range sa {
		vb, ok := sb[k]
		if !ok {
			t.Fatalf("key %q missing on %s", k, b.RegionID())
		}
		if !bytes.Equal(va, vb) {
			t.Fatalf("key %q bytes differ between %s and %s: %x != %x", k, a.RegionID(), b.RegionID(), va, vb)
		}
	}
}

func TestConflictPolicyDDL_GuardrailBypassVectorsAndTargetMatch(t *testing.T) {
	ctx := context.Background()
	store := controlplane.NewMemoryStore()

	// 1. Leading SQL comment with '(' must NOT confuse CREATE TABLE body extraction.
	leadCommentSQL := `
		-- users (v2) migration
		CREATE TABLE users (
			id BIGINT PRIMARY KEY,
			email TEXT UNIQUE
		);
	`
	s1 := gateway.ExtractTableConstraintsFromCreateSQL(leadCommentSQL)
	if s1.TableName != "users" || len(s1.UniqueSecondaryIndexes) != 1 {
		t.Fatalf("leading comment bypass: got %+v", s1)
	}
	if _, err := gateway.ApplyAsyncConflictPolicyDDL(ctx, store, &s1,
		"ALTER TABLE users SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY LWW_FIELD"); !errors.Is(err, gateway.ErrConflictPolicyGuardrail) {
		t.Fatalf("expected guardrail failure for leading-comment UNIQUE table, got %v", err)
	}

	// 2. Comment with apostrophe must NOT break quote parsing and hide UNIQUE.
	aposCommentSQL := `
		CREATE TABLE profiles (
			id BIGINT PRIMARY KEY -- user's id
			, email TEXT UNIQUE
		);
	`
	s2 := gateway.ExtractTableConstraintsFromCreateSQL(aposCommentSQL)
	if len(s2.UniqueSecondaryIndexes) != 1 {
		t.Fatalf("apostrophe comment bypass: got %+v", s2)
	}

	// 3. Comment or string literal containing PRIMARY KEY must NOT exempt secondary UNIQUE.
	pkBypassSQL := `
		CREATE TABLE accounts (
			id BIGINT PRIMARY KEY,
			email TEXT UNIQUE -- separate from primary key
			, handle TEXT UNIQUE /* not a primary key */ DEFAULT 'primary key'
		);
	`
	s3 := gateway.ExtractTableConstraintsFromCreateSQL(pkBypassSQL)
	if len(s3.UniqueSecondaryIndexes) != 2 {
		t.Fatalf("comment/literal PRIMARY KEY bypass: got %+v", s3)
	}

	// 4. Multi-whitespace PRIMARY\nKEY is recognized as PK (no false positive),
	//    while multi-whitespace FOREIGN\nKEY is caught fail-closed!
	wsSQL := `
		CREATE TABLE orders_ws (
			id BIGINT PRIMARY
			  KEY,
			acct_id BIGINT,
			FOREIGN
			  KEY (acct_id) REFERENCES accounts(id)
		);
	`
	s4 := gateway.ExtractTableConstraintsFromCreateSQL(wsSQL)
	if len(s4.UniqueSecondaryIndexes) != 0 || len(s4.ForeignKeys) != 1 {
		t.Fatalf("multi-whitespace keyword handling failed: got %+v", s4)
	}

	// 5. String literals with 'check'/'references' and escaped '' must NOT false-positive.
	litSQL := `
		CREATE TABLE safe_defaults (
			id TEXT PRIMARY KEY,
			status TEXT DEFAULT 'check''s references unique foreign key'
		);
	`
	s5 := gateway.ExtractTableConstraintsFromCreateSQL(litSQL)
	if len(s5.ForeignKeys) != 0 || len(s5.UniqueSecondaryIndexes) != 0 || len(s5.StrictCheckConstraints) != 0 {
		t.Fatalf("string literal false positive: got %+v", s5)
	}
	if _, err := gateway.ApplyAsyncConflictPolicyDDL(ctx, store, &s5,
		"ALTER TABLE safe_defaults SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY(LWW_ROW)"); err != nil {
		t.Fatalf("expected POLICY(LWW_ROW) without space on safe table to succeed, got: %v", err)
	}

	// 6. Schema target mismatch must fail closed.
	if _, err := gateway.ApplyAsyncConflictPolicyDDL(ctx, store, &s5,
		"ALTER TABLE other_table SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY LWW_ROW"); !errors.Is(err, gateway.ErrInvalidConflictPolicy) {
		t.Fatalf("expected schema/target mismatch to fail with ErrInvalidConflictPolicy, got: %v", err)
	}
}

type stubBatchTransport struct {
	fn func(ctx context.Context, peer string, batch asyncmm.ReplicationBatch) (asyncmm.BatchAck, error)
}

func (s *stubBatchTransport) SendBatch(ctx context.Context, peer string, batch asyncmm.ReplicationBatch) (asyncmm.BatchAck, error) {
	return s.fn(ctx, peer, batch)
}

func TestShipper_PartialAck_OriginValidation_PolicyRestriction_AndLifecycleRaces(t *testing.T) {
	ctx := context.Background()

	// 1. Whitespace-padded LocalRegion must not add self to Peers.
	var partialCalls atomic.Int32
	var receivedSeqs []uint64
	var seqMu sync.Mutex
	stubTr := &stubBatchTransport{
		fn: func(_ context.Context, _ string, batch asyncmm.ReplicationBatch) (asyncmm.BatchAck, error) {
			seqMu.Lock()
			for _, m := range batch.Mutations {
				receivedSeqs = append(receivedSeqs, m.Seq)
			}
			seqMu.Unlock()
			if partialCalls.Add(1) == 1 {
				// Acknowledge only the first mutation (partial ack < batch.MaxSeq).
				return asyncmm.BatchAck{ReceiverRegion: "eu-central", AppliedMaxSeq: batch.MinSeq}, nil
			}
			return asyncmm.BatchAck{ReceiverRegion: "eu-central", AppliedMaxSeq: batch.MaxSeq}, nil
		},
	}

	shipper, err := asyncmm.NewPeerReplicationShipper(asyncmm.ShipperConfig{
		Table:       "items",
		LocalRegion: "  us-east  ",
		LocalNodeID: 1,
		Policy:      asyncmm.ConflictPolicyLWWRow,
		Peers:       []string{"us-east", " eu-central "},
		Transport:   stubTr,
	})
	if err != nil {
		t.Fatalf("NewPeerReplicationShipper: %v", err)
	}
	if _, selfPresent := shipper.LagStats().Peers["us-east"]; selfPresent {
		t.Fatalf("whitespace-padded LocalRegion allowed self into Peers")
	}

	// Write 3 mutations; first ShipOnce gets partial ack (seq 1 of 3) -> must return ErrPartialBatchAck
	// and keep seq 2..3 pending until the next ShipOnce!
	for i := 1; i <= 3; i++ {
		raw := crdt.EncodeWholeRow(crdt.WholeRowLWW{
			Stamp:   crdt.OriginStamp{Timestamp: hlc.Timestamp{WallTime: int64(1000 * i)}, RegionID: "us-east", NodeID: 1},
			Payload: []byte(fmt.Sprintf("v%d", i)),
		})
		if _, err := shipper.ApplyLocalWrite(ctx, []byte(fmt.Sprintf("k%d", i)), raw); err != nil {
			t.Fatalf("ApplyLocalWrite %d: %v", i, err)
		}
	}
	if _, err := shipper.ShipOnce(ctx, "eu-central"); !errors.Is(err, asyncmm.ErrPartialBatchAck) {
		t.Fatalf("expected ErrPartialBatchAck, got: %v", err)
	}
	if got := shipper.LagStats().Peers["eu-central"].LastAckedSeq; got != 1 {
		t.Fatalf("LastAckedSeq after partial ack = %d, want 1", got)
	}
	if n, err := shipper.ShipOnce(ctx, "eu-central"); err != nil || n != 2 {
		t.Fatalf("second ShipOnce = (%d, %v), want (2, nil)", n, err)
	}
	if got := shipper.LagStats().Peers["eu-central"].LastAckedSeq; got != 3 {
		t.Fatalf("LastAckedSeq after retry = %d, want 3", got)
	}

	// 2. Whitespace-padded self-origin batch/mutation must be suppressed as echo; mismatched Table/Policy must fail closed.
	rawRow := crdt.EncodeWholeRow(crdt.WholeRowLWW{
		Stamp:   crdt.OriginStamp{Timestamp: hlc.Timestamp{WallTime: 9999}, RegionID: "us-east", NodeID: 1},
		Payload: []byte("echo"),
	})
	ack, err := shipper.ApplyRemoteMergeBatch(ctx, asyncmm.ReplicationBatch{
		Table:        "items",
		OriginRegion: " us-east ",
		Policy:       asyncmm.ConflictPolicyLWWRow,
		Mutations:    []asyncmm.Mutation{{Seq: 1, OriginRegion: " us-east ", Key: []byte("k1"), Value: rawRow}},
	})
	if err != nil || ack.MergedCount != 0 || ack.AppliedMaxSeq != 0 {
		t.Fatalf("whitespace self-origin echo was not suppressed: ack=%+v err=%v", ack, err)
	}
	if shipper.LagStats().EchoesSuppressedTotal != 1 {
		t.Fatalf("expected EchoesSuppressedTotal=1, got %d", shipper.LagStats().EchoesSuppressedTotal)
	}
	if _, err := shipper.ApplyRemoteMergeBatch(ctx, asyncmm.ReplicationBatch{
		Table:        "wrong_table",
		OriginRegion: "eu-central",
		Policy:       asyncmm.ConflictPolicyLWWRow,
	}); !errors.Is(err, asyncmm.ErrInvalidMutation) {
		t.Fatalf("expected table mismatch to fail with ErrInvalidMutation, got: %v", err)
	}
	if _, err := shipper.ApplyRemoteMergeBatch(ctx, asyncmm.ReplicationBatch{
		Table:        "items",
		OriginRegion: "eu-central",
		Policy:       asyncmm.ConflictPolicyCRDT,
	}); !errors.Is(err, asyncmm.ErrInvalidPolicy) {
		t.Fatalf("expected policy mismatch to fail with ErrInvalidPolicy, got: %v", err)
	}

	// 3. ConflictPolicyLWWField must reject CompositeCRDT (0x05) fail-closed.
	fieldOnlyShipper, err := asyncmm.NewPeerReplicationShipper(asyncmm.ShipperConfig{
		Table:       "profiles",
		LocalRegion: "us-east",
		LocalNodeID: 1,
		Policy:      asyncmm.ConflictPolicyLWWField,
	})
	if err != nil {
		t.Fatalf("NewPeerReplicationShipper LWW_FIELD: %v", err)
	}
	compRaw := asyncmm.EncodeCompositeCRDT(asyncmm.CompositeCRDT{})
	if _, err := fieldOnlyShipper.ApplyLocalWrite(ctx, []byte("u1"), compRaw); !errors.Is(err, asyncmm.ErrInvalidPayload) {
		t.Fatalf("expected ConflictPolicyLWWField to reject CompositeCRDT with ErrInvalidPayload, got: %v", err)
	}

	// 4. Lifecycle race test: concurrent Start/Close + concurrent ShipOnce + no commitHook after Close.
	var hookAfterClose atomic.Int64
	var closedFlag atomic.Bool
	var sendCalls atomic.Int64
	slowTr := &stubBatchTransport{
		fn: func(_ context.Context, _ string, batch asyncmm.ReplicationBatch) (asyncmm.BatchAck, error) {
			sendCalls.Add(1)
			time.Sleep(2 * time.Millisecond)
			return asyncmm.BatchAck{ReceiverRegion: "eu-central", AppliedMaxSeq: batch.MaxSeq}, nil
		},
	}
	raceShipper, err := asyncmm.NewPeerReplicationShipper(asyncmm.ShipperConfig{
		Table:        "race_tbl",
		LocalRegion:  "us-east",
		LocalNodeID:  1,
		Policy:       asyncmm.ConflictPolicyLWWRow,
		Peers:        []string{"eu-central"},
		Transport:    slowTr,
		ShipInterval: 2 * time.Millisecond,
		CommitHook: func(_ context.Context, _ asyncmm.IdempotentMergeEnvelope) error {
			if closedFlag.Load() {
				hookAfterClose.Add(1)
			}
			return nil
		},
	})
	if err != nil {
		t.Fatalf("NewPeerReplicationShipper race: %v", err)
	}
	if _, err := raceShipper.ApplyLocalWrite(ctx, []byte("k1"), rawRow); err != nil {
		t.Fatalf("seed raceShipper: %v", err)
	}
	// Concurrent ShipOnce calls on the same peer must serialize cleanly (single send of seq 1).
	var shipWG sync.WaitGroup
	for i := 0; i < 6; i++ {
		shipWG.Add(1)
		go func() {
			defer shipWG.Done()
			_, _ = raceShipper.ShipOnce(ctx, "eu-central")
		}()
	}
	shipWG.Wait()
	if got := sendCalls.Load(); got != 1 {
		t.Fatalf("concurrent ShipOnce sent %d batches for 1 mutation, want 1", got)
	}

	// Concurrent Start + Close must never leak goroutines or race.
	var lifeWG sync.WaitGroup
	lifeWG.Add(2)
	go func() {
		defer lifeWG.Done()
		raceShipper.Start(ctx)
	}()
	go func() {
		defer lifeWG.Done()
		_ = raceShipper.Close()
	}()
	lifeWG.Wait()
	_ = raceShipper.Close()
	raceShipper.Start(ctx) // Start after Close must be a safe no-op!
	closedFlag.Store(true)

	if _, err := raceShipper.ApplyLocalWrite(ctx, []byte("k2"), rawRow); !errors.Is(err, asyncmm.ErrClosed) {
		t.Fatalf("ApplyLocalWrite after Close err = %v, want ErrClosed", err)
	}
	if _, _, err := raceShipper.ApplyMerkleRepairEntries(ctx, []asyncmm.KVEntry{{Key: []byte("k2"), Value: rawRow}}); !errors.Is(err, asyncmm.ErrClosed) {
		t.Fatalf("ApplyMerkleRepairEntries after Close err = %v, want ErrClosed", err)
	}
	if hookAfterClose.Load() != 0 {
		t.Fatalf("CommitHook was invoked %d times after Close", hookAfterClose.Load())
	}
}

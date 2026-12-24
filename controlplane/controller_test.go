package controlplane_test

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
	treedb "treedb.dev"
	"treedb.dev/objstore"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/loglet/s3cas"
	"github.com/tree-db/treedb-distributed/loglet/safekeeper"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

type testClock struct {
	mu  sync.Mutex
	now time.Time
}

func newTestClock(t time.Time) *testClock {
	return &testClock{now: t.UTC()}
}

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *testClock) Advance(d time.Duration) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	return c.now
}

type recordingExecutor struct {
	mu              sync.Mutex
	failNextDemote  bool
	demoteCalls     int
	promoteHotCalls int
	failoverCalls   int
	addRepCalls     int
	removeRepCalls  int
	replaceSKCalls  int
}

func (e *recordingExecutor) PromoteReplica(_ context.Context, _ *controlplane.PartitionDescriptor, _ string, _ uint64) error {
	e.mu.Lock()
	e.failoverCalls++
	e.mu.Unlock()
	return nil
}

func (e *recordingExecutor) AddReplica(_ context.Context, _ *controlplane.PartitionDescriptor, _ string) error {
	e.mu.Lock()
	e.addRepCalls++
	e.mu.Unlock()
	return nil
}

func (e *recordingExecutor) RemoveReplica(_ context.Context, _ *controlplane.PartitionDescriptor, _ string) error {
	e.mu.Lock()
	e.removeRepCalls++
	e.mu.Unlock()
	return nil
}

func (e *recordingExecutor) DemoteToCold(_ context.Context, _ *controlplane.PartitionDescriptor, _ uint64) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.demoteCalls++
	if e.failNextDemote {
		e.failNextDemote = false
		return errors.New("injected transient demote failure")
	}
	return nil
}

func (e *recordingExecutor) PromoteToHot(_ context.Context, _ *controlplane.PartitionDescriptor, _ []string, _ uint64) error {
	e.mu.Lock()
	e.promoteHotCalls++
	e.mu.Unlock()
	return nil
}

func (e *recordingExecutor) ReplaceSafekeeper(_ context.Context, _ *controlplane.PartitionDescriptor, _, _ string) error {
	e.mu.Lock()
	e.replaceSKCalls++
	e.mu.Unlock()
	return nil
}

func register3AZNodes(t *testing.T, ctx context.Context, ctrl *controlplane.Controller) {
	t.Helper()
	nodes := []controlplane.NodeInfo{
		{NodeID: "node-a", AZ: "az-a", Addr: "10.0.1.1:7000", SafekeeperAddr: "10.0.1.1:7100", Role: controlplane.NodeRoleCombined, CapacityPartitions: 64, DiskCapacityBytes: 1000},
		{NodeID: "node-b", AZ: "az-b", Addr: "10.0.2.1:7000", SafekeeperAddr: "10.0.2.1:7100", Role: controlplane.NodeRoleCombined, CapacityPartitions: 64, DiskCapacityBytes: 1000},
		{NodeID: "node-c", AZ: "az-c", Addr: "10.0.3.1:7000", SafekeeperAddr: "10.0.3.1:7100", Role: controlplane.NodeRoleCombined, CapacityPartitions: 64, DiskCapacityBytes: 1000},
	}
	for _, n := range nodes {
		if _, err := ctrl.RegisterNode(ctx, n); err != nil {
			t.Fatalf("RegisterNode(%s): %v", n.NodeID, err)
		}
	}
}

func TestController_HealthTransitionsAndAutomatedFailover(t *testing.T) {
	ctx := context.Background()
	clk := newTestClock(time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC))
	store := controlplane.NewMemoryStore()
	exec := &recordingExecutor{}

	ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store:          store,
		Executor:       exec,
		SuspectTimeout: 10 * time.Second,
		DeadTimeout:    30 * time.Second,
		Clock:          clk.Now,
	})
	if err != nil {
		t.Fatalf("NewController: %v", err)
	}
	register3AZNodes(t, ctx, ctrl)

	part, err := ctrl.CreatePartition(ctx, "p-failover", controlplane.TierHot)
	if err != nil {
		t.Fatalf("CreatePartition: %v", err)
	}
	origPrimary := part.PrimaryNodeID

	// Keep the other two nodes heartbeating while origPrimary goes silent.
	clk.Advance(15 * time.Second)
	for _, nid := range []string{"node-a", "node-b", "node-c"} {
		if nid == origPrimary {
			continue
		}
		if _, err := ctrl.Heartbeat(ctx, controlplane.HeartbeatRequest{NodeID: nid}); err != nil {
			t.Fatalf("Heartbeat(%s): %v", nid, err)
		}
	}

	// At +15s: origPrimary transitions Healthy -> Suspect (no failover yet!).
	changed, err := ctrl.EvaluateHealth(ctx, clk.Now())
	if err != nil {
		t.Fatalf("EvaluateHealth suspect: %v", err)
	}
	if len(changed) != 1 || changed[0].NodeID != origPrimary || changed[0].Health != controlplane.NodeSuspect {
		t.Fatalf("expected %s -> Suspect, got %+v", origPrimary, changed)
	}

	// Advance past DeadTimeout (+20s -> 35s since origPrimary heartbeat) while peers stay alive.
	clk.Advance(20 * time.Second)
	for _, nid := range []string{"node-a", "node-b", "node-c"} {
		if nid == origPrimary {
			continue
		}
		if _, err := ctrl.Heartbeat(ctx, controlplane.HeartbeatRequest{NodeID: nid}); err != nil {
			t.Fatalf("Heartbeat(%s): %v", nid, err)
		}
	}

	// ReconcileOnce marks origPrimary Dead and immediately fails over to a healthy warm standby!
	actions, err := ctrl.ReconcileOnce(ctx)
	if err != nil {
		t.Fatalf("ReconcileOnce: %v", err)
	}
	if len(actions) == 0 || actions[0].Type != controlplane.ActionFailoverPrimary {
		t.Fatalf("expected ActionFailoverPrimary, got %+v", actions)
	}

	after, err := ctrl.GetPartition(ctx, "p-failover")
	if err != nil {
		t.Fatalf("GetPartition: %v", err)
	}
	if after.PrimaryNodeID == origPrimary {
		t.Fatalf("expected primary to fail over off %s, still %s", origPrimary, after.PrimaryNodeID)
	}
	if after.Epoch != 2 || after.State != controlplane.PartitionActive {
		t.Fatalf("expected epoch=2 active after failover, got %+v", after)
	}

	// Verify dead node revives back to Healthy on fresh Heartbeat.
	revived, err := ctrl.Heartbeat(ctx, controlplane.HeartbeatRequest{NodeID: origPrimary})
	if err != nil {
		t.Fatalf("Heartbeat revive: %v", err)
	}
	if revived.Health != controlplane.NodeHealthy {
		t.Fatalf("expected revived node to be Healthy, got %s", revived.Health)
	}
}

func TestController_ExecutorFailureRollbackAndCrashRecovery(t *testing.T) {
	ctx := context.Background()
	clk := newTestClock(time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC))
	backend := objstore.NewMemoryBackend()
	store, err := controlplane.NewObjStoreMetadataStore(backend, "ctrl-recovery")
	if err != nil {
		t.Fatalf("NewObjStoreMetadataStore: %v", err)
	}
	exec := &recordingExecutor{failNextDemote: true}

	ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store:    store,
		Executor: exec,
		Clock:    clk.Now,
	})
	if err != nil {
		t.Fatalf("NewController: %v", err)
	}
	register3AZNodes(t, ctx, ctrl)

	if _, err := ctrl.CreatePartition(ctx, "p-rec", controlplane.TierHot); err != nil {
		t.Fatalf("CreatePartition: %v", err)
	}

	// 1. Transient executor error during MigrateTier MUST cleanly roll back State to Active!
	if _, err := ctrl.MigrateTier(ctx, "p-rec", controlplane.TierCold); err == nil {
		t.Fatalf("expected injected DemoteToCold error")
	}
	rolledBack, err := ctrl.GetPartition(ctx, "p-rec")
	if err != nil {
		t.Fatalf("GetPartition after rollback: %v", err)
	}
	if rolledBack.State != controlplane.PartitionActive || rolledBack.Tier != controlplane.TierHot || rolledBack.Epoch != 1 {
		t.Fatalf("partition wedged or corrupted after executor failure: %+v", rolledBack)
	}

	// 2. Simulate controller crash right after CAS-preparing PartitionMigrating in MetadataStore!
	st, tok, err := store.Load(ctx)
	if err != nil {
		t.Fatalf("store.Load: %v", err)
	}
	p := st.Partitions["p-rec"]
	p.State = controlplane.PartitionMigrating
	p.TargetTier = controlplane.TierCold
	p.PendingAction = controlplane.ActionMigrateTier
	p.PendingEpoch = 2
	p.MigrationID = "crashed-mig-1"
	p.Version++
	st.Version++
	if _, err := store.CompareAndSwap(ctx, tok, st); err != nil {
		t.Fatalf("inject crashed PartitionMigrating state: %v", err)
	}

	// Boot a brand-new Controller instance against the same durable ObjStoreMetadataStore.
	recoveredCtrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store:    store,
		Executor: exec,
		Clock:    clk.Now,
	})
	if err != nil {
		t.Fatalf("NewController recovered: %v", err)
	}

	resumed, err := recoveredCtrl.ReconcileOnce(ctx)
	if err != nil {
		t.Fatalf("recoveredCtrl.ReconcileOnce: %v", err)
	}
	if len(resumed) != 1 || resumed[0].Type != controlplane.ActionMigrateTier || resumed[0].TargetTier != controlplane.TierCold {
		t.Fatalf("expected crash recovery to resume TierCold migration, got %+v", resumed)
	}

	done, err := recoveredCtrl.GetPartition(ctx, "p-rec")
	if err != nil {
		t.Fatalf("GetPartition after recovery: %v", err)
	}
	if done.State != controlplane.PartitionActive || done.Tier != controlplane.TierCold || done.Epoch != 2 || done.MigrationID != "" {
		t.Fatalf("expected completed Active TierCold epoch=2 after recovery, got %+v", done)
	}
}

func kvApplyFunc(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
	parts := strings.SplitN(string(env.Payload), "=", 2)
	if len(parts) != 2 {
		return nil, fmt.Errorf("invalid kv payload %q", string(env.Payload))
	}
	if err := batch.Set([]byte(parts[0]), []byte(parts[1])); err != nil {
		return nil, err
	}
	return []byte(parts[1]), nil
}

func newLiveLocalExecutor(t *testing.T, backend objstore.Backend, prefix string) *controlplane.LocalVirtualLogExecutor {
	t.Helper()
	var seedCounter atomic.Int64
	seedCounter.Store(1000)

	exec, err := controlplane.NewLocalVirtualLogExecutor(controlplane.LocalVirtualLogExecutorConfig{
		BaseDir:     t.TempDir(),
		Backend:     backend,
		Prefix:      prefix,
		ApplyFunc:   kvApplyFunc,
		ApplierOpts: replication.Options{Sync: true},
		ReplicaPoll: 10 * time.Millisecond,
		OpenHotLoglet: func(ctx context.Context, partID string, epoch uint64, safekeeperIDs []string) (virtuallog.Loglet, error) {
			n := len(safekeeperIDs)
			if n == 0 {
				n = 3
			}
			nodeIDs := make([]uint64, n)
			for i := 0; i < n; i++ {
				nodeIDs[i] = uint64(i + 1)
			}
			seed := seedCounter.Add(1)
			sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
				PartitionID:   partID,
				Epoch:         epoch,
				NodeIDs:       nodeIDs,
				WorkerCount:   2,
				TickInterval:  10 * time.Millisecond,
				ElectionTick:  8,
				HeartbeatTick: 1,
				Transport:     safekeeper.NewMemoryTransport(seed),
			})
			if err != nil {
				return nil, err
			}
			if _, err := sk.WaitLeader(ctx); err != nil {
				_ = sk.Close()
				return nil, err
			}
			return sk, nil
		},
		OpenColdLoglet: func(ctx context.Context, partID string, epoch uint64, ownerID string, b objstore.Backend, pfx string) (virtuallog.Loglet, error) {
			return s3cas.Open(ctx, s3cas.Config{
				PartitionID: partID,
				Epoch:       epoch,
				OwnerID:     ownerID,
				Prefix:      pfx,
				Backend:     b,
			})
		},
	})
	if err != nil {
		t.Fatalf("NewLocalVirtualLogExecutor: %v", err)
	}
	t.Cleanup(func() { _ = exec.Close() })
	return exec
}

// TestController_LiveEndToEnd_HotColdHotTierMigration proves full live Control
// Plane orchestration over real virtuallog.PartitionHost + safekeeper.Loglet +
// s3cas.Loglet + objstore.MemoryBackend across Hot (Epoch 1) -> Cold (Epoch 2)
// -> Hot (Epoch 3) with zero lost writes and strictly monotonic watermarks.
func TestController_LiveEndToEnd_HotColdHotTierMigration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	clk := newTestClock(time.Date(2026, 12, 16, 14, 0, 0, 0, time.UTC))
	backend := objstore.NewMemoryBackend()
	store, err := controlplane.NewObjStoreMetadataStore(backend, "live-cluster")
	if err != nil {
		t.Fatalf("NewObjStoreMetadataStore: %v", err)
	}
	exec := newLiveLocalExecutor(t, backend, "live-data")

	plannerCfg := controlplane.DefaultPlannerConfig()
	plannerCfg.ColdIdleThreshold = 15 * time.Minute
	plannerCfg.MoveCooldown = 5 * time.Minute
	plannerCfg.HotPromoteQPS = 10.0

	ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store:          store,
		Executor:       exec,
		PlannerConfig:  plannerCfg,
		SuspectTimeout: 30 * time.Minute,
		DeadTimeout:    60 * time.Minute,
		Clock:          clk.Now,
	})
	if err != nil {
		t.Fatalf("NewController: %v", err)
	}
	register3AZNodes(t, ctx, ctrl)

	const partID = "p-live-tier"
	desc1, err := ctrl.CreatePartition(ctx, partID, controlplane.TierHot)
	if err != nil {
		t.Fatalf("CreatePartition Hot: %v", err)
	}
	if desc1.Epoch != 1 || desc1.Tier != controlplane.TierHot || len(desc1.SafekeeperNodeIDs) != 3 || len(desc1.ReplicaNodeIDs) != 2 {
		t.Fatalf("unexpected initial hot placement: %+v", desc1)
	}

	primary, err := exec.MountPartition(ctx, desc1)
	if err != nil {
		t.Fatalf("MountPartition: %v", err)
	}

	expectedKV := make(map[string]string)
	var lastWM replication.Watermark

	proposeAndTrack := func(epoch uint64, batchTag string, count int) {
		t.Helper()
		for i := 0; i < count; i++ {
			k := fmt.Sprintf("k/%s-%02d", batchTag, i)
			v := fmt.Sprintf("val-%s-%02d", batchTag, i)
			res, err := primary.Propose(ctx, fmt.Sprintf("idem-%s-%02d", batchTag, i), []byte(k+"="+v), nil)
			if err != nil {
				t.Fatalf("Propose %s/%d (epoch %d): %v", batchTag, i, epoch, err)
			}
			if res.Watermark.Epoch != epoch {
				t.Fatalf("Propose %s/%d watermark epoch=%d want=%d", batchTag, i, res.Watermark.Epoch, epoch)
			}
			// Enforce strict monotonic watermarks across epochs and within each epoch.
			if lastWM.Epoch > 0 {
				if res.Watermark.Epoch < lastWM.Epoch ||
					(res.Watermark.Epoch == lastWM.Epoch && res.Watermark.Index <= lastWM.Index) {
					t.Fatalf("non-monotonic watermark: prev=%+v cur=%+v", lastWM, res.Watermark)
				}
			}
			lastWM = res.Watermark
			expectedKV[k] = v
		}
	}

	// Phase 1: Write 12 mutations on Hot Safekeeper (Epoch 1).
	proposeAndTrack(1, "hot-e1", 12)

	// Phase 2: Advance clock past ColdIdleThreshold (20m) so ReconcileOnce
	// automatically demotes Hot (Epoch 1) -> Cold S3 CAS (Epoch 2)!
	clk.Advance(20 * time.Minute)
	for _, nid := range []string{"node-a", "node-b", "node-c"} {
		if _, err := ctrl.Heartbeat(ctx, controlplane.HeartbeatRequest{NodeID: nid}); err != nil {
			t.Fatalf("Heartbeat(%s): %v", nid, err)
		}
	}
	actions1, err := ctrl.ReconcileOnce(ctx)
	if err != nil {
		t.Fatalf("ReconcileOnce Hot->Cold: %v", err)
	}
	if len(actions1) != 1 || actions1[0].Type != controlplane.ActionMigrateTier || actions1[0].TargetTier != controlplane.TierCold {
		t.Fatalf("expected automated Hot->Cold migration action, got %+v", actions1)
	}

	desc2, err := ctrl.GetPartition(ctx, partID)
	if err != nil {
		t.Fatalf("GetPartition after demote: %v", err)
	}
	if desc2.Tier != controlplane.TierCold || desc2.Epoch != 2 || desc2.State != controlplane.PartitionActive || len(desc2.SafekeeperNodeIDs) != 0 || len(desc2.ReplicaNodeIDs) != 0 {
		t.Fatalf("unexpected descriptor after Hot->Cold demote: %+v", desc2)
	}

	// Phase 3: Write 12 mutations on Cold S3 CAS (Epoch 2).
	proposeAndTrack(2, "cold-e2", 12)

	// Phase 4: Report traffic spike via Heartbeat (WriteOpsPerSec >= HotPromoteQPS),
	// clear MoveCooldown (6m), and let ReconcileOnce promote Cold (Epoch 2) -> Hot (Epoch 3)!
	clk.Advance(6 * time.Minute)
	for _, nid := range []string{"node-a", "node-b", "node-c"} {
		req := controlplane.HeartbeatRequest{NodeID: nid}
		if nid == desc2.PrimaryNodeID {
			req.PartitionMetrics = map[string]controlplane.PartitionMetrics{
				partID: {
					LastWriteAt:    clk.Now(),
					WriteOpsPerSec: 32.5,
				},
			}
		}
		if _, err := ctrl.Heartbeat(ctx, req); err != nil {
			t.Fatalf("Heartbeat(%s) spike: %v", nid, err)
		}
	}

	actions2, err := ctrl.ReconcileOnce(ctx)
	if err != nil {
		t.Fatalf("ReconcileOnce Cold->Hot: %v", err)
	}
	if len(actions2) != 1 || actions2[0].Type != controlplane.ActionMigrateTier || actions2[0].TargetTier != controlplane.TierHot {
		t.Fatalf("expected automated Cold->Hot migration action, got %+v", actions2)
	}

	desc3, err := ctrl.GetPartition(ctx, partID)
	if err != nil {
		t.Fatalf("GetPartition after promote: %v", err)
	}
	if desc3.Tier != controlplane.TierHot || desc3.Epoch != 3 || desc3.State != controlplane.PartitionActive || len(desc3.SafekeeperNodeIDs) != 3 || len(desc3.ReplicaNodeIDs) != 2 {
		t.Fatalf("unexpected descriptor after Cold->Hot promote: %+v", desc3)
	}

	// Phase 5: Write 12 mutations on Hot Safekeeper (Epoch 3).
	proposeAndTrack(3, "hot-e3", 12)

	// Phase 6: Linearizable read verification — assert ALL 36 writes across
	// Epochs 1, 2, and 3 are intact with zero lost writes!
	if err := primary.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}, func(db *treedb.DB) error {
		for k, want := range expectedKV {
			got, err := db.Get([]byte(k))
			if err != nil {
				return fmt.Errorf("db.Get(%q): %w", k, err)
			}
			if string(got) != want {
				return fmt.Errorf("key %q = %q, want %q", k, string(got), want)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("linearizable read verification across Hot->Cold->Hot failed: %v", err)
	}
}

// TestController_LiveEndToEnd_WarmStandbyFailover verifies automated primary
// failover onto a real tailing virtuallog warm standby PartitionHost.
func TestController_LiveEndToEnd_WarmStandbyFailover(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	clk := newTestClock(time.Date(2026, 12, 16, 15, 0, 0, 0, time.UTC))
	backend := objstore.NewMemoryBackend()
	store := controlplane.NewMemoryStore()
	exec := newLiveLocalExecutor(t, backend, "live-failover")

	ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store:          store,
		Executor:       exec,
		SuspectTimeout: 10 * time.Second,
		DeadTimeout:    30 * time.Second,
		Clock:          clk.Now,
	})
	if err != nil {
		t.Fatalf("NewController: %v", err)
	}
	register3AZNodes(t, ctx, ctrl)

	const partID = "p-live-fo"
	desc1, err := ctrl.CreatePartition(ctx, partID, controlplane.TierHot)
	if err != nil {
		t.Fatalf("CreatePartition: %v", err)
	}
	origPrimary, err := exec.MountPartition(ctx, desc1)
	if err != nil {
		t.Fatalf("MountPartition: %v", err)
	}

	// Commit 6 writes on Epoch 1 primary.
	for i := 0; i < 6; i++ {
		if _, err := origPrimary.Propose(ctx, fmt.Sprintf("fo-e1-%d", i), []byte(fmt.Sprintf("k/e1-%d=v1-%d", i, i)), nil); err != nil {
			t.Fatalf("Propose e1/%d: %v", i, err)
		}
	}

	// Simulate primary node death by advancing clock past DeadTimeout while keeping standbys alive.
	clk.Advance(40 * time.Second)
	for _, nid := range []string{"node-a", "node-b", "node-c"} {
		if nid == desc1.PrimaryNodeID {
			continue
		}
		if _, err := ctrl.Heartbeat(ctx, controlplane.HeartbeatRequest{NodeID: nid}); err != nil {
			t.Fatalf("Heartbeat(%s): %v", nid, err)
		}
	}

	actions, err := ctrl.ReconcileOnce(ctx)
	if err != nil {
		t.Fatalf("ReconcileOnce failover: %v", err)
	}
	if len(actions) == 0 || actions[0].Type != controlplane.ActionFailoverPrimary {
		t.Fatalf("expected ActionFailoverPrimary, got %+v", actions)
	}

	desc2, err := ctrl.GetPartition(ctx, partID)
	if err != nil {
		t.Fatalf("GetPartition after failover: %v", err)
	}
	if desc2.PrimaryNodeID == desc1.PrimaryNodeID || desc2.Epoch != 2 {
		t.Fatalf("unexpected descriptor after failover: %+v", desc2)
	}

	newPrimary, ok := exec.PrimaryHost(partID)
	if !ok {
		t.Fatalf("new primary host not mounted")
	}

	// Write 6 more mutations on promoted Epoch 2 primary.
	for i := 0; i < 6; i++ {
		res, err := newPrimary.Propose(ctx, fmt.Sprintf("fo-e2-%d", i), []byte(fmt.Sprintf("k/e2-%d=v2-%d", i, i)), nil)
		if err != nil {
			t.Fatalf("Propose e2/%d: %v", i, err)
		}
		if res.Watermark.Epoch != 2 {
			t.Fatalf("expected epoch 2 on new primary, got %+v", res.Watermark)
		}
	}

	// Verify all 12 pre- and post-failover mutations are readable on newPrimary.
	if err := newPrimary.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}, func(db *treedb.DB) error {
		for i := 0; i < 6; i++ {
			for _, tc := range [][2]string{
				{fmt.Sprintf("k/e1-%d", i), fmt.Sprintf("v1-%d", i)},
				{fmt.Sprintf("k/e2-%d", i), fmt.Sprintf("v2-%d", i)},
			} {
				got, err := db.Get([]byte(tc[0]))
				if err != nil {
					return err
				}
				if string(got) != tc[1] {
					return fmt.Errorf("key %q = %q, want %q", tc[0], string(got), tc[1])
				}
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("linearizable read verification after failover failed: %v", err)
	}
}

type migrationOwnerCaptureExecutor struct {
	controlplane.NoopExecutor
	owner string
}

func (e *migrationOwnerCaptureExecutor) DemoteToCold(_ context.Context, part *controlplane.PartitionDescriptor, _ uint64) error {
	e.owner = part.MigrationOwner
	return nil
}

func TestController_DefaultControllerIDDeterministic(t *testing.T) {
	run := func(seed uint64) string {
		t.Helper()
		var got string
		var runErr error
		res := dsttest.RunSeed(seed, dsttest.Options{}, func(h *dsttest.Harness) {
			h.Host("ctrl", func(w *dst.World) {
				ctx := context.Background()
				store, err := controlplane.NewObjStoreMetadataStore(objstore.NewMemoryBackend(), "ctrl-id-test")
				if err != nil {
					runErr = fmt.Errorf("NewObjStoreMetadataStore: %w", err)
					return
				}
				exec := &migrationOwnerCaptureExecutor{}
				ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
					Store:    store,
					Executor: exec,
					World:    w,
				})
				if err != nil {
					runErr = fmt.Errorf("NewController: %w", err)
					return
				}
				for _, n := range []controlplane.NodeInfo{
					{NodeID: "node-a", AZ: "az-a", Addr: "10.0.1.1:7000", SafekeeperAddr: "10.0.1.1:7100", Role: controlplane.NodeRoleCombined, CapacityPartitions: 64, DiskCapacityBytes: 1000},
					{NodeID: "node-b", AZ: "az-b", Addr: "10.0.2.1:7000", SafekeeperAddr: "10.0.2.1:7100", Role: controlplane.NodeRoleCombined, CapacityPartitions: 64, DiskCapacityBytes: 1000},
					{NodeID: "node-c", AZ: "az-c", Addr: "10.0.3.1:7000", SafekeeperAddr: "10.0.3.1:7100", Role: controlplane.NodeRoleCombined, CapacityPartitions: 64, DiskCapacityBytes: 1000},
				} {
					if _, err := ctrl.RegisterNode(ctx, n); err != nil {
						runErr = fmt.Errorf("RegisterNode(%s): %w", n.NodeID, err)
						return
					}
				}
				if _, err := ctrl.CreatePartition(ctx, "p-id", controlplane.TierHot); err != nil {
					runErr = fmt.Errorf("CreatePartition: %w", err)
					return
				}
				if _, err := ctrl.MigrateTier(ctx, "p-id", controlplane.TierCold); err != nil {
					runErr = fmt.Errorf("MigrateTier: %w", err)
					return
				}
				got = exec.owner
			})
		}, nil)
		if res.Err != nil {
			t.Fatalf("RunSeed(%d): %v", seed, res.Err)
		}
		if runErr != nil {
			t.Fatalf("seed %d: %v", seed, runErr)
		}
		if !strings.HasPrefix(got, "ctrl-") || len(got) != len("ctrl-")+16 {
			t.Fatalf("seed %d: unexpected default ControllerID %q", seed, got)
		}
		if _, err := strconv.ParseUint(strings.TrimPrefix(got, "ctrl-"), 16, 64); err != nil {
			t.Fatalf("seed %d: default ControllerID %q is not 16 hex digits: %v", seed, got, err)
		}
		return got
	}

	id1 := run(42)
	id2 := run(42)
	id3 := run(43)
	if id1 != id2 {
		t.Fatalf("same seed produced different default ControllerIDs: %q vs %q", id1, id2)
	}
	if id1 == id3 {
		t.Fatalf("different seeds produced identical default ControllerID %q", id1)
	}
}

type conflictInjectingStore struct {
	inner             controlplane.MetadataStore
	world             *dst.World
	remainingConflict int
	mu                sync.Mutex
	timestamps        []time.Time
}

func (s *conflictInjectingStore) Load(ctx context.Context) (*controlplane.ClusterState, string, error) {
	return s.inner.Load(ctx)
}

func (s *conflictInjectingStore) CompareAndSwap(ctx context.Context, expectedToken string, next *controlplane.ClusterState) (string, error) {
	s.mu.Lock()
	s.timestamps = append(s.timestamps, s.world.Now().UTC())
	if s.remainingConflict > 0 {
		s.remainingConflict--
		s.mu.Unlock()
		return "", fmt.Errorf("%w: injected contention", controlplane.ErrConflict)
	}
	s.mu.Unlock()
	return s.inner.CompareAndSwap(ctx, expectedToken, next)
}

func (s *conflictInjectingStore) attemptTimestamps() []time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]time.Time, len(s.timestamps))
	copy(out, s.timestamps)
	return out
}

func TestController_MutateState_CASBackoffAndDeterminism(t *testing.T) {
	run := func(seed uint64) []time.Duration {
		t.Helper()
		var delays []time.Duration
		var runErr error
		res := dsttest.RunSeed(seed, dsttest.Options{}, func(h *dsttest.Harness) {
			h.Host("ctrl", func(w *dst.World) {
				store := &conflictInjectingStore{
					inner:             controlplane.NewMemoryStore(),
					world:             w,
					remainingConflict: 5,
				}
				ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
					Store:         store,
					ControllerID:  "ctrl-backoff",
					MaxCASRetries: 6,
					World:         w,
				})
				if err != nil {
					runErr = fmt.Errorf("NewController: %w", err)
					return
				}
				_, err = ctrl.RegisterNode(context.Background(), controlplane.NodeInfo{
					NodeID: "node-a",
					AZ:     "az-a",
					Role:   controlplane.NodeRoleCombined,
				})
				if err != nil {
					runErr = fmt.Errorf("RegisterNode: %w", err)
					return
				}
				ts := store.attemptTimestamps()
				if len(ts) != 6 {
					runErr = fmt.Errorf("expected 6 CAS attempts (5 conflicts + 1 success), got %d", len(ts))
					return
				}
				delays = make([]time.Duration, len(ts)-1)
				expectedCaps := []time.Duration{
					2 * time.Millisecond,
					4 * time.Millisecond,
					8 * time.Millisecond,
					16 * time.Millisecond,
					32 * time.Millisecond,
				}
				for i := 1; i < len(ts); i++ {
					d := ts[i].Sub(ts[i-1])
					delays[i-1] = d
					minD := expectedCaps[i-1] / 2
					maxD := expectedCaps[i-1]
					if d < minD || d > maxD {
						runErr = fmt.Errorf("attempt %d backoff %s outside [%s, %s]", i, d, minD, maxD)
						return
					}
				}
			})
		}, nil)
		if res.Err != nil {
			t.Fatalf("RunSeed(%d): %v", seed, res.Err)
		}
		if runErr != nil {
			t.Fatalf("seed %d: %v", seed, runErr)
		}
		return delays
	}

	d1 := run(101)
	d2 := run(101)
	d3 := run(202)
	for i := range d1 {
		if d1[i] != d2[i] {
			t.Fatalf("same seed produced different backoff delays: %v vs %v", d1, d2)
		}
	}
	allEqual := true
	for i := range d1 {
		if d1[i] != d3[i] {
			allEqual = false
			break
		}
	}
	if allEqual {
		t.Fatalf("different seeds produced identical jittered backoff delays: %v", d1)
	}
}

func TestController_MutateState_CASBackoffExhaustionNoFinalSleep(t *testing.T) {
	var runErr error
	res := dsttest.RunSeed(7, dsttest.Options{}, func(h *dsttest.Harness) {
		h.Host("ctrl", func(w *dst.World) {
			store := &conflictInjectingStore{
				inner:             controlplane.NewMemoryStore(),
				world:             w,
				remainingConflict: 100,
			}
			ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
				Store:         store,
				ControllerID:  "ctrl-exhaust",
				MaxCASRetries: 4,
				World:         w,
			})
			if err != nil {
				runErr = fmt.Errorf("NewController: %w", err)
				return
			}
			_, err = ctrl.RegisterNode(context.Background(), controlplane.NodeInfo{
				NodeID: "node-a",
				AZ:     "az-a",
				Role:   controlplane.NodeRoleCombined,
			})
			finishedAt := w.Now().UTC()
			if !errors.Is(err, controlplane.ErrConflict) {
				runErr = fmt.Errorf("expected ErrConflict, got %v", err)
				return
			}
			ts := store.attemptTimestamps()
			if len(ts) != 4 {
				runErr = fmt.Errorf("expected 4 CAS attempts, got %d", len(ts))
				return
			}
			if gap := finishedAt.Sub(ts[len(ts)-1]); gap != 0 {
				runErr = fmt.Errorf("expected no sleep after final CAS conflict, elapsed %s", gap)
				return
			}
		})
	}, nil)
	if res.Err != nil {
		t.Fatalf("RunSeed: %v", res.Err)
	}
	if runErr != nil {
		t.Fatal(runErr)
	}
}

func TestController_MutateState_CASBackoffContextCancel(t *testing.T) {
	var runErr error
	res := dsttest.RunSeed(19, dsttest.Options{}, func(h *dsttest.Harness) {
		h.Host("ctrl", func(w *dst.World) {
			store := &conflictInjectingStore{
				inner:             controlplane.NewMemoryStore(),
				world:             w,
				remainingConflict: 100,
			}
			ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
				Store:         store,
				ControllerID:  "ctrl-cancel",
				MaxCASRetries: 16,
				World:         w,
			})
			if err != nil {
				runErr = fmt.Errorf("NewController: %w", err)
				return
			}
			const cancelAfter = 500 * time.Microsecond
			start := w.Now().UTC()
			ctx, cancel := dst.WithTimeout(w, context.Background(), cancelAfter)
			defer cancel()

			_, err = ctrl.RegisterNode(ctx, controlplane.NodeInfo{
				NodeID: "node-a",
				AZ:     "az-a",
				Role:   controlplane.NodeRoleCombined,
			})
			elapsed := w.Now().UTC().Sub(start)
			if !errors.Is(err, context.DeadlineExceeded) {
				runErr = fmt.Errorf("expected context.DeadlineExceeded, got %v", err)
				return
			}
			if ts := store.attemptTimestamps(); len(ts) != 1 {
				runErr = fmt.Errorf("expected 1 CAS attempt before cancel, got %d", len(ts))
				return
			}
			if elapsed != cancelAfter {
				runErr = fmt.Errorf("expected cancel at %s, returned after %s", cancelAfter, elapsed)
				return
			}
		})
	}, nil)
	if res.Err != nil {
		t.Fatalf("RunSeed: %v", res.Err)
	}
	if runErr != nil {
		t.Fatal(runErr)
	}
}

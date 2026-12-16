package controlplane_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/objstore"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-cluster/controlplane"
	"github.com/tree-db/treedb-cluster/loglet/s3cas"
	"github.com/tree-db/treedb-cluster/loglet/safekeeper"
	"github.com/tree-db/treedb-cluster/virtuallog"
)

// =============================================================================
// Finding #1: Cold-mount failover must seal predecessor WAL and export a
// durable snapshot cut through the sealed watermark before opening nextEpoch.
// =============================================================================

func TestLocalExecutor_ColdMountFailoverRecoversSealedWAL(t *testing.T) {
	runCase := func(t *testing.T, crashOldPrimaryBeforeFailover bool) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		clk := newTestClock(time.Date(2026, 12, 16, 17, 0, 0, 0, time.UTC))
		backend := objstore.NewMemoryBackend()
		store := controlplane.NewMemoryStore()
		exec := newLiveLocalExecutor(t, backend, "cold-failover")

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

		// TierCold has 0 warm standbys -> failover MUST use the cold-mount path!
		const partID = "p-cold-fo"
		desc1, err := ctrl.CreatePartition(ctx, partID, controlplane.TierCold)
		if err != nil {
			t.Fatalf("CreatePartition Cold: %v", err)
		}
		if len(desc1.ReplicaNodeIDs) != 0 {
			t.Fatalf("expected 0 replicas on TierCold, got %v", desc1.ReplicaNodeIDs)
		}

		origPrimary, err := exec.MountPartition(ctx, desc1)
		if err != nil {
			t.Fatalf("MountPartition: %v", err)
		}

		// Commit 8 writes on Epoch 1 WITHOUT calling CheckpointCut so all 8
		// records exist ONLY in the Epoch 1 S3 CAS WAL!
		for i := 0; i < 8; i++ {
			res, err := origPrimary.Propose(ctx, fmt.Sprintf("cold-e1-%d", i), []byte(fmt.Sprintf("k/e1-%d=val1-%d", i, i)), nil)
			if err != nil {
				t.Fatalf("Propose e1/%d: %v", i, err)
			}
			if res.Watermark.Epoch != 1 {
				t.Fatalf("expected epoch 1, got %+v", res.Watermark)
			}
		}

		if crashOldPrimaryBeforeFailover {
			// Simulate abrupt primary compute crash before failover begins: local DB
			// is closed while Epoch 1 WAL still holds all 8 committed writes.
			if err := origPrimary.CloseLocalOnly(); err != nil {
				t.Fatalf("CloseLocalOnly: %v", err)
			}
		}

		// Mark original primary dead by advancing clock past DeadTimeout while
		// keeping the other two nodes alive.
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
			t.Fatalf("ReconcileOnce cold-mount failover: %v", err)
		}
		if len(actions) != 1 || actions[0].Type != controlplane.ActionFailoverPrimary {
			t.Fatalf("expected 1 ActionFailoverPrimary, got %+v", actions)
		}

		desc2, err := ctrl.GetPartition(ctx, partID)
		if err != nil {
			t.Fatalf("GetPartition: %v", err)
		}
		if desc2.PrimaryNodeID == desc1.PrimaryNodeID || desc2.Epoch != 2 || desc2.State != controlplane.PartitionActive {
			t.Fatalf("unexpected descriptor after cold-mount failover: %+v", desc2)
		}

		newPrimary, ok := exec.PrimaryHost(partID)
		if !ok {
			t.Fatalf("new primary not mounted after cold-mount failover")
		}

		// Write 4 more mutations on Epoch 2.
		for i := 0; i < 4; i++ {
			res, err := newPrimary.Propose(ctx, fmt.Sprintf("cold-e2-%d", i), []byte(fmt.Sprintf("k/e2-%d=val2-%d", i, i)), nil)
			if err != nil {
				t.Fatalf("Propose e2/%d: %v", i, err)
			}
			if res.Watermark.Epoch != 2 {
				t.Fatalf("expected epoch 2, got %+v", res.Watermark)
			}
		}

		// Assert ALL 8 uncheckpointed Epoch 1 writes + 4 Epoch 2 writes are intact!
		if err := newPrimary.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}, func(db *treedb.DB) error {
			for i := 0; i < 8; i++ {
				k := fmt.Sprintf("k/e1-%d", i)
				want := fmt.Sprintf("val1-%d", i)
				got, err := db.Get([]byte(k))
				if err != nil {
					return fmt.Errorf("missing Epoch 1 key %q: %w", k, err)
				}
				if string(got) != want {
					return fmt.Errorf("key %q = %q, want %q", k, string(got), want)
				}
			}
			for i := 0; i < 4; i++ {
				k := fmt.Sprintf("k/e2-%d", i)
				want := fmt.Sprintf("val2-%d", i)
				got, err := db.Get([]byte(k))
				if err != nil {
					return fmt.Errorf("missing Epoch 2 key %q: %w", k, err)
				}
				if string(got) != want {
					return fmt.Errorf("key %q = %q, want %q", k, string(got), want)
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("cold-mount failover lost committed writes: %v", err)
		}
	}

	t.Run("LiveOldPrimaryPostSealCheckpoint", func(t *testing.T) { runCase(t, false) })
	t.Run("CrashedOldPrimaryDrainsSealedWAL", func(t *testing.T) { runCase(t, true) })
}

// =============================================================================
// Finding #2: Do not roll back metadata after an irreversible epoch seal;
// restore replica tailing on pre-seal DemoteToCold failures.
// =============================================================================

func TestController_IrreversiblePostSealFailurePreservesMigratingAndResumes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	clk := newTestClock(time.Date(2026, 12, 16, 18, 0, 0, 0, time.UTC))
	backend := objstore.NewMemoryBackend()
	store := controlplane.NewMemoryStore()

	var failColdOpen atomic.Bool
	failColdOpen.Store(true)

	exec, err := controlplane.NewLocalVirtualLogExecutor(controlplane.LocalVirtualLogExecutorConfig{
		BaseDir:     t.TempDir(),
		Backend:     backend,
		Prefix:      "irrev-test",
		ApplyFunc:   kvApplyFunc,
		ApplierOpts: replication.Options{Sync: true},
		ReplicaPoll: 10 * time.Millisecond,
		OpenHotLoglet: func(ctx context.Context, partID string, epoch uint64, _ []string) (virtuallog.Loglet, error) {
			sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
				PartitionID:   partID,
				Epoch:         epoch,
				NodeIDs:       []uint64{1, 2, 3},
				TickInterval:  10 * time.Millisecond,
				ElectionTick:  8,
				HeartbeatTick: 1,
				Transport:     safekeeper.NewMemoryTransport(int64(epoch + 500)),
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
			if failColdOpen.CompareAndSwap(true, false) {
				return nil, errors.New("injected post-seal cold loglet open failure")
			}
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

	ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store:    store,
		Executor: exec,
		Clock:    clk.Now,
	})
	if err != nil {
		t.Fatalf("NewController: %v", err)
	}
	register3AZNodes(t, ctx, ctrl)

	const partID = "p-irrev"
	desc1, err := ctrl.CreatePartition(ctx, partID, controlplane.TierHot)
	if err != nil {
		t.Fatalf("CreatePartition: %v", err)
	}
	primary, err := exec.MountPartition(ctx, desc1)
	if err != nil {
		t.Fatalf("MountPartition: %v", err)
	}
	if _, err := primary.Propose(ctx, "irrev-1", []byte("k/a=v1"), nil); err != nil {
		t.Fatalf("Propose: %v", err)
	}

	// DemoteToCold seals Epoch 1, exports snapshot cut, then OpenColdLoglet fails!
	// Error MUST be wrapped as ErrIrreversibleTransition and Controller MUST keep
	// State == PartitionMigrating (NOT roll back to PartitionActive on sealed epoch 1!).
	_, migErr := ctrl.MigrateTier(ctx, partID, controlplane.TierCold)
	if migErr == nil {
		t.Fatalf("expected injected post-seal error")
	}
	if !controlplane.IsIrreversibleTransition(migErr) {
		t.Fatalf("expected ErrIrreversibleTransition wrapper, got %v", migErr)
	}

	mid, err := ctrl.GetPartition(ctx, partID)
	if err != nil {
		t.Fatalf("GetPartition mid-migration: %v", err)
	}
	if mid.State != controlplane.PartitionMigrating {
		t.Fatalf("expected PartitionMigrating preserved after post-seal error, got %+v", mid)
	}
	if mid.MigrationOwner != "" || !mid.MigrationLeaseUntil.IsZero() {
		t.Fatalf("expected active lease released for immediate recovery, got owner=%q lease=%v", mid.MigrationOwner, mid.MigrationLeaseUntil)
	}

	// Next ReconcileOnce resumes the migration cleanly now that OpenColdLoglet succeeds!
	actions, err := ctrl.ReconcileOnce(ctx)
	if err != nil {
		t.Fatalf("ReconcileOnce resume: %v", err)
	}
	if len(actions) != 1 || actions[0].Type != controlplane.ActionMigrateTier || actions[0].TargetTier != controlplane.TierCold {
		t.Fatalf("expected resumed TierCold migration, got %+v", actions)
	}

	done, err := ctrl.GetPartition(ctx, partID)
	if err != nil {
		t.Fatalf("GetPartition after resume: %v", err)
	}
	if done.State != controlplane.PartitionActive || done.Tier != controlplane.TierCold || done.Epoch != 2 {
		t.Fatalf("expected Active TierCold Epoch=2 after resume, got %+v", done)
	}

	// Verify writes succeed on Epoch 2 and Epoch 1 data is preserved.
	if _, err := primary.Propose(ctx, "irrev-2", []byte("k/b=v2"), nil); err != nil {
		t.Fatalf("Propose on Epoch 2 after resume: %v", err)
	}
	if err := primary.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}, func(db *treedb.DB) error {
		v1, err := db.Get([]byte("k/a"))
		if err != nil || string(v1) != "v1" {
			return fmt.Errorf("k/a=%q err=%v", string(v1), err)
		}
		v2, err := db.Get([]byte("k/b"))
		if err != nil || string(v2) != "v2" {
			return fmt.Errorf("k/b=%q err=%v", string(v2), err)
		}
		return nil
	}); err != nil {
		t.Fatalf("read check after irreversible recovery: %v", err)
	}
}

func TestLocalExecutor_PreSealDemoteFailureRestoresReplicaTailing(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	backend := objstore.NewMemoryBackend()
	store := controlplane.NewMemoryStore()
	exec := newLiveLocalExecutor(t, backend, "preseal-restore")

	ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store:    store,
		Executor: exec,
	})
	if err != nil {
		t.Fatalf("NewController: %v", err)
	}
	register3AZNodes(t, ctx, ctrl)

	const partID = "p-preseal"
	desc, err := ctrl.CreatePartition(ctx, partID, controlplane.TierHot)
	if err != nil {
		t.Fatalf("CreatePartition: %v", err)
	}
	primary, err := exec.MountPartition(ctx, desc)
	if err != nil {
		t.Fatalf("MountPartition: %v", err)
	}

	// Call DemoteToCold with an already-canceled context so primary.Demote fails
	// BEFORE sealing Epoch 1. Replica tailing MUST be restored!
	canceledCtx, cancelNow := context.WithCancel(ctx)
	cancelNow()
	derr := exec.DemoteToCold(canceledCtx, desc, 2)
	if derr == nil {
		t.Fatalf("expected context.Canceled error")
	}
	if controlplane.IsIrreversibleTransition(derr) {
		t.Fatalf("pre-seal context cancellation must NOT be marked irreversible: %v", derr)
	}

	// Propose a new write on Epoch 1 and confirm the warm standby replica still
	// automatically tails it!
	if _, err := primary.Propose(ctx, "after-preseal-1", []byte("k/tail=alive"), nil); err != nil {
		t.Fatalf("Propose after pre-seal failure: %v", err)
	}
	repID := desc.ReplicaNodeIDs[0]
	repHost, ok := exec.ReplicaHost(partID, repID)
	if !ok {
		t.Fatalf("replica %s missing", repID)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		var got string
		err := repHost.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(db *treedb.DB) error {
			v, gerr := db.Get([]byte("k/tail"))
			if gerr != nil {
				return gerr
			}
			got = string(v)
			return nil
		})
		if err == nil && got == "alive" {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("warm standby replica %s did not resume tailing after pre-seal DemoteToCold failure", repID)
}

// =============================================================================
// Finding #3: Fence concurrent execution of the same prepared migration.
// =============================================================================

type blockingMigrationExecutor struct {
	controlplane.NoopExecutor
	started       chan struct{}
	release       chan struct{}
	startOnce     sync.Once
	activeCount   atomic.Int32
	maxConcurrent atomic.Int32
	totalCalls    atomic.Int32
}

func (b *blockingMigrationExecutor) DemoteToCold(ctx context.Context, _ *controlplane.PartitionDescriptor, _ uint64) error {
	b.totalCalls.Add(1)
	cur := b.activeCount.Add(1)
	defer b.activeCount.Add(-1)
	for {
		prev := b.maxConcurrent.Load()
		if cur <= prev || b.maxConcurrent.CompareAndSwap(prev, cur) {
			break
		}
	}
	b.startOnce.Do(func() { close(b.started) })
	select {
	case <-b.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestController_ConcurrentMigrateTierAndReconcileMutualExclusion(t *testing.T) {
	ctx := context.Background()
	clk := newTestClock(time.Date(2026, 12, 16, 19, 0, 0, 0, time.UTC))
	store := controlplane.NewMemoryStore()

	exec := &blockingMigrationExecutor{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}

	ctrlA, err := controlplane.NewController(controlplane.ControllerConfig{
		Store:             store,
		Executor:          exec,
		ControllerID:      "ctrl-A",
		MigrationLeaseTTL: 30 * time.Second,
		Clock:             clk.Now,
	})
	if err != nil {
		t.Fatalf("NewController A: %v", err)
	}
	ctrlB, err := controlplane.NewController(controlplane.ControllerConfig{
		Store:             store,
		Executor:          exec,
		ControllerID:      "ctrl-B",
		MigrationLeaseTTL: 30 * time.Second,
		Clock:             clk.Now,
	})
	if err != nil {
		t.Fatalf("NewController B: %v", err)
	}
	register3AZNodes(t, ctx, ctrlA)
	if _, err := ctrlA.CreatePartition(ctx, "p-conc", controlplane.TierHot); err != nil {
		t.Fatalf("CreatePartition: %v", err)
	}

	// Start MigrateTier on ctrlA (blocks inside executor while holding active claim lease).
	doneA := make(chan error, 1)
	go func() {
		_, merr := ctrlA.MigrateTier(ctx, "p-conc", controlplane.TierCold)
		doneA <- merr
	}()

	<-exec.started

	// While ctrlA holds the live migration lease:
	// 1) Competing MigrateTier on ctrlB MUST fail with ErrMigrationInProgress.
	if _, err := ctrlB.MigrateTier(ctx, "p-conc", controlplane.TierCold); !errors.Is(err, controlplane.ErrMigrationInProgress) {
		t.Fatalf("expected ErrMigrationInProgress while lease active, got %v", err)
	}

	// 2) Concurrent ReconcileOnce on ctrlB MUST NOT overlap execution or clobber ctrlA's claim!
	recActions, err := ctrlB.ReconcileOnce(ctx)
	if err != nil {
		t.Fatalf("ctrlB.ReconcileOnce: %v", err)
	}
	if len(recActions) != 0 {
		t.Fatalf("expected 0 actions from ctrlB while ctrlA holds active lease, got %+v", recActions)
	}

	// Release ctrlA and verify clean commit with strictly 1 executor invocation.
	close(exec.release)
	if err := <-doneA; err != nil {
		t.Fatalf("ctrlA.MigrateTier failed: %v", err)
	}
	if exec.maxConcurrent.Load() != 1 || exec.totalCalls.Load() != 1 {
		t.Fatalf("expected mutual exclusion (maxConcurrent=1, totalCalls=1), got max=%d total=%d",
			exec.maxConcurrent.Load(), exec.totalCalls.Load())
	}

	finalPart, err := ctrlA.GetPartition(ctx, "p-conc")
	if err != nil {
		t.Fatalf("GetPartition: %v", err)
	}
	if finalPart.State != controlplane.PartitionActive || finalPart.Tier != controlplane.TierCold || finalPart.Epoch != 2 {
		t.Fatalf("unexpected final partition state: %+v", finalPart)
	}

	// Also verify expired-lease takeover fences a stalled worker's late commit!
	exec2 := &blockingMigrationExecutor{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	ctrl1, _ := controlplane.NewController(controlplane.ControllerConfig{
		Store:             store,
		Executor:          exec2,
		ControllerID:      "stalled-ctrl",
		MigrationLeaseTTL: 10 * time.Second,
		Clock:             clk.Now,
	})
	ctrl2, _ := controlplane.NewController(controlplane.ControllerConfig{
		Store:             store,
		Executor:          controlplane.NoopExecutor{},
		ControllerID:      "takeover-ctrl",
		MigrationLeaseTTL: 10 * time.Second,
		Clock:             clk.Now,
	})
	if _, err := ctrl1.CreatePartition(ctx, "p-lease", controlplane.TierHot); err != nil {
		t.Fatalf("CreatePartition p-lease: %v", err)
	}

	stalledDone := make(chan error, 1)
	go func() {
		_, merr := ctrl1.MigrateTier(ctx, "p-lease", controlplane.TierCold)
		stalledDone <- merr
	}()
	<-exec2.started

	// Expire stalled-ctrl's lease and let takeover-ctrl resume + commit via ReconcileOnce.
	clk.Advance(15 * time.Second)
	for _, nid := range []string{"node-a", "node-b", "node-c"} {
		_, _ = ctrl2.Heartbeat(ctx, controlplane.HeartbeatRequest{NodeID: nid})
	}
	if _, err := ctrl2.ReconcileOnce(ctx); err != nil {
		t.Fatalf("takeover ReconcileOnce: %v", err)
	}

	// Unblock stalled-ctrl: its late commit MUST be fenced with ErrConflict!
	close(exec2.release)
	if err := <-stalledDone; !errors.Is(err, controlplane.ErrConflict) {
		t.Fatalf("expected stalled worker late commit to fail with ErrConflict, got %v", err)
	}
}

// =============================================================================
// Finding #4: Revalidate planned actions inside CAS prepare; skip stale actions.
// =============================================================================

type hookOnNthLoadStore struct {
	controlplane.MetadataStore
	mu       sync.Mutex
	loads    int
	hookAt   int
	hookFunc func()
}

func (s *hookOnNthLoadStore) Load(ctx context.Context) (*controlplane.ClusterState, string, error) {
	s.mu.Lock()
	s.loads++
	shouldFire := s.loads == s.hookAt && s.hookFunc != nil
	fn := s.hookFunc
	if shouldFire {
		s.hookFunc = nil
	}
	s.mu.Unlock()

	if shouldFire {
		fn()
	}
	return s.MetadataStore.Load(ctx)
}

func TestController_StalePlannedActionSkippedOnConcurrentStateChange(t *testing.T) {
	ctx := context.Background()
	clk := newTestClock(time.Date(2026, 12, 16, 20, 0, 0, 0, time.UTC))
	baseStore := controlplane.NewMemoryStore()
	exec := &recordingExecutor{}

	ctrlSetup, err := controlplane.NewController(controlplane.ControllerConfig{
		Store:          baseStore,
		Executor:       exec,
		SuspectTimeout: 10 * time.Second,
		DeadTimeout:    30 * time.Second,
		Clock:          clk.Now,
	})
	if err != nil {
		t.Fatalf("NewController setup: %v", err)
	}
	register3AZNodes(t, ctx, ctrlSetup)

	part, err := ctrlSetup.CreatePartition(ctx, "p-stale", controlplane.TierHot)
	if err != nil {
		t.Fatalf("CreatePartition: %v", err)
	}
	origPrimary := part.PrimaryNodeID

	// Mark origPrimary Dead in store while peers stay Healthy.
	clk.Advance(40 * time.Second)
	for _, nid := range []string{"node-a", "node-b", "node-c"} {
		if nid == origPrimary {
			continue
		}
		if _, err := ctrlSetup.Heartbeat(ctx, controlplane.HeartbeatRequest{NodeID: nid}); err != nil {
			t.Fatalf("Heartbeat: %v", err)
		}
	}
	if _, err := ctrlSetup.EvaluateHealth(ctx, clk.Now()); err != nil {
		t.Fatalf("EvaluateHealth: %v", err)
	}

	// ReconcileOnce Load sequence:
	//   Load 1: check PartitionMigrating (none)
	//   Load 2: EvaluateHealth (already dead -> no change)
	//   Load 3: load state for PlanReconcile (plans ActionFailoverPrimary off origPrimary!)
	//   Load 4: executePlannedAction -> mutateState CAS prepare!
	// Inject a concurrent Heartbeat reviving origPrimary right before Load 4!
	hooked := &hookOnNthLoadStore{
		MetadataStore: baseStore,
		hookAt:        4,
		hookFunc: func() {
			_, _ = ctrlSetup.Heartbeat(ctx, controlplane.HeartbeatRequest{NodeID: origPrimary})
		},
	}

	ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store:          hooked,
		Executor:       exec,
		SuspectTimeout: 10 * time.Second,
		DeadTimeout:    30 * time.Second,
		Clock:          clk.Now,
	})
	if err != nil {
		t.Fatalf("NewController hooked: %v", err)
	}

	actions, err := ctrl.ReconcileOnce(ctx)
	if err != nil {
		t.Fatalf("ReconcileOnce should skip stale action cleanly, got err=%v", err)
	}
	if len(actions) != 0 {
		t.Fatalf("expected stale ActionFailoverPrimary to be skipped, got %+v", actions)
	}
	if exec.failoverCalls != 0 {
		t.Fatalf("expected 0 executor failover calls for stale action, got %d", exec.failoverCalls)
	}
	after, err := ctrlSetup.GetPartition(ctx, "p-stale")
	if err != nil {
		t.Fatalf("GetPartition: %v", err)
	}
	if after.PrimaryNodeID != origPrimary || after.Epoch != 1 {
		t.Fatalf("expected partition untouched after skipping stale action, got %+v", after)
	}
}

// =============================================================================
// Finding #5: Real Safekeeper membership change in ReplaceSafekeeper +
// fail-closed ErrUnsupportedOperation when unsupported.
// =============================================================================

type voterChangingLoglet struct {
	mu      sync.Mutex
	partID  string
	epoch   uint64
	ops     []string
	failAdd bool
}

func (v *voterChangingLoglet) Tier() virtuallog.Tier { return virtuallog.TierHotSafekeeper }
func (v *voterChangingLoglet) Epoch() uint64         { return v.epoch }
func (v *voterChangingLoglet) PartitionID() string   { return v.partID }
func (v *voterChangingLoglet) Append(_ context.Context, _ replication.CommandEnvelope) (replication.Watermark, error) {
	return replication.Watermark{}, nil
}
func (v *voterChangingLoglet) ReadRange(_ context.Context, _ uint64, _ int) ([]virtuallog.Record, error) {
	return nil, nil
}
func (v *voterChangingLoglet) Seal(_ context.Context) (uint64, error) { return 0, nil }
func (v *voterChangingLoglet) Watermark(_ context.Context) (replication.Watermark, error) {
	return replication.Watermark{PartitionID: v.partID, Epoch: v.epoch}, nil
}
func (v *voterChangingLoglet) Close() error { return nil }

func (v *voterChangingLoglet) AddVoter(_ context.Context, nodeID, addr string) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.failAdd {
		return errors.New("injected AddVoter failure")
	}
	v.ops = append(v.ops, "add:"+nodeID+"@"+addr)
	return nil
}

func (v *voterChangingLoglet) RemoveNode(_ context.Context, nodeID string) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.ops = append(v.ops, "remove:"+nodeID)
	return nil
}

func TestLocalExecutor_ReplaceSafekeeper_FailClosedAndRealMembershipChange(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	t.Run("FailClosedWhenUnmountedOrUnsupported", func(t *testing.T) {
		backend := objstore.NewMemoryBackend()
		exec := newLiveLocalExecutor(t, backend, "sk-unsupported")

		desc := &controlplane.PartitionDescriptor{
			PartitionID:       "p-sk-1",
			Tier:              controlplane.TierHot,
			Epoch:             1,
			PrimaryNodeID:     "node-a",
			SafekeeperNodeIDs: []string{"node-a", "node-b", "node-c"},
		}
		// Unmounted -> ErrNotFound (never fakes success!).
		if err := exec.ReplaceSafekeeper(ctx, desc, "node-a", "node-d"); !errors.Is(err, controlplane.ErrNotFound) {
			t.Fatalf("expected ErrNotFound for unmounted partition, got %v", err)
		}

		// Mounted with default safekeeper.Loglet and no SafekeeperChanger -> ErrUnsupportedOperation!
		if _, err := exec.MountPartition(ctx, desc); err != nil {
			t.Fatalf("MountPartition: %v", err)
		}
		if err := exec.ReplaceSafekeeper(ctx, desc, "node-a", "node-d"); !errors.Is(err, controlplane.ErrUnsupportedOperation) {
			t.Fatalf("expected ErrUnsupportedOperation when live confchange unsupported, got %v", err)
		}
	})

	t.Run("VoterChangerAddBeforeRemove", func(t *testing.T) {
		backend := objstore.NewMemoryBackend()
		stub := &voterChangingLoglet{partID: "p-sk-vc", epoch: 1}
		exec, err := controlplane.NewLocalVirtualLogExecutor(controlplane.LocalVirtualLogExecutorConfig{
			BaseDir:     t.TempDir(),
			Backend:     backend,
			Prefix:      "sk-vc",
			ApplyFunc:   kvApplyFunc,
			ApplierOpts: replication.Options{Sync: true},
			OpenHotLoglet: func(_ context.Context, _ string, _ uint64, _ []string) (virtuallog.Loglet, error) {
				return stub, nil
			},
			SafekeeperAddrResolver: func(nodeID string) string { return "10.9.0.4:7100" },
		})
		if err != nil {
			t.Fatalf("NewLocalVirtualLogExecutor: %v", err)
		}
		t.Cleanup(func() { _ = exec.Close() })

		desc := &controlplane.PartitionDescriptor{
			PartitionID:       "p-sk-vc",
			Tier:              controlplane.TierHot,
			Epoch:             1,
			PrimaryNodeID:     "node-a",
			SafekeeperNodeIDs: []string{"node-a", "node-b", "node-c"},
		}
		if _, err := exec.MountPartition(ctx, desc); err != nil {
			t.Fatalf("MountPartition: %v", err)
		}
		if err := exec.ReplaceSafekeeper(ctx, desc, "node-a", "node-d"); err != nil {
			t.Fatalf("ReplaceSafekeeper: %v", err)
		}
		stub.mu.Lock()
		gotOps := append([]string(nil), stub.ops...)
		stub.mu.Unlock()
		if len(gotOps) != 2 || gotOps[0] != "add:node-d@10.9.0.4:7100" || gotOps[1] != "remove:node-a" {
			t.Fatalf("expected AddVoter before RemoveNode, got %v", gotOps)
		}
	})

	t.Run("InjectableSafekeeperChangerWithController", func(t *testing.T) {
		clk := newTestClock(time.Date(2026, 12, 16, 20, 30, 0, 0, time.UTC))
		backend := objstore.NewMemoryBackend()
		store := controlplane.NewMemoryStore()

		var replaced []string
		exec, err := controlplane.NewLocalVirtualLogExecutor(controlplane.LocalVirtualLogExecutorConfig{
			BaseDir:     t.TempDir(),
			Backend:     backend,
			Prefix:      "sk-custom",
			ApplyFunc:   kvApplyFunc,
			ApplierOpts: replication.Options{Sync: true},
			OpenHotLoglet: func(_ context.Context, partID string, epoch uint64, _ []string) (virtuallog.Loglet, error) {
				return &voterChangingLoglet{partID: partID, epoch: epoch}, nil
			},
			SafekeeperChanger: controlplane.SafekeeperMembershipChangerFunc(
				func(_ context.Context, _ *controlplane.PartitionDescriptor, _ virtuallog.Loglet, oldID, newID string) error {
					replaced = append(replaced, oldID+"->"+newID)
					return nil
				},
			),
		})
		if err != nil {
			t.Fatalf("NewLocalVirtualLogExecutor: %v", err)
		}
		t.Cleanup(func() { _ = exec.Close() })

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
		// Register 3 compute+safekeeper nodes + 1 dedicated replacement safekeeper in az-a.
		register3AZNodes(t, ctx, ctrl)
		if _, err := ctrl.RegisterNode(ctx, controlplane.NodeInfo{
			NodeID: "sk-spare", AZ: "az-a", SafekeeperAddr: "10.0.1.9:7100",
			Role: controlplane.NodeRoleSafekeeper, DiskCapacityBytes: 1000,
		}); err != nil {
			t.Fatalf("RegisterNode sk-spare: %v", err)
		}

		// Create partition on Hot; kill one non-primary safekeeper (node-b or node-c)
		// after placing replicas only on compute nodes so Priority 1 hits ReplaceSafekeeper.
		desc, err := ctrl.CreatePartition(ctx, "p-sk-ctrl", controlplane.TierHot)
		if err != nil {
			t.Fatalf("CreatePartition: %v", err)
		}
		if _, err := exec.MountPartition(ctx, desc); err != nil {
			t.Fatalf("MountPartition: %v", err)
		}

		// Find a safekeeper that is NOT the primary and mark it Dead.
		deadSK := ""
		for _, id := range desc.SafekeeperNodeIDs {
			if id != desc.PrimaryNodeID {
				deadSK = id
				break
			}
		}
		clk.Advance(40 * time.Second)
		for _, nid := range []string{"node-a", "node-b", "node-c", "sk-spare"} {
			if nid == deadSK {
				continue
			}
			_, _ = ctrl.Heartbeat(ctx, controlplane.HeartbeatRequest{NodeID: nid})
		}

		actions, err := ctrl.ReconcileOnce(ctx)
		if err != nil {
			t.Fatalf("ReconcileOnce replace safekeeper: %v", err)
		}
		if len(actions) != 1 || actions[0].Type != controlplane.ActionReplaceSafekeeper {
			t.Fatalf("expected ActionReplaceSafekeeper, got %+v", actions)
		}
		if len(replaced) != 1 || replaced[0] != deadSK+"->sk-spare" {
			t.Fatalf("expected live SafekeeperChanger call %s->sk-spare, got %v", deadSK, replaced)
		}
	})
}

// =============================================================================
// Finding #6: Mount former primary as warm standby via AddReplica BEFORE
// advertising it in ReplicaNodeIDs during ActionRebalancePrimary.
// =============================================================================

type addReplicaTrackingExecutor struct {
	controlplane.NoopExecutor
	mu         sync.Mutex
	failAddFor string
	added      []string
}

func (e *addReplicaTrackingExecutor) AddReplica(_ context.Context, _ *controlplane.PartitionDescriptor, nodeID string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if nodeID == e.failAddFor {
		return errors.New("injected AddReplica failure")
	}
	e.added = append(e.added, nodeID)
	return nil
}

func TestController_RebalancePrimaryMountsFormerPrimaryBeforeAdvertising(t *testing.T) {
	runSubtest := func(t *testing.T, failMount bool) {
		ctx := context.Background()
		clk := newTestClock(time.Date(2026, 12, 16, 21, 0, 0, 0, time.UTC))
		store := controlplane.NewMemoryStore()

		exec := &addReplicaTrackingExecutor{}
		if failMount {
			exec.failAddFor = "node-a"
		}

		cfg := controlplane.DefaultPlannerConfig()
		cfg.MinImbalanceDelta = 2
		cfg.MoveCooldown = 5 * time.Minute
		cfg.MaxMovesPerCycle = 1

		ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
			Store:          store,
			Executor:       exec,
			PlannerConfig:  cfg,
			SuspectTimeout: 30 * time.Minute,
			DeadTimeout:    60 * time.Minute,
			Clock:          clk.Now,
		})
		if err != nil {
			t.Fatalf("NewController: %v", err)
		}
		register3AZNodes(t, ctx, ctrl)

		// Put 3 Hot partitions primary on node-a with warm standbys on node-b & node-c,
		// all past cooldown -> ReconcileOnce rebalances p1 primary from node-a onto
		// existing standby node-b (preserving 3-AZ coverage!).
		st, tok, err := store.Load(ctx)
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		past := clk.Now().Add(-10 * time.Minute)
		for _, id := range []string{"p1", "p2", "p3"} {
			st.Partitions[id] = &controlplane.PartitionDescriptor{
				PartitionID:       id,
				Tier:              controlplane.TierHot,
				Epoch:             1,
				PrimaryNodeID:     "node-a",
				ReplicaNodeIDs:    []string{"node-b", "node-c"},
				SafekeeperNodeIDs: []string{"node-a", "node-b", "node-c"},
				State:             controlplane.PartitionActive,
				LastMovedAt:       past,
				LastWriteAt:       clk.Now(),
				Version:           1,
			}
		}
		st.Version++
		if _, err := store.CompareAndSwap(ctx, tok, st); err != nil {
			t.Fatalf("seed partitions: %v", err)
		}

		actions, err := ctrl.ReconcileOnce(ctx)
		if err != nil {
			t.Fatalf("ReconcileOnce: %v", err)
		}
		if len(actions) != 1 || actions[0].Type != controlplane.ActionRebalancePrimary || actions[0].NewNodeID != "node-b" {
			t.Fatalf("expected ActionRebalancePrimary node-a -> node-b, got %+v", actions)
		}

		p1, err := ctrl.GetPartition(ctx, "p1")
		if err != nil {
			t.Fatalf("GetPartition p1: %v", err)
		}
		if p1.PrimaryNodeID != "node-b" || p1.Epoch != 2 {
			t.Fatalf("expected p1 primary=node-b epoch=2, got %+v", p1)
		}

		hasOldPrimary := false
		for _, r := range p1.ReplicaNodeIDs {
			if r == "node-a" {
				hasOldPrimary = true
			}
		}
		if failMount {
			if hasOldPrimary {
				t.Fatalf("old primary node-a must NOT be advertised in ReplicaNodeIDs when AddReplica failed: %+v", p1.ReplicaNodeIDs)
			}
		} else {
			if !hasOldPrimary {
				t.Fatalf("expected old primary node-a in ReplicaNodeIDs after AddReplica succeeded, got %+v", p1.ReplicaNodeIDs)
			}
			if len(exec.added) != 1 || exec.added[0] != "node-a" {
				t.Fatalf("expected AddReplica(node-a) to be invoked before advertising, got %v", exec.added)
			}
		}
	}

	t.Run("MountsFormerPrimaryViaAddReplica", func(t *testing.T) { runSubtest(t, false) })
	t.Run("DoesNotAdvertiseFormerPrimaryWhenAddReplicaFails", func(t *testing.T) { runSubtest(t, true) })
}

// =============================================================================
// Finding #7: Handle follower FollowEpoch failures before closing oldLoglet;
// drop broken replicas from runtime and Controller metadata.
// =============================================================================

func TestLocalExecutor_FollowEpochFailureDropsBrokenReplicaAndControllerRemovesIt(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	clk := newTestClock(time.Date(2026, 12, 16, 22, 0, 0, 0, time.UTC))
	backend := objstore.NewMemoryBackend()
	store := controlplane.NewMemoryStore()
	exec := newLiveLocalExecutor(t, backend, "follow-drop")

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

	const partID = "p-follow-drop"
	desc1, err := ctrl.CreatePartition(ctx, partID, controlplane.TierHot)
	if err != nil {
		t.Fatalf("CreatePartition: %v", err)
	}
	origPrimary, err := exec.MountPartition(ctx, desc1)
	if err != nil {
		t.Fatalf("MountPartition: %v", err)
	}
	if _, err := origPrimary.Propose(ctx, "fd-1", []byte("k/1=v1"), nil); err != nil {
		t.Fatalf("Propose: %v", err)
	}

	// Sabotage the second replica so its FollowEpoch fails with ErrClosed while
	// the first replica is promoted to primary!
	if len(desc1.ReplicaNodeIDs) != 2 {
		t.Fatalf("expected 2 replicas, got %v", desc1.ReplicaNodeIDs)
	}
	// Deterministic failover selects the lexicographically smallest healthy standby
	// when loads are equal; close the lexicographically larger replica so it is
	// the surviving follower whose FollowEpoch fails!
	promoteRep, brokenRep := desc1.ReplicaNodeIDs[0], desc1.ReplicaNodeIDs[1]
	if brokenRep < promoteRep {
		promoteRep, brokenRep = brokenRep, promoteRep
	}
	brokenHost, ok := exec.ReplicaHost(partID, brokenRep)
	if !ok {
		t.Fatalf("missing replica host %s", brokenRep)
	}
	brokenHost.StopTailing()
	if err := brokenHost.CloseLocalOnly(); err != nil {
		t.Fatalf("sabotage CloseLocalOnly(%s): %v", brokenRep, err)
	}

	// Fail over off desc1.PrimaryNodeID -> promotes promoteRep, drops brokenRep!
	clk.Advance(40 * time.Second)
	for _, nid := range []string{"node-a", "node-b", "node-c"} {
		if nid == desc1.PrimaryNodeID {
			continue
		}
		_, _ = ctrl.Heartbeat(ctx, controlplane.HeartbeatRequest{NodeID: nid})
	}

	actions, err := ctrl.ReconcileOnce(ctx)
	if err != nil {
		t.Fatalf("ReconcileOnce failover: %v", err)
	}
	if len(actions) == 0 || actions[0].Type != controlplane.ActionFailoverPrimary {
		t.Fatalf("expected ActionFailoverPrimary, got %+v", actions)
	}

	// Broken replica MUST be removed from LocalVirtualLogExecutor AND Controller metadata!
	if _, stillMounted := exec.ReplicaHost(partID, brokenRep); stillMounted {
		t.Fatalf("broken replica %s must be removed from LocalVirtualLogExecutor runtime", brokenRep)
	}
	desc2, err := ctrl.GetPartition(ctx, partID)
	if err != nil {
		t.Fatalf("GetPartition: %v", err)
	}
	if desc2.PrimaryNodeID != promoteRep || desc2.Epoch != 2 {
		t.Fatalf("expected primary=%s epoch=2, got %+v", promoteRep, desc2)
	}
	for _, repID := range desc2.ReplicaNodeIDs {
		if repID == brokenRep {
			t.Fatalf("broken replica %s must NOT remain advertised in ReplicaNodeIDs: %+v", brokenRep, desc2.ReplicaNodeIDs)
		}
	}
}

// =============================================================================
// Finding #8: Safe storage path validation rejects traversal and unsafe IDs.
// =============================================================================

func TestSafeIDAndPathContainmentValidation(t *testing.T) {
	ctx := context.Background()
	store := controlplane.NewMemoryStore()
	exec := newLiveLocalExecutor(t, objstore.NewMemoryBackend(), "safe-paths")
	ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store:    store,
		Executor: exec,
	})
	if err != nil {
		t.Fatalf("NewController: %v", err)
	}
	register3AZNodes(t, ctx, ctrl)

	badIDs := []string{
		"",
		".",
		"..",
		"../escape",
		"/p",
		"a/b",
		`a\b`,
		"-leading-dash",
		"bad\x00id",
		"bad\nid",
	}

	for _, bad := range badIDs {
		if _, err := ctrl.RegisterNode(ctx, controlplane.NodeInfo{
			NodeID: bad, AZ: "az-a", Role: controlplane.NodeRoleCombined,
		}); !errors.Is(err, controlplane.ErrInvalidArgument) {
			t.Fatalf("RegisterNode(%q): expected ErrInvalidArgument, got %v", bad, err)
		}
		if _, err := ctrl.Heartbeat(ctx, controlplane.HeartbeatRequest{NodeID: bad}); !errors.Is(err, controlplane.ErrInvalidArgument) {
			t.Fatalf("Heartbeat(%q): expected ErrInvalidArgument, got %v", bad, err)
		}
		if _, err := ctrl.CreatePartition(ctx, bad, controlplane.TierCold); !errors.Is(err, controlplane.ErrInvalidArgument) {
			t.Fatalf("CreatePartition(%q): expected ErrInvalidArgument, got %v", bad, err)
		}
		if _, err := ctrl.GetPartition(ctx, bad); !errors.Is(err, controlplane.ErrInvalidArgument) {
			t.Fatalf("GetPartition(%q): expected ErrInvalidArgument, got %v", bad, err)
		}
		if _, err := ctrl.RoutePartition(ctx, bad); !errors.Is(err, controlplane.ErrInvalidArgument) {
			t.Fatalf("RoutePartition(%q): expected ErrInvalidArgument, got %v", bad, err)
		}
		if _, err := ctrl.MigrateTier(ctx, bad, controlplane.TierCold); !errors.Is(err, controlplane.ErrInvalidArgument) {
			t.Fatalf("MigrateTier(%q): expected ErrInvalidArgument, got %v", bad, err)
		}
		if _, err := exec.MountPartition(ctx, &controlplane.PartitionDescriptor{
			PartitionID: bad, Tier: controlplane.TierCold, Epoch: 1, PrimaryNodeID: "node-a",
		}); !errors.Is(err, controlplane.ErrInvalidArgument) {
			t.Fatalf("MountPartition(partID=%q): expected ErrInvalidArgument, got %v", bad, err)
		}
		if _, err := exec.MountPartition(ctx, &controlplane.PartitionDescriptor{
			PartitionID: "valid-part", Tier: controlplane.TierCold, Epoch: 1, PrimaryNodeID: bad,
		}); !errors.Is(err, controlplane.ErrInvalidArgument) {
			t.Fatalf("MountPartition(nodeID=%q): expected ErrInvalidArgument, got %v", bad, err)
		}
		if err := exec.AddReplica(ctx, &controlplane.PartitionDescriptor{PartitionID: "valid-part"}, bad); !errors.Is(err, controlplane.ErrInvalidArgument) {
			t.Fatalf("AddReplica(nodeID=%q): expected ErrInvalidArgument, got %v", bad, err)
		}
		if err := exec.PromoteReplica(ctx, &controlplane.PartitionDescriptor{PartitionID: "valid-part"}, bad, 2); !errors.Is(err, controlplane.ErrInvalidArgument) {
			t.Fatalf("PromoteReplica(nodeID=%q): expected ErrInvalidArgument, got %v", bad, err)
		}
		if err := exec.ReplaceSafekeeper(ctx, &controlplane.PartitionDescriptor{PartitionID: "valid-part"}, bad, "node-b"); !errors.Is(err, controlplane.ErrInvalidArgument) {
			t.Fatalf("ReplaceSafekeeper(old=%q): expected ErrInvalidArgument, got %v", bad, err)
		}
		if err := exec.ReplaceSafekeeper(ctx, &controlplane.PartitionDescriptor{PartitionID: "valid-part"}, "node-a", bad); !errors.Is(err, controlplane.ErrInvalidArgument) {
			t.Fatalf("ReplaceSafekeeper(new=%q): expected ErrInvalidArgument, got %v", bad, err)
		}
	}
}

// =============================================================================
// Follow-up Codex P1: Warm-standby promotion must export a durable snapshot cut
// covering all drained post-checkpoint predecessor writes BEFORE retiring
// oldLoglet so subsequently added fresh standbys retain full history.
// =============================================================================

func TestLocalExecutor_WarmStandbyPromotionExportsSnapshotForNewReplica(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	clk := newTestClock(time.Date(2026, 12, 16, 23, 0, 0, 0, time.UTC))
	backend := objstore.NewMemoryBackend()
	store := controlplane.NewMemoryStore()
	exec := newLiveLocalExecutor(t, backend, "post-promote-snap")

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

	const partID = "p-post-cut"
	desc1, err := ctrl.CreatePartition(ctx, partID, controlplane.TierHot)
	if err != nil {
		t.Fatalf("CreatePartition: %v", err)
	}
	origPrimary, err := exec.MountPartition(ctx, desc1)
	if err != nil {
		t.Fatalf("MountPartition: %v", err)
	}

	// 1. Write pre-checkpoint keys and publish an earlier snapshot cut.
	for i := 0; i < 3; i++ {
		if _, err := origPrimary.Propose(ctx, fmt.Sprintf("pre-%d", i), []byte(fmt.Sprintf("k/pre-%d=preval-%d", i, i)), nil); err != nil {
			t.Fatalf("Propose pre/%d: %v", i, err)
		}
	}
	if _, _, err := origPrimary.CheckpointCut(ctx); err != nil {
		t.Fatalf("initial CheckpointCut: %v", err)
	}

	// 2. Write post-checkpoint keys on Epoch 1 WITHOUT exporting another snapshot.
	for i := 0; i < 4; i++ {
		if _, err := origPrimary.Propose(ctx, fmt.Sprintf("post-%d", i), []byte(fmt.Sprintf("k/post-%d=postval-%d", i, i)), nil); err != nil {
			t.Fatalf("Propose post/%d: %v", i, err)
		}
	}

	// 3. Fail over off Epoch 1 primary onto a warm standby (Epoch 2).
	clk.Advance(40 * time.Second)
	for _, nid := range []string{"node-a", "node-b", "node-c"} {
		if nid == desc1.PrimaryNodeID {
			continue
		}
		_, _ = ctrl.Heartbeat(ctx, controlplane.HeartbeatRequest{NodeID: nid})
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
		t.Fatalf("GetPartition desc2: %v", err)
	}
	promotedPrimary, ok := exec.PrimaryHost(partID)
	if !ok {
		t.Fatalf("promoted primary missing")
	}
	if _, err := promotedPrimary.Propose(ctx, "e2-0", []byte("k/e2-0=e2val-0"), nil); err != nil {
		t.Fatalf("Propose e2-0: %v", err)
	}

	// 4. Add a brand-new replica on fresh node-d (cold-mounts from Backend snapshot
	// + Epoch 2 Loglet). Because promotion published a durable snapshot cut before
	// retiring Epoch 1's WAL, node-d MUST have ALL pre- AND post-checkpoint Epoch 1
	// keys as well as Epoch 2 writes!
	if err := exec.AddReplica(ctx, desc2, "node-d"); err != nil {
		t.Fatalf("AddReplica node-d: %v", err)
	}
	freshRep, ok := exec.ReplicaHost(partID, "node-d")
	if !ok {
		t.Fatalf("fresh replica node-d missing")
	}
	if _, err := freshRep.SyncOnce(ctx); err != nil {
		t.Fatalf("freshRep.SyncOnce: %v", err)
	}

	verifyAllKeys := func(host *virtuallog.PartitionHost, consistency virtuallog.ReadConsistency) error {
		return host.Read(ctx, virtuallog.ReadOptions{Consistency: consistency}, func(db *treedb.DB) error {
			for i := 0; i < 3; i++ {
				got, err := db.Get([]byte(fmt.Sprintf("k/pre-%d", i)))
				if err != nil || string(got) != fmt.Sprintf("preval-%d", i) {
					return fmt.Errorf("k/pre-%d = %q err=%v", i, string(got), err)
				}
			}
			for i := 0; i < 4; i++ {
				got, err := db.Get([]byte(fmt.Sprintf("k/post-%d", i)))
				if err != nil || string(got) != fmt.Sprintf("postval-%d", i) {
					return fmt.Errorf("k/post-%d = %q err=%v", i, string(got), err)
				}
			}
			got, err := db.Get([]byte("k/e2-0"))
			if err != nil || string(got) != "e2val-0" {
				return fmt.Errorf("k/e2-0 = %q err=%v", string(got), err)
			}
			return nil
		})
	}

	if err := verifyAllKeys(freshRep, virtuallog.ReadEventual); err != nil {
		t.Fatalf("fresh replica missing post-checkpoint predecessor writes: %v", err)
	}

	// 5. Promote fresh node-d to Primary (Epoch 3) and confirm all history is retained!
	desc2WithFresh := desc2.Clone()
	desc2WithFresh.ReplicaNodeIDs = append(desc2WithFresh.ReplicaNodeIDs, "node-d")
	if err := exec.PromoteReplica(ctx, desc2WithFresh, "node-d", 3); err != nil {
		t.Fatalf("PromoteReplica node-d epoch 3: %v", err)
	}
	nodeDPrimary, ok := exec.PrimaryHost(partID)
	if !ok {
		t.Fatalf("node-d primary missing after Epoch 3 promotion")
	}
	if err := verifyAllKeys(nodeDPrimary, virtuallog.ReadLinearizable); err != nil {
		t.Fatalf("promoted fresh node-d lost predecessor history: %v", err)
	}
}

// =============================================================================
// Follow-up Codex P2: Preserve dropped-replica reports across promotion retries
// when the metadata CAS commit fails transiently after promotion succeeded.
// =============================================================================

type failCommitOnceStore struct {
	controlplane.MetadataStore
	mu           sync.Mutex
	armed        bool
	failedCommit bool
}

func (s *failCommitOnceStore) ArmFailNextActiveCommit() {
	s.mu.Lock()
	s.armed = true
	s.mu.Unlock()
}

func (s *failCommitOnceStore) CompareAndSwap(ctx context.Context, expectedToken string, next *controlplane.ClusterState) (string, error) {
	s.mu.Lock()
	shouldFail := false
	if s.armed && !s.failedCommit && next != nil {
		if p, ok := next.Partitions["p-retry-drop"]; ok && p != nil && p.State == controlplane.PartitionActive && p.Epoch == 2 {
			s.failedCommit = true
			shouldFail = true
		}
	}
	s.mu.Unlock()
	if shouldFail {
		return "", errors.New("injected transient metadata commit failure")
	}
	return s.MetadataStore.CompareAndSwap(ctx, expectedToken, next)
}

func TestLocalExecutor_DroppedReplicasPreservedAcrossPromotionRetry(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	clk := newTestClock(time.Date(2026, 12, 16, 23, 30, 0, 0, time.UTC))
	backend := objstore.NewMemoryBackend()
	store := &failCommitOnceStore{MetadataStore: controlplane.NewMemoryStore()}
	exec := newLiveLocalExecutor(t, backend, "retry-drop")

	ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store:             store,
		Executor:          exec,
		MigrationLeaseTTL: 10 * time.Second,
		SuspectTimeout:    10 * time.Second,
		DeadTimeout:       30 * time.Second,
		Clock:             clk.Now,
	})
	if err != nil {
		t.Fatalf("NewController: %v", err)
	}
	register3AZNodes(t, ctx, ctrl)

	const partID = "p-retry-drop"
	desc1, err := ctrl.CreatePartition(ctx, partID, controlplane.TierHot)
	if err != nil {
		t.Fatalf("CreatePartition: %v", err)
	}
	origPrimary, err := exec.MountPartition(ctx, desc1)
	if err != nil {
		t.Fatalf("MountPartition: %v", err)
	}
	if _, err := origPrimary.Propose(ctx, "rd-1", []byte("k/1=v1"), nil); err != nil {
		t.Fatalf("Propose: %v", err)
	}

	// Sabotage the lexicographically larger replica so its FollowEpoch fails
	// while the smaller replica is promoted to Primary (Epoch 2).
	promoteRep, brokenRep := desc1.ReplicaNodeIDs[0], desc1.ReplicaNodeIDs[1]
	if brokenRep < promoteRep {
		promoteRep, brokenRep = brokenRep, promoteRep
	}
	brokenHost, ok := exec.ReplicaHost(partID, brokenRep)
	if !ok {
		t.Fatalf("missing replica %s", brokenRep)
	}
	brokenHost.StopTailing()
	if err := brokenHost.CloseLocalOnly(); err != nil {
		t.Fatalf("CloseLocalOnly(%s): %v", brokenRep, err)
	}

	// Mark original primary dead while standbys stay healthy.
	clk.Advance(40 * time.Second)
	for _, nid := range []string{"node-a", "node-b", "node-c"} {
		if nid == desc1.PrimaryNodeID {
			continue
		}
		_, _ = ctrl.Heartbeat(ctx, controlplane.HeartbeatRequest{NodeID: nid})
	}

	// Fail the metadata commit CAS ONCE after PromoteReplicaWithReport succeeds!
	store.ArmFailNextActiveCommit()
	_, firstErr := ctrl.ReconcileOnce(ctx)
	if firstErr == nil {
		t.Fatalf("expected injected transient metadata commit failure on first ReconcileOnce")
	}

	// Verify partition is still PartitionMigrating in metadata while executor
	// already promoted promoteRep to Epoch 2 and dropped brokenRep.
	mid, err := ctrl.GetPartition(ctx, partID)
	if err != nil {
		t.Fatalf("GetPartition mid: %v", err)
	}
	if mid.State != controlplane.PartitionMigrating {
		t.Fatalf("expected PartitionMigrating after commit failure, got %+v", mid)
	}

	// Expire the failed worker's migration lease and run a retry ReconcileOnce.
	// Keep promoteRep heartbeating while brokenRep stays silent (Suspect) so Step 3
	// does not immediately re-add a fresh replica on brokenRep in the same call.
	// PromoteReplicaWithReport hits its idempotent early-success branch and MUST
	// still report brokenRep as dropped so Controller removes it from ReplicaNodeIDs!
	clk.Advance(15 * time.Second)
	_, _ = ctrl.Heartbeat(ctx, controlplane.HeartbeatRequest{NodeID: promoteRep})

	actions, err := ctrl.ReconcileOnce(ctx)
	if err != nil {
		t.Fatalf("retry ReconcileOnce: %v", err)
	}
	if len(actions) != 1 || actions[0].Type != controlplane.ActionFailoverPrimary {
		t.Fatalf("expected 1 resumed ActionFailoverPrimary on retry, got %+v", actions)
	}

	after, err := ctrl.GetPartition(ctx, partID)
	if err != nil {
		t.Fatalf("GetPartition after retry: %v", err)
	}
	if after.State != controlplane.PartitionActive || after.PrimaryNodeID != promoteRep || after.Epoch != 2 {
		t.Fatalf("unexpected partition after retry: %+v", after)
	}
	for _, r := range after.ReplicaNodeIDs {
		if r == brokenRep {
			t.Fatalf("dropped broken replica %s leaked back into ReplicaNodeIDs on retry: %+v", brokenRep, after.ReplicaNodeIDs)
		}
	}

	// Once brokenRep recovers (fresh Heartbeat -> Healthy), the next ReconcileOnce
	// repairs under-replication by mounting a brand-new standby on brokenRep.
	_, _ = ctrl.Heartbeat(ctx, controlplane.HeartbeatRequest{NodeID: brokenRep})
	healActions, err := ctrl.ReconcileOnce(ctx)
	if err != nil {
		t.Fatalf("heal ReconcileOnce: %v", err)
	}
	if len(healActions) != 1 || healActions[0].Type != controlplane.ActionReplaceReplica || healActions[0].NewNodeID != brokenRep {
		t.Fatalf("expected ActionReplaceReplica healing %s, got %+v", brokenRep, healActions)
	}
	if _, mounted := exec.ReplicaHost(partID, brokenRep); !mounted {
		t.Fatalf("expected healed replica %s to be mounted on executor", brokenRep)
	}
}

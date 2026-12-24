package controlplane_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/objstore"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/loglet/s3cas"
	"github.com/tree-db/treedb-distributed/loglet/safekeeper"
	"github.com/tree-db/treedb-distributed/virtuallog"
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
	mu             sync.Mutex
	partID         string
	epoch          uint64
	ops            []string
	failAdd        bool
	failNextRemove bool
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
	if v.failNextRemove {
		v.failNextRemove = false
		return errors.New("injected transient RemoveNode failure")
	}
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

// =============================================================================
// Edge-case Fix #1: CAS-retry loser in resumeInterruptedMigration must reset
// claimed=nil so it never invokes completePreparedMigration after losing claim.
// =============================================================================

type conflictOnceClaimStore struct {
	controlplane.MetadataStore
	mu          sync.Mutex
	injected    bool
	winnerOwner string
	leaseUntil  time.Time
}

func (s *conflictOnceClaimStore) CompareAndSwap(ctx context.Context, expectedToken string, next *controlplane.ClusterState) (string, error) {
	s.mu.Lock()
	inject := !s.injected
	if inject {
		s.injected = true
	}
	owner := s.winnerOwner
	leaseUntil := s.leaseUntil
	s.mu.Unlock()

	if inject {
		// Simulate competing controller winning the claim CAS right before this caller.
		st, tok, err := s.MetadataStore.Load(ctx)
		if err != nil {
			return "", err
		}
		if p := st.Partitions["p-cas-lose"]; p != nil {
			p.MigrationOwner = owner
			p.MigrationAttempt++
			p.MigrationLeaseUntil = leaseUntil
			p.Version++
		}
		st.Version++
		if _, err := s.MetadataStore.CompareAndSwap(ctx, tok, st); err != nil {
			return "", err
		}
		return "", controlplane.ErrConflict
	}
	return s.MetadataStore.CompareAndSwap(ctx, expectedToken, next)
}

func TestController_ResumeInterruptedMigrationCASLoserDoesNotExecute(t *testing.T) {
	ctx := context.Background()
	clk := newTestClock(time.Date(2026, 12, 16, 23, 45, 0, 0, time.UTC))
	baseStore := controlplane.NewMemoryStore()

	setupCtrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store: baseStore,
		Clock: clk.Now,
	})
	if err != nil {
		t.Fatalf("NewController setup: %v", err)
	}
	register3AZNodes(t, ctx, setupCtrl)
	if _, err := setupCtrl.CreatePartition(ctx, "p-cas-lose", controlplane.TierHot); err != nil {
		t.Fatalf("CreatePartition: %v", err)
	}

	// Inject an unowned PartitionMigrating state into store.
	st, tok, err := baseStore.Load(ctx)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	p := st.Partitions["p-cas-lose"]
	p.State = controlplane.PartitionMigrating
	p.TargetTier = controlplane.TierCold
	p.PendingAction = controlplane.ActionMigrateTier
	p.PendingEpoch = 2
	p.MigrationID = "mig-cas-race"
	p.Version++
	st.Version++
	if _, err := baseStore.CompareAndSwap(ctx, tok, st); err != nil {
		t.Fatalf("inject migrating state: %v", err)
	}

	loserExec := &recordingExecutor{}
	racingStore := &conflictOnceClaimStore{
		MetadataStore: baseStore,
		winnerOwner:   "ctrl-winner",
		leaseUntil:    clk.Now().Add(30 * time.Second),
	}
	loserCtrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store:        racingStore,
		Executor:     loserExec,
		ControllerID: "ctrl-loser",
		Clock:        clk.Now,
	})
	if err != nil {
		t.Fatalf("NewController loser: %v", err)
	}

	actions, err := loserCtrl.ReconcileOnce(ctx)
	if err != nil {
		t.Fatalf("loserCtrl.ReconcileOnce: %v", err)
	}
	if len(actions) != 0 {
		t.Fatalf("expected CAS-retry loser to execute 0 actions, got %+v", actions)
	}
	if loserExec.demoteCalls != 0 {
		t.Fatalf("CAS-retry loser must NOT invoke executor after losing claim, got %d demote calls", loserExec.demoteCalls)
	}
}

// =============================================================================
// Edge-case Fix #2: Background lease renewer keeps migration lease alive during
// long execution, and LocalVirtualLogExecutor rejects stale MigrationAttempt.
// =============================================================================

type slowDemoteExecutor struct {
	controlplane.NoopExecutor
	delay   time.Duration
	started chan struct{}
	once    sync.Once
	calls   atomic.Int32
}

func (s *slowDemoteExecutor) DemoteToCold(ctx context.Context, _ *controlplane.PartitionDescriptor, _ uint64) error {
	s.calls.Add(1)
	s.once.Do(func() { close(s.started) })
	timer := time.NewTimer(s.delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestController_MigrationLeaseRenewalAndStaleAttemptFencing(t *testing.T) {
	ctx := context.Background()

	t.Run("BackgroundRenewerPreventsPrematureTakeover", func(t *testing.T) {
		store := controlplane.NewMemoryStore()
		slowExec := &slowDemoteExecutor{
			delay:   180 * time.Millisecond,
			started: make(chan struct{}),
		}
		peerExec := &recordingExecutor{}

		ctrlA, err := controlplane.NewController(controlplane.ControllerConfig{
			Store:             store,
			Executor:          slowExec,
			ControllerID:      "ctrl-slow-A",
			MigrationLeaseTTL: 60 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewController A: %v", err)
		}
		ctrlB, err := controlplane.NewController(controlplane.ControllerConfig{
			Store:             store,
			Executor:          peerExec,
			ControllerID:      "ctrl-peer-B",
			MigrationLeaseTTL: 60 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewController B: %v", err)
		}
		register3AZNodes(t, ctx, ctrlA)
		if _, err := ctrlA.CreatePartition(ctx, "p-renew", controlplane.TierHot); err != nil {
			t.Fatalf("CreatePartition: %v", err)
		}

		doneA := make(chan error, 1)
		go func() {
			_, merr := ctrlA.MigrateTier(ctx, "p-renew", controlplane.TierCold)
			doneA <- merr
		}()

		<-slowExec.started
		// Sleep past initial 60ms TTL; background renewer must keep lease alive!
		time.Sleep(100 * time.Millisecond)

		actionsB, err := ctrlB.ReconcileOnce(ctx)
		if err != nil {
			t.Fatalf("ctrlB.ReconcileOnce: %v", err)
		}
		if len(actionsB) != 0 || peerExec.demoteCalls != 0 {
			t.Fatalf("peer took over live renewed lease: actions=%+v calls=%d", actionsB, peerExec.demoteCalls)
		}

		if err := <-doneA; err != nil {
			t.Fatalf("ctrlA.MigrateTier failed despite lease renewal: %v", err)
		}
		if slowExec.calls.Load() != 1 {
			t.Fatalf("expected 1 executor call, got %d", slowExec.calls.Load())
		}
		part, err := ctrlA.GetPartition(ctx, "p-renew")
		if err != nil || part.State != controlplane.PartitionActive || part.Tier != controlplane.TierCold || part.Epoch != 2 {
			t.Fatalf("unexpected final partition state: %+v err=%v", part, err)
		}
	})

	t.Run("LocalExecutorRejectsStaleMigrationAttempt", func(t *testing.T) {
		backend := objstore.NewMemoryBackend()
		exec := newLiveLocalExecutor(t, backend, "stale-attempt")
		desc := &controlplane.PartitionDescriptor{
			PartitionID:       "p-att",
			Tier:              controlplane.TierHot,
			Epoch:             1,
			PrimaryNodeID:     "node-a",
			SafekeeperNodeIDs: []string{"node-a", "node-b", "node-c"},
		}
		if _, err := exec.MountPartition(ctx, desc); err != nil {
			t.Fatalf("MountPartition: %v", err)
		}

		// Record attempt 2 on mig-1 via AddReplica.
		att2 := desc.Clone()
		att2.MigrationID = "mig-1"
		att2.MigrationAttempt = 2
		if err := exec.AddReplica(ctx, att2, "node-b"); err != nil {
			t.Fatalf("AddReplica attempt 2: %v", err)
		}

		// Stale worker with attempt 1 on the same MigrationID MUST be rejected with ErrConflict!
		att1 := desc.Clone()
		att1.MigrationID = "mig-1"
		att1.MigrationAttempt = 1
		if err := exec.AddReplica(ctx, att1, "node-c"); !errors.Is(err, controlplane.ErrConflict) {
			t.Fatalf("expected ErrConflict for stale attempt 1 on AddReplica, got %v", err)
		}
		if err := exec.DemoteToCold(ctx, att1, 2); !errors.Is(err, controlplane.ErrConflict) {
			t.Fatalf("expected ErrConflict for stale attempt 1 on DemoteToCold, got %v", err)
		}
		if err := exec.PromoteReplica(ctx, att1, "node-b", 2); !errors.Is(err, controlplane.ErrConflict) {
			t.Fatalf("expected ErrConflict for stale attempt 1 on PromoteReplica, got %v", err)
		}
	})
}

// =============================================================================
// Edge-case Fix #3: MigrationIrreversible prohibits rollback even when a later
// recovery attempt fails with a non-irreversible error like ErrNotFound.
// =============================================================================

type scriptedDemoteExecutor struct {
	controlplane.NoopExecutor
	mu     sync.Mutex
	errors []error
}

func (s *scriptedDemoteExecutor) DemoteToCold(_ context.Context, _ *controlplane.PartitionDescriptor, _ uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.errors) == 0 {
		return nil
	}
	err := s.errors[0]
	s.errors = s.errors[1:]
	return err
}

func TestController_MigrationIrreversibleProhibitsRollbackOnSubsequentOrdinaryError(t *testing.T) {
	ctx := context.Background()
	clk := newTestClock(time.Date(2026, 12, 16, 23, 50, 0, 0, time.UTC))
	store := controlplane.NewMemoryStore()
	exec := &scriptedDemoteExecutor{
		errors: []error{
			controlplane.WrapIrreversible(errors.New("sealed epoch 1 then failed")),
			controlplane.ErrNotFound, // ordinary non-irreversible error on recovery attempt 2!
			nil,                      // succeeds on attempt 3
		},
	}

	ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store:    store,
		Executor: exec,
		Clock:    clk.Now,
	})
	if err != nil {
		t.Fatalf("NewController: %v", err)
	}
	register3AZNodes(t, ctx, ctrl)
	if _, err := ctrl.CreatePartition(ctx, "p-sticky-irrev", controlplane.TierHot); err != nil {
		t.Fatalf("CreatePartition: %v", err)
	}

	// Attempt 1: irreversible error -> keeps PartitionMigrating + sets MigrationIrreversible=true.
	if _, err := ctrl.MigrateTier(ctx, "p-sticky-irrev", controlplane.TierCold); !controlplane.IsIrreversibleTransition(err) {
		t.Fatalf("expected ErrIrreversibleTransition on attempt 1, got %v", err)
	}
	p1, err := ctrl.GetPartition(ctx, "p-sticky-irrev")
	if err != nil {
		t.Fatalf("GetPartition after attempt 1: %v", err)
	}
	if p1.State != controlplane.PartitionMigrating || !p1.MigrationIrreversible {
		t.Fatalf("expected PartitionMigrating with MigrationIrreversible=true, got %+v", p1)
	}

	// Attempt 2: fails with ordinary ErrNotFound -> MUST NOT roll back to PartitionActive!
	if _, err := ctrl.ReconcileOnce(ctx); !errors.Is(err, controlplane.ErrNotFound) {
		t.Fatalf("expected ErrNotFound on attempt 2, got %v", err)
	}
	p2, err := ctrl.GetPartition(ctx, "p-sticky-irrev")
	if err != nil {
		t.Fatalf("GetPartition after attempt 2: %v", err)
	}
	if p2.State != controlplane.PartitionMigrating || !p2.MigrationIrreversible {
		t.Fatalf("irreversible migration was illegally rolled back on ordinary error: %+v", p2)
	}

	// Attempt 3: succeeds -> commits PartitionActive and clears MigrationIrreversible.
	if _, err := ctrl.ReconcileOnce(ctx); err != nil {
		t.Fatalf("ReconcileOnce attempt 3: %v", err)
	}
	p3, err := ctrl.GetPartition(ctx, "p-sticky-irrev")
	if err != nil {
		t.Fatalf("GetPartition after attempt 3: %v", err)
	}
	if p3.State != controlplane.PartitionActive || p3.Tier != controlplane.TierCold || p3.MigrationIrreversible {
		t.Fatalf("expected clean committed TierCold active state, got %+v", p3)
	}
}

// =============================================================================
// Edge-case Fix #4: ReplaceSafekeeper wraps RemoveNode failure after AddVoter
// with ErrIrreversibleTransition and retries RemoveNode idempotently.
// =============================================================================

func TestLocalExecutor_ReplaceSafekeeper_RemoveNodeFailureIsIrreversibleAndRetriesIdempotently(t *testing.T) {
	ctx := context.Background()
	clk := newTestClock(time.Date(2026, 12, 16, 23, 55, 0, 0, time.UTC))
	backend := objstore.NewMemoryBackend()
	store := controlplane.NewMemoryStore()

	stub := &voterChangingLoglet{
		partID:         "p-sk-irrev",
		epoch:          1,
		failNextRemove: true,
	}
	exec, err := controlplane.NewLocalVirtualLogExecutor(controlplane.LocalVirtualLogExecutorConfig{
		BaseDir:     t.TempDir(),
		Backend:     backend,
		Prefix:      "sk-irrev",
		ApplyFunc:   kvApplyFunc,
		ApplierOpts: replication.Options{Sync: true},
		OpenHotLoglet: func(_ context.Context, _ string, _ uint64, _ []string) (virtuallog.Loglet, error) {
			return stub, nil
		},
		SafekeeperAddrResolver: func(nodeID string) string { return nodeID + ":7100" },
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
	register3AZNodes(t, ctx, ctrl)
	if _, err := ctrl.RegisterNode(ctx, controlplane.NodeInfo{
		NodeID: "sk-spare", AZ: "az-a", SafekeeperAddr: "10.0.1.9:7100",
		Role: controlplane.NodeRoleSafekeeper, DiskCapacityBytes: 1000,
	}); err != nil {
		t.Fatalf("RegisterNode sk-spare: %v", err)
	}

	desc, err := ctrl.CreatePartition(ctx, "p-sk-irrev", controlplane.TierHot)
	if err != nil {
		t.Fatalf("CreatePartition: %v", err)
	}
	if _, err := exec.MountPartition(ctx, desc); err != nil {
		t.Fatalf("MountPartition: %v", err)
	}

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

	// Attempt 1: AddVoter succeeds, RemoveNode fails -> MUST return ErrIrreversibleTransition
	// and preserve PartitionMigrating with MigrationIrreversible=true!
	_, rerr := ctrl.ReconcileOnce(ctx)
	if !controlplane.IsIrreversibleTransition(rerr) {
		t.Fatalf("expected ErrIrreversibleTransition when RemoveNode fails after AddVoter, got %v", rerr)
	}
	mid, err := ctrl.GetPartition(ctx, "p-sk-irrev")
	if err != nil {
		t.Fatalf("GetPartition mid: %v", err)
	}
	if mid.State != controlplane.PartitionMigrating || !mid.MigrationIrreversible {
		t.Fatalf("expected PartitionMigrating + MigrationIrreversible=true after RemoveNode failure, got %+v", mid)
	}

	// Attempt 2: Retry skips already-added AddVoter and completes RemoveNode cleanly!
	if _, err := ctrl.ReconcileOnce(ctx); err != nil {
		t.Fatalf("retry ReconcileOnce: %v", err)
	}
	done, err := ctrl.GetPartition(ctx, "p-sk-irrev")
	if err != nil {
		t.Fatalf("GetPartition done: %v", err)
	}
	if done.State != controlplane.PartitionActive {
		t.Fatalf("expected PartitionActive after retry, got %+v", done)
	}

	stub.mu.Lock()
	ops := append([]string(nil), stub.ops...)
	stub.mu.Unlock()
	if len(ops) != 2 || ops[0] != "add:sk-spare@sk-spare:7100" || ops[1] != "remove:"+deadSK {
		t.Fatalf("expected exactly 1 AddVoter + 1 RemoveNode across retry, got %v", ops)
	}
}

// =============================================================================
// Edge-case Fix #5: validatePlannedActionLocked enforces destination
// CapacityPartitions inside CAS prepare (skipping stale actions onto full nodes).
// =============================================================================

func TestController_ValidatePlannedActionEnforcesDestinationCapacity(t *testing.T) {
	ctx := context.Background()
	clk := newTestClock(time.Date(2026, 12, 17, 0, 0, 0, 0, time.UTC))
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
	// Register 2 compute nodes each with CapacityPartitions=1.
	for _, n := range []controlplane.NodeInfo{
		{NodeID: "node-a", AZ: "az-a", Role: controlplane.NodeRoleCompute, CapacityPartitions: 1, DiskCapacityBytes: 1000},
		{NodeID: "node-b", AZ: "az-b", Role: controlplane.NodeRoleCompute, CapacityPartitions: 1, DiskCapacityBytes: 1000},
	} {
		if _, err := ctrlSetup.RegisterNode(ctx, n); err != nil {
			t.Fatalf("RegisterNode(%s): %v", n.NodeID, err)
		}
	}

	// Place Cold partition p-cap on node-a, then mark node-a dead so node-b is planned
	// as the cold-mount failover destination.
	desc, err := ctrlSetup.CreatePartition(ctx, "p-cap", controlplane.TierCold)
	if err != nil {
		t.Fatalf("CreatePartition: %v", err)
	}
	origPrimary := desc.PrimaryNodeID
	otherNode := "node-b"
	if origPrimary == "node-b" {
		otherNode = "node-a"
	}

	clk.Advance(40 * time.Second)
	_, _ = ctrlSetup.Heartbeat(ctx, controlplane.HeartbeatRequest{NodeID: otherNode})
	if _, err := ctrlSetup.EvaluateHealth(ctx, clk.Now()); err != nil {
		t.Fatalf("EvaluateHealth: %v", err)
	}

	// Right before executePlannedAction CAS prepare (Load #4), fill otherNode's sole
	// capacity slot (1/1) by placing another partition p-fill on it!
	hooked := &hookOnNthLoadStore{
		MetadataStore: baseStore,
		hookAt:        4,
		hookFunc: func() {
			_, _ = ctrlSetup.CreatePartition(ctx, "p-fill", controlplane.TierCold)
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
		t.Fatalf("ReconcileOnce: %v", err)
	}
	if len(actions) != 0 || exec.failoverCalls != 0 {
		t.Fatalf("expected stale failover onto now-full node %s to be skipped, got actions=%+v calls=%d", otherNode, actions, exec.failoverCalls)
	}
}

// =============================================================================
// Edge-case Fix #6: validatePlannedActionLocked re-checks tiering thresholds
// so fresh writes arriving between Plan and CAS prepare prevent stale demotion.
// =============================================================================

func TestController_ValidatePlannedActionRechecksTieringThresholds(t *testing.T) {
	ctx := context.Background()
	clk := newTestClock(time.Date(2026, 12, 17, 1, 0, 0, 0, time.UTC))
	baseStore := controlplane.NewMemoryStore()
	exec := &recordingExecutor{}

	plannerCfg := controlplane.DefaultPlannerConfig()
	plannerCfg.ColdIdleThreshold = 15 * time.Minute
	plannerCfg.MoveCooldown = 5 * time.Minute
	plannerCfg.HotPromoteQPS = 10.0

	ctrlSetup, err := controlplane.NewController(controlplane.ControllerConfig{
		Store:          baseStore,
		Executor:       exec,
		PlannerConfig:  plannerCfg,
		SuspectTimeout: 60 * time.Minute,
		DeadTimeout:    120 * time.Minute,
		Clock:          clk.Now,
	})
	if err != nil {
		t.Fatalf("NewController setup: %v", err)
	}
	register3AZNodes(t, ctx, ctrlSetup)

	desc, err := ctrlSetup.CreatePartition(ctx, "p-tier-stale", controlplane.TierHot)
	if err != nil {
		t.Fatalf("CreatePartition: %v", err)
	}

	// Advance past ColdIdleThreshold (20m) so PlanReconcile plans Hot -> Cold demotion.
	clk.Advance(20 * time.Minute)
	for _, nid := range []string{"node-a", "node-b", "node-c"} {
		_, _ = ctrlSetup.Heartbeat(ctx, controlplane.HeartbeatRequest{NodeID: nid})
	}

	// Right before migrateTier CAS prepare (Load #4), deliver a fresh Heartbeat
	// reporting recent writes on p-tier-stale (Heartbeat updates LastWriteAt and
	// WriteOpsPerSec WITHOUT changing part.Version!).
	hooked := &hookOnNthLoadStore{
		MetadataStore: baseStore,
		hookAt:        4,
		hookFunc: func() {
			_, _ = ctrlSetup.Heartbeat(ctx, controlplane.HeartbeatRequest{
				NodeID: desc.PrimaryNodeID,
				PartitionMetrics: map[string]controlplane.PartitionMetrics{
					"p-tier-stale": {
						LastWriteAt:    clk.Now(),
						WriteOpsPerSec: 12.0,
					},
				},
			})
		},
	}

	ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store:          hooked,
		Executor:       exec,
		PlannerConfig:  plannerCfg,
		SuspectTimeout: 60 * time.Minute,
		DeadTimeout:    120 * time.Minute,
		Clock:          clk.Now,
	})
	if err != nil {
		t.Fatalf("NewController hooked: %v", err)
	}

	actions, err := ctrl.ReconcileOnce(ctx)
	if err != nil {
		t.Fatalf("ReconcileOnce: %v", err)
	}
	if len(actions) != 0 || exec.demoteCalls != 0 {
		t.Fatalf("expected stale Hot->Cold demotion to be skipped after fresh heartbeat writes, got actions=%+v demoteCalls=%d", actions, exec.demoteCalls)
	}
	after, err := ctrlSetup.GetPartition(ctx, "p-tier-stale")
	if err != nil {
		t.Fatalf("GetPartition: %v", err)
	}
	if after.Tier != controlplane.TierHot || after.State != controlplane.PartitionActive {
		t.Fatalf("partition must remain Active TierHot, got %+v", after)
	}
}

// =============================================================================
// Final Review Fix #1 (Codex P1): Persist MigrationIrreversible independently
// of caller context cancellation.
// =============================================================================

type cancelThenIrreversibleExecutor struct {
	controlplane.NoopExecutor
	cancel func()
}

func (e *cancelThenIrreversibleExecutor) DemoteToCold(_ context.Context, _ *controlplane.PartitionDescriptor, _ uint64) error {
	if e.cancel != nil {
		e.cancel()
	}
	return controlplane.WrapIrreversible(context.Canceled)
}

func TestController_PersistsMigrationIrreversibleWhenRequestCtxCanceled(t *testing.T) {
	setupCtx := context.Background()
	store := controlplane.NewMemoryStore()

	reqCtx, cancelReq := context.WithCancel(context.Background())
	exec := &cancelThenIrreversibleExecutor{cancel: cancelReq}

	ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store:    store,
		Executor: exec,
	})
	if err != nil {
		t.Fatalf("NewController: %v", err)
	}
	register3AZNodes(t, setupCtx, ctrl)
	if _, err := ctrl.CreatePartition(setupCtx, "p-cancel-irrev", controlplane.TierHot); err != nil {
		t.Fatalf("CreatePartition: %v", err)
	}

	_, migErr := ctrl.MigrateTier(reqCtx, "p-cancel-irrev", controlplane.TierCold)
	if !controlplane.IsIrreversibleTransition(migErr) {
		t.Fatalf("expected ErrIrreversibleTransition, got %v", migErr)
	}

	// Even though reqCtx was already canceled before cleanup ran, cleanup MUST
	// have persisted MigrationIrreversible=true and released the claim lease!
	part, err := ctrl.GetPartition(setupCtx, "p-cancel-irrev")
	if err != nil {
		t.Fatalf("GetPartition: %v", err)
	}
	if part.State != controlplane.PartitionMigrating || !part.MigrationIrreversible {
		t.Fatalf("expected PartitionMigrating + MigrationIrreversible=true despite canceled ctx, got %+v", part)
	}
	if part.MigrationOwner != "" || !part.MigrationLeaseUntil.IsZero() {
		t.Fatalf("expected migration claim released despite canceled ctx, got owner=%q lease=%v", part.MigrationOwner, part.MigrationLeaseUntil)
	}
}

// =============================================================================
// Final Review Fix #2 (Codex P1): Reconcile runtime state + replay when
// PromoteToHot fails after VirtualLog already transitioned to nextEpoch.
// =============================================================================

type failFirstReadRangeLoglet struct {
	virtuallog.Loglet
	failedOnce atomic.Bool
}

func (f *failFirstReadRangeLoglet) PartitionID() string {
	if p, ok := f.Loglet.(virtuallog.PartitionIDProvider); ok {
		return p.PartitionID()
	}
	return ""
}

func (f *failFirstReadRangeLoglet) LinearizableWatermark(ctx context.Context) (replication.Watermark, error) {
	if lwr, ok := f.Loglet.(virtuallog.LinearizableWatermarkReader); ok {
		return lwr.LinearizableWatermark(ctx)
	}
	return f.Loglet.Watermark(ctx)
}

func (f *failFirstReadRangeLoglet) ReadRange(ctx context.Context, fromIndex uint64, limit int) ([]virtuallog.Record, error) {
	if f.failedOnce.CompareAndSwap(false, true) {
		return nil, errors.New("injected post-handoff replay ReadRange failure")
	}
	return f.Loglet.ReadRange(ctx, fromIndex, limit)
}

func TestLocalExecutor_PromoteToHotPostHandoffReplayFailureReconcilesAndAddsReplicas(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	clk := newTestClock(time.Date(2026, 12, 17, 2, 0, 0, 0, time.UTC))
	backend := objstore.NewMemoryBackend()
	store := controlplane.NewMemoryStore()

	var hotOpens atomic.Int32
	exec, err := controlplane.NewLocalVirtualLogExecutor(controlplane.LocalVirtualLogExecutorConfig{
		BaseDir:     t.TempDir(),
		Backend:     backend,
		Prefix:      "promote-replay",
		ApplyFunc:   kvApplyFunc,
		ApplierOpts: replication.Options{Sync: true},
		ReplicaPoll: 10 * time.Millisecond,
		OpenColdLoglet: func(ctx context.Context, partID string, epoch uint64, ownerID string, b objstore.Backend, pfx string) (virtuallog.Loglet, error) {
			return s3cas.Open(ctx, s3cas.Config{
				PartitionID: partID,
				Epoch:       epoch,
				OwnerID:     ownerID,
				Prefix:      pfx,
				Backend:     b,
			})
		},
		OpenHotLoglet: func(ctx context.Context, partID string, epoch uint64, _ []string) (virtuallog.Loglet, error) {
			n := hotOpens.Add(1)
			sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
				PartitionID:   partID,
				Epoch:         epoch,
				NodeIDs:       []uint64{1, 2, 3},
				TickInterval:  10 * time.Millisecond,
				ElectionTick:  8,
				HeartbeatTick: 1,
				Transport:     safekeeper.NewMemoryTransport(int64(700 + n)),
			})
			if err != nil {
				return nil, err
			}
			if _, err := sk.WaitLeader(ctx); err != nil {
				_ = sk.Close()
				return nil, err
			}
			// Fail the very first ReadRange during PartitionHost.switchTier's
			// post-handoff replay right after VirtualLog.Promote attaches sk!
			return &failFirstReadRangeLoglet{Loglet: sk}, nil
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

	const partID = "p-prom-rep"
	desc1, err := ctrl.CreatePartition(ctx, partID, controlplane.TierCold)
	if err != nil {
		t.Fatalf("CreatePartition Cold: %v", err)
	}
	primary, err := exec.MountPartition(ctx, desc1)
	if err != nil {
		t.Fatalf("MountPartition: %v", err)
	}
	if _, err := primary.Propose(ctx, "c-1", []byte("k/e1=v1"), nil); err != nil {
		t.Fatalf("Propose Cold: %v", err)
	}

	// Attempt 1: VirtualLog.Promote switches to Epoch 2 Hot Safekeeper, then
	// replayFromLogletLocked fails on ReadRange -> returns ErrIrreversibleTransition!
	_, migErr := ctrl.MigrateTier(ctx, partID, controlplane.TierHot)
	if !controlplane.IsIrreversibleTransition(migErr) {
		t.Fatalf("expected ErrIrreversibleTransition on post-handoff replay failure, got %v", migErr)
	}

	// Attempt 2: ReconcileOnce resumes, reconciles rt.activeLoglet onto the live
	// Hot Safekeeper Loglet, completes primary.SyncOnce, and mounts BOTH warm standbys!
	if _, err := ctrl.ReconcileOnce(ctx); err != nil {
		t.Fatalf("ReconcileOnce recovery: %v", err)
	}

	desc2, err := ctrl.GetPartition(ctx, partID)
	if err != nil {
		t.Fatalf("GetPartition: %v", err)
	}
	if desc2.State != controlplane.PartitionActive || desc2.Tier != controlplane.TierHot || desc2.Epoch != 2 {
		t.Fatalf("expected Active TierHot Epoch=2, got %+v", desc2)
	}
	if len(desc2.ReplicaNodeIDs) != 2 {
		t.Fatalf("expected both warm standbys mounted on live Hot Loglet, got %v", desc2.ReplicaNodeIDs)
	}
	if hotOpens.Load() != 1 {
		t.Fatalf("expected single Hot Loglet reused across recovery, got %d opens", hotOpens.Load())
	}

	// Propose a write on Epoch 2 and verify warm standby tails it from the live Hot Loglet!
	if _, err := primary.Propose(ctx, "h-1", []byte("k/e2=v2"), nil); err != nil {
		t.Fatalf("Propose Hot Epoch 2: %v", err)
	}
	repHost, ok := exec.ReplicaHost(partID, desc2.ReplicaNodeIDs[0])
	if !ok {
		t.Fatalf("warm standby %s missing from executor", desc2.ReplicaNodeIDs[0])
	}
	if _, err := repHost.SyncOnce(ctx); err != nil {
		t.Fatalf("warm standby SyncOnce on live Hot Loglet failed: %v", err)
	}
	if err := repHost.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(db *treedb.DB) error {
		for _, tc := range [][2]string{{"k/e1", "v1"}, {"k/e2", "v2"}} {
			got, err := db.Get([]byte(tc[0]))
			if err != nil || string(got) != tc[1] {
				return fmt.Errorf("%s=%q err=%v", tc[0], string(got), err)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("warm standby missing Epoch 1/2 writes after post-handoff recovery: %v", err)
	}
}

// =============================================================================
// Final Review Fix #3: Background lease renewer cancels execCtx if store
// outage prevents lease renewal past confirmedLeaseUntil.
// =============================================================================

type outageMetadataStore struct {
	controlplane.MetadataStore
	outage atomic.Bool
}

func (s *outageMetadataStore) Load(ctx context.Context) (*controlplane.ClusterState, string, error) {
	if s.outage.Load() {
		return nil, "", errors.New("simulated metadata store outage")
	}
	return s.MetadataStore.Load(ctx)
}

func (s *outageMetadataStore) CompareAndSwap(ctx context.Context, expectedToken string, next *controlplane.ClusterState) (string, error) {
	if s.outage.Load() {
		return "", errors.New("simulated metadata store outage")
	}
	return s.MetadataStore.CompareAndSwap(ctx, expectedToken, next)
}

func TestController_LeaseRenewerCancelsExecutionOnStoreOutagePastExpiry(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	store := &outageMetadataStore{MetadataStore: controlplane.NewMemoryStore()}
	exec := &slowDemoteExecutor{
		delay:   3 * time.Second, // far longer than 60ms TTL
		started: make(chan struct{}),
	}

	ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store:             store,
		Executor:          exec,
		MigrationLeaseTTL: 60 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewController: %v", err)
	}
	register3AZNodes(t, ctx, ctrl)
	if _, err := ctrl.CreatePartition(ctx, "p-outage", controlplane.TierHot); err != nil {
		t.Fatalf("CreatePartition: %v", err)
	}

	done := make(chan error, 1)
	go func() {
		_, merr := ctrl.MigrateTier(ctx, "p-outage", controlplane.TierCold)
		done <- merr
	}()

	<-exec.started
	// Trigger metadata store outage while executor is blocked.
	store.outage.Store(true)

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected execCtx canceled when lease expired during store outage, got %v", err)
		}
	case <-time.After(1 * time.Second):
		t.Fatalf("executor was not canceled after lease expired during store outage")
	}
}

// =============================================================================
// Final Review Fix #4: Partially completed ActionReplaceReplica (AddReplica
// succeeded, RemoveReplica failed) is marked irreversible and retries cleanly.
// =============================================================================

type failRemoveOnceReplicaExecutor struct {
	controlplane.NoopExecutor
	mu             sync.Mutex
	addCalls       int
	removeCalls    int
	failNextRemove bool
}

func (e *failRemoveOnceReplicaExecutor) AddReplica(_ context.Context, _ *controlplane.PartitionDescriptor, _ string) error {
	e.mu.Lock()
	e.addCalls++
	e.mu.Unlock()
	return nil
}

func (e *failRemoveOnceReplicaExecutor) RemoveReplica(_ context.Context, _ *controlplane.PartitionDescriptor, _ string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.removeCalls++
	if e.failNextRemove {
		e.failNextRemove = false
		return errors.New("injected RemoveReplica failure after AddReplica succeeded")
	}
	return nil
}

func TestController_ReplaceReplicaPartialFailureIsIrreversibleAndRetriesRemove(t *testing.T) {
	ctx := context.Background()
	clk := newTestClock(time.Date(2026, 12, 17, 3, 0, 0, 0, time.UTC))
	store := controlplane.NewMemoryStore()
	exec := &failRemoveOnceReplicaExecutor{failNextRemove: true}

	ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store:    store,
		Executor: exec,
		Clock:    clk.Now,
	})
	if err != nil {
		t.Fatalf("NewController: %v", err)
	}
	register3AZNodes(t, ctx, ctrl)
	if _, err := ctrl.RegisterNode(ctx, controlplane.NodeInfo{
		NodeID: "node-a2", AZ: "az-a", Addr: "10.0.1.2:7000", Role: controlplane.NodeRoleCompute,
		CapacityPartitions: 64, DiskCapacityBytes: 1000,
	}); err != nil {
		t.Fatalf("RegisterNode node-a2: %v", err)
	}

	// Seed a Hot partition with compute AZ violation: primary=node-a (az-a),
	// replicas=[node-a2 (az-a), node-b (az-b)] -> PlanReconcile emits
	// ActionReplaceReplica(Old=node-a2, New=node-c)!
	st, tok, err := store.Load(ctx)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	st.Partitions["p-rep-partial"] = &controlplane.PartitionDescriptor{
		PartitionID:       "p-rep-partial",
		Tier:              controlplane.TierHot,
		Epoch:             1,
		PrimaryNodeID:     "node-a",
		ReplicaNodeIDs:    []string{"node-a2", "node-b"},
		SafekeeperNodeIDs: []string{"node-a", "node-b", "node-c"},
		State:             controlplane.PartitionActive,
		LastMovedAt:       clk.Now(),
		LastWriteAt:       clk.Now(),
		Version:           1,
	}
	st.Version++
	if _, err := store.CompareAndSwap(ctx, tok, st); err != nil {
		t.Fatalf("seed partition: %v", err)
	}

	// Attempt 1: AddReplica(node-c) succeeds, RemoveReplica(node-a2) fails ->
	// MUST return ErrIrreversibleTransition and persist MigrationIrreversible=true!
	_, rerr := ctrl.ReconcileOnce(ctx)
	if !controlplane.IsIrreversibleTransition(rerr) {
		t.Fatalf("expected ErrIrreversibleTransition on RemoveReplica failure after AddReplica, got %v", rerr)
	}
	mid, err := ctrl.GetPartition(ctx, "p-rep-partial")
	if err != nil {
		t.Fatalf("GetPartition mid: %v", err)
	}
	if mid.State != controlplane.PartitionMigrating || !mid.MigrationIrreversible {
		t.Fatalf("expected PartitionMigrating + MigrationIrreversible=true, got %+v", mid)
	}

	// Attempt 2: Retry completes RemoveReplica and commits [node-b, node-c]!
	if _, err := ctrl.ReconcileOnce(ctx); err != nil {
		t.Fatalf("retry ReconcileOnce: %v", err)
	}
	done, err := ctrl.GetPartition(ctx, "p-rep-partial")
	if err != nil {
		t.Fatalf("GetPartition done: %v", err)
	}
	if done.State != controlplane.PartitionActive {
		t.Fatalf("expected PartitionActive after retry, got %+v", done)
	}
	hasB, hasC, hasA2 := false, false, false
	for _, r := range done.ReplicaNodeIDs {
		switch r {
		case "node-b":
			hasB = true
		case "node-c":
			hasC = true
		case "node-a2":
			hasA2 = true
		}
	}
	if !hasB || !hasC || hasA2 {
		t.Fatalf("expected replicas [node-b, node-c], got %v", done.ReplicaNodeIDs)
	}
}

// =============================================================================
// Final Review Fix #5: Completed ReplaceSafekeeper is idempotent across
// metadata commit retries without re-invoking AddVoter / RemoveNode.
// =============================================================================

type failActiveCommitForPartStore struct {
	controlplane.MetadataStore
	mu     sync.Mutex
	partID string
	armed  bool
	fired  bool
}

func (s *failActiveCommitForPartStore) CompareAndSwap(ctx context.Context, expectedToken string, next *controlplane.ClusterState) (string, error) {
	s.mu.Lock()
	shouldFail := false
	if s.armed && !s.fired && next != nil {
		if p := next.Partitions[s.partID]; p != nil && p.State == controlplane.PartitionActive {
			s.fired = true
			shouldFail = true
		}
	}
	s.mu.Unlock()
	if shouldFail {
		return "", errors.New("injected transient safekeeper commit failure")
	}
	return s.MetadataStore.CompareAndSwap(ctx, expectedToken, next)
}

func TestLocalExecutor_ReplaceSafekeeper_IdempotentAcrossCommitRetry(t *testing.T) {
	ctx := context.Background()
	clk := newTestClock(time.Date(2026, 12, 17, 4, 0, 0, 0, time.UTC))
	backend := objstore.NewMemoryBackend()
	store := &failActiveCommitForPartStore{
		MetadataStore: controlplane.NewMemoryStore(),
		partID:        "p-sk-idem",
	}

	stub := &voterChangingLoglet{partID: "p-sk-idem", epoch: 1}
	exec, err := controlplane.NewLocalVirtualLogExecutor(controlplane.LocalVirtualLogExecutorConfig{
		BaseDir:     t.TempDir(),
		Backend:     backend,
		Prefix:      "sk-idem",
		ApplyFunc:   kvApplyFunc,
		ApplierOpts: replication.Options{Sync: true},
		OpenHotLoglet: func(_ context.Context, _ string, _ uint64, _ []string) (virtuallog.Loglet, error) {
			return stub, nil
		},
		SafekeeperAddrResolver: func(nodeID string) string { return nodeID + ":7100" },
	})
	if err != nil {
		t.Fatalf("NewLocalVirtualLogExecutor: %v", err)
	}
	t.Cleanup(func() { _ = exec.Close() })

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
	if _, err := ctrl.RegisterNode(ctx, controlplane.NodeInfo{
		NodeID: "sk-spare", AZ: "az-a", SafekeeperAddr: "10.0.1.9:7100",
		Role: controlplane.NodeRoleSafekeeper, DiskCapacityBytes: 1000,
	}); err != nil {
		t.Fatalf("RegisterNode sk-spare: %v", err)
	}

	desc, err := ctrl.CreatePartition(ctx, "p-sk-idem", controlplane.TierHot)
	if err != nil {
		t.Fatalf("CreatePartition: %v", err)
	}
	if _, err := exec.MountPartition(ctx, desc); err != nil {
		t.Fatalf("MountPartition: %v", err)
	}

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

	// Arm transient commit failure so ReplaceSafekeeper succeeds locally on attempt 1
	// while metadata commit fails.
	store.mu.Lock()
	store.armed = true
	store.mu.Unlock()
	if _, err := ctrl.ReconcileOnce(ctx); err == nil {
		t.Fatalf("expected transient commit error on attempt 1")
	}

	// Expire lease and retry ReconcileOnce: ReplaceSafekeeper MUST return nil
	// immediately without re-invoking AddVoter / RemoveNode!
	clk.Advance(15 * time.Second)
	for _, nid := range []string{"node-a", "node-b", "node-c", "sk-spare"} {
		if nid == deadSK {
			continue
		}
		_, _ = ctrl.Heartbeat(ctx, controlplane.HeartbeatRequest{NodeID: nid})
	}
	if _, err := ctrl.ReconcileOnce(ctx); err != nil {
		t.Fatalf("retry ReconcileOnce: %v", err)
	}

	stub.mu.Lock()
	ops := append([]string(nil), stub.ops...)
	stub.mu.Unlock()
	if len(ops) != 2 || ops[0] != "add:sk-spare@sk-spare:7100" || ops[1] != "remove:"+deadSK {
		t.Fatalf("expected AddVoter+RemoveNode invoked exactly once across commit retry, got %v", ops)
	}
}

// =============================================================================
// Final Review Fix #6: Concurrent/duplicate MountPartition fails closed with
// ErrConflict instead of overwriting a live runtime.
// =============================================================================

func TestLocalExecutor_ConcurrentMountPartitionRejectsDuplicate(t *testing.T) {
	ctx := context.Background()
	backend := objstore.NewMemoryBackend()

	entered := make(chan struct{})
	release := make(chan struct{})
	var enterOnce sync.Once

	exec, err := controlplane.NewLocalVirtualLogExecutor(controlplane.LocalVirtualLogExecutorConfig{
		BaseDir:     t.TempDir(),
		Backend:     backend,
		Prefix:      "dup-mount",
		ApplyFunc:   kvApplyFunc,
		ApplierOpts: replication.Options{Sync: true},
		OpenHotLoglet: func(_ context.Context, partID string, epoch uint64, _ []string) (virtuallog.Loglet, error) {
			enterOnce.Do(func() { close(entered) })
			<-release
			return &voterChangingLoglet{partID: partID, epoch: epoch}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewLocalVirtualLogExecutor: %v", err)
	}
	t.Cleanup(func() { _ = exec.Close() })

	desc := &controlplane.PartitionDescriptor{
		PartitionID:       "p-dup",
		Tier:              controlplane.TierHot,
		Epoch:             1,
		PrimaryNodeID:     "node-a",
		SafekeeperNodeIDs: []string{"node-a", "node-b", "node-c"},
	}

	err1 := make(chan error, 1)
	go func() {
		_, merr := exec.MountPartition(ctx, desc)
		err1 <- merr
	}()

	<-entered

	// Concurrent second MountPartition while first is in progress MUST fail with ErrConflict.
	if _, err := exec.MountPartition(ctx, desc); !errors.Is(err, controlplane.ErrConflict) {
		t.Fatalf("expected ErrConflict for concurrent MountPartition, got %v", err)
	}

	close(release)
	if err := <-err1; err != nil {
		t.Fatalf("first MountPartition failed: %v", err)
	}

	// Post-mount duplicate MountPartition MUST also fail with ErrConflict.
	if _, err := exec.MountPartition(ctx, desc); !errors.Is(err, controlplane.ErrConflict) {
		t.Fatalf("expected ErrConflict for duplicate post-mount MountPartition, got %v", err)
	}
}

// =============================================================================
// Final Review Fix #7: Heartbeat-reported load (ReportedActivePartitions) is
// retained separately from metadata recomputation and enforced in placement.
// =============================================================================

func TestController_HeartbeatReportedLoadRetainedAcrossMetadataRecompute(t *testing.T) {
	ctx := context.Background()
	store := controlplane.NewMemoryStore()
	ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store: store,
	})
	if err != nil {
		t.Fatalf("NewController: %v", err)
	}

	for _, n := range []controlplane.NodeInfo{
		{NodeID: "node-a", AZ: "az-a", Role: controlplane.NodeRoleCompute, CapacityPartitions: 5, DiskCapacityBytes: 1000},
		{NodeID: "node-b", AZ: "az-b", Role: controlplane.NodeRoleCompute, CapacityPartitions: 5, DiskCapacityBytes: 1000},
	} {
		if _, err := ctrl.RegisterNode(ctx, n); err != nil {
			t.Fatalf("RegisterNode(%s): %v", n.NodeID, err)
		}
	}

	// node-a reports 5 active partitions via Heartbeat (at full capacity 5/5!).
	reported := 5
	hb, err := ctrl.Heartbeat(ctx, controlplane.HeartbeatRequest{
		NodeID:           "node-a",
		ActivePartitions: &reported,
	})
	if err != nil {
		t.Fatalf("Heartbeat node-a: %v", err)
	}
	if hb.ReportedActivePartitions != 5 {
		t.Fatalf("expected ReportedActivePartitions=5, got %+v", hb)
	}

	// Register an unrelated node-c (invokes recomputeActivePartitions(st)!).
	// node-a's ReportedActivePartitions MUST NOT be wiped out!
	if _, err := ctrl.RegisterNode(ctx, controlplane.NodeInfo{
		NodeID: "node-c", AZ: "az-c", Role: controlplane.NodeRoleCompute, CapacityPartitions: 5, DiskCapacityBytes: 1000,
	}); err != nil {
		t.Fatalf("RegisterNode node-c: %v", err)
	}

	// Place a new Cold partition: node-a is lexicographically smallest but its
	// ReportedActivePartitions (5/5) is at capacity, so it MUST NOT be chosen!
	desc, err := ctrl.CreatePartition(ctx, "p-respect-hb", controlplane.TierCold)
	if err != nil {
		t.Fatalf("CreatePartition: %v", err)
	}
	if desc.PrimaryNodeID == "node-a" {
		t.Fatalf("placement ignored retained Heartbeat ReportedActivePartitions=5/5 and placed on full node-a")
	}
}

// =============================================================================
// Final Round Fix #1 (Codex P1): isLogletSealedOrFenced uses an independent
// bounded context and fails closed (irreversible) when caller ctx is canceled
// right after sealing during warm standby promotion.
// =============================================================================

type cancelAfterSealLoglet struct {
	virtuallog.Loglet
	cancel func()
}

func (c *cancelAfterSealLoglet) PartitionID() string {
	if p, ok := c.Loglet.(virtuallog.PartitionIDProvider); ok {
		return p.PartitionID()
	}
	return ""
}

func (c *cancelAfterSealLoglet) LinearizableWatermark(ctx context.Context) (replication.Watermark, error) {
	if lwr, ok := c.Loglet.(virtuallog.LinearizableWatermarkReader); ok {
		return lwr.LinearizableWatermark(ctx)
	}
	return c.Loglet.Watermark(ctx)
}

func (c *cancelAfterSealLoglet) Seal(ctx context.Context) (uint64, error) {
	idx, err := c.Loglet.Seal(ctx)
	if err == nil && c.cancel != nil {
		c.cancel()
	}
	return idx, err
}

func TestLocalExecutor_WarmPromotionCanceledAfterSealMarkedIrreversible(t *testing.T) {
	setupCtx, cancelSetup := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancelSetup()

	reqCtx, cancelReq := context.WithCancel(setupCtx)
	defer cancelReq()

	clk := newTestClock(time.Date(2026, 12, 17, 5, 0, 0, 0, time.UTC))
	backend := objstore.NewMemoryBackend()
	store := controlplane.NewMemoryStore()

	var opens atomic.Int64
	exec, err := controlplane.NewLocalVirtualLogExecutor(controlplane.LocalVirtualLogExecutorConfig{
		BaseDir:     t.TempDir(),
		Backend:     backend,
		Prefix:      "cancel-after-seal",
		ApplyFunc:   kvApplyFunc,
		ApplierOpts: replication.Options{Sync: true},
		ReplicaPoll: 10 * time.Millisecond,
		OpenHotLoglet: func(ctx context.Context, partID string, epoch uint64, _ []string) (virtuallog.Loglet, error) {
			n := opens.Add(1)
			sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
				PartitionID:   partID,
				Epoch:         epoch,
				NodeIDs:       []uint64{1, 2, 3},
				TickInterval:  10 * time.Millisecond,
				ElectionTick:  8,
				HeartbeatTick: 1,
				Transport:     safekeeper.NewMemoryTransport(900 + n),
			})
			if err != nil {
				return nil, err
			}
			if _, err := sk.WaitLeader(ctx); err != nil {
				_ = sk.Close()
				return nil, err
			}
			if epoch == 1 {
				return &cancelAfterSealLoglet{Loglet: sk, cancel: cancelReq}, nil
			}
			return sk, nil
		},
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
	register3AZNodes(t, setupCtx, ctrl)

	const partID = "p-seal-cancel"
	desc1, err := ctrl.CreatePartition(setupCtx, partID, controlplane.TierHot)
	if err != nil {
		t.Fatalf("CreatePartition: %v", err)
	}
	primary, err := exec.MountPartition(setupCtx, desc1)
	if err != nil {
		t.Fatalf("MountPartition: %v", err)
	}
	if _, err := primary.Propose(setupCtx, "sc-1", []byte("k/1=v1"), nil); err != nil {
		t.Fatalf("Propose: %v", err)
	}

	// Mark primary dead while standbys stay healthy.
	clk.Advance(40 * time.Second)
	for _, nid := range []string{"node-a", "node-b", "node-c"} {
		if nid == desc1.PrimaryNodeID {
			continue
		}
		_, _ = ctrl.Heartbeat(setupCtx, controlplane.HeartbeatRequest{NodeID: nid})
	}

	// ReconcileOnce with reqCtx: Epoch 1 Seal succeeds and immediately cancels reqCtx!
	// Even though reqCtx is canceled, isLogletSealedOrFenced MUST probe with an
	// independent bounded context, detect the sealed predecessor, return
	// ErrIrreversibleTransition, and preserve PartitionMigrating + MigrationIrreversible!
	_, recErr := ctrl.ReconcileOnce(reqCtx)
	if !controlplane.IsIrreversibleTransition(recErr) {
		t.Fatalf("expected ErrIrreversibleTransition when ctx canceled right after seal, got %v", recErr)
	}

	mid, err := ctrl.GetPartition(setupCtx, partID)
	if err != nil {
		t.Fatalf("GetPartition mid: %v", err)
	}
	if mid.State != controlplane.PartitionMigrating || !mid.MigrationIrreversible {
		t.Fatalf("sealed predecessor was rolled back instead of remaining PartitionMigrating+Irreversible: %+v", mid)
	}

	// Subsequent ReconcileOnce with fresh setupCtx completes the failover cleanly!
	if _, err := ctrl.ReconcileOnce(setupCtx); err != nil {
		t.Fatalf("recovery ReconcileOnce: %v", err)
	}
	done, err := ctrl.GetPartition(setupCtx, partID)
	if err != nil {
		t.Fatalf("GetPartition done: %v", err)
	}
	if done.State != controlplane.PartitionActive || done.Epoch != 2 || done.PrimaryNodeID == desc1.PrimaryNodeID {
		t.Fatalf("expected completed Active Epoch=2 failover, got %+v", done)
	}
}

// =============================================================================
// Final Round Fix #2: Partial PromoteToPrimary that already adopted nextLoglet
// preserves and reuses that exact nextLoglet on retry without closing it.
// =============================================================================

func TestLocalExecutor_PartialPromoteToPrimaryReusesAdoptedNextLoglet(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	backend := objstore.NewMemoryBackend()
	var failSecondNextRecord atomic.Bool
	failSecondNextRecord.Store(true)

	flakyApply := func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
		if string(env.Payload) == "k/next-2=v2" && failSecondNextRecord.CompareAndSwap(true, false) {
			return nil, errors.New("injected mid-apply failure after first epoch-2 record applied")
		}
		return kvApplyFunc(batch, env)
	}

	var hotOpens atomic.Int32
	exec, err := controlplane.NewLocalVirtualLogExecutor(controlplane.LocalVirtualLogExecutorConfig{
		BaseDir:     t.TempDir(),
		Backend:     backend,
		Prefix:      "partial-promote-reuse",
		ApplyFunc:   flakyApply,
		ApplierOpts: replication.Options{Sync: true},
		ReplicaPoll: 10 * time.Millisecond,
		OpenHotLoglet: func(ctx context.Context, partID string, epoch uint64, _ []string) (virtuallog.Loglet, error) {
			n := hotOpens.Add(1)
			sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
				PartitionID:   partID,
				Epoch:         epoch,
				NodeIDs:       []uint64{1, 2, 3},
				TickInterval:  10 * time.Millisecond,
				ElectionTick:  8,
				HeartbeatTick: 1,
				Transport:     safekeeper.NewMemoryTransport(int64(1100 + n)),
			})
			if err != nil {
				return nil, err
			}
			if _, err := sk.WaitLeader(ctx); err != nil {
				_ = sk.Close()
				return nil, err
			}
			// Pre-populate Epoch 2 with 2 committed records so PromoteToPrimary
			// applies k/next-1 (binding targetRep.vlog to nextLoglet with
			// partialTransitionPromote) and then fails on k/next-2!
			if epoch == 2 {
				for _, spec := range [][2]string{{"n2-1", "k/next-1=v1"}, {"n2-2", "k/next-2=v2"}} {
					if _, aerr := sk.Append(ctx, replication.CommandEnvelope{
						Version:        replication.EnvelopeVersionV1,
						Watermark:      replication.Watermark{PartitionID: partID, Epoch: epoch},
						IdempotencyKey: spec[0],
						Payload:        []byte(spec[1]),
					}); aerr != nil {
						_ = sk.Close()
						return nil, aerr
					}
				}
			}
			return sk, nil
		},
	})
	if err != nil {
		t.Fatalf("NewLocalVirtualLogExecutor: %v", err)
	}
	t.Cleanup(func() { _ = exec.Close() })

	desc := &controlplane.PartitionDescriptor{
		PartitionID:       "p-partial-reuse",
		Tier:              controlplane.TierHot,
		Epoch:             1,
		PrimaryNodeID:     "node-a",
		ReplicaNodeIDs:    []string{"node-b"},
		SafekeeperNodeIDs: []string{"node-a", "node-b", "node-c"},
	}
	if _, err := exec.MountPartition(ctx, desc); err != nil {
		t.Fatalf("MountPartition: %v", err)
	}

	// Attempt 1: fails on k/next-2 AFTER targetRep adopted nextLoglet!
	// MUST return ErrIrreversibleTransition and MUST NOT close nextLoglet!
	_, perr := exec.PromoteReplicaWithReport(ctx, desc, "node-b", 2)
	if !controlplane.IsIrreversibleTransition(perr) {
		t.Fatalf("expected ErrIrreversibleTransition after partial PromoteToPrimary, got %v", perr)
	}
	if hotOpens.Load() != 2 {
		t.Fatalf("expected 2 hot loglet opens (epoch 1 + epoch 2), got %d", hotOpens.Load())
	}

	// Attempt 2: MUST reuse the exact adopted nextLoglet (hotOpens stays 2!) and succeed!
	if _, err := exec.PromoteReplicaWithReport(ctx, desc, "node-b", 2); err != nil {
		t.Fatalf("retry PromoteReplicaWithReport: %v", err)
	}
	if hotOpens.Load() != 2 {
		t.Fatalf("expected adopted nextLoglet reused on retry (hotOpens==2), got %d", hotOpens.Load())
	}

	newPrimary, ok := exec.PrimaryHost("p-partial-reuse")
	if !ok {
		t.Fatalf("promoted primary missing")
	}
	if err := newPrimary.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}, func(db *treedb.DB) error {
		for _, tc := range [][2]string{{"k/next-1", "v1"}, {"k/next-2", "v2"}} {
			got, err := db.Get([]byte(tc[0]))
			if err != nil || string(got) != tc[1] {
				return fmt.Errorf("%s=%q err=%v", tc[0], string(got), err)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("promoted primary missing epoch-2 records after partial-promote retry: %v", err)
	}
}

// =============================================================================
// Final Round Fix #3: Independent lease-expiry watchdog cancels execCtx even
// when MetadataStore.Load/CompareAndSwap blocks indefinitely during renewal.
// =============================================================================

type blockingRenewMetadataStore struct {
	controlplane.MetadataStore
	block   atomic.Bool
	unblock chan struct{}
}

func (s *blockingRenewMetadataStore) Load(ctx context.Context) (*controlplane.ClusterState, string, error) {
	if s.block.Load() {
		select {
		case <-ctx.Done():
			return nil, "", ctx.Err()
		case <-s.unblock:
		}
	}
	return s.MetadataStore.Load(ctx)
}

func (s *blockingRenewMetadataStore) CompareAndSwap(ctx context.Context, expectedToken string, next *controlplane.ClusterState) (string, error) {
	if s.block.Load() {
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-s.unblock:
		}
	}
	return s.MetadataStore.CompareAndSwap(ctx, expectedToken, next)
}

type cancelNotifyingSlowExecutor struct {
	controlplane.NoopExecutor
	delay    time.Duration
	started  chan struct{}
	canceled chan struct{}
	once     sync.Once
}

func (e *cancelNotifyingSlowExecutor) DemoteToCold(ctx context.Context, _ *controlplane.PartitionDescriptor, _ uint64) error {
	e.once.Do(func() { close(e.started) })
	timer := time.NewTimer(e.delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		close(e.canceled)
		return ctx.Err()
	}
}

func TestController_LeaseExpiryWatchdogCancelsExecutionOnBlockedStore(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	unblock := make(chan struct{})
	store := &blockingRenewMetadataStore{
		MetadataStore: controlplane.NewMemoryStore(),
		unblock:       unblock,
	}
	exec := &cancelNotifyingSlowExecutor{
		delay:    3 * time.Second,
		started:  make(chan struct{}),
		canceled: make(chan struct{}),
	}

	ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store:             store,
		Executor:          exec,
		MigrationLeaseTTL: 60 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewController: %v", err)
	}
	register3AZNodes(t, ctx, ctrl)
	if _, err := ctrl.CreatePartition(ctx, "p-hung-store", controlplane.TierHot); err != nil {
		t.Fatalf("CreatePartition: %v", err)
	}

	done := make(chan error, 1)
	go func() {
		_, merr := ctrl.MigrateTier(ctx, "p-hung-store", controlplane.TierCold)
		done <- merr
	}()

	<-exec.started
	// Permanently block MetadataStore while executor is running; the independent
	// lease-expiry watchdog MUST cancel execCtx (and the blocked renewal call) at
	// confirmedLeaseUntil BEFORE the store is ever unblocked!
	store.block.Store(true)

	select {
	case <-exec.canceled:
		// Confirmed: execCtx canceled while store is STILL permanently blocked!
	case <-time.After(1 * time.Second):
		close(unblock)
		t.Fatalf("lease-expiry watchdog failed to cancel execution while MetadataStore was blocked")
	}

	// Now unblock store so cleanup completes promptly and verify MigrateTier returns context.Canceled.
	store.block.Store(false)
	close(unblock)

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected execCtx canceled by lease-expiry watchdog, got %v", err)
		}
	case <-time.After(1 * time.Second):
		t.Fatalf("MigrateTier did not finish after unblocking store")
	}
}

// =============================================================================
// Final Round Fix #4: Reclaimed migrations (MigrationAttempt > 1) never roll
// back to PartitionActive on ordinary recovery errors like ErrNotFound.
// =============================================================================

func TestController_ReclaimedMigrationDoesNotRollbackOnOrdinaryRecoveryError(t *testing.T) {
	ctx := context.Background()
	clk := newTestClock(time.Date(2026, 12, 17, 6, 0, 0, 0, time.UTC))
	store := controlplane.NewMemoryStore()

	exec := &scriptedDemoteExecutor{
		errors: []error{
			controlplane.ErrNotFound, // ordinary non-irreversible error on reclaimed attempt 2!
			nil,                      // succeeds on attempt 3
		},
	}

	ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store:    store,
		Executor: exec,
		Clock:    clk.Now,
	})
	if err != nil {
		t.Fatalf("NewController: %v", err)
	}
	register3AZNodes(t, ctx, ctrl)
	if _, err := ctrl.CreatePartition(ctx, "p-reclaim-safe", controlplane.TierHot); err != nil {
		t.Fatalf("CreatePartition: %v", err)
	}

	// Simulate worker 1 having claimed Attempt 1, executed DemoteToCold, and
	// crashed before committing (lease expired, MigrationIrreversible still false).
	st, tok, err := store.Load(ctx)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	p := st.Partitions["p-reclaim-safe"]
	p.State = controlplane.PartitionMigrating
	p.TargetTier = controlplane.TierCold
	p.PendingAction = controlplane.ActionMigrateTier
	p.PendingEpoch = 2
	p.MigrationID = "mig-crashed-before-commit"
	p.MigrationOwner = "crashed-ctrl"
	p.MigrationAttempt = 1
	p.MigrationLeaseUntil = clk.Now().Add(-5 * time.Second) // expired
	p.Version++
	st.Version++
	if _, err := store.CompareAndSwap(ctx, tok, st); err != nil {
		t.Fatalf("inject crashed attempt 1: %v", err)
	}

	// Reclaim via ReconcileOnce (bumps MigrationAttempt to 2 > 1) and fail with
	// ordinary ErrNotFound -> MUST NOT roll back to PartitionActive!
	if _, err := ctrl.ReconcileOnce(ctx); !errors.Is(err, controlplane.ErrNotFound) {
		t.Fatalf("expected ErrNotFound on reclaimed attempt 2, got %v", err)
	}
	mid, err := ctrl.GetPartition(ctx, "p-reclaim-safe")
	if err != nil {
		t.Fatalf("GetPartition mid: %v", err)
	}
	if mid.State != controlplane.PartitionMigrating || mid.MigrationAttempt != 2 {
		t.Fatalf("reclaimed migration was wrongly rolled back on ordinary error: %+v", mid)
	}

	// Attempt 3 succeeds and commits TierCold!
	if _, err := ctrl.ReconcileOnce(ctx); err != nil {
		t.Fatalf("ReconcileOnce attempt 3: %v", err)
	}
	done, err := ctrl.GetPartition(ctx, "p-reclaim-safe")
	if err != nil {
		t.Fatalf("GetPartition done: %v", err)
	}
	if done.State != controlplane.PartitionActive || done.Tier != controlplane.TierCold || done.Epoch != 2 {
		t.Fatalf("expected completed Active TierCold epoch=2, got %+v", done)
	}
}

// =============================================================================
// Final Round Fix #5: DemoteToCold checks RemoveReplica errors and retries
// idempotent standby cleanup before committing TierCold.
// =============================================================================

func TestController_DemoteToColdRemoveReplicaFailureIsIrreversibleAndRetries(t *testing.T) {
	ctx := context.Background()
	clk := newTestClock(time.Date(2026, 12, 17, 7, 0, 0, 0, time.UTC))
	store := controlplane.NewMemoryStore()
	exec := &failRemoveOnceReplicaExecutor{failNextRemove: true}

	ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store:    store,
		Executor: exec,
		Clock:    clk.Now,
	})
	if err != nil {
		t.Fatalf("NewController: %v", err)
	}
	register3AZNodes(t, ctx, ctrl)

	desc, err := ctrl.CreatePartition(ctx, "p-demote-rem", controlplane.TierHot)
	if err != nil {
		t.Fatalf("CreatePartition: %v", err)
	}
	if len(desc.ReplicaNodeIDs) != 2 {
		t.Fatalf("expected 2 warm standbys, got %v", desc.ReplicaNodeIDs)
	}

	// Attempt 1: DemoteToCold succeeds, first RemoveReplica fails -> MUST return
	// ErrIrreversibleTransition and keep PartitionMigrating + MigrationIrreversible=true!
	_, migErr := ctrl.MigrateTier(ctx, "p-demote-rem", controlplane.TierCold)
	if !controlplane.IsIrreversibleTransition(migErr) {
		t.Fatalf("expected ErrIrreversibleTransition when RemoveReplica fails after DemoteToCold, got %v", migErr)
	}
	mid, err := ctrl.GetPartition(ctx, "p-demote-rem")
	if err != nil {
		t.Fatalf("GetPartition mid: %v", err)
	}
	if mid.State != controlplane.PartitionMigrating || !mid.MigrationIrreversible {
		t.Fatalf("expected PartitionMigrating + MigrationIrreversible=true, got %+v", mid)
	}

	// Attempt 2: ReconcileOnce retries standby cleanup and commits TierCold!
	if _, err := ctrl.ReconcileOnce(ctx); err != nil {
		t.Fatalf("retry ReconcileOnce: %v", err)
	}
	done, err := ctrl.GetPartition(ctx, "p-demote-rem")
	if err != nil {
		t.Fatalf("GetPartition done: %v", err)
	}
	if done.State != controlplane.PartitionActive || done.Tier != controlplane.TierCold || done.Epoch != 2 || len(done.ReplicaNodeIDs) != 0 {
		t.Fatalf("expected Active TierCold Epoch=2 with 0 replicas, got %+v", done)
	}
	if exec.removeCalls < 3 {
		t.Fatalf("expected failed RemoveReplica + 2 successful retries (>=3 calls), got %d", exec.removeCalls)
	}
}

// =============================================================================
// Final Polish Fix #1 (Codex P1): Cold-mount failover Seal error after sealing
// the underlying loglet is wrapped with ErrIrreversibleTransition.
// =============================================================================

type failAfterSealLoglet struct {
	virtuallog.Loglet
}

func (f *failAfterSealLoglet) PartitionID() string {
	if p, ok := f.Loglet.(virtuallog.PartitionIDProvider); ok {
		return p.PartitionID()
	}
	return ""
}

func (f *failAfterSealLoglet) LinearizableWatermark(ctx context.Context) (replication.Watermark, error) {
	if lwr, ok := f.Loglet.(virtuallog.LinearizableWatermarkReader); ok {
		return lwr.LinearizableWatermark(ctx)
	}
	return f.Loglet.Watermark(ctx)
}

func (f *failAfterSealLoglet) IsWriteEligible() bool {
	if wep, ok := f.Loglet.(virtuallog.WriteEligibleProvider); ok {
		return wep.IsWriteEligible()
	}
	return true
}

func (f *failAfterSealLoglet) Seal(ctx context.Context) (uint64, error) {
	// Durably seal the underlying S3CAS loglet, then simulate a post-seal error
	// (such as persisting sealed_epoch_<E>.json failing).
	_, err := f.Loglet.Seal(ctx)
	if err != nil {
		return 0, err
	}
	return 0, errors.New("injected post-seal archive error")
}

func TestLocalExecutor_ColdMountFailoverSealErrorAfterSealingIsIrreversible(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	backend := objstore.NewMemoryBackend()
	exec, err := controlplane.NewLocalVirtualLogExecutor(controlplane.LocalVirtualLogExecutorConfig{
		BaseDir:     t.TempDir(),
		Backend:     backend,
		Prefix:      "cold-seal-irrev",
		ApplyFunc:   kvApplyFunc,
		ApplierOpts: replication.Options{Sync: true},
		OpenColdLoglet: func(ctx context.Context, partID string, epoch uint64, ownerID string, b objstore.Backend, pfx string) (virtuallog.Loglet, error) {
			l, oerr := s3cas.Open(ctx, s3cas.Config{
				PartitionID: partID,
				Epoch:       epoch,
				OwnerID:     ownerID,
				Prefix:      pfx,
				Backend:     b,
			})
			if oerr != nil {
				return nil, oerr
			}
			if epoch == 1 {
				return &failAfterSealLoglet{Loglet: l}, nil
			}
			return l, nil
		},
	})
	if err != nil {
		t.Fatalf("NewLocalVirtualLogExecutor: %v", err)
	}
	t.Cleanup(func() { _ = exec.Close() })

	desc := &controlplane.PartitionDescriptor{
		PartitionID:   "p-cold-seal-err",
		Tier:          controlplane.TierCold,
		Epoch:         1,
		PrimaryNodeID: "node-a",
	}
	if _, err := exec.MountPartition(ctx, desc); err != nil {
		t.Fatalf("MountPartition: %v", err)
	}

	// Cold-mount failover onto node-b: Seal durably seals epoch 1 then returns an error.
	// MUST be wrapped with ErrIrreversibleTransition so Controller does NOT roll back!
	_, perr := exec.PromoteReplicaWithReport(ctx, desc, "node-b", 2)
	if !controlplane.IsIrreversibleTransition(perr) {
		t.Fatalf("expected ErrIrreversibleTransition when Seal fails after sealing underlying loglet, got %v", perr)
	}
}

// =============================================================================
// Final Polish Fix #3: Heartbeat applies PartitionMetrics ONLY from the
// partition's PrimaryNodeID and never regresses LastWriteAt backwards.
// =============================================================================

func TestController_HeartbeatMetricsOnlyFromPrimaryAndMonotonicLastWriteAt(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 17, 8, 0, 0, 0, time.UTC)
	clk := newTestClock(t0)
	ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store: controlplane.NewMemoryStore(),
		Clock: clk.Now,
	})
	if err != nil {
		t.Fatalf("NewController: %v", err)
	}
	register3AZNodes(t, ctx, ctrl)

	desc, err := ctrl.CreatePartition(ctx, "p-metrics-guard", controlplane.TierHot)
	if err != nil {
		t.Fatalf("CreatePartition: %v", err)
	}
	primaryID := desc.PrimaryNodeID
	nonPrimaryID := desc.ReplicaNodeIDs[0]

	// 1. Primary reports fresh LastWriteAt (t0 + 5m) and WriteOpsPerSec (42.0) -> applied.
	tNew := t0.Add(5 * time.Minute)
	if _, err := ctrl.Heartbeat(ctx, controlplane.HeartbeatRequest{
		NodeID: primaryID,
		PartitionMetrics: map[string]controlplane.PartitionMetrics{
			"p-metrics-guard": {LastWriteAt: tNew, WriteOpsPerSec: 42.0},
		},
	}); err != nil {
		t.Fatalf("primary Heartbeat: %v", err)
	}

	// 2. Non-primary node sends stale metrics -> MUST be ignored!
	if _, err := ctrl.Heartbeat(ctx, controlplane.HeartbeatRequest{
		NodeID: nonPrimaryID,
		PartitionMetrics: map[string]controlplane.PartitionMetrics{
			"p-metrics-guard": {LastWriteAt: t0.Add(10 * time.Minute), WriteOpsPerSec: 0.0},
		},
	}); err != nil {
		t.Fatalf("non-primary Heartbeat: %v", err)
	}
	p1, err := ctrl.GetPartition(ctx, "p-metrics-guard")
	if err != nil {
		t.Fatalf("GetPartition: %v", err)
	}
	if !p1.LastWriteAt.Equal(tNew) || p1.WriteOpsPerSec != 42.0 {
		t.Fatalf("non-primary heartbeat corrupted partition metrics: got LastWriteAt=%v QPS=%v", p1.LastWriteAt, p1.WriteOpsPerSec)
	}

	// 3. Primary sends an older LastWriteAt (t0 + 1m < tNew) -> LastWriteAt MUST NOT regress!
	if _, err := ctrl.Heartbeat(ctx, controlplane.HeartbeatRequest{
		NodeID: primaryID,
		PartitionMetrics: map[string]controlplane.PartitionMetrics{
			"p-metrics-guard": {LastWriteAt: t0.Add(1 * time.Minute), WriteOpsPerSec: 15.0},
		},
	}); err != nil {
		t.Fatalf("primary older-timestamp Heartbeat: %v", err)
	}
	p2, err := ctrl.GetPartition(ctx, "p-metrics-guard")
	if err != nil {
		t.Fatalf("GetPartition: %v", err)
	}
	if !p2.LastWriteAt.Equal(tNew) || p2.WriteOpsPerSec != 15.0 {
		t.Fatalf("primary heartbeat regressed LastWriteAt: got %v want %v (QPS=%v)", p2.LastWriteAt, tNew, p2.WriteOpsPerSec)
	}
}

// =============================================================================
// Final 4 Polish Fixes — Targeted Regression Tests
// =============================================================================

// Polish Fix #1: PromoteToHot AND DemoteToCold probe isLogletSealedOrFenced on
// error so S3CAS/Safekeeper post-seal failures are wrapped as irreversible.
func TestLocalExecutor_TierMigrationSealErrorAfterSealingIsIrreversible(t *testing.T) {
	t.Run("PromoteToHot", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		backend := objstore.NewMemoryBackend()
		exec, err := controlplane.NewLocalVirtualLogExecutor(controlplane.LocalVirtualLogExecutorConfig{
			BaseDir:     t.TempDir(),
			Backend:     backend,
			Prefix:      "promote-seal-irrev",
			ApplyFunc:   kvApplyFunc,
			ApplierOpts: replication.Options{Sync: true},
			OpenColdLoglet: func(ctx context.Context, partID string, epoch uint64, ownerID string, b objstore.Backend, pfx string) (virtuallog.Loglet, error) {
				l, oerr := s3cas.Open(ctx, s3cas.Config{
					PartitionID: partID,
					Epoch:       epoch,
					OwnerID:     ownerID,
					Prefix:      pfx,
					Backend:     b,
				})
				if oerr != nil {
					return nil, oerr
				}
				return &failAfterSealLoglet{Loglet: l}, nil
			},
			OpenHotLoglet: func(ctx context.Context, partID string, epoch uint64, _ []string) (virtuallog.Loglet, error) {
				sk, oerr := safekeeper.NewClusterLoglet(safekeeper.Config{
					PartitionID:   partID,
					Epoch:         epoch,
					NodeIDs:       []uint64{1, 2, 3},
					WorkerCount:   2,
					TickInterval:  10 * time.Millisecond,
					ElectionTick:  8,
					HeartbeatTick: 1,
					Transport:     safekeeper.NewMemoryTransport(int64(9001 + epoch)),
				})
				if oerr != nil {
					return nil, oerr
				}
				if _, werr := sk.WaitLeader(ctx); werr != nil {
					_ = sk.Close()
					return nil, werr
				}
				return sk, nil
			},
		})
		if err != nil {
			t.Fatalf("NewLocalVirtualLogExecutor: %v", err)
		}
		t.Cleanup(func() { _ = exec.Close() })

		desc := &controlplane.PartitionDescriptor{
			PartitionID:   "p-prom-seal-err",
			Tier:          controlplane.TierCold,
			Epoch:         1,
			PrimaryNodeID: "node-a",
		}
		if _, err := exec.MountPartition(ctx, desc); err != nil {
			t.Fatalf("MountPartition: %v", err)
		}

		perr := exec.PromoteToHot(ctx, desc, []string{"node-a", "node-b", "node-c"}, 2)
		if !controlplane.IsIrreversibleTransition(perr) {
			t.Fatalf("expected ErrIrreversibleTransition when PromoteToHot Seal fails after sealing S3CAS loglet, got %v", perr)
		}
	})

	t.Run("DemoteToCold", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		backend := objstore.NewMemoryBackend()
		exec, err := controlplane.NewLocalVirtualLogExecutor(controlplane.LocalVirtualLogExecutorConfig{
			BaseDir:     t.TempDir(),
			Backend:     backend,
			Prefix:      "demote-seal-irrev",
			ApplyFunc:   kvApplyFunc,
			ApplierOpts: replication.Options{Sync: true},
			OpenHotLoglet: func(ctx context.Context, partID string, epoch uint64, _ []string) (virtuallog.Loglet, error) {
				l, oerr := safekeeper.NewClusterLoglet(safekeeper.Config{
					PartitionID:   partID,
					Epoch:         epoch,
					NodeIDs:       []uint64{1, 2, 3},
					WorkerCount:   2,
					TickInterval:  10 * time.Millisecond,
					ElectionTick:  8,
					HeartbeatTick: 1,
					Transport:     safekeeper.NewMemoryTransport(int64(9101 + epoch)),
				})
				if oerr != nil {
					return nil, oerr
				}
				if _, werr := l.WaitLeader(ctx); werr != nil {
					_ = l.Close()
					return nil, werr
				}
				return &failAfterSealLoglet{Loglet: l}, nil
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

		desc := &controlplane.PartitionDescriptor{
			PartitionID:       "p-demote-seal-err",
			Tier:              controlplane.TierHot,
			Epoch:             1,
			PrimaryNodeID:     "node-a",
			SafekeeperNodeIDs: []string{"node-a", "node-b", "node-c"},
		}
		if _, err := exec.MountPartition(ctx, desc); err != nil {
			t.Fatalf("MountPartition: %v", err)
		}

		derr := exec.DemoteToCold(ctx, desc, 2)
		if !controlplane.IsIrreversibleTransition(derr) {
			t.Fatalf("expected ErrIrreversibleTransition when DemoteToCold Seal fails after sealing Safekeeper loglet, got %v", derr)
		}
	})
}

// Polish Fix #2: checkAndRecordMigrationAttemptLocked rejects delayed calls
// across successive migration IDs using monotonic PartitionDescriptor.Version.
func TestLocalExecutor_StaleCrossMigrationVersionRejected(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	backend := objstore.NewMemoryBackend()
	exec := newLiveLocalExecutor(t, backend, "cross-mig-fence")

	baseDesc := &controlplane.PartitionDescriptor{
		PartitionID:       "p-ver-fence",
		Tier:              controlplane.TierHot,
		Epoch:             1,
		PrimaryNodeID:     "node-a",
		SafekeeperNodeIDs: []string{"node-a", "node-b", "node-c"},
		Version:           1,
	}
	if _, err := exec.MountPartition(ctx, baseDesc); err != nil {
		t.Fatalf("MountPartition: %v", err)
	}

	// Newer migration (mig-2, attempt 1, version 5) executes AddReplica("node-b").
	newerDesc := baseDesc.Clone()
	newerDesc.MigrationID = "mig-2"
	newerDesc.MigrationAttempt = 1
	newerDesc.Version = 5
	if err := exec.AddReplica(ctx, newerDesc, "node-b"); err != nil {
		t.Fatalf("AddReplica with newer version 5: %v", err)
	}

	// Delayed operation from an older migration (mig-1, attempt 2, version 3)
	// MUST be rejected with ErrConflict even though MigrationID differs and
	// MigrationAttempt is numerically larger than mig-2's attempt!
	staleDesc := baseDesc.Clone()
	staleDesc.MigrationID = "mig-1"
	staleDesc.MigrationAttempt = 2
	staleDesc.Version = 3
	if err := exec.RemoveReplica(ctx, staleDesc, "node-b"); !errors.Is(err, controlplane.ErrConflict) {
		t.Fatalf("expected ErrConflict for stale cross-migration version 3 < 5 in RemoveReplica, got %v", err)
	}
	if _, err := exec.PromoteReplicaWithReport(ctx, staleDesc, "node-b", 2); !errors.Is(err, controlplane.ErrConflict) {
		t.Fatalf("expected ErrConflict for stale cross-migration version 3 < 5 in PromoteReplica, got %v", err)
	}
	if _, ok := exec.ReplicaHost("p-ver-fence", "node-b"); !ok {
		t.Fatalf("stale RemoveReplica unexpectedly removed live replica node-b")
	}
}

// Polish Fix #3: validatePlannedActionLocked for ActionReplaceSafekeeper
// rejects stale actions when oldNodeID revived (without AZ violation) OR when
// the planned replacement fails to preserve/improve attainable AZ spread.
type mutateOnNthLoadStore struct {
	controlplane.MetadataStore
	mu      sync.Mutex
	loads   int
	target  int
	mutated bool
	mutate  func(ctx context.Context, base controlplane.MetadataStore) error
}

func (s *mutateOnNthLoadStore) Load(ctx context.Context) (*controlplane.ClusterState, string, error) {
	s.mu.Lock()
	s.loads++
	shouldMutate := s.loads == s.target && s.mutate != nil
	fn := s.mutate
	if shouldMutate {
		s.mutate = nil
		s.mutated = true
	}
	s.mu.Unlock()
	if shouldMutate {
		if err := fn(ctx, s.MetadataStore); err != nil {
			return nil, "", err
		}
	}
	return s.MetadataStore.Load(ctx)
}

type recordingSafekeeperExecutor struct {
	controlplane.NoopExecutor
	mu       sync.Mutex
	replaces [][2]string
}

func (e *recordingSafekeeperExecutor) ReplaceSafekeeper(_ context.Context, _ *controlplane.PartitionDescriptor, oldNodeID, newNodeID string) error {
	e.mu.Lock()
	e.replaces = append(e.replaces, [2]string{oldNodeID, newNodeID})
	e.mu.Unlock()
	return nil
}

func TestController_ReplaceSafekeeperRevalidationRejectsStaleRevivedOrSuboptimalAZ(t *testing.T) {
	t.Run("RevivedOldSafekeeperRejected", func(t *testing.T) {
		ctx := context.Background()
		t0 := time.Date(2026, 12, 17, 9, 0, 0, 0, time.UTC)
		clk := newTestClock(t0)
		baseStore := controlplane.NewMemoryStore()
		exec := &recordingSafekeeperExecutor{}

		ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
			Store:          baseStore,
			Executor:       exec,
			SuspectTimeout: 10 * time.Second,
			DeadTimeout:    30 * time.Second,
			Clock:          clk.Now,
		})
		if err != nil {
			t.Fatalf("NewController: %v", err)
		}
		register3AZNodes(t, ctx, ctrl)
		if _, err := ctrl.RegisterNode(ctx, controlplane.NodeInfo{
			NodeID: "sk-spare", AZ: "az-a", SafekeeperAddr: "10.0.1.9:7100",
			Role: controlplane.NodeRoleSafekeeper, DiskCapacityBytes: 1000,
		}); err != nil {
			t.Fatalf("RegisterNode sk-spare: %v", err)
		}

		// Seed Hot partition with primary=node-b, replicas=[node-c], safekeepers=[node-a (DEAD), node-b, node-c].
		st, tok, err := baseStore.Load(ctx)
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		st.Nodes["node-a"].Health = controlplane.NodeDead
		st.Nodes["node-a"].LastHeartbeat = t0.Add(-60 * time.Second)
		st.Partitions["p-sk-revive"] = &controlplane.PartitionDescriptor{
			PartitionID:       "p-sk-revive",
			Tier:              controlplane.TierHot,
			Epoch:             1,
			PrimaryNodeID:     "node-b",
			ReplicaNodeIDs:    []string{"node-c"},
			SafekeeperNodeIDs: []string{"node-a", "node-b", "node-c"},
			State:             controlplane.PartitionActive,
			LastMovedAt:       t0,
			LastWriteAt:       t0,
			Version:           1,
		}
		st.Version++
		if _, err := baseStore.CompareAndSwap(ctx, tok, st); err != nil {
			t.Fatalf("seed state: %v", err)
		}

		// Wrap store: Load #1 = interrupted check, Load #2 = EvaluateHealth,
		// Load #3 = PlanReconcile (plans ReplaceSafekeeper node-a -> sk-spare),
		// Load #4 = executePlannedAction CAS prepare -> right before Load #4,
		// revive node-a to NodeHealthy!
		hookStore := &mutateOnNthLoadStore{
			MetadataStore: baseStore,
			target:        4,
			mutate: func(ctx context.Context, base controlplane.MetadataStore) error {
				cur, tkn, lerr := base.Load(ctx)
				if lerr != nil {
					return lerr
				}
				cur.Nodes["node-a"].Health = controlplane.NodeHealthy
				cur.Nodes["node-a"].LastHeartbeat = clk.Now()
				cur.Version++
				_, cerr := base.CompareAndSwap(ctx, tkn, cur)
				return cerr
			},
		}
		hookCtrl, err := controlplane.NewController(controlplane.ControllerConfig{
			Store:          hookStore,
			Executor:       exec,
			SuspectTimeout: 10 * time.Second,
			DeadTimeout:    30 * time.Second,
			Clock:          clk.Now,
		})
		if err != nil {
			t.Fatalf("NewController hookCtrl: %v", err)
		}

		if _, err := hookCtrl.ReconcileOnce(ctx); err != nil {
			t.Fatalf("ReconcileOnce: %v", err)
		}
		if !hookStore.mutated {
			t.Fatalf("expected hook to fire right before CAS prepare (Load #4), saw %d loads", hookStore.loads)
		}
		if len(exec.replaces) != 0 {
			t.Fatalf("expected stale ActionReplaceSafekeeper skipped after node-a revived, got %v", exec.replaces)
		}
		got, err := hookCtrl.GetPartition(ctx, "p-sk-revive")
		if err != nil {
			t.Fatalf("GetPartition: %v", err)
		}
		if got.SafekeeperNodeIDs[0] != "node-a" {
			t.Fatalf("expected node-a retained in SafekeeperNodeIDs, got %v", got.SafekeeperNodeIDs)
		}
	})

	t.Run("UncoveredHealthyAZAppearsRejectsSuboptimalSameAZPlan", func(t *testing.T) {
		ctx := context.Background()
		t0 := time.Date(2026, 12, 17, 9, 30, 0, 0, time.UTC)
		clk := newTestClock(t0)
		baseStore := controlplane.NewMemoryStore()
		exec := &recordingSafekeeperExecutor{}

		ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
			Store:          baseStore,
			Executor:       exec,
			SuspectTimeout: 10 * time.Second,
			DeadTimeout:    30 * time.Second,
			Clock:          clk.Now,
		})
		if err != nil {
			t.Fatalf("NewController: %v", err)
		}
		register3AZNodes(t, ctx, ctrl)
		if _, err := ctrl.RegisterNode(ctx, controlplane.NodeInfo{
			NodeID: "sk-b2", AZ: "az-b", SafekeeperAddr: "10.0.2.9:7100",
			Role: controlplane.NodeRoleSafekeeper, DiskCapacityBytes: 1000,
		}); err != nil {
			t.Fatalf("RegisterNode sk-b2: %v", err)
		}

		// node-a (az-a) is Dead and initially NO other az-a safekeeper exists, so
		// PlanReconcile picks sk-b2 (az-b).
		st, tok, err := baseStore.Load(ctx)
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		st.Nodes["node-a"].Health = controlplane.NodeDead
		st.Nodes["node-a"].LastHeartbeat = t0.Add(-60 * time.Second)
		st.Partitions["p-sk-az"] = &controlplane.PartitionDescriptor{
			PartitionID:       "p-sk-az",
			Tier:              controlplane.TierHot,
			Epoch:             1,
			PrimaryNodeID:     "node-b",
			ReplicaNodeIDs:    []string{"node-c"},
			SafekeeperNodeIDs: []string{"node-a", "node-b", "node-c"},
			State:             controlplane.PartitionActive,
			LastMovedAt:       t0,
			LastWriteAt:       t0,
			Version:           1,
		}
		st.Version++
		if _, err := baseStore.CompareAndSwap(ctx, tok, st); err != nil {
			t.Fatalf("seed state: %v", err)
		}

		// Right before CAS prepare (Load #4), a healthy az-a safekeeper sk-a2 joins!
		hookStore := &mutateOnNthLoadStore{
			MetadataStore: baseStore,
			target:        4,
			mutate: func(ctx context.Context, base controlplane.MetadataStore) error {
				cur, tkn, lerr := base.Load(ctx)
				if lerr != nil {
					return lerr
				}
				cur.Nodes["sk-a2"] = &controlplane.NodeInfo{
					NodeID:            "sk-a2",
					AZ:                "az-a",
					SafekeeperAddr:    "10.0.1.99:7100",
					Role:              controlplane.NodeRoleSafekeeper,
					DiskCapacityBytes: 1000,
					Health:            controlplane.NodeHealthy,
					LastHeartbeat:     clk.Now(),
				}
				cur.Version++
				_, cerr := base.CompareAndSwap(ctx, tkn, cur)
				return cerr
			},
		}
		hookCtrl, err := controlplane.NewController(controlplane.ControllerConfig{
			Store:          hookStore,
			Executor:       exec,
			SuspectTimeout: 10 * time.Second,
			DeadTimeout:    30 * time.Second,
			Clock:          clk.Now,
		})
		if err != nil {
			t.Fatalf("NewController hookCtrl: %v", err)
		}

		// Pass 1: stale same-AZ plan (node-a -> sk-b2) MUST be skipped because az-a
		// now has healthy sk-a2!
		if _, err := hookCtrl.ReconcileOnce(ctx); err != nil {
			t.Fatalf("ReconcileOnce pass 1: %v", err)
		}
		if !hookStore.mutated {
			t.Fatalf("expected hook to fire right before CAS prepare (Load #4), saw %d loads", hookStore.loads)
		}
		if len(exec.replaces) != 0 {
			t.Fatalf("expected suboptimal same-AZ ReplaceSafekeeper skipped once sk-a2 became healthy, got %v", exec.replaces)
		}

		// Pass 2: fresh plan picks sk-a2 and achieves full 3-AZ spread!
		if _, err := hookCtrl.ReconcileOnce(ctx); err != nil {
			t.Fatalf("ReconcileOnce pass 2: %v", err)
		}
		if len(exec.replaces) != 1 || exec.replaces[0] != [2]string{"node-a", "sk-a2"} {
			t.Fatalf("expected replacement [node-a -> sk-a2], got %v", exec.replaces)
		}
	})
}

// Polish Fix #4: LocalVirtualLogExecutor tracks mounted DB directories and
// reclaims retired directories on RemoveReplica, PromoteReplicaWithReport
// (warm standby + cold-mount recovery), and Close.
func TestLocalExecutor_ReclaimsRetiredMountDirsOnMoveAndClose(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	baseDir := t.TempDir()
	backend := objstore.NewMemoryBackend()
	exec, err := controlplane.NewLocalVirtualLogExecutor(controlplane.LocalVirtualLogExecutorConfig{
		BaseDir:     baseDir,
		Backend:     backend,
		Prefix:      "reclaim-dirs",
		ApplyFunc:   kvApplyFunc,
		ApplierOpts: replication.Options{Sync: true},
		ReplicaPoll: 5 * time.Millisecond,
		OpenHotLoglet: func(ctx context.Context, partID string, epoch uint64, _ []string) (virtuallog.Loglet, error) {
			sk, oerr := safekeeper.NewClusterLoglet(safekeeper.Config{
				PartitionID:   partID,
				Epoch:         epoch,
				NodeIDs:       []uint64{1, 2, 3},
				WorkerCount:   2,
				TickInterval:  10 * time.Millisecond,
				ElectionTick:  8,
				HeartbeatTick: 1,
				Transport:     safekeeper.NewMemoryTransport(int64(9201 + epoch)),
			})
			if oerr != nil {
				return nil, oerr
			}
			if _, werr := sk.WaitLeader(ctx); werr != nil {
				_ = sk.Close()
				return nil, werr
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

	const partID = "p-dir-reclaim"
	partRoot := filepath.Join(baseDir, partID)
	countMountDirs := func() []string {
		entries, err := os.ReadDir(partRoot)
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err != nil {
			t.Fatalf("ReadDir(%s): %v", partRoot, err)
		}
		names := make([]string, 0, len(entries))
		for _, e := range entries {
			names = append(names, e.Name())
		}
		return names
	}

	desc := &controlplane.PartitionDescriptor{
		PartitionID:       partID,
		Tier:              controlplane.TierHot,
		Epoch:             1,
		PrimaryNodeID:     "node-a",
		ReplicaNodeIDs:    []string{"node-b", "node-c"},
		SafekeeperNodeIDs: []string{"node-a", "node-b", "node-c"},
	}
	primary, err := exec.MountPartition(ctx, desc)
	if err != nil {
		t.Fatalf("MountPartition: %v", err)
	}
	if _, err := primary.Propose(ctx, "k-1", []byte("k/1=v1"), nil); err != nil {
		t.Fatalf("Propose: %v", err)
	}
	if dirs := countMountDirs(); len(dirs) != 3 {
		t.Fatalf("expected 3 active mount dirs after MountPartition, got %v", dirs)
	}

	// 1. RemoveReplica("node-c") reclaims node-c's directory -> 2 dirs remain.
	if err := exec.RemoveReplica(ctx, desc, "node-c"); err != nil {
		t.Fatalf("RemoveReplica: %v", err)
	}
	if dirs := countMountDirs(); len(dirs) != 2 {
		t.Fatalf("expected 2 mount dirs after RemoveReplica(node-c), got %v", dirs)
	}

	// 2. Warm-standby PromoteReplicaWithReport onto "node-b" reclaims old primary
	// "node-a"'s directory -> 1 dir remains (promoted node-b).
	if _, err := exec.PromoteReplicaWithReport(ctx, desc, "node-b", 2); err != nil {
		t.Fatalf("warm PromoteReplicaWithReport(node-b): %v", err)
	}
	if dirs := countMountDirs(); len(dirs) != 1 {
		t.Fatalf("expected 1 mount dir after warm standby promotion, got %v", dirs)
	}

	// Propose a write on epoch 2, then cold-mount failover onto non-replica "node-c".
	p2, ok := exec.PrimaryHost(partID)
	if !ok {
		t.Fatalf("missing promoted primary node-b")
	}
	if _, err := p2.Propose(ctx, "k-2", []byte("k/2=v2"), nil); err != nil {
		t.Fatalf("Propose epoch 2: %v", err)
	}

	// 3. Cold-mount failover onto "node-c" reclaims old primary "node-b"'s
	// directory (and any recovery directory) -> 1 dir remains (new primary node-c).
	desc2 := desc.Clone()
	desc2.Epoch = 2
	desc2.PrimaryNodeID = "node-b"
	desc2.ReplicaNodeIDs = nil
	if _, err := exec.PromoteReplicaWithReport(ctx, desc2, "node-c", 3); err != nil {
		t.Fatalf("cold-mount PromoteReplicaWithReport(node-c): %v", err)
	}
	if dirs := countMountDirs(); len(dirs) != 1 {
		t.Fatalf("expected 1 mount dir after cold-mount failover, got %v", dirs)
	}

	// 4. Close() reclaims the final active primary directory -> 0 dirs remain!
	if err := exec.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if dirs := countMountDirs(); len(dirs) != 0 {
		t.Fatalf("expected 0 orphaned mount dirs after Close(), got %v", dirs)
	}
}

// =============================================================================
// Pre-Merge Final 4 Automated Review Items — Targeted Regression Tests
// =============================================================================

// Item #1: Priority-1 disk-pressure eviction for overloaded Safekeepers and
// overloaded Warm Standby Replicas (preserving 3-AZ coverage & bypassing cooldown).
func TestPlanner_Priority1DiskPressureEvictsOverloadedSafekeeperAndWarmStandby(t *testing.T) {
	t0 := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)
	p := controlplane.NewPlanner(controlplane.DefaultPlannerConfig())

	t.Run("OverloadedSafekeeper", func(t *testing.T) {
		st := &controlplane.ClusterState{
			Version: 1,
			Nodes: map[string]*controlplane.NodeInfo{
				"node-a": {NodeID: "node-a", AZ: "az-a", Role: controlplane.NodeRoleCombined, Health: controlplane.NodeHealthy, CapacityPartitions: 64, DiskUsedBytes: 100, DiskCapacityBytes: 1000},
				"node-b": {NodeID: "node-b", AZ: "az-b", Role: controlplane.NodeRoleCombined, Health: controlplane.NodeHealthy, CapacityPartitions: 64, DiskUsedBytes: 100, DiskCapacityBytes: 1000},
				"node-c": {NodeID: "node-c", AZ: "az-c", Role: controlplane.NodeRoleCombined, Health: controlplane.NodeHealthy, CapacityPartitions: 64, DiskUsedBytes: 100, DiskCapacityBytes: 1000},
				"sk-a1":  {NodeID: "sk-a1", AZ: "az-a", Role: controlplane.NodeRoleSafekeeper, Health: controlplane.NodeHealthy, DiskUsedBytes: 900, DiskCapacityBytes: 1000}, // 0.90 >= 0.85!
				"sk-a2":  {NodeID: "sk-a2", AZ: "az-a", Role: controlplane.NodeRoleSafekeeper, Health: controlplane.NodeHealthy, DiskUsedBytes: 100, DiskCapacityBytes: 1000},
				"sk-b2":  {NodeID: "sk-b2", AZ: "az-b", Role: controlplane.NodeRoleSafekeeper, Health: controlplane.NodeHealthy, DiskUsedBytes: 100, DiskCapacityBytes: 1000},
			},
			Partitions: map[string]*controlplane.PartitionDescriptor{
				"p-sk-disk": {
					PartitionID:       "p-sk-disk",
					Tier:              controlplane.TierHot,
					Epoch:             1,
					PrimaryNodeID:     "node-a",
					ReplicaNodeIDs:    []string{"node-b", "node-c"},
					SafekeeperNodeIDs: []string{"sk-a1", "node-b", "node-c"},
					State:             controlplane.PartitionActive,
					LastMovedAt:       t0.Add(-10 * time.Second), // within MoveCooldown (5m)
					LastWriteAt:       t0,
					Version:           1,
				},
			},
		}

		actions := p.PlanReconcile(st, t0)
		if len(actions) != 1 {
			t.Fatalf("expected 1 Priority-1 safekeeper disk eviction action, got %+v", actions)
		}
		act := actions[0]
		if act.Type != controlplane.ActionReplaceSafekeeper || act.Priority != 1 || act.OldNodeID != "sk-a1" {
			t.Fatalf("unexpected action for overloaded safekeeper: %+v", act)
		}
		if st.Nodes[act.NewNodeID].AZ != "az-a" {
			t.Fatalf("expected az-a replacement preserving 3-AZ spread, got %s (%s)", act.NewNodeID, st.Nodes[act.NewNodeID].AZ)
		}
	})

	t.Run("OverloadedWarmStandby", func(t *testing.T) {
		st := &controlplane.ClusterState{
			Version: 1,
			Nodes: map[string]*controlplane.NodeInfo{
				"node-a":  {NodeID: "node-a", AZ: "az-a", Role: controlplane.NodeRoleCombined, Health: controlplane.NodeHealthy, CapacityPartitions: 64, DiskUsedBytes: 100, DiskCapacityBytes: 1000},
				"node-b":  {NodeID: "node-b", AZ: "az-b", Role: controlplane.NodeRoleCompute, Health: controlplane.NodeHealthy, CapacityPartitions: 64, DiskUsedBytes: 910, DiskCapacityBytes: 1000}, // 0.91 >= 0.85!
				"node-c":  {NodeID: "node-c", AZ: "az-c", Role: controlplane.NodeRoleCombined, Health: controlplane.NodeHealthy, CapacityPartitions: 64, DiskUsedBytes: 100, DiskCapacityBytes: 1000},
				"sk-b":    {NodeID: "sk-b", AZ: "az-b", Role: controlplane.NodeRoleSafekeeper, Health: controlplane.NodeHealthy, DiskUsedBytes: 100, DiskCapacityBytes: 1000},
				"comp-b2": {NodeID: "comp-b2", AZ: "az-b", Role: controlplane.NodeRoleCompute, Health: controlplane.NodeHealthy, CapacityPartitions: 64, DiskUsedBytes: 100, DiskCapacityBytes: 1000},
				"comp-c2": {NodeID: "comp-c2", AZ: "az-c", Role: controlplane.NodeRoleCompute, Health: controlplane.NodeHealthy, CapacityPartitions: 64, DiskUsedBytes: 100, DiskCapacityBytes: 1000},
			},
			Partitions: map[string]*controlplane.PartitionDescriptor{
				"p-rep-disk": {
					PartitionID:       "p-rep-disk",
					Tier:              controlplane.TierHot,
					Epoch:             1,
					PrimaryNodeID:     "node-a",
					ReplicaNodeIDs:    []string{"node-b", "node-c"},
					SafekeeperNodeIDs: []string{"node-a", "sk-b", "node-c"},
					State:             controlplane.PartitionActive,
					LastMovedAt:       t0.Add(-10 * time.Second), // within MoveCooldown (5m)
					LastWriteAt:       t0,
					Version:           1,
				},
			},
		}

		actions := p.PlanReconcile(st, t0)
		if len(actions) != 1 {
			t.Fatalf("expected 1 Priority-1 warm-standby disk eviction action, got %+v", actions)
		}
		act := actions[0]
		if act.Type != controlplane.ActionReplaceReplica || act.Priority != 1 || act.OldNodeID != "node-b" || act.NewNodeID != "comp-b2" {
			t.Fatalf("expected ActionReplaceReplica(Old=node-b, New=comp-b2, Priority=1), got %+v", act)
		}
	})
}

// Item #2: validatePlannedActionLocked for ActionReplaceReplica rejects stale
// actions when oldReplica revived (no AZ violation) OR when an uncovered
// healthy compute AZ appears making a same-AZ replacement suboptimal.
type recordingReplicaExecutor struct {
	controlplane.NoopExecutor
	mu       sync.Mutex
	added    []string
	removed  []string
	promoted []string
}

func (e *recordingReplicaExecutor) AddReplica(_ context.Context, _ *controlplane.PartitionDescriptor, nodeID string) error {
	e.mu.Lock()
	e.added = append(e.added, nodeID)
	e.mu.Unlock()
	return nil
}

func (e *recordingReplicaExecutor) RemoveReplica(_ context.Context, _ *controlplane.PartitionDescriptor, nodeID string) error {
	e.mu.Lock()
	e.removed = append(e.removed, nodeID)
	e.mu.Unlock()
	return nil
}

func (e *recordingReplicaExecutor) PromoteReplica(_ context.Context, _ *controlplane.PartitionDescriptor, newPrimaryNodeID string, _ uint64) error {
	e.mu.Lock()
	e.promoted = append(e.promoted, newPrimaryNodeID)
	e.mu.Unlock()
	return nil
}

func TestController_ReplaceReplicaRevalidationRejectsStaleRevivedOrSuboptimalAZ(t *testing.T) {
	t.Run("RevivedOldReplicaRejected", func(t *testing.T) {
		ctx := context.Background()
		t0 := time.Date(2026, 12, 17, 10, 30, 0, 0, time.UTC)
		clk := newTestClock(t0)
		baseStore := controlplane.NewMemoryStore()
		exec := &recordingReplicaExecutor{}

		ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
			Store:          baseStore,
			Executor:       exec,
			SuspectTimeout: 10 * time.Second,
			DeadTimeout:    30 * time.Second,
			Clock:          clk.Now,
		})
		if err != nil {
			t.Fatalf("NewController: %v", err)
		}
		register3AZNodes(t, ctx, ctrl)
		if _, err := ctrl.RegisterNode(ctx, controlplane.NodeInfo{
			NodeID: "comp-c2", AZ: "az-c", Addr: "10.0.3.2:7000",
			Role: controlplane.NodeRoleCompute, CapacityPartitions: 64, DiskCapacityBytes: 1000,
		}); err != nil {
			t.Fatalf("RegisterNode comp-c2: %v", err)
		}
		if _, err := ctrl.RegisterNode(ctx, controlplane.NodeInfo{
			NodeID: "sk-c", AZ: "az-c", SafekeeperAddr: "10.0.3.9:7100",
			Role: controlplane.NodeRoleSafekeeper, DiskCapacityBytes: 1000,
		}); err != nil {
			t.Fatalf("RegisterNode sk-c: %v", err)
		}

		st, tok, err := baseStore.Load(ctx)
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		st.Nodes["node-c"].Health = controlplane.NodeDead
		st.Nodes["node-c"].LastHeartbeat = t0.Add(-60 * time.Second)
		st.Partitions["p-rep-revive"] = &controlplane.PartitionDescriptor{
			PartitionID:       "p-rep-revive",
			Tier:              controlplane.TierHot,
			Epoch:             1,
			PrimaryNodeID:     "node-a",
			ReplicaNodeIDs:    []string{"node-b", "node-c"},
			SafekeeperNodeIDs: []string{"node-a", "node-b", "sk-c"},
			State:             controlplane.PartitionActive,
			LastMovedAt:       t0,
			LastWriteAt:       t0,
			Version:           1,
		}
		st.Version++
		if _, err := baseStore.CompareAndSwap(ctx, tok, st); err != nil {
			t.Fatalf("seed state: %v", err)
		}

		hookStore := &mutateOnNthLoadStore{
			MetadataStore: baseStore,
			target:        4,
			mutate: func(ctx context.Context, base controlplane.MetadataStore) error {
				cur, tkn, lerr := base.Load(ctx)
				if lerr != nil {
					return lerr
				}
				cur.Nodes["node-c"].Health = controlplane.NodeHealthy
				cur.Nodes["node-c"].LastHeartbeat = clk.Now()
				cur.Version++
				_, cerr := base.CompareAndSwap(ctx, tkn, cur)
				return cerr
			},
		}
		hookCtrl, err := controlplane.NewController(controlplane.ControllerConfig{
			Store:          hookStore,
			Executor:       exec,
			SuspectTimeout: 10 * time.Second,
			DeadTimeout:    30 * time.Second,
			Clock:          clk.Now,
		})
		if err != nil {
			t.Fatalf("NewController hookCtrl: %v", err)
		}

		if _, err := hookCtrl.ReconcileOnce(ctx); err != nil {
			t.Fatalf("ReconcileOnce: %v", err)
		}
		if !hookStore.mutated {
			t.Fatalf("expected hook to fire right before CAS prepare (Load #4), saw %d loads", hookStore.loads)
		}
		if len(exec.added) != 0 || len(exec.removed) != 0 {
			t.Fatalf("expected stale ActionReplaceReplica skipped after node-c revived, got added=%v removed=%v", exec.added, exec.removed)
		}
	})

	t.Run("UncoveredHealthyAZAppearsRejectsSuboptimalSameAZPlan", func(t *testing.T) {
		ctx := context.Background()
		t0 := time.Date(2026, 12, 17, 10, 45, 0, 0, time.UTC)
		clk := newTestClock(t0)
		baseStore := controlplane.NewMemoryStore()
		exec := &recordingReplicaExecutor{}

		ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
			Store:          baseStore,
			Executor:       exec,
			SuspectTimeout: 10 * time.Second,
			DeadTimeout:    30 * time.Second,
			Clock:          clk.Now,
		})
		if err != nil {
			t.Fatalf("NewController: %v", err)
		}
		register3AZNodes(t, ctx, ctrl)
		if _, err := ctrl.RegisterNode(ctx, controlplane.NodeInfo{
			NodeID: "comp-b2", AZ: "az-b", Addr: "10.0.2.2:7000",
			Role: controlplane.NodeRoleCompute, CapacityPartitions: 64, DiskCapacityBytes: 1000,
		}); err != nil {
			t.Fatalf("RegisterNode comp-b2: %v", err)
		}
		if _, err := ctrl.RegisterNode(ctx, controlplane.NodeInfo{
			NodeID: "sk-c", AZ: "az-c", SafekeeperAddr: "10.0.3.9:7100",
			Role: controlplane.NodeRoleSafekeeper, DiskCapacityBytes: 1000,
		}); err != nil {
			t.Fatalf("RegisterNode sk-c: %v", err)
		}

		st, tok, err := baseStore.Load(ctx)
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		st.Nodes["node-c"].Health = controlplane.NodeDead
		st.Nodes["node-c"].LastHeartbeat = t0.Add(-60 * time.Second)
		st.Partitions["p-rep-az"] = &controlplane.PartitionDescriptor{
			PartitionID:       "p-rep-az",
			Tier:              controlplane.TierHot,
			Epoch:             1,
			PrimaryNodeID:     "node-a",
			ReplicaNodeIDs:    []string{"node-b", "node-c"},
			SafekeeperNodeIDs: []string{"node-a", "node-b", "sk-c"},
			State:             controlplane.PartitionActive,
			LastMovedAt:       t0,
			LastWriteAt:       t0,
			Version:           1,
		}
		st.Version++
		if _, err := baseStore.CompareAndSwap(ctx, tok, st); err != nil {
			t.Fatalf("seed state: %v", err)
		}

		// Right before CAS prepare (Load #4), healthy az-c compute node comp-c2 joins!
		hookStore := &mutateOnNthLoadStore{
			MetadataStore: baseStore,
			target:        4,
			mutate: func(ctx context.Context, base controlplane.MetadataStore) error {
				cur, tkn, lerr := base.Load(ctx)
				if lerr != nil {
					return lerr
				}
				cur.Nodes["comp-c2"] = &controlplane.NodeInfo{
					NodeID:             "comp-c2",
					AZ:                 "az-c",
					Addr:               "10.0.3.99:7000",
					Role:               controlplane.NodeRoleCompute,
					CapacityPartitions: 64,
					DiskCapacityBytes:  1000,
					Health:             controlplane.NodeHealthy,
					LastHeartbeat:      clk.Now(),
				}
				cur.Version++
				_, cerr := base.CompareAndSwap(ctx, tkn, cur)
				return cerr
			},
		}
		hookCtrl, err := controlplane.NewController(controlplane.ControllerConfig{
			Store:          hookStore,
			Executor:       exec,
			SuspectTimeout: 10 * time.Second,
			DeadTimeout:    30 * time.Second,
			Clock:          clk.Now,
		})
		if err != nil {
			t.Fatalf("NewController hookCtrl: %v", err)
		}

		// Pass 1: stale same-AZ plan (node-c -> comp-b2) MUST be skipped!
		if _, err := hookCtrl.ReconcileOnce(ctx); err != nil {
			t.Fatalf("ReconcileOnce pass 1: %v", err)
		}
		if !hookStore.mutated {
			t.Fatalf("expected hook to fire right before CAS prepare (Load #4), saw %d loads", hookStore.loads)
		}
		if len(exec.added) != 0 || len(exec.removed) != 0 {
			t.Fatalf("expected suboptimal same-AZ ReplaceReplica skipped once comp-c2 joined, got added=%v removed=%v", exec.added, exec.removed)
		}

		// Pass 2: fresh plan picks comp-c2 achieving full 3-AZ compute spread!
		if _, err := hookCtrl.ReconcileOnce(ctx); err != nil {
			t.Fatalf("ReconcileOnce pass 2: %v", err)
		}
		if len(exec.added) != 1 || exec.added[0] != "comp-c2" {
			t.Fatalf("expected fresh replacement adding comp-c2, got added=%v removed=%v", exec.added, exec.removed)
		}
	})
}

// Item #3: validatePlannedActionLocked for Priority-3 ActionRebalancePrimary
// revalidates MinImbalanceDelta on live primary loads AND preservesAZSafetyOnMove.
func TestController_RebalancePrimaryRevalidationRejectsStaleImbalanceOrAZDegradation(t *testing.T) {
	t.Run("StaleImbalanceDeltaRejected", func(t *testing.T) {
		ctx := context.Background()
		t0 := time.Date(2026, 12, 17, 11, 0, 0, 0, time.UTC)
		clk := newTestClock(t0)
		baseStore := controlplane.NewMemoryStore()
		exec := &recordingReplicaExecutor{}

		cfg := controlplane.DefaultPlannerConfig()
		cfg.MinImbalanceDelta = 2
		cfg.MoveCooldown = 5 * time.Minute

		ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
			Store:         baseStore,
			Executor:      exec,
			PlannerConfig: cfg,
			Clock:         clk.Now,
		})
		if err != nil {
			t.Fatalf("NewController: %v", err)
		}
		register3AZNodes(t, ctx, ctrl)

		// Seed 3 Cold partitions on node-a (0 on node-b, 0 on node-c) past cooldown.
		st, tok, err := baseStore.Load(ctx)
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		for _, pid := range []string{"p-1", "p-2", "p-3"} {
			st.Partitions[pid] = &controlplane.PartitionDescriptor{
				PartitionID:   pid,
				Tier:          controlplane.TierCold,
				Epoch:         1,
				PrimaryNodeID: "node-a",
				State:         controlplane.PartitionActive,
				LastMovedAt:   t0.Add(-10 * time.Minute),
				LastWriteAt:   t0,
				Version:       1,
			}
		}
		st.Version++
		if _, err := baseStore.CompareAndSwap(ctx, tok, st); err != nil {
			t.Fatalf("seed state: %v", err)
		}

		// Right before CAS prepare (Load #4) of p-1's rebalance (node-a -> node-b),
		// concurrently balance p-2 -> node-b and p-3 -> node-c so node-a now has
		// only 1 primary (delta 0 < MinImbalanceDelta 2)!
		hookStore := &mutateOnNthLoadStore{
			MetadataStore: baseStore,
			target:        4,
			mutate: func(ctx context.Context, base controlplane.MetadataStore) error {
				cur, tkn, lerr := base.Load(ctx)
				if lerr != nil {
					return lerr
				}
				cur.Partitions["p-2"].PrimaryNodeID = "node-b"
				cur.Partitions["p-2"].Version++
				cur.Partitions["p-3"].PrimaryNodeID = "node-c"
				cur.Partitions["p-3"].Version++
				cur.Version++
				_, cerr := base.CompareAndSwap(ctx, tkn, cur)
				return cerr
			},
		}
		hookCtrl, err := controlplane.NewController(controlplane.ControllerConfig{
			Store:         hookStore,
			Executor:      exec,
			PlannerConfig: cfg,
			Clock:         clk.Now,
		})
		if err != nil {
			t.Fatalf("NewController hookCtrl: %v", err)
		}

		if _, err := hookCtrl.ReconcileOnce(ctx); err != nil {
			t.Fatalf("ReconcileOnce: %v", err)
		}
		if !hookStore.mutated {
			t.Fatalf("expected hook to fire right before CAS prepare (Load #4), saw %d loads", hookStore.loads)
		}
		if len(exec.promoted) != 0 {
			t.Fatalf("expected stale Priority-3 rebalance skipped once imbalance dropped below delta, got promotions=%v", exec.promoted)
		}
	})

	t.Run("StaleAZSafetyDegradationRejected", func(t *testing.T) {
		ctx := context.Background()
		t0 := time.Date(2026, 12, 17, 11, 15, 0, 0, time.UTC)
		clk := newTestClock(t0)
		baseStore := controlplane.NewMemoryStore()
		exec := &recordingReplicaExecutor{}

		cfg := controlplane.DefaultPlannerConfig()
		cfg.MinImbalanceDelta = 2
		cfg.MoveCooldown = 5 * time.Minute
		cfg.MaxMovesPerCycle = 1

		ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
			Store:         baseStore,
			Executor:      exec,
			PlannerConfig: cfg,
			Clock:         clk.Now,
		})
		if err != nil {
			t.Fatalf("NewController: %v", err)
		}
		register3AZNodes(t, ctx, ctrl)
		if _, err := ctrl.RegisterNode(ctx, controlplane.NodeInfo{
			NodeID: "node-a2", AZ: "az-a", Addr: "10.0.1.2:7000",
			Role: controlplane.NodeRoleCompute, CapacityPartitions: 64, DiskCapacityBytes: 1000,
		}); err != nil {
			t.Fatalf("RegisterNode node-a2: %v", err)
		}

		// node-a has 3 primaries (p-hot with 3-AZ replicas [node-b, node-c], plus
		// 2 recent partitions still within cooldown); node-b and node-c each have
		// 2 primaries; node-a2 (az-a) has 0 primaries -> PlanReconcile plans moving
		// p-hot from node-a (az-a) to node-a2 (az-a), which preserves 3-AZ coverage.
		st, tok, err := baseStore.Load(ctx)
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		st.Partitions["p-hot"] = &controlplane.PartitionDescriptor{
			PartitionID:       "p-hot",
			Tier:              controlplane.TierHot,
			Epoch:             1,
			PrimaryNodeID:     "node-a",
			ReplicaNodeIDs:    []string{"node-b", "node-c"},
			SafekeeperNodeIDs: []string{"node-a", "node-b", "node-c"},
			State:             controlplane.PartitionActive,
			LastMovedAt:       t0.Add(-10 * time.Minute),
			LastWriteAt:       t0,
			Version:           1,
		}
		for _, tc := range []struct{ id, prim string }{
			{"p-a2", "node-a"},
			{"p-a3", "node-a"},
			{"p-b1", "node-b"},
			{"p-b2", "node-b"},
			{"p-c1", "node-c"},
			{"p-c2", "node-c"},
		} {
			st.Partitions[tc.id] = &controlplane.PartitionDescriptor{
				PartitionID:   tc.id,
				Tier:          controlplane.TierCold,
				Epoch:         1,
				PrimaryNodeID: tc.prim,
				State:         controlplane.PartitionActive,
				LastMovedAt:   t0, // within cooldown so only p-hot is movable
				LastWriteAt:   t0,
				Version:       1,
			}
		}
		st.Version++
		if _, err := baseStore.CompareAndSwap(ctx, tok, st); err != nil {
			t.Fatalf("seed state: %v", err)
		}

		// Right before CAS prepare (Load #4), node-a2's AZ changes to az-b so
		// moving p-hot onto node-a2 would degrade 3-AZ {az-a, az-b, az-c} -> 2-AZ {az-b, az-c}!
		hookStore := &mutateOnNthLoadStore{
			MetadataStore: baseStore,
			target:        4,
			mutate: func(ctx context.Context, base controlplane.MetadataStore) error {
				cur, tkn, lerr := base.Load(ctx)
				if lerr != nil {
					return lerr
				}
				cur.Nodes["node-a2"].AZ = "az-b"
				cur.Version++
				_, cerr := base.CompareAndSwap(ctx, tkn, cur)
				return cerr
			},
		}
		hookCtrl, err := controlplane.NewController(controlplane.ControllerConfig{
			Store:         hookStore,
			Executor:      exec,
			PlannerConfig: cfg,
			Clock:         clk.Now,
		})
		if err != nil {
			t.Fatalf("NewController hookCtrl: %v", err)
		}

		if _, err := hookCtrl.ReconcileOnce(ctx); err != nil {
			t.Fatalf("ReconcileOnce: %v", err)
		}
		if !hookStore.mutated {
			t.Fatalf("expected hook to fire right before CAS prepare (Load #4), saw %d loads", hookStore.loads)
		}
		if len(exec.promoted) != 0 {
			t.Fatalf("expected stale rebalance degrading 3-AZ -> 2-AZ skipped, got promotions=%v", exec.promoted)
		}
	})
}

// Item #4: AddReplica verifies cur == rt under e.mu after opening repHost; if
// the partition was unmounted or remounted concurrently, AddReplica cleans up
// repHost + repDir and returns ErrNotFound / ErrConflict instead of nil.
type hookOnReplicaReadRangeLoglet struct {
	virtuallog.Loglet
	mu        sync.Mutex
	armed     bool
	fired     bool
	onRead    func()
	closeOnce sync.Once
}

func (l *hookOnReplicaReadRangeLoglet) PartitionID() string {
	if p, ok := l.Loglet.(virtuallog.PartitionIDProvider); ok {
		return p.PartitionID()
	}
	return ""
}

func (l *hookOnReplicaReadRangeLoglet) LinearizableWatermark(ctx context.Context) (replication.Watermark, error) {
	if lwr, ok := l.Loglet.(virtuallog.LinearizableWatermarkReader); ok {
		return lwr.LinearizableWatermark(ctx)
	}
	return l.Loglet.Watermark(ctx)
}

func (l *hookOnReplicaReadRangeLoglet) ReadRange(ctx context.Context, fromIdx uint64, limit int) ([]virtuallog.Record, error) {
	recs, err := l.Loglet.ReadRange(ctx, fromIdx, limit)
	if err != nil {
		return recs, err
	}
	l.mu.Lock()
	var fn func()
	if l.armed && l.onRead != nil {
		l.armed = false
		l.fired = true
		fn = l.onRead
	}
	l.mu.Unlock()
	if fn != nil {
		fn()
	}
	return recs, nil
}

func (l *hookOnReplicaReadRangeLoglet) Close() error {
	var cerr error
	l.closeOnce.Do(func() {
		cerr = l.Loglet.Close()
	})
	return cerr
}

func TestLocalExecutor_AddReplicaFailsWhenPartitionUnmountedOrRemountedDuringOpen(t *testing.T) {
	runCase := func(t *testing.T, remount bool, wantErr error) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		baseDir := t.TempDir()
		backend := objstore.NewMemoryBackend()
		var (
			mu      sync.Mutex
			wrapped *hookOnReplicaReadRangeLoglet
			seq     atomic.Int64
		)
		exec, err := controlplane.NewLocalVirtualLogExecutor(controlplane.LocalVirtualLogExecutorConfig{
			BaseDir:     baseDir,
			Backend:     backend,
			Prefix:      "addrep-race",
			ApplyFunc:   kvApplyFunc,
			ApplierOpts: replication.Options{Sync: true},
			ReplicaPoll: 50 * time.Millisecond,
			OpenHotLoglet: func(ctx context.Context, partID string, epoch uint64, _ []string) (virtuallog.Loglet, error) {
				sk, oerr := safekeeper.NewClusterLoglet(safekeeper.Config{
					PartitionID:   partID,
					Epoch:         epoch,
					NodeIDs:       []uint64{1, 2, 3},
					WorkerCount:   2,
					TickInterval:  10 * time.Millisecond,
					ElectionTick:  8,
					HeartbeatTick: 1,
					Transport:     safekeeper.NewMemoryTransport(9300 + seq.Add(1)),
				})
				if oerr != nil {
					return nil, oerr
				}
				if _, werr := sk.WaitLeader(ctx); werr != nil {
					_ = sk.Close()
					return nil, werr
				}
				hl := &hookOnReplicaReadRangeLoglet{Loglet: sk}
				mu.Lock()
				if wrapped == nil {
					wrapped = hl
				}
				mu.Unlock()
				return hl, nil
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

		desc := &controlplane.PartitionDescriptor{
			PartitionID:       "p-addrep-race",
			Tier:              controlplane.TierHot,
			Epoch:             1,
			PrimaryNodeID:     "node-a",
			SafekeeperNodeIDs: []string{"node-a", "node-b", "node-c"},
		}
		if _, err := exec.MountPartition(ctx, desc); err != nil {
			t.Fatalf("MountPartition: %v", err)
		}

		// Arm the hook so that while AddReplica is inside OpenReplicaHost, either
		// the executor is closed (unmounting the partition) or DemoteToCold swaps
		// cur.activeLoglet concurrently!
		wrapped.mu.Lock()
		wrapped.armed = true
		wrapped.onRead = func() {
			if remount {
				_ = exec.DemoteToCold(ctx, desc, 2)
			} else {
				_ = exec.Close()
			}
		}
		wrapped.mu.Unlock()

		addErr := exec.AddReplica(ctx, desc, "node-b")
		wrapped.mu.Lock()
		fired := wrapped.fired
		wrapped.mu.Unlock()
		if !fired {
			t.Fatalf("expected ReadRange hook to fire inside OpenReplicaHost")
		}
		if !errors.Is(addErr, wantErr) {
			t.Fatalf("expected %v when partition modified during AddReplica, got %v", wantErr, addErr)
		}

		// Verify the aborted replica's temp mount dir was cleaned up.
		entries, rerr := os.ReadDir(filepath.Join(baseDir, desc.PartitionID))
		if rerr != nil && !errors.Is(rerr, os.ErrNotExist) {
			t.Fatalf("ReadDir: %v", rerr)
		}
		wantDirs := 0
		if remount {
			wantDirs = 1 // only the live primary's dir remains
		}
		if len(entries) != wantDirs {
			t.Fatalf("expected %d dirs after aborted AddReplica cleanup, got %d", wantDirs, len(entries))
		}
	}

	t.Run("UnmountedDuringOpenReturnsErrNotFound", func(t *testing.T) {
		runCase(t, false, controlplane.ErrNotFound)
	})
	t.Run("ActiveLogletChangedDuringOpenReturnsErrConflict", func(t *testing.T) {
		runCase(t, true, controlplane.ErrConflict)
	})
}

// =============================================================================
// Final 3 Edge-Case Fixes — Targeted Regression Tests
// =============================================================================

// Edge-Case Fix #1: Disk-pressure eviction runs BEFORE AZ-duplicate repair AND
// findComputeAZRepair / findSafekeeperAZRepair use healthy non-overloaded AZs
// matching validatePlannedActionLocked so overloaded nodes never cause loops.
func TestPlanner_DiskPressureTakesPrecedenceOverAZDuplicateRepairWithoutLoop(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)
	clk := newTestClock(t0)
	store := controlplane.NewMemoryStore()

	ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store:    store,
		Executor: controlplane.NoopExecutor{},
		Clock:    clk.Now,
	})
	if err != nil {
		t.Fatalf("NewController: %v", err)
	}
	register3AZNodes(t, ctx, ctrl)
	if _, err := ctrl.RegisterNode(ctx, controlplane.NodeInfo{
		NodeID: "node-a2", AZ: "az-a", Addr: "10.0.1.2:7000",
		Role: controlplane.NodeRoleCompute, CapacityPartitions: 64, DiskCapacityBytes: 1000,
	}); err != nil {
		t.Fatalf("RegisterNode node-a2: %v", err)
	}

	// Primary node-a (az-a) is OVERLOADED (92% disk >= 85%) AND shares az-a with
	// healthy warm standby node-a2 (az-a); second standby is node-b (az-b);
	// healthy node-c (az-c) is available.
	st, tok, err := store.Load(ctx)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	st.Nodes["node-a"].DiskUsedBytes = 920
	st.Nodes["node-a"].DiskCapacityBytes = 1000
	st.Partitions["p-disk-az"] = &controlplane.PartitionDescriptor{
		PartitionID:       "p-disk-az",
		Tier:              controlplane.TierHot,
		Epoch:             1,
		PrimaryNodeID:     "node-a",
		ReplicaNodeIDs:    []string{"node-a2", "node-b"},
		SafekeeperNodeIDs: []string{"node-a", "node-b", "node-c"},
		State:             controlplane.PartitionActive,
		LastMovedAt:       t0,
		LastWriteAt:       t0,
		Version:           1,
	}
	st.Version++
	if _, err := store.CompareAndSwap(ctx, tok, st); err != nil {
		t.Fatalf("seed state: %v", err)
	}

	// Priority 1 MUST emit primary disk-pressure eviction FIRST (not an AZ-repair
	// on healthy node-a2 which would drop healthy az-a and be rejected by
	// validatePlannedActionLocked!).
	actions, err := ctrl.ReconcileOnce(ctx)
	if err != nil {
		t.Fatalf("ReconcileOnce: %v", err)
	}
	if len(actions) != 1 || actions[0].Type != controlplane.ActionRebalancePrimary || actions[0].OldNodeID != "node-a" {
		t.Fatalf("expected Priority-1 primary disk eviction off node-a first, got %+v", actions)
	}
	got, err := ctrl.GetPartition(ctx, "p-disk-az")
	if err != nil {
		t.Fatalf("GetPartition: %v", err)
	}
	if got.PrimaryNodeID == "node-a" {
		t.Fatalf("expected primary evicted off overloaded node-a, still on %s", got.PrimaryNodeID)
	}

	// Also verify directly on Planner: if overloaded node-a (az-a) is a duplicate
	// AZ with healthy node-a2 (az-a) and cannot be evicted (e.g. primary is
	// node-a2 healthy, node-a is an overloaded Safekeeper with NO az-a SK spare,
	// and node-b/node-c are healthy), findComputeAZRepair / findSafekeeperAZRepair
	// MUST NOT loop trying to replace the only healthy member in az-a!
	p := controlplane.NewPlanner(controlplane.DefaultPlannerConfig())
	st2 := &controlplane.ClusterState{
		Version: 1,
		Nodes: map[string]*controlplane.NodeInfo{
			"sk-a-over": {NodeID: "sk-a-over", AZ: "az-a", Role: controlplane.NodeRoleSafekeeper, Health: controlplane.NodeHealthy, DiskUsedBytes: 950, DiskCapacityBytes: 1000},
			"sk-a-ok":   {NodeID: "sk-a-ok", AZ: "az-a", Role: controlplane.NodeRoleSafekeeper, Health: controlplane.NodeHealthy, DiskUsedBytes: 100, DiskCapacityBytes: 1000},
			"sk-b-ok":   {NodeID: "sk-b-ok", AZ: "az-b", Role: controlplane.NodeRoleSafekeeper, Health: controlplane.NodeHealthy, DiskUsedBytes: 100, DiskCapacityBytes: 1000},
			"sk-c-ok":   {NodeID: "sk-c-ok", AZ: "az-c", Role: controlplane.NodeRoleSafekeeper, Health: controlplane.NodeHealthy, DiskUsedBytes: 100, DiskCapacityBytes: 1000},
			"comp-a":    {NodeID: "comp-a", AZ: "az-a", Role: controlplane.NodeRoleCompute, Health: controlplane.NodeHealthy, CapacityPartitions: 64, DiskCapacityBytes: 1000},
			"comp-b":    {NodeID: "comp-b", AZ: "az-b", Role: controlplane.NodeRoleCompute, Health: controlplane.NodeHealthy, CapacityPartitions: 64, DiskCapacityBytes: 1000},
			"comp-c":    {NodeID: "comp-c", AZ: "az-c", Role: controlplane.NodeRoleCompute, Health: controlplane.NodeHealthy, CapacityPartitions: 64, DiskCapacityBytes: 1000},
		},
		Partitions: map[string]*controlplane.PartitionDescriptor{
			"p-sk-disk-az": {
				PartitionID:       "p-sk-disk-az",
				Tier:              controlplane.TierHot,
				Epoch:             1,
				PrimaryNodeID:     "comp-a",
				ReplicaNodeIDs:    []string{"comp-b", "comp-c"},
				SafekeeperNodeIDs: []string{"sk-a-over", "sk-a-ok", "sk-b-ok"},
				State:             controlplane.PartitionActive,
				LastMovedAt:       t0,
				LastWriteAt:       t0,
				Version:           1,
			},
		},
	}
	acts2 := p.PlanReconcile(st2, t0)
	if len(acts2) != 1 || acts2[0].Type != controlplane.ActionReplaceSafekeeper || acts2[0].OldNodeID != "sk-a-over" || acts2[0].NewNodeID != "sk-c-ok" {
		t.Fatalf("expected overloaded safekeeper sk-a-over replaced by sk-c-ok (never replacing healthy sk-a-ok), got %+v", acts2)
	}
}

// Edge-Case Fix #2: RegisterNode rejects role updates (ErrConflict) when a node
// has committed OR pending compute/safekeeper assignments incompatible with the
// new role.
func TestController_RegisterNodeRejectsRoleDowngradeWithCommittedOrPendingAssignments(t *testing.T) {
	ctx := context.Background()
	clk := newTestClock(time.Date(2026, 12, 17, 12, 30, 0, 0, time.UTC))
	store := controlplane.NewMemoryStore()

	ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store: store,
		Clock: clk.Now,
	})
	if err != nil {
		t.Fatalf("NewController: %v", err)
	}
	register3AZNodes(t, ctx, ctrl)

	// Create Hot partition so node-a/b/c all hold BOTH compute and safekeeper assignments.
	if _, err := ctrl.CreatePartition(ctx, "p-role-guard", controlplane.TierHot); err != nil {
		t.Fatalf("CreatePartition: %v", err)
	}

	// Committed compute assignment blocks changing node-a to Safekeeper-only.
	if _, err := ctrl.RegisterNode(ctx, controlplane.NodeInfo{
		NodeID: "node-a", AZ: "az-a", SafekeeperAddr: "10.0.1.1:7100",
		Role: controlplane.NodeRoleSafekeeper, DiskCapacityBytes: 1000,
	}); !errors.Is(err, controlplane.ErrConflict) {
		t.Fatalf("expected ErrConflict dropping compute role on node with committed compute partition, got %v", err)
	}

	// Committed safekeeper assignment blocks changing node-a to Compute-only.
	if _, err := ctrl.RegisterNode(ctx, controlplane.NodeInfo{
		NodeID: "node-a", AZ: "az-a", Addr: "10.0.1.1:7000",
		Role: controlplane.NodeRoleCompute, CapacityPartitions: 64, DiskCapacityBytes: 1000,
	}); !errors.Is(err, controlplane.ErrConflict) {
		t.Fatalf("expected ErrConflict dropping safekeeper role on node with committed safekeeper partition, got %v", err)
	}

	// Register idle node-d (Combined); verify pending compute AND pending safekeeper
	// assignments in PartitionMigrating also block incompatible role downgrades.
	if _, err := ctrl.RegisterNode(ctx, controlplane.NodeInfo{
		NodeID: "node-d", AZ: "az-a", Addr: "10.0.1.4:7000", SafekeeperAddr: "10.0.1.4:7100",
		Role: controlplane.NodeRoleCombined, CapacityPartitions: 64, DiskCapacityBytes: 1000,
	}); err != nil {
		t.Fatalf("RegisterNode node-d: %v", err)
	}

	st, tok, err := store.Load(ctx)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	st.Partitions["p-pending-comp"] = &controlplane.PartitionDescriptor{
		PartitionID:      "p-pending-comp",
		Tier:             controlplane.TierCold,
		Epoch:            1,
		PrimaryNodeID:    "node-b",
		State:            controlplane.PartitionMigrating,
		PendingAction:    controlplane.ActionRebalancePrimary,
		PendingNewNodeID: "node-d",
		Version:          2,
	}
	st.Partitions["p-pending-sk"] = &controlplane.PartitionDescriptor{
		PartitionID:         "p-pending-sk",
		Tier:                controlplane.TierCold,
		TargetTier:          controlplane.TierHot,
		Epoch:               1,
		PrimaryNodeID:       "node-c",
		State:               controlplane.PartitionMigrating,
		PendingAction:       controlplane.ActionMigrateTier,
		TargetSafekeeperIDs: []string{"node-a", "node-b", "node-d"},
		Version:             2,
	}
	st.Version++
	if _, err := store.CompareAndSwap(ctx, tok, st); err != nil {
		t.Fatalf("seed pending migrations: %v", err)
	}

	if _, err := ctrl.RegisterNode(ctx, controlplane.NodeInfo{
		NodeID: "node-d", AZ: "az-a", SafekeeperAddr: "10.0.1.4:7100",
		Role: controlplane.NodeRoleSafekeeper, DiskCapacityBytes: 1000,
	}); !errors.Is(err, controlplane.ErrConflict) {
		t.Fatalf("expected ErrConflict dropping compute role on node with pending compute migration, got %v", err)
	}
	if _, err := ctrl.RegisterNode(ctx, controlplane.NodeInfo{
		NodeID: "node-d", AZ: "az-a", Addr: "10.0.1.4:7000",
		Role: controlplane.NodeRoleCompute, CapacityPartitions: 64, DiskCapacityBytes: 1000,
	}); !errors.Is(err, controlplane.ErrConflict) {
		t.Fatalf("expected ErrConflict dropping safekeeper role on node with pending safekeeper migration, got %v", err)
	}

	// An idle node with zero committed or pending assignments CAN change role freely.
	if _, err := ctrl.RegisterNode(ctx, controlplane.NodeInfo{
		NodeID: "node-idle", AZ: "az-a", Addr: "10.0.1.5:7000", SafekeeperAddr: "10.0.1.5:7100",
		Role: controlplane.NodeRoleCombined, CapacityPartitions: 64, DiskCapacityBytes: 1000,
	}); err != nil {
		t.Fatalf("RegisterNode node-idle: %v", err)
	}
	updated, err := ctrl.RegisterNode(ctx, controlplane.NodeInfo{
		NodeID: "node-idle", AZ: "az-a", SafekeeperAddr: "10.0.1.5:7100",
		Role: controlplane.NodeRoleSafekeeper, DiskCapacityBytes: 1000,
	})
	if err != nil || updated.Role != controlplane.NodeRoleSafekeeper {
		t.Fatalf("expected idle node role change to succeed, got node=%+v err=%v", updated, err)
	}
}

// Edge-Case Fix #3: ReportedBaselineActivePartitions ensures consecutive
// CreatePartition calls before the next heartbeat strictly count against
// CapacityPartitions.
func TestController_ConsecutiveCreatePartitionsRespectReportedActiveBaselineCapacity(t *testing.T) {
	ctx := context.Background()
	clk := newTestClock(time.Date(2026, 12, 17, 13, 0, 0, 0, time.UTC))

	ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store: controlplane.NewMemoryStore(),
		Clock: clk.Now,
	})
	if err != nil {
		t.Fatalf("NewController: %v", err)
	}
	if _, err := ctrl.RegisterNode(ctx, controlplane.NodeInfo{
		NodeID: "node-solo", AZ: "az-a", Addr: "10.0.1.1:7000",
		Role: controlplane.NodeRoleCompute, CapacityPartitions: 10, DiskCapacityBytes: 1000,
	}); err != nil {
		t.Fatalf("RegisterNode: %v", err)
	}

	// Node reports 9 active partitions via Heartbeat (baseline committed = 0).
	reported9 := 9
	hb, err := ctrl.Heartbeat(ctx, controlplane.HeartbeatRequest{
		NodeID:           "node-solo",
		ActivePartitions: &reported9,
	})
	if err != nil {
		t.Fatalf("Heartbeat(9): %v", err)
	}
	if hb.ReportedActivePartitions != 9 || hb.ReportedBaselineActivePartitions != 0 {
		t.Fatalf("expected Reported=9 Baseline=0, got %+v", hb)
	}

	// 1st CreatePartition succeeds (effective load becomes 9 + (1 - 0) = 10 == Capacity).
	if _, err := ctrl.CreatePartition(ctx, "p-cap-1", controlplane.TierCold); err != nil {
		t.Fatalf("1st CreatePartition should succeed at 9/10: %v", err)
	}

	// 2nd consecutive CreatePartition WITHOUT an intervening heartbeat MUST fail
	// with ErrNoCapacity because reportedAdjusted = 9 + (1 - 0) = 10 >= 10!
	if _, err := ctrl.CreatePartition(ctx, "p-cap-2", controlplane.TierCold); !errors.Is(err, controlplane.ErrNoCapacity) {
		t.Fatalf("2nd consecutive CreatePartition without heartbeat MUST fail with ErrNoCapacity, got %v", err)
	}

	// Subsequent heartbeat reports 8 active partitions (baseline updates to 1
	// committed partition) -> 2 more CreatePartitions succeed (8->9->10), 4th fails!
	reported8 := 8
	hb2, err := ctrl.Heartbeat(ctx, controlplane.HeartbeatRequest{
		NodeID:           "node-solo",
		ActivePartitions: &reported8,
	})
	if err != nil {
		t.Fatalf("Heartbeat(8): %v", err)
	}
	if hb2.ReportedActivePartitions != 8 || hb2.ReportedBaselineActivePartitions != 1 {
		t.Fatalf("expected Reported=8 Baseline=1, got %+v", hb2)
	}
	if _, err := ctrl.CreatePartition(ctx, "p-cap-2", controlplane.TierCold); err != nil {
		t.Fatalf("CreatePartition p-cap-2 after heartbeat(8): %v", err)
	}
	if _, err := ctrl.CreatePartition(ctx, "p-cap-3", controlplane.TierCold); err != nil {
		t.Fatalf("CreatePartition p-cap-3 after heartbeat(8): %v", err)
	}
	if _, err := ctrl.CreatePartition(ctx, "p-cap-4", controlplane.TierCold); !errors.Is(err, controlplane.ErrNoCapacity) {
		t.Fatalf("4th CreatePartition should fail with ErrNoCapacity at 10/10, got %v", err)
	}
}

// =============================================================================
// Final 4 Pre-Merge Cleanup Fixes — Targeted Regression Tests
// =============================================================================

// Cleanup Fix #1: ReplaceSafekeeper verifies cur == rt && activeLoglet match
// under e.mu after the membership changer returns.
func TestLocalExecutor_ReplaceSafekeeperFailsWhenClosedOrLogletChangedDuringChange(t *testing.T) {
	runCase := func(t *testing.T, changeLoglet bool, wantErr error) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		backend := objstore.NewMemoryBackend()
		var exec *controlplane.LocalVirtualLogExecutor
		var err error
		exec, err = controlplane.NewLocalVirtualLogExecutor(controlplane.LocalVirtualLogExecutorConfig{
			BaseDir:     t.TempDir(),
			Backend:     backend,
			Prefix:      "sk-race",
			ApplyFunc:   kvApplyFunc,
			ApplierOpts: replication.Options{Sync: true},
			OpenHotLoglet: func(ctx context.Context, partID string, epoch uint64, _ []string) (virtuallog.Loglet, error) {
				sk, oerr := safekeeper.NewClusterLoglet(safekeeper.Config{
					PartitionID:   partID,
					Epoch:         epoch,
					NodeIDs:       []uint64{1, 2, 3},
					WorkerCount:   2,
					TickInterval:  10 * time.Millisecond,
					ElectionTick:  8,
					HeartbeatTick: 1,
					Transport:     safekeeper.NewMemoryTransport(9401 + int64(epoch)),
				})
				if oerr != nil {
					return nil, oerr
				}
				if _, werr := sk.WaitLeader(ctx); werr != nil {
					_ = sk.Close()
					return nil, werr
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
			SafekeeperChanger: controlplane.SafekeeperMembershipChangerFunc(
				func(cctx context.Context, part *controlplane.PartitionDescriptor, _ virtuallog.Loglet, _, _ string) error {
					if changeLoglet {
						return exec.DemoteToCold(cctx, part, part.Epoch+1)
					}
					return exec.Close()
				},
			),
		})
		if err != nil {
			t.Fatalf("NewLocalVirtualLogExecutor: %v", err)
		}
		t.Cleanup(func() { _ = exec.Close() })

		desc := &controlplane.PartitionDescriptor{
			PartitionID:       "p-sk-race",
			Tier:              controlplane.TierHot,
			Epoch:             1,
			PrimaryNodeID:     "node-a",
			SafekeeperNodeIDs: []string{"node-a", "node-b", "node-c"},
		}
		if _, err := exec.MountPartition(ctx, desc); err != nil {
			t.Fatalf("MountPartition: %v", err)
		}

		rerr := exec.ReplaceSafekeeper(ctx, desc, "node-c", "sk-d")
		if !errors.Is(rerr, wantErr) {
			t.Fatalf("expected %v when partition changed during ReplaceSafekeeper, got %v", wantErr, rerr)
		}
	}

	t.Run("ClosedDuringMembershipChangeReturnsErrNotFound", func(t *testing.T) {
		runCase(t, false, controlplane.ErrNotFound)
	})
	t.Run("LogletChangedDuringMembershipChangeReturnsErrConflict", func(t *testing.T) {
		runCase(t, true, controlplane.ErrConflict)
	})
}

// Cleanup Fix #2: MountPartition rejects calls after Close() and cleans up
// hosts + temp dirs returning virtuallog.ErrClosed if Close() runs concurrently.
func TestLocalExecutor_MountPartitionClosedBeforeAndDuringOpen(t *testing.T) {
	t.Run("ClosedBeforeMount", func(t *testing.T) {
		ctx := context.Background()
		exec, err := controlplane.NewLocalVirtualLogExecutor(controlplane.LocalVirtualLogExecutorConfig{
			BaseDir:     t.TempDir(),
			Backend:     objstore.NewMemoryBackend(),
			Prefix:      "closed-before",
			ApplyFunc:   kvApplyFunc,
			ApplierOpts: replication.Options{Sync: true},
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
		if err := exec.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		_, merr := exec.MountPartition(ctx, &controlplane.PartitionDescriptor{
			PartitionID:   "p-closed",
			Tier:          controlplane.TierCold,
			Epoch:         1,
			PrimaryNodeID: "node-a",
		})
		if !errors.Is(merr, virtuallog.ErrClosed) {
			t.Fatalf("expected virtuallog.ErrClosed after Close(), got %v", merr)
		}
	})

	t.Run("ClosedConcurrentlyDuringOpen", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		baseDir := t.TempDir()
		started := make(chan struct{})
		proceed := make(chan struct{})

		exec, err := controlplane.NewLocalVirtualLogExecutor(controlplane.LocalVirtualLogExecutorConfig{
			BaseDir:     baseDir,
			Backend:     objstore.NewMemoryBackend(),
			Prefix:      "closed-during",
			ApplyFunc:   kvApplyFunc,
			ApplierOpts: replication.Options{Sync: true},
			OpenColdLoglet: func(ctx context.Context, partID string, epoch uint64, ownerID string, b objstore.Backend, pfx string) (virtuallog.Loglet, error) {
				close(started)
				<-proceed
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

		done := make(chan error, 1)
		go func() {
			_, merr := exec.MountPartition(ctx, &controlplane.PartitionDescriptor{
				PartitionID:   "p-closed-race",
				Tier:          controlplane.TierCold,
				Epoch:         1,
				PrimaryNodeID: "node-a",
			})
			done <- merr
		}()

		<-started
		if err := exec.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		close(proceed)

		if merr := <-done; !errors.Is(merr, virtuallog.ErrClosed) {
			t.Fatalf("expected virtuallog.ErrClosed when Close() raced MountPartition, got %v", merr)
		}
		if _, ok := exec.PrimaryHost("p-closed-race"); ok {
			t.Fatalf("zombie runtime leaked into e.parts after concurrent Close()")
		}
		entries, rerr := os.ReadDir(filepath.Join(baseDir, "p-closed-race"))
		if rerr != nil && !errors.Is(rerr, os.ErrNotExist) {
			t.Fatalf("ReadDir: %v", rerr)
		}
		if len(entries) != 0 {
			t.Fatalf("expected 0 leaked mount dirs after concurrent Close(), got %d", len(entries))
		}
	})
}

// Cleanup Fix #3: MigrateTier rejects unsupported TierSelfHosted transitions
// (only TierHot <-> TierCold is supported) without preparing PartitionMigrating.
func TestController_MigrateTierRejectsSelfHostedTransitions(t *testing.T) {
	ctx := context.Background()
	clk := newTestClock(time.Date(2026, 12, 17, 14, 0, 0, 0, time.UTC))
	ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store: controlplane.NewMemoryStore(),
		Clock: clk.Now,
	})
	if err != nil {
		t.Fatalf("NewController: %v", err)
	}
	register3AZNodes(t, ctx, ctrl)

	if _, err := ctrl.CreatePartition(ctx, "p-self", controlplane.TierSelfHosted); err != nil {
		t.Fatalf("CreatePartition SelfHosted: %v", err)
	}
	if _, err := ctrl.MigrateTier(ctx, "p-self", controlplane.TierHot); !errors.Is(err, controlplane.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for SelfHosted->Hot, got %v", err)
	}
	if _, err := ctrl.MigrateTier(ctx, "p-self", controlplane.TierCold); !errors.Is(err, controlplane.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for SelfHosted->Cold, got %v", err)
	}
	got, err := ctrl.GetPartition(ctx, "p-self")
	if err != nil {
		t.Fatalf("GetPartition: %v", err)
	}
	if got.State != controlplane.PartitionActive || got.Tier != controlplane.TierSelfHosted || got.Epoch != 1 {
		t.Fatalf("unexpected state after rejected SelfHosted migration: %+v", got)
	}

	if _, err := ctrl.CreatePartition(ctx, "p-hot", controlplane.TierHot); err != nil {
		t.Fatalf("CreatePartition Hot: %v", err)
	}
	if _, err := ctrl.MigrateTier(ctx, "p-hot", controlplane.TierSelfHosted); !errors.Is(err, controlplane.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for Hot->SelfHosted, got %v", err)
	}
}

// Cleanup Fix #4: ReconcileOnce excludes failed resumed migrations from the
// returned executed action slice (matching normal planned actions).
func TestController_ReconcileOnceExcludesFailedResumedMigrationFromExecuted(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 17, 14, 30, 0, 0, time.UTC)
	clk := newTestClock(t0)
	store := controlplane.NewMemoryStore()

	exec := &scriptedDemoteExecutor{
		errors: []error{
			controlplane.WrapIrreversible(errors.New("transient post-seal failure on recovery")),
			nil,
		},
	}
	ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store:    store,
		Executor: exec,
		Clock:    clk.Now,
	})
	if err != nil {
		t.Fatalf("NewController: %v", err)
	}
	register3AZNodes(t, ctx, ctrl)
	if _, err := ctrl.CreatePartition(ctx, "p-resume-exec", controlplane.TierHot); err != nil {
		t.Fatalf("CreatePartition: %v", err)
	}

	// Inject an unowned interrupted Hot->Cold migration.
	st, tok, err := store.Load(ctx)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	p := st.Partitions["p-resume-exec"]
	p.State = controlplane.PartitionMigrating
	p.TargetTier = controlplane.TierCold
	p.PendingAction = controlplane.ActionMigrateTier
	p.PendingEpoch = 2
	p.MigrationID = "mig-resume-fail"
	p.MigrationIrreversible = true
	p.Version++
	st.Version++
	if _, err := store.CompareAndSwap(ctx, tok, st); err != nil {
		t.Fatalf("seed interrupted migration: %v", err)
	}

	// Attempt 1 fails -> executed MUST NOT contain the failed resumed action!
	executed1, err1 := ctrl.ReconcileOnce(ctx)
	if err1 == nil {
		t.Fatalf("expected error on attempt 1")
	}
	if len(executed1) != 0 {
		t.Fatalf("expected 0 executed actions on failed recovery, got %+v", executed1)
	}

	// Attempt 2 succeeds -> executed MUST contain the succeeded resumed action!
	executed2, err2 := ctrl.ReconcileOnce(ctx)
	if err2 != nil {
		t.Fatalf("expected nil error on attempt 2, got %v", err2)
	}
	if len(executed2) != 1 || executed2[0].Type != controlplane.ActionMigrateTier {
		t.Fatalf("expected 1 executed ActionMigrateTier on successful recovery, got %+v", executed2)
	}
}

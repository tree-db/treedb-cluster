package controlplane_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
	"treedb.dev/objstore"

	"github.com/tree-db/treedb-distributed/controlplane"
)

var errCPDSTTransient = errors.New("dst: simulated object store 503")

// faultingCPStore wraps objstore.MemoryBackend to inject transient 503 errors
// before or after CAS writes in ObjStoreMetadataStore.
type faultingCPStore struct {
	inner      *objstore.MemoryBackend
	failBefore float64
	failAfter  float64

	mu      dst.Mutex
	enabled bool

	conflicts atomic.Int64
}

func newFaultingCPStore(failBefore, failAfter float64) *faultingCPStore {
	return &faultingCPStore{
		inner:      objstore.NewMemoryBackend(),
		failBefore: failBefore,
		failAfter:  failAfter,
		enabled:    true,
	}
}

func (f *faultingCPStore) setEnabled(v bool) {
	f.mu.Lock()
	f.enabled = v
	f.mu.Unlock()
}

func (f *faultingCPStore) shouldFail(w *dst.World, prob float64) bool {
	if prob <= 0 || w == nil {
		return false
	}
	f.mu.Lock()
	on := f.enabled
	f.mu.Unlock()
	if !on {
		return false
	}
	return w.Rand().Float64() < prob
}

func (f *faultingCPStore) Put(ctx context.Context, key string, data []byte, contentType string) error {
	w := dst.Current()
	if f.shouldFail(w, f.failBefore) {
		return errCPDSTTransient
	}
	if err := f.inner.Put(ctx, key, data, contentType); err != nil {
		return err
	}
	if f.shouldFail(w, f.failAfter) {
		return errCPDSTTransient
	}
	return nil
}

func (f *faultingCPStore) Get(ctx context.Context, key string) ([]byte, error) {
	if f.shouldFail(dst.Current(), f.failBefore) {
		return nil, errCPDSTTransient
	}
	return f.inner.Get(ctx, key)
}

func (f *faultingCPStore) GetWithETag(ctx context.Context, key string) ([]byte, string, error) {
	if f.shouldFail(dst.Current(), f.failBefore) {
		return nil, "", errCPDSTTransient
	}
	return f.inner.GetWithETag(ctx, key)
}

func (f *faultingCPStore) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	if f.shouldFail(dst.Current(), f.failBefore) {
		return nil, errCPDSTTransient
	}
	return f.inner.GetRange(ctx, key, offset, length)
}

func (f *faultingCPStore) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	if f.shouldFail(dst.Current(), f.failBefore) {
		return objstore.ObjectMeta{}, errCPDSTTransient
	}
	return f.inner.Stat(ctx, key)
}

func (f *faultingCPStore) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	w := dst.Current()
	if f.shouldFail(w, f.failBefore) {
		return "", errCPDSTTransient
	}
	etag, err := f.inner.PutIfAbsent(ctx, key, data, contentType)
	if err != nil {
		if errors.Is(err, objstore.ErrPreconditionFailed) {
			f.conflicts.Add(1)
		}
		return "", err
	}
	if f.shouldFail(w, f.failAfter) {
		return "", errCPDSTTransient
	}
	return etag, nil
}

func (f *faultingCPStore) PutIfMatch(ctx context.Context, key string, data []byte, contentType, expectedETag string) (string, error) {
	w := dst.Current()
	if f.shouldFail(w, f.failBefore) {
		return "", errCPDSTTransient
	}
	etag, err := f.inner.PutIfMatch(ctx, key, data, contentType, expectedETag)
	if err != nil {
		if errors.Is(err, objstore.ErrPreconditionFailed) {
			f.conflicts.Add(1)
		}
		return "", err
	}
	if f.shouldFail(w, f.failAfter) {
		return "", errCPDSTTransient
	}
	return etag, nil
}

type fakePartExecState struct {
	epoch   uint64
	tier    controlplane.Tier
	primary string
}

// faultingExecutor models a ClusterExecutor with optional pre-fence and
// post-fence (irreversible) failures, verifying idempotency and monotonic epochs.
type faultingExecutor struct {
	mu      dst.Mutex
	enabled bool
	parts   map[string]*fakePartExecState
	failErr error
}

func newFaultingExecutor() *faultingExecutor {
	return &faultingExecutor{
		enabled: true,
		parts:   make(map[string]*fakePartExecState),
	}
}

func (e *faultingExecutor) setEnabled(v bool) {
	e.mu.Lock()
	e.enabled = v
	e.mu.Unlock()
}

func (e *faultingExecutor) maybeFail(w *dst.World, irreversible bool) error {
	if w == nil {
		return nil
	}
	e.mu.Lock()
	on := e.enabled
	e.mu.Unlock()
	if !on {
		return nil
	}
	r := w.Rand().Float64()
	if irreversible && r < 0.10 {
		return controlplane.WrapIrreversible(errors.New("dst: simulated crash after fence"))
	}
	if !irreversible && r < 0.12 {
		return errors.New("dst: simulated pre-fence executor error")
	}
	return nil
}

func (e *faultingExecutor) setErr(err error) {
	e.mu.Lock()
	if e.failErr == nil {
		e.failErr = err
	}
	e.mu.Unlock()
}

func (e *faultingExecutor) getErr() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.failErr
}

func (e *faultingExecutor) recordTransition(partID string, epoch uint64, tier controlplane.Tier, primary string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	st, ok := e.parts[partID]
	if !ok {
		e.parts[partID] = &fakePartExecState{epoch: epoch, tier: tier, primary: primary}
		return
	}
	if epoch < st.epoch {
		e.failErr = fmt.Errorf("epoch regressed on %q: %d < %d", partID, epoch, st.epoch)
		return
	}
	if epoch == st.epoch {
		if tier != "" && st.tier != "" && tier != st.tier {
			e.failErr = fmt.Errorf("conflicting tier at epoch %d on %q: %q != %q", epoch, partID, tier, st.tier)
			return
		}
		if primary != "" && st.primary != "" && primary != st.primary {
			e.failErr = fmt.Errorf("conflicting primary at epoch %d on %q: %q != %q", epoch, partID, primary, st.primary)
			return
		}
		return
	}
	st.epoch = epoch
	st.tier = tier
	if primary != "" {
		st.primary = primary
	}
}

func (e *faultingExecutor) PromoteReplica(ctx context.Context, part *controlplane.PartitionDescriptor, newPrimary string, newEpoch uint64) error {
	w := dst.Current()
	if err := e.maybeFail(w, false); err != nil {
		return err
	}
	e.recordTransition(part.PartitionID, newEpoch, part.Tier, newPrimary)
	return e.maybeFail(w, true)
}

func (e *faultingExecutor) AddReplica(ctx context.Context, part *controlplane.PartitionDescriptor, nodeID string) error {
	return e.maybeFail(dst.Current(), false)
}

func (e *faultingExecutor) RemoveReplica(ctx context.Context, part *controlplane.PartitionDescriptor, nodeID string) error {
	return e.maybeFail(dst.Current(), false)
}

func (e *faultingExecutor) DemoteToCold(ctx context.Context, part *controlplane.PartitionDescriptor, newEpoch uint64) error {
	w := dst.Current()
	if err := e.maybeFail(w, false); err != nil {
		return err
	}
	e.recordTransition(part.PartitionID, newEpoch, controlplane.TierCold, part.PrimaryNodeID)
	return e.maybeFail(w, true)
}

func (e *faultingExecutor) PromoteToHot(ctx context.Context, part *controlplane.PartitionDescriptor, safekeeperIDs []string, newEpoch uint64) error {
	w := dst.Current()
	if err := e.maybeFail(w, false); err != nil {
		return err
	}
	e.recordTransition(part.PartitionID, newEpoch, controlplane.TierHot, part.PrimaryNodeID)
	return e.maybeFail(w, true)
}

func (e *faultingExecutor) ReplaceSafekeeper(ctx context.Context, part *controlplane.PartitionDescriptor, oldNodeID, newNodeID string) error {
	return e.maybeFail(dst.Current(), false)
}

func TestControlPlane_DST_ReconcileTierMigrationCAS(t *testing.T) {
	opts := dsttest.Options{
		Seeds: 500,
	}

	dsttest.Run(t, opts, func(h *dsttest.Harness) {
		ctx := context.Background()
		backend := newFaultingCPStore(0.06, 0.04)
		exec := newFaultingExecutor()

		store, err := controlplane.NewObjStoreMetadataStore(backend, "cp-dst")
		if err != nil {
			h.Failf("NewObjStoreMetadataStore: %v", err)
			return
		}

		// Known partition IDs that must NEVER be lost once created.
		var (
			knownMu    dst.Mutex
			knownParts = make(map[string]bool)
			maxEpochs  = make(map[string]uint64)
		)

		checkStateInvariants := func(label string, requireSettled bool) error {
			backend.setEnabled(false)
			defer backend.setEnabled(true)

			knownMu.Lock()
			defer knownMu.Unlock()

			st, _, err := store.Load(ctx)
			if err != nil {
				if errors.Is(err, controlplane.ErrNotFound) && len(knownParts) == 0 {
					return nil
				}
				return fmt.Errorf("%s: store.Load: %w", label, err)
			}

			for pid := range knownParts {
				p, ok := st.Partitions[pid]
				if !ok || p == nil {
					return fmt.Errorf("%s: LOST partition descriptor %q", label, pid)
				}
				if p.Epoch < maxEpochs[pid] {
					return fmt.Errorf("%s: partition %q epoch regressed %d < %d", label, pid, p.Epoch, maxEpochs[pid])
				}
				if p.Epoch > maxEpochs[pid] {
					maxEpochs[pid] = p.Epoch
				}
				if requireSettled && p.State == controlplane.PartitionMigrating {
					return fmt.Errorf("%s: partition %q stuck in PartitionMigrating (action=%s irreversible=%v)", label, pid, p.PendingAction, p.MigrationIrreversible)
				}
				if requireSettled {
					exec.mu.Lock()
					es, hasExec := exec.parts[pid]
					var execSnap fakePartExecState
					if hasExec && es != nil {
						execSnap = *es
					}
					exec.mu.Unlock()
					if hasExec {
						if p.Epoch < execSnap.epoch {
							return fmt.Errorf("%s: partition %q metadata epoch %d < executor epoch %d", label, pid, p.Epoch, execSnap.epoch)
						}
						if p.Epoch == execSnap.epoch && execSnap.tier != "" && p.Tier != execSnap.tier {
							return fmt.Errorf("%s: partition %q metadata tier %q != executor tier %q at epoch %d", label, pid, p.Tier, execSnap.tier, p.Epoch)
						}
						if p.Epoch == execSnap.epoch && execSnap.primary != "" && p.PrimaryNodeID != execSnap.primary {
							return fmt.Errorf("%s: partition %q metadata primary %q != executor primary %q at epoch %d", label, pid, p.PrimaryNodeID, execSnap.primary, p.Epoch)
						}
					}
				}
			}

			if execErr := exec.getErr(); execErr != nil {
				return fmt.Errorf("%s: executor invariant failed: %w", label, execErr)
			}
			return nil
		}

		h.Host("controlplane", func(w *dst.World) {
			mkCtrl := func(id string) (*controlplane.Controller, error) {
				return controlplane.NewController(controlplane.ControllerConfig{
					Store:             store,
					Executor:          exec,
					ControllerID:      id,
					MigrationLeaseTTL: 40 * time.Millisecond,
					SuspectTimeout:    20 * time.Millisecond,
					DeadTimeout:       60 * time.Millisecond,
					MaxCASRetries:     8,
					PlannerConfig: controlplane.PlannerConfig{
						MoveCooldown:      10 * time.Millisecond,
						ColdIdleThreshold: 30 * time.Millisecond,
						HotPromoteQPS:     5,
						ReplicationFactor: 3,
						WarmStandbyCount:  1,
					},
					World: w,
				})
			}

			ctrlA, err := mkCtrl("ctrl-A")
			if err != nil {
				h.Failf("NewController A: %v", err)
				return
			}
			ctrlB, err := mkCtrl("ctrl-B")
			if err != nil {
				h.Failf("NewController B: %v", err)
				return
			}

			// Bootstrap 3 nodes across 3 AZs and 2 partitions with faults off.
			backend.setEnabled(false)
			exec.setEnabled(false)
			nodes := []controlplane.NodeInfo{
				{NodeID: "n1", AZ: "az-a", Role: controlplane.NodeRoleCombined, Addr: "10.0.0.1:9000", CapacityPartitions: 10, DiskCapacityBytes: 100 << 30},
				{NodeID: "n2", AZ: "az-b", Role: controlplane.NodeRoleCombined, Addr: "10.0.0.2:9000", CapacityPartitions: 10, DiskCapacityBytes: 100 << 30},
				{NodeID: "n3", AZ: "az-c", Role: controlplane.NodeRoleCombined, Addr: "10.0.0.3:9000", CapacityPartitions: 10, DiskCapacityBytes: 100 << 30},
			}
			for _, n := range nodes {
				if _, err := ctrlA.RegisterNode(ctx, n); err != nil {
					h.Failf("RegisterNode %s: %v", n.NodeID, err)
					return
				}
			}
			for _, pid := range []string{"p1", "p2"} {
				tier := controlplane.TierHot
				if pid == "p2" {
					tier = controlplane.TierCold
				}
				p, err := ctrlA.CreatePartition(ctx, pid, tier)
				if err != nil {
					h.Failf("CreatePartition %s: %v", pid, err)
					return
				}
				knownMu.Lock()
				knownParts[pid] = true
				maxEpochs[pid] = p.Epoch
				knownMu.Unlock()
			}
			backend.setEnabled(true)
			exec.setEnabled(true)

			// Run 3 concurrent loops: competing controllers + heartbeats/metrics.
			done := dst.MakeChan[struct{}](w, 3)

			runControllerLoop := func(c *controlplane.Controller) {
				defer done.Send(struct{}{})
				for step := 0; step < 6; step++ {
					_, _ = c.EvaluateHealth(ctx, w.Now().UTC())
					_, _ = c.ReconcileOnce(ctx)
					if w.Rand().IntN(2) == 0 {
						pid := "p1"
						if w.Rand().IntN(2) == 0 {
							pid = "p2"
						}
						target := controlplane.TierCold
						if w.Rand().IntN(2) == 0 {
							target = controlplane.TierHot
						}
						_, _ = c.MigrateTier(ctx, pid, target)
					}
					w.Sleep(time.Duration(5+w.Rand().IntN(20)) * time.Millisecond)
				}
			}

			w.Go(func() { runControllerLoop(ctrlA) })
			w.Go(func() { runControllerLoop(ctrlB) })

			// Heartbeat + metrics mutator goroutine.
			w.Go(func() {
				defer done.Send(struct{}{})
				for step := 0; step < 8; step++ {
					for _, nid := range []string{"n1", "n2", "n3"} {
						if w.Rand().IntN(4) == 0 {
							continue // transient missed heartbeat
						}
						active := w.Rand().IntN(4)
						_, _ = ctrlA.Heartbeat(ctx, controlplane.HeartbeatRequest{
							NodeID:            nid,
							ActivePartitions:  &active,
							DiskUsedBytes:     uint64(w.Rand().IntN(50)) << 30,
							DiskCapacityBytes: 100 << 30,
						})
					}
					ops := float64(w.Rand().IntN(20))
					lastWrite := w.Now().UTC().Add(-time.Duration(w.Rand().IntN(60)) * time.Millisecond)
					_, _ = ctrlB.UpdatePartitionMetrics(ctx, "p1", lastWrite, ops)
					w.Sleep(10 * time.Millisecond)
				}
			})

			for i := 0; i < 3; i++ {
				done.Recv()
			}

			// Verify invariants mid-chaos before healing.
			if err := checkStateInvariants("post-chaos", false); err != nil {
				h.Fail(err)
				return
			}

			// Heal all faults, refresh heartbeats, advance past lease TTL, and reconcile to convergence.
			backend.setEnabled(false)
			exec.setEnabled(false)
			w.Sleep(80 * time.Millisecond)
			for _, nid := range []string{"n1", "n2", "n3"} {
				_, _ = ctrlA.Heartbeat(ctx, controlplane.HeartbeatRequest{NodeID: nid})
			}
			_, _ = ctrlA.EvaluateHealth(ctx, w.Now().UTC())
			for i := 0; i < 4; i++ {
				_, _ = ctrlA.ReconcileOnce(ctx)
			}

			if err := checkStateInvariants("converged", true); err != nil {
				h.Fail(err)
			}
		})
	})
}

type leaseAwareExecutor struct {
	controlplane.NoopExecutor
	world       *dst.World
	holdFor     time.Duration
	onStart     func()
	canceled    atomic.Bool
	completedOK atomic.Bool
}

func (e *leaseAwareExecutor) DemoteToCold(ctx context.Context, _ *controlplane.PartitionDescriptor, _ uint64) error {
	if e.onStart != nil {
		e.onStart()
	}
	t := e.world.NewTimer(e.holdFor)
	defer t.Stop()
	var gotCancel bool
	dst.Select2(e.world,
		dst.OnDone(ctx, func() { gotCancel = true }),
		dst.OnRecv(t.C, nil),
	)
	if gotCancel {
		e.canceled.Store(true)
		return ctx.Err()
	}
	e.completedOK.Store(true)
	return nil
}

func TestControlPlane_DST_LeaseRenewalAndExpiry(t *testing.T) {
	opts := dsttest.Options{
		Seeds: 100,
	}

	dsttest.Run(t, opts, func(h *dsttest.Harness) {
		ctx := context.Background()

		h.Host("lease", func(w *dst.World) {
			// Use leaseTTL well above go-dst-kit's random single-step
			// "work takes time" stalls (up to 100ms/step) so normal scheduling
			// jitter cannot starve a healthy renewer past expiryTimer.
			const leaseTTL = 2 * time.Second
			const holdFor = 5 * time.Second // > 2 * leaseTTL so renewals must fire

			// Case 1: healthy store -> lease renewals keep ownership alive across >2x TTL.
			healthyBackend := newFaultingCPStore(0, 0)
			healthyStore, err := controlplane.NewObjStoreMetadataStore(healthyBackend, "cp-lease-ok")
			if err != nil {
				h.Failf("NewObjStoreMetadataStore: %v", err)
				return
			}
			okExec := &leaseAwareExecutor{world: w, holdFor: holdFor}
			ctrlOK, err := controlplane.NewController(controlplane.ControllerConfig{
				Store:             healthyStore,
				Executor:          okExec,
				ControllerID:      "ctrl-renew-ok",
				MigrationLeaseTTL: leaseTTL,
				PlannerConfig:     controlplane.PlannerConfig{ReplicationFactor: 1, WarmStandbyCount: -1},
				World:             w,
			})
			if err != nil {
				h.Failf("NewController ok: %v", err)
				return
			}
			if _, err := ctrlOK.RegisterNode(ctx, controlplane.NodeInfo{
				NodeID: "n1", AZ: "az-a", Role: controlplane.NodeRoleCombined, Addr: "10.0.0.1:9000", CapacityPartitions: 10, DiskCapacityBytes: 100 << 30,
			}); err != nil {
				h.Failf("RegisterNode ok: %v", err)
				return
			}
			if _, err := ctrlOK.CreatePartition(ctx, "p-lease", controlplane.TierHot); err != nil {
				h.Failf("CreatePartition ok: %v", err)
				return
			}
			if _, err := ctrlOK.MigrateTier(ctx, "p-lease", controlplane.TierCold); err != nil {
				h.Failf("expected MigrateTier to succeed with live lease renewal, got %v", err)
				return
			}
			if !okExec.completedOK.Load() || okExec.canceled.Load() {
				h.Failf("expected renewal to preserve ownership: completed=%v canceled=%v", okExec.completedOK.Load(), okExec.canceled.Load())
				return
			}

			// Case 2: store fails during migration -> renewal failure cancels execCtx before hold completes.
			failBackend := newFaultingCPStore(0, 0)
			failStore, err := controlplane.NewObjStoreMetadataStore(failBackend, "cp-lease-fail")
			if err != nil {
				h.Failf("NewObjStoreMetadataStore fail: %v", err)
				return
			}
			failExec := &leaseAwareExecutor{
				world:   w,
				holdFor: holdFor,
				onStart: func() {
					// Inject 100% transient failures once executor starts so renewals cannot succeed.
					failBackend.failBefore = 1.0
					failBackend.setEnabled(true)
				},
			}
			ctrlFail, err := controlplane.NewController(controlplane.ControllerConfig{
				Store:             failStore,
				Executor:          failExec,
				ControllerID:      "ctrl-renew-fail",
				MigrationLeaseTTL: leaseTTL,
				PlannerConfig:     controlplane.PlannerConfig{ReplicationFactor: 1, WarmStandbyCount: -1},
				World:             w,
			})
			if err != nil {
				h.Failf("NewController fail: %v", err)
				return
			}
			if _, err := ctrlFail.RegisterNode(ctx, controlplane.NodeInfo{
				NodeID: "n1", AZ: "az-a", Role: controlplane.NodeRoleCombined, Addr: "10.0.0.1:9000", CapacityPartitions: 10, DiskCapacityBytes: 100 << 30,
			}); err != nil {
				h.Failf("RegisterNode fail: %v", err)
				return
			}
			if _, err := ctrlFail.CreatePartition(ctx, "p-lease", controlplane.TierHot); err != nil {
				h.Failf("CreatePartition fail: %v", err)
				return
			}
			_, merr := ctrlFail.MigrateTier(ctx, "p-lease", controlplane.TierCold)
			if merr == nil {
				h.Failf("expected MigrateTier to fail when lease renewals fail")
				return
			}
			if !failExec.canceled.Load() {
				h.Failf("expected execCtx to be canceled on lease renewal failure")
			}
		})
	})
}

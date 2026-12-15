package virtuallog_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/objstore"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-cluster/virtuallog"
)

// instrumentedLoglet wraps stubLoglet to record call ordering (e.g., Seal
// before Drain), optionally return ErrEpochSealed from Seal, or block
// Watermark/ReadRange calls for deadlock-freedom tests.
type instrumentedLoglet struct {
	*stubLoglet

	hookMu             sync.Mutex
	events             []string
	sealErrAlreadyDone bool
	onWatermark        func(ctx context.Context) error
	onReadRange        func(ctx context.Context) error
}

func newInstrumentedLoglet(tier virtuallog.Tier, partID string, epoch uint64) *instrumentedLoglet {
	return &instrumentedLoglet{
		stubLoglet: newStubLoglet(tier, partID, epoch),
	}
}

func (l *instrumentedLoglet) recordEvent(ev string) {
	l.hookMu.Lock()
	l.events = append(l.events, ev)
	l.hookMu.Unlock()
}

func (l *instrumentedLoglet) Events() []string {
	l.hookMu.Lock()
	defer l.hookMu.Unlock()
	out := make([]string, len(l.events))
	copy(out, l.events)
	return out
}

func (l *instrumentedLoglet) Seal(ctx context.Context) (uint64, error) {
	l.recordEvent("seal")
	l.hookMu.Lock()
	returnErr := l.sealErrAlreadyDone
	l.hookMu.Unlock()
	if returnErr {
		_, _ = l.stubLoglet.Seal(ctx)
		return 0, virtuallog.ErrEpochSealed
	}
	return l.stubLoglet.Seal(ctx)
}

func (l *instrumentedLoglet) Watermark(ctx context.Context) (replication.Watermark, error) {
	l.recordEvent("watermark")
	l.hookMu.Lock()
	fn := l.onWatermark
	l.hookMu.Unlock()
	if fn != nil {
		if err := fn(ctx); err != nil {
			return replication.Watermark{}, err
		}
	}
	return l.stubLoglet.Watermark(ctx)
}

func (l *instrumentedLoglet) ReadRange(ctx context.Context, fromIndex uint64, limit int) ([]virtuallog.Record, error) {
	l.recordEvent("readrange")
	l.hookMu.Lock()
	fn := l.onReadRange
	l.hookMu.Unlock()
	if fn != nil {
		if err := fn(ctx); err != nil {
			return nil, err
		}
	}
	return l.stubLoglet.ReadRange(ctx, fromIndex, limit)
}

// countingBackend wraps objstore.MemoryBackend and counts Get/GetWithETag/Stat
// calls to verify PromoteToPrimary performs zero snapshot downloads.
type countingBackend struct {
	*objstore.MemoryBackend
	readCalls atomic.Int64
}

func newCountingBackend() *countingBackend {
	return &countingBackend{MemoryBackend: objstore.NewMemoryBackend()}
}

func (c *countingBackend) Get(ctx context.Context, key string) ([]byte, error) {
	c.readCalls.Add(1)
	return c.MemoryBackend.Get(ctx, key)
}

func (c *countingBackend) GetWithETag(ctx context.Context, key string) ([]byte, string, error) {
	c.readCalls.Add(1)
	return c.MemoryBackend.GetWithETag(ctx, key)
}

func (c *countingBackend) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	c.readCalls.Add(1)
	return c.MemoryBackend.Stat(ctx, key)
}

func kvApplyFunc(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
	k := []byte("k/" + env.IdempotencyKey)
	if err := batch.Set(k, env.Payload); err != nil {
		return nil, err
	}
	return append([]byte("ok:"), env.Payload...), nil
}

func TestReplica_ReadOnlyGuardRejectsMutations(t *testing.T) {
	ctx := context.Background()
	backend := objstore.NewMemoryBackend()
	l1 := newStubLoglet(virtuallog.TierHotSafekeeper, "p-ro", 1)

	replica, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: "p-ro",
		OwnerID:     "replica-1",
		DBDir:       filepath.Join(t.TempDir(), "replica"),
		Backend:     backend,
		Prefix:      "cluster/p-ro",
		Loglet:      l1,
		ApplyFunc:   kvApplyFunc,
	}, virtuallog.ReplicaOptions{AutoStartTailing: false})
	if err != nil {
		t.Fatalf("OpenReplicaHost: %v", err)
	}
	defer func() { _ = replica.Close() }()

	if replica.Role() != virtuallog.RoleFollower {
		t.Fatalf("Role() = %q, want %q", replica.Role(), virtuallog.RoleFollower)
	}

	if _, err := replica.Propose(ctx, "k1", []byte("v1"), nil); !errors.Is(err, virtuallog.ErrReadOnlyReplica) {
		t.Fatalf("Propose on follower: got %v, want ErrReadOnlyReplica", err)
	}
	if _, _, err := replica.CheckpointCut(ctx); !errors.Is(err, virtuallog.ErrReadOnlyReplica) {
		t.Fatalf("CheckpointCut on follower: got %v, want ErrReadOnlyReplica", err)
	}

	noopFactory := func(_ context.Context, nextEpoch uint64) (virtuallog.Loglet, error) {
		return newStubLoglet(virtuallog.TierColdS3CAS, "p-ro", nextEpoch), nil
	}
	if _, err := replica.Promote(ctx, noopFactory); !errors.Is(err, virtuallog.ErrReadOnlyReplica) {
		t.Fatalf("Promote on follower: got %v, want ErrReadOnlyReplica", err)
	}
	if _, err := replica.Demote(ctx, noopFactory); !errors.Is(err, virtuallog.ErrReadOnlyReplica) {
		t.Fatalf("Demote on follower: got %v, want ErrReadOnlyReplica", err)
	}
	if _, err := replica.SwitchLoglet(ctx, noopFactory); !errors.Is(err, virtuallog.ErrReadOnlyReplica) {
		t.Fatalf("SwitchLoglet on follower: got %v, want ErrReadOnlyReplica", err)
	}
}

func TestReplica_ReadConsistencyModesAndContextCancellation(t *testing.T) {
	ctx := context.Background()
	l1 := newStubLoglet(virtuallog.TierHotSafekeeper, "p-read", 1)

	primary, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            "p-read",
		OwnerID:                "primary",
		DBDir:                  filepath.Join(t.TempDir(), "primary"),
		AllowNoSnapshotBackend: true,
		Loglet:                 l1,
		ApplyFunc:              kvApplyFunc,
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost: %v", err)
	}
	defer func() { _ = primary.CloseLocalOnly() }()

	if primary.Role() != virtuallog.RolePrimary {
		t.Fatalf("primary Role() = %q, want %q", primary.Role(), virtuallog.RolePrimary)
	}

	// Open replica without background tailing so we control catch-up explicitly.
	replica, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            "p-read",
		OwnerID:                "replica",
		DBDir:                  filepath.Join(t.TempDir(), "replica"),
		AllowNoSnapshotBackend: true,
		Loglet:                 l1,
		ApplyFunc:              kvApplyFunc,
	}, virtuallog.ReplicaOptions{
		PollInterval:     2 * time.Millisecond,
		AutoStartTailing: false,
	})
	if err != nil {
		t.Fatalf("OpenReplicaHost: %v", err)
	}
	defer func() { _ = replica.CloseLocalOnly() }()

	// Empty epoch ReadLinearizable must succeed immediately without hanging.
	if err := replica.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}, func(db *treedb.DB) error {
		got, err := db.Get([]byte("k/k1"))
		if err != nil && !errors.Is(err, treedb.ErrKeyNotFound) {
			return fmt.Errorf("unexpected Get error on empty db: %v", err)
		}
		if len(got) != 0 {
			return fmt.Errorf("expected missing k/k1 on empty db, got %q", string(got))
		}
		return nil
	}); err != nil {
		t.Fatalf("ReadLinearizable on empty epoch: %v", err)
	}

	// Write index 1 on primary.
	res1, err := primary.Propose(ctx, "k1", []byte("v1"), nil)
	if err != nil {
		t.Fatalf("Propose k1: %v", err)
	}

	// ReadEventual on replica returns stale local state (does not pull index 1).
	if err := replica.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(db *treedb.DB) error {
		got, err := db.Get([]byte("k/k1"))
		if err != nil && !errors.Is(err, treedb.ErrKeyNotFound) {
			return fmt.Errorf("unexpected Get error on ReadEventual: %v", err)
		}
		if len(got) != 0 {
			return fmt.Errorf("expected stale missing k/k1 on ReadEventual, got %q", string(got))
		}
		return nil
	}); err != nil {
		t.Fatalf("ReadEventual: %v", err)
	}

	// ReadLinearizable on replica queries l1.Watermark, catches up to index 1, and reads v1.
	if err := replica.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}, func(db *treedb.DB) error {
		got, err := db.Get([]byte("k/k1"))
		if err != nil {
			return err
		}
		if string(got) != "v1" {
			return fmt.Errorf("got %q, want v1", string(got))
		}
		return nil
	}); err != nil {
		t.Fatalf("ReadLinearizable after k1: %v", err)
	}

	// ReadSession(MinIndex: 3) blocks until writes 2 and 3 arrive asynchronously.
	sessionDone := make(chan error, 1)
	go func() {
		sessionDone <- replica.Read(ctx, virtuallog.ReadOptions{
			Consistency: virtuallog.ReadSession,
			MinIndex:    res1.Watermark.Index + 2,
		}, func(db *treedb.DB) error {
			got, err := db.Get([]byte("k/k3"))
			if err != nil {
				return err
			}
			if string(got) != "v3" {
				return fmt.Errorf("got %q, want v3", string(got))
			}
			return nil
		})
	}()

	// Give ReadSession a moment to enter its wait loop, then commit k2 and k3.
	time.Sleep(15 * time.Millisecond)
	if _, err := primary.Propose(ctx, "k2", []byte("v2"), nil); err != nil {
		t.Fatalf("Propose k2: %v", err)
	}
	if _, err := primary.Propose(ctx, "k3", []byte("v3"), nil); err != nil {
		t.Fatalf("Propose k3: %v", err)
	}

	select {
	case err := <-sessionDone:
		if err != nil {
			t.Fatalf("ReadSession(MinIndex=3): %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("ReadSession(MinIndex=3) timed out waiting for catch-up")
	}

	// ReadSession honors ctx cancellation when target index never arrives.
	cancelCtx, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
	defer cancel()
	err = replica.Read(cancelCtx, virtuallog.ReadOptions{
		Consistency: virtuallog.ReadSession,
		MinEpoch:    1,
		MinIndex:    999,
	}, func(_ *treedb.DB) error {
		return nil
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded for unreachable MinIndex, got %v", err)
	}

	// Read also works on RolePrimary.
	if err := primary.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}, func(db *treedb.DB) error {
		got, err := db.Get([]byte("k/k3"))
		if err != nil {
			return err
		}
		if string(got) != "v3" {
			return fmt.Errorf("primary Read got %q, want v3", string(got))
		}
		return nil
	}); err != nil {
		t.Fatalf("primary ReadLinearizable: %v", err)
	}
}

func TestReplica_BlockingRPCsDoNotHoldOpMuAndTailLifecycleRaceFree(t *testing.T) {
	ctx := context.Background()
	l1 := newInstrumentedLoglet(virtuallog.TierHotSafekeeper, "p-lock", 1)

	replica, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            "p-lock",
		OwnerID:                "replica-lock",
		DBDir:                  filepath.Join(t.TempDir(), "replica"),
		AllowNoSnapshotBackend: true,
		Loglet:                 l1,
		ApplyFunc:              kvApplyFunc,
	}, virtuallog.ReplicaOptions{
		PollInterval:     2 * time.Millisecond,
		AutoStartTailing: false,
	})
	if err != nil {
		t.Fatalf("OpenReplicaHost: %v", err)
	}

	// Block Watermark(ctx) to prove opMu is NOT held across blocking RPCs.
	wmEntered := make(chan struct{})
	wmRelease := make(chan struct{})
	l1.hookMu.Lock()
	l1.onWatermark = func(rctx context.Context) error {
		close(wmEntered)
		select {
		case <-wmRelease:
			return nil
		case <-rctx.Done():
			return rctx.Err()
		}
	}
	l1.hookMu.Unlock()

	readDone := make(chan error, 1)
	go func() {
		readDone <- replica.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}, func(_ *treedb.DB) error {
			return nil
		})
	}()

	select {
	case <-wmEntered:
	case <-time.After(2 * time.Second):
		t.Fatalf("ReadLinearizable never entered Watermark")
	}

	// While Watermark is blocked, opMu-guarded methods (Role, Watermark) and ReadEventual
	// MUST return immediately without blocking!
	nonBlockingDone := make(chan struct{})
	go func() {
		defer close(nonBlockingDone)
		_ = replica.Role()
		_, _ = replica.Watermark()
		_ = replica.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(_ *treedb.DB) error {
			return nil
		})
	}()
	select {
	case <-nonBlockingDone:
	case <-time.After(500 * time.Millisecond):
		t.Fatalf("opMu appears to be held across blocking Loglet.Watermark RPC")
	}

	close(wmRelease)
	if err := <-readDone; err != nil {
		t.Fatalf("ReadLinearizable after release: %v", err)
	}

	// Clear hook and stress concurrent background tailing + concurrent Reads + Start/Stop + Close.
	l1.hookMu.Lock()
	l1.onWatermark = nil
	l1.hookMu.Unlock()

	if err := replica.StartTailing(); err != nil {
		t.Fatalf("StartTailing: %v", err)
	}
	// Idempotent second StartTailing.
	if err := replica.StartTailing(); err != nil {
		t.Fatalf("second StartTailing: %v", err)
	}

	stopWorkers := make(chan struct{})
	var wg sync.WaitGroup

	// Concurrent writer directly into l1.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 40; i++ {
			_, _ = l1.Append(ctx, replication.CommandEnvelope{
				Watermark:      replication.Watermark{PartitionID: "p-lock", Epoch: 1},
				IdempotencyKey: fmt.Sprintf("w-%d", i),
				Payload:        []byte(fmt.Sprintf("val-%d", i)),
			})
			time.Sleep(time.Millisecond)
		}
	}()

	// Concurrent readers across all 3 consistency levels.
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			modes := []virtuallog.ReadConsistency{
				virtuallog.ReadEventual,
				virtuallog.ReadSession,
				virtuallog.ReadLinearizable,
			}
			for {
				select {
				case <-stopWorkers:
					return
				default:
				}
				mode := modes[id%len(modes)]
				_ = replica.Read(ctx, virtuallog.ReadOptions{Consistency: mode}, func(db *treedb.DB) error {
					_, _ = db.Get([]byte("k/w-0"))
					return nil
				})
				time.Sleep(time.Millisecond)
			}
		}(r)
	}

	time.Sleep(50 * time.Millisecond)
	close(stopWorkers)

	// Close while background tailing is actively running -> must not deadlock.
	closeDone := make(chan error, 1)
	go func() {
		closeDone <- replica.Close()
	}()
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("replica.Close: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("replica.Close deadlocked with active background tailer")
	}
	wg.Wait()
}

func TestReplica_PromoteToPrimarySealsBeforeDrainZeroSnapshotAndFollowEpoch(t *testing.T) {
	ctx := context.Background()
	backend := newCountingBackend()
	const (
		partID = "p-promote"
		prefix = "cluster/p-promote"
	)

	l1 := newInstrumentedLoglet(virtuallog.TierHotSafekeeper, partID, 1)
	primary, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: partID,
		OwnerID:     "primary-1",
		DBDir:       filepath.Join(t.TempDir(), "primary"),
		Backend:     backend,
		Prefix:      prefix,
		Loglet:      l1,
		ApplyFunc:   kvApplyFunc,
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost: %v", err)
	}
	defer func() { _ = primary.CloseLocalOnly() }()

	if _, err := primary.Propose(ctx, "k1", []byte("v1"), nil); err != nil {
		t.Fatalf("Propose k1: %v", err)
	}
	_, etag1, err := primary.CheckpointCut(ctx)
	if err != nil || etag1 == "" {
		t.Fatalf("CheckpointCut: etag=%q err=%v", etag1, err)
	}

	// Open two replicas from snapshot + tailing Epoch 1.
	standby1, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: partID,
		OwnerID:     "standby-1",
		DBDir:       filepath.Join(t.TempDir(), "standby1"),
		Backend:     backend,
		Prefix:      prefix,
		Loglet:      l1,
		ApplyFunc:   kvApplyFunc,
	}, virtuallog.ReplicaOptions{
		PollInterval:     3 * time.Millisecond,
		AutoStartTailing: true,
	})
	if err != nil {
		t.Fatalf("OpenReplicaHost standby1: %v", err)
	}
	defer func() { _ = standby1.CloseLocalOnly() }()

	standby2, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: partID,
		OwnerID:     "standby-2",
		DBDir:       filepath.Join(t.TempDir(), "standby2"),
		Backend:     backend,
		Prefix:      prefix,
		Loglet:      l1,
		ApplyFunc:   kvApplyFunc,
	}, virtuallog.ReplicaOptions{
		PollInterval:     3 * time.Millisecond,
		AutoStartTailing: true,
	})
	if err != nil {
		t.Fatalf("OpenReplicaHost standby2: %v", err)
	}
	defer func() { _ = standby2.CloseLocalOnly() }()

	// Commit k2 and k3 after snapshot cut (WAL-only tail).
	if _, err := primary.Propose(ctx, "k2", []byte("v2"), nil); err != nil {
		t.Fatalf("Propose k2: %v", err)
	}
	if _, err := primary.Propose(ctx, "k3", []byte("v3"), nil); err != nil {
		t.Fatalf("Propose k3: %v", err)
	}

	// PromoteToPrimary rejects stale epoch (<= 1) with ErrStaleEpoch and keeps RoleFollower.
	staleLoglet := newStubLoglet(virtuallog.TierHotSafekeeper, partID, 1)
	if err := standby1.PromoteToPrimary(ctx, staleLoglet); !errors.Is(err, virtuallog.ErrStaleEpoch) {
		t.Fatalf("PromoteToPrimary stale epoch: got %v, want ErrStaleEpoch", err)
	}
	if standby1.Role() != virtuallog.RoleFollower {
		t.Fatalf("standby1 role changed after failed PromoteToPrimary: %q", standby1.Role())
	}

	// FollowEpoch also rejects stale epoch with ErrStaleEpoch.
	if err := standby2.FollowEpoch(ctx, staleLoglet); !errors.Is(err, virtuallog.ErrStaleEpoch) {
		t.Fatalf("FollowEpoch stale epoch: got %v, want ErrStaleEpoch", err)
	}

	// Commit k4 directly to l1 right before promotion to verify Seal -> Drain captures it.
	if _, err := primary.Propose(ctx, "k4", []byte("v4"), nil); err != nil {
		t.Fatalf("Propose k4: %v", err)
	}
	// Reset backend read counter and loglet event log right before PromoteToPrimary.
	l1.hookMu.Lock()
	l1.events = nil
	l1.hookMu.Unlock()
	readsBeforePromote := backend.readCalls.Load()

	l2 := newStubLoglet(virtuallog.TierHotSafekeeper, partID, 2)
	if err := standby1.PromoteToPrimary(ctx, l2); err != nil {
		t.Fatalf("PromoteToPrimary epoch 2: %v", err)
	}
	readsAfterPromote := backend.readCalls.Load()
	if readsAfterPromote != readsBeforePromote {
		t.Fatalf("PromoteToPrimary performed %d object-store reads, want 0 (zero snapshot download)", readsAfterPromote-readsBeforePromote)
	}

	// Verify Seal happened BEFORE Watermark/ReadRange during promotion.
	events := l1.Events()
	sealIdx := -1
	for i, ev := range events {
		if ev == "seal" {
			sealIdx = i
			break
		}
	}
	if sealIdx < 0 {
		t.Fatalf("expected PromoteToPrimary to call oldLoglet.Seal, events=%v", events)
	}
	wmAfterSeal := false
	for i := sealIdx + 1; i < len(events); i++ {
		if events[i] == "watermark" {
			wmAfterSeal = true
			break
		}
	}
	if !wmAfterSeal {
		t.Fatalf("expected Watermark/drain after Seal, events=%v", events)
	}

	// Late append on old epoch 1 MUST fail with ErrEpochSealed.
	if _, err := l1.Append(ctx, replication.CommandEnvelope{
		Watermark:      replication.Watermark{PartitionID: partID, Epoch: 1},
		IdempotencyKey: "late-e1",
		Payload:        []byte("BAD"),
	}); !errors.Is(err, virtuallog.ErrEpochSealed) {
		t.Fatalf("expected oldLoglet to be sealed after PromoteToPrimary, got %v", err)
	}

	if standby1.Role() != virtuallog.RolePrimary {
		t.Fatalf("standby1 Role() = %q, want RolePrimary", standby1.Role())
	}
	if standby1.CurrentETag() != etag1 {
		t.Fatalf("standby1 CurrentETag() = %q, want %q", standby1.CurrentETag(), etag1)
	}

	// Newly promoted primary writes k5 in Epoch 2 immediately.
	res5, err := standby1.Propose(ctx, "k5", []byte("v5"), nil)
	if err != nil {
		t.Fatalf("standby1 Propose k5 in epoch 2: %v", err)
	}
	if res5.Watermark.Epoch != 2 {
		t.Fatalf("k5 watermark epoch = %d, want 2", res5.Watermark.Epoch)
	}

	// Standby 2 transitions smoothly via FollowEpoch(ctx, l2) while staying RoleFollower.
	if err := standby2.FollowEpoch(ctx, l2); err != nil {
		t.Fatalf("standby2 FollowEpoch(l2): %v", err)
	}
	if standby2.Role() != virtuallog.RoleFollower {
		t.Fatalf("standby2 Role() = %q, want RoleFollower", standby2.Role())
	}
	if standby2.VirtualLog().Epoch() != 2 {
		t.Fatalf("standby2 Epoch() = %d, want 2", standby2.VirtualLog().Epoch())
	}

	// Write k6 in Epoch 2 and verify standby2's restarted background tailer replicates it!
	res6, err := standby1.Propose(ctx, "k6", []byte("v6"), nil)
	if err != nil {
		t.Fatalf("standby1 Propose k6 in epoch 2: %v", err)
	}

	readCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := standby2.Read(readCtx, virtuallog.ReadOptions{
		Consistency: virtuallog.ReadSession,
		MinEpoch:    2,
		MinIndex:    res6.Watermark.Index,
	}, func(db *treedb.DB) error {
		for _, k := range []string{"k1", "k2", "k3", "k4", "k5", "k6"} {
			got, err := db.Get([]byte("k/" + k))
			if err != nil {
				return fmt.Errorf("missing key %s: %w", k, err)
			}
			want := "v" + k[1:]
			if string(got) != want {
				return fmt.Errorf("key %s = %q, want %q", k, string(got), want)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("standby2 ReadSession after FollowEpoch: %v", err)
	}
}

func TestReplica_PromoteToPrimaryHandlesAlreadySealedIdempotently(t *testing.T) {
	ctx := context.Background()
	l1 := newInstrumentedLoglet(virtuallog.TierHotSafekeeper, "p-idem-seal", 1)
	if _, err := l1.Append(ctx, replication.CommandEnvelope{
		Watermark:      replication.Watermark{PartitionID: "p-idem-seal", Epoch: 1},
		IdempotencyKey: "k1",
		Payload:        []byte("v1"),
	}); err != nil {
		t.Fatalf("Append k1: %v", err)
	}

	replica, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            "p-idem-seal",
		OwnerID:                "standby",
		DBDir:                  filepath.Join(t.TempDir(), "standby"),
		AllowNoSnapshotBackend: true,
		Loglet:                 l1,
		ApplyFunc:              kvApplyFunc,
	}, virtuallog.ReplicaOptions{AutoStartTailing: false})
	if err != nil {
		t.Fatalf("OpenReplicaHost: %v", err)
	}
	defer func() { _ = replica.CloseLocalOnly() }()

	// Append k2, then configure Seal() to return ErrEpochSealed (simulating
	// an already-sealed epoch from a prior attempt or external fence).
	if _, err := l1.Append(ctx, replication.CommandEnvelope{
		Watermark:      replication.Watermark{PartitionID: "p-idem-seal", Epoch: 1},
		IdempotencyKey: "k2",
		Payload:        []byte("v2"),
	}); err != nil {
		t.Fatalf("Append k2: %v", err)
	}
	l1.hookMu.Lock()
	l1.sealErrAlreadyDone = true
	l1.hookMu.Unlock()

	l2 := newStubLoglet(virtuallog.TierHotSafekeeper, "p-idem-seal", 2)
	if err := replica.PromoteToPrimary(ctx, l2); err != nil {
		t.Fatalf("PromoteToPrimary with ErrEpochSealed from Seal(): %v", err)
	}
	if replica.Role() != virtuallog.RolePrimary {
		t.Fatalf("Role() = %q, want RolePrimary", replica.Role())
	}
	if err := replica.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(db *treedb.DB) error {
		got, err := db.Get([]byte("k/k2"))
		if err != nil {
			return err
		}
		if string(got) != "v2" {
			return fmt.Errorf("got %q, want v2", string(got))
		}
		return nil
	}); err != nil {
		t.Fatalf("verify drained k2 after idempotent seal: %v", err)
	}
}

func TestPartitionHost_AllowNoSnapshotBackendValidationAndFailClosed(t *testing.T) {
	ctx := context.Background()
	dbDir := filepath.Join(t.TempDir(), "local-db")

	// Without AllowNoSnapshotBackend, nil Backend fails closed with ErrInvalidConfig.
	l1 := newStubLoglet(virtuallog.TierHotSafekeeper, "p-local", 2)
	if _, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: "p-local",
		OwnerID:     "owner-1",
		DBDir:       dbDir,
		Backend:     nil,
		Loglet:      l1,
		ApplyFunc:   kvApplyFunc,
	}); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig when Backend==nil without AllowNoSnapshotBackend, got %v", err)
	}

	// With AllowNoSnapshotBackend: true, opens cleanly with empty ETag.
	host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            "p-local",
		OwnerID:                "owner-1",
		DBDir:                  dbDir,
		Backend:                nil,
		AllowNoSnapshotBackend: true,
		Loglet:                 l1,
		ApplyFunc:              kvApplyFunc,
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost no-S3: %v", err)
	}
	if host.CurrentETag() != "" {
		t.Fatalf("CurrentETag() = %q, want empty", host.CurrentETag())
	}

	if _, err := host.Propose(ctx, "k1", []byte("v1"), nil); err != nil {
		t.Fatalf("Propose on no-S3 host: %v", err)
	}

	// CheckpointCut, Promote, Demote, SwitchLoglet MUST fail closed with ErrInvalidConfig.
	if _, _, err := host.CheckpointCut(ctx); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("CheckpointCut on no-S3 host: got %v, want ErrInvalidConfig", err)
	}
	noopFactory := func(_ context.Context, nextEpoch uint64) (virtuallog.Loglet, error) {
		return newStubLoglet(virtuallog.TierColdS3CAS, "p-local", nextEpoch), nil
	}
	if _, err := host.Demote(ctx, noopFactory); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("Demote on no-S3 host: got %v, want ErrInvalidConfig", err)
	}
	if _, err := host.SwitchLoglet(ctx, noopFactory); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("SwitchLoglet on no-S3 host: got %v, want ErrInvalidConfig", err)
	}
	if _, err := host.Promote(ctx, noopFactory); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("Promote on no-S3 host: got %v, want ErrInvalidConfig", err)
	}

	if err := host.CloseLocalOnly(); err != nil {
		t.Fatalf("CloseLocalOnly: %v", err)
	}

	// Reopen with stale Loglet epoch (1 < persisted epoch 2) -> ErrStaleEpoch!
	staleL := newStubLoglet(virtuallog.TierHotSafekeeper, "p-local", 1)
	if _, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            "p-local",
		OwnerID:                "owner-2",
		DBDir:                  dbDir,
		AllowNoSnapshotBackend: true,
		Loglet:                 staleL,
		ApplyFunc:              kvApplyFunc,
	}); !errors.Is(err, virtuallog.ErrStaleEpoch) {
		t.Fatalf("reopen with stale epoch: got %v, want ErrStaleEpoch", err)
	}

	// Reopen with mismatched PartitionID -> ErrInvalidConfig!
	wrongPartL := newStubLoglet(virtuallog.TierHotSafekeeper, "p-other", 2)
	if _, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            "p-other",
		OwnerID:                "owner-2",
		DBDir:                  dbDir,
		AllowNoSnapshotBackend: true,
		Loglet:                 wrongPartL,
		ApplyFunc:              kvApplyFunc,
	}); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("reopen with wrong PartitionID: got %v, want ErrInvalidConfig", err)
	}

	// Reopen with matching PartitionID and epoch >= 2 succeeds and preserves local data.
	l3 := newStubLoglet(virtuallog.TierHotSafekeeper, "p-local", 3)
	reopened, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            "p-local",
		OwnerID:                "owner-3",
		DBDir:                  dbDir,
		AllowNoSnapshotBackend: true,
		Loglet:                 l3,
		ApplyFunc:              kvApplyFunc,
	})
	if err != nil {
		t.Fatalf("reopen valid no-S3 host: %v", err)
	}
	defer func() { _ = reopened.Close() }()

	if err := reopened.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(db *treedb.DB) error {
		got, err := db.Get([]byte("k/k1"))
		if err != nil {
			return err
		}
		if string(got) != "v1" {
			return fmt.Errorf("got %q, want v1", string(got))
		}
		return nil
	}); err != nil {
		t.Fatalf("read after valid no-S3 reopen: %v", err)
	}
}

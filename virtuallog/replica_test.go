package virtuallog_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/objstore"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/virtuallog"
)

// PartitionID implements virtuallog.PartitionIDProvider on stubLoglet.
func (s *stubLoglet) PartitionID() string {
	return s.partID
}

// LinearizableWatermark implements virtuallog.LinearizableWatermarkReader on
// stubLoglet, failing closed with ErrEpochSealed or ErrClosed when fenced.
func (s *stubLoglet) LinearizableWatermark(ctx context.Context) (replication.Watermark, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return replication.Watermark{}, err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sealed {
		return replication.Watermark{}, virtuallog.ErrEpochSealed
	}
	if s.closed {
		return replication.Watermark{}, virtuallog.ErrClosed
	}
	return replication.Watermark{
		PartitionID: s.partID,
		Epoch:       s.epoch,
		Term:        1,
		Index:       uint64(len(s.records)),
	}, nil
}

// plainLoglet intentionally implements only virtuallog.Loglet (not
// LinearizableWatermarkReader) to verify ReadLinearizable fails closed.
type plainLoglet struct {
	inner virtuallog.Loglet
}

func (p *plainLoglet) Tier() virtuallog.Tier { return p.inner.Tier() }
func (p *plainLoglet) Epoch() uint64         { return p.inner.Epoch() }
func (p *plainLoglet) Append(ctx context.Context, env replication.CommandEnvelope) (replication.Watermark, error) {
	return p.inner.Append(ctx, env)
}
func (p *plainLoglet) ReadRange(ctx context.Context, fromIndex uint64, limit int) ([]virtuallog.Record, error) {
	return p.inner.ReadRange(ctx, fromIndex, limit)
}
func (p *plainLoglet) Seal(ctx context.Context) (uint64, error) { return p.inner.Seal(ctx) }
func (p *plainLoglet) Watermark(ctx context.Context) (replication.Watermark, error) {
	return p.inner.Watermark(ctx)
}
func (p *plainLoglet) Close() error { return p.inner.Close() }

// instrumentedLoglet wraps stubLoglet to record call ordering (e.g., Seal
// before Drain), optionally return ErrEpochSealed from Seal, or block
// Watermark/ReadRange/Seal calls for deadlock-freedom and race tests.
type instrumentedLoglet struct {
	*stubLoglet

	hookMu             sync.Mutex
	events             []string
	sealErrAlreadyDone bool
	onSeal             func(ctx context.Context) error
	onWatermark        func(ctx context.Context) error
	onReadRange        func(ctx context.Context) error
	truncateReadRange  int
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
	fn := l.onSeal
	returnErr := l.sealErrAlreadyDone
	l.hookMu.Unlock()
	if fn != nil {
		if err := fn(ctx); err != nil {
			return 0, err
		}
	}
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

func (l *instrumentedLoglet) LinearizableWatermark(ctx context.Context) (replication.Watermark, error) {
	l.recordEvent("linearizable_watermark")
	l.hookMu.Lock()
	fn := l.onWatermark
	l.hookMu.Unlock()
	if fn != nil {
		if err := fn(ctx); err != nil {
			return replication.Watermark{}, err
		}
	}
	return l.stubLoglet.LinearizableWatermark(ctx)
}

func (l *instrumentedLoglet) ReadRange(ctx context.Context, fromIndex uint64, limit int) ([]virtuallog.Record, error) {
	l.recordEvent("readrange")
	l.hookMu.Lock()
	fn := l.onReadRange
	trunc := l.truncateReadRange
	l.hookMu.Unlock()
	if fn != nil {
		if err := fn(ctx); err != nil {
			return nil, err
		}
	}
	recs, err := l.stubLoglet.ReadRange(ctx, fromIndex, limit)
	if err != nil {
		return nil, err
	}
	if trunc > 0 {
		var filtered []virtuallog.Record
		for _, r := range recs {
			if r.Watermark.Index <= uint64(trunc) {
				filtered = append(filtered, r)
			}
		}
		return filtered, nil
	}
	return recs, nil
}

// countingBackend wraps objstore.MemoryBackend and separately counts
// manifest.json pointer reads vs snapshot archive/object downloads so tests
// can verify PromoteToPrimary performs zero snapshot downloads (at most 1
// lightweight manifest pointer ETag refresh).
type countingBackend struct {
	*objstore.MemoryBackend
	manifestReads       atomic.Int64
	snapshotObjectReads atomic.Int64
}

func newCountingBackend() *countingBackend {
	return &countingBackend{MemoryBackend: objstore.NewMemoryBackend()}
}

func (c *countingBackend) countRead(key string) {
	if strings.HasSuffix(key, "/"+objstore.DefaultManifestFileName) || key == objstore.DefaultManifestFileName {
		c.manifestReads.Add(1)
	} else {
		c.snapshotObjectReads.Add(1)
	}
}

func (c *countingBackend) Get(ctx context.Context, key string) ([]byte, error) {
	c.countRead(key)
	return c.MemoryBackend.Get(ctx, key)
}

func (c *countingBackend) GetWithETag(ctx context.Context, key string) ([]byte, string, error) {
	c.countRead(key)
	return c.MemoryBackend.GetWithETag(ctx, key)
}

func (c *countingBackend) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	c.countRead(key)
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
	// Reset backend read counters and loglet event log right before PromoteToPrimary.
	l1.hookMu.Lock()
	l1.events = nil
	l1.hookMu.Unlock()
	objReadsBeforePromote := backend.snapshotObjectReads.Load()
	manifestReadsBeforePromote := backend.manifestReads.Load()

	l2 := newStubLoglet(virtuallog.TierHotSafekeeper, partID, 2)
	if err := standby1.PromoteToPrimary(ctx, l2); err != nil {
		t.Fatalf("PromoteToPrimary epoch 2: %v", err)
	}
	if delta := backend.snapshotObjectReads.Load() - objReadsBeforePromote; delta != 0 {
		t.Fatalf("PromoteToPrimary downloaded %d snapshot archive/data objects, want 0", delta)
	}
	if delta := backend.manifestReads.Load() - manifestReadsBeforePromote; delta > 1 {
		t.Fatalf("PromoteToPrimary performed %d manifest.json reads, want <= 1", delta)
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

func TestReplica_ReadLinearizableFencesSealedAndUnsupportedLoglet(t *testing.T) {
	ctx := context.Background()

	// 1. Remote seal of active epoch MUST fail closed on ReadLinearizable with ErrEpochSealed.
	l1 := newStubLoglet(virtuallog.TierHotSafekeeper, "p-fence-read", 1)
	if _, err := l1.Append(ctx, replication.CommandEnvelope{
		Watermark:      replication.Watermark{PartitionID: "p-fence-read", Epoch: 1},
		IdempotencyKey: "k1",
		Payload:        []byte("v1"),
	}); err != nil {
		t.Fatalf("Append k1: %v", err)
	}

	replica, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            "p-fence-read",
		OwnerID:                "replica-1",
		DBDir:                  filepath.Join(t.TempDir(), "replica-1"),
		AllowNoSnapshotBackend: true,
		Loglet:                 l1,
		ApplyFunc:              kvApplyFunc,
	}, virtuallog.ReplicaOptions{AutoStartTailing: false})
	if err != nil {
		t.Fatalf("OpenReplicaHost: %v", err)
	}
	defer func() { _ = replica.CloseLocalOnly() }()

	if _, err := l1.Seal(ctx); err != nil {
		t.Fatalf("l1.Seal: %v", err)
	}
	if err := replica.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}, func(_ *treedb.DB) error {
		return nil
	}); !errors.Is(err, virtuallog.ErrEpochSealed) {
		t.Fatalf("ReadLinearizable on remotely sealed epoch: got %v, want ErrEpochSealed", err)
	}

	// ReadEventual still succeeds locally after epoch is sealed.
	if err := replica.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(db *treedb.DB) error {
		got, err := db.Get([]byte("k/k1"))
		if err != nil {
			return err
		}
		if string(got) != "v1" {
			return fmt.Errorf("got %q, want v1", string(got))
		}
		return nil
	}); err != nil {
		t.Fatalf("ReadEventual on sealed epoch: %v", err)
	}

	// 2. Locally sealed VirtualLog descriptor fails closed immediately with ErrEpochSealed.
	l2 := newStubLoglet(virtuallog.TierHotSafekeeper, "p-fence-read-local", 1)
	host2, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            "p-fence-read-local",
		OwnerID:                "primary-local",
		DBDir:                  filepath.Join(t.TempDir(), "primary-local"),
		AllowNoSnapshotBackend: true,
		Loglet:                 l2,
		ApplyFunc:              kvApplyFunc,
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost host2: %v", err)
	}
	defer func() { _ = host2.CloseLocalOnly() }()

	if _, err := host2.VirtualLog().Seal(ctx); err != nil {
		t.Fatalf("VirtualLog.Seal: %v", err)
	}
	if err := host2.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}, func(_ *treedb.DB) error {
		return nil
	}); !errors.Is(err, virtuallog.ErrEpochSealed) {
		t.Fatalf("ReadLinearizable on locally sealed descriptor: got %v, want ErrEpochSealed", err)
	}

	// 3. Loglet without LinearizableWatermarkReader fails closed with ErrFenced + ErrUnsupported.
	plain := &plainLoglet{inner: newStubLoglet(virtuallog.TierHotSafekeeper, "p-plain", 1)}
	hostPlain, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            "p-plain",
		OwnerID:                "replica-plain",
		DBDir:                  filepath.Join(t.TempDir(), "replica-plain"),
		AllowNoSnapshotBackend: true,
		Loglet:                 plain,
		ApplyFunc:              kvApplyFunc,
	}, virtuallog.ReplicaOptions{AutoStartTailing: false})
	if err != nil {
		t.Fatalf("OpenReplicaHost plain: %v", err)
	}
	defer func() { _ = hostPlain.CloseLocalOnly() }()

	err = hostPlain.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}, func(_ *treedb.DB) error {
		return nil
	})
	if !errors.Is(err, virtuallog.ErrFenced) || !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("ReadLinearizable on plain Loglet: got %v, want ErrFenced + ErrUnsupported", err)
	}
}

func TestReplica_ConcurrentFollowEpochAndPromoteToPrimaryNeverSkipsEpoch(t *testing.T) {
	ctx := context.Background()

	// Subcase A: FollowEpoch(epoch 2) enters first and pauses in l1.Watermark
	// while PromoteToPrimary(epoch 3) starts concurrently. transitionMu MUST
	// serialize them so PromoteToPrimary seals and drains epoch 2 (never skipping
	// epoch 2's committed writes!).
	t.Run("FollowEpochFirstThenPromoteSealsAndDrainsEpoch2", func(t *testing.T) {
		l1 := newInstrumentedLoglet(virtuallog.TierHotSafekeeper, "p-race-a", 1)
		if _, err := l1.Append(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: "p-race-a", Epoch: 1},
			IdempotencyKey: "k-e1",
			Payload:        []byte("v-e1"),
		}); err != nil {
			t.Fatalf("Append e1: %v", err)
		}

		l2 := newInstrumentedLoglet(virtuallog.TierHotSafekeeper, "p-race-a", 2)
		if _, err := l2.Append(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: "p-race-a", Epoch: 2},
			IdempotencyKey: "k-e2",
			Payload:        []byte("v-e2"),
		}); err != nil {
			t.Fatalf("Append e2: %v", err)
		}
		l3 := newStubLoglet(virtuallog.TierHotSafekeeper, "p-race-a", 3)

		replica, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID:            "p-race-a",
			OwnerID:                "replica-a",
			DBDir:                  filepath.Join(t.TempDir(), "replica-a"),
			AllowNoSnapshotBackend: true,
			Loglet:                 l1,
			ApplyFunc:              kvApplyFunc,
		}, virtuallog.ReplicaOptions{AutoStartTailing: false})
		if err != nil {
			t.Fatalf("OpenReplicaHost: %v", err)
		}
		defer func() { _ = replica.CloseLocalOnly() }()

		// Seal l1 first (FollowEpoch requires the old epoch to be sealed).
		if _, err := l1.Seal(ctx); err != nil {
			t.Fatalf("l1.Seal: %v", err)
		}

		followEntered := make(chan struct{})
		followRelease := make(chan struct{})
		var enteredOnce sync.Once
		l1.hookMu.Lock()
		l1.onWatermark = func(rctx context.Context) error {
			enteredOnce.Do(func() {
				close(followEntered)
			})
			select {
			case <-followRelease:
				return nil
			case <-rctx.Done():
				return rctx.Err()
			}
		}
		l1.hookMu.Unlock()

		followErrCh := make(chan error, 1)
		go func() {
			followErrCh <- replica.FollowEpoch(ctx, l2)
		}()

		select {
		case <-followEntered:
		case <-time.After(2 * time.Second):
			t.Fatalf("FollowEpoch did not enter l1.Watermark")
		}

		// Launch PromoteToPrimary(epoch 3) concurrently while FollowEpoch(epoch 2) is in flight.
		promoteErrCh := make(chan error, 1)
		go func() {
			promoteErrCh <- replica.PromoteToPrimary(ctx, l3)
		}()

		// Give PromoteToPrimary time to contend on transitionMu, then commit one
		// more write to l2 and release FollowEpoch.
		time.Sleep(20 * time.Millisecond)
		if _, err := l2.Append(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: "p-race-a", Epoch: 2},
			IdempotencyKey: "k-e2-late",
			Payload:        []byte("v-e2-late"),
		}); err != nil {
			t.Fatalf("Append e2 late: %v", err)
		}
		close(followRelease)

		if err := <-followErrCh; err != nil {
			t.Fatalf("FollowEpoch(l2): %v", err)
		}
		if err := <-promoteErrCh; err != nil {
			t.Fatalf("PromoteToPrimary(l3): %v", err)
		}

		// Verify epoch 2 was sealed (NOT skipped!) and all epoch 2 writes are present.
		if _, err := l2.Append(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: "p-race-a", Epoch: 2},
			IdempotencyKey: "k-e2-after-promote",
			Payload:        []byte("BAD"),
		}); !errors.Is(err, virtuallog.ErrEpochSealed) {
			t.Fatalf("expected epoch 2 loglet to be sealed by PromoteToPrimary, got %v", err)
		}
		if replica.Role() != virtuallog.RolePrimary || replica.VirtualLog().Epoch() != 3 {
			t.Fatalf("unexpected post-promote state: role=%q epoch=%d", replica.Role(), replica.VirtualLog().Epoch())
		}
		if err := replica.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(db *treedb.DB) error {
			for k, want := range map[string]string{
				"k/k-e1":      "v-e1",
				"k/k-e2":      "v-e2",
				"k/k-e2-late": "v-e2-late",
			} {
				got, err := db.Get([]byte(k))
				if err != nil {
					return err
				}
				if string(got) != want {
					return fmt.Errorf("%s = %q, want %q", k, string(got), want)
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("verify epoch 1+2 data after serialized FollowEpoch+PromoteToPrimary: %v", err)
		}
	})

	// Subcase B: PromoteToPrimary(epoch 2) enters first and pauses in l1.Seal
	// while FollowEpoch(epoch 2) starts concurrently. FollowEpoch MUST serialize
	// behind PromoteToPrimary and fail cleanly once host is RolePrimary at epoch 2.
	t.Run("PromoteFirstSerializesFollowEpoch", func(t *testing.T) {
		l1 := newInstrumentedLoglet(virtuallog.TierHotSafekeeper, "p-race-b", 1)
		l2 := newStubLoglet(virtuallog.TierHotSafekeeper, "p-race-b", 2)
		l2Follow := newStubLoglet(virtuallog.TierHotSafekeeper, "p-race-b", 2)

		replica, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID:            "p-race-b",
			OwnerID:                "replica-b",
			DBDir:                  filepath.Join(t.TempDir(), "replica-b"),
			AllowNoSnapshotBackend: true,
			Loglet:                 l1,
			ApplyFunc:              kvApplyFunc,
		}, virtuallog.ReplicaOptions{AutoStartTailing: false})
		if err != nil {
			t.Fatalf("OpenReplicaHost: %v", err)
		}
		defer func() { _ = replica.CloseLocalOnly() }()

		sealEntered := make(chan struct{})
		sealRelease := make(chan struct{})
		l1.hookMu.Lock()
		l1.onSeal = func(rctx context.Context) error {
			close(sealEntered)
			select {
			case <-sealRelease:
				return nil
			case <-rctx.Done():
				return rctx.Err()
			}
		}
		l1.hookMu.Unlock()

		promoteErrCh := make(chan error, 1)
		go func() {
			promoteErrCh <- replica.PromoteToPrimary(ctx, l2)
		}()

		select {
		case <-sealEntered:
		case <-time.After(2 * time.Second):
			t.Fatalf("PromoteToPrimary did not enter l1.Seal")
		}

		followErrCh := make(chan error, 1)
		go func() {
			followErrCh <- replica.FollowEpoch(ctx, l2Follow)
		}()

		time.Sleep(20 * time.Millisecond)
		close(sealRelease)

		if err := <-promoteErrCh; err != nil {
			t.Fatalf("PromoteToPrimary(l2): %v", err)
		}
		if err := <-followErrCh; !errors.Is(err, virtuallog.ErrInvalidConfig) || !strings.Contains(err.Error(), "RoleFollower") {
			t.Fatalf("expected FollowEpoch after PromoteToPrimary to fail with RoleFollower rejection, got %v", err)
		}
		if replica.Role() != virtuallog.RolePrimary || replica.VirtualLog().Epoch() != 2 {
			t.Fatalf("unexpected state: role=%q epoch=%d", replica.Role(), replica.VirtualLog().Epoch())
		}
	})

	// Subcase C (defense-in-depth): If h.VirtualLog() is advanced out-of-band
	// while PromoteToPrimary is draining oldLoglet, PromoteToPrimary MUST fail
	// closed with ErrFenced instead of publishing nextEpochLoglet.
	t.Run("PromoteFailsClosedWithErrFencedIfActiveLogletMutated", func(t *testing.T) {
		l1 := newInstrumentedLoglet(virtuallog.TierHotSafekeeper, "p-race-c", 1)
		l2OutOfBand := newStubLoglet(virtuallog.TierHotSafekeeper, "p-race-c", 2)
		l2Promote := newStubLoglet(virtuallog.TierHotSafekeeper, "p-race-c", 2)

		replica, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID:            "p-race-c",
			OwnerID:                "replica-c",
			DBDir:                  filepath.Join(t.TempDir(), "replica-c"),
			AllowNoSnapshotBackend: true,
			Loglet:                 l1,
			ApplyFunc:              kvApplyFunc,
		}, virtuallog.ReplicaOptions{AutoStartTailing: false})
		if err != nil {
			t.Fatalf("OpenReplicaHost: %v", err)
		}
		defer func() { _ = replica.CloseLocalOnly() }()

		var triggered atomic.Bool
		l1.hookMu.Lock()
		l1.onWatermark = func(rctx context.Context) error {
			// Advance the underlying VirtualLog to l2OutOfBand out-of-band right after l1.Seal!
			if triggered.CompareAndSwap(false, true) {
				_, herr := replica.VirtualLog().Handoff(rctx, func(_ context.Context, _ uint64) (virtuallog.Loglet, error) {
					return l2OutOfBand, nil
				}, nil)
				return herr
			}
			return nil
		}
		l1.hookMu.Unlock()

		err = replica.PromoteToPrimary(ctx, l2Promote)
		if !errors.Is(err, virtuallog.ErrFenced) {
			t.Fatalf("expected ErrFenced when active loglet changed mid-promotion, got %v", err)
		}
		if replica.Role() != virtuallog.RoleFollower {
			t.Fatalf("Role() = %q, want RoleFollower after fenced PromoteToPrimary", replica.Role())
		}
	})
}

func TestReplica_VirtualLogSafeInsideProposeApplyCallback(t *testing.T) {
	ctx := context.Background()
	l1 := newStubLoglet(virtuallog.TierHotSafekeeper, "p-vcb", 1)

	var host *virtuallog.PartitionHost
	var observedEpoch atomic.Uint64
	var err error
	host, err = virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            "p-vcb",
		OwnerID:                "primary",
		DBDir:                  filepath.Join(t.TempDir(), "primary"),
		AllowNoSnapshotBackend: true,
		Loglet:                 l1,
		ApplyFunc: func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
			if host != nil {
				observedEpoch.Store(host.VirtualLog().Epoch())
				_ = host.Role()
				_ = host.CurrentETag()
			}
			return []byte("ok"), batch.Set([]byte("k/"+env.IdempotencyKey), env.Payload)
		},
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost: %v", err)
	}
	defer func() { _ = host.CloseLocalOnly() }()

	done := make(chan error, 1)
	go func() {
		_, perr := host.Propose(ctx, "k1", []byte("v1"), nil)
		done <- perr
	}()
	select {
	case perr := <-done:
		if perr != nil {
			t.Fatalf("Propose: %v", perr)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("Propose deadlocked when ApplyFunc called host.VirtualLog()")
	}
	if observedEpoch.Load() != 1 {
		t.Fatalf("observedEpoch = %d, want 1", observedEpoch.Load())
	}
}

func TestPartitionHost_NoBackendSwitchLogletRejectsBeforeSealingUnappliedTail(t *testing.T) {
	ctx := context.Background()
	l1 := newStubLoglet(virtuallog.TierHotSafekeeper, "p-nobackend-tail", 1)

	host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            "p-nobackend-tail",
		OwnerID:                "primary",
		DBDir:                  filepath.Join(t.TempDir(), "primary"),
		AllowNoSnapshotBackend: true,
		Loglet:                 l1,
		ApplyFunc:              kvApplyFunc,
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost: %v", err)
	}
	defer func() { _ = host.CloseLocalOnly() }()

	// Commit a record directly to l1 so local applied watermark is still 0,
	// while l1's committed watermark is 1.
	if _, err := l1.Append(ctx, replication.CommandEnvelope{
		Watermark:      replication.Watermark{PartitionID: "p-nobackend-tail", Epoch: 1},
		IdempotencyKey: "k1",
		Payload:        []byte("v1"),
	}); err != nil {
		t.Fatalf("Append l1: %v", err)
	}

	_, err = host.SwitchLoglet(ctx, func(_ context.Context, nextEpoch uint64) (virtuallog.Loglet, error) {
		return newStubLoglet(virtuallog.TierHotSafekeeper, "p-nobackend-tail", nextEpoch), nil
	})
	if !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("SwitchLoglet with unapplied tail on no-backend host: got %v, want ErrInvalidConfig", err)
	}

	// Active loglet l1 MUST NOT have been sealed before failing!
	if _, err := l1.Append(ctx, replication.CommandEnvelope{
		Watermark:      replication.Watermark{PartitionID: "p-nobackend-tail", Epoch: 1},
		IdempotencyKey: "k2",
		Payload:        []byte("v2"),
	}); err != nil {
		t.Fatalf("expected l1 to remain unsealed after rejected SwitchLoglet, got %v", err)
	}
}

func TestReplica_OnTailErrorAsyncCallbacksNeverDeadlock(t *testing.T) {
	ctx := context.Background()
	injectedErr := errors.New("transient tail read error")

	for _, tc := range []struct {
		name      string
		callClose bool
	}{
		{name: "StopTailing", callClose: false},
		{name: "Close", callClose: true},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			l1 := newInstrumentedLoglet(virtuallog.TierHotSafekeeper, "p-tailerr-"+tc.name, 1)

			var replica *virtuallog.PartitionHost
			doneCh := make(chan struct{})
			var once sync.Once
			var err error
			replica, err = virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
				PartitionID:            "p-tailerr-" + tc.name,
				OwnerID:                "replica",
				DBDir:                  filepath.Join(t.TempDir(), "replica"),
				AllowNoSnapshotBackend: true,
				Loglet:                 l1,
				ApplyFunc:              kvApplyFunc,
			}, virtuallog.ReplicaOptions{
				PollInterval:     2 * time.Millisecond,
				AutoStartTailing: false,
				OnTailError: func(_ error) {
					once.Do(func() {
						if tc.callClose {
							_ = replica.Close()
						} else {
							replica.StopTailing()
						}
						close(doneCh)
					})
				},
			})
			if err != nil {
				t.Fatalf("OpenReplicaHost: %v", err)
			}
			defer func() { _ = replica.CloseLocalOnly() }()

			l1.hookMu.Lock()
			l1.onReadRange = func(_ context.Context) error { return injectedErr }
			l1.hookMu.Unlock()

			if err := replica.StartTailing(); err != nil {
				t.Fatalf("StartTailing: %v", err)
			}

			select {
			case <-doneCh:
			case <-time.After(3 * time.Second):
				t.Fatalf("OnTailError calling %s deadlocked", tc.name)
			}
		})
	}
}

func TestReplica_ReadConsistentPointInTimeAcrossMultiKeyWrites(t *testing.T) {
	ctx := context.Background()
	l1 := newStubLoglet(virtuallog.TierHotSafekeeper, "p-atomic-read", 1)

	pairApply := func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
		if err := batch.Set([]byte("pair/a"), env.Payload); err != nil {
			return nil, err
		}
		if err := batch.Set([]byte("pair/b"), env.Payload); err != nil {
			return nil, err
		}
		return env.Payload, nil
	}

	host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            "p-atomic-read",
		OwnerID:                "primary",
		DBDir:                  filepath.Join(t.TempDir(), "primary"),
		AllowNoSnapshotBackend: true,
		Loglet:                 l1,
		ApplyFunc:              pairApply,
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost: %v", err)
	}
	defer func() { _ = host.CloseLocalOnly() }()

	stop := make(chan struct{})
	errCh := make(chan error, 4)
	var wg sync.WaitGroup

	for r := 0; r < 3; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if err := host.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(db *treedb.DB) error {
					a, err := db.Get([]byte("pair/a"))
					if err != nil && !errors.Is(err, treedb.ErrKeyNotFound) {
						return err
					}
					b, err := db.Get([]byte("pair/b"))
					if err != nil && !errors.Is(err, treedb.ErrKeyNotFound) {
						return err
					}
					if string(a) != string(b) {
						return fmt.Errorf("torn multi-key read: pair/a=%q != pair/b=%q", string(a), string(b))
					}
					return nil
				}); err != nil {
					select {
					case errCh <- err:
					default:
					}
					return
				}
			}
		}()
	}

	for i := 1; i <= 50; i++ {
		val := fmt.Sprintf("gen-%04d", i)
		if _, err := host.Propose(ctx, fmt.Sprintf("pair-%d", i), []byte(val), nil); err != nil {
			t.Fatalf("Propose %d: %v", i, err)
		}
	}
	close(stop)
	wg.Wait()

	select {
	case rerr := <-errCh:
		t.Fatalf("multi-key read consistency violation: %v", rerr)
	default:
	}
}

func TestReplica_IncompleteOldEpochDrainFailsClosed(t *testing.T) {
	ctx := context.Background()

	for _, isPromote := range []bool{false, true} {
		name := "FollowEpoch"
		if isPromote {
			name = "PromoteToPrimary"
		}
		t.Run(name, func(t *testing.T) {
			l1 := newInstrumentedLoglet(virtuallog.TierHotSafekeeper, "p-trunc-"+name, 1)
			for i := 1; i <= 3; i++ {
				if _, err := l1.Append(ctx, replication.CommandEnvelope{
					Watermark:      replication.Watermark{PartitionID: "p-trunc-" + name, Epoch: 1},
					IdempotencyKey: fmt.Sprintf("k%d", i),
					Payload:        []byte(fmt.Sprintf("v%d", i)),
				}); err != nil {
					t.Fatalf("Append %d: %v", i, err)
				}
			}

			// Simulate a truncated ReadRange returning only index 1 while Watermark reports index 3.
			l1.hookMu.Lock()
			l1.truncateReadRange = 1
			l1.hookMu.Unlock()

			replica, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
				PartitionID:            "p-trunc-" + name,
				OwnerID:                "replica",
				DBDir:                  filepath.Join(t.TempDir(), "replica"),
				AllowNoSnapshotBackend: true,
				Loglet:                 l1,
				ApplyFunc:              kvApplyFunc,
			}, virtuallog.ReplicaOptions{AutoStartTailing: false})
			if err != nil {
				t.Fatalf("OpenReplicaHost: %v", err)
			}
			defer func() { _ = replica.CloseLocalOnly() }()

			l2 := newStubLoglet(virtuallog.TierHotSafekeeper, "p-trunc-"+name, 2)
			if isPromote {
				err = replica.PromoteToPrimary(ctx, l2)
			} else {
				if _, sealErr := l1.Seal(ctx); sealErr != nil {
					t.Fatalf("l1.Seal: %v", sealErr)
				}
				err = replica.FollowEpoch(ctx, l2)
			}
			if err == nil {
				t.Fatalf("expected %s to fail closed on incomplete drain of epoch 1", name)
			}
			if replica.Role() != virtuallog.RoleFollower || replica.VirtualLog().Epoch() != 1 {
				t.Fatalf("host mutated state after incomplete drain: role=%q epoch=%d", replica.Role(), replica.VirtualLog().Epoch())
			}
		})
	}
}

func TestReplica_WrongPartitionSuccessorRejectedBeforeSealAndBadRecordFailsClosed(t *testing.T) {
	ctx := context.Background()
	l1 := newStubLoglet(virtuallog.TierHotSafekeeper, "p-good", 1)

	replica, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            "p-good",
		OwnerID:                "replica",
		DBDir:                  filepath.Join(t.TempDir(), "replica"),
		AllowNoSnapshotBackend: true,
		Loglet:                 l1,
		ApplyFunc:              kvApplyFunc,
	}, virtuallog.ReplicaOptions{AutoStartTailing: false})
	if err != nil {
		t.Fatalf("OpenReplicaHost: %v", err)
	}
	defer func() { _ = replica.CloseLocalOnly() }()

	wrongPartL2 := newStubLoglet(virtuallog.TierHotSafekeeper, "p-other", 2)

	// PromoteToPrimary MUST reject wrong-partition successor BEFORE sealing l1.
	if err := replica.PromoteToPrimary(ctx, wrongPartL2); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("PromoteToPrimary wrong partition: got %v, want ErrInvalidConfig", err)
	}
	if _, err := l1.Append(ctx, replication.CommandEnvelope{
		Watermark:      replication.Watermark{PartitionID: "p-good", Epoch: 1},
		IdempotencyKey: "still-open",
		Payload:        []byte("ok"),
	}); err != nil {
		t.Fatalf("expected l1 to remain unsealed after wrong-partition PromoteToPrimary, got %v", err)
	}

	// FollowEpoch MUST also reject wrong-partition successor with ErrInvalidConfig.
	if err := replica.FollowEpoch(ctx, wrongPartL2); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("FollowEpoch wrong partition: got %v, want ErrInvalidConfig", err)
	}

	// Even when PartitionIDProvider is NOT implemented (plainLoglet), a record
	// belonging to another partition MUST fail closed during catch-up!
	if _, err := l1.Seal(ctx); err != nil {
		t.Fatalf("l1.Seal: %v", err)
	}
	if _, err := wrongPartL2.Append(ctx, replication.CommandEnvelope{
		Watermark:      replication.Watermark{PartitionID: "p-other", Epoch: 2},
		IdempotencyKey: "foreign",
		Payload:        []byte("BAD"),
	}); err != nil {
		t.Fatalf("Append wrongPartL2: %v", err)
	}
	if err := replica.FollowEpoch(ctx, &plainLoglet{inner: wrongPartL2}); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("FollowEpoch plainLoglet with foreign record: got %v, want ErrInvalidConfig", err)
	}
	if replica.VirtualLog().Epoch() != 1 || replica.Role() != virtuallog.RoleFollower {
		t.Fatalf("unexpected state after foreign-record rejection: role=%q epoch=%d", replica.Role(), replica.VirtualLog().Epoch())
	}
}

func TestReplica_RetryUnambiguousAfterSuccessorReadRangeFailure(t *testing.T) {
	ctx := context.Background()
	transientErr := errors.New("transient successor ReadRange error")

	for _, isPromote := range []bool{false, true} {
		name := "FollowEpoch"
		if isPromote {
			name = "PromoteToPrimary"
		}
		t.Run(name, func(t *testing.T) {
			partID := "p-retry-" + name
			l1 := newStubLoglet(virtuallog.TierHotSafekeeper, partID, 1)
			if _, err := l1.Append(ctx, replication.CommandEnvelope{
				Watermark:      replication.Watermark{PartitionID: partID, Epoch: 1},
				IdempotencyKey: "k1",
				Payload:        []byte("v1"),
			}); err != nil {
				t.Fatalf("Append l1: %v", err)
			}

			l2 := newInstrumentedLoglet(virtuallog.TierHotSafekeeper, partID, 2)
			if _, err := l2.Append(ctx, replication.CommandEnvelope{
				Watermark:      replication.Watermark{PartitionID: partID, Epoch: 2},
				IdempotencyKey: "k2",
				Payload:        []byte("v2"),
			}); err != nil {
				t.Fatalf("Append l2: %v", err)
			}

			var failOnce atomic.Bool
			failOnce.Store(true)
			l2.hookMu.Lock()
			l2.onReadRange = func(_ context.Context) error {
				if failOnce.Swap(false) {
					return transientErr
				}
				return nil
			}
			l2.hookMu.Unlock()

			replica, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
				PartitionID:            partID,
				OwnerID:                "replica",
				DBDir:                  filepath.Join(t.TempDir(), "replica"),
				AllowNoSnapshotBackend: true,
				Loglet:                 l1,
				ApplyFunc:              kvApplyFunc,
			}, virtuallog.ReplicaOptions{AutoStartTailing: false})
			if err != nil {
				t.Fatalf("OpenReplicaHost: %v", err)
			}
			defer func() { _ = replica.CloseLocalOnly() }()

			if !isPromote {
				if _, sealErr := l1.Seal(ctx); sealErr != nil {
					t.Fatalf("l1.Seal: %v", sealErr)
				}
			}

			// Attempt 1 fails on transient successor ReadRange error while keeping
			// role=RoleFollower and epoch=1 intact.
			if isPromote {
				err = replica.PromoteToPrimary(ctx, l2)
			} else {
				err = replica.FollowEpoch(ctx, l2)
			}
			if !errors.Is(err, transientErr) {
				t.Fatalf("attempt 1 %s: got %v, want %v", name, err, transientErr)
			}
			if replica.Role() != virtuallog.RoleFollower || replica.VirtualLog().Epoch() != 1 {
				t.Fatalf("attempt 1 mutated state: role=%q epoch=%d", replica.Role(), replica.VirtualLog().Epoch())
			}

			// Attempt 2 retries cleanly and succeeds!
			if isPromote {
				err = replica.PromoteToPrimary(ctx, l2)
			} else {
				err = replica.FollowEpoch(ctx, l2)
			}
			if err != nil {
				t.Fatalf("attempt 2 %s retry failed: %v", name, err)
			}

			wantRole := virtuallog.RoleFollower
			if isPromote {
				wantRole = virtuallog.RolePrimary
			}
			if replica.Role() != wantRole || replica.VirtualLog().Epoch() != 2 {
				t.Fatalf("post-retry state: role=%q epoch=%d, want role=%q epoch=2", replica.Role(), replica.VirtualLog().Epoch(), wantRole)
			}
			if err := replica.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(db *treedb.DB) error {
				got, err := db.Get([]byte("k/k2"))
				if err != nil {
					return err
				}
				if string(got) != "v2" {
					return fmt.Errorf("k/k2 = %q, want v2", string(got))
				}
				return nil
			}); err != nil {
				t.Fatalf("verify k2 after retry: %v", err)
			}
		})
	}
}

func TestReplica_ResumableAfterPartialSuccessorApplyFailure(t *testing.T) {
	ctx := context.Background()
	injectedApplyErr := errors.New("injected transient apply error on record 2")

	for _, isPromote := range []bool{false, true} {
		name := "FollowEpoch"
		if isPromote {
			name = "PromoteToPrimary"
		}
		t.Run(name, func(t *testing.T) {
			partID := "p-partial-" + name
			l1 := newStubLoglet(virtuallog.TierHotSafekeeper, partID, 1)
			if _, err := l1.Append(ctx, replication.CommandEnvelope{
				Watermark:      replication.Watermark{PartitionID: partID, Epoch: 1},
				IdempotencyKey: "k-e1",
				Payload:        []byte("v-e1"),
			}); err != nil {
				t.Fatalf("Append l1: %v", err)
			}

			l2 := newStubLoglet(virtuallog.TierHotSafekeeper, partID, 2)
			for i := 1; i <= 3; i++ {
				if _, err := l2.Append(ctx, replication.CommandEnvelope{
					Watermark:      replication.Watermark{PartitionID: partID, Epoch: 2},
					IdempotencyKey: fmt.Sprintf("k-e2-%d", i),
					Payload:        []byte(fmt.Sprintf("v-e2-%d", i)),
				}); err != nil {
					t.Fatalf("Append l2 %d: %v", i, err)
				}
			}

			var failRecord2Once atomic.Bool
			failRecord2Once.Store(true)
			flakyApply := func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
				if env.IdempotencyKey == "k-e2-2" && failRecord2Once.Swap(false) {
					return nil, injectedApplyErr
				}
				return kvApplyFunc(batch, env)
			}

			replica, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
				PartitionID:            partID,
				OwnerID:                "replica",
				DBDir:                  filepath.Join(t.TempDir(), "replica"),
				AllowNoSnapshotBackend: true,
				Loglet:                 l1,
				ApplyFunc:              flakyApply,
			}, virtuallog.ReplicaOptions{AutoStartTailing: false})
			if err != nil {
				t.Fatalf("OpenReplicaHost: %v", err)
			}
			defer func() { _ = replica.CloseLocalOnly() }()

			// Verify calling PromoteToPrimary/FollowEpoch with the SAME current l1
			// before any partial transition still fails closed with ErrStaleEpoch!
			if isPromote {
				if err := replica.PromoteToPrimary(ctx, l1); !errors.Is(err, virtuallog.ErrStaleEpoch) {
					t.Fatalf("PromoteToPrimary(same l1): got %v, want ErrStaleEpoch", err)
				}
			} else {
				if _, sealErr := l1.Seal(ctx); sealErr != nil {
					t.Fatalf("l1.Seal: %v", sealErr)
				}
				if err := replica.FollowEpoch(ctx, l1); !errors.Is(err, virtuallog.ErrStaleEpoch) {
					t.Fatalf("FollowEpoch(same l1): got %v, want ErrStaleEpoch", err)
				}
			}

			// Attempt 1 applies k-e2-1 durably, then fails on k-e2-2.
			if isPromote {
				err = replica.PromoteToPrimary(ctx, l2)
			} else {
				err = replica.FollowEpoch(ctx, l2)
			}
			if !errors.Is(err, injectedApplyErr) {
				t.Fatalf("attempt 1 %s: got %v, want %v", name, err, injectedApplyErr)
			}
			// Host MUST bind h.vlog to l2 (matching DB epoch 2) while remaining RoleFollower.
			if replica.Role() != virtuallog.RoleFollower {
				t.Fatalf("attempt 1 %s role = %q, want RoleFollower", name, replica.Role())
			}
			if replica.VirtualLog().Epoch() != 2 {
				t.Fatalf("attempt 1 %s VirtualLog().Epoch() = %d, want 2 (no stranding)", name, replica.VirtualLog().Epoch())
			}

			// After a partial FollowEpoch failure (partialTransitionFollow),
			// PromoteToPrimary(ctx, l2) MUST NOT bypass fencing (must reject with ErrStaleEpoch)!
			if !isPromote {
				if perr := replica.PromoteToPrimary(ctx, l2); !errors.Is(perr, virtuallog.ErrStaleEpoch) {
					t.Fatalf("PromoteToPrimary(l2) after partial FollowEpoch(l2): got %v, want ErrStaleEpoch", perr)
				}
				if replica.Role() != virtuallog.RoleFollower {
					t.Fatalf("role mutated after rejected PromoteToPrimary: %q", replica.Role())
				}
			}

			// Attempt 2 resumes cleanly and applies k-e2-2 and k-e2-3!
			if isPromote {
				err = replica.PromoteToPrimary(ctx, l2)
			} else {
				err = replica.FollowEpoch(ctx, l2)
			}
			if err != nil {
				t.Fatalf("attempt 2 %s resume failed: %v", name, err)
			}

			wantRole := virtuallog.RoleFollower
			if isPromote {
				wantRole = virtuallog.RolePrimary
			}
			if replica.Role() != wantRole || replica.VirtualLog().Epoch() != 2 {
				t.Fatalf("post-resume state: role=%q epoch=%d, want role=%q epoch=2", replica.Role(), replica.VirtualLog().Epoch(), wantRole)
			}
			if err := replica.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(db *treedb.DB) error {
				for _, tc := range []struct{ k, v string }{
					{"k/k-e1", "v-e1"},
					{"k/k-e2-1", "v-e2-1"},
					{"k/k-e2-2", "v-e2-2"},
					{"k/k-e2-3", "v-e2-3"},
				} {
					got, err := db.Get([]byte(tc.k))
					if err != nil {
						return err
					}
					if string(got) != tc.v {
						return fmt.Errorf("%s = %q, want %q", tc.k, string(got), tc.v)
					}
				}
				return nil
			}); err != nil {
				t.Fatalf("verify all 3 successor records after resume: %v", err)
			}
		})
	}
}

func TestReplica_PromoteToPrimaryRefreshesManifestETagAfterNewerCut(t *testing.T) {
	ctx := context.Background()
	backend := newCountingBackend()
	const (
		partID = "p-etag-refresh"
		prefix = "cluster/p-etag-refresh"
	)

	l1 := newStubLoglet(virtuallog.TierHotSafekeeper, partID, 1)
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
		t.Fatalf("OpenPartitionHost primary: %v", err)
	}
	defer func() { _ = primary.CloseLocalOnly() }()

	// Publish Cut A at index 1.
	if _, err := primary.Propose(ctx, "k1", []byte("v1"), nil); err != nil {
		t.Fatalf("Propose k1: %v", err)
	}
	_, etagA, err := primary.CheckpointCut(ctx)
	if err != nil || etagA == "" {
		t.Fatalf("CheckpointCut A: etag=%q err=%v", etagA, err)
	}

	// Warm standby mounts Cut A (holds stale etagA).
	standby, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: partID,
		OwnerID:     "standby-1",
		DBDir:       filepath.Join(t.TempDir(), "standby"),
		Backend:     backend,
		Prefix:      prefix,
		Loglet:      l1,
		ApplyFunc:   kvApplyFunc,
	}, virtuallog.ReplicaOptions{AutoStartTailing: false})
	if err != nil {
		t.Fatalf("OpenReplicaHost standby: %v", err)
	}
	defer func() { _ = standby.CloseLocalOnly() }()
	if standby.CurrentETag() != etagA {
		t.Fatalf("standby initial CurrentETag = %q, want %q", standby.CurrentETag(), etagA)
	}

	// Old primary writes k2, k3 and publishes Cut B (advancing remote manifest ETag to etagB!).
	if _, err := primary.Propose(ctx, "k2", []byte("v2"), nil); err != nil {
		t.Fatalf("Propose k2: %v", err)
	}
	if _, err := primary.Propose(ctx, "k3", []byte("v3"), nil); err != nil {
		t.Fatalf("Propose k3: %v", err)
	}
	_, etagB, err := primary.CheckpointCut(ctx)
	if err != nil || etagB == "" || etagB == etagA {
		t.Fatalf("CheckpointCut B: etag=%q (prev=%q) err=%v", etagB, etagA, err)
	}
	if err := primary.CloseLocalOnly(); err != nil {
		t.Fatalf("primary.CloseLocalOnly: %v", err)
	}

	// Standby promotes to Primary on Epoch 2: MUST refresh ETag to etagB with
	// zero snapshot object downloads (only 1 lightweight manifest.json pointer read).
	objReadsBefore := backend.snapshotObjectReads.Load()
	manifestReadsBefore := backend.manifestReads.Load()
	l2 := newStubLoglet(virtuallog.TierHotSafekeeper, partID, 2)
	if err := standby.PromoteToPrimary(ctx, l2); err != nil {
		t.Fatalf("standby.PromoteToPrimary(l2): %v", err)
	}
	if delta := backend.snapshotObjectReads.Load() - objReadsBefore; delta != 0 {
		t.Fatalf("PromoteToPrimary downloaded %d snapshot objects, want 0", delta)
	}
	if delta := backend.manifestReads.Load() - manifestReadsBefore; delta != 1 {
		t.Fatalf("PromoteToPrimary performed %d manifest.json reads, want 1", delta)
	}
	if standby.CurrentETag() != etagB {
		t.Fatalf("standby refreshed CurrentETag = %q, want %q", standby.CurrentETag(), etagB)
	}

	// Promoted primary writes k4 in Epoch 2 and calls CheckpointCut -> MUST succeed!
	if _, err := standby.Propose(ctx, "k4", []byte("v4"), nil); err != nil {
		t.Fatalf("promoted standby Propose k4: %v", err)
	}
	_, etagC, err := standby.CheckpointCut(ctx)
	if err != nil || etagC == "" || etagC == etagB {
		t.Fatalf("promoted standby CheckpointCut C: etag=%q (prev=%q) err=%v", etagC, etagB, err)
	}

	// Also verify fail-closed ErrFenced: mount a second standby on Cut C (Epoch 2),
	// advance the primary to Epoch 3 + publish Cut D, and verify the stale Epoch 2
	// standby fails PromoteToPrimary with ErrFenced!
	standbyFenced, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: partID,
		OwnerID:     "standby-fenced",
		DBDir:       filepath.Join(t.TempDir(), "standby-fenced"),
		Backend:     backend,
		Prefix:      prefix,
		Loglet:      l2,
		ApplyFunc:   kvApplyFunc,
	}, virtuallog.ReplicaOptions{AutoStartTailing: false})
	if err != nil {
		t.Fatalf("OpenReplicaHost standbyFenced: %v", err)
	}
	defer func() { _ = standbyFenced.CloseLocalOnly() }()

	// Promote standby on Epoch 2 -> Epoch 3 after Cut C, then publish Cut D on Epoch 3,
	// and verify standbyFenced (still on Epoch 2!) fails PromoteToPrimary with ErrFenced!
	l3 := newStubLoglet(virtuallog.TierHotSafekeeper, partID, 3)
	if _, err := standby.SwitchLoglet(ctx, func(_ context.Context, nextEpoch uint64) (virtuallog.Loglet, error) {
		if nextEpoch != 3 {
			return nil, fmt.Errorf("unexpected nextEpoch %d", nextEpoch)
		}
		return l3, nil
	}); err != nil {
		t.Fatalf("standby SwitchLoglet -> 3: %v", err)
	}
	if _, err := standby.Propose(ctx, "k5", []byte("v5"), nil); err != nil {
		t.Fatalf("standby Propose k5 in epoch 3: %v", err)
	}
	if _, _, err := standby.CheckpointCut(ctx); err != nil {
		t.Fatalf("standby CheckpointCut epoch 3: %v", err)
	}

	// standbyFenced is still on Epoch 2 while remote manifest is already at Epoch 3 -> ErrFenced!
	l3Competing := newStubLoglet(virtuallog.TierHotSafekeeper, partID, 3)
	if err := standbyFenced.PromoteToPrimary(ctx, l3Competing); !errors.Is(err, virtuallog.ErrFenced) {
		t.Fatalf("expected PromoteToPrimary to fail closed with ErrFenced when remote manifest is already at Epoch 3, got %v", err)
	}
	if standbyFenced.Role() != virtuallog.RoleFollower {
		t.Fatalf("standbyFenced Role() = %q, want RoleFollower", standbyFenced.Role())
	}
}

func TestReplica_FollowEpochRejectsUnsealedOldEpoch(t *testing.T) {
	ctx := context.Background()

	t.Run("LinearizableWatermarkReaderUnsealed", func(t *testing.T) {
		l1 := newStubLoglet(virtuallog.TierHotSafekeeper, "p-unsealed-1", 1)
		l2 := newStubLoglet(virtuallog.TierHotSafekeeper, "p-unsealed-1", 2)

		replica, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID:            "p-unsealed-1",
			OwnerID:                "replica",
			DBDir:                  filepath.Join(t.TempDir(), "replica"),
			AllowNoSnapshotBackend: true,
			Loglet:                 l1,
			ApplyFunc:              kvApplyFunc,
		}, virtuallog.ReplicaOptions{AutoStartTailing: false})
		if err != nil {
			t.Fatalf("OpenReplicaHost: %v", err)
		}
		defer func() { _ = replica.CloseLocalOnly() }()

		// l1 is NOT sealed -> FollowEpoch MUST fail closed with ErrInvalidConfig!
		if err := replica.FollowEpoch(ctx, l2); !errors.Is(err, virtuallog.ErrInvalidConfig) {
			t.Fatalf("FollowEpoch on unsealed l1: got %v, want ErrInvalidConfig", err)
		}
		if replica.Role() != virtuallog.RoleFollower || replica.VirtualLog().Epoch() != 1 {
			t.Fatalf("state mutated after rejected FollowEpoch: role=%q epoch=%d", replica.Role(), replica.VirtualLog().Epoch())
		}

		// Once l1 is sealed, FollowEpoch succeeds cleanly.
		if _, err := l1.Seal(ctx); err != nil {
			t.Fatalf("l1.Seal: %v", err)
		}
		if err := replica.FollowEpoch(ctx, l2); err != nil {
			t.Fatalf("FollowEpoch after l1.Seal: %v", err)
		}
		if replica.VirtualLog().Epoch() != 2 || replica.Role() != virtuallog.RoleFollower {
			t.Fatalf("unexpected state after FollowEpoch: role=%q epoch=%d", replica.Role(), replica.VirtualLog().Epoch())
		}
	})

	t.Run("PlainLogletUnsealedDescriptor", func(t *testing.T) {
		rawL1 := newStubLoglet(virtuallog.TierHotSafekeeper, "p-unsealed-2", 1)
		l1 := &plainLoglet{inner: rawL1}
		l2 := newStubLoglet(virtuallog.TierHotSafekeeper, "p-unsealed-2", 2)

		replica, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID:            "p-unsealed-2",
			OwnerID:                "replica",
			DBDir:                  filepath.Join(t.TempDir(), "replica"),
			AllowNoSnapshotBackend: true,
			Loglet:                 l1,
			ApplyFunc:              kvApplyFunc,
		}, virtuallog.ReplicaOptions{AutoStartTailing: false})
		if err != nil {
			t.Fatalf("OpenReplicaHost: %v", err)
		}
		defer func() { _ = replica.CloseLocalOnly() }()

		if err := replica.FollowEpoch(ctx, l2); !errors.Is(err, virtuallog.ErrInvalidConfig) {
			t.Fatalf("FollowEpoch on unsealed plainLoglet: got %v, want ErrInvalidConfig", err)
		}
		if _, err := replica.VirtualLog().Seal(ctx); err != nil {
			t.Fatalf("VirtualLog.Seal: %v", err)
		}
		if err := replica.FollowEpoch(ctx, l2); err != nil {
			t.Fatalf("FollowEpoch after VirtualLog.Seal: %v", err)
		}
		if replica.VirtualLog().Epoch() != 2 {
			t.Fatalf("Epoch() = %d, want 2", replica.VirtualLog().Epoch())
		}
	})
}

type readOnlyStubLoglet struct {
	*stubLoglet
}

func (r *readOnlyStubLoglet) IsReadOnly() bool { return true }

type condWithoutGetWithETagBackend struct {
	inner *objstore.MemoryBackend
}

func (b *condWithoutGetWithETagBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return b.inner.Put(ctx, key, data, contentType)
}
func (b *condWithoutGetWithETagBackend) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}
func (b *condWithoutGetWithETagBackend) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, offset, length)
}
func (b *condWithoutGetWithETagBackend) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return b.inner.Stat(ctx, key)
}
func (b *condWithoutGetWithETagBackend) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	return b.inner.PutIfAbsent(ctx, key, data, contentType)
}
func (b *condWithoutGetWithETagBackend) PutIfMatch(ctx context.Context, key string, data []byte, contentType, expectedETag string) (string, error) {
	return b.inner.PutIfMatch(ctx, key, data, contentType, expectedETag)
}

type nonCondWithoutGetWithETagBackend struct {
	inner     *objstore.MemoryBackend
	getCalls  atomic.Int64
	statCalls atomic.Int64
}

func (b *nonCondWithoutGetWithETagBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return b.inner.Put(ctx, key, data, contentType)
}
func (b *nonCondWithoutGetWithETagBackend) Get(ctx context.Context, key string) ([]byte, error) {
	b.getCalls.Add(1)
	return b.inner.Get(ctx, key)
}
func (b *nonCondWithoutGetWithETagBackend) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, offset, length)
}
func (b *nonCondWithoutGetWithETagBackend) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	b.statCalls.Add(1)
	return b.inner.Stat(ctx, key)
}

func TestReplica_PromoteToPrimaryRejectsReadOnlySuccessorBeforeSealAndNonAtomicConditionalBackend(t *testing.T) {
	ctx := context.Background()

	// 1. ReadOnlyProvider successor rejected upfront with ErrInvalidConfig WITHOUT sealing oldLoglet.
	l1 := newStubLoglet(virtuallog.TierHotSafekeeper, "p-ro-succ", 1)
	replica, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            "p-ro-succ",
		OwnerID:                "replica",
		DBDir:                  filepath.Join(t.TempDir(), "replica"),
		AllowNoSnapshotBackend: true,
		Loglet:                 l1,
		ApplyFunc:              kvApplyFunc,
	}, virtuallog.ReplicaOptions{AutoStartTailing: false})
	if err != nil {
		t.Fatalf("OpenReplicaHost: %v", err)
	}
	defer func() { _ = replica.CloseLocalOnly() }()

	roL2 := &readOnlyStubLoglet{stubLoglet: newStubLoglet(virtuallog.TierHotSafekeeper, "p-ro-succ", 2)}
	if err := replica.PromoteToPrimary(ctx, roL2); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("PromoteToPrimary with ReadOnlyProvider successor: got %v, want ErrInvalidConfig", err)
	}
	if _, err := l1.Append(ctx, replication.CommandEnvelope{
		Watermark:      replication.Watermark{PartitionID: "p-ro-succ", Epoch: 1},
		IdempotencyKey: "still-unsealed",
		Payload:        []byte("ok"),
	}); err != nil {
		t.Fatalf("expected l1 to remain unsealed after ReadOnlyProvider rejection, got %v", err)
	}

	// FollowEpoch MUST still accept a ReadOnlyProvider successor once oldLoglet is sealed!
	if _, err := l1.Seal(ctx); err != nil {
		t.Fatalf("l1.Seal: %v", err)
	}
	if err := replica.FollowEpoch(ctx, roL2); err != nil {
		t.Fatalf("FollowEpoch with ReadOnlyProvider successor should succeed, got %v", err)
	}
	if replica.Role() != virtuallog.RoleFollower || replica.VirtualLog().Epoch() != 2 {
		t.Fatalf("post-FollowEpoch(roL2) state: role=%q epoch=%d", replica.Role(), replica.VirtualLog().Epoch())
	}

	// 2a. Conditional backend without GetWithETagBackend fails closed on mount.
	noGWE := &condWithoutGetWithETagBackend{inner: objstore.NewMemoryBackend()}
	l1Cond := newStubLoglet(virtuallog.TierHotSafekeeper, "p-no-gwe", 1)
	if _, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: "p-no-gwe",
		OwnerID:     "replica-cond",
		DBDir:       filepath.Join(t.TempDir(), "replica-cond"),
		Backend:     noGWE,
		Prefix:      "cluster/p-no-gwe",
		Loglet:      l1Cond,
		ApplyFunc:   kvApplyFunc,
	}, virtuallog.ReplicaOptions{AutoStartTailing: false}); err == nil {
		t.Fatalf("expected OpenReplicaHost on conditional backend without GetWithETagBackend to fail closed")
	}

	// 2b. Non-conditional backend without GetWithETagBackend skips ETag refresh
	//     during PromoteToPrimary with zero Get/Stat calls (no racy Get+Stat fallback).
	nonCond := &nonCondWithoutGetWithETagBackend{inner: objstore.NewMemoryBackend()}
	l1NonCond := newStubLoglet(virtuallog.TierHotSafekeeper, "p-noncond", 1)
	replicaNonCond, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: "p-noncond",
		OwnerID:     "replica-noncond",
		DBDir:       filepath.Join(t.TempDir(), "replica-noncond"),
		Backend:     nonCond,
		Prefix:      "cluster/p-noncond",
		Loglet:      l1NonCond,
		ApplyFunc:   kvApplyFunc,
	}, virtuallog.ReplicaOptions{AutoStartTailing: false})
	if err != nil {
		t.Fatalf("OpenReplicaHost non-conditional backend: %v", err)
	}
	defer func() { _ = replicaNonCond.CloseLocalOnly() }()

	getsBefore := nonCond.getCalls.Load()
	statsBefore := nonCond.statCalls.Load()
	l2NonCond := newStubLoglet(virtuallog.TierHotSafekeeper, "p-noncond", 2)
	if err := replicaNonCond.PromoteToPrimary(ctx, l2NonCond); err != nil {
		t.Fatalf("PromoteToPrimary on non-conditional backend: %v", err)
	}
	if nonCond.getCalls.Load() != getsBefore || nonCond.statCalls.Load() != statsBefore {
		t.Fatalf("expected zero Get/Stat calls during PromoteToPrimary on non-conditional backend, got gets=%d stats=%d",
			nonCond.getCalls.Load()-getsBefore, nonCond.statCalls.Load()-statsBefore)
	}
	if replicaNonCond.Role() != virtuallog.RolePrimary {
		t.Fatalf("replicaNonCond Role() = %q, want RolePrimary", replicaNonCond.Role())
	}
}

func TestReplica_ReadSessionAndLinearizableBoundedByTargetWatermark(t *testing.T) {
	ctx := context.Background()
	l1 := newInstrumentedLoglet(virtuallog.TierHotSafekeeper, "p-bounded-read", 1)

	replica, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            "p-bounded-read",
		OwnerID:                "replica",
		DBDir:                  filepath.Join(t.TempDir(), "replica"),
		AllowNoSnapshotBackend: true,
		Loglet:                 l1,
		ApplyFunc:              kvApplyFunc,
	}, virtuallog.ReplicaOptions{AutoStartTailing: false})
	if err != nil {
		t.Fatalf("OpenReplicaHost: %v", err)
	}
	defer func() { _ = replica.CloseLocalOnly() }()

	// Commit 20 records directly to l1 while replica sits at index 0.
	for i := 1; i <= 20; i++ {
		if _, err := l1.Append(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: "p-bounded-read", Epoch: 1},
			IdempotencyKey: fmt.Sprintf("k%d", i),
			Payload:        []byte(fmt.Sprintf("v%d", i)),
		}); err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
	}

	// 1. ReadSession(MinEpoch: 1, MinIndex: 3) MUST stop at index 3 rather than
	//    draining all 20 records.
	if err := replica.Read(ctx, virtuallog.ReadOptions{
		Consistency: virtuallog.ReadSession,
		MinEpoch:    1,
		MinIndex:    3,
	}, func(db *treedb.DB) error {
		got, err := db.Get([]byte("k/k3"))
		if err != nil {
			return err
		}
		if string(got) != "v3" {
			return fmt.Errorf("k3 = %q, want v3", string(got))
		}
		return nil
	}); err != nil {
		t.Fatalf("ReadSession(MinIndex=3): %v", err)
	}
	wm, err := replica.Watermark()
	if err != nil {
		t.Fatalf("Watermark: %v", err)
	}
	if wm.Index != 3 {
		t.Fatalf("ReadSession drained past target index: applied Index=%d, want 3", wm.Index)
	}

	// 2. ReadLinearizable captures target watermark (20) and MUST complete promptly
	//    even if new records (>20) keep arriving on every ReadRange call!
	var nextExtra atomic.Int64
	nextExtra.Store(21)
	l1.hookMu.Lock()
	l1.onReadRange = func(rctx context.Context) error {
		n := nextExtra.Add(1) - 1
		if n <= 300 {
			_, _ = l1.Append(rctx, replication.CommandEnvelope{
				Watermark:      replication.Watermark{PartitionID: "p-bounded-read", Epoch: 1},
				IdempotencyKey: fmt.Sprintf("k%d", n),
				Payload:        []byte(fmt.Sprintf("v%d", n)),
			})
		}
		return nil
	}
	l1.hookMu.Unlock()

	readCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := replica.Read(readCtx, virtuallog.ReadOptions{
		Consistency: virtuallog.ReadLinearizable,
	}, func(db *treedb.DB) error {
		got, err := db.Get([]byte("k/k20"))
		if err != nil {
			return err
		}
		if string(got) != "v20" {
			return fmt.Errorf("k20 = %q, want v20", string(got))
		}
		return nil
	}); err != nil {
		t.Fatalf("ReadLinearizable under continuous writes: %v", err)
	}
	wmAfter, err := replica.Watermark()
	if err != nil {
		t.Fatalf("Watermark after ReadLinearizable: %v", err)
	}
	if wmAfter.Index != 20 {
		t.Fatalf("ReadLinearizable drained past captured target watermark 20: got Index=%d", wmAfter.Index)
	}
}

func TestReplica_ConsecutiveEpochSealedSuccessorFactoryCleanupAndTruncatedFetch(t *testing.T) {
	ctx := context.Background()

	// 1. Non-consecutive epoch gaps (1 -> 3) MUST fail closed with ErrInvalidConfig
	//    on FollowEpoch, PromoteToPrimary, and PromoteToPrimaryWithFactory!
	t.Run("RejectsNonConsecutiveEpochGap", func(t *testing.T) {
		l1 := newStubLoglet(virtuallog.TierHotSafekeeper, "p-gap", 1)
		l3 := newStubLoglet(virtuallog.TierHotSafekeeper, "p-gap", 3)

		replica, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID:            "p-gap",
			OwnerID:                "replica",
			DBDir:                  filepath.Join(t.TempDir(), "replica"),
			AllowNoSnapshotBackend: true,
			Loglet:                 l1,
			ApplyFunc:              kvApplyFunc,
		}, virtuallog.ReplicaOptions{AutoStartTailing: false})
		if err != nil {
			t.Fatalf("OpenReplicaHost: %v", err)
		}
		defer func() { _ = replica.CloseLocalOnly() }()

		if err := replica.PromoteToPrimary(ctx, l3); !errors.Is(err, virtuallog.ErrInvalidConfig) {
			t.Fatalf("PromoteToPrimary(1->3): got %v, want ErrInvalidConfig", err)
		}
		if err := replica.FollowEpoch(ctx, l3); !errors.Is(err, virtuallog.ErrInvalidConfig) {
			t.Fatalf("FollowEpoch(1->3): got %v, want ErrInvalidConfig", err)
		}
		// l1 MUST still be unsealed after rejected 1->3 PromoteToPrimary.
		if _, err := l1.Append(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: "p-gap", Epoch: 1},
			IdempotencyKey: "still-open",
			Payload:        []byte("ok"),
		}); err != nil {
			t.Fatalf("expected l1 unsealed after rejected 1->3 PromoteToPrimary, got %v", err)
		}

		// PromoteToPrimaryWithFactory returning epoch 3 MUST reject AND close l3!
		if err := replica.PromoteToPrimaryWithFactory(ctx, func(_ context.Context) (virtuallog.Loglet, error) {
			return l3, nil
		}); !errors.Is(err, virtuallog.ErrInvalidConfig) {
			t.Fatalf("PromoteToPrimaryWithFactory(1->3): got %v, want ErrInvalidConfig", err)
		}
		if _, err := l3.Append(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: "p-gap", Epoch: 3},
			IdempotencyKey: "closed-check",
			Payload:        []byte("x"),
		}); !errors.Is(err, virtuallog.ErrClosed) {
			t.Fatalf("expected unbound factory loglet l3 to be closed on failure, got %v", err)
		}
	})

	// 2. Sealed successor MUST be rejected before publishing RolePrimary (both APIs).
	t.Run("RejectsSealedSuccessorBeforePromoting", func(t *testing.T) {
		l1 := newStubLoglet(virtuallog.TierHotSafekeeper, "p-sealed-succ", 1)
		l2 := newStubLoglet(virtuallog.TierHotSafekeeper, "p-sealed-succ", 2)
		if _, err := l2.Seal(ctx); err != nil {
			t.Fatalf("l2.Seal: %v", err)
		}

		replica, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID:            "p-sealed-succ",
			OwnerID:                "replica",
			DBDir:                  filepath.Join(t.TempDir(), "replica"),
			AllowNoSnapshotBackend: true,
			Loglet:                 l1,
			ApplyFunc:              kvApplyFunc,
		}, virtuallog.ReplicaOptions{AutoStartTailing: false})
		if err != nil {
			t.Fatalf("OpenReplicaHost: %v", err)
		}
		defer func() { _ = replica.CloseLocalOnly() }()

		if err := replica.PromoteToPrimary(ctx, l2); !errors.Is(err, virtuallog.ErrEpochSealed) {
			t.Fatalf("PromoteToPrimary(sealed l2): got %v, want ErrEpochSealed", err)
		}
		if replica.Role() != virtuallog.RoleFollower {
			t.Fatalf("Role() = %q, want RoleFollower", replica.Role())
		}

		l2Factory := newStubLoglet(virtuallog.TierHotSafekeeper, "p-sealed-succ", 2)
		if _, err := l2Factory.Seal(ctx); err != nil {
			t.Fatalf("l2Factory.Seal: %v", err)
		}
		if err := replica.PromoteToPrimaryWithFactory(ctx, func(_ context.Context) (virtuallog.Loglet, error) {
			return l2Factory, nil
		}); !errors.Is(err, virtuallog.ErrEpochSealed) {
			t.Fatalf("PromoteToPrimaryWithFactory(sealed l2): got %v, want ErrEpochSealed", err)
		}
		if replica.Role() != virtuallog.RoleFollower {
			t.Fatalf("Role() = %q, want RoleFollower after factory sealed rejection", replica.Role())
		}
	})

	// 3. Truncated successor ReadRange MUST fail closed (never silently advance
	//    with missing committed successor records).
	t.Run("RejectsTruncatedSuccessorFetch", func(t *testing.T) {
		l1 := newStubLoglet(virtuallog.TierHotSafekeeper, "p-trunc-succ", 1)
		if _, err := l1.Seal(ctx); err != nil {
			t.Fatalf("l1.Seal: %v", err)
		}
		l2 := newInstrumentedLoglet(virtuallog.TierHotSafekeeper, "p-trunc-succ", 2)
		for i := 1; i <= 3; i++ {
			if _, err := l2.Append(ctx, replication.CommandEnvelope{
				Watermark:      replication.Watermark{PartitionID: "p-trunc-succ", Epoch: 2},
				IdempotencyKey: fmt.Sprintf("k%d", i),
				Payload:        []byte(fmt.Sprintf("v%d", i)),
			}); err != nil {
				t.Fatalf("Append l2 %d: %v", i, err)
			}
		}
		l2.hookMu.Lock()
		l2.truncateReadRange = 1 // Watermark is 3, but ReadRange stops at 1!
		l2.hookMu.Unlock()

		replica, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID:            "p-trunc-succ",
			OwnerID:                "replica",
			DBDir:                  filepath.Join(t.TempDir(), "replica"),
			AllowNoSnapshotBackend: true,
			Loglet:                 l1,
			ApplyFunc:              kvApplyFunc,
		}, virtuallog.ReplicaOptions{AutoStartTailing: false})
		if err != nil {
			t.Fatalf("OpenReplicaHost: %v", err)
		}
		defer func() { _ = replica.CloseLocalOnly() }()

		if err := replica.FollowEpoch(ctx, l2); err == nil {
			t.Fatalf("expected FollowEpoch to fail closed on truncated successor ReadRange")
		}
		if replica.VirtualLog().Epoch() != 1 || replica.Role() != virtuallog.RoleFollower {
			t.Fatalf("state mutated after truncated successor fetch: role=%q epoch=%d", replica.Role(), replica.VirtualLog().Epoch())
		}
	})

	// 4. PromoteToPrimaryWithFactory resumes partial apply WITHOUT calling openNext again.
	t.Run("FactoryResumesPartialApplyWithoutReopening", func(t *testing.T) {
		l1 := newStubLoglet(virtuallog.TierHotSafekeeper, "p-fac-resume", 1)
		l2 := newStubLoglet(virtuallog.TierHotSafekeeper, "p-fac-resume", 2)
		for i := 1; i <= 2; i++ {
			if _, err := l2.Append(ctx, replication.CommandEnvelope{
				Watermark:      replication.Watermark{PartitionID: "p-fac-resume", Epoch: 2},
				IdempotencyKey: fmt.Sprintf("k%d", i),
				Payload:        []byte(fmt.Sprintf("v%d", i)),
			}); err != nil {
				t.Fatalf("Append l2 %d: %v", i, err)
			}
		}

		injectedErr := errors.New("apply record 2 transient fail")
		var failOnce atomic.Bool
		failOnce.Store(true)
		replica, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID:            "p-fac-resume",
			OwnerID:                "replica",
			DBDir:                  filepath.Join(t.TempDir(), "replica"),
			AllowNoSnapshotBackend: true,
			Loglet:                 l1,
			ApplyFunc: func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
				if env.IdempotencyKey == "k2" && failOnce.Swap(false) {
					return nil, injectedErr
				}
				return kvApplyFunc(batch, env)
			},
		}, virtuallog.ReplicaOptions{AutoStartTailing: false})
		if err != nil {
			t.Fatalf("OpenReplicaHost: %v", err)
		}
		defer func() { _ = replica.CloseLocalOnly() }()

		var openCalls atomic.Int32
		factory := func(_ context.Context) (virtuallog.Loglet, error) {
			openCalls.Add(1)
			return l2, nil
		}

		if err := replica.PromoteToPrimaryWithFactory(ctx, factory); !errors.Is(err, injectedErr) {
			t.Fatalf("attempt 1 factory promote: got %v, want %v", err, injectedErr)
		}
		if openCalls.Load() != 1 {
			t.Fatalf("openCalls after attempt 1 = %d, want 1", openCalls.Load())
		}
		if err := replica.PromoteToPrimaryWithFactory(ctx, factory); err != nil {
			t.Fatalf("attempt 2 factory resume failed: %v", err)
		}
		if openCalls.Load() != 1 {
			t.Fatalf("openCalls after resume = %d, want 1 (must not reopen)", openCalls.Load())
		}
		if replica.Role() != virtuallog.RolePrimary || replica.VirtualLog().Epoch() != 2 {
			t.Fatalf("post-resume state: role=%q epoch=%d", replica.Role(), replica.VirtualLog().Epoch())
		}
	})
}

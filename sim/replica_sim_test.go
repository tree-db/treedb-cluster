package sim_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/objstore"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/loglet/s3cas"
	"github.com/tree-db/treedb-distributed/loglet/safekeeper"
	"github.com/tree-db/treedb-distributed/sim"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

type readCountingBackend struct {
	*sim.FaultyBackend
	manifestReads       atomic.Int64
	snapshotObjectReads atomic.Int64
}

func (b *readCountingBackend) countRead(key string) {
	if strings.HasSuffix(key, "/"+objstore.DefaultManifestFileName) || key == objstore.DefaultManifestFileName {
		b.manifestReads.Add(1)
	} else {
		b.snapshotObjectReads.Add(1)
	}
}

func (b *readCountingBackend) Get(ctx context.Context, key string) ([]byte, error) {
	b.countRead(key)
	return b.FaultyBackend.Get(ctx, key)
}

func (b *readCountingBackend) GetWithETag(ctx context.Context, key string) ([]byte, string, error) {
	b.countRead(key)
	return b.FaultyBackend.GetWithETag(ctx, key)
}

func (b *readCountingBackend) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	b.countRead(key)
	return b.FaultyBackend.Stat(ctx, key)
}

func newSimSafekeeper(t *testing.T, ctx context.Context, partID string, epoch uint64, seed int64) *safekeeper.Loglet {
	t.Helper()
	sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:   partID,
		Epoch:         epoch,
		NodeIDs:       []uint64{1, 2, 3},
		WorkerCount:   2,
		TickInterval:  10 * time.Millisecond,
		ElectionTick:  8,
		HeartbeatTick: 1,
		Transport:     safekeeper.NewMemoryTransport(seed),
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet epoch %d: %v", epoch, err)
	}
	if _, err := sk.WaitLeader(ctx); err != nil {
		_ = sk.Close()
		t.Fatalf("WaitLeader epoch %d: %v", epoch, err)
	}
	return sk
}

// TestSim_WarmStandbyReplicasConcurrentLinearizableReadsAndInstantFailover exercises:
//  1. 1 Primary + 2 Warm Standbys / Read Replicas over a real 3-node Raft Safekeeper
//     quorum with continuous writes and concurrent ReadSession + ReadLinearizable
//     reads verified against KVModel for 100% linearizability.
//  2. Abrupt Primary crash (CloseLocalOnly) + PromoteToPrimary on Warm Standby #1
//     to Epoch 2 with ZERO snapshot restore + FollowEpoch on Warm Standby #2 to
//     Epoch 2, verifying 0 committed writes lost, old primary fenced on Epoch 1,
//     and Standby #2 seamlessly replicating Epoch 2 writes.
func TestSim_WarmStandbyReplicasConcurrentLinearizableReadsAndInstantFailover(t *testing.T) {
	const (
		seed   int64 = 2026121501
		partID       = "sim-replica-p1"
		prefix       = "cluster/sim-replica-p1"
	)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	rng := rand.New(rand.NewSource(seed))
	backend := &readCountingBackend{FaultyBackend: sim.NewFaultyBackend(seed)}

	sk1 := newSimSafekeeper(t, ctx, partID, 1, seed+1)
	defer func() { _ = sk1.Close() }()

	primary, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:      partID,
		OwnerID:          "primary-e1",
		DBDir:            filepath.Join(t.TempDir(), "primary"),
		Backend:          backend,
		Prefix:           prefix,
		Loglet:           sk1,
		ApplyFuncFactory: sim.NewKVApplyFunc,
		ApplierOpts:      replication.Options{Sync: true},
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost primary: %v", err)
	}
	primaryClosed := false
	defer func() {
		if !primaryClosed {
			_ = primary.CloseLocalOnly()
		}
	}()

	model := sim.NewKVModel()

	// Write a small initial batch and export a snapshot cut so standbys mount a
	// real snapshot + tail WAL stream.
	for i := 0; i < 4; i++ {
		op := sim.KVOp{Op: "put", Key: fmt.Sprintf("init-%d", i), Value: fmt.Sprintf("v%d", i)}
		if _, err := primary.Propose(ctx, fmt.Sprintf("init-%d", i), sim.EncodeKVOp(op), nil); err != nil {
			t.Fatalf("initial Propose %d: %v", i, err)
		}
		model.Apply(op)
	}
	_, initialETag, err := primary.CheckpointCut(ctx)
	if err != nil || initialETag == "" {
		t.Fatalf("initial CheckpointCut: etag=%q err=%v", initialETag, err)
	}

	standby1, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:      partID,
		OwnerID:          "standby-1",
		DBDir:            filepath.Join(t.TempDir(), "standby-1"),
		Backend:          backend,
		Prefix:           prefix,
		Loglet:           sk1,
		ApplyFuncFactory: sim.NewKVApplyFunc,
		ApplierOpts:      replication.Options{Sync: true},
	}, virtuallog.ReplicaOptions{
		PollInterval:     5 * time.Millisecond,
		AutoStartTailing: true,
	})
	if err != nil {
		t.Fatalf("OpenReplicaHost standby1: %v", err)
	}
	defer func() { _ = standby1.CloseLocalOnly() }()

	standby2, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:      partID,
		OwnerID:          "standby-2",
		DBDir:            filepath.Join(t.TempDir(), "standby-2"),
		Backend:          backend,
		Prefix:           prefix,
		Loglet:           sk1,
		ApplyFuncFactory: sim.NewKVApplyFunc,
		ApplierOpts:      replication.Options{Sync: true},
	}, virtuallog.ReplicaOptions{
		PollInterval:     5 * time.Millisecond,
		AutoStartTailing: true,
	})
	if err != nil {
		t.Fatalf("OpenReplicaHost standby2: %v", err)
	}
	defer func() { _ = standby2.CloseLocalOnly() }()

	// Track committed monotonic sequence numbers and their watermarks so
	// concurrent ReadSession & ReadLinearizable readers can strictly assert
	// linearizable visibility against the committed history.
	type committedPoint struct {
		seq int
		wm  replication.Watermark
	}
	var (
		histMu sync.Mutex
		latest committedPoint
	)

	// Start concurrent readers on BOTH standbys while primary writes Epoch 1.
	stopReaders := make(chan struct{})
	errCh := make(chan error, 8)
	var readWG sync.WaitGroup

	checkLinearizableRead := func(name string, host *virtuallog.PartitionHost) error {
		histMu.Lock()
		minSeq := latest.seq
		histMu.Unlock()

		var gotSeq int
		if err := host.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}, func(db *treedb.DB) error {
			val, err := db.Get([]byte("kv/seq"))
			if errors.Is(err, treedb.ErrKeyNotFound) || (err == nil && len(val) == 0) {
				gotSeq = 0
				return nil
			}
			if err != nil {
				return err
			}
			if _, scanErr := fmt.Sscanf(string(val), "%d", &gotSeq); scanErr != nil {
				return fmt.Errorf("%s: parse seq %q: %w", name, string(val), scanErr)
			}
			return nil
		}); err != nil {
			return fmt.Errorf("%s ReadLinearizable: %w", name, err)
		}
		if gotSeq < minSeq {
			return fmt.Errorf("%s ReadLinearizable saw stale seq %d < committed %d", name, gotSeq, minSeq)
		}
		return nil
	}

	checkSessionRead := func(name string, host *virtuallog.PartitionHost) error {
		histMu.Lock()
		pt := latest
		histMu.Unlock()
		if pt.seq == 0 {
			return nil
		}

		var gotSeq int
		if err := host.Read(ctx, virtuallog.ReadOptions{
			Consistency: virtuallog.ReadSession,
			MinEpoch:    pt.wm.Epoch,
			MinIndex:    pt.wm.Index,
		}, func(db *treedb.DB) error {
			val, err := db.Get([]byte("kv/seq"))
			if err != nil {
				return err
			}
			if _, scanErr := fmt.Sscanf(string(val), "%d", &gotSeq); scanErr != nil {
				return fmt.Errorf("%s: parse seq %q: %w", name, string(val), scanErr)
			}
			return nil
		}); err != nil {
			return fmt.Errorf("%s ReadSession(wm=%+v): %w", name, pt.wm, err)
		}
		if gotSeq < pt.seq {
			return fmt.Errorf("%s ReadSession saw stale seq %d < target %d", name, gotSeq, pt.seq)
		}
		return nil
	}

	replicas := []struct {
		name string
		host *virtuallog.PartitionHost
	}{
		{"standby1", standby1},
		{"standby2", standby2},
	}

	for _, rep := range replicas {
		rep := rep
		readWG.Add(1)
		go func() {
			defer readWG.Done()
			iter := 0
			for {
				select {
				case <-stopReaders:
					return
				default:
				}
				var rerr error
				if iter%2 == 0 {
					rerr = checkLinearizableRead(rep.name, rep.host)
				} else {
					rerr = checkSessionRead(rep.name, rep.host)
				}
				if rerr != nil {
					select {
					case errCh <- rerr:
					default:
					}
					return
				}
				iter++
				time.Sleep(3 * time.Millisecond)
			}
		}()
	}

	// Phase 1: Continuous Epoch 1 writes on Primary (no CheckpointCut, purely WAL-streamed).
	for seq := 1; seq <= 25; seq++ {
		// Alternate between monotonic kv/seq updates and random append/put/delete ops.
		seqOp := sim.KVOp{Op: "put", Key: "seq", Value: fmt.Sprintf("%d", seq)}
		resSeq, err := primary.Propose(ctx, fmt.Sprintf("e1-seq-%d", seq), sim.EncodeKVOp(seqOp), nil)
		if err != nil {
			t.Fatalf("Epoch 1 Propose seq %d: %v", seq, err)
		}
		model.Apply(seqOp)

		histMu.Lock()
		latest = committedPoint{seq: seq, wm: resSeq.Watermark}
		histMu.Unlock()

		keyName := fmt.Sprintf("k%d", rng.Intn(6))
		var dataOp sim.KVOp
		switch seq % 5 {
		case 0:
			dataOp = sim.KVOp{Op: "delete", Key: keyName}
		default:
			dataOp = sim.KVOp{Op: "append", Key: keyName, Value: fmt.Sprintf("e1-%d;", seq)}
		}
		resData, err := primary.Propose(ctx, fmt.Sprintf("e1-data-%d", seq), sim.EncodeKVOp(dataOp), nil)
		if err != nil {
			t.Fatalf("Epoch 1 Propose data %d: %v", seq, err)
		}
		wantResp := model.Apply(dataOp)
		if string(resData.Response) != wantResp {
			t.Fatalf("Epoch 1 data %d resp=%q want=%q", seq, string(resData.Response), wantResp)
		}
	}

	close(stopReaders)
	readWG.Wait()
	select {
	case rerr := <-errCh:
		t.Fatalf("concurrent replica linearizability check failed: %v", rerr)
	default:
	}

	// Verify both replicas match KVModel 100% via ReadLinearizable at end of Phase 1.
	for _, rep := range replicas {
		if err := rep.host.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}, model.VerifyDB); err != nil {
			t.Fatalf("Phase 1 %s linearizable VerifyDB failed: %v", rep.name, err)
		}
	}

	// Phase 2: Write a final tail burst right before abrupt Primary crash so
	// Standbys must seal + drain any unapplied Epoch 1 tail records!
	for i := 26; i <= 30; i++ {
		op := sim.KVOp{Op: "append", Key: fmt.Sprintf("tail-%d", i%3), Value: fmt.Sprintf("pre-crash-%d;", i)}
		if _, err := primary.Propose(ctx, fmt.Sprintf("e1-tail-%d", i), sim.EncodeKVOp(op), nil); err != nil {
			t.Fatalf("pre-crash Propose %d: %v", i, err)
		}
		model.Apply(op)
	}

	// Abruptly crash Primary (close local TreeDB only, leaving sk1 quorum alive).
	if err := primary.CloseLocalOnly(); err != nil {
		t.Fatalf("primary.CloseLocalOnly: %v", err)
	}
	primaryClosed = true

	// Provision Epoch 2 Safekeeper quorum.
	sk2 := newSimSafekeeper(t, ctx, partID, 2, seed+2)
	defer func() { _ = sk2.Close() }()

	// Promote Warm Standby #1 to Primary on Epoch 2 with ZERO snapshot archive/object
	// downloads (at most 1 lightweight manifest.json pointer ETag refresh)!
	objReadsBeforePromote := backend.snapshotObjectReads.Load()
	manifestReadsBeforePromote := backend.manifestReads.Load()
	if err := standby1.PromoteToPrimary(ctx, sk2); err != nil {
		t.Fatalf("standby1.PromoteToPrimary(sk2): %v", err)
	}
	if delta := backend.snapshotObjectReads.Load() - objReadsBeforePromote; delta != 0 {
		t.Fatalf("PromoteToPrimary downloaded %d snapshot archive/data objects, want 0", delta)
	}
	if delta := backend.manifestReads.Load() - manifestReadsBeforePromote; delta > 1 {
		t.Fatalf("PromoteToPrimary read manifest.json %d times, want <= 1", delta)
	}
	if standby1.Role() != virtuallog.RolePrimary {
		t.Fatalf("standby1 Role() = %q, want RolePrimary", standby1.Role())
	}
	if standby1.VirtualLog().Epoch() != 2 {
		t.Fatalf("standby1 Epoch() = %d, want 2", standby1.VirtualLog().Epoch())
	}
	if standby1.CurrentETag() != initialETag {
		t.Fatalf("standby1 CurrentETag() = %q, want %q", standby1.CurrentETag(), initialETag)
	}

	// Verify 0 committed Epoch 1 writes were lost on promoted Standby #1.
	if err := standby1.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, model.VerifyDB); err != nil {
		t.Fatalf("promoted standby1 VerifyDB after Epoch 1 drain failed: %v", err)
	}

	// Verify old Epoch 1 Safekeeper Loglet is durably fenced (rejects late writes).
	if _, err := sk1.Append(ctx, replication.CommandEnvelope{
		Watermark:      replication.Watermark{PartitionID: partID, Epoch: 1},
		IdempotencyKey: "zombie-old-primary",
		Payload:        sim.EncodeKVOp(sim.KVOp{Op: "put", Key: "zombie", Value: "BAD"}),
	}); !errors.Is(err, virtuallog.ErrEpochSealed) {
		t.Fatalf("expected Epoch 1 Safekeeper to be fenced with ErrEpochSealed, got %v", err)
	}

	// Promoted Standby #1 writes Epoch 2 batch immediately!
	var epoch2MidWM replication.Watermark
	for i := 1; i <= 10; i++ {
		op := sim.KVOp{Op: "append", Key: fmt.Sprintf("k%d", i%4), Value: fmt.Sprintf("e2-%d;", i)}
		res, err := standby1.Propose(ctx, fmt.Sprintf("e2-op-%d", i), sim.EncodeKVOp(op), nil)
		if err != nil {
			t.Fatalf("promoted standby1 Propose e2-%d: %v", i, err)
		}
		wantResp := model.Apply(op)
		if string(res.Response) != wantResp || res.Watermark.Epoch != 2 {
			t.Fatalf("Epoch 2 Propose %d resp=%q wm=%+v want=%q", i, string(res.Response), res.Watermark, wantResp)
		}
		epoch2MidWM = res.Watermark
	}

	// Before Standby #2 transitions off sealed Epoch 1, ReadLinearizable MUST
	// fail closed with ErrEpochSealed rather than serving stale pre-Epoch-2 state!
	if err := standby2.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}, func(_ *treedb.DB) error {
		return nil
	}); !errors.Is(err, virtuallog.ErrEpochSealed) {
		t.Fatalf("expected stale Epoch 1 standby2 ReadLinearizable to fail with ErrEpochSealed, got %v", err)
	}

	// Transition Warm Standby #2 smoothly to Epoch 2 via FollowEpoch (staying RoleFollower).
	if err := standby2.FollowEpoch(ctx, sk2); err != nil {
		t.Fatalf("standby2.FollowEpoch(sk2): %v", err)
	}
	if standby2.Role() != virtuallog.RoleFollower {
		t.Fatalf("standby2 Role() = %q, want RoleFollower", standby2.Role())
	}
	if standby2.VirtualLog().Epoch() != 2 {
		t.Fatalf("standby2 Epoch() = %d, want 2", standby2.VirtualLog().Epoch())
	}

	// Now that Standby #2 follows Epoch 2, ReadLinearizable MUST succeed and see
	// all Epoch 1 + Epoch 2 writes!
	if err := standby2.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}, model.VerifyDB); err != nil {
		t.Fatalf("standby2 ReadLinearizable after FollowEpoch failed: %v", err)
	}

	// Standby #2 MUST already have all Epoch 1 + Epoch 2 writes through epoch2MidWM.
	if err := standby2.Read(ctx, virtuallog.ReadOptions{
		Consistency: virtuallog.ReadSession,
		MinEpoch:    epoch2MidWM.Epoch,
		MinIndex:    epoch2MidWM.Index,
	}, model.VerifyDB); err != nil {
		t.Fatalf("standby2 ReadSession after FollowEpoch failed: %v", err)
	}

	// Write a second Epoch 2 batch and verify Standby #2's restarted background
	// tailer continuously replicates Epoch 2 writes and passes ReadLinearizable.
	for i := 11; i <= 20; i++ {
		op := sim.KVOp{Op: "append", Key: fmt.Sprintf("k%d", i%4), Value: fmt.Sprintf("e2-%d;", i)}
		res, err := standby1.Propose(ctx, fmt.Sprintf("e2-op-%d", i), sim.EncodeKVOp(op), nil)
		if err != nil {
			t.Fatalf("promoted standby1 Propose e2-%d: %v", i, err)
		}
		model.Apply(op)

		// Exercise ReadSession on Standby #2 for every few writes.
		if i%5 == 0 {
			if err := standby2.Read(ctx, virtuallog.ReadOptions{
				Consistency: virtuallog.ReadSession,
				MinEpoch:    res.Watermark.Epoch,
				MinIndex:    res.Watermark.Index,
			}, model.VerifyDB); err != nil {
				t.Fatalf("standby2 ReadSession at e2-%d failed: %v", i, err)
			}
		}
	}

	// Final 100% linearizability verification on both promoted Primary and Standby #2.
	if err := standby1.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}, model.VerifyDB); err != nil {
		t.Fatalf("final standby1 VerifyDB failed: %v", err)
	}
	if err := standby2.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}, model.VerifyDB); err != nil {
		t.Fatalf("final standby2 VerifyDB failed: %v", err)
	}
}

// TestSim_NoS3SelfHostedPrimaryAndWarmStandbyFailover verifies Mode A (no
// object-store snapshot backend, AllowNoSnapshotBackend: true) across real
// Safekeeper epochs with Primary -> Standby promotion and follower FollowEpoch.
func TestSim_NoS3SelfHostedPrimaryAndWarmStandbyFailover(t *testing.T) {
	const (
		seed   int64 = 2026121502
		partID       = "sim-nos3-p1"
	)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	sk1 := newSimSafekeeper(t, ctx, partID, 1, seed+1)
	defer func() { _ = sk1.Close() }()

	primary, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            partID,
		OwnerID:                "node-a",
		DBDir:                  filepath.Join(t.TempDir(), "node-a"),
		AllowNoSnapshotBackend: true,
		Loglet:                 sk1,
		ApplyFuncFactory:       sim.NewKVApplyFunc,
		ApplierOpts:            replication.Options{Sync: true},
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost no-S3 primary: %v", err)
	}
	defer func() { _ = primary.CloseLocalOnly() }()

	standby, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            partID,
		OwnerID:                "node-b",
		DBDir:                  filepath.Join(t.TempDir(), "node-b"),
		AllowNoSnapshotBackend: true,
		Loglet:                 sk1,
		ApplyFuncFactory:       sim.NewKVApplyFunc,
		ApplierOpts:            replication.Options{Sync: true},
	}, virtuallog.ReplicaOptions{
		PollInterval:     5 * time.Millisecond,
		AutoStartTailing: true,
	})
	if err != nil {
		t.Fatalf("OpenReplicaHost no-S3 standby: %v", err)
	}
	defer func() { _ = standby.CloseLocalOnly() }()

	model := sim.NewKVModel()
	for i := 1; i <= 10; i++ {
		op := sim.KVOp{Op: "append", Key: fmt.Sprintf("k%d", i%3), Value: fmt.Sprintf("a%d;", i)}
		if _, err := primary.Propose(ctx, fmt.Sprintf("nos3-e1-%d", i), sim.EncodeKVOp(op), nil); err != nil {
			t.Fatalf("no-S3 Propose e1-%d: %v", i, err)
		}
		model.Apply(op)
	}

	sk2 := newSimSafekeeper(t, ctx, partID, 2, seed+2)
	defer func() { _ = sk2.Close() }()

	if err := standby.PromoteToPrimary(ctx, sk2); err != nil {
		t.Fatalf("no-S3 standby PromoteToPrimary: %v", err)
	}
	for i := 1; i <= 5; i++ {
		op := sim.KVOp{Op: "append", Key: fmt.Sprintf("k%d", i%3), Value: fmt.Sprintf("b%d;", i)}
		if _, err := standby.Propose(ctx, fmt.Sprintf("nos3-e2-%d", i), sim.EncodeKVOp(op), nil); err != nil {
			t.Fatalf("no-S3 promoted Propose e2-%d: %v", i, err)
		}
		model.Apply(op)
	}

	if err := standby.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}, model.VerifyDB); err != nil {
		t.Fatalf("no-S3 promoted VerifyDB: %v", err)
	}
}

// TestSim_S3CASStaleEpochReadLinearizableFencedAndFollowEpoch verifies that on
// TierColdS3CAS:
//  1. A ReadOnly follower on an unsealed Epoch 1 cannot PromoteToPrimary (fails
//     closed with ErrFenced).
//  2. Sealing Epoch 1 causes stale Epoch 1 ReadLinearizable to fail closed with
//     ErrEpochSealed.
//  3. Advancing the S3CAS epoch manifest to Epoch 2 causes stale Epoch 1
//     ReadLinearizable to fail closed with ErrFenced.
//  4. Calling FollowEpoch(ctx, epoch2Reader) smoothly transitions followers to
//     Epoch 2 so ReadLinearizable succeeds and observes Epoch 2 writes.
func TestSim_S3CASStaleEpochReadLinearizableFencedAndFollowEpoch(t *testing.T) {
	const (
		seed   int64 = 2026121503
		partID       = "sim-s3cas-replica-p1"
		prefix       = "cluster/sim-s3cas-replica-p1"
	)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	backend := sim.NewFaultyBackend(seed)
	model := sim.NewKVModel()

	s3PrimaryE1, err := s3cas.Open(ctx, s3cas.Config{
		PartitionID: partID,
		Epoch:       1,
		OwnerID:     "primary-e1",
		Prefix:      prefix,
		Backend:     backend,
	})
	if err != nil {
		t.Fatalf("s3cas.Open primary epoch 1: %v", err)
	}
	defer func() { _ = s3PrimaryE1.Close() }()

	primary, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:      partID,
		OwnerID:          "primary-e1",
		DBDir:            filepath.Join(t.TempDir(), "primary"),
		Backend:          backend,
		Prefix:           prefix,
		Loglet:           s3PrimaryE1,
		ApplyFuncFactory: sim.NewKVApplyFunc,
		ApplierOpts:      replication.Options{Sync: true},
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost s3cas primary: %v", err)
	}
	defer func() { _ = primary.CloseLocalOnly() }()

	for i := 1; i <= 2; i++ {
		op := sim.KVOp{Op: "put", Key: fmt.Sprintf("k%d", i), Value: fmt.Sprintf("v%d", i)}
		if _, err := primary.Propose(ctx, fmt.Sprintf("e1-%d", i), sim.EncodeKVOp(op), nil); err != nil {
			t.Fatalf("Propose e1-%d: %v", i, err)
		}
		model.Apply(op)
	}
	if _, _, err := primary.CheckpointCut(ctx); err != nil {
		t.Fatalf("CheckpointCut: %v", err)
	}

	// Open two ReadOnly S3CAS Epoch 1 followers:
	// - standbySealed will test ReadLinearizable -> ErrEpochSealed right after Epoch 1 is sealed.
	// - standbySuperseded will test ReadLinearizable -> ErrFenced after Epoch 2 claims the manifest.
	roE1a, err := s3cas.Open(ctx, s3cas.Config{
		PartitionID: partID,
		Epoch:       1,
		Prefix:      prefix,
		Backend:     backend,
		ReadOnly:    true,
	})
	if err != nil {
		t.Fatalf("s3cas.Open roE1a: %v", err)
	}
	defer func() { _ = roE1a.Close() }()

	roE1b, err := s3cas.Open(ctx, s3cas.Config{
		PartitionID: partID,
		Epoch:       1,
		Prefix:      prefix,
		Backend:     backend,
		ReadOnly:    true,
	})
	if err != nil {
		t.Fatalf("s3cas.Open roE1b: %v", err)
	}
	defer func() { _ = roE1b.Close() }()

	standbySealed, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:      partID,
		OwnerID:          "standby-sealed",
		DBDir:            filepath.Join(t.TempDir(), "standby-sealed"),
		Backend:          backend,
		Prefix:           prefix,
		Loglet:           roE1a,
		ApplyFuncFactory: sim.NewKVApplyFunc,
		ApplierOpts:      replication.Options{Sync: true},
	}, virtuallog.ReplicaOptions{AutoStartTailing: false})
	if err != nil {
		t.Fatalf("OpenReplicaHost standbySealed: %v", err)
	}
	defer func() { _ = standbySealed.CloseLocalOnly() }()

	standbySuperseded, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:      partID,
		OwnerID:          "standby-superseded",
		DBDir:            filepath.Join(t.TempDir(), "standby-superseded"),
		Backend:          backend,
		Prefix:           prefix,
		Loglet:           roE1b,
		ApplyFuncFactory: sim.NewKVApplyFunc,
		ApplierOpts:      replication.Options{Sync: true},
	}, virtuallog.ReplicaOptions{AutoStartTailing: false})
	if err != nil {
		t.Fatalf("OpenReplicaHost standbySuperseded: %v", err)
	}
	defer func() { _ = standbySuperseded.CloseLocalOnly() }()

	// Write WAL-only Epoch 1 record after snapshot cut; ReadLinearizable succeeds while Epoch 1 is active.
	op3 := sim.KVOp{Op: "put", Key: "k3", Value: "v3"}
	if _, err := primary.Propose(ctx, "e1-3", sim.EncodeKVOp(op3), nil); err != nil {
		t.Fatalf("Propose e1-3: %v", err)
	}
	model.Apply(op3)

	if err := standbySealed.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}, model.VerifyDB); err != nil {
		t.Fatalf("active Epoch 1 standbySealed ReadLinearizable failed: %v", err)
	}
	if err := standbySuperseded.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}, model.VerifyDB); err != nil {
		t.Fatalf("active Epoch 1 standbySuperseded ReadLinearizable failed: %v", err)
	}

	// 1a. Passing a ReadOnly successor Loglet to PromoteToPrimary fails upfront
	//     with ErrInvalidConfig BEFORE attempting to seal oldLoglet.
	roE2Pre, err := s3cas.Open(ctx, s3cas.Config{
		PartitionID: partID,
		Epoch:       2,
		Prefix:      prefix,
		Backend:     backend,
		ReadOnly:    true,
	})
	if err != nil {
		t.Fatalf("s3cas.Open roE2Pre: %v", err)
	}
	defer func() { _ = roE2Pre.Close() }()

	if err := standbySealed.PromoteToPrimary(ctx, roE2Pre); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("expected PromoteToPrimary with ReadOnly successor to fail with ErrInvalidConfig, got %v", err)
	}
	if standbySealed.Role() != virtuallog.RoleFollower || standbySealed.VirtualLog().Epoch() != 1 {
		t.Fatalf("unexpected standbySealed state after ReadOnly successor rejection: role=%q epoch=%d", standbySealed.Role(), standbySealed.VirtualLog().Epoch())
	}

	// 1b. Passing a writable successor Loglet while oldLoglet is a ReadOnly
	//     unsealed S3CAS handle fails closed at Seal() with ErrFenced.
	writableE2 := newSimSafekeeper(t, ctx, partID, 2, seed+10)
	defer func() { _ = writableE2.Close() }()
	if err := standbySealed.PromoteToPrimary(ctx, writableE2); !errors.Is(err, virtuallog.ErrFenced) {
		t.Fatalf("expected ReadOnly unsealed PromoteToPrimary to fail closed with ErrFenced, got %v", err)
	}
	if standbySealed.Role() != virtuallog.RoleFollower || standbySealed.VirtualLog().Epoch() != 1 {
		t.Fatalf("unexpected standbySealed state after fenced PromoteToPrimary: role=%q epoch=%d", standbySealed.Role(), standbySealed.VirtualLog().Epoch())
	}

	// Open a seal-capable warm standby sharing s3PrimaryE1 for promotion, and crash primary locally.
	standbyPromote, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:      partID,
		OwnerID:          "standby-promote",
		DBDir:            filepath.Join(t.TempDir(), "standby-promote"),
		Backend:          backend,
		Prefix:           prefix,
		Loglet:           s3PrimaryE1,
		ApplyFuncFactory: sim.NewKVApplyFunc,
		ApplierOpts:      replication.Options{Sync: true},
	}, virtuallog.ReplicaOptions{AutoStartTailing: false})
	if err != nil {
		t.Fatalf("OpenReplicaHost standbyPromote: %v", err)
	}
	defer func() { _ = standbyPromote.CloseLocalOnly() }()

	if err := primary.CloseLocalOnly(); err != nil {
		t.Fatalf("primary.CloseLocalOnly: %v", err)
	}

	// 1. Seal Epoch 1 first -> standbySealed ReadLinearizable MUST fail with ErrEpochSealed.
	if _, err := s3PrimaryE1.Seal(ctx); err != nil {
		t.Fatalf("s3PrimaryE1.Seal: %v", err)
	}
	if err := standbySealed.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}, func(_ *treedb.DB) error {
		return nil
	}); !errors.Is(err, virtuallog.ErrEpochSealed) {
		t.Fatalf("expected sealed S3CAS Epoch 1 ReadLinearizable to return ErrEpochSealed, got %v", err)
	}

	// 2. Claim Epoch 2 in S3CAS and promote standbyPromote to Primary on Epoch 2.
	s3Epoch2, err := s3cas.Open(ctx, s3cas.Config{
		PartitionID: partID,
		Epoch:       2,
		OwnerID:     "standby-promote",
		Prefix:      prefix,
		Backend:     backend,
	})
	if err != nil {
		t.Fatalf("s3cas.Open epoch 2: %v", err)
	}
	defer func() { _ = s3Epoch2.Close() }()

	if err := standbyPromote.PromoteToPrimary(ctx, s3Epoch2); err != nil {
		t.Fatalf("standbyPromote.PromoteToPrimary(s3Epoch2): %v", err)
	}

	op4 := sim.KVOp{Op: "put", Key: "k4", Value: "v4-epoch2"}
	if _, err := standbyPromote.Propose(ctx, "e2-1", sim.EncodeKVOp(op4), nil); err != nil {
		t.Fatalf("standbyPromote Propose e2-1: %v", err)
	}
	model.Apply(op4)

	// 3. standbySuperseded (still holding unsealed Epoch 1 ReadOnly handle) observes
	//    remote manifest Epoch 2 != 1 and MUST fail closed with ErrFenced!
	if err := standbySuperseded.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}, func(_ *treedb.DB) error {
		return nil
	}); !errors.Is(err, virtuallog.ErrFenced) {
		t.Fatalf("expected superseded S3CAS Epoch 1 ReadLinearizable to return ErrFenced, got %v", err)
	}

	// 4. Both followers transition smoothly to Epoch 2 via FollowEpoch -> ReadLinearizable succeeds!
	roE2, err := s3cas.Open(ctx, s3cas.Config{
		PartitionID: partID,
		Epoch:       2,
		Prefix:      prefix,
		Backend:     backend,
		ReadOnly:    true,
	})
	if err != nil {
		t.Fatalf("s3cas.Open roE2: %v", err)
	}
	defer func() { _ = roE2.Close() }()

	if err := standbySealed.FollowEpoch(ctx, roE2); err != nil {
		t.Fatalf("standbySealed.FollowEpoch(roE2): %v", err)
	}
	if err := standbySuperseded.FollowEpoch(ctx, roE2); err != nil {
		t.Fatalf("standbySuperseded.FollowEpoch(roE2): %v", err)
	}

	if err := standbySealed.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}, model.VerifyDB); err != nil {
		t.Fatalf("standbySealed ReadLinearizable after FollowEpoch failed: %v", err)
	}
	if err := standbySuperseded.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}, model.VerifyDB); err != nil {
		t.Fatalf("standbySuperseded ReadLinearizable after FollowEpoch failed: %v", err)
	}
}

// TestSim_S3CASLaggingFollowerDrainsSealedEpochManifestAndFailsClosedIfMissing
// verifies that:
//  1. A lagging S3CAS follower opened at Epoch 1 Index 2 (which never observed
//     Epoch 1 Index 3 before Epoch 2 rolled epoch_manifest.json) drains Index 3
//     cleanly via the authoritative <prefix>/wal/sealed_epoch_1.json snapshot
//     during FollowEpoch and applies Epoch 2 writes with zero lost writes.
//  2. If sealed_epoch_1.json is missing after epoch_manifest.json rolled to
//     Epoch 2 on a lagging unsealed handle, FollowEpoch fails closed with
//     ErrFenced rather than silently falling back to a stale local manifest.
func TestSim_S3CASLaggingFollowerDrainsSealedEpochManifestAndFailsClosedIfMissing(t *testing.T) {
	const (
		seed   int64 = 2026121504
		partID       = "sim-s3cas-lag-p1"
		prefix       = "cluster/sim-s3cas-lag-p1"
	)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	backend := sim.NewFaultyBackend(seed)
	model := sim.NewKVModel()

	s3PrimaryE1, err := s3cas.Open(ctx, s3cas.Config{
		PartitionID: partID,
		Epoch:       1,
		OwnerID:     "primary-e1",
		Prefix:      prefix,
		Backend:     backend,
	})
	if err != nil {
		t.Fatalf("s3cas.Open primary epoch 1: %v", err)
	}
	defer func() { _ = s3PrimaryE1.Close() }()

	primary, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:      partID,
		OwnerID:          "primary-e1",
		DBDir:            filepath.Join(t.TempDir(), "primary"),
		Backend:          backend,
		Prefix:           prefix,
		Loglet:           s3PrimaryE1,
		ApplyFuncFactory: sim.NewKVApplyFunc,
		ApplierOpts:      replication.Options{Sync: true},
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost primary: %v", err)
	}
	defer func() { _ = primary.CloseLocalOnly() }()

	for i := 1; i <= 2; i++ {
		op := sim.KVOp{Op: "put", Key: fmt.Sprintf("k%d", i), Value: fmt.Sprintf("v%d", i)}
		if _, err := primary.Propose(ctx, fmt.Sprintf("e1-%d", i), sim.EncodeKVOp(op), nil); err != nil {
			t.Fatalf("Propose e1-%d: %v", i, err)
		}
		model.Apply(op)
	}
	if _, _, err := primary.CheckpointCut(ctx); err != nil {
		t.Fatalf("CheckpointCut: %v", err)
	}

	// Open two lagging ReadOnly followers at Epoch 1 Index 2 (neither will sync
	// Index 3 before Epoch 2 overwrites epoch_manifest.json).
	roLag, err := s3cas.Open(ctx, s3cas.Config{
		PartitionID: partID,
		Epoch:       1,
		Prefix:      prefix,
		Backend:     backend,
		ReadOnly:    true,
	})
	if err != nil {
		t.Fatalf("s3cas.Open roLag: %v", err)
	}
	defer func() { _ = roLag.Close() }()

	roMissing, err := s3cas.Open(ctx, s3cas.Config{
		PartitionID: partID,
		Epoch:       1,
		Prefix:      prefix,
		Backend:     backend,
		ReadOnly:    true,
	})
	if err != nil {
		t.Fatalf("s3cas.Open roMissing: %v", err)
	}
	defer func() { _ = roMissing.Close() }()

	standbyLag, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:      partID,
		OwnerID:          "standby-lag",
		DBDir:            filepath.Join(t.TempDir(), "standby-lag"),
		Backend:          backend,
		Prefix:           prefix,
		Loglet:           roLag,
		ApplyFuncFactory: sim.NewKVApplyFunc,
		ApplierOpts:      replication.Options{Sync: true},
	}, virtuallog.ReplicaOptions{AutoStartTailing: false})
	if err != nil {
		t.Fatalf("OpenReplicaHost standbyLag: %v", err)
	}
	defer func() { _ = standbyLag.CloseLocalOnly() }()

	standbyMissing, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:      partID,
		OwnerID:          "standby-missing",
		DBDir:            filepath.Join(t.TempDir(), "standby-missing"),
		Backend:          backend,
		Prefix:           prefix,
		Loglet:           roMissing,
		ApplyFuncFactory: sim.NewKVApplyFunc,
		ApplierOpts:      replication.Options{Sync: true},
	}, virtuallog.ReplicaOptions{AutoStartTailing: false})
	if err != nil {
		t.Fatalf("OpenReplicaHost standbyMissing: %v", err)
	}
	defer func() { _ = standbyMissing.CloseLocalOnly() }()

	// Primary commits Epoch 1 Index 3 (never observed by standbyLag/standbyMissing),
	// seals Epoch 1 (persisting sealed_epoch_1.json), and promotes to Epoch 2.
	op3 := sim.KVOp{Op: "put", Key: "k3", Value: "v3-lagging-tail"}
	if _, err := primary.Propose(ctx, "e1-3", sim.EncodeKVOp(op3), nil); err != nil {
		t.Fatalf("Propose e1-3: %v", err)
	}
	model.Apply(op3)

	standbyPromote, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:      partID,
		OwnerID:          "standby-promote",
		DBDir:            filepath.Join(t.TempDir(), "standby-promote"),
		Backend:          backend,
		Prefix:           prefix,
		Loglet:           s3PrimaryE1,
		ApplyFuncFactory: sim.NewKVApplyFunc,
		ApplierOpts:      replication.Options{Sync: true},
	}, virtuallog.ReplicaOptions{AutoStartTailing: false})
	if err != nil {
		t.Fatalf("OpenReplicaHost standbyPromote: %v", err)
	}
	defer func() { _ = standbyPromote.CloseLocalOnly() }()

	if err := primary.CloseLocalOnly(); err != nil {
		t.Fatalf("primary.CloseLocalOnly: %v", err)
	}

	if _, err := s3PrimaryE1.Seal(ctx); err != nil {
		t.Fatalf("s3PrimaryE1.Seal: %v", err)
	}

	s3Epoch2, err := s3cas.Open(ctx, s3cas.Config{
		PartitionID: partID,
		Epoch:       2,
		OwnerID:     "standby-promote",
		Prefix:      prefix,
		Backend:     backend,
	})
	if err != nil {
		t.Fatalf("s3cas.Open epoch 2: %v", err)
	}
	defer func() { _ = s3Epoch2.Close() }()

	if err := standbyPromote.PromoteToPrimary(ctx, s3Epoch2); err != nil {
		t.Fatalf("standbyPromote.PromoteToPrimary(s3Epoch2): %v", err)
	}

	op4 := sim.KVOp{Op: "put", Key: "k4", Value: "v4-epoch2"}
	if _, err := standbyPromote.Propose(ctx, "e2-1", sim.EncodeKVOp(op4), nil); err != nil {
		t.Fatalf("standbyPromote Propose e2-1: %v", err)
	}
	model.Apply(op4)

	roE2, err := s3cas.Open(ctx, s3cas.Config{
		PartitionID: partID,
		Epoch:       2,
		Prefix:      prefix,
		Backend:     backend,
		ReadOnly:    true,
	})
	if err != nil {
		t.Fatalf("s3cas.Open roE2: %v", err)
	}
	defer func() { _ = roE2.Close() }()

	// Case 1: Lagging follower drains Epoch 1 Index 3 cleanly via sealed_epoch_1.json
	// even though epoch_manifest.json already rolled to Epoch 2, and applies Epoch 2 writes!
	if err := standbyLag.FollowEpoch(ctx, roE2); err != nil {
		t.Fatalf("standbyLag.FollowEpoch(roE2): %v", err)
	}
	if err := standbyLag.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}, model.VerifyDB); err != nil {
		t.Fatalf("standbyLag VerifyDB after FollowEpoch failed (lost lagging tail?): %v", err)
	}

	// Case 2: If sealed_epoch_1.json is absent after epoch_manifest.json rolled to
	// Epoch 2 on an unsealed cached handle, FollowEpoch MUST fail closed with ErrFenced!
	sealedKey := s3cas.SealedEpochManifestKey(prefix, 1)
	if err := backend.Delete(ctx, sealedKey); err != nil {
		t.Fatalf("Delete(%q): %v", sealedKey, err)
	}
	if err := standbyMissing.FollowEpoch(ctx, roE2); !errors.Is(err, virtuallog.ErrFenced) {
		t.Fatalf("expected FollowEpoch with missing %q to fail closed with ErrFenced, got %v", sealedKey, err)
	}
	if standbyMissing.VirtualLog().Epoch() != 1 || standbyMissing.Role() != virtuallog.RoleFollower {
		t.Fatalf("unexpected standbyMissing state after fenced FollowEpoch: role=%q epoch=%d", standbyMissing.Role(), standbyMissing.VirtualLog().Epoch())
	}
}

// TestSim_S3CASSealPutIfAbsentNoStaleOverwriteAndReadOnlyIdempotentSeal verifies:
//  1. A stale S3CAS handle whose local l.manifest lags behind remote cannot
//     overwrite <prefix>/wal/sealed_epoch_<E>.json with truncated bytes when
//     calling Seal(ctx) (uses PutIfAbsent + authoritative remote reload).
//  2. An already-sealed ReadOnly S3CAS handle returns the final sealed index
//     idempotently from Seal(ctx) without writing, allowing PromoteToPrimary
//     on a warm standby holding a ReadOnly handle for an already-sealed epoch.
func TestSim_S3CASSealPutIfAbsentNoStaleOverwriteAndReadOnlyIdempotentSeal(t *testing.T) {
	const (
		seed   int64 = 2026121505
		partID       = "sim-s3cas-seal-idem"
		prefix       = "cluster/sim-s3cas-seal-idem"
	)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	backend := sim.NewFaultyBackend(seed)
	model := sim.NewKVModel()

	// ownerA opens Epoch 1 and commits index 1.
	ownerA, err := s3cas.Open(ctx, s3cas.Config{
		PartitionID: partID,
		Epoch:       1,
		OwnerID:     "owner-1",
		Prefix:      prefix,
		Backend:     backend,
	})
	if err != nil {
		t.Fatalf("s3cas.Open ownerA: %v", err)
	}
	defer func() { _ = ownerA.Close() }()

	op1 := sim.KVOp{Op: "put", Key: "k1", Value: "v1"}
	if _, err := ownerA.Append(ctx, replication.CommandEnvelope{
		Watermark:      replication.Watermark{PartitionID: partID, Epoch: 1},
		IdempotencyKey: "e1-1",
		Payload:        sim.EncodeKVOp(op1),
	}); err != nil {
		t.Fatalf("ownerA Append 1: %v", err)
	}
	model.Apply(op1)

	// ownerB adopts Epoch 1 (same ownerID), commits indices 2 & 3, and seals Epoch 1.
	ownerB, err := s3cas.Open(ctx, s3cas.Config{
		PartitionID: partID,
		Epoch:       1,
		OwnerID:     "owner-1",
		Prefix:      prefix,
		Backend:     backend,
	})
	if err != nil {
		t.Fatalf("s3cas.Open ownerB: %v", err)
	}
	defer func() { _ = ownerB.Close() }()

	for i := 2; i <= 3; i++ {
		op := sim.KVOp{Op: "put", Key: fmt.Sprintf("k%d", i), Value: fmt.Sprintf("v%d", i)}
		if _, err := ownerB.Append(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: partID, Epoch: 1},
			IdempotencyKey: fmt.Sprintf("e1-%d", i),
			Payload:        sim.EncodeKVOp(op),
		}); err != nil {
			t.Fatalf("ownerB Append %d: %v", i, err)
		}
		model.Apply(op)
	}

	sealedIdx, err := ownerB.Seal(ctx)
	if err != nil || sealedIdx != 3 {
		t.Fatalf("ownerB.Seal: idx=%d err=%v, want idx=3 err=nil", sealedIdx, err)
	}

	// Open a ReadOnly handle for already-sealed Epoch 1 BEFORE testing stale ownerA.
	roSealedE1, err := s3cas.Open(ctx, s3cas.Config{
		PartitionID: partID,
		Epoch:       1,
		Prefix:      prefix,
		Backend:     backend,
		ReadOnly:    true,
	})
	if err != nil {
		t.Fatalf("s3cas.Open roSealedE1: %v", err)
	}
	defer func() { _ = roSealedE1.Close() }()

	// 1. Stale ownerA (still caching LastIndex=1) hits ErrEpochSealed on Append
	//    (which sets ownerA.sealed=true without updating ownerA.manifest) and then
	//    calls Seal(ctx). It MUST NOT overwrite sealed_epoch_1.json with LastIndex=1!
	if _, err := ownerA.Append(ctx, replication.CommandEnvelope{
		Watermark:      replication.Watermark{PartitionID: partID, Epoch: 1},
		IdempotencyKey: "stale-after-seal",
		Payload:        sim.EncodeKVOp(sim.KVOp{Op: "put", Key: "bad", Value: "bad"}),
	}); !errors.Is(err, virtuallog.ErrEpochSealed) && !errors.Is(err, virtuallog.ErrFenced) {
		t.Fatalf("expected stale ownerA Append to fail with ErrEpochSealed or ErrFenced, got %v", err)
	}

	if gotIdx, sealErr := ownerA.Seal(ctx); sealErr == nil && gotIdx != 3 {
		t.Fatalf("stale ownerA.Seal returned truncated index %d, want 3", gotIdx)
	}

	rawArchive, err := backend.Get(ctx, s3cas.SealedEpochManifestKey(prefix, 1))
	if err != nil {
		t.Fatalf("Get sealed_epoch_1.json: %v", err)
	}
	var archived s3cas.EpochManifest
	if err := json.Unmarshal(rawArchive, &archived); err != nil {
		t.Fatalf("Unmarshal sealed_epoch_1.json: %v", err)
	}
	if !archived.Sealed || archived.LastIndex != 3 {
		t.Fatalf("sealed_epoch_1.json was corrupted/truncated: %+v", archived)
	}

	// 2. ReadOnly handle on already-sealed Epoch 1 returns (3, nil) idempotently
	//    from Seal(ctx) without writing, and PromoteToPrimary succeeds cleanly!
	roIdx, err := roSealedE1.Seal(ctx)
	if err != nil || roIdx != 3 {
		t.Fatalf("roSealedE1.Seal: idx=%d err=%v, want idx=3 err=nil", roIdx, err)
	}

	standbyRO, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:      partID,
		OwnerID:          "standby-ro-promote",
		DBDir:            filepath.Join(t.TempDir(), "standby-ro"),
		Backend:          backend,
		Prefix:           prefix,
		Loglet:           roSealedE1,
		ApplyFuncFactory: sim.NewKVApplyFunc,
		ApplierOpts:      replication.Options{Sync: true},
	}, virtuallog.ReplicaOptions{AutoStartTailing: false})
	if err != nil {
		t.Fatalf("OpenReplicaHost standbyRO: %v", err)
	}
	defer func() { _ = standbyRO.CloseLocalOnly() }()

	s3Epoch2, err := s3cas.Open(ctx, s3cas.Config{
		PartitionID: partID,
		Epoch:       2,
		OwnerID:     "standby-ro-promote",
		Prefix:      prefix,
		Backend:     backend,
	})
	if err != nil {
		t.Fatalf("s3cas.Open epoch 2: %v", err)
	}
	defer func() { _ = s3Epoch2.Close() }()

	if err := standbyRO.PromoteToPrimary(ctx, s3Epoch2); err != nil {
		t.Fatalf("standbyRO.PromoteToPrimary on already-sealed ReadOnly epoch 1: %v", err)
	}
	op4 := sim.KVOp{Op: "put", Key: "k4", Value: "v4-e2"}
	if _, err := standbyRO.Propose(ctx, "e2-1", sim.EncodeKVOp(op4), nil); err != nil {
		t.Fatalf("standbyRO Propose e2-1: %v", err)
	}
	model.Apply(op4)

	if err := standbyRO.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}, model.VerifyDB); err != nil {
		t.Fatalf("standbyRO VerifyDB after PromoteToPrimary: %v", err)
	}
}

// TestSim_S3CASPromoteUnsealedEpochPreOpenedAndWithFactory verifies both ways
// to promote a warm standby off an unsealed S3CAS Epoch 1:
//  1. Pre-opened s3cas.Open(Epoch: 2) before PromoteToPrimary (archiving
//     unsealed Epoch 1 into sealed_epoch_1.json via PutIfAbsent, draining its
//     complete tail, and failing closed with ErrFenced if Epoch 3 already won).
//  2. PromoteToPrimaryWithFactory sealing & draining Epoch 1 BEFORE opening
//     s3cas.Open(Epoch: 2).
func TestSim_S3CASPromoteUnsealedEpochPreOpenedAndWithFactory(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	t.Run("PreOpenedEpoch2DrainsUnsealedTail", func(t *testing.T) {
		const (
			partID = "sim-s3cas-unsealed-pre"
			prefix = "cluster/sim-s3cas-unsealed-pre"
		)
		backend := sim.NewFaultyBackend(2026121506)
		model := sim.NewKVModel()

		s3E1, err := s3cas.Open(ctx, s3cas.Config{
			PartitionID: partID,
			Epoch:       1,
			OwnerID:     "primary-e1",
			Prefix:      prefix,
			Backend:     backend,
		})
		if err != nil {
			t.Fatalf("s3cas.Open e1: %v", err)
		}
		defer func() { _ = s3E1.Close() }()

		primary, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID:      partID,
			OwnerID:          "primary-e1",
			DBDir:            filepath.Join(t.TempDir(), "primary"),
			Backend:          backend,
			Prefix:           prefix,
			Loglet:           s3E1,
			ApplyFuncFactory: sim.NewKVApplyFunc,
			ApplierOpts:      replication.Options{Sync: true},
		})
		if err != nil {
			t.Fatalf("OpenPartitionHost primary: %v", err)
		}
		defer func() { _ = primary.CloseLocalOnly() }()

		for i := 1; i <= 2; i++ {
			op := sim.KVOp{Op: "put", Key: fmt.Sprintf("k%d", i), Value: fmt.Sprintf("v%d", i)}
			if _, err := primary.Propose(ctx, fmt.Sprintf("e1-%d", i), sim.EncodeKVOp(op), nil); err != nil {
				t.Fatalf("Propose e1-%d: %v", i, err)
			}
			model.Apply(op)
		}
		if _, _, err := primary.CheckpointCut(ctx); err != nil {
			t.Fatalf("CheckpointCut: %v", err)
		}

		// Standby mounts Cut A on unsealed Epoch 1 BEFORE k3 is written.
		standby, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID:      partID,
			OwnerID:          "standby-1",
			DBDir:            filepath.Join(t.TempDir(), "standby"),
			Backend:          backend,
			Prefix:           prefix,
			Loglet:           s3E1,
			ApplyFuncFactory: sim.NewKVApplyFunc,
			ApplierOpts:      replication.Options{Sync: true},
		}, virtuallog.ReplicaOptions{AutoStartTailing: false})
		if err != nil {
			t.Fatalf("OpenReplicaHost standby: %v", err)
		}
		defer func() { _ = standby.CloseLocalOnly() }()

		// Primary commits WAL-only k3 on unsealed Epoch 1 and crashes locally.
		op3 := sim.KVOp{Op: "put", Key: "k3", Value: "v3-unsealed-tail"}
		if _, err := primary.Propose(ctx, "e1-3", sim.EncodeKVOp(op3), nil); err != nil {
			t.Fatalf("Propose e1-3: %v", err)
		}
		model.Apply(op3)
		if err := primary.CloseLocalOnly(); err != nil {
			t.Fatalf("primary.CloseLocalOnly: %v", err)
		}

		// Caller opens s3cas Epoch 2 BEFORE PromoteToPrimary (without sealing E1 first!).
		s3E2, err := s3cas.Open(ctx, s3cas.Config{
			PartitionID: partID,
			Epoch:       2,
			OwnerID:     "standby-1",
			Prefix:      prefix,
			Backend:     backend,
		})
		if err != nil {
			t.Fatalf("s3cas.Open e2 over unsealed e1: %v", err)
		}
		defer func() { _ = s3E2.Close() }()

		if err := standby.PromoteToPrimary(ctx, s3E2); err != nil {
			t.Fatalf("standby.PromoteToPrimary(pre-opened s3E2): %v", err)
		}
		if standby.Role() != virtuallog.RolePrimary || standby.VirtualLog().Epoch() != 2 {
			t.Fatalf("post-promote state: role=%q epoch=%d", standby.Role(), standby.VirtualLog().Epoch())
		}

		// Verify unsealed Epoch 1 tail (k3) was drained completely + Epoch 2 writes succeed!
		op4 := sim.KVOp{Op: "put", Key: "k4", Value: "v4-e2"}
		if _, err := standby.Propose(ctx, "e2-1", sim.EncodeKVOp(op4), nil); err != nil {
			t.Fatalf("standby Propose e2-1: %v", err)
		}
		model.Apply(op4)

		if err := standby.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}, model.VerifyDB); err != nil {
			t.Fatalf("promoted standby VerifyDB failed: %v", err)
		}
	})

	t.Run("PreOpenedEpoch2SupersededByEpoch3FailsClosed", func(t *testing.T) {
		const (
			partID = "sim-s3cas-unsealed-fenced"
			prefix = "cluster/sim-s3cas-unsealed-fenced"
		)
		backend := sim.NewFaultyBackend(2026121507)

		s3E1, err := s3cas.Open(ctx, s3cas.Config{
			PartitionID: partID,
			Epoch:       1,
			OwnerID:     "primary-e1",
			Prefix:      prefix,
			Backend:     backend,
		})
		if err != nil {
			t.Fatalf("s3cas.Open e1: %v", err)
		}
		defer func() { _ = s3E1.Close() }()

		standby, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID:      partID,
			OwnerID:          "standby-e2",
			DBDir:            filepath.Join(t.TempDir(), "standby"),
			Backend:          backend,
			Prefix:           prefix,
			Loglet:           s3E1,
			ApplyFuncFactory: sim.NewKVApplyFunc,
			ApplierOpts:      replication.Options{Sync: true},
		}, virtuallog.ReplicaOptions{AutoStartTailing: false})
		if err != nil {
			t.Fatalf("OpenReplicaHost standby: %v", err)
		}
		defer func() { _ = standby.CloseLocalOnly() }()

		// Pre-open Epoch 2, then a competing owner claims Epoch 3 before PromoteToPrimary(s3E2).
		s3E2, err := s3cas.Open(ctx, s3cas.Config{
			PartitionID: partID,
			Epoch:       2,
			OwnerID:     "standby-e2",
			Prefix:      prefix,
			Backend:     backend,
		})
		if err != nil {
			t.Fatalf("s3cas.Open e2: %v", err)
		}
		defer func() { _ = s3E2.Close() }()

		s3E3, err := s3cas.Open(ctx, s3cas.Config{
			PartitionID: partID,
			Epoch:       3,
			OwnerID:     "competing-e3",
			Prefix:      prefix,
			Backend:     backend,
		})
		if err != nil {
			t.Fatalf("s3cas.Open e3: %v", err)
		}
		defer func() { _ = s3E3.Close() }()

		if err := standby.PromoteToPrimary(ctx, s3E2); !errors.Is(err, virtuallog.ErrFenced) {
			t.Fatalf("expected PromoteToPrimary(superseded s3E2) to fail closed with ErrFenced, got %v", err)
		}
		if standby.Role() != virtuallog.RoleFollower {
			t.Fatalf("standby Role() = %q, want RoleFollower", standby.Role())
		}
	})

	t.Run("PromoteToPrimaryWithFactorySealsBeforeClaiming", func(t *testing.T) {
		const (
			partID = "sim-s3cas-factory"
			prefix = "cluster/sim-s3cas-factory"
		)
		backend := sim.NewFaultyBackend(2026121508)
		model := sim.NewKVModel()

		s3E1, err := s3cas.Open(ctx, s3cas.Config{
			PartitionID: partID,
			Epoch:       1,
			OwnerID:     "primary-e1",
			Prefix:      prefix,
			Backend:     backend,
		})
		if err != nil {
			t.Fatalf("s3cas.Open e1: %v", err)
		}
		defer func() { _ = s3E1.Close() }()

		primary, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID:      partID,
			OwnerID:          "primary-e1",
			DBDir:            filepath.Join(t.TempDir(), "primary"),
			Backend:          backend,
			Prefix:           prefix,
			Loglet:           s3E1,
			ApplyFuncFactory: sim.NewKVApplyFunc,
			ApplierOpts:      replication.Options{Sync: true},
		})
		if err != nil {
			t.Fatalf("OpenPartitionHost primary: %v", err)
		}
		defer func() { _ = primary.CloseLocalOnly() }()

		op1 := sim.KVOp{Op: "put", Key: "k1", Value: "v1"}
		if _, err := primary.Propose(ctx, "e1-1", sim.EncodeKVOp(op1), nil); err != nil {
			t.Fatalf("Propose e1-1: %v", err)
		}
		model.Apply(op1)
		if _, _, err := primary.CheckpointCut(ctx); err != nil {
			t.Fatalf("CheckpointCut: %v", err)
		}

		standby, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID:      partID,
			OwnerID:          "standby-factory",
			DBDir:            filepath.Join(t.TempDir(), "standby"),
			Backend:          backend,
			Prefix:           prefix,
			Loglet:           s3E1,
			ApplyFuncFactory: sim.NewKVApplyFunc,
			ApplierOpts:      replication.Options{Sync: true},
		}, virtuallog.ReplicaOptions{AutoStartTailing: false})
		if err != nil {
			t.Fatalf("OpenReplicaHost standby: %v", err)
		}
		defer func() { _ = standby.CloseLocalOnly() }()

		op2 := sim.KVOp{Op: "put", Key: "k2", Value: "v2-unsealed"}
		if _, err := primary.Propose(ctx, "e1-2", sim.EncodeKVOp(op2), nil); err != nil {
			t.Fatalf("Propose e1-2: %v", err)
		}
		model.Apply(op2)
		if err := primary.CloseLocalOnly(); err != nil {
			t.Fatalf("primary.CloseLocalOnly: %v", err)
		}

		var s3E2 *s3cas.Loglet
		if err := standby.PromoteToPrimaryWithFactory(ctx, func(fctx context.Context) (virtuallog.Loglet, error) {
			// Verify Epoch 1 is ALREADY sealed BEFORE openNext runs!
			if _, aerr := s3E1.Append(fctx, replication.CommandEnvelope{
				Watermark:      replication.Watermark{PartitionID: partID, Epoch: 1},
				IdempotencyKey: "must-be-sealed",
				Payload:        sim.EncodeKVOp(sim.KVOp{Op: "put", Key: "bad", Value: "bad"}),
			}); !errors.Is(aerr, virtuallog.ErrEpochSealed) {
				return nil, fmt.Errorf("expected s3E1 to be sealed before openNext, got %v", aerr)
			}
			var oerr error
			s3E2, oerr = s3cas.Open(fctx, s3cas.Config{
				PartitionID: partID,
				Epoch:       2,
				OwnerID:     "standby-factory",
				Prefix:      prefix,
				Backend:     backend,
			})
			return s3E2, oerr
		}); err != nil {
			t.Fatalf("PromoteToPrimaryWithFactory: %v", err)
		}
		defer func() {
			if s3E2 != nil {
				_ = s3E2.Close()
			}
		}()

		op3 := sim.KVOp{Op: "put", Key: "k3", Value: "v3-e2"}
		if _, err := standby.Propose(ctx, "e2-1", sim.EncodeKVOp(op3), nil); err != nil {
			t.Fatalf("standby Propose e2-1: %v", err)
		}
		model.Apply(op3)

		if _, _, err := standby.CheckpointCut(ctx); err != nil {
			t.Fatalf("promoted standby CheckpointCut: %v", err)
		}
		if err := standby.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}, model.VerifyDB); err != nil {
			t.Fatalf("promoted standby VerifyDB: %v", err)
		}
	})

	t.Run("FutureEpochReadOnlyHandleUsableAfterClaimAndPrevSealedSelfHeals", func(t *testing.T) {
		const (
			partID = "sim-s3cas-future-ro"
			prefix = "cluster/sim-s3cas-future-ro"
		)
		backend := sim.NewFaultyBackend(2026121509)

		s3E1, err := s3cas.Open(ctx, s3cas.Config{
			PartitionID: partID,
			Epoch:       1,
			OwnerID:     "primary-e1",
			Prefix:      prefix,
			Backend:     backend,
		})
		if err != nil {
			t.Fatalf("s3cas.Open e1: %v", err)
		}
		defer func() { _ = s3E1.Close() }()

		if _, err := s3E1.Append(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: partID, Epoch: 1},
			IdempotencyKey: "e1-1",
			Payload:        sim.EncodeKVOp(sim.KVOp{Op: "put", Key: "k1", Value: "v1"}),
		}); err != nil {
			t.Fatalf("Append e1: %v", err)
		}
		if _, err := s3E1.Seal(ctx); err != nil {
			t.Fatalf("Seal e1: %v", err)
		}

		// Open ReadOnly handle for FUTURE Epoch 2 while Epoch 1 is sealed!
		// Must NOT inherit Epoch 1's Sealed flag or poison l.fenced!
		roFutureE2, err := s3cas.Open(ctx, s3cas.Config{
			PartitionID: partID,
			Epoch:       2,
			Prefix:      prefix,
			Backend:     backend,
			ReadOnly:    true,
		})
		if err != nil {
			t.Fatalf("s3cas.Open future roFutureE2: %v", err)
		}
		defer func() { _ = roFutureE2.Close() }()

		if wm, err := roFutureE2.Watermark(ctx); err != nil || wm.Index != 0 {
			t.Fatalf("future roFutureE2.Watermark before claim: wm=%+v err=%v", wm, err)
		}
		if _, err := roFutureE2.LinearizableWatermark(ctx); err == nil || errors.Is(err, virtuallog.ErrFenced) || errors.Is(err, virtuallog.ErrEpochSealed) {
			t.Fatalf("future roFutureE2.LinearizableWatermark before claim: got %v, want non-nil error without ErrFenced/ErrEpochSealed", err)
		}

		// A follower mounted on unclaimed roFutureE2 MUST NOT be allowed to FollowEpoch
		// to Epoch 3 (unclaimed future epoch is not retired/sealed).
		standbyFuture, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID:            partID,
			OwnerID:                "standby-future",
			DBDir:                  filepath.Join(t.TempDir(), "standby-future"),
			AllowNoSnapshotBackend: true,
			Loglet:                 roFutureE2,
			ApplyFuncFactory:       sim.NewKVApplyFunc,
		}, virtuallog.ReplicaOptions{AutoStartTailing: false})
		if err != nil {
			t.Fatalf("OpenReplicaHost standbyFuture: %v", err)
		}
		defer func() { _ = standbyFuture.CloseLocalOnly() }()

		roFutureE3, err := s3cas.Open(ctx, s3cas.Config{
			PartitionID: partID,
			Epoch:       3,
			Prefix:      prefix,
			Backend:     backend,
			ReadOnly:    true,
		})
		if err != nil {
			t.Fatalf("s3cas.Open roFutureE3: %v", err)
		}
		defer func() { _ = roFutureE3.Close() }()

		if err := standbyFuture.FollowEpoch(ctx, roFutureE3); err == nil {
			t.Fatalf("expected FollowEpoch from unclaimed Epoch 2 to Epoch 3 to fail closed")
		}
		if standbyFuture.VirtualLog().Epoch() != 2 {
			t.Fatalf("standbyFuture Epoch() = %d, want 2", standbyFuture.VirtualLog().Epoch())
		}

		// Now claim Epoch 2 and commit index 1 -> roFutureE2 MUST immediately work!
		s3E2, err := s3cas.Open(ctx, s3cas.Config{
			PartitionID: partID,
			Epoch:       2,
			OwnerID:     "primary-e2",
			Prefix:      prefix,
			Backend:     backend,
		})
		if err != nil {
			t.Fatalf("s3cas.Open e2: %v", err)
		}
		defer func() { _ = s3E2.Close() }()

		if _, err := s3E2.Append(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: partID, Epoch: 2},
			IdempotencyKey: "e2-1",
			Payload:        sim.EncodeKVOp(sim.KVOp{Op: "put", Key: "k2", Value: "v2"}),
		}); err != nil {
			t.Fatalf("Append e2: %v", err)
		}

		gotWM, err := roFutureE2.LinearizableWatermark(ctx)
		if err != nil || gotWM.Epoch != 2 || gotWM.Index != 1 {
			t.Fatalf("roFutureE2.LinearizableWatermark after Epoch 2 claim: wm=%+v err=%v, want epoch=2 index=1", gotWM, err)
		}
	})
}

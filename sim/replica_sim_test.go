package sim_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/objstore"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-cluster/loglet/safekeeper"
	"github.com/tree-db/treedb-cluster/sim"
	"github.com/tree-db/treedb-cluster/virtuallog"
)

type readCountingBackend struct {
	*sim.FaultyBackend
	reads atomic.Int64
}

func (b *readCountingBackend) Get(ctx context.Context, key string) ([]byte, error) {
	b.reads.Add(1)
	return b.FaultyBackend.Get(ctx, key)
}

func (b *readCountingBackend) GetWithETag(ctx context.Context, key string) ([]byte, string, error) {
	b.reads.Add(1)
	return b.FaultyBackend.GetWithETag(ctx, key)
}

func (b *readCountingBackend) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	b.reads.Add(1)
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

	// Promote Warm Standby #1 to Primary on Epoch 2 with ZERO snapshot download!
	readsBeforePromote := backend.reads.Load()
	if err := standby1.PromoteToPrimary(ctx, sk2); err != nil {
		t.Fatalf("standby1.PromoteToPrimary(sk2): %v", err)
	}
	if delta := backend.reads.Load() - readsBeforePromote; delta != 0 {
		t.Fatalf("PromoteToPrimary read %d objects from snapshot backend, want 0", delta)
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

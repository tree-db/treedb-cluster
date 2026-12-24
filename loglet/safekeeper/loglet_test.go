package safekeeper_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/raft/v3/raftpb"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/loglet/safekeeper"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

func TestSafekeeper_EpochFencingAndSeal(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:   "sk-unit",
		Epoch:         2,
		NodeIDs:       []uint64{1, 2, 3},
		TickInterval:  10 * time.Millisecond,
		ElectionTick:  8,
		HeartbeatTick: 1,
		Transport:     safekeeper.NewMemoryTransport(42),
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet: %v", err)
	}
	defer func() { _ = sk.Close() }()

	if _, err := sk.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}

	// Stale epoch 1 and future epoch 3 must be rejected before Raft proposal.
	if _, err := sk.Append(ctx, replication.CommandEnvelope{
		Watermark: replication.Watermark{PartitionID: "sk-unit", Epoch: 1},
		Payload:   []byte("stale"),
	}); !errors.Is(err, virtuallog.ErrStaleEpoch) {
		t.Fatalf("expected ErrStaleEpoch for epoch 1, got %v", err)
	}
	if _, err := sk.Append(ctx, replication.CommandEnvelope{
		Watermark: replication.Watermark{PartitionID: "sk-unit", Epoch: 3},
		Payload:   []byte("future"),
	}); !errors.Is(err, virtuallog.ErrFenced) {
		t.Fatalf("expected ErrFenced for epoch 3, got %v", err)
	}

	wm1, err := sk.Append(ctx, replication.CommandEnvelope{
		Watermark:      replication.Watermark{PartitionID: "sk-unit", Epoch: 2},
		IdempotencyKey: "k1",
		Payload:        []byte("hello"),
	})
	if err != nil {
		t.Fatalf("Append: %v", err)
	}
	if wm1.Epoch != 2 || wm1.Term == 0 || wm1.Index == 0 {
		t.Fatalf("unexpected watermark: %+v", wm1)
	}

	sealedIdx, err := sk.Seal(ctx)
	if err != nil || sealedIdx != wm1.Index {
		t.Fatalf("Seal: idx=%d err=%v (want %d)", sealedIdx, err, wm1.Index)
	}
	// Second Seal is idempotent.
	sealedIdx2, err := sk.Seal(ctx)
	if err != nil || sealedIdx2 != sealedIdx {
		t.Fatalf("second Seal: idx=%d err=%v (want %d)", sealedIdx2, err, sealedIdx)
	}

	if _, err := sk.Append(ctx, replication.CommandEnvelope{
		Watermark: replication.Watermark{PartitionID: "sk-unit", Epoch: 2},
		Payload:   []byte("after-seal"),
	}); !errors.Is(err, virtuallog.ErrEpochSealed) {
		t.Fatalf("expected ErrEpochSealed after Seal, got %v", err)
	}

	recs, err := sk.ReadRange(ctx, 1, 0)
	if err != nil {
		t.Fatalf("ReadRange: %v", err)
	}
	if len(recs) != 1 || string(recs[0].Payload) != "hello" || recs[0].Watermark != wm1 {
		t.Fatalf("unexpected ReadRange records: %+v", recs)
	}
}

func TestSafekeeper_SealedReadNeverReadsLaggingNode(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	transport := safekeeper.NewMemoryTransport(777)
	sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:   "sk-seal-lag",
		Epoch:         1,
		NodeIDs:       []uint64{1, 2, 3},
		TickInterval:  10 * time.Millisecond,
		ElectionTick:  8,
		HeartbeatTick: 1,
		Transport:     transport,
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet: %v", err)
	}
	defer func() { _ = sk.Close() }()

	leader, err := sk.WaitLeader(ctx)
	if err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}

	// Pick a follower to lag behind.
	var laggingNode uint64
	for _, id := range sk.NodeIDs() {
		if id != leader {
			laggingNode = id
			break
		}
	}

	// Write initial 5 records with all 3 nodes healthy.
	for i := 1; i <= 5; i++ {
		if _, err := sk.Append(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: "sk-seal-lag", Epoch: 1},
			IdempotencyKey: fmt.Sprintf("pre-%d", i),
			Payload:        []byte(fmt.Sprintf("val-%d", i)),
		}); err != nil {
			t.Fatalf("Append pre-%d: %v", i, err)
		}
	}

	// Isolate laggingNode so it misses the next 5 committed writes + Seal.
	transport.Isolate(laggingNode)

	var lastWM replication.Watermark
	for i := 6; i <= 10; i++ {
		wm, err := sk.Append(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: "sk-seal-lag", Epoch: 1},
			IdempotencyKey: fmt.Sprintf("post-%d", i),
			Payload:        []byte(fmt.Sprintf("val-%d", i)),
		})
		if err != nil {
			t.Fatalf("Append post-%d: %v", i, err)
		}
		lastWM = wm
	}

	sealedIdx, err := sk.Seal(ctx)
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if sealedIdx != lastWM.Index {
		t.Fatalf("Seal returned %d, want %d", sealedIdx, lastWM.Index)
	}

	// Immediate ReadRange & Watermark after Seal MUST return all 10 records.
	recs, err := sk.ReadRange(ctx, 1, 0)
	if err != nil {
		t.Fatalf("ReadRange immediately after Seal: %v", err)
	}
	if len(recs) != 10 {
		t.Fatalf("expected 10 committed records after Seal, got %d", len(recs))
	}
	gotWM, err := sk.Watermark(ctx)
	if err != nil || gotWM != lastWM {
		t.Fatalf("Watermark immediately after Seal = %+v (err=%v), want %+v", gotWM, err, lastWM)
	}

	// Kill BOTH caught-up nodes, leaving ONLY laggingNode alive.
	var killed []uint64
	for _, id := range sk.NodeIDs() {
		if id != laggingNode {
			if err := sk.KillNode(id); err != nil {
				t.Fatalf("KillNode(%d): %v", id, err)
			}
			killed = append(killed, id)
		}
	}

	// ReadRange and Watermark MUST NOT read stale data from laggingNode; they
	// must block until ctx expires rather than silently dropping tail records.
	shortCtx, shortCancel := context.WithTimeout(ctx, 120*time.Millisecond)
	_, lagReadErr := sk.ReadRange(shortCtx, 1, 0)
	shortCancel()
	if !errors.Is(lagReadErr, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded when only lagging node is alive, got %v", lagReadErr)
	}

	shortCtx2, shortCancel2 := context.WithTimeout(ctx, 120*time.Millisecond)
	_, lagWMErr := sk.Watermark(shortCtx2)
	shortCancel2()
	if !errors.Is(lagWMErr, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded for Watermark when only lagging node is alive, got %v", lagWMErr)
	}

	// Restart one caught-up node -> ReadRange immediately recovers all 10 records!
	if err := sk.RestartNode(killed[0]); err != nil {
		t.Fatalf("RestartNode(%d): %v", killed[0], err)
	}
	recsAfter, err := sk.ReadRange(ctx, 1, 0)
	if err != nil {
		t.Fatalf("ReadRange after restarting caught-up node: %v", err)
	}
	if len(recsAfter) != 10 {
		t.Fatalf("expected all 10 committed records after restart, got %d", len(recsAfter))
	}
}

func TestSafekeeper_CloseAndKillNodeDrainInboxWithoutHang(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:   "sk-close-drain",
		Epoch:         1,
		NodeIDs:       []uint64{1, 2, 3},
		TickInterval:  5 * time.Millisecond,
		ElectionTick:  6,
		HeartbeatTick: 1,
		Transport:     safekeeper.NewMemoryTransport(99),
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet: %v", err)
	}
	if _, err := sk.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}

	// Hammer Append, ReadRange, and Watermark with context.Background() (no
	// deadline) concurrently with Close() so any undrained inbox item would hang.
	var wg sync.WaitGroup
	const workers = 12
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				switch (id + j) % 3 {
				case 0:
					_, err := sk.Append(context.Background(), replication.CommandEnvelope{
						Watermark: replication.Watermark{PartitionID: "sk-close-drain", Epoch: 1},
						Payload:   []byte(fmt.Sprintf("w-%d-%d", id, j)),
					})
					if errors.Is(err, virtuallog.ErrClosed) {
						return
					}
				case 1:
					_, err := sk.ReadRange(context.Background(), 1, 10)
					if errors.Is(err, virtuallog.ErrClosed) {
						return
					}
				case 2:
					_, err := sk.Watermark(context.Background())
					if errors.Is(err, virtuallog.ErrClosed) {
						return
					}
				}
			}
		}(i)
	}

	time.Sleep(25 * time.Millisecond)
	closeDone := make(chan error, 1)
	go func() {
		closeDone <- sk.Close()
	}()

	waitAll := make(chan struct{})
	go func() {
		wg.Wait()
		close(waitAll)
	}()

	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Close returned error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("Close hung (possible sequential shutdown or transport deadlock)")
	}

	select {
	case <-waitAll:
	case <-time.After(5 * time.Second):
		t.Fatalf("concurrent callers hung after Close() (undrained worker inbox)")
	}
}

func TestSafekeeper_MultiProcessLocalNodeID_FollowerAppendAndReadIndex(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Invalid LocalNodeID not present in NodeIDs must fail fast.
	if _, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID: "sk-bad-local",
		Epoch:       1,
		NodeIDs:     []uint64{1, 2, 3},
		LocalNodeID: 99,
	}); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for invalid LocalNodeID, got %v", err)
	}

	sharedTransport := safekeeper.NewMemoryTransport(1234)
	instances := make(map[uint64]*safekeeper.Loglet, 3)
	for _, id := range []uint64{1, 2, 3} {
		sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
			PartitionID:   "sk-multiproc",
			Epoch:         1,
			NodeIDs:       []uint64{1, 2, 3},
			LocalNodeID:   id,
			TickInterval:  10 * time.Millisecond,
			ElectionTick:  8,
			HeartbeatTick: 1,
			Transport:     sharedTransport,
		})
		if err != nil {
			t.Fatalf("NewClusterLoglet(local=%d): %v", id, err)
		}
		instances[id] = sk
		defer func(inst *safekeeper.Loglet) { _ = inst.Close() }(sk)

		live := sk.LiveNodeIDs()
		if len(live) != 1 || live[0] != id {
			t.Fatalf("instance %d LiveNodeIDs = %v, want [%d]", id, live, id)
		}
		all := sk.NodeIDs()
		if len(all) != 3 {
			t.Fatalf("instance %d NodeIDs = %v, want 3 peers", id, all)
		}
	}

	// All 3 separate instances must converge on the same leader ID, including
	// remote leader visibility on follower instances.
	leaderID, err := instances[1].WaitLeader(ctx)
	if err != nil {
		t.Fatalf("WaitLeader(1): %v", err)
	}
	for _, id := range []uint64{2, 3} {
		seenLead, err := instances[id].WaitLeader(ctx)
		if err != nil {
			t.Fatalf("WaitLeader(%d): %v", id, err)
		}
		if seenLead != leaderID {
			t.Fatalf("instance %d saw leader %d, want %d", id, seenLead, leaderID)
		}
		if got := instances[id].LeaderID(); got != leaderID {
			t.Fatalf("instance %d LeaderID() = %d, want %d", id, got, leaderID)
		}
	}

	// Identify the two follower instances.
	var followers []uint64
	for _, id := range []uint64{1, 2, 3} {
		if id != leaderID {
			followers = append(followers, id)
		}
	}
	if len(followers) != 2 {
		t.Fatalf("expected 2 followers, got %v", followers)
	}

	// Append via leader, then append via follower (proposal forwarding).
	wm1, err := instances[leaderID].Append(ctx, replication.CommandEnvelope{
		Watermark:      replication.Watermark{PartitionID: "sk-multiproc", Epoch: 1},
		IdempotencyKey: "from-leader",
		Payload:        []byte("payload-leader"),
	})
	if err != nil {
		t.Fatalf("leader Append: %v", err)
	}

	wm2, err := instances[followers[0]].Append(ctx, replication.CommandEnvelope{
		Watermark:      replication.Watermark{PartitionID: "sk-multiproc", Epoch: 1},
		IdempotencyKey: "from-follower-0",
		Payload:        []byte("payload-follower-0"),
	})
	if err != nil {
		t.Fatalf("follower %d Append: %v", followers[0], err)
	}
	if wm2.Index <= wm1.Index {
		t.Fatalf("expected follower Append index > leader Append index (%d <= %d)", wm2.Index, wm1.Index)
	}

	// Linearizable follower ReadIndex: Watermark and ReadRange on BOTH followers
	// (including follower[1] which did not originate either write) must see both records.
	for _, fid := range followers {
		gotWM, err := instances[fid].Watermark(ctx)
		if err != nil {
			t.Fatalf("follower %d Watermark: %v", fid, err)
		}
		if gotWM != wm2 {
			t.Fatalf("follower %d Watermark = %+v, want %+v", fid, gotWM, wm2)
		}

		recs, err := instances[fid].ReadRange(ctx, 1, 0)
		if err != nil {
			t.Fatalf("follower %d ReadRange: %v", fid, err)
		}
		if len(recs) != 2 {
			t.Fatalf("follower %d ReadRange len = %d, want 2", fid, len(recs))
		}
		if recs[0].Watermark != wm1 || string(recs[0].Payload) != "payload-leader" {
			t.Fatalf("follower %d rec[0] = %+v, want wm1", fid, recs[0])
		}
		if recs[1].Watermark != wm2 || string(recs[1].Payload) != "payload-follower-0" {
			t.Fatalf("follower %d rec[1] = %+v, want wm2", fid, recs[1])
		}
	}

	// Clean Close on all 3 instances without hanging.
	for _, id := range []uint64{1, 2, 3} {
		if err := instances[id].Close(); err != nil {
			t.Fatalf("Close(%d): %v", id, err)
		}
	}
}

func TestSafekeeper_BootUniquePropIDAcrossRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Share durable MemoryWALStores across two consecutive ClusterLoglet boots.
	wals := map[uint64]*safekeeper.MemoryWALStore{
		1: safekeeper.NewMemoryWALStore(),
		2: safekeeper.NewMemoryWALStore(),
		3: safekeeper.NewMemoryWALStore(),
	}
	factory := func(id uint64) safekeeper.WALStore { return wals[id] }

	sk1, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:   "sk-prop-boot",
		Epoch:         1,
		NodeIDs:       []uint64{1, 2, 3},
		TickInterval:  10 * time.Millisecond,
		ElectionTick:  8,
		HeartbeatTick: 1,
		Transport:     safekeeper.NewMemoryTransport(11),
		WALFactory:    factory,
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet boot 1: %v", err)
	}
	if _, err := sk1.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader boot 1: %v", err)
	}

	wm1, err := sk1.Append(ctx, replication.CommandEnvelope{
		Watermark:      replication.Watermark{PartitionID: "sk-prop-boot", Epoch: 1},
		IdempotencyKey: "boot1-k1",
		Payload:        []byte("boot1-v1"),
	})
	if err != nil {
		t.Fatalf("boot 1 Append: %v", err)
	}
	if err := sk1.Close(); err != nil {
		t.Fatalf("Close boot 1: %v", err)
	}

	// Boot 2 starts a brand new Loglet over the same WALs. If propID started at 1
	// again, seenProps would drop boot 2's first proposal silently!
	sk2, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:   "sk-prop-boot",
		Epoch:         1,
		NodeIDs:       []uint64{1, 2, 3},
		TickInterval:  10 * time.Millisecond,
		ElectionTick:  8,
		HeartbeatTick: 1,
		Transport:     safekeeper.NewMemoryTransport(22),
		WALFactory:    factory,
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet boot 2: %v", err)
	}
	defer func() { _ = sk2.Close() }()
	if _, err := sk2.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader boot 2: %v", err)
	}

	wm2, err := sk2.Append(ctx, replication.CommandEnvelope{
		Watermark:      replication.Watermark{PartitionID: "sk-prop-boot", Epoch: 1},
		IdempotencyKey: "boot2-k1",
		Payload:        []byte("boot2-v1"),
	})
	if err != nil {
		t.Fatalf("boot 2 Append (possible propID collision): %v", err)
	}
	if wm2.Index <= wm1.Index {
		t.Fatalf("expected boot 2 watermark index > boot 1 (%d <= %d)", wm2.Index, wm1.Index)
	}

	recs, err := sk2.ReadRange(ctx, 1, 0)
	if err != nil {
		t.Fatalf("ReadRange after boot 2: %v", err)
	}
	if len(recs) != 2 || string(recs[0].Payload) != "boot1-v1" || string(recs[1].Payload) != "boot2-v1" {
		t.Fatalf("unexpected records across boot 1 + boot 2: %+v", recs)
	}
}

func TestSafekeeper_CompactBefore_ValidationAndErrCompacted(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:   "sk-compact-unit",
		Epoch:         1,
		NodeIDs:       []uint64{1, 2, 3},
		TickInterval:  10 * time.Millisecond,
		ElectionTick:  8,
		HeartbeatTick: 1,
		Transport:     safekeeper.NewMemoryTransport(555),
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet: %v", err)
	}
	defer func() { _ = sk.Close() }()

	if _, err := sk.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}

	// CompactBefore(0) must be rejected with ErrInvalidConfig.
	if err := sk.CompactBefore(ctx, 0); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for CompactBefore(0), got %v", err)
	}

	var wms []replication.Watermark
	for i := 1; i <= 6; i++ {
		wm, err := sk.Append(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: "sk-compact-unit", Epoch: 1},
			IdempotencyKey: fmt.Sprintf("c-%d", i),
			Payload:        []byte(fmt.Sprintf("val-%d", i)),
		})
		if err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
		wms = append(wms, wm)
	}

	// CompactBefore beyond appliedIndex must be rejected cleanly.
	if err := sk.CompactBefore(ctx, wms[len(wms)-1].Index+100); err == nil {
		t.Fatalf("expected error for CompactBefore beyond appliedIndex, got nil")
	}

	// Compact through record 3.
	compactIdx := wms[2].Index
	compactWhenCaughtUp(t, ctx, sk, compactIdx)
	// Repeated CompactBefore at <= compactIdx is idempotent.
	if err := sk.CompactBefore(ctx, compactIdx); err != nil {
		t.Fatalf("idempotent CompactBefore(%d): %v", compactIdx, err)
	}

	// ReadRange requesting any index <= compactIdx must return ErrCompacted.
	if _, err := sk.ReadRange(ctx, 1, 0); !errors.Is(err, safekeeper.ErrCompacted) {
		t.Fatalf("expected ErrCompacted for ReadRange(1), got %v", err)
	}
	if _, err := sk.ReadRange(ctx, compactIdx, 0); !errors.Is(err, safekeeper.ErrCompacted) {
		t.Fatalf("expected ErrCompacted for ReadRange(%d), got %v", compactIdx, err)
	}

	// ReadRange starting at compactIdx+1 returns records 4..6.
	recs, err := sk.ReadRange(ctx, compactIdx+1, 0)
	if err != nil {
		t.Fatalf("ReadRange(%d): %v", compactIdx+1, err)
	}
	if len(recs) != 3 {
		t.Fatalf("expected 3 records after compact, got %d", len(recs))
	}
	for i, r := range recs {
		if r.Watermark != wms[3+i] {
			t.Fatalf("rec[%d].Watermark = %+v, want %+v", i, r.Watermark, wms[3+i])
		}
	}
}

func TestSafekeeper_LinearizableWatermark_ActiveAndSealed(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:   "sk-lin-wm",
		Epoch:         4,
		NodeIDs:       []uint64{1, 2, 3},
		TickInterval:  10 * time.Millisecond,
		ElectionTick:  8,
		HeartbeatTick: 1,
		Transport:     safekeeper.NewMemoryTransport(888),
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet: %v", err)
	}
	defer func() { _ = sk.Close() }()

	if _, err := sk.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}

	// Active empty epoch: LinearizableWatermark succeeds with zero Index.
	wm0, err := sk.LinearizableWatermark(ctx)
	if err != nil {
		t.Fatalf("LinearizableWatermark initial: %v", err)
	}
	if wm0.PartitionID != "sk-lin-wm" || wm0.Epoch != 4 || wm0.Index != 0 {
		t.Fatalf("unexpected initial LinearizableWatermark: %+v", wm0)
	}

	wm1, err := sk.Append(ctx, replication.CommandEnvelope{
		Watermark:      replication.Watermark{PartitionID: "sk-lin-wm", Epoch: 4},
		IdempotencyKey: "lw-1",
		Payload:        []byte("hello"),
	})
	if err != nil {
		t.Fatalf("Append: %v", err)
	}

	gotWM, err := sk.LinearizableWatermark(ctx)
	if err != nil {
		t.Fatalf("LinearizableWatermark active: %v", err)
	}
	if gotWM != wm1 {
		t.Fatalf("LinearizableWatermark = %+v, want %+v", gotWM, wm1)
	}

	// Seal the epoch: LinearizableWatermark MUST return ErrEpochSealed, while
	// Watermark continues returning the final sealed watermark.
	sealedIdx, err := sk.Seal(ctx)
	if err != nil || sealedIdx != wm1.Index {
		t.Fatalf("Seal: idx=%d err=%v (want %d)", sealedIdx, err, wm1.Index)
	}

	if _, err := sk.LinearizableWatermark(ctx); !errors.Is(err, virtuallog.ErrEpochSealed) {
		t.Fatalf("expected ErrEpochSealed from LinearizableWatermark after Seal, got %v", err)
	}

	wmAfterSeal, err := sk.Watermark(ctx)
	if err != nil || wmAfterSeal != wm1 {
		t.Fatalf("Watermark after Seal = %+v (err=%v), want %+v", wmAfterSeal, err, wm1)
	}
}

func TestSafekeeper_MultiProcessLocalNodeID_ConcurrentFollowerReadIndex(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	sharedTransport := safekeeper.NewMemoryTransport(9090)
	instances := make(map[uint64]*safekeeper.Loglet, 3)
	for _, id := range []uint64{1, 2, 3} {
		sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
			PartitionID:   "sk-multiproc-conc-read",
			Epoch:         1,
			NodeIDs:       []uint64{1, 2, 3},
			LocalNodeID:   id,
			TickInterval:  10 * time.Millisecond,
			ElectionTick:  10,
			HeartbeatTick: 1,
			Transport:     sharedTransport,
		})
		if err != nil {
			t.Fatalf("NewClusterLoglet(local=%d): %v", id, err)
		}
		instances[id] = sk
		defer func(inst *safekeeper.Loglet) { _ = inst.Close() }(sk)
	}

	leaderID, err := instances[1].WaitLeader(ctx)
	if err != nil {
		t.Fatalf("WaitLeader(1): %v", err)
	}
	var followers []uint64
	for _, id := range []uint64{1, 2, 3} {
		if _, err := instances[id].WaitLeader(ctx); err != nil {
			t.Fatalf("WaitLeader(%d): %v", id, err)
		}
		if id != leaderID {
			followers = append(followers, id)
		}
	}
	if len(followers) != 2 {
		t.Fatalf("expected 2 followers, got %v", followers)
	}

	// Run multiple rounds of barrier-synchronized concurrent Watermark and
	// LinearizableWatermark calls across BOTH follower instances simultaneously
	// (starting from seq 1 on both instances so any un-namespaced RequestCtx
	// collision at the leader would stall one caller).
	for round := 1; round <= 4; round++ {
		wantWM, err := instances[leaderID].Append(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: "sk-multiproc-conc-read", Epoch: 1},
			IdempotencyKey: fmt.Sprintf("r-%d", round),
			Payload:        []byte(fmt.Sprintf("payload-%d", round)),
		})
		if err != nil {
			t.Fatalf("round %d Append: %v", round, err)
		}

		const perFollower = 8
		startCh := make(chan struct{})
		errCh := make(chan error, len(followers)*perFollower)
		var wg sync.WaitGroup

		for _, fid := range followers {
			for j := 0; j < perFollower; j++ {
				wg.Add(1)
				go func(followerID uint64, idx int) {
					defer wg.Done()
					<-startCh
					var got replication.Watermark
					var err error
					if idx%2 == 0 {
						got, err = instances[followerID].Watermark(ctx)
					} else {
						got, err = instances[followerID].LinearizableWatermark(ctx)
					}
					if err != nil {
						errCh <- fmt.Errorf("round %d follower %d caller %d: %w", round, followerID, idx, err)
						return
					}
					if got != wantWM {
						errCh <- fmt.Errorf("round %d follower %d caller %d: got %+v, want %+v", round, followerID, idx, got, wantWM)
					}
				}(fid, j)
			}
		}

		close(startCh)
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatal(err)
		}
	}
}

func TestSafekeeper_DroppedFirstMsgSnapStillCatchesUpWithoutLeaderChange(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	sharedTransport := safekeeper.NewMemoryTransport(7070)
	wals := map[uint64]*safekeeper.MemoryWALStore{
		1: safekeeper.NewMemoryWALStore(),
		2: safekeeper.NewMemoryWALStore(),
		3: safekeeper.NewMemoryWALStore(),
	}

	startInstance := func(id uint64) *safekeeper.Loglet {
		t.Helper()
		sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
			PartitionID:   "sk-drop-snap",
			Epoch:         1,
			NodeIDs:       []uint64{1, 2, 3},
			LocalNodeID:   id,
			TickInterval:  10 * time.Millisecond,
			ElectionTick:  10,
			HeartbeatTick: 1,
			Transport:     sharedTransport,
			WALFactory:    func(nodeID uint64) safekeeper.WALStore { return wals[nodeID] },
		})
		if err != nil {
			t.Fatalf("NewClusterLoglet(local=%d): %v", id, err)
		}
		return sk
	}

	instances := make(map[uint64]*safekeeper.Loglet, 3)
	for _, id := range []uint64{1, 2, 3} {
		instances[id] = startInstance(id)
	}
	defer func() {
		for _, inst := range instances {
			if inst != nil {
				_ = inst.Close()
			}
		}
	}()

	origLeader, err := instances[1].WaitLeader(ctx)
	if err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}
	var lagging uint64
	var healthyFollower uint64
	for _, id := range []uint64{1, 2, 3} {
		if _, err := instances[id].WaitLeader(ctx); err != nil {
			t.Fatalf("WaitLeader(%d): %v", id, err)
		}
		if id == origLeader {
			continue
		}
		if lagging == 0 {
			lagging = id
		} else {
			healthyFollower = id
		}
	}

	// Stop lagging follower so its WAL remains behind the upcoming compaction cut.
	if err := instances[lagging].Close(); err != nil {
		t.Fatalf("Close lagging %d: %v", lagging, err)
	}
	instances[lagging] = nil

	var wms []replication.Watermark
	for i := 1; i <= 8; i++ {
		wm, err := instances[origLeader].Append(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: "sk-drop-snap", Epoch: 1},
			IdempotencyKey: fmt.Sprintf("snap-%d", i),
			Payload:        []byte(fmt.Sprintf("val-%d", i)),
		})
		if err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
		wms = append(wms, wm)
	}

	// Compact both live nodes through record 6 so the lagging follower MUST
	// catch up via MsgSnap.
	compactIdx := wms[5].Index
	compactWhenCaughtUp(t, ctx, instances[origLeader], compactIdx)
	compactWhenCaughtUp(t, ctx, instances[healthyFollower], compactIdx)

	// Drop the very first MsgSnap addressed to lagging; without ReportSnapshot
	// the leader would remain stuck in StateSnapshot and never retry!
	var droppedSnaps atomic.Int32
	sharedTransport.SetDropPredicate(func(m *raftpb.Message) bool {
		if m.GetType() == raftpb.MsgSnap && m.GetTo() == lagging {
			return droppedSnaps.Add(1) == 1
		}
		return false
	})

	// Restart lagging follower from its old WAL and append 2 more records.
	instances[lagging] = startInstance(lagging)
	for i := 9; i <= 10; i++ {
		wm, err := instances[origLeader].Append(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: "sk-drop-snap", Epoch: 1},
			IdempotencyKey: fmt.Sprintf("snap-%d", i),
			Payload:        []byte(fmt.Sprintf("val-%d", i)),
		})
		if err != nil {
			t.Fatalf("Append %d after restart: %v", i, err)
		}
		wms = append(wms, wm)
	}

	// Lagging follower must recover via retried MsgSnap and serve linearizable
	// Watermark + ReadRange matching all post-compaction records without any
	// leadership change.
	gotWM, err := instances[lagging].Watermark(ctx)
	if err != nil {
		t.Fatalf("lagging Watermark: %v", err)
	}
	if gotWM != wms[9] {
		t.Fatalf("lagging Watermark = %+v, want %+v", gotWM, wms[9])
	}
	if droppedSnaps.Load() < 1 {
		t.Fatalf("expected at least 1 MsgSnap drop to exercise ReportSnapshot retry, got %d", droppedSnaps.Load())
	}
	if curLead := instances[origLeader].LeaderID(); curLead != origLeader {
		t.Fatalf("unexpected leadership change during snapshot recovery: got %d, want %d", curLead, origLeader)
	}

	recs, err := instances[lagging].ReadRange(ctx, compactIdx+1, 0)
	if err != nil {
		t.Fatalf("lagging ReadRange(%d): %v", compactIdx+1, err)
	}
	if len(recs) != 4 {
		t.Fatalf("expected 4 post-compaction records (7..10) on lagging follower, got %d", len(recs))
	}
	for i, r := range recs {
		if r.Watermark != wms[6+i] {
			t.Fatalf("rec[%d].Watermark = %+v, want %+v", i, r.Watermark, wms[6+i])
		}
	}
}

func TestSafekeeper_FollowerAppendResolvedViaSnapshotWithOriginalWatermark(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	sharedTransport := safekeeper.NewMemoryTransport(8181)
	instances := make(map[uint64]*safekeeper.Loglet, 3)
	for _, id := range []uint64{1, 2, 3} {
		sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
			PartitionID:   "sk-snap-prop-outcome",
			Epoch:         1,
			NodeIDs:       []uint64{1, 2, 3},
			LocalNodeID:   id,
			TickInterval:  10 * time.Millisecond,
			ElectionTick:  10,
			HeartbeatTick: 1,
			Transport:     sharedTransport,
		})
		if err != nil {
			t.Fatalf("NewClusterLoglet(local=%d): %v", id, err)
		}
		instances[id] = sk
		defer func(inst *safekeeper.Loglet) { _ = inst.Close() }(sk)
	}

	leaderID, err := instances[1].WaitLeader(ctx)
	if err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}
	var f1, f2 uint64
	for _, id := range []uint64{1, 2, 3} {
		if _, err := instances[id].WaitLeader(ctx); err != nil {
			t.Fatalf("WaitLeader(%d): %v", id, err)
		}
		if id == leaderID {
			continue
		}
		if f1 == 0 {
			f1 = id
		} else {
			f2 = id
		}
	}

	// Let f1 forward its MsgProp to leader, then immediately partition inbound
	// traffic TO f1 so leader+f2 commit f1's proposal while f1 never sees MsgApp.
	var propForwarded atomic.Bool
	sharedTransport.SetDropPredicate(func(m *raftpb.Message) bool {
		if m.GetFrom() == f1 && m.GetType() == raftpb.MsgProp {
			if propForwarded.CompareAndSwap(false, true) {
				return false // Allow the first forwarded MsgProp through to leader!
			}
		}
		if propForwarded.Load() && m.GetTo() == f1 {
			return true
		}
		return false
	})

	type appendRes struct {
		wm  replication.Watermark
		err error
	}
	appendDone := make(chan appendRes, 1)
	go func() {
		wm, err := instances[f1].Append(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: "sk-snap-prop-outcome", Epoch: 1},
			IdempotencyKey: "follower-prop-1",
			Payload:        []byte("via-follower-covered-by-snap"),
		})
		appendDone <- appendRes{wm: wm, err: err}
	}()

	// Wait for leader+f2 to commit f1's forwarded proposal and capture its exact original watermark.
	var origWM replication.Watermark
	deadline := time.Now().Add(5 * time.Second)
	for {
		wm, err := instances[leaderID].Watermark(ctx)
		if err != nil {
			t.Fatalf("leader Watermark: %v", err)
		}
		if wm.Index > 0 {
			origWM = wm
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for leader to commit f1's forwarded proposal")
		}
		time.Sleep(15 * time.Millisecond)
	}

	// Append 2 more records on leader and compact leader + f2 PAST origWM.Index
	// so f1 can only catch up via MsgSnap (never via MsgApp for origWM.Index).
	var latestWM replication.Watermark
	for i := 1; i <= 2; i++ {
		wm, err := instances[leaderID].Append(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: "sk-snap-prop-outcome", Epoch: 1},
			IdempotencyKey: fmt.Sprintf("post-%d", i),
			Payload:        []byte(fmt.Sprintf("post-val-%d", i)),
		})
		if err != nil {
			t.Fatalf("leader Append post-%d: %v", i, err)
		}
		latestWM = wm
	}
	compactIdx := origWM.Index + 1
	if compactIdx > latestWM.Index {
		compactIdx = latestWM.Index
	}
	compactWhenCaughtUp(t, ctx, instances[leaderID], compactIdx)
	compactWhenCaughtUp(t, ctx, instances[f2], compactIdx)

	// Heal transport: f1 installs leader's snapshot and MUST resolve the pending
	// follower Append with its exact original watermark (origWM)!
	sharedTransport.Heal()

	select {
	case res := <-appendDone:
		if res.err != nil {
			t.Fatalf("follower Append failed after snapshot install: %v", res.err)
		}
		if res.wm != origWM {
			t.Fatalf("follower Append watermark = %+v, want exact original %+v", res.wm, origWM)
		}
	case <-ctx.Done():
		t.Fatalf("follower Append hung after snapshot install: %v", ctx.Err())
	}
}

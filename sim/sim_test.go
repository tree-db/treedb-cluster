package sim_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"path/filepath"
	"strings"
	"sync"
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

func TestSim_SafekeeperLeaderCrashPartitionReorderAndLinearizability(t *testing.T) {
	const seed int64 = 20261215
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	rng := rand.New(rand.NewSource(seed))
	transport := safekeeper.NewMemoryTransport(seed)
	sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:      "sim-sk-part",
		Epoch:            1,
		NodeIDs:          []uint64{1, 2, 3},
		WorkerCount:      2,
		TickInterval:     10 * time.Millisecond,
		ElectionTick:     8,
		HeartbeatTick:    1,
		QuiesceIdleTicks: 16,
		Transport:        transport,
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet: %v", err)
	}
	defer func() { _ = sk.Close() }()

	leader1, err := sk.WaitLeader(ctx)
	if err != nil {
		t.Fatalf("WaitLeader initial: %v", err)
	}

	model := sim.NewKVModel()
	var committedIndices []uint64

	appendOp := func(idx int, op sim.KVOp) replication.Watermark {
		t.Helper()
		wm, err := sk.Append(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: "sim-sk-part", Epoch: 1},
			IdempotencyKey: fmt.Sprintf("sk-op-%d", idx),
			Payload:        sim.EncodeKVOp(op),
		})
		if err != nil {
			t.Fatalf("Append op %d: %v", idx, err)
		}
		model.Apply(op)
		committedIndices = append(committedIndices, wm.Index)
		return wm
	}

	// Phase 1: Initial writes + verify Raft quiescence triggers and wakes cleanly.
	for i := 0; i < 6; i++ {
		appendOp(i, sim.KVOp{Op: "put", Key: fmt.Sprintf("k%d", i%3), Value: fmt.Sprintf("v%d", i)})
	}

	quiesceDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(quiesceDeadline) {
		if sk.QuiescentNodes() > 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if sk.QuiescentNodes() == 0 {
		t.Fatalf("expected at least one Safekeeper node to enter quiescence while idle")
	}

	// Phase 2: Kill leader -> force reelection (which injects a Raft no-op entry,
	// creating non-contiguous command indices!).
	if err := sk.KillNode(leader1); err != nil {
		t.Fatalf("KillNode(%d): %v", leader1, err)
	}
	var leader2 uint64
	reElectDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(reElectDeadline) {
		id := sk.LeaderID()
		if id != 0 && id != leader1 {
			leader2 = id
			break
		}
		sk.WakeAll()
		time.Sleep(20 * time.Millisecond)
	}
	if leader2 == 0 {
		t.Fatalf("cluster failed to elect a new leader after killing node %d", leader1)
	}

	preCrashLastIdx := committedIndices[len(committedIndices)-1]
	wmAfterCrash := appendOp(6, sim.KVOp{Op: "append", Key: "k0", Value: "+after-kill"})
	if wmAfterCrash.Index <= preCrashLastIdx+1 {
		// Expect at least one gap index from the new leader's Raft no-op entry.
		t.Logf("note: post-reelection index=%d (prev=%d)", wmAfterCrash.Index, preCrashLastIdx)
	}
	for i := 7; i < 12; i++ {
		appendOp(i, sim.KVOp{Op: "append", Key: fmt.Sprintf("k%d", rng.Intn(3)), Value: fmt.Sprintf("|%d", i)})
	}

	// Restart killed node and let it rejoin quorum.
	if err := sk.RestartNode(leader1); err != nil {
		t.Fatalf("RestartNode(%d): %v", leader1, err)
	}
	appendOp(12, sim.KVOp{Op: "put", Key: "rejoined", Value: "yes"})

	// Phase 3: Isolate current leader into a minority partition; assert it CANNOT
	// commit while the majority elects a new leader and commits cleanly.
	isolatedLeader, err := sk.WaitLeader(ctx)
	if err != nil {
		t.Fatalf("WaitLeader before isolation: %v", err)
	}
	transport.Isolate(isolatedLeader)

	isoCtx, isoCancel := context.WithTimeout(ctx, 250*time.Millisecond)
	_, isoErr := sk.AppendToNode(isoCtx, isolatedLeader, replication.CommandEnvelope{
		Watermark:      replication.Watermark{PartitionID: "sim-sk-part", Epoch: 1},
		IdempotencyKey: "isolated-must-fail",
		Payload:        sim.EncodeKVOp(sim.KVOp{Op: "put", Key: "splitbrain", Value: "BAD"}),
	})
	isoCancel()
	if isoErr == nil {
		t.Fatalf("isolated minority leader %d MUST NOT commit writes", isolatedLeader)
	}

	// Majority must continue committing writes while isolatedLeader is partitioned.
	for i := 13; i < 18; i++ {
		appendOp(i, sim.KVOp{Op: "append", Key: "majority", Value: fmt.Sprintf("m%d,", i)})
	}
	transport.Heal()

	// Phase 4: Message drops + deterministic message reordering during writes.
	transport.SetDropRate(0.15)
	transport.SetReorder(true, 4)
	doneFlusher := make(chan struct{})
	go func() {
		ticker := time.NewTicker(15 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-doneFlusher:
				return
			case <-ticker.C:
				transport.FlushReordered(ctx)
			}
		}
	}()

	for i := 18; i < 24; i++ {
		appendOp(i, sim.KVOp{Op: "append", Key: "chaos", Value: fmt.Sprintf("c%d,", i)})
	}
	close(doneFlusher)
	transport.Heal()

	stats := transport.Stats()
	if stats.Dropped == 0 || stats.Reordered == 0 {
		t.Fatalf("expected fault injection to drop and reorder messages, got stats=%+v", stats)
	}

	// Verify full linearizable replay into TreeDB via replication.StateApplier
	// (including non-contiguous Raft indices from leader elections).
	recs, err := sk.ReadRange(ctx, 1, 0)
	if err != nil {
		t.Fatalf("ReadRange: %v", err)
	}
	if len(recs) != 24 {
		t.Fatalf("expected exactly 24 committed records (zero lost writes, zero split-brain), got %d", len(recs))
	}

	hasGap := false
	for i := 1; i < len(recs); i++ {
		if recs[i].Watermark.Index <= recs[i-1].Watermark.Index {
			t.Fatalf("non-monotonic indices at pos %d: %d <= %d", i, recs[i].Watermark.Index, recs[i-1].Watermark.Index)
		}
		if recs[i].Watermark.Index > recs[i-1].Watermark.Index+1 {
			hasGap = true
		}
	}
	if !hasGap {
		t.Fatalf("expected at least one non-contiguous Raft index gap from leader reelections")
	}

	dbDir := filepath.Join(t.TempDir(), "replay-db")
	db, err := treedb.Open(treedb.Options{Dir: dbDir})
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	applier, err := replication.NewStateApplier(db, replication.Options{Sync: true})
	if err != nil {
		t.Fatalf("NewStateApplier: %v", err)
	}
	applyFn := sim.NewKVApplyFunc(db)
	for _, rec := range recs {
		env, err := replication.DecodeEnvelope(rec.RawEnvelope)
		if err != nil {
			t.Fatalf("DecodeEnvelope index %d: %v", rec.Watermark.Index, err)
		}
		res, err := applier.Apply(ctx, env, applyFn)
		if err != nil {
			t.Fatalf("StateApplier.Apply index %d: %v", env.Watermark.Index, err)
		}
		if !res.Applied {
			t.Fatalf("expected index %d to apply cleanly", env.Watermark.Index)
		}
	}

	if err := model.VerifyDB(db); err != nil {
		t.Fatalf("linearizability verification failed: %v", err)
	}
}

func TestSim_S3CASCompetingOwnersTransientFailuresBoundedWALAndGCSafety(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Part 1: 8-way concurrent initial creation race -> exactly 1 winner, 7 ErrFenced / 412.
	raceBackend := sim.NewFaultyBackend(77)
	const racers = 8
	var wg sync.WaitGroup
	winners := make(chan *s3cas.Loglet, racers)
	fencedErrs := make(chan error, racers)

	for i := 0; i < racers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			l, err := s3cas.Open(ctx, s3cas.Config{
				PartitionID: "race-part",
				Epoch:       1,
				OwnerID:     fmt.Sprintf("owner-%d", id),
				Prefix:      "cluster/race-part",
				Backend:     raceBackend,
			})
			if err != nil {
				fencedErrs <- err
				return
			}
			winners <- l
		}(i)
	}
	wg.Wait()
	close(winners)
	close(fencedErrs)

	var winCount int
	for l := range winners {
		winCount++
		_ = l.Close()
	}
	var fencedCount int
	for err := range fencedErrs {
		if !errors.Is(err, virtuallog.ErrFenced) {
			t.Fatalf("expected ErrFenced for racing loser, got %v", err)
		}
		fencedCount++
	}
	if winCount != 1 || fencedCount != racers-1 {
		t.Fatalf("8-way initial race expected 1 winner & %d fenced losers, got %d winners & %d losers", racers-1, winCount, fencedCount)
	}

	// Part 2: Transient 503 retries, bounded WAL depth trigger, competing owner 412 fencing,
	// cold recovery, and GarbageCollectRemote WAL-object safety.
	backend := sim.NewFaultyBackend(20261215)
	const prefix = "cluster/s3cas-part"
	cutTriggerCh := make(chan replication.Watermark, 4)

	ownerA, err := s3cas.Open(ctx, s3cas.Config{
		PartitionID:        "s3cas-part",
		Epoch:              1,
		OwnerID:            "owner-A",
		Prefix:             prefix,
		Backend:            backend,
		MaxWALRecords:      4,
		MaxWALSegments:     4,
		SnapshotCutTrigger: cutTriggerCh,
		MaxRetries:         4,
		RetryBackoff:       2 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("Open ownerA: %v", err)
	}
	defer func() { _ = ownerA.Close() }()

	// Inject BOTH pre-write and ambiguous post-write transient 503 errors on
	// PutIfAbsent and PutIfMatch to prove idempotent retry safety.
	backend.InjectPutIfAbsentFailures(1, false)
	backend.InjectPutIfMatchFailures(1, true) // ambiguous 503 AFTER commit!

	for i := 1; i <= 5; i++ {
		wm, err := ownerA.Append(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: "s3cas-part", Epoch: 1},
			IdempotencyKey: fmt.Sprintf("e1-%d", i),
			Payload:        sim.EncodeKVOp(sim.KVOp{Op: "put", Key: fmt.Sprintf("k%d", i), Value: fmt.Sprintf("v%d", i)}),
		})
		if err != nil {
			t.Fatalf("ownerA Append %d (with injected transient faults): %v", i, err)
		}
		if wm.Index != uint64(i) || wm.Epoch != 1 {
			t.Fatalf("unexpected watermark on append %d: %+v", i, wm)
		}
	}

	if backend.Stats().TransientErrorsInjected < 2 {
		t.Fatalf("expected transient errors to be injected and retried, stats=%+v", backend.Stats())
	}

	// Verify non-blocking SnapshotCutTrigger fired when WAL depth hit MaxWALRecords=4.
	select {
	case trigWM := <-cutTriggerCh:
		if trigWM.Index < 4 {
			t.Fatalf("expected SnapshotCutTrigger watermark >= 4, got %+v", trigWM)
		}
	default:
		t.Fatalf("expected SnapshotCutTrigger to fire after 5 writes (MaxWALRecords=4)")
	}
	if !ownerA.WALDepth().NeedsSnapshotCut {
		t.Fatalf("expected WALDepth().NeedsSnapshotCut == true")
	}
	ownerA.NotifySnapshotCut(5)
	if ownerA.WALDepth().NeedsSnapshotCut {
		t.Fatalf("expected WALDepth().NeedsSnapshotCut == false after NotifySnapshotCut(5)")
	}

	// Competing owner B claims Epoch 2 via PutIfMatch on epoch_manifest.json.
	ownerB, err := s3cas.Open(ctx, s3cas.Config{
		PartitionID: "s3cas-part",
		Epoch:       2,
		OwnerID:     "owner-B",
		Prefix:      prefix,
		Backend:     backend,
	})
	if err != nil {
		t.Fatalf("Open ownerB epoch 2: %v", err)
	}
	defer func() { _ = ownerB.Close() }()

	// Stale owner A MUST be immediately fenced with ErrFenced + ErrPreconditionFailed (412)!
	_, staleErr := ownerA.Append(ctx, replication.CommandEnvelope{
		Watermark:      replication.Watermark{PartitionID: "s3cas-part", Epoch: 1},
		IdempotencyKey: "stale-zombie",
		Payload:        sim.EncodeKVOp(sim.KVOp{Op: "put", Key: "zombie", Value: "BAD"}),
	})
	if !errors.Is(staleErr, virtuallog.ErrFenced) || !errors.Is(staleErr, objstore.ErrPreconditionFailed) {
		t.Fatalf("expected stale ownerA to be fenced with ErrFenced + ErrPreconditionFailed, got %v", staleErr)
	}
	if backend.Stats().Conflict412Count == 0 {
		t.Fatalf("expected Conflict412Count > 0 after fencing stale ownerA")
	}

	// Owner B writes under Epoch 2 via PartitionHost + exports snapshots + runs
	// objstore.GarbageCollectRemote to verify <prefix>/wal/... is 100% GC-safe!
	hostDir := filepath.Join(t.TempDir(), "gc-host")
	host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:      "s3cas-part",
		OwnerID:          "owner-B",
		DBDir:            hostDir,
		Backend:          backend,
		Prefix:           prefix,
		Loglet:           ownerB,
		ApplyFuncFactory: sim.NewKVApplyFunc,
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost ownerB: %v", err)
	}
	defer func() { _ = host.Close() }()

	for snapRound := 1; snapRound <= 3; snapRound++ {
		op := sim.KVOp{Op: "put", Key: fmt.Sprintf("e2-k%d", snapRound), Value: fmt.Sprintf("e2-v%d", snapRound)}
		if _, err := host.Propose(ctx, fmt.Sprintf("e2-cmd-%d", snapRound), sim.EncodeKVOp(op), nil); err != nil {
			t.Fatalf("Propose round %d: %v", snapRound, err)
		}
		if _, _, err := host.CheckpointCut(ctx); err != nil {
			t.Fatalf("CheckpointCut round %d: %v", snapRound, err)
		}
	}

	// Write one more WAL record AFTER the latest snapshot cut so it exists only in <prefix>/wal/...
	if _, err := host.Propose(ctx, "e2-tail", sim.EncodeKVOp(sim.KVOp{Op: "put", Key: "tail", Value: "survives-gc"}), nil); err != nil {
		t.Fatalf("Propose e2-tail: %v", err)
	}

	// Collect all <prefix>/wal/... keys before running GarbageCollectRemote.
	walListBefore, err := backend.List(ctx, prefix+"/wal/", "", 1000)
	if err != nil {
		t.Fatalf("List wal before GC: %v", err)
	}
	if len(walListBefore.Objects) == 0 {
		t.Fatalf("expected WAL objects under %s/wal/", prefix)
	}

	gcStats, err := objstore.GarbageCollectRemote(ctx, backend, prefix, objstore.GCOptions{
		KeepRecentSnapshots: 1,
		MinRetentionAge:     0,
		MinObjectAge:        0,
	})
	if err != nil {
		t.Fatalf("GarbageCollectRemote: %v", err)
	}
	if gcStats.ExpiredManifestsDeleted == 0 {
		t.Fatalf("expected GC to sweep older snapshots while preserving WAL, stats=%+v", gcStats)
	}

	walListAfter, err := backend.List(ctx, prefix+"/wal/", "", 1000)
	if err != nil {
		t.Fatalf("List wal after GC: %v", err)
	}
	if len(walListAfter.Objects) != len(walListBefore.Objects) {
		t.Fatalf("GarbageCollectRemote deleted WAL objects! before=%d after=%d", len(walListBefore.Objects), len(walListAfter.Objects))
	}

	// Cold-recover Epoch 2 WAL directly via a brand-new ReadOnly s3cas.Loglet.
	coldReader, err := s3cas.Open(ctx, s3cas.Config{
		PartitionID: "s3cas-part",
		Epoch:       2,
		Prefix:      prefix,
		Backend:     backend,
		ReadOnly:    true,
	})
	if err != nil {
		t.Fatalf("Open coldReader: %v", err)
	}
	defer func() { _ = coldReader.Close() }()

	recs, err := coldReader.ReadRange(ctx, 1, 0)
	if err != nil {
		t.Fatalf("coldReader ReadRange: %v", err)
	}
	if len(recs) != 4 {
		t.Fatalf("expected 4 recovered epoch 2 WAL records after GC, got %d", len(recs))
	}
	if !strings.Contains(string(recs[3].Payload), "survives-gc") {
		t.Fatalf("unexpected 4th WAL record payload: %s", string(recs[3].Payload))
	}
}

func TestSim_PartitionHostEmptyMountAndETagCASRoundTrip(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	backend := sim.NewFaultyBackend(99)
	const prefix = "cluster/empty-mount-p1"

	l1, err := s3cas.Open(ctx, s3cas.Config{
		PartitionID: "p1",
		Epoch:       1,
		OwnerID:     "host-1",
		Prefix:      prefix,
		Backend:     backend,
	})
	if err != nil {
		t.Fatalf("Open l1: %v", err)
	}

	// 1. Empty-partition initial mount: <prefix>/manifest.json returns ErrNotFound
	//    -> zero Watermark and CurrentETag() == "".
	host1, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:      "p1",
		OwnerID:          "host-1",
		DBDir:            filepath.Join(t.TempDir(), "host1"),
		Backend:          backend,
		Prefix:           prefix,
		Loglet:           l1,
		ApplyFuncFactory: sim.NewKVApplyFunc,
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost empty mount: %v", err)
	}
	defer func() { _ = host1.Close() }()

	wm0, err := host1.Watermark()
	if err != nil {
		t.Fatalf("Watermark empty: %v", err)
	}
	if wm0.Index != 0 || host1.CurrentETag() != "" {
		t.Fatalf("expected zero watermark and empty ETag on empty mount, got wm=%+v etag=%q", wm0, host1.CurrentETag())
	}

	// First write + CheckpointCut succeeds via If-None-Match: *.
	if _, err := host1.Propose(ctx, "k1", sim.EncodeKVOp(sim.KVOp{Op: "put", Key: "alpha", Value: "one"}), nil); err != nil {
		t.Fatalf("host1 Propose: %v", err)
	}
	_, etag1, err := host1.CheckpointCut(ctx)
	if err != nil || etag1 == "" {
		t.Fatalf("host1 CheckpointCut #1: etag=%q err=%v", etag1, err)
	}
	if host1.CurrentETag() != etag1 {
		t.Fatalf("host1 CurrentETag = %q, want %q", host1.CurrentETag(), etag1)
	}

	// 2. Cold-mount Host 2 on Epoch 2 -> InstallSnapshotCut etag round-trips
	//    directly into host2.CurrentETag() without a racy re-read.
	l2, err := s3cas.Open(ctx, s3cas.Config{
		PartitionID: "p1",
		Epoch:       2,
		OwnerID:     "host-2",
		Prefix:      prefix,
		Backend:     backend,
	})
	if err != nil {
		t.Fatalf("Open l2: %v", err)
	}

	host2, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:      "p1",
		OwnerID:          "host-2",
		DBDir:            filepath.Join(t.TempDir(), "host2"),
		Backend:          backend,
		Prefix:           prefix,
		Loglet:           l2,
		ApplyFuncFactory: sim.NewKVApplyFunc,
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost host2: %v", err)
	}
	defer func() { _ = host2.Close() }()

	if host2.CurrentETag() != etag1 {
		t.Fatalf("host2 did not preserve InstallSnapshotCut ETag: got %q want %q", host2.CurrentETag(), etag1)
	}

	if _, err := host2.Propose(ctx, "k2", sim.EncodeKVOp(sim.KVOp{Op: "put", Key: "beta", Value: "two"}), nil); err != nil {
		t.Fatalf("host2 Propose: %v", err)
	}
	_, etag2, err := host2.CheckpointCut(ctx)
	if err != nil || etag2 == "" || etag2 == etag1 {
		t.Fatalf("host2 CheckpointCut #2: etag=%q (prev=%q) err=%v", etag2, etag1, err)
	}

	// 3. Stale host1 (still holding etag1) MUST fail CheckpointCut with ErrPreconditionFailed!
	if _, _, err := host1.CheckpointCut(ctx); !errors.Is(err, objstore.ErrPreconditionFailed) {
		t.Fatalf("expected stale host1 CheckpointCut to fail with ErrPreconditionFailed, got %v", err)
	}
}

func TestSim_HotColdEpochHandoffFullLifecycle(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	backend := sim.NewFaultyBackend(20261215)
	const (
		partID = "handoff-p1"
		prefix = "cluster/handoff-p1"
	)

	// Epoch 1: Start Hot on disaggregated Safekeeper Raft quorum.
	sk1, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:   partID,
		Epoch:         1,
		NodeIDs:       []uint64{1, 2, 3},
		TickInterval:  10 * time.Millisecond,
		ElectionTick:  8,
		HeartbeatTick: 1,
		Transport:     safekeeper.NewMemoryTransport(101),
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet epoch 1: %v", err)
	}
	if _, err := sk1.WaitLeader(ctx); err != nil {
		t.Fatalf("sk1 WaitLeader: %v", err)
	}

	host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:      partID,
		OwnerID:          "compute-1",
		DBDir:            filepath.Join(t.TempDir(), "compute1"),
		Backend:          backend,
		Prefix:           prefix,
		Loglet:           sk1,
		ApplyFuncFactory: sim.NewKVApplyFunc,
		ApplierOpts:      replication.Options{Sync: true},
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost epoch 1: %v", err)
	}

	model := sim.NewKVModel()

	// Write Batch 1 on Hot Safekeeper (Epoch 1), including non-idempotent append
	// + duplicate idempotency retry.
	for i := 0; i < 10; i++ {
		op := sim.KVOp{Op: "append", Key: fmt.Sprintf("k%d", i%4), Value: fmt.Sprintf("e1-%d;", i)}
		res, err := host.Propose(ctx, fmt.Sprintf("e1-idem-%d", i), sim.EncodeKVOp(op), nil)
		if err != nil {
			t.Fatalf("Epoch 1 Propose %d: %v", i, err)
		}
		wantResp := model.Apply(op)
		if string(res.Response) != wantResp || res.Duplicate {
			t.Fatalf("Epoch 1 Propose %d resp=%q dup=%v want=%q", i, string(res.Response), res.Duplicate, wantResp)
		}
	}

	// Retry an already-committed idempotency key on Epoch 1 -> MUST deduplicate
	// and return cached response without double-appending!
	dupRes, err := host.Propose(ctx, "e1-idem-0", sim.EncodeKVOp(sim.KVOp{Op: "append", Key: "k0", Value: "e1-0;"}), nil)
	if err != nil {
		t.Fatalf("Epoch 1 duplicate Propose: %v", err)
	}
	if !dupRes.Duplicate || string(dupRes.Response) != "e1-0;" {
		t.Fatalf("expected deduplicated cached response 'e1-0;', got dup=%v resp=%q", dupRes.Duplicate, string(dupRes.Response))
	}

	// Demote: Hot Safekeeper (Epoch 1) -> Cold S3 CAS (Epoch 2).
	var s3Epoch2 *s3cas.Loglet
	desc2, err := host.Demote(ctx, func(fctx context.Context, nextEpoch uint64) (virtuallog.Loglet, error) {
		var oerr error
		s3Epoch2, oerr = s3cas.Open(fctx, s3cas.Config{
			PartitionID: partID,
			Epoch:       nextEpoch,
			OwnerID:     "compute-1",
			Prefix:      prefix,
			Backend:     backend,
		})
		return s3Epoch2, oerr
	})
	if err != nil {
		t.Fatalf("Demote epoch 1->2: %v", err)
	}
	if desc2.Epoch != 2 || desc2.Tier != virtuallog.TierColdS3CAS || desc2.ManifestETag == "" {
		t.Fatalf("unexpected desc2 after Demote: %+v", desc2)
	}

	// Verify Epoch 1 Safekeeper writer is fenced!
	if _, err := sk1.Append(ctx, replication.CommandEnvelope{
		Watermark: replication.Watermark{PartitionID: partID, Epoch: 1},
		Payload:   sim.EncodeKVOp(sim.KVOp{Op: "put", Key: "stale-e1", Value: "BAD"}),
	}); !errors.Is(err, virtuallog.ErrEpochSealed) {
		t.Fatalf("expected Epoch 1 Safekeeper writer to be fenced with ErrEpochSealed, got %v", err)
	}

	// Write Batch 2 on Cold S3 CAS (Epoch 2).
	for i := 0; i < 10; i++ {
		op := sim.KVOp{Op: "append", Key: fmt.Sprintf("k%d", i%4), Value: fmt.Sprintf("e2-%d;", i)}
		res, err := host.Propose(ctx, fmt.Sprintf("e2-idem-%d", i), sim.EncodeKVOp(op), nil)
		if err != nil {
			t.Fatalf("Epoch 2 Propose %d: %v", i, err)
		}
		wantResp := model.Apply(op)
		if string(res.Response) != wantResp || res.Watermark.Epoch != 2 {
			t.Fatalf("Epoch 2 Propose %d resp=%q wm=%+v want=%q", i, string(res.Response), res.Watermark, wantResp)
		}
	}

	// Promote: Cold S3 CAS (Epoch 2) -> Hot Safekeeper (Epoch 3).
	var sk3 *safekeeper.Loglet
	desc3, err := host.Promote(ctx, func(fctx context.Context, nextEpoch uint64) (virtuallog.Loglet, error) {
		var cerr error
		sk3, cerr = safekeeper.NewClusterLoglet(safekeeper.Config{
			PartitionID:   partID,
			Epoch:         nextEpoch,
			NodeIDs:       []uint64{1, 2, 3},
			TickInterval:  10 * time.Millisecond,
			ElectionTick:  8,
			HeartbeatTick: 1,
			Transport:     safekeeper.NewMemoryTransport(303),
		})
		if cerr != nil {
			return nil, cerr
		}
		if _, werr := sk3.WaitLeader(fctx); werr != nil {
			_ = sk3.Close()
			return nil, werr
		}
		return sk3, nil
	})
	if err != nil {
		t.Fatalf("Promote epoch 2->3: %v", err)
	}
	defer func() {
		if sk3 != nil {
			_ = sk3.Close()
		}
	}()
	if desc3.Epoch != 3 || desc3.Tier != virtuallog.TierHotSafekeeper || desc3.ManifestETag == "" || desc3.ManifestETag == desc2.ManifestETag {
		t.Fatalf("unexpected desc3 after Promote: %+v (prev etag=%q)", desc3, desc2.ManifestETag)
	}

	// Verify Epoch 2 S3 CAS writer is fenced!
	if _, err := s3Epoch2.Append(ctx, replication.CommandEnvelope{
		Watermark: replication.Watermark{PartitionID: partID, Epoch: 2},
		Payload:   sim.EncodeKVOp(sim.KVOp{Op: "put", Key: "stale-e2", Value: "BAD"}),
	}); !errors.Is(err, virtuallog.ErrEpochSealed) {
		t.Fatalf("expected Epoch 2 s3cas writer to be fenced with ErrEpochSealed, got %v", err)
	}

	// Write Batch 3 on Hot Safekeeper (Epoch 3) WITHOUT calling CheckpointCut
	// so Epoch 3 mutations exist ONLY in the disaggregated Safekeeper WAL tail!
	var finalExpectedWM replication.Watermark
	for i := 0; i < 10; i++ {
		op := sim.KVOp{Op: "append", Key: fmt.Sprintf("k%d", i%4), Value: fmt.Sprintf("e3-%d;", i)}
		res, err := host.Propose(ctx, fmt.Sprintf("e3-idem-%d", i), sim.EncodeKVOp(op), nil)
		if err != nil {
			t.Fatalf("Epoch 3 Propose %d: %v", i, err)
		}
		wantResp := model.Apply(op)
		if string(res.Response) != wantResp || res.Watermark.Epoch != 3 {
			t.Fatalf("Epoch 3 Propose %d resp=%q wm=%+v want=%q", i, string(res.Response), res.Watermark, wantResp)
		}
		finalExpectedWM = res.Watermark
	}

	// Simulate compute-owner crash (close local TreeDB while disaggregated Epoch 3
	// Safekeeper quorum remains live) and cold-mount a brand-new PartitionHost!
	if err := host.CloseLocalOnly(); err != nil {
		t.Fatalf("CloseLocalOnly: %v", err)
	}

	coldHost, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:      partID,
		OwnerID:          "compute-2-recovered",
		DBDir:            filepath.Join(t.TempDir(), "compute2-cold"),
		Backend:          backend,
		Prefix:           prefix,
		Loglet:           sk3,
		ApplyFuncFactory: sim.NewKVApplyFunc,
		ApplierOpts:      replication.Options{Sync: true},
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost cold recovery: %v", err)
	}
	defer func() { _ = coldHost.Close() }()

	gotWM, err := coldHost.Watermark()
	if err != nil {
		t.Fatalf("coldHost Watermark: %v", err)
	}
	if gotWM != finalExpectedWM {
		t.Fatalf("cold-recovered watermark mismatch: got %+v, want %+v", gotWM, finalExpectedWM)
	}
	if coldHost.CurrentETag() != desc3.ManifestETag {
		t.Fatalf("cold-recovered ETag mismatch: got %q, want %q", coldHost.CurrentETag(), desc3.ManifestETag)
	}
	if err := model.VerifyDB(coldHost.DB()); err != nil {
		t.Fatalf("cold-recovered DB failed linearizability check across Epoch 1+2+3: %v", err)
	}
}

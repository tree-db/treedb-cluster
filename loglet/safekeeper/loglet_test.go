package safekeeper_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"treedb.dev/replication"

	"github.com/tree-db/treedb-cluster/loglet/safekeeper"
	"github.com/tree-db/treedb-cluster/virtuallog"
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

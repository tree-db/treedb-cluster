package safekeeper_test

import (
	"context"
	"errors"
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

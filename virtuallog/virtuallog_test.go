package virtuallog_test

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/objstore"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/virtuallog"
)

type stubLoglet struct {
	mu      sync.Mutex
	tier    virtuallog.Tier
	epoch   uint64
	partID  string
	records []virtuallog.Record
	sealed  bool
	closed  bool
}

func newStubLoglet(tier virtuallog.Tier, partID string, epoch uint64) *stubLoglet {
	return &stubLoglet{tier: tier, partID: partID, epoch: epoch}
}

func (s *stubLoglet) Tier() virtuallog.Tier { return s.tier }
func (s *stubLoglet) Epoch() uint64         { return s.epoch }

func (s *stubLoglet) Append(_ context.Context, env replication.CommandEnvelope) (replication.Watermark, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sealed {
		return replication.Watermark{}, virtuallog.ErrEpochSealed
	}
	if s.closed {
		return replication.Watermark{}, virtuallog.ErrClosed
	}
	idx := uint64(len(s.records) + 1)
	wm := replication.Watermark{
		PartitionID: s.partID,
		Epoch:       s.epoch,
		Term:        1,
		Index:       idx,
	}
	env.Version = replication.EnvelopeVersionV1
	env.Watermark = wm
	raw, err := replication.EncodeEnvelope(env)
	if err != nil {
		return replication.Watermark{}, err
	}
	s.records = append(s.records, virtuallog.Record{
		Watermark:      wm,
		IdempotencyKey: env.IdempotencyKey,
		Payload:        append([]byte(nil), env.Payload...),
		RawEnvelope:    raw,
	})
	return wm, nil
}

func (s *stubLoglet) ReadRange(_ context.Context, fromIndex uint64, limit int) ([]virtuallog.Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []virtuallog.Record
	for _, r := range s.records {
		if r.Watermark.Index < fromIndex {
			continue
		}
		out = append(out, r)
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, nil
}

func (s *stubLoglet) Seal(_ context.Context) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sealed = true
	return uint64(len(s.records)), nil
}

func (s *stubLoglet) Watermark(_ context.Context) (replication.Watermark, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return replication.Watermark{
		PartitionID: s.partID,
		Epoch:       s.epoch,
		Term:        1,
		Index:       uint64(len(s.records)),
	}, nil
}

func (s *stubLoglet) Close() error {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	return nil
}

func TestVirtualLogEpochFencingAndTierTransitions(t *testing.T) {
	ctx := context.Background()
	l1 := newStubLoglet(virtuallog.TierHotSafekeeper, "p1", 1)
	vl, err := virtuallog.NewVirtualLog("p1", "owner-a", l1, "")
	if err != nil {
		t.Fatalf("NewVirtualLog: %v", err)
	}
	defer func() { _ = vl.Close() }()

	// Append succeeds on active epoch 1.
	wm, err := vl.Append(ctx, replication.CommandEnvelope{
		Watermark: replication.Watermark{PartitionID: "p1", Epoch: 1},
		Payload:   []byte("v1"),
	})
	if err != nil {
		t.Fatalf("Append epoch 1: %v", err)
	}
	if wm.Epoch != 1 || wm.Index != 1 {
		t.Fatalf("unexpected watermark: %+v", wm)
	}

	// Future epoch is fenced.
	if _, err := vl.Append(ctx, replication.CommandEnvelope{
		Watermark: replication.Watermark{PartitionID: "p1", Epoch: 2},
		Payload:   []byte("future"),
	}); !errors.Is(err, virtuallog.ErrFenced) {
		t.Fatalf("expected ErrFenced for future epoch, got %v", err)
	}

	// Promote on TierHotSafekeeper must fail with ErrInvalidTierTransition.
	if _, err := vl.Promote(ctx, func(_ context.Context, nextEpoch uint64) (virtuallog.Loglet, error) {
		return newStubLoglet(virtuallog.TierHotSafekeeper, "p1", nextEpoch), nil
	}, nil); !errors.Is(err, virtuallog.ErrInvalidTierTransition) {
		t.Fatalf("expected ErrInvalidTierTransition on hot->hot Promote, got %v", err)
	}

	// Demote Hot (epoch 1) -> Cold (epoch 2).
	var l2 *stubLoglet
	desc2, err := vl.Demote(ctx, func(_ context.Context, nextEpoch uint64) (virtuallog.Loglet, error) {
		l2 = newStubLoglet(virtuallog.TierColdS3CAS, "p1", nextEpoch)
		return l2, nil
	}, func(_ context.Context, _ virtuallog.Loglet, sealedWM replication.Watermark) (string, error) {
		if sealedWM.Epoch != 1 || sealedWM.Index != 1 {
			t.Fatalf("unexpected sealedWM: %+v", sealedWM)
		}
		return `"etag-e1"`, nil
	})
	if err != nil {
		t.Fatalf("Demote: %v", err)
	}
	if desc2.Epoch != 2 || desc2.Tier != virtuallog.TierColdS3CAS || desc2.ManifestETag != `"etag-e1"` {
		t.Fatalf("unexpected desc2: %+v", desc2)
	}

	// Old epoch 1 loglet is sealed; stale VirtualLog append with epoch 1 returns ErrStaleEpoch.
	if _, err := l1.Append(ctx, replication.CommandEnvelope{Payload: []byte("stale")}); !errors.Is(err, virtuallog.ErrEpochSealed) {
		t.Fatalf("expected ErrEpochSealed on sealed l1, got %v", err)
	}
	if _, err := vl.Append(ctx, replication.CommandEnvelope{
		Watermark: replication.Watermark{PartitionID: "p1", Epoch: 1},
		Payload:   []byte("stale"),
	}); !errors.Is(err, virtuallog.ErrStaleEpoch) {
		t.Fatalf("expected ErrStaleEpoch on VirtualLog epoch 1 append, got %v", err)
	}

	// Promote Cold (epoch 2) -> Hot (epoch 3).
	desc3, err := vl.Promote(ctx, func(_ context.Context, nextEpoch uint64) (virtuallog.Loglet, error) {
		return newStubLoglet(virtuallog.TierHotSafekeeper, "p1", nextEpoch), nil
	}, func(_ context.Context, _ virtuallog.Loglet, _ replication.Watermark) (string, error) {
		return `"etag-e2"`, nil
	})
	if err != nil {
		t.Fatalf("Promote: %v", err)
	}
	if desc3.Epoch != 3 || desc3.Tier != virtuallog.TierHotSafekeeper || desc3.ManifestETag != `"etag-e2"` {
		t.Fatalf("unexpected desc3: %+v", desc3)
	}
	if _, err := l2.Append(ctx, replication.CommandEnvelope{Payload: []byte("stale-e2")}); !errors.Is(err, virtuallog.ErrEpochSealed) {
		t.Fatalf("expected ErrEpochSealed on sealed l2, got %v", err)
	}

	hist := vl.Coordinator().History()
	if len(hist) != 2 || !hist[0].Sealed || !hist[1].Sealed || hist[0].Epoch != 1 || hist[1].Epoch != 2 {
		t.Fatalf("unexpected epoch history: %+v", hist)
	}
}

func TestPartitionHost_MissingSnapshotObjectFailsClosed(t *testing.T) {
	ctx := context.Background()
	backend := objstore.NewMemoryBackend()
	const prefix = "cluster/corrupt-snap"

	l1 := newStubLoglet(virtuallog.TierColdS3CAS, "p-corrupt", 1)
	host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: "p-corrupt",
		OwnerID:     "owner-1",
		DBDir:       filepath.Join(t.TempDir(), "src"),
		Backend:     backend,
		Prefix:      prefix,
		Loglet:      l1,
		ApplyFunc: func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
			return []byte("ok"), batch.Set([]byte("k1"), env.Payload)
		},
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost initial: %v", err)
	}
	if _, err := host.Propose(ctx, "cmd-1", []byte("important-data"), nil); err != nil {
		t.Fatalf("Propose: %v", err)
	}
	manifest, _, err := host.CheckpointCut(ctx)
	if err != nil {
		t.Fatalf("CheckpointCut: %v", err)
	}
	if err := host.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Delete the snapshot's metadata archive while keeping <prefix>/manifest.json
	// intact. OpenPartitionHost MUST fail closed rather than silently mounting
	// as an empty partition and losing committed data!
	metaKey := prefix + "/" + manifest.MetaFile
	if err := backend.Delete(ctx, metaKey); err != nil {
		t.Fatalf("Delete(%q): %v", metaKey, err)
	}

	l2 := newStubLoglet(virtuallog.TierColdS3CAS, "p-corrupt", 2)
	_, mountErr := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: "p-corrupt",
		OwnerID:     "owner-2",
		DBDir:       filepath.Join(t.TempDir(), "dst"),
		Backend:     backend,
		Prefix:      prefix,
		Loglet:      l2,
		ApplyFunc: func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
			return []byte("ok"), batch.Set([]byte("k1"), env.Payload)
		},
	})
	if mountErr == nil {
		t.Fatalf("expected OpenPartitionHost to fail closed when manifest exists but snapshot object is missing")
	}
	if !errors.Is(mountErr, objstore.ErrNotFound) {
		t.Fatalf("expected error wrapping objstore.ErrNotFound, got: %v", mountErr)
	}
}

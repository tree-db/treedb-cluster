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
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/virtuallog"
)

type transferableSimLoglet struct {
	*simLoglet
	transferMu  sync.Mutex
	leaderID    uint64
	transfers   []uint64
	onTransfer  func(ctx context.Context, targetNodeID uint64) error
	transferErr error
}

var _ virtuallog.LeaderTransferrer = (*transferableSimLoglet)(nil)

func (l *transferableSimLoglet) TransferLeader(ctx context.Context, targetNodeID uint64) error {
	if l.onTransfer != nil {
		if err := l.onTransfer(ctx, targetNodeID); err != nil {
			return err
		}
	}
	l.transferMu.Lock()
	defer l.transferMu.Unlock()
	if l.transferErr != nil {
		return l.transferErr
	}
	l.leaderID = targetNodeID
	l.transfers = append(l.transfers, targetNodeID)
	return nil
}

func testKVApply(db *treedb.DB) replication.ApplyFunc {
	return func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
		key := append([]byte("k/"), []byte(env.IdempotencyKey)...)
		if err := batch.Set(key, env.Payload); err != nil {
			return nil, err
		}
		return nil, nil
	}
}

func TestPartitionHost_TransferLeadership(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	base := newSimLoglet(nil, "vl-transfer-p1", 1, virtuallog.TierHotSafekeeper, 1, 0)
	var readsDuringTransfer atomic.Int64
	transferEntered := make(chan struct{})
	releaseTransfer := make(chan struct{})

	var host *virtuallog.PartitionHost
	tl := &transferableSimLoglet{
		simLoglet: base,
		leaderID:  1,
		onTransfer: func(ctx context.Context, targetNodeID uint64) error {
			close(transferEntered)
			// Verify Read (dbMu.RLock) succeeds concurrently while TransferLeadership
			// is running — proving opMu and dbMu are NOT held across TransferLeader!
			if err := host.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(db *treedb.DB) error {
				readsDuringTransfer.Add(1)
				return nil
			}); err != nil {
				return fmt.Errorf("concurrent Read during TransferLeader failed: %w", err)
			}
			select {
			case <-releaseTransfer:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	}

	var err error
	host, err = virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            "vl-transfer-p1",
		OwnerID:                "owner-1",
		DBDir:                  filepath.Join(t.TempDir(), "db"),
		Loglet:                 tl,
		ApplyFuncFactory:       testKVApply,
		AllowNoSnapshotBackend: true,
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost: %v", err)
	}
	defer func() { _ = host.Close() }()

	if _, err := host.Propose(ctx, "k1", []byte("v1"), nil); err != nil {
		t.Fatalf("Propose k1: %v", err)
	}

	// Validation: targetNodeID == 0 fails closed with ErrInvalidConfig.
	if err := host.TransferLeadership(ctx, 0); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("TransferLeadership(0): got %v, want ErrInvalidConfig", err)
	}

	// Launch TransferLeadership(2) while a concurrent Propose waits cleanly on appendMu.
	transferErrCh := make(chan error, 1)
	go func() {
		transferErrCh <- host.TransferLeadership(ctx, 2)
	}()

	<-transferEntered

	// Start a concurrent Propose while TransferLeadership holds appendMu.Lock().
	proposeDone := make(chan error, 1)
	go func() {
		_, perr := host.Propose(ctx, "k2", []byte("v2"), nil)
		proposeDone <- perr
	}()

	// Give the concurrent Propose a brief moment to block on appendMu, then release transfer.
	time.Sleep(10 * time.Millisecond)
	close(releaseTransfer)

	if err := <-transferErrCh; err != nil {
		t.Fatalf("TransferLeadership(2): %v", err)
	}
	if err := <-proposeDone; err != nil {
		t.Fatalf("concurrent Propose during TransferLeadership(2): %v", err)
	}
	if readsDuringTransfer.Load() == 0 {
		t.Fatalf("expected concurrent Read to succeed during TransferLeader without blocking")
	}

	tl.transferMu.Lock()
	gotLeader := tl.leaderID
	tl.transferMu.Unlock()
	if gotLeader != 2 {
		t.Fatalf("leaderID = %d, want 2", gotLeader)
	}
}

func TestPartitionHost_TransferLeadership_UnsupportedLoglet(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	plainLoglet := newSimLoglet(nil, "vl-no-transfer", 1, virtuallog.TierColdS3CAS, 1, 0)
	host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            "vl-no-transfer",
		OwnerID:                "owner-1",
		DBDir:                  filepath.Join(t.TempDir(), "db"),
		Loglet:                 plainLoglet,
		ApplyFuncFactory:       testKVApply,
		AllowNoSnapshotBackend: true,
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost: %v", err)
	}
	defer func() { _ = host.Close() }()

	if err := host.TransferLeadership(ctx, 2); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("TransferLeadership on non-LeaderTransferrer: got %v, want ErrUnsupported", err)
	}
}

func TestPartitionHost_HandOffPrimary_CatchUpAbortAndStepDown(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	tl := &transferableSimLoglet{
		simLoglet: newSimLoglet(nil, "vl-handoff-p1", 1, virtuallog.TierHotSafekeeper, 1, 0),
		leaderID:  1,
	}
	host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            "vl-handoff-p1",
		OwnerID:                "owner-1",
		DBDir:                  filepath.Join(t.TempDir(), "db"),
		Loglet:                 tl,
		ApplyFuncFactory:       testKVApply,
		AllowNoSnapshotBackend: true,
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost: %v", err)
	}
	defer func() { _ = host.Close() }()

	res1, err := host.Propose(ctx, "k1", []byte("v1"), nil)
	if err != nil {
		t.Fatalf("Propose k1: %v", err)
	}

	// If VerifyCatchUp fails, HandOffPrimary must abort cleanly and keep RolePrimary.
	catchUpErr := errors.New("standby lagging")
	_, err = host.HandOffPrimary(ctx, virtuallog.HandOffOptions{
		TargetNodeID:       2,
		LeaderHint:         "http://standby-2:8080",
		StepDownToFollower: true,
		VerifyCatchUp: func(_ context.Context, wm replication.Watermark) error {
			if wm != res1.Watermark {
				return fmt.Errorf("drainedWM=%+v, want %+v", wm, res1.Watermark)
			}
			return catchUpErr
		},
	})
	if !errors.Is(err, catchUpErr) {
		t.Fatalf("HandOffPrimary with failing VerifyCatchUp: got %v, want %v", err, catchUpErr)
	}
	if host.Role() != virtuallog.RolePrimary {
		t.Fatalf("host role after aborted handoff = %s, want primary", host.Role())
	}

	// Host must still accept writes after aborted handoff.
	res2, err := host.Propose(ctx, "k2", []byte("v2"), nil)
	if err != nil {
		t.Fatalf("Propose k2 after aborted handoff: %v", err)
	}

	// Successful handoff with StepDownToFollower + LeaderHint.
	var verifiedWM replication.Watermark
	hres, err := host.HandOffPrimary(ctx, virtuallog.HandOffOptions{
		TargetNodeID:              3,
		LeaderHint:                "http://standby-3:8080",
		StepDownToFollower:        true,
		StartTailingAfterStepDown: true,
		VerifyCatchUp: func(_ context.Context, wm replication.Watermark) error {
			verifiedWM = wm
			return nil
		},
	})
	if err != nil {
		t.Fatalf("HandOffPrimary: %v", err)
	}
	if !hres.SteppedDown || hres.DrainedWM != res2.Watermark || verifiedWM != res2.Watermark {
		t.Fatalf("unexpected HandOffResult=%+v verifiedWM=%+v want=%+v", hres, verifiedWM, res2.Watermark)
	}
	if host.Role() != virtuallog.RoleFollower {
		t.Fatalf("host role after step-down = %s, want follower", host.Role())
	}
	hint, nodeID := host.LeaderHint()
	if hint != "http://standby-3:8080" || nodeID != 3 {
		t.Fatalf("LeaderHint() = (%q, %d), want (%q, 3)", hint, nodeID, "http://standby-3:8080")
	}

	// Subsequent Propose must fail closed with *NotLeaderError matching both ErrNotLeader and ErrReadOnlyReplica.
	_, err = host.Propose(ctx, "k3", []byte("v3"), nil)
	if !errors.Is(err, virtuallog.ErrNotLeader) {
		t.Fatalf("Propose after step-down: got %v, want ErrNotLeader", err)
	}
	if !errors.Is(err, virtuallog.ErrReadOnlyReplica) {
		t.Fatalf("Propose after step-down: got %v, want ErrReadOnlyReplica compatibility", err)
	}
	var nle *virtuallog.NotLeaderError
	if !errors.As(err, &nle) || nle.LeaderHint != "http://standby-3:8080" || nle.LeaderNodeID != 3 {
		t.Fatalf("NotLeaderError mismatch: %+v", nle)
	}
}

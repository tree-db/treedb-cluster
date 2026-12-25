package safekeeper_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/loglet/safekeeper"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

func TestSafekeeper_TransferLeaderSub25ms(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:      "sk-transfer-sub25",
		Epoch:            1,
		NodeIDs:          []uint64{1, 2, 3},
		TickInterval:     10 * time.Millisecond,
		ElectionTick:     10,
		HeartbeatTick:    1,
		QuiesceIdleTicks: -1,
		Transport:        safekeeper.NewMemoryTransport(108),
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet: %v", err)
	}
	defer func() { _ = sk.Close() }()

	// Compile-time check: *safekeeper.Loglet implements virtuallog.LeaderTransferrer.
	var _ virtuallog.LeaderTransferrer = sk

	initLeader, err := sk.WaitLeader(ctx)
	if err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}
	if initLeader != 1 {
		if err := sk.TransferLeader(ctx, 1); err != nil {
			t.Fatalf("initial TransferLeader(1): %v", err)
		}
	}
	if got := sk.LeaderID(); got != 1 {
		t.Fatalf("expected initial leader 1, got %d", got)
	}

	// Start continuous concurrent Append writers while transferring leadership 1 -> 2 -> 3 -> 1.
	type ackedWrite struct {
		wm      replication.Watermark
		payload string
	}
	var (
		ackMu   sync.Mutex
		acked   = make(map[uint64]ackedWrite)
		seq     atomic.Uint64
		errCnt  atomic.Int64
		firstMu sync.Mutex
		first   error
		stopCh  = make(chan struct{})
		wg      sync.WaitGroup
	)
	const writers = 8
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for {
				select {
				case <-stopCh:
					return
				default:
				}
				n := seq.Add(1)
				payload := fmt.Sprintf("w%d-seq-%d", worker, n)
				wctx, wcancel := context.WithTimeout(ctx, 5*time.Second)
				wm, err := sk.Append(wctx, replication.CommandEnvelope{
					Watermark:      replication.Watermark{PartitionID: "sk-transfer-sub25", Epoch: 1},
					IdempotencyKey: payload,
					Payload:        []byte(payload),
				})
				wcancel()
				if err != nil {
					if errCnt.Add(1) == 1 {
						firstMu.Lock()
						first = err
						firstMu.Unlock()
					}
					return
				}
				ackMu.Lock()
				acked[wm.Index] = ackedWrite{wm: wm, payload: payload}
				ackMu.Unlock()
			}
		}(w)
	}

	// Wait until initial writes are flowing before starting transfers.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		ackMu.Lock()
		n := len(acked)
		ackMu.Unlock()
		if n >= 16 {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}

	sequence := []uint64{2, 3, 1}
	for _, target := range sequence {
		tctx, tcancel := context.WithTimeout(ctx, 2*time.Second)
		start := time.Now()
		err := sk.TransferLeader(tctx, target)
		elapsed := time.Since(start)
		tcancel()
		if err != nil {
			close(stopCh)
			wg.Wait()
			t.Fatalf("TransferLeader(%d) failed after %v: %v", target, elapsed, err)
		}
		if got := sk.LeaderID(); got != target {
			close(stopCh)
			wg.Wait()
			t.Fatalf("LeaderID after TransferLeader(%d) = %d, want %d", target, got, target)
		}
		if elapsed >= 25*time.Millisecond {
			close(stopCh)
			wg.Wait()
			t.Fatalf("TransferLeader(%d) took %v, want <25ms", target, elapsed)
		}
		t.Logf("TransferLeader -> %d completed in %v", target, elapsed)
		// Let concurrent writers commit more records on the new leader.
		time.Sleep(5 * time.Millisecond)
	}

	close(stopCh)
	wg.Wait()

	if n := errCnt.Load(); n != 0 {
		t.Fatalf("concurrent writers saw %d errors (first=%v), want 0", n, first)
	}

	ackMu.Lock()
	totalAcked := len(acked)
	ackSnapshot := make(map[uint64]ackedWrite, totalAcked)
	for k, v := range acked {
		ackSnapshot[k] = v
	}
	ackMu.Unlock()

	if totalAcked < 32 {
		t.Fatalf("expected >= 32 acknowledged writes during transfers, got %d", totalAcked)
	}

	recs, err := sk.ReadRange(ctx, 1, 0)
	if err != nil {
		t.Fatalf("ReadRange: %v", err)
	}
	byIdx := make(map[uint64]virtuallog.Record, len(recs))
	for _, r := range recs {
		byIdx[r.Watermark.Index] = r
	}
	for idx, want := range ackSnapshot {
		got, ok := byIdx[idx]
		if !ok {
			t.Fatalf("acknowledged write at index %d (%q) missing after transfers", idx, want.payload)
		}
		if got.Watermark != want.wm || string(got.Payload) != want.payload {
			t.Fatalf("record mismatch at index %d: got (%+v, %q), want (%+v, %q)",
				idx, got.Watermark, string(got.Payload), want.wm, want.payload)
		}
	}
}

func TestSafekeeper_TransferLeader_ValidationAndIdempotency(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:   "sk-transfer-validate",
		Epoch:         1,
		NodeIDs:       []uint64{1, 2, 3},
		TickInterval:  10 * time.Millisecond,
		ElectionTick:  8,
		HeartbeatTick: 1,
		Transport:     safekeeper.NewMemoryTransport(109),
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet: %v", err)
	}
	defer func() { _ = sk.Close() }()

	leader, err := sk.WaitLeader(ctx)
	if err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}

	// targetNodeID == 0 must fail closed with ErrInvalidConfig.
	if err := sk.TransferLeader(ctx, 0); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("TransferLeader(0): got %v, want ErrInvalidConfig", err)
	}

	// Unknown / non-voting node ID must fail closed with ErrInvalidConfig.
	if err := sk.TransferLeader(ctx, 99); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("TransferLeader(99): got %v, want ErrInvalidConfig", err)
	}

	// Transferring to current leader is an immediate idempotent no-op.
	if err := sk.TransferLeader(ctx, leader); err != nil {
		t.Fatalf("TransferLeader(current leader %d): %v", leader, err)
	}

	// Closed loglet must fail closed with ErrClosed.
	if err := sk.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := sk.TransferLeader(ctx, leader); !errors.Is(err, virtuallog.ErrClosed) {
		t.Fatalf("TransferLeader on closed loglet: got %v, want ErrClosed", err)
	}
}

func TestSafekeeper_TransferLeader_20HandoffsPauseUnderC32Load(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:      "sk-transfer-c32",
		Epoch:            1,
		NodeIDs:          []uint64{1, 2, 3},
		TickInterval:     10 * time.Millisecond,
		ElectionTick:     10,
		HeartbeatTick:    1,
		QuiesceIdleTicks: -1,
		Transport:        safekeeper.NewMemoryTransport(110),
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet: %v", err)
	}
	defer func() { _ = sk.Close() }()

	if _, err := sk.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}

	const (
		concurrency = 32
		handoffs    = 20
	)
	var (
		ackMu          sync.Mutex
		acked          = make(map[uint64]string)
		latMu          sync.Mutex
		handoffLats    = make([]time.Duration, 0, handoffs)
		writePauseLats = make([]time.Duration, 0, handoffs)
		lastAckNano    atomic.Int64
		seq            atomic.Uint64
		errCnt         atomic.Int64
		firstErr       atomic.Pointer[error]
		stopCh         = make(chan struct{})
		wg             sync.WaitGroup
	)
	lastAckNano.Store(time.Now().UnixNano())

	for c := 0; c < concurrency; c++ {
		wg.Add(1)
		go func(cid int) {
			defer wg.Done()
			for {
				select {
				case <-stopCh:
					return
				default:
				}
				n := seq.Add(1)
				val := fmt.Sprintf("c%d-%d", cid, n)
				wctx, wcancel := context.WithTimeout(ctx, 5*time.Second)
				wm, err := sk.Append(wctx, replication.CommandEnvelope{
					Watermark:      replication.Watermark{PartitionID: "sk-transfer-c32", Epoch: 1},
					IdempotencyKey: val,
					Payload:        []byte(val),
				})
				wcancel()
				if err != nil {
					errCnt.Add(1)
					errCopy := err
					firstErr.CompareAndSwap(nil, &errCopy)
					return
				}
				nowNano := time.Now().UnixNano()
				for {
					prev := lastAckNano.Load()
					if nowNano <= prev || lastAckNano.CompareAndSwap(prev, nowNano) {
						break
					}
				}
				ackMu.Lock()
				acked[wm.Index] = val
				ackMu.Unlock()
			}
		}(c)
	}

	// Warm up c=32 writers.
	time.Sleep(20 * time.Millisecond)

	nodes := []uint64{1, 2, 3}
	for i := 0; i < handoffs; i++ {
		cur := sk.LeaderID()
		var target uint64
		for _, id := range nodes {
			if id != cur {
				target = id
				break
			}
		}
		if cur == 1 {
			target = 2
		} else if cur == 2 {
			target = 3
		} else {
			target = 1
		}

		start := time.Now()
		tctx, tcancel := context.WithTimeout(ctx, 2*time.Second)
		err := sk.TransferLeader(tctx, target)
		transferDone := time.Now()
		handoffDur := transferDone.Sub(start)
		tcancel()
		if err != nil {
			close(stopCh)
			wg.Wait()
			t.Fatalf("handoff %d (%d -> %d) failed: %v", i+1, cur, target, err)
		}
		// Wait for a write commit strictly after TransferLeader finished so
		// pauseDur measures true handoff + first post-handoff commit latency
		// (never matching a pre-transfer write on the old leader).
		postDeadline := time.Now().Add(2 * time.Second)
		var postAck int64
		for time.Now().Before(postDeadline) {
			postAck = lastAckNano.Load()
			if postAck > transferDone.UnixNano() {
				break
			}
			time.Sleep(100 * time.Microsecond)
		}
		if postAck <= transferDone.UnixNano() {
			close(stopCh)
			wg.Wait()
			t.Fatalf("handoff %d: no post-handoff write committed before deadline", i+1)
		}
		pauseDur := time.Duration(postAck - start.UnixNano())
		if pauseDur < 0 {
			pauseDur = 0
		}
		latMu.Lock()
		handoffLats = append(handoffLats, handoffDur)
		writePauseLats = append(writePauseLats, pauseDur)
		latMu.Unlock()

		time.Sleep(5 * time.Millisecond)
	}

	close(stopCh)
	wg.Wait()

	if n := errCnt.Load(); n != 0 {
		var fe error
		if p := firstErr.Load(); p != nil {
			fe = *p
		}
		t.Fatalf("c=32 writers saw %d errors (first=%v), want 0", n, fe)
	}

	slices.Sort(handoffLats)
	slices.Sort(writePauseLats)
	p50Handoff := handoffLats[len(handoffLats)/2]
	p99Handoff := handoffLats[(len(handoffLats)*99)/100]
	maxHandoff := handoffLats[len(handoffLats)-1]
	p50Pause := writePauseLats[len(writePauseLats)/2]
	p99Pause := writePauseLats[(len(writePauseLats)*99)/100]
	maxPause := writePauseLats[len(writePauseLats)-1]

	t.Logf("20 consecutive TransferLeader handoffs under c=32 writes: handoff p50=%v p99=%v max=%v | client write pause p50=%v p99=%v max=%v | totalAcked=%d",
		p50Handoff, p99Handoff, maxHandoff, p50Pause, p99Pause, maxPause, len(acked))

	maxPauseTarget := 25 * time.Millisecond
	if raceDetectorEnabled {
		// Go's -race detector adds 3-5x CPU overhead under 32 concurrent
		// writers on 2-vCPU CI runners; keep the strict 25ms production gate
		// for non-race runs and bound -race CI cleanly at 100ms.
		maxPauseTarget = 100 * time.Millisecond
	}
	if p99Pause >= maxPauseTarget {
		t.Fatalf("p99 client write pause %v >= %v target (race=%v)", p99Pause, maxPauseTarget, raceDetectorEnabled)
	}

	recs, err := sk.ReadRange(ctx, 1, 0)
	if err != nil {
		t.Fatalf("ReadRange: %v", err)
	}
	byIdx := make(map[uint64]string, len(recs))
	for _, r := range recs {
		byIdx[r.Watermark.Index] = string(r.Payload)
	}
	for idx, want := range acked {
		if got, ok := byIdx[idx]; !ok || got != want {
			t.Fatalf("lost or mismatched write at index %d: ok=%v got=%q want=%q", idx, ok, got, want)
		}
	}
}

func BenchmarkSafekeeper_TransferLeaderControlPath(b *testing.B) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:      "sk-transfer-bench",
		Epoch:            1,
		NodeIDs:          []uint64{1, 2, 3},
		TickInterval:     10 * time.Millisecond,
		ElectionTick:     10,
		HeartbeatTick:    1,
		QuiesceIdleTicks: -1,
		Transport:        safekeeper.NewMemoryTransport(111),
	})
	if err != nil {
		b.Fatalf("NewClusterLoglet: %v", err)
	}
	defer func() { _ = sk.Close() }()

	if _, err := sk.WaitLeader(ctx); err != nil {
		b.Fatalf("WaitLeader: %v", err)
	}

	targets := []uint64{1, 2, 3}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		cur := sk.LeaderID()
		var next uint64
		for _, id := range targets {
			if id != cur {
				next = id
				break
			}
		}
		if err := sk.TransferLeader(ctx, next); err != nil {
			b.Fatalf("TransferLeader(%d -> %d): %v", cur, next, err)
		}
		if got := sk.LeaderID(); got != next {
			b.Fatalf("LeaderID after TransferLeader(%d -> %d) = %d, want %d", cur, next, got, next)
		}
	}
}

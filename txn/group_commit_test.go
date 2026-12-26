package txn

import (
	"context"
	"encoding/binary"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	treedb "treedb.dev"
	"treedb.dev/engine/mvcc"

	"github.com/tree-db/treedb-distributed/hlc"
)

func TestIntentStore_DurableGroupCommitCoalescesConcurrentWriters(t *testing.T) {
	db, err := treedb.Open(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = db.Close() }()

	clk, err := hlc.NewClock(hlc.Config{})
	if err != nil {
		t.Fatalf("new clock: %v", err)
	}
	store, err := NewIntentStore(IntentStoreConfig{
		DB:      db,
		MVCC:    mvcc.New(db),
		Clock:   clk,
		Durable: true,
	})
	if err != nil {
		t.Fatalf("NewIntentStore: %v", err)
	}

	const workers = 16
	const iters = 8
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			for i := 0; i < iters; i++ {
				key := []byte(fmt.Sprintf("k/%02d/%03d", id, i))
				val := []byte(fmt.Sprintf("v-%d-%d", id, i))
				var tid TxnID
				binary.BigEndian.PutUint64(tid[:8], uint64(id+1))
				binary.BigEndian.PutUint64(tid[8:], uint64(i+1))
				ts := clk.Now()
				rec := &TxnRecord{
					ID:        tid,
					AnchorKey: key,
					ReadTS:    ts,
					CommitTS:  ts,
					Isolation: IsolationSerializable,
				}
				if err := store.WriteIntentBatch(ctx, rec, []WriteIntent{{Key: key, Value: val, Op: IntentPut}}); err != nil {
					errCh <- fmt.Errorf("worker %d iter %d WriteIntentBatch: %w", id, i, err)
					return
				}
				if err := store.ResolveIntentBatch(ctx, tid, TxnCommitted, clk.Now(), [][]byte{key}); err != nil {
					errCh <- fmt.Errorf("worker %d iter %d ResolveIntentBatch: %w", id, i, err)
					return
				}
				got, ok, rerr := store.ReadKey(ctx, &TxnRecord{Isolation: IsolationSerializable, ReadTS: clk.Now()}, key)
				if rerr != nil || !ok || string(got) != string(val) {
					errCh <- fmt.Errorf("worker %d iter %d ReadKey=(%q,%v,%v), want %q", id, i, got, ok, rerr, val)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	st := store.GroupCommitStats()
	if st.RawWaiters < workers*iters || st.MVCCWaiters < workers*iters {
		t.Fatalf("expected >= %d durable waiters, got %+v", workers*iters, st)
	}
	if st.RawWaves == 0 || st.MVCCWaves == 0 {
		t.Fatalf("expected non-zero durable group-commit waves, got %+v", st)
	}
	t.Logf("group commit stats: raw=%d waiters / %d waves (%.2fx), mvcc=%d waiters / %d waves (%.2fx), collisions=%d",
		st.RawWaiters, st.RawWaves, float64(st.RawWaiters)/float64(st.RawWaves),
		st.MVCCWaiters, st.MVCCWaves, float64(st.MVCCWaiters)/float64(st.MVCCWaves),
		st.MVCCSplitCollisions)
}

func TestIntentStore_DurableGroupCommitMVCCCollisionSplit(t *testing.T) {
	db, err := treedb.Open(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = db.Close() }()

	ms := mvcc.New(db)
	c := newCommitCoalescer(db, ms, nil)

	// Two waiters attempting the same (key, ts) in one wave must split cleanly
	// into two CommitGroupAt sub-waves rather than triggering a duplicate-key error.
	w1 := &mvccCommitWaiter{
		ts:   1000,
		muts: []mvcc.Mutation{{Key: []byte("dup-key"), Value: []byte("v1")}},
	}
	w2 := &mvccCommitWaiter{
		ts:   1000,
		muts: []mvcc.Mutation{{Key: []byte("dup-key"), Value: []byte("v2")}},
	}
	w1.done = dst.MakeChan[error](c.world, 1)
	w2.done = dst.MakeChan[error](c.world, 1)
	c.flushMVCCWave([]*mvccCommitWaiter{w1, w2})
	if err1, _ := w1.done.Recv(); err1 != nil {
		t.Fatalf("w1 err: %v", err1)
	}
	if err2, _ := w2.done.Recv(); err2 != nil {
		t.Fatalf("w2 err: %v", err2)
	}
	if st := c.stats(); st.MVCCSplitCollisions != 1 || st.MVCCWaves != 2 {
		t.Fatalf("expected 1 split collision across 2 waves, got %+v", st)
	}
}

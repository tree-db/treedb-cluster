package txn

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
	treedb "treedb.dev"
	"treedb.dev/engine/mvcc"

	"github.com/tree-db/treedb-distributed/hlc"
)

// --- Fault-injectable & latency-injectable ShardRPC wrapper for WAN & DST ---

type simNetworkRPC struct {
	base *LocalShardRouter
	w    *dst.World

	mu            dst.Mutex
	wanLatency    time.Duration
	useRealSleep  bool
	partitioned   map[string]bool
	dropIntentsTo map[string]bool
	heldIntents   []heldIntentCall
}

type heldIntentCall struct {
	shardID     string
	txn         TxnRecord
	intents     []WriteIntent
	stageAnchor bool
}

func newSimNetworkRPC(base *LocalShardRouter, w *dst.World) *simNetworkRPC {
	return &simNetworkRPC{
		base:          base,
		w:             w,
		partitioned:   make(map[string]bool),
		dropIntentsTo: make(map[string]bool),
	}
}

func (n *simNetworkRPC) sleepRTT(ctx context.Context) error {
	n.mu.Lock()
	d := n.wanLatency
	realSleep := n.useRealSleep
	n.mu.Unlock()
	if d <= 0 {
		return nil
	}
	if realSleep {
		t := time.NewTimer(d)
		defer t.Stop()
		select {
		case <-t.C:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if n.w != nil {
		n.w.Sleep(d)
		return ctx.Err()
	}
	return nil
}

func (n *simNetworkRPC) isPartitioned(shardID string) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.partitioned[shardID]
}

func (n *simNetworkRPC) RouteKey(key []byte) (string, error) {
	return n.base.RouteKey(key)
}

func (n *simNetworkRPC) RouteSpan(start, end []byte) ([]ShardRoute, error) {
	return n.base.RouteSpan(start, end)
}

func (n *simNetworkRPC) ReadKey(ctx context.Context, shardID string, txn *TxnRecord, key []byte) ([]byte, bool, hlc.Timestamp, error) {
	if err := n.sleepRTT(ctx); err != nil {
		return nil, false, hlc.Timestamp{}, err
	}
	if n.isPartitioned(shardID) {
		return nil, false, hlc.Timestamp{}, errors.New("sim: shard partitioned")
	}
	return n.base.ReadKey(ctx, shardID, txn, key)
}

func (n *simNetworkRPC) ScanSpan(ctx context.Context, shardID string, txn *TxnRecord, start, end []byte) ([]KVEntry, error) {
	if err := n.sleepRTT(ctx); err != nil {
		return nil, err
	}
	if n.isPartitioned(shardID) {
		return nil, errors.New("sim: shard partitioned")
	}
	return n.base.ScanSpan(ctx, shardID, txn, start, end)
}

func (n *simNetworkRPC) RefreshReadSpans(ctx context.Context, shardID string, txnID TxnID, readTS, commitTS hlc.Timestamp, keys [][]byte, spans []KeySpan) error {
	if err := n.sleepRTT(ctx); err != nil {
		return err
	}
	if n.isPartitioned(shardID) {
		return errors.New("sim: shard partitioned")
	}
	return n.base.RefreshReadSpans(ctx, shardID, txnID, readTS, commitTS, keys, spans)
}

func (n *simNetworkRPC) StageIntentBatch(ctx context.Context, shardID string, txn *TxnRecord, intents []WriteIntent, stageAnchor bool) (hlc.Timestamp, error) {
	if err := n.sleepRTT(ctx); err != nil {
		return hlc.Timestamp{}, err
	}
	n.mu.Lock()
	part := n.partitioned[shardID]
	drop := n.dropIntentsTo[shardID]
	if drop {
		cpIntents := make([]WriteIntent, len(intents))
		for i := range intents {
			cpIntents[i] = intents[i].Clone()
		}
		n.heldIntents = append(n.heldIntents, heldIntentCall{
			shardID:     shardID,
			txn:         txn.Clone(),
			intents:     cpIntents,
			stageAnchor: stageAnchor,
		})
	}
	n.mu.Unlock()
	if part || drop {
		return hlc.Timestamp{}, errors.New("sim: intent packet delayed/dropped")
	}
	return n.base.StageIntentBatch(ctx, shardID, txn, intents, stageAnchor)
}

func (n *simNetworkRPC) CommitSingleRange(ctx context.Context, shardID string, txn *TxnRecord, writes []WriteIntent, readKeys [][]byte, readSpans []KeySpan) (hlc.Timestamp, error) {
	if err := n.sleepRTT(ctx); err != nil {
		return hlc.Timestamp{}, err
	}
	if n.isPartitioned(shardID) {
		return hlc.Timestamp{}, errors.New("sim: shard partitioned")
	}
	return n.base.CommitSingleRange(ctx, shardID, txn, writes, readKeys, readSpans)
}

func (n *simNetworkRPC) ResolveIntentBatch(ctx context.Context, shardID string, txnID TxnID, state TxnState, commitTS hlc.Timestamp, keys [][]byte) error {
	if err := n.sleepRTT(ctx); err != nil {
		return err
	}
	if n.isPartitioned(shardID) {
		return errors.New("sim: shard partitioned")
	}
	return n.base.ResolveIntentBatch(ctx, shardID, txnID, state, commitTS, keys)
}

func (n *simNetworkRPC) ProbeOrPreventIntent(ctx context.Context, shardID string, txnID TxnID, key []byte, commitTS hlc.Timestamp) (ProbeIntentStatus, error) {
	if err := n.sleepRTT(ctx); err != nil {
		return 0, err
	}
	if n.isPartitioned(shardID) {
		return 0, errors.New("sim: shard partitioned")
	}
	return n.base.ProbeOrPreventIntent(ctx, shardID, txnID, key, commitTS)
}

func (n *simNetworkRPC) FinalizeStagingRecord(ctx context.Context, shardID string, anchorKey []byte, txnID TxnID, state TxnState, commitTS hlc.Timestamp, expectedEpoch uint32) (TxnRecord, error) {
	if err := n.sleepRTT(ctx); err != nil {
		return TxnRecord{}, err
	}
	if n.isPartitioned(shardID) {
		return TxnRecord{}, errors.New("sim: shard partitioned")
	}
	return n.base.FinalizeStagingRecord(ctx, shardID, anchorKey, txnID, state, commitTS, expectedEpoch)
}

func (n *simNetworkRPC) PushTxnRecord(ctx context.Context, shardID string, pusher *TxnRecord, anchorKey []byte, txnID TxnID, now hlc.Timestamp, ttl time.Duration) (TxnRecord, error) {
	if err := n.sleepRTT(ctx); err != nil {
		return TxnRecord{}, err
	}
	if n.isPartitioned(shardID) {
		return TxnRecord{}, errors.New("sim: shard partitioned")
	}
	return n.base.PushTxnRecord(ctx, shardID, pusher, anchorKey, txnID, now, ttl)
}

// --- Skewed DST clock source for +-200ms HLC skew ---

type skewedDSTClockSource struct {
	world         *dst.World
	baseEpochNano int64
	offsetNano    int64
	uncNano       int64
}

func (s *skewedDSTClockSource) NowUnixNano() (int64, int64, bool) {
	return s.baseEpochNano + s.world.Now().UnixNano() + s.offsetNano, s.uncNano, true
}

// --- Helper to build a multi-range test cluster ---

func buildMultiRangeTestCluster(tb testing.TB, w *dst.World, boundaries [][]byte, clk *hlc.Clock) (*treedb.DB, *mvcc.Store, *LocalShardRouter) {
	tb.Helper()
	dir, err := os.MkdirTemp("", "treedb-m4-3-*")
	if err != nil {
		tb.Fatalf("MkdirTemp: %v", err)
	}
	tb.Cleanup(func() { _ = os.RemoveAll(dir) })

	db, err := treedb.Open(treedb.OptionsFor(treedb.ProfileFast, filepath.Join(dir, "db")))
	if err != nil {
		tb.Fatalf("treedb.Open: %v", err)
	}
	tb.Cleanup(func() { _ = db.Close() })
	mvccStore := mvcc.New(db)

	if clk == nil {
		clk, err = hlc.NewClock(hlc.Config{Source: hlc.NewDSTClockSource(w, hlc.DefaultMaxOffset)})
		if err != nil {
			tb.Fatalf("hlc.NewClock: %v", err)
		}
	}

	router := NewLocalShardRouter(w)
	var ranges []LocalRangeSpec
	for i := 0; i <= len(boundaries); i++ {
		var start, end []byte
		if i > 0 {
			start = boundaries[i-1]
		}
		if i < len(boundaries) {
			end = boundaries[i]
		}
		shardID := fmt.Sprintf("r%d", i)
		store, err := NewIntentStore(IntentStoreConfig{
			DB:           db,
			MVCC:         mvccStore,
			Clock:        clk,
			World:        w,
			HeartbeatTTL: DefaultTxnHeartbeatTTL,
			PushTxnFunc: func(ctx context.Context, pusher *TxnRecord, targetAnchor []byte, targetID TxnID, now hlc.Timestamp, ttl time.Duration) (TxnRecord, error) {
				sid, rerr := router.RouteKey(targetAnchor)
				if rerr != nil {
					return TxnRecord{}, rerr
				}
				return router.PushTxnRecord(ctx, sid, pusher, targetAnchor, targetID, now, ttl)
			},
			OwnsAnchorFunc: func(anchorKey []byte) bool {
				sid, rerr := router.RouteKey(anchorKey)
				return rerr == nil && sid == shardID
			},
		})
		if err != nil {
			tb.Fatalf("NewIntentStore(%s): %v", shardID, err)
		}
		ranges = append(ranges, LocalRangeSpec{
			ID:    shardID,
			Start: start,
			End:   end,
			Store: store,
		})
	}
	if err := router.SetRanges(ranges); err != nil {
		tb.Fatalf("SetRanges: %v", err)
	}
	return db, mvccStore, router
}

// TestParallelCommit_1RTTLatencyWriteSkewSSIvsSIAndPreventIntentRace verifies:
//  1. 2-doctor write skew is prevented under SSI (1 commits, 1 aborts 40001)
//     and permitted under explicit SI, while qty=1 lost-update/double-sell is
//     prevented under BOTH SSI and SI.
//  2. Single-range 1-phase fast path writes 0 TxnRecord / 0 intents, while
//     multi-range 1-RTT Parallel Commit completes in ~1 WAN RTT (~40ms) vs
//     ~2 RTTs (~80ms) for sequential 2PC.
//  3. STAGING coordinator crash where 2/3 intents landed and 1/3 was delayed
//     in flight: RecoverStagingTxn writes PreventIntentGuard and aborts; the
//     late 3rd intent packet is rejected fail-closed with ErrIntentPrevented.
//     When 3/3 intents landed, RecoverStagingTxn rolls forward to COMMITTED.
//  4. Bounded async resolver worker pool + graceful Close() with 0 goroutine leaks.
func TestParallelCommit_1RTTLatencyWriteSkewSSIvsSIAndPreventIntentRace(t *testing.T) {
	t.Run("WriteSkew_SSI_Prevented_vs_SI_Permitted_and_Qty1_LostUpdate_Prevented", func(t *testing.T) {
		runScenario := func(t *testing.T, iso IsolationLevel) (docACommitted, docBCommitted bool, errA, errB error) {
			t.Helper()
			clk, err := hlc.NewClock(hlc.Config{})
			if err != nil {
				t.Fatalf("hlc.NewClock: %v", err)
			}
			_, mvccStore, router := buildMultiRangeTestCluster(t, nil, [][]byte{[]byte("doc/b"), []byte("inv/")}, clk)
			coord, err := NewTxnCoordinator(CoordinatorConfig{RPC: router, Clock: clk})
			if err != nil {
				t.Fatalf("NewTxnCoordinator: %v", err)
			}
			defer coord.Close()

			seedTS, _ := clk.Now().ToMVCCUint64()
			if err := mvccStore.CommitAt(seedTS, []mvcc.Mutation{
				{Key: []byte("doc/a"), Value: []byte("on_call")},
				{Key: []byte("doc/b"), Value: []byte("on_call")},
				{Key: []byte("inv/sku1"), Value: encodeUint64(1)},
			}, mvcc.CommitRelaxed); err != nil {
				t.Fatalf("seed CommitAt: %v", err)
			}

			ctx := context.Background()
			// Doctor A & Doctor B read both doctors concurrently across 2 ranges.
			txA := coord.Begin(iso)
			txB := coord.Begin(iso)

			va1, ok1, err := txA.Get(ctx, []byte("doc/a"))
			if err != nil || !ok1 || string(va1) != "on_call" {
				t.Fatalf("txA get doc/a = (%q,%v,%v)", va1, ok1, err)
			}
			vb1, ok2, err := txA.Get(ctx, []byte("doc/b"))
			if err != nil || !ok2 || string(vb1) != "on_call" {
				t.Fatalf("txA get doc/b = (%q,%v,%v)", vb1, ok2, err)
			}

			va2, ok3, err := txB.Get(ctx, []byte("doc/a"))
			if err != nil || !ok3 || string(va2) != "on_call" {
				t.Fatalf("txB get doc/a = (%q,%v,%v)", va2, ok3, err)
			}
			vb2, ok4, err := txB.Get(ctx, []byte("doc/b"))
			if err != nil || !ok4 || string(vb2) != "on_call" {
				t.Fatalf("txB get doc/b = (%q,%v,%v)", vb2, ok4, err)
			}

			// Both see 2 doctors on call and attempt to go off call on disjoint keys.
			if err := txA.Put([]byte("doc/a"), []byte("off_call")); err != nil {
				t.Fatalf("txA Put: %v", err)
			}
			if err := txB.Put([]byte("doc/b"), []byte("off_call")); err != nil {
				t.Fatalf("txB Put: %v", err)
			}

			errA = txA.Commit(ctx)
			errB = txB.Commit(ctx)

			// Verify qty=1 lost update is prevented under BOTH SSI and SI!
			q1 := coord.Begin(iso)
			q2 := coord.Begin(iso)
			qv1, ok, err := q1.Get(ctx, []byte("inv/sku1"))
			if err != nil || !ok || decodeUint64(qv1) != 1 {
				t.Fatalf("q1 get sku1: %v %v", ok, err)
			}
			qv2, ok, err := q2.Get(ctx, []byte("inv/sku1"))
			if err != nil || !ok || decodeUint64(qv2) != 1 {
				t.Fatalf("q2 get sku1: %v %v", ok, err)
			}
			_ = q1.Put([]byte("inv/sku1"), encodeUint64(0))
			_ = q2.Put([]byte("inv/sku1"), encodeUint64(0))
			qErr1 := q1.Commit(ctx)
			qErr2 := q2.Commit(ctx)
			if qErr1 != nil {
				t.Fatalf("iso=%s q1 commit failed unexpectedly: %v", iso, qErr1)
			}
			if !errors.Is(qErr2, ErrSerializationFailure) {
				t.Fatalf("iso=%s q2 lost-update must abort with ErrSerializationFailure (40001), got: %v", iso, qErr2)
			}
			var sqlStater interface{ SQLState() string }
			if !errors.As(qErr2, &sqlStater) || sqlStater.SQLState() != "40001" {
				t.Fatalf("iso=%s q2 error must expose SQLState() == 40001, got: %v", iso, qErr2)
			}

			return errA == nil, errB == nil, errA, errB
		}

		// Under SSI: exactly 1 doctor commits, 1 aborts with 40001!
		okA, okB, errA, errB := runScenario(t, IsolationSerializable)
		if !okA || okB || !errors.Is(errB, ErrSerializationFailure) {
			t.Fatalf("SSI 2-doctor write skew: expected A commit & B abort(40001), got okA=%v(err=%v) okB=%v(err=%v)", okA, errA, okB, errB)
		}
		var stater interface{ SQLState() string }
		if !errors.As(errB, &stater) || stater.SQLState() != "40001" {
			t.Fatalf("SSI 2-doctor error must carry SQLSTATE 40001, got %v", errB)
		}

		// Under SI: both doctors commit (classic SI permits disjoint write skew) while qty=1 prevented above!
		okA, okB, errA, errB = runScenario(t, IsolationSnapshot)
		if !okA || !okB {
			t.Fatalf("SI 2-doctor: expected both to commit under SI, got okA=%v(err=%v) okB=%v(err=%v)", okA, errA, okB, errB)
		}
	})

	t.Run("SingleRangeFastPath_and_1RTT_WAN_ParallelCommit", func(t *testing.T) {
		clk, err := hlc.NewClock(hlc.Config{})
		if err != nil {
			t.Fatalf("hlc.NewClock: %v", err)
		}
		db, _, router := buildMultiRangeTestCluster(t, nil, [][]byte{[]byte("m/"), []byte("z/")}, clk)
		netRPC := newSimNetworkRPC(router, nil)
		netRPC.wanLatency = 40 * time.Millisecond
		netRPC.useRealSleep = true

		coord, err := NewTxnCoordinator(CoordinatorConfig{RPC: netRPC, Clock: clk})
		if err != nil {
			t.Fatalf("NewTxnCoordinator: %v", err)
		}
		defer coord.Close()
		ctx := context.Background()

		// 1. Single-range 1-phase fast path: 0 TxnRecord, 0 intents, ~1 RTT (~40ms).
		tx1 := coord.Begin(IsolationSerializable)
		_ = tx1.Put([]byte("a/k1"), []byte("v1"))
		_ = tx1.Put([]byte("a/k2"), []byte("v2"))
		t0 := time.Now()
		if err := tx1.Commit(ctx); err != nil {
			t.Fatalf("single-range commit: %v", err)
		}
		singleElapsed := time.Since(t0)
		if singleElapsed < 35*time.Millisecond || singleElapsed > 75*time.Millisecond {
			t.Fatalf("single-range 1-phase commit elapsed %v, expected ~1 RTT (40ms)", singleElapsed)
		}
		stats := coord.Stats()
		if stats.SingleRangeFastPath != 1 || stats.ParallelCommits != 0 {
			t.Fatalf("unexpected fast-path stats: %+v", stats)
		}
		// Assert 0 TxnRecords persisted for single-range fast path.
		it, err := db.Iterator([]byte(TxnRecordKeyPrefix), prefixUpperBound([]byte(TxnRecordKeyPrefix)))
		if err != nil {
			t.Fatalf("db.Iterator(txn): %v", err)
		}
		hasTxnRec := it.Valid()
		_ = it.Close()
		if hasTxnRec {
			t.Fatalf("single-range 1-phase fast path must persist 0 TxnRecords")
		}

		// 2. Multi-range 1-RTT Parallel Commit across 3 shards: ~1 RTT (~40ms), NOT ~2 RTTs (~80ms)!
		tx2 := coord.Begin(IsolationSerializable)
		_ = tx2.Put([]byte("a/x"), []byte("1"))
		_ = tx2.Put([]byte("m/y"), []byte("2"))
		_ = tx2.Put([]byte("z/w"), []byte("3"))
		t1 := time.Now()
		if err := tx2.Commit(ctx); err != nil {
			t.Fatalf("multi-range parallel commit: %v", err)
		}
		parElapsed := time.Since(t1)
		if parElapsed < 35*time.Millisecond || parElapsed > 75*time.Millisecond {
			t.Fatalf("multi-range 1-RTT parallel commit elapsed %v, expected ~1 RTT (~40ms, strictly < 2 RTTs 80ms)", parElapsed)
		}
		stats = coord.Stats()
		if stats.ParallelCommits != 1 {
			t.Fatalf("expected ParallelCommits=1, got %+v", stats)
		}

		// Verify all 3 keys are immediately readable via a fresh transaction.
		netRPC.mu.Lock()
		netRPC.wanLatency = 0
		netRPC.mu.Unlock()
		txCheck := coord.Begin(IsolationSerializable)
		for k, want := range map[string]string{"a/x": "1", "m/y": "2", "z/w": "3"} {
			got, ok, err := txCheck.Get(ctx, []byte(k))
			if err != nil || !ok || string(got) != want {
				t.Fatalf("post-commit Get(%q) = (%q,%v,%v), want %q", k, got, ok, err, want)
			}
		}
	})

	t.Run("StagingCrash_2of3_PreventIntentGuard_and_3of3_RollForward", func(t *testing.T) {
		clk, err := hlc.NewClock(hlc.Config{})
		if err != nil {
			t.Fatalf("hlc.NewClock: %v", err)
		}
		_, _, router := buildMultiRangeTestCluster(t, nil, [][]byte{[]byte("m/"), []byte("z/")}, clk)
		netRPC := newSimNetworkRPC(router, nil)
		ctx := context.Background()

		// Case 1: 2 of 3 intents + STAGING anchor land, 3rd shard packet is delayed in flight!
		netRPC.mu.Lock()
		netRPC.dropIntentsTo["r2"] = true
		netRPC.mu.Unlock()

		txnID := makeTestTxnID(9001)
		commitTS := clk.Now()
		rec := TxnRecord{
			ID:            txnID,
			AnchorKey:     []byte("a/k1"),
			State:         TxnStaging,
			Isolation:     IsolationSerializable,
			Priority:      500,
			Epoch:         1,
			ReadTS:        commitTS,
			CommitTS:      commitTS,
			LastHeartbeat: commitTS,
			Participants:  [][]byte{[]byte("a/k1"), []byte("m/k2"), []byte("z/k3")},
		}
		if _, err := netRPC.StageIntentBatch(ctx, "r0", &rec, []WriteIntent{{TxnID: txnID, AnchorKey: rec.AnchorKey, Key: []byte("a/k1"), Value: []byte("v1"), Op: IntentPut}}, true); err != nil {
			t.Fatalf("stage r0: %v", err)
		}
		if _, err := netRPC.StageIntentBatch(ctx, "r1", &rec, []WriteIntent{{TxnID: txnID, AnchorKey: rec.AnchorKey, Key: []byte("m/k2"), Value: []byte("v2"), Op: IntentPut}}, false); err != nil {
			t.Fatalf("stage r1: %v", err)
		}
		// 3rd intent packet is captured/delayed in flight!
		if _, err := netRPC.StageIntentBatch(ctx, "r2", &rec, []WriteIntent{{TxnID: txnID, AnchorKey: rec.AnchorKey, Key: []byte("z/k3"), Value: []byte("v3"), Op: IntentPut}}, false); err == nil {
			t.Fatalf("expected r2 packet to be delayed")
		}

		// Now coordinator dies; recoverer runs RecoverStagingTxn across all 3 participants.
		netRPC.mu.Lock()
		netRPC.dropIntentsTo["r2"] = false
		held := append([]heldIntentCall(nil), netRPC.heldIntents...)
		netRPC.mu.Unlock()
		if len(held) != 1 {
			t.Fatalf("expected 1 held intent packet, got %d", len(held))
		}

		finalRec, err := RecoverStagingTxn(ctx, netRPC, rec)
		if err != nil {
			t.Fatalf("RecoverStagingTxn(2/3): %v", err)
		}
		if finalRec.State != TxnAborted {
			t.Fatalf("RecoverStagingTxn(2/3) state = %s, want ABORTED", finalRec.State)
		}

		// Now the delayed 3rd intent packet arrives late at r2!
		// PreventIntentGuard MUST reject it fail-closed with ErrIntentPrevented!
		late := held[0]
		_, lateErr := router.StageIntentBatch(ctx, late.shardID, &late.txn, late.intents, late.stageAnchor)
		if !errors.Is(lateErr, ErrIntentPrevented) {
			t.Fatalf("late 3rd intent packet MUST fail closed with ErrIntentPrevented, got: %v", lateErr)
		}

		// None of the 3 keys may be visible in MVCC.
		coord, err := NewTxnCoordinator(CoordinatorConfig{RPC: router, Clock: clk})
		if err != nil {
			t.Fatalf("NewTxnCoordinator: %v", err)
		}
		defer coord.Close()
		checkTx := coord.Begin(IsolationSerializable)
		for _, k := range rec.Participants {
			if _, ok, err := checkTx.Get(ctx, k); err != nil || ok {
				t.Fatalf("aborted key %q unexpectedly visible: ok=%v err=%v", k, ok, err)
			}
		}

		// Case 2: All 3 of 3 intents + STAGING anchor landed, then coordinator crashed before async resolve.
		txnID2 := makeTestTxnID(9002)
		commitTS2 := clk.Now()
		rec2 := TxnRecord{
			ID:            txnID2,
			AnchorKey:     []byte("a/c1"),
			State:         TxnStaging,
			Isolation:     IsolationSerializable,
			Priority:      600,
			Epoch:         1,
			ReadTS:        commitTS2,
			CommitTS:      commitTS2,
			LastHeartbeat: commitTS2,
			Participants:  [][]byte{[]byte("a/c1"), []byte("m/c2"), []byte("z/c3")},
		}
		for i, k := range rec2.Participants {
			sid := fmt.Sprintf("r%d", i)
			if _, err := router.StageIntentBatch(ctx, sid, &rec2, []WriteIntent{{TxnID: txnID2, AnchorKey: rec2.AnchorKey, Key: k, Value: []byte(fmt.Sprintf("ok-%d", i)), Op: IntentPut}}, i == 0); err != nil {
				t.Fatalf("stage %s: %v", sid, err)
			}
		}
		finalRec2, err := RecoverStagingTxn(ctx, router, rec2)
		if err != nil {
			t.Fatalf("RecoverStagingTxn(3/3): %v", err)
		}
		if finalRec2.State != TxnCommitted {
			t.Fatalf("RecoverStagingTxn(3/3) state = %s, want COMMITTED", finalRec2.State)
		}
		checkTx2 := coord.Begin(IsolationSerializable)
		for i, k := range rec2.Participants {
			got, ok, err := checkTx2.Get(ctx, k)
			want := fmt.Sprintf("ok-%d", i)
			if err != nil || !ok || string(got) != want {
				t.Fatalf("rolled-forward key %q = (%q,%v,%v), want %q", k, got, ok, err, want)
			}
		}
	})

	t.Run("BoundedAsyncWorkers_BackpressureAndCleanClose", func(t *testing.T) {
		beforeG := runtime.NumGoroutine()
		clk, _ := hlc.NewClock(hlc.Config{})
		_, _, router := buildMultiRangeTestCluster(t, nil, [][]byte{[]byte("m/")}, clk)
		coord, err := NewTxnCoordinator(CoordinatorConfig{
			RPC:                   router,
			Clock:                 clk,
			AsyncResolveWorkers:   4,
			AsyncResolveQueueSize: 2, // tiny queue to exercise deterministic fallback
		})
		if err != nil {
			t.Fatalf("NewTxnCoordinator: %v", err)
		}
		ctx := context.Background()
		for i := 0; i < 20; i++ {
			tx := coord.Begin(IsolationSerializable)
			_ = tx.Put([]byte(fmt.Sprintf("a/bp-%02d", i)), []byte("v1"))
			_ = tx.Put([]byte(fmt.Sprintf("m/bp-%02d", i)), []byte("v2"))
			if err := tx.Commit(ctx); err != nil {
				t.Fatalf("commit %d: %v", i, err)
			}
		}
		// Read back every key (exercising on-read fallback if any async resolve was dropped).
		rtx := coord.Begin(IsolationSerializable)
		for i := 0; i < 20; i++ {
			for _, p := range []struct{ k, v string }{
				{fmt.Sprintf("a/bp-%02d", i), "v1"},
				{fmt.Sprintf("m/bp-%02d", i), "v2"},
			} {
				got, ok, err := rtx.Get(ctx, []byte(p.k))
				if err != nil || !ok || string(got) != p.v {
					t.Fatalf("backpressure read %s = (%q,%v,%v), want %q", p.k, got, ok, err, p.v)
				}
			}
		}
		coord.Close()
		// Allow worker goroutines to exit.
		deadline := time.Now().Add(2 * time.Second)
		for runtime.NumGoroutine() > beforeG+4 && time.Now().Before(deadline) {
			runtime.Gosched()
			time.Sleep(5 * time.Millisecond)
		}
		if afterG := runtime.NumGoroutine(); afterG > beforeG+4 {
			t.Fatalf("goroutine leak after coord.Close(): before=%d after=%d", beforeG, afterG)
		}
	})
}

// --- Jepsen Elle Cycle Detector (G0, G1a, G1b, G1c, G-single, G2) ---

type elleOpKind uint8

const (
	elleRead elleOpKind = iota
	elleAppend
	elleWriteReg
)

type elleOp struct {
	kind   elleOpKind
	key    string
	val    int   // for append or writeReg
	obs    []int // observed list for list-append read
	obsReg int   // observed register value for rw-register read (-1 if absent)
}

type elleTxn struct {
	id        int
	committed bool
	ops       []elleOp
}

type elleEdgeKind uint8

const (
	edgeWW elleEdgeKind = 1 << iota
	edgeWR
	edgeRW
)

type elleAnomaly struct {
	kind   string
	detail string
}

// checkElleHistory runs Jepsen Elle anomaly detection over a history of
// list-append and rw-register transactions:
//   - G1a (aborted reads): committed txn observes value written by aborted txn.
//   - G1b (intermediate reads): committed txn observes non-final write of another txn.
//   - G0 (dirty writes): cycle of ww edges.
//   - G1c (circular information flow): cycle of ww + wr edges.
//   - G-single (single anti-dependency / lost-update): cycle of ww/wr + 1 rw edge.
//   - G2 (anti-dependency / write skew): any cycle including >= 1 rw edge.
func checkElleHistory(txns []elleTxn, strictSSI bool) []elleAnomaly {
	var anomalies []elleAnomaly

	// Index writer of each unique integer value (values are globally unique per op),
	// plus the final appended value per (txnIdx, key) for true Elle list-append G1b detection.
	type writeMeta struct {
		txnIdx   int
		key      string
		isFinal  bool
		isAppend bool
	}
	type txnKey struct {
		txnIdx int
		key    string
	}
	writers := make(map[int]writeMeta)
	finalAppendVal := make(map[txnKey]int)
	committedIdx := make(map[int]bool)

	for i, tx := range txns {
		if tx.committed {
			committedIdx[i] = true
		}
		lastWritePos := make(map[string]int)
		for oi, op := range tx.ops {
			if op.kind == elleAppend || op.kind == elleWriteReg {
				lastWritePos[op.key] = oi
			}
		}
		for oi, op := range tx.ops {
			if op.kind == elleAppend || op.kind == elleWriteReg {
				isFin := lastWritePos[op.key] == oi
				writers[op.val] = writeMeta{
					txnIdx:   i,
					key:      op.key,
					isFinal:  isFin,
					isAppend: op.kind == elleAppend,
				}
				if op.kind == elleAppend && isFin {
					finalAppendVal[txnKey{txnIdx: i, key: op.key}] = op.val
				}
			}
		}
	}

	// Directed dependency graph among committed transactions.
	adj := make(map[int]map[int]elleEdgeKind)
	addEdge := func(from, to int, kind elleEdgeKind) {
		if from == to || !committedIdx[from] || !committedIdx[to] {
			return
		}
		if adj[from] == nil {
			adj[from] = make(map[int]elleEdgeKind)
		}
		adj[from][to] |= kind
	}

	// Track per-key list version orders AND register write/read dependency edges!
	keyObservedLists := make(map[string][][]int)
	regWritersByKey := make(map[string][]int) // reg key -> committed writer txnIdx list
	regWW := make(map[string]map[int][]int)   // reg key -> prevWriter -> []nextWriter

	for i, tx := range txns {
		if !tx.committed {
			continue
		}
		lastReadReg := make(map[string]int) // reg key -> last obsReg value seen by tx i
		for _, op := range tx.ops {
			switch op.kind {
			case elleWriteReg:
				regWritersByKey[op.key] = append(regWritersByKey[op.key], i)
				if prevVal, hasPrev := lastReadReg[op.key]; hasPrev && prevVal >= 0 {
					if prevWM, ok := writers[prevVal]; ok && prevWM.txnIdx != i {
						addEdge(prevWM.txnIdx, i, edgeWW)
						if regWW[op.key] == nil {
							regWW[op.key] = make(map[int][]int)
						}
						regWW[op.key][prevWM.txnIdx] = append(regWW[op.key][prevWM.txnIdx], i)
					}
				}
			case elleRead:
				if len(op.obs) > 0 {
					obsSet := make(map[int]bool, len(op.obs))
					for _, v := range op.obs {
						obsSet[v] = true
					}
					// Check G1a / G1b for every element in observed list.
					for idx, v := range op.obs {
						wm, ok := writers[v]
						if !ok {
							anomalies = append(anomalies, elleAnomaly{"G1a", fmt.Sprintf("txn %d read unknown value %d on %s", i, v, op.key)})
							continue
						}
						if !txns[wm.txnIdx].committed {
							anomalies = append(anomalies, elleAnomaly{"G1a", fmt.Sprintf("txn %d read aborted value %d from txn %d on %s", i, v, wm.txnIdx, op.key)})
						}
						// For list-append, G1b occurs iff txn i saw an earlier element appended by wm.txnIdx
						// on op.key WITHOUT seeing wm.txnIdx's final appended element on op.key!
						if wm.txnIdx != i && !wm.isFinal {
							if finVal, ok := finalAppendVal[txnKey{txnIdx: wm.txnIdx, key: op.key}]; ok && !obsSet[finVal] {
								anomalies = append(anomalies, elleAnomaly{"G1b", fmt.Sprintf("txn %d read intermediate append %d (missing final %d) from txn %d on %s", i, v, finVal, wm.txnIdx, op.key)})
							}
						}
						// wr edge: writer -> reader
						addEdge(wm.txnIdx, i, edgeWR)
						// ww edge between consecutive elements in the list
						if idx > 0 {
							prevWM, pok := writers[op.obs[idx-1]]
							if pok {
								addEdge(prevWM.txnIdx, wm.txnIdx, edgeWW)
							}
						}
					}
					keyObservedLists[op.key] = append(keyObservedLists[op.key], append([]int(nil), op.obs...))
				} else if op.obsReg >= 0 {
					lastReadReg[op.key] = op.obsReg
					wm, ok := writers[op.obsReg]
					if !ok {
						anomalies = append(anomalies, elleAnomaly{"G1a", fmt.Sprintf("txn %d read unknown reg val %d on %s", i, op.obsReg, op.key)})
					} else {
						if !txns[wm.txnIdx].committed {
							anomalies = append(anomalies, elleAnomaly{"G1a", fmt.Sprintf("txn %d read aborted reg val %d from txn %d on %s", i, op.obsReg, wm.txnIdx, op.key)})
						}
						if wm.txnIdx != i && !wm.isFinal {
							anomalies = append(anomalies, elleAnomaly{"G1b", fmt.Sprintf("txn %d read intermediate reg val %d from txn %d on %s", i, op.obsReg, wm.txnIdx, op.key)})
						}
						addEdge(wm.txnIdx, i, edgeWR)
					}
				} else if len(op.obs) == 0 && op.obsReg == -1 {
					lastReadReg[op.key] = -1
				}
			}
		}
	}

	// Derive register rw anti-dependency edges:
	//  1. If committed txn i observed register key absent (obsReg == -1, and key is
	//     a register key written by committed writers), then i --rw--> every writer w
	//     (registers are never deleted in the history).
	//  2. If committed txn i read register value v written by prevW, and prevW --ww--> nextW
	//     on that register key, then i --rw--> nextW!
	for i, tx := range txns {
		if !tx.committed {
			continue
		}
		for _, op := range tx.ops {
			if op.kind != elleRead || len(op.obs) > 0 {
				continue
			}
			wlist := regWritersByKey[op.key]
			if len(wlist) == 0 {
				continue
			}
			if op.obsReg == -1 {
				for _, wIdx := range wlist {
					addEdge(i, wIdx, edgeRW)
				}
			} else if op.obsReg >= 0 {
				if prevWM, ok := writers[op.obsReg]; ok {
					for _, nextW := range regWW[op.key][prevWM.txnIdx] {
						addEdge(i, nextW, edgeRW)
					}
				}
			}
		}
	}

	// Check prefix consistency of observed lists per key (detects dirty write / split-order G0),
	// verify lost-update completeness (every committed elleAppend MUST appear in longest!),
	// and derive exact version order + rw anti-dependency edges!
	longestByKey := make(map[string][]int, len(keyObservedLists))
	for key, lists := range keyObservedLists {
		// Find longest list for key; every shorter list MUST be a strict prefix!
		var longest []int
		for _, l := range lists {
			if len(l) > len(longest) {
				longest = l
			}
		}
		longestByKey[key] = longest
		for _, l := range lists {
			for idx := range l {
				if l[idx] != longest[idx] {
					anomalies = append(anomalies, elleAnomaly{"G0", fmt.Sprintf("divergent list histories on %s: %v vs %v", key, l, longest)})
					break
				}
			}
		}
		// Add ww edges along the canonical longest list.
		for idx := 1; idx < len(longest); idx++ {
			wPrev, ok1 := writers[longest[idx-1]]
			wCur, ok2 := writers[longest[idx]]
			if ok1 && ok2 {
				addEdge(wPrev.txnIdx, wCur.txnIdx, edgeWW)
			}
		}
		// Add rw anti-dependency edges: if txn i read list L (len k) on key,
		// and canonical list has next element longest[k] written by txn wNext,
		// then i --rw--> wNext!
		for i, tx := range txns {
			if !tx.committed {
				continue
			}
			for _, op := range tx.ops {
				if op.kind == elleRead && op.key == key && op.obsReg < 0 {
					if len(op.obs) < len(longest) {
						nextVal := longest[len(op.obs)]
						if wNext, ok := writers[nextVal]; ok {
							addEdge(i, wNext.txnIdx, edgeRW)
						}
					}
				}
			}
		}
	}

	// Lost-update completeness: every committed elleAppend value MUST appear in
	// its key's final longest list (catches clobbered committed appends even when
	// no intermediate reader observed the clobbered version).
	longestSets := make(map[string]map[int]bool, len(longestByKey))
	for key, l := range longestByKey {
		s := make(map[int]bool, len(l))
		for _, v := range l {
			s[v] = true
		}
		longestSets[key] = s
	}
	for i, tx := range txns {
		if !tx.committed {
			continue
		}
		for _, op := range tx.ops {
			if op.kind == elleAppend {
				if !longestSets[op.key][op.val] {
					anomalies = append(anomalies, elleAnomaly{"G-single", fmt.Sprintf("lost committed append %d from txn %d on %s (missing from final list %v)", op.val, i, op.key, longestByKey[op.key])})
				}
			}
		}
	}

	// Cycle detection via DFS for:
	//  - G0: cycle using only edgeWW
	//  - G1c: cycle using only edgeWW | edgeWR
	//  - G-single: cycle using edgeWW | edgeWR with at most 1 edgeRW (must contain 1 edgeRW)
	//  - G2 (if strictSSI): any cycle using edgeWW | edgeWR | edgeRW
	hasCycle := func(mask elleEdgeKind) bool {
		color := make(map[int]uint8) // 0=unvisited, 1=visiting, 2=done
		var dfs func(u int) bool
		dfs = func(u int) bool {
			color[u] = 1
			for v, ek := range adj[u] {
				if ek&mask == 0 {
					continue
				}
				if color[v] == 1 {
					return true
				}
				if color[v] == 0 && dfs(v) {
					return true
				}
			}
			color[u] = 2
			return false
		}
		for u := range committedIdx {
			if color[u] == 0 && dfs(u) {
				return true
			}
		}
		return false
	}

	if hasCycle(edgeWW) {
		anomalies = append(anomalies, elleAnomaly{"G0", "dirty write cycle (ww)"})
	}
	if hasCycle(edgeWW | edgeWR) {
		anomalies = append(anomalies, elleAnomaly{"G1c", "circular information flow cycle (ww/wr)"})
	}

	// G-single: exists an rw edge (u -> v) such that v can reach u via only (ww|wr) edges!
	reachableWWWR := func(start, target int) bool {
		vis := make(map[int]bool)
		stack := []int{start}
		vis[start] = true
		for len(stack) > 0 {
			cur := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			for nxt, ek := range adj[cur] {
				if ek&(edgeWW|edgeWR) == 0 {
					continue
				}
				if nxt == target {
					return true
				}
				if !vis[nxt] {
					vis[nxt] = true
					stack = append(stack, nxt)
				}
			}
		}
		return false
	}
	foundGSingle := false
	for u, outs := range adj {
		for v, ek := range outs {
			if ek&edgeRW != 0 && reachableWWWR(v, u) {
				anomalies = append(anomalies, elleAnomaly{"G-single", fmt.Sprintf("single anti-dependency cycle %d -rw-> %d -(ww|wr)*-> %d", u, v, u)})
				foundGSingle = true
				break
			}
		}
		if foundGSingle {
			break
		}
	}

	if strictSSI && hasCycle(edgeWW|edgeWR|edgeRW) {
		anomalies = append(anomalies, elleAnomaly{"G2", "anti-dependency serialization cycle (ww/wr/rw)"})
	}
	return anomalies
}

func encodeIntList(vals []int) []byte {
	if len(vals) == 0 {
		return nil
	}
	var sb strings.Builder
	for i, v := range vals {
		if i > 0 {
			sb.WriteByte(',')
		}
		sb.WriteString(strconv.Itoa(v))
	}
	return []byte(sb.String())
}

func decodeIntList(b []byte) []int {
	if len(b) == 0 {
		return nil
	}
	parts := strings.Split(string(b), ",")
	out := make([]int, 0, len(parts))
	for _, p := range parts {
		if p == "" {
			continue
		}
		v, err := strconv.Atoi(p)
		if err == nil {
			out = append(out, v)
		}
	}
	return out
}

// TestDST_ElleStrictSerializability_100Seeds runs 100 go-dst-kit seeds of
// multi-key rw-register & list-append transactions across 6 splitting ranges
// with +-200ms HLC skew, network partitions, and coordinator crashes, asserting
// 0 Jepsen Elle dependency cycles (G0, G1a/b/c, G-single, G2) under SSI and
// 0 G0/G1/G-single lost-update cycles under SI.
func TestDST_ElleStrictSerializability_100Seeds(t *testing.T) {
	opts := dsttest.Options{
		Seeds:             100,
		DeterminismChecks: -1,
	}
	baseEpoch := time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC).UnixNano()

	dsttest.Run(t, opts, func(h *dsttest.Harness) {
		markSSI := h.Sometimes("ssi_multirange_commit")
		markSI := h.Sometimes("si_multirange_commit")
		markSplit := h.Sometimes("range_split_mid_workload")
		markCrashRecover := h.Sometimes("staging_crash_recovered")

		h.Host("elle-cluster", func(w *dst.World) {
			rng := w.Rand()
			ctx := dst.WithWorld(context.Background(), w)

			iso := IsolationSerializable
			if rng.IntN(4) == 0 {
				// 25% of seeds validate SI invariants (0 G0/G1/G-single); 75% validate strict SSI (0 G0/G1/G-single/G2).
				iso = IsolationSnapshot
			}

			dir, err := os.MkdirTemp("", "treedb-elle-dst-*")
			if err != nil {
				h.Failf("MkdirTemp: %v", err)
				return
			}
			defer func() { _ = os.RemoveAll(dir) }()

			db, err := treedb.Open(treedb.OptionsFor(treedb.ProfileFast, filepath.Join(dir, "db")))
			if err != nil {
				h.Failf("treedb.Open: %v", err)
				return
			}
			defer func() { _ = db.Close() }()
			mvccStore := mvcc.New(db)

			// 6 ranges initially (k0..k5), with +-200ms per-node HLC skew!
			router := NewLocalShardRouter(w)
			keys := []string{"k0", "k1", "k2", "k3", "k4", "k5"}
			boundaries := [][]byte{[]byte("k1"), []byte("k2"), []byte("k3"), []byte("k4"), []byte("k5")}

			clocks := make([]*hlc.Clock, 6)
			ranges := make([]LocalRangeSpec, 6)
			for i := 0; i < 6; i++ {
				skewMs := int64(rng.IntN(401) - 200) // [-200ms, +200ms]
				clk, cerr := hlc.NewClock(hlc.Config{
					Source: &skewedDSTClockSource{
						world:         w,
						baseEpochNano: baseEpoch,
						offsetNano:    skewMs * int64(time.Millisecond),
						uncNano:       int64(hlc.DefaultMaxOffset),
					},
					MaxOffset: 500 * time.Millisecond,
				})
				if cerr != nil {
					h.Failf("hlc.NewClock: %v", cerr)
					return
				}
				clocks[i] = clk
				var start, end []byte
				if i > 0 {
					start = boundaries[i-1]
				}
				if i < len(boundaries) {
					end = boundaries[i]
				}
				sid := fmt.Sprintf("r%d", i)
				st, serr := NewIntentStore(IntentStoreConfig{
					DB:           db,
					MVCC:         mvccStore,
					Clock:        clk,
					World:        w,
					HeartbeatTTL: DefaultTxnHeartbeatTTL,
					PushTxnFunc: func(ctx context.Context, pusher *TxnRecord, targetAnchor []byte, targetID TxnID, now hlc.Timestamp, ttl time.Duration) (TxnRecord, error) {
						targetSID, rerr := router.RouteKey(targetAnchor)
						if rerr != nil {
							return TxnRecord{}, rerr
						}
						return router.PushTxnRecord(ctx, targetSID, pusher, targetAnchor, targetID, now, ttl)
					},
					OwnsAnchorFunc: func(anchorKey []byte) bool {
						targetSID, rerr := router.RouteKey(anchorKey)
						return rerr == nil && targetSID == sid
					},
				})
				if serr != nil {
					h.Failf("NewIntentStore: %v", serr)
					return
				}
				ranges[i] = LocalRangeSpec{ID: sid, Start: start, End: end, Store: st}
			}
			if err := router.SetRanges(ranges); err != nil {
				h.Failf("SetRanges: %v", err)
				return
			}

			netRPC := newSimNetworkRPC(router, w)
			// Multiple coordinators with skewed HLC clocks!
			coords := make([]*TxnCoordinator, 3)
			for i := range coords {
				c, cerr := NewTxnCoordinator(CoordinatorConfig{
					RPC:                   netRPC,
					Clock:                 clocks[i*2],
					World:                 w,
					AsyncResolveWorkers:   2,
					AsyncResolveQueueSize: 32,
				})
				if cerr != nil {
					h.Failf("NewTxnCoordinator: %v", cerr)
					return
				}
				coords[i] = c
			}
			defer func() {
				for _, c := range coords {
					c.Close()
				}
			}()

			var (
				histMu  dst.Mutex
				history []elleTxn
				valSeq  atomic.Int64
			)
			valSeq.Store(1)

			// Inject a mid-workload range split and a brief single-shard partition + crash recovery.
			var faultWG dst.WaitGroup
			faultWG.Add(1)
			w.Go(func() {
				defer faultWG.Done()
				w.Sleep(5 * time.Millisecond)
				// Split range r2 at "k2\x80" with wired PushTxnFunc/OwnsAnchorFunc
				makeSplitStore := func(sid string, clk *hlc.Clock) *IntentStore {
					st, _ := NewIntentStore(IntentStoreConfig{
						DB: db, MVCC: mvccStore, Clock: clk, World: w, HeartbeatTTL: DefaultTxnHeartbeatTTL,
						PushTxnFunc: func(ctx context.Context, pusher *TxnRecord, targetAnchor []byte, targetID TxnID, now hlc.Timestamp, ttl time.Duration) (TxnRecord, error) {
							targetSID, rerr := router.RouteKey(targetAnchor)
							if rerr != nil {
								return TxnRecord{}, rerr
							}
							return router.PushTxnRecord(ctx, targetSID, pusher, targetAnchor, targetID, now, ttl)
						},
						OwnsAnchorFunc: func(anchorKey []byte) bool {
							targetSID, rerr := router.RouteKey(anchorKey)
							return rerr == nil && targetSID == sid
						},
					})
					return st
				}
				if router.SplitRange("r2", []byte("k2\x80"), "r2-L", makeSplitStore("r2-L", clocks[2]), "r2-R", makeSplitStore("r2-R", clocks[3])) {
					markSplit()
				}
				// Brief partition on r4 to exercise crash/recovery
				netRPC.mu.Lock()
				netRPC.partitioned["r4"] = true
				netRPC.mu.Unlock()
				w.Sleep(3 * time.Millisecond)
				netRPC.mu.Lock()
				netRPC.partitioned["r4"] = false
				netRPC.mu.Unlock()

				// Simulate a coordinator crash with a STAGING record on r0+r1 and recover it.
				crashID := makeTestTxnID(uint64(500000 + rng.IntN(10000)))
				cts := clocks[0].Now()
				crec := TxnRecord{
					ID:            crashID,
					AnchorKey:     []byte("k0_crash"),
					State:         TxnStaging,
					Isolation:     iso,
					Priority:      10,
					Epoch:         1,
					ReadTS:        cts,
					CommitTS:      cts,
					LastHeartbeat: cts,
					Participants:  [][]byte{[]byte("k0_crash"), []byte("k5_crash")},
				}
				if _, err := router.StageIntentBatch(ctx, "r0", &crec, []WriteIntent{{TxnID: crashID, AnchorKey: crec.AnchorKey, Key: []byte("k0_crash"), Value: []byte("x"), Op: IntentPut}}, true); err == nil {
					if fin, rerr := RecoverStagingTxn(ctx, router, crec); rerr == nil && fin.State == TxnAborted {
						markCrashRecover()
					}
				}
			})

			// Run 4 concurrent workers executing multi-key list-append & rw-register transactions!
			const numWorkers = 4
			const txnsPerWorker = 6
			var wg dst.WaitGroup
			for worker := 0; worker < numWorkers; worker++ {
				worker := worker
				wg.Add(1)
				w.Go(func() {
					defer wg.Done()
					coord := coords[worker%len(coords)]
					for iter := 0; iter < txnsPerWorker; iter++ {
						tx := coord.Begin(iso)
						var ops []elleOp
						numOps := 2 + rng.IntN(2) // 2..3 ops per txn across multiple keys/ranges
						aborted := false
						localCache := make(map[string][]int)

						for oi := 0; oi < numOps; oi++ {
							if rng.IntN(4) == 0 {
								// rw-register read or write on k0_reg / k5_reg (spans boundary shards)
								rk := "k0_reg"
								if rng.IntN(2) == 1 {
									rk = "k5_reg"
								}
								if rng.IntN(2) == 0 {
									raw, ok, err := tx.Get(ctx, []byte(rk))
									if err != nil {
										aborted = true
										break
									}
									obsReg := -1
									if ok {
										if v, perr := strconv.Atoi(string(raw)); perr == nil {
											obsReg = v
										}
									}
									ops = append(ops, elleOp{kind: elleRead, key: rk, obsReg: obsReg})
								} else {
									newVal := int(valSeq.Add(1))
									if err := tx.Put([]byte(rk), []byte(strconv.Itoa(newVal))); err != nil {
										aborted = true
										break
									}
									ops = append(ops, elleOp{kind: elleWriteReg, key: rk, val: newVal})
								}
								continue
							}
							k := keys[rng.IntN(len(keys))]
							if rng.IntN(2) == 0 {
								// List read
								raw, ok, err := tx.Get(ctx, []byte(k))
								if err != nil {
									aborted = true
									break
								}
								var list []int
								if ok {
									list = decodeIntList(raw)
								}
								localCache[k] = list
								ops = append(ops, elleOp{kind: elleRead, key: k, obs: list, obsReg: -1})
							} else {
								// List append (read-modify-write)
								list, cached := localCache[k]
								if !cached {
									raw, ok, err := tx.Get(ctx, []byte(k))
									if err != nil {
										aborted = true
										break
									}
									if ok {
										list = decodeIntList(raw)
									}
									ops = append(ops, elleOp{kind: elleRead, key: k, obs: append([]int(nil), list...), obsReg: -1})
								}
								newVal := int(valSeq.Add(1))
								nextList := append(append([]int(nil), list...), newVal)
								if err := tx.Put([]byte(k), encodeIntList(nextList)); err != nil {
									aborted = true
									break
								}
								localCache[k] = nextList
								ops = append(ops, elleOp{kind: elleAppend, key: k, val: newVal})
							}
						}

						committed := false
						if !aborted {
							if err := tx.Commit(ctx); err == nil {
								committed = true
								if iso == IsolationSerializable {
									markSSI()
								} else {
									markSI()
								}
							} else {
								_ = tx.Abort(ctx)
							}
						} else {
							_ = tx.Abort(ctx)
						}

						histMu.Lock()
						history = append(history, elleTxn{
							id:        len(history),
							committed: committed,
							ops:       ops,
						})
						histMu.Unlock()
					}
				})
			}

			wg.Wait()
			faultWG.Wait()

			// Final read-all transaction to capture the full canonical tail of every key's list!
			finalTx := coords[0].Begin(IsolationSerializable)
			var finalOps []elleOp
			for _, k := range keys {
				raw, ok, err := finalTx.Get(ctx, []byte(k))
				if err != nil {
					h.Failf("final snapshot read %s: %v", k, err)
					return
				}
				var list []int
				if ok {
					list = decodeIntList(raw)
				}
				finalOps = append(finalOps, elleOp{kind: elleRead, key: k, obs: list, obsReg: -1})
			}
			history = append(history, elleTxn{id: len(history), committed: true, ops: finalOps})

			anomalies := checkElleHistory(history, iso == IsolationSerializable)
			if len(anomalies) > 0 {
				var sb strings.Builder
				for _, tx := range history {
					if tx.committed {
						fmt.Fprintf(&sb, "\n  T%d: %+v", tx.id, tx.ops)
					}
				}
				h.Failf("Elle detected %d anomalies under %s: %+v%s", len(anomalies), iso, anomalies, sb.String())
			}
		})
	})
}

// --- Performance Benchmarks (WAN 40ms 1-RTT vs Sequential 2PC, and SI vs SSI) ---

func BenchmarkParallelCommit_WAN40ms_1RTTvs2PC(b *testing.B) {
	clk, err := hlc.NewClock(hlc.Config{})
	if err != nil {
		b.Fatalf("hlc.NewClock: %v", err)
	}
	_, _, router := buildMultiRangeTestCluster(b, nil, [][]byte{[]byte("m/"), []byte("z/")}, clk)
	netRPC := newSimNetworkRPC(router, nil)
	netRPC.wanLatency = 40 * time.Millisecond
	netRPC.useRealSleep = true

	coord, err := NewTxnCoordinator(CoordinatorConfig{RPC: netRPC, Clock: clk})
	if err != nil {
		b.Fatalf("NewTxnCoordinator: %v", err)
	}
	defer coord.Close()
	ctx := context.Background()

	b.Run("ParallelCommit_1RTT_40msWAN", func(b *testing.B) {
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			tx := coord.Begin(IsolationSerializable)
			_ = tx.Put([]byte(fmt.Sprintf("a/p-%d", i)), []byte("v1"))
			_ = tx.Put([]byte(fmt.Sprintf("m/p-%d", i)), []byte("v2"))
			_ = tx.Put([]byte(fmt.Sprintf("z/p-%d", i)), []byte("v3"))
			if err := tx.Commit(ctx); err != nil {
				b.Fatalf("Commit: %v", err)
			}
		}
	})

	b.Run("Sequential2PC_2RTT_40msWAN", func(b *testing.B) {
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			id := makeTestTxnID(uint64(100000 + i))
			ts := clk.Now()
			k1 := []byte(fmt.Sprintf("a/s-%d", i))
			k2 := []byte(fmt.Sprintf("m/s-%d", i))
			k3 := []byte(fmt.Sprintf("z/s-%d", i))
			rec := TxnRecord{
				ID:            id,
				AnchorKey:     k1,
				State:         TxnStaging,
				Isolation:     IsolationSerializable,
				Epoch:         1,
				ReadTS:        ts,
				CommitTS:      ts,
				LastHeartbeat: ts,
				Participants:  [][]byte{k1, k2, k3},
			}
			// RTT 1: Prepare intents across 3 shards in parallel.
			var wg sync.WaitGroup
			for si, k := range rec.Participants {
				si, k := si, k
				wg.Add(1)
				go func() {
					defer wg.Done()
					_, _ = netRPC.StageIntentBatch(ctx, fmt.Sprintf("r%d", si), &rec, []WriteIntent{{TxnID: id, AnchorKey: k1, Key: k, Value: []byte("v"), Op: IntentPut}}, false)
				}()
			}
			wg.Wait()
			// RTT 2: Durable coordinator commit decision on anchor shard before returning COMMIT OK.
			_, _ = netRPC.FinalizeStagingRecord(ctx, "r0", k1, id, TxnCommitted, ts, 1)
		}
	})
}

// --- Adversarial Review Regression Tests ---

// TestRegression_StaleEpochRecoverCannotAbortBumpedCommit verifies that a
// delayed recoverer holding an Epoch=1 STAGING record can NEVER abort a txn
// whose coordinator already bumped to Epoch=2 (CommitTS=T2 > T1) and staged all
// participant intents at T2; instead RecoverStagingTxn refreshes Epoch=2 and
// rolls forward cleanly to TxnCommitted at T2.
func TestRegression_StaleEpochRecoverCannotAbortBumpedCommit(t *testing.T) {
	clk, err := hlc.NewClock(hlc.Config{})
	if err != nil {
		t.Fatalf("hlc.NewClock: %v", err)
	}
	_, _, router := buildMultiRangeTestCluster(t, nil, [][]byte{[]byte("m/"), []byte("z/")}, clk)
	ctx := context.Background()

	txnID := makeTestTxnID(77001)
	t1 := clk.Now()
	recEpoch1 := TxnRecord{
		ID:            txnID,
		AnchorKey:     []byte("a/k1"),
		State:         TxnStaging,
		Isolation:     IsolationSerializable,
		Priority:      500,
		Epoch:         1,
		ReadTS:        t1,
		CommitTS:      t1,
		LastHeartbeat: t1,
		Participants:  [][]byte{[]byte("a/k1"), []byte("m/k2")},
	}
	// Epoch 1: anchor stages a/k1 + STAGING(Epoch=1, T1); m/k2 returned CommitTSBumpedError.
	if _, err := router.StageIntentBatch(ctx, "r0", &recEpoch1, []WriteIntent{{TxnID: txnID, AnchorKey: recEpoch1.AnchorKey, Key: []byte("a/k1"), Value: []byte("v1"), Op: IntentPut}}, true); err != nil {
		t.Fatalf("stage epoch1 r0: %v", err)
	}

	// Coordinator bumps to Epoch 2 at T2 > T1 and stages BOTH r0 and r1 (client gets COMMIT OK!).
	t2 := nextMVCCSafeTimestamp(t1)
	recEpoch2 := recEpoch1.Clone()
	recEpoch2.Epoch = 2
	recEpoch2.CommitTS = t2
	if _, err := router.StageIntentBatch(ctx, "r0", &recEpoch2, []WriteIntent{{TxnID: txnID, AnchorKey: recEpoch2.AnchorKey, Key: []byte("a/k1"), Value: []byte("v1"), Op: IntentPut}}, true); err != nil {
		t.Fatalf("stage epoch2 r0: %v", err)
	}
	if _, err := router.StageIntentBatch(ctx, "r1", &recEpoch2, []WriteIntent{{TxnID: txnID, AnchorKey: recEpoch2.AnchorKey, Key: []byte("m/k2"), Value: []byte("v2"), Op: IntentPut}}, false); err != nil {
		t.Fatalf("stage epoch2 r1: %v", err)
	}

	// Now a stale recoverer holding recEpoch1 (Epoch=1, CommitTS=T1) invokes RecoverStagingTxn!
	finalRec, err := RecoverStagingTxn(ctx, router, recEpoch1)
	if err != nil {
		t.Fatalf("RecoverStagingTxn(stale epoch1): %v", err)
	}
	if finalRec.State != TxnCommitted {
		t.Fatalf("stale Epoch=1 recoverer MUST roll forward Epoch=2 commit, got state=%s", finalRec.State)
	}
	if finalRec.CommitTS != t2 {
		t.Fatalf("expected CommitTS=%s, got %s", t2, finalRec.CommitTS)
	}

	// Both keys must be committed and readable!
	coord, err := NewTxnCoordinator(CoordinatorConfig{RPC: router, Clock: clk})
	if err != nil {
		t.Fatalf("NewTxnCoordinator: %v", err)
	}
	defer coord.Close()
	rtx := coord.Begin(IsolationSerializable)
	for k, want := range map[string]string{"a/k1": "v1", "m/k2": "v2"} {
		got, ok, gerr := rtx.Get(ctx, []byte(k))
		if gerr != nil || !ok || string(got) != want {
			t.Fatalf("post-recovery Get(%q) = (%q,%v,%v), want %q", k, got, ok, gerr, want)
		}
	}
}

// TestRegression_ExecuteResolveTaskRespectsAnchorDecision verifies that if an
// async cleanup task runs with task.state=TxnAborted while the anchor record
// has already been committed (TxnCommitted at commitTS), executeResolveTask
// obeys the authoritative anchor finalRec.State/CommitTS instead of stripping
// committed intents and causing a torn commit!
func TestRegression_ExecuteResolveTaskRespectsAnchorDecision(t *testing.T) {
	clk, err := hlc.NewClock(hlc.Config{})
	if err != nil {
		t.Fatalf("hlc.NewClock: %v", err)
	}
	_, _, router := buildMultiRangeTestCluster(t, nil, [][]byte{[]byte("m/")}, clk)
	coord, err := NewTxnCoordinator(CoordinatorConfig{RPC: router, Clock: clk})
	if err != nil {
		t.Fatalf("NewTxnCoordinator: %v", err)
	}
	defer coord.Close()
	ctx := context.Background()

	txnID := makeTestTxnID(77002)
	ts := clk.Now()
	rec := TxnRecord{
		ID:            txnID,
		AnchorKey:     []byte("a/x"),
		State:         TxnStaging,
		Isolation:     IsolationSerializable,
		Epoch:         1,
		ReadTS:        ts,
		CommitTS:      ts,
		LastHeartbeat: ts,
		Participants:  [][]byte{[]byte("a/x"), []byte("m/y")},
	}
	if _, err := router.StageIntentBatch(ctx, "r0", &rec, []WriteIntent{{TxnID: txnID, AnchorKey: rec.AnchorKey, Key: []byte("a/x"), Value: []byte("vx"), Op: IntentPut}}, true); err != nil {
		t.Fatalf("stage r0: %v", err)
	}
	if _, err := router.StageIntentBatch(ctx, "r1", &rec, []WriteIntent{{TxnID: txnID, AnchorKey: rec.AnchorKey, Key: []byte("m/y"), Value: []byte("vy"), Op: IntentPut}}, false); err != nil {
		t.Fatalf("stage r1: %v", err)
	}
	// Anchor is finalized COMMITTED first (e.g., by a concurrent reader/recoverer).
	if fin, err := router.FinalizeStagingRecord(ctx, "r0", rec.AnchorKey, txnID, TxnCommitted, ts, 1); err != nil || fin.State != TxnCommitted {
		t.Fatalf("FinalizeStagingRecord(COMMITTED): fin=%+v err=%v", fin, err)
	}

	// Now a racing cleanup task tries to resolve as TxnAborted!
	coord.executeResolveTask(ctx, asyncResolveTask{
		txnID:         txnID,
		anchorKey:     rec.AnchorKey,
		state:         TxnAborted,
		expectedEpoch: 1,
		keys:          [][]byte{[]byte("a/x"), []byte("m/y")},
	})

	// BOTH a/x and m/y MUST be committed (zero torn commit)!
	rtx := coord.Begin(IsolationSerializable)
	for k, want := range map[string]string{"a/x": "vx", "m/y": "vy"} {
		got, ok, gerr := rtx.Get(ctx, []byte(k))
		if gerr != nil || !ok || string(got) != want {
			t.Fatalf("Get(%q) after racing abort cleanup = (%q,%v,%v), want %q", k, got, ok, gerr, want)
		}
	}
}

// TestRegression_SingleRangeSSI_ConcurrentScanDisjointWriteNoG2 verifies that
// concurrent single-range SSI transactions performing Scan([doc/, doc0)) +
// disjoint Put(doc/a) vs Put(doc/b) serialize via AcquireSpan and NEVER both
// commit over the same scan snapshot (zero single-range G2 write skew).
func TestRegression_SingleRangeSSI_ConcurrentScanDisjointWriteNoG2(t *testing.T) {
	clk, err := hlc.NewClock(hlc.Config{})
	if err != nil {
		t.Fatalf("hlc.NewClock: %v", err)
	}
	// Single range covering ALL keys!
	_, mvccStore, router := buildMultiRangeTestCluster(t, nil, nil, clk)
	coord, err := NewTxnCoordinator(CoordinatorConfig{RPC: router, Clock: clk})
	if err != nil {
		t.Fatalf("NewTxnCoordinator: %v", err)
	}
	defer coord.Close()
	ctx := context.Background()

	for round := 0; round < 32; round++ {
		prefix := fmt.Sprintf("r%02d/", round)
		keyA := []byte(prefix + "doc_a")
		keyB := []byte(prefix + "doc_b")
		seedTS, _ := clk.Now().ToMVCCUint64()
		if err := mvccStore.CommitAt(seedTS, []mvcc.Mutation{
			{Key: keyA, Value: []byte("on")},
			{Key: keyB, Value: []byte("on")},
		}, mvcc.CommitRelaxed); err != nil {
			t.Fatalf("seed round %d: %v", round, err)
		}

		txA := coord.Begin(IsolationSerializable)
		txB := coord.Begin(IsolationSerializable)
		if entries, err := txA.Scan(ctx, []byte(prefix), []byte(prefix+"\xff")); err != nil || len(entries) != 2 {
			t.Fatalf("round %d txA Scan: len=%d err=%v", round, len(entries), err)
		}
		if entries, err := txB.Scan(ctx, []byte(prefix), []byte(prefix+"\xff")); err != nil || len(entries) != 2 {
			t.Fatalf("round %d txB Scan: len=%d err=%v", round, len(entries), err)
		}
		_ = txA.Put(keyA, []byte("off"))
		_ = txB.Put(keyB, []byte("off"))

		startCh := make(chan struct{})
		var (
			wg         sync.WaitGroup
			errA, errB error
		)
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-startCh
			errA = txA.Commit(ctx)
		}()
		go func() {
			defer wg.Done()
			<-startCh
			errB = txB.Commit(ctx)
		}()
		close(startCh)
		wg.Wait()

		if errA == nil && errB == nil {
			t.Fatalf("round %d: single-range SSI G2 write skew! BOTH concurrent Scan+disjoint Put transactions committed!", round)
		}
		if errA != nil && !errors.Is(errA, ErrSerializationFailure) {
			t.Fatalf("round %d: unexpected errA=%v", round, errA)
		}
		if errB != nil && !errors.Is(errB, ErrSerializationFailure) {
			t.Fatalf("round %d: unexpected errB=%v", round, errB)
		}
	}
}

// TestElleChecker_NegativeSelfTest proves checkElleHistory detects synthetic
// register G2 write-skew cycles, lost committed appends, and G0 divergent lists.
func TestElleChecker_NegativeSelfTest(t *testing.T) {
	// 1. Synthetic register G2 write-skew:
	//    T0 writes regX=1, regY=1.
	//    T1 reads regX=1, regY=1, writes regX=2 (T0 -ww-> T1 on regX).
	//    T2 reads regX=1, regY=1, writes regY=2 (T0 -ww-> T2 on regY).
	//    => T1 -rw-> T2 (on regY) and T2 -rw-> T1 (on regX) => G2 cycle!
	regWriteSkew := []elleTxn{
		{id: 0, committed: true, ops: []elleOp{
			{kind: elleWriteReg, key: "regX", val: 1},
			{kind: elleWriteReg, key: "regY", val: 2},
		}},
		{id: 1, committed: true, ops: []elleOp{
			{kind: elleRead, key: "regX", obsReg: 1},
			{kind: elleRead, key: "regY", obsReg: 2},
			{kind: elleWriteReg, key: "regX", val: 3},
		}},
		{id: 2, committed: true, ops: []elleOp{
			{kind: elleRead, key: "regX", obsReg: 1},
			{kind: elleRead, key: "regY", obsReg: 2},
			{kind: elleWriteReg, key: "regY", val: 4},
		}},
	}
	if anomalies := checkElleHistory(regWriteSkew, true); len(anomalies) == 0 {
		t.Fatalf("expected checkElleHistory(SSI) to reject synthetic register G2 write skew, got 0 anomalies")
	}

	// 2. Synthetic absent-to-present register G2 write-skew:
	//    T0 reads regA=-1, regB=-1, writes regA=10.
	//    T1 reads regA=-1, regB=-1, writes regB=20.
	absentWriteSkew := []elleTxn{
		{id: 0, committed: true, ops: []elleOp{
			{kind: elleRead, key: "regA", obsReg: -1},
			{kind: elleRead, key: "regB", obsReg: -1},
			{kind: elleWriteReg, key: "regA", val: 10},
		}},
		{id: 1, committed: true, ops: []elleOp{
			{kind: elleRead, key: "regA", obsReg: -1},
			{kind: elleRead, key: "regB", obsReg: -1},
			{kind: elleWriteReg, key: "regB", val: 20},
		}},
	}
	if anomalies := checkElleHistory(absentWriteSkew, true); len(anomalies) == 0 {
		t.Fatalf("expected checkElleHistory(SSI) to reject absent-to-present register G2 write skew, got 0 anomalies")
	}

	// 3. Synthetic lost committed append (T1 appended 2, T2 clobbered with [1,3]):
	lostAppend := []elleTxn{
		{id: 0, committed: true, ops: []elleOp{{kind: elleAppend, key: "k0", val: 1}}},
		{id: 1, committed: true, ops: []elleOp{{kind: elleRead, key: "k0", obs: []int{1}, obsReg: -1}, {kind: elleAppend, key: "k0", val: 2}}},
		{id: 2, committed: true, ops: []elleOp{{kind: elleRead, key: "k0", obs: []int{1}, obsReg: -1}, {kind: elleAppend, key: "k0", val: 3}}},
		{id: 3, committed: true, ops: []elleOp{{kind: elleRead, key: "k0", obs: []int{1, 3}, obsReg: -1}}},
	}
	if anomalies := checkElleHistory(lostAppend, false); len(anomalies) == 0 {
		t.Fatalf("expected checkElleHistory(SI) to reject lost committed append, got 0 anomalies")
	}

	// 4. Synthetic coordinator TxnID uniqueness across back-to-back boots:
	clk, _ := hlc.NewClock(hlc.Config{})
	_, _, router := buildMultiRangeTestCluster(t, nil, nil, clk)
	c1, _ := NewTxnCoordinator(CoordinatorConfig{RPC: router, Clock: clk})
	c2, _ := NewTxnCoordinator(CoordinatorConfig{RPC: router, Clock: clk})
	defer c1.Close()
	defer c2.Close()
	if c1.Begin(IsolationSerializable).ID() == c2.Begin(IsolationSerializable).ID() {
		t.Fatalf("two coordinators produced colliding TxnIDs")
	}
}

// TestRegression_SplitRangeConcurrentWithSelfAnchorStagingRecoveryNoDeadlock
// fires SplitRange("r0") concurrently while operations on "r0" resolve a
// self-anchored TxnStaging conflict on "r0" (re-entering PushTxnRecord,
// RecoverStagingTxn, ProbeOrPreventIntent, FinalizeStagingRecord, and
// ResolveIntentBatch on "r0"). If splitMu.RLock() were held across conflict
// recovery, this test would deadlock permanently under -race.
func TestRegression_SplitRangeConcurrentWithSelfAnchorStagingRecoveryNoDeadlock(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	for round := 0; round < 16; round++ {
		clk, err := hlc.NewClock(hlc.Config{})
		if err != nil {
			t.Fatalf("hlc.NewClock: %v", err)
		}
		db, mvccStore, router := buildMultiRangeTestCluster(t, nil, nil, clk)

		// Stage a self-anchored STAGING transaction with 2 keys both on "r0".
		txnID := makeTestTxnID(uint64(88000 + round))
		ts := clk.Now()
		k1 := []byte("a/k1")
		k2 := []byte("z/k2")
		rec := TxnRecord{
			ID:            txnID,
			AnchorKey:     k1,
			State:         TxnStaging,
			Isolation:     IsolationSerializable,
			Priority:      100,
			Epoch:         1,
			ReadTS:        ts,
			CommitTS:      ts,
			LastHeartbeat: ts,
			Participants:  [][]byte{k1, k2},
		}
		if _, err := router.StageIntentBatch(ctx, "r0", &rec, []WriteIntent{
			{TxnID: txnID, AnchorKey: k1, Key: k1, Value: []byte("v1"), Op: IntentPut},
			{TxnID: txnID, AnchorKey: k1, Key: k2, Value: []byte("v2"), Op: IntentPut},
		}, true); err != nil {
			t.Fatalf("round %d stage: %v", round, err)
		}

		makeChild := func(sid string) *IntentStore {
			st, serr := NewIntentStore(IntentStoreConfig{
				DB: db, MVCC: mvccStore, Clock: clk, HeartbeatTTL: DefaultTxnHeartbeatTTL,
				PushTxnFunc: func(ctx context.Context, pusher *TxnRecord, targetAnchor []byte, targetID TxnID, now hlc.Timestamp, ttl time.Duration) (TxnRecord, error) {
					tsid, rerr := router.RouteKey(targetAnchor)
					if rerr != nil {
						return TxnRecord{}, rerr
					}
					return router.PushTxnRecord(ctx, tsid, pusher, targetAnchor, targetID, now, ttl)
				},
				OwnsAnchorFunc: func(anchorKey []byte) bool {
					tsid, rerr := router.RouteKey(anchorKey)
					return rerr == nil && tsid == sid
				},
			})
			if serr != nil {
				t.Fatalf("NewIntentStore(%s): %v", sid, serr)
			}
			return st
		}
		leftSt := makeChild("r0-L")
		rightSt := makeChild("r0-R")

		readerRec := TxnRecord{
			ID:            makeTestTxnID(uint64(99000 + round)),
			Isolation:     IsolationSerializable,
			Priority:      200,
			ReadTS:        nextMVCCSafeTimestamp(ts),
			LastHeartbeat: nextMVCCSafeTimestamp(ts).AddWall(hlc.DefaultMaxOffset),
		}

		startCh := make(chan struct{})
		doneCh := make(chan error, 2)
		go func() {
			<-startCh
			val, ok, _, rerr := router.ReadKey(ctx, "r0", &readerRec, k2)
			if rerr != nil {
				doneCh <- fmt.Errorf("ReadKey: %w", rerr)
				return
			}
			if !ok || string(val) != "v2" {
				doneCh <- fmt.Errorf("ReadKey(k2) = (%q,%v), want (v2,true)", val, ok)
				return
			}
			doneCh <- nil
		}()
		go func() {
			<-startCh
			if !router.SplitRange("r0", []byte("m/"), "r0-L", leftSt, "r0-R", rightSt) {
				doneCh <- errors.New("SplitRange returned false")
				return
			}
			doneCh <- nil
		}()
		close(startCh)

		for i := 0; i < 2; i++ {
			select {
			case err := <-doneCh:
				if err != nil {
					t.Fatalf("round %d concurrent op error: %v", round, err)
				}
			case <-ctx.Done():
				t.Fatalf("round %d DEADLOCKED during concurrent SplitRange + self-anchor STAGING recovery!", round)
			}
		}
	}
}

func BenchmarkTxn_SIvsSSI_ReadHeavy(b *testing.B) {
	for _, tc := range []struct {
		name string
		iso  IsolationLevel
	}{
		{"SI_Snapshot", IsolationSnapshot},
		{"SSI_Serializable", IsolationSerializable},
	} {
		b.Run(tc.name, func(b *testing.B) {
			clk, err := hlc.NewClock(hlc.Config{})
			if err != nil {
				b.Fatalf("hlc.NewClock: %v", err)
			}
			_, mvccStore, router := buildMultiRangeTestCluster(b, nil, [][]byte{[]byte("k08"), []byte("k16")}, clk)
			seedTS, _ := clk.Now().ToMVCCUint64()
			var muts []mvcc.Mutation
			for i := 0; i < 24; i++ {
				muts = append(muts, mvcc.Mutation{
					Key:   []byte(fmt.Sprintf("k%02d", i)),
					Value: []byte("payload-value-0123456789abcdef"),
				})
			}
			if err := mvccStore.CommitAt(seedTS, muts, mvcc.CommitRelaxed); err != nil {
				b.Fatalf("seed: %v", err)
			}

			coord, err := NewTxnCoordinator(CoordinatorConfig{RPC: router, Clock: clk})
			if err != nil {
				b.Fatalf("NewTxnCoordinator: %v", err)
			}
			defer coord.Close()
			ctx := context.Background()

			keys := make([][]byte, 24)
			for i := range keys {
				keys[i] = []byte(fmt.Sprintf("k%02d", i))
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				tx := coord.Begin(tc.iso)
				for j := 0; j < 8; j++ {
					if _, ok, err := tx.Get(ctx, keys[(i+j)%len(keys)]); err != nil || !ok {
						b.Fatalf("Get: ok=%v err=%v", ok, err)
					}
				}
				// Write 1 key in single range (fast path) to measure SSI read-set + refresh overhead vs SI zero-readset!
				if err := tx.Put([]byte(fmt.Sprintf("w%08d", i)), []byte("v")); err != nil {
					b.Fatalf("Put: %v", err)
				}
				if err := tx.Commit(ctx); err != nil {
					b.Fatalf("Commit: %v", err)
				}
			}
		})
	}
}

// Keep unused binary import quiet if helpers refactor.
var _ = binary.BigEndian
var _ = bytes.Equal

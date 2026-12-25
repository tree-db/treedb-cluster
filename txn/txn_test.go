package txn

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/engine/mvcc"

	"github.com/tree-db/treedb-distributed/hlc"
)

func openTestDB(tb testing.TB) (*treedb.DB, *mvcc.Store) {
	tb.Helper()
	dir := filepath.Join(tb.TempDir(), "shared-db")
	db, err := treedb.Open(treedb.OptionsFor(treedb.ProfileFast, dir))
	if err != nil {
		tb.Fatalf("treedb.Open: %v", err)
	}
	tb.Cleanup(func() {
		if err := db.Close(); err != nil {
			tb.Errorf("db.Close: %v", err)
		}
	})
	return db, mvcc.New(db)
}

func makeTestTxnID(n uint64) TxnID {
	var id TxnID
	binary.BigEndian.PutUint64(id[8:], n)
	return id
}

func encodeUint64(v uint64) []byte {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], v)
	return buf[:]
}

func decodeUint64(b []byte) uint64 {
	return binary.BigEndian.Uint64(b)
}

func TestTxnTypes_CodecRoundTrip(t *testing.T) {
	idA := makeTestTxnID(0x0102030405060708)
	idB := makeTestTxnID(0x0102030405060709)
	if idA.IsZero() {
		t.Fatalf("expected non-zero TxnID")
	}
	if !(TxnID{}).IsZero() {
		t.Fatalf("expected zero TxnID")
	}
	if idA.Compare(idB) >= 0 || idB.Compare(idA) <= 0 || idA.Compare(idA) != 0 {
		t.Fatalf("unexpected TxnID.Compare ordering")
	}

	parsedID, err := ParseTxnID(idA.String())
	if err != nil || parsedID != idA {
		t.Fatalf("ParseTxnID(%q) = (%v, %v), want %v", idA.String(), parsedID, err, idA)
	}

	// Namespace key codec round-trip and disjointness from \x00TDBMVCC\x01.
	userKey := []byte("inv/sku\x00gpu_01")
	encIntentKey := EncodeIntentKey(userKey)
	if bytes.HasPrefix(encIntentKey, []byte("\x00TDBMVCC\x01")) {
		t.Fatalf("intent key overlaps MVCC namespace: %q", encIntentKey)
	}
	decUserKey, ok := DecodeIntentKey(encIntentKey)
	if !ok || !bytes.Equal(decUserKey, userKey) {
		t.Fatalf("DecodeIntentKey = (%q, %v), want (%q, true)", decUserKey, ok, userKey)
	}

	encTxnKey := EncodeTxnRecordKey(userKey, idA)
	if bytes.HasPrefix(encTxnKey, []byte("\x00TDBMVCC\x01")) {
		t.Fatalf("txn record key overlaps MVCC namespace: %q", encTxnKey)
	}
	decAnchor, decID, ok := DecodeTxnRecordKey(encTxnKey)
	if !ok || !bytes.Equal(decAnchor, userKey) || decID != idA {
		t.Fatalf("DecodeTxnRecordKey = (%q, %v, %v), want (%q, %v, true)", decAnchor, decID, ok, userKey, idA)
	}

	// Verify strict order preservation of EncodeTxnRecordKey with embedded 0x00 bytes.
	orderedAnchors := [][]byte{
		[]byte(""),
		[]byte("\x00"),
		[]byte("\x00\x00"),
		[]byte("a"),
		[]byte("a\x00"),
		[]byte("a\x00\x00"),
		[]byte("a\x00b"),
		[]byte("a\x01"),
		[]byte("b"),
	}
	var prevEnc []byte
	for i, ak := range orderedAnchors {
		encA := EncodeTxnRecordKey(ak, idA)
		encB := EncodeTxnRecordKey(ak, idB)
		gotA, gotID, ok := DecodeTxnRecordKey(encA)
		if !ok || !bytes.Equal(gotA, ak) || gotID != idA {
			t.Fatalf("anchor[%d] %q decode = (%q, %v, %v)", i, ak, gotA, gotID, ok)
		}
		if bytes.Compare(encA, encB) >= 0 {
			t.Fatalf("same-anchor TxnID ordering violated for %q", ak)
		}
		if prevEnc != nil && bytes.Compare(prevEnc, encA) >= 0 {
			t.Fatalf("EncodeTxnRecordKey ordering violated between %q and %q: %x >= %x", orderedAnchors[i-1], ak, prevEnc, encA)
		}
		prevEnc = encB
	}

	rec := TxnRecord{
		ID:            idA,
		AnchorKey:     []byte("wallet/buyer-01"),
		State:         TxnStaging,
		Isolation:     IsolationSerializable,
		Priority:      4242,
		Epoch:         3,
		ReadTS:        hlc.Timestamp{WallTime: 1700000000000000000, Logical: 7},
		CommitTS:      hlc.Timestamp{WallTime: 1700000000000001000, Logical: 2},
		LastHeartbeat: hlc.Timestamp{WallTime: 1700000000000000500, Logical: 1},
		Participants:  [][]byte{[]byte("inv/sku_gpu_01"), []byte("wallet/buyer-01")},
	}
	rawRec, err := rec.MarshalBinary()
	if err != nil {
		t.Fatalf("TxnRecord.MarshalBinary: %v", err)
	}
	gotRec, err := DecodeTxnRecord(rawRec)
	if err != nil {
		t.Fatalf("DecodeTxnRecord: %v", err)
	}
	if gotRec.ID != rec.ID || !bytes.Equal(gotRec.AnchorKey, rec.AnchorKey) ||
		gotRec.State != rec.State || gotRec.Isolation != rec.Isolation ||
		gotRec.Priority != rec.Priority || gotRec.Epoch != rec.Epoch ||
		gotRec.ReadTS != rec.ReadTS || gotRec.CommitTS != rec.CommitTS ||
		gotRec.LastHeartbeat != rec.LastHeartbeat || len(gotRec.Participants) != len(rec.Participants) {
		t.Fatalf("TxnRecord binary round-trip mismatch:\ngot:  %+v\nwant: %+v", gotRec, rec)
	}
	for i := range rec.Participants {
		if !bytes.Equal(gotRec.Participants[i], rec.Participants[i]) {
			t.Fatalf("participant[%d] mismatch: %q vs %q", i, gotRec.Participants[i], rec.Participants[i])
		}
	}

	jsonRecBytes, err := json.Marshal(rec)
	if err != nil {
		t.Fatalf("json.Marshal(TxnRecord): %v", err)
	}
	var jsonRec TxnRecord
	if err := json.Unmarshal(jsonRecBytes, &jsonRec); err != nil {
		t.Fatalf("json.Unmarshal(TxnRecord): %v", err)
	}
	if jsonRec.ID != rec.ID || jsonRec.State != rec.State || jsonRec.Isolation != rec.Isolation {
		t.Fatalf("TxnRecord JSON round-trip mismatch: %+v vs %+v", jsonRec, rec)
	}

	for _, op := range []IntentOp{IntentPut, IntentDelete} {
		var val []byte
		if op == IntentPut {
			val = []byte("payload-bytes")
		}
		intent := WriteIntent{
			TxnID:         idB,
			AnchorKey:     []byte("wallet/buyer-02"),
			Epoch:         5,
			Priority:      999,
			ProvisionalTS: hlc.Timestamp{WallTime: 1700000000000002000, Logical: 9},
			Op:            op,
			Key:           []byte("inv/sku_gpu_01"),
			Value:         val,
		}
		rawIntent, err := intent.MarshalBinary()
		if err != nil {
			t.Fatalf("WriteIntent.MarshalBinary(%v): %v", op, err)
		}
		gotIntent, err := DecodeWriteIntent(rawIntent)
		if err != nil {
			t.Fatalf("DecodeWriteIntent(%v): %v", op, err)
		}
		if gotIntent.TxnID != intent.TxnID || !bytes.Equal(gotIntent.AnchorKey, intent.AnchorKey) ||
			gotIntent.Epoch != intent.Epoch || gotIntent.Priority != intent.Priority ||
			gotIntent.ProvisionalTS != intent.ProvisionalTS || gotIntent.Op != intent.Op ||
			!bytes.Equal(gotIntent.Key, intent.Key) || !bytes.Equal(gotIntent.Value, intent.Value) {
			t.Fatalf("WriteIntent binary round-trip mismatch:\ngot:  %+v\nwant: %+v", gotIntent, intent)
		}
	}
}

func TestTxn_LastItemQtyOneCrossShardContention(t *testing.T) {
	db, mvccStore := openTestDB(t)
	clk, err := hlc.NewClock(hlc.Config{})
	if err != nil {
		t.Fatalf("hlc.NewClock: %v", err)
	}

	// Range 0: inventory ("inv/..."). Ranges 1..4: 4 wallet shards hosting 64 buyers.
	const (
		numWalletShards = 4
		numBuyers       = 64
		itemPrice       = uint64(50)
		initialBalance  = uint64(100)
	)
	skuKey := []byte("inv/sku_gpu_01")

	stores := make([]*IntentStore, 1+numWalletShards)
	routeAnchor := func(anchorKey []byte) *IntentStore {
		if bytes.HasPrefix(anchorKey, []byte("inv/")) {
			return stores[0]
		}
		var buyerIdx int
		_, _ = fmt.Sscanf(string(anchorKey), "wallet/buyer-%02d", &buyerIdx)
		return stores[1+(buyerIdx%numWalletShards)]
	}
	pushRouter := func(ctx context.Context, pusher *TxnRecord, targetAnchor []byte, targetID TxnID, now hlc.Timestamp, ttl time.Duration) (TxnRecord, error) {
		return routeAnchor(targetAnchor).PushTxnRecord(ctx, pusher, targetAnchor, targetID, now, ttl)
	}

	for i := range stores {
		s, err := NewIntentStore(IntentStoreConfig{
			DB:           db,
			MVCC:         mvccStore,
			Clock:        clk,
			HeartbeatTTL: DefaultTxnHeartbeatTTL,
			PushTxnFunc:  pushRouter,
		})
		if err != nil {
			t.Fatalf("NewIntentStore[%d]: %v", i, err)
		}
		stores[i] = s
	}

	// Seed committed MVCC inventory qty=1 and 64 distinct user wallets = 100.
	seedTS := clk.Now()
	seedMVCC, err := seedTS.ToMVCCUint64()
	if err != nil {
		t.Fatalf("seedTS.ToMVCCUint64: %v", err)
	}
	seedMuts := make([]mvcc.Mutation, 0, 1+numBuyers)
	seedMuts = append(seedMuts, mvcc.Mutation{Key: skuKey, Value: encodeUint64(1)})
	for i := 0; i < numBuyers; i++ {
		wKey := []byte(fmt.Sprintf("wallet/buyer-%02d", i))
		seedMuts = append(seedMuts, mvcc.Mutation{Key: wKey, Value: encodeUint64(initialBalance)})
	}
	if err := mvccStore.CommitAt(seedMVCC, seedMuts, mvcc.CommitRelaxed); err != nil {
		t.Fatalf("seed CommitAt: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	var (
		startCh   = make(chan struct{})
		wg        sync.WaitGroup
		winners   atomic.Int32
		winnerIdx atomic.Int32
		txnSeq    atomic.Uint64
	)
	winnerIdx.Store(-1)

	for buyer := 0; buyer < numBuyers; buyer++ {
		buyer := buyer
		walletKey := []byte(fmt.Sprintf("wallet/buyer-%02d", buyer))
		walletStore := stores[1+(buyer%numWalletShards)]
		invStore := stores[0]

		wg.Add(1)
		go func() {
			defer wg.Done()
			<-startCh

			for attempt := 0; attempt < 256; attempt++ {
				id := makeTestTxnID(txnSeq.Add(1))
				readTS := clk.Now()
				rec := &TxnRecord{
					ID:            id,
					AnchorKey:     walletKey,
					State:         TxnPending,
					Isolation:     IsolationSerializable,
					Priority:      uint64(1000 + buyer + attempt*100),
					Epoch:         uint32(attempt + 1),
					ReadTS:        readTS,
					LastHeartbeat: readTS,
					Participants:  [][]byte{walletKey, skuKey},
				}

				abortBoth := func() {
					_ = invStore.ResolveIntentBatch(ctx, id, TxnAborted, hlc.Timestamp{}, [][]byte{skuKey})
					_ = walletStore.ResolveIntentBatch(ctx, id, TxnAborted, hlc.Timestamp{}, [][]byte{walletKey})
				}

				qtyBytes, found, err := invStore.ReadKey(ctx, rec, skuKey)
				if errors.Is(err, ErrReadRestart) || errors.Is(err, ErrTxnWounded) || errors.Is(err, ErrTxnAborted) {
					abortBoth()
					continue
				}
				if err != nil {
					t.Errorf("buyer %d ReadKey(sku): %v", buyer, err)
					return
				}
				if !found || decodeUint64(qtyBytes) == 0 {
					return
				}

				balBytes, found, err := walletStore.ReadKey(ctx, rec, walletKey)
				if errors.Is(err, ErrReadRestart) || errors.Is(err, ErrTxnWounded) || errors.Is(err, ErrTxnAborted) {
					abortBoth()
					continue
				}
				if err != nil || !found {
					t.Errorf("buyer %d ReadKey(wallet): found=%v err=%v", buyer, found, err)
					return
				}
				bal := decodeUint64(balBytes)
				if bal < itemPrice {
					return
				}

				// Write wallet intent + anchor TxnRecord on buyer's wallet shard.
				err = walletStore.WriteIntentBatch(ctx, rec, []WriteIntent{{
					TxnID:         id,
					AnchorKey:     walletKey,
					Priority:      rec.Priority,
					ProvisionalTS: readTS,
					Op:            IntentPut,
					Key:           walletKey,
					Value:         encodeUint64(bal - itemPrice),
				}})
				if errors.Is(err, ErrWriteTooOld) || errors.Is(err, ErrTxnWounded) || errors.Is(err, ErrTxnAborted) {
					abortBoth()
					continue
				}
				if err != nil {
					t.Errorf("buyer %d WriteIntentBatch(wallet): %v", buyer, err)
					return
				}

				// Write inventory intent (qty=0) on Range 0.
				err = invStore.WriteIntentBatch(ctx, rec, []WriteIntent{{
					TxnID:         id,
					AnchorKey:     walletKey,
					Priority:      rec.Priority,
					ProvisionalTS: readTS,
					Op:            IntentPut,
					Key:           skuKey,
					Value:         encodeUint64(0),
				}})
				if errors.Is(err, ErrWriteTooOld) || errors.Is(err, ErrTxnWounded) || errors.Is(err, ErrTxnAborted) {
					abortBoth()
					continue
				}
				if err != nil {
					t.Errorf("buyer %d WriteIntentBatch(sku): %v", buyer, err)
					return
				}

				// Commit anchor TxnRecord + wallet intent first; if wounded in the meantime, abort inventory.
				commitTS := clk.Now()
				err = walletStore.ResolveIntentBatch(ctx, id, TxnCommitted, commitTS, [][]byte{walletKey})
				if errors.Is(err, ErrTxnWounded) || errors.Is(err, ErrTxnAborted) {
					_ = invStore.ResolveIntentBatch(ctx, id, TxnAborted, hlc.Timestamp{}, [][]byte{skuKey})
					continue
				}
				if err != nil {
					t.Errorf("buyer %d ResolveIntentBatch(wallet): %v", buyer, err)
					return
				}

				// Commit inventory participant intent.
				if err := invStore.ResolveIntentBatch(ctx, id, TxnCommitted, commitTS, [][]byte{skuKey}); err != nil {
					t.Errorf("buyer %d ResolveIntentBatch(sku): %v", buyer, err)
					return
				}

				winners.Add(1)
				winnerIdx.Store(int32(buyer))
				return
			}
			t.Errorf("buyer %d exhausted retry attempts without converging", buyer)
		}()
	}

	close(startCh)
	wg.Wait()

	if got := winners.Load(); got != 1 {
		t.Fatalf("expected exactly 1 winner, got %d", got)
	}
	win := int(winnerIdx.Load())

	finalTS := clk.Now()
	finalRead := &TxnRecord{ReadTS: finalTS, Isolation: IsolationSerializable}

	skuVal, found, err := stores[0].ReadKey(ctx, finalRead, skuKey)
	if err != nil || !found || decodeUint64(skuVal) != 0 {
		t.Fatalf("final sku_gpu_01 = (%v, found=%v, err=%v), want 0", skuVal, found, err)
	}

	debitedCount := 0
	for buyer := 0; buyer < numBuyers; buyer++ {
		wKey := []byte(fmt.Sprintf("wallet/buyer-%02d", buyer))
		balVal, found, err := stores[1+(buyer%numWalletShards)].ReadKey(ctx, finalRead, wKey)
		if err != nil || !found {
			t.Fatalf("final wallet buyer-%02d: found=%v err=%v", buyer, found, err)
		}
		bal := decodeUint64(balVal)
		if buyer == win {
			if bal != initialBalance-itemPrice {
				t.Fatalf("winner buyer-%02d balance = %d, want %d", buyer, bal, initialBalance-itemPrice)
			}
			debitedCount++
		} else if bal != initialBalance {
			t.Fatalf("loser buyer-%02d balance = %d, want %d (ghost debit!)", buyer, bal, initialBalance)
		}
	}
	if debitedCount != 1 {
		t.Fatalf("expected 1 debited wallet, got %d", debitedCount)
	}

	leftover, err := stores[0].ListIntentsInRange(nil, nil)
	if err != nil {
		t.Fatalf("ListIntentsInRange: %v", err)
	}
	if len(leftover) != 0 {
		t.Fatalf("expected 0 leftover intents, got %d: %+v", len(leftover), leftover)
	}
	for i, s := range stores {
		if wc := s.WaitQueue().WaiterCount(); wc != 0 {
			t.Fatalf("store[%d] leaked %d waiters", i, wc)
		}
	}
}

func TestTxn_OppositeOrderDeadlockFreeWoundWait(t *testing.T) {
	db, mvccStore := openTestDB(t)
	clk, err := hlc.NewClock(hlc.Config{})
	if err != nil {
		t.Fatalf("hlc.NewClock: %v", err)
	}
	store, err := NewIntentStore(IntentStoreConfig{
		DB:           db,
		MVCC:         mvccStore,
		Clock:        clk,
		HeartbeatTTL: DefaultTxnHeartbeatTTL,
	})
	if err != nil {
		t.Fatalf("NewIntentStore: %v", err)
	}

	k1 := []byte("acct/K1")
	k2 := []byte("acct/K2")
	const initialEach = uint64(100000)

	seedMVCC, err := clk.Now().ToMVCCUint64()
	if err != nil {
		t.Fatalf("ToMVCCUint64: %v", err)
	}
	if err := mvccStore.CommitAt(seedMVCC, []mvcc.Mutation{
		{Key: k1, Value: encodeUint64(initialEach)},
		{Key: k2, Value: encodeUint64(initialEach)},
	}, mvcc.CommitRelaxed); err != nil {
		t.Fatalf("seed CommitAt: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	// 32 goroutines doing K1->K2 and 32 doing K2->K1 transfers across 1,000 iterations.
	const (
		workersPerDir = 32
		totalTarget   = int64(1000)
	)
	var (
		wg            sync.WaitGroup
		startCh       = make(chan struct{})
		completed     atomic.Int64
		dir1Committed atomic.Int64
		dir2Committed atomic.Int64
		txnSeq        atomic.Uint64
	)

	runWorker := func(workerID int, forward bool) {
		defer wg.Done()
		<-startCh

		srcKey, dstKey := k1, k2
		if !forward {
			srcKey, dstKey = k2, k1
		}

		for completed.Load() < totalTarget {
			if ctx.Err() != nil {
				return
			}
			// Classic Wound-Wait priority: older transfer gets strictly higher priority
			// and preserves it across retries so younger transactions never livelock
			// or starve the oldest active transaction.
			transferPri := ^uint64(0) - txnSeq.Add(1)
			for retry := 0; retry < 512 && completed.Load() < totalTarget; retry++ {
				id := makeTestTxnID(txnSeq.Add(1))
				readTS := clk.Now()
				rec := &TxnRecord{
					ID:            id,
					AnchorKey:     srcKey,
					State:         TxnPending,
					Isolation:     IsolationSerializable,
					Priority:      transferPri,
					Epoch:         uint32(retry + 1),
					ReadTS:        readTS,
					LastHeartbeat: readTS,
					Participants:  [][]byte{srcKey, dstKey},
				}

				wroteSrc, wroteDst := false, false
				abort := func() {
					switch {
					case wroteSrc && wroteDst:
						_ = store.ResolveIntentBatch(ctx, id, TxnAborted, hlc.Timestamp{}, [][]byte{srcKey, dstKey})
					case wroteSrc:
						_ = store.ResolveIntentBatch(ctx, id, TxnAborted, hlc.Timestamp{}, [][]byte{srcKey})
					}
				}
				backoff := func() {
					abort()
					d := time.Duration(1<<min(retry, 5)) * 100 * time.Microsecond
					select {
					case <-time.After(d):
					case <-ctx.Done():
					}
				}

				srcBytes, ok, err := store.ReadKey(ctx, rec, srcKey)
				if errors.Is(err, ErrReadRestart) || errors.Is(err, ErrTxnWounded) || errors.Is(err, ErrTxnAborted) {
					backoff()
					continue
				}
				if err != nil || !ok {
					t.Errorf("worker %d ReadKey(src): ok=%v err=%v", workerID, ok, err)
					return
				}
				srcBal := decodeUint64(srcBytes)

				// Write first intent in opposite order per direction (K1 first vs K2 first!)
				// to intentionally exercise Wound-Wait against opposite-order deadlocks.
				err = store.WriteIntentBatch(ctx, rec, []WriteIntent{{
					TxnID:         id,
					AnchorKey:     srcKey,
					Priority:      rec.Priority,
					ProvisionalTS: readTS,
					Op:            IntentPut,
					Key:           srcKey,
					Value:         encodeUint64(srcBal - 1),
				}})
				if errors.Is(err, ErrWriteTooOld) || errors.Is(err, ErrTxnWounded) || errors.Is(err, ErrTxnAborted) {
					backoff()
					continue
				}
				if err != nil {
					t.Errorf("worker %d WriteIntentBatch(src): %v", workerID, err)
					return
				}
				wroteSrc = true

				dstBytes, ok, err := store.ReadKey(ctx, rec, dstKey)
				if errors.Is(err, ErrReadRestart) || errors.Is(err, ErrTxnWounded) || errors.Is(err, ErrTxnAborted) {
					backoff()
					continue
				}
				if err != nil || !ok {
					t.Errorf("worker %d ReadKey(dst): ok=%v err=%v", workerID, ok, err)
					return
				}
				dstBal := decodeUint64(dstBytes)

				err = store.WriteIntentBatch(ctx, rec, []WriteIntent{{
					TxnID:         id,
					AnchorKey:     srcKey,
					Priority:      rec.Priority,
					ProvisionalTS: readTS,
					Op:            IntentPut,
					Key:           dstKey,
					Value:         encodeUint64(dstBal + 1),
				}})
				if errors.Is(err, ErrWriteTooOld) || errors.Is(err, ErrTxnWounded) || errors.Is(err, ErrTxnAborted) {
					backoff()
					continue
				}
				if err != nil {
					t.Errorf("worker %d WriteIntentBatch(dst): %v", workerID, err)
					return
				}
				wroteDst = true

				commitTS := clk.Now()
				err = store.ResolveIntentBatch(ctx, id, TxnCommitted, commitTS, [][]byte{srcKey, dstKey})
				if errors.Is(err, ErrTxnWounded) || errors.Is(err, ErrTxnAborted) {
					backoff()
					continue
				}
				if err != nil {
					t.Errorf("worker %d ResolveIntentBatch: %v", workerID, err)
					return
				}

				completed.Add(1)
				if forward {
					dir1Committed.Add(1)
				} else {
					dir2Committed.Add(1)
				}
				break
			}
		}
	}

	for i := 0; i < workersPerDir; i++ {
		wg.Add(2)
		go runWorker(i, true)
		go runWorker(workersPerDir+i, false)
	}
	close(startCh)
	wg.Wait()

	if ctx.Err() != nil {
		t.Fatalf("deadlock or timeout before 1,000 transfers completed (completed=%d): %v", completed.Load(), ctx.Err())
	}
	if completed.Load() < totalTarget {
		t.Fatalf("completed %d < %d", completed.Load(), totalTarget)
	}
	if dir1Committed.Load() == 0 || dir2Committed.Load() == 0 {
		t.Fatalf("expected commits in both directions, got K1->K2=%d K2->K1=%d", dir1Committed.Load(), dir2Committed.Load())
	}

	finalRead := &TxnRecord{ReadTS: clk.Now(), Isolation: IsolationSerializable}
	b1, ok1, err1 := store.ReadKey(ctx, finalRead, k1)
	b2, ok2, err2 := store.ReadKey(ctx, finalRead, k2)
	if err1 != nil || err2 != nil || !ok1 || !ok2 {
		t.Fatalf("final read failed: (%v,%v) (%v,%v)", ok1, err1, ok2, err2)
	}
	sum := decodeUint64(b1) + decodeUint64(b2)
	if sum != 2*initialEach {
		t.Fatalf("balance conservation violated: K1=%d K2=%d sum=%d want=%d", decodeUint64(b1), decodeUint64(b2), sum, 2*initialEach)
	}

	leftover, err := store.ListIntentsInRange(nil, nil)
	if err != nil {
		t.Fatalf("ListIntentsInRange: %v", err)
	}
	if len(leftover) != 0 {
		t.Fatalf("expected 0 leftover intents, got %d", len(leftover))
	}
	if wc := store.WaitQueue().WaiterCount(); wc != 0 {
		t.Fatalf("leaked %d waiters", wc)
	}
}

func TestLatchManager_DisjointKeysAndSpanExclusion(t *testing.T) {
	lm := NewLatchManager(nil)
	ctx := context.Background()

	// Disjoint keys must acquire concurrently without blocking.
	g1, err := lm.AcquirePoint(ctx, []byte("key/alpha"), true)
	if err != nil {
		t.Fatalf("AcquirePoint alpha: %v", err)
	}
	g2, err := lm.AcquirePoint(ctx, []byte("key/beta"), true)
	if err != nil {
		t.Fatalf("AcquirePoint beta: %v", err)
	}
	g2.Release()
	g1.Release()

	// AcquirePoints with unsorted duplicate keys must be canonical & deadlock-free.
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			keys := [][]byte{[]byte("k/z"), []byte("k/a"), []byte("k/m"), []byte("k/a")}
			if i%2 == 1 {
				keys = [][]byte{[]byte("k/a"), []byte("k/m"), []byte("k/z")}
			}
			for j := 0; j < 200; j++ {
				g, err := lm.AcquirePoints(ctx, keys, true)
				if err != nil {
					t.Errorf("AcquirePoints: %v", err)
					return
				}
				g.Release()
			}
		}()
	}
	wg.Wait()

	// Span latch blocks overlapping point write until released, while allowing outside point write.
	sg, err := lm.AcquireSpan(ctx, []byte("range/a"), []byte("range/m"), true)
	if err != nil {
		t.Fatalf("AcquireSpan: %v", err)
	}
	outside, err := lm.AcquirePoint(ctx, []byte("range/z"), true)
	if err != nil {
		t.Fatalf("AcquirePoint outside span: %v", err)
	}
	outside.Release()

	acquired := make(chan struct{})
	go func() {
		pg, err := lm.AcquirePoint(ctx, []byte("range/f"), true)
		if err != nil {
			t.Errorf("AcquirePoint inside span: %v", err)
			return
		}
		close(acquired)
		pg.Release()
	}()

	select {
	case <-acquired:
		t.Fatalf("point latch inside active write span acquired prematurely")
	case <-time.After(15 * time.Millisecond):
	}
	sg.Release()

	select {
	case <-acquired:
	case <-time.After(2 * time.Second):
		t.Fatalf("point latch did not acquire after span release")
	}
}

func TestIntentWaitQueue_CancelCleanup(t *testing.T) {
	wq := NewIntentWaitQueue(nil)
	holder := makeTestTxnID(999)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := wq.WaitForTxn(ctx, holder)
		done <- err
	}()

	deadline := time.Now().Add(2 * time.Second)
	for wq.WaiterCount() == 0 && time.Now().Before(deadline) {
		runtime.Gosched()
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("WaitForTxn after cancel = %v, want context.Canceled", err)
	}
	if wc := wq.WaiterCount(); wc != 0 {
		t.Fatalf("WaiterCount after cancel = %d, want 0", wc)
	}
}

func TestIntentStore_SnapshotVsSerializableRead(t *testing.T) {
	db, mvccStore := openTestDB(t)
	clk, err := hlc.NewClock(hlc.Config{})
	if err != nil {
		t.Fatalf("hlc.NewClock: %v", err)
	}
	store, err := NewIntentStore(IntentStoreConfig{
		DB:    db,
		MVCC:  mvccStore,
		Clock: clk,
	})
	if err != nil {
		t.Fatalf("NewIntentStore: %v", err)
	}

	ctx := context.Background()
	key := []byte("k/isolation")
	t0 := clk.Now()
	t0MVCC, _ := t0.ToMVCCUint64()
	if err := mvccStore.CommitAt(t0MVCC, []mvcc.Mutation{{Key: key, Value: []byte("v0")}}, mvcc.CommitRelaxed); err != nil {
		t.Fatalf("seed: %v", err)
	}

	siReadTS := clk.Now()
	writerTS := clk.Now()
	writerID := makeTestTxnID(42)
	writer := &TxnRecord{
		ID:            writerID,
		AnchorKey:     key,
		State:         TxnPending,
		Isolation:     IsolationSerializable,
		Priority:      500,
		ReadTS:        writerTS,
		LastHeartbeat: writerTS,
	}
	if err := store.WriteIntentBatch(ctx, writer, []WriteIntent{{
		TxnID:         writerID,
		AnchorKey:     key,
		Priority:      writer.Priority,
		ProvisionalTS: writerTS,
		Op:            IntentPut,
		Key:           key,
		Value:         []byte("v1-uncommitted"),
	}}); err != nil {
		t.Fatalf("WriteIntentBatch: %v", err)
	}

	// Snapshot Isolation reader with ReadTS < writerTS reads v0 immediately without blocking on writer's intent.
	siReader := &TxnRecord{
		ID:        makeTestTxnID(43),
		Isolation: IsolationSnapshot,
		Priority:  10,
		ReadTS:    siReadTS,
	}
	val, found, err := store.ReadKey(ctx, siReader, key)
	if err != nil || !found || string(val) != "v0" {
		t.Fatalf("SI ReadKey = (%q, %v, %v), want (v0, true, nil)", val, found, err)
	}

	// Writer reads its own provisional intent.
	ownVal, ownFound, err := store.ReadKey(ctx, writer, key)
	if err != nil || !ownFound || string(ownVal) != "v1-uncommitted" {
		t.Fatalf("own ReadKey = (%q, %v, %v), want (v1-uncommitted, true, nil)", ownVal, ownFound, err)
	}

	// Lower-priority SSI reader blocks until writer commits, then gets ErrReadRestart.
	ssiReader := &TxnRecord{
		ID:        makeTestTxnID(44),
		Isolation: IsolationSerializable,
		Priority:  10,
		ReadTS:    siReadTS,
	}
	errCh := make(chan error, 1)
	go func() {
		_, _, rerr := store.ReadKey(ctx, ssiReader, key)
		errCh <- rerr
	}()

	deadline := time.Now().Add(2 * time.Second)
	for store.WaitQueue().WaiterCount() == 0 && time.Now().Before(deadline) {
		runtime.Gosched()
	}
	if err := store.ResolveIntentBatch(ctx, writerID, TxnCommitted, clk.Now(), [][]byte{key}); err != nil {
		t.Fatalf("ResolveIntentBatch: %v", err)
	}
	if rerr := <-errCh; !errors.Is(rerr, ErrReadRestart) {
		t.Fatalf("SSI ReadKey after conflicting commit = %v, want ErrReadRestart", rerr)
	}

	// Aborted transaction must be rejected by ReadKey consistently with WriteIntentBatch.
	abortedReader := &TxnRecord{
		ID:        makeTestTxnID(45),
		State:     TxnAborted,
		Isolation: IsolationSerializable,
		ReadTS:    clk.Now(),
	}
	if _, _, err := store.ReadKey(ctx, abortedReader, key); !errors.Is(err, ErrTxnAborted) {
		t.Fatalf("ReadKey on TxnAborted = %v, want ErrTxnAborted", err)
	}

	// Intent passed with inflated ProvisionalTS > txn.ReadTS must be clamped to txn.ReadTS
	// so SI readers at txn.ReadTS cannot skip it.
	key2 := []byte("k/clamp-prov-ts")
	tClamp := clk.Now()
	w2ID := makeTestTxnID(46)
	w2 := &TxnRecord{
		ID:            w2ID,
		AnchorKey:     key2,
		State:         TxnPending,
		Isolation:     IsolationSerializable,
		Priority:      500,
		ReadTS:        tClamp,
		LastHeartbeat: tClamp,
	}
	if err := store.WriteIntentBatch(ctx, w2, []WriteIntent{{
		TxnID:         w2ID,
		AnchorKey:     key2,
		ProvisionalTS: tClamp.AddWall(time.Hour), // inflated future TS must be clamped!
		Op:            IntentPut,
		Key:           key2,
		Value:         []byte("clamped"),
	}}); err != nil {
		t.Fatalf("WriteIntentBatch(clamp): %v", err)
	}
	intents, err := store.ListIntentsInRange(key2, append(append([]byte(nil), key2...), 0x00))
	if err != nil || len(intents) != 1 || intents[0].ProvisionalTS != tClamp {
		t.Fatalf("expected clamped ProvisionalTS=%v, got intents=%+v err=%v", tClamp, intents, err)
	}
	if err := store.ResolveIntentBatch(ctx, w2ID, TxnAborted, hlc.Timestamp{}, [][]byte{key2}); err != nil {
		t.Fatalf("abort clamped intent: %v", err)
	}
}

func TestTxn_StagingPreservedByPushTxn(t *testing.T) {
	db, mvccStore := openTestDB(t)
	clk, err := hlc.NewClock(hlc.Config{})
	if err != nil {
		t.Fatalf("hlc.NewClock: %v", err)
	}
	store, err := NewIntentStore(IntentStoreConfig{DB: db, MVCC: mvccStore, Clock: clk})
	if err != nil {
		t.Fatalf("NewIntentStore: %v", err)
	}

	ctx := context.Background()
	anchor := []byte("staging/k1")
	id := makeTestTxnID(700)
	t0 := clk.Now()
	stagingRec := TxnRecord{
		ID:            id,
		AnchorKey:     anchor,
		State:         TxnStaging,
		Isolation:     IsolationSerializable,
		Priority:      10,
		ReadTS:        t0,
		LastHeartbeat: t0,
	}
	raw, err := stagingRec.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary: %v", err)
	}
	if err := db.Set(EncodeTxnRecordKey(anchor, id), raw); err != nil {
		t.Fatalf("db.Set staging: %v", err)
	}

	// Higher-priority Wound-Wait push MUST NOT abort TxnStaging.
	highPusher := &TxnRecord{ID: makeTestTxnID(701), Priority: 999999}
	got, err := store.PushTxnRecord(ctx, highPusher, anchor, id, t0, DefaultTxnHeartbeatTTL)
	if err != nil || got.State != TxnStaging {
		t.Fatalf("PushTxnRecord(wound) on STAGING = (%v, %v), want STAGING", got.State, err)
	}

	// Heartbeat TTL expiry push MUST NOT abort TxnStaging.
	expiredNow := t0.AddWall(10 * DefaultTxnHeartbeatTTL)
	got, err = store.PushTxnRecord(ctx, highPusher, anchor, id, expiredNow, DefaultTxnHeartbeatTTL)
	if err != nil || got.State != TxnStaging {
		t.Fatalf("PushTxnRecord(TTL) on STAGING = (%v, %v), want STAGING", got.State, err)
	}

	// WriteIntentBatch against persisted STAGING record must fail without downgrading to PENDING.
	staleHandle := stagingRec
	staleHandle.State = TxnPending
	if err := store.WriteIntentBatch(ctx, &staleHandle, []WriteIntent{{
		TxnID: id, AnchorKey: anchor, Op: IntentPut, Key: anchor, Value: []byte("nope"),
	}}); !errors.Is(err, ErrInvalidRecord) {
		t.Fatalf("WriteIntentBatch on STAGING = %v, want ErrInvalidRecord", err)
	}
	persisted, found, err := store.getTxnRecordRaw(anchor, id)
	if err != nil || !found || persisted.State != TxnStaging {
		t.Fatalf("persisted state after rejected write = (%v, found=%v, err=%v), want STAGING", persisted.State, found, err)
	}
}

func TestLatchGuard_DoubleReleaseAndDeferRace(t *testing.T) {
	lm := NewLatchManager(nil)
	ctx := context.Background()
	key := []byte("race/shared-latch-key")

	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				func() {
					g, err := lm.AcquirePoint(ctx, key, i%2 == 0)
					if err != nil {
						t.Errorf("AcquirePoint: %v", err)
						return
					}
					defer g.Release()
					g.Release() // early release
					g.Release() // redundant release before defer
				}()
			}
		}()
	}
	wg.Wait()
}

func TestTxn_MissingAnchorFencedBeforeParticipantStrip(t *testing.T) {
	db, mvccStore := openTestDB(t)
	clk, err := hlc.NewClock(hlc.Config{})
	if err != nil {
		t.Fatalf("hlc.NewClock: %v", err)
	}

	var anchorStore, partStore *IntentStore
	pushRouter := func(ctx context.Context, pusher *TxnRecord, targetAnchor []byte, targetID TxnID, now hlc.Timestamp, ttl time.Duration) (TxnRecord, error) {
		return anchorStore.PushTxnRecord(ctx, pusher, targetAnchor, targetID, now, ttl)
	}
	anchorStore, err = NewIntentStore(IntentStoreConfig{
		DB: db, MVCC: mvccStore, Clock: clk, PushTxnFunc: pushRouter,
		OwnsAnchorFunc: func(k []byte) bool { return bytes.HasPrefix(k, []byte("a/")) },
	})
	if err != nil {
		t.Fatalf("anchorStore: %v", err)
	}
	partStore, err = NewIntentStore(IntentStoreConfig{
		DB: db, MVCC: mvccStore, Clock: clk, PushTxnFunc: pushRouter,
		OwnsAnchorFunc: func(k []byte) bool { return bytes.HasPrefix(k, []byte("b/")) },
	})
	if err != nil {
		t.Fatalf("partStore: %v", err)
	}

	ctx := context.Background()
	anchorKey := []byte("a/anchor-1")
	partKey := []byte("b/part-1")
	zombieID := makeTestTxnID(800)
	t0 := clk.Now()
	zombie := &TxnRecord{
		ID:            zombieID,
		AnchorKey:     anchorKey,
		State:         TxnPending,
		Isolation:     IsolationSerializable,
		Priority:      10,
		ReadTS:        t0,
		LastHeartbeat: t0,
	}

	// Zombie writes participant intent on shard B BEFORE writing anchor TxnRecord on shard A.
	if err := partStore.WriteIntentBatch(ctx, zombie, []WriteIntent{{
		TxnID: zombieID, AnchorKey: anchorKey, Op: IntentPut, Key: partKey, Value: []byte("zombie-val"),
	}}); err != nil {
		t.Fatalf("zombie participant write: %v", err)
	}

	// Higher-priority contender hits partKey -> must fence missing anchor as ABORTED before stripping.
	contenderID := makeTestTxnID(801)
	contender := &TxnRecord{
		ID:            contenderID,
		AnchorKey:     partKey,
		State:         TxnPending,
		Isolation:     IsolationSerializable,
		Priority:      500,
		ReadTS:        clk.Now(),
		LastHeartbeat: clk.Now(),
	}
	if err := partStore.WriteIntentBatch(ctx, contender, []WriteIntent{{
		TxnID: contenderID, AnchorKey: partKey, Op: IntentPut, Key: partKey, Value: []byte("winner-val"),
	}}); err != nil {
		t.Fatalf("contender write: %v", err)
	}

	// Anchor shard MUST now contain an ABORTED tombstone fencing zombieID!
	fencedRec, found, err := anchorStore.getTxnRecordRaw(anchorKey, zombieID)
	if err != nil || !found || fencedRec.State != TxnAborted {
		t.Fatalf("expected ABORTED tombstone on anchor shard, got (%+v, found=%v, err=%v)", fencedRec, found, err)
	}

	// Zombie later waking up and trying to write its anchor intent MUST fail closed!
	if err := anchorStore.WriteIntentBatch(ctx, zombie, []WriteIntent{{
		TxnID: zombieID, AnchorKey: anchorKey, Op: IntentPut, Key: anchorKey, Value: []byte("late-anchor"),
	}}); !errors.Is(err, ErrTxnAborted) {
		t.Fatalf("zombie late anchor write = %v, want ErrTxnAborted", err)
	}
}

type fixedClockSource struct {
	wallNano int64
}

func (f fixedClockSource) NowUnixNano() (int64, int64, bool) {
	return f.wallNano, int64(hlc.DefaultMaxOffset), true
}

func TestTxn_SameTimestampWriteConflictAndLogical255Advance(t *testing.T) {
	db, mvccStore := openTestDB(t)
	baseWall := int64(1700000000000000000)
	clk, err := hlc.NewClock(hlc.Config{
		Source:    fixedClockSource{wallNano: baseWall},
		MaxOffset: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("hlc.NewClock: %v", err)
	}
	store, err := NewIntentStore(IntentStoreConfig{DB: db, MVCC: mvccStore, Clock: clk})
	if err != nil {
		t.Fatalf("NewIntentStore: %v", err)
	}
	ctx := context.Background()

	// 1. Same-timestamp write-write conflict (latest.Timestamp == readMVCC) MUST fail with ErrWriteTooOld.
	key := []byte("ww/same-ts")
	ts := clk.Now()
	tsMVCC, err := ts.ToMVCCUint64()
	if err != nil {
		t.Fatalf("ToMVCCUint64: %v", err)
	}
	if err := mvccStore.CommitAt(tsMVCC, []mvcc.Mutation{{Key: key, Value: []byte("v1")}}, mvcc.CommitRelaxed); err != nil {
		t.Fatalf("seed CommitAt: %v", err)
	}
	recSame := &TxnRecord{
		ID:            makeTestTxnID(900),
		AnchorKey:     key,
		State:         TxnPending,
		Isolation:     IsolationSerializable,
		ReadTS:        ts,
		LastHeartbeat: ts,
	}
	if err := store.WriteIntentBatch(ctx, recSame, []WriteIntent{{
		TxnID: recSame.ID, AnchorKey: key, Op: IntentPut, Key: key, Value: []byte("v2"),
	}}); !errors.Is(err, ErrWriteTooOld) {
		t.Fatalf("same-timestamp WriteIntentBatch = %v, want ErrWriteTooOld", err)
	}

	// 2. Logical == 255 ReadTS with commitTS == ReadTS (far ahead of local wall so
	// clock.Update fails with ErrClockSkewExceeded) MUST advance safely to WallTime+100, Logical=0.
	key2 := []byte("ww/logical-255")
	futureTS := hlc.Timestamp{WallTime: baseWall + int64(time.Second), Logical: 255}
	id2 := makeTestTxnID(901)
	rec2 := &TxnRecord{
		ID:            id2,
		AnchorKey:     key2,
		State:         TxnPending,
		Isolation:     IsolationSerializable,
		ReadTS:        futureTS,
		LastHeartbeat: futureTS,
	}
	if err := store.WriteIntentBatch(ctx, rec2, []WriteIntent{{
		TxnID: id2, AnchorKey: key2, Op: IntentPut, Key: key2, Value: []byte("ok-255"),
	}}); err != nil {
		t.Fatalf("WriteIntentBatch(logical 255): %v", err)
	}
	if err := store.ResolveIntentBatch(ctx, id2, TxnCommitted, futureTS, [][]byte{key2}); err != nil {
		t.Fatalf("ResolveIntentBatch(logical 255): %v", err)
	}
	committedRec, found, err := store.getTxnRecordRaw(key2, id2)
	if err != nil || !found || committedRec.State != TxnCommitted {
		t.Fatalf("committed record = (%+v, found=%v, err=%v)", committedRec, found, err)
	}
	wantCommitTS := hlc.Timestamp{WallTime: futureTS.WallTime + 100, Logical: 0}
	if committedRec.CommitTS != wantCommitTS {
		t.Fatalf("CommitTS = %v, want %v", committedRec.CommitTS, wantCommitTS)
	}
	cMVCC, err := committedRec.CommitTS.ToMVCCUint64()
	rMVCC, _ := futureTS.ToMVCCUint64()
	if err != nil || cMVCC <= rMVCC {
		t.Fatalf("CommitTS MVCC=%d (err=%v) must be > ReadTS MVCC=%d", cMVCC, err, rMVCC)
	}
}

func TestTxn_LocalAnchorsNotEvictedWhilePending(t *testing.T) {
	db, mvccStore := openTestDB(t)
	clk, err := hlc.NewClock(hlc.Config{})
	if err != nil {
		t.Fatalf("hlc.NewClock: %v", err)
	}
	store, err := NewIntentStore(IntentStoreConfig{DB: db, MVCC: mvccStore, Clock: clk})
	if err != nil {
		t.Fatalf("NewIntentStore: %v", err)
	}
	ctx := context.Background()

	// Create 4200 active pending transactions (> 4096) without resolving the first one.
	const total = 4200
	firstID := makeTestTxnID(10000)
	firstAnchor := []byte("anchor/0000")
	firstPart := []byte("part/0000")
	t0 := clk.Now()
	firstRec := &TxnRecord{
		ID: firstID, AnchorKey: firstAnchor, State: TxnPending,
		Isolation: IsolationSerializable, ReadTS: t0, LastHeartbeat: t0,
	}
	if err := store.WriteIntentBatch(ctx, firstRec, []WriteIntent{
		{TxnID: firstID, AnchorKey: firstAnchor, Op: IntentPut, Key: firstAnchor, Value: []byte("a0")},
		{TxnID: firstID, AnchorKey: firstAnchor, Op: IntentPut, Key: firstPart, Value: []byte("p0")},
	}); err != nil {
		t.Fatalf("first WriteIntentBatch: %v", err)
	}

	for i := 1; i < total; i++ {
		id := makeTestTxnID(uint64(10000 + i))
		ak := []byte(fmt.Sprintf("anchor/%04d", i))
		ts := clk.Now()
		rec := &TxnRecord{
			ID: id, AnchorKey: ak, State: TxnPending,
			Isolation: IsolationSerializable, ReadTS: ts, LastHeartbeat: ts,
		}
		if err := store.WriteIntentBatch(ctx, rec, []WriteIntent{
			{TxnID: id, AnchorKey: ak, Op: IntentPut, Key: ak, Value: []byte("v")},
		}); err != nil {
			t.Fatalf("WriteIntentBatch[%d]: %v", i, err)
		}
	}

	// Resolve firstID passing ONLY firstPart (NOT firstAnchor): localAnchors MUST NOT have evicted it.
	if err := store.ResolveIntentBatch(ctx, firstID, TxnCommitted, clk.Now(), [][]byte{firstPart}); err != nil {
		t.Fatalf("ResolveIntentBatch(firstID): %v", err)
	}
	gotRec, found, err := store.getTxnRecordRaw(firstAnchor, firstID)
	if err != nil || !found || gotRec.State != TxnCommitted {
		t.Fatalf("firstID anchor record after resolve = (%+v, found=%v, err=%v), want COMMITTED", gotRec, found, err)
	}
}

func BenchmarkLatchManager_UncontendedSpan(b *testing.B) {
	ctx := context.Background()

	b.Run("SerialPoint", func(b *testing.B) {
		lm := NewLatchManager(nil)
		keys := make([][]byte, 256)
		for i := range keys {
			keys[i] = []byte(fmt.Sprintf("bench/point/%04d", i))
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			g, err := lm.AcquirePoint(ctx, keys[i&255], true)
			if err != nil {
				b.Fatal(err)
			}
			g.Release()
		}
	})

	b.Run("Parallel64Point", func(b *testing.B) {
		lm := NewLatchManager(nil)
		var gSeq atomic.Uint64
		p := 64 / runtime.GOMAXPROCS(0)
		if p < 1 {
			p = 1
		}
		b.SetParallelism(p)
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			id := gSeq.Add(1)
			key := []byte(fmt.Sprintf("bench/p64/goroutine-%04d", id))
			for pb.Next() {
				g, err := lm.AcquirePoint(ctx, key, true)
				if err != nil {
					b.Fatal(err)
				}
				g.Release()
			}
		})
	})

	b.Run("Parallel64PointSpan", func(b *testing.B) {
		lm := NewLatchManager(nil)
		var gSeq atomic.Uint64
		p := 64 / runtime.GOMAXPROCS(0)
		if p < 1 {
			p = 1
		}
		b.SetParallelism(p)
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			id := gSeq.Add(1)
			start := []byte(fmt.Sprintf("bench/span64/goroutine-%04d", id))
			end := append(append([]byte(nil), start...), 0x00)
			for pb.Next() {
				g, err := lm.AcquireSpan(ctx, start, end, true)
				if err != nil {
					b.Fatal(err)
				}
				g.Release()
			}
		})
	})
}

func BenchmarkLatchManager_ContendedWakeup(b *testing.B) {
	ctx := context.Background()
	wq := NewIntentWaitQueue(nil)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		holder := makeTestTxnID(uint64(i + 1))
		handle := wq.RegisterWait(holder)
		done := make(chan struct{})
		go func() {
			_, _ = handle.Wait(ctx)
			close(done)
		}()
		wq.NotifyResolved(holder, TxnResolution{TxnID: holder, State: TxnCommitted})
		<-done
	}
}

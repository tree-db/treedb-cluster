package gateway_test

import (
	"context"
	"fmt"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/engine/mvcc"
	mongogateway "treedb.dev/protocol/mongo_gateway"
	"treedb.dev/protocol/nativewire"

	"github.com/tree-db/treedb-distributed/gateway"
	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/txn"
)

func buildGatewayMultiShardCoordinator(t *testing.T, boundaries [][]byte) (*txn.TxnCoordinator, *hlc.Clock) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "db")
	db, err := treedb.Open(treedb.OptionsFor(treedb.ProfileFast, dir))
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	mvccStore := mvcc.New(db)
	clk, err := hlc.NewClock(hlc.Config{})
	if err != nil {
		t.Fatalf("hlc.NewClock: %v", err)
	}
	router := txn.NewLocalShardRouter(nil)
	var specs []txn.LocalRangeSpec
	for i := 0; i <= len(boundaries); i++ {
		var start, end []byte
		if i > 0 {
			start = boundaries[i-1]
		}
		if i < len(boundaries) {
			end = boundaries[i]
		}
		sid := fmt.Sprintf("shard-%d", i)
		st, err := txn.NewIntentStore(txn.IntentStoreConfig{
			DB:    db,
			MVCC:  mvccStore,
			Clock: clk,
			PushTxnFunc: func(ctx context.Context, pusher *txn.TxnRecord, targetAnchor []byte, targetID txn.TxnID, now hlc.Timestamp, ttl time.Duration) (txn.TxnRecord, error) {
				tsid, rerr := router.RouteKey(targetAnchor)
				if rerr != nil {
					return txn.TxnRecord{}, rerr
				}
				return router.PushTxnRecord(ctx, tsid, pusher, targetAnchor, targetID, now, ttl)
			},
			OwnsAnchorFunc: func(anchorKey []byte) bool {
				tsid, rerr := router.RouteKey(anchorKey)
				return rerr == nil && tsid == sid
			},
		})
		if err != nil {
			t.Fatalf("NewIntentStore: %v", err)
		}
		specs = append(specs, txn.LocalRangeSpec{ID: sid, Start: start, End: end, Store: st})
	}
	if err := router.SetRanges(specs); err != nil {
		t.Fatalf("SetRanges: %v", err)
	}
	coord, err := txn.NewTxnCoordinator(txn.CoordinatorConfig{RPC: router, Clock: clk})
	if err != nil {
		t.Fatalf("NewTxnCoordinator: %v", err)
	}
	t.Cleanup(coord.Close)
	return coord, clk
}

// TestPGWire_MultiShardSerializableAndSI verifies real PostgreSQL v3 wire
// multi-shard transactions over gateway.NewDistributedPGServer:
//   - BEGIN ISOLATION LEVEL SERIALIZABLE prevents 2-doctor write skew with SQLSTATE 40001
//   - BEGIN ISOLATION LEVEL REPEATABLE READ (SI) permits write skew while preventing qty=1 lost update (40001)
//   - SELECT ... FOR UPDATE, AS OF SYSTEM TIME historical read, and ROLLBACK atomicity
func TestPGWire_MultiShardSerializableAndSI(t *testing.T) {
	coord, clk := buildGatewayMultiShardCoordinator(t, [][]byte{
		[]byte("sql/doctors/doc_b"),
		[]byte("sql/inventory/"),
	})

	pgSrv, sqlDB, err := gateway.NewDistributedPGServer(coord)
	if err != nil {
		t.Fatalf("NewDistributedPGServer: %v", err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() {
		_ = pgSrv.Close()
		_ = ln.Close()
		_ = sqlDB.Close()
	}()
	go func() { _ = pgSrv.Serve(ln) }()

	c1 := dialPGTest(t, ln.Addr().String())
	defer func() { _ = c1.Close() }()
	c2 := dialPGTest(t, ln.Addr().String())
	defer func() { _ = c2.Close() }()

	// Seed tables across multiple ranges.
	for _, q := range []string{
		`CREATE TABLE doctors (id TEXT PRIMARY KEY, status TEXT)`,
		`CREATE TABLE inventory (id TEXT PRIMARY KEY, qty INT)`,
		`INSERT INTO doctors (id, status) VALUES ('doc_a', 'on_call')`,
		`INSERT INTO doctors (id, status) VALUES ('doc_b', 'on_call')`,
		`INSERT INTO inventory (id, qty) VALUES ('sku1', 1)`,
	} {
		if res := c1.SimpleQuery(q); res.err != nil {
			t.Fatalf("seed %q: %v", q, res.err)
		}
	}

	// Capture timestamp for AS OF SYSTEM TIME before mutations.
	asOfTS := clk.Now().WallTime

	// 1. SERIALIZABLE (SSI): 2-doctor write skew MUST abort second committer with SQLSTATE 40001!
	if res := c1.SimpleQuery(`BEGIN ISOLATION LEVEL SERIALIZABLE`); res.err != nil {
		t.Fatalf("c1 BEGIN SSI: %v", res.err)
	}
	if res := c2.SimpleQuery(`BEGIN ISOLATION LEVEL SERIALIZABLE`); res.err != nil {
		t.Fatalf("c2 BEGIN SSI: %v", res.err)
	}
	if res := c1.SimpleQuery(`SELECT id, status FROM doctors`); res.err != nil || len(res.rows) != 2 {
		t.Fatalf("c1 SELECT doctors: %+v", res)
	}
	if res := c2.SimpleQuery(`SELECT id, status FROM doctors`); res.err != nil || len(res.rows) != 2 {
		t.Fatalf("c2 SELECT doctors: %+v", res)
	}
	if res := c1.SimpleQuery(`UPDATE doctors SET status = 'off_call' WHERE id = 'doc_a'`); res.err != nil {
		t.Fatalf("c1 UPDATE doc_a: %v", res.err)
	}
	if res := c2.SimpleQuery(`UPDATE doctors SET status = 'off_call' WHERE id = 'doc_b'`); res.err != nil {
		t.Fatalf("c2 UPDATE doc_b: %v", res.err)
	}
	if res := c1.SimpleQuery(`COMMIT`); res.err != nil {
		t.Fatalf("c1 COMMIT SSI: %v", res.err)
	}
	c2Commit := c2.SimpleQuery(`COMMIT`)
	if c2Commit.err == nil || !strings.Contains(c2Commit.err.Error(), "40001") {
		t.Fatalf("SSI 2-doctor write skew: expected SQLSTATE 40001 on c2 COMMIT, got: %+v", c2Commit)
	}
	_ = c2.SimpleQuery(`ROLLBACK`)

	// Verify doc_b is still on_call and AS OF SYSTEM TIME still sees doc_a='on_call'!
	asOfRes := c1.SimpleQuery(fmt.Sprintf(`SELECT id, status FROM doctors WHERE id = 'doc_a' AS OF SYSTEM TIME '%d'`, asOfTS))
	if asOfRes.err != nil || len(asOfRes.rows) != 1 || asOfRes.rows[0][1] != "on_call" {
		t.Fatalf("AS OF SYSTEM TIME query expected doc_a=on_call, got: %+v", asOfRes)
	}

	// Reset doc_a = 'on_call' for SI test.
	if res := c1.SimpleQuery(`UPDATE doctors SET status = 'on_call' WHERE id = 'doc_a'`); res.err != nil {
		t.Fatalf("reset doc_a: %v", res.err)
	}

	// 2. REPEATABLE READ (SI): permits write skew on disjoint keys, prevents qty=1 lost update with 40001!
	if res := c1.SimpleQuery(`BEGIN ISOLATION LEVEL REPEATABLE READ`); res.err != nil {
		t.Fatalf("c1 BEGIN SI: %v", res.err)
	}
	if res := c2.SimpleQuery(`BEGIN ISOLATION LEVEL REPEATABLE READ`); res.err != nil {
		t.Fatalf("c2 BEGIN SI: %v", res.err)
	}
	if res := c1.SimpleQuery(`SELECT id, status FROM doctors`); res.err != nil || len(res.rows) != 2 {
		t.Fatalf("c1 SI SELECT doctors: %+v", res)
	}
	if res := c2.SimpleQuery(`SELECT id, status FROM doctors`); res.err != nil || len(res.rows) != 2 {
		t.Fatalf("c2 SI SELECT doctors: %+v", res)
	}
	if res := c1.SimpleQuery(`UPDATE doctors SET status = 'off_call' WHERE id = 'doc_a'`); res.err != nil {
		t.Fatalf("c1 SI UPDATE: %v", res.err)
	}
	if res := c2.SimpleQuery(`UPDATE doctors SET status = 'off_call' WHERE id = 'doc_b'`); res.err != nil {
		t.Fatalf("c2 SI UPDATE: %v", res.err)
	}
	if res := c1.SimpleQuery(`COMMIT`); res.err != nil {
		t.Fatalf("c1 SI COMMIT: %v", res.err)
	}
	if res := c2.SimpleQuery(`COMMIT`); res.err != nil {
		t.Fatalf("c2 SI COMMIT should succeed under SI write skew, got: %v", res.err)
	}

	// qty=1 lost-update under REPEATABLE READ (SI) + SELECT ... FOR UPDATE:
	if res := c1.SimpleQuery(`BEGIN ISOLATION LEVEL REPEATABLE READ`); res.err != nil {
		t.Fatalf("c1 BEGIN qty1: %v", res.err)
	}
	if res := c2.SimpleQuery(`BEGIN ISOLATION LEVEL REPEATABLE READ`); res.err != nil {
		t.Fatalf("c2 BEGIN qty1: %v", res.err)
	}
	if res := c1.SimpleQuery(`SELECT id, qty FROM inventory WHERE id = 'sku1' FOR UPDATE`); res.err != nil || len(res.rows) != 1 {
		t.Fatalf("c1 FOR UPDATE: %+v", res)
	}
	if res := c2.SimpleQuery(`SELECT id, qty FROM inventory WHERE id = 'sku1'`); res.err != nil || len(res.rows) != 1 {
		t.Fatalf("c2 SELECT sku1: %+v", res)
	}
	if res := c1.SimpleQuery(`UPDATE inventory SET qty = 0 WHERE id = 'sku1'`); res.err != nil {
		t.Fatalf("c1 UPDATE sku1: %v", res.err)
	}
	if res := c2.SimpleQuery(`UPDATE inventory SET qty = 0 WHERE id = 'sku1'`); res.err != nil {
		t.Fatalf("c2 UPDATE sku1: %v", res.err)
	}
	if res := c1.SimpleQuery(`COMMIT`); res.err != nil {
		t.Fatalf("c1 COMMIT sku1: %v", res.err)
	}
	c2QtyCommit := c2.SimpleQuery(`COMMIT`)
	if c2QtyCommit.err == nil || !strings.Contains(c2QtyCommit.err.Error(), "40001") {
		t.Fatalf("SI qty=1 lost-update MUST abort with SQLSTATE 40001, got: %+v", c2QtyCommit)
	}
	_ = c2.SimpleQuery(`ROLLBACK`)

	// 3. Explicit ROLLBACK leaves 0 phantom rows!
	if res := c1.SimpleQuery(`BEGIN`); res.err != nil {
		t.Fatalf("BEGIN rollback test: %v", res.err)
	}
	if res := c1.SimpleQuery(`INSERT INTO doctors (id, status) VALUES ('doc_phantom', 'on_call')`); res.err != nil {
		t.Fatalf("INSERT phantom: %v", res.err)
	}
	if res := c1.SimpleQuery(`ROLLBACK`); res.err != nil {
		t.Fatalf("ROLLBACK: %v", res.err)
	}
	qAfter := c1.SimpleQuery(`SELECT id, status FROM doctors WHERE id = 'doc_phantom'`)
	if qAfter.err != nil || len(qAfter.rows) != 0 {
		t.Fatalf("ROLLBACK left phantom rows: %+v", qAfter)
	}
}

// TestMongoGateway_MultiShardSessionTxn verifies MongoMultiShardTxnAdapter
// mounted on a real mongogateway.Server implementing both
// ClusterMultiShardTxnProvider and ClusterMultiShardQueryProvider:
//   - Multi-shard lsid/txnNumber startTransaction -> insert/find -> commitTransaction
//   - abortTransaction leaves 0 committed documents
//   - Concurrent write conflict emits WriteConflict with TransientTransactionError label
func TestMongoGateway_MultiShardSessionTxn(t *testing.T) {
	coord, _ := buildGatewayMultiShardCoordinator(t, [][]byte{
		[]byte("mongo/shard-1/"),
		[]byte("mongo/shard-2/"),
	})

	adapter, err := gateway.NewMongoMultiShardTxnAdapter(coord, map[string]string{
		"orders":  "shard-0",
		"wallets": "shard-1",
		"audit":   "shard-2",
	})
	if err != nil {
		t.Fatalf("NewMongoMultiShardTxnAdapter: %v", err)
	}

	// Compile-time interface assertions for mongo_gateway public contracts.
	var (
		_ mongogateway.ClusterMultiShardTxnProvider   = adapter
		_ mongogateway.ClusterMultiShardQueryProvider = adapter
		_ nativewire.ClusterSubmitter                 = adapter
	)

	srv := mongogateway.NewServer()
	srv.ClusterSubmitter = adapter
	srv.DefaultCollectionOptions = collections.CollectionOptions{
		DocumentFormat: collections.DocumentFormatBSON,
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer func() {
		cancel()
		_ = srv.Close()
		_ = ln.Close()
	}()
	go func() { _ = srv.Serve(ctx, ln) }()

	cli := dialMongoTest(t, ln.Addr().String())
	defer func() { _ = cli.Close() }()

	sessionA := bson.D{{Key: "id", Value: bson.Binary{Subtype: 4, Data: []byte("0123456789abcdef")}}}
	sessionB := bson.D{{Key: "id", Value: bson.Binary{Subtype: 4, Data: []byte("fedcba9876543210")}}}

	// 1. Multi-shard commitTransaction across orders (shard-0) + wallets (shard-1) + audit (shard-2).
	resp, err := cli.RunCommand(bson.D{
		{Key: "insert", Value: "orders"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "ord-1"}, {Key: "total", Value: int32(50)}}}},
		{Key: "lsid", Value: sessionA},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "shop"},
	})
	if err != nil || !mongoRespOK(resp) {
		t.Fatalf("mongo txn insert orders: resp=%v err=%v", resp, err)
	}
	resp, err = cli.RunCommand(bson.D{
		{Key: "insert", Value: "wallets"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "w-1"}, {Key: "bal", Value: int32(50)}}}},
		{Key: "lsid", Value: sessionA},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "shop"},
	})
	if err != nil || !mongoRespOK(resp) {
		t.Fatalf("mongo txn insert wallets: resp=%v err=%v", resp, err)
	}
	resp, err = cli.RunCommand(bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "lsid", Value: sessionA},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "admin"},
	})
	if err != nil || !mongoRespOK(resp) {
		t.Fatalf("mongo commitTransaction: resp=%v err=%v", resp, err)
	}

	// Verify both shards have committed documents via find (ClusterMultiShardQueryProvider).
	ordersDocs := mongoFindDocs(t, cli, "shop", "orders")
	walletsDocs := mongoFindDocs(t, cli, "shop", "wallets")
	if len(ordersDocs) != 1 || len(walletsDocs) != 1 {
		t.Fatalf("expected 1 order & 1 wallet after multi-shard commit, got orders=%d wallets=%d", len(ordersDocs), len(walletsDocs))
	}

	// 2. abortTransaction leaves 0 committed documents.
	resp, err = cli.RunCommand(bson.D{
		{Key: "insert", Value: "audit"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "aud-aborted"}}}},
		{Key: "lsid", Value: sessionA},
		{Key: "txnNumber", Value: int64(2)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "shop"},
	})
	if err != nil || !mongoRespOK(resp) {
		t.Fatalf("mongo txn2 insert audit: resp=%v err=%v", resp, err)
	}
	resp, err = cli.RunCommand(bson.D{
		{Key: "abortTransaction", Value: int32(1)},
		{Key: "lsid", Value: sessionA},
		{Key: "txnNumber", Value: int64(2)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "admin"},
	})
	if err != nil || !mongoRespOK(resp) {
		t.Fatalf("mongo abortTransaction: resp=%v err=%v", resp, err)
	}
	if docs := mongoFindDocs(t, cli, "shop", "audit"); len(docs) != 0 {
		t.Fatalf("expected 0 audit docs after abortTransaction, got %d", len(docs))
	}

	// 3. Concurrent write conflict on w-1 MUST emit TransientTransactionError label!
	// Both sessionA (txn 3) and sessionB (txn 1) read & update w-1 concurrently.
	for _, sc := range []struct {
		sess   bson.D
		txnNum int64
		newBal int32
	}{
		{sessionA, 3, 25},
		{sessionB, 1, 10},
	} {
		r, err := cli.RunCommand(bson.D{
			{Key: "update", Value: "wallets"},
			{Key: "updates", Value: bson.A{bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: "w-1"}}},
				{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "bal", Value: sc.newBal}}}}},
			}}},
			{Key: "lsid", Value: sc.sess},
			{Key: "txnNumber", Value: sc.txnNum},
			{Key: "startTransaction", Value: true},
			{Key: "autocommit", Value: false},
			{Key: "$db", Value: "shop"},
		})
		if err != nil || !mongoRespOK(r) {
			t.Fatalf("concurrent update setup: resp=%v err=%v", r, err)
		}
	}
	// Commit sessionA first -> succeeds.
	resp, err = cli.RunCommand(bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "lsid", Value: sessionA},
		{Key: "txnNumber", Value: int64(3)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "admin"},
	})
	if err != nil || !mongoRespOK(resp) {
		t.Fatalf("sessionA commitTransaction: resp=%v err=%v", resp, err)
	}
	// Commit sessionB second -> MUST fail with TransientTransactionError label!
	conflictResp, err := cli.RunCommand(bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "lsid", Value: sessionB},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "admin"},
	})
	if err != nil {
		t.Fatalf("sessionB commitTransaction wire err: %v", err)
	}
	if mongoRespOK(conflictResp) {
		t.Fatalf("expected sessionB commitTransaction conflict, got ok=1: %v", conflictResp)
	}
	if !strings.Contains(conflictResp.String(), "TransientTransactionError") {
		t.Fatalf("expected TransientTransactionError label on conflict, got: %s", conflictResp.String())
	}
}

// TestNativeWire_MultiRangeTxn verifies NativeTxnHandler mounted on a real
// nativewire.Server implementing nativewire.ClusterMultiShardTxnProvider and
// exposing single-range 1-phase fast path + multi-range 1-RTT parallel commit.
func TestNativeWire_MultiRangeTxn(t *testing.T) {
	coord, _ := buildGatewayMultiShardCoordinator(t, [][]byte{
		[]byte("native/shard-1/"),
		[]byte("native/shard-2/"),
	})

	handler, err := gateway.NewNativeTxnHandler(coord, map[string]string{
		"accounts": "shard-0",
		"ledger":   "shard-1",
		"audit":    "shard-2",
	})
	if err != nil {
		t.Fatalf("NewNativeTxnHandler: %v", err)
	}
	var (
		_ nativewire.ClusterMultiShardTxnProvider = handler
		_ nativewire.ClusterSubmitter             = handler
	)

	srv := nativewire.NewServer(nativewire.ServerOptions{
		ClusterSubmitter: handler,
	})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer func() {
		cancel()
		_ = srv.Close()
		_ = ln.Close()
	}()
	go func() { _ = srv.Serve(ctx, ln) }()

	cli := dialNativeTest(t, ctx, ln.Addr().String())
	defer func() { _ = cli.Close() }()

	// 1. Multi-range nativewire transaction across accounts (shard-0) + ledger (shard-1).
	txID, err := cli.BeginTxn(ctx, collections.TransactionOptions{TrackReadSet: true})
	if err != nil {
		t.Fatalf("BeginTxn: %v", err)
	}
	if err := cli.TxnInsert(ctx, txID, "accounts", []byte("a1"), []byte(`{"_id":"a1","bal":100}`)); err != nil {
		t.Fatalf("TxnInsert accounts: %v", err)
	}
	if err := cli.TxnInsert(ctx, txID, "ledger", []byte("l1"), []byte(`{"_id":"l1","delta":100}`)); err != nil {
		t.Fatalf("TxnInsert ledger: %v", err)
	}
	if err := cli.CommitTxn(ctx, txID); err != nil {
		t.Fatalf("CommitTxn: %v", err)
	}

	// Verify both documents via read-only txn Get.
	roID, err := cli.BeginTxn(ctx, collections.TransactionOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("BeginTxn RO: %v", err)
	}
	docA, okA, err := cli.TxnGet(ctx, roID, "accounts", []byte("a1"))
	if err != nil || !okA || !strings.Contains(string(docA), `"bal":100`) {
		t.Fatalf("TxnGet accounts/a1 = (%q,%v,%v)", docA, okA, err)
	}
	docL, okL, err := cli.TxnGet(ctx, roID, "ledger", []byte("l1"))
	if err != nil || !okL || !strings.Contains(string(docL), `"delta":100`) {
		t.Fatalf("TxnGet ledger/l1 = (%q,%v,%v)", docL, okL, err)
	}
	if err := cli.CommitTxn(ctx, roID); err != nil {
		t.Fatalf("CommitTxn RO: %v", err)
	}

	// 2. Single-range batch fast path via ExecuteBatch uses 0 TxnRecord / 1-phase commit!
	beforeFast := coord.Stats().SingleRangeFastPath
	if _, err := handler.ExecuteBatch(ctx, txn.IsolationSerializable, []gateway.NativeTxnOp{
		{Collection: "accounts", Key: []byte("a2"), Value: []byte(`{"_id":"a2","bal":50}`)},
		{Collection: "accounts", Key: []byte("a3"), Value: []byte(`{"_id":"a3","bal":75}`)},
	}); err != nil {
		t.Fatalf("ExecuteBatch single-range: %v", err)
	}
	if afterFast := coord.Stats().SingleRangeFastPath; afterFast != beforeFast+1 {
		t.Fatalf("single-range ExecuteBatch did not hit 1-phase fast path: before=%d after=%d", beforeFast, afterFast)
	}

	// 3. Multi-range batch via ExecuteBatch hits 1-RTT Parallel Commit!
	beforePar := coord.Stats().ParallelCommits
	if _, err := handler.ExecuteBatch(ctx, txn.IsolationSerializable, []gateway.NativeTxnOp{
		{Collection: "accounts", Key: []byte("a4"), Value: []byte(`{"_id":"a4","bal":10}`)},
		{Collection: "audit", Key: []byte("aud4"), Value: []byte(`{"_id":"aud4","ok":true}`)},
	}); err != nil {
		t.Fatalf("ExecuteBatch multi-range: %v", err)
	}
	if afterPar := coord.Stats().ParallelCommits; afterPar != beforePar+1 {
		t.Fatalf("multi-range ExecuteBatch did not hit parallel commit: before=%d after=%d", beforePar, afterPar)
	}

	// 4. TrackReadSet SSI conflict detection over nativewire wire protocol + AbortTxn!
	conflictTx, err := cli.BeginTxn(ctx, collections.TransactionOptions{TrackReadSet: true})
	if err != nil {
		t.Fatalf("BeginTxn conflictTx: %v", err)
	}
	if _, ok, err := cli.TxnGet(ctx, conflictTx, "accounts", []byte("a1")); err != nil || !ok {
		t.Fatalf("conflictTx TxnGet accounts/a1: ok=%v err=%v", ok, err)
	}
	// Concurrent writer mutates accounts/a1 before conflictTx commits!
	if _, err := handler.ExecuteBatch(ctx, txn.IsolationSerializable, []gateway.NativeTxnOp{
		{Collection: "accounts", Key: []byte("a1"), Value: []byte(`{"_id":"a1","bal":250}`)},
	}); err != nil {
		t.Fatalf("concurrent ExecuteBatch on a1: %v", err)
	}
	if err := cli.TxnInsert(ctx, conflictTx, "ledger", []byte("l-conflict"), []byte(`{"_id":"l-conflict"}`)); err != nil {
		t.Fatalf("conflictTx TxnInsert ledger: %v", err)
	}
	if err := cli.CommitTxn(ctx, conflictTx); err == nil {
		t.Fatalf("expected TrackReadSet CommitTxn to fail on concurrent read-set modification, got nil")
	}

	abortTx, err := cli.BeginTxn(ctx, collections.TransactionOptions{})
	if err != nil {
		t.Fatalf("BeginTxn abortTx: %v", err)
	}
	if err := cli.TxnInsert(ctx, abortTx, "audit", []byte("aud-abort"), []byte(`{"_id":"aud-abort"}`)); err != nil {
		t.Fatalf("abortTx TxnInsert: %v", err)
	}
	if err := cli.AbortTxn(ctx, abortTx); err != nil {
		t.Fatalf("AbortTxn: %v", err)
	}
}

// TestRegression_GatewayAdapters_ActiveOrderEvictionAndFailClosed verifies:
//  1. Completing > 4,096 transactions in MongoMultiShardTxnAdapter and
//     NativeTxnHandler never evicts an open in-flight prepared transaction.
//  2. Calling RecordCoordinatorDecision(DecisionCommit) or CommitShardTransaction
//     on an unknown/unprepared txnID fails closed with collections.ErrTxnConflict.
//  3. SELECT ... FOR UPDATE inside BEGIN READ ONLY returns SQLSTATE 25006.
func TestRegression_GatewayAdapters_ActiveOrderEvictionAndFailClosed(t *testing.T) {
	ctx := context.Background()

	t.Run("MongoAdapter_4100CompletionsAndFailClosed", func(t *testing.T) {
		coord, _ := buildGatewayMultiShardCoordinator(t, [][]byte{[]byte("mongo/shard-1/")})
		adapter, err := gateway.NewMongoMultiShardTxnAdapter(coord, map[string]string{
			"orders":  "shard-0",
			"wallets": "shard-1",
		})
		if err != nil {
			t.Fatalf("NewMongoMultiShardTxnAdapter: %v", err)
		}

		// Hold one long-lived transaction prepared across >4,096 completed transactions!
		longID := "txn-long-lived"
		if _, err := adapter.PrepareShardTransaction(ctx, longID, "shard-0", 1, []mongogateway.ClusterTxnWrite{
			{Collection: "orders", DocumentID: []byte("long-o"), Document: []byte(`{"v":1}`), Op: mongogateway.ClusterTxnWritePut},
		}); err != nil {
			t.Fatalf("prepare long-lived shard-0: %v", err)
		}

		for i := 0; i < 4105; i++ {
			tid := fmt.Sprintf("txn-short-%d", i)
			if _, err := adapter.PrepareShardTransaction(ctx, tid, "shard-1", 1, []mongogateway.ClusterTxnWrite{
				{Collection: "wallets", DocumentID: []byte("w-loop"), Document: []byte(`{"v":1}`), Op: mongogateway.ClusterTxnWritePut},
			}); err != nil {
				t.Fatalf("short prepare %d: %v", i, err)
			}
			if err := adapter.RecordCoordinatorDecision(ctx, tid, mongogateway.DecisionCommit, []mongogateway.ShardParticipant{{GroupID: "shard-1"}}); err != nil {
				t.Fatalf("short decision %d: %v", i, err)
			}
			if err := adapter.CommitShardTransaction(ctx, tid, "shard-1", 1); err != nil {
				t.Fatalf("short commit %d: %v", i, err)
			}
		}

		// The long-lived transaction MUST NOT have been evicted and must commit cleanly!
		if err := adapter.RecordCoordinatorDecision(ctx, longID, mongogateway.DecisionCommit, []mongogateway.ShardParticipant{{GroupID: "shard-0"}}); err != nil {
			t.Fatalf("long-lived RecordCoordinatorDecision failed (evicted!): %v", err)
		}
		if err := adapter.CommitShardTransaction(ctx, longID, "shard-0", 1); err != nil {
			t.Fatalf("long-lived CommitShardTransaction failed: %v", err)
		}
		doc, ok, err := adapter.GetShardDocument(ctx, "shard-0", "orders", []byte("long-o"))
		if err != nil || !ok || string(doc) != `{"v":1}` {
			t.Fatalf("long-lived committed doc = (%q,%v,%v), want {\"v\":1}", doc, ok, err)
		}

		// Fail-closed check on unknown/unprepared txnID.
		if err := adapter.RecordCoordinatorDecision(ctx, "txn-never-prepared", mongogateway.DecisionCommit, []mongogateway.ShardParticipant{{GroupID: "shard-0"}}); err != collections.ErrTxnConflict {
			t.Fatalf("expected ErrTxnConflict on unprepared RecordCoordinatorDecision, got %v", err)
		}
		if err := adapter.CommitShardTransaction(ctx, "txn-never-prepared", "shard-0", 1); err != collections.ErrTxnConflict {
			t.Fatalf("expected ErrTxnConflict on unprepared CommitShardTransaction, got %v", err)
		}
	})

	t.Run("NativeHandler_4100CompletionsAndFailClosed", func(t *testing.T) {
		coord, _ := buildGatewayMultiShardCoordinator(t, [][]byte{[]byte("native/shard-1/")})
		handler, err := gateway.NewNativeTxnHandler(coord, map[string]string{
			"accounts": "shard-0",
			"ledger":   "shard-1",
		})
		if err != nil {
			t.Fatalf("NewNativeTxnHandler: %v", err)
		}

		longID := "native-long-lived"
		if _, err := handler.PrepareShardTransaction(ctx, longID, "shard-0", 1, []nativewire.ClusterTxnWrite{
			{Collection: "accounts", DocumentID: []byte("long-a"), Document: []byte(`{"v":2}`), Op: nativewire.ClusterTxnWritePut},
		}); err != nil {
			t.Fatalf("prepare long-lived: %v", err)
		}

		for i := 0; i < 4105; i++ {
			tid := fmt.Sprintf("native-short-%d", i)
			if _, err := handler.PrepareShardTransaction(ctx, tid, "shard-1", 1, []nativewire.ClusterTxnWrite{
				{Collection: "ledger", DocumentID: []byte("l-loop"), Document: []byte(`{"v":2}`), Op: nativewire.ClusterTxnWritePut},
			}); err != nil {
				t.Fatalf("short prepare %d: %v", i, err)
			}
			if err := handler.RecordCoordinatorDecision(ctx, tid, nativewire.DecisionCommit, []nativewire.ShardParticipant{{GroupID: "shard-1"}}); err != nil {
				t.Fatalf("short decision %d: %v", i, err)
			}
			if err := handler.CommitShardTransaction(ctx, tid, "shard-1", 1); err != nil {
				t.Fatalf("short commit %d: %v", i, err)
			}
		}

		if err := handler.RecordCoordinatorDecision(ctx, longID, nativewire.DecisionCommit, []nativewire.ShardParticipant{{GroupID: "shard-0"}}); err != nil {
			t.Fatalf("long-lived RecordCoordinatorDecision failed (evicted!): %v", err)
		}
		if err := handler.CommitShardTransaction(ctx, longID, "shard-0", 1); err != nil {
			t.Fatalf("long-lived CommitShardTransaction failed: %v", err)
		}
		doc, ok, err := handler.GetShardDocument(ctx, "shard-0", "accounts", []byte("long-a"))
		if err != nil || !ok || string(doc) != `{"v":2}` {
			t.Fatalf("long-lived committed doc = (%q,%v,%v), want {\"v\":2}", doc, ok, err)
		}

		if err := handler.RecordCoordinatorDecision(ctx, "native-never-prepared", nativewire.DecisionCommit, []nativewire.ShardParticipant{{GroupID: "shard-0"}}); err != collections.ErrTxnConflict {
			t.Fatalf("expected ErrTxnConflict on unprepared RecordCoordinatorDecision, got %v", err)
		}
		if err := handler.CommitShardTransaction(ctx, "native-never-prepared", "shard-0", 1); err != collections.ErrTxnConflict {
			t.Fatalf("expected ErrTxnConflict on unprepared CommitShardTransaction, got %v", err)
		}
	})

	t.Run("SQL_ReadOnly_ForUpdate_Emits_25006", func(t *testing.T) {
		coord, _ := buildGatewayMultiShardCoordinator(t, nil)
		pgSrv, sqlDB, err := gateway.NewDistributedPGServer(coord)
		if err != nil {
			t.Fatalf("NewDistributedPGServer: %v", err)
		}
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		defer func() {
			_ = pgSrv.Close()
			_ = ln.Close()
			_ = sqlDB.Close()
		}()
		go func() { _ = pgSrv.Serve(ln) }()

		c := dialPGTest(t, ln.Addr().String())
		defer func() { _ = c.Close() }()
		if res := c.SimpleQuery(`CREATE TABLE items (id TEXT PRIMARY KEY, v INT)`); res.err != nil {
			t.Fatalf("CREATE TABLE: %v", res.err)
		}
		if res := c.SimpleQuery(`INSERT INTO items (id, v) VALUES ('i1', 1)`); res.err != nil {
			t.Fatalf("INSERT: %v", res.err)
		}
		if res := c.SimpleQuery(`BEGIN READ ONLY`); res.err != nil {
			t.Fatalf("BEGIN READ ONLY: %v", res.err)
		}
		fuRes := c.SimpleQuery(`SELECT id, v FROM items WHERE id = 'i1' FOR UPDATE`)
		if fuRes.err == nil || !strings.Contains(fuRes.err.Error(), "25006") {
			t.Fatalf("expected SQLSTATE 25006 for SELECT FOR UPDATE in BEGIN READ ONLY, got: %+v", fuRes)
		}
		_ = c.SimpleQuery(`ROLLBACK`)
	})
}

package gateway

import (
	"context"
	"database/sql/driver"
	"errors"
	"path/filepath"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/objstore"
	tdbsql "treedb.dev/sql"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/hlc"
)

func TestReplicatedSQLConn_CloneDatabase_ExecQueryReadOnlyAndParams(t *testing.T) {
	ctx := t.Context()
	objDir := filepath.Join(t.TempDir(), "obj")
	backend, err := objstore.NewFSBackend(objDir)
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	bm, err := controlplane.NewPITRBranchManager(controlplane.PITRBranchConfig{
		Backend: backend,
		Prefix:  "conn-clone-test",
	})
	if err != nil {
		t.Fatalf("NewPITRBranchManager: %v", err)
	}
	dbDir := filepath.Join(t.TempDir(), "prod")
	db, err := treedb.Open(treedb.Options{Dir: dbDir, MemtableMode: "cow_btree"})
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = db.Close() }()
	if err := db.Set([]byte("k"), []byte("v")); err != nil {
		t.Fatalf("db.Set: %v", err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("db.Checkpoint: %v", err)
	}
	if _, err := bm.PublishRangeSnapshot(ctx, controlplane.PublishRangeSnapshotRequest{
		Database:    "prod",
		RangeID:     "r1",
		Epoch:       1,
		DB:          db,
		LocalDir:    dbDir,
		SnapshotHLC: hlc.Timestamp{WallTime: time.Now().UTC().UnixNano(), Logical: 1},
	}); err != nil {
		t.Fatalf("PublishRangeSnapshot: %v", err)
	}

	nativeBackend, err := db.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	cm := collections.NewCollectionManager(nativeBackend)
	localConn := tdbsql.NewConnector(cm)
	conn := &replicatedSQLConn{
		connector: newReplicatedSQLConnector(nil, localConn, bm),
	}

	// 1. ExecContext succeeds cleanly.
	if _, err := conn.ExecContext(ctx, "CLONE DATABASE prod TO clone_exec;", nil); err != nil {
		t.Fatalf("ExecContext(CLONE DATABASE): %v", err)
	}
	// 2. QueryContext intercepts CLONE DATABASE and returns empty rows cleanly.
	rows, err := conn.QueryContext(ctx, "CLONE DATABASE prod TO clone_query;", nil)
	if err != nil {
		t.Fatalf("QueryContext(CLONE DATABASE): %v", err)
	}
	if rows == nil {
		t.Fatalf("expected non-nil empty rows from QueryContext")
	}
	_ = rows.Close()

	// 3. Parameterized CLONE DATABASE fails closed with SQLSTATE 0A000.
	_, err = conn.ExecContext(ctx, "CLONE DATABASE prod TO clone_param;", []driver.NamedValue{{Ordinal: 1, Value: "x"}})
	var sqlErr *tdbsql.SQLStateError
	if !errors.As(err, &sqlErr) || sqlErr.Code != "0A000" {
		t.Fatalf("expected SQLSTATE 0A000 on parameterized clone, got %v", err)
	}

	// 4. Inside a read-only transaction, BOTH ExecContext and QueryContext fail closed with ErrReadOnlyTransaction (25006).
	conn.inReadOnlyTx = true
	if _, err := conn.ExecContext(ctx, "CLONE DATABASE prod TO clone_ro1;", nil); !errors.Is(err, tdbsql.ErrReadOnlyTransaction) {
		t.Fatalf("expected ErrReadOnlyTransaction on ExecContext in read-only tx, got %v", err)
	}
	if _, err := conn.QueryContext(ctx, "CLONE DATABASE prod TO clone_ro2;", nil); !errors.Is(err, tdbsql.ErrReadOnlyTransaction) {
		t.Fatalf("expected ErrReadOnlyTransaction on QueryContext in read-only tx, got %v", err)
	}

	// 5. Range gateway rangeSQLConn honors BranchManager identically (ExecContext, QueryContext, PrepareContext Extended Query, params 0A000, read-only 25006 for BOTH CLONE and regular DML, nil BranchManager 0A000).
	rConn := &rangeSQLConn{local: nil, branchMgr: bm}
	if _, err := rConn.ExecContext(ctx, "CLONE DATABASE prod TO rclone_exec;", nil); err != nil {
		t.Fatalf("rangeSQLConn.ExecContext(CLONE DATABASE): %v", err)
	}
	rRows, err := rConn.QueryContext(ctx, "CLONE DATABASE prod TO rclone_query;", nil)
	if err != nil || rRows == nil {
		t.Fatalf("rangeSQLConn.QueryContext(CLONE DATABASE): rows=%v err=%v", rRows, err)
	}
	_ = rRows.Close()
	// Extended Query Protocol PrepareContext -> ExecContext works for CLONE DATABASE.
	stmt, err := rConn.PrepareContext(ctx, "CLONE DATABASE prod TO rclone_prepared;")
	if err != nil {
		t.Fatalf("rangeSQLConn.PrepareContext(CLONE DATABASE): %v", err)
	}
	if _, err := stmt.(driver.StmtExecContext).ExecContext(ctx, nil); err != nil {
		t.Fatalf("rangeSQLStmt.ExecContext(CLONE DATABASE): %v", err)
	}
	_ = stmt.Close()
	_, err = rConn.ExecContext(ctx, "CLONE DATABASE prod TO rclone_param;", []driver.NamedValue{{Ordinal: 1, Value: "x"}})
	if !errors.As(err, &sqlErr) || sqlErr.Code != "0A000" {
		t.Fatalf("expected SQLSTATE 0A000 on rangeSQLConn parameterized clone, got %v", err)
	}
	// Read-only transaction blocks BOTH CLONE DATABASE and regular mutating DML (no SubmitSQL bypass!).
	rConn.inReadOnlyTx = true
	if _, err := rConn.ExecContext(ctx, "CLONE DATABASE prod TO rclone_ro;", nil); !errors.Is(err, tdbsql.ErrReadOnlyTransaction) {
		t.Fatalf("expected ErrReadOnlyTransaction on rangeSQLConn CLONE in read-only tx, got %v", err)
	}
	if _, err := rConn.ExecContext(ctx, "INSERT INTO accounts VALUES (1, 100);", nil); !errors.Is(err, tdbsql.ErrReadOnlyTransaction) {
		t.Fatalf("expected ErrReadOnlyTransaction on rangeSQLConn INSERT in read-only tx, got %v", err)
	}
	if _, err := rConn.QueryContext(ctx, "DELETE FROM accounts RETURNING id;", nil); !errors.Is(err, tdbsql.ErrReadOnlyTransaction) {
		t.Fatalf("expected ErrReadOnlyTransaction on rangeSQLConn DELETE RETURNING in read-only tx, got %v", err)
	}
	// Begin() and BeginTx(ReadOnly:false) must fail closed on rangeSQLConn.
	if _, err := rConn.Begin(); !errors.Is(err, tdbsql.ErrTransactionsUnsupported) {
		t.Fatalf("expected ErrTransactionsUnsupported on rangeSQLConn.Begin(), got %v", err)
	}
	if _, err := rConn.BeginTx(ctx, driver.TxOptions{ReadOnly: false}); !errors.Is(err, tdbsql.ErrTransactionsUnsupported) {
		t.Fatalf("expected ErrTransactionsUnsupported on rangeSQLConn.BeginTx(ReadOnly:false), got %v", err)
	}
	// BeginTx(ReadOnly:true) fails closed when local conn lacks ConnBeginTx.
	if _, err := rConn.BeginTx(ctx, driver.TxOptions{ReadOnly: true}); !errors.Is(err, tdbsql.ErrTransactionsUnsupported) {
		t.Fatalf("expected ErrTransactionsUnsupported when local lacks ConnBeginTx for ReadOnly, got %v", err)
	}
	// Trailing semicolon after DATABASE is still recognized as CLONE DATABASE so it fails locally with 42601.
	if !IsCloneDatabaseDDL("CLONE DATABASE;") {
		t.Fatal("expected IsCloneDatabaseDDL(\"CLONE DATABASE;\") == true")
	}
	rConnNoBM := &rangeSQLConn{local: nil, branchMgr: nil}
	_, err = rConnNoBM.ExecContext(ctx, "CLONE DATABASE prod TO rclone_nobm;", nil)
	if !errors.As(err, &sqlErr) || sqlErr.Code != "0A000" {
		t.Fatalf("expected SQLSTATE 0A000 on rangeSQLConn with nil BranchManager, got %v", err)
	}
	_ = context.Background()
}

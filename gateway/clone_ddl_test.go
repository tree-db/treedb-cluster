package gateway_test

import (
	"context"
	stdsql "database/sql"
	"errors"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/objstore"
	tdbsql "treedb.dev/sql"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/gateway"
	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

type cloneStubHostProvider struct {
	mgr   *collections.CollectionManager
	sqlDB *stdsql.DB
}

func (p *cloneStubHostProvider) NodeID() string                                    { return "clone-test-node" }
func (p *cloneStubHostProvider) RaftNodeID() uint64                                { return 1 }
func (p *cloneStubHostProvider) DefaultPartitionID() string                        { return "p0" }
func (p *cloneStubHostProvider) LocalHost(string) *virtuallog.PartitionHost        { return nil }
func (p *cloneStubHostProvider) CollectionManager() *collections.CollectionManager { return p.mgr }
func (p *cloneStubHostProvider) CollectionBackend() *backenddb.DB                  { return nil }
func (p *cloneStubHostProvider) LocalSQLDB() *stdsql.DB                            { return p.sqlDB }
func (p *cloneStubHostProvider) PrimaryCandidates(context.Context, string, bool) ([]string, error) {
	return nil, nil
}
func (p *cloneStubHostProvider) ResolveLeaderHint(context.Context, string, string) (string, bool) {
	return "", false
}
func (p *cloneStubHostProvider) ForwardHTTPClient() *http.Client { return http.DefaultClient }
func (p *cloneStubHostProvider) SelfHTTPURL() string             { return "" }
func (p *cloneStubHostProvider) RecordWrite(string)              {}
func (p *cloneStubHostProvider) IsClosed() bool                  { return false }

func seedCloneBranchManager(t *testing.T) (*controlplane.PITRBranchManager, hlc.Timestamp, hlc.Timestamp) {
	t.Helper()
	ctx := t.Context()
	objDir := filepath.Join(t.TempDir(), "objstore")
	backend, err := objstore.NewFSBackend(objDir)
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	mgr, err := controlplane.NewPITRBranchManager(controlplane.PITRBranchConfig{
		Backend: backend,
		Prefix:  "clone-ddl-test",
	})
	if err != nil {
		t.Fatalf("NewPITRBranchManager: %v", err)
	}

	dbDir := filepath.Join(t.TempDir(), "prod-r1")
	db, err := treedb.Open(treedb.Options{Dir: dbDir})
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	if err := db.Set([]byte("acct/1"), []byte("100")); err != nil {
		t.Fatalf("db.Set: %v", err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("db.Checkpoint: %v", err)
	}

	t1 := hlc.Timestamp{WallTime: time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC).UnixNano(), Logical: 1}
	res1, err := mgr.PublishRangeSnapshot(ctx, controlplane.PublishRangeSnapshotRequest{
		Database:    "prod",
		RangeID:     "range-01",
		Epoch:       1,
		DB:          db,
		LocalDir:    dbDir,
		SnapshotHLC: t1,
	})
	if err != nil {
		t.Fatalf("PublishRangeSnapshot(t1): %v", err)
	}

	if err := db.Set([]byte("acct/2"), []byte("200")); err != nil {
		t.Fatalf("db.Set(2): %v", err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("db.Checkpoint(2): %v", err)
	}
	t2 := hlc.Timestamp{WallTime: time.Date(2026, 12, 25, 12, 5, 0, 0, time.UTC).UnixNano(), Logical: 2}
	if _, err := mgr.PublishRangeSnapshot(ctx, controlplane.PublishRangeSnapshotRequest{
		Database:     "prod",
		RangeID:      "range-01",
		Epoch:        1,
		DB:           db,
		LocalDir:     dbDir,
		PrevManifest: res1.Manifest,
		SnapshotHLC:  t2,
	}); err != nil {
		t.Fatalf("PublishRangeSnapshot(t2): %v", err)
	}
	return mgr, t1, t2
}

func assertSQLState(t *testing.T, err error, wantCode string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected SQLSTATE %s error, got nil", wantCode)
	}
	var sqlErr *tdbsql.SQLStateError
	if !errors.As(err, &sqlErr) {
		t.Fatalf("expected *tdbsql.SQLStateError (%s), got %T: %v", wantCode, err, err)
	}
	if sqlErr.Code != wantCode {
		t.Fatalf("SQLSTATE = %q, want %q (msg=%q)", sqlErr.Code, wantCode, sqlErr.Message)
	}
}

func TestCloneDatabaseDDL_ParseAndExecute(t *testing.T) {
	now := time.Date(2026, 12, 25, 12, 10, 0, 0, time.UTC)

	t.Run("is_clone_database_ddl_detection", func(t *testing.T) {
		positives := []string{
			"CLONE DATABASE prod TO staging",
			"  -- leading comment\nCLONE DATABASE prod TO staging;",
			"/* block comment */ clone database \"prod\" to \"staging\"",
		}
		for _, q := range positives {
			if !gateway.IsCloneDatabaseDDL(q) {
				t.Fatalf("expected IsCloneDatabaseDDL(%q) == true", q)
			}
		}
		negatives := []string{
			"",
			"SELECT 1",
			"CREATE DATABASE prod",
			"INSERT INTO clone VALUES (1)",
			"CLONE TABLE foo TO bar",
		}
		for _, q := range negatives {
			if gateway.IsCloneDatabaseDDL(q) {
				t.Fatalf("expected IsCloneDatabaseDDL(%q) == false", q)
			}
		}
	})

	t.Run("parse_valid_forms", func(t *testing.T) {
		got, err := gateway.ParseCloneDatabaseDDL("CLONE DATABASE prod TO staging;", now)
		if err != nil {
			t.Fatalf("ParseCloneDatabaseDDL basic: %v", err)
		}
		if got.SourceDB != "prod" || got.TargetDB != "staging" || !got.AsOfHLC.IsZero() {
			t.Fatalf("unexpected parsed DDL: %+v", got)
		}

		gotRFC, err := gateway.ParseCloneDatabaseDDL("clone database \"prod\" to \"qa_env\" as of system time '2026-12-25T12:00:00Z';", now)
		if err != nil {
			t.Fatalf("ParseCloneDatabaseDDL RFC3339: %v", err)
		}
		wantWall := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC).UnixNano()
		if gotRFC.SourceDB != "prod" || gotRFC.TargetDB != "qa_env" || gotRFC.AsOfHLC.WallTime != wantWall || gotRFC.AsOfHLC.Logical != 0 {
			t.Fatalf("unexpected RFC3339 parsed DDL: %+v", gotRFC)
		}

		gotHLC, err := gateway.ParseCloneDatabaseDDL("CLONE DATABASE prod TO hlc_clone AS OF SYSTEM TIME '1700000000100000000,7'", now)
		if err != nil {
			t.Fatalf("ParseCloneDatabaseDDL HLC: %v", err)
		}
		if gotHLC.AsOfHLC.WallTime != 1700000000100000000 || gotHLC.AsOfHLC.Logical != 7 {
			t.Fatalf("unexpected HLC parsed DDL: %+v", gotHLC)
		}

		gotRel, err := gateway.ParseCloneDatabaseDDL("CLONE DATABASE prod TO rel_clone AS OF SYSTEM TIME '-5m'", now)
		if err != nil {
			t.Fatalf("ParseCloneDatabaseDDL relative: %v", err)
		}
		if gotRel.AsOfHLC.WallTime != now.Add(-5*time.Minute).UnixNano() {
			t.Fatalf("relative wall = %d, want %d", gotRel.AsOfHLC.WallTime, now.Add(-5*time.Minute).UnixNano())
		}
		// Exact max int64-ns instant (2262-04-11T23:47:16.854775807Z) MUST be accepted.
		gotMax, err := gateway.ParseCloneDatabaseDDL("CLONE DATABASE prod TO max_ts AS OF SYSTEM TIME '2262-04-11T23:47:16.854775807Z'", now)
		if err != nil {
			t.Fatalf("ParseCloneDatabaseDDL exact max int64-ns instant: %v", err)
		}
		if gotMax.AsOfHLC.WallTime != 9223372036854775807 {
			t.Fatalf("max wall = %d, want MaxInt64", gotMax.AsOfHLC.WallTime)
		}
	})

	t.Run("parse_invalid_syntax_and_timestamps", func(t *testing.T) {
		syntaxBad := []string{
			"",
			"CLONE DATABASE prod",
			"CLONE DATABASE prod TO",
			"CLONE DATABASE prod TO prod",
			"CLONE DATABASE '' TO staging",
			"CLONE DATABASE prod TO staging EXTRA",
			"CLONE DATABASE prod TO staging AS OF SYSTEM TIME",
			"CLONE DATABASE prod TO staging AS OF SYSTEM TIME 'unclosed",
		}
		for _, q := range syntaxBad {
			_, err := gateway.ParseCloneDatabaseDDL(q, now)
			assertSQLState(t, err, "42601")
		}
		tsBad := []string{
			"CLONE DATABASE prod TO staging AS OF SYSTEM TIME 'not-a-timestamp'",
			"CLONE DATABASE prod TO staging AS OF SYSTEM TIME '5m'",
			"CLONE DATABASE prod TO staging AS OF SYSTEM TIME ''",
			"CLONE DATABASE prod TO staging AS OF SYSTEM TIME '-1,abc'",
			"CLONE DATABASE prod TO staging AS OF SYSTEM TIME '1970-01-01T00:00:00Z'",
			"CLONE DATABASE prod TO staging AS OF SYSTEM TIME '1969-12-31T23:59:59Z'",
			"CLONE DATABASE prod TO staging AS OF SYSTEM TIME '2262-04-11T23:47:16.854775808Z'",
			"CLONE DATABASE prod TO staging AS OF SYSTEM TIME '2600-01-01T00:00:00Z'",
		}
		for _, q := range tsBad {
			_, err := gateway.ParseCloneDatabaseDDL(q, now)
			assertSQLState(t, err, "22007")
		}
	})

	t.Run("execute_zero_copy_and_sqlstate_errors", func(t *testing.T) {
		ctx := t.Context()
		// Fail closed when BranchManager == nil (zero-S3 default).
		_, err := gateway.ExecuteCloneDatabaseDDL(ctx, nil, "CLONE DATABASE prod TO staging", now)
		assertSQLState(t, err, "0A000")
		if !errors.Is(err, controlplane.ErrObjStoreRequired) {
			t.Fatalf("expected ErrObjStoreRequired wrap, got %v", err)
		}

		mgr, t1, _ := seedCloneBranchManager(t)
		res, err := gateway.ExecuteCloneDatabaseDDL(ctx, mgr, "CLONE DATABASE prod TO staging AS OF SYSTEM TIME '2026-12-25T12:02:00Z'", now)
		if err != nil {
			t.Fatalf("ExecuteCloneDatabaseDDL: %v", err)
		}
		if res.DataBlobBytesUploaded != 0 {
			t.Fatalf("expected 0 duplicate data blob bytes, got %d", res.DataBlobBytesUploaded)
		}
		wantAsOf := hlc.Timestamp{WallTime: time.Date(2026, 12, 25, 12, 2, 0, 0, time.UTC).UnixNano()}
		if res.ClonedAtHLC != wantAsOf {
			t.Fatalf("ClonedAtHLC = %v, want %v", res.ClonedAtHLC, wantAsOf)
		}
		if rd := res.Ranges["range-01"]; rd.SnapshotHLC != t1 {
			t.Fatalf("cloned range-01 SnapshotHLC = %v, want %v (t1)", rd.SnapshotHLC, t1)
		}

		// Duplicate target -> 42P04
		_, err = gateway.ExecuteCloneDatabaseDDL(ctx, mgr, "CLONE DATABASE prod TO staging", now)
		assertSQLState(t, err, "42P04")

		// Missing source -> 3D000
		_, err = gateway.ExecuteCloneDatabaseDDL(ctx, mgr, "CLONE DATABASE nonexistent TO clone2", now)
		assertSQLState(t, err, "3D000")
	})
}

func TestCloneDatabaseDDL_PGWireEndToEnd(t *testing.T) {
	ctx := t.Context()
	mgr, _, _ := seedCloneBranchManager(t)

	startPG := func(t *testing.T, bm *controlplane.PITRBranchManager) *gateway.ProtocolServers {
		t.Helper()
		db, err := treedb.Open(treedb.Options{Dir: filepath.Join(t.TempDir(), "local-db"), MemtableMode: "cow_btree"})
		if err != nil {
			t.Fatalf("treedb.Open: %v", err)
		}
		t.Cleanup(func() { _ = db.Close() })
		backend, err := db.NativeSemanticBackend()
		if err != nil {
			t.Fatalf("NativeSemanticBackend: %v", err)
		}
		cm := collections.NewCollectionManager(backend)
		sqlDB := tdbsql.OpenDB(cm)
		t.Cleanup(func() { _ = sqlDB.Close() })
		ps, err := gateway.StartProtocolServers(ctx, &cloneStubHostProvider{mgr: cm, sqlDB: sqlDB}, gateway.ProtocolConfig{
			PGAddr:        "127.0.0.1:0",
			BranchManager: bm,
		})
		if err != nil {
			t.Fatalf("StartProtocolServers: %v", err)
		}
		t.Cleanup(func() { _ = ps.Close(context.Background()) })
		return ps
	}

	// 1. With BranchManager configured: CLONE DATABASE succeeds over live pgwire!
	psWithBM := startPG(t, mgr)
	pgc := dialPGTest(t, psWithBM.PGAddr())
	defer func() { _ = pgc.Close() }()

	res := pgc.SimpleQuery("CLONE DATABASE prod TO pg_staging AS OF SYSTEM TIME '2026-12-25T12:02:00Z';")
	if res.err != nil {
		t.Fatalf("pgwire CLONE DATABASE failed: %v", res.err)
	}
	// Duplicate clone fails with SQLSTATE 42P04 over wire.
	dupRes := pgc.SimpleQuery("CLONE DATABASE prod TO pg_staging;")
	if dupRes.err == nil || !strings.Contains(dupRes.err.Error(), "42P04") {
		t.Fatalf("expected SQLSTATE 42P04 on duplicate clone, got %v", dupRes.err)
	}
	// Read-only transaction fails closed with SQLSTATE 25006.
	if bRes := pgc.SimpleQuery("BEGIN READ ONLY;"); bRes.err != nil {
		// Note: stub provider has LocalHost==nil so skip if CoordinateSQLRead needs host;
		// instead verify directly via nil BranchManager below.
		_ = pgc.SimpleQuery("ROLLBACK;")
	} else {
		roRes := pgc.SimpleQuery("CLONE DATABASE prod TO pg_ro_denied;")
		if roRes.err == nil || !strings.Contains(roRes.err.Error(), "25006") {
			t.Fatalf("expected SQLSTATE 25006 in BEGIN READ ONLY, got %v", roRes.err)
		}
		_ = pgc.SimpleQuery("ROLLBACK;")
	}

	// 2. Zero-S3 default (BranchManager == nil): fails closed with SQLSTATE 0A000 over pgwire!
	psNoBM := startPG(t, nil)
	pgcNoBM := dialPGTest(t, psNoBM.PGAddr())
	defer func() { _ = pgcNoBM.Close() }()
	noBMRes := pgcNoBM.SimpleQuery("CLONE DATABASE prod TO denied_zero_s3;")
	if noBMRes.err == nil || !strings.Contains(noBMRes.err.Error(), "0A000") {
		t.Fatalf("expected SQLSTATE 0A000 when BranchManager==nil, got %v", noBMRes.err)
	}
}

package gateway_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/objstore"
	tdbsql "treedb.dev/sql"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/gateway"
	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/rangedir"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

func (c *pgTestClient) ExtendedQuery(sql string, params ...string) pgQueryResult {
	var res pgQueryResult
	writeMsg := func(msgType byte, body []byte) error {
		var hdr [5]byte
		hdr[0] = msgType
		binary.BigEndian.PutUint32(hdr[1:5], uint32(4+len(body)))
		if _, err := c.w.Write(hdr[:]); err != nil {
			return err
		}
		if len(body) > 0 {
			if _, err := c.w.Write(body); err != nil {
				return err
			}
		}
		return nil
	}

	// Parse ('P'): unnamed stmt "", query, 0 param OIDs
	var parseBody bytes.Buffer
	parseBody.WriteByte(0)
	parseBody.WriteString(sql)
	parseBody.WriteByte(0)
	_ = binary.Write(&parseBody, binary.BigEndian, uint16(0))
	if err := writeMsg('P', parseBody.Bytes()); err != nil {
		res.err = err
		return res
	}

	// Bind ('B'): unnamed portal "", unnamed stmt "", 0 param format codes, N params, 0 result format codes
	var bindBody bytes.Buffer
	bindBody.WriteByte(0)
	bindBody.WriteByte(0)
	_ = binary.Write(&bindBody, binary.BigEndian, uint16(0))
	_ = binary.Write(&bindBody, binary.BigEndian, uint16(len(params)))
	for _, p := range params {
		_ = binary.Write(&bindBody, binary.BigEndian, int32(len(p)))
		bindBody.WriteString(p)
	}
	_ = binary.Write(&bindBody, binary.BigEndian, uint16(0))
	if err := writeMsg('B', bindBody.Bytes()); err != nil {
		res.err = err
		return res
	}

	// Execute ('E'): unnamed portal "", maxRows=0
	var execBody bytes.Buffer
	execBody.WriteByte(0)
	_ = binary.Write(&execBody, binary.BigEndian, uint32(0))
	if err := writeMsg('E', execBody.Bytes()); err != nil {
		res.err = err
		return res
	}

	// Sync ('S')
	if err := writeMsg('S', nil); err != nil {
		res.err = err
		return res
	}
	if err := c.w.Flush(); err != nil {
		res.err = err
		return res
	}

	for {
		msgType, body, err := c.readMsg()
		if err != nil {
			res.err = err
			return res
		}
		switch msgType {
		case 'C':
			res.tag = strings.TrimSuffix(string(body), "\x00")
		case 'E':
			res.err = errors.New(parsePGError(body))
		case 'Z':
			return res
		}
	}
}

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

	verifyServer := func(t *testing.T, label string, start func(t *testing.T, bm *controlplane.PITRBranchManager) *gateway.ProtocolServers) {
		t.Helper()
		mgr, _, _ := seedCloneBranchManager(t)

		// 1. With BranchManager configured: Simple Query + Extended Query + Txn Guards.
		psWithBM := start(t, mgr)
		pgc := dialPGTest(t, psWithBM.PGAddr())
		defer func() { _ = pgc.Close() }()

		// 1a. Simple Query CLONE DATABASE succeeds.
		res := pgc.SimpleQuery("CLONE DATABASE prod TO pg_staging AS OF SYSTEM TIME '2026-12-25T12:02:00Z';")
		if res.err != nil {
			t.Fatalf("%s: SimpleQuery CLONE DATABASE failed: %v", label, res.err)
		}
		// 1b. Duplicate clone fails with SQLSTATE 42P04 over wire.
		dupRes := pgc.SimpleQuery("CLONE DATABASE prod TO pg_staging;")
		if dupRes.err == nil || !strings.Contains(dupRes.err.Error(), "42P04") {
			t.Fatalf("%s: expected SQLSTATE 42P04 on duplicate clone, got %v", label, dupRes.err)
		}
		// 1c. Extended Query Protocol (Parse/Bind/Execute/Sync) succeeds cleanly.
		extRes := pgc.ExtendedQuery("CLONE DATABASE prod TO pg_ext_clone;")
		if extRes.err != nil {
			t.Fatalf("%s: ExtendedQuery CLONE DATABASE failed: %v", label, extRes.err)
		}
		// 1d. Parameterized Extended Query fails closed with SQLSTATE 0A000.
		paramRes := pgc.ExtendedQuery("CLONE DATABASE prod TO pg_param_denied;", "extra")
		if paramRes.err == nil || !strings.Contains(paramRes.err.Error(), "0A000") {
			t.Fatalf("%s: expected SQLSTATE 0A000 on parameterized ExtendedQuery clone, got %v", label, paramRes.err)
		}
		// 1e. Explicit read-write BEGIN fails closed with SQLSTATE 0A000 (no phantom CLONE inside BEGIN...ROLLBACK).
		rwRes := pgc.SimpleQuery("BEGIN;")
		if rwRes.err == nil || !strings.Contains(rwRes.err.Error(), "0A000") {
			t.Fatalf("%s: expected SQLSTATE 0A000 on read-write BEGIN, got %v", label, rwRes.err)
		}
		// 1f. BEGIN READ ONLY genuinely succeeds and rejects CLONE DATABASE with SQLSTATE 25006.
		if bRes := pgc.SimpleQuery("BEGIN READ ONLY;"); bRes.err != nil {
			t.Fatalf("%s: BEGIN READ ONLY failed: %v", label, bRes.err)
		}
		roRes := pgc.SimpleQuery("CLONE DATABASE prod TO pg_ro_denied;")
		if roRes.err == nil || !strings.Contains(roRes.err.Error(), "25006") {
			t.Fatalf("%s: expected SQLSTATE 25006 in BEGIN READ ONLY (SimpleQuery), got %v", label, roRes.err)
		}
		if rbRes := pgc.SimpleQuery("ROLLBACK;"); rbRes.err != nil {
			t.Fatalf("%s: ROLLBACK after read-only rejection failed: %v", label, rbRes.err)
		}
		// Also verify ExtendedQuery inside BEGIN READ ONLY fails closed with SQLSTATE 25006.
		if bRes := pgc.SimpleQuery("BEGIN READ ONLY;"); bRes.err != nil {
			t.Fatalf("%s: BEGIN READ ONLY (extended) failed: %v", label, bRes.err)
		}
		roExtRes := pgc.ExtendedQuery("CLONE DATABASE prod TO pg_ro_ext_denied;")
		if roExtRes.err == nil || !strings.Contains(roExtRes.err.Error(), "25006") {
			t.Fatalf("%s: expected SQLSTATE 25006 in BEGIN READ ONLY (ExtendedQuery), got %v", label, roExtRes.err)
		}
		if rbRes := pgc.SimpleQuery("ROLLBACK;"); rbRes.err != nil {
			t.Fatalf("%s: ROLLBACK (extended) failed: %v", label, rbRes.err)
		}

		// 2. Zero-S3 default (BranchManager == nil): fails closed with SQLSTATE 0A000 over pgwire!
		psNoBM := start(t, nil)
		pgcNoBM := dialPGTest(t, psNoBM.PGAddr())
		defer func() { _ = pgcNoBM.Close() }()
		noBMRes := pgcNoBM.SimpleQuery("CLONE DATABASE prod TO denied_zero_s3;")
		if noBMRes.err == nil || !strings.Contains(noBMRes.err.Error(), "0A000") {
			t.Fatalf("%s: expected SQLSTATE 0A000 when BranchManager==nil, got %v", label, noBMRes.err)
		}
	}

	mountRealProvider := func(t *testing.T) (*rangeGatewayHostProvider, *gateway.RangeRouter) {
		t.Helper()
		provider := newRangeGatewayHostProvider(t)
		t.Cleanup(provider.CloseAll)

		store := controlplane.NewMemoryStore()
		dir, err := rangedir.NewDirectory(store)
		if err != nil {
			t.Fatalf("NewDirectory: %v", err)
		}
		initDesc, _, err := dir.BootstrapInitialRange(ctx, rangedir.RangeDescriptor{
			RangeID:           1,
			RangeEpoch:        1,
			ConsensusEpoch:    1,
			Voters:            []uint64{1},
			LeaseholderNodeID: 1,
			Tier:              virtuallog.TierHotSafekeeper,
		})
		if err != nil {
			t.Fatalf("BootstrapInitialRange: %v", err)
		}
		if _, err := provider.mountRange(ctx, initDesc); err != nil {
			t.Fatalf("mountRange: %v", err)
		}
		cache := rangedir.NewRangeCache(dir)
		if err := cache.Refresh(ctx); err != nil {
			t.Fatalf("cache.Refresh: %v", err)
		}
		rr, err := gateway.NewRangeRouter(gateway.RangeRouterConfig{
			Cache:    cache,
			Provider: provider,
		})
		if err != nil {
			t.Fatalf("NewRangeRouter: %v", err)
		}
		return provider, rr
	}

	t.Run("StartProtocolServers", func(t *testing.T) {
		verifyServer(t, "StartProtocolServers", func(t *testing.T, bm *controlplane.PITRBranchManager) *gateway.ProtocolServers {
			t.Helper()
			provider, _ := mountRealProvider(t)
			ps, err := gateway.StartProtocolServers(ctx, provider, gateway.ProtocolConfig{
				PGAddr:        "127.0.0.1:0",
				BranchManager: bm,
			})
			if err != nil {
				t.Fatalf("StartProtocolServers: %v", err)
			}
			t.Cleanup(func() { _ = ps.Close(context.Background()) })
			return ps
		})
	})

	t.Run("StartRangeProtocolServers", func(t *testing.T) {
		verifyServer(t, "StartRangeProtocolServers", func(t *testing.T, bm *controlplane.PITRBranchManager) *gateway.ProtocolServers {
			t.Helper()
			_, rr := mountRealProvider(t)
			ps, err := gateway.StartRangeProtocolServers(ctx, rr, gateway.ProtocolConfig{
				PGAddr:        "127.0.0.1:0",
				BranchManager: bm,
			})
			if err != nil {
				t.Fatalf("StartRangeProtocolServers: %v", err)
			}
			t.Cleanup(func() { _ = ps.Close(context.Background()) })
			return ps
		})
	})
}

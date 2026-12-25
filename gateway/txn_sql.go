package gateway

import (
	"context"
	stdsql "database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"time"

	"treedb.dev/protocol/pgwire"
	tdbsql "treedb.dev/sql"

	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/txn"
)

type sqlTableDef struct {
	Name    string
	Columns []string
	PKCol   string
}

// DistributedSQLDriver implements database/sql/driver.Driver over TxnCoordinator.
type DistributedSQLDriver struct{}

func (d *DistributedSQLDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("gateway: use sql.OpenDB with NewDistributedSQLConnector")
}

// DistributedSQLConnector backs pgwire.Server with multi-shard SSI / SI
// transactions via txn.TxnCoordinator.
type DistributedSQLConnector struct {
	coord  *txn.TxnCoordinator
	mu     sync.RWMutex
	tables map[string]*sqlTableDef
}

// NewDistributedSQLConnector creates a database/sql/driver.Connector wired onto
// coord for multi-shard SERIALIZABLE (SSI) and REPEATABLE READ (SI) SQL transactions.
func NewDistributedSQLConnector(coord *txn.TxnCoordinator) (*DistributedSQLConnector, error) {
	if coord == nil {
		return nil, fmt.Errorf("%w: nil TxnCoordinator", txn.ErrInvalidConfig)
	}
	return &DistributedSQLConnector{
		coord:  coord,
		tables: make(map[string]*sqlTableDef),
	}, nil
}

// NewDistributedPGServer mounts a real PostgreSQL wire v3 server (pgwire.Server)
// backed by coord supporting BEGIN [ISOLATION LEVEL SERIALIZABLE | REPEATABLE READ],
// SELECT ... FOR UPDATE, AS OF SYSTEM TIME, COMMIT, ROLLBACK, and SQLSTATE 40001.
func NewDistributedPGServer(coord *txn.TxnCoordinator) (*pgwire.Server, *stdsql.DB, error) {
	conn, err := NewDistributedSQLConnector(coord)
	if err != nil {
		return nil, nil, err
	}
	db := stdsql.OpenDB(conn)
	srv := pgwire.New(nil, pgwire.Config{DB: db})
	return srv, db, nil
}

func (c *DistributedSQLConnector) Connect(ctx context.Context) (driver.Conn, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return &distributedSQLConn{connector: c}, nil
}

func (c *DistributedSQLConnector) Driver() driver.Driver { return &DistributedSQLDriver{} }

func (c *DistributedSQLConnector) registerTable(def *sqlTableDef) {
	c.mu.Lock()
	c.tables[strings.ToLower(def.Name)] = def
	c.mu.Unlock()
}

func (c *DistributedSQLConnector) lookupTable(name string) (*sqlTableDef, bool) {
	c.mu.RLock()
	def, ok := c.tables[strings.ToLower(name)]
	c.mu.RUnlock()
	return def, ok
}

// DistributedSQLTx wraps an active multi-shard txn.CoordinatorTx for a pgwire
// SQL session, mapping conflict errors to PostgreSQL SQLSTATE 40001.
type DistributedSQLTx struct {
	conn     *distributedSQLConn
	tx       *txn.CoordinatorTx
	readOnly bool
}

func (t *DistributedSQLTx) Isolation() txn.IsolationLevel { return t.tx.Isolation() }
func (t *DistributedSQLTx) ReadTS() hlc.Timestamp         { return t.tx.ReadTS() }
func (t *DistributedSQLTx) CommitTS() hlc.Timestamp       { return t.tx.CommitTS() }

func (t *DistributedSQLTx) Commit() error {
	if t == nil || t.tx == nil {
		return nil
	}
	c := t.conn
	tx := t.tx
	if c != nil {
		c.activeTx = nil
	}
	if err := tx.Commit(context.Background()); err != nil {
		return mapTxnErrToSQLState(err)
	}
	return nil
}

func (t *DistributedSQLTx) Rollback() error {
	if t == nil || t.tx == nil {
		return nil
	}
	c := t.conn
	tx := t.tx
	if c != nil {
		c.activeTx = nil
	}
	return mapTxnErrToSQLState(tx.Abort(context.Background()))
}

type distributedSQLConn struct {
	connector *DistributedSQLConnector
	activeTx  *DistributedSQLTx
}

var (
	_ driver.Conn               = (*distributedSQLConn)(nil)
	_ driver.ConnBeginTx        = (*distributedSQLConn)(nil)
	_ driver.ExecerContext      = (*distributedSQLConn)(nil)
	_ driver.QueryerContext     = (*distributedSQLConn)(nil)
	_ driver.Pinger             = (*distributedSQLConn)(nil)
	_ driver.ConnPrepareContext = (*distributedSQLConn)(nil)
)

func (c *distributedSQLConn) Prepare(query string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}

func (c *distributedSQLConn) PrepareContext(_ context.Context, query string) (driver.Stmt, error) {
	return &distributedSQLStmt{conn: c, query: query}, nil
}

func (c *distributedSQLConn) Close() error {
	if c.activeTx != nil {
		_ = c.activeTx.Rollback()
	}
	return nil
}

func (c *distributedSQLConn) Ping(ctx context.Context) error {
	if ctx != nil {
		return ctx.Err()
	}
	return nil
}

func (c *distributedSQLConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *distributedSQLConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	iso := sqlIsolationToTxn(stdsql.IsolationLevel(opts.Isolation))
	var coordTx *txn.CoordinatorTx
	if opts.ReadOnly {
		coordTx = c.connector.coord.BeginReadOnly(iso)
	} else {
		coordTx = c.connector.coord.Begin(iso)
	}
	dtx := &DistributedSQLTx{
		conn:     c,
		tx:       coordTx,
		readOnly: opts.ReadOnly,
	}
	c.activeTx = dtx
	return dtx, nil
}

func sqlIsolationToTxn(level stdsql.IsolationLevel) txn.IsolationLevel {
	switch level {
	case stdsql.LevelSnapshot, stdsql.LevelRepeatableRead:
		return txn.IsolationSnapshot
	default:
		// ADR 09 default is SERIALIZABLE (SSI).
		return txn.IsolationSerializable
	}
}

func mapTxnErrToSQLState(err error) error {
	if err == nil {
		return nil
	}
	if txn.IsRetryableConflict(err) {
		return &tdbsql.SQLStateError{
			Code:    pgwire.SQLStateSerializationFailure,
			Message: err.Error(),
		}
	}
	return err
}

func (c *distributedSQLConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	q := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(query), ";"))
	if q == "" {
		return driver.RowsAffected(0), nil
	}
	upper := strings.ToUpper(q)

	switch {
	case strings.HasPrefix(upper, "CREATE TABLE"):
		def, err := parseCreateTable(q)
		if err != nil {
			return nil, err
		}
		c.connector.registerTable(def)
		return driver.RowsAffected(0), nil

	case strings.HasPrefix(upper, "INSERT INTO"):
		if c.activeTx != nil && c.activeTx.readOnly {
			return nil, &tdbsql.SQLStateError{Code: pgwire.SQLStateReadOnlySQLTransaction, Message: "cannot execute INSERT in a read-only transaction"}
		}
		return c.execInTx(ctx, func(tx *txn.CoordinatorTx) (int64, error) {
			return c.execInsert(ctx, tx, q, args)
		})

	case strings.HasPrefix(upper, "UPDATE ") || upper == "UPDATE":
		if c.activeTx != nil && c.activeTx.readOnly {
			return nil, &tdbsql.SQLStateError{Code: pgwire.SQLStateReadOnlySQLTransaction, Message: "cannot execute UPDATE in a read-only transaction"}
		}
		return c.execInTx(ctx, func(tx *txn.CoordinatorTx) (int64, error) {
			return c.execUpdate(ctx, tx, q, args)
		})

	case strings.HasPrefix(upper, "DELETE FROM"):
		if c.activeTx != nil && c.activeTx.readOnly {
			return nil, &tdbsql.SQLStateError{Code: pgwire.SQLStateReadOnlySQLTransaction, Message: "cannot execute DELETE in a read-only transaction"}
		}
		return c.execInTx(ctx, func(tx *txn.CoordinatorTx) (int64, error) {
			return c.execDelete(ctx, tx, q, args)
		})

	case strings.HasPrefix(upper, "SET "), strings.HasPrefix(upper, "RESET "):
		return driver.RowsAffected(0), nil

	default:
		return nil, &tdbsql.SQLStateError{Code: pgwire.SQLStateFeatureNotSupported, Message: "unsupported distributed SQL statement: " + q}
	}
}

func (c *distributedSQLConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	q := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(query), ";"))
	upper := strings.ToUpper(q)
	if !strings.HasPrefix(upper, "SELECT ") {
		return nil, &tdbsql.SQLStateError{Code: pgwire.SQLStateFeatureNotSupported, Message: "unsupported distributed SQL query: " + q}
	}
	sel, err := parseSelectQuery(q, args)
	if err != nil {
		return nil, err
	}
	if sel.table == "" {
		// Simple constant query like `SELECT 1`
		return &distributedSQLRows{cols: []string{"?column?"}, rows: [][]driver.Value{{sel.cols[0]}}}, nil
	}
	def, ok := c.connector.lookupTable(sel.table)
	if !ok {
		return nil, &tdbsql.SQLStateError{Code: pgwire.SQLStateUndefinedTable, Message: fmt.Sprintf("relation %q does not exist", sel.table)}
	}

	if sel.forUpdate && c.activeTx != nil && c.activeTx.readOnly {
		return nil, &tdbsql.SQLStateError{
			Code:    pgwire.SQLStateReadOnlySQLTransaction,
			Message: "cannot execute SELECT FOR UPDATE in a read-only transaction",
		}
	}

	var (
		tx         *txn.CoordinatorTx
		autocommit bool
	)
	if sel.hasAsOf {
		tx = c.connector.coord.BeginReadOnlyAt(sel.asOfTS)
		autocommit = true
	} else if c.activeTx != nil {
		tx = c.activeTx.tx
	} else {
		tx = c.connector.coord.Begin(txn.IsolationSerializable)
		autocommit = true
	}
	if autocommit {
		defer func() { _ = tx.Abort(ctx) }()
	}

	outCols := sel.cols
	if len(outCols) == 1 && outCols[0] == "*" {
		outCols = def.Columns
	}

	var matched []map[string]string
	if sel.whereCol != "" && strings.EqualFold(sel.whereCol, def.PKCol) {
		key := sqlRowKey(def.Name, sel.whereVal)
		var (
			raw   []byte
			found bool
			gerr  error
		)
		if sel.forUpdate {
			raw, found, gerr = tx.GetForUpdate(ctx, key)
		} else {
			raw, found, gerr = tx.Get(ctx, key)
		}
		if gerr != nil {
			return nil, mapTxnErrToSQLState(gerr)
		}
		if found {
			var row map[string]string
			if uerr := json.Unmarshal(raw, &row); uerr != nil {
				return nil, uerr
			}
			matched = append(matched, row)
		}
	} else {
		prefix := sqlTablePrefix(def.Name)
		entries, serr := tx.Scan(ctx, prefix, sqlPrefixUpper(prefix))
		if serr != nil {
			return nil, mapTxnErrToSQLState(serr)
		}
		for _, e := range entries {
			var row map[string]string
			if uerr := json.Unmarshal(e.Value, &row); uerr != nil {
				return nil, uerr
			}
			if sel.whereCol != "" && row[strings.ToLower(sel.whereCol)] != sel.whereVal {
				continue
			}
			if sel.forUpdate {
				if _, _, ferr := tx.GetForUpdate(ctx, e.Key); ferr != nil {
					return nil, mapTxnErrToSQLState(ferr)
				}
			}
			matched = append(matched, row)
		}
	}

	rows := make([][]driver.Value, 0, len(matched))
	for _, r := range matched {
		vals := make([]driver.Value, len(outCols))
		for i, col := range outCols {
			vals[i] = r[strings.ToLower(col)]
		}
		rows = append(rows, vals)
	}
	if autocommit {
		if cerr := tx.Commit(ctx); cerr != nil {
			return nil, mapTxnErrToSQLState(cerr)
		}
	}
	return &distributedSQLRows{cols: outCols, rows: rows}, nil
}

func (c *distributedSQLConn) execInTx(ctx context.Context, fn func(tx *txn.CoordinatorTx) (int64, error)) (driver.Result, error) {
	if c.activeTx != nil {
		n, err := fn(c.activeTx.tx)
		if err != nil {
			return nil, mapTxnErrToSQLState(err)
		}
		return driver.RowsAffected(n), nil
	}
	var affected int64
	err := c.connector.coord.RunInTxn(ctx, txn.IsolationSerializable, func(_ context.Context, tx *txn.CoordinatorTx) error {
		n, ferr := fn(tx)
		if ferr != nil {
			return ferr
		}
		affected = n
		return nil
	})
	if err != nil {
		return nil, mapTxnErrToSQLState(err)
	}
	return driver.RowsAffected(affected), nil
}

func (c *distributedSQLConn) execInsert(ctx context.Context, tx *txn.CoordinatorTx, q string, args []driver.NamedValue) (int64, error) {
	table, cols, vals, err := parseInsert(q, args)
	if err != nil {
		return 0, err
	}
	def, ok := c.connector.lookupTable(table)
	if !ok {
		return 0, &tdbsql.SQLStateError{Code: pgwire.SQLStateUndefinedTable, Message: fmt.Sprintf("relation %q does not exist", table)}
	}
	if len(cols) == 0 {
		cols = def.Columns
	}
	if len(cols) != len(vals) {
		return 0, &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "INSERT column/value count mismatch"}
	}
	row := make(map[string]string, len(cols))
	for i, col := range cols {
		row[strings.ToLower(col)] = vals[i]
	}
	pk, ok := row[strings.ToLower(def.PKCol)]
	if !ok || pk == "" {
		return 0, &tdbsql.SQLStateError{Code: pgwire.SQLStateNotNullViolation, Message: "missing primary key value"}
	}
	key := sqlRowKey(def.Name, pk)
	if _, exists, gerr := tx.Get(ctx, key); gerr != nil {
		return 0, gerr
	} else if exists {
		return 0, &tdbsql.SQLStateError{
			Code:    pgwire.SQLStateUniqueViolation,
			Message: fmt.Sprintf("duplicate key value violates unique constraint %q (%s=%s)", def.Name, def.PKCol, pk),
		}
	}
	raw, err := json.Marshal(row)
	if err != nil {
		return 0, err
	}
	if err := tx.Put(key, raw); err != nil {
		return 0, err
	}
	return 1, nil
}

func (c *distributedSQLConn) execUpdate(ctx context.Context, tx *txn.CoordinatorTx, q string, args []driver.NamedValue) (int64, error) {
	table, sets, whereCol, whereVal, err := parseUpdate(q, args)
	if err != nil {
		return 0, err
	}
	def, ok := c.connector.lookupTable(table)
	if !ok {
		return 0, &tdbsql.SQLStateError{Code: pgwire.SQLStateUndefinedTable, Message: fmt.Sprintf("relation %q does not exist", table)}
	}
	if whereCol == "" || !strings.EqualFold(whereCol, def.PKCol) {
		return 0, &tdbsql.SQLStateError{Code: pgwire.SQLStateFeatureNotSupported, Message: "UPDATE requires WHERE <pk> = <val>"}
	}
	oldKey := sqlRowKey(def.Name, whereVal)
	raw, found, err := tx.Get(ctx, oldKey)
	if err != nil {
		return 0, err
	}
	if !found {
		return 0, nil
	}
	var row map[string]string
	if err := json.Unmarshal(raw, &row); err != nil {
		return 0, err
	}
	for k, v := range sets {
		row[strings.ToLower(k)] = v
	}
	pkLower := strings.ToLower(def.PKCol)
	newPK, updatesPK := sets[pkLower]
	if updatesPK && newPK == "" {
		return 0, &tdbsql.SQLStateError{Code: pgwire.SQLStateNotNullViolation, Message: "primary key cannot be empty"}
	}
	updated, err := json.Marshal(row)
	if err != nil {
		return 0, err
	}
	if updatesPK && newPK != whereVal {
		newKey := sqlRowKey(def.Name, newPK)
		if _, dup, gerr := tx.Get(ctx, newKey); gerr != nil {
			return 0, gerr
		} else if dup {
			return 0, &tdbsql.SQLStateError{
				Code:    pgwire.SQLStateUniqueViolation,
				Message: fmt.Sprintf("duplicate key value violates unique constraint %q (%s=%s)", def.Name, def.PKCol, newPK),
			}
		}
		if err := tx.Delete(oldKey); err != nil {
			return 0, err
		}
		if err := tx.Put(newKey, updated); err != nil {
			return 0, err
		}
		return 1, nil
	}
	if err := tx.Put(oldKey, updated); err != nil {
		return 0, err
	}
	return 1, nil
}

func (c *distributedSQLConn) execDelete(ctx context.Context, tx *txn.CoordinatorTx, q string, args []driver.NamedValue) (int64, error) {
	table, whereCol, whereVal, err := parseDelete(q, args)
	if err != nil {
		return 0, err
	}
	def, ok := c.connector.lookupTable(table)
	if !ok {
		return 0, &tdbsql.SQLStateError{Code: pgwire.SQLStateUndefinedTable, Message: fmt.Sprintf("relation %q does not exist", table)}
	}
	if whereCol == "" || !strings.EqualFold(whereCol, def.PKCol) {
		return 0, &tdbsql.SQLStateError{Code: pgwire.SQLStateFeatureNotSupported, Message: "DELETE requires WHERE <pk> = <val>"}
	}
	key := sqlRowKey(def.Name, whereVal)
	if _, exists, gerr := tx.Get(ctx, key); gerr != nil {
		return 0, gerr
	} else if !exists {
		return 0, nil
	}
	if err := tx.Delete(key); err != nil {
		return 0, err
	}
	return 1, nil
}

type distributedSQLStmt struct {
	conn  *distributedSQLConn
	query string
}

func (s *distributedSQLStmt) Close() error  { return nil }
func (s *distributedSQLStmt) NumInput() int { return -1 }
func (s *distributedSQLStmt) Exec(args []driver.Value) (driver.Result, error) {
	return s.conn.ExecContext(context.Background(), s.query, valuesToNamed(args))
}
func (s *distributedSQLStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	return s.conn.ExecContext(ctx, s.query, args)
}
func (s *distributedSQLStmt) Query(args []driver.Value) (driver.Rows, error) {
	return s.conn.QueryContext(context.Background(), s.query, valuesToNamed(args))
}
func (s *distributedSQLStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	return s.conn.QueryContext(ctx, s.query, args)
}

type distributedSQLRows struct {
	cols []string
	rows [][]driver.Value
	idx  int
}

func (r *distributedSQLRows) Columns() []string { return r.cols }
func (r *distributedSQLRows) Close() error      { return nil }
func (r *distributedSQLRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.rows) {
		return io.EOF
	}
	row := r.rows[r.idx]
	r.idx++
	for i := 0; i < len(dest) && i < len(row); i++ {
		dest[i] = row[i]
	}
	return nil
}

// --- Lightweight SQL Helpers & Key Encoding ---

func sqlTablePrefix(table string) []byte {
	return []byte("sql/" + strings.ToLower(strings.TrimSpace(table)) + "/")
}

func sqlRowKey(table, pk string) []byte {
	return []byte("sql/" + strings.ToLower(strings.TrimSpace(table)) + "/" + pk)
}

func sqlPrefixUpper(prefix []byte) []byte {
	out := append([]byte(nil), prefix...)
	for i := len(out) - 1; i >= 0; i-- {
		if out[i] < 0xff {
			out[i]++
			return out[:i+1]
		}
	}
	return nil
}

// resolveSQLValueExpr binds PostgreSQL $N positional parameters strictly as
// data (never rewriting SQL query text) and unquotes SQL scalar literals.
func resolveSQLValueExpr(raw string, args []driver.NamedValue) (string, error) {
	s := strings.TrimSpace(raw)
	if len(s) >= 2 && s[0] == '$' {
		if idx, err := strconv.Atoi(s[1:]); err == nil && idx >= 1 {
			for _, a := range args {
				if a.Ordinal == idx {
					return formatDriverArgValue(a.Value), nil
				}
			}
			if idx <= len(args) {
				return formatDriverArgValue(args[idx-1].Value), nil
			}
			return "", &tdbsql.SQLStateError{
				Code:    pgwire.SQLStateInvalidParameter,
				Message: fmt.Sprintf("missing parameter %s", s),
			}
		}
	}
	return unquoteSQLScalar(s), nil
}

func formatDriverArgValue(v driver.Value) string {
	switch x := v.(type) {
	case nil:
		return ""
	case []byte:
		return string(x)
	default:
		return fmt.Sprint(x)
	}
}

func unquoteSQLScalar(s string) string {
	s = strings.TrimSpace(s)
	if len(s) >= 2 && s[0] == '\'' && s[len(s)-1] == '\'' {
		return strings.ReplaceAll(s[1:len(s)-1], "''", "'")
	}
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		return s[1 : len(s)-1]
	}
	return s
}

func parseCreateTable(q string) (*sqlTableDef, error) {
	openIdx := strings.IndexByte(q, '(')
	closeIdx := strings.LastIndexByte(q, ')')
	if openIdx < 0 || closeIdx <= openIdx {
		return nil, &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "malformed CREATE TABLE"}
	}
	headerFields := strings.Fields(q[:openIdx])
	if len(headerFields) < 3 {
		return nil, &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "missing table name"}
	}
	name := strings.ToLower(unquoteSQLScalar(headerFields[len(headerFields)-1]))
	body := q[openIdx+1 : closeIdx]
	var cols []string
	var pk string
	for _, part := range strings.Split(body, ",") {
		fields := strings.Fields(strings.TrimSpace(part))
		if len(fields) == 0 {
			continue
		}
		colName := strings.ToLower(unquoteSQLScalar(fields[0]))
		cols = append(cols, colName)
		if strings.Contains(strings.ToUpper(part), "PRIMARY KEY") && pk == "" {
			pk = colName
		}
	}
	if len(cols) == 0 {
		return nil, &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "CREATE TABLE requires >= 1 column"}
	}
	if pk == "" {
		pk = cols[0]
	}
	return &sqlTableDef{Name: name, Columns: cols, PKCol: pk}, nil
}

func parseInsert(q string, args []driver.NamedValue) (table string, cols, vals []string, err error) {
	upper := strings.ToUpper(q)
	valIdx := strings.Index(upper, " VALUES")
	if valIdx < 0 {
		return "", nil, nil, &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "INSERT missing VALUES"}
	}
	head := strings.TrimSpace(q[len("INSERT INTO"):valIdx])
	if lp := strings.IndexByte(head, '('); lp >= 0 {
		rp := strings.LastIndexByte(head, ')')
		if rp <= lp {
			return "", nil, nil, &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "malformed INSERT column list"}
		}
		table = strings.ToLower(unquoteSQLScalar(head[:lp]))
		for _, c := range strings.Split(head[lp+1:rp], ",") {
			cols = append(cols, strings.ToLower(unquoteSQLScalar(c)))
		}
	} else {
		table = strings.ToLower(unquoteSQLScalar(head))
	}
	vpart := strings.TrimSpace(q[valIdx+len(" VALUES"):])
	lp, rp := strings.IndexByte(vpart, '('), strings.LastIndexByte(vpart, ')')
	if lp < 0 || rp <= lp {
		return "", nil, nil, &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "malformed INSERT VALUES"}
	}
	for _, v := range splitSQLComma(vpart[lp+1 : rp]) {
		rv, rerr := resolveSQLValueExpr(v, args)
		if rerr != nil {
			return "", nil, nil, rerr
		}
		vals = append(vals, rv)
	}
	return table, cols, vals, nil
}

func parseUpdate(q string, args []driver.NamedValue) (table string, sets map[string]string, whereCol, whereVal string, err error) {
	if len(q) <= len("UPDATE ") {
		return "", nil, "", "", &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "malformed UPDATE statement"}
	}
	upper := strings.ToUpper(q)
	setIdx := strings.Index(upper, " SET ")
	if setIdx < 0 || setIdx <= len("UPDATE ") {
		return "", nil, "", "", &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "UPDATE missing table name or SET clause"}
	}
	table = strings.ToLower(unquoteSQLScalar(q[len("UPDATE "):setIdx]))
	if table == "" {
		return "", nil, "", "", &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "UPDATE missing table name"}
	}
	rest := q[setIdx+len(" SET "):]
	restUpper := strings.ToUpper(rest)
	whereIdx := strings.Index(restUpper, " WHERE ")
	setPart := rest
	if whereIdx >= 0 {
		setPart = rest[:whereIdx]
		var werr error
		whereCol, whereVal, werr = parseSimpleEq(rest[whereIdx+len(" WHERE "):], args)
		if werr != nil {
			return "", nil, "", "", werr
		}
	}
	sets = make(map[string]string)
	for _, assign := range splitSQLComma(setPart) {
		k, v, perr := parseSimpleEq(assign, args)
		if perr != nil {
			return "", nil, "", "", perr
		}
		if k != "" {
			sets[strings.ToLower(k)] = v
		}
	}
	return table, sets, whereCol, whereVal, nil
}

func parseDelete(q string, args []driver.NamedValue) (table, whereCol, whereVal string, err error) {
	rest := strings.TrimSpace(q[len("DELETE FROM"):])
	upper := strings.ToUpper(rest)
	if wIdx := strings.Index(upper, " WHERE "); wIdx >= 0 {
		table = strings.ToLower(unquoteSQLScalar(rest[:wIdx]))
		whereCol, whereVal, err = parseSimpleEq(rest[wIdx+len(" WHERE "):], args)
		if err != nil {
			return "", "", "", err
		}
	} else {
		table = strings.ToLower(unquoteSQLScalar(rest))
	}
	return table, whereCol, whereVal, nil
}

type parsedSelect struct {
	cols      []string
	table     string
	whereCol  string
	whereVal  string
	forUpdate bool
	hasAsOf   bool
	asOfTS    hlc.Timestamp
}

func parseSelectQuery(q string, args []driver.NamedValue) (parsedSelect, error) {
	var out parsedSelect
	work := strings.TrimSpace(q[len("SELECT "):])

	// Strip trailing FOR UPDATE
	if idx := strings.LastIndex(strings.ToUpper(work), " FOR UPDATE"); idx >= 0 && strings.TrimSpace(work[idx+len(" FOR UPDATE"):]) == "" {
		out.forUpdate = true
		work = strings.TrimSpace(work[:idx])
	}

	// Extract AS OF SYSTEM TIME <expr>
	if idx := strings.Index(strings.ToUpper(work), " AS OF SYSTEM TIME "); idx >= 0 {
		after := strings.TrimSpace(work[idx+len(" AS OF SYSTEM TIME "):])
		// Stop before WHERE if AS OF SYSTEM TIME appeared right after FROM <table>
		asOfRaw := after
		tail := ""
		if wIdx := strings.Index(strings.ToUpper(after), " WHERE "); wIdx >= 0 {
			asOfRaw = strings.TrimSpace(after[:wIdx])
			tail = after[wIdx:]
		}
		resolvedAsOf, rerr := resolveSQLValueExpr(asOfRaw, args)
		if rerr != nil {
			return out, rerr
		}
		ts, err := parseAsOfTimestamp(resolvedAsOf)
		if err != nil {
			return out, err
		}
		out.hasAsOf = true
		out.asOfTS = ts
		work = strings.TrimSpace(work[:idx] + tail)
	}

	upper := strings.ToUpper(work)
	fromIdx := strings.Index(upper, " FROM ")
	if fromIdx < 0 {
		val, rerr := resolveSQLValueExpr(work, args)
		if rerr != nil {
			return out, rerr
		}
		out.cols = []string{val}
		return out, nil
	}
	for _, c := range strings.Split(work[:fromIdx], ",") {
		out.cols = append(out.cols, strings.ToLower(unquoteSQLScalar(c)))
	}
	rest := strings.TrimSpace(work[fromIdx+len(" FROM "):])
	if wIdx := strings.Index(strings.ToUpper(rest), " WHERE "); wIdx >= 0 {
		out.table = strings.ToLower(unquoteSQLScalar(rest[:wIdx]))
		var werr error
		out.whereCol, out.whereVal, werr = parseSimpleEq(rest[wIdx+len(" WHERE "):], args)
		if werr != nil {
			return out, werr
		}
	} else {
		out.table = strings.ToLower(unquoteSQLScalar(rest))
	}
	return out, nil
}

func parseAsOfTimestamp(raw string) (hlc.Timestamp, error) {
	s := unquoteSQLScalar(raw)
	if ns, err := strconv.ParseInt(s, 10, 64); err == nil && ns > 0 {
		return hlc.Timestamp{WallTime: ns}, nil
	}
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return hlc.Timestamp{WallTime: t.UnixNano()}, nil
	}
	return hlc.Timestamp{}, &tdbsql.SQLStateError{
		Code:    pgwire.SQLStateInvalidParameter,
		Message: fmt.Sprintf("invalid AS OF SYSTEM TIME timestamp %q", raw),
	}
}

func parseSimpleEq(expr string, args []driver.NamedValue) (string, string, error) {
	eq := strings.IndexByte(expr, '=')
	if eq < 0 {
		return "", "", nil
	}
	val, err := resolveSQLValueExpr(expr[eq+1:], args)
	if err != nil {
		return "", "", err
	}
	return strings.TrimSpace(unquoteSQLScalar(expr[:eq])), val, nil
}

func splitSQLComma(s string) []string {
	var parts []string
	inQuote := false
	start := 0
	for i := 0; i < len(s); i++ {
		if s[i] == '\'' {
			inQuote = !inQuote
		} else if s[i] == ',' && !inQuote {
			parts = append(parts, strings.TrimSpace(s[start:i]))
			start = i + 1
		}
	}
	if start <= len(s) {
		parts = append(parts, strings.TrimSpace(s[start:]))
	}
	return parts
}

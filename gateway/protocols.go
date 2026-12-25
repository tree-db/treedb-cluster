package gateway

import (
	"context"
	"crypto/tls"
	stdsql "database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"

	"treedb.dev/collections"
	mongogateway "treedb.dev/protocol/mongo_gateway"
	"treedb.dev/protocol/nativewire"
	"treedb.dev/protocol/pgwire"
	tdbsql "treedb.dev/sql"

	"github.com/tree-db/treedb-distributed/virtuallog"
)

// ProtocolConfig configures the optional multi-protocol wire listeners mounted
// on a TreeDB cluster node. Any empty listen address leaves that protocol
// disabled (backward-compatible default).
type ProtocolConfig struct {
	NativeAddr      string
	PGAddr          string
	MongoAddr       string
	TLSConfig       *tls.Config
	RouterConfig    RouterConfig
	PGDefaultEngine string
	PGDefaultFormat collections.DocumentFormat
}

// Enabled reports whether at least one wire protocol listener is configured.
func (c ProtocolConfig) Enabled() bool {
	return strings.TrimSpace(c.NativeAddr) != "" ||
		strings.TrimSpace(c.PGAddr) != "" ||
		strings.TrimSpace(c.MongoAddr) != ""
}

// ProtocolServers owns the shared gateway.Router and the active nativewire,
// pgwire, and mongo_gateway protocol listeners on a single cluster node.
type ProtocolServers struct {
	router *Router

	nativeSrv  *nativewire.Server
	nativeLn   net.Listener
	nativeAddr string

	pgSrv     *pgwire.Server
	pgLn      net.Listener
	pgAddr    string
	pgReplDB  *stdsql.DB
	pgLocalDB *tdbsql.Connector

	mongoSrv  *mongogateway.Server
	mongoLn   net.Listener
	mongoAddr string

	serveCtx    context.Context
	serveCancel context.CancelFunc
	wg          sync.WaitGroup

	closeOnce sync.Once
	closeErr  error
}

// StartProtocolServers constructs a unified gateway.Router and starts every
// configured protocol listener (nativewire, pgwire, mongo_gateway). Listeners
// are bound synchronously before returning so bound addresses (including
// ephemeral ":0" ports) are immediately queryable.
func StartProtocolServers(ctx context.Context, provider HostProvider, cfg ProtocolConfig) (*ProtocolServers, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if provider == nil {
		return nil, fmt.Errorf("%w: gateway host provider is nil", virtuallog.ErrInvalidConfig)
	}

	router, err := NewRouter(provider, cfg.RouterConfig)
	if err != nil {
		return nil, err
	}

	serveCtx, serveCancel := context.WithCancel(context.Background())
	ps := &ProtocolServers{
		router:      router,
		serveCtx:    serveCtx,
		serveCancel: serveCancel,
	}

	cleanup := true
	defer func() {
		if cleanup {
			_ = ps.Close(context.Background())
		}
	}()

	mgr := provider.CollectionManager()
	backend := provider.CollectionBackend()
	if cfg.Enabled() && mgr == nil {
		return nil, fmt.Errorf("%w: protocol servers require non-nil CollectionManager", virtuallog.ErrInvalidConfig)
	}

	// 1. NativeWire protocol server
	if addr := strings.TrimSpace(cfg.NativeAddr); addr != "" {
		ln, err := listenProtocol(addr, cfg.TLSConfig)
		if err != nil {
			return nil, fmt.Errorf("gateway: listen nativewire %q: %w", addr, err)
		}
		// nativewire's PreflightClusterRoute currently hard-rejects
		// ClusterRouteShapeQuery (OpenScan) before calling ClusterRouteProvider.
		// Wrap router in clusterSubmitterAdapter so all mutations route through
		// Router.SubmitCommandEntryV1 and all reads coordinate through Router
		// (ClusterReadCoordinator) while Router itself still implements
		// ClusterRouteProvider for route-aware callers.
		srv := nativewire.NewServer(nativewire.ServerOptions{
			Collections:            mgr,
			Backend:                backend,
			ClusterSubmitter:       &clusterSubmitterAdapter{router: router},
			ClusterReadCoordinator: router,
		})
		ps.nativeSrv = srv
		ps.nativeLn = ln
		ps.nativeAddr = ln.Addr().String()
		ps.wg.Add(1)
		go func() {
			defer ps.wg.Done()
			_ = srv.Serve(serveCtx, ln)
		}()
	}

	// 2. PostgreSQL wire v3 (pgwire) server over replicated SQL connector
	if addr := strings.TrimSpace(cfg.PGAddr); addr != "" {
		ln, err := listenProtocol(addr, cfg.TLSConfig)
		if err != nil {
			return nil, fmt.Errorf("gateway: listen pgwire %q: %w", addr, err)
		}
		var sqlOpts []tdbsql.Option
		if cfg.PGDefaultFormat != "" {
			sqlOpts = append(sqlOpts, tdbsql.WithDefaultFormat(cfg.PGDefaultFormat))
		}
		localConn := tdbsql.NewConnector(mgr, sqlOpts...)
		replConn := newReplicatedSQLConnector(router, localConn)
		replDB := stdsql.OpenDB(replConn)

		pgCfg := pgwire.Config{
			DefaultEngine: cfg.PGDefaultEngine,
			DefaultFormat: cfg.PGDefaultFormat,
			DB:            replDB,
		}
		srv := pgwire.New(mgr, pgCfg)
		ps.pgLocalDB = localConn
		ps.pgReplDB = replDB
		ps.pgSrv = srv
		ps.pgLn = ln
		ps.pgAddr = ln.Addr().String()
		ps.wg.Add(1)
		go func() {
			defer ps.wg.Done()
			_ = srv.Serve(ln)
		}()
	}

	// 3. MongoDB wire protocol (mongo_gateway) server
	if addr := strings.TrimSpace(cfg.MongoAddr); addr != "" {
		ln, err := listenProtocol(addr, cfg.TLSConfig)
		if err != nil {
			return nil, fmt.Errorf("gateway: listen mongo_gateway %q: %w", addr, err)
		}
		srv := mongogateway.NewServer()
		srv.Collections = mgr
		srv.DefaultCollectionOptions = collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatBSON,
		}
		// mongo_gateway's preflightClusterFindRoute currently fails closed on
		// _id finds when ClusterRouteProvider is exposed on ClusterSubmitter.
		// Wrap router in clusterSubmitterAdapter so all Mongo writes route
		// through Router.SubmitCommandEntryV1 while local reads remain enabled.
		srv.ClusterSubmitter = &clusterSubmitterAdapter{router: router}
		srv.ClusterCatalogVersion = router.CatalogVersion

		ps.mongoSrv = srv
		ps.mongoLn = ln
		ps.mongoAddr = ln.Addr().String()
		ps.wg.Add(1)
		go func() {
			defer ps.wg.Done()
			_ = srv.Serve(serveCtx, ln)
		}()
	}

	cleanup = false
	return ps, nil
}

func listenProtocol(addr string, tlsCfg *tls.Config) (net.Listener, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	if tlsCfg != nil {
		return tls.NewListener(ln, tlsCfg), nil
	}
	return ln, nil
}

// Router returns the shared gateway.Router backing all mounted protocols.
func (ps *ProtocolServers) Router() *Router {
	if ps == nil {
		return nil
	}
	return ps.router
}

// NativeAddr returns the bound nativewire listen address, or "" if disabled.
func (ps *ProtocolServers) NativeAddr() string {
	if ps == nil {
		return ""
	}
	return ps.nativeAddr
}

// PGAddr returns the bound pgwire listen address, or "" if disabled.
func (ps *ProtocolServers) PGAddr() string {
	if ps == nil {
		return ""
	}
	return ps.pgAddr
}

// MongoAddr returns the bound mongo_gateway listen address, or "" if disabled.
func (ps *ProtocolServers) MongoAddr() string {
	if ps == nil {
		return ""
	}
	return ps.mongoAddr
}

// Close gracefully stops accepting new connections, closes active client
// connections, and drains all protocol server goroutines.
func (ps *ProtocolServers) Close(ctx context.Context) error {
	if ps == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ps.closeOnce.Do(func() {
		if ps.serveCancel != nil {
			ps.serveCancel()
		}
		record := func(err error) {
			if err != nil && !errors.Is(err, net.ErrClosed) && ps.closeErr == nil {
				ps.closeErr = err
			}
		}
		if ps.nativeSrv != nil {
			record(ps.nativeSrv.Close())
		}
		if ps.nativeLn != nil {
			_ = ps.nativeLn.Close()
		}
		if ps.pgSrv != nil {
			record(ps.pgSrv.Close())
		}
		if ps.pgLn != nil {
			_ = ps.pgLn.Close()
		}
		if ps.mongoSrv != nil {
			record(ps.mongoSrv.Close())
		}
		if ps.mongoLn != nil {
			_ = ps.mongoLn.Close()
		}

		done := make(chan struct{})
		go func() {
			ps.wg.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-ctx.Done():
			record(ctx.Err())
		}

		if ps.pgReplDB != nil {
			record(ps.pgReplDB.Close())
		}
		if ps.pgLocalDB != nil {
			record(ps.pgLocalDB.Close())
		}
	})
	return ps.closeErr
}

// clusterSubmitterAdapter exposes ClusterSubmitter, ClusterAdmissionProvider,
// and ClusterSubmitterWithPreCommitV1 to nativewire and mongo_gateway without
// triggering upstream PreflightClusterRoute's hard-coded rejection of
// single-group query/find routes. *Router itself implements ClusterRouteProvider.
type clusterSubmitterAdapter struct {
	router *Router
}

var (
	_ nativewire.ClusterSubmitter                = (*clusterSubmitterAdapter)(nil)
	_ nativewire.ClusterAdmissionProvider        = (*clusterSubmitterAdapter)(nil)
	_ nativewire.ClusterSubmitterWithPreCommitV1 = (*clusterSubmitterAdapter)(nil)
)

func (a *clusterSubmitterAdapter) ClusterAdmissionStatus(ctx context.Context) (nativewire.ClusterAdmissionStatus, error) {
	return a.router.ClusterAdmissionStatus(ctx)
}

func (a *clusterSubmitterAdapter) SubmitCommandEntryV1(ctx context.Context, entry []byte, metadata nativewire.ClusterRequestMetadata) (nativewire.ClusterSubmitResult, error) {
	return a.router.SubmitCommandEntryV1(ctx, entry, metadata)
}

func (a *clusterSubmitterAdapter) SubmitCommandEntryWithPreCommitV1(ctx context.Context, entry []byte, metadata nativewire.ClusterRequestMetadata, preCommit func(context.Context) error) (nativewire.ClusterSubmitResult, error) {
	return a.router.SubmitCommandEntryWithPreCommitV1(ctx, entry, metadata, preCommit)
}

// --- Replicated database/sql/driver for pgwire ---

type replicatedSQLDriver struct{}

func (d *replicatedSQLDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("gateway: use sql.OpenDB with replicatedSQLConnector")
}

type replicatedSQLConnector struct {
	router *Router
	local  *tdbsql.Connector
	seq    atomic.Uint64
}

func newReplicatedSQLConnector(router *Router, local *tdbsql.Connector) *replicatedSQLConnector {
	return &replicatedSQLConnector{
		router: router,
		local:  local,
	}
}

func (c *replicatedSQLConnector) Connect(ctx context.Context) (driver.Conn, error) {
	localConn, err := c.local.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &replicatedSQLConn{
		connector: c,
		local:     localConn,
	}, nil
}

func (c *replicatedSQLConnector) Driver() driver.Driver {
	return &replicatedSQLDriver{}
}

type replicatedSQLConn struct {
	connector *replicatedSQLConnector
	local     driver.Conn
}

var (
	_ driver.Conn               = (*replicatedSQLConn)(nil)
	_ driver.ConnBeginTx        = (*replicatedSQLConn)(nil)
	_ driver.ExecerContext      = (*replicatedSQLConn)(nil)
	_ driver.QueryerContext     = (*replicatedSQLConn)(nil)
	_ driver.Pinger             = (*replicatedSQLConn)(nil)
	_ driver.ConnPrepareContext = (*replicatedSQLConn)(nil)
)

func (c *replicatedSQLConn) Prepare(query string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}

func (c *replicatedSQLConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	return &replicatedSQLStmt{conn: c, query: query}, nil
}

func (c *replicatedSQLConn) Close() error {
	if c.local != nil {
		return c.local.Close()
	}
	return nil
}

func (c *replicatedSQLConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *replicatedSQLConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if opts.ReadOnly {
		if err := c.connector.router.CoordinateSQLRead(ctx); err != nil {
			return nil, err
		}
		if btx, ok := c.local.(driver.ConnBeginTx); ok {
			return btx.BeginTx(ctx, opts)
		}
	}
	// Write / mixed transactions route each DDL/DML statement deterministically
	// through PartitionHost.Propose so follower-connected PG clients replicate
	// cleanly across all nodes.
	return &replicatedSQLTx{}, nil
}

func (c *replicatedSQLConn) Ping(ctx context.Context) error {
	if p, ok := c.local.(driver.Pinger); ok {
		return p.Ping(ctx)
	}
	return nil
}

func (c *replicatedSQLConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if !isMutatingSQL(query) {
		if isReadQuerySQL(query) {
			if err := c.connector.router.CoordinateSQLRead(ctx); err != nil {
				return nil, err
			}
		}
		if execer, ok := c.local.(driver.ExecerContext); ok {
			return execer.ExecContext(ctx, query, args)
		}
		return driver.RowsAffected(0), nil
	}

	encArgs, err := encodeSQLArgs(args)
	if err != nil {
		return nil, err
	}
	idemKey := fmt.Sprintf("pg-%s-%s-%d", c.connector.router.provider.NodeID(), c.connector.router.nonce, c.connector.seq.Add(1))
	res, err := c.connector.router.SubmitSQL(ctx, sqlCommandPayload{
		Query:    query,
		Args:     encArgs,
		WantRows: false,
	}, idemKey)
	if err != nil {
		return nil, err
	}
	return replicatedSQLResult{
		rowsAffected: res.RowsAffected,
		lastInsertID: res.LastInsertID,
	}, nil
}

func (c *replicatedSQLConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if isMutatingSQL(query) {
		encArgs, err := encodeSQLArgs(args)
		if err != nil {
			return nil, err
		}
		idemKey := fmt.Sprintf("pgq-%s-%s-%d", c.connector.router.provider.NodeID(), c.connector.router.nonce, c.connector.seq.Add(1))
		res, err := c.connector.router.SubmitSQL(ctx, sqlCommandPayload{
			Query:    query,
			Args:     encArgs,
			WantRows: true,
		}, idemKey)
		if err != nil {
			return nil, err
		}
		return &replicatedSQLRows{
			cols: res.Columns,
			rows: res.Rows,
		}, nil
	}

	if isReadQuerySQL(query) {
		if err := c.connector.router.CoordinateSQLRead(ctx); err != nil {
			return nil, err
		}
	}
	if qer, ok := c.local.(driver.QueryerContext); ok {
		return qer.QueryContext(ctx, query, args)
	}
	return nil, driver.ErrSkip
}

type replicatedSQLTx struct{}

func (t *replicatedSQLTx) Commit() error   { return nil }
func (t *replicatedSQLTx) Rollback() error { return nil }

type replicatedSQLStmt struct {
	conn  *replicatedSQLConn
	query string
}

func (s *replicatedSQLStmt) Close() error  { return nil }
func (s *replicatedSQLStmt) NumInput() int { return -1 }

func (s *replicatedSQLStmt) Exec(args []driver.Value) (driver.Result, error) {
	return s.ExecContext(context.Background(), valuesToNamed(args))
}

func (s *replicatedSQLStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	return s.conn.ExecContext(ctx, s.query, args)
}

func (s *replicatedSQLStmt) Query(args []driver.Value) (driver.Rows, error) {
	return s.QueryContext(context.Background(), valuesToNamed(args))
}

func (s *replicatedSQLStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	return s.conn.QueryContext(ctx, s.query, args)
}

func valuesToNamed(vals []driver.Value) []driver.NamedValue {
	if len(vals) == 0 {
		return nil
	}
	out := make([]driver.NamedValue, len(vals))
	for i, v := range vals {
		out[i] = driver.NamedValue{Ordinal: i + 1, Value: v}
	}
	return out
}

type replicatedSQLResult struct {
	rowsAffected int64
	lastInsertID int64
}

func (r replicatedSQLResult) LastInsertId() (int64, error) { return r.lastInsertID, nil }
func (r replicatedSQLResult) RowsAffected() (int64, error) { return r.rowsAffected, nil }

type replicatedSQLRows struct {
	cols []string
	rows [][]sqlEncodedArg
	idx  int
}

func (r *replicatedSQLRows) Columns() []string { return r.cols }
func (r *replicatedSQLRows) Close() error      { return nil }

func (r *replicatedSQLRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.rows) {
		return io.EOF
	}
	row := r.rows[r.idx]
	r.idx++
	for i := 0; i < len(dest) && i < len(row); i++ {
		dest[i] = row[i].decode()
	}
	return nil
}

// leadingSQLKeyword strips leading whitespace and SQL comments (-- and /* */)
// and returns the first uppercase identifier token.
func leadingSQLKeyword(query string) string {
	s := query
	for {
		s = strings.TrimSpace(s)
		switch {
		case strings.HasPrefix(s, "--"):
			if nl := strings.IndexByte(s, '\n'); nl >= 0 {
				s = s[nl+1:]
				continue
			}
			return ""
		case strings.HasPrefix(s, "/*"):
			if end := strings.Index(s[2:], "*/"); end >= 0 {
				s = s[end+4:]
				continue
			}
			return ""
		}
		break
	}
	if s == "" {
		return ""
	}
	end := 0
	for end < len(s) {
		ch := s[end]
		if (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '_' {
			end++
			continue
		}
		break
	}
	return strings.ToUpper(s[:end])
}

func isReadQuerySQL(query string) bool {
	switch leadingSQLKeyword(query) {
	case "SELECT", "TABLE", "VALUES", "SHOW", "EXPLAIN", "WITH":
		return true
	default:
		return false
	}
}

func isMutatingSQL(query string) bool {
	kw := leadingSQLKeyword(query)
	switch kw {
	case "", "SELECT", "SHOW", "EXPLAIN", "VALUES", "TABLE",
		"SET", "RESET", "DEALLOCATE", "DISCARD",
		"BEGIN", "START", "COMMIT", "END", "ROLLBACK", "ABORT",
		"SAVEPOINT", "RELEASE", "PREPARE", "DECLARE", "FETCH", "CLOSE",
		"LISTEN", "UNLISTEN":
		return false
	case "WITH":
		upper := strings.ToUpper(query)
		return strings.Contains(upper, " INSERT ") ||
			strings.Contains(upper, " UPDATE ") ||
			strings.Contains(upper, " DELETE ")
	default:
		return true
	}
}

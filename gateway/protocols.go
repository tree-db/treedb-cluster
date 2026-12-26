package gateway

import (
	"context"
	"crypto/tls"
	stdsql "database/sql"
	"database/sql/driver"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"treedb.dev/collections"
	mongogateway "treedb.dev/protocol/mongo_gateway"
	"treedb.dev/protocol/mongo_gateway/wire"
	"treedb.dev/protocol/nativewire"
	"treedb.dev/protocol/pgwire"
	tdbsql "treedb.dev/sql"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

const (
	pgSSLRequestCode          uint32 = 80877103 // PostgreSQL v3 SSLRequest magic (1234.5679)
	pgSSLHandshakeTimeout            = 10 * time.Second
	maxMongoBarrierFrameBytes        = 48 << 20 // 48 MiB MongoDB maxMessageSizeBytes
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
	// BranchManager is an optional caller-supplied PITRBranchManager that
	// enables zero-copy SQL CLONE DATABASE statements over pgwire on both
	// StartProtocolServers and StartRangeProtocolServers. Standalone treedb-node
	// wiring is opt-in (see #198); leaving this nil preserves the zero-S3
	// bare-metal default failing closed with SQLSTATE 0A000.
	BranchManager *controlplane.PITRBranchManager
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

	// 1. NativeWire protocol server (TLS 1.3 when cfg.TLSConfig != nil)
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

	// 2. PostgreSQL wire v3 (pgwire) server over replicated SQL connector.
	//    When cfg.TLSConfig != nil, wraps the TCP listener in PostgreSQL v3
	//    SSLRequest (80877103) STARTTLS negotiation rather than raw TLS so
	//    standard pgx/libpq TLS clients negotiate cleanly.
	if addr := strings.TrimSpace(cfg.PGAddr); addr != "" {
		rawLn, err := net.Listen("tcp", addr)
		if err != nil {
			return nil, fmt.Errorf("gateway: listen pgwire %q: %w", addr, err)
		}
		var ln net.Listener = rawLn
		if cfg.TLSConfig != nil {
			ln = &pgSSLListener{Listener: rawLn, tlsCfg: cfg.TLSConfig}
		}

		var sqlOpts []tdbsql.Option
		if cfg.PGDefaultFormat != "" {
			sqlOpts = append(sqlOpts, tdbsql.WithDefaultFormat(cfg.PGDefaultFormat))
		}
		localConn := tdbsql.NewConnector(mgr, sqlOpts...)
		replConn := newReplicatedSQLConnector(router, localConn, cfg.BranchManager)
		replDB := stdsql.OpenDB(replConn)

		pgCfg := pgwire.Config{
			DefaultEngine: cfg.PGDefaultEngine,
			DefaultFormat: cfg.PGDefaultFormat,
			DB:            replDB,
		}
		// Pass nil for mgr so pgwire's direct CollectionManager COPY bypass
		// fails closed with SQLStateFeatureNotSupported (0A000) instead of
		// performing un-replicated Follower-local writes.
		srv := pgwire.New(nil, pgCfg)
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

	// 3. MongoDB wire protocol (mongo_gateway) server (TLS 1.3 when
	//    cfg.TLSConfig != nil) with pre-read PartitionHost.Read barrier on
	//    read commands so followers immediately reflect committed primary writes.
	if addr := strings.TrimSpace(cfg.MongoAddr); addr != "" {
		ln, err := listenProtocol(addr, cfg.TLSConfig)
		if err != nil {
			return nil, fmt.Errorf("gateway: listen mongo_gateway %q: %w", addr, err)
		}
		barrierLn := &mongoReadBarrierListener{
			Listener: ln,
			ctx:      serveCtx,
			router:   router,
		}
		srv := mongogateway.NewServer()
		srv.Collections = mgr
		srv.DefaultCollectionOptions = collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatBSON,
		}
		// mongo_gateway's preflightClusterFindRoute currently fails closed on
		// _id finds when ClusterRouteProvider is exposed on ClusterSubmitter.
		// Wrap router in clusterSubmitterAdapter so all Mongo writes route
		// through Router.SubmitCommandEntryV1 while barriered reads remain enabled.
		srv.ClusterSubmitter = &clusterSubmitterAdapter{router: router}
		srv.ClusterCatalogVersion = router.CatalogVersion

		ps.mongoSrv = srv
		ps.mongoLn = barrierLn
		ps.mongoAddr = barrierLn.Addr().String()
		ps.wg.Add(1)
		go func() {
			defer ps.wg.Done()
			_ = srv.Serve(serveCtx, barrierLn)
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

// --- PostgreSQL v3 SSLRequest (80877103) STARTTLS Listener ---

type pgSSLListener struct {
	net.Listener
	tlsCfg *tls.Config
}

func (l *pgSSLListener) Accept() (net.Conn, error) {
	raw, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &pgSSLConn{
		raw:    raw,
		tlsCfg: l.tlsCfg,
	}, nil
}

type pgSSLConn struct {
	raw        net.Conn
	tlsCfg     *tls.Config
	negMu      sync.Mutex
	negotiated bool
	negErr     error
	tlsConn    atomic.Pointer[tls.Conn]
}

func (c *pgSSLConn) ensureTLS() (*tls.Conn, error) {
	if tc := c.tlsConn.Load(); tc != nil {
		return tc, nil
	}
	c.negMu.Lock()
	defer c.negMu.Unlock()
	if c.negotiated {
		return c.tlsConn.Load(), c.negErr
	}
	c.negotiated = true

	_ = c.raw.SetDeadline(time.Now().Add(pgSSLHandshakeTimeout))
	var hdr [8]byte
	if _, err := io.ReadFull(c.raw, hdr[:]); err != nil {
		_ = c.raw.Close()
		c.negErr = err
		return nil, err
	}
	msgLen := binary.BigEndian.Uint32(hdr[0:4])
	code := binary.BigEndian.Uint32(hdr[4:8])
	if msgLen != 8 || code != pgSSLRequestCode {
		// Fail closed: reject plaintext startup messages when TLS is enabled.
		_, _ = c.raw.Write([]byte{'N'})
		_ = c.raw.Close()
		c.negErr = errors.New("pgwire: TLS is required (expected PostgreSQL SSLRequest 80877103)")
		return nil, c.negErr
	}
	if _, err := c.raw.Write([]byte{'S'}); err != nil {
		_ = c.raw.Close()
		c.negErr = err
		return nil, err
	}
	tc := tls.Server(c.raw, c.tlsCfg.Clone())
	if err := tc.Handshake(); err != nil {
		_ = tc.Close()
		c.negErr = err
		return nil, err
	}
	_ = tc.SetDeadline(time.Time{})
	c.tlsConn.Store(tc)
	return tc, nil
}

func (c *pgSSLConn) Read(b []byte) (int, error) {
	tc, err := c.ensureTLS()
	if err != nil {
		return 0, err
	}
	return tc.Read(b)
}

func (c *pgSSLConn) Write(b []byte) (int, error) {
	tc, err := c.ensureTLS()
	if err != nil {
		return 0, err
	}
	return tc.Write(b)
}

// Close never acquires negMu so server shutdown immediately closes the raw
// socket and unblocks any goroutine stalled before SSLRequest or mid-handshake.
func (c *pgSSLConn) Close() error {
	if tc := c.tlsConn.Load(); tc != nil {
		return tc.Close()
	}
	return c.raw.Close()
}

func (c *pgSSLConn) LocalAddr() net.Addr  { return c.raw.LocalAddr() }
func (c *pgSSLConn) RemoteAddr() net.Addr { return c.raw.RemoteAddr() }

func (c *pgSSLConn) SetDeadline(t time.Time) error {
	if tc := c.tlsConn.Load(); tc != nil {
		return tc.SetDeadline(t)
	}
	return c.raw.SetDeadline(t)
}

func (c *pgSSLConn) SetReadDeadline(t time.Time) error {
	if tc := c.tlsConn.Load(); tc != nil {
		return tc.SetReadDeadline(t)
	}
	return c.raw.SetReadDeadline(t)
}

func (c *pgSSLConn) SetWriteDeadline(t time.Time) error {
	if tc := c.tlsConn.Load(); tc != nil {
		return tc.SetWriteDeadline(t)
	}
	return c.raw.SetWriteDeadline(t)
}

// --- MongoDB Wire Pre-Read PartitionHost.Read Barrier Listener ---

type mongoReadBarrierListener struct {
	net.Listener
	ctx    context.Context
	router *Router
}

func (l *mongoReadBarrierListener) Accept() (net.Conn, error) {
	raw, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &mongoReadBarrierConn{
		Conn:   raw,
		ctx:    l.ctx,
		router: l.router,
	}, nil
}

type mongoReadBarrierConn struct {
	net.Conn
	ctx     context.Context
	router  *Router
	buf     []byte
	pending []byte
}

func (c *mongoReadBarrierConn) Read(p []byte) (int, error) {
	if len(c.pending) == 0 {
		var hdr [wire.HeaderLen]byte
		if _, err := io.ReadFull(c.Conn, hdr[:]); err != nil {
			return 0, err
		}
		msgLen := int(int32(binary.LittleEndian.Uint32(hdr[0:4])))
		opCode := wire.OpCode(int32(binary.LittleEndian.Uint32(hdr[12:16])))
		if msgLen < wire.HeaderLen || msgLen > maxMongoBarrierFrameBytes {
			// Deliver raw header untouched so mongo_gateway surfaces its normal
			// malformed/oversize wire error.
			c.buf = append(c.buf[:0], hdr[:]...)
			c.pending = c.buf
		} else {
			if cap(c.buf) < msgLen {
				c.buf = make([]byte, msgLen)
			} else {
				c.buf = c.buf[:msgLen]
			}
			copy(c.buf[:wire.HeaderLen], hdr[:])
			if msgLen > wire.HeaderLen {
				if _, err := io.ReadFull(c.Conn, c.buf[wire.HeaderLen:]); err != nil {
					return 0, err
				}
			}
			if mongoMessageNeedsReadBarrier(opCode, c.buf[wire.HeaderLen:]) {
				timeout := c.router.cfg.ForwardTimeout
				if timeout <= 0 {
					timeout = defaultForwardTimeout
				}
				bCtx, bCancel := context.WithTimeout(c.ctx, timeout)
				err := c.router.CoordinateSQLRead(bCtx)
				bCancel()
				if err != nil {
					return 0, err
				}
			}
			c.pending = c.buf
		}
	}
	n := copy(p, c.pending)
	c.pending = c.pending[n:]
	return n, nil
}

func mongoMessageNeedsReadBarrier(opCode wire.OpCode, body []byte) bool {
	switch opCode {
	case wire.OpMsg:
		msg, err := wire.ParseMsg(body)
		if err != nil || len(msg.Body) < 5 {
			return false
		}
		elem, err := bson.Raw(msg.Body).IndexErr(0)
		if err != nil {
			return false
		}
		return isMongoReadCommand(elem.Key())
	case wire.OpCompressed:
		// Conservatively barrier compressed frames since the inner command is opaque.
		return true
	case wire.OpQuery:
		return true
	default:
		return false
	}
}

func isMongoReadCommand(name string) bool {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "find", "count", "distinct", "aggregate", "listcollections",
		"listdatabases", "listindexes", "getmore", "collstats", "dbstats", "explain":
		return true
	default:
		return false
	}
}

// --- Replicated database/sql/driver for pgwire ---

type replicatedSQLDriver struct{}

func (d *replicatedSQLDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("gateway: use sql.OpenDB with replicatedSQLConnector")
}

type replicatedSQLConnector struct {
	router    *Router
	local     *tdbsql.Connector
	branchMgr *controlplane.PITRBranchManager
	seq       atomic.Uint64
}

func newReplicatedSQLConnector(router *Router, local *tdbsql.Connector, branchMgr *controlplane.PITRBranchManager) *replicatedSQLConnector {
	return &replicatedSQLConnector{
		router:    router,
		local:     local,
		branchMgr: branchMgr,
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
	connector    *replicatedSQLConnector
	local        driver.Conn
	inReadOnlyTx bool
}

type readOnlySQLTx struct {
	conn  *replicatedSQLConn
	inner driver.Tx
}

func (t *readOnlySQLTx) Commit() error {
	t.conn.inReadOnlyTx = false
	if t.inner != nil {
		return t.inner.Commit()
	}
	return nil
}

func (t *readOnlySQLTx) Rollback() error {
	t.conn.inReadOnlyTx = false
	if t.inner != nil {
		return t.inner.Rollback()
	}
	return nil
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
	c.inReadOnlyTx = false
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
			tx, err := btx.BeginTx(ctx, opts)
			if err != nil {
				return nil, err
			}
			c.inReadOnlyTx = true
			return &readOnlySQLTx{conn: c, inner: tx}, nil
		}
		return nil, fmt.Errorf("read-only transaction: %w", tdbsql.ErrTransactionsUnsupported)
	}
	// Fail closed on read-write explicit transactions until distributed
	// multi-statement transaction replication lands (M4-3); never accept
	// BEGIN and silently leave mutations committed on ROLLBACK.
	return nil, fmt.Errorf("distributed read-write transactions require autocommit or BEGIN READ ONLY: %w", tdbsql.ErrTransactionsUnsupported)
}

func (c *replicatedSQLConn) Ping(ctx context.Context) error {
	if p, ok := c.local.(driver.Pinger); ok {
		return p.Ping(ctx)
	}
	return nil
}

func (c *replicatedSQLConn) execCloneDatabaseDDL(ctx context.Context, query string, args []driver.NamedValue) error {
	if c.inReadOnlyTx {
		return tdbsql.ErrReadOnlyTransaction
	}
	if len(args) > 0 {
		return &tdbsql.SQLStateError{
			Code:    pgwire.SQLStateFeatureNotSupported,
			Message: "parameterized CLONE DATABASE DDL is not supported",
		}
	}
	_, err := ExecuteCloneDatabaseDDL(ctx, c.connector.branchMgr, query, time.Now().UTC())
	return err
}

func (c *replicatedSQLConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if IsCloneDatabaseDDL(query) {
		if err := c.execCloneDatabaseDDL(ctx, query, args); err != nil {
			return nil, err
		}
		return replicatedSQLResult{rowsAffected: 0}, nil
	}
	if !IsMutatingSQL(query) {
		if isReadQuerySQL(query) {
			var res driver.Result
			err := c.connector.router.WithSQLReadBarrier(ctx, func() error {
				execer, ok := c.local.(driver.ExecerContext)
				if !ok {
					res = driver.RowsAffected(0)
					return nil
				}
				var eerr error
				res, eerr = execer.ExecContext(ctx, query, args)
				return eerr
			})
			return res, err
		}
		if execer, ok := c.local.(driver.ExecerContext); ok {
			return execer.ExecContext(ctx, query, args)
		}
		return driver.RowsAffected(0), nil
	}
	if c.inReadOnlyTx {
		return nil, tdbsql.ErrReadOnlyTransaction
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
	if IsCloneDatabaseDDL(query) {
		if err := c.execCloneDatabaseDDL(ctx, query, args); err != nil {
			return nil, err
		}
		return &replicatedSQLRows{}, nil
	}
	if IsMutatingSQL(query) {
		if c.inReadOnlyTx {
			return nil, tdbsql.ErrReadOnlyTransaction
		}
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
		var mat *replicatedSQLRows
		err := c.connector.router.WithSQLReadBarrier(ctx, func() error {
			qer, ok := c.local.(driver.QueryerContext)
			if !ok {
				return driver.ErrSkip
			}
			rows, qerr := qer.QueryContext(ctx, query, args)
			if qerr != nil {
				return qerr
			}
			defer func() { _ = rows.Close() }()
			cols := append([]string(nil), rows.Columns()...)
			var collected [][]sqlEncodedArg
			dest := make([]driver.Value, len(cols))
			for {
				if nerr := rows.Next(dest); nerr != nil {
					if errors.Is(nerr, io.EOF) {
						break
					}
					return nerr
				}
				encRow := make([]sqlEncodedArg, len(cols))
				for i, v := range dest {
					ea, _ := encodeSQLValue(v)
					encRow[i] = ea
				}
				collected = append(collected, encRow)
			}
			mat = &replicatedSQLRows{
				cols: cols,
				rows: collected,
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		return mat, nil
	}

	if qer, ok := c.local.(driver.QueryerContext); ok {
		return qer.QueryContext(ctx, query, args)
	}
	return nil, driver.ErrSkip
}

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

// tokenizeSQLKeywords lexes unquoted SQL identifier/keyword tokens in uppercase
// while accurately skipping single-quoted literals ('...'), PostgreSQL E'...'
// backslash-escape strings, double-quoted identifiers ("..."), dollar-quoted
// strings ($tag$...$tag$), line comments (-- ...), and nested block comments
// (/* ... */). Returns unterminated=true if EOF is reached inside any string,
// quoted identifier, dollar-quoted literal, or block comment.
func tokenizeSQLKeywords(query string) (tokens []string, unterminated bool) {
	n := len(query)
	i := 0
	for i < n {
		ch := query[i]
		// Skip whitespace.
		if ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r' || ch == '\f' || ch == '\v' {
			i++
			continue
		}
		// Skip line comment: -- ... \n
		if ch == '-' && i+1 < n && query[i+1] == '-' {
			i += 2
			for i < n && query[i] != '\n' {
				i++
			}
			continue
		}
		// Skip nested block comment: /* ... */
		if ch == '/' && i+1 < n && query[i+1] == '*' {
			depth := 1
			i += 2
			for i < n && depth > 0 {
				if query[i] == '/' && i+1 < n && query[i+1] == '*' {
					depth++
					i += 2
				} else if query[i] == '*' && i+1 < n && query[i+1] == '/' {
					depth--
					i += 2
				} else {
					i++
				}
			}
			if depth > 0 {
				return tokens, true
			}
			continue
		}
		// Skip PostgreSQL escape string literal: E'...' / e'...' (handling \' / \\ and '')
		if (ch == 'E' || ch == 'e') && i+1 < n && query[i+1] == '\'' {
			i += 2
			closed := false
			for i < n {
				if query[i] == '\\' {
					if i+1 >= n {
						return tokens, true
					}
					i += 2
					continue
				}
				if query[i] == '\'' {
					if i+1 < n && query[i+1] == '\'' {
						i += 2
						continue
					}
					i++
					closed = true
					break
				}
				i++
			}
			if !closed {
				return tokens, true
			}
			continue
		}
		// Skip standard single-quoted string literal (handling '' escapes).
		if ch == '\'' {
			i++
			closed := false
			for i < n {
				if query[i] == '\'' {
					if i+1 < n && query[i+1] == '\'' {
						i += 2
						continue
					}
					i++
					closed = true
					break
				}
				i++
			}
			if !closed {
				return tokens, true
			}
			continue
		}
		// Skip double-quoted identifier (handling "" escapes).
		if ch == '"' {
			i++
			closed := false
			for i < n {
				if query[i] == '"' {
					if i+1 < n && query[i+1] == '"' {
						i += 2
						continue
					}
					i++
					closed = true
					break
				}
				i++
			}
			if !closed {
				return tokens, true
			}
			continue
		}
		// Skip dollar-quoted string: $tag$...$tag$
		if ch == '$' {
			endTag := i + 1
			for endTag < n && isSQLIdentPart(query[endTag]) {
				endTag++
			}
			if endTag < n && query[endTag] == '$' {
				tag := query[i : endTag+1]
				i = endTag + 1
				if closeIdx := strings.Index(query[i:], tag); closeIdx >= 0 {
					i += closeIdx + len(tag)
				} else {
					return tokens, true
				}
				continue
			}
			i++
			continue
		}
		// Scan unquoted identifier/keyword.
		if isSQLIdentStart(ch) {
			start := i
			i++
			for i < n && isSQLIdentPart(query[i]) {
				i++
			}
			tokens = append(tokens, strings.ToUpper(query[start:i]))
			continue
		}
		i++
	}
	return tokens, false
}

func isSQLIdentStart(ch byte) bool {
	return (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || ch == '_'
}

func isSQLIdentPart(ch byte) bool {
	return isSQLIdentStart(ch) || (ch >= '0' && ch <= '9')
}

// IsMutatingSQL classifies query using a proper SQL token lexer. It fails
// closed (returns true) for any unterminated literal/comment, any statement
// containing DML/DDL tokens (including writable CTEs like
// `WITH d AS (DELETE FROM t RETURNING *) SELECT * FROM d`,
// `WITH x AS (SELECT E'\” AS a), y AS (DELETE FROM t RETURNING *) SELECT * FROM y`,
// `WITH x AS (SELECT 1)\nINSERT INTO ...`, `EXPLAIN ANALYZE ...`), or any
// unknown leading keyword not in the explicit read-only / session-control
// allowlist.
func IsMutatingSQL(query string) bool {
	tokens, unterminated := tokenizeSQLKeywords(query)
	if unterminated {
		return true
	}
	if len(tokens) == 0 {
		return false
	}
	lead := tokens[0]

	// Check every unquoted keyword token for any DML, DDL, or side-effecting
	// operation (e.g. writable CTEs, EXPLAIN ANALYZE, PREPARE ... AS INSERT).
	for _, tok := range tokens {
		switch tok {
		case "INSERT", "UPDATE", "DELETE", "CREATE", "DROP", "ALTER",
			"TRUNCATE", "REPLACE", "MERGE", "UPSERT", "COPY",
			"GRANT", "REVOKE", "VACUUM", "ANALYZE", "REINDEX",
			"CLUSTER", "COMMENT", "REFRESH", "LOCK", "CALL", "DO", "EXECUTE":
			return true
		}
	}

	// Explicit read-only and session/transaction-control allowlist. Any unknown
	// leading keyword fails closed as mutating.
	switch lead {
	case "SELECT", "SHOW", "EXPLAIN", "VALUES", "TABLE", "WITH",
		"SET", "RESET", "DEALLOCATE", "DISCARD",
		"BEGIN", "START", "COMMIT", "END", "ROLLBACK", "ABORT",
		"SAVEPOINT", "RELEASE", "CLOSE", "LISTEN", "UNLISTEN":
		return false
	default:
		return true
	}
}

func isReadQuerySQL(query string) bool {
	tokens, unterminated := tokenizeSQLKeywords(query)
	if unterminated || len(tokens) == 0 {
		return false
	}
	switch tokens[0] {
	case "SELECT", "TABLE", "VALUES", "SHOW", "EXPLAIN", "WITH":
		return true
	default:
		return false
	}
}

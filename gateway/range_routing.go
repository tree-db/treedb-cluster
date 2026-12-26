package gateway

import (
	"context"
	stdsql "database/sql"
	"database/sql/driver"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	treedb "treedb.dev"
	"treedb.dev/collections"
	mongogateway "treedb.dev/protocol/mongo_gateway"
	"treedb.dev/protocol/mongo_gateway/wire"
	"treedb.dev/protocol/nativewire"
	"treedb.dev/protocol/pgwire"
	"treedb.dev/replication"
	tdbsql "treedb.dev/sql"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/rangedir"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

const defaultMaxRangeEpochRetries = 12

// RangeRouterConfig configures a multi-range RangeRouter integrating
// rangedir.RangeCache with transparent 1-hop retry on RangeEpochMismatchError
// across live splits and merges for KV, nativewire, pgwire, and mongo_gateway.
type RangeRouterConfig struct {
	Cache           *rangedir.RangeCache
	Provider        HostProvider
	BaseRouter      *Router
	RouterConfig    RouterConfig
	MaxEpochRetries int
	KeyExtractor    func(entry []byte, meta nativewire.ClusterRequestMetadata) []byte
	SQLKeyExtractor func(query string, args []driver.NamedValue) []byte
	World           *dst.World
}

// RangeRouter routes single-key and single-range protocol operations through
// rangedir.RangeCache (O(log R) lock-free lookup) with automatic 1-hop healing
// and retry on *virtuallog.RangeEpochMismatchError or
// *rangedir.RangeEpochMismatchError across live splits and merges.
type RangeRouter struct {
	cache           *rangedir.RangeCache
	provider        HostProvider
	base            *Router
	world           *dst.World
	maxEpochRetries int
	keyExtractor    func(entry []byte, meta nativewire.ClusterRequestMetadata) []byte
	sqlKeyExtractor func(query string, args []driver.NamedValue) []byte
	sqlSeq          atomic.Uint64
}

var (
	_ nativewire.ClusterSubmitter                = (*RangeRouter)(nil)
	_ nativewire.ClusterAdmissionProvider        = (*RangeRouter)(nil)
	_ nativewire.ClusterSubmitterWithPreCommitV1 = (*RangeRouter)(nil)
	_ nativewire.ClusterRouteProvider            = (*RangeRouter)(nil)
	_ nativewire.ClusterReadCoordinator          = (*RangeRouter)(nil)
)

// NewRangeRouter constructs a RangeRouter over cfg.
func NewRangeRouter(cfg RangeRouterConfig) (*RangeRouter, error) {
	if cfg.Cache == nil {
		return nil, fmt.Errorf("%w: RangeRouter requires non-nil RangeCache", virtuallog.ErrInvalidConfig)
	}
	if cfg.Provider == nil {
		return nil, fmt.Errorf("%w: RangeRouter requires non-nil HostProvider", virtuallog.ErrInvalidConfig)
	}
	base := cfg.BaseRouter
	if base == nil {
		routerCfg := cfg.RouterConfig
		if routerCfg.World == nil && cfg.World != nil {
			routerCfg.World = cfg.World
		}
		var err error
		base, err = NewRouter(cfg.Provider, routerCfg)
		if err != nil {
			return nil, err
		}
	}
	world := cfg.World
	if world == nil && base != nil {
		world = base.world
	}
	retries := cfg.MaxEpochRetries
	if retries <= 0 {
		retries = defaultMaxRangeEpochRetries
	}
	return &RangeRouter{
		cache:           cfg.Cache,
		provider:        cfg.Provider,
		base:            base,
		world:           dst.Or(world),
		maxEpochRetries: retries,
		keyExtractor:    cfg.KeyExtractor,
		sqlKeyExtractor: cfg.SQLKeyExtractor,
	}, nil
}

// Cache returns the underlying lock-free RangeCache.
func (rr *RangeRouter) Cache() *rangedir.RangeCache { return rr.cache }

// BaseRouter returns the underlying gateway.Router.
func (rr *RangeRouter) BaseRouter() *Router { return rr.base }

// RouteKey resolves the RangeDescriptor covering key via lock-free RangeCache.
func (rr *RangeRouter) RouteKey(ctx context.Context, key []byte) (rangedir.RangeDescriptor, error) {
	return rr.cache.Resolve(ctx, key)
}

// RouteSpan returns the contiguous cached RangeDescriptors covering [start, end),
// refreshing RangeCache on any gap.
func (rr *RangeRouter) RouteSpan(ctx context.Context, start, end []byte) ([]rangedir.RangeDescriptor, error) {
	if descs, complete := rr.cache.LookupSpan(start, end); complete {
		return descs, nil
	}
	if err := rr.cache.Refresh(ctx); err != nil {
		return nil, err
	}
	descs, complete := rr.cache.LookupSpan(start, end)
	if !complete {
		return nil, fmt.Errorf("%w: incomplete range span [%x, %x)", rangedir.ErrRangeNotFound, start, end)
	}
	return descs, nil
}

// ApplyMismatchError heals RangeCache in-memory from either a
// *virtuallog.RangeEpochMismatchError (carrying {Left, Right} or {Merged}) or a
// *rangedir.RangeEpochMismatchError. Returns true if err was a range epoch
// mismatch error.
func (rr *RangeRouter) ApplyMismatchError(stale rangedir.RangeDescriptor, err error) bool {
	var rdErr *rangedir.RangeEpochMismatchError
	if errors.As(err, &rdErr) {
		rr.cache.EvictAndApplyHint(stale, rdErr.Actual)
		return true
	}
	var vlErr *virtuallog.RangeEpochMismatchError
	if !errors.As(err, &vlErr) {
		return false
	}

	toDesc := func(d virtuallog.RangeBoundsDescriptor) (rangedir.RangeDescriptor, bool) {
		if d.RangeID == 0 || d.RangeEpoch == 0 {
			return rangedir.RangeDescriptor{}, false
		}
		cp := stale.Clone()
		cp.RangeID = rangedir.RangeID(d.RangeID)
		cp.StartKey = append([]byte(nil), d.Bounds.StartKey...)
		cp.EndKey = append([]byte(nil), d.Bounds.EndKey...)
		cp.RangeEpoch = d.RangeEpoch
		return cp, true
	}

	if vlErr.Merged != nil {
		if md, ok := toDesc(*vlErr.Merged); ok {
			rr.cache.EvictAndApplyHint(stale, md)
			return true
		}
	}
	if ld, ok := toDesc(vlErr.Left); ok {
		rr.cache.EvictAndApplyHint(stale, ld)
	}
	if vlErr.Right != nil {
		if rd, ok := toDesc(*vlErr.Right); ok {
			rr.cache.ApplyHint(rd)
		}
	}
	return true
}

func (rr *RangeRouter) isLocalPrimaryExpected(desc rangedir.RangeDescriptor) bool {
	localRaftID := rr.provider.RaftNodeID()
	if localRaftID == 0 {
		return false
	}
	return desc.LeaseholderNodeID == localRaftID || slices.Contains(desc.Voters, localRaftID)
}

func (rr *RangeRouter) waitForLocalHost(ctx context.Context, partID string) *virtuallog.PartitionHost {
	for _, d := range localMountBackoffs {
		if rr.provider.IsClosed() {
			return nil
		}
		if err := sleepWithWorld(ctx, rr.world, d); err != nil {
			return nil
		}
		if h := rr.provider.LocalHost(partID); h != nil {
			return h
		}
	}
	return rr.provider.LocalHost(partID)
}

// SubmitKey routes a single-key replicated mutation through RangeCache with
// transparent 1-hop retry on RangeEpochMismatchError across live splits/merges,
// including multi-node forwarding when the target range is not mounted locally.
func (rr *RangeRouter) SubmitKey(
	ctx context.Context,
	key []byte,
	idemKey string,
	payload []byte,
) (virtuallog.AppendResult, rangedir.RangeDescriptor, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var (
		lastErr         error
		sawSplitRefresh bool
	)
	for attempt := 0; attempt <= rr.maxEpochRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return virtuallog.AppendResult{}, rangedir.RangeDescriptor{}, err
		}
		desc, err := rr.cache.Resolve(ctx, key)
		if err != nil {
			return virtuallog.AppendResult{}, rangedir.RangeDescriptor{}, err
		}
		partID := desc.PartitionID()
		host := rr.provider.LocalHost(partID)
		if host == nil && ((sawSplitRefresh && rr.isLocalPrimaryExpected(desc)) || len(rr.base.collectForwardCandidates(ctx, partID, false)) == 0) {
			host = rr.waitForLocalHost(ctx, partID)
			if err := ctx.Err(); err != nil {
				return virtuallog.AppendResult{}, rangedir.RangeDescriptor{}, err
			}
		}
		if host != nil && host.Role() == virtuallog.RolePrimary {
			res, err := host.ProposeWithRangeCheck(ctx, desc.RangeEpoch, key, idemKey, payload, nil)
			if err == nil {
				rr.provider.RecordWrite(partID)
				return res, desc, nil
			}
			lastErr = err
			if rr.ApplyMismatchError(desc, err) {
				sawSplitRefresh = true
				nextDesc, ok := rr.cache.Lookup(key)
				if !ok || (nextDesc.RangeID == desc.RangeID && nextDesc.RangeEpoch == desc.RangeEpoch) {
					_ = rr.cache.Refresh(ctx)
				}
				continue
			}
			if isRetryableRangeErr(err) {
				if errors.Is(err, virtuallog.ErrNotLeader) || errors.Is(err, virtuallog.ErrReadOnlyReplica) {
					if fwdResp, fwdErr := rr.base.submitReplicated(ctx, partID, idemKey, payload, nil); fwdErr == nil {
						return virtuallog.AppendResult{Response: fwdResp}, desc, nil
					} else {
						lastErr = fwdErr
					}
				}
				sawSplitRefresh = true
				_ = rr.cache.Refresh(ctx)
				continue
			}
			return virtuallog.AppendResult{}, rangedir.RangeDescriptor{}, err
		}

		// Non-replica gateway (host == nil) or local follower: forward to the
		// active primary for partID over pooled HTTP client!
		resp, err := rr.base.submitReplicated(ctx, partID, idemKey, payload, nil)
		if err == nil {
			return virtuallog.AppendResult{Response: resp}, desc, nil
		}
		lastErr = err
		if rr.ApplyMismatchError(desc, err) {
			sawSplitRefresh = true
			nextDesc, ok := rr.cache.Lookup(key)
			if !ok || (nextDesc.RangeID == desc.RangeID && nextDesc.RangeEpoch == desc.RangeEpoch) {
				_ = rr.cache.Refresh(ctx)
			}
			continue
		}
		if isRetryableRangeErr(err) || isRetryableForwardError(err) {
			sawSplitRefresh = true
			_ = rr.cache.Refresh(ctx)
			continue
		}
		return virtuallog.AppendResult{}, rangedir.RangeDescriptor{}, err
	}
	if lastErr == nil {
		lastErr = virtuallog.ErrRangeEpochMismatch
	}
	return virtuallog.AppendResult{}, rangedir.RangeDescriptor{}, lastErr
}

// ReadKey routes a single-key read barrier through RangeCache with transparent
// 1-hop retry on RangeEpochMismatchError across live splits/merges. Never
// returns nil without invoking fn.
func (rr *RangeRouter) ReadKey(
	ctx context.Context,
	key []byte,
	opts virtuallog.ReadOptions,
	fn func(*treedb.DB) error,
) (rangedir.RangeDescriptor, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var lastErr error
	for attempt := 0; attempt <= rr.maxEpochRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return rangedir.RangeDescriptor{}, err
		}
		desc, err := rr.cache.Resolve(ctx, key)
		if err != nil {
			return rangedir.RangeDescriptor{}, err
		}
		host := rr.provider.LocalHost(desc.PartitionID())
		if host == nil {
			lastErr = fmt.Errorf("%w: range %s not mounted locally", virtuallog.ErrNoActiveLoglet, desc.PartitionID())
			_ = rr.cache.Refresh(ctx)
			continue
		}
		if host.IsRetired() || host.RangeEpoch() != desc.RangeEpoch {
			lastErr = virtuallog.ErrRangeEpochMismatch
			_ = rr.cache.Refresh(ctx)
			continue
		}
		var cbErr error
		err = host.Read(ctx, opts, func(db *treedb.DB) error {
			if fn != nil {
				cbErr = fn(db)
				return cbErr
			}
			return nil
		})
		if err == nil {
			return desc, nil
		}
		if cbErr != nil && errors.Is(err, cbErr) {
			return rangedir.RangeDescriptor{}, err
		}
		lastErr = err
		if rr.ApplyMismatchError(desc, err) {
			nextDesc, ok := rr.cache.Lookup(key)
			if !ok || (nextDesc.RangeID == desc.RangeID && nextDesc.RangeEpoch == desc.RangeEpoch) {
				_ = rr.cache.Refresh(ctx)
			}
			continue
		}
		if isRetryableRangeErr(err) {
			_ = rr.cache.Refresh(ctx)
			continue
		}
		return rangedir.RangeDescriptor{}, err
	}
	if lastErr == nil {
		lastErr = virtuallog.ErrRangeEpochMismatch
	}
	return rangedir.RangeDescriptor{}, lastErr
}

func isRetryableRangeErr(err error) bool {
	return isRetryableTransitionError(err) ||
		errors.Is(err, virtuallog.ErrRangeEpochMismatch) ||
		errors.Is(err, virtuallog.ErrRangeRetired) ||
		errors.Is(err, virtuallog.ErrPendingBarrierUnpublished) ||
		errors.Is(err, virtuallog.ErrClosed) ||
		errors.Is(err, rangedir.ErrRangeEpochMismatch)
}

func (rr *RangeRouter) extractNativeRoutingKey(entry []byte, meta nativewire.ClusterRequestMetadata) []byte {
	if rr.keyExtractor != nil {
		if k := rr.keyExtractor(entry, meta); len(k) > 0 {
			return k
		}
	}
	if inspected, err := nativewire.InspectClusterCommandEntryV1(entry); err == nil {
		if inspected.Collection != "" {
			if inspected.IdempotencyKey != "" {
				return []byte(inspected.Collection + "/" + inspected.IdempotencyKey)
			}
			return []byte(inspected.Collection)
		}
		if inspected.IdempotencyKey != "" {
			return []byte(inspected.IdempotencyKey)
		}
	}
	if meta.ClusterRoutePartitionID != "" {
		return []byte(meta.ClusterRoutePartitionID)
	}
	return []byte("default")
}

// SubmitCommandEntryV1 implements nativewire.ClusterSubmitter over RangeCache.
func (rr *RangeRouter) SubmitCommandEntryV1(ctx context.Context, entry []byte, metadata nativewire.ClusterRequestMetadata) (nativewire.ClusterSubmitResult, error) {
	return rr.SubmitCommandEntryWithPreCommitV1(ctx, entry, metadata, nil)
}

// SubmitCommandEntryWithPreCommitV1 implements nativewire.ClusterSubmitterWithPreCommitV1
// with automatic RangeCache resolution and 1-hop RangeEpochMismatchError retry.
func (rr *RangeRouter) SubmitCommandEntryWithPreCommitV1(
	ctx context.Context,
	entry []byte,
	metadata nativewire.ClusterRequestMetadata,
	preCommit func(context.Context) error,
) (nativewire.ClusterSubmitResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nativewire.ClusterSubmitResult{}, err
	}
	if rr == nil || rr.provider == nil || rr.provider.IsClosed() {
		return nativewire.ClusterSubmitResult{}, virtuallog.ErrClosed
	}

	inspected, err := nativewire.InspectClusterCommandEntryV1(entry)
	if err != nil {
		return nativewire.ClusterSubmitResult{}, err
	}
	if strings.TrimSpace(inspected.IdempotencyKey) == "" {
		return nativewire.ClusterSubmitResult{}, fmt.Errorf("%w: missing idempotency key in CommandEntryV1", replication.ErrInvalidIdempotency)
	}
	payload, err := encodeNativeGatewayPayload(entry, metadata)
	if err != nil {
		return nativewire.ClusterSubmitResult{}, err
	}

	if preCommit != nil {
		if err := preCommit(ctx); err != nil {
			return nativewire.ClusterSubmitResult{}, err
		}
	}

	routingKey := rr.extractNativeRoutingKey(entry, metadata)
	res, _, err := rr.SubmitKey(ctx, routingKey, inspected.IdempotencyKey, payload)
	if err != nil {
		return nativewire.ClusterSubmitResult{}, err
	}
	decoded, err := decodeNativeApplyResponse(res.Response)
	if err != nil {
		return nativewire.ClusterSubmitResult{}, err
	}
	if decoded.HasCatalogVersion && decoded.CatalogVersion > 0 {
		for {
			cur := rr.base.catalogVersion.Load()
			if decoded.CatalogVersion <= cur {
				break
			}
			if rr.base.catalogVersion.CompareAndSwap(cur, decoded.CatalogVersion) {
				break
			}
		}
	}
	return decoded, nil
}

// ClusterAdmissionStatus implements nativewire.ClusterAdmissionProvider.
func (rr *RangeRouter) ClusterAdmissionStatus(ctx context.Context) (nativewire.ClusterAdmissionStatus, error) {
	return rr.base.ClusterAdmissionStatus(ctx)
}

// ClusterRoute implements nativewire.ClusterRouteProvider using RangeCache.
func (rr *RangeRouter) ClusterRoute(ctx context.Context, req nativewire.ClusterRouteRequest) (nativewire.ClusterRouteTarget, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nativewire.ClusterRouteTarget{}, err
		}
	}
	key := []byte(req.Collection)
	if len(key) == 0 {
		key = []byte("default")
	}
	desc, err := rr.cache.Resolve(ctx, key)
	if err != nil {
		return rr.base.ClusterRoute(ctx, req)
	}
	partID := desc.PartitionID()
	leaderHint := rr.base.cachedPrimaryURL(partID)
	if host := rr.provider.LocalHost(partID); host != nil {
		if host.Role() == virtuallog.RolePrimary {
			leaderHint = rr.provider.SelfHTTPURL()
		} else if hint, _ := host.LeaderHint(); hint != "" {
			leaderHint = hint
		}
	}
	return nativewire.ClusterRouteTarget{
		GroupID:       partID,
		PartitionID:   partID,
		PlacementMode: "range",
		Shape:         nativewire.ClusterRouteShapeCollection,
		LeaderHint:    leaderHint,
	}, nil
}

// CoordinateRead implements nativewire.ClusterReadCoordinator using RangeCache.
func (rr *RangeRouter) CoordinateRead(ctx context.Context, req nativewire.ClusterReadRequest) (nativewire.ClusterReadResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nativewire.ClusterReadResult{}, err
	}
	var (
		readOpts virtuallog.ReadOptions
		actual   nativewire.ConsistencyPolicy
	)
	switch req.Policy {
	case nativewire.ConsistencyLocalStale:
		readOpts = virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}
		actual = nativewire.ConsistencyLocalStale
	case nativewire.ConsistencyLeaseRead:
		readOpts = virtuallog.ReadOptions{
			Consistency:  virtuallog.ReadBoundedStaleness,
			MaxStaleness: rr.base.cfg.DefaultMaxStaleness,
		}
		actual = nativewire.ConsistencyLeaseRead
	case nativewire.ConsistencyLeaderRead, nativewire.ConsistencyLinearizable:
		readOpts = virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}
		actual = nativewire.ConsistencyLinearizable
	default:
		return nativewire.ClusterReadResult{}, fmt.Errorf("%w: unsupported consistency policy %d", virtuallog.ErrInvalidConfig, req.Policy)
	}
	key := []byte(req.CommandName)
	if len(key) == 0 {
		key = []byte("default")
	}
	desc, err := rr.ReadKey(ctx, key, readOpts, nil)
	if err != nil {
		return nativewire.ClusterReadResult{}, err
	}
	var appliedIdx uint64
	leaderNode := rr.provider.NodeID()
	if host := rr.provider.LocalHost(desc.PartitionID()); host != nil {
		appliedIdx = host.AppliedIndex()
		if host.Role() != virtuallog.RolePrimary {
			if hint, _ := host.LeaderHint(); hint != "" {
				leaderNode = hint
			}
		}
	}
	return nativewire.ClusterReadResult{
		ActualConsistency: actual,
		ServingNode:       rr.provider.NodeID(),
		LeaderNode:        leaderNode,
		AppliedIndex:      appliedIdx,
		HasAppliedIndex:   true,
	}, nil
}

// CatalogVersion returns the router's monotonic catalog version for mongo_gateway.
func (rr *RangeRouter) CatalogVersion(ctx context.Context) (uint64, error) {
	return rr.base.CatalogVersion(ctx)
}

var sqlTableNameRe = regexp.MustCompile(`(?i)\b(?:into|from|update|table)\s+(?:if\s+not\s+exists\s+)?["` + "`" + `]?([a-zA-Z0-9_.-]+)["` + "`" + `]?`)
var sqlFirstLitRe = regexp.MustCompile(`'([^']{1,128})'`)

func (rr *RangeRouter) extractSQLRoutingKey(query string, args []driver.NamedValue) []byte {
	if rr.sqlKeyExtractor != nil {
		if k := rr.sqlKeyExtractor(query, args); len(k) > 0 {
			return k
		}
	}
	if m := sqlFirstLitRe.FindStringSubmatch(query); len(m) == 2 && m[1] != "" {
		return []byte(m[1])
	}
	if m := sqlTableNameRe.FindStringSubmatch(query); len(m) == 2 && m[1] != "" {
		return []byte(m[1])
	}
	return []byte("sql")
}

// SubmitSQL routes a deterministic SQL DDL/DML statement through RangeCache
// with automatic 1-hop retry on RangeEpochMismatchError across live splits.
func (rr *RangeRouter) SubmitSQL(
	ctx context.Context,
	routingKey []byte,
	query string,
	args []driver.NamedValue,
	wantRows bool,
	idemKey string,
) (*sqlApplyResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(idemKey) == "" {
		idemKey = fmt.Sprintf("rsql-%s-%s-%d", rr.provider.NodeID(), rr.base.nonce, rr.sqlSeq.Add(1))
	}
	if len(routingKey) == 0 {
		routingKey = rr.extractSQLRoutingKey(query, args)
	}
	encArgs, err := encodeSQLArgs(args)
	if err != nil {
		return nil, err
	}
	payload, err := encodeSQLGatewayPayload(sqlCommandPayload{
		Query:    query,
		Args:     encArgs,
		WantRows: wantRows,
	})
	if err != nil {
		return nil, err
	}
	res, _, err := rr.SubmitKey(ctx, routingKey, idemKey, payload)
	if err != nil {
		return nil, err
	}
	decoded, err := decodeSQLApplyResponse(res.Response)
	if err != nil {
		return nil, err
	}
	if decoded.Error != "" {
		return nil, errors.New(decoded.Error)
	}
	return decoded, nil
}

// WithSQLReadBarrier executes fn inside a linearizable ReadKey barrier.
func (rr *RangeRouter) WithSQLReadBarrier(ctx context.Context, routingKey []byte, fn func() error) error {
	if len(routingKey) == 0 {
		routingKey = []byte("sql")
	}
	_, err := rr.ReadKey(ctx, routingKey, virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}, func(_ *treedb.DB) error {
		if fn != nil {
			return fn()
		}
		return nil
	})
	return err
}

// --- Range-aware SQL Connector & ProtocolServers wiring ---

type rangeSubmitterAdapter struct {
	rr *RangeRouter
}

func (a *rangeSubmitterAdapter) ClusterAdmissionStatus(ctx context.Context) (nativewire.ClusterAdmissionStatus, error) {
	return a.rr.ClusterAdmissionStatus(ctx)
}

func (a *rangeSubmitterAdapter) SubmitCommandEntryV1(ctx context.Context, entry []byte, metadata nativewire.ClusterRequestMetadata) (nativewire.ClusterSubmitResult, error) {
	return a.rr.SubmitCommandEntryV1(ctx, entry, metadata)
}

func (a *rangeSubmitterAdapter) SubmitCommandEntryWithPreCommitV1(
	ctx context.Context,
	entry []byte,
	metadata nativewire.ClusterRequestMetadata,
	preCommit func(context.Context) error,
) (nativewire.ClusterSubmitResult, error) {
	return a.rr.SubmitCommandEntryWithPreCommitV1(ctx, entry, metadata, preCommit)
}

type rangeSQLConnector struct {
	rr        *RangeRouter
	local     driver.Connector
	branchMgr *controlplane.PITRBranchManager
}

func (c *rangeSQLConnector) Connect(ctx context.Context) (driver.Conn, error) {
	localConn, err := c.local.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &rangeSQLConn{rr: c.rr, local: localConn, branchMgr: c.branchMgr}, nil
}

func (c *rangeSQLConnector) Driver() driver.Driver { return c.local.Driver() }

type rangeSQLConn struct {
	rr           *RangeRouter
	local        driver.Conn
	branchMgr    *controlplane.PITRBranchManager
	inReadOnlyTx bool
}

type rangeReadOnlySQLTx struct {
	conn  *rangeSQLConn
	inner driver.Tx
}

func (t *rangeReadOnlySQLTx) Commit() error {
	t.conn.inReadOnlyTx = false
	if t.inner != nil {
		return t.inner.Commit()
	}
	return nil
}

func (t *rangeReadOnlySQLTx) Rollback() error {
	t.conn.inReadOnlyTx = false
	if t.inner != nil {
		return t.inner.Rollback()
	}
	return nil
}

var (
	_ driver.Conn               = (*rangeSQLConn)(nil)
	_ driver.ConnBeginTx        = (*rangeSQLConn)(nil)
	_ driver.ExecerContext      = (*rangeSQLConn)(nil)
	_ driver.QueryerContext     = (*rangeSQLConn)(nil)
	_ driver.ConnPrepareContext = (*rangeSQLConn)(nil)
	_ driver.Stmt               = (*rangeSQLStmt)(nil)
	_ driver.StmtExecContext    = (*rangeSQLStmt)(nil)
	_ driver.StmtQueryContext   = (*rangeSQLStmt)(nil)
)

func (c *rangeSQLConn) Prepare(query string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}
func (c *rangeSQLConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	return &rangeSQLStmt{conn: c, query: query}, nil
}
func (c *rangeSQLConn) Close() error {
	c.inReadOnlyTx = false
	if c.local != nil {
		return c.local.Close()
	}
	return nil
}
func (c *rangeSQLConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *rangeSQLConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if opts.ReadOnly {
		if c.rr != nil {
			if err := c.rr.WithSQLReadBarrier(ctx, nil, func() error { return nil }); err != nil {
				return nil, err
			}
		}
		if btx, ok := c.local.(driver.ConnBeginTx); ok {
			tx, err := btx.BeginTx(ctx, opts)
			if err != nil {
				return nil, err
			}
			c.inReadOnlyTx = true
			return &rangeReadOnlySQLTx{conn: c, inner: tx}, nil
		}
		return nil, fmt.Errorf("read-only transaction: %w", tdbsql.ErrTransactionsUnsupported)
	}
	return nil, fmt.Errorf("distributed read-write transactions require autocommit or BEGIN READ ONLY: %w", tdbsql.ErrTransactionsUnsupported)
}

func (c *rangeSQLConn) execCloneDatabaseDDL(ctx context.Context, query string, args []driver.NamedValue) error {
	if c.inReadOnlyTx {
		return tdbsql.ErrReadOnlyTransaction
	}
	if len(args) > 0 {
		return &tdbsql.SQLStateError{
			Code:    pgwire.SQLStateFeatureNotSupported,
			Message: "parameterized CLONE DATABASE DDL is not supported",
		}
	}
	_, err := ExecuteCloneDatabaseDDL(ctx, c.branchMgr, query, time.Now().UTC())
	return err
}

func (c *rangeSQLConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if IsCloneDatabaseDDL(query) {
		if err := c.execCloneDatabaseDDL(ctx, query, args); err != nil {
			return nil, err
		}
		return rangeSQLResult{rowsAffected: 0}, nil
	}
	if !IsMutatingSQL(query) {
		if isReadQuerySQL(query) {
			var res driver.Result
			err := c.rr.WithSQLReadBarrier(ctx, c.rr.extractSQLRoutingKey(query, args), func() error {
				execer, ok := c.local.(driver.ExecerContext)
				if !ok {
					return driver.ErrSkip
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
		return nil, driver.ErrSkip
	}
	if c.inReadOnlyTx {
		return nil, tdbsql.ErrReadOnlyTransaction
	}
	applyRes, err := c.rr.SubmitSQL(ctx, nil, query, args, false, "")
	if err != nil {
		return nil, err
	}
	return rangeSQLResult{rowsAffected: applyRes.RowsAffected, lastInsertID: applyRes.LastInsertID}, nil
}

func (c *rangeSQLConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if IsCloneDatabaseDDL(query) {
		if err := c.execCloneDatabaseDDL(ctx, query, args); err != nil {
			return nil, err
		}
		return &rangeSQLRows{}, nil
	}
	if !IsMutatingSQL(query) {
		if isReadQuerySQL(query) {
			var mat *rangeSQLRows
			err := c.rr.WithSQLReadBarrier(ctx, c.rr.extractSQLRoutingKey(query, args), func() error {
				querier, ok := c.local.(driver.QueryerContext)
				if !ok {
					return driver.ErrSkip
				}
				rows, qerr := querier.QueryContext(ctx, query, args)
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
				mat = &rangeSQLRows{cols: cols, rows: collected}
				return nil
			})
			if err != nil {
				return nil, err
			}
			return mat, nil
		}
		if querier, ok := c.local.(driver.QueryerContext); ok {
			return querier.QueryContext(ctx, query, args)
		}
		return nil, driver.ErrSkip
	}
	if c.inReadOnlyTx {
		return nil, tdbsql.ErrReadOnlyTransaction
	}
	applyRes, err := c.rr.SubmitSQL(ctx, nil, query, args, true, "")
	if err != nil {
		return nil, err
	}
	return &rangeSQLRows{cols: applyRes.Columns, rows: applyRes.Rows}, nil
}

type rangeSQLStmt struct {
	conn  *rangeSQLConn
	query string
}

func (s *rangeSQLStmt) Close() error  { return nil }
func (s *rangeSQLStmt) NumInput() int { return -1 }

func (s *rangeSQLStmt) Exec(args []driver.Value) (driver.Result, error) {
	named := make([]driver.NamedValue, len(args))
	for i, v := range args {
		named[i] = driver.NamedValue{Ordinal: i + 1, Value: v}
	}
	return s.conn.ExecContext(context.Background(), s.query, named)
}

func (s *rangeSQLStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	return s.conn.ExecContext(ctx, s.query, args)
}

func (s *rangeSQLStmt) Query(args []driver.Value) (driver.Rows, error) {
	named := make([]driver.NamedValue, len(args))
	for i, v := range args {
		named[i] = driver.NamedValue{Ordinal: i + 1, Value: v}
	}
	return s.conn.QueryContext(context.Background(), s.query, named)
}

func (s *rangeSQLStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	return s.conn.QueryContext(ctx, s.query, args)
}

type rangeSQLResult struct {
	rowsAffected int64
	lastInsertID int64
}

func (r rangeSQLResult) LastInsertId() (int64, error) { return r.lastInsertID, nil }
func (r rangeSQLResult) RowsAffected() (int64, error) { return r.rowsAffected, nil }

type rangeSQLRows struct {
	cols []string
	rows [][]sqlEncodedArg
	idx  int
}

func (r *rangeSQLRows) Columns() []string { return r.cols }
func (r *rangeSQLRows) Close() error      { return nil }
func (r *rangeSQLRows) Next(dest []driver.Value) error {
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

type rangeMongoReadBarrierListener struct {
	net.Listener
	ctx context.Context
	rr  *RangeRouter
}

func (l *rangeMongoReadBarrierListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &rangeMongoReadBarrierConn{
		Conn: conn,
		ctx:  l.ctx,
		rr:   l.rr,
	}, nil
}

type rangeMongoReadBarrierConn struct {
	net.Conn
	ctx context.Context
	rr  *RangeRouter
	buf []byte
}

func (c *rangeMongoReadBarrierConn) Read(p []byte) (int, error) {
	if len(c.buf) > 0 {
		n := copy(p, c.buf)
		c.buf = c.buf[n:]
		return n, nil
	}
	var hdr [wire.HeaderLen]byte
	if _, err := io.ReadFull(c.Conn, hdr[:]); err != nil {
		return 0, err
	}
	msgLen := int(int32(binary.LittleEndian.Uint32(hdr[0:4])))
	opCode := wire.OpCode(int32(binary.LittleEndian.Uint32(hdr[12:16])))
	if msgLen < wire.HeaderLen || msgLen > maxMongoBarrierFrameBytes {
		return 0, fmt.Errorf("gateway: invalid mongo message length %d", msgLen)
	}
	frame := make([]byte, msgLen)
	copy(frame[:wire.HeaderLen], hdr[:])
	if msgLen > wire.HeaderLen {
		if _, err := io.ReadFull(c.Conn, frame[wire.HeaderLen:]); err != nil {
			return 0, err
		}
	}
	if mongoMessageNeedsReadBarrier(opCode, frame[wire.HeaderLen:]) {
		if _, err := c.rr.CoordinateRead(c.ctx, nativewire.ClusterReadRequest{
			Policy: nativewire.ConsistencyLinearizable,
		}); err != nil {
			return 0, err
		}
	}
	n := copy(p, frame)
	if n < len(frame) {
		c.buf = frame[n:]
	}
	return n, nil
}

// StartRangeProtocolServers mounts nativewire, pgwire, and mongo_gateway over a
// multi-range RangeRouter backed by rangedir.RangeCache so all three wire
// protocols transparently retry across live range splits and merges in 1 hop.
func StartRangeProtocolServers(ctx context.Context, rr *RangeRouter, cfg ProtocolConfig) (*ProtocolServers, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if rr == nil || rr.provider == nil {
		return nil, fmt.Errorf("%w: RangeRouter is nil", virtuallog.ErrInvalidConfig)
	}

	serveCtx, serveCancel := context.WithCancel(context.Background())
	ps := &ProtocolServers{
		router:      rr.base,
		serveCtx:    serveCtx,
		serveCancel: serveCancel,
	}

	cleanup := true
	defer func() {
		if cleanup {
			_ = ps.Close(context.Background())
		}
	}()

	mgr := rr.provider.CollectionManager()
	backend := rr.provider.CollectionBackend()
	if cfg.Enabled() && mgr == nil {
		return nil, fmt.Errorf("%w: protocol servers require non-nil CollectionManager", virtuallog.ErrInvalidConfig)
	}

	if addr := strings.TrimSpace(cfg.NativeAddr); addr != "" {
		ln, err := listenProtocol(addr, cfg.TLSConfig)
		if err != nil {
			return nil, fmt.Errorf("gateway: listen nativewire %q: %w", addr, err)
		}
		srv := nativewire.NewServer(nativewire.ServerOptions{
			Collections:            mgr,
			Backend:                backend,
			ClusterSubmitter:       &rangeSubmitterAdapter{rr: rr},
			ClusterReadCoordinator: rr,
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
		replDB := stdsql.OpenDB(&rangeSQLConnector{rr: rr, local: localConn, branchMgr: cfg.BranchManager})
		srv := pgwire.New(nil, pgwire.Config{
			DefaultEngine: cfg.PGDefaultEngine,
			DefaultFormat: cfg.PGDefaultFormat,
			DB:            replDB,
		})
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

	if addr := strings.TrimSpace(cfg.MongoAddr); addr != "" {
		ln, err := listenProtocol(addr, cfg.TLSConfig)
		if err != nil {
			return nil, fmt.Errorf("gateway: listen mongo_gateway %q: %w", addr, err)
		}
		barrierLn := &rangeMongoReadBarrierListener{
			Listener: ln,
			ctx:      serveCtx,
			rr:       rr,
		}
		srv := mongogateway.NewServer()
		srv.Collections = mgr
		srv.DefaultCollectionOptions = collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatBSON,
		}
		srv.ClusterSubmitter = &rangeSubmitterAdapter{rr: rr}
		srv.ClusterCatalogVersion = rr.CatalogVersion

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

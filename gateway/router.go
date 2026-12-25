// Package gateway mounts TreeDB's public wire protocols (nativewire, pgwire,
// and mongo_gateway) on a distributed cluster node over one unified,
// lock-free-routing gateway.Router backed by virtuallog.PartitionHost.
package gateway

import (
	"bytes"
	"context"
	"crypto/rand"
	stdsql "database/sql"
	"database/sql/driver"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	treedb "treedb.dev"
	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/protocol/nativewire"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/virtuallog"
)

const (
	// ForwardHTTPPath is the internal cluster forwarding endpoint mounted on
	// Node's HTTP mux for transparent follower -> primary gateway mutation RPCs.
	ForwardHTTPPath = "/v1/gateway/submit"

	headerGatewayHop = "X-TreeDB-Gateway-Hop"

	gatewayCmdMagic        byte = 0x47 // 'G' — disjoint from node kvCommandVersionV1 (1)
	gatewayOpNativeEntryV1 byte = 1
	gatewayOpSQLStmtV1     byte = 2

	nativeFlagOmitResultIDs    byte = 1 << 0
	nativeFlagOmitResponseMeta byte = 1 << 1

	nativeApplyStatusOK  byte = 0
	nativeApplyStatusErr byte = 1

	// Structured error kind tags carried inside nativeApplyStatusErr payloads
	// so nativewire and mongo_gateway preserve exact protocol error codes across
	// Raft apply and follower -> primary forwarding without importing
	// treedb.dev/internal/nativewire.
	nativeErrKindGeneric               byte = 0
	nativeErrKindCollectionNotFound    byte = 1
	nativeErrKindIndexNotFound         byte = 2
	nativeErrKindDuplicateDocumentID   byte = 3
	nativeErrKindDocumentExists        byte = 4
	nativeErrKindUniqueIndexConflict   byte = 5
	nativeErrKindConcurrentMutation    byte = 6
	nativeErrKindResponseTooLarge      byte = 7
	nativeErrKindDurabilityUnavailable byte = 8
	nativeErrKindCommitAmbiguous       byte = 9
	nativeErrKindRecoveryRequired      byte = 10
	nativeErrKindNotLeader             byte = 11
	nativeErrKindAdmissionUnavailable  byte = 12
	nativeErrKindUnsupportedFeature    byte = 13

	defaultMaxStaleness     = 500 * time.Millisecond
	defaultForwardTimeout   = 10 * time.Second
	defaultMaxForwardBytes  = 16 << 20 // 16 MiB cap on forwarded RPC bodies/responses
	defaultMaxSubmitRetries = 25
	defaultMaxReadRetries   = 25
)

// HostProvider abstracts the local cluster Node dependencies required by
// gateway.Router and ProtocolServers without creating an import cycle with
// package node.
type HostProvider interface {
	NodeID() string
	RaftNodeID() uint64
	DefaultPartitionID() string
	LocalHost(partitionID string) *virtuallog.PartitionHost
	CollectionManager() *collections.CollectionManager
	CollectionBackend() *backenddb.DB
	LocalSQLDB() *stdsql.DB
	PrimaryCandidates(ctx context.Context, partitionID string, forceRefresh bool) ([]string, error)
	ResolveLeaderHint(ctx context.Context, partitionID, hint string) (string, bool)
	ForwardHTTPClient() *http.Client
	SelfHTTPURL() string
	RecordWrite(partitionID string)
	IsClosed() bool
}

// RouterConfig configures gateway.Router behavior.
type RouterConfig struct {
	// DefaultMaxStaleness bounds SafeTime follower reads for
	// nativewire.ConsistencyLeaseRead (defaults to 500ms).
	DefaultMaxStaleness time.Duration

	// ForwardTimeout bounds each individual HTTP forwarding RPC hop
	// (defaults to 10s).
	ForwardTimeout time.Duration

	// MaxForwardRespBytes caps forwarded HTTP request/response bodies
	// (defaults to 16 MiB).
	MaxForwardRespBytes int64

	// MaxSubmitRetries bounds idempotent retry attempts across mid-proposal
	// leadership transitions (defaults to 25).
	MaxSubmitRetries int

	// World optionally supplies a go-dst-kit simulation World for deterministic
	// retry timers. Nil defaults to standard wall-clock timers.
	World *dst.World
}

func (c RouterConfig) withDefaults() RouterConfig {
	out := c
	if out.DefaultMaxStaleness <= 0 {
		out.DefaultMaxStaleness = defaultMaxStaleness
	}
	if out.ForwardTimeout <= 0 {
		out.ForwardTimeout = defaultForwardTimeout
	}
	if out.MaxForwardRespBytes <= 0 {
		out.MaxForwardRespBytes = defaultMaxForwardBytes
	}
	if out.MaxSubmitRetries <= 0 {
		out.MaxSubmitRetries = defaultMaxSubmitRetries
	}
	return out
}

// Router is the unified distributed coordinator shared by nativewire, pgwire,
// and mongo_gateway on a cluster node. It routes mutations locally on the
// active primary or transparently forwards them over a pooled (optionally mTLS)
// HTTP client to the active primary, maps nativewire read consistency policies
// onto PartitionHost.Read (including SafeTime bounded-staleness follower reads),
// and retries idempotently across mid-proposal leader handoffs.
type Router struct {
	provider           HostProvider
	cfg                RouterConfig
	world              *dst.World
	nonce              string
	fallbackHTTPClient *http.Client
	catalogVersion     atomic.Uint64
	sqlSeq             atomic.Uint64

	// Lock-free per-partition cached primary HTTP base URL (partID -> *atomic.Pointer[string]).
	primaryHints sync.Map
}

// Compile-time interface assertions for all five nativewire cluster hooks.
var (
	_ nativewire.ClusterSubmitter                = (*Router)(nil)
	_ nativewire.ClusterAdmissionProvider        = (*Router)(nil)
	_ nativewire.ClusterSubmitterWithPreCommitV1 = (*Router)(nil)
	_ nativewire.ClusterRouteProvider            = (*Router)(nil)
	_ nativewire.ClusterReadCoordinator          = (*Router)(nil)
)

// NewRouter constructs a unified gateway.Router over provider.
func NewRouter(provider HostProvider, cfg RouterConfig) (*Router, error) {
	if provider == nil {
		return nil, fmt.Errorf("%w: gateway router host provider is nil", virtuallog.ErrInvalidConfig)
	}
	var nonceBuf [8]byte
	if _, err := rand.Read(nonceBuf[:]); err != nil {
		return nil, fmt.Errorf("gateway: generate router nonce: %w", err)
	}
	r := &Router{
		provider: provider,
		cfg:      cfg.withDefaults(),
		world:    dst.Or(cfg.World),
		nonce:    hex.EncodeToString(nonceBuf[:]),
		fallbackHTTPClient: &http.Client{
			Transport: &http.Transport{
				Proxy:                 http.ProxyFromEnvironment,
				DialContext:           (&net.Dialer{Timeout: 2 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
				ForceAttemptHTTP2:     true,
				MaxIdleConns:          64,
				MaxIdleConnsPerHost:   16,
				IdleConnTimeout:       60 * time.Second,
				TLSHandshakeTimeout:   5 * time.Second,
				ResponseHeaderTimeout: 30 * time.Second,
				ExpectContinueTimeout: 1 * time.Second,
			},
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}
	r.catalogVersion.Store(1)
	return r, nil
}

// CatalogVersion returns the router's monotonic cluster catalog version for
// mongo_gateway.Server.ClusterCatalogVersion.
func (r *Router) CatalogVersion(ctx context.Context) (uint64, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
	}
	if r == nil {
		return 0, errors.New("gateway: router is nil")
	}
	v := r.catalogVersion.Load()
	if v == 0 {
		return 1, nil
	}
	return v, nil
}

func (r *Router) cachedPrimaryURL(partID string) string {
	if raw, ok := r.primaryHints.Load(partID); ok {
		if p := raw.(*atomic.Pointer[string]).Load(); p != nil {
			return *p
		}
	}
	return ""
}

func (r *Router) storePrimaryURL(partID, rawURL string) {
	u := strings.TrimRight(strings.TrimSpace(rawURL), "/")
	if partID == "" {
		return
	}
	slotAny, _ := r.primaryHints.LoadOrStore(partID, &atomic.Pointer[string]{})
	slot := slotAny.(*atomic.Pointer[string])
	if u == "" {
		slot.Store(nil)
		return
	}
	slot.Store(&u)
}

func (r *Router) defaultPartitionID() string {
	if r == nil || r.provider == nil {
		return ""
	}
	return r.provider.DefaultPartitionID()
}

// ClusterAdmissionStatus implements nativewire.ClusterAdmissionProvider.
// Because Router transparently forwards follower writes to the active primary,
// any healthy open node with an active local host or routable primary admits
// cluster writes and fails closed only when the node is closed/unavailable.
func (r *Router) ClusterAdmissionStatus(ctx context.Context) (nativewire.ClusterAdmissionStatus, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nativewire.ClusterAdmissionStatus{}, err
		}
	}
	if r == nil || r.provider == nil || r.provider.IsClosed() {
		return nativewire.ClusterUnavailableAdmission("node is closed"), nil
	}
	partID := r.defaultPartitionID()
	if host := r.provider.LocalHost(partID); host != nil {
		return nativewire.ClusterLeaderAdmission(), nil
	}
	cands, err := r.provider.PrimaryCandidates(ctx, partID, false)
	if err == nil && len(cands) > 0 {
		return nativewire.ClusterLeaderAdmission(), nil
	}
	return nativewire.ClusterUnavailableAdmission("no active partition host or primary route available"), nil
}

// ClusterRoute implements nativewire.ClusterRouteProvider using single-group
// collection placement metadata.
func (r *Router) ClusterRoute(ctx context.Context, req nativewire.ClusterRouteRequest) (nativewire.ClusterRouteTarget, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nativewire.ClusterRouteTarget{}, err
		}
	}
	if r == nil || r.provider == nil || r.provider.IsClosed() {
		return nativewire.ClusterRouteTarget{}, virtuallog.ErrClosed
	}
	partID := r.defaultPartitionID()
	if partID == "" {
		return nativewire.ClusterRouteTarget{}, fmt.Errorf("%w: no default partition configured", virtuallog.ErrNoActiveLoglet)
	}
	leaderHint := r.cachedPrimaryURL(partID)
	if host := r.provider.LocalHost(partID); host != nil {
		if host.Role() == virtuallog.RolePrimary {
			leaderHint = r.provider.SelfHTTPURL()
		} else if hint, _ := host.LeaderHint(); hint != "" {
			leaderHint = hint
		}
	}
	return nativewire.ClusterRouteTarget{
		GroupID:       partID,
		PartitionID:   partID,
		PlacementMode: "collection",
		Shape:         nativewire.ClusterRouteShapeCollection,
		LeaderHint:    leaderHint,
	}, nil
}

// CoordinateRead implements nativewire.ClusterReadCoordinator, mapping
// nativewire ConsistencyPolicy directly onto PartitionHost.Read:
//   - ConsistencyLocalStale   -> virtuallog.ReadEventual
//   - ConsistencyLeaseRead    -> virtuallog.ReadBoundedStaleness (SafeTime!)
//   - ConsistencyLeaderRead   -> virtuallog.ReadLinearizable
//   - ConsistencyLinearizable -> virtuallog.ReadLinearizable
func (r *Router) CoordinateRead(ctx context.Context, req nativewire.ClusterReadRequest) (nativewire.ClusterReadResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nativewire.ClusterReadResult{}, err
	}
	if r == nil || r.provider == nil || r.provider.IsClosed() {
		return nativewire.ClusterReadResult{}, virtuallog.ErrClosed
	}

	partID := r.defaultPartitionID()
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
			MaxStaleness: r.cfg.DefaultMaxStaleness,
		}
		actual = nativewire.ConsistencyLeaseRead
	case nativewire.ConsistencyLeaderRead:
		readOpts = virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}
		actual = nativewire.ConsistencyLinearizable
	case nativewire.ConsistencyLinearizable:
		readOpts = virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}
		actual = nativewire.ConsistencyLinearizable
	default:
		return nativewire.ClusterReadResult{}, fmt.Errorf("%w: unsupported consistency policy %d", virtuallog.ErrInvalidConfig, req.Policy)
	}

	appliedIdx, leaderNode, err := r.executeReadBarrier(ctx, partID, readOpts)
	if err != nil {
		return nativewire.ClusterReadResult{}, err
	}
	return nativewire.ClusterReadResult{
		ActualConsistency: actual,
		ServingNode:       r.provider.NodeID(),
		LeaderNode:        leaderNode,
		AppliedIndex:      appliedIdx,
		HasAppliedIndex:   true,
	}, nil
}

// CoordinateSQLRead ensures local CollectionManager state satisfies a
// linearizable read barrier before executing a SQL SELECT on this node.
func (r *Router) CoordinateSQLRead(ctx context.Context) error {
	return r.WithSQLReadBarrier(ctx, nil)
}

// WithSQLReadBarrier executes fn inside PartitionHost.Read(ReadLinearizable)
// so local CollectionManager / SQL reads run while PartitionHost holds
// dbMu.RLock() after verifying the linearizable watermark barrier.
func (r *Router) WithSQLReadBarrier(ctx context.Context, fn func() error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if r == nil || r.provider == nil || r.provider.IsClosed() {
		return virtuallog.ErrClosed
	}
	_, _, err := r.executeReadBarrierFn(ctx, r.defaultPartitionID(), virtuallog.ReadOptions{
		Consistency: virtuallog.ReadLinearizable,
	}, fn)
	return err
}

func (r *Router) executeReadBarrier(ctx context.Context, partID string, opts virtuallog.ReadOptions) (uint64, string, error) {
	return r.executeReadBarrierFn(ctx, partID, opts, nil)
}

func (r *Router) executeReadBarrierFn(ctx context.Context, partID string, opts virtuallog.ReadOptions, fn func() error) (uint64, string, error) {
	var lastErr error
	for attempt := 0; attempt < defaultMaxReadRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return 0, "", err
		}
		host := r.provider.LocalHost(partID)
		if host == nil {
			return 0, "", fmt.Errorf("%w: partition %q not mounted locally", virtuallog.ErrNoActiveLoglet, partID)
		}
		var cbErr error
		err := host.Read(ctx, opts, func(_ *treedb.DB) error {
			if fn != nil {
				cbErr = fn()
				return cbErr
			}
			return nil
		})
		if err == nil {
			leaderNode := r.provider.NodeID()
			if host.Role() != virtuallog.RolePrimary {
				if hint, _ := host.LeaderHint(); hint != "" {
					leaderNode = hint
				} else if cached := r.cachedPrimaryURL(partID); cached != "" {
					leaderNode = cached
				}
			}
			return host.AppliedIndex(), leaderNode, nil
		}
		// Never retry application-level callback errors from fn.
		if cbErr != nil && errors.Is(err, cbErr) {
			return 0, "", err
		}
		lastErr = err
		// During a brief primary handoff / epoch switch, retry until the new
		// epoch is mounted on this host.
		if isRetryableTransitionError(err) {
			if err := sleepWithWorld(ctx, r.world, retryBackoff(attempt)); err != nil {
				return 0, "", err
			}
			continue
		}
		return 0, "", err
	}
	return 0, "", lastErr
}

// SubmitCommandEntryV1 implements nativewire.ClusterSubmitter.
func (r *Router) SubmitCommandEntryV1(ctx context.Context, entry []byte, metadata nativewire.ClusterRequestMetadata) (nativewire.ClusterSubmitResult, error) {
	return r.SubmitCommandEntryWithPreCommitV1(ctx, entry, metadata, nil)
}

// SubmitCommandEntryWithPreCommitV1 implements nativewire.ClusterSubmitterWithPreCommitV1.
func (r *Router) SubmitCommandEntryWithPreCommitV1(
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
	if r == nil || r.provider == nil || r.provider.IsClosed() {
		return nativewire.ClusterSubmitResult{}, virtuallog.ErrClosed
	}

	meta, err := nativewire.InspectClusterCommandEntryV1(entry)
	if err != nil {
		return nativewire.ClusterSubmitResult{}, err
	}
	if strings.TrimSpace(meta.IdempotencyKey) == "" {
		return nativewire.ClusterSubmitResult{}, fmt.Errorf("%w: missing idempotency key in CommandEntryV1", replication.ErrInvalidIdempotency)
	}

	partID := strings.TrimSpace(metadata.ClusterRoutePartitionID)
	if partID == "" {
		partID = r.defaultPartitionID()
	}
	payload, err := encodeNativeGatewayPayload(entry, metadata)
	if err != nil {
		return nativewire.ClusterSubmitResult{}, err
	}

	applyResp, err := r.submitReplicated(ctx, partID, meta.IdempotencyKey, payload, preCommit)
	if err != nil {
		return nativewire.ClusterSubmitResult{}, err
	}
	res, err := decodeNativeApplyResponse(applyResp)
	if err != nil {
		return nativewire.ClusterSubmitResult{}, err
	}
	if res.HasCatalogVersion && res.CatalogVersion > 0 {
		for {
			cur := r.catalogVersion.Load()
			if res.CatalogVersion <= cur {
				break
			}
			if r.catalogVersion.CompareAndSwap(cur, res.CatalogVersion) {
				break
			}
		}
	}
	return res, nil
}

// SubmitSQL proposes a deterministic SQL DDL/DML command through the active
// primary's PartitionHost (forwarding transparently when invoked on a follower).
func (r *Router) SubmitSQL(ctx context.Context, cmd sqlCommandPayload, idemKey string) (*sqlApplyResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if r == nil || r.provider == nil || r.provider.IsClosed() {
		return nil, virtuallog.ErrClosed
	}
	if strings.TrimSpace(idemKey) == "" {
		idemKey = fmt.Sprintf("sql-%s-%s-%d", r.provider.NodeID(), r.nonce, r.sqlSeq.Add(1))
	}
	payload, err := encodeSQLGatewayPayload(cmd)
	if err != nil {
		return nil, err
	}
	applyResp, err := r.submitReplicated(ctx, r.defaultPartitionID(), idemKey, payload, nil)
	if err != nil {
		return nil, err
	}
	res, err := decodeSQLApplyResponse(applyResp)
	if err != nil {
		return nil, err
	}
	if res.Error != "" {
		return nil, errors.New(res.Error)
	}
	return res, nil
}

func (r *Router) submitReplicated(
	ctx context.Context,
	partID string,
	idemKey string,
	payload []byte,
	preCommit func(context.Context) error,
) ([]byte, error) {
	preCommitted := false
	runPreCommitOnce := func() error {
		if preCommit == nil || preCommitted {
			return nil
		}
		if err := preCommit(ctx); err != nil {
			return err
		}
		preCommitted = true
		return nil
	}

	var (
		lastErr          error
		fastLocalAttempt int
		remoteAttempt    int
	)
	for attempt := 0; attempt < r.cfg.MaxSubmitRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if r.provider.IsClosed() {
			return nil, virtuallog.ErrClosed
		}

		// Brief lookup only — NEVER hold any outer lock across Propose or HTTP RPC.
		host := r.provider.LocalHost(partID)
		if host != nil && host.Role() == virtuallog.RolePrimary {
			if err := runPreCommitOnce(); err != nil {
				return nil, err
			}
			res, err := host.Propose(ctx, idemKey, payload, nil)
			if err == nil {
				r.provider.RecordWrite(partID)
				r.storePrimaryURL(partID, r.provider.SelfHTTPURL())
				return res.Response, nil
			}
			lastErr = err
			var nlErr *virtuallog.NotLeaderError
			if errors.As(err, &nlErr) && strings.TrimSpace(nlErr.LeaderHint) != "" {
				if resolved, ok := r.validateLeaderHint(ctx, partID, nlErr.LeaderHint); ok {
					r.storePrimaryURL(partID, resolved)
				}
			}
			if !isRetryableTransitionError(err) {
				return nil, err
			}
			// Fall through to forward to the new primary after brief backoff.
		}

		// Local node is follower / stepped down / not mounted: forward transparently
		// to the active primary over pooled (optionally mTLS) HTTP client.
		if err := runPreCommitOnce(); err != nil {
			return nil, err
		}
		fwdResp, fwdErr := r.forwardSubmitToPrimary(ctx, partID, idemKey, payload, attempt > 0)
		if fwdErr == nil {
			// Ensure Read-Your-Own-Writes on the local follower by waiting for
			// the local host to apply up to the committed watermark returned by
			// the primary (bounded by ctx).
			if host != nil && fwdResp.Watermark.Index > 0 {
				_ = r.catchUpLocalFollower(ctx, partID, fwdResp.Watermark)
			}
			return fwdResp.Response, nil
		}
		lastErr = fwdErr
		if !isRetryableForwardError(fwdErr) {
			return nil, fwdErr
		}
		var delay time.Duration
		if errors.Is(fwdErr, errNoPrimaryCandidates) && fastLocalAttempt < len(localMountBackoffs) {
			delay = localMountBackoffs[fastLocalAttempt]
			fastLocalAttempt++
		} else {
			delay = retryBackoff(remoteAttempt)
			remoteAttempt++
		}
		if err := sleepWithWorld(ctx, r.world, delay); err != nil {
			return nil, err
		}
	}
	if lastErr == nil {
		lastErr = virtuallog.ErrNotLeader
	}
	return nil, lastErr
}

func (r *Router) catchUpLocalFollower(ctx context.Context, partID string, wm replication.Watermark) error {
	for attempt := 0; attempt < 10; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		host := r.provider.LocalHost(partID)
		if host == nil {
			return nil
		}
		err := host.Read(ctx, virtuallog.ReadOptions{
			Consistency: virtuallog.ReadSession,
			MinEpoch:    wm.Epoch,
			MinIndex:    wm.Index,
		}, func(_ *treedb.DB) error {
			return nil
		})
		if err == nil {
			return nil
		}
		if !isRetryableTransitionError(err) {
			return err
		}
		if err := sleepWithWorld(ctx, r.world, retryBackoff(attempt)); err != nil {
			return err
		}
	}
	return nil
}

type forwardSubmitRequest struct {
	PartitionID string `json:"partition_id"`
	IdemKey     string `json:"idem_key"`
	PayloadB64  string `json:"payload_b64"`
}

type forwardSubmitResponse struct {
	OK          bool                  `json:"ok"`
	Watermark   replication.Watermark `json:"watermark,omitempty"`
	ResponseB64 string                `json:"response_b64,omitempty"`
	Error       string                `json:"error,omitempty"`
	Code        string                `json:"code,omitempty"`
	LeaderHint  string                `json:"leader_hint,omitempty"`
}

type forwardResult struct {
	Watermark replication.Watermark
	Response  []byte
}

type retryableForwardError struct {
	err error
}

func (e retryableForwardError) Error() string { return e.err.Error() }
func (e retryableForwardError) Unwrap() error { return e.err }

func isRetryableTransitionError(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, virtuallog.ErrReadOnlyReplica) ||
		errors.Is(err, virtuallog.ErrNotLeader) ||
		errors.Is(err, virtuallog.ErrEpochSealed) ||
		errors.Is(err, virtuallog.ErrFenced) ||
		errors.Is(err, virtuallog.ErrStaleEpoch)
}

func isRetryableForwardError(err error) bool {
	if err == nil {
		return false
	}
	var rf retryableForwardError
	if errors.As(err, &rf) {
		return true
	}
	return isRetryableTransitionError(err) || errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}

var (
	errNoPrimaryCandidates = errors.New("no primary candidates")

	// localMountBackoffs bounds fast sub-millisecond re-checks when a freshly
	// split range's LocalHost is finishing local registration before falling
	// back to remote forwarding's 10ms retryBackoff.
	localMountBackoffs = [...]time.Duration{
		100 * time.Microsecond,
		250 * time.Microsecond,
		500 * time.Microsecond,
		1 * time.Millisecond,
	}
)

func retryBackoff(attempt int) time.Duration {
	d := 10 * time.Millisecond << min(attempt, 4)
	if d > 100*time.Millisecond {
		return 100 * time.Millisecond
	}
	return d
}

func sleepWithWorld(ctx context.Context, world *dst.World, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	w := dst.Or(world)
	if dst.Simulated(w) {
		timer := w.NewTimer(d)
		defer timer.Stop()
		var canceled bool
		dst.Select(w,
			dst.OnRecv(timer.C, func(time.Time, bool) {}),
			dst.OnDone(ctx, func() {
				canceled = true
			}),
		)
		if canceled {
			return ctx.Err()
		}
		return nil
	}
	return sleepWithContext(ctx, d)
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func validateStrictHTTPBaseURL(raw string) bool {
	trimmed := strings.TrimRight(strings.TrimSpace(raw), "/")
	if trimmed == "" {
		return false
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return false
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return false
	}
	if u.RawQuery != "" || u.Fragment != "" || u.ForceQuery || strings.ContainsAny(trimmed, "?#") {
		return false
	}
	return true
}

func (r *Router) validateLeaderHint(ctx context.Context, partID, hint string) (string, bool) {
	resolved, ok := r.provider.ResolveLeaderHint(ctx, partID, hint)
	if !ok {
		return "", false
	}
	resolved = strings.TrimRight(strings.TrimSpace(resolved), "/")
	if !validateStrictHTTPBaseURL(resolved) {
		return "", false
	}
	selfURL := strings.TrimRight(strings.TrimSpace(r.provider.SelfHTTPURL()), "/")
	if resolved == selfURL {
		return "", false
	}
	return resolved, true
}

func (r *Router) collectForwardCandidates(ctx context.Context, partID string, forceRefresh bool) []string {
	selfURL := strings.TrimRight(strings.TrimSpace(r.provider.SelfHTTPURL()), "/")
	seen := make(map[string]struct{}, 8)
	var out []string
	add := func(raw string) {
		u := strings.TrimRight(strings.TrimSpace(raw), "/")
		if u == "" || u == selfURL || !validateStrictHTTPBaseURL(u) {
			return
		}
		if _, dup := seen[u]; dup {
			return
		}
		seen[u] = struct{}{}
		out = append(out, u)
	}

	if host := r.provider.LocalHost(partID); host != nil {
		if hint, _ := host.LeaderHint(); hint != "" {
			if resolved, ok := r.validateLeaderHint(ctx, partID, hint); ok {
				add(resolved)
			}
		}
	}
	if cached := r.cachedPrimaryURL(partID); cached != "" {
		if resolved, ok := r.validateLeaderHint(ctx, partID, cached); ok {
			add(resolved)
		}
	}
	if cands, err := r.provider.PrimaryCandidates(ctx, partID, forceRefresh); err == nil {
		for _, c := range cands {
			add(c)
		}
	}
	return out
}

func (r *Router) forwardSubmitToPrimary(
	ctx context.Context,
	partID string,
	idemKey string,
	payload []byte,
	forceRefresh bool,
) (forwardResult, error) {
	candidates := r.collectForwardCandidates(ctx, partID, forceRefresh)
	if len(candidates) == 0 {
		return forwardResult{}, retryableForwardError{err: fmt.Errorf("%w: %w for partition %q", virtuallog.ErrNotLeader, errNoPrimaryCandidates, partID)}
	}

	reqBytes, err := json.Marshal(forwardSubmitRequest{
		PartitionID: partID,
		IdemKey:     idemKey,
		PayloadB64:  base64.StdEncoding.EncodeToString(payload),
	})
	if err != nil {
		return forwardResult{}, fmt.Errorf("gateway: marshal forward submit request: %w", err)
	}

	httpClient := r.provider.ForwardHTTPClient()
	if httpClient == nil {
		httpClient = r.fallbackHTTPClient
	}

	tried := make(map[string]struct{}, len(candidates)+2)
	queue := append([]string(nil), candidates...)
	var lastErr error

	for len(queue) > 0 {
		targetBase := queue[0]
		queue = queue[1:]
		if _, done := tried[targetBase]; done {
			continue
		}
		tried[targetBase] = struct{}{}

		reqCtx := ctx
		var reqCancel context.CancelFunc
		if _, hasDL := ctx.Deadline(); !hasDL && r.cfg.ForwardTimeout > 0 {
			reqCtx, reqCancel = context.WithTimeout(ctx, r.cfg.ForwardTimeout)
		}

		fwdReq, err := http.NewRequestWithContext(reqCtx, http.MethodPost, targetBase+ForwardHTTPPath, bytes.NewReader(reqBytes))
		if err != nil {
			if reqCancel != nil {
				reqCancel()
			}
			lastErr = err
			continue
		}
		fwdReq.Header.Set("Content-Type", "application/json")
		fwdReq.Header.Set("Accept", "application/json")
		fwdReq.Header.Set(headerGatewayHop, "1")

		resp, err := httpClient.Do(fwdReq)
		if err != nil {
			if reqCancel != nil {
				reqCancel()
			}
			lastErr = retryableForwardError{err: fmt.Errorf("gateway: forward submit to %s: %w", targetBase, err)}
			continue
		}

		limit := r.cfg.MaxForwardRespBytes
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, limit+1))
		_ = resp.Body.Close()
		if reqCancel != nil {
			reqCancel()
		}
		if readErr != nil {
			lastErr = retryableForwardError{err: fmt.Errorf("gateway: read forward response from %s: %w", targetBase, readErr)}
			continue
		}
		if int64(len(body)) > limit {
			return forwardResult{}, fmt.Errorf("gateway: forwarded response from %s exceeds %d byte cap", targetBase, limit)
		}

		var decoded forwardSubmitResponse
		if err := json.Unmarshal(body, &decoded); err != nil {
			lastErr = retryableForwardError{err: fmt.Errorf("gateway: decode forward response (HTTP %d) from %s: %w", resp.StatusCode, targetBase, err)}
			continue
		}

		if resp.StatusCode == http.StatusOK && decoded.OK {
			var respPayload []byte
			if decoded.ResponseB64 != "" {
				var decErr error
				respPayload, decErr = base64.StdEncoding.DecodeString(decoded.ResponseB64)
				if decErr != nil {
					return forwardResult{}, fmt.Errorf("gateway: decode forwarded response payload: %w", decErr)
				}
			}
			r.storePrimaryURL(partID, targetBase)
			return forwardResult{
				Watermark: decoded.Watermark,
				Response:  respPayload,
			}, nil
		}

		if hint, ok := r.validateLeaderHint(ctx, partID, decoded.LeaderHint); ok {
			r.storePrimaryURL(partID, hint)
			if _, done := tried[hint]; !done {
				// Prioritize the validated peer primary immediately.
				queue = append([]string{hint}, queue...)
			}
		}

		if resp.StatusCode == http.StatusServiceUnavailable ||
			resp.StatusCode == http.StatusConflict ||
			resp.StatusCode == http.StatusPreconditionFailed ||
			resp.StatusCode == http.StatusGatewayTimeout {
			lastErr = retryableForwardError{err: fmt.Errorf("gateway: forward target %s rejected (%s): %s", targetBase, decoded.Code, decoded.Error)}
			continue
		}
		return forwardResult{}, fmt.Errorf("gateway: forward target %s failed (HTTP %d %s): %s", targetBase, resp.StatusCode, decoded.Code, decoded.Error)
	}

	if lastErr == nil {
		lastErr = retryableForwardError{err: virtuallog.ErrNotLeader}
	}
	return forwardResult{}, lastErr
}

// HandleGatewayForwardHTTP handles POST /v1/gateway/submit requests forwarded
// from follower nodes to the active primary node.
func (r *Router) HandleGatewayForwardHTTP(w http.ResponseWriter, req *http.Request) {
	writeForwardJSON := func(status int, body forwardSubmitResponse) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(body)
	}

	if req.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeForwardJSON(http.StatusMethodNotAllowed, forwardSubmitResponse{
			Code:  "method_not_allowed",
			Error: "POST required",
		})
		return
	}
	if r == nil || r.provider == nil || r.provider.IsClosed() {
		writeForwardJSON(http.StatusServiceUnavailable, forwardSubmitResponse{
			Code:  "closed",
			Error: "node is closed",
		})
		return
	}

	// Enforce hop limit / loop guard strictly: only single-hop follower -> primary
	// RPCs carrying X-TreeDB-Gateway-Hop: 1 are accepted.
	hop := strings.TrimSpace(req.Header.Get(headerGatewayHop))
	if hop == "" {
		writeForwardJSON(http.StatusBadRequest, forwardSubmitResponse{
			Code:  "missing_hop",
			Error: "missing required X-TreeDB-Gateway-Hop: 1 header",
		})
		return
	}
	if hop != "1" {
		writeForwardJSON(http.StatusLoopDetected, forwardSubmitResponse{
			Code:  "hop_limit_exceeded",
			Error: fmt.Sprintf("gateway forward hop limit exceeded (%q)", hop),
		})
		return
	}

	req.Body = http.MaxBytesReader(w, req.Body, r.cfg.MaxForwardRespBytes)
	rawBody, err := io.ReadAll(req.Body)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeForwardJSON(http.StatusRequestEntityTooLarge, forwardSubmitResponse{
				Code:  "body_too_large",
				Error: "forwarded payload exceeds size limit",
			})
			return
		}
		writeForwardJSON(http.StatusBadRequest, forwardSubmitResponse{
			Code:  "invalid_body",
			Error: err.Error(),
		})
		return
	}

	var fwd forwardSubmitRequest
	if err := json.Unmarshal(rawBody, &fwd); err != nil {
		writeForwardJSON(http.StatusBadRequest, forwardSubmitResponse{
			Code:  "invalid_json",
			Error: err.Error(),
		})
		return
	}
	partID := strings.TrimSpace(fwd.PartitionID)
	if partID == "" {
		partID = r.defaultPartitionID()
	}
	if strings.TrimSpace(fwd.IdemKey) == "" {
		writeForwardJSON(http.StatusBadRequest, forwardSubmitResponse{
			Code:  "invalid_request",
			Error: "idem_key is required",
		})
		return
	}
	payload, err := base64.StdEncoding.DecodeString(fwd.PayloadB64)
	if err != nil || !IsGatewayPayload(payload) {
		writeForwardJSON(http.StatusBadRequest, forwardSubmitResponse{
			Code:  "invalid_payload",
			Error: "invalid gateway payload",
		})
		return
	}

	host := r.provider.LocalHost(partID)
	if host == nil || host.Role() != virtuallog.RolePrimary {
		hint := r.cachedPrimaryURL(partID)
		if host != nil {
			if h, _ := host.LeaderHint(); h != "" {
				hint = h
			}
		}
		writeForwardJSON(http.StatusServiceUnavailable, forwardSubmitResponse{
			Code:       "not_primary",
			Error:      fmt.Sprintf("node %q is not primary for partition %q", r.provider.NodeID(), partID),
			LeaderHint: hint,
		})
		return
	}

	res, err := host.Propose(req.Context(), fwd.IdemKey, payload, nil)
	if err != nil {
		hint := r.cachedPrimaryURL(partID)
		var nlErr *virtuallog.NotLeaderError
		if errors.As(err, &nlErr) && strings.TrimSpace(nlErr.LeaderHint) != "" {
			hint = strings.TrimSpace(nlErr.LeaderHint)
		}
		status := http.StatusServiceUnavailable
		code := "propose_failed"
		switch {
		case errors.Is(err, virtuallog.ErrNotLeader), errors.Is(err, virtuallog.ErrReadOnlyReplica):
			status = http.StatusServiceUnavailable
			code = "not_primary"
		case errors.Is(err, virtuallog.ErrEpochSealed), errors.Is(err, virtuallog.ErrStaleEpoch):
			status = http.StatusConflict
			code = "epoch_sealed"
		case errors.Is(err, virtuallog.ErrFenced):
			status = http.StatusPreconditionFailed
			code = "fenced"
		case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
			status = http.StatusGatewayTimeout
			code = "timeout"
		}
		writeForwardJSON(status, forwardSubmitResponse{
			Code:       code,
			Error:      err.Error(),
			LeaderHint: hint,
		})
		return
	}

	r.provider.RecordWrite(partID)
	writeForwardJSON(http.StatusOK, forwardSubmitResponse{
		OK:          true,
		Watermark:   res.Watermark,
		ResponseB64: base64.StdEncoding.EncodeToString(res.Response),
	})
}

// --- Deterministic Gateway Command Codec & StateApplier Integration ---

// IsGatewayPayload reports whether raw is a replicated gateway command
// payload (nativewire/mongo CommandEntryV1 or replicated SQL statement).
func IsGatewayPayload(raw []byte) bool {
	return len(raw) >= 2 && raw[0] == gatewayCmdMagic && (raw[1] == gatewayOpNativeEntryV1 || raw[1] == gatewayOpSQLStmtV1)
}

func encodeNativeGatewayPayload(entry []byte, meta nativewire.ClusterRequestMetadata) ([]byte, error) {
	if len(entry) == 0 {
		return nil, fmt.Errorf("%w: empty nativewire command entry", virtuallog.ErrInvalidConfig)
	}
	var flags byte
	if meta.OmitResultIDs {
		flags |= nativeFlagOmitResultIDs
	}
	if meta.OmitResponseMeta {
		flags |= nativeFlagOmitResponseMeta
	}
	buf := make([]byte, 8+len(entry))
	buf[0] = gatewayCmdMagic
	buf[1] = gatewayOpNativeEntryV1
	buf[2] = byte(meta.AckPolicy)
	buf[3] = flags
	binary.BigEndian.PutUint32(buf[4:8], uint32(len(entry)))
	copy(buf[8:], entry)
	return buf, nil
}

func decodeNativeGatewayPayload(raw []byte) ([]byte, nativewire.ClusterRequestMetadata, error) {
	if len(raw) < 8 || raw[0] != gatewayCmdMagic || raw[1] != gatewayOpNativeEntryV1 {
		return nil, nativewire.ClusterRequestMetadata{}, errors.New("gateway: malformed native command payload")
	}
	entryLen := int(binary.BigEndian.Uint32(raw[4:8]))
	if entryLen <= 0 || 8+entryLen != len(raw) {
		return nil, nativewire.ClusterRequestMetadata{}, fmt.Errorf("gateway: invalid native entry length %d (total=%d)", entryLen, len(raw))
	}
	flags := raw[3]
	meta := nativewire.ClusterRequestMetadata{
		AckPolicy:        nativewire.AckPolicy(raw[2]),
		OmitResultIDs:    flags&nativeFlagOmitResultIDs != 0,
		OmitResponseMeta: flags&nativeFlagOmitResponseMeta != 0,
	}
	return raw[8:], meta, nil
}

func encodeNativeApplyOK(encodedResult []byte) []byte {
	out := make([]byte, 1+len(encodedResult))
	out[0] = nativeApplyStatusOK
	copy(out[1:], encodedResult)
	return out
}

func classifyNativeApplyErr(err error) byte {
	switch {
	case errors.Is(err, collections.ErrCollectionNotFound):
		return nativeErrKindCollectionNotFound
	case errors.Is(err, collections.ErrIndexNotFound):
		return nativeErrKindIndexNotFound
	case errors.Is(err, collections.ErrDuplicateDocumentID):
		return nativeErrKindDuplicateDocumentID
	case errors.Is(err, collections.ErrDocumentExists):
		return nativeErrKindDocumentExists
	case errors.Is(err, collections.ErrUniqueIndexConflict):
		return nativeErrKindUniqueIndexConflict
	case errors.Is(err, collections.ErrConcurrentMutation), errors.Is(err, backenddb.ErrConcurrentModification):
		return nativeErrKindConcurrentMutation
	case errors.Is(err, collections.ErrResponseTooLarge):
		return nativeErrKindResponseTooLarge
	case errors.Is(err, collections.ErrDurabilityUnavailable):
		return nativeErrKindDurabilityUnavailable
	case errors.Is(err, collections.ErrCommitAmbiguous), errors.Is(err, nativewire.ErrClusterCommitAmbiguous):
		return nativeErrKindCommitAmbiguous
	case errors.Is(err, collections.ErrRecoveryRequired), errors.Is(err, backenddb.ErrRecoveryRequired):
		return nativeErrKindRecoveryRequired
	case errors.Is(err, nativewire.ErrClusterNotLeader):
		return nativeErrKindNotLeader
	case errors.Is(err, nativewire.ErrClusterAdmissionUnavailable):
		return nativeErrKindAdmissionUnavailable
	case errors.Is(err, backenddb.ErrNativeSemanticUnsupported), errors.Is(err, backenddb.ErrCommandWALRejected):
		return nativeErrKindUnsupportedFeature
	}
	msg := strings.ToLower(err.Error())
	switch {
	case strings.Contains(msg, "document already exists"), strings.Contains(msg, "document exists"):
		return nativeErrKindDocumentExists
	case strings.Contains(msg, "duplicate document id"):
		return nativeErrKindDuplicateDocumentID
	case strings.Contains(msg, "collection not found"):
		return nativeErrKindCollectionNotFound
	case strings.Contains(msg, "index not found"):
		return nativeErrKindIndexNotFound
	case strings.Contains(msg, "unique index"):
		return nativeErrKindUniqueIndexConflict
	default:
		return nativeErrKindGeneric
	}
}

func wrapNativeApplyErr(kind byte, msg string) error {
	switch kind {
	case nativeErrKindCollectionNotFound:
		return fmt.Errorf("%w: %s", collections.ErrCollectionNotFound, msg)
	case nativeErrKindIndexNotFound:
		return fmt.Errorf("%w: %s", collections.ErrIndexNotFound, msg)
	case nativeErrKindDuplicateDocumentID:
		return fmt.Errorf("%w: %s", collections.ErrDuplicateDocumentID, msg)
	case nativeErrKindDocumentExists:
		return fmt.Errorf("%w: %s", collections.ErrDocumentExists, msg)
	case nativeErrKindUniqueIndexConflict:
		return fmt.Errorf("%w: %s", collections.ErrUniqueIndexConflict, msg)
	case nativeErrKindConcurrentMutation:
		return fmt.Errorf("%w: %s", collections.ErrConcurrentMutation, msg)
	case nativeErrKindResponseTooLarge:
		return fmt.Errorf("%w: %s", collections.ErrResponseTooLarge, msg)
	case nativeErrKindDurabilityUnavailable:
		return fmt.Errorf("%w: %s", collections.ErrDurabilityUnavailable, msg)
	case nativeErrKindCommitAmbiguous:
		return fmt.Errorf("%w: %s", collections.ErrCommitAmbiguous, msg)
	case nativeErrKindRecoveryRequired:
		return fmt.Errorf("%w: %s", collections.ErrRecoveryRequired, msg)
	case nativeErrKindNotLeader:
		return fmt.Errorf("%w: %s", nativewire.ErrClusterNotLeader, msg)
	case nativeErrKindAdmissionUnavailable:
		return fmt.Errorf("%w: %s", nativewire.ErrClusterAdmissionUnavailable, msg)
	case nativeErrKindUnsupportedFeature:
		return fmt.Errorf("%w: %s", backenddb.ErrNativeSemanticUnsupported, msg)
	default:
		return errors.New(msg)
	}
}

func encodeNativeApplyErr(err error) []byte {
	kind := classifyNativeApplyErr(err)
	msg := err.Error()
	out := make([]byte, 2+len(msg))
	out[0] = nativeApplyStatusErr
	out[1] = kind
	copy(out[2:], msg)
	return out
}

func decodeNativeApplyResponse(raw []byte) (nativewire.ClusterSubmitResult, error) {
	if len(raw) == 0 {
		return nativewire.ClusterSubmitResult{}, errors.New("gateway: empty native apply response")
	}
	switch raw[0] {
	case nativeApplyStatusOK:
		return nativewire.DecodeClusterSubmitResultV1(raw[1:])
	case nativeApplyStatusErr:
		if len(raw) < 2 {
			return nativewire.ClusterSubmitResult{}, errors.New("gateway: truncated native apply error response")
		}
		return nativewire.ClusterSubmitResult{}, wrapNativeApplyErr(raw[1], string(raw[2:]))
	default:
		return nativewire.ClusterSubmitResult{}, fmt.Errorf("gateway: unknown native apply status byte 0x%02x", raw[0])
	}
}

type sqlEncodedArg struct {
	Kind   string  `json:"k"` // "nil", "i64", "f64", "bool", "str", "bytes", "time"
	I64    int64   `json:"i,omitempty"`
	F64    float64 `json:"f,omitempty"`
	Bool   bool    `json:"b,omitempty"`
	Str    string  `json:"s,omitempty"`
	Bytes  []byte  `json:"y,omitempty"`
	TimeNS int64   `json:"t,omitempty"`
}

func encodeSQLArgs(args []driver.NamedValue) ([]sqlEncodedArg, error) {
	if len(args) == 0 {
		return nil, nil
	}
	out := make([]sqlEncodedArg, len(args))
	for i, a := range args {
		ea, err := encodeSQLValue(a.Value)
		if err != nil {
			return nil, fmt.Errorf("arg[%d]: %w", i, err)
		}
		out[i] = ea
	}
	return out, nil
}

func encodeSQLValue(v any) (sqlEncodedArg, error) {
	switch x := v.(type) {
	case nil:
		return sqlEncodedArg{Kind: "nil"}, nil
	case int64:
		return sqlEncodedArg{Kind: "i64", I64: x}, nil
	case int:
		return sqlEncodedArg{Kind: "i64", I64: int64(x)}, nil
	case int32:
		return sqlEncodedArg{Kind: "i64", I64: int64(x)}, nil
	case float64:
		return sqlEncodedArg{Kind: "f64", F64: x}, nil
	case float32:
		return sqlEncodedArg{Kind: "f64", F64: float64(x)}, nil
	case bool:
		return sqlEncodedArg{Kind: "bool", Bool: x}, nil
	case string:
		return sqlEncodedArg{Kind: "str", Str: x}, nil
	case []byte:
		cp := append([]byte(nil), x...)
		return sqlEncodedArg{Kind: "bytes", Bytes: cp}, nil
	case time.Time:
		return sqlEncodedArg{Kind: "time", TimeNS: x.UTC().UnixNano()}, nil
	default:
		return sqlEncodedArg{Kind: "str", Str: fmt.Sprint(x)}, nil
	}
}

func (a sqlEncodedArg) decode() any {
	switch a.Kind {
	case "nil":
		return nil
	case "i64":
		return a.I64
	case "f64":
		return a.F64
	case "bool":
		return a.Bool
	case "str":
		return a.Str
	case "bytes":
		return append([]byte(nil), a.Bytes...)
	case "time":
		return time.Unix(0, a.TimeNS).UTC()
	default:
		return a.Str
	}
}

type sqlCommandPayload struct {
	Query    string          `json:"query"`
	Args     []sqlEncodedArg `json:"args,omitempty"`
	WantRows bool            `json:"want_rows,omitempty"`
}

type sqlApplyResult struct {
	RowsAffected int64             `json:"rows_affected,omitempty"`
	LastInsertID int64             `json:"last_insert_id,omitempty"`
	Columns      []string          `json:"columns,omitempty"`
	Rows         [][]sqlEncodedArg `json:"rows,omitempty"`
	Error        string            `json:"error,omitempty"`
}

func encodeSQLGatewayPayload(cmd sqlCommandPayload) ([]byte, error) {
	raw, err := json.Marshal(cmd)
	if err != nil {
		return nil, fmt.Errorf("gateway: marshal sql command: %w", err)
	}
	buf := make([]byte, 2+len(raw))
	buf[0] = gatewayCmdMagic
	buf[1] = gatewayOpSQLStmtV1
	copy(buf[2:], raw)
	return buf, nil
}

func decodeSQLApplyResponse(raw []byte) (*sqlApplyResult, error) {
	if len(raw) == 0 {
		return nil, errors.New("gateway: empty sql apply response")
	}
	var res sqlApplyResult
	if err := json.Unmarshal(raw, &res); err != nil {
		return nil, fmt.Errorf("gateway: decode sql apply response: %w", err)
	}
	return &res, nil
}

// ApplyPayload deterministically applies a committed gateway command envelope
// (either a nativewire/mongo CommandEntryV1 or a replicated SQL statement)
// against mgr / localSQL. Deterministic application errors are encoded into
// the returned response bytes with a nil Go error so replication.StateApplier
// replay never wedges on logical rejections.
func ApplyPayload(
	ctx context.Context,
	mgr *collections.CollectionManager,
	localSQL *stdsql.DB,
	env replication.CommandEnvelope,
) ([]byte, error) {
	raw := env.Payload
	if !IsGatewayPayload(raw) {
		return nil, errors.New("gateway: not a gateway payload")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	switch raw[1] {
	case gatewayOpNativeEntryV1:
		if mgr == nil {
			return nil, errors.New("gateway: collection manager is nil")
		}
		entry, meta, err := decodeNativeGatewayPayload(raw)
		if err != nil {
			return encodeNativeApplyErr(err), nil
		}
		res, err := nativewire.ApplyClusterCommandEntryV1(ctx, mgr, entry, meta)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return nil, err
			}
			return encodeNativeApplyErr(err), nil
		}
		encoded, err := nativewire.EncodeClusterSubmitResultV1(res)
		if err != nil {
			return encodeNativeApplyErr(err), nil
		}
		return encodeNativeApplyOK(encoded), nil

	case gatewayOpSQLStmtV1:
		if localSQL == nil {
			return nil, errors.New("gateway: local SQL DB is nil")
		}
		var cmd sqlCommandPayload
		if err := json.Unmarshal(raw[2:], &cmd); err != nil {
			b, _ := json.Marshal(sqlApplyResult{Error: fmt.Sprintf("decode sql command: %v", err)})
			return b, nil
		}
		args := make([]any, len(cmd.Args))
		for i, a := range cmd.Args {
			args[i] = a.decode()
		}

		if cmd.WantRows {
			rows, err := localSQL.QueryContext(ctx, cmd.Query, args...)
			if err != nil {
				if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
					return nil, err
				}
				b, _ := json.Marshal(sqlApplyResult{Error: err.Error()})
				return b, nil
			}
			defer func() { _ = rows.Close() }()
			cols, err := rows.Columns()
			if err != nil {
				b, _ := json.Marshal(sqlApplyResult{Error: err.Error()})
				return b, nil
			}
			var outRows [][]sqlEncodedArg
			scanVals := make([]any, len(cols))
			scanPtrs := make([]any, len(cols))
			for i := range scanVals {
				scanPtrs[i] = &scanVals[i]
			}
			for rows.Next() {
				if err := rows.Scan(scanPtrs...); err != nil {
					b, _ := json.Marshal(sqlApplyResult{Error: err.Error()})
					return b, nil
				}
				encRow := make([]sqlEncodedArg, len(cols))
				for i, v := range scanVals {
					ea, _ := encodeSQLValue(v)
					encRow[i] = ea
				}
				outRows = append(outRows, encRow)
			}
			if err := rows.Err(); err != nil {
				b, _ := json.Marshal(sqlApplyResult{Error: err.Error()})
				return b, nil
			}
			b, err := json.Marshal(sqlApplyResult{Columns: cols, Rows: outRows})
			if err != nil {
				return nil, fmt.Errorf("gateway: marshal sql query apply result: %w", err)
			}
			return b, nil
		}

		execRes, err := localSQL.ExecContext(ctx, cmd.Query, args...)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return nil, err
			}
			b, _ := json.Marshal(sqlApplyResult{Error: err.Error()})
			return b, nil
		}
		var ra, lid int64
		if execRes != nil {
			ra, _ = execRes.RowsAffected()
			lid, _ = execRes.LastInsertId()
		}
		b, err := json.Marshal(sqlApplyResult{RowsAffected: ra, LastInsertID: lid})
		if err != nil {
			return nil, fmt.Errorf("gateway: marshal sql exec apply result: %w", err)
		}
		return b, nil

	default:
		return nil, fmt.Errorf("gateway: unsupported command op %d", raw[1])
	}
}

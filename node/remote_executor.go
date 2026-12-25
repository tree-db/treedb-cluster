package node

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/loglet/safekeeper"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

const (
	defaultExecutorTimeout           = 30 * time.Second
	defaultExecutorDialTimeout       = 3 * time.Second
	defaultExecutorMaxResponseBytes  = 4 << 20 // 4 MiB
	defaultExecutorFollowRetries     = 3
	defaultExecutorFollowBackoff     = 50 * time.Millisecond
	defaultExecutorBestEffortTimeout = 2 * time.Second
)

// RemoteClusterExecutorConfig configures an HTTP-backed RemoteClusterExecutor
// dispatching Control Plane lifecycle operations to live cmd/treedb-node and
// cmd/treedb-safekeeper daemons.
type RemoteClusterExecutorConfig struct {
	Store                controlplane.MetadataStore
	Prefix               string
	SafekeeperAdminToken string
	HTTPClient           *http.Client
	RequestTimeout       time.Duration
	// PromoteTimeout bounds how long ReplaceSafekeeper waits for a newly added
	// non-voting learner to catch up and promote to voter when the caller's ctx
	// has no tighter deadline. Defaults to RequestTimeout (30s).
	PromoteTimeout time.Duration
	FollowRetries  int
	FollowBackoff  time.Duration
}

// RemoteClusterExecutor implements controlplane.ClusterExecutor and
// controlplane.ReplicaAwarePromoter over HTTP/JSON against live cluster
// daemons.
type RemoteClusterExecutor struct {
	store                controlplane.MetadataStore
	prefix               string
	safekeeperAdminToken string
	client               *http.Client
	requestTimeout       time.Duration
	promoteTimeout       time.Duration
	followRetries        int
	followBackoff        time.Duration

	raftIDMu sync.RWMutex
	raftIDs  map[string]uint64
}

var (
	_ controlplane.ClusterExecutor      = (*RemoteClusterExecutor)(nil)
	_ controlplane.ReplicaAwarePromoter = (*RemoteClusterExecutor)(nil)
)

// NewRemoteClusterExecutor validates cfg and creates a RemoteClusterExecutor.
func NewRemoteClusterExecutor(cfg RemoteClusterExecutorConfig) (*RemoteClusterExecutor, error) {
	if cfg.Store == nil {
		return nil, fmt.Errorf("%w: metadata store is nil", controlplane.ErrInvalidArgument)
	}
	reqTimeout := cfg.RequestTimeout
	if reqTimeout <= 0 {
		reqTimeout = defaultExecutorTimeout
	}
	promoteTimeout := cfg.PromoteTimeout
	if promoteTimeout <= 0 {
		promoteTimeout = reqTimeout
	}
	client := cfg.HTTPClient
	if client == nil {
		client = newBoundedHTTPClient(defaultExecutorDialTimeout, reqTimeout)
	}
	retries := cfg.FollowRetries
	if retries <= 0 {
		retries = defaultExecutorFollowRetries
	}
	backoff := cfg.FollowBackoff
	if backoff <= 0 {
		backoff = defaultExecutorFollowBackoff
	}
	return &RemoteClusterExecutor{
		store:                cfg.Store,
		prefix:               strings.Trim(strings.TrimSpace(cfg.Prefix), "/"),
		safekeeperAdminToken: strings.TrimSpace(cfg.SafekeeperAdminToken),
		client:               client,
		requestTimeout:       reqTimeout,
		promoteTimeout:       promoteTimeout,
		followRetries:        retries,
		followBackoff:        backoff,
		raftIDs:              make(map[string]uint64),
	}, nil
}

func (e *RemoteClusterExecutor) partitionPrefix(partID string) string {
	if e.prefix == "" {
		return path.Join("partitions", partID)
	}
	return path.Join(e.prefix, partID)
}

func (e *RemoteClusterExecutor) loadState(ctx context.Context) (*controlplane.ClusterState, error) {
	st, _, err := e.store.Load(ctx)
	if err != nil {
		return nil, err
	}
	if st == nil {
		return nil, controlplane.ErrNotFound
	}
	return st, nil
}

func (e *RemoteClusterExecutor) nodeHTTPURL(st *controlplane.ClusterState, nodeID string) (string, *controlplane.NodeInfo, error) {
	nd, ok := st.Nodes[nodeID]
	if !ok || nd == nil {
		return "", nil, fmt.Errorf("%w: node %q", controlplane.ErrNotFound, nodeID)
	}
	u, err := NormalizeHTTPURL(nd.Addr)
	if err != nil || u == "" {
		return "", nd, fmt.Errorf("%w: node %q has invalid addr %q", controlplane.ErrInvalidArgument, nodeID, nd.Addr)
	}
	return u, nd, nil
}

type remoteHTTPError struct {
	StatusCode      int
	Code            string
	Message         string
	Irreversible    bool
	DecodedAppError bool
}

func (r *remoteHTTPError) Error() string {
	if r.Code != "" {
		return fmt.Sprintf("remote http %d (%s): %s", r.StatusCode, r.Code, r.Message)
	}
	return fmt.Sprintf("remote http %d: %s", r.StatusCode, r.Message)
}

// isAmbiguousTransitionError reports whether a transition RPC failure may have
// crossed an irreversible seal/membership boundary on the remote daemon.
// Only a validly decoded JSON application error with Irreversible == false (and
// non-504) is treated as a deterministic pre-seal rollbackable failure; raw
// proxy HTML 502/503 responses, empty bodies, malformed JSON, and post-send
// transport/timeout errors fail closed as irreversible.
func isAmbiguousTransitionError(sent bool, err error) bool {
	if err == nil {
		return false
	}
	if controlplane.IsIrreversibleTransition(err) {
		return true
	}
	if !sent {
		return false
	}
	var httpErr *remoteHTTPError
	if !errors.As(err, &httpErr) {
		return true
	}
	if !httpErr.DecodedAppError {
		return true
	}
	return httpErr.StatusCode == http.StatusGatewayTimeout
}

func isSafekeeperAdminURL(fullURL string) bool {
	u, err := url.Parse(fullURL)
	if err != nil {
		return false
	}
	switch u.Path {
	case "/v1/safekeeper/open-group",
		"/v1/safekeeper/add-voter",
		"/v1/safekeeper/add-learner",
		"/v1/safekeeper/promote-learner",
		"/v1/safekeeper/remove-node",
		"/v1/safekeeper/members":
		return true
	default:
		return false
	}
}

func (e *RemoteClusterExecutor) postJSON(ctx context.Context, baseURL, endpoint string, reqBody any, respOut any) (bool, error) {
	return e.doJSON(ctx, http.MethodPost, baseURL+endpoint, reqBody, respOut)
}

func (e *RemoteClusterExecutor) getJSON(ctx context.Context, fullURL string, respOut any) (bool, error) {
	return e.doJSON(ctx, http.MethodGet, fullURL, nil, respOut)
}

// doJSON performs one bounded HTTP/JSON request. sentRequest is true once the
// request was handed to the transport and did not fail with immediate
// ECONNREFUSED, allowing callers to distinguish pre-send failures from
// indeterminate post-send timeouts/EOF.
func (e *RemoteClusterExecutor) doJSON(ctx context.Context, method, fullURL string, reqBody any, respOut any) (sentRequest bool, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var cancel context.CancelFunc
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		ctx, cancel = context.WithTimeout(ctx, e.requestTimeout)
		defer cancel()
	}

	var bodyReader io.Reader
	if reqBody != nil {
		raw, merr := json.Marshal(reqBody)
		if merr != nil {
			return false, fmt.Errorf("remote executor: marshal %s: %w", fullURL, merr)
		}
		bodyReader = bytes.NewReader(raw)
	}

	req, err := http.NewRequestWithContext(ctx, method, fullURL, bodyReader)
	if err != nil {
		return false, fmt.Errorf("remote executor: build request %s: %w", fullURL, err)
	}
	req.Header.Set("Accept", "application/json")
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if e.safekeeperAdminToken != "" && isSafekeeperAdminURL(fullURL) {
		req.Header.Set("Authorization", "Bearer "+e.safekeeperAdminToken)
	}

	resp, err := e.client.Do(req)
	if err != nil {
		if isDialRefused(err) {
			return false, fmt.Errorf("remote executor: %s %s: %w", method, fullURL, err)
		}
		return true, fmt.Errorf("remote executor: %s %s: %w", method, fullURL, err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
	}()

	raw, readErr := io.ReadAll(io.LimitReader(resp.Body, defaultExecutorMaxResponseBytes))
	if readErr != nil {
		return true, fmt.Errorf("remote executor: read response %s: %w", fullURL, readErr)
	}

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		if respOut != nil && len(raw) > 0 {
			if err := json.Unmarshal(raw, respOut); err != nil {
				return true, fmt.Errorf("remote executor: decode response %s: %w", fullURL, err)
			}
		}
		return true, nil
	}

	var apiErr apiErrorResponse
	decodedApp := json.Unmarshal(raw, &apiErr) == nil && strings.TrimSpace(apiErr.Error) != ""
	msg := strings.TrimSpace(apiErr.Error)
	if msg == "" {
		msg = strings.TrimSpace(string(raw))
	}
	if msg == "" {
		msg = http.StatusText(resp.StatusCode)
	}
	httpErr := &remoteHTTPError{
		StatusCode:      resp.StatusCode,
		Code:            apiErr.Code,
		Message:         msg,
		Irreversible:    apiErr.Irreversible,
		DecodedAppError: decodedApp,
	}
	if decodedApp && apiErr.Irreversible {
		return true, controlplane.WrapIrreversible(httpErr)
	}
	return true, httpErr
}

func (e *RemoteClusterExecutor) resolveSafekeeperRaftID(ctx context.Context, skHTTPURL, cpNodeID string) uint64 {
	if skHTTPURL != "" {
		probeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		var health SafekeeperHealthResponse
		_, err := e.getJSON(probeCtx, skHTTPURL+"/v1/health", &health)
		cancel()
		if err == nil && health.RaftNodeID > 0 {
			e.raftIDMu.Lock()
			e.raftIDs[cpNodeID] = health.RaftNodeID
			e.raftIDMu.Unlock()
			return health.RaftNodeID
		}
	}
	e.raftIDMu.RLock()
	if cached, ok := e.raftIDs[cpNodeID]; ok && cached > 0 {
		e.raftIDMu.RUnlock()
		return cached
	}
	e.raftIDMu.RUnlock()
	return ParseRaftNodeID(cpNodeID)
}

func (e *RemoteClusterExecutor) resolveSafekeeperURLs(st *controlplane.ClusterState, skIDs []string) ([]string, error) {
	urls := make([]string, 0, len(skIDs))
	for _, id := range skIDs {
		u, _, err := e.nodeHTTPURL(st, id)
		if err != nil {
			return nil, err
		}
		urls = append(urls, u)
	}
	return urls, nil
}

// openSafekeeperGroup initializes (partID, epoch) across safekeeperIDs via
// POST /v1/safekeeper/open-group. If requireAll is false, succeeding on a
// strict majority (len/2 + 1) suffices (e.g., failover while 1 Safekeeper is down).
func (e *RemoteClusterExecutor) openSafekeeperGroup(
	ctx context.Context,
	st *controlplane.ClusterState,
	partID string,
	epoch uint64,
	safekeeperIDs []string,
	requireAll bool,
) ([]string, error) {
	if len(safekeeperIDs) == 0 {
		return nil, fmt.Errorf("%w: no safekeeper_ids for partition %q epoch %d", controlplane.ErrInvalidArgument, partID, epoch)
	}

	type skTarget struct {
		cpID     string
		httpURL  string
		raftAddr string
		raftID   uint64
	}
	targets := make([]skTarget, 0, len(safekeeperIDs))
	peers := make(map[uint64]string, len(safekeeperIDs))
	peerOwners := make(map[uint64]string, len(safekeeperIDs))
	nodeIDs := make([]uint64, 0, len(safekeeperIDs))

	for _, id := range safekeeperIDs {
		httpURL, nd, err := e.nodeHTTPURL(st, id)
		if err != nil {
			return nil, err
		}
		raftAddr := strings.TrimSpace(nd.SafekeeperAddr)
		if raftAddr == "" {
			return nil, fmt.Errorf("%w: safekeeper %q missing safekeeper_addr (raft addr)", controlplane.ErrInvalidArgument, id)
		}
		raftID := e.resolveSafekeeperRaftID(ctx, httpURL, id)
		if raftID == 0 {
			return nil, fmt.Errorf("%w: safekeeper %q resolved raft_id 0", controlplane.ErrInvalidArgument, id)
		}
		if prevOwner, dup := peerOwners[raftID]; dup && prevOwner != id {
			return nil, fmt.Errorf("%w: duplicate raft_id %d for safekeepers %q and %q", controlplane.ErrInvalidArgument, raftID, prevOwner, id)
		}
		peerOwners[raftID] = id
		targets = append(targets, skTarget{
			cpID:     id,
			httpURL:  httpURL,
			raftAddr: raftAddr,
			raftID:   raftID,
		})
		peers[raftID] = raftAddr
		nodeIDs = append(nodeIDs, raftID)
	}
	slices.Sort(nodeIDs)

	joinFalse := false
	req := SafekeeperOpenGroupRequest{
		PartitionID: partID,
		Epoch:       epoch,
		Peers:       peers,
		NodeIDs:     nodeIDs,
		Join:        &joinFalse,
	}

	var (
		mu      sync.Mutex
		wg      sync.WaitGroup
		success int
		errs    []error
	)
	for _, tgt := range targets {
		wg.Add(1)
		go func(t skTarget) {
			defer wg.Done()
			_, err := e.postJSON(ctx, t.httpURL, "/v1/safekeeper/open-group", req, nil)
			mu.Lock()
			if err != nil {
				errs = append(errs, fmt.Errorf("safekeeper %s (%s): %w", t.cpID, t.httpURL, err))
			} else {
				success++
			}
			mu.Unlock()
		}(tgt)
	}
	wg.Wait()

	needed := len(targets)/2 + 1
	if requireAll {
		needed = len(targets)
	}
	if success < needed {
		return nil, fmt.Errorf("open safekeeper group (%s, epoch %d): %d/%d succeeded (need %d): %w", partID, epoch, success, len(targets), needed, errors.Join(errs...))
	}

	urls := make([]string, 0, len(targets))
	for _, t := range targets {
		urls = append(urls, t.httpURL)
	}
	return urls, nil
}

// MountPartition opens the Safekeeper group (if Hot/SelfHosted) and mounts the
// primary and all initial warm standby replicas over HTTP.
func (e *RemoteClusterExecutor) MountPartition(ctx context.Context, part *controlplane.PartitionDescriptor) error {
	if part == nil {
		return fmt.Errorf("%w: partition descriptor is nil", controlplane.ErrInvalidArgument)
	}
	st, err := e.loadState(ctx)
	if err != nil {
		return err
	}

	var skAddrs []string
	if part.Tier == controlplane.TierHot || part.Tier == controlplane.TierSelfHosted {
		skAddrs, err = e.openSafekeeperGroup(ctx, st, part.PartitionID, part.Epoch, part.SafekeeperNodeIDs, true)
		if err != nil {
			return err
		}
	}

	prefix := e.partitionPrefix(part.PartitionID)
	primURL, _, err := e.nodeHTTPURL(st, part.PrimaryNodeID)
	if err != nil {
		return err
	}
	if _, err := e.postJSON(ctx, primURL, "/v1/admin/mount", AdminMountRequest{
		PartitionID:       part.PartitionID,
		Epoch:             part.Epoch,
		Tier:              part.Tier,
		Role:              virtuallog.RolePrimary,
		SafekeeperAddrs:   skAddrs,
		SafekeeperNodeIDs: append([]string(nil), part.SafekeeperNodeIDs...),
		Prefix:            prefix,
	}, nil); err != nil {
		return fmt.Errorf("mount primary %q for partition %q: %w", part.PrimaryNodeID, part.PartitionID, err)
	}

	for _, repID := range part.ReplicaNodeIDs {
		repURL, _, err := e.nodeHTTPURL(st, repID)
		if err != nil {
			return err
		}
		if _, err := e.postJSON(ctx, repURL, "/v1/admin/mount", AdminMountRequest{
			PartitionID:       part.PartitionID,
			Epoch:             part.Epoch,
			Tier:              part.Tier,
			Role:              virtuallog.RoleFollower,
			SafekeeperAddrs:   skAddrs,
			SafekeeperNodeIDs: append([]string(nil), part.SafekeeperNodeIDs...),
			Prefix:            prefix,
		}, nil); err != nil {
			return fmt.Errorf("mount replica %q for partition %q: %w", repID, part.PartitionID, err)
		}
	}
	return nil
}

// PromoteReplica implements controlplane.ClusterExecutor.
func (e *RemoteClusterExecutor) PromoteReplica(ctx context.Context, part *controlplane.PartitionDescriptor, newPrimaryNodeID string, nextEpoch uint64) error {
	_, err := e.PromoteReplicaWithReport(ctx, part, newPrimaryNodeID, nextEpoch)
	return err
}

// PromoteReplicaWithReport implements controlplane.ReplicaAwarePromoter.
func (e *RemoteClusterExecutor) PromoteReplicaWithReport(
	ctx context.Context,
	part *controlplane.PartitionDescriptor,
	newPrimaryNodeID string,
	nextEpoch uint64,
) (controlplane.PromoteReplicaResult, error) {
	if part == nil {
		return controlplane.PromoteReplicaResult{}, fmt.Errorf("%w: partition descriptor is nil", controlplane.ErrInvalidArgument)
	}
	st, err := e.loadState(ctx)
	if err != nil {
		return controlplane.PromoteReplicaResult{}, err
	}

	var (
		nextSKAddrs []string
		prevSKAddrs []string
	)
	if part.Tier == controlplane.TierHot || part.Tier == controlplane.TierSelfHosted {
		nextSKAddrs, err = e.openSafekeeperGroup(ctx, st, part.PartitionID, nextEpoch, part.SafekeeperNodeIDs, false)
		if err != nil {
			return controlplane.PromoteReplicaResult{}, err
		}
		prevSKAddrs = nextSKAddrs
	}

	newPrimURL, _, err := e.nodeHTTPURL(st, newPrimaryNodeID)
	if err != nil {
		return controlplane.PromoteReplicaResult{}, err
	}

	prefix := e.partitionPrefix(part.PartitionID)
	sent, err := e.postJSON(ctx, newPrimURL, "/v1/admin/promote-replica", AdminPromoteReplicaRequest{
		PartitionID:         part.PartitionID,
		NextEpoch:           nextEpoch,
		Tier:                part.Tier,
		SafekeeperAddrs:     nextSKAddrs,
		SafekeeperNodeIDs:   append([]string(nil), part.SafekeeperNodeIDs...),
		PrevEpoch:           part.Epoch,
		PrevSafekeeperAddrs: prevSKAddrs,
		Prefix:              prefix,
	}, nil)
	if err != nil {
		if isAmbiguousTransitionError(sent, err) {
			return controlplane.PromoteReplicaResult{}, controlplane.WrapIrreversible(err)
		}
		return controlplane.PromoteReplicaResult{}, err
	}

	// Best-effort cleanup of the former primary (may be SIGKILLed / unreachable).
	if part.PrimaryNodeID != "" && part.PrimaryNodeID != newPrimaryNodeID {
		if oldURL, _, oerr := e.nodeHTTPURL(st, part.PrimaryNodeID); oerr == nil {
			cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), defaultExecutorBestEffortTimeout)
			_, _ = e.postJSON(cleanCtx, oldURL, "/v1/admin/remove-replica", AdminRemoveReplicaRequest{
				PartitionID: part.PartitionID,
			}, nil)
			cancel()
		}
	}

	// Transition surviving warm standby replicas onto nextEpoch with retries.
	var dropped []string
	for _, repID := range part.ReplicaNodeIDs {
		if repID == "" || repID == newPrimaryNodeID {
			continue
		}
		repURL, _, rerr := e.nodeHTTPURL(st, repID)
		if rerr != nil {
			dropped = append(dropped, repID)
			continue
		}
		var followErr error
		for attempt := 0; attempt < e.followRetries; attempt++ {
			_, followErr = e.postJSON(ctx, repURL, "/v1/admin/follow-epoch", AdminFollowEpochRequest{
				PartitionID:       part.PartitionID,
				NextEpoch:         nextEpoch,
				Tier:              part.Tier,
				SafekeeperAddrs:   nextSKAddrs,
				SafekeeperNodeIDs: append([]string(nil), part.SafekeeperNodeIDs...),
			}, nil)
			if followErr == nil {
				break
			}
			if ctx.Err() != nil {
				break
			}
			if attempt+1 < e.followRetries {
				timer := time.NewTimer(e.followBackoff)
				select {
				case <-ctx.Done():
					timer.Stop()
				case <-timer.C:
				}
			}
		}
		if followErr != nil {
			cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), defaultExecutorBestEffortTimeout)
			_, _ = e.postJSON(cleanCtx, repURL, "/v1/admin/remove-replica", AdminRemoveReplicaRequest{
				PartitionID: part.PartitionID,
			}, nil)
			cancel()
			dropped = append(dropped, repID)
		}
	}
	sort.Strings(dropped)
	return controlplane.PromoteReplicaResult{DroppedReplicaIDs: dropped}, nil
}

// AddReplica mounts a new warm standby PartitionHost on nodeID.
func (e *RemoteClusterExecutor) AddReplica(ctx context.Context, part *controlplane.PartitionDescriptor, nodeID string) error {
	if part == nil {
		return fmt.Errorf("%w: partition descriptor is nil", controlplane.ErrInvalidArgument)
	}
	st, err := e.loadState(ctx)
	if err != nil {
		return err
	}
	nodeURL, _, err := e.nodeHTTPURL(st, nodeID)
	if err != nil {
		return err
	}

	var skAddrs []string
	if part.Tier == controlplane.TierHot || part.Tier == controlplane.TierSelfHosted {
		skAddrs, err = e.resolveSafekeeperURLs(st, part.SafekeeperNodeIDs)
		if err != nil {
			return err
		}
	}

	_, err = e.postJSON(ctx, nodeURL, "/v1/admin/mount", AdminMountRequest{
		PartitionID:       part.PartitionID,
		Epoch:             part.Epoch,
		Tier:              part.Tier,
		Role:              virtuallog.RoleFollower,
		SafekeeperAddrs:   skAddrs,
		SafekeeperNodeIDs: append([]string(nil), part.SafekeeperNodeIDs...),
		Prefix:            e.partitionPrefix(part.PartitionID),
	}, nil)
	return err
}

// RemoveReplica stops and reclaims the warm standby replica on nodeID.
// If nodeID is marked NodeDead in ClusterState and is unreachable on the
// network, RemoveReplica treats it as already reclaimed so dead-replica
// replacement and tier demotion do not wedge.
func (e *RemoteClusterExecutor) RemoveReplica(ctx context.Context, part *controlplane.PartitionDescriptor, nodeID string) error {
	if part == nil {
		return fmt.Errorf("%w: partition descriptor is nil", controlplane.ErrInvalidArgument)
	}
	st, err := e.loadState(ctx)
	if err != nil {
		return err
	}
	nodeURL, nd, err := e.nodeHTTPURL(st, nodeID)
	if err != nil {
		if errors.Is(err, controlplane.ErrNotFound) {
			return nil
		}
		return err
	}

	reqCtx := ctx
	var cancel context.CancelFunc
	if nd.Health == controlplane.NodeDead {
		reqCtx, cancel = context.WithTimeout(ctx, defaultExecutorBestEffortTimeout)
		defer cancel()
	}

	_, err = e.postJSON(reqCtx, nodeURL, "/v1/admin/remove-replica", AdminRemoveReplicaRequest{
		PartitionID: part.PartitionID,
	}, nil)
	if err != nil && nd.Health == controlplane.NodeDead {
		var httpErr *remoteHTTPError
		if !errors.As(err, &httpErr) {
			// Dead node is genuinely unreachable; treat replica as gone.
			return nil
		}
	}
	return err
}

// DemoteToCold transitions the partition primary from Hot to Cold (s3cas) at
// nextEpoch, preserving WrapIrreversible on post-seal failures.
func (e *RemoteClusterExecutor) DemoteToCold(ctx context.Context, part *controlplane.PartitionDescriptor, nextEpoch uint64) error {
	if part == nil {
		return fmt.Errorf("%w: partition descriptor is nil", controlplane.ErrInvalidArgument)
	}
	st, err := e.loadState(ctx)
	if err != nil {
		return err
	}
	primURL, _, err := e.nodeHTTPURL(st, part.PrimaryNodeID)
	if err != nil {
		return err
	}

	prevSKAddrs, _ := e.resolveSafekeeperURLs(st, part.SafekeeperNodeIDs)
	sent, err := e.postJSON(ctx, primURL, "/v1/admin/demote-to-cold", AdminDemoteToColdRequest{
		PartitionID:         part.PartitionID,
		NextEpoch:           nextEpoch,
		Prefix:              e.partitionPrefix(part.PartitionID),
		PrevEpoch:           part.Epoch,
		PrevSafekeeperAddrs: prevSKAddrs,
	}, nil)
	if err != nil {
		if isAmbiguousTransitionError(sent, err) {
			return controlplane.WrapIrreversible(err)
		}
		return err
	}
	return nil
}

// PromoteToHot opens the nextEpoch Safekeeper Raft group across safekeeperIDs
// and transitions the partition primary from Cold to Hot, preserving
// WrapIrreversible on post-seal failures.
func (e *RemoteClusterExecutor) PromoteToHot(ctx context.Context, part *controlplane.PartitionDescriptor, safekeeperIDs []string, nextEpoch uint64) error {
	if part == nil {
		return fmt.Errorf("%w: partition descriptor is nil", controlplane.ErrInvalidArgument)
	}
	st, err := e.loadState(ctx)
	if err != nil {
		return err
	}
	skAddrs, err := e.openSafekeeperGroup(ctx, st, part.PartitionID, nextEpoch, safekeeperIDs, true)
	if err != nil {
		return err
	}
	primURL, _, err := e.nodeHTTPURL(st, part.PrimaryNodeID)
	if err != nil {
		return err
	}

	sent, err := e.postJSON(ctx, primURL, "/v1/admin/promote-to-hot", AdminPromoteToHotRequest{
		PartitionID:       part.PartitionID,
		NextEpoch:         nextEpoch,
		SafekeeperAddrs:   skAddrs,
		SafekeeperNodeIDs: append([]string(nil), safekeeperIDs...),
		PrevEpoch:         part.Epoch,
		Prefix:            e.partitionPrefix(part.PartitionID),
	}, nil)
	if err != nil {
		if isAmbiguousTransitionError(sent, err) {
			return controlplane.WrapIrreversible(err)
		}
		return err
	}
	return nil
}

// ReplaceSafekeeper executes online two-phase ConfChangeV2 replacement of
// oldNodeID with newNodeID for (part.PartitionID, part.Epoch):
//  1. Opens the group in Join mode on newNodeID seeded with surviving peers.
//  2. Executes AddLearner(newNodeID) via surviving Safekeepers (falling back
//     to legacy AddVoter ONLY if all surviving endpoints return plain HTTP 404
//     route-not-found).
//  3. Waits for catch-up and executes PromoteLearner(newNodeID) once caught up
//     (polling on HTTP 409 learner_lagging outside any MetadataStore locks).
//  4. Executes RemoveNode(oldNodeID) via surviving Safekeepers (wrapping any
//     post-membership-change failure with WrapIrreversible).
//  5. Refreshes Safekeeper URLs on the mounted compute nodes.
func (e *RemoteClusterExecutor) ReplaceSafekeeper(ctx context.Context, part *controlplane.PartitionDescriptor, oldNodeID, newNodeID string) error {
	if part == nil {
		return fmt.Errorf("%w: partition descriptor is nil", controlplane.ErrInvalidArgument)
	}
	if newNodeID == "" || oldNodeID == newNodeID {
		return fmt.Errorf("%w: invalid safekeeper replacement %q -> %q", controlplane.ErrInvalidArgument, oldNodeID, newNodeID)
	}
	if oldNodeID == "" && part.Tier != controlplane.TierHot && part.Tier != controlplane.TierSelfHosted {
		return fmt.Errorf("%w: add-only safekeeper repair requires hot or self-hosted partition", controlplane.ErrInvalidArgument)
	}
	st, err := e.loadState(ctx)
	if err != nil {
		return err
	}

	newHTTP, newND, err := e.nodeHTTPURL(st, newNodeID)
	if err != nil {
		return err
	}
	newRaftAddr := strings.TrimSpace(newND.SafekeeperAddr)
	if newRaftAddr == "" {
		return fmt.Errorf("%w: new safekeeper %q missing safekeeper_addr", controlplane.ErrInvalidArgument, newNodeID)
	}
	newRaftID := e.resolveSafekeeperRaftID(ctx, newHTTP, newNodeID)
	if newRaftID == 0 {
		return fmt.Errorf("%w: new safekeeper %q resolved raft_id 0", controlplane.ErrInvalidArgument, newNodeID)
	}

	var oldRaftAddr string
	if oldNodeID != "" {
		if oldND := st.Nodes[oldNodeID]; oldND != nil {
			oldRaftAddr = strings.TrimSpace(oldND.SafekeeperAddr)
		}
	}

	type survivingSK struct {
		cpID     string
		httpURL  string
		raftAddr string
		raftID   uint64
	}
	var survivors []survivingSK
	seedPeers := map[uint64]string{newRaftID: newRaftAddr}
	seedOwners := map[uint64]string{newRaftID: newNodeID}
	for _, skID := range part.SafekeeperNodeIDs {
		if skID == oldNodeID || skID == newNodeID {
			continue
		}
		u, nd, uerr := e.nodeHTTPURL(st, skID)
		if uerr != nil {
			continue
		}
		rID := e.resolveSafekeeperRaftID(ctx, u, skID)
		if prevOwner, dup := seedOwners[rID]; rID > 0 && dup && prevOwner != skID {
			return fmt.Errorf("%w: duplicate raft_id %d for safekeepers %q and %q", controlplane.ErrInvalidArgument, rID, prevOwner, skID)
		}
		rAddr := strings.TrimSpace(nd.SafekeeperAddr)
		if rID > 0 && rAddr != "" {
			seedPeers[rID] = rAddr
			seedOwners[rID] = skID
		}
		survivors = append(survivors, survivingSK{
			cpID:     skID,
			httpURL:  u,
			raftAddr: rAddr,
			raftID:   rID,
		})
	}
	if len(survivors) == 0 {
		return fmt.Errorf("replace safekeeper %q -> %q: no surviving safekeepers in %v", oldNodeID, newNodeID, part.SafekeeperNodeIDs)
	}

	// Step 1: Query current members from a surviving Safekeeper first so we
	// resolve oldRaftID and reject raft_id collisions BEFORE mutating any node.
	var (
		membersResp SafekeeperMembersResponse
		haveMembers bool
		memberErr   error
	)
	q := url.Values{}
	q.Set("partition", part.PartitionID)
	q.Set("epoch", strconv.FormatUint(part.Epoch, 10))
	for _, s := range survivors {
		_, memberErr = e.getJSON(ctx, s.httpURL+"/v1/safekeeper/members?"+q.Encode(), &membersResp)
		if memberErr == nil {
			haveMembers = true
			break
		}
	}

	if !haveMembers {
		return fmt.Errorf("query safekeeper members for partition %q epoch %d before replacing %q: %w", part.PartitionID, part.Epoch, oldNodeID, memberErr)
	}

	knownOtherIDs := make(map[uint64]struct{}, len(survivors)+1)
	knownOtherIDs[newRaftID] = struct{}{}
	for _, s := range survivors {
		if s.raftID > 0 {
			knownOtherIDs[s.raftID] = struct{}{}
		}
	}

	var (
		oldRaftID         uint64
		oldAlreadyRemoved bool
	)
	if oldNodeID == "" {
		oldAlreadyRemoved = true
	} else {
		var rerr error
		oldRaftID, oldAlreadyRemoved, rerr = e.resolveOldSafekeeperRaftID(oldNodeID, oldRaftAddr, newRaftID, knownOtherIDs, membersResp.Members)
		if rerr != nil {
			return rerr
		}
		if !oldAlreadyRemoved && newRaftID == oldRaftID {
			return fmt.Errorf("%w: new safekeeper %q collides with old safekeeper %q on raft_id %d", controlplane.ErrInvalidArgument, newNodeID, oldNodeID, newRaftID)
		}
	}

	// Step 2: Open the group on the replacement Safekeeper in join mode (pre-ConfChange).
	joinTrue := true
	if _, err := e.postJSON(ctx, newHTTP, "/v1/safekeeper/open-group", SafekeeperOpenGroupRequest{
		PartitionID: part.PartitionID,
		Epoch:       part.Epoch,
		Peers:       seedPeers,
		Join:        &joinTrue,
	}, nil); err != nil {
		return fmt.Errorf("open join group on replacement safekeeper %q: %w", newNodeID, err)
	}

	hasNew := false
	newIsLearner := false
	hasOld := false
	for _, m := range membersResp.Members {
		if m.ID == newRaftID {
			hasNew = true
			newIsLearner = m.IsLearner
		}
		if !oldAlreadyRemoved && m.ID == oldRaftID {
			hasOld = true
		}
	}

	isRouteNotFound := func(err error) bool {
		var httpErr *remoteHTTPError
		if !errors.As(err, &httpErr) {
			return false
		}
		switch httpErr.StatusCode {
		case http.StatusNotFound, http.StatusMethodNotAllowed, http.StatusNotImplemented:
			return !httpErr.DecodedAppError
		case http.StatusBadRequest:
			return httpErr.DecodedAppError &&
				httpErr.Code == errCodeInvalidRequest &&
				strings.Contains(httpErr.Message, "expected /v1/safekeeper/{partition}/{epoch}/{action}")
		default:
			return false
		}
	}

	// Step 3a: AddLearner(newRaftID, newRaftAddr) on surviving Safekeepers
	// (falling back to legacy AddVoter ONLY when every survivor returns plain
	// HTTP 404 route-not-found, preserving backward compatibility with older
	// daemons and mock servers). Track whether any attempt reached a remote
	// Safekeeper with an indeterminate outcome (timeout/EOF/5xx/irreversible):
	// if membership admission cannot be confirmed, fail closed with
	// WrapIrreversible so the controller never rolls back metadata while Raft
	// membership may have changed.
	if !hasNew {
		var (
			addErr                error
			added                 bool
			anyIrreversibleOrSent bool
			allRouteNotFound      = true
		)
		for _, s := range survivors {
			var sent bool
			sent, addErr = e.postJSON(ctx, s.httpURL, "/v1/safekeeper/add-learner", SafekeeperAddLearnerRequest{
				PartitionID: part.PartitionID,
				Epoch:       part.Epoch,
				NodeID:      newRaftID,
				Addr:        newRaftAddr,
			}, nil)
			if addErr == nil {
				added = true
				hasNew = true
				newIsLearner = true
				allRouteNotFound = false
				break
			}
			if !isRouteNotFound(addErr) {
				allRouteNotFound = false
				var httpErr *remoteHTTPError
				if isAmbiguousTransitionError(sent, addErr) ||
					(sent && errors.As(addErr, &httpErr) && httpErr.StatusCode >= 500) {
					anyIrreversibleOrSent = true
				}
			}
		}

		if !added && allRouteNotFound {
			// Legacy fallback: remote servers do not expose /v1/safekeeper/add-learner.
			for _, s := range survivors {
				var sent bool
				sent, addErr = e.postJSON(ctx, s.httpURL, "/v1/safekeeper/add-voter", SafekeeperAddVoterRequest{
					PartitionID: part.PartitionID,
					Epoch:       part.Epoch,
					NodeID:      newRaftID,
					Addr:        newRaftAddr,
				}, nil)
				if addErr == nil {
					added = true
					hasNew = true
					newIsLearner = false
					break
				}
				var httpErr *remoteHTTPError
				if isAmbiguousTransitionError(sent, addErr) ||
					(sent && errors.As(addErr, &httpErr) && httpErr.StatusCode >= 500) {
					anyIrreversibleOrSent = true
				}
			}
		}

		if !added {
			// Best-effort check if newRaftID actually committed on a survivor
			// despite an earlier ambiguous response. Note that absence in
			// Members() does NOT prove an in-flight Raft ConfChangeV2 was
			// abandoned, so any ambiguous post-send attempt still fails closed
			// as irreversible.
			confirmedPresent := false
			for _, s := range survivors {
				var checkResp SafekeeperMembersResponse
				checkCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), defaultExecutorBestEffortTimeout)
				_, cerr := e.getJSON(checkCtx, s.httpURL+"/v1/safekeeper/members?"+q.Encode(), &checkResp)
				cancel()
				if cerr == nil {
					for _, m := range checkResp.Members {
						if m.ID == newRaftID {
							confirmedPresent = true
							hasNew = true
							newIsLearner = m.IsLearner
							break
						}
					}
					if confirmedPresent {
						break
					}
				}
			}
			if !confirmedPresent {
				opName := "add-learner"
				if allRouteNotFound {
					opName = "add-voter"
				}
				wrapped := fmt.Errorf("safekeeper %s %q (raft_id=%d): %w", opName, newNodeID, newRaftID, addErr)
				if anyIrreversibleOrSent {
					return controlplane.WrapIrreversible(wrapped)
				}
				return wrapped
			}
		}
	}

	// Step 3b: WaitCaughtUp + PromoteLearner(newRaftID) once the learner is
	// admitted. Enforce a bounded catch-up deadline (e.promoteTimeout, or
	// tighter caller ctx deadline) and fail fast on terminal non-retryable HTTP
	// responses so a wedged learner or auth/seal error never stalls
	// ReconcileOnce indefinitely. Because newRaftID is now committed in
	// ConfState.Learners, any failure or timeout here is wrapped with
	// WrapIrreversible so recovery resumes idempotently at PromoteLearner
	// without rolling back metadata.
	if hasNew && newIsLearner {
		isTerminalPromoteError := func(err error) bool {
			var httpErr *remoteHTTPError
			if !errors.As(err, &httpErr) {
				return false
			}
			switch httpErr.StatusCode {
			case http.StatusBadRequest,
				http.StatusUnauthorized,
				http.StatusForbidden,
				http.StatusNotFound:
				return true
			case http.StatusConflict:
				return httpErr.Code == errCodeEpochSealed || httpErr.Code == errCodeNodeEvicted
			default:
				return false
			}
		}

		baseCtx := ctx
		if baseCtx == nil {
			baseCtx = context.Background()
		}
		promoteCtx, cancelPromote := context.WithTimeout(baseCtx, e.promoteTimeout)
		defer cancelPromote()

		pollBackoff := 20 * time.Millisecond
		const maxPollBackoff = 100 * time.Millisecond
		var lastPromoteErr error
		promoted := false

		for !promoted {
			if err := promoteCtx.Err(); err != nil {
				if lastPromoteErr == nil {
					lastPromoteErr = err
				}
				break
			}
			sawLagging := false
			allTerminal := len(survivors) > 0
			for _, s := range survivors {
				_, perr := e.postJSON(promoteCtx, s.httpURL, "/v1/safekeeper/promote-learner", SafekeeperPromoteLearnerRequest{
					PartitionID: part.PartitionID,
					Epoch:       part.Epoch,
					NodeID:      newRaftID,
					Addr:        newRaftAddr,
				}, nil)
				if perr == nil {
					promoted = true
					newIsLearner = false
					allTerminal = false
					break
				}
				lastPromoteErr = perr
				var httpErr *remoteHTTPError
				if errors.As(perr, &httpErr) && httpErr.Code == errCodeLearnerLagging {
					sawLagging = true
					allTerminal = false
					break
				}
				if !isTerminalPromoteError(perr) {
					allTerminal = false
				}
			}
			if promoted {
				break
			}
			if allTerminal {
				break
			}
			if !sawLagging {
				// Best-effort check if another survivor already applied promotion.
				for _, s := range survivors {
					var checkResp SafekeeperMembersResponse
					checkCtx, cancel := context.WithTimeout(context.WithoutCancel(promoteCtx), defaultExecutorBestEffortTimeout)
					_, cerr := e.getJSON(checkCtx, s.httpURL+"/v1/safekeeper/members?"+q.Encode(), &checkResp)
					cancel()
					if cerr == nil {
						for _, m := range checkResp.Members {
							if m.ID == newRaftID && !m.IsLearner {
								promoted = true
								newIsLearner = false
								break
							}
						}
						if promoted {
							break
						}
					}
				}
				if promoted {
					break
				}
				if promoteCtx.Err() != nil {
					break
				}
			}
			timer := time.NewTimer(pollBackoff)
			select {
			case <-promoteCtx.Done():
				timer.Stop()
				if lastPromoteErr == nil {
					lastPromoteErr = promoteCtx.Err()
				}
				goto promoteDone
			case <-timer.C:
			}
			if pollBackoff < maxPollBackoff {
				pollBackoff *= 2
				if pollBackoff > maxPollBackoff {
					pollBackoff = maxPollBackoff
				}
			}
		}
	promoteDone:
		if !promoted {
			return controlplane.WrapIrreversible(fmt.Errorf("safekeeper promote-learner %q (raft_id=%d): %w", newNodeID, newRaftID, lastPromoteErr))
		}
	}

	// Step 4: RemoveNode(oldRaftID). Because newRaftID is now live in the
	// quorum, any failure here is irreversible and must remain PartitionMigrating.
	if hasOld {
		removeTargets := make([]string, 0, len(survivors)+1)
		for _, s := range survivors {
			removeTargets = append(removeTargets, s.httpURL)
		}
		removeTargets = append(removeTargets, newHTTP)

		var remErr error
		removed := false
		for _, baseURL := range removeTargets {
			_, remErr = e.postJSON(ctx, baseURL, "/v1/safekeeper/remove-node", SafekeeperRemoveNodeRequest{
				PartitionID: part.PartitionID,
				Epoch:       part.Epoch,
				NodeID:      oldRaftID,
			}, nil)
			if remErr == nil {
				removed = true
				break
			}
		}
		if !removed {
			return controlplane.WrapIrreversible(fmt.Errorf("safekeeper remove-node %q (raft_id=%d): %w", oldNodeID, oldRaftID, remErr))
		}
	}

	// Step 5: Refresh mounted compute nodes' RemoteSafekeeperLoglet URLs.
	// The primary MUST observe the updated Safekeeper URLs before committing
	// metadata; if updating the primary fails after ConfChangeV2 already
	// committed, fail closed as irreversible so ReconcileOnce retries
	// idempotently until the primary refreshes. Warm standby updates remain
	// best-effort.
	nextSKIDs := make([]string, 0, len(part.SafekeeperNodeIDs)+1)
	replaced := false
	for _, id := range part.SafekeeperNodeIDs {
		if oldNodeID != "" && id == oldNodeID {
			nextSKIDs = append(nextSKIDs, newNodeID)
			replaced = true
		} else {
			nextSKIDs = append(nextSKIDs, id)
		}
	}
	if !replaced {
		if !slices.Contains(nextSKIDs, newNodeID) {
			nextSKIDs = append(nextSKIDs, newNodeID)
		}
	}
	nextURLs, uerr := e.resolveSafekeeperURLs(st, nextSKIDs)
	if uerr != nil || len(nextURLs) == 0 {
		if part.PrimaryNodeID != "" {
			return controlplane.WrapIrreversible(fmt.Errorf("resolve updated safekeeper URLs %v for partition %q: %w", nextSKIDs, part.PartitionID, uerr))
		}
		return nil
	}
	updReq := AdminUpdateSafekeepersRequest{
		PartitionID:       part.PartitionID,
		Epoch:             part.Epoch,
		SafekeeperAddrs:   nextURLs,
		SafekeeperNodeIDs: nextSKIDs,
	}
	if part.PrimaryNodeID != "" {
		primURL, _, cerr := e.nodeHTTPURL(st, part.PrimaryNodeID)
		if cerr != nil {
			return controlplane.WrapIrreversible(fmt.Errorf("resolve primary %q to update safekeeper endpoints for partition %q: %w", part.PrimaryNodeID, part.PartitionID, cerr))
		}
		if _, perr := e.postJSON(ctx, primURL, "/v1/admin/update-safekeepers", updReq, nil); perr != nil {
			return controlplane.WrapIrreversible(fmt.Errorf("update primary %q safekeeper endpoints for partition %q: %w", part.PrimaryNodeID, part.PartitionID, perr))
		}
	}
	if len(part.ReplicaNodeIDs) > 0 {
		updCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), defaultExecutorBestEffortTimeout)
		for _, rid := range part.ReplicaNodeIDs {
			if rid == "" || rid == part.PrimaryNodeID {
				continue
			}
			if rURL, _, cerr := e.nodeHTTPURL(st, rid); cerr == nil {
				_, _ = e.postJSON(updCtx, rURL, "/v1/admin/update-safekeepers", updReq, nil)
			}
		}
		cancel()
	}

	return nil
}

func (e *RemoteClusterExecutor) resolveOldSafekeeperRaftID(
	oldNodeID string,
	oldRaftAddr string,
	newRaftID uint64,
	knownOtherIDs map[uint64]struct{},
	members []safekeeper.Member,
) (uint64, bool, error) {
	e.raftIDMu.RLock()
	if cached, ok := e.raftIDs[oldNodeID]; ok && cached > 0 {
		e.raftIDMu.RUnlock()
		return cached, false, nil
	}
	e.raftIDMu.RUnlock()

	if oldRaftAddr != "" {
		for _, m := range members {
			if m.Addr == oldRaftAddr && m.ID > 0 {
				e.raftIDMu.Lock()
				e.raftIDs[oldNodeID] = m.ID
				e.raftIDMu.Unlock()
				return m.ID, false, nil
			}
		}
	}

	if derived := ParseRaftNodeID(oldNodeID); derived > 0 {
		for _, m := range members {
			if m.ID == derived {
				e.raftIDMu.Lock()
				e.raftIDs[oldNodeID] = derived
				e.raftIDMu.Unlock()
				return derived, false, nil
			}
		}
	}

	// If every member in the live Raft group is already accounted for by the
	// surviving voters and newRaftID (with newRaftID confirmed present), then
	// oldNodeID was already removed on a previous attempt (e.g., before a
	// control-plane restart cleared the in-memory raftID cache).
	hasNew := false
	allAccounted := len(members) > 0
	for _, m := range members {
		if m.ID == newRaftID {
			hasNew = true
		}
		if _, ok := knownOtherIDs[m.ID]; !ok {
			allAccounted = false
			break
		}
	}
	if hasNew && allAccounted {
		return 0, true, nil
	}

	return 0, false, fmt.Errorf("%w: could not confirm raft_id for old safekeeper %q (addr=%q) in members %+v", controlplane.ErrInvalidArgument, oldNodeID, oldRaftAddr, members)
}

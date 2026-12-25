package node

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/loglet/safekeeper"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

const (
	defaultRemoteDialTimeout       = 2 * time.Second
	defaultRemoteRespHeaderTimeout = 30 * time.Second
	defaultRemoteMaxResponseBytes  = 32 << 20 // 32 MiB
	defaultEnsurePeerTimeout       = 2 * time.Second
	remoteFailoverRounds           = 2
	remoteFailoverBackoff          = 50 * time.Millisecond
)

var errResponseTooLarge = errors.New("remote safekeeper: response exceeded max size")

// RemoteSafekeeperConfig configures a RemoteSafekeeperLoglet talking over
// HTTP/JSON to a pool of standalone cmd/treedb-safekeeper daemons.
type RemoteSafekeeperConfig struct {
	PartitionID      string
	Epoch            uint64
	Addrs            []string
	Client           *http.Client
	MaxResponseBytes int64
}

// RemoteSafekeeperLoglet implements virtuallog.Loglet,
// virtuallog.LinearizableWatermarkReader, and virtuallog.PartitionIDProvider
// over HTTP/JSON against a pool of standalone SafekeeperServer daemons with
// automatic peer failover on transport/5xx errors.
type RemoteSafekeeperLoglet struct {
	partitionID      string
	epoch            uint64
	addrsMu          sync.RWMutex
	addrs            []string
	client           *http.Client
	maxResponseBytes int64
	preferredIdx     atomic.Uint64
	closed           atomic.Bool
}

var (
	_ virtuallog.Loglet                      = (*RemoteSafekeeperLoglet)(nil)
	_ virtuallog.LinearizableWatermarkReader = (*RemoteSafekeeperLoglet)(nil)
	_ virtuallog.PartitionIDProvider         = (*RemoteSafekeeperLoglet)(nil)
	_ virtuallog.LeaderTransferrer           = (*RemoteSafekeeperLoglet)(nil)
)

// NewRemoteSafekeeperLoglet validates cfg, initializes an HTTP client with
// bounded timeouts and disabled redirects, and ensures the (partition, epoch)
// Raft group is initialized across reachable Safekeeper peers.
func NewRemoteSafekeeperLoglet(ctx context.Context, cfg RemoteSafekeeperConfig) (*RemoteSafekeeperLoglet, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := ValidatePartitionID(cfg.PartitionID); err != nil {
		return nil, err
	}
	if cfg.Epoch == 0 {
		return nil, fmt.Errorf("%w: epoch must be >= 1", virtuallog.ErrInvalidConfig)
	}
	addrs, err := normalizeHTTPURLList(cfg.Addrs)
	if err != nil {
		return nil, err
	}
	if len(addrs) == 0 {
		return nil, fmt.Errorf("%w: safekeeper addrs is empty", virtuallog.ErrInvalidConfig)
	}

	client := cfg.Client
	if client == nil {
		client = newBoundedHTTPClient(defaultRemoteDialTimeout, defaultRemoteRespHeaderTimeout)
	}

	maxRespBytes := cfg.MaxResponseBytes
	if maxRespBytes <= 0 {
		maxRespBytes = defaultRemoteMaxResponseBytes
	}

	r := &RemoteSafekeeperLoglet{
		partitionID:      cfg.PartitionID,
		epoch:            cfg.Epoch,
		addrs:            addrs,
		client:           client,
		maxResponseBytes: maxRespBytes,
	}
	r.ensurePeers(ctx)
	return r, nil
}

func newBoundedHTTPClient(dialTimeout, respHeaderTimeout time.Duration) *http.Client {
	var tr *http.Transport
	if base, ok := http.DefaultTransport.(*http.Transport); ok {
		tr = base.Clone()
	} else {
		tr = &http.Transport{}
	}
	tr.DialContext = (&net.Dialer{
		Timeout:   dialTimeout,
		KeepAlive: 30 * time.Second,
	}).DialContext
	tr.TLSHandshakeTimeout = 5 * time.Second
	tr.ResponseHeaderTimeout = respHeaderTimeout
	return &http.Client{
		Transport: tr,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

// Tier returns virtuallog.TierHotSafekeeper.
func (r *RemoteSafekeeperLoglet) Tier() virtuallog.Tier {
	return virtuallog.TierHotSafekeeper
}

// Epoch returns the configured monotonic epoch.
func (r *RemoteSafekeeperLoglet) Epoch() uint64 {
	return r.epoch
}

// PartitionID returns the configured partition identifier.
func (r *RemoteSafekeeperLoglet) PartitionID() string {
	return r.partitionID
}

// Close marks the client handle closed without terminating remote daemons.
func (r *RemoteSafekeeperLoglet) Close() error {
	r.closed.Store(true)
	return nil
}

// SetAddrs atomically replaces the remote Safekeeper HTTP base URLs (e.g.
// after an online ConfChangeV2 quorum replacement).
func (r *RemoteSafekeeperLoglet) SetAddrs(addrs []string) error {
	norm, err := normalizeHTTPURLList(addrs)
	if err != nil {
		return err
	}
	if len(norm) == 0 {
		return fmt.Errorf("%w: safekeeper addrs is empty", virtuallog.ErrInvalidConfig)
	}
	r.addrsMu.Lock()
	r.addrs = norm
	r.addrsMu.Unlock()
	return nil
}

func (r *RemoteSafekeeperLoglet) snapshotAddrs() []string {
	r.addrsMu.RLock()
	out := append([]string(nil), r.addrs...)
	r.addrsMu.RUnlock()
	return out
}

// Append submits env to a healthy Safekeeper daemon, preserving IdempotencyKey
// across automatic peer failover on transport/5xx errors.
func (r *RemoteSafekeeperLoglet) Append(ctx context.Context, env replication.CommandEnvelope) (replication.Watermark, error) {
	if env.Version == 0 {
		env.Version = replication.EnvelopeVersionV1
	}
	if env.Watermark.PartitionID == "" {
		env.Watermark.PartitionID = r.partitionID
	} else if env.Watermark.PartitionID != r.partitionID {
		return replication.Watermark{}, fmt.Errorf("%w: partition %q != %q", virtuallog.ErrInvalidConfig, env.Watermark.PartitionID, r.partitionID)
	}
	if env.Watermark.Epoch == 0 {
		env.Watermark.Epoch = r.epoch
	} else if env.Watermark.Epoch < r.epoch {
		return replication.Watermark{}, fmt.Errorf("%w: envelope epoch %d < loglet epoch %d", virtuallog.ErrStaleEpoch, env.Watermark.Epoch, r.epoch)
	} else if env.Watermark.Epoch > r.epoch {
		return replication.Watermark{}, fmt.Errorf("%w: envelope epoch %d > loglet epoch %d", virtuallog.ErrFenced, env.Watermark.Epoch, r.epoch)
	}

	reqBody, err := json.Marshal(safekeeperAppendRequest{
		Version:        env.Version,
		Watermark:      env.Watermark,
		IdempotencyKey: env.IdempotencyKey,
		Payload:        env.Payload,
	})
	if err != nil {
		return replication.Watermark{}, fmt.Errorf("remote safekeeper: marshal append request: %w", err)
	}

	var resp safekeeperWatermarkResponse
	if err := r.doWithFailover(ctx, http.MethodPost, "append", "", reqBody, &resp); err != nil {
		return replication.Watermark{}, err
	}
	return resp.Watermark, nil
}

// ReadRange fetches up to limit committed records with Index >= fromIndex.
// If a response exceeds maxResponseBytes when limit > 1, ReadRange halves the
// requested page size and retries cleanly.
func (r *RemoteSafekeeperLoglet) ReadRange(ctx context.Context, fromIndex uint64, limit int) ([]virtuallog.Record, error) {
	curLimit := limit
	if curLimit <= 0 {
		curLimit = defaultReadRangeLimit
	}
	for {
		q := url.Values{}
		q.Set("from", strconv.FormatUint(fromIndex, 10))
		q.Set("limit", strconv.Itoa(curLimit))

		var resp safekeeperReadResponse
		err := r.doWithFailover(ctx, http.MethodGet, "read", q.Encode(), nil, &resp)
		if err != nil {
			if errors.Is(err, errResponseTooLarge) && curLimit > 1 {
				curLimit /= 2
				if curLimit < 1 {
					curLimit = 1
				}
				continue
			}
			return nil, err
		}

		recs := make([]virtuallog.Record, len(resp.Records))
		for i, item := range resp.Records {
			if len(item.RawEnvelope) > 0 {
				env, decErr := replication.DecodeEnvelope(item.RawEnvelope)
				if decErr != nil {
					return nil, fmt.Errorf("remote safekeeper: decode record %d envelope: %w", i, decErr)
				}
				recs[i] = virtuallog.Record{
					Watermark:      env.Watermark,
					IdempotencyKey: env.IdempotencyKey,
					Payload:        env.Payload,
					RawEnvelope:    item.RawEnvelope,
				}
				continue
			}
			recs[i] = virtuallog.Record{
				Watermark:      item.Watermark,
				IdempotencyKey: item.IdempotencyKey,
				Payload:        item.Payload,
			}
		}
		return recs, nil
	}
}

// Seal durably seals this epoch on the remote Safekeeper Raft quorum.
func (r *RemoteSafekeeperLoglet) Seal(ctx context.Context) (uint64, error) {
	var resp safekeeperSealResponse
	if err := r.doWithFailover(ctx, http.MethodPost, "seal", "", nil, &resp); err != nil {
		return 0, err
	}
	return resp.LastIndex, nil
}

// Watermark queries the committed command watermark of this epoch.
func (r *RemoteSafekeeperLoglet) Watermark(ctx context.Context) (replication.Watermark, error) {
	var resp safekeeperWatermarkResponse
	if err := r.doWithFailover(ctx, http.MethodGet, "watermark", "", nil, &resp); err != nil {
		return replication.Watermark{}, err
	}
	return resp.Watermark, nil
}

// LinearizableWatermark performs a quorum-verified ReadIndex check on the
// remote Safekeeper cluster, returning ErrEpochSealed or ErrFenced if the epoch
// is no longer active.
func (r *RemoteSafekeeperLoglet) LinearizableWatermark(ctx context.Context) (replication.Watermark, error) {
	var resp safekeeperWatermarkResponse
	if err := r.doWithFailover(ctx, http.MethodGet, "linearizable-watermark", "", nil, &resp); err != nil {
		return replication.Watermark{}, err
	}
	return resp.Watermark, nil
}

// TransferLeader transfers Raft leadership of this remote Safekeeper epoch
// quorum to targetNodeID without waiting for an election timeout.
func (r *RemoteSafekeeperLoglet) TransferLeader(ctx context.Context, targetNodeID uint64) error {
	if targetNodeID == 0 {
		return fmt.Errorf("%w: target_node_id must be >= 1", virtuallog.ErrInvalidConfig)
	}
	reqBody, err := json.Marshal(safekeeperTransferLeaderRequest{
		TargetNodeID: targetNodeID,
	})
	if err != nil {
		return fmt.Errorf("remote safekeeper: marshal transfer-leader request: %w", err)
	}
	return r.doWithFailover(ctx, http.MethodPost, "transfer-leader", "", reqBody, nil)
}

func (r *RemoteSafekeeperLoglet) endpointURL(baseURL, action, rawQuery string) string {
	u := fmt.Sprintf("%s/v1/safekeeper/%s/%d/%s", baseURL, url.PathEscape(r.partitionID), r.epoch, action)
	if rawQuery != "" {
		u += "?" + rawQuery
	}
	return u
}

func (r *RemoteSafekeeperLoglet) ensurePeers(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}
	ensureCtx, cancel := context.WithTimeout(ctx, defaultEnsurePeerTimeout)
	defer cancel()

	addrs := r.snapshotAddrs()
	var (
		wg           sync.WaitGroup
		hasLeader    atomic.Bool
		campaignMu   sync.Mutex
		campaignAddr string
	)
	for _, baseURL := range addrs {
		wg.Add(1)
		go func(addr string) {
			defer wg.Done()
			req, err := http.NewRequestWithContext(ensureCtx, http.MethodGet, r.endpointURL(addr, "status", ""), nil)
			if err != nil {
				return
			}
			resp, err := r.client.Do(req)
			if err != nil {
				return
			}
			raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				var st SafekeeperStatus
				if json.Unmarshal(raw, &st) == nil && st.LeaderID != 0 {
					hasLeader.Store(true)
				}
				campaignMu.Lock()
				if campaignAddr == "" {
					campaignAddr = addr
				}
				campaignMu.Unlock()
			}
		}(baseURL)
	}
	wg.Wait()

	// All reachable safekeeper peers have now opened the group and registered
	// their TCPTransport handlers. If no leader has been elected yet (for
	// example because node 1's startup campaign arrived before peers finished
	// opening), nudge one responsive peer to campaign immediately rather than
	// waiting a full cold ElectionTick timeout.
	if !hasLeader.Load() && campaignAddr != "" {
		req, err := http.NewRequestWithContext(ensureCtx, http.MethodGet, r.endpointURL(campaignAddr, "status", "campaign=1"), nil)
		if err == nil {
			if resp, derr := r.client.Do(req); derr == nil {
				_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
				_ = resp.Body.Close()
			}
		}
	}
}

func (r *RemoteSafekeeperLoglet) doWithFailover(
	ctx context.Context,
	method string,
	action string,
	rawQuery string,
	reqBody []byte,
	out any,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if r.closed.Load() {
		return virtuallog.ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	addrs := r.snapshotAddrs()
	n := len(addrs)
	if n == 0 {
		return errors.New("remote safekeeper: no peer addresses configured")
	}
	start := int(r.preferredIdx.Load() % uint64(n))
	var lastErr error

	for round := 0; round < remoteFailoverRounds; round++ {
		if round > 0 {
			timer := time.NewTimer(remoteFailoverBackoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
			r.ensurePeers(ctx)
			addrs = r.snapshotAddrs()
			n = len(addrs)
			if n == 0 {
				return errors.New("remote safekeeper: no peer addresses configured")
			}
			start = int(r.preferredIdx.Load() % uint64(n))
		}

		for offset := 0; offset < n; offset++ {
			if r.closed.Load() {
				return virtuallog.ErrClosed
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			idx := (start + offset) % n
			retryable, err := r.doOnce(ctx, addrs[idx], method, action, rawQuery, reqBody, out)
			if err == nil {
				r.preferredIdx.Store(uint64(idx))
				return nil
			}
			if !retryable || ctx.Err() != nil {
				return err
			}
			lastErr = err
		}
	}
	if lastErr != nil {
		return lastErr
	}
	return errors.New("remote safekeeper: all peers failed")
}

func (r *RemoteSafekeeperLoglet) doOnce(
	ctx context.Context,
	baseURL string,
	method string,
	action string,
	rawQuery string,
	reqBody []byte,
	out any,
) (retryable bool, err error) {
	var bodyReader io.Reader
	if len(reqBody) > 0 {
		bodyReader = bytes.NewReader(reqBody)
	}
	req, err := http.NewRequestWithContext(ctx, method, r.endpointURL(baseURL, action, rawQuery), bodyReader)
	if err != nil {
		return false, err
	}
	if len(reqBody) > 0 {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := r.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		return true, fmt.Errorf("remote safekeeper %s %s (%s): %w", method, action, baseURL, err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
	}()

	raw, readErr := io.ReadAll(io.LimitReader(resp.Body, r.maxResponseBytes+1))
	if readErr != nil {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		return true, fmt.Errorf("remote safekeeper read body (%s): %w", baseURL, readErr)
	}
	if int64(len(raw)) > r.maxResponseBytes {
		return false, fmt.Errorf("%w (%d bytes limit, peer %s)", errResponseTooLarge, r.maxResponseBytes, baseURL)
	}

	if resp.StatusCode == http.StatusOK {
		if out != nil {
			if err := json.Unmarshal(raw, out); err != nil {
				return false, fmt.Errorf("remote safekeeper decode %s response (%s): %w", action, baseURL, err)
			}
		}
		return false, nil
	}

	var apiErr apiErrorResponse
	_ = json.Unmarshal(raw, &apiErr)
	msg := strings.TrimSpace(apiErr.Error)
	if msg == "" {
		msg = strings.TrimSpace(string(raw))
	}

	switch {
	case resp.StatusCode == http.StatusConflict && apiErr.Code == errCodeNodeEvicted:
		// This Safekeeper peer was evicted via ConfChangeV2; fail over to a
		// surviving voter and rotate preferredIdx away from the evicted peer.
		return true, fmt.Errorf("%w (%s): %s", safekeeper.ErrNodeEvicted, baseURL, msg)
	case resp.StatusCode == http.StatusConflict && apiErr.Code == errCodeEpochSealed:
		return false, fmt.Errorf("%w: %s", virtuallog.ErrEpochSealed, msg)
	case resp.StatusCode == http.StatusConflict && apiErr.Code == errCodeStaleEpoch:
		return false, fmt.Errorf("%w: %s", virtuallog.ErrStaleEpoch, msg)
	case resp.StatusCode == http.StatusPreconditionFailed || apiErr.Code == errCodeFenced:
		return false, fmt.Errorf("%w: %s", virtuallog.ErrFenced, msg)
	case resp.StatusCode == http.StatusBadRequest:
		return false, fmt.Errorf("%w: %s", virtuallog.ErrInvalidConfig, msg)
	case resp.StatusCode == http.StatusServiceUnavailable && apiErr.Code == errCodeClosed:
		// One safekeeper daemon shutting down or restarting; fail over to another peer.
		return true, fmt.Errorf("%w (%s): %s", virtuallog.ErrClosed, baseURL, msg)
	case resp.StatusCode >= 500 || (resp.StatusCode >= 300 && resp.StatusCode < 400):
		return true, fmt.Errorf("remote safekeeper %s %s (%s): HTTP %d: %s", method, action, baseURL, resp.StatusCode, msg)
	default:
		return false, fmt.Errorf("remote safekeeper %s %s (%s): HTTP %d: %s", method, action, baseURL, resp.StatusCode, msg)
	}
}

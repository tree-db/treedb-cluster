package node

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tree-db/treedb-distributed/asyncmm"
	"github.com/tree-db/treedb-distributed/crdt"
	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

const (
	defaultAsyncCRDTRepairInterval = 30 * time.Second
	asyncCRDTHTTPTimeout           = 5 * time.Second
)

// AsyncCRDTConfig configures opt-in standalone asynchronous active-active CRDT
// replication on a TreeDB Node. Leave Region empty (the default) to disable
// async CRDTs completely with zero background goroutines or overhead.
type AsyncCRDTConfig struct {
	Region         string            `json:"region,omitempty"`
	Table          string            `json:"table,omitempty"`
	Policy         string            `json:"policy,omitempty"`
	Peers          map[string]string `json:"peers,omitempty"`
	RepairInterval *time.Duration    `json:"repair_interval,omitempty"`
}

// ParseAsyncCRDTPeers parses a comma-separated list of "region=http(s)://host:port"
// peer entries, rejecting empty regions, duplicate conflicting regions, or invalid URLs.
func ParseAsyncCRDTPeers(raw, defaultScheme string) (map[string]string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}
	out := make(map[string]string)
	for _, part := range strings.Split(trimmed, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		eq := strings.IndexByte(part, '=')
		if eq <= 0 || eq == len(part)-1 {
			return nil, fmt.Errorf("%w: invalid async-crdt peer entry %q (want region=http(s)://host:port)", virtuallog.ErrInvalidConfig, part)
		}
		region := strings.TrimSpace(part[:eq])
		rawURL := strings.TrimSpace(part[eq+1:])
		if region == "" || rawURL == "" {
			return nil, fmt.Errorf("%w: invalid async-crdt peer entry %q", virtuallog.ErrInvalidConfig, part)
		}
		normURL, err := normalizeHTTPURLWithDefaultScheme(rawURL, defaultScheme)
		if err != nil || normURL == "" {
			return nil, fmt.Errorf("%w: invalid async-crdt peer URL for region %q: %v", virtuallog.ErrInvalidConfig, region, err)
		}
		if prev, dup := out[region]; dup && prev != normURL {
			return nil, fmt.Errorf("%w: conflicting async-crdt peer URLs for region %q (%q vs %q)", virtuallog.ErrInvalidConfig, region, prev, normURL)
		}
		out[region] = normURL
	}
	return out, nil
}

func normalizeAsyncCRDTConfig(cfg AsyncCRDTConfig, defaultScheme string) (AsyncCRDTConfig, error) {
	out := AsyncCRDTConfig{
		Region: strings.TrimSpace(cfg.Region),
		Table:  strings.TrimSpace(cfg.Table),
		Policy: strings.TrimSpace(cfg.Policy),
	}
	if cfg.RepairInterval != nil {
		d := *cfg.RepairInterval
		out.RepairInterval = &d
	}
	if out.Region == "" {
		if out.Table != "" || out.Policy != "" || len(cfg.Peers) > 0 || out.RepairInterval != nil {
			return AsyncCRDTConfig{}, fmt.Errorf("%w: async_crdt.region (-async-crdt-region) is required when other async_crdt options are set", virtuallog.ErrInvalidConfig)
		}
		return AsyncCRDTConfig{}, nil
	}
	if out.Table == "" {
		out.Table = "default"
	}
	if out.Policy == "" {
		out.Policy = string(asyncmm.ConflictPolicyLWWField)
	}
	parsedPol, err := asyncmm.ParseConflictPolicy(out.Policy)
	if err != nil {
		return AsyncCRDTConfig{}, fmt.Errorf("%w: %v", virtuallog.ErrInvalidConfig, err)
	}
	out.Policy = string(parsedPol)

	if out.RepairInterval == nil {
		d := defaultAsyncCRDTRepairInterval
		out.RepairInterval = &d
	} else if *out.RepairInterval < 0 {
		return AsyncCRDTConfig{}, fmt.Errorf("%w: async_crdt.repair_interval (%s) must be >= 0", virtuallog.ErrInvalidConfig, *out.RepairInterval)
	}

	if len(cfg.Peers) > 0 {
		peersCopy := make(map[string]string, len(cfg.Peers))
		for rawRegion, rawURL := range cfg.Peers {
			region := strings.TrimSpace(rawRegion)
			if region == "" {
				return AsyncCRDTConfig{}, fmt.Errorf("%w: async_crdt peer has empty region name", virtuallog.ErrInvalidConfig)
			}
			if region == out.Region {
				return AsyncCRDTConfig{}, fmt.Errorf("%w: async_crdt peer region %q must not equal local region", virtuallog.ErrInvalidConfig, region)
			}
			normURL, err := normalizeHTTPURLWithDefaultScheme(rawURL, defaultScheme)
			if err != nil || normURL == "" {
				return AsyncCRDTConfig{}, fmt.Errorf("%w: invalid async_crdt peer URL for region %q: %v", virtuallog.ErrInvalidConfig, region, err)
			}
			if prev, dup := peersCopy[region]; dup && prev != normURL {
				return AsyncCRDTConfig{}, fmt.Errorf("%w: conflicting async_crdt peer URLs for region %q", virtuallog.ErrInvalidConfig, region)
			}
			peersCopy[region] = normURL
		}
		out.Peers = peersCopy
	}
	return out, nil
}

// AsyncCRDTWriteRequest is the strict snake_case JSON payload for POST /v1/async-crdt/write.
type AsyncCRDTWriteRequest struct {
	Key        string                     `json:"key,omitempty"`
	KeyB64     string                     `json:"key_b64,omitempty"`
	Value      string                     `json:"value,omitempty"`
	ValueB64   string                     `json:"value_b64,omitempty"`
	Deleted    bool                       `json:"deleted,omitempty"`
	Fields     map[string]json.RawMessage `json:"fields,omitempty"`
	Counters   map[string]int64           `json:"counters,omitempty"`
	SetAdds    map[string][]string        `json:"set_adds,omitempty"`
	SetRemoves map[string][]string        `json:"set_removes,omitempty"`
}

// AsyncCRDTWriteResponse is returned by POST /v1/async-crdt/write.
type AsyncCRDTWriteResponse struct {
	Seq    uint64                 `json:"seq"`
	HLC    hlc.Timestamp          `json:"hlc"`
	Region string                 `json:"region"`
	Table  string                 `json:"table"`
	Policy asyncmm.ConflictPolicy `json:"policy"`
}

// AsyncCRDTReplicateResponse is returned by POST /v1/async-crdt/replicate.
type AsyncCRDTReplicateResponse struct {
	ReceiverRegion string `json:"receiver_region"`
	AckedSeq       uint64 `json:"acked_seq"`
	Applied        int    `json:"applied"`
	Conflicts      int    `json:"conflicts"`
}

// AsyncCRDTKVEntryWire is a lossless base64-encoded CRDT key-value pair exchanged
// over POST /v1/async-crdt/merkle.
type AsyncCRDTKVEntryWire struct {
	KeyB64   string `json:"key_b64"`
	ValueB64 string `json:"value_b64"`
}

// AsyncCRDTMerkleDigestWire is the JSON representation of asyncmm.MerkleDigest.
type AsyncCRDTMerkleDigestWire struct {
	Root         string   `json:"root"`
	Branches     []string `json:"branches"`
	BucketHashes []string `json:"bucket_hashes"`
	BucketCounts []uint64 `json:"bucket_counts"`
	TotalKeys    uint64   `json:"total_keys"`
}

// AsyncCRDTMerkleRequest is the strict snake_case JSON payload for POST /v1/async-crdt/merkle.
type AsyncCRDTMerkleRequest struct {
	Op      string                 `json:"op"`
	Buckets []uint8                `json:"buckets,omitempty"`
	Entries []AsyncCRDTKVEntryWire `json:"entries,omitempty"`
}

// AsyncCRDTMerkleResponse is returned by POST /v1/async-crdt/merkle.
type AsyncCRDTMerkleResponse struct {
	Op        string                     `json:"op"`
	Digest    *AsyncCRDTMerkleDigestWire `json:"digest,omitempty"`
	Entries   []AsyncCRDTKVEntryWire     `json:"entries,omitempty"`
	Merged    int                        `json:"merged,omitempty"`
	Conflicts int                        `json:"conflicts,omitempty"`
}

// AsyncCRDTStatsResponse is returned by GET /v1/async-crdt/stats.
type AsyncCRDTStatsResponse struct {
	asyncmm.ReplicationLagStats
	RepairRoundsTotal uint64 `json:"repair_rounds_total"`
	RepairErrorsTotal uint64 `json:"repair_errors_total"`
}

type nodeAsyncCRDT struct {
	region         string
	table          string
	policy         asyncmm.ConflictPolicy
	nodeID         uint64
	peers          map[string]string
	peerNames      []string
	repairInterval time.Duration
	client         *http.Client
	maxBodyBytes   int64
	clock          *hlc.Clock
	shipper        *asyncmm.PeerReplicationShipper

	writeMu           sync.Mutex
	repairRoundsTotal atomic.Uint64
	repairErrorsTotal atomic.Uint64
}

func newNodeAsyncCRDT(cfg AsyncCRDTConfig, nodeID uint64, clk *hlc.Clock, client *http.Client, maxBodyBytes int64) (*nodeAsyncCRDT, error) {
	if cfg.Region == "" {
		return nil, nil
	}
	pol, err := asyncmm.ParseConflictPolicy(cfg.Policy)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", virtuallog.ErrInvalidConfig, err)
	}
	peersCopy := make(map[string]string, len(cfg.Peers))
	peerNames := make([]string, 0, len(cfg.Peers))
	for r, u := range cfg.Peers {
		peersCopy[r] = u
		peerNames = append(peerNames, r)
	}
	sort.Strings(peerNames)

	interval := defaultAsyncCRDTRepairInterval
	if cfg.RepairInterval != nil {
		interval = *cfg.RepairInterval
	}

	rt := &nodeAsyncCRDT{
		region:         cfg.Region,
		table:          cfg.Table,
		policy:         pol,
		nodeID:         nodeID,
		peers:          peersCopy,
		peerNames:      peerNames,
		repairInterval: interval,
		client:         client,
		maxBodyBytes:   maxBodyBytes,
		clock:          clk,
	}

	shipper, err := asyncmm.NewPeerReplicationShipper(asyncmm.ShipperConfig{
		Table:       cfg.Table,
		LocalRegion: cfg.Region,
		LocalNodeID: nodeID,
		Policy:      pol,
		Peers:       peerNames,
		Transport:   &httpAsyncCRDTTransport{rt: rt},
		Clock:       clk,
	})
	if err != nil {
		return nil, fmt.Errorf("%w: init async crdt shipper: %v", virtuallog.ErrInvalidConfig, err)
	}
	rt.shipper = shipper
	return rt, nil
}

func (rt *nodeAsyncCRDT) Close() error {
	if rt == nil || rt.shipper == nil {
		return nil
	}
	return rt.shipper.Close()
}

type httpAsyncCRDTTransport struct {
	rt *nodeAsyncCRDT
}

func (t *httpAsyncCRDTTransport) SendBatch(ctx context.Context, peerRegion string, batch asyncmm.ReplicationBatch) (asyncmm.BatchAck, error) {
	peerURL, ok := t.rt.peers[peerRegion]
	if !ok {
		return asyncmm.BatchAck{}, fmt.Errorf("%w: unknown async crdt peer %q", asyncmm.ErrInvalidConfig, peerRegion)
	}
	reqCtx, cancel := context.WithTimeout(ctx, asyncCRDTHTTPTimeout)
	defer cancel()

	var resp AsyncCRDTReplicateResponse
	if err := t.rt.postJSON(reqCtx, peerURL+"/v1/async-crdt/replicate", batch, &resp); err != nil {
		return asyncmm.BatchAck{}, err
	}
	return asyncmm.BatchAck{
		ReceiverRegion: resp.ReceiverRegion,
		AppliedMaxSeq:  resp.AckedSeq,
		MergedCount:    resp.Applied,
		ConflictsCount: resp.Conflicts,
		AppliedAt:      time.Now().UTC(),
	}, nil
}

func (rt *nodeAsyncCRDT) postJSON(ctx context.Context, url string, reqBody any, respOut any) error {
	rawReq, err := json.Marshal(reqBody)
	if err != nil {
		return fmt.Errorf("async crdt marshal request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(rawReq))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := rt.client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()

	maxResp := rt.maxBodyBytes
	if maxResp <= 0 {
		maxResp = defaultMaxBodyBytes
	}
	rawResp, err := io.ReadAll(io.LimitReader(resp.Body, maxResp+1))
	if err != nil {
		return err
	}
	if int64(len(rawResp)) > maxResp {
		return fmt.Errorf("async crdt response from %s exceeded %d bytes", url, maxResp)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("async crdt peer %s returned HTTP %d: %s", url, resp.StatusCode, strings.TrimSpace(string(rawResp)))
	}
	if respOut != nil {
		if err := json.Unmarshal(rawResp, respOut); err != nil {
			return fmt.Errorf("async crdt decode response from %s: %w", url, err)
		}
	}
	return nil
}

// httpMerklePeerAdapter implements asyncmm.MerklePeer over HTTP with strict
// fail-closed error latching so a mid-round HTTP/decode error can NEVER cause
// false convergence or partial/corrupt sync marking.
type httpMerklePeerAdapter struct {
	rt         *nodeAsyncCRDT
	ctx        context.Context
	peerRegion string
	peerURL    string
	digest     asyncmm.MerkleDigest

	errMu sync.Mutex
	err   error
}

func (a *httpMerklePeerAdapter) setErr(err error) {
	if err == nil {
		return
	}
	a.errMu.Lock()
	if a.err == nil {
		a.err = err
	}
	a.errMu.Unlock()
}

func (a *httpMerklePeerAdapter) Err() error {
	a.errMu.Lock()
	defer a.errMu.Unlock()
	return a.err
}

func (a *httpMerklePeerAdapter) RegionID() string { return a.peerRegion }

func (a *httpMerklePeerAdapter) MerkleDigest() asyncmm.MerkleDigest { return a.digest }

func (a *httpMerklePeerAdapter) BucketEntries(buckets []uint8) []asyncmm.KVEntry {
	if a.Err() != nil || len(buckets) == 0 {
		return nil
	}
	reqCtx, cancel := context.WithTimeout(a.ctx, asyncCRDTHTTPTimeout)
	defer cancel()

	var resp AsyncCRDTMerkleResponse
	err := a.rt.postJSON(reqCtx, a.peerURL+"/v1/async-crdt/merkle", AsyncCRDTMerkleRequest{
		Op:      "buckets",
		Buckets: buckets,
	}, &resp)
	if err != nil {
		a.setErr(err)
		return nil
	}
	entries, err := decodeMerkleEntriesWire(resp.Entries)
	if err != nil {
		a.setErr(err)
		return nil
	}
	return entries
}

func (a *httpMerklePeerAdapter) ApplyMerkleRepairEntries(ctx context.Context, entries []asyncmm.KVEntry) (int, int, error) {
	if err := a.Err(); err != nil {
		return 0, 0, err
	}
	reqCtx, cancel := context.WithTimeout(ctx, asyncCRDTHTTPTimeout)
	defer cancel()

	var resp AsyncCRDTMerkleResponse
	err := a.rt.postJSON(reqCtx, a.peerURL+"/v1/async-crdt/merkle", AsyncCRDTMerkleRequest{
		Op:      "apply",
		Entries: encodeMerkleEntriesWire(entries),
	}, &resp)
	if err != nil {
		a.setErr(err)
		return 0, 0, err
	}
	return resp.Merged, resp.Conflicts, nil
}

// failClosedLocalMerklePeer wraps the local shipper so that if the remote
// httpMerklePeerAdapter latched an error during BucketEntries, local
// ApplyMerkleRepairEntries immediately aborts without incrementing
// merkleSyncsTotal or calling MarkPeerSynced.
type failClosedLocalMerklePeer struct {
	local  *asyncmm.PeerReplicationShipper
	remote *httpMerklePeerAdapter
}

func (p *failClosedLocalMerklePeer) RegionID() string { return p.local.RegionID() }
func (p *failClosedLocalMerklePeer) MerkleDigest() asyncmm.MerkleDigest {
	return p.local.MerkleDigest()
}
func (p *failClosedLocalMerklePeer) BucketEntries(buckets []uint8) []asyncmm.KVEntry {
	if p.remote.Err() != nil {
		return nil
	}
	return p.local.BucketEntries(buckets)
}
func (p *failClosedLocalMerklePeer) ApplyMerkleRepairEntries(ctx context.Context, entries []asyncmm.KVEntry) (int, int, error) {
	if err := p.remote.Err(); err != nil {
		return 0, 0, err
	}
	return p.local.ApplyMerkleRepairEntries(ctx, entries)
}
func (p *failClosedLocalMerklePeer) MarkPeerSynced(peerRegion string) {
	if p.remote.Err() == nil {
		p.local.MarkPeerSynced(peerRegion)
	}
}

func (rt *nodeAsyncCRDT) fetchRemoteMerkleDigest(ctx context.Context, peerURL string) (asyncmm.MerkleDigest, error) {
	reqCtx, cancel := context.WithTimeout(ctx, asyncCRDTHTTPTimeout)
	defer cancel()

	var resp AsyncCRDTMerkleResponse
	if err := rt.postJSON(reqCtx, peerURL+"/v1/async-crdt/merkle", AsyncCRDTMerkleRequest{Op: "digest"}, &resp); err != nil {
		return asyncmm.MerkleDigest{}, err
	}
	if resp.Digest == nil {
		return asyncmm.MerkleDigest{}, errors.New("async crdt merkle digest response missing digest payload")
	}
	return decodeMerkleDigestWire(resp.Digest)
}

func (rt *nodeAsyncCRDT) repairPeerOnce(ctx context.Context, peerRegion string) (asyncmm.MerkleRepairResult, error) {
	peerURL, ok := rt.peers[peerRegion]
	if !ok {
		return asyncmm.MerkleRepairResult{}, fmt.Errorf("%w: unknown async crdt peer %q", asyncmm.ErrInvalidConfig, peerRegion)
	}
	rt.repairRoundsTotal.Add(1)

	// Step 1: Fetch remote digest with explicit ctx + error check BEFORE
	// entering DiffAndRepairBuckets so unreachable/500 peers never look like
	// empty Merkle trees.
	remoteDigest, err := rt.fetchRemoteMerkleDigest(ctx, peerURL)
	if err != nil {
		rt.repairErrorsTotal.Add(1)
		return asyncmm.MerkleRepairResult{}, err
	}

	remoteAdapter := &httpMerklePeerAdapter{
		rt:         rt,
		ctx:        ctx,
		peerRegion: peerRegion,
		peerURL:    peerURL,
		digest:     remoteDigest,
	}
	localAdapter := &failClosedLocalMerklePeer{
		local:  rt.shipper,
		remote: remoteAdapter,
	}

	res, err := asyncmm.DiffAndRepairBuckets(ctx, localAdapter, remoteAdapter, nil)
	if err != nil {
		rt.repairErrorsTotal.Add(1)
		return asyncmm.MerkleRepairResult{}, err
	}
	if aerr := remoteAdapter.Err(); aerr != nil {
		rt.repairErrorsTotal.Add(1)
		return asyncmm.MerkleRepairResult{}, aerr
	}
	return res, nil
}

func (n *Node) startAsyncCRDTLoops() {
	if n == nil || n.asyncCRDT == nil || n.baseCtx == nil {
		return
	}
	n.asyncCRDT.shipper.Start(n.baseCtx)
	if n.asyncCRDT.repairInterval <= 0 || len(n.asyncCRDT.peerNames) == 0 {
		return
	}
	n.bgWG.Add(1)
	go func() {
		defer n.bgWG.Done()
		ticker := time.NewTicker(n.asyncCRDT.repairInterval)
		defer ticker.Stop()
		for {
			select {
			case <-n.baseCtx.Done():
				return
			case <-ticker.C:
				for _, peer := range n.asyncCRDT.peerNames {
					if n.baseCtx.Err() != nil {
						return
					}
					_, _ = n.asyncCRDT.repairPeerOnce(n.baseCtx, peer)
				}
			}
		}
	}()
}

// AsyncCRDT returns the node's opt-in PeerReplicationShipper, or nil when
// async active-active replication is disabled.
func (n *Node) AsyncCRDT() *asyncmm.PeerReplicationShipper {
	if n == nil || n.asyncCRDT == nil {
		return nil
	}
	return n.asyncCRDT.shipper
}

// RepairAsyncCRDTPeer triggers one fail-closed HTTP Range Merkle anti-entropy
// round against peerRegion.
func (n *Node) RepairAsyncCRDTPeer(ctx context.Context, peerRegion string) (asyncmm.MerkleRepairResult, error) {
	if n == nil || n.asyncCRDT == nil {
		return asyncmm.MerkleRepairResult{}, fmt.Errorf("%w: async crdt is disabled on this node", virtuallog.ErrInvalidConfig)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return n.asyncCRDT.repairPeerOnce(ctx, strings.TrimSpace(peerRegion))
}

func (n *Node) handleV1AsyncCRDTWrite(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
		return
	}
	if n.asyncCRDT == nil {
		writeAPIError(w, http.StatusNotImplemented, errCodeInvalidRequest, "async active-active CRDT replication is disabled on this node")
		return
	}
	var req AsyncCRDTWriteRequest
	if err := decodeStrictJSONBody(w, r, n.cfg.MaxBodyBytes, &req); err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	key, err := decodeRequiredWireKey("key", req.Key, req.KeyB64)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, err.Error())
		return
	}

	rt := n.asyncCRDT
	rt.writeMu.Lock()
	encoded, err := rt.encodeLocalWriteLocked(key, req)
	if err != nil {
		rt.writeMu.Unlock()
		writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, err.Error())
		return
	}
	mut, err := rt.shipper.ApplyLocalWrite(r.Context(), key, encoded)
	rt.writeMu.Unlock()
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, asyncmm.ErrInvalidMutation) || errors.Is(err, asyncmm.ErrInvalidPayload) || errors.Is(err, asyncmm.ErrInvalidPolicy) {
			status = http.StatusBadRequest
		}
		writeAPIError(w, status, errCodeInvalidRequest, err.Error())
		return
	}

	writeJSON(w, http.StatusOK, AsyncCRDTWriteResponse{
		Seq:    mut.Seq,
		HLC:    mut.HLC,
		Region: rt.region,
		Table:  rt.table,
		Policy: rt.policy,
	})
}

func (rt *nodeAsyncCRDT) encodeLocalWriteLocked(key []byte, req AsyncCRDTWriteRequest) ([]byte, error) {
	ts := resolveQueryReadTS(rt.clock, nil)
	stamp := crdt.OriginStamp{
		Timestamp: ts,
		RegionID:  rt.region,
		NodeID:    rt.nodeID,
	}

	switch rt.policy {
	case asyncmm.ConflictPolicyLWWRow:
		if len(req.Fields) > 0 || len(req.Counters) > 0 || len(req.SetAdds) > 0 || len(req.SetRemoves) > 0 {
			return nil, errors.New("LWW_ROW policy accepts only value/value_b64/deleted (not fields/counters/set_adds/set_removes)")
		}
		if req.Value != "" && req.ValueB64 != "" {
			return nil, errors.New("specify either value or value_b64, not both")
		}
		var payload []byte
		if req.ValueB64 != "" {
			var err error
			payload, err = base64.StdEncoding.DecodeString(req.ValueB64)
			if err != nil {
				return nil, fmt.Errorf("invalid value_b64: %v", err)
			}
		} else if req.Value != "" {
			payload = []byte(req.Value)
		}
		return crdt.EncodeWholeRow(crdt.WholeRowLWW{
			Stamp:   stamp,
			Deleted: req.Deleted,
			Payload: payload,
		}), nil

	case asyncmm.ConflictPolicyLWWField:
		if req.Value != "" || req.ValueB64 != "" || len(req.Counters) > 0 || len(req.SetAdds) > 0 || len(req.SetRemoves) > 0 {
			return nil, errors.New("LWW_FIELD policy accepts only fields/deleted (not value/counters/set_adds/set_removes)")
		}
		env, err := buildFieldLWWEnvelope(req.Fields, req.Deleted, stamp)
		if err != nil {
			return nil, err
		}
		return crdt.EncodeFieldLWW(env), nil

	case asyncmm.ConflictPolicyCRDT:
		if req.Value != "" || req.ValueB64 != "" {
			return nil, errors.New("CRDT policy accepts fields, counters, set_adds, set_removes, and deleted (not raw value)")
		}
		if !req.Deleted && len(req.Fields) == 0 && len(req.Counters) == 0 && len(req.SetAdds) == 0 && len(req.SetRemoves) == 0 {
			return nil, errors.New("CRDT write requires at least one of fields, counters, set_adds, set_removes, or deleted")
		}
		var comp asyncmm.CompositeCRDT
		if existing, ok := rt.shipper.Get(key); ok && len(existing) > 0 {
			if decoded, err := asyncmm.DecodeCompositeCRDT(existing); err == nil {
				comp = decoded
			}
		}
		if req.Deleted || len(req.Fields) > 0 {
			env, err := buildFieldLWWEnvelope(req.Fields, req.Deleted, stamp)
			if err != nil {
				return nil, err
			}
			comp.Fields = crdt.MergeFieldLWW(comp.Fields, env)
		}
		if len(req.Counters) > 0 {
			if comp.Counters == nil {
				comp.Counters = make(map[string]crdt.PNCounter, len(req.Counters))
			}
			for name, delta := range req.Counters {
				if strings.TrimSpace(name) == "" {
					return nil, errors.New("counter name must be non-empty")
				}
				c := comp.Counters[name]
				c.Add(rt.region, rt.nodeID, delta)
				comp.Counters[name] = c
			}
		}
		if len(req.SetAdds) > 0 || len(req.SetRemoves) > 0 {
			if comp.Sets == nil {
				comp.Sets = make(map[string]crdt.ORSet, len(req.SetAdds)+len(req.SetRemoves))
			}
			for name, elems := range req.SetAdds {
				if strings.TrimSpace(name) == "" {
					return nil, errors.New("set_adds name must be non-empty")
				}
				s := comp.Sets[name]
				for _, elem := range elems {
					tag := crdt.OriginStamp{
						Timestamp: resolveQueryReadTS(rt.clock, nil),
						RegionID:  rt.region,
						NodeID:    rt.nodeID,
					}
					s.Add([]byte(elem), tag)
				}
				comp.Sets[name] = s
			}
			for name, elems := range req.SetRemoves {
				if strings.TrimSpace(name) == "" {
					return nil, errors.New("set_removes name must be non-empty")
				}
				s := comp.Sets[name]
				for _, elem := range elems {
					s.Remove([]byte(elem), resolveQueryReadTS(rt.clock, nil))
				}
				comp.Sets[name] = s
			}
		}
		return asyncmm.EncodeCompositeCRDT(comp), nil

	default:
		return nil, fmt.Errorf("unsupported conflict policy %q", rt.policy)
	}
}

func buildFieldLWWEnvelope(fields map[string]json.RawMessage, deleted bool, stamp crdt.OriginStamp) (crdt.FieldLWWEnvelope, error) {
	if deleted {
		if len(fields) > 0 {
			return crdt.FieldLWWEnvelope{}, errors.New("cannot supply fields alongside deleted=true")
		}
		return crdt.FieldLWWEnvelope{RowDeleteStamp: stamp}, nil
	}
	if len(fields) == 0 {
		return crdt.FieldLWWEnvelope{}, errors.New("fields must be non-empty when deleted=false")
	}
	rawFields := make(map[string][]byte, len(fields))
	var compactBuf bytes.Buffer
	for k, v := range fields {
		if strings.TrimSpace(k) == "" {
			return crdt.FieldLWWEnvelope{}, errors.New("field name must be non-empty")
		}
		compactBuf.Reset()
		if err := json.Compact(&compactBuf, v); err != nil {
			return crdt.FieldLWWEnvelope{}, fmt.Errorf("invalid JSON value for field %q: %v", k, err)
		}
		rawFields[k] = append([]byte(nil), compactBuf.Bytes()...)
	}
	return crdt.NewFieldLWW(rawFields, stamp), nil
}

func decodeRequiredWireKey(field, rawStr, b64 string) ([]byte, error) {
	key, err := decodeWireKey(field, rawStr, b64)
	if err != nil {
		return nil, err
	}
	if len(key) == 0 {
		return nil, fmt.Errorf("%s (or %s_b64) is required", field, field)
	}
	return key, nil
}

func (n *Node) handleV1AsyncCRDTReplicate(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
		return
	}
	if n.asyncCRDT == nil {
		writeAPIError(w, http.StatusNotImplemented, errCodeInvalidRequest, "async active-active CRDT replication is disabled on this node")
		return
	}
	var batch asyncmm.ReplicationBatch
	if err := decodeStrictJSONBody(w, r, n.cfg.MaxBodyBytes, &batch); err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	ack, err := n.asyncCRDT.shipper.ApplyRemoteMergeBatch(r.Context(), batch)
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, asyncmm.ErrInvalidMutation) || errors.Is(err, asyncmm.ErrInvalidPayload) || errors.Is(err, asyncmm.ErrInvalidPolicy) {
			status = http.StatusBadRequest
		}
		writeAPIError(w, status, errCodeInvalidRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, AsyncCRDTReplicateResponse{
		ReceiverRegion: ack.ReceiverRegion,
		AckedSeq:       ack.AppliedMaxSeq,
		Applied:        ack.MergedCount,
		Conflicts:      ack.ConflictsCount,
	})
}

func (n *Node) handleV1AsyncCRDTMerkle(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
		return
	}
	if n.asyncCRDT == nil {
		writeAPIError(w, http.StatusNotImplemented, errCodeInvalidRequest, "async active-active CRDT replication is disabled on this node")
		return
	}
	var req AsyncCRDTMerkleRequest
	if err := decodeStrictJSONBody(w, r, n.cfg.MaxBodyBytes, &req); err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	switch strings.ToLower(strings.TrimSpace(req.Op)) {
	case "digest":
		d := n.asyncCRDT.shipper.MerkleDigest()
		wireDigest := encodeMerkleDigestWire(d)
		writeJSON(w, http.StatusOK, AsyncCRDTMerkleResponse{
			Op:     "digest",
			Digest: &wireDigest,
		})
	case "buckets":
		entries := n.asyncCRDT.shipper.BucketEntries(req.Buckets)
		writeJSON(w, http.StatusOK, AsyncCRDTMerkleResponse{
			Op:      "buckets",
			Entries: encodeMerkleEntriesWire(entries),
		})
	case "apply":
		entries, err := decodeMerkleEntriesWire(req.Entries)
		if err != nil {
			writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, err.Error())
			return
		}
		merged, conflicts, err := n.asyncCRDT.shipper.ApplyMerkleRepairEntries(r.Context(), entries)
		if err != nil {
			status := http.StatusInternalServerError
			if errors.Is(err, asyncmm.ErrInvalidPayload) || errors.Is(err, asyncmm.ErrInvalidPolicy) {
				status = http.StatusBadRequest
			}
			writeAPIError(w, status, errCodeInvalidRequest, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, AsyncCRDTMerkleResponse{
			Op:        "apply",
			Merged:    merged,
			Conflicts: conflicts,
		})
	default:
		writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, fmt.Sprintf("unsupported merkle op %q (want digest, buckets, or apply)", req.Op))
	}
}

func (n *Node) handleV1AsyncCRDTStats(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
		return
	}
	if n.asyncCRDT == nil {
		writeAPIError(w, http.StatusNotImplemented, errCodeInvalidRequest, "async active-active CRDT replication is disabled on this node")
		return
	}
	writeJSON(w, http.StatusOK, AsyncCRDTStatsResponse{
		ReplicationLagStats: n.asyncCRDT.shipper.LagStats(),
		RepairRoundsTotal:   n.asyncCRDT.repairRoundsTotal.Load(),
		RepairErrorsTotal:   n.asyncCRDT.repairErrorsTotal.Load(),
	})
}

func encodeMerkleDigestWire(d asyncmm.MerkleDigest) AsyncCRDTMerkleDigestWire {
	branches := make([]string, asyncmm.NumMerkleBranches)
	for i := range d.Branches {
		branches[i] = hex.EncodeToString(d.Branches[i][:])
	}
	buckets := make([]string, asyncmm.NumMerkleBuckets)
	counts := make([]uint64, asyncmm.NumMerkleBuckets)
	for i := range d.BucketHashes {
		buckets[i] = hex.EncodeToString(d.BucketHashes[i][:])
		counts[i] = d.BucketCounts[i]
	}
	return AsyncCRDTMerkleDigestWire{
		Root:         hex.EncodeToString(d.Root[:]),
		Branches:     branches,
		BucketHashes: buckets,
		BucketCounts: counts,
		TotalKeys:    d.TotalKeys,
	}
}

func decodeMerkleDigestWire(w *AsyncCRDTMerkleDigestWire) (asyncmm.MerkleDigest, error) {
	if len(w.Branches) != asyncmm.NumMerkleBranches ||
		len(w.BucketHashes) != asyncmm.NumMerkleBuckets ||
		len(w.BucketCounts) != asyncmm.NumMerkleBuckets {
		return asyncmm.MerkleDigest{}, errors.New("invalid merkle digest dimensions")
	}
	var out asyncmm.MerkleDigest
	if err := decodeHexDigest16(w.Root, &out.Root); err != nil {
		return asyncmm.MerkleDigest{}, fmt.Errorf("invalid merkle root: %w", err)
	}
	for i, s := range w.Branches {
		if err := decodeHexDigest16(s, &out.Branches[i]); err != nil {
			return asyncmm.MerkleDigest{}, fmt.Errorf("invalid merkle branch[%d]: %w", i, err)
		}
	}
	for i, s := range w.BucketHashes {
		if err := decodeHexDigest16(s, &out.BucketHashes[i]); err != nil {
			return asyncmm.MerkleDigest{}, fmt.Errorf("invalid merkle bucket[%d]: %w", i, err)
		}
		out.BucketCounts[i] = w.BucketCounts[i]
	}
	out.TotalKeys = w.TotalKeys
	return out, nil
}

func decodeHexDigest16(raw string, dst *asyncmm.Digest) error {
	b, err := hex.DecodeString(strings.TrimSpace(raw))
	if err != nil {
		return err
	}
	if len(b) != len(dst) {
		return fmt.Errorf("digest length %d != %d", len(b), len(dst))
	}
	copy(dst[:], b)
	return nil
}

func encodeMerkleEntriesWire(entries []asyncmm.KVEntry) []AsyncCRDTKVEntryWire {
	out := make([]AsyncCRDTKVEntryWire, len(entries))
	for i, ent := range entries {
		out[i] = AsyncCRDTKVEntryWire{
			KeyB64:   base64.StdEncoding.EncodeToString(ent.Key),
			ValueB64: base64.StdEncoding.EncodeToString(ent.Value),
		}
	}
	return out
}

func decodeMerkleEntriesWire(wireEntries []AsyncCRDTKVEntryWire) ([]asyncmm.KVEntry, error) {
	out := make([]asyncmm.KVEntry, len(wireEntries))
	for i, w := range wireEntries {
		k, err := base64.StdEncoding.DecodeString(w.KeyB64)
		if err != nil {
			return nil, fmt.Errorf("invalid entries[%d].key_b64: %v", i, err)
		}
		v, err := base64.StdEncoding.DecodeString(w.ValueB64)
		if err != nil {
			return nil, fmt.Errorf("invalid entries[%d].value_b64: %v", i, err)
		}
		out[i] = asyncmm.KVEntry{Key: k, Value: v}
	}
	return out, nil
}

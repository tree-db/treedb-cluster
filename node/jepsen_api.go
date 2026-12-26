package node

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	treedb "treedb.dev"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

const (
	headerTreeDBForwarded   = "X-TreeDB-Forwarded"
	defaultJepsenTimeout    = 10 * time.Second
	maxJepsenTimeoutMS      = 120000
	maxForwardResponseBytes = 16 << 20 // 16 MiB cap on forwarded upstream responses
	routeCacheTTL           = 500 * time.Millisecond
)

// JepsenErrorResponse matches tree-db/treedb-bench/clusterbench/jepsenhttp.ErrorResponse.
type JepsenErrorResponse struct {
	Error     string `json:"error"`
	Code      string `json:"code"`
	Ambiguous bool   `json:"ambiguous"`
}

// JepsenCapabilities matches tree-db/treedb-bench/clusterbench/jepsenhttp.Capabilities.
type JepsenCapabilities struct {
	CAS               bool `json:"cas"`
	AppendTxn         bool `json:"append_txn"`
	LinkMatrix        bool `json:"link_matrix"`
	PauseNode         bool `json:"pause_node"`
	S3Fault           bool `json:"s3_fault"`
	S3FaultForeground bool `json:"s3_fault_foreground"`
	LeaderAware       bool `json:"leader_aware"`
}

// JepsenHealthResponse matches tree-db/treedb-bench/clusterbench/jepsenhttp.HealthResponse.
type JepsenHealthResponse struct {
	OK           bool               `json:"ok"`
	Status       string             `json:"status,omitempty"`
	Driver       string             `json:"driver"`
	Nodes        int                `json:"nodes"`
	Partitions   int                `json:"partitions"`
	Capabilities JepsenCapabilities `json:"capabilities"`
	Leaders      map[string]int     `json:"leaders,omitempty"`
	ClockSource  string             `json:"clock_source,omitempty"`
	ClockFenced  bool               `json:"clock_fenced,omitempty"`
	Locality     string             `json:"locality,omitempty"`
}

// JepsenReadRequest matches tree-db/treedb-bench/clusterbench/jepsenhttp.ReadRequest.
type JepsenReadRequest struct {
	Partition   uint64 `json:"partition"`
	PartitionID string `json:"partition_id,omitempty"`
	Key         string `json:"key"`
	Consistency string `json:"consistency,omitempty"`
	TimeoutMS   int    `json:"timeout_ms,omitempty"`
}

// JepsenReadResponse matches tree-db/treedb-bench/clusterbench/jepsenhttp.ReadResponse.
type JepsenReadResponse struct {
	Found bool   `json:"found"`
	Value string `json:"value"`
}

// JepsenWriteRequest matches tree-db/treedb-bench/clusterbench/jepsenhttp.WriteRequest.
type JepsenWriteRequest struct {
	Partition   uint64 `json:"partition"`
	PartitionID string `json:"partition_id,omitempty"`
	Key         string `json:"key"`
	Value       string `json:"value"`
	TimeoutMS   int    `json:"timeout_ms,omitempty"`
}

// JepsenWriteResponse matches tree-db/treedb-bench/clusterbench/jepsenhttp.WriteResponse.
type JepsenWriteResponse struct {
	OK bool `json:"ok"`
}

// JepsenDeleteRequest matches tree-db/treedb-bench/clusterbench/jepsenhttp.DeleteRequest.
type JepsenDeleteRequest struct {
	Partition   uint64 `json:"partition"`
	PartitionID string `json:"partition_id,omitempty"`
	Key         string `json:"key"`
	TimeoutMS   int    `json:"timeout_ms,omitempty"`
}

// JepsenCASRequest matches tree-db/treedb-bench/clusterbench/jepsenhttp.CASRequest.
type JepsenCASRequest struct {
	Partition      uint64 `json:"partition"`
	PartitionID    string `json:"partition_id,omitempty"`
	Key            string `json:"key"`
	ExpectedExists bool   `json:"expected_exists"`
	ExpectedValue  string `json:"expected_value,omitempty"`
	NewValue       string `json:"new_value"`
	TimeoutMS      int    `json:"timeout_ms,omitempty"`
}

// JepsenCASResponse matches tree-db/treedb-bench/clusterbench/jepsenhttp.CASResponse.
type JepsenCASResponse struct {
	Swapped      bool   `json:"swapped"`
	ActualExists bool   `json:"actual_exists"`
	ActualValue  string `json:"actual_value"`
}

// JepsenTxnAppendOpRequest matches tree-db/treedb-bench/clusterbench/jepsenhttp.TxnAppendOpRequest.
type JepsenTxnAppendOpRequest struct {
	Type  string `json:"type"`
	Key   string `json:"key"`
	Value *int64 `json:"value,omitempty"`
}

// JepsenTxnAppendRequest matches tree-db/treedb-bench/clusterbench/jepsenhttp.TxnAppendRequest.
type JepsenTxnAppendRequest struct {
	Partition   uint64                     `json:"partition"`
	PartitionID string                     `json:"partition_id,omitempty"`
	Ops         []JepsenTxnAppendOpRequest `json:"ops"`
	TimeoutMS   int                        `json:"timeout_ms,omitempty"`
}

// JepsenTxnAppendOpResponse matches tree-db/treedb-bench/clusterbench/jepsenhttp.TxnAppendOpResponse.
type JepsenTxnAppendOpResponse struct {
	Type   string   `json:"type"`
	Key    string   `json:"key"`
	Value  *int64   `json:"value,omitempty"`
	Result *[]int64 `json:"result,omitempty"`
}

// JepsenTxnAppendResponse matches tree-db/treedb-bench/clusterbench/jepsenhttp.TxnAppendResponse.
type JepsenTxnAppendResponse struct {
	Ops []JepsenTxnAppendOpResponse `json:"ops"`
}

type cachedRoute struct {
	route     *controlplane.PartitionRoute
	fetchedAt time.Time
}

func writeJepsenError(w http.ResponseWriter, status int, code, msg string, ambiguous bool) {
	writeJSON(w, status, JepsenErrorResponse{
		Error:     msg,
		Code:      code,
		Ambiguous: ambiguous,
	})
}

func (n *Node) jepsenRequestContext(w http.ResponseWriter, parent context.Context, timeoutMS int) (context.Context, context.CancelFunc, bool) {
	if timeoutMS < 0 || timeoutMS > maxJepsenTimeoutMS {
		writeJepsenError(w, http.StatusBadRequest, "invalid_timeout", fmt.Sprintf("timeout_ms %d out of range [0..%d]", timeoutMS, maxJepsenTimeoutMS), false)
		return nil, nil, false
	}
	d := defaultJepsenTimeout
	if timeoutMS > 0 {
		d = time.Duration(timeoutMS) * time.Millisecond
	}
	ctx, cancel := context.WithTimeout(parent, d)
	return ctx, cancel, true
}

func (n *Node) readJepsenBody(w http.ResponseWriter, r *http.Request, dst any) ([]byte, bool) {
	r.Body = http.MaxBytesReader(w, r.Body, n.cfg.MaxBodyBytes)
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeJepsenError(w, http.StatusRequestEntityTooLarge, "body_too_large", fmt.Sprintf("request body exceeds %d bytes", n.cfg.MaxBodyBytes), false)
			return nil, false
		}
		writeJepsenError(w, http.StatusBadRequest, "invalid_json", fmt.Sprintf("read body: %v", err), false)
		return nil, false
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	if err := dec.Decode(dst); err != nil {
		writeJepsenError(w, http.StatusBadRequest, "invalid_json", fmt.Sprintf("invalid JSON body: %v", err), false)
		return nil, false
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		writeJepsenError(w, http.StatusBadRequest, "invalid_json", "request body must contain a single JSON object", false)
		return nil, false
	}
	return raw, true
}

func (n *Node) resolvePartitionID(ctx context.Context, numPart uint64, strPart string) (string, error) {
	if s := strings.TrimSpace(strPart); s != "" {
		if err := ValidatePartitionID(s); err != nil {
			return "", err
		}
		return s, nil
	}
	if numPart == 0 {
		if n.cfg.PartitionID != "" {
			return n.cfg.PartitionID, nil
		}
		return "", fmt.Errorf("%w: partition must be >= 1", virtuallog.ErrInvalidConfig)
	}
	candidates := []string{
		strconv.FormatUint(numPart, 10),
		fmt.Sprintf("p%d", numPart),
	}
	for _, cand := range candidates {
		if n.getPartition(cand) != nil {
			return cand, nil
		}
	}
	if n.cpClient != nil {
		for _, cand := range candidates {
			if _, err := n.lookupRoute(ctx, cand, false); err == nil {
				return cand, nil
			}
		}
	}
	if n.cfg.PartitionID != "" && numPart == 1 {
		return n.cfg.PartitionID, nil
	}
	return candidates[0], nil
}

func (n *Node) lookupRoute(ctx context.Context, partID string, forceRefresh bool) (*controlplane.PartitionRoute, error) {
	if n.cpClient == nil {
		return nil, controlplane.ErrNotFound
	}
	now := time.Now()
	if !forceRefresh {
		n.routeMu.RLock()
		if cached, ok := n.routeCache[partID]; ok && now.Sub(cached.fetchedAt) < routeCacheTTL {
			route := cached.route
			n.routeMu.RUnlock()
			return route, nil
		}
		n.routeMu.RUnlock()
	}

	route, err := n.cpClient.RoutePartition(ctx, partID)
	if err != nil {
		return nil, err
	}
	n.routeMu.Lock()
	if n.routeCache == nil {
		n.routeCache = make(map[string]cachedRoute)
	}
	n.routeCache[partID] = cachedRoute{route: route, fetchedAt: now}
	n.routeMu.Unlock()
	return route, nil
}

func (n *Node) forwardToPrimary(
	ctx context.Context,
	w http.ResponseWriter,
	r *http.Request,
	partID string,
	rawBody []byte,
	isMutation bool,
) {
	if r.Header.Get(headerTreeDBForwarded) != "" {
		writeJepsenError(w, http.StatusServiceUnavailable, "not_primary", fmt.Sprintf("node %q is not primary for partition %q", n.cfg.ControlPlaneNodeID, partID), false)
		return
	}
	if n.cpClient == nil {
		writeJepsenError(w, http.StatusServiceUnavailable, "not_primary", fmt.Sprintf("partition %q not mounted as primary on node %q and no controlplane configured", partID, n.cfg.ControlPlaneNodeID), false)
		return
	}

	selfURL := n.AdvertiseHTTPURL()
	for attempt := 0; attempt < 2; attempt++ {
		forceRefresh := attempt > 0
		route, err := n.lookupRoute(ctx, partID, forceRefresh)
		if err != nil {
			if errors.Is(err, controlplane.ErrNotFound) {
				writeJepsenError(w, http.StatusNotFound, "invalid_partition", fmt.Sprintf("partition %q not found", partID), false)
				return
			}
			writeJepsenError(w, http.StatusServiceUnavailable, "route_unavailable", fmt.Sprintf("route lookup for %q failed: %v", partID, err), false)
			return
		}
		if route.Primary == nil || strings.TrimSpace(route.Primary.Addr) == "" {
			writeJepsenError(w, http.StatusServiceUnavailable, "no_primary", fmt.Sprintf("partition %q has no active primary", partID), false)
			return
		}
		targetBase, normErr := NormalizeHTTPURL(route.Primary.Addr)
		if normErr != nil || targetBase == "" {
			writeJepsenError(w, http.StatusServiceUnavailable, "invalid_route", fmt.Sprintf("invalid primary addr %q for partition %q", route.Primary.Addr, partID), false)
			return
		}
		if route.Primary.NodeID == n.cfg.ControlPlaneNodeID || targetBase == selfURL {
			if attempt == 0 {
				continue
			}
			writeJepsenError(w, http.StatusServiceUnavailable, "not_primary", fmt.Sprintf("partition %q primary points to self (%q) but host is not ready", partID, n.cfg.ControlPlaneNodeID), false)
			return
		}

		targetURL := targetBase + r.URL.RequestURI()
		fwdBody := ensureForwardedPartitionID(rawBody, partID)
		fwdReq, err := http.NewRequestWithContext(ctx, r.Method, targetURL, bytes.NewReader(fwdBody))
		if err != nil {
			writeJepsenError(w, http.StatusInternalServerError, "forward_build_error", err.Error(), false)
			return
		}
		fwdReq.Header.Set("Content-Type", "application/json")
		fwdReq.Header.Set("Accept", "application/json")
		fwdReq.Header.Set(headerTreeDBForwarded, "1")
		if idem := r.Header.Get("Idempotency-Key"); idem != "" {
			fwdReq.Header.Set("Idempotency-Key", idem)
		}

		resp, err := n.forwardClient.Do(fwdReq)
		if err != nil {
			// Connection refused before reaching primary is deterministically
			// pre-proposal (ambiguous=false); retry once with refreshed route
			// in case the cached primary was just killed and replaced.
			if isDialRefused(err) {
				if attempt == 0 {
					continue
				}
				writeJepsenError(w, http.StatusServiceUnavailable, "primary_unreachable", fmt.Sprintf("forward to primary %s failed: %v", targetBase, err), false)
				return
			}
			// Timeout/EOF/network drop after sending a mutation is indeterminate.
			status := http.StatusServiceUnavailable
			code := "forward_failed"
			if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
				status = http.StatusGatewayTimeout
				code = "timeout"
			}
			writeJepsenError(w, status, code, fmt.Sprintf("forward to primary %s failed: %v", targetBase, err), isMutation)
			return
		}

		limit := n.maxForwardRespBytes
		if limit <= 0 {
			limit = maxForwardResponseBytes
		}
		respBody, readErr := io.ReadAll(io.LimitReader(resp.Body, limit+1))
		_ = resp.Body.Close()
		if readErr != nil {
			writeJepsenError(w, http.StatusBadGateway, "forward_read_error", readErr.Error(), isMutation)
			return
		}
		if int64(len(respBody)) > limit {
			writeJepsenError(w, http.StatusBadGateway, "response_too_large", fmt.Sprintf("forwarded response exceeds limit of %d bytes", limit), isMutation)
			return
		}

		// If the cached primary stepped down and rejected deterministically
		// with not_primary, refresh route once and retry.
		if attempt == 0 && resp.StatusCode == http.StatusServiceUnavailable {
			var errResp JepsenErrorResponse
			if json.Unmarshal(respBody, &errResp) == nil && !errResp.Ambiguous && errResp.Code == "not_primary" {
				continue
			}
		}

		if ct := resp.Header.Get("Content-Type"); ct != "" {
			w.Header().Set("Content-Type", ct)
		} else {
			w.Header().Set("Content-Type", "application/json")
		}
		w.WriteHeader(resp.StatusCode)
		_, _ = w.Write(respBody)
		return
	}
}

func ensureForwardedPartitionID(rawBody []byte, partID string) []byte {
	if partID == "" || len(rawBody) == 0 {
		return rawBody
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(rawBody, &obj); err != nil || obj == nil {
		return rawBody
	}
	if curRaw, ok := obj["partition_id"]; ok {
		var existing string
		if json.Unmarshal(curRaw, &existing) == nil && strings.TrimSpace(existing) == partID {
			return rawBody
		}
	}
	encodedPart, err := json.Marshal(partID)
	if err != nil {
		return rawBody
	}
	obj["partition_id"] = json.RawMessage(encodedPart)
	out, err := json.Marshal(obj)
	if err != nil {
		return rawBody
	}
	return out
}

func isDialRefused(err error) bool {
	return errors.Is(err, syscall.ECONNREFUSED)
}

func isDeterministicReadForwardError(err error) bool {
	return errors.Is(err, virtuallog.ErrReadOnlyReplica) ||
		errors.Is(err, virtuallog.ErrEpochSealed) ||
		errors.Is(err, virtuallog.ErrFenced) ||
		errors.Is(err, virtuallog.ErrStaleEpoch)
}

func writeJepsenOpError(w http.ResponseWriter, err error, isMutation bool) {
	switch {
	case errors.Is(err, virtuallog.ErrInvalidConfig),
		errors.Is(err, replication.ErrInvalidWatermark),
		errors.Is(err, replication.ErrInvalidIdempotency):
		writeJepsenError(w, http.StatusBadRequest, "invalid_request", err.Error(), false)
	case errors.Is(err, virtuallog.ErrReadOnlyReplica):
		writeJepsenError(w, http.StatusServiceUnavailable, "not_primary", err.Error(), false)
	case errors.Is(err, virtuallog.ErrEpochSealed):
		// Once Propose has been invoked on a primary, ErrEpochSealed is
		// indeterminate (the write may have committed right before seal).
		writeJepsenError(w, http.StatusConflict, "epoch_sealed", err.Error(), isMutation)
	case errors.Is(err, virtuallog.ErrFenced):
		// Once Propose has been invoked on a primary, ErrFenced is
		// indeterminate (the write may have committed right before fencing).
		writeJepsenError(w, http.StatusPreconditionFailed, "fenced", err.Error(), isMutation)
	case errors.Is(err, virtuallog.ErrStaleEpoch):
		writeJepsenError(w, http.StatusConflict, "stale_epoch", err.Error(), isMutation)
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		writeJepsenError(w, http.StatusGatewayTimeout, "timeout", err.Error(), isMutation)
	default:
		writeJepsenError(w, http.StatusServiceUnavailable, "unavailable", err.Error(), isMutation)
	}
}

func partitionNumericKey(partID string) string {
	if u, err := strconv.ParseUint(partID, 10, 64); err == nil && u > 0 {
		return strconv.FormatUint(u, 10)
	}
	if strings.HasPrefix(partID, "p") {
		if u, err := strconv.ParseUint(strings.TrimPrefix(partID, "p"), 10, 64); err == nil && u > 0 {
			return strconv.FormatUint(u, 10)
		}
	}
	return partID
}

func (n *Node) handleV1Health(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeJepsenError(w, http.StatusMethodNotAllowed, "method_not_allowed", "GET required", false)
		return
	}

	leaders := make(map[string]int)
	nodesCount := 1
	partsCount := 0

	if n.cpClient != nil {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		if nodes, err := n.cpClient.ListNodes(ctx); err == nil && len(nodes) > 0 {
			computeCount := 0
			for _, nd := range nodes {
				if nd != nil && nd.Role.SupportsCompute() {
					computeCount++
				}
			}
			if computeCount > 0 {
				nodesCount = computeCount
			}
		}
		if parts, err := n.cpClient.ListPartitions(ctx); err == nil {
			partsCount = len(parts)
			for _, p := range parts {
				if p != nil && p.PrimaryNodeID != "" {
					leaders[partitionNumericKey(p.PartitionID)] = int(ParseRaftNodeID(p.PrimaryNodeID))
				}
			}
		}
		cancel()
	}

	n.partsMu.RLock()
	if partsCount == 0 {
		partsCount = len(n.partitions)
	}
	for id, mp := range n.partitions {
		if mp != nil && mp.host != nil && mp.host.Role() == virtuallog.RolePrimary {
			k := partitionNumericKey(id)
			if _, exists := leaders[k]; !exists {
				leaders[k] = int(ParseRaftNodeID(n.cfg.ControlPlaneNodeID))
			}
		}
	}
	n.partsMu.RUnlock()

	if len(leaders) == 0 {
		leaders = nil
	}

	fenced := n.isClockFenced()
	statusCode := http.StatusOK
	statusStr := "ok"
	if fenced {
		statusCode = http.StatusServiceUnavailable
		statusStr = "clock_fenced"
	}

	writeJSON(w, statusCode, JepsenHealthResponse{
		OK:         !fenced,
		Status:     statusStr,
		Driver:     "treedb-cluster-node",
		Nodes:      nodesCount,
		Partitions: partsCount,
		Capabilities: JepsenCapabilities{
			CAS:         true,
			AppendTxn:   true,
			LeaderAware: true,
		},
		Leaders:     leaders,
		ClockSource: n.ClockSourceName(),
		ClockFenced: fenced,
		Locality:    n.locality.String(),
	})
}

func (n *Node) handleJepsenRead(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeJepsenError(w, http.StatusMethodNotAllowed, "method_not_allowed", "POST required", false)
		return
	}
	var req JepsenReadRequest
	rawBody, ok := n.readJepsenBody(w, r, &req)
	if !ok {
		return
	}
	if req.Key == "" {
		writeJepsenError(w, http.StatusBadRequest, "invalid_key", "key must be non-empty", false)
		return
	}
	var opts virtuallog.ReadOptions
	switch strings.ToLower(strings.TrimSpace(req.Consistency)) {
	case "", "linearizable":
		opts.Consistency = virtuallog.ReadLinearizable
	case "eventual":
		opts.Consistency = virtuallog.ReadEventual
	default:
		writeJepsenError(w, http.StatusBadRequest, "invalid_consistency", fmt.Sprintf("unsupported consistency %q (expected \"linearizable\" or \"eventual\")", req.Consistency), false)
		return
	}
	ctx, cancel, ok := n.jepsenRequestContext(w, r.Context(), req.TimeoutMS)
	if !ok {
		return
	}
	defer cancel()

	partID, err := n.resolvePartitionID(ctx, req.Partition, req.PartitionID)
	if err != nil {
		writeJepsenError(w, http.StatusBadRequest, "invalid_partition", err.Error(), false)
		return
	}

	mp := n.getPartition(partID)
	if mp == nil || (opts.Consistency == virtuallog.ReadLinearizable && mp.host.Role() != virtuallog.RolePrimary) {
		n.forwardToPrimary(ctx, w, r, partID, rawBody, false)
		return
	}

	dbKey := makeKVDBKey(req.Key)
	var (
		val   []byte
		found bool
	)
	err = mp.host.Read(ctx, opts, func(db *treedb.DB) error {
		got, gerr := db.GetAppend(dbKey, nil)
		if gerr != nil {
			if errors.Is(gerr, treedb.ErrKeyNotFound) {
				found = false
				return nil
			}
			return gerr
		}
		found = true
		val = got
		return nil
	})
	if err != nil {
		if isDeterministicReadForwardError(err) && r.Header.Get(headerTreeDBForwarded) == "" && n.cpClient != nil {
			n.forwardToPrimary(ctx, w, r, partID, rawBody, false)
			return
		}
		writeJepsenOpError(w, err, false)
		return
	}
	resp := JepsenReadResponse{Found: found}
	if found {
		resp.Value = string(val)
	}
	writeJSON(w, http.StatusOK, resp)
}

func (n *Node) handleJepsenWrite(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeJepsenError(w, http.StatusMethodNotAllowed, "method_not_allowed", "POST required", false)
		return
	}
	var req JepsenWriteRequest
	rawBody, ok := n.readJepsenBody(w, r, &req)
	if !ok {
		return
	}
	if req.Key == "" {
		writeJepsenError(w, http.StatusBadRequest, "invalid_key", "key must be non-empty", false)
		return
	}
	ctx, cancel, ok := n.jepsenRequestContext(w, r.Context(), req.TimeoutMS)
	if !ok {
		return
	}
	defer cancel()

	partID, err := n.resolvePartitionID(ctx, req.Partition, req.PartitionID)
	if err != nil {
		writeJepsenError(w, http.StatusBadRequest, "invalid_partition", err.Error(), false)
		return
	}
	mp := n.getPartition(partID)
	if mp == nil || mp.host.Role() != virtuallog.RolePrimary {
		n.forwardToPrimary(ctx, w, r, partID, rawBody, true)
		return
	}

	payload, err := encodeKVCommand(kvOpPut, req.Key, []byte(req.Value))
	if err != nil {
		writeJepsenError(w, http.StatusBadRequest, "invalid_request", err.Error(), false)
		return
	}
	idemKey := n.resolveIdempotencyKey(r)
	if _, err := mp.host.Propose(ctx, idemKey, payload, nil); err != nil {
		if errors.Is(err, virtuallog.ErrReadOnlyReplica) && r.Header.Get(headerTreeDBForwarded) == "" && n.cpClient != nil {
			n.forwardToPrimary(ctx, w, r, partID, rawBody, true)
			return
		}
		writeJepsenOpError(w, err, true)
		return
	}
	mp.recordWrite()
	writeJSON(w, http.StatusOK, JepsenWriteResponse{OK: true})
}

func (n *Node) handleJepsenDelete(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeJepsenError(w, http.StatusMethodNotAllowed, "method_not_allowed", "POST required", false)
		return
	}
	var req JepsenDeleteRequest
	rawBody, ok := n.readJepsenBody(w, r, &req)
	if !ok {
		return
	}
	if req.Key == "" {
		writeJepsenError(w, http.StatusBadRequest, "invalid_key", "key must be non-empty", false)
		return
	}
	ctx, cancel, ok := n.jepsenRequestContext(w, r.Context(), req.TimeoutMS)
	if !ok {
		return
	}
	defer cancel()

	partID, err := n.resolvePartitionID(ctx, req.Partition, req.PartitionID)
	if err != nil {
		writeJepsenError(w, http.StatusBadRequest, "invalid_partition", err.Error(), false)
		return
	}
	mp := n.getPartition(partID)
	if mp == nil || mp.host.Role() != virtuallog.RolePrimary {
		n.forwardToPrimary(ctx, w, r, partID, rawBody, true)
		return
	}

	payload, err := encodeKVCommand(kvOpDelete, req.Key, nil)
	if err != nil {
		writeJepsenError(w, http.StatusBadRequest, "invalid_request", err.Error(), false)
		return
	}
	idemKey := n.resolveIdempotencyKey(r)
	if _, err := mp.host.Propose(ctx, idemKey, payload, nil); err != nil {
		if errors.Is(err, virtuallog.ErrReadOnlyReplica) && r.Header.Get(headerTreeDBForwarded) == "" && n.cpClient != nil {
			n.forwardToPrimary(ctx, w, r, partID, rawBody, true)
			return
		}
		writeJepsenOpError(w, err, true)
		return
	}
	mp.recordWrite()
	writeJSON(w, http.StatusOK, JepsenWriteResponse{OK: true})
}

func (n *Node) handleJepsenCAS(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeJepsenError(w, http.StatusMethodNotAllowed, "method_not_allowed", "POST required", false)
		return
	}
	var req JepsenCASRequest
	rawBody, ok := n.readJepsenBody(w, r, &req)
	if !ok {
		return
	}
	if req.Key == "" {
		writeJepsenError(w, http.StatusBadRequest, "invalid_key", "key must be non-empty", false)
		return
	}
	ctx, cancel, ok := n.jepsenRequestContext(w, r.Context(), req.TimeoutMS)
	if !ok {
		return
	}
	defer cancel()

	partID, err := n.resolvePartitionID(ctx, req.Partition, req.PartitionID)
	if err != nil {
		writeJepsenError(w, http.StatusBadRequest, "invalid_partition", err.Error(), false)
		return
	}
	mp := n.getPartition(partID)
	if mp == nil || mp.host.Role() != virtuallog.RolePrimary {
		n.forwardToPrimary(ctx, w, r, partID, rawBody, true)
		return
	}

	var expVal []byte
	if req.ExpectedExists {
		expVal = []byte(req.ExpectedValue)
	}
	payload, err := encodeCASCommand(req.Key, req.ExpectedExists, expVal, []byte(req.NewValue))
	if err != nil {
		writeJepsenError(w, http.StatusBadRequest, "invalid_request", err.Error(), false)
		return
	}
	idemKey := n.resolveIdempotencyKey(r)
	res, err := mp.host.Propose(ctx, idemKey, payload, nil)
	if err != nil {
		if errors.Is(err, virtuallog.ErrReadOnlyReplica) && r.Header.Get(headerTreeDBForwarded) == "" && n.cpClient != nil {
			n.forwardToPrimary(ctx, w, r, partID, rawBody, true)
			return
		}
		writeJepsenOpError(w, err, true)
		return
	}
	swapped, actualVal, actualExists, decoded := decodeCASResult(res.Response)
	if !decoded {
		writeJepsenError(w, http.StatusGatewayTimeout, "ambiguous_write", "missing CAS apply response", true)
		return
	}
	mp.recordWrite()
	resp := JepsenCASResponse{
		Swapped:      swapped,
		ActualExists: actualExists,
	}
	if actualExists {
		resp.ActualValue = string(actualVal)
	}
	writeJSON(w, http.StatusOK, resp)
}

func (n *Node) handleJepsenTxnAppend(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeJepsenError(w, http.StatusMethodNotAllowed, "method_not_allowed", "POST required", false)
		return
	}
	var req JepsenTxnAppendRequest
	rawBody, ok := n.readJepsenBody(w, r, &req)
	if !ok {
		return
	}
	if len(req.Ops) == 0 {
		writeJepsenError(w, http.StatusBadRequest, "invalid_ops", "ops must contain at least one micro-operation", false)
		return
	}
	cmdOps := make([]txnAppendCmdOp, len(req.Ops))
	for i, op := range req.Ops {
		if op.Key == "" || !utf8.ValidString(op.Key) {
			writeJepsenError(w, http.StatusBadRequest, "invalid_ops", fmt.Sprintf("op[%d]: key must be non-empty valid UTF-8", i), false)
			return
		}
		switch strings.ToLower(strings.TrimSpace(op.Type)) {
		case "r", "read":
			cmdOps[i] = txnAppendCmdOp{Type: "r", Key: op.Key}
		case "append":
			if op.Value == nil {
				writeJepsenError(w, http.StatusBadRequest, "invalid_ops", fmt.Sprintf("op[%d]: append requires integer value", i), false)
				return
			}
			cmdOps[i] = txnAppendCmdOp{Type: "append", Key: op.Key, Value: *op.Value}
		default:
			writeJepsenError(w, http.StatusBadRequest, "invalid_ops", fmt.Sprintf("op[%d]: unsupported type %q (expected \"r\" or \"append\")", i, op.Type), false)
			return
		}
	}

	ctx, cancel, ok := n.jepsenRequestContext(w, r.Context(), req.TimeoutMS)
	if !ok {
		return
	}
	defer cancel()

	partID, err := n.resolvePartitionID(ctx, req.Partition, req.PartitionID)
	if err != nil {
		writeJepsenError(w, http.StatusBadRequest, "invalid_partition", err.Error(), false)
		return
	}
	mp := n.getPartition(partID)
	if mp == nil || mp.host.Role() != virtuallog.RolePrimary {
		n.forwardToPrimary(ctx, w, r, partID, rawBody, true)
		return
	}

	payload, err := encodeTxnAppendCommand(cmdOps)
	if err != nil {
		writeJepsenError(w, http.StatusBadRequest, "invalid_ops", err.Error(), false)
		return
	}
	idemKey := n.resolveIdempotencyKey(r)
	res, err := mp.host.Propose(ctx, idemKey, payload, nil)
	if err != nil {
		if errors.Is(err, virtuallog.ErrReadOnlyReplica) && r.Header.Get(headerTreeDBForwarded) == "" && n.cpClient != nil {
			n.forwardToPrimary(ctx, w, r, partID, rawBody, true)
			return
		}
		writeJepsenOpError(w, err, true)
		return
	}
	outOps, rejectMsg, err := decodeTxnApplyResponse(res.Response)
	if err != nil {
		writeJepsenError(w, http.StatusGatewayTimeout, "ambiguous_write", fmt.Sprintf("decode txn append apply response: %v", err), true)
		return
	}
	if rejectMsg != "" {
		writeJepsenError(w, http.StatusConflict, "txn_rejected", rejectMsg, false)
		return
	}
	mp.recordWrite()
	writeJSON(w, http.StatusOK, JepsenTxnAppendResponse{Ops: outOps})
}

func (n *Node) resolveIdempotencyKey(r *http.Request) string {
	if idemKey := strings.TrimSpace(r.Header.Get("Idempotency-Key")); idemKey != "" {
		return idemKey
	}
	return fmt.Sprintf("auto-%s-%s-%d", n.cfg.OwnerID, n.bootNonce, n.reqSeq.Add(1))
}

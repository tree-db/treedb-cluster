package node

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
	"time"

	"treedb.dev/collections"
	"treedb.dev/objstore"

	"github.com/tree-db/treedb-distributed/distexec"
	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/rangedir"
	"github.com/tree-db/treedb-distributed/txn"
)

const (
	maxQueryPageSize        = 4096
	maxQueryConcurrency     = 64
	maxQueryMemoryBytes     = 128 << 20 // 128 MiB server-side query cap
	maxHybridTopK           = 1000
	maxHybridCandidateLimit = 10000
)

// QueryRangeDescriptorWire specifies one contiguous logical key span
// [start_key, end_key) for optional per-request range scoping on
// POST /v1/query/plan and POST /v1/query/hybrid without mutating
// Node.QueryRangeCache(). Use start_key_b64 / end_key_b64 for non-UTF-8 binary keys.
type QueryRangeDescriptorWire struct {
	RangeID     uint64 `json:"range_id"`
	RangeEpoch  uint64 `json:"range_epoch"`
	StartKey    string `json:"start_key,omitempty"`
	EndKey      string `json:"end_key,omitempty"`
	StartKeyB64 string `json:"start_key_b64,omitempty"`
	EndKeyB64   string `json:"end_key_b64,omitempty"`
}

// QueryAggregateWire is the strict snake_case JSON representation of
// distexec.AggregateSpec.
type QueryAggregateWire struct {
	Op    string `json:"op"`
	Field string `json:"field,omitempty"`
	Alias string `json:"alias,omitempty"`
}

// QueryOrderByWire is the strict snake_case JSON representation of
// distexec.OrderBySpec.
type QueryOrderByWire struct {
	Field string `json:"field"`
	Desc  bool   `json:"desc,omitempty"`
}

// QueryOnlyStatsWire is the snake_case HTTP/JSON representation of
// QueryOnlyStats proving zero OLTP primary load, Raft participation, and WAL writes.
type QueryOnlyStatsWire struct {
	OLTPPrimaryRPCs uint64 `json:"oltp_primary_rpcs"`
	WALBytesWritten uint64 `json:"wal_bytes_written"`
	RaftVotes       uint64 `json:"raft_votes"`
	MountedRanges   int    `json:"mounted_ranges"`
	ManifestLoads   uint64 `json:"manifest_loads"`
	PagesScanned    uint64 `json:"pages_scanned"`
	RowsScanned     uint64 `json:"rows_scanned"`
}

// QueryPlanHTTPRequest is the strict snake_case JSON payload for POST /v1/query/plan.
// Use start_key_b64 / end_key_b64 for arbitrary non-UTF-8 binary key bounds.
type QueryPlanHTTPRequest struct {
	StartKey            string                     `json:"start_key,omitempty"`
	EndKey              string                     `json:"end_key,omitempty"`
	StartKeyB64         string                     `json:"start_key_b64,omitempty"`
	EndKeyB64           string                     `json:"end_key_b64,omitempty"`
	ReadTS              *hlc.Timestamp             `json:"read_ts,omitempty"`
	Projections         []string                   `json:"projections,omitempty"`
	GroupBy             []string                   `json:"group_by,omitempty"`
	Aggregates          []QueryAggregateWire       `json:"aggregates,omitempty"`
	OrderBy             []QueryOrderByWire         `json:"order_by,omitempty"`
	Limit               int                        `json:"limit,omitempty"`
	Offset              int                        `json:"offset,omitempty"`
	PageSize            int                        `json:"page_size,omitempty"`
	MaxConcurrency      int                        `json:"max_concurrency,omitempty"`
	MaxQueryMemoryBytes int64                      `json:"max_query_memory_bytes,omitempty"`
	Ranges              []QueryRangeDescriptorWire `json:"ranges,omitempty"`
}

// QueryPlanHTTPResponse is the snake_case JSON response for POST /v1/query/plan.
type QueryPlanHTTPResponse struct {
	Rows             []map[string]any   `json:"rows"`
	TotalRowsScanned int64              `json:"total_rows_scanned"`
	RangesQueried    int                `json:"ranges_queried"`
	Stats            QueryOnlyStatsWire `json:"stats"`
}

// QueryHybridHTTPRequest is the strict snake_case JSON payload for POST /v1/query/hybrid.
// Use start_key_b64 / end_key_b64 for arbitrary non-UTF-8 binary key bounds.
type QueryHybridHTTPRequest struct {
	QueryText      string                     `json:"query_text,omitempty"`
	TextField      string                     `json:"text_field,omitempty"`
	QueryVector    []float32                  `json:"query_vector,omitempty"`
	VectorField    string                     `json:"vector_field,omitempty"`
	VectorMetric   string                     `json:"vector_metric,omitempty"`
	TopK           int                        `json:"top_k"`
	CandidateLimit int                        `json:"candidate_limit,omitempty"`
	StartKey       string                     `json:"start_key,omitempty"`
	EndKey         string                     `json:"end_key,omitempty"`
	StartKeyB64    string                     `json:"start_key_b64,omitempty"`
	EndKeyB64      string                     `json:"end_key_b64,omitempty"`
	ReadTS         *hlc.Timestamp             `json:"read_ts,omitempty"`
	RRFK           int                        `json:"rrf_k,omitempty"`
	TextWeight     float64                    `json:"text_weight,omitempty"`
	VectorWeight   float64                    `json:"vector_weight,omitempty"`
	Ranges         []QueryRangeDescriptorWire `json:"ranges,omitempty"`
}

// QueryHybridHitWire is one RRF-fused search hit returned by POST /v1/query/hybrid.
// IDB64 carries the lossless base64 encoding of the raw hit key bytes.
type QueryHybridHitWire struct {
	ID         string                                 `json:"id"`
	IDB64      string                                 `json:"id_b64,omitempty"`
	Rank       int                                    `json:"rank"`
	FusedScore float64                                `json:"fused_score"`
	Sources    []collections.HybridSourceContribution `json:"sources,omitempty"`
}

// QueryHybridHTTPResponse is the snake_case JSON response for POST /v1/query/hybrid.
type QueryHybridHTTPResponse struct {
	Hits          []QueryHybridHitWire `json:"hits"`
	RangesQueried int                  `json:"ranges_queried"`
	Stats         QueryOnlyStatsWire   `json:"stats"`
}

func (n *Node) handleV1QueryPlan(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
		return
	}
	if n.queryOnly == nil {
		writeAPIError(w, http.StatusNotImplemented, errCodeInvalidRequest, "query-only endpoints require -role=query-only")
		return
	}
	var req QueryPlanHTTPRequest
	if err := decodeStrictJSONBody(w, r, n.cfg.MaxBodyBytes, &req); err != nil {
		writeBodyDecodeError(w, err)
		return
	}

	plan, overrideCache, err := buildDistributedPlanFromWire(req, n.Clock())
	if err != nil {
		writeQueryOnlyError(w, err)
		return
	}

	var res distexec.PlanResult
	if overrideCache != nil {
		plan.AsOfSystemTime = true
		plan.Isolation = txn.IsolationSnapshot
		plan.World = n.queryOnly.world
		res, err = plan.Execute(r.Context(), overrideCache, n.queryOnly)
	} else {
		res, err = n.queryOnly.ExecutePlan(r.Context(), plan)
	}
	if err != nil {
		writeQueryOnlyError(w, err)
		return
	}

	rows := res.Rows
	if rows == nil {
		rows = []map[string]any{}
	}
	writeJSON(w, http.StatusOK, QueryPlanHTTPResponse{
		Rows:             rows,
		TotalRowsScanned: res.Stats.RowsScanned,
		RangesQueried:    res.Stats.RangesQueried,
		Stats:            queryOnlyStatsToWire(n.queryOnly.Stats()),
	})
}

func (n *Node) handleV1QueryHybrid(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
		return
	}
	if n.queryOnly == nil {
		writeAPIError(w, http.StatusNotImplemented, errCodeInvalidRequest, "query-only endpoints require -role=query-only")
		return
	}
	var req QueryHybridHTTPRequest
	if err := decodeStrictJSONBody(w, r, n.cfg.MaxBodyBytes, &req); err != nil {
		writeBodyDecodeError(w, err)
		return
	}

	cfg, err := buildHybridSearchConfigFromWire(req, n.Clock())
	if err != nil {
		writeQueryOnlyError(w, err)
		return
	}

	out, err := n.queryOnly.ExecuteHybridSearch(r.Context(), cfg)
	if err != nil {
		writeQueryOnlyError(w, err)
		return
	}

	hits := make([]QueryHybridHitWire, len(out.Results))
	for i, item := range out.Results {
		hits[i] = QueryHybridHitWire{
			ID:         string(item.ID),
			IDB64:      base64.StdEncoding.EncodeToString(item.ID),
			Rank:       item.Rank,
			FusedScore: item.FusedScore,
			Sources:    item.Sources,
		}
	}
	writeJSON(w, http.StatusOK, QueryHybridHTTPResponse{
		Hits:          hits,
		RangesQueried: out.Stats.RangesQueried,
		Stats:         queryOnlyStatsToWire(n.queryOnly.Stats()),
	})
}

func decodeStrictJSONBody(w http.ResponseWriter, r *http.Request, maxBytes int64, dst any) error {
	if r.Body == nil {
		return errors.New("empty request body")
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		return err
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return errors.New("empty request body")
	}
	if trimmed[0] != '{' {
		return errors.New("request body must be a JSON object")
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("unexpected trailing JSON data")
		}
		return err
	}
	return nil
}

func buildDistributedPlanFromWire(req QueryPlanHTTPRequest, clk *hlc.Clock) (*distexec.DistributedPlan, *rangedir.RangeCache, error) {
	if req.Limit < 0 || req.Offset < 0 {
		return nil, nil, fmt.Errorf("%w: limit and offset must be >= 0", distexec.ErrInvalidPlan)
	}
	if req.Limit > 0 && req.Offset > math.MaxInt-req.Limit {
		return nil, nil, fmt.Errorf("%w: limit + offset overflows int", distexec.ErrInvalidPlan)
	}
	if req.PageSize < 0 || req.MaxConcurrency < 0 || req.MaxQueryMemoryBytes < 0 {
		return nil, nil, fmt.Errorf("%w: page_size, max_concurrency, and max_query_memory_bytes must be >= 0", distexec.ErrInvalidPlan)
	}
	if req.PageSize > maxQueryPageSize {
		return nil, nil, fmt.Errorf("%w: page_size %d exceeds server ceiling %d", distexec.ErrInvalidPlan, req.PageSize, maxQueryPageSize)
	}
	if req.MaxConcurrency > maxQueryConcurrency {
		return nil, nil, fmt.Errorf("%w: max_concurrency %d exceeds server ceiling %d", distexec.ErrInvalidPlan, req.MaxConcurrency, maxQueryConcurrency)
	}
	if req.MaxQueryMemoryBytes > maxQueryMemoryBytes {
		return nil, nil, fmt.Errorf("%w: max_query_memory_bytes %d exceeds server ceiling %d", distexec.ErrInvalidPlan, req.MaxQueryMemoryBytes, maxQueryMemoryBytes)
	}
	startKey, err := decodeWireKey("start_key", req.StartKey, req.StartKeyB64)
	if err != nil {
		return nil, nil, err
	}
	endKey, err := decodeWireKey("end_key", req.EndKey, req.EndKeyB64)
	if err != nil {
		return nil, nil, err
	}
	readTS := resolveQueryReadTS(clk, req.ReadTS)
	if _, err := readTS.ToMVCCUint64(); err != nil {
		return nil, nil, err
	}

	var aggs []distexec.AggregateSpec
	if len(req.Aggregates) > 0 {
		aggs = make([]distexec.AggregateSpec, len(req.Aggregates))
		for i, item := range req.Aggregates {
			op, err := parseQueryAggOp(item.Op)
			if err != nil {
				return nil, nil, err
			}
			aggs[i] = distexec.AggregateSpec{
				Op:    op,
				Field: item.Field,
				Alias: item.Alias,
			}
		}
	}

	var orderBy []distexec.OrderBySpec
	if len(req.OrderBy) > 0 {
		orderBy = make([]distexec.OrderBySpec, len(req.OrderBy))
		for i, item := range req.OrderBy {
			if strings.TrimSpace(item.Field) == "" {
				return nil, nil, fmt.Errorf("%w: order_by[%d].field must be non-empty", distexec.ErrInvalidPlan, i)
			}
			orderBy[i] = distexec.OrderBySpec{
				Field: item.Field,
				Desc:  item.Desc,
			}
		}
	}

	overrideCache, err := buildEphemeralRangeCache(req.Ranges)
	if err != nil {
		return nil, nil, err
	}

	plan := &distexec.DistributedPlan{
		StartKey:            startKey,
		EndKey:              endKey,
		ReadTS:              readTS,
		Isolation:           txn.IsolationSnapshot,
		AsOfSystemTime:      true,
		Projections:         req.Projections,
		GroupBy:             req.GroupBy,
		Aggregates:          aggs,
		OrderBy:             orderBy,
		Limit:               req.Limit,
		Offset:              req.Offset,
		PageSize:            req.PageSize,
		MaxConcurrency:      req.MaxConcurrency,
		MaxQueryMemoryBytes: req.MaxQueryMemoryBytes,
	}
	return plan, overrideCache, nil
}

func buildHybridSearchConfigFromWire(req QueryHybridHTTPRequest, clk *hlc.Clock) (distexec.HybridSearchConfig, error) {
	if strings.TrimSpace(req.QueryText) == "" && len(req.QueryVector) == 0 {
		return distexec.HybridSearchConfig{}, fmt.Errorf("%w: query_text or query_vector is required", distexec.ErrInvalidPlan)
	}
	if req.TopK <= 0 {
		return distexec.HybridSearchConfig{}, fmt.Errorf("%w: top_k must be > 0", distexec.ErrInvalidPlan)
	}
	if req.TopK > maxHybridTopK {
		return distexec.HybridSearchConfig{}, fmt.Errorf("%w: top_k %d exceeds server ceiling %d", distexec.ErrInvalidPlan, req.TopK, maxHybridTopK)
	}
	if req.CandidateLimit < 0 || req.RRFK < 0 {
		return distexec.HybridSearchConfig{}, fmt.Errorf("%w: candidate_limit and rrf_k must be >= 0", distexec.ErrInvalidPlan)
	}
	if req.CandidateLimit > maxHybridCandidateLimit {
		return distexec.HybridSearchConfig{}, fmt.Errorf("%w: candidate_limit %d exceeds server ceiling %d", distexec.ErrInvalidPlan, req.CandidateLimit, maxHybridCandidateLimit)
	}
	if req.TextWeight < 0 || req.VectorWeight < 0 ||
		math.IsNaN(req.TextWeight) || math.IsInf(req.TextWeight, 0) ||
		math.IsNaN(req.VectorWeight) || math.IsInf(req.VectorWeight, 0) {
		return distexec.HybridSearchConfig{}, fmt.Errorf("%w: text_weight and vector_weight must be finite and >= 0", distexec.ErrInvalidPlan)
	}
	for i, v := range req.QueryVector {
		if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) {
			return distexec.HybridSearchConfig{}, fmt.Errorf("%w: query_vector[%d] must be finite", distexec.ErrInvalidPlan, i)
		}
	}

	metric, err := parseQueryVectorMetric(req.VectorMetric)
	if err != nil {
		return distexec.HybridSearchConfig{}, err
	}
	startKey, err := decodeWireKey("start_key", req.StartKey, req.StartKeyB64)
	if err != nil {
		return distexec.HybridSearchConfig{}, err
	}
	endKey, err := decodeWireKey("end_key", req.EndKey, req.EndKeyB64)
	if err != nil {
		return distexec.HybridSearchConfig{}, err
	}
	readTS := resolveQueryReadTS(clk, req.ReadTS)
	if _, err := readTS.ToMVCCUint64(); err != nil {
		return distexec.HybridSearchConfig{}, err
	}
	overrideCache, err := buildEphemeralRangeCache(req.Ranges)
	if err != nil {
		return distexec.HybridSearchConfig{}, err
	}

	return distexec.HybridSearchConfig{
		RangeCache:     overrideCache,
		StartKey:       startKey,
		EndKey:         endKey,
		ReadTS:         readTS,
		Isolation:      txn.IsolationSnapshot,
		AsOfSystemTime: true,
		QueryText:      req.QueryText,
		TextField:      req.TextField,
		QueryVector:    req.QueryVector,
		VectorField:    req.VectorField,
		VectorMetric:   metric,
		TopK:           req.TopK,
		CandidateLimit: req.CandidateLimit,
		Fusion: distexec.RRFFusionOptions{
			RRFK:         req.RRFK,
			TextWeight:   req.TextWeight,
			VectorWeight: req.VectorWeight,
		},
	}, nil
}

func buildEphemeralRangeCache(wireRanges []QueryRangeDescriptorWire) (*rangedir.RangeCache, error) {
	if len(wireRanges) == 0 {
		return nil, nil
	}
	descs := make([]rangedir.RangeDescriptor, len(wireRanges))
	for i, item := range wireRanges {
		sk, err := decodeWireKey("ranges.start_key", item.StartKey, item.StartKeyB64)
		if err != nil {
			return nil, err
		}
		ek, err := decodeWireKey("ranges.end_key", item.EndKey, item.EndKeyB64)
		if err != nil {
			return nil, err
		}
		descs[i] = rangedir.RangeDescriptor{
			RangeID:    rangedir.RangeID(item.RangeID),
			RangeEpoch: item.RangeEpoch,
			StartKey:   sk,
			EndKey:     ek,
		}
	}
	rc := rangedir.NewRangeCache(nil)
	if err := rc.ReplaceAll(descs); err != nil {
		return nil, err
	}
	return rc, nil
}

func resolveQueryReadTS(clk *hlc.Clock, ts *hlc.Timestamp) hlc.Timestamp {
	if ts == nil || ts.IsZero() {
		if clk != nil {
			return clk.Now()
		}
		return hlc.Timestamp{WallTime: time.Now().UTC().UnixNano()}
	}
	return *ts
}

func decodeWireKey(field, rawStr, b64 string) ([]byte, error) {
	if rawStr != "" && b64 != "" {
		return nil, fmt.Errorf("%w: specify either %s or %s_b64, not both", distexec.ErrInvalidPlan, field, field)
	}
	if b64 != "" {
		decoded, err := base64.StdEncoding.DecodeString(b64)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid %s_b64: %v", distexec.ErrInvalidPlan, field, err)
		}
		if len(decoded) == 0 {
			return nil, nil
		}
		return decoded, nil
	}
	if rawStr == "" {
		return nil, nil
	}
	return []byte(rawStr), nil
}

func parseQueryAggOp(raw string) (distexec.AggOp, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "count":
		return distexec.AggCount, nil
	case "sum":
		return distexec.AggSum, nil
	case "min":
		return distexec.AggMin, nil
	case "max":
		return distexec.AggMax, nil
	case "avg":
		return distexec.AggAvg, nil
	default:
		return 0, fmt.Errorf("%w: unsupported aggregate op %q (want count, sum, min, max, or avg)", distexec.ErrInvalidPlan, raw)
	}
}

func parseQueryVectorMetric(raw string) (collections.VectorMetric, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "cosine":
		return collections.VectorMetricCosine, nil
	case "l2", "euclidean":
		return collections.VectorMetricL2, nil
	case "inner_product", "inner-product", "dot", "ip":
		return collections.VectorMetricInnerProduct, nil
	default:
		return 0, fmt.Errorf("%w: unsupported vector_metric %q (want cosine, l2, or inner_product)", distexec.ErrInvalidPlan, raw)
	}
}

func queryOnlyStatsToWire(st QueryOnlyStats) QueryOnlyStatsWire {
	return QueryOnlyStatsWire{
		OLTPPrimaryRPCs: st.OLTPPrimaryRPCs,
		WALBytesWritten: st.WALBytesWritten,
		RaftVotes:       st.RaftVotes,
		MountedRanges:   st.MountedRanges,
		ManifestLoads:   st.ManifestLoads,
		PagesScanned:    st.PagesScanned,
		RowsScanned:     st.RowsScanned,
	}
}

func writeQueryOnlyError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, distexec.ErrInvalidPlan),
		errors.Is(err, rangedir.ErrInvalidRangeLayout),
		errors.Is(err, hlc.ErrInvalidTimestamp):
		writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, err.Error())
	case errors.Is(err, distexec.ErrQueryMemoryExceeded):
		writeAPIError(w, http.StatusRequestEntityTooLarge, errCodeInvalidRequest, err.Error())
	case errors.Is(err, distexec.ErrSafeTimeExceeded):
		writeAPIError(w, http.StatusConflict, errCodeStaleEpoch, err.Error())
	case errors.Is(err, rangedir.ErrRangeNotFound),
		errors.Is(err, objstore.ErrNotFound):
		writeAPIError(w, http.StatusNotFound, errCodeNotFound, err.Error())
	default:
		writeMappedError(w, err)
	}
}

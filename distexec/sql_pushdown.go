package distexec

import (
	"bytes"
	"container/heap"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync/atomic"

	"github.com/prince776/go-dst-kit/dst"

	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/rangedir"
	"github.com/tree-db/treedb-distributed/txn"
)

// PredicateOp identifies a pushed-down SQL WHERE / Mongo $match operator.
type PredicateOp uint8

const (
	OpEq PredicateOp = iota
	OpNeq
	OpLt
	OpLte
	OpGt
	OpGte
	OpIn
	OpContains
	OpExists
	OpAnd
	OpOr
	OpNot
)

// Predicate is a composable filter expression pushed down to each range owner.
type Predicate struct {
	Op       PredicateOp `json:"op"`
	Field    string      `json:"field,omitempty"`
	Value    any         `json:"value,omitempty"`
	Values   []any       `json:"values,omitempty"`
	Children []Predicate `json:"children,omitempty"`
}

func Eq(field string, val any) *Predicate  { return &Predicate{Op: OpEq, Field: field, Value: val} }
func Neq(field string, val any) *Predicate { return &Predicate{Op: OpNeq, Field: field, Value: val} }
func Lt(field string, val any) *Predicate  { return &Predicate{Op: OpLt, Field: field, Value: val} }
func Lte(field string, val any) *Predicate { return &Predicate{Op: OpLte, Field: field, Value: val} }
func Gt(field string, val any) *Predicate  { return &Predicate{Op: OpGt, Field: field, Value: val} }
func Gte(field string, val any) *Predicate { return &Predicate{Op: OpGte, Field: field, Value: val} }
func In(field string, vals ...any) *Predicate {
	return &Predicate{Op: OpIn, Field: field, Values: vals}
}
func Contains(field, substr string) *Predicate {
	return &Predicate{Op: OpContains, Field: field, Value: substr}
}
func Exists(field string) *Predicate { return &Predicate{Op: OpExists, Field: field} }
func And(preds ...*Predicate) *Predicate {
	children := make([]Predicate, 0, len(preds))
	for _, p := range preds {
		if p != nil {
			children = append(children, *p)
		}
	}
	return &Predicate{Op: OpAnd, Children: children}
}
func Or(preds ...*Predicate) *Predicate {
	children := make([]Predicate, 0, len(preds))
	for _, p := range preds {
		if p != nil {
			children = append(children, *p)
		}
	}
	return &Predicate{Op: OpOr, Children: children}
}
func Not(p *Predicate) *Predicate {
	if p == nil {
		return nil
	}
	return &Predicate{Op: OpNot, Children: []Predicate{*p}}
}

// Eval evaluates p against a decoded row/document.
func (p *Predicate) Eval(doc map[string]any) bool {
	if p == nil {
		return true
	}
	switch p.Op {
	case OpAnd:
		for i := range p.Children {
			if !p.Children[i].Eval(doc) {
				return false
			}
		}
		return true
	case OpOr:
		for i := range p.Children {
			if p.Children[i].Eval(doc) {
				return true
			}
		}
		return false
	case OpNot:
		if len(p.Children) == 0 {
			return true
		}
		return !p.Children[0].Eval(doc)
	case OpExists:
		v, ok := doc[p.Field]
		return ok && v != nil
	case OpIn:
		v, ok := doc[p.Field]
		if !ok {
			return false
		}
		for _, cand := range p.Values {
			if v == nil && cand == nil {
				return true
			}
			if cmp, cok := comparePredicateValues(v, cand); cok && cmp == 0 {
				return true
			}
		}
		return false
	case OpContains:
		v, ok := doc[p.Field]
		if !ok {
			return false
		}
		sv, ok1 := v.(string)
		sub, ok2 := p.Value.(string)
		return ok1 && ok2 && strings.Contains(sv, sub)
	}
	v, ok := doc[p.Field]
	if !ok {
		return p.Op == OpNeq && p.Value != nil
	}
	// Align explicit JSON null with SQL/Mongo semantics: null equals only null,
	// and ordered comparisons (<, <=, >, >=) against null are always false.
	if v == nil || p.Value == nil {
		switch p.Op {
		case OpEq:
			return v == nil && p.Value == nil
		case OpNeq:
			return (v == nil) != (p.Value == nil)
		default:
			return false
		}
	}
	cmp, comparable := comparePredicateValues(v, p.Value)
	if !comparable {
		return p.Op == OpNeq
	}
	switch p.Op {
	case OpEq:
		return cmp == 0
	case OpNeq:
		return cmp != 0
	case OpLt:
		return cmp < 0
	case OpLte:
		return cmp <= 0
	case OpGt:
		return cmp > 0
	case OpGte:
		return cmp >= 0
	default:
		return false
	}
}

// AggOp identifies a pushed-down SQL/Mongo aggregate operator.
type AggOp uint8

const (
	AggCount AggOp = iota
	AggSum
	AggMin
	AggMax
	AggAvg // Strictly transmitted as (Sum, Count) — NEVER averaging per-range averages!
)

// AggregateSpec declares one aggregate expression in a DistributedPlan.
type AggregateSpec struct {
	Op    AggOp  `json:"op"`
	Field string `json:"field"`
	Alias string `json:"alias"`
}

func (a AggregateSpec) outputName() string {
	if a.Alias != "" {
		return a.Alias
	}
	return fmt.Sprintf("agg_%d_%s", a.Op, a.Field)
}

// OrderBySpec declares one sort key.
type OrderBySpec struct {
	Field string `json:"field"`
	Desc  bool   `json:"desc,omitempty"`
}

// PartialAggregate holds the exact associative/commutative per-range partial
// state for one aggregate. AggAvg strictly stores (Sum, Count) and divides only
// at the final coordinator merger.
type PartialAggregate struct {
	Op     AggOp   `json:"op"`
	Count  int64   `json:"count"`
	Sum    float64 `json:"sum,omitempty"`
	Min    any     `json:"min,omitempty"`
	Max    any     `json:"max,omitempty"`
	HasVal bool    `json:"has_val,omitempty"`
}

func (pa *PartialAggregate) update(spec AggregateSpec, doc map[string]any) {
	pa.Op = spec.Op
	if spec.Op == AggCount {
		if spec.Field == "" || spec.Field == "*" {
			pa.Count++
			pa.HasVal = true
			return
		}
		if v, ok := doc[spec.Field]; ok && v != nil {
			pa.Count++
			pa.HasVal = true
		}
		return
	}
	v, ok := doc[spec.Field]
	if !ok || v == nil {
		return
	}
	switch spec.Op {
	case AggSum, AggAvg:
		if f, fok := toFloat64(v); fok && !math.IsNaN(f) {
			pa.Sum += f
			pa.Count++
			pa.HasVal = true
		}
	case AggMin:
		if isNaNValue(v) {
			return
		}
		if !pa.HasVal {
			pa.Min = v
			pa.HasVal = true
		} else if cmp, cok := comparePredicateValues(v, pa.Min); cok && cmp < 0 {
			pa.Min = v
		}
	case AggMax:
		if isNaNValue(v) {
			return
		}
		if !pa.HasVal {
			pa.Max = v
			pa.HasVal = true
		} else if cmp, cok := comparePredicateValues(v, pa.Max); cok && cmp > 0 {
			pa.Max = v
		}
	}
}

func (pa *PartialAggregate) merge(other PartialAggregate) {
	switch pa.Op {
	case AggCount:
		pa.Count += other.Count
		pa.HasVal = pa.HasVal || other.HasVal
	case AggSum, AggAvg:
		if !math.IsNaN(other.Sum) {
			pa.Sum += other.Sum
		}
		pa.Count += other.Count
		pa.HasVal = pa.HasVal || other.HasVal
	case AggMin:
		if !other.HasVal || isNaNValue(other.Min) {
			return
		}
		if !pa.HasVal {
			pa.Min = other.Min
			pa.HasVal = true
		} else if cmp, ok := comparePredicateValues(other.Min, pa.Min); ok && cmp < 0 {
			pa.Min = other.Min
		}
	case AggMax:
		if !other.HasVal || isNaNValue(other.Max) {
			return
		}
		if !pa.HasVal {
			pa.Max = other.Max
			pa.HasVal = true
		} else if cmp, ok := comparePredicateValues(other.Max, pa.Max); ok && cmp > 0 {
			pa.Max = other.Max
		}
	}
}

func (pa PartialAggregate) finalize() any {
	switch pa.Op {
	case AggCount:
		return pa.Count
	case AggSum:
		if !pa.HasVal {
			return float64(0)
		}
		return pa.Sum
	case AggAvg:
		if pa.Count == 0 {
			return nil
		}
		return pa.Sum / float64(pa.Count)
	case AggMin:
		if !pa.HasVal {
			return nil
		}
		return pa.Min
	case AggMax:
		if !pa.HasVal {
			return nil
		}
		return pa.Max
	default:
		return nil
	}
}

// PartialGroup holds one range's partial aggregates for a single GROUP BY key.
type PartialGroup struct {
	GroupKey    string             `json:"k"`
	GroupValues []any              `json:"gv,omitempty"`
	Aggregates  []PartialAggregate `json:"a"`
}

// ProjectedRow holds one projected row shipped from a range owner.
type ProjectedRow struct {
	Key    []byte         `json:"k,omitempty"`
	Fields map[string]any `json:"f"`
}

// PartialRangeResult is the compact wire payload returned by one range owner.
type PartialRangeResult struct {
	Groups          []PartialGroup `json:"g,omitempty"`
	Rows            []ProjectedRow `json:"r,omitempty"`
	WireBytes       int64          `json:"-"`
	RowsScanned     int64          `json:"-"`
	RowsMatched     int64          `json:"-"`
	RowsTransferred int64          `json:"-"`
}

// PushdownRangeRequest describes a single range's pushed-down local sub-plan.
type PushdownRangeRequest struct {
	Range          rangedir.RangeDescriptor
	StartKey       []byte
	EndKey         []byte
	ReadTS         hlc.Timestamp
	Isolation      txn.IsolationLevel
	TxnID          txn.TxnID
	Priority       uint64
	AsOfSystemTime bool
	Where          *Predicate
	Projections    []string
	GroupBy        []string
	Aggregates     []AggregateSpec
	OrderBy        []OrderBySpec
	Limit          int
	Offset         int
	PageSize       int
	MaxMemoryBytes int64
}

// PushdownExecutor executes a pushed-down sub-plan on a single range owner.
type PushdownExecutor interface {
	ExecuteRange(ctx context.Context, req PushdownRangeRequest) (PartialRangeResult, error)
}

// ExecutionStats reports query execution and wire-byte telemetry.
type ExecutionStats struct {
	WireBytesTransferred int64
	RowsScanned          int64
	RowsMatched          int64
	RowsTransferred      int64
	RangesQueried        int
	SplitRetries         int64
	PeakMemoryBytes      int64
}

// PlanResult is the final coordinator output of a DistributedPlan.
type PlanResult struct {
	Rows  []map[string]any
	Stats ExecutionStats
}

// DistributedPlan describes a distributed SQL/Mongo query with predicate,
// projection, ORDER BY/LIMIT, and partial GROUP BY/aggregate pushdown.
type DistributedPlan struct {
	StartKey            []byte
	EndKey              []byte
	ReadTS              hlc.Timestamp
	Isolation           txn.IsolationLevel
	TxnID               txn.TxnID
	Priority            uint64
	AsOfSystemTime      bool
	Where               *Predicate
	Projections         []string
	GroupBy             []string
	Aggregates          []AggregateSpec
	OrderBy             []OrderBySpec
	Limit               int
	Offset              int
	PageSize            int
	MaxConcurrency      int
	MaxQueryMemoryBytes int64
	World               *dst.World
}

func (p *DistributedPlan) isAggregate() bool { return len(p.Aggregates) > 0 || len(p.GroupBy) > 0 }

func (p *DistributedPlan) validate() error {
	if p == nil {
		return fmt.Errorf("%w: nil plan", ErrInvalidPlan)
	}
	if p.ReadTS.IsZero() {
		return fmt.Errorf("%w: ReadTS must be non-zero", ErrInvalidPlan)
	}
	if len(p.EndKey) > 0 && bytes.Compare(p.StartKey, p.EndKey) >= 0 {
		return fmt.Errorf("%w: StartKey >= EndKey", ErrInvalidPlan)
	}
	if p.Limit < 0 || p.Offset < 0 {
		return fmt.Errorf("%w: negative Limit or Offset", ErrInvalidPlan)
	}
	return nil
}

// Execute fans out pushed-down sub-plans to all ranges covering [StartKey, EndKey)
// at a single consistent ReadTS, transparently healing mid-scan range splits,
// enforcing MaxQueryMemoryBytes, and merging partial results at the coordinator.
func (p *DistributedPlan) Execute(ctx context.Context, cache *rangedir.RangeCache, exec PushdownExecutor) (PlanResult, error) {
	if err := p.validate(); err != nil {
		return PlanResult{}, err
	}
	if cache == nil || exec == nil {
		return PlanResult{}, fmt.Errorf("%w: cache and executor required", ErrInvalidPlan)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	w := resolveWorld(p.World, ctx)
	maxConc := p.MaxConcurrency
	if maxConc <= 0 {
		maxConc = DefaultMaxConcurrency
	}
	budget := NewMemoryBudget(p.MaxQueryMemoryBytes)

	spans, err := resolveSpan(ctx, cache, p.StartKey, p.EndKey)
	if err != nil {
		return PlanResult{}, err
	}

	type shardOutcome struct {
		partials []PartialRangeResult
		retries  int64
		ranges   int
		err      error
	}
	execCtx, cancel := dst.WithCancel(w, ctx)
	defer cancel()

	outcomes := make([]shardOutcome, len(spans))
	sem := dst.MakeChan[struct{}](w, maxConc)
	var (
		wg          dst.WaitGroup
		firstErr    atomic.Pointer[error]
		dispatchErr error
	)

	for i, sp := range spans {
		i, sp := i, sp
		var aborted bool
		dst.Select2(w,
			dst.OnSend(sem, struct{}{}, nil),
			dst.OnDone(execCtx, func() { aborted = true }),
		)
		if aborted {
			dispatchErr = execCtx.Err()
			break
		}
		wg.Add(1)
		w.Go(func() {
			defer wg.Done()
			defer func() { _, _ = sem.Recv() }()
			partials, retries, rcnt, rerr := p.executeSubSpanWithSplitRetry(execCtx, cache, exec, sp)
			if rerr != nil {
				errCopy := rerr
				if firstErr.CompareAndSwap(nil, &errCopy) {
					cancel()
				}
			}
			outcomes[i] = shardOutcome{partials: partials, retries: retries, ranges: rcnt, err: rerr}
		})
	}
	wg.Wait()

	if ep := firstErr.Load(); ep != nil {
		return PlanResult{}, *ep
	}
	if dispatchErr != nil {
		return PlanResult{}, dispatchErr
	}

	var stats ExecutionStats
	for _, o := range outcomes {
		if o.err != nil {
			return PlanResult{}, o.err
		}
		stats.SplitRetries += o.retries
		stats.RangesQueried += o.ranges
		for _, pr := range o.partials {
			stats.WireBytesTransferred += pr.WireBytes
			stats.RowsScanned += pr.RowsScanned
			stats.RowsMatched += pr.RowsMatched
			stats.RowsTransferred += pr.RowsTransferred
		}
	}

	var rows []map[string]any
	if p.isAggregate() {
		merger, merr := NewPushdownAggregateMerger(p.GroupBy, p.Aggregates, budget)
		if merr != nil {
			return PlanResult{}, merr
		}
		for _, o := range outcomes {
			for _, pr := range o.partials {
				if err := merger.AddPartial(pr.Groups); err != nil {
					return PlanResult{}, err
				}
			}
		}
		rows, err = merger.Finalize(p.OrderBy, p.Limit, p.Offset)
		if err != nil {
			return PlanResult{}, err
		}
	} else {
		rows, err = mergeProjectedRows(outcomesSlice(outcomes), p.OrderBy, p.Projections, p.Limit, p.Offset, budget)
		if err != nil {
			return PlanResult{}, err
		}
	}
	stats.PeakMemoryBytes = budget.Peak()
	return PlanResult{Rows: rows, Stats: stats}, nil
}

func outcomesSlice[T interface {
	~struct {
		partials []PartialRangeResult
		retries  int64
		ranges   int
		err      error
	}
}](in []T) []PartialRangeResult {
	var out []PartialRangeResult
	for i := range in {
		s := struct {
			partials []PartialRangeResult
			retries  int64
			ranges   int
			err      error
		}(in[i])
		out = append(out, s.partials...)
	}
	return out
}

func (p *DistributedPlan) executeSubSpanWithSplitRetry(
	ctx context.Context,
	cache *rangedir.RangeCache,
	exec PushdownExecutor,
	initial subSpan,
) ([]PartialRangeResult, int64, int, error) {
	work := []subSpan{initial}
	var (
		results []PartialRangeResult
		retries int64
		ranges  int
	)
	for len(work) > 0 {
		cur := work[0]
		req := PushdownRangeRequest{
			Range:          cur.desc,
			StartKey:       cur.start,
			EndKey:         cur.end,
			ReadTS:         p.ReadTS,
			Isolation:      p.Isolation,
			TxnID:          p.TxnID,
			Priority:       p.Priority,
			AsOfSystemTime: p.AsOfSystemTime,
			Where:          p.Where,
			Projections:    p.Projections,
			GroupBy:        p.GroupBy,
			Aggregates:     p.Aggregates,
			OrderBy:        p.OrderBy,
			Limit:          p.Limit,
			Offset:         p.Offset,
			PageSize:       p.PageSize,
			MaxMemoryBytes: p.MaxQueryMemoryBytes,
		}
		res, err := exec.ExecuteRange(ctx, req)
		if err != nil {
			if isSplitOrEpochErr(err) {
				retries++
				if retries > maxSplitRetries {
					return nil, retries, ranges, err
				}
				if herr := healCacheOnSplit(ctx, cache, cur.desc, err); herr != nil {
					return nil, retries, ranges, herr
				}
				repls, rerr := resolveSpan(ctx, cache, cur.start, cur.end)
				if rerr != nil {
					return nil, retries, ranges, rerr
				}
				nextWork := make([]subSpan, 0, len(repls)+len(work)-1)
				nextWork = append(nextWork, repls...)
				nextWork = append(nextWork, work[1:]...)
				work = nextWork
				continue
			}
			return nil, retries, ranges, err
		}
		results = append(results, res)
		ranges++
		work = work[1:]
	}
	return results, retries, ranges, nil
}

// ExecuteNaivePull executes the same plan by pulling every raw row to the
// coordinator via ScatterGatherIterator (baseline for pushdown telemetry).
func (p *DistributedPlan) ExecuteNaivePull(ctx context.Context, cache *rangedir.RangeCache, scanner RangeScanner) (PlanResult, error) {
	if err := p.validate(); err != nil {
		return PlanResult{}, err
	}
	it, err := NewScatterGatherIterator(ctx, ScatterGatherConfig{
		RangeCache:          cache,
		Scanner:             scanner,
		StartKey:            p.StartKey,
		EndKey:              p.EndKey,
		ReadTS:              p.ReadTS,
		Isolation:           p.Isolation,
		TxnID:               p.TxnID,
		Priority:            p.Priority,
		AsOfSystemTime:      p.AsOfSystemTime,
		PageSize:            p.PageSize,
		MaxConcurrency:      p.MaxConcurrency,
		MaxQueryMemoryBytes: p.MaxQueryMemoryBytes,
		World:               p.World,
	})
	if err != nil {
		return PlanResult{}, err
	}
	defer func() { _ = it.Close() }()

	budget := NewMemoryBudget(p.MaxQueryMemoryBytes)
	var (
		merger  *PushdownAggregateMerger
		topH    *topNHeap
		allRows []ProjectedRow
		matched int64
	)
	if p.isAggregate() {
		merger, err = NewPushdownAggregateMerger(p.GroupBy, p.Aggregates, budget)
		if err != nil {
			return PlanResult{}, err
		}
	} else if p.Limit > 0 && len(p.OrderBy) > 0 {
		topH = newTopNHeap(p.Limit+p.Offset, p.OrderBy, budget)
	}

	neededFields, useFastJSON := collectReferencedFields(p.Where, p.GroupBy, p.Aggregates, p.Projections, p.OrderBy)
	var scratchDoc map[string]any
	if useFastJSON {
		scratchDoc = make(map[string]any, len(neededFields))
	}

	for it.Next() {
		row := it.Row()
		var doc map[string]any
		if useFastJSON {
			if err := decodeNeededJSONFields(row.Value, neededFields, scratchDoc); err != nil {
				return PlanResult{}, err
			}
			doc = scratchDoc
		} else {
			if err := json.Unmarshal(row.Value, &doc); err != nil {
				return PlanResult{}, err
			}
		}
		if p.Where != nil && !p.Where.Eval(doc) {
			continue
		}
		matched++
		if merger != nil {
			if err := merger.AddRow(doc); err != nil {
				return PlanResult{}, err
			}
			continue
		}
		proj := projectDoc(doc, p.Projections, p.OrderBy)
		pr := ProjectedRow{Key: bytes.Clone(row.Key), Fields: proj}
		if topH != nil {
			if err := topH.Offer(pr); err != nil {
				return PlanResult{}, err
			}
		} else {
			if err := budget.Admit(estimateProjectedRowBytes(pr)); err != nil {
				return PlanResult{}, err
			}
			allRows = append(allRows, pr)
		}
	}
	if err := it.Err(); err != nil {
		return PlanResult{}, err
	}
	st := it.Stats()
	stats := ExecutionStats{
		WireBytesTransferred: st.WireBytesTransferred,
		RowsScanned:          st.RowsScanned,
		RowsMatched:          matched,
		RowsTransferred:      st.RowsTransferred,
		SplitRetries:         st.SplitRetries,
		PeakMemoryBytes:      max(st.PeakMemoryBytes, budget.Peak()),
	}
	if merger != nil {
		rows, err := merger.Finalize(p.OrderBy, p.Limit, p.Offset)
		return PlanResult{Rows: rows, Stats: stats}, err
	}
	if topH != nil {
		return PlanResult{Rows: finalizeTopN(topH, p.Projections, p.Offset, p.Limit), Stats: stats}, nil
	}
	rows := finalizePlainRows(allRows, p.OrderBy, p.Projections, p.Offset, p.Limit)
	return PlanResult{Rows: rows, Stats: stats}, nil
}

// --- PushdownAggregateMerger ---

// PushdownAggregateMerger merges partial GROUP BY / aggregate states from
// arbitrary ranges into exact final aggregates under a strict MemoryBudget.
type PushdownAggregateMerger struct {
	groupBy   []string
	aggs      []AggregateSpec
	budget    *MemoryBudget
	groups    map[string]*PartialGroup
	keyBuf    []byte
	keyTmpBuf []byte
}

func NewPushdownAggregateMerger(groupBy []string, aggs []AggregateSpec, budget *MemoryBudget) (*PushdownAggregateMerger, error) {
	if len(aggs) == 0 && len(groupBy) == 0 {
		return nil, fmt.Errorf("%w: merger requires GroupBy or Aggregates", ErrInvalidPlan)
	}
	return &PushdownAggregateMerger{
		groupBy:   append([]string(nil), groupBy...),
		aggs:      append([]AggregateSpec(nil), aggs...),
		budget:    budget,
		groups:    make(map[string]*PartialGroup, 32),
		keyBuf:    make([]byte, 0, 64),
		keyTmpBuf: make([]byte, 0, 64),
	}, nil
}

// AddRow updates the partial group state directly from one decoded row.
func (m *PushdownAggregateMerger) AddRow(doc map[string]any) error {
	var g *PartialGroup
	var ok bool
	if len(m.groupBy) == 0 {
		g, ok = m.groups[""]
		if !ok {
			aggs := make([]PartialAggregate, len(m.aggs))
			for i, sp := range m.aggs {
				aggs[i].Op = sp.Op
			}
			g = &PartialGroup{GroupKey: "", Aggregates: aggs}
			if err := m.budget.Admit(estimateGroupBytes(g)); err != nil {
				return err
			}
			m.groups[""] = g
		}
	} else {
		m.keyBuf, m.keyTmpBuf = appendGroupKeyBytes(m.keyBuf, m.keyTmpBuf, m.groupBy, doc)
		g, ok = m.groups[string(m.keyBuf)]
		if !ok {
			gKey := string(m.keyBuf)
			gVals := make([]any, len(m.groupBy))
			for i, col := range m.groupBy {
				gVals[i] = doc[col]
			}
			aggs := make([]PartialAggregate, len(m.aggs))
			for i, sp := range m.aggs {
				aggs[i].Op = sp.Op
			}
			g = &PartialGroup{GroupKey: gKey, GroupValues: gVals, Aggregates: aggs}
			if err := m.budget.Admit(estimateGroupBytes(g)); err != nil {
				if cap(m.keyBuf) > 4096 {
					m.keyBuf = nil
				}
				if cap(m.keyTmpBuf) > 4096 {
					m.keyTmpBuf = nil
				}
				return err
			}
			m.groups[gKey] = g
		}
		// Cap retained scratch capacity so oversized group keys never remain
		// pinned outside MemoryBudget accounting.
		if cap(m.keyBuf) > 4096 {
			m.keyBuf = nil
		}
		if cap(m.keyTmpBuf) > 4096 {
			m.keyTmpBuf = nil
		}
	}
	for i, sp := range m.aggs {
		g.Aggregates[i].update(sp, doc)
	}
	return nil
}

// AddPartial merges one range's partial group summaries into the global table.
func (m *PushdownAggregateMerger) AddPartial(partials []PartialGroup) error {
	for i := range partials {
		pg := partials[i]
		if len(pg.Aggregates) != len(m.aggs) {
			return fmt.Errorf("%w: partial aggregate count %d != %d", ErrInvalidPlan, len(pg.Aggregates), len(m.aggs))
		}
		dst, ok := m.groups[pg.GroupKey]
		if !ok {
			cp := PartialGroup{
				GroupKey:    pg.GroupKey,
				GroupValues: append([]any(nil), pg.GroupValues...),
				Aggregates:  append([]PartialAggregate(nil), pg.Aggregates...),
			}
			if err := m.budget.Admit(estimateGroupBytes(&cp)); err != nil {
				return err
			}
			m.groups[pg.GroupKey] = &cp
			continue
		}
		for j := range dst.Aggregates {
			dst.Aggregates[j].merge(pg.Aggregates[j])
		}
	}
	return nil
}

// ExportPartials returns the compact slice of partial groups for wire transfer.
func (m *PushdownAggregateMerger) ExportPartials() []PartialGroup {
	out := make([]PartialGroup, 0, len(m.groups))
	for _, g := range m.groups {
		out = append(out, *g)
	}
	return out
}

// Finalize computes final aggregate values (including exact AVG = totalSum / totalCount)
// and applies optional ORDER BY / OFFSET / LIMIT with deterministic GroupKey tie-breaking.
func (m *PushdownAggregateMerger) Finalize(orderBy []OrderBySpec, limit, offset int) ([]map[string]any, error) {
	type keyedRow struct {
		key string
		row map[string]any
	}
	keyed := make([]keyedRow, 0, max(len(m.groups), 1))
	if len(m.groups) == 0 && len(m.groupBy) == 0 {
		// Ungrouped aggregate over 0 rows still emits 1 row (COUNT=0, SUM=0, AVG=nil).
		row := make(map[string]any, len(m.aggs))
		for _, sp := range m.aggs {
			row[sp.outputName()] = (PartialAggregate{Op: sp.Op}).finalize()
		}
		keyed = append(keyed, keyedRow{row: row})
	} else {
		for _, g := range m.groups {
			row := make(map[string]any, len(m.groupBy)+len(m.aggs))
			for i, col := range m.groupBy {
				if i < len(g.GroupValues) {
					row[col] = g.GroupValues[i]
				}
			}
			for i, sp := range m.aggs {
				row[sp.outputName()] = g.Aggregates[i].finalize()
			}
			keyed = append(keyed, keyedRow{key: g.GroupKey, row: row})
		}
	}
	sort.Slice(keyed, func(i, j int) bool {
		if len(orderBy) > 0 {
			if cmp := compareMaps(keyed[i].row, keyed[j].row, orderBy); cmp != 0 {
				return cmp < 0
			}
		}
		return keyed[i].key < keyed[j].key
	})
	if offset > 0 {
		if offset >= len(keyed) {
			return nil, nil
		}
		keyed = keyed[offset:]
	}
	if limit > 0 && len(keyed) > limit {
		keyed = keyed[:limit]
	}
	rows := make([]map[string]any, len(keyed))
	for i := range keyed {
		rows[i] = keyed[i].row
	}
	return rows, nil
}

// --- ScannerPushdownExecutor (Range-Local Pushdown Worker) ---

// ScannerPushdownExecutor executes PushdownRangeRequests locally against a
// RangeScanner, evaluating WHERE predicates, projections, partial GROUP BY
// aggregates, and bounded top-N ORDER BY/LIMIT heaps before wire serialization.
type ScannerPushdownExecutor struct {
	scanner RangeScanner
}

func NewScannerPushdownExecutor(scanner RangeScanner) *ScannerPushdownExecutor {
	return &ScannerPushdownExecutor{scanner: scanner}
}

func (e *ScannerPushdownExecutor) ExecuteRange(ctx context.Context, req PushdownRangeRequest) (PartialRangeResult, error) {
	if e == nil || e.scanner == nil {
		return PartialRangeResult{}, fmt.Errorf("%w: nil scanner", ErrInvalidPlan)
	}
	budget := NewMemoryBudget(req.MaxMemoryBytes)
	isAgg := len(req.Aggregates) > 0 || len(req.GroupBy) > 0
	var (
		merger  *PushdownAggregateMerger
		topH    *topNHeap
		plain   []ProjectedRow
		err     error
		scanned int64
		matched int64
	)
	if isAgg {
		merger, err = NewPushdownAggregateMerger(req.GroupBy, req.Aggregates, budget)
		if err != nil {
			return PartialRangeResult{}, err
		}
	} else if req.Limit > 0 && len(req.OrderBy) > 0 {
		topH = newTopNHeap(req.Limit+req.Offset, req.OrderBy, budget)
	}

	neededFields, useFastJSON := collectReferencedFields(req.Where, req.GroupBy, req.Aggregates, req.Projections, req.OrderBy)
	var scratchDoc map[string]any
	if useFastJSON {
		scratchDoc = make(map[string]any, len(neededFields))
	}

	pageSize := req.PageSize
	if pageSize <= 0 {
		pageSize = DefaultPageSize
	}
	var (
		hasResume   bool
		resumeAfter []byte
	)
	for {
		page, perr := e.scanner.ScanPage(ctx, ScanPageRequest{
			Range:          req.Range,
			StartKey:       req.StartKey,
			EndKey:         req.EndKey,
			ResumeAfter:    resumeAfter,
			HasResume:      hasResume,
			ReadTS:         req.ReadTS,
			Isolation:      req.Isolation,
			TxnID:          req.TxnID,
			Priority:       req.Priority,
			AsOfSystemTime: req.AsOfSystemTime,
			PageSize:       pageSize,
		})
		if perr != nil {
			return PartialRangeResult{}, perr
		}
		scanned += page.RowsScanned
		for _, row := range page.Rows {
			var doc map[string]any
			if useFastJSON {
				if uerr := decodeNeededJSONFields(row.Value, neededFields, scratchDoc); uerr != nil {
					return PartialRangeResult{}, uerr
				}
				doc = scratchDoc
			} else {
				if uerr := json.Unmarshal(row.Value, &doc); uerr != nil {
					return PartialRangeResult{}, uerr
				}
			}
			if req.Where != nil && !req.Where.Eval(doc) {
				continue
			}
			matched++
			if merger != nil {
				if aerr := merger.AddRow(doc); aerr != nil {
					return PartialRangeResult{}, aerr
				}
				continue
			}
			proj := projectDoc(doc, req.Projections, req.OrderBy)
			pr := ProjectedRow{Key: bytes.Clone(row.Key), Fields: proj}
			if topH != nil {
				if oerr := topH.Offer(pr); oerr != nil {
					return PartialRangeResult{}, oerr
				}
			} else {
				if req.Limit > 0 && len(req.OrderBy) == 0 && len(plain) >= req.Limit+req.Offset {
					break
				}
				if aerr := budget.Admit(estimateProjectedRowBytes(pr)); aerr != nil {
					return PartialRangeResult{}, aerr
				}
				plain = append(plain, pr)
			}
		}
		if !page.HasMore || (req.Limit > 0 && !isAgg && len(req.OrderBy) == 0 && len(plain) >= req.Limit+req.Offset) {
			break
		}
		if len(page.Rows) > 0 {
			resumeAfter = bytes.Clone(page.Rows[len(page.Rows)-1].Key)
			hasResume = true
		} else if len(page.NextResumeAfter) > 0 {
			resumeAfter = bytes.Clone(page.NextResumeAfter)
			hasResume = true
		} else {
			break
		}
	}

	out := PartialRangeResult{RowsScanned: scanned, RowsMatched: matched}
	if merger != nil {
		out.Groups = merger.ExportPartials()
		out.RowsTransferred = int64(len(out.Groups))
	} else if topH != nil {
		out.Rows = topH.DrainSorted()
		out.RowsTransferred = int64(len(out.Rows))
	} else {
		out.Rows = plain
		out.RowsTransferred = int64(len(out.Rows))
	}
	if wire, merr := json.Marshal(out); merr == nil {
		out.WireBytes = int64(len(wire))
	}
	return out, nil
}

// --- Bounded Top-N Heap & Value Comparison Helpers ---

type topNHeap struct {
	limit   int
	orderBy []OrderBySpec
	budget  *MemoryBudget
	items   []ProjectedRow
	mem     []int64
}

func newTopNHeap(limit int, orderBy []OrderBySpec, budget *MemoryBudget) *topNHeap {
	return &topNHeap{
		limit:   limit,
		orderBy: orderBy,
		budget:  budget,
		items:   make([]ProjectedRow, 0, min(limit, 256)),
		mem:     make([]int64, 0, min(limit, 256)),
	}
}

// Max-heap of the "worst" item at index 0 so eviction is O(log LIMIT).
func (h *topNHeap) Len() int { return len(h.items) }
func (h *topNHeap) Less(i, j int) bool {
	return compareProjectedRows(h.items[i], h.items[j], h.orderBy) > 0
}
func (h *topNHeap) Swap(i, j int) {
	h.items[i], h.items[j] = h.items[j], h.items[i]
	h.mem[i], h.mem[j] = h.mem[j], h.mem[i]
}
func (h *topNHeap) Push(x any) {
	pair := x.(struct {
		row ProjectedRow
		mem int64
	})
	h.items = append(h.items, pair.row)
	h.mem = append(h.mem, pair.mem)
}
func (h *topNHeap) Pop() any {
	n := len(h.items) - 1
	r := h.items[n]
	m := h.mem[n]
	h.items = h.items[:n]
	h.mem = h.mem[:n]
	return struct {
		row ProjectedRow
		mem int64
	}{r, m}
}

func (h *topNHeap) Offer(row ProjectedRow) error {
	if h.limit <= 0 {
		return nil
	}
	sz := estimateProjectedRowBytes(row)
	if len(h.items) < h.limit {
		if err := h.budget.Admit(sz); err != nil {
			return err
		}
		heap.Push(h, struct {
			row ProjectedRow
			mem int64
		}{row, sz})
		return nil
	}
	// Replace current worst iff row is strictly better.
	if compareProjectedRows(row, h.items[0], h.orderBy) < 0 {
		delta := sz - h.mem[0]
		if delta > 0 {
			if err := h.budget.Admit(delta); err != nil {
				return err
			}
		} else if delta < 0 {
			h.budget.Release(-delta)
		}
		h.items[0] = row
		h.mem[0] = sz
		heap.Fix(h, 0)
	}
	return nil
}

func (h *topNHeap) DrainSorted() []ProjectedRow {
	out := make([]ProjectedRow, len(h.items))
	copy(out, h.items)
	sort.Slice(out, func(i, j int) bool {
		return compareProjectedRows(out[i], out[j], h.orderBy) < 0
	})
	return out
}

func mergeProjectedRows(partials []PartialRangeResult, orderBy []OrderBySpec, projections []string, limit, offset int, budget *MemoryBudget) ([]map[string]any, error) {
	if limit > 0 && len(orderBy) > 0 {
		th := newTopNHeap(limit+offset, orderBy, budget)
		for _, pr := range partials {
			for _, r := range pr.Rows {
				if err := th.Offer(r); err != nil {
					return nil, err
				}
			}
		}
		return finalizeTopN(th, projections, offset, limit), nil
	}
	var all []ProjectedRow
	for _, pr := range partials {
		for _, r := range pr.Rows {
			if err := budget.Admit(estimateProjectedRowBytes(r)); err != nil {
				return nil, err
			}
			all = append(all, r)
		}
	}
	return finalizePlainRows(all, orderBy, projections, offset, limit), nil
}

func finalizeTopN(th *topNHeap, projections []string, offset, limit int) []map[string]any {
	sorted := th.DrainSorted()
	if offset > 0 {
		if offset >= len(sorted) {
			return nil
		}
		sorted = sorted[offset:]
	}
	if limit > 0 && len(sorted) > limit {
		sorted = sorted[:limit]
	}
	out := make([]map[string]any, len(sorted))
	for i, r := range sorted {
		out[i] = stripToProjections(r.Fields, projections)
	}
	return out
}

func finalizePlainRows(rows []ProjectedRow, orderBy []OrderBySpec, projections []string, offset, limit int) []map[string]any {
	if len(orderBy) > 0 {
		sort.Slice(rows, func(i, j int) bool {
			return compareProjectedRows(rows[i], rows[j], orderBy) < 0
		})
	}
	if offset > 0 {
		if offset >= len(rows) {
			return nil
		}
		rows = rows[offset:]
	}
	if limit > 0 && len(rows) > limit {
		rows = rows[:limit]
	}
	out := make([]map[string]any, len(rows))
	for i, r := range rows {
		out[i] = stripToProjections(r.Fields, projections)
	}
	return out
}

func projectDoc(doc map[string]any, projections []string, orderBy []OrderBySpec) map[string]any {
	if len(projections) == 0 {
		cp := make(map[string]any, len(doc))
		for k, v := range doc {
			cp[k] = v
		}
		return cp
	}
	out := make(map[string]any, len(projections)+len(orderBy))
	for _, col := range projections {
		if v, ok := doc[col]; ok {
			out[col] = v
		}
	}
	for _, ob := range orderBy {
		if v, ok := doc[ob.Field]; ok {
			out[ob.Field] = v
		}
	}
	return out
}

func stripToProjections(fields map[string]any, projections []string) map[string]any {
	if len(projections) == 0 {
		return fields
	}
	out := make(map[string]any, len(projections))
	for _, col := range projections {
		if v, ok := fields[col]; ok {
			out[col] = v
		}
	}
	return out
}

func buildGroupKey(cols []string, doc map[string]any) (string, []any) {
	if len(cols) == 0 {
		return "", nil
	}
	vals := make([]any, len(cols))
	var b strings.Builder
	for i, c := range cols {
		v := doc[c]
		vals[i] = v
		enc := fmt.Sprintf("%T:%v", v, v)
		fmt.Fprintf(&b, "%d:%s;", len(enc), enc)
	}
	return b.String(), vals
}

func compareProjectedRows(a, b ProjectedRow, orderBy []OrderBySpec) int {
	if cmp := compareMaps(a.Fields, b.Fields, orderBy); cmp != 0 {
		return cmp
	}
	return bytes.Compare(a.Key, b.Key)
}

func compareMaps(a, b map[string]any, orderBy []OrderBySpec) int {
	for _, ob := range orderBy {
		cmp := compareOrderValues(a[ob.Field], b[ob.Field])
		if cmp != 0 {
			if ob.Desc {
				return -cmp
			}
			return cmp
		}
	}
	return 0
}

func isNaNValue(v any) bool {
	f, ok := toFloat64(v)
	return ok && math.IsNaN(f)
}

// comparePredicateValues implements SQL/IEEE-754 comparison for WHERE predicates
// and MIN/MAX aggregates: any NaN or incompatible type returns comparable=false.
func comparePredicateValues(a, b any) (int, bool) {
	if a == nil || b == nil {
		return 0, false
	}
	if af, aok := toFloat64(a); aok {
		bf, bok := toFloat64(b)
		if !bok || math.IsNaN(af) || math.IsNaN(bf) {
			return 0, false
		}
		if af < bf {
			return -1, true
		}
		if af > bf {
			return 1, true
		}
		return 0, true
	}
	switch av := a.(type) {
	case string:
		bv, ok := b.(string)
		if !ok {
			return 0, false
		}
		return strings.Compare(av, bv), true
	case bool:
		bv, ok := b.(bool)
		if !ok {
			return 0, false
		}
		if av == bv {
			return 0, true
		}
		if !av && bv {
			return -1, true
		}
		return 1, true
	default:
		return strings.Compare(fmt.Sprintf("%v", a), fmt.Sprintf("%v", b)), true
	}
}

func valueTypeRank(v any) int {
	if v == nil {
		return 0
	}
	if _, ok := toFloat64(v); ok {
		return 2
	}
	switch v.(type) {
	case bool:
		return 1
	case string:
		return 3
	default:
		return 4
	}
}

// compareOrderValues implements a strict weak total order for ORDER BY and
// topNHeap: NULLS FIRST, numeric values with NaN > +Inf (PostgreSQL order),
// and deterministic type-rank fallback for mixed-type values.
func compareOrderValues(a, b any) int {
	ra, rb := valueTypeRank(a), valueTypeRank(b)
	if ra != rb {
		if ra < rb {
			return -1
		}
		return 1
	}
	switch ra {
	case 0: // nil
		return 0
	case 1: // bool
		av, bv := a.(bool), b.(bool)
		if av == bv {
			return 0
		}
		if !av && bv {
			return -1
		}
		return 1
	case 2: // numeric
		af, _ := toFloat64(a)
		bf, _ := toFloat64(b)
		aNaN, bNaN := math.IsNaN(af), math.IsNaN(bf)
		if aNaN && bNaN {
			return 0
		}
		if aNaN {
			return 1
		}
		if bNaN {
			return -1
		}
		if af < bf {
			return -1
		}
		if af > bf {
			return 1
		}
		return 0
	case 3: // string
		return strings.Compare(a.(string), b.(string))
	default:
		return strings.Compare(fmt.Sprintf("%v", a), fmt.Sprintf("%v", b))
	}
}

func toFloat64(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		return x, true
	case float32:
		return float64(x), true
	case int:
		return float64(x), true
	case int64:
		return float64(x), true
	case int32:
		return float64(x), true
	case uint64:
		return float64(x), true
	case uint32:
		return float64(x), true
	case json.Number:
		f, err := x.Float64()
		return f, err == nil
	default:
		return 0, false
	}
}

func estimateGroupBytes(g *PartialGroup) int64 {
	return 96 + int64(len(g.GroupKey)) + int64(len(g.GroupValues))*32 + int64(len(g.Aggregates))*64
}

func estimateProjectedRowBytes(r ProjectedRow) int64 {
	sz := int64(64 + len(r.Key))
	for k, v := range r.Fields {
		sz += int64(len(k)) + 32
		if s, ok := v.(string); ok {
			sz += int64(len(s))
		}
	}
	return sz
}

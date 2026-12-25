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
	"unicode"

	"github.com/prince776/go-dst-kit/dst"
	"treedb.dev/collections"

	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/rangedir"
	"github.com/tree-db/treedb-distributed/txn"
)

const (
	defaultBM25K1 = 1.2
	defaultBM25B  = 0.75
)

// GlobalBM25Stats holds cluster-wide corpus statistics gathered across all
// ranges at a fixed ReadTS so sharded BM25 scores match single-node BM25 bit-for-bit.
type GlobalBM25Stats struct {
	DocCount    uint64            `json:"doc_count"`
	TotalDocLen uint64            `json:"total_doc_len"`
	TermDF      map[string]uint64 `json:"term_df,omitempty"`
	K1          float64           `json:"k1,omitempty"`
	B           float64           `json:"b,omitempty"`
}

func (g GlobalBM25Stats) k1() float64 {
	if g.K1 > 0 {
		return g.K1
	}
	return defaultBM25K1
}

func (g GlobalBM25Stats) b() float64 {
	if g.B > 0 {
		return g.B
	}
	return defaultBM25B
}

// AvgDocLen returns the global average token count per document.
func (g GlobalBM25Stats) AvgDocLen() float64 {
	if g.DocCount == 0 {
		return 0
	}
	return float64(g.TotalDocLen) / float64(g.DocCount)
}

// IDF computes TreeDB's exact Robertson-Sparck Jones BM25 IDF for term:
// ln(1 + (N - df + 0.5) / (df + 0.5)).
func (g GlobalBM25Stats) IDF(term string) float64 {
	if g.DocCount == 0 {
		return 0
	}
	df := g.TermDF[term]
	if df == 0 || df > g.DocCount {
		return 0
	}
	n := float64(g.DocCount)
	dff := float64(df)
	return math.Log(1.0 + (n-dff+0.5)/(dff+0.5))
}

// ScoreDoc computes the exact global-IDF BM25 score of a document.
func (g GlobalBM25Stats) ScoreDoc(termFreqs map[string]int, docLen int, uniqueQueryTerms []string) float64 {
	if g.DocCount == 0 || docLen <= 0 || len(uniqueQueryTerms) == 0 {
		return 0
	}
	avgDL := g.AvgDocLen()
	if avgDL <= 0 {
		avgDL = 1.0
	}
	k1 := g.k1()
	b := g.b()
	normDenom := 1.0 - b + b*(float64(docLen)/avgDL)
	var score float64
	for _, term := range uniqueQueryTerms {
		tf := termFreqs[term]
		if tf <= 0 {
			continue
		}
		idf := g.IDF(term)
		if idf <= 0 {
			continue
		}
		normTF := float64(tf) / normDenom
		score += idf * ((normTF * (k1 + 1.0)) / (normTF + k1))
	}
	return score
}

// ShardBM25Stats is the compact per-range Phase-1 IDF stats payload.
type ShardBM25Stats struct {
	DocCount    uint64            `json:"doc_count"`
	TotalDocLen uint64            `json:"total_doc_len"`
	TermDF      map[string]uint64 `json:"term_df,omitempty"`
	WireBytes   int64             `json:"-"`
}

// BM25StatsRequest asks one range owner for local document counts and query
// term document frequencies at ReadTS.
type BM25StatsRequest struct {
	Range          rangedir.RangeDescriptor
	StartKey       []byte
	EndKey         []byte
	ReadTS         hlc.Timestamp
	Isolation      txn.IsolationLevel
	AsOfSystemTime bool
	Terms          []string
	TextField      string
	Filter         *Predicate
}

// ScoredHit is one scored candidate (BM25 or HNSW/vector) returned by a shard.
type ScoredHit struct {
	DocID []byte  `json:"id"`
	Score float64 `json:"s"`
}

// HybridShardRequest asks one range owner for its local top-K' BM25 hits
// (scored with GlobalStats) and local top-K' HNSW/vector hits at ReadTS.
type HybridShardRequest struct {
	Range          rangedir.RangeDescriptor
	StartKey       []byte
	EndKey         []byte
	ReadTS         hlc.Timestamp
	Isolation      txn.IsolationLevel
	AsOfSystemTime bool
	QueryTerms     []string
	TextField      string
	GlobalStats    GlobalBM25Stats
	QueryVector    []float32
	VectorField    string
	VectorMetric   collections.VectorMetric
	Filter         *Predicate
	TextTopK       int
	VectorTopK     int
}

// HybridShardResponse holds compact local top-K' candidates from one shard.
type HybridShardResponse struct {
	TextHits    []ScoredHit `json:"t,omitempty"`
	VectorHits  []ScoredHit `json:"v,omitempty"`
	WireBytes   int64       `json:"-"`
	DocsScanned int64       `json:"-"`
}

// HybridShardSearcher abstracts per-range BM25 stats + hybrid candidate search.
type HybridShardSearcher interface {
	CollectBM25Stats(ctx context.Context, req BM25StatsRequest) (ShardBM25Stats, error)
	SearchShard(ctx context.Context, req HybridShardRequest) (HybridShardResponse, error)
}

// RRFFusionOptions configures deterministic Reciprocal Rank Fusion.
type RRFFusionOptions struct {
	RRFK         int
	TextWeight   float64
	VectorWeight float64
	SourceOrder  []collections.HybridCandidateSource
}

// HybridSearchConfig configures DistributedHybridSearch.
type HybridSearchConfig struct {
	RangeCache          *rangedir.RangeCache
	Searcher            HybridShardSearcher
	StartKey            []byte
	EndKey              []byte
	ReadTS              hlc.Timestamp
	Isolation           txn.IsolationLevel
	AsOfSystemTime      bool
	QueryText           string
	TextField           string
	QueryVector         []float32
	VectorField         string
	VectorMetric        collections.VectorMetric
	Filter              *Predicate
	TopK                int
	CandidateLimit      int
	Fusion              RRFFusionOptions
	MaxConcurrency      int
	MaxQueryMemoryBytes int64
	World               *dst.World
}

// HybridSearchOutput is the final RRF-fused result of DistributedHybridSearch.
type HybridSearchOutput struct {
	Results     []collections.HybridSearchResult
	FusionStats collections.HybridSearchStats
	GlobalStats GlobalBM25Stats
	Stats       ExecutionStats
}

// DistributedHybridSearch executes a 2-phase sharded hybrid BM25 + vector search
// at a single consistent HLC ReadTS with global IDF exchange, mid-scan split
// resilience, bounded memory, and deterministic RRF fusion via MergeTopKRRF.
func DistributedHybridSearch(ctx context.Context, cfg HybridSearchConfig) (HybridSearchOutput, error) {
	if cfg.RangeCache == nil || cfg.Searcher == nil {
		return HybridSearchOutput{}, fmt.Errorf("%w: RangeCache and Searcher required", ErrInvalidPlan)
	}
	if len(cfg.EndKey) > 0 && bytes.Compare(cfg.StartKey, cfg.EndKey) >= 0 {
		return HybridSearchOutput{}, fmt.Errorf("%w: StartKey >= EndKey", ErrInvalidPlan)
	}
	if cfg.ReadTS.IsZero() {
		return HybridSearchOutput{}, fmt.Errorf("%w: ReadTS must be non-zero", ErrInvalidPlan)
	}
	if cfg.TopK <= 0 {
		return HybridSearchOutput{}, fmt.Errorf("%w: TopK must be > 0", ErrInvalidPlan)
	}
	queryTerms := uniqueTokens(TokenizeBM25(cfg.QueryText))
	hasText := len(queryTerms) > 0
	hasVec := len(cfg.QueryVector) > 0
	if !hasText && !hasVec {
		return HybridSearchOutput{}, fmt.Errorf("%w: QueryText or QueryVector required", ErrInvalidPlan)
	}
	if hasVec {
		if err := validateVectorMetric(cfg.VectorMetric); err != nil {
			return HybridSearchOutput{}, err
		}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	w := resolveWorld(cfg.World, ctx)
	maxConc := cfg.MaxConcurrency
	if maxConc <= 0 {
		maxConc = DefaultMaxConcurrency
	}
	candK := cfg.CandidateLimit
	if candK <= 0 {
		candK = max(cfg.TopK*2, cfg.TopK)
	}
	textField := cfg.TextField
	if textField == "" {
		textField = "text"
	}
	vecField := cfg.VectorField
	if vecField == "" {
		vecField = "vector"
	}
	metric := cfg.VectorMetric
	budget := NewMemoryBudget(cfg.MaxQueryMemoryBytes)

	spans, err := resolveSpan(ctx, cfg.RangeCache, cfg.StartKey, cfg.EndKey)
	if err != nil {
		return HybridSearchOutput{}, err
	}

	var stats ExecutionStats
	globalStats := GlobalBM25Stats{
		TermDF: make(map[string]uint64, len(queryTerms)),
		K1:     defaultBM25K1,
		B:      defaultBM25B,
	}

	// Phase 1: Lightweight global IDF stats exchange across all covering ranges at ReadTS.
	if hasText {
		type statsOutcome struct {
			shards  []ShardBM25Stats
			retries int64
			err     error
		}
		p1Ctx, p1Cancel := dst.WithCancel(w, ctx)
		outcomes := make([]statsOutcome, len(spans))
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
				dst.OnDone(p1Ctx, func() { aborted = true }),
			)
			if aborted {
				dispatchErr = p1Ctx.Err()
				break
			}
			wg.Add(1)
			w.Go(func() {
				defer wg.Done()
				defer func() { _, _ = sem.Recv() }()
				res, retries, rerr := collectStatsWithSplitRetry(p1Ctx, cfg.RangeCache, cfg.Searcher, cfg, textField, queryTerms, sp)
				if rerr != nil {
					errCopy := rerr
					if firstErr.CompareAndSwap(nil, &errCopy) {
						p1Cancel()
					}
				}
				outcomes[i] = statsOutcome{shards: res, retries: retries, err: rerr}
			})
		}
		wg.Wait()
		p1Cancel()
		if ep := firstErr.Load(); ep != nil {
			return HybridSearchOutput{}, *ep
		}
		if dispatchErr != nil {
			return HybridSearchOutput{}, dispatchErr
		}
		for _, o := range outcomes {
			if o.err != nil {
				return HybridSearchOutput{}, o.err
			}
			stats.SplitRetries += o.retries
			for _, s := range o.shards {
				globalStats.DocCount += s.DocCount
				globalStats.TotalDocLen += s.TotalDocLen
				for term, df := range s.TermDF {
					globalStats.TermDF[term] += df
				}
				stats.WireBytesTransferred += s.WireBytes
			}
		}
	}

	// Re-resolve current spans in case Phase 1 healed any range splits.
	spans, err = resolveSpan(ctx, cfg.RangeCache, cfg.StartKey, cfg.EndKey)
	if err != nil {
		return HybridSearchOutput{}, err
	}

	// Phase 2: Parallel local top-K' BM25 (with global IDF) + vector search at ReadTS.
	type searchOutcome struct {
		resps   []HybridShardResponse
		retries int64
		ranges  int
		err     error
	}
	p2Ctx, p2Cancel := dst.WithCancel(w, ctx)
	searchOutcomes := make([]searchOutcome, len(spans))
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
			dst.OnDone(p2Ctx, func() { aborted = true }),
		)
		if aborted {
			dispatchErr = p2Ctx.Err()
			break
		}
		wg.Add(1)
		w.Go(func() {
			defer wg.Done()
			defer func() { _, _ = sem.Recv() }()
			resps, retries, rcnt, rerr := searchShardWithSplitRetry(p2Ctx, cfg.RangeCache, cfg.Searcher, cfg, textField, vecField, metric, queryTerms, globalStats, candK, sp)
			if rerr != nil {
				errCopy := rerr
				if firstErr.CompareAndSwap(nil, &errCopy) {
					p2Cancel()
				}
			}
			searchOutcomes[i] = searchOutcome{resps: resps, retries: retries, ranges: rcnt, err: rerr}
		})
	}
	wg.Wait()
	p2Cancel()

	if ep := firstErr.Load(); ep != nil {
		return HybridSearchOutput{}, *ep
	}
	if dispatchErr != nil {
		return HybridSearchOutput{}, dispatchErr
	}

	var allText, allVec []ScoredHit
	for _, o := range searchOutcomes {
		if o.err != nil {
			return HybridSearchOutput{}, o.err
		}
		stats.SplitRetries += o.retries
		stats.RangesQueried += o.ranges
		for _, r := range o.resps {
			stats.WireBytesTransferred += r.WireBytes
			stats.RowsScanned += r.DocsScanned
			stats.RowsTransferred += int64(len(r.TextHits) + len(r.VectorHits))
			mem := int64(len(r.TextHits)+len(r.VectorHits)) * 48
			if err := budget.Admit(mem); err != nil {
				return HybridSearchOutput{}, err
			}
			allText = append(allText, r.TextHits...)
			allVec = append(allVec, r.VectorHits...)
		}
	}

	// Phase 3: Trim globally merged BM25 & vector candidate lists to candK and fuse via MergeTopKRRF.
	allText = rankAndTrimHits(allText, candK)
	allVec = rankAndTrimHits(allVec, candK)

	fused, fusionStats, err := MergeTopKRRF(allText, allVec, cfg.Fusion, cfg.TopK)
	if err != nil {
		return HybridSearchOutput{}, err
	}
	stats.PeakMemoryBytes = budget.Peak()
	return HybridSearchOutput{
		Results:     fused,
		FusionStats: fusionStats,
		GlobalStats: globalStats,
		Stats:       stats,
	}, nil
}

// MergeTopKRRF globally ranks BM25 text hits and vector hits (highest score
// first, deterministic tie-break by DocID ascending) and fuses them with
// Reciprocal Rank Fusion via public treedb.dev/collections.FuseHybridSearchCandidates.
func MergeTopKRRF(textHits []ScoredHit, vectorHits []ScoredHit, opts RRFFusionOptions, topK int) ([]collections.HybridSearchResult, collections.HybridSearchStats, error) {
	if topK <= 0 {
		return nil, collections.HybridSearchStats{}, fmt.Errorf("%w: topK must be > 0", ErrInvalidPlan)
	}
	rankedText := rankAndTrimHits(textHits, len(textHits))
	rankedVec := rankAndTrimHits(vectorHits, len(vectorHits))

	cands := make([]collections.HybridSearchCandidate, 0, len(rankedText)+len(rankedVec))
	for i, h := range rankedText {
		cands = append(cands, collections.HybridSearchCandidate{
			ID:         bytes.Clone(h.DocID),
			Source:     collections.HybridCandidateSourceText,
			IndexName:  "bm25",
			SourceRank: i + 1,
			Score:      h.Score,
			ScoreKind:  collections.HybridScoreKindBM25,
		})
	}
	for i, h := range rankedVec {
		cands = append(cands, collections.HybridSearchCandidate{
			ID:         bytes.Clone(h.DocID),
			Source:     collections.HybridCandidateSourceVector,
			IndexName:  "hnsw",
			SourceRank: i + 1,
			Score:      h.Score,
			ScoreKind:  collections.HybridScoreKindVectorSimilarity,
		})
	}
	if len(cands) == 0 {
		return nil, collections.HybridSearchStats{}, nil
	}

	rrfK := opts.RRFK
	if rrfK <= 0 {
		rrfK = collections.HybridFusionDefaultRRFK
	}
	fusionOpts := collections.HybridFusionOptions{
		Method:      collections.HybridFusionMethodRRF,
		RRFK:        rrfK,
		TiePolicy:   collections.HybridFusionTiePolicyScoreBestRankSourceID,
		SourceOrder: opts.SourceOrder,
	}
	if opts.TextWeight != 0 || opts.VectorWeight != 0 {
		tw := opts.TextWeight
		if tw == 0 {
			tw = 1.0
		}
		vw := opts.VectorWeight
		if vw == 0 {
			vw = 1.0
		}
		if tw != 1.0 || vw != 1.0 {
			fusionOpts.Method = collections.HybridFusionMethodWeightedRRF
			fusionOpts.TextWeight = tw
			fusionOpts.VectorWeight = vw
		}
	}
	return collections.FuseHybridSearchCandidates(cands, fusionOpts, topK)
}

func collectStatsWithSplitRetry(
	ctx context.Context,
	cache *rangedir.RangeCache,
	searcher HybridShardSearcher,
	cfg HybridSearchConfig,
	textField string,
	terms []string,
	initial subSpan,
) ([]ShardBM25Stats, int64, error) {
	work := []subSpan{initial}
	var (
		out     []ShardBM25Stats
		retries int64
	)
	for len(work) > 0 {
		cur := work[0]
		st, err := searcher.CollectBM25Stats(ctx, BM25StatsRequest{
			Range:          cur.desc,
			StartKey:       cur.start,
			EndKey:         cur.end,
			ReadTS:         cfg.ReadTS,
			Isolation:      cfg.Isolation,
			AsOfSystemTime: cfg.AsOfSystemTime,
			Terms:          terms,
			TextField:      textField,
			Filter:         cfg.Filter,
		})
		if err != nil {
			if isSplitOrEpochErr(err) {
				retries++
				if retries > maxSplitRetries {
					return nil, retries, err
				}
				if herr := healCacheOnSplit(ctx, cache, cur.desc, err); herr != nil {
					return nil, retries, herr
				}
				repls, rerr := resolveSpan(ctx, cache, cur.start, cur.end)
				if rerr != nil {
					return nil, retries, rerr
				}
				work = append(repls, work[1:]...)
				continue
			}
			return nil, retries, err
		}
		out = append(out, st)
		work = work[1:]
	}
	return out, retries, nil
}

func searchShardWithSplitRetry(
	ctx context.Context,
	cache *rangedir.RangeCache,
	searcher HybridShardSearcher,
	cfg HybridSearchConfig,
	textField, vecField string,
	metric collections.VectorMetric,
	queryTerms []string,
	globalStats GlobalBM25Stats,
	candK int,
	initial subSpan,
) ([]HybridShardResponse, int64, int, error) {
	work := []subSpan{initial}
	var (
		out     []HybridShardResponse
		retries int64
		ranges  int
	)
	textK, vecK := 0, 0
	if len(queryTerms) > 0 {
		textK = candK
	}
	if len(cfg.QueryVector) > 0 {
		vecK = candK
	}
	for len(work) > 0 {
		cur := work[0]
		resp, err := searcher.SearchShard(ctx, HybridShardRequest{
			Range:          cur.desc,
			StartKey:       cur.start,
			EndKey:         cur.end,
			ReadTS:         cfg.ReadTS,
			Isolation:      cfg.Isolation,
			AsOfSystemTime: cfg.AsOfSystemTime,
			QueryTerms:     queryTerms,
			TextField:      textField,
			GlobalStats:    globalStats,
			QueryVector:    cfg.QueryVector,
			VectorField:    vecField,
			VectorMetric:   metric,
			Filter:         cfg.Filter,
			TextTopK:       textK,
			VectorTopK:     vecK,
		})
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
				work = append(repls, work[1:]...)
				continue
			}
			return nil, retries, ranges, err
		}
		out = append(out, resp)
		ranges++
		work = work[1:]
	}
	return out, retries, ranges, nil
}

// --- ScannerHybridSearcher (Range-Local MVCC BM25 + Vector Searcher) ---

// ScannerHybridSearcher implements HybridShardSearcher over any RangeScanner,
// maintaining strictly bounded top-K' heaps on each range owner.
type ScannerHybridSearcher struct {
	scanner  RangeScanner
	pageSize int
}

func NewScannerHybridSearcher(scanner RangeScanner) *ScannerHybridSearcher {
	return &ScannerHybridSearcher{scanner: scanner, pageSize: DefaultPageSize * 2}
}

func (s *ScannerHybridSearcher) CollectBM25Stats(ctx context.Context, req BM25StatsRequest) (ShardBM25Stats, error) {
	if s == nil || s.scanner == nil {
		return ShardBM25Stats{}, fmt.Errorf("%w: nil scanner", ErrInvalidPlan)
	}
	termSet := make(map[string]struct{}, len(req.Terms))
	for _, t := range req.Terms {
		termSet[t] = struct{}{}
	}
	out := ShardBM25Stats{TermDF: make(map[string]uint64, len(req.Terms))}
	err := s.scanRange(ctx, req.Range, req.StartKey, req.EndKey, req.ReadTS, req.Isolation, req.AsOfSystemTime, func(key []byte, doc map[string]any) {
		if req.Filter != nil && !req.Filter.Eval(doc) {
			return
		}
		text, _ := doc[req.TextField].(string)
		tokens := TokenizeBM25(text)
		out.DocCount++
		out.TotalDocLen += uint64(len(tokens))
		if len(tokens) == 0 || len(termSet) == 0 {
			return
		}
		seen := make(map[string]struct{}, len(termSet))
		for _, tok := range tokens {
			if _, want := termSet[tok]; want {
				if _, dup := seen[tok]; !dup {
					seen[tok] = struct{}{}
					out.TermDF[tok]++
				}
			}
		}
	})
	if err != nil {
		return ShardBM25Stats{}, err
	}
	if wire, merr := json.Marshal(out); merr == nil {
		out.WireBytes = int64(len(wire))
	}
	return out, nil
}

func (s *ScannerHybridSearcher) SearchShard(ctx context.Context, req HybridShardRequest) (HybridShardResponse, error) {
	if s == nil || s.scanner == nil {
		return HybridShardResponse{}, fmt.Errorf("%w: nil scanner", ErrInvalidPlan)
	}
	var (
		textHeap    scoredMinHeap
		vecHeap     scoredMinHeap
		docsScanned int64
	)
	wantText := req.TextTopK > 0 && len(req.QueryTerms) > 0
	wantVec := req.VectorTopK > 0 && len(req.QueryVector) > 0
	if wantVec {
		if err := validateVectorMetric(req.VectorMetric); err != nil {
			return HybridShardResponse{}, err
		}
	}
	termSet := make(map[string]struct{}, len(req.QueryTerms))
	for _, t := range req.QueryTerms {
		termSet[t] = struct{}{}
	}

	err := s.scanRange(ctx, req.Range, req.StartKey, req.EndKey, req.ReadTS, req.Isolation, req.AsOfSystemTime, func(key []byte, doc map[string]any) {
		docsScanned++
		if req.Filter != nil && !req.Filter.Eval(doc) {
			return
		}
		if wantText {
			if text, ok := doc[req.TextField].(string); ok && text != "" {
				tokens := TokenizeBM25(text)
				var tf map[string]int
				for _, tok := range tokens {
					if _, want := termSet[tok]; want {
						if tf == nil {
							tf = make(map[string]int, len(termSet))
						}
						tf[tok]++
					}
				}
				if len(tf) > 0 {
					sc := req.GlobalStats.ScoreDoc(tf, len(tokens), req.QueryTerms)
					if sc > 0 {
						offerScoredHit(&textHeap, ScoredHit{DocID: bytes.Clone(key), Score: sc}, req.TextTopK)
					}
				}
			}
		}
		if wantVec {
			if vec := extractFloat32Slice(doc[req.VectorField]); len(vec) == len(req.QueryVector) {
				sim := VectorSimilarity(req.VectorMetric, req.QueryVector, vec)
				if !math.IsNaN(sim) && !math.IsInf(sim, 0) {
					offerScoredHit(&vecHeap, ScoredHit{DocID: bytes.Clone(key), Score: sim}, req.VectorTopK)
				}
			}
		}
	})
	if err != nil {
		return HybridShardResponse{}, err
	}
	out := HybridShardResponse{
		TextHits:    rankAndTrimHits(textHeap, req.TextTopK),
		VectorHits:  rankAndTrimHits(vecHeap, req.VectorTopK),
		DocsScanned: docsScanned,
	}
	if wire, merr := json.Marshal(out); merr == nil {
		out.WireBytes = int64(len(wire))
	}
	return out, nil
}

func (s *ScannerHybridSearcher) scanRange(
	ctx context.Context,
	desc rangedir.RangeDescriptor,
	startKey, endKey []byte,
	readTS hlc.Timestamp,
	iso txn.IsolationLevel,
	asOf bool,
	fn func(key []byte, doc map[string]any),
) error {
	var (
		hasResume   bool
		resumeAfter []byte
	)
	for {
		page, err := s.scanner.ScanPage(ctx, ScanPageRequest{
			Range:          desc,
			StartKey:       startKey,
			EndKey:         endKey,
			ResumeAfter:    resumeAfter,
			HasResume:      hasResume,
			ReadTS:         readTS,
			Isolation:      iso,
			AsOfSystemTime: asOf,
			PageSize:       s.pageSize,
		})
		if err != nil {
			return err
		}
		for _, row := range page.Rows {
			var doc map[string]any
			if uerr := json.Unmarshal(row.Value, &doc); uerr != nil {
				return uerr
			}
			fn(row.Key, doc)
		}
		if !page.HasMore {
			return nil
		}
		if len(page.Rows) > 0 {
			resumeAfter = bytes.Clone(page.Rows[len(page.Rows)-1].Key)
			hasResume = true
		} else if len(page.NextResumeAfter) > 0 {
			resumeAfter = bytes.Clone(page.NextResumeAfter)
			hasResume = true
		} else {
			return nil
		}
	}
}

// --- Tokenizer, Similarity & Deterministic Ranking Helpers ---

// TokenizeBM25 splits text into lowercased alphanumeric tokens.
func TokenizeBM25(text string) []string {
	var out []string
	start := -1
	for i, r := range text {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			if start < 0 {
				start = i
			}
		} else if start >= 0 {
			out = append(out, strings.ToLower(text[start:i]))
			start = -1
		}
	}
	if start >= 0 {
		out = append(out, strings.ToLower(text[start:]))
	}
	return out
}

func uniqueTokens(tokens []string) []string {
	if len(tokens) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(tokens))
	out := make([]string, 0, len(tokens))
	for _, t := range tokens {
		if _, dup := seen[t]; dup {
			continue
		}
		seen[t] = struct{}{}
		out = append(out, t)
	}
	sort.Strings(out)
	return out
}

func validateVectorMetric(metric collections.VectorMetric) error {
	switch metric {
	case collections.VectorMetricCosine, collections.VectorMetricL2, collections.VectorMetricInnerProduct:
		return nil
	default:
		return fmt.Errorf("%w: unsupported vector metric %d", ErrInvalidPlan, metric)
	}
}

// VectorSimilarity computes higher-is-better similarity for cosine, L2, or inner product.
// Unknown metrics fail closed with math.NaN().
func VectorSimilarity(metric collections.VectorMetric, a, b []float32) float64 {
	if len(a) == 0 || len(a) != len(b) {
		return math.NaN()
	}
	switch metric {
	case collections.VectorMetricCosine:
		var dot, na, nb float64
		for i := range a {
			fa, fb := float64(a[i]), float64(b[i])
			dot += fa * fb
			na += fa * fa
			nb += fb * fb
		}
		denom := math.Sqrt(na) * math.Sqrt(nb)
		if denom == 0 {
			return 0
		}
		return dot / denom
	case collections.VectorMetricL2:
		var sumSq float64
		for i := range a {
			d := float64(a[i]) - float64(b[i])
			sumSq += d * d
		}
		return -sumSq
	case collections.VectorMetricInnerProduct:
		var dot float64
		for i := range a {
			dot += float64(a[i]) * float64(b[i])
		}
		return dot
	default:
		return math.NaN()
	}
}

func extractFloat32Slice(raw any) []float32 {
	switch v := raw.(type) {
	case []float32:
		return v
	case []any:
		out := make([]float32, len(v))
		for i, elem := range v {
			f, ok := toFloat64(elem)
			if !ok {
				return nil
			}
			out[i] = float32(f)
		}
		return out
	default:
		return nil
	}
}

func hitBetter(a, b ScoredHit) bool {
	if a.Score != b.Score {
		return a.Score > b.Score
	}
	return bytes.Compare(a.DocID, b.DocID) < 0
}

type scoredMinHeap []ScoredHit

func (h scoredMinHeap) Len() int           { return len(h) }
func (h scoredMinHeap) Less(i, j int) bool { return !hitBetter(h[i], h[j]) } // worst at root
func (h scoredMinHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *scoredMinHeap) Push(x any)        { *h = append(*h, x.(ScoredHit)) }
func (h *scoredMinHeap) Pop() any {
	old := *h
	n := len(old) - 1
	x := old[n]
	*h = old[:n]
	return x
}

func offerScoredHit(h *scoredMinHeap, cand ScoredHit, k int) {
	if k <= 0 {
		return
	}
	if len(*h) < k {
		heap.Push(h, cand)
		return
	}
	if hitBetter(cand, (*h)[0]) {
		(*h)[0] = cand
		heap.Fix(h, 0)
	}
}

func rankAndTrimHits(hits []ScoredHit, k int) []ScoredHit {
	if len(hits) == 0 || k <= 0 {
		return nil
	}
	best := make(map[string]ScoredHit, len(hits))
	for _, h := range hits {
		id := string(h.DocID)
		if cur, ok := best[id]; !ok || hitBetter(h, cur) {
			best[id] = h
		}
	}
	dedup := make([]ScoredHit, 0, len(best))
	for _, h := range best {
		dedup = append(dedup, h)
	}
	sort.Slice(dedup, func(i, j int) bool { return hitBetter(dedup[i], dedup[j]) })
	if len(dedup) > k {
		dedup = dedup[:k]
	}
	return dedup
}

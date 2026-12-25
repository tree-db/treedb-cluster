// Package distexec implements TreeDB's distributed query execution layer:
// split-resilient streaming scatter-gather iteration at a fixed HLC ReadTS,
// SQL/Mongo predicate & partial-aggregate pushdown, and sharded BM25 + HNSW
// vector RRF hybrid search.
package distexec

import (
	"bytes"
	"container/heap"
	"context"
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/prince776/go-dst-kit/dst"
	"treedb.dev/engine/mvcc"

	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/rangedir"
	"github.com/tree-db/treedb-distributed/txn"
)

const (
	DefaultPageSize            = 256
	DefaultMaxInFlightPages    = 4
	DefaultMaxConcurrency      = 8
	DefaultMaxQueryMemoryBytes = int64(32 << 20)
	maxSplitRetries            = 64
	rowHeaderOverheadBytes     = int64(48)
)

var (
	// ErrQueryMemoryExceeded is returned fail-closed when streaming page buffers,
	// GROUP BY hash tables, or top-N heaps exceed MaxQueryMemoryBytes.
	ErrQueryMemoryExceeded = errors.New("distexec: query memory budget exceeded")
	// ErrInvalidPlan indicates a malformed query plan or configuration.
	ErrInvalidPlan = errors.New("distexec: invalid plan or configuration")
	// ErrSafeTimeExceeded indicates a historical AS OF SYSTEM TIME read requested
	// a ReadTS ahead of a follower replica's SafeTime.
	ErrSafeTimeExceeded = errors.New("distexec: read timestamp exceeds follower safe time")
)

// ScanRow is one MVCC-visible key-value row emitted by a range scan at ReadTS.
type ScanRow struct {
	Key      []byte
	Value    []byte
	CommitTS hlc.Timestamp
}

// ScanPageRequest requests one bounded page of ordered rows from a single range
// at a fixed ReadTS.
type ScanPageRequest struct {
	Range          rangedir.RangeDescriptor
	StartKey       []byte
	EndKey         []byte
	ResumeAfter    []byte
	HasResume      bool
	ReadTS         hlc.Timestamp
	Isolation      txn.IsolationLevel
	TxnID          txn.TxnID
	Priority       uint64
	AsOfSystemTime bool
	PageSize       int
}

// ScanPage is one bounded page returned by RangeScanner.ScanPage.
type ScanPage struct {
	Rows            []ScanRow
	NextResumeAfter []byte
	HasMore         bool
	WireBytes       int64
	RowsScanned     int64
}

// RangeScanner abstracts streaming page reads against local or remote range owners.
type RangeScanner interface {
	ScanPage(ctx context.Context, req ScanPageRequest) (ScanPage, error)
}

// MemoryBudget enforces a lock-free fail-closed byte cap on query RAM.
type MemoryBudget struct {
	limit int64
	used  atomic.Int64
	peak  atomic.Int64
}

// NewMemoryBudget constructs a MemoryBudget capped at limit bytes.
func NewMemoryBudget(limit int64) *MemoryBudget {
	if limit <= 0 {
		limit = DefaultMaxQueryMemoryBytes
	}
	return &MemoryBudget{limit: limit}
}

// Admit reserves n bytes or returns ErrQueryMemoryExceeded fail-closed.
func (b *MemoryBudget) Admit(n int64) error {
	if b == nil || n <= 0 {
		return nil
	}
	for {
		cur := b.used.Load()
		next := cur + n
		if next > b.limit {
			return fmt.Errorf("%w: requested=%d used=%d limit=%d", ErrQueryMemoryExceeded, n, cur, b.limit)
		}
		if b.used.CompareAndSwap(cur, next) {
			for {
				p := b.peak.Load()
				if next <= p || b.peak.CompareAndSwap(p, next) {
					break
				}
			}
			return nil
		}
	}
}

// Release returns n previously admitted bytes to the budget.
func (b *MemoryBudget) Release(n int64) {
	if b == nil || n <= 0 {
		return
	}
	for {
		cur := b.used.Load()
		next := cur - n
		if next < 0 {
			next = 0
		}
		if b.used.CompareAndSwap(cur, next) {
			return
		}
	}
}

func (b *MemoryBudget) Used() int64 {
	if b == nil {
		return 0
	}
	return b.used.Load()
}
func (b *MemoryBudget) Peak() int64 {
	if b == nil {
		return 0
	}
	return b.peak.Load()
}
func (b *MemoryBudget) Limit() int64 {
	if b == nil {
		return 0
	}
	return b.limit
}

// NextKey returns the exact lexicographical immediate successor of key in
// bytes.Compare order so resuming strictly after lastEmittedKey never skips or
// duplicates any key.
func NextKey(key []byte) []byte {
	out := make([]byte, len(key)+1)
	copy(out, key)
	return out
}

// ScatterGatherConfig configures a ScatterGatherIterator.
type ScatterGatherConfig struct {
	RangeCache          *rangedir.RangeCache
	Scanner             RangeScanner
	StartKey            []byte
	EndKey              []byte
	ReadTS              hlc.Timestamp
	Isolation           txn.IsolationLevel
	TxnID               txn.TxnID
	Priority            uint64
	AsOfSystemTime      bool
	PageSize            int
	MaxInFlightPages    int
	MaxConcurrency      int
	MaxQueryMemoryBytes int64
	World               *dst.World
}

// ScatterGatherStats reports wire-byte and streaming telemetry for an iterator.
type ScatterGatherStats struct {
	WireBytesTransferred int64
	RowsScanned          int64
	RowsTransferred      int64
	PagesFetched         int64
	SplitRetries         int64
	PeakMemoryBytes      int64
}

type subSpan struct {
	desc  rangedir.RangeDescriptor
	start []byte
	end   []byte
}

type streamPageMsg struct {
	rows     []ScanRow
	memBytes int64
	err      error
}

type rangeStream struct {
	id        int
	pagesCh   dst.Chan[streamPageMsg]
	creditsCh dst.Chan[struct{}]
	rows      []ScanRow
	idx       int
	pageMem   int64
	done      bool
	err       error
}

func (s *rangeStream) curRow() ScanRow { return s.rows[s.idx] }

type streamHeap []*rangeStream

func (h streamHeap) Len() int { return len(h) }
func (h streamHeap) Less(i, j int) bool {
	cmp := bytes.Compare(h[i].curRow().Key, h[j].curRow().Key)
	if cmp != 0 {
		return cmp < 0
	}
	return h[i].id < h[j].id
}
func (h streamHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *streamHeap) Push(x any)   { *h = append(*h, x.(*rangeStream)) }
func (h *streamHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	old[n-1] = nil
	*h = old[:n-1]
	return item
}

// ScatterGatherIterator streams ordered MVCC rows across arbitrary key ranges at
// a single consistent HLC ReadTS with per-stream bounded credit channels, zero
// global coordinator mutex across RPCs, fail-closed MaxQueryMemoryBytes, and
// transparent mid-scan split recovery.
type ScatterGatherIterator struct {
	cfg    ScatterGatherConfig
	world  *dst.World
	ctx    context.Context
	cancel context.CancelFunc
	budget *MemoryBudget
	wg     dst.WaitGroup

	pending      []subSpan
	nextPending  int
	nextStreamID int
	launched     []*rangeStream
	active       streamHeap
	cur          ScanRow
	hasCur       bool
	hasPrevKey   bool
	prevKey      []byte
	err          error
	closed       bool

	wireBytes       atomic.Int64
	rowsScanned     atomic.Int64
	rowsTransferred atomic.Int64
	pagesFetched    atomic.Int64
	splitRetries    atomic.Int64
}

// NewScatterGatherIterator opens a split-resilient streaming scatter-gather
// iterator covering [cfg.StartKey, cfg.EndKey) at cfg.ReadTS.
func NewScatterGatherIterator(ctx context.Context, cfg ScatterGatherConfig) (*ScatterGatherIterator, error) {
	if cfg.RangeCache == nil || cfg.Scanner == nil {
		return nil, fmt.Errorf("%w: RangeCache and Scanner are required", ErrInvalidPlan)
	}
	if len(cfg.EndKey) > 0 && bytes.Compare(cfg.StartKey, cfg.EndKey) >= 0 {
		return nil, fmt.Errorf("%w: StartKey >= EndKey", ErrInvalidPlan)
	}
	if cfg.ReadTS.IsZero() {
		return nil, fmt.Errorf("%w: ReadTS must be non-zero", ErrInvalidPlan)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if cfg.PageSize <= 0 {
		cfg.PageSize = DefaultPageSize
	}
	if cfg.MaxInFlightPages <= 0 {
		cfg.MaxInFlightPages = DefaultMaxInFlightPages
	}
	if cfg.MaxConcurrency <= 0 {
		cfg.MaxConcurrency = DefaultMaxConcurrency
	}
	if cfg.MaxQueryMemoryBytes <= 0 {
		cfg.MaxQueryMemoryBytes = DefaultMaxQueryMemoryBytes
	}

	w := resolveWorld(cfg.World, ctx)
	spans, err := resolveSpan(ctx, cfg.RangeCache, cfg.StartKey, cfg.EndKey)
	if err != nil {
		return nil, err
	}
	streamCtx, cancel := dst.WithCancel(w, ctx)
	it := &ScatterGatherIterator{
		cfg:     cfg,
		world:   w,
		ctx:     streamCtx,
		cancel:  cancel,
		budget:  NewMemoryBudget(cfg.MaxQueryMemoryBytes),
		pending: spans,
	}
	if err := it.fillActiveWindow(); err != nil {
		_ = it.Close()
		return nil, err
	}
	return it, nil
}

// Next advances the iterator to the next key-ordered row.
func (it *ScatterGatherIterator) Next() bool {
	if it == nil || it.closed || it.err != nil {
		return false
	}
	if err := it.ctx.Err(); err != nil {
		it.err = err
		return false
	}
	for {
		if len(it.active) == 0 {
			if err := it.fillActiveWindow(); err != nil {
				it.err = err
				return false
			}
			if len(it.active) == 0 {
				if err := it.ctx.Err(); err != nil {
					it.err = err
				}
				return false
			}
		}
		top := it.active[0]
		row := top.curRow()
		top.idx++
		if top.idx >= len(top.rows) {
			if err := it.loadNextPage(top); err != nil {
				it.err = err
				return false
			}
			if top.done {
				heap.Pop(&it.active)
				if err := it.fillActiveWindow(); err != nil {
					it.err = err
					return false
				}
			} else {
				heap.Fix(&it.active, 0)
			}
		} else {
			heap.Fix(&it.active, 0)
		}
		// Defense-in-depth strict key deduplication across any split boundary.
		if it.hasPrevKey && bytes.Compare(row.Key, it.prevKey) <= 0 {
			continue
		}
		it.prevKey = append(it.prevKey[:0], row.Key...)
		it.hasPrevKey = true
		it.cur = row
		it.hasCur = true
		return true
	}
}

// Row returns the current row after a successful Next() call.
func (it *ScatterGatherIterator) Row() ScanRow { return it.cur }

// Err returns the first non-EOF error encountered during iteration.
func (it *ScatterGatherIterator) Err() error { return it.err }

// Stats returns wire-byte, page, split-retry, and peak-memory telemetry.
func (it *ScatterGatherIterator) Stats() ScatterGatherStats {
	if it == nil {
		return ScatterGatherStats{}
	}
	return ScatterGatherStats{
		WireBytesTransferred: it.wireBytes.Load(),
		RowsScanned:          it.rowsScanned.Load(),
		RowsTransferred:      it.rowsTransferred.Load(),
		PagesFetched:         it.pagesFetched.Load(),
		SplitRetries:         it.splitRetries.Load(),
		PeakMemoryBytes:      it.budget.Peak(),
	}
}

// Close cancels all in-flight range streams, waits cleanly for all producer
// goroutines to exit, and then drains/releases all memory budget accounting.
func (it *ScatterGatherIterator) Close() error {
	if it == nil || it.closed {
		return nil
	}
	it.closed = true
	it.cancel()
	// Wait for all producers to exit BEFORE draining pagesCh so concurrent
	// OnSend completions are guaranteed to be observed and released.
	it.wg.Wait()
	for _, s := range it.launched {
		if s.pageMem > 0 {
			it.budget.Release(s.pageMem)
			s.pageMem = 0
		}
		for {
			msg, ok, got := s.pagesCh.TryRecv()
			if !got || !ok {
				break
			}
			if msg.memBytes > 0 {
				it.budget.Release(msg.memBytes)
			}
		}
	}
	it.launched = nil
	it.active = nil
	return it.err
}

func (it *ScatterGatherIterator) fillActiveWindow() error {
	for len(it.active) < it.cfg.MaxConcurrency && it.nextPending < len(it.pending) {
		if err := it.ctx.Err(); err != nil {
			return err
		}
		sp := it.pending[it.nextPending]
		it.nextPending++
		s := it.launchStream(sp)
		if err := it.loadNextPage(s); err != nil {
			return err
		}
		if !s.done {
			heap.Push(&it.active, s)
		}
	}
	return nil
}

func (it *ScatterGatherIterator) launchStream(initial subSpan) *rangeStream {
	capPages := it.cfg.MaxInFlightPages
	s := &rangeStream{
		id:        it.nextStreamID,
		pagesCh:   dst.MakeChan[streamPageMsg](it.world, capPages),
		creditsCh: dst.MakeChan[struct{}](it.world, capPages),
	}
	it.nextStreamID++
	it.launched = append(it.launched, s)
	for i := 0; i < capPages; i++ {
		s.creditsCh.Send(struct{}{})
	}
	it.wg.Add(1)
	it.world.Go(func() {
		defer it.wg.Done()
		defer s.pagesCh.Close()
		it.runStreamProducer(s, initial)
	})
	return s
}

func (it *ScatterGatherIterator) runStreamProducer(s *rangeStream, initial subSpan) {
	work := []subSpan{initial}
	retries := 0
	for len(work) > 0 {
		cur := work[0]
		var (
			hasResume   bool
			resumeAfter []byte
		)
		completedCur := true
		for {
			// Acquire one credit token before issuing the next remote ScanPage RPC.
			var canceled bool
			dst.Select2(it.world,
				dst.OnRecv(s.creditsCh, func(_ struct{}, ok bool) {
					if !ok {
						canceled = true
					}
				}),
				dst.OnDone(it.ctx, func() { canceled = true }),
			)
			if canceled {
				return
			}

			req := ScanPageRequest{
				Range:          cur.desc,
				StartKey:       cur.start,
				EndKey:         cur.end,
				ResumeAfter:    resumeAfter,
				HasResume:      hasResume,
				ReadTS:         it.cfg.ReadTS,
				Isolation:      it.cfg.Isolation,
				TxnID:          it.cfg.TxnID,
				Priority:       it.cfg.Priority,
				AsOfSystemTime: it.cfg.AsOfSystemTime,
				PageSize:       it.cfg.PageSize,
			}
			page, err := it.cfg.Scanner.ScanPage(it.ctx, req)
			if err != nil {
				if isSplitOrEpochErr(err) {
					// Return unused credit and heal RangeCache strictly over unread sub-span.
					s.creditsCh.TrySend(struct{}{})
					retries++
					it.splitRetries.Add(1)
					if retries > maxSplitRetries {
						it.sendStreamMsg(s, streamPageMsg{err: err})
						return
					}
					if herr := healCacheOnSplit(it.ctx, it.cfg.RangeCache, cur.desc, err); herr != nil {
						it.sendStreamMsg(s, streamPageMsg{err: herr})
						return
					}
					unreadStart := cur.start
					if hasResume {
						cand := NextKey(resumeAfter)
						if bytes.Compare(cand, unreadStart) > 0 {
							unreadStart = cand
						}
					}
					if len(cur.end) > 0 && bytes.Compare(unreadStart, cur.end) >= 0 {
						break
					}
					replacements, rerr := resolveSpan(it.ctx, it.cfg.RangeCache, unreadStart, cur.end)
					if rerr != nil {
						it.sendStreamMsg(s, streamPageMsg{err: rerr})
						return
					}
					nextWork := make([]subSpan, 0, len(replacements)+len(work)-1)
					nextWork = append(nextWork, replacements...)
					nextWork = append(nextWork, work[1:]...)
					work = nextWork
					completedCur = false
					break
				}
				it.sendStreamMsg(s, streamPageMsg{err: err})
				return
			}

			it.wireBytes.Add(page.WireBytes)
			it.rowsScanned.Add(page.RowsScanned)
			it.rowsTransferred.Add(int64(len(page.Rows)))
			it.pagesFetched.Add(1)

			if len(page.Rows) > 0 {
				resumeAfter = bytes.Clone(page.Rows[len(page.Rows)-1].Key)
				hasResume = true
			} else if len(page.NextResumeAfter) > 0 {
				resumeAfter = bytes.Clone(page.NextResumeAfter)
				hasResume = true
			}

			if len(page.Rows) > 0 {
				memBytes := estimateRowsBytes(page.Rows)
				if aerr := it.budget.Admit(memBytes); aerr != nil {
					it.sendStreamMsg(s, streamPageMsg{err: aerr})
					return
				}
				if !it.sendStreamMsg(s, streamPageMsg{rows: page.Rows, memBytes: memBytes}) {
					it.budget.Release(memBytes)
					return
				}
			} else {
				// Empty page consumed no buffer slot; return credit immediately.
				s.creditsCh.TrySend(struct{}{})
			}

			if !page.HasMore {
				break
			}
		}
		if completedCur {
			work = work[1:]
		}
	}
}

func (it *ScatterGatherIterator) sendStreamMsg(s *rangeStream, msg streamPageMsg) bool {
	var sent bool
	dst.Select2(it.world,
		dst.OnSend(s.pagesCh, msg, func() { sent = true }),
		dst.OnDone(it.ctx, func() { sent = false }),
	)
	return sent
}

func (it *ScatterGatherIterator) loadNextPage(s *rangeStream) error {
	if s.pageMem > 0 {
		it.budget.Release(s.pageMem)
		s.pageMem = 0
		s.creditsCh.TrySend(struct{}{})
	}
	s.rows = nil
	s.idx = 0
	for {
		var (
			msg      streamPageMsg
			ok       bool
			canceled bool
		)
		dst.Select2(it.world,
			dst.OnRecv(s.pagesCh, func(m streamPageMsg, open bool) {
				msg = m
				ok = open
			}),
			dst.OnDone(it.ctx, func() { canceled = true }),
		)
		if canceled {
			s.done = true
			if !it.closed {
				s.err = it.ctx.Err()
				return s.err
			}
			return nil
		}
		if !ok {
			s.done = true
			if !it.closed && it.ctx.Err() != nil {
				s.err = it.ctx.Err()
				return s.err
			}
			return nil
		}
		if msg.err != nil {
			s.done = true
			s.err = msg.err
			return msg.err
		}
		if len(msg.rows) == 0 {
			if msg.memBytes > 0 {
				it.budget.Release(msg.memBytes)
			}
			s.creditsCh.TrySend(struct{}{})
			continue
		}
		s.rows = msg.rows
		s.pageMem = msg.memBytes
		return nil
	}
}

func resolveWorld(w *dst.World, ctx context.Context) *dst.World {
	if w != nil {
		return w
	}
	return dst.Or(dst.FromContext(ctx))
}

func resolveSpan(ctx context.Context, cache *rangedir.RangeCache, start, end []byte) ([]subSpan, error) {
	descs, complete := cache.LookupSpan(start, end)
	if !complete {
		if err := cache.Refresh(ctx); err != nil {
			return nil, err
		}
		descs, complete = cache.LookupSpan(start, end)
		if !complete {
			return nil, fmt.Errorf("%w: incomplete range coverage for [%x, %x)", rangedir.ErrRangeNotFound, start, end)
		}
	}
	spans := make([]subSpan, 0, len(descs))
	for _, d := range descs {
		subStart := bytes.Clone(start)
		if len(d.StartKey) > 0 && (len(subStart) == 0 || bytes.Compare(d.StartKey, subStart) > 0) {
			subStart = bytes.Clone(d.StartKey)
		}
		subEnd := bytes.Clone(end)
		if len(d.EndKey) > 0 && (len(subEnd) == 0 || bytes.Compare(d.EndKey, subEnd) < 0) {
			subEnd = bytes.Clone(d.EndKey)
		}
		if len(subEnd) > 0 && bytes.Compare(subStart, subEnd) >= 0 {
			continue
		}
		spans = append(spans, subSpan{desc: d.Clone(), start: subStart, end: subEnd})
	}
	return spans, nil
}

func isSplitOrEpochErr(err error) bool {
	return errors.Is(err, rangedir.ErrRangeEpochMismatch) || errors.Is(err, txn.ErrRangeSplit)
}

func healCacheOnSplit(ctx context.Context, cache *rangedir.RangeCache, stale rangedir.RangeDescriptor, err error) error {
	var mismatch *rangedir.RangeEpochMismatchError
	if errors.As(err, &mismatch) {
		cache.EvictAndApplyHint(stale, mismatch.Actual)
	}
	return cache.Refresh(ctx)
}

func estimateRowsBytes(rows []ScanRow) int64 {
	var total int64
	for i := range rows {
		total += rowHeaderOverheadBytes + int64(len(rows[i].Key)+len(rows[i].Value))
	}
	return total
}

func effectivePageStart(req ScanPageRequest) ([]byte, bool) {
	effStart := req.StartKey
	if req.HasResume {
		nk := NextKey(req.ResumeAfter)
		if bytes.Compare(nk, effStart) > 0 {
			effStart = nk
		}
	}
	if len(req.EndKey) > 0 && bytes.Compare(effStart, req.EndKey) >= 0 {
		return nil, false
	}
	return effStart, true
}

// --- Built-in RangeScanner Adapters (TxnShardRPC & Streaming MVCC Store) ---

// TxnRangeScannerConfig configures a RangeScanner backed by txn.ShardRPC.
type TxnRangeScannerConfig struct {
	RPC          txn.ShardRPC
	ShardIDFunc  func(desc rangedir.RangeDescriptor) string
	EpochCheck   func(desc rangedir.RangeDescriptor) error
	SafeTimeFunc func(rangeID rangedir.RangeID) hlc.Timestamp
	PageHook     func(ctx context.Context, req ScanPageRequest, pageIdx int) error
}

// TxnRangeScanner adapts txn.ShardRPC to RangeScanner with ReadTS MVCC
// snapshot isolation, IntentWaitQueue / RecoverStagingTxn resolution, optional
// SafeTime follower checks, and RangeEpoch fencing.
type TxnRangeScanner struct {
	cfg     TxnRangeScannerConfig
	pageSeq atomic.Int64
}

func NewTxnRangeScanner(cfg TxnRangeScannerConfig) *TxnRangeScanner {
	return &TxnRangeScanner{cfg: cfg}
}

func (s *TxnRangeScanner) ScanPage(ctx context.Context, req ScanPageRequest) (ScanPage, error) {
	if s == nil || s.cfg.RPC == nil {
		return ScanPage{}, fmt.Errorf("%w: nil TxnRangeScanner RPC", ErrInvalidPlan)
	}
	if err := ctx.Err(); err != nil {
		return ScanPage{}, err
	}
	if s.cfg.PageHook != nil {
		idx := int(s.pageSeq.Add(1) - 1)
		if err := s.cfg.PageHook(ctx, req, idx); err != nil {
			return ScanPage{}, err
		}
	}
	if s.cfg.EpochCheck != nil {
		if err := s.cfg.EpochCheck(req.Range); err != nil {
			return ScanPage{}, err
		}
	}
	if req.AsOfSystemTime && s.cfg.SafeTimeFunc != nil {
		if st := s.cfg.SafeTimeFunc(req.Range.RangeID); !st.IsZero() && st.Less(req.ReadTS) {
			return ScanPage{}, fmt.Errorf("%w: range=%d safeTime=%s readTS=%s", ErrSafeTimeExceeded, req.Range.RangeID, st, req.ReadTS)
		}
	}
	effStart, ok := effectivePageStart(req)
	if !ok {
		return ScanPage{}, nil
	}
	sid := req.Range.PartitionID()
	if s.cfg.ShardIDFunc != nil {
		sid = s.cfg.ShardIDFunc(req.Range)
	}
	rec := txn.TxnRecord{
		ID:        req.TxnID,
		Isolation: req.Isolation,
		Priority:  req.Priority,
		ReadTS:    req.ReadTS,
	}
	if req.AsOfSystemTime {
		rec.Isolation = txn.IsolationSnapshot
	}
	entries, err := s.cfg.RPC.ScanSpan(ctx, sid, &rec, effStart, req.EndKey)
	if err != nil {
		return ScanPage{}, err
	}
	if s.cfg.EpochCheck != nil {
		if err := s.cfg.EpochCheck(req.Range); err != nil {
			return ScanPage{}, err
		}
	}
	pageSize := req.PageSize
	if pageSize <= 0 {
		pageSize = DefaultPageSize
	}
	hasMore := len(entries) > pageSize
	if hasMore {
		entries = entries[:pageSize]
	}
	rows := make([]ScanRow, len(entries))
	var wireBytes int64
	for i, e := range entries {
		rows[i] = ScanRow{Key: e.Key, Value: e.Value, CommitTS: e.CommitTS}
		wireBytes += int64(len(e.Key) + len(e.Value) + hlc.EncodedBytesLen)
	}
	var nextResume []byte
	if hasMore && len(rows) > 0 {
		nextResume = bytes.Clone(rows[len(rows)-1].Key)
	}
	return ScanPage{
		Rows:            rows,
		NextResumeAfter: nextResume,
		HasMore:         hasMore,
		WireBytes:       wireBytes,
		RowsScanned:     int64(len(rows)),
	}, nil
}

// MVCCStoreRangeScannerConfig configures a true O(PageSize) streaming MVCC
// RangeScanner backed by per-range *txn.IntentStore instances.
type MVCCStoreRangeScannerConfig struct {
	StoreForRange func(rangeID rangedir.RangeID) (*txn.IntentStore, error)
	EpochCheck    func(desc rangedir.RangeDescriptor) error
	SafeTimeFunc  func(rangeID rangedir.RangeID) hlc.Timestamp
	PageHook      func(ctx context.Context, req ScanPageRequest, pageIdx int) error
}

// MVCCStoreRangeScanner streams exactly PageSize rows per call directly from
// mvcc.Store.IterateVersions at req.ReadTS without buffering an entire range.
//
// Intended for read-only / AS OF SYSTEM TIME snapshot scans (resolving foreign
// intents with ProvisionalTS <= ReadTS via IntentStore.ReadKey). Active
// read-write transactions requiring read-your-own-writes intent overlay should
// use TxnRangeScanner over txn.ShardRPC.
type MVCCStoreRangeScanner struct {
	cfg       MVCCStoreRangeScannerConfig
	pageCount atomic.Int64
}

func NewMVCCStoreRangeScanner(cfg MVCCStoreRangeScannerConfig) *MVCCStoreRangeScanner {
	return &MVCCStoreRangeScanner{cfg: cfg}
}

func (s *MVCCStoreRangeScanner) ScanPage(ctx context.Context, req ScanPageRequest) (ScanPage, error) {
	if s == nil || s.cfg.StoreForRange == nil {
		return ScanPage{}, fmt.Errorf("%w: nil StoreForRange", ErrInvalidPlan)
	}
	if err := ctx.Err(); err != nil {
		return ScanPage{}, err
	}
	pageIdx := 0
	if req.HasResume {
		pageIdx = 1
	}
	if s.cfg.PageHook != nil {
		if err := s.cfg.PageHook(ctx, req, pageIdx); err != nil {
			return ScanPage{}, err
		}
	}
	if s.cfg.EpochCheck != nil {
		if err := s.cfg.EpochCheck(req.Range); err != nil {
			return ScanPage{}, err
		}
	}
	if req.AsOfSystemTime && s.cfg.SafeTimeFunc != nil {
		if st := s.cfg.SafeTimeFunc(req.Range.RangeID); !st.IsZero() && st.Less(req.ReadTS) {
			return ScanPage{}, fmt.Errorf("%w: range=%d safeTime=%s readTS=%s", ErrSafeTimeExceeded, req.Range.RangeID, st, req.ReadTS)
		}
	}
	effStart, ok := effectivePageStart(req)
	if !ok {
		return ScanPage{}, nil
	}
	store, err := s.cfg.StoreForRange(req.Range.RangeID)
	if err != nil {
		return ScanPage{}, err
	}
	readMVCC, err := req.ReadTS.ToMVCCUint64()
	if err != nil {
		return ScanPage{}, err
	}
	pageSize := req.PageSize
	if pageSize <= 0 {
		pageSize = DefaultPageSize
	}

	// If non-historical read, ensure no blocking intent with ProvisionalTS <= ReadTS
	// exists in [effStart, req.EndKey); if found, delegate resolution to IntentStore.ReadKey.
	if !req.AsOfSystemTime {
		intents, ierr := store.ListIntentsInRange(effStart, req.EndKey)
		if ierr != nil {
			return ScanPage{}, ierr
		}
		rec := txn.TxnRecord{ID: req.TxnID, Isolation: req.Isolation, Priority: req.Priority, ReadTS: req.ReadTS}
		for _, in := range intents {
			if req.Isolation == txn.IsolationSnapshot && req.ReadTS.Less(in.ProvisionalTS) {
				continue
			}
			if _, _, rerr := store.ReadKey(ctx, &rec, in.Key); rerr != nil {
				return ScanPage{}, rerr
			}
		}
	}

	it, err := store.MVCC().IterateVersions(mvcc.VersionIteratorOptions{
		LowerBound:    effStart,
		UpperBound:    req.EndKey,
		ReadTimestamp: readMVCC,
	})
	if err != nil {
		return ScanPage{}, err
	}
	defer func() { _ = it.Close() }()

	rows := make([]ScanRow, 0, min(pageSize, 1024))
	var wireBytes int64
	hasMore := false
	for ; it.Valid(); it.NextKey() {
		ev := it.Entry()
		if ev.State != mvcc.Present {
			continue
		}
		if len(rows) == pageSize {
			hasMore = true
			break
		}
		ts := hlc.Timestamp{WallTime: int64(ev.Timestamp>>8) * 100, Logical: uint32(ev.Timestamp & 0xff)}
		rows = append(rows, ScanRow{Key: ev.Key, Value: ev.Value, CommitTS: ts})
		wireBytes += int64(len(ev.Key) + len(ev.Value) + hlc.EncodedBytesLen)
	}
	if err := it.Error(); err != nil {
		return ScanPage{}, err
	}
	if s.cfg.EpochCheck != nil {
		if err := s.cfg.EpochCheck(req.Range); err != nil {
			return ScanPage{}, err
		}
	}
	var nextResume []byte
	if hasMore && len(rows) > 0 {
		nextResume = bytes.Clone(rows[len(rows)-1].Key)
	}
	s.pageCount.Add(1)
	return ScanPage{
		Rows:            rows,
		NextResumeAfter: nextResume,
		HasMore:         hasMore,
		WireBytes:       wireBytes,
		RowsScanned:     int64(len(rows)),
	}, nil
}

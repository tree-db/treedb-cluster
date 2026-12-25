package txn

import (
	"context"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/tree-db/treedb-distributed/hlc"
)

const resolvedCacheSize = 4096

// TxnResolution is delivered to waiters when a blocking transaction resolves.
type TxnResolution struct {
	TxnID    TxnID
	State    TxnState
	CommitTS hlc.Timestamp
}

// ShouldWound enforces cycle-free Wound-Wait under strict total order (Priority, TxnID).
func ShouldWound(pusherPriority uint64, pusherID TxnID, holderPriority uint64, holderID TxnID) bool {
	if pusherPriority != holderPriority {
		return pusherPriority > holderPriority
	}
	return pusherID.Compare(holderID) > 0
}

type waitEntry struct {
	txnID TxnID
	ch    dst.Chan[TxnResolution]
}

// WaitHandle tracks one waiter registration acquired before releasing latches.
type WaitHandle struct {
	wq     *IntentWaitQueue
	entry  *waitEntry
	res    TxnResolution
	hasRes bool
	closed bool
}

func (h *WaitHandle) Wait(ctx context.Context) (TxnResolution, error) {
	if h == nil {
		return TxnResolution{}, nil
	}
	defer h.Close()
	if h.hasRes {
		return h.res, nil
	}
	if ctx == nil || ctx.Done() == nil {
		res, _ := h.entry.ch.Recv()
		return res, nil
	}
	if err := ctx.Err(); err != nil {
		return TxnResolution{}, err
	}
	var res TxnResolution
	var err error
	dst.Select2(
		h.wq.world,
		dst.OnRecv(h.entry.ch, func(v TxnResolution, _ bool) { res = v }),
		dst.OnDone(ctx, func() { err = ctx.Err() }),
	)
	return res, err
}

func (h *WaitHandle) Close() {
	if h == nil || h.closed || h.entry == nil {
		return
	}
	h.closed = true
	h.wq.mu.Lock()
	if bucket := h.wq.waiters[h.entry.txnID]; bucket != nil {
		delete(bucket, h.entry)
		if len(bucket) == 0 {
			delete(h.wq.waiters, h.entry.txnID)
		}
	}
	h.wq.mu.Unlock()
}

// IntentWaitQueue coordinates event-driven waiting on conflicting write intents.
type IntentWaitQueue struct {
	world        *dst.World
	mu           dst.Mutex
	waiters      map[TxnID]map[*waitEntry]struct{}
	resolved     map[TxnID]TxnResolution
	resolvedRing [resolvedCacheSize]TxnID
	resolvedPos  int
}

func NewIntentWaitQueue(world *dst.World) *IntentWaitQueue {
	return &IntentWaitQueue{
		world:    dst.Or(world),
		waiters:  make(map[TxnID]map[*waitEntry]struct{}),
		resolved: make(map[TxnID]TxnResolution),
	}
}

func (q *IntentWaitQueue) RegisterWait(txnID TxnID) *WaitHandle {
	q.mu.Lock()
	if res, ok := q.resolved[txnID]; ok {
		q.mu.Unlock()
		return &WaitHandle{wq: q, res: res, hasRes: true, closed: true}
	}
	e := &waitEntry{txnID: txnID, ch: dst.MakeChan[TxnResolution](q.world, 1)}
	if q.waiters[txnID] == nil {
		q.waiters[txnID] = make(map[*waitEntry]struct{}, 2)
	}
	q.waiters[txnID][e] = struct{}{}
	q.mu.Unlock()
	return &WaitHandle{wq: q, entry: e}
}

func (q *IntentWaitQueue) WaitForTxn(ctx context.Context, txnID TxnID) (TxnResolution, error) {
	return q.RegisterWait(txnID).Wait(ctx)
}

func (q *IntentWaitQueue) NotifyResolved(txnID TxnID, res TxnResolution) {
	res.TxnID = txnID
	q.mu.Lock()
	if res.State.IsTerminal() {
		if _, ok := q.resolved[txnID]; !ok {
			if ev := q.resolvedRing[q.resolvedPos]; !ev.IsZero() {
				delete(q.resolved, ev)
			}
			q.resolvedRing[q.resolvedPos] = txnID
			q.resolvedPos = (q.resolvedPos + 1) % resolvedCacheSize
		}
		q.resolved[txnID] = res
	}
	bucket := q.waiters[txnID]
	delete(q.waiters, txnID)
	q.mu.Unlock()
	for e := range bucket {
		e.ch.TrySend(res)
	}
}

func (q *IntentWaitQueue) WaiterCount() int {
	q.mu.Lock()
	total := 0
	for _, b := range q.waiters {
		total += len(b)
	}
	q.mu.Unlock()
	return total
}

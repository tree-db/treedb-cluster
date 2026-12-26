package txn

import (
	"errors"
	"sync/atomic"

	"github.com/prince776/go-dst-kit/dst"
	treedb "treedb.dev"
	"treedb.dev/engine/mvcc"
)

const maxGroupCommitWave = 64

type intentKVOp struct {
	key []byte
	val []byte
	del bool
}

type commitNotify struct {
	err    error
	leader bool
}

type rawCommitWaiter struct {
	ops      []intentKVOp
	notify   dst.Chan[commitNotify]
	notified bool
}

type mvccCommitWaiter struct {
	ts       uint64
	muts     []mvcc.Mutation
	notify   dst.Chan[commitNotify]
	notified bool
}

func (w *rawCommitWaiter) complete(err error) {
	if w.notified {
		return
	}
	w.notified = true
	w.notify.Send(commitNotify{err: err})
}

func (w *mvccCommitWaiter) complete(err error) {
	if w.notified {
		return
	}
	w.notified = true
	w.notify.Send(commitNotify{err: err})
}

// GroupCommitStats reports durable WAL group-commit coalescing counters on IntentStore.
type GroupCommitStats struct {
	RawWaves            uint64
	RawWaiters          uint64
	MVCCWaves           uint64
	MVCCWaiters         uint64
	MVCCSplitCollisions uint64
}

// commitCoalescer implements baton-handoff flat combining for durable
// IntentStore writes (both raw KV batches and MVCC commits). At c=1 it adds
// zero sleep and dispatches directly; under concurrent durable fsyncs, waiters
// arriving while a leader is inside WriteSync/CommitGroupAt coalesce into a
// single fsync wave. Each leader executes strictly one wave (covering its own
// write) and immediately hands leadership to the next queued waiter if more
// work remains, preventing starvation while callers hold key/txn latches.
type commitCoalescer struct {
	db    *treedb.DB
	mvcc  *mvcc.Store
	world *dst.World

	rawMu      dst.Mutex
	rawActive  bool
	rawPending []*rawCommitWaiter

	mvccMu      dst.Mutex
	mvccActive  bool
	mvccPending []*mvccCommitWaiter

	rawWaves            atomic.Uint64
	rawWaiters          atomic.Uint64
	mvccWaves           atomic.Uint64
	mvccWaiters         atomic.Uint64
	mvccSplitCollisions atomic.Uint64

	// Optional test hooks invoked right before executing a raw or MVCC wave
	// (outside rawMu/mvccMu) to make coalescing tests deterministic.
	onBeforeRawFlush  func(waveLen int)
	onBeforeMVCCFlush func(waveLen int)
}

func newCommitCoalescer(db *treedb.DB, mvccStore *mvcc.Store, world *dst.World) *commitCoalescer {
	return &commitCoalescer{
		db:    db,
		mvcc:  mvccStore,
		world: dst.Or(world),
	}
}

func (c *commitCoalescer) stats() GroupCommitStats {
	if c == nil {
		return GroupCommitStats{}
	}
	return GroupCommitStats{
		RawWaves:            c.rawWaves.Load(),
		RawWaiters:          c.rawWaiters.Load(),
		MVCCWaves:           c.mvccWaves.Load(),
		MVCCWaiters:         c.mvccWaiters.Load(),
		MVCCSplitCollisions: c.mvccSplitCollisions.Load(),
	}
}

func (c *commitCoalescer) popRawWaveLocked() []*rawCommitWaiter {
	n := len(c.rawPending)
	if n > maxGroupCommitWave {
		n = maxGroupCommitWave
	}
	wave := make([]*rawCommitWaiter, n)
	copy(wave, c.rawPending[:n])
	remaining := len(c.rawPending) - n
	if remaining > 0 {
		copy(c.rawPending, c.rawPending[n:])
	}
	clear(c.rawPending[remaining:])
	c.rawPending = c.rawPending[:remaining]
	return wave
}

func (c *commitCoalescer) handoffRawLeaderLocked() {
	if len(c.rawPending) == 0 {
		c.rawActive = false
		return
	}
	// Keep rawActive = true and transfer the leader baton to the head waiter.
	c.rawPending[0].notify.Send(commitNotify{leader: true})
}

func (c *commitCoalescer) writeRawDurable(ops []intentKVOp) error {
	if len(ops) == 0 {
		return nil
	}
	w := &rawCommitWaiter{
		ops:    ops,
		notify: dst.MakeChan[commitNotify](c.world, 1),
	}

	c.rawMu.Lock()
	c.rawPending = append(c.rawPending, w)
	if c.rawActive {
		c.rawMu.Unlock()
		n, _ := w.notify.Recv()
		if !n.leader {
			return n.err
		}
		// Promoted to leader via baton handoff; w is guaranteed to be at rawPending[0].
		c.rawMu.Lock()
	} else {
		c.rawActive = true
	}

	wave := c.popRawWaveLocked()
	c.rawMu.Unlock()

	var (
		myErr    error
		finished bool
	)
	defer func() {
		if finished {
			return
		}
		panicErr := errors.New("txn: durable group commit aborted by panic")
		for _, item := range wave {
			if item != w {
				item.complete(panicErr)
			}
		}
		c.rawMu.Lock()
		c.handoffRawLeaderLocked()
		c.rawMu.Unlock()
	}()

	if c.onBeforeRawFlush != nil {
		c.onBeforeRawFlush(len(wave))
	}

	myErr = c.flushRawWave(wave, w)
	finished = true

	c.rawMu.Lock()
	c.handoffRawLeaderLocked()
	c.rawMu.Unlock()
	return myErr
}

func (c *commitCoalescer) flushRawSingle(ops []intentKVOp) error {
	if len(ops) == 1 {
		op := ops[0]
		if op.del {
			return c.db.DeleteSync(op.key)
		}
		return c.db.SetSync(op.key, op.val)
	}
	batch := c.db.NewBatchWithSize(len(ops))
	if batch == nil {
		return treedb.ErrClosed
	}
	for _, op := range ops {
		var err error
		if op.del {
			err = batch.Delete(op.key)
		} else {
			err = batch.Set(op.key, op.val)
		}
		if err != nil {
			_ = batch.Close()
			return err
		}
	}
	err := batch.WriteSync()
	return errors.Join(err, batch.Close())
}

func (c *commitCoalescer) flushRawWave(wave []*rawCommitWaiter, self *rawCommitWaiter) error {
	if len(wave) == 1 {
		err := c.flushRawSingle(wave[0].ops)
		c.rawWaves.Add(1)
		c.rawWaiters.Add(1)
		if wave[0] != self {
			wave[0].complete(err)
		}
		return err
	}
	totalOps := 0
	for _, item := range wave {
		totalOps += len(item.ops)
	}
	batch := c.db.NewBatchWithSize(totalOps)
	if batch == nil {
		err := treedb.ErrClosed
		c.rawWaves.Add(1)
		c.rawWaiters.Add(uint64(len(wave)))
		for _, item := range wave {
			if item != self {
				item.complete(err)
			}
		}
		return err
	}
	var stageErr error
	for _, item := range wave {
		for _, op := range item.ops {
			if op.del {
				stageErr = batch.Delete(op.key)
			} else {
				stageErr = batch.Set(op.key, op.val)
			}
			if stageErr != nil {
				break
			}
		}
		if stageErr != nil {
			break
		}
	}
	if stageErr != nil {
		// Pre-write validation/staging failed before touching storage; isolate the
		// bad waiter by executing each waiter independently.
		_ = batch.Close()
		var selfErr error
		for _, item := range wave {
			err := c.flushRawSingle(item.ops)
			c.rawWaves.Add(1)
			c.rawWaiters.Add(1)
			if item == self {
				selfErr = err
			} else {
				item.complete(err)
			}
		}
		return selfErr
	}
	err := errors.Join(batch.WriteSync(), batch.Close())
	c.rawWaves.Add(1)
	c.rawWaiters.Add(uint64(len(wave)))
	for _, item := range wave {
		if item != self {
			item.complete(err)
		}
	}
	return err
}

func (c *commitCoalescer) popMVCCWaveLocked() []*mvccCommitWaiter {
	n := len(c.mvccPending)
	if n > maxGroupCommitWave {
		n = maxGroupCommitWave
	}
	wave := make([]*mvccCommitWaiter, n)
	copy(wave, c.mvccPending[:n])
	remaining := len(c.mvccPending) - n
	if remaining > 0 {
		copy(c.mvccPending, c.mvccPending[n:])
	}
	clear(c.mvccPending[remaining:])
	c.mvccPending = c.mvccPending[:remaining]
	return wave
}

func (c *commitCoalescer) handoffMVCCLeaderLocked() {
	if len(c.mvccPending) == 0 {
		c.mvccActive = false
		return
	}
	// Keep mvccActive = true and transfer the leader baton to the head waiter.
	c.mvccPending[0].notify.Send(commitNotify{leader: true})
}

func (c *commitCoalescer) commitMVCCDurable(ts uint64, muts []mvcc.Mutation) error {
	if len(muts) == 0 {
		return nil
	}
	w := &mvccCommitWaiter{
		ts:     ts,
		muts:   muts,
		notify: dst.MakeChan[commitNotify](c.world, 1),
	}

	c.mvccMu.Lock()
	c.mvccPending = append(c.mvccPending, w)
	if c.mvccActive {
		c.mvccMu.Unlock()
		n, _ := w.notify.Recv()
		if !n.leader {
			return n.err
		}
		// Promoted to leader via baton handoff; w is guaranteed to be at mvccPending[0].
		c.mvccMu.Lock()
	} else {
		c.mvccActive = true
	}

	wave := c.popMVCCWaveLocked()
	c.mvccMu.Unlock()

	var (
		myErr    error
		finished bool
	)
	defer func() {
		if finished {
			return
		}
		panicErr := errors.New("txn: durable MVCC group commit aborted by panic")
		for _, item := range wave {
			if item != w {
				item.complete(panicErr)
			}
		}
		c.mvccMu.Lock()
		c.handoffMVCCLeaderLocked()
		c.mvccMu.Unlock()
	}()

	if c.onBeforeMVCCFlush != nil {
		c.onBeforeMVCCFlush(len(wave))
	}

	myErr = c.flushMVCCWave(wave, w)
	finished = true

	c.mvccMu.Lock()
	c.handoffMVCCLeaderLocked()
	c.mvccMu.Unlock()
	return myErr
}

func isMVCCPreWriteValidationErr(err error) bool {
	return errors.Is(err, mvcc.ErrVersionBelowDiscardFloor) ||
		errors.Is(err, mvcc.ErrInvalidKey) ||
		errors.Is(err, mvcc.ErrZeroTimestamp) ||
		errors.Is(err, mvcc.ErrDuplicateKey)
}

type mvccKeyTS struct {
	key string
	ts  uint64
}

func (c *commitCoalescer) flushMVCCWave(wave []*mvccCommitWaiter, self *mvccCommitWaiter) error {
	if len(wave) == 1 {
		err := c.mvcc.CommitAt(wave[0].ts, wave[0].muts, mvcc.CommitDurable)
		c.mvccWaves.Add(1)
		c.mvccWaiters.Add(1)
		if wave[0] != self {
			wave[0].complete(err)
		}
		return err
	}

	// Partition into collision-free sub-waves (CommitGroupAt rejects duplicate
	// (logicalKey, timestamp) pairs across groups). Record deferred waiters'
	// (key, ts) pairs in `seen` too so no later waiter touching any of a
	// deferred waiter's keys can jump ahead of it in FIFO order.
	var selfErr error
	pending := wave
	for len(pending) > 0 {
		seen := make(map[mvccKeyTS]struct{}, len(pending)*2)
		var batch []*mvccCommitWaiter
		var deferred []*mvccCommitWaiter
		for _, item := range pending {
			collides := false
			for _, m := range item.muts {
				if _, dup := seen[mvccKeyTS{key: string(m.Key), ts: item.ts}]; dup {
					collides = true
					break
				}
			}
			for _, m := range item.muts {
				seen[mvccKeyTS{key: string(m.Key), ts: item.ts}] = struct{}{}
			}
			if collides && len(batch) > 0 {
				deferred = append(deferred, item)
				continue
			}
			batch = append(batch, item)
		}
		if len(deferred) > 0 {
			c.mvccSplitCollisions.Add(1)
		}
		groups := make([]mvcc.CommitGroup, len(batch))
		for i, item := range batch {
			groups[i] = mvcc.CommitGroup{Timestamp: item.ts, Mutations: item.muts}
		}
		err := c.mvcc.CommitGroupAt(groups, mvcc.CommitDurable)
		if err != nil && len(batch) > 1 && isMVCCPreWriteValidationErr(err) {
			// CommitGroupAt rejects pre-write validation errors before touching
			// storage; isolate the offending waiter via per-waiter commits.
			for _, item := range batch {
				ierr := c.mvcc.CommitAt(item.ts, item.muts, mvcc.CommitDurable)
				c.mvccWaves.Add(1)
				c.mvccWaiters.Add(1)
				if item == self {
					selfErr = ierr
				} else {
					item.complete(ierr)
				}
			}
		} else {
			c.mvccWaves.Add(1)
			c.mvccWaiters.Add(uint64(len(batch)))
			for _, item := range batch {
				if item == self {
					selfErr = err
				} else {
					item.complete(err)
				}
			}
		}
		pending = deferred
	}
	return selfErr
}

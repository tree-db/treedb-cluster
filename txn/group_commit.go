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

type rawCommitWaiter struct {
	ops  []intentKVOp
	done dst.Chan[error]
}

type mvccCommitWaiter struct {
	ts   uint64
	muts []mvcc.Mutation
	done dst.Chan[error]
}

// GroupCommitStats reports durable WAL group-commit coalescing counters on IntentStore.
type GroupCommitStats struct {
	RawWaves            uint64
	RawWaiters          uint64
	MVCCWaves           uint64
	MVCCWaiters         uint64
	MVCCSplitCollisions uint64
}

// commitCoalescer implements leader-follower flat combining for durable
// IntentStore writes (both raw KV batches and MVCC commits). At c=1 it adds
// zero sleep and dispatches directly; under concurrent durable fsyncs, waiters
// arriving while a leader is inside WriteSync/CommitGroupAt coalesce into a
// single fsync wave, drastically cutting LatchGuard-over-fdatasync hold times
// while preserving strict write-before-visibility durability.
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

func (c *commitCoalescer) writeRawDurable(ops []intentKVOp) error {
	if len(ops) == 0 {
		return nil
	}
	w := &rawCommitWaiter{
		ops:  ops,
		done: dst.MakeChan[error](c.world, 1),
	}

	c.rawMu.Lock()
	c.rawPending = append(c.rawPending, w)
	if c.rawActive {
		c.rawMu.Unlock()
		err, _ := w.done.Recv()
		return err
	}
	c.rawActive = true
	c.rawMu.Unlock()

	for {
		c.rawMu.Lock()
		if len(c.rawPending) == 0 {
			c.rawActive = false
			c.rawMu.Unlock()
			break
		}
		n := len(c.rawPending)
		if n > maxGroupCommitWave {
			n = maxGroupCommitWave
		}
		wave := make([]*rawCommitWaiter, n)
		copy(wave, c.rawPending[:n])
		remaining := len(c.rawPending) - n
		if remaining == 0 {
			c.rawPending = c.rawPending[:0]
		} else {
			copy(c.rawPending, c.rawPending[n:])
			c.rawPending = c.rawPending[:remaining]
		}
		c.rawMu.Unlock()

		err := c.flushRawWave(wave)
		c.rawWaves.Add(1)
		c.rawWaiters.Add(uint64(len(wave)))
		for _, item := range wave {
			item.done.Send(err)
		}
	}

	err, _ := w.done.Recv()
	return err
}

func (c *commitCoalescer) flushRawWave(wave []*rawCommitWaiter) error {
	if len(wave) == 1 && len(wave[0].ops) == 1 {
		op := wave[0].ops[0]
		if op.del {
			return c.db.DeleteSync(op.key)
		}
		return c.db.SetSync(op.key, op.val)
	}
	totalOps := 0
	for _, item := range wave {
		totalOps += len(item.ops)
	}
	batch := c.db.NewBatchWithSize(totalOps)
	for _, item := range wave {
		for _, op := range item.ops {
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
	}
	err := batch.WriteSync()
	return errors.Join(err, batch.Close())
}

func (c *commitCoalescer) commitMVCCDurable(ts uint64, muts []mvcc.Mutation) error {
	if len(muts) == 0 {
		return nil
	}
	w := &mvccCommitWaiter{
		ts:   ts,
		muts: muts,
		done: dst.MakeChan[error](c.world, 1),
	}

	c.mvccMu.Lock()
	c.mvccPending = append(c.mvccPending, w)
	if c.mvccActive {
		c.mvccMu.Unlock()
		err, _ := w.done.Recv()
		return err
	}
	c.mvccActive = true
	c.mvccMu.Unlock()

	for {
		c.mvccMu.Lock()
		if len(c.mvccPending) == 0 {
			c.mvccActive = false
			c.mvccMu.Unlock()
			break
		}
		n := len(c.mvccPending)
		if n > maxGroupCommitWave {
			n = maxGroupCommitWave
		}
		wave := make([]*mvccCommitWaiter, n)
		copy(wave, c.mvccPending[:n])
		remaining := len(c.mvccPending) - n
		if remaining == 0 {
			c.mvccPending = c.mvccPending[:0]
		} else {
			copy(c.mvccPending, c.mvccPending[n:])
			c.mvccPending = c.mvccPending[:remaining]
		}
		c.mvccMu.Unlock()

		c.flushMVCCWave(wave)
	}

	err, _ := w.done.Recv()
	return err
}

type mvccKeyTS struct {
	key string
	ts  uint64
}

func (c *commitCoalescer) flushMVCCWave(wave []*mvccCommitWaiter) {
	if len(wave) == 1 {
		err := c.mvcc.CommitAt(wave[0].ts, wave[0].muts, mvcc.CommitDurable)
		c.mvccWaves.Add(1)
		c.mvccWaiters.Add(1)
		wave[0].done.Send(err)
		return
	}

	// Partition into collision-free sub-waves (CommitGroupAt rejects duplicate
	// (logicalKey, timestamp) pairs across groups). Exclusive key latches prevent
	// collisions on the same key under normal operation; checking defensively
	// guarantees correctness even if an unlatched caller shares the store.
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
			if collides && len(batch) > 0 {
				deferred = append(deferred, item)
				continue
			}
			for _, m := range item.muts {
				seen[mvccKeyTS{key: string(m.Key), ts: item.ts}] = struct{}{}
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
		c.mvccWaves.Add(1)
		c.mvccWaiters.Add(uint64(len(batch)))
		for _, item := range batch {
			item.done.Send(err)
		}
		pending = deferred
	}
}

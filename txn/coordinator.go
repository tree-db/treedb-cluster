package txn

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
	"sync/atomic"
	"time"

	"github.com/prince776/go-dst-kit/dst"

	"github.com/tree-db/treedb-distributed/hlc"
)

var coordinatorNonceSeq atomic.Uint64

const (
	// MaxAsyncResolveWorkers caps concurrent background intent-resolution
	// goroutines per TxnCoordinator (strictly bounded, never 1 goroutine/commit).
	MaxAsyncResolveWorkers = 16

	// DefaultAsyncResolveQueueSize bounds the post-commit async resolution queue;
	// overflow falls back deterministically to on-read RecoverStagingTxn.
	DefaultAsyncResolveQueueSize = 1024

	defaultMaxCommitBumps = 8
	defaultMaxTxnRetries  = 16
)

// CoordinatorConfig configures a TxnCoordinator.
type CoordinatorConfig struct {
	RPC                   ShardRPC
	Clock                 *hlc.Clock
	World                 *dst.World
	MaxClockOffset        time.Duration
	HeartbeatTTL          time.Duration
	AsyncResolveWorkers   int
	AsyncResolveQueueSize int
	MaxCommitBumps        int
}

// CoordinatorStatsSnapshot reports runtime counters for tests and telemetry.
type CoordinatorStatsSnapshot struct {
	SingleRangeFastPath  int64
	ParallelCommits      int64
	AsyncResolved        int64
	AsyncDroppedFallback int64
	RefreshRPCs          int64
	SerializationAborts  int64
}

type asyncResolveTask struct {
	txnID         TxnID
	anchorKey     []byte
	commitTS      hlc.Timestamp
	state         TxnState
	expectedEpoch uint32
	keys          [][]byte
}

// TxnCoordinator orchestrates single-range 1-phase fast-path commits,
// multi-range 1-RTT Parallel Commits (STAGING), dual SSI/SI isolation, and
// bounded asynchronous post-commit intent resolution.
type TxnCoordinator struct {
	rpc            ShardRPC
	clock          *hlc.Clock
	world          *dst.World
	maxClockOffset time.Duration
	heartbeatTTL   time.Duration
	maxCommitBumps int

	idSeq   atomic.Uint64
	idNonce uint64

	singleRangeFastPath  atomic.Int64
	parallelCommits      atomic.Int64
	asyncResolved        atomic.Int64
	asyncDroppedFallback atomic.Int64
	refreshRPCs          atomic.Int64
	serializationAborts  atomic.Int64

	resolveMu dst.Mutex
	resolveCh dst.Chan[asyncResolveTask]
	closed    bool
	workerWG  dst.WaitGroup
}

// NewTxnCoordinator validates cfg and starts the bounded async resolver pool.
func NewTxnCoordinator(cfg CoordinatorConfig) (*TxnCoordinator, error) {
	if cfg.RPC == nil {
		return nil, fmt.Errorf("%w: nil ShardRPC", ErrInvalidConfig)
	}
	w := dst.Or(cfg.World)
	clk := cfg.Clock
	if clk == nil {
		var err error
		clk, err = hlc.NewClock(hlc.Config{Source: hlc.NewDSTClockSource(w, hlc.DefaultMaxOffset)})
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidConfig, err)
		}
	}
	workers := cfg.AsyncResolveWorkers
	if workers <= 0 {
		workers = MaxAsyncResolveWorkers
	}
	if workers > MaxAsyncResolveWorkers {
		workers = MaxAsyncResolveWorkers
	}
	qsize := cfg.AsyncResolveQueueSize
	if qsize <= 0 {
		qsize = DefaultAsyncResolveQueueSize
	}
	maxBumps := cfg.MaxCommitBumps
	if maxBumps <= 0 {
		maxBumps = defaultMaxCommitBumps
	}
	maxOffset := cfg.MaxClockOffset
	if maxOffset <= 0 {
		maxOffset = clk.MaxOffset()
	}
	if maxOffset <= 0 {
		maxOffset = hlc.DefaultMaxOffset
	}
	ttl := cfg.HeartbeatTTL
	if ttl <= 0 {
		ttl = DefaultTxnHeartbeatTTL
	}

	var nonce uint64
	if dst.Simulated(w) {
		// Deterministic per-coordinator unique prefix inside go-dst-kit simulations.
		nonce = w.Rand().Uint64()
	} else {
		var buf [8]byte
		if _, err := rand.Read(buf[:]); err == nil {
			nonce = binary.BigEndian.Uint64(buf[:])
		} else {
			nonce = uint64(clk.Now().WallTime) ^ (coordinatorNonceSeq.Add(1) * 0x9e3779b97f4a7c15)
		}
	}
	if nonce == 0 {
		nonce = 1
	}

	c := &TxnCoordinator{
		rpc:            cfg.RPC,
		clock:          clk,
		world:          w,
		maxClockOffset: maxOffset,
		heartbeatTTL:   ttl,
		maxCommitBumps: maxBumps,
		idNonce:        nonce,
		resolveCh:      dst.MakeChan[asyncResolveTask](w, qsize),
	}

	for i := 0; i < workers; i++ {
		c.workerWG.Add(1)
		w.Go(c.asyncResolveWorker)
	}
	return c, nil
}

// Close shuts down the bounded async resolver worker pool cleanly with zero
// leaked goroutines. Safe to call multiple times.
func (c *TxnCoordinator) Close() {
	if c == nil {
		return
	}
	c.resolveMu.Lock()
	if c.closed {
		c.resolveMu.Unlock()
		return
	}
	c.closed = true
	c.resolveCh.Close()
	c.resolveMu.Unlock()
	c.workerWG.Wait()
}

// Stats returns a point-in-time snapshot of coordinator metrics.
func (c *TxnCoordinator) Stats() CoordinatorStatsSnapshot {
	if c == nil {
		return CoordinatorStatsSnapshot{}
	}
	return CoordinatorStatsSnapshot{
		SingleRangeFastPath:  c.singleRangeFastPath.Load(),
		ParallelCommits:      c.parallelCommits.Load(),
		AsyncResolved:        c.asyncResolved.Load(),
		AsyncDroppedFallback: c.asyncDroppedFallback.Load(),
		RefreshRPCs:          c.refreshRPCs.Load(),
		SerializationAborts:  c.serializationAborts.Load(),
	}
}

// Clock returns the coordinator's HLC clock.
func (c *TxnCoordinator) Clock() *hlc.Clock { return c.clock }

// RPC returns the coordinator's underlying ShardRPC.
func (c *TxnCoordinator) RPC() ShardRPC { return c.rpc }

func (c *TxnCoordinator) nextTxnID() TxnID {
	var id TxnID
	binary.BigEndian.PutUint64(id[0:8], c.idNonce)
	binary.BigEndian.PutUint64(id[8:16], c.idSeq.Add(1))
	return id
}

func (c *TxnCoordinator) enqueueAsyncResolve(task asyncResolveTask) {
	c.resolveMu.Lock()
	if c.closed {
		c.resolveMu.Unlock()
		c.asyncDroppedFallback.Add(1)
		return
	}
	if !c.resolveCh.TrySend(task) {
		c.asyncDroppedFallback.Add(1)
	}
	c.resolveMu.Unlock()
}

func (c *TxnCoordinator) asyncResolveWorker() {
	defer c.workerWG.Done()
	for {
		task, ok := c.resolveCh.Recv()
		if !ok {
			return
		}
		ctx, cancel := dst.WithTimeout(c.world, dst.WithWorld(context.Background(), c.world), 5*time.Second)
		c.executeResolveTask(ctx, task)
		cancel()
	}
}

func (c *TxnCoordinator) executeResolveTask(ctx context.Context, task asyncResolveTask) {
	resolvedState := task.state
	resolvedCommitTS := task.commitTS
	if len(task.anchorKey) > 0 {
		sid, err := c.rpc.RouteKey(task.anchorKey)
		if err != nil {
			return
		}
		finalRec, err := c.rpc.FinalizeStagingRecord(ctx, sid, task.anchorKey, task.txnID, task.state, task.commitTS, task.expectedEpoch)
		if err != nil || !finalRec.State.IsTerminal() {
			// Do NOT resolve participant intents unless the anchor record reached
			// an authoritative terminal state; on-read RecoverStagingTxn will drive
			// deterministic convergence.
			return
		}
		resolvedState = finalRec.State
		resolvedCommitTS = finalRec.CommitTS
	}
	byShard := make(map[string][][]byte)
	for _, k := range task.keys {
		if sid, err := c.rpc.RouteKey(k); err == nil {
			byShard[sid] = append(byShard[sid], k)
		}
	}
	sids := make([]string, 0, len(byShard))
	for sid := range byShard {
		sids = append(sids, sid)
	}
	sort.Strings(sids)
	for _, sid := range sids {
		_ = c.rpc.ResolveIntentBatch(ctx, sid, task.txnID, resolvedState, resolvedCommitTS, byShard[sid])
	}
	c.asyncResolved.Add(1)
}

// Begin starts a new read-write distributed transaction at the requested
// isolation level (IsolationSerializable or IsolationSnapshot).
func (c *TxnCoordinator) Begin(isolation IsolationLevel) *CoordinatorTx {
	now := c.clock.Now()
	id := c.nextTxnID()
	var maxUnc hlc.Timestamp
	if isolation == IsolationSerializable {
		maxUnc = now.AddWall(c.maxClockOffset)
	}
	return &CoordinatorTx{
		coord:       c,
		id:          id,
		isolation:   isolation,
		priority:    uint64(now.WallTime),
		epoch:       1,
		origReadTS:  now,
		readTS:      now,
		refreshedTS: now,
		commitTS:    now,
		maxUncTS:    maxUnc,
	}
}

// BeginReadOnly starts a live read-only distributed transaction preserving the
// caller's requested isolation level (SERIALIZABLE keeps SSI HLC uncertainty
// and read-set refresh semantics; SNAPSHOT uses SI). Reserve BeginReadOnlyAt
// strictly for explicit historical `AS OF SYSTEM TIME` reads.
func (c *TxnCoordinator) BeginReadOnly(isolation IsolationLevel) *CoordinatorTx {
	tx := c.Begin(isolation)
	tx.readOnly = true
	return tx
}

// BeginReadOnlyAt starts a read-only historical transaction pinned at asOf
// (supporting SQL `AS OF SYSTEM TIME` with zero read-set tracking and zero writes).
func (c *TxnCoordinator) BeginReadOnlyAt(asOf hlc.Timestamp) *CoordinatorTx {
	if asOf.IsZero() {
		asOf = c.clock.Now()
	}
	return &CoordinatorTx{
		coord:       c,
		id:          c.nextTxnID(),
		isolation:   IsolationSnapshot,
		readOnly:    true,
		origReadTS:  asOf,
		readTS:      asOf,
		refreshedTS: asOf,
		commitTS:    asOf,
	}
}

// IsRetryableConflict reports whether err is a retryable serialization /
// write-write / wound conflict (SQLSTATE 40001 / TransientTransactionError).
func IsRetryableConflict(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, ErrSerializationFailure) ||
		errors.Is(err, ErrReadRestart) ||
		errors.Is(err, ErrWriteTooOld) ||
		errors.Is(err, ErrTxnWounded) ||
		errors.Is(err, ErrIntentConflict) ||
		errors.Is(err, ErrRangeSplit)
}

// RunInTxn executes fn inside a distributed transaction, transparently retrying
// retryable serialization/write-write conflicts up to bounded attempts.
func (c *TxnCoordinator) RunInTxn(ctx context.Context, isolation IsolationLevel, fn func(ctx context.Context, tx *CoordinatorTx) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	var lastErr error
	for attempt := 0; attempt < defaultMaxTxnRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		tx := c.Begin(isolation)
		tx.priority += uint64(attempt) * 1000
		if err := fn(ctx, tx); err != nil {
			_ = tx.Abort(ctx)
			if IsRetryableConflict(err) {
				lastErr = err
				continue
			}
			return err
		}
		if err := tx.Commit(ctx); err != nil {
			_ = tx.Abort(ctx)
			if IsRetryableConflict(err) {
				lastErr = err
				continue
			}
			return err
		}
		return nil
	}
	if lastErr != nil {
		return lastErr
	}
	return ErrSerializationFailure
}

// --- CoordinatorTx: Stateful Client Transaction Handle ---

type bufferedWrite struct {
	key   []byte
	value []byte
	op    IntentOp
}

// CoordinatorTx buffers writes locally for 1-RTT Parallel Commit (or 1-Phase
// Single-Range Fast Path), tracks SSI read sets (zero allocation under SI!),
// and enforces Read-Your-Own-Writes.
type CoordinatorTx struct {
	coord       *TxnCoordinator
	id          TxnID
	isolation   IsolationLevel
	readOnly    bool
	priority    uint64
	epoch       uint32
	origReadTS  hlc.Timestamp
	readTS      hlc.Timestamp
	refreshedTS hlc.Timestamp
	commitTS    hlc.Timestamp
	maxUncTS    hlc.Timestamp

	// Buffered writes keyed by string(key) for O(1) Read-Your-Own-Writes.
	writes map[string]bufferedWrite

	// ReadSet tracking — strictly nil/empty under IsolationSnapshot (SI)!
	readKeys     map[string][]byte
	readSpans    []KeySpan
	hasReadValue bool

	// Tracks any intents staged during retry attempts so Abort cleans them up.
	stagedAnchor []byte
	stagedKeys   [][]byte

	closed bool
}

func (tx *CoordinatorTx) ID() TxnID                 { return tx.id }
func (tx *CoordinatorTx) Isolation() IsolationLevel { return tx.isolation }
func (tx *CoordinatorTx) ReadTS() hlc.Timestamp     { return tx.readTS }
func (tx *CoordinatorTx) CommitTS() hlc.Timestamp   { return tx.commitTS }
func (tx *CoordinatorTx) ReadOnly() bool            { return tx.readOnly }

func (tx *CoordinatorTx) recordPointRead(key []byte) {
	tx.hasReadValue = true
	if tx.isolation != IsolationSerializable {
		// SI: zero ReadSet allocation!
		return
	}
	if tx.readKeys == nil {
		tx.readKeys = make(map[string][]byte, 8)
	}
	k := string(key)
	if _, exists := tx.readKeys[k]; !exists {
		tx.readKeys[k] = bytes.Clone(key)
	}
}

func (tx *CoordinatorTx) recordSpanRead(start, end []byte) {
	tx.hasReadValue = true
	if tx.isolation != IsolationSerializable {
		// SI: zero ReadSet allocation!
		return
	}
	tx.readSpans = append(tx.readSpans, KeySpan{Start: bytes.Clone(start), End: bytes.Clone(end)})
}

// Get reads key at tx's consistent snapshot with Read-Your-Own-Writes and SSI
// HLC uncertainty refresh.
func (tx *CoordinatorTx) Get(ctx context.Context, key []byte) ([]byte, bool, error) {
	if tx.closed {
		return nil, false, ErrTxnAborted
	}
	if len(key) == 0 {
		return nil, false, fmt.Errorf("%w: empty key", ErrInvalidRecord)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	// Read-Your-Own-Writes from local write buffer.
	if bw, ok := tx.writes[string(key)]; ok {
		if bw.op == IntentDelete {
			return nil, false, nil
		}
		return bytes.Clone(bw.value), true, nil
	}

	for bump := 0; bump < tx.coord.maxCommitBumps; bump++ {
		sid, err := tx.coord.rpc.RouteKey(key)
		if err != nil {
			return nil, false, err
		}
		rec := tx.readRecord()
		val, found, _, err := tx.coord.rpc.ReadKey(ctx, sid, &rec, key)
		if err == nil {
			tx.recordPointRead(key)
			return val, found, nil
		}
		var uncErr *UncertaintyBumpError
		if errors.As(err, &uncErr) {
			if berr := tx.handleUncertaintyBump(ctx, uncErr.ObservedTS); berr != nil {
				tx.coord.serializationAborts.Add(1)
				return nil, false, berr
			}
			continue
		}
		if IsRetryableConflict(err) {
			tx.coord.serializationAborts.Add(1)
		}
		return nil, false, err
	}
	tx.coord.serializationAborts.Add(1)
	return nil, false, newSerializationError("exceeded HLC uncertainty refresh attempts", ErrReadRestart)
}

// GetForUpdate performs a SELECT ... FOR UPDATE read, checking for concurrent
// modifications and marking the key for write-conflict enforcement at commit.
func (tx *CoordinatorTx) GetForUpdate(ctx context.Context, key []byte) ([]byte, bool, error) {
	if tx.readOnly {
		return nil, false, fmt.Errorf("%w: FOR UPDATE in read-only transaction", ErrInvalidRecord)
	}
	val, found, err := tx.Get(ctx, key)
	if err != nil {
		return nil, false, err
	}
	// Under SSI, key is already in ReadSet; under SI, if the caller does not
	// overwrite key, re-writing its current value only on explicit update or
	// tracking it via write buffer ensures first-committer-wins lock semantics.
	if found {
		if tx.writes == nil {
			tx.writes = make(map[string]bufferedWrite, 4)
		}
		if _, exists := tx.writes[string(key)]; !exists {
			tx.writes[string(key)] = bufferedWrite{key: bytes.Clone(key), value: bytes.Clone(val), op: IntentPut}
		}
	}
	return val, found, nil
}

// Scan reads all committed entries in [start, end) across all covering shards
// merged with local Read-Your-Own-Writes, recording the span in SSI ReadSet.
func (tx *CoordinatorTx) Scan(ctx context.Context, start, end []byte) ([]KVEntry, error) {
	if tx.closed {
		return nil, ErrTxnAborted
	}
	if ctx == nil {
		ctx = context.Background()
	}

	for bump := 0; bump < tx.coord.maxCommitBumps; bump++ {
		routes, err := tx.coord.rpc.RouteSpan(start, end)
		if err != nil {
			return nil, err
		}
		rec := tx.readRecord()
		var (
			merged    []KVEntry
			uncTarget hlc.Timestamp
			splitHit  bool
		)
		for _, rt := range routes {
			entries, serr := tx.coord.rpc.ScanSpan(ctx, rt.ShardID, &rec, rt.Start, rt.End)
			if serr != nil {
				if errors.Is(serr, ErrRangeSplit) {
					splitHit = true
					break
				}
				var uncErr *UncertaintyBumpError
				if errors.As(serr, &uncErr) {
					if uncTarget.Less(uncErr.ObservedTS) {
						uncTarget = uncErr.ObservedTS
					}
					break
				}
				if IsRetryableConflict(serr) {
					tx.coord.serializationAborts.Add(1)
				}
				return nil, serr
			}
			merged = append(merged, entries...)
		}
		if splitHit {
			continue
		}
		if !uncTarget.IsZero() {
			if berr := tx.handleUncertaintyBump(ctx, uncTarget); berr != nil {
				tx.coord.serializationAborts.Add(1)
				return nil, berr
			}
			continue
		}

		tx.recordSpanRead(start, end)
		return tx.overlayWritesOnScan(merged, start, end), nil
	}
	tx.coord.serializationAborts.Add(1)
	return nil, newSerializationError("exceeded HLC uncertainty scan refresh attempts", ErrReadRestart)
}

func (tx *CoordinatorTx) overlayWritesOnScan(base []KVEntry, start, end []byte) []KVEntry {
	if len(tx.writes) == 0 {
		return base
	}
	byKey := make(map[string]KVEntry, len(base)+len(tx.writes))
	for _, e := range base {
		byKey[string(e.Key)] = e
	}
	for k, bw := range tx.writes {
		if (len(start) > 0 && bytes.Compare(bw.key, start) < 0) ||
			(len(end) > 0 && bytes.Compare(bw.key, end) >= 0) {
			continue
		}
		if bw.op == IntentDelete {
			delete(byKey, k)
		} else {
			byKey[k] = KVEntry{Key: bytes.Clone(bw.key), Value: bytes.Clone(bw.value), CommitTS: tx.commitTS}
		}
	}
	out := make([]KVEntry, 0, len(byKey))
	for _, e := range byKey {
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool { return bytes.Compare(out[i].Key, out[j].Key) < 0 })
	return out
}

func (tx *CoordinatorTx) handleUncertaintyBump(ctx context.Context, observedTS hlc.Timestamp) error {
	// Advance local HLC above observedTS so subsequent txns stay causally ordered.
	_, _ = tx.coord.clock.Update(observedTS)
	newTS := observedTS
	if !tx.readTS.Less(newTS) {
		newTS = nextMVCCSafeTimestamp(tx.readTS)
	}
	if tx.hasReadValue {
		if err := tx.refreshAllReadSpans(ctx, tx.refreshedTS, newTS); err != nil {
			return err
		}
	}
	tx.readTS = newTS
	tx.refreshedTS = newTS
	// Ensure CommitTS is strictly greater than observedTS so we never propose a
	// commit timestamp colliding with an existing committed MVCC version.
	minCommit := nextMVCCSafeTimestamp(newTS)
	if tx.commitTS.Less(minCommit) {
		tx.commitTS = minCommit
	}
	// If no writes have been buffered yet, the transaction's entire observed
	// snapshot has been cleanly refreshed to newTS, so advance origReadTS too.
	if len(tx.writes) == 0 {
		tx.origReadTS = newTS
	}
	return nil
}

func (tx *CoordinatorTx) readRecord() TxnRecord {
	return TxnRecord{
		ID:            tx.id,
		Isolation:     tx.isolation,
		Priority:      tx.priority,
		Epoch:         tx.epoch,
		ReadTS:        tx.readTS,
		CommitTS:      tx.commitTS,
		LastHeartbeat: tx.maxUncTS, // passes HLC uncertainty ceiling to ReadKey/ScanSpan
	}
}

// Put buffers a PUT mutation for atomic commit.
func (tx *CoordinatorTx) Put(key, value []byte) error {
	if tx.closed {
		return ErrTxnAborted
	}
	if tx.readOnly {
		return fmt.Errorf("%w: write in read-only transaction", ErrInvalidRecord)
	}
	if len(key) == 0 {
		return fmt.Errorf("%w: empty key", ErrInvalidRecord)
	}
	if tx.writes == nil {
		tx.writes = make(map[string]bufferedWrite, 4)
	}
	tx.writes[string(key)] = bufferedWrite{
		key:   bytes.Clone(key),
		value: bytes.Clone(value),
		op:    IntentPut,
	}
	return nil
}

// Delete buffers a DELETE mutation for atomic commit.
func (tx *CoordinatorTx) Delete(key []byte) error {
	if tx.closed {
		return ErrTxnAborted
	}
	if tx.readOnly {
		return fmt.Errorf("%w: delete in read-only transaction", ErrInvalidRecord)
	}
	if len(key) == 0 {
		return fmt.Errorf("%w: empty key", ErrInvalidRecord)
	}
	if tx.writes == nil {
		tx.writes = make(map[string]bufferedWrite, 4)
	}
	tx.writes[string(key)] = bufferedWrite{
		key: bytes.Clone(key),
		op:  IntentDelete,
	}
	return nil
}

// Commit commits all buffered writes using:
//   - Read-only fast path (0 writes, 0 RPCs if clean)
//   - Single-Range 1-Phase Fast Path (1 consensus round, 0 TxnRecord, 0 intents)
//   - Multi-Range 1-RTT Parallel Commit (STAGING + participant intents in parallel
//     in 1 RTT, returning COMMIT OK immediately and resolving intents asynchronously
//     on the bounded worker pool!)
func (tx *CoordinatorTx) Commit(ctx context.Context) error {
	if tx.closed {
		return ErrTxnAborted
	}
	if ctx == nil {
		ctx = context.Background()
	}
	tx.closed = true

	// Read-only / empty write-set transaction: refresh if SSI commitTS bumped, then done.
	if len(tx.writes) == 0 {
		if tx.isolation == IsolationSerializable && tx.refreshedTS.Less(tx.commitTS) {
			if err := tx.refreshAllReadSpans(ctx, tx.refreshedTS, tx.commitTS); err != nil {
				tx.coord.serializationAborts.Add(1)
				return err
			}
			tx.refreshedTS = tx.commitTS
		}
		return nil
	}

	// Sort all write keys canonically for deterministic AnchorKey and routing.
	allKeys := make([][]byte, 0, len(tx.writes))
	for _, bw := range tx.writes {
		allKeys = append(allKeys, bw.key)
	}
	sort.Slice(allKeys, func(i, j int) bool { return bytes.Compare(allKeys[i], allKeys[j]) < 0 })

	for attempt := 0; attempt < tx.coord.maxCommitBumps; attempt++ {
		// Route writes to current participating shards (re-routing on mid-flight range split).
		shardWrites := make(map[string][]WriteIntent, 4)
		shardOrder := make([]string, 0, 4)
		anchorKey := allKeys[0]
		for _, k := range allKeys {
			bw := tx.writes[string(k)]
			sid, err := tx.coord.rpc.RouteKey(k)
			if err != nil {
				return err
			}
			if _, exists := shardWrites[sid]; !exists {
				shardOrder = append(shardOrder, sid)
			}
			shardWrites[sid] = append(shardWrites[sid], WriteIntent{
				TxnID:     tx.id,
				AnchorKey: anchorKey,
				Epoch:     tx.epoch,
				Priority:  tx.priority,
				Op:        bw.op,
				Key:       bw.key,
				Value:     bw.value,
			})
		}

		// Fast Path 1: Single-Range 1-Phase Commit (0 TxnRecord, 0 intents, 0 cleanup!).
		var err error
		if len(shardOrder) == 1 && len(tx.stagedKeys) == 0 {
			err = tx.commitSingleRange(ctx, shardOrder[0], shardWrites[shardOrder[0]])
		} else {
			// Primary Path: Multi-Range 1-RTT Parallel Commit (STAGING + participant intents in 1 RTT).
			err = tx.commitMultiRangeParallel(ctx, anchorKey, allKeys, shardOrder, shardWrites)
		}
		if errors.Is(err, ErrRangeSplit) {
			tx.epoch++
			continue
		}
		return err
	}
	return ErrRangeSplit
}

func (tx *CoordinatorTx) commitSingleRange(ctx context.Context, shardID string, writes []WriteIntent) error {
	for bump := 0; bump < tx.coord.maxCommitBumps; bump++ {
		if tx.isolation == IsolationSerializable && tx.refreshedTS.Less(tx.commitTS) {
			if err := tx.refreshAllReadSpans(ctx, tx.refreshedTS, tx.commitTS); err != nil {
				tx.coord.serializationAborts.Add(1)
				return err
			}
			tx.refreshedTS = tx.commitTS
		}

		// Partition SSI read set into local-to-shard vs remote shards.
		var (
			localReadKeys  [][]byte
			localReadSpans []KeySpan
			hasRemoteReads bool
		)
		if tx.isolation == IsolationSerializable {
			for _, rk := range tx.readKeys {
				rsid, err := tx.coord.rpc.RouteKey(rk)
				if err != nil {
					return err
				}
				if rsid == shardID {
					localReadKeys = append(localReadKeys, rk)
				} else {
					hasRemoteReads = true
				}
			}
			for _, sp := range tx.readSpans {
				routes, err := tx.coord.rpc.RouteSpan(sp.Start, sp.End)
				if err != nil {
					return err
				}
				for _, rt := range routes {
					if rt.ShardID == shardID {
						localReadSpans = append(localReadSpans, KeySpan{Start: rt.Start, End: rt.End})
					} else {
						hasRemoteReads = true
					}
				}
			}
		}

		reqRec := TxnRecord{
			ID:            tx.id,
			AnchorKey:     writes[0].Key,
			State:         TxnPending,
			Isolation:     tx.isolation,
			Priority:      tx.priority,
			Epoch:         tx.epoch,
			ReadTS:        tx.origReadTS,
			CommitTS:      tx.commitTS,
			LastHeartbeat: tx.refreshedTS,
		}
		if hasRemoteReads {
			reqRec.Participants = [][]byte{{1}}
		}

		committedTS, err := tx.coord.rpc.CommitSingleRange(ctx, shardID, &reqRec, writes, localReadKeys, localReadSpans)
		if err == nil {
			tx.commitTS = committedTS
			_, _ = tx.coord.clock.Update(committedTS)
			tx.coord.singleRangeFastPath.Add(1)
			return nil
		}
		var bumpErr *CommitTSBumpedError
		if errors.As(err, &bumpErr) {
			tx.bumpCommitTS(bumpErr.MinCommitTS)
			continue
		}
		if IsRetryableConflict(err) {
			tx.coord.serializationAborts.Add(1)
		}
		return err
	}
	tx.coord.serializationAborts.Add(1)
	return newSerializationError("exceeded single-range commit bump retries", ErrReadRestart)
}

func (tx *CoordinatorTx) commitMultiRangeParallel(
	ctx context.Context,
	anchorKey []byte,
	allKeys [][]byte,
	shardOrder []string,
	shardWrites map[string][]WriteIntent,
) error {
	anchorShard, err := tx.coord.rpc.RouteKey(anchorKey)
	if err != nil {
		return err
	}
	tx.stagedAnchor = bytes.Clone(anchorKey)
	tx.stagedKeys = allKeys

	for bump := 0; bump < tx.coord.maxCommitBumps; bump++ {
		// If SSI and CommitTS > refreshedTS, validate all read spans before staging.
		if tx.isolation == IsolationSerializable && tx.refreshedTS.Less(tx.commitTS) {
			if err := tx.refreshAllReadSpans(ctx, tx.refreshedTS, tx.commitTS); err != nil {
				tx.cleanupAbortedStaging(ctx, anchorKey, allKeys)
				tx.coord.serializationAborts.Add(1)
				return err
			}
			tx.refreshedTS = tx.commitTS
		}

		stageRec := TxnRecord{
			ID:            tx.id,
			AnchorKey:     anchorKey,
			State:         TxnStaging,
			Isolation:     tx.isolation,
			Priority:      tx.priority,
			Epoch:         tx.epoch,
			ReadTS:        tx.origReadTS,
			CommitTS:      tx.commitTS,
			LastHeartbeat: tx.coord.clock.Now(),
			Participants:  allKeys,
		}

		// Pipeline ALL participant intents + anchor STAGING TxnRecord in parallel (1 RTT!).
		n := len(shardOrder)
		errs := make([]error, n)
		ackTS := make([]hlc.Timestamp, n)
		var wg dst.WaitGroup
		for i, sid := range shardOrder {
			i, sid := i, sid
			intents := shardWrites[sid]
			isAnchor := sid == anchorShard
			recCopy := stageRec
			wg.Add(1)
			tx.coord.world.Go(func() {
				defer wg.Done()
				ts, serr := tx.coord.rpc.StageIntentBatch(ctx, sid, &recCopy, intents, isAnchor)
				ackTS[i] = ts
				errs[i] = serr
			})
		}
		wg.Wait()

		var (
			maxBumpTS    hlc.Timestamp
			firstFatal   error
			anchorStaged bool
			anchorErr    error
		)
		for i, sid := range shardOrder {
			if errs[i] == nil {
				if sid == anchorShard {
					anchorStaged = true
				}
				continue
			}
			if sid == anchorShard {
				anchorErr = errs[i]
			}
			var bumpErr *CommitTSBumpedError
			if errors.As(errs[i], &bumpErr) {
				if maxBumpTS.Less(bumpErr.MinCommitTS) {
					maxBumpTS = bumpErr.MinCommitTS
				}
				continue
			}
			if firstFatal == nil {
				firstFatal = errs[i]
			}
		}

		// Happy path: ALL participant intents + STAGING anchor acked in 1 RTT!
		if firstFatal == nil && maxBumpTS.IsZero() {
			_, _ = tx.coord.clock.Update(tx.commitTS)
			tx.coord.parallelCommits.Add(1)
			// Enqueue bounded asynchronous post-commit resolution (STAGING -> COMMITTED + strip intents)
			// and return COMMIT OK immediately!
			tx.coord.enqueueAsyncResolve(asyncResolveTask{
				txnID:         tx.id,
				anchorKey:     bytes.Clone(anchorKey),
				commitTS:      tx.commitTS,
				state:         TxnCommitted,
				expectedEpoch: tx.epoch,
				keys:          cloneKeys(allKeys),
			})
			return nil
		}

		// CommitTS bumped by ReadTSCache or equal-ts MVCC: bump, refresh SSI, retry!
		if firstFatal == nil && !maxBumpTS.IsZero() {
			tx.bumpCommitTS(maxBumpTS)
			tx.epoch++
			continue
		}

		// Mid-flight range split on any shard: re-route keys in outer Commit loop!
		if errors.Is(firstFatal, ErrRangeSplit) {
			return ErrRangeSplit
		}

		// Failure during staging: if anchor staged OR returned an ambiguous error
		// (e.g. network drop/timeout after STAGING may have persisted on anchor,
		// or a prior bump epoch already wrote STAGING), invoke RecoverStagingTxn
		// so PreventIntentGuard fences any absent participant before STAGING -> ABORTED
		// (or rolls forward if all intents actually landed).
		if anchorStaged || tx.epoch > 1 || !isDefinitiveAnchorReject(anchorErr) {
			if recFinal, rerr := RecoverStagingTxn(context.WithoutCancel(ctx), tx.coord.rpc, stageRec); rerr == nil && recFinal.State == TxnCommitted {
				tx.commitTS = recFinal.CommitTS
				tx.coord.parallelCommits.Add(1)
				return nil
			}
		} else {
			tx.cleanupAbortedStaging(context.WithoutCancel(ctx), anchorKey, allKeys)
		}

		if IsRetryableConflict(firstFatal) || errors.Is(firstFatal, ErrIntentPrevented) {
			tx.coord.serializationAborts.Add(1)
			if !errors.Is(firstFatal, ErrSerializationFailure) {
				firstFatal = newSerializationError("parallel commit aborted on conflict", firstFatal)
			}
		}
		return firstFatal
	}

	tx.cleanupAbortedStaging(context.WithoutCancel(ctx), anchorKey, allKeys)
	tx.coord.serializationAborts.Add(1)
	return newSerializationError("exceeded parallel commit bump retries", ErrReadRestart)
}

func (tx *CoordinatorTx) bumpCommitTS(minTS hlc.Timestamp) {
	if tx.commitTS.Less(minTS) {
		tx.commitTS = minTS
	}
	_, _ = tx.coord.clock.Update(tx.commitTS)
}

func (tx *CoordinatorTx) refreshAllReadSpans(ctx context.Context, fromTS, toTS hlc.Timestamp) error {
	if !fromTS.Less(toTS) || (len(tx.readKeys) == 0 && len(tx.readSpans) == 0) {
		return nil
	}
	for attempt := 0; attempt < tx.coord.maxCommitBumps; attempt++ {
		type shardRefresh struct {
			keys  [][]byte
			spans []KeySpan
		}
		byShard := make(map[string]*shardRefresh)
		getSR := func(sid string) *shardRefresh {
			sr := byShard[sid]
			if sr == nil {
				sr = &shardRefresh{}
				byShard[sid] = sr
			}
			return sr
		}
		for _, rk := range tx.readKeys {
			sid, err := tx.coord.rpc.RouteKey(rk)
			if err != nil {
				return err
			}
			sr := getSR(sid)
			sr.keys = append(sr.keys, rk)
		}
		for _, sp := range tx.readSpans {
			routes, err := tx.coord.rpc.RouteSpan(sp.Start, sp.End)
			if err != nil {
				return err
			}
			for _, rt := range routes {
				sr := getSR(rt.ShardID)
				sr.spans = append(sr.spans, KeySpan{Start: rt.Start, End: rt.End})
			}
		}

		sids := make([]string, 0, len(byShard))
		for sid := range byShard {
			sids = append(sids, sid)
		}
		sort.Strings(sids)

		errs := make([]error, len(sids))
		var wg dst.WaitGroup
		for i, sid := range sids {
			i, sid := i, sid
			sr := byShard[sid]
			tx.coord.refreshRPCs.Add(1)
			wg.Add(1)
			tx.coord.world.Go(func() {
				defer wg.Done()
				errs[i] = tx.coord.rpc.RefreshReadSpans(ctx, sid, tx.id, fromTS, toTS, sr.keys, sr.spans)
			})
		}
		wg.Wait()
		splitHit := false
		for _, err := range errs {
			if errors.Is(err, ErrRangeSplit) {
				splitHit = true
				continue
			}
			if err != nil {
				return err
			}
		}
		if splitHit {
			continue
		}
		return nil
	}
	return ErrRangeSplit
}

func isDefinitiveAnchorReject(err error) bool {
	if err == nil {
		return false
	}
	var bumpErr *CommitTSBumpedError
	if errors.As(err, &bumpErr) {
		return true
	}
	return errors.Is(err, ErrWriteTooOld) ||
		errors.Is(err, ErrSerializationFailure) ||
		errors.Is(err, ErrIntentPrevented) ||
		errors.Is(err, ErrTxnAborted) ||
		errors.Is(err, ErrTxnWounded)
}

func (tx *CoordinatorTx) cleanupAbortedStaging(ctx context.Context, anchorKey []byte, keys [][]byte) {
	tx.coord.enqueueAsyncResolve(asyncResolveTask{
		txnID:         tx.id,
		anchorKey:     bytes.Clone(anchorKey),
		state:         TxnAborted,
		expectedEpoch: tx.epoch,
		keys:          cloneKeys(keys),
	})
}

// Abort discards all buffered writes and asynchronously cleans up any intents
// staged during partial retries. Safe to call multiple times.
func (tx *CoordinatorTx) Abort(ctx context.Context) error {
	if tx == nil || tx.closed {
		return nil
	}
	tx.closed = true
	tx.writes = nil
	if len(tx.stagedKeys) > 0 {
		if ctx == nil {
			ctx = context.Background()
		}
		tx.cleanupAbortedStaging(context.WithoutCancel(ctx), tx.stagedAnchor, tx.stagedKeys)
		tx.stagedKeys = nil
	}
	return nil
}

func cloneKeys(keys [][]byte) [][]byte {
	out := make([][]byte, len(keys))
	for i, k := range keys {
		out[i] = bytes.Clone(k)
	}
	return out
}

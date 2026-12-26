package txn

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	treedb "treedb.dev"
	"treedb.dev/engine/mvcc"

	"github.com/tree-db/treedb-distributed/hlc"
)

// PushTxnFunc routes PushTxnRecord calls for remote AnchorKeys across shards.
type PushTxnFunc func(ctx context.Context, pusher *TxnRecord, targetAnchor []byte, targetID TxnID, now hlc.Timestamp, ttl time.Duration) (TxnRecord, error)

type ctxKeyFenceMissing struct{}

func withFenceOnMissing(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, ctxKeyFenceMissing{}, true)
}

func shouldFenceOnMissing(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(ctxKeyFenceMissing{}).(bool)
	return v
}

type IntentStoreConfig struct {
	DB             *treedb.DB
	MVCC           *mvcc.Store // single shared mvcc.Store per *treedb.DB
	Latches        *LatchManager
	WaitQueue      *IntentWaitQueue
	Clock          *hlc.Clock
	World          *dst.World
	HeartbeatTTL   time.Duration
	Durable        bool
	PushTxnFunc    PushTxnFunc
	OwnsAnchorFunc func(anchorKey []byte) bool
}

// IntentStore pairs a shared *treedb.DB and single *mvcc.Store with striped
// latches, IntentWaitQueue, Wound-Wait resolution, and Heartbeat TTL recovery.
type IntentStore struct {
	db           *treedb.DB
	mvcc         *mvcc.Store
	latches      *LatchManager
	waitQueue    *IntentWaitQueue
	clock        *hlc.Clock
	world        *dst.World
	heartbeatTTL time.Duration
	durable      bool
	pushTxnFn    PushTxnFunc
	ownsAnchorFn func([]byte) bool

	anchorMu     dst.Mutex
	localAnchors map[TxnID][]byte
	coalescer    *commitCoalescer
}

func NewIntentStore(cfg IntentStoreConfig) (*IntentStore, error) {
	if cfg.DB == nil {
		return nil, fmt.Errorf("%w: nil DB", ErrInvalidConfig)
	}
	w := dst.Or(cfg.World)
	mvccStore, latches, wq, clk := cfg.MVCC, cfg.Latches, cfg.WaitQueue, cfg.Clock
	if mvccStore == nil {
		mvccStore = mvcc.New(cfg.DB)
	}
	if latches == nil {
		latches = NewLatchManager(w)
	}
	if wq == nil {
		wq = NewIntentWaitQueue(w)
	}
	if clk == nil {
		var err error
		if clk, err = hlc.NewClock(hlc.Config{Source: hlc.NewDSTClockSource(w, hlc.DefaultMaxOffset)}); err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidConfig, err)
		}
	}
	ttl := cfg.HeartbeatTTL
	if ttl <= 0 {
		ttl = DefaultTxnHeartbeatTTL
	}
	return &IntentStore{
		db: cfg.DB, mvcc: mvccStore, latches: latches, waitQueue: wq,
		clock: clk, world: w, heartbeatTTL: ttl, durable: cfg.Durable,
		pushTxnFn: cfg.PushTxnFunc, ownsAnchorFn: cfg.OwnsAnchorFunc,
		localAnchors: make(map[TxnID][]byte),
		coalescer:    newCommitCoalescer(cfg.DB, mvccStore, w),
	}, nil
}

func (s *IntentStore) Latches() *LatchManager             { return s.latches }
func (s *IntentStore) WaitQueue() *IntentWaitQueue        { return s.waitQueue }
func (s *IntentStore) MVCC() *mvcc.Store                  { return s.mvcc }
func (s *IntentStore) GroupCommitStats() GroupCommitStats { return s.coalescer.stats() }

// WriteIntentBatch writes provisional intents (and local anchor TxnRecord),
// resolving conflicting intents via Wound-Wait / IntentWaitQueue without holding
// latches across waits or PushTxnRecord calls.
func (s *IntentStore) WriteIntentBatch(ctx context.Context, txn *TxnRecord, intents []WriteIntent) error {
	if txn == nil || txn.ID.IsZero() || len(intents) == 0 {
		return fmt.Errorf("%w: txn, non-zero ID, and >=1 intent required", ErrInvalidRecord)
	}
	if txn.State == TxnAborted {
		return ErrTxnAborted
	}
	if txn.State == TxnStaging || txn.State == TxnCommitted {
		return fmt.Errorf("%w: cannot write intents in state %s", ErrInvalidRecord, txn.State)
	}
	now := s.clock.Now()
	if txn.ReadTS.IsZero() {
		txn.ReadTS = now
	}
	if txn.LastHeartbeat.IsZero() {
		txn.LastHeartbeat = now
	}
	readMVCC, err := txn.ReadTS.ToMVCCUint64()
	if err != nil {
		return err
	}
	norm, err := normalizeIntents(txn, intents)
	if err != nil {
		return err
	}
	ownsAnchor := s.shouldManageAnchor(txn.AnchorKey, norm)
	latchKeys := buildLatchKeys(ownsAnchor, txn.AnchorKey, txn.ID, norm)

	for {
		if ctx != nil && ctx.Err() != nil {
			return ctx.Err()
		}
		guard, err := s.latches.AcquirePoints(ctx, latchKeys, true)
		if err != nil {
			return err
		}
		existingOwn, conflict, err := s.checkWritePreconditionsLocked(txn, ownsAnchor, norm)
		if err != nil {
			guard.Release()
			return err
		}
		if conflict != nil {
			wound := ShouldWound(txn.Priority, txn.ID, conflict.Priority, conflict.TxnID)
			var wh *WaitHandle
			if !wound {
				wh = s.waitQueue.RegisterWait(conflict.TxnID)
			}
			guard.Release()
			holderRec, herr := s.resolveConflictUnlocked(ctx, txn, *conflict, wound, wh)
			if herr != nil {
				return herr
			}
			if holderRec.State == TxnCommitted && !holderRec.CommitTS.Less(txn.ReadTS) {
				return ErrWriteTooOld
			}
			continue
		}
		if err := s.checkMVCCWriteConflict(norm, readMVCC); err != nil {
			guard.Release()
			return err
		}
		err = s.persistIntentBatchLocked(txn, ownsAnchor, existingOwn, norm)
		if err == nil && ownsAnchor {
			s.rememberAnchor(txn.ID, txn.AnchorKey)
		}
		guard.Release()
		return err
	}
}

// ReadKey reads key at txn.ReadTS with read-your-own-writes, SI bypass for
// future intents, and Wound-Wait / IntentWaitQueue conflict resolution.
func (s *IntentStore) ReadKey(ctx context.Context, txn *TxnRecord, key []byte) ([]byte, bool, error) {
	if len(key) == 0 {
		return nil, false, fmt.Errorf("%w: empty key", ErrInvalidRecord)
	}
	if txn != nil && txn.State == TxnAborted {
		return nil, false, ErrTxnAborted
	}
	eff := TxnRecord{Isolation: IsolationSerializable}
	if txn != nil {
		eff = *txn
	}
	if eff.ReadTS.IsZero() {
		eff.ReadTS = s.clock.Now()
		if txn != nil {
			txn.ReadTS = eff.ReadTS
		}
	}
	readMVCC, err := eff.ReadTS.ToMVCCUint64()
	if err != nil {
		return nil, false, err
	}
	latchKey := EncodeIntentKey(key)
	for {
		if ctx != nil && ctx.Err() != nil {
			return nil, false, ctx.Err()
		}
		guard, err := s.latches.AcquirePoint(ctx, latchKey, false)
		if err != nil {
			return nil, false, err
		}
		intent, found, rerr := s.getIntentRaw(key)
		if rerr != nil {
			guard.Release()
			return nil, false, rerr
		}
		if found {
			if !eff.ID.IsZero() && intent.TxnID == eff.ID {
				guard.Release()
				return bytes.Clone(intent.Value), intent.Op != IntentDelete, nil
			}
			if !(eff.Isolation == IsolationSnapshot && eff.ReadTS.Less(intent.ProvisionalTS)) {
				wound := !eff.ID.IsZero() && ShouldWound(eff.Priority, eff.ID, intent.Priority, intent.TxnID)
				var wh *WaitHandle
				if !wound {
					wh = s.waitQueue.RegisterWait(intent.TxnID)
				}
				guard.Release()
				holderRec, herr := s.resolveConflictUnlocked(ctx, &eff, intent, wound, wh)
				if herr != nil {
					return nil, false, herr
				}
				if eff.Isolation == IsolationSerializable && holderRec.State == TxnCommitted && eff.ReadTS.Less(holderRec.CommitTS) {
					return nil, false, ErrReadRestart
				}
				continue
			}
		}
		res, gerr := s.mvcc.GetAt(key, readMVCC)
		guard.Release()
		return res.Value, gerr == nil && res.State == mvcc.Present, gerr
	}
}

// ResolveIntentBatch atomically commits intents into mvcc.Store (TxnCommitted)
// or strips them (TxnAborted), updates any local anchor TxnRecord, and notifies
// IntentWaitQueue waiters. On commit, TxnRecord(COMMITTED) is persisted BEFORE
// mvcc.CommitAt and intent deletion so crashes before the commit point abort
// cleanly and crashes after roll forward idempotently.
func (s *IntentStore) ResolveIntentBatch(ctx context.Context, txnID TxnID, state TxnState, commitTS hlc.Timestamp, keys [][]byte) error {
	if txnID.IsZero() || !state.IsTerminal() {
		return fmt.Errorf("%w: non-zero txnID and terminal state required", ErrInvalidRecord)
	}
	anchorKey := s.discoverLocalAnchor(txnID, keys)
	latchKeys := make([][]byte, 0, len(keys)+1)
	if len(anchorKey) > 0 {
		latchKeys = append(latchKeys, EncodeTxnRecordKey(anchorKey, txnID))
	}
	for _, k := range keys {
		latchKeys = append(latchKeys, EncodeIntentKey(k))
	}
	guard, err := s.latches.AcquirePoints(ctx, latchKeys, true)
	if err != nil {
		return err
	}

	var rec *TxnRecord
	wounded := false
	alreadyCommitted := false
	if len(anchorKey) > 0 {
		existing, found, rerr := s.getTxnRecordRaw(anchorKey, txnID)
		if rerr != nil {
			guard.Release()
			return rerr
		}
		if found {
			switch {
			case state == TxnCommitted && existing.State == TxnAborted:
				state, commitTS, wounded = TxnAborted, hlc.Timestamp{}, true
			case state == TxnCommitted && existing.State == TxnCommitted:
				alreadyCommitted = true
				if !existing.CommitTS.IsZero() {
					commitTS = existing.CommitTS
				}
			case state == TxnAborted && existing.State == TxnCommitted:
				guard.Release()
				return fmt.Errorf("%w: cannot abort committed txn", ErrInvalidRecord)
			}
			rec = &existing
		}
	}

	mutations, deleteKeys, maxProvTS, err := s.collectIntentsToResolve(txnID, state, keys)
	if err != nil {
		guard.Release()
		return err
	}

	if state == TxnCommitted && !alreadyCommitted {
		if commitTS.IsZero() {
			commitTS = s.clock.Now()
		}
		floorTS := maxProvTS
		if rec != nil && floorTS.Less(rec.ReadTS) {
			floorTS = rec.ReadTS
		}
		if !floorTS.IsZero() && !floorTS.Less(commitTS) {
			if updated, uerr := s.clock.Update(floorTS); uerr == nil {
				commitTS = updated
			} else {
				commitTS = nextMVCCSafeTimestamp(floorTS)
			}
		}
	}

	if state == TxnCommitted {
		commitMVCC, cerr := commitTS.ToMVCCUint64()
		if cerr != nil {
			guard.Release()
			return cerr
		}
		// Persist the authoritative COMMITTED TxnRecord BEFORE committing MVCC
		// mutations so any crash prior to the commit point leaves zero MVCC writes.
		if rec != nil && !alreadyCommitted {
			rec.State = TxnCommitted
			rec.CommitTS = commitTS
			rawRec, merr := rec.MarshalBinary()
			if merr == nil {
				merr = s.setRaw(EncodeTxnRecordKey(rec.AnchorKey, rec.ID), rawRec)
			}
			if merr != nil {
				guard.Release()
				return merr
			}
		}
		if len(mutations) > 0 {
			if cerr := s.commitMVCCIdempotent(commitMVCC, mutations); cerr != nil {
				guard.Release()
				return cerr
			}
		}
		if err := s.deleteIntentKeysLocked(deleteKeys); err != nil {
			guard.Release()
			return err
		}
	} else {
		if err := s.persistAbortLocked(rec, deleteKeys); err != nil {
			guard.Release()
			return err
		}
	}

	if len(anchorKey) > 0 {
		s.forgetAnchor(txnID)
	}
	guard.Release()

	s.waitQueue.NotifyResolved(txnID, TxnResolution{TxnID: txnID, State: state, CommitTS: commitTS})
	if wounded {
		return fmt.Errorf("%w: %w", ErrTxnWounded, ErrTxnAborted)
	}
	return nil
}

// PushTxnRecord evaluates targetID's anchor TxnRecord for terminal state,
// Heartbeat TTL expiry, or Wound-Wait abort. TxnStaging records are never
// aborted or downgraded. Uses a shared read-latch fast path when no mutation
// is required so concurrent waiters never starve the owner.
func (s *IntentStore) PushTxnRecord(ctx context.Context, pusher *TxnRecord, targetAnchor []byte, targetID TxnID, now hlc.Timestamp, ttl time.Duration) (TxnRecord, error) {
	if targetID.IsZero() {
		return TxnRecord{}, fmt.Errorf("%w: zero target txnID", ErrInvalidRecord)
	}
	if ttl <= 0 {
		ttl = s.heartbeatTTL
	}
	if now.IsZero() {
		now = s.clock.Now()
	}
	recKey := EncodeTxnRecordKey(targetAnchor, targetID)
	fenceMissing := shouldFenceOnMissing(ctx)
	shouldAbort := func(rec TxnRecord) bool {
		if rec.State != TxnPending {
			return false
		}
		return now.WallTime-rec.LastHeartbeat.WallTime > int64(ttl) ||
			(pusher != nil && !pusher.ID.IsZero() && pusher.ID != rec.ID && ShouldWound(pusher.Priority, pusher.ID, rec.Priority, rec.ID))
	}

	rguard, err := s.latches.AcquirePoint(ctx, recKey, false)
	if err != nil {
		return TxnRecord{}, err
	}
	rec, found, err := s.getTxnRecordRaw(targetAnchor, targetID)
	rguard.Release()
	if err != nil {
		return TxnRecord{}, err
	}
	if !found && !fenceMissing {
		return TxnRecord{}, ErrTxnNotFound
	}
	if found && (rec.State != TxnPending || !shouldAbort(rec)) {
		return rec, nil
	}

	wguard, err := s.latches.AcquirePoint(ctx, recKey, true)
	if err != nil {
		return TxnRecord{}, err
	}
	rec, found, err = s.getTxnRecordRaw(targetAnchor, targetID)
	if err != nil {
		wguard.Release()
		return TxnRecord{}, err
	}
	if !found {
		if !fenceMissing {
			wguard.Release()
			return TxnRecord{}, ErrTxnNotFound
		}
		rec = TxnRecord{
			ID:            targetID,
			AnchorKey:     bytes.Clone(targetAnchor),
			State:         TxnAborted,
			LastHeartbeat: now,
		}
	} else {
		if rec.State != TxnPending || !shouldAbort(rec) {
			wguard.Release()
			return rec, nil
		}
		rec.State = TxnAborted
	}

	raw, merr := rec.MarshalBinary()
	if merr == nil {
		merr = s.setRaw(recKey, raw)
	}
	wguard.Release()
	if merr != nil {
		return TxnRecord{}, merr
	}
	s.waitQueue.NotifyResolved(targetID, TxnResolution{TxnID: targetID, State: TxnAborted})
	return rec, nil
}

// HeartbeatTxn refreshes LastHeartbeat on a live PENDING/STAGING TxnRecord.
func (s *IntentStore) HeartbeatTxn(ctx context.Context, anchorKey []byte, txnID TxnID, now hlc.Timestamp) (TxnRecord, error) {
	if txnID.IsZero() {
		return TxnRecord{}, fmt.Errorf("%w: zero txnID", ErrInvalidRecord)
	}
	if now.IsZero() {
		now = s.clock.Now()
	}
	recKey := EncodeTxnRecordKey(anchorKey, txnID)
	guard, err := s.latches.AcquirePoint(ctx, recKey, true)
	if err != nil {
		return TxnRecord{}, err
	}
	defer guard.Release()
	rec, found, err := s.getTxnRecordRaw(anchorKey, txnID)
	if err != nil || !found {
		return TxnRecord{}, orNotFound(err)
	}
	if rec.State == TxnAborted {
		return rec, ErrTxnAborted
	}
	if rec.State == TxnCommitted || !rec.LastHeartbeat.Less(now) {
		return rec, nil
	}
	rec.LastHeartbeat = now
	raw, merr := rec.MarshalBinary()
	if merr != nil {
		return TxnRecord{}, merr
	}
	return rec, s.setRaw(recKey, raw)
}

// ListIntentsInRange returns all provisional WriteIntents with UserKey in [start, end).
func (s *IntentStore) ListIntentsInRange(start, end []byte) ([]WriteIntent, error) {
	iterStart, iterEnd := []byte(IntentKeyPrefix), prefixUpperBound([]byte(IntentKeyPrefix))
	if len(start) > 0 {
		iterStart = EncodeIntentKey(start)
	}
	if len(end) > 0 {
		iterEnd = EncodeIntentKey(end)
	}
	it, err := s.db.Iterator(iterStart, iterEnd)
	if err != nil {
		return nil, err
	}
	defer func() { _ = it.Close() }()
	var out []WriteIntent
	for ; it.Valid(); it.Next() {
		in, derr := DecodeWriteIntent(it.Value())
		if derr != nil {
			return nil, derr
		}
		out = append(out, in)
	}
	return out, it.Error()
}

func (s *IntentStore) resolveConflictUnlocked(ctx context.Context, pusher *TxnRecord, conflict WriteIntent, wound bool, wh *WaitHandle) (TxnRecord, error) {
	if wh != nil && wh.hasRes && wh.res.State.IsTerminal() {
		res := wh.res
		return TxnRecord{ID: res.TxnID, State: res.State, CommitTS: res.CommitTS},
			s.resolveSingleIntent(ctx, conflict.TxnID, res.State, res.CommitTS, conflict.Key)
	}
	now := s.clock.Now()
	holderRec, err := s.pushTxn(ctx, pusher, conflict.AnchorKey, conflict.TxnID, now, s.heartbeatTTL)
	if errors.Is(err, ErrTxnNotFound) {
		if now.WallTime-conflict.ProvisionalTS.WallTime > int64(s.heartbeatTTL) || wound {
			// Fence the missing anchor with an ABORTED tombstone before stripping
			// the participant intent so the holder can never later create & commit it.
			fenced, ferr := s.pushTxn(withFenceOnMissing(ctx), pusher, conflict.AnchorKey, conflict.TxnID, now, s.heartbeatTTL)
			if ferr != nil {
				wh.Close()
				return TxnRecord{}, ferr
			}
			holderRec = fenced
		} else {
			holderRec = TxnRecord{ID: conflict.TxnID, State: TxnPending, LastHeartbeat: conflict.ProvisionalTS}
		}
	} else if err != nil {
		wh.Close()
		return TxnRecord{}, err
	}
	if holderRec.State.IsTerminal() {
		wh.Close()
		return holderRec, s.resolveSingleIntent(ctx, conflict.TxnID, holderRec.State, holderRec.CommitTS, conflict.Key)
	}
	if wh == nil {
		wh = s.waitQueue.RegisterWait(conflict.TxnID)
	}
	rem := max(s.heartbeatTTL-time.Duration(now.WallTime-holderRec.LastHeartbeat.WallTime), 10*time.Millisecond)
	waitCtx, cancel := dst.WithTimeout(s.world, ctx, rem+time.Millisecond)
	res, werr := wh.Wait(waitCtx)
	cancel()
	if werr != nil {
		if ctx != nil && ctx.Err() != nil {
			return TxnRecord{}, ctx.Err()
		}
		return holderRec, nil
	}
	if res.State.IsTerminal() {
		return TxnRecord{ID: res.TxnID, State: res.State, CommitTS: res.CommitTS}, nil
	}
	return holderRec, nil
}

func (s *IntentStore) resolveSingleIntent(ctx context.Context, txnID TxnID, state TxnState, commitTS hlc.Timestamp, key []byte) error {
	intentKey := EncodeIntentKey(key)
	rguard, err := s.latches.AcquirePoint(ctx, intentKey, false)
	if err != nil {
		return err
	}
	existing, found, err := s.getIntentRaw(key)
	rguard.Release()
	if err != nil || !found || existing.TxnID != txnID {
		return err
	}
	guard, err := s.latches.AcquirePoint(ctx, intentKey, true)
	if err != nil {
		return err
	}
	existing, found, err = s.getIntentRaw(key)
	if err != nil || !found || existing.TxnID != txnID {
		guard.Release()
		return err
	}
	if state == TxnCommitted {
		commitMVCC, cerr := commitTS.ToMVCCUint64()
		if cerr == nil {
			cerr = s.commitMVCCIdempotent(commitMVCC, []mvcc.Mutation{{
				Key: existing.Key, Value: existing.Value, Delete: existing.Op == IntentDelete,
			}})
		}
		if cerr != nil {
			guard.Release()
			return cerr
		}
	}
	derr := s.deleteRaw(intentKey)
	guard.Release()
	if derr == nil {
		s.waitQueue.NotifyResolved(txnID, TxnResolution{TxnID: txnID, State: state, CommitTS: commitTS})
	}
	return derr
}

func (s *IntentStore) commitMVCCIdempotent(commitMVCC uint64, mutations []mvcc.Mutation) error {
	pending := mutations[:0]
	copied := false
	for i := range mutations {
		cur, err := s.mvcc.GetAt(mutations[i].Key, commitMVCC)
		if err != nil {
			return err
		}
		if cur.State != mvcc.Absent && cur.Timestamp == commitMVCC {
			if !copied {
				pending = append([]mvcc.Mutation(nil), mutations[:i]...)
				copied = true
			}
			continue
		}
		if copied {
			pending = append(pending, mutations[i])
		}
	}
	if !copied {
		pending = mutations
	}
	if len(pending) == 0 {
		return nil
	}
	return s.commitMVCCAt(commitMVCC, pending)
}

func (s *IntentStore) checkWritePreconditionsLocked(txn *TxnRecord, ownsAnchor bool, norm []WriteIntent) (*TxnRecord, *WriteIntent, error) {
	var existingOwn *TxnRecord
	if ownsAnchor {
		rec, found, err := s.getTxnRecordRaw(txn.AnchorKey, txn.ID)
		if err != nil {
			return nil, nil, err
		}
		if found {
			switch rec.State {
			case TxnAborted:
				return nil, nil, fmt.Errorf("%w: %w", ErrTxnWounded, ErrTxnAborted)
			case TxnStaging:
				return nil, nil, fmt.Errorf("%w: cannot write intents to staging txn", ErrInvalidRecord)
			case TxnCommitted:
				return nil, nil, fmt.Errorf("%w: txn already committed", ErrInvalidRecord)
			}
			existingOwn = &rec
		}
	}
	for i := range norm {
		ex, found, err := s.getIntentRaw(norm[i].Key)
		if err != nil {
			return nil, nil, err
		}
		if found && ex.TxnID != txn.ID {
			return existingOwn, &ex, nil
		}
	}
	return existingOwn, nil, nil
}

func (s *IntentStore) checkMVCCWriteConflict(norm []WriteIntent, readMVCC uint64) error {
	for i := range norm {
		latest, err := s.mvcc.GetAt(norm[i].Key, math.MaxUint64)
		if err != nil {
			return err
		}
		if latest.State != mvcc.Absent && latest.Timestamp >= readMVCC {
			return ErrWriteTooOld
		}
	}
	return nil
}

func (s *IntentStore) persistIntentBatchLocked(txn *TxnRecord, ownsAnchor bool, existingOwn *TxnRecord, norm []WriteIntent) error {
	ops := make([]intentKVOp, 0, len(norm)+1)
	if ownsAnchor {
		rec := txn.Clone()
		rec.State = TxnPending
		if cur := s.clock.Now(); rec.LastHeartbeat.Less(cur) {
			rec.LastHeartbeat = cur
		}
		if existingOwn != nil {
			rec.Participants = mergeParticipants(existingOwn.Participants, rec.Participants)
			if rec.LastHeartbeat.Less(existingOwn.LastHeartbeat) {
				rec.LastHeartbeat = existingOwn.LastHeartbeat
			}
		}
		for i := range norm {
			rec.Participants = mergeParticipants(rec.Participants, [][]byte{norm[i].Key})
		}
		raw, err := rec.MarshalBinary()
		if err != nil {
			return err
		}
		ops = append(ops, intentKVOp{key: EncodeTxnRecordKey(rec.AnchorKey, rec.ID), val: raw})
	}
	for i := range norm {
		raw, err := norm[i].MarshalBinary()
		if err != nil {
			return err
		}
		ops = append(ops, intentKVOp{key: EncodeIntentKey(norm[i].Key), val: raw})
	}
	return s.writeRawOps(ops)
}

func (s *IntentStore) collectIntentsToResolve(txnID TxnID, state TxnState, keys [][]byte) ([]mvcc.Mutation, [][]byte, hlc.Timestamp, error) {
	var mutations []mvcc.Mutation
	var deleteKeys [][]byte
	var maxProvTS hlc.Timestamp
	seen := make(map[string]struct{}, len(keys))
	for _, k := range keys {
		if _, dup := seen[string(k)]; dup {
			continue
		}
		seen[string(k)] = struct{}{}
		in, found, err := s.getIntentRaw(k)
		if err != nil {
			return nil, nil, hlc.Timestamp{}, err
		}
		if !found || in.TxnID != txnID {
			continue
		}
		if maxProvTS.Less(in.ProvisionalTS) {
			maxProvTS = in.ProvisionalTS
		}
		deleteKeys = append(deleteKeys, EncodeIntentKey(k))
		if state == TxnCommitted {
			mutations = append(mutations, mvcc.Mutation{Key: in.Key, Value: in.Value, Delete: in.Op == IntentDelete})
		}
	}
	return mutations, deleteKeys, maxProvTS, nil
}

func (s *IntentStore) deleteIntentKeysLocked(deleteKeys [][]byte) error {
	if len(deleteKeys) == 0 {
		return nil
	}
	ops := make([]intentKVOp, len(deleteKeys))
	for i, dk := range deleteKeys {
		ops[i] = intentKVOp{key: dk, del: true}
	}
	return s.writeRawOps(ops)
}

func (s *IntentStore) persistAbortLocked(rec *TxnRecord, deleteKeys [][]byte) error {
	if len(deleteKeys) == 0 && rec == nil {
		return nil
	}
	ops := make([]intentKVOp, 0, len(deleteKeys)+1)
	if rec != nil {
		rec.State = TxnAborted
		raw, err := rec.MarshalBinary()
		if err != nil {
			return err
		}
		ops = append(ops, intentKVOp{key: EncodeTxnRecordKey(rec.AnchorKey, rec.ID), val: raw})
	}
	for _, dk := range deleteKeys {
		ops = append(ops, intentKVOp{key: dk, del: true})
	}
	return s.writeRawOps(ops)
}

func (s *IntentStore) pushTxn(ctx context.Context, pusher *TxnRecord, anchor []byte, id TxnID, now hlc.Timestamp, ttl time.Duration) (TxnRecord, error) {
	if s.pushTxnFn != nil {
		return s.pushTxnFn(ctx, pusher, anchor, id, now, ttl)
	}
	return s.PushTxnRecord(ctx, pusher, anchor, id, now, ttl)
}

func (s *IntentStore) shouldManageAnchor(anchorKey []byte, intents []WriteIntent) bool {
	if len(anchorKey) == 0 {
		return false
	}
	if s.pushTxnFn == nil {
		return true
	}
	if s.ownsAnchorFn != nil {
		return s.ownsAnchorFn(anchorKey)
	}
	for i := range intents {
		if bytes.Equal(intents[i].Key, anchorKey) {
			return true
		}
	}
	return false
}

func (s *IntentStore) discoverLocalAnchor(txnID TxnID, keys [][]byte) []byte {
	for _, k := range keys {
		if len(k) > 0 {
			if _, found, err := s.getTxnRecordRaw(k, txnID); err == nil && found {
				return k
			}
		}
	}
	s.anchorMu.Lock()
	cached := s.localAnchors[txnID]
	s.anchorMu.Unlock()
	if len(cached) > 0 {
		return cached
	}
	for _, k := range keys {
		if in, ok, err := s.getIntentRaw(k); err == nil && ok && in.TxnID == txnID && len(in.AnchorKey) > 0 {
			if s.pushTxnFn == nil || (s.ownsAnchorFn != nil && s.ownsAnchorFn(in.AnchorKey)) {
				if _, recFound, rerr := s.getTxnRecordRaw(in.AnchorKey, txnID); rerr == nil && recFound {
					return in.AnchorKey
				}
			}
		}
	}
	return nil
}

func (s *IntentStore) rememberAnchor(id TxnID, anchorKey []byte) {
	s.anchorMu.Lock()
	s.localAnchors[id] = bytes.Clone(anchorKey)
	s.anchorMu.Unlock()
}

func (s *IntentStore) forgetAnchor(id TxnID) {
	s.anchorMu.Lock()
	delete(s.localAnchors, id)
	s.anchorMu.Unlock()
}

func (s *IntentStore) getIntentRaw(userKey []byte) (WriteIntent, bool, error) {
	raw, err := s.db.Get(EncodeIntentKey(userKey))
	if err != nil || raw == nil {
		return WriteIntent{}, false, err
	}
	in, err := DecodeWriteIntent(raw)
	return in, err == nil, err
}

func (s *IntentStore) getTxnRecordRaw(anchorKey []byte, id TxnID) (TxnRecord, bool, error) {
	raw, err := s.db.Get(EncodeTxnRecordKey(anchorKey, id))
	if err != nil || raw == nil {
		return TxnRecord{}, false, err
	}
	rec, err := DecodeTxnRecord(raw)
	return rec, err == nil, err
}

func (s *IntentStore) mvccMode() mvcc.CommitMode {
	if s.durable {
		return mvcc.CommitDurable
	}
	return mvcc.CommitRelaxed
}

func (s *IntentStore) setRaw(key, val []byte) error {
	if s.durable {
		return s.coalescer.writeRawDurable([]intentKVOp{{key: key, val: val}})
	}
	return s.db.Set(key, val)
}

func (s *IntentStore) deleteRaw(key []byte) error {
	if s.durable {
		return s.coalescer.writeRawDurable([]intentKVOp{{key: key, del: true}})
	}
	return s.db.Delete(key)
}

func (s *IntentStore) writeRawOps(ops []intentKVOp) error {
	if len(ops) == 0 {
		return nil
	}
	if s.durable {
		return s.coalescer.writeRawDurable(ops)
	}
	if len(ops) == 1 {
		if ops[0].del {
			return s.db.Delete(ops[0].key)
		}
		return s.db.Set(ops[0].key, ops[0].val)
	}
	batch := s.db.NewBatchWithSize(len(ops))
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
	err := batch.Write()
	return errors.Join(err, batch.Close())
}

func (s *IntentStore) commitMVCCAt(ts uint64, muts []mvcc.Mutation) error {
	if len(muts) == 0 {
		return nil
	}
	if s.durable {
		return s.coalescer.commitMVCCDurable(ts, muts)
	}
	return s.mvcc.CommitAt(ts, muts, mvcc.CommitRelaxed)
}

// nextMVCCSafeTimestamp returns the smallest quantized HLC timestamp strictly
// greater than ts while keeping Logical in [0, 255] so ToMVCCUint64 never fails.
func nextMVCCSafeTimestamp(ts hlc.Timestamp) hlc.Timestamp {
	const tick = 100
	if ts.WallTime <= 0 {
		return hlc.Timestamp{WallTime: tick, Logical: 0}
	}
	wall := (ts.WallTime / tick) * tick
	if ts.WallTime%tick != 0 {
		return hlc.Timestamp{WallTime: wall + tick, Logical: 0}
	}
	if ts.Logical < 255 {
		return hlc.Timestamp{WallTime: wall, Logical: ts.Logical + 1}
	}
	return hlc.Timestamp{WallTime: wall + tick, Logical: 0}
}

func normalizeIntents(txn *TxnRecord, intents []WriteIntent) ([]WriteIntent, error) {
	norm := make([]WriteIntent, 0, len(intents))
	seen := make(map[string]int, len(intents))
	for _, in := range intents {
		if len(in.Key) == 0 {
			return nil, fmt.Errorf("%w: empty intent key", ErrInvalidRecord)
		}
		cp := in.Clone()
		cp.TxnID, cp.Epoch, cp.Priority = txn.ID, txn.Epoch, txn.Priority
		if len(cp.AnchorKey) == 0 {
			cp.AnchorKey = bytes.Clone(txn.AnchorKey)
		}
		// Clamp ProvisionalTS to txn.ReadTS so SI readers cannot skip an intent
		// that later commits <= reader.ReadTS.
		cp.ProvisionalTS = txn.ReadTS
		if idx, dup := seen[string(cp.Key)]; dup {
			norm[idx] = cp
		} else {
			seen[string(cp.Key)] = len(norm)
			norm = append(norm, cp)
		}
	}
	return norm, nil
}

func buildLatchKeys(ownsAnchor bool, anchor []byte, id TxnID, norm []WriteIntent) [][]byte {
	keys := make([][]byte, 0, len(norm)+1)
	if ownsAnchor {
		keys = append(keys, EncodeTxnRecordKey(anchor, id))
	}
	for i := range norm {
		keys = append(keys, EncodeIntentKey(norm[i].Key))
	}
	return keys
}

func orNotFound(err error) error {
	if err != nil {
		return err
	}
	return ErrTxnNotFound
}

func mergeParticipants(base, add [][]byte) [][]byte {
	out := make([][]byte, 0, len(base)+len(add))
	seen := make(map[string]struct{}, len(base)+len(add))
	for _, list := range [][][]byte{base, add} {
		for _, p := range list {
			if len(p) == 0 {
				continue
			}
			if _, ok := seen[string(p)]; !ok {
				seen[string(p)] = struct{}{}
				out = append(out, bytes.Clone(p))
			}
		}
	}
	return out
}

func prefixUpperBound(prefix []byte) []byte {
	out := bytes.Clone(prefix)
	for i := len(out) - 1; i >= 0; i-- {
		if out[i] < 0xff {
			out[i]++
			return out[:i+1]
		}
	}
	return nil
}

package txn

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"treedb.dev/engine/mvcc"

	"github.com/tree-db/treedb-distributed/hlc"
)

const (
	// PreventIntentKeyPrefix stores durable non-intent tombstones under
	// \x00sys/prevent/<TxnID><UserKey> so a delayed in-flight STAGING intent
	// packet can never land after RecoverStagingTxn observed its absence.
	PreventIntentKeyPrefix = "\x00sys/prevent/"

	// maxReadTSCacheEntries bounds per-shard point-read timestamp cache memory;
	// excess entries fold safely into the monotonic low-water mark.
	maxReadTSCacheEntries = 4096
	maxReadTSSpanEntries  = 256
)

var (
	// ErrIntentPrevented indicates a shard rejected a late WriteIntent because
	// RecoverStagingTxn already persisted a PreventIntentGuard for (TxnID, Key).
	ErrIntentPrevented = fmt.Errorf("%w: intent prevented by recovery guard", ErrTxnAborted)

	// ErrSerializationFailure indicates a retryable SSI/SI conflict (PostgreSQL
	// SQLSTATE 40001 / MongoDB TransientTransactionError).
	ErrSerializationFailure error = &SerializationError{Msg: "serialization failure; retry transaction"}

	// ErrRangeSplit indicates a target range was split and closed while an
	// operation targeted its pre-split shard ID; callers should re-route keys.
	ErrRangeSplit = errors.New("txn: range split in progress; retry routing")
)

// SerializationError wraps a retryable conflict and exposes PostgreSQL
// SQLSTATE 40001 via SQLState() for automatic pgwire.MapError translation.
type SerializationError struct {
	Msg   string
	Cause error
}

func (e *SerializationError) Error() string {
	if e == nil {
		return ""
	}
	if e.Cause != nil {
		return fmt.Sprintf("txn: %s: %v", e.Msg, e.Cause)
	}
	return "txn: " + e.Msg
}

func (e *SerializationError) Unwrap() error { return e.Cause }

func (e *SerializationError) Is(target error) bool {
	if target == ErrSerializationFailure {
		return true
	}
	if _, ok := target.(*SerializationError); ok {
		return true
	}
	return false
}

// SQLState implements pgwire's stater interface so MapError emits SQLSTATE 40001.
func (e *SerializationError) SQLState() string { return "40001" }

func newSerializationError(msg string, cause error) error {
	return &SerializationError{Msg: msg, Cause: cause}
}

// CommitTSBumpedError signals that a participant requires a strictly higher
// CommitTS (due to ReadTSCache or equal-timestamp MVCC version) before staging.
type CommitTSBumpedError struct {
	MinCommitTS hlc.Timestamp
}

func (e *CommitTSBumpedError) Error() string {
	return fmt.Sprintf("txn: commit timestamp bumped to >= %s", e.MinCommitTS)
}

// UncertaintyBumpError signals an SSI reader observed a committed MVCC version
// inside its HLC uncertainty window (ReadTS, MaxTS].
type UncertaintyBumpError struct {
	ObservedTS hlc.Timestamp
}

func (e *UncertaintyBumpError) Error() string {
	return fmt.Sprintf("txn: HLC uncertainty version observed at %s", e.ObservedTS)
}

// KeySpan represents a half-open key interval [Start, End). Empty End means unbounded.
type KeySpan struct {
	Start []byte
	End   []byte
}

// KVEntry is one committed key-value pair returned by a transactional scan.
type KVEntry struct {
	Key      []byte
	Value    []byte
	CommitTS hlc.Timestamp
}

// ShardRoute identifies a key sub-range owned by a single shard.
type ShardRoute struct {
	ShardID string
	Start   []byte
	End     []byte
}

// ProbeIntentStatus classifies a participant intent during RecoverStagingTxn.
type ProbeIntentStatus uint8

const (
	// ProbeIntentPresent confirms the txn's WriteIntent exists at <= CommitTS.
	ProbeIntentPresent ProbeIntentStatus = iota
	// ProbeIntentAlreadyResolved confirms the mutation is already committed at CommitTS.
	ProbeIntentAlreadyResolved
	// ProbeIntentPrevented confirms the intent was absent and a durable
	// PreventIntentGuard has been persisted to reject any delayed packet.
	ProbeIntentPrevented
	// ProbeIntentNewerEpoch signals that this txn already has an intent on the
	// key at a strictly higher ProvisionalTS (> probed CommitTS) from an epoch
	// bump retry, so the recoverer must refresh the anchor record instead of
	// aborting the stale epoch.
	ProbeIntentNewerEpoch
)

// PreventIntentGuard is persisted under \x00sys/prevent/<TxnID><Key> before
// RecoverStagingTxn transitions a STAGING TxnRecord to ABORTED.
type PreventIntentGuard struct {
	TxnID     TxnID         `json:"txn_id"`
	Key       []byte        `json:"key"`
	CreatedAt hlc.Timestamp `json:"created_at"`
}

func (g PreventIntentGuard) MarshalBinary() ([]byte, error) {
	if g.TxnID.IsZero() || len(g.Key) == 0 {
		return nil, fmt.Errorf("%w: invalid PreventIntentGuard", ErrInvalidRecord)
	}
	buf := make([]byte, 0, 1+len(g.TxnID)+hlc.EncodedBytesLen+4+len(g.Key))
	buf = append(buf, codecVersionV1)
	buf = append(buf, g.TxnID[:]...)
	buf = g.CreatedAt.AppendBytes(buf)
	return appendLenBytes(buf, g.Key), nil
}

func DecodePreventIntentGuard(raw []byte) (PreventIntentGuard, error) {
	if len(raw) < 1+len(TxnID{})+hlc.EncodedBytesLen+4 || raw[0] != codecVersionV1 {
		return PreventIntentGuard{}, fmt.Errorf("%w: malformed PreventIntentGuard", ErrInvalidRecord)
	}
	var g PreventIntentGuard
	copy(g.TxnID[:], raw[1:17])
	rd := binReader{b: raw, off: 17}
	g.CreatedAt = rd.ts()
	g.Key = rd.bytes()
	if rd.err != nil || rd.off != len(raw) {
		return PreventIntentGuard{}, fmt.Errorf("%w: PreventIntentGuard decode", ErrInvalidRecord)
	}
	return g, nil
}

func EncodePreventIntentKey(txnID TxnID, userKey []byte) []byte {
	out := make([]byte, len(PreventIntentKeyPrefix)+len(txnID)+len(userKey))
	off := copy(out, PreventIntentKeyPrefix)
	off += copy(out[off:], txnID[:])
	copy(out[off:], userKey)
	return out
}

func DecodePreventIntentKey(raw []byte) (TxnID, []byte, bool) {
	hdr := len(PreventIntentKeyPrefix) + len(TxnID{})
	if len(raw) <= hdr || string(raw[:len(PreventIntentKeyPrefix)]) != PreventIntentKeyPrefix {
		return TxnID{}, nil, false
	}
	var id TxnID
	copy(id[:], raw[len(PreventIntentKeyPrefix):hdr])
	return id, bytes.Clone(raw[hdr:]), true
}

// ShardRPC abstracts all per-shard transaction operations so TxnCoordinator and
// RecoverStagingTxn run identically over local IntentStores, WAN-simulated
// transports, and go-dst-kit fault-injected clusters.
type ShardRPC interface {
	RouteKey(key []byte) (shardID string, err error)
	RouteSpan(start, end []byte) ([]ShardRoute, error)
	ReadKey(ctx context.Context, shardID string, txn *TxnRecord, key []byte) (val []byte, found bool, commitTS hlc.Timestamp, err error)
	ScanSpan(ctx context.Context, shardID string, txn *TxnRecord, start, end []byte) ([]KVEntry, error)
	RefreshReadSpans(ctx context.Context, shardID string, txnID TxnID, readTS, commitTS hlc.Timestamp, keys [][]byte, spans []KeySpan) error
	StageIntentBatch(ctx context.Context, shardID string, txn *TxnRecord, intents []WriteIntent, stageAnchor bool) (hlc.Timestamp, error)
	CommitSingleRange(ctx context.Context, shardID string, txn *TxnRecord, writes []WriteIntent, readKeys [][]byte, readSpans []KeySpan) (hlc.Timestamp, error)
	ResolveIntentBatch(ctx context.Context, shardID string, txnID TxnID, state TxnState, commitTS hlc.Timestamp, keys [][]byte) error
	ProbeOrPreventIntent(ctx context.Context, shardID string, txnID TxnID, key []byte, commitTS hlc.Timestamp) (ProbeIntentStatus, error)
	FinalizeStagingRecord(ctx context.Context, shardID string, anchorKey []byte, txnID TxnID, state TxnState, commitTS hlc.Timestamp, expectedEpoch uint32) (TxnRecord, error)
	PushTxnRecord(ctx context.Context, shardID string, pusher *TxnRecord, anchorKey []byte, txnID TxnID, now hlc.Timestamp, ttl time.Duration) (TxnRecord, error)
}

// --- Per-Shard Bounded Read Timestamp Cache (SSI Write-Skew Prevention) ---

type readTSEntry struct {
	ts       hlc.Timestamp
	soleTxn  TxnID // non-zero only if a single txn observed this exact max ts
	prevTS   hlc.Timestamp
	hasMulti bool
}

type readTSSpanEntry struct {
	start, end []byte
	ts         hlc.Timestamp
	soleTxn    TxnID
}

// ReadTSCache tracks recent reader timestamps per shard so writers never commit
// beneath a prior reader's ReadTS (preserving strict serializability and SSI
// write-skew detection). Memory is strictly bounded via a monotonic lowWater.
type ReadTSCache struct {
	mu       dst.RWMutex
	lowWater hlc.Timestamp
	points   map[string]readTSEntry
	spans    []readTSSpanEntry
}

func NewReadTSCache() *ReadTSCache {
	return &ReadTSCache{
		points: make(map[string]readTSEntry, 64),
	}
}

func (c *ReadTSCache) Clone() *ReadTSCache {
	if c == nil {
		return NewReadTSCache()
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	cp := &ReadTSCache{
		lowWater: c.lowWater,
		points:   make(map[string]readTSEntry, len(c.points)),
		spans:    make([]readTSSpanEntry, len(c.spans)),
	}
	for k, v := range c.points {
		cp.points[k] = v
	}
	for i, sp := range c.spans {
		cp.spans[i] = readTSSpanEntry{
			start:   bytes.Clone(sp.start),
			end:     bytes.Clone(sp.end),
			ts:      sp.ts,
			soleTxn: sp.soleTxn,
		}
	}
	return cp
}

func (c *ReadTSCache) RecordPoint(key []byte, ts hlc.Timestamp, txnID TxnID) {
	if c == nil || ts.IsZero() {
		return
	}
	c.mu.Lock()
	if !c.lowWater.Less(ts) {
		c.mu.Unlock()
		return
	}
	k := string(key)
	e, ok := c.points[k]
	if !ok {
		if len(c.points) >= maxReadTSCacheEntries {
			c.evictPointsLocked()
		}
		c.points[k] = readTSEntry{ts: ts, soleTxn: txnID}
		c.mu.Unlock()
		return
	}
	cmp := e.ts.Compare(ts)
	switch {
	case cmp < 0:
		prev := e.ts
		if e.soleTxn == txnID && !e.hasMulti {
			prev = e.prevTS
		}
		c.points[k] = readTSEntry{ts: ts, soleTxn: txnID, prevTS: prev}
	case cmp == 0:
		if e.soleTxn != txnID {
			e.soleTxn = TxnID{}
			e.hasMulti = true
			c.points[k] = e
		}
	default:
		// ts < e.ts: still raise prevTS if another txn read beneath e.ts
		if e.soleTxn != txnID && e.prevTS.Less(ts) {
			e.prevTS = ts
			c.points[k] = e
		}
	}
	c.mu.Unlock()
}

func (c *ReadTSCache) RecordSpan(start, end []byte, ts hlc.Timestamp, txnID TxnID) {
	if c == nil || ts.IsZero() {
		return
	}
	c.mu.Lock()
	if !c.lowWater.Less(ts) {
		c.mu.Unlock()
		return
	}
	for i := range c.spans {
		sp := &c.spans[i]
		if bytes.Equal(sp.start, start) && bytes.Equal(sp.end, end) {
			cmp := sp.ts.Compare(ts)
			if cmp < 0 {
				sp.ts = ts
				sp.soleTxn = txnID
			} else if cmp == 0 && sp.soleTxn != txnID {
				sp.soleTxn = TxnID{}
			}
			c.mu.Unlock()
			return
		}
	}
	if len(c.spans) >= maxReadTSSpanEntries {
		for _, sp := range c.spans {
			if c.lowWater.Less(sp.ts) {
				c.lowWater = sp.ts
			}
		}
		c.spans = c.spans[:0]
	}
	c.spans = append(c.spans, readTSSpanEntry{
		start:   bytes.Clone(start),
		end:     bytes.Clone(end),
		ts:      ts,
		soleTxn: txnID,
	})
	c.mu.Unlock()
}

// MaxReadExcluding returns the highest read timestamp recorded for key by any
// transaction other than excludeTxn (or by unknown/evicted readers).
func (c *ReadTSCache) MaxReadExcluding(key []byte, excludeTxn TxnID) hlc.Timestamp {
	if c == nil {
		return hlc.Timestamp{}
	}
	c.mu.RLock()
	best := c.lowWater
	if e, ok := c.points[string(key)]; ok {
		ts := e.ts
		if !excludeTxn.IsZero() && e.soleTxn == excludeTxn && !e.hasMulti {
			ts = e.prevTS
		}
		if best.Less(ts) {
			best = ts
		}
	}
	for i := range c.spans {
		sp := &c.spans[i]
		if (len(sp.start) == 0 || bytes.Compare(key, sp.start) >= 0) &&
			(len(sp.end) == 0 || bytes.Compare(key, sp.end) < 0) {
			if !excludeTxn.IsZero() && sp.soleTxn == excludeTxn {
				continue
			}
			if best.Less(sp.ts) {
				best = sp.ts
			}
		}
	}
	c.mu.RUnlock()
	return best
}

func (c *ReadTSCache) evictPointsLocked() {
	for _, e := range c.points {
		if c.lowWater.Less(e.ts) {
			c.lowWater = e.ts
		}
	}
	clear(c.points)
}

// --- IntentStore Extensions for 1-RTT Parallel Commits, Recovery & SSI/SI ---

// HasPreventIntentGuard reports whether a PreventIntentGuard exists for (txnID, key).
func (s *IntentStore) HasPreventIntentGuard(txnID TxnID, key []byte) (bool, error) {
	raw, err := s.db.Get(EncodePreventIntentKey(txnID, key))
	return raw != nil, err
}

// WritePreventIntentGuard persists a PreventIntentGuard under exclusive latch.
func (s *IntentStore) WritePreventIntentGuard(ctx context.Context, txnID TxnID, key []byte) error {
	if txnID.IsZero() || len(key) == 0 {
		return fmt.Errorf("%w: non-zero txnID and key required", ErrInvalidRecord)
	}
	guard, err := s.latches.AcquirePoint(ctx, EncodeIntentKey(key), true)
	if err != nil {
		return err
	}
	defer guard.Release()
	return s.persistPreventGuardLocked(txnID, key)
}

func (s *IntentStore) persistPreventGuardLocked(txnID TxnID, key []byte) error {
	g := PreventIntentGuard{
		TxnID:     txnID,
		Key:       bytes.Clone(key),
		CreatedAt: s.clock.Now(),
	}
	raw, err := g.MarshalBinary()
	if err != nil {
		return err
	}
	return s.setRaw(EncodePreventIntentKey(txnID, key), raw)
}

// ProbeOrPreventIntent atomically checks under the key's exclusive write latch
// whether txnID's intent is present at <= commitTS (or already committed into
// mvcc.Store at commitTS). If absent, it persists a PreventIntentGuard BEFORE
// releasing the latch so any delayed in-flight STAGING intent packet is
// rejected fail-closed.
func (s *IntentStore) ProbeOrPreventIntent(ctx context.Context, txnID TxnID, key []byte, commitTS hlc.Timestamp) (ProbeIntentStatus, error) {
	if txnID.IsZero() || len(key) == 0 {
		return 0, fmt.Errorf("%w: probe requires txnID and key", ErrInvalidRecord)
	}
	if _, err := commitTS.ToMVCCUint64(); err != nil {
		return 0, err
	}
	guard, err := s.latches.AcquirePoint(ctx, EncodeIntentKey(key), true)
	if err != nil {
		return 0, err
	}
	defer guard.Release()

	// 1. Check active intent. Because executeResolveTask and RecoverStagingTxn
	// ALWAYS persist the anchor TxnRecord as COMMITTED before deleting any
	// participant intent, a missing intent while the anchor is still STAGING
	// proves the intent never landed (never infer ownership from MVCC versions
	// at commitMVCC, which could belong to an unrelated transaction).
	// If the anchor was already finalized COMMITTED concurrently, FinalizeStagingRecord
	// preserves the terminal COMMITTED state regardless of ProbeIntentPrevented.
	in, found, err := s.getIntentRaw(key)
	if err != nil {
		return 0, err
	}
	if found && in.TxnID == txnID {
		if in.ProvisionalTS.LessEq(commitTS) {
			return ProbeIntentPresent, nil
		}
		// A strictly newer bump-retry intent is already staged for this txn;
		// do NOT write a PreventIntentGuard that would poison the newer epoch!
		return ProbeIntentNewerEpoch, nil
	}

	// 2. Intent is absent -> fence late arrival with PreventIntentGuard!
	if err := s.persistPreventGuardLocked(txnID, key); err != nil {
		return 0, err
	}
	return ProbeIntentPrevented, nil
}

// FinalizeStagingTxnRecord transitions a STAGING (or PENDING) anchor TxnRecord
// to a terminal state (TxnCommitted or TxnAborted) idempotently without ever
// downgrading an already-terminal decision. When targetState == TxnAborted and
// expectedEpoch > 0, a stale-epoch abort is rejected if the anchor has already
// advanced to a strictly higher Epoch or CommitTS (returning the newer STAGING
// record untouched so RecoverStagingTxn can re-probe at the newer epoch).
func (s *IntentStore) FinalizeStagingTxnRecord(ctx context.Context, anchorKey []byte, txnID TxnID, targetState TxnState, commitTS hlc.Timestamp, expectedEpoch uint32) (TxnRecord, error) {
	if txnID.IsZero() || len(anchorKey) == 0 || !targetState.IsTerminal() {
		return TxnRecord{}, fmt.Errorf("%w: finalize requires anchor, txnID, terminal state", ErrInvalidRecord)
	}
	recKey := EncodeTxnRecordKey(anchorKey, txnID)
	guard, err := s.latches.AcquirePoint(ctx, recKey, true)
	if err != nil {
		return TxnRecord{}, err
	}

	rec, found, err := s.getTxnRecordRaw(anchorKey, txnID)
	if err != nil {
		guard.Release()
		return TxnRecord{}, err
	}
	if !found {
		rec = TxnRecord{
			ID:            txnID,
			AnchorKey:     bytes.Clone(anchorKey),
			State:         targetState,
			CommitTS:      commitTS,
			LastHeartbeat: s.clock.Now(),
		}
		if targetState == TxnCommitted && rec.CommitTS.IsZero() {
			rec.CommitTS = s.clock.Now()
		}
	} else if rec.State.IsTerminal() {
		guard.Release()
		return rec, nil
	} else if targetState == TxnAborted && expectedEpoch > 0 &&
		(rec.Epoch > expectedEpoch || (!commitTS.IsZero() && commitTS.Less(rec.CommitTS))) {
		// Stale-epoch abort rejected: return the newer STAGING record untouched!
		guard.Release()
		return rec, nil
	} else {
		rec.State = targetState
		if targetState == TxnCommitted {
			if !commitTS.IsZero() && rec.CommitTS.Less(commitTS) {
				rec.CommitTS = commitTS
			}
			if rec.CommitTS.IsZero() {
				rec.CommitTS = s.clock.Now()
			}
		}
	}

	raw, merr := rec.MarshalBinary()
	if merr == nil {
		merr = s.setRaw(recKey, raw)
	}
	guard.Release()
	if merr != nil {
		return TxnRecord{}, merr
	}
	s.waitQueue.NotifyResolved(txnID, TxnResolution{TxnID: txnID, State: rec.State, CommitTS: rec.CommitTS})
	return rec, nil
}

// RecoverStagingTxn resolves an ambiguous STAGING TxnRecord whose coordinator
// may have crashed:
//  1. Probes every participant in rec.Participants via ProbeOrPreventIntent.
//  2. If ALL participants confirm ProbeIntentPresent or ProbeIntentAlreadyResolved,
//     transitions STAGING -> COMMITTED and resolves all participant intents into mvcc.Store.
//  3. If ANY participant reports ProbeIntentNewerEpoch or FinalizeStagingRecord
//     rejects a stale-epoch abort (because the coordinator bumped Epoch/CommitTS),
//     refreshes the newer STAGING record and re-probes at the newer epoch/CommitTS.
//  4. If ANY participant proves absence (atomically persisting PreventIntentGuard)
//     at the current authoritative epoch, transitions STAGING -> ABORTED and strips
//     any staged participant intents.
func RecoverStagingTxn(ctx context.Context, rpc ShardRPC, rec TxnRecord) (TxnRecord, error) {
	if rpc == nil || rec.ID.IsZero() {
		return TxnRecord{}, fmt.Errorf("%w: RecoverStagingTxn requires rpc and non-zero TxnID", ErrInvalidRecord)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if rec.State.IsTerminal() {
		return rec, nil
	}
	anchorShard, err := rpc.RouteKey(rec.AnchorKey)
	if err != nil {
		return TxnRecord{}, err
	}

	cur := rec.Clone()
	w := dst.FromContext(ctx)
	var finalRec TxnRecord

	for iter := 0; iter < defaultMaxCommitBumps+4; iter++ {
		if cur.State.IsTerminal() {
			finalRec = cur
			break
		}
		n := len(cur.Participants)
		statuses := make([]ProbeIntentStatus, n)
		probeErrs := make([]error, n)
		var wg dst.WaitGroup
		sem := dst.MakeChan[struct{}](w, min(max(n, 1), MaxAsyncResolveWorkers))
		for i, key := range cur.Participants {
			i, key := i, key
			wg.Add(1)
			sem.Send(struct{}{})
			w.Go(func() {
				defer wg.Done()
				defer func() { _, _ = sem.Recv() }()
				sid, rerr := rpc.RouteKey(key)
				if rerr != nil {
					probeErrs[i] = rerr
					return
				}
				st, perr := rpc.ProbeOrPreventIntent(ctx, sid, cur.ID, key, cur.CommitTS)
				statuses[i] = st
				probeErrs[i] = perr
			})
		}
		wg.Wait()

		allPresent := n > 0
		sawNewerEpoch := false
		for i := 0; i < n; i++ {
			if probeErrs[i] != nil {
				return TxnRecord{}, probeErrs[i]
			}
			switch statuses[i] {
			case ProbeIntentNewerEpoch:
				sawNewerEpoch = true
				allPresent = false
			case ProbeIntentPrevented:
				allPresent = false
			}
		}

		if sawNewerEpoch {
			// Re-fetch authoritative anchor record at its newer epoch/CommitTS.
			refreshed, perr := rpc.PushTxnRecord(ctx, anchorShard, nil, cur.AnchorKey, cur.ID, hlc.Timestamp{}, DefaultTxnHeartbeatTTL)
			if perr != nil {
				return TxnRecord{}, perr
			}
			if refreshed.State.IsTerminal() {
				finalRec = refreshed
				break
			}
			if refreshed.Epoch > cur.Epoch || cur.CommitTS.Less(refreshed.CommitTS) {
				cur = refreshed
				continue
			}
		}

		targetState := TxnAborted
		if allPresent {
			targetState = TxnCommitted
		}

		candRec, ferr := rpc.FinalizeStagingRecord(ctx, anchorShard, cur.AnchorKey, cur.ID, targetState, cur.CommitTS, cur.Epoch)
		if ferr != nil {
			return TxnRecord{}, ferr
		}
		if !candRec.State.IsTerminal() {
			// Stale-epoch abort was rejected because anchor advanced to a higher Epoch/CommitTS!
			cur = candRec
			continue
		}
		finalRec = candRec
		break
	}
	if !finalRec.State.IsTerminal() {
		return TxnRecord{}, newSerializationError("STAGING recovery exceeded epoch refresh limit", ErrTxnAborted)
	}

	// Group participant keys by shard and resolve intents in deterministic shard order.
	participants := finalRec.Participants
	if len(participants) == 0 {
		participants = cur.Participants
	}
	byShard := make(map[string][][]byte)
	for _, k := range participants {
		sid, rerr := rpc.RouteKey(k)
		if rerr != nil {
			continue
		}
		byShard[sid] = append(byShard[sid], k)
	}
	sids := make([]string, 0, len(byShard))
	for sid := range byShard {
		sids = append(sids, sid)
	}
	sort.Strings(sids)
	for _, sid := range sids {
		if rerr := rpc.ResolveIntentBatch(ctx, sid, cur.ID, finalRec.State, finalRec.CommitTS, byShard[sid]); rerr != nil && !errors.Is(rerr, ErrTxnAborted) {
			return finalRec, rerr
		}
	}
	return finalRec, nil
}

// stageIntentBatchWithCache stages intents (and optional STAGING anchor
// TxnRecord) in 1 atomic write batch while enforcing PreventIntentGuard,
// ReadTSCache ordering, MVCC first-committer-wins, and Wound-Wait.
// gate.enterOp/leaveOp ensures e.splitMu.RLock is ALWAYS released before
// calling resolveConflictWithRecoveryUnlocked so concurrent SplitRange never deadlocks.
func (s *IntentStore) stageIntentBatchWithCache(ctx context.Context, rpc ShardRPC, gate *localRangeEntry, cache *ReadTSCache, txn *TxnRecord, intents []WriteIntent, stageAnchor bool) (hlc.Timestamp, error) {
	if txn == nil || txn.ID.IsZero() || len(intents) == 0 {
		return hlc.Timestamp{}, fmt.Errorf("%w: txn, ID, and >=1 intent required", ErrInvalidRecord)
	}
	if txn.State == TxnAborted {
		return hlc.Timestamp{}, ErrTxnAborted
	}
	commitTS := txn.CommitTS
	if commitTS.IsZero() {
		commitTS = txn.ReadTS
	}
	if commitTS.IsZero() {
		commitTS = s.clock.Now()
	}
	readTS := txn.ReadTS
	if readTS.IsZero() {
		readTS = commitTS
	}
	readMVCC, err := readTS.ToMVCCUint64()
	if err != nil {
		return hlc.Timestamp{}, err
	}
	commitMVCC, err := commitTS.ToMVCCUint64()
	if err != nil {
		return hlc.Timestamp{}, err
	}
	norm, err := normalizeStagingIntents(txn, intents, commitTS)
	if err != nil {
		return hlc.Timestamp{}, err
	}
	latchKeys := buildLatchKeys(stageAnchor, txn.AnchorKey, txn.ID, norm)

	for {
		if ctx != nil && ctx.Err() != nil {
			return hlc.Timestamp{}, ctx.Err()
		}
		if err := gate.enterOp(); err != nil {
			return hlc.Timestamp{}, err
		}
		guard, err := s.latches.AcquirePoints(ctx, latchKeys, true)
		if err != nil {
			gate.leaveOp()
			return hlc.Timestamp{}, err
		}
		release := func() {
			guard.Release()
			gate.leaveOp()
		}

		// 1. Check PreventIntentGuard for every key before anything else!
		for i := range norm {
			prevented, perr := s.HasPreventIntentGuard(txn.ID, norm[i].Key)
			if perr != nil {
				release()
				return hlc.Timestamp{}, perr
			}
			if prevented {
				release()
				return hlc.Timestamp{}, ErrIntentPrevented
			}
		}

		// 2. Check existing anchor TxnRecord if this shard owns the anchor.
		var existingOwn *TxnRecord
		if stageAnchor {
			rec, found, rerr := s.getTxnRecordRaw(txn.AnchorKey, txn.ID)
			if rerr != nil {
				release()
				return hlc.Timestamp{}, rerr
			}
			if found {
				switch rec.State {
				case TxnAborted:
					release()
					return hlc.Timestamp{}, newSerializationError("transaction aborted/wounded", ErrTxnAborted)
				case TxnCommitted:
					release()
					return rec.CommitTS, nil
				case TxnStaging:
					if txn.Epoch < rec.Epoch {
						release()
						return hlc.Timestamp{}, ErrTxnAborted
					}
				}
				existingOwn = &rec
			}
		}

		// 3. Check conflicting intents on all keys.
		var conflict *WriteIntent
		for i := range norm {
			ex, found, rerr := s.getIntentRaw(norm[i].Key)
			if rerr != nil {
				release()
				return hlc.Timestamp{}, rerr
			}
			if found && ex.TxnID != txn.ID {
				cp := ex
				conflict = &cp
				break
			}
		}
		if conflict != nil {
			wound := ShouldWound(txn.Priority, txn.ID, conflict.Priority, conflict.TxnID)
			var wh *WaitHandle
			if !wound {
				wh = s.waitQueue.RegisterWait(conflict.TxnID)
			}
			release()
			holderRec, herr := s.resolveConflictWithRecoveryUnlocked(ctx, rpc, txn, *conflict, wound, wh)
			if herr != nil {
				return hlc.Timestamp{}, herr
			}
			if holderRec.State == TxnCommitted && readTS.Less(holderRec.CommitTS) {
				return hlc.Timestamp{}, newSerializationError("write-write conflict", ErrWriteTooOld)
			}
			continue
		}

		// 4. First-committer-wins MVCC write-write conflict check & ReadTSCache check.
		var bumpTS hlc.Timestamp
		for i := range norm {
			latest, gerr := s.mvcc.GetAt(norm[i].Key, math.MaxUint64)
			if gerr != nil {
				release()
				return hlc.Timestamp{}, gerr
			}
			if latest.State != mvcc.Absent {
				if latest.Timestamp > readMVCC {
					release()
					return hlc.Timestamp{}, newSerializationError("first-committer-wins write-write conflict", ErrWriteTooOld)
				}
				if latest.Timestamp >= commitMVCC {
					cand := nextMVCCSafeTimestamp(mvccUint64ToHLC(latest.Timestamp))
					if bumpTS.Less(cand) {
						bumpTS = cand
					}
				}
			}
			if rt := cache.MaxReadExcluding(norm[i].Key, txn.ID); !rt.IsZero() && !rt.Less(commitTS) {
				cand := nextMVCCSafeTimestamp(rt)
				if bumpTS.Less(cand) {
					bumpTS = cand
				}
			}
		}
		if !bumpTS.IsZero() {
			release()
			return hlc.Timestamp{}, &CommitTSBumpedError{MinCommitTS: bumpTS}
		}

		// 5. Atomically persist intents (+ STAGING TxnRecord on anchor shard).
		batch := s.db.NewBatchWithSize(len(norm) + 1)
		if stageAnchor {
			rec := txn.Clone()
			rec.State = TxnStaging
			rec.CommitTS = commitTS
			if cur := s.clock.Now(); rec.LastHeartbeat.Less(cur) {
				rec.LastHeartbeat = cur
			}
			if existingOwn != nil {
				rec.Participants = mergeParticipants(existingOwn.Participants, rec.Participants)
			}
			for i := range norm {
				rec.Participants = mergeParticipants(rec.Participants, [][]byte{norm[i].Key})
			}
			raw, merr := rec.MarshalBinary()
			if merr == nil {
				merr = batch.Set(EncodeTxnRecordKey(rec.AnchorKey, rec.ID), raw)
			}
			if merr != nil {
				_ = batch.Close()
				release()
				return hlc.Timestamp{}, merr
			}
		}
		for i := range norm {
			raw, merr := norm[i].MarshalBinary()
			if merr == nil {
				merr = batch.Set(EncodeIntentKey(norm[i].Key), raw)
			}
			if merr != nil {
				_ = batch.Close()
				release()
				return hlc.Timestamp{}, merr
			}
		}
		err = s.writeBatch(batch)
		if err == nil && stageAnchor {
			s.rememberAnchor(txn.ID, txn.AnchorKey)
		}
		release()
		return commitTS, err
	}
}

// commitSingleRangeWithCache executes the single-range 1-phase fast path:
// 0 TxnRecord writes, 0 WriteIntents, 0 async cleanup writes!
func (s *IntentStore) commitSingleRangeWithCache(
	ctx context.Context,
	rpc ShardRPC,
	gate *localRangeEntry,
	cache *ReadTSCache,
	txn *TxnRecord,
	writes []WriteIntent,
	localReadKeys [][]byte,
	localReadSpans []KeySpan,
	hasRemoteReads bool,
) (hlc.Timestamp, error) {
	if txn == nil || txn.ID.IsZero() || len(writes) == 0 {
		return hlc.Timestamp{}, fmt.Errorf("%w: single-range commit requires txn and >=1 write", ErrInvalidRecord)
	}
	readTS := txn.ReadTS
	if readTS.IsZero() {
		readTS = s.clock.Now()
	}
	commitTS := txn.CommitTS
	if commitTS.IsZero() || commitTS.Less(readTS) {
		commitTS = readTS
	}
	readMVCC, err := readTS.ToMVCCUint64()
	if err != nil {
		return hlc.Timestamp{}, err
	}
	norm, err := normalizeStagingIntents(txn, writes, commitTS)
	if err != nil {
		return hlc.Timestamp{}, err
	}

	// Build latch set covering write keys (and local point read keys if SSI refresh may run).
	// When SSI has localReadSpans, acquire an exclusive span latch covering the
	// union of all read spans, read keys, and write keys so MaxReadExcluding ->
	// checkRefreshLocked -> cache.RecordSpan -> mvcc.CommitAt is atomic against
	// concurrent writers and scanners (preventing single-range G2 write skew / phantoms).
	useSpanLatch := txn.Isolation == IsolationSerializable && len(localReadSpans) > 0
	var (
		latchKeys            [][]byte
		unionStart, unionEnd []byte
	)
	if useSpanLatch {
		unionStart, unionEnd = computeEncodedIntentUnionSpan(norm, localReadKeys, localReadSpans)
	} else {
		latchKeys = make([][]byte, 0, len(norm)+len(localReadKeys))
		for i := range norm {
			latchKeys = append(latchKeys, EncodeIntentKey(norm[i].Key))
		}
		if txn.Isolation == IsolationSerializable {
			for _, rk := range localReadKeys {
				latchKeys = append(latchKeys, EncodeIntentKey(rk))
			}
		}
	}

	for {
		if ctx != nil && ctx.Err() != nil {
			return hlc.Timestamp{}, ctx.Err()
		}
		if err := gate.enterOp(); err != nil {
			return hlc.Timestamp{}, err
		}
		var (
			guard LatchGuard
			err   error
		)
		if useSpanLatch {
			guard, err = s.latches.AcquireSpan(ctx, unionStart, unionEnd, true)
		} else {
			guard, err = s.latches.AcquirePoints(ctx, latchKeys, true)
		}
		if err != nil {
			gate.leaveOp()
			return hlc.Timestamp{}, err
		}
		release := func() {
			guard.Release()
			gate.leaveOp()
		}

		// 1. Resolve any conflicting intents on write keys.
		var conflict *WriteIntent
		for i := range norm {
			ex, found, rerr := s.getIntentRaw(norm[i].Key)
			if rerr != nil {
				release()
				return hlc.Timestamp{}, rerr
			}
			if found && ex.TxnID != txn.ID {
				cp := ex
				conflict = &cp
				break
			}
		}
		if conflict != nil {
			wound := ShouldWound(txn.Priority, txn.ID, conflict.Priority, conflict.TxnID)
			var wh *WaitHandle
			if !wound {
				wh = s.waitQueue.RegisterWait(conflict.TxnID)
			}
			release()
			holderRec, herr := s.resolveConflictWithRecoveryUnlocked(ctx, rpc, txn, *conflict, wound, wh)
			if herr != nil {
				return hlc.Timestamp{}, herr
			}
			if holderRec.State == TxnCommitted && readTS.Less(holderRec.CommitTS) {
				return hlc.Timestamp{}, newSerializationError("write-write conflict", ErrWriteTooOld)
			}
			continue
		}

		// 2. Check MVCC write-write conflicts & ReadTSCache for every write key.
		effCommitTS := commitTS
		for i := range norm {
			latest, gerr := s.mvcc.GetAt(norm[i].Key, math.MaxUint64)
			if gerr != nil {
				release()
				return hlc.Timestamp{}, gerr
			}
			if latest.State != mvcc.Absent {
				if latest.Timestamp > readMVCC {
					release()
					return hlc.Timestamp{}, newSerializationError("first-committer-wins write-write conflict", ErrWriteTooOld)
				}
				effMVCC, _ := effCommitTS.ToMVCCUint64()
				if latest.Timestamp >= effMVCC {
					cand := nextMVCCSafeTimestamp(mvccUint64ToHLC(latest.Timestamp))
					if effCommitTS.Less(cand) {
						effCommitTS = cand
					}
				}
			}
			if rt := cache.MaxReadExcluding(norm[i].Key, txn.ID); !rt.IsZero() && !rt.Less(effCommitTS) {
				cand := nextMVCCSafeTimestamp(rt)
				if effCommitTS.Less(cand) {
					effCommitTS = cand
				}
			}
		}

		// 3. If SSI and CommitTS was bumped above already-refreshed ReadTS:
		//    - If remote read spans exist, ask coordinator to refresh them first!
		//    - Otherwise refresh local read keys/spans right here under latch!
		refreshedTS := readTS
		if !txn.LastHeartbeat.IsZero() && refreshedTS.Less(txn.LastHeartbeat) {
			refreshedTS = txn.LastHeartbeat
		}
		if txn.Isolation == IsolationSerializable && refreshedTS.Less(effCommitTS) {
			if hasRemoteReads {
				release()
				return hlc.Timestamp{}, &CommitTSBumpedError{MinCommitTS: effCommitTS}
			}
			refMVCC, merr := refreshedTS.ToMVCCUint64()
			if merr != nil {
				release()
				return hlc.Timestamp{}, merr
			}
			effMVCC, merr := effCommitTS.ToMVCCUint64()
			if merr != nil {
				release()
				return hlc.Timestamp{}, merr
			}
			// Check local read keys for conflicting intents or writes in (refreshedTS, effCommitTS].
			conflictIntent, dirty, rerr := s.checkRefreshLocked(txn.ID, refMVCC, effMVCC, effCommitTS, localReadKeys, localReadSpans)
			if rerr != nil {
				release()
				return hlc.Timestamp{}, rerr
			}
			if conflictIntent != nil {
				wound := ShouldWound(txn.Priority, txn.ID, conflictIntent.Priority, conflictIntent.TxnID)
				var wh *WaitHandle
				if !wound {
					wh = s.waitQueue.RegisterWait(conflictIntent.TxnID)
				}
				release()
				if _, herr := s.resolveConflictWithRecoveryUnlocked(ctx, rpc, txn, *conflictIntent, wound, wh); herr != nil {
					return hlc.Timestamp{}, herr
				}
				continue
			}
			if dirty {
				release()
				return hlc.Timestamp{}, newSerializationError("SSI read refresh detected concurrent write", ErrReadRestart)
			}
			// Advance ReadTSCache for all refreshed local reads to effCommitTS!
			for _, rk := range localReadKeys {
				cache.RecordPoint(rk, effCommitTS, txn.ID)
			}
			for _, sp := range localReadSpans {
				cache.RecordSpan(sp.Start, sp.End, effCommitTS, txn.ID)
			}
		}

		// 4. Commit directly into mvcc.Store (0 TxnRecord, 0 intents!).
		effMVCC, merr := effCommitTS.ToMVCCUint64()
		if merr != nil {
			release()
			return hlc.Timestamp{}, merr
		}
		muts := make([]mvcc.Mutation, len(norm))
		for i := range norm {
			muts[i] = mvcc.Mutation{
				Key:    norm[i].Key,
				Value:  norm[i].Value,
				Delete: norm[i].Op == IntentDelete,
			}
		}
		cerr := s.mvcc.CommitAt(effMVCC, muts, s.mvccMode())
		release()
		return effCommitTS, cerr
	}
}

// readKeyWithRecoveryAndCache reads key at txn.ReadTS, resolves any blocking
// PENDING/STAGING intents, checks HLC uncertainty under SSI, and records the
// read in ReadTSCache.
func (s *IntentStore) readKeyWithRecoveryAndCache(ctx context.Context, rpc ShardRPC, gate *localRangeEntry, cache *ReadTSCache, txn *TxnRecord, key []byte, maxUncTS hlc.Timestamp) ([]byte, bool, hlc.Timestamp, error) {
	if len(key) == 0 {
		return nil, false, hlc.Timestamp{}, fmt.Errorf("%w: empty key", ErrInvalidRecord)
	}
	eff := TxnRecord{Isolation: IsolationSerializable}
	if txn != nil {
		eff = *txn
	}
	if eff.ReadTS.IsZero() {
		eff.ReadTS = s.clock.Now()
	}
	readMVCC, err := eff.ReadTS.ToMVCCUint64()
	if err != nil {
		return nil, false, hlc.Timestamp{}, err
	}
	var maxUncMVCC uint64
	if eff.Isolation == IsolationSerializable && !maxUncTS.IsZero() && eff.ReadTS.Less(maxUncTS) {
		maxUncMVCC, _ = maxUncTS.ToMVCCUint64()
	}

	latchKey := EncodeIntentKey(key)
	for {
		if ctx != nil && ctx.Err() != nil {
			return nil, false, hlc.Timestamp{}, ctx.Err()
		}
		if err := gate.enterOp(); err != nil {
			return nil, false, hlc.Timestamp{}, err
		}
		guard, err := s.latches.AcquirePoint(ctx, latchKey, false)
		if err != nil {
			gate.leaveOp()
			return nil, false, hlc.Timestamp{}, err
		}
		release := func() {
			guard.Release()
			gate.leaveOp()
		}
		intent, found, rerr := s.getIntentRaw(key)
		if rerr != nil {
			release()
			return nil, false, hlc.Timestamp{}, rerr
		}
		if found {
			if !eff.ID.IsZero() && intent.TxnID == eff.ID {
				release()
				return bytes.Clone(intent.Value), intent.Op != IntentDelete, intent.ProvisionalTS, nil
			}
			skipIntent := false
			if eff.Isolation == IsolationSnapshot && eff.ReadTS.Less(intent.ProvisionalTS) {
				skipIntent = true
			} else if eff.Isolation == IsolationSerializable && maxUncMVCC > 0 {
				if provMVCC, perr := intent.ProvisionalTS.ToMVCCUint64(); perr == nil && provMVCC > maxUncMVCC {
					skipIntent = true
				}
			} else if eff.Isolation == IsolationSerializable && maxUncMVCC == 0 && eff.ReadTS.Less(intent.ProvisionalTS) {
				skipIntent = true
			}
			if !skipIntent {
				wound := !eff.ID.IsZero() && ShouldWound(eff.Priority, eff.ID, intent.Priority, intent.TxnID)
				var wh *WaitHandle
				if !wound {
					wh = s.waitQueue.RegisterWait(intent.TxnID)
				}
				release()
				holderRec, herr := s.resolveConflictWithRecoveryUnlocked(ctx, rpc, &eff, intent, wound, wh)
				if herr != nil {
					return nil, false, hlc.Timestamp{}, herr
				}
				if eff.Isolation == IsolationSerializable && holderRec.State == TxnCommitted && eff.ReadTS.Less(holderRec.CommitTS) {
					if maxUncTS.IsZero() || holderRec.CommitTS.LessEq(maxUncTS) {
						return nil, false, hlc.Timestamp{}, &UncertaintyBumpError{ObservedTS: holderRec.CommitTS}
					}
				}
				continue
			}
		}

		// Check HLC uncertainty window (ReadTS, MaxTS] under SSI.
		if maxUncMVCC > readMVCC {
			uncRes, uerr := s.mvcc.GetAt(key, maxUncMVCC)
			if uerr != nil {
				release()
				return nil, false, hlc.Timestamp{}, uerr
			}
			if uncRes.State != mvcc.Absent && uncRes.Timestamp > readMVCC {
				release()
				return nil, false, hlc.Timestamp{}, &UncertaintyBumpError{ObservedTS: mvccUint64ToHLC(uncRes.Timestamp)}
			}
		}

		res, gerr := s.mvcc.GetAt(key, readMVCC)
		if gerr == nil {
			cache.RecordPoint(key, eff.ReadTS, eff.ID)
		}
		release()
		if gerr != nil {
			return nil, false, hlc.Timestamp{}, gerr
		}
		if res.State != mvcc.Present {
			return nil, false, hlc.Timestamp{}, nil
		}
		return res.Value, true, mvccUint64ToHLC(res.Timestamp), nil
	}
}

// scanSpanWithRecoveryAndCache scans committed keys in [start, end) at txn.ReadTS,
// resolving blocking intents (including STAGING) and recording the span in ReadTSCache.
func (s *IntentStore) scanSpanWithRecoveryAndCache(ctx context.Context, rpc ShardRPC, gate *localRangeEntry, cache *ReadTSCache, txn *TxnRecord, start, end []byte, maxUncTS hlc.Timestamp) ([]KVEntry, error) {
	eff := TxnRecord{Isolation: IsolationSerializable}
	if txn != nil {
		eff = *txn
	}
	if eff.ReadTS.IsZero() {
		eff.ReadTS = s.clock.Now()
	}
	readMVCC, err := eff.ReadTS.ToMVCCUint64()
	if err != nil {
		return nil, err
	}
	var maxUncMVCC uint64
	if eff.Isolation == IsolationSerializable && !maxUncTS.IsZero() && eff.ReadTS.Less(maxUncTS) {
		maxUncMVCC, _ = maxUncTS.ToMVCCUint64()
	}

	spanStart := EncodeIntentKey(start)
	var spanEnd []byte
	if len(end) > 0 {
		spanEnd = EncodeIntentKey(end)
	} else {
		spanEnd = prefixUpperBound([]byte(IntentKeyPrefix))
	}

	for {
		if ctx != nil && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if err := gate.enterOp(); err != nil {
			return nil, err
		}
		// Acquire shared span latch BEFORE listing intents and scanning MVCC so
		// concurrent writers cannot slip an intent between ListIntentsInRange and
		// IterateVersions (zero TOCTOU window).
		guard, err := s.latches.AcquireSpan(ctx, spanStart, spanEnd, false)
		if err != nil {
			gate.leaveOp()
			return nil, err
		}
		release := func() {
			guard.Release()
			gate.leaveOp()
		}

		intents, err := s.ListIntentsInRange(start, end)
		if err != nil {
			release()
			return nil, err
		}
		var blocker *WriteIntent
		ownIntents := make(map[string]WriteIntent)
		for i := range intents {
			in := intents[i]
			if !eff.ID.IsZero() && in.TxnID == eff.ID {
				ownIntents[string(in.Key)] = in
				continue
			}
			if eff.Isolation == IsolationSnapshot && eff.ReadTS.Less(in.ProvisionalTS) {
				continue
			}
			if eff.Isolation == IsolationSerializable {
				limit := eff.ReadTS
				if !maxUncTS.IsZero() && limit.Less(maxUncTS) {
					limit = maxUncTS
				}
				if limit.Less(in.ProvisionalTS) {
					continue
				}
			}
			cp := in
			blocker = &cp
			break
		}
		if blocker != nil {
			wound := !eff.ID.IsZero() && ShouldWound(eff.Priority, eff.ID, blocker.Priority, blocker.TxnID)
			var wh *WaitHandle
			if !wound {
				wh = s.waitQueue.RegisterWait(blocker.TxnID)
			}
			release()
			holderRec, herr := s.resolveConflictWithRecoveryUnlocked(ctx, rpc, &eff, *blocker, wound, wh)
			if herr != nil {
				return nil, herr
			}
			if eff.Isolation == IsolationSerializable && holderRec.State == TxnCommitted && eff.ReadTS.Less(holderRec.CommitTS) {
				if maxUncTS.IsZero() || holderRec.CommitTS.LessEq(maxUncTS) {
					return nil, &UncertaintyBumpError{ObservedTS: holderRec.CommitTS}
				}
			}
			continue
		}

		// Check HLC uncertainty window across span under SSI.
		if maxUncMVCC > readMVCC {
			uit, uerr := s.mvcc.IterateVersions(mvcc.VersionIteratorOptions{
				LowerBound:    start,
				UpperBound:    end,
				ReadTimestamp: maxUncMVCC,
			})
			if uerr != nil {
				release()
				return nil, uerr
			}
			var maxObs uint64
			for ; uit.Valid(); uit.NextKey() {
				ev := uit.EntryView()
				if ev.Timestamp > readMVCC && ev.Timestamp > maxObs {
					maxObs = ev.Timestamp
				}
			}
			uiterErr := uit.Error()
			_ = uit.Close()
			if uiterErr != nil {
				release()
				return nil, uiterErr
			}
			if maxObs > 0 {
				release()
				return nil, &UncertaintyBumpError{ObservedTS: mvccUint64ToHLC(maxObs)}
			}
		}

		it, ierr := s.mvcc.IterateVersions(mvcc.VersionIteratorOptions{
			LowerBound:    start,
			UpperBound:    end,
			ReadTimestamp: readMVCC,
		})
		if ierr != nil {
			release()
			return nil, ierr
		}
		var out []KVEntry
		seen := make(map[string]struct{})
		for ; it.Valid(); it.NextKey() {
			ev := it.Entry()
			if in, hasOwn := ownIntents[string(ev.Key)]; hasOwn {
				seen[string(ev.Key)] = struct{}{}
				if in.Op != IntentDelete {
					out = append(out, KVEntry{Key: bytes.Clone(in.Key), Value: bytes.Clone(in.Value), CommitTS: in.ProvisionalTS})
				}
				continue
			}
			if ev.State == mvcc.Present {
				out = append(out, KVEntry{Key: ev.Key, Value: ev.Value, CommitTS: mvccUint64ToHLC(ev.Timestamp)})
			}
		}
		iterErr := it.Error()
		_ = it.Close()
		if iterErr == nil {
			cache.RecordSpan(start, end, eff.ReadTS, eff.ID)
		}
		release()
		if iterErr != nil {
			return nil, iterErr
		}
		// Include own newly-inserted intents not yet in MVCC.
		for k, in := range ownIntents {
			if _, done := seen[k]; !done && in.Op != IntentDelete {
				out = append(out, KVEntry{Key: bytes.Clone(in.Key), Value: bytes.Clone(in.Value), CommitTS: in.ProvisionalTS})
			}
		}
		sort.Slice(out, func(i, j int) bool { return bytes.Compare(out[i].Key, out[j].Key) < 0 })
		return out, nil
	}
}

// refreshReadSpansWithCache validates that no committed version (or conflicting
// intent) landed in (readTS, commitTS] for any key in keys or interval in spans,
// and advances ReadTSCache to commitTS so subsequent writers cannot commit
// beneath commitTS.
func (s *IntentStore) refreshReadSpansWithCache(ctx context.Context, rpc ShardRPC, gate *localRangeEntry, cache *ReadTSCache, txnID TxnID, readTS, commitTS hlc.Timestamp, keys [][]byte, spans []KeySpan) error {
	if !readTS.Less(commitTS) {
		return nil
	}
	readMVCC, err := readTS.ToMVCCUint64()
	if err != nil {
		return err
	}
	commitMVCC, err := commitTS.ToMVCCUint64()
	if err != nil {
		return err
	}
	pusher := &TxnRecord{ID: txnID, Isolation: IsolationSerializable, ReadTS: readTS}

	latchKeys := make([][]byte, 0, len(keys))
	for _, k := range keys {
		latchKeys = append(latchKeys, EncodeIntentKey(k))
	}

	for {
		if ctx != nil && ctx.Err() != nil {
			return ctx.Err()
		}
		if err := gate.enterOp(); err != nil {
			return err
		}
		var guard LatchGuard
		if len(spans) > 0 {
			guard, err = s.latches.AcquireSpan(ctx, []byte(IntentKeyPrefix), prefixUpperBound([]byte(IntentKeyPrefix)), false)
		} else {
			guard, err = s.latches.AcquirePoints(ctx, latchKeys, false)
		}
		if err != nil {
			gate.leaveOp()
			return err
		}
		release := func() {
			guard.Release()
			gate.leaveOp()
		}
		conflict, dirty, cerr := s.checkRefreshLocked(txnID, readMVCC, commitMVCC, commitTS, keys, spans)
		if cerr != nil {
			release()
			return cerr
		}
		if conflict != nil {
			wound := ShouldWound(pusher.Priority, pusher.ID, conflict.Priority, conflict.TxnID)
			var wh *WaitHandle
			if !wound {
				wh = s.waitQueue.RegisterWait(conflict.TxnID)
			}
			release()
			if _, herr := s.resolveConflictWithRecoveryUnlocked(ctx, rpc, pusher, *conflict, wound, wh); herr != nil {
				return herr
			}
			continue
		}
		if dirty {
			release()
			return newSerializationError("SSI read refresh detected concurrent write", ErrReadRestart)
		}
		for _, k := range keys {
			cache.RecordPoint(k, commitTS, txnID)
		}
		for _, sp := range spans {
			cache.RecordSpan(sp.Start, sp.End, commitTS, txnID)
		}
		release()
		return nil
	}
}

func (s *IntentStore) checkRefreshLocked(txnID TxnID, readMVCC, commitMVCC uint64, commitTS hlc.Timestamp, keys [][]byte, spans []KeySpan) (*WriteIntent, bool, error) {
	for _, k := range keys {
		in, found, err := s.getIntentRaw(k)
		if err != nil {
			return nil, false, err
		}
		if found && in.TxnID != txnID && in.ProvisionalTS.LessEq(commitTS) {
			cp := in
			return &cp, false, nil
		}
		res, err := s.mvcc.GetAt(k, commitMVCC)
		if err != nil {
			return nil, false, err
		}
		if res.State != mvcc.Absent && res.Timestamp > readMVCC {
			return nil, true, nil
		}
	}
	for _, sp := range spans {
		intents, err := s.ListIntentsInRange(sp.Start, sp.End)
		if err != nil {
			return nil, false, err
		}
		for i := range intents {
			if intents[i].TxnID != txnID && intents[i].ProvisionalTS.LessEq(commitTS) {
				cp := intents[i]
				return &cp, false, nil
			}
		}
		it, err := s.mvcc.IterateVersions(mvcc.VersionIteratorOptions{
			LowerBound:    sp.Start,
			UpperBound:    sp.End,
			ReadTimestamp: commitMVCC,
		})
		if err != nil {
			return nil, false, err
		}
		dirty := false
		for ; it.Valid(); it.NextKey() {
			if it.EntryView().Timestamp > readMVCC {
				dirty = true
				break
			}
		}
		ierr := it.Error()
		_ = it.Close()
		if ierr != nil {
			return nil, false, ierr
		}
		if dirty {
			return nil, true, nil
		}
	}
	return nil, false, nil
}

// resolveConflictWithRecoveryUnlocked extends resolveConflictUnlocked so that
// encountering a TxnStaging holder invokes RecoverStagingTxn immediately rather
// than waiting blindly for HeartbeatTTL expiry.
func (s *IntentStore) resolveConflictWithRecoveryUnlocked(ctx context.Context, rpc ShardRPC, pusher *TxnRecord, conflict WriteIntent, wound bool, wh *WaitHandle) (TxnRecord, error) {
	if wh != nil && wh.hasRes && wh.res.State.IsTerminal() {
		res := wh.res
		return TxnRecord{ID: res.TxnID, State: res.State, CommitTS: res.CommitTS},
			s.resolveSingleIntent(ctx, conflict.TxnID, res.State, res.CommitTS, conflict.Key)
	}
	now := s.clock.Now()
	holderRec, err := s.pushTxn(ctx, pusher, conflict.AnchorKey, conflict.TxnID, now, s.heartbeatTTL)
	if errors.Is(err, ErrTxnNotFound) {
		if now.WallTime-conflict.ProvisionalTS.WallTime > int64(s.heartbeatTTL) || wound {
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

	if holderRec.State == TxnStaging && rpc != nil {
		wh.Close()
		recovered, rerr := RecoverStagingTxn(ctx, rpc, holderRec)
		if rerr != nil {
			return TxnRecord{}, rerr
		}
		return recovered, s.resolveSingleIntent(ctx, conflict.TxnID, recovered.State, recovered.CommitTS, conflict.Key)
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

func normalizeStagingIntents(txn *TxnRecord, intents []WriteIntent, provTS hlc.Timestamp) ([]WriteIntent, error) {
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
		cp.ProvisionalTS = provTS
		if idx, dup := seen[string(cp.Key)]; dup {
			norm[idx] = cp
		} else {
			seen[string(cp.Key)] = len(norm)
			norm = append(norm, cp)
		}
	}
	return norm, nil
}

func mvccUint64ToHLC(v uint64) hlc.Timestamp {
	return hlc.Timestamp{
		WallTime: int64(v>>8) * 100,
		Logical:  uint32(v & 0xff),
	}
}

// --- LocalShardRouter: Dynamic Multi-Range ShardRPC Over *IntentStore ---

// LocalRangeSpec describes one key range [Start, End) owned by Store.
type LocalRangeSpec struct {
	ID    string
	Start []byte
	End   []byte
	Store *IntentStore
}

type localRangeEntry struct {
	id          string
	start       []byte
	end         []byte
	store       *IntentStore
	cache       *ReadTSCache
	splitMu     dst.RWMutex
	splitClosed bool
}

// LocalShardRouter implements ShardRPC over a dynamic sorted slice of local
// ranges with per-shard ReadTSCache (cloned on SplitRange so mid-flight splits
// never lose reader timestamps).
type LocalShardRouter struct {
	world  *dst.World
	mu     dst.RWMutex
	ranges []*localRangeEntry
	byID   map[string]*localRangeEntry
}

func NewLocalShardRouter(world *dst.World) *LocalShardRouter {
	return &LocalShardRouter{
		world: dst.Or(world),
		byID:  make(map[string]*localRangeEntry),
	}
}

func (r *LocalShardRouter) SetRanges(specs []LocalRangeSpec) error {
	if len(specs) == 0 {
		return fmt.Errorf("%w: at least 1 range required", ErrInvalidConfig)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	entries := make([]*localRangeEntry, len(specs))
	byID := make(map[string]*localRangeEntry, len(specs))
	for i, sp := range specs {
		if sp.ID == "" || sp.Store == nil {
			return fmt.Errorf("%w: range[%d] missing id or store", ErrInvalidConfig, i)
		}
		e := &localRangeEntry{
			id:    sp.ID,
			start: bytes.Clone(sp.Start),
			end:   bytes.Clone(sp.End),
			store: sp.Store,
			cache: NewReadTSCache(),
		}
		entries[i] = e
		byID[sp.ID] = e
	}
	r.ranges = entries
	r.byID = byID
	return nil
}

// SplitRange splits targetID at splitKey into (leftID, leftStore) and
// (rightID, rightStore). It acquires parent.splitMu.Lock() to drain all
// in-flight parent operations and fence new parent operations (splitClosed=true)
// BEFORE cloning ReadTSCache into both children and publishing the new routes.
// Lock order is strictly splitMu -> r.mu (never r.mu -> splitMu).
func (r *LocalShardRouter) SplitRange(targetID string, splitKey []byte, leftID string, leftStore *IntentStore, rightID string, rightStore *IntentStore) bool {
	if len(splitKey) == 0 || leftStore == nil || rightStore == nil {
		return false
	}
	r.mu.RLock()
	parent := r.byID[targetID]
	r.mu.RUnlock()
	if parent == nil {
		return false
	}

	// Drain all in-flight operations on parent and fence future parent ops.
	parent.splitMu.Lock()
	if parent.splitClosed {
		parent.splitMu.Unlock()
		return false
	}
	parent.splitClosed = true

	left := &localRangeEntry{
		id:    leftID,
		start: bytes.Clone(parent.start),
		end:   bytes.Clone(splitKey),
		store: leftStore,
		cache: parent.cache.Clone(),
	}
	right := &localRangeEntry{
		id:    rightID,
		start: bytes.Clone(splitKey),
		end:   bytes.Clone(parent.end),
		store: rightStore,
		cache: parent.cache.Clone(),
	}

	r.mu.Lock()
	replaced := false
	for i, rg := range r.ranges {
		if rg.id != targetID {
			continue
		}
		updated := make([]*localRangeEntry, 0, len(r.ranges)+1)
		updated = append(updated, r.ranges[:i]...)
		updated = append(updated, left, right)
		updated = append(updated, r.ranges[i+1:]...)
		r.ranges = updated
		r.byID[leftID] = left
		r.byID[rightID] = right
		replaced = true
		break
	}
	r.mu.Unlock()
	parent.splitMu.Unlock()
	return replaced
}

func (r *LocalShardRouter) lookup(shardID string) (*localRangeEntry, error) {
	r.mu.RLock()
	e := r.byID[shardID]
	r.mu.RUnlock()
	if e == nil {
		return nil, fmt.Errorf("%w: unknown shard %q", ErrInvalidConfig, shardID)
	}
	return e, nil
}

// acquireActiveShard acquires splitMu.RLock on shardID. If shardID has been
// split/closed and rerouteKey is non-empty, it seamlessly re-routes to the
// current child shard owning rerouteKey; otherwise it returns ErrRangeSplit.
func (r *LocalShardRouter) acquireActiveShard(shardID string, rerouteKey []byte) (*localRangeEntry, error) {
	curID := shardID
	for hop := 0; hop < 8; hop++ {
		e, err := r.lookup(curID)
		if err != nil {
			return nil, err
		}
		e.splitMu.RLock()
		if !e.splitClosed {
			return e, nil
		}
		e.splitMu.RUnlock()
		if len(rerouteKey) == 0 {
			return nil, ErrRangeSplit
		}
		nextID, rerr := r.RouteKey(rerouteKey)
		if rerr != nil || nextID == curID {
			return nil, ErrRangeSplit
		}
		curID = nextID
	}
	return nil, ErrRangeSplit
}

func (r *LocalShardRouter) RouteKey(key []byte) (string, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	for _, rg := range r.ranges {
		if len(rg.start) > 0 && bytes.Compare(key, rg.start) < 0 {
			continue
		}
		if len(rg.end) > 0 && bytes.Compare(key, rg.end) >= 0 {
			continue
		}
		return rg.id, nil
	}
	if len(r.ranges) == 0 {
		return "", fmt.Errorf("%w: no ranges configured", ErrInvalidConfig)
	}
	return r.ranges[len(r.ranges)-1].id, nil
}

func (r *LocalShardRouter) RouteSpan(start, end []byte) ([]ShardRoute, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.ranges) == 0 {
		return nil, fmt.Errorf("%w: no ranges configured", ErrInvalidConfig)
	}
	var routes []ShardRoute
	for _, rg := range r.ranges {
		// Check overlap between [start, end) and [rg.start, rg.end)
		if len(end) > 0 && len(rg.start) > 0 && bytes.Compare(end, rg.start) <= 0 {
			continue
		}
		if len(rg.end) > 0 && len(start) > 0 && bytes.Compare(rg.end, start) <= 0 {
			continue
		}
		subStart := start
		if len(rg.start) > 0 && (len(subStart) == 0 || bytes.Compare(rg.start, subStart) > 0) {
			subStart = rg.start
		}
		subEnd := end
		if len(rg.end) > 0 && (len(subEnd) == 0 || bytes.Compare(rg.end, subEnd) < 0) {
			subEnd = rg.end
		}
		routes = append(routes, ShardRoute{
			ShardID: rg.id,
			Start:   bytes.Clone(subStart),
			End:     bytes.Clone(subEnd),
		})
	}
	return routes, nil
}

func (e *localRangeEntry) enterOp() error {
	if e == nil {
		return nil
	}
	e.splitMu.RLock()
	if e.splitClosed {
		e.splitMu.RUnlock()
		return ErrRangeSplit
	}
	return nil
}

func (e *localRangeEntry) leaveOp() {
	if e != nil {
		e.splitMu.RUnlock()
	}
}

func (r *LocalShardRouter) ReadKey(ctx context.Context, shardID string, txn *TxnRecord, key []byte) ([]byte, bool, hlc.Timestamp, error) {
	var maxUnc hlc.Timestamp
	if txn != nil && txn.Isolation == IsolationSerializable && !txn.ReadTS.IsZero() && !txn.LastHeartbeat.IsZero() {
		// Coordinator encodes MaxUncTS in txn.LastHeartbeat when uncertainty checks are active.
		maxUnc = txn.LastHeartbeat
	}
	curID := shardID
	for hop := 0; hop < 8; hop++ {
		e, err := r.lookup(curID)
		if err != nil {
			return nil, false, hlc.Timestamp{}, err
		}
		val, found, ts, err := e.store.readKeyWithRecoveryAndCache(ctx, r, e, e.cache, txn, key, maxUnc)
		if !errors.Is(err, ErrRangeSplit) {
			return val, found, ts, err
		}
		nextID, rerr := r.RouteKey(key)
		if rerr != nil || nextID == curID {
			return nil, false, hlc.Timestamp{}, ErrRangeSplit
		}
		curID = nextID
	}
	return nil, false, hlc.Timestamp{}, ErrRangeSplit
}

func (r *LocalShardRouter) ScanSpan(ctx context.Context, shardID string, txn *TxnRecord, start, end []byte) ([]KVEntry, error) {
	e, err := r.lookup(shardID)
	if err != nil {
		return nil, err
	}
	var maxUnc hlc.Timestamp
	if txn != nil && txn.Isolation == IsolationSerializable && !txn.ReadTS.IsZero() && !txn.LastHeartbeat.IsZero() {
		maxUnc = txn.LastHeartbeat
	}
	return e.store.scanSpanWithRecoveryAndCache(ctx, r, e, e.cache, txn, start, end, maxUnc)
}

func (r *LocalShardRouter) RefreshReadSpans(ctx context.Context, shardID string, txnID TxnID, readTS, commitTS hlc.Timestamp, keys [][]byte, spans []KeySpan) error {
	e, err := r.lookup(shardID)
	if err != nil {
		return err
	}
	return e.store.refreshReadSpansWithCache(ctx, r, e, e.cache, txnID, readTS, commitTS, keys, spans)
}

func (r *LocalShardRouter) StageIntentBatch(ctx context.Context, shardID string, txn *TxnRecord, intents []WriteIntent, stageAnchor bool) (hlc.Timestamp, error) {
	e, err := r.lookup(shardID)
	if err != nil {
		return hlc.Timestamp{}, err
	}
	return e.store.stageIntentBatchWithCache(ctx, r, e, e.cache, txn, intents, stageAnchor)
}

func (r *LocalShardRouter) CommitSingleRange(ctx context.Context, shardID string, txn *TxnRecord, writes []WriteIntent, readKeys [][]byte, readSpans []KeySpan) (hlc.Timestamp, error) {
	e, err := r.lookup(shardID)
	if err != nil {
		return hlc.Timestamp{}, err
	}
	hasRemoteReads := len(txn.Participants) > 0
	return e.store.commitSingleRangeWithCache(ctx, r, e, e.cache, txn, writes, readKeys, readSpans, hasRemoteReads)
}

func (r *LocalShardRouter) ResolveIntentBatch(ctx context.Context, shardID string, txnID TxnID, state TxnState, commitTS hlc.Timestamp, keys [][]byte) error {
	e, err := r.acquireActiveShard(shardID, nil)
	if err != nil {
		if errors.Is(err, ErrRangeSplit) {
			// Split occurred before async/recovery resolution; re-route keys to child shards.
			byChild := make(map[string][][]byte)
			for _, k := range keys {
				csid, rerr := r.RouteKey(k)
				if rerr != nil {
					return rerr
				}
				byChild[csid] = append(byChild[csid], k)
			}
			sids := make([]string, 0, len(byChild))
			for csid := range byChild {
				sids = append(sids, csid)
			}
			sort.Strings(sids)
			for _, csid := range sids {
				if rerr := r.ResolveIntentBatch(ctx, csid, txnID, state, commitTS, byChild[csid]); rerr != nil {
					return rerr
				}
			}
			return nil
		}
		return err
	}
	defer e.splitMu.RUnlock()
	return e.store.resolveIntentBatchExact(ctx, txnID, state, commitTS, keys)
}

func (r *LocalShardRouter) ProbeOrPreventIntent(ctx context.Context, shardID string, txnID TxnID, key []byte, commitTS hlc.Timestamp) (ProbeIntentStatus, error) {
	e, err := r.acquireActiveShard(shardID, key)
	if err != nil {
		return 0, err
	}
	defer e.splitMu.RUnlock()
	return e.store.ProbeOrPreventIntent(ctx, txnID, key, commitTS)
}

func (r *LocalShardRouter) FinalizeStagingRecord(ctx context.Context, shardID string, anchorKey []byte, txnID TxnID, state TxnState, commitTS hlc.Timestamp, expectedEpoch uint32) (TxnRecord, error) {
	e, err := r.acquireActiveShard(shardID, anchorKey)
	if err != nil {
		return TxnRecord{}, err
	}
	defer e.splitMu.RUnlock()
	return e.store.FinalizeStagingTxnRecord(ctx, anchorKey, txnID, state, commitTS, expectedEpoch)
}

func (r *LocalShardRouter) PushTxnRecord(ctx context.Context, shardID string, pusher *TxnRecord, anchorKey []byte, txnID TxnID, now hlc.Timestamp, ttl time.Duration) (TxnRecord, error) {
	e, err := r.acquireActiveShard(shardID, anchorKey)
	if err != nil {
		return TxnRecord{}, err
	}
	defer e.splitMu.RUnlock()
	return e.store.PushTxnRecord(ctx, pusher, anchorKey, txnID, now, ttl)
}

// resolveIntentBatchExact resolves intents on this shard at the EXACT
// authoritative commitTS chosen by the coordinator / STAGING record so every
// participating shard commits at the identical MVCC timestamp.
func (s *IntentStore) resolveIntentBatchExact(ctx context.Context, txnID TxnID, state TxnState, commitTS hlc.Timestamp, keys [][]byte) error {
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
				state, commitTS = TxnAborted, hlc.Timestamp{}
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

	if state == TxnCommitted {
		if commitTS.IsZero() {
			commitTS = maxProvTS
		}
		if commitTS.IsZero() {
			commitTS = s.clock.Now()
		}
		commitMVCC, cerr := commitTS.ToMVCCUint64()
		if cerr != nil {
			guard.Release()
			return cerr
		}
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
	return nil
}

func computeEncodedIntentUnionSpan(writes []WriteIntent, readKeys [][]byte, readSpans []KeySpan) (start, end []byte) {
	unboundedStart := false
	unboundedEnd := false
	var minStart, maxEnd []byte
	includeStart := func(k []byte) {
		if unboundedStart {
			return
		}
		if len(k) == 0 {
			unboundedStart = true
			minStart = nil
			return
		}
		if minStart == nil || bytes.Compare(k, minStart) < 0 {
			minStart = k
		}
	}
	includeEnd := func(k []byte) {
		if unboundedEnd {
			return
		}
		if len(k) == 0 {
			unboundedEnd = true
			maxEnd = nil
			return
		}
		if maxEnd == nil || bytes.Compare(k, maxEnd) > 0 {
			maxEnd = k
		}
	}
	includePoint := func(k []byte) {
		includeStart(k)
		nxt := make([]byte, len(k)+1)
		copy(nxt, k)
		includeEnd(nxt)
	}
	for i := range writes {
		includePoint(writes[i].Key)
	}
	for _, rk := range readKeys {
		includePoint(rk)
	}
	for _, sp := range readSpans {
		includeStart(sp.Start)
		includeEnd(sp.End)
	}
	if unboundedStart || minStart == nil {
		start = []byte(IntentKeyPrefix)
	} else {
		start = EncodeIntentKey(minStart)
	}
	if unboundedEnd || maxEnd == nil {
		end = prefixUpperBound([]byte(IntentKeyPrefix))
	} else {
		end = EncodeIntentKey(maxEnd)
	}
	return start, end
}

// Keep binary import used cleanly.
var _ = binary.BigEndian

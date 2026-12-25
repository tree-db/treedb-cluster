package gateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"

	"treedb.dev/collections"
	"treedb.dev/protocol/nativewire"

	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/txn"
)

// NativeTxnOp describes one key mutation in a direct NativeTxnHandler.ExecuteBatch
// call (supporting single-range 1-phase fast path and multi-range 1-RTT Parallel Commit).
type NativeTxnOp struct {
	Collection string
	Key        []byte
	Value      []byte
	Delete     bool
}

type nativePreparedTxn struct {
	txnID     txn.TxnID
	anchorKey []byte
	anchorSID string
	commitTS  hlc.Timestamp
	decided   bool
	decision  nativewire.CoordinatorTxnDecision
	byGroup   map[string]*preparedShardInfo
}

// NativeTxnHandler implements nativewire.ClusterMultiShardTxnProvider and
// nativewire.ClusterSubmitter over txn.TxnCoordinator, supporting both
// multi-range wire transactions (BeginTxn/TxnGet/TxnInsert/TxnPut/CommitTxn/AbortTxn
// with TrackReadSet OCC/SSI verification) and direct single-range 1-phase fast
// path / multi-range 1-RTT Parallel Commit ExecuteBatch calls.
type NativeTxnHandler struct {
	coord     *txn.TxnCoordinator
	routes    map[string]string
	fallback  nativewire.ClusterSubmitter
	lsnSeq    atomic.Uint64
	isolation txn.IsolationLevel

	mu          sync.Mutex
	active      map[string]*nativePreparedTxn
	activeOrder []string
}

var (
	_ nativewire.ClusterMultiShardTxnProvider = (*NativeTxnHandler)(nil)
	_ nativewire.ClusterSubmitter             = (*NativeTxnHandler)(nil)
	_ nativewire.ClusterAdmissionProvider     = (*NativeTxnHandler)(nil)
)

// NewNativeTxnHandler creates a nativewire multi-range transaction handler
// wired onto coord and a collection-to-shard route map.
func NewNativeTxnHandler(coord *txn.TxnCoordinator, routes map[string]string) (*NativeTxnHandler, error) {
	if coord == nil {
		return nil, fmt.Errorf("%w: nil TxnCoordinator", txn.ErrInvalidConfig)
	}
	cpRoutes := make(map[string]string, len(routes))
	for k, v := range routes {
		cpRoutes[strings.TrimSpace(k)] = strings.TrimSpace(v)
	}
	return &NativeTxnHandler{
		coord:     coord,
		routes:    cpRoutes,
		isolation: txn.IsolationSerializable,
		active:    make(map[string]*nativePreparedTxn),
	}, nil
}

// SetFallbackSubmitter attaches an optional ClusterSubmitter for non-sharded
// command fallback.
func (h *NativeTxnHandler) SetFallbackSubmitter(sub nativewire.ClusterSubmitter) {
	h.mu.Lock()
	h.fallback = sub
	h.mu.Unlock()
}

func nativeDocKey(groupID, collection string, docID []byte) []byte {
	prefix := "native/" + groupID + "/" + collection + "/"
	out := make([]byte, len(prefix)+len(docID))
	copy(out, prefix)
	copy(out[len(prefix):], docID)
	return out
}

func (h *NativeTxnHandler) resolveGroup(dbName, collection string) (string, error) {
	if dbName != "" {
		if g, ok := h.routes[dbName+"."+collection]; ok && g != "" {
			return g, nil
		}
	}
	if g, ok := h.routes[collection]; ok && g != "" {
		return g, nil
	}
	return h.coord.RPC().RouteKey([]byte("native/" + collection + "/"))
}

// ExecuteBatch runs ops atomically via TxnCoordinator, automatically taking the
// single-range 1-phase fast path (0 TxnRecord, 0 intents, 0 cleanup) when all
// keys route to 1 range and 1-RTT Parallel Commit when ops span >= 2 ranges.
func (h *NativeTxnHandler) ExecuteBatch(ctx context.Context, isolation txn.IsolationLevel, ops []NativeTxnOp) (hlc.Timestamp, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	tx := h.coord.Begin(isolation)
	for _, op := range ops {
		gid, err := h.resolveGroup("", op.Collection)
		if err != nil {
			_ = tx.Abort(ctx)
			return hlc.Timestamp{}, err
		}
		k := nativeDocKey(gid, op.Collection, op.Key)
		if op.Delete {
			if err := tx.Delete(k); err != nil {
				_ = tx.Abort(ctx)
				return hlc.Timestamp{}, err
			}
		} else {
			if err := tx.Put(k, op.Value); err != nil {
				_ = tx.Abort(ctx)
				return hlc.Timestamp{}, err
			}
		}
	}
	if err := tx.Commit(ctx); err != nil {
		_ = tx.Abort(ctx)
		return hlc.Timestamp{}, err
	}
	return tx.CommitTS(), nil
}

func (h *NativeTxnHandler) ClusterAdmissionStatus(ctx context.Context) (nativewire.ClusterAdmissionStatus, error) {
	if ctx != nil && ctx.Err() != nil {
		return nativewire.ClusterAdmissionStatus{}, ctx.Err()
	}
	return nativewire.ClusterLeaderAdmission(), nil
}

func (h *NativeTxnHandler) SubmitCommandEntryV1(ctx context.Context, entry []byte, metadata nativewire.ClusterRequestMetadata) (nativewire.ClusterSubmitResult, error) {
	h.mu.Lock()
	fb := h.fallback
	h.mu.Unlock()
	if fb != nil {
		return fb.SubmitCommandEntryV1(ctx, entry, metadata)
	}
	return nativewire.ClusterSubmitResult{}, errors.New("gateway: direct SubmitCommandEntryV1 requires fallback ClusterSubmitter")
}

// ResolveRouteGroup implements nativewire.ClusterMultiShardTxnProvider.
func (h *NativeTxnHandler) ResolveRouteGroup(ctx context.Context, dbName, collection string) (string, uint64, error) {
	if ctx != nil && ctx.Err() != nil {
		return "", 0, ctx.Err()
	}
	g, err := h.resolveGroup(dbName, collection)
	if err != nil {
		return "", 0, err
	}
	return g, 1, nil
}

// GetShardDocument implements nativewire.ClusterMultiShardTxnProvider.
func (h *NativeTxnHandler) GetShardDocument(ctx context.Context, groupID, collection string, docID []byte) ([]byte, bool, error) {
	tx := h.coord.Begin(txn.IsolationSnapshot)
	defer func() { _ = tx.Abort(ctx) }()
	val, found, err := tx.Get(ctx, nativeDocKey(groupID, collection, docID))
	if err != nil {
		return nil, false, mapMongoTxnErr(err)
	}
	return val, found, nil
}

// PrepareShardTransaction implements nativewire.ClusterMultiShardTxnProvider,
// including ClusterTxnWriteVerifyRead for TrackReadSet SSI validation.
func (h *NativeTxnHandler) PrepareShardTransaction(
	ctx context.Context,
	txnID, groupID string,
	expectedTerm uint64,
	writes []nativewire.ClusterTxnWrite,
) (nativewire.ShardPrepareReceipt, error) {
	if ctx != nil && ctx.Err() != nil {
		return nativewire.ShardPrepareReceipt{}, ctx.Err()
	}
	id := hashExternalTxnID(txnID)
	now := h.coord.Clock().Now()

	readTx := h.coord.Begin(txn.IsolationSnapshot)
	defer func() { _ = readTx.Abort(ctx) }()

	intents := make([]txn.WriteIntent, 0, len(writes))
	keys := make([][]byte, 0, len(writes))
	var shardID string

	for _, w := range writes {
		key := nativeDocKey(groupID, w.Collection, w.DocumentID)
		sid, err := h.coord.RPC().RouteKey(key)
		if err != nil {
			return nativewire.ShardPrepareReceipt{}, err
		}
		if shardID == "" {
			shardID = sid
		}

		if w.HasExpectedPrev || w.Op == nativewire.ClusterTxnWriteInsert || w.Op == nativewire.ClusterTxnWriteVerifyRead {
			cur, found, gerr := readTx.Get(ctx, key)
			if gerr != nil {
				return nativewire.ShardPrepareReceipt{}, mapMongoTxnErr(gerr)
			}
			if w.Op == nativewire.ClusterTxnWriteInsert && found {
				return nativewire.ShardPrepareReceipt{}, collections.ErrDocumentExists
			}
			if w.HasExpectedPrev {
				if found != w.ExpectedPrevFound || (found && !bytes.Equal(cur, w.ExpectedPrevDocument)) {
					return nativewire.ShardPrepareReceipt{}, collections.ErrTxnConflict
				}
			}
			if w.Op == nativewire.ClusterTxnWriteVerifyRead {
				continue
			}
		}

		op := txn.IntentPut
		if w.Op == nativewire.ClusterTxnWriteDelete {
			op = txn.IntentDelete
		}
		intents = append(intents, txn.WriteIntent{
			TxnID:     id,
			AnchorKey: key,
			Epoch:     1,
			Priority:  uint64(now.WallTime),
			Op:        op,
			Key:       key,
			Value:     bytes.Clone(w.Document),
		})
		keys = append(keys, key)
	}

	if len(intents) == 0 {
		lsn := h.lsnSeq.Add(1)
		return nativewire.ShardPrepareReceipt{
			GroupID:     groupID,
			Term:        max(expectedTerm, 1),
			PrepareLSN:  lsn,
			CommitToken: lsn,
		}, nil
	}

	h.mu.Lock()
	st := h.active[txnID]
	if st == nil {
		for len(h.activeOrder) >= maxActiveMultiTxns {
			evict := h.activeOrder[0]
			h.activeOrder = h.activeOrder[1:]
			delete(h.active, evict)
		}
		st = &nativePreparedTxn{
			txnID:     id,
			anchorKey: bytes.Clone(keys[0]),
			anchorSID: shardID,
			byGroup:   make(map[string]*preparedShardInfo),
		}
		h.active[txnID] = st
		h.activeOrder = append(h.activeOrder, txnID)
	}
	anchorKey := bytes.Clone(st.anchorKey)
	iso := h.isolation
	h.mu.Unlock()

	for i := range intents {
		intents[i].AnchorKey = anchorKey
	}

	commitTS := now
	readTS := now
	var stagedTS hlc.Timestamp
	var stageErr error
	for attempt := 0; attempt < 8; attempt++ {
		rec := txn.TxnRecord{
			ID:            id,
			AnchorKey:     anchorKey,
			State:         txn.TxnStaging,
			Isolation:     iso,
			Priority:      uint64(now.WallTime),
			Epoch:         uint32(attempt + 1),
			ReadTS:        readTS,
			CommitTS:      commitTS,
			LastHeartbeat: h.coord.Clock().Now(),
			Participants:  keys,
		}
		stagedTS, stageErr = h.coord.RPC().StageIntentBatch(ctx, shardID, &rec, intents, false)
		if stageErr == nil {
			break
		}
		var bumpErr *txn.CommitTSBumpedError
		if errors.As(stageErr, &bumpErr) {
			commitTS = bumpErr.MinCommitTS
			_, _ = h.coord.Clock().Update(commitTS)
			continue
		}
		return nativewire.ShardPrepareReceipt{}, mapMongoTxnErr(stageErr)
	}
	if stageErr != nil {
		return nativewire.ShardPrepareReceipt{}, mapMongoTxnErr(stageErr)
	}

	h.mu.Lock()
	st = h.active[txnID]
	if st != nil {
		st.byGroup[groupID] = &preparedShardInfo{
			shardID:  shardID,
			keys:     keys,
			commitTS: stagedTS,
		}
		if st.commitTS.Less(stagedTS) {
			st.commitTS = stagedTS
		}
	}
	h.mu.Unlock()

	lsn := h.lsnSeq.Add(1)
	return nativewire.ShardPrepareReceipt{
		GroupID:     groupID,
		Term:        max(expectedTerm, 1),
		PrepareLSN:  lsn,
		CommitToken: lsn,
	}, nil
}

// RecordCoordinatorDecision implements nativewire.ClusterMultiShardTxnProvider.
func (h *NativeTxnHandler) RecordCoordinatorDecision(
	ctx context.Context,
	txnID string,
	decision nativewire.CoordinatorTxnDecision,
	_ []nativewire.ShardParticipant,
) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	h.mu.Lock()
	st := h.active[txnID]
	if st == nil {
		h.mu.Unlock()
		return nil
	}
	if st.decided && st.decision != decision {
		h.mu.Unlock()
		return collections.ErrTxnConflict
	}
	st.decided = true
	st.decision = decision
	if decision == nativewire.DecisionCommit {
		if now := h.coord.Clock().Now(); st.commitTS.Less(now) {
			st.commitTS = now
		}
	}
	id := st.txnID
	anchorKey := bytes.Clone(st.anchorKey)
	anchorSID := st.anchorSID
	commitTS := st.commitTS
	h.mu.Unlock()

	state := txn.TxnAborted
	if decision == nativewire.DecisionCommit {
		state = txn.TxnCommitted
	}
	if anchorSID != "" && len(anchorKey) > 0 {
		rec, err := h.coord.RPC().FinalizeStagingRecord(ctx, anchorSID, anchorKey, id, state, commitTS)
		if err != nil {
			return mapMongoTxnErr(err)
		}
		if rec.State != state {
			return collections.ErrTxnConflict
		}
	}
	return nil
}

// CommitShardTransaction implements nativewire.ClusterMultiShardTxnProvider.
func (h *NativeTxnHandler) CommitShardTransaction(ctx context.Context, txnID, groupID string, _ uint64) error {
	h.mu.Lock()
	st := h.active[txnID]
	if st == nil {
		h.mu.Unlock()
		return nil
	}
	info := st.byGroup[groupID]
	id := st.txnID
	commitTS := st.commitTS
	h.mu.Unlock()

	if info == nil || len(info.keys) == 0 {
		return nil
	}
	if err := h.coord.RPC().ResolveIntentBatch(ctx, info.shardID, id, txn.TxnCommitted, commitTS, info.keys); err != nil {
		return mapMongoTxnErr(err)
	}
	h.mu.Lock()
	if cur := h.active[txnID]; cur != nil {
		delete(cur.byGroup, groupID)
		if len(cur.byGroup) == 0 && cur.decided {
			delete(h.active, txnID)
		}
	}
	h.mu.Unlock()
	return nil
}

// AbortShardTransaction implements nativewire.ClusterMultiShardTxnProvider.
func (h *NativeTxnHandler) AbortShardTransaction(ctx context.Context, txnID, groupID string) error {
	h.mu.Lock()
	st := h.active[txnID]
	if st == nil {
		h.mu.Unlock()
		return nil
	}
	info := st.byGroup[groupID]
	id := st.txnID
	h.mu.Unlock()

	if info == nil || len(info.keys) == 0 {
		return nil
	}
	if err := h.coord.RPC().ResolveIntentBatch(ctx, info.shardID, id, txn.TxnAborted, hlc.Timestamp{}, info.keys); err != nil {
		return err
	}
	h.mu.Lock()
	if cur := h.active[txnID]; cur != nil {
		delete(cur.byGroup, groupID)
		if len(cur.byGroup) == 0 && cur.decided {
			delete(h.active, txnID)
		}
	}
	h.mu.Unlock()
	return nil
}

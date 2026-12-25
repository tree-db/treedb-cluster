package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"treedb.dev/collections"
	mongogateway "treedb.dev/protocol/mongo_gateway"
	"treedb.dev/protocol/nativewire"

	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/txn"
)

const maxActiveMultiTxns = 4096

type preparedShardInfo struct {
	shards   map[string][][]byte // physical shardID -> staged keys on that shard
	commitTS hlc.Timestamp
}

type preparedMultiTxn struct {
	txnID           txn.TxnID
	anchorKey       []byte
	anchorSID       string
	commitTS        hlc.Timestamp
	decided         bool
	decision        mongogateway.CoordinatorTxnDecision
	byGroup         map[string]*preparedShardInfo
	committedGroups map[string]bool
}

// MongoMultiShardTxnAdapter implements mongogateway.ClusterMultiShardTxnProvider,
// mongogateway.ClusterMultiShardQueryProvider, and nativewire.ClusterSubmitter
// backed by txn.TxnCoordinator for multi-shard MongoDB session transactions
// (`lsid`/`txnNumber`/`startTransaction`/`commitTransaction`/`abortTransaction`)
// with automatic `TransientTransactionError` conflict mapping.
type MongoMultiShardTxnAdapter struct {
	coord     *txn.TxnCoordinator
	routes    map[string]string // collection (or db.collection) -> shard/group ID
	fallback  nativewire.ClusterSubmitter
	lsnSeq    atomic.Uint64
	isolation txn.IsolationLevel

	mu             sync.Mutex
	active         map[string]*preparedMultiTxn
	activeOrder    []string
	completed      map[string]bool
	completedOrder []string
}

var (
	_ mongogateway.ClusterMultiShardTxnProvider   = (*MongoMultiShardTxnAdapter)(nil)
	_ mongogateway.ClusterMultiShardQueryProvider = (*MongoMultiShardTxnAdapter)(nil)
	_ nativewire.ClusterSubmitter                 = (*MongoMultiShardTxnAdapter)(nil)
	_ nativewire.ClusterAdmissionProvider         = (*MongoMultiShardTxnAdapter)(nil)
)

// NewMongoMultiShardTxnAdapter constructs a multi-shard MongoDB transaction
// provider backed by coord and a collection-to-shard route map.
func NewMongoMultiShardTxnAdapter(coord *txn.TxnCoordinator, routes map[string]string) (*MongoMultiShardTxnAdapter, error) {
	if coord == nil {
		return nil, fmt.Errorf("%w: nil TxnCoordinator", txn.ErrInvalidConfig)
	}
	cpRoutes := make(map[string]string, len(routes))
	for k, v := range routes {
		cpRoutes[strings.TrimSpace(k)] = strings.TrimSpace(v)
	}
	return &MongoMultiShardTxnAdapter{
		coord:     coord,
		routes:    cpRoutes,
		isolation: txn.IsolationSerializable,
		active:    make(map[string]*preparedMultiTxn),
		completed: make(map[string]bool),
	}, nil
}

// SetIsolation configures the default isolation level (IsolationSerializable or
// IsolationSnapshot for MongoDB "snapshot" readConcern).
func (a *MongoMultiShardTxnAdapter) SetIsolation(iso txn.IsolationLevel) {
	a.mu.Lock()
	a.isolation = iso
	a.mu.Unlock()
}

// SetFallbackSubmitter attaches an optional ClusterSubmitter for non-sharded
// command fallback.
func (a *MongoMultiShardTxnAdapter) SetFallbackSubmitter(sub nativewire.ClusterSubmitter) {
	a.mu.Lock()
	a.fallback = sub
	a.mu.Unlock()
}

func (a *MongoMultiShardTxnAdapter) ClusterAdmissionStatus(ctx context.Context) (nativewire.ClusterAdmissionStatus, error) {
	if ctx != nil && ctx.Err() != nil {
		return nativewire.ClusterAdmissionStatus{}, ctx.Err()
	}
	return nativewire.ClusterLeaderAdmission(), nil
}

func (a *MongoMultiShardTxnAdapter) SubmitCommandEntryV1(ctx context.Context, entry []byte, metadata nativewire.ClusterRequestMetadata) (nativewire.ClusterSubmitResult, error) {
	a.mu.Lock()
	fb := a.fallback
	a.mu.Unlock()
	if fb != nil {
		return fb.SubmitCommandEntryV1(ctx, entry, metadata)
	}
	return nativewire.ClusterSubmitResult{}, errors.New("gateway: direct SubmitCommandEntryV1 requires fallback ClusterSubmitter")
}

func mongoDocKey(groupID, collection string, docID []byte) []byte {
	prefix := "mongo/" + groupID + "/" + collection + "/"
	out := make([]byte, len(prefix)+len(docID))
	copy(out, prefix)
	copy(out[len(prefix):], docID)
	return out
}

func mongoCollectionPrefix(groupID, collection string) []byte {
	return []byte("mongo/" + groupID + "/" + collection + "/")
}

func hashExternalTxnID(external string) txn.TxnID {
	sum := sha256.Sum256([]byte(external))
	var id txn.TxnID
	copy(id[:], sum[:16])
	if id.IsZero() {
		id[15] = 1
	}
	return id
}

// ResolveRouteGroup resolves (dbName, collection) to its owning shard/group ID.
func (a *MongoMultiShardTxnAdapter) ResolveRouteGroup(ctx context.Context, dbName, collection string) (string, uint64, error) {
	if ctx != nil && ctx.Err() != nil {
		return "", 0, ctx.Err()
	}
	if g, ok := a.routes[dbName+"."+collection]; ok && g != "" {
		return g, 1, nil
	}
	if g, ok := a.routes[collection]; ok && g != "" {
		return g, 1, nil
	}
	sid, err := a.coord.RPC().RouteKey([]byte("mongo/" + collection + "/"))
	if err != nil {
		return "", 0, err
	}
	return sid, 1, nil
}

// GetShardDocument reads a committed document from groupID's MVCC store.
func (a *MongoMultiShardTxnAdapter) GetShardDocument(ctx context.Context, groupID, collection string, docID []byte) ([]byte, bool, error) {
	tx := a.coord.Begin(txn.IsolationSnapshot)
	defer func() { _ = tx.Abort(ctx) }()
	val, found, err := tx.Get(ctx, mongoDocKey(groupID, collection, docID))
	if err != nil {
		return nil, false, mapMongoTxnErr(err)
	}
	return val, found, nil
}

// ScanShardDocuments implements mongogateway.ClusterMultiShardQueryProvider to
// serve transactional and routed find/count/aggregate scans over a shard.
func (a *MongoMultiShardTxnAdapter) ScanShardDocuments(ctx context.Context, groupID, collection string, maxDocs int) ([][]byte, bool, error) {
	tx := a.coord.Begin(txn.IsolationSnapshot)
	defer func() { _ = tx.Abort(ctx) }()
	prefix := mongoCollectionPrefix(groupID, collection)
	entries, err := tx.Scan(ctx, prefix, sqlPrefixUpper(prefix))
	if err != nil {
		return nil, false, mapMongoTxnErr(err)
	}
	truncated := false
	if maxDocs > 0 && len(entries) > maxDocs {
		entries = entries[:maxDocs]
		truncated = true
	}
	docs := make([][]byte, len(entries))
	for i, e := range entries {
		docs[i] = e.Value
	}
	return docs, truncated, nil
}

// PrepareShardTransaction validates OCC preconditions and stages provisional
// MVCC WriteIntents on groupID's shard via TxnCoordinator's ShardRPC.
func (a *MongoMultiShardTxnAdapter) PrepareShardTransaction(
	ctx context.Context,
	txnID, groupID string,
	expectedTerm uint64,
	writes []mongogateway.ClusterTxnWrite,
) (mongogateway.ShardPrepareReceipt, error) {
	if ctx != nil && ctx.Err() != nil {
		return mongogateway.ShardPrepareReceipt{}, ctx.Err()
	}
	id := hashExternalTxnID(txnID)
	now := a.coord.Clock().Now()

	// Validate OCC read preconditions & duplicate-key inserts against latest committed MVCC state.
	readTx := a.coord.Begin(txn.IsolationSnapshot)
	defer func() { _ = readTx.Abort(ctx) }()

	type shardStageBatch struct {
		intents []txn.WriteIntent
		keys    [][]byte
	}
	byShard := make(map[string]*shardStageBatch, 2)
	var firstKey []byte
	var firstShardID string

	for _, w := range writes {
		key := mongoDocKey(groupID, w.Collection, w.DocumentID)
		sid, err := a.coord.RPC().RouteKey(key)
		if err != nil {
			return mongogateway.ShardPrepareReceipt{}, err
		}

		if w.HasExpectedPrev || w.Op == mongogateway.ClusterTxnWriteInsert {
			cur, found, gerr := readTx.Get(ctx, key)
			if gerr != nil {
				return mongogateway.ShardPrepareReceipt{}, mapMongoTxnErr(gerr)
			}
			if w.Op == mongogateway.ClusterTxnWriteInsert && found {
				return mongogateway.ShardPrepareReceipt{}, collections.ErrDocumentExists
			}
			if w.HasExpectedPrev {
				if found != w.ExpectedPrevFound || (found && !bytes.Equal(cur, w.ExpectedPrevDocument)) {
					return mongogateway.ShardPrepareReceipt{}, collections.ErrTxnConflict
				}
			}
		}

		op := txn.IntentPut
		if w.Op == mongogateway.ClusterTxnWriteDelete {
			op = txn.IntentDelete
		}
		sb := byShard[sid]
		if sb == nil {
			sb = &shardStageBatch{}
			byShard[sid] = sb
		}
		if len(firstKey) == 0 {
			firstKey = key
			firstShardID = sid
		}
		sb.intents = append(sb.intents, txn.WriteIntent{
			TxnID:     id,
			AnchorKey: key,
			Epoch:     1,
			Priority:  uint64(now.WallTime),
			Op:        op,
			Key:       key,
			Value:     bytes.Clone(w.Document),
		})
		sb.keys = append(sb.keys, key)
	}

	if len(byShard) == 0 {
		a.mu.Lock()
		st := a.ensureActiveLocked(txnID, id, nil, "")
		st.byGroup[groupID] = &preparedShardInfo{}
		a.mu.Unlock()
		lsn := a.lsnSeq.Add(1)
		return mongogateway.ShardPrepareReceipt{
			GroupID:     groupID,
			Term:        max(expectedTerm, 1),
			PrepareLSN:  lsn,
			CommitToken: lsn,
		}, nil
	}

	// Ensure shared anchor key across participants for this txnID.
	a.mu.Lock()
	st := a.ensureActiveLocked(txnID, id, firstKey, firstShardID)
	anchorKey := bytes.Clone(st.anchorKey)
	iso := a.isolation
	a.mu.Unlock()

	sids := make([]string, 0, len(byShard))
	for sid := range byShard {
		sids = append(sids, sid)
	}
	sort.Strings(sids)

	stagedShards := make(map[string][][]byte, len(sids))
	var maxStagedTS hlc.Timestamp
	for _, sid := range sids {
		sb := byShard[sid]
		for i := range sb.intents {
			sb.intents[i].AnchorKey = anchorKey
		}
		commitTS := now
		if commitTS.Less(maxStagedTS) {
			commitTS = maxStagedTS
		}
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
				LastHeartbeat: a.coord.Clock().Now(),
				Participants:  sb.keys,
			}
			stagedTS, stageErr = a.coord.RPC().StageIntentBatch(ctx, sid, &rec, sb.intents, false)
			if stageErr == nil {
				break
			}
			var bumpErr *txn.CommitTSBumpedError
			if errors.As(stageErr, &bumpErr) {
				commitTS = bumpErr.MinCommitTS
				_, _ = a.coord.Clock().Update(commitTS)
				continue
			}
			break
		}
		if stageErr != nil {
			// Best-effort abort any already-staged physical shards for this group.
			for prevSID, prevKeys := range stagedShards {
				_ = a.coord.RPC().ResolveIntentBatch(context.WithoutCancel(ctx), prevSID, id, txn.TxnAborted, hlc.Timestamp{}, prevKeys)
			}
			return mongogateway.ShardPrepareReceipt{}, mapMongoTxnErr(stageErr)
		}
		stagedShards[sid] = sb.keys
		if maxStagedTS.Less(stagedTS) {
			maxStagedTS = stagedTS
		}
	}

	a.mu.Lock()
	st = a.active[txnID]
	if st != nil {
		st.byGroup[groupID] = &preparedShardInfo{
			shards:   stagedShards,
			commitTS: maxStagedTS,
		}
		if st.commitTS.Less(maxStagedTS) {
			st.commitTS = maxStagedTS
		}
	}
	a.mu.Unlock()

	lsn := a.lsnSeq.Add(1)
	return mongogateway.ShardPrepareReceipt{
		GroupID:     groupID,
		Term:        max(expectedTerm, 1),
		PrepareLSN:  lsn,
		CommitToken: lsn,
	}, nil
}

// RecordCoordinatorDecision persists the durable COMMITTED/ABORTED anchor
// TxnRecord for txnID across all prepared participants.
func (a *MongoMultiShardTxnAdapter) RecordCoordinatorDecision(
	ctx context.Context,
	txnID string,
	decision mongogateway.CoordinatorTxnDecision,
	participants []mongogateway.ShardParticipant,
) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	a.mu.Lock()
	st := a.active[txnID]
	if st == nil {
		alreadyDone := a.completed[txnID]
		a.mu.Unlock()
		if decision == mongogateway.DecisionCommit && !alreadyDone && len(participants) > 0 {
			return collections.ErrTxnConflict
		}
		return nil
	}
	if st.decided {
		prev := st.decision
		a.mu.Unlock()
		if prev != decision {
			return collections.ErrTxnConflict
		}
		return nil
	}
	effCommitTS := st.commitTS
	if decision == mongogateway.DecisionCommit {
		if now := a.coord.Clock().Now(); effCommitTS.Less(now) {
			effCommitTS = now
		}
	}
	id := st.txnID
	anchorKey := bytes.Clone(st.anchorKey)
	anchorSID := st.anchorSID
	a.mu.Unlock()

	state := txn.TxnAborted
	if decision == mongogateway.DecisionCommit {
		state = txn.TxnCommitted
	}
	if anchorSID != "" && len(anchorKey) > 0 {
		rec, err := a.coord.RPC().FinalizeStagingRecord(ctx, anchorSID, anchorKey, id, state, effCommitTS, 0)
		if err != nil {
			return mapMongoTxnErr(err)
		}
		if rec.State != state {
			return collections.ErrTxnConflict
		}
		if state == txn.TxnCommitted && !rec.CommitTS.IsZero() {
			effCommitTS = rec.CommitTS
		}
	}

	a.mu.Lock()
	if cur := a.active[txnID]; cur != nil {
		if cur.decided && cur.decision != decision {
			a.mu.Unlock()
			return collections.ErrTxnConflict
		}
		cur.decided = true
		cur.decision = decision
		if decision == mongogateway.DecisionCommit && cur.commitTS.Less(effCommitTS) {
			cur.commitTS = effCommitTS
		}
	}
	a.mu.Unlock()
	return nil
}

// CommitShardTransaction resolves groupID's staged intents into mvcc.Store.
func (a *MongoMultiShardTxnAdapter) CommitShardTransaction(ctx context.Context, txnID, groupID string, _ uint64) error {
	a.mu.Lock()
	st := a.active[txnID]
	if st == nil {
		alreadyDone := a.completed[txnID]
		a.mu.Unlock()
		if alreadyDone {
			return nil
		}
		return collections.ErrTxnConflict
	}
	info, hasGroup := st.byGroup[groupID]
	alreadyCommittedGroup := st.committedGroups[groupID]
	id := st.txnID
	commitTS := st.commitTS
	a.mu.Unlock()

	if !hasGroup {
		if alreadyCommittedGroup {
			return nil
		}
		return collections.ErrTxnConflict
	}
	if info != nil && len(info.shards) > 0 {
		sids := make([]string, 0, len(info.shards))
		for sid := range info.shards {
			sids = append(sids, sid)
		}
		sort.Strings(sids)
		for _, sid := range sids {
			if err := a.coord.RPC().ResolveIntentBatch(ctx, sid, id, txn.TxnCommitted, commitTS, info.shards[sid]); err != nil {
				return mapMongoTxnErr(err)
			}
		}
	}
	a.mu.Lock()
	if cur := a.active[txnID]; cur != nil {
		cur.committedGroups[groupID] = true
		delete(cur.byGroup, groupID)
		if len(cur.byGroup) == 0 && cur.decided {
			delete(a.active, txnID)
			a.recordCompletedLocked(txnID)
		}
	}
	a.mu.Unlock()
	return nil
}

// AbortShardTransaction strips groupID's staged intents cleanly.
func (a *MongoMultiShardTxnAdapter) AbortShardTransaction(ctx context.Context, txnID, groupID string) error {
	a.mu.Lock()
	st := a.active[txnID]
	if st == nil {
		a.mu.Unlock()
		return nil
	}
	info := st.byGroup[groupID]
	id := st.txnID
	a.mu.Unlock()

	if info != nil && len(info.shards) > 0 {
		sids := make([]string, 0, len(info.shards))
		for sid := range info.shards {
			sids = append(sids, sid)
		}
		sort.Strings(sids)
		for _, sid := range sids {
			if err := a.coord.RPC().ResolveIntentBatch(ctx, sid, id, txn.TxnAborted, hlc.Timestamp{}, info.shards[sid]); err != nil {
				return err
			}
		}
	}
	a.mu.Lock()
	if cur := a.active[txnID]; cur != nil {
		delete(cur.byGroup, groupID)
		if len(cur.byGroup) == 0 && cur.decided {
			delete(a.active, txnID)
		}
	}
	a.mu.Unlock()
	return nil
}

func (a *MongoMultiShardTxnAdapter) ensureActiveLocked(txnID string, id txn.TxnID, anchorKey []byte, anchorSID string) *preparedMultiTxn {
	if st := a.active[txnID]; st != nil {
		if len(st.anchorKey) == 0 && len(anchorKey) > 0 {
			st.anchorKey = bytes.Clone(anchorKey)
			st.anchorSID = anchorSID
		}
		return st
	}
	// Prune already-completed IDs from the head of activeOrder before evicting
	// any live transaction so completed txns never cause premature eviction.
	for len(a.activeOrder) > 0 {
		if _, ok := a.active[a.activeOrder[0]]; !ok {
			a.activeOrder = a.activeOrder[1:]
		} else {
			break
		}
	}
	if len(a.activeOrder) > 2*maxActiveMultiTxns {
		compacted := a.activeOrder[:0]
		for _, k := range a.activeOrder {
			if _, ok := a.active[k]; ok {
				compacted = append(compacted, k)
			}
		}
		a.activeOrder = compacted
	}
	for len(a.active) >= maxActiveMultiTxns && len(a.activeOrder) > 0 {
		evict := a.activeOrder[0]
		a.activeOrder = a.activeOrder[1:]
		delete(a.active, evict)
	}
	st := &preparedMultiTxn{
		txnID:           id,
		anchorKey:       bytes.Clone(anchorKey),
		anchorSID:       anchorSID,
		byGroup:         make(map[string]*preparedShardInfo),
		committedGroups: make(map[string]bool),
	}
	a.active[txnID] = st
	a.activeOrder = append(a.activeOrder, txnID)
	return st
}

func (a *MongoMultiShardTxnAdapter) recordCompletedLocked(txnID string) {
	if a.completed[txnID] {
		return
	}
	for len(a.completedOrder) >= maxActiveMultiTxns {
		old := a.completedOrder[0]
		a.completedOrder = a.completedOrder[1:]
		delete(a.completed, old)
	}
	a.completed[txnID] = true
	a.completedOrder = append(a.completedOrder, txnID)
}

func mapMongoTxnErr(err error) error {
	if err == nil {
		return nil
	}
	if txn.IsRetryableConflict(err) || errors.Is(err, txn.ErrIntentPrevented) || errors.Is(err, txn.ErrTxnAborted) {
		return fmt.Errorf("%w: %v", collections.ErrTxnConflict, err)
	}
	return err
}

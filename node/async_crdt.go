package node

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	treedb "treedb.dev"

	"github.com/tree-db/treedb-distributed/asyncmm"
	"github.com/tree-db/treedb-distributed/crdt"
	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

const (
	defaultAsyncCRDTRepairInterval = 30 * time.Second
	asyncCRDTHTTPTimeout           = 5 * time.Second
	defaultMaxRetainedAsyncWAL     = 4096
	asyncCRDTKVPrefix              = "kv/"
	asyncCRDTWALPrefix             = "wal/"
	asyncCRDTWMPrefix              = "wm/"
	asyncCRDTAckPrefix             = "ack/"
	asyncCRDTHeadSeqKey            = "meta/head_seq"
	asyncCRDTScopeKey              = "meta/scope"
)

type asyncCRDTScopeMeta struct {
	Region string                 `json:"region"`
	Table  string                 `json:"table"`
	Policy asyncmm.ConflictPolicy `json:"policy"`
	NodeID uint64                 `json:"node_id"`
}

// AsyncCRDTConfig configures opt-in standalone asynchronous active-active CRDT
// replication on a TreeDB Node. Leave Region empty (the default) to disable
// async CRDTs completely with zero background goroutines or overhead.
type AsyncCRDTConfig struct {
	Region         string            `json:"region,omitempty"`
	Table          string            `json:"table,omitempty"`
	Policy         string            `json:"policy,omitempty"`
	Peers          map[string]string `json:"peers,omitempty"`
	RepairInterval *time.Duration    `json:"repair_interval,omitempty"`
}

// ParseAsyncCRDTPeers parses a comma-separated list of "region=http(s)://host:port"
// peer entries, rejecting empty regions, duplicate conflicting regions, or invalid URLs.
func ParseAsyncCRDTPeers(raw, defaultScheme string) (map[string]string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}
	out := make(map[string]string)
	for _, part := range strings.Split(trimmed, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		eq := strings.IndexByte(part, '=')
		if eq <= 0 || eq == len(part)-1 {
			return nil, fmt.Errorf("%w: invalid async-crdt peer entry %q (want region=http(s)://host:port)", virtuallog.ErrInvalidConfig, part)
		}
		region := strings.TrimSpace(part[:eq])
		rawURL := strings.TrimSpace(part[eq+1:])
		if region == "" || rawURL == "" {
			return nil, fmt.Errorf("%w: invalid async-crdt peer entry %q", virtuallog.ErrInvalidConfig, part)
		}
		normURL, err := normalizeHTTPURLWithDefaultScheme(rawURL, defaultScheme)
		if err != nil || normURL == "" {
			return nil, fmt.Errorf("%w: invalid async-crdt peer URL for region %q: %v", virtuallog.ErrInvalidConfig, region, err)
		}
		if prev, dup := out[region]; dup && prev != normURL {
			return nil, fmt.Errorf("%w: conflicting async-crdt peer URLs for region %q (%q vs %q)", virtuallog.ErrInvalidConfig, region, prev, normURL)
		}
		out[region] = normURL
	}
	return out, nil
}

func normalizeAsyncCRDTConfig(cfg AsyncCRDTConfig, defaultScheme string) (AsyncCRDTConfig, error) {
	out := AsyncCRDTConfig{
		Region: strings.TrimSpace(cfg.Region),
		Table:  strings.TrimSpace(cfg.Table),
		Policy: strings.TrimSpace(cfg.Policy),
	}
	if cfg.RepairInterval != nil {
		d := *cfg.RepairInterval
		out.RepairInterval = &d
	}
	if out.Region == "" {
		if out.Table != "" || out.Policy != "" || len(cfg.Peers) > 0 || out.RepairInterval != nil {
			return AsyncCRDTConfig{}, fmt.Errorf("%w: async_crdt.region (-async-crdt-region) is required when other async_crdt options are set", virtuallog.ErrInvalidConfig)
		}
		return AsyncCRDTConfig{}, nil
	}
	if out.Table == "" {
		out.Table = "default"
	}
	if out.Policy == "" {
		out.Policy = string(asyncmm.ConflictPolicyLWWField)
	}
	parsedPol, err := asyncmm.ParseConflictPolicy(out.Policy)
	if err != nil {
		return AsyncCRDTConfig{}, fmt.Errorf("%w: %v", virtuallog.ErrInvalidConfig, err)
	}
	out.Policy = string(parsedPol)

	if out.RepairInterval == nil {
		d := defaultAsyncCRDTRepairInterval
		out.RepairInterval = &d
	} else if *out.RepairInterval < 0 {
		return AsyncCRDTConfig{}, fmt.Errorf("%w: async_crdt.repair_interval (%s) must be >= 0", virtuallog.ErrInvalidConfig, *out.RepairInterval)
	}

	if len(cfg.Peers) > 0 {
		peersCopy := make(map[string]string, len(cfg.Peers))
		for rawRegion, rawURL := range cfg.Peers {
			region := strings.TrimSpace(rawRegion)
			if region == "" {
				return AsyncCRDTConfig{}, fmt.Errorf("%w: async_crdt peer has empty region name", virtuallog.ErrInvalidConfig)
			}
			if region == out.Region {
				return AsyncCRDTConfig{}, fmt.Errorf("%w: async_crdt peer region %q must not equal local region", virtuallog.ErrInvalidConfig, region)
			}
			normURL, err := normalizeHTTPURLWithDefaultScheme(rawURL, defaultScheme)
			if err != nil || normURL == "" {
				return AsyncCRDTConfig{}, fmt.Errorf("%w: invalid async_crdt peer URL for region %q: %v", virtuallog.ErrInvalidConfig, region, err)
			}
			if prev, dup := peersCopy[region]; dup && prev != normURL {
				return AsyncCRDTConfig{}, fmt.Errorf("%w: conflicting async_crdt peer URLs for region %q", virtuallog.ErrInvalidConfig, region)
			}
			peersCopy[region] = normURL
		}
		out.Peers = peersCopy
	}
	return out, nil
}

// AsyncCRDTWriteRequest is the strict snake_case JSON payload for POST /v1/async-crdt/write.
type AsyncCRDTWriteRequest struct {
	Key        string                     `json:"key,omitempty"`
	KeyB64     string                     `json:"key_b64,omitempty"`
	Value      string                     `json:"value,omitempty"`
	ValueB64   string                     `json:"value_b64,omitempty"`
	Deleted    bool                       `json:"deleted,omitempty"`
	Fields     map[string]json.RawMessage `json:"fields,omitempty"`
	Counters   map[string]int64           `json:"counters,omitempty"`
	SetAdds    map[string][]string        `json:"set_adds,omitempty"`
	SetRemoves map[string][]string        `json:"set_removes,omitempty"`
}

// AsyncCRDTWriteResponse is returned by POST /v1/async-crdt/write.
type AsyncCRDTWriteResponse struct {
	Seq    uint64                 `json:"seq"`
	HLC    hlc.Timestamp          `json:"hlc"`
	Region string                 `json:"region"`
	Table  string                 `json:"table"`
	Policy asyncmm.ConflictPolicy `json:"policy"`
}

// AsyncCRDTReplicateResponse is returned by POST /v1/async-crdt/replicate.
type AsyncCRDTReplicateResponse struct {
	ReceiverRegion string `json:"receiver_region"`
	AckedSeq       uint64 `json:"acked_seq"`
	Applied        int    `json:"applied"`
	Conflicts      int    `json:"conflicts"`
}

// AsyncCRDTKVEntryWire is a lossless base64-encoded CRDT key-value pair exchanged
// over POST /v1/async-crdt/merkle.
type AsyncCRDTKVEntryWire struct {
	KeyB64   string `json:"key_b64"`
	ValueB64 string `json:"value_b64"`
}

// AsyncCRDTMerkleDigestWire is the JSON representation of asyncmm.MerkleDigest.
type AsyncCRDTMerkleDigestWire struct {
	Root         string   `json:"root"`
	Branches     []string `json:"branches"`
	BucketHashes []string `json:"bucket_hashes"`
	BucketCounts []uint64 `json:"bucket_counts"`
	TotalKeys    uint64   `json:"total_keys"`
}

// AsyncCRDTMerkleRequest is the strict snake_case JSON payload for POST /v1/async-crdt/merkle.
type AsyncCRDTMerkleRequest struct {
	Op           string                 `json:"op"`
	Table        string                 `json:"table,omitempty"`
	Policy       asyncmm.ConflictPolicy `json:"policy,omitempty"`
	Buckets      []uint8                `json:"buckets,omitempty"`
	AfterKeyB64  string                 `json:"after_key_b64,omitempty"`
	AfterFragIdx int                    `json:"after_frag_idx,omitempty"`
	Entries      []AsyncCRDTKVEntryWire `json:"entries,omitempty"`
}

// AsyncCRDTMerkleResponse is returned by POST /v1/async-crdt/merkle.
type AsyncCRDTMerkleResponse struct {
	Op            string                     `json:"op"`
	Region        string                     `json:"region,omitempty"`
	Digest        *AsyncCRDTMerkleDigestWire `json:"digest,omitempty"`
	Entries       []AsyncCRDTKVEntryWire     `json:"entries,omitempty"`
	NextCursorB64 string                     `json:"next_cursor_b64,omitempty"`
	NextFragIdx   int                        `json:"next_frag_idx,omitempty"`
	Merged        int                        `json:"merged,omitempty"`
	Conflicts     int                        `json:"conflicts,omitempty"`
}

// AsyncCRDTStatsResponse is returned by GET /v1/async-crdt/stats.
type AsyncCRDTStatsResponse struct {
	asyncmm.ReplicationLagStats
	RepairRoundsTotal uint64 `json:"repair_rounds_total"`
	RepairErrorsTotal uint64 `json:"repair_errors_total"`
}

type nodeAsyncCRDT struct {
	region            string
	table             string
	policy            asyncmm.ConflictPolicy
	nodeID            uint64
	peers             map[string]string
	peerNames         []string
	repairInterval    time.Duration
	client            *http.Client
	maxBodyBytes      int64
	maxSingleRawBytes int64
	disableWALSync    bool
	clock             *hlc.Clock
	db                *treedb.DB
	shipper           *asyncmm.PeerReplicationShipper

	dbMu              sync.Mutex
	peerAckedSeq      map[string]uint64
	peerAppliedWM     map[string]uint64
	lastDBPrunedSeq   uint64
	writeMu           sync.Mutex
	repairRoundsTotal atomic.Uint64
	repairErrorsTotal atomic.Uint64
}

func computeSafeAsyncWireRawBytes(maxBodyBytes int64) int64 {
	if maxBodyBytes <= 0 {
		maxBodyBytes = defaultMaxBodyBytes
	}
	// Base64 expands payloads by 4/3 plus JSON envelope overhead. Keep raw
	// payload bytes <= 40% of maxBodyBytes (with >= 4 KiB floor when maxBodyBytes
	// allows) so serialized replication and Merkle apply requests never hit 413.
	raw := (maxBodyBytes * 2) / 5
	if maxBodyBytes > 4096 && raw > maxBodyBytes-4096 {
		raw = maxBodyBytes - 4096
	}
	if raw < 1024 {
		raw = max(int64(256), maxBodyBytes/2)
	}
	return raw
}

func newNodeAsyncCRDT(cfg AsyncCRDTConfig, nodeID uint64, dataDir string, disableWALSync bool, clk *hlc.Clock, client *http.Client, maxBodyBytes int64) (*nodeAsyncCRDT, error) {
	if cfg.Region == "" {
		return nil, nil
	}
	pol, err := asyncmm.ParseConflictPolicy(cfg.Policy)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", virtuallog.ErrInvalidConfig, err)
	}
	peersCopy := make(map[string]string, len(cfg.Peers))
	peerNames := make([]string, 0, len(cfg.Peers))
	for r, u := range cfg.Peers {
		peersCopy[r] = u
		peerNames = append(peerNames, r)
	}
	sort.Strings(peerNames)

	interval := defaultAsyncCRDTRepairInterval
	if cfg.RepairInterval != nil {
		interval = *cfg.RepairInterval
	}

	if maxBodyBytes <= 0 {
		maxBodyBytes = defaultMaxBodyBytes
	}
	safeRaw := computeSafeAsyncWireRawBytes(maxBodyBytes)

	storeDir := filepath.Join(dataDir, "async_crdt")
	if err := os.MkdirAll(storeDir, 0o755); err != nil {
		return nil, fmt.Errorf("node: mkdir async_crdt dir %q: %w", storeDir, err)
	}
	opts := treedb.OptionsFor(treedb.ProfileDurable, storeDir)
	opts.MemtableMode = "cow_btree"
	if disableWALSync {
		opts.Durability = treedb.DurabilityWALOnRelaxed
	}
	db, err := treedb.Open(opts)
	if err != nil {
		return nil, fmt.Errorf("node: open async_crdt db %q: %w", storeDir, err)
	}

	rt := &nodeAsyncCRDT{
		region:            cfg.Region,
		table:             cfg.Table,
		policy:            pol,
		nodeID:            nodeID,
		peers:             peersCopy,
		peerNames:         peerNames,
		repairInterval:    interval,
		client:            client,
		maxBodyBytes:      maxBodyBytes,
		maxSingleRawBytes: safeRaw,
		disableWALSync:    disableWALSync,
		clock:             clk,
		db:                db,
		peerAckedSeq:      make(map[string]uint64, len(peerNames)),
		peerAppliedWM:     make(map[string]uint64),
	}

	maxBatchBytes := int(min(int64(256<<10), safeRaw))
	if maxBatchBytes <= 0 {
		maxBatchBytes = 1024
	}
	shipper, err := asyncmm.NewPeerReplicationShipper(asyncmm.ShipperConfig{
		Table:         cfg.Table,
		LocalRegion:   cfg.Region,
		LocalNodeID:   nodeID,
		Policy:        pol,
		Peers:         peerNames,
		Transport:     &httpAsyncCRDTTransport{rt: rt},
		Clock:         clk,
		CommitHook:    rt.commitDurableEnvelope,
		WALCommitHook: rt.persistLocalMutation,
		MaxBatchBytes: maxBatchBytes,
	})
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("%w: init async crdt shipper: %v", virtuallog.ErrInvalidConfig, err)
	}
	rt.shipper = shipper

	if err := rt.restoreFromDB(); err != nil {
		_ = shipper.Close()
		_ = db.Close()
		return nil, fmt.Errorf("node: restore async_crdt state: %w", err)
	}
	return rt, nil
}

func (rt *nodeAsyncCRDT) putDB(key, val []byte) error {
	if rt.disableWALSync {
		return rt.db.Set(key, val)
	}
	return rt.db.SetSync(key, val)
}

func (rt *nodeAsyncCRDT) deleteDB(key []byte) error {
	if rt.disableWALSync {
		return rt.db.Delete(key)
	}
	return rt.db.DeleteSync(key)
}

func (rt *nodeAsyncCRDT) commitDurableEnvelope(ctx context.Context, env asyncmm.IdempotentMergeEnvelope) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	dbKey := append([]byte(asyncCRDTKVPrefix), env.Key...)
	rt.dbMu.Lock()
	defer rt.dbMu.Unlock()
	if rt.db == nil {
		return asyncmm.ErrClosed
	}

	var existing []byte
	if got, err := rt.db.GetAppend(dbKey, nil); err == nil {
		existing = got
	} else if !errors.Is(err, treedb.ErrKeyNotFound) {
		return fmt.Errorf("async crdt durable read: %w", err)
	}
	merged, changed, _, err := asyncmm.MergeEncoded(rt.policy, existing, env.Value, nil)
	if err != nil {
		return err
	}
	if !changed && existing != nil {
		return nil
	}
	if err := rt.putDB(dbKey, merged); err != nil {
		return fmt.Errorf("async crdt durable write: %w", err)
	}
	return nil
}

func (rt *nodeAsyncCRDT) persistLocalMutation(ctx context.Context, mut asyncmm.Mutation) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	rawMut, err := json.Marshal(mut)
	if err != nil {
		return err
	}
	var seqBuf [8]byte
	binary.BigEndian.PutUint64(seqBuf[:], mut.Seq)
	walKey := []byte(fmt.Sprintf("%s%020d", asyncCRDTWALPrefix, mut.Seq))

	rt.dbMu.Lock()
	defer rt.dbMu.Unlock()
	if rt.db == nil {
		return asyncmm.ErrClosed
	}
	if len(rt.peerNames) > 0 && mut.Seq > rt.lastDBPrunedSeq {
		if err := rt.putDB(walKey, rawMut); err != nil {
			return fmt.Errorf("async crdt persist wal seq %d: %w", mut.Seq, err)
		}
	}
	if err := rt.putDB([]byte(asyncCRDTHeadSeqKey), seqBuf[:]); err != nil {
		return fmt.Errorf("async crdt persist head_seq %d: %w", mut.Seq, err)
	}
	return nil
}

func (rt *nodeAsyncCRDT) persistWatermark(prefix, region string, seq uint64) error {
	if region == "" || seq == 0 {
		return nil
	}
	rt.dbMu.Lock()
	defer rt.dbMu.Unlock()
	if rt.db == nil {
		return asyncmm.ErrClosed
	}
	switch prefix {
	case asyncCRDTAckPrefix:
		if seq <= rt.peerAckedSeq[region] {
			return nil
		}
	case asyncCRDTWMPrefix:
		if seq <= rt.peerAppliedWM[region] {
			return nil
		}
	}
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], seq)
	if err := rt.putDB([]byte(prefix+region), buf[:]); err != nil {
		return fmt.Errorf("async crdt persist %s%s=%d: %w", prefix, region, seq, err)
	}
	switch prefix {
	case asyncCRDTAckPrefix:
		rt.peerAckedSeq[region] = seq
	case asyncCRDTWMPrefix:
		rt.peerAppliedWM[region] = seq
	}
	return nil
}

func (rt *nodeAsyncCRDT) pruneOutboundWAL(upToSeq uint64) {
	if upToSeq == 0 {
		return
	}
	rt.shipper.PruneLocalWAL(upToSeq)
	start := []byte(asyncCRDTWALPrefix)
	end := []byte(fmt.Sprintf("%s%020d", asyncCRDTWALPrefix, upToSeq+1))
	rt.dbMu.Lock()
	defer rt.dbMu.Unlock()
	if rt.db == nil || upToSeq <= rt.lastDBPrunedSeq {
		return
	}
	rt.lastDBPrunedSeq = upToSeq
	it, err := rt.db.Iterator(start, end)
	if err != nil {
		return
	}
	var keys [][]byte
	for ; it.Valid(); it.Next() {
		keys = append(keys, append([]byte(nil), it.Key()...))
	}
	_ = it.Close()
	for _, k := range keys {
		_ = rt.deleteDB(k)
	}
}

func (rt *nodeAsyncCRDT) maybePruneAckedWAL() {
	if rt == nil || rt.shipper == nil {
		return
	}
	st := rt.shipper.LagStats()
	if st.LocalHeadSeq == 0 {
		return
	}
	if len(rt.peerNames) == 0 {
		rt.pruneOutboundWAL(st.LocalHeadSeq)
		return
	}
	var minAcked uint64
	first := true
	rt.dbMu.Lock()
	for _, p := range rt.peerNames {
		ack := st.Peers[p].LastAckedSeq
		if tracked := rt.peerAckedSeq[p]; tracked > ack {
			ack = tracked
		}
		if first || ack < minAcked {
			minAcked = ack
			first = false
		}
	}
	rt.dbMu.Unlock()
	pruneTo := minAcked
	if st.LocalHeadSeq > defaultMaxRetainedAsyncWAL {
		capFloor := st.LocalHeadSeq - defaultMaxRetainedAsyncWAL
		if capFloor > pruneTo {
			pruneTo = capFloor
		}
	}
	if pruneTo > 0 {
		rt.pruneOutboundWAL(pruneTo)
	}
}

func prefixUpperBound(prefix string) []byte {
	b := []byte(prefix)
	for i := len(b) - 1; i >= 0; i-- {
		if b[i] < 0xff {
			b[i]++
			return b[:i+1]
		}
	}
	return nil
}

func (rt *nodeAsyncCRDT) restoreFromDB() error {
	if rt.db == nil {
		return nil
	}
	rt.dbMu.Lock()
	defer rt.dbMu.Unlock()

	wantScope := asyncCRDTScopeMeta{
		Region: rt.region,
		Table:  rt.table,
		Policy: rt.policy,
		NodeID: rt.nodeID,
	}
	if rawScope, err := rt.db.GetAppend([]byte(asyncCRDTScopeKey), nil); err == nil {
		var saved asyncCRDTScopeMeta
		if uerr := json.Unmarshal(rawScope, &saved); uerr != nil {
			return fmt.Errorf("decode async_crdt scope metadata: %w", uerr)
		}
		if saved != wantScope {
			return fmt.Errorf("%w: persisted async_crdt store belongs to %+v, cannot open as %+v", virtuallog.ErrInvalidConfig, saved, wantScope)
		}
	} else if errors.Is(err, treedb.ErrKeyNotFound) {
		raw, merr := json.Marshal(wantScope)
		if merr != nil {
			return merr
		}
		if perr := rt.putDB([]byte(asyncCRDTScopeKey), raw); perr != nil {
			return fmt.Errorf("persist async_crdt scope metadata: %w", perr)
		}
	} else {
		return err
	}

	var entries []asyncmm.KVEntry
	it, err := rt.db.Iterator([]byte(asyncCRDTKVPrefix), prefixUpperBound(asyncCRDTKVPrefix))
	if err != nil {
		return err
	}
	for ; it.Valid(); it.Next() {
		k := strings.TrimPrefix(string(it.Key()), asyncCRDTKVPrefix)
		entries = append(entries, asyncmm.KVEntry{
			Key:   []byte(k),
			Value: append([]byte(nil), it.Value()...),
		})
	}
	if err := it.Error(); err != nil {
		_ = it.Close()
		return err
	}
	_ = it.Close()

	var headSeq uint64
	if rawSeq, err := rt.db.GetAppend([]byte(asyncCRDTHeadSeqKey), nil); err == nil && len(rawSeq) == 8 {
		headSeq = binary.BigEndian.Uint64(rawSeq)
	} else if err != nil && !errors.Is(err, treedb.ErrKeyNotFound) {
		return err
	}

	var wal []asyncmm.Mutation
	wit, err := rt.db.Iterator([]byte(asyncCRDTWALPrefix), prefixUpperBound(asyncCRDTWALPrefix))
	if err != nil {
		return err
	}
	for ; wit.Valid(); wit.Next() {
		var m asyncmm.Mutation
		if uerr := json.Unmarshal(wit.Value(), &m); uerr != nil {
			_ = wit.Close()
			return fmt.Errorf("decode async_crdt wal entry %q: %w", string(wit.Key()), uerr)
		}
		wal = append(wal, m)
	}
	if err := wit.Error(); err != nil {
		_ = wit.Close()
		return err
	}
	_ = wit.Close()

	readSeqMap := func(pfx string) (map[string]uint64, error) {
		out := make(map[string]uint64)
		mit, err := rt.db.Iterator([]byte(pfx), prefixUpperBound(pfx))
		if err != nil {
			return nil, err
		}
		for ; mit.Valid(); mit.Next() {
			if len(mit.Value()) == 8 {
				reg := strings.TrimPrefix(string(mit.Key()), pfx)
				out[reg] = binary.BigEndian.Uint64(mit.Value())
			}
		}
		if err := mit.Error(); err != nil {
			_ = mit.Close()
			return nil, err
		}
		_ = mit.Close()
		return out, nil
	}

	peerWM, err := readSeqMap(asyncCRDTWMPrefix)
	if err != nil {
		return err
	}
	peerAck, err := readSeqMap(asyncCRDTAckPrefix)
	if err != nil {
		return err
	}
	for r, seq := range peerWM {
		rt.peerAppliedWM[r] = seq
	}
	for p, seq := range peerAck {
		rt.peerAckedSeq[p] = seq
	}

	return rt.shipper.RestoreDurableState(entries, headSeq, wal, peerWM, peerAck)
}

func (rt *nodeAsyncCRDT) Close() error {
	if rt == nil {
		return nil
	}
	var firstErr error
	if rt.shipper != nil {
		if err := rt.shipper.Close(); err != nil {
			firstErr = err
		}
	}
	rt.dbMu.Lock()
	if rt.db != nil {
		if err := rt.db.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		rt.db = nil
	}
	rt.dbMu.Unlock()
	return firstErr
}

type httpAsyncCRDTTransport struct {
	rt *nodeAsyncCRDT
}

func (t *httpAsyncCRDTTransport) SendBatch(ctx context.Context, peerRegion string, batch asyncmm.ReplicationBatch) (asyncmm.BatchAck, error) {
	peerURL, ok := t.rt.peers[peerRegion]
	if !ok {
		return asyncmm.BatchAck{}, fmt.Errorf("%w: unknown async crdt peer %q", asyncmm.ErrInvalidConfig, peerRegion)
	}
	reqCtx, cancel := context.WithTimeout(ctx, asyncCRDTHTTPTimeout)
	defer cancel()

	var resp AsyncCRDTReplicateResponse
	if err := t.rt.postJSON(reqCtx, peerURL+"/v1/async-crdt/replicate", batch, &resp); err != nil {
		return asyncmm.BatchAck{}, err
	}
	if gotRegion := strings.TrimSpace(resp.ReceiverRegion); gotRegion != peerRegion {
		return asyncmm.BatchAck{}, fmt.Errorf("async crdt peer %q returned mismatched receiver_region %q", peerRegion, resp.ReceiverRegion)
	}
	ackedSeq := min(batch.MaxSeq, resp.AckedSeq)
	if err := t.rt.persistWatermark(asyncCRDTAckPrefix, peerRegion, ackedSeq); err != nil {
		return asyncmm.BatchAck{}, err
	}
	t.rt.maybePruneAckedWAL()
	return asyncmm.BatchAck{
		ReceiverRegion: resp.ReceiverRegion,
		AppliedMaxSeq:  ackedSeq,
		MergedCount:    resp.Applied,
		ConflictsCount: resp.Conflicts,
		AppliedAt:      time.Now().UTC(),
	}, nil
}

func (rt *nodeAsyncCRDT) postJSON(ctx context.Context, url string, reqBody any, respOut any) error {
	rawReq, err := json.Marshal(reqBody)
	if err != nil {
		return fmt.Errorf("async crdt marshal request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(rawReq))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := rt.client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()

	maxResp := rt.maxBodyBytes
	if maxResp <= 0 {
		maxResp = defaultMaxBodyBytes
	}
	// Fixed 256-bucket Merkle digest JSON is ~11 KiB; floor response cap at
	// 64 KiB so small configured MaxBodyBytes (e.g. 8 KiB) never block digests.
	if maxResp < 64<<10 {
		maxResp = 64 << 10
	}
	rawResp, err := io.ReadAll(io.LimitReader(resp.Body, maxResp+1))
	if err != nil {
		return err
	}
	if int64(len(rawResp)) > maxResp {
		return fmt.Errorf("async crdt response from %s exceeded %d bytes", url, maxResp)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("async crdt peer %s returned HTTP %d: %s", url, resp.StatusCode, strings.TrimSpace(string(rawResp)))
	}
	if respOut != nil {
		if err := json.Unmarshal(rawResp, respOut); err != nil {
			return fmt.Errorf("async crdt decode response from %s: %w", url, err)
		}
	}
	return nil
}

// httpMerklePeerAdapter implements asyncmm.MerklePeer over HTTP with strict
// fail-closed error latching so a mid-round HTTP/decode error can NEVER cause
// false convergence or partial/corrupt sync marking.
type httpMerklePeerAdapter struct {
	rt         *nodeAsyncCRDT
	ctx        context.Context
	peerRegion string
	peerURL    string
	digest     asyncmm.MerkleDigest

	errMu sync.Mutex
	err   error
}

func (a *httpMerklePeerAdapter) setErr(err error) {
	if err == nil {
		return
	}
	a.errMu.Lock()
	if a.err == nil {
		a.err = err
	}
	a.errMu.Unlock()
}

func (a *httpMerklePeerAdapter) Err() error {
	a.errMu.Lock()
	defer a.errMu.Unlock()
	return a.err
}

func (a *httpMerklePeerAdapter) RegionID() string { return a.peerRegion }

func (a *httpMerklePeerAdapter) MerkleDigest() asyncmm.MerkleDigest { return a.digest }

func (a *httpMerklePeerAdapter) BucketEntries(buckets []uint8) []asyncmm.KVEntry {
	if a.Err() != nil || len(buckets) == 0 {
		return nil
	}
	const chunkSize = 16
	var all []asyncmm.KVEntry
	fetchBucketChunkPaged := func(chunk []uint8) ([]asyncmm.KVEntry, error) {
		var (
			collected   []asyncmm.KVEntry
			cursorB64   string
			cursorKey   []byte
			cursorFrag  int
			hasCursor   bool
		)
		for {
			reqCtx, cancel := context.WithTimeout(a.ctx, asyncCRDTHTTPTimeout)
			var resp AsyncCRDTMerkleResponse
			err := a.rt.postJSON(reqCtx, a.peerURL+"/v1/async-crdt/merkle", AsyncCRDTMerkleRequest{
				Op:           "buckets",
				Table:        a.rt.table,
				Policy:       a.rt.policy,
				Buckets:      chunk,
				AfterKeyB64:  cursorB64,
				AfterFragIdx: cursorFrag,
			}, &resp)
			cancel()
			if err != nil {
				return nil, err
			}
			if got := strings.TrimSpace(resp.Region); got != a.peerRegion {
				return nil, fmt.Errorf("async crdt merkle buckets peer %q returned mismatched region %q", a.peerRegion, resp.Region)
			}
			page, err := decodeMerkleEntriesWire(resp.Entries)
			if err != nil {
				return nil, err
			}
			collected = append(collected, page...)
			if resp.NextCursorB64 == "" {
				return collected, nil
			}
			nextKey, derr := base64.StdEncoding.DecodeString(resp.NextCursorB64)
			if derr != nil {
				return nil, fmt.Errorf("async crdt merkle invalid next_cursor_b64: %w", derr)
			}
			if hasCursor {
				cmp := bytes.Compare(nextKey, cursorKey)
				if cmp < 0 || (cmp == 0 && resp.NextFragIdx <= cursorFrag) {
					return nil, errors.New("async crdt merkle bucket pagination failed strict forward progress check")
				}
			}
			cursorB64 = resp.NextCursorB64
			cursorKey = nextKey
			cursorFrag = resp.NextFragIdx
			hasCursor = true
		}
	}

	for i := 0; i < len(buckets); i += chunkSize {
		end := min(i+chunkSize, len(buckets))
		chunk := buckets[i:end]
		entries, err := fetchBucketChunkPaged(chunk)
		if err != nil {
			a.setErr(err)
			return nil
		}
		all = append(all, entries...)
	}
	return all
}

// expandRepairEntriesForWire splits any enlarged LWW_FIELD or CRDT entry
// (e.g. merged across disjoint fields/counters/sets from multiple independent
// regions) into smaller join-semilattice fragments that each fit within maxChunkRaw.
func expandRepairEntriesForWire(policy asyncmm.ConflictPolicy, entries []asyncmm.KVEntry, maxChunkRaw int64) ([]asyncmm.KVEntry, error) {
	out := make([]asyncmm.KVEntry, 0, len(entries))
	splitFieldLWW := func(key []byte, env crdt.FieldLWWEnvelope, wrap func(crdt.FieldLWWEnvelope) []byte) error {
		if len(env.Fields) <= 1 {
			enc := wrap(env)
			if int64(len(key)+len(enc)+64) > maxChunkRaw {
				return fmt.Errorf("async crdt merkle repair field fragment exceeds wire budget (%d > %d raw bytes)", len(key)+len(enc)+64, maxChunkRaw)
			}
			out = append(out, asyncmm.KVEntry{Key: key, Value: enc})
			return nil
		}
		var cur []crdt.FieldEntry
		flushCur := func(includeRowStamps bool) error {
			if len(cur) == 0 && !includeRowStamps {
				return nil
			}
			frag := crdt.FieldLWWEnvelope{Fields: cur}
			if includeRowStamps {
				frag.RowAliveStamp = env.RowAliveStamp
				frag.RowDeleteStamp = env.RowDeleteStamp
			}
			enc := wrap(frag)
			if int64(len(key)+len(enc)+64) > maxChunkRaw {
				return fmt.Errorf("async crdt merkle repair field fragment exceeds wire budget (%d > %d raw bytes)", len(key)+len(enc)+64, maxChunkRaw)
			}
			out = append(out, asyncmm.KVEntry{Key: key, Value: enc})
			cur = nil
			return nil
		}
		firstFrag := true
		for _, fe := range env.Fields {
			cur = append(cur, fe)
			testFrag := crdt.FieldLWWEnvelope{Fields: cur}
			if firstFrag {
				testFrag.RowAliveStamp = env.RowAliveStamp
				testFrag.RowDeleteStamp = env.RowDeleteStamp
			}
			if int64(len(key)+len(wrap(testFrag))+64) > maxChunkRaw && len(cur) > 1 {
				cur = cur[:len(cur)-1]
				if err := flushCur(firstFrag); err != nil {
					return err
				}
				firstFrag = false
				cur = []crdt.FieldEntry{fe}
			}
		}
		return flushCur(firstFrag)
	}

	for _, ent := range entries {
		if int64(len(ent.Key)+len(ent.Value)+64) <= maxChunkRaw {
			out = append(out, ent)
			continue
		}
		switch policy {
		case asyncmm.ConflictPolicyLWWField:
			env, err := crdt.DecodeFieldLWW(ent.Value)
			if err != nil {
				return nil, fmt.Errorf("async crdt merkle repair decode LWW_FIELD: %w", err)
			}
			if err := splitFieldLWW(ent.Key, env, crdt.EncodeFieldLWW); err != nil {
				return nil, err
			}
		case asyncmm.ConflictPolicyCRDT:
			comp, err := asyncmm.DecodeCompositeCRDT(ent.Value)
			if err != nil {
				return nil, fmt.Errorf("async crdt merkle repair decode CRDT: %w", err)
			}
			if len(comp.Fields.Fields) > 0 || !comp.Fields.RowAliveStamp.IsZero() || !comp.Fields.RowDeleteStamp.IsZero() {
				if err := splitFieldLWW(ent.Key, comp.Fields, func(f crdt.FieldLWWEnvelope) []byte {
					return asyncmm.EncodeCompositeCRDT(asyncmm.CompositeCRDT{Fields: f})
				}); err != nil {
					return nil, err
				}
			}
			if len(comp.Counters) > 0 {
				names := make([]string, 0, len(comp.Counters))
				for k := range comp.Counters {
					names = append(names, k)
				}
				sort.Strings(names)
				for _, name := range names {
					enc := asyncmm.EncodeCompositeCRDT(asyncmm.CompositeCRDT{Counters: map[string]crdt.PNCounter{name: comp.Counters[name]}})
					if int64(len(ent.Key)+len(enc)+64) > maxChunkRaw {
						return nil, fmt.Errorf("async crdt merkle repair counter %q exceeds wire budget (%d > %d raw bytes)", name, len(ent.Key)+len(enc)+64, maxChunkRaw)
					}
					out = append(out, asyncmm.KVEntry{Key: ent.Key, Value: enc})
				}
			}
			if len(comp.Sets) > 0 {
				names := make([]string, 0, len(comp.Sets))
				for k := range comp.Sets {
					names = append(names, k)
				}
				sort.Strings(names)
				for _, name := range names {
					enc := asyncmm.EncodeCompositeCRDT(asyncmm.CompositeCRDT{Sets: map[string]crdt.ORSet{name: comp.Sets[name]}})
					if int64(len(ent.Key)+len(enc)+64) > maxChunkRaw {
						return nil, fmt.Errorf("async crdt merkle repair set %q exceeds wire budget (%d > %d raw bytes)", name, len(ent.Key)+len(enc)+64, maxChunkRaw)
					}
					out = append(out, asyncmm.KVEntry{Key: ent.Key, Value: enc})
				}
			}
		default:
			return nil, fmt.Errorf("async crdt merkle repair entry exceeds wire budget (%d > %d raw bytes)", len(ent.Key)+len(ent.Value)+64, maxChunkRaw)
		}
	}
	return out, nil
}

func (a *httpMerklePeerAdapter) ApplyMerkleRepairEntries(ctx context.Context, entries []asyncmm.KVEntry) (int, int, error) {
	if err := a.Err(); err != nil {
		return 0, 0, err
	}
	if len(entries) == 0 {
		return 0, 0, nil
	}
	maxChunkRaw := a.rt.maxSingleRawBytes
	if maxChunkRaw <= 0 {
		maxChunkRaw = computeSafeAsyncWireRawBytes(a.rt.maxBodyBytes)
	}
	wireEntries, err := expandRepairEntriesForWire(a.rt.policy, entries, maxChunkRaw)
	if err != nil {
		a.setErr(err)
		return 0, 0, err
	}

	var totalMerged, totalConflicts int
	for i := 0; i < len(wireEntries); {
		var chunkBytes int64
		j := i
		for j < len(wireEntries) {
			entryRaw := int64(len(wireEntries[j].Key) + len(wireEntries[j].Value) + 64)
			if j == i && entryRaw > maxChunkRaw {
				err := fmt.Errorf("async crdt merkle repair entry exceeds wire budget (%d > %d raw bytes)", entryRaw, maxChunkRaw)
				a.setErr(err)
				return totalMerged, totalConflicts, err
			}
			if j > i && chunkBytes+entryRaw > maxChunkRaw {
				break
			}
			chunkBytes += entryRaw
			j++
		}
		reqCtx, cancel := context.WithTimeout(ctx, asyncCRDTHTTPTimeout)
		var resp AsyncCRDTMerkleResponse
		err := a.rt.postJSON(reqCtx, a.peerURL+"/v1/async-crdt/merkle", AsyncCRDTMerkleRequest{
			Op:      "apply",
			Table:   a.rt.table,
			Policy:  a.rt.policy,
			Entries: encodeMerkleEntriesWire(wireEntries[i:j]),
		}, &resp)
		cancel()
		if err != nil {
			a.setErr(err)
			return totalMerged, totalConflicts, err
		}
		if got := strings.TrimSpace(resp.Region); got != a.peerRegion {
			err := fmt.Errorf("async crdt merkle apply peer %q returned mismatched region %q", a.peerRegion, resp.Region)
			a.setErr(err)
			return totalMerged, totalConflicts, err
		}
		totalMerged += resp.Merged
		totalConflicts += resp.Conflicts
		i = j
	}
	return totalMerged, totalConflicts, nil
}

// failClosedLocalMerklePeer wraps the local shipper so that if the remote
// httpMerklePeerAdapter latched an error during BucketEntries, local
// ApplyMerkleRepairEntries immediately aborts without incrementing
// merkleSyncsTotal or calling MarkPeerSynced.
type failClosedLocalMerklePeer struct {
	local         *asyncmm.PeerReplicationShipper
	remote        *httpMerklePeerAdapter
	preRepairHead uint64
}

func (p *failClosedLocalMerklePeer) RegionID() string { return p.local.RegionID() }
func (p *failClosedLocalMerklePeer) MerkleDigest() asyncmm.MerkleDigest {
	return p.local.MerkleDigest()
}
func (p *failClosedLocalMerklePeer) BucketEntries(buckets []uint8) []asyncmm.KVEntry {
	if p.remote.Err() != nil {
		return nil
	}
	return p.local.BucketEntries(buckets)
}
func (p *failClosedLocalMerklePeer) ApplyMerkleRepairEntries(ctx context.Context, entries []asyncmm.KVEntry) (int, int, error) {
	if err := p.remote.Err(); err != nil {
		return 0, 0, err
	}
	return p.local.ApplyMerkleRepairEntries(ctx, entries)
}
func (p *failClosedLocalMerklePeer) MarkPeerSynced(peerRegion string) {
	if p.remote.Err() == nil {
		p.local.MarkPeerSyncedUpTo(peerRegion, p.preRepairHead)
	}
}

func (rt *nodeAsyncCRDT) fetchRemoteMerkleDigest(ctx context.Context, peerRegion, peerURL string) (asyncmm.MerkleDigest, error) {
	reqCtx, cancel := context.WithTimeout(ctx, asyncCRDTHTTPTimeout)
	defer cancel()

	var resp AsyncCRDTMerkleResponse
	if err := rt.postJSON(reqCtx, peerURL+"/v1/async-crdt/merkle", AsyncCRDTMerkleRequest{
		Op:     "digest",
		Table:  rt.table,
		Policy: rt.policy,
	}, &resp); err != nil {
		return asyncmm.MerkleDigest{}, err
	}
	if got := strings.TrimSpace(resp.Region); got != peerRegion {
		return asyncmm.MerkleDigest{}, fmt.Errorf("async crdt merkle digest peer %q returned mismatched region %q", peerRegion, resp.Region)
	}
	if resp.Digest == nil {
		return asyncmm.MerkleDigest{}, errors.New("async crdt merkle digest response missing digest payload")
	}
	return decodeMerkleDigestWire(resp.Digest)
}

func (rt *nodeAsyncCRDT) repairPeerOnce(ctx context.Context, peerRegion string) (asyncmm.MerkleRepairResult, error) {
	peerURL, ok := rt.peers[peerRegion]
	if !ok {
		return asyncmm.MerkleRepairResult{}, fmt.Errorf("%w: unknown async crdt peer %q", asyncmm.ErrInvalidConfig, peerRegion)
	}
	rt.repairRoundsTotal.Add(1)

	// Capture pre-repair local sequence floor BEFORE fetching digests so
	// MarkPeerSyncedUpTo never jumps past writes that arrive concurrently.
	preRepairHead := rt.shipper.LagStats().LocalHeadSeq

	// Step 1: Fetch remote digest with explicit ctx + error check BEFORE
	// entering DiffAndRepairBuckets so unreachable/500 peers never look like
	// empty Merkle trees.
	remoteDigest, err := rt.fetchRemoteMerkleDigest(ctx, peerRegion, peerURL)
	if err != nil {
		rt.repairErrorsTotal.Add(1)
		return asyncmm.MerkleRepairResult{}, err
	}

	remoteAdapter := &httpMerklePeerAdapter{
		rt:         rt,
		ctx:        ctx,
		peerRegion: peerRegion,
		peerURL:    peerURL,
		digest:     remoteDigest,
	}
	localAdapter := &failClosedLocalMerklePeer{
		local:         rt.shipper,
		remote:        remoteAdapter,
		preRepairHead: preRepairHead,
	}

	res, err := asyncmm.DiffAndRepairBuckets(ctx, localAdapter, remoteAdapter, nil)
	if err != nil {
		rt.repairErrorsTotal.Add(1)
		return asyncmm.MerkleRepairResult{}, err
	}
	if aerr := remoteAdapter.Err(); aerr != nil {
		rt.repairErrorsTotal.Add(1)
		return asyncmm.MerkleRepairResult{}, aerr
	}
	return res, nil
}

func (n *Node) startAsyncCRDTLoops() {
	if n == nil || n.asyncCRDT == nil || n.baseCtx == nil {
		return
	}
	n.asyncCRDT.shipper.Start(n.baseCtx)
	if n.asyncCRDT.repairInterval <= 0 || len(n.asyncCRDT.peerNames) == 0 {
		return
	}
	n.bgWG.Add(1)
	go func() {
		defer n.bgWG.Done()
		ticker := time.NewTicker(n.asyncCRDT.repairInterval)
		defer ticker.Stop()
		for {
			select {
			case <-n.baseCtx.Done():
				return
			case <-ticker.C:
				for _, peer := range n.asyncCRDT.peerNames {
					if n.baseCtx.Err() != nil {
						return
					}
					_, _ = n.asyncCRDT.repairPeerOnce(n.baseCtx, peer)
				}
				n.asyncCRDT.maybePruneAckedWAL()
			}
		}
	}()
}

// AsyncCRDT returns the node's opt-in PeerReplicationShipper, or nil when
// async active-active replication is disabled.
func (n *Node) AsyncCRDT() *asyncmm.PeerReplicationShipper {
	if n == nil || n.asyncCRDT == nil {
		return nil
	}
	return n.asyncCRDT.shipper
}

// RepairAsyncCRDTPeer triggers one fail-closed HTTP Range Merkle anti-entropy
// round against peerRegion.
func (n *Node) RepairAsyncCRDTPeer(ctx context.Context, peerRegion string) (asyncmm.MerkleRepairResult, error) {
	if n == nil || n.asyncCRDT == nil {
		return asyncmm.MerkleRepairResult{}, fmt.Errorf("%w: async crdt is disabled on this node", virtuallog.ErrInvalidConfig)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return n.asyncCRDT.repairPeerOnce(ctx, strings.TrimSpace(peerRegion))
}

func (n *Node) handleV1AsyncCRDTWrite(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
		return
	}
	if n.asyncCRDT == nil {
		writeAPIError(w, http.StatusNotImplemented, errCodeInvalidRequest, "async active-active CRDT replication is disabled on this node")
		return
	}
	var req AsyncCRDTWriteRequest
	if err := decodeStrictJSONBody(w, r, n.cfg.MaxBodyBytes, &req); err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	key, err := decodeRequiredWireKey("key", req.Key, req.KeyB64)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, err.Error())
		return
	}

	rt := n.asyncCRDT
	rt.writeMu.Lock()
	encoded, err := rt.encodeLocalWriteLocked(key, req)
	if err != nil {
		rt.writeMu.Unlock()
		writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, err.Error())
		return
	}
	existing, _ := rt.shipper.Get(key)
	mergedPreview, _, _, merr := asyncmm.MergeEncoded(rt.policy, existing, encoded, nil)
	if merr != nil {
		rt.writeMu.Unlock()
		writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, merr.Error())
		return
	}
	if int64(len(key)+len(mergedPreview)+64) > rt.maxSingleRawBytes {
		rt.writeMu.Unlock()
		writeAPIError(w, http.StatusRequestEntityTooLarge, errCodeInvalidRequest, fmt.Sprintf("merged CRDT entry (%d raw bytes) exceeds replication wire budget (%d bytes)", len(key)+len(mergedPreview)+64, rt.maxSingleRawBytes))
		return
	}
	mut, err := rt.shipper.ApplyLocalWrite(r.Context(), key, encoded)
	if err == nil {
		rt.maybePruneAckedWAL()
	}
	rt.writeMu.Unlock()
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, asyncmm.ErrInvalidMutation) || errors.Is(err, asyncmm.ErrInvalidPayload) || errors.Is(err, asyncmm.ErrInvalidPolicy) {
			status = http.StatusBadRequest
		}
		writeAPIError(w, status, errCodeInvalidRequest, err.Error())
		return
	}

	writeJSON(w, http.StatusOK, AsyncCRDTWriteResponse{
		Seq:    mut.Seq,
		HLC:    mut.HLC,
		Region: rt.region,
		Table:  rt.table,
		Policy: rt.policy,
	})
}

func (rt *nodeAsyncCRDT) encodeLocalWriteLocked(key []byte, req AsyncCRDTWriteRequest) ([]byte, error) {
	ts := resolveQueryReadTS(rt.clock, nil)
	stamp := crdt.OriginStamp{
		Timestamp: ts,
		RegionID:  rt.region,
		NodeID:    rt.nodeID,
	}

	switch rt.policy {
	case asyncmm.ConflictPolicyLWWRow:
		if len(req.Fields) > 0 || len(req.Counters) > 0 || len(req.SetAdds) > 0 || len(req.SetRemoves) > 0 {
			return nil, errors.New("LWW_ROW policy accepts only value/value_b64/deleted (not fields/counters/set_adds/set_removes)")
		}
		if req.Value != "" && req.ValueB64 != "" {
			return nil, errors.New("specify either value or value_b64, not both")
		}
		var payload []byte
		if req.ValueB64 != "" {
			var err error
			payload, err = base64.StdEncoding.DecodeString(req.ValueB64)
			if err != nil {
				return nil, fmt.Errorf("invalid value_b64: %v", err)
			}
		} else if req.Value != "" {
			payload = []byte(req.Value)
		}
		return crdt.EncodeWholeRow(crdt.WholeRowLWW{
			Stamp:   stamp,
			Deleted: req.Deleted,
			Payload: payload,
		}), nil

	case asyncmm.ConflictPolicyLWWField:
		if req.Value != "" || req.ValueB64 != "" || len(req.Counters) > 0 || len(req.SetAdds) > 0 || len(req.SetRemoves) > 0 {
			return nil, errors.New("LWW_FIELD policy accepts only fields/deleted (not value/counters/set_adds/set_removes)")
		}
		env, err := buildFieldLWWEnvelope(req.Fields, req.Deleted, stamp)
		if err != nil {
			return nil, err
		}
		return crdt.EncodeFieldLWW(env), nil

	case asyncmm.ConflictPolicyCRDT:
		if req.Value != "" || req.ValueB64 != "" {
			return nil, errors.New("CRDT policy accepts fields, counters, set_adds, set_removes, and deleted (not raw value)")
		}
		if !req.Deleted && len(req.Fields) == 0 && len(req.Counters) == 0 && len(req.SetAdds) == 0 && len(req.SetRemoves) == 0 {
			return nil, errors.New("CRDT write requires at least one of fields, counters, set_adds, set_removes, or deleted")
		}
		var comp asyncmm.CompositeCRDT
		if existing, ok := rt.shipper.Get(key); ok && len(existing) > 0 {
			if decoded, err := asyncmm.DecodeCompositeCRDT(existing); err == nil {
				comp = decoded
			}
		}
		if req.Deleted || len(req.Fields) > 0 {
			env, err := buildFieldLWWEnvelope(req.Fields, req.Deleted, stamp)
			if err != nil {
				return nil, err
			}
			comp.Fields = crdt.MergeFieldLWW(comp.Fields, env)
		}
		if len(req.Counters) > 0 {
			if comp.Counters == nil {
				comp.Counters = make(map[string]crdt.PNCounter, len(req.Counters))
			}
			for name, delta := range req.Counters {
				if strings.TrimSpace(name) == "" {
					return nil, errors.New("counter name must be non-empty")
				}
				c := comp.Counters[name]
				c.Add(rt.region, rt.nodeID, delta)
				comp.Counters[name] = c
			}
		}
		if len(req.SetAdds) > 0 || len(req.SetRemoves) > 0 {
			if comp.Sets == nil {
				comp.Sets = make(map[string]crdt.ORSet, len(req.SetAdds)+len(req.SetRemoves))
			}
			for name, elems := range req.SetAdds {
				if strings.TrimSpace(name) == "" {
					return nil, errors.New("set_adds name must be non-empty")
				}
				s := comp.Sets[name]
				for _, elem := range elems {
					tag := crdt.OriginStamp{
						Timestamp: resolveQueryReadTS(rt.clock, nil),
						RegionID:  rt.region,
						NodeID:    rt.nodeID,
					}
					s.Add([]byte(elem), tag)
				}
				comp.Sets[name] = s
			}
			for name, elems := range req.SetRemoves {
				if strings.TrimSpace(name) == "" {
					return nil, errors.New("set_removes name must be non-empty")
				}
				s := comp.Sets[name]
				for _, elem := range elems {
					s.Remove([]byte(elem), resolveQueryReadTS(rt.clock, nil))
				}
				comp.Sets[name] = s
			}
		}
		return asyncmm.EncodeCompositeCRDT(comp), nil

	default:
		return nil, fmt.Errorf("unsupported conflict policy %q", rt.policy)
	}
}

func buildFieldLWWEnvelope(fields map[string]json.RawMessage, deleted bool, stamp crdt.OriginStamp) (crdt.FieldLWWEnvelope, error) {
	if deleted {
		if len(fields) > 0 {
			return crdt.FieldLWWEnvelope{}, errors.New("cannot supply fields alongside deleted=true")
		}
		return crdt.FieldLWWEnvelope{RowDeleteStamp: stamp}, nil
	}
	if len(fields) == 0 {
		return crdt.FieldLWWEnvelope{}, errors.New("fields must be non-empty when deleted=false")
	}
	rawFields := make(map[string][]byte, len(fields))
	var compactBuf bytes.Buffer
	for k, v := range fields {
		if strings.TrimSpace(k) == "" {
			return crdt.FieldLWWEnvelope{}, errors.New("field name must be non-empty")
		}
		compactBuf.Reset()
		if err := json.Compact(&compactBuf, v); err != nil {
			return crdt.FieldLWWEnvelope{}, fmt.Errorf("invalid JSON value for field %q: %v", k, err)
		}
		rawFields[k] = append([]byte(nil), compactBuf.Bytes()...)
	}
	return crdt.NewFieldLWW(rawFields, stamp), nil
}

func decodeRequiredWireKey(field, rawStr, b64 string) ([]byte, error) {
	key, err := decodeWireKey(field, rawStr, b64)
	if err != nil {
		return nil, err
	}
	if len(key) == 0 {
		return nil, fmt.Errorf("%s (or %s_b64) is required", field, field)
	}
	return key, nil
}

func (n *Node) handleV1AsyncCRDTReplicate(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
		return
	}
	if n.asyncCRDT == nil {
		writeAPIError(w, http.StatusNotImplemented, errCodeInvalidRequest, "async active-active CRDT replication is disabled on this node")
		return
	}
	var batch asyncmm.ReplicationBatch
	if err := decodeStrictJSONBody(w, r, n.cfg.MaxBodyBytes, &batch); err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	ack, err := n.asyncCRDT.shipper.ApplyRemoteMergeBatch(r.Context(), batch)
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, asyncmm.ErrInvalidMutation) || errors.Is(err, asyncmm.ErrInvalidPayload) || errors.Is(err, asyncmm.ErrInvalidPolicy) {
			status = http.StatusBadRequest
		}
		writeAPIError(w, status, errCodeInvalidRequest, err.Error())
		return
	}
	if err := n.asyncCRDT.persistWatermark(asyncCRDTWMPrefix, strings.TrimSpace(batch.OriginRegion), ack.AppliedMaxSeq); err != nil {
		writeAPIError(w, http.StatusInternalServerError, errCodeInvalidRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, AsyncCRDTReplicateResponse{
		ReceiverRegion: ack.ReceiverRegion,
		AckedSeq:       ack.AppliedMaxSeq,
		Applied:        ack.MergedCount,
		Conflicts:      ack.ConflictsCount,
	})
}

func (n *Node) handleV1AsyncCRDTMerkle(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
		return
	}
	if n.asyncCRDT == nil {
		writeAPIError(w, http.StatusNotImplemented, errCodeInvalidRequest, "async active-active CRDT replication is disabled on this node")
		return
	}
	var req AsyncCRDTMerkleRequest
	if err := decodeStrictJSONBody(w, r, n.cfg.MaxBodyBytes, &req); err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	op := strings.ToLower(strings.TrimSpace(req.Op))
	if req.Table != "" && req.Table != n.asyncCRDT.table {
		writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, fmt.Sprintf("merkle table mismatch: got %q, want %q", req.Table, n.asyncCRDT.table))
		return
	}
	if req.Policy != "" && req.Policy != n.asyncCRDT.policy {
		writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, fmt.Sprintf("merkle policy mismatch: got %q, want %q", req.Policy, n.asyncCRDT.policy))
		return
	}
	if (op == "buckets" || op == "apply") && (req.Table == "" || req.Policy == "") {
		writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, fmt.Sprintf("merkle op %q requires non-empty table and policy", op))
		return
	}
	switch op {
	case "digest":
		d := n.asyncCRDT.shipper.MerkleDigest()
		wireDigest := encodeMerkleDigestWire(d)
		writeJSON(w, http.StatusOK, AsyncCRDTMerkleResponse{
			Op:     "digest",
			Region: n.asyncCRDT.region,
			Digest: &wireDigest,
		})
	case "buckets":
		var afterKey []byte
		if req.AfterKeyB64 != "" {
			var derr error
			afterKey, derr = base64.StdEncoding.DecodeString(req.AfterKeyB64)
			if derr != nil {
				writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, fmt.Sprintf("invalid after_key_b64: %v", derr))
				return
			}
		}
		if req.AfterFragIdx < 0 {
			writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, "after_frag_idx must be >= 0")
			return
		}
		rawEntries := n.asyncCRDT.shipper.BucketEntries(req.Buckets)
		maxPageRaw := n.asyncCRDT.maxSingleRawBytes
		if maxPageRaw <= 0 {
			maxPageRaw = computeSafeAsyncWireRawBytes(n.cfg.MaxBodyBytes)
		}
		expanded, eerr := expandRepairEntriesForWire(n.asyncCRDT.policy, rawEntries, maxPageRaw)
		if eerr != nil {
			writeAPIError(w, http.StatusInternalServerError, errCodeInvalidRequest, eerr.Error())
			return
		}
		type indexedFrag struct {
			entry   asyncmm.KVEntry
			fragIdx int
		}
		frags := make([]indexedFrag, 0, len(expanded))
		var prevKey []byte
		curFragIdx := 0
		for _, ent := range expanded {
			if bytes.Equal(ent.Key, prevKey) {
				curFragIdx++
			} else {
				prevKey = ent.Key
				curFragIdx = 0
			}
			frags = append(frags, indexedFrag{entry: ent, fragIdx: curFragIdx})
		}

		var (
			page        []asyncmm.KVEntry
			pageRaw     int64
			nextCursor  string
			nextFragIdx int
			lastFrag    indexedFrag
		)
		for idx, fr := range frags {
			if len(afterKey) > 0 {
				cmp := bytes.Compare(fr.entry.Key, afterKey)
				if cmp < 0 || (cmp == 0 && fr.fragIdx <= req.AfterFragIdx) {
					continue
				}
			}
			entRaw := int64(len(fr.entry.Key) + len(fr.entry.Value) + 64)
			if len(page) > 0 && pageRaw+entRaw > maxPageRaw {
				nextCursor = base64.StdEncoding.EncodeToString(lastFrag.entry.Key)
				nextFragIdx = lastFrag.fragIdx
				break
			}
			page = append(page, fr.entry)
			lastFrag = fr
			pageRaw += entRaw
			if pageRaw >= maxPageRaw && idx+1 < len(frags) {
				nextCursor = base64.StdEncoding.EncodeToString(fr.entry.Key)
				nextFragIdx = fr.fragIdx
				break
			}
		}
		writeJSON(w, http.StatusOK, AsyncCRDTMerkleResponse{
			Op:            "buckets",
			Region:        n.asyncCRDT.region,
			Entries:       encodeMerkleEntriesWire(page),
			NextCursorB64: nextCursor,
			NextFragIdx:   nextFragIdx,
		})
	case "apply":
		entries, err := decodeMerkleEntriesWire(req.Entries)
		if err != nil {
			writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, err.Error())
			return
		}
		merged, conflicts, err := n.asyncCRDT.shipper.ApplyMerkleRepairEntries(r.Context(), entries)
		if err != nil {
			status := http.StatusInternalServerError
			if errors.Is(err, asyncmm.ErrInvalidPayload) || errors.Is(err, asyncmm.ErrInvalidPolicy) {
				status = http.StatusBadRequest
			}
			writeAPIError(w, status, errCodeInvalidRequest, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, AsyncCRDTMerkleResponse{
			Op:        "apply",
			Region:    n.asyncCRDT.region,
			Merged:    merged,
			Conflicts: conflicts,
		})
	default:
		writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, fmt.Sprintf("unsupported merkle op %q (want digest, buckets, or apply)", req.Op))
	}
}

func (n *Node) handleV1AsyncCRDTStats(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
		return
	}
	if n.asyncCRDT == nil {
		writeAPIError(w, http.StatusNotImplemented, errCodeInvalidRequest, "async active-active CRDT replication is disabled on this node")
		return
	}
	writeJSON(w, http.StatusOK, AsyncCRDTStatsResponse{
		ReplicationLagStats: n.asyncCRDT.shipper.LagStats(),
		RepairRoundsTotal:   n.asyncCRDT.repairRoundsTotal.Load(),
		RepairErrorsTotal:   n.asyncCRDT.repairErrorsTotal.Load(),
	})
}

func encodeMerkleDigestWire(d asyncmm.MerkleDigest) AsyncCRDTMerkleDigestWire {
	branches := make([]string, asyncmm.NumMerkleBranches)
	for i := range d.Branches {
		branches[i] = hex.EncodeToString(d.Branches[i][:])
	}
	buckets := make([]string, asyncmm.NumMerkleBuckets)
	counts := make([]uint64, asyncmm.NumMerkleBuckets)
	for i := range d.BucketHashes {
		buckets[i] = hex.EncodeToString(d.BucketHashes[i][:])
		counts[i] = d.BucketCounts[i]
	}
	return AsyncCRDTMerkleDigestWire{
		Root:         hex.EncodeToString(d.Root[:]),
		Branches:     branches,
		BucketHashes: buckets,
		BucketCounts: counts,
		TotalKeys:    d.TotalKeys,
	}
}

func decodeMerkleDigestWire(w *AsyncCRDTMerkleDigestWire) (asyncmm.MerkleDigest, error) {
	if len(w.Branches) != asyncmm.NumMerkleBranches ||
		len(w.BucketHashes) != asyncmm.NumMerkleBuckets ||
		len(w.BucketCounts) != asyncmm.NumMerkleBuckets {
		return asyncmm.MerkleDigest{}, errors.New("invalid merkle digest dimensions")
	}
	var out asyncmm.MerkleDigest
	if err := decodeHexDigest16(w.Root, &out.Root); err != nil {
		return asyncmm.MerkleDigest{}, fmt.Errorf("invalid merkle root: %w", err)
	}
	for i, s := range w.Branches {
		if err := decodeHexDigest16(s, &out.Branches[i]); err != nil {
			return asyncmm.MerkleDigest{}, fmt.Errorf("invalid merkle branch[%d]: %w", i, err)
		}
	}
	for i, s := range w.BucketHashes {
		if err := decodeHexDigest16(s, &out.BucketHashes[i]); err != nil {
			return asyncmm.MerkleDigest{}, fmt.Errorf("invalid merkle bucket[%d]: %w", i, err)
		}
		out.BucketCounts[i] = w.BucketCounts[i]
	}
	out.TotalKeys = w.TotalKeys
	return out, nil
}

func decodeHexDigest16(raw string, dst *asyncmm.Digest) error {
	b, err := hex.DecodeString(strings.TrimSpace(raw))
	if err != nil {
		return err
	}
	if len(b) != len(dst) {
		return fmt.Errorf("digest length %d != %d", len(b), len(dst))
	}
	copy(dst[:], b)
	return nil
}

func encodeMerkleEntriesWire(entries []asyncmm.KVEntry) []AsyncCRDTKVEntryWire {
	out := make([]AsyncCRDTKVEntryWire, len(entries))
	for i, ent := range entries {
		out[i] = AsyncCRDTKVEntryWire{
			KeyB64:   base64.StdEncoding.EncodeToString(ent.Key),
			ValueB64: base64.StdEncoding.EncodeToString(ent.Value),
		}
	}
	return out
}

func decodeMerkleEntriesWire(wireEntries []AsyncCRDTKVEntryWire) ([]asyncmm.KVEntry, error) {
	out := make([]asyncmm.KVEntry, len(wireEntries))
	for i, w := range wireEntries {
		k, err := base64.StdEncoding.DecodeString(w.KeyB64)
		if err != nil {
			return nil, fmt.Errorf("invalid entries[%d].key_b64: %v", i, err)
		}
		v, err := base64.StdEncoding.DecodeString(w.ValueB64)
		if err != nil {
			return nil, fmt.Errorf("invalid entries[%d].value_b64: %v", i, err)
		}
		out[i] = asyncmm.KVEntry{Key: k, Value: v}
	}
	return out, nil
}

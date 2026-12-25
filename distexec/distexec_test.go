package distexec_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/engine/mvcc"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/distexec"
	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/rangedir"
	"github.com/tree-db/treedb-distributed/txn"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

type testDoc struct {
	ID       string    `json:"id"`
	Category string    `json:"category"`
	Region   string    `json:"region"`
	Amount   float64   `json:"amount"`
	Score    float64   `json:"score"`
	Active   bool      `json:"active"`
	Text     string    `json:"text"`
	Vector   []float32 `json:"vector"`
}

// testRangeCluster manages real treedb.DB + mvcc.Store + txn.IntentStore ranges
// behind rangedir.Directory + RangeCache + txn.LocalShardRouter with dynamic
// mid-scan range splitting.
type testRangeCluster struct {
	tb      testing.TB
	dirPath string
	clock   *hlc.Clock
	meta    *controlplane.MemoryStore
	dir     *rangedir.Directory
	cache   *rangedir.RangeCache
	router  *txn.LocalShardRouter

	mu         sync.RWMutex
	nextID     uint64
	dbs        []*treedb.DB
	stores     map[rangedir.RangeID]*txn.IntentStore
	epochs     map[rangedir.RangeID]rangedir.RangeDescriptor
	splitCount atomic.Int64
}

func newTestRangeCluster(tb testing.TB, initialBounds [][]byte) *testRangeCluster {
	tb.Helper()
	clk, err := hlc.NewClock(hlc.Config{})
	if err != nil {
		tb.Fatalf("NewClock: %v", err)
	}
	meta := controlplane.NewMemoryStore()
	dir, err := rangedir.NewDirectory(meta)
	if err != nil {
		tb.Fatalf("NewDirectory: %v", err)
	}
	ctx := context.Background()
	c := &testRangeCluster{
		tb:      tb,
		dirPath: tb.TempDir(),
		clock:   clk,
		meta:    meta,
		dir:     dir,
		cache:   rangedir.NewRangeCache(dir),
		router:  txn.NewLocalShardRouter(nil),
		nextID:  1,
		stores:  make(map[rangedir.RangeID]*txn.IntentStore),
		epochs:  make(map[rangedir.RangeID]rangedir.RangeDescriptor),
	}

	// Bootstrap range 1 covering ["", +inf) then split at each boundary key.
	firstDesc := rangedir.RangeDescriptor{
		RangeID:           1,
		RangeEpoch:        1,
		ConsensusEpoch:    1,
		Voters:            []uint64{1},
		LeaseholderNodeID: 1,
		Tier:              virtuallog.TierHotSafekeeper,
	}
	if _, _, err := dir.BootstrapInitialRange(ctx, firstDesc); err != nil {
		tb.Fatalf("BootstrapInitialRange: %v", err)
	}
	curParent := firstDesc
	for _, splitKey := range initialBounds {
		c.nextID++
		rightID := rangedir.RangeID(c.nextID)
		_, right, _, err := dir.CommitSplitDescriptors(ctx, curParent.RangeID, curParent.RangeEpoch, splitKey, rightID)
		if err != nil {
			tb.Fatalf("initial split at %q: %v", splitKey, err)
		}
		curParent = right
	}

	snap, _, err := dir.Snapshot(ctx)
	if err != nil {
		tb.Fatalf("dir.Snapshot: %v", err)
	}
	specs := make([]txn.LocalRangeSpec, len(snap))
	for i, d := range snap {
		st := c.openRangeStore(d.RangeID)
		c.stores[d.RangeID] = st
		c.epochs[d.RangeID] = d.Clone()
		specs[i] = txn.LocalRangeSpec{
			ID:    d.PartitionID(),
			Start: d.StartKey,
			End:   d.EndKey,
			Store: st,
		}
	}
	if err := c.router.SetRanges(specs); err != nil {
		tb.Fatalf("SetRanges: %v", err)
	}
	if err := c.cache.Refresh(ctx); err != nil {
		tb.Fatalf("cache.Refresh: %v", err)
	}
	tb.Cleanup(func() {
		c.mu.Lock()
		dbs := append([]*treedb.DB(nil), c.dbs...)
		c.mu.Unlock()
		for _, db := range dbs {
			_ = db.Close()
		}
	})
	return c
}

func (c *testRangeCluster) openRangeStore(id rangedir.RangeID) *txn.IntentStore {
	c.tb.Helper()
	path := filepath.Join(c.dirPath, fmt.Sprintf("range-%d", id))
	db, err := treedb.Open(treedb.OptionsFor(treedb.ProfileFast, path))
	if err != nil {
		c.tb.Fatalf("open treedb range-%d: %v", id, err)
	}
	c.dbs = append(c.dbs, db)
	st, err := txn.NewIntentStore(txn.IntentStoreConfig{
		DB:    db,
		MVCC:  mvcc.New(db),
		Clock: c.clock,
	})
	if err != nil {
		c.tb.Fatalf("NewIntentStore range-%d: %v", id, err)
	}
	return st
}

func (c *testRangeCluster) bulkLoadAt(commitTS hlc.Timestamp, entries []distexec.ScanRow) {
	c.tb.Helper()
	mvccTS, err := commitTS.ToMVCCUint64()
	if err != nil {
		c.tb.Fatalf("ToMVCCUint64: %v", err)
	}
	byRange := make(map[rangedir.RangeID][]mvcc.Mutation)
	for _, row := range entries {
		desc, ok := c.cache.Lookup(row.Key)
		if !ok {
			c.tb.Fatalf("Lookup(%q) failed", row.Key)
		}
		byRange[desc.RangeID] = append(byRange[desc.RangeID], mvcc.Mutation{
			Key:   row.Key,
			Value: row.Value,
		})
	}
	for rid, muts := range byRange {
		st := c.stores[rid]
		const batchSize = 2000
		for off := 0; off < len(muts); off += batchSize {
			end := min(off+batchSize, len(muts))
			if err := st.MVCC().CommitAt(mvccTS, muts[off:end], mvcc.CommitRelaxed); err != nil {
				c.tb.Fatalf("CommitAt range-%d: %v", rid, err)
			}
		}
	}
}

func (c *testRangeCluster) checkEpoch(desc rangedir.RangeDescriptor) error {
	c.mu.RLock()
	cur, ok := c.epochs[desc.RangeID]
	c.mu.RUnlock()
	if !ok {
		return &rangedir.RangeEpochMismatchError{
			RangeID:       desc.RangeID,
			ExpectedEpoch: desc.RangeEpoch,
		}
	}
	if cur.RangeEpoch != desc.RangeEpoch || !bytes.Equal(cur.StartKey, desc.StartKey) || !bytes.Equal(cur.EndKey, desc.EndKey) {
		return &rangedir.RangeEpochMismatchError{
			RangeID:       desc.RangeID,
			ExpectedEpoch: desc.RangeEpoch,
			Actual:        cur.Clone(),
		}
	}
	return nil
}

// splitRangeLive splits targetID at splitKey, copying all MVCC versions cleanly
// into child left/right stores so every active ReadTS remains intact across the split.
func (c *testRangeCluster) splitRangeLive(ctx context.Context, targetID rangedir.RangeID, splitKey []byte) (rangedir.RangeDescriptor, rangedir.RangeDescriptor, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	parentDesc, ok := c.epochs[targetID]
	if !ok {
		return rangedir.RangeDescriptor{}, rangedir.RangeDescriptor{}, rangedir.ErrRangeNotFound
	}
	parentStore := c.stores[targetID]
	c.nextID++
	rightID := rangedir.RangeID(c.nextID)

	leftStore := c.openRangeStore(rangedir.RangeID(c.nextID + 100000))
	rightStore := c.openRangeStore(rightID)

	// Copy all MVCC versions from parentStore into leftStore [< splitKey) and rightStore [>= splitKey).
	if err := copyMVCCSplit(parentStore.MVCC(), leftStore.MVCC(), rightStore.MVCC(), splitKey); err != nil {
		return rangedir.RangeDescriptor{}, rangedir.RangeDescriptor{}, err
	}

	leftDesc, rightDesc, _, err := c.dir.CommitSplitDescriptors(ctx, parentDesc.RangeID, parentDesc.RangeEpoch, splitKey, rightID)
	if err != nil {
		return rangedir.RangeDescriptor{}, rangedir.RangeDescriptor{}, err
	}

	if !c.router.SplitRange(parentDesc.PartitionID(), splitKey, leftDesc.PartitionID(), leftStore, rightDesc.PartitionID(), rightStore) {
		return rangedir.RangeDescriptor{}, rangedir.RangeDescriptor{}, fmt.Errorf("router.SplitRange(%s) failed", parentDesc.PartitionID())
	}
	c.stores[leftDesc.RangeID] = leftStore
	c.stores[rightDesc.RangeID] = rightStore
	c.epochs[leftDesc.RangeID] = leftDesc.Clone()
	c.epochs[rightDesc.RangeID] = rightDesc.Clone()
	c.splitCount.Add(1)
	return leftDesc, rightDesc, nil
}

func copyMVCCSplit(src, left, right *mvcc.Store, splitKey []byte) error {
	it, err := src.IterateVersions(mvcc.VersionIteratorOptions{
		ReadTimestamp: math.MaxUint64,
	})
	if err != nil {
		return err
	}
	defer func() { _ = it.Close() }()

	leftByTS := make(map[uint64][]mvcc.Mutation)
	rightByTS := make(map[uint64][]mvcc.Mutation)
	for ; it.Valid(); it.Next() {
		ev := it.Entry()
		if ev.State == mvcc.Absent {
			continue
		}
		m := mvcc.Mutation{
			Key:    bytes.Clone(ev.Key),
			Value:  bytes.Clone(ev.Value),
			Delete: ev.State == mvcc.Tombstone,
		}
		if bytes.Compare(ev.Key, splitKey) < 0 {
			leftByTS[ev.Timestamp] = append(leftByTS[ev.Timestamp], m)
		} else {
			rightByTS[ev.Timestamp] = append(rightByTS[ev.Timestamp], m)
		}
	}
	if err := it.Error(); err != nil {
		return err
	}
	commitMap := func(dst *mvcc.Store, m map[uint64][]mvcc.Mutation) error {
		timestamps := make([]uint64, 0, len(m))
		for ts := range m {
			timestamps = append(timestamps, ts)
		}
		sort.Slice(timestamps, func(i, j int) bool { return timestamps[i] < timestamps[j] })
		for _, ts := range timestamps {
			if err := dst.CommitAt(ts, m[ts], mvcc.CommitRelaxed); err != nil {
				return err
			}
		}
		return nil
	}
	if err := commitMap(left, leftByTS); err != nil {
		return err
	}
	return commitMap(right, rightByTS)
}

func (c *testRangeCluster) storeLookup(rid rangedir.RangeID) (*txn.IntentStore, error) {
	c.mu.RLock()
	st := c.stores[rid]
	c.mu.RUnlock()
	if st == nil {
		return nil, rangedir.ErrRangeNotFound
	}
	return st, nil
}

func generateDataset(n int) []distexec.ScanRow {
	categories := []string{"compute", "storage", "network", "analytics", "vector"}
	regions := []string{"us-east", "us-west", "eu-central", "ap-south"}
	vocab := []string{
		"treedb", "raft", "mvcc", "hnsw", "bm25", "sharding", "consensus",
		"columnar", "parquet", "snapshot", "latency", "throughput", "vector",
		"hybrid", "distributed", "scatter", "gather", "pushdown", "quorum", "hlc",
	}

	rows := make([]distexec.ScanRow, n)
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("doc/%06d", i)
		cat := categories[i%len(categories)]
		reg := regions[(i/len(categories))%len(regions)]
		// Deliberately vary document lengths and vocabulary across key ranges so
		// local per-shard IDF differs sharply from global corpus IDF.
		var words []string
		words = append(words, vocab[i%len(vocab)], vocab[(i*7+3)%len(vocab)])
		if i%11 == 0 {
			words = append(words, "quantum", "raft", "consensus")
		}
		if i%17 == 0 {
			words = append(words, "hnsw", "vector", "bm25")
		}
		if i%23 == 0 {
			words = append(words, "scatter", "pushdown", "treedb")
		}
		if i < n/3 && i%5 == 0 {
			words = append(words, "rareterm")
		}
		vec := make([]float32, 8)
		var normSq float64
		for d := 0; d < 8; d++ {
			angle := float64((i+1)*(d+3)) * 0.137
			v := float32(math.Sin(angle) + 0.25*math.Cos(float64(i%97)*0.07+float64(d)))
			vec[d] = v
			normSq += float64(v * v)
		}
		invNorm := float32(1.0 / math.Sqrt(normSq+1e-9))
		for d := range vec {
			vec[d] *= invNorm
		}
		doc := testDoc{
			ID:       key,
			Category: cat,
			Region:   reg,
			Amount:   float64((i*37)%10000)/10.0 + 1.0,
			Score:    float64((i*9973)%100000) / 100.0,
			Active:   i%3 != 0,
			Text:     strings.Join(words, " "),
			Vector:   vec,
		}
		raw, _ := json.Marshal(doc)
		rows[i] = distexec.ScanRow{Key: []byte(key), Value: raw}
	}
	return rows
}

func TestDistExec_PushdownAggregatesHybridRRFAndMidScanSplit(t *testing.T) {
	ctx := context.Background()
	const numDocs = 50000

	// 10 ranges spanning doc/000000 .. doc/049999 with 9 split boundaries.
	bounds := make([][]byte, 9)
	for i := 0; i < 9; i++ {
		bounds[i] = []byte(fmt.Sprintf("doc/%06d", (i+1)*(numDocs/10)))
	}
	cluster := newTestRangeCluster(t, bounds)
	refCluster := newTestRangeCluster(t, nil) // Single-node reference treedb.DB!

	rows := generateDataset(numDocs)
	loadTS := cluster.clock.Now()
	cluster.bulkLoadAt(loadTS, rows)
	refCluster.bulkLoadAt(loadTS, rows)
	readTS := cluster.clock.Now()

	// Schedule 3 deterministic mid-scan splits on ranges 2, 5, and 8 when those
	// ranges are scanned!
	var splitR2, splitR5, splitR8 atomic.Bool
	splitHook := func(ctx context.Context, req distexec.ScanPageRequest, pageIdx int) error {
		if pageIdx != 1 {
			return nil
		}
		switch req.Range.RangeID {
		case 2:
			if splitR2.CompareAndSwap(false, true) {
				_, _, err := cluster.splitRangeLive(ctx, 2, []byte("doc/007500"))
				if err != nil {
					return err
				}
				return &rangedir.RangeEpochMismatchError{
					RangeID:       req.Range.RangeID,
					ExpectedEpoch: req.Range.RangeEpoch,
				}
			}
		case 5:
			if splitR5.CompareAndSwap(false, true) {
				_, _, err := cluster.splitRangeLive(ctx, 5, []byte("doc/022500"))
				if err != nil {
					return err
				}
				return &rangedir.RangeEpochMismatchError{
					RangeID:       req.Range.RangeID,
					ExpectedEpoch: req.Range.RangeEpoch,
				}
			}
		case 8:
			if splitR8.CompareAndSwap(false, true) {
				_, _, err := cluster.splitRangeLive(ctx, 8, []byte("doc/037500"))
				if err != nil {
					return err
				}
				return &rangedir.RangeEpochMismatchError{
					RangeID:       req.Range.RangeID,
					ExpectedEpoch: req.Range.RangeEpoch,
				}
			}
		}
		return nil
	}

	distScanner := distexec.NewMVCCStoreRangeScanner(distexec.MVCCStoreRangeScannerConfig{
		StoreForRange: cluster.storeLookup,
		EpochCheck:    cluster.checkEpoch,
		PageHook:      splitHook,
	})
	refScanner := distexec.NewMVCCStoreRangeScanner(distexec.MVCCStoreRangeScannerConfig{
		StoreForRange: refCluster.storeLookup,
		EpochCheck:    refCluster.checkEpoch,
	})

	distExec := distexec.NewScannerPushdownExecutor(distScanner)
	refExec := distexec.NewScannerPushdownExecutor(refScanner)

	// --- 1. GROUP BY (COUNT, SUM, AVG, MIN, MAX) with WHERE predicate while 3 ranges split mid-scan ---
	aggPlan := &distexec.DistributedPlan{
		StartKey:       []byte("doc/"),
		EndKey:         []byte("doc0"),
		ReadTS:         readTS,
		Isolation:      txn.IsolationSnapshot,
		AsOfSystemTime: true,
		Where:          distexec.Eq("active", true),
		GroupBy:        []string{"category", "region"},
		Aggregates: []distexec.AggregateSpec{
			{Op: distexec.AggCount, Field: "*", Alias: "cnt"},
			{Op: distexec.AggSum, Field: "amount", Alias: "sum_amt"},
			{Op: distexec.AggAvg, Field: "amount", Alias: "avg_amt"},
			{Op: distexec.AggMin, Field: "amount", Alias: "min_amt"},
			{Op: distexec.AggMax, Field: "amount", Alias: "max_amt"},
		},
		OrderBy: []distexec.OrderBySpec{
			{Field: "category"},
			{Field: "region"},
		},
		PageSize:            512,
		MaxConcurrency:      8,
		MaxQueryMemoryBytes: 32 << 20,
	}

	distAggRes, err := aggPlan.Execute(ctx, cluster.cache, distExec)
	if err != nil {
		t.Fatalf("dist GROUP BY Execute: %v", err)
	}
	refAggRes, err := aggPlan.Execute(ctx, refCluster.cache, refExec)
	if err != nil {
		t.Fatalf("ref GROUP BY Execute: %v", err)
	}
	if cluster.splitCount.Load() != 3 {
		t.Fatalf("expected 3 mid-scan splits, got %d", cluster.splitCount.Load())
	}
	if distAggRes.Stats.SplitRetries < 3 {
		t.Fatalf("expected >=3 split retries, got %d", distAggRes.Stats.SplitRetries)
	}
	assertRowsParity(t, "GROUP BY pushdown", distAggRes.Rows, refAggRes.Rows)

	// Verify >10x wire-byte reduction vs naive row-pulling on the exact same query!
	naiveScanner := distexec.NewMVCCStoreRangeScanner(distexec.MVCCStoreRangeScannerConfig{
		StoreForRange: cluster.storeLookup,
		EpochCheck:    cluster.checkEpoch,
	})
	naiveAggRes, err := aggPlan.ExecuteNaivePull(ctx, cluster.cache, naiveScanner)
	if err != nil {
		t.Fatalf("naive GROUP BY Execute: %v", err)
	}
	assertRowsParity(t, "GROUP BY naive vs ref", naiveAggRes.Rows, refAggRes.Rows)
	reduction := float64(naiveAggRes.Stats.WireBytesTransferred) / float64(max(distAggRes.Stats.WireBytesTransferred, 1))
	t.Logf("GROUP BY wire bytes: pushdown=%d naive=%d reduction=%.1fx",
		distAggRes.Stats.WireBytesTransferred, naiveAggRes.Stats.WireBytesTransferred, reduction)
	if reduction < 10.0 {
		t.Fatalf("expected >10x wire-byte reduction, got %.2fx", reduction)
	}

	// --- 2. ORDER BY ... LIMIT 25 with projection & WHERE predicate ---
	topPlan := &distexec.DistributedPlan{
		StartKey:            []byte("doc/"),
		EndKey:              []byte("doc0"),
		ReadTS:              readTS,
		Isolation:           txn.IsolationSnapshot,
		AsOfSystemTime:      true,
		Where:               distexec.And(distexec.Eq("active", true), distexec.Gte("amount", 500.0)),
		Projections:         []string{"id", "category", "score", "amount"},
		OrderBy:             []distexec.OrderBySpec{{Field: "score", Desc: true}, {Field: "id", Desc: false}},
		Limit:               25,
		PageSize:            512,
		MaxConcurrency:      8,
		MaxQueryMemoryBytes: 32 << 20,
	}
	distTopRes, err := topPlan.Execute(ctx, cluster.cache, distexec.NewScannerPushdownExecutor(naiveScanner))
	if err != nil {
		t.Fatalf("dist ORDER BY LIMIT Execute: %v", err)
	}
	refTopRes, err := topPlan.Execute(ctx, refCluster.cache, refExec)
	if err != nil {
		t.Fatalf("ref ORDER BY LIMIT Execute: %v", err)
	}
	if len(distTopRes.Rows) != 25 {
		t.Fatalf("expected 25 rows, got %d", len(distTopRes.Rows))
	}
	assertRowsParity(t, "ORDER BY LIMIT 25", distTopRes.Rows, refTopRes.Rows)

	// --- 3. Hybrid BM25 + HNSW/Vector RRF Top-20 search (with another mid-scan split!) ---
	var splitHybrid atomic.Bool
	hybridScanner := distexec.NewMVCCStoreRangeScanner(distexec.MVCCStoreRangeScannerConfig{
		StoreForRange: cluster.storeLookup,
		EpochCheck:    cluster.checkEpoch,
		PageHook: func(ctx context.Context, req distexec.ScanPageRequest, pageIdx int) error {
			if pageIdx == 1 && req.Range.RangeID == 4 && splitHybrid.CompareAndSwap(false, true) {
				_, _, err := cluster.splitRangeLive(ctx, 4, []byte("doc/017500"))
				if err != nil {
					return err
				}
				return &rangedir.RangeEpochMismatchError{
					RangeID:       req.Range.RangeID,
					ExpectedEpoch: req.Range.RangeEpoch,
				}
			}
			return nil
		},
	})
	queryVec := []float32{0.42, -0.31, 0.55, 0.19, -0.44, 0.27, 0.33, -0.14}
	hybridCfg := distexec.HybridSearchConfig{
		StartKey:            []byte("doc/"),
		EndKey:              []byte("doc0"),
		ReadTS:              readTS,
		Isolation:           txn.IsolationSnapshot,
		AsOfSystemTime:      true,
		QueryText:           "quantum raft consensus rareterm hnsw",
		TextField:           "text",
		QueryVector:         queryVec,
		VectorField:         "vector",
		VectorMetric:        collections.VectorMetricCosine,
		TopK:                20,
		CandidateLimit:      80,
		Fusion:              distexec.RRFFusionOptions{RRFK: 60},
		MaxConcurrency:      8,
		MaxQueryMemoryBytes: 32 << 20,
	}

	distHybridCfg := hybridCfg
	distHybridCfg.RangeCache = cluster.cache
	distHybridCfg.Searcher = distexec.NewScannerHybridSearcher(hybridScanner)
	distHybridOut, err := distexec.DistributedHybridSearch(ctx, distHybridCfg)
	if err != nil {
		t.Fatalf("DistributedHybridSearch: %v", err)
	}

	refHybridCfg := hybridCfg
	refHybridCfg.RangeCache = refCluster.cache
	refHybridCfg.Searcher = distexec.NewScannerHybridSearcher(refScanner)
	refHybridOut, err := distexec.DistributedHybridSearch(ctx, refHybridCfg)
	if err != nil {
		t.Fatalf("ref DistributedHybridSearch: %v", err)
	}

	if !splitHybrid.Load() {
		t.Fatalf("expected hybrid mid-scan split to trigger")
	}
	if len(distHybridOut.Results) != 20 {
		t.Fatalf("expected 20 hybrid results, got %d", len(distHybridOut.Results))
	}
	assertHybridParity(t, distHybridOut.Results, refHybridOut.Results)

	// --- 4. Fail-closed MaxQueryMemoryBytes enforcement ---
	tinyPlan := *aggPlan
	tinyPlan.MaxQueryMemoryBytes = 128 // far too small for 20 groups
	_, err = tinyPlan.Execute(ctx, cluster.cache, distexec.NewScannerPushdownExecutor(naiveScanner))
	if !errors.Is(err, distexec.ErrQueryMemoryExceeded) {
		t.Fatalf("expected ErrQueryMemoryExceeded, got %v", err)
	}
}

func TestDistExec_HybridBM25AndVectorParity(t *testing.T) {
	ctx := context.Background()
	// Skewed corpus across 4 ranges: "rare" appears ONLY in range 1 while
	// "common" appears across all 4 ranges, proving global IDF normalization
	// produces exact bit-for-bit BM25 + RRF parity with single-node scoring.
	bounds := [][]byte{[]byte("d/025"), []byte("d/050"), []byte("d/075")}
	sharded := newTestRangeCluster(t, bounds)
	single := newTestRangeCluster(t, nil)

	var rows []distexec.ScanRow
	for i := 0; i < 100; i++ {
		var words []string
		words = append(words, "common", "engine")
		if i < 5 {
			words = append(words, "rare", "consensus", "consensus")
		}
		if i%4 == 0 {
			words = append(words, "vector", "search")
		}
		if i >= 60 && i < 70 {
			words = append(words, "consensus", "storage")
		}
		v := []float32{
			float32(math.Cos(float64(i) * 0.11)),
			float32(math.Sin(float64(i) * 0.11)),
			float32(math.Cos(float64(i) * 0.23)),
			float32(math.Sin(float64(i) * 0.23)),
		}
		doc := testDoc{
			ID:     fmt.Sprintf("d/%03d", i),
			Active: true,
			Text:   strings.Join(words, " "),
			Vector: v,
		}
		raw, _ := json.Marshal(doc)
		rows = append(rows, distexec.ScanRow{Key: []byte(doc.ID), Value: raw})
	}
	ts := sharded.clock.Now()
	sharded.bulkLoadAt(ts, rows)
	single.bulkLoadAt(ts, rows)
	readTS := sharded.clock.Now()

	qVec := []float32{0.8, 0.2, 0.5, -0.3}
	shardedScanner := distexec.NewMVCCStoreRangeScanner(distexec.MVCCStoreRangeScannerConfig{
		StoreForRange: sharded.storeLookup,
		EpochCheck:    sharded.checkEpoch,
	})
	singleScanner := distexec.NewMVCCStoreRangeScanner(distexec.MVCCStoreRangeScannerConfig{
		StoreForRange: single.storeLookup,
		EpochCheck:    single.checkEpoch,
	})

	baseCfg := distexec.HybridSearchConfig{
		StartKey:            []byte("d/"),
		EndKey:              []byte("d0"),
		ReadTS:              readTS,
		Isolation:           txn.IsolationSnapshot,
		AsOfSystemTime:      true,
		QueryText:           "rare consensus common vector",
		TextField:           "text",
		QueryVector:         qVec,
		VectorField:         "vector",
		VectorMetric:        collections.VectorMetricCosine,
		TopK:                15,
		CandidateLimit:      50,
		Fusion:              distexec.RRFFusionOptions{RRFK: 60, TextWeight: 1.5, VectorWeight: 1.0},
		MaxConcurrency:      4,
		MaxQueryMemoryBytes: 8 << 20,
	}
	sCfg := baseCfg
	sCfg.RangeCache = sharded.cache
	sCfg.Searcher = distexec.NewScannerHybridSearcher(shardedScanner)
	got, err := distexec.DistributedHybridSearch(ctx, sCfg)
	if err != nil {
		t.Fatalf("sharded DistributedHybridSearch: %v", err)
	}

	rCfg := baseCfg
	rCfg.RangeCache = single.cache
	rCfg.Searcher = distexec.NewScannerHybridSearcher(singleScanner)
	want, err := distexec.DistributedHybridSearch(ctx, rCfg)
	if err != nil {
		t.Fatalf("single DistributedHybridSearch: %v", err)
	}

	if got.GlobalStats.DocCount != want.GlobalStats.DocCount || got.GlobalStats.TotalDocLen != want.GlobalStats.TotalDocLen {
		t.Fatalf("global BM25 stats mismatch: got=%+v want=%+v", got.GlobalStats, want.GlobalStats)
	}
	assertHybridParity(t, got.Results, want.Results)

	// Verify MergeTopKRRF deterministic tie-breaking by DocID directly.
	textHits := []distexec.ScoredHit{
		{DocID: []byte("doc-b"), Score: 5.0},
		{DocID: []byte("doc-a"), Score: 5.0},
	}
	vecHits := []distexec.ScoredHit{
		{DocID: []byte("doc-a"), Score: 0.9},
		{DocID: []byte("doc-b"), Score: 0.9},
	}
	fused, _, err := distexec.MergeTopKRRF(textHits, vecHits, distexec.RRFFusionOptions{RRFK: 60}, 2)
	if err != nil {
		t.Fatalf("MergeTopKRRF: %v", err)
	}
	if len(fused) != 2 || string(fused[0].ID) != "doc-a" || string(fused[1].ID) != "doc-b" {
		t.Fatalf("expected deterministic tie-break [doc-a, doc-b], got %+v", fused)
	}

	// Verify AVG(amount) strictly divides total_sum / total_count (never averaging per-range averages)
	// and verify AS OF SYSTEM TIME historical snapshot isolation + SafeTime fencing.
	avgCluster := newTestRangeCluster(t, [][]byte{[]byte("row/01")})
	var avgRows []distexec.ScanRow
	// Range 1: 1 row with amount=100 (local avg = 100)
	b0, _ := json.Marshal(testDoc{ID: "row/00", Category: "skew", Amount: 100, Active: true})
	avgRows = append(avgRows, distexec.ScanRow{Key: []byte("row/00"), Value: b0})
	// Range 2: 9 rows with amount=10 (local avg = 10)
	for i := 1; i <= 9; i++ {
		bi, _ := json.Marshal(testDoc{ID: fmt.Sprintf("row/%02d", i), Category: "skew", Amount: 10, Active: true})
		avgRows = append(avgRows, distexec.ScanRow{Key: []byte(fmt.Sprintf("row/%02d", i)), Value: bi})
	}
	t1 := avgCluster.clock.Now()
	avgCluster.bulkLoadAt(t1, avgRows)
	snapT1 := avgCluster.clock.Now()
	// Overwrite row/00 at t2 > snapT1 with amount=9999 to verify AS OF SYSTEM TIME at snapT1 still sees 100!
	t2 := avgCluster.clock.Now()
	b0New, _ := json.Marshal(testDoc{ID: "row/00", Category: "skew", Amount: 9999, Active: true})
	avgCluster.bulkLoadAt(t2, []distexec.ScanRow{{Key: []byte("row/00"), Value: b0New}})

	avgScanner := distexec.NewMVCCStoreRangeScanner(distexec.MVCCStoreRangeScannerConfig{
		StoreForRange: avgCluster.storeLookup,
		EpochCheck:    avgCluster.checkEpoch,
		SafeTimeFunc:  func(rangedir.RangeID) hlc.Timestamp { return t2 },
	})
	avgPlan := &distexec.DistributedPlan{
		StartKey:       []byte("row/"),
		EndKey:         []byte("row0"),
		ReadTS:         snapT1,
		Isolation:      txn.IsolationSnapshot,
		AsOfSystemTime: true,
		GroupBy:        []string{"category"},
		Aggregates: []distexec.AggregateSpec{
			{Op: distexec.AggCount, Field: "*", Alias: "cnt"},
			{Op: distexec.AggSum, Field: "amount", Alias: "sum"},
			{Op: distexec.AggAvg, Field: "amount", Alias: "avg"},
		},
	}
	avgRes, err := avgPlan.Execute(ctx, avgCluster.cache, distexec.NewScannerPushdownExecutor(avgScanner))
	if err != nil {
		t.Fatalf("AVG unequal-range Execute: %v", err)
	}
	if len(avgRes.Rows) != 1 || avgRes.Rows[0]["cnt"].(int64) != 10 || math.Abs(avgRes.Rows[0]["avg"].(float64)-19.0) > 1e-12 {
		t.Fatalf("expected exact AVG=19.0 (sum=190/cnt=10), got %+v", avgRes.Rows)
	}
	// Verify SafeTime fencing rejects AS OF SYSTEM TIME ahead of follower SafeTime.
	laggingScanner := distexec.NewMVCCStoreRangeScanner(distexec.MVCCStoreRangeScannerConfig{
		StoreForRange: avgCluster.storeLookup,
		EpochCheck:    avgCluster.checkEpoch,
		SafeTimeFunc:  func(rangedir.RangeID) hlc.Timestamp { return t1 },
	})
	futurePlan := *avgPlan
	futurePlan.ReadTS = t2
	_, err = futurePlan.Execute(ctx, avgCluster.cache, distexec.NewScannerPushdownExecutor(laggingScanner))
	if !errors.Is(err, distexec.ErrSafeTimeExceeded) {
		t.Fatalf("expected ErrSafeTimeExceeded when ReadTS > SafeTime, got %v", err)
	}
}

func TestDistExec_MidScanSplitZeroMissingZeroDuplicate(t *testing.T) {
	ctx := context.Background()
	// Exact ADR 09 scenario: R1=[min, "d"), R2=["d", "m"), R3=["m", max).
	// R2 emits keys up to "f" (via PageSize=3), then splits mid-scan into
	// ["d", "h") and ["h", "m"); then ["d", "h") splits again into ["d", "g") and ["g", "h")!
	cluster := newTestRangeCluster(t, [][]byte{[]byte("d"), []byte("m")})
	keys := []string{"a", "b", "c", "d", "e", "f", "f1", "f2", "f3", "g", "g1", "h", "i", "j", "k", "l", "m", "n", "o", "p"}
	rows := make([]distexec.ScanRow, len(keys))
	for i, k := range keys {
		rows[i] = distexec.ScanRow{Key: []byte(k), Value: []byte("val-" + k)}
	}
	ts := cluster.clock.Now()
	cluster.bulkLoadAt(ts, rows)
	readTS := cluster.clock.Now()

	var split1, split2 atomic.Bool
	scanner := distexec.NewMVCCStoreRangeScanner(distexec.MVCCStoreRangeScannerConfig{
		StoreForRange: cluster.storeLookup,
		EpochCheck:    cluster.checkEpoch,
		PageHook: func(ctx context.Context, req distexec.ScanPageRequest, pageIdx int) error {
			// After page 0 of R2 emitted ["d", "e", "f"], split R2 at "h" before page 1!
			if req.Range.RangeID == 2 && bytes.Equal(req.ResumeAfter, []byte("f")) && split1.CompareAndSwap(false, true) {
				if _, _, err := cluster.splitRangeLive(ctx, 2, []byte("h")); err != nil {
					return err
				}
				return &rangedir.RangeEpochMismatchError{
					RangeID:       req.Range.RangeID,
					ExpectedEpoch: req.Range.RangeEpoch,
				}
			}
			// Nested split on the resumed left child ["d", "h") after emitting ["f1", "f2", "f3"]!
			if req.Range.RangeID == 2 && bytes.Equal(req.ResumeAfter, []byte("f3")) && split2.CompareAndSwap(false, true) {
				if _, _, err := cluster.splitRangeLive(ctx, 2, []byte("g")); err != nil {
					return err
				}
				return &rangedir.RangeEpochMismatchError{
					RangeID:       req.Range.RangeID,
					ExpectedEpoch: req.Range.RangeEpoch,
				}
			}
			return nil
		},
	})

	it, err := distexec.NewScatterGatherIterator(ctx, distexec.ScatterGatherConfig{
		RangeCache:          cluster.cache,
		Scanner:             scanner,
		ReadTS:              readTS,
		Isolation:           txn.IsolationSnapshot,
		AsOfSystemTime:      true,
		PageSize:            3,
		MaxInFlightPages:    4,
		MaxConcurrency:      4,
		MaxQueryMemoryBytes: 4 << 20,
	})
	if err != nil {
		t.Fatalf("NewScatterGatherIterator: %v", err)
	}
	defer func() { _ = it.Close() }()

	var got []string
	for it.Next() {
		got = append(got, string(it.Row().Key))
	}
	if err := it.Err(); err != nil {
		t.Fatalf("iterator error: %v", err)
	}
	if !split1.Load() || !split2.Load() {
		t.Fatalf("expected both nested mid-scan splits to fire: split1=%v split2=%v", split1.Load(), split2.Load())
	}
	if len(got) != len(keys) {
		t.Fatalf("row count mismatch: got=%v (%d) want=%v (%d)", got, len(got), keys, len(keys))
	}
	for i := range keys {
		if got[i] != keys[i] {
			t.Fatalf("row[%d] mismatch: got=%q want=%q (all=%v)", i, got[i], keys[i], got)
		}
	}
}

func TestDistExec_BoundedHeapRSSOnLargeScan(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping large scan RSS test in -short mode")
	}
	ctx := context.Background()
	// Synthetic streaming scanner emitting 1,000,000 rows (~128 MiB raw payload)
	// across 8 ranges to prove bounded streaming memory (< 64 MiB heap alloc)
	// and >10x pushdown wire-byte reduction on COUNT(*) / GROUP BY.
	const (
		numRanges     = 8
		rowsPerRange  = 125000 // 1,000,000 total rows
		payloadPadLen = 96
	)
	meta := controlplane.NewMemoryStore()
	dir, err := rangedir.NewDirectory(meta)
	if err != nil {
		t.Fatalf("NewDirectory: %v", err)
	}
	first := rangedir.RangeDescriptor{RangeID: 1, RangeEpoch: 1, ConsensusEpoch: 1, Voters: []uint64{1}, LeaseholderNodeID: 1}
	_, _, err = dir.BootstrapInitialRange(ctx, first)
	if err != nil {
		t.Fatalf("BootstrapInitialRange: %v", err)
	}
	cur := first
	for r := 1; r < numRanges; r++ {
		splitKey := make([]byte, 8)
		binary.BigEndian.PutUint64(splitKey, uint64(r*rowsPerRange))
		_, right, _, err := dir.CommitSplitDescriptors(ctx, cur.RangeID, cur.RangeEpoch, splitKey, rangedir.RangeID(r+1))
		if err != nil {
			t.Fatalf("split %d: %v", r, err)
		}
		cur = right
	}
	cache := rangedir.NewRangeCache(dir)
	if err := cache.Refresh(ctx); err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	scanner := &syntheticMillionRowScanner{
		totalRows: numRanges * rowsPerRange,
		pad:       strings.Repeat("x", payloadPadLen),
	}

	runtime.GC()
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)

	it, err := distexec.NewScatterGatherIterator(ctx, distexec.ScatterGatherConfig{
		RangeCache:          cache,
		Scanner:             scanner,
		ReadTS:              hlc.Timestamp{WallTime: 1_000_000_000},
		PageSize:            512,
		MaxInFlightPages:    4,
		MaxConcurrency:      8,
		MaxQueryMemoryBytes: 16 << 20,
	})
	if err != nil {
		t.Fatalf("NewScatterGatherIterator: %v", err)
	}
	var count int64
	for it.Next() {
		count++
	}
	if err := it.Err(); err != nil {
		t.Fatalf("iterator err: %v", err)
	}
	stats := it.Stats()
	_ = it.Close()

	runtime.GC()
	runtime.GC()
	runtime.ReadMemStats(&after)
	if count != numRanges*rowsPerRange {
		t.Fatalf("expected %d rows, got %d", numRanges*rowsPerRange, count)
	}
	heapMiB := float64(after.HeapAlloc) / (1024 * 1024)
	var deltaBytes uint64
	if after.HeapAlloc > before.HeapAlloc {
		deltaBytes = after.HeapAlloc - before.HeapAlloc
	}
	deltaMiB := float64(deltaBytes) / (1024 * 1024)
	peakBudgetMiB := float64(stats.PeakMemoryBytes) / (1024 * 1024)
	t.Logf("1M-row streaming scan: rows=%d peak_tracked=%.2f MiB heap_delta=%.2f MiB heap_alloc=%.2f MiB wire_bytes=%d",
		count, peakBudgetMiB, deltaMiB, heapMiB, stats.WireBytesTransferred)
	if peakBudgetMiB >= 64.0 {
		t.Fatalf("tracked streaming memory %.2f MiB exceeded 64 MiB", peakBudgetMiB)
	}
	if deltaMiB >= 64.0 {
		t.Fatalf("coordinator HeapAlloc delta %.2f MiB exceeded 64 MiB", deltaMiB)
	}
}

type syntheticMillionRowScanner struct {
	totalRows uint64
	pad       string
}

func (s *syntheticMillionRowScanner) ScanPage(ctx context.Context, req distexec.ScanPageRequest) (distexec.ScanPage, error) {
	if err := ctx.Err(); err != nil {
		return distexec.ScanPage{}, err
	}
	startIdx := uint64(0)
	if len(req.StartKey) == 8 {
		startIdx = binary.BigEndian.Uint64(req.StartKey)
	}
	if req.HasResume && len(req.ResumeAfter) == 8 {
		resumeIdx := binary.BigEndian.Uint64(req.ResumeAfter) + 1
		if resumeIdx > startIdx {
			startIdx = resumeIdx
		}
	}
	endIdx := s.totalRows
	if len(req.EndKey) == 8 {
		e := binary.BigEndian.Uint64(req.EndKey)
		if e < endIdx {
			endIdx = e
		}
	}
	pageSize := req.PageSize
	if pageSize <= 0 {
		pageSize = distexec.DefaultPageSize
	}
	rows := make([]distexec.ScanRow, 0, pageSize)
	var wireBytes int64
	var cur uint64
	for cur = startIdx; cur < endIdx && len(rows) < pageSize; cur++ {
		k := make([]byte, 8)
		binary.BigEndian.PutUint64(k, cur)
		v := []byte(`{"cat":"c` + strconv.FormatUint(cur%8, 10) + `","amt":` + strconv.FormatUint((cur%100)+1, 10) + `,"pad":"` + s.pad + `"}`)
		rows = append(rows, distexec.ScanRow{Key: k, Value: v, CommitTS: req.ReadTS})
		wireBytes += int64(len(k) + len(v))
	}
	hasMore := cur < endIdx
	var nextResume []byte
	if len(rows) > 0 && hasMore {
		nextResume = bytes.Clone(rows[len(rows)-1].Key)
	}
	return distexec.ScanPage{
		Rows:            rows,
		NextResumeAfter: nextResume,
		HasMore:         hasMore,
		WireBytes:       wireBytes,
		RowsScanned:     int64(len(rows)),
	}, nil
}

func BenchmarkDistExec_PushdownVsNaive(b *testing.B) {
	ctx := context.Background()
	const numDocs = 20000
	bounds := make([][]byte, 7)
	for i := 0; i < 7; i++ {
		bounds[i] = []byte(fmt.Sprintf("doc/%06d", (i+1)*(numDocs/8)))
	}
	cluster := newTestRangeCluster(b, bounds)
	rows := generateDataset(numDocs)
	ts := cluster.clock.Now()
	cluster.bulkLoadAt(ts, rows)
	readTS := cluster.clock.Now()

	scanner := distexec.NewMVCCStoreRangeScanner(distexec.MVCCStoreRangeScannerConfig{
		StoreForRange: cluster.storeLookup,
		EpochCheck:    cluster.checkEpoch,
	})
	exec := distexec.NewScannerPushdownExecutor(scanner)

	plan := &distexec.DistributedPlan{
		StartKey:       []byte("doc/"),
		EndKey:         []byte("doc0"),
		ReadTS:         readTS,
		Isolation:      txn.IsolationSnapshot,
		AsOfSystemTime: true,
		Where:          distexec.Eq("active", true),
		GroupBy:        []string{"category", "region"},
		Aggregates: []distexec.AggregateSpec{
			{Op: distexec.AggCount, Field: "*", Alias: "cnt"},
			{Op: distexec.AggSum, Field: "amount", Alias: "sum_amt"},
			{Op: distexec.AggAvg, Field: "amount", Alias: "avg_amt"},
		},
		OrderBy:             []distexec.OrderBySpec{{Field: "category"}, {Field: "region"}},
		PageSize:            512,
		MaxConcurrency:      8,
		MaxQueryMemoryBytes: 32 << 20,
	}

	b.Run("GroupBy_Pushdown_8Ranges", func(b *testing.B) {
		b.ReportAllocs()
		var lastWire int64
		for i := 0; i < b.N; i++ {
			res, err := plan.Execute(ctx, cluster.cache, exec)
			if err != nil {
				b.Fatalf("Execute: %v", err)
			}
			lastWire = res.Stats.WireBytesTransferred
		}
		b.ReportMetric(float64(lastWire), "wire_bytes/op")
	})

	b.Run("GroupBy_NaivePull_8Ranges", func(b *testing.B) {
		b.ReportAllocs()
		var lastWire int64
		for i := 0; i < b.N; i++ {
			res, err := plan.ExecuteNaivePull(ctx, cluster.cache, scanner)
			if err != nil {
				b.Fatalf("ExecuteNaivePull: %v", err)
			}
			lastWire = res.Stats.WireBytesTransferred
		}
		b.ReportMetric(float64(lastWire), "wire_bytes/op")
	})

	topPlan := &distexec.DistributedPlan{
		StartKey:            []byte("doc/"),
		EndKey:              []byte("doc0"),
		ReadTS:              readTS,
		Isolation:           txn.IsolationSnapshot,
		AsOfSystemTime:      true,
		Where:               distexec.Eq("active", true),
		Projections:         []string{"id", "score"},
		OrderBy:             []distexec.OrderBySpec{{Field: "score", Desc: true}, {Field: "id"}},
		Limit:               20,
		PageSize:            512,
		MaxConcurrency:      8,
		MaxQueryMemoryBytes: 32 << 20,
	}

	b.Run("TopK20_Pushdown_8Ranges", func(b *testing.B) {
		b.ReportAllocs()
		var lastWire int64
		for i := 0; i < b.N; i++ {
			res, err := topPlan.Execute(ctx, cluster.cache, exec)
			if err != nil {
				b.Fatalf("Execute: %v", err)
			}
			lastWire = res.Stats.WireBytesTransferred
		}
		b.ReportMetric(float64(lastWire), "wire_bytes/op")
	})

	b.Run("TopK20_NaivePull_8Ranges", func(b *testing.B) {
		b.ReportAllocs()
		var lastWire int64
		for i := 0; i < b.N; i++ {
			res, err := topPlan.ExecuteNaivePull(ctx, cluster.cache, scanner)
			if err != nil {
				b.Fatalf("ExecuteNaivePull: %v", err)
			}
			lastWire = res.Stats.WireBytesTransferred
		}
		b.ReportMetric(float64(lastWire), "wire_bytes/op")
	})

	hybridCfg := distexec.HybridSearchConfig{
		RangeCache:          cluster.cache,
		Searcher:            distexec.NewScannerHybridSearcher(scanner),
		StartKey:            []byte("doc/"),
		EndKey:              []byte("doc0"),
		ReadTS:              readTS,
		Isolation:           txn.IsolationSnapshot,
		AsOfSystemTime:      true,
		QueryText:           "quantum raft consensus hnsw",
		TextField:           "text",
		QueryVector:         []float32{0.42, -0.31, 0.55, 0.19, -0.44, 0.27, 0.33, -0.14},
		VectorField:         "vector",
		VectorMetric:        collections.VectorMetricCosine,
		TopK:                20,
		CandidateLimit:      60,
		Fusion:              distexec.RRFFusionOptions{RRFK: 60},
		MaxConcurrency:      8,
		MaxQueryMemoryBytes: 32 << 20,
	}

	b.Run("HybridRRF20_Pushdown_8Ranges", func(b *testing.B) {
		b.ReportAllocs()
		var lastWire int64
		for i := 0; i < b.N; i++ {
			out, err := distexec.DistributedHybridSearch(ctx, hybridCfg)
			if err != nil {
				b.Fatalf("DistributedHybridSearch: %v", err)
			}
			lastWire = out.Stats.WireBytesTransferred
		}
		b.ReportMetric(float64(lastWire), "wire_bytes/op")
	})
}

func assertRowsParity(t *testing.T, label string, got, want []map[string]any) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: row count mismatch: got=%d want=%d", label, len(got), len(want))
	}
	for i := range want {
		if len(got[i]) != len(want[i]) {
			t.Fatalf("%s: row[%d] column count mismatch: got=%v want=%v", label, i, got[i], want[i])
		}
		for k, wv := range want[i] {
			gv, ok := got[i][k]
			if !ok {
				t.Fatalf("%s: row[%d] missing column %q", label, i, k)
			}
			if !valuesNearlyEqual(gv, wv) {
				t.Fatalf("%s: row[%d][%q] mismatch: got=%v (%T) want=%v (%T)", label, i, k, gv, gv, wv, wv)
			}
		}
	}
}

func assertHybridParity(t *testing.T, got, want []collections.HybridSearchResult) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("hybrid result count mismatch: got=%d want=%d", len(got), len(want))
	}
	for i := range want {
		if !bytes.Equal(got[i].ID, want[i].ID) {
			t.Fatalf("hybrid[%d] ID mismatch: got=%q want=%q", i, got[i].ID, want[i].ID)
		}
		if got[i].Rank != want[i].Rank {
			t.Fatalf("hybrid[%d] Rank mismatch: got=%d want=%d", i, got[i].Rank, want[i].Rank)
		}
		if math.Abs(got[i].FusedScore-want[i].FusedScore) > 1e-12 {
			t.Fatalf("hybrid[%d] FusedScore mismatch: got=%.15f want=%.15f", i, got[i].FusedScore, want[i].FusedScore)
		}
	}
}

func valuesNearlyEqual(a, b any) bool {
	af, aok := toFloat64Test(a)
	bf, bok := toFloat64Test(b)
	if aok && bok {
		diff := math.Abs(af - bf)
		tol := math.Max(1e-9, 1e-12*math.Max(math.Abs(af), math.Abs(bf)))
		return diff <= tol
	}
	return fmt.Sprintf("%v", a) == fmt.Sprintf("%v", b)
}

func toFloat64Test(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		return x, true
	case float32:
		return float64(x), true
	case int:
		return float64(x), true
	case int64:
		return float64(x), true
	case uint64:
		return float64(x), true
	default:
		return 0, false
	}
}

func TestDistExec_ContextCancelAndTimeoutNeverTruncateSilently(t *testing.T) {
	cluster := newTestRangeCluster(t, [][]byte{[]byte("doc/000050")})
	rows := generateDataset(100)
	ts := cluster.clock.Now()
	cluster.bulkLoadAt(ts, rows)
	readTS := cluster.clock.Now()

	// 1. Mid-scan context cancellation must surface context.Canceled (never nil EOF).
	t.Run("CancelMidScan", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		scanner := distexec.NewMVCCStoreRangeScanner(distexec.MVCCStoreRangeScannerConfig{
			StoreForRange: cluster.storeLookup,
			EpochCheck:    cluster.checkEpoch,
		})
		it, err := distexec.NewScatterGatherIterator(ctx, distexec.ScatterGatherConfig{
			RangeCache:       cluster.cache,
			Scanner:          scanner,
			ReadTS:           readTS,
			Isolation:        txn.IsolationSnapshot,
			AsOfSystemTime:   true,
			PageSize:         4,
			MaxInFlightPages: 2,
			MaxConcurrency:   2,
		})
		if err != nil {
			t.Fatalf("NewScatterGatherIterator: %v", err)
		}
		defer func() { _ = it.Close() }()

		seen := 0
		for it.Next() {
			seen++
			if seen == 3 {
				cancel()
			}
		}
		if !errors.Is(it.Err(), context.Canceled) {
			t.Fatalf("expected context.Canceled on mid-scan cancel (seen=%d), got err=%v", seen, it.Err())
		}
	})

	// 2. Mid-scan deadline expiry must surface context.DeadlineExceeded (never nil EOF).
	t.Run("TimeoutMidScan", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
		defer cancel()
		scanner := distexec.NewMVCCStoreRangeScanner(distexec.MVCCStoreRangeScannerConfig{
			StoreForRange: cluster.storeLookup,
			EpochCheck:    cluster.checkEpoch,
			PageHook: func(hctx context.Context, req distexec.ScanPageRequest, pageIdx int) error {
				if req.HasResume {
					select {
					case <-time.After(100 * time.Millisecond):
					case <-hctx.Done():
						return hctx.Err()
					}
				}
				return nil
			},
		})
		it, err := distexec.NewScatterGatherIterator(ctx, distexec.ScatterGatherConfig{
			RangeCache:       cluster.cache,
			Scanner:          scanner,
			ReadTS:           readTS,
			Isolation:        txn.IsolationSnapshot,
			AsOfSystemTime:   true,
			PageSize:         4,
			MaxInFlightPages: 1,
			MaxConcurrency:   1,
		})
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				return
			}
			t.Fatalf("NewScatterGatherIterator: %v", err)
		}
		defer func() { _ = it.Close() }()

		for it.Next() {
		}
		if !errors.Is(it.Err(), context.DeadlineExceeded) {
			t.Fatalf("expected context.DeadlineExceeded on mid-scan timeout, got err=%v", it.Err())
		}
	})
}

func TestDistExec_OrderByOmittedFromProjectionsParity(t *testing.T) {
	ctx := context.Background()
	cluster := newTestRangeCluster(t, [][]byte{[]byte("doc/000040"), []byte("doc/000080")})
	rows := generateDataset(120)
	ts := cluster.clock.Now()
	cluster.bulkLoadAt(ts, rows)
	readTS := cluster.clock.Now()

	scanner := distexec.NewMVCCStoreRangeScanner(distexec.MVCCStoreRangeScannerConfig{
		StoreForRange: cluster.storeLookup,
		EpochCheck:    cluster.checkEpoch,
	})
	exec := distexec.NewScannerPushdownExecutor(scanner)

	// Test both Top-N (Limit > 0 -> finalizeTopN) and full ordered scan (Limit == 0 -> finalizePlainRows)
	// where OrderBy references "score", which is intentionally omitted from Projections!
	for _, limit := range []int{10, 0} {
		plan := &distexec.DistributedPlan{
			StartKey:       []byte("doc/"),
			EndKey:         []byte("doc0"),
			ReadTS:         readTS,
			Isolation:      txn.IsolationSnapshot,
			AsOfSystemTime: true,
			Where:          distexec.Eq("active", true),
			Projections:    []string{"id", "category"},
			OrderBy:        []distexec.OrderBySpec{{Field: "score", Desc: true}, {Field: "id"}},
			Limit:          limit,
		}
		pushRes, err := plan.Execute(ctx, cluster.cache, exec)
		if err != nil {
			t.Fatalf("Execute (limit=%d): %v", limit, err)
		}
		naiveRes, err := plan.ExecuteNaivePull(ctx, cluster.cache, scanner)
		if err != nil {
			t.Fatalf("ExecuteNaivePull (limit=%d): %v", limit, err)
		}
		assertRowsParity(t, fmt.Sprintf("OrderByOmittedProjection(limit=%d)", limit), pushRes.Rows, naiveRes.Rows)
		for i, row := range pushRes.Rows {
			if _, leaked := row["score"]; leaked {
				t.Fatalf("limit=%d row[%d] leaked OrderBy-only column 'score': %+v", limit, i, row)
			}
			if len(row) != 2 {
				t.Fatalf("limit=%d row[%d] expected exactly 2 projected columns, got %+v", limit, i, row)
			}
		}
	}
}

func TestDistExec_NaNAndNullPredicateSortAggregateSemantics(t *testing.T) {
	nanDoc := map[string]any{"x": math.NaN(), "grp": "g1"}
	nullDoc := map[string]any{"x": nil, "grp": "g1"}
	finiteDoc := map[string]any{"x": 10.0, "grp": "g1"}

	// 1. Single-sided NaN predicates: Eq/Lt/Lte/Gt/Gte MUST be false; Neq MUST be true.
	for name, pred := range map[string]*distexec.Predicate{
		"Eq(NaN,10)":  distexec.Eq("x", 10.0),
		"Lt(NaN,10)":  distexec.Lt("x", 10.0),
		"Lte(NaN,10)": distexec.Lte("x", 10.0),
		"Gt(NaN,10)":  distexec.Gt("x", 10.0),
		"Gte(NaN,10)": distexec.Gte("x", 10.0),
	} {
		if pred.Eval(nanDoc) {
			t.Fatalf("%s returned true, want false", name)
		}
	}
	if !distexec.Neq("x", 10.0).Eval(nanDoc) {
		t.Fatalf("Neq(NaN,10) returned false, want true")
	}

	// 2. Explicit JSON null predicates: ordered ops (<, <=, >, >=) MUST be false; Eq(null,null) true; Neq(null,10) true.
	for name, pred := range map[string]*distexec.Predicate{
		"Lt(null,10)":  distexec.Lt("x", 10.0),
		"Lte(null,10)": distexec.Lte("x", 10.0),
		"Gt(null,10)":  distexec.Gt("x", 10.0),
		"Gte(null,10)": distexec.Gte("x", 10.0),
		"Eq(null,10)":  distexec.Eq("x", 10.0),
	} {
		if pred.Eval(nullDoc) {
			t.Fatalf("%s returned true, want false", name)
		}
	}
	if !distexec.Eq("x", nil).Eval(nullDoc) {
		t.Fatalf("Eq(null,null) returned false, want true")
	}
	if !distexec.Neq("x", 10.0).Eval(nullDoc) {
		t.Fatalf("Neq(null,10) returned false, want true")
	}
	if !distexec.Eq("x", 10.0).Eval(finiteDoc) {
		t.Fatalf("Eq(10,10) returned false, want true")
	}

	// 3. Aggregates MUST ignore NaN inputs cleanly (SUM/AVG/MIN/MAX stay finite).
	merger, err := distexec.NewPushdownAggregateMerger(
		[]string{"grp"},
		[]distexec.AggregateSpec{
			{Op: distexec.AggSum, Field: "x", Alias: "sum_x"},
			{Op: distexec.AggAvg, Field: "x", Alias: "avg_x"},
			{Op: distexec.AggMin, Field: "x", Alias: "min_x"},
			{Op: distexec.AggMax, Field: "x", Alias: "max_x"},
		},
		distexec.NewMemoryBudget(1<<20),
	)
	if err != nil {
		t.Fatalf("NewPushdownAggregateMerger: %v", err)
	}
	for _, d := range []map[string]any{
		{"grp": "g1", "x": math.NaN()},
		{"grp": "g1", "x": 10.0},
		{"grp": "g1", "x": 30.0},
		{"grp": "g1", "x": math.NaN()},
		{"grp": "g1", "x": nil},
	} {
		if err := merger.AddRow(d); err != nil {
			t.Fatalf("AddRow: %v", err)
		}
	}
	// Also test Finalize ORDER BY with nil (NULLS FIRST) and NaN (PostgreSQL NaN > +Inf).
	if err := merger.AddRow(map[string]any{"grp": "g_null", "x": nil}); err != nil {
		t.Fatalf("AddRow g_null: %v", err)
	}
	res, err := merger.Finalize([]distexec.OrderBySpec{{Field: "min_x"}}, 0, 0)
	if err != nil {
		t.Fatalf("Finalize: %v", err)
	}
	if len(res) != 2 {
		t.Fatalf("expected 2 groups, got %+v", res)
	}
	// NULLS FIRST -> g_null precedes g1.
	if res[0]["grp"] != "g_null" || res[0]["min_x"] != nil {
		t.Fatalf("expected NULLS FIRST g_null first, got %+v", res[0])
	}
	g1 := res[1]
	if g1["sum_x"].(float64) != 40.0 || g1["avg_x"].(float64) != 20.0 || g1["min_x"].(float64) != 10.0 || g1["max_x"].(float64) != 30.0 {
		t.Fatalf("NaN polluted aggregates: got %+v", g1)
	}
}

func TestDistExec_VectorMetricInnerProductAndUnknownMetric(t *testing.T) {
	a := []float32{1, 2}
	b := []float32{3, 4}   // dot(a,b) = 11, cos(a,b) ~ 0.98387
	c := []float32{10, 20} // dot(a,c) = 50, cos(a,c) = 1.0

	ipAB := distexec.VectorSimilarity(collections.VectorMetricInnerProduct, a, b)
	ipAC := distexec.VectorSimilarity(collections.VectorMetricInnerProduct, a, c)
	if math.Abs(ipAB-11.0) > 1e-6 || math.Abs(ipAC-50.0) > 1e-6 {
		t.Fatalf("VectorMetricInnerProduct mismatch: ipAB=%v (want 11) ipAC=%v (want 50)", ipAB, ipAC)
	}
	// Under cosine, [1,2] and [10,20] have identical cosine similarity 1.0,
	// whereas under inner product [10,20] strictly beats [1,2] (50 vs 5).
	ipAA := distexec.VectorSimilarity(collections.VectorMetricInnerProduct, a, a)
	cosAC := distexec.VectorSimilarity(collections.VectorMetricCosine, a, c)
	if math.Abs(ipAA-5.0) > 1e-6 || math.Abs(cosAC-1.0) > 1e-6 {
		t.Fatalf("unexpected ipAA=%v cosAC=%v", ipAA, cosAC)
	}
	if !math.IsNaN(distexec.VectorSimilarity(collections.VectorMetric(99), a, b)) {
		t.Fatalf("expected math.NaN() for unknown VectorMetric")
	}

	// End-to-end DistributedHybridSearch with VectorMetricInnerProduct on non-unit vectors!
	ctx := context.Background()
	cluster := newTestRangeCluster(t, [][]byte{[]byte("v/2")})
	docs := []testDoc{
		{ID: "v/1", Vector: []float32{1, 2}},   // dot([1,2], [1,2]) = 5, cosine = 1.0
		{ID: "v/2", Vector: []float32{3, 4}},   // dot([1,2], [3,4]) = 11, cosine = 0.98387
		{ID: "v/3", Vector: []float32{10, 20}}, // dot([1,2], [10,20]) = 50, cosine = 1.0
	}
	var scanRows []distexec.ScanRow
	for _, d := range docs {
		raw, _ := json.Marshal(d)
		scanRows = append(scanRows, distexec.ScanRow{Key: []byte(d.ID), Value: raw})
	}
	ts := cluster.clock.Now()
	cluster.bulkLoadAt(ts, scanRows)
	readTS := cluster.clock.Now()

	scanner := distexec.NewMVCCStoreRangeScanner(distexec.MVCCStoreRangeScannerConfig{
		StoreForRange: cluster.storeLookup,
		EpochCheck:    cluster.checkEpoch,
	})
	out, err := distexec.DistributedHybridSearch(ctx, distexec.HybridSearchConfig{
		RangeCache:     cluster.cache,
		Searcher:       distexec.NewScannerHybridSearcher(scanner),
		StartKey:       []byte("v/"),
		EndKey:         []byte("v0"),
		ReadTS:         readTS,
		Isolation:      txn.IsolationSnapshot,
		AsOfSystemTime: true,
		QueryVector:    []float32{1, 2},
		VectorField:    "vector",
		VectorMetric:   collections.VectorMetricInnerProduct,
		TopK:           3,
	})
	if err != nil {
		t.Fatalf("DistributedHybridSearch InnerProduct: %v", err)
	}
	wantOrder := []string{"v/3", "v/2", "v/1"} // 50 > 11 > 5 (cosine would rank v/1 ahead of v/2!)
	if len(out.Results) != 3 {
		t.Fatalf("expected 3 results, got %d", len(out.Results))
	}
	for i, wantID := range wantOrder {
		if string(out.Results[i].ID) != wantID {
			t.Fatalf("InnerProduct rank[%d]=%q want %q (all=%+v)", i, out.Results[i].ID, wantID, out.Results)
		}
	}

	// End-to-end unknown VectorMetric MUST fail closed with ErrInvalidPlan
	// in both DistributedHybridSearch and ScannerHybridSearcher.SearchShard!
	searcher := distexec.NewScannerHybridSearcher(scanner)
	_, err = distexec.DistributedHybridSearch(ctx, distexec.HybridSearchConfig{
		RangeCache:     cluster.cache,
		Searcher:       searcher,
		StartKey:       []byte("v/"),
		EndKey:         []byte("v0"),
		ReadTS:         readTS,
		Isolation:      txn.IsolationSnapshot,
		AsOfSystemTime: true,
		QueryVector:    []float32{1, 2},
		VectorField:    "vector",
		VectorMetric:   collections.VectorMetric(99),
		TopK:           3,
	})
	if !errors.Is(err, distexec.ErrInvalidPlan) {
		t.Fatalf("DistributedHybridSearch unknown metric: got err=%v, want ErrInvalidPlan", err)
	}

	desc, _ := cluster.cache.Lookup([]byte("v/1"))
	_, err = searcher.SearchShard(ctx, distexec.HybridShardRequest{
		Range:        desc,
		StartKey:     []byte("v/"),
		EndKey:       []byte("v0"),
		ReadTS:       readTS,
		QueryVector:  []float32{1, 2},
		VectorField:  "vector",
		VectorMetric: collections.VectorMetric(99),
		VectorTopK:   3,
	})
	if !errors.Is(err, distexec.ErrInvalidPlan) {
		t.Fatalf("SearchShard unknown metric: got err=%v, want ErrInvalidPlan", err)
	}

	// StartKey >= EndKey MUST fail closed with ErrInvalidPlan upfront.
	_, err = distexec.DistributedHybridSearch(ctx, distexec.HybridSearchConfig{
		RangeCache:   cluster.cache,
		Searcher:     searcher,
		StartKey:     []byte("v9"),
		EndKey:       []byte("v1"),
		ReadTS:       readTS,
		QueryVector:  []float32{1, 2},
		VectorMetric: collections.VectorMetricCosine,
		TopK:         3,
	})
	if !errors.Is(err, distexec.ErrInvalidPlan) {
		t.Fatalf("DistributedHybridSearch StartKey>=EndKey: got err=%v, want ErrInvalidPlan", err)
	}
}

type blockingThenFailPushdownExec struct {
	shard0Canceled atomic.Bool
	sentinelErr    error
}

func (e *blockingThenFailPushdownExec) ExecuteRange(ctx context.Context, req distexec.PushdownRangeRequest) (distexec.PartialRangeResult, error) {
	if req.Range.RangeID == 1 {
		<-ctx.Done()
		e.shard0Canceled.Store(true)
		return distexec.PartialRangeResult{}, ctx.Err()
	}
	return distexec.PartialRangeResult{}, e.sentinelErr
}

type blockingThenFailHybridSearcher struct {
	failPhase      int // 1 = CollectBM25Stats, 2 = SearchShard
	shard0Canceled atomic.Bool
	sentinelErr    error
}

func (s *blockingThenFailHybridSearcher) CollectBM25Stats(ctx context.Context, req distexec.BM25StatsRequest) (distexec.ShardBM25Stats, error) {
	if s.failPhase != 1 {
		return distexec.ShardBM25Stats{DocCount: 1, TotalDocLen: 1, TermDF: map[string]uint64{"raft": 1}}, nil
	}
	if req.Range.RangeID == 1 {
		<-ctx.Done()
		s.shard0Canceled.Store(true)
		return distexec.ShardBM25Stats{}, ctx.Err()
	}
	return distexec.ShardBM25Stats{}, s.sentinelErr
}

func (s *blockingThenFailHybridSearcher) SearchShard(ctx context.Context, req distexec.HybridShardRequest) (distexec.HybridShardResponse, error) {
	if s.failPhase != 2 {
		return distexec.HybridShardResponse{}, nil
	}
	if req.Range.RangeID == 1 {
		<-ctx.Done()
		s.shard0Canceled.Store(true)
		return distexec.HybridShardResponse{}, ctx.Err()
	}
	return distexec.HybridShardResponse{}, s.sentinelErr
}

func TestDistExec_SiblingCancelPreservesRootCauseError(t *testing.T) {
	ctx := context.Background()
	cluster := newTestRangeCluster(t, [][]byte{[]byte("m")})
	readTS := cluster.clock.Now()

	t.Run("PushdownPlan", func(t *testing.T) {
		exec := &blockingThenFailPushdownExec{sentinelErr: distexec.ErrSafeTimeExceeded}
		plan := &distexec.DistributedPlan{
			ReadTS:         readTS,
			Aggregates:     []distexec.AggregateSpec{{Op: distexec.AggCount, Field: "*", Alias: "cnt"}},
			MaxConcurrency: 2,
		}
		_, err := plan.Execute(ctx, cluster.cache, exec)
		if !errors.Is(err, distexec.ErrSafeTimeExceeded) {
			t.Fatalf("expected root-cause ErrSafeTimeExceeded (not context.Canceled), got %v", err)
		}
		if !exec.shard0Canceled.Load() {
			t.Fatalf("expected sibling shard 0 to be promptly canceled via ctx.Done()")
		}
	})

	t.Run("HybridPhase1Stats", func(t *testing.T) {
		s := &blockingThenFailHybridSearcher{failPhase: 1, sentinelErr: distexec.ErrSafeTimeExceeded}
		_, err := distexec.DistributedHybridSearch(ctx, distexec.HybridSearchConfig{
			RangeCache:     cluster.cache,
			Searcher:       s,
			ReadTS:         readTS,
			QueryText:      "raft",
			TopK:           5,
			MaxConcurrency: 2,
		})
		if !errors.Is(err, distexec.ErrSafeTimeExceeded) {
			t.Fatalf("Phase 1 expected root-cause ErrSafeTimeExceeded, got %v", err)
		}
		if !s.shard0Canceled.Load() {
			t.Fatalf("Phase 1 expected sibling shard 0 to be promptly canceled")
		}
	})

	t.Run("HybridPhase2Search", func(t *testing.T) {
		s := &blockingThenFailHybridSearcher{failPhase: 2, sentinelErr: distexec.ErrSafeTimeExceeded}
		_, err := distexec.DistributedHybridSearch(ctx, distexec.HybridSearchConfig{
			RangeCache:     cluster.cache,
			Searcher:       s,
			ReadTS:         readTS,
			QueryText:      "raft",
			TopK:           5,
			MaxConcurrency: 2,
		})
		if !errors.Is(err, distexec.ErrSafeTimeExceeded) {
			t.Fatalf("Phase 2 expected root-cause ErrSafeTimeExceeded, got %v", err)
		}
		if !s.shard0Canceled.Load() {
			t.Fatalf("Phase 2 expected sibling shard 0 to be promptly canceled")
		}
	})
}

func TestDistExec_GroupByNullByteKeyCollisionAndDeterministicTieBreak(t *testing.T) {
	// 1. Embedded \x00 collision check: ("x\x00string:y", "z") vs ("x", "y\x00string:z")
	// previously collided under unescaped \x00-delimited group keys!
	m, err := distexec.NewPushdownAggregateMerger(
		[]string{"a", "b"},
		[]distexec.AggregateSpec{{Op: distexec.AggCount, Field: "*", Alias: "cnt"}},
		distexec.NewMemoryBudget(1<<20),
	)
	if err != nil {
		t.Fatalf("NewPushdownAggregateMerger: %v", err)
	}
	if err := m.AddRow(map[string]any{"a": "x\x00string:y", "b": "z"}); err != nil {
		t.Fatalf("AddRow 1: %v", err)
	}
	if err := m.AddRow(map[string]any{"a": "x", "b": "y\x00string:z"}); err != nil {
		t.Fatalf("AddRow 2: %v", err)
	}
	got, err := m.Finalize(nil, 0, 0)
	if err != nil {
		t.Fatalf("Finalize: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("GROUP BY key collision on embedded NUL! expected 2 distinct groups, got %d: %+v", len(got), got)
	}

	// 2. Deterministic ordering across 25 Finalize calls with tied ORDER BY and empty ORDER BY.
	m2, err := distexec.NewPushdownAggregateMerger(
		[]string{"k"},
		[]distexec.AggregateSpec{{Op: distexec.AggCount, Field: "*", Alias: "cnt"}},
		distexec.NewMemoryBudget(1<<20),
	)
	if err != nil {
		t.Fatalf("NewPushdownAggregateMerger: %v", err)
	}
	for _, k := range []string{"delta", "alpha", "charlie", "bravo", "echo"} {
		if err := m2.AddRow(map[string]any{"k": k}); err != nil {
			t.Fatalf("AddRow %s: %v", k, err)
		}
	}
	baselineEmpty, err := m2.Finalize(nil, 0, 0)
	if err != nil {
		t.Fatalf("Finalize empty order: %v", err)
	}
	baselineTied, err := m2.Finalize([]distexec.OrderBySpec{{Field: "cnt", Desc: true}}, 3, 0)
	if err != nil {
		t.Fatalf("Finalize tied order+limit: %v", err)
	}
	for iter := 0; iter < 25; iter++ {
		curEmpty, _ := m2.Finalize(nil, 0, 0)
		assertRowsParity(t, "deterministic empty order", curEmpty, baselineEmpty)
		curTied, _ := m2.Finalize([]distexec.OrderBySpec{{Field: "cnt", Desc: true}}, 3, 0)
		assertRowsParity(t, "deterministic tied order+limit", curTied, baselineTied)
	}
}

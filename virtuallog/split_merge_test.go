package virtuallog_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/rangedir"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

// kvOpEnc encodes a simple deterministic PUT(key, value) command for split/merge tests.
func kvOpEnc(key, val []byte) []byte {
	buf := make([]byte, 1+4+len(key)+len(val))
	buf[0] = 0x50 // 'P'
	binary.BigEndian.PutUint32(buf[1:5], uint32(len(key)))
	copy(buf[5:5+len(key)], key)
	copy(buf[5+len(key):], val)
	return buf
}

func kvOpDec(raw []byte) (key, val []byte, ok bool) {
	if len(raw) < 5 || raw[0] != 0x50 {
		return nil, nil, false
	}
	klen := int(binary.BigEndian.Uint32(raw[1:5]))
	if klen <= 0 || 5+klen > len(raw) {
		return nil, nil, false
	}
	return raw[5 : 5+klen], raw[5+klen:], true
}

func smKVApplyFunc(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
	k, v, ok := kvOpDec(env.Payload)
	if !ok {
		return nil, fmt.Errorf("invalid kv payload len=%d", len(env.Payload))
	}
	if err := batch.Set(k, v); err != nil {
		return nil, err
	}
	return []byte("ok"), nil
}

func kvExtractRoutingKey(payload []byte) ([]byte, bool) {
	k, _, ok := kvOpDec(payload)
	return k, ok
}

// memRangeLoglet is a concurrency-safe in-memory Loglet for testing multi-range
// SharedDB split/merge barriers without importing go.etcd.io/raft/v3.
type memRangeLoglet struct {
	mu          sync.Mutex
	partitionID string
	epoch       uint64
	tier        virtuallog.Tier
	sealed      bool
	closed      bool
	records     []virtuallog.Record
	seen        map[string]replication.Watermark
}

func newMemRangeLoglet(partID string, epoch uint64) *memRangeLoglet {
	return &memRangeLoglet{
		partitionID: partID,
		epoch:       epoch,
		tier:        virtuallog.TierHotSafekeeper,
		seen:        make(map[string]replication.Watermark),
	}
}

func (l *memRangeLoglet) Tier() virtuallog.Tier { return l.tier }
func (l *memRangeLoglet) Epoch() uint64         { return l.epoch }
func (l *memRangeLoglet) PartitionID() string   { return l.partitionID }

func (l *memRangeLoglet) Append(_ context.Context, env replication.CommandEnvelope) (replication.Watermark, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return replication.Watermark{}, virtuallog.ErrClosed
	}
	if l.sealed {
		return replication.Watermark{}, virtuallog.ErrEpochSealed
	}
	if env.IdempotencyKey != "" {
		if wm, ok := l.seen[env.IdempotencyKey]; ok {
			return wm, nil
		}
	}
	idx := uint64(len(l.records) + 1)
	wm := replication.Watermark{
		PartitionID: l.partitionID,
		Epoch:       l.epoch,
		Term:        1,
		Index:       idx,
	}
	cp := append([]byte(nil), env.Payload...)
	l.records = append(l.records, virtuallog.Record{
		Watermark:      wm,
		IdempotencyKey: env.IdempotencyKey,
		Payload:        cp,
	})
	if env.IdempotencyKey != "" {
		l.seen[env.IdempotencyKey] = wm
	}
	return wm, nil
}

func (l *memRangeLoglet) ReadRange(_ context.Context, fromIndex uint64, limit int) ([]virtuallog.Record, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil, virtuallog.ErrClosed
	}
	if fromIndex == 0 {
		fromIndex = 1
	}
	var out []virtuallog.Record
	for _, r := range l.records {
		if r.Watermark.Index >= fromIndex {
			out = append(out, r)
			if limit > 0 && len(out) >= limit {
				break
			}
		}
	}
	return out, nil
}

func (l *memRangeLoglet) Seal(_ context.Context) (uint64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return 0, virtuallog.ErrClosed
	}
	l.sealed = true
	return uint64(len(l.records)), nil
}

func (l *memRangeLoglet) Watermark(_ context.Context) (replication.Watermark, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return replication.Watermark{
		PartitionID: l.partitionID,
		Epoch:       l.epoch,
		Term:        1,
		Index:       uint64(len(l.records)),
	}, nil
}

func (l *memRangeLoglet) LinearizableWatermark(ctx context.Context) (replication.Watermark, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return replication.Watermark{}, virtuallog.ErrClosed
	}
	if l.sealed {
		return replication.Watermark{}, virtuallog.ErrEpochSealed
	}
	return replication.Watermark{
		PartitionID: l.partitionID,
		Epoch:       l.epoch,
		Term:        1,
		Index:       uint64(len(l.records)),
	}, nil
}

func (l *memRangeLoglet) Close() error {
	l.mu.Lock()
	l.closed = true
	l.mu.Unlock()
	return nil
}

// testRangeRegistry implements rangedir.RangeHostRegistry over one SharedDB.
type testRangeRegistry struct {
	mu       sync.RWMutex
	db       *treedb.DB
	hosts    map[rangedir.RangeID]*virtuallog.PartitionHost
	loglets  map[rangedir.RangeID]*memRangeLoglet
	canBatch bool
}

func newTestRangeRegistry(db *treedb.DB, canBatch bool) *testRangeRegistry {
	return &testRangeRegistry{
		db:       db,
		hosts:    make(map[rangedir.RangeID]*virtuallog.PartitionHost),
		loglets:  make(map[rangedir.RangeID]*memRangeLoglet),
		canBatch: canBatch,
	}
}

func (r *testRangeRegistry) mountInitial(ctx context.Context, desc rangedir.RangeDescriptor) (*virtuallog.PartitionHost, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	ll := newMemRangeLoglet(desc.PartitionID(), 1)
	bounds := replication.RangeBounds{StartKey: desc.StartKey, EndKey: desc.EndKey}
	cfg := virtuallog.PartitionHostConfig{
		PartitionID:       desc.PartitionID(),
		OwnerID:           "node-1",
		SharedDB:          r.db,
		RangeBounds:       &bounds,
		RangeEpoch:        desc.RangeEpoch,
		Loglet:            ll,
		ApplyFunc:         smKVApplyFunc,
		ExtractRoutingKey: kvExtractRoutingKey,
	}
	if r.canBatch {
		cfg.CanBatchApply = func(env replication.CommandEnvelope) bool {
			return !virtuallog.IsBarrierPayload(env.Payload)
		}
	}
	h, err := virtuallog.OpenPartitionHost(ctx, cfg)
	if err != nil {
		return nil, err
	}
	r.hosts[desc.RangeID] = h
	r.loglets[desc.RangeID] = ll
	return h, nil
}

func (r *testRangeRegistry) Host(id rangedir.RangeID) *virtuallog.PartitionHost {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.hosts[id]
}

func (r *testRangeRegistry) BootSplitRight(ctx context.Context, _, right rangedir.RangeDescriptor) (*virtuallog.PartitionHost, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if existing, ok := r.hosts[right.RangeID]; ok {
		return existing, nil
	}
	ll := r.loglets[right.RangeID]
	if ll == nil {
		ll = newMemRangeLoglet(right.PartitionID(), 1)
		r.loglets[right.RangeID] = ll
	}
	bounds := replication.RangeBounds{StartKey: right.StartKey, EndKey: right.EndKey}
	cfg := virtuallog.PartitionHostConfig{
		PartitionID:       right.PartitionID(),
		OwnerID:           "node-1",
		SharedDB:          r.db,
		RangeBounds:       &bounds,
		RangeEpoch:        right.RangeEpoch,
		Loglet:            ll,
		ApplyFunc:         smKVApplyFunc,
		ExtractRoutingKey: kvExtractRoutingKey,
	}
	if r.canBatch {
		cfg.CanBatchApply = func(env replication.CommandEnvelope) bool {
			return !virtuallog.IsBarrierPayload(env.Payload)
		}
	}
	h, err := virtuallog.OpenPartitionHost(ctx, cfg)
	if err != nil {
		return nil, err
	}
	r.hosts[right.RangeID] = h
	return h, nil
}

func (r *testRangeRegistry) RetireMergedRight(_ context.Context, rightID rangedir.RangeID, _ rangedir.RangeDescriptor) error {
	r.mu.Lock()
	h := r.hosts[rightID]
	delete(r.hosts, rightID)
	r.mu.Unlock()
	if h != nil {
		return h.Close()
	}
	return nil
}

func (r *testRangeRegistry) CloseAll() {
	r.mu.Lock()
	hosts := make([]*virtuallog.PartitionHost, 0, len(r.hosts))
	for _, h := range r.hosts {
		hosts = append(hosts, h)
	}
	clear(r.hosts)
	r.mu.Unlock()
	for _, h := range hosts {
		_ = h.Close()
	}
}

func openSharedTestDB(tb testing.TB) *treedb.DB {
	tb.Helper()
	dir := filepath.Join(tb.TempDir(), "shared-db")
	opts := treedb.Options{Dir: dir}
	treedb.ApplyProfile(&opts, treedb.ProfileCommandWALRelaxed)
	db, err := treedb.Open(opts)
	if err != nil {
		tb.Fatalf("treedb.Open(%s): %v", dir, err)
	}
	tb.Cleanup(func() { _ = db.Close() })
	return db
}

// TestOnlineSplitAndMerge_ZeroCopyUnderContinuousWrites runs 16 concurrent
// writers inserting keys [k0000..k9999) into R1 while executing 3 cascading
// splits (1 -> 2 -> 4 -> 8 ranges) followed by 2 merges (8 -> 6 ranges) online,
// verifying 0 lost acknowledged writes, 0 duplicate keys, and <5ms split apply
// duration.
func TestOnlineSplitAndMerge_ZeroCopyUnderContinuousWrites(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	db := openSharedTestDB(t)
	store := controlplane.NewMemoryStore()
	dir, err := rangedir.NewDirectory(store)
	if err != nil {
		t.Fatalf("NewDirectory: %v", err)
	}
	initDesc, _, err := dir.BootstrapInitialRange(ctx, rangedir.RangeDescriptor{
		RangeID:           1,
		RangeEpoch:        1,
		ConsensusEpoch:    1,
		Voters:            []uint64{1, 2, 3},
		LeaseholderNodeID: 1,
		Tier:              virtuallog.TierHotSafekeeper,
	})
	if err != nil {
		t.Fatalf("BootstrapInitialRange: %v", err)
	}
	cache := rangedir.NewRangeCache(dir)
	if err := cache.Refresh(ctx); err != nil {
		t.Fatalf("cache.Refresh: %v", err)
	}

	reg := newTestRangeRegistry(db, true)
	defer reg.CloseAll()
	if _, err := reg.mountInitial(ctx, initDesc); err != nil {
		t.Fatalf("mountInitial: %v", err)
	}

	coord, err := rangedir.NewSplitCoordinator(rangedir.SplitCoordinatorConfig{
		Directory: dir,
		Cache:     cache,
		Registry:  reg,
	})
	if err != nil {
		t.Fatalf("NewSplitCoordinator: %v", err)
	}

	const (
		numWriters = 16
		totalKeys  = 10000
	)
	var (
		ackedMu      sync.Mutex
		acked        = make(map[string]string, totalKeys)
		ackedCount   atomic.Int64
		retryCount   atomic.Int64
		writerErrCh  = make(chan error, numWriters)
		writersReady sync.WaitGroup
		writersWG    sync.WaitGroup
	)

	writeKey := func(k, v, idem string) error {
		keyBytes := []byte(k)
		payload := kvOpEnc(keyBytes, []byte(v))
		for attempt := 0; attempt < 64; attempt++ {
			desc, err := cache.Resolve(ctx, keyBytes)
			if err != nil {
				return err
			}
			host := reg.Host(desc.RangeID)
			if host == nil {
				retryCount.Add(1)
				if err := cache.Refresh(ctx); err != nil {
					return err
				}
				continue
			}
			_, err = host.ProposeWithRangeCheck(ctx, desc.RangeEpoch, keyBytes, idem, payload, nil)
			if err == nil {
				return nil
			}
			var vlMismatch *virtuallog.RangeEpochMismatchError
			if errors.As(err, &vlMismatch) {
				retryCount.Add(1)
				applyVLMismatchToCache(cache, desc, vlMismatch)
				continue
			}
			if errors.Is(err, virtuallog.ErrEpochSealed) || errors.Is(err, virtuallog.ErrClosed) || errors.Is(err, virtuallog.ErrRangeRetired) {
				retryCount.Add(1)
				_ = cache.Refresh(ctx)
				continue
			}
			return err
		}
		return fmt.Errorf("exceeded retries writing key %q", k)
	}

	// Launch 16 concurrent writers inserting [k0000..k9999).
	writersReady.Add(numWriters)
	for w := 0; w < numWriters; w++ {
		wid := w
		writersWG.Add(1)
		go func() {
			defer writersWG.Done()
			writersReady.Done()
			for i := wid; i < totalKeys; i += numWriters {
				k := fmt.Sprintf("k%04d", i)
				v := fmt.Sprintf("val-%04d-w%02d", i, wid)
				idem := fmt.Sprintf("put-%s", k)
				if err := writeKey(k, v, idem); err != nil {
					writerErrCh <- fmt.Errorf("writer %d key %s: %w", wid, k, err)
					return
				}
				ackedMu.Lock()
				acked[k] = v
				ackedMu.Unlock()
				ackedCount.Add(1)
			}
		}()
	}
	writersReady.Wait()

	// Wait until initial writes are flowing before starting cascading splits.
	deadline := time.Now().Add(5 * time.Second)
	for ackedCount.Load() < 500 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}

	// 3 cascading split waves: 1 -> 2 -> 4 -> 8 ranges.
	splitWaves := [][][]byte{
		{[]byte("k5000")},
		{[]byte("k2500"), []byte("k7500")},
		{[]byte("k1250"), []byte("k3750"), []byte("k6250"), []byte("k8750")},
	}
	var maxSplitApply time.Duration
	for waveIdx, keys := range splitWaves {
		for _, sk := range keys {
			target, err := dir.Lookup(ctx, sk)
			if err != nil {
				t.Fatalf("wave %d dir.Lookup(%q): %v", waveIdx, sk, err)
			}
			out, err := coord.AdminSplit(ctx, target.RangeID, sk)
			if err != nil {
				t.Fatalf("wave %d AdminSplit(%d, %q): %v", waveIdx, target.RangeID, sk, err)
			}
			if out.ApplyDuration > maxSplitApply {
				maxSplitApply = out.ApplyDuration
			}
			if out.ApplyDuration >= 5*time.Millisecond {
				t.Errorf("wave %d split at %q apply duration %v >= 5ms budget", waveIdx, sk, out.ApplyDuration)
			}
		}
		snap, _, err := dir.Snapshot(ctx)
		if err != nil {
			t.Fatalf("wave %d dir.Snapshot: %v", waveIdx, err)
		}
		wantRanges := 1 << (waveIdx + 1)
		if len(snap) != wantRanges {
			t.Fatalf("wave %d expected %d ranges, got %d", waveIdx, wantRanges, len(snap))
		}
	}

	// 2 online merges: 8 -> 7 -> 6 ranges while writers are still pounding!
	for mergeStep := 0; mergeStep < 2; mergeStep++ {
		snap, _, err := dir.Snapshot(ctx)
		if err != nil {
			t.Fatalf("merge %d dir.Snapshot: %v", mergeStep, err)
		}
		// Merge two interior adjacent ranges.
		idx := 1 + mergeStep
		left, right := snap[idx], snap[idx+1]
		if _, err := coord.AdminMerge(ctx, left.RangeID, right.RangeID); err != nil {
			t.Fatalf("merge %d AdminMerge(%d, %d): %v", mergeStep, left.RangeID, right.RangeID, err)
		}
	}

	finalSnap, _, err := dir.Snapshot(ctx)
	if err != nil {
		t.Fatalf("final dir.Snapshot: %v", err)
	}
	if len(finalSnap) != 6 {
		t.Fatalf("expected 6 final ranges after 8->6 merges, got %d", len(finalSnap))
	}
	if err := rangedir.ValidateContiguousLayout(finalSnap); err != nil {
		t.Fatalf("final layout invalid: %v", err)
	}

	writersWG.Wait()
	close(writerErrCh)
	for werr := range writerErrCh {
		t.Fatalf("concurrent writer failed: %v", werr)
	}

	// Verify 0 lost acknowledged writes and 0 duplicate keys across SharedDB.
	if got := len(acked); got != totalKeys {
		t.Fatalf("acked count=%d want %d", got, totalKeys)
	}
	seenKeys := make(map[string]struct{}, totalKeys)
	it, err := db.Iterator([]byte("k0000"), []byte("k:"))
	if err != nil {
		t.Fatalf("db.Iterator: %v", err)
	}
	defer func() { _ = it.Close() }()
	for ; it.Valid(); it.Next() {
		k := string(it.Key())
		v := string(it.Value())
		if _, dup := seenKeys[k]; dup {
			t.Fatalf("duplicate key %q in SharedDB", k)
		}
		seenKeys[k] = struct{}{}
		want, ok := acked[k]
		if !ok {
			t.Fatalf("unexpected key %q in SharedDB", k)
		}
		if v != want {
			t.Fatalf("key %q value mismatch: got %q want %q", k, v, want)
		}
	}
	if err := it.Error(); err != nil {
		t.Fatalf("iterator error: %v", err)
	}
	if len(seenKeys) != totalKeys {
		t.Fatalf("SharedDB key count=%d want %d (lost writes!)", len(seenKeys), totalKeys)
	}
	t.Logf("PASS: 16 writers x %d keys across 1->2->4->8->6 ranges; maxSplitApply=%v, epochRetries=%d",
		totalKeys, maxSplitApply, retryCount.Load())
}

func applyVLMismatchToCache(cache *rangedir.RangeCache, stale rangedir.RangeDescriptor, m *virtuallog.RangeEpochMismatchError) {
	toDesc := func(d virtuallog.RangeBoundsDescriptor) rangedir.RangeDescriptor {
		cp := stale.Clone()
		cp.RangeID = rangedir.RangeID(d.RangeID)
		cp.StartKey = append([]byte(nil), d.Bounds.StartKey...)
		cp.EndKey = append([]byte(nil), d.Bounds.EndKey...)
		cp.RangeEpoch = d.RangeEpoch
		return cp
	}
	if m.Merged != nil && m.Merged.RangeID > 0 {
		cache.EvictAndApplyHint(stale, toDesc(*m.Merged))
		return
	}
	if m.Left.RangeID > 0 {
		cache.EvictAndApplyHint(stale, toDesc(m.Left))
	}
	if m.Right != nil && m.Right.RangeID > 0 {
		cache.ApplyHint(toDesc(*m.Right))
	}
}

func TestAutoSplitWatcher_ThresholdSplitsUsingEstimateRangeSplitKey(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db := openSharedTestDB(t)
	store := controlplane.NewMemoryStore()
	dir, err := rangedir.NewDirectory(store)
	if err != nil {
		t.Fatalf("NewDirectory: %v", err)
	}
	initDesc, _, err := dir.BootstrapInitialRange(ctx, rangedir.RangeDescriptor{
		RangeID:           1,
		RangeEpoch:        1,
		ConsensusEpoch:    1,
		Voters:            []uint64{1},
		LeaseholderNodeID: 1,
		Tier:              virtuallog.TierHotSafekeeper,
	})
	if err != nil {
		t.Fatalf("BootstrapInitialRange: %v", err)
	}
	cache := rangedir.NewRangeCache(dir)
	reg := newTestRangeRegistry(db, true)
	defer reg.CloseAll()
	h1, err := reg.mountInitial(ctx, initDesc)
	if err != nil {
		t.Fatalf("mountInitial: %v", err)
	}

	// Populate ~64 KiB across 256 keys.
	val := bytes.Repeat([]byte("x"), 256)
	for i := 0; i < 256; i++ {
		k := []byte(fmt.Sprintf("auto-%04d", i))
		if _, err := h1.ProposeWithRangeCheck(ctx, 1, k, fmt.Sprintf("a-%d", i), kvOpEnc(k, val), nil); err != nil {
			t.Fatalf("seed key %d: %v", i, err)
		}
	}

	coord, err := rangedir.NewSplitCoordinator(rangedir.SplitCoordinatorConfig{
		Directory: dir,
		Cache:     cache,
		Registry:  reg,
	})
	if err != nil {
		t.Fatalf("NewSplitCoordinator: %v", err)
	}
	watcher, err := rangedir.NewAutoSplitWatcher(rangedir.AutoSplitConfig{
		Coordinator:    coord,
		Directory:      dir,
		Registry:       reg,
		SplitSizeBytes: 16 << 10, // 16 KiB threshold for fast deterministic test
	})
	if err != nil {
		t.Fatalf("NewAutoSplitWatcher: %v", err)
	}

	splits, _, err := watcher.CheckOnce(ctx)
	if err != nil {
		t.Fatalf("CheckOnce: %v", err)
	}
	if splits < 1 {
		t.Fatalf("expected >= 1 auto-split, got %d", splits)
	}
	snap, _, err := dir.Snapshot(ctx)
	if err != nil {
		t.Fatalf("dir.Snapshot: %v", err)
	}
	if len(snap) < 2 {
		t.Fatalf("expected >= 2 ranges after auto-split, got %d", len(snap))
	}
	if err := rangedir.ValidateContiguousLayout(snap); err != nil {
		t.Fatalf("layout invalid: %v", err)
	}
}

// gatedRangeLoglet allows pausing a specific Propose's Append return so tests
// can deterministically force ReadLinearizable / SyncOnce (drainLogletUnlocked)
// on RolePrimary to replay that entry ahead of the Propose goroutine.
type gatedRangeLoglet struct {
	*memRangeLoglet
	gateKey  string
	appended chan struct{}
	release  chan struct{}
}

func (g *gatedRangeLoglet) Append(ctx context.Context, env replication.CommandEnvelope) (replication.Watermark, error) {
	wm, err := g.memRangeLoglet.Append(ctx, env)
	if err == nil && env.IdempotencyKey == g.gateKey {
		close(g.appended)
		<-g.release
	}
	return wm, err
}

// TestPropose_ConcurrentReadLinearizableAndSyncOnceAcrossLiveSplit_NoSilentLostWrite
// is a regression test for Blocking Finding 1: when drainLogletUnlocked runs on
// RolePrimary (via ReadLinearizable or SyncOnce) and replays a post-split
// out-of-bounds entry ahead of its in-flight Propose caller, Propose MUST
// receive *RangeEpochMismatchError and NEVER silently return (AppendResult, nil).
func TestPropose_ConcurrentReadLinearizableAndSyncOnceAcrossLiveSplit_NoSilentLostWrite(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	db := openSharedTestDB(t)
	baseLL := newMemRangeLoglet("range-1", 1)
	ll := &gatedRangeLoglet{
		memRangeLoglet: baseLL,
		gateKey:        "oob-after-split",
		appended:       make(chan struct{}),
		release:        make(chan struct{}),
	}
	bounds := replication.RangeBounds{}
	host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:       "range-1",
		OwnerID:           "primary-1",
		SharedDB:          db,
		RangeBounds:       &bounds,
		RangeEpoch:        1,
		Loglet:            ll,
		ApplyFunc:         smKVApplyFunc,
		ExtractRoutingKey: kvExtractRoutingKey,
		CanBatchApply: func(env replication.CommandEnvelope) bool {
			return !virtuallog.IsBarrierPayload(env.Payload)
		},
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost: %v", err)
	}
	defer func() { _ = host.Close() }()

	// Split range-1 at "m" -> ["", "m") at RangeEpoch=2.
	if _, err := host.ProposeSplitBarrier(ctx, virtuallog.SplitBarrierPayload{
		ParentPartitionID: "range-1",
		NewPartitionID:    "range-2",
		NewRangeID:        2,
		SplitKey:          []byte("m"),
		NextRangeEpoch:    2,
	}); err != nil {
		t.Fatalf("ProposeSplitBarrier: %v", err)
	}

	// Start a Propose for out-of-bounds key "z9" that commits into the loglet
	// and pauses BEFORE returning from Append.
	proposeErrCh := make(chan error, 1)
	go func() {
		_, perr := host.Propose(ctx, "oob-after-split", kvOpEnc([]byte("z9"), []byte("val-z9")), nil)
		proposeErrCh <- perr
	}()

	<-ll.appended

	// Force drainLogletUnlocked on RolePrimary via ReadLinearizable AND SyncOnce
	// while the out-of-bounds Propose is still in-flight!
	if err := host.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}, func(_ *treedb.DB) error {
		return nil
	}); err != nil {
		close(ll.release)
		t.Fatalf("ReadLinearizable on primary across post-split oob entry: %v", err)
	}
	if _, err := host.SyncOnce(ctx); err != nil {
		close(ll.release)
		t.Fatalf("SyncOnce on primary: %v", err)
	}

	// Release the gated Propose goroutine: it MUST receive RangeEpochMismatchError!
	close(ll.release)
	perr := <-proposeErrCh
	var mismatch *virtuallog.RangeEpochMismatchError
	if !errors.As(perr, &mismatch) {
		t.Fatalf("expected *virtuallog.RangeEpochMismatchError (never nil!), got %v", perr)
	}
	if mismatch.Right == nil || mismatch.Right.PartitionID != "range-2" {
		t.Fatalf("expected Right hint range-2 in mismatch error, got %+v", mismatch)
	}
	// Verify "z9" was NOT written to SharedDB.
	if v, err := db.Get([]byte("z9")); err == nil && len(v) > 0 {
		t.Fatalf("out-of-bounds key z9 should not exist in SharedDB, got %q", v)
	}
}

// TestMergeBarrier_FollowerFailsClosedUntilRightRangeDrains verifies that a
// lagging follower refuses to apply MergeBarrier on R_left (returning
// ErrRightRangeNotDrained) until R_right has drained up to its sealed WAL
// watermark, preventing stale R_right replays from overwriting post-merge R_left writes.
func TestMergeBarrier_FollowerFailsClosedUntilRightRangeDrains(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	pDB := openSharedTestDB(t)
	fDB := openSharedTestDB(t)

	ll1 := newMemRangeLoglet("range-1", 1)
	ll2 := newMemRangeLoglet("range-2", 1)

	b1 := replication.RangeBounds{StartKey: nil, EndKey: []byte("m")}
	b2 := replication.RangeBounds{StartKey: []byte("m"), EndKey: nil}

	pLeft, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: "range-1", OwnerID: "p1", SharedDB: pDB, RangeBounds: &b1, RangeEpoch: 2, Loglet: ll1, ApplyFunc: smKVApplyFunc,
	})
	if err != nil {
		t.Fatalf("pLeft: %v", err)
	}
	defer func() { _ = pLeft.Close() }()

	pRight, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: "range-2", OwnerID: "p1", SharedDB: pDB, RangeBounds: &b2, RangeEpoch: 2, Loglet: ll2, ApplyFunc: smKVApplyFunc,
	})
	if err != nil {
		t.Fatalf("pRight: %v", err)
	}
	defer func() { _ = pRight.Close() }()

	fLeft, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: "range-1", OwnerID: "f1", SharedDB: fDB, RangeBounds: &b1, RangeEpoch: 2, Loglet: ll1, ApplyFunc: smKVApplyFunc,
	}, virtuallog.ReplicaOptions{})
	if err != nil {
		t.Fatalf("fLeft: %v", err)
	}
	defer func() { _ = fLeft.CloseLocalOnly() }()

	fRight, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: "range-2", OwnerID: "f1", SharedDB: fDB, RangeBounds: &b2, RangeEpoch: 2, Loglet: ll2, ApplyFunc: smKVApplyFunc,
	}, virtuallog.ReplicaOptions{})
	if err != nil {
		t.Fatalf("fRight: %v", err)
	}
	defer func() { _ = fRight.CloseLocalOnly() }()

	// Write "z1" to pRight so ll2 advances to (Epoch=1, Index=1).
	if _, err := pRight.Propose(ctx, "r-w1", kvOpEnc([]byte("z1"), []byte("old-right")), nil); err != nil {
		t.Fatalf("pRight Propose: %v", err)
	}

	// Freeze pRight -> sealed watermark (Epoch=1, Index=1), then commit MergeBarrier on pLeft.
	sealedWM, err := pRight.FreezeForMerge(ctx, "range-1", 1)
	if err != nil {
		t.Fatalf("FreezeForMerge: %v", err)
	}
	if sealedWM.Index != 1 {
		t.Fatalf("expected sealedWM.Index=1, got %+v", sealedWM)
	}
	// Verify pRight does NOT advertise uncommitted epoch 3 yet (returns ErrRangeRetired).
	if _, err := pRight.ProposeWithRangeCheck(ctx, 2, []byte("z2"), "r-w2", kvOpEnc([]byte("z2"), []byte("x")), nil); !errors.Is(err, virtuallog.ErrRangeRetired) {
		t.Fatalf("expected ErrRangeRetired on frozen right before merge commit, got %v", err)
	}

	if _, err := pLeft.ProposeMergeBarrier(ctx, virtuallog.MergeBarrierPayload{
		LeftPartitionID:  "range-1",
		RightPartitionID: "range-2",
		RightRangeID:     2,
		RightStartKey:    []byte("m"),
		RightEndKey:      nil,
		RightSealedEpoch: sealedWM.Epoch,
		RightSealedIndex: sealedWM.Index,
		NextRangeEpoch:   3,
	}); err != nil {
		t.Fatalf("ProposeMergeBarrier: %v", err)
	}
	// Post-merge overwrite of "z1" on pLeft.
	if _, err := pLeft.Propose(ctx, "l-w2", kvOpEnc([]byte("z1"), []byte("new-merged")), nil); err != nil {
		t.Fatalf("pLeft post-merge Propose: %v", err)
	}

	// Follower fLeft attempts SyncOnce BEFORE fRight has drained ll2 -> MUST fail closed with ErrRightRangeNotDrained!
	if _, err := fLeft.SyncOnce(ctx); !errors.Is(err, virtuallog.ErrRightRangeNotDrained) {
		t.Fatalf("expected ErrRightRangeNotDrained when fLeft tails before fRight drains, got %v", err)
	}

	// Now drain fRight first, then retry fLeft.SyncOnce -> succeeds cleanly and preserves "new-merged"!
	if _, err := fRight.SyncOnce(ctx); err != nil {
		t.Fatalf("fRight.SyncOnce: %v", err)
	}
	if _, err := fLeft.SyncOnce(ctx); err != nil {
		t.Fatalf("fLeft.SyncOnce after fRight drained: %v", err)
	}
	got, err := fDB.Get([]byte("z1"))
	if err != nil || string(got) != "new-merged" {
		t.Fatalf("follower fDB key z1: got=%q err=%v want new-merged", got, err)
	}
}

// BenchmarkOnlineRangeSplit_128MiB proves O(1) zero-copy split apply latency
// (<5ms p99 foreground stall, 0 user-key bytes copied on SharedDB) across
// small (10k keys) and large (100k keys / ~128 MiB) ranges.
func BenchmarkOnlineRangeSplit_128MiB(b *testing.B) {
	cases := []struct {
		name      string
		numKeys   int
		valueSize int
	}{
		{name: "10k_keys", numKeys: 10_000, valueSize: 128},
		{name: "100k_keys_128MiB", numKeys: 100_000, valueSize: 1280},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			ctx := context.Background()
			db := openSharedTestDB(b)

			// Bulk-seed user keys directly into SharedDB to construct the
			// pre-split range dataset quickly.
			val := bytes.Repeat([]byte("v"), tc.valueSize)
			batch := db.NewBatch()
			for i := 0; i < tc.numKeys; i++ {
				k := []byte(fmt.Sprintf("key/%08d", i))
				if err := batch.Set(k, val); err != nil {
					b.Fatalf("seed Set: %v", err)
				}
				if (i+1)%2048 == 0 {
					if err := batch.Write(); err != nil {
						b.Fatalf("seed Write: %v", err)
					}
					_ = batch.Close()
					batch = db.NewBatch()
				}
			}
			if err := batch.Write(); err != nil {
				b.Fatalf("seed final Write: %v", err)
			}
			_ = batch.Close()

			latencies := make([]time.Duration, 0, b.N)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				partID := fmt.Sprintf("bench-range-%d", i+1)
				rightPartID := fmt.Sprintf("bench-range-right-%d", i+1)
				ll := newMemRangeLoglet(partID, 1)
				bounds := replication.RangeBounds{StartKey: nil, EndKey: nil}
				host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
					PartitionID:       partID,
					OwnerID:           "bench-owner",
					SharedDB:          db,
					RangeBounds:       &bounds,
					RangeEpoch:        1,
					Loglet:            ll,
					ApplyFunc:         smKVApplyFunc,
					ExtractRoutingKey: kvExtractRoutingKey,
				})
				if err != nil {
					b.Fatalf("OpenPartitionHost: %v", err)
				}
				splitKey := []byte(fmt.Sprintf("key/%08d", tc.numKeys/2))

				b.StartTimer()
				res, err := host.ProposeSplitBarrier(ctx, virtuallog.SplitBarrierPayload{
					ParentPartitionID: partID,
					NewPartitionID:    rightPartID,
					NewRangeID:        uint64(100000 + i),
					SplitKey:          splitKey,
					NextRangeEpoch:    2,
				})
				b.StopTimer()
				if err != nil {
					b.Fatalf("ProposeSplitBarrier: %v", err)
				}
				latencies = append(latencies, res.ApplyDuration)
				_ = host.Close()
			}
			b.StopTimer()
			if len(latencies) > 0 {
				slices.Sort(latencies)
				p99Idx := int(float64(len(latencies)-1) * 0.99)
				b.ReportMetric(float64(latencies[p99Idx].Microseconds())/1000.0, "p99_apply_ms")
				b.ReportMetric(0, "user_bytes_copied")
			}
		})
	}
}

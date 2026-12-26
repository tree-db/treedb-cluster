package gateway_test

import (
	"context"
	stdsql "database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dsttest"
	"go.mongodb.org/mongo-driver/v2/bson"
	treedb "treedb.dev"
	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/protocol/nativewire"
	"treedb.dev/replication"
	tdbsql "treedb.dev/sql"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/gateway"
	"github.com/tree-db/treedb-distributed/rangedir"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

// gwMemLoglet is an in-memory Loglet for gateway live-split tests.
type gwMemLoglet struct {
	mu          sync.Mutex
	partitionID string
	epoch       uint64
	sealed      bool
	closed      bool
	records     []virtuallog.Record
	seen        map[string]replication.Watermark
}

func newGWMemLoglet(partID string, epoch uint64) *gwMemLoglet {
	return &gwMemLoglet{
		partitionID: partID,
		epoch:       epoch,
		seen:        make(map[string]replication.Watermark),
	}
}

func (l *gwMemLoglet) Tier() virtuallog.Tier { return virtuallog.TierHotSafekeeper }
func (l *gwMemLoglet) Epoch() uint64         { return l.epoch }
func (l *gwMemLoglet) PartitionID() string   { return l.partitionID }

func (l *gwMemLoglet) Append(_ context.Context, env replication.CommandEnvelope) (replication.Watermark, error) {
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
	wm := replication.Watermark{
		PartitionID: l.partitionID,
		Epoch:       l.epoch,
		Term:        1,
		Index:       uint64(len(l.records) + 1),
	}
	l.records = append(l.records, virtuallog.Record{
		Watermark:      wm,
		IdempotencyKey: env.IdempotencyKey,
		Payload:        append([]byte(nil), env.Payload...),
	})
	if env.IdempotencyKey != "" {
		l.seen[env.IdempotencyKey] = wm
	}
	return wm, nil
}

func (l *gwMemLoglet) ReadRange(_ context.Context, fromIndex uint64, limit int) ([]virtuallog.Record, error) {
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

func (l *gwMemLoglet) Seal(_ context.Context) (uint64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.sealed = true
	return uint64(len(l.records)), nil
}

func (l *gwMemLoglet) Watermark(_ context.Context) (replication.Watermark, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return replication.Watermark{PartitionID: l.partitionID, Epoch: l.epoch, Term: 1, Index: uint64(len(l.records))}, nil
}

func (l *gwMemLoglet) LinearizableWatermark(_ context.Context) (replication.Watermark, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return replication.Watermark{}, virtuallog.ErrClosed
	}
	if l.sealed {
		return replication.Watermark{}, virtuallog.ErrEpochSealed
	}
	return replication.Watermark{PartitionID: l.partitionID, Epoch: l.epoch, Term: 1, Index: uint64(len(l.records))}, nil
}

func (l *gwMemLoglet) Close() error {
	l.mu.Lock()
	l.closed = true
	l.mu.Unlock()
	return nil
}

// rangeGatewayHostProvider implements BOTH gateway.HostProvider and
// rangedir.RangeHostRegistry over one SharedDB + CollectionManager + SQL DB.
type rangeGatewayHostProvider struct {
	mu      sync.RWMutex
	db      *treedb.DB
	backend *backenddb.DB
	mgr     *collections.CollectionManager
	sqlDB   *stdsql.DB
	hosts   map[string]*virtuallog.PartitionHost
	byID    map[rangedir.RangeID]*virtuallog.PartitionHost
	loglets map[rangedir.RangeID]*gwMemLoglet
	closed  atomic.Bool
	writes  atomic.Int64
}

func newRangeGatewayHostProvider(tb testing.TB) *rangeGatewayHostProvider {
	tb.Helper()
	dir := filepath.Join(tb.TempDir(), "gw-shared-db")
	opts := treedb.Options{
		Dir:          dir,
		MemtableMode: "cow_btree",
	}
	db, err := treedb.Open(opts)
	if err != nil {
		tb.Fatalf("treedb.Open: %v", err)
	}
	backend, err := db.NativeSemanticBackend()
	if err != nil {
		if cpErr := db.Checkpoint(); cpErr == nil {
			backend, err = db.NativeSemanticBackend()
		}
	}
	if err != nil {
		_ = db.Close()
		tb.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	sqlDB := tdbsql.OpenDB(mgr)
	tb.Cleanup(func() {
		_ = sqlDB.Close()
		_ = mgr.Close()
		_ = db.Close()
	})
	return &rangeGatewayHostProvider{
		db:      db,
		backend: backend,
		mgr:     mgr,
		sqlDB:   sqlDB,
		hosts:   make(map[string]*virtuallog.PartitionHost),
		byID:    make(map[rangedir.RangeID]*virtuallog.PartitionHost),
		loglets: make(map[rangedir.RangeID]*gwMemLoglet),
	}
}

func (p *rangeGatewayHostProvider) applyFunc() replication.ApplyFunc {
	return func(_ treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
		if gateway.IsGatewayPayload(env.Payload) {
			return gateway.ApplyPayload(context.Background(), p.mgr, p.sqlDB, env)
		}
		return []byte("ok"), nil
	}
}

func (p *rangeGatewayHostProvider) mountRange(ctx context.Context, desc rangedir.RangeDescriptor) (*virtuallog.PartitionHost, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if existing, ok := p.byID[desc.RangeID]; ok {
		return existing, nil
	}
	ll := p.loglets[desc.RangeID]
	if ll == nil {
		ll = newGWMemLoglet(desc.PartitionID(), 1)
		p.loglets[desc.RangeID] = ll
	}
	bounds := replication.RangeBounds{StartKey: desc.StartKey, EndKey: desc.EndKey}
	h, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: desc.PartitionID(),
		OwnerID:     "gw-node-1",
		SharedDB:    p.db,
		RangeBounds: &bounds,
		RangeEpoch:  desc.RangeEpoch,
		Loglet:      ll,
		ApplyFunc:   p.applyFunc(),
	})
	if err != nil {
		return nil, err
	}
	p.hosts[desc.PartitionID()] = h
	p.byID[desc.RangeID] = h
	return h, nil
}

func (p *rangeGatewayHostProvider) Host(id rangedir.RangeID) *virtuallog.PartitionHost {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.byID[id]
}

func (p *rangeGatewayHostProvider) BootSplitRight(ctx context.Context, _, right rangedir.RangeDescriptor) (*virtuallog.PartitionHost, error) {
	return p.mountRange(ctx, right)
}

func (p *rangeGatewayHostProvider) RetireMergedRight(_ context.Context, rightID rangedir.RangeID, _ rangedir.RangeDescriptor) error {
	p.mu.Lock()
	h := p.byID[rightID]
	delete(p.byID, rightID)
	if h != nil {
		delete(p.hosts, rightID.PartitionID())
	}
	p.mu.Unlock()
	if h != nil {
		return h.Close()
	}
	return nil
}

func (p *rangeGatewayHostProvider) CloseAll() {
	p.closed.Store(true)
	p.mu.Lock()
	hosts := make([]*virtuallog.PartitionHost, 0, len(p.hosts))
	for _, h := range p.hosts {
		hosts = append(hosts, h)
	}
	clear(p.hosts)
	clear(p.byID)
	p.mu.Unlock()
	for _, h := range hosts {
		_ = h.Close()
	}
}

func (p *rangeGatewayHostProvider) NodeID() string     { return "gw-node-1" }
func (p *rangeGatewayHostProvider) RaftNodeID() uint64 { return 1 }
func (p *rangeGatewayHostProvider) DefaultPartitionID() string {
	return rangedir.RangeID(1).PartitionID()
}
func (p *rangeGatewayHostProvider) CollectionManager() *collections.CollectionManager { return p.mgr }
func (p *rangeGatewayHostProvider) CollectionBackend() *backenddb.DB                  { return p.backend }
func (p *rangeGatewayHostProvider) LocalSQLDB() *stdsql.DB                            { return p.sqlDB }
func (p *rangeGatewayHostProvider) ForwardHTTPClient() *http.Client                   { return nil }
func (p *rangeGatewayHostProvider) SelfHTTPURL() string                               { return "http://127.0.0.1:1" }
func (p *rangeGatewayHostProvider) RecordWrite(_ string)                              { p.writes.Add(1) }
func (p *rangeGatewayHostProvider) IsClosed() bool                                    { return p.closed.Load() }

func (p *rangeGatewayHostProvider) LocalHost(partitionID string) *virtuallog.PartitionHost {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.hosts[partitionID]
}

func (p *rangeGatewayHostProvider) PrimaryCandidates(_ context.Context, _ string, _ bool) ([]string, error) {
	return nil, nil
}

func (p *rangeGatewayHostProvider) ResolveLeaderHint(_ context.Context, _, _ string) (string, bool) {
	return "", false
}

// TestGateway_LiveSplitDuringPGAndMongoIngest verifies that gateway.RangeRouter
// transparently routes live PostgreSQL (pgwire) and MongoDB (mongo_gateway)
// ingest traffic through RangeCache with 1-hop RangeEpochMismatchError retry
// across concurrent online range splits, with 0 failed writes and full
// cross-protocol visibility.
func TestGateway_LiveSplitDuringPGAndMongoIngest(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	provider := newRangeGatewayHostProvider(t)
	defer provider.CloseAll()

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
	if _, err := provider.mountRange(ctx, initDesc); err != nil {
		t.Fatalf("mountRange: %v", err)
	}

	cache := rangedir.NewRangeCache(dir)
	if err := cache.Refresh(ctx); err != nil {
		t.Fatalf("cache.Refresh: %v", err)
	}

	// Intentionally pass a nil Cache into coordinator so RangeRouter MUST heal
	// RangeCache via 1-hop RangeEpochMismatchError from the partition hosts!
	coord, err := rangedir.NewSplitCoordinator(rangedir.SplitCoordinatorConfig{
		Directory: dir,
		Registry:  provider,
	})
	if err != nil {
		t.Fatalf("NewSplitCoordinator: %v", err)
	}

	rr, err := gateway.NewRangeRouter(gateway.RangeRouterConfig{
		Cache:    cache,
		Provider: provider,
	})
	if err != nil {
		t.Fatalf("NewRangeRouter: %v", err)
	}

	ps, err := gateway.StartRangeProtocolServers(ctx, rr, gateway.ProtocolConfig{
		NativeAddr: "127.0.0.1:0",
		PGAddr:     "127.0.0.1:0",
		MongoAddr:  "127.0.0.1:0",
	})
	if err != nil {
		t.Fatalf("StartRangeProtocolServers: %v", err)
	}
	defer func() { _ = ps.Close(context.Background()) }()

	// Create orders table over pgwire first.
	pgInit := dialPGTest(t, ps.PGAddr())
	if res := pgInit.SimpleQuery(`CREATE TABLE items (id TEXT PRIMARY KEY, qty BIGINT)`); res.err != nil {
		_ = pgInit.Close()
		t.Fatalf("CREATE TABLE items: %v", res.err)
	}
	_ = pgInit.Close()

	const (
		pgRows    = 80
		mongoDocs = 80
	)
	var (
		wg        sync.WaitGroup
		errCh     = make(chan error, 4)
		pgDoneCnt atomic.Int64
		mgDoneCnt atomic.Int64
	)

	// Concurrent pgwire writer inserting items across the split boundary.
	wg.Add(1)
	go func() {
		defer wg.Done()
		pgc := dialPGTest(t, ps.PGAddr())
		defer func() { _ = pgc.Close() }()
		for i := 0; i < pgRows; i++ {
			q := fmt.Sprintf(`INSERT INTO items (id, qty) VALUES ('item-%03d', %d)`, i, i*10)
			if res := pgc.SimpleQuery(q); res.err != nil {
				errCh <- fmt.Errorf("pgwire insert %d: %v", i, res.err)
				return
			}
			pgDoneCnt.Add(1)
		}
	}()

	// Concurrent mongo_gateway writer inserting documents across the split boundary.
	wg.Add(1)
	go func() {
		defer wg.Done()
		mgc := dialMongoTest(t, ps.MongoAddr())
		defer func() { _ = mgc.Close() }()
		for i := 0; i < mongoDocs; i++ {
			resp, err := mgc.RunCommand(bson.D{
				{Key: "insert", Value: "events"},
				{Key: "documents", Value: bson.A{
					bson.D{{Key: "_id", Value: fmt.Sprintf("evt-%03d", i)}, {Key: "seq", Value: int64(i)}},
				}},
				{Key: "$db", Value: "app"},
			})
			if err != nil || !mongoRespOK(resp) {
				errCh <- fmt.Errorf("mongo insert %d: err=%v resp=%s", i, err, resp.String())
				return
			}
			mgDoneCnt.Add(1)
		}
	}()

	// Wait until both protocols have active writes flowing, then trigger live splits!
	deadline := time.Now().Add(5 * time.Second)
	for (pgDoneCnt.Load() < 5 || mgDoneCnt.Load() < 5) && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
	}

	splitKeys := [][]byte{
		[]byte("items"),
		[]byte("app.events"),
		[]byte("item-040"),
	}
	for _, sk := range splitKeys {
		target, err := dir.Lookup(ctx, sk)
		if err != nil {
			t.Fatalf("dir.Lookup(%q): %v", sk, err)
		}
		if string(target.StartKey) == string(sk) || (len(target.EndKey) > 0 && string(target.EndKey) == string(sk)) {
			continue
		}
		if _, err := coord.AdminSplit(ctx, target.RangeID, sk); err != nil {
			t.Fatalf("AdminSplit(%d, %q): %v", target.RangeID, sk, err)
		}
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("live-split protocol ingest error: %v", err)
	}

	// Verify 100% of PG rows and Mongo docs are durably readable.
	pgRead := dialPGTest(t, ps.PGAddr())
	defer func() { _ = pgRead.Close() }()
	qres := pgRead.SimpleQuery(`SELECT id, qty FROM items ORDER BY id`)
	if qres.err != nil {
		t.Fatalf("pgwire SELECT items: %v", qres.err)
	}
	if len(qres.rows) != pgRows {
		t.Fatalf("pgwire items rows=%d want %d", len(qres.rows), pgRows)
	}

	mgRead := dialMongoTest(t, ps.MongoAddr())
	defer func() { _ = mgRead.Close() }()
	docs := mongoFindDocs(t, mgRead, "app", "events")
	if len(docs) != mongoDocs {
		t.Fatalf("mongo app.events docs=%d want %d", len(docs), mongoDocs)
	}

	// Verify cross-protocol nativewire read sees all Mongo docs after live splits!
	nw := dialNativeTest(t, ctx, ps.NativeAddr())
	defer func() { _ = nw.Close() }()
	scanRes, err := nw.OpenScanWithOptions(ctx, "app.events", nativewire.CursorLimits{MaxItems: 200}, nativewire.ReadOptions{
		ConsistencyPolicy: nativewire.ConsistencyLinearizable,
	})
	if err != nil {
		t.Fatalf("nativewire OpenScan(app.events): %v", err)
	}
	if len(scanRes.Docs) != mongoDocs {
		t.Fatalf("nativewire app.events docs=%d want %d", len(scanRes.Docs), mongoDocs)
	}

	// Verify RangeCache self-healed to reflect the split ranges via 1-hop retries.
	if cache.Len() < 2 {
		t.Fatalf("expected RangeCache to self-heal >= 2 ranges via RangeEpochMismatchError, got %d", cache.Len())
	}
}

func TestRangeRouter_LiveMergeAndSpanRouting(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	provider := newRangeGatewayHostProvider(t)
	defer provider.CloseAll()

	dir, err := rangedir.NewDirectory(controlplane.NewMemoryStore())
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
	if _, err := provider.mountRange(ctx, initDesc); err != nil {
		t.Fatalf("mountRange: %v", err)
	}

	cache := rangedir.NewRangeCache(dir)
	if err := cache.Refresh(ctx); err != nil {
		t.Fatalf("cache.Refresh: %v", err)
	}
	coord, err := rangedir.NewSplitCoordinator(rangedir.SplitCoordinatorConfig{
		Directory: dir,
		Registry:  provider,
	})
	if err != nil {
		t.Fatalf("NewSplitCoordinator: %v", err)
	}
	rr, err := gateway.NewRangeRouter(gateway.RangeRouterConfig{
		Cache:    cache,
		Provider: provider,
	})
	if err != nil {
		t.Fatalf("NewRangeRouter: %v", err)
	}

	// Split R1 -> [R1("", "m"), R2("m", +inf)), leaving cache stale on purpose.
	splitOut, err := coord.AdminSplit(ctx, 1, []byte("m"))
	if err != nil {
		t.Fatalf("AdminSplit: %v", err)
	}
	// SubmitKey for "z9" must heal RangeCache in 1 hop and land on R2!
	_, targetDesc, err := rr.SubmitKey(ctx, []byte("z9"), "idem-z9", []byte("noop"))
	if err != nil {
		t.Fatalf("SubmitKey(z9) across split: %v", err)
	}
	if targetDesc.RangeID != splitOut.Right.RangeID {
		t.Fatalf("expected z9 routed to right range %d, got %d", splitOut.Right.RangeID, targetDesc.RangeID)
	}

	// RouteSpan across ["a", "z") must cover both R1 and R2 contiguously.
	span, err := rr.RouteSpan(ctx, []byte("a"), []byte("z"))
	if err != nil || len(span) != 2 {
		t.Fatalf("RouteSpan(a,z): len=%d err=%v", len(span), err)
	}

	// Now merge R1 + R2 -> R1("", +inf), leaving cache stale with 2 ranges!
	if _, err := coord.AdminMerge(ctx, splitOut.Left.RangeID, splitOut.Right.RangeID); err != nil {
		t.Fatalf("AdminMerge: %v", err)
	}
	// SubmitKey for "z99" must heal from RangeEpochMismatch/retired R2 and land on merged R1!
	_, mergedTarget, err := rr.SubmitKey(ctx, []byte("z99"), "idem-z99", []byte("noop"))
	if err != nil {
		t.Fatalf("SubmitKey(z99) across merge: %v", err)
	}
	if mergedTarget.RangeID != splitOut.Left.RangeID {
		t.Fatalf("expected z99 routed to merged range %d, got %d", splitOut.Left.RangeID, mergedTarget.RangeID)
	}
}

type remoteOnlyGWProvider struct {
	*rangeGatewayHostProvider
	remoteURL string
}

func (p *remoteOnlyGWProvider) LocalHost(_ string) *virtuallog.PartitionHost { return nil }
func (p *remoteOnlyGWProvider) PrimaryCandidates(_ context.Context, _ string, _ bool) ([]string, error) {
	return []string{p.remoteURL}, nil
}

// TestRangeRouter_ReadKeyExhaustionAndRemoteForwarding verifies Blocking Finding 4:
// (1) ReadKey NEVER returns nil without executing fn on retry exhaustion, and
// (2) SubmitKey transparently forwards to remote primary candidates when
// LocalHost(partID) == nil on a non-replica gateway node.
func TestRangeRouter_ReadKeyExhaustionAndRemoteForwarding(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	provider := newRangeGatewayHostProvider(t)
	defer provider.CloseAll()

	dir, err := rangedir.NewDirectory(controlplane.NewMemoryStore())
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
	h1, err := provider.mountRange(ctx, initDesc)
	if err != nil {
		t.Fatalf("mountRange: %v", err)
	}

	// 1. ReadKey retry exhaustion: bump host RangeEpoch ahead of _meta so every
	//    ReadKey attempt sees host.RangeEpoch() != desc.RangeEpoch. ReadKey MUST
	//    return ErrRangeEpochMismatch and NEVER nil!
	h1.SetRangeEpoch(99)
	cache := rangedir.NewRangeCache(dir)
	if err := cache.Refresh(ctx); err != nil {
		t.Fatalf("cache.Refresh: %v", err)
	}
	rr, err := gateway.NewRangeRouter(gateway.RangeRouterConfig{
		Cache:           cache,
		Provider:        provider,
		MaxEpochRetries: 2,
	})
	if err != nil {
		t.Fatalf("NewRangeRouter: %v", err)
	}
	fnCalled := false
	_, rerr := rr.ReadKey(ctx, []byte("k1"), virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(_ *treedb.DB) error {
		fnCalled = true
		return nil
	})
	if !errors.Is(rerr, virtuallog.ErrRangeEpochMismatch) {
		t.Fatalf("expected ReadKey retry exhaustion to return ErrRangeEpochMismatch, got %v", rerr)
	}
	if fnCalled {
		t.Fatalf("fn should not have been called when epoch mismatched")
	}

	// 2. Non-replica gateway forwarding: LocalHost(partID) == nil -> SubmitKey
	//    must forward cleanly to remote primary HTTP endpoint!
	var fwdHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fwdHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":           true,
			"watermark":    replication.Watermark{PartitionID: initDesc.PartitionID(), Epoch: 1, Term: 1, Index: 1},
			"response_b64": base64.StdEncoding.EncodeToString([]byte("fwd-ok")),
		})
	}))
	defer srv.Close()

	remoteProvider := &remoteOnlyGWProvider{
		rangeGatewayHostProvider: provider,
		remoteURL:                srv.URL,
	}
	remoteRR, err := gateway.NewRangeRouter(gateway.RangeRouterConfig{
		Cache:    cache,
		Provider: remoteProvider,
	})
	if err != nil {
		t.Fatalf("NewRangeRouter remote: %v", err)
	}
	res, targetDesc, err := remoteRR.SubmitKey(ctx, []byte("k1"), "idem-fwd-1", []byte("payload"))
	if err != nil {
		t.Fatalf("SubmitKey remote forwarding failed: %v", err)
	}
	if string(res.Response) != "fwd-ok" || targetDesc.RangeID != 1 || fwdHits.Load() != 1 {
		t.Fatalf("unexpected remote forward outcome: resp=%q desc=%+v hits=%d", res.Response, targetDesc, fwdHits.Load())
	}
}

type delayedLocalSplitProvider struct {
	*rangeGatewayHostProvider
	targetPartID      string
	targetRangeID     rangedir.RangeID
	pendingHost       *virtuallog.PartitionHost
	registerDelay     time.Duration
	firstNilMu        sync.Mutex
	firstNilAt        time.Time
	registered        bool
	nilLookups        atomic.Int32
	candidateLookups  atomic.Int32
	forceRefreshCalls atomic.Int32
}

func (p *delayedLocalSplitProvider) LocalHost(partitionID string) *virtuallog.PartitionHost {
	if partitionID == p.targetPartID {
		p.firstNilMu.Lock()
		if !p.registered {
			now := time.Now()
			if p.firstNilAt.IsZero() {
				p.firstNilAt = now
				p.nilLookups.Add(1)
				p.firstNilMu.Unlock()
				return nil
			}
			if now.Sub(p.firstNilAt) < p.registerDelay {
				p.nilLookups.Add(1)
				p.firstNilMu.Unlock()
				return nil
			}
			p.registered = true
			p.rangeGatewayHostProvider.mu.Lock()
			p.rangeGatewayHostProvider.hosts[p.targetPartID] = p.pendingHost
			p.rangeGatewayHostProvider.byID[p.targetRangeID] = p.pendingHost
			p.rangeGatewayHostProvider.mu.Unlock()
		}
		p.firstNilMu.Unlock()
	}
	return p.rangeGatewayHostProvider.LocalHost(partitionID)
}

func (p *delayedLocalSplitProvider) PrimaryCandidates(ctx context.Context, partitionID string, forceRefresh bool) ([]string, error) {
	p.candidateLookups.Add(1)
	if forceRefresh {
		p.forceRefreshCalls.Add(1)
	}
	return p.rangeGatewayHostProvider.PrimaryCandidates(ctx, partitionID, forceRefresh)
}

// TestRangeRouter_SubmitKey_FastLocalSplitRecovery verifies that when
// RangeCache publishes a newly split R_right whose LocalHost registers 500µs
// later, RangeRouter.SubmitKey stays on the sub-millisecond local re-check path
// with 0 remote-forwarding / 10ms retryBackoff escalations (and see
// TestRangeRouter_SubmitKey_FastLocalSplitRecovery_SimulatedClock for the exact
// < 2ms simulated-clock bound).
func TestRangeRouter_SubmitKey_FastLocalSplitRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	provider := newRangeGatewayHostProvider(t)
	defer provider.CloseAll()

	dir, err := rangedir.NewDirectory(controlplane.NewMemoryStore())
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
	if _, err := provider.mountRange(ctx, initDesc); err != nil {
		t.Fatalf("mountRange(R1): %v", err)
	}

	// Publish split [R1("", "m"), R2("m", +inf)) to directory & RangeCache
	// BEFORE mounting R2 locally so SubmitKey observes LocalHost(R2) == nil.
	splitLeft, splitRight, _, err := dir.CommitSplitDescriptors(ctx, initDesc.RangeID, initDesc.RangeEpoch, []byte("m"), 2)
	if err != nil {
		t.Fatalf("CommitSplitDescriptors: %v", err)
	}
	_ = splitLeft

	cache := rangedir.NewRangeCache(dir)
	if err := cache.Refresh(ctx); err != nil {
		t.Fatalf("cache.Refresh: %v", err)
	}

	// Pre-create R2's PartitionHost outside the timed window so the delayed
	// registration measures ONLY the router's backoff delay (not DB/host init).
	boundsR2 := replication.RangeBounds{StartKey: splitRight.StartKey, EndKey: splitRight.EndKey}
	llR2 := newGWMemLoglet(splitRight.PartitionID(), 1)
	hostR2, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: splitRight.PartitionID(),
		OwnerID:     "gw-node-1",
		SharedDB:    provider.db,
		RangeBounds: &boundsR2,
		RangeEpoch:  splitRight.RangeEpoch,
		Loglet:      llR2,
		ApplyFunc:   provider.applyFunc(),
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost(R2): %v", err)
	}
	defer func() { _ = hostR2.Close() }()

	// Pre-warm hostR2 before the timed window so cold DB/memtable init under
	// -race does not skew the backoff measurement.
	if _, err := hostR2.ProposeWithRangeCheck(ctx, splitRight.RangeEpoch, []byte("z-warmup"), "idem-warmup-r2", []byte("noop"), nil); err != nil {
		t.Fatalf("warmup hostR2: %v", err)
	}

	delayedProvider := &delayedLocalSplitProvider{
		rangeGatewayHostProvider: provider,
		targetPartID:             splitRight.PartitionID(),
		targetRangeID:            splitRight.RangeID,
		pendingHost:              hostR2,
		registerDelay:            500 * time.Microsecond,
	}

	rr, err := gateway.NewRangeRouter(gateway.RangeRouterConfig{
		Cache:    cache,
		Provider: delayedProvider,
	})
	if err != nil {
		t.Fatalf("NewRangeRouter: %v", err)
	}

	start := time.Now()
	_, gotDesc, err := rr.SubmitKey(ctx, []byte("z-after-split"), "idem-fast-split-1", []byte("noop"))
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("SubmitKey(R_right): %v", err)
	}
	if gotDesc.RangeID != splitRight.RangeID {
		t.Fatalf("routed to range %d, want %d", gotDesc.RangeID, splitRight.RangeID)
	}
	if gotNil := delayedProvider.nilLookups.Load(); gotNil < 1 {
		t.Fatalf("expected >= 1 LocalHost(R_right)==nil observations before registration, got %d", gotNil)
	}
	if gotCands, gotForce := delayedProvider.candidateLookups.Load(), delayedProvider.forceRefreshCalls.Load(); gotCands != 1 || gotForce != 0 {
		t.Fatalf("expected 0 remote-forwarding / retryBackoff escalations (candidateLookups=1, forceRefresh=0), got candidateLookups=%d forceRefresh=%d", gotCands, gotForce)
	}
	maxWallElapsed := 25 * time.Millisecond
	if raceDetectorEnabled {
		// Under -race on 2-vCPU CI runners executing ./... in parallel, a single
		// Go scheduler/GC pause can briefly exceed 25ms (observed 34ms even with
		// nilLookups=2, candidateLookups=1, forceRefresh=0). The deterministic
		// <2ms simulated-clock test below and the candidateLookups/forceRefresh
		// counters above enforce the fast-path invariant strictly; keep !race at
		// <25ms while allowing -race wall-clock headroom.
		maxWallElapsed = 150 * time.Millisecond
	}
	t.Logf("wall-clock fast local split recovery elapsed=%v nilLookups=%d candidateLookups=%d race=%v", elapsed, delayedProvider.nilLookups.Load(), delayedProvider.candidateLookups.Load(), raceDetectorEnabled)
	if elapsed >= maxWallElapsed {
		t.Fatalf("SubmitKey stalled %v waiting for LocalHost(R_right) (want < %v wall-clock sanity, race=%v)", elapsed, maxWallElapsed, raceDetectorEnabled)
	}
}

// TestRangeRouter_SubmitKey_FastLocalSplitRecovery_SimulatedClock proves
// deterministic < 2ms recovery under a simulated dst.World clock when
// LocalHost(R_right) registers 500µs after RangeCache publishes R_right.
func TestRangeRouter_SubmitKey_FastLocalSplitRecovery_SimulatedClock(t *testing.T) {
	provider := newRangeGatewayHostProvider(t)
	defer provider.CloseAll()

	baseCtx := context.Background()
	dir, err := rangedir.NewDirectory(controlplane.NewMemoryStore())
	if err != nil {
		t.Fatalf("NewDirectory: %v", err)
	}
	initDesc, _, err := dir.BootstrapInitialRange(baseCtx, rangedir.RangeDescriptor{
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
	if _, err := provider.mountRange(baseCtx, initDesc); err != nil {
		t.Fatalf("mountRange(R1): %v", err)
	}
	_, splitRight, _, err := dir.CommitSplitDescriptors(baseCtx, initDesc.RangeID, initDesc.RangeEpoch, []byte("m"), 2)
	if err != nil {
		t.Fatalf("CommitSplitDescriptors: %v", err)
	}
	cache := rangedir.NewRangeCache(dir)
	if err := cache.Refresh(baseCtx); err != nil {
		t.Fatalf("cache.Refresh: %v", err)
	}

	boundsR2 := replication.RangeBounds{StartKey: splitRight.StartKey, EndKey: splitRight.EndKey}
	llR2 := newGWMemLoglet(splitRight.PartitionID(), 1)
	hostR2, err := virtuallog.OpenPartitionHost(baseCtx, virtuallog.PartitionHostConfig{
		PartitionID: splitRight.PartitionID(),
		OwnerID:     "gw-node-1",
		SharedDB:    provider.db,
		RangeBounds: &boundsR2,
		RangeEpoch:  splitRight.RangeEpoch,
		Loglet:      llR2,
		ApplyFunc:   provider.applyFunc(),
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost(R2): %v", err)
	}
	defer func() { _ = hostR2.Close() }()

	dsttest.Run(t, dsttest.Options{Seeds: 1}, func(h *dsttest.Harness) {
		w := h.World()
		rr, err := gateway.NewRangeRouter(gateway.RangeRouterConfig{
			Cache:    cache,
			Provider: provider,
			World:    w,
		})
		if err != nil {
			t.Fatalf("NewRangeRouter: %v", err)
		}

		start := w.Now()
		w.Go(func() {
			w.Sleep(500 * time.Microsecond)
			provider.mu.Lock()
			provider.hosts[splitRight.PartitionID()] = hostR2
			provider.byID[splitRight.RangeID] = hostR2
			provider.mu.Unlock()
		})

		_, gotDesc, err := rr.SubmitKey(baseCtx, []byte("z-sim-split"), "idem-sim-split-1", []byte("noop"))
		elapsed := w.Now().Sub(start)
		if err != nil {
			t.Fatalf("SubmitKey(R_right): %v", err)
		}
		if gotDesc.RangeID != splitRight.RangeID {
			t.Fatalf("routed to range %d, want %d", gotDesc.RangeID, splitRight.RangeID)
		}
		if elapsed >= 2*time.Millisecond {
			t.Fatalf("simulated SubmitKey stalled %v waiting for LocalHost(R_right) (want < 2ms)", elapsed)
		}
	})
}

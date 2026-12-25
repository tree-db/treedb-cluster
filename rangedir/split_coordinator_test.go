package rangedir_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"path/filepath"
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

type coordMemLoglet struct {
	mu          sync.Mutex
	partitionID string
	epoch       uint64
	sealed      bool
	closed      bool
	records     []virtuallog.Record
	seen        map[string]replication.Watermark
}

func newCoordMemLoglet(partID string, epoch uint64) *coordMemLoglet {
	return &coordMemLoglet{
		partitionID: partID,
		epoch:       epoch,
		seen:        make(map[string]replication.Watermark),
	}
}

func (l *coordMemLoglet) Tier() virtuallog.Tier { return virtuallog.TierHotSafekeeper }
func (l *coordMemLoglet) Epoch() uint64         { return l.epoch }
func (l *coordMemLoglet) PartitionID() string   { return l.partitionID }

func (l *coordMemLoglet) Append(_ context.Context, env replication.CommandEnvelope) (replication.Watermark, error) {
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

func (l *coordMemLoglet) ReadRange(_ context.Context, fromIndex uint64, limit int) ([]virtuallog.Record, error) {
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

func (l *coordMemLoglet) Seal(_ context.Context) (uint64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.sealed = true
	return uint64(len(l.records)), nil
}

func (l *coordMemLoglet) Watermark(_ context.Context) (replication.Watermark, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return replication.Watermark{PartitionID: l.partitionID, Epoch: l.epoch, Term: 1, Index: uint64(len(l.records))}, nil
}

func (l *coordMemLoglet) Close() error {
	l.mu.Lock()
	l.closed = true
	l.mu.Unlock()
	return nil
}

func coordEncKV(k, v []byte) []byte {
	b := make([]byte, 5+len(k)+len(v))
	b[0] = 0x50
	binary.BigEndian.PutUint32(b[1:5], uint32(len(k)))
	copy(b[5:5+len(k)], k)
	copy(b[5+len(k):], v)
	return b
}

func coordApplyKV(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
	if len(env.Payload) < 5 || env.Payload[0] != 0x50 {
		return nil, errors.New("bad kv payload")
	}
	kl := int(binary.BigEndian.Uint32(env.Payload[1:5]))
	if kl <= 0 || 5+kl > len(env.Payload) {
		return nil, errors.New("bad kv key len")
	}
	if err := batch.Set(env.Payload[5:5+kl], env.Payload[5+kl:]); err != nil {
		return nil, err
	}
	return []byte("ok"), nil
}

type coordTestReg struct {
	mu      sync.RWMutex
	db      *treedb.DB
	hosts   map[rangedir.RangeID]*virtuallog.PartitionHost
	loglets map[rangedir.RangeID]*coordMemLoglet
}

func newCoordTestReg(t *testing.T) *coordTestReg {
	t.Helper()
	opts := treedb.Options{Dir: filepath.Join(t.TempDir(), "db")}
	treedb.ApplyProfile(&opts, treedb.ProfileCommandWALRelaxed)
	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return &coordTestReg{
		db:      db,
		hosts:   make(map[rangedir.RangeID]*virtuallog.PartitionHost),
		loglets: make(map[rangedir.RangeID]*coordMemLoglet),
	}
}

func (r *coordTestReg) mount(ctx context.Context, d rangedir.RangeDescriptor) (*virtuallog.PartitionHost, *coordMemLoglet, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if h, ok := r.hosts[d.RangeID]; ok {
		return h, r.loglets[d.RangeID], nil
	}
	ll := newCoordMemLoglet(d.PartitionID(), 1)
	b := replication.RangeBounds{StartKey: d.StartKey, EndKey: d.EndKey}
	h, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: d.PartitionID(),
		OwnerID:     "n1",
		SharedDB:    r.db,
		RangeBounds: &b,
		RangeEpoch:  d.RangeEpoch,
		Loglet:      ll,
		ApplyFunc:   coordApplyKV,
	})
	if err != nil {
		return nil, nil, err
	}
	r.hosts[d.RangeID] = h
	r.loglets[d.RangeID] = ll
	return h, ll, nil
}

func (r *coordTestReg) Host(id rangedir.RangeID) *virtuallog.PartitionHost {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.hosts[id]
}

func (r *coordTestReg) BootSplitRight(ctx context.Context, _, right rangedir.RangeDescriptor) (*virtuallog.PartitionHost, error) {
	h, _, err := r.mount(ctx, right)
	return h, err
}

func (r *coordTestReg) RetireMergedRight(_ context.Context, rightID rangedir.RangeID, _ rangedir.RangeDescriptor) error {
	r.mu.Lock()
	h := r.hosts[rightID]
	delete(r.hosts, rightID)
	r.mu.Unlock()
	if h != nil {
		return h.Close()
	}
	return nil
}

func (r *coordTestReg) CloseAll() {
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

func TestSplitCoordinator_MergeReplicaMismatchAndAlignerAndAutoMerge(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	reg := newCoordTestReg(t)
	defer reg.CloseAll()

	dir, err := rangedir.NewDirectory(controlplane.NewMemoryStore())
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
	h1, _, err := reg.mount(ctx, initDesc)
	if err != nil {
		t.Fatalf("mount: %v", err)
	}
	if _, err := h1.Propose(ctx, "k1", coordEncKV([]byte("a"), []byte("1")), nil); err != nil {
		t.Fatalf("put a: %v", err)
	}
	if _, err := h1.Propose(ctx, "k2", coordEncKV([]byte("z"), []byte("2")), nil); err != nil {
		t.Fatalf("put z: %v", err)
	}

	cache := rangedir.NewRangeCache(dir)
	coord, err := rangedir.NewSplitCoordinator(rangedir.SplitCoordinatorConfig{
		Directory: dir,
		Cache:     cache,
		Registry:  reg,
	})
	if err != nil {
		t.Fatalf("NewSplitCoordinator: %v", err)
	}

	splitOut, err := coord.AdminSplit(ctx, 1, []byte("m"))
	if err != nil {
		t.Fatalf("AdminSplit: %v", err)
	}

	// Conflicting racing SplitBarrier at the same already-committed NextRangeEpoch
	// MUST return ErrRangeEpochMismatch rather than false Duplicate=true.
	_, raceErr := h1.ProposeSplitBarrier(ctx, virtuallog.SplitBarrierPayload{
		ParentPartitionID: initDesc.PartitionID(),
		NewPartitionID:    rangedir.RangeID(99).PartitionID(),
		NewRangeID:        99,
		SplitKey:          []byte("g"),
		NextRangeEpoch:    splitOut.Left.RangeEpoch,
	})
	if !errors.Is(raceErr, virtuallog.ErrRangeEpochMismatch) {
		t.Fatalf("expected ErrRangeEpochMismatch on stale conflicting split, got %v", raceErr)
	}

	// Mutate right's replica set in _meta so AdminMerge fails closed without ReplicaAligner.
	updatedRight, _, err := dir.UpdateRangeReplicas(ctx, splitOut.Right.RangeID, splitOut.Right.RangeEpoch,
		[]uint64{1, 2, 4}, nil, 1, splitOut.Right.ConsensusEpoch+1, virtuallog.TierHotSafekeeper)
	if err != nil {
		t.Fatalf("UpdateRangeReplicas: %v", err)
	}
	if _, err := coord.AdminMerge(ctx, splitOut.Left.RangeID, updatedRight.RangeID); !errors.Is(err, rangedir.ErrInvalidRangeLayout) {
		t.Fatalf("expected ErrInvalidRangeLayout on mismatched replicas, got %v", err)
	}

	// With ReplicaAligner configured, AutoSplitWatcher invokes AdminMerge ->
	// ReplicaAligner automatically to align right's replicas before merging!
	var alignerCalled atomic.Bool
	alignedCoord, err := rangedir.NewSplitCoordinator(rangedir.SplitCoordinatorConfig{
		Directory: dir,
		Cache:     cache,
		Registry:  reg,
		ReplicaAligner: func(ctx context.Context, left, right rangedir.RangeDescriptor) (rangedir.RangeDescriptor, rangedir.RangeDescriptor, error) {
			alignerCalled.Store(true)
			alignedR, _, uerr := dir.UpdateRangeReplicas(ctx, right.RangeID, right.RangeEpoch,
				left.Voters, left.Learners, left.LeaseholderNodeID, right.ConsensusEpoch+1, left.Tier)
			if uerr != nil {
				return rangedir.RangeDescriptor{}, rangedir.RangeDescriptor{}, uerr
			}
			reg.Host(right.RangeID).SetRangeEpoch(alignedR.RangeEpoch)
			return left, alignedR, nil
		},
	})
	if err != nil {
		t.Fatalf("NewSplitCoordinator aligned: %v", err)
	}

	// AutoSplitWatcher with low-watermark MergeSizeBytes triggers auto-merge
	// AND genuinely invokes alignedCoord's ReplicaAligner!
	watcher, err := rangedir.NewAutoSplitWatcher(rangedir.AutoSplitConfig{
		Coordinator:    alignedCoord,
		Directory:      dir,
		Registry:       reg,
		SplitSizeBytes: 1 << 20,
		MergeSizeBytes: 64 << 10,
	})
	if err != nil {
		t.Fatalf("NewAutoSplitWatcher: %v", err)
	}
	_, merges, err := watcher.CheckOnce(ctx)
	if err != nil {
		t.Fatalf("watcher.CheckOnce: %v", err)
	}
	if merges != 1 {
		t.Fatalf("expected 1 auto-merge, got %d", merges)
	}
	if !alignerCalled.Load() {
		t.Fatalf("expected ReplicaAligner callback to be invoked by watcher.CheckOnce -> AdminMerge")
	}

	// Verify retired RangeIDs are NEVER reused after merge + coordinator restart!
	restartedCoord, err := rangedir.NewSplitCoordinator(rangedir.SplitCoordinatorConfig{
		Directory: dir,
		Cache:     cache,
		Registry:  reg,
	})
	if err != nil {
		t.Fatalf("restarted NewSplitCoordinator: %v", err)
	}
	nextID, err := restartedCoord.AllocateRangeID(ctx)
	if err != nil {
		t.Fatalf("restarted AllocateRangeID: %v", err)
	}
	if nextID <= splitOut.Right.RangeID {
		t.Fatalf("reused retired RangeID after merge+restart: allocated %d <= retired %d", nextID, splitOut.Right.RangeID)
	}

	snap, _, err := dir.Snapshot(ctx)
	if err != nil || len(snap) != 1 {
		t.Fatalf("expected 1 merged range in _meta, got %d err=%v", len(snap), err)
	}
	// Both keys 'a' and 'z' remain intact with zero copies.
	for k, want := range map[string]string{"a": "1", "z": "2"} {
		got, gerr := reg.db.Get([]byte(k))
		if gerr != nil || !bytes.Equal(got, []byte(want)) {
			t.Fatalf("key %q: got=%q err=%v want=%q", k, got, gerr, want)
		}
	}
}

func TestFollowerSyncOnce_TailsSplitBarrierAndPostSplitOutOfBoundsEntry(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Primary SharedDB & Follower SharedDB sharing the same replicated Loglet.
	primaryReg := newCoordTestReg(t)
	defer primaryReg.CloseAll()
	followerReg := newCoordTestReg(t)
	defer followerReg.CloseAll()

	desc := rangedir.RangeDescriptor{
		RangeID:    1,
		RangeEpoch: 1,
		Voters:     []uint64{1, 2},
	}
	pHost, sharedLoglet, err := primaryReg.mount(ctx, desc)
	if err != nil {
		t.Fatalf("mount primary: %v", err)
	}
	fBounds := replication.RangeBounds{}
	fHost, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: desc.PartitionID(),
		OwnerID:     "n2",
		SharedDB:    followerReg.db,
		RangeBounds: &fBounds,
		RangeEpoch:  1,
		Loglet:      sharedLoglet,
		ApplyFunc:   coordApplyKV,
	}, virtuallog.ReplicaOptions{AutoStartTailing: false})
	if err != nil {
		t.Fatalf("OpenReplicaHost: %v", err)
	}
	defer func() { _ = fHost.CloseLocalOnly() }()

	// Pre-split writes.
	if _, err := pHost.Propose(ctx, "pre-1", coordEncKV([]byte("a1"), []byte("va1")), nil); err != nil {
		t.Fatalf("pre-1: %v", err)
	}
	if _, err := pHost.Propose(ctx, "pre-2", coordEncKV([]byte("z1"), []byte("vz1")), nil); err != nil {
		t.Fatalf("pre-2: %v", err)
	}

	// Commit SplitBarrier at "m".
	if _, err := pHost.ProposeSplitBarrier(ctx, virtuallog.SplitBarrierPayload{
		ParentPartitionID: desc.PartitionID(),
		NewPartitionID:    rangedir.RangeID(2).PartitionID(),
		NewRangeID:        2,
		SplitKey:          []byte("m"),
		NextRangeEpoch:    2,
	}); err != nil {
		t.Fatalf("ProposeSplitBarrier: %v", err)
	}

	// Simulate an in-flight post-split write for key "z2" (>= "m") committed into
	// R1's log right behind SplitBarrier, followed by a valid left key "a2".
	_, oobErr := pHost.Propose(ctx, "post-oob", coordEncKV([]byte("z2"), []byte("vz2")), nil)
	if !errors.Is(oobErr, virtuallog.ErrRangeEpochMismatch) {
		t.Fatalf("expected ErrRangeEpochMismatch on post-split oob key, got %v", oobErr)
	}
	if _, err := pHost.Propose(ctx, "post-ok", coordEncKV([]byte("a2"), []byte("va2")), nil); err != nil {
		t.Fatalf("post-ok: %v", err)
	}

	// Follower tails the entire log via SyncOnce: must apply SplitBarrier, cleanly
	// skip post-oob with 0 mutations, and apply post-ok!
	if _, err := fHost.SyncOnce(ctx); err != nil {
		t.Fatalf("follower SyncOnce: %v", err)
	}
	if fHost.RangeEpoch() != 2 {
		t.Fatalf("follower RangeEpoch=%d want 2", fHost.RangeEpoch())
	}
	gotFBounds, ok := fHost.RangeBounds()
	if !ok || string(gotFBounds.EndKey) != "m" {
		t.Fatalf("follower bounds=[%q,%q) want [\"\",\"m\")", gotFBounds.StartKey, gotFBounds.EndKey)
	}
	// Verify "a2" applied and "z2" was NOT written on follower!
	if v, err := followerReg.db.Get([]byte("a2")); err != nil || string(v) != "va2" {
		t.Fatalf("follower key a2: got=%q err=%v want va2", v, err)
	}
	if v, err := followerReg.db.Get([]byte("z2")); err == nil && len(v) > 0 {
		t.Fatalf("follower should NOT have out-of-bounds key z2, got val=%q", v)
	} else if err != nil && !errors.Is(err, treedb.ErrKeyNotFound) {
		t.Fatalf("unexpected Get(z2) error: %v", err)
	}
	// Verify R2's initial watermark was atomically persisted on follower SharedDB!
	r2Applier, err := replication.NewStateApplier(followerReg.db, replication.Options{
		UseSystemRangeNamespace: true,
	})
	if err != nil {
		t.Fatalf("r2Applier: %v", err)
	}
	r2WM, err := r2Applier.AppliedWatermark(rangedir.RangeID(2).PartitionID())
	if err != nil {
		t.Fatalf("r2 AppliedWatermark: %v", err)
	}
	if r2WM.Epoch != 1 || r2WM.Index != 0 {
		t.Fatalf("expected follower R2 initial watermark (Epoch=1, Index=0), got %+v", r2WM)
	}
	_ = fmt.Sprintf("verified follower R2 watermark %+v", r2WM)
}

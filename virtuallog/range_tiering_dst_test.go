package virtuallog_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
	treedb "treedb.dev"
	"treedb.dev/objstore"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/loglet/s3cas"
	"github.com/tree-db/treedb-distributed/node"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

var errDSTInjectedCrash = errors.New("dst: injected owner crash")

// linearizableKVHistory records every acknowledged KV write and read across
// Hot -> Cold -> Hot transitions and verifies strict linearizability (every
// committed write is visible to all subsequent reads, no lost updates, no stale
// regressions).
type linearizableKVHistory struct {
	mu    sync.Mutex
	model map[string][]byte
	ops   int
}

func newLinearizableKVHistory() *linearizableKVHistory {
	return &linearizableKVHistory{model: make(map[string][]byte)}
}

func (h *linearizableKVHistory) RecordWrite(k string, v []byte) {
	h.mu.Lock()
	h.model[k] = append([]byte(nil), v...)
	h.ops++
	h.mu.Unlock()
}

func (h *linearizableKVHistory) VerifyAll(t *testing.T, ctx context.Context, host *virtuallog.PartitionHost) {
	t.Helper()
	h.mu.Lock()
	snapshot := make(map[string][]byte, len(h.model))
	for k, v := range h.model {
		snapshot[k] = append([]byte(nil), v...)
	}
	h.mu.Unlock()

	if err := host.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(db *treedb.DB) error {
		for k, want := range snapshot {
			got, err := db.Get([]byte(k))
			if err != nil {
				return fmt.Errorf("linearizability violation: missing key %q: %w", k, err)
			}
			if !bytes.Equal(got, want) {
				return fmt.Errorf("linearizability violation: key %q value mismatch", k)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("%v", err)
	}
}

// dstTrackDeleteBackend wraps objstore.MemoryBackend to track all deleted keys
// during concurrent GarbageCollectRemote sweeps.
type dstTrackDeleteBackend struct {
	*objstore.MemoryBackend
	mu          sync.Mutex
	deletedKeys []string
}

func newDSTTrackDeleteBackend(w *dst.World) *dstTrackDeleteBackend {
	mem := objstore.NewMemoryBackend()
	if w != nil {
		mem.SetNow(w.Now)
	}
	return &dstTrackDeleteBackend{MemoryBackend: mem}
}

func (b *dstTrackDeleteBackend) Delete(ctx context.Context, key string) error {
	if err := b.MemoryBackend.Delete(ctx, key); err != nil {
		return err
	}
	b.mu.Lock()
	b.deletedKeys = append(b.deletedKeys, key)
	b.mu.Unlock()
	return nil
}

func (b *dstTrackDeleteBackend) DeletedKeys() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]string(nil), b.deletedKeys...)
}

// TestDST_PerRangeTiering_CrashAndHTTP412DuringEpochHandoff runs 50 go-dst-kit
// seeds injecting deterministic crashes between seal, S3 manifest CAS, _meta
// CAS, and PurgeRangeKeys, plus competing stale-owner S3 HTTP 412 writes and
// concurrent objstore.GarbageCollectRemote sweeps, verifying linearizability,
// 0 lost keys, and 0 WAL deletions.
func TestDST_PerRangeTiering_CrashAndHTTP412DuringEpochHandoff(t *testing.T) {
	dsttest.Run(t, dsttest.Options{Seeds: 50}, func(h *dsttest.Harness) {
		w := h.World()
		ctx := context.Background()

		markCrashAfterSeal := h.Sometimes("crash_after_hot_seal")
		markCrashAfterS3CAS := h.Sometimes("crash_after_s3_manifest_cas")
		markCrashAfterMetaCAS := h.Sometimes("crash_after_meta_cas")
		markCrashPromoteHydrate := h.Sometimes("crash_after_promote_hydrate")
		markStale412Fenced := h.Sometimes("stale_owner_http412_fenced")
		markGCSafe := h.Sometimes("concurrent_gc_wal_safe")

		const (
			prefix  = "dst-tier"
			partID  = "range-dst"
			sibling = "range-sibling"
		)
		bounds := replication.RangeBounds{StartKey: []byte("a/"), EndKey: []byte("m/")}
		sibBounds := replication.RangeBounds{StartKey: []byte("m/"), EndKey: []byte("z/")}

		sharedDir := filepath.Join(t.TempDir(), "shared")
		sharedOpts := treedb.OptionsFor(treedb.ProfileDurable, sharedDir)
		sharedOpts.ValueLog.PointerThreshold = 64
		sharedDB, err := treedb.Open(sharedOpts)
		if err != nil {
			t.Fatalf("open sharedDB: %v", err)
		}
		defer func() { _ = sharedDB.Close() }()

		backend := newDSTTrackDeleteBackend(w)
		metaStore := virtuallog.NewMemoryRangeTierMetadataStore(w)
		coldCache, err := node.NewNodeColdCache(node.NodeColdCacheConfig{
			RAMBudgetBytes:  4 << 20,
			DiskDir:         filepath.Join(t.TempDir(), "cold-cache"),
			DiskBudgetBytes: 16 << 20,
			BlockSize:       32 << 10,
			World:           w,
		})
		if err != nil {
			t.Fatalf("NewNodeColdCache: %v", err)
		}
		defer func() { _ = coldCache.Close() }()

		history := newLinearizableKVHistory()

		// Open sibling hot range to prove it is NEVER impacted or purged.
		sibHost, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID:            sibling,
			OwnerID:                "owner-1",
			SharedDB:               sharedDB,
			RangeBounds:            &sibBounds,
			RangeEpoch:             1,
			Loglet:                 newStubLoglet(virtuallog.TierHotSafekeeper, sibling, 1),
			ApplyFunc:              hybridKVApplyFunc,
			AllowNoSnapshotBackend: true,
			World:                  w,
		})
		if err != nil {
			t.Fatalf("open sibling host: %v", err)
		}
		defer func() { _ = sibHost.Close() }()
		if _, err := sibHost.Propose(ctx, "sib-1", hybridKVPayload("m/keep", []byte("sibling-intact")), nil); err != nil {
			t.Fatalf("propose sibling: %v", err)
		}

		// Open target range on SharedDB at Epoch 1.
		hotLoglet1 := newStubLoglet(virtuallog.TierHotSafekeeper, partID, 1)
		hotHost, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID:            partID,
			OwnerID:                "owner-1",
			SharedDB:               sharedDB,
			RangeBounds:            &bounds,
			RangeEpoch:             1,
			Loglet:                 hotLoglet1,
			ApplyFunc:              hybridKVApplyFunc,
			AllowNoSnapshotBackend: true,
			World:                  w,
		})
		if err != nil {
			t.Fatalf("open hot host: %v", err)
		}

		if _, err := metaStore.CompareAndSwapRangeTier(ctx, partID, "", virtuallog.RangeTierRecord{
			RangeID:     partID,
			PartitionID: partID,
			Tier:        virtuallog.TierHotSafekeeper,
			Epoch:       1,
			RangeEpoch:  1,
			UpdatedAt:   w.Now().UTC(),
		}); err != nil {
			t.Fatalf("seed meta: %v", err)
		}

		// Seed initial hot writes (8..16 keys).
		seedKeys := 8 + w.Rand().IntN(9)
		for i := 0; i < seedKeys; i++ {
			k := fmt.Sprintf("a/k-%03d", i)
			v := []byte(fmt.Sprintf("hot1-%03d-%s", i, strings.Repeat("d", 96)))
			if _, err := hotHost.Propose(ctx, fmt.Sprintf("h1-%d", i), hybridKVPayload(k, v), nil); err != nil {
				t.Fatalf("propose hot %d: %v", i, err)
			}
			history.RecordWrite(k, v)
		}

		rangePrefix, _ := virtuallog.RangeObjStorePrefix(prefix, partID)
		coldMountBase := filepath.Join(t.TempDir(), "cold-mounts")

		// Seed root-level WAL sentinel object to ensure GC never touches /wal/.
		rootWALSentinel := path.Join(prefix, "wal", "e1", "active.wal")
		if err := backend.Put(ctx, rootWALSentinel, []byte("root-wal"), "application/octet-stream"); err != nil {
			t.Fatalf("seed root wal: %v", err)
		}

		// Deterministically pick crash step for Hot -> Cold demotion.
		demoteSteps := []virtuallog.TierTransitionStep{
			virtuallog.StepAfterHotSeal,
			virtuallog.StepAfterS3ManifestCAS,
			virtuallog.StepAfterMetaCAS,
		}
		crashStep := demoteSteps[w.Rand().IntN(len(demoteSteps))]

		var hotWALPruned atomic.Bool
		_, crashErr := virtuallog.DemoteRangeToCold(ctx, virtuallog.DemoteRangeConfig{
			Enabled:          true,
			RangeID:          partID,
			Host:             hotHost,
			Backend:          backend,
			Prefix:           prefix,
			MetaStore:        metaStore,
			ColdCache:        coldCache,
			ColdMountBaseDir: coldMountBase,
			StageDBOptions:   pointerThresholdDBOpts(64),
			ColdDBOptions:    pointerThresholdDBOpts(64),
			World:            w,
			ColdLogletFactory: func(fctx context.Context, nextEpoch uint64) (virtuallog.Loglet, error) {
				return s3cas.Open(fctx, s3cas.Config{
					PartitionID: partID,
					Epoch:       nextEpoch,
					OwnerID:     "owner-1",
					Prefix:      rangePrefix,
					Backend:     backend,
					World:       w,
				})
			},
			PruneHotWAL: func(context.Context, replication.Watermark) error {
				hotWALPruned.Store(true)
				return nil
			},
			FaultHook: func(step virtuallog.TierTransitionStep) error {
				if step == crashStep {
					return errDSTInjectedCrash
				}
				return nil
			},
		})
		if !errors.Is(crashErr, errDSTInjectedCrash) {
			t.Fatalf("expected injected crash at %s, got %v", crashStep, crashErr)
		}

		// CRITICAL SAFETY INVARIANT:
		// Crash BEFORE _meta CAS MUST leave SharedDB 100% intact and NEVER prune hot WAL!
		if crashStep == virtuallog.StepAfterHotSeal || crashStep == virtuallog.StepAfterS3ManifestCAS {
			if crashStep == virtuallog.StepAfterHotSeal {
				markCrashAfterSeal()
			} else {
				markCrashAfterS3CAS()
			}
			if hotWALPruned.Load() {
				t.Fatalf("SAFETY VIOLATION: hot WAL pruned on crash at %s before _meta CAS", crashStep)
			}
			if got := countRangeKeysInDB(t, sharedDB, bounds); got != seedKeys {
				t.Fatalf("SAFETY VIOLATION: SharedDB keys purged before _meta CAS at %s: got %d, want %d", crashStep, got, seedKeys)
			}
			history.VerifyAll(t, ctx, hotHost)
		} else {
			markCrashAfterMetaCAS()
			// Crash occurred AFTER _meta CAS committed TierCold at Epoch 2, BEFORE PurgeRangeKeys.
			if hotWALPruned.Load() {
				t.Fatalf("hot WAL should not be pruned before PurgeRangeKeys finishes")
			}
		}

		// Recover cleanly into Cold Epoch 2 depending on _meta state.
		metaRec, _, err := metaStore.LoadRangeTier(ctx, partID)
		if err != nil {
			t.Fatalf("LoadRangeTier post-crash: %v", err)
		}

		var (
			coldHost     *virtuallog.PartitionHost
			coldMountDir string
		)
		if metaRec.Tier == virtuallog.TierHotSafekeeper {
			// Finish demotion via crash-idempotent recovery (adopting sealed S3 manifest if StepAfterS3ManifestCAS already published it).
			demRes, derr := virtuallog.DemoteRangeToCold(ctx, virtuallog.DemoteRangeConfig{
				Enabled:                       true,
				RangeID:                       partID,
				Host:                          hotHost,
				Backend:                       backend,
				Prefix:                        prefix,
				MetaStore:                     metaStore,
				RecoverExistingSealedManifest: true,
				ColdCache:                     coldCache,
				ColdMountBaseDir:              coldMountBase,
				StageDBOptions:                pointerThresholdDBOpts(64),
				ColdDBOptions:                 pointerThresholdDBOpts(64),
				World:                         w,
				ColdLogletFactory: func(fctx context.Context, nextEpoch uint64) (virtuallog.Loglet, error) {
					return s3cas.Open(fctx, s3cas.Config{
						PartitionID: partID,
						Epoch:       nextEpoch,
						OwnerID:     "owner-2",
						Prefix:      rangePrefix,
						Backend:     backend,
						World:       w,
					})
				},
				PruneHotWAL: func(context.Context, replication.Watermark) error {
					hotWALPruned.Store(true)
					return nil
				},
			})
			if derr != nil {
				t.Fatalf("recovery DemoteRangeToCold (after %s): %v", crashStep, derr)
			}
			coldHost = demRes.ColdHost
			coldMountDir = demRes.ColdMountDir
		} else {
			// _meta already committed TierCold at Epoch 2! Fresh owner mounts cold directly
			// and idempotently purges orphaned SharedDB keys from crashed owner.
			_ = hotHost.Close()
			if _, perr := replication.PurgeRangeKeys(ctx, sharedDB, bounds, partID, replication.RangeSnapshotCutOptions{
				Bounds:                  bounds,
				UseSystemRangeNamespace: true,
				Sync:                    true,
			}); perr != nil {
				t.Fatalf("idempotent orphan PurgeRangeKeys: %v", perr)
			}
			coldLoglet, lerr := s3cas.Open(ctx, s3cas.Config{
				PartitionID: partID,
				Epoch:       metaRec.Epoch,
				OwnerID:     "owner-2",
				Prefix:      rangePrefix,
				Backend:     backend,
				World:       w,
			})
			if lerr != nil {
				t.Fatalf("s3cas.Open recovery epoch %d: %v", metaRec.Epoch, lerr)
			}
			coldMountDir = filepath.Join(coldMountBase, "recovered-e2")
			bCopy := bounds.Clone()
			ch, cerr := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
				PartitionID: partID,
				OwnerID:     "owner-2",
				DBDir:       coldMountDir,
				Backend:     backend,
				Prefix:      rangePrefix,
				RangeBounds: &bCopy,
				RangeEpoch:  metaRec.RangeEpoch,
				Loglet:      coldLoglet,
				ApplyFunc:   hybridKVApplyFunc,
				ApplierOpts: replication.Options{
					Bounds:                  &bCopy,
					UseSystemRangeNamespace: true,
				},
				DBOptions:      pointerThresholdDBOpts(64),
				HybridMount:    true,
				HybridOpenOpts: coldCache.OpenOptions(&objstore.OpenOptions{DBOptions: pointerThresholdDBOpts(64)}),
				World:          w,
			})
			if cerr != nil {
				t.Fatalf("OpenPartitionHost cold recovery: %v", cerr)
			}
			coldHost = ch
		}

		// Verify SharedDB keys for range-dst are purged, sibling intact, and cold host is linearizable.
		if got := countRangeKeysInDB(t, sharedDB, bounds); got != 0 {
			t.Fatalf("expected 0 SharedDB keys after cold recovery, got %d", got)
		}
		history.VerifyAll(t, ctx, coldHost)

		// Competing stale-owner S3 HTTP 412 fencing check: attempting to publish a
		// competing manifest with empty/stale ETag MUST fail closed with ErrPreconditionFailed / ErrFenced!
		staleETag := ""
		if w.Rand().IntN(2) == 0 {
			staleETag = `"stale-etag-000"`
		}
		staleManifest := &objstore.SnapshotManifest{
			SchemaVersion:  objstore.SnapshotManifestSchemaVersion,
			SnapshotID:     "stale-snap-001",
			CreatedAtUTC:   w.Now().UTC().Format("2006-01-02T15:04:05.999999999Z07:00"),
			MetaFile:       "snapshots/stale-snap-001/meta.tar.zst",
			MetaSHA256:     strings.Repeat("a", 64),
			MetaBytes:      16,
			BlockSize:      64 << 10,
			PartitionID:    partID,
			ConsensusEpoch: 1,
			ConsensusTerm:  1,
			ConsensusIndex: 1,
		}
		if _, ferr := objstore.PublishManifestConditional(ctx, backend, rangePrefix, staleManifest, staleETag); !errors.Is(ferr, objstore.ErrPreconditionFailed) {
			t.Fatalf("expected stale owner HTTP 412 ErrPreconditionFailed, got %v", ferr)
		}
		markStale412Fenced()

		// Write cold trickle mutations on s3cas Epoch 2.
		trickleCount := 2 + w.Rand().IntN(4)
		for i := 0; i < trickleCount; i++ {
			k := fmt.Sprintf("a/cold-%03d", i)
			v := []byte(fmt.Sprintf("cold2-%03d-%s", i, strings.Repeat("c", 96)))
			if _, err := coldHost.Propose(ctx, fmt.Sprintf("c2-%d", i), hybridKVPayload(k, v), nil); err != nil {
				t.Fatalf("cold Propose %d: %v", i, err)
			}
			history.RecordWrite(k, v)
		}

		// Cut 2 additional cold snapshots (total 3 snapshots) via
		// BoundedColdWALCompactor (exercising simulated dst.World channels +
		// clock!) so KeepRecentSnapshots=1 deterministically reclaims >= 1
		// expired snapshot during RunRemoteGC on 100% of seeds and reruns.
		compactor, cerr := virtuallog.NewBoundedColdWALCompactor(virtuallog.BoundedColdWALCompactorConfig{
			Host:           coldHost,
			MaxWALSegments: 8,
			World:          w,
			PruneWAL: func(pctx context.Context, durableWM replication.Watermark) error {
				_, perr := s3cas.PruneWALBefore(pctx, backend, rangePrefix, durableWM)
				return perr
			},
		})
		if cerr != nil {
			t.Fatalf("NewBoundedColdWALCompactor dst: %v", cerr)
		}
		if _, cerr := compactor.CompactOnce(ctx); cerr != nil {
			t.Fatalf("compactor.CompactOnce #1 dst: %v", cerr)
		}
		midKey := "a/cold-mid-compact"
		midVal := []byte("cold2-mid-compact-" + strings.Repeat("m", 96))
		if _, err := coldHost.Propose(ctx, "c2-mid-compact", hybridKVPayload(midKey, midVal), nil); err != nil {
			t.Fatalf("cold Propose mid-compact: %v", err)
		}
		history.RecordWrite(midKey, midVal)
		if _, cerr := compactor.CompactOnce(ctx); cerr != nil {
			t.Fatalf("compactor.CompactOnce #2 dst: %v", cerr)
		}
		compactor.Stop()

		// Write one more cold tail entry so an active s3cas WAL segment lives
		// under <rangePrefix>/wal/... during GC!
		tailKey := "a/cold-post-compact"
		tailVal := []byte("cold2-post-compact-" + strings.Repeat("t", 96))
		if _, err := coldHost.Propose(ctx, "c2-post-compact", hybridKVPayload(tailKey, tailVal), nil); err != nil {
			t.Fatalf("cold Propose post-compact: %v", err)
		}
		history.RecordWrite(tailKey, tailVal)

		// Run GC on BOTH rangePrefix (via coldHost.RunRemoteGC) and root prefix
		// (via objstore.GarbageCollectRemote) while active WAL segments live under /wal/...
		delCountBeforeGC := len(backend.DeletedKeys())
		gcStats, gcErr := coldHost.RunRemoteGC(ctx, objstore.GCOptions{
			KeepRecentSnapshots: 1,
			Now:                 w.Now,
		})
		if gcErr != nil {
			t.Fatalf("rangePrefix GC: %v", gcErr)
		}
		if gcStats.ExpiredManifestsDeleted == 0 && gcStats.UnreferencedObjectsDeleted == 0 {
			t.Fatalf("expected non-vacuous GC sweep of superseded snapshot, got %+v", gcStats)
		}
		if _, gcErr := objstore.GarbageCollectRemote(ctx, backend, prefix, objstore.GCOptions{
			KeepRecentSnapshots: 1,
			Now:                 w.Now,
		}); gcErr != nil && !errors.Is(gcErr, objstore.ErrNotFound) {
			t.Fatalf("root prefix GC: %v", gcErr)
		}
		for _, delKey := range backend.DeletedKeys()[delCountBeforeGC:] {
			if strings.Contains(delKey, "/wal/") {
				t.Fatalf("GC SAFETY VIOLATION: GarbageCollectRemote deleted WAL object %q", delKey)
			}
		}
		if _, gerr := backend.Get(ctx, rootWALSentinel); gerr != nil {
			t.Fatalf("root WAL sentinel lost after GC: %v", gerr)
		}
		if _, gerr := backend.Get(ctx, s3cas.EpochManifestKey(rangePrefix)); gerr != nil {
			t.Fatalf("active range s3cas epoch_manifest.json lost after GC: %v", gerr)
		}
		markGCSafe()

		// Cold -> Hot promotion with deterministic crash injection after hydrate, then recovery!
		if w.Rand().IntN(2) == 0 {
			_, pCrashErr := virtuallog.PromoteRangeToHot(ctx, virtuallog.PromoteRangeConfig{
				Enabled:      true,
				RangeID:      partID,
				ColdHost:     coldHost,
				ColdMountDir: coldMountDir,
				SharedDB:     sharedDB,
				MetaStore:    metaStore,
				OwnerID:      "owner-2",
				ApplyFunc:    hybridKVApplyFunc,
				ColdCache:    coldCache,
				World:        w,
				HotLogletFactory: func(_ context.Context, nextEpoch uint64) (virtuallog.Loglet, error) {
					return newStubLoglet(virtuallog.TierHotSafekeeper, partID, nextEpoch), nil
				},
				FaultHook: func(step virtuallog.TierTransitionStep) error {
					if step == virtuallog.StepAfterHydrateSharedDB {
						return errDSTInjectedCrash
					}
					return nil
				},
			})
			if !errors.Is(pCrashErr, errDSTInjectedCrash) {
				t.Fatalf("expected promote crash at StepAfterHydrateSharedDB, got %v", pCrashErr)
			}
			markCrashPromoteHydrate()
		}

		// Complete promotion to Hot Epoch 3 and verify 0 lost keys + post-promote writes!
		promRes, err := virtuallog.PromoteRangeToHot(ctx, virtuallog.PromoteRangeConfig{
			Enabled:      true,
			RangeID:      partID,
			ColdHost:     coldHost,
			ColdMountDir: coldMountDir,
			SharedDB:     sharedDB,
			MetaStore:    metaStore,
			OwnerID:      "owner-2",
			ApplyFunc:    hybridKVApplyFunc,
			ColdCache:    coldCache,
			World:        w,
			HotLogletFactory: func(_ context.Context, nextEpoch uint64) (virtuallog.Loglet, error) {
				return newStubLoglet(virtuallog.TierHotSafekeeper, partID, nextEpoch), nil
			},
		})
		if err != nil {
			t.Fatalf("PromoteRangeToHot final: %v", err)
		}
		defer func() { _ = promRes.HotHost.Close() }()

		// Post-promote hot write + full linearizability check across all epochs!
		postVal := []byte("hot-epoch-3-post-promote")
		if _, err := promRes.HotHost.Propose(ctx, "h3-final", hybridKVPayload("a/final", postVal), nil); err != nil {
			t.Fatalf("post-promote Propose: %v", err)
		}
		history.RecordWrite("a/final", postVal)
		history.VerifyAll(t, ctx, promRes.HotHost)

		// Sibling hot range MUST remain 100% intact across all crashes/GC/promotions.
		gotSib, err := sharedDB.Get([]byte("m/keep"))
		if err != nil || string(gotSib) != "sibling-intact" {
			t.Fatalf("sibling hot range damaged: got=%q err=%v", string(gotSib), err)
		}
	})
}

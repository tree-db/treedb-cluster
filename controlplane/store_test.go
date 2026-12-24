package controlplane_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"treedb.dev/objstore"

	"github.com/tree-db/treedb-distributed/controlplane"
)

func runMetadataStoreContractSuite(t *testing.T, newStore func(t *testing.T) controlplane.MetadataStore) {
	t.Helper()
	ctx := context.Background()

	t.Run("EmptyLoadReturnsErrNotFound", func(t *testing.T) {
		store := newStore(t)
		st, tok, err := store.Load(ctx)
		if !errors.Is(err, controlplane.ErrNotFound) {
			t.Fatalf("expected ErrNotFound on empty store, got state=%v token=%q err=%v", st, tok, err)
		}
	})

	t.Run("CASCreateAndConflictFencing", func(t *testing.T) {
		store := newStore(t)
		now := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)

		initial := controlplane.NewClusterState()
		initial.Version = 1
		initial.UpdatedAt = now
		initial.Nodes["n1"] = &controlplane.NodeInfo{
			NodeID:        "n1",
			AZ:            "az-a",
			Role:          controlplane.NodeRoleCombined,
			Health:        controlplane.NodeHealthy,
			LastHeartbeat: now,
		}

		tok1, err := store.CompareAndSwap(ctx, "", initial)
		if err != nil {
			t.Fatalf("initial CAS create failed: %v", err)
		}
		if tok1 == "" {
			t.Fatalf("expected non-empty CAS token after create")
		}

		// Competing PutIfAbsent (expectedToken == "") MUST fail with ErrConflict.
		if _, err := store.CompareAndSwap(ctx, "", initial); !errors.Is(err, controlplane.ErrConflict) {
			t.Fatalf("expected ErrConflict on duplicate create, got %v", err)
		}

		// Mutating caller's struct after CAS must not corrupt stored state.
		initial.Nodes["n1"].AZ = "mutated-az"
		loaded1, loadedTok1, err := store.Load(ctx)
		if err != nil {
			t.Fatalf("Load after create: %v", err)
		}
		if loadedTok1 != tok1 {
			t.Fatalf("loaded token %q != %q", loadedTok1, tok1)
		}
		if loaded1.Nodes["n1"].AZ != "az-a" {
			t.Fatalf("stored state mutated through caller pointer: got AZ=%q", loaded1.Nodes["n1"].AZ)
		}

		// Advance state using valid token.
		loaded1.Version = 2
		loaded1.Nodes["n2"] = &controlplane.NodeInfo{
			NodeID:        "n2",
			AZ:            "az-b",
			Role:          controlplane.NodeRoleCombined,
			Health:        controlplane.NodeHealthy,
			LastHeartbeat: now,
		}
		tok2, err := store.CompareAndSwap(ctx, tok1, loaded1)
		if err != nil {
			t.Fatalf("CAS update with valid token failed: %v", err)
		}
		if tok2 == "" || tok2 == tok1 {
			t.Fatalf("expected distinct non-empty token after update: tok1=%q tok2=%q", tok1, tok2)
		}

		// Stale token MUST fail with ErrConflict.
		loaded1.Version = 3
		if _, err := store.CompareAndSwap(ctx, tok1, loaded1); !errors.Is(err, controlplane.ErrConflict) {
			t.Fatalf("expected ErrConflict on stale token, got %v", err)
		}

		loaded2, loadedTok2, err := store.Load(ctx)
		if err != nil {
			t.Fatalf("Load after update: %v", err)
		}
		if loadedTok2 != tok2 || loaded2.Version != 2 || len(loaded2.Nodes) != 2 {
			t.Fatalf("unexpected state after update: tok=%q version=%d nodes=%d", loadedTok2, loaded2.Version, len(loaded2.Nodes))
		}
	})

	t.Run("ConcurrentCASContention", func(t *testing.T) {
		store := newStore(t)
		const workers = 12
		var wg sync.WaitGroup
		errCh := make(chan error, workers)

		for i := 0; i < workers; i++ {
			workerID := i
			wg.Add(1)
			go func() {
				defer wg.Done()
				nodeID := fmt.Sprintf("node-%02d", workerID)
				for attempt := 0; attempt < 200; attempt++ {
					st, tok, err := store.Load(ctx)
					if errors.Is(err, controlplane.ErrNotFound) {
						st = controlplane.NewClusterState()
						tok = ""
					} else if err != nil {
						errCh <- err
						return
					}
					st.Version++
					st.Nodes[nodeID] = &controlplane.NodeInfo{
						NodeID: nodeID,
						AZ:     fmt.Sprintf("az-%d", workerID%3),
						Role:   controlplane.NodeRoleCombined,
						Health: controlplane.NodeHealthy,
					}
					if _, casErr := store.CompareAndSwap(ctx, tok, st); casErr != nil {
						if errors.Is(casErr, controlplane.ErrConflict) {
							continue
						}
						errCh <- casErr
						return
					}
					return
				}
				errCh <- fmt.Errorf("worker %d exceeded CAS retries", workerID)
			}()
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatalf("concurrent CAS worker failed: %v", err)
		}

		finalState, _, err := store.Load(ctx)
		if err != nil {
			t.Fatalf("final Load: %v", err)
		}
		if len(finalState.Nodes) != workers {
			t.Fatalf("expected %d nodes after concurrent CAS, got %d", workers, len(finalState.Nodes))
		}
		if finalState.Version != workers {
			t.Fatalf("expected version %d, got %d", workers, finalState.Version)
		}
	})
}

func TestMemoryStore_Contract(t *testing.T) {
	runMetadataStoreContractSuite(t, func(t *testing.T) controlplane.MetadataStore {
		t.Helper()
		return controlplane.NewMemoryStore()
	})
}

func TestObjStoreMetadataStore_ContractAndReopenDurability(t *testing.T) {
	runMetadataStoreContractSuite(t, func(t *testing.T) controlplane.MetadataStore {
		t.Helper()
		backend := objstore.NewMemoryBackend()
		store, err := controlplane.NewObjStoreMetadataStore(backend, "prod/cluster-1")
		if err != nil {
			t.Fatalf("NewObjStoreMetadataStore: %v", err)
		}
		if store.Key() != "prod/cluster-1/controlplane/state.json" {
			t.Fatalf("unexpected state key %q", store.Key())
		}
		return store
	})

	// Explicit reopen durability check across distinct ObjStoreMetadataStore handles.
	ctx := context.Background()
	backend := objstore.NewMemoryBackend()
	storeA, err := controlplane.NewObjStoreMetadataStore(backend, "cluster-reopen")
	if err != nil {
		t.Fatalf("NewObjStoreMetadataStore A: %v", err)
	}
	st := controlplane.NewClusterState()
	st.Version = 7
	st.Partitions["p1"] = &controlplane.PartitionDescriptor{
		PartitionID:   "p1",
		Tier:          controlplane.TierHot,
		Epoch:         3,
		PrimaryNodeID: "n1",
		State:         controlplane.PartitionActive,
		Version:       4,
	}
	tokA, err := storeA.CompareAndSwap(ctx, "", st)
	if err != nil {
		t.Fatalf("storeA create: %v", err)
	}

	storeB, err := controlplane.NewObjStoreMetadataStore(backend, "cluster-reopen")
	if err != nil {
		t.Fatalf("NewObjStoreMetadataStore B: %v", err)
	}
	reopened, tokB, err := storeB.Load(ctx)
	if err != nil {
		t.Fatalf("storeB Load: %v", err)
	}
	if tokB != tokA {
		t.Fatalf("reopened token %q != %q", tokB, tokA)
	}
	if reopened.Version != 7 || reopened.Partitions["p1"] == nil || reopened.Partitions["p1"].Epoch != 3 {
		t.Fatalf("unexpected reopened state: %+v", reopened)
	}

	// Update via storeB fences storeA's stale token.
	reopened.Version = 8
	if _, err := storeB.CompareAndSwap(ctx, tokB, reopened); err != nil {
		t.Fatalf("storeB update: %v", err)
	}
	reopened.Version = 9
	if _, err := storeA.CompareAndSwap(ctx, tokA, reopened); !errors.Is(err, controlplane.ErrConflict) {
		t.Fatalf("expected ErrConflict for stale storeA token after storeB update, got %v", err)
	}
}

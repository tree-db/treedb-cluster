# AGENTS.md — `github.com/tree-db/treedb-distributed`

This repository implements TreeDB's two-tier **`VirtualLog` / `Loglet`** consensus and durability layer as locked in ADR `08` (`tree-db/treedb-strategy/08-phase0-consensus-durability-adr.md`).

## Architectural Invariants

1. **Pure-Go Build (`CGO_ENABLED=0`):**
   - Every package MUST compile cleanly with `CGO_ENABLED=0 go build -trimpath ./...`.
   - Zero CGO dependencies.

2. **Strict Permissive OSS Dependency Firewall (Enforced by `internal/repoguards/firewall_test.go`):**
   - Direct and indirect dependencies MUST be permissive OSS only (MIT / Apache-2.0 / BSD).
   - **FORBIDDEN dependencies / imports:**
     - `github.com/hashicorp/*` (MPL-2.0 / legacy HashiCorp Raft)
     - `github.com/tree-db/raft*` (retired HashiCorp Raft fork)
     - `go.etcd.io/bbolt` and `github.com/boltdb/*`
     - `github.com/lni/dragonboat*`
     - `github.com/armon/go-metrics`
     - Any `treedb.dev/internal/*` import (consume ONLY public `treedb.dev`, `treedb.dev/replication`, `treedb.dev/objstore`, and — in `gateway/` & `node/` — public `treedb.dev/{collections,engine/*,sql,protocol/*}` seams!)
   - `virtuallog/` MUST NOT import `go.etcd.io/raft/v3` so the core virtual-log and host layer remains consensus-library-agnostic.

3. **Object-Store GC Safety:**
   - `loglet/s3cas` MUST store WAL segments and epoch manifests strictly under `<prefix>/wal/...` so `objstore.GarbageCollectRemote` (which sweeps only `<prefix>/snapshots/` and `<prefix>/objects/`) never deletes active or uncompacted WAL objects.

4. **Cold-Mount & CAS ETag Fencing Contract:**
   - `virtuallog.PartitionHost` consumes the `etag` returned by `replication.InstallSnapshotCutWithPrefix` and passes it directly as `ExpectedETag` to `replication.ExportSnapshotCut` (never perform a racy TOCTOU re-read of `<prefix>/manifest.json`).
   - On initial empty-partition mount (`objstore.ErrNotFound`), `PartitionHost` starts at zero `Watermark` with `ExpectedETag == ""` so the first `ExportSnapshotCut` fences manifest creation via `If-None-Match: *`.

5. **Raft Non-Contiguous Index Safety:**
   - `loglet/safekeeper` MUST preserve exact Raft `(Term, Index)` on committed command envelopes and cleanly skip empty leader-election no-op entries and conf-change entries without breaking `treedb.dev/replication.StateApplier`.

## Phase 0 / Phase 1 / Phase 1.5 Scope Boundaries

- **Phase 0 & Phase 1 / Phase 1.5 (current):**
  - **Dedicated 1 `*treedb.DB` per partition directory (default):** remains the default `PartitionHost` layout and is required for whole-directory `replication.ExportSnapshotCut` / `InstallSnapshotCut`, lazy `objstore.OpenHybridSnapshot` cold-mount (`HybridMount: true`), and snapshot-backed Hot↔Cold tier switching.
  - **Opt-in `PartitionHostConfig.SharedDB` (Phase 1.5 dense multi-tenant hosting):** allows mounting many partitions onto a single caller-owned `*treedb.DB` with mandatory, distinct, non-empty per-partition `ApplierOpts.KeyPrefix` values so dense nodes can host hundreds/thousands of partitions within OS FD and goroutine budgets. `SharedDB` hosts fail closed with `ErrInvalidConfig` on empty `ApplierOpts.KeyPrefix`, `HybridMount: true`, or non-nil whole-DB `Backend`, fail closed on whole-DB `CheckpointCut` and `catchUpFromSnapshot`, and never close the caller-owned `SharedDB` on `PartitionHost.Close()` / `CloseLocalOnly()`.
  - Pluggable in-process / fault-injectable (`safekeeper.Transport`), TCP (`transport/tcp`), and `objstore.ConditionalBackend` adapters.
  - Seeded deterministic simulation tests (`sim/`) verifying leader crash, minority isolation, message drop/reorder, S3 HTTP 412 fencing, GC safety, and Hot↔Cold epoch handoff.
- **Deferred to Phase 2+:**
  - Production distributed control-plane placement service and key-range-scoped snapshot export/install adapters for `SharedDB` partitions.

## Required Verification Gates

Before pushing or opening a PR, all three checks MUST pass cleanly:

```sh
go vet -trimpath ./...
go test -trimpath -race -count=1 ./...
CGO_ENABLED=0 go build -trimpath ./...
```

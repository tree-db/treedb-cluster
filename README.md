# `treedb-distributed`

[![CI](https://github.com/tree-db/treedb-distributed/actions/workflows/ci.yml/badge.svg)](https://github.com/tree-db/treedb-distributed/actions/workflows/ci.yml)

`github.com/tree-db/treedb-distributed` implements TreeDB's two-tier **`VirtualLog` / `Loglet`** consensus and durability architecture over the narrow [`treedb.dev/replication`](https://github.com/tree-db/treedb/tree/main/replication) and [`treedb.dev/objstore`](https://github.com/tree-db/treedb/tree/main/objstore) seams, as locked in ADR `08` (`tree-db/treedb-strategy/08-phase0-consensus-durability-adr.md`).

## Two-Tier Architecture

Every partition owns a strictly monotonic epoch sequence managed by `virtuallog.VirtualLog` and `virtuallog.EpochCoordinator`, allowing seamless online promotion and demotion between two durability tiers without split-brain or lost committed writes:

1. **Primary Hot 3-AZ OLTP Loglet (`loglet/safekeeper`):**
   - Disaggregated WAL-only `go.etcd.io/raft/v3` (Apache-2.0) Safekeeper quorum (`CheckQuorum: true`, `PreVote: true`, `DisableProposalForwarding: false`) paired with a single-owner TreeDB compute host.
   - Fixed sharded worker pool with Raft group quiescence (zero goroutine-per-group scaling), pluggable `Transport`, strict `(Epoch, Term, Index)` fencing, and clean handling of non-contiguous Raft indices (leader no-op & conf-change entries).
2. **Serverless / Cold-Tenant CAS Loglet (`loglet/s3cas`):**
   - Pure-stdlib `treedb.dev/objstore` `ConditionalBackend` WAL using immutable micro-batched `PutIfAbsent` (`If-None-Match: *`) segments under `<prefix>/wal/e<epoch>/i<first>-<last>.wal` (100% safe alongside `objstore.GarbageCollectRemote`, which sweeps only `<prefix>/snapshots/` and `<prefix>/objects/`).
   - Strict single-writer fencing via `PutIfMatch` (`If-Match: <etag>`) on `<prefix>/wal/epoch_manifest.json` — competing owners immediately fence stale writers with `virtuallog.ErrFenced` / `objstore.ErrPreconditionFailed` (HTTP 412).
   - Bounded WAL depth accounting (`MaxWALRecords` / `MaxWALBytes` / `MaxWALSegments`) with a non-blocking snapshot-cut trigger hook.

### Phase 0 Storage Scope (`virtuallog.PartitionHost`)

In Phase 0, `virtuallog.PartitionHost` binds **one `*treedb.DB` per partition directory**, matching the whole-`dbDir` granularity of `replication.ExportSnapshotCut` and `replication.InstallSnapshotCut`:

- **Empty-partition mount:** When `<prefix>/manifest.json` returns `objstore.ErrNotFound`, `PartitionHost` initializes at zero `Watermark` with `ExpectedETag == ""` so the first `CheckpointCut` fences creation via `If-None-Match: *`.
- **Zero-TOCTOU ETag round-trip:** On warm/cold mount, `PartitionHost` retains the exact `etag` returned by `replication.InstallSnapshotCutWithPrefix` and passes it directly into subsequent `replication.ExportSnapshotCut` calls.
- **Hot ↔ Cold Epoch Handoff (`Promote` / `Demote`):** Seals epoch `E`, replays any remaining committed tail records into `StateApplier`, exports a CAS-fenced COW snapshot cut at the sealed watermark, advances to epoch `E+1` carrying forward the new manifest ETag, and fences out all old-epoch writers.

## Package Map

| Package | Purpose |
|---|---|
| `virtuallog` | Core `Tier`, `EpochDescriptor`, `Record`, `AppendResult`, `Loglet` interface, `EpochCoordinator`, `VirtualLog` (`Promote`/`Demote` epoch handoff), and single-owner `PartitionHost`. |
| `loglet/safekeeper` | Disaggregated `go.etcd.io/raft/v3` WAL-only Safekeeper `Loglet`, sharded worker pool with quiescence, pluggable `Transport`, and `MemoryTransport` fault-injection hooks. |
| `loglet/s3cas` | Serverless `treedb.dev/objstore` `ConditionalBackend` `Loglet` with immutable `<prefix>/wal/...` segments, CAS-fenced `epoch_manifest.json`, cold recovery, and bounded WAL depth triggers. |
| `sim` | Seeded deterministic simulation and fault-injection test suite covering Safekeeper crashes/partitions/drops/reorders, S3 CAS 412 fencing/503 retries/GC safety, `PartitionHost` empty-mount & ETag CAS, and full Hot↔Cold↔Hot epoch handoff. |
| `internal/repoguards` | Static `go.mod` and AST import firewall enforcing permissive-OSS-only dependencies and zero `treedb.dev/internal/*` imports. |

## Quickstart

Requires Go `1.26+` (pure-Go, `CGO_ENABLED=0`).

```sh
go vet -trimpath ./...
go test -trimpath -race -count=1 ./...
CGO_ENABLED=0 go build -trimpath ./...
```

## License

MIT — see [LICENSE](LICENSE).

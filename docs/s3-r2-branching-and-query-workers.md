# S3/R2 Point-in-Time Recovery, Zero-Copy Branching, and Stateless Query Workers

Cloning multi-gigabyte databases for pull-request previews or staging usually copies every data file across the network, while running analytical `GROUP BY` or hybrid vector scans directly on OLTP primaries steals CPU, page cache, and NVMe bandwidth from live writes. When an S3-compatible or Cloudflare R2 bucket is enabled, `treedb-distributed` provides object-store Point-in-Time Recovery (PITR), sub-second zero-copy database branching (`controlplane.PITRBranchManager`), split-resilient distributed query execution (`distexec`), and stateless read-offload workers (`-role=query-only`).

> **Standalone binaries vs. embedded Go library:** `treedb-node -role=query-only` is a standalone daemon flag that launches `node.QueryOnlyHostManager` with write rejection (`ErrQueryOnlyReadOnly`) and zero Raft participation. However, standalone `-role=query-only` initializes `QueryOnlyHostManager` without a `RangeCache` (and leaves `ColdCacheConfig.DiskDir` unset); embedded Go callers must supply `RangeCache` (and optional `DiskDir`) to run `ExecutePlan` directly against published snapshots. `controlplane.PITRBranchManager` (`PublishRangeSnapshot`, `ArchiveWALSegment`, `RestoreAsOf`, `CloneDatabaseZeroCopy`, `MultiRootGC`) and `distexec` (`ScatterGather`, `ScannerPushdownExecutor`, `HybridSearch`) are Go library APIs; there is no SQL `CLONE DATABASE` DDL command in the standalone `pgwire` daemon yet.

## S3/R2 WAL Archiving and Transactionally Atomic PITR

`controlplane.PITRBranchManager` requires an object-store backend and fails closed with `controlplane.ErrObjStoreRequired` on zero-S3 deployments. To preserve garbage-collection safety with `treedb.dev/objstore.GarbageCollectRemote` (which sweeps only `<prefix>/snapshots/` and `<prefix>/objects/`), archived WAL segments live under `<prefix>/wal/<RangeID>/...` alongside immutable content-addressed snapshot objects under `<prefix>/objects/<sha256>`.

1. **Snapshot publication (`PublishRangeSnapshot`):** Exports incremental copy-on-write range snapshots and records the `SnapshotID`, `SnapshotHLC`, and manifest metadata in `meta/pitr_branch_catalog.json`.
2. **Continuous WAL archiving (`ArchiveWALSegment`):** Archives ordered `PITRWALEntry` records (`WALEntryMVCCCommit`, `WALEntryWriteIntent`, `WALEntryTxnRecord`, `WALEntryResolveIntent`) tagged with CRC32C and SHA-256 checksums. Corrupt segments fail closed with `controlplane.ErrCorruptArchivedWAL`.
3. **Atomic cross-range recovery (`RestoreAsOf` / `RestoreDatabaseAsOf`):** Given a target `hlc.Timestamp`, the manager installs each range's latest base snapshot at or before `TargetHLC`, replays archived WAL segments up to `TargetHLC`, rolls forward any 1-RTT Parallel Commit transaction whose anchor `TxnRecord` committed at or before `TargetHLC`, and strips every uncommitted or post-`TargetHLC` intent. The resulting restored database contains zero torn cross-shard transactions.

## Sub-Second Zero-Copy Database Branching

Because range snapshots store immutable data blocks under content-addressed `<prefix>/objects/<sha256>` keys, `PITRBranchManager.CloneDatabaseZeroCopy` creates an independent writable database branch without copying user data bytes:

- **Metadata-only copy:** For each range in `SourceDB` (at the current frontier or an optional historical `AsOfHLC`), `CloneDatabaseZeroCopy` writes a fresh lightweight range manifest pointing to the exact same immutable `/objects/<sha256>` blobs in parallel (`CloneConcurrency`, default `8`) and registers `TargetDB` in the branch catalog with `ParentDB` and `ClonedAtHLC`.
- **Copy-on-write isolation:** Subsequent writes to the cloned branch (for example, inserting a clone-only key such as `k/000/clone-only`) write new blocks and advance only the clone's manifests. The source database never sees writes made to the clone, and the clone never sees post-clone writes made to the source.
- **Multi-root garbage collection (`MultiRootGC`):** Deleting a branch or expiring old PITR windows must never delete `/objects/<sha256>` blobs still referenced by any sibling branch or retained PITR snapshot. `PITRBranchManager.MultiRootGC` computes the union of all live branch manifests, snapshots within `PITRRetention` (default `24h`), `KeepRecentSnapshots`, and `PinnedSnapshotIDs`, sweeping only truly unreferenced objects older than `MinObjectAge` while leaving `<prefix>/wal/...` untouched.

## Object-Store Layout and `PITRBranchManager` API Reference

All PITR, branching, and GC operations share one non-overlapping object-store key layout so background sweeps never touch active or archived WAL history:

| Object-store key pattern | Owner / API | GC policy |
|---|---|---|
| `<prefix>/wal/<RangeID>/...` | `PITRBranchManager.ArchiveWALSegment` | Never swept by `objstore.GarbageCollectRemote` or `MultiRootGC` |
| `<prefix>/objects/<sha256>` | Immutable content-addressed range snapshot data blocks | Swept by `MultiRootGC` only when unreferenced by every live branch, retained PITR snapshot, and `PinnedSnapshotIDs` |
| `<prefix>/snapshots/...` | Published range snapshot manifests | Retained across `PITRRetention` (default `24h`) and `KeepRecentSnapshots` |
| `meta/pitr_branch_catalog.json` | Branch, snapshot, and archived WAL catalog | Updated under lock on publish, archive, clone, and GC |

Core Go operations on `controlplane.PITRBranchManager`:

- `PublishRangeSnapshot(ctx, PublishRangeSnapshotRequest)`: exports a range snapshot and registers its `SnapshotHLC` in the branch catalog.
- `ArchiveWALSegment(ctx, ArchiveWALSegmentRequest)`: writes a CRC32C + SHA-256 verified segment under `<prefix>/wal/<RangeID>/...`.
- `RestoreAsOf(ctx, RestoreAsOfRequest)` / `RestoreDatabaseAsOf(ctx, RestoreAsOfRequest)`: restores every range at `TargetHLC` with atomic intent roll-forward and stripping.
- `CloneDatabaseZeroCopy(ctx, CloneDatabaseRequest)`: creates a new writable branch (`TargetDB`) sharing `SourceDB`'s immutable `/objects/<sha256>` blobs in parallel.
- `MultiRootGC(ctx, MultiRootGCOptions)`: reclaims unreferenced blobs while protecting all live branches and PITR windows (`DryRun: true` supported for safe audits).

## Distributed Query Pushdown and Hybrid Search (`distexec`)

`distexec` executes read-only analytical and search plans across sharded ranges at a single consistent `hlc.Timestamp`:

- **Split-resilient streaming scatter-gather:** Range scans page through `[StartKey, EndKey)` bounds (`DefaultPageSize = 256`, `DefaultMaxConcurrency = 8`, `DefaultMaxInFlightPages = 4`) and resume cleanly across mid-flight range splits using `ResumeAfter` cursors while bounding query RAM via a lock-free `MemoryBudget` (`DefaultMaxQueryMemoryBytes = 32 MiB`, returning `ErrQueryMemoryExceeded` fail-closed).
- **SQL and MongoDB predicate + partial-aggregate pushdown (`ScannerPushdownExecutor`):** Pushes composable `WHERE` / `$match` filters (`Eq`, `Neq`, `Lt`, `Lte`, `Gt`, `Gte`, `In`, `Contains`, `Exists`, `And`, `Or`, `Not`) and partial `GROUP BY` aggregates (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`) directly to each range worker, merging partial accumulators at the coordinator.
- **Sharded BM25 + HNSW vector RRF hybrid search:** Runs a two-pass global-IDF BM25 search (pass 1 gathers per-range `DocCount`, `TotalDocLen`, and query `TermDF` into `GlobalBM25Stats`; pass 2 scores documents using exact Robertson-Sparck Jones IDF so sharded scores match single-node BM25) combined with per-range HNSW vector top-K retrieval and Reciprocal Rank Fusion (RRF).

## Running Stateless `-role=query-only` Workers

Stateless analytical workers read published S3/R2 range snapshots directly through `objstore.OpenHybridSnapshot` and `NodeColdCache`, imposing zero Raft votes, zero OLTP primary RPCs, and zero WAL writes on transactional nodes. Starting `-role=query-only` without `-objstore` (or `s3` JSON config) fails closed with `node.ErrObjStoreRequired`.

Pass bucket credentials via a mode `0600` `-config` JSON file (`node.NodeConfig`) instead of CLI flags (see [Optional S3/R2 fabric and cold tiering](s3-r2-cold-tiering.md)):

```sh
treedb-node -config=/etc/treedb/node-s3.json \
  -role=query-only -node-id=olap-worker-1 -partition=analytics \
  -data-dir=/var/lib/treedb/olap-worker-1 \
  -http-addr=0.0.0.0:8095 \
  -objstore="s3://my-bucket/prod-cluster?region=us-east-1"
```

Every write endpoint on a `-role=query-only` worker fails closed with `node.ErrQueryOnlyReadOnly` (wrapped in `node.WriteRedirectError` with the active OLTP primary hint when a `PrimaryAddrResolver` is wired). Embedded callers running `QueryOnlyHostManager` can inspect `QueryOnlyStats` (`RaftVotes`, `OLTPPrimaryRPCs`, `WALBytesWritten`, `MountedRanges`, `ManifestLoads`, `PagesScanned`, `RowsScanned`, `WritesRejected`, and `ColdCacheStats`) to verify OLTP isolation and cache hit rates continuously.

## Measured Branching and Query-Only OLAP Isolation Performance

All measurements below ran on single-host bare-metal Linux (`AMD Ryzen 7 9700X`, `8c/16t`, `29 GiB` RAM, `Samsung SSD 990 EVO 2TB` NVMe; `go1.26.0`, `CGO_ENABLED=0`) against a local TCP `S3Sim` emulator configured at `4.0 ms` PUT / `2.0 ms` GET latency rather than live AWS S3 or Cloudflare R2. Live cloud latency will track your bucket's network RTT and object-store request latency.

### Zero-copy `CloneDatabaseZeroCopy` on `4.00 GiB` (`S3Sim`, `16` ranges)

Ranges were staged sequentially into `S3Sim` (`4,098.67 MiB` of `/objects/<sha256>` data blobs across `16` ranges) and deleted locally before cloning:

| Dataset size | Ranges cloned | Clone wall latency | Data-blob PUTs / bytes copied | Manifest PUTs / metadata bytes | Isolation & `MultiRootGC` audit |
|---:|---:|---:|---|---|---|
| `4,098.67 MiB` (`4.00 GiB`) | `16` | `13.26 ms` (`0.013 s`) | `0` PUTs / `0 B` | `16` PUTs / `27,568 B` | `k/000/clone-only` isolated from source (`true`); `1` injected orphan swept; `<prefix>/wal/...` preserved |

### Stateless `-role=query-only` OLAP isolation (`fsync=true` NVMe, 3-run median)

A live 3-node OLTP Raft cluster (`GroupWALStore` `fsync=true`, `c=8` concurrent writers) ran `3` alternating baseline-vs-concurrent A/B pairs while a query worker (`c=2`) continuously ran `distexec` scatter-gather `WHERE region='us-east' GROUP BY category COUNT/SUM/AVG ORDER BY category` aggregations across `4` ranges directly off `S3Sim`:

| Worker topology (`fsync=true`, 3-run median) | Baseline OLTP p50 / p99 (ms) | Concurrent OLTP p50 / p99 (ms) | OLTP p99 delta | Verified `GROUP BY` queries (rows scanned) | OLTP RPCs / Raft votes / WAL |
|---|---|---|---:|---|---|
| Separate OS `-role=query-only` process (recommended) | `5.04 / 9.85` | `5.09 / 8.42` | `-14.58%` | `9,742` (`9,745,250` rows) | `0 / 0 / 0` |
| Single-process co-located diagnostic (shared Go heap) | `5.16 / 8.11` | `5.00 / 9.08` | `+11.91%` | `9,352` (`9,353,000` rows) | `0 / 0 / 0` |

**Process-isolation and JSON-scan caveat:** In the co-located diagnostic run, `QueryOnlyHostManager` was absent from OLTP mutex and block profiles (`896.26 ms` total mutex delay over `20.50 s`, `4.3%` of wall time), confirming zero lock sharing with OLTP. The `+11.91%` single-process p99 shift came solely from shared Go heap GC pressure caused by `encoding/json.Unmarshal` inside `ScannerPushdownExecutor.ExecuteRange` (`64.66%` / `36.57 s` of `ExecuteRange` CPU and `62.61%` / `18.07 GB` of `28.85 GB` heap allocations). Running `-role=query-only` workers as separate OS processes (or on separate hosts) eliminates that GC tail effect immediately.

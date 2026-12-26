# S3/R2 Point-in-Time Recovery, Zero-Copy Branching, and Stateless Query Workers

Cloning multi-gigabyte databases for pull-request previews or staging usually copies every data file across the network, while running analytical `GROUP BY` or hybrid vector scans directly on OLTP primaries steals CPU, page cache, and NVMe bandwidth from live writes. When an S3-compatible or Cloudflare R2 bucket is enabled, `treedb-distributed` provides object-store Point-in-Time Recovery (PITR), sub-second zero-copy database branching (`controlplane.PITRBranchManager`), split-resilient distributed query execution (`distexec`), and stateless read-offload workers (`-role=query-only`).

> **Standalone binaries vs. embedded Go library:** Standalone `treedb-node -role=query-only` initializes `node.QueryOnlyHostManager` with an active `RangeCache`, enforces fail-closed write rejection (`ErrQueryOnlyReadOnly`) with zero Raft participation, supports `-query-database`, `-query-max-staleness`, and `-query-per-range-prefix`, and serves authenticated `POST /v1/query/plan` and `POST /v1/query/hybrid` HTTP/JSON endpoints directly over published S3/R2 snapshots. Standalone `treedb-node -pg-addr=...` with opt-in `-objstore` (or `s3` config) also wires `controlplane.PITRBranchManager` so SQL `CLONE DATABASE <src> TO <dst> [AS OF SYSTEM TIME '<ts>']` executes over `pgwire` (zero-S3 nodes fail closed with `SQLSTATE 0A000`). Lower-level `PITRBranchManager` snapshot/WAL archival and `distexec` primitives remain composable Go library APIs.

## S3/R2 WAL Archiving and Transactionally Atomic PITR

`controlplane.PITRBranchManager` requires an object-store backend and fails closed with `controlplane.ErrObjStoreRequired` on zero-S3 deployments. To preserve garbage-collection safety with `treedb.dev/objstore.GarbageCollectRemote` (which sweeps only `<prefix>/snapshots/` and `<prefix>/objects/`), archived WAL segments live under `<prefix>/wal/<RangeID>/...` alongside immutable content-addressed snapshot objects under `<prefix>/objects/<sha256>`.

1. **Snapshot publication (`PublishRangeSnapshot`):** Exports incremental copy-on-write range snapshots, writes branch range manifests under `<prefix>/branches/<Database>/ranges/<RangeID>/manifest.json`, and records the `SnapshotID`, `SnapshotHLC`, and manifest metadata in `<prefix>/meta/pitr_branch_catalog.json`.
2. **Continuous WAL archiving (`ArchiveWALSegment`):** Archives ordered `PITRWALEntry` records (`WALEntryMVCCCommit`, `WALEntryWriteIntent`, `WALEntryTxnRecord`, `WALEntryResolveIntent`) tagged with CRC32C and SHA-256 checksums. Corrupt segments fail closed with `controlplane.ErrCorruptArchivedWAL`. Callers must archive complete, contiguous WAL coverage across the retention window, because `snapshotRestorePlan` replays cataloged segments up to `TargetHLC` and does not detect missing WAL gaps between segments.
3. **Atomic cross-range recovery (`RestoreAsOf` / `RestoreDatabaseAsOf`):** Given a target `hlc.Timestamp`, the manager installs each range's latest base snapshot at or before `TargetHLC`, replays archived WAL segments up to `TargetHLC`, rolls forward any 1-RTT Parallel Commit transaction whose anchor `TxnRecord` committed at or before `TargetHLC`, and strips every uncommitted or post-`TargetHLC` intent. The resulting restored database contains zero torn cross-shard transactions.

## Sub-Second Zero-Copy Database Branching

Because range snapshots store immutable data blocks under content-addressed `<prefix>/objects/<sha256>` keys, `PITRBranchManager.CloneDatabaseZeroCopy` creates an independent writable database branch without copying user data bytes:

- **Metadata-only copy:** For each range in `SourceDB` (at the current frontier or an optional historical `AsOfHLC` snapshot-selection bound), `CloneDatabaseZeroCopy` writes a fresh lightweight range manifest under `<prefix>/branches/<TargetDB>/ranges/<RangeID>/manifest.json` pointing to the same immutable `/objects/<sha256>` blobs in parallel (`CloneConcurrency`, default `8`) and registers `TargetDB` in `<prefix>/meta/pitr_branch_catalog.json` with `ParentDB` and `ClonedAtHLC`. Note that `AsOfHLC` selects each range's latest cataloged snapshot at or before `AsOfHLC` without replaying archived WAL segments, so independent range snapshot schedules may land on different per-range snapshot timestamps; use `RestoreAsOf` when you need cross-range WAL replay to one exact HLC timestamp.
- **Copy-on-write isolation:** Subsequent writes to the cloned branch write new blocks and advance only the clone's manifests. The source database never sees writes made to the clone, and the clone never sees post-clone writes made to the source.
- **Multi-root garbage collection (`MultiRootGC`):** Deleting a branch or expiring old PITR windows must never delete `/objects/<sha256>` blobs still referenced by any sibling branch or retained PITR snapshot. `PITRBranchManager.MultiRootGC` computes the union of all live branch manifests, snapshots within `PITRRetention`, `KeepRecentSnapshots` (defaults to `2` when `<= 0`), and `PinnedSnapshotIDs`, sweeping only truly unreferenced objects older than `MinObjectAge` while leaving `<prefix>/wal/...` untouched. **Retention safety warning:** `MultiRootGCOptions.PITRRetention` does **not** default to `24h` when left at `0` (`0` sets the cutoff to `now`, retaining only live branch heads, the latest snapshot before `now`, `KeepRecentSnapshots`, and explicit `PinnedSnapshotIDs`). Callers running `MultiRootGC` must pass `PITRRetention: 24 * time.Hour` (or their desired window) explicitly; only `PITRBranchManager.PinnedSnapshotIDs(ctx, pitrRetention)` defaults `<= 0` to `24h`. If you invoke `treedb.dev/objstore.GarbageCollectRemote` directly instead of `MultiRootGC`, note that `GarbageCollectRemote` does not read `<prefix>/meta/pitr_branch_catalog.json`: you must pass the slice returned by `PITRBranchManager.PinnedSnapshotIDs(ctx, pitrRetention)` and coordinate remote GC with concurrent snapshot publishers.

## Object-Store Layout and `PITRBranchManager` API Reference

All PITR, branching, and GC operations share one non-overlapping object-store key layout so background sweeps never touch active or archived WAL history:

| Object-store key pattern | Owner / API | GC policy |
|---|---|---|
| `<prefix>/wal/<RangeID>/...` | `PITRBranchManager.ArchiveWALSegment` | Never swept by `objstore.GarbageCollectRemote` or `MultiRootGC` |
| `<prefix>/objects/<sha256>` | Immutable content-addressed range snapshot data blocks | Swept by `MultiRootGC` only when unreferenced by every live branch, retained PITR snapshot, and `PinnedSnapshotIDs` (`GarbageCollectRemote` requires passing `PinnedSnapshotIDs`) |
| `<prefix>/snapshots/...` | Published range snapshot manifests | Retained across explicit `PITRRetention` and `KeepRecentSnapshots` (default `2`) |
| `<prefix>/branches/<Database>/ranges/<RangeID>/manifest.json` | Live branch and zero-copy clone range pointers | Protected as active GC roots by `MultiRootGC` (or via `PinnedSnapshotIDs` for `GarbageCollectRemote`) |
| `<prefix>/meta/pitr_branch_catalog.json` | Branch, snapshot, and archived WAL catalog | Updated under lock on publish, archive, clone, and GC |

Core Go operations on `controlplane.PITRBranchManager`:

- `PublishRangeSnapshot(ctx, PublishRangeSnapshotRequest)`: exports a range snapshot and registers its `SnapshotHLC` in the branch catalog.
- `ArchiveWALSegment(ctx, ArchiveWALSegmentRequest)`: writes a CRC32C + SHA-256 verified segment under `<prefix>/wal/<RangeID>/...`.
- `RestoreAsOf(ctx, RestoreAsOfRequest)` / `RestoreDatabaseAsOf(ctx, RestoreAsOfRequest)`: restores every range at `TargetHLC` with atomic intent roll-forward and stripping.
- `CloneDatabaseZeroCopy(ctx, CloneDatabaseRequest)`: creates a new writable branch (`TargetDB`) sharing `SourceDB`'s immutable `/objects/<sha256>` blobs in parallel.
- `MultiRootGC(ctx, MultiRootGCOptions)`: reclaims unreferenced blobs while protecting all live branches and PITR windows (`DryRun: true` supported for safe audits).

## Distributed Query Pushdown and Hybrid Search (`distexec`)

`distexec` executes read-only analytical and search plans across sharded ranges at a single consistent `hlc.Timestamp`:

- **Split-resilient streaming scatter-gather:** Range scans page through `[StartKey, EndKey)` bounds (`DefaultPageSize = 256`, `DefaultMaxConcurrency = 8`, `DefaultMaxInFlightPages = 4`) and resume cleanly across mid-flight range splits using `ResumeAfter` cursors while bounding query RAM via a lock-free `MemoryBudget` (`DefaultMaxQueryMemoryBytes = 32 MiB`, returning `ErrQueryMemoryExceeded` fail-closed).
- **SQL and MongoDB predicate + partial-aggregate pushdown (`ScannerPushdownExecutor`):** Pushes composable `WHERE` / `$match` filters (`Eq`, `Neq`, `Lt`, `Lte`, `Gt`, `Gte`, `In`, `Contains`, `Exists`, `And`, `Or`, `Not`) and partial `GROUP BY` aggregates (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`) directly to each range worker, merging partial accumulators at the coordinator. When a query references a subset of top-level JSON fields, `ScannerPushdownExecutor` extracts only those fields via a zero-reflection RFC-8259 scanner (`decodeNeededJSONFields`), validating and skipping escapes in unreferenced strings without fallback while falling back cleanly to `encoding/json.Unmarshal` on escaped top-level keys, escaped referenced string values, or nested referenced values, and formats `GROUP BY` bucket keys using a capped reusable byte scratch buffer.
- **Sharded BM25 + HNSW vector RRF hybrid search:** Runs a two-pass global-IDF BM25 search (pass 1 gathers per-range `DocCount`, `TotalDocLen`, and query `TermDF` into `GlobalBM25Stats`; pass 2 scores documents using exact Robertson-Sparck Jones IDF so sharded scores match single-node BM25) combined with per-range HNSW vector top-K retrieval and Reciprocal Rank Fusion (RRF).

## Running Stateless `-role=query-only` Workers

Stateless analytical workers read published S3/R2 range snapshots directly through `objstore.OpenHybridSnapshot` and `NodeColdCache`, imposing zero Raft votes, zero OLTP primary RPCs, and zero WAL writes on transactional nodes. Starting `-role=query-only` without `-objstore` (or `s3` JSON config) fails closed with `node.ErrObjStoreRequired`.

The standalone `treedb-node -role=query-only` daemon holds `<data-dir>/NODE.LOCK` and ephemeral hybrid mount metadata under `<data-dir>/query-only-cache`, initializes a `RangeCache` (single-range default or per-request `ranges` overrides without mutating the node cache), enforces fail-closed write rejection on all write endpoints, and serves `POST /v1/query/plan` and `POST /v1/query/hybrid` alongside health and admin status routes. When reading snapshots published by `PITRBranchManager`, set `-query-database=<branch>` (cannot be combined with `-query-per-range-prefix`) and optional `-query-max-staleness=<duration>` for automatic manifest refresh.

Pass bucket credentials via a mode `0600` `-config` JSON file (`node.NodeConfig`) instead of CLI flags (see [Optional S3/R2 fabric and cold tiering](s3-r2-cold-tiering.md)):

```sh
treedb-node -config=/etc/treedb/node-s3.json \
  -role=query-only -node-id=olap-worker-1 -partition=analytics \
  -query-database=prod -query-max-staleness=5s \
  -data-dir=/var/lib/treedb/olap-worker-1 \
  -http-addr=0.0.0.0:8095 \
  -objstore="s3://my-bucket/prod-cluster?region=us-east-1"
```

Execute analytical pushdown (`POST /v1/query/plan`) or RRF hybrid text+vector search (`POST /v1/query/hybrid`) against the query-only worker:

<!-- schema: node.QueryPlanHTTPRequest -->
```json
{
  "start_key": "row/",
  "end_key": "row/~",
  "group_by": ["category"],
  "aggregates": [{"op": "sum", "field": "amount", "alias": "total"}],
  "order_by": [{"field": "category"}],
  "limit": 100
}
```

<!-- schema: node.QueryHybridHTTPRequest -->
```json
{
  "query_text": "distributed storage",
  "text_field": "text",
  "query_vector": [0.9, 0.1, 0.0],
  "vector_field": "vector",
  "vector_metric": "cosine",
  "top_k": 10
}
```

On an OLTP `treedb-node` started with `-pg-addr=...` and opt-in `-objstore`, PostgreSQL clients can create sub-second zero-copy clones directly via SQL DDL:

```sql
CLONE DATABASE prod TO pr_preview_42;
CLONE DATABASE prod TO staging_snap AS OF SYSTEM TIME '2026-12-25T12:00:00Z';
```

Every write endpoint on a `-role=query-only` worker fails closed with `node.ErrQueryOnlyReadOnly` (wrapped in `node.WriteRedirectError` with the active OLTP primary hint when a `PrimaryAddrResolver` is wired). Embedded callers running `QueryOnlyHostManager` can inspect `QueryOnlyStats` (`RaftVotes`, `OLTPPrimaryRPCs`, `WALBytesWritten`, `MountedRanges`, `ManifestLoads`, `PagesScanned`, `RowsScanned`, `WritesRejected`, and `ColdCacheStats`) to verify OLTP isolation and cache hit rates continuously.

## Measured Branching and Query-Only OLAP Isolation Performance

All measurements below ran on single-host bare-metal Linux (`AMD Ryzen 7 9700X`, `8c/16t`, `29 GiB` RAM, `Samsung SSD 990 EVO 2TB` NVMe; `go1.26.0`, `CGO_ENABLED=0`) against a local TCP `S3Sim` emulator configured at `4.0 ms` PUT / `2.0 ms` GET latency rather than live AWS S3 or Cloudflare R2. Live cloud latency will track your bucket's network RTT and object-store request latency.

### Zero-copy `CloneDatabaseZeroCopy` on `4.00 GiB` (`S3Sim`, `16` ranges)

Ranges were staged sequentially into `S3Sim` (`4,098.67 MiB` of `/objects/<sha256>` data blobs across `16` ranges) and deleted locally before cloning:

| Dataset size | Ranges cloned | Clone wall latency | Data-blob PUTs / bytes copied | Manifest PUTs / metadata bytes | Isolation & `MultiRootGC` audit |
|---:|---:|---:|---|---|---|
| `4,098.67 MiB` (`4.00 GiB`) | `16` | `13.26 ms` (`0.013 s`) | `0` PUTs / `0 B` | `16` PUTs / `27,568 B` | Clone-only write unseen by source; `1` orphan blob swept; `<prefix>/wal/...` preserved |

### Stateless `-role=query-only` OLAP isolation (`fsync=true` NVMe, 3-run median)

A live 3-node OLTP Raft cluster (`GroupWALStore` `fsync=true`, `8` concurrent writers) ran `3` alternating baseline-vs-concurrent A/B pairs while a query worker (`2` concurrent query streams) continuously ran `distexec` scatter-gather `WHERE region='us-east' GROUP BY category COUNT/SUM/AVG ORDER BY category` aggregations across `4` ranges directly off `S3Sim`:

| Worker topology (`fsync=true`, 3-run median, `@9940d458`) | Baseline OLTP p50 / p99 (ms) | Concurrent OLTP p50 / p99 (ms) | OLTP p99 delta | Verified `GROUP BY` queries (rows scanned) | OLTP RPCs / Raft votes / WAL |
|---|---|---|---:|---|---|
| Separate OS `-role=query-only` process (recommended) | `5.08 / 9.64` | `4.53 / 8.29` | `-13.98%` | `20,206` (`20,209,250` rows, `0.275 / 0.703 ms` p50/p99) | `0 / 0 / 0` |
| Single-process co-located diagnostic (shared Go heap) | `5.13 / 9.18` | `5.06 / 8.21` | `-10.67%` | `19,709` (`19,710,000` rows, `0.280 / 0.777 ms` p50/p99) | `0 / 0 / 0` |

**Process-isolation and zero-reflection JSON pushdown impact:** Replacing per-row `encoding/json.Unmarshal` with selective zero-reflection field extraction and reusable `GROUP BY` scratch keys more than doubled end-to-end OLAP scan throughput (`9,742 -> 20,206` queries / `2.07×` in the OS-isolated worker; `9,352 -> 19,709` queries / `2.11×` co-located), cut total per-row allocations by `8.23×` (`3,086 -> 375 B/row`, removing `encoding/json.Unmarshal` and `buildGroupKey` from top CPU and allocation profiles completely), and eliminated the earlier `+11.91%` co-located GC tail penalty (`+0.81%` even under active `pprof`). Running `-role=query-only` workers as separate OS processes isolates Go heaps and GC pauses from OLTP workers (though co-located processes still share host CPU and memory); deploy query workers on separate hosts or apply explicit OS CPU/memory controls (cgroups) when hard resource isolation is required. Negative p99 deltas (`-13.98%`, `-10.67%`) sit within normal single-NVMe `fsync` run-to-run tail variance.

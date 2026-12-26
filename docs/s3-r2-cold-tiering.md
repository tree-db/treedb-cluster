# Optional S3/R2 Fabric, Cold Tiering, and Read Offload

Object storage in `treedb-distributed` is opt-in. Bare-metal `selfhosted` clusters operate with zero S3 dependency using local peer-to-peer snapshots. When an S3-compatible bucket, Cloudflare R2 bucket, or shared filesystem object store is configured via `-objstore` (or `s3` JSON config), clusters unlock three additional capabilities: per-range Hot↔Cold auto-tiering, bounded node-wide RAM + NVMe block caching (`NodeColdCache`), and stateless analytical read-offload workers (`-role=query-only`).

## Configuring the Object-Store URI (`-objstore`)

`node.ParseObjStoreURI` accepts three URI schemes and rejects unknown query parameters, userinfo, fragments, or path traversal segments with `virtuallog.ErrInvalidConfig`:

| Scheme | Accepted formats | Default region / behavior |
|---|---|---|
| `s3://` | `s3://<bucket>[/<prefix>][?endpoint=https://...&region=us-east-1&path_style=true\|false&access_key=...&secret_key=...&session_token=...]` | Region defaults to `us-east-1`; virtual-hosted style unless `path_style=true` or custom `endpoint` is supplied. |
| `r2://` | `r2://<account>.r2.cloudflarestorage.com/<bucket>[/<prefix>]` or `r2://<bucket>[/<prefix>]?account=<account>` or `r2://<bucket>[/<prefix>]?endpoint=https://...` | Region defaults to `auto` for Cloudflare R2 SigV4 signing. |
| `file:///` | `file:///<abs-dir>[?prefix=<prefix>]` | Local filesystem conditional backend (`objstore.NewFSBackend`) for development or air-gapped testing. |

*Credentials & signing:* `treedb-node` does not auto-discover environment variables or AWS default credential chains — when no keys are provided, it uses an unsigned HTTP backend. For private S3 or R2 buckets, avoid placing `access_key` or `secret_key` in `-objstore` query strings or CLI flags (visible in `ps` output and shell history); instead store credentials in a mode `0600` `-config` JSON file (`node.NodeConfig`) and pass `-config=/etc/treedb/node-s3.json` alongside CLI flags:

<!-- schema: node.NodeConfig -->
```json
{
  "s3": {
    "access_key_id": "replace-with-access-key-id",
    "secret_access_key": "replace-with-secret-access-key",
    "session_token": "optional-short-lived-session-token"
  }
}
```

Start a `cloud-cold` node writing directly to conditional S3 CAS WAL with zero Raft peers (`-node-id` accepts a string label like `cold-1` in `cloud-cold` mode):

```sh
treedb-node -config=/etc/treedb/node-s3.json \
  -mode=cloud-cold -node-id=cold-1 -partition=archive-0 \
  -data-dir=/var/lib/treedb/cold-1 -http-addr=127.0.0.1:8090 \
  -objstore="r2://my-bucket/prod-cold?account=0123456789abcdef0123456789abcdef"
```

## Object-Store Key Layout and Garbage-Collection Safety

`loglet/s3cas` and snapshot exporters partition object keys into non-overlapping prefixes so background snapshot garbage collection never deletes active WAL data:

- **WAL segments and epoch manifests (owned by `loglet/s3cas`):**
  - `<prefix>/wal/e<epoch>/i<first>-<last>.wal` (immutable micro-batched WAL segments written with `If-None-Match: *`)
  - `<prefix>/wal/epoch_manifest.json` (active epoch manifest updated with `If-Match: <etag>`)
  - `<prefix>/wal/sealed_epoch_<epoch>.json` (archived read-only manifest for superseded sealed epochs)
- **Snapshot manifests and data objects (owned by `treedb.dev/objstore`):**
  - `<prefix>/manifest.json`
  - `<prefix>/snapshots/...`
  - `<prefix>/objects/...`

`objstore.GarbageCollectRemote` sweeps exclusively under `<prefix>/snapshots/` and `<prefix>/objects/`, leaving `<prefix>/wal/...` untouched.

## Per-Range Hot↔Cold Auto-Tiering

Per-range auto-tiering is disabled by default (`virtuallog.DefaultRangeTieringPolicy().Enabled == false`) so clusters without object storage stay 100% Hot and never touch cold-tier code paths. When enabled alongside an object-store backend, `virtuallog.EvaluateRangeTiering` uses a hysteresis band and per-range transition cooldown to prevent tier flapping:

- **Demotion (`TierHotSafekeeper -> TierColdS3CAS`):** Triggered when both `WriteQPS` and `ReadQPS` remain at or below `DemoteMaxQPS` (default `0.01`) for at least `ColdIdleThreshold` (default `15m`) and the range is outside its `Cooldown` window (default `5m`). The transition seals the hot epoch, exports a CAS-fenced snapshot cut, opens a cold `s3cas` epoch, and persists the updated `RangeTierRecord` via CAS.
- **Promotion (`TierColdS3CAS -> TierHotSafekeeper`):** Triggered when sustained `WriteQPS` or `ReadQPS` reaches `HotPromoteQPS` (default `10.0`) outside the `Cooldown` window. The transition seals the cold `s3cas` epoch, replays any tail WAL segments, opens a fresh hot Raft epoch, and fences stale cold writers.
- **Bounded cold WAL depth:** `RangeTieringPolicy` enforces threshold limits of at most `64` uncompacted `s3cas` WAL segments (`MaxColdWALSegmentsCap = 64`) and `32 MiB` of uncompacted WAL bytes (`MaxColdWALBytesCap = 32 MiB`) to trigger a background snapshot cut and keep cold-mount recovery latency bounded. Note that standalone `treedb-node -mode=cloud-cold` opens `s3cas` without wiring a snapshot-cut trigger or callback, so WAL depth can grow past those thresholds unless an embedding application runs `BoundedColdWALCompactor` or triggers snapshot compaction on threshold notifications.

`virtuallog.RangeTieringPolicy` is a Go library configuration struct used when embedding per-range tiering programmatically in Go (standalone `treedb-controlplane` exposes the cluster-level defaults via `-cold-idle`, `-hot-promote-qps`, and `-move-cooldown`). Below is an enabled policy shown in serialized JSON form (Go `time.Duration` fields are integer nanoseconds):

<!-- schema: virtuallog.RangeTieringPolicy -->
```json
{
  "Enabled": true,
  "ColdIdleThreshold": 900000000000,
  "HotPromoteQPS": 10.0,
  "DemoteMaxQPS": 0.01,
  "Cooldown": 300000000000,
  "MaxColdWALSegments": 64,
  "MaxColdWALBytes": 33554432
}
```

### Control Plane tiering flags and manual migration API

At the cluster level, `treedb-controlplane` exposes `-cold-idle` (default `15m`), `-hot-promote-qps` (default `10.0`), and `-move-cooldown` (default `5m`). The single-controller example below uses `-store=fs` for local or development setups; production HA deployments should use `-store=metaraft` (see [Architecture and deployment modes](architecture.md)):

```sh
treedb-controlplane -store=fs -data-dir=/var/lib/treedb/cp-meta \
  -listen=127.0.0.1:7300 -objstore-prefix=prod-cluster \
  -cold-idle=15m -hot-promote-qps=10.0 -move-cooldown=5m
```

Operators can also migrate a partition manually through `POST /v1/partitions/{id}/migrate` (or its alias `POST /v1/partitions/{id}/migrate-tier`), which drives `POST /v1/admin/demote-to-cold` or `POST /v1/admin/promote-to-hot` on the owning node:

<!-- schema: controlplane.MigrateTierRequest -->
```json
{
  "target_tier": "cold"
}
```

```sh
curl -sS -X POST http://127.0.0.1:7300/v1/partitions/orders-0/migrate \
  -H 'Content-Type: application/json' \
  -d '{"target_tier":"cold"}'
```

## Shared RAM and NVMe Cold Block Cache (`NodeColdCache`)

Cold-mounted ranges open remote snapshots lazily via `objstore.OpenHybridSnapshot` instead of downloading entire databases into local disk up front. To bound memory and SSD usage when a single host mounts hundreds of cold ranges simultaneously, `node.NodeColdCache` shares two bounded tiers across every cold range on the node:

- **Shared RAM tier (`objstore.SharedRangeBlockCache`):** Default budget `64 MiB` (`node.DefaultColdRAMCacheBytes`).
- **Shared NVMe disk tier (`objstore.DiskRangeBlockCache`):** Optional persistent local directory (`DiskDir`) with a default budget of `512 MiB` (`node.DefaultColdDiskCacheBytes`), protected by an 8-byte magic + CRC32C block header and periodic or on-demand budget enforcement (`EnforceDiskBudget`).
- **Scan-resistant admission:** A compact 4-row, 4-bit TinyLFU Count-Min Sketch (8 KiB total, periodic halving every `32,768` samples) prevents one-off sequential analytical scans from evicting hot point-lookup blocks from the disk cache.

## Stateless Analytical Read Offload (`-role=query-only`)

Heavy analytical `GROUP BY` aggregations and hybrid BM25/vector scans can run on dedicated stateless workers that impose zero CPU, memory, or I/O pressure on OLTP Raft primaries. Starting `treedb-node` with `-role=query-only` initializes `node.QueryOnlyHostManager`:

- **Requires object storage:** Starting `-role=query-only` without `-objstore` (or `s3` config) fails closed immediately with `node.ErrObjStoreRequired`.
- **Zero Raft participation and ephemeral mount directory:** Query-only nodes join zero Raft quorums, cast zero votes, and write zero local `SharedDB` WAL bytes. `-data-dir` is still required to hold the process `NODE.LOCK` file and `LocalCacheDir` (`<data-dir>/query-only-cache`) for ephemeral hybrid snapshot mount files; standalone `-role=query-only` leaves `ColdCacheConfig.DiskDir` unset (RAM-only block cache) unless an embedded caller configures `ColdCacheConfig.DiskDir`.
- **Lazy S3/R2 snapshot mounting and standalone HTTP query surface:** Workers open published range manifests through `objstore.OpenHybridSnapshot` backed by `NodeColdCache`, refreshing manifests according to `-query-max-staleness`. Standalone `treedb-node -role=query-only` initializes `QueryOnlyHostManager` with an active `RangeCache` (supporting `-query-database`, `-query-max-staleness`, `-query-per-range-prefix`, and per-request ephemeral `ranges` overrides) and serves `POST /v1/query/plan` and `POST /v1/query/hybrid` directly over published snapshots. Because query-only nodes mount no `PartitionHost`, HTTP `POST /v1/kv/read` forwards to a primary via the Control Plane (or returns HTTP `503` without a Control Plane), and wire protocol listeners (`-native-addr`, `-pg-addr`, and `-mongo-addr`) are not enabled on `-role=query-only` daemons.
- **Write isolation:** All write endpoints (`POST /v1/kv/write`, `POST /v1/kv/delete`, `POST /v1/kv/cas`, `POST /v1/txn/append`, `POST /v1/admin/mount`, `POST /v1/async-crdt/write`, `POST /v1/async-crdt/replicate`, `POST /v1/async-crdt/merkle`, and `PUT`/`DELETE /kv/{key}`) are rejected with `node.ErrQueryOnlyReadOnly` (and `WriteRedirectError` when a primary route hint is available).

Start a stateless query-only worker (`-node-id` accepts a string label like `olap-1`):

```sh
treedb-node -config=/etc/treedb/node-s3.json \
  -role=query-only -node-id=olap-1 -partition=analytics \
  -data-dir=/var/lib/treedb/olap-1 -http-addr=0.0.0.0:8095 \
  -objstore="s3://my-bucket/prod-cluster?region=us-east-1"
```

## Cold-Tiering and Read-Offload Benchmark Results

All measurements below ran on single-host bare-metal Linux (`AMD Ryzen 7 9700X`, `29 GiB` RAM, `2 TB` NVMe; `go1.26.0`, `CGO_ENABLED=0`, `fsync=true`) against a local TCP `S3Sim` emulator configured at `4.0 ms` PUT / `2.0 ms` GET rather than live cloud AWS S3 or Cloudflare R2. Live cloud latency will track your bucket's network RTT and object-store service latency.

### Lazy cold mount and `NodeColdCache` speedup (`S3Sim` `4 ms PUT / 2 ms GET`)

Across all three dataset sizes (`8.0 MiB` single run, `256.9 MiB` 3-run median, and `4,099.6 MiB` single run), cold mounts issued `0` full-object `/objects/` GETs and hit `100.0%` warm cache hit rate. Cold miss p50 was `4.43–4.46 ms` across uncached Range GETs.

| Dataset (per-range size) | Mount `/objects/` full GETs | Mount + 1st read p99 (1st-read delta) | Warm RAM p50 (speedup vs cold miss) | Warm NVMe disk p50 (speedup vs cold miss) |
|---|---:|---|---|---|
| `8.0 MiB` (`0.8 MiB/range`, `8/10` demoted, single run) | `0` | `65.44 ms` (`+2.53 ms`) | `4.2 µs` (`1,054.4×`) | `53 µs` (`83.6×`) |
| `256.9 MiB` (`25.7 MiB/range`, `8/10` demoted, 3-run median) | `0` | `81.44 ms` (`+2.59 ms`) | `4.5 µs` (`1,000.0×`) | `47 µs` (`95.2×`) |
| `4,099.6 MiB` (`205.0 MiB/range`, `16/20` demoted, single run) | `0` | `175.51 ms` (`+2.63 ms`) | `5.7 µs` (`783.3×`) | `58 µs` (`76.7×`) |

The first point read after mount stayed flat at `2.5–2.6 ms` across all three scales; mount p99 latency grew from `62.91 ms` to `78.85 ms` and `172.88 ms` at `25.7–205 MiB/range` because `OpenHybridSnapshot` unpacks `meta.tar.zst` and opens local snapshot metadata up front.

### Physical NVMe space reclamation and lock isolation after 80% cold demotion

Before demotion, `SharedDB` ran `Checkpoint` and `CompactStorageFull` so baseline sizes reflect compacted steady-state disk usage (`stat.Blocks*512`), not transient WAL inflation:

| Dataset (`80%` ranges demoted, `fsync=true`) | Compacted NVMe before -> after | Physically reclaimed (% of demoted share) | Post-demotion maintenance | Integrity verification |
|---|---|---:|---:|---|
| `256.9 MiB` (`8/10` demoted, 3-run median) | `261.93 -> 56.05 MiB` | `205.88 MiB` (`98.25%`) | `282.6 ms` | `0` cold keys in `SharedDB`, `0` errors |
| `4.00 GiB` (`4,099.6 MiB`, `16/20` demoted, single run) | `4,109.27 -> 825.45 MiB` | `3,283.82 MiB` (`99.89%`) | `232.2 ms` | `0` cold keys in `SharedDB`; `1,095/1,095` hot & `512/512` cold keys verified, `0` errors |

On the `4.00 GiB` dataset, demotion and `PurgeRangeKeys` reduced allocated NVMe footprint from `4,109.27 MiB` to `1,876.87 MiB`, and `232.2 ms` of post-demotion maintenance (`Checkpoint`, `ValueLogRewriteOnline`, `CompactStorageFull`) reclaimed the remaining `1,051.42 MiB` down to `825.45 MiB`.

**Lock-isolation profile (`4.00 GiB`, `8` concurrent hot writers + `8` concurrent cold readers):** Across the entire `826.9 s` run, total Go mutex delay was `1.96 s` (`0.23%` of wall time) and `NodeColdCache` did not appear in top mutex or block profile frames, confirming zero shared lock stalls with `SharedDB`. Hot write p50 stayed near flat (`4.09 -> 4.41 ms`, `+7.8%`) while `59,529` cold reads ran concurrently (`20.5 µs` p50, `0.15 ms` p99, `0` errors); hot write p99 shifted `7.77 -> 21.07 ms` from shared host CPU and NVMe `fdatasync` contention rather than mutex blocking.

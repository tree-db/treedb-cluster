# Multi-Region Topologies, WAN Prioritization, and Disaster Recovery

Spreading a Raft cluster naively across continents forces every write to wait on cross-ocean round-trips, while streaming range snapshots over the same WAN socket as Raft heartbeats triggers spurious elections. `treedb-distributed` addresses multi-region deployments through hierarchical failure-domain localities (`controlplane.Locality`), four declarative placement modes (`REGIONAL`, `REGIONAL BY ROW`, `GLOBAL`, and `SURVIVE REGION` `2+2+1` witness quorums), dual-lane WAN priority transport (`transport/tcp`), and opt-in cross-region S3/R2 disaster recovery (`dr` and `treedb-controlplane dr-recover`).

> **Standalone binaries vs. embedded Go library:** `treedb-node` exposes `-locality` (hierarchical `key=value` failure-domain tiers, automatically populating `-az` from `zone` when unset), `-clock-source`, and `-clock-max-offset` with peer `/healthz` clock self-fencing, and `treedb-controlplane dr-recover` is a standalone CLI subcommand supporting mode-`0600` `-config` and environment-variable credentials for consistent cross-region DR frontier inspection and cutover recovery. SQL locality DDL (`gateway.ParseLocalityDDL` / `gateway.ApplyLocalityDDL`), region-prefix range splitting (`rangedir.EnsureRegionPrefixSplits`), geo-pinned and follow-the-workload planners (`controlplane.PlanGeoPinnedPlacement`, `controlplane.PlanFollowTheWorkload`), WAN dual-lane transport (`tcp.TCPConfig.EnableWANLanes`), and `dr.AsyncWALShipper` remain composable Go library APIs.

## Hierarchical Failure-Domain Localities

Nodes carry ordered `key=value` locality tiers parsed by `controlplane.ParseLocality` (for example, `region=us-east,zone=us-east-1a,rack=r3`). Empty locality slices remain valid for backward compatibility with single-region `-az` configurations, while malformed tokens, whitespace, or duplicate tier keys fail closed with `controlplane.ErrInvalidArgument`.

## Four Declarative Multi-Region Placement Modes

`gateway.ParseLocalityDDL` and `gateway.ApplyLocalityDDL` parse SQL locality statements and persist `controlplane.PlacementPolicy` records into `_meta` via CAS without blocking foreground OLTP writes. MongoDB and NativeWire callers configure identical policies via `gateway.ApplyCollectionPlacementPolicy`.

| Placement mode | Voter / replica topology | Commit latency | Survives | Primary use case |
|---|---|---|---|---|
| `REGIONAL` (`SURVIVE ZONE`) | `3` voters (including the leaseholder) across `3` distinct zones in `PrimaryRegion` | `0` WAN RTTs (local AZ RTT) | Single AZ failure | Region-local tables and tenants |
| `REGIONAL BY ROW` | Automatic `O(1)` range splits on `<tablePrefix>/<region>/`; each region slice pins `3` local voters | `0` WAN RTTs per user's home region | Single AZ failure (or `REGION` with `2+2+1`) | GDPR/data-residency and geo-partitioned global user tables |
| `GLOBAL` | `3` voters in home region + `1` non-voting learner/follower per remote region | Local home-region commit; local `SafeTime` follower reads everywhere | Single AZ failure | Low-write global reference/config tables read worldwide |
| `MULTI REGION` (`SURVIVE REGION`) | `2` voters (including the leaseholder) in `PrimaryRegion`, `2` voters in nearest `SecondaryRegion`, `1` WAL-only witness voter in `WitnessRegion` (`2+2+1 = 5` voters) | `1` shortest-WAN RTT (primary + secondary = `3/5` quorum) | Entire region loss with `RPO = 0` | Financial ledgers and payments requiring zero-data-loss region survival |

Attempting to persist a `SURVIVE REGION` policy onto a cluster with fewer than `3` healthy distinct regions fails closed with `controlplane.ErrInsufficientRegions`.

### Declarative SQL locality DDL

All statements below are parsed by `gateway.ParseLocalityDDL`:

```sql
ALTER TABLE orders SET LOCALITY REGIONAL IN 'us-east';
ALTER TABLE users SET LOCALITY REGIONAL BY ROW;
ALTER TABLE events SET LOCALITY REGIONAL BY ROW AS home_region;
ALTER TABLE config_flags SET LOCALITY GLOBAL;
ALTER TABLE ledger SET LOCALITY MULTI REGION SURVIVE REGION FAILURE;
ALTER DATABASE analytics SURVIVE ZONE FAILURE;
ALTER DATABASE payments SURVIVE REGION FAILURE;
```

An equivalent persisted `controlplane.PlacementPolicy` for a `2+2+1` `SURVIVE REGION` payment table in JSON form:

<!-- schema: controlplane.PlacementPolicy -->
```json
{
  "target": "payments",
  "mode": "MULTI_REGION",
  "survival_goal": "REGION",
  "primary_region": "us-east",
  "secondary_region": "us-west",
  "witness_region": "eu-central",
  "regions": ["us-east", "us-west", "eu-central"]
}
```

### Automatic region-prefix splits and follow-the-workload

- **Zero-copy `REGIONAL BY ROW` splitting (`rangedir.EnsureRegionPrefixSplits`):** Computes sorted, non-overlapping `[<tablePrefix>/<region>/, PrefixEnd)` spans and executes `O(1)` `SplitBarrier` cuts so every row with a regional prefix routes straight to its home-region Raft group. `rangedir.CanMergeAdjacentPolicies` refuses to merge adjacent ranges whose `HomeRegion` or `PlacementPolicy` differ (`ErrPlacementAffinityMismatch`).
- **Geo-pinned placement and follow-the-workload (`controlplane.PlanGeoPinnedPlacement`, `controlplane.PlanFollowTheWorkload`):** `PlanGeoPinnedPlacement` ranks secondary and witness regions using `RegionRTTMatrix`. When a table has no static `REGIONAL_BY_ROW`, `GLOBAL`, or explicit `PrimaryRegion` pin and a single origin region accounts for at least `70%` of traffic (`DefaultFollowWorkloadDominanceRatio`) continuously for `10m` (`DefaultFollowWorkloadWindow`, minimum `1.0 QPS`), `PlanFollowTheWorkload` emits an `O(1)` lease transfer (or learner-staged voter shift when policy permits) while honoring `MoveCooldown` hysteresis.

## Dual-Lane WAN Priority Transport and RTT-Aware Bulk Pacing

Setting `EnableWANLanes: true` on `transport/tcp` (`tcp.TCPConfig`) activates `tcp.MultiLanePeerPool` per remote peer so heavy background traffic cannot starve Raft liveness. Note that `EnableWANLanes: true` alone leaves `MaxBulkBytesPerSec == 0` (unlimited pass-through on the Bulk lane with no rate limiting); set a positive `MaxBulkBytesPerSec` (or pass a configured `*tcp.BulkPacer`) to enable token-bucket pacing and RTT-based congestion backoff:

- **Express socket (`ClassControl` > `ClassOLTP`, default `512 KiB` `SO_SNDBUF`):** Carries `ClassControl` frames (Raft heartbeats, `ReadIndex`, elections, `TransferLeader`, `SafeTime` probes) in a non-droppable priority ring (`DefaultControlQueueSize = 2048`) ahead of `ClassOLTP` frames (small Raft proposals and appends `<= 64 KiB`).
- **Bulk socket (`ClassBulk`, default `4 MiB` `SO_SNDBUF`/`SO_RCVBUF`):** Isolates Raft `MsgSnap` and large appends (`> 64 KiB`) onto a separate TCP connection paced in `<= 64 KiB` chunks (`DefaultBulkChunkBytes`). `P2PRangeStreamServer` runs over its own dedicated P2P stream and can share the same `*tcp.BulkPacer` (`TCPTransport.BulkPacer()`) so range snapshot streaming backs off alongside Raft `ClassBulk` frames.
- **Dynamic congestion backoff (`tcp.BulkPacer`):** Observes live `ClassControl` heartbeat RTT against an RFC 6298 EWMA baseline (`EWMAAlpha = 0.125`). Whenever control RTT exceeds `2.0×` baseline (`DefaultPacerCongestionRatio`), the pacer halves bulk bandwidth (`BackoffFactor = 0.5`) down to a `12.5%` liveness floor (`DefaultPacerMinRateFraction = 0.125`). Once control RTT recovers to `<= 1.5×` baseline (`DefaultPacerRecoveryRatio`), bandwidth ramps back smoothly by `+12.5%` per healthy sample.

## Opt-In S3/R2 Cross-Region Disaster Recovery (`dr-recover`)

Clusters that choose `SURVIVE ZONE` (`0` WAN write RTTs) instead of `2+2+1` synchronous cross-region Raft trade synchronous `RPO = 0` for local-region write latency and asynchronous RPO bounded by WAL shipping and `T_safe` lag, while still surviving total primary-region loss via opt-in asynchronous WAL and snapshot mirroring (`dr.AsyncWALShipper`) to a second region's object-store bucket:

- **Zero foreground lock overhead and parallel range mirroring:** `AsyncWALShipper` ingests committed range entries through a lock-free bounded Vyukov MPSC ring (`defaultRingCapacity = 4096`), flushing micro-batched CRC32C/SHA-256 WAL segments under `<prefix>/wal/<RangeID>/g<gen>/...`. `MirrorRangeSnapshot` streams immutable snapshot blobs across ranges concurrently outside the global `flushMu` under per-range `mirrorMu`, then acquires `flushMu` once to serialize the final generation check, pointer manifest CAS, and range DR manifest persistence.
- **Global consistent recovery frontier (`T_safe`):** Every range updates `<prefix>/wal/<RangeID>/dr_manifest.json` with its `ShippedClosedTimestamp`. During failover, `dr.ComputeConsistentDRFrontier` computes `T_safe = min_{r in ActiveRanges}(r.ShippedClosedTimestamp)` across all active ranges so restored cross-shard 1-RTT transactions never exhibit torn state.
- **Zombie-region CAS fencing:** `dr.ExecuteDRRecover` advances `<prefix>/wal/_cluster/epoch.json` from `DRGeneration` to `DRGeneration + 1` via conditional `PutIfMatch` before materializing `ConsensusEpoch + 1` range directories. Any surviving old-region shipper fails closed with `dr.ErrFenced` on its next flush.

### Checking the DR frontier (`-dry-run`) and executing cutover

`treedb-controlplane dr-recover` accepts `-config` (optional JSON config file; must be mode `0600` on Unix whenever it contains S3/R2 secrets), `-objstore` (optional primary bucket probed via `objstore.FailoverBackend` up to `-primary-timeout`, default `2s`), `-objstore-dr-mirror` (required DR bucket), `-prefix` (or alias `-objstore-prefix`), `-region`, `-restore-dir` (required unless `-dry-run`), `-concurrency` (default `16`), and `-dry-run`.

*URI syntax and S3/R2 credential resolution:* Unlike `treedb-node -objstore` (which accepts `r2://<bucket>?account=<id>` or `r2://<account>.r2.cloudflarestorage.com/<bucket>[/<prefix>]`), `treedb-controlplane dr-recover` parses `s3://<bucket>[/<prefix>]` and `r2://<account-id>/<bucket>[/<prefix>]` via `objstore.NewS3Backend` and `objstore.NewR2Backend` (`file://` and `http(s)://` require no credentials). Supply S3/R2 credentials through a mode `0600` `-config` JSON file or environment variables:
- Primary `-objstore`: `TREEDB_S3_REGION`, `TREEDB_S3_ACCESS_KEY`, `TREEDB_S3_SECRET_KEY`.
- DR mirror `-objstore-dr-mirror`: `TREEDB_DR_S3_REGION`, `TREEDB_DR_S3_ACCESS_KEY`, `TREEDB_DR_S3_SECRET_KEY`.
- Cloudflare R2 (`r2://` URIs): falls back to `R2_ACCESS_KEY_ID` and `R2_SECRET_ACCESS_KEY` when neither `-config`, `TREEDB_*` env vars, nor explicit CLI flags supply credentials (`NewR2Backend` signs with region `"auto"`).
- Precedence (highest to lowest): **explicit CLI flag > environment variable > `-config` JSON file > built-in default**.
- **Deprecated CLI credential flags (CWE-214):** `-s3-access-key`, `-s3-secret-key`, `-dr-s3-access-key`, and `-dr-s3-secret-key` remain accepted for backward compatibility but emit a deprecation warning on `stderr` because CLI arguments are exposed in `ps` and `/proc/<pid>/cmdline`. Always use `-config` (`chmod 0600`) or environment variables in production.

Inspect the consistent `T_safe` frontier without mutating or fencing the DR bucket (reading S3 credentials from `TREEDB_S3_*` / `TREEDB_DR_S3_*` env vars or a `0600` `-config` file):

```sh
export TREEDB_S3_REGION=us-east-1
export TREEDB_DR_S3_REGION=eu-central-1
# Also export TREEDB_S3_ACCESS_KEY, TREEDB_S3_SECRET_KEY,
# TREEDB_DR_S3_ACCESS_KEY, TREEDB_DR_S3_SECRET_KEY (or pass -config /etc/treedb/dr.json with chmod 0600).
treedb-controlplane dr-recover \
  -objstore="s3://prod-primary-us-east/cluster-a" \
  -objstore-dr-mirror="s3://prod-dr-eu-central/cluster-a" \
  -region=eu-central -primary-timeout=2s -dry-run
```

Execute fenced disaster-recovery cutover and materialize recovered ranges locally in the surviving region using a mode `0600` `-config` file (which may supply credentials alone alongside `-objstore`/`-objstore-dr-mirror` flags, or declare `objstore`/`objstore_dr_mirror` directly in the JSON config):

```sh
install -m 0600 /dev/null /etc/treedb/dr.json
cat <<'EOF' > /etc/treedb/dr.json
{
  "s3": {
    "region": "us-east-1",
    "access_key_id": "<PRIMARY_ACCESS_KEY_ID>",
    "secret_access_key": "<PRIMARY_SECRET_ACCESS_KEY>"
  },
  "dr_s3": {
    "region": "eu-central-1",
    "access_key_id": "<DR_ACCESS_KEY_ID>",
    "secret_access_key": "<DR_SECRET_ACCESS_KEY>"
  }
}
EOF
chmod 0600 /etc/treedb/dr.json

treedb-controlplane dr-recover \
  -config=/etc/treedb/dr.json \
  -objstore="s3://prod-primary-us-east/cluster-a" \
  -objstore-dr-mirror="s3://prod-dr-eu-central/cluster-a" \
  -region=eu-central -restore-dir=/var/lib/treedb/dr-recovered \
  -concurrency=16 -primary-timeout=2s
```

The command emits a JSON receipt containing `t_safe_string`, `limiting_range_id`, `fenced_generation`, `dr_generation`, `consensus_epoch`, `recovered_ranges`, `wal_segments_replayed`, `intents_rolled_forward`, `intents_stripped`, and `rto_ms`.

### Cluster epoch manifest and DR cutover checklist

The CAS-fenced cluster epoch manifest persisted under `<prefix>/wal/_cluster/epoch.json` tracks active range bounds, `dr_generation`, and `consensus_epoch` (`dr.DREpochManifest`):

<!-- schema: dr.DREpochManifest -->
```json
{
  "schema_version": 1,
  "cluster_id": "cluster-a",
  "region": "eu-central",
  "dr_generation": 2,
  "consensus_epoch": 2,
  "active_ranges": [
    {
      "range_id": "r1"
    }
  ],
  "updated_at_utc": "2026-12-25T10:05:00Z"
}
```

Recommended operator cutover sequence during a primary-region outage:

1. Run `treedb-controlplane dr-recover ... -dry-run` and verify `t_safe_string`, `limiting_range_id`, and `failover_stats` confirm that every active range has a recent `ShippedClosedTimestamp`.
2. Stop or network-isolate all writers in the failed or partitioned primary region before promoting the surviving region. `dr.ErrFenced` fences only the asynchronous DR shipper (`AsyncWALShipper`) from flushing to the DR bucket; it does not stop local primary-region writers from accepting split-brain writes if the old region is partially reachable.
3. Execute `treedb-controlplane dr-recover ... -restore-dir=<path>` to advance `dr_generation` via conditional `PutIfMatch`, replay mirrored snapshots and WAL segments up to `T_safe`, and materialize `ConsensusEpoch + 1` range directories on disk.
4. Verify the JSON receipt reports `dr_generation == fenced_generation + 1`, `recovered_ranges` matches all expected active ranges, and `intents_rolled_forward` / `intents_stripped` completed without errors. Because the standalone `dr-recover` CLI does not supply `BootstrapStore`, it materializes local range directories only and does not update cluster control-plane metadata or mount those ranges onto compute nodes; promote cluster metadata (or run `dr.ExecuteDRRecover` with `BootstrapStore` in Go) and mount the recovered ranges in the surviving region before routing client traffic.
5. Keep the fenced primary region's old shipper stopped until you re-bootstrap it as a new secondary; if it wakes up first, its next flush fails closed with `dr.ErrFenced`.

## Measured Multi-Region and Disaster Recovery Performance

All measurements below ran on single-host bare-metal Linux (`AMD Ryzen 7 9700X`, `8c/16t`, `29 GiB` RAM, `Samsung SSD 990 EVO 2TB` NVMe; `go1.26.0`, `CGO_ENABLED=0`, `fsync=true`, 5-run medians unless noted otherwise). Inter-region latencies (`us-east <-> eu-central = 80 ms`, `us-east <-> ap-northeast = 150 ms`, `eu-central <-> ap-northeast = 170 ms`, intra-region loopback `0 ms`) were emulated via per-link FIFO propagation delay and a shared `128 MiB/s` (`80 ms` RTT) loopback TCP bottleneck proxy for WAN stream isolation. S3/R2 DR cutover ran against two local TCP HTTP/1.1 conditional-CAS `S3Sim` servers (`4.0 ms` PUT / `2.0 ms` GET latency) rather than live AWS S3 or Cloudflare R2 over public WAN.

| Scenario (`fsync=true`, 5-run median) | Primary latency / RTO | Throughput / resource impact | Integrity & comparator result |
|---|---|---|---|
| `REGIONAL BY ROW` local writes (`3` regions × `3`-node Raft, `1,000` writes/region, `1` writer/region) | `4.65 ms` p50 across all 3 regions (`5.51`, `5.76`, `5.44 ms` p99 in `us-east`, `eu-central`, `ap-northeast`) | `640.6 ops/s` aggregate; `0` cross-region Raft quorum hops (`6` prefix splits + follow-the-workload verified) | `18.0×–33.7×` faster than cross-region comparators (`83.48 ms` `eu-central -> us-east`, `156.72 ms` `ap-northeast -> us-east`) |
| `GLOBAL` local learner reads (`5,000` reads/region via `SafeTime` `ReadBoundedStaleness`) | `0.008 ms` (`us-east`), `0.029 ms` (`eu-central`), `0.039 ms` (`ap-northeast`) p99 (`0.001–0.002 ms` p50) | `1.13M–2.02M ops/s`; `0` WAN read RPCs (verified under transport-layer WAN isolation) | `2,080×` faster than the `81.18 ms` p50 WAN linearizable read comparator |
| `SURVIVE REGION` `2+2+1` witness failover (`2 us-east + 2 eu-central + 1 ap-northeast` WAL-only witness) | `4,680.3 ms` failover (`Epoch 1 -> Epoch 2`) after asymmetric WAN partition and 100% `us-east` kill | `0` TreeDB directories and `0` open DBs on witness (`512 KiB` WAL-only vs. `4.53 MiB` avg compute disk = `89.0%` disk savings) | `0` lost committed transactions (`80` pre-kill + `168` post-kill = `248` committed); `0` Jepsen `Elle` anomalies across a `510`-line verified history |
| Dual-lane WAN priority mux (`256.00 MiB` `ClassBulk` `MsgSnap` flood over `80 ms` RTT / `128 MiB/s` pipe, `80 MiB/s` `BulkPacer`, `64` Raft groups) | `1.17 ms` p50 / `2.00 ms` p99 `ClassControl` jitter; OLTP write p99 `+1.16%` (`81.44 -> 82.38 ms`) | `78.9 MiB/s` sustained bulk stream; `20,544` heartbeats with `0` drops and `0` spurious elections; `0.00 ms` mutex contention in `MultiLanePeerPool` / `BulkPacer` | `30.2×` lower control tail jitter than single-lane FIFO (`60.47 ms` p99) |
| `64`-range S3/R2 DR cutover (`256` bank accounts, total `us-east` quorum + S3 `503` blackout on local `S3Sim`, `@9940d458`) | `3.072 s` (`3,071.71 ms`) RTO across `64/64` ranges (`64` WAL segments replayed) | `16` committed intents rolled forward, `2` pending intents stripped; `1` `FailoverBackend` circuit trip (`256` fallback reads) | **`RPO = 0` at `T_safe`** (`0` missing keys `<= T_safe`, `0` torn transfers, `0` leaked intents, `100%` balance conservation); zombie `AsyncWALShipper` and `ObjStoreMetadataStore` both fenced with HTTP `412` |

**Scope and profiling notes:**
- **Single-NVMe concurrency caveat (`REGIONAL BY ROW`):** All 3 simulated regions shared one physical NVMe drive, so the default `fsync=true` run used `1` active writer per region (`3` concurrent quorums) to isolate local-RTT durability latency without 12-deep single-SSD queueing. A `12`-writer (`4`/region) WAL-buffered (`fsync=false`) companion run sustained `2,459.8 ops/s` (`4.86–4.87 ms` p50 / `5.56–5.88 ms` p99), while `12` writers sharing one NVMe with `fsync=true` queued to `21.30–21.40 ms` p50 (`556.7 ops/s`, `0` cross-region hops).
- **`RPO = 0` at `T_safe` and unlocked snapshot mirroring:** Asynchronous S3/R2 shipping recovers every acknowledged commit at or before `T_safe = min(ShippedClosedTimestamp)` with zero cross-shard loss, while unshipped post-frontier asymmetric writes above `T_safe` are stripped during cutover to preserve cross-range ACID consistency. Moving immutable blob transfers in `AsyncWALShipper.MirrorRangeSnapshot` outside global `flushMu` cut `MirrorRangeSnapshot` mutex wait by `3.97×` (`12.64 s -> 3.18 s`, `-74.8%`) and total `M5-G5` mutex wait by `2.75×` (`15.13 s -> 5.50 s`, `-63.6%`) across `64` ranges while keeping the final fence check, pointer CAS, and range DR manifest update serialized locally under `flushMu` (the two separate object-store writes are not globally atomic; a manifest-write failure after pointer CAS leaves the new pointer published with the prior manifest stored until retried).

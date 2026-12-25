# Dynamic Sharding, High-Density Hosting, and Auto-Balancing

Static partition layouts break down as datasets grow unevenly: a single hot key prefix saturates one Raft leader while rebalancing large shards by streaming snapshots directly from that leader degrades live OLTP tail latency. `treedb-distributed` resolves both bottlenecks with zero-copy `O(1)` range splits and merges on a shared storage engine, off-leader object-store replica seeding, per-range EWMA telemetry, and a two-speed constraint-first auto-balancer.

## Unified Keyspace and Dense `SharedDB` Architecture

Multi-range `SharedDB` sharding (`node.RangeManager`, `rangedir.SplitCoordinator`, and `node.RangeSeeder`) is currently wired as an embedded Go library layer for building sharded storage nodes, while the standalone `treedb-node` and `treedb-controlplane` daemons expose partition-level CLI and HTTP lifecycle management. In sharded deployments, `node.RangeManager` packs many contiguous `[StartKey, EndKey)` key ranges onto a single host without multiplying operating system resources:

- **One `*treedb.DB` (`SharedDB`):** All local ranges share one TreeDB engine, page cache, and compaction pipeline.
- **One `safekeeper.Engine` and `GroupWALStore`:** Raft groups share a fixed worker pool with group quiescence and consolidated WAL files, keeping file descriptors and goroutines flat as range count grows into the thousands.
- **One multiplexed `TCPTransport` and `P2PRangeStreamServer`:** Peer Raft messages and fallback P2P range streams share single listening sockets.
- **Lock-free routing (`rangedir.RangeCache`):** Gateways resolve keys to range descriptors via an `atomic.Pointer` snapshot using binary search in `O(log R)` with zero allocations.

## Zero-Copy Online Splits and Merges

Because adjacent ranges already reside in the same `SharedDB`, splitting or merging a range requires zero user-key data movement:

1. **Online `SplitBarrier` (`rangedir.SplitCoordinator`):** When a range crosses its size threshold (`rangedir.DefaultSplitSizeBytes = 128 MiB`, polled every `5s` by `AutoSplitWatcher`) or an operator initiates `AdminSplit`, the coordinator allocates a monotonic `RangeID` and commits a compact `SplitBarrierPayload` through the parent range's Raft log. Applying the barrier atomically shrinks `R_parent` from `[StartKey, EndKey)` to `[StartKey, SplitKey)` and boots `R_right = [SplitKey, EndKey)` at `NextRangeEpoch`.
2. **Online `MergeBarrier`:** Adjacent co-located ranges `[A, B)` and `[B, C)` merge by freezing and sealing `R_right`, recording `R_right`'s sealed watermark `(RightSealedEpoch, RightSealedIndex)` inside `MergeBarrierPayload`, and committing on `R_left`. Lagging followers fail closed with `virtuallog.ErrRightRangeNotDrained` until `R_right` drains every committed record into `SharedDB` before `R_left` expands over `[A, C)`.
3. **One-hop gateway cache healing:** Any request arriving with a stale `RangeEpoch` receives `virtuallog.RangeEpochMismatchError` carrying the updated `{Left, Right}` or `{Merged}` descriptors. The gateway updates `RangeCache` directly and retries without a catalog round-trip.

## Off-Leader S3/R2 Range Seeding with P2P Fallback

Adding a new replica or migrating a range to a healthy host requires hydrating the range's existing key-value state before promoting the joining Raft learner to a voter. `node.RangeSeeder` avoids reading snapshot data off the busy OLTP leader whenever an optional S3/R2 backend is configured:

- **Follower-first staging (`PreferFollowerStaging`):** Defaults to `true`. `SelectStagingCandidate` picks a caught-up non-leader follower whose `AppliedIndex` is within `MaxFollowerLag` (default `64` entries) of the leader and uploads content-addressed range chunks in parallel (`UploadConcurrency = 4` default), so the leader serves zero snapshot bytes. With default config and no `HasCaughtUpFollower` callback, `StageRangeOnce` falls back to primary staging even if a caught-up follower exists; embedding applications should provide `HasCaughtUpFollower`, arrange follower staging, and set a positive `StageInterval` for background staging.
- **Primary fallback control (`AllowPrimaryFallback`):** Defaults to `true`, permitting low-priority copy-on-write staging from the primary only when no caught-up follower exists. Set `AllowPrimaryFallback` explicitly to `false` to require follower-only staging.
- **Automatic P2P TCP fallback:** When `Backend == nil` (bare-metal clusters with zero S3), when no object-store manifest exists, when object storage returns transient `5xx` errors, or when the optional `SafekeeperFirstIndex` callback is configured and the staged manifest index is `< firstIndex - 1` (without `SafekeeperFirstIndex`, hydration passes `0`; manifests at `firstIndex - 1` are accepted), `RangeSeeder.HydrateRange` falls back cleanly to `P2PRangeStreamServer` TCP streaming.

## Measured Bare-Metal Sharding, Density, and Seeding Results

Measurements below were collected on bare-metal Linux hosts (`go1.26.0`, `CGO_ENABLED=0`) using the same 3-host cluster described in [Multi-protocol gateway, HA, and mTLS](multi-protocol-ha-mtls.md) (Node 1: `AMD Ryzen 7 9700X`; Node 2: `Intel Core i5-11400F` at `1.31 ms` RTT; Node 3: `Intel Core Ultra 5 225F` at `51.4 ms` RTT).

### Online splits, merges, and 2,000-range density (single-host bare-metal Linux, Intel Core Ultra 5 225F, 5-run medians)

Splits and merges ran against `128 MiB` (`104,857` × `1,280 B` keys) on `SharedDB` under `c=64` concurrent writers across `31` cascading splits (`1 -> 32`) and `4` live merges (`32 -> 28`), with 100% readback and Porcupine linearizability verification. Density tests called `debug.FreeOSMemory()` before both baseline and final RSS samples.

| Workload & durability | Key throughput / speed | Latency / resource footprint | Caveat / mechanism |
|---|---|---|---|
| `O(1)` splits + merges (`fsync=false`, `c=64`) | `167,444 w/s` (`0` lost/fail) | Steady p99 `1.615 ms`; Split pause p99 `2.069 ms` (`3.402 ms` max); Merge pause p99 `30.888 ms`; Max commit gap `0.842 ms` | Zero key copies; Porcupine verified `177,574` ops |
| `O(1)` splits + merges (`fsync=true` NVMe, `c=64`) | `44,221 w/s` (`0` lost/fail) | Steady p99 `6.534 ms`; `SplitBarrier` apply p99 `0.091 ms`; Merge pause p99 `4.466 ms`; Split pause p99 `17.633 ms` (`35.58 ms` p999) | `17.63 ms` split pause comes from `BootSplitRight`'s initial `GroupWALStore` NVMe `HardState` fsync queued behind `c=64` writers |
| `2,000`-range `SharedDB` density (`fsync=true`) | `2,000` ranges mounted in `486.0 ms` (`0.24 ms/range`) | `42.71 MiB` scavenged incremental RSS (`56.16 -> 98.87 MiB`, `21.9 KiB/range`), `7 -> 19` open FDs (`+12`), `22` goroutines, `24.8 ns/op` `RangeCache.Lookup` (`0` allocs) | `256` active probe ranges verified with `0` write errors |

**Asymmetric 3-host `RF=3` sharded throughput caveat:** On the 3-host cluster (Node 1, Node 2 at `1.31 ms` RTT, Node 3 at `51.4 ms` RTT), spreading `24` ranges evenly (`8` primaries per host, `c=64`, `fsync=true`, 5-run median) produced `1,270.2 w/s` (`424.2 + 422.5 + 423.5 w/s`, `0` errors) compared to `1,604.6 w/s` on a single unsharded range (`0.79×`) while CPU stayed `~98%` idle. With `RF=3` on `N=3` hosts, every host still replicates 100% of Raft entries, and rotating clients across Node 3's `8` primaries added `51.4 ms` client + quorum RTT every third request. Horizontal write scaling beyond one node requires symmetric low-RTT links across all hosts or `N > RF` (for example, 6–9 hosts with `RF=3`).

### Off-leader object-store seeding vs P2P TCP (`256 MiB`, `16,384` keys verified, `fsync=true`, `c=16`, single fresh runs)

*Environment & sampling note:* Every row below is a single fresh run (not a 5-run median) executed against a local HTTP `S3Sim` emulator rather than live cloud AWS S3 or Cloudflare R2. Live cloud throughput and latency will track your bucket's regional network bandwidth and `PUT`/`GET` latencies. Parenthesized millisecond values in the hydrate columns report total end-to-end hydration duration.

| Topology & run | S3/R2 stage / hydrate | S3/R2 leader OLTP p99 delta & throughput | P2P TCP hydrate, leader throughput & p99 delta | Leader snapshot bytes (S3/R2) |
|---|---|---|---|---:|
| Single-host (`Intel Core Ultra 5 225F`) | `304.9 ms` / `642.3 MB/s` (`411.4 ms`) | `-37.18%` (`9.82 -> 6.17 ms`, `8,944 -> 14,088 w/s`) | `529.8 MB/s`, p99 `+17.59%` (`11.55 ms`) | `0` |
| 3-host Run 1 (uncontended, fresh cluster) | `384.3 ms` / `340.3 MB/s` (`760.5 ms`) | `-16.23%` (`23.07 -> 19.33 ms`, `1,676.5 -> 1,806.0 w/s`) | `5.9 MB/s` (`44.4 s`), `360.6 w/s`, p99 `+387.6%` (`112.5 ms`) | `0` |
| 3-host Run 2 (uncontended, fresh cluster) | `326.5 ms` / `343.7 MB/s` (`752.7 ms`) | `+9.65%` (`21.38 -> 23.44 ms`, p50 `-1.6%`, `1,568.5 -> 1,629.9 w/s`) | `5.7 MB/s` (`45.3 s`), `351.5 w/s`, p99 `+436.3%` (`114.7 ms`) | `0` |

In the 3-host setup (Node 1 leader, Node 2 staging quorum follower, Node 3 third voter), Node 2 co-hosted the staging follower, `S3Sim`, and the hydrating joiner on one NVMe drive, causing `+2.06 ms` (`+9.65%`) p99 jitter in Run 2 despite higher leader throughput and lower p50; a third run overlapped external host load (`+96.1%`). Even with all three co-hosted on Node 2, off-leader `S3Sim` seeding hydrated `58–60×` faster than P2P TCP (`343.7` vs `5.7 MB/s`) with `4.6–5.0×` higher leader OLTP throughput (`1,629.9–1,806.0 w/s` vs `351.5–360.6 w/s`).

## Per-Range EWMA Telemetry

`node.RangeMetricsCollector` records per-range reads, writes, written bytes, CPU nanoseconds, and client origin regions on the hot path using 16 cache-line-padded atomic stripes (zero locks on `RecordRead`/`RecordWrite`). Background rollups maintain dual exponential moving averages (`10s` fast window for hotspot detection and `5m` slow window for steady capacity balancing) and cap origin-region locality tracking to `8` named regions with an `_other` overflow bucket.

When a node hosts more than `500` ranges (`controlplane.DeltaHeartbeatThreshold`), `RangeMetricsCollector.BuildHeartbeatPayload` switches to delta encoding, transmitting only ranges whose QPS or byte size changed past threshold while capping each heartbeat payload at `512 KiB` (`controlplane.MaxHeartbeatPayloadBytes`). Standalone `treedb-node` heartbeats currently report partition-level metrics only; delta-encoded per-range heartbeats and telemetry-driven auto-balancing require an embedding application supplying `RangeLoadStats`.

Example per-range telemetry record carried inside Control Plane heartbeats (`POST /v1/nodes/heartbeat`):

<!-- schema: controlplane.RangeLoadStats -->
```json
{
  "range_id": 42,
  "partition_id": "orders-r42",
  "range_epoch": 3,
  "approx_size_bytes": 96468992,
  "read_qps_10s": 1420.5,
  "read_qps_5m": 1180.2,
  "write_qps_10s": 410.0,
  "write_qps_5m": 385.4,
  "write_bytes_per_sec": 524288.0,
  "cpu_nanos_per_sec": 45000000.0,
  "origin_region_qps": {
    "us-east-1": 1350.0,
    "eu-west-1": 70.5
  }
}
```

## Two-Speed Constraint-First Auto-Balancer

When `RangeLoadStats` telemetry is present in `ClusterState`, `controlplane.PlanReconcile` enables both auto-balancer planners on each controller reconciliation pass (default `1s` reconcile interval in standalone `treedb-controlplane`, falling back to partition-count balancing when range telemetry is absent). `FastLoopCadence` and `SlowLoopCadence` serve as configuration thresholds and cadence hints for embedded callers running separate loops rather than separate background timers inside `PlanReconcile`. Safety constraints always execute before efficiency moves: dead-node recovery, draining-node evacuation, quorum repair, and hard disk ceiling eviction (`MaxDiskUtilization = 0.85`) bypass efficiency cooldowns.

Once safety constraints are satisfied, two planners balance cluster load without thrashing:

| Planner | Config cadence hint | Action emitted | Mechanism & executor requirement |
|---|---|---|---|
| Fast hotspot planner | `10s` (`FastLoopCadence`) | `transfer_lease` | Zero-byte `O(1)` leaseholder transfer across existing voting replicas whenever a node's QPS exceeds `1.25×` cluster mean (`HotspotQPSMultiplier`). Requires an executor implementing `LeaseTransferExecutor` (standalone `treedb-controlplane`'s remote executor falls back to `PromoteReplicaWithReport`, opening a new epoch and removing the old primary). |
| Slow capacity planner | `60s` (`SlowLoopCadence`) | `move_replica` | Learner-staged replica migration (`AddLearner -> Hydrate -> PromoteLearner -> RemoveOld`) guided by a weighted composite load score (`Disk 0.35`, `WriteQPS 0.30`, `ReadQPS 0.20`, `RangeCount 0.15`), requiring `>= 15%` score reduction (`MinImprovementRatio`), `2m` `MoveCooldown`, and bounded concurrent hydrations (`2/node`, `256 MiB`). Requires an executor implementing `ReplicaLearnerMover` (standalone remote executor falls back to `AddReplica` plus removal). |

`controlplane.AutoBalancerConfig` is a Go library configuration struct attached to `controlplane.PlannerConfig.AutoBalancer` when embedding or customizing the controller in Go (standalone `treedb-controlplane` exposes core planner flags such as `-replication-factor`, `-warm-standbys`, and `-move-cooldown`, and enables default auto-balancer values automatically when range telemetry arrives). Below are the production defaults shown in serialized JSON form (Go `time.Duration` fields are integer nanoseconds):

<!-- schema: controlplane.AutoBalancerConfig -->
```json
{
  "FastLoopCadence": 10000000000,
  "SlowLoopCadence": 60000000000,
  "HotspotQPSMultiplier": 1.25,
  "MinImprovementRatio": 0.15,
  "MoveCooldown": 120000000000,
  "MaxDiskUtilization": 0.85,
  "MaxConcurrentHydrationsPerNode": 2,
  "MaxConcurrentSnapshotBytes": 268435456,
  "DiskWeight": 0.35,
  "WriteQPSWeight": 0.30,
  "ReadQPSWeight": 0.20,
  "RangeCountWeight": 0.15
}
```

### Auto-Balancer Benchmark Results

All measurements below ran on single-host bare-metal Linux (`AMD Ryzen 7 9700X`, `29 GiB` RAM, `2 TB` NVMe; `go1.26.0`, `CGO_ENABLED=0`, 3-run medians). For fast hotspot mitigation, three live nodes ran on one host with a per-node concurrency cap (`perNodeCap = 2`) under a matched open-loop Zipfian (`s=1.05`) workload calibrated at `1.08×` single-node capacity (`c=64`, `80%` linearizable reads, `20%` replicated writes) so before and after windows reflect genuine single-node saturation without artificial sleeps.

| Scenario & durability | Key convergence / latency result | Moves & data copied | Integrity & soak stability |
|---|---|---|---|
| Fast hotspot mitigation (`18` `RF=3` ranges, `fsync=true` NVMe) | Cluster p99 dropped `1,321.21 -> 125.89 ms` (`10.50×`), p50 `663.65 -> 53.39 ms` (`12.43×`); node QPS `[2,610, 0, 0] -> [1,058, 1,136, 988]` | `5` zero-copy lease transfers (`1` cycle), `0` replica bytes copied, `0` streams served | `7,753` verified writes (`0` errors / `0` lost), `0` oscillations |
| Fast hotspot mitigation (`18` `RF=3` ranges, `fsync=false`) | Cluster p99 dropped `507.67 -> 10.31 ms` (`49.24×`), p50 `198.07 -> 0.08 ms`; node QPS `[58,876, 0, 0] -> [20,955, 22,971, 19,953]` | `5` zero-copy lease transfers (`1` cycle), `0` replica bytes copied, `0` streams served | `156,186` verified writes (`0` errors / `0` lost), `0` oscillations |
| Online `3 -> 5` scale-out + live Hot↔Cold (`60` `RF=3` ranges + `1` tiering range, `fsync=true`) | Byte skew converged `100.0% -> 8.33%` (`[38, 38, 38, 33, 33]` replicas); QPS skew converged `100.0% -> 0.00%` (`[12, 12, 12, 12, 12]` primaries) | `66` replica moves (`66` streams) and `21` lease transfers across `18` cycles | `0` soak moves / `0` oscillations across `30 × 10s = 300s` simulated planner time (`2.41 s` wall-clock soak / `~12 s` per run) over live foreground traffic (`2.39%` live EWMA QPS max skew); `1` concurrent Hot↔Cold round-trip; `13,525` foreground ops (`183/183` keys verified, `0` errors / `0` lost, Porcupine passed) |

**Scale-out tuning notes:** During the transient `3 -> 5` expansion before equilibrium, one lease transfer reversed (`n1 -> n5 -> n1`) after the slow loop moved a primary replica onto the new node, then settled to `0.00%` primary skew. With the default `MinImprovementRatio = 0.15`, discrete quantization keeps `>= 60`-range clusters under `10%` byte skew (`8.33%`), while smaller `15–45`-range clusters quantize near `11.11%`; lower `MinImprovementRatio` to `0.10` if tighter byte balance is needed at small range counts.

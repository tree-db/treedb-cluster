# Opt-In Asynchronous Active-Active Replication and CRDTs

Synchronous multi-region consensus (`SURVIVE REGION`) guarantees zero data loss (`RPO = 0`) at the cost of one cross-region WAN round-trip per write and write unavailability during wide-area network partitions. For workloads that prioritize local sub-millisecond writes in every region and continued write availability during inter-region partitions (such as user profiles, shopping carts, feature flags, and distributed counters), `treedb-distributed` provides opt-in, per-table asynchronous active-active replication backed by Conflict-Free Replicated Data Types (CRDTs) in packages `crdt` and `asyncmm`.

> **Default consistency and standalone CLI boundary:** Every table and collection defaults to synchronous ACID (`SERIALIZABLE` or `SNAPSHOT`) replication (`gateway.IsAsyncActiveActive` returns `false`). Asynchronous active-active replication provides **eventual CRDT convergence**, not linearizable ACID or `SSI`, and is strictly opt-in. Standalone `treedb-node` exposes opt-in CLI flags (`-async-crdt-region`, `-async-crdt-table`, `-async-crdt-policy`, `-async-crdt-peers`, `-async-crdt-repair-interval`) wiring an HTTP `PeerReplicationShipper`, periodic fail-closed Range Merkle anti-entropy (`POST /v1/async-crdt/merkle`), and client/peer endpoints (`POST /v1/async-crdt/write`, `POST /v1/async-crdt/replicate`, `POST /v1/async-crdt/merkle`, `GET /v1/async-crdt/stats`); Go callers can also compose `gateway.ApplyAsyncConflictPolicyDDL`, `crdt`, and `asyncmm.PeerReplicationShipper` directly.

## Fail-Closed Guardrails and Conflict Policy DDL

Asynchronous multi-master replication converges primary-key CRDT and LWW state across regions, but it cannot enforce global relational invariants across concurrent offline writes. To enforce fail-closed guardrails, callers must construct or extract `*gateway.TableSchemaConstraints` (for example, via `gateway.ExtractTableConstraintsFromCreateSQL` on `CREATE TABLE` DDL, plus manually adding any standalone `CREATE UNIQUE INDEX` definitions since the extractor returns empty when no `CREATE TABLE` body is present) and pass it to `gateway.ApplyAsyncConflictPolicyDDL` or `gateway.ApplyCollectionConflictPolicy`. Passing a `nil` schema skips guardrail validation and persists the policy directly. When a schema is supplied, both functions fail closed with `gateway.ErrConflictPolicyGuardrail` if the target table declares any:

- `FOREIGN KEY` or `REFERENCES` constraint
- Secondary `UNIQUE` constraint or unique secondary index
- `CHECK` constraint

Operators must either remove those constraints or append `FORCE` (or `WITH FORCE`) explicitly to acknowledge eventual-convergence semantics.

### Supported SQL conflict policy DDL

The statements below are parsed by `gateway.ParseAsyncConflictPolicyDDL`, and the `CREATE TABLE` example illustrates the constraint types detected by `gateway.ExtractTableConstraintsFromCreateSQL`:

```sql
ALTER TABLE session_cache SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW);
ALTER TABLE user_profiles SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_FIELD);
ALTER TABLE shopping_carts SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (CRDT);
ALTER TABLE legacy_notes SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_FIELD) FORCE;

CREATE TABLE payments_audit (id TEXT PRIMARY KEY, user_id TEXT REFERENCES users(id), email TEXT UNIQUE, amount INT CHECK (amount >= 0));
```

MongoDB and NativeWire collections configure the same per-collection policies via `gateway.ApplyCollectionConflictPolicy(ctx, store, gateway.CollectionConflictPolicyOptions{...})`.

## Convergent Data Types (`crdt` and `asyncmm`)

Every CRDT merge function forms a join-semilattice (associative, commutative, and idempotent), guaranteeing that all regions reach bit-identical state regardless of message delivery order, duplication, or partition heal timing. Total ordering on timestamps uses `crdt.OriginStamp{Timestamp: hlc.Timestamp, RegionID: string, NodeID: uint64}` so ties never diverge across regions.

| Policy / type | Go type | Merge behavior | Tombstone & compaction rule |
|---|---|---|---|
| `LWW_ROW` | `crdt.WholeRowLWW` | Highest `OriginStamp` wins the whole row (ties break `Deleted > live`, then payload bytes) | `CompactWholeRow` prunes row tombstones older than `safeGlobalHLC` |
| `LWW_FIELD` | `crdt.FieldLWWEnvelope` | Independent per-field `OriginStamp` merge; concurrent edits to different fields both survive (`RowAliveStamp` vs. `RowDeleteStamp` tracks row liveness) | Field and row tombstones compact only below `safeGlobalHLC` |
| `CRDT` (counters) | `crdt.PNCounter` | Per-`(RegionID, NodeID)` monotonic `Pos` and `Neg` accumulators merged via element-wise `max`; net value is `sum(Pos) - sum(Neg)` | Saturating `uint64` arithmetic; no tombstones required |
| `CRDT` (sets) | `crdt.ORSet` | Add-Wins Observed-Remove Set tagging each addition with a unique `OriginStamp` | `CompactMetadata` prunes `Removed` tombstones only when both `RemovedAt` and `Tag.Timestamp` are older than `safeGlobalHLC` |
| `CRDT` (composite) | `asyncmm.CompositeCRDT` | Combines `FieldLWWEnvelope` with named `PNCounter` and `ORSet` columns on one key | Canonical binary encoding (`EncodeCompositeCRDT`) |

For hot merge loops, `crdt.MergeScratch` provides double-buffered scratch banks (`MergeFieldLWW`, `MergePNCounter`, `MergeORSet`) to reduce heap allocations during high-rate anti-entropy and remote batch ingestion.

## Loop-Free Cross-Region Shipping (`asyncmm.PeerReplicationShipper`)

Each participating region commits writes locally with zero WAN round-trips (`ApplyLocalWrite`), then ships local-origin mutations asynchronously to peer regions over `ClassBulk` WAN transport (see [Multi-region topologies, WAN transport, and DR](multi-region-topologies-and-dr.md)):

1. **Zero-WAN local commit:** Callers encode each CRDT payload with its `crdt.OriginStamp` before calling `ApplyLocalWrite`. `ApplyLocalWrite` stamps the outbound mutation envelope (`OriginRegion`, `OriginNodeID`, `HLC`) and updates the shipper's in-memory state and WAL (`0` WAN hops); supplying a `CommitHook` is optional in the API but required if the application wants durable local storage persistence alongside the shipper.
2. **Loop-free origin filtering:** `PeerReplicationShipper` only ships mutations whose `OriginRegion == LocalRegion`. When a peer receives a `ReplicationBatch` via `ApplyRemoteMergeBatch`, it merges each mutation idempotently via `asyncmm.MergeEncoded`, commits locally with `IsRemote: true` and the original `OriginRegion`, and never re-broadcasts it. This prevents replication echoes in 3+ region full-mesh topologies.
3. **Paced batching and lag telemetry:** Outbound batches respect `MaxBatchMutations` (default `64`), `MaxBatchBytes` (default `256 KiB`), `ShipInterval` (default `10 ms`), and an optional `tcp.BulkPacer` so asynchronous cross-region shipping backs off automatically when foreground `ClassControl` WAN RTT rises. `LagStats()` reports per-peer `LastAckedSeq`, `PendingMutations`, `ReplicationLagMs`, `LastDeliveryLagMs`, `SendErrors`, and `WALGapDetected`.

## 256-Bucket SipHash Range Merkle Anti-Entropy (`asyncmm.RangeMerkleTree`)

If a network partition outlasts a region's local WAL retention window (`PruneLocalWAL` / `TruncateAllLocalWAL`), `PeerReplicationShipper` flags `WALGapDetected = true` in `LagStats()`. Because the shipper's background loop calls only `ShipOnce` and does not invoke `DiffAndRepairBuckets` automatically, applications must schedule or trigger `asyncmm.DiffAndRepairBuckets` explicitly to heal diverged buckets without streaming full table dumps:

- **O(1) incremental 3-level tree:** `RangeMerkleTree` maps each key via SipHash-2-4-128 (`BucketForKey`) into `256` leaf buckets rolled up into `16` branches (`BucketsPerBranch = 16`) and `1` 128-bit `Root` digest. Each bucket maintains an order-independent 128-bit modular sum over `(key, canonical CRDT bytes)`, so `Insert` and `Update` recompute only `1` branch and the root in `O(1)` time.
- **Targeted bucket repair (`DiffAndRepairBuckets`):** Peers exchange compact `MerkleDigest` snapshots (`Root -> 16 Branches -> 256 Buckets`). When roots match, zero key bytes cross the WAN. When buckets diverge, only keys inside the mismatched leaf buckets are exchanged (paced through `BulkPacer`) and merged idempotently via `ApplyMerkleRepairEntries`.

## Running Standalone Async Active-Active CRDTs (`treedb-node`)

Leave `-async-crdt-region` unset (the default) to keep async CRDTs disabled (`501 Not Implemented` on `/v1/async-crdt/*`, zero background goroutines). To enable opt-in eventual active-active replication between two regional nodes over HTTP (inheriting cluster mTLS 1.3 with `RoleNode` authorization on `/v1/async-crdt/replicate` and `/v1/async-crdt/merkle`):

```sh
treedb-node -mode=selfhosted -node-id=1 -partition=p0 -role=primary \
  -locality="region=us-east,zone=us-east-1a" \
  -clock-source=ntp -clock-max-offset=250ms \
  -data-dir=/var/lib/treedb/us-east -http-addr=0.0.0.0:8081 \
  -tls-cert=/etc/treedb/certs/node-1.crt \
  -tls-key=/etc/treedb/certs/node-1.key \
  -tls-ca=/etc/treedb/certs/ca.crt \
  -tls-require-client-cert \
  -async-crdt-region=us-east -async-crdt-table=profiles \
  -async-crdt-policy=LWW_FIELD \
  -async-crdt-peers="eu-west=https://10.0.2.10:8081" \
  -async-crdt-repair-interval=30s
```

Write CRDT updates locally (`POST /v1/async-crdt/write`, zero WAN hops) and monitor convergence (`GET /v1/async-crdt/stats`):

<!-- schema: node.AsyncCRDTWriteRequest -->
```json
{
  "key": "user/42",
  "fields": {
    "name": "Alice",
    "tier": "pro"
  }
}
```

## Monitoring Replication Lag, WAL Gaps, and Anti-Entropy Telemetry

`PeerReplicationShipper.LagStats()` returns a `ReplicationLagStats` snapshot containing per-peer `PeerLagStats` counters for alerting and automated repair:

| Telemetry field | Meaning | Operator action |
|---|---|---|
| `LocalHeadSeq` / `WALFirstSeq` | Highest locally committed sequence vs. oldest retained WAL sequence | Size local WAL pruning (`PruneLocalWAL`) above worst-case planned partition duration |
| `LastAckedSeq` / `PendingMutations` | Highest sequence acknowledged by a peer region and current outbound backlog | Alert if `PendingMutations` grows monotonically across multiple ship intervals |
| `ReplicationLagMs` / `LastDeliveryLagMs` | Age of oldest unshipped mutation and end-to-end delivery latency of the latest ack | Inspect WAN RTT and `tcp.BulkPacer.Stats()` (`CongestionEvents`, `EffectiveBytesPerSec`) |
| `WALGapDetected` / `WALGapsTotal` | Peer's `LastAckedSeq` fell behind `WALFirstSeq` after local WAL pruning | Trigger `asyncmm.DiffAndRepairBuckets` against the lagging peer to heal diverged buckets |
| `SendErrors` | Failed `PeerTransport.SendBatch` attempts | Check inter-region network reachability, TLS certificates, and peer health |

## Operational Checklist for Choosing Async Active-Active

Use `ASYNC ACTIVE_ACTIVE` only for tables where local write availability and sub-millisecond regional latency outweigh cross-key serializable invariants:

- Keep financial balances, `qty=1` inventory reservations, and unique-email registration tables on synchronous ACID (`SERIALIZABLE` or `SNAPSHOT`, paired with `SURVIVE ZONE` + S3/R2 DR or `SURVIVE REGION` `2+2+1`).
- Monitor `PeerReplicationShipper.LagStats()` (`ReplicationLagMs`, `PendingMutations`, `WALGapDetected`, `SendErrors`) and schedule periodic `DiffAndRepairBuckets` runs as a background safety net alongside WAL-gap repair.
- Never advance `safeGlobalHLC` for `CompactWholeRow` or `ORSet.CompactMetadata` past the minimum acknowledged HLC across all active peer regions; premature tombstone compaction allows resurrected deletes after a long partition heals.

## Measured Async Active-Active and CRDT Performance

All measurements below ran on single-host bare-metal Linux (`AMD Ryzen 7 9700X`, `8c/16t`, `29 GiB` RAM, `Samsung SSD 990 EVO 2TB` NVMe; `go1.26.0`, `CGO_ENABLED=0`, 5-run medians) across three simulated regions (`us-east`, `eu-central`, `ap-northeast`) separated by an emulated `150 ms` WAN RTT.

**Consistency-model scope:** Asynchronous active-active replication (`ASYNC ACTIVE_ACTIVE`) provides eventual CRDT convergence with zero cross-region write coordination; it is not linearizable ACID or Serializable Snapshot Isolation (`SSI`). Same-key write results below are shown side by side with a live 3-region `150 ms`-RTT synchronous `SSI` Raft quorum comparator so eventual CRDT latencies are never conflated with synchronous ACID transactions.

### Side-by-side same-key write latency and durability (`150 ms` emulated WAN RTT, 5-run median)

Each region issued `2,000` concurrent same-key updates (`LWW_FIELD` + `PN-Counter` + `OR-Set`) while shipping asynchronously over `ClassBulk`:

| Consistency & durability mode | Guarantee | WAN hops | Same-key p50 / p99 (ms) | Per-region write ops/s | Convergence & invariant audit |
|---|---|---:|---|---:|---|
| Synchronous `SSI` 3-region Raft quorum (comparator) | Linearizable ACID / `SSI` | `1` WAN RTT | `155.89 / 157.81` (`fsync=false`); `154.17 / 154.86` (`fsync=true`) | `~6.4` (single-key serialized) | Zero write skew; minority partition rejects writes (CP) |
| Async CRDT (`ProfileCommandWALRelaxed`, `fsync=false`) | Eventual CRDT (AP) | `0` | `0.026 / 0.124–0.160` (`987.8×` lower p99 vs. `SSI`) | `32,668–33,180` | `100%` bit-identical SHA-256 across 3 regions; `3,000/3,000` `PN-Counter` clicks conserved; `0` echo loops |
| Async CRDT (`ProfileCommandWALDurable`, `fsync=true`, `3` regions sharing `1` NVMe) | Eventual CRDT (AP) | `0` | `1.257–1.260 / 3.415–3.646` (`42.5×` lower p99 vs. `SSI`) | `725–726` | `100%` bit-identical SHA-256 across 3 regions (snapshots & on-disk DB); `3,000/3,000` clicks conserved; `0` echo loops |

### Inbound CRDT merge throughput, split-brain soak, and Range Merkle repair (5-run median)

| Workload & scale | Durability / injection | Measured throughput or latency | Integrity & profiling receipt |
|---|---|---|---|
| Inbound CRDT batch merge (`250,000` mixed mutations: `50% LWW_FIELD`, `25% PN-Counter`, `25% OR-Set`, `32,768` keys, `512`/batch) | `ProfileCommandWALRelaxed` (`fsync=false`) | `478,126.0 merged mutations/s` (`522.87 ms`, batch `1.141 / 2.530 ms` p50/p99) | `217,734` conflicts merged, `0` outbound WAL echoes, `100%` on-disk TreeDB SHA-256 parity |
| Inbound CRDT batch merge (`250,000` mixed mutations, `512`/batch) | `ProfileCommandWALDurable` (`fsync=true`, `wb.WriteSync()`) | `69,939.4 merged mutations/s` (`3,574.52 ms`, batch `10.281 / 14.429 ms` p50/p99) | `217,734` conflicts merged, `0` outbound WAL echoes, `100%` on-disk TreeDB SHA-256 parity |
| Multi-seed split-brain soak (`1,000` seeds × `3` regions, `84,000` ops) | `6,000` WAL gaps (`TruncateAllLocalWAL`), `3,495` reordered batches, `7,554` duplicates | `1,000/1,000` (`100%`) converged in `124.2–125.1 ms` | `0` diverged seeds, `0` echo loops, exact `PN-Counter` conservation |
| 256-bucket SipHash-2-4-128 Range Merkle (`250,000` `LWW_FIELD` keys) | In-sync diff; sparse `64`-op (`8/256` buckets); heavy `100,000`-mutation WAL-truncated heal (`83.25 MiB` exchanged) | In-sync `0.023–0.024 ms`; sparse `39.1 ms` (`96.84%` bandwidth savings: `2,370.19 KiB` vs. `73.22 MiB`); heavy `552.1–559.2 ms` (`178,831.7–181,135.9 repaired keys/s`) | `BitIdentical=true`, `IncrementalMatchesFull=true`; `0.74 ms` mutex delay inside `asyncmm` (`82.16 ms` total runtime mutex wait) |

**Single-NVMe and allocation notes:** Under `fsync=true`, all three simulated regions wrote synchronously to one shared consumer NVMe drive, elevating per-commit local latency (`1.26 ms` p50 / `3.65 ms` p99) compared to three physically independent regional disks. Separate heap profiling showed `MergeCompositeCRDT` and `EncodeCompositeCRDT` accounting for `74.0%` (`571.10 MB`) of allocations during same-key composite workloads; threading `crdt.MergeScratch` into composite merges is the main follow-up allocation optimization.

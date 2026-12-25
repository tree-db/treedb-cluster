# Opt-In Asynchronous Active-Active Replication and CRDTs

Synchronous multi-region consensus (`SURVIVE REGION`) guarantees zero data loss (`RPO = 0`) at the cost of one cross-region WAN round-trip per write and write unavailability during wide-area network partitions. For workloads that prioritize local sub-millisecond writes in every region and continued write availability during inter-region partitions (such as user profiles, shopping carts, feature flags, and distributed counters), `treedb-distributed` provides opt-in, per-table asynchronous active-active replication backed by Conflict-Free Replicated Data Types (CRDTs) in packages `crdt` and `asyncmm`.

> **Default consistency and API boundary:** Every table and collection defaults to synchronous ACID (`SERIALIZABLE` or `SNAPSHOT`) replication (`gateway.IsAsyncActiveActive` returns `false`). Asynchronous active-active replication is opt-in per table or collection via Go library APIs (`gateway.ParseAsyncConflictPolicyDDL`, `gateway.ApplyAsyncConflictPolicyDDL`, `gateway.ApplyCollectionConflictPolicy`, `crdt`, and `asyncmm.PeerReplicationShipper`). The standalone `treedb-node` binary does not yet expose CLI flags for async active-active replication.

## Fail-Closed Guardrails and Conflict Policy DDL

Asynchronous multi-master replication converges primary-key CRDT and LWW state across regions, but it cannot enforce global relational invariants across concurrent offline writes. `gateway.ApplyAsyncConflictPolicyDDL` and `gateway.ApplyCollectionConflictPolicy` inspect schema constraints (extracted automatically from `CREATE TABLE` DDL via `gateway.ExtractTableConstraintsFromCreateSQL`) and fail closed with `gateway.ErrConflictPolicyGuardrail` if the target table declares any:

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

1. **Zero-WAN local commit:** `ApplyLocalWrite` stamps the mutation with `(LocalRegion, LocalNodeID, HLC)` and commits it through the region's local `CommitHook` (`0` WAN hops).
2. **Loop-free origin filtering:** `PeerReplicationShipper` only ships mutations whose `OriginRegion == LocalRegion`. When a peer receives a `ReplicationBatch` via `ApplyRemoteMergeBatch`, it merges each mutation idempotently via `asyncmm.MergeEncoded`, commits locally with `IsRemote: true` and the original `OriginRegion`, and never re-broadcasts it. This prevents replication echoes in 3+ region full-mesh topologies.
3. **Paced batching and lag telemetry:** Outbound batches respect `MaxBatchMutations` (default `64`), `MaxBatchBytes` (default `256 KiB`), `ShipInterval` (default `10 ms`), and an optional `tcp.BulkPacer` so asynchronous cross-region shipping backs off automatically when foreground `ClassControl` WAN RTT rises. `LagStats()` reports per-peer `LastAckedSeq`, `PendingMutations`, `ReplicationLagMs`, `LastDeliveryLagMs`, `SendErrors`, and `WALGapDetected`.

## 256-Bucket SipHash Range Merkle Anti-Entropy (`asyncmm.RangeMerkleTree`)

If a network partition outlasts a region's local WAL retention window (`PruneLocalWAL` / `TruncateAllLocalWAL`), `LagStats()` flags `WALGapDetected = true` and regions heal divergence automatically without streaming full table dumps:

- **O(1) incremental 3-level tree:** `RangeMerkleTree` maps each key via SipHash-2-4-128 (`BucketForKey`) into `256` leaf buckets rolled up into `16` branches (`BucketsPerBranch = 16`) and `1` 128-bit `Root` digest. Each bucket maintains an order-independent 128-bit modular sum over `(key, canonical CRDT bytes)`, so `Insert` and `Update` recompute only `1` branch and the root in `O(1)` time.
- **Targeted bucket repair (`DiffAndRepairBuckets`):** Peers exchange compact `MerkleDigest` snapshots (`Root -> 16 Branches -> 256 Buckets`). When roots match, zero key bytes cross the WAN. When buckets diverge, only keys inside the mismatched leaf buckets are exchanged (paced through `BulkPacer`) and merged idempotently via `ApplyMerkleRepairEntries`.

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

<!-- M6_BENCH_PLACEHOLDER -->

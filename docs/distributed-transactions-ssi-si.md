# Distributed ACID Transactions (`SSI` and `SI`)

Single-range Raft replication serializes writes within one key range, but real applications transfer funds across wallets, reserve inventory while crediting sellers, and query point-in-time snapshots across shards. `treedb-distributed` implements multi-range ACID transactions in pure Go (`CGO_ENABLED=0`) over standard NTP clocks using Hybrid Logical Clocks (`hlc`), provisional MVCC write intents (`txn.IntentStore`), 1-RTT Parallel Commit (`txn.TxnCoordinator`), and dual isolation levels: Serializable Snapshot Isolation (`SERIALIZABLE` / `SSI`, default) and opt-in Snapshot Isolation (`SNAPSHOT` / `SI`).

> **Standalone binaries vs. embedded Go library:** Standalone `treedb-node` exposes `-locality`, `-clock-source` (`ntp`, `auto`, `clockbound`, or `ptp`), and `-clock-max-offset` on the CLI, runs peer `/healthz` `OffsetMonitor` self-fencing, and serves single-partition Raft replication on its `-pg-addr`, `-mongo-addr`, and `-native-addr` listeners. Multi-range distributed transactions (`txn.TxnCoordinator`, `gateway.NewDistributedPGServer`, `gateway.NewMongoMultiShardTxnAdapter`, and `gateway.NewNativeTxnHandler`) remain composable Go library packages for building sharded servers and embedded gateways.

## Hybrid Logical Clocks and Optional Hardware Clock Sources

Every transaction timestamp is an `hlc.Timestamp` pairing physical Unix nanoseconds (`WallTime`) with a causal tie-breaker (`Logical`). `hlc.Clock` quantizes `WallTime` to `100 ns` ticks with an 8-bit logical counter (`0..255`), projecting each timestamp into a non-zero, order-preserving 64-bit integer (`ToMVCCUint64`) for `treedb.dev/engine/mvcc.Store` using lock-free atomic CAS operations.

- **Default standard NTP (`hlc.ClockSourceNTP`):** Reads the OS wall clock (`time.Now`) with a default `MaxOffset` uncertainty bound of `250 ms` (`hlc.DefaultMaxOffset`). No kernel modules or specialized hardware are required.
- **Peer clock-offset self-fencing (`hlc.OffsetMonitor`):** Aggregates RTT-compensated clock offsets exchanged on cluster heartbeats. Once over half of at least `2` peers reports local drift beyond `80%` of `MaxOffset` (`200 ms` at the default `250 ms` offset), the monitor latches `hlc.ErrSelfFenced` and invokes `OnSelfFence` so a drifting node can stop serving before external consistency breaks. Isolated rogue peers are ignored by the majority-median check. `TxnCoordinator` does not instantiate or poll `OffsetMonitor` automatically; the host application must call `RecordPeerSample`, invoke `CheckHealthy`, and stop serving when fenced.
- **Optional low-uncertainty hardware sources (`hlc.OpenClockSource`):** Go callers can select a clock provider via `hlc.ParseClockSourceMode` (`ntp`, `auto`, `clockbound`, or `ptp`) and `hlc.OpenClockSource(hlc.SelectClockSourceConfig{...})`:
  - `clockbound` reads the pure-Go Linux shared-memory seqlock published by the AWS ClockBound v2 daemon (`/var/run/clockbound/shm0`) and falls back to `FallbackMaxOffset` whenever status degrades (`FREE_RUNNING`, `UNKNOWN`, `DISRUPTED`, or expired window).
  - `ptp` polls Linux `adjtimex` (`timex.Maxerror` by default, or `Esterror` when configured) every `100 ms` for `linuxptp` (`phc2sys`) or hardware-timestamped `chrony` setups.
  - `auto` prefers AWS ClockBound when present, then synchronized Linux `adjtimex`/PTP, and falls back to standard NTP.

## Transaction Lifecycle and 1-RTT Parallel Commit

Traditional two-phase commit (2PC) pays two sequential consensus round-trips across shards before acknowledging a client: one to prepare participants and a second to write the commit decision. `txn.TxnCoordinator` collapses multi-shard commits into a single consensus round-trip using a co-located `TxnRecord` (`\x00sys/txn/<escapedAnchorKey>\x00\x00<TxnID>`, where `0x00` bytes inside `anchorKey` are escaped as `0x00 0x01`) and provisional `WriteIntent` entries (`\x00sys/intent/<Key>`):

1. **Single-range 1-phase fast path (`CommitSingleRange`):** When every write in a transaction routes to a single range, the coordinator skips `TxnRecord` creation and intent staging altogether and commits directly to MVCC storage in one round-trip with zero background cleanup.
2. **Multi-range 1-RTT Parallel Commit (`STAGING`):** When writes span two or more ranges, the coordinator dispatches participant `StageIntentBatch` RPCs in parallel with writing the anchor range's `TxnRecord` in state `STAGING` (recording the full list of participant keys). Once every participant confirms its intent and the anchor confirms `STAGING` in that single parallel round-trip, the transaction is logically committed and returns immediately to the client.
3. **Bounded asynchronous intent resolution:** A fixed worker pool (`txn.MaxAsyncResolveWorkers = 16`, queue `DefaultAsyncResolveQueueSize = 1024`) promotes the anchor from `STAGING` to `COMMITTED` and resolves intents into final MVCC versions off the client critical path. If the queue saturates, readers resolve intents on demand via `RecoverStagingTxn`.
4. **Crash recovery (`STAGING` vs. `PENDING`) and `PreventIntentGuard`:** Any reader encountering an intent whose anchor `TxnRecord` is in state `STAGING` invokes `RecoverStagingTxn` immediately (without waiting for the heartbeat TTL) and probes every participant via `ProbeOrPreventIntent`. If all participant intents exist or are already resolved, the transaction rolls forward to `COMMITTED`; if any intent is absent, the participant writes a durable `PreventIntentGuard` tombstone (`\x00sys/prevent/<TxnID><Key>`) before the anchor transitions to `ABORTED`, preventing a delayed network packet from staging a late intent after abort. By contrast, `DefaultTxnHeartbeatTTL = 5s` governs expiry for `PENDING` or missing-anchor transactions inside `PushTxnRecord` when an active coordinator crashes before entering `STAGING`.

## Conflict Resolution, Latches, and Deadlock Prevention

Each shard's `txn.IntentStore` coordinates concurrent access without holding latches across network RPCs or conflict-resolution waits (durable group-commit callers may retain a latch while waiting for the active flush leader's shared disk sync):

- **256-stripe `LatchManager` and baton-handoff durable group commit (`IntentStore.GroupCommitStats`):** Point operations acquire stack-allocated `LatchGuard` values over 256 cache-line-isolated stripes ordered `stripe[0] < ... < stripe[255] < spanMu`. Range scans register in a separate span table checked only when active scans exist. Under `Durable: true`, `IntentStore` coalesces concurrent raw KV batches into single `WriteSync()` waves and concurrent MVCC commits into `mvcc.CommitGroupAt` waves via baton-handoff flat combining (zero extra goroutines, zero `c=1` sleep, and defensive `(key, ts)` collision splitting).
- **Cycle-free Wound-Wait (`ShouldWound` + `IntentWaitQueue`):** Conflicting writers compare `(Priority, TxnID)` under a total order. Higher-priority transactions wound lower-priority holders (`ErrTxnWounded`), while lower-priority transactions register a `WaitHandle` in `IntentWaitQueue`, release all latches, and sleep on a channel until the blocker commits or aborts.
- **Read timestamp cache (`ReadTSCache`):** Each shard tracks recent point and span reader timestamps in a bounded cache (`4,096` points, `256` spans, folding older entries into a monotonic low-water mark). If a writer attempts to commit beneath a prior reader's timestamp, the shard returns `CommitTSBumpedError{MinCommitTS}` so the coordinator bumps `CommitTS` and validates read spans before committing.

## Choosing Between `SERIALIZABLE` (`SSI`) and `SNAPSHOT` (`SI`)

`TxnCoordinator` defaults to `IsolationSerializable` (`SSI`) and supports opt-in `IsolationSnapshot` (`SI`) per transaction. For each `SSI` transaction, the HLC uncertainty upper bound is `MaxTS = ReadTS + MaxOffset`:

| Property | `SERIALIZABLE` (`SSI`, default) | `SNAPSHOT` (`SI`, opt-in) |
|---|---|---|
| SQL syntax (`pgwire`) | `BEGIN ISOLATION LEVEL SERIALIZABLE` | `BEGIN ISOLATION LEVEL REPEATABLE READ` |
| Lost updates & write-write conflicts | Prevented (intents + MVCC conflict checks) | Prevented (intents + MVCC conflict checks) |
| Write skew (`G2` / disjoint read-write cycles) | Prevented via `ReadTSCache` + `RefreshReadSpans` | Permitted on disjoint keys |
| HLC uncertainty reads (`(ReadTS, MaxTS]`, `MaxTS = ReadTS + MaxOffset`) | Triggers `UncertaintyBumpError` + read refresh | Reads directly at fixed `ReadTS` (`0` refresh RPCs) |
| Best workload fit | Ledgers, `qty=1` inventory, invariant-checked transfers | Read-heavy multi-shard OLTP (such as 8 reads and 2 writes per transaction) tolerating SI |

Use `SERIALIZABLE` whenever cross-key invariants must hold (for example, keeping at least one doctor on call or ensuring a `qty=1` item cannot double-sell). Opt into `REPEATABLE READ` (`SI`) for read-heavy multi-shard transactions where write skew across disjoint keys is acceptable and eliminating `RefreshReadSpans` RPCs improves throughput.

## Multi-Protocol SQL, MongoDB, and NativeWire Usage

### Distributed SQL (`gateway.NewDistributedPGServer`)

`gateway.NewDistributedPGServer(coord)` mounts a PostgreSQL v3 (`pgwire`) server backed by `TxnCoordinator`. Retryable conflicts (`txn.IsRetryableConflict`) map automatically to PostgreSQL `SQLSTATE 40001` (`serialization_failure`). The statements below execute against `NewDistributedPGServer`:

```sql
CREATE TABLE doctors (id TEXT PRIMARY KEY, status TEXT);
CREATE TABLE inventory (id TEXT PRIMARY KEY, qty INT);
INSERT INTO doctors (id, status) VALUES ('doc_a', 'on_call');
INSERT INTO doctors (id, status) VALUES ('doc_b', 'on_call');
INSERT INTO inventory (id, qty) VALUES ('sku1', 1);

BEGIN ISOLATION LEVEL SERIALIZABLE;
SELECT id, status FROM doctors WHERE id = 'doc_a' FOR UPDATE;
UPDATE doctors SET status = 'off_call' WHERE id = 'doc_a';
COMMIT;

BEGIN ISOLATION LEVEL REPEATABLE READ;
SELECT id, qty FROM inventory WHERE id = 'sku1';
UPDATE inventory SET qty = 0 WHERE id = 'sku1';
COMMIT;

-- Capture a timestamp after INSERT and before UPDATE to read 'on_call';
-- the literal below illustrates accepted RFC3339 syntax.
SELECT id, status FROM doctors WHERE id = 'doc_a' AS OF SYSTEM TIME '2026-12-25T10:00:00Z';
```

`AS OF SYSTEM TIME` accepts either an RFC3339 timestamp string or positive Unix nanoseconds and executes a read-only snapshot transaction (`BeginReadOnlyAt`) without acquiring write intents. Pass a timestamp captured after the `INSERT` and before the `UPDATE` (such as `clk.Now().WallTime`) so the historical read returns the pre-update `'on_call'` row rather than an empty pre-insert snapshot.

### Multi-protocol gateway adapters and conflict mapping

All three wire protocols share the same `txn.TxnCoordinator` engine and map retryable transaction conflicts to each protocol's standard retry signal:

| Protocol / Go entry point | Default isolation | Read-modify-write / SSI verification | Retryable conflict error |
|---|---|---|---|
| PostgreSQL v3 (`gateway.NewDistributedPGServer`) | `SERIALIZABLE` (`REPEATABLE READ` via `BEGIN`) | `SELECT ... FOR UPDATE`, `ReadTSCache`, `AS OF SYSTEM TIME` | `SQLSTATE 40001` (`serialization_failure`) |
| MongoDB wire (`gateway.NewMongoMultiShardTxnAdapter`) | `SERIALIZABLE` (`SetIsolation` for `SNAPSHOT`) | `lsid` / `txnNumber` sessions, OCC `HasExpectedPrev` checks | `TransientTransactionError` (`collections.ErrTxnConflict`) |
| TreeDB NativeWire (`gateway.NewNativeTxnHandler`) | `SERIALIZABLE` (configurable per `ExecuteBatch`) | Wire `BeginTxn`/`CommitTxn` with `ClusterTxnWriteVerifyRead` (`TrackReadSet`), or direct Go `ExecuteBatch` | Wire provider: `collections.ErrTxnConflict`; direct `ExecuteBatch`: `txn.IsRetryableConflict` |

Applications must wrap transactional work in a bounded retry loop whenever `txn.IsRetryableConflict(err)` is true. In Go, `coord.RunInTxn(ctx, txn.IsolationSerializable, fn)` retries retryable conflicts automatically (up to `16` attempts). On `pgwire`, retry the full transaction block on `SQLSTATE 40001`; on `mongo_gateway`, retry on `TransientTransactionError`; on `nativewire`, retry on `collections.ErrTxnConflict` when using the wire transaction provider or on `txn.IsRetryableConflict(err)` when calling `ExecuteBatch` directly. Note that `ErrRangeSplit` signals a mid-flight split on a target shard and requires re-routing keys before retrying, while `ErrIntentPrevented` indicates recovery already aborted a `STAGING` transaction.

## Measured Distributed Transaction Performance

All measurements below ran on single-host bare-metal Linux (`AMD Ryzen 7 9700X`, `8c/16t`, `29 GiB` RAM, `Samsung SSD 990 EVO 2TB` NVMe; `go1.26.0`, `CGO_ENABLED=0`).

### 1-RTT Parallel Commit latency (`40.0 ms` synthetic RTT, `fsync=true`, 3-run median)

Inter-shard consensus latency (`40.0 ms` synthetic RTT) was injected between `3` live `treedb.DB` + `mvcc.Store` + `txn.IntentStore` shards at `16` concurrent clients. The sequential 2-RTT 2PC comparator runs a first round-trip of parallel `StageIntentBatch` RPCs followed by a second synchronous round-trip to `FinalizeStagingRecord`.

| Commit path (`fsync=true`, `40.0 ms` RTT) | Samples | p50 (ms) | p99 (ms) | Ratio vs. 1-shard | Coordinator counters |
|---|---:|---:|---:|---:|---|
| 1-shard 1-phase fast path (`CommitSingleRange`) | `128` | `42.69` | `44.96` | `1.000×` | `SingleRangeFastPath = 128` |
| 3-shard 1-RTT Parallel Commit (`STAGING`) | `128` | `42.94` | `46.51` | `1.006×` | `ParallelCommits = 128`, `AsyncResolved = 128` |
| 3-shard sequential 2-RTT 2PC comparator | `64` | `85.36` | `100.57` | `1.999×` | Sequential 2PC baseline (`0` errors) |

Post-run integrity checks verified all `384/384` committed keys (`128` 3-shard transactions × `3` keys each) across shards alongside end-to-end `pgwire` and `nativewire` multi-shard smoke checks with `0` errors.

### Contended `qty=1` flash-sale conservation and Jepsen `Elle` verification

Each `SERIALIZABLE` purchase spanned `3` shards (`inv/sku-*`, `wallet/{a,b}/u-*`, `seller/s-*`) across a `4`-shard cluster, with transactional restocks (`0 -> 1`) on depleted SKUs. In the table below, `Attempted txns` counts total client checkout/restock attempts, `ops/s` reports completed transactions per second, `out-of-stock` counts valid reads observing `qty == 0`, `conflict aborts` counts retried serialization or wound attempts (`0` fatal or terminal errors), and `0 balance leaks` verifies exact buyer-wallet plus seller-revenue conservation with zero orphaned intents. Concurrent Jepsen `Elle` (`rw-register` + `list-append`) histories ran under `8` nemesis start/stop events across `4` fault actions (`2` live mid-flight range splits, `+40 ms` HLC clock skew, and transient shard faults / leader transfers).

| Scale & durability | Attempted txns | Throughput (p50 / p99 ms) | Outcomes (sold / restocked / out-of-stock / conflict aborts) | Integrity & Jepsen `Elle` audit |
|---|---:|---|---|---|
| `64` clients, `fsync=false` (`16` SKUs, `256` wallets) | `100,000` | `70,081.6 ops/s` (`0.09 / 1.91`) | `26,971` sold, `26,960` restocked, `37,005` out-of-stock, `43,133` conflict aborts | `0` double-sells, `0` balance leaks, `0` deadlocks; `Elle`: `861` committed, `8` nemesis events, `2` splits, `0` anomalies (`3,910`-line Elle history) |
| `32` clients, `fsync=true` NVMe (`12` SKUs, `128` wallets, post-group-commit `@9940d458`) | `10,000` | `817.2 ops/s` (`8.67 / 67.62`) | `2,906` sold, `2,897` restocked, `4,229` out-of-stock, `3,773` conflict aborts | `0` double-sells, `0` balance leaks, `0` deadlocks; `Elle`: `357` committed, `8` nemesis events, `2` splits, `0` anomalies (`+65.5%` ops/s and `-60.5%` p99 vs. pre-group-commit `493.9 ops/s`, `171.29 ms` p99) |

Across the `100,000`-transaction contended run (`83.70 s` cumulative mutex delay across `64` workers), `IntentWaitQueue` contributed less than `0.5%` of total mutex wait (`4.67 ms` in `FinalizeStagingTxnRecord` and `0.69 ms` in `PushTxnRecord`), confirming no retry-storm lock bottleneck.

### `SI` vs. `SSI` read-heavy multi-shard throughput (8 reads + 2 writes across 4 shards, 3-run median)

Matched `8` reads (`2` per shard across `48` keys/shard) and `2` writes across `2` shards at `2.0 ms` injected intra-AZ RPC RTT (`32` concurrent clients, `6 s` per isolation mode) with `8` concurrent background point readers per shard advancing `ReadTSCache`:

| Durability regime | `SSI` ops/s (p50 / p99 ms) | `SI` ops/s (p50 / p99 ms) | `SI / SSI` speedup | `SSI / SI` refresh RPCs | `SSI / SI` aborts |
|---|---|---|---:|---|---|
| WAL-buffered (`fsync=false`) | `621.7` (`29.48 / 41.07`) | `1,398.9` (`22.41 / 25.20`) | `2.25×` | `50,999 / 0` | `2,876 / 35` |
| Unbatched `IntentStore` `fdatasync` (`fsync=true`) | `795.8` (`36.58 / 63.73`) | `838.8` (`35.91 / 64.85`) | `1.05×` | `8,583 / 0` | `237 / 72` |

Under `fsync=false`, committed `SSI` throughput (`621.7 ops/s`) was lower than the pre-group-commit unbatched `fsync=true` run (`795.8 ops/s`) because unthrottled buffered writes advanced `ReadTSCache` much faster, driving nearly `6×` more `RefreshReadSpans` RPCs (`50,999` vs. `8,583`) and `12×` more `SSI` conflict aborts (`2,876` vs. `237`).

**Durable `fsync=true` group commit and remaining recovery contention:** Coalescing durable `IntentStore` `WriteSync` and `mvcc.CommitGroupAt` waves cut `M4-G2` `fsync=true` p99 latency by `60.5%` (`171.29 -> 67.62 ms`) and boosted throughput `+65.5%` (`493.9 -> 817.2 ops/s`), while cutting `M4-G3` `fsync=true` total mutex delay by `3.13×` (`1,214.80 s -> 387.87 s`) and `LatchGuard` wait by `3.92×` (`1,190.68 s -> 304.00 s`). On the post-group-commit 3-run median `M4-G3` `fsync=true` run, `SI` (`662.3 ops/s`, `0` refresh RPCs) vs. `SSI` (`639.1 ops/s`, `4,776` refresh RPCs) was `1.04×` (compared with `1.05×` in the unbatched table row above; `1.27×` in the single-run `pprof` pass) because `resolveConflictWithRecoveryUnlocked` (`223.36 s`, `57.6%` cumulative mutex wait, overlapping with `LatchGuard` wait in the call graph) still invokes eager synchronous `RecoverStagingTxn` on freshly staged intents. Separately, prefer point reads (`AcquirePoint`) over broad read-write range scans (`AcquireSpan`) on hot OLTP keyspaces: switching concurrent background readers from range scans to point lookups cut `fsync=false` mutex delay by `291×` (`638.46 s -> 2.19 s`) because `LatchManager.AcquireSpan` drains all `256` point stripes while active.

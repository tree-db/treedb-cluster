# Distributed ACID Transactions (`SSI` and `SI`)

Single-range Raft replication serializes writes within one key range, but real applications transfer funds across wallets, reserve inventory while crediting sellers, and query point-in-time snapshots across shards. `treedb-distributed` implements multi-range ACID transactions in pure Go (`CGO_ENABLED=0`) over standard NTP clocks using Hybrid Logical Clocks (`hlc`), provisional MVCC write intents (`txn.IntentStore`), 1-RTT Parallel Commit (`txn.TxnCoordinator`), and dual isolation levels (`SERIALIZABLE` default, opt-in `SNAPSHOT`).

> **Standalone binaries vs. embedded Go library:** Multi-range distributed transactions (`hlc`, `txn`, `gateway.NewDistributedPGServer`, `gateway.NewMongoMultiShardTxnAdapter`, and `gateway.NewNativeTxnHandler`) are currently exposed as Go library packages for building sharded servers and embedded gateways. The standalone `treedb-node` daemon runs single-partition Raft replication on its `-pg-addr`, `-mongo-addr`, and `-native-addr` listeners and does not expose a `-clock-source` CLI flag.

## Hybrid Logical Clocks and Optional Hardware Clock Sources

Every transaction timestamp is an `hlc.Timestamp` pairing physical Unix nanoseconds (`WallTime`) with a causal tie-breaker (`Logical`). `hlc.Clock` quantizes `WallTime` to `100 ns` ticks with an 8-bit logical counter (`0..255`), projecting each timestamp into a non-zero, order-preserving 64-bit integer (`ToMVCCUint64`) for `treedb.dev/engine/mvcc.Store` using lock-free atomic CAS operations.

- **Default standard NTP (`hlc.ClockSourceNTP`):** Reads the OS wall clock (`time.Now`) with a default `MaxOffset` uncertainty bound of `250 ms` (`hlc.DefaultMaxOffset`). No kernel modules or specialized hardware are required.
- **Peer clock-offset self-fencing (`hlc.OffsetMonitor`):** Aggregates RTT-compensated clock offsets exchanged on cluster heartbeats. Once a majority of at least `2` peers reports local drift beyond `80%` of `MaxOffset` (`200 ms` at the default `250 ms` offset), the monitor latches `hlc.ErrSelfFenced` and invokes `OnSelfFence` so a drifting node stops serving before external consistency can break. Isolated rogue peers are ignored by the majority-median check.
- **Optional low-uncertainty hardware sources (`hlc.OpenClockSource`):** Go callers can select a clock provider via `hlc.ParseClockSourceMode` (`ntp`, `auto`, `clockbound`, or `ptp`) and `hlc.OpenClockSource(hlc.SelectClockSourceConfig{...})`:
  - `clockbound` reads the pure-Go Linux shared-memory seqlock published by the AWS ClockBound v2 daemon (`/var/run/clockbound/shm0`) and falls back to `FallbackMaxOffset` whenever status degrades (`FREE_RUNNING`, `UNKNOWN`, `DISRUPTED`, or expired window).
  - `ptp` polls Linux `adjtimex` (`timex.Maxerror` by default, or `Esterror` when configured) every `100 ms` for `linuxptp` (`phc2sys`) or hardware-timestamped `chrony` setups.
  - `auto` prefers AWS ClockBound when present, then synchronized Linux `adjtimex`/PTP, and falls back to standard NTP.

## Transaction Lifecycle and 1-RTT Parallel Commit

Traditional two-phase commit (2PC) pays two sequential consensus round-trips across shards before acknowledging a client: one to prepare participants and a second to write the commit decision. `txn.TxnCoordinator` collapses multi-shard commits into a single consensus round-trip using a co-located `TxnRecord` (`\x00sys/txn/<AnchorKey>\x00<TxnID>`) and provisional `WriteIntent` entries (`\x00sys/intent/<Key>`):

1. **Single-range 1-phase fast path (`CommitSingleRange`):** When every write in a transaction routes to a single range, the coordinator skips `TxnRecord` creation and intent staging altogether and commits directly to MVCC storage in one round-trip with zero background cleanup.
2. **Multi-range 1-RTT Parallel Commit (`STAGING`):** When writes span two or more ranges, the coordinator dispatches participant `StageIntentBatch` RPCs in parallel with writing the anchor range's `TxnRecord` in state `STAGING` (recording the full list of participant keys). Once every participant confirms its intent and the anchor confirms `STAGING` in that single parallel round-trip, the transaction is logically committed and returns immediately to the client.
3. **Bounded asynchronous intent resolution:** A fixed worker pool (`txn.MaxAsyncResolveWorkers = 16`, queue `DefaultAsyncResolveQueueSize = 1024`) promotes the anchor from `STAGING` to `COMMITTED` and resolves intents into final MVCC versions off the client critical path. If the queue saturates, readers resolve intents on demand via `RecoverStagingTxn`.
4. **Crash recovery and `PreventIntentGuard`:** If a coordinator crashes while a `TxnRecord` is `STAGING` (exceeding `DefaultTxnHeartbeatTTL = 5s`), any reader encountering an intent probes every participant via `ProbeOrPreventIntent`. If all participant intents exist (or are already resolved), the transaction rolls forward to `COMMITTED`. If any intent is absent, the participant writes a durable `PreventIntentGuard` tombstone (`\x00sys/prevent/<TxnID><Key>`) before the anchor transitions to `ABORTED`, so a delayed network packet can never stage a late intent after abort.

## Conflict Resolution, Latches, and Deadlock Prevention

Each shard's `txn.IntentStore` coordinates concurrent access without holding latches across network RPCs or waits:

- **256-stripe `LatchManager`:** Point operations acquire stack-allocated `LatchGuard` values over 256 cache-line-isolated stripes ordered `stripe[0] < ... < stripe[255] < spanMu`. Range scans register in a separate span table checked only when active scans exist.
- **Cycle-free Wound-Wait (`ShouldWound` + `IntentWaitQueue`):** Conflicting writers compare `(Priority, TxnID)` under a total order. Higher-priority transactions wound lower-priority holders (`ErrTxnWounded`), while lower-priority transactions register a `WaitHandle` in `IntentWaitQueue`, release all latches, and sleep on a channel until the blocker commits or aborts.
- **Read timestamp cache (`ReadTSCache`):** Each shard tracks recent point and span reader timestamps in a bounded cache (`4,096` points, `256` spans, folding older entries into a monotonic low-water mark). If a writer attempts to commit beneath a prior reader's timestamp, the shard returns `CommitTSBumpedError{MinCommitTS}` so the coordinator bumps `CommitTS` and validates read spans before committing.

## Choosing Between `SERIALIZABLE` (`SSI`) and `SNAPSHOT` (`SI`)

`TxnCoordinator` defaults to `IsolationSerializable` (`SSI`) and also supports opt-in `IsolationSnapshot` (`SI`) per transaction:

| Property | `SERIALIZABLE` (`SSI`, default) | `SNAPSHOT` (`SI`, opt-in) |
|---|---|---|
| SQL syntax (`pgwire`) | `BEGIN ISOLATION LEVEL SERIALIZABLE` | `BEGIN ISOLATION LEVEL REPEATABLE READ` |
| Lost updates & write-write conflicts | Prevented (intents + MVCC conflict checks) | Prevented (intents + MVCC conflict checks) |
| Write skew (`G2` / disjoint read-write cycles) | Prevented via `ReadTSCache` + `RefreshReadSpans` | Permitted on disjoint keys |
| HLC uncertainty reads (`(ReadTS, MaxTS]`) | Triggers `UncertaintyBumpError` + read refresh | Reads directly at fixed `ReadTS` (`0` refresh RPCs) |
| Best workload fit | Ledgers, `qty=1` inventory, invariant-checked transfers | Read-heavy multi-shard OLTP (`8R+2W`) tolerating SI |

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

SELECT id, status FROM doctors WHERE id = 'doc_a' AS OF SYSTEM TIME '2026-12-25T10:00:00Z';
```

`AS OF SYSTEM TIME` accepts either an RFC3339 timestamp string or positive Unix nanoseconds and executes a read-only snapshot transaction (`BeginReadOnlyAt`) without acquiring write intents.

### Multi-protocol gateway adapters and conflict mapping

All three wire protocols share the same `txn.TxnCoordinator` engine and map retryable transaction conflicts to each protocol's standard retry signal:

| Protocol / Go entry point | Default isolation | Read-modify-write / SSI verification | Retryable conflict error |
|---|---|---|---|
| PostgreSQL v3 (`gateway.NewDistributedPGServer`) | `SERIALIZABLE` (`REPEATABLE READ` via `BEGIN`) | `SELECT ... FOR UPDATE`, `ReadTSCache`, `AS OF SYSTEM TIME` | `SQLSTATE 40001` (`serialization_failure`) |
| MongoDB wire (`gateway.NewMongoMultiShardTxnAdapter`) | `SERIALIZABLE` (`SetIsolation` for `SNAPSHOT`) | `lsid` / `txnNumber` sessions, OCC `HasExpectedPrev` checks | `TransientTransactionError` (`collections.ErrTxnConflict`) |
| TreeDB NativeWire (`gateway.NewNativeTxnHandler`) | `SERIALIZABLE` (configurable per `ExecuteBatch`) | `BeginTxn`/`CommitTxn` with `ClusterTxnWriteVerifyRead` (`TrackReadSet`) or direct `ExecuteBatch` | `collections.ErrTxnConflict` |

Applications must wrap transactional work in a bounded retry loop whenever `txn.IsRetryableConflict(err)` is true. In Go, `coord.RunInTxn(ctx, txn.IsolationSerializable, fn)` retries retryable conflicts automatically (up to `16` attempts). On `pgwire`, retry the full transaction block on `SQLSTATE 40001`; on `mongo_gateway`, retry on `TransientTransactionError`; on `nativewire`, retry on `collections.ErrTxnConflict`. Note that `ErrRangeSplit` signals a mid-flight split on a target shard and requires re-routing keys before retrying, while `ErrIntentPrevented` indicates recovery already aborted a timed-out `STAGING` transaction.

## Measured Distributed Transaction Performance

All measurements below ran on single-host bare-metal Linux (`AMD Ryzen 7 9700X`, `8c/16t`, `29 GiB` RAM, `Samsung SSD 990 EVO 2TB` NVMe; `go1.26.0`, `CGO_ENABLED=0`).

### 1-RTT Parallel Commit latency (`40.0 ms` synthetic RTT, `fsync=true`, 3-run median)

Inter-shard consensus latency (`40.0 ms` synthetic RTT) was injected between `3` live `treedb.DB` + `mvcc.Store` + `txn.IntentStore` shards at `c=16` concurrent clients. The sequential 2-RTT 2PC comparator runs a first round-trip of parallel `StageIntentBatch` RPCs followed by a second synchronous round-trip to `FinalizeStagingRecord`.

| Commit path (`fsync=true`, `40.0 ms` RTT) | Samples | p50 (ms) | p99 (ms) | Ratio vs. 1-shard | Counters / verification |
|---|---:|---:|---:|---:|---|
| 1-shard 1-phase fast path (`CommitSingleRange`) | `128` | `42.69` | `44.96` | `1.000×` | `SingleRangeFastPath = 128` |
| 3-shard 1-RTT Parallel Commit (`STAGING`) | `128` | `42.94` | `46.51` | `1.006×` | `ParallelCommits = 128`, `AsyncResolved = 128` |
| 3-shard sequential 2-RTT 2PC comparator | `64` | `85.36` | `100.57` | `1.999×` | `384/384` keys verified; `pgwire` + `nativewire` smoke passed, `0` errors |

### Contended `qty=1` flash-sale conservation and Jepsen `Elle` verification

Each `SERIALIZABLE` purchase spanned `3` shards (`inv/sku-*`, `wallet/{a,b}/u-*`, `seller/s-*`) across a `4`-shard cluster, with transactional restocks (`0 -> 1`) on depleted SKUs and concurrent Jepsen `Elle` (`rw-register` + `list-append`) histories under `8` nemesis start/stop events across `4` fault actions (`2` live mid-flight range splits, `+40 ms` HLC clock skew, and transient shard faults / leader transfers).

| Scale & durability | Attempted txns | Throughput (p50 / p99 ms) | Sold / restocked / OOS / aborts | Conservation & deadlock audit | Jepsen `Elle` verification |
|---|---:|---|---|---|---|
| `c=64`, `fsync=false` (`16` SKUs, `256` wallets) | `100,000` | `70,081.6 ops/s` (`0.09 / 1.91`) | `26,971 / 26,960 / 37,005 / 43,133` | `0` double-sells, `0` leaks, `0` deadlocks | `861` committed, `8` nemesis events, `2` splits, `0` anomalies (`3,910`-line EDN) |
| `c=32`, `fsync=true` NVMe (`12` SKUs, `128` wallets) | `10,000` | `493.9 ops/s` (`11.69 / 171.29`) | `2,880 / 2,873 / 4,224 / 3,842` | `0` double-sells, `0` leaks, `0` deadlocks | `353` committed, `8` nemesis events, `2` splits, `0` anomalies |

Across the `100,000`-transaction contended run (`83.70 s` cumulative mutex delay across `64` workers), `IntentWaitQueue` contributed less than `0.5%` of total mutex wait (`4.67 ms` in `FinalizeStagingTxnRecord` and `0.69 ms` in `PushTxnRecord`), confirming no retry-storm lock bottleneck.

### `SI` vs. `SSI` read-heavy multi-shard throughput (`8R + 2W`, 4 shards, 3-run median)

Matched `8` reads (`2` per shard across `48` keys/shard) + `2` writes across `2` shards at `2.0 ms` injected intra-AZ RPC RTT (`c=32`, `6 s` per arm) with `8` background point-read `ReadTSCache` pushers per shard:

| Durability regime | `SSI` ops/s (p50 / p99 ms) | `SI` ops/s (p50 / p99 ms) | `SI / SSI` speedup | `SSI / SI` refresh RPCs | `SSI / SI` aborts |
|---|---|---|---:|---|---|
| WAL-buffered (`fsync=false`) | `621.7` (`29.48 / 41.07`) | `1,398.9` (`22.41 / 25.20`) | `2.25×` | `50,999 / 0` | `2,876 / 35` |
| Unbatched `IntentStore` `fdatasync` (`fsync=true`) | `795.8` (`36.58 / 63.73`) | `838.8` (`35.91 / 64.85`) | `1.05×` | `8,583 / 0` | `237 / 72` |

**Current `fsync=true` bottleneck and span-scan caveat:** Under `fsync=true`, `SI` still eliminated all `8,583` `RefreshReadSpans` RPCs, but `mutex` profiling showed `98.0%` (`1,190.68 s / 1,214.80 s`) of wait time spent on `LatchGuard` held across unbatched per-call `mvcc.CommitDurable` `fdatasync` calls. That serialization masks `SI`'s RPC savings until `IntentStore` WAL flushes are group-committed outside point latches. In addition, background point reads (`AcquirePoint`) cut `fsync=false` mutex delay by `291×` compared to full-range `Scan` pushers (`638.46 s -> 2.19 s`) because `LatchManager.AcquireSpan` drains all `256` point stripes while active.

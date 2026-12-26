# `treedb-distributed`

[![CI](https://github.com/tree-db/treedb-distributed/actions/workflows/ci.yml/badge.svg)](https://github.com/tree-db/treedb-distributed/actions/workflows/ci.yml)

`github.com/tree-db/treedb-distributed` turns embedded TreeDB instances into a replicated, sharded, pure-Go database cluster (`CGO_ENABLED=0`) without requiring external consensus services or proprietary dependencies. Nodes speak HTTP KV, TreeDB native wire (`nativewire`), PostgreSQL v3 (`pgwire`), and MongoDB wire (`mongo_gateway`) over one shared Raft durability layer. Optional layers add multi-range ACID transactions (Serializable Snapshot Isolation `SSI` and Snapshot Isolation `SI`), S3/R2 cold tiering, Point-in-Time Recovery (`PITR`) and zero-copy database branching, stateless read offload, multi-region locality pinning with cross-region disaster recovery, and opt-in Conflict-Free Replicated Data Type (`CRDT`) active-active replication.

## Documentation Map

| Guide | What it covers |
|---|---|
| [Architecture and deployment modes](docs/architecture.md) | Two-tier virtual log (`safekeeper` Raft and `s3cas` object-store WAL), deployment topologies (`selfhosted`, `cloud-hot`, `cloud-cold`, Control Plane, `query-only`), storage layouts, and package boundaries. |
| [Multi-protocol gateway, HA, and mTLS](docs/multi-protocol-ha-mtls.md) | Enabling `nativewire`, `pgwire`, and `mongo_gateway` listeners, planned leader transfer and node drain, `SafeTime` bounded-staleness follower reads, and zero-downtime TLS 1.3 / mTLS certificate rotation. |
| [Dynamic sharding and auto-balancing](docs/sharding-and-autobalancing.md) | Zero-copy online splits and merges, dense multi-range hosting on `SharedDB`, off-leader S3/R2 range seeding with P2P fallback, per-range EWMA telemetry, and the two-speed auto-balancer. |
| [Optional S3/R2 fabric and cold tiering](docs/s3-r2-cold-tiering.md) | `-objstore` URI syntax, per-range Hot↔Cold auto-tiering, bounded cold WAL depth, shared RAM + NVMe block caching (`NodeColdCache`), object-store GC safety, and stateless `-role=query-only` workers. |
| [Distributed ACID transactions (`SSI` and `SI`)](docs/distributed-transactions-ssi-si.md) | Hybrid Logical Clocks (`hlc`), optional AWS ClockBound v2 / Linux PTP sources, 1-RTT Parallel Commit (`STAGING`), Wound-Wait deadlock prevention, `SSI` vs. `SI` trade-offs, and `SQLSTATE 40001` retries. |
| [S3/R2 PITR, zero-copy branching, and query workers](docs/s3-r2-branching-and-query-workers.md) | Transactionally atomic S3/R2 PITR, sub-second zero-copy database clones, `MultiRootGC`, `distexec` SQL pushdown and BM25+HNSW hybrid search, and OS-isolated `-role=query-only` workers. |
| [Multi-region topologies, WAN transport, and DR](docs/multi-region-topologies-and-dr.md) | Hierarchical `Locality`, four declarative placement modes (`REGIONAL`, `REGIONAL BY ROW`, `GLOBAL`, `SURVIVE REGION` `2+2+1`), follow-the-workload, dual-lane WAN priority transport, and `treedb-controlplane dr-recover`. |
| [Opt-in async active-active and CRDTs](docs/async-active-active-crdts.md) | Per-table `CONFLICT POLICY` DDL with fail-closed relational guardrails, `LWW_ROW` / `LWW_FIELD` / `PNCounter` / `ORSet` CRDTs, loop-free shipping, and 256-bucket SipHash Range Merkle repair. |

## Choosing a Topology and Consistency Mode

| Workload requirement | Recommended topology / policy | Consistency / failure guarantee | Starting guide |
|---|---|---|---|
| Bare-metal 3-node cluster with zero object storage | `selfhosted` (`treedb-node`, binary) | Linearizable single-partition Raft + optional `SafeTime` follower reads | [Architecture](docs/architecture.md), [HA & mTLS](docs/multi-protocol-ha-mtls.md) |
| Elastic compute + idle tenant cost savings on S3/R2 | `cloud-hot` + `cloud-cold` + `NodeColdCache` (binary + Go library) | Hot Raft epochs with automatic Cold `s3cas` demotion | [S3/R2 cold tiering](docs/s3-r2-cold-tiering.md) |
| Cross-shard ledgers, inventory, or multi-table SQL/Mongo/Native ACID | `SharedDB` ranges + `txn.TxnCoordinator` (Go library) | 1-RTT Parallel Commit (`SSI` default, opt-in `SI`) over standard NTP HLC | [Distributed transactions](docs/distributed-transactions-ssi-si.md) |
| Instant staging branches, PITR, or isolated `GROUP BY` / hybrid search | S3/R2 + `PITRBranchManager` + standalone `-role=query-only` (`/v1/query/plan`, `/v1/query/hybrid`) + `pgwire` `CLONE DATABASE` (binary + Go library) | Zero-copy metadata branching; zero OLTP primary RPCs or Raft votes | [Branching & query workers](docs/s3-r2-branching-and-query-workers.md) |
| Multi-region compliance, low-RTT local writes, or synchronous `RPO = 0` region survival | `-locality` / `-clock-source` (`treedb-node`) + `REGIONAL BY ROW`, `GLOBAL`, or `SURVIVE REGION` `2+2+1` (binary + Go library) | Geo-pinned quorums, dual-lane WAN pacing, and synchronous `RPO = 0` region survival (`2+2+1`) | [Multi-region & DR](docs/multi-region-topologies-and-dr.md) |
| Local-region writes (`0` WAN RTTs) with cross-region disaster recovery | `SURVIVE ZONE` + `dr.AsyncWALShipper` (Go library) + `treedb-controlplane dr-recover -config` (binary) | Asynchronous DR with CAS-fenced `RPO = 0` at `T_safe` (commits acknowledged after `T_safe` can be lost) | [Multi-region & DR](docs/multi-region-topologies-and-dr.md) |
| Multi-region local writes surviving inter-region network partitions | Opt-in `ASYNC ACTIVE_ACTIVE` (`treedb-node -async-crdt-*` + `/v1/async-crdt/*`, binary + Go library) | Eventual bit-identical convergence with periodic Range Merkle anti-entropy | [Async active-active & CRDTs](docs/async-active-active-crdts.md) |

## Deployment Modes at a Glance

Operators choose between bare-metal local replication (zero object storage required) and disaggregated cloud storage using the same three binaries (`treedb-node`, `treedb-safekeeper`, and `treedb-controlplane`):

| Mode | Consensus / WAL backend | Snapshot / Cold storage | Typical deployment |
|---|---|---|---|
| `selfhosted` | Embedded WAL-only Raft quorum (`safekeeper`, backed by `go.etcd.io/raft/v3`) inside `treedb-node` | Local peer-to-peer HTTP snapshots (zero S3) | Bare-metal or VM 3-node clusters |
| `cloud-hot` | Standalone 3-AZ `treedb-safekeeper` Raft WAL pool | S3/R2 or filesystem object store | Disaggregated stateless compute + durable WAL tier |
| `cloud-cold` | Conditional object-store CAS WAL (`loglet/s3cas`, zero Raft) | S3/R2 or filesystem object store | Idle or serverless tenants paying object-store rates |
| `query-only` (`-role=query-only`) | None (joins zero Raft quorums, writes zero WALs) | S3/R2 published range snapshots + `NodeColdCache` | Stateless analytical & hybrid-search workers (`POST /v1/query/plan`, `POST /v1/query/hybrid`) |

## Quickstart

Requires Go `1.26+` with `CGO_ENABLED=0`. All binaries compile statically without CGO or non-permissive dependencies.

### Build and verify the repository

```sh
go vet -trimpath ./...
go test -trimpath -race -count=1 ./...
CGO_ENABLED=0 go build -trimpath -o ./bin/treedb-node ./cmd/treedb-node
CGO_ENABLED=0 go build -trimpath -o ./bin/treedb-safekeeper ./cmd/treedb-safekeeper
CGO_ENABLED=0 go build -trimpath -o ./bin/treedb-controlplane ./cmd/treedb-controlplane
```

### Start a local 3-node self-hosted cluster

The commands below start a three-node `selfhosted` Raft cluster on loopback with zero S3 dependency. Pass a positive numeric `-node-id` matching the keys in `-peers` for `selfhosted` mode (string IDs like `node-1` are supported in Control Plane, `cloud-cold`, and `query-only` modes and hash via FNV-1a to a 63-bit Raft ID). Node 1 opens as primary and exposes HTTP KV (`:8081`), `nativewire` (`:9101`), `pgwire` (`:5431`), and `mongo_gateway` (`:27011`); nodes 2 and 3 join as followers. Gateway wire protocols (`nativewire`, `pgwire`, `mongo_gateway`) and `POST /v1/kv/write` forward follower writes transparently to the active leader, whereas legacy `PUT /kv/{key}` writes target the local `PartitionHost` directly and should be sent to (or retried against) the current primary.

```sh
PEERS="1=127.0.0.1:7401,2=127.0.0.1:7402,3=127.0.0.1:7403"
PEER_HTTP="1=http://127.0.0.1:8081,2=http://127.0.0.1:8082,3=http://127.0.0.1:8083"

./bin/treedb-node -mode=selfhosted -node-id=1 -partition=p0 -role=primary \
  -data-dir=/tmp/tdb-n1 -http-addr=127.0.0.1:8081 -raft-addr=127.0.0.1:7401 \
  -native-addr=127.0.0.1:9101 -pg-addr=127.0.0.1:5431 -mongo-addr=127.0.0.1:27011 \
  -peers="$PEERS" -peer-http-addrs="$PEER_HTTP" &

./bin/treedb-node -mode=selfhosted -node-id=2 -partition=p0 -role=follower \
  -data-dir=/tmp/tdb-n2 -http-addr=127.0.0.1:8082 -raft-addr=127.0.0.1:7402 \
  -native-addr=127.0.0.1:9102 -pg-addr=127.0.0.1:5432 -mongo-addr=127.0.0.1:27012 \
  -peers="$PEERS" -peer-http-addrs="$PEER_HTTP" &

./bin/treedb-node -mode=selfhosted -node-id=3 -partition=p0 -role=follower \
  -data-dir=/tmp/tdb-n3 -http-addr=127.0.0.1:8083 -raft-addr=127.0.0.1:7403 \
  -native-addr=127.0.0.1:9103 -pg-addr=127.0.0.1:5433 -mongo-addr=127.0.0.1:27013 \
  -peers="$PEERS" -peer-http-addrs="$PEER_HTTP" &
```

Wait for node 1 to report healthy, then write and read a key over HTTP and inspect node status:

```sh
for i in $(seq 1 20); do
  curl -sf http://127.0.0.1:8081/healthz >/dev/null && break
  sleep 0.5
done

curl -sS -X PUT http://127.0.0.1:8081/kv/hello -d 'world'
curl -sS http://127.0.0.1:8081/kv/hello
curl -sS http://127.0.0.1:8081/admin/status
```

## Core Package Map

| Package | Responsibility |
|---|---|
| `virtuallog` | Consensus-agnostic `VirtualLog`, `Loglet` interface, epoch handoff (`Promote`/`Demote`), `PartitionHost`, `SafeTime` follower reads, online `SplitBarrier`/`MergeBarrier`, and per-range tiering policy. |
| `loglet/safekeeper` | WAL-only `go.etcd.io/raft/v3` Safekeeper `Loglet`, sharded worker pool with group quiescence, `DiskWALStore` / `GroupWALStore`, and online `ConfChangeV2` membership changes. |
| `loglet/s3cas` | Conditional object-store CAS `Loglet` writing immutable segments under `<prefix>/wal/...` with ETag-fenced `epoch_manifest.json` and bounded WAL depth accounting. |
| `rangedir` | Cluster key-range catalog (`Directory`), lock-free `atomic.Pointer` `RangeCache`, and crash-idempotent `SplitCoordinator`. |
| `gateway` | Shared multi-protocol router and wire listeners (`nativewire`, `pgwire`, `mongo_gateway`) with transparent leader forwarding and range routing. |
| `controlplane` | Metadata stores (`memory`, filesystem, and replicated `MetaRaftStore`), constraint-first and geo-pinned placement planners, follow-the-workload, two-speed auto-balancer, `PITRBranchManager`, and HTTP/JSON API. |
| `hlc` & `txn` | Lock-free Hybrid Logical Clocks (`hlc.Clock`, `OffsetMonitor`, optional ClockBound v2 / Linux PTP sources), 256-stripe `LatchManager`, `IntentStore`, Wound-Wait `IntentWaitQueue`, and 1-RTT Parallel Commit `TxnCoordinator` (`SSI`/`SI`). |
| `distexec` | Split-resilient streaming scatter-gather, SQL/Mongo predicate and partial-aggregate pushdown, and global-IDF BM25 + HNSW RRF hybrid search. |
| `dr` | Opt-in cross-region S3/R2 asynchronous WAL shipping (`AsyncWALShipper`), snapshot mirroring, CAS-fenced `T_safe` recovery (`ExecuteDRRecover`), and `treedb-controlplane dr-recover`. |
| `crdt` & `asyncmm` | Join-semilattice CRDTs (`WholeRowLWW`, `FieldLWWEnvelope`, `PNCounter`, `ORSet`, `CompositeCRDT`), loop-free regional `PeerReplicationShipper`, and 256-bucket SipHash `RangeMerkleTree` repair. |
| `node` | Runnable `Node`, `SafekeeperServer`, `RangeManager`, `RangeSeeder`, `RangeMetricsCollector`, `NodeColdCache`, `QueryOnlyHostManager`, and `-objstore` URI parser. |
| `transport/tcp` & `transport/tlsconfig` | Multiplexed framed Raft TCP transport, dual-lane WAN priority transport (`MultiLanePeerPool` + `BulkPacer`), P2P snapshot streaming, TLS 1.3 / mTLS `DynamicCertBundle`, and X.509 SAN role authorization. |
| `internal/repoguards` | Static `go.mod` and AST import firewall enforcing permissive OSS dependencies (MIT / Apache-2.0 / BSD) and public-only `treedb.dev` imports. |

## Standalone Binaries vs. Embedded Go Library Layers

The three standalone binaries (`treedb-node`, `treedb-safekeeper`, and `treedb-controlplane`) provide partition-level Raft replication, multi-protocol gateways (`nativewire`, `pgwire` including opt-in `CLONE DATABASE` when `-objstore` is set, and `mongo_gateway`), `-locality` / `-clock-source` / `-clock-max-offset` with peer `/healthz` clock self-fencing, TLS 1.3 / mTLS, `-objstore` cold tiering, stateless `-role=query-only` workers with `POST /v1/query/plan` and `POST /v1/query/hybrid`, opt-in `-async-crdt-*` active-active HTTP replication and periodic Merkle repair (`/v1/async-crdt/write`, `/v1/async-crdt/replicate`, `/v1/async-crdt/merkle`, `/v1/async-crdt/stats`), Meta-Raft control plane management, and `treedb-controlplane dr-recover -config` (`0600`) disaster-recovery cutover out of the box. Multi-range `SharedDB` sharding, distributed `SSI`/`SI` transaction coordinators, low-level `PITRBranchManager` WAL archival, `distexec` custom query plans, SQL locality/conflict-policy DDL parsers, dual-lane WAN transport, and `dr.AsyncWALShipper` are exposed as composable pure-Go library packages documented across the guides above.

## License

MIT — see [LICENSE](LICENSE).

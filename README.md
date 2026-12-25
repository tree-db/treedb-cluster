# `treedb-distributed`

[![CI](https://github.com/tree-db/treedb-distributed/actions/workflows/ci.yml/badge.svg)](https://github.com/tree-db/treedb-distributed/actions/workflows/ci.yml)

`github.com/tree-db/treedb-distributed` turns embedded TreeDB instances into a replicated, sharded, pure-Go database cluster (`CGO_ENABLED=0`) without requiring external consensus services or proprietary dependencies. Nodes speak HTTP KV, TreeDB native wire (`nativewire`), PostgreSQL v3 (`pgwire`), and MongoDB wire (`mongo_gateway`) over one shared Raft durability layer, and can optionally offload snapshots, cold ranges, and read-only analytical scans to S3-compatible or Cloudflare R2 object storage.

## Documentation Map

| Guide | What it covers |
|---|---|
| [Architecture and deployment modes](docs/architecture.md) | Two-tier virtual log (`safekeeper` Raft and `s3cas` object-store WAL), deployment topologies (`selfhosted`, `cloud-hot`, `cloud-cold`, Control Plane, `query-only`), storage layouts, and package boundaries. |
| [Multi-protocol gateway, HA, and mTLS](docs/multi-protocol-ha-mtls.md) | Enabling `nativewire`, `pgwire`, and `mongo_gateway` listeners, planned leader transfer and node drain, `SafeTime` bounded-staleness follower reads, and zero-downtime TLS 1.3 / mTLS certificate rotation. |
| [Dynamic sharding and auto-balancing](docs/sharding-and-autobalancing.md) | Zero-copy online splits and merges, dense multi-range hosting on `SharedDB`, off-leader S3/R2 range seeding with P2P fallback, per-range EWMA telemetry, and the two-speed auto-balancer. |
| [Optional S3/R2 fabric and cold tiering](docs/s3-r2-cold-tiering.md) | `-objstore` URI syntax, per-range Hot↔Cold auto-tiering, bounded cold WAL depth, shared RAM + NVMe block caching (`NodeColdCache`), object-store GC safety, and stateless `-role=query-only` workers. |

## Deployment Modes at a Glance

Operators choose between bare-metal local replication (zero object storage required) and disaggregated cloud storage using the same three binaries (`treedb-node`, `treedb-safekeeper`, and `treedb-controlplane`):

| Mode | Consensus / WAL backend | Snapshot / Cold storage | Typical deployment |
|---|---|---|---|
| `selfhosted` | Embedded WAL-only Raft quorum (`safekeeper`, backed by `go.etcd.io/raft/v3`) inside `treedb-node` | Local peer-to-peer HTTP snapshots (zero S3) | Bare-metal or VM 3-node clusters |
| `cloud-hot` | Standalone 3-AZ `treedb-safekeeper` Raft WAL pool | S3/R2 or filesystem object store | Disaggregated stateless compute + durable WAL tier |
| `cloud-cold` | Conditional object-store CAS WAL (`loglet/s3cas`, zero Raft) | S3/R2 or filesystem object store | Idle or serverless tenants paying object-store rates |
| `query-only` (`-role=query-only`) | None (joins zero Raft quorums, writes zero WALs) | S3/R2 published range snapshots + `NodeColdCache` | Stateless analytical and vector read offload |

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
| `controlplane` | Metadata stores (`memory`, filesystem, and replicated `MetaRaftStore`), constraint-first placement planner, two-speed auto-balancer, and HTTP/JSON API. |
| `node` | Runnable `Node`, `SafekeeperServer`, `RangeManager`, `RangeSeeder`, `RangeMetricsCollector`, `NodeColdCache`, `QueryOnlyHostManager`, and `-objstore` URI parser. |
| `transport/tcp` & `transport/tlsconfig` | Multiplexed framed Raft TCP transport, P2P snapshot streaming, TLS 1.3 / mTLS `DynamicCertBundle`, and X.509 SAN role authorization. |
| `internal/repoguards` | Static `go.mod` and AST import firewall enforcing permissive OSS dependencies (MIT / Apache-2.0 / BSD) and public-only `treedb.dev` imports. |

## Scope of This Documentation Set

The four operator guides linked above cover single-cluster replication, multi-protocol wire serving, TLS 1.3 / mTLS, dynamic range sharding, two-speed auto-balancing, and optional S3/R2 cold tiering and read offload. Higher-level multi-range distributed transactions, point-in-time recovery and zero-copy cloning, multi-region locality pinning and disaster recovery, and asynchronous active-active conflict resolution are outside the scope of this guide.

## License

MIT — see [LICENSE](LICENSE).

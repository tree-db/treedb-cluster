# Architecture and Deployment Modes

Single-node embedded databases saturate one machine's disk, memory, and availability domain, while traditional distributed databases often force operators into either expensive always-on Raft quorums for idle tenants or separate storage stacks for bare metal and cloud. `treedb-distributed` decouples write durability from local state execution through a two-tier virtual log (`virtuallog.VirtualLog`) backed by narrow public `treedb.dev/replication` and `treedb.dev/objstore` interfaces.

## Two-Tier VirtualLog and Loglet Model

Every partition owns a monotonic sequence of epochs managed by `virtuallog.VirtualLog` and `virtuallog.EpochCoordinator`. Within a single epoch, writes append to one concrete `virtuallog.Loglet` implementation, and compute nodes replay committed envelopes through `treedb.dev/replication.StateApplier`:

1. **Hot Raft Loglet (`loglet/safekeeper`):** A WAL-only `go.etcd.io/raft/v3` quorum (`CheckQuorum: true`, `PreVote: true`) paired with a single-writer primary compute host (with optional warm standby followers). Multiple Raft groups share a fixed worker pool (`safekeeper.Engine`) with group quiescence and a multiplexed `transport/tcp.TCPTransport`, avoiding goroutine-per-group overhead. The loglet preserves exact Raft `(Term, Index)` coordinates on committed envelopes and skips leader-election no-op and configuration-change entries without disturbing `StateApplier`.
2. **Cold Object-Store CAS Loglet (`loglet/s3cas`):** A zero-Raft WAL built over `treedb.dev/objstore.ConditionalBackend`. Micro-batched segments are written via `PutIfAbsent` (`If-None-Match: *`) under `<prefix>/wal/e<epoch>/i<first>-<last>.wal`, while `<prefix>/wal/epoch_manifest.json` is advanced via `PutIfMatch` (`If-Match: <etag>`). Any stale writer loses its compare-and-swap (CAS) update and fails closed with `virtuallog.ErrFenced` (`objstore.ErrPreconditionFailed`, HTTP 412).

Online promotion (`Cold -> Hot`) and demotion (`Hot -> Cold`) execute as an epoch handoff: seal epoch `E`, replay any remaining committed tail records into `StateApplier`, export a CAS-fenced copy-on-write snapshot cut at the sealed watermark, advance to epoch `E+1` carrying forward the new manifest ETag, and fence out all epoch `E` writers.

## Storage Host Layouts and Fencing Contracts

`virtuallog.PartitionHost` supports two local storage layouts depending on partition density and snapshot needs:

| Layout | Underlying TreeDB instances | Supported snapshot / tiering features | Primary use case |
|---|---|---|---|
| Dedicated directory (default) | One `*treedb.DB` per partition directory | Whole-DB `ExportSnapshotCut` / `InstallSnapshotCut`, lazy `HybridMount`, full Hot↔Cold handoff | Single-partition or low-partition-count daemons (`treedb-node`) |
| Dense `SharedDB` (`PartitionHostConfig.SharedDB`) | Many `[StartKey, EndKey)` ranges on one caller-owned `*treedb.DB` | Per-range object-store snapshots, `O(1)` splits/merges, per-range tiering | High-density sharded nodes hosting hundreds to thousands of ranges within OS FD limits |

When mounting a dedicated partition from object storage, `PartitionHost` retains the exact manifest ETag returned by `replication.InstallSnapshotCutWithPrefix` and supplies it directly as `ExpectedETag` to subsequent `replication.ExportSnapshotCut` calls, avoiding time-of-check-to-time-of-use manifest re-reads. On an empty partition (`objstore.ErrNotFound`), `PartitionHost` starts at zero `Watermark` with `ExpectedETag == ""` so the first snapshot cut fences creation via `If-None-Match: *`.

On `SharedDB`, each mounted partition requires a non-empty, distinct `ApplierOpts.KeyPrefix` (or disjoint `[StartKey, EndKey)` range bounds under `node.RangeManager`). `SharedDB` hosts reject whole-DB `CheckpointCut`, whole-DB `HybridMount`, and whole-DB `Backend` configurations with `virtuallog.ErrInvalidConfig`, and never close the caller-owned `*treedb.DB` when an individual `PartitionHost` closes.

Every `treedb-node` process also acquires an exclusive non-blocking file lock on `<data-dir>/NODE.LOCK` before touching local database files. Starting a second daemon against the same `-data-dir` fails immediately with `node.ErrDataDirLocked`.

## Deployment Topologies

### Self-hosted bare-metal cluster (`-mode=selfhosted`)

Each `treedb-node` embeds a local Safekeeper Raft member backed by `DiskWALStore` and a peer-to-peer HTTP snapshot server (`-p2p-addr`), requiring zero external object storage. Choose `-db-profile` to control local TreeDB durability (`command_wal_relaxed` default, `command_wal_durable` for per-commit local WAL fsync, or `no_wal_fast` when durability relies solely on the Raft WAL).

### Disaggregated cloud-hot cluster (`-mode=cloud-hot` + `treedb-safekeeper` + `treedb-controlplane`)

Compute and Raft WAL durability scale independently. Three `treedb-safekeeper` daemons form a dedicated 3-AZ Raft WAL pool, while `treedb-node` instances attach dynamically over HTTP/JSON and store snapshots in S3/R2 or a local filesystem object store.

Start a 3-node replicated Control Plane using `-store=metaraft` so cluster metadata survives individual controller failures. Non-leader controllers automatically reverse-proxy (`-leader-forward=proxy`, default) or HTTP 307 redirect (`-leader-forward=redirect`) API calls to the active Meta-Raft leader and attach the `X-TreeDB-Leader-URL` header. Pass `-safekeeper-admin-token` matching the Safekeeper pool's `-admin-token` so the Control Plane executor can authenticate to Safekeeper admin routes. Start controllers 2 and 3 with the same `-raft-peers` and `-http-peers` maps and their respective `-raft-node-id`, `-data-dir`, `-listen`, and `-raft-addr` values.

```sh
CP_RAFT="1=127.0.0.1:7311,2=127.0.0.1:7312,3=127.0.0.1:7313"
CP_HTTP="1=http://127.0.0.1:7301,2=http://127.0.0.1:7302,3=http://127.0.0.1:7303"

treedb-controlplane -store=metaraft -data-dir=/var/lib/treedb/cp-1 \
  -listen=127.0.0.1:7301 -raft-node-id=1 -raft-addr=127.0.0.1:7311 \
  -raft-peers="$CP_RAFT" -http-peers="$CP_HTTP" \
  -leader-forward=proxy -replication-factor=3 -warm-standbys=2 \
  -safekeeper-admin-token=replace-with-secret-token \
  -reconcile-interval=1s -suspect-after=15s -dead-after=45s
```

Start a standalone Safekeeper daemon and register it with the Control Plane (start Safekeepers 2 and 3 with `-node-id=sk-2`/`sk-3`, `-raft-id=2`/`3`, distinct AZs, data dirs, and ports). `-admin-token` requires a matching `Authorization: Bearer <token>` header on the Safekeeper admin routes (`/v1/safekeeper/open-group`, `/v1/safekeeper/add-voter`, `/v1/safekeeper/add-learner`, `/v1/safekeeper/promote-learner`, `/v1/safekeeper/remove-node`, `/v1/safekeeper/members`, `/v1/admin/*`, and `/admin/*`), which `treedb-controlplane` supplies via `-safekeeper-admin-token`. Note that the `transfer-leader` action under `/v1/safekeeper/{partition}/{epoch}/` does not check `-admin-token`; keep cluster mTLS enabled in production to authorize all Safekeeper WAL and leadership endpoints.

```sh
treedb-safekeeper -node-id=sk-1 -raft-id=1 -az=az-a \
  -controlplane-url=http://127.0.0.1:7301 \
  -data-dir=/var/lib/treedb/sk-1 \
  -http-addr=127.0.0.1:7501 -raft-addr=127.0.0.1:7401 \
  -advertise-raft-addr=127.0.0.1:7401 -advertise-admin-addr=http://127.0.0.1:7501 \
  -admin-token=replace-with-secret-token \
  -peers="1=127.0.0.1:7401,2=127.0.0.1:7402,3=127.0.0.1:7403"
```

Start a dynamic compute node attached to the Control Plane (omitting `-partition` enables dynamic multi-partition mounting via `/v1/admin/mount`). On `treedb-node`, `-node-id` accepts a positive integer (used directly as the Raft node ID in `selfhosted` mode) or a string identifier such as `node-1` (registered as `controlplane_node_id` and hashed via FNV-1a to a 63-bit Raft ID when numeric IDs are not needed). Because `treedb-node` does not auto-discover environment or AWS default credentials, pass a mode `0600` `-config` JSON file containing `s3.access_key_id` and `s3.secret_access_key` for private buckets (see [Optional S3/R2 fabric and cold tiering](s3-r2-cold-tiering.md)).

```sh
treedb-node -config=/etc/treedb/node-s3.json \
  -mode=cloud-hot -node-id=node-1 -az=az-a \
  -controlplane-url=http://127.0.0.1:7301 \
  -data-dir=/var/lib/treedb/node-1 \
  -http-addr=127.0.0.1:8081 -advertise-http-addr=http://127.0.0.1:8081 \
  -capacity-partitions=256 -heartbeat-interval=2s \
  -objstore="s3://my-bucket/cluster-a?region=us-east-1"
```

### Configuration file support (`-config`)

Both `treedb-node` and `treedb-safekeeper` accept `-config /path/to/config.json` and reject unknown JSON keys (`DisallowUnknownFields`). CLI flags specified on the command line override values from the JSON file. Note that Go `time.Duration` fields (`heartbeat_interval`, `poll_interval`, `tick_interval`, `reload_check_interval`) are encoded as integer nanoseconds in JSON (for example, `2000000000` for `2s`).

On `treedb-safekeeper`, CLI flags map to JSON fields as follows: `-raft-id` sets `"node_id"` (numeric Raft ID), `-node-id` sets `"controlplane_node_id"` (string Control Plane ID, also hashed to `"node_id"` if `-raft-id` is omitted), and `-admin-token` sets `"admin_bearer_token"`. The snippet below configures a standalone `treedb-safekeeper` daemon equivalent to the CLI command above:

<!-- schema: node.SafekeeperServerConfig -->
```json
{
  "node_id": 1,
  "controlplane_url": "http://127.0.0.1:7301",
  "controlplane_node_id": "sk-1",
  "az": "az-a",
  "http_addr": "127.0.0.1:7501",
  "raft_addr": "127.0.0.1:7401",
  "advertise_raft_addr": "127.0.0.1:7401",
  "advertise_admin_addr": "http://127.0.0.1:7501",
  "admin_bearer_token": "replace-with-secret-token",
  "data_dir": "/var/lib/treedb/sk-1",
  "peers": {
    "1": "127.0.0.1:7401",
    "2": "127.0.0.1:7402",
    "3": "127.0.0.1:7403"
  },
  "heartbeat_interval": 2000000000,
  "tick_interval": 10000000,
  "election_tick": 10,
  "heartbeat_tick": 1
}
```

## Control Plane Lifecycle API

All Control Plane endpoints below reject unknown JSON fields and forward automatically to the Meta-Raft leader when `-store=metaraft` is active. `GET /v1/health` always responds locally so load balancers and liveness probes can inspect readiness and the current `leader_url`.

| Method & Path | Purpose |
|---|---|
| `GET /v1/health` | Local controller readiness, `is_leader`, and `leader_url`. |
| `GET /v1/nodes` | List registered compute and Safekeeper nodes with heartbeat health. |
| `POST /v1/nodes/register` | Register a compute or Safekeeper daemon with AZ and capacity metadata. |
| `POST /v1/nodes/heartbeat` | Report node health, partition load, and per-range EWMA telemetry. |
| `POST /v1/partitions` | Create partition metadata and mount replicas via the configured executor. |
| `GET /v1/partitions` | List all cluster partitions and active epoch placements. |
| `GET /v1/partitions/{id}` | Inspect a single partition's tier, epoch, primary, and standbys. |
| `GET /v1/partitions/{id}/route` | Return the current primary route for client gateways. |
| `POST /v1/partitions/{id}/mount` | Idempotently mount or retry mounting an existing partition across assigned nodes. |
| `POST /v1/partitions/{id}/migrate` | Trigger a tier migration (`hot` or `cold`); aliased at `POST /v1/partitions/{id}/migrate-tier`. |
| `POST /v1/reconcile` | Trigger an immediate placement and liveness reconciliation pass. |

Once at least `-replication-factor` healthy Safekeepers and enough compute nodes for the primary plus `-warm-standbys` have registered with the Control Plane, create and mount a hot partition via `POST /v1/partitions`:

<!-- schema: controlplane.CreatePartitionRequest -->
```json
{
  "partition_id": "orders-0",
  "tier": "hot"
}
```

## Architectural Guardrails

`internal/repoguards/firewall_test.go` enforces two build-time invariants across every commit:
- **Permissive OSS dependency firewall:** `go.mod` and Go AST imports reject non-permissive or retired consensus dependencies (`github.com/hashicorp/*`, `github.com/tree-db/raft*`, `go.etcd.io/bbolt`, `github.com/boltdb/*`, `github.com/lni/dragonboat*`, and `github.com/armon/go-metrics`).
- **Narrow storage seam:** Packages in this repository import only public `treedb.dev` packages and never `treedb.dev/internal/*`, and `virtuallog/` never imports `go.etcd.io/raft/v3`.

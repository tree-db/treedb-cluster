# Multi-Protocol Gateway, High Availability, and mTLS

Running separate database clusters for key-value, SQL, and document workloads duplicates operational overhead and fractures consistency. `treedb-node` serves TreeDB native wire (`nativewire`), PostgreSQL v3 (`pgwire`), MongoDB wire (`mongo_gateway`), and `POST /v1/kv/write` (alongside `/v1/kv/read`, `/v1/kv/delete`, and `/v1/kv/cas`) with transparent follower-to-leader forwarding over one Raft durability log (legacy `PUT`/`DELETE /kv/{key}` routes execute against the local `PartitionHost` directly and should target or retry against the active primary), alongside bounded-staleness follower reads, planned leadership handoff, and cluster-wide TLS 1.3 / mTLS.

## Enabling Multi-Protocol Listeners

Each wire protocol listener is opt-in and disabled when its listen flag is empty. Pass `-native-addr`, `-pg-addr`, and `-mongo-addr` alongside `-peer-http-addrs` (or configure `ControlPlaneURL` for dynamic discovery) so followers can forward writes to the active leader over `POST /v1/gateway/submit`.

```sh
treedb-node -mode=selfhosted -node-id=1 -partition=app -role=primary \
  -data-dir=/var/lib/treedb/n1 \
  -http-addr=0.0.0.0:8080 -raft-addr=0.0.0.0:7400 \
  -native-addr=0.0.0.0:9100 -pg-addr=0.0.0.0:5432 -mongo-addr=0.0.0.0:27017 \
  -peers="1=10.0.0.11:7400,2=10.0.0.12:7400,3=10.0.0.13:7400" \
  -peer-http-addrs="1=http://10.0.0.11:8080,2=http://10.0.0.12:8080,3=http://10.0.0.13:8080"
```

The same multi-protocol setup can be provided in a JSON file passed via `-config` (validated with `DisallowUnknownFields`; duration fields are integer nanoseconds). In `NodeConfig`, `"node_id"` is a numeric Raft ID (`uint64`) required in `selfhosted` mode, while `"controlplane_node_id"` carries the string ID used in Control Plane deployments (passing `-node-id=1` on the CLI populates both):

<!-- schema: node.NodeConfig -->
```json
{
  "mode": "selfhosted",
  "node_id": 1,
  "partition_id": "app",
  "epoch": 1,
  "role": "primary",
  "data_dir": "/var/lib/treedb/n1",
  "http_addr": "0.0.0.0:8080",
  "native_addr": "0.0.0.0:9100",
  "pg_addr": "0.0.0.0:5432",
  "mongo_addr": "0.0.0.0:27017",
  "raft_addr": "0.0.0.0:7400",
  "peers": {
    "1": "10.0.0.11:7400",
    "2": "10.0.0.12:7400",
    "3": "10.0.0.13:7400"
  },
  "peer_http_addrs": {
    "1": "http://10.0.0.11:8080",
    "2": "http://10.0.0.12:8080",
    "3": "http://10.0.0.13:8080"
  },
  "db_profile": "command_wal_relaxed"
}
```

When TLS is enabled on the node, `nativewire` and `mongo_gateway` terminate TLS 1.3 directly on their TCP listeners, while `pgwire` wraps its listener in PostgreSQL v3 `SSLRequest` (`80877103`) STARTTLS negotiation so standard `pgx` and `libpq` drivers negotiate TLS automatically.

## Planned Leadership Transfer and Node Drain

During rolling upgrades or host maintenance, operators have two graceful handoff primitives exposed on both `treedb-node` and `treedb-safekeeper`:

- **In-epoch leader transfer (`POST /admin/transfer-leader` or `POST /v1/admin/transfer-leader`):** Transfers Raft leadership for one partition to a specified healthy voting peer within the same epoch. Clients following `X-TreeDB-Leader-Hint` and sending `Idempotency-Key` headers experience zero lost or failed writes.
- **Planned node drain (`POST /admin/drain` or `POST /v1/admin/drain`):** Hands off every primary partition hosted by the node and advances epochs cleanly. The endpoint returns HTTP `200 OK` only when `remaining_primaries == 0`.

Transfer leadership of partition `app` to Raft node `2`:

<!-- schema: node.AdminTransferLeaderRequest -->
```json
{
  "partition_id": "app",
  "target_node_id": 2
}
```

Drain all primaries off a node before stopping the daemon (with an optional 15-second timeout). In static `selfhosted` deployments without a Control Plane, `target_node_id` alone cannot resolve a standby's HTTP address; include `target_node_addr` (or `target_addr_by_partition`, using `https://` when TLS is enabled) so the drain promotes the target standby rather than stepping down the local primary without promoting a replacement:

<!-- schema: node.AdminDrainRequest -->
```json
{
  "target_node_id": 2,
  "target_node_addr": "http://10.0.0.12:8080",
  "timeout_ms": 15000
}
```

Target the current primary's HTTP admin port (`127.0.0.1:8080` matching the `-http-addr` example above):

```sh
curl -sS -X POST http://127.0.0.1:8080/v1/admin/transfer-leader \
  -H 'Content-Type: application/json' \
  -d '{"partition_id":"app","target_node_id":2}'

curl -sS -X POST http://127.0.0.1:8080/v1/admin/drain \
  -H 'Content-Type: application/json' \
  -d '{"target_node_id":2,"target_node_addr":"http://10.0.0.12:8080","timeout_ms":15000}'
```

## SafeTime Bounded-Staleness Follower Reads

Linearizable reads (`ReadLinearizable`) verify leadership through Raft quorum `ReadIndex`, which adds a cross-host round-trip on followers. For read-heavy workloads that can tolerate bounded staleness, `virtuallog.PartitionHost` tracks a lock-free `SafeTime` closed timestamp (`SafeTimeUnixNano()`):

1. The Raft leader periodically advances a `SafeTimeFrontier` (`ClosedTimestampUnixNano`, `RequiredApplyIndex`, `Epoch`).
2. Each follower updates its local atomic `SafeTime` only after its applied index reaches `RequiredApplyIndex` on the exact active epoch, preventing stale timestamps from leaking across epoch transitions.
3. Read callers using `PartitionHost.Read(ReadBoundedStaleness)` or `nativewire` `ConsistencyLeaseRead` serve directly from the follower's local TreeDB snapshot whenever local `SafeTime` satisfies `MaxStaleness` or `AsOfUnixNano`, emitting zero `ReadIndex` RPCs to the leader. Setting both `MaxStaleness == 0` and `AsOfUnixNano == 0` falls back immediately to `ReadLinearizable`. (`pgwire` and `mongo_gateway` execute linearizable reads through the shared router.)

## Cluster-Wide TLS 1.3, mTLS, and Zero-Downtime Rotation

Passing `-tls-cert`, `-tls-key`, and `-tls-ca` to `treedb-node`, `treedb-safekeeper`, and `treedb-controlplane` enables TLS 1.3 across Raft `TCPTransport`, peer-to-peer snapshot HTTP, Control Plane RPCs, and client protocol listeners. HTTP node forwarding uses TLS only when peer and Control Plane URLs specify `https://` — explicit `http://` URLs remain plaintext — so configure `https://` in `-peer-http-addrs`, `peer_http_addrs`, and `ControlPlaneURL` whenever TLS is enabled. Add `-tls-require-client-cert` to mandate client certificates on HTTP data and health endpoints as well.

### X.509 SAN role identities

Peer authorization uses `tlsconfig.Role` identities encoded in the leaf certificate's Subject Alternative Name (SAN):

- **Preferred URI SAN:** `treedb://role/{node|safekeeper|controlplane|client}/<id>` or SPIFFE `spiffe://<trust-domain>/role/{node|safekeeper|controlplane|client}/<id>`.
- **DNS SAN fallback:** `<id>.<role>.treedb`, `<id>.<role>.treedb.internal`, or `<id>.<role>.treedb.local` (RFC-1123 labels only, wildcards rejected).

Unauthorized peers are rejected during the TLS handshake with RFC 8446 `access_denied(49)` or HTTP `403` according to channel role:

| Channel / Endpoint group | Permitted peer roles |
|---|---|
| Raft `TCPTransport` (`treedb-node`, `treedb-safekeeper`) | `node`, `safekeeper` (and `controlplane` only on Meta-Raft) |
| P2P snapshot HTTP | `node`, `safekeeper`, `controlplane` |
| `treedb-node` peer RPCs (`POST /v1/gateway/submit`, `POST /v1/async-crdt/replicate`, `POST /v1/async-crdt/merkle`) | `node` |
| `treedb-node` `/admin/*` and `/v1/admin/*` | `controlplane`, `node` |
| `treedb-safekeeper` admin (`/v1/safekeeper/open-group`, `add-voter`, `remove-node`, `members`, `/v1/admin/*`) | `controlplane`, `safekeeper` |
| `treedb-controlplane` node registration & heartbeats (`POST /v1/nodes/register`, `POST /v1/nodes/heartbeat`) | `node`, `safekeeper`, `controlplane` |
| `treedb-controlplane` mutating admin APIs (`POST /v1/partitions`, `POST /v1/reconcile`, tier migrations) | `controlplane` |
| Data, query, async-CRDT client, and health endpoints (`/kv/`, `/v1/kv/*`, `/v1/query/plan`, `/v1/query/hybrid`, `/v1/async-crdt/write`, `/v1/async-crdt/stats`, `/healthz`, `/v1/health`) | `client`, `node`, `controlplane` (plus `safekeeper` on health) |

### Starting a node with mTLS and rotating certificates live

`tlsconfig.DynamicCertBundle` polls the certificate, key, and CA files on disk every `-tls-reload-interval` (default `5s`) and also listens for `SIGHUP`. Ensure `node-1.crt` carries a `node` role SAN (such as `treedb://role/node/1`) signed by `ca.pem`, and issue `client` role certificates (`treedb://role/client/<id>`) to client applications when `-tls-require-client-cert` is enabled. To rotate leaf certificates without dropping active connections, atomically replace the PEM files on disk (write to a temp file and `rename` into place) and optionally send `SIGHUP` for immediate reload; new TLS handshakes pick up the rotated bundle via lock-free atomic swap. When rotating the root CA itself, stage the rollout in three steps: (1) distribute a combined `ca.pem` trusting both the old and new CAs to every node and client, (2) rotate all leaf certificates to the new CA, and (3) remove the old CA from `ca.pem` only after every peer has switched.

```sh
treedb-node -mode=selfhosted -node-id=1 -partition=app -role=primary \
  -data-dir=/var/lib/treedb/n1 \
  -http-addr=0.0.0.0:8443 -raft-addr=0.0.0.0:7400 \
  -native-addr=0.0.0.0:9100 -pg-addr=0.0.0.0:5432 -mongo-addr=0.0.0.0:27017 \
  -peers="1=10.0.0.11:7400,2=10.0.0.12:7400,3=10.0.0.13:7400" \
  -peer-http-addrs="1=https://10.0.0.11:8443,2=https://10.0.0.12:8443,3=https://10.0.0.13:8443" \
  -tls-cert=/etc/treedb/pki/node-1.crt \
  -tls-key=/etc/treedb/pki/node-1.key \
  -tls-ca=/etc/treedb/pki/ca.pem \
  -tls-require-client-cert \
  -tls-reload-interval=5s
```

## Measured Bare-Metal HA and Protocol Performance

All 3-host measurements below come from a bare-metal Linux cluster running `go1.26.0` (`CGO_ENABLED=0`) with real NVMe WAL durability (`fsync=true`) unless noted otherwise: Node 1 primary (`AMD Ryzen 7 9700X`), Node 2 follower (`Intel Core i5-11400F`, `1.31 ms` average LAN RTT from Node 1), and Node 3 voter (`Intel Core Ultra 5 225F`, `51.4 ms` RTT). In the tables below, `c=N` denotes concurrent client workers, `w/s` writes per second, `r/s` reads per second, and `Server B/op` server-side heap bytes allocated per operation. Every failover and read run passed Porcupine linearizability verification with zero lost or failed operations.

### Failover, follower reads, and mTLS overhead

For `TransferLeader` and `AdminDrain`, latency columns report write latency (`p50 / p99`) measured across the transfer/drain pause window. For mTLS 1.3 vs plaintext, throughput and p99 columns show independent 5-run medians while overhead is the 5-run median of paired per-run throughput delta `(plaintext - mTLS) / plaintext`.

| Operation & test condition | Throughput | Latency (p50 / p99) | Notes & caveats |
|---|---:|---|---|
| In-epoch `TransferLeader` (`n1 -> n2`, `c=32`, 5-run median, `fsync=true`) | `2,500.1 w/s` | `16.09 ms / 20.27 ms` pause | `3,503 / 3,503` keys verified, `8.99 ms` max commit gap, `0` errors |
| Planned-epoch `AdminDrain` (`n1 -> n2`, `c=32`, 3-run median run, `fsync=true`) | `2,059.5 w/s` (Run 1) | `13.75 ms / 96.21 ms` pause (Run 1) | Run 1 is the 3-run median by p99 (independent pause p50 median: `11.44 ms`); uncontended Runs 1–2 hit `89.9–96.2 ms` (successor-epoch WAL file create + fsync); Run 3 hit `679.9 ms` under concurrent host load |
| Planned-epoch `AdminDrain` (loopback, `c=8`, `fsync=false`) | `31,079.0 w/s` | `0.21 ms / 4.19 ms` pause | `4.11 ms` total drain duration without NVMe WAL fsync |
| `SafeTime` follower reads (`nativewire` `ConsistencyLeaseRead`, `c=32`, 5-run median) | `298,245 r/s` | `0.098 ms / 0.317 ms` | Client co-located on follower host; `0` leader `ReadIndex` RPCs, `0` staleness violations |
| Cross-host mTLS 1.3 vs plaintext (`1.31 ms` RTT, `1024 B` Raft `MsgApp`, 5-run median) | `3,069.4` vs `3,062.5 msg/s` | `18.33 ms` vs `20.85 ms` p99 | Median paired per-run throughput overhead `+2.47%` (Run 3: `3,062.5` plain vs `2,986.9` mTLS; 5-run mean `-1.91%`, max `+5.85%`, `1` handshake); saturated loopback reference: `482,616` vs `748,767 msg/s` |

### Multi-protocol 3-host write and read performance (`c=32`, `fsync=true`, 5-run median)

| Protocol | Topology | Write ops/s | Write p50 / p99 (ms) | Read p50 / p99 (ms) | Server B/op |
|---|---|---:|---|---|---:|
| `nativewire` | 3-node primary | `1,706.7` | `16.81 / 57.17` | `0.08 / 7.14` | `35,608` |
| `pgwire` | 3-node primary | `1,087.2` | `13.20 / 40.78` | `11.98 / 52.77` | `44,270` |
| `mongo_gateway` | 3-node primary | `1,158.7` | `11.55 / 46.20` | `9.94 / 47.64` | `37,877` |
| `pgwire` | 3-node forwarded (via follower) | `561.3` | `37.90 / 95.03` | `14.50 / 34.58` | `44,435` |
| `mongo_gateway` | 3-node forwarded (via follower) | `480.1` | `42.34 / 104.50` | `15.99 / 59.80` | `45,795` |

**`nativewire` forwarded cold-start caveat:** On newly dialed `nativewire.Client` connections, write #1 calls `CommandStats` (`~920 KB`) to populate the client's cached `catalog.version`. Under `c=32` simultaneous fresh connections directed to a follower over a short `1.5 s` measurement window, that initial `CommandStats` burst caused a `2.22 s` lock convoy (`14.3 w/s` on that window). Keep `nativewire` connections pooled across requests; once warmed (verified on loopback `c=4`, `fsync=false`), forwarded `nativewire` sustains `5,906.8 w/s` at `108.2 KB/op`.

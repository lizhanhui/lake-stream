# Partition Manager

The independent `partition-manager` binary owns the static partition catalog. Choose **one**
backend per PM cluster. The StreamManager backend and lifecycle are independent. PM does not
store user records, provision WAL streams, or grant storage leases. It cannot transfer a range
away from an existing owner. See the [partition plan](../../docs/plan/partition-layer.md).

Run `cargo run --locked -p partition-manager -- pm.toml`. Use separate internal addresses for
control requests and consensus. These endpoints are **unauthenticated development endpoints**;
use loopback or an isolated trusted network only. No external KV listener is provided.

## MySQL

Create an empty, dedicated PM database on the authoritative MySQL primary. Set `PM_DATABASE_URL`
to its SQL connection URL in the service environment. Supply the variable name, not the URL, in
TOML. Each candidate uses the same cluster name and database and a distinct listen address.

```toml
listen = "127.0.0.1:7900"
[metadata]
backend = "mysql"
cluster = "pm-dev"
url_env = "PM_DATABASE_URL"
lease_ms = 3000
```

The PM applies its own [V1 schema](migrations/V1__initial_schema.sql). Give it permissions to
create, read and update its table. Each process generates a new candidate UUID. Election and
renewal use database time; an expired lease advances the term even for the same candidate.
A transaction locks the singleton row and rechecks candidate, term and expiry before publishing.
Do not route reads to lagging replicas or use failover that rolls back acknowledged grants.
Stopping a candidate leaves the next candidate to wait for lease expiry.

## OpenRaft + RocksDB

```toml
listen = "127.0.0.1:7900"
[metadata]
backend = "raft"
cluster = "pm-dev"
node_id = 1
data_dir = "./pm-1"
bootstrap = true
peers = [
  { id = 1, addr = "127.0.0.1:7911" },
  { id = 2, addr = "127.0.0.1:7912" },
  { id = 3, addr = "127.0.0.1:7913" }
]
```

Run three processes with identical peer lists, distinct node IDs, control ports and persistent
directories. Each voter binds its configured peer address. Only the lowest ID initializes a new
group. Start the others with `bootstrap = false`. Set it to false on subsequent starts. Never
bootstrap a replacement group after losing a voter directory. For a local single-voter exercise,
keep just the first peer. Membership is static; the data directory is bound to cluster, voter and
peer list. Use a different directory, group name and ports from StreamManager.

RocksDB stores votes, ordered logs, the applied catalog and snapshots. Snapshot publication and
installation are serialized with apply. Installation replaces state and snapshot in a single
synchronous write batch. Authoritative views require a successful `ReadIndex` barrier.

## Control protocol

One length-prefixed JSON request and response per TCP connection (unsigned 32-bit big-endian
length). The [request and reply types](src/lib.rs) and [command types](../partition-api/src/control.rs) are internal.
`View` returns the controller term and full catalog for reconciliation; `Map` returns the current
layout and only published routes. On `Unavailable` or an ambiguous connection failure, try another
configured PM candidate. No automatic forwarding. Read the current term before proposing work.
Brokers use `Directory` to read the term, map and provisional assignments for the named PM cluster.
`Publish` accepts only a matching cluster and a `Ready` command. Both use the same leader checks
as administrative requests. See [broker configuration](../broker-kv/README.md).

1. `Bootstrap` installs a table's complete ordered half-open range cover with explicit storage
   generations and unique binding prefixes. Missing outer infinities, gaps and overlaps fail.
2. `Register` records the PS ID, boot incarnation and endpoint. A new boot cannot replace a PS yet.
3. `Assign` reserves an unassigned range for that incarnation at expected epoch zero. The request
   UUID identifies the pending operation. This does not publish a serving route.
4. After external isolation and loading, `Ready` must match operation, incarnation, server and
   epoch. Only then does the map publish the assignment. No timeout-based promotion is allowed.

Each successful command advances the catalog revision once. Retry with the same UUID, original
expected revision and identical change, but refresh the controller term after failover. A new
leader can enumerate pending operations in `View` and complete them without allocating new IDs.

M2.1 bounds commands at 512 KiB and the serialized catalog (including retry receipts) at 2 MiB.
Both backends rewrite the catalog as a unit. This is for static maps, not high-rate heartbeats.
There is no receipt GC, online resharding, automatic PS reassignment or backend migration.

## Verification

`cargo test --locked -p partition-manager` exercises the OpenRaft storage contract, real loopback
voters, leadership loss and RocksDB restart. Set `PM_TEST_URL` to a **new disposable schema** and
run `cargo test --locked -p partition-manager mysql_failover -- --ignored` for the same assignment
history across two SQL candidates. The test leaves its catalog in that schema.

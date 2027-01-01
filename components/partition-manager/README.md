# Partition Manager

The independent `partition-manager` binary owns the static partition catalog. Choose **one**
backend per PM cluster. The StreamManager backend and lifecycle are independent. PM does not
store user records or provision WAL streams. It coordinates controlled transfers but does not
independently fence storage writers. See the [partition plan](../../docs/plan/partition-layer.md).

From the repository root, run `cargo run --locked -p partition-manager -- conf/partition-manager.toml`.
The [sample](../../conf/partition-manager.toml) starts one local Raft voter and includes a commented
MySQL alternative. Relative directories resolve from the process working directory.
Use separate internal addresses for control requests and consensus. These endpoints are **unauthenticated development endpoints**;
use loopback or an isolated trusted network only. No external KV listener is provided.

## MySQL

`PartitionManagerConfig` shares `MysqlConfig` with `StreamManagerConfig` (`mysql_host`,
`mysql_port`, `mysql_username`, `mysql_password`, `mysql_database`, `mysql_max_connections`).
Omitted fields read `MYSQL_HOST`, `MYSQL_PORT`, `MYSQL_USER`, `MYSQL_PASSWORD`, and
`MYSQL_DATABASE`, defaulting to `mysql://root:password@localhost:3306/lake_stream`. Each
candidate uses the same cluster name and database and a distinct listen address.

```toml
listen = "127.0.0.1:7900"
cluster = "pm-dev"
metadata_backend = "mysql"
node_id = 1
peer_addr = "127.0.0.1:7911"
lease_ms = 3000
mysql_host = "localhost"
mysql_port = 3306
mysql_username = "root"
mysql_password = "password"
mysql_database = "lake_stream"
mysql_max_connections = 8
```

The PM applies its own [V1 schema](migrations/V1__initial_schema.sql). Give it permissions to
create, read and update its table. Each process generates a new candidate UUID. Election and
renewal use database time; an expired lease advances the term even for the same candidate.
A transaction locks the singleton row and rechecks candidate, term and expiry before publishing.
Do not route reads to lagging replicas or use failover that rolls back acknowledged grants.
Stopping a candidate leaves the next candidate to wait for lease expiry.

## OpenRaft + RocksDB

`PartitionManagerConfig` shares `RaftConfig` and `RocksDbConfig` with `StreamManagerConfig`:

```toml
listen = "127.0.0.1:7900"
cluster = "pm-dev"
metadata_backend = "raft"
raft_node_id = 1
raft_data_dir = "./pm-1"
raft_bootstrap = true
[[raft_peers]]
node_id = 1
raft_addr = "127.0.0.1:7911"
[[raft_peers]]
node_id = 2
raft_addr = "127.0.0.1:7912"
[[raft_peers]]
node_id = 3
raft_addr = "127.0.0.1:7913"
```

Run three processes with identical peer lists, distinct node IDs, control ports and persistent
directories. Each voter binds its configured peer address. Only the lowest ID initializes a new
group. Start the others with `raft_bootstrap = false`. Set it to false on subsequent starts. Never
bootstrap a replacement group after losing a voter directory. For a local single-voter exercise,
keep just the first peer. Membership is static; the data directory is bound to cluster, voter and
peer list. Use a different directory, group name and ports from StreamManager.

RocksDB stores votes, ordered logs, the applied catalog and snapshots. Snapshot publication and
installation are serialized with apply. Installation replaces state and snapshot in a single
synchronous write batch. Authoritative views require a successful `ReadIndex` barrier.

### RocksDB tuning

Set a top-level `[rocksdb]` table and restart the voter to apply changes.
The [sample](../../conf/partition-manager.toml) lists the supported memory, cache, compression,
compaction, WAL, logging and statistics options. Omitted keys use the same defaults as SM.
MySQL mode does not open RocksDB. PM's single column family uses `write_buffer_size_bytes`
for both catalog and log entries; SM's separate `raft_log_write_buffer_size_bytes` does not apply.
The tuning options do not disable synchronous Raft writes or change the database layout.

## Managed table layouts

Use the same `[[tables]]` on every PM voter or MySQL candidate. The [sample](../../conf/partition-manager.toml)
shows one full range each for MQTT and SQS. An empty list creates nothing. To split a table,
set the first range's `upper = { namespace = 1, key = [128] }` and the next range's
`lower` to the identical key. Ranges are half-open and ordered; omit the outer bounds.
Use unique positive table IDs, globally unique positive range IDs and distinct durable
base URLs without credentials. Use shared prefixes across hosts; reserve `file://` for isolated
single-host testing. Choose `s3` or `journal_s3` WAL storage and a replication factor from 1 to 5.
SQS requires `journal_s3` with at least three replicas. Keep `failover.enabled = true`
and `failover.grant_expiry_wait_ms` above the 5,000 ms serving grant. The default 6,000 ms
allows a 1,000 ms margin for clock drift.

The leader commits each new table once, with fresh generation UUIDs and bindings under
`<base_url>/<range_id>/<generation>`. Keep these layout declarations even after setting
`raft_bootstrap = false`. Changing or removing a committed layout blocks reconciliation:
inspect the leader log or `failover_metrics().layout_error` and restore the committed settings.
PM never drops, imports or recreates an existing generation on configuration changes.

A fresh, ready, non-draining PS must match the registered endpoint, incarnation and exact
WAL profile and have free capacity. Otherwise the range stays unassigned; inspect
`failover_metrics().blocked_partitions`. PM grants no serving route until `Ready`. Before
`Claim` an unsuccessful assignment can be retargeted. After `Claim` even the first loader
requires writer fencing on failure.

## Interrupted provisioning

An embedded PS checks that the dedicated generation prefix is empty before conditionally
creating `partition/provisioning.json`. It then creates the private WAL, records its stream
ID in `partition/binding.json` and initializes SlateDB. An unclaimed retarget retains
epoch one even when its writer token increases. Once claimed, no retry may create again.

If a loader fails, inspect the pending operation, claimant session, blocked reason and
PS log. A live claimant reports `Blocked` for inconsistent storage. PM matches the
session, epoch and operation and reports the reason instead of cycling through spare
hosts. That transfer does not occupy an active recovery slot. A lost claimant still
requires fencing; ordinary retryable load failures can move to a spare as before.
Keep the range offline and isolate the failed writer. Check the original marker,
binding, manifest and WAL identity without modifying them. A complete managed generation
can recover only through a higher-token fenced assignment. An incomplete or conflicting
generation cannot be adopted. Never delete objects, reset a claim, edit a committed layout
or fabricate a binding to make the range start. For abandoned **disposable development**
state, leave the old catalog and prefix isolated and provision a separate fresh PM catalog
with an unused storage base. PM allocates a new generation; this does not recover old data.

## Automatic enrollment and restart

Every `broker` runs an embedded Partition Server configured via the flat `[partition]`
section described in the [broker guide](../partition-client/README.md#broker-configuration) (both
single-voter PM + one broker and multi-broker clusters use this exact path).
The cluster-scoped `Enroll` RPC supplies a per-boot incarnation, a separate session, the PS endpoint
and the predecessor observed there (zero on first use). The first observed catalog revision is
part of the boot identity, independent of the revision retried on each RPC. PM allocates
strictly increasing IDs.
The broker reads back the exact identity after an uncertain reply. A retry cannot evict a different
successor. Manual registrations are not eligible for automatic replacement.

Keep the same endpoint and layout on restart. PM waits for heartbeat expiry, including a full
observation window on a new leader. For an unseen registration the window starts when the
leader first observes it, not after a second timeout. A heartbeat restarts the window.
Retirement and withdrawal of published routes are atomic.
PM removes the inactive registration but preserves writer identities in pending assignments or
transfers. The new process is eligible only after a fresh compatible heartbeat. Even on a sole
host, PM waits the full post-withdrawal grant plus margin, then requires a higher writer token,
a recorded WAL fence, the recovery floor and manifest/compactor evidence before publishing.
If provisioning was interrupted or the durable prefix cannot be verified, keep the range offline.
Rebinding an address is not proof that the previous storage writer is isolated.

When a PS changes address, the next enrollment also collects expired automatic registrations
that no route, pending assignment or transfer references. PM retains the highest collected
enrollment revision. A delayed boot that originally saw a vacant address before that revision
must fail closed, even if the address is vacant again. Start a fresh boot in that case.

## Control protocol

One length-prefixed FlatBuffers request and response per TCP connection (unsigned 32-bit big-endian
length, schema in [`partition.fbs`](../partition-api/flatbuffers/partition.fbs)). The [request and reply types](src/lib.rs) and [command types](../partition-api/src/control.rs) are internal.
`View` returns the controller term and full catalog for reconciliation; `Map` returns the current
layout and only published routes. Send control operations to any healthy PM
`listen` address. Followers transparently forward requests to the leader. They never serve local
catalog reads. Leadership changes can briefly return `Unavailable`; retry after election, keeping
the command identity intact. Alternate control endpoints cover unreachable ingress nodes.

In MySQL mode, configure a distinct stable nonzero `node_id` and reachable `peer_addr` per PM.
The bound endpoint is published with the controller lease. Remote hints are cached for 200 ms;
local execution always validates the process nonce and live lease. The V1 schema was edited in
place for development. Start with a fresh PM schema; do not reuse or reset a live catalog.
In Raft mode the existing consensus port also handles forwarding, with separate capacity for
consensus traffic. Leadership comes from the current voter configuration and Raft metrics.

The ingress uses up to four persistent forwarding connections and at most three attempts.
Peers return replies or hints, never recursively forward. A timed envelope has `deadline_ms`
(absolute Unix milliseconds) and `request`. Synchronize clocks. Untimed administrative messages
receive a five-second ingress budget; deadlines over ten seconds ahead are rejected. Brokers
allow up to 750 ms per endpoint within a two-second lookup budget. A retry does not grant more
serving time. A timed-out command might have committed; do not assume rollback.
Brokers use `Directory` to read the term, map and provisional assignments for the named PM cluster.
`Publish` accepts a matching cluster and `Claim`, `RecordWalFence`, `Release` or `Ready`. Both use the same leader checks
as administrative requests. See [broker configuration](../partition-client/README.md).

1. `Bootstrap` installs a table's complete ordered half-open range cover with explicit storage
   generations and unique binding prefixes. Missing outer infinities, gaps and overlaps fail.
2. `Register` is for explicitly administered PS identities. Embedded managed hosts use `Enroll` instead.
3. `Assign` reserves an unassigned range for that incarnation at expected epoch zero. The request
   UUID identifies the pending operation. This does not publish a serving route.
4. After external isolation and loading, `Ready` must match operation, incarnation, server and
   epoch. Only then does the map publish the assignment. No timeout-based promotion is allowed.

Each successful command advances the catalog revision once. Retry with the same UUID, original
expected revision and identical change, but refresh the controller term after failover. A new
leader can enumerate pending operations in `View` and complete them without allocating new IDs.

M2.1 bounds commands at 512 KiB and the serialized catalog (including retry receipts) at 2 MiB.
Both backends rewrite the catalog as a unit. This is for static maps, not high-rate heartbeats.
PM drops a registration receipt on retirement. It keeps range command receipts through
publication until a new assignment, move, failover or retarget supersedes that operation.
Older retries then fail the revision check. This does not discard the range's writer token,
recovery floor or durable transfer evidence. No online resharding or backend migration.

## Controlled handoff

The PS generates a fresh process session on every start. `Claim` binds it to one pending
assignment **before** opening storage. `Ready` must include that session. An assignment is not
an expiring storage lock: the PM will never replace its claimant on a missed heartbeat alone.

1. Read `View`. Record the current term, map revision, source epoch and target registration.
   Start the target with the same broker cluster, RF and access to the original object prefix
   and WAL. An eligible PS can accept transfers even if it currently owns no ranges.
2. Submit `Execute` with a new request UUID, the current term and expected map revision. Use
   `BeginMove { partition, expected_epoch, target, incarnation }`, with the target ID and its
   registered incarnation. The UUID is the transfer operation ID. Do not submit a new move on
   an ambiguous reply: read `View` and reconcile by that ID. Both backends persist the latest
   transfer per partition, including source session and target assignment at epoch + 1.
3. PM withdraws the route. A previously cached route may still reach the source until its
   next observation. The PS removes the range from admission, drains accepted operations and
   closes SlateDB and its WAL. Only a successful close permits `Release` with the source session,
   operation ID and final revision. Other ranges remain independent. Wait for `exclusion`.
4. **Crash or unreachable source:** keep the range offline unless an operator has independently
   stopped the old process and prevented restart, excluded it from both the WAL and object store,
   and resolved any outstanding manifest writes. Check the exact source session and operation
   again. Only then send `Execute` with `ConfirmIsolation { partition, operation, source_epoch,
   wal_evidence, manifest_evidence }` at a fresh revision. Supply nonempty audit references to
   both checks, never credentials. These are operator attestations, **not** machine-verified
   fencing. A timeout, network partition or routing change is insufficient. Restrict administrative
   access: the development control endpoint does not authenticate callers.
5. Once excluded, the target claims the pending operation, validates the binding, seals the stream
   through SM, reads the successor primary's committed end and opens the existing SlateDB. It
   cannot create a replacement database. Check `transfers[id].recovery`, the new published epoch
   and the target session. A failed load remains unavailable: isolate the provisional claimant
   and begin a new move from its pending epoch to another registered target. Missing or partially
   provisioned storage requires separate reconciliation. Never delete or reset the catalog to
   retry a transfer. Retry uncertain user writes with the original UUID and input.

The PS checks its session and assignment against an authoritative PM directory every 400 ms.
A local serving deadline is five seconds from the **start** of a successful read. Delays consume
that budget. Expired grants cannot be renewed. Local monotonic time must advance through process
pauses; suspend or clock anomalies require external isolation. The PS rejects new operations at
expiry and suppresses late successes. The supervisor initiates close on observing expiry; in-flight
I/O and background cleanup may outlast the deadline. Never treat that deadline as proof of release.
If PM returns after a prolonged outage, use a controlled move for each retired range. A live
retired source can still report its completed drain. Plan moves before stopping a broker.

## Verification

`cargo test --locked -p partition-manager` exercises the OpenRaft storage contract, real loopback
voters, leadership loss, RocksDB restart, and three-candidate MySQL failover (using the same
`MYSQL_*` / `lake_stream` defaults as StreamManager). Both backends exercise all five control
operations on follower sockets, then stop the leader and verify that the surviving follower serves
the same endpoint without rewriting command terms or receipts.

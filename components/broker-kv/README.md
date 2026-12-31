# Broker KV — fixed-range partition client

`BrokerContext::kv` is absent by default. Choose either `[partition]` (distributed) or `[local_kv]`
(single range). There is no public KV API or local-data migration.
See the [partition layer plan](../../docs/plan/partition-layer.md).

## Distributed mode

Use a dedicated [Partition Manager](../partition-manager/README.md) with either metadata backend.
Declare shared table layouts on PM. On each embedded host, omit the PS identity and range list.
The broker binds first and enrolls its advertised host and actual PS port with a fresh incarnation
and session. Use an address specific to the broker, not a load balancer. The broker cluster ID
must match the PM cluster. For example:

```toml
[partition]
managers = { cluster = "lake-stream-cluster", endpoints = ["127.0.0.1:7900"] }
timeout_ms = 5000
rpc_key_env = "LAKE_PS_RPC_KEY"

[partition.host]
listen = "127.0.0.1:7910"
storage_class = "journal_s3"
replication_factor = 3
max_in_flight = 1
keepalive_ms = 5000
concurrency = 16
```

Supply a shared, random cluster-specific secret (at least 32 bytes) via the named environment
variable. PS frames authenticate but do not encrypt traffic; PM control RPCs are unauthenticated.
Keep both endpoints on a trusted private network. Synchronize clocks for deadlines and expiry.

Restart with unchanged settings. Prepare one enrollment intent per boot and reuse it across
retries, including after an uncertain RPC. After directory discovery, the enrollment budget
is the PM-advertised heartbeat timeout plus 30 seconds. A live predecessor blocks replacement.
A competing replacement ends this startup attempt; the client never retries against the winner
as a new predecessor. A registered PS can have no ranges. The same supervisor loads initial assignments and
transfers asynchronously, at most two at a time. Hosted range lists and open modes are
invalid TOML. A bound listener does not imply active grants; wait for the intended routes
and serving status before starting workloads. A new range needs an exclusive claim and an
empty generation prefix; a subsequent assignment must recover existing, fenced storage. See [endpoint replacement](../partition-manager/README.md#automatic-enrollment-and-restart).
Only the original loader retries an uncertain Claim. On graceful shutdown it finishes
a confirmed initial creation but closes the inactive writer without requesting Ready.
If the Ready acknowledgement or grant read is lost, the dynamic loader keeps the writer
inactive and retries until a fresh directory confirms the exact route and session, PM
supersedes the assignment, or the broker drains. Never recreate missing storage to clear a writer claim.

A warm request goes directly to the owner, locally or by internal TCP. A stale route triggers one
map refresh. An ambiguous remote write gets at most one retry with the same operation UUID;
`UnknownOutcome` must be retried with that UUID and input. `Overloaded`, `Deadline` and
`Unavailable` are errors, not missing data. An unreachable owner cannot be replaced by a replica.

## Provision one local range

Use a unique prefix and a fresh, canonical, nonzero UUID. Append this section to the broker TOML
on **one externally isolated owner only**. The example is for a disposable local deployment.
The broker still needs its usual SQL and StreamManager settings. Keep a persistent copy of the
object prefix; a WAL is not a backup of the manifest.

```toml
[local_kv]
mode = "create"
object_store_url = "file:///data/kv/range-17"
generation = "031e68b6-5fcd-4489-b1f0-7da08bc6a1c1"
range = { id = 17, table = 11, lower = { namespace = 1, key = [97] }, upper = { namespace = 1, key = [98] } }
replication_factor = 3
max_in_flight = 1
keepalive_ms = 86400000
```

This example serves table 11, namespace 1, from `a` inclusive to `b` exclusive. Bound keys are
arrays of bytes. Omit either bound for infinity; omit both for all namespaces of the table.
`broker-core` owns the [local store](../partition-server/src/store.rs) and injects it into
`PartitionClient` via the [internal contract](../partition-api/src/lib.rs). The client has no
runtime dependency on SlateDB or server lifecycle operations.

Change `mode` to `open` after the first successful start. Creation conditionally claims the prefix
and provisions a private `JournalS3` stream on the shared Lake Stream cluster. The binding under
`partition/binding.json` fixes the cluster, generation, stream ID, range, RF and format.
Reopening validates the manifest, binding and WAL. It never silently creates a replacement. If
provisioning stops partway through, isolate the prior process and reconcile the provisioning marker,
stream, binding and manifest before proceeding. Never discard the prefix of a live range.

The [WAL requirements](../slatedb-wal/README.md) apply. Configure keepalive well below the node
producer expiry. Do not start competing brokers with the same binding. After an unclean cluster
restart resolve outstanding stream epochs before reopening.

## Contract

- The ordered key is `(TableId, namespace, partition bytes, row bytes)`. Zero bytes and empty
  components are legal. Nonlocal keys return `WrongPartition`. Batch scope is one table, namespace
  and partition key, not one physical range. Mixed batches return `MixedGroups` before mutation.
- Successful mutations commit data, a monotonic range revision and a group-local retry receipt
  in one batch. The same ID in another group is independent.
  Retry the same nonzero UUID and identical ordered input to retrieve the original revision. A
  different input with the same successful ID returns `RequestMismatch`. Rejected requests do not
  create receipts. A dropped waiter does not cancel a submitted commit. On an uncertain storage
  error reopen and resolve the same ID; never assume a timeout rolled back the request.
- Commands serialize through the durability barrier, including CAS checks. One conflicting row
  aborts the entire batch. Successful delete/recreate never restores an old revision. `multi_get`
  preserves order and duplicates. An empty value is distinct from a deletion. All reads select
  durable rows only. TTLs use absolute Unix milliseconds and are filtered at read time.
- `Scan::Prefix` and `Scan::Range` select partition keys in a namespace. `Scan::Rows` selects a
  row prefix within one group. Distributed scans visit one intersecting range per page in order;
  local mode only scans its own range. Follow `next` even on an empty page. Pages share one expiry
  read time, not a global snapshot. An assignment mismatch or a mutation or reopen invalidating
  an active local cursor requires restarting on `StaleCursor`.
- Limits: 16 KiB each for partition and row keys, 1,024 mutations or read keys, a 1 MiB encoded WAL frame
  including metadata, 4 MiB of multi-get value bytes, 1,024 rows and 4 MiB per scan page. Preflight
  rejects an oversized batch before SlateDB can close the writer. Increase the page budget if the
  first row will not fit.

Each store serializes commands. Receipts, expired values, object history and WAL ranges have
no reclamation policy yet. Bound the experiment and monitor storage. This is not a production HA
configuration. M3 must enforce writer exclusion before automatic owner changes.

## Verification

From the workspace root with the normal Lake Stream build prerequisites:

```sh
cargo test --locked -p partition-api -p partition-server -p broker-kv -p broker-core -p slatedb-wal
cargo build --release --locked --bin stream-manager --bin extent-node
cargo build --locked -p broker-kv --example kv_probe
python3 components/slatedb-wal/tests/local_cluster.py --rf 3 --kv-probe target/debug/examples/kv_probe
```

The probe uses disposable loopback servers, a filesystem object store and persistent journals.
It reuses one request ID across 128 groups, submits paired batches and a conditional replacement,
exits without closing, checks for unexpected SSTs and restarts the extent nodes. It rejects foreign
cluster, range and generation bindings, reopens under the correct binding, verifies all values,
retries old IDs and validates the next revision. This is a process-kill simulation, not a hardware
power cut or a multi-broker failover test.

### Two-broker verification

Build the release SM and extent nodes as above. Point `MYSQL_HOST`, `MYSQL_PORT`, `MYSQL_USER`,
`MYSQL_PASSWORD` and `MYSQL_DATABASE` at a disposable broker schema. The harness generates a
per-run PS key and starts a separate single-voter Raft PM. Run from the workspace root:

```sh
cargo build --locked -p partition-manager
cargo build --locked -p broker-core --example partition_probe
PM_BINARY=target/debug/partition-manager python3 components/slatedb-wal/tests/local_cluster.py \
  --rf 3 --partition-probe target/debug/examples/partition_probe
```

The probe starts two broker contexts with three WAL-backed ranges and a dedicated PM process.
It refreshes stale routes, checks ordered pages and drops a committed CAS reply. It then moves a
range twice, the second time to a third broker in a separate process. After killing and reaping
that process the probe verifies that no replacement can load before explicit isolation confirmation.
It checks replay, retry receipts and revision continuity, then stops PM and verifies that warm
operations succeed only within the existing serving deadline. This is not a power-loss test.

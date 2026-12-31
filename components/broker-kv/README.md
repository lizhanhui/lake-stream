# Broker KV — fixed-range partition client

Every `lake-broker` runs a mandatory embedded Partition Server (PS) and a routed
`PartitionClient` (`BrokerContext::kv`), independent of enabled Kafka, MQTT, or
SQS listeners. There is no `[local_kv]` mode, client-only mode, public KV API, or
local-data import. See the [partition layer plan](../../docs/plan/partition-layer.md).

## Broker configuration

Use a dedicated [Partition Manager](../partition-manager/README.md) with either metadata backend.
Declare shared `[[tables]]` layouts on PM (or leave `tables` empty for Kafka-only clusters).
Every broker configures a single flat `[partition]` section reusing `cluster_id`, `bind_ip`, and
`advertise_host`. Never set a server ID, incarnation, static range list, open mode, or storage
prefix in broker TOML, and never advertise a shared Service/VIP as `advertise_host`:

```toml
cluster_id = "lake-stream-cluster"
bind_ip = "0.0.0.0"
advertise_host = "127.0.0.1"

[partition]
manager_addrs = ["127.0.0.1:7900"]
port = 7921
rpc_key_env = "LAKE_PS_RPC_KEY"
timeout_ms = 5000
# Defaults: storage_class = "journal_s3", replication_factor = 3,
# max_in_flight = 1, keepalive_ms = 5000, concurrency = 64,
# l0_flush_interval_secs = 300, failure_domain = "", capacity_ranges = 0.
```

Supply a shared, random cluster-specific secret (at least 32 bytes) via the named environment
variable. PS frames authenticate but do not encrypt traffic; PM control RPCs are unauthenticated.
Keep both endpoints on a trusted private network. Synchronize clocks for deadlines and expiry.

### Single-broker and multi-broker topologies

- **Single-voter PM + one broker:** Uses the exact same distributed enrollment, placement, and
  fenced recovery path as a multi-broker cluster. Start one Raft PM voter (`conf/partition-manager.toml`)
  declaring the needed `[[tables]]` (for example MQTT table `1` and/or SQS table `20`), then start
  `lake-broker --config conf/lake-broker.toml`. On restart with unchanged TOML, PM retires the old
  PS identity, waits the full serving grant plus margin, and fences the WAL and manifest before
  activating epoch 2.
- **Multiple brokers sharing layouts:** Give every broker the same `cluster_id`, `manager_addrs`,
  and `LAKE_PS_RPC_KEY`, and a distinct reachable `(advertise_host, partition.port)`. Any eligible
  PS can host ranges for any configured table regardless of its own client listeners; owning zero
  local ranges is healthy.

### Enrollment, dynamic loading, and routing

Restart with unchanged settings. Prepare one enrollment intent per boot and reuse it across
retries, including after an uncertain RPC. After directory discovery, the enrollment budget
is the PM-advertised heartbeat timeout plus 30 seconds. A live predecessor blocks replacement.
A competing replacement ends this startup attempt; the client never retries against the winner
as a new predecessor.

The broker prebinds its PS port, establishes SQL membership and the stream client, enrolls with PM,
starts authenticated RPC and the supervisor, and announces placement readiness before any protocol
listener waits on tables. The supervisor loads initial assignments and transfers asynchronously, at
most two at a time. Obsolete `[local_kv]`, `[partition.host]`, hosted range lists, and open modes
are rejected before side effects. A new range needs an exclusive claim and an empty generation
prefix; a subsequent assignment must recover existing, fenced storage. See
[endpoint replacement](../partition-manager/README.md#automatic-enrollment-and-restart).
Only the original loader retries an uncertain Claim. On graceful shutdown it finishes
a confirmed initial creation but closes the inactive writer without requesting Ready.
If the Ready acknowledgement or grant read is lost, the dynamic loader keeps the writer
inactive and retries until a fresh directory confirms the exact route and session, PM
supersedes the assignment, or the broker drains. Never recreate missing storage to clear a writer claim.

A warm request goes directly to the owner, via local exact-owner dispatch (`PartitionClient::routed`)
or authenticated internal TCP RPC to the peer PS. A stale route triggers one map refresh. An
ambiguous remote write gets at most one retry with the same operation UUID; `UnknownOutcome` must be
retried with that UUID and input. `Overloaded`, `Deadline`, and `Unavailable` are errors, not
missing data. An unreachable owner cannot be replaced by a replica.

Low-level `PartitionStore` and `PartitionClient::local` remain internal test/storage primitives only
and are not exposed as a broker startup mode.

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
  row prefix within one group. Distributed scans visit one intersecting range per page in order.
  Follow `next` even on an empty page. Pages share one expiry read time, not a global snapshot. An
  assignment mismatch or a mutation or reopen invalidating an active cursor requires restarting on
  `StaleCursor`.
- Limits: 16 KiB each for partition and row keys, 1,024 mutations or read keys, a 1 MiB encoded WAL frame
  including metadata, 4 MiB of multi-get value bytes, 1,024 rows and 4 MiB per scan page. Preflight
  rejects an oversized batch before SlateDB can close the writer. Increase the page budget if the
  first row will not fit.

The [WAL requirements](../slatedb-wal/README.md) apply. Configure keepalive well below the node
producer expiry. Each store serializes commands; keep WAL replay ahead of StreamManager trim.

## Verification

From the workspace root with the normal Lake Stream build prerequisites:

```sh
cargo test --locked -p partition-api -p partition-server -p broker-kv -p broker-core -p slatedb-wal
cargo build --release --locked --bin stream-manager --bin extent-node
cargo build --locked -p broker-kv --example kv_probe
python3 components/slatedb-wal/tests/local_cluster.py --rf 3 --kv-probe target/debug/examples/kv_probe
```

The low-level probe uses disposable loopback servers, a filesystem object store, and persistent
journals to verify group receipts, binding checks, and reopen continuity.

### Two-broker verification

Build the release SM and extent nodes as above. Point `MYSQL_HOST`, `MYSQL_PORT`, `MYSQL_USER`,
`MYSQL_PASSWORD`, and `MYSQL_DATABASE` at a disposable broker schema. The harness generates a
per-run PS key and starts a separate single-voter Raft PM. Run from the workspace root:

```sh
cargo build --locked -p partition-manager
cargo build --locked -p broker-core --example partition_probe
PM_BINARY=target/debug/partition-manager python3 components/slatedb-wal/tests/local_cluster.py \
  --rf 3 --partition-probe target/debug/examples/partition_probe
```

The probe starts two broker contexts with three WAL-backed ranges and a dedicated PM process.
It enrolls each broker automatically, refreshes stale routes, checks ordered pages, and drops a
committed CAS reply. It then moves a range twice, the second time to a third broker in a separate
process. After killing and reaping that process, the probe verifies that no replacement can load
before explicit isolation confirmation, checks replay and retry receipts, and verifies that warm
operations succeed only within the existing serving grant after PM stops.

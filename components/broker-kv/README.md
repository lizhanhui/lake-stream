# Broker KV — M1.5 local partition client

Internal storage only. `BrokerContext::kv` is absent unless `[local_kv]` is configured.
There is no KV listener, remote routing or automatic takeover. This milestone does not move
MQTT, Kafka or SQL state. See the [partition layer plan](../../docs/plan/partition-layer.md).

## Provision one range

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
restart resolve outstanding stream epochs before reopening. No SQL ownership directory exists yet.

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
  row prefix within one group. `scan` returns full decoded keys and records for the local
  intersection, not a whole-table view. Disjoint ranges return `WrongPartition`. Follow
  `next` until absent, even on an empty page. Cursors fix the read time, range and instance. Any
  intervening mutation or reopen invalidates the cursor. Restart from the beginning on `StaleCursor`.
- Limits: 16 KiB each for partition and row keys, 1,024 mutations or read keys, a 1 MiB encoded WAL frame
  including metadata, 4 MiB of multi-get value bytes, 1,024 rows and 4 MiB per scan page. Preflight
  rejects an oversized batch before SlateDB can close the writer. Increase the page budget if the
  first row will not fit.

M1.5 deliberately serializes commands. Receipts, expired values, object history and WAL ranges have
no reclamation policy yet. Bound the experiment and monitor storage. This is not a production HA
configuration. M2 adds routing; M3 must enforce writer exclusion before any multi-owner deployment.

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

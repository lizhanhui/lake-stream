# Partition layer — broker KV integration

**Current status (2026-12-26):** **M1–M6 (Retained `NS 1..=2`, Wills `NS 3`, Zero-SQL MQTT
Sessions/Share Cursors/Discovery Indexes `NS 4..=6`) + Automatic PS Failover are implemented and
qualified on a 3-host cluster** (see [`../testing/profiling-kv.md`](../testing/profiling-kv.md)
and [`../testing/profiling-mqtt.md`](../testing/profiling-mqtt.md)). Broker KV is an internal
storage primitive for protocol implementations with no public API, client SDK, or external KV
listener. Follow-up work: M7 (Kafka/queue state).

**Architecture decision (2026-12-23):** adopt the Windows Azure Storage (WAS) partition model.
An independent Partition Manager (PM) assigns ordered ranges to Partition Servers (PSs). A PS
runs embedded inside a broker and hosts multiple SlateDB instances, one per RangePartition.
The broker is the front end. Sections 1–10 below preserve the original M1–M5 design record, while
the consolidated zero-SQL MQTT metadata architecture (`NS 1..=6`) lives in
[`mqtt-metadata.md`](mqtt-metadata.md).

See the [WAL design](slatedb-wal.md) and [current adapter contract](../../components/slatedb-wal/README.md).
This plan supersedes the earlier SQL shadow and migration proposal for this development branch.

## 1. Storage boundaries

A message log answers “what follows this offset?” A retained subscription needs “what is the latest
unexpired value for this topic?” Provide both operations in the broker without replaying the message
log for each lookup or relying on the RAM of the broker that served the publisher.

| Authority | Current Responsibility |
|---|---|
| `PartitionLogManager` and Lake Stream | Ordered message publication, fetch and delivery offsets. |
| Partition Server and SlateDB (`partition-client`, `NS 1..=6`) | All mutable MQTT protocol state: retained messages (`NS 1..=2`), Will bodies/progress (`NS 3`), per-`ClientID` sessions/subscriptions/cursors/floors/chunked inflight/QoS 2/Will decisions (`NS 4`), `$share` cursors (`NS 5`), and secondary discovery/wake queues (`NS 6`), plus per-group revisions and bounded idempotency receipts. |
| PM metadata backend | PS sessions, partition map, assignments, transitions, and all broker control-plane authority (broker registry, incarnation deaths, topics, typed binding staging, ATG, Kafka group authority/offsets, producer ID blocks). Separate MySQL/OceanBase schema or independent OpenRaft group with RocksDB. |
| Guarded PS-KV (`TableId(2)`, `TableId(3)`) | High-churn MQTT route checkpoints (`RouteCheckpointStore`) and immutable Kafka group member payloads (`GroupPayloadStore`). Brokers have zero direct SQL dependencies. |
| Object storage | SlateDB SSTs and manifests (resolved via scheme-scoped env vars in `parse_url_opts`) and Lake Stream's own extent objects, in separate namespaces. |

Breaking changes are acceptable. Prefer readable code and consistent terminology over compatibility
wrappers. Maintain one authority per state domain. Edit PM's [initial SQL schema](../../components/partition-manager/migrations/V1__initial_schema.sql)
in place. Use fresh databases and fixtures. Do not add a V2 migration, historical backfill, dual
writes, fallback reads or permanent SQL/KV backend switches.

## 2. Architecture

```text
lake-broker: MQTT and other protocol front ends
    |-- PartitionLogManager ---------------------------> message streams
    |-- partition-client: partition client + cached map
            |-- lookup / refresh ----------------------> Partition Manager
            |                                               | PM metadata
            +-- direct call or internal RPC                 | SQL OR Raft
                          |                                 |
                   Partition Server <---- assignments, leases and load reports
                      |         |
                   Range A   Range B      (one SlateDB instance per range)
                      |         |
                      +---------+-- private WAL streams on shared extent nodes
                                +-- per-range manifests and SSTs in object storage
```

Expose the partition client through [`BrokerContext`](../../components/broker-core/src/lib.rs).
The embedded PS is a distinct role even when a request stays in the same process. Keep protocol
semantics in the adapters. Neither the PM nor StreamManager (SM) needs Broker KV to bootstrap.

### Placement and identity

- Start with configured, non-overlapping ranges. Boundaries are static on this branch; assignments
  can change. Moving a range does not change key placement. Size by measured cost per open database.
- The PM chooses among eligible PSs. Rendezvous hashing and the [broker registry](../../components/broker-core/src/cluster.rs)
  can suggest placement but never grant ownership.

- Persist partition ID and bounds, database generation, stream ID, expected RF and class, object prefix, owner,
  lease expiry, fencing epoch and transition state. Provision conditionally. Reconcile partially
  created resources on restart; never silently replace a missing stream or reset a generation.
- Start with RF3 `JournalS3`, one outstanding append RPC and a configurable limit of 1–5.
  Preserve the adapter's five-entry retry budget. Keep the WAL producer alive well below the
  shortest node expiry. Do not disable business-producer expiry or renew by changing producer ID.

## 3. Internal KV contract

The typed adapter derives `(TableId, Namespace, PartitionKey, RowKey)`. Route on the first three
components. Store the complete logical key using the ordered encoding in section 7. Keep value
codec versions separate. Topic separators are data, not tuple delimiters.

| Operation | Required semantics |
|---|---|
| `get`, `multi_get` | Return live values and revisions. Group reads by shard, preserve request order, distinguish missing keys from unavailable shards. |
| `put`, `delete`, `write_batch` | Acknowledge only after durability. Require the same table, namespace and partition key for the entire batch. Reject mixed groups before mutation. |
| `put_if_absent`, `compare_and_set`, `delete_if_version` | Check and mutate under one owner transaction or serialized command. A conflict is not a storage failure. Never reuse a revision after delete and recreate. |
| `scan_prefix`, `scan_range` | Support ordered, bounded pages with byte and item limits. Bind continuation tokens to the range, shard generation and position. Explicitly reject stale tokens or restart the scan. |
| TTL | Persist an absolute expiration time. Exclude expired records from all read paths at the chosen read time. Cleanup must not delete a newer revision. |

Co-location on a PS or in a range does not extend transaction scope. No distributed transactions
or global snapshot across ranges. Use one read time for expiry filtering within a logical query. Define the page consistency
contract before implementing wildcard subscriptions. Do not silently combine failed pages with
successful results. Bound retries, queued bytes, page sizes and concurrent fan-out.

A successful `Db::write` alone does not mean durable. Wait for `WriteHandle::await_durable()`
before returning success, updating a derived cache or making a broker-visible effect. A timed-out
write may have committed. Persist the request identity, input fingerprint and result atomically
with retryable mutations for a defined retry window. Replaying an old request must not overwrite
a later update. WAL transport deduplication does not supply broker request deduplication.

## 4. Branch milestones

### M1 — Local KV foundation

- Add the workspace member, configuration, key and value formats, typed errors and a single local
  shard. Wire startup and orderly shutdown into the broker. Use an isolated object prefix and the
  existing `slatedb-wal` adapter. Distinguish first provisioning from reopen.
- Implement the local single-shard primitives. Start with serialized conflicting operations. A read followed by
  an unlocked `WriteBatch` is not a conditional mutation. Preserve batching for independent commands
  only when their completion order is correct.
- Validate encoded size before calling SlateDB. Exceeding the adapter's 1 MiB frame limit can shut
  down the database. Include keys, metadata, timestamps, revisions and retry records in the budget.

**Exit:** point reads, ordered scans, expiry and same-shard batches pass reference-model tests.
Concurrent conditional updates have one winner. Invalid input leaves the shard usable. Crash and
reopen before L0 publication preserves acknowledged operations without replaying external effects.

### M1.5 — Partition model and engine boundary

- Introduce `partition-api` and the ordered tuple codec. Move the M1 executor, codecs and binding
  lifecycle into `partition-server` as `PartitionStore`. Keep `partition-client` as the internal client.
- Validate range membership and scope conditional batches and receipts to one logical partition
  key. Verify the cluster, generation and range against the stored binding before opening the WAL.

**Exit:** test ordered binary keys, exact boundaries, cross-group rejection even within a range,
receipt isolation, revision continuity, and replay of the new format.

### M2.1 — Partition Manager with MySQL and OpenRaft + RocksDB

- Build the independent PM binary, backend-neutral commands, PS registration, map snapshots and
  conditional assignments. Choose either a dedicated initial V1 MySQL schema or a separate PM
  OpenRaft group with its own peers, RocksDB log, state machine and snapshots. No dual writes.
- Bootstrap explicit static ranges and keep pending assignments out of serving routes.

**Exit:** run the same command history on both backends. Reject gaps, overlaps, stale terms and
conflicting requests. Recover an unfinished assignment across leader loss. Verify Raft snapshot
installation and replay preserve assignment epochs, retry outcomes and map revisions.

### M2.2 — Multi-partition PS and internal client

- Host multiple ranges per embedded PS. Route through the partition client in `BrokerContext`.
  Use a direct invocation on the owning broker and internal request-response RPC otherwise.

- Reuse transport infrastructure where practical. The current [mesh](../../components/broker-core/src/mesh.rs)
  sends notifications; successfully enqueuing a message is not an acknowledgment from the owner.
  Specify request IDs, owner epochs, deadlines, bounded payloads and typed replies. Reject stale
  routes. Refresh and retry only with the original operation identity.
- Route authoritative reads to the active owner. Reject unavailable shards rather than returning
  missing records or silently consulting a stale replica. Do not expose KV commands to clients.

**Exit:** two brokers see the same acknowledged state through local and remote paths. Dropped
replies, duplicated requests, stale routes, overload and unavailable owners have explicit outcomes.
Use fixed owners and at least two ranges. Verify warm calls bypass PM. No automated takeover yet.

### M3 — Ownership, transfer and recovery

- Use conditional PM ownership updates and monotonic epochs. Distinguish broker incarnation,
  ownership token, SlateDB manifest epoch, producer epoch and stream routing epoch. Losing a lease
  must stop authoritative reads, mutations and background side effects.
- For planned transfer, stop admissions, drain accepted commands, close and isolate the old owner,
  then hand off the binding. Resolve the old stream epoch and replay through a verified committed
  boundary before advertising the new owner. Handle interrupted transitions idempotently.
- For unplanned failure, prove exclusion at both WAL and manifest before admitting a replacement.
  A SQL lease or rendezvous assignment alone cannot fence delayed requests. The current adapter
  requires external serialization. If isolation cannot be proved, keep the shard unavailable and
  require controlled recovery. Do not enable unattended failover on a timeout alone.

**Exit:** demonstrate graceful transfer, recovery after abrupt exit and rejection of stale requests.
Verify a partitioned former owner cannot report new success. Document and exercise the controlled
recovery procedure. Unattended takeover requires separate evidence of cross-store exclusion.

### M3.1 — Transparent PM leader forwarding

Any healthy PM control endpoint must accept `View`, `Map`, `Directory`, `Execute` and `Publish`.
Follow the [SM router](../../components/stream-manager/src/router.rs) pattern: the ingress PM
executes locally only with authority, otherwise forwards to the leader. PSs and brokers keep
alternate addresses for connectivity failures, not for discovering the controller. No follower
reads, including for session renewal. The KV data path is unchanged.

- **MySQL:** edit the initial V1 schema in place. Publish stable node ID and reachable peer
  address atomically with the process nonce, term and database-time lease. Cache only remote
  leader hints briefly. Invalidate on redirects or I/O failure. Verify authority in SQL on every
  local execution; a self-hint is not permission to serve.
- **OpenRaft:** discover the current leader from metrics and the configured voting membership.
  Reuse the existing PM consensus listener for control forwarding, without a new Raft-mode port.
  Preserve ReadIndex for reads and committed state-machine application for writes.
- **Transport:** reuse bounded peer connections. Carry cluster, destination, hop count and a
  non-extending deadline. Only ingress follows hints, with a small hop limit. Never recurse from
  a forwarded request. Discard broken or timed-out sockets. Preserve the operation UUID, term,
  expected revision and typed reply exactly. On election gaps or exhausted budget return
  `Unavailable`; do not rewrite a stale command or extend a PS grant.

**Exit:** connect only to a follower on both backends. Verify all five operations, retries,
rejection fidelity and leader changes without switching the client endpoint. Exercise expired
budgets and loop bounds. Keep existing ownership and recovery regressions green.

### M4 — MQTT retained messages

Replace the retained operations in [`MqttStateStore`](../../components/protocol-mqtt/src/store.rs):
put, delete, get, count, list topics, prefix scan and batch get. Keep MQTT behavior in
[`RetainedStore`](../../components/protocol-mqtt/src/retained/store.rs). Remove `broker_mqtt_retained`
from the initial schema and update [test cleanup](../../tests/support/mod.rs). Do not remove
session, QoS, cursor or Will tables. Remove stale retained-index hydration, broadcasts and handlers
if authoritative scans make them unnecessary, including startup and tailer dependencies.

**Data and queries**

- Store the original topic bytes, timestamp, absolute expiry, MQTT metadata, revision and payload
  or immutable blob reference. A zero-length retained publish deletes the retained value. Preserve
  topic case, empty levels, QoS and properties. Count live records for the retained `$SYS` statistic.
- Exact topics route to one range. For `#`, `+` and compound filters, scan only ranges intersecting
  the literal prefix and use the MQTT matcher. Include the parent for `a/#`. Preserve `$` isolation.
  A partial broker-local topic index cannot prove completeness. Stream pages to the delivery path
  with backpressure, rather than collecting every matching payload in a single response.
- Expired values are invisible. Use conditional cleanup against the observed revision, not a blind
  delete by topic. Test an expiring record racing a new retained publish from a different broker.

**Large values**

The [broker default packet limit](../../components/broker-core/src/config.rs) is 16 MiB. A WAL
frame is at most 1 MiB including overhead. Do not silently reduce MQTT support. Inline small values;
for larger values, upload an immutable object before committing its reference. Budget the complete
encoded batch, not just the payload. Keep the threshold configurable within safe bounds.

A failed KV commit may leave an orphan. Use a staging identifier and safe reclamation policy that
accounts for pending writes, ambiguous outcomes, active readers and protected checkpoints. Do not
remove an old object immediately after replacement. A missing referenced object is an error, not
an empty retained value. Ordinary message offsets are not durable references unless the message
retention policy guarantees the required lifetime.

**Publication and recovery**

Audit [QoS 0](../../components/protocol-mqtt/src/session.rs), [QoS 1/2 and SUBSCRIBE](../../components/protocol-mqtt/src/session/handlers.rs),
[retained Wills](../../components/protocol-mqtt/src/will/coordinator.rs) and [`$SYS`](../../components/protocol-mqtt/src/sys_topics.rs).
These paths all touch retained state. Ordinary publication and retained mutation are separate
operations. Today the QoS 2 path can commit its SQL duplicate marker before the retained write.
Do not let a retry interpret an incomplete retained update as a completed exchange.

Define durable intent, stable operation identity, per-topic ordering and the protocol-specific ACK
point before switching handlers. Persist enough information to resume or reconcile an incomplete
operation. Test lost responses and crashes after each step. A late retry must not replace a newer
value or resurrect a deletion. Do not claim atomicity between the message stream, SQL and KV.
This work covers the retained part of these flows, not a rewrite of the entire QoS state machine.

**Exit:** a publisher on broker A and a subscriber on B observe the correct retained state across
replace, delete, expiry, restart and transfer. Wildcard and large-value paths pass interoperability
tests. No retained SQL reads, writes or cleanup dependencies remain.

### M5 — Qualification and operational readiness

- Run PM backend parity tests, PS drain and restart, controller change during each move phase,
  and load-driven whole-range reassignment. Verify a warm route needs no PM or SQL round trip.
- Extend [multi-broker MQTT tests](../../tests/mqtt/unified_and_failover.rs) and the interoperability
  suite. Exercise stale routing, concurrent writers to one topic, duplicate commands, slow shards,
  owner loss, lease loss, unavailable storage, backpressure and restart during blob reclamation.
- Use an independent ledger of acknowledged mutations. Kill the broker before L0 publication,
  restart extent nodes with journals intact and verify recovery. Distinguish this simulation from
  a physical power cut. Confirm a normal business producer can expire on shared nodes while an idle
  WAL producer stays live. Test loss of producer state and the fenced recovery procedure.
- Compare against the pre-change SQL revision on the same hardware and workloads. No runtime SQL
  fallback is needed. Measure local versus remote calls, exact and wildcard subscriptions, churn,
  large values, idle shards and hot topics. Record p50/p95/p99/p99.9, throughput and error rates.
  Separate `await_durable` time from client-visible MQTT latency. Establish target load and budgets
  before measuring. Do not extrapolate the adapter's loopback benchmark to the distributed broker.
- Track ownership changes, retries, conflicts, queue bytes, scan fan-out, WAL suffix size, recovery
  time, blob backlog, object requests, memory and task count per shard. Avoid raw topic labels.
  The WAL adapter currently retains all history. Disable unsafe age-based pruning for required
  ranges, define storage budgets and account for shared-node costs. Do not silently change retention
  for business streams. Document the deployment constraint if WAL retention cannot be isolated.

**Exit:** report test results, capacity limits and performance against the agreed budgets. Verify
zero missing acknowledged mutations under the covered faults, no split batches, no stale-owner
success and no broken retained references. Document recovery steps and outstanding production
limits. Passing M5 is not proof of unlimited retention, automatic takeover or hardware durability.

## 5. Implementation order and deferred work

Deliver M1, M1.5, M2.1–M2.2, then M3, M3.1 and M4–M5. Capture the SQL reference workload before removing retained SQL.
Before M2, settle RPC framing and shard sizing. Before M3, review ownership transitions and the
specific mechanism that excludes the old writer. Before M4, review the retained command state
machine, wildcard scan semantics and large-object lifetime. These decisions do not expand scope.

| Follow-up | Deferred work |
|---|---|
| M6 | MQTT session leases, subscriptions, filter floors, cursors, QoS in-flight records, Will scheduling decisions and shared-subscription cursors. Design parent epoch checks and child updates together. Will bodies and dispatch progress already use KV. |
| M7 | Kafka group offsets and metadata; future SQS-style leases, receipts and deduplication; AMQP unsettled delivery and redelivery state. |
| Later design | Online split/merge, geo-replication and optional standalone PS deployment. |
| Not planned | Public KV endpoint, external SDK, general-purpose distributed transactions, SQL migration tooling or a requirement for dedicated PS or WAL nodes. |

## 6. WAS partition layer and component boundaries

The reference is Calder et al., [Windows Azure Storage: A Highly Available Cloud Storage Service
with Strong Consistency](../papers/windows-azure-storage.pdf), SOSP 2011. Page numbers below refer
to the PDF. Adopt its separation of responsibilities, not a requirement to reproduce its storage
format. The front end decides what a protocol operation means. The PS orders operations on a
range. The PM decides which PS may serve it. SM manages stream placement, not KV ownership.

| WAS reference | Lake Stream implementation decision |
|---|---|
| Sections 2 and 3.3, pp. 2–3 | Brokers authenticate and authorize requests. A partition client caches the map and contacts the active PS directly. |
| Sections 5.1–5.2, pp. 7–8, Figure 4 | The PM maintains non-overlapping ranges and assignments. A PS serves many ranges, possibly from different Object Tables. |
| Lock Service, p. 8 | The PM backend supplies controller leadership and PS serving leases. These are distinct grants. No separate Paxos service is required. |
| Sections 5.3–5.4, pp. 8–9, Figure 5 | One LSM tree per range. The binding and SlateDB manifest locate SSTs, indexes and WAL replay progress. Keep large immutable values outside the row tree. |
| Sections 4.3.3 and 4.7, pp. 6–7 | Establish a stable committed tail before replay. WAS requires three power-safe copies. RF3 `JournalS3` requires primary journal persistence and a secondary RAM quorum, not three durable copies. |
| Section 5.5, pp. 9–10, and Section 8, p. 12 | Move whole ranges based on measured load. Prefer ordered ranges for enumeration and isolation. Do not assume WAS's metadata-only split is available. |

### Workspace and deployment

| Component | Responsibility | Initial deployment |
|---|---|---|
| `components/partition-api` | Shared IDs, range and key definitions, FlatBuffers RPC schema (`partition.fbs`, `"LPKV"`), HMAC framing, operation identity, `snafu-virtstack` errors and versioning. No database or protocol dependencies. | Library |
| `components/partition-client` | Client API, map cache, routing, bounded scan coordination, retries, per-PS persistent TCP connection pooling and local/remote dispatch. | In `lake-broker` |
| `components/partition-server` | PS sessions, assignments, per-range `PartitionStore` instances, persistent FlatBuffers RPC handlers, admission, recovery and resource budgets. | Embedded in `lake-broker` |
| `components/partition-manager` | Table catalog, PS membership, partition map, leases, assignment state machine, scheduler and reconciliation (`PartitionManager` + `PartitionManagerConfig`). | Independent PM binary with multiple candidates and one active controller |
| `components/slatedb-wal` | Per-generation committed log, ordered durability, replay, producer keepalive and conservative retention. | Library used by each `PartitionStore` |
| `components/stream-manager` and `components/extent-node` | Stream and extent placement, replication, journal, sealing and recovery. | Existing shared services |

`broker-core` assembles the client and optional PS runtime. Inject a local dispatcher into the
client so it need not depend on a concrete PS. Both paths validate the same assignment and key
bounds. Keep PM independent of the `stream-manager` crate and keep `partition.fbs` separate from
`components/rpc/flatbuffers/protocol.fbs` (mirroring SM's separate `sm_raft.fbs`). Share genuinely
reusable infrastructure in `common::config` (`MysqlConfig`, `RaftConfig`, `RocksDbConfig`) and
`snafu-virtstack` error conventions, not SM domain commands. Moving PS into a standalone process
later should not change the client API.

## 7. Object Tables, partition keys and ranges

**The transaction unit, movable unit and host are different.** An Object Table is an ordered logical
collection. An atomic group is `(TableId, Namespace, PartitionKey)`. A RangePartition covers many
consecutive groups. A PS incarnation hosts zero or more RangePartitions. Never bisect a group.

| Object Table | PartitionKey | RowKey examples |
|---|---|---|
| MQTT retained (M4) | Full topic bytes within a scope, separating system topics | Current record, persistent guard, operation receipt |
| MQTT Wills | Client ID, namespace 3 | Body and dispatch progress per UUID, operation receipts |
| MQTT sessions (M6) | Client ID | Session root, subscription filter, cursor, packet exchange, active Will reference |
| Kafka groups (M7) | Group ID | Group metadata, topic and partition offset |
| SQS-style queues (future) | Queue or explicit queue bucket; FIFO group where required | Message, deadline index, receipt and deduplication record |
| AMQP (future) | Queue or link identity according to settlement scope | Delivery incarnation, unsettled record and retry index |

Protocol adapters choose the logical group. Use row kinds for related entities that must commit
together. For example, a session epoch check and cursor advancement share a group. A batch across
two client IDs must fail even if both clients reside on the same PS and in the same range.

### Ordered encoding and routing example

Use a versioned, order-preserving encoding for `(TableId, Namespace, PartitionKey, RowKey)`.
Place the row kind inside `RowKey`. Use fixed-width big-endian integers and unambiguous escaped
byte components. A length-first string encoding can misorder topics. Store the routing components
in the physical key so a future split can recover the logical group from a scan. Bind receipts to
that group and the request ID. Never split a row from its retry receipts or conditional guards.

Within one retained table and namespace, consider the following static partition map:

```text
Partition   Inclusive start   Exclusive end     Serving PS
101         -infinity         factory/          PS-A
102         factory/          home/             PS-B
103         home/             vehicle/          PS-C
104         vehicle/          +infinity         PS-A
```

`factory/7/temp` routes to 102. `factory/+/temp` scans the literal `factory/` prefix on 102 and
applies MQTT matching. `factory/#` must also consider the exact topic `factory`, which falls in
101. A leading wildcard may touch every range. `home/` belongs to 103, never 102. Moving 102 from
PS-B to PS-C changes only its assignment, not its ID, range, data path or generation.

Keep map entries sorted by lower bound. For each table, cover the complete ordered routing domain
without gaps or overlaps. Represent infinities explicitly, not as user keys. Test empty components,
embedded zeroes, all-`0xff` suffixes and prefix successors. Monitoring and a future table-specific
bucketing policy can mitigate sequential hotspots. Do not hash every table by default or change a
live table's key scheme in place.

## 8. Partition Manager metadata and backend parity

Follow the [StreamManager metadata facade](../../components/stream-manager/src/metadata.rs) and
[controller](../../components/stream-manager/src/controller/mod.rs) patterns. One PM deployment
selects one durable backend, independently of SM. Both backends expose the same conditional
commands, errors, revision ordering and recovery guarantees. The PM is not on the normal KV path.

| Concern | MySQL / OceanBase | OpenRaft + RocksDB |
|---|---|---|
| Isolation | Dedicated `partition_manager` table, independent connection pool and initial V1 schema (`MysqlConfig` aligns with SM's `MYSQL_*` defaults; set a dedicated `mysql_database` for full schema isolation). | One PM group per cluster, not per range. Separate group identity, peers, ports, log, RocksDB directory, snapshots and membership. Start with three voters across failure domains. |
| Leadership | Acquire and renew a controller lease using database time and a monotonic generation. Validate both in the transaction that changes metadata. | Elect through OpenRaft. Submit conditional commands through the leader. Reject superseded controller commands during apply. |
| Map update | Lock the table revision and affected ranges in a consistent order. Atomically update ownership, operation state and revision. | Apply one deterministic command and atomic RocksDB batch, including last-applied progress. Persist membership and unfinished work in snapshots. |
| Authoritative read | Use the authoritative primary and a consistent view. A failover must not roll back acknowledged grants. | Use ReadIndex or an equivalent proven linearizable read. Never grant from a stale follower view. |
| Operational impact | Simplest first backend; sharing a SQL host does not isolate physical failures. | Independent control-plane availability. The broker still depends on SQL for other domains. |

Use the SM [MySQL lease implementation](../../components/stream-manager/src/metadata/mysql/node_metrics_and_lease.rs),
[Raft backend](../../components/stream-manager/src/metadata/raft/mod.rs) and
[state machine](../../components/stream-manager/src/metadata/raft/state_machine.rs) as references.
Do not share their leadership row, Raft commands, column families or snapshot format. Use a new
PM initial schema, edited in place during development. No broker-to-PM foreign keys or migrations.

### Logical records

| Record | Durable information |
|---|---|
| `object_table` | Table ID, namespace rules, key and value codecs, partition policy and map revision. |
| `range_partition` | Immutable partition ID, table ID, ordered bounds, storage generation and binding reference. |
| `partition_server` | Server ID, boot incarnation, endpoint, topology and drain state. Track live load separately. |
| `partition_server_lease` | Session ID, incarnation, generation, grant and revocation evidence. |
| `partition_assignment` | Current owner and incarnation, assignment epoch, lifecycle and provisional destination. |
| `partition_transition` and `partition_transition_event` | Operation ID, expected revision, phase, source, target, fence evidence, recovery progress and outcome. |
| `partition_schedule_intent` | Durable, retryable placement decision with a guard against stale controller work. |
| `partition_manager_leadership` | Controller identity, generation and lease in SQL mode. Raft uses consensus leadership instead. |

Persist intent before external work. Never hold SQL locks over PS RPCs or issue network calls
inside Raft apply. Replicate decisions rather than consulting each replica's wall clock during
apply. If the PM crashes between a successful RPC and recording its result, reconcile by operation
ID and observed state. A lost response does not authorize repeating a destructive transition.

## 9. Request routing, leases and partition transfer

### Front-end and PS contract

1. Look up the range in the client's cached map. On a miss, fetch the covering range from PM.
   Install deltas in revision order. Refresh the snapshot after a gap. An unrelated map change
   need not invalidate an otherwise current assignment.
2. Send the logical key, partition ID, storage generation, assignment epoch, intended PS incarnation,
   operation ID, command and deadline to the owner. Authenticate internal RPCs. Route locally only
   through the same PS validation path. Warm requests require no PM lookup or consensus proposal.
3. The PS checks the live serving grant, expected owner, bounds and command scope. It executes the
   mutation and waits for durability before success. Reject stale reads as well as stale writes.
   Never serve an authoritative read from an unverified local cache or lagging reader.
4. On `NotOwner`, `StaleEpoch` or `PartitionMoving`, refresh the affected route and apply bounded
   retries with the original identity. Distinguish conflicts, absent keys, unknown outcomes and
   unavailability. Never fall back to SQL for a domain owned by the partition layer.

For scans, visit intersecting ranges in order. Bind continuation state to the logical query, read
time, generation, range and last examined key. M1 invalidates a cursor after a mutation or reopen.
Initially return explicit invalidation and restart rather than pretend a move preserves a snapshot.
Before M4, specify how a restarted subscription scan avoids duplicate delivery or starvation.

### Two kinds of authority

A leader generation authorizes PM control decisions. A PS session lease plus a current partition
assignment authorizes data access. A PS may keep other assignments when it releases one range.
Map revision, controller generation, PS incarnation, assignment epoch, storage generation, SlateDB
manifest epoch, producer epoch and stream epoch are distinct. Never narrow a PM token to fit a
producer epoch or use the current extent primary as the partition owner.

The invariant is **at most one serving PS per range**. Zero is legitimate while recovering.
Use conservative stop deadlines and specify clock uncertainty, pauses and renewal failures for
any lease scheme. The next PM leader must honor previous grants until they are provably invalid.
During a PM outage, allow service only under a demonstrably valid existing grant. No new grants.

### Durable lifecycle and handoff

| Phase | Action and required evidence |
|---|---|
| `Unassigned → Assigning` | PM durably chooses an eligible PS incarnation under an operation ID and a fresh assignment epoch. This is not a serving grant. |
| `Serving → Draining` | For a planned move, reject new work, drain admitted requests and stop background effects. Flush to L0 when useful to shorten replay; flushing only the WAL does not shorten it. Close and relinquish the range. |
| `Draining → Offline` | Record the old owner's release and verify isolation. Retain the original binding. Do not copy SSTs or allocate a new WAL for a move. |
| `Serving → Fencing` | For failure, block promotion until stale-owner exclusion and the outcome of earlier appends are established. A missed heartbeat is not sufficient. |
| `Offline` or safely fenced `→ Assigning → Loading` | The target verifies its provisional assignment, opens the existing generation, resolves the stream epoch through SM and loads the active manifest and WAL. |
| `Loading → Serving` | The target reports readiness tied to its operation ID, epoch and incarnation. PM conditionally commits the serving grant and route. The PS verifies the grant before serving. |
| `Loading → Failed` | Preserve evidence on a missing binding, replay gap or lost ownership. Reconcile through a new guarded attempt, never by silently provisioning an empty database. |

A partitioned PS may retain access to extent nodes and object storage after losing contact with PM.
Treat this as the critical failure case. Before unattended takeover, prove that earlier WAL writes
cannot cross the new manifest claim, earlier manifest writes cannot cross the new WAL grant, and
stale reads, compactions and cleanup cannot continue. Resolve any delayed writes through a stable
committed boundary. Require persistent enforcement across stream failover, restart and producer
expiry. Until then, only controlled moves with verified isolation are allowed.

The [WAL initializer](../../components/slatedb-wal/src/lib.rs) runs after the SlateDB manifest
claim. Its producer epoch and committed fence offset assist replay but do not by themselves close
that interval. Evaluate an earlier ownership barrier before opening the database. Do not treat a
PM backend choice, including Raft, as a substitute for that barrier.

## 10. Scheduling, future range changes and acceptance tests

### Move first, split later

Collect transactions per second, pending requests, throttles, CPU, network bytes, latency, data
size, replay bytes and compaction backlog per range and PS. Include total memory, cache use and
background tasks across the PS. Account for the broker load on the same host. Keep telemetry out
of the per-write metadata path. Bound concurrent moves and loads, use cooldowns and require a
sustained improvement before moving a range back.

- **Move (M3–M5):** when a PS is overloaded but its ranges are individually manageable, move
  whole ranges to eligible PSs with spare capacity. Prefer targets in healthy failure domains.
  Keep the same storage generation. A checkpoint before transfer is a replay optimization.
- **Split (future):** if one range is hot or too large, the PM decides whether to split. The PS
  proposes a boundary from observed key load and size. A single hot atomic group cannot be split
  without changing protocol semantics. Use admission limits or redesign that group's key scheme.
- **Merge (future):** combine adjacent cold ranges of the same table to bound open databases,
  WAL streams and metadata. Do not merge unrelated tables or change a logical transaction boundary.

WAS uses `MultiModify` to share or concatenate extents. Our row data lives in SlateDB SSTs and
independent WAL streams have unrelated offsets. Neither raw WAL concatenation nor an ordinary
clone implements a correct repartition. For a future offline split, quiesce and fence the parent,
materialize a consistent view into two fresh generations, and copy receipts with their groups.
Preserve revision floors and protect referenced blobs. Verify both children before atomically
replacing the parent map entry. Retain old resources until all checkpoint and restore obligations
expire. A merge must also reconcile revision and receipt histories. Evaluate copy-on-write SST
sharing only after reference tracking and cleanup are specified.

### Failure cases for sign-off

| Scenario | Required observation |
|---|---|
| PM leadership changes during provision, drain, fence or publication | A new leader resumes the recorded operation. No stale completion publishes a route or activates a second owner. |
| Old PS loses PM connectivity but still reaches WAL and object storage | No competing promotion without exclusion. The old PS stops authoritative reads, writes and side effects when its grant is invalid. |
| Old request arrives after a move, or a reply is lost after commit | Stale authority is rejected. The original ID returns the recorded result at the new owner without repeating the mutation. |
| Broker has a stale map or misses delta revisions | Refresh and retry within deadline. Never return an empty result for an unavailable range. |
| PS restarts with a reused address, or readiness arrives from a previous boot | The incarnation mismatch prevents renewal, readiness publication and service. |
| WAL tail is unresolved, storage generation differs or replay has a hole | Reject activation and preserve evidence. No silent stream creation, truncation or fallback. |
| One PS hosts ranges from multiple tables | Moving one range leaves unrelated assignments and their grants intact. Per-PS budgets limit interference. |
| Topic filter spans a boundary or an owner moves between pages | Include the exact parent where required. Return complete results according to the scan contract or explicitly invalidate the cursor. |
| Same command traces on MySQL and Raft | Equivalent map revisions, ownership decisions, conflict results and recoverable transition outcomes. |

**M1.5 implementation:** [ordered partition API](../../components/partition-api/src/lib.rs),
[local engine](../../components/partition-server/src/store.rs) and
[broker client and recovery instructions](../../components/partition-client/README.md). The client serves
one externally isolated local range.

**M2.1 implementation:** [Partition Manager](../../components/partition-manager/README.md) (`PartitionManager`)
selects MySQL or an independent OpenRaft + RocksDB group via `PartitionManagerConfig` (sharing
`MysqlConfig`, `RaftConfig` and `RocksDbConfig` with `StreamManagerConfig` in `common::config`).
The logical metadata records in section 8 share one bounded, atomically persisted catalog. A PM
leader change does not change the serving PS.

**M2.2 implementation:** [broker wiring](../../components/broker-core/src/partition.rs),
[range host](../../components/partition-server/src/host.rs) and
[cached client](../../components/partition-client/src/router.rs). PS data-plane RPCs use FlatBuffers
([`partition.fbs`](../../components/partition-api/flatbuffers/partition.fbs)) framed with
domain-separated HMAC-SHA256 over persistent pooled TCP connections (4 lanes per PS endpoint,
transparent read reconnect on idle socket drop, and `snafu-virtstack` virtual stack traces across
`partition-api`, `partition-server`, `partition-client`, `partition-manager` and `broker-core`).
Distributed scans visit one intersecting range per page. A warm request does not call PM.

**M3 implementation:** [controlled handoff](../../components/partition-manager/README.md#controlled-handoff)
uses a durable per-range process claim, local serving deadlines and a persisted transfer operation.
Withdrawal precedes release. The target seals the WAL epoch and checks the committed replay floor
before activation. An expired grant cannot authorize a replacement. After a crash, require actual
external isolation of both stores and explicit operator confirmation. No unattended takeover.

**M3.1 implementation:** the [PM router](../../components/partition-manager/src/router.rs) accepts
all five control operations at any healthy PM endpoint using length-prefixed FlatBuffers frames
(`PmControlRequest`/`PmControlReply` on ingress and `PmForward`/`PmAnswer` on pooled peer lanes;
OpenRaft's internal peer RPCs remain separate). MySQL publishes the leader's peer address with its
lease. OpenRaft reuses the voter port. Both [failover tests](../../components/partition-manager/tests/backends.rs)
verify that a surviving follower continues serving the same client endpoint after leadership changes.

**M4 implementation:** [`RetainedStore`](../../components/protocol-mqtt/src/retained/store.rs) stores
retained records directly in the partition KV layer (`TableId(1)` default; `NS_NORMAL = 1`,
`NS_SYSTEM = 2` for `$` isolation; `PartitionKey = exact topic bytes`; `RowKey = b"r"`) with
versioned value encoding, full WAL batch preflight against the 1 MiB frame limit, exact single-range
reads, literal-prefix multi-range wildcard streaming with `Receive Maximum` backpressure and
`StaleCursor` restart from `[last_seen_topic, 0x00]`, live counting for `$SYS/broker/retained/count`,
and conditional expired cleanup. Removed `broker_mqtt_retained`, the local
topic index, startup hydration and `MeshMsg::RetainedChanged`. QoS 2 (`broker_mqtt_qos2_in` 3-stage
`Reserved -> Published -> Completed`) and retained Wills (KV progress) persist a durable
`RetainedIntent` (`op_id`, fixed timestamp, observed guard revision) before mutating KV. The
guard row `b"v"` is updated in the same batch as every retained mutation. It survives deletion
and expiry; scans and counts ignore it. A receipt protects a committed operation, whereas the
guard also protects an uncommitted intent if a later put and delete leave the value absent.
Large-value (> 1 MiB) external object offload is deferred (AWS IoT Core caps payloads at 128 KiB,
and LakeStream plans larger extent / `RecordBatch` capacity); oversized retained publishes return
`PACKET_TOO_LARGE` without harming the shard.

**Will storage before M6:** [`WillStore`](../../components/protocol-mqtt/src/will/store/mod.rs)
uses the same object table with namespace 3. One atomic group is the exact ClientID bytes.
Rows `b"b" || UUID` and `b"p" || UUID` store the immutable body and mutable progress; both
use binary UUIDs and no TTL. A new generation cannot collide with work from a deleted session,
even if the SQL epoch restarts. Preflight the entire two-row WAL frame, including escaped keys,
revision and receipt, as well as the eventual retained mutation.

SQL reserves `Staging` before the conditional KV batch. Session transactions attach `Armed`
work, schedule `Waiting` or detach `Ready`/`Cleanup`. The SQL work index discovers deadlines;
namespace scans are for orphan reconciliation only. A KV claim fences progress updates, not
in-flight appends to other streams. `Pending → Prepared → Routed → Done` preserves one publish
time and retained intent across claim changes. Conditional pair deletion precedes SQL cleanup.
For failure windows and deployment prerequisites see [Will cutover](mqtt-testing.md#will-qualification-and-cutover).

**M5 implementation & qualification:**
- **WAL retention & replay:** [`slatedb-wal`](../../components/slatedb-wal/src/lib.rs) recovers and
  replays strictly from `manifest.replay_after_wal_id + 1`, tolerates `trim_offset > 0` once
  flushed extents age out under StreamManager's standard age-based retention, and fails closed with
  `WalError::WalTruncated` if `trim_offset` ever passes `replay_after_wal_id + 1` or any pinned
  checkpoint range. [`PartitionServer`](../../components/partition-server/src/host.rs) runs
  dirty-only periodic L0 memtable flushes (`HostConfig::l0_flush_interval_secs`, default `300s`)
  and flushes dirty memtables on graceful drain (`Retiring::drain`), keeping idle shards at zero
  L0 SST writes while bounding replay and advancing `replay_after_wal_id` well ahead of
  `metadata_retention_secs`. Keep `metadata_retention_secs` well above `l0_flush_interval_secs`
  plus the maximum offline recovery window.
- **Load-driven reassignment & observability:** [`RangeBalancer`](../../components/partition-manager/src/scheduler.rs)
  plans guarded whole-range `Change::BeginMove` transitions with concurrency limits, per-range
  cooldowns, sustained-sample gating, anti-oscillation improvement thresholds, and failure-domain
  preference. [`BrokerContext::render_prometheus`](../../components/broker-core/src/lib.rs)
  exports lock-free client routing, embedded PS, per-shard `await_durable` vs client-visible
  retained latency, recovery duration/WAL floor, queue bytes, scan fan-out, and ownership metrics
  without raw topic labels.
- **Qualification suites:** PM backend parity across controller leader changes at every move phase
  (`BeginMove`, `Release`, `Claim`) plus multi-table isolation on both MySQL and 5-voter OpenRaft
  ([`backends.rs`](../../components/partition-manager/tests/backends.rs)); multi-broker MQTT
  qualification ([`partition_qualification.rs`](../../tests/mqtt/partition_qualification.rs))
  covering warm zero-PM routing, 6-way concurrent hot-topic writes, `Receive Maximum` backpressure,
  load-driven reassignment, PM outage + serving-grant expiry fencing, shared-node business producer
  expiry vs WAL keepalive, and pre-L0 ExtentNode journal restart + fenced recovery against an
  independent ledger; Eclipse Paho v3.1.1 (11/11), Paho v5.0 (27/27), and Rust MBT suites green.
- **Measured distributed release benchmark** ([`mqtt_retained_bench.rs`](../../examples/mqtt_retained_bench.rs),
  2 brokers, 3 ranges, RF2 `JournalS3` WAL, 0.00% errors, 0 warm PM refreshes, 0 idle L0 flushes):
  - Local / remote QoS 1 retained `PUBLISH` (1 KiB): `267.4` / `239.6 ops/s`, `p50 = 2.71 / 2.89 ms`
    (separated `await_durable` avg `2.80–2.88 ms`, remote RPC delta `~0.17 ms`).
  - Exact local / remote `SUBSCRIBE` (1 KiB): `10,909` / `6,413 ops/s`, `p50 = 0.090 / 0.149 ms`,
    `p99 = 0.128 / 0.216 ms`.
  - Wildcard `SUBSCRIBE` (`factory/+/temp` 32 topics / `factory/#` 34 topics across 2 ranges):
    `950` / `921 ops/s`, `p50 = 1.03 / 1.07 ms`, `p99 = 1.39 / 1.36 ms`.
  - 4-way hot-topic contention (1 KiB): `387.2 ops/s`, `p50 = 9.47 ms`; 64 KiB / 128 KiB remote
    writes: `p50 = 5.14 / 6.95 ms`, `p99 < 10 ms`.
- **Recovery procedure & production limits:** Planned moves use `Change::BeginMove` (drain + L0
  flush -> `Release` -> `Claim` -> WAL seal + replay -> `Ready`). **Automatic PS failover** is
  enabled by default (`[failover] enabled = true` in `conf/partition-manager.toml` and
  `PartitionSpec::managed_failover = true`) so PM automatically recovers ranges on `JournalS3` or
  intact `S3` without manual `ConfirmIsolation` using pre-open two-store fencing (see
  [`automatic-ps-failover.md`](automatic-ps-failover.md)); legacy or opted-out generations
  (`managed_failover = false`) retain manual `Change::ConfirmIsolation`:
  - **Protocol & WAL fencing:** PM persists a strictly increasing single-use `u64` `writer_token`
    and monotonic `recovery_floor` per generation (`BeginFailover` -> `grant_expiry_wait_ms` wait ->
    `GrantFencing` (`Exclusion::AutoFencing`) -> `Claim` -> SM `FenceWalWriter` compare-and-advance
    -> `RecordWalFence` -> SlateDB conditional `EpochClaim::AssignIfGreater(writer_token)` +
    `CompactorBuilder::with_expected_epoch(observed)` -> post-open manifest & compactions
    verification -> `Ready`). ExtentNodes enforce exact `writer_token` equality on every managed
    append path before producer deduplication; StreamManager prohibits `AutoAllUnknownStream` silent
    truncation and `StorageClass::Memory` on managed WAL streams and persists sticky `wal_data_loss`
    on any manual data-loss repair.
  - **Timing & clock assumptions:** `grant_expiry_wait_ms` defaults to `6000 ms` (`5000 ms` PS
    serving `GRANT` + `1000 ms` monotonic clock-drift margin). Both the unseen-owner grace period
    and the grant-expiry wait reset on PM leadership change.
  - **Rollout, monitoring & manual fallback:** Roll out by enabling `[failover] enabled = true` on
    PM and provisioning (or offline-enrolling via `Change::SetManagedFailover`) ranges with
    `managed_failover = true` on `JournalS3` or intact `S3`. Monitor
    `PartitionManager::failover_metrics()` (`recovery_attempts_total`, `fencing_grants_total`,
    `retargets_total`, `recoveries_completed_total`, `last_recovery_duration_ms`,
    `active_recoveries`, `blocked_no_spare_total`, `blocked_legacy_total`,
    `blocked_storage_incompatible_total`, and per-partition `blocked_partitions`). Operator
    `Change::ConfirmIsolation` remains available for legacy ranges or hard-blocked recovery cases.
  - Process-restart journal tests do not prove hardware power-cut durability or unlimited offline
    retention beyond `metadata_retention_secs`. Large retained values (`> 1 MiB` WAL frame) and
    online split/merge remain deferred.

**M6a + M6b + M6c implementation (Zero-SQL `protocol-mqtt`):**
- Added partition-engine primitives `Mutation::check` (`MutationAction::Check`, zero WAL data bytes),
  `Scan::RowRange`, and bounded 48-byte idempotency receipt retention (`receipt_ttl_ms`, default 1 h,
  via SlateDB `Ttl::ExpireAfterMillis` + read-time expiry).
- Relocated all per-`ClientID` MQTT session state into `NS_SESSION = 4` ([`session_store/mod.rs`](../../components/protocol-mqtt/src/session_store/mod.rs),
  O(1) generation-scoped Clean Start with bounded purge and 512 KiB chunked outbound QoS 1/2 inflight),
  shared-subscription cursors into `NS_SHARE_CURSOR = 5`, and all Will/owner/expiry/purge secondary
  discovery queues into `NS_INDEX = 6` ([`index_store.rs`](../../components/protocol-mqtt/src/index_store.rs)).
- Removed `sqlx` from `components/protocol-mqtt/Cargo.toml` and deleted all `broker_mqtt_*` tables
  from `V1__broker_initial_schema.sql` (see [`mqtt-metadata.md`](mqtt-metadata.md)). Verified with 51/51 zero-MySQL
  unit tests, 43/43 `--test mqtt` integration tests, 5/5 `--test mqtt_interop` (Paho v3.1.1/v5.0 +
  Rust MBT), single-host loopback [`mqtt_session_bench.rs`](../../examples/mqtt_session_bench.rs),
  and 3-host RF=3 cluster benchmarks [`mqtt_cluster_bench.rs`](../../examples/mqtt_cluster_bench.rs)
  (0 errors across B1–B7; `JournalS3`: `17,346 ops/s` 64w QoS 1 / `2,515 ops/s` 288-client Will burst;
  `S3`: `64,738 ops/s` 64w QoS 1 / `0.68 ms` cross-host E2E p50 — see
  [`../testing/profiling-mqtt.md`](../testing/profiling-mqtt.md)). Also updated
  `partition-server`'s `parse_and_resolve_store` to forward scheme-scoped `AWS_*`/`GOOGLE_*`/`AZURE_*`
  environment variables via `object_store::parse_url_opts` for multi-host `s3://` range bindings.

**Approved M1–M6 + Automatic PS Failover scope complete.** Follow-up work: M7 (Kafka/queue state).

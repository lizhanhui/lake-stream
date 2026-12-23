# Broker KV integration

**Approved scope:** `feat/broker-integration` covers M1–M5. Broker KV is an internal storage
primitive for protocol implementations. It has no public API, client SDK or external KV listener.
MQTT retained messages are the first consumer. M6 and M7 are follow-up work, not merge criteria.

**Status:** implementation plan, 2026-12-23. The scope is agreed. The architecture below is the
proposed implementation; shard sizing, payload thresholds and performance budgets need validation.
See the [WAL design](slatedb-wal.md) and [current adapter contract](../../components/slatedb-wal/README.md).
This plan supersedes the earlier SQL shadow and migration proposal for this development branch.

## 1. Storage boundaries

A message log answers “what follows this offset?” A retained subscription needs “what is the latest
unexpired value for this topic?” Provide both operations in the broker without replaying the message
log for each lookup or relying on the RAM of the broker that served the publisher.

| Authority | Responsibility on this branch |
|---|---|
| `PartitionLogManager` and Lake Stream | Ordered message publication, fetch and delivery offsets. |
| Broker KV and SlateDB | Mutable broker state. Initially only MQTT retained records and their indexes, revisions and retry metadata. |
| MySQL / OceanBase | Membership, KV shard directory and ownership, catalog, ATG, exchanges, bindings, authentication and authorization. Existing protocol state outside M4 stays here. |
| Object storage | SlateDB SSTs and manifests, immutable large retained values and Lake Stream's own extent objects, in separate namespaces. |

Breaking changes are acceptable. Prefer readable code and consistent terminology over compatibility
wrappers. Maintain one authority per state domain. Edit the [initial SQL schema](../../components/broker-core/migrations/V1__broker_initial_schema.sql)
in place. Use fresh databases and fixtures. Do not add a V2 migration, historical backfill, dual
writes, fallback reads or permanent SQL/KV backend switches.

## 2. Architecture

```text
MQTT (first consumer)                     Future protocol adapters
             |                                      |
             +-------------- BrokerContext ---------+
                         /                \
            PartitionLogManager         BrokerKvStore
                     |                        |
              Message streams          Logical shard router
                                      /                  \
                              Local owner          Internal RPC to owner
                                      \                  /
                                       Shard executor
                                             |
                                      Embedded SlateDB
                                     /                \
                          Lake Stream WAL         Object storage
```

Run owners inside existing broker processes. WAL and business streams share extent nodes. Each
logical shard has one writable SlateDB instance, one private WAL stream per database generation,
one object prefix and one active ownership epoch. No separate KV tier or dedicated WAL nodes.
SQL and StreamManager must remain independently bootstrappable without Broker KV.

Create a `components/broker-kv` workspace member. Keep the storage API, codec, local executor,
routing, ownership, transport, errors, configuration and metrics together. Group related modules
as needed rather than creating a file per operation. Let `broker-core` construct the service,
provide membership and transport dependencies, and expose its handle through
[`BrokerContext`](../../components/broker-core/src/lib.rs). Avoid a reverse dependency on
`broker-core`. Keep topic matching, retained semantics and MQTT packet handling in `protocol-mqtt`.

### Placement and identity

- Start with 64 logical shards as a sizing hypothesis. Configure the count at creation, persist it
  with the routing algorithm version and reject incompatible opens. Measure idle cost before fixing
  the default. Broker joins move ownership, not the mapping from keys to logical shards.
- Hash a stable routing key into the fixed shard set. Use rendezvous hashing over live brokers to
  choose the preferred host. The [broker registry](../../components/broker-core/src/cluster.rs)
  gives placement advice, not permission to write. SQL records the actual owner and incarnation.
- Persist shard ID, database generation, stream ID, expected RF and class, object prefix, owner,
  lease expiry, fencing epoch and transition state. Provision conditionally. Reconcile partially
  created resources on restart; never silently replace a missing stream or reset a generation.
- Start with RF3 `JournalS3`, one outstanding append RPC and a configurable limit of 1–5.
  Preserve the adapter's five-entry retry budget. Keep the WAL producer alive well below the
  shortest node expiry. Do not disable business-producer expiry or renew by changing producer ID.

## 3. Internal KV contract

Separate the routing key from the physical key. A future session, subscription, packet exchange
and cursor could all route by client ID while using distinct physical keys. For retained state,
route by the full topic in its namespace. The typed protocol adapter derives both keys so that two
callers cannot accidentally put the same logical record on different shards.

Use a versioned binary key layout with explicit namespace and record kind. Encode components
unambiguously. Keep the final topic bytes bytewise sortable for prefix scans. Do not interpret a
slash in a topic as a storage delimiter. Keep the value codec version separate from the key codec.

| Operation | Required semantics |
|---|---|
| `get`, `multi_get` | Return live values and revisions. Group reads by shard, preserve request order, distinguish missing keys from unavailable shards. |
| `put`, `delete`, `write_batch` | Acknowledge only after durability. One batch is atomic on one shard; reject mixed-shard batches before mutation. |
| `put_if_absent`, `compare_and_set`, `delete_if_version` | Check and mutate under one owner transaction or serialized command. A conflict is not a storage failure. Never reuse a revision after delete and recreate. |
| `scan_prefix`, `scan_range` | Support ordered, bounded pages with byte and item limits. Bind continuation tokens to the range, shard generation and position. Explicitly reject stale tokens or restart the scan. |
| TTL | Persist an absolute expiration time. Exclude expired records from all read paths at the chosen read time. Cleanup must not delete a newer revision. |

One shard provides the atomicity boundary. No distributed transactions or global snapshot across
shards. Use one read time for expiry filtering within a logical query. Define the page consistency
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
- Implement the contract above. Start with serialized conflicting operations. A read followed by
  an unlocked `WriteBatch` is not a conditional mutation. Preserve batching for independent commands
  only when their completion order is correct.
- Validate encoded size before calling SlateDB. Exceeding the adapter's 1 MiB frame limit can shut
  down the database. Include keys, metadata, timestamps, revisions and retry records in the budget.

**Exit:** point reads, ordered scans, expiry and same-shard batches pass reference-model tests.
Concurrent conditional updates have one winner. Invalid input leaves the shard usable. Crash and
reopen before L0 publication preserves acknowledged operations without replaying external effects.

### M2 — Distributed access

- Add the shard directory to the initial SQL schema. Route operations through `BrokerContext`.
  Resolve the owner locally when possible and use internal request-response RPC otherwise.
- Reuse transport infrastructure where practical. The current [mesh](../../components/broker-core/src/mesh.rs)
  sends notifications; successfully enqueuing a message is not an acknowledgment from the owner.
  Specify request IDs, owner epochs, deadlines, bounded payloads and typed replies. Reject stale
  routes. Refresh and retry only with the original operation identity.
- Route authoritative reads to the active owner. Reject unavailable shards rather than returning
  missing records or silently consulting a stale replica. Do not expose KV commands to clients.

**Exit:** two brokers see the same acknowledged state through local and remote paths. Dropped
replies, duplicated requests, stale routes, overload and unavailable owners have explicit outcomes.
Use fixed, non-overlapping owners for this milestone; automated takeover is not yet safe.

### M3 — Ownership, transfer and recovery

- Use conditional SQL ownership updates and monotonic epochs. Distinguish broker incarnation,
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

### M4 — MQTT retained messages

Replace the retained operations in [`MqttStateStore`](../../components/protocol-mqtt/src/store.rs):
put, delete, get, count, list topics, prefix scan and batch get. Keep MQTT behavior in
[`RetainedStore`](../../components/protocol-mqtt/src/retained.rs). Remove `broker_mqtt_retained`
from the initial schema and update [test cleanup](../../tests/support/mod.rs). Do not remove
session, QoS, cursor or Will tables. Remove stale retained-index hydration, broadcasts and handlers
if authoritative scans make them unnecessary, including startup and tailer dependencies.

**Data and queries**

- Store the original topic bytes, timestamp, absolute expiry, MQTT metadata, revision and payload
  or immutable blob reference. A zero-length retained publish deletes the retained value. Preserve
  topic case, empty levels, QoS and properties. Count live records for the retained `$SYS` statistic.
- Exact topics route to one shard. For `#`, `+` and compound filters, fan out bounded scans, narrow
  by literal prefix and use the MQTT matcher. Include the parent for `a/#`. Preserve `$` isolation.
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
[retained Wills](../../components/protocol-mqtt/src/will.rs) and [`$SYS`](../../components/protocol-mqtt/src/sys_topics.rs).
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

Deliver M1 through M5 in order. Capture the SQL reference workload before removing retained SQL.
Before M2, settle RPC framing and shard sizing. Before M3, review ownership transitions and the
specific mechanism that excludes the old writer. Before M4, review the retained command state
machine, wildcard scan semantics and large-object lifetime. These decisions do not expand scope.

| Follow-up | Deferred work |
|---|---|
| M6 | MQTT session leases, subscriptions, filter floors, cursors, QoS in-flight records, delayed Wills and shared-subscription cursors. Design parent epoch checks and child updates together. |
| M7 | Kafka group offsets and metadata; future SQS-style leases, receipts and deduplication; AMQP unsettled delivery and redelivery state. |
| Not planned | Public KV endpoint, external SDK, general-purpose distributed transactions, SQL migration tooling or dedicated KV/WAL nodes. |

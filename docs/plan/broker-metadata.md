# Broker metadata through Partition Manager

**Status:** Proposed design, not implemented. Baseline: `0165a2f3`. Names in code blocks and RPC tables below are proposed unless marked existing. All paths are repository-relative unless a component is named.

**Goal:** A broker must be able to start, serve, fail over and recover without a database URL, credentials, schema privileges, or a database driver. Only Stream Manager (SM) and Partition Manager (PM) may depend on MySQL or OpenRaft + RocksDB. PM owns broker metadata using its selected backend, independent of SM's selection.

**Reading guide:** [Boundaries](#1-ownership-and-implementation-boundaries) · [RPCs](#2-rpc-contract-and-consistency) · [Storage](#3-durable-model-and-backend-parity) · [Membership](#4-registry-time-and-bootstrap) · [Topics and ATG](#5-topics-bindings-and-adaptive-routing) · [Kafka](#6-kafka-groups-offsets-and-producer-ids) · [MQTT and SQS](#7-mqtt-route-checkpoints-death-retention-and-sqs) · [Cutover](#8-dependency-and-deployment-cutover) · [Work packages](#9-implementation-checklist) · [Acceptance](#10-verification-and-exit-criteria)

## What still depends on MySQL

- Every listener combination, including SQS-only, opens MySQL, migrates, then registers the broker before embedded Partition Server (PS) enrollment (`components/broker-core/src/lib.rs:119-206`). Readiness also runs SQL (`components/broker-core/src/metrics/health.rs:17-41`). Replacing the connection alone would leave SQL throughout the services below.
- `components/broker-core/Cargo.toml:19-21` directly imports SQLx, Refinery and mysql_async. `components/common/Cargo.toml:12-18` adds unconditional SQLx and optional RocksDB; `components/common/src/errors.rs:219-229` exposes a driver error. The root package builds the broker **and** depends on SM, with SQLx and PM in dev-dependencies (`Cargo.toml:116,175,197`).
- PM currently exposes placement, PS enrollment and heartbeat operations, not broker metadata (`components/partition-api/src/control.rs:371-408`). `Catalog::apply` clones placement state, advances its revision and caps it at 2 MiB (`components/partition-manager/src/model/mod.rs:60-120`). MySQL rewrites a singleton JSON catalog; Raft persists a whole state image. Broker offsets, membership and route traffic must not expand or invalidate that map.

## Target boundary

~~~text
Kafka / MQTT / SQS → BrokerContext → BrokerMetadataStore (typed client)
                                  → partition-client::Managers → PM leader
                                      ├─ placement catalog + PS enrollment
                                      └─ broker records + indexes + retry results
                                         PM MySQL OR PM OpenRaft/RocksDB
~~~

Use PM's existing cluster, leadership, transport and backend selection but separate broker records, concurrency tokens and revisions from placement. No broker schema, raw storage API, backend selector, second Raft group or fallback path in the broker. **Registration cannot require a hosted range:** the embedded PS itself consumes broker fencing. PS identity and broker incarnation remain different.

Keep SM responsible for stream lifecycle, brokers for protocol policy, caches and mesh, and routed Partition KV for MQTT retained/session/Will state and SQS queues. Keep data appends and reads off the PM metadata path. This is a pre-release cutover: update V1 in place, test fresh deployments and document the reset requirement. No live import, dual writes or mixed-version support.

## Contract inventory

Map all 14 tables in `components/broker-core/migrations/V1__broker_initial_schema.sql:1-146` to operations, not SQL-shaped RPCs. Paths below are relative to `components/broker-core/src/`.

| Existing owner | PM operations and invariants |
|---|---|
| `cluster/store.rs:15`, `cluster/mod.rs:132` — node, incarnation death | Allocate/register or conditionally take over a configured ID; renew, list live, stop, confirm expiry, read death + time and conditionally GC. Serialize renewal versus death; preserve first death, rack, advertised ports, PS endpoint and SQS capability. Filter Kafka-ineligible peers as today. |
| `catalog.rs:266`, `routing.rs:378` — topic, partition, binding | Unique names/streams; publish topic, complete partition set and default binding atomically. Preserve fresh reads vs caches, atomic custom binding replacement and protected defaults. Mark deleting, stop new references, clean bindings, partitions and offsets by topic ID, then finalize. |
| `atg.rs:451` — node, branch, stream | Resolve/create branches atomically per parent, preserve exact-before-generalized routing, namespace isolation, threshold counts, ordered epochs and a unique winning stream per route. |
| `coordinator/mod.rs:154`, `coordinator/persistence.rs:20`, `coordinator/offsets_and_admin.rs:35` — group, member, offset | Load/replace a group and its members atomically before Join success. Fence stale coordinator/snapshot writes with ownership and version checks. Preserve generation/member validation, per-partition offset results, topic-ID isolation, listing and administration. |
| `producer.rs:47` — producer block | Durably reserve disjoint 1,000-ID ranges starting at 1,000; check overflow. Keep local allocation within a granted range. |
| `metadata.rs:101` — ordinary and shared subscription routes | Checkpoint incarnation-scoped filter deltas and shared weights, hydrate live peers and clean only the intended incarnation. Local subscriptions remain authoritative; retain mesh digest/snapshot repair. |

## 1. Ownership and implementation boundaries

The unit of work is a domain transition, not a table update. For example, a broker submits one `PublishTopic` after provisioning; it cannot insert partitions into another broker's visible topic. PM validates the whole transition and returns its committed identity/version. Neither PM nor SM calls the other from a transaction or Raft apply.

| Layer | Implementation location | Responsibility |
|---|---|---|
| Shared contract | `components/partition-api/src/broker/{mod,registry,topics,atg,groups,routes}.rs` (new) | Bounded DTOs, identity types, operation/result enums, validation and pure shared algorithms. No SQL, Kafka wire types or broker dependency. |
| Codec | `components/partition-api/flatbuffers/partition.fbs:608`, `src/control.rs:371`, `src/fb_codec/pm/mod.rs:418` and new codec submodules | Add broker request/reply arms to the existing PM unions. Public and forwarded messages must use the same codec. Generate via `build.rs:7`, not hand-edited generated code. |
| Transport | `components/partition-client/src/managers.rs:105` and new `src/broker/` | A cloneable `BrokerMetadataClient` built from `Managers` with persistent/pooled connections; own message sizing, retry identity, deadlines, pagination and typed errors. No routed KV or PS boot dependency. |
| Authority | `components/partition-manager/src/lib.rs:281`, `src/router.rs:129`, `src/main.rs`, new `src/broker/` | Dispatch through the existing PM router to the leader; validate, authorize scope, timestamp, enforce preconditions, execute, reconcile bounded maintenance and expose PM `/healthz`, `/readyz`, `/metrics` + structured logging. No protocol handlers. |
| Durable execution | PM `src/mysql.rs:118` and `src/raft/{mod,state,log,network}.rs` | Execute the same domain rules against relational rows or indexed RocksDB records. Share validation, ordering, allocation and decisions; isolate I/O and locking. |
| Broker integration | `components/broker-core/src/metadata.rs:49` → `src/metadata/mod.rs` and domain modules | Keep `BrokerMetadataStore` as a narrow translating facade for existing callers. It owns a client, not a pool. Remove `pool()`, migrations, SQL error inspection and SQL-shaped methods. |
| SM create fence & describe | `components/rpc/src/frame/`, `components/client/src/cluster/`, `components/stream-manager/src/` | Extend `CreateStream` and `DescribeStreamResp` with topic provisioning token and immutable stream spec fields; add durable `CloseTopicCreates` on both SM backends. Broker-mediated; no PM↔SM RPC. |

Dependency direction: `broker-core → partition-client → partition-api ← partition-manager`. Preserve the independent broker → stream client → SM connection. No adapter is allowed to import PM implementation types. Existing broker local caches are not durable authority.

### Persistent configuration and identity

One PM cluster owns one broker namespace. The existing broker `cluster_id` must equal PM `cluster`; use the same `[partition].manager_addrs` as the embedded PS. Do not invent a second endpoint list. Distinguish the following tokens in types and tests:

| Token | Meaning and lifetime |
|---|---|
| `Peer = (broker_id: i32, incarnation_id: u64)` | Positive broker ID and nonzero process incarnation. Reuse the existing MQTT/mesh representation. A later process never inherits the predecessor's rights. |
| `boot_id: UUID` | One immutable registration attempt per process boot, including automatic ID allocation. Never the PS session or an SM writer token. |
| `(server_id, PS incarnation UUID, session UUID)` | Existing PS enrollment, ownership and WAL fencing. Do not infer broker liveness from PS placement or vice versa. |
| PM term and candidate nonce | Fence local leadership; change on failover. Not part of logical request identity, group generation or broker identity. |
| `membership_epoch`, `kafka_epoch`, `coordinator_epoch`, `topic_version`, `group_version`, `offset_revision`, `route_version`, `atg_epoch` | Independent monotonic counters in their own scopes. No broker command compares or increments `PartitionMap.revision`. Checked arithmetic; exhaustion rejects, never wraps. |

Persist a small `BrokerPolicy` at fresh PM initialization. Source it from a proposed `[broker_metadata]` block in `conf/partition-manager.toml` and `PartitionManagerConfig` (`components/common/src/config/managers.rs:276`). On Raft, commit initialization once through the leader before accepting registrations; every voter (including followers) validates its local `[broker_metadata]` config against the replicated `BrokerPolicy` on startup and apply, refusing to serve or lead on mismatch. On MySQL, seed once in the PM schema and validate on every node at startup. Reject a config mismatch rather than allowing different leaders to change the rules. Never reset data on restart.

~~~toml
# Proposed PM configuration. This is not the PM election or PS heartbeat timeout.
[broker_metadata]
broker_ttl_ms = 10000
atg_generalize_thresholds = [100, 10]
max_clock_error_ms = 250
~~~

Move TTL and trie thresholds out of broker config; retain `heartbeat_interval_ms` (default 3,000), SM provisioning options and the existing partition block. Return policy with `GetBrokerPolicy` before registering. Validate `interval + renewal_budget + 2 × max_clock_error < TTL`; reject an impossible combination before taking over a configured ID. The clock bound is a proposed operating requirement, not a measured guarantee. Changing persisted policy online is out of scope.

## 2. RPC contract and consistency

### Envelope and routing

These are logical shapes, not Rust implementation code. Use typed FlatBuffers tables/unions for operations and errors, not serialized SQL, JSON strings or arbitrary key/value access.

~~~text
PmRequest::Broker { cluster, call: BrokerCall }
BrokerCall = Query(BrokerQuery)
           | Mutate { request_id: UUID, valid_until_ms: u64,
                      caller: Boot(boot_id) | Registered(Peer), op: BrokerMutation }
PmReply::Broker = Ok(BrokerResult) | Rejected(BrokerError)
Page<T> = { rows: [T], read_version, next: optional Cursor }
Cursor  = { scope, read_version, exclusive_last_key }
~~~

1. `Managers` encodes the call with the existing `PmControlRequest.deadline_ms`. Replace `Managers::call`'s per-RPC TCP connect (`components/partition-client/src/managers.rs:123`) and PM's single-request-per-connection `control()` handler (`partition-manager/src/lib.rs:334`) with persistent pooled connections and bounded idle eviction. Retry only within an overall monotonic budget, not once per endpoint. Preserve the existing two-second renewal budget and 750 ms per-endpoint cap; give a bulk page/chunk its own bounded budget within the caller deadline. No single multi-page read holds a connection, DB transaction or Raft barrier across requests.
2. PM checks lengths, cluster, union tags, required fields and deadline before dispatch. Reuse `PmForward`, its target, hop limit, validated leader hints and deadline. A follower must not serve local metadata reads. Check cluster and caller again on the leader. Limit this control listener to the trusted internal network; a cluster string or incarnation is not authentication. The PS data-plane RPC key does not secure this listener. Do not expose administrative overrides through the broker union.
3. Keep `PmReply::Unavailable` for routing/transport uncertainty. A valid broker rejection, including conflicts, must survive forwarding without being collapsed into unavailable. Never return raw database diagnostics to Kafka, MQTT or SQS.
4. Apply bounded admission separately to lifecycle/placement, ordinary commands and bulk transfers. Partition or lift `serve()`'s unpartitioned `jobs.len() < 64` accept cap (`partition-manager/src/lib.rs:350`) and `PmRequestRouter`'s shared `LANES = 4` (`src/router.rs:30`) into class-separated pools/lanes so bulk or ordinary requests cannot saturate accept or forwarding before admission runs. Reserve PM control slots, DB capacity and peer bandwidth for election renewal, PS heartbeats and broker renewal. Keep bulk concurrency bounded even while requests await consensus. Return `Busy` before admitting excess work; record per-class queue time. A shared Raft log still requires the load gate in section 10.

### Replay rules

`request_id` is generated once per logical mutation, not inside the endpoint retry loop. Use a 60-second **proposed** validity window based on PM time sampled at registration/renewal; refresh the sample when stale. Do not extend an existing request's expiry. Compute the fingerprint over a deterministic encoding of cluster, caller, expiry, operation, arguments and preconditions. Exclude leader stamp, term, transport deadline and forwarding. Sort sets, keep ordered vectors in order. Follow the digest pattern in `components/partition-manager/src/model/mod.rs:68`; do not hash generated FlatBuffer layout or unordered maps.

~~~text
apply(command, authoritative_stamp):
  check cluster, limits, term and finite validity window
  reject expired intent even if its receipt was collected
  if receipt exists:
      reject different fingerprint; otherwise return original outcome, marked replay
  validate caller and domain fences against the serialized state
  compute deterministic decision (including per-item errors)
  if pure rejection: return error without domain changes or receipt
  commit changed records + indexes + small result receipt atomically
  return only after durable commit
~~~

- Persist receipts for committed domain mutations (including per-item outcomes of partial-success batches), not transient overload, lost leadership, pre-admission errors, or pure non-mutating rejections (`Fenced`, `NotCoordinator`, `Invalid`, `Conflict`). Skipping a receipt saves storage, not the Raft append for a command already proposed. A receipt stores a bounded result (IDs, versions, item statuses), never a whole paginated snapshot. Re-read current authority before taking action on replay. In particular a replayed register/renew response **cannot** by itself grant a fresh lease.
- Reject a first execution with expiry beyond the allowed window plus clock tolerance. Reject expired requests at leader admission and at serialized execution using the authoritative stamp. Persist a nondecreasing replay floor when collecting receipts; reject any intent at or below that floor even after a clock rollback. Delete only expired receipts in bounded batches. Never evict in-window receipts to make room; throttle instead.
- After timeout retry the same intent. After expiry, reconcile by boot, topic operation, group version, route version or allocator state. Never blindly resubmit a write that might overwrite newer state. For producer allocation a **new** request may abandon an uncertain block, never reconstruct or reuse it. Expired offset writes return uncertainty rather than replaying an old value as new.

| Result | Client response |
|---|---|
| `Busy`, transport failure, stale leader, lost lease | Back off within remaining budget and reuse identity. Exhaustion is unavailable/unknown, not a successful write, missing record or proof of death. |
| `Fenced` | Only for the caller's invalid incarnation. Invalidate local registration, notify watchers, stop serving as owner. A stale target of a cleanup request must not fence its caller. |
| `NotCoordinator` / stale owner token | Fail group waiters, evict local group, refresh live brokers and rediscover. Do not fence the whole broker. |
| `Conflict(current_version)` / `StaleCursor` | Reload and re-evaluate intent or restart the affected scan. Never silently change a CAS precondition. |
| `Exists`, `NotFound`, `Invalid`, `Capacity`, `RequestMismatch` | Stable domain errors. Translate at the adapter; malformed/oversize messages fail before any visible change. Request mismatch is a client bug. |
| Group/member errors | Preserve invalid group, unknown member, fenced instance, illegal generation, rebalance in progress, and unknown topic/partition separately. |

### Bounded reads and large atomic writes

Current limits: 1 MiB control ingress and 4 MiB reply (`partition-manager/src/lib.rs:336`), 1 MiB + 4 KiB forwarded request and 4 MiB forwarded reply (`src/router.rs:28`), 8 MiB Raft frame (`src/raft/network.rs:16`), up to eight entries per append (`src/raft/mod.rs:124`). The existing 512 KiB check in `Local::commit` applies to placement, not automatically to broker requests.

- Proposed initial limits: 512 KiB **encoded Raft command**, 64 KiB raw blob chunks, 512 rows or 1 MiB encoded per read page, whichever comes first. Measure final encoded sizes, including JSON byte expansion, headers and per-item status vectors. Enforce the same logical limits on MySQL. Bound the full AppendEntries encoding for the configured batch size; never commit a locally valid entry that cannot be replicated. Add worst-case byte and mixed-command tests.
- Sort pages by unique binary key. Bind a cursor to cluster, operation, filter/owner, revision and last key. Pin an immutable version when available; otherwise compare the scoped revision in the same consistent read as each page, returning `StaleCursor` on change. For live membership use a fixed evaluation time plus membership epoch; all returned members must be valid at that instant. For offsets include both group offset revision and topic visibility revision. Never install partial results; on repeated churn keep the last complete cache and return retryable failure to fresh callers.
- Group member metadata and assignments can exceed one frame. Use domain-scoped `BeginVersion(owner, kind, base_version, expected_counts, bytes)`, `PutPart(version, ordinal, records_or_blob_chunk)`, `CommitVersion` and `AbortVersion`. Allowed kinds are group snapshot and binding replacement; topic partitions use the provisioning flow below. Maintain per-version byte/row counters, sequential ordinals, duplicate-part fingerprint and rolling digest. Accept identical repeats, reject gaps, conflicting bytes and duplicate logical keys. Validate structures, uniqueness and blob lengths incrementally. Commit checks completeness, digest, caller and base version, then flips one active pointer with the header. No giant final RPC, in-memory reassembly in apply or bulk rewrite at publication.
- Read large fields by immutable version and chunk number. Return stale if reclaimed, never mix versions. Reserve finite per-upload, per-owner and cluster staging quotas at begin; size them against supported protocol limits in the first contract tests. Reclaim expired uncommitted and superseded versions in bounded batches; check that no `Active`, `Provisioning`, or `Aborting` head references them (so initial bindings for a topic waiting on SM provisioning are never reclaimed prematurely). Race expiry against finalize in the same transaction. Split independent offset and route batches at operation boundaries, retaining ordering and original result indexes.

## 3. Durable model and backend parity

### Record and index map

The existing broker V1 schema is the field inventory, not an instruction to retain MySQL-specific behavior. Keep all payload fields unless replaced below. The following are proposed key families in the PM schema and RocksDB; identifiers in parentheses form the primary key. Every secondary index changes in the same commit as its base record.

| Family / existing table | Required record contents and secondary access |
|---|---|
| `broker_node(id)` | Peer, boot UUID, host, Kafka/MQTT/mesh ports, PS endpoint, SQS flag, rack, state, last committed renewal, renewal sequence and indexed `last_kafka_join_epoch` (retained across death and non-Kafka replacement). Unique boot lookup, live ID order and expiry index. Keep the last owner even when dead for takeover CAS. |
| `broker_incarnation_death(id, incarnation)` | Immutable first decision time and reason; time-ordered index including both key fields. |
| `broker_topic(uuid)` | Unique full name, lifecycle state, initial spec, operation ID, provisioning token, durable SM-close acknowledgement, expected/recorded partition counts, `active_bindings_gen` (storage-key generation flipped on publish/staged replace), `bindings_version` (CAS/visibility counter bumped on every binding edit), `topic_version`. Index pending work by state and UUID. |
| `broker_partition(uuid, partition)` | Unique stream ID, provisioning/deletion progress. Visible only through an active topic. |
| `broker_binding(destination_type, destination_id, bindings_gen, filter)` | Full filter bytes, stable binding ID if exposed, default flag. Small in-place changes mutate rows under `active_bindings_gen` and bump `bindings_version`; staged replacements write a new `bindings_gen` and flip both pointers atomically. Read active sets by destination and `active_bindings_gen`; reload by ordered destination and filter. No 255-character prefix uniqueness. |
| `broker_atg_node(node)` | Namespace, depth, `parent_node_id`, exact count and generalized bit. Seed the two root nodes at initialization and insert each child node row inside `StepAtg` with `parent_node_id = parent` to detect conflicting derived IDs. |
| `broker_atg_branch(parent, kind, segment)` | Child, unique commit-ordered epoch allocated from the durable `atg_head` counter; secondary `atg_epoch` index (ascending order) for reload and incremental catch-up. |
| `broker_atg_stream(route_hash)` | Pattern, terminal parent, reserved provisioning spec, state and unique stream ID when ready. |
| `broker_consumer_group(group)` | State, generation, protocol fields, leader, coordinator peer and epoch, `checked_kafka_epoch` for continuous ownership, active snapshot version and independent `offset_revision` (initially zero). Separate unpublished claim from a group visible to ListGroups. |
| `broker_group_member(group, version, member)` | Static instance, client, host, timeouts, subscription and assignment descriptors. Unique non-null instance per version; explicit null vs empty. |
| `broker_committed_offset(group, topic_uuid, partition)` | Offset, leader epoch, metadata, committed time. Reverse index `(topic_uuid, group, partition)` for bounded deletion. |
| `broker_producer_id_block(1)` | Next unreserved positive signed 64-bit ID; initialize once to 1,000. |
| `broker_sub_route(peer, filter)` | Exact ordinary filter bytes. |
| `broker_shared_sub_route(peer, share_group, filter)` | Absolute positive member count, no stored zero. |
| Additional PM-private records | Policy, time/replay floors, per-scope revisions and counters, route head per peer, boot results, pending work, namespace ID and provisioning counter, retired topic outcomes + expiry index (GC only after SM close and reconciliation), request receipts + expiry index, staged versions/parts + expiry index. Include all in recovery. |

Use UTF-8 validation at the boundary, byte-exact equality with no implicit case folding or trimming, UUIDs as 16 bytes, explicit integer widths and UTC Unix milliseconds. Preserve logical field limits (e.g. Kafka name validation) and separately check encoded byte lengths. Use binary SQL keys/columns sized for the agreed byte limits, not server-default collations. Where a key is too long for an index, use a digest with full-byte conflict verification, never silently alias distinct names. Order integers as big-endian bytes with a sign-bit transform for signed order. Use unambiguous, order-preserving escaped/terminated byte components for compound keys; share golden comparison vectors with MySQL. Reject malformed enum values and out-of-range counters before writing.

### MySQL execution

1. PM owns one dedicated schema per cluster. In `components/partition-manager/src/mysql.rs:41` replace the single-statement assumption with an initializer on one acquired connection. Serialize startup with a schema-scoped advisory lock; create/check the PM singleton and cluster first, run restart-safe V1 statements individually, seed with insert-if-absent and validate policy. Release the lock on success and close the connection on uncertain cleanup. DDL may auto-commit: test interruption after each group of statements. Do not run broker Refinery in broker processes.
2. Fence metadata reads and writes on the *same transaction* that reads the data. Acquire a shared locking read (`FOR SHARE`) of the PM leadership row, verify candidate, term and DB-time validity (`lease_until > NOW(6) + safety_margin`); reject on mismatch. Lock only the needed rows, in a fixed order: receipt → membership/peer → domain heads in binary key order → children/indexes. Acquire exclusive locks upfront for rows to be changed. Use unique constraints or an insert-and-recheck for absent keys. Publish a receipt with the result (for committed mutations), recheck leadership and lease against fresh DB time before committing. Roll back on lost lease. Do not use a cached `leader()` result as permission.
3. Set `SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ` on each new or reconnected pool session. Verify `@@session.transaction_isolation = 'REPEATABLE-READ'` on checkout before `BEGIN`; reset and recheck or discard a mismatched session. Do not rely on the server default: `READ COMMITTED` can mix a header and members from different commits. Use one consistent snapshot per read page via `BEGIN` → `SELECT ... FROM partition_manager ... FOR SHARE` → first non-locking `SELECT` (never `START TRANSACTION WITH CONSISTENT SNAPSHOT`, which captures the MVCC read view before acquiring the leadership lock and could serve stale reads). Never mix unrelated pool reads for headers and members. Keep transactions short, bound statement/lock waits strictly below `lease / 3`, reserve a renewal connection and back off whole transactions on deadlock/lock timeout using the same request ID. A lost commit acknowledgement is ambiguous; query the receipt. No SM calls, page iteration across RPCs or waiting for remote clients while holding locks.
4. Do not lock the placement row exclusively per broker write or rewrite its `catalog` field. Because `FOR SHARE` on `partition_manager` queues behind and briefly blocks `campaign`'s exclusive `UPDATE` (which renews every `lease / 3`), test shared-lock pressure against `campaign` under sustained read/write load. If renewal cannot progress without false leader loss under the target workload, the MySQL phase is not complete.

### OpenRaft + RocksDB execution

- Keep **one PM Raft group**. In `src/raft/mod.rs` replace the placement-only application types with `PmEntry = Placement(Command) | Broker(StampedMutation)` and corresponding typed outcomes. Internal maintenance and policy initialization use private entry variants, not public administrative requests. Preserve placement behavior for membership/blank entries. A broker command must not call `Catalog::apply`.
- Use `ensure_linearizable(ReadPolicy::ReadIndex)` as in `src/raft/mod.rs:159`, then take a consistent RocksDB snapshot of active state and recheck term. Reject if leadership changed. Before `client_write`, reject malformed or over-budget calls and rate-limit repeated failures. For a state-dependent early rejection, use a linearizable view and check expiry and any existing receipt first, in section 2 order. Never let a new fence mask a committed result. These prechecks can save an append but cannot authorize a write. Revalidate receipt, caller and all preconditions at deterministic apply; rejection there still consumes a log entry and advances last-applied, without a domain mutation or receipt.
- For admitted mutations use `client_write`; the leader supplies time, generated values and the proposing term. Reject a stale term at application relative to the entry's logged term, **not** a follower's current wall clock or elected term. No nondeterministic iteration, random IDs, SM calls or clock reads inside apply.
- Split last-applied/membership metadata from placement bytes. Use a separate `B/` key prefix for broker state, not the `L` log range in `src/raft/log.rs:65`. For the first implementation apply each entry in order using one atomic `WriteBatch` per entry so entry `i + 1` reads entry `i`'s committed changes directly from RocksDB without a write overlay. Write changed rows, indexes, counters, receipt and applied marker together; a rejected command still advances applied. Do **not** `fsync` (`set_sync(true)`) per individual entry inside `apply`: `RaftLogStorage::append` (`src/raft/log.rs:122`) already fsyncs every committed Raft log entry, and OpenRaft replays from `applied + 1` on crash; flush/sync the state-machine WAL once at the end of an `apply` batch (or before snapshot publish / log purge). A storage failure stops apply, not a business rejection.
- Keep effects small: normal renewals touch one peer, expiry index and replay state, not the placement image. A single offset batch need not deserialize every group. Rebuild in-memory views from durable records after install/reopen.

### Snapshot format, transfer and install

The current `Image` is serialized as one RPC in `src/raft/network.rs:86`. A broker namespace can exceed the 8 MiB frame even when every mutation fits. Implement this before enabling arbitrary broker writes on Raft. Follow SM's install marker and publish lock in `components/stream-manager/src/metadata/raft/state_machine.rs:30`, without importing the SM crate.

1. Capture a RocksDB point-in-time view under the apply gate. Record cluster, format, last applied log ID, membership and active state generation; release the gate while streaming sorted logical records to a temporary snapshot file. Include placement receipts, pending assignments and **all** replicated broker families, including staging, GC cursors, counters and receipts. Exclude `pm_identity`, vote, local log/purge state and transient liveness observations.
2. Write a manifest with byte length, record count and checksum. Sync and atomically publish the verified file and current pointer. Serialize publication against install and compare generations so an old builder cannot replace a newer install. Pin files in transit until completion/cancellation.
3. Replace full-image transport with bounded begin/chunk/finish messages tied to cluster, target, vote and snapshot ID. Lift/decouple the hardcoded 10-second `raft::network::handle` timeout (`src/router.rs:199`) so chunked snapshot transfers use per-chunk timeouts and `finish` has a dedicated bounded install budget rather than aborting large (> 8 MiB) transfers or multi-batch RocksDB imports. Validate sequence/offset and size, support cancellation and duplicate chunks, reject mismatched manifests. Verify the complete file before exposing it to OpenRaft install. Never buffer the full image in RAM.
4. Persist an install marker, import records in bounded batches into a fresh state generation, then atomically flip active generation, applied ID, membership and snapshot pointer. Drop the marker in that final commit. Resume or discard an uncommitted generation before opening the node. Remove old generations only after readers drain. Verify an interrupted transfer, torn install, restart, concurrent build and lagging voter catch-up. No partial state or stale keys absent from the snapshot may become visible.

## 4. Registry, time and bootstrap

### Authority and operations

| Call | Required behavior |
|---|---|
| `GetBrokerPolicy`, `GetRegistration(id)`, `LookupBoot(boot_id)` | Authoritative policy/time, observed predecessor or absence, and outcome of an uncertain boot. A replaced boot is not current authority. |
| `Register(boot, requested_id?, observed_peer?, incarnation, advertisement)` | Allocate atomically when ID is automatic; otherwise compare against the original observed predecessor. If replaced, record old death and publish new peer in one transaction. Update membership epoch and return ID, incarnation, epoch, TTL and committed time. |
| `Renew(peer, seq)` | Accept only the current live incarnation and increasing sequence, persist renewal time. Same sequence replay returns the original timestamp, never a second extension. Reject after confirmed death. |
| `ListLive`, `CheckRegistration(peer)` | Live peers sorted by ID including listener flags, or exact current registration status. Use PM time, not the reader's machine. No side-effecting heartbeat from a health probe. |
| `Stop(peer)`, `ConfirmExpired(target)` | Stop is self-only. Expiry requires PM's TTL predicate under the same serialization as renewal. Persist first death once, remove eligibility and advance membership epoch; an outdated target cannot kill a successor. |
| `ClusterNow`, `DeathAndNow(target)` | One authoritative time sample with optional first confirmed death. A missing row, stale view, timeout or suspected expiry alone cannot manufacture a death. No broker-side write on read. |
| `ListDeathCandidates(after, limit)`, `CollectDeaths(candidates)` | Consider records older than 24 hours, at most 256 per request. Compare the complete `(id, incarnation, died_at_ms)` tuple and age again. Require the protection procedure in section 7. |

A boot selects one UUID and incarnation and, for a configured ID, reads its predecessor **once**. Never rebase an in-flight boot on the winner of a concurrent registration. Automatic allocation uses a durable checked high-water mark advanced past explicitly claimed IDs. Keep the boot lookup at least through the replay window and while current. On uncertain registration consult the original boot, then prove current ownership via a fresh renewal. Lost ACK followed by replacement returns fenced, never reclaims the ID. A PM outage at first startup must not leave a protocol listener serving requests.

### Clock and lease rules

- MySQL uses the database clock. Raft uses a UTC millisecond stamp assigned after leadership validation, replicated with each time-dependent mutation. Apply with `max(persisted_floor, stamp)` and persist the new floor. A read samples the authority after the read barrier and never returns less than the durable floor or the death time. Read-only time samples need not advance the floor; consumers must tolerate bounded skew across a leader change. A confirmed death is never recalculated.
- With maximum error `E` per authority, require `now > last_renewal + TTL + 2E` for automatic expiry. Compare against the last committed renewal, not local receipt time. Clock synchronization is a deployment prerequisite. Refuse new time-sensitive decisions and mark PM's HTTP `/readyz` unhealthy (and expose a clock-fault metric) on an untrusted clock or a backwards jump beyond the bound; a floor alone cannot protect against a fast clock. MySQL uses the same conservative rule for parity.
- Keep the broker deadline `first_send_instant + TTL` using `Registration::renewed` (`components/broker-core/src/cluster/mod.rs:76`). Neither delayed replies, retries, timeouts nor cache refresh extend it. Only a newer successful renewal for the same local incarnation, started before the existing deadline and processed before expiry, can advance it. A failover may cost availability, never grant unearned time. A terminal fence is latched for this boot. A configured takeover revokes PM writes immediately; the displaced process learns via renewal, authoritative refresh or its local deadline, not instantaneous remote notification.
- Serialize PM expiry sweep and `ConfirmExpired` with `Renew`. If renewal wins before the death decision, recompute expiry; if death wins, all later renewals fail. Advance membership epoch on eligibility changes, not ordinary renewals. Independently advance and return `kafka_epoch` only when the Kafka-eligible peer set changes. On each entry into Kafka eligibility (including a new incarnation at the same ID), atomically set that ID's `last_kafka_join_epoch` to the new epoch. Retain it when eligibility ends; a later entry replaces it with a higher value. Include these records and the index in snapshots. When no peer is past `last_renewal + TTL + 2E`, `ListLive` executes as a pure linearizable read; when due expiries exist before issuing group authority or a live snapshot, the leader first settles them in bounded internal commands (capped per request, returning `Busy` if backlog cannot be settled within budget) and fails closed if settlement fails. This keeps membership cursors and rendezvous checks consistent without unbounded write amplification on reads. PS observations are not death records.

### Lifecycle integration

~~~text
validate config, credentials for PS RPC and bound ports; prepare PS, bind mesh
  → construct Managers(cluster_id) → GetBrokerPolicy → register → verify live view
  → start renewal + terminal fence watcher → start mesh → load bindings/ATG
  → prepare_enrollment/enroll separate PS → start fenced supervisor + routed KV
  → start coordinator/allocator → hydrate live routes → enable protocol readiness
~~~

Use `PartitionConfig::managers` at `components/broker-core/src/partition.rs:98` before `PartitionRuntime::start`; pass a clone into both clients. Do not require `BrokerContext::partition_managers()` to exist during construction. Preserve the supervisor's fence receiver (`partition.rs:717`). Unwind initialized services in reverse order on failure, attempt exact-peer deregistration within a deadline and rely on TTL when PM is unavailable. On graceful shutdown stop protocol admission, drain outstanding work and stop the PS and mesh before deregistration. Never let a failed old boot stop the current peer.

Replace SQL ping in `components/broker-core/src/metrics/health.rs:20`. `/healthz` remains process liveness. `/readyz` requires exact PM registration, unexpired local deadline, SM ping and successful initialization of required routing views. Recheck the deadline after awaits. An unavailable PM yields 503 without inventing a death. Preserve additional SQS readiness conditions. A known fence or lease expiry notifies the PS, coordinator, mesh and protocol admission paths even if an RPC is still blocked.

## 5. Topics, bindings and adaptive routing

### Topic state machine

~~~text
absent → Provisioning → Active → Deleting → retired UUID (name reusable)
             └────────→ Aborting ─────────→ retired UUID (name reusable)
~~~

Only `Active` is visible to ordinary name/UUID lookup, listing, binding reload and offset validation. A name remains reserved during all other nonterminal states. State transitions compare UUID, operation ID and version. Work already attempted by another broker is recovered by inspecting the same operation; a subsequent unrelated create never inherits its intent.

| Operation | Transaction / visible result |
|---|---|
| `GetTopic(name or UUID)`, `ListTopics`, `ListBindings` | Return the descriptor, version and paged partition/filter sets. Active reads never join unrelated versions. `GetTopicWork` and `ListPendingTopics` expose nonterminal work only to recovery paths. |
| `BeginTopic(op, uuid, spec)` | Reserve unique name and UUID with validated immutable provisioning parameters and expected partition count. Include normalized default and custom binding intent. Distinguish `AlreadyActive(topic_id)` from `InProgress(state, topic_id, op_id)` on name conflict. Allocate and return the durable provisioning token on first success. No stream call until this commits. |
| `RecordPartition(op, uuid, index, stream_id)` | Require provisioning, in-range index and unique stream ownership. Identical repeats succeed; a different ID at the same index conflicts. Increment the durable completed count only on first insert. |
| `PublishTopic(op, uuid, bindings_gen)` | Require complete, distinct partition set and finalized binding data, including the default. Switch state, `active_bindings_gen` and `bindings_version` atomically and increment topic/catalog visibility revision. No unbounded scan or copy at publish. |
| `ChangeBindings(uuid, expected_bindings_version, change)`, `SetPartitionStrategy` | Require active state; return topic and binding revisions. Support set, add, subtract and clear. Invalidate after commit. |
| `AbortTopic` / `BeginDelete` | Transition only from provisioning / active respectively. Freeze manifest, hide routes and reject subsequent partition publication, binding updates and offset commits. Preserve manifest for recovery. |
| `RecordCreatesClosed(uuid, op, token)`, `RecordStreamRemoved`, `PurgeTopicPage`, `FinishDelete` | Record durable SM closure of this provisioning token, then persist per-partition SM deletion or confirmed-absence progress (including unrecorded partition indexes during `Aborting`), and remove offsets via reverse index, bindings and partition records in bounded transactions. Release the name only after verified completion. Retain operation outcome and retired identity with bounded TTL GC once reconciliation completes. |

**Create sequence.** Preserve validation and `validate_only` behavior in `components/broker-core/src/catalog.rs:238`. Validate-only may check availability but must create no intent, stream or receipt for a mutation. Generate the topic UUID once. Persist the complete SM request parameters, including replication, extent configuration, storage class and timestamp type; recovery must not substitute another broker's defaults. For a large filter list, stage the immutable set first and bind its `bindings_gen` to the intent.

1. After `BeginTopic`, create `t/{topic_id}/p/{p}` with the provisioning token through an extended `ClusterClient::create_stream` (`components/client/src/cluster/mod.rs:755`). Because SM's `DescribeStreamResp` (`components/rpc/src/frame/header.rs:510`) currently returns only `{ stream_id, extents }` (and empty extents while `Pending`), extend `DescribeStreamResp` (where `handle_describe_stream` already loads the stream row) and `ClusterClient::describe_stream_by_name` (`components/client/src/cluster/admin.rs:86`) with the stored provisioning token and optional immutable stream spec fields (`replication_factor`, `storage_class`, `timestamp_type`, `extent_policy`). If the `create_stream` reply is lost or the stream already exists, describe by name and verify token, identity and immutable spec before adoption even while `Pending`. Treat a mismatched or unprovable stream as a conflict requiring reconciliation, not a deletion candidate.
2. Record each result. An unknown `PublishTopic` outcome requires PM readback by UUID/operation ID. Never use today's generic `cleanup_streams` on an ambiguous result. Respond with success and update caches only when PM confirms active. Concurrent auto-create losers seeing `AlreadyActive` re-read the winning active topic; losers seeing `InProgress(Provisioning)` poll briefly within the request budget (or return a retryable error) instead of immediately failing with `UnknownTopic`. Explicit creates retain already-exists behavior.
3. A recoverable SM outage leaves the operation pending and returns retryable failure. For a permanent validation/provisioning failure, commit the abort transition and close the token in SM as described below. Then reconcile every declared name `t/{topic_id}/p/{p}` across `0..num_partitions`, including a create accepted by SM before a broker died without recording the ID. Only delete an ID proven to belong to the aborted operation and not active elsewhere. Never delete an adopted winner on a race.

### Fencing late stream creation

A missing stream is not proof that a delayed create cannot still commit. Use an SM-side create fence for both `Aborting` and `Deleting`. This is a broker-mediated sequence of local commits, not a distributed transaction.

1. `BeginTopic` allocates `(namespace_id, provision_seq)` in the PM transaction that reserves the UUID. Persist a unique namespace ID at fresh PM initialization; never reuse it on reset. Allocate gapless, increasing sequences starting at one, never recycling a committed value. Bind the token to this immutable topic UUID and its partition names. All creates and retries in the reserved `t/{topic_id}/p/{p}` namespace must carry that token; reject untagged creation there. Store the token on the SM stream row, including while pending. ATG names are separate.
2. After PM freezes the manifest, the broker calls idempotent `CloseTopicCreates(token)` on SM. Serialize close with the **actual stream insertion**, not just RPC admission: lock the namespace fence (`FOR SHARE` on token-bearing `CreateStream`, `FOR UPDATE` on `CloseTopicCreates`) before checking it and inserting in one MySQL transaction, or check it in the ordered SM Raft transition that creates the stream. Close succeeds even if no stream exists. A create that wins is visible to subsequent authoritative reconciliation; one that loses cannot create or recreate a stream. Closing does not delete existing streams.
3. SM persists the closed set on both backends as a contiguous closed prefix plus merged disjoint intervals above it, scoped by namespace. Compact adjacent intervals without forgetting any closed sequence or closing a gap belonging to a live topic. Include this state in SM snapshots and recovery. Never expire the fence by TTL. Only PM's per-operation cleanup details expire.
4. Retry an uncertain close with the same token. After durable SM acknowledgement, commit `RecordCreatesClosed(uuid, op, token)` conditionally in PM. Until then, neither an absence check nor elapsed time permits cleanup or name release. After closure, reconcile every partition, including unrecorded creates, using authoritative SM reads. Delete only matching token/name/spec streams by verified ID with `ClusterClient::delete_stream`. A timeout is not absence. Retain conflicts for investigation; do not delete a mismatched stream.

**Deletion and repair.** Resolve names to UUIDs once and preserve UUID-based retry (`catalog.rs:491`). The lowest live broker (`BrokerRegistry::is_controller`) resumes pending work at startup and periodically with bounded concurrency and backoff. Each step compares operation, UUID and token, so a controller change or a stale retry cannot affect a replacement. Only after closure, verified removal of every partition and PM metadata cleanup can `FinishDelete` release the name and start bounded TTL collection of the retired PM outcome.

**Caches and bindings.** Reuse `kafka_topic_to_routing_filter`, `parse_exchange_filter` and current normalization rules (`routing.rs:216,294`). The default filter is immutable; custom additions are idempotent and cannot convert it to a custom binding. Small changes (`add`/`subtract`/`clear`) mutate rows under the topic's current `active_bindings_gen` and increment `bindings_version` (no full-set copy); large replacements stage a new `bindings_gen`, validate `expected_bindings_version`, and atomically flip `active_bindings_gen` and `bindings_version` at commit, leaving the superseded generation for background GC. Keep `get_topic_fresh` for admin/fencing and existing generation checks in `apply_background_refresh` (`catalog.rs:127`). Send `MeshMsg::BindingInvalidate` only after commit. Missed mesh messages heal via version checks on refresh. Failed refresh cannot replace a good cache with an empty map.

### Adaptive trie generalization (ATG)

Keep `AtgSnapshot::resolve_fast` and wildcard matching local. Move shared child-ID derivation and namespace/branch encoding to the neutral contract. Preserve the behavior in `components/broker-core/src/atg.rs:362,493-615`, including empty segments, the separate `$` root and reuse of the last configured threshold at deeper levels.

- `StepAtg(parent, namespace, depth, segment) → (child, kind, epoch)` serializes one parent. Seed both roots at initialization, validate namespace and depth, and check for an exact child **first**, even after generalization. For every inserted branch create its child node with the matching parent, namespace and depth + 1. Reject conflicting derived IDs.
  - At threshold zero, atomically ensure the `+` branch **and** its child node exist, set `is_generalized` and return that wildcard without incrementing the exact count. An already generalized parent reuses the wildcard for unseen segments. Repeated hits allocate no epochs.
  - Otherwise insert the exact child and increment once. On reaching the threshold, create the wildcard branch and child and flip the bit in the same commit. Return the exact child for the triggering segment and the highest affected epoch.
- `BeginAtgStream(parent, route_hash, pattern, spec)` validates the derived terminal ID, records one immutable intent or returns the existing winner. Provision `atg/{route_hash:016x}` with the existing `provision_atg_stream` create-or-describe pattern (`atg.rs:622`), verifying the immutable spec via the extended `DescribeStreamResp` before adoption. A conflicting pattern/parent/spec at the same hash fails closed. `PublishAtgStream` atomically attaches the unique stream ID and terminal branch. A retry never detaches an existing terminal. Resume unresolved intents through the same bounded controller worker as topics.
- Publish a committed prefix, not `MAX(atg_epoch)` over independently allocated IDs. In MySQL replace the old `AUTO_INCREMENT` (`components/broker-core/migrations/V1__broker_initial_schema.sql:116`) with a singleton `atg_head` initialized to zero. For branch-creating operations lock the head before parent rows, recheck existing branches, and assign consecutive epochs only to new branches (any existing-branch hit fast path must use a non-locking read and never lock parent rows before `atg_head` in the same transaction). Hold the lock through commit of the head, branches, nodes and any ready terminal mapping. Rollback publishes nothing and consumes no epoch. In Raft update the same counter and records in one ordered apply batch. Include the head in snapshots.
- `ReadAtgPage` pins the committed head as `read_epoch` on its first consistent page and scans append-only branches with `atg_epoch <= read_epoch` in ascending epoch order, emitting each `TerminalStream` branch's immutable `stream_id` directly via join on `broker_atg_stream(route_hash)` (never scanning `broker_atg_stream` independently without an epoch bound, which could leak `atg_epoch > read_epoch` commits between pages). Concurrent cold-start generalizations append higher epochs without causing `StaleCursor` livelock (and cleanly allow incremental catch-up later). Install using the current snapshot-swap path only after a complete reload. Retain `reload_if_behind` and mesh epoch notices. Example test with threshold 2: `a` and `b` receive distinct exact children, `b` also creates `+`, `c` uses `+`, and a second `a` still resolves exactly. Concurrent insertions cannot exceed two exact children.

## 6. Kafka groups, offsets and producer IDs

### Coordinator fencing is distinct from Kafka generation

Share the pure rendezvous function at `components/broker-core/src/cluster/kafka.rs:32` with PM. Eligible peers are live and have `kafka_port != 0`. Select maximum `(rendezvous_score(group_id_bytes, broker_id), broker_id)`. No eligible peer means no coordinator. Keep protocol timers, joins and rebalance logic in the broker. PM validates ownership at the serialization point, not from a broker-supplied list.

1. `AcquireGroup(group, peer, kafka_epoch, expected_claim)` settles due expiries, verifies the current Kafka epoch and rendezvous winner, then compares the prior claim. On success increment `coordinator_epoch`, initialize `checked_kafka_epoch = kafka_epoch`, and return `(group, peer, coordinator_epoch)` plus `group_version` and `offset_revision`. A duplicate returns its original receipt, never a new claim. Claims alone are not visible to ListGroups. Require a fresh acquisition and reload after displacement, even if the same broker wins again.
2. `ReadGroup(group, version)` loads header and members from one version. Reconstruct static identities, subscriptions, assignments, protocol and timeout fields as in `ensure_group_loaded` (`coordinator/mod.rs:154`). Empty stays Empty, complete Stable restores Stable, interrupted rebalances prompt a fresh join. Keep runtime waiters and `Instant` values out of PM.
3. `PutGroupSnapshot(token, base_version, state_version, header, members)` validates the exact current owner, current rendezvous winner, active base and increasing local sequence within that claim. A new claim restarts the **local** sequence only. PM assigns the next durable group version. Large snapshots use section 2 staging with the same fence at finalize. Snapshot publication includes all member removals; readers never observe the delete/reinsert gap.
4. Retain `persist_group_snapshot_serialized` (`coordinator/persistence.rs:251`) for ordering and coalescing. `deliver_join_completion` and Sync, Leave and sweeper callers must not acknowledge a transition before the relevant committed version is confirmed. Check local registration and ownership again before releasing waiters. On lost authority call `evict_group_as_not_coordinator`, fail waiters and discard pending stale writes. Never label a superseded Join successful for the wrong generation.
5. `ListGroups` and `DescribeGroup` expose a consistent committed view including empty groups materialized by standalone commits. Preserve coordinator selection, VIP forwarding and existing adapter filtering. Use an ordered group-list revision for list pages; read member data by immutable version.

### Proving continuous ownership

For every group write, including a staged finalize, validate the exact live incarnation, current claim and current rendezvous winner **and** prove that this claim was never displaced. Serialize these checks with membership transitions and the write (shared lock on the Kafka membership head in MySQL, ordered apply in Raft). Settle due expiries first. A current-winner check alone misses A → B → A if B never acquired the group.

- When `checked_kafka_epoch` is current, no historical scan is needed. Otherwise examine broker IDs with `last_kafka_join_epoch > checked_kafka_epoch`, including departed IDs. If any ranks above the claimant for this group, return `NotCoordinator` without advancing the proof. Old tokens remain unusable until a new claim supersedes them. Scores depend only on group and broker ID: a departure cannot displace a continuously live winner, and the latest join per ID suffices to detect any higher-ranked entrant. Replacing the claimant itself fails the incarnation check.
- If all intervening joins rank lower, advance `checked_kafka_epoch` without changing the token. Bound scans by processing join epochs in ascending order. For a backlog, use a separate internal transition to persist a verified prefix under the same claim, return `Busy` and retry. Never advance past unchecked joins, split an epoch, or accept the write before catching up. Recheck current authority at commit. No cluster-wide rewrite of group rows on membership change.

**Races to reproduce:** A owns G at epoch 4. B outranks A, then leaves without claiming G. Deliver A's delayed write after A wins again: reject it. Repeat with B acquiring epoch 5 and committing a new snapshot before leaving. In both cases A must reacquire; a lower-ranked join must not evict an unaffected group. A replay of an already committed result is not a new grant.

### Offset execution

`CommitOffsets(token, group_version, expected_offset_revision, generation, member, instance?, entries[])` receives ordered `(topic_uuid, partition, offset, leader_epoch, metadata)` tuples. Resolve names at the broker; retain unresolved names as per-item errors and do not silently resolve them to a new UUID during retry. Bound the batch by encoded size. Serialize a group's batches. Bind each request ID to its original expected revision and entries, and use the preceding confirmed revision for the next batch.

- After receipt lookup, compare `expected_offset_revision` to the durable group counter in the same transaction/apply as the upserts. On mismatch return `Conflict` without effects. Advance the counter **once per accepted batch with at least one successful item**, even for a same-value write or intentional rewind. Store it with the per-item receipt. A batch with only errors changes nothing. Snapshot replacement and claim changes never reset this counter.
- On timeout retry only the identical request. On unresolved outcome or conflict, stop the remaining batches and read current state before issuing new work. Never rebase the old payload on a newer revision. Two first deliveries based on revision R cannot both commit: if the later request wins, a delayed earlier one fails even when it has no receipt. If the earlier one wins, report the conflict rather than acknowledging the later write. A historical receipt must never roll back cached revisions.
- Check current ownership, current rendezvous winner, `group_version` and membership inside the write boundary as well as locally. Match `coordinator/offsets_and_admin.rs:35`: nonnegative generation requires correct static instance, known member, matching generation and Stable state. Negative generation is allowed only with no members. Empty group ID is invalid. A group-level error has no offset effects.
- Validate each active topic UUID and partition. For valid items upsert the signed offset, leader epoch, metadata and time and maintain the reverse index. Invalid items return unknown-topic-or-partition without preventing valid items from committing. Preserve request order, including duplicates. Offsets may move backwards deliberately; do not use `max(offset)`. For a standalone commit with at least one successful item (`generation < 0`) on an unpublished claim (`group_version == 0`), materialize the `Empty` group row and advance `group_version` (`0 → 1`); subsequent standalone commits at `group_version >= 1` advance only `offset_revision`. Always return the committed `(group_version, offset_revision)` in the reply so the broker updates its cached `GroupEntry` and avoids spurious `Conflict` on the next write.
- `FetchOffsets(group, requested?)` accepts optional requested `(topic_name, partitions[])` tuples (or `None` for all committed offsets), resolves topic names inside PM against active topics at a consistent `(offset_revision, topic_visibility_revision)` snapshot, returns active `(topic_name, topic_uuid, partition, ...)` records, and preserves missing results (offset −1, leader epoch −1, no metadata). Never resolve names from a stale broker cache or join on name alone without active-UUID filtering. An old topic becoming invisible immediately hides its offsets even before cleanup. A stale replay cannot overwrite a later valid commit. If a multi-batch request partially succeeds, return confirmed results and fail unconfirmed items rather than implying cross-batch atomicity.

### Producer blocks

`ReserveProducerBlock(peer, request_id) → [start, end)` checks the current peer, reads the durable counter, checks `end = start + 1000` for signed overflow, atomically advances and receipts the exact range. Preserve the local mutex and allocation fast path in `components/broker-core/src/producer.rs:47`. With a fresh PM the first two reservations are `[1000,2000)` and `[2000,3000)`. Losing a reply and retrying the first request returns its original range, not a third range. Never reissue a partially consumed range on broker restart. Gaps are allowed; simultaneous brokers guarantee uniqueness, not global issuance order.

## 7. MQTT route checkpoints, death retention and SQS

**Checkpoints are repair data.** `LocalSubTrie` and its owner remain authoritative while connected. Preserve the flush mutex, dirty-key coalescing, immediate mesh updates and retry behavior at `components/protocol-mqtt/src/sub_trie/mod.rs:274`.

- `ApplyRouteDelta(peer, base_route_version, ordinary[], shared[])` compares the caller to the current live peer. Ordinary entries carry explicit presence `(filter, present: bool)` (or distinct `added[]`/`removed[]` lists); shared entries set absolute counts by `(share_group, inner_filter)`, with zero meaning delete. Commit both sets in a bounded batch and advance the per-incarnation version. Repeating an acknowledged batch must not double weights. On conflict or uncertainty re-read the version and recompute dirty keys from current local counts, not an old inverse delta. Keep fault-injection hooks above transport.
- `ReadRoutes(peer, cursor)` pages both sets at the same version. On startup and mesh lag (`components/broker-core/src/lib.rs:338,424`), hydrate only still-live incarnations; recheck peer and local mesh generation before installation. Add atomic shared-route replacement on `ClusterSubRouter` (currently `lib.rs:359-372` only upserts weights and does not clear removed shared routes on lag recovery). Never overwrite newer deltas with a delayed page. A digest mismatch requests the existing owner snapshot. Treat unavailable as unknown, not an empty subscription set.
- `DropRoutes(dead_peer, cursor)` requires confirmed death and deletes only that peer's ordinary/shared records in bounded pages. An expiry notification evicts the exact incarnation from RAM. The controller can resume cleanup from PM even if an event was missed. No route for an earlier incarnation may be applied to its replacement.

**Death retention.** `sample_backlog` currently calls `list_connected_owners(None, 1024)` once (`components/protocol-mqtt/src/will/background/audit.rs:32`); `index_store/session.rs:350` explicitly truncates. A successful first page is not evidence that an owner is unreferenced. PM cannot inspect MQTT KV inside its transaction.

1. Obtain a bounded ordered page of confirmed deaths older than 24 hours, including immutable decision timestamps. Select candidates before examining references. Keep the candidate set bounded, not a cluster-sized list in a PM request.
2. Iterate `list_connected_owners(after, 1024)` through all shards/pages using the last tuple as the exclusive cursor until complete. Exclude owners referenced by connected sessions or staging Wills. The index can lag session commits; use the existing authoritative session/Will audit to confirm absence for the remaining candidates. A partial audit, changed scan ownership, missing shard, stale cursor, uncertain in-flight reference or error means **retain**, not delete. No new ownership may be established for a confirmed dead peer.
3. Submit only verified candidates for conditional deletion. PM rechecks age, exact timestamp, current identity and completed route cleanup. Never recreate a first-death timestamp at lookup time after collection. If the audit cannot prove safety, leave the record and expose backlog. Do not use absence of currently MQTT-enabled peers as proof that durable MQTT state is absent. Record whether the namespace ever served MQTT; PM may collect unreferenced history directly only for a never-MQTT namespace.

Keep `cluster_now_ms` and `owner_death_and_now_ms` consumers in `components/protocol-mqtt/src/store/sessions/mod.rs:201` on the PM clock. Remove the local `SystemTime::now()` self-fast-path in `BrokerRegistry::owner_death_and_now_ms` (`components/broker-core/src/cluster/mod.rs:456-468`) and remove the pre-registration death GC in `BrokerRegistry::start` (`cluster/mod.rs:148-160`, which has no `Registered(Peer)` caller yet; handle never-MQTT GC post-registration or via PM internal maintenance). A failed check defers takeover/Will decisions; it is not authority to substitute local wall time. Session ownership CAS and Will progress remain in Partition KV.

**SQS.** Preserve `find_sqs_peer_by_ps_endpoint` (`components/broker-core/src/cluster/mod.rs:343`), using live, SQS-capable advertised endpoints paired with the exact incarnation. SQS-only brokers register without Kafka eligibility. Queue content, receipts and delivery state stay on routed KV; no SQS table or per-message PM RPC is added.

## 8. Dependency and deployment cutover

The boundary is a **package graph** property, not just the absence of `sqlx::query` in broker code. A workspace version pin or a driver-free config DTO is not a driver dependency. A normal, optional, build or test path from another workspace package into a backend implementation is a violation.

| Area | Required edits | Done when |
|---|---|---|
| Broker | `components/broker-core/Cargo.toml:19`, `src/{config,errors,metadata,lib}.rs`, old `migrations/` and `examples/partition_probe.rs` | Remove SQLx, Refinery, mysql_async and SQL-only URL helpers/dependencies. No broker migration history, advisory lock, connection pool, database error variant, SQL retry helper or metadata URL. |
| Common | `components/common/Cargo.toml:12`, `components/common/src/lib.rs:6`, `src/errors.rs:219`, `src/config/tests.rs:66`, `src/rocksdb_store.rs` | Retain pure DTOs and driver-free errors. Map SQLx causes inside managers; keep actionable diagnostics there. Move URL parsing tests to their manager. Compile the shared RocksDB opening code as a private source module of the two managers only; do not enable a common driver feature or create a third backend-owning package. |
| Binaries | `Cargo.toml:116,165,175,197`, `src/bin/stream-manager.rs:14`, `src/telemetry.rs`, `deploy/Dockerfile`, `deploy/helm/lake-stream/SQS.md`, `deploy/helm/lake-stream/tests/render.py`, and manager manifests | Move SM entry point to `components/stream-manager/src/main.rs`, preserving executable name, shutdown and tracing. Extract shared telemetry into a driver-free module/package without a reverse dependency on the root (and wire it into PM alongside PM's `/healthz`, `/readyz`, `/metrics`). Remove root SM dependency and tracing edge; update artifact, container, Helm render tests, example and readiness builds to select the right package. |
| Fixtures | `tests/support/mod.rs:230`, `tests/kafka/*`, `tests/mqtt/*`, `tests/sqs/*`, white-box SM/EN suites (`tests/{record_extent_flushed,failover_and_readiness,node_isolation,timestamp_lookup,s3_flush}/*`, `tests/{stream_management,raft_multi_sm_failover,multi_sm_failover,en_outage_recovery,cluster_and_atomicity,stream_force_seal_repair}.rs`), `benches/{distributed_kv,concurrent_multi_stream,pipeline_append}.rs`, and `scripts/readiness/stream_manager.rs` | Move store reset, direct inspection, `fault_stream_manager` (which currently `include!`s `src/bin/stream-manager.rs`), white-box SM/PM integration tests (~30+ files) and white-box benches into manager-owned test/example targets. Root E2E launches built manager processes, controls them via public interfaces, tests takeover with a second broker and uses isolated namespaces. Remove root dev SQLx and PM edges, not test coverage. |
| Operator config | `conf/broker.toml:37`, `conf/partition-manager.toml`, `deploy/helm/lake-stream/templates/{configmap-broker,broker-deployment,secret-mysql,configmap-sm,sm-deployment}.yaml` and chart values/policies | Drop `mysql_*`, password rendering, `MYSQL_PASSWORD` secret reference (`deploy/helm/lake-stream/templates/broker-deployment.yaml:104`), broker DB egress and broker TTL/threshold settings. Keep PS and protocol secrets. Validate the rendered TOML with `BrokerConfig`, which denies unknown fields. Make `secret-mysql.yaml` and SM DB settings conditional on MySQL backend selection so an all-Raft deployment renders without any database secret. |
| Automation and docs | `scripts/test_harness/{inventory,render,cluster}.py`, harness tests, CI, PM README, setup guides, `docs/design.md` and `docs/plan/{partition-layer,mqtt-metadata,protocol-sqs}.md` | Only managers selecting MySQL receive database settings. Preserve independent SM/PM backend choices. Change current-state documentation and diagrams at actual cutover, not when approving this proposal. |

### Deployment sequence and rollback boundary

1. Build and qualify the coordinated set of binaries. Do not combine old broker SQL authority and PM authority. Use an isolated, fresh test namespace with new PM state and matching SM, KV and object-store resources. Do not point an empty registry/catalog at retained stream or session data.
2. Start SM and PM with matched cluster/configuration within each manager group. Verify the elected PM can return policy and an empty registry before starting a broker. Only the selected managers may access MySQL. Start a broker with no DB credentials; observe broker registration **then** PS enrollment, table readiness and protocol service. Start a second broker and verify cross-broker discovery.
3. For pre-release deployments requiring reinitialization, explicitly obtain operator authorization and preserve the old environment before retiring it. There is no automatic destructive reset or data migration. Rollback means switching back to the complete isolated old stack and its original data, not downgrading one node or reusing new state. Writes made to the new stack are not backported. A deployment requiring data preservation needs a separate migration design.

## 9. Implementation checklist

Each package starts with a failing contract or characterization test and ends with the indicated evidence. Keep existing SQL as the only live implementation until the replacement is ready; PM work can land behind uncalled APIs. Switch the broker in one coordinated change, not through dual writes, backend flags or a partially migrated production broker. The sequence below is a dependency order, not authorization to deploy.

| ID / prerequisite | Change and tests | Exit evidence |
|---|---|---|
| [ ] M0 — baseline | Record current protocol results and graph paths. Add shared behavior vectors for all 14 tables, including case/byte distinctions, membership races, topic lifecycle, join ordering, offset results, route repair and allocator overflow. Mark intended changes (e.g. full-filter uniqueness) separately from compatibility cases. | Run baseline against the existing broker, identify every expected difference, capture fixture cardinalities and largest supported request sizes. |
| [ ] M1 — M0 | Add `partition-api` DTOs/FlatBuffers, pure rendezvous/ATG helpers, pooled `Managers` transport, class-separated PM ingress/forwarding lanes and PM router arms from sections 1–2. Test all tags, missing fields, direct vs forwarded results, wrong cluster, deadline, admission isolation and retry identity. | Round trips, pooling/admission isolation and fake-leader tests pass; existing placement/PS wire tests remain green. No new manager dependency in API/client. |
| [ ] M2 — M1 | Build PM storage and replay primitives (verified MySQL isolation, Raft prechecks and apply-time revalidation), policy (with follower mismatch checks), read barrier, version staging, lifecycle admission, PM `/healthz` + `/readyz` + `/metrics` + logging, and both registry executors (including bounded due-expiry settlement and durable Kafka join history per ID). Add `components/partition-manager/tests/backends/broker.rs`, wired into `tests/backends.rs`. Extend isolated schema reset to every PM-owned table. | First broker can register through a follower before a PS exists. Equivalent crash/retry outcomes on both backends. Existing map bytes and revision unchanged. |
| [ ] M3 — M2 | Implement section 3 snapshot transfer, install and recovery, decoupling snapshot transfer/install timeouts from `router.rs:199`'s 10 s cap. Exercise storage faults and oversized payload boundaries before unrestricted writes. | Restart a lagging voter from a snapshot larger than 8 MiB containing placement and broker state. Reopen after interrupted install and verify indexes, receipts and counters. |
| [ ] M4 — M3 | Extend SM and `ClusterClient` with token-bearing create/describe and durable `CloseTopicCreates` on both SM backends; implement topic, split-generation binding and ATG operations in each PM backend and broker orchestration (including `Provisioning` auto-create loser handling and unrecorded-partition abort cleanup, commit-ordered ATG epochs and zero thresholds). Use fake SM responses for uncertain create/delete outcomes and real SM for recovery. | Every intermediate state is resumable; no active topic with missing partitions, default binding or terminal route. No winner stream deleted. |
| [ ] M5 — M4 | Implement fenced group persistence (`coordinator_epoch` + live winner + continuous ownership proof), staged assignments, offset revision CAS (with standalone `Empty` materialization returning both revisions and PM-side `FetchOffsets` active-name resolution), group admin and producer blocks. Add competing-coordinator, takeover, unaffected-group stability and delayed-write tests. | Stale snapshots never replace committed state; unrelated broker restarts do not evict unaffected groups; classic Kafka clients recover, visible offsets and IDs match section 6. |
| [ ] M6 — M3 | Implement route checkpoints, atomic shared-route replacement on `ClusterSubRouter`, owner/time reads (removing `owner_death_and_now_ms`'s local-clock self-fast-path and pre-registration GC), safe GC and SQS discovery. Test mesh loss, index lag, interrupted GC and old-incarnation deletion. | A failure to prove a death unreferenced always retains it. Peer repair works across restart without moving protocol KV. |
| [ ] M7 — M4–M6 | Switch `BrokerContext` and all call sites together. Replace readiness, configs, Helm (including conditional MySQL secret / SM Raft templates), Dockerfile/render tests, launchers and fixtures. Remove old broker schema and driver paths. | Kafka-only, MQTT-only, SQS-only, mixed and zero-listener boots all register without MySQL access. No stale settings survive rendering. |
| [ ] M8 — M7 | Complete common/root package isolation from section 8 (relocating white-box SM/PM tests, benches and `fault_stream_manager`) and add a permanent graph check. Update design and runbooks to describe measured, implemented behavior. | Graph assertions, CI, failover, recovery and load matrix below pass. Record actual results separately from the design. |

Split `components/broker-core/src/catalog.rs` (already above 1,000 lines), `atg.rs` and `partition.rs` into focused directory modules before adding code. Extract large test modules, keep internal helpers private and verify new as well as tracked Rust source lengths. Keep backend-specific fixtures out of the public control protocol.

## 10. Verification and exit criteria

### Contract and fault matrix

Use the direct and forwarded paths in `components/partition-manager/tests/backends.rs:534`. Run the same deterministic operation traces against isolated MySQL candidates and a three-voter Raft cluster. Compare typed replies and externally readable state, normalizing generated identifiers and time samples only. Assert placement revision and pending assignment state before and after every broker-only trace. Use test-controlled clocks and failpoints instead of long sleeps.

| Injection / case | Required observation |
|---|---|
| Lose response after durable commit, retry via another PM; reuse ID with different body; retry after receipt GC | Original result once, then mismatch for changed body, expired intent after GC. No second reservation, takeover, weight change or mutation. |
| Reject an invalid call before proposal; separately invalidate a previously valid caller between proposal and apply | No Raft append in the first case. In the second the entry advances applied without changing domain records or creating a receipt. Replay of a prior commit still returns its receipt. |
| Pool defaults to `READ COMMITTED`; reconnect and change isolation on a returned session; commit a new group snapshot between header and member reads | Checkout restores and verifies `REPEATABLE READ` or refuses the session. Each page contains one consistent version. |
| PM lease loss before SQL commit; leader lost after Raft append; quorum unavailable | No uncommitted success. Readback or receipt resolves uncertainty. Follower never returns stale local data. |
| Simultaneous register of a configured ID, duplicate auto boot, delayed old heartbeat, controller crash | One current incarnation per ID, one ID per boot. Old process cannot deregister winner. First death is stable and fenced PS stops. |
| Heartbeat at TTL boundary, backwards/fast clock, leader replacement, stalled renewal | No premature death under the stated bound, no new grant on replay, broker stops owner work by local deadline. Unsafe time blocks irreversible expiry. |
| Topic create interrupted after each SM call and around PM publish; delete/recreate with same name | One active complete manifest; no deletion of adopted streams; offsets from old UUID never resurface. Validate-only leaves no durable change. |
| Pause a create before SM insertion; abort or delete, lose the close ACK, restart SM and retry close. Deliver the create after PM outcome GC. Also run with insertion winning first. | Late insertion is rejected after restore and GC. A winning insert is discovered and removed even without `RecordPartition`. Closing a higher sequence leaves lower open tokens usable. |
| Parallel binding updates and threshold crossings; stale cache refresh after invalidate | Exactly one protected default, no lost CAS update, exact-before-wildcard and dollar isolation hold after restart. |
| Stall a MySQL branch writer after epoch allocation while a second parent publishes; repeat with rollback and reload between pages | No higher epoch becomes visible ahead of the stalled writer. Rollback leaves no hole. A complete reload and incremental catch-up agree after restart. |
| First unseen segment at threshold zero, concurrent repeats, then another level | Exactly one wildcard branch and child, generalized parent, zero exact children and no additional epoch on a repeat. The next level resolves through the persisted child. |
| Group upload missing a chunk, duplicate chunk, failed finalization, takeover during Sync or Join | Old or complete new snapshot only. Staged state survives failover but stale claimant cannot publish. Failed persistence never becomes a successful Join. |
| A → B → A, with and without B acquiring the claim; restart PM before A's delayed snapshot, offset batch or staged finalize | All stale writes fail, even without an intervening claim. A fresh acquisition succeeds; unrelated lower-ranked churn does not evict the owner. |
| Offset commit mixes valid, invalid and duplicate partitions; admin vs nonempty group; later lower offset | Per-item results in request order, no illegal admin write, explicit rewind works, delayed retry cannot undo it. |
| Delay the first delivery of batch X at revision R, commit Y at R, then deliver X without a receipt. Repeat with Y writing the same value. | Y advances to R + 1 exactly once. X returns `Conflict` and cannot overwrite Y. A lost-ACK retry of Y returns its receipt without another increment. |
| More than 1,024 distinct MQTT owners, failed shard, pending Will, replacement during route flush | No protected death GC, no stale checkpoint applied to new peer, original death used for Will timing, mesh repair converges. |
| Maximum-size page, over-limit entry, mixed append batch, corrupt or interrupted snapshot | Reject before partial publication, no unreplicable log entry, no stale/missing index after install. Existing PS movement/failover still works. |

### Commands and environment

These commands are for the **implementation**, not evidence of tests already run. Use the pinned toolchain, `flatc` or `FLATC`, disposable manager-only databases and isolated Raft directories. Manager backend fixtures reset state; never point them at a shared database. Build the process fixtures before E2E.

~~~sh
cargo metadata --locked --format-version 1 --all-features
cargo tree --locked -p broker-core --all-features -e normal,build,dev
cargo tree --locked -p lake-stream --all-features -e normal,build,dev
cargo test --locked -p partition-api -p partition-client
cargo test --locked -p partition-manager --test backends
cargo test --locked -p broker-core -p protocol-kafka -p protocol-mqtt -p protocol-sqs
cargo build --locked --workspace --bins
cargo test --locked -p lake-stream --features fault-injection --test kafka --test mqtt --test sqs_interop
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace --verbose
~~~

- **Graph assertion:** add a CI check over Cargo metadata, not text matching `Cargo.lock`. For each non-manager workspace package independently, check declared optional, target, build and dev edges and walk resolved dependencies, including renamed packages. For transitives follow normal/build edges rather than unrelated crates' own dev dependencies. Reject reachable `stream-manager`, `partition-manager`, SQLx/MySQL drivers, Refinery, OpenRaft, RocksDB and native support packages. Print the shortest offending chain. Test an injected indirect fixture and a harmless workspace-only version declaration. Verify broker binary and broker-core separately; a workspace-wide build alone is not isolation evidence.
- **Deployment assertion:** render Helm with broker enabled, check broker container, init scripts, volumes, network policy and generated TOML, and run the harness config tests. Verify no DB endpoints, secret references, env vars or permissions reach the broker. Manager DB access must remain intact where selected. Run ignored SDK suites separately with their documented prerequisites; a skipped test is not a pass.
- **Backend matrix:** run SM/PM = MySQL/MySQL, MySQL/Raft, Raft/MySQL and Raft/Raft. In every case deny broker DB connectivity and remove broker database environment variables. For all-Raft run with **no MySQL service**. Start with zero enrolled PSs, then add peers. Exercise protocol operations, PM failover, broker restart and PS reassignment. Confirm readiness goes false and recovers as specified; a terminally fenced boot needs a new process.

### Performance and operational acceptance

Measure the same workload and topology before and after. Record backend choices, voter count, broker count, policy, cardinalities, offered load, payload sizes and duration. Run idle, sustained offset commits with route churn, then large group reload/snapshot catch-up concurrently with PS placement. Keep the report separate from the design.

| Signal | Acceptance decision |
|---|---|
| Lifecycle | Zero unintended registration expiries, leadership losses or PS churn in healthy steady state. Renewal p99 below the 2 s budget; no bulk operation monopolizes PM renewal capacity. Record actual failover interruption separately. |
| Correctness and isolation | No lost acknowledged mutations, duplicate producer IDs, false death decisions, or placement revision changes caused by broker-only operations. All four backend combinations pass. |
| Capacity | Compare throughput, PM CPU, commit and read p50/p95/p99, retry rate, Raft lag, snapshot time/bytes and per-class queue depths to baseline. At steady offered load queues and receipt/staging usage must stabilize and drain after the run. Block cutover on unbounded growth or sustained overload. |
| Observability | Count requests by bounded operation class, backend and outcome; track deadline misses, fences, stale claims, staged bytes, oldest pending provisioning, GC backlog and snapshot install failures. Do not put IDs, topics, groups, filters or credentials in metric labels. |

**Definition of done:** the broker is a PM metadata client in every protocol mode; both PM backends enforce the same authority and recovery rules; only the two manager packages can reach driver implementations; and the graph, behavior, failure and deployment evidence above is attached to the implementation review.

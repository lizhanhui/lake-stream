# MQTT Will messages on broker-kv

**Status: implemented on `cursor/will-integration-fe03`.** A serving MQTT broker needs
`BrokerContext::kv`. Deployment requires a fresh V1 schema and a coordinated cutover of
all registry writers. [Qualification](#10-qualification-and-open-gates) covers protocol
behavior and local bursts, not production capacity or every crash window.

SQL decides **whether** to publish. It attaches a Will to a session, then cancels it or
releases a durable job in the transaction that changes the session. `broker-kv` stores
**what** to publish and **how far** dispatch has progressed. Once released, the job
survives session deletion and reuse of the ClientID. Dispatch attempts are at least once;
an append and its KV checkpoint are not one transaction.

[Protocol](#2-protocol-contract) · [Storage](#4-storage-layout) ·
[Lifecycle](#5-session-transactions-and-fencing) · [Dispatch](#6-publication-protocol) ·
[Recovery](#7-recovery-scheduling-and-operations) · [Cutover](#9-deployment-and-rollback)

## 1. Implementation map

| Responsibility | Implementation |
|---|---|
| Start the listener and workers | [`MqttServer::start_with_listeners`](../../components/protocol-mqtt/src/server.rs) creates `WillStore`, `RetainedStore` and `WillCoordinator` over the existing broker context. |
| Admit a Will and track a socket | [`serve_mqtt_stream`, `ActiveSessions`](../../components/protocol-mqtt/src/session.rs), [`acquire_session_lease`, `cleanup_disconnect`](../../components/protocol-mqtt/src/session/lifecycle.rs) and [`client_disconnect`](../../components/protocol-mqtt/src/session/handlers.rs). |
| Decide ownership and deadlines | [`MqttStateStore`](../../components/protocol-mqtt/src/store.rs), [session transactions](../../components/protocol-mqtt/src/store/sessions.rs) and [pure decisions](../../components/protocol-mqtt/src/store/decisions.rs). |
| Store and find work | [`WillStore`](../../components/protocol-mqtt/src/will_store.rs) encodes pairs and applies conditional mutations. [will_work.rs](../../components/protocol-mqtt/src/will_work.rs) implements SQL discovery and job-only updates on `MqttStateStore`. |
| Dispatch and recover | [`WillCoordinator::dispatch`, `Attempt`](../../components/protocol-mqtt/src/will.rs), [`spawn_background` and recovery workers](../../components/protocol-mqtt/src/will/recovery.rs), [`RetainedStore`](../../components/protocol-mqtt/src/retained.rs). |
| Establish owner loss | [`BrokerRegistry`, `owner_death_ms`](../../components/broker-core/src/cluster.rs) fence incarnations and preserve the first confirmed loss. [`KickSession`](../../components/broker-core/src/mesh.rs) targets a specific socket. |

The [earlier SQL design](mqtt-metadata.md) stored one Will per ClientID. Simply moving that
row to a KV “current” key would let a failed takeover overwrite the old Will, or a crash
between lease commit and KV write leave an accepted connection without a body. A fresh
UUID, staged **before** activation, avoids both windows. An epoch alone is insufficient:
deleting and recreating a session can return it to epoch 1.

## 2. Protocol contract

Sources: OASIS [MQTT 3.1.1 including Errata 01](https://docs.oasis-open.org/mqtt/mqtt/v3.1.1/errata01/os/mqtt-v3.1.1-errata01-os-complete.html)
and [MQTT Version 5.0](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html).
The [CONNECT and DISCONNECT decoders](../../components/protocol-mqtt/src/codec/decode.rs)
read wire values. The server checks sender direction and validates overrides before
classifying a close. The table describes the decision, not a delivery acknowledgement.

### 2.1 Acceptance and close classification

| Input | Required behavior | Reference |
|---|---|---|
| CONNECT rejected before activation, or accepted without Will Flag | Neither arms a new Will. A pre-activation rejection leaves the old owner intact. A successful no-Will CONNECT still resolves the old Will. | 3.1.1 §§3.1.2.5, 3.1.4; 5.0 §§3.1.2.5, 3.1.4 |
| Accepted CONNECT with Will | Store the Will before acknowledging success. Preserve QoS, retain, topic, binary payload, and applicable properties including User Property order. Reject unsupported Will QoS or retain in v5. | 3.1.1 `MQTT-3.1.2-8`; 5.0 `MQTT-3.1.2-7..10`, `MQTT-3.1.3-10`, `MQTT-3.2.2-12..13` |
| Valid 3.1.1 client DISCONNECT | Discard the Will. All other connection closures, including takeover, trigger it without a Will Delay. Clean Session controls persistence, not Will suppression. | 3.1.1 `MQTT-3.1.2-8`, `MQTT-3.1.4-2`, `MQTT-3.14.4-3` |
| Valid 5.0 client DISCONNECT, reason absent or `0x00` | Discard the Will, even if the session ends immediately. An omitted reason means Normal disconnection. | 5.0 §§3.14, 3.14.2.1, `MQTT-3.14.4-3` |
| Valid 5.0 client DISCONNECT `0x04` | Publish subject to the ordinary Will Delay and session-end rules. This is **not** a request to bypass delay. | 5.0 §3.1.2.5 including the expiry notification example; Table 3-10 |
| Other valid nonzero client DISCONNECT, e.g. `0x80` or `0x82` | Does **not** cancel the Will. Check sender direction first. A server-only code such as `0x8E` from a client is not a normal disconnect. | 5.0 `MQTT-3.1.2-8`, §3.14 and Table 3-10 |
| EOF, I/O failure, keep-alive timeout, malformed packet, protocol error, server-initiated close or owner failure without normal client DISCONNECT | Trigger the Will. A server-sent DISCONNECT does not stand in for the client's cancellation. Shutdown/failure may defer actual publication until recovery. | Both §3.1.2.5; 5.0 `MQTT-3.1.2-22`, §3.14 |

`client_disconnect` accepts client reasons `0x00`, `0x04`, `0x80..=0x83`, `0x90` and
`0x93..=0x99`. A server-only reason or Server Reference property is invalid.
Only a valid normal disconnect yields `CloseDecision::Cancel`; otherwise the close
triggers the Will. `DisconnectOutcome::Superseded` is a separate SQL result: the
expected connected lease no longer matches.

For MQTT 5, raising a zero CONNECT Session Expiry Interval to a positive value on
DISCONNECT is a protocol error (`0x82`), even with reason `0x00`. The handler checks the
**original** CONNECT value, not the server-capped value advertised in CONNACK. It caps a
valid override before scheduling. MQTT 3.1.1 Clean Session maps to zero or infinite expiry.

### 2.2 Three clocks

The broker uses unsigned seconds on the wire and saturating `u64` Unix milliseconds in storage.
For a closed connection, `C` is the effective close time (§5.3), `D` is Will Delay (default zero),
`E` is the **old** session's effective expiry, and `M` is the optional Will Message Expiry Interval.

```text
session_end = infinity if E == 0xffff_ffff else C + 1000 * E
due         = min(C + 1000 * D, session_end)
expiry_at_ms = absent if M is absent else publish_ms + 1000 * M
```

- Session expiry zero ends the session at close. Only session expiry has the infinity sentinel;
  maximum Will Delay is a finite interval. If Clean Start ends a session earlier, bring `due`
  forward to that end. Never postpone a deadline on retry. See v5 §§3.1.2.4, 3.1.2.11.2, 4.1.
- A connection to the **same session** before the delay elapses suppresses the Will
  (`MQTT-3.1.3-9`). At equality it is too late, even if no sweeper has run. A new session is not
  a resume. See v5 §§3.1.3.2.2 and 3.1.4, especially the explanation following `MQTT-3.1.4-3`.
- Message expiry starts at publication, not CONNECT, close or scheduling (v5 §3.1.3.2.4).
  Forward remaining lifetime and suppress expired copies whose onward delivery has not started
  (`MQTT-3.3.2-5..6`). Preserve zero versus absent. Do not attach a KV expiry to pending work.

### 2.3 Same ClientID decision table

Evaluate the old session under lock **before** installing the new owner. The table assumes an
accepted new connection and an outstanding old Will. `Ready` work is already detached and
cannot be cancelled by any row below.

| Old state | Incoming CONNECT | Old Will | Session Present |
|---|---|---|---|
| Live, delay 0, expiry positive | Resume | Ready at close | 1 |
| Live, delay positive, expiry positive | Resume | Cancel | 1 |
| Live, expiry 0 | Resume or Clean Start | Ready at close, even with delay | 0 |
| Live or waiting | Clean Start | Ready because old session ends | 0 |
| Waiting, before due, unexpired | Resume | Cancel | 1 |
| Waiting, at/after due, unexpired | Resume | Ready; retain original due | 1 |
| Waiting, session expired | Any | Ready before deleting children | 0 |

For example, a Will with `D=30`, `E=10`, `M=60` and client DISCONNECT `0x04` becomes due
10 seconds after close. Resume at +9 cancels it; Clean Start at +9 makes it due at +9. Resume
at +10 cannot cancel it. If recovery first publishes at +14, its absolute message expiry is +74.
The incoming connection's own delay, expiry and Will do not enter these calculations.

`on_takeover` releases at `min(due, now)` unless the old session is resumable and
`now < due`. A still-connected SQL row whose owner is already confirmed dead uses
that death time, not the new CONNECT time, to calculate both deadlines. The old live
MQTT 5 socket attempts DISCONNECT `0x8E`; a 3.1.1 socket closes without it. Eviction
is independent of publication, as exercised by the [cross-node test](../../tests/mqtt/unified_and_failover.rs)
and the [interop model](../../tests/mqtt_interop/mbt/will.rs).

## 3. Ownership and invariants

| Authority | Owns | Does not decide |
|---|---|---|
| Broker SQL, `MqttStateStore` | Session owner, session lifetime, active Will reference, cancel versus release, discovery of outstanding work | Message bytes, whether a router call completed |
| `WillStore` over `broker_kv::PartitionClient` | Immutable Will body, claim token, attempt lease, publish timestamp, retained intent, delivery checkpoints | Whether a reconnect can cancel a Will |
| `PublishRouter` and message streams | Existing canonical append, exchange forwarding and live fan-out | Will scheduling or idempotent append by Will ID |
| `RetainedStore` | Current topic value, permanent generation guard and topic-scoped operation | Will ownership, retries of the message route |
| Registry and mesh | Registration deadline, confirmed owner loss, controller selection and eviction hints | Durable permission to fire or delete |

The [partition client](../../components/broker-kv/src/lib.rs) commits a batch within one
`(TableId, namespace, partition key)` group. Sharing a physical range does not make a
Will group, a retained topic group, SQL and stream appends atomic together.

The design relies on these invariants:

1. Every successful CONNECT with a Will has durable body and progress rows **and** a committed
   session reference. Unattached KV bytes alone never authorize publication.
2. One session points to at most one `Armed` or `Waiting` job. Multiple older `Ready` jobs may
   coexist for that ClientID. A job has a never-reused UUID, not just `(client_id, epoch)`.
3. Exactly one SQL transition wins cancellation versus release. `Ready` never returns to
   `Waiting` and cannot be cancelled. Every release survives physical deletion of the session.
4. Every firing path uses the same KV claim. Only the current token and revision can advance
   progress. A completed route is never intentionally repeated to retry only the retained step.
5. Delete bytes only after durable cancellation, abandoned staging, or terminal dispatch.
   A timeout, empty scan, missing active record or lost lease is not a terminal result.

## 4. Storage layout

### 4.1 SQL: session, work and owner loss

The [V1 schema](../../components/broker-core/migrations/V1__broker_initial_schema.sql)
replaces `broker_mqtt_will` in place. No payload copy, secondary SQL writer or V2 migration
is involved.

- `broker_mqtt_session` is keyed by `client_id VARBINARY(255)`. `session_epoch`,
  `broker_id`, `incarnation_id`, `conn_id` and `connected` identify the owner and its
  status. `expiry_secs`, `disconnected_at_ms` and nullable `expires_at_ms` determine
  session lifetime. `active_will_id BINARY(16) NULL` points to at most one attached job.
  `idx_mqtt_sess_broker` and `idx_mqtt_sess_expires` support reconciliation and expiry.
- `broker_incarnation_death` has primary key `(broker_id, incarnation_id)` and
  `idx_death_time(died_at_ms)`. Its first database timestamp survives later replacements,
  partial recovery and retries. It is not the time a TCP connection physically broke.
- `broker_mqtt_will_work` has no cascading session foreign key. Its UUID remains the
  identity of a detached job, even when the session and its children have been removed.

```sql
CREATE TABLE broker_mqtt_will_work (
    will_id          BINARY(16) NOT NULL PRIMARY KEY,
    client_id        VARBINARY(255) NOT NULL,
    session_epoch    BIGINT UNSIGNED NULL,
    state            TINYINT UNSIGNED NOT NULL,
    delay_secs       INT UNSIGNED NOT NULL,
    created_at_ms    BIGINT UNSIGNED NOT NULL,
    closed_at_ms     BIGINT UNSIGNED NULL,
    due_at_ms        BIGINT UNSIGNED NULL,
    next_wake_ms     BIGINT UNSIGNED NULL,
    retry_count      INT UNSIGNED NOT NULL DEFAULT 0,
    work_version     BIGINT UNSIGNED NOT NULL DEFAULT 1,
    INDEX idx_will_wake (state, next_wake_ms, will_id),
    INDEX idx_will_client (client_id, will_id)
);
```

`session_epoch` is assigned at activation and becomes historical after release. Storing
`delay_secs` here lets SQL decide the close without reading KV. `due_at_ms` records the
MQTT deadline; `next_wake_ms` controls discovery. Transitions and reschedules increment
`work_version`. Writes based on scan results check the version and source state. A
zero-row update is not a winning transition. `LockedWill::lock` matches an attached
job by UUID, ClientID, epoch and expected state.

| Code / SQL state | Session pointer | Next wake | Permitted transitions |
|---|---|---|---|
| `0 Staging` | None | Reservation timeout | `Armed` on lease commit, `Cleanup` on abort or timeout |
| `1 Armed` | Connected owner | NULL | `Waiting`, `Ready`, or `Cleanup` on cancellation |
| `2 Waiting` | Disconnected resumable session | Original due | `Ready` at deadline/session end, `Cleanup` on timely resume |
| `3 Ready` | None | Now or retry | Reschedule, or `Cleanup` after KV `Done` |
| `4 Cleanup` | None | Now or retry | Delete work row after conditional KV cleanup |

Only `Ready` and `Cleanup` can be rescheduled by `retry_will`. A 30-second staging
deadline is fixed at reservation; activation requires `now < next_wake_ms`. A job
does not enter `Cleanup` merely because delivery has failed repeatedly.

### 4.2 KV: one logical group per ClientID

The `keys` helper in [will_store.rs](../../components/protocol-mqtt/src/will_store.rs)
uses the shared `mqtt_retained_table_id` (default 1) and `NS_WILL = 3`. The logical
names `body/<will_uuid>` and `progress/<will_uuid>` are **not textual paths**.
Each row key is 17 bytes: one ASCII prefix followed by the 16 raw, non-nil UUID bytes.

```text
Key::new(table, NS_WILL, exact_client_id_bytes, b"b" || will_id[16])   immutable body
Key::new(table, NS_WILL, exact_client_id_bytes, b"p" || will_id[16])   mutable progress
```

The partition key is the assigned or supplied ClientID, case-sensitive and encoded as
UTF-8. The [ordered codec](../../components/partition-api/src/ordered.rs) handles group
boundaries. Values use version 1, big-endian integers and a one-byte option tag (`0` for
absent, `1` followed by the value for present).

| Row | Fields in order |
|---|---|
| Body | `version:u8`, `will_id:16`, `message_expiry_secs:Option<u32>`, `topic_len:u16`, topic bytes, `metadata_len:u32`, metadata bytes, `payload_len:u16`, payload bytes |
| Progress | `version:u8`, `will_id:16`, `step:u8`, `claim:Option<(token:16, until_ms:u64)>`, `publish_ms:Option<u64>`, `retained:Option<(op_id:16, observed_rev:u64)>` |

Will Delay stays in SQL. The body embeds [`MqttRecordMetadata`](../../components/broker-core/src/record_batch.rs)
with original publisher ClientID, QoS, retain, payload format, response topic, correlation
data, content type and ordered User Properties. Absolute expiry is unset. Decoding checks
the UUID, lengths, exact metadata round trip, publisher, legal progress combinations and
complete consumption. A retained intent's `timestamp_ms` is reconstructed from `publish_ms`.
Neither Will row has a TTL. `WillPair` carries the two revisions separately from the
values. `WillProgress` allows `Pending` with or without a claim and no publication
timestamp or intent. `Prepared` and `Routed` require a claim; `Done` clears it. All
three preserve the publication time and, exactly when retain is set, a retained intent.

**Admission budget.** `WillStore::validate` builds the stage batch before SQL reservation.
Limits are 255 ClientID bytes, 512 topic bytes and 65,535 binary payload bytes. Metadata
counts and lengths must fit their encoded fields. A valid packet can still exceed the
1 MiB WAL frame budget. `two_put_bytes` counts both stage rows, the encoded keys, frame,
revision and receipt. `estimate_single_put_wal_bytes` also checks the largest progress
update. For a nonempty retained Will with nonzero or absent message expiry,
`estimate_retained_put_wal_bytes` includes the generation row and, if applicable, the
eight-byte absolute expiry added at publication. Empty or immediately expired retained
values use a delete. Boundary tests compare the estimate with [partition preflight](../../components/partition-server/src/codec.rs).

### 4.3 Conditional writes and receipts

- `stage` writes body then default `Pending` progress in one batch, both with
  `Condition::Absent`. On a conflict, replay or unresolved outcome it accepts only the
  original body and untouched progress at the same revision.
- `load` checks both rows, including nonzero body revision and progress revision at least
  as recent. `multi_get` is not a snapshot; it rechecks a one-sided read once.
- `cas_progress` updates only progress with `Condition::Revision`. A conflict returns
  `None`. A replayed receipt must match the current revision **and** expected progress.
  A fresh claimant can take over a step, not rewrite its timestamp or retained intent.
- `cleanup` deletes both rows together against their respective observed revisions.
  Both absent is success for authorized cleanup, never proof that publication occurred.

`WillStore::write` uses a new operation UUID per mutation batch and retries
`UnknownOutcome` once with the same ID and bytes. A [partition receipt](../../components/partition-server/src/store.rs)
proves a past commit, not current ownership. No retry uses an unconditional overwrite to
resolve a lost revision.

## 5. Session transactions and fencing

### 5.1 CONNECT and replacement

1. Authenticate, resolve ClientID and validate topic, QoS, retain support and optional
   UTF-8 payload. Authorize `AclOperation::Write` on `AclResource::mqtt_topic` as the
   connecting principal and audit denial. Recovery does not retain credentials or repeat
   the ACL check. The socket must have a live broker registration.
2. For a Will, build `NewWill`, allocate a fresh UUID and validate size. Commit
   `reserve_will` in SQL and stage the KV pair **outside** the lease transaction.
   A known failure can abort only `Staging`; abandoned reservations time out. A no-Will
   connection skips these steps but still resolves the old generation.
3. `try_acquire_session_lease` locks the session by ClientID, then the attached and staged
   jobs in UUID order. For socket-bound stores it checks the acquiring incarnation is
   alive under a shared `broker_node` lock. It checks the old owner's death and samples
   database time after locking. No KV, mesh or router call runs under these locks.
4. Within that transaction, determine Session Present, increment the epoch, activate the
   matching unexpired reservation, resolve the old Will and install the new owner and
   optional pointer. A non-resume purges old subscriptions, cursors, filter floors,
   inflight and inbound QoS 2 rows. A concurrent first insert cannot silently overwrite a
   winner. `acquire_connection` allows up to eight attempts for recognized pre-commit
   lock or duplicate-key errors. An ambiguous COMMIT is **not** retried as a takeover.
5. After commit, target the previous live socket locally or via `MeshMsg::KickSession`
   with its incarnation and connection ID. `register_if_current` rechecks the lease under
   lock before registering locally. Only then send success CONNACK. A lost COMMIT reply,
   failed registration or failed success write invokes conditional close of the candidate
   lease. If activation never committed, the staging reaper can still recover the job.
6. After successful CONNACK, a displaced `ready_will_id` gets a separate dispatch task.
   A slow old route cannot hold up a replacement DISCONNECT or kick. The task is joined
   after the replacement's own close decision. A missed hint leaves SQL `Ready` intact.

MQTT 5 rejection codes include `0x87` for ACL denial, `0x90` for topic, `0x99` for payload
format, `0x9A` for retain, `0x9B` for QoS, `0x95` for `MessageTooLarge` and `0x88` for
other lease/staging failures. MQTT 3.1.1 uses `0x05` for denied writes and `0x03` for
acquisition failure. An admission rejection before activation leaves the prior owner
intact; a transport failure **after** commit cannot roll back the replacement.

### 5.2 Broker registration and socket lifetime

`BrokerRegistry::registration_deadline()` uses a monotonic TTL measured from the start
of registration or a successful heartbeat write. A cached live topology is not a renewal.
Shutdown, invalidation or an elapsed TTL yields no deadline. `wait_for_fence` rechecks
after sleeping because a heartbeat can extend it. The serving loop also checks for kicks
and periodically compares its SQL lease (five-second interval) to catch a missed eviction.

`serve_until_fenced` races session restoration and packet handling against that deadline,
giving the fence priority. If it wins, the broker drops the stalled handler and both
transport halves and aborts the QoS 0 and retained workers **before** retrying SQL.
Handlers also check registration before retained side effects. Cancellation cannot
retract a storage operation already submitted. Local subscription changes, teardown
and socket-bound child writes use the exact owner, not just a potentially recycled epoch.

### 5.3 Close, owner loss and expiry

`PendingClose` preserves the expected `SessionLease`, local monotonic observation,
decision, effective expiry and final cursor batch. `cleanup_disconnect` unregisters
the exact local socket before attempting the SQL transition. `close_session` locks
the session, verifies the complete connected lease (including the active UUID), locks
attached work and calls `owner_death_ms()` under the registry lock. An already closed
or replaced lease returns `Superseded`; a stale close cannot change the next generation.

To compare a local close with confirmed death, `ClockSample` brackets `db_now_ms()` with
monotonic send and receive instants. For a close observed at `O` and database reply `T`,
the interval in database milliseconds is:

```text
earliest = T - elapsed(O, received)
latest   = T - elapsed(O, sent)
```

Subtraction saturates. `Close::effective` uses `latest` if no death is known or if
`latest < died_at_ms`. Equality or overlap favors confirmed death: use `min(died_at_ms, T)`,
trigger with the original lease expiry and ignore the local cancellation, override and
cursors. A delayed SQL reply cannot backdate a cancellation. Orphan recovery requires
confirmed death and rechecks it in the transaction, not just in the discovery pass.

`on_close` moves a cancellation to `Cleanup`, a due trigger to `Ready`, or a future
trigger to `Waiting`. Only `Waiting` keeps the pointer. If the session already ended,
delete it after resolving the job. Otherwise persist the disconnect and monotonic cursor
updates together. `promote_waiting_will` rechecks identity, pointer, version and deadline;
`expire_session` relocks a disconnected lease and releases any attached Will before
deletion. Neither waits for publication to finish.

An immediate release can call `dispatch` directly after the close commits. Failed SQL closes use a 256-entry
supervised queue; the caller keeps the original decision, waits for capacity and retries
at the tail with 50 ms to 2 s backoff. If the worker stops, the connection retries locally
every 250 ms. A pending close is **not** durable before commit. Ordinary teardown waits up to
2 s for the QoS 0 worker after cleanup. `MqttServer::stop` allows 5 s for active connection
drain before warning. Neither bound guarantees SQL completion during an outage. A process
lost before recording a normal DISCONNECT can leave an armed Will that recovery fires.
Likewise, if a remote takeover commits first, an earlier packet at the old socket
cannot undo that decision. The SQL transaction, not packet arrival, determines the winner.

### 5.4 Session replay and ambiguous QoS 2

`restore_persistent_session` restores cursors and retransmits inflight packets first.
After installing live subscriptions, it freezes each non-shared filter's offset range
before accepting SUBSCRIBE or UNSUBSCRIBE. The start respects the cursor or disconnect-time
lookup and the filter floor; the exclusive end is the captured stream high watermark.
[`replay_batch`](../../components/protocol-mqtt/src/tailer.rs) clips overlapping batches
so an old filter cannot follow a growing stream after UNSUBACK.

`OfflineReplay` feeds a 16-entry channel. `next_delivery` drains it before the live queue
(2,048 entries) while the connection loop can still process ACKs, EOF and kicks. Dropping
the replay aborts its worker. For direct and streamed retained replay, `retained_delivery`
applies No Local against the **original publisher ClientID**, even on a new connection.

An inbound QoS 2 DUP whose `broker_mqtt_qos2_in` row is only `Reserved` does not establish
whether append succeeded. `unresolved_qos2` fails closed: no second append, retained
update or successful PUBREC. MQTT 5 sends DISCONNECT `0x80`; 3.1.1 closes. This is
different from non-DUP packet-ID reuse (`0x91` in v5). [Reconcile the publication](mqtt-testing.md#ambiguous-inbound-qos-2)
before resetting a session. The inbound reservation is not a Will checkpoint.

## 6. Publication protocol

### 6.1 Claims and checkpoints

All hints call `WillCoordinator::dispatch(client_id, will_id)` with a 60-second attempt
timeout. `dispatch_ready` requires the matching SQL `Ready` row, not a current session.
An unclaimed or expired nonterminal pair can be claimed for 5 s by revision CAS with a
fresh token. This lease is not a delay before firing.

`Attempt::while_claimed` checks both revisions, progress, token and remaining database
time before polling a side effect. It renews when 3 s remain, including before the first
poll if needed. Renewal and checkpoints serialize on the progress revision. Losing a
renewal stops polling the action; reclaim keeps all durable checkpoints.

| KV step | Dispatcher action | Durable next step |
|---|---|---|
| `0 Pending` | Freeze one logical first publication timestamp for **all** Wills immediately before the first routing attempt. For retained messages pass that time to `prepare_intent` to observe the topic guard revision. CAS timestamp and optional intent before routing or mutating the retained topic. | `1 Prepared` |
| `1 Prepared` | Rebuild `MqttPublishInput` with expiry derived from the frozen timestamp and the original publisher. Call `publish_mqtt`. On error keep the same identity and retry. A successful route with no matching subscribers is still success. | `2 Routed`, only after CAS succeeds |
| `2 Routed` | Never call the router again. If retained, call `apply_intent` with the frozen operation and bytes. Finish on `Applied` or a confirmed superseding mutation. Non-retained jobs skip this call. | `3 Done`, clear claim |
| `3 Done` | Do not route or mutate retained state. Conditionally advance SQL `Ready` to `Cleanup`, even after a lost completion reply. | Physical cleanup only |

There is no atomic commit between `publish_mqtt` and `Routed`. A crash after a successful append,
an error after one Kafka binding committed, or an old in-flight request completing after lease
loss may produce duplicates. Never mark success before the call to avoid them. The guarantee
is **durable at-least-once dispatch attempts** while dependencies recover, not exactly-once
publication or guaranteed subscriber receipt. MQTT QoS 2 on a subscriber connection does not
deduplicate two distinct router invocations. Stronger guarantees require sink-side idempotency
for the canonical stream, each binding and live delivery.

### 6.2 Routing, expiry and retained history

[`PublishRouter::publish_mqtt`](../../components/broker-core/src/publish.rs) uses the ordinary
publish path: an exact Kafka binding can provide the canonical stream, otherwise QoS 1/2
use ATG. Other matching Kafka bindings can receive copies. Live delivery uses `DirectPublish`
for QoS 0, `StreamAdvance` for stream delivery and `SharedDeliver` for shared subscribers.
Unbound QoS 0 needs no stream append. Success does not mean every subscriber acknowledged.

`publish_metadata` reconstructs absolute expiry from `publish_ms`. The [outbound codec](../../components/protocol-mqtt/src/codec/mod.rs)
uses `PublishProperties::from_record_metadata` for remaining lifetime. No retry restarts
message expiry. Will Delay is not forwarded as a PUBLISH property.

Retain false does not touch topic state. For retain true, `prepare_intent` observes
the topic generation and freezes one operation ID before routing. In namespaces 1
(ordinary topics) and 2 (`$` topics), `guarded_batch` mutates **`b"r"` then `b"v"`**
in one exact-topic group. `r` holds the current retained value or is deleted for an empty
payload or expiry at publication. `v` is a permanent one-byte `0x01` marker without TTL;
its **revision**, not its value or the revision of `r`, is `observed_rev`. Puts, deletes
and conditional expiry cleanup advance it. Only live `r` rows are counted or delivered.

`apply_intent` tests `Absent` for generation zero or `Revision(observed_rev)` on the
guard. A committed retry replays the receipt. On conflict, only a durable read of a newer
generation yields `Superseded`; otherwise the error remains retryable. A Will never
prepares a fresh intent after `Prepared`, so even absent → put → delete cannot resurrect
the topic. Unguarded values are readable as generation zero, not a mixed-writer protocol.
Persistent guards cost space per distinct mutated topic.

## 7. Recovery, scheduling and operations

### 7.1 Discovery and fencing

[Recovery workers](../../components/protocol-mqtt/src/will/recovery.rs) run on MQTT-serving
brokers with KV, not redirect-only listeners. On a 250 ms tick, `Schedule` skips missed ticks,
starts a pass on promotion and staggers fallback work by broker ID. A Kafka-only controller
therefore does not prevent progress. These are nominal intervals, not latency guarantees.

| Task | Serving controller | Other serving brokers |
|---|---:|---:|
| Work per state and session expiry | 250 ms | 1 s |
| Connected owner reconciliation | 1 s | 2 s |
| Backlog sample and death-history GC | 10 s | 60 s |
| Namespace 3 orphan audit | 30 s | 120 s |

Each `Staging`, `Waiting`, `Ready` and `Cleanup` sweep has its own 256-row page and up
to four concurrent workers. `WakePage` freezes a database-time cutoff for the pass.
`list_will_work` orders by `(next_wake_ms, will_id)` and returns `WillWorkPage { rows, next }`.
On a full page, `next` comes from the last **raw** SQL key, before decoding. A malformed
job (for example `Ready` without a due time) is logged and skipped, even on an all-invalid
page. Point lookups remain strict. A short page ends the pass; the next pass refreshes
the cutoff. Session GC uses `(expires_at_ms, client_id)` independently.

Promotions, recovered closes and GC can wake the ready worker early. An unfinished
`Ready` attempt (including a busy claim) or failed cleanup can move `next_wake_ms`
with a state/version check. The delay doubles from 250 ms to 4 s plus deterministic
UUID jitter below 25%. A winning completion has already changed the version. Retries
never rewrite `due_at_ms`.

The controller uses registry expiry broadcasts to accelerate owner checks. Periodic scans refresh membership,
page distinct connected `(broker_id, incarnation_id)` pairs and process up to one page
of matching sessions per turn. `BrokerRegistry::confirm_dead` requires a registered
caller and a missing exact owner in its snapshot. `mark_dead` conditionally fences the
same live incarnation against the SQL heartbeat cutoff; a winning heartbeat prevents
expiry. Explicit shutdown can fence without waiting for TTL.

`owner_death_ms()` reads `broker_node` under a shared lock. Only replacement or explicit
dead state establishes loss, not a missing row or a failed refresh. `record_death` keeps
the first timestamp on duplicate keys. Registration also records the outgoing incarnation
before replacing it. `gc_incarnation_deaths` collects up to 256 markers older than a day
with no connected session referencing that incarnation. Failure detection can lag the
actual disconnect; later recovery passes do not start a new Will Delay.

### 7.2 Failure matrix

| Last known durable action | Recovery behavior |
|---|---|
| SQL `Staging`, KV reply lost or write failed | Retry `UnknownOutcome` with the identical batch and verify the pair. If staging cannot be confirmed, do not acknowledge success. Abort or reap the reservation into `Cleanup`. |
| KV stage succeeded; lease transaction rolled back or reply lost | Inspect SQL ownership and work state. Unactivated reservations expire; activated or already superseded jobs follow their actual state. Never infer rollback from a transport error. |
| Lease committed; process died before registration or CONNACK | Treat as accepted owner loss. Exact-owner orphan reconciliation schedules the Will unless takeover already resolved it. |
| Close committed; immediate task never ran | The SQL `Ready` or `Waiting` row remains discoverable. Session deletion does not cascade into it. |
| Controller changed or partition moved mid-claim | Refresh route, reread durable progress, respect unexpired token, resume after lease expiry. `StaleRoute` is not a missing job. |
| `Prepared`; router reply or checkpoint lost | Reload progress. If still `Prepared`, retry with original timestamp and intent; duplicate route possible. A retained receipt does not substitute for `Routed`. |
| `Routed`; retained RPC timed out or worker crashed | Replay the identical topic operation. Do not append again. Preserve a confirmed newer value/deletion. |
| `Done`; SQL transition failed | Re-read `Done` and move to cleanup without repeating side effects. |
| KV deletion succeeded; SQL cleanup reply lost | Both rows absent is success **only for authorized cleanup**. Retry work-row deletion by UUID, state and version. |
| Missing one member of a pair, corrupt value, or active job missing both | Recheck concurrent cleanup and current revisions. If still inconsistent, fail the attempt and retain the job for investigation. Never synthesize a payload, mark success or delete the live reference. |

### 7.3 Orphans and observability

A stage RPC can arrive after reservation cleanup. `audit_wills` pages through namespace 3
separately from due discovery. `AuditScan` restarts a stale cursor at the incomplete ClientID
**inclusively** and remembers the last full key. After eight stalls it defers to the next
pass. `audit_page` checks candidate UUIDs against SQL in a batch, waits one second for
unknown jobs, then checks the job and session pointer again before revision-fenced deletion.
It does not delete on a database error or dispatch from scanned bytes.

[`BrokerMetrics::render_will_metrics`](../../components/broker-core/src/metrics.rs) exports
the following names with prefix `lake_broker_mqtt_will_`:

| Suffix | Meaning |
|---|---|
| `work{state="..."}` | Sampled SQL counts for `staging`, `armed`, `waiting`, `ready`, `cleanup`. Each sampler sees shared work; do not sum across brokers. |
| `oldest_overdue_ms` | Largest positive age past the original `Waiting` or `Ready` deadline, not the retry wake. |
| `activation_duration_us`, `dispatch_lag_us` | Histograms for successful Will acquisition and for `publish_ms` minus original due at preparation. Neither measures subscriber arrival. |
| `claim_conflicts_total`, `renewal_losses_total`, `missing_bodies_total`, `uncertain_routes_total` | Claim contention, failed renewal, missing/invalid pairs for still-`Ready` jobs and uncertain route outcomes. |
| `retained_replays_total`, `retained_conflicts_total` | Retained recovery from `Routed` and confirmed supersession. |
| `close_retries_total`, `retries_total`, `staging_timeouts_total` | Retried SQL closes, successful work reschedules and reaped reservations. |
| `orphan_recoveries_total`, `orphan_cleanups_total`, `stale_cursor_restarts_total` | Recovered sessions, orphan pair cleanup and audit cursor restarts. |

The separate **plural** `lake_broker_mqtt_wills_fired_total` increments only when
`finish_will` wins the SQL transition from `Ready` to `Cleanup` after `Done`. It counts
neither attempts nor subscriber receipts. Inspect logs for malformed SQL work; there
is no dedicated quarantine table or per-client metric.

## 8. Design tradeoffs

This is a partial move toward the [partition-layer design](partition-layer.md). SQL still
serializes the session and its children, avoiding a second authority for takeover.
The indexed work row avoids full KV scans for deadlines. Neither an in-memory timer nor
KV TTL can decide cancellation. The cost is a reservation transaction, multiple KV
writes and reconciliation across stores. The design preserves each obligation, not
total ordering between separately released generations or independent publishers.

## 9. Deployment and rollback

Follow the [operator checklist](mqtt-testing.md#operator-checklist) and
[configuration examples](../../conf/lake-broker.toml). Stop admission, drain connections
and unfinished Wills under the old writer, and reconcile sessions and pending exchanges
before replacing storage. Stop **all** registry writers, including Kafka-only and
redirect-only brokers. Use fresh V1 SQL and MQTT object storage. There is no backfill,
rolling compatibility with old SQL, mesh or retained writers, or automatic preservation
of existing state. If data must survive the reset, arrange a separate preservation procedure.

`WillStore::from_context` checks continuous coverage of namespaces 1, 2 and 3 even with
`mqtt_retain_available = false`: any serving broker can recover a peer's retained Will.
Use exactly one backend:

- `[local_kv]` is for one externally isolated broker. Startup rejects another live
  MQTT peer and a local range that does not cover all required keys.
- `[partition]` requires matching cluster IDs and a shared table. Startup accepts
  routed, pending or transferring ranges to allow sequential starts. Verify working
  routes, bindings and key distribution before traffic; assignment is not availability.

A nonempty `mqtt_server_reference` makes a redirect-only listener exempt. Keep at least
one serving MQTT broker with KV for recovery. A failed stage must not fall back to a SQL
payload. Roll back binaries, schema and object storage together only while fenced and
drained. After admitting new work, drain it first or fix forward.

## 10. Qualification and open gates

### 10.1 Verified behavior

The integrated branch passed **86 unit tests** (38 `broker-core`, 48 `protocol-mqtt`,
including ignored SQL cases), **40 MQTT integration tests** and **10 interop tests**.
Interop includes Eclipse Paho 3.1.1 and 5.0 and seven Rust model seeds. The model uses
the original publisher ClientID for No Local across protocol changes. See the
[qualification notes](../testing/mqtt-will-qualification.md) for the recorded runs,
workload and limitations, and [test prerequisites](mqtt-testing.md#test-prerequisites)
for commands. Use an isolated disposable database; the harness drops tables.

| Coverage | What the fixtures check |
|---|---|
| Store and registry unit tests | Codec and WAL boundaries, dropped KV replies with identical receipt replay, revision-guarded cleanup, invalid work pages, stale epochs, lease expiry, stable death history and delayed database replies. |
| [Admission](../../tests/mqtt/spec_conformance.rs) and [wire semantics](../../tests/mqtt/will_semantics.rs) | Denied, unsupported and oversized Wills leave the old owner intact. Normal cancellation, trigger reasons, expiry overrides, takeover, retained No Local and 2,050-record replay with blocked ACKs. |
| [Recovery regressions](../../tests/mqtt/review_regressions.rs) | Concurrent activations and dispatchers, unswept owner-death takeover, and a retain-disabled fallback peer processing a delayed retained Will and 257 expired reservations. |
| [Local and routed faults](../../tests/mqtt/retained_kv.rs) | A pre-checkpoint interruption permits a duplicate append with frozen metadata. Retries after `Routed`, retained commit, `Done` and KV deletion preserve newer state. A moved range and intervening put/delete do not resurrect a topic. |

### 10.2 Burst results and remaining risk

The [five-pair comparison](../testing/mqtt-will-qualification.md#disconnect-burst-method)
used local KV, loopback, development builds and relaxed MySQL durability. An initial
288-client KV run stopped on CONNACK `0x88` after a MySQL 1213 lease-install deadlock;
it is excluded from timings and does not establish delivery for that interrupted run.

The fresh repeat delivered **1,760 of 1,760 Wills per writer** with no observed duplicates,
remaining SQL jobs or session pointers. The KV writer rejected one of 1,761 publisher
attempts with `0x88` and accepted the retry. It logged one lease-install and four heartbeat
deadlocks; the SQL baseline logged neither. Lease installation takes a shared lock on
the registration row updated by heartbeats, but these logs do not identify a deadlock cycle.
This is an admission risk, not an observed loss of an accepted Will.

Median logical shard writes rose from 0.5 to 6.5 per Will. Median p95 subscriber lag
rose from 842 to 1,383 ms for delayed bursts and from 44 to 68 ms for immediate bursts
(SQL to KV). These are not dispatch-lag histogram values or a production capacity target.
No latency, throughput or storage budget was set.

The [remaining gates](../testing/mqtt-will-qualification.md#fault-coverage-and-outstanding-gates)
include real lost SQL commit replies and wire-level KV timeouts, process death before
CONNACK or while recording normal close, abrupt controller restart under load, range
movement during stage or deletion, renewal loss during a stalled append, partial stream
fan-out and end-to-end corruption alerting. Modeled owner loss and injected interruptions
do not prove those cases. Routed or multi-host bursts, hot reconnects, slow retained
writes, full outage recovery, SQL bytes, receipt growth and peak queue memory remain
unmeasured. Rehearse coordinated drain and rollback before cutover.

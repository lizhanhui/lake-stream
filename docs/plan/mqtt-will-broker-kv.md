# MQTT Will messages on broker-kv

**Status: proposal, not implemented.** Baseline: `develop` at `c456fa1`. Section 1 describes the
code at that revision. Section 2 establishes the protocol requirements. The remaining sections
describe a proposed implementation, including decisions that need review.

**Recommendation:** move the Will message and the record of publication attempts to `broker-kv`.
Keep the decision to cancel or publish in the SQL transaction that changes session ownership.
Once publication becomes mandatory, detach the work from the session so a reconnect, session
expiry or broker restart cannot erase it. Use the existing MQTT publisher and retained store.

This is a bounded step towards [partition-layer M6](partition-layer.md), not a migration of all
MQTT metadata. It removes the large SQL Will value, **not** all SQL access on CONNECT or close.
It does not introduce a public KV API, a new message stream, distributed transactions, or
exactly-once publication. A Will is a future publication; a retained message is the current
value for a topic. A Will affects the retained topic only at publication, and only with Will
Retain set.

For review: [protocol cases](#2-protocol-contract) · [storage](#4-proposed-storage-layout) ·
[races](#53-races-to-resolve-explicitly) · [failure matrix](#72-failure-matrix) ·
[decisions](#8-alternatives-and-decisions-for-review) · [release gates](#102-release-gates).

## 1. Current behavior and constraints

### 1.1 From CONNECT to delivery

| Step | Existing implementation |
|---|---|
| Decode | [`decode_connect`](../../components/protocol-mqtt/src/codec/decode.rs#L316) validates Will flags and reads binary payload, delay and properties. MQTT 3.1.1 Clean Session maps to session expiry `0` or `u32::MAX`; MQTT 5 defaults to `0`. [`decode_disconnect`](../../components/protocol-mqtt/src/codec/decode.rs#L1180) accepts an omitted reason as `0x00`. Its reason list includes both sender directions. |
| Accept | [`serve_mqtt_connection`](../../components/protocol-mqtt/src/session.rs#L237) authenticates, resolves the ClientID, validates the Will topic, QoS, retain support and optional UTF-8 payload, and caps session expiry. [`acquire_session_lease`](../../components/protocol-mqtt/src/session/lifecycle.rs#L24) builds `NewWill` with `publisher_client_id`, `expiry_at_ms = None` and relative `message_expiry_secs`. The ordinary PUBLISH path has a [topic Write check](../../components/protocol-mqtt/src/session/handlers.rs#L212); the CONNECT Will checks do not perform that check. |
| Take ownership | [`MqttStateStore::try_acquire_session_lease`](../../components/protocol-mqtt/src/store.rs#L303) locks the session by ClientID, increments `session_epoch` (starts at 1 on insert), computes Session Present, clears non-resumed children, and upserts or deletes the sole SQL Will. After commit the [connection handler](../../components/protocol-mqtt/src/session.rs#L680) registers locally, sends a remote `KickSession` if necessary, then writes CONNACK. A failed success-CONNACK write triggers abrupt cleanup. |
| Close | [`handle_inbound_packet`](../../components/protocol-mqtt/src/session/handlers.rs#L76) validates the expiry override and sets `fire_will` only for `0x04`. [Teardown](../../components/protocol-mqtt/src/session.rs#L1062) skips cleanup on takeover; otherwise it flushes cursors and drains the QoS 0 worker before [`cleanup_disconnect`](../../components/protocol-mqtt/src/session/lifecycle.rs#L311). This retries SQL up to eight times, tries immediate publication and may remove an expiry-zero session. |
| Schedule | [`try_disconnect_session`](../../components/protocol-mqtt/src/store.rs#L511) and [`try_recover_orphaned_session`](../../components/protocol-mqtt/src/store.rs#L678) cancel or schedule under SQL locks. Delay is capped by session expiry. For immediate firing `fire_at_ms` is set **5 s in the future** as a retry lease, not as a protocol delay. Zero-expiry GC may also be deferred by that lease. |
| Recover | [`WillCoordinator::spawn_background`](../../components/protocol-mqtt/src/will.rs#L44) checks `registry.is_controller()` on a 250 ms tick and listens for expired broker incarnations. [`sweep_due_wills` and `sweep_expired_sessions`](../../components/protocol-mqtt/src/will.rs#L297) each list up to 256 candidates. Only the former calls [`claim_due_will`](../../components/protocol-mqtt/src/store.rs#L1822). Dead-owner recovery retries failed clients for up to eight passes. |
| Publish | [`fire_will_if_epoch_matches`](../../components/protocol-mqtt/src/will.rs#L97) reads session and Will separately, prepares a durable retained intent when applicable, computes publication-relative expiry, calls `publish_mqtt`, marks `published` best-effort, applies retained state, then deletes by epoch. The SQL [session](../../components/broker-core/migrations/V1__broker_initial_schema.sql#L136) and [Will](../../components/broker-core/migrations/V1__broker_initial_schema.sql#L217) share a ClientID key with `ON DELETE CASCADE`. |

[`PublishRouter::publish_mqtt`](../../components/broker-core/src/publish.rs#L219) is the delivery
boundary. An exact Kafka binding supplies a canonical stream; otherwise QoS 1/2 use ATG. Additional
Kafka bindings can be written in parallel. Normal live QoS 0 uses `DirectPublish`, QoS 1/2 use
`StreamAdvance`, and shared subscriptions use `SharedDeliver`. Unbound QoS 0 need not append at
all. [`StreamTailerManager`](../../components/protocol-mqtt/src/tailer.rs#L125),
[`replay_stream_for_session`](../../components/protocol-mqtt/src/tailer.rs#L379) and
[`send_outbound_delivery`](../../components/protocol-mqtt/src/session/handlers.rs#L1281) handle
fan-out, replay, expiry, subscription options and outbound QoS. Router success does not mean that
each subscriber received or acknowledged a packet.

### 1.2 What breaks if we just replace the SQL row with a KV put

- The [original SQL plan](mqtt-metadata.md) put lease acquisition and Will replacement in one
  transaction. A KV put after that commit can leave an accepted connection without a Will. A put
  to a shared `current` key before the commit can destroy the previous owner's Will on rollback.
- Replacing a Will by ClientID currently also replaces an overdue, unprocessed Will. A stale
  worker's epoch check before a network call cannot fence the call itself. `session_epoch` may
  even repeat after physical session deletion. A fenced delete alone does not solve these races.
- A due sweep, immediate caller and expiry sweep can overlap. Moving `fire_at_ms` hides the real
  deadline. A failed publication checkpoint can repeat a route; a non-retained retry currently
  recomputes its publish time. Neither the stream nor the retained topic is in the lease transaction.
- [`BrokerRegistry`](../../components/broker-core/src/cluster.rs#L156) broadcasts differences between
  live membership snapshots. A new controller need not see a historical death. A failed initial
  list, lagged receiver or exhausted retries can strand a connected row without a due time.
- [RetainedStore](../../components/protocol-mqtt/src/retained.rs#L245) already uses KV, including
  exact-topic revisions and operation receipts. Its namespaces, wildcard scans and TTL policy
  must not expose or expire unpublished Wills. See also the [current architecture](../design.md).

## 2. Protocol contract

Sources: OASIS [MQTT 3.1.1 including Errata 01](https://docs.oasis-open.org/mqtt/mqtt/v3.1.1/errata01/os/mqtt-v3.1.1-errata01-os-complete.html)
and [MQTT Version 5.0](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html).
Requirement identifiers below are scoped to the indicated version. Do not import the old
takeover expectation from the tests as a protocol rule.

### 2.1 Acceptance and close classification

| Input | Required behavior | Reference |
|---|---|---|
| Rejected CONNECT, or accepted CONNECT without Will Flag | Do not arm a new Will. Rejection must not displace the existing connection. A successful no-Will CONNECT still resolves the previous connection's Will. | 3.1.1 §§3.1.2.5, 3.1.4; 5.0 §§3.1.2.5, 3.1.4 |
| Accepted CONNECT with Will | Store the Will before acknowledging success. Preserve QoS, retain, topic, binary payload, and applicable properties including User Property order. Reject unsupported Will QoS or retain in v5. | 3.1.1 `MQTT-3.1.2-8`; 5.0 `MQTT-3.1.2-7..10`, `MQTT-3.1.3-10`, `MQTT-3.2.2-12..13` |
| Valid 3.1.1 client DISCONNECT | Discard the Will. All other connection closures, including takeover, trigger it without a Will Delay. Clean Session controls persistence, not Will suppression. | 3.1.1 `MQTT-3.1.2-8`, `MQTT-3.1.4-2`, `MQTT-3.14.4-3` |
| Valid 5.0 client DISCONNECT, reason absent or `0x00` | Discard the Will, even if the session ends immediately. An omitted reason means Normal disconnection. | 5.0 §§3.14, 3.14.2.1, `MQTT-3.14.4-3` |
| Valid 5.0 client DISCONNECT `0x04` | Publish subject to the ordinary Will Delay and session-end rules. This is **not** a request to bypass delay. | 5.0 §3.1.2.5 including the expiry notification example; Table 3-10 |
| Other valid nonzero client DISCONNECT, e.g. `0x80` or `0x82` | Does **not** cancel the Will. Check sender direction first. A server-only code such as `0x8E` from a client is not a normal disconnect. | 5.0 `MQTT-3.1.2-8`, §3.14 and Table 3-10 |
| EOF, I/O failure, keep-alive timeout, malformed packet, protocol error, server-initiated close or owner failure without normal client DISCONNECT | Trigger the Will. A server-sent DISCONNECT does not stand in for the client's cancellation. Shutdown/failure may defer actual publication until recovery. | Both §3.1.2.5; 5.0 `MQTT-3.1.2-22`, §3.14 |

For v5, Table 3-10 permits client reasons `0x00`, `0x04`, `0x80..0x83`, `0x90` and
`0x93..0x99` (inclusive). Keep general packet decoding usable by clients and tests; validate
the sender in the server handler. Replace the ambiguous `clean_disconnect` / `fire_will`
booleans with `Cancel`, `Trigger(cause)` and `Superseded` (another transaction already resolved
this owner). Validate the whole packet before returning `Cancel`.

In particular, a DISCONNECT that changes a zero CONNECT Session Expiry Interval to a nonzero
value is **not** a valid DISCONNECT, even with reason `0x00`. Use v5 `0x82`, retain the original
expiry and trigger the Will (§3.14.2.2.2). Keep the original CONNECT value distinct from the
effective server-capped value advertised in CONNACK (§3.2.2.3.2). Apply a valid override and the
configured cap before computing deadlines. Do not treat a negotiated cap alone as an invalid
client request.

### 2.2 Three clocks

Use unsigned seconds on the wire and checked/saturating `u64` Unix milliseconds in storage.
For a closed connection, `C` is the first close observation, `D` is Will Delay (default zero),
`E` is the **old** session's effective expiry, and `M` is the optional Will Message Expiry Interval.

```text
session_end = infinity if E == 0xffff_ffff else C + 1000 * E
due         = min(C + 1000 * D, session_end)
expiry_at   = absent if M is absent else first_publish_ms + 1000 * M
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

**Compatibility decision:** adopt this table in a separately reviewable behavior change.
The [existing takeover test](../../tests/mqtt/unified_and_failover.rs#L580) expects suppression
with delay zero, expiry zero and Clean Start. The [model](../../tests/mqtt_interop/mbt/session_steps.rs#L123)
also assumes suppression. Correct both; retain a positive-delay resume case proving suppression.
The old v5 socket still receives `0x8E` on takeover; a 3.1.1 socket closes without that packet.

## 3. Proposed ownership and invariants

| Authority | Owns | Does not decide |
|---|---|---|
| Broker SQL, `MqttStateStore` | Session owner, session lifetime, active Will reference, cancel versus release, discovery of outstanding work | Message bytes, whether a router call completed |
| `WillStore` over `broker_kv::PartitionClient` | Immutable Will body, claim token, attempt lease, publish timestamp, retained intent, delivery checkpoints | Whether a reconnect can cancel a Will |
| `PublishRouter` and message streams | Existing canonical append, exchange forwarding and live fan-out | Will scheduling or idempotent append by Will ID |
| `RetainedStore` | Current retained value/deletion and topic-scoped mutation receipt | Will ownership, retries of the message route |
| Registry and mesh | Owner liveness signals, controller preference, connection eviction | Durable permission to fire or delete |

The [client](../../components/broker-kv/src/lib.rs) delegates to the
[Partition API](../../components/partition-api/src/lib.rs#L140).
[`Router::write_batch`](../../components/broker-kv/src/router.rs#L595) rejects mixed groups.
Atomicity is one `(TableId, namespace, partition key)`, **not** one physical server or range.
There is no transaction spanning SQL, Will KV, retained KV or stream append.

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

## 4. Proposed storage layout

### 4.1 SQL: reference and work index, not a second message store

Edit the [initial schema](../../components/broker-core/migrations/V1__broker_initial_schema.sql)
in place when implementing. Add `active_will_id BINARY(16) NULL` to `broker_mqtt_session`.
Replace `broker_mqtt_will` with the following proposed definition. No V2 migration, SQL payload
copy, trigger or cascade from `broker_mqtt_session`.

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

`session_epoch` is assigned at activation, not guessed when staging. It is historical after
release. `delay_secs` is the scheduling input so disconnect never needs a KV round trip.
`due_at_ms` records the MQTT deadline; `next_wake_ms` is a mutable scheduler hint. Use the
existing session indexes for connected owners and expiry. Increment `work_version` on each
transition or reschedule; require the version and expected source state on writes from scan
results. A zero-row update means reread, not success. Check invariants in the adapter, including
that a session pointer and attached job have the same ClientID and epoch.

| Code / SQL state | Session pointer | Next wake | Permitted transitions |
|---|---|---|---|
| `0 Staging` | None | Reservation timeout | `Armed` on lease commit, `Cleanup` on abort or timeout |
| `1 Armed` | Connected owner | NULL | `Waiting`, `Ready`, or `Cleanup` on cancellation |
| `2 Waiting` | Disconnected resumable session | Original due | `Ready` at deadline/session end, `Cleanup` on timely resume |
| `3 Ready` | None | Now or retry | Reschedule, or `Cleanup` after KV `Done` |
| `4 Cleanup` | None | Now or retry | Delete work row after conditional KV cleanup |

Keep `Cleanup` distinguishable from a missing work row throughout deletion. Count cancellations,
aborts and completions when the corresponding transition wins. A separate error code or metrics
can describe blocked work; do not move it to `Cleanup` merely because a retry budget ran out.

### 4.2 KV: one logical group per client

Use the existing MQTT object table (`mqtt_retained_table_id`, default `TableId(1)` in
[BrokerConfig](../../components/broker-core/src/config.rs#L133)). Reserve `NS_WILL = 3` after
checking the deployment's range map. Retained normal and `$` topic namespaces remain `1` and `2`.
Keep the table selection identical on every broker and stable across restarts. A shared table
does not imply shared logical keys. In the [current test map](../../tests/mqtt/helpers.rs#L224)
only namespace 1 is split; add splits **within namespace 3** to exercise real distribution.

```text
Key::new(table, NS_WILL, exact_client_id_bytes, b"b" || will_id[16])   immutable body
Key::new(table, NS_WILL, exact_client_id_bytes, b"p" || will_id[16])   mutable progress
```

Use raw UUID bytes, not hex strings or delimiter parsing. Use the assigned ClientID if generated;
preserve case and UTF-8 bytes. The [ordered codec](../../components/partition-api/src/ordered.rs)
handles escaping, group boundaries and receipt keys. No per-topic Will index, payload chunks,
per-connection task timer, or scan of all Will bodies on the normal due path.

Proposed value codec v1, big-endian integers, explicit option tags (`0` absent, `1` followed by
value), lengths checked before slicing or allocating:

| Row | Fields in order |
|---|---|
| Body | `version:u8`, `will_id:16`, `message_expiry_secs:Option<u32>`, `topic_len:u16`, topic bytes, `metadata_len:u32`, metadata bytes, `payload_len:u16`, payload bytes |
| Progress | `version:u8`, `will_id:16`, `step:u8`, `claim:Option<(token:16, until_ms:u64)>`, `publish_ms:Option<u64>`, `retained:Option<(op_id:16, observed_rev:u64)>` |

The SQL delay is not a PUBLISH property. Encode the other Will properties via
[`MqttRecordMetadata`](../../components/broker-core/src/record_batch.rs#L427) with no absolute
expiry. Reject fields/counts that would be truncated by `encode`, including excess User
Properties. Validate publisher identity, ID/key correspondence, QoS, flags, lengths, exact
consumption, supported versions and legal step/intent combinations. Empty binary payload is a
valid Will. The retained timestamp is the progress `publish_ms`. Neither row has a KV TTL.

**Size admission:** MQTT Will Payload is Binary Data (at most 65,535 bytes), but properties can
be much larger. Retain the current 255-byte ClientID and 512-byte topic limits. Check the full
stage batch and eventual retained mutation before changing ownership. The single-put estimator
in [retained.rs](../../components/protocol-mqtt/src/retained.rs#L225) is not a two-row estimator.
Share or cross-test a batch budget against [`codec::prepare`](../../components/partition-server/src/codec.rs#L86):

```text
frame bytes = 52 + (26 + 2 + 8) + (26 + encoded_receipt_key_len + 40)
            + sum(26 + encoded_key_len + (17 + value_len for put, 0 for delete))
limit       = 1,048,576 bytes
```

Include expiry metadata added at publication. Check the largest progress update as well.
Reject oversize before staging; do not acknowledge a Will that can never fit. A later Kafka
binding or topic limit change can still block routing; retain the job and alert.

### 4.3 Conditional writes and receipts

- Stage both rows in one `write_batch`, body first, both `Condition::Absent`. Initial progress
  is `Pending`, with no token, timestamp or intent. Update only progress via
  `Condition::Revision(last_read_revision)`. Delete both rows together with their own observed
  revisions. Never use `Condition::Any` to repair a conflict.
- Allocate a non-nil operation UUID for each distinct mutation. A retry of an ambiguous RPC
  reuses the same UUID, order, keys, bytes, conditions and TTL. Never reuse the Will UUID for
  every step. The [server receipt path](../../components/partition-server/src/store.rs#L261)
  checks the digest before conditions. A replay returns the original revision, not proof the
  row still has that revision or the caller still owns a claim.
- On `UnknownOutcome`, retry the identical request if available, otherwise read durable state
  before constructing a new conditional transition. On `Conflict`, reread and reevaluate.
  `RequestMismatch`, mixed groups or unsupported codec versions are implementation/configuration
  faults, not transient errors. Treat `multi_get` as a convenience, not a transaction snapshot;
  validate IDs and recheck progress on mutation.

## 5. Proposed connection and session transactions

### 5.1 Accept and replace

1. Finish authentication, assigned-ID resolution, validation and size checks. Authorize
   `AclOperation::Write` against `AclResource::mqtt_topic` as the authenticated principal, not
   as a background worker. Audit rejection without payloads. Recommended policy: authorize at
   admission; no credentials in KV and no second authorization on recovery. Explicitly review
   whether administrative revocation must also affect already accepted Wills.
2. For a new Will, generate `will_id`; insert and commit `Staging` with a bounded deadline.
   Submit the KV batch **outside** SQL. On failure do not displace the old session. Resolve
   uncertain outcomes or mark the staging job for cleanup. A client without a Will skips staging.
3. In `try_acquire_session_lease`, lock the session row, then related work rows in stable UUID
   order. Retain duplicate-insert and deadlock retries. Re-evaluate time and old state after
   acquiring locks. Verify the reservation is still `Staging`, unexpired and belongs to this
   ClientID; if not, abort. Apply §2.3 to the old pointer even for a no-Will CONNECT.
4. Atomically detach the old UUID as `Ready` or `Cleanup`, reset non-resumed children as today,
   assign the new owner/epoch and optional pointer, and activate the staged job as `Armed`.
   Commit before success CONNACK. Never wait for a mesh, KV, stream or subscriber operation while
   holding these locks. A transaction rollback leaves the prior owner and its Will intact.
5. Register the winning socket and evict the old one. Return any released UUID for prompt
   dispatch; the durable index covers a lost notification. A failure writing success CONNACK
   after acceptance is a close, not a staging abort. On an ambiguous SQL commit, read back the
   exact owner and UUID/work state from the primary. Never reactivate or clean a job merely
   because the commit reply was lost; close an uncertain socket and reconcile by owner.

Use v5 CONNACK codes appropriate to the rejection: `0x87` authorization, `0x90` topic,
`0x99` payload format, `0x9A` retain, `0x9B` QoS, `0x95` packet size, `0x97` resource limit,
`0x88` unavailable. Use only valid 3.1.1 return codes (e.g. `0x03` unavailable, `0x05` denied)
or close as required by that version. Do not report a backend outage as an invalid Will.

### 5.2 Close, orphan recovery and expiry

Capture the cause and first close time at the connection loop boundary, before slow cursor flush
or QoS 0 drain. Record cancellation promptly on receipt of a validated normal DISCONNECT.
Use a common database time basis for durable deadlines and claim checks; use monotonic elapsed
time for local retries. Preserve the first close observation across retries rather than restarting
the delay. If a crash erased the actual close time, use the confirmed owner-loss time as an
explicit approximation. Document the resulting failure-detection lag.

```text
close(expected_owner, decision, C, effective_expiry):
    lock session; require connected and exact owner
    lock referenced work, if present; verify Armed + client + epoch
    compute session_end and, if armed, due using section 2.2
    mark disconnected and record C, effective_expiry, session_end
    if no reference:                       no Will transition
    else if decision == Cancel:            detach -> Cleanup
    else if due <= database_now:           detach -> Ready
    else:                                  keep pointer -> Waiting(due)
    if session ends now:                   delete only after pointer is clear
    commit; enqueue any immediate Ready ID
```

`expected_owner` includes ClientID, epoch, broker ID, incarnation and connection ID. Retry of an
already committed close is a no-op; it cannot restart a timer or cancel released work.
For orphan recovery also require confirmed loss of that exact broker incarnation. For expiration,
relock the session, recheck disconnected status, identity, pointer and expiry, promote pending
work, then delete in that transaction. Replace standalone
[`delete_disconnected_session_if_epoch`](../../components/protocol-mqtt/src/store.rs#L829)
on these paths. Subscriptions and inflight rows still cascade. Publication need not finish before
GC because the released job is independent of the deleted session.

Moving the close transaction ahead of the current worker drain must not regress persistent
session replay. Include the final monotonic cursor batch in the owner-checked transaction
when retaining the session; do not let a late flush write into a replacement lease. Remove
the old local subscriptions by exact owner before attempting local Will fan-out. Measure
the ordering of previously queued QoS 0 messages separately; draining that queue must not
move the recorded close time or create a window for cancelling a due Will.

### 5.3 Races to resolve explicitly

| Interleaving | Resolution and test oracle |
|---|---|
| Two CONNECTs stage concurrently | Distinct UUIDs; serialize only the lease commits. The later commit resolves the earlier accepted Will according to §2.3. An aborted contender cleans only its own UUID. |
| Staging timeout versus activation | Compare state and deadline under the work lock. A reaper may only change `Staging` to `Cleanup`; a delayed KV reply cannot reactivate it. A job-only reaper must not subsequently lock the session in reverse order. |
| Resume versus timer or expiry | All read candidates without locks, then lock session followed by work and compare the deadline again. Before due the resume can cancel; at/after due it must itself release the job. No stale timer may act on the new UUID. |
| Local normal close versus remote takeover | Serialize the durable close decision with takeover; submit the normal cancellation before queue draining. A committed cancellation wins. A later teardown is fenced. A received packet lost before durable recording cannot be reconstructed from membership; see §7. |
| Stale kick or out-of-order local registration | [`ActiveSessions`](../../components/protocol-mqtt/src/session.rs#L60) and [`KickSession`](../../components/broker-core/src/mesh.rs#L84) currently compare epochs. Carry the displaced incarnation and connection ID, target only that owner, and revalidate ownership on delayed registration. Do not let an old kick evict a recreated epoch 1. Update mesh codec and dispatcher together. |
| Two controllers, immediate caller and GC | Only `Ready` permits dispatch. Competing workers race on one progress revision; the loser backs off. Discovery is not a claim. A lost or delayed mesh kick never decides the Will. |
| Old owner returns after a partition | Reject stale owner writes and tear down fenced sockets. A newer session cannot cancel already released work, and the old worker cannot mutate the new generation. |

Linearization is the committed SQL decision, not the arrival order of messages on two brokers.
If strict ordering against a client DISCONNECT received but not yet committed is required, a
takeover must coordinate with the old owner and wait for its close decision or confirmed death.
That adds a round trip and can block reconnect during partitions. Do not claim a local queue
alone closes this window.

## 6. Proposed publication protocol

### 6.1 One dispatcher, one recoverable claim

Replace `fire_will_if_epoch_matches(client_id, epoch)` with a dispatch operation keyed by
`(client_id, will_id)`. A detached job may legitimately have no matching session. Read the
committed SQL `Ready` row, then load the KV pair. Never route `Armed` or `Waiting` work directly,
even from a test helper. A stale discovery read cannot revive `Done` or recreate deleted progress.

Use a fresh token and a revision-conditional update to set `until_ms` on unclaimed or expired
progress. Start with the current 5 s lease as a tuning input, renew well before expiry, bound
each RPC, and serialize renewal and checkpoint writes within a worker. Check the token, revision
and remaining lease before side effects. On conflict or uncertain renewal stop initiating work,
reread and let the current owner continue. Never reset step, publish time or intent on reclaim.

| KV step | Action while claimed | Durable next step |
|---|---|---|
| `0 Pending` | Freeze one logical first publication timestamp for **all** Wills immediately before the first routing attempt. For retained messages pass that time to `prepare_intent` to observe the topic revision. CAS timestamp and optional intent before routing or mutating the retained topic. | `1 Prepared` |
| `1 Prepared` | Rebuild `MqttPublishInput` with the saved absolute expiry and original publisher. Call `publish_mqtt`. On error keep the same identity and retry. A successful route with no matching subscribers is still success. | `2 Routed`, only after CAS succeeds |
| `2 Routed` | Never call the router again. If retained, call `apply_intent` with the frozen operation and bytes. Finish on `Applied` or a confirmed superseding mutation. Non-retained jobs skip this call. | `3 Done`, clear claim |
| `3 Done` | Do not route or mutate retained state. Conditionally advance SQL `Ready` to `Cleanup`, even after a lost completion reply. | Physical cleanup only |

There is no atomic commit between `publish_mqtt` and `Routed`. A crash after a successful append,
an error after one Kafka binding committed, or an old in-flight request completing after lease
loss may produce duplicates. Never mark success before the call to avoid them. The guarantee
is **durable at-least-once dispatch attempts** while dependencies recover, not exactly-once
publication or guaranteed subscriber receipt. MQTT QoS 2 on a subscriber connection does not
deduplicate two distinct router invocations. Stronger guarantees require sink-side idempotency
for the canonical stream, each binding and live delivery.

### 6.2 Expiry and retained intent

Use [`PublishProperties::from_record_meta`](../../components/protocol-mqtt/src/codec/mod.rs#L368)
and the normal delivery path, preserving response topic, correlation data, content type, payload
format, ordered User Properties, no-local identity and subscription QoS. Do not send Will Delay as
a PUBLISH property. Never extend message lifetime by restarting the clock after a timeout.
If publication was attempted but the checkpoint is unknown, retry with the same absolute expiry;
expired MQTT copies must not be newly delivered. Test `M=0` separately from an absent interval.

Reuse [`RetainedIntent`](../../components/protocol-mqtt/src/retained.rs#L127) and
[`apply_intent`](../../components/protocol-mqtt/src/retained.rs#L418).
Retain false leaves retained state untouched. Retain true with empty payload routes the empty
message normally and removes the retained value (v5 §3.3.1.3, `MQTT-3.3.1-6..7`). A nonempty
retained value keeps the original absolute expiry. Do not change the mutation on retry according
to the new wall time; [`build_mutation`](../../components/protocol-mqtt/src/retained.rs#L595)
uses the intent timestamp. A previously committed operation replays its receipt without overwriting
a later value. Never fetch a fresh guard and overwrite a newer topic after an ambiguous outcome.
The [existing fresh-attempt loop](../../components/protocol-mqtt/src/will.rs#L175) may prepare
another intent after `Superseded`. For the proposed protocol, a committed `Prepared` record
fixes the observed revision: treat a subsequent conflict as supersession, not permission to
replace a concurrent publication. Review this ordering choice with the retained history gate.

**Review gate: absent-value history.** `observed_rev == 0` maps to `Condition::Absent`. This
cannot distinguish “never written” from “written then deleted” if the original intent never
committed. A receipt protects a *committed* operation, not this case. Reproduce the sequence
`observe absent → pause → other put → other delete → first apply`. For a strict no-resurrection
guarantee, require a durable per-topic generation guard (e.g. row `b"v"` after `b"r"` in the
same retained group). All retained writers and deletions must advance it in the same batch,
including expiry cleanup; keep it beyond value deletion. Persist its observed revision in the
intent and condition the guard mutation even when the value is absent. Recheck consistency on
reads, account for the extra WAL row, test wildcard pagination/counting, and define guard
retention. This is a shared retained-store extension, not an existing guarantee. Review its
cost and scope explicitly; without it, document the narrower guarantee and do not mark the
strict acceptance case complete.

## 7. Recovery, scheduling and operations

### 7.1 Discovery without a KV deadline index

Keep the existing controller tick as a starting point. Run bounded pages per state with separate
budgets for timers, ready jobs, staging, cleanup and session GC. Example discovery query:

```sql
SELECT will_id, client_id, session_epoch, work_version, next_wake_ms
FROM broker_mqtt_will_work
WHERE state = ? AND next_wake_ms <= ?
ORDER BY next_wake_ms, will_id
LIMIT 256;
```

Use keyset continuation by `(next_wake_ms, will_id)` within a pass, then start a new pass for
newly due rows. Advance retry wake-ups with a version guard, bounded exponential backoff and
jitter. A busy lease should wake near expiry; skipped or failing items must not permanently fill
the first page. `Ready` hints must always be finite. Bound workers and total in-flight bytes;
do not block session GC on an unavailable retained topic. No broker-local timer is authoritative.

At startup, on controller acquisition, on lagged expiry broadcasts and periodically:

1. Refresh [registry membership](../../components/broker-core/src/cluster.rs#L214). Page distinct
   connected owners and compare `(broker_id, incarnation_id)` with primary SQL state. A refresh
   error or empty local cache is not evidence of death. Recheck under lock using the registry's
   heartbeat TTL. A changed incarnation or explicit `Dead` is conclusive. A TTL-only expiry
   needs an authoritative fencing decision before recovery, not just a stale snapshot: coordinate
   conditional expiration with the [heartbeat writer](../../components/broker-core/src/cluster.rs#L446)
   and stop the fenced broker serving the old owner. Review this shared registry behavior separately.
2. Recover only still-connected matching sessions through §5.2. Use one death-time estimate per
   dead incarnation for a sweep and persist it as each recovered close time. Never reset it. Retry
   listing as well as individual clients. Reconcile failed local closes while the owner is still
   alive via a bounded supervised retry queue. Preserve the original decision and expiry override.
   On overload stop admitting work rather than silently discarding close requests.
3. Revisit waiting deadlines, expired claims, `Done` jobs, expired reservations and cleanup.
   Run the same dispatcher on fast-path hints and scans. On shutdown stop admission, drain close
   decisions, stop claiming, and leave unresolved jobs recoverable before closing the KV engine.

**Residual failure window:** if a broker dies before it durably records a normal DISCONNECT,
another broker sees only an armed connection and may publish the Will. Likewise failure detection
is not the actual instant of a network break. Record these limits in the operator runbook; a
stronger guarantee needs durable close ingestion and a coordinated handoff, not more sweep retries.

### 7.2 Failure matrix

| Last known durable action | Recovery behavior |
|---|---|
| SQL `Staging`, KV write absent, partial reply or timed out | No success CONNACK. Retry the same batch while reservation is valid or fence it into `Cleanup`. No publication from unactivated data. |
| KV stage succeeded; lease transaction rolled back or reply lost | Inspect SQL ownership and work state. Unactivated reservations expire; activated or already superseded jobs follow their actual state. Never infer rollback from a transport error. |
| Lease committed; process died before registration or CONNACK | Treat as accepted owner loss. Exact-owner orphan reconciliation schedules the Will unless takeover already resolved it. |
| Close committed; immediate task never ran | The SQL `Ready` or `Waiting` row remains discoverable. Session deletion does not cascade into it. |
| Controller changed or partition moved mid-claim | Refresh route, reread durable progress, respect unexpired token, resume after lease expiry. `StaleRoute` is not a missing job. |
| Prepared; router reply or checkpoint lost | Resume with original timestamp and intent; duplicate route possible. Do not skip the route based on a retained receipt. |
| `Routed`; retained RPC timed out or worker crashed | Replay the identical topic operation. Do not append again. Preserve a confirmed newer value/deletion. |
| `Done`; SQL transition failed | Re-read `Done` and move to cleanup without repeating side effects. |
| KV deletion succeeded; SQL cleanup reply lost | Both rows absent is success **only for authorized cleanup**. Retry work-row deletion by UUID, state and version. |
| Missing one member of a pair, corrupt value, or active job missing both | Recheck concurrent cleanup and current revisions. If still inconsistent, quarantine logically, alert and preserve evidence. Never synthesize a payload, mark success or delete the live reference. |

### 7.3 Orphans and observability

Cleanup conditionally deletes the KV pair before removing the SQL job. A late stage RPC after
reservation cleanup can create unreferenced data. Periodically audit namespace 3 in bounded
pages; verify absence of the corresponding SQL job on the primary and recheck after a grace
period before revision-fenced deletion. Every stage must reserve in SQL first; never reuse an
ID. Never delete on SQL unavailability. A KV scan is for reconciliation, not dispatch.

[`Scan::Rows`, `Range` and `Prefix`](../../components/partition-api/src/lib.rs#L77) have different
scopes. A ClientID can have many rows. On `StaleCursor`, restart from the last **incomplete**
group inclusively and deduplicate/recheck rows, not from the next ClientID. Use bounded retries,
resume across passes, and surface lack of progress. Retained's one-current-row restart shortcut
can skip a second Will row. Account for operation receipt growth separately from live body count.

Extend [BrokerMetrics](../../components/broker-core/src/metrics.rs) with state counts, oldest due
age, due-to-dispatch latency, activation latency, close retries, orphan recoveries, claim
conflicts/renewal loss, uncertain routes, retained replays/conflicts, cleanup backlog and corrupt
references. Increment `mqtt_wills_fired_total` on a winning completion transition only, not each
attempt. Metrics are diagnostic, not an exactly-once ledger. Never label with ClientID, topic or
Will ID; log a correlation ID and stage without payloads, credentials or User Properties.

## 8. Alternatives and decisions for review

| Option | Benefits | Cost / disposition |
|---|---|---|
| Keep all Will state in SQL and fix semantics | Smallest change; single transactional lifecycle | Leaves large Will values and publication progress in SQL. Useful baseline for qualification. |
| KV body only, SQL claims and checkpoints | Fewer KV transitions; simpler scheduling | Every publication checkpoint stays in SQL. Consider if measured KV claim latency outweighs the benefit. |
| **KV body + progress, SQL session + work index** | Session/cancellation decision stays atomic; no global body scan; detached jobs survive GC | Extra staging transaction and KV writes, orphan reconciliation, two services required. Recommended for this step. |
| Fully KV-native session group | Lease, Will and epoch-guarded child mutations could share one group | Requires M6 design for every child writer and cross-group discovery. A time-keyed index is a different group and needs repair; moving just the lease breaks existing SQL fencing. |
| Local timer or KV TTL only | Cheap notification or reclamation | Neither represents a durable decision to publish. TTL can erase the only retry evidence. Reject as authority. |

Before implementation, approve the takeover and nonzero DISCONNECT corrections, the SQL boundary,
the admission-time ACL policy, the required retained history guarantee and the owner-death
fencing policy. Decide whether cross-generation publication order needs serialization: the
proposal preserves each obligation, not a total order between separately ready generations or
independent publishers. Ordering by per-client sequence would add head-of-line blocking during
failed delivery. Record latency and storage budgets before measuring the candidate.

## 9. Implementation sequence and rollout

1. **Protocol and regression cases.** Extract pure close/deadline/takeover decisions. Add
   wire and model cases first, separating intentional behavior changes from storage tests.
2. **Store and admission.** Add `components/protocol-mqtt/src/will_store.rs`, export it in
   [lib.rs](../../components/protocol-mqtt/src/lib.rs), introduce typed body/progress codecs,
   fixture builders, conditional operations and size checks. Wire through
   [`MqttServer::start_with_listeners`](../../components/protocol-mqtt/src/server.rs#L87) and
   `MqttRuntime`. Use [BrokerContext's partition client](../../components/broker-core/src/partition.rs#L79);
   do not instantiate another engine.
3. **Transactional lifecycle.** Replace the initial SQL definition and `StoredWill` CRUD, update
   `LeaseAcquireOutcome`, `DisconnectOutcome` and `OrphanRecoveryOutcome` to carry identifiers
   rather than a boolean fast-path permission. Update takeover targeting, close handling, timer
   promotion and session GC as one coherent change.
4. **Dispatch and recovery.** Replace the old epoch-only fire API, due lease and SQL retained
   intent helpers. Leave `broker_mqtt_qos2_in` and normal QoS 2 processing intact. Implement
   recovery loops, conditional cleanup, metrics and fault injection. Resolve the retained guard
   and membership decisions before claiming the corresponding guarantees.
5. **Qualify and cut over.** Run §10 against both local and routed clients. Update the
   [design](../design.md), [partition plan](partition-layer.md), [MQTT testing guide](mqtt-testing.md)
   and broker configuration examples to describe the final prerequisites and recovery contract.

**Deployment policy:** require a usable KV client for every MQTT-serving broker, even when
`mqtt_retain_available=false`. `[local_kv]` is for a single broker; clusters require a common
`[partition]` map and durable storage. Verify ranges, table ID, cluster identity and controller
eligibility before admission. A redirect-only node may omit KV only if it cannot become the sole
Will scheduler. Fail startup clearly on invalid configuration. During transient outages reject
new Will-bearing connections before takeover, keep SQL close decisions operational and retry
pending publications. Never switch storage backends on a read error.

Follow the [development schema policy](../../AGENTS.md): fresh schemas and fixtures, no V2
migration, shadow writes or automatic backfill. Stop admission, drain existing connections and
old scheduled/unfinished Wills under the old binary, and verify no outstanding obligation before
switching all brokers. Do not mix old and new SQL or mesh writers. If existing sessions, retained
data or pending jobs must be preserved across an incompatible reset, stop and design a separate
preservation procedure. Roll back binaries and schema together only while quiescent and drained;
after accepting new work, fence admission and drain or forward-fix first. Never drop pending data
to make rollback possible.

## 10. Validation and acceptance criteria

### 10.1 Test plan

| Layer / existing fixture | Additions and observable assertions |
|---|---|
| Codec and store unit tests | Round-trip binary, empty and 65,535-byte payloads, ordered duplicate User Properties, assigned ClientID and `$` topics. Reject malformed lengths, unsupported versions, truncating metadata, and batches one byte over budget. Compare exactly-at-limit estimates with PS preflight. Exercise conflict, receipt replay, changed-input UUID reuse and same-group deletes. |
| Pure lifecycle model | Inject clock and IDs. Enumerate §2.3, deadlines at `due−1`, `due`, `due+1` ms, zero/finite/infinite expiry, zero/absent message expiry, late timers and saturated arithmetic. Assert pointer/state invariants after each transition. |
| [Spec conformance](../../tests/mqtt/spec_conformance.rs#L208) and [security](../../tests/mqtt/security_and_audit.rs) | Send real 3.1.1 and v5 packets: normal/omitted reason, `0x04` with delay, other client errors, server-only reasons, malformed packets, illegal expiry increase, valid override, cap, EOF and keep-alive. Verify CONNACK rejection and no owner displacement on ACL, unsupported capability or size failure. Observe publish-time expiry after a long connection. |
| [Takeover and failover](../../tests/mqtt/unified_and_failover.rs#L537) and [regressions](../../tests/mqtt/review_regressions.rs#L390) | Replace blanket suppression and SQL-row checks. Cover same-node and cross-node replacement with/without a new Will, 50 KiB body cleanup, concurrent CONNECTs, delayed old kick, recreated epoch, expiry before retry and stale incarnation. Pause each worker at a barrier; assert packets and both stores, not just absence during a short sleep. |
| [Retained crash tests](../../tests/mqtt/retained_kv.rs#L526) | Replace direct SQL marker writes and early epoch-only fire calls with a controlled due clock and failpoints. Crash after intent, route, retained commit and deletion. Race later put/delete and absent→put→delete. Verify no second route after `Routed`, no repeated mutation after receipt replay and no Will rows in wildcard scans/counts. |
| [Delivery and Kafka bindings](../../tests/mqtt/exchange_forwarding.rs) | QoS 0 direct, QoS 1/2 stream and offline replay, shared plus ordinary subscriptions, no-local, retain-as-published, ordered properties, backpressure and maximum packet size. Verify canonical and secondary records and test partial fan-out errors separately from subscriber QoS. |
| [Partition qualification](../../tests/mqtt/partition_qualification.rs), [journal recovery](../../tests/mqtt/partition_journal_recovery.rs), [automatic failover](../../tests/mqtt/partition_auto_failover.rs) | Move a Will range during stage/claim/cleanup, lose replies, reopen the WAL, fence the old PS, interrupt scans between rows of one ClientID. Restart the controller without the original expiry event. Exercise every §7.2 boundary and a backlog larger than one page. |
| [Paho and seeded Rust model](../../tests/mqtt_interop.rs#L501) | Update the independent model, not just server assertions. Track pending and released generations independently of the connected client slot. Exercise both protocols and mixed-version takeovers; preserve the seed for failures. |

After implementation, follow the [CI prerequisites](../../.github/workflows/rust.yml#L173)
(repository toolchain, FlatBuffers compiler, Clang, MySQL 8.4, submodules and Python for Paho).
Run from the repository root:

```sh
cargo test --locked -p protocol-mqtt
cargo test --locked -p broker-kv -p partition-server
cargo test --locked --test mqtt
cargo test --locked --test mqtt_interop -- --ignored --nocapture
```

Use the existing [KV profiling procedure](../testing/profiling-kv.md) as a starting point.
Compare with the SQL baseline at fixed payload sizes, retained ratios and broker counts. Measure
CONNECT and close p50/p95/p99, original-due-to-first-attempt latency, SQL bytes and lock waits,
KV writes and receipt growth per Will, recovery throughput and peak queue memory. Include
reconnect storms, many identical deadlines, a hot ClientID, a slow topic and a full controller
restart. Report the offered load, actual completion rate and unresolved backlog together.

### 10.2 Release gates

- [ ] Every accepted Will is recoverable after loss of the accepting process. Rejected or
      cancelled Wills never route. A replacement cannot erase a due generation.
- [ ] All close and takeover cases match §2, including the exact deadline boundary. No early
      publication; no artificial 5 s delay on an immediate Will. Zero-expiry GC leaves no
      resumable session and cannot drop unfinished work.
- [ ] With healthy dependencies and no ambiguous side effects, one worker routes each released
      Will once. Under injected failures no obligation is silently lost. Duplicates are confined
      to documented uncertainty windows; `Routed` recovery never appends again.
- [ ] Subscriber and Kafka behavior matches ordinary publication. Expiry is stable across retries;
      retained deletion, later-value protection and the agreed absent-history guarantee are tested.
- [ ] After recovery and quiescence, no abandoned `Staging`, due `Waiting`, unfinished `Ready`,
      orphan pair or pending cleanup remains. Deliberately corrupt fixtures stay visible and
      alarmed. Dead-owner reconciliation succeeds without the original event.
- [ ] No full KV scan in the due path, no starvation beyond a page of failed jobs, and no
      unbounded worker growth. Agreed latency, backlog-drain and storage budgets are met.
- [ ] Fresh-schema bootstrap, invalid-configuration refusal, coordinated drain and rollback
      boundaries are documented and exercised before enabling the new writer.

# Zero-SQL MQTT Metadata Architecture on `broker-kv` (`NS 1..=6`)

**Status: implemented (`v0.32.0`, ClientID hash-sharded `NS 3/4/6`, 3-host & 5-host qualified).**
`components/protocol-mqtt` has **zero `sqlx` dependency** and **zero `broker_mqtt_*` MySQL tables**
in [`V1__broker_initial_schema.sql`](../../components/broker-core/migrations/V1__broker_initial_schema.sql).
All mutable MQTT protocol metadata lives in LakeStream's internal WAS-style partition KV layer
(`broker-kv` + embedded `partition-server` + SlateDB + `slatedb-wal` on LakeStream streams) across
six ordered namespaces (`NS 1..=6`), with deterministic ClientID hash sharding across `NS_WILL`,
`NS_SESSION`, and `NS_INDEX`, decoupled logical shards vs. physical ranges, per-shard background
scans, and pre-mutation overload retry.

[Partition layer](partition-layer.md) · [MQTT profiling report](../testing/profiling-mqtt.md) ·
[QoS 2 optimization plan](opt-mqtt.md) · [Testing & cutover checklist](mqtt-testing.md) ·
[Unified MQTT broker](unified-broker-mqtt.md)

---

## 1. Storage Boundaries & Implementation Map

| Authority | Owns | Does not own |
|---|---|---|
| **`broker-kv` (`NS 1..=6`)** | 100% of MQTT protocol state: Retained messages (`NS 1..=2`), Will bodies & dispatch checkpoints (`NS 3`), per-`ClientID` sessions, subscriptions, cursors, filter floors, chunked inflight, QoS 2 markers, Will decisions, and purge tombstones (`NS 4`), `$share` cursors (`NS 5`), and sharded secondary discovery/wake queues (`NS 6`). | Message payload logs, broker liveness heartbeats, ATG/catalog/bindings. |
| **`broker-core` MySQL / OceanBase** | Cluster membership (`broker_node`, `broker_incarnation_death`), authoritative wall clock (`now_ms`), topic catalog (`broker_topic`, `broker_partition`), Kafka exchange bindings (`broker_binding`), ATG (`broker_atg_*`), tier-2 broker route checkpoints (`broker_sub_route`, `broker_shared_sub_route`), and Kafka consumer groups. | Any `broker_mqtt_*` state or per-message/per-session MQTT hot paths. |
| **`PartitionLogManager` + LakeStream** | Ordered canonical `RecordBatch v2` streams (`t/{topic_id}/p/{p}` and `atg/{route_hash}`) and `slatedb-wal` private WAL streams. | Point-mutated session leases, retained lookup state, or Will scheduling. |
| **`BrokerMesh`** | Low-latency cross-broker live delivery (`DirectPublish`, `StreamAdvance`, `SharedDeliver`), route delta broadcast, and socket eviction hints (`KickSession`). | Durable permission to fire a Will or mutate session state. |

### Module Map

| Responsibility | Implementation |
|---|---|
| ClientID hash, shard prefixes & bootstrap range topology | [`client_hash.rs`](../../components/protocol-mqtt/src/client_hash.rs) (`hash_client_id`, `client_bucket_prefix`, `INDEX_SHARD_COUNT = 30`, `build_mqtt_bootstrap_ranges`) |
| Server startup & `NS 1..=6` validation | [`MqttServer::start_with_listeners`](../../components/protocol-mqtt/src/server.rs), `covers_mqtt_objects` |
| Retained messages (`NS 1..=2`) | [`RetainedStore`](../../components/protocol-mqtt/src/retained/store.rs) |
| Will bodies & progress (`NS 3`) | [`WillStore`](../../components/protocol-mqtt/src/will/store/mod.rs), [`will/record.rs`](../../components/protocol-mqtt/src/will/record.rs) |
| Per-`ClientID` session KV (`NS 4`) | [`SessionStore`](../../components/protocol-mqtt/src/session_store/mod.rs), [`session_store/keys.rs`](../../components/protocol-mqtt/src/session_store/keys.rs) |
| `$share` cursors (`NS 5`) & sharded discovery queues (`NS 6`) | [`IndexStore`](../../components/protocol-mqtt/src/index_store/mod.rs) (`keys.rs`, `codecs.rs`, `session.rs`, `will.rs`, `purge.rs`, `scan.rs`, `tests.rs`) |
| State coordinator & pure transitions | [`MqttStateStore`](../../components/protocol-mqtt/src/store.rs), [`store/sessions.rs`](../../components/protocol-mqtt/src/store/sessions.rs), [`store/decisions.rs`](../../components/protocol-mqtt/src/store/decisions.rs), [`will/work.rs`](../../components/protocol-mqtt/src/will/work.rs) |
| Socket lifecycle, teardown admission cap & packet handlers | [`session/mod.rs`](../../components/protocol-mqtt/src/session/mod.rs), [`session/handshake.rs`](../../components/protocol-mqtt/src/session/handshake.rs), [`session/lifecycle.rs`](../../components/protocol-mqtt/src/session/lifecycle.rs), [`session/handlers/`](../../components/protocol-mqtt/src/session/handlers/mod.rs) |
| Will dispatch & per-shard background recovery | [`WillCoordinator`](../../components/protocol-mqtt/src/will/mod.rs), [`will/coordinator.rs`](../../components/protocol-mqtt/src/will/coordinator.rs), [`will/background/`](../../components/protocol-mqtt/src/will/background/mod.rs) (`work.rs`, `gc.rs`, `owners.rs`, `audit.rs`) |
| KV routing & pre-mutation `Overloaded` retry | [`broker-kv/src/router.rs`](../../components/broker-kv/src/router.rs) (`Router::run`, `overloaded_retries_total`) |
| Broker liveness, clock & death facade | [`BrokerRegistry`](../../components/broker-core/src/cluster.rs) (`now_ms`, `owner_death_and_now_ms`, `is_incarnation_alive`, `gc_incarnation_deaths_except`) |

---

## 2. Partition Engine Prerequisites & Keyspace Layout (`NS 1..=6`)

`broker-kv` guarantees atomic single-group `write_batch` within one `(TableId, Namespace, PartitionKey)`,
group-commit coalescing (`GROUP_COMMIT_QUEUE_CAP = 1024`), `DurabilityLevel::Remote` reads,
`MAX_KEYS = 1024`, `MAX_WAL_FRAME_BYTES = 1 MiB`, `4 MiB` scan page cap, and
`MAX_COMPONENT_BYTES = 16 KiB`. Three engine features support zero-SQL MQTT:

- **Read-only CAS guards (`Mutation::check` / `MutationAction::Check`):** Fences child-row writes against
  `b"s"` (`Condition::Revision(lease_rev)`) with **zero WAL data bytes** and without bumping the parent root revision.
- **Intra-group range scans (`Scan::RowRange { partition, start, end }`):** Scans one generation's
  subscriptions, cursors, inflight rows, or purge batch without reading sibling generations.
- **Bounded idempotency receipts (`receipt_ttl_ms`, default 1 h):** 48-byte `[digest: 32][revision: 8][expires_at_ms: 8]`
  receipts written with SlateDB `Ttl::ExpireAfterMillis` + read-time expiry enforcement prevent unbounded receipt growth.

Every serving MQTT broker validates uninterrupted range coverage across **`NS 1..=6`** on
`TableId(mqtt_retained_table_id)` (default `1`):

```text
TableId(mqtt_retained_table_id)
├── NS_NORMAL       = 1   RetainedStore (non-$ topics)
│                          PartitionKey = topic_utf8
│                          RowKey       = b"r" (retained value) | b"v" (permanent generation guard)
├── NS_SYSTEM       = 2   RetainedStore ($ topics; [MQTT-4.7.2-1] isolation)
│                          PartitionKey = topic_utf8
│                          RowKey       = b"r" | b"v"
├── NS_WILL         = 3   WillStore (immutable Will bodies & dispatch checkpoints)
│                          PartitionKey = bucket[2 hex] || ClientID ("00".."ff")
│                          RowKey       = b"b" || will_id[16] (body) | b"p" || will_id[16] (progress)
├── NS_SESSION      = 4   SessionStore (atomic per-ClientID authority & child state)
│                          PartitionKey = bucket[2 hex] || ClientID ("00".."ff")
│                          RowKey       = b"s"                              (SessionRoot)
│                                       | b"w" || will_id[16]               (WillDecision)
│                                       | b"x" || old_gen[16]               (purge tombstone)
│                                       | b"g" || gen[16] || b"S" || filter (subscription)
│                                       | b"g" || gen[16] || b"C" || sid:u32 (stream ACK cursor)
│                                       | b"g" || gen[16] || b"F" || filter || 0x00 || sid:u32 (filter floor)
│                                       | b"g" || gen[16] || b"I" || pid:u16 (outbound inflight / manifest)
│                                       | b"g" || gen[16] || b"K" || pid:u16 || idx:u32 (512 KiB payload chunk)
│                                       | b"g" || gen[16] || b"Q" || pid:u16 (3-stage inbound QoS 2 marker)
├── NS_SHARE_CURSOR = 5   IndexStore (monotonic $share cursors)
│                          PartitionKey = u16_be(group.len()) || group_utf8 || filter_utf8
│                          RowKey       = b"c" || stream_id:u32_be
│                          Value        = v1 || ack_offset:u64_be || updated_at_ms:u64_be
└── NS_INDEX        = 6   IndexStore (secondary self-healing discovery & wake queues;
                           all keys prefixed by 2-hex-char `index_shard(client_id)` in `"00".."1d"`)
                           shard || b"C" || client_id / b"p"                                (monotonic client ptr)
                           shard || b"O" || broker_ord:u32 || inc:u64 || (b's'|b'w') || client_id / b"s" | b"w"||will_id
                           shard || b"E" || expires_at_ms:u64 || client_id / b"e"           (session expiry wake)
                           shard || b"W" || will_id[16] / b"w"                              (primary WillWork)
                           shard || b"T" || state:u8 || next_wake_ms:u64 || will_id[16] / b"i" (Will wake)
                           shard || b"G" || cid_len:u16 || client_id || gen[16] / b"g"      (primary PurgeWork)
                           shard || b"P" || next_wake_ms:u64 || cid_len:u16 || client_id || gen[16] / b"p"
```

---

## 3. Namespace Semantics & Invariants

### 3.1 `NS_NORMAL = 1` & `NS_SYSTEM = 2` (`RetainedStore`)

- Separates ordinary topics (`NS_NORMAL`) from `$`-prefixed topics (`NS_SYSTEM`) so root wildcard scans (`#`, `+`) never cross into `$SYS/*` (`[MQTT-4.7.2-1]`).
- Each topic group stores the current value (`b"r"`) alongside a permanent monotonic generation guard (`b"v"`). Guarded `RetainedIntent` updates ensure delayed Will retained writes or retries can never overwrite a newer publication or resurrect a deleted topic.
- Wildcard `SUBSCRIBE` executes paginated ordered range scans directly against `broker-kv` and streams retained snapshots without an in-memory cluster topic mirror or `MeshMsg::RetainedChanged`.
- Enforces MQTT 5.0 `no_local` by recording the original publisher `ClientID` inside the retained record.

### 3.2 `NS_WILL = 3` (`WillStore`)

- Keyed by `(TableId, NS_WILL, bucket[2 hex] || ClientID)` (`"00".."ff"` via `client_hash::client_bucket_key_bytes`) with a fresh UUIDv4 `will_id` staged **before** session activation — preventing a failed takeover from overwriting an active owner's Will and preventing a recreated session at `session_epoch = 1` from colliding with an older detached Will.
- `b"b" || will_id[16]`: Immutable Will body (topic, QoS, retain, binary payload, `MqttRecordMetadata` including User Property order, optional `message_expiry_secs`, original publisher `ClientID`).
- `b"p" || will_id[16]`: Mutable dispatch checkpoint (`0 Pending`, `1 Prepared`, `2 Routed`, `3 Done`), claim token, attempt lease deadline, frozen `publish_ms`, and `RetainedIntent`.
- **Admission budget:** `WillStore::validate` checks the exact escaped 2-row WAL frame budget against `MAX_WAL_FRAME_BYTES` (`1 MiB`) before staging so oversized Wills fail cleanly at `CONNECT` without disturbing any existing owner.
- **Orphan audit prefix parsing:** `audit_wills` (`components/protocol-mqtt/src/will/background/audit.rs`) extracts `client_id` using `parse_client_bucket_key(&key.partition.key)` (stripping and verifying the 2-byte bucket prefix) so live Wills are never misclassified as orphans. `AuditScan` scans `[start .. [0xff])`, which covers all lowercase ASCII hex prefixes `"00".."ff"` (`0x30..0x66`).

### 3.3 `NS_SESSION = 4` (`SessionStore`)

- **Single-group atomicity:** `SessionRoot` (`b"s"`), every per-Will decision (`b"w" || will_id`), every purge tombstone (`b"x" || old_gen`), and all generation-scoped child rows (`b"g" || gen || ...`) share `(TableId, NS_SESSION, bucket[2 hex] || client_id)`.
- **Lease & child fencing:**
  - `SessionRoot` holds `(generation: Uuid, session_epoch: u64, broker_id, incarnation_id, conn_id, connected, expiry_secs, disconnected_at_ms, expires_at_ms, active_will: Option<ActiveWillRef>)`.
  - Every child mutation (`persist_subscribe_batch`, `delete_subscriptions`, `upsert_cursors_monotonic`, `upsert_inflight_out`, `delete_inflight_out`, inbound QoS 2 stage transitions) appends `Mutation::check(b"s", Condition::Revision(lease_rev))`. Stale sockets immediately fail with `EpochMismatch` without touching `b"s"` or competing with valid owners.
- **Chunked outbound QoS 1/2 inflight (`I` + `K`):**
  - Payloads fitting within a single `1 MiB` WAL frame are stored inline in `b"g" || gen || b"I" || pid`.
  - Larger payloads (up to `INFLIGHT_CHUNK_BYTES * MAX_INFLIGHT_CHUNKS = 512 KiB × 64 = 32 MiB`) are split into `512 KiB` chunk rows (`b"g" || gen || b"K" || pid || idx:u32_be`) keyed with an `inflight_nonce: Uuid`, committed before the manifest `I` row. Transitioning QoS 2 to `PubrelSent` strips payload/metadata/topic and atomically deletes all `K` rows.
- **3-stage inbound QoS 2 markers (`Q`):** Tracks `Reserved -> Committed -> Pubrel` per `(gen, packet_id)` so retransmitted `PUBLISH` before `PUBREL` never duplicates appends, while a `Reserved`-only DUP after an uncertain failure can still resolve cleanly.

### 3.4 `NS_SHARE_CURSOR = 5` (`IndexStore`)

- Stores monotonic `$share/{group}/{filter}` per-stream ACK offsets under `PartitionKey = u16_be(group.len()) || group || filter`, `RowKey = b"c" || stream_id:u32_be`.
- `upsert_share_cursor_monotonic` runs a bounded revision-CAS loop (`Condition::Revision` / `Condition::Absent`), skipping writes when `ack_offset <= existing.ack_offset`.
- **Two-layer stale-writer fence:**
  1. On normal ACK (`complete_outbound_ack`), `NS_SESSION` `delete_inflight_out` (`Check(b"s", Revision(lease_rev))`) executes **first**; `EpochMismatch` aborts before touching `NS_SHARE_CURSOR`.
  2. `upsert_share_cursor` re-verifies `NS_SESSION` `b"s"` matches `(lease_rev, generation, session_epoch, connected = true, socket)` and `BrokerRegistry::is_incarnation_alive` before committing.

### 3.5 `NS_INDEX = 6` (`IndexStore`)

All authority remains in `NS_SESSION = 4` and `NS_WILL = 3`; `NS_INDEX = 6` is a strictly revision-fenced, self-healing secondary discovery plane providing O(due) and O(brokers) ordered `Scan::Range` queries without SQL. Every key is prefixed by the 2-byte lowercase hex `index_shard(client_id)` (`"00".."1d"`, `INDEX_SHARD_COUNT = 30`):

1. **Monotonic client pointer (`shard || b"C" || client_id / b"p"`):**
   - Stores `(kv_revision, connected, broker_id, incarnation_id, expires_at_ms)`.
   - `sync_session_index` CAS-updates `b"C"` when `new_kv_revision > existing.kv_revision`, returns `Ok(false)` **only** when `existing.kv_revision > new_kv_revision`, and treats `existing.kv_revision == new_kv_revision` as idempotent (`Ok(true)` while ensuring the active secondary pointer exists — preventing false `0x88` rejections when an evicted broker's reconciliation projects the new owner's exact `commit_rev` first).
   - `sync_session_index_if_stale` (used on superseded closes in `close_session`) skips the redundant `put(O)` / `put(E)` when `existing.kv_revision == kv_revision`, cutting superseded-close `NS_INDEX` writes during takeover waves while keeping `acquire_connection` and `audit_sessions` strictly idempotent.
   - Moves the active secondary pointer cleanly between `b"O"` (connected owner) and `b"E"` (expiry wake queue) and deletes the superseded pointer.
2. **Connected owner index (`shard || b"O" || broker_ord:u32_be || inc:u64_be || (b's'|b'w') || client_id`):**
   - `broker_ord = (broker_id as u32) ^ 0x8000_0000` preserves signed `i32` byte ordering.
   - A 1-byte subtype (`b's'` for connected `SessionIndexValue` with `RowKey = b"s"`, `b'w'` for `Staging` Wills with `RowKey = b"w" || will_id`) keeps session and staging-Will scans completely isolated (**O(matching rows)**, never exhausting a scan budget on ordinary sessions) while still allowing `list_connected_owners` to jump past each `(broker_id, inc)` owner in 1 probe per shard.
   - `list_connected_owners` performs 1-row jump scans per distinct owner inside each shard, unions/deduplicates across all 30 shards, and **fails closed** on any shard error so `gc_incarnation_deaths_except` never deletes death records based on an incomplete owner view.
3. **Session expiry queue (`shard || b"E" || expires_at_ms:u64_be || client_id / b"e"`):**
   - `list_expired_sessions_in_shard(shard, now_ms, after, limit)` scans `[after, now_ms + 1)` inside one shard in **O(due)**; stale pointers are deleted lazily after verifying `NS_SESSION` `b"s"`.
4. **Will work (`shard || b"W" || will_id / b"w"`) & Will wake queue (`shard || b"T" || state || next_wake_ms || will_id / b"i"`):**
   - Both `W` and `T` are sharded by `index_shard(client_id)`, so `T -> W` (`list_will_work_in_shard`) and `O/w -> W` (`list_staging_wills_by_owner`) stay single-shard.
   - Callers pass `client_id` into `load_will_work(client_id, will_id)`, `abort_will(client_id, will_id)`, and `existing_will_ids(&[(String, Uuid)])`; `expire_staging_wills_for_client` scans only a single shard.
   - `b"W"` stores full `WillWork` (with monotonic `kv_revision` and `work_version` CAS); `b"T"` enables O(due) per-state wake scans (`0 Staging`, `1 Armed`, `2 Waiting`, `3 Ready`, `4 Cleanup`), self-healing stale `b"T"` entries on scan.
5. **Generation purge queue (`shard || b"G"` primary + `shard || b"P"` wake queue):**
   - Idempotent `enqueue_purge_work` (`Condition::Absent` on `b"G"`), O(due) `list_due_purge_work_in_shard` scan on `b"P"`, single-shard `multi_get` on `b"G"`, clean wake replacement on retry, and paired deletion once all `b"g" || old_gen || *` rows and `b"x" || old_gen` are drained.

---

## 4. Session Lifecycle, Takeover & O(1) Clean Start

### 4.1 Lease Acquisition, Takeover & Lock-Free Registration

1. **Will staging (when `CONNECT` carries a Will):** Validate authorization, QoS/retain policy, and WAL frame budget first; reserve `Staging` work in `NS_INDEX` (`b"W"`, `b"T"`, `b"O"`) and stage `b"b"` + `b"p"` in `NS_WILL = 3` **before** modifying `NS_SESSION = 4`. Pre-activation rejections never displace an existing owner.
2. **Atomic `NS_SESSION = 4` CAS batch:** Read `b"s"` (and, if `old.connected`, consult `BrokerRegistry::owner_death_and_now_ms` for confirmed owner death + authoritative `now_ms`). In **one** atomic `write_batch`:
   - Install new `SessionRoot` (`b"s"`) with `Condition::Revision(old_rev)` / `Condition::Absent`.
   - Activate the staged Will (`b"w" || new_id = Armed`) if present.
   - Resolve any old active Will (`Armed` / `Waiting` -> `Ready` / `Cancelled`) per §5.1.
   - On non-resume (`clean_start = true` or expired prior session), swap `generation` to a new UUIDv4 and write `b"x" || old_gen` (O(1) cutover).
3. **Pre-CONNACK index sync & liveness barrier:** Project `b"s"` into `NS_INDEX = 6` (`sync_session_index_with_hint`), verify `BrokerRegistry::is_incarnation_alive(broker_id, incarnation_id)`, and sync Will/purge index entries.
4. **Lock-free local registration (`register_if_current`):** Insert `(kv_revision, socket)` into in-memory `ActiveSessions` (rejecting lower revisions), then confirm `NS_SESSION` `get(b"s").revision == lease_rev`. Zero SQL locks.
5. **Eviction hint:** Send `BrokerMesh::KickSession` targeting the old `(broker_id, incarnation_id, conn_id)` so the prior socket receives `DISCONNECT(0x8E Session Taken Over)` and closes promptly. Every socket also verifies its lease periodically (`5 s`) and against `registration_deadline()`.

### 4.2 O(1) Clean Start & Background Generation Purge

- Because all child rows are prefixed with `b"g" || generation`, `clean_start = true` and `expire_session` never scan or delete child rows inline: `CONNACK` returns after the single O(1) `b"s"` + `b"x" || old_gen` commit (~8–10 ms across 3 hosts even over 1,000+ subscriptions).
- Background purge workers poll `NS_INDEX` `shard || b"P"` across shards, delete `b"g" || old_gen || *` in bounded `Scan::RowRange` batches (`<= 512` keys/batch), remove `b"x" || old_gen`, and remove `b"G"`/`b"P"` once empty.

### 4.3 Disconnect, Orphan Recovery & `BrokerRegistry` Facade

- Normal close (`Close::Local`) and dead-owner recovery (`Close::Orphan`) share `close_session`: confirm `b"s"` still matches the expected socket, atomically update or delete `b"s"` together with `b"w" || will_id` (and up to 64 final monotonic cursors when persisting), then sync `NS_INDEX`.
- In `cleanup_disconnect` (`session/lifecycle.rs`), `active_sessions.unregister(...)` runs **before** acquiring a `MqttRuntime::close_semaphore` permit (`DEFAULT_CLOSE_CONCURRENCY = 128`) so live routing stops immediately while bounding teardown KV concurrency.
- `BrokerRegistry` (`components/broker-core/src/cluster.rs`) encapsulates the only MySQL calls `protocol-mqtt` indirectly relies on: `now_ms()`, `owner_death_and_now_ms()` (persisting the first confirmed death in `broker_incarnation_death(broker_id, incarnation_id, died_at_ms)` so later retries never backdate or slide deadlines), `is_incarnation_alive()`, and `gc_incarnation_deaths_except(active_owners)`.

---

## 5. OASIS Will Protocol Contract, Dispatch & Failure Matrix

### 5.1 Acceptance, Close Classification & Three Clocks

- **Cancel vs. Trigger:** Only a valid MQTT 3.1.1 `DISCONNECT` or MQTT 5.0 `DISCONNECT` with omitted reason or `0x00` yields `CloseDecision::Cancel`. MQTT 5.0 `DISCONNECT(0x04)`, other valid nonzero client reasons (`0x80..=0x83`, `0x90`, `0x93..=0x99`), protocol errors, keep-alive timeouts, EOF/I/O failures, takeovers, and broker crashes trigger the Will. Raising a zero `CONNECT` Session Expiry Interval to positive on `DISCONNECT` is a protocol error (`0x82`, checked against the original `CONNECT` value) and does **not** cancel the Will.
- **Three clocks** (`C` = effective close time or first confirmed `owner_death_ms`, `D` = Will Delay seconds, `E` = old session effective expiry seconds, `M` = optional Will Message Expiry Interval):
  ```text
  session_end  = infinity if E == 0xffff_ffff else C + 1000 * E
  due          = min(C + 1000 * D, session_end)
  expiry_at_ms = absent if M is absent else publish_ms + 1000 * M
  ```
- Resuming the **same session** strictly before `due` (`now < due`) cancels a `Waiting` Will (`[MQTT-3.1.3-9]`). At `now >= due`, or on `Clean Start` / session end, the Will transitions irrevocably to `Ready` — even if no background sweeper has run yet. Message expiry starts at first publication (`publish_ms`), never at `CONNECT` or close, and never restarts on retry.

### 5.2 Publication Checkpoints (`WillCoordinator`, `NS_WILL = 3`)

Every firing path claims `b"p" || will_id` with a fresh claim token + lease deadline and advances monotonically:

| Stage | Action | Replay / Retry Guarantee |
|---|---|---|
| `0 Pending` | Freeze `publish_ms` and allocate `RetainedIntent` (if `retain == true`), then CAS `Pending -> Prepared`. | Message expiry clock and retained intent identity are immutable across retries. |
| `1 Prepared` | Publish via `PublishRouter` (canonical stream, Kafka exchange bindings, live `BrokerMesh` fan-out), then CAS `Prepared -> Routed`. | Uncertain append before `Routed` may duplicate (at-least-once); once `Routed`, message append is never repeated. |
| `2 Routed` | If `retain == true`, apply guarded `RetainedIntent` to `RetainedStore` (`NS 1..=2`), then CAS `Routed -> Done`. | Guarded intent prevents overwriting a newer retained value or resurrecting a deleted topic. |
| `3 Done` | Transition `NS_SESSION` `b"w" || will_id` and `NS_INDEX` `b"W"`/`b"T"` to `Cleanup`, delete `NS_WILL` `b"b"` + `b"p"` pair, then delete `b"W"`/`b"T"`/`b"w"`. | Never repeats routing or retained mutation; missing `b"b"`/`b"p"` is terminal **only** during authorized `Cleanup`. |

### 5.3 Failure Matrix

| Failure Window | Recovery Behavior |
|---|---|
| `Staging` reserved; KV stage reply lost or failed | Retry `UnknownOutcome` with identical receipt; if unconfirmed, reject `CONNECT` without displacing any owner and reap abandoned `Staging` reservation into `Cleanup`. |
| KV stage succeeded; `NS_SESSION` lease CAS lost or failed | Inspect `NS_SESSION` `b"s"` / `b"w"`; unactivated staging reservations expire into `Cleanup`, while activated jobs follow their authoritative `NS_SESSION` state. |
| `NS_SESSION` close committed; immediate dispatch task died | `NS_INDEX` `Waiting`/`Ready` wake entry (and `NS_SESSION` `b"w"`) remains discoverable by any serving MQTT broker's recovery loop. |
| Crash between `NS_SESSION` mutation and `NS_INDEX` update | `WillRecovery` reconciles against authoritative `NS_SESSION` `b"s"`/`b"w"`; stale `NS_INDEX` entries self-heal lazily on scan. |
| Crash after `NS_WILL` pair deletion before `NS_INDEX` cleanup | `Cleanup` retries idempotently; both `b"b"` and `b"p"` absent is success under `Cleanup`, deleting remaining `b"W"`/`b"T"`/`b"w"` markers. |

---

## 6. ClientID Hash Sharding, Range Placement & Overload Resilience

### 6.1 Motivation & B11 Hotspot Evidence (2026-12-30)

Prior to ClientID hash sharding of `NS_INDEX`, `NS_SESSION` carried an ad-hoc 2-byte FNV-1a hex prefix while `NS_INDEX` keys were `tag || client_id`. Splitting `NS_INDEX` at `(NS_INDEX, "O")` partitioned by **record tag** rather than by **ClientID**:

- R9 (`"".."O"`) held every client's `C`/`E`/`G` keys; R10 (`"O"..+inf`) held every client's `O`/`P`/`T`/`W` keys. Every `CONNECT`/`DISCONNECT` touched both ranges (`C` and `O`) regardless of `client_id`.
- In the 5-broker / 10-range cloud layout, both hot index ranges co-located with session ranges (`en4` hosted R4+R9, `en5` hosted R5+R10, while `en3` hosted cold R3+R8 with zero traffic).
- On B11 (`10,000` simultaneous cross-broker reconnects under 100k live connections, RF=3 `S3`):
  - **819–900 / 10,000** reconnects failed with `CONNACK 0x88` (`session lease txn failed ... partition server busy`).
  - `lake_ps_throttled_overloaded_total` spiked to `60,699` on `en4` and `20,359` on `en5` (vs. `0` on `en3`); `sql_index_sync_errors_total` reached `92–155` per broker.
  - Raising `HostConfig::concurrency` from `2048` to `4096` (the hard ceiling in `components/partition-server/src/host.rs`) only reduced errors to `742`; disabling `expect_absent` worsened them to `1,029`.
  - The benchmark driver drops all wave sockets before acquiring `ramp_sem` (`examples/mqtt_cluster_bench.rs`), creating an unbounded teardown storm, while `PartitionServer::dispatch` fails fast via `try_acquire()` and `broker-kv` `Router::run` previously did not retry `Error::Overloaded`.
  - Displaced brokers' superseded closes also ran `reconcile_session_index_from_kv` + `delete_owner_session_pointer`, roughly doubling `NS_INDEX` RPC pressure during takeovers.

### 6.2 Deterministic Hash & Two-Tier Prefix Design (`client_hash.rs`)

```mermaid
flowchart LR
    CID["client_id"] --> Hash["hash_client_id: FNV-1a + fmix64"]
    Hash -->|"top byte 00..ff"| Bucket["bucket prefix (256)"]
    Hash -->|"mod 30 -> 00..1d"| Shard["index shard (30)"]
    Bucket --> NSWill["NS_WILL: bucket||client_id"]
    Bucket --> NSSess["NS_SESSION: bucket||client_id"]
    Shard --> NSIdx["NS_INDEX: shard||tag||..."]
    NSSess -->|"5 ranges (1/host)"| Hosts["PS Hosts en1..en5"]
    NSIdx -->|"5 ranges (6 shards/host)"| Hosts
```

- **Hash function (`hash_client_id`):** Version-independent 64-bit FNV-1a over `client_id.as_bytes()` followed by a Murmur3 `fmix64` avalanche finalizer (zero extra crate dependencies; eliminates raw FNV-1a low-bit weakness on sequential/common-suffix ASCII ClientIDs). Guarded by golden hash vector tests (`hash_client_id("device-000001") == 8_106_918_177_877_711_178`). Never use `std::collections::hash_map::DefaultHasher`.
  ```rust
  pub fn hash_client_id(client_id: &str) -> u64 {
      let mut h: u64 = 0xcbf2_9ce4_8422_2325;
      for &b in client_id.as_bytes() {
          h ^= b as u64;
          h = h.wrapping_mul(0x0000_0100_0000_01b3);
      }
      h ^= h >> 33;
      h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
      h ^= h >> 33;
      h = h.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
      h ^= h >> 33;
      h
  }
  ```
- **256-bucket prefix (`"00".."ff"`) for `NS_SESSION` and `NS_WILL`:** `client_bucket = (hash >> 56) as u8`. Because neither namespace performs tag-ordered range scans (only point ops and full-namespace audits), keeping 256 buckets preserves arbitrary physical split points (`3`, `5`, `8`, `16`, ..., `256` ranges) with zero key-format migration.
- **Fixed compile-time `INDEX_SHARD_COUNT = 30` (`"00".."1d"`) for `NS_INDEX`:** `index_shard = (hash % 30) as u8`.
  - **Why fixed compile-time constant:** Prevents broker/bootstrapper config drift and silent split-brain key mismatches without adding a PM schema version.
  - **Why `30` (vs. `16` or `32`):** `30` divides evenly across `2, 3, 5, 6, 10, 15, 30` hosts (**0% hot-range skew** on both 3-host and 5-host clusters, vs. 33% skew for 16 on 5 hosts and 17% skew for 32 on 5 hosts) while keeping background scan fan-out bounded at 30 shards.
- **Atomicity & co-location invariants:**
  - `NS_SESSION` (NS=4) and `NS_INDEX` (NS=6) are distinct namespaces (separate physical ranges). Single-group atomic `write_batch` applies strictly within one `(TableId, Namespace, PartitionKey)` (`broker-kv` `same_group` check).
  - Within `NS_INDEX`, all 7 tags (`C`, `O`, `E`, `W`, `T`, `G`, `P`) for one `client_id` share `index_shard(client_id)` and therefore land on the same physical `NS_INDEX` range (eliminating cross-host `C`/`O` splits and coalescing in the same group-commit queue), while remaining distinct `PartitionKey`s.

### 6.3 Decoupled Physical Range Layout (`build_mqtt_bootstrap_ranges`)

Logical shard count is **decoupled from physical range count**. Bootstrapping one range per logical shard across 2–3 namespaces would open 60–90 SlateDB instances and RF=3 WAL streams (12–18 ranges/host), inflating RSS, L0 flush S3 PUTs, failover time, and `HostConfig::capacity_ranges` (default `64`).

Instead, `protocol_mqtt::client_hash::build_mqtt_bootstrap_ranges(num_hosts, table, binding_template)` assigns **1 `NS_SESSION` range and 1 `NS_INDEX` range per PS host** (shared by `examples/mqtt_cluster_bench.rs` and tests):

- **3-host lab layout (8 ranges, 2–3/host):**
  - `R1` (`s0`): `-inf .. (NS_SESSION, "")` (cold: `NS_NORMAL`, `NS_SYSTEM`, `NS_WILL`)
  - `R2..R4` (`s0..s2`): 3 `NS_SESSION` ranges (`"".."55"`, `"55".."aa"`, `"aa"..NS_SHARE_CURSOR`)
  - `R5` (`s1`): `(NS_SHARE_CURSOR, "") .. (NS_INDEX, "")` (cold: `NS_SHARE_CURSOR`)
  - `R6..R8` (`s0..s2`): 3 `NS_INDEX` ranges — 10 logical shards/range (`"".."0a"`, `"0a".."14"`, `"14"..+inf`)
- **5-host cloud layout (12 ranges, 2–3/host):**
  - `R1` (`s0`): `-inf .. (NS_SESSION, "")` (cold: `NS_NORMAL`, `NS_SYSTEM`, `NS_WILL`)
  - `R2..R6` (`s0..s4`): 5 `NS_SESSION` ranges (`"".."33"`, `"33".."66"`, `"66".."99"`, `"99".."cc"`, `"cc"..NS_SHARE_CURSOR`)
  - `R7` (`s1`): `(NS_SHARE_CURSOR, "") .. (NS_INDEX, "")` (cold: `NS_SHARE_CURSOR`)
  - `R8..R12` (`s0..s4`): 5 `NS_INDEX` ranges — 6 logical shards/range (`"".."06"`, `"06".."0c"`, `"0c".."12"`, `"12".."18"`, `"18"..+inf`)

Any hot range can later be split on any `"00".."ff"` (`NS_SESSION`/`NS_WILL`) or `"00".."1d"` (`NS_INDEX`) boundary without key migration. Consistent-hash / rendezvous range placement in PM is deferred until elastic broker add/remove is in scope (static balanced assignment suffices for fixed clusters).

### 6.4 Event-Driven Coalesced Discovery Scans & Failure Semantics

Background discovery loops combine **shard-targeted local event signals** (`components/protocol-mqtt/src/will/background/signals.rs`) with **longer periodic fallback sweeps** and **per-shard independent cursors** (`SHARD_SCAN_CONCURRENCY = 4`), eliminating both 30-shard broadcast fan-out on hot-path notifications and high-frequency idle polling (see [`mqtt-event-driven-scans.md`](mqtt-event-driven-scans.md)):

- **`ShardSignal` (`AtomicU32` 30-bit dirty mask + `Notify`)** for `Ready` (`0 ms` debounce), `Cleanup` (`25 ms` burst coalescing), and `Purge` (`50 ms` burst coalescing): hundreds of disconnects or clean-start takeovers hitting the same shard merge into one bit and 1 single-shard `Scan::Range` RPC; full pages re-arm the shard immediately.
- **`DeadlineSignal` (`[AtomicU64; 30]` earliest due timestamp + `Notify`)** for `Waiting` Wills and session `Expiry`: merges future deadlines per shard into a single wake-up at `min(due_at_ms)` and verifies against `will_now_ms()` on wake to stay immune to wall-clock skew.
- **Periodic fallback:** rotating slices of `TIMER_SHARDS_PER_TICK = 6` shards at `TIMER_SCAN_CONCURRENCY = 2` (`1.5 s / 2.5 s` for `Ready`/`Waiting`/`Staging`/`Expiry` — full 30-shard cycle in `7.5 s` controller / `12.5 s` peer; `2 s / 3 s` for `Cleanup`/`Purge`; `3 s / 6 s` for `Owners` with `500 ms` fast local retry on error or continuation + instant `BrokerRegistry::subscribe_expired()`).

| Operation | Scan key inside shard `s` | Strategy & failure semantics |
|---|---|---|
| `list_expired_sessions_in_shard(s, cutoff, after, limit)` | `s \|\| E \|\| ..cutoff` | Per-shard cursor in `expire_sessions`; bounded wave scan (`SHARD_SCAN_CONCURRENCY = 6`); failing shard keeps its cursor without blocking healthy shards |
| `list_connected_owners(after, limit)` | `s \|\| O` (jump per distinct owner) | Parallel scan across all 30 shards (`for_each_shard`), union/dedup `(broker_id, inc)`. **Fail-closed:** returns `Err` if *any* shard fails so `sample_backlog` skips `gc_incarnation_deaths_except` |
| `list_connected_sessions_by_broker_in_shard(s, broker, inc, after, limit)` | `s \|\| O \|\| broker \|\| inc` | Per-shard cursor `(shard_idx, Option<String>)` in `OwnerPage` / `recover_owner_page` |
| `list_staging_wills_by_owner(broker, inc, limit)` | `s \|\| O \|\| broker \|\| inc` (`RowKey = w\|\|id`) | Bounded parallel scan across shards; single-shard `multi_get` on `s \|\| W \|\| id`; capped at global `limit` |
| `list_will_work_in_shard(s, state, cutoff, after, limit)` | `s \|\| T \|\| state \|\| ..cutoff` | Per-shard `WakePage` in `sweep_loop`; single-shard `multi_get` on `s \|\| W \|\| id`; failing shard retries next tick |
| `list_due_purge_work_in_shard(s, cutoff, after, limit)` | `s \|\| P \|\| ..cutoff` | Per-shard wave sweep in `purge_generations`; single-shard `multi_get` on `s \|\| G` |
| `sample_will_backlog(now)` / `count_will_work()` | `s \|\| W` | Bounded parallel scan (`4096 / 30` rounded up per shard) and aggregate sum / max overdue |
| `count_purge_work()` | `s \|\| G` | Bounded parallel scan per shard and sum |
| `expire_staging_wills_for_client(client_id, wake)` | `index_shard(client_id) \|\| W` | Single-shard scan only (no fan-out) |
| Point ops (`C`, `O`, `E`, `W`, `T`, `G`, `P`, `NS_SESSION`, `NS_WILL`) | Direct prefix from `client_id` | Single-shard RPC; zero fan-out |

Convenience cross-shard wrappers (`list_expired_sessions`, `list_will_work`, `list_due_purge_work`, `list_connected_sessions_by_broker`) remain available for tests and one-shot callers via `for_each_shard`.

### 6.5 Companion Overload Handling & Tuning Knobs

1. **Pre-mutation `Overloaded` retry in `broker-kv` (`components/broker-kv/src/router.rs::Router::run`):**
   - `PartitionServer::dispatch` rejects `Error::Overloaded` via `self.slots.try_acquire()` strictly **before** any mutation, making it 100% safe to retry idempotently for reads, scans, and writes without `UnknownOutcome` ambiguity (while preserving `UnknownOutcome` if a prior attempt was already uncertain).
   - Bounded exponential backoff with jitter (`OVERLOADED_BACKOFF_BASE_MS = 5 ms`, `OVERLOADED_BACKOFF_CAP_MS = 100 ms`, `MAX_OVERLOADED_RETRIES = 12`, strictly bounded by the request `deadline`) protects **every** KV path uniformly (`acquire_session_lease`, `sync_session_index`, `confirm_lease_current`, `restore_persistent_session`, `persist_subscribe_batch`, `WillStore::stage`, `close_session`, `delete_best_effort`).
   - Exhausted `BrokerError::Partition { source: broker_kv::Error::Overloaded { .. }, .. }` maps cleanly to `CONNACK 0x88` only after the retry budget/deadline expires.
2. **Per-broker teardown admission cap & concurrent `retry_closes`:**
   - `MqttRuntime::close_semaphore` (`DEFAULT_CLOSE_CONCURRENCY = 128` permits/broker) bounds concurrent `disconnect_session` KV transactions in `cleanup_disconnect`, acquired **after** `active_sessions.unregister(...)` and released before `dispatch`/`retry_close`.
   - `WillCoordinator::retry_closes` runs a bounded `JoinSet` (`RETRY_CLOSE_WORKERS = 32`) instead of a single sequential worker so fallback retries do not stall teardown or overrun `SHUTDOWN_DRAIN_TIMEOUT` (5 s).
3. **Superseded-close `NS_INDEX` write trim:**
   - `close_session` uses `reconcile_session_index_if_stale` (`sync_session_index_if_stale`), skipping redundant `put(O)` writes when `b"C"` is already at `cur_rev`.
4. **Known tradeoffs & runtime tuning knobs:**
   - **`list_connected_owners` RPC fan-out:** Scans 30 shards × `N` owners every 3 s on the controller and 6 s on fallbacks (10 s in `sample_backlog`, plus instant `subscribe_expired()` dead-broker events and 500 ms fast local retry on error). Monitor `lake_broker_kv_scan_pages_total` and adjust `Cadence::OWNERS` if needed.
   - **Hash/shard-count stability:** Changing `hash_client_id` or `INDEX_SHARD_COUNT = 30` is a breaking KV format change; guarded by golden vectors in `client_hash.rs`.
   - **Key knobs for B8–B11 tuning:** `SHARD_SCAN_CONCURRENCY` (`4`), `TIMER_SHARDS_PER_TICK` (`6`), `TIMER_SCAN_CONCURRENCY` (`2`), `CLEANUP_COALESCE_WINDOW` (`25 ms`), `PURGE_COALESCE_WINDOW` (`50 ms`), `OWNER_FAST_RETRY_DELAY` (`500 ms`), `DEFAULT_CLOSE_CONCURRENCY` (`128`), `RETRY_CLOSE_WORKERS` (`32`), `Router::run` `Overloaded` backoff (`5..=100 ms`, max `12` retries within `deadline`), and `HostConfig::concurrency` (`2048` vs. `4096` hard ceiling).
   - **B11 qualification targets (met `2026-12-30`):** `10,000 / 10,000` cross-broker reconnects, `0` `CONNACK 0x88`, `sql_index_sync_errors_total = 0`, balanced write/CPU load across `en1..en5`, while maintaining B8 100k ramp, B9b (~80k+ QoS 1 ops/s), B10a/B10b (~580–600k deliveries/s), and `emqtt-bench` 200k live connections. Measured on the 6-host cloud 12-range topology after event-driven shard coalescing: B8 `40,110 conn/s`, B9b `82,218 ops/s`, B10a `587,391 deliv/s`, B10b `603,891 deliv/s`, B11 `10,000/10,000` (`0` errors, `20,851 ops/s`), `emqtt-bench` `200,000/200,000` in `1m 22s`; see [`profiling-mqtt.md` §2E](../testing/profiling-mqtt.md).

---

## 7. Recovery Scheduling, Observability & Operations

### 7.1 Recovery Cadences (`components/protocol-mqtt/src/will/background/mod.rs`)

- **Event-driven hot path (every serving MQTT broker):** `Ready` (`0 ms`), `Cleanup` (`25 ms` coalesce), and `Purge` (`50 ms` coalesce) scan only dirty shards via `ShardSignal`; `Waiting` and `Expiry` wake on per-shard earliest deadlines via `DeadlineSignal`; dead brokers fire immediately via `BrokerRegistry::subscribe_expired()`.
- **Serving MQTT controller fallback:** sweeps 6 rotating `NS_INDEX` shards every **1.5 s** (`Ready`/`Waiting`/`Staging`/`Expiry`, full 30-shard cycle in 7.5 s) and **2 s** (`Cleanup`/`Purge`, full cycle in 10 s), and polls connected owners every **3 s** (with **500 ms** fast local retry on error or continuation pages).
- **Non-controller serving MQTT broker fallback:** stagger work fallbacks at **2.5 s** (`12.5 s` full cycle) / **3 s** (`15 s` full cycle) and owner fallbacks at **6 s**, ensuring recovery continues within 15 s even when the cluster controller is a Kafka-only or redirect-only broker.
- **Orphan audit (`audit_wills`):** periodically scans `NS_WILL` pairs (decoding `bucket || client_id` via `parse_client_bucket_key`) and batch-checks `NS_INDEX` `shard || b"W"` via `existing_will_ids` (`multi_get`) to detect and clean up orphaned Will blobs without SQL.

### 7.2 Prometheus Telemetry (`:9812/metrics`)

- **Will metrics (`lake_broker_mqtt_will_*`):**
  - Gauges: `work{state="staging|armed|waiting|ready|cleanup"}` (shared view across brokers — do not sum across pods), `oldest_overdue_ms`.
  - Counters: `retained_conflicts_total`, `close_retries_total`, `retries_total`, `orphan_recoveries_total`, `staging_timeouts_total`, `orphan_cleanups_total`, `stale_cursor_restarts_total`, plus `lake_broker_mqtt_wills_fired_total` (increments once on `Ready -> Cleanup` completion).
  - Histograms: `activation_duration_us`, `dispatch_lag_us`.
- **Session & index metrics (`lake_broker_mqtt_session_*`):**
  - Counters: `takeovers_total`, `cas_conflicts_total`, `epoch_mismatches_total`, `unknown_outcomes_total`, `inflight_chunks_written_total`, `purge_rows_deleted_total`, `sql_index_sync_errors_total`, `reconciled_drift_total`, `corrupt_records_total`, `share_cursor_fence_rejects_total`, `stale_cursor_restarts_total`.
  - Gauge: `purge_backlog`.
- **KV router & PartitionServer overload metrics:**
  - `lake_broker_kv_overloaded_retries_total`, `lake_broker_kv_retries_total`, `lake_broker_kv_stale_route_retries_total`, `lake_broker_kv_scan_pages_total`, `lake_broker_kv_scan_range_fanout_total`, `lake_ps_throttled_overloaded_total`.

### 7.3 Deployment & Sizing Requirements

- **KV coverage:** Every serving MQTT broker must see uninterrupted range coverage across **`NS 1..=6`** (`covers_mqtt_objects`) on `mqtt_retained_table_id` (default `1`), even when `mqtt_retain_available = false`. Every broker (including single-broker deployments with a single-voter PM) uses the mandatory PM-managed `[partition]` runtime; obsolete `[local_kv]` and `[partition.host]` blocks are rejected.
- **Range provisioning:** Declare ranges in PM `[[tables.ranges]]` matching `build_mqtt_bootstrap_ranges(num_hosts, ...)` (8 ranges on 3 hosts, 12 ranges on 5 hosts — 1 `NS_SESSION` + 1 `NS_INDEX` range per PS host).
- **Object store bindings:** `partition-server`'s `parse_and_resolve_store` forwards scheme-scoped environment variables (`AWS_*` for `s3://`, `GOOGLE_*`/`SERVICE_ACCOUNT` for `gs://`, `AZURE_*`/`MSI_ENDPOINT` for `az://`) via `object_store::parse_url_opts`; never embed credentials in binding URLs.
- **Concurrency sizing:** Set `partition.concurrency >= 512` (`2048` recommended for 100k+ scale bursts; hard cap `4096`) on brokers hosting `NS_SESSION` / `NS_INDEX` so bursty Will/session workloads coalesce inside `PartitionStore`'s group-commit queue (`GROUP_COMMIT_QUEUE_CAP = 1024`).
- **ExtentNode `JournalS3` batch limit:** `JournalS3`'s local disk journal caps single-record batch payloads at `1,052,640` bytes (~1 MiB); outbound inflight payloads between `512 KiB` and `1 MiB` exercise chunked `NS_SESSION` `K` rows while remaining compatible with `JournalS3`.
- **Cutover & benchmarks:** See [`mqtt-testing.md`](mqtt-testing.md#operator-checklist) for the full operator cutover checklist and [`../testing/profiling-mqtt.md`](../testing/profiling-mqtt.md) for 3-host and 5-host qualification results.

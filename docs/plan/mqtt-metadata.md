# Zero-SQL MQTT Metadata Architecture on `broker-kv` (`NS 1..=6`)

**Status: implemented and 3-host qualified (`v0.30.0`).** `components/protocol-mqtt` has **zero
`sqlx` dependency** and **zero `broker_mqtt_*` MySQL tables** in
[`V1__broker_initial_schema.sql`](../../components/broker-core/migrations/V1__broker_initial_schema.sql).
All mutable MQTT protocol metadata lives in LakeStream's internal WAS-style partition KV layer
(`broker-kv` + embedded `partition-server` + SlateDB + `slatedb-wal` on LakeStream streams) across
six ordered namespaces (`NS 1..=6`).

[Partition layer](partition-layer.md) · [3-host MQTT benchmarks](../testing/profiling-mqtt.md) ·
[Testing & cutover checklist](mqtt-testing.md) · [Unified MQTT broker](unified-broker-mqtt.md)

---

## 1. Storage Boundaries & Implementation Map

| Authority | Owns | Does not own |
|---|---|---|
| **`broker-kv` (`NS 1..=6`)** | 100% of MQTT protocol state: Retained messages (`NS 1..=2`), Will bodies & dispatch checkpoints (`NS 3`), per-`ClientID` sessions, subscriptions, cursors, filter floors, chunked inflight, QoS 2 markers, Will decisions, and purge tombstones (`NS 4`), `$share` cursors (`NS 5`), and secondary discovery/wake queues (`NS 6`). | Message payload logs, broker liveness heartbeats, ATG/catalog/bindings. |
| **`broker-core` MySQL / OceanBase** | Cluster membership (`broker_node`, `broker_incarnation_death`), authoritative wall clock (`now_ms`), topic catalog (`broker_topic`, `broker_partition`), Kafka exchange bindings (`broker_binding`), ATG (`broker_atg_*`), tier-2 broker route checkpoints (`broker_sub_route`, `broker_shared_sub_route`), and Kafka consumer groups. | Any `broker_mqtt_*` state or per-message/per-session MQTT hot paths. |
| **`PartitionLogManager` + LakeStream** | Ordered canonical `RecordBatch v2` streams (`t/{topic_id}/p/{p}` and `atg/{route_hash}`) and `slatedb-wal` private WAL streams. | Point-mutated session leases, retained lookup state, or Will scheduling. |
| **`BrokerMesh`** | Low-latency cross-broker live delivery (`DirectPublish`, `StreamAdvance`, `SharedDeliver`), route delta broadcast, and socket eviction hints (`KickSession`). | Durable permission to fire a Will or mutate session state. |

### Module Map

| Responsibility | Implementation |
|---|---|
| Server startup & `NS 1..=6` validation | [`MqttServer::start_with_listeners`](../../components/protocol-mqtt/src/server.rs), `covers_mqtt_objects` |
| Retained messages (`NS 1..=2`) | [`RetainedStore`](../../components/protocol-mqtt/src/retained/store.rs) |
| Will bodies & progress (`NS 3`) | [`WillStore`](../../components/protocol-mqtt/src/will/store/mod.rs), [`will/record.rs`](../../components/protocol-mqtt/src/will/record.rs) |
| Per-`ClientID` session KV (`NS 4`) | [`SessionStore`](../../components/protocol-mqtt/src/session_store/mod.rs) |
| `$share` cursors (`NS 5`) & discovery queues (`NS 6`) | [`IndexStore`](../../components/protocol-mqtt/src/index_store.rs) |
| State coordinator & pure transitions | [`MqttStateStore`](../../components/protocol-mqtt/src/store.rs), [`store/sessions.rs`](../../components/protocol-mqtt/src/store/sessions.rs), [`store/decisions.rs`](../../components/protocol-mqtt/src/store/decisions.rs), [`will/work.rs`](../../components/protocol-mqtt/src/will/work.rs) |
| Socket lifecycle & packet handlers | [`session.rs`](../../components/protocol-mqtt/src/session.rs), [`session/lifecycle.rs`](../../components/protocol-mqtt/src/session/lifecycle.rs), [`session/handlers.rs`](../../components/protocol-mqtt/src/session/handlers.rs) |
| Will dispatch & background recovery | [`WillCoordinator`](../../components/protocol-mqtt/src/will/mod.rs), [`will/coordinator.rs`](../../components/protocol-mqtt/src/will/coordinator.rs), [`will/background/`](../../components/protocol-mqtt/src/will/background/mod.rs) |
| Broker liveness, clock & death facade | [`BrokerRegistry`](../../components/broker-core/src/cluster.rs) (`now_ms`, `owner_death_and_now_ms`, `is_incarnation_alive`, `gc_incarnation_deaths_except`) |

---

## 2. Partition Engine Prerequisites & Keyspace Layout (`NS 1..=6`)

`broker-kv` guarantees atomic single-group `write_batch` within one `(TableId, Namespace, PartitionKey)`,
group-commit coalescing, `DurabilityLevel::Remote` reads, `MAX_KEYS = 1024`, `MAX_WAL_FRAME_BYTES = 1 MiB`,
`4 MiB` scan page cap, and `MAX_COMPONENT_BYTES = 16 KiB`. Three engine features support zero-SQL MQTT:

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
│                          PartitionKey = exact ClientID bytes
│                          RowKey       = b"b" || will_id[16] (body) | b"p" || will_id[16] (progress)
├── NS_SESSION      = 4   SessionStore (atomic per-ClientID authority & child state)
│                          PartitionKey = exact ClientID bytes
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
└── NS_INDEX        = 6   IndexStore (secondary self-healing discovery & wake queues)
                           b"C" || client_id / b"p"                                (monotonic client ptr)
                           b"O" || broker_ord:u32 || inc:u64 || client_id / b"s" | b"w"||will_id
                           b"E" || expires_at_ms:u64 || client_id / b"e"           (session expiry wake)
                           b"W" || will_id[16] / b"w"                              (primary WillWork)
                           b"T" || state:u8 || next_wake_ms:u64 || will_id[16] / b"i" (Will wake)
                           b"G" || cid_len:u16 || client_id || gen[16] / b"g"      (primary PurgeWork)
                           b"P" || next_wake_ms:u64 || cid_len:u16 || client_id || gen[16] / b"p"
```

---

## 3. Namespace Semantics & Invariants

### 3.1 `NS_NORMAL = 1` & `NS_SYSTEM = 2` (`RetainedStore`)

- Separates ordinary topics (`NS_NORMAL`) from `$`-prefixed topics (`NS_SYSTEM`) so root wildcard scans (`#`, `+`) never cross into `$SYS/*` (`[MQTT-4.7.2-1]`).
- Each topic group stores the current value (`b"r"`) alongside a permanent monotonic generation guard (`b"v"`). Guarded `RetainedIntent` updates ensure delayed Will retained writes or retries can never overwrite a newer publication or resurrect a deleted topic.
- Wildcard `SUBSCRIBE` executes paginated ordered range scans directly against `broker-kv` and streams retained snapshots without an in-memory cluster topic mirror or `MeshMsg::RetainedChanged`.
- Enforces MQTT 5.0 `no_local` by recording the original publisher `ClientID` inside the retained record.

### 3.2 `NS_WILL = 3` (`WillStore`)

- Keyed by `(TableId, NS_WILL, exact ClientID bytes)` with a fresh UUIDv4 `will_id` staged **before** session activation — preventing a failed takeover from overwriting an active owner's Will and preventing a recreated session at `session_epoch = 1` from colliding with an older detached Will.
- `b"b" || will_id[16]`: Immutable Will body (topic, QoS, retain, binary payload, `MqttRecordMetadata` including User Property order, optional `message_expiry_secs`, original publisher `ClientID`).
- `b"p" || will_id[16]`: Mutable dispatch checkpoint (`0 Pending`, `1 Prepared`, `2 Routed`, `3 Done`), claim token, attempt lease deadline, frozen `publish_ms`, and `RetainedIntent`.
- **Admission budget:** `WillStore::validate` checks the exact escaped 2-row WAL frame budget against `MAX_WAL_FRAME_BYTES` (`1 MiB`) before staging so oversized Wills fail cleanly at `CONNECT` without disturbing any existing owner.

### 3.3 `NS_SESSION = 4` (`SessionStore`)

- **Single-group atomicity:** `SessionRoot` (`b"s"`), every per-Will decision (`b"w" || will_id`), every purge tombstone (`b"x" || old_gen`), and all generation-scoped child rows (`b"g" || gen || ...`) share `(TableId, NS_SESSION, client_id)`.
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

All authority remains in `NS_SESSION = 4` and `NS_WILL = 3`; `NS_INDEX = 6` is a strictly revision-fenced, self-healing secondary discovery plane providing O(due) and O(brokers) ordered `Scan::Range` queries without SQL:

1. **Monotonic client pointer (`b"C" || client_id / b"p"`):**
   - Stores `(kv_revision, connected, broker_id, incarnation_id, expires_at_ms)`.
   - `sync_session_index` CAS-updates `b"C"` when `new_kv_revision > existing.kv_revision`, returns `Ok(false)` **only** when `existing.kv_revision > new_kv_revision`, and treats `existing.kv_revision == new_kv_revision` as idempotent (`Ok(true)` while ensuring the active secondary pointer exists — preventing false `0x88` rejections when an evicted broker's `reconcile_session_index_from_kv` projects the new owner's exact `commit_rev` first).
   - Moves the active secondary pointer cleanly between `b"O"` (connected owner) and `b"E"` (expiry wake queue) and deletes the superseded pointer.
2. **Connected owner index (`b"O" || broker_ord:u32_be || inc:u64_be || client_id`):**
   - `broker_ord = (broker_id as u32) ^ 0x8000_0000` preserves signed `i32` byte ordering.
   - `RowKey = b"s"` holds connected `SessionIndexValue`; `RowKey = b"w" || will_id` tracks `Staging` Wills for fast dead-owner reaping.
   - `list_connected_owners` reads 1 entry per owner and jumps directly to `(broker_id, inc + 1)` — **O(distinct brokers)** regardless of session count.
3. **Session expiry queue (`b"E" || expires_at_ms:u64_be || client_id / b"e"`):**
   - `list_expired_sessions(now_ms, after, limit)` scans `[after, now_ms + 1)` in **O(due)**; stale pointers are deleted lazily after verifying `NS_SESSION` `b"s"`.
4. **Will work (`b"W" || will_id / b"w"`) & Will wake queue (`b"T" || state || next_wake_ms || will_id / b"i"`):**
   - `b"W"` stores full `WillWork` (with monotonic `kv_revision` and `work_version` CAS); `b"T"` enables O(due) per-state wake scans (`0 Staging`, `1 Armed`, `2 Waiting`, `3 Ready`, `4 Cleanup`), self-healing stale `b"T"` entries on scan. `audit_wills` batch-checks UUIDs via `multi_get` on `b"W"`.
5. **Generation purge queue (`b"G"` primary + `b"P"` wake queue):**
   - Idempotent `enqueue_purge_work` (`Condition::Absent` on `b"G"`), O(due) `list_due_purge_work` scan on `b"P"`, clean wake replacement on retry, and paired deletion once all `b"g" || old_gen || *` rows and `b"x" || old_gen` are drained.

---

## 4. Session Lifecycle, Takeover & O(1) Clean Start

### 4.1 Lease Acquisition, Takeover & Lock-Free Registration

1. **Will staging (when `CONNECT` carries a Will):** Validate authorization, QoS/retain policy, and WAL frame budget first; reserve `Staging` work in `NS_INDEX` (`b"W"`, `b"T"`, `b"O"`) and stage `b"b"` + `b"p"` in `NS_WILL = 3` **before** modifying `NS_SESSION = 4`. Pre-activation rejections never displace an existing owner.
2. **Atomic `NS_SESSION = 4` CAS batch:** Read `b"s"` (and, if `old.connected`, consult `BrokerRegistry::owner_death_and_now_ms` for confirmed owner death + authoritative `now_ms`). In **one** atomic `write_batch`:
   - Install new `SessionRoot` (`b"s"`) with `Condition::Revision(old_rev)` / `Condition::Absent`.
   - Activate the staged Will (`b"w" || new_id = Armed`) if present.
   - Resolve any old active Will (`Armed` / `Waiting` -> `Ready` / `Cancelled`) per §5.1.
   - On non-resume (`clean_start = true` or expired prior session), swap `generation` to a new UUIDv4 and write `b"x" || old_gen` (O(1) cutover).
3. **Pre-CONNACK index sync & liveness barrier:** Project `b"s"` into `NS_INDEX = 6` (`sync_session_index`), verify `BrokerRegistry::is_incarnation_alive(broker_id, incarnation_id)`, and sync Will/purge index entries.
4. **Lock-free local registration (`register_if_current`):** Insert `(kv_revision, socket)` into in-memory `ActiveSessions` (rejecting lower revisions), then confirm `NS_SESSION` `get(b"s").revision == lease_rev`. Zero SQL locks.
5. **Eviction hint:** Send `BrokerMesh::KickSession` targeting the old `(broker_id, incarnation_id, conn_id)` so the prior socket receives `DISCONNECT(0x8E Session Taken Over)` and closes promptly. Every socket also verifies its lease periodically (`5 s`) and against `registration_deadline()`.

### 4.2 O(1) Clean Start & Background Generation Purge

- Because all child rows are prefixed with `b"g" || generation`, `clean_start = true` and `expire_session` never scan or delete child rows inline: `CONNACK` returns after the single O(1) `b"s"` + `b"x" || old_gen` commit (~8–10 ms across 3 hosts even over 1,000+ subscriptions).
- Background purge workers poll `NS_INDEX` `b"P"`, delete `b"g" || old_gen || *` in bounded `Scan::RowRange` batches (`<= 512` keys/batch), remove `b"x" || old_gen`, and remove `b"G"`/`b"P"` once empty.

### 4.3 Disconnect, Orphan Recovery & `BrokerRegistry` Facade

- Normal close (`Close::Local`) and dead-owner recovery (`Close::Orphan`) share `close_session`: confirm `b"s"` still matches the expected socket, atomically update or delete `b"s"` together with `b"w" || will_id` (and up to 64 final monotonic cursors when persisting), then sync `NS_INDEX`.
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

## 6. Recovery Scheduling, Observability & Operations

### 6.1 Recovery Cadences (`components/protocol-mqtt/src/will/background/mod.rs`)

- **Serving MQTT controller:** polls `NS_INDEX` Will/expiry/purge work every **250 ms** and connected owners every **1 s** (up to 256 rows/page).
- **Non-controller serving MQTT brokers:** stagger work sweeps at **1 s** and owner sweeps at **2 s**, ensuring recovery continues unimpeded even when the cluster controller is a Kafka-only or redirect-only broker.
- **Orphan audit (`audit_wills`):** periodically scans `NS_WILL` pairs and batch-checks `NS_INDEX` `b"W"` via `multi_get` to detect and clean up orphaned Will blobs without SQL.

### 6.2 Prometheus Telemetry (`:9812/metrics`)

- **Will metrics (`lake_broker_mqtt_will_*`):**
  - Gauges: `work{state="staging|armed|waiting|ready|cleanup"}` (shared view across brokers — do not sum across pods), `oldest_overdue_ms`.
  - Counters: `retained_conflicts_total`, `close_retries_total`, `retries_total`, `orphan_recoveries_total`, `staging_timeouts_total`, `orphan_cleanups_total`, `stale_cursor_restarts_total`, plus `lake_broker_mqtt_wills_fired_total` (increments once on `Ready -> Cleanup` completion).
  - Histograms: `activation_duration_us`, `dispatch_lag_us`.
- **Session & index metrics (`lake_broker_mqtt_session_*`):**
  - Counters: `takeovers_total`, `cas_conflicts_total`, `epoch_mismatches_total`, `unknown_outcomes_total`, `inflight_chunks_written_total`, `purge_rows_deleted_total`, `sql_index_sync_errors_total`, `reconciled_drift_total`, `corrupt_records_total`, `share_cursor_fence_rejects_total`, `stale_cursor_restarts_total`.
  - Gauge: `purge_backlog`.

### 6.3 Deployment & Sizing Requirements

- **KV coverage:** Every serving MQTT broker must see uninterrupted range coverage across **`NS 1..=6`** (`covers_mqtt_objects`) on `mqtt_retained_table_id` (default `1`), even when `mqtt_retain_available = false`. Use `[partition]` in clusters and `[local_kv]` only for an isolated single broker.
- **Object store bindings:** `partition-server`'s `parse_and_resolve_store` forwards scheme-scoped environment variables (`AWS_*` for `s3://`, `GOOGLE_*`/`SERVICE_ACCOUNT` for `gs://`, `AZURE_*`/`MSI_ENDPOINT` for `az://`) via `object_store::parse_url_opts`; never embed credentials in binding URLs.
- **Concurrency sizing:** Set `HostConfig::concurrency >= 512` on Partition Servers hosting `NS_SESSION` / `NS_INDEX` so bursty Will/session workloads coalesce inside `PartitionStore`'s group-commit queue (`GROUP_COMMIT_QUEUE_CAP = 1024`) without fail-fast `Overloaded`.
- **ExtentNode `JournalS3` batch limit:** `JournalS3`'s local disk journal caps single-record batch payloads at `1,052,640` bytes (~1 MiB); outbound inflight payloads between `512 KiB` and `1 MiB` exercise chunked `NS_SESSION` `K` rows while remaining compatible with `JournalS3`.
- **Cutover & benchmarks:** See [`mqtt-testing.md`](mqtt-testing.md#operator-checklist) for the full operator cutover checklist and [`../testing/profiling-mqtt.md`](../testing/profiling-mqtt.md) for 3-host RF=3 `JournalS3` / `S3` qualification results (`64,738 ops/s` 64w QoS 1 on `S3`; `17,346 ops/s` on `JournalS3`; `0` errors across B1–B7).

# MQTT Session State on broker-kv (M6a)

**Status: completed and superseded into zero-SQL `protocol-mqtt` (M6a + M6b + M6c) on `feat/migrate-session` — see [`mqtt-zero-sql-broker-kv.md`](mqtt-zero-sql-broker-kv.md) for M6b (`NS_SHARE_CURSOR = 5`), M6c (`NS_INDEX = 6`), complete `sqlx` removal from `protocol-mqtt`, and release W1–W5 benchmark results.**
M6a relocates all per-`ClientID` MQTT session state—session root (`broker_mqtt_session`),
subscriptions (`broker_mqtt_subscription`), stream ACK cursors (`broker_mqtt_cursor`),
per-filter offset floors (`broker_mqtt_filter_floor`), outbound QoS 1/2 inflight records
(`broker_mqtt_inflight`), and inbound QoS 2 deduplication/intent markers
(`broker_mqtt_qos2_in`)—out of MySQL/OceanBase and into a single `(TableId, NS_SESSION, ClientID)`
atomic group in [`broker-kv`](../../components/broker-kv/src/lib.rs). Shared-subscription
cursors (`broker_mqtt_share_cursor`) stay in SQL until **M6b**, protected by explicit two-layer
stale-writer fencing rather than unfenced prechecks.

Per [`AGENTS.md`](../../AGENTS.md), Lake Stream is in active development: breaking schema and
config changes are permitted, SQL is edited in place in
[`V1__broker_initial_schema.sql`](../../components/broker-core/migrations/V1__broker_initial_schema.sql)
with fresh databases and object storage (no V2 migration, dual writes, fallback reads, or
SQL/KV backend switches), Rust code follows the Google Rust Style Guide, and new structs,
fields, helpers, and codecs spell out `metadata` consistently (matching commit `3259011`).

[Scope & Baseline](#1-scope-status-and-existing-behavior-vs-proposals) ·
[Callsite Map](#2-current-transaction-and-callsite-map) ·
[Authority Split](#3-storage-authority-split-and-namespace-architecture) ·
[Keys & Codecs](#4-target-kv-keys-binary-codecs-and-sql-discovery-schema) ·
[Epoch vs Generation](#5-identity-and-fencing-model-epoch-vs-generation-vs-revision) ·
[Prerequisites](#6-engine-and-schema-prerequisites) ·
[API & CAS Examples](#7-target-rust-api-and-atomic-cas-examples) ·
[Protocol Flows](#8-end-to-end-protocol-flows) ·
[Bounded Batches & Purge](#9-bounded-atomic-batches-large-inflight-chunking-and-generation-purge) ·
[Discovery, Reconciliation & GC](#10-cross-store-sql-discovery-membership-reconciliation-gc-and-limits) ·
[Share Cursor Fencing](#11-safe-stale-writer-fencing-for-broker_mqtt_share_cursor-deferred-to-m6b) ·
[Restart, Failover, Retained & Will](#12-restart-ambiguous-outcomes-failover-and-retainedwill-correctness) ·
[Invariants & Faults](#13-formal-invariants-and-fault-matrix) ·
[Phased Work](#14-phased-work-breakdown-and-dependency-graph) ·
[Tests, Benchmarks & Observability](#15-tests-benchmarks-and-observability) ·
[Rollout & Rollback](#16-fresh-schema-rollout-and-rollback-gates) ·
[Tradeoffs & Open Questions](#17-tradeoffs-and-open-questions)

---

## 1. Scope, status, and existing behavior vs proposals

### 1.1 Goals of M6a

1. **Remove all per-message and per-connection SQL hot paths from MQTT.** Subscriptions,
   cursor flushes, filter floors, outbound QoS 1/2 inflight tracking, inbound QoS 2
   deduplication/intents, local socket registration verification, and the 5-second periodic
   owner check execute strictly against `broker-kv` with zero SQL queries.
2. **Make `ClientID` session + Will-decision transitions single-group atomic in KV.**
   Lease installation, takeover, disconnect, Will activation (`Staging → Armed`), Will
   resolution (`Armed/Waiting → Waiting | Ready | Cancelled`), session expiry, and generation
   cutover commit in one atomic `PartitionStore::write_batch` over `(TableId, NS_SESSION, client_id)`.
3. **Eliminate the SQL `broker_node` shared-lock deadlock cycle observed during Will qualification.**
   In [Will burst qualification](../testing/mqtt-will-qualification.md#final-measurements-at-45ac788),
   holding `LOCK IN SHARE MODE` on `broker_node` inside multi-table session lease transactions
   produced MySQL `1213` deadlocks with heartbeats and CONNACK `0x88` rejections. Moving session
   authority to KV decouples lease CAS from SQL multi-table locks.
4. **Guarantee O(1) `Clean Start` / session-expiry cutover regardless of child-row count.**
   Generation-scoped child row keys allow `CONNECT` and `expire_session` to invalidate
   thousands of old subscriptions, cursors, filter floors, inflight records, and QoS 2 markers
   in one O(1) root + tombstone batch, drained asynchronously in bounded batches.
5. **Preserve crash-safe cross-store discovery without cross-namespace transactions or unfenced prechecks.**
   SQL holds only lightweight, monotonically revision-fenced discovery indexes
   (`broker_mqtt_session_index`, `broker_mqtt_purge_work`, and `broker_mqtt_will_work`),
   cluster membership (`broker_node`, `broker_incarnation_death`), tier-2 route tables
   (`broker_sub_route`, `broker_shared_sub_route`), and deferred `broker_mqtt_share_cursor`.

### 1.2 Explicit separation: shipped behavior vs M6a proposals vs M6b/future deferrals

| Category | Status | Details |
|---|---|---|
| **Partition layer M1–M5 + Automatic PS Failover** | **Existing (shipped)** | [`partition-api`](../../components/partition-api/src/lib.rs), [`partition-server`](../../components/partition-server/src/store.rs), [`broker-kv`](../../components/broker-kv/src/router.rs), [`partition-manager`](../../components/partition-manager/README.md). Atomic `write_batch` within one `(TableId, Namespace, PartitionKey)`, group-commit actor, `DurabilityLevel::Remote` reads, `Condition::{Any, Absent, Revision(u64)}`, `Scan::{Prefix, Range, Rows}`, `MAX_KEYS = 1024`, `MAX_WAL_FRAME_BYTES = 1 MiB`, `4 MiB` multi-get/scan page response cap, `MAX_COMPONENT_BYTES = 16 KiB`, per-group SHA-256 idempotency receipts (`b'I'` key space), automatic PS failover (`managed_failover = true`, `writer_token` two-store fencing per [`automatic-ps-failover.md`](automatic-ps-failover.md)). |
| **M4 Retained messages** | **Existing (shipped)** | [`RetainedStore`](../../components/protocol-mqtt/src/retained.rs) in `TableId(mqtt_retained_table_id)`, `NS_NORMAL = 1`, `NS_SYSTEM = 2`, `PartitionKey = topic bytes`, `RowKey = b"r"` (value) and `b"v"` (permanent generation guard), `RetainedIntent`, streaming wildcard delivery, No Local by original publisher ClientID. |
| **Will bodies & dispatch progress** | **Existing (shipped)** | [`WillStore`](../../components/protocol-mqtt/src/will_store.rs) in `NS_WILL = 3`, `PartitionKey = exact ClientID bytes`, `RowKey = b"b" \|\| will_id[16]` and `b"p" \|\| will_id[16]`. [`WillCoordinator`](../../components/protocol-mqtt/src/will.rs) (`Pending → Prepared → Routed → Done`), [`will/recovery.rs`](../../components/protocol-mqtt/src/will/recovery.rs), [`BrokerRegistry`](../../components/broker-core/src/cluster.rs) (`broker_node`, `broker_incarnation_death`, `registration_deadline()`, `confirm_dead`, `owner_death_ms`), `serve_until_fenced`, `ClockSample`, `OfflineReplay`, `unresolved_qos2`. |
| **Session root & 5 child tables** | **Implemented on `feat/migrate-session`** | Removed `broker_mqtt_{session,subscription,cursor,filter_floor,inflight,qos2_in}` in place from `V1__broker_initial_schema.sql`; relocated all six plus Will lifecycle decisions into `NS_SESSION = 4` ([`session_store.rs`](../../components/protocol-mqtt/src/session_store.rs), [`store/sessions.rs`](../../components/protocol-mqtt/src/store/sessions.rs), [`store.rs`](../../components/protocol-mqtt/src/store.rs)). |
| **KV Engine Prerequisites P1 & P2** | **Implemented on `feat/migrate-session`** | **P1a:** Read-only `Mutation::check(key, condition)` (`MutationAction::Check`) in `partition-api` / `partition-server` / `partition.fbs`. **P1b:** `Scan::RowRange { partition, start, end }` in `partition-api` / `ordered.rs` / `partition.fbs` (with boxed `Operation::Scan::cursor`). **P2:** Bounded receipt retention TTL (`receipt_ttl_ms`, 48-byte `[digest: 32][revision: 8][expires_at_ms: 8]` written with SlateDB `Ttl::ExpireAfterMillis` + read-time expiry enforcement) in `PartitionStore`. |
| **SQL Discovery & Purge Tables (P3)** | **Implemented on `feat/migrate-session`** | Added `broker_mqtt_session_index` and `broker_mqtt_purge_work`; added `owner_broker_id`, `owner_incarnation_id`, and `kv_revision` (+ `idx_will_staging_owner`) to `broker_mqtt_will_work`; updated `gc_incarnation_deaths` in [`cluster.rs`](../../components/broker-core/src/cluster.rs). |
| **Shared-subscription cursors (`broker_mqtt_share_cursor`)** | **Deferred to M6b (fenced in M6a)** | Table remains in SQL during M6a. M6a replaces its `broker_mqtt_session FOR UPDATE` lock with a two-layer fence (KV root/inflight authority + SQL `broker_mqtt_session_index FOR UPDATE` on `(kv_revision, session_epoch, generation, socket, connected = 1)`). M6b will relocate shared cursors to `NS_SHARE_CURSOR = 5` keyed by `(share_group, topic_filter)` with shared-group ownership tokens. |
| **Tier-2 broker routing (`broker_sub_route`, `broker_shared_sub_route`), ATG, bindings, catalog, Kafka groups** | **Out of scope for M6a** | Remain in MySQL/OceanBase per [`partition-layer.md`](partition-layer.md) §1 and §5 (Kafka groups are M7). |
| **Online range split/merge & external blob offload (> 1 MiB retained)** | **Deferred (later design)** | Static range boundaries with whole-range movement (`RangeBalancer`) remain the model for M6a. Oversized outbound QoS 1/2 inflight payloads (`~980 KiB ..= mqtt_max_packet_bytes`) are handled within the same `ClientID` group via bounded `512 KiB` chunk rows (`K`), avoiding external blob GC. |

---

## 2. Current transaction and callsite map

Every SQL session/child/Will method in [`components/protocol-mqtt/src/`](../../components/protocol-mqtt/src/)
and [`components/broker-core/src/cluster.rs`](../../components/broker-core/src/cluster.rs) on
`cursor/will-integration-fe03` (`3259011`), mapped to its M6a target:

| # | Current method & file | Current SQL tables & locks | Production & test callsites | M6a target & authority |
|---|---|---|---|---|
| 1 | `load_session` ([`store.rs:206`](../../components/protocol-mqtt/src/store.rs)) | `broker_mqtt_session` (read) | [`session.rs:1096`](../../components/protocol-mqtt/src/session.rs) (5 s owner poll), [`will/recovery.rs:703`](../../components/protocol-mqtt/src/will/recovery.rs) (audit), integration tests | KV `NS_SESSION` point `get(b"s")`. Zero SQL. |
| 2 | `acquire_session_lease` / `acquire_connection` / `try_acquire_session_lease` ([`store/sessions.rs:325-519`](../../components/protocol-mqtt/src/store/sessions.rs)) | `broker_mqtt_session` (`FOR UPDATE`), `broker_mqtt_will_work` (`FOR UPDATE` in UUID order), `broker_node` (`LOCK IN SHARE MODE`), `broker_incarnation_death` (insert/share), 5 child-table `DELETE`s on non-resume | [`session/lifecycle.rs:71`](../../components/protocol-mqtt/src/session/lifecycle.rs), unit/integration tests | Pre-CAS SQL read of `owner_death_ms` (only when `old.connected`) + `db_now_ms`; **atomic KV `NS_SESSION` CAS batch** on `b"s"` + `b"w"/*` + `b"x"/*`; pre-CONNACK single-statement `broker_node`-guarded upsert of `broker_mqtt_session_index` + revision-fenced `broker_mqtt_will_work` sync. |
| 3 | `register_if_current` ([`store/sessions.rs:523`](../../components/protocol-mqtt/src/store/sessions.rs)) | `broker_mqtt_session` (`FOR UPDATE`, rollback) | [`session.rs:850`](../../components/protocol-mqtt/src/session.rs) | **Lock-free linearizable registration:** insert `(kv_revision, socket)` into `ActiveSessions` (rejecting lower revisions), then KV `get(b"s")` confirming `revision == lease_rev`. Zero SQL. |
| 4 | `disconnect_session` / `close_session` ([`store/sessions.rs:542-641`](../../components/protocol-mqtt/src/store/sessions.rs)) | `broker_mqtt_session` (`FOR UPDATE` / `DELETE CASCADE`), `broker_mqtt_will_work` (`FOR UPDATE`), `broker_node` + `broker_incarnation_death` (share), `broker_mqtt_cursor` (upsert) | [`session/lifecycle.rs:473`](../../components/protocol-mqtt/src/session/lifecycle.rs), [`will/recovery.rs:220`](../../components/protocol-mqtt/src/will/recovery.rs) | SQL `owner_death_ms` + `ClockSample`; **atomic KV `NS_SESSION` CAS batch** on `b"s"` + `b"w"/*` + `<= 64` final monotonic cursors (or `delete b"s"` + `b"x" \|\| gen` when ended); revision-fenced SQL `broker_mqtt_session_index` / `broker_mqtt_will_work` / `broker_mqtt_purge_work` sync. |
| 5 | `recover_orphaned_session` ([`store/sessions.rs:556`](../../components/protocol-mqtt/src/store/sessions.rs)) | Same as #4 (`Close::Orphan`) | [`will/recovery.rs:519`](../../components/protocol-mqtt/src/will/recovery.rs), tests | Same KV `close_session` path with `Close::Orphan` (requires confirmed SQL `owner_death_ms`) + SQL projection sync. |
| 6 | `promote_waiting_will` ([`store/sessions.rs:643`](../../components/protocol-mqtt/src/store/sessions.rs)) | `broker_mqtt_session` (`FOR UPDATE`), `broker_mqtt_will_work` (`FOR UPDATE`) | [`will/recovery.rs:330`](../../components/protocol-mqtt/src/will/recovery.rs) | Read `db_now_ms`; **atomic KV `NS_SESSION` CAS batch** clearing `b"s".active_will` and transitioning `b"w" \|\| id` `Waiting → Ready`; sync SQL `broker_mqtt_session_index` + `broker_mqtt_will_work`. |
| 7 | `expire_session` ([`store/sessions.rs:687`](../../components/protocol-mqtt/src/store/sessions.rs)) | `broker_mqtt_session` (`FOR UPDATE`, `DELETE CASCADE`), `broker_mqtt_will_work` (`FOR UPDATE`) | [`will/recovery.rs:414`](../../components/protocol-mqtt/src/will/recovery.rs) | Read `db_now_ms`; **atomic KV `NS_SESSION` CAS batch** deleting `b"s"`, inserting `b"x" \|\| gen` (if children possible), and releasing `b"w" \|\| id` to `Ready`; delete SQL `broker_mqtt_session_index (kv_revision <= rev)` + insert `broker_mqtt_purge_work` + sync `broker_mqtt_will_work`. |
| 8 | `list_expired_sessions` ([`store/sessions.rs:723`](../../components/protocol-mqtt/src/store/sessions.rs)) | `broker_mqtt_session` (`idx_mqtt_sess_expires`) | [`will/recovery.rs:390`](../../components/protocol-mqtt/src/will/recovery.rs) | Query SQL `broker_mqtt_session_index` (`idx_sess_idx_expiry`). Discovery hint only; `expire_session` validates against KV. |
| 9 | `list_connected_owners` ([`store/sessions.rs:742`](../../components/protocol-mqtt/src/store/sessions.rs)) | `broker_mqtt_session` (`idx_mqtt_sess_broker`) | [`will/recovery.rs:461`](../../components/protocol-mqtt/src/will/recovery.rs) | Query SQL `broker_mqtt_session_index` (`idx_sess_idx_owner`) plus `broker_mqtt_will_work` (`idx_will_staging_owner`). Discovery only. |
| 10 | `list_connected_sessions_by_broker` ([`store/sessions.rs:757`](../../components/protocol-mqtt/src/store/sessions.rs)) | `broker_mqtt_session` (`idx_mqtt_sess_broker`) | [`will/recovery.rs:514`](../../components/protocol-mqtt/src/will/recovery.rs) | Query SQL `broker_mqtt_session_index` (`idx_sess_idx_owner`). Discovery hint only; `recover_orphaned_session` validates against KV. |
| 11 | `list_subscriptions` ([`store.rs:228`](../../components/protocol-mqtt/src/store.rs)) | `broker_mqtt_subscription` (read) | [`session/lifecycle.rs:250`](../../components/protocol-mqtt/src/session/lifecycle.rs) | KV `NS_SESSION` `Scan::Rows` / `Scan::RowRange` on `b"g" \|\| gen \|\| b"S"`. Zero SQL. |
| 12 | `persist_subscribe_batch` ([`store.rs:287`](../../components/protocol-mqtt/src/store.rs)) | `broker_mqtt_session` (`FOR UPDATE`), `subscription`, `cursor`, `filter_floor` | [`session/handlers.rs:1235`](../../components/protocol-mqtt/src/session/handlers.rs) | KV `NS_SESSION` bounded `write_batch` chunks fenced by `Check(b"s", Revision(lease_rev))` + monotonic cursor/floor revision CAS. Zero SQL. |
| 13 | `delete_subscriptions` ([`store.rs:386`](../../components/protocol-mqtt/src/store.rs)) | `broker_mqtt_session` (`FOR UPDATE`), `subscription` | [`session/handlers.rs:1316`](../../components/protocol-mqtt/src/session/handlers.rs) | KV `NS_SESSION` bounded `write_batch` fenced by `Check(b"s", Revision(lease_rev))`. Zero SQL. |
| 14 | `list_cursors` ([`store.rs:428`](../../components/protocol-mqtt/src/store.rs)) | `broker_mqtt_cursor` (read) | [`session/lifecycle.rs:176`](../../components/protocol-mqtt/src/session/lifecycle.rs), tests | KV `NS_SESSION` `Scan::Rows` / `Scan::RowRange` on `b"g" \|\| gen \|\| b"C"` (returns `(StreamId, offset, kv_rev)`). Zero SQL. |
| 15 | `has_cursor` ([`store.rs:450`](../../components/protocol-mqtt/src/store.rs)) | `broker_mqtt_cursor` (read) | [`session/handlers.rs:1148`](../../components/protocol-mqtt/src/session/handlers.rs), [`tests/mqtt/will_semantics.rs:438`](../../tests/mqtt/will_semantics.rs) | KV `NS_SESSION` point `get(b"g" \|\| gen \|\| b"C" \|\| stream_id_be)`. Zero SQL. |
| 16 | `upsert_cursors_monotonic` ([`store.rs:470`](../../components/protocol-mqtt/src/store.rs)) | `broker_mqtt_session` (`FOR UPDATE`), `cursor` (`GREATEST`) | [`session/lifecycle.rs:424`](../../components/protocol-mqtt/src/session/lifecycle.rs) | KV `NS_SESSION` `write_batch` fenced by `Check(b"s", Revision(lease_rev))` + per-stream `Condition::Absent` / `Condition::Revision(cur_rev)` with conflict-merge retry. Zero SQL. |
| 17 | `get_filter_floor` ([`store.rs:501`](../../components/protocol-mqtt/src/store.rs)) | `broker_mqtt_filter_floor` (read) | [`session/lifecycle.rs:305`](../../components/protocol-mqtt/src/session/lifecycle.rs) | KV `NS_SESSION` point `get(b"g" \|\| gen \|\| b"F" \|\| ...)`. Zero SQL. |
| 18 | `upsert_share_cursor` ([`store.rs:529`](../../components/protocol-mqtt/src/store.rs)) | `broker_mqtt_session` (`FOR UPDATE`), `broker_mqtt_share_cursor` | [`session/handlers.rs:914`](../../components/protocol-mqtt/src/session/handlers.rs), [`tests/mqtt/review_regressions.rs:1079`](../../tests/mqtt/review_regressions.rs) | **Deferred to M6b (stays in SQL).** Fenced in KV (root/inflight) **and** in SQL via `broker_mqtt_session_index FOR UPDATE` on `(kv_revision, session_epoch, generation, socket, connected = 1)` (§11). |
| 19 | `list_inflight_out` ([`store.rs:581`](../../components/protocol-mqtt/src/store.rs)) | `broker_mqtt_inflight` (read) | [`session/lifecycle.rs:186`](../../components/protocol-mqtt/src/session/lifecycle.rs) | KV `NS_SESSION` `Scan::Rows` / `Scan::RowRange` on `b"g" \|\| gen \|\| b"I"` (+ chunk `K` reassembly when `chunk_count > 0`). Zero SQL. |
| 20 | `upsert_inflight_out` ([`store.rs:655`](../../components/protocol-mqtt/src/store.rs)) | `broker_mqtt_session` (`FOR UPDATE`), `inflight` | [`session/handlers.rs:714, 1419`](../../components/protocol-mqtt/src/session/handlers.rs), tests | KV `NS_SESSION` `write_batch` fenced by `Check(b"s", Revision(lease_rev))`. Inline if `<= 1 MiB` WAL frame; chunked `K` + manifest `I` if larger; `PubrelSent` strips payload/metadata/topic and deletes any `K` rows atomically. Zero SQL. |
| 21 | `delete_inflight_out` ([`store.rs:714`](../../components/protocol-mqtt/src/store.rs)) | `broker_mqtt_session` (`FOR UPDATE`), `inflight` | [`session/lifecycle.rs:195, 230`](../../components/protocol-mqtt/src/session/lifecycle.rs), [`session/handlers.rs:928`](../../components/protocol-mqtt/src/session/handlers.rs), tests | KV `NS_SESSION` `write_batch` fenced by `Check(b"s", Revision(lease_rev))`, deleting `I` and any `K` chunks atomically. Zero SQL. |
| 22 | `get_qos2_in` ([`store.rs:748`](../../components/protocol-mqtt/src/store.rs)) | `broker_mqtt_qos2_in` (read) | [`tests/mqtt/review_regressions.rs:1093`](../../tests/mqtt/review_regressions.rs) | KV `NS_SESSION` point `get(b"g" \|\| gen \|\| b"Q" \|\| pkt_id_be)`. Zero SQL. |
| 23 | `reserve_qos2_in` ([`store.rs:774`](../../components/protocol-mqtt/src/store.rs)) | `broker_mqtt_session` (`FOR UPDATE`), `qos2_in` (`INSERT` + dup read) | [`session/handlers.rs:434`](../../components/protocol-mqtt/src/session/handlers.rs), tests | KV `NS_SESSION` `write_batch([Check(b"s", Revision(lease_rev)), Put(q2_key, Reserved).when(Condition::Absent)])`. `Conflict(0)` => `EpochMismatch`; `Conflict(1)` => `get(q2_key)` => `AlreadyExists`. Zero SQL. |
| 24 | `commit_qos2_in` ([`store.rs:853`](../../components/protocol-mqtt/src/store.rs)) | `broker_mqtt_session` (`FOR UPDATE`), `qos2_in` (`UPDATE` / reconcile `INSERT`) | [`session/handlers.rs:542, 590`](../../components/protocol-mqtt/src/session/handlers.rs) | KV `NS_SESSION` `write_batch([Check(b"s", Revision(lease_rev)), Put(q2_key, marker)])`. Zero SQL. |
| 25 | `complete_qos2_in` ([`store.rs:935`](../../components/protocol-mqtt/src/store.rs)) | `broker_mqtt_session` (`FOR UPDATE`), `qos2_in` (`UPDATE stage=2`) | [`session/handlers.rs:493, 1548`](../../components/protocol-mqtt/src/session/handlers.rs) | KV `NS_SESSION` `write_batch([Check(b"s", Revision(lease_rev)), Put(q2_key, Completed).when(Revision(q2_rev))])`. Zero SQL. |
| 26 | `update_qos2_retain_intent` ([`store.rs:975`](../../components/protocol-mqtt/src/store.rs)) | `broker_mqtt_session` (`FOR UPDATE`), `qos2_in` (`UPDATE`) | [`session/handlers.rs:1480, 1524`](../../components/protocol-mqtt/src/session/handlers.rs) | KV `NS_SESSION` `write_batch([Check(b"s", Revision(lease_rev)), Put(q2_key, Published + intent).when(Revision(q2_rev))])`. Zero SQL. |
| 27 | `delete_qos2_in` ([`store.rs:1020`](../../components/protocol-mqtt/src/store.rs)) | `broker_mqtt_session` (`FOR UPDATE`), `qos2_in` (`DELETE` + `rows_affected`) | [`session/handlers.rs:667, 746`](../../components/protocol-mqtt/src/session/handlers.rs), tests | Point `get(q2_key)` -> if `Some(r)`, `write_batch([Check(b"s", Revision(lease_rev)), Delete(q2_key).when(Revision(r.revision))])`; if `None`, verify `get(b"s").revision == lease_rev` to distinguish `NotFound` from `EpochMismatch`. Zero SQL. |
| 28 | `gc_incarnation_deaths` ([`cluster.rs:534`](../../components/broker-core/src/cluster.rs)) | `broker_incarnation_death`, `NOT EXISTS (... broker_mqtt_session)` | [`cluster.rs:112`](../../components/broker-core/src/cluster.rs), [`will/recovery.rs:555`](../../components/protocol-mqtt/src/will/recovery.rs) | Update SQL `NOT EXISTS` predicate to check `broker_mqtt_session_index (connected = 1)` **and** `broker_mqtt_will_work (state = 0 Staging)` for `(broker_id, incarnation_id)`. |
| 29 | `reserve_will`, `load_will_work`, `list_will_work`, `abort_will`, `reap_will`, `finish_will`, `retry_will`, `remove_will_work` ([`will_work.rs`](../../components/protocol-mqtt/src/will_work.rs)) | `broker_mqtt_will_work` | [`lifecycle.rs`](../../components/protocol-mqtt/src/session/lifecycle.rs), [`will.rs`](../../components/protocol-mqtt/src/will.rs), [`will/recovery.rs`](../../components/protocol-mqtt/src/will/recovery.rs) | Stays in SQL as **discovery & wake queue**, extended with `(owner_broker_id, owner_incarnation_id)` for fast dead-owner `Staging` recovery and `kv_revision` for monotonic projection from KV `WillDecision` (`b"w" \|\| will_id`). |

---

## 3. Storage authority split and namespace architecture

### 3.1 Single authority per state domain

No cross-store (SQL + KV) and no cross-namespace (`NS_WILL` + `NS_SESSION` + `NS_NORMAL/NS_SYSTEM`)
transactions are ever assumed. Every domain has exactly one authoritative store:

| Authority | Authoritative domain | Explicitly does **not** decide |
|---|---|---|
| **`broker-kv` `NS_SESSION = 4`** (`SessionStore`, new) | Session root (`b"s"`), lease ownership, `session_generation`, `session_epoch`, Will lifecycle decisions (`b"w" \|\| will_id`: `Armed`, `Waiting`, `Ready`, `Cancelled`, `Aborted`), generation-scoped children (`b"g" \|\| gen \|\| {S,C,F,I,K,Q}`), and generation purge tombstones (`b"x" \|\| gen`). | Broker liveness (`broker_node`), confirmed broker death timestamps, Will message bytes/dispatch claims, retained topic values, or global expiry/owner scan ordering. |
| **`broker-kv` `NS_WILL = 3`** ([`WillStore`](../../components/protocol-mqtt/src/will_store.rs)) | Immutable Will body (`b"b" \|\| will_id`), dispatch claim lease (`token`, `until_ms`), frozen `publish_ms`, retained intent, and dispatch step (`Pending → Prepared → Routed → Done`). | Whether a Will is armed, cancelled, waiting, or released. |
| **`broker-kv` `NS_NORMAL = 1`, `NS_SYSTEM = 2`** ([`RetainedStore`](../../components/protocol-mqtt/src/retained.rs)) | Current retained record (`b"r"`) and permanent generation guard (`b"v"`) per topic. | Session ownership, QoS 2 dedup, or Will dispatch state. |
| **Broker SQL (`BrokerMetadataStore`)** | **Authoritative for:** `broker_node` liveness/heartbeats, immutable `broker_incarnation_death(broker_id, incarnation_id, died_at_ms)`, authoritative database wall clock (`db_now_ms`), `broker_sub_route` / `broker_shared_sub_route`, catalog/ATG/bindings, and `broker_mqtt_share_cursor` (until M6b). **Discovery projection only for:** `broker_mqtt_session_index`, `broker_mqtt_will_work`, `broker_mqtt_purge_work`. | Never overrides a committed KV `SessionRoot` or `WillDecision`; never deletes `NS_WILL` or `NS_SESSION` rows based on SQL state alone without KV verification/fencing. |
| **`PublishRouter` + LakeStream** | Ordered canonical message append, Kafka exchange bindings, live mesh fan-out (`DirectPublish`, `StreamAdvance`, `SharedDeliver`), and offline stream replay reads. | Session lease ownership or Will/QoS 2 deduplication. |

### 3.2 Shared MQTT object table namespace map

All MQTT KV state shares the configured MQTT object table (`TableId`, default `1`; see §6.4 on
naming `mqtt_table_id` vs `mqtt_retained_table_id`):

```text
TableId(mqtt_table_id)
├── NS_NORMAL       = 1   PartitionKey = exact non-$ topic UTF-8 bytes
│                          RowKey: b"r" (RetainedRecordValue), b"v" (permanent guard)
├── NS_SYSTEM       = 2   PartitionKey = exact $-prefixed topic UTF-8 bytes
│                          RowKey: b"r" (RetainedRecordValue), b"v" (permanent guard)
├── NS_WILL         = 3   PartitionKey = exact ClientID UTF-8 bytes
│                          RowKey: b"b" || will_id[16] (immutable body)
│                                  b"p" || will_id[16] (dispatch progress + claim)
├── NS_SESSION      = 4   PartitionKey = exact ClientID UTF-8 bytes           [NEW in M6a]
│                          RowKey: b"g" || gen[16] || kind || subkey  (children)
│                                  b"s"                               (SessionRoot)
│                                  b"w" || will_id[16]                (WillDecision)
│                                  b"x" || gen[16]                    (PurgeMarker)
└── NS_SHARE_CURSOR = 5   Reserved for M6b (shared subscription cursors)      [DEFERRED]
```

**Why `NS_SESSION = 4` is separate from `NS_WILL = 3`:**
- `ordered.rs` orders keys by `(TableId, Namespace, PartitionKey, RowKey)`. Co-locating
  session children in `NS_WILL = 3` would force [`audit_wills`](../../components/protocol-mqtt/src/will/recovery.rs)
  to scan every subscription, cursor, filter floor, and multi-hundred-KiB inflight payload of
  every client in the cluster.
- Keeping `NS_SESSION = 4` distinct isolates Will orphan scans, lets PM `RangeBalancer` place
  and move hot session ranges independently of Will bodies and retained topics, and still puts
  `SessionRoot` (`b"s"`), `WillDecision` (`b"w"`), all generation children (`b"g"`), and
  `PurgeMarker` (`b"x"`) in **one** `(TableId, NS_SESSION, client_id)` atomic group.

---

## 4. Target KV keys, binary codecs, and SQL discovery schema

### 4.1 Row key layout in `NS_SESSION = 4`

Every key uses `PartitionKey::new(NS_SESSION, client_id.as_bytes())` where `client_id` is
non-empty UTF-8 `<= 255` bytes (`MAX_CLIENT_ID_BYTES`) with no embedded `'\0'` (note:
`ordered.rs` still escapes `0x00` safely, and `ClientID`s are validated on `CONNECT`).
All integers are big-endian. **No KV TTL is set on any `NS_SESSION` row**—an engine timer
never authorizes dropping session state, inflight packets, QoS 2 markers, or Will decisions.

| Logical record | RowKey binary format | Max RowKey bytes | Purpose & scan prefix |
|---|---|---|---|
| **Session root** | `b"s"` | 1 B | Single authoritative lease & lifetime record per `ClientID`. Point `get(b"s")`. |
| **Will decision** | `b"w" \|\| will_id[16]` | 17 B | Authoritative Will lifecycle state (`Armed`, `Waiting`, `Ready`, `Cancelled`, `Aborted`) atomic with `b"s"`. |
| **Purge marker** | `b"x" \|\| gen[16]` | 17 B | Durable tombstone indicating dead generation `gen` needs bounded child purge. Prefix `b"x"`. |
| **Subscription** | `b"g" \|\| gen[16] \|\| b"S" \|\| topic_filter_utf8` | `18 + 512 = 530 B` | Durable subscription options (`DurableSub`). Prefix `b"g" \|\| gen \|\| b"S"`. |
| **Stream cursor** | `b"g" \|\| gen[16] \|\| b"C" \|\| stream_id:u32` | 22 B | Monotonic per-stream ACK offset. Prefix `b"g" \|\| gen \|\| b"C"`. |
| **Filter floor** | `b"g" \|\| gen[16] \|\| b"F" \|\| filter_len:u16 \|\| filter_utf8 \|\| stream_id:u32` | `24 + 512 = 536 B` | Monotonic per-(filter, stream) initial offset floor. Unambiguous delimiter-free encoding; prefix-scannable by `(gen, 'F', filter)` if needed. |
| **Outbound inflight** | `b"g" \|\| gen[16] \|\| b"I" \|\| packet_id:u16` | 20 B | Outbound QoS 1/2 packet record (`PublishSent` or compact `PubrelSent`). Prefix `b"g" \|\| gen \|\| b"I"`. |
| **Large inflight chunk** | `b"g" \|\| gen[16] \|\| b"K" \|\| packet_id:u16 \|\| chunk_idx:u32` | 24 B | Optional `512 KiB` payload chunk when an outbound QoS 1/2 `PublishSent` exceeds the 1 MiB WAL frame budget (§9.2). |
| **Inbound QoS 2** | `b"g" \|\| gen[16] \|\| b"Q" \|\| packet_id:u16` | 20 B | 3-stage inbound QoS 2 dedup & `RetainedIntent` marker. Prefix `b"g" \|\| gen \|\| b"Q"`. |

All row keys are `<= 536 B`, well below `MAX_COMPONENT_BYTES` (`16 KiB`). Notice that every
child record of generation `gen` lives under the single contiguous prefix `b"g" || gen[16]`,
so bounded generation purge scans one contiguous range.

### 4.2 Versioned binary value codecs (`CODEC_VERSION = 1`)

All value codecs start with `version: u8 = 1`, use big-endian integers, encode `Option<T>`
with a 1-byte tag (`0` absent, `1` present followed by payload), validate exact full-buffer
consumption (`src.is_empty()`), and reject nil UUIDs or illegal field combinations on decode
(returning `BrokerError::Internal`, never silently synthesizing defaults). All field names
spell out `metadata`.

1. **`SessionRoot` (`b"s"`, fixed 72 bytes when `active_will` is `None`, 109 bytes when `Some`):**
   - `version: u8` (`1`)
   - `generation: [u8; 16]` (non-nil `Uuid`, identifies the logical persistent session container)
   - `session_epoch: u64` (`>= 1`, increments by `+1` on every `CONNECT` while `b"s"` exists)
   - `broker_id: i32`
   - `incarnation_id: u64`
   - `conn_id: u64`
   - `connected: u8` (`0` or `1`)
   - `expiry_secs: u32`
   - `disconnected_at_ms: u64` (`0` when connected)
   - `expires_at_ms: Option<u64>` (`None` when connected or `expiry_secs == u32::MAX`)
   - `active_will: Option<AttachedWill>` where `AttachedWill` encodes:
     - `will_id: [u8; 16]` (non-nil `Uuid`)
     - `delay_secs: u32`
     - `closed_at_ms: Option<u64>` (`None` iff `connected == 1`, `Some` iff `connected == 0`)
     - `due_at_ms: Option<u64>` (`None` iff `connected == 1`, `Some` iff `connected == 0`)
   - Validation invariants on decode:
     - `connected == 1` requires `disconnected_at_ms == 0`, `expires_at_ms.is_none()`, and any `active_will` has `closed_at_ms.is_none() && due_at_ms.is_none()`.
     - `connected == 0` requires `active_will` (if present) has `closed_at_ms == Some(disconnected_at_ms)` and `due_at_ms.is_some()`.

2. **`WillDecision` (`b"w" || will_id[16]`, 18–59 bytes):**
   - `version: u8` (`1`)
   - `will_id: [u8; 16]` (must match RowKey UUID)
   - `state: u8`:
     - `1 = Armed { generation: [u8; 16], session_epoch: u64, delay_secs: u32 }`
     - `2 = Waiting { generation: [u8; 16], session_epoch: u64, delay_secs: u32, closed_at_ms: u64, due_at_ms: u64 }`
     - `3 = Ready { generation: [u8; 16], session_epoch: u64, closed_at_ms: u64, due_at_ms: u64 }`
     - `4 = Cancelled { generation: [u8; 16], session_epoch: u64 }`
     - `5 = Aborted { aborted_at_ms: u64 }` (staging-timeout tombstone written with `Condition::Absent` to fence late activation)

3. **`PurgeMarker` (`b"x" || gen[16]`, 25 bytes):**
   - `version: u8` (`1`)
   - `generation: [u8; 16]` (must match RowKey UUID)
   - `created_at_ms: u64`

4. **`SubscriptionRecord` (`b"g" || gen || b"S" || filter`, 18–22 bytes):**
   - `version: u8` (`1`), `max_qos: u8` (`0..=2`), `flags: u8` (bit 0 `no_local`, bit 1 `retain_as_published`), `retain_handling: u8` (`0..=2`), `sub_id: Option<u32>`, `subscribed_at_ms: u64`.

5. **`CursorRecord` (`b"g" || gen || b"C" || stream_id`, 17 bytes):**
   - `version: u8` (`1`), `ack_offset: u64`, `updated_at_ms: u64`.

6. **`FilterFloorRecord` (`b"g" || gen || b"F" || ...`, 17 bytes):**
   - `version: u8` (`1`), `ack_offset: u64`, `updated_at_ms: u64`.

7. **`InflightOutRecord` (`b"g" || gen || b"I" || packet_id`):**
   - `version: u8` (`1`), `step: u8` (`1 = PublishSent`, `2 = PubrelSent`), `qos: u8` (`1 | 2`), `retain: u8` (`0 | 1`), `stream_id: Option<u32>`, `stream_offset: u64`.
   - When `step == PubrelSent`: **no topic, metadata, sub_ids, or payload bytes follow** (total encoded value: **13–17 bytes**).
   - When `step == PublishSent`:
     - `topic_len: u16`, `topic_utf8`
     - `metadata_len: u32`, `encoded_metadata` (`MqttRecordMetadata::encode()`, exact round-trip validated on decode matching `will_store.rs`)
     - `sub_ids_count: u16`, `[u32; sub_ids_count]`
     - `storage_mode: u8`:
       - `0 = Inline`: `payload_len: u32`, `payload_bytes`
       - `1 = Chunked`: `inflight_nonce: [u8; 16]`, `chunk_count: u32`, `total_payload_len: u32` (payload stored in `K` rows)

8. **`InflightChunkRecord` (`b"g" || gen || b"K" || packet_id || chunk_idx`):**
   - `version: u8` (`1`), `inflight_nonce: [u8; 16]` (must match manifest `I` row's nonce so stale chunks from a crashed write can never corrupt a reused `packet_id`), `chunk_bytes` (`<= 512 KiB`).

9. **`Qos2InRecord` (`b"g" || gen || b"Q" || packet_id`, 23–55 bytes):**
   - `version: u8` (`1`), `stream_id: u32`, `stream_offset: u64`, `session_epoch: u64`, `stage: u8` (`0 = Reserved`, `1 = Published`, `2 = Completed`), `retain_intent: Option<(op_id: [u8; 16], timestamp_ms: u64, observed_rev: u64)>`.

### 4.3 Target SQL discovery schema (in-place edit to `V1__broker_initial_schema.sql`)

**Removed tables (6):** `broker_mqtt_session`, `broker_mqtt_subscription`, `broker_mqtt_cursor`,
`broker_mqtt_filter_floor`, `broker_mqtt_inflight`, `broker_mqtt_qos2_in`.

**Added / modified tables (3):**

```sql
-- Lightweight, revision-fenced SQL discovery index projected from KV NS_SESSION `b"s"`.
-- Authoritative ownership lives in KV. SQL discovery drives dead-owner sweeps, session
-- expiry discovery, and SQL-side stale-writer fencing for broker_mqtt_share_cursor (M6b).
CREATE TABLE broker_mqtt_session_index (
    client_id      VARBINARY(255) NOT NULL PRIMARY KEY,
    kv_revision    BIGINT UNSIGNED NOT NULL,
    generation     BINARY(16) NOT NULL,
    session_epoch  BIGINT UNSIGNED NOT NULL,
    broker_id      INT NOT NULL,
    incarnation_id BIGINT UNSIGNED NOT NULL,
    conn_id        BIGINT UNSIGNED NOT NULL,
    connected      TINYINT(1) NOT NULL,
    expires_at_ms  BIGINT UNSIGNED NULL,
    active_will_id BINARY(16) NULL,
    INDEX idx_sess_idx_owner (broker_id, incarnation_id, connected, client_id),
    INDEX idx_sess_idx_expiry (connected, expires_at_ms, client_id)
);

-- Durable queue of dead session generations awaiting bounded multi-batch child purge in KV.
CREATE TABLE broker_mqtt_purge_work (
    client_id     VARBINARY(255) NOT NULL,
    generation    BINARY(16) NOT NULL,
    created_at_ms BIGINT UNSIGNED NOT NULL,
    next_wake_ms  BIGINT UNSIGNED NOT NULL,
    retry_count   INT UNSIGNED NOT NULL DEFAULT 0,
    PRIMARY KEY (client_id, generation),
    INDEX idx_purge_wake (next_wake_ms, client_id, generation)
);

-- Non-cascading Will discovery & wake-up index. Authoritative cancel-vs-release decisions
-- live in KV NS_SESSION (`b"w" || will_id`); body & dispatch progress live in NS_WILL.
-- `kv_revision` monotonically fences projections from KV; `owner_*` enables immediate
-- dead-owner recovery of crashed-after-KV-commit Staging rows without waiting 30 s.
CREATE TABLE broker_mqtt_will_work (
    will_id              BINARY(16) NOT NULL PRIMARY KEY,
    client_id            VARBINARY(255) NOT NULL,
    session_epoch        BIGINT UNSIGNED NULL,
    state                TINYINT UNSIGNED NOT NULL,
    delay_secs           INT UNSIGNED NOT NULL,
    created_at_ms        BIGINT UNSIGNED NOT NULL,
    closed_at_ms         BIGINT UNSIGNED NULL,
    due_at_ms            BIGINT UNSIGNED NULL,
    next_wake_ms         BIGINT UNSIGNED NULL,
    retry_count          INT UNSIGNED NOT NULL DEFAULT 0,
    work_version         BIGINT UNSIGNED NOT NULL DEFAULT 1,
    kv_revision          BIGINT UNSIGNED NOT NULL DEFAULT 0,
    owner_broker_id      INT NULL,
    owner_incarnation_id BIGINT UNSIGNED NULL,
    INDEX idx_will_wake (state, next_wake_ms, will_id),
    INDEX idx_will_client (client_id, will_id),
    INDEX idx_will_staging_owner (state, owner_broker_id, owner_incarnation_id, will_id)
);
```

**Unchanged SQL tables relevant to MQTT:** `broker_node`, `broker_incarnation_death`,
`broker_sub_route`, `broker_shared_sub_route`, and `broker_mqtt_share_cursor` (deferred to M6b).

---

## 5. Identity and fencing model: epoch vs generation vs revision

Conflating these identifiers caused real bugs in earlier designs (e.g., epoch resetting to 1
after physical session deletion in [`mqtt-will-broker-kv.md`](mqtt-will-broker-kv.md#1-implementation-map)).
M6a keeps all six strictly distinct:

| Identifier | Type & scope | When it changes | What it fences / identifies |
|---|---|---|---|
| **`session_generation`** | Non-nil `Uuid` (`16 B`), per logical persistent session | Fresh `Uuid::new_v4()` on first `CONNECT`, `Clean Start = 1`, or takeover of an expired / `expiry_secs == 0` session. **Unchanged** on resume (`session_present = true`). | Scopes all child row keys (`b"g" \|\| gen \|\| ...`) and `PurgeMarker` (`b"x" \|\| gen`). Guarantees O(1) clean cutover with zero collision against unpurged old-generation children and zero permanent tombstones once purged. |
| **`session_epoch`** | Monotonic `u64` (`>= 1`), per `SessionRoot` lifetime | Increments by `+1` on **every** accepted `CONNECT` (resume or clean start) while `b"s"` exists. Resets to `1` only after `b"s"` is physically deleted (safe because `generation`, `root_revision`, and `socket` are all distinct). | Protocol-level connection counter exposed in `LeaseAcquireOutcome`, `InflightIn`, `WillDecision`, `LocalSubTrie::unsubscribe_all_for_epoch`, and diagnostic logs. |
| **`root_revision`** (`lease_rev`) | Strictly monotonic `u64` assigned by `PartitionStore` (`codec::REVISION`) | Advances on every KV mutation to `b"s"` (acquire, disconnect, promote Will, expire, takeover). **Never reused even after delete and recreate** within the shard ([`partition-layer.md`](partition-layer.md#3-internal-kv-contract)). | **Physical atomic KV fence.** Remains constant while a connection stays live (thanks to P1 `Check`). Every child write (`SUBSCRIBE`, cursor, inflight, QoS 2) asserts `Check(b"s", Condition::Revision(lease_rev))`. Also monotonically fences SQL `broker_mqtt_session_index` and `broker_mqtt_will_work` projections. |
| **`SocketId`** | `(broker_id: i32, incarnation_id: u64, conn_id: u64)` | Fresh `conn_id` per accepted TCP/TLS/WS connection; fresh `incarnation_id` per broker process boot. | Identifies the exact live owner socket for local `ActiveSessions`, `MeshMsg::KickSession`, `owner_death_ms`, and `broker_mqtt_share_cursor` SQL fencing. |
| **`will_id`** | Non-nil `Uuid` (`16 B`), per Will-bearing `CONNECT` | Fresh `Uuid::new_v4()` per CONNECT with Will Flag = 1. | Decouples Will body/progress (`NS_WILL`), Will decision (`NS_SESSION` `b"w"`), and SQL wake row (`broker_mqtt_will_work`) from session deletion and epoch reuse. |
| **`assignment.epoch` & `writer_token`** | PM/PS shard ownership (`u64`) | Increments on range transfer (`BeginMove`) or automatic PS failover (`BeginFailover`). | Protects the underlying SlateDB shard + WAL stream from split-brain Partition Servers; transparent to `SessionStore` above `PartitionClient`. |

---

## 6. Engine and schema prerequisites

All four prerequisites below are **proposals not yet shipped** on `cursor/will-integration-fe03`.
Each must land before the M6a MQTT session cutover begins.

### P1a — Read-only `Check` operation in `partition-api` / `partition-server` / `partition.fbs`

- **Problem:** Today (`components/partition-api/src/lib.rs:42`), `Mutation` always writes
  (`value: Some(v)` puts and bumps revision; `value: None` deletes). Without a read-only
  precondition, every child write (`SUBSCRIBE`, cursor flush, inflight, QoS 2) would have to
  rewrite `b"s"` with `Condition::Revision(cur_rev)` just to prove lease ownership—causing
  unnecessary WAL write amplification, mutating `lease_rev` on every packet, and creating
  avoidable conflicts with `close_session` and `UnknownOutcome` recovery.
- **Change:**
  1. Add `MutationKind` (or `pub enum MutationAction { Put(Bytes), Delete, Check }` /
     `Mutation::check(key, condition)`) in [`partition-api/src/lib.rs`](../../components/partition-api/src/lib.rs)
     and [`partition.fbs`](../../components/partition-api/flatbuffers/partition.fbs) (`MutationKind: ubyte { Put = 0, Delete = 1, Check = 2 }`), keeping wire framing clean in `fb_codec/ps.rs`.
  2. In [`partition-server/src/codec.rs::prepare`](../../components/partition-server/src/codec.rs):
     - Validate `Check` belongs to the same atomic group, forbids `expires_at_ms`, rejects
       `Condition::Any` (a vacuous check is invalid), counts toward `MAX_KEYS = 1024`, hashes
       `(kind, key, condition)` into the SHA-256 receipt digest, and adds **0 bytes** to the
       WAL data-row write budget.
     - Require at least one mutating op (`Put` or `Delete`) in `write_batch` (pure read-only
       checks use `get` / `multi_get`).
  3. In [`partition-server/src/store.rs::run_group_commit_loop`](../../components/partition-server/src/store.rs):
     - Step 2 evaluates `Check`'s condition (`Absent` or `Revision(n)` against live record)
       against `staged_overlay` + MemTable identically to `Put`/`Delete`.
     - Step 3 skips emitting any `merged_batch` put/delete and does not modify `staged_overlay`
       for `Check` ops.
     - A failed `Check` at index `0` returns `Error::Conflict { index: 0 }`, letting callers
       distinguish `EpochMismatch` (index 0) from child-row conflicts (index >= 1) in one RTT.
- **Reusable beyond M6a:** M6b shared cursors and M7 Kafka group offsets/leases need the exact
  same parent-revision guard primitive.

### P1b — `Scan::RowRange` in `partition-api` / `ordered.rs` / `partition.fbs`

- **Problem:** Today (`components/partition-api/src/ordered.rs:129`), `Scan::Rows { partition, prefix }`
  has no lower/upper row bounds. On a busy RangePartition, any unrelated client writing to the
  same shard bumps `durable_revision`, causing page 2 of a client's multi-page `list_subscriptions`
  or generation purge scan to fail with `Error::StaleCursor`. Restarting from `prefix` from the
  beginning risks livelock and starvation.
- **Change:**
  1. Add `Scan::RowRange { partition: PartitionKey, start: Bytes, end: Bytes }` to
     [`partition-api/src/lib.rs`](../../components/partition-api/src/lib.rs),
     [`partition.fbs`](../../components/partition-api/flatbuffers/partition.fbs), and `fb_codec/ps.rs`.
  2. In [`ordered.rs::bounds`](../../components/partition-api/src/ordered.rs), validate
     `start < end` and `<= MAX_COMPONENT_BYTES`, encode `group(table, partition) || start` to
     `group(table, partition) || end`, and intersect with `range.lower..range.upper`.
  3. On `StaleCursor`, `SessionStore` restarts cleanly from `[last_seen_row_key, 0x00]..prefix_end`,
     guaranteeing strict forward progress with zero duplicate rows and zero starvation.

### P2 — Bounded receipt retention TTL in `PartitionStore`

- **Problem:** Today (`components/partition-server/src/store.rs:381`), every `write_batch`
  persists a ~90-byte receipt in SlateDB's `b'I'` key space **with no expiry**. Under M4/Will,
  write volume was modest; under M6a (cursor flushes every 100 ms, QoS 1/2 inflight upserts and
  deletes, QoS 2 3-stage markers), 20,000 KV writes/s would accumulate ~155 GB/day of permanent
  receipts.
- **Change:**
  1. Add `receipt_ttl_ms: u64` to `HostConfig` and `LocalConfig` (default `3_600_000` ms = 1 hour,
     minimum `60_000` ms, well above `PartitionConfig::timeout_ms * max_retries`).
  2. Write 48-byte receipts (`[digest: 32][revision: 8][expires_at_ms: 8]`) in `run_group_commit_loop`
     using SlateDB native put TTL (`PutOptions { ttl: Ttl::ExpireAfterMillis(receipt_ttl_ms) }`)
     so SlateDB compaction reclaims old receipts automatically while step 1 also enforces
     deterministic `expires_at_ms <= now` expiry on read. (`WAL_RECEIPT_VAL_LEN = 48` is mirrored
     across `partition-server/src/codec.rs`, `retained.rs`, and `session_store.rs`.)
  3. **Safety verification for `RetainedIntent` (M4 & Wills):** If a delayed Will or QoS 2
     `RetainedIntent` retries **after** its `op_id` receipt expires (> 1 hour outage), the
     permanent topic generation guard `b"v"` (`NS_NORMAL`/`NS_SYSTEM`, no TTL) already advanced
     on the original commit; retrying `apply_intent` hits `Conflict`, reads `generation(topic) > observed_rev`,
     returns `ApplyIntentOutcome::Superseded`, and completes cleanly without overwriting or
     resurrecting any newer retained value or deletion. All `SessionStore` and `WillStore`
     retries also verify current state on conflict/reload and never rely on infinite receipt life.

### P3 — In-place `V1__broker_initial_schema.sql` and `BrokerRegistry` GC update

- Replace the 6 session/child tables with `broker_mqtt_session_index` and `broker_mqtt_purge_work`,
  add `(kv_revision, owner_broker_id, owner_incarnation_id)` to `broker_mqtt_will_work`, and
  update [`gc_incarnation_deaths`](../../components/broker-core/src/cluster.rs) and
  [`tests/support/mod.rs`](../../tests/support/mod.rs) table cleanup lists.

### P4 — Continuous range coverage validation for `NS_NORMAL ..= NS_SESSION` (`1..=4`)

- Update `covers_mqtt_objects` (currently in [`will_store.rs:338`](../../components/protocol-mqtt/src/will_store.rs))
  to a shared startup validator checking uninterrupted range coverage across
  `PartitionKey(NS_NORMAL, b"") .. PartitionKey(NS_SESSION + 1, b"")` (`namespaces 1, 2, 3, 4`)
  on every serving MQTT broker (redirect-only listeners with non-empty `mqtt_server_reference`
  remain exempt). Rename or alias `mqtt_retained_table_id` -> `mqtt_table_id` (see §17).

---

## 7. Target Rust API and atomic CAS examples

`SessionStore` lives in a new module `components/protocol-mqtt/src/session_store.rs` (codec,
WAL-budget preflight, key builders, retry/CAS primitives), composed inside `MqttStateStore`
alongside `BrokerMetadataStore` (`sqlx::MySqlPool`) for SQL discovery projections and
`broker_mqtt_share_cursor`. All new types follow the Google Rust Style Guide and spell out
`metadata` (e.g., `InflightOut::metadata`, `SessionRoot`, `AttachedWill`, `WillDecision`).

### 7.1 Example 1 — `acquire_session_lease` (Clean Start takeover with old + new Will)

```rust
// Atomic single-group batch in (table, NS_SESSION, client_id).
// Preconditions computed outside KV:
// - `old`: previously loaded Option<(SessionRoot, u64 /* root_rev */)>
// - `old_will`: previously loaded Option<(WillDecision, u64 /* will_rev */)>
// - `death_ms`: SQL owner_death_ms(old.broker_id, old.incarnation_id) if old.connected
// - `now_ms`: SQL db_now_ms()
// - `session_present`, `new_generation`, `new_epoch`, `takeover_decision` via decisions.rs
let mut ops = Vec::with_capacity(4);

// 1. CAS SessionRoot `b"s"`
let root_cond = match &old {
    Some((_, old_rev)) => Condition::Revision(*old_rev),
    None => Condition::Absent,
};
ops.push(Mutation::put(root_key(table, client_id), new_root.encode()).when(root_cond));

// 2. Activate staged Will (conflicts if staging reaper already wrote WillDecision::Aborted!)
if let Some(staged_id) = staged_will_id {
    let armed = WillDecision::Armed {
        generation: new_generation,
        session_epoch: new_epoch,
        delay_secs: staged_delay_secs,
    };
    ops.push(
        Mutation::put(will_decision_key(table, client_id, staged_id), armed.encode(staged_id))
            .when(Condition::Absent),
    );
}

// 3. Resolve old attached Will atomically with takeover
if let Some((old_will_id, old_will_rev, next_decision)) = resolved_old_will {
    ops.push(
        Mutation::put(
            will_decision_key(table, client_id, old_will_id),
            next_decision.encode(old_will_id),
        )
        .when(Condition::Revision(old_will_rev)),
    );
}

// 4. Tombstone replaced generation for bounded async purge (O(1) Clean Start!)
if let Some((old_root, _)) = &old && !session_present {
    let marker = PurgeMarker {
        generation: old_root.generation,
        created_at_ms: now_ms,
    };
    ops.push(
        Mutation::put(
            purge_marker_key(table, client_id, old_root.generation),
            marker.encode(),
        )
        .when(Condition::Absent),
    );
}

let commit_rev = session_store.write_with_idempotent_retry(op_id, &ops).await?;
```

### 7.2 Example 2 — Epoch-fenced child writes (`persist_subscribe_batch` & `reserve_qos2_in`)

```rust
// Every child batch puts `Check(b"s", Condition::Revision(lease_rev))` at index 0.
// `b"s"` is NOT rewritten, so `lease_rev` stays constant for the entire connection lifetime.

// A. Inbound QoS 2 reservation (zero SQL, exact 3-way outcome)
let q2_key = qos2_in_key(table, client_id, generation, packet_id);
let reserved = Qos2InRecord::reserved(session_epoch).encode();
let ops = [
    Mutation::check(root_key(table, client_id), Condition::Revision(lease_rev)),
    Mutation::put(q2_key.clone(), reserved).when(Condition::Absent),
];
match session_store.write_once(op_id, &ops).await {
    Ok(_) => Ok(Qos2ReserveOutcome::Reserved),
    Err(KvError::Conflict { index: 0, .. }) => Ok(Qos2ReserveOutcome::EpochMismatch),
    Err(KvError::Conflict { index: 1, .. }) => {
        // Reload existing marker to inspect stage (Reserved / Published / Completed).
        let existing = session_store.get_qos2_in(client_id, generation, packet_id).await?;
        Ok(Qos2ReserveOutcome::AlreadyExists(existing))
    }
    Err(e) => Err(e.into()),
}

// B. Bounded chunk of `persist_subscribe_batch` (subs + monotonic cursors + filter floors)
let mut ops = vec![Mutation::check(
    root_key(table, client_id),
    Condition::Revision(lease_rev),
)];
for (filter, durable_sub) in chunk_subs {
    ops.push(Mutation::put(
        subscription_key(table, client_id, generation, filter),
        durable_sub.encode(),
    ));
}
for (stream_id, ack_offset, expected_rev) in chunk_cursors {
    let cond = match expected_rev {
        Some(rev) => Condition::Revision(rev),
        None => Condition::Absent,
    };
    ops.push(
        Mutation::put(
            cursor_key(table, client_id, generation, stream_id),
            CursorRecord { ack_offset, updated_at_ms }.encode(),
        )
        .when(cond),
    );
}
// Index 0 conflict => Ok(false) (EpochMismatch, close socket).
// Index >= 1 conflict => reload conflicting cursor/floor, merge max(old, new), retry!
```

### 7.3 Example 3 — `close_session` (disconnect with final cursors + Will resolution)

```rust
// After SQL `owner_death_ms` + `ClockSample` yields `EffectiveClose`:
// If `cursors.len() > 64`, flush excess cursors in fenced chunks first.
let mut ops = Vec::with_capacity(2 + final_cursors.len());

if session_ended {
    // Delete `b"s"` conditioned on `lease_rev`
    ops.push(Mutation::delete(root_key(table, client_id)).when(Condition::Revision(lease_rev)));
    // Emit purge marker unless owning socket proved zero children were ever written in `gen`
    if needs_child_purge {
        ops.push(
            Mutation::put(
                purge_marker_key(table, client_id, lease.generation),
                PurgeMarker { generation: lease.generation, created_at_ms: now_ms }.encode(),
            )
            .when(Condition::Absent),
        );
    }
} else {
    ops.push(
        Mutation::put(root_key(table, client_id), disconnected_root.encode())
            .when(Condition::Revision(lease_rev)),
    );
    // Fold <= 64 final monotonic cursor advances atomically with disconnect
    for (stream_id, ack_offset, expected_rev) in final_cursors {
        let cond = expected_rev.map_or(Condition::Absent, Condition::Revision);
        ops.push(
            Mutation::put(
                cursor_key(table, client_id, lease.generation, stream_id),
                CursorRecord { ack_offset, updated_at_ms: closed_at_ms }.encode(),
            )
            .when(cond),
        );
    }
}

if let Some((will_id, will_rev, decision)) = resolved_will {
    ops.push(
        Mutation::put(
            will_decision_key(table, client_id, will_id),
            decision.encode(will_id),
        )
        .when(Condition::Revision(will_rev)),
    );
}
```

### 7.4 Example 4 — Crash-safe staging reaper fence (no cross-store race)

```rust
// Reaping an expired SQL `Staging` row MUST fence late CONNECT activation in KV first!
let w_key = will_decision_key(table, &work.client_id, work.will_id);
let aborted = WillDecision::Aborted { aborted_at_ms: now_ms };
match session_store
    .write_with_idempotent_retry(
        op_id,
        &[Mutation::put(w_key.clone(), aborted.encode(work.will_id)).when(Condition::Absent)],
    )
    .await
{
    Ok(abort_rev) => {
        // Late CONNECT activation will now deterministically Conflict on `w_key` Absent!
        // Safe to advance SQL `broker_mqtt_will_work` -> `Cleanup` at `kv_revision = abort_rev`.
        sql_sync_will_cleanup(work, abort_rev, now_ms).await?;
    }
    Err(KvError::Conflict { .. }) => {
        // CONNECT ALREADY activated `will_id` before the reaper arrived!
        // Read authoritative `WillDecision` from KV and reconcile SQL forward (NEVER reap!).
        reconcile_will_from_kv(&work.client_id, work.will_id).await?;
    }
    Err(e) => return Err(e.into()),
}
```

---

## 8. End-to-end protocol flows

### 8.1 `CONNECT` (first connect, resume, Clean Start, live takeover, dead-owner takeover)

1. **AuthN, ClientID resolution, packet & Will validation, ACL check** — identical to
   [`session.rs:439-779`](../../components/protocol-mqtt/src/session.rs). Check
   `registry.registration_deadline()` has at least `connect_lease_margin_ms` (default `500 ms`)
   remaining; otherwise reject with `0x88` / `0x03`.
2. **Will pre-staging (only if `connect.will.is_some()`):**
   - Allocate fresh `will_id = Uuid::new_v4()`.
   - Run `WillStore::validate(client_id, will_id, &new_will)` (checks `NS_WILL` 2-row WAL frame,
     progress frame, and eventual retained put frame).
   - Commit SQL `reserve_will(client_id, will_id, delay_secs, local.broker_id, local.incarnation_id)`
     recording `state = Staging`, `next_wake_ms = now + 30_000`, and reserving broker identity.
     Record local `staging_deadline = Instant::now() + 25s` (strictly below `STAGING_TIMEOUT_MS`
     so a stalled handshake never races a reaped tombstone).
   - Commit `WillStore::stage(client_id, will_id, &new_will)` in `NS_WILL = 3`. On definitive
     failure, abort `Staging` (writing `WillDecision::Aborted` in `NS_SESSION` if needed, then
     marking SQL `Cleanup`).
3. **KV `NS_SESSION` lease CAS loop (bounded to 8 attempts on pre-commit `Conflict`):**
   - Abort if `Instant::now() >= staging_deadline` or `!registry.is_registered_alive()`.
   - Load `b"s"` (and if `s.active_will` exists, `b"w" || old_will_id`) from `NS_SESSION = 4`.
   - If `old.connected == true`: query SQL `owner_death_ms(old.broker_id, old.incarnation_id)`
     and `db_now_ms()` in one lightweight read. Otherwise sample `db_now_ms()` (or use a
     bounded-skew broker clock only if no deadline comparison is required—for M6a, always sample
     SQL `db_now_ms()` on lease acquire so every broker compares session expiry and Will deadlines
     against the same authoritative database clock).
   - Apply `old.apply_owner_death(death, now)` if dead; compute `session_present`, `generation`,
     `session_epoch`, and old Will `on_takeover` decision via [`store/decisions.rs`](../../components/protocol-mqtt/src/store/decisions.rs).
   - Submit atomic `write_batch` (§7.1) with fresh `op_id`.
   - **On `UnknownOutcome`:** retry once with the **identical** `op_id` and batch; if still
     uncertain, reload `b"s"` from KV:
     - If `b"s"` has `socket == our_socket && active_will_id == staged_will_id`: our lease
       committed at `b"s".revision`! Proceed to step 4 (or close conditionally on error).
     - Otherwise: never retry an ambiguous commit as a second takeover! Return `0x88` / `0x03`
       and conditionally close if uncertain.
4. **Pre-CONNACK SQL discovery sync & broker-liveness barrier:**
   - Execute one single-statement SQL upsert into `broker_mqtt_session_index` guarded by
     `SELECT ... FROM broker_node WHERE broker_id = ? AND incarnation_id = ? AND state = 1`
     and monotonic `IF(VALUES(kv_revision) > kv_revision, ...)` (§10.2).
   - If `rows_affected == 0` (either `broker_node` was marked `DEAD`/replaced OR a newer KV
     takeover already synced a higher `kv_revision`): **do NOT send `CONNACK`**; run
     `cleanup_disconnect` for our candidate lease and close the socket.
   - Sync `broker_mqtt_will_work` (activate `staged_id` to `Armed` at `kv_revision = commit_rev`;
     update `old_will_id` to `Ready` or `Cleanup` at `kv_revision = commit_rev`) and insert
     `broker_mqtt_purge_work` if an old generation was tombstoned.
   - If SQL sync fails transiently after KV commit: do NOT send `CONNACK`; invoke conditional
     `cleanup_disconnect` (and if this broker crashes, `Staging` owner index / old index /
     `NS_SESSION` audit reconciles SQL from KV).
5. **Eviction & lock-free linearizable local registration:**
   - Kick `previous_live_owner` locally (`ActiveSessions::kick`) or remotely (`MeshMsg::KickSession`
     carrying `target_incarnation_id`, `target_conn_id`, and `new_kv_revision = commit_rev`).
   - Insert `(commit_rev, socket)` into `ActiveSessions` (refusing if a higher `kv_revision` is
     already registered locally).
   - Perform authoritative KV `get(b"s")`: verify `record.revision == commit_rev && root.socket == socket`
     and `registry.is_registered_alive()`. If superseded, unregister locally and run
     `cleanup_disconnect` without sending `CONNACK`.
6. **Send `CONNACK(0x00)`**, spawn background `takeover_dispatch` for `ready_will_id`, and
   kick off background generation purge if `old_gen` was tombstoned.

### 8.2 Persistent session restore (`session_present == true`)

All reads execute strictly against `NS_SESSION = 4` scoped to `state.generation` (zero SQL):
1. `list_cursors(client_id, gen)` via `Scan::Rows` / `Scan::RowRange` (`b"g" || gen || b"C"`):
   populates `state.known_cursors`, `state.cursor_revisions`, and `state.delivered_offsets` floors.
2. `list_inflight_out(client_id, gen)` via `Scan::Rows` / `Scan::RowRange` (`b"g" || gen || b"I"`):
   reassembles any chunked `K` rows, retransmits `PublishSent` (`dup = true`, decremented Message
   Expiry Interval) or `PubRel`, and deletes expired or `> peer_max_packet_size` rows via
   fenced `delete_inflight_out` (checking `EpochMismatch`).
3. `list_subscriptions(client_id, gen)` via `Scan::Rows` / `Scan::RowRange` (`b"g" || gen || b"S"`):
   installs into `LocalSubTrie` under `ActiveSessions::if_current`, reloads bindings/ATG, captures
   stream HWM cutoffs, reads `get_filter_floor(client_id, gen, filter, sid)` from KV, and starts
   `OfflineReplay` (`replay_batch` clipping preserved unchanged).

### 8.3 `SUBSCRIBE` and `UNSUBSCRIBE`

- **`SUBSCRIBE`:** Validate filters, capabilities, and ACLs; install into `LocalSubTrie` under
  `ActiveSessions::if_current`. If `expiry_secs > 0`, resolve streams, check `known_cursors` /
  KV `has_cursor(gen, sid)`, capture HWM, and persist via `persist_subscribe_batch` (bounded
  `Check(b"s", Revision(lease_rev))` chunks in `NS_SESSION`).
  - **Fix over current SQL handler:** check the result of `persist_subscribe_batch`! On
    `Ok(false)` (`EpochMismatch`), return `CloseAbrupt` before `SUBACK`. On KV error, roll back
    the newly added local filters and return `reason::UNSPECIFIED_ERROR` (`0x80`) rather than
    silently sending a positive `SUBACK` for unpersisted subscriptions.
  - Retained delivery (`RetainedStore::open_query_stream` on `NS_NORMAL`/`NS_SYSTEM`) remains
    unchanged.
- **`UNSUBSCRIBE`:** Remove from `LocalSubTrie` and `known_filters`; call fenced
  `delete_subscriptions` in `NS_SESSION`. On `Ok(false)` (`EpochMismatch`), return `CloseAbrupt`
  before `UNSUBACK`.

### 8.4 Outbound QoS 1/2 delivery, ACKs, and monotonic cursor flushes

- **`send_outbound_delivery`:** Enforce `peer_max_packet_size` before persisting. For QoS 1/2
  when `expiry_secs > 0 || is_shared`, persist `InflightOut` via fenced `upsert_inflight_out`
  (inline `<= 1 MiB` WAL frame or chunked `K` + `I`, §9.2). On `Ok(false)` -> `CloseAbrupt`.
- **`PUBREC`:** On v5 `rc >= 0x80`, call `complete_outbound_ack`. Otherwise, update `I` row to
  compact `PubrelSent` (clearing topic/metadata/sub_ids/payload and atomically deleting any `K`
  chunks) fenced by `Check(b"s", Revision(lease_rev))`, then send `PUBREL`.
- **`PUBACK` / `PUBCOMP` (`complete_outbound_ack`):**
  1. Execute KV `delete_inflight_out` (deleting `I` + any `K` chunks, fenced by `Check(b"s", Revision(lease_rev))`).
     If `Ok(false)` (`EpochMismatch`), stop immediately—do not advance cursors or share cursors!
  2. If **shared**: run SQL-fenced `upsert_share_cursor` (§11).
  3. If **non-shared**: call `record_cursor_advance` (flushed every 100 ms or 64 ACKs via
     KV `upsert_cursors_monotonic` with `Check(b"s", Revision(lease_rev))` and per-stream
     revision CAS so reordered retries can never rewind an offset).

### 8.5 Inbound QoS 2 (`PUBLISH` → `PUBREC` → `PUBREL` → `PUBCOMP`)

- Exact 3-stage `Reserved → Published → Completed` state machine in `NS_SESSION`
  (`b"g" || gen || b"Q" || pkt_id`), fenced by `Check(b"s", Revision(lease_rev))`:
  1. `reserve_qos2_in` (§7.2): `Reserved` proceeds; `EpochMismatch` closes; `AlreadyExists`
     enforces v5 `!dup` -> `0x91`, `Reserved` -> `unresolved_qos2` fail-closed (`0x80` / close),
     `Completed` -> `PUBREC(0x00)`, `Published` -> resume retained intent.
  2. After `publish_mqtt`: non-retained calls `commit_qos2_in(Completed)`; retained calls
     `RetainedStore::prepare_intent` (`NS_NORMAL`/`NS_SYSTEM`) -> `commit_qos2_in(Published + intent)`
     (`NS_SESSION`) -> `RetainedStore::apply_intent` (`NS_NORMAL`/`NS_SYSTEM`) ->
     `complete_qos2_in(Completed)` (`NS_SESSION`).
  3. On definitive `publish_mqtt` failure: `delete_qos2_in` rolls back `Reserved`.
  4. On `PUBREL`: `delete_qos2_in` distinguishes `Deleted` (`0x00`), `NotFound` (v5 `0x92`,
     v3.1.1 `0x00`), and `EpochMismatch` (`CloseAbrupt`) via point-get + conditional delete (§2 #27).

### 8.6 Disconnect, owner loss, Will delay timer, and session expiry

- **`serve_until_fenced`** continues racing session loop against `registry.registration_deadline()`.
  On fence expiry: drop transport halves and abort QoS 0 / retained workers before storage close.
- **Periodic owner check (every 5 s in [`session.rs:1096`](../../components/protocol-mqtt/src/session.rs)):**
  replaces SQL `load_session` with KV `get(b"s")` verifying `revision == lease_rev && root.socket == socket`
  (zero SQL!).
- **Local `close_session` (`Close::Local`) & Dead-Owner Recovery (`Close::Orphan`):**
  1. Read SQL `owner_death_ms(broker_id, incarnation_id)` + `db_now_ms()` bracketed by
     `ClockSample` (identical anti-backdating rule: `latest < died_at_ms` required for local cancel).
  2. Load `b"s"` (and `b"w" || active_will_id` if present) from KV; if `b"s"` is absent or
     `revision != lease_rev` (or `socket != expected`), return `DisconnectOutcome::Superseded`.
  3. Execute atomic KV `NS_SESSION` `write_batch` (§7.3).
  4. Project result to SQL:
     - `broker_mqtt_session_index`: `DELETE WHERE client_id = ? AND kv_revision <= ?` if ended,
       else monotonic revision-fenced `UPSERT (connected = 0, expires_at_ms, active_will_id)`.
     - `broker_mqtt_will_work`: monotonic revision-fenced transition to `Cleanup`, `Waiting`, or `Ready`.
     - `broker_mqtt_purge_work`: insert `(client_id, generation)` if `PurgeMarker` was written.
  5. If `ready_will_id` returned: invoke `WillCoordinator::dispatch` hint immediately.
  6. Failed local closes retry via the existing 256-entry supervised `retry_closes` worker,
     retaining original `PendingClose` observation, decision, expiry, and cursors.
- **`promote_waiting_will` & `expire_session`:**
  - Discovered via SQL `broker_mqtt_will_work (Waiting)` and `broker_mqtt_session_index (connected = 0)`.
  - Always load KV `b"s"` + `b"w"` and SQL `db_now_ms()` first; if KV already moved past the
    SQL discovery row, reconcile SQL forward instead of erroring.
  - Commit the transition atomically in KV `NS_SESSION` (`Condition::Revision` on `b"s"` and `b"w"`),
    then project forward into SQL and notify the Ready/Purge workers.

---

## 9. Bounded atomic batches, large inflight chunking, and generation purge

Every `SessionStore` write preflights **both** engine ceilings (`MAX_KEYS = 1024` and
`MAX_WAL_FRAME_BYTES = 1 MiB`) using exact overhead constants matching
[`partition-server/src/codec.rs`](../../components/partition-server/src/codec.rs)
(`FRAME_HEADER = 52`, `ROW_OVERHEAD = 26`, `VALUE_HEADER = 17`, `REVISION = 2 + 8`,
`RECEIPT = group_len + 16 + 40`, and escaped `0x00 -> 0x00 0xFF` partition-key length).
**An oversized request MUST fail preflight with `BrokerError::MessageTooLarge` before touching
SlateDB so a shard can never be shut down by an oversized WAL frame.**

### 9.1 Batch budgeting rules

| Operation | Max ops per KV `write_batch` | Max WAL frame budget | Overflow strategy |
|---|---|---|---|
| `acquire_session_lease` | `<= 4` (`s`, new `w`, old `w`, `x`) | `< 2 KiB` | Always 1 atomic batch (O(1) regardless of old child count). |
| `close_session` / `expire_session` | `<= 67` (`s`, `w`, `x` or `<= 64` cursors) | `< 12 KiB` | Excess cursors (`> 64`) flushed in fenced chunks before final close batch. |
| `persist_subscribe_batch` | `<= 512` (slot 0 = `Check(b"s")`) | `<= 960 KiB` target, `<= 1 MiB` hard | Split into sequential chunks, each fenced by `Check(b"s", Revision(lease_rev))`. |
| `delete_subscriptions` | `<= 512` (slot 0 = `Check(b"s")`) | `<= 960 KiB` | Split into fenced chunks. |
| `upsert_cursors_monotonic` | `<= 256` (slot 0 = `Check(b"s")`) | `< 35 KiB` | Split into fenced chunks; conflict retries merge only conflicting streams. |
| `upsert_inflight_out` | `2` (inline) or `2` per chunk (`K`) + `2` (`I`) | `<= 1 MiB` hard | Inline when total 1-put frame `<= 1 MiB`; chunked `512 KiB` `K` rows when `> 1 MiB` (§9.2). |
| `delete_inflight_out` | `2 ..= 34` (`Check(b"s")`, `I`, up to 32 `K`s) | `< 5 KiB` | Always 1 atomic batch for payloads up to `16 MiB` (`32 × 512 KiB`). |
| `qos2_in` ops | `2` (`Check(b"s")`, `Q`) | `< 512 B` | Always 1 atomic batch. |
| Generation purge (`b"x" \|\| gen`) | `<= 256` deletes | `< 150 KiB` | Paginated `Scan::Rows` / `Scan::RowRange` + bounded delete batches (§9.3). |

### 9.2 Large outbound `InflightOut` chunking (`> ~980 KiB` up to `mqtt_max_packet_bytes`)

`BrokerConfig::mqtt_max_packet_bytes` defaults to `16 MiB`, whereas a SlateDB WAL frame is
capped at `1 MiB` (retained messages are already capped at `< 1 MiB` in M4, while stream-backed
QoS 1/2 deliveries can exceed `1 MiB` if `max_message_bytes` is raised). To avoid silently
shrinking MQTT QoS 1/2 packet limits:
1. **Fast path (`99.9%+` of messages):** If exact WAL frame bytes for
   `[Check(b"s"), Put(I, inline_encoded)] <= MAX_WAL_FRAME_BYTES`, store `storage_mode = Inline`
   in **1 single KV batch**.
2. **Chunked path (`~980 KiB < encoded <= mqtt_max_packet_bytes`, hard cap `32 MiB` / `64` chunks):**
   - Generate `inflight_nonce = Uuid::new_v4()`.
   - Split `payload` into `512 KiB` chunks (`INFLIGHT_CHUNK_BYTES = 512 * 1024`).
   - Write each chunk row `b"g" || gen || b"K" || packet_id || chunk_idx` in its own
     `[Check(b"s", Revision(lease_rev)), Put(K, (nonce, chunk))]` batch **before** writing `I`.
   - Commit manifest row `I` with `storage_mode = Chunked { inflight_nonce, chunk_count, total_payload_len }`.
   - **Restore (`list_inflight_out`):** When decoding a `Chunked` `I` row, scan `b"g" || gen || b"K" || packet_id`,
     verify exact `chunk_count`, matching `inflight_nonce`, contiguous `0..chunk_count`, and
     exact `total_payload_len`. Enforce a per-connection restore memory budget so a client with
     many huge inflight packets retransmits incrementally per page instead of buffering all
     payloads into RAM at once.
   - **`PUBREC` (`PubrelSent`) & `delete_inflight_out`:** Delete all `0..chunk_count` `K` rows
     atomically in the same batch that updates `I` to compact `PubrelSent` or deletes `I`.
   - **Crash mid-chunk-write:** Unreferenced `K` rows have no `I` row (ignored on restore), cannot
     corrupt a later reuse of `packet_id` (mismatching `inflight_nonce`), and are automatically
     swept when generation `gen` is purged.

### 9.3 Crash-safe bounded generation purge (`b"x" || gen`)

When a persistent generation `old_gen` ends (`Clean Start`, non-resume takeover, `expire_session`,
or `close_session` of an `expiry_secs == 0` session that wrote children):
1. The authoritative KV batch that updates or deletes `b"s"` atomically inserts
   `PurgeMarker (b"x" || old_gen)` in the same `ClientID` group.
2. Because `b"s"` has already moved past `old_rev` (or been deleted), **no stale writer can ever
   write another child row under `b"g" || old_gen`**.
3. The caller inserts `(client_id, old_gen)` into SQL `broker_mqtt_purge_work` and wakes the
   bounded purge worker (`WORKERS_PER_STATE = 4`, page `256`).
4. **Purge worker loop for `(client_id, old_gen)`:**
   - Load `b"x" || old_gen` and `b"s"` from KV `NS_SESSION`.
   - If `b"x" || old_gen` is already `Absent`: delete SQL `broker_mqtt_purge_work` row and return.
   - **Safety invariant check:** Assert `b"s"` is either `Absent` or `b"s".generation != old_gen`.
     If violated (indicates corruption), log error, increment corruption metric, and abort without
     deleting anything.
   - Loop scanning `b"g" || old_gen` via `Scan::Rows` / `Scan::RowRange` (`limit.items = 256`,
     `limit.bytes = 1 MiB`), issuing `write_batch` deletes of up to 256 keys per round until
     the scan returns 0 rows (restarting cleanly on `StaleCursor` from `[last_row, 0x00]`).
   - Delete `b"x" || old_gen` with `Condition::Revision(marker_rev)`.
   - Delete SQL `broker_mqtt_purge_work` row.
   - If `b"s"` is absent and no other `b"x"`/`b"w"` rows remain, the `ClientID` group now
     consumes **zero bytes** in KV (zero permanent tombstone bloat for ephemeral `ls-<uuid>` clients).

---

## 10. Cross-store SQL discovery, membership, reconciliation, GC, and limits

### 10.1 Why SQL stays for discovery — and why it never holds authority

`broker-kv` (`NS_SESSION = 4`) is keyed by `ClientID`, which makes point lookups, child
fencing, and generation-scoped scans O(1) per client, but cannot serve global secondary queries
(`ORDER BY expires_at_ms`, `WHERE broker_id = ? AND incarnation_id = ?`, `ORDER BY next_wake_ms`)
without scanning every range in the cluster. SQL therefore provides **three bounded discovery
indexes** (`broker_mqtt_session_index`, `broker_mqtt_will_work`, `broker_mqtt_purge_work`)
under strict rules:

1. **KV decides first; SQL projects monotonically.** Every state transition commits in KV
   `NS_SESSION` first and receives a strictly increasing shard revision `kv_revision`.
2. **Every SQL projection is monotonically revision-fenced.**
   - Upserts to `broker_mqtt_session_index` only overwrite columns when
     `VALUES(kv_revision) > kv_revision`.
   - Deletes from `broker_mqtt_session_index` require `WHERE client_id = ? AND kv_revision <= ?`.
   - Transitions on `broker_mqtt_will_work` (from `Staging/Armed/Waiting` forward) carry
     `kv_revision` and only advance when `VALUES(kv_revision) >= kv_revision` and the state
     transition is strictly forward (`Staging -> Armed -> Waiting -> Ready -> Cleanup`).
   - Result: delayed, retried, or out-of-order SQL syncs can **never** revert a newer KV state.
3. **Every SQL discovery consumer re-reads and fences in KV.**
   - `expire_session` discovers candidates from `broker_mqtt_session_index`, then verifies
     `b"s"` in KV (`connected == false && expires_at_ms <= db_now_ms`) and CAS-deletes `b"s"`.
   - `recover_orphaned_session` discovers candidates from `broker_mqtt_session_index` (and
     `broker_mqtt_will_work` `Staging` rows for that dead owner), confirms death via
     `BrokerRegistry::confirm_dead`, then verifies `b"s"` in KV (`connected == true && owner == dead`)
     and CAS-closes `b"s"`.
   - `promote_waiting_will` discovers candidates from `broker_mqtt_will_work (Waiting)`, then
     verifies `b"s"` + `b"w" || will_id` in KV and CAS-advances both.
   - `reap_will` (`Staging` timeout) writes `WillDecision::Aborted` (`Condition::Absent`) in KV
     **before** marking SQL `Cleanup` (§7.4).
   - Whenever any sweeper finds SQL lagging behind KV (e.g., after a broker crashed between KV
     commit and SQL sync), it **repairs SQL forward from KV** rather than treating stale SQL as
     an error or repeating a completed KV transition.

### 10.2 Membership fencing & eliminating the `broker_node` MySQL 1213 deadlock

In the Will SQL baseline ([`store/sessions.rs:406`](../../components/protocol-mqtt/src/store/sessions.rs)),
`try_acquire_session_lease` held X-locks on `broker_mqtt_session` and `broker_mqtt_will_work`
while taking `LOCK IN SHARE MODE` on `broker_node`, creating MySQL `1213` deadlocks with
`update_broker_heartbeat` ([qualification report](../testing/mqtt-will-qualification.md#final-measurements-at-45ac788)).

In M6a, `broker_mqtt_session` no longer exists, and the post-KV / pre-CONNACK SQL index sync
executes **one single-statement, acyclic SQL operation**:

```sql
INSERT INTO broker_mqtt_session_index
    (client_id, kv_revision, generation, session_epoch,
     broker_id, incarnation_id, conn_id, connected, expires_at_ms, active_will_id)
SELECT ?, ?, ?, ?, ?, ?, ?, 1, NULL, ?
FROM broker_node
WHERE broker_id = ? AND incarnation_id = ? AND state = 1
ON DUPLICATE KEY UPDATE
    generation     = IF(VALUES(kv_revision) > kv_revision, VALUES(generation), generation),
    session_epoch  = IF(VALUES(kv_revision) > kv_revision, VALUES(session_epoch), session_epoch),
    broker_id      = IF(VALUES(kv_revision) > kv_revision, VALUES(broker_id), broker_id),
    incarnation_id = IF(VALUES(kv_revision) > kv_revision, VALUES(incarnation_id), incarnation_id),
    conn_id        = IF(VALUES(kv_revision) > kv_revision, VALUES(conn_id), conn_id),
    connected      = IF(VALUES(kv_revision) > kv_revision, VALUES(connected), connected),
    expires_at_ms  = IF(VALUES(kv_revision) > kv_revision, VALUES(expires_at_ms), expires_at_ms),
    active_will_id = IF(VALUES(kv_revision) > kv_revision, VALUES(active_will_id), active_will_id),
    kv_revision    = GREATEST(kv_revision, VALUES(kv_revision));
```

**Why this is both deadlock-free and linearizable with `mark_dead`:**
- **Acyclic locking:** `INSERT ... SELECT` locks `broker_node(broker_id)` (S) then
  `broker_mqtt_session_index(client_id)` (X). `update_broker_heartbeat` locks only
  `broker_node(broker_id)` (X). `mark_dead` locks `broker_node(broker_id)` (X) then
  `broker_incarnation_death(broker_id, incarnation_id)` (X). There is **no lock cycle**.
- **Linearizability with `mark_dead`:**
  - If `INSERT ... SELECT` commits **before** `mark_dead` updates `broker_node.state = DEAD`,
    `client_id` is guaranteed to be present in `broker_mqtt_session_index` before
    `recover_owner_page` scans that dead incarnation.
  - If `mark_dead` commits **before** `INSERT ... SELECT`, the `SELECT` yields **0 rows**;
    the broker refuses `CONNACK` and closes its candidate lease in KV (using `died_at_ms`).
- **Crash between KV commit and `INSERT ... SELECT` (the ~1 ms gap):**
  - *Will-bearing `CONNECT`:* `broker_mqtt_will_work` already holds the `Staging` row with
    `(owner_broker_id, owner_incarnation_id)`. `recover_owner_page` queries
    `idx_will_staging_owner` immediately upon confirmed broker death (no 30 s wait), discovers
    `b"s"` + `b"w"` in KV, repairs `broker_mqtt_session_index`, and runs orphan recovery.
  - *Takeover of an existing session:* `broker_mqtt_session_index` still contains `client_id`
    (pointing to the displaced owner or prior expiry); the old owner's disconnect, expiry sweep,
    or dead-owner sweep reads KV `b"s"` and reconciles SQL forward.
  - *First-ever non-Will `CONNECT` crashing before `INSERT ... SELECT`:* repaired by the
    throttled background `NS_SESSION` reconciler (§10.3).

### 10.3 Background reconciliation, GC, and cadences

All recovery workers follow the existing controller-plus-staggered-fallback scheduler in
[`will/recovery.rs`](../../components/protocol-mqtt/src/will/recovery.rs) so a Kafka-only or
redirect-only controller never blocks MQTT progress:

| Background task | Controller / Fallback cadence | Discovery source | Authority check & action |
|---|---|---|---|
| **Will work sweeps (`Staging`, `Waiting`, `Ready`, `Cleanup`)** | 250 ms / 1 s (256 rows, 4 workers) | SQL `broker_mqtt_will_work` | `Staging`: fence `Aborted` in `NS_SESSION` before `Cleanup` (or reconcile if already armed). `Waiting`: CAS `b"s"` + `b"w"` in `NS_SESSION`. `Ready`: dispatch via `WillCoordinator` (`NS_WILL`). `Cleanup`: delete `NS_WILL` pair (`b`/`p`), delete terminal `NS_SESSION` `b"w"`, then remove SQL work row. |
| **Session expiry sweep** | 250 ms / 1 s (256 rows, 4 workers) | SQL `broker_mqtt_session_index (connected = 0)` | Load KV `b"s"` (+ `b"w"`), CAS delete `b"s"` + emit `b"x" \|\| gen` + release `b"w"`, delete SQL index (`kv_revision <= rev`), enqueue `broker_mqtt_purge_work`. |
| **Dead-owner reconciliation** | 1 s / 2 s (+ instant `subscribe_expired` events) | SQL `broker_mqtt_session_index (connected = 1)` + `broker_mqtt_will_work (Staging)` | `confirm_dead` -> load KV `b"s"` (+ `b"w"`) -> CAS orphan close at `died_at_ms` -> project forward to SQL. |
| **Generation purge worker** | 250 ms / 1 s (+ wake on Clean Start/expiry; 256 rows, 4 workers) | SQL `broker_mqtt_purge_work` | Verify `b"s"` is absent or different `generation`, delete `b"g" \|\| gen` in `<= 256`-key batches via `Scan::RowRange`, CAS-delete `b"x" \|\| gen`, delete SQL purge row. |
| **Backlog sample & `gc_incarnation_deaths`** | 10 s / 60 s | SQL aggregates & `broker_incarnation_death` | Sample Will/session/purge gauges; collect > 24 h death rows with `NOT EXISTS` in `broker_mqtt_session_index (connected = 1)` **and** `broker_mqtt_will_work (state = 0 Staging)`. |
| **`NS_WILL` orphan audit (`audit_wills`)** | 30 s / 120 s | KV `Scan::Range` on `NS_WILL = 3` | Batch-check `will_id` against SQL `broker_mqtt_will_work`, wait 1 s grace, recheck SQL and KV `NS_SESSION` (`b"w"` + `b"s"`), then revision-fenced `WillStore::cleanup`. |
| **`NS_SESSION` reconciliation audit (`audit_sessions`, new)** | 60 s / 240 s (byte- & IOPS-throttled) | KV `Scan::Range` on `NS_SESSION = 4` (bounded page budget + `StaleCursor` restart) | Examines `b"s"`, `b"w"`, `b"x"` rows (and verifies `b"g"` generations belong to live `b"s"` or an existing `b"x"`): repairs missing/lagging `broker_mqtt_session_index` rows, lagging `broker_mqtt_will_work` rows, missing `broker_mqtt_purge_work` rows, and logs/heals orphan `b"g"` generations after a grace recheck. |

### 10.4 `WillDecision` (`b"w" || will_id`) garbage collection & late-activation safety

- **Normal / cancelled / fired Wills (`Ready` after `Done`, or `Cancelled`):**
  During `WorkState::Cleanup`, `process_work` performs in order:
  1. `WillStore::cleanup(client_id, will_id)` in `NS_WILL = 3` (revision-fenced pair delete).
  2. Delete `b"w" || will_id` in `NS_SESSION = 4` conditioned on its terminal `WillDecision`
     revision (`Cancelled` or `Ready` after `Done`). (Both absent is idempotent success.)
  3. `remove_will_work` in SQL `broker_mqtt_will_work`.
- **Reaped `Staging` Wills (`Aborted` tombstone):**
  To guarantee a stalled `CONNECT` can never arrive *after* an `Aborted` tombstone is removed:
  - `CONNECT` enforces a local `staging_deadline = reserve_start + 25s` (strictly `< STAGING_TIMEOUT_MS = 30s`)
    and aborts before submitting the KV activation batch if elapsed.
  - `WorkState::Cleanup` deletes `NS_WILL` (`b`/`p`) and removes the SQL `broker_mqtt_will_work`
    row immediately (keeping SQL backlog clean), while retaining the tiny 26-byte
    `WillDecision::Aborted` tombstone in `NS_SESSION` until `now_ms >= aborted_at_ms + 60_000`
    (grace period exceeding `CONNECT_HANDSHAKE_TIMEOUT + STAGING_TIMEOUT_MS`), at which point
    `audit_sessions` (or `WorkState::Cleanup` if already past grace) deletes `b"w" || will_id`.

### 10.5 Capacity, memory, and operational limits

| Limit | Default / Ceiling | Enforcement point |
|---|---|---|
| `ClientID` length | `<= 255` UTF-8 bytes (`MAX_CLIENT_ID_BYTES`) | `CONNECT` before KV/SQL |
| Topic / filter length | `<= 512` UTF-8 bytes (`MAX_TOPIC_BYTES`) | `CONNECT`, `PUBLISH`, `SUBSCRIBE`, `UNSUBSCRIBE` |
| Single KV `write_batch` | `<= 1024` ops (M6a chunks at `<= 512`), `<= 1 MiB` WAL frame | `SessionStore` preflight before `PartitionClient::write_batch` |
| Outbound `InflightOut` payload | Inline `<= ~980 KiB`; chunked `512 KiB × <= 64` (`<= 32 MiB`, bounded by `mqtt_max_packet_bytes`) | `SessionStore::upsert_inflight_out` preflight |
| Per-session inflight restore RAM | Streamed page-by-page (`PageLimit { items: 64, bytes: 1 MiB }`); chunked payloads loaded one packet at a time while writing to socket | `restore_persistent_session` |
| KV receipt retention | `receipt_ttl_ms = 3_600_000` (1 h default, `>= 60_000`) | `PartitionStore` SlateDB native put TTL (P2) |
| Background workers | 4 concurrent tasks per queue (`Staging`, `Waiting`, `Ready`, `Cleanup`, `Expiry`, `Purge`), 256-row SQL pages | `WillCoordinator` / `SessionRecovery` |
| Supervised failed-close queue | 256 entries, 50 ms → 2 s backoff | `WillCoordinator::retry_closes` |
| `audit_sessions` throttle | Max `1 MiB` / `512` rows per tick with explicit inter-page sleep (`50 ms`) | Prevents background audit from starving hot session shards |

---

## 11. Safe stale-writer fencing for `broker_mqtt_share_cursor` (deferred to M6b)

Relocating `broker_mqtt_share_cursor` to `NS_SHARE_CURSOR = 5` is **deferred to M6b** because
shared-subscription cursors are keyed by `(share_group, topic_filter, stream_id)` and written
by *multiple* distinct `ClientID`s belonging to the same `$share/{group}/{filter}`—a different
atomic group than `(TableId, NS_SESSION, client_id)`.

During M6a, `broker_mqtt_share_cursor` remains in MySQL, and **unfenced prechecks (reading KV
and then running an unfenced SQL upsert) are explicitly forbidden**. M6a implements a
**two-layer fence**:

1. **Layer 1 — Authoritative KV fence first (on the normal ACK path):**
   In [`complete_outbound_ack`](../../components/protocol-mqtt/src/session/handlers.rs), reverse
   the current order (`upsert_share_cursor` then `delete_inflight_out`) so that **KV
   `delete_inflight_out` (fenced by `Check(b"s", Condition::Revision(lease_rev))`) executes FIRST**:
   - If the session was taken over or closed in KV, `delete_inflight_out` returns `Ok(false)`
     (`EpochMismatch`) and `upsert_share_cursor` is **never called**.
   - Direct callers of `MqttStateStore::upsert_share_cursor` (such as unit/regression tests)
     first verify KV `get(b"s")` matches `(lease_rev, session_epoch, generation, socket, connected = true)`.
2. **Layer 2 — Transactional SQL fence inside `upsert_share_cursor` (eliminates TOCTOU):**
   Inside the SQL transaction that updates `broker_mqtt_share_cursor`:
   ```sql
   SELECT kv_revision, generation, session_epoch, broker_id, incarnation_id, conn_id, connected
   FROM broker_mqtt_session_index
   WHERE client_id = ?
   FOR UPDATE;
   ```
   - Verify **all** of: `connected == 1`, `kv_revision == expected_lease_rev`,
     `generation == expected_generation`, `session_epoch == expected_epoch`, and
     `(broker_id, incarnation_id, conn_id) == expected_socket`.
   - Also check `broker_node` is not marked dead for `(broker_id, incarnation_id)` (or rely on
     `broker_mqtt_session_index` being flipped to `connected = 0` on close/orphan recovery;
     a lightweight non-blocking `SELECT state, incarnation_id FROM broker_node WHERE broker_id = ?`
     inside the transaction catches an already-fenced broker even before orphan recovery sweeps it).
   - If any check fails: rollback and return `Ok(false)`!
   - Otherwise execute the existing monotonic `GREATEST` upsert on `broker_mqtt_share_cursor`
     and commit!

**Exact safety proof & residual boundary documented for M6b:**
- A superseded connection after takeover completes (including tests like
  `review_regressions.rs:1079`) fails **both** Layer 1 (KV) and Layer 2 (SQL `FOR UPDATE`).
- A connection that passes Layer 1, pauses, and wakes up after takeover completes fails Layer 2
  atomically inside SQL (`broker_mqtt_session_index.kv_revision` already advanced before the
  new owner received `CONNACK`).
- A connection whose broker crashed after KV takeover commit but *before* syncing SQL fails
  Layer 1 (KV already holds the new `lease_rev`).
- **Residual M6a cross-store micro-window (explicitly deferred to M6b):** If Connection 1 passes
  Layer 1 in KV *before* Connection 2's KV takeover (meaning Connection 1 genuinely received a
  valid client `PUBACK`/`PUBCOMP` while live and legitimately deleted `inflight_out`), then
  pauses while Connection 2 commits KV takeover and crashes *before* syncing SQL, Connection 1's
  SQL commit for that already-acknowledged shared message can still land—which is benign
  (the message *was* ACKed by the live owner) and is completely eliminated in M6b when shared
  cursors move to `NS_SHARE_CURSOR = 5` with shared-delivery lease tokens.

---

## 12. Restart, ambiguous outcomes, failover, and retained/Will correctness

### 12.1 Restart & ambiguous `UnknownOutcome` handling matrix

Every `SessionStore` write generates a fresh `op_id = Uuid::new_v4()`, retries `UnknownOutcome`
**once** with the identical `(op_id, ops)` to hit `PartitionStore`'s per-group receipt, and if
still uncertain resolves strictly by inspecting authoritative KV state (never unconditionally
overwriting):

| Operation | Behavior on `UnknownOutcome` after 1 idempotent retry | Behavior on broker crash right after KV commit (before SQL sync / wire ACK) |
|---|---|---|
| `acquire_session_lease` | Reload `b"s"`: if `root.socket == our_socket && root.active_will_id == staged_id`, treat as committed and proceed to pre-CONNACK SQL sync (or conditional close on failure); otherwise fail `CONNECT` (`0x88`/`0x03`) without retrying as a second takeover. | Never sent `CONNACK`. Dead-owner sweep discovers via `broker_mqtt_will_work (Staging)` (instant on broker death) or `broker_mqtt_session_index` / `audit_sessions`, closes `b"s"` at `died_at_ms`, and releases any attached Will. |
| `close_session` | Reload `b"s"`: if `b"s"` absent or `revision > lease_rev`, return `Superseded` / reconciled outcome; if `b"s"` still at `lease_rev`, queue on `retry_closes` with original `PendingClose`. | SQL index still shows `connected = 1` or Will `Armed`. Next owner check, expiry sweep, dead-owner sweep, or `audit_sessions` reads KV `b"s"` + `b"w"` and projects KV's committed close forward into SQL without reversing KV's decision. |
| `persist_subscribe_batch` / `delete_subscriptions` | Reload `b"s"`: if `revision != lease_rev` -> `EpochMismatch` (`CloseAbrupt`); else fail filter / close without falsely returning positive `SUBACK`. Client reconnects and re-subscribes idempotently. | Before `SUBACK`: partial or complete chunk persisted in KV; client retries `SUBSCRIBE` after reconnect. |
| `upsert_cursors_monotonic` | Reload conflicting cursor rows from KV, recompute `max(kv, local)`, re-check `b"s"`, retry on next 100 ms tick. Cursor can never rewind. | At worst client replays un-flushed offsets on reconnect (standard MQTT at-least-once QoS 1/2 replay; `delivered_offsets` + QoS 2 dedup handle duplicates). |
| `upsert_inflight_out` / `delete_inflight_out` | Reload `b"s"` and `I` row: if `b"s"` moved -> `EpochMismatch`; if `I` matches target state -> success; else retry or close connection so client reconnects and retransmits. | `PublishSent` written before `PUBACK`: retransmitted with `dup = true` on reconnect. `PubrelSent` written before `PUBCOMP`: `PUBREL` retransmitted on reconnect. |
| `reserve_qos2_in` | Reload `b"s"` and `Q` row: if `b"s"` moved -> `EpochMismatch`; if `Q` exists at `Reserved` and no `publish_mqtt` ran yet, we *own* the reservation and may proceed only if `op_id` confirmed our insert—if truly ambiguous on a `dup = 1` retransmission, fail closed (`unresolved_qos2` -> v5 `0x80` / v3.1.1 close). | Crash between `Reserved` and `publish_mqtt` commit leaves `Reserved` marker -> retransmitted `dup = 1` fails closed via `unresolved_qos2` (exact existing safety contract in [`mqtt-testing.md`](mqtt-testing.md#ambiguous-inbound-qos-2)). |
| `commit_qos2_in` / `complete_qos2_in` | Reload `Q`: if already at `Published`/`Completed` -> continue; if `b"s"` moved -> `EpochMismatch`; else return v5 `0x80` / v3.1.1 close so client retransmits `dup = 1` and resumes from durable stage. | Crash at `Published` with `RetainedIntent` -> `dup = 1` resumes `apply_intent` with the exact persisted `(op_id, timestamp_ms, observed_rev)` without double-appending to LakeStream! |
| `delete_qos2_in` (`PUBREL`) | Reload `b"s"` and `Q`: if `b"s"` moved -> `EpochMismatch`; if `Q` absent after retry of same `op_id` -> treat as `Deleted` (`PUBCOMP 0x00`) if our retry hit receipt, else `NotFound` if never existed. | Client retransmits `PUBREL` -> v3.1.1 returns `PUBCOMP`, v5 returns `0x92` per spec. |
| `promote_waiting_will` / `expire_session` / `reap_will` / `purge` | Reload `b"s"`, `b"w"`, `b"x"` from KV; every transition is idempotent and reconciles SQL forward. | SQL discovery row remains due until SQL sync succeeds; next 250 ms sweep reloads KV, observes already-committed KV transition, and finishes SQL sync. |

### 12.2 Failover scenarios

1. **Planned PS range move (`Change::BeginMove` on an `NS_SESSION` range):**
   - `PartitionServer` drains in-flight batches, flushes dirty memtable to L0, releases, and
     hands off the same storage generation and monotonic `revision` floor to the target PS.
   - `broker-kv::Router` sees `StaleRoute` / `Unavailable`, refreshes the PM map once, and
     retries with the same `op_id`.
   - Active MQTT sessions continue uninterrupted; `lease_rev` is preserved across the move;
     any in-progress restore or purge `Scan::RowRange` handles `StaleCursor` transparently.
2. **Unplanned PS crash & automatic PS failover (`managed_failover = true`):**
   - PM runs the two-store fencing protocol ([`automatic-ps-failover.md`](automatic-ps-failover.md):
     `BeginFailover` -> `grant_expiry_wait_ms` (6 s) -> `GrantFencing` -> `Claim` -> SM
     `FenceWalWriter(writer_token)` -> `RecordWalFence` -> SlateDB conditional `EpochClaim` -> `Ready`).
   - During the ~6–8 s failover window, KV calls on the affected range return `Unavailable` /
     `UnknownOutcome`. Connected sessions experience transient backpressure or close and
     reconnect cleanly; no stale former PS can commit or serve reads after its 5 s grant expires.
   - Upon `Ready`, `PartitionStore` replays strictly from `manifest.replay_after_wal_id + 1`,
     restoring every acknowledged session root, child row, `WillDecision`, `PurgeMarker`, and
     unexpired receipt.
3. **Broker crash (owning MQTT sockets):**
   - `BrokerRegistry::confirm_dead` fences `broker_node` and records immutable `died_at_ms` in
     `broker_incarnation_death`.
   - Surviving MQTT brokers (controller at 1 s, fallbacks at 2 s) sweep both
     `broker_mqtt_session_index` and `broker_mqtt_will_work (Staging)` for that dead incarnation,
     closing each orphaned session in KV at `died_at_ms` and releasing any due Wills.
   - If the client reconnects to another broker *before* the dead-owner sweep reaches it,
     `CONNECT` calls `owner_death_ms`, applies `died_at_ms` to both session expiry and Will
     delay clocks inside the KV takeover batch, and resolves everything atomically.
4. **PM leader failover & MQTT controller failover:**
   - PM transparent leader forwarding (M3.1) preserves warm KV routes with zero data-plane
     interruption during PM elections.
   - Any surviving MQTT broker with KV runs staggered fallback sweeps (1 s work/expiry/purge,
     2 s dead owners) even when the lowest-ID broker is Kafka-only or redirect-only.

### 12.3 Retained & Will correctness preservation

- **Retained messages (`NS_NORMAL = 1`, `NS_SYSTEM = 2`):**
  - `RetainedStore` API, key layout (`b"r"`, `b"v"`), `$`-namespace isolation, `RetainedIntent`
    protocol, wildcard `RetainedScanStream`, `Receive Maximum` backpressure, and original-publisher
    No Local filtering remain **100% preserved**.
  - QoS 2 retained publications persist `RetainedIntent` inside KV `NS_SESSION` `Q` row
    (`Qos2Stage::Published`) instead of SQL `broker_mqtt_qos2_in`—exact same 3-stage recovery
    semantics without cross-namespace transactions.
- **Will messages (`NS_WILL = 3` + `NS_SESSION = 4` `b"w"` + SQL `broker_mqtt_will_work`):**
  - Exact OASIS 3.1.1 & 5.0 acceptance, close classification (`0x00` cancels, `0x04` and all
    other non-normal closes trigger), three clocks (`C`, `D`, `E`, `M`), takeover decision table
    ([`mqtt-will-broker-kv.md`](mqtt-will-broker-kv.md#23-same-clientid-decision-table)),
    `ClockSample` anti-backdating, and `WillCoordinator` dispatch (`Pending → Prepared → Routed → Done`)
    remain **100% preserved**.
  - Improvement over pre-M6a: Will lifecycle authority (`Armed / Waiting / Ready / Cancelled / Aborted`)
    now commits atomically with `SessionRoot` in KV `NS_SESSION` with zero `broker_node` SQL
    lock deadlocks, and `Staging` rows carry reserving broker identity for immediate dead-owner
    recovery without waiting 30 s.

---

## 13. Formal invariants and fault matrix

### 13.1 Invariants (I1–I14)

- **I1 (Single Authority per Domain):** `NS_SESSION` (`b"s"`, `b"w"`, `b"g"`, `b"x"`) is the sole
  authority for session ownership, children, generation liveness, and Will cancel-vs-release; SQL
  discovery tables never override KV.
- **I2 (Atomic ClientID Group):** Every transition between `SessionRoot`, `WillDecision`, and
  `PurgeMarker` (and every fenced child write) commits inside one `(TableId, NS_SESSION, client_id)`
  `PartitionStore::write_batch`. No cross-namespace or cross-store atomicity is assumed.
- **I3 (Strict Stale-Owner Child Fencing):** Every child write (`S`, `C`, `F`, `I`, `K`, `Q`)
  includes `Check(b"s", Condition::Revision(lease_rev))` at op index 0. Once `b"s"` moves or is
  deleted, no superseded socket can mutate or delete any child row of that session or any later
  recreated session (since `PartitionStore` never reuses revisions).
- **I4 (Generation Isolation & O(1) Clean Cutover):** Every new logical session allocates a fresh
  non-nil `generation: Uuid`. Old-generation child keys (`b"g" || old_gen || ...`) are
  immediately invisible to the new generation (`b"g" || new_gen || ...`) upon root commit.
- **I5 (Monotonic Cursors & Filter Floors):** `ack_offset` on every `(client_id, gen, stream_id)`
  cursor and `(client_id, gen, filter, stream_id)` filter floor is non-decreasing across flushes,
  takeovers, retries, and network reordering (enforced via per-row revision CAS + max merge).
- **I6 (No Unfenced Prechecks on `broker_mqtt_share_cursor`):** Every SQL write to
  `broker_mqtt_share_cursor` executes after KV ownership verification **and** holds
  `SELECT ... FROM broker_mqtt_session_index WHERE client_id = ? FOR UPDATE` matching
  `(kv_revision, generation, session_epoch, socket, connected = 1)` inside the SQL transaction.
- **I7 (Monotonic SQL Discovery Projections):** `broker_mqtt_session_index` and
  `broker_mqtt_will_work` only advance forward by `kv_revision`; out-of-order delayed SQL writes
  can never revert state or delete a newer revision's index entry.
- **I8 (Staging Reaper vs Late Activation Mutual Exclusion):** Reaping an expired `Staging` Will
  requires committing `WillDecision::Aborted` with `Condition::Absent` in `NS_SESSION` first;
  activating a staged Will requires `Condition::Absent` on the same `b"w" || will_id` key.
  Exactly one wins.
- **I9 (Irrevocable Will Release & Survival of Session Deletion):** Once `WillDecision::Ready`
  commits in `NS_SESSION`, it never reverts to `Waiting` or `Cancelled` and survives deletion of
  `b"s"` and recreation of `ClientID`.
- **I10 (Inbound QoS 2 Fail-Closed Ambiguity):** A `dup = 1` QoS 2 PUBLISH finding `Qos2Stage::Reserved`
  never double-appends to LakeStream, never mutates retained state, and never sends `PUBREC(0x00)`.
- **I11 (Bounded WAL Frames & Batch Sizes):** Every KV `write_batch` is preflighted against
  `<= 1024` ops (chunked at `<= 512`) and `<= 1 MiB` exact WAL frame bytes before calling
  `PartitionClient`; oversized inputs return `MessageTooLarge` without harming the shard.
- **I12 (Linearizable Local Registration & Takeover Eviction):** A connection never sends
  `CONNACK` until its `broker_mqtt_session_index` sync succeeded under live `broker_node`, its
  `(kv_revision, socket)` is registered in `ActiveSessions`, and a post-registration KV `get(b"s")`
  confirms `revision == lease_rev`.
- **I13 (Zero Permanent Tombstone Bloat):** Once a session ends and its `PurgeMarker` (`b"x"`)
  and any terminal `WillDecision` (`b"w"`) finish cleanup, the `ClientID` group occupies zero
  bytes in KV, and KV receipts expire automatically via `receipt_ttl_ms`.
- **I14 (Safe Incarnation Death GC):** `gc_incarnation_deaths` never deletes a death record
  referenced by any `connected = 1` row in `broker_mqtt_session_index` or any `Staging` row in
  `broker_mqtt_will_work`.

### 13.2 Fault matrix

| Fault scenario | Expected behavior & proof mechanism |
|---|---|
| **Broker killed after KV `acquire_session_lease` commit, before SQL `broker_mqtt_session_index` sync** | No `CONNACK` sent. If Will-bearing, dead-owner sweep discovers via `broker_mqtt_will_work (idx_will_staging_owner)` immediately upon `confirm_dead`, closes KV `b"s"` at `died_at_ms`, and dispatches Will. If non-Will first connect, `audit_sessions` reconciles SQL index and dead-owner recovery closes KV `b"s"`. |
| **Broker partitioned from MySQL while still able to reach PS (KV)** | Local `registration_deadline()` expires -> `serve_until_fenced` cancels active handlers and drops sockets before storage close; pre-CONNACK `broker_node`-guarded SQL upsert returns 0 rows -> rejects new `CONNECT`s without `CONNACK`. |
| **Stale kicked socket attempts `SUBSCRIBE`, cursor flush, `upsert_inflight_out`, `reserve_qos2_in`, `delete_qos2_in`, or `upsert_share_cursor`** | Every KV child op fails `Check(b"s", Revision(old_rev))` at index 0 -> `EpochMismatch` -> socket closes. `upsert_share_cursor` fails both KV check and SQL `broker_mqtt_session_index FOR UPDATE`. |
| **Dropped KV reply (`UnknownOutcome`) on `acquire`, `close`, `reserve_qos2_in`, `upsert_inflight_out`, or `reap_will`** | Single retry with identical `(op_id, ops)` hits `PartitionStore` receipt; if still uncertain, reloads authoritative KV row (`b"s"`, `Q`, `I`, `w`) and resolves without double takeover, double append, or lost Will. |
| **Staging timeout (`30 s`) racing slow `CONNECT` activation** | Mutual exclusion on `b"w" \|\| will_id` (`Condition::Absent`): either reaper commits `Aborted` (blocking `CONNECT`) or `CONNECT` commits `Armed` (reaper reconciles SQL to `Armed` instead of deleting `NS_WILL`). |
| **Crash mid-`Clean Start` purge (5,000 old child rows) or mid-chunked `InflightOut` write (10 MiB payload)** | `b"x" \|\| old_gen` and `broker_mqtt_purge_work` persist across restart; purge worker resumes `Scan::RowRange` and drains all remaining `b"g" \|\| old_gen` rows. Partial `K` rows without manifest `I` are ignored on restore and swept on purge. |
| **PS planned range move (`BeginMove`) or automatic PS failover (`BeginFailover`) mid-session / mid-restore / mid-purge** | Client refreshes PM map and retries with same `op_id`; `Scan::RowRange` restarts on `StaleCursor` from `[last_row, 0x00]`; `lease_rev` survives move/failover intact; no stale PS serves reads or writes. |
| **Broker crash at `Qos2Stage::Published` (after `publish_mqtt`, before retained KV commit)** | Reconnecting client sends `PUBLISH(dup=1)` -> KV `Q` row returns `AlreadyExists(Published, intent)` -> `RetainedStore::apply_intent` completes with original `(op_id, timestamp_ms, observed_rev)` without double-appending to LakeStream. |
| **Receipt TTL expires (`> 1 h` outage) before delayed Will / QoS 2 retained retry** | Permanent `b"v"` guard on `NS_NORMAL`/`NS_SYSTEM` confirms `generation > observed_rev` -> `ApplyIntentOutcome::Superseded` -> completes cleanly without overwriting or resurrecting newer retained state. |
| **Out-of-order delayed SQL index upsert or delete arrives after a newer KV takeover** | Monotonic `kv_revision` guard on `broker_mqtt_session_index` and `broker_mqtt_will_work` turns the stale SQL write into a no-op. |
| **Corrupt KV `SessionRoot` or missing `WillDecision` / `InflightChunk`** | Strict decoder rejects invalid versions/lengths/nonces/flags and returns `BrokerError::Internal`, increments corruption metrics, and never synthesizes defaults or silently deletes active state. |

---

## 14. Phased work breakdown and dependency graph

```mermaid
flowchart LR
    P0["Phase 0\nKV Prerequisites P1a/P1b/P2\n(partition-api, partition-server)"]
    P1["Phase 1\nV1 Schema P3, Range Check P4\n& SessionStore Codecs/Batching"]
    P2["Phase 2\nKV Lease Lifecycle, ActiveSessions\n& Will Authority Cutover"]
    P3["Phase 3\nChild-State Handlers, Large Inflight\n& Share-Cursor 2-Layer Fence"]
    P4["Phase 4\nSQL Discovery Projections, Purge\nWorker & NS_SESSION Audit"]
    P5["Phase 5\nFault Matrix, Interop, Benchmarks,\nObservability & Rollout Gate"]

    P0 --> P1 --> P2 --> P3 --> P4 --> P5
```

### Phase 0 — Partition Engine Prerequisites (`P1a`, `P1b`, `P2`) ✅ Implemented
- **Files:** [`components/partition-api/src/lib.rs`](../../components/partition-api/src/lib.rs),
  [`components/partition-api/src/ordered.rs`](../../components/partition-api/src/ordered.rs),
  [`components/partition-api/flatbuffers/partition.fbs`](../../components/partition-api/flatbuffers/partition.fbs),
  `components/partition-api/src/fb_codec/ps.rs`,
  [`components/partition-server/src/codec.rs`](../../components/partition-server/src/codec.rs),
  [`components/partition-server/src/store.rs`](../../components/partition-server/src/store.rs),
  [`components/partition-server/src/host.rs`](../../components/partition-server/src/host.rs),
  `components/partition-server/src/tests.rs`.
- **Deliverables:**
  1. Implement `Mutation::check(key, condition)` (evaluated in step 2 of `run_group_commit_loop`,
     zero WAL write bytes, included in receipt SHA-256 digest, FlatBuffers round-trip).
  2. Implement `Scan::RowRange { partition, start, end }` in `ordered::bounds` and FlatBuffers.
  3. Add configurable `receipt_ttl_ms` (default 1 h, min 60 s) using SlateDB native put TTL on
     receipts; unit-test expiry and confirm `RetainedIntent` safety past receipt expiry.
- **Exit gate:** `cargo test --locked -p partition-api -p partition-server -p broker-kv` passes,
  including reference-model tests for `Check` conflicts at index 0 vs >= 1, `Scan::RowRange`
  restarts across concurrent writes, and receipt TTL expiration.

### Phase 1 — V1 Schema (`P3`), Table Coverage (`P4`), and `SessionStore` Foundation ✅ Implemented
- **Files:** [`components/broker-core/migrations/V1__broker_initial_schema.sql`](../../components/broker-core/migrations/V1__broker_initial_schema.sql),
  [`components/broker-core/src/cluster.rs`](../../components/broker-core/src/cluster.rs) (`gc_incarnation_deaths`),
  [`components/broker-core/src/config.rs`](../../components/broker-core/src/config.rs),
  [`conf/lake-broker.toml`](../../conf/lake-broker.toml),
  [`tests/support/mod.rs`](../../tests/support/mod.rs),
  new `components/protocol-mqtt/src/session_store.rs`,
  [`components/protocol-mqtt/src/will_store.rs`](../../components/protocol-mqtt/src/will_store.rs) (shared `covers_mqtt_objects` for `NS 1..=4`).
- **Deliverables:**
  1. Edit `V1__broker_initial_schema.sql` in place: remove the 6 session/child tables, add
     `broker_mqtt_session_index` and `broker_mqtt_purge_work`, add `(kv_revision, owner_broker_id, owner_incarnation_id)`
     to `broker_mqtt_will_work`.
  2. Implement `NS_SESSION = 4` key builders, all 9 versioned binary codecs (spelling out
     `metadata` everywhere), exact WAL frame preflight matching `partition-server/src/codec.rs`,
     bounded chunking helpers, `Scan::RowRange` restart helper, and `write_with_idempotent_retry`.
  3. Update `gc_incarnation_deaths` and startup range coverage check (`NS 1..=4`).
- **Exit gate:** Unit tests verify round-trip + corruption rejection for all 9 codecs, exact WAL
  frame boundary tests against in-memory `PartitionStore` (including `0x00` escaped keys),
  `Scan::RowRange` `StaleCursor` restart, and `covers_mqtt_objects` for `NS 1..=4`.

### Phase 2 — KV Session Lease Lifecycle, `ActiveSessions`, and Will Authority Cutover ✅ Implemented
- **Files:** [`components/protocol-mqtt/src/store/sessions.rs`](../../components/protocol-mqtt/src/store/sessions.rs),
  [`components/protocol-mqtt/src/store/decisions.rs`](../../components/protocol-mqtt/src/store/decisions.rs),
  [`components/protocol-mqtt/src/will_work.rs`](../../components/protocol-mqtt/src/will_work.rs),
  [`components/protocol-mqtt/src/session.rs`](../../components/protocol-mqtt/src/session.rs),
  [`components/protocol-mqtt/src/session/lifecycle.rs`](../../components/protocol-mqtt/src/session/lifecycle.rs),
  [`components/broker-core/src/mesh.rs`](../../components/broker-core/src/mesh.rs) (`KickSession` carrying `new_kv_revision`).
- **Deliverables:**
  1. Cut over `acquire_session_lease`, `close_session` (`Local` & `Orphan`), `promote_waiting_will`,
     and `expire_session` to atomic KV `NS_SESSION` CAS batches with `WillDecision` (`b"w"`)
     and `PurgeMarker` (`b"x"`).
  2. Implement pre-CONNACK `broker_node`-guarded single-statement `broker_mqtt_session_index`
     upsert and monotonic revision-fenced `broker_mqtt_will_work` projections.
  3. Replace SQL `register_if_current` with lock-free linearizable `ActiveSessions` `(kv_revision, socket)`
     registration + post-registration KV `get(b"s")` check; switch 5 s periodic owner poll to KV `get(b"s")`.
  4. Update `SessionLease` / `LeaseAcquireOutcome` / `SessionState` to carry `generation: Uuid`,
     `root_revision: u64`, and `ever_persisted_child: bool`.
- **Exit gate:** Session/Will unit tests pass (`ClockSample`, takeover matrix, `Staging` vs
  `Aborted` race, dead-owner takeover, lost-reply `UnknownOutcome` idempotency, lock-free
  registration race).

### Phase 3 — Child-State Operations, Large Inflight Chunking, and `share_cursor` Fence ✅ Implemented
- **Files:** [`components/protocol-mqtt/src/store.rs`](../../components/protocol-mqtt/src/store.rs),
  [`components/protocol-mqtt/src/session/handlers.rs`](../../components/protocol-mqtt/src/session/handlers.rs),
  [`components/protocol-mqtt/src/session/lifecycle.rs`](../../components/protocol-mqtt/src/session/lifecycle.rs).
- **Deliverables:**
  1. Move `list_subscriptions`, `persist_subscribe_batch`, `delete_subscriptions`, `list_cursors`,
     `has_cursor`, `upsert_cursors_monotonic`, `get_filter_floor`, `list_inflight_out`,
     `upsert_inflight_out` (with `PubrelSent` stripping & `512 KiB` chunked `K` rows),
     `delete_inflight_out`, `get_qos2_in`, `reserve_qos2_in`, `commit_qos2_in`,
     `complete_qos2_in`, `update_qos2_retain_intent`, and `delete_qos2_in` to KV `NS_SESSION`
     with `Check(b"s", Condition::Revision(lease_rev))`.
  2. Wire strict error/epoch handling on `SUBSCRIBE` / `UNSUBSCRIBE` / `send_outbound_delivery`
     (no silently ignored `let _ = ...` on `EpochMismatch` or KV error).
  3. Reorder `complete_outbound_ack` (KV `delete_inflight_out` first) and implement two-layer
     stale-writer fencing for SQL `upsert_share_cursor` (§11).
  4. Rename `InflightOut::meta` -> `InflightOut::metadata` (and align new store/codec helpers)
     per the `metadata` naming convention.
- **Exit gate:** All `protocol-mqtt` unit tests pass, including cursor monotonicity under
  reordered retries, large chunked inflight round-trip & partial-write crash recovery, QoS 2
  3-stage & `PUBREL` `Deleted`/`NotFound`/`EpochMismatch`, and `upsert_share_cursor` fencing.

### Phase 4 — SQL Discovery Reconciliation, Bounded Generation Purge, and `NS_SESSION` Audit ✅ Implemented
- **Files:** [`components/protocol-mqtt/src/will/recovery.rs`](../../components/protocol-mqtt/src/will/recovery.rs),
  [`components/protocol-mqtt/src/will.rs`](../../components/protocol-mqtt/src/will.rs),
  [`components/protocol-mqtt/src/server.rs`](../../components/protocol-mqtt/src/server.rs).
- **Deliverables:**
  1. Update `Staging` reaper to fence `WillDecision::Aborted` in `NS_SESSION` before SQL `Cleanup`;
     update `Cleanup` to delete `NS_WILL` pair, terminal `NS_SESSION` `b"w"`, then SQL work row.
  2. Update `reconcile_owners` to sweep both `broker_mqtt_session_index` and
     `broker_mqtt_will_work (idx_will_staging_owner)` immediately upon `confirm_dead`.
  3. Add bounded generation purge worker (`broker_mqtt_purge_work` + `b"x" || gen` drain).
  4. Add throttled `audit_sessions` (`NS_SESSION` scan) to reconcile any KV→SQL index/work/purge
     drift from crash-between-stores windows.
- **Exit gate:** Multi-page (> 256 rows) expiry, dead-owner, Will, and purge (> 5,000 child rows)
  sweeps drain cleanly to zero residual SQL/KV rows after quiescence.

### Phase 5 — Fault Injection, Interop, Benchmarks, Observability, and Cutover Gate (In Progress — Metrics & Test Suite Verified)
- **Implemented & Verified:**
  - Prometheus `lake_broker_mqtt_session_*` counters & `purge_backlog` gauge in [`components/broker-core/src/metrics.rs`](../../components/broker-core/src/metrics.rs).
  - Updated all existing MQTT integration tests (`tests/mqtt/{retained_kv,review_regressions,unified_and_failover,will_semantics}.rs`, `tests/support/mod.rs`, `components/broker-core/src/cluster.rs`, `examples/mqtt_retained_bench.rs`) and added [`tests/mqtt/session_kv.rs`](../../tests/mqtt/session_kv.rs) covering 600+ child O(1) Clean Start + bounded background purge, 2.2 MiB chunked outbound QoS 1 inflight cross-broker redelivery & chunk cleanup, `WillDecision::Aborted` staging mutual exclusion, two-layer SQL `broker_mqtt_share_cursor` fencing, and Prometheus metric export.
  - Verified: `cargo fmt --all -- --check`, `cargo clippy --locked --workspace --all-targets -- -D warnings`, unit tests (`partition-api` 10/10, `partition-server` 16/16, `broker-kv` 1/1, `protocol-mqtt` 48/48), full `--test mqtt` suite (**43/43**), and `--test mqtt_interop rust_mbt_multi_broker_cluster -- --ignored` (**3/3 seeds × 50 steps**).
- **Remaining before production cutover sign-off:** Run full Eclipse Paho v3.1.1 / v5.0 interop suites, execute release benchmarks W1–W6 (§15.2) with `examples/mqtt_session_bench.rs`, and update top-level architecture docs (`docs/design.md`, `docs/plan/partition-layer.md`, `docs/plan/mqtt-testing.md`).

---

## 15. Tests, benchmarks, and observability

### 15.1 Test matrix

1. **Unit & reference-model tests (`cargo test --locked -p partition-api -p partition-server -p broker-kv -p protocol-mqtt`):**
   - `PartitionStore`: `Mutation::check` (index 0 vs >= 1 conflict, zero revision bump, zero WAL
     data bytes, receipt digest sensitivity), `Scan::RowRange` boundaries and `StaleCursor` restart,
     `receipt_ttl_ms` expiry and `RetainedIntent` supersession after receipt expiry.
   - `SessionStore`: all 9 codecs (truncation, bad version, nil UUID, metadata round-trip mismatch,
     invalid state flags), exact WAL frame boundary preflight (including `0x00` escaped ClientIDs),
     `UnknownOutcome` receipt replay vs reload, chunked `InflightOut` (`512 KiB × N`, mismatching
     `inflight_nonce`, partial chunk crash), monotonic cursor/floor CAS under reordered retries,
     `delete_qos2_in` 3-way outcome.
   - Lifecycle & reconciliation: `Staging` timeout racing `CONNECT` activation (both winners),
     lock-free `ActiveSessions` registration race, `ClockSample` anti-backdating, stale SQL
     projection ignored by `kv_revision`, two-layer `upsert_share_cursor` fencing.
2. **Integration & chaos suite (`cargo test --locked --test mqtt`):**
   - Update existing SQL assertions in [`tests/mqtt/helpers.rs`](../../tests/mqtt/helpers.rs),
     [`tests/mqtt/review_regressions.rs`](../../tests/mqtt/review_regressions.rs),
     [`tests/mqtt/unified_and_failover.rs`](../../tests/mqtt/unified_and_failover.rs), and
     [`tests/mqtt/retained_kv.rs`](../../tests/mqtt/retained_kv.rs) (`SHOW TABLES LIKE 'broker_mqtt_session'`
     returns empty, verifying all 6 SQL tables are removed).
   - Add dedicated M6a multi-broker routed KV + split `NS_SESSION` range tests:
     - **Zero-SQL hot path assertion:** verify `SUBSCRIBE`, `UNSUBSCRIBE`, QoS 1/2 `PUBLISH`/ACK,
       cursor flush, and 5 s owner poll issue **0 SQL queries** after `CONNECT`.
     - **O(1) `Clean Start` with 5,000 subscriptions/cursors/inflights:** verify `CONNECT` completes
       in 1 KV root batch and background purge drains all 5,000 old rows to 0 bytes across restarts.
     - **Large outbound QoS 1/2 inflight (4 MiB payload):** disconnect before `PUBACK`, reconnect
       on a second broker, verify byte-identical redelivery, `PUBACK`, and full `K` chunk cleanup.
     - **Cross-store crash injection:** inject failure after KV `acquire_session_lease` before SQL
       `broker_mqtt_session_index` sync (both Will and non-Will); inject failure after KV
       `close_session` before SQL sync; verify dead-owner sweep and `audit_sessions` converge both
       stores with zero lost Wills or leaked rows.
     - **PS range move & automatic PS failover (`managed_failover = true`):** move an `NS_SESSION`
       range mid-restore, mid-QoS 2 handshake, and mid-generation purge; kill PS owning `NS_SESSION`
       and verify automatic failover preserves acknowledged sessions, cursors, and QoS 2 markers.
     - **Real wire-level faults (closing open gates from [`mqtt-will-qualification.md`](../testing/mqtt-will-qualification.md#fault-coverage-and-outstanding-gates)):**
       simulated lost SQL/KV replies on TCP proxy, broker process stop before `CONNACK` and during
       normal close, controller failover under multi-page backlog, and active-record corruption alerting.
3. **Interoperability & MBT (`cargo test --locked --test mqtt_interop -- --ignored --nocapture`):**
   - Eclipse Paho v3.1.1 (**11/11**), Eclipse Paho v5.0 (**27/27**), Rust MBT single-broker
     (**4 seeds × 60 steps**) and multi-broker (**3 seeds × 50 steps**) must all pass with zero
     regressions and zero leaked KV/SQL rows after quiescence.

### 15.2 Benchmarks & performance budgets

Compare the pre-M6a SQL session baseline (`cursor/will-integration-fe03` at `3259011`) against M6a
KV on identical hardware, **release builds** (`cargo build --release`), **production SQL durability**
(`innodb_flush_log_at_trx_commit = 1`), and **routed `[partition]` multi-broker topology** (2–3
brokers, 4–8 ranges across `NS 1..=4`, RF2/RF3 `JournalS3`), recording p50/p95/p99/p99.9,
throughput, SQL QPS & InnoDB lock waits, KV `await_durable` vs client-visible latency, RSS, and
SST/receipt disk growth (following [`docs/testing/profiling-kv.md`](../testing/profiling-kv.md)):

| Workload | What it validates | Target budget (confirm before cutover) |
|---|---|---|
| **W1 — 288-client Will `CONNECT` + delayed/immediate `DISCONNECT` burst** | Eliminates MySQL `1213` `broker_node` deadlocks; validates `0` `0x88` rejections and compares CONNECT/Close/Delivery lag vs SQL baseline. | **0** MySQL `1213` deadlocks, **0** `0x88` rejections; CONNECT p99 `<=` baseline. |
| **W2 — Sustained QoS 1 & QoS 2 publish/deliver/ACK (1 KiB, 100 persistent clients)** | Hot-path SQL offload (`0` SQL writes/s for inflight/cursor/QoS 2) and `PartitionStore` group-commit scaling. | `0` hot-path SQL QPS; client-visible PUBACK/PUBREC p99 within `2×` `await_durable` p99. |
| **W3 — `SUBSCRIBE` / `UNSUBSCRIBE` churn + 10,000-sub `Clean Start` takeover** | O(1) Clean Start latency independent of old child count; bounded background purge throughput without starving live traffic. | Clean Start `CONNECT` p99 `< 25 ms` even with `10,000` old rows; purge completes cleanly without `StaleRoute` or OOM. |
| **W4 — Hot `ClientID` rapid reconnect / takeover storm** | CAS contention & `ActiveSessions` linearizable eviction across 2 brokers. | `0` dual live sockets; `0` stale child writes accepted. |
| **W5 — Large outbound QoS 1 inflight (4 MiB payload) disconnect/reconnect** | Chunked `K` row write/restore latency and zero WAL-frame errors. | `0` shard errors; restore streams within per-connection RAM cap. |
| **W6 — 30-minute steady-state receipt TTL soak (5,000 KV writes/s)** | Verifies P2 `receipt_ttl_ms` bounds SlateDB SST storage growth. | Receipt SST footprint plateaus after `receipt_ttl_ms` + compaction cycle. |

### 15.3 Observability (Prometheus metrics & alerts)

Add low-cardinality metrics to [`BrokerMetrics`](../../components/broker-core/src/metrics.rs)
(never include raw `client_id`, `topic`, or `will_id` labels) under prefix
`lake_broker_mqtt_session_`:

| Metric | Type | Meaning & alert condition |
|---|---|---|
| `ops_total{op="acquire\|close\|restore\|sub\|unsub\|cursor\|inflight\|qos2\|expire\|orphan\|purge"}` | Counter | Completed `SessionStore` operations by category. |
| `duration_us{op="..."}` | LogHistogram | Client-visible `SessionStore` operation latency (separate from PS `await_durable`). |
| `cas_conflicts_total{op="..."}` | Counter | Retryable KV CAS conflicts (excludes stale-owner `EpochMismatch`). |
| `epoch_mismatches_total{op="..."}` | Counter | Stale-owner rejections (`Check(b"s")` index 0 conflicts or `ActiveSessions` fencing). |
| `unknown_outcomes_total{op="..."}` | Counter | KV `UnknownOutcome` replies requiring receipt replay / reload reconciliation. |
| `inflight_chunks_written_total` | Counter | Large outbound `InflightOut` chunk rows (`K`) written (`> ~980 KiB`). |
| `purge_backlog` / `purge_rows_deleted_total` | Gauge / Counter | Pending `broker_mqtt_purge_work` rows and total dead-generation child keys deleted. |
| `sql_index_sync_errors_total` / `reconciled_drift_total` | Counter | Failed post-KV SQL index/work syncs and drifted rows repaired by sweepers or `audit_sessions`. Alert on sustained non-zero rate. |
| `corrupt_records_total` | Counter | Undecodable KV `NS_SESSION` rows or violated generation invariants. **Page immediately on > 0.** |
| `share_cursor_fence_rejects_total` | Counter | Stale `upsert_share_cursor` writes rejected by Layer 1 (KV) or Layer 2 (SQL `FOR UPDATE`). |
| `stale_cursor_restarts_total` | Counter | `Scan::RowRange` / `audit_sessions` cursor restarts on `StaleCursor`. |

---

## 16. Fresh-schema rollout and rollback gates

M6a is a **fresh-schema, coordinated cutover**—identical in deployment policy to M4 and the
Will KV cutover ([`mqtt-testing.md`](mqtt-testing.md#operator-checklist),
[`mqtt-will-broker-kv.md`](mqtt-will-broker-kv.md#9-deployment-and-rollback)). There is no V2
migration, no historical backfill, no dual-write bridge, and no mixed-version SQL or mesh
compatibility.

### 16.1 Pre-cutover checklist (on old binaries)

1. Fence new client admission on all MQTT listeners (and stop all Kafka/redirect-only brokers
   before replacing `V1` schema, because `broker_node` / `gc_incarnation_deaths` queries change).
2. Drain active connections, pending Wills, and ambiguous QoS 2 exchanges on the old binaries
   while the old controller is still running. Verify on the primary SQL database:
   ```sql
   SELECT COUNT(*) AS connected FROM broker_mqtt_session WHERE connected = 1;
   SELECT COUNT(*) AS pending_wills FROM broker_mqtt_will_work;
   SELECT COUNT(*) AS pending_qos2 FROM broker_mqtt_qos2_in;
   ```
   All three counts must be `0` (if persistent sessions or Wills must survive the reset, stop
   and design an offline export/import procedure separately).
3. Stop **all** old `lake-broker` binaries and old Partition Servers.

### 16.2 Provisioning & startup gates (on M6a binaries)

1. Bootstrap a **fresh V1 SQL schema** (`V1__broker_initial_schema.sql`) and **fresh MQTT
   object storage** (and fresh PM catalog if starting a new cluster). Inject all MySQL, S3/MinIO,
   and PS RPC credentials exclusively via environment variables or secret managers per
   [`AGENTS.md`](../../AGENTS.md) (never default credentials or hardcoded secrets).
2. Provision the shared MQTT object table (`TableId`, default `1`) with uninterrupted range
   coverage across **all four active namespaces `NS_NORMAL (1) ..= NS_SESSION (4)`** (for
   example, split ranges inside `NS_NORMAL` and `NS_SESSION` across PSs, with final upper bound
   `None` / `>= PartitionKey(5, b"")`). Configure `receipt_ttl_ms` (default `3_600_000`) and
   `managed_failover = true` on `JournalS3` or intact `S3`.
3. Start PM, SM, ExtentNodes, and M6a `lake-broker` nodes. Verify:
   - Startup fails fast if `[partition]` / `[local_kv]` is missing on a serving MQTT broker or
     if `NS 1..=4` coverage has any gap.
   - `/readyz` returns `200 OK` on every broker and every provisioned range reports `Serving`
     in PM `Directory` (not merely `Pending`).
4. Run smoke canary before reopening full client traffic:
   - Persistent `CONNECT` with Will -> `SUBSCRIBE` -> QoS 1 & QoS 2 retained/non-retained
     `PUBLISH` -> abrupt disconnect -> delayed Will firing -> reconnect `Clean Start = 1` ->
     verify `broker_mqtt_session_index`, `broker_mqtt_will_work`, and `broker_mqtt_purge_work`
     drain to `0` and `lake_broker_mqtt_session_corrupt_records_total == 0`.

### 16.3 Rollback gates

- **Before admitting production traffic (canary failed or pre-admission gate failed):** fence
  admission, stop M6a brokers, and roll back binaries + V1 SQL schema + MQTT object storage
  together cleanly.
- **After admitting live traffic:** **do not** blindly drop `NS_SESSION` / `NS_WILL` or roll
  back to old SQL binaries while live sessions, inflight packets, or Wills exist; either drain
  active connections and Wills under M6a binaries first (until `broker_mqtt_session_index`,
  `broker_mqtt_will_work`, and `broker_mqtt_purge_work` are all empty and `audit_sessions`
  completes clean) or fix forward.

---

## 17. Tradeoffs and open questions

### 17.1 Key design tradeoffs

| Decision | Chosen M6a approach | Alternative rejected / deferred | Tradeoff summary |
|---|---|---|---|
| **Namespace separation** | Separate `NS_SESSION = 4` (`b"s"`, `b"w"`, `b"g"`, `b"x"`) + existing `NS_WILL = 3` (`b"b"`, `b"p"`). | Co-locating everything in `NS_CLIENT = 3`. | Separate namespaces keep `audit_wills` isolated from millions of session/inflight rows and allow independent range balancing, at the cost of a tiny `b"w" \|\| will_id` decision row in `NS_SESSION`. |
| **Child-write parent fencing** | P1a read-only `Mutation::check(b"s", Revision(lease_rev))` in `partition-api`/`partition-server`. | Re-putting `b"s"` with `Condition::Revision` on every child write (no engine change). | P1a adds a small, clean engine primitive reusable in M6b/M7, keeps `lease_rev` constant while connected, eliminates root WAL write amplification, and simplifies `UnknownOutcome` handling. |
| **Logical session identity** | Fresh 16-byte `Uuid` `session_generation` scoping all child keys (`b"g" \|\| gen \|\| ...`), plus `PurgeMarker` (`b"x" \|\| gen`). | Monotonic `u64` counter stored in a permanent tombstone row (like retained `b"v"`). | `Uuid` allows 100% physical deletion to zero bytes after purge (critical for millions of ephemeral `ls-<uuid>` clients), at a tiny 8-byte extra row-key overhead per child row. |
| **Oversized outbound `InflightOut` (`> ~980 KiB`)** | Same-group `512 KiB` chunk rows (`K`) + nonce-checked manifest (`I`); `PubrelSent` strips payload/chunks. | Hard-capping QoS 1/2 packets to `< 1 MiB` or adding external S3 blob GC. | Preserves `mqtt_max_packet_bytes` (default `16 MiB`) with zero external blob orphan GC; adds modest restore/delete logic only for rare `> ~980 KiB` packets. |
| **Cross-store discovery** | Authoritative KV `NS_SESSION` + revision-fenced SQL discovery projections (`broker_mqtt_session_index`, `broker_mqtt_will_work`, `broker_mqtt_purge_work`) + `audit_sessions` fallback. | Periodic full KV scans for expiry/dead-owner discovery (no SQL index). | Full KV scans cannot meet 250 ms–1 s expiry/Will discovery latency at scale; revision-fenced SQL projections keep hot-path SQL at 0 QPS while providing O(due) indexed discovery. |
| **KV receipt retention (P2)** | SlateDB native put TTL (`receipt_ttl_ms`, default 1 h) on `b'I'` receipts. | Keeping permanent receipts forever (current behavior). | Bounds SST storage growth under high-TPS MQTT session writes; verified safe for `RetainedIntent` because the permanent `b"v"` generation guard prevents resurrection even after receipt expiry. |

### 17.2 Open questions to confirm before Phase 0 implementation

1. **Config field naming (`mqtt_retained_table_id` vs `mqtt_table_id`):** Should M6a rename
   `BrokerConfig::mqtt_retained_table_id` to `mqtt_table_id` (clean concept consistency across
   retained, Wills, sessions, and future M6b shared cursors, with `#[serde(alias = "mqtt_retained_table_id")]`
   or breaking rename per [`AGENTS.md`](../../AGENTS.md))? **Recommendation:** rename to
   `mqtt_table_id` with clear note in [`conf/lake-broker.toml`](../../conf/lake-broker.toml)
   and rollout checklist.
2. **`db_now_ms()` on every `CONNECT` vs local clock with skew guard:** On a fresh `CONNECT`
   where `old` is `None` and `connect.will.is_none()` (ephemeral no-Will client with no deadline
   comparison), `acquire_session_lease` still calls the pre-CONNACK `broker_node`-guarded SQL
   index sync (1 SQL round-trip); folding `SELECT UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3)) * 1000`
   into the pre-KV check only when `old.is_some()` saves 1 SQL round-trip on first-ever non-Will
   `CONNECT`s. **Recommendation:** sample `db_now_ms()` whenever `old.is_some()` or
   `connect.will.is_some()`, and use local `unix_now_ms()` only for brand-new `old == None`
   no-Will connects where no expiry/Will clock comparison occurs.
3. **Should `audit_sessions` use a future PS-side row-key filter?** Today `Scan::Range` over
   `NS_SESSION = 4` visits `b"g"` child rows as well as `b"s"`/`b"w"`/`b"x"` rows. At low
   cadence (60 s / 240 s) with byte/page throttling, this is bounded for initial M6a scale, but
   for clusters with tens of millions of subscriptions we should evaluate adding an optional
   server-side row-prefix filter to `Scan::Range` (e.g., skipping `b"g"` inside `PartitionStore::scan_at`
   so `audit_sessions` only transfers `b"s"`/`b"w"`/`b"x"` over RPC). **Recommendation:** keep
   M6a simple with throttled `audit_sessions` and track server-side row-prefix filtering as a
   targeted follow-up if benchmark W3/W6 shows excessive audit scan bandwidth.
4. **Target latency & throughput budgets for W1–W6 (§15.2):** Agree explicit p99 latency,
   sustained QoS 1/2 ops/s, and max SlateDB receipt/SST footprint targets before executing the
   Phase 5 qualification gate.
5. **M6b scoping for `broker_mqtt_share_cursor`:** Confirm whether M6b will also add durable
   shared-subscription catch-up replay (reading `NS_SHARE_CURSOR = 5`) alongside relocating
   `upsert_share_cursor` out of SQL, or limit M6b strictly to cursor storage relocation +
   shared-group fencing.

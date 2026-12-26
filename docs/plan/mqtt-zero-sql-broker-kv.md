# Zero-SQL `protocol-mqtt` on `broker-kv` (M6b + M6c)

**Status: implemented and verified on `feat/migrate-session` (`sqlx` removed from `components/protocol-mqtt/Cargo.toml`; zero `broker_mqtt_*` tables in `V1__broker_initial_schema.sql`).**

M6a moved per-`ClientID` MQTT session authority and all 5 child tables into `NS_SESSION = 4`,
leaving `protocol-mqtt` with two remaining direct MySQL dependencies:
1. **M6b:** `broker_mqtt_share_cursor` (the last per-message hot-path SQL write, for `$share` ACKs).
2. **M6c:** Three SQL discovery/wake tables (`broker_mqtt_session_index`, `broker_mqtt_will_work`,
   `broker_mqtt_purge_work`) plus direct `sqlx` queries for `db_now_ms()` and `broker_node`.

M6b + M6c relocate all four tables into `broker-kv` (`NS_SHARE_CURSOR = 5` and `NS_INDEX = 6`),
drop `sqlx` completely from `components/protocol-mqtt/Cargo.toml`, and remove every
`broker_mqtt_*` table from `V1__broker_initial_schema.sql`.

---

## 1. Namespace Architecture (`TableId`, default `1`)

Every serving MQTT broker validates uninterrupted range coverage across all 6 active namespaces
`NS_NORMAL (1) ..= NS_INDEX (6)` (`covers_mqtt_objects`):

```text
TableId(mqtt_retained_table_id)
├── NS_NORMAL       = 1   RetainedStore (non-$ topics)                          [M4]
├── NS_SYSTEM       = 2   RetainedStore ($ topics)                              [M4]
├── NS_WILL         = 3   WillStore (b"b"||id, b"p"||id)                        [Will KV]
├── NS_SESSION      = 4   SessionStore (b"s", b"w", b"x", b"g"||gen||{S,C,F,I,K,Q}) [M6a]
├── NS_SHARE_CURSOR = 5   Shared-subscription cursors (`IndexStore`)            [M6b]
│                          PartitionKey = share_group_len:u16_be || group || filter
│                          RowKey       = b"c" || stream_id:u32_be
│                          Value        = v1 || ack_offset:u64_be || updated_at_ms:u64_be
└── NS_INDEX        = 6   Secondary discovery & wake queues (`IndexStore`)      [M6c]
                           b"C" || client_id / b"p"                         (monotonic client ptr)
                           b"O" || broker_ord:u32 || inc:u64 || client_id / b"s" | b"w"||will_id
                           b"E" || expires_at_ms:u64 || client_id / b"e"    (expiry wake queue)
                           b"W" || will_id[16] / b"w"                       (primary WillWork)
                           b"T" || state:u8 || next_wake_ms:u64 || will_id[16] / b"i" (Will wake)
                           b"G" || cid_len:u16 || client_id || gen[16] / b"g" (primary PurgeWork)
                           b"P" || next_wake_ms:u64 || cid_len:u16 || client_id || gen[16] / b"p"
```

---

## 2. M6b — `NS_SHARE_CURSOR = 5` (Shared-Subscription Cursors)

- **Key layout:** `PartitionKey = u16_be(share_group.len()) || share_group_utf8 || topic_filter_utf8`
  (`<= 769 B << 16 KiB` component limit); `RowKey = b"c" || stream_id:u32_be`.
- **Monotonicity:** `upsert_share_cursor_monotonic` reads the current row and performs a bounded
  revision-CAS loop (`Condition::Revision(rev)` / `Condition::Absent`), skipping writes when
  `ack_offset <= existing.ack_offset`. Multiple `$share/{group}` members converge monotonically
  without losing advances.
- **Stale-writer fencing:**
  1. On normal ACK (`complete_outbound_ack`), KV `delete_inflight_out` in `NS_SESSION = 4`
     (`Check(b"s", Condition::Revision(lease_rev))`) executes **first**; `EpochMismatch` aborts
     before `upsert_share_cursor` is called.
  2. `upsert_share_cursor` verifies KV `NS_SESSION` `b"s"` matches `(lease_rev, generation,
     session_epoch, connected = true, socket)` **and** `BrokerRegistry::is_incarnation_alive`
     before writing `NS_SHARE_CURSOR = 5`.

---

## 3. M6c — `NS_INDEX = 6` (KV Secondary Discovery & Wake Queues)

All authority remains in `NS_SESSION = 4` (`b"s"`, `b"w"`, `b"x"`) and `NS_WILL = 3` (`b"b"`, `b"p"`).
`NS_INDEX = 6` provides O(due) / O(brokers) ordered `Scan::Range` discovery without SQL:

1. **Monotonic per-ClientID pointer (`b"C" || client_id / b"p"`):**
   - Stores `(kv_revision, connected, broker_id, incarnation_id, expires_at_ms)`.
   - `sync_session_index` CAS-updates `b"C"` **only when `new_kv_revision > existing.kv_revision`**,
     making stale/out-of-order projections a guaranteed no-op.
   - Moves the active pointer cleanly between `b"O"` (connected owner) and `b"E"` (expiry queue)
     and deletes the superseded pointer.
2. **Connected owner index (`b"O" || broker_ord:u32_be || incarnation_id:u64_be || client_id`):**
   - `broker_ord = (broker_id as u32) ^ 0x8000_0000` preserves signed `i32` ordering.
   - `RowKey = b"s"` holds connected `SessionIndexValue`; `RowKey = b"w" || will_id` tracks
     `Staging` Wills reserved by `(broker_id, incarnation_id)` for instant dead-owner recovery.
   - `list_connected_owners` reads 1 entry per owner and jumps directly to `(broker_id, incarnation_id + 1)`
     -> **O(distinct brokers)** regardless of total session count.
3. **Session expiry queue (`b"E" || expires_at_ms:u64_be || client_id / b"e"`):**
   - `list_expired_sessions(now_ms, after, limit)` scans `[after, now_ms + 1)` in **O(due)**.
   - Any stale pointer left by a crash between KV `b"s"` update and index cleanup is deleted
     automatically when `expire_session` / `close_session` reloads authoritative `NS_SESSION` `b"s"`.
4. **Will work (`b"W" || will_id / b"w"`) & Will wake queue (`b"T" || state || next_wake_ms || will_id / b"i"`):**
   - Primary `b"W"` stores full `WillWork` (including monotonic `kv_revision` and `work_version`
     CAS fencing); `b"T"` provides O(due) per-state wake scans (`Staging`, `Waiting`, `Ready`,
     `Cleanup`), self-healing stale `b"T"` pointers lazily on scan.
   - `audit_wills` batch-checks `will_id` via `multi_get` on `b"W"` (zero SQL).
5. **Generation purge queue (`b"G"` primary + `b"P"` wake queue):**
   - Idempotent `enqueue_purge_work` (`Condition::Absent` on `b"G"`), O(due) `list_due_purge_work`
     scan on `b"P"`, clean wake replacement on `retry_purge_work`, and paired deletion on
     `remove_purge_work`.

---

## 4. `BrokerRegistry` Facade & Complete `sqlx` Removal from `protocol-mqtt`

To decouple `protocol-mqtt` cleanly from `broker-core`'s cluster membership backing store:
- Add `BrokerRegistry::{now_ms, owner_death_and_now_ms, is_incarnation_alive}` and
  `gc_incarnation_deaths_except(store, active_owners: &HashSet<(i32, u64)>)` in
  `components/broker-core/src/cluster.rs`.
- Remove `sqlx` from `components/protocol-mqtt/Cargo.toml` — enforced at compile time!
- Delete all remaining `broker_mqtt_*` tables (`broker_mqtt_session_index`, `broker_mqtt_will_work`,
  `broker_mqtt_purge_work`, `broker_mqtt_share_cursor`) from `V1__broker_initial_schema.sql`.

---

## 5. Verification & Release Benchmark Results

1. **Compile-time & schema proof:** `sqlx` removed from `components/protocol-mqtt/Cargo.toml`;
   `SELECT TABLE_NAME ... LIKE 'broker_mqtt_%'` returns **0 tables** in MySQL.
2. **Formatting & clippy:** `cargo fmt --all -- --check` and
   `cargo clippy --locked --workspace --all-targets -- -D warnings` pass with 0 warnings.
3. **Unit tests:** `partition-api` (10/10), `partition-server` (16/16), `broker-kv` (1/1),
   `protocol-mqtt` (**51/51** in 0.20 s with zero MySQL).
4. **Integration & interoperability:**
   - `cargo test --locked --test mqtt -- --test-threads=1`: **43/43** passed.
   - `cargo test --locked --test mqtt_interop -- --ignored --test-threads=1`: **5/5** passed
     (Paho v3.1.1 11/11, Paho v5.0 27/27, Rust MBT single-broker 4/4, multi-broker 3/3).
5. **Measured release benchmark** (`cargo run --release --locked --example mqtt_session_bench`,
   2 brokers, 4 ranges across `NS 1..=6`, RF2 `JournalS3` WAL, `HostConfig::concurrency = 512`):
   - **W1 (128-client concurrent Will `CONNECT` + `DISCONNECT` burst):** `0` errors (`0` `0x88`,
     `0` MySQL `1213` deadlocks), `1,058.3 ops/s`, `p50 = 107.65 ms`, `p99 = 120.58 ms`.
   - **W2a (Persistent QoS 1 `PUBLISH` -> `PUBACK`, 1 KiB):** `3,395.9 ops/s`, `p50 = 0.14 ms`, `p99 = 0.28 ms`.
   - **W2b (Persistent QoS 2 4-way handshake, 1 KiB, RF2 `JournalS3` WAL):** `81.3 ops/s`, `p50 = 9.60 ms`, `p99 = 37.60 ms`.
   - **W3a (O(1) `Clean Start` over 1,000 old subs):** `33.95 ms` cutover + `1,000` old rows drained asynchronously by background purge.
   - **W3b (Persistent `SUB` + `UNSUB` pair churn):** `168.8 pairs/s`, `p50 = 5.15 ms`, `p99 = 14.89 ms`.
   - **W4 (Hot `ClientID` rapid cross-broker takeover storm):** `0` errors, `71.0 ops/s`, `p50 = 13.84 ms`, `p99 = 23.38 ms`.
   - **W5 (4 MiB chunked outbound QoS 1 inflight, 8 × 512 KiB `K` chunks):** write `83.75 ms`, cross-broker restore + redelivery + `PUBACK` `59.95 ms`.
   - **Operational tuning note:** Configure `HostConfig::concurrency >= 512` on Partition Servers hosting `NS_SESSION` / `NS_INDEX` so high-concurrency Will/session bursts coalesce cleanly inside `PartitionStore`'s `GROUP_COMMIT_QUEUE_CAP = 1024` without hitting fail-fast `Overloaded`.

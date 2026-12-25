# Remove TiKV and KVStore, Unify MQTT Metadata on MySQL / OceanBase

> Historical plan. Retained messages and Will bodies and dispatch progress now use
> [broker KV](partition-layer.md). SQL still owns session decisions and the non-cascading
> Will work index. See [Will cutover](mqtt-testing.md#will-qualification-and-cutover)
> before provisioning an MQTT broker.

## Goal

Eliminate `tikv-client` and the `components/kv-store` crate completely, and migrate `broker-core`'s subscription route checkpoints and all `protocol-mqtt` persistent state (sessions, subscriptions, cursors, filter floors, QoS 1/2 inflight/dedup, Wills, and retained messages) onto typed relational tables in `components/broker-core/migrations/V1__broker_initial_schema.sql` backed by `broker-core`'s existing `sqlx::MySqlPool` (MySQL 8.4 in dev / distributed OceanBase in production).

> **Note:** `tikv-jemallocator` is the Rust jemalloc allocator crate (unrelated to TiKV storage) and remains unchanged.

## Architecture

```mermaid
flowchart LR
    subgraph brokers [Stateless lake-broker Nodes]
        BC[broker-core\nBrokerContext + BrokerMetadataStore]
        MQTT[protocol-mqtt\nMqttStateStore + RetainedStore + WillStore]
        KAFKA[protocol-kafka]
    end

    subgraph db [MySQL 8.4 / OceanBase CE]
        CoreTables["broker_nodes, broker_topics,\nbroker_atg_rules, broker_consumer_groups,\nbroker_sub_route"]
        MqttTables["broker_mqtt_session (PK client_id)\nbroker_mqtt_subscription, cursor, filter_floor,\ninflight, qos2_in, will (FK ON DELETE CASCADE)\nbroker_mqtt_retained"]
    end

    MQTT --> BC
    KAFKA --> BC
    BC -->|"sqlx::MySqlPool"| CoreTables
    MQTT -->|"sqlx::MySqlPool"| MqttTables
```

## Schema Changes (In-Place in `V1__broker_initial_schema.sql`)

Because the project is still in the development phase with no backward-compatibility constraints, edit `components/broker-core/migrations/V1__broker_initial_schema.sql` directly in place to add 9 normalized tables.

Key design choices:
- **Case-sensitive binary keys (`VARBINARY`)**: All MQTT `client_id`, `topic`, and `topic_filter` keys use `VARBINARY` to guarantee exact case-sensitive UTF-8 matching per `[MQTT-4.7.3-4]`, exact byte-order lexicographic prefix scans (`WHERE is_dollar = ? AND topic >= ? AND topic < ?`), and safe key sizes under InnoDB / OceanBase's 3072-byte index key limit.
- **Native `LONGBLOB` payloads**: Eliminates `kv_store::chunk`'s 64 KiB chunking, multi-key write batches, and orphan-chunk cleanup completely.
- **Cascading session cleanup**: Child tables reference `broker_mqtt_session(client_id)` with `ON DELETE CASCADE`, making expired-session and `CleanStart` purges atomic and concise.

```sql
-- Broker subscription route checkpoints (replaces route/broker/{broker_id}/{incarnation_id}/{filter})
CREATE TABLE broker_sub_route (
    broker_id      INT NOT NULL,
    incarnation_id BIGINT UNSIGNED NOT NULL,
    topic_filter   VARBINARY(512) NOT NULL,
    PRIMARY KEY (broker_id, incarnation_id, topic_filter)
);

-- MQTT session lease + broker ownership + expiry index
-- Collapses sess/lease, sess/by_broker, and sess/exp into one table
CREATE TABLE broker_mqtt_session (
    client_id          VARBINARY(255) NOT NULL PRIMARY KEY,
    session_epoch      BIGINT UNSIGNED NOT NULL,
    broker_id          INT NOT NULL,
    incarnation_id     BIGINT UNSIGNED NOT NULL,
    conn_id            BIGINT UNSIGNED NOT NULL,
    connected          TINYINT(1) NOT NULL DEFAULT 1,
    expiry_secs        INT UNSIGNED NOT NULL DEFAULT 0,
    disconnected_at_ms BIGINT UNSIGNED NOT NULL DEFAULT 0,
    expires_at_ms      BIGINT UNSIGNED NULL,
    INDEX idx_mqtt_sess_broker (broker_id, incarnation_id, connected),
    INDEX idx_mqtt_sess_expires (connected, expires_at_ms)
);

-- Persistent subscriptions (replaces sess/sub/{client_id}\0{filter})
CREATE TABLE broker_mqtt_subscription (
    client_id           VARBINARY(255) NOT NULL,
    topic_filter        VARBINARY(512) NOT NULL,
    max_qos             TINYINT UNSIGNED NOT NULL,
    no_local            TINYINT(1) NOT NULL DEFAULT 0,
    retain_as_published TINYINT(1) NOT NULL DEFAULT 0,
    retain_handling     TINYINT UNSIGNED NOT NULL DEFAULT 0,
    sub_id              INT UNSIGNED NULL,
    subscribed_at_ms    BIGINT UNSIGNED NOT NULL,
    PRIMARY KEY (client_id, topic_filter),
    CONSTRAINT fk_mqtt_sub_session FOREIGN KEY (client_id)
        REFERENCES broker_mqtt_session(client_id) ON DELETE CASCADE
);

-- Per-stream ack cursors (replaces sess/cur/{client_id}\0{stream_id})
-- Monotonic upsert via ON DUPLICATE KEY UPDATE ack_offset = GREATEST(ack_offset, VALUES(ack_offset))
CREATE TABLE broker_mqtt_cursor (
    client_id     VARBINARY(255) NOT NULL,
    stream_id     INT UNSIGNED NOT NULL,
    ack_offset    BIGINT UNSIGNED NOT NULL,
    updated_at_ms BIGINT UNSIGNED NOT NULL,
    PRIMARY KEY (client_id, stream_id),
    CONSTRAINT fk_mqtt_cur_session FOREIGN KEY (client_id)
        REFERENCES broker_mqtt_session(client_id) ON DELETE CASCADE
);

-- Per-filter / per-stream offset floors (replaces sess/fmin/{client_id}\0{filter}\0{stream_id})
CREATE TABLE broker_mqtt_filter_floor (
    client_id     VARBINARY(255) NOT NULL,
    topic_filter  VARBINARY(512) NOT NULL,
    stream_id     INT UNSIGNED NOT NULL,
    ack_offset    BIGINT UNSIGNED NOT NULL,
    updated_at_ms BIGINT UNSIGNED NOT NULL,
    PRIMARY KEY (client_id, topic_filter, stream_id),
    CONSTRAINT fk_mqtt_floor_session FOREIGN KEY (client_id)
        REFERENCES broker_mqtt_session(client_id) ON DELETE CASCADE
);

-- Outbound QoS 1/2 inflight packets (replaces sess/inflight/{client_id}\0{packet_id})
CREATE TABLE broker_mqtt_inflight (
    client_id     VARBINARY(255) NOT NULL,
    packet_id     SMALLINT UNSIGNED NOT NULL,
    step          TINYINT UNSIGNED NOT NULL,
    qos           TINYINT UNSIGNED NOT NULL,
    retain        TINYINT(1) NOT NULL DEFAULT 0,
    topic         VARBINARY(512) NOT NULL,
    stream_id     INT UNSIGNED NULL,
    stream_offset BIGINT UNSIGNED NOT NULL DEFAULT 0,
    payload       LONGBLOB NOT NULL,
    PRIMARY KEY (client_id, packet_id),
    CONSTRAINT fk_mqtt_inf_session FOREIGN KEY (client_id)
        REFERENCES broker_mqtt_session(client_id) ON DELETE CASCADE
);

-- Inbound QoS 2 dedup markers (replaces sess/qos2_in/{client_id}\0{packet_id})
CREATE TABLE broker_mqtt_qos2_in (
    client_id     VARBINARY(255) NOT NULL,
    packet_id     SMALLINT UNSIGNED NOT NULL,
    stream_id     INT UNSIGNED NOT NULL DEFAULT 0,
    stream_offset BIGINT UNSIGNED NOT NULL DEFAULT 0,
    session_epoch BIGINT UNSIGNED NOT NULL,
    PRIMARY KEY (client_id, packet_id),
    CONSTRAINT fk_mqtt_q2_session FOREIGN KEY (client_id)
        REFERENCES broker_mqtt_session(client_id) ON DELETE CASCADE
);

-- Will messages + delayed firing index
-- Collapses will/data, will/chunk, and will/due into one table
CREATE TABLE broker_mqtt_will (
    client_id     VARBINARY(255) NOT NULL PRIMARY KEY,
    session_epoch BIGINT UNSIGNED NOT NULL,
    delay_secs    INT UNSIGNED NOT NULL DEFAULT 0,
    topic         VARBINARY(512) NOT NULL,
    metadata_blob MEDIUMBLOB NOT NULL,
    payload       LONGBLOB NOT NULL,
    fire_at_ms    BIGINT UNSIGNED NULL,
    INDEX idx_mqtt_will_due (fire_at_ms),
    CONSTRAINT fk_mqtt_will_session FOREIGN KEY (client_id)
        REFERENCES broker_mqtt_session(client_id) ON DELETE CASCADE
);

-- Retained messages with $-topic isolation ([MQTT-4.7.2-1])
-- Collapses ret/norm, ret/dollar, and ret/chunk into one table
CREATE TABLE broker_mqtt_retained (
    is_dollar    TINYINT(1) NOT NULL DEFAULT 0,
    topic        VARBINARY(512) NOT NULL,
    timestamp_ms BIGINT UNSIGNED NOT NULL,
    expiry_at_ms BIGINT UNSIGNED NULL,
    metadata_blob MEDIUMBLOB NOT NULL,
    payload      LONGBLOB NOT NULL,
    PRIMARY KEY (is_dollar, topic)
);

-- Shared subscription ack cursors (replaces share/{group}\0{filter}\0{stream_id})
CREATE TABLE broker_mqtt_share_cursor (
    share_group   VARBINARY(255) NOT NULL,
    topic_filter  VARBINARY(512) NOT NULL,
    stream_id     INT UNSIGNED NOT NULL,
    ack_offset    BIGINT UNSIGNED NOT NULL,
    updated_at_ms BIGINT UNSIGNED NOT NULL,
    PRIMARY KEY (share_group, topic_filter, stream_id)
);
```

## Implementation Steps

### 1. Remove `components/kv-store` and `tikv-client`
- Delete the entire `components/kv-store/` crate directory.
- Edit `Cargo.toml`: remove `"components/kv-store"` from workspace `members` and remove `tikv-client` and `kv-store` from workspace/dev dependencies.
- Edit `components/broker-core/Cargo.toml` and `components/protocol-mqtt/Cargo.toml`: remove `kv-store` dependency and `broker-core`'s `tikv` feature.
- Edit `components/broker-core/src/errors.rs`: remove `BrokerError::Kv`.
- Edit `components/broker-core/src/config.rs`, `conf/lake-broker.toml`, and `src/bin/lake-broker.rs`: remove `kv_backend`, `tikv_pd_endpoints`, `tikv_timeout_ms`, `tikv_ca_path`, `tikv_cert_path`, `tikv_key_path`, and `tikv_keyspace`.

### 2. Migrate `broker-core` Route Checkpoints to MySQL
- Edit `components/broker-core/src/metadata.rs`: add typed `broker_sub_route` methods (`list_broker_routes`, `apply_broker_route_deltas`, `delete_broker_routes`), plus a lightweight atomic single-shot failpoint hook for route-checkpoint retry regression testing.
- Edit `components/broker-core/src/lib.rs`:
  - Remove `pub kv: Arc<dyn KvStore>` from `BrokerContext`, `pub kv` from `BrokerStartOptions`, `build_kv_store`, and `broker_route_kv_prefix` / `broker_route_prefix`.
  - Update `hydrate_sub_routes`, `MeshMsg::SubRouteDigest` anti-entropy verification, and `spawn_expiry_cleanup_loop` dead-broker route cleanup to query/delete `broker_sub_route` via `BrokerMetadataStore`.

### 3. Implement Typed `MqttStateStore` and Migrate `protocol-mqtt`
- Delete `components/protocol-mqtt/src/keys.rs` and create `components/protocol-mqtt/src/store.rs` wrapping `BrokerMetadataStore` (`sqlx::MySqlPool`) with a MySQL deadlock / lock-timeout (`1213`/`1205`) transaction retry helper and clean typed methods:
  - **Session lifecycle**: `acquire_session_lease` (atomic `SELECT ... FOR UPDATE` transaction replacing the 8-attempt optimistic KV loop), `disconnect_session`, `recover_orphaned_session`, `purge_session`, `purge_non_will_session_state`, `load_session`, `list_sessions_by_broker`, `list_expired_sessions`.
  - **Subscriptions, cursors, filter floors, inflight, and QoS 2 inbound markers**: typed CRUD, `upsert_cursor_monotonic`, `insert_qos2_in`, `delete_qos2_in_if_epoch`.
  - **Wills**: `upsert_will`, `load_will`, `schedule_will`, `delete_will_if_epoch` (fenced deletion executed only after publish + retained succeed), `list_due_wills`.
  - **Retained**: `put_retained`, `delete_retained`, `get_retained`, `scan_retained_prefix`, `list_retained_topics`.
- Update `components/protocol-mqtt/src/{retained,will,sub_trie,server,lib}.rs` and `components/protocol-mqtt/src/session/{lifecycle,handlers}.rs` to use `MqttStateStore` and `BrokerMetadataStore` (`broker_sub_route`).

### 4. Update Tests & Docs, Then Verify
- Edit `tests/mqtt/helpers.rs`: remove `MemoryKvStore` and `start_with_kv`; all multi-broker tests share the same MySQL test database directly.
- Edit `tests/mqtt/review_regressions.rs`: remove `FaultyKvStore` and `MqttKeyspace`; preserve all regression coverage (`MQTT-002` stale incarnation, `MQTT-003` route checkpoint retry + `SubRouteSnapshot` recovery, `MQTT-005` auth rejection leaves no session row, `MQTT-008` large 50 KiB Will replaced cleanly, `MQTT-009` QoS 2 dedup marker failure retry via atomic failpoint on `MqttStateStore`, `MQTT-010` shared ATG stream cursor isolation).
- Update docs (`README.md`, `docs/design.md`, `docs/metadata.md`, `docs/plan/unified-broker-mqtt.md`) to remove TiKV / `KvStore` references and reflect unified MySQL / OceanBase metadata storage.
- Verify with:
  - `cargo fmt --all -- --check`
  - `cargo clippy --workspace --all-targets`
  - Workspace unit tests and the full `tests/mqtt` integration test suite against local MySQL (`CARGO_TARGET_DIR=/data/repo/lake-stream/target`).

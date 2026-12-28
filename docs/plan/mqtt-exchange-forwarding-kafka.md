# MQTT-to-Kafka Shared Stream & Exchange-Like Forwarding Design

## 1. Motivation & Unified Routing Model

In IoT and event-driven pipelines, applications need MQTT messages published by devices — across **QoS 0, QoS 1, and QoS 2** — to become **immediately visible (`< 1 ms`)** to Apache Kafka consumers without deploying external MQTT-to-Kafka connector clusters.

Building on the unified stateless broker architecture (`docs/plan/unified-broker-mqtt.md`), `lake-broker` supports two complementary MQTT-to-Kafka routing mechanisms within `components/broker-core`:

1. **1:1 Shared Stream Mapping (`is_default = 1`, Zero-Copy Shared Log)**:
   - Every Kafka topic `home.room.23` automatically owns a default binding `home/room/23 -> topic_id` (`kafka_topic_to_routing_filter`).
   - Both Kafka `Produce("home.room.23")` and MQTT `PUBLISH("home/room/23", QoS 0/1/2)` append directly to the **exact same underlying LakeStream partition stream(s)** (`t/{topic_id}/p/{p}`), bypassing `AdaptiveTrieGeneralization` (`ATG`) completely so data is stored once and immediately visible to both Kafka `Fetch` consumers and MQTT subscribers.
2. **Exchange-Like Multi-Filter Forwarding (`is_default = 0`, Topic-Exchange Fan-Out)**:
   - Operators can attach **one or multiple MQTT subscription filters** (`+` single-level and `#` multi-level wildcards, e.g., `home/+/temperature`, `home/+/humidity`, `garage/#`) to any Kafka topic (e.g., `iot.home.telemetry`, `num_partitions = 8`).
   - Whenever an MQTT client publishes a matching message — **regardless of whether the MQTT publish uses QoS 0, QoS 1, or QoS 2** — `PublishRouter` wraps the message into canonical `RecordBatch v2` (`offset_span = 1`), routes it to a partition of the target Kafka topic according to `mqtt.partition.key` (`topic`, `client_id`, or `round_robin`), deduplicates multiple matching filters per target Kafka topic, appends in parallel across all matched Kafka topics, and wakes both local and cross-broker long-polling Kafka `Fetch` consumers in `< 1 ms`.

### 1.1 Bidirectional Visibility Matrix

| Ingress Action | Target / Binding | Kafka Consumer Visibility | MQTT Subscriber Visibility |
|---|---|---|---|
| **Kafka `Produce("home.room.23")`** | Default `home/room/23` | Immediate (`< 50 µs` local / `< 1 ms` cross-broker) | Immediate (`< 1 ms` live exact, `+`/`#` wildcard, & `$share`; offline replay via LakeStream) |
| **MQTT `PUBLISH("home/room/23", QoS 0/1/2)`** | 1:1 Kafka topic `home.room.23` exists | Immediate (`< 1 ms` on shared `t/{topic_id}/p/{p}`) | Immediate (`< 1 ms` live + offline replay from `t/{topic_id}/p/{p}`; `0` ATG streams created) |
| **MQTT `PUBLISH("home/room-23/temp", QoS 0/1/2)`** | Kafka topic `iot.home` bound to `home/+/temp` | Immediate (`< 1 ms` on `iot.home` partition `murmur2(key) % P`) | Immediate (`< 1 ms` live + QoS 1/2 replay via canonical stream; `__ls_copy = 1` prevents duplicate MQTT delivery) |

### 1.2 End-to-End Data Flow

```mermaid
flowchart LR
    subgraph mqttIn [MQTT Ingress: Broker A]
        Pub["MQTT PUBLISH (QoS 0, 1, or 2)"]
        Q0Pipe["SessionActor (Pipelined QoS 0 Queue)"]
        Router["PublishRouter (Deduplicated Fan-Out)"]
    end

    subgraph storage [LakeStream Replicated Partition Streams]
        Shared["1:1 Shared Stream: home.room.23"]
        ExchA["Exchange Topic A: iot.home (home/#, 8 Partitions)"]
        ExchB["Exchange Topic B: iot.temp (+/+/temp, 4 Partitions)"]
    end

    subgraph kafkaOut [Kafka Egress: Broker A or Peer Broker B]
        Mesh["BrokerMesh (PartitionHwmAdvance)"]
        Watch["PartitionNotifier (watch channel)"]
        Fetch["Kafka Fetch (< 1 ms Wakeup)"]
    end

    Pub --> Q0Pipe
    Q0Pipe --> Router
    Router -->|"Parallel AppendBatch (Canonical)"| Shared
    Router -->|"Parallel AppendBatch (__ls_copy=1)"| ExchA
    Router -->|"Parallel AppendBatch (__ls_copy=1)"| ExchB
    Router --> Mesh
    Mesh --> Watch
    Watch --> Fetch
    Shared --> Fetch
    ExchA --> Fetch
    ExchB --> Fetch
```

---

## 2. Schema & Cluster-Synchronized `BindingStore` (`components/broker-core`)

### 2.1 In-Place MySQL Schema Updates (`V1__broker_initial_schema.sql`)

Following active-development conventions, we update [`components/broker-core/migrations/V1__broker_initial_schema.sql`](../../components/broker-core/migrations/V1__broker_initial_schema.sql) directly in place:

1. **`broker_topic.mqtt_partition_strategy`**:
   ```sql
   CREATE TABLE broker_topic (
       topic_id                BINARY(16) PRIMARY KEY,
       topic_name              VARCHAR(249) NOT NULL UNIQUE,
       num_partitions          INT NOT NULL,
       replication_factor      SMALLINT NOT NULL DEFAULT 2,
       storage_class           TINYINT UNSIGNED NOT NULL DEFAULT 0,
       timestamp_type          TINYINT UNSIGNED NOT NULL DEFAULT 1,
       retention_ms            BIGINT NOT NULL DEFAULT 604800000,
       max_message_bytes       INT NOT NULL DEFAULT 1048588,
       mqtt_partition_strategy TINYINT UNSIGNED NOT NULL DEFAULT 0, -- 0=Topic, 1=ClientId, 2=RoundRobin
       state                   TINYINT UNSIGNED NOT NULL DEFAULT 1,
       created_at              DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
       INDEX idx_topic_state (state)
   );
   ```
2. **`broker_binding.is_default`**:
   ```sql
   CREATE TABLE broker_binding (
       binding_id       BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
       topic_filter     VARCHAR(512) NOT NULL,
       destination_type TINYINT UNSIGNED NOT NULL DEFAULT 1,
       destination_id   BINARY(16) NOT NULL,
       is_default       TINYINT(1) NOT NULL DEFAULT 0,
       created_at       DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
       UNIQUE KEY uq_binding (topic_filter(255), destination_type, destination_id),
       INDEX idx_dest (destination_type, destination_id)
   );
   ```
   - `is_default = 1` marks the automatic 1:1 shared-stream binding (`kafka_topic_to_routing_filter(&topic.name)`) inserted during `TopicCatalog::create_topic`.
   - `is_default = 0` marks user-configured exchange bindings (`mqtt.bindings`), allowing operators to `SET`, `APPEND`, `SUBTRACT`, or `DELETE` exchange bindings without accidentally detaching the topic's own 1:1 routing address.

### 2.2 `BindingStore` CRUD, Validation, & Multi-Broker Cache Consistency

Extend [`components/broker-core/src/routing.rs`](../../components/broker-core/src/routing.rs) and [`components/broker-core/src/catalog.rs`](../../components/broker-core/src/catalog.rs):

- **Filter Validation Rules (`parse_exchange_filter`)**:
  - Every filter must pass `TopicFilter::parse(filter)` (non-empty, no NUL bytes, valid `+` / `#` placement, `[MQTT-4.7.2-1]` `$`-prefix isolation).
  - Shared subscription syntax (`$share/{group}/{filter}`) is explicitly rejected with `BrokerError::InvalidConfig` because a Kafka stream binding already acts as a single logical destination per topic.
- **Transactional Binding Operations on `BindingStore`**:
  - `list_topic_bindings(topic_id: Uuid) -> Result<Vec<Binding>, BrokerError>`
  - `set_exchange_bindings(topic_id: Uuid, filters: &[String])`: inside a MySQL transaction, deletes existing `is_default = 0` bindings for `topic_id` and inserts the new deduplicated filter set (`is_default = 0`), skipping any filter already equal to the topic's `is_default = 1` filter.
  - `append_exchange_bindings(topic_id: Uuid, filters: &[String])`: `INSERT IGNORE` for each validated filter.
  - `subtract_exchange_bindings(topic_id: Uuid, filters: &[String])`: deletes matching `is_default = 0` rows for `topic_id`.
  - `clear_exchange_bindings(topic_id: Uuid)`: deletes all `is_default = 0` rows for `topic_id`.
- **Automatic Cleanup on Topic Deletion**:
  - In `TopicCatalog::delete_topic_inner`, once backing LakeStream streams are deleted, remove `DELETE FROM broker_binding WHERE destination_type = 1 AND destination_id = ?` inside the same final MySQL cleanup transaction as `broker_partition` and `broker_topic`.
- **Cluster-Wide Cache Invalidation**:
  - Add a `2s` `CACHE_TTL` refresh timestamp to `BindingStore` (matching `TopicCatalog`) **and** broadcast `MeshMsg::BindingInvalidate` over `BrokerMesh` on every `create_topic`, `delete_topic`, binding mutation, or `mqtt.partition.key` change so all stateless `lake-broker` pods observe updated bindings within `< 1 ms`.

---

## 3. Data-Plane Forwarding, Partitioning, QoS 0 Pipelining & `< 1 ms` Wakeup

### 3.1 Partition Key & `RecordBatch v2` Envelope (`MqttPartitionStrategy`)

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(u8)]
pub enum MqttPartitionStrategy {
    /// Default: Record.key = concrete MQTT topic, partition = murmur2(topic) % P.
    #[default]
    Topic = 0,
    /// Record.key = publishing MQTT ClientID (fallback to topic), partition = murmur2(key) % P.
    ClientId = 1,
    /// Record.key = concrete MQTT topic, partition = atomic round_robin % P.
    RoundRobin = 2,
}
```

- **Why `Topic` (`0`) is the default**:
  - On wildcard exchange topics (e.g., `iot.home` with 8 partitions bound to `home/+/temp`), hashing the concrete publish topic (`"home/room-23/temp"`) distributes distinct rooms evenly across all 8 partitions while strictly preserving per-topic FIFO ordering (`[MQTT-4.6.0-6]`), and exposes the exact source MQTT topic in `Record.key` to every Kafka consumer!
- **When `ClientId` (`1`) or `RoundRobin` (`2`) is useful**:
  - `client_id` guarantees cross-topic causal ordering for all events emitted by the same IoT device (`ClientID`).
  - `round_robin` spreads load evenly across partitions even when all publishers write to a single hot MQTT topic (such as a multi-partition 1:1 topic `home.room.23`).
- **Headers**:
  - `Record.headers["__ls_topic"] = concrete_mqtt_topic` (always preserved even when `mqtt.partition.key = "client_id"` overwrites `Record.key`).
  - `Record.headers["__ls_mqtt"] = MqttRecordMeta::encode()` (preserves MQTT QoS, content-type, response-topic, correlation-data, expiry, and MQTT v5 User Properties).
  - `Record.headers["__ls_copy"] = b"1"` on secondary exchange-forwarded copies so MQTT wildcard `StreamTailer`s never double-deliver messages that already have a canonical stream home.

### 3.2 AMQP-Style Per-Topic Deduplication & Concurrent Fan-Out (`PublishRouter`)

Suppose Kafka topic `iot.home` (`topic_id = T1`) has bindings `["home/+/temp", "home/room-23/#"]`, and Kafka topic `iot.alerts` (`topic_id = T2`) has binding `["+/+/temp"]`. When an MQTT client publishes `home/room-23/temp`:

1. **Deduplication per `topic_id`**:
   - `BindingStore::match_stream_bindings("home/room-23/temp")` collapses multiple matching bindings targeting the same `topic_id` into a single entry `(topic_id, has_1to1_default)` (`has_1to1_default = any(b.is_default && b.filter == topic)`).
   - `iot.home` (`T1`) therefore receives **at most 1 record** (never 2!).
2. **Parallel Multi-Topic Appends**:
   - `PublishRouter::publish_mqtt` resolves the canonical stream (1:1 `exact_kafka_topic` if present; else `ATG` stream when `qos >= 1`) and dispatches `append_record_batches` across all matched Kafka topics (`T1`, `T2`, ...) **concurrently via `futures_util::future::join_all`** in a single LakeStream replication RTT.

### 3.3 Pipelined High-Throughput QoS 0 Forwarding (`protocol-mqtt`)

For MQTT **QoS 1** (`PUBACK`) and **QoS 2** (`PUBREC`), `SessionActor` awaits LakeStream quorum durability across all matched streams before acknowledging the client.

For MQTT **QoS 0** (`AtMostOnce`, which has no wire acknowledgement packet):
- Blocking `SessionActor`'s TCP read loop on a sequential network RTT per QoS 0 packet would cap single-connection ingest to `1 / RTT` (~2k msg/s).
- Instead, each `SessionActor` pushes QoS 0 publishes into a bounded per-session FIFO channel (`mqtt_qos0_max_in_flight = 1024` + broker-wide byte/count semaphore) drained asynchronously into `PublishRouter::publish_mqtt`.
- Concurrent QoS 0 forwards targeting the same partition automatically coalesce inside `StreamClient`'s zero-linger `AppendBatch` writer while preserving strict per-session arrival order and applying TCP socket backpressure if the bounded channel fills.

### 3.4 Sub-Millisecond Cross-Broker Kafka `Fetch` Wakeup & `$share` Completeness

1. **Cross-Broker `PartitionHwmAdvance` (`< 1 ms` `Fetch` Wakeup)**:
   - Previously, `PartitionLogManager::append_record_batches` only woke `PartitionNotifier` on the **local** `lake-broker` pod, leaving long-polling Kafka `Fetch` clients on other pods waiting up to `CROSS_BROKER_POLL_INTERVAL = 50ms` (`components/protocol-kafka/src/handlers/fetch.rs`).
   - We add `MeshMsg::PartitionHwmAdvance { stream_id: StreamId, new_hwm: u64 }` to `BrokerMesh`: whenever a Kafka topic partition stream advances its quorum `next_offset` (via either MQTT `PUBLISH` or Kafka `Produce`), `BrokerMesh` broadcasts `PartitionHwmAdvance` to live peers, which call `ctx.log_manager.notify_offset(stream_id, new_hwm)` — waking remote long-polling Kafka `Fetch` requests in **`< 1 ms`**.
2. **Kafka `Produce` -> MQTT `$share` Completeness**:
   - Extend `PublishRouter::on_kafka_produce` to also check `sub_router.match_shared_targets(&routing_topic)` so shared MQTT subscribers (`$share/{group}/{filter}`) receive Kafka `Produce` records immediately alongside standard/wildcard MQTT subscribers.

---

## 4. User-Facing Control Plane: Kafka Topic Configs & `lsctl` CLI

### 4.1 Kafka Admin Protocol (`CreateTopics`, `DescribeConfigs`, `AlterConfigs`, `IncrementalAlterConfigs`)

We expose exchange bindings through standard Apache Kafka topic configuration keys in [`components/protocol-kafka/src/dispatch.rs`](../../components/protocol-kafka/src/dispatch.rs) and [`components/protocol-kafka/src/handlers/admin.rs`](../../components/protocol-kafka/src/handlers/admin.rs), registering `(ApiKey::AlterConfigs, 0, 2)` and `(ApiKey::IncrementalAlterConfigs, 0, 1)` in `SUPPORTED_APIS`:

| Topic Config Key | Format / Allowed Values | Default | Mutable | Description |
|---|---|---|---|---|
| `mqtt.bindings` | Comma-separated MQTT filters (e.g. `"home/+/temp,garage/#"`) | `""` | Yes | Exchange-like MQTT subscription filters (`is_default = 0`) forwarded into this Kafka topic across QoS 0/1/2 |
| `mqtt.default.binding` | MQTT filter string (e.g. `"iot/home"`) | `kafka_topic_to_routing_filter(topic)` | No (Read-Only) | Automatic 1:1 shared-stream binding (`is_default = 1`), surfaced in `DescribeConfigs` and `lsctl binding list` |
| `mqtt.partition.key` | `"topic"` \| `"client_id"` \| `"round_robin"` | `"topic"` | Yes | Partition hash & `Record.key` policy for MQTT messages written into this topic |

- **`IncrementalAlterConfigs` (`ApiKey 44`, `v0..v1`) Semantics on `mqtt.bindings`**:
  - `OpType = 0 (SET)`: Replaces all `is_default = 0` bindings on the topic with the parsed filter list (`""` clears all exchange bindings).
  - `OpType = 1 (DELETE)`: Clears all `is_default = 0` exchange bindings on the topic (preserving the `is_default = 1` 1:1 shared-stream binding).
  - `OpType = 2 (APPEND)`: Appends one or more comma-separated filters idempotently (`INSERT IGNORE`).
  - `OpType = 3 (SUBTRACT)`: Removes the specified filter(s) from the topic's `is_default = 0` bindings.
  - Honors `validate_only = true` across `CreateTopics`, `AlterConfigs`, and `IncrementalAlterConfigs`, returning `INVALID_CONFIG (40)` on malformed filters or `$share/...` strings without mutating MySQL.

This makes standard Kafka CLI tools work out of the box:
```bash
# Create a 4-partition Kafka topic bound to two MQTT wildcard filters:
kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --create \
  --topic iot.home --partitions 4 \
  --config mqtt.bindings="home/+/temperature,home/+/humidity" \
  --config mqtt.partition.key=topic

# Dynamically append another MQTT wildcard subscription to the Kafka topic:
kafka-configs.sh --bootstrap-server 127.0.0.1:9092 \
  --entity-type topics --entity-name iot.home \
  --alter --add-config mqtt.bindings="[garage/#]"
```

### 4.2 `lsctl binding` Admin CLI (`src/bin/lsctl/commands.rs` & `KafkaAdminClient`)

[`src/bin/lsctl/commands.rs`](../../src/bin/lsctl/commands.rs) exposes `--broker-addr` (`env = "LS_BROKER_ADDR"`, default `"127.0.0.1:9092"`, comma-separated failover) and `lsctl binding` (visible alias `bind`), powered by the reusable `KafkaAdminClient` in [`components/protocol-kafka/src/admin_client.rs`](../../components/protocol-kafka/src/admin_client.rs) speaking standard Kafka `DescribeConfigs` + `IncrementalAlterConfigs` frames over TCP directly to `lake-broker` (zero MySQL credentials required on operator machines):

```bash
# Inspect default 1:1 binding, exchange bindings, and mqtt.partition.key (table or -o json)
lsctl --broker-addr 127.0.0.1:9092 binding list iot.home

# Add one or more MQTT filters to a Kafka topic (and optionally set partition key policy)
lsctl binding add iot.home "home/+/temperature" "garage/#" --partition-key client_id

# Remove specific MQTT filter(s) from a Kafka topic
lsctl binding remove iot.home "garage/#"

# Atomically replace or clear all exchange bindings on a Kafka topic
lsctl binding set iot.home "home/#"
lsctl binding set iot.home --clear
```

---

## 5. Implementation Milestones & Verification Matrix

### 5.1 Implementation Milestones

1. **Milestone 1 — Branch Alignment & In-Place Schema**:
   - Fast-forward `feat/exchange` onto `feat/mqtt` (`ac227dd`) and update `V1__broker_initial_schema.sql` (`mqtt_partition_strategy` on `broker_topic`, `is_default` on `broker_binding`).
2. **Milestone 2 — `broker-core` Synchronized Bindings, Parallel Fan-Out & `< 1 ms` Wakeup**:
   - Implement `MqttPartitionStrategy`, `BindingStore` exchange CRUD + `2s` TTL + `MeshMsg::BindingInvalidate` sync, topic-delete binding cleanup, per-`topic_id` deduplicated parallel fan-out in `PublishRouter`, `MeshMsg::PartitionHwmAdvance` cross-broker `Fetch` wakeup, and `$share` dispatch in `PublishRouter::on_kafka_produce`.
3. **Milestone 3 — Pipelined QoS 0 Forwarding (`protocol-mqtt`)**:
   - Add bounded per-session FIFO QoS 0 publish queue + broker-wide semaphore in `components/protocol-mqtt/src/session.rs` and `session/handlers.rs`.
4. **Milestone 4 — Kafka Admin Configs & `lsctl binding` CLI**:
   - Wire `mqtt.bindings` and `mqtt.partition.key` into `CreateTopics`, `DescribeConfigs`, `AlterConfigs` (`v0..v2`), and `IncrementalAlterConfigs` (`v0..v1`) in `components/protocol-kafka`, and add `lsctl binding {list,add,remove,set}` in `src/bin/lsctl/commands.rs`.
5. **Milestone 5 — Multi-Broker Verification Suite**:
   - Add unit tests and end-to-end multi-broker integration tests (`tests/mqtt/exchange_forwarding.rs`).

### 5.2 Verification Matrix

- **1:1 Shared Stream Immediate Visibility (`QoS 0`, `1`, `2`)**:
  - Create Kafka topic `home.room.23` on Broker 1; start long-polling Kafka `Fetch(max_wait_ms = 5000)` on Broker 2; publish `QoS 0`, `QoS 1`, and `QoS 2` messages to `home/room/23` on Broker 1 -> verify sub-15ms cross-broker `Fetch` wakeup, intact payloads/headers, and `0` `ATG` streams created.
- **Exchange Multi-Filter Forwarding & Per-Topic Deduplication**:
  - Create `iot.home` (`4` partitions) with `mqtt.bindings="home/+/temp,home/room-23/#"` via `CreateTopics`; publish `QoS 0`, `QoS 1`, and `QoS 2` to `home/room-23/temp` (matching *both* filters on `iot.home`) -> verify `iot.home` receives **exactly 1 record per publish** (no duplicate), with `Record.key == b"home/room-23/temp"`.
- **Multi-Topic Parallel Fan-Out & Partition Key Strategies**:
  - Bind a second Kafka topic `iot.building` (`mqtt.bindings="home/#"`, `mqtt.partition.key="client_id"`) -> verify a single MQTT publish lands in both `iot.home` (keyed by topic) and `iot.building` (keyed by `ClientID`), plus `round_robin` spreads single-topic publishes across all `4` partitions.
- **Dynamic `IncrementalAlterConfigs`, `lsctl binding`, & Delete Cleanup**:
  - Exercise `lsctl binding add/list/remove/set` against live `lake-broker` TCP port, verify cross-broker `BindingInvalidate` propagation (`< 50 ms`), verify removed filters immediately stop forwarding, and verify `DeleteTopics` cleans up all `broker_binding` rows.

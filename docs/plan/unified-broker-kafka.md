# Unified Multi-Protocol Stream Platform on LakeStream: Kafka Protocol Architecture

## 1. Architecture & Multi-Protocol Vision

We provide a **stateless Unified Broker tier (`lake-broker`)** on top of LakeStream's `StreamManager` (control plane) and `ExtentNode` + S3 (replicated hot RAM + cold object storage data plane), implementing **Apache Kafka (`:9092`)** and **MQTT 3.1.1 / 5.0 (`:1883`)** symmetrically over a shared `Arc<BrokerContext>` (with [FlowMQ documentation](https://docs.flowmq.io/) and systems like RobustMQ serving as external reference points for disaggregated cross-protocol routing).

- **Protocol-Agnostic Core (`components/broker-core`)**: Owns the unified domain model shared across `protocol-kafka` and `protocol-mqtt` (with extensibility for future AMQP 0-9-1 / Core NATS adapters):
  - **Topics, Topic Filters & Bindings**: Producers publish to hierarchical topics; `BindingStore` rules (`/` levels with `+` and `#` wildcards, `$`-prefix isolated per `[MQTT-4.7.2-1]`) route messages to Kafka `Stream` partitions. Creating a Kafka topic `orders.created` provisions `N` LakeStream streams (`t/{topic_id}/p/{partition}`) and auto-creates a default 1:1 binding (`is_default = 1`, `orders/created -> topic_id`) so MQTT and Kafka share the exact same underlying stream. Operators can additionally attach exchange-like wildcard filters (`is_default = 0`) via `mqtt.bindings` and configure `mqtt.partition.key` (`topic` / `client_id` / `round_robin`) — see [`mqtt-exchange-forwarding-kafka.md`](mqtt-exchange-forwarding-kafka.md).
  - **Canonical Partition Entry Format (`RecordBatch v2`)**: Every entry stored in a stream partition's LakeStream arena (`[payload_len:4][timestamp_ms:8][offset_span:4][payload]`, see [`record-batch.md`](record-batch.md)) uses Kafka `RecordBatch` magic v2 as the canonical framing:
    - **Kafka `Produce`**: Validates the 61-byte `RecordBatch v2` header, producer sequence/epoch metadata, and hardware-accelerated `CRC32C` (`bytes[21..]`) **without decompressing records**, extracts `offset_span = lastOffsetDelta + 1` and `maxTimestamp`, and appends raw bytes zero-copy to LakeStream.
    - **Kafka `Fetch`**: Reads floor-aligned entries via LakeStream's 4 KiB `SparseExtentIndex` and patches `baseOffset` (`bytes[0..8]`) and `partitionLeaderEpoch` (`bytes[12..16]`) **outside** the CRC32C region (zero decompression, zero CRC recomputation on `CreateTime` topics; header-only timestamp + hardware `CRC32C` update on `LogAppendTime` topics).
    - **MQTT Interoperability**: MQTT publishers encode messages into single-record uncompressed `RecordBatch v2` (`offset_span = 1`) carrying `MqttRecordMeta` in `__ls_mqtt` and `__ls_topic`, while Kafka `Produce` records trigger zero-overhead MQTT fan-out via `PublishRouter::on_kafka_produce` when online/shared MQTT subscribers exist (`~30 ns` fast short-circuit when none exist).
- **Stateless Compute with Rendezvous Soft-Affinity & `BrokerMesh`**:
  - Any `lake-broker` instance can serve any partition or request via `ClusterClient` (zero local disk state).
  - Live `lake-broker` nodes heartbeat into MySQL (`broker_node`). `Metadata` and `FindCoordinator` compute deterministic rendezvous hashes over live brokers with a Kafka listener (`kafka_port != 0`) to advertise a preferred `leader_id` per `(topic_id, partition)` and `coordinator_id` per `group_id` (plus VIP/NLB advertised-listener mode with automatic coordinator RPC forwarding in `components/protocol-kafka/src/forward.rs`).
  - Soft-affinity concentrates traffic for a given partition/group onto one stateless broker pod in steady state, while `BrokerMesh` (`MeshMsg::PartitionHwmAdvance`) wakes remote long-polling `Fetch` consumers across pods in **`< 1 ms`** when writes arrive on another broker.

```mermaid
flowchart TB
    subgraph clients [Protocol Clients]
        KafkaCli["Kafka Clients (Java 3.7/4.x, librdkafka, confluent-kafka, lsctl)"]
        MqttCli["MQTT 3.1.1 / 5.0 Clients (rumqttc, IoT devices)"]
    end

    subgraph brokerTier [Stateless Unified Broker Cluster: lake-broker]
        ProtoKafka["protocol-kafka (TCP :9092, 20 Kafka APIs + VIP Forwarder)"]
        ProtoMqtt["protocol-mqtt (TCP :1883, MQTT 3.1.1 / 5.0)"]
        subgraph coreEngine [broker-core: Shared Arc BrokerContext]
            Router["TopicCatalog + BindingStore + PublishRouter"]
            Coord["Consumer Group Coordinator + ProducerIdAllocator"]
            PartMgr["PartitionLogManager (Extent Cache + PartitionNotifier)"]
            Mesh["BrokerMesh (:9093, PartitionHwmAdvance + SubRouter)"]
        end
    end

    subgraph lsTier [LakeStream Storage & Control Plane]
        SM["StreamManager (Seal-and-New + Metadata)"]
        EN["ExtentNodes (Replicated RAM Arena + 4 KiB Dual Index + Native ProducerStateTable)"]
        MySQL["MySQL (stream_* + broker_* Schemas)"]
        S3["S3 Compatible Object Storage (v4 SST)"]
    end

    KafkaCli --> ProtoKafka
    MqttCli --> ProtoMqtt
    ProtoKafka --> Router
    ProtoKafka --> Coord
    ProtoKafka --> PartMgr
    ProtoMqtt --> Router
    Router --> PartMgr
    Router --> Mesh
    Mesh --> PartMgr
    Coord --> MySQL
    Router --> MySQL
    PartMgr -->|"Hot Append / Read (0 MySQL on cache hit)"| EN
    PartMgr -->|"Create / Delete / Cache-Miss Seek"| SM
    SM --> MySQL
    EN --> S3
```

---

## 2. Key Findings from Codebase Investigation & Required LakeStream Hooks

Investigating [`components/client/src/lib.rs`](../../components/client/src/lib.rs), [`components/extent-node/src/store/read.rs`](../../components/extent-node/src/store/read.rs), [`components/extent-node/src/stream.rs`](../../components/extent-node/src/stream.rs), and [`components/stream-manager/src/store.rs`](../../components/stream-manager/src/store.rs) surfaced three surgical LakeStream enhancements needed for strict Kafka semantics and high throughput:

1. **Quorum-Bounded Reads & Inline `high_watermark` (`RF >= 2` Consistency)**:
   - Currently, `ExtentNodeStore::handle_query_offset` ([`components/extent-node/src/store/read.rs`](../../components/extent-node/src/store/read.rs)) returns `stream.max_offset()` (local arena write frontier), and `handle_read` on an Active extent with `max_offset == 0` reads up to `extent.next_offset()`, which can momentarily expose un-quorumed appends before Secondary watermark ACKs arrive.
   - Meanwhile, `Stream::lookup_timestamp_primary` ([`components/extent-node/src/stream.rs`](../../components/extent-node/src/stream.rs)) already computes exact `quorum_end` via `AckQueue::committed_end_offset(epoch)`.
   - **Action**: Extract `Stream::quorum_committed_offset(epoch, standalone) -> Offset`, clamp Active Primary `handle_read` (`max_offset == 0`) and `handle_query_offset` to `quorum_end`, and add `high_watermark: uint64 = 0` to `ReadResp` in [`components/rpc/flatbuffers/protocol.fbs`](../../components/rpc/flatbuffers/protocol.fbs) so every `Fetch` obtains the partition's authoritative quorum High Watermark in **1 RTT**.
2. **Eliminating Per-Fetch `sm.seek` Amplification**:
   - `ClusterClient::read_bytes` ([`components/client/src/lib.rs`](../../components/client/src/lib.rs)) calls `sm.seek(stream_id, offset)` (hitting StreamManager + MySQL) on every call.
   - **Action**: Expose low-level extent-targeted read/seek/offset methods on `ClusterClient` (`read_extent_bounded`, `seek_extent`, `describe_stream`, `query_primary_offset`, `delete_stream`) and maintain a lock-free `PartitionExtentCache` (`papaya::HashMap<StreamId, CachedPartitionLog>`) in `broker-core`. Hot-tail `Fetch` and cached historical/S3 `Fetch` execute with **0 StreamManager / MySQL calls**, refreshing from `sm.seek` only on cache miss, extent rollover, or epoch change.
3. **Stream Deletion (`Opcode::DeleteStream = 0x3E`)**:
   - `MetadataStore::delete_stream` already exists in [`components/stream-manager/src/metadata.rs`](../../components/stream-manager/src/metadata.rs) for rollback cleanup, but no wire RPC exists for `DeleteTopics`.
   - **Action**: Add `Opcode::DeleteStream = 0x3E` in [`components/common/src/types.rs`](../../components/common/src/types.rs) and [`components/rpc/flatbuffers/protocol.fbs`](../../components/rpc/flatbuffers/protocol.fbs). `StreamManager` fences active replicas, deletes `extent`/`stream_replica`/`stream_sequence`/`stream` rows, and schedules best-effort S3 object deletion + replica memory eviction.

---

## 3. Workspace Layout & New Crates

Extend [`Cargo.toml`](../../Cargo.toml) with two library crates, one binary, configuration, and workspace dependencies (`kafka-protocol = { version = "0.18", features = ["server", "messages_enums", "gzip", "snappy", "lz4", "zstd"] }`, `crc32c = "0.6"`, `uuid = { version = "1", features = ["v4"] }`):

- **`components/broker-core/`** — Protocol-agnostic unified broker engine:
  - `migrations/V1__broker_initial_schema.sql`: Runs via `refinery` using custom migration table `broker_schema_history` and advisory lock `GET_LOCK('lake_broker_migrate', 30)` so it cleanly coexists with `StreamManager` in the same MySQL database:
    - `broker_node` (`broker_id`, `host`, `kafka_port`, `mqtt_port`, `mesh_port`, `rack`, `incarnation_id`, `last_heartbeat`, `state`)
    - `broker_topic` (`topic_id` BINARY(16), `topic_name` VARCHAR(249) UNIQUE, `num_partitions`, `replication_factor`, `storage_class`, `timestamp_type`, `retention_ms`, `max_message_bytes`, `mqtt_partition_strategy`, `state`, `created_at`)
    - `broker_partition` (`topic_id`, `partition_idx`, `stream_id` INT UNSIGNED UNIQUE)
    - `broker_binding` (`binding_id`, `topic_filter`, `destination_type`, `destination_id`, `is_default`)
    - `broker_producer_id_block` (`id`, `next_producer_id`) — 1,000-ID monotonic block allocation for idempotent producers (see [`kafka-idempotent-producer.md`](kafka-idempotent-producer.md))
    - `broker_consumer_group`, `broker_group_member`, `broker_committed_offset`
    - `broker_atg_node`, `broker_atg_branch`, `broker_atg_stream` (for MQTT `AdaptiveTrieGeneralization`)
  - `src/cluster/`: `BrokerRegistry` registers `broker_id` (configured or auto-allocated), heartbeats to MySQL and refreshes membership for all protocols. `KafkaBrokers` restricts discovery, controller selection and rendezvous affinity to Kafka endpoints, including when forwarding through a VIP.
  - `src/catalog.rs` & `src/routing.rs`: `TopicCatalog` (create/delete/describe/alter topics & configs, cached `topic_name <-> topic_id` + partition `StreamId` map), `ProducerIdAllocator`, and `$`-isolated hierarchical `TopicFilter` (`+` / `#` wildcard matcher) + `BindingStore` (`2s` TTL + `MeshMsg::BindingInvalidate`).
  - `src/storage.rs` & `src/record_batch.rs`: `PartitionLogManager` (`PartitionExtentCache`, `PartitionNotifier` `tokio::sync::watch` for instant local + `< 1 ms` cross-broker `PartitionHwmAdvance` long-poll wakeup, `append_record_batches` with an optional enqueue gate, `fetch_partition`, `lookup_offset`), plus zero-copy `RecordBatch v2` header validation, `Fetch` header patching, `peek_canonical_topic`, and `CanonicalMessage` conversion.
  - `src/coordinator.rs`: `GroupCoordinator` — in-memory Classic Consumer Group state machine (`Empty`, `PreparingRebalance`, `CompletingRebalance`, `Stable`, `Dead`) with async `JoinGroup`/`SyncGroup` barrier channels, session/rebalance timeout sweeper, MySQL durable commits, and `NotCoordinator` handoff / VIP forwarding when rendezvous ownership changes.
  - `src/config.rs`, `src/errors.rs`, `src/metrics.rs`: `BrokerConfig` (redacting `mysql_password` & TiKV TLS credentials in `Debug` per [`AGENTS.md`](../../AGENTS.md) and [`components/common/src/config.rs`](../../components/common/src/config.rs)), `snafu-virtstack` `BrokerError`, and Prometheus `/metrics` + `/healthz` + `/readyz`.

- **`components/protocol-kafka/`** — Stateless Kafka wire protocol server (symmetric listener over shared `Arc<BrokerContext>`):
  - `src/server.rs`, `src/codec.rs`, `src/forward.rs`, `src/admin_client.rs`: Tokio `TcpListener` (`TCP_NODELAY`, `max_request_size = 100 MiB`), bounded per-connection `FuturesOrdered` pipeline (`max_in_flight = 32`) with `ProduceEnqueueGate` ensuring FIFO socket response order and FIFO idempotent produce enqueue ordering without sacrificing 1-RTT pipelining, VIP coordinator RPC forwarding (`forward.rs`), and a reusable `KafkaAdminClient` (`admin_client.rs`, powering `lsctl binding`).
  - `src/dispatch.rs`: Header version negotiation (`ApiKey::request_header_version` / `response_header_version`, plus KIP-511 `ApiVersions` v0 downgrade fallback on unsupported version) advertising all **20 implemented Kafka APIs**:
  - `src/handlers/`:
    - **Bootstrap & Metadata**: `ApiVersions` (`v0..v4`), `Metadata` (`v0..v12`, with optional `auto_create_topics_enable` and VIP/NLB advertised-listener mode).
    - **Admin**: `CreateTopics` (`v2..v7`, including `validate_only`, `message.timestamp.type`, `retention.ms`, `mqtt.bindings`, `mqtt.partition.key`, rejecting `cleanup.policy=compact`), `DeleteTopics` (`v1..v6`, cleaning up LakeStream streams and `broker_binding` rows), `DescribeConfigs` (`v1..v4` for Topic & Broker resources, exposing `mqtt.bindings`, read-only `mqtt.default.binding`, and `mqtt.partition.key`), `AlterConfigs` (`v0..v2`), and `IncrementalAlterConfigs` (`v0..v1`, supporting `SET`/`DELETE`/`APPEND`/`SUBTRACT` + `validate_only`).
    - **Data Plane & Idempotence**:
      - `InitProducerId` (`v0..v5`): Allocates globally monotonic `producer_id`s from `ProducerIdAllocator` (`broker_producer_id_block`) and supports KIP-360 epoch bumping for out-of-the-box Kafka 3.0+/4.x idempotent producers (see [`kafka-idempotent-producer.md`](kafka-idempotent-producer.md)).
      - `Produce` (`v3..v12`): Concurrent per-partition `append_record_batches` backed by native Primary `ExtentNode` 5-batch sequence/epoch deduplication (`ProducerStateTable`), supporting `acks = 0` and quorum-durable `acks = 1 / -1`, returning `base_offset`, `log_append_time_ms` (see [`timestamp-type.md`](timestamp-type.md)), and `log_start_offset`; broadcasts `PartitionHwmAdvance` to peer brokers and notifies MQTT subscribers via `PublishRouter::on_kafka_produce`.
      - `Fetch` (`v4..v13`): `max_wait_ms` + `min_bytes` long-polling via `PartitionNotifier` (`< 50 µs` local / `< 1 ms` cross-broker wakeup via `BrokerMesh::PartitionHwmAdvance`), KIP-74 round-robin partition rotation under response `max_bytes` and `partition_max_bytes`, `OFFSET_OUT_OF_RANGE` mapping below `trim_offset` or above `high_watermark`, and zero-decompression `RecordBatch v2` patching.
      - `ListOffsets` (`v1..v9`): `EARLIEST (-2)` -> `trim_offset`, `LATEST (-1)` -> Primary quorum HWM, and `>= 0` -> `ClusterClient::lookup_timestamp` (`(-1, -1)` when `matched_timestamp_ms.is_none()`, see [`stream-timestamp.md`](stream-timestamp.md)).
    - **Consumer Groups**: `FindCoordinator` (`v0..v4`), `JoinGroup` (`v0..v9`, supporting eager & cooperative client assignors, KIP-394 `MEMBER_ID_REQUIRED`, and static `group_instance_id`), `SyncGroup` (`v0..v5`), `Heartbeat` (`v0..v4`), `LeaveGroup` (`v0..v5`), `OffsetCommit` (`v2..v9`), `OffsetFetch` (`v1..v9`), `DescribeGroups` (`v0..v5`), and `ListGroups` (`v0..v5`).
    - **Current Non-Goals**: Multi-partition Kafka transactions (`AddPartitionsToTxn` / `EndTxn`), `SASL` / TLS auth, and log compaction (`cleanup.policy=compact`).

- **Binary, Config & Deployment**:
  - `src/bin/lake-broker.rs`: Bootstrap CLI (`--config`), jemalloc allocator, `telemetry::init_telemetry`, symmetric `BrokerContext::start` shared by `KafkaServer` (`:9092`) and `MqttServer` (`:1883`), plus graceful `SIGINT`/`SIGTERM` drain (deregister `broker_node`, flush coordinator state, drain in-flight requests).
  - `src/bin/lsctl/commands.rs`: Includes `lsctl binding {list,add,remove,set}` using `KafkaAdminClient` over Kafka TCP (`--broker-addr`).
  - `conf/lake-broker.toml`, [`deploy/Dockerfile`](../../deploy/Dockerfile), and [`deploy/helm/lake-stream/`](../../deploy/helm/lake-stream/values.yaml) (optional `broker` Deployment + Service on ports `9092`/`1883`/`9093`/`9812`, injecting secrets exclusively via env/Secret references per [`AGENTS.md`](../../AGENTS.md)).

```mermaid
sequenceDiagram
    participant P as Kafka Producer
    participant B as lake-broker (Stateless)
    participant EN as Primary ExtentNode
    participant C as Kafka Consumer

    C->>B: FetchRequest(tp, offset=100, min_bytes=1, max_wait=500ms)
    B->>EN: Read(stream_id, extent_id, offset=100) [0 SM/MySQL]
    EN-->>B: ReadResp(entries=0, high_watermark=100)
    Note over B: Await PartitionNotifier watch channel (up to 500ms)
    P->>B: ProduceRequest(tp, RecordBatch v2, span=5)
    Note over B: Validate header + CRC32C (no decompress)
    B->>EN: AppendBatch(16B header + raw RecordBatch)
    EN-->>B: AppendBatchAck(base_offset=100, ts) [Quorum ACKed]
    B-->>P: ProduceResponse(base_offset=100)
    Note over B: PartitionNotifier wakes waiting Fetch (<50us)
    B->>EN: Read(stream_id, extent_id, offset=100)
    EN-->>B: ReadResp(entry[100..105], high_watermark=105) [Zero-copy writev]
    Note over B: Patch baseOffset=100 & leaderEpoch (0 CRC recompute on CreateTime)
    B-->>C: FetchResponse(RecordBatch[100..105], high_watermark=105)
```

---

## 4. Implementation Milestones

1. **LakeStream Storage Hooks**:
   - Add quorum-bounded `Read` / `QueryOffset` + `ReadResp.high_watermark`, `Opcode::DeleteStream (0x3E)` in `rpc` / `extent-node` / `stream-manager`, and direct extent/offset methods on `ClusterClient`.
2. **`broker-core` Metadata & Cluster Membership**:
   - Scaffold `components/broker-core` with MySQL schema & isolated `refinery` migrations (`broker_schema_history`), `BrokerConfig`, `snafu-virtstack` errors, and `BrokerRegistry` node heartbeats + rendezvous soft-affinity.
3. **`broker-core` Data Plane & Routing**:
   - Implement `TopicCatalog`, hierarchical `TopicFilter` / `BindingStore`, `RecordBatch v2` zero-copy validator/patcher/canonical codec, `PartitionExtentCache`, and `PartitionNotifier`.
4. **`broker-core` Consumer Group Coordinator**:
   - Implement Classic `GroupCoordinator` state machine (`JoinGroup` / `SyncGroup` / `Heartbeat` / `LeaveGroup`, session & rebalance timeouts, `OffsetCommit` / `OffsetFetch`) backed by MySQL.
5. **`protocol-kafka` Core Streaming & Admin**:
   - Implement `components/protocol-kafka` TCP server (FIFO pipelined `FuturesOrdered` framing, KIP-511 `ApiVersions` negotiation) and `Metadata`, Topic Admin (`CreateTopics`, `DeleteTopics`, `DescribeConfigs`), `Produce`, `Fetch`, and `ListOffsets` handlers.
6. **`protocol-kafka` Consumer Group Handlers**:
   - Wire `FindCoordinator`, `JoinGroup`, `SyncGroup`, `Heartbeat`, `LeaveGroup`, `OffsetCommit`, `OffsetFetch`, `DescribeGroups`, and `ListGroups`.
7. **Binary, Packaging & End-to-End Verification**:
   - Add `src/bin/lake-broker.rs`, `conf/lake-broker.toml`, Prometheus/health endpoints, Dockerfile/Helm updates, and end-to-end multi-broker Kafka integration tests.

---

## 5. Verification & Testing Strategy

- **Unit Tests**:
  - `broker-core`: `RecordBatch v2` header validation, `CreateTime` vs `LogAppendTime` byte patching + CRC32C verification, `CanonicalMessage <-> RecordBatch v2` round-trip, hierarchical `+`/`#` topic filter matching, `PartitionExtentCache` rollover/invalidation, and `GroupCoordinator` state transitions (rebalance, member timeout, KIP-394 join, generation fencing).
  - `protocol-kafka`: Frame codec, header version negotiation (including KIP-511 `ApiVersions` v4->v0 downgrade), per-API request/response encoding across min/max versions, and typed external error diagnostics (mapping `BrokerError::RecordListTooLarge` / `StorageError::PayloadTooLarge` → `RECORD_LIST_TOO_LARGE (18)`, `ReplicationTimeout` / `ResourceExhausted` → retriable `REQUEST_TIMED_OUT (7)`, `EpochSealed` / `SealRequired` / `NodeShuttingDown` → retriable `NOT_LEADER_OR_FOLLOWER (6)`, `InvalidRequest` → `INVALID_REQUEST (42)`, populated `error_message` on `Produce`/AuthN/AuthZ denials, and `ERR_NOT_COORDINATOR (16)` on evicted consumer-group waiters).
- **Integration & Real-Client Compatibility Tests (`tests/kafka/`, run via `cargo test --test kafka`)**:
  - Spins up in-process `StreamManager` + 2 `ExtentNode`s (`RF=2`) + 2 stateless `lake-broker` instances against test MySQL (reusing [`tests/support/mod.rs`](../../tests/support/mod.rs) patterns).
  - Verifies `CreateTopics`, `DescribeConfigs`, `AlterConfigs`, `IncrementalAlterConfigs`, `DeleteTopics` (including immediate same-name topic recreate & `broker_binding` cleanup), `InitProducerId` + idempotent `Produce` (duplicate retry, out-of-order rejection, epoch bump, `Seal-and-New` state handoff), `Produce` (uncompressed, `lz4`, `zstd`, `gzip`, `snappy` batches), `Fetch` (hot RAM, long-poll `max_wait_ms` wakeup, `< 1 ms` cross-broker wakeup, KIP-74 multi-partition fairness, S3 cold-read fallback after extent flush/eviction), and `ListOffsets` (`EARLIEST`, `LATEST` quorum HWM isolation, `CreateTime` & `LogAppendTime` `offsetsForTimes`).
  - Verified end-to-end with unmodified stock Apache Kafka Java SDK (`3.7.1`, `4.3.1`, `4.4.0` with default `enable.idempotence=true`) and `confluent-kafka` (`AdminClient`, `KafkaProducer`, `KafkaConsumer`, VIP coordinator forwarding, multi-consumer rebalance, and seamless failover when stopping a `lake-broker` node), plus `benches/kafka_cluster.rs` performance benchmarks.

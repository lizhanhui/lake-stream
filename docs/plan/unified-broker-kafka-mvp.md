# Unified Multi-Protocol Stream Platform on LakeStream: Kafka MVP Plan

## 1. Architecture & Multi-Protocol Vision

We introduce a **stateless Unified Broker tier (`lake-broker`)** on top of LakeStream's existing `StreamManager` (control plane) and `ExtentNode` + S3 (replicated hot RAM + cold object storage data plane), following the disaggregated unified multi-protocol streaming pattern (with [FlowMQ documentation](https://docs.flowmq.io/) and systems like RobustMQ serving only as external reference points for cross-protocol routing semantics).

- **Protocol-Agnostic Core (`components/broker-core`)**: Owns the unified domain model shared across Kafka (MVP) and future MQTT, AMQP 0-9-1, and Core NATS adapters:
  - **Topics, Topic Filters & Bindings**: Producers publish to hierarchical topics; `Binding` rules (`/` levels with `+` and `#` wildcards) route messages to destinations (`Stream`, and later `Queue` / `Subscription`). Creating a Kafka topic `orders.created` provisions `N` LakeStream streams (`s/{topic_uuid}/{partition}`) and auto-creates a default binding so future MQTT/AMQP/NATS messages routed to `orders/created` or `orders.created` land in the exact same partitioned stream.
  - **Canonical Partition Entry Format (`RecordBatch v2`)**: Every entry stored in a stream partition's LakeStream arena (`[payload_len:4][timestamp_ms:8][offset_span:4][payload]`, see [`record-batch.md`](record-batch.md)) uses Kafka `RecordBatch` magic v2 as the canonical framing:
    - **Kafka `Produce`**: Validates the 61-byte `RecordBatch v2` header and `CRC32C` (`bytes[21..]`) **without decompressing records**, extracts `offset_span = lastOffsetDelta + 1` and `maxTimestamp`, and appends raw bytes zero-copy to LakeStream.
    - **Kafka `Fetch`**: Reads floor-aligned entries via LakeStream's 4 KiB `SparseExtentIndex` and patches `baseOffset` (`bytes[0..8]`) and `partitionLeaderEpoch` (`bytes[12..16]`) **outside** the CRC32C region (zero decompression, zero CRC recomputation on `CreateTime` topics; header-only timestamp + hardware `CRC32C` update on `LogAppendTime` topics).
    - **Future MQTT / AMQP / NATS Interoperability**: Non-Kafka publishers wrap messages into single-record uncompressed `RecordBatch v2` (`offset_span = 1`), and non-Kafka stream consumers decode batches via `RecordBatchDecoder`, preserving zero-bridge cross-protocol messaging without changing LakeStream's storage format.
- **Stateless Compute with Rendezvous Soft-Affinity**:
  - Any `lake-broker` instance can serve any partition or request via `ClusterClient` (zero local disk state).
  - Live `lake-broker` nodes heartbeat into MySQL (`broker_node`). `Metadata` and `FindCoordinator` compute deterministic rendezvous hashes over live brokers to advertise a preferred `leader_id` per `(topic_id, partition)` and `coordinator_id` per `group_id`.
  - Soft-affinity concentrates traffic for a given partition/group onto one stateless broker pod in steady state — enabling **sub-millisecond in-memory `Fetch` long-poll wakeups**, warm `ExtentInfo` caches, and fast **in-memory Classic Consumer Group rebalancing** backed by MySQL persistence for instant failover.

```mermaid
flowchart TB
    subgraph clients [Protocol Clients]
        KafkaCli["Kafka Clients (rdkafka, Java, Go, Python)"]
        FutureCli["Future Clients (MQTT, AMQP 0-9-1, NATS)"]
    end

    subgraph brokerTier [Stateless Unified Broker Cluster]
        ProtoKafka["protocol-kafka (TCP Framing + 14 Kafka APIs)"]
        ProtoFuture["Future Protocol Adapters"]
        subgraph coreEngine [broker-core]
            Router["Topic Catalog + Filter Bindings"]
            Coord["Consumer Group Coordinator"]
            PartMgr["PartitionLogManager (Extent Cache + Long-Poll Notifier)"]
        end
    end

    subgraph lsTier [LakeStream Storage & Control Plane]
        SM["StreamManager (Seal-and-New + Metadata)"]
        EN["ExtentNodes (Replicated RAM Arena + 4 KiB Dual Index)"]
        MySQL["MySQL (stream_* + broker_* Schemas)"]
        S3["S3 Compatible Object Storage (v4 SST)"]
    end

    KafkaCli --> ProtoKafka
    FutureCli -.-> ProtoFuture
    ProtoKafka --> Router
    ProtoKafka --> Coord
    ProtoKafka --> PartMgr
    ProtoFuture -.-> Router
    Router --> PartMgr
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
    - `broker_node` (`broker_id`, `host`, `kafka_port`, `rack`, `incarnation_id`, `last_heartbeat`, `state`)
    - `broker_topic` (`topic_id` BINARY(16), `topic_name` VARCHAR(249) UNIQUE, `num_partitions`, `replication_factor`, `storage_class`, `timestamp_type`, `retention_ms`, `max_message_bytes`, `state`, `created_at`)
    - `broker_partition` (`topic_id`, `partition_idx`, `stream_id` INT UNSIGNED UNIQUE)
    - `broker_binding` (`binding_id`, `topic_filter`, `destination_type`, `destination_id`)
    - `broker_consumer_group` (`group_id`, `state`, `generation_id`, `protocol_type`, `protocol_name`, `leader_id`, `coordinator_epoch`, `updated_at`)
    - `broker_group_member` (`group_id`, `member_id`, `group_instance_id`, `client_id`, `client_host`, `session_timeout_ms`, `rebalance_timeout_ms`, `subscription_meta`, `assignment`)
    - `broker_committed_offset` (`group_id`, `topic_id`, `partition_idx`, `committed_offset`, `leader_epoch`, `metadata`, `committed_at`)
  - `src/cluster.rs`: `BrokerRegistry` — registers `broker_id` (configured or auto-allocated), heartbeats to MySQL, refreshes live broker topology, and computes rendezvous-hash soft affinity (`owner_for_partition`, `owner_for_group`).
  - `src/catalog.rs` & `src/routing.rs`: `TopicCatalog` (create/delete/describe topics & configs, cached `topic_name <-> topic_id` + partition `StreamId` map) and hierarchical `TopicFilter` (`+` / `#` wildcard matcher) + `RoutingEngine`.
  - `src/storage.rs` & `src/record_batch.rs`: `PartitionLogManager` (`PartitionExtentCache`, `PartitionNotifier` `tokio::sync::watch` for instant local long-poll wakeup + `50ms` cross-broker tail poll fallback, `append_record_batches`, `fetch_partition`, `lookup_offset`), plus zero-copy `RecordBatch v2` header validation, `Fetch` header patching, and `CanonicalMessage` conversion.
  - `src/coordinator.rs`: `GroupCoordinator` — in-memory Classic Consumer Group state machine (`Empty`, `PreparingRebalance`, `CompletingRebalance`, `Stable`, `Dead`) with async `JoinGroup`/`SyncGroup` barrier channels, session/rebalance timeout sweeper, MySQL durable commits, and `NotCoordinator` handoff when rendezvous ownership changes.
  - `src/config.rs`, `src/errors.rs`, `src/metrics.rs`: `BrokerConfig` (redacting `mysql_password` in `Debug` per [`AGENTS.md`](../../AGENTS.md) and [`components/common/src/config.rs`](../../components/common/src/config.rs)), `snafu-virtstack` `BrokerError`, and Prometheus `/metrics` + `/healthz` + `/readyz`.

- **`components/protocol-kafka/`** — Stateless Kafka wire protocol server:
  - `src/server.rs` & `src/codec.rs`: Tokio `TcpListener` (`TCP_NODELAY`, `max_request_size = 100 MiB`). Uses a bounded per-connection `FuturesOrdered` pipeline (`max_in_flight = 32`) so pipelined client `Produce`/`Fetch` requests execute concurrently against LakeStream's group-commit engine while responses are written in **strict FIFO socket order** as required by the Kafka TCP specification.
  - `src/dispatch.rs`: Header version negotiation (`ApiKey::request_header_version` / `response_header_version`, plus KIP-511 `ApiVersions` v0 downgrade fallback on unsupported version).
  - `src/handlers/`:
    - **Bootstrap & Metadata**: `ApiVersions` (`v0..v3`), `Metadata` (`v0..v12`, with optional `auto_create_topics_enable`).
    - **Admin**: `CreateTopics` (`v0..v7`, including `validate_only`, `message.timestamp.type`, `retention.ms`, rejecting `cleanup.policy=compact`), `DeleteTopics` (`v0..v6`), `DescribeConfigs` (`v0..v4` for Topic & Broker resources).
    - **Data Plane**:
      - `Produce` (`v3..v9`): Concurrent per-partition `append_record_batches`, supporting `acks = 0` and quorum-durable `acks = 1 / -1`, returning `base_offset`, `log_append_time_ms` (see [`timestamp-type.md`](timestamp-type.md)), and `log_start_offset`.
      - `Fetch` (`v4..v12`): `max_wait_ms` + `min_bytes` long-polling via `PartitionNotifier`, KIP-74 round-robin partition rotation under response `max_bytes` and `partition_max_bytes`, `OFFSET_OUT_OF_RANGE` mapping below `trim_offset` or above `high_watermark`, and zero-decompression `RecordBatch v2` patching.
      - `ListOffsets` (`v1..v6`): `EARLIEST (-2)` -> `trim_offset`, `LATEST (-1)` -> Primary quorum HWM, and `>= 0` -> `ClusterClient::lookup_timestamp` (`(-1, -1)` when `matched_timestamp_ms.is_none()`, see [`stream-timestamp.md`](stream-timestamp.md)).
    - **Consumer Groups**: `FindCoordinator` (`v0..v4`), `JoinGroup` (`v0..v9`, supporting eager & cooperative client assignors, KIP-394 `MEMBER_ID_REQUIRED`, and static `group_instance_id`), `SyncGroup` (`v0..v5`), `Heartbeat` (`v0..v4`), `LeaveGroup` (`v0..v5`), `OffsetCommit` (`v2..v8`), `OffsetFetch` (`v1..v8`), `DescribeGroups` (`v0..v5`), and `ListGroups` (`v0..v4`).
    - **Explicit MVP Non-Goals (Deferred to Phase 2)**: `InitProducerId` / transactional APIs (omitted from `ApiVersions` so clients negotiate non-idempotent mode cleanly without faking sequence dedup), `SASL` / TLS auth, and log compaction.

- **Binary, Config & Deployment**:
  - `src/bin/lake-broker.rs`: Bootstrap CLI (`--config`), jemalloc allocator, `telemetry::init_telemetry`, graceful `SIGINT`/`SIGTERM` drain (deregister `broker_node`, flush coordinator state, drain in-flight requests).
  - `conf/lake-broker.toml`, [`deploy/Dockerfile`](../../deploy/Dockerfile), and [`deploy/helm/lake-stream/`](../../deploy/helm/lake-stream/values.yaml) (optional `broker` Deployment + Service on port `9092` / health `9812`, injecting secrets exclusively via env/Secret references per [`AGENTS.md`](../../AGENTS.md)).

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
  - `protocol-kafka`: Frame codec, header version negotiation (including KIP-511 `ApiVersions` v4->v0 downgrade), and per-API request/response encoding across min/max versions.
- **Integration & Real-Client Compatibility Tests (`tests/kafka_mvp_integration.rs`)**:
  - Spin up in-process `StreamManager` + 2 `ExtentNode`s (`RF=2`) + 2 stateless `lake-broker` instances against test MySQL (reusing [`tests/support/mod.rs`](../../tests/support/mod.rs) patterns).
  - Verify `CreateTopics`, `DescribeConfigs`, `DeleteTopics` (including immediate same-name topic recreate), `Produce` (uncompressed, `lz4`, `zstd`, `gzip`, `snappy` batches), `Fetch` (hot RAM, long-poll `max_wait_ms` wakeup, KIP-74 multi-partition fairness, S3 cold-read fallback after extent flush/eviction), and `ListOffsets` (`EARLIEST`, `LATEST` quorum HWM isolation, `CreateTime` & `LogAppendTime` `offsetsForTimes`).
  - Verify end-to-end compatibility using a real Kafka client crate exercising multi-consumer `JoinGroup`/`SyncGroup` partition assignment, `OffsetCommit`/`OffsetFetch`, consumer rebalance on member join/leave, and seamless coordinator + partition failover when killing one `lake-broker` node.

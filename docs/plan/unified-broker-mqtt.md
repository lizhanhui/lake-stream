# Unified Multi-Protocol Stream Platform on LakeStream: Stateless MQTT Design

> **Architecture update (current zero-SQL `protocol-mqtt` implementation):**
> The external TiKV `KvStore` tier originally proposed in Section 5 below (and the intermediate
> `broker_mqtt_*` MySQL tables) have both been superseded by LakeStream's internal WAS-style
> partition KV layer (`broker-kv` + embedded `partition-server` + SlateDB + LakeStream WAL).
> **`protocol-mqtt` has zero `sqlx` dependency and zero `broker_mqtt_*` MySQL tables**: all MQTT
> state lives in `broker-kv` across `NS 1..=6` (`NS_NORMAL = 1`, `NS_SYSTEM = 2` Retained;
> `NS_WILL = 3` Will bodies/progress; `NS_SESSION = 4` sessions, subscriptions, cursors, floors,
> chunked inflight, QoS 2 markers, and Will decisions; `NS_SHARE_CURSOR = 5` `$share` cursors;
> `NS_INDEX = 6` secondary discovery & wake queues). `broker-core` MySQL/OceanBase retains only
> cluster membership (`broker_node`, `broker_incarnation_death`), topic catalog/bindings/ATG,
> Kafka consumer groups, and tier-2 route tables (`broker_sub_route`, `broker_shared_sub_route`).
> See [`mqtt-metadata.md`](mqtt-metadata.md), [`partition-layer.md`](partition-layer.md), and
> [`../testing/profiling-mqtt.md`](../testing/profiling-mqtt.md) for the authoritative storage
> design and 3-host benchmarks.

## 1. Motivation, Goals & Architectural Vision

Following the Kafka protocol implementation in [`components/protocol-kafka`](../../components/protocol-kafka) ([`unified-broker-kafka.md`](unified-broker-kafka.md) and [`kafka-idempotent-producer.md`](kafka-idempotent-producer.md)), we extend `lake-broker` to natively support **MQTT 3.1.1 and MQTT 5.0** (`components/protocol-mqtt`) within the **same stateless unified broker process**.

### 1.1 Core Design Goals

1. **100% Stateless MQTT Compute Tier**:
   - `lake-broker` pods hold zero durable local disk state. Any broker pod can accept any `CONNECT`, take over an existing Persistent Session from another pod, serve wildcard Retained messages, or recover orphaned Will messages after a peer broker crash without local state migration.
2. **Bounded Stream Density via `AdaptiveTrieGeneralization` (`ATG`)**:
   - MQTT deployments routinely publish across millions of dynamic leaf topics (e.g., `sensors/device-{1..10M}/telemetry`), whereas a 3-node LakeStream cluster sustains ~10,000–40,000 `RF=3` streams before S3 time-based flush storms dominate ([`docs/stream-density.md`](../stream-density.md)).
   - We introduce a clean-room **`AdaptiveTrieGeneralization` (`ATG`)** router in `broker-core` (`components/broker-core/src/atg.rs`) that tracks distinct child segment counts per prefix node and automatically generalizes high-cardinality levels into single-level wildcard (`+`) stream routes (`atg/{route_hash:016x}`) while strictly preserving per-topic FIFO ordering.
3. **External Distributed Transactional KV (`KvStore` over TiKV)**:
   - Long-lived, point-mutated MQTT protocol entities — **Retained messages**, **Will messages**, **ClientID session leases**, **Persistent Session subscriptions/cursors**, and **QoS 1/2 inflight windows** — do not fit append-only S3 extents. We introduce a pluggable ordered transactional `KvStore` (`components/kv-store`) targeting **TiKV** in production (pure-Rust gRPC client, distributed ACID transactions, ordered prefix scans) and `MemoryKvStore` for zero-dependency local dev and CI.
4. **Scalable Cluster-Wide Subscription Replication**:
   - Inspired by [FlowMQ's disaggregated routing model](https://docs.flowmq.io/introduction/architecture.html), brokers separate **durable stream storage** from **real-time pub/sub delivery** and replicate a **broker-aggregated filter routing table** (`TopicFilter -> BrokerBitSet`) rather than per-client subscriptions, paired with a persistent multiplexed `BrokerMesh`.
   - Unlike FlowMQ's current MQTT implementation (which restricts Retained delivery to exact filters and restricts ClientID collision detection and Persistent Session takeover to a single node), combining `KvStore` prefix scans + fenced session leases + `BrokerMesh` lifts all three limitations cluster-wide.
5. **Zero-Bridge Kafka <-> MQTT Interoperability**:
   - Kafka producers writing to `devices.vehicle-42.commands` deliver directly to online and persistent offline MQTT subscribers matching `devices/vehicle-42/commands` (or `devices/+/commands`, `devices/#`), and MQTT publishers writing to `sensors/factory-1/temp` append directly as canonical `RecordBatch v2` entries readable by Kafka consumers — with zero external bridge processes and zero overhead on pure-Kafka topics.

### 1.2 High-Level Architecture

```mermaid
flowchart TB
    subgraph clients [Protocol Clients]
        KafkaCli["Kafka Producers and Consumers"]
        MqttCli["MQTT 3.1.1 and 5.0 Clients"]
    end

    subgraph brokerTier [Stateless Unified Broker Cluster: lake-broker]
        ProtoKafka["protocol-kafka (TCP 9092)"]
        ProtoMqtt["protocol-mqtt (TCP 1883)"]
        subgraph coreEngine [broker-core: Shared Arc BrokerContext]
            PubRouter["PublishRouter (BindingStore + AdaptiveTrieGeneralization)"]
            SubMesh["ClusterSubRouter + BrokerMesh (TCP Mesh)"]
            Tailer["Shared StreamTailer + PartitionLogManager"]
            GroupCoord["GroupCoordinator + SharedSubCoordinator"]
        end
    end

    subgraph stateTier [Disaggregated Storage and Metadata Plane]
        SM["StreamManager + MySQL (TopicCatalog, Bindings, ATG Trie)"]
        EN["ExtentNodes + S3 (Kafka and ATG RecordBatch v2 Streams)"]
        TiKV["KvStore: TiKV (Sessions, Leases, Retained, Will, Sub Routes)"]
    end

    KafkaCli --> ProtoKafka
    MqttCli --> ProtoMqtt
    ProtoKafka --> PubRouter
    ProtoMqtt --> PubRouter
    PubRouter -->|"QoS 1 and 2 + Kafka Produce (16B + RecordBatch v2)"| EN
    PubRouter -->|"QoS 0 DirectPublish + StreamAdvance"| SubMesh
    SubMesh --> Tailer
    Tailer -->|"Hot RAM or S3 Cold Read (0 MySQL)"| EN
    Tailer --> ProtoMqtt
    PubRouter -->|"Cold ATG Miss or Stream Provision"| SM
    ProtoMqtt -->|"Session Takeover, Will, Retained, Cursors"| TiKV
    GroupCoord --> TiKV
    SubMesh -->|"Batched Route Checkpoints"| TiKV
```

---

## 2. Clean-Room `AdaptiveTrieGeneralization` (`ATG`) Specification

### 2.1 Problem Statement & Capacity Constraints

From [`docs/stream-density.md`](../stream-density.md):

- Each active `RF=3` stream replica consumes `min_extent_capacity` of virtual arena budget (`256 KiB`–`1 MiB`) and ~44 KiB of idle physical RSS (`StreamInner` + `SparseExtentIndex` + `papaya` metadata).
- Above ~25,000 active S3 streams on a `3 x 4C16G` cluster, periodic `TimeBasedFlush` seals create concurrent S3 PUT waves that saturate `s3_flush_concurrency`.
- Meanwhile, persistent MQTT sessions require replayable durable storage for QoS 1/2 messages without duplicating payloads into `N` per-subscriber KV queues when a topic fans out to thousands of offline devices.

`AdaptiveTrieGeneralization` (`components/broker-core/src/atg.rs`) bounds stream count cleanly for LakeStream by mapping arbitrary MQTT topic hierarchies directly onto a bounded set of LakeStream `StreamId`s (`atg/{route_hash:016x}`). Because LakeStream's canonical `RecordBatch v2` envelope already embeds the full UTF-8 topic name in each entry's `Record.key`, `AdaptiveTrieGeneralization` requires **no** topic-token splitting, reverse-lookup tables, or secondary index iterators — its sole responsibility is deterministic, order-preserving `topic -> StreamId` and `TopicFilter -> Set<StreamId>` resolution.

### 2.2 Prefix Trie Data Model & `$`-Namespace Isolation

- **OASIS MQTT `$`-Prefix Isolation (`[MQTT-4.7.2-1]`)**:
  - Topics starting with `$` (such as `$SYS/brokers/metrics`) must never match subscriptions whose leading token is `+` or `#`, while still matching explicit `$SYS/#` or `$SYS/+` filters.
  - `AdaptiveTrieGeneralization` maintains two disjoint root nodes:
    - `NamespaceRoot::Standard = 0` (`ROOT_STANDARD = 0x4C53_4154_475F_5354`, `"LSATG_ST"`) for non-`$` topics.
    - `NamespaceRoot::SystemDollar = 1` (`ROOT_DOLLAR = 0x4C53_4154_475F_5359`, `"LSATG_SY"`) for `$`-prefixed topics.
- **Trie Nodes & Outgoing Branches**:
  - Every node in the prefix trie is identified by a deterministic 64-bit `node_id: u64`.
  - From any `parent_node_id`, three branch kinds (`BranchKind`) can exist:
    1. `ExactSegment(Box<str>)` (`branch_kind = 1`) — matches one literal `/` segment.
    2. `GeneralizedWildcard` (`branch_kind = 2`) — generalized `+` branch matching any single segment not already bound to a sibling `ExactSegment`.
    3. `TerminalStream` (`branch_kind = 3`) — end-of-topic marker mapping the completed route (`route_hash: u64`) to a provisioned LakeStream `StreamId`.
- **Deterministic 64-Bit Node / Route Hashing**:
  ```rust
  pub fn derive_child_node_id(parent_node_id: u64, branch_kind: u8, segment: &[u8]) -> u64 {
      let mut hasher = sha2::Sha256::new();
      hasher.update(b"lakestream.atg.v1");
      hasher.update(parent_node_id.to_be_bytes());
      hasher.update([branch_kind]);
      hasher.update((segment.len() as u32).to_be_bytes());
      hasher.update(segment);
      let digest = hasher.finalize();
      u64::from_be_bytes(digest[0..8].try_into().unwrap())
  }
  ```
  Using SHA-256 truncated to 64 bits with a fixed LakeStream domain tag guarantees that any stateless broker pod traversing the same sequence of `ExactSegment` / `GeneralizedWildcard` branches computes the exact same `node_id` and terminal `route_hash`.

### 2.3 Stateless Multi-Broker Generalization Protocol & Ordering Proof

- **Cardinality Generalization Policy**:
  - Configured via `atg_generalize_thresholds: Vec<u32>` (default `[100, 10]`: depth `0` permits up to `100` distinct `ExactSegment` branches before generalizing subsequent unseen segments into `GeneralizedWildcard`; depth `>= 1` permits up to `10`; the final element repeats for deeper levels; `0` generalizes immediately at that depth; `u32::MAX` disables generalization at that depth).
  - Optional per-prefix policy overrides (e.g., `"sensors" => [100, 0, 16]`) allow operators to generalize known high-cardinality device-ID levels immediately at depth `1` without creating initial single-device streams.
- **Lock-Free Hot Path (`AdaptiveTrieGeneralization::resolve_fast`, ~40 ns in RAM, 0 MySQL/SM RPCs)**:
  - Each `lake-broker` pod holds an immutable `ArcSwap<AtgSnapshot>` in memory.
  - Given concrete `/` segments `[s_0, s_1, ..., s_{k-1}]`:
    1. Select `node = root_for(s_0)`.
    2. For each segment `s_i`:
       - **Exact-before-generalized rule**: Check `node.exact_children.get(s_i)` **first**. If present, advance `node`.
       - Otherwise, if `node.generalized_child` (`GeneralizedWildcard`) is `Some(wildcard_node)`, advance `node = wildcard_node`.
       - Otherwise return `None` (cache miss -> enter cold path).
    3. Return `node.terminal_stream_id` (`Some(stream_id)` on hit, `None` if terminal stream is not yet provisioned).
- **Serialized Cold Path (`AdaptiveTrieGeneralization::resolve_or_generalize_slow`)**:
  - Invoked **only** when a broker encounters an unseen literal segment prior to wildcard generalization at that node, or when a newly traversed path lacks a `TerminalStream`:
    1. Inside a MySQL transaction on `broker_atg_node` and `broker_atg_branch`:
       - Lock parent row via `SELECT exact_child_count, is_generalized FROM broker_atg_node WHERE node_id = ? FOR UPDATE`.
       - Re-check whether a concurrent broker already inserted `ExactSegment(s_i)`: if found, follow it.
       - Else if `is_generalized == 1`: follow the existing `GeneralizedWildcard` child (no new `ExactSegment` branches are ever inserted once `is_generalized == 1`).
       - Else if `threshold_for(depth, root_segment) == 0`: insert the `GeneralizedWildcard` branch, set `is_generalized = 1`, and follow `GeneralizedWildcard`.
       - Else: insert `ExactSegment(s_i)`, increment `exact_child_count += 1`, and **if `exact_child_count >= threshold`, atomically insert the `GeneralizedWildcard` branch and set `is_generalized = 1` in the same MySQL transaction** (advancing `AUTO_INCREMENT` `atg_epoch`). The triggering topic uses its `ExactSegment(s_i)` branch; all future unseen sibling segments take `GeneralizedWildcard`.
    2. At end of segments (`route_hash = derive_child_node_id(node, 3, b"")`):
       - Look up `broker_atg_stream WHERE route_hash = ?`. If absent, call `ClusterClient::create_stream_with_timestamp_type("atg/{route_hash:016x}", rf, StorageClass::S3, TimestampType::CreateTime, atg_extent_policy)` (`min_extent_capacity = 256 KiB`, `max_extent_capacity = 16 MiB` per [`docs/stream-density.md`](../stream-density.md)) and `INSERT IGNORE INTO broker_atg_stream` (deleting the newly created stream if another broker won a concurrent race).
    3. Refresh local `AtgSnapshot` through `WHERE atg_epoch <= committed_epoch` and broadcast `MeshMsg::AtgAdvance { min_epoch: committed_epoch }` over `BrokerMesh`.

- **Clean-Room Distributed Ordering Invariant**:
  1. While `is_generalized == 0` at `node_id`, any unseen topic segment `X` misses **both** `exact_children` and `generalized_child` in every broker's RAM snapshot, forcing every broker into the MySQL `FOR UPDATE` critical section.
  2. The final `ExactSegment` child that reaches `threshold` and the `GeneralizedWildcard` (`is_generalized = 1`) branch commit atomically in the **same MySQL transaction**, and no `ExactSegment` is ever added to `node_id` once `is_generalized == 1`.
  3. Snapshot reloads read `broker_atg_branch WHERE atg_epoch <= snapshot_max_epoch` monotonically. Consequently, **any broker whose RAM snapshot exposes `generalized_child` on `node_id` already possesses 100% of `exact_children` that will ever exist under `node_id`**. A single MQTT topic can never split across two streams across any pair of stateless brokers, and pre-existing exact topics retain single-stream FIFO replay order permanently.

### 2.4 Multiplexed Stream Encoding & Zero-Allocation Read Filtering

LakeStream extents store append-only 16-byte-framed `RecordBatch v2` entries ([`docs/plan/record-batch.md`](record-batch.md)). Multi-topic generalized streams (`atg/{route_hash:016x}`) operate natively over `RecordBatch v2` with zero secondary storage indexes:

1. **Self-Describing `RecordBatch v2` Envelope (`offset_span = 1`)**:
   - Every MQTT message persisted to `atg/{route_hash:016x}` is encoded via `encode_canonical_to_record_batch` ([`components/broker-core/src/record_batch.rs`](../../components/broker-core/src/record_batch.rs)) as an uncompressed single-record `RecordBatch v2`:
     - `Record.key`: Full UTF-8 topic bytes (e.g., `b"sensors/dev-42/temperature"`). Keeping the full topic inline makes every stream record self-contained and eliminates any ambiguity if two distinct trie routes ever collided in 64-bit `route_hash`.
     - `Record.value`: Raw MQTT payload bytes.
     - `Record.headers`: Compact binary header `__ls_mqtt` (`MqttRecordMeta` v2) encoding `(qos: u8, retain: bool, payload_format: Option<u8>, expiry_at_ms: Option<u64>, publisher_client_id: Option<String> /* MQTT v5 no_local */, content_type, response_topic, correlation_data, user_properties)`.
2. **Zero-Allocation Topic Slice Peek (`peek_canonical_topic`)**:
   - In an uncompressed single-record `RecordBatch v2` (`attributes & 0x07 == 0`, `recordsCount == 1`), the sole `Record` starts at fixed offset `61` (`RECORD_BATCH_V2_HEADER_LEN`).
   - `peek_canonical_topic(raw: &[u8]) -> Option<&str>` steps over the record's 4 leading varints (`length`, `attributes`, `timestamp_delta`, `offset_delta`), reads `key_len`, and borrows `&str` directly from LakeStream's `Bytes` slice in **~15 ns with 0 heap allocations**.
   - When an offline Persistent Session catches up on a generalized stream (e.g., subscribed only to `sensors/dev-42/#` on stream `atg/sensors_+_temperature`), it evaluates `TopicFilter::matches(peeked_topic)` before decoding the record payload or headers.
3. **Wildcard Filter-to-Stream Expansion (`AdaptiveTrieGeneralization::match_streams`)**:
   - Given a subscription `TopicFilter` (`+` / `#`), `match_streams` walks `AtgSnapshot` starting at `Standard` or `SystemDollar`:
     - Literal filter segment `seg`: visits **both** `exact_children.get(seg)` and `generalized_child` (since messages for `seg` may live either in a pre-threshold exact stream or in the generalized `+` stream).
     - `+` filter segment: visits all `exact_children` values **and** `generalized_child`.
     - `#` tail wildcard: collects `terminal_stream_id` on the current node and recursively visits the bounded subtree below it.
4. **Per-Broker Shared `StreamTailer`**:
   - Regardless of how many local MQTT clients subscribe to filters resolving to `stream_id`, each `lake-broker` pod runs **at most one `StreamTailer`** task per active `StreamId`, reading once from `PartitionLogManager` (0 MySQL queries on hot tail) and fanning out through the pod's `LocalSubTrie`.

---

## 3. Unified Cross-Protocol Routing (Kafka <-> MQTT)

### 3.1 Canonical Topic Namespace Mapping

Consistent with [`components/broker-core/src/routing.rs`](../../components/broker-core/src/routing.rs) and [FlowMQ Cross-Protocol Messaging](https://docs.flowmq.io/protocols/cross-protocol-messaging.html):

| Protocol Endpoint | Native Target | Internal Routing Topic / Filter | Backing Destination(s) |
|---|---|---|---|
| **Kafka `Produce`** | Topic `devices.v42.cmd` | `devices/v42/cmd` (`kafka_topic_to_routing_filter`) | Partition stream `t/{topic_id}/p/{p}` + live MQTT `ClusterSubRouter` |
| **Kafka `Fetch`** | Topic `sensor.telemetry` | Bound in `broker_binding` (default `sensor/telemetry`, plus optional `sensors/#`) | Partition streams `t/{topic_id}/p/{0..N-1}` |
| **MQTT `PUBLISH`** | Topic `sensors/f1/temp` | `sensors/f1/temp` (1:1 hierarchical `/`) | Bound `Stream` partitions + canonical `atg/{route_hash}` stream (if QoS >= 1 & no 1:1 Kafka stream) + live `ClusterSubRouter` |
| **MQTT `SUBSCRIBE`** | Filter `devices/+/cmd` | `devices/+/cmd` (`+` and `#` wildcards) | Live `LocalSubTrie`/`ClusterSubRouter` + matching Kafka & `AdaptiveTrieGeneralization` `StreamId`s (for Persistent Sessions) |

### 3.2 Kafka Producer -> MQTT Subscriber Flow

In [`components/protocol-kafka/src/handlers/produce.rs`](../../components/protocol-kafka/src/handlers/produce.rs), immediately after `ctx.log_manager.append_record_batches` receives quorum `AppendBatchAck { base_offset, next_offset }` on `(topic, partition_index, stream_id)`:

1. **Fast Zero-Subscriber Short-Circuit (~30 ns)**:
   - Compute `routing_topic = kafka_topic_to_routing_filter(&topic.name)`.
   - Look up `interested_brokers = ctx.sub_router.match_brokers(&routing_topic)` and `shared_targets = ctx.sub_router.match_shared_targets(&routing_topic)`.
   - If both are empty, return `ProduceResponse` immediately — **zero decompression, zero `RecordBatch` parsing, and zero mesh traffic** for pure-Kafka workloads (still emitting `PartitionHwmAdvance` for peer Kafka `Fetch` waiters).
2. **Online Cross-Broker Notification**:
   - Emit `MeshMsg::StreamAdvance { stream_id, routing_topic, base_offset, next_offset }` asynchronously over `BrokerMesh` to each `broker_id` in `interested_brokers` (and signal local `StreamTailer` if `local_broker_id` is in the set).
3. **Target Broker Decode & MQTT Delivery**:
   - The target broker's `StreamTailer` fetches `[base_offset, next_offset)` once via `PartitionLogManager` (1-RTT RAM read from Primary `ExtentNode`), calls `decode_record_batch_to_canonical` (transparently decompressing `none`, `gzip`, `snappy`, `lz4`, or `zstd` Kafka batches), and converts each `CanonicalMessage` into an outbound MQTT `PUBLISH`:
     - **Topic**: Header `__ls_topic` if present (preserving original MQTT sub-topic when round-tripping through a wildcard-bound Kafka stream), otherwise `routing_topic` (`devices/v42/cmd`).
     - **Payload**: `msg.value.unwrap_or_default()`.
     - **Effective QoS**: `min(subscription.max_qos, msg_intrinsic_qos)`, where Kafka-produced records carry `msg_intrinsic_qos = QoS::ExactlyOnce (2)` because they are quorum-committed in LakeStream.
     - **MQTT v5 Properties**: `msg.headers` map to `UserProperty(k, utf8_v)`; if `msg.key` is present, expose `UserProperty("kafka.key", key_str)` (or base64 if binary).
4. **Offline Persistent MQTT Session Replay**:
   - Because Kafka records already live durably in `t/{topic_id}/p/{p}` and `broker_binding` maps `devices/v42/cmd -> topic_id`, an offline MQTT Persistent Session subscribed to `devices/#` resolves `BindingStore` + `TopicCatalog` alongside `AdaptiveTrieGeneralization` on reconnect and replays missed Kafka records directly from LakeStream.
   - If a Kafka topic was created *while* the Persistent Session was offline (no prior cursor in `sess/cur/{client_id}/{stream_id}`), the reconnecting broker resolves the exact starting offset via `ClusterClient::lookup_timestamp(stream_id, session.disconnected_at_ms)` in 1 RTT.

```mermaid
sequenceDiagram
    participant KP as Kafka Producer
    participant B1 as Broker 1 (Kafka Ingress)
    participant EN as Primary ExtentNode
    participant B2 as Broker 2 (MQTT Egress)
    participant KV as KvStore (TiKV)
    participant MC as MQTT Client

    KP->>B1: "Produce(devices.v42.cmd, RecordBatch v2 [lz4, 5 records])"
    B1->>EN: "AppendBatch(stream_id, raw RecordBatch, span=5)"
    EN-->>B1: "AppendBatchAck(base_offset=100, next=105) [Quorum]"
    B1-->>KP: "ProduceResponse(base_offset=100)"
    Note over B1: "sub_router.match_brokers(devices/v42/cmd) -> {B2}"
    B1->>B2: "BrokerMesh StreamAdvance(stream_id, devices/v42/cmd, 100..105)"
    B2->>EN: "Read(stream_id, offset=100) [0 MySQL]"
    EN-->>B2: "ReadResp(RecordBatch[100..105])"
    Note over B2: "Decompress once, fan out via LocalSubTrie"
    B2->>MC: "MQTT PUBLISH(devices/v42/cmd, QoS 1, pkt_id=1..5)"
    MC-->>B2: "MQTT PUBACK(pkt_id=1..5)"
    B2->>KV: "Coalesced Cursor Commit(client_id, stream_id -> 105)"
```

### 3.3 MQTT Publisher -> Kafka Consumer & MQTT Subscriber Flow

When an MQTT client sends `PUBLISH(topic, qos, retain, payload, props)`:

1. **Retained Handling (`retain == true`)**:
   - Applied **after** LakeStream quorum durability succeeds for QoS 1/2 (avoiding orphaned retained state on append failure; before fan-out on QoS 0): empty payload deletes the retained entry (and any `ret/chunk/*` slices) in `KvStore`; non-empty payload upserts `RetainedMeta` (inline `<= 32 KiB`, else `64 KiB` chunks up to `256 MiB`) and broadcasts `MeshMsg::RetainedChanged { topic, deleted }`.
2. **Partition & Canonical Home Resolution (Zero Duplicate Delivery)**:
   - See [`mqtt-exchange-forwarding-kafka.md`](mqtt-exchange-forwarding-kafka.md) for the full exchange-forwarding, dynamic Kafka topic config (`mqtt.bindings`, `mqtt.default.binding`, `mqtt.partition.key` via `CreateTopics` / `AlterConfigs` / `IncrementalAlterConfigs` / `DescribeConfigs`), pipelined QoS 0 forwarding, `< 1 ms` cross-broker `PartitionHwmAdvance` wakeup, and `lsctl binding` CLI specification.
   - Match `topic` against `BindingStore` for `DestinationType::Stream`:
     - **Partition Selection**: Controlled per Kafka topic via `mqtt.partition.key` (`topic` default using `murmur2(topic) % num_partitions`, `client_id`, or `round_robin`).
     - **Single Canonical Home Rule & Per-Topic Deduplication**:
       - If `topic` matches a **1:1 default Kafka stream** (`is_default = 1`, `binding.filter.as_str() == topic`), that partition stream is the message's canonical durable home; `AdaptiveTrieGeneralization` is skipped.
       - Otherwise, for `qos >= 1`, `AdaptiveTrieGeneralization` resolves/provisions the single canonical stream `atg/{route_hash:016x}` and appends there.
       - Any *additional* exchange-bound Kafka streams (`is_default = 0`) in `BindingStore` (deduplicated per target `topic_id`, appended concurrently via `join_all`) also receive a `RecordBatch v2` append carrying header `("__ls_copy", b"1")` (plus `("__ls_topic", topic)`). Kafka consumers read all bound records natively with `< 1 ms` cross-broker `PartitionHwmAdvance` wakeup, while MQTT `StreamTailer` skips entries tagged with `__ls_copy == 1` so overlapping bindings never cause duplicate MQTT delivery.
3. **QoS Execution Semantics**:
   - **QoS 0 (`AtMostOnce`)**:
     - Dispatched through a bounded per-session FIFO pipeline (`mqtt_qos0_max_in_flight = 1024`) + broker-wide concurrency semaphore so single-connection QoS 0 ingest stays pipelined without blocking TCP reads.
     - If bound to Kafka stream(s), appends `CanonicalMessage` `RecordBatch v2` (waking Kafka `Fetch` locally and across `BrokerMesh`).
     - Pushes `MeshMsg::DirectPublish { topic, qos0_payload, mqtt5_props }` in 1 hop over `BrokerMesh` to `sub_router.match_brokers(topic)` + local `LocalSubTrie` (and `$share` targets). When no Kafka stream is bound, **zero LakeStream/S3 writes occur**.
   - **QoS 1 (`AtLeastOnce`)**:
     - Append `RecordBatch v2` to canonical LakeStream stream (quorum ACK), emit `StreamAdvance` (embedding inline frame bytes when `payload.len() <= 4096` so online peers deliver immediately without an extra `ExtentNode` read RTT), then send `PUBACK(packet_id)` to the publisher.
   - **QoS 2 (`ExactlyOnce` — MQTT v3.1.1 / v5.0 §4.3.3 Method B, Reserve-Before-Append)**:
     - On `PUBLISH(packet_id, dup)`:
       - Transactionally reserve `sess/qos2_in/{client_id}/{packet_id}` (`Pending`) in `KvStore` **before** appending. If an existing `Committed` entry is found (retransmitted `PUBLISH` before `PUBREL`), skip appending and re-send `PUBREC(packet_id)`.
       - Append to canonical LakeStream stream (`(stream_id, offset)`), update `sess/qos2_in/{client_id}/{packet_id}` to `Committed { stream_id, offset, session_epoch }` (cleaning up `Pending` on append error), apply `retain` if set, emit `StreamAdvance`, and reply `PUBREC(packet_id)`.
     - On `PUBREL(packet_id)`:
       - Delete `sess/qos2_in/{client_id}/{packet_id}` from `KvStore` and reply `PUBCOMP(packet_id)`.

---

## 4. Subscription Replication, `BrokerMesh`, & Shared Subscriptions

### 4.1 Why Two-Tier Broker-Aggregated Routing

Replicating `(client_id, filter)` pairs across every broker creates `O(C * B)` memory and reconnect churn at million-connection scale. Instead, we split subscription state into two tiers:

1. **Tier 1 — Node-Local `LocalSubTrie` (`components/protocol-mqtt/src/sub_trie.rs`)**:
   - Maps `TopicFilter -> SmallVec<[LocalSubscriber; 4]>` (`session_tx`, `max_qos`, `no_local`, `retain_as_published`, `sub_identifier`).
   - Tracks `local_filter_refcount: HashMap<TopicFilter, u32>`.
   - **Aggregation Filter**: Only **`0 -> 1`** (first local subscriber on `filter`) and **`1 -> 0`** (last local subscriber on `filter`) transitions propagate to Tier 2. If 50,000 clients on `Broker 2` subscribe to `fleet/broadcast/#`, the cluster routing table stores **1 bit** (`Broker 2`) on `fleet/broadcast/#`.
2. **Tier 2 — Replicated `ClusterSubRouter` (`components/broker-core/src/sub_router.rs`)**:
   - Concurrent `$`-isolated level trie mapping `TopicFilter -> BrokerBitSet` (inline `u64` fast path for `<= 64` brokers, `SmallVec<[u64; 4]>` fallback for larger clusters).
   - `match_brokers(topic: &str) -> BrokerBitSet` traverses concrete, `+`, and `#` branches in **~30–80 ns** in RAM with zero allocations.

### 4.2 `BrokerMesh` Transport & Anti-Entropy Protocol

Unlike Kafka Classic Group forwarding ([`components/protocol-kafka/src/forward.rs`](../../components/protocol-kafka/src/forward.rs)), which opens short-lived TCP sockets on infrequent group RPCs, MQTT requires high-rate, sub-millisecond peer-to-peer messaging. `BrokerMesh` (`components/broker-core/src/mesh.rs`) maintains **sharded persistent `TCP_NODELAY` connections** (`mesh_conns_per_peer = 2`) plus a **dedicated control channel** isolated from bulk data shards to every live peer in `BrokerRegistry`:

- **Wire Frame**: `[frame_len: u32 BE][msg_type: u8][flags: u8][payload...]`
- **Message Variants (`MeshMsg`)**:
  - `0x01 SubRouteDelta { broker_id, incarnation_id, seq_lo, seq_hi, added: Vec<String>, removed: Vec<String> }`
  - `0x02 SubRouteDigest { broker_id, incarnation_id, max_seq, state_crc32 }` (sent every `5s`; peers behind or CRC-mismatched pull full snapshot via `SubRouteSnapshotRequest` / `KvStore`)
  - `0x03 DirectPublish { topic, qos0_payload, mqtt5_props }` (1-hop QoS 0 push)
  - `0x04 StreamAdvance { stream_id, routing_topic, base_offset, next_offset, inline_batch: Option<Bytes> }`
  - `0x05 KickSession { client_id, new_epoch, new_broker_id, reason_code }` (cross-node ClientID takeover)
  - `0x06 AtgAdvance { min_epoch }` & `0x07 BindingInvalidate`
  - `0x08 RetainedChanged { topic, deleted: bool }`
  - `0x09 SharedRouteUpdate { broker_id, incarnation_id, group, filter, member_count }`
  - `0x0A SharedDeliver { group, filter, topic, qos, payload, mqtt5_props, stream_id, offset }`
  - `0x0B SubRouteSnapshotRequest { target_broker_id }` & `0x0C SubRouteSnapshot { broker_id, incarnation_id, seq, filters, shared_counts }`
  - `0x0D PartitionHwmAdvance { stream_id, new_hwm }` (sub-millisecond cross-broker Kafka `Fetch` wakeup)
- **Live-Incarnation Fencing, Durability & Crash Cleanup**:
  - `ClusterSubRouter` tracks `live_incarnations` and `retired_incarnations` (`set_live_incarnation`, `verify_live_incarnation`) so late deltas or snapshots from an evicted or restarted incarnation can never resurrect stale routing bits.
  - Each broker coalesces `0 -> 1` / `1 -> 0` route changes every `5ms` into `KvStore` under `/{cluster}/route/broker/{broker_id:08x}/{incarnation_id:016x}/{filter}` (re-queuing failed writes for automatic retry while maintaining exact state CRC32) and broadcasts `SubRouteDelta` immediately (`< 0.5 ms` LAN latency).
  - Newly started brokers hydrate `ClusterSubRouter` from `KvStore` for all live `(broker_id, incarnation_id)` pairs in `BrokerRegistry::live_brokers()` before accepting `PUBLISH` / `Produce` traffic.
  - Whenever `BrokerRegistry` evicts an expired `(broker_id, incarnation_id)` ([`components/broker-core/src/cluster.rs`](../../components/broker-core/src/cluster.rs)), all `ClusterSubRouter` bits for that stale incarnation are cleared in RAM and garbage-collected from `KvStore`.

### 4.3 Shared Subscriptions (`$share/{group}/{filter}`)

- **QoS 0 Shared Subscriptions**:
  - `ClusterSubRouter` tracks per-broker active member weights `(group, filter) -> SmallVec<[(BrokerId, u32 /* local_members */); 4]>`.
  - Ingress broker selects target `broker_id` via weighted round-robin; target broker dispatches to one healthy local group member via round-robin.
- **QoS 1 / QoS 2 Stream-Backed Shared Subscriptions**:
  - Reuses `BrokerRegistry::owner_for_group("$share/{group}/{filter}")` rendezvous soft-affinity.
  - The coordinator broker runs a shared `StreamTailer` over matching streams, persists shared `ack_offset` and per-message inflight member leases (`lease_timeout = 30s`) in `KvStore` (`/{cluster}/share/{group}/{filter}/{stream_id}`), and dispatches messages across group members on any broker via `BrokerMesh`. Unacknowledged messages from a disconnected member are automatically redelivered (`dup = 1`) to another active member once the member disconnects or its lease expires.

---

## 5. External Distributed `KvStore` (TiKV): Schema & Stateful MQTT Semantics

### 5.1 Pluggable `KvStore` Trait (`components/kv-store`)

```rust
#[async_trait::async_trait]
pub trait KvStore: Send + Sync + 'static {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>, KvError>;
    async fn batch_get(&self, keys: &[Vec<u8>]) -> Result<Vec<(Bytes, Bytes)>, KvError>;
    async fn scan_prefix(&self, prefix: &[u8], limit: u32) -> Result<Vec<(Bytes, Bytes)>, KvError>;
    async fn scan_range(
        &self,
        start_key: &[u8],
        end_key: &[u8],
        limit: u32,
    ) -> Result<Vec<(Bytes, Bytes)>, KvError>;
    async fn put(&self, key: Vec<u8>, value: Bytes) -> Result<(), KvError>;
    async fn delete(&self, key: &[u8]) -> Result<(), KvError>;
    async fn write_batch(&self, ops: Vec<KvWriteOp>) -> Result<(), KvError>;
    async fn begin_txn(&self) -> Result<Box<dyn KvTransaction>, KvError>;
}
```

- **Implementations**:
  1. **`TikvStore`**: Backed by `tikv-client 0.4` (`TransactionClient` for ACID optimistic/pessimistic transactions on session takeover, QoS 2 dedup, and Will firing, plus 1PC batch writes for coalesced cursor checkpoints). TLS certificate paths and credentials are injected strictly via config/env references and redacted in `Debug` per [`AGENTS.md`](../../AGENTS.md).
  2. **`MemoryKvStore`**: Serializable MVCC `BTreeMap` engine supporting full `scan_prefix`, `scan_range`, and conflict-checked transactions for fast unit tests and multi-broker integration tests.
- **32 KiB Inline / 64 KiB Value Chunking (`components/kv-store/src/chunk.rs`)**:
  - MQTT allows packets up to `256 MiB`, whereas distributed KV stores perform best with compact values (avoiding TiKV Raft head-of-line stalls and maintaining compatibility with FoundationDB's `100 KiB` value limit if an FDB adapter is added in the future).
  - Payloads `<= 32 KiB` (`DEFAULT_INLINE_THRESHOLD = 32 * 1024`) are stored inline inside metadata records; payloads `> 32 KiB` allocate a `payload_id: Uuid` and write `64 KiB` (`CHUNK_SIZE = 64 * 1024`) slices to `.../chunk/{payload_id}/{idx:u32 BE}` in bounded batches.

### 5.2 Ordered Keyspace Layout

All keys begin with `/{cluster_id}/` (`\x00`-terminated cluster namespace):

| Key Pattern | Value Summary | Purpose & Access Pattern |
|---|---|---|
| `.../ret/norm/{topic}` | `RetainedMeta` (inline `<= 32 KiB` or `payload_id + chunk_count`) | Non-`$` Retained messages; ordered `/` key layout supports paginated prefix scans |
| `.../ret/dollar/{topic}` | `RetainedMeta` | `$`-prefixed Retained messages (`[MQTT-4.7.2-1]` root scan isolation) |
| `.../ret/chunk/{payload_id}/{idx:u32 BE}` | Raw `<= 64 KiB` `Bytes` | Large Retained payload slices |
| `.../sess/lease/{client_id}` | `SessionLease { session_epoch, broker_id, incarnation_id, conn_id, connected, clean_start, expiry_secs, disconnected_at_ms }` | Authoritative fencing token (`session_epoch`) & owner broker |
| `.../sess/by_broker/{broker_id:u32 BE}/{incarnation:u64 BE}/{client_id}` | Empty (`0` bytes) | Secondary index enabling **0-heartbeat** orphan & Will sweep on broker crash |
| `.../sess/sub/{client_id}/{filter}` | `DurableSub { max_qos, no_local, rap, retain_handling, sub_id }` | Persistent Session filter set |
| `.../sess/cur/{client_id}/{stream_id:u64 BE}` | `CursorState { ack_offset: u64, updated_at_ms: u64 }` | Monotonic per-stream replay frontier (strict `contiguous_floor` `StreamOffsetWindow`) |
| `.../sess/fmin/{client_id}\0{filter}\0{stream_id:u64 BE}` | `min_offset: u64` | Per-filter start floor on shared ATG streams (prevents historical bleed into newly added filters) |
| `.../sess/inflight/{client_id}/{pkt_id:u16 BE}` | `InflightOut { step: PublishSent \| PubrelSent, stream_id, offset, qos, sub_ids }` | Unacked outbound QoS 1/2 window (bounded by `peer_receive_maximum`) |
| `.../sess/qos2_in/{client_id}/{pkt_id:u16 BE}` | `InflightIn { state: Pending \| Committed, stream_id, offset, session_epoch }` | Reserve-before-append inbound QoS 2 deduplication state |
| `.../will/data/{client_id}` | `WillRecord { session_epoch, topic, qos, retain, delay_secs, expiry_secs, props, inline_or_payload_id }` | Registered Last Will message (chunked via `will/chunk/{payload_id}/*` if `> 32 KiB`) |
| `.../will/due/{fire_at_ms:u64 BE}/{client_id}` | `session_epoch: u64` | Time-ordered index for `Will Delay Interval` expiry |
| `.../sess/exp/{expire_at_ms:u64 BE}/{client_id}` | `session_epoch: u64` | Time-ordered GC index for offline Persistent Session expiry (also publishes pending Will per MQTT 5.0 §3.1.3.2.2) |

### 5.3 Wildcard Retained Messages

On `SUBSCRIBE(filter, options)` (honoring MQTT v5 `Retain Handling`: `0` = always send, `1` = send only if subscription did not previously exist, `2` = never send; throttled through `peer_receive_maximum` with deferred retained queuing):

1. **Exact Topic Filter (`sensors/room-1/temp`)**:
   - Single `KvStore::get(".../ret/norm/sensors/room-1/temp")` (1 RTT).
2. **Prefix + Tail `#` Filter (`sensors/room-1/#` or `#`)**:
   - Paginated ordered `scan_all_prefix(".../ret/norm/sensors/room-1/")` (unbounded pagination across arbitrarily large topic trees) + exact point check `"sensors/room-1"` (since `#` matches zero or more levels). Root `#` scans `ret/norm/` only, automatically excluding `ret/dollar/$SYS/...` per `[MQTT-4.7.2-1]`.
3. **Single-Level `+` Wildcard Filter (`sensors/+/temp` or `+/+/status`)**:
   - Each broker maintains a compact in-memory `RetainedTopicIndex` (topic names only, ~64 bytes/retained topic, hydrated on startup via paginated `scan_all_prefix` and kept synchronized via `MeshMsg::RetainedChanged`).
   - `RetainedTopicIndex::match_filter(filter)` resolves exact matching topic keys in microseconds, followed by `KvStore::batch_get` (reassembling `ret/chunk/*` if chunked) and filtering out expired messages (`expiry_at_ms <= now_ms`, lazily deleting expired keys + chunks).

### 5.4 Cross-Node ClientID Collision & Persistent Session Takeover

```mermaid
sequenceDiagram
    participant COld as Client (Old TCP)
    participant B1 as Broker 1 (Old Owner)
    participant KV as KvStore (TiKV)
    participant B2 as Broker 2 (New Owner)
    participant CNew as Client (Reconnect TCP)

    CNew->>B2: "CONNECT(client_id=dev-9, clean_start=false, session_expiry=3600)"
    B2->>KV: "Txn: read sess/lease/dev-9 (epoch=4, owner=B1, connected=true)"
    B2->>KV: "Txn Commit: write sess/lease/dev-9 (epoch=5, owner=B2), delete sess/by_broker/B1/.../dev-9, put sess/by_broker/B2/.../dev-9, cancel will/due"
    B2->>B1: "BrokerMesh KickSession(dev-9, new_epoch=5, 0x8E SessionTakenOver)"
    B1->>COld: "DISCONNECT(0x8E) + close socket (suppress old Will)"
    B2->>KV: "Scan sess/sub/dev-9/*, sess/cur/dev-9/*, sess/inflight/dev-9/*"
    B2-->>CNew: "CONNACK(session_present=true)"
    Note over B2,CNew: "Re-send inflight QoS 1/2 (dup=1), attach StreamTailer from ack_offset"
```

- **Strict Epoch Fencing**:
  - Every session mutation in `KvStore` (cursor advance, inflight insert/ack, Will fire, disconnect update) verifies `sess/lease/{client_id}.session_epoch == conn.session_epoch` inside its transaction (or checks fenced epoch before batch commit). Even if `Broker 1` experiences an asymmetric network partition or GC/scheduling stall before receiving `KickSession`, `Broker 1` can **never** overwrite `Broker 2`'s cursors or fire a stale Will.
- **Coalesced Cursor Checkpointing**:
  - Advancing `sess/cur/{client_id}/{stream_id}` on every single `PUBACK` would create 1 KV write per message. Instead, `SessionActor` buffers monotonic `ack_offset` updates in RAM and flushes them in a `100ms` / `64-packet` batch (and synchronously on graceful `DISCONNECT`). At worst, an abrupt broker crash replays `<= 100ms` of QoS 1 messages (`dup = 1`, compliant with `AtLeastOnce`) while QoS 2 duplicates are caught by packet-ID state.

### 5.5 Will Messages & Zero-Heartbeat Broker Crash Recovery

- **Graceful `DISCONNECT(0x00)`**:
  - Transactionally verifies `session_epoch`, deletes `will/data/{client_id}`, removes `sess/by_broker/{B}/{inc}/{client_id}`, and either deletes the session (`session_expiry_secs == 0`) or sets `connected = false, disconnected_at_ms = now` and inserts `sess/exp/{now + expiry_ms}/{client_id}`.
- **Abrupt Socket Close / Keep-Alive Timeout / `DISCONNECT(0x04)`**:
  - Transactionally verifies `session_epoch`.
  - Computes `effective_delay = min(will.delay_secs, session_expiry_secs)`:
    - `effective_delay == 0`: **publish-before-delete** — publishes the Will message via `PublishRouter` first (routing to both Kafka bound streams and MQTT subscribers, plus Retained if `will.retain == true`), and only deletes `will/data/{client_id}` + `will/chunk/*` after publish succeeds (retrying on crash/failure).
    - `effective_delay > 0`: writes `will/due/{now + effective_delay_ms}/{client_id} = session_epoch`. If the client reconnects to *any* broker before `fire_at_ms`, `CONNECT` bumps `session_epoch` and deletes the `will/due` marker. If the session expires first (`sess/exp`), the expiry sweeper fires any remaining pending Will per MQTT 5.0 §3.1.3.2.2 before cleaning up session state.
- **Anonymous Access Policy (`allow_anonymous` & `SecurityServices`)**:
  - Defaults to `allow_anonymous = true`; authentication/authorization run through shared `broker-core::security::SecurityServices` (`AllowAnonymousAuthenticator`, `StaticUserAuthenticator`, `AllowAllAuthorizer`, `StaticAclAuthorizer`, `AuditSink`), rejecting unconfigured credentials with `0x05` (v3.1.1 Not Authorized) / `0x87` (v5.0 Not Authorized) **before** acquiring a session lease or kicking any existing session, and rejecting invalid MQTT 3.1.1 flag combinations (`[MQTT-3.1.2-22]`).
- **Zero-Heartbeat Broker Crash Recovery (`SIGKILL` / Node Failure)**:
  - Idle MQTT clients do **not** send periodic lease-renewal writes to TiKV (enabling 1M+ idle IoT connections per cluster with near-zero background TiKV IOPS).
  - Instead, each broker already heartbeats a **single row** `(broker_id, incarnation_id)` in `BrokerRegistry` ([`components/broker-core/src/cluster.rs`](../../components/broker-core/src/cluster.rs)).
  - When `BrokerRegistry` detects that `(dead_broker_id, dead_incarnation)` has expired, the surviving controller broker (`BrokerRegistry::controller_id()`) scans `/{cluster}/sess/by_broker/{dead_broker_id}/{dead_incarnation}/`:
    - For each `client_id`, if `sess/lease/{client_id}` still matches `(dead_broker_id, dead_incarnation)` (meaning the client has not already reconnected to another pod), it transactionally marks `connected = false`, fires immediate Wills (or schedules `will/due`), schedules `sess/exp`, and deletes the `sess/by_broker` index entry.

---

## 6. Workspace Layout, Schema & Implementation Plan

### 6.1 Crate & Module Structure

```
lake-stream/
├── src/bin/
│   └── lake-broker.rs                     -- Initializes shared Arc<BrokerContext>, starts KafkaServer + MqttServer
└── components/
    ├── kv-store/                          -- NEW: Pluggable ordered transactional KV abstraction
    │   └── src/
    │       ├── lib.rs                     -- KvStore & KvTransaction traits, KvWriteOp, KvError
    │       ├── chunk.rs                   -- 64 KiB large-payload chunk splitter / reassembler (up to 256 MiB)
    │       ├── memory.rs                  -- Deterministic MVCC BTreeMap backend (unit & CI tests)
    │       └── tikv.rs                    -- Production TiKV backend (tikv-client gRPC + TLS)
    ├── broker-core/                       -- EXTENDED: Shared routing, AdaptiveTrieGeneralization & BrokerMesh
    │   ├── migrations/
    │   │   └── V1__broker_initial_schema.sql -- Updated in-place: mqtt_port/mesh_port + broker_atg_* tables
    │   └── src/
    │       ├── routing.rs                 -- Updated in-place: TopicFilter::matches enforces [MQTT-4.7.2-1] $ isolation
    │       ├── record_batch.rs            -- Updated in-place: typed CanonicalMessage + zero-alloc peek_canonical_topic
    │       ├── atg.rs                     -- AdaptiveTrieGeneralization (ArcSwap RAM trie + MySQL generalization)
    │       ├── mesh.rs                    -- BrokerMesh persistent TCP peer pool & MeshMsg codec
    │       ├── sub_router.rs              -- ClusterSubRouter ($-isolated TopicFilter -> BrokerBitSet)
    │       └── publish.rs                 -- Unified PublishRouter (Canonical home + Kafka/MQTT fan-out)
    ├── protocol-kafka/                    -- Refactored: symmetric listener over shared Arc<BrokerContext> + Produce hook
    └── protocol-mqtt/                     -- Stateless MQTT 3.1.1 & 5.0 wire server
        └── src/
            ├── lib.rs / server.rs         -- MqttServer accept loop, connection & byte semaphores, graceful drain
            ├── codec/                     -- Zero-copy bounds-checked MQTT v3.1.1 & v5.0 codec (`mod`, `decode`, `encode`, `tests`)
            ├── session.rs                 -- SessionActor loop, StreamOffsetWindow, pipelined QoS 0 queue, receive_maximum throttling
            ├── session/                   -- `lifecycle.rs` (CONNECT takeover, disconnect, offline replay) & `handlers.rs` (PUBLISH/SUB/UNSUB/ACK)
            ├── sub_trie.rs                -- LocalSubTrie + 0->1 / 1->0 refcount bridge + backpressure-aware fanout_local_reliable
            ├── tailer.rs                  -- Per-StreamId StreamTailerManager workers + offline catch-up cursor transition
            ├── retained/                  -- RetainedStore module (mod.rs, store.rs, codec.rs, scan.rs, tests.rs)
            ├── will/                      -- Will module (`mod.rs`, `record.rs`, `store/`, `work.rs`, `coordinator.rs`, `faults.rs`, `background/`)
            └── shared_sub.rs              -- $share/{group}/{filter} QoS 0 & rendezvous QoS 1/2 coordinator
```

### 6.2 Clean Breaking Refactorings & In-Place SQL Schema (`V1__broker_initial_schema.sql`)

Because the project is in active development, we apply breaking cleanups directly in place rather than layering compatibility shims or incremental `ALTER TABLE` migrations:

1. **Symmetric Multi-Protocol `BrokerContext` Lifecycle**:
   - Previously, `KafkaServer::start(config)` owned `BrokerContext::start` and the `/healthz` + `/metrics` HTTP server ([`components/protocol-kafka/src/server.rs`](../../components/protocol-kafka/src/server.rs)).
   - We invert this cleanly: `src/bin/lake-broker.rs` binds enabled TCP listeners (`kafka_port`, `mqtt_port`, `mesh_port`), constructs a single `BrokerContext::start(config, BoundBrokerPorts)` (which owns `BrokerRegistry`, `BrokerMesh`, `KvStore`, `AdaptiveTrieGeneralization`, `ClusterSubRouter`, `PublishRouter`, and the HTTP health/metrics endpoint), and passes `Arc<BrokerContext>` symmetrically into `KafkaServer::start(listener, ctx.clone())` and `MqttServer::start(listener, ctx.clone())`.
2. **In-Place `[MQTT-4.7.2-1]` `$`-Topic Isolation in `TopicFilter::matches`**:
   - Update `TopicFilter::matches` directly in [`components/broker-core/src/routing.rs`](../../components/broker-core/src/routing.rs) so any topic starting with `$` never matches a filter whose leading segment is `+` or `#`, making `BindingStore`, `ClusterSubRouter`, `LocalSubTrie`, and `RetainedTopicIndex` uniformly spec-compliant.
3. **In-Place MySQL Schema Updates ([`components/broker-core/migrations/V1__broker_initial_schema.sql`](../../components/broker-core/migrations/V1__broker_initial_schema.sql))**:
   - Edit `broker_node` directly in `V1__broker_initial_schema.sql` and append the `broker_atg_*` tables (matching `StreamId(pub u32)` -> `INT UNSIGNED` as used in `broker_partition`):

```sql
CREATE TABLE broker_node (
    broker_id      INT PRIMARY KEY,
    host           VARCHAR(256) NOT NULL,
    kafka_port     SMALLINT UNSIGNED NOT NULL DEFAULT 9092,
    mqtt_port      SMALLINT UNSIGNED NOT NULL DEFAULT 1883,
    mesh_port      SMALLINT UNSIGNED NOT NULL DEFAULT 9093,
    rack           VARCHAR(128) NOT NULL DEFAULT '',
    incarnation_id BIGINT UNSIGNED NOT NULL DEFAULT 0,
    last_heartbeat DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    state          TINYINT UNSIGNED NOT NULL DEFAULT 1,
    INDEX idx_state_hb (state, last_heartbeat)
);

CREATE TABLE broker_atg_node (
    node_id             BIGINT UNSIGNED NOT NULL PRIMARY KEY,
    namespace_root      TINYINT UNSIGNED NOT NULL, -- 0=Standard, 1=SystemDollar
    depth               SMALLINT UNSIGNED NOT NULL,
    exact_child_count   INT UNSIGNED NOT NULL DEFAULT 0,
    is_generalized      TINYINT(1) NOT NULL DEFAULT 0,
    updated_at          DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3)
);

CREATE TABLE broker_atg_branch (
    atg_epoch       BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
    parent_node_id  BIGINT UNSIGNED NOT NULL,
    branch_kind     TINYINT UNSIGNED NOT NULL, -- 1=ExactSegment, 2=GeneralizedWildcard, 3=TerminalStream
    segment         VARBINARY(512) NOT NULL,
    child_node_id   BIGINT UNSIGNED NOT NULL,
    UNIQUE KEY uk_atg_branch (parent_node_id, branch_kind, segment),
    KEY idx_atg_epoch (atg_epoch)
);

CREATE TABLE broker_atg_stream (
    route_hash      BIGINT UNSIGNED NOT NULL PRIMARY KEY,
    stream_id       INT UNSIGNED NOT NULL UNIQUE,
    route_pattern   VARCHAR(512) NOT NULL DEFAULT '',
    created_at      DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3)
);
```

### 6.3 Configuration Additions (`conf/lake-broker.toml`)

Credentials and TLS material follow [`AGENTS.md`](../../AGENTS.md) (injected via environment variables / secret mounts, never hardcoded, and redacted in `BrokerConfig`'s `Debug` implementation):

```toml
# MQTT & internal BrokerMesh listeners (0 disables listener)
mqtt_port = 1883
mesh_port = 9093
mqtt_max_packet_bytes = 16777216        # 16 MiB default (configurable up to 256 MiB)
mqtt_default_receive_maximum = 65535

# AdaptiveTrieGeneralization (ATG) stream density & generalization controls
atg_generalize_thresholds = [100, 10]
atg_min_extent_capacity = 262144        # 256 KiB per docs/stream-density.md
atg_max_extent_capacity = 16777216      # 16 MiB

# External Distributed KV Store ("memory" for local dev/CI, "tikv" for production)
kv_backend = "tikv"
tikv_pd_endpoints = ["127.0.0.1:2379"]
# Optional mTLS paths injected via environment / Secret mounts:
# tikv_ca_path = "/etc/lake-broker/tls/ca.pem"
# tikv_cert_path = "/etc/lake-broker/tls/cert.pem"
# tikv_key_path = "/etc/lake-broker/tls/key.pem"
```

---

## 7. Implementation Milestones & Verification Strategy

### 7.1 Phased Implementation Milestones

1. **Milestone 1 — `components/kv-store`**:
   - Implement `KvStore` / `KvTransaction`, `MemoryKvStore`, `TikvStore`, and `64 KiB` chunking helpers with unit tests covering MVCC conflict detection, prefix/range scans, and multi-megabyte chunk round-trips.
2. **Milestone 2 — `broker-core` `AdaptiveTrieGeneralization`, `BrokerMesh`, & `ClusterSubRouter`**:
   - Update `V1__broker_initial_schema.sql` and `TopicFilter::matches` in place, implement `AdaptiveTrieGeneralization` (with concurrent race tests verifying exact-before-generalized ordering), `peek_canonical_topic`, `BrokerMesh` persistent peer pool, `ClusterSubRouter` (`0 -> 1` / `1 -> 0` refcount + `5s` anti-entropy), and unified `PublishRouter`.
3. **Milestone 3 — Symmetric `BrokerContext` Bootstrap & Kafka -> MQTT Hook**:
   - Invert `BrokerContext::start` ownership out of `KafkaServer` so `src/bin/lake-broker.rs` constructs one `Arc<BrokerContext>` (owning health/metrics, `BrokerMesh`, and `KvStore`) shared symmetrically by `KafkaServer` and `MqttServer`, and wire `PublishRouter::on_kafka_produce` into `components/protocol-kafka/src/handlers/produce.rs`.
4. **Milestone 4 — `components/protocol-mqtt` Core Protocol & Stateful Engines**:
   - Implement MQTT 3.1.1 & 5.0 codec (including MQTT 5.0 `Reason String (0x1F)` diagnostics centrally enforced via `encode_packet_with_policy` / `write_packet_with_policy` to honor OASIS §3.1.2.11.7 `Request Problem Information (0x17)` and §3.1.2.11.4 `Maximum Packet Size (0x27)`), `SessionActor` (`CONNECT` cross-node takeover, QoS 0/1/2 state machines, Keep-Alive), `StreamTailer` (seamless offline catch-up -> live tail transition), `RetainedStore` (exact + `+`/`#` wildcard delivery), `WillCoordinator` (immediate, delayed, and dead-broker sweep), and `$share` subscriptions.
5. **Milestone 5 — End-to-End & Chaos Verification (`tests/mqtt/`, run via `cargo test --test mqtt`)**:
   - Multi-node test harness (`tests/mqtt/{helpers,unified_and_failover,review_regressions,exchange_forwarding}.rs`: `StreamManager` + 2 `ExtentNode`s + 2 stateless `lake-broker` pods + `MemoryKvStore` / optional TiKV container).

### 7.2 Verification Matrix

- **`AdaptiveTrieGeneralization` Invariant & Density Tests**:
  - Publish across 5,000 distinct `sensors/dev-{i}/temp` topics across 2 concurrent brokers with `atg_generalize_thresholds = [100, 10]`; verify total provisioned LakeStream streams stays `<= 12` (`10` exact + `1` generalized `+` stream) and pre-threshold `dev-0..dev-9` strictly preserve per-topic offset order.
  - Verify `$SYS/...` never matches `+` or `#` subscriptions (`[MQTT-4.7.2-1]`).
- **Cross-Protocol Interoperability Tests**:
  - Kafka `Produce` (uncompressed, `lz4`, `zstd`) to `devices.v42.cmd` -> received live by MQTT v3.1.1 & v5.0 subscribers on `devices/v42/cmd`, `devices/+/cmd`, and `devices/#` connected to a *different* `lake-broker` pod.
  - Kafka `Produce` while an MQTT Persistent Session (`clean_start = false`) is disconnected -> replayed in order when the MQTT client reconnects to a *different* `lake-broker` pod.
  - MQTT QoS 0/1/2 `PUBLISH` to `orders/created` -> consumed via Kafka `Fetch` on `orders.created` with intact payload, timestamp, and headers.
- **Stateless Failover & Lifecycle Tests**:
  - **Cross-Node Takeover**: Connect `client-1` on `Broker 1` with Will configured -> connect `client-1` on `Broker 2` -> verify `Broker 1` closes old socket with `0x8E Session taken over` **without** firing old Will, and inflight QoS 1/2 packets resume on `Broker 2`.
  - **QoS 2 Failover Dedup**: Inject disconnect after `PUBREC` on `Broker 1`, reconnect `client-1` to `Broker 2`, resend `PUBLISH(dup=1)` + `PUBREL` -> verify exactly **1** record exists in LakeStream.
  - **Broker Crash Will Sweep**: Abruptly stop `Broker 1` (`SIGKILL` simulation / heartbeat expiry) while `client-2` holds a registered Will -> verify `Broker 2` sweeps `sess/by_broker` and publishes `client-2`'s Will message exactly once.
  - **Wildcard Retained**: Publish retained messages (including a `256 KiB` chunked payload and an `$SYS` retained message) on `Broker 1` -> subscribe with `sensors/+/temp` and `#` on `Broker 2` -> verify exact wildcard matches, chunk reassembly, and `$SYS` exclusion.

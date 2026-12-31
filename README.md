# Lake Stream

[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)

A high-performance, replicated in-memory and object-storage system built in Rust, serving **both append-only streaming (Kafka, MQTT, native streams) and ordered distributed KV** from one shared Lake Stream extent and S3 tier.

## Motivation

Traditional message brokers and transactional KV stores rely on cloud block storage for durability. Block storage is expensive at scale. Object storage (S3) is orders of magnitude cheaper per GB but has higher latency and lower IOPS. Lake Stream bridges this gap by maintaining a **replicated in-memory + optional local journal layer** for hot data and flushing to S3 for cold storage, drawing architectural inspiration from [Windows Azure Storage (WAS)](https://dl.acm.org/doi/10.1145/3297858.3304053), [Alibaba Pangu 2.0](docs/papers/fast23-li-qiang_more.pdf) (FAST '23), and [Facebook Tectonic](https://www.usenix.org/conference/fast21/presentation/pan) (FAST '21) — implementing both the **Stream Layer** (replicated append-only extents) and a WAS-style **Partition Layer** (range-partitioned SlateDB LSM trees over Lake Stream WALs and S3 SSTs).

## Key Highlights

### Pipelined Group Commit

The core storage engine uses a **pre-allocated contiguous arena** with a **pipelined group commit** pattern:

- **Leader election** via `AtomicU64::fetch_add` — the first writer becomes the active writer (leader); concurrent writers delegate their payloads to the leader via a lock-free channel.
- **Single-writer append** — the leader uses plain `load`/`store` on cursors (no contention, no spin-wait), then batch-drains all queued follower payloads, amortizing synchronization cost across the group.
- **No cache-line bouncing** — followers push to an unbounded channel and return immediately; only the leader touches arena cursors.
- **Universal 16-byte variable-stride entry format (`ENTRY_HEADER_SIZE = 16`)** — `[payload_len: u32 BE][timestamp_ms: u64 BE][offset_span: u32 BE][payload]` shared identically across `AppendBatch`, `Extent` arenas, `ForwardBatch`, `ReadResp`, and S3 SST Data Blocks, storing both stride-1 MQTT/native records (`offset_span = 1`) and opaque Kafka `RecordBatch`es (`offset_span = lastOffsetDelta + 1`) zero-copy without decompression.
- **Per-stream `TimestampType` (`LogAppendTime` vs `CreateTime`)** — enforces server-assigned monotonic timestamps or verbatim client timestamps (including Unix epoch `0` and out-of-order values) with exact first-match `ListOffsets` / `lookup_timestamp` semantics via O(1) `first_timestamp_ms` shortcuts and consistent-snapshot `SeekTimestamp`.
- **Interleaved 4 KiB byte-sparse dual index (`SparseExtentIndex`)** — heap-allocated `Box<[(AtomicU64, AtomicU64)]>` (32 KiB for 8 MiB extents, 1 MiB max for 256 MiB extents, 1 ns `reset()`, zero `mmap`/VMAs) serving floor-aligned offset lookups (`O(log S)` + `<= 4 KiB` walk, `0` scan steps for `>= 4 KiB` batches) and lock-free timestamp lookups (`O(log S)` when monotonic, `<= 2` spans / `<= 8 KiB` worst-case scan under out-of-order `CreateTime`).
- **Bounded zero-copy reads & isolated `unsafe` boundary (`extent/arena.rs`)** — `Extent` is split into a lock-free read-only handle (`Extent`: `Clone + Send + Sync`, zero `Mutex`) and an exclusive writer (`ExtentWriter`: `Send`, `!Sync`, owning the incremental `crc32fast::Hasher` with zero locking). All raw demand-paged allocation and `OwnedArenaSlice` views (strictly bounded to `[start..end) <= committed_bytes`, never aliasing unwritten tail bytes) are encapsulated inside `extent/arena.rs` — the sole `unsafe` module in the workspace — with `Arc::get_mut` (`Acquire`) exclusivity enforced before arena recycling (`ExtentWriter::reset()`). Supports `max_offset` / `max_bytes` byte-budgeted reads (`ClusterClient::read_bytes`).
- **RocksDB-style v4 SST S3 flush** — sealed extents are encoded into byte-targeted `128 KiB` Data Blocks (auto-bypassing compression for incompressible/pre-compressed payloads; `zstd`/`lz4`/`none`) with 5-byte block trailers, dual sparse indices (`OffsetIndexBlock` + per-block max `TimeIndexBlock`), and a fixed 128-byte EOF footer enabling 1-IOPS suffix prefetch and bounded cold reads/lookups (`<= 1`–`2` Data Block GETs). Multipart upload for large extents (parallel part uploads with per-part retry).
- **Per-stream `StorageClass` (`Memory` / `S3` / `JournalS3`)** — `Memory` (0: ephemeral RAM, evicts on cache limit), `S3` (1, default: replicated RAM + durable S3 flush), or **`JournalS3` (2: financial-grade `RPO = 0`)** backed by a standalone `io_uring` ring-buffer journal (`components/journal`: `WriteFixed` + `O_DIRECT` + `RWF_DSYNC`, SIMD `crc-fast` CRC32C, dual ping-pong 4 KiB superblocks) on Primary `ExtentNode`s with **zero overhead on `Memory`/`S3` streams and Secondaries**, lazy `InitExtent` on first append, and **proactive 80% high-watermark tail seal-and-flush reclamation** (`SealReason::JournalReclaim`) so quiet streams flush to S3 before ring wrap (see [docs/plan/storage-class-journal-s3.md](docs/plan/storage-class-journal-s3.md) and [docs/plan/journal-proactive-reclaim.md](docs/plan/journal-proactive-reclaim.md)). S3 backpressure redirects writes to healthy nodes when flush is blocked.

### Broadcast Replication

Configurable replication factor (default RF=2) with quorum-based durability:

- **Primary** is the sole append acceptor, assigning monotonic sequence numbers and broadcasting to all Secondaries in parallel (O(1) hop latency).
- **Secondaries** return cumulative watermark ACKs.
- **Quorum ACK**: Primary waits for a quorum (itself + `RF/2` secondaries) before ACKing clients, tolerating minority failures.
- **Deferred ACK** via per-connection channels for efficient async notification.
- **Lock-free single-writer stream pipeline & zero per-stream locks** -- zero `Mutex` or `RwLock` on Primary append, Secondary replicate, watermark, or read hot paths. Key techniques:
  - `papaya::HashMap` with Fibonacci-mixed `IdentityBuildHasher` (epoch-based reclamation) for lock-free stream, `forward_quarantine`, and `sealed_epochs` lookups
  - Per-stream `StreamWriterCell` (`in_flight: AtomicU64` + `UnsafeCell<StreamWriterState>` gated by `LeaderGuard` / `OwnedLeaderGuard`) owning `!Sync` `ExtentWriter`s, `extent_pool`, and `ProducerStateTable` — routing Primary appends, Secondary `Forward*`, control `StreamOps` (`SealPrepare`/`SealCommit`/`RegisterExtent`/`Delete`), and background housekeeping (`InstallStandby`/`MarkExtentFlushed`/`EvictExpiredFlushed`/`Shutdown`) through a single lock-free pipeline with zero-alloc inline fast paths (`prev == 0`)
  - Unified immutable `ArcSwap<StreamView>` snapshots (zero atomic RMWs on `Read`, `QueryOffset`, `LookupTimestamp`, `s3_flusher`, and single-load hot-path metadata access), with `StreamView` swapped before eviction pooling and allocation-time `can_recycle()` arena reuse eliminating steady-state `256 MiB` `mmap`/page-fault churn
  - Lock-free `AckQueue` (atomic per-secondary watermark slots + wait-free `quorum_offset` + flat-combining `drainer_in_flight` consumer + non-blocking sweeper) and `ArcSwap`-backed `DownstreamPool` shard map
  - Lock-free `ArenaBudget` (`AtomicU64` CAS with RAII `ArenaReservation`) enforcing hard `max_memory_bytes` only on extent allocation/drop (zero per-record overhead)
  - `crossbeam_channel` for lock-free `PendingAck` handoff from append leader to watermark reader
  - Byte- and frame-bounded `DownstreamSender` (`4,096` frames / `32 MiB` per shard with RAII byte accounting) to bound slow-secondary replication memory under RF≥3
  - Fixed `[AtomicU64; MAX_SECONDARIES]` slots with pre-resolved `u8` secondary indices for zero-allocation, wait-free watermark processing

### Seal-and-New

Inspired by WAS, **epochs** are sealed while **extents** transition through three lifecycle states: **Mutable -> Immutable -> Flushed**.

- **Consistency** is resolved on the immutable extent / sealed epoch (backward-looking).
- **Availability** is provided by the new mutable extent (forward-looking).
- The system never blocks writes to achieve consistency.
- Triggers include size threshold, time interval, node failure, arena-full (with a two-stage backpressure grace period before failover), or proactive `JournalS3` ring high-watermark reclamation (`SealReason::JournalReclaim`).

### Why Rust?

The storage service runs as a dedicated Rust process:

- **No GC pauses** -- gigabytes of in-memory message data would cause GC stop-the-world events stalling replication ACKs.
- **Zero-copy I/O** -- `bytes::Bytes` reference-counted buffers enable zero-copy broadcast replication.
- **Precise memory control** -- hard memory budget enforced without VM overhead.

### Custom TCP Wire Protocol

A length-field binary protocol carrying FlatBuffers metadata (`[frame_length: u32 BE][metadata_length: u32 BE][flatbuffer_metadata][binary_bulk_payload]`) with zero-copy scatter-gather (`writev`) transmission and native batching (`AppendBatch` / `AppendBatchAck`, `ForwardBatch`). Covers data path (APPEND, READ, SEAL), replication (FORWARD, WATERMARK), lifecycle (CONNECT, HEARTBEAT, REGISTER_EXTENT), and cluster management.

### Unified Multi-Protocol Broker: Kafka, MQTT & SQS (`lake-broker`)

Lake Stream includes a **unified multi-protocol broker (`lake-broker`)** implementing **Apache Kafka (`:9092`)**, **MQTT 3.1.1 / 5.0 (`:1883`/TLS/WS/WSS)**, and opt-in **SQS HTTPS (`:9324`)** over a single shared `Arc<BrokerContext>` with a mandatory PM-managed embedded `PartitionServer` + routed `PartitionClient` (see [docs/plan/unified-broker-kafka.md](docs/plan/unified-broker-kafka.md), [docs/plan/kafka-idempotent-producer.md](docs/plan/kafka-idempotent-producer.md), [docs/plan/unified-broker-mqtt.md](docs/plan/unified-broker-mqtt.md), [docs/plan/mqtt-metadata.md](docs/plan/mqtt-metadata.md), [docs/plan/mqtt-exchange-forwarding-kafka.md](docs/plan/mqtt-exchange-forwarding-kafka.md), and [docs/plan/protocol-sqs.md](docs/plan/protocol-sqs.md)):

- **Kafka wire APIs (`protocol-kafka`):** `Produce` (v3–v12, `acks=-1/0/1`), `InitProducerId` (v0–v5), `Fetch` (v4–v13, long-polling via `PartitionNotifier` + `< 1 ms` cross-broker `PartitionHwmAdvance` wakeup + KIP-74 byte budgeting), `ListOffsets` (v1–v9, `EARLIEST`/`LATEST`/timestamp), `Metadata` (v0–v12, including stateless VIP/NLB mode), `ApiVersions` (v0–v4, KIP-511), Admin (`CreateTopics`, `DeleteTopics`, `DescribeConfigs`, `AlterConfigs` v0–v2, `IncrementalAlterConfigs` v0–v1), and Classic Consumer Groups (`FindCoordinator`, `JoinGroup`, `SyncGroup`, `Heartbeat`, `LeaveGroup`, `OffsetCommit`, `OffsetFetch`, `DescribeGroups`, `ListGroups` with MySQL persistence & VIP coordinator forwarding).
- **Native Idempotent Producer Support (Kafka 3.0+/4.x out-of-the-box):** Stateless brokers allocate globally monotonic `producer_id`s in 1,000-ID MySQL blocks (`broker_producer_id_block`) and enforce per-connection FIFO enqueue ordering (`ProduceEnqueueGate`) without sacrificing 1-RTT pipelining. Per-stream 5-batch sequence/epoch deduplication (`ProducerStateTable`, modulo-`2^31` `i32::MAX -> 0` wraparound, KIP-360 client epoch bumps with multi-epoch fallback-seal rollback, and quorum-gated duplicate ACKs under `RF >= 2`) executes natively on the Primary `ExtentNode` and transfers cleanly across `Seal-and-New` failovers via `stream.producer_state` and `RegisterExtent` — keeping `lake-broker` 100% stateless with zero steady-state throughput/latency overhead.
- **Zero-SQL MQTT 3.1.1 & 5.0 (`protocol-mqtt`):** Custom bounds-checked zero-copy codec (including MQTT 5.0 `Reason String (0x1F)` diagnostics honoring OASIS §3.1.2.11.7 `Request Problem Information (0x17)` and §3.1.2.11.4 `Maximum Packet Size (0x27)`), QoS 0/1/2 (pipelined QoS 0 forwarding + quorum QoS 1 + reserve-before-append 3-stage QoS 2 failover dedup), `$`-isolated `+`/`#` wildcard & `$share/{group}/{filter}` subscriptions, `AdaptiveTrieGeneralization` (`ATG`) bounding LakeStream stream density for millions of dynamic MQTT topics (`atg/{route_hash:016x}`), two-tier broker-aggregated `ClusterSubRouter` + persistent `BrokerMesh` (`:9093`) with live-incarnation fencing and verified CRC32 anti-entropy, and **zero-SQL Partition KV state (`NS 1..=6` on table `1`)** covering retained messages (`NS_NORMAL = 1`, `NS_SYSTEM = 2`), Will bodies/progress (`NS_WILL = 3`), sessions/Will decisions/children (`NS_SESSION = 4`), `$share` cursors (`NS_SHARE_CURSOR = 5`), and self-healing discovery/wake indexes (`NS_INDEX = 6`) — zero `broker_mqtt_*` SQL tables.
- **Opt-in SQS HTTPS (`protocol-sqs`):** AWS SQS 2012-11-05 Standard, FIFO, and DLQ queues over JSON 1.0 and opt-in Query/XML with SigV4 authentication and independent `/readyz/sqs` admission. Uses a dedicated PM-managed KV table (default `20`, `JournalS3` RF ≥ 3) and private queue payload streams, completely isolated from Kafka/MQTT topics and SQL metadata (see [deploy/helm/lake-stream/SQS.md](deploy/helm/lake-stream/SQS.md)).
- **Zero-Bridge Cross-Protocol Routing (Kafka <-> MQTT):**
  - **1:1 Shared Stream Mapping (`home.room.23` <-> `home/room/23`)**: Kafka `Produce` delivers directly to live/wildcard/`$share` and offline persistent MQTT subscribers, and MQTT `PUBLISH` (`QoS 0/1/2`) writes directly to the same LakeStream partition stream readable by Kafka consumers in `< 1 ms`.
  - **Exchange-Like Multi-Filter Forwarding (`mqtt.bindings` & `mqtt.partition.key`)**: Bind one or multiple MQTT wildcard filters (`+`/`#`) to any Kafka topic via Kafka `CreateTopics` / `AlterConfigs` / `IncrementalAlterConfigs` / `DescribeConfigs` or `lsctl binding`, with per-topic deduplication, concurrent multi-topic fan-out, and configurable partitioning (`topic`, `client_id`, `round_robin`).
- **[Single-extent append contract](docs/plan/record-batch-no-split.md):** Kafka Produce accepts one encoded batch per partition (`max.message.bytes`, error 10). Each explicit native batch must fit a fresh extent including all 16-byte entry headers; an oversized submission fails without committing a prefix. Submit independent batches explicitly when a larger workload needs several extents.
- **Zero-decompression `RecordBatch` v2 pass-through (`broker-core`):** Validates `magic == 2`, producer headers, and hardware-accelerated `CRC32C` without decompressing (`none`, `gzip`, `snappy`, `lz4`, `zstd`), stores each Kafka `RecordBatch` as a single variable-stride Lake Stream entry (`offset_span = lastOffsetDelta + 1`, `1` for MQTT), and patches only `baseOffset`/`leaderEpoch` (plus `maxTimestamp` under `LogAppendTime`) on `Fetch`.
- **Standard client compatibility:** Verified end-to-end with unmodified stock Apache Kafka Java SDK (`3.7.1`, `4.3.1`, `4.4.0`), `confluent-kafka` (`AdminClient`, idempotent `KafkaProducer`, `KafkaConsumer`), Eclipse Paho MQTT v3.1.1 & v5.0, `rumqttc`, and AWS SDK SQS clients (Boto3, JS, Java, CLI).

### Ordered Distributed KV & Partition Layer (WAS Model)

Built directly atop the Stream Layer, Lake Stream provides an **internal ordered distributed KV engine** modeled on the Windows Azure Storage (WAS) Partition Layer (see [docs/plan/partition-layer.md](docs/plan/partition-layer.md), [components/broker-kv/README.md](components/broker-kv/README.md), and [components/slatedb-wal/README.md](components/slatedb-wal/README.md)):

- **Ordered Object Tables & Atomic Groups (`partition-api`):** Escaped, order-preserving binary key encoding for `(TableId, Namespace, PartitionKey, RowKey)` with non-overlapping `RangePartition`s, single-group atomic `write_batch` / CAS (`put_if_absent`, `compare_and_set`, `delete_if_version`), monotonic range revisions, absolute millisecond TTLs, and group-local idempotency receipts.
- **Independent Partition Manager (`partition-manager`):** Pluggable **MySQL / OceanBase** or **OpenRaft + RocksDB** metadata control plane with transparent follower-to-leader forwarding over FlatBuffers RPC, PM-owned `[[tables]]` layout bootstrap and automatic PS enrollment/placement, controlled range handoff (`BeginMove -> Drain/L0-Flush -> Release -> Claim -> WAL-Seal/Replay -> Ready`), **automatic PS failover with pre-open two-store fencing** (enabled by default; leader-only reconciler over session-scoped `PsHeartbeat`s, `grant_expiry_wait_ms` serving-grant expiry, SM durable `FenceWalWriter` `writer_token` enforced on every ExtentNode append path for `JournalS3` and intact `S3`, and conditional SlateDB writer + compactor epoch claims; see [docs/plan/automatic-ps-failover.md](docs/plan/automatic-ps-failover.md)), explicit manual fallback (`ConfirmIsolation`), and `RangeBalancer` load-driven whole-range reassignment.
- **Mandatory Embedded Partition Server & SlateDB over LakeStream WAL (`partition-server`, `slatedb-wal`):** Every `lake-broker` automatically enrolls its embedded `PartitionServer` with PM (owning zero local ranges is healthy). Each hosted `RangePartition` runs a dedicated SlateDB LSM tree backed by a private LakeStream WAL stream (`JournalS3` or `S3`) and S3 SSTs/manifests. Features **zero-linger group commit** (coalescing up to 128 concurrent writes / 1 MiB into one atomic `WriteBatch` & WAL frame with strict in-wave CAS isolation and receipt dedup), **lock-free `DurabilityLevel::Remote` reads**, dirty-only periodic L0 memtable flushes (`l0_flush_interval_secs = 300s`), and WAL recovery/replay from `manifest.replay_after_wal_id + 1` (compatible with StreamManager age-based retention).
- **Zero-Copy Routed Client (`broker-kv`):** Cached partition map (`0` PM round trips on warm paths), direct exact-owner local dispatch, and **full-duplex multiplexed TCP lanes** carrying zero-copy FlatBuffers (`partition.fbs`, `"LPKV"`) authenticated with `aws-lc-rs` hardware-accelerated HMAC-SHA256 (x86_64 SHA-NI/AVX2 & ARMv8 Crypto Extensions), zero-copy payload slicing, parallel cross-range `multi_get`, and bounded multi-range scans.
- **Protocol Consumers (MQTT & SQS):** MQTT stores all retained, Will, session, shared-cursor, and discovery-index state across `NS 1..=6` on table `1` (zero `broker_mqtt_*` SQL tables); SQS stores queue directory, incarnation, and wake-hint state on dedicated table `20` with private RF3 `JournalS3` payload streams.

## Architecture

```
                      ┌─────────────────────────────────────────────────────────────────────┐
                      │                       Lake Stream (Rust)                            │
                      │                                                                     │
  ┌──────────┐ Kafka  │   ┌────────────────────────┐   ┌──────────────┐   ┌──────────────┐  │   ┌────────┐
  │  Kafka   │───────►│   │      lake-broker       │──►│   Stream     │   │    Extent    │  │   │        │
  │  Client  │  :9092 │   │ Kafka + MQTT + SQS +   │   │   Manager    │──►│    Node(s)   ├──┼──►│  S3    │
  └──────────┘        │   │ Mesh + broker-kv +     │   │ (MySQL/Raft) │   │ (in-memory + │  │   │ (SSTs, │
  ┌──────────┐ MQTT   │   │ mandatory embedded PS  │   └──────▲───────┘   │  JournalS3)  │  │   │ extents│
  │  MQTT    │───────►│   │ (SlateDB: MQTT/SQS KV) │          │           └──────▲───────┘  │   │  cold) │
  │  Client  │  :1883 │   └───┬────────────┬───────┘──► streams + WALs ──────────┤          │   └───▲────┘
  └──────────┘        │       │            │                  │                  │          │       │
  ┌──────────┐ SQS    │       │            ├──────────► Partition Manager (MySQL/Raft)      │       │
  │  SQS     │───────►│───────┘            │            (tables, enroll, leases, handoff)   │       │
  │  Client  │  :9324 │       │            │                                                │       │
  └──────────┘        │       │            │                                                │       │
  ┌──────────┐ Native │       │            │                                                │       │
  │  Native  │───────►│───────┼────────────┴──────────────────┘ (metadata) / (data) ────────┤       │
  │  Client  │  TCP   │       │                                                             │       │
  └──────────┘        │       ├───────────────────────► SlateDB SSTs & manifests ───────────┼───────┘
                      │       └───────────────────────► MySQL / OceanBase (Broker Registry, │
                      │                                 Catalog, Bindings, ATG, Kafka Grps) │
                      └─────────────────────────────────────────────────────────────────────┘
```

- **Kafka Client -> `lake-broker` (`:9092`)**: Standard Kafka TCP protocol (`InitProducerId`, `Produce`, `Fetch`, `ListOffsets`, `Metadata`, Admin + `AlterConfigs`/`IncrementalAlterConfigs`, Classic Consumer Groups); stateless brokers translate partitions to Lake Stream `StreamId`s and pass `RecordBatch` v2 frames straight through without decompression.
- **MQTT Client -> `lake-broker` (`:1883`)**: MQTT 3.1.1 & 5.0 over TCP/TLS/WS/WSS; brokers share `BrokerContext` with Kafka, coordinate peer subscriptions/takeovers/wakeups over `BrokerMesh` (`:9093`), store durable messages in LakeStream (`t/{topic_id}/p/{p}` or `atg/{route_hash}`), and store **all MQTT metadata (retained, Wills, sessions, shared cursors, discovery indexes) in the Partition KV layer** (`NS 1..=6` on table `1`, zero `broker_mqtt_*` SQL tables).
- **SQS Client -> `lake-broker` (`:9324`, opt-in HTTPS)**: AWS SQS Standard/FIFO/DLQ queues over JSON 1.0 and Query/XML with SigV4 auth; uses dedicated Partition KV table `20` and private `JournalS3` RF3 payload streams, independent of Kafka/MQTT topics and SQL.
- **`lake-broker` (`broker-kv` / embedded `PartitionServer`) -> Partition Manager (`:7900`)**: Automatic per-boot PS enrollment, managed table layout discovery, serving-grant renewal, and controlled/fenced range transfers (warm KV data paths bypass PM completely).
- **Client / `lake-broker` / `slatedb-wal` -> Stream Manager (`:9800`)**: Metadata operations (create/describe/delete streams, seal extents).
- **Client / `lake-broker` / `slatedb-wal` -> Extent Node (`:9801`)**: Data operations (append, read) for both message streams and private SlateDB WAL streams.
- **Stream Manager -> Extent Node**: Extent allocation, seal commands, heartbeat monitoring.

```
  Broadcast Replication (RF=2):

       ┌─────────────┐   broadcast    ┌─────────────┐
       │  ExtentNode │───────────────►│  ExtentNode │
       │  (Primary)  │                │ (Secondary) │
       └──────┬──────┘                └──────┬──────┘
              │◄─────────────────────────────┘
              │       watermark ACK
        S3 Flusher
              │
        ┌─────▼─────┐
        │  S3 Bucket │
        └───────────┘
```

### Process Types

- **`lake-broker` (Unified Broker)** -- Multi-protocol server (optional Kafka `:9092`, optional MQTT 3.1.1/5.0 `:1883`/TLS/WS/WSS, opt-in SQS HTTPS `:9324`, `BrokerMesh` `:9093`, health/metrics `:9812`) backed by `broker-core`, `protocol-kafka`, `protocol-mqtt`, `protocol-sqs`, `broker-kv`, and a **mandatory embedded `PartitionServer`** (`:7921`) enrolled automatically with `partition-manager`. Persists broker membership, topics, bindings, ATG, sub-routes, and Kafka consumer groups in MySQL / OceanBase, stores all MQTT metadata (`NS 1..=6`) and SQS queue state in the Partition KV layer, routes streams to Lake Stream `ExtentNode`s with zero-decompression `RecordBatch v2` pass-through, and supports zero-bridge Kafka <-> MQTT delivery.
- **`partition-manager` (Partition Manager)** -- Independent WAS-style control plane for ordered KV range partitions (`:7900`), backed by either MySQL / OceanBase or an independent OpenRaft + RocksDB consensus group with transparent follower-to-leader forwarding. Manages table layouts, PS registrations, serving leases, controlled range handoffs (`BeginMove`/`Release`/`Claim`/`Ready`), crash isolation confirmation (`ConfirmIsolation`), and load-driven whole-range balancing (`RangeBalancer`).
- **Extent Node** -- Holds in-memory extent replicas, participates in broadcast replication, serves APPEND/READ requests for both message streams and private SlateDB WAL streams. Primary runs background S3 flusher for sealed extents (multipart upload for large objects, indefinite retry with exponential backoff capped at 30s, S3 HEAD check on retry to skip if peer already uploaded) and broadcasts ForwardFlushed to secondaries for coordinated eviction. On Primary outage, SM sends `FlushExtent` to ALL secondaries for concurrent upload (S3 PUT idempotent), maximizing data durability. Per-stream StorageClass controls flush behavior (`Memory`, `S3`, or `JournalS3`). S3 backpressure blocks new extent creation when flush is stalled, redirecting clients to healthy nodes via seal.
- **Stream Manager** -- Single-Leader metadata coordinator (`SmRequestRouter` forwarding Follower frames over `raft_port`) with pluggable metadata backends (`mysql` for MySQL / OceanBase, or `raft` for embedded OpenRaft 0.10 + RocksDB). Serializes mutating per-stream lifecycle operations via a zero-idle-memory `StreamGate`, persists an explicit two-axis `epoch_transition` state machine (`ActivationState::{NotApplicable, Pending, Ready, Superseded}` and `Phase2State::{NotApplicable, Pending, Committed}`), and follows a Kubernetes-style declarative controller model for `CreateStream` (`Epoch(0)` spec -> `StreamController`) and `IsolateNode`/`UnisolateNode` (`Draining + drain_mode` -> `NodeController`), alongside `GcController` for stale S3 flush delegation and metadata retention pruning.

## Architectural Comparison (vs. WAS, Alibaba Pangu 2.0, Facebook Tectonic)

Lake Stream borrows proven streaming-storage primitives from **WAS** (append-only extent streams & seal-and-new), **Alibaba Pangu 2.0** (majority-quorum tail-latency hedging, non-stop writes, hedged/backup reads, zero-copy FlatBuffers-like data path), and **Facebook Tectonic** (metadata/storage disaggregation and multi-tenant extent placement), while intentionally trading local SSD durability for a **pure volatile RAM + S3** tier.

| Dimension | WAS / Pangu 2.0 / Tectonic | Lake Stream |
|---|---|---|
| **Storage node durability** | Local SSD/disk-backed storage nodes; in-place restarts preserve chunks on disk. | **Pure volatile RAM + S3** by default (`StorageClass::S3`/`Memory`), plus opt-in per-stream **`StorageClass::JournalS3`** (Primary-only `io_uring` `WriteFixed` + `O_DIRECT` + `RWF_DSYNC` local ring-buffer journal surviving simultaneous full-cluster power loss with `RPO = 0`, zero overhead on non-journal streams). Volatile restarts are detected via per-process `incarnation_id` and fail closed (`UnknownStream`) on seal unless recovered from journal. |
| **Replication & tail latency** | **WAS**: fail-stop chain replication. **Tectonic**: client-driven parallel replication / RS erasure coding. **Pangu 2.0**: heavyweight client-driven majority-quorum **Chasing** (`2/3` writes buffered in client RAM), **Non-stop write**, and **Backup (hedged) reads**. | **Thin-client Primary-driven broadcast majority quorum** (`RF=3` ACKs on `Primary + 1 of 2 Secondaries`, 1× client→Primary upload instead of 3× client fan-out) + **hedged multi-replica reads** (`ClusterClient::read`). |
| **Extent creation & rollover** | Master allocates every extent/chunk and persists the sealed length before the next chunk opens (Pangu prefetches chunks speculatively). | **Local ~10 µs within-epoch rollover** (zero append stall) with **off-path quorum-gated seal & S3 flush** (`PendingSealBarrier` ensures every `Immutable`/`Flushed` row exists on a write quorum). |
| **Replica initialization** | Eager replica open across all participating storage nodes before writes begin. | **Declarative `CreateStream` (`Epoch(0)` spec) + parallel eager `RegisterExtent`** (`join_all`, 1 cold-path RTT) across Primary + all Secondaries driven by `StreamController` before flipping `epoch_transition` to `ActivationState::Ready`; `ForwardInitExtent` restricted strictly to within-epoch rollovers. |
| **Control plane & cold tier** | Single-owner Paxos/Raft master state machine + background erasure coding over disk-durable chunks. | **Single-Leader Stream Manager (`mysql` or embedded OpenRaft + RocksDB)** with per-stream `StreamGate`, Kubernetes-style `ControllerManager` (`NodeController`, `StreamController`, `GcController`), and causal request-response lifecycle RPCs (`UpdateExtentImmutable → Ack → s3_flusher → UpdateExtentFlushed → Ack → ForwardFlushed → Ack`). |

See [docs/arch-comparison.md](docs/arch-comparison.md) for the full design trade-off analysis, historical corner cases eliminated by the structural simplification, and verification summary.

## Performance

Measured on `Intel Xeon Platinum 8255C @ 2.50 GHz` (16 vCPU, Linux x86_64, `tikv-jemallocator`, FlatBuffers RPC framing, per-core `quanta` RocksDB-style metrics with opt-in `tracing`).

### Micro-benchmark (`ExtentNodeStore::handle_frame`, RF=1, single-threaded)

`cargo bench -p extent-node --bench store_append` (full lock-free `handle_frame(Append)` path on `v0.24.0` with `StatsLevel::Standard` per-core `quanta` histograms active: `papaya` stream & `sealed_epochs` lookup, single `ArcSwap<StreamView>` load, `StreamWriterCell` leader election, universal 16-byte arena write via `ArenaWriter::write_stamped_entry`, interleaved `SparseExtentIndex`, contiguous PCLMULQDQ SIMD CRC32, and `AppendAck` creation):

| Payload | Latency (median) | Throughput (ops/s) | Throughput (MiB/s) |
|---------|------------------|--------------------|--------------------|
| 64 B | **1.01 µs** *(955 ns w/ metrics off)* | **~991k ops/s** | 60.5 MiB/s |
| 256 B | **1.05 µs** | **~952k ops/s** | 232.4 MiB/s |
| 1 KiB | **1.50 µs** | **~668k ops/s** | 651.9 MiB/s |
| 4 KiB | **2.28 µs** | **~439k ops/s** | **1.68 GiB/s** |

### End-to-end Loopback (`pipeline_append` & `concurrent_multi_stream`, RF=2 broadcast replication)

`RUST_LOG=warn cargo bench --bench pipeline_append` — sustained loopback TCP runs on `v0.24.0` (lock-free single-writer stream pipeline; `concurrent_multi_stream` from `9a01e1b`): 4 senders, 16 in-flight per sender (64 total in-flight), RF=2 (`StorageClass::Memory`), `cache_extents=4`, 8x adaptive extent growth (8→64→256 MiB), 0 errors, 0 reconnects:

| Benchmark | Payload | Run | Steady / Active Avg Throughput | Peak Interval | Avg Latency | p99 | p99.9 | Steady Max |
|-----------|---------|-----|--------------------------------|---------------|-------------|-----|-------|------------|
| `pipeline_append` (4×16) | **1 KiB** | 30s | **333k–348k ops/s (325–339 MB/s)** steady *(120s pre-metrics: `351k–359.5k`)* | **347,626 ops/s (339.5 MB/s)** | **168–179 µs** | **262–285 µs** | **293–317 µs** | **473–543 µs** |
| `pipeline_append` (4×16) | **4 KiB** | 20s | **180.7k–182.6k ops/s (706–713 MB/s)** steady | **182,637 ops/s (713.4 MB/s)** | **335–338 µs** | **446–458 µs** | **491–643 µs** | **775–974 µs** |
| `concurrent_multi_stream` (8×4, pipe=2) | **1 KiB** | 15s | **188,213 ops/s (183.8 MB/s)** active | **194,806 ops/s (190.2 MB/s)** | **337 µs** | **556 µs** | **1.3 ms** | **0.96–3.4 ms** |
| `concurrent_multi_stream` (32×4, pipe=2) | **1 KiB** | 15s | **287,640 ops/s (280.9 MB/s)** active | **297,213 ops/s (290.3 MB/s)** | **886 µs** | **2.0 ms** | **3.0 ms** | **3.7–7.0 ms** |

End-to-end hot-path & write-protocol optimizations — full per-stream lock elimination (`StreamWriterCell` + `ArcSwap<StreamView>` + lock-free `AckQueue` & `DownstreamPool`), per-core `quanta` RocksDB-style histograms & opt-in `tracing`, dedicated `s3-io` Tokio runtime, SWR broker metadata caches, independent `StreamClient` frames over vectored writes and EN-side group commit, fused single-pass `append_entries_batch_prevalidated` (`write_stamped_entry`) + contiguous SIMD CRC32 `DeferredAppendBatch`, Primary→Secondary zero-copy `ForwardBatch` arena slicing, Secondary single-`memcpy`/SIMD-CRC32 batch replication with single cumulative `Watermark`, zero-copy scatter-gather `writev` transmit, 128 KiB codec buffers, unified FlatBuffers control-plane metadata, interleaved heap `SparseExtentIndex`, allocation-time arena pool recycling (zero steady-state `do_user_addr_fault`), lock-free `forward_quarantine` & `sealed_epochs`, and Fibonacci-mixed `IdentityHasher` — hold single-threaded `handle_frame(Append)` latency at **`1.01 µs`** (`1.68 GiB/s` at 4 KiB) and sustain **`182.6k ops/s` (`713 MB/s`)** at 4 KiB with **`0.00%` `extent-node` `RawMutex::lock_slow`** and zero late-run degradation.

### Multi-Node Cross-Machine S3 Cluster (`pipeline_append_cluster` & `concurrent_multi_stream_cluster`)

Measured across **2-node** and **3-node** Linux clusters (`Intel Xeon Platinum 8255C` 16 vCPU + `Intel Xeon Gold 6133` 8 vCPU + `AMD EPYC 7K62` 8 vCPU; `0.18–0.35 ms` full-mesh LAN RTT; local PGSTY Silo S3 containers; `StorageClass::S3`, v4 SST format, `s3_compression = "none"`, `downstream_conns_per_peer = 4`, `s3_flush_concurrency = 4`):

#### 3-Node `RF ∈ {1, 2, 3} × {1 KiB, 4 KiB}` Matrix (30s sustained per cell)

| Workload | Payload | RF | Sustained ops/s | Sustained MB/s | Peak 5s | Avg / p99 Latency | S3 Flushed |
|----------|---------|---:|-----------------|----------------|---------|-------------------|------------|
| Single-stream (1 primary) | **1 KiB** | **1** | `180,039` | `175.8 MB/s` | `282.6k` (`276.0 MB/s`) | `124 µs` / `281 µs` | `24` (256 MiB) |
| Single-stream (1 primary) | **1 KiB** | **2** | `69,100` | `67.5 MB/s` | `70.9k` (`69.2 MB/s`) | `907 µs` / `1.2 ms` | `10` (256 MiB) |
| Single-stream (1 primary) | **1 KiB** | **3** | **`133,800`** | **`130.6 MB/s`** | **`140.4k` (`137.1 MB/s`)** | **`462 µs` / `753 µs`** | `16` (256 MiB) |
| Single-stream (1 primary) | **4 KiB** | **1** | `45,760` | `178.7 MB/s` | `65.1k` (`254.1 MB/s`) | `224 µs` / `457 µs` | `25` (256 MiB) |
| Single-stream (1 primary) | **4 KiB** | **2** | `34,677` | `135.5 MB/s` | `35.4k` (`138.1 MB/s`) | `1.8 ms` / `2.4 ms` | `19` (256 MiB) |
| Single-stream (1 primary) | **4 KiB** | **3** | **`39,100`** | **`152.6 MB/s`** | **`52.7k` (`205.8 MB/s`)** | **`1.2 ms` / `5.4 ms`** | `30` (256 MiB) |
| **9-stream (`3 + 3 + 3` primaries)** | **1 KiB** | **1** | **`512,981`** | **`501.0 MB/s`** | — | `163–269 µs` / `0.5–2.2 ms` | `233` (64 MiB) |
| **9-stream (`3 + 3 + 3` primaries)** | **1 KiB** | **2** | **`385,746`** | **`376.7 MB/s`** | — | `494–942 µs` / `0.82–1.7 ms` | `182` (64 MiB) |
| **9-stream (`3 + 3 + 3` primaries)** | **1 KiB** | **3** | **`285,148`** | **`278.5 MB/s`** (`835.4 MB/s` repl.) | — | `0.92–1.1 ms` / `2.4–3.5 ms` | `151` (64 MiB) |
| **9-stream (`3 + 3 + 3` primaries)** | **4 KiB** | **1** | **`130,050`** | **`508.0 MB/s`** | — | `230–386 µs` / `0.5–2.9 ms` | `228` (64 MiB) |
| **9-stream (`3 + 3 + 3` primaries)** | **4 KiB** | **2** | **`120,297`** | **`469.9 MB/s`** | — | `1.5–2.6 ms` / `5.6–6.6 ms` | `451` (32 MiB) |
| **9-stream (`3 + 3 + 3` primaries)** | **4 KiB** | **3** | **`106,940`** | **`417.7 MB/s`** (`1.25 GB/s` repl.) | — | `2.6–2.7 ms` / `8.1–9.9 ms` | `437` (32 MiB) |

Key cluster-level optimizations and live failover/chaos behavior validated on this testbed (see [docs/testing/profiling-kafka-throughput.md](docs/testing/profiling-kafka-throughput.md), [docs/testing/sla.md](docs/testing/sla.md), and [docs/testing/chaos-testing.md](docs/testing/chaos-testing.md)):
- **RF=3 hedged quorum advantage:** Single-stream RF=3 runs **~2× faster** at **-49% avg latency** than RF=2 (`133.8k` vs `69.1k ops/s`, `462 µs` vs `907 µs` at 1 KiB) because broadcast quorum ACKs on `Primary + fastest 1 of 2 secondaries`.
- **Interleaved heap `SparseExtentIndex` + pool recycling + async standby pre-allocation** eliminated per-extent `mmap`/`munmap` VMAs, kept 256 MiB Primary `seal_and_create` at **`2–15 µs`**, and cut index memory by **57×–134×** (`<= 1 MiB` for 256 MiB extents).
- **Off-lock `spawn_blocking` single-pass v4 SST encoding + zero-copy `Bytes` uploads** cut S3 encode latency **3.7×** (`~906 ms → ~246 ms`) and eliminated `300–600 ms` tail stalls.
- **Byte- and frame-bounded `DownstreamSender` (`4,096` frames / `32 MiB` per shard) + lock-free `forward_quarantine`:** Eliminated slow-secondary `BytesMut` slab pinning under RF=3, cutting peak `RF=3 @ 4 KiB` ExtentNode RSS by **-83%** (`10.46 GiB → 1.79 GiB`).
- **4-way sharded `DownstreamPool` + 4-way concurrent `s3_flusher` + primary-balanced `Allocator` + self-healing backpressure recovery** scaled 9-stream RF=2 to **`385.7k ops/s` (`376.7 MB/s`)** at 1 KiB and **`469.9 MB/s`** at 4 KiB, and 9-stream RF=3 to **`417.7 MB/s`** logical (**`1.25 GB/s`** replicated).
- **Live 3-node SLA Failover & ChaosBlade verification (`v0.24.0`):** **12/12 SLA failover scenarios passed** (`27–46 ms` active Primary crash RTO, `36–56 ms` `RF=2` Secondary crash/restart/SIGTERM RTO via Primary `HealReplica`, `0 ms` `RF=3` Secondary outage pause, `0` client write errors, `205,816/205,816` ACKed verified with `RPO = 0`, `73/73` v4 SST extents flushed) and **20/20 ChaosBlade fault-injection scenarios passed** (`D1`–`D5`, `P1`–`P3`, `F1`–`F3`, `C1`–`C3`, `K1`–`K3`, `S1`, `M1`, `R1` — **`21,625,205/21,625,205`** ACKed + **`2,248,957`** live hot+cold read records verified, `+70%` vs `v0.17.0`, **`1,732/1,732`** S3 flushed, `0` missing, `0` corrupt, `0` gaps).

The append, replicate, watermark, and read hot paths are **100% `Mutex`- and `RwLock`-free**: stream lookup (`papaya` pin), `StreamView` snapshot (`ArcSwap::load`, 0 atomic RMWs), leader election (`StreamWriterCell` `in_flight` `AtomicU64`), arena write (plain writer cursors + contiguous SIMD CRC32), forward to secondaries (`tokio::mpsc::try_send`), ACK queue enqueue (`crossbeam_channel`) & wait-free atomic quorum watermark drain, and in-flight decrement (`AtomicU64`) all execute with zero per-stream locking.

Under RF=2 loopback pipelining, throughput is **pipeline-depth-bound** (Little's Law: `64 in-flight / ~165 µs RTT ≈ 360k ops/s`) and kernel TCP syscall time (`writev`, `recvfrom`), confirming the storage layer is not the bottleneck.

### Kafka Protocol Benchmarks (`kafka_cluster`, `confluent-kafka`)

Measured with `benches/kafka_cluster.rs` using `confluent-kafka 1.1.0` (`AdminClient`, `KafkaProducer` with `ByteArraySerializer`, `KafkaConsumer` with zero-copy `BytesDeserializer`, `acks=all`, **`0` errors / `0` reconnects** across all cases; see [docs/testing/profiling-kafka-throughput.md](docs/testing/profiling-kafka-throughput.md) Sections 6, 7, 9, and 10 for full matrices and [docs/cost-comparison.md](docs/cost-comparison.md) for cloud TCO analysis):

| Environment | Case | Payload / `batch.size` / Codec | Produce rec/s (MB/s) | Consume rec/s (MB/s) | Produce Avg / p99 (Max) | E2E Avg / p50 / p99 |
|---|---|---|---|---|---|---|
| **Loopback `RF=2` (Memory)** | 1p Produce-only (`4p`) | `1 KiB` / `16 KiB` / `none` | **`485.2k`** (`473.8 MB/s`, steady `531k`) | — | `1.6 ms` / `4.0 ms` | — |
| **Loopback `RF=2` (Memory)** | 1p `both` (`2p + 1c`) | `1 KiB` / `16 KiB` / `none` | **`303.6k`** (`296.4 MB/s`) | **`303.6k`** (`296.4 MB/s`) | `1.2 ms` / `2.2 ms` | **`2.4 ms` / `2.1 ms` / `11.1 ms`** |
| **Loopback `RF=2` (Memory)** | 1p `both` (`4p + 1c`) | `1 KiB` / `16 KiB` / `lz4` | **`925.6k`** (`903.9 MB/s`) | **`922.4k`** (`900.8 MB/s`) | **`627 µs` / `1.2 ms`** | `27.3 ms` / `23.7 ms` / `79.7 ms` |
| **Loopback `RF=2` (Memory)** | 1p Sequential scan (`1c`) | `1 KiB` / `16 KiB` / `lz4` | — | **`1.18M`** (`1.15 GB/s` uncomp.) | — | — (`2.7 ms` avg poll) |
| **3-Node Cross-AZ `RF=3` (S3)** | 1p Balanced `both` (`1p + 1c`) | `1 KiB` / `16 KiB` / `none` | **`33.1k`** (`32.3 MB/s`) | **`33.1k`** (`32.3 MB/s`) | **`1.8 ms` / `2.6 ms`** | **`2.8 ms` / `2.6 ms` / `8.2 ms`** |
| **3-Node Cross-AZ `RF=3` (S3)** | 1p Batched `both` (`4p + 1c`) | `1 KiB` / `16 KiB` / `lz4` | **`724.6k`** (`707.6 MB/s`) | **`723.7k`** (`706.8 MB/s`) | **`1.2 ms` / `2.0 ms`** | `20.4 ms` / `11.6 ms` / `86.0 ms` |
| **3-Node Cross-AZ `RF=3` (S3)** | 1p Sequential scan (`1c`) | `1 KiB` / `16 KiB` / `lz4` | — | **`1.06M`** (**`1.04 GB/s`** uncomp.) | — | — (`3.5 ms` avg poll, `16.8 ms` max) |
| **3-Node Cross-AZ `RF=3` (S3)** | 1×10p `both` (`8p + 8c`, idemp) | `1 KiB` / `16 KiB` / `none` | **`150.6k`** (`147.1 MB/s`) | **`150.3k`** (`146.8 MB/s`) | `13.3 ms` / `227.2 ms` | `52.8 ms` / **`8.4 ms`** / `696.3 ms` |
| **3-Node Cross-AZ `RF=2` (S3)** | 10×1p `both` (`8p + 8c`, idemp) | `1 KiB` / `16 KiB` / `none` | **`179.0k`** (`174.8 MB/s`) | **`178.9k`** (`174.8 MB/s`) | **`11.2 ms`** / `212.7 ms` | **`27.5 ms` / `8.0 ms`** / `454.1 ms` |
| **6-Host Cloud VPC `RF=3` (COS)** | **1p 1-in-flight latency floor (`1p`)** | `1 KiB` / `1 B` / `none` | `3.2k` (`3.1 MB/s`, 3 COS flushes) | — | **`304 µs` / `353 µs` (`2.0 ms`)** | — *(Memory `both`: `293 µs` avg / `460 µs` p99 E2E)* |
| **6-Host Cloud VPC `RF=3` (COS)** | **30m compact `4×4p` (`4×2C8G`, `1.5 Gbps`)** | `1 KiB` / `16 KiB` / `none` | **`72.5k`** (`70.8 MB/s`, `130.6M` recs) | **`72.5k`** (`70.8 MB/s`) | **`2.6 ms` / `5.6 ms`** | **`3.3 ms` / `2.5 ms` / `6.7 ms`** (`1,330` COS flushes) |
| **6-Host Cloud VPC `RF=3` (COS)** | **30m skewed `10×10p` (`4×4C15G`, `5 Gbps`)** | `4 KiB` hot/warm + `1 KiB` idle / `none` | **`122.0k`** (**`476.5 MB/s`**, `837.5 GiB`) | **`122.0k`** (**`476.4 MB/s`**, zero lag) | **`4.2 ms` / `48.4 ms`** *(hot p50 **`1.7 ms`**)* | hot p50 **`4.3 ms`** (`15,440/15,440` COS, `4.2–5.1 Gbps`/EN) |

### Distributed KV Benchmarks (`benches/distributed_kv.rs` & 3-Host Cluster)

Measured across a **3-host Linux cluster** (`tx1`/`tx2`/`tx3`, `0.20–0.45 ms` LAN RTT, 3-node Raft SM + 3 ExtentNodes across 3 AZs + 3-node Raft PM + 3 `PartitionServer` hosts serving **6 ranges**, **RF=3**, 1 KiB values, `0.00%` errors, `0` warm PM refreshes; see [docs/testing/profiling-kv.md](docs/testing/profiling-kv.md) for full tables and `perf` CPU profiles):

| Workload (3-Host RF=3, 6 Ranges, 1 KiB) | `JournalS3` ops/s (p50 / p99 ms) | `S3` ops/s (p50 / p99 ms) |
|---|---|---|
| `put` `tx2` remote (1-thread) | `384.6` (`2.48 / 4.40 ms`) | **`1,192.0`** (`0.832 / 1.025 ms`) |
| `get` `tx1` TCP / `tx3` remote (1-thread) | `8,760` / `4,992` (`0.109 / 0.198 ms`) | **`9,106` / `4,966`** (`0.107 / 0.198 ms`) |
| `multi_get` 18-key 3-host fanout | `2,768` (`0.358 / 0.416 ms`) | **`2,813`** (`0.352 / 0.461 ms`, `49.5 MiB/s`) |
| `scan` 1-range `tx2` / all 6 ranges 3-host | `573` / `158.4` (`1.70 / 6.28 ms`) | **`613` / `163.7`** (`1.61 / 6.06 ms`, `61.6 MiB/s`) |
| `concurrent put` (128w, 6 ranges) | **`13,029`** (`7.55 / 30.4 ms`) | **`62,072`** (`1.96 / 3.49 ms`, `60.6 MiB/s`) |
| `hot-range put tx2` (128w -> 1 remote range) | **`20,241`** (`6.16 / 8.93 ms`) | **`47,966`** (`2.57 / 3.75 ms`, `46.8 MiB/s`) |
| `concurrent 80/20 R/W` (128w, 6 ranges) | **`58,660`** (`0.494 / 18.2 ms`, `57.3 MiB/s`) | **`165,129`** (`0.549 / 2.32 ms`, **`161.3 MiB/s`**) |

## Project Structure

```
lake-stream/
├── src/bin/
│   ├── extent-node.rs              # Extent Node binary
│   ├── stream-manager.rs           # Stream Manager binary
│   ├── lake-broker.rs              # Unified Broker (Kafka :9092 + MQTT :1883 + optional SQS :9324 + Mesh :9093 + embedded PS :7921) binary
│   └── lsctl/                      # Cluster admin, decommissioning & MQTT-to-Kafka binding CLI binary
│       ├── main.rs                 # CLI entrypoint and module wiring
│       ├── cli.rs                  # clap command/argument definitions
│       ├── commands.rs             # Command orchestration and StreamManager/Kafka operations
│       ├── output.rs               # JSON views and human-readable table renderers
│       └── partition.rs            # lsctl partition admin subcommands
├── components/
│   ├── common/                     # Shared types, config, errors, ProducerStateTable & snapshot codec
│   ├── rpc/                        # Custom TCP wire protocol (FlatBuffers metadata, frame, codec, writev)
│   ├── server/                     # Server infrastructure (RequestHandler, ServerBuilder)
│   ├── client/                     # StreamClient for Extent Node & Stream Manager
│   ├── journal/                    # Standalone io_uring (WriteFixed+O_DIRECT+RWF_DSYNC) ring-buffer journal
│   │                               # for StorageClass::JournalS3 (ping-pong superblocks, crc-fast CRC32C,
│   │                               # ExtentPinTracker high-watermark tail reclamation, crash replay)
│   ├── extent-node/                # Pipelined group commit arena, stream, native idempotent dedup,
│   │                               # replication, JournalS3 reclaim worker, S3 codec (v4 SST), S3 flusher, watermark
│   ├── stream-manager/             # Pluggable metadata store (MySQL / OpenRaft+RocksDB), StreamGate,
│   │                               # allocator, seal-and-new, ControllerManager (Node/Stream/GcController)
│   ├── slatedb-wal/                # SlateDB custom WAL adapter over LakeStream streams (replay from replay_after_wal_id+1, keepalive)
│   ├── partition-api/              # Ordered tuple keys, FlatBuffers PS/PM RPC (`partition.fbs`), zero-copy aws-lc-rs HMAC framing
│   ├── partition-manager/          # Independent PM binary & library (MySQL / OpenRaft+RocksDB, leader forwarding, RangeBalancer)
│   ├── partition-server/           # Multi-range SlateDB PartitionStore (zero-linger group commit, lock-free reads, L0 dirty flush)
│   ├── broker-kv/                  # Routed PartitionClient (cached map, full-duplex multiplexed TCP lanes, parallel multi_get)
│   ├── broker-core/                # Unified broker core (TopicCatalog, BindingStore, ATG, BrokerMesh, PublishRouter, Partition wiring)
│   ├── protocol-kafka/             # Kafka TCP wire codec, dispatch, Admin/Group/Produce/Fetch handlers, KafkaAdminClient
│   ├── protocol-mqtt/              # Zero-SQL MQTT 3.1.1/5.0 server (codec, KV NS 1..=6 stores, SessionActor, WillCoordinator)
│   └── protocol-sqs/               # Opt-in SQS HTTPS server (JSON 1.0 / Query XML, SigV4, Standard/FIFO/DLQ queues over KV + streams)
├── conf/                           # Example TOML configs (`stream-manager`, `extent-node`, `partition-manager`, `lake-broker`)
├── tests/                          # Integration tests (incl. Kafka, MQTT + retained KV + partition qualification, Paho interop)
├── benches/                        # End-to-end benchmarks (native streams, `kafka_cluster`, `distributed_kv`)
├── examples/                       # Usage & multi-host cluster benchmarks (`kv_cluster_bench`, `mqtt_retained_bench`)
└── docs/                           # Design docs, plans, testing reports, and reference papers
    ├── design.md                   # Core architecture & protocol design
    ├── plan/                       # Architecture & feature design plans (incl. `partition-layer.md`, `slatedb-wal.md`)
    ├── testing/                    # Profiling (`profiling-kafka-throughput.md`, `profiling-kv.md`, `profiling-mqtt.md`), SLA, chaos-testing, and density reports
    ├── papers/                     # Reference papers (WAS, Pangu 2.0, Tectonic, Tail at Scale)
    └── archive/                    # Historical design notes & issue audits
```

## Getting Started

### Prerequisites

- Rust 2024 edition (1.95+)
- MySQL 8.0+ / OceanBase (for Stream Manager & Broker platform metadata: registry, catalog, bindings, ATG, Kafka groups)
- S3-compatible object storage (optional, for extent flush -- AWS S3, MinIO, etc.)

### Build

```bash
cargo build --release
```

### Run

All server binaries accept a `--config <path>` flag to load a TOML configuration file (`lake-broker` requires `[partition]` settings and `LAKE_PS_RPC_KEY`).

```bash
# Start Stream Manager (MySQL or OpenRaft+RocksDB)
cargo run --release --bin stream-manager -- --config conf/stream-manager.toml

# Start Extent Node(s)
cargo run --release --bin extent-node -- --config conf/extent-node.toml

# Start Partition Manager (mandatory for lake-broker; OpenRaft+RocksDB or MySQL)
cargo run --release -p partition-manager -- conf/partition-manager.toml

# Start Unified Broker (mandatory embedded PS :7921 + optional Kafka :9092 / MQTT :1883 / SQS :9324)
export LAKE_PS_RPC_KEY="$(openssl rand -hex 32)"
cargo run --release --bin lake-broker -- --config conf/lake-broker.toml

# Or start stream-manager / extent-node with defaults (no config file needed)
cargo run --release --bin stream-manager
cargo run --release --bin extent-node
```

### Cluster Operations (`lsctl`) & Graceful Decommissioning

`lsctl` is the cluster administration CLI for inspecting nodes/streams/extents and performing scheduled, zero-disruption `ExtentNode` decommissioning (rolling upgrades, maintenance, or cloud Spot VM reclaim notices):

```bash
# List all registered ExtentNodes (state, topology, active primaries/secondaries, sealed S3, drain safety)
lsctl --sm-addr 127.0.0.1:9800 describe extent-node

# Inspect a specific ExtentNode (by node_id or host:port), stream (by ID or name), or extent
lsctl --sm-addr 127.0.0.1:9800 describe extent-node en-1
lsctl --sm-addr 127.0.0.1:9800 describe stream my-stream
lsctl --sm-addr 127.0.0.1:9800 describe extent my-stream 1

# Declaratively isolate an ExtentNode (`--mode planned` default, or `--mode panic` for Spot reclaim / emergency);
# NodeController evacuates active streams asynchronously while `--wait` watches DescribeNode until drain-safe
lsctl --sm-addr 127.0.0.1:9800 isolate extent-node en-1 --wait --timeout 120
lsctl --sm-addr 127.0.0.1:9800 isolate extent-node en-1 --mode panic --wait --timeout 60

# Return a Draining node back to Alive without restarting (restarting with a new incarnation_id also auto-rejoins)
lsctl --sm-addr 127.0.0.1:9800 unisolate en-1

# Script-friendly JSON output (supports comma-separated failover --sm-addr or LS_SM_ADDR env var)
LS_SM_ADDR=10.0.0.1:9800,10.0.0.2:9800 lsctl -o json describe extent-node

# Manage MQTT-to-Kafka exchange bindings directly over Kafka TCP (--broker-addr / LS_BROKER_ADDR)
lsctl --broker-addr 127.0.0.1:9092 binding list iot.home
lsctl --broker-addr 127.0.0.1:9092 binding add iot.home "home/+/temperature" "garage/#" --partition-key client_id
lsctl --broker-addr 127.0.0.1:9092 binding remove iot.home "garage/#"
lsctl --broker-addr 127.0.0.1:9092 binding set iot.home "home/#"
lsctl --broker-addr 127.0.0.1:9092 binding set iot.home --clear
```

`ExtentNode` also automatically sends a single `IsolateNode(Panic)` on `SIGTERM` / `SIGINT` (`shutdown_isolate_timeout_secs`, default `10s`; Helm `extentNode.shutdownIsolateTimeoutSecs: 15`) and watches `DescribeNode` while its TCP listener is still serving Phase 1/2 seal RPCs from `NodeController`, then drains in-flight S3 uploads before exiting. Planned drains preserve full redundancy for `RF = 1/2` (`quorum == RF`) and allow degraded-quorum evacuation for `RF >= 3` with automatic re-expansion back to full `RF` by `StreamController` once capacity returns. See [docs/lsctl.md](docs/lsctl.md) for the full CLI usage guide and [docs/plan/controller.md](docs/plan/controller.md) / [docs/plan/graceful-restart.md](docs/plan/graceful-restart.md) for the controller and decommissioning design.

### Run Tests

```bash
# Unit tests across all workspace crates
cargo test --workspace --lib

# Modular Kafka, MQTT (incl. exchange forwarding), & JournalS3 durability integration tests
cargo test --test kafka
cargo test --test mqtt
cargo test --test journal_s3_durability

# Full test suite
cargo test
```

### Run Benchmarks

```bash
# Micro-benchmark (store handle_frame path)
cargo bench -p extent-node --bench store_append

# Standalone io_uring ring-buffer journal multi-wrap benchmark (O_DIRECT + RWF_DSYNC)
cargo bench -p journal --bench journal_uring

# Journal durable IOPS vs fio baseline at matched io-depth and block-size
cargo bench -p journal --bench journal_fio
# Sweep io-depth (1..64) x block-size (8KiB..128KiB) comparison matrix
BENCH_MATRIX=1 cargo bench -p journal --bench journal_fio

# Loopback RF=2 pipeline benchmark (configurable payload & duration)
BENCH_PAYLOAD_BYTES=1024 BENCH_DURATION_SECS=30 cargo bench --bench pipeline_append

# External cluster single-stream S3 benchmark
STREAM_MANAGER_ADDR=127.0.0.1:9800 BENCH_PAYLOAD_BYTES=4096 BENCH_DURATION_SECS=60 \
  cargo bench --bench pipeline_append_cluster

# External cluster multi-stream S3 benchmark (optional BENCH_PRIMARY_FILTER for distributed clients)
STREAM_MANAGER_ADDR=127.0.0.1:9800 BENCH_STREAMS=8 BENCH_WRITERS=2 BENCH_PIPELINE=16 \
  BENCH_PAYLOAD_BYTES=4096 BENCH_DURATION_SECS=60 cargo bench --bench concurrent_multi_stream_cluster

# External cluster Kafka single-partition produce/consume/E2E benchmark (confluent-kafka)
KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:9092 BENCH_RF=3 BENCH_MODE=both BENCH_BATCH_BYTES=16384 \
  BENCH_COMPRESSION=lz4 BENCH_PAYLOAD_BYTES=1024 BENCH_DURATION_SECS=60 cargo bench --bench kafka_cluster

# Self-contained distributed Broker KV benchmark (zero MySQL; JournalS3 default or KV_BENCH_STORAGE_CLASS=s3)
cargo bench --locked --bench distributed_kv
KV_BENCH_STORAGE_CLASS=s3 KV_BENCH_RF=2 KV_BENCH_CONCURRENCY=64 KV_BENCH_OPS=12800 \
  cargo bench --locked --bench distributed_kv
```

## Implementation Status

| Phase | Description | Status |
|-------|-------------|--------|
| 1 | Single-node with lock-free extent, APPEND/READ/QUERY_OFFSET | Done |
| 2 | Broadcast replication, quorum ACK, Stream Manager (MySQL), seal-and-new | Done |
| 2.5 | Stateless multi-active SM with DB-based leader lease, CAS-fenced failover | Done |
| 2b | Lock-free hot-path: papaya HashMap, AckQueue producer/consumer split, Arc\<ReplicaInfo\> | Done |
| 3 | S3 flush: chunk-compressed codec (zstd/lz4), background flusher on Primary, ForwardFlushed broadcast, UpdateExtentFlushed notification, per-stream StorageClass (S3/Memory), S3 backpressure, multipart upload, DR flush (SM delegates all secondaries on Primary outage), S3 cold reads with LRU cache | Done |
| 4 | Unified Stateless Broker (`lake-broker`) — Kafka Protocol: `InitProducerId` (`v0–v5`), `Produce` (`v3–v12`) with native Primary `ExtentNode` idempotent 5-batch deduplication & `Seal-and-New` state handoff, `Fetch` (`v4–v13`) with `< 1 ms` cross-broker wakeup, `ListOffsets`/`Metadata`/`Admin` (`AlterConfigs`, `IncrementalAlterConfigs`), Classic Consumer Groups over MySQL, zero-decompression `RecordBatch` v2 pass-through, `PartitionExtentCache`, VIP coordinator forwarding, stock Apache Kafka Java SDK (`3.7`/`4.x`) & `confluent-kafka` E2E verification | Done |
| 5 | Unified Broker (`lake-broker`) — Zero-SQL MQTT 3.1.1/5.0 & Exchange Forwarding: custom zero-copy codec, `AdaptiveTrieGeneralization` (`ATG`) stream density control, Partition-KV `NS 1..=6` stores (retained, Wills, sessions, shared cursors, discovery/wake indexes — zero `broker_mqtt_*` SQL tables), crash-safe Wills & dead-broker recovery, cross-node ClientID takeover & Persistent Session replay, `$share` subscriptions, `BrokerMesh` subscription routing, 1:1 shared streams, `mqtt.bindings`/`mqtt.partition.key` exchange forwarding, pipelined QoS 0, `lsctl binding` CLI, and Eclipse Paho + `rumqttc` + Kafka cross-protocol E2E verification | Done |
| 6 | Financial-Grade Local Primary Journal (`StorageClass::JournalS3`) & Proactive Tail Reclamation: standalone `components/journal` crate (`io_uring` `WriteFixed` + `O_DIRECT` + `RWF_DSYNC` reactor, dual ping-pong 4 KiB superblocks, SIMD `crc-fast` CRC32C, portable fallback), Primary-only `AckQueue` disk+quorum gating (`0` overhead on `Memory`/`S3`/Secondaries), `journal_enabled` allocator placement, full-cluster power-loss crash replay & reconciliation, lazy `InitExtent` on first append, proactive 80% high-watermark tail seal-and-flush worker (`SealReason::JournalReclaim`, `en_journal_reclaim_triggers_total`), and multi-wrap durability E2E verification | Done |
| 7 | Ordered Distributed KV, Mandatory Embedded PS & SQS (`M1–M6` / `P0–P9`): `slatedb-wal`, `partition-api`, independent `partition-manager` (PM-owned `[[tables]]`, automatic PS enrollment/placement, pre-open two-store fencing, `RangeBalancer`), mandatory embedded `partition-server` + routed `broker-kv` on every `lake-broker`, zero-SQL MQTT `NS 1..=6`, and opt-in `protocol-sqs` (Standard, FIFO, DLQ, JSON 1.0 & Query/XML, SigV4, isolated SDK qualification) | Done |

## Contributing

Contributions are welcome! This project is under active development. Here's how you can help:

- **Bug reports** -- Open an issue describing the problem, expected behavior, and steps to reproduce.
- **Feature requests** -- Open an issue with a clear description of the proposed feature and its use case.
- **Pull requests** -- Fork the repository, create a feature branch, and submit a PR. Please include tests for new functionality and ensure existing tests pass.

Before contributing, please read [docs/design.md](docs/design.md) for the full architectural design, [docs/arch-comparison.md](docs/arch-comparison.md) for the comparison against WAS/Pangu/Tectonic, and [docs/testing/chaos-testing.md](docs/testing/chaos-testing.md) for fault-injection verification.

### Development Setup

1. Clone the repository:
   ```bash
   git clone https://github.com/lizhanhui/lake-stream.git
   cd lake-stream
   ```

2. Build and run tests:
   ```bash
   cargo build && cargo test
   ```

3. Format and lint:
   ```bash
   cargo fmt && cargo clippy
   ```

## License

Lake Stream is licensed under the [Apache License, Version 2.0](LICENSE) (`Apache-2.0`).

Unless required by applicable law or agreed to in writing, software distributed under this repository is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the [LICENSE](LICENSE) file or [https://www.apache.org/licenses/LICENSE-2.0](https://www.apache.org/licenses/LICENSE-2.0) for the full terms.

## References

- [Windows Azure Storage (WAS)](https://dl.acm.org/doi/10.1145/3297858.3304053) ([PDF](docs/papers/windows-azure-storage.pdf), [slides](docs/papers/windows-azure-storage.pptx)) -- SOSP 2011 / SOSP 2018
- [More Than Capacity: Performance-Oriented Evolution of Pangu in Alibaba](docs/papers/fast23-li-qiang_more.pdf) -- USENIX FAST '23
- [Facebook's Tectonic Filesystem: Efficiency from Exascale](https://www.usenix.org/conference/fast21/presentation/pan) ([PDF](docs/papers/fast21-pan.pdf)) -- USENIX FAST '21
- [The Tail at Scale](https://cacm.acm.org/magazines/2013/2/160173-the-tail-at-scale/fulltext) ([PDF](docs/papers/TheTailAtScale.pdf)) -- CACM 2013
- Linux memory reclaim & latency notes: [memory-direct-reclaim-latency.pdf](docs/papers/memory-direct-reclaim-latency.pdf), [memory-reclaim.pdf](docs/papers/memory-reclaim.pdf)
- Architecture & evaluation docs: [docs/design.md](docs/design.md), [docs/plan/partition-layer.md](docs/plan/partition-layer.md), [docs/arch-comparison.md](docs/arch-comparison.md), [docs/testing/profiling-kafka-throughput.md](docs/testing/profiling-kafka-throughput.md), [docs/testing/profiling-kv.md](docs/testing/profiling-kv.md), [docs/testing/profiling-mqtt.md](docs/testing/profiling-mqtt.md), [docs/testing/sla.md](docs/testing/sla.md), [docs/testing/chaos-testing.md](docs/testing/chaos-testing.md), [docs/testing/stream-density.md](docs/testing/stream-density.md)

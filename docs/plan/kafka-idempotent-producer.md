# Kafka Idempotent Producer Support (`InitProducerId` & Native Primary Deduplication)

## 1. Motivation & Problem Statement

Starting in Apache Kafka 3.0+ (and across Kafka 3.x / 4.x), the stock Java `KafkaProducer` enables idempotence out-of-the-box by default:

- `enable.idempotence = true`
- `acks = -1` (`all`)
- `retries = Integer.MAX_VALUE`
- `max.in.flight.requests.per.connection = 5`

When a default Java `KafkaProducer` connects to a cluster, it inspects `ApiVersionsResponse` for `ApiKey::InitProducerId (22)`. Because the initial `lake-broker` milestone ([`unified-broker-kafka.md`](unified-broker-kafka.md)) initially omitted `InitProducerId` from `SUPPORTED_APIS`, stock Java SDK producers failed startup immediately with `UnsupportedVersionException` instead of downgrading to non-idempotent mode.

Supporting idempotent producers end-to-end requires two capabilities working together:

1. **Global Producer Identity (`InitProducerId` `v0..v5`)**: Assigning globally unique, monotonically increasing 64-bit `producer_id`s (`producer_epoch = 0`) when `transactional_id` is `null` (while cleanly rejecting unsupported multi-partition transactions when `transactional_id` is non-null).
2. **Linearizable Per-Partition Sequence & Epoch Tracking (`Produce` `v3..v12`)**: Preventing duplicate records when client retries or `ClusterClient` failover retries re-send an already-committed `RecordBatch v2`, while preserving exact `(base_offset, log_append_time_ms)` responses, KIP-360 client-side epoch bumps, modulo-`2^31` sequence wraparound (`i32::MAX -> 0`), and full 5-request pipelining across broker and Primary `ExtentNode` failovers.

---

## 2. Architectural Placement & Design Principles

We place per-partition producer sequence validation and the 5-batch deduplication window **inline on the Primary `ExtentNode`** (inside LakeStream's single-writer `Stream` append turn), paired with **`Seal-and-New` snapshot handoff through `StreamManager`**, rather than locking partitions on individual `lake-broker` pods:

- **100% Stateless `lake-broker` Compute**:
  - Any `lake-broker` pod can serve `InitProducerId` and idempotent `Produce` directly against the Primary `ExtentNode` — in both direct pod-per-broker mode and Kubernetes `Deployment` VIP mode (`advertise_vip`).
  - Requires **zero pod-to-pod `Produce` forwarding**, **zero `NOT_LEADER_OR_FOLLOWER` broker redirects** during broker scale-up/scale-down, and **zero stream `Seal` epoch bumps** when a `lake-broker` pod restarts.
- **Full 1-RTT Pipelining (`max.in.flight.requests.per.connection = 5`)**:
  - In `ExtentNodeStore::handle_append` ([`components/extent-node/src/store/append.rs`](../../components/extent-node/src/store/append.rs)), the single-writer `stream.in_flight` leader validates sequences and writes to the RAM arena synchronously in `~50 ns`, immediately enqueuing `PendingAck` into `AckQueue` without blocking subsequent pipelined batches (`seq = 0..4`) from entering the same replication wave.
- **Strict Protocol Boundary Preserved**:
  - Following [`docs/design.md`](../design.md) and [`record-batch.md`](record-batch.md), `ExtentNode` **never parses Kafka `RecordBatch v2` bytes** and the universal 16-byte entry framing (`ENTRY_HEADER_SIZE = 16` across `AppendBatch`, `Extent` arenas, `ForwardBatch`, `ReadResp`, and S3 SST Data Blocks) remains **100% untouched**.
  - Instead, `Append` / `AppendBatch` / `Forward` / `ForwardBatch` carry optional protocol-agnostic sequence metadata `(producer_id: i64, producer_epoch: i16, base_sequence: i32)` in FlatBuffers headers (omitted with **0 wire-byte overhead** for non-idempotent / non-Kafka writes).
- **Natively Idempotent `ClusterClient` Failover Retries**:
  - Previously, `ClusterClient::append_entries` ([`components/client/src/lib.rs`](../../components/client/src/lib.rs)) retrying after `StorageError::Network` + `seal_and_update_route` could double-append if Primary `EN1` committed quorum right before dropping TCP. With `ProducerStateTable` transferred across `Seal -> RegisterExtent`, `ClusterClient`'s built-in retry onto `Epoch + 1` hits the transferred 5-batch window on the new Primary and returns the original committed `base_offset` transparently without duplicating records.

```mermaid
flowchart TB
    subgraph clients ["Kafka Clients (Java 3.x/4.x SDK, confluent-kafka, librdkafka)"]
        Prod["KafkaProducer (enable.idempotence=true, max.in.flight=5)"]
    end

    subgraph brokerTier ["Stateless lake-broker Cluster (Any Pod)"]
        InitPid["InitProducerId (v0..v5) + ProducerIdAllocator (1000-ID blocks)"]
        ProdHandler["Produce (v3..v12): 61B Header Check + Per-Conn Enqueue Gate"]
    end

    subgraph storageTier ["LakeStream Storage & Control Plane"]
        PrimaryEN["Primary ExtentNode: ProducerStateTable (5-batch ring) + Arena + AckQueue"]
        SecondaryEN["Secondary ExtentNodes: Replicated ProducerStateTable"]
        SM["StreamManager + MySQL (stream.producer_state + broker_producer_id_block)"]
        S3["S3 v4 SST (Optional Meta Block Snapshot)"]
    end

    Prod -->|"InitProducerId"| InitPid
    InitPid -->|"Amortized Block Reserve"| SM
    Prod -->|"Pipelined Produce (seq 0..4)"| ProdHandler
    ProdHandler -->|"AppendBatch + EntrySequenceMeta"| PrimaryEN
    PrimaryEN -->|"ForwardBatch + EntrySequenceMeta"| SecondaryEN
    SecondaryEN -->|"Watermark"| PrimaryEN
    PrimaryEN -->|"SealExtentNodeResp / UpdateExtentImmutable"| SM
    SM -->|"RegisterExtent (Epoch + 1 producer_state)"| PrimaryEN
    SM -->|"RegisterExtent (Epoch + 1 producer_state)"| SecondaryEN
    PrimaryEN --> S3
```

---

## 3. Detailed Design

### 3.1 `ProducerStateTable` & Sequence State Machine (`common` / `extent-node`)

Implement `ProducerStateTable` in [`components/common/src/producer_state.rs`](../../components/common/src/producer_state.rs) (re-exported by [`components/extent-node/src/producer_state.rs`](../../components/extent-node/src/producer_state.rs) so `extent-node` and `stream-manager` share the exact same snapshot codec and truncation logic) and attach `producer_state: parking_lot::Mutex<ProducerStateTable>` directly on `Stream` (outside `StreamInner`'s `RwLock` so Primary appends never contend with concurrent reads) in [`components/extent-node/src/stream.rs`](../../components/extent-node/src/stream.rs):

- **Constants & Sequence Wraparound**:
  - `NUM_BATCHES_TO_RETAIN: usize = 5` (matches Apache Kafka's `ProducerStateEntry.NUM_BATCHES_TO_RETAIN = 5`).
  - `DEFAULT_PRODUCER_ID_EXPIRATION_MS: u64 = 7 * 24 * 60 * 60 * 1000` (7 days, matching Kafka's `producer.id.expiration.ms`), plus a bounded per-stream cap (`MAX_PRODUCERS_PER_STREAM = 65_536`, evicting the oldest `last_updated_ms` entry if exceeded so high-churn ephemeral producers never cause unbounded memory growth).
  - Modulo-`2^31` sequence arithmetic (matching `DefaultRecordBatch.incrementSequence` in Apache Kafka):
    ```rust
    #[inline]
    pub const fn increment_sequence(sequence: i32, increment: i32) -> i32 {
        debug_assert!(sequence >= 0 && increment >= 0);
        (((sequence as u64) + (increment as u64)) & 0x7FFF_FFFF) as i32
    }
    ```
    When `sequence = i32::MAX` (`2_147_483_647`) and `increment = 1`, `increment_sequence` wraps cleanly to `0`.

- **Per-Producer Data Model (`ProducerStateEntry`)**:
  - `producer_id: i64`
  - `producer_epoch: i16`
  - `batches: SmallVec<[ProducerBatchMeta; 5]>` (inline ring of up to 5 committed batches, zero per-batch heap allocation):
    - `producer_epoch: i16`
    - `first_seq: i32` (`base_sequence`)
    - `last_seq: i32` (`increment_sequence(base_sequence, (offset_span - 1) as i32)`)
    - `base_offset: u64`
    - `offset_span: u32`
    - `timestamp_ms: u64`
  - `prev_epoch_state: Option<Box<(i16, SmallVec<[ProducerBatchMeta; 5]>)>>` — retained **only** while the first batch of a client-bumped epoch (`epoch > prev_epoch`) is still unsealed/uncommitted, allowing exact rollback if a fallback seal truncates that uncommitted epoch-bump batch.
  - `last_updated_ms: u64`

- **Validation & Deduplication Rules (`check_entry`)**:
  For any entry with `producer_id >= 0` (`producer_id == -1` bypasses `ProducerStateTable`):
  1. Reject malformed inputs (`producer_epoch < 0`, `base_sequence < 0`, or `offset_span == 0` / `offset_span - 1 > i32::MAX as u32`) with `ErrorCode::OutOfOrderSequence` / `ErrorCode::InternalError`.
  2. Evict expired entry if `now_ms.saturating_sub(entry.last_updated_ms) > expiration_ms`.
  3. **Producer absent from `ProducerStateTable`**:
     - `base_sequence == 0` -> **`AcceptNew`**.
     - `base_sequence != 0` -> **`Reject(ErrorCode::UnknownProducerId)`** (carrying `stream.trim_offset()`).
  4. **Producer present (`entry`)**:
     - `producer_epoch < entry.producer_epoch` -> **`Reject(ErrorCode::InvalidProducerEpoch)`**.
     - `producer_epoch > entry.producer_epoch` (KIP-360 client-side epoch bump):
       - `base_sequence == 0` -> **`AcceptEpochBump`** (stash current `(producer_epoch, batches)` into `prev_epoch_state`, advance `producer_epoch`, start fresh `batches` at `first_seq = 0`).
       - `base_sequence != 0` -> **`Reject(ErrorCode::OutOfOrderSequence)`**.
     - `producer_epoch == entry.producer_epoch`:
       - Search `entry.batches` for `m.producer_epoch == producer_epoch && m.first_seq == base_sequence && m.last_seq == last_seq`:
         - Match found -> **`Duplicate(m)`** (returns original `m.base_offset` and `m.timestamp_ms`).
       - Otherwise let `expected_next = increment_sequence(entry.batches.last().last_seq, 1)`:
         - `base_sequence == expected_next` -> **`AcceptNext`**.
         - `base_sequence != expected_next` -> **`Reject(ErrorCode::OutOfOrderSequence)`**.

- **Fallback Seal Truncation (`truncate_from_offset(committed_end_offset: u64)`)**:
  - Removes any `ProducerBatchMeta` with `b.end_offset() > committed_end_offset`.
  - If `entry.batches` becomes empty after truncation:
    - If `prev_epoch_state` has batches with `b.end_offset() <= committed_end_offset`, restore `(prev_epoch, filtered_prev_batches)`;
    - Otherwise remove `entry` so the producer is cleanly treated as uninitialized on that stream.
  - Clears `prev_epoch_state` once `entry.batches.first().end_offset() <= committed_end_offset`.

- **Compact Snapshot Codec (`encode_snapshot` / `decode_snapshot`)**:
  - Versioned binary format (`[magic: b"LSPS"][version: u8 = 1][count: u32 BE][entries...][crc32: u32 BE]`).
  - ~30–160 bytes per active producer; `0` bytes (empty slice) when no idempotent producers have written to the stream.

---

### 3.2 Primary Append, Quorum-Safe Duplicate ACKs, & Secondary Replication

Update [`components/extent-node/src/store/append.rs`](../../components/extent-node/src/store/append.rs), [`components/extent-node/src/ack_queue.rs`](../../components/extent-node/src/ack_queue.rs), and [`components/extent-node/src/store/forward.rs`](../../components/extent-node/src/store/forward.rs):

```mermaid
sequenceDiagram
    participant C as "lake-broker (StreamClient)"
    participant P as "Primary ExtentNode"
    participant AQ as "AckQueue"
    participant S as "Secondary ExtentNode"

    C->>P: "AppendBatch #1 (pid=10, epoch=0, seq=0, span=3)"
    Note over P: "AcceptNew -> write arena [0..3), record meta(seq=0..2 -> off=0)"
    P->>AQ: "enqueue PendingAck(assigned_offset=2)"
    P->>S: "ForwardBatch(off=0..3, seq_meta)"

    C->>P: "Duplicate Retry AppendBatch #1 (pid=10, epoch=0, seq=0, span=3)"
    Note over P: "Duplicate hit (off=0..3); quorum not yet >= 3"
    P->>AQ: "enqueue PendingAck(assigned_offset=2) [0 arena/forward bytes]"

    S-->>P: "Watermark(offset=2)"
    P->>AQ: "update_watermark(2) -> drain_quorum()"
    AQ-->>C: "AppendBatchAck #1 (base_offset=0)"
    AQ-->>C: "AppendBatchAck Retry #1 (base_offset=0)"
```

- **Multi-Entry `AppendBatch` Atomicity**:
  1. Pre-validate all `entry_count` entries against a non-mutating view/overlay of `ProducerStateTable` **before** writing to the active `Extent` arena:
     - **Any entry rejected**: fail the entire `AppendBatch` with `AppendAckError` (`OutOfOrderSequence` / `InvalidProducerEpoch` / `UnknownProducerId`, carrying `trim_offset = stream.trim_offset()`) and **0 bytes written**.
     - **All entries `Duplicate`**: write **0 bytes** and send **0 `ForwardBatch` frames**; reply with `E_0.base_offset`, total `offset_span`, and `max_timestamp_ms` (gated on `E_{last}`'s quorum offset when `!replica.is_standalone()`).
     - **Prefix `Duplicate` + suffix new entries**: strip the already-committed prefix entries from the packed payload and `sequences` slice, append and forward **only** the new suffix entries to the active `Extent`, commit the new suffix entries into `ProducerStateTable`, and return `E_0`'s original `base_offset` in `AppendBatchAck` so the caller receives the base offset of the full batch.
  2. Commit new entries into `ProducerStateTable` **only after** the active `Extent` write succeeds (`Ok(res)`). If the active `Extent` returns `StorageError::ExtentFull`, `ProducerStateTable` is untouched and the post-`seal_and_create` retry validates and commits cleanly on the successor extent (including across `append_split_raw_batch`).
- **Quorum-Safe Duplicate ACKs (`RF >= 2`)**:
  - When a duplicate hit targets `last_offset = m.base_offset + m.offset_span - 1`:
    - If `replica.is_standalone()` or `stream.quorum_committed_offset(epoch, false).0 > last_offset`: emit `AppendAck` / `AppendBatchAck` immediately.
    - Otherwise: enqueue `PendingAck` into `AckQueue` with `assigned_offset = last_offset` (carrying an explicit `override_base_offset: Option<Offset>` for prefix-duplicate batches) and immediately run `receive_pending() + drain_quorum()` under `aq.lock_inner()` to close any race with a concurrent `Watermark` arrival.
- **Secondary Replication & Seal Clamping**:
  - `Forward` and `ForwardBatch` carry the sequence metadata for newly appended entries. Secondaries record those entries into their local `Stream`'s `ProducerStateTable` at the exact replicated `offset` inside `stream.replicate` / `stream.replicate_raw_batch`.
  - In `ExtentNodeStore::handle_seal_commit` ([`components/extent-node/src/store/seal.rs`](../../components/extent-node/src/store/seal.rs)) and `handle_flush_extent`: whenever local seal offset is clamped to SM's authoritative `end_offset`, call `stream.truncate_producer_state(end_offset)`.

---

### 3.3 `StreamManager` Persistence, `Seal-and-New` Handoff, & S3 Codec

Update [`components/stream-manager/src/metadata.rs`](../../components/stream-manager/src/metadata.rs), [`components/stream-manager/src/store.rs`](../../components/stream-manager/src/store.rs), and [`components/extent-node/src/s3_codec.rs`](../../components/extent-node/src/s3_codec.rs):

- **MySQL Schema (in-place update in [`components/stream-manager/migrations/V1__initial_schema.sql`](../../components/stream-manager/migrations/V1__initial_schema.sql))**:
  ```sql
  -- Added on `stream` table:
  producer_state MEDIUMBLOB NULL,
  ```
- **Autonomous Rollover Checkpoint (`UpdateExtentImmutable`)**:
  - `ExtentNode` includes the current `producer_state` snapshot on `UpdateExtentImmutable` (after `PendingSealBarrier` confirms write quorum for `end_offset`).
  - `StreamManager` updates `stream.producer_state` inside `record_extent_sealed` (guarded by current `epoch`).
- **Epoch Bump & Failover Handoff (`SealExtentNodePrepare` -> `bump_epoch_and_seal_allocate` / `seal_epoch_only` -> `RegisterExtent`)**:
  - `SealExtentNodeResp` includes `stream.encode_producer_state_snapshot(Some(end_offset), ...)`.
  - In `StreamManagerStore::resolve_committed_offset`:
    - **Primary fast path**: take `reply.producer_state` and run `truncate_producer_state_blob(&blob, reply.end_offset)`.
    - **Secondary fallback quorum path**: select the `producer_state` from the responding Secondary with the highest `end_offset >= committed` (preserving persisted `stream.producer_state` when `None`), and run `truncate_producer_state_blob(&blob, committed)` so uncommitted entries above quorum are deterministically stripped.
  - `MetadataStore::bump_epoch_and_seal_allocate` and `seal_epoch_only` atomically store the truncated `producer_state` on `stream` (preserving existing `stream.producer_state` on `bump_epoch_if_unready` and metadata-only `SealedOnly` reopens).
  - `StreamManagerStore::register_epoch_replicas` (including `repair_unready_extents` and startup recovery) loads `(timestamp_floor_ms, trim_offset, producer_state)` via `get_stream_epoch_bootstrap` when `start_offset > 0` and passes it in `RegisterExtent` to **all** `Epoch + 1` replicas (`Primary + Secondaries`), hydrating even brand-new `ExtentNode`s with zero prior RAM state.
- **S3 SST v4 Optional Meta Block**:
  - Populate the already-reserved `meta_block_handle` in [`components/extent-node/src/s3_codec.rs`](../../components/extent-node/src/s3_codec.rs) with the extent-end `producer_state` snapshot during S3 flush for self-contained cold object metadata.

---

### 3.4 Wire Protocol & Client Updates (`common`, `rpc`, `client`)

Update [`components/rpc/flatbuffers/protocol.fbs`](../../components/rpc/flatbuffers/protocol.fbs), [`components/common/src/types.rs`](../../components/common/src/types.rs), [`components/common/src/errors.rs`](../../components/common/src/errors.rs), [`components/rpc/src/frame/`](../../components/rpc/src/frame/mod.rs), and [`components/client/src/lib.rs`](../../components/client/src/lib.rs):

- **FlatBuffers Schema (`protocol.fbs`)**:
  - `enum ErrorCode : ushort`: add `OutOfOrderSequence = 7`, `InvalidProducerEpoch = 8`, `UnknownProducerId = 9`.
  - `struct EntrySequenceMeta { producer_id: int64; producer_epoch: short; pad: ushort; base_sequence: int32; }` (16-byte aligned FlatBuffers struct).
  - `table Append` & `table Forward`: add `producer_id: int64 = -1; producer_epoch: short = -1; base_sequence: int32 = -1;`.
  - `table AppendBatch` & `table ForwardBatch`: add `sequences: [EntrySequenceMeta];`.
  - `table AppendAck`, `table AppendBatchAck`, & `table AppendAckError`: add `trim_offset: uint64 = 0;`.
  - `table SealExtentNodeResp`, `table UpdateExtentImmutable`, & `table RegisterExtent`: add `producer_state: [ubyte];`.
- **`StorageError` & `ClusterClient`**:
  - Add `OutOfOrderSequence { stream_id, trim_offset, message }`, `InvalidProducerEpoch { stream_id, trim_offset, message }`, and `UnknownProducerId { stream_id, trim_offset, message }` to `StorageError` (non-retriable inside `ClusterClient::append_entries` so they surface directly to `broker-core`).
  - Extend `AppendEntryInput` with `sequence: Option<EntrySequence>` (`None` for non-idempotent callers) and include `trim_offset: u64` on `AppendResult` / `AppendBatchResult`.
  - Update `StreamClient::writer_task` auto-coalescer to only coalesce unsequenced single `Append` frames (`producer_id < 0`).

---

### 3.5 Stateless `lake-broker` & Kafka Protocol Layer (`broker-core`, `protocol-kafka`)

- **MySQL Producer ID Block Allocator (in-place update in [`components/broker-core/migrations/V1__broker_initial_schema.sql`](../../components/broker-core/migrations/V1__broker_initial_schema.sql) & [`components/broker-core/src/producer.rs`](../../components/broker-core/src/producer.rs))**:
  ```sql
  CREATE TABLE broker_producer_id_block (
      id               TINYINT UNSIGNED PRIMARY KEY,
      next_producer_id BIGINT NOT NULL
  );
  INSERT INTO broker_producer_id_block (id, next_producer_id) VALUES (1, 1000);
  ```
  - `ProducerIdAllocator` atomically claims blocks of `1,000` IDs on a single MySQL connection via `UPDATE broker_producer_id_block SET next_producer_id = LAST_INSERT_ID(next_producer_id + ?) WHERE id = 1` + `SELECT LAST_INSERT_ID()`, dispensing unique monotonic `producer_id >= 1000` in memory across arbitrary stateless `lake-broker` pods and restarts.
  - Register `broker_producer_id_block` cleanup in [`tests/support/mod.rs`](../../tests/support/mod.rs).

- **`RecordBatch v2` Header Validation ([`components/broker-core/src/record_batch.rs`](../../components/broker-core/src/record_batch.rs))**:
  - Extract `producer_id` (`bytes[43..51]`), `producer_epoch` (`bytes[51..53]`), `base_sequence` (`bytes[53..57]`), and `last_offset_delta` (`bytes[23..27]`) in `parse_and_validate_record_batches` with **zero decompression**.
  - Reject `producer_id < -1`, or `producer_id >= 0` with `producer_epoch < 0`, `base_sequence < 0`, or `last_offset_delta != record_count - 1` (`CORRUPT_MESSAGE = 2`).

- **Kafka Wire Handlers ([`components/protocol-kafka/`](../../components/protocol-kafka/src/dispatch.rs))**:
  - **`SUPPORTED_APIS`**:
    - Add `(ApiKey::InitProducerId, 0, 5)` (covers Kafka 0.11 through Kafka 4.4).
    - Extend `Produce` to `(ApiKey::Produce, 3, 12)` (populating v10+ `current_leader` / `node_endpoints` when applicable; Kafka 3.7 negotiates v9/v10 and Kafka 4.3/4.4 negotiates v12).
  - **`InitProducerId` Handler (`handlers/init_producer_id.rs`)**:
    - `transactional_id == None`: allocate `producer_id` from `ProducerIdAllocator`, return `InitProducerIdResponse { throttle_time_ms: 0, error_code: NONE (0), producer_id, producer_epoch: 0 }`.
    - `transactional_id == Some(_)`: return `INVALID_REQUEST (42)` with `producer_id = -1`, `producer_epoch = -1` so transactional callers fail fast with a clear error instead of hanging.
  - **`Produce` Handler (`handlers/produce.rs`) & Error Codes (`error_codes.rs`)**:
    - Add `OUT_OF_ORDER_SEQUENCE_NUMBER = 45`, `DUPLICATE_SEQUENCE_NUMBER = 46`, `INVALID_PRODUCER_EPOCH = 47`, `UNKNOWN_PRODUCER_ID = 59`, `PRODUCER_FENCED = 90`.
    - Reject non-null `ProduceRequest.transactional_id` with `INVALID_REQUEST (42)` (or drop without appending when `acks == 0`).
    - When `acks == 0` and any batch has `producer_id >= 0`, refuse to append without emitting a response frame (preserving Kafka TCP `acks = 0` framing).
    - Populate `PartitionProduceResponse.log_start_offset` on **both** success and sequence errors (`UNKNOWN_PRODUCER_ID`, `OUT_OF_ORDER_SEQUENCE_NUMBER`, `INVALID_PRODUCER_EPOCH`) from the inline `trim_offset` returned by `ExtentNode` (`api_version >= 5`), ensuring Java `TransactionManager.canRetry` never sees the `-1` sentinel on `UNKNOWN_PRODUCER_ID`.
  - **Per-Connection `Produce` Enqueue Gate ([`components/protocol-kafka/src/server.rs`](../../components/protocol-kafka/src/server.rs))**:
    - Maintain a per-connection `oneshot` ordering chain (`ProduceEnqueueGate`) across admitted `Produce` frames (`api_key == 0`) so `ProduceRequest #k` resolves `TopicCatalog` and enqueues its `AppendBatch` frame onto `StreamClient`'s FIFO `write_tx` strictly before `ProduceRequest #(k+1)`, **releasing the gate immediately before awaiting** the quorum response so all 5 pipelined requests still replicate in a single RTT without risking `TopicCatalog` cache-miss reordering.
  - **Java `AdminClient` `CreateTopicsResponse` Compatibility ([`components/protocol-kafka/src/handlers/admin.rs`](../../components/protocol-kafka/src/handlers/admin.rs))**:
    - Populate `CreatableTopicConfigs::with_config_source(5)` (`DEFAULT_CONFIG`) on `CreateTopicsResponse` v5+ (Kafka Java `AdminClient` rejects `-1` with `IllegalArgumentException: id should be positive, id: -1`).

- **Configuration, Metrics, & Documentation**:
  - Add `producer_id_expiration_ms` to `ExtentNodeConfig` ([`components/common/src/config.rs`](../../components/common/src/config.rs)) and Prometheus counters `lake_broker_init_producer_id_total` ([`components/broker-core/src/metrics.rs`](../../components/broker-core/src/metrics.rs)) and `en_idempotent_duplicates_total` ([`components/extent-node/src/metrics.rs`](../../components/extent-node/src/metrics.rs)).
  - Update [`conf/lake-broker.toml`](../../conf/lake-broker.toml), [`README.md`](../../README.md), and [`benches/kafka_cluster.rs`](../../benches/kafka_cluster.rs) to reflect default out-of-the-box idempotent producer support.

---

## 4. Implementation Milestones (Completed)

1. **RPC & Common Types** — Done:
   - Added `EntrySequence` / `EntrySequenceMeta`, sequence fields on `Append`/`AppendBatch`/`Forward`/`ForwardBatch`, inline `trim_offset` on `Append*Ack*`, `ErrorCode` `7..9`, and `producer_state` bytes on `SealExtentNodeResp`/`UpdateExtentImmutable`/`RegisterExtent`.
2. **`ExtentNode` `ProducerStateTable` & Quorum Pipeline** — Done:
   - Implemented `ProducerStateTable` in `components/common/src/producer_state.rs` (re-exported in `extent-node`), and wired it into `Stream`, `handle_append`, `AckQueue`, `handle_forward*`, `handle_seal*`, `handle_register_extent`, and S3 SST v4 `meta_block_handle`.
3. **`StreamManager` Snapshot Persistence & Failover Handoff** — Done:
   - Added `stream.producer_state` in `components/stream-manager/migrations/V1__initial_schema.sql` and threaded truncated `producer_state` snapshots through `UpdateExtentImmutable`, `resolve_committed_offset`, `bump_epoch_and_seal_allocate`, `seal_epoch_only`, and `register_epoch_replicas`.
4. **`StreamClient` & `ClusterClient` Sequence Plumbing** — Done:
   - Threaded `EntrySequence` through `AppendEntryInput` / `append_entries`, surfaced typed sequence `StorageError`s with `trim_offset`, and added an optional enqueue gate to `append_entries` for pipelining.
5. **`broker-core` & `protocol-kafka` Handlers** — Done:
   - Added `broker_producer_id_block` in `components/broker-core/migrations/V1__broker_initial_schema.sql`, `ProducerIdAllocator`, `RecordBatch v2` producer header validation, `InitProducerId` (`v0..v5`), `Produce` (`v3..v12`) error & `log_start_offset` handling, `CreateTopicsResponse` `config_source = 5`, per-connection `ProduceEnqueueGate`, metrics, and docs/config updates.
6. **End-to-End Verification & Stock Java SDK Validation** — Done:
   - `cargo fmt --all -- --check` and `cargo clippy --workspace --all-targets -- -D warnings` clean.
   - `cargo test --workspace --lib`: **283** unit tests passing.
   - `cargo test --test kafka_integration`: **11/11** integration tests passing.
   - Verified unmodified stock Apache Kafka Java SDK `org.apache.kafka:kafka-clients` **`3.7.1`**, **`4.3.1`**, and **`4.4.0`** with default `KafkaProducer` configuration (`bootstrap.servers` + String serializers only) against a live `stream-manager` + 2 `extent-node` (`RF=2`) + `lake-broker` cluster.

---

## 5. Verification Matrix

- **Unit Tests**:
  - `ProducerStateTable`: 5-batch exact retry deduplication, 6th-batch eviction, `UnknownProducerId` (`base_seq != 0`), `InvalidProducerEpoch` (`epoch < cur`), KIP-360 epoch bump (`epoch > cur, base_seq == 0` vs `base_seq != 0`), `i32::MAX -> 0` wraparound across multi-record batches, `truncate_from_offset` (including epoch-bump rollback), idle TTL + cap eviction, and snapshot CRC/round-trip.
  - Multi-entry `AppendBatch`: atomic rejection when entry 2 fails sequence check, 0-byte duplicate return when all entries match, prefix-duplicate stripping + suffix append, and `AckQueue` quorum gating on duplicate retries under `RF = 2`.
  - `protocol-kafka` & `broker-core`: `InitProducerId` (`v0..v5`) request/response encoding, concurrent `ProducerIdAllocator` block exhaustion/uniqueness, and `RecordBatch v2` negative epoch/sequence & `lastOffsetDelta` validation.
- **Integration Tests ([`tests/kafka_integration.rs`](../../tests/kafka_integration.rs) / `tests/kafka_integration/`)**:
  - Out-of-the-box `confluent-kafka` `KafkaProducer` (default `enable.idempotence=true`, `max.in.flight=5`, all 5 compression codecs).
  - Network retry simulation: re-sending committed batches returns identical `base_offset` and `LogAppendTime` `log_append_time_ms` while `Fetch` observes each record **once**.
  - Sequence error recovery: `OUT_OF_ORDER_SEQUENCE_NUMBER (45)`, `INVALID_PRODUCER_EPOCH (47)`, `UNKNOWN_PRODUCER_ID (59)` with valid `log_start_offset >= 0` triggering client epoch-bump recovery, and `i32::MAX -> 0` wraparound.
  - Failover & VIP tests: idempotent retries across **broker pod crash**, **VIP (`advertise_vip`) connection switching across pods**, and **Primary `ExtentNode` isolation/crash (`Seal-and-New` to a fresh 3rd `ExtentNode`)** with zero duplicates and gap-free offsets.
- **Stock Apache Kafka Java SDK Verification**:
  - Run a standalone Java test client using unmodified `org.apache.kafka:kafka-clients` (`3.7.1` and `4.3.1`/`4.4.0`) configured **only** with `bootstrap.servers` + serializers against a live `lake-broker` + `StreamManager` + `ExtentNode` cluster, verifying multi-batch pipelined `KafkaProducer.send` + `KafkaConsumer.poll` works out-of-the-box.

---

## 6. Performance & Latency Impact

### Steady-State Running (Produce & Fetch)
- **Fetch path**: **Zero overhead** (`0` extra bytes in `ENTRY_HEADER_SIZE = 16`, no `ProducerStateTable` access, zero-decompression `RecordBatch v2` header patching unchanged).
- **Produce path (`lake-broker` + `ExtentNode`)**:
  - **0 extra network RTTs**: `InitProducerId` allocates in memory from 1,000-ID MySQL blocks; `ProduceEnqueueGate` releases immediately after pushing onto `StreamClient::write_tx` (before awaiting quorum ACKs), preserving full 1-RTT replication pipelining.
  - **Sub-microsecond CPU & minimal wire overhead**: `lake-broker` inspects 14 bytes already in L1 cache during the 61-byte header validation; Primary `ExtentNode` acquires an uncontended `parking_lot::Mutex` (already single-writer serialized via `stream.in_flight` and outside `StreamInner`'s `RwLock`) to validate/update the inline 5-batch `SmallVec` ring (~50–150 ns/batch), plus 16 bytes per batch in FlatBuffers `AppendBatch.sequences` / `ForwardBatch.sequences`.
  - **Client-side concurrency note**: Apache Kafka's client specification caps `max.in.flight.requests.per.connection <= 5` when `enable.idempotence=true` (compared to `16` in non-idempotent micro-benchmarks). Under normal batching (`batch.size >= 16 KiB` or `linger.ms >= 1`) or multiple producers this has negligible effect; only a single unbatched `linger.ms=0` producer over higher-RTT links observes reduced client-side pipelining depth (`5` vs. `16`).
  - **Single-entry fast path**: `ProducerStateTable::plan_batch` fast-paths single-entry batches (`items.len() == 1`, the standard Kafka `Produce` case) directly to `check_entry` with zero overlay `HashMap` allocation.

### Autonomous Extent Rollover (`ExtentFull`)
- **0 ms added to the write hot path**: `producer_state` is encoded and checkpointed asynchronously inside `UpdateExtentImmutable` after quorum drain (`PendingSealBarrier`), reusing the existing `FOR UPDATE` MySQL transaction.

### `Seal-and-New` Failover
- **0 extra MySQL transactions and 0 extra `RegisterExtent` queries**:
  - `bump_epoch_and_seal_allocate` executes one additional `UPDATE stream SET producer_state = ? WHERE stream_id = ?` inside the **existing** `FOR UPDATE` transaction.
  - `register_epoch_replicas` reads `s.producer_state` in the **existing** `get_stream_epoch_bootstrap` `SELECT` alongside `s.trim_offset` and transmits it inline in the parallel `RegisterExtent` RPCs.
- **Expected failover latency impact**: For typical partition workloads (tens to hundreds of active producers, ~60–160 bytes each -> a few KiB blob), failover adds **sub-millisecond to a few milliseconds** depending on underlying MySQL latency. Only partitions accumulating thousands of concurrently active producers (bounded by `MAX_PRODUCERS_PER_STREAM = 65,536`, up to a multi-MB `MEDIUMBLOB` in the worst case) incur proportionally larger MySQL and `RegisterExtent` transfer time.

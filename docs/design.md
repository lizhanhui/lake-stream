# Lake Stream Architecture & Design

## Motivation

Replace cloud block-based disk storage with object storage (S3-compatible) to reduce cost while serving **both append-only streaming logs and ordered distributed key-value state** from a single shared storage tier. Object storage has low IOPS and higher latency, so a replicated in-memory / local-journal Extent Layer serves hot data. Following the [WAS (Windows Azure Storage)](papers/windows-azure-storage.pdf) two-layer design:

- The **Stream Layer** (`StreamManager` + `ExtentNode`) employs seal-and-new to achieve consistency, availability, and partition tolerance through separation of concerns, backing Kafka/MQTT message streams, private SQS payload logs and private WAL streams.
- The **Partition Layer** (`PartitionManager` + `PartitionServer` + `slatedb-wal` + `partition-client`) layers ordered, group-atomic LSM key-value ranges (SlateDB) directly over private LakeStream WAL streams and S3 SSTs/manifests, eliminating external KV infrastructure for stateful workloads such as MQTT retained messages and SQS delivery state.

## Core Abstractions

### Stream

An ordered, append-only sequence of variable-stride entries (`offset_span >= 1`: `1` for single MQTT/native records, `lastOffsetDelta + 1` for Kafka `RecordBatch`es). Each extent maintains a heap-allocated 4 KiB byte-sparse dual index (`SparseExtentIndex`: `offset_index` + per-span max `time_index`) mapping logical offsets and timestamps to arena byte positions.

### Extent

The unit of replication and the unit of S3 flush. A stream is composed of an ordered list of extents.

- **Active (unsealed, mutable)**: At most one per stream. Accept appends. Replicated via broadcast replication across a configurable number of nodes (replication factor, per-stream, typically 2).
- **Sealed**: Immutable. Eligible for S3 flush. Once flushed to S3, they can be evicted from memory. 
- **Flushed**: Sealed + uploaded to S3. Served from S3 (with read cache) on demand. Flushed extents are evicted from memory to free up space for active extents and new appends — immediately on flush when exceeding `cache_extents`, and after `flushed_cache_ttl_secs` (default 300s) on idle streams. Cold S3 object retention/TTL is delegated to S3 bucket lifecycle policies.

**Storage Class** — Each stream has a `storage_class` property set at creation time:
- **Memory** (0): Sealed extents are NOT uploaded to S3. Eviction happens when the `cache_extents` limit is reached — oldest sealed extents are dropped from memory. Data is lost after eviction (acceptable for ephemeral/transient workloads).
- **S3** (1, default): Sealed extents are uploaded to S3 by the Primary. Eviction from memory only after the extent is flushed (uploaded). Data is durable in S3.
- **JournalS3** (2): Financial-grade `RPO = 0` durability combining `S3` cold storage with a **Primary-only local `io_uring` ring-buffer journal** (`components/journal`: `WriteFixed` + `O_DIRECT` + `RWF_DSYNC`, SIMD `crc-fast` CRC32C). Client ACKs gate on both write quorum and local Primary `RWF_DSYNC` durability (`min(quorum_offset, journal_durable_offset)`), surviving simultaneous full-cluster power loss before S3 flush while imposing **zero disk overhead** on `Memory`/`S3` streams and Secondaries. Stream Manager places `JournalS3` streams exclusively on `journal_enabled` ExtentNodes, and proactive 80% high-watermark tail reclamation (`SealReason::JournalReclaim`) seals and flushes quiet streams to S3 before the ring wraps (see [docs/plan/storage-class-journal-s3.md](plan/storage-class-journal-s3.md) and [docs/plan/journal-proactive-reclaim.md](plan/journal-proactive-reclaim.md)).

**Timestamp Type** — Each stream has an immutable `timestamp_type` policy set at creation time (mirroring Kafka's `message.timestamp.type`):
- **LogAppendTime** (0, default): Primary always stamps monotonic server time (`max(unix_now_ms(), stream.last_timestamp_ms)`, seeded across epochs from `MAX(extent.max_timestamp)`), overwriting any client-supplied value.
- **CreateTime** (1): Primary stores client-supplied timestamps verbatim (including Unix epoch `0` and out-of-order values) with zero header rewrites on batch ingest.

### Seal-and-New

When a trigger fires (size threshold, time interval, node failure, or **extent full**):

For **extent full**: handled autonomously by the Primary Extent Node within the current epoch — see "ExtentFull handling" below. Stream Manager is not involved.

For **client timeout or failure recovery**: the `SEAL_STREAM_MANAGER` opcode (0x06) is used. The client sends `seal(stream_id, epoch)` to the Stream Manager, which:

**Client Seal (`SealStreamManagerRequest`)**:
1. Client sends `Seal(stream_id, epoch)` to Stream Manager (client seals by epoch, not `extent_id`).
2. **Phase 1 (Prepare)**: Stream Manager looks up the active extent (falling back to `get_latest_extent_at_epoch` if an autonomous `SealedOnly` backpressure seal already sealed the epoch's tail without creating a successor) and replica set for that epoch, then sends a single bounded `SealExtentNodePrepare` to the Primary (`100ms` timeout for `RF >= 2`). Because every replica is eagerly registered via `RegisterExtent` when the epoch is established, an absent or in-place restarted ExtentNode returns `SealExtentNodeRespError(UnknownStream)` instead of fabricating `Ok(start_offset)` (while still fencing `epoch` in `sealed_epochs`). If the Primary replies `Ok`, its sealed extent and local append frontier are authoritative (Primary defers S3 flush until Phase 2 Commit). Otherwise (timeout or RPC error on `RF >= 2`), SM falls back to sealing **Secondaries only**, requiring a strict intersecting seal quorum of `fallback_seal_quorum(rf) = rf - (rf / 2 + 1) + 1` (`RF=2 → 1`, `RF=3 → 2`, `RF=5 → 3`). If Secondary quorum is unavailable and Phase 1 failed only due to the `100ms` probe timeout, SM retries the Primary once with the full RPC timeout. When quorum is still unavailable: (a) for `StorageClass::Memory` and `StorageClass::S3`, if **every** replica affirmatively returned `UnknownStream` (proving full volatile RAM wipe across the replica set, never a network partition), SM automatically truncates to the epoch's durable metadata floor (`get_epoch_durable_floor`, pruning lost unflushed extents and truncating `producer_state`) and bumps the epoch (`sm_data_loss_seals_total{trigger="auto"}`); (b) when replicas are unreachable or `StorageClass::JournalS3` lacks its journal, SM remains fail-closed until an operator explicitly invokes `lsctl repair stream <stream|--all> --accept-data-loss` (`Opcode::RepairStream = 0x42`), which tries normal quorum first, then best-effort max surviving Secondary (with immediate DR S3 flush), then durable metadata floor (`sm_data_loss_seals_total{trigger="manual"}`). Any unreachable replica address that timed out or errored in Phase 1 is recorded in `SealResolution::failed_addrs` and excluded by `Allocator::pick_nodes_excluding` when selecting the replacement replica set (when `>= quorum` other alive nodes exist), preventing frozen or partitioned nodes from being picked before heartbeat expiry.
3. **Atomic Epoch Bump & Reconciliation**: Stream Manager executes a single metadata transaction (`bump_epoch_and_seal_allocate`, MySQL `SELECT epoch ... FOR UPDATE` or Raft `CmdBumpEpochAndSealAllocate`): clamps `end_offset` against `prior_epoch_floor` and any already-`Flushed` extent in `expected_epoch`, atomically upserts reconciled autonomous predecessor extents, prunes non-`Flushed` superseded extents above the resolved seal point, seals and clamps remaining extents, marks 0-record sealed extents `Flushed`, atomically persists the truncated `stream.producer_state` snapshot (`ProducerStateUpdate::{Preserve, Replace}`), allocates the successor extent, inserts a persisted `epoch_transition` row (`ActivationState::Pending`, `Phase2State::Pending` for the sealed tail — the explicit two-axis state machine replacing the former `primary_ready`/`commit_pending`/`epoch_sealed` bits), and snapshots each replica's current `incarnation_id` into `stream_replica.node_incarnation` (so in-place restarts on the same IP/pod are detected immediately before heartbeat expiry).
4. **Eager Replica Registration, Readiness & Phase 2 (Commit)**: Under the per-stream `StreamGate` permit, SM dispatches `RegisterExtent` (carrying `timestamp_floor_ms`, `trim_offset`, and the truncated `producer_state` snapshot) concurrently (`join_all`, 1 RTT) to the new **Primary (`role = 0`) and all Secondaries (`role = 1..rf-1`)**, **waits for all replica ACKs**, and only then flips activation `Pending → Ready` (hiding not-yet-Ready successors from `DescribeStream`/`DescribeExtent`/`Seek`). Only after `Ready` does it spawn detached `SealExtentNodeCommit` delivery (returning `SealExtentNodeCommitResp`, also truncating uncommitted `ProducerStateTable` entries above `end_offset`) to old replicas — so in-flight appends wake with the new route already visible — and, if Primary lost state or died on an S3 stream (not on a mere 100ms timeout against a live Primary), triggers immediate DR `FlushExtent` for all sealed extents of the old epoch. Phase 2 is spawned only once a successor epoch is client-visible: on failure exits (and on `Superseded`/metadata-error exits before any later epoch is `Ready`) it stays `Pending`, because waking the predecessor's blocked appends earlier would only make them issue redundant seals. Any interrupted step leaves the transition row non-terminal; `StreamController`'s leadership-fenced transition loop (`reconcile_sweep`, plus stale-seal retries and SM startup) resumes it from its recorded state without intra-SM claim/lease contention.
5. Stream Manager responds to the client with the validated `(new_epoch, primary_addr)` pair. Writes resume immediately.

**Why SM eagerly registers all replicas (`Primary + Secondaries`) before activation `Ready`**: Dispatching `RegisterExtent` to Primary (`role = 0`, carrying `secondary_addrs`) and all Secondaries (`role >= 1`, empty `replica_addrs`) in parallel costs the same single cold-path RTT as Primary-only registration, guarantees 100% of rows in `stream_replica` hold live RAM state before any client writes, clears `FLAG_INIT_FORWARD` on the initial epoch extent (skipping `ForwardInitExtent` on the first write), and makes an absent stream/epoch on `SealExtentNodePrepare` unambiguously prove volatile restart/data loss. `ForwardInitExtent` is restricted strictly to within-epoch autonomous rollovers (`extent_id + 1`) on already-registered Secondaries and never creates streams or initializes new epochs. Inspect any transition with `lsctl describe transitions <stream>` (states, attempts, owner, last error, event timeline).

**ExtentFull handling — Epoch-Based Autonomous Extent Creation**: When the Primary's arena is exhausted, the transition is handled **entirely within the Extent Node** — Stream Manager is not on the critical path. The system uses a **stream epoch** model:

1. **Stream Epoch**: Each stream has an epoch. Within an epoch, the replica set (Primary + Secondaries) is fixed. SM only bumps the epoch on failure recovery or rebalancing.

2. **Autonomous Creation & Quorum-Gated Lifecycle**: When the Primary's active extent fills up, the **stream-level leader** (pipelined group commit) handles the hot-path transition inline (~20 µs):
   - Seals the current extent locally (atomic `limit_offset` store) and sends `ForwardChecksum` inline on the FIFO downstream channel
   - Immediately creates a successor extent with the next sequential ID (same replica set, same epoch) and retries the triggering append — **the client never sees an error and hot writes never stall**
   - Secondaries create the within-epoch successor via `ForwardInitExtent` ahead of the successor's first `ForwardBatch`
   - Registers a `PendingSealBarrier` in `AckQueue`: once write quorum (`Primary + RF/2 Secondaries`) covers `[start_offset, end_offset)` (immediate for `RF = 1`), the Primary marks `FLAG_QUORUM_SEALED` and sends an ACKed `UpdateExtentImmutable` RPC (with explicit `start_offset`) to SM; only upon receiving `UpdateExtentAck { epoch_active: true }` does it mark `FLAG_SM_SEAL_ACKED` and enqueue the extent to `s3_flusher`

3. **Stream-Level Leader Election**: The pipelined group commit leader election (`in_flight` counter + follower channel) operates at the **Stream level**, not the Extent level. This means:
   - Only one thread writes to any extent in a stream at any time
   - Extent transitions happen within the leader's turn — no re-election, no race
   - Followers queued during the transition are processed on the new extent after it's created
   - Message ordering is preserved by construction (single writer + FIFO channel)

4. **Causal SM Metadata Pipeline**: Lifecycle RPCs follow strict request-response causal order: `Quorum Drain -> UpdateExtentImmutable -> UpdateExtentAck -> s3_flusher Upload -> UpdateExtentFlushed -> UpdateExtentAck -> ForwardFlushed -> ForwardFlushedAck`. If the Primary fails before `UpdateExtentImmutable` completes, SM reconciles quorum-sealed extents atomically at the next epoch bump.

5. **Epoch Bump**: SM bumps the epoch when the replica set needs to change (node failure, rebalancing). SM sends `Seal(stream_id, epoch)` to the Primary, waits for it to seal, reconciles metadata, then allocates a new epoch with a new replica set.

This eliminates the SM round-trip (1 EN↔SM RTT + MySQL transaction + 1 SM↔EN RTT) from the extent-full critical path, reducing it to a local seal + arena allocation (~microseconds).

**Consistency** is resolved on the sealed extent (backward-looking). **Availability** is provided by the new extent (forward-looking). The system never blocks writes to achieve consistency.

## Architecture

The storage layer runs as a **dedicated Rust process** (`lake-stream`). This layer provides:

- **No GC pauses**: The storage service holds gigabytes of in-memory message data. GC stop-the-world events at this scale would stall replication ACKs and cause false failure detections. Rust gives deterministic deallocation.
- **Zero-copy I/O**: Broadcast replication forwards bytes from Primary to all Secondaries. Rust's `bytes::Bytes` (reference-counted buffers) enables zero-copy forwarding without the copy overhead.
- **Precise memory control**: The service has a hard memory budget. Rust enforces it precisely.
- **Enforced boundary**: A process boundary prevents accidental coupling of protocol logic with storage internals.

### Process Architecture

```
  Client Application                 Rust Process (Storage Service)
 ┌─────────────────────────┐            ┌──────────────────────────────┐
 │                         │            │  lake-stream (Rust/Tokio)    │
 │                         │            │                              │
 │                         │            │  Stream Manager              │
 │                         │            │  - Extent lifecycle          │
 │                         │  Custom    │  - Seal-and-new              │
 │                         │  TCP       │  - Metadata (MySQL client)   │
 │                         │ ◄────────► │                              │
 │  - StreamClient         │  Protocol  │  Extent Nodes                │
 │                         │            │  - Broadcast replication     │
 │                         │            │  - S3 flush                  │
 │                         │            │  - Read cache                │
 │                         │            │                              │
 └─────────────────────────┘            └──────────────────────────────┘
                                                     │
                                               ┌─────▼─────┐
                                               │  S3 Bucket │
                                               │  (cold)    │
                                               └────────────┘
```

### Broadcast Replication Topology

The replication factor (RF) is a per-stream setting supplied at `CreateStream` time (supports 1-N, typically 2; the server requires RF >= 1 and rejects 0). Each active extent is replicated across RF nodes. Following WAS paper terminology, the first node is the **Primary** and subsequent nodes are **Secondaries**.

- **Primary**: Sole append acceptor. Assigns monotonic sequence numbers. Broadcasts writes to all Secondaries in parallel (O(1) hop latency).
- **Secondary**: Receives forwarded writes directly from Primary. Returns cumulative watermark ACKs to Primary.
- **Quorum ACK**: Primary waits for ACKs from a quorum of replicas (itself + `RF/2` secondaries) before ACKing clients. This tolerates minority failures without blocking.

```
RF=2 (typical):  Primary broadcasts to Secondary

                          +------------------+
                          | Stream Manager   |
                          | (Metadata via    |
                          |  MySQL)          |
                          +--------+---------+
                                   |
                   stream/extent metadata, seal/allocate
                                   |
              +--------------------+--------------------+
              |                                         |
        +-----+-----+                            +-----+-----+
        | ExtentNode |    broadcast append        | ExtentNode |
        | (Primary)  | =========================> | (Secondary)|
        |  in-mem    | <--- watermark ACK ------- |  in-mem    |
        +-----------+                             +-----------+
              |
        S3 Flusher
              |
        +-----v-----+
        |  S3 Bucket |
        |  (cold)    |
        +------------+

RF=3 (optional, quorum = Primary + 1 Secondary):

                          +-----------+
              +=========> | ExtentNode|
              |           |(Secondary)|
              |           +-----+-----+
              |                 |
              | watermark ACK   | watermark ACK
              |   (from S1)     |   (from S2)
              |                 |
        +-----+-----+    +-----+-----+
        | ExtentNode| <= | ExtentNode|
        | (Primary) |    |(Secondary)|
        +-----------+    +-----------+
              |                ^
              +================+
                broadcast append

        Primary broadcasts to BOTH secondaries in parallel.
        BOTH secondaries send watermark ACKs back to Primary.
        Quorum ACK: Primary + 1 of 2 secondaries (RF/2 = 1).
```

All Extent Nodes, S3 Flusher, and S3 Reader run as Extent Node processes. Stream Manager nodes run as separate Stream Manager processes. Client applications communicate with the Rust storage service via a custom TCP protocol.

**Stream Manager Clustering**: Stream Manager uses a unified **Single-Leader** cluster model across both pluggable metadata backends (`mysql` for MySQL / OceanBase and `raft` for embedded OpenRaft + RocksDB). Clients and Extent Nodes may connect to any Stream Manager instance over a multiplexed TCP connection; Follower/standby SMs transparently forward RPC frames over internal `raft_port` (`9802`) to the active Leader. Only the Leader executes `StreamManagerStore` (serialized per `StreamId` via `StreamGate`), `EnClientPool`, `ControllerManager` (`NodeController`, `StreamController` including its dedicated transition loop, and `GcController`), and leader-local ephemeral state (`SuspectRegistry` cleared directly on `Connect`/`Heartbeat` and wiped on `follower -> leader` transitions, plus `stale_flush_tracker`). `CreateStream` (`Epoch(0)` spec) and `IsolateNode`/`UnisolateNode` (`Draining + drain_mode` / `Alive`) follow a Kubernetes-style declarative controller model: RPC handlers persist desired state, wake the responsible controller, and return immediately. Node metrics for load-aware placement are persisted in metadata on every heartbeat.

Leadership is elected via OpenRaft consensus in `raft` mode or a single-row lease (`stream_manager_leadership` with `peer_addr`) in `mysql` mode. The `bump_epoch` operation uses a compare-and-swap guard (`expected_epoch`) to prevent double-bumps across leadership transfers.

**EN Multi-SM Failover**: Each Extent Node maintains **one** `request_id`-multiplexed `StreamManagerSession` TCP connection to a Stream Manager node (`stream_manager_addrs`). On connection loss or retriable forwarding error from a partitioned Follower SM, the EN invalidates the session and fails over round-robin to the next SM address.

### Components

| Component | Language | Role |
|-----------|----------|------|
| **Storage Service (lake-stream)** | Rust | Dedicated process. Extent nodes, stream manager, broadcast replication, S3 flush/read. |
| **Stream Manager** | Rust | Metadata coordinator within storage service. Manages stream->extent mappings, seal/allocate, offset translation. MySQL client for metadata persistence. |
| **Extent Node** | Rust | Holds in-memory extent replicas. Participates in broadcast replication (Primary broadcasts, Secondaries ACK). Optionally attaches a local `components/journal` ring-buffer reactor for `StorageClass::JournalS3` Primaries and runs the non-blocking proactive tail-reclamation worker. |
| **Journal (`components/journal`)** | Rust | Standalone `io_uring` (`WriteFixed` + `O_DIRECT` + `RWF_DSYNC`) circular ring-buffer WAL for `StorageClass::JournalS3` Primaries (with portable non-Linux fallback). Manages dual ping-pong 4 KiB CRC32C superblocks, 4 KiB-aligned `JournalBatch` frames with SIMD `crc-fast` checksums, `ExtentPinTracker` high-watermark tail reclamation, and crash-boundary replay. |
| **S3 Flusher** | Rust | Background task on Primary Extent Node. Enqueues autonomous uploads only after quorum drain (`PendingSealBarrier`) and SM `UpdateExtentAck { epoch_active: true }` (or SM-directed `SealExtentNodeCommit` / DR `FlushExtent`). Encodes sealed extents with chunk compression and uploads to object storage via `object_store` (automatic multipart for large objects across S3/COS/MinIO, GCS, Azure Blob, local FS, and in-memory backends), retrying indefinitely with exponential backoff capped at 30s (HEAD check on retry to skip if a peer already uploaded) and draining queued flushes deterministically on `SIGTERM` within `shutdown_flush_timeout_secs`. Notifies SM via ACKed `UpdateExtentFlushed` RPC (SM enforces strict `Sealed → Flushed` and delivers ACKed `ForwardFlushed` to alive replicas). |
| **S3 Reader** | Rust | Statelessly fetches flushed extents from S3 via range reads (`s3_key`) with an O(1) bounded `lru::LruCache`. |
| **Unified Broker (`broker`)** | Rust | Multi-protocol broker (`broker-core` + `protocol-kafka` + `protocol-mqtt` + `protocol-sqs` + `partition-client` + mandatory embedded `partition-server`, zero SQL/manager driver dependencies) serving optional Apache Kafka (`9092`), optional MQTT 3.1.1/5.0 (`1883`/TLS/WS/WSS), and opt-in AWS SQS HTTPS (`9324`) over a single shared `Arc<BrokerContext>` with `BrokerMesh` (`9093`, bounded per-peer sequenced route FIFO + HMAC-authenticated `SqsPeerRpc`), `AdaptiveTrieGeneralization`, zero-decompression `RecordBatch v2` pass-through, Partition Manager metadata authority, Partition KV state (Table `1` MQTT `NS 1..=6`, Table `2` `mqtt_routes`, Table `3` `kafka_group_payloads`, Table `20` SQS), and zero-bridge Kafka <-> MQTT routing. |
| **Partition Manager (`partition-manager`)** | Rust | Independent WAS-style control plane (`:7900` general/bulk + `:7901` dedicated lifecycle listener) owning declarative `[[tables]]` layouts, automatic `PartitionServer` enrollment and placement, serving grants, controlled range handoffs (`BeginMove`/`Release`/`Claim`/`Ready`), pre-open two-store automatic failover, explicit crash isolation confirmation (`ConfirmIsolation`), load-driven whole-range balancing (`RangeBalancer`), and broker metadata authority (broker registry & incarnation deaths, topics, typed binding staging, ATG, Kafka coordinator fencing, group descriptors/manifests, retired upload GC, committed offsets, and producer ID blocks). Pluggable MySQL / OceanBase or OpenRaft + RocksDB metadata backend with transparent follower-to-leader forwarding. |
| **Partition Server (`partition-server` + `slatedb-wal`)** | Rust | Embedded inside every `broker` (automatically enrolled with PM on startup) hosting SlateDB LSM range partitions over private LakeStream WAL streams (`slatedb-wal`) and S3 SSTs/manifests. Provides pipelined zero-linger group commit, lock-free `DurabilityLevel::Remote` reads, universal linearizable `DeadGapIndex` (eliminating memtable tombstone scan amplification), a shared host-level Foyer hybrid (RAM + optional local SSD) `SplitCache`, dirty-only periodic L0 memtable flushes, and WAL replay from `manifest.replay_after_wal_id + 1`. |
| **Partition Client (`partition-client`)** | Rust | Internal routed KV client exposed via `BrokerContext::kv` with a cached partition map (zero PM round trips on warm routes), in-process local dispatch, full-duplex multiplexed TCP lanes carrying zero-copy FlatBuffers + `aws-lc-rs` hardware-accelerated HMAC-SHA256 frames, parallel cross-range `multi_get`, and ordered bounded scans. |
| **Admin CLI (`lsctl`)** | Rust | Cluster inspection, scheduled node decommissioning (`describe extent-node/stream/extent`, `isolate [--wait]`, `unisolate` over Stream Manager FlatBuffers RPC), and MQTT-to-Kafka exchange binding administration (`binding list/add/remove/set` over Kafka TCP Admin RPCs). |

### Custom TCP Wire Protocol

**Length-Field + FlatBuffers Metadata + Optional Binary Bulk Payload** format (`[frame_length: u32 BE][metadata_length: u32 BE][flatbuffer_metadata][binary_bulk_payload]`) for evolvable schemas, verifier-backed safety, zero-split in-place metadata decoding, and zero-copy scatter-gather (`writev`) bulk payload transmission.

- **Write-path batching & optional idempotent sequence metadata**: `AppendBatch` / `AppendBatchAck` carry contiguous universal 16-byte-framed entries (`[payload_len: u32 BE][timestamp_ms: u64 BE][offset_span: u32 BE][payload]...`) between client and Primary (exposed via `append_batch()` and `append_entries()`, and also used automatically via zero-linger auto-coalescing in `StreamClient::writer_task`, which dispatches coalesced waiter timestamps via `AppendBatchAck.timestamp_type`). Optional FlatBuffers `EntrySequenceMeta` (`producer_id`, `producer_epoch`, `base_sequence`) on `Append`/`AppendBatch`/`Forward`/`ForwardBatch` carries protocol-agnostic idempotent sequence metadata (0 wire bytes when omitted) without altering the 16-byte arena/S3 entry format, while `Append*Ack*` carries inline `trim_offset` and typed sequence error codes (`OutOfOrderSequence = 7`, `InvalidProducerEpoch = 8`, `UnknownProducerId = 9`). Primary replicates to Secondaries via `ForwardBatch`, zero-copy slicing directly from its `Arc<ArenaBuffer>` so both Primary and Secondary perform a single contiguous `memcpy` + single SIMD CRC32 per batch and Secondary returns a single cumulative `Watermark`.
- **Management & operational RPCs**: `DescribeStream` (`0x30`), `DescribeExtent` (`0x32`), `Seek` (`0x34`), `SeekTimestamp` (`0x36`), `DescribeNode` (`0x38`), `IsolateNode` (`0x3A`), and `UnisolateNode` (`0x3C`) provide full stream/extent/node inspection and scheduled node isolation over the same TCP listener.

[Frame Format](frame-format.md) specifies the exact wire layout, FlatBuffers schema (`components/rpc/flatbuffers/protocol.fbs`), and per-opcode message variants.

#### Connection Model

- Clients maintain a **connection pool** to the storage service (one pool per Extent Node).
- Connections are multiplexed: multiple in-flight requests per connection, correlated by Request ID.
- Tokio on the Rust side handles async I/O with `tokio::net::TcpListener`.

### Rust Crate Structure (Cargo Workspace)

The Rust storage layer is organized as a **Cargo workspace** with multiple crates. Crates under `components/` are all shared libraries; `src/bin/` contains the binary entry points for the two server process types (**Extent Node** and **Stream Manager**) plus the cluster administration CLI (**`lsctl`**).

```
lake-stream/                           (Workspace root)
├── Cargo.toml                         -- Workspace definition + root package
├── Cargo.lock
├── src/
│   ├── lib.rs                         -- Root library exports
│   ├── telemetry.rs                   -- logforth logging + fastrace OTLP/console tracing setup
│   └── bin/
│       ├── extent-node.rs             -- Binary: Extent Node process (depends on extent-node crate)
│       ├── stream-manager.rs          -- Binary: Stream Manager process (depends on stream-manager crate)
│       ├── broker.rs                  -- Binary: Unified Broker (Kafka TCP 9092 + MQTT TCP 1883 + opt-in SQS HTTPS 9324 + BrokerMesh 9093 + embedded PS 7921)
│       └── lsctl/                     -- Binary: Admin CLI (describe/isolate/unisolate ExtentNodes + binding list/add/remove/set)
│           ├── main.rs                -- Entrypoint / module wiring
│           ├── cli.rs                 -- clap command and argument definitions
│           ├── commands.rs            -- Command orchestration and StreamManager/Kafka operations
│           ├── output.rs              -- JSON views and human-readable table renderers
│           └── partition.rs           -- lsctl partition subcommands
│
└── components/                        (All library crates, shared across the workspace)
    │
    ├── snafu-virtstack/               -- GreptimeDB-style StackError + virtual stack trace formatting
    ├── snafu-virtstack-macro/         -- #[stack_trace_debug] proc macro for snafu errors
    │
    ├── common/                        -- Base types, config, errors, producer_state (serde, toml, nix; zero DB/Raft driver dependencies)
    │   └── src/lib.rs
    │       ├── types.rs               -- StreamId, ExtentId, Offset, EntrySequence, Opcode, ErrorCode, StorageClass, TimestampType, NodeState, ExtentState
    │       ├── producer_state.rs      -- Shared ProducerStateTable (5-batch ring, multi-epoch rollback, CRC32 snapshot codec)
    │       ├── config.rs              -- ExtentNodeConfig, StreamManagerConfig
    │       ├── errors.rs              -- Error types and conversions
    │       └── hasher.rs              -- IdentityBuildHasher for StreamId maps
    │
    ├── rpc/                           -- Custom TCP wire protocol (FlatBuffers metadata + length-field framing)
    │   ├── flatbuffers/protocol.fbs   -- FlatBuffers schema compiled by build.rs via flatc
    │   └── src/lib.rs
    │       ├── frame/                 -- Wire format encode/decode: length-field + FlatBuffers metadata + payload
    │       ├── codec.rs               -- Tokio Encoder/Decoder for frame framing
    │       ├── vectored.rs            -- Zero-copy scatter-gather (`writev`) frame batch transmitter
    │       └── payload.rs             -- Structured payload encode/decode helpers
    │
    ├── server/                        -- Server infrastructure (depends: common, rpc, tokio)
    │   └── src/lib.rs
    │       └── handler.rs             -- RequestHandler trait, serve_connection, accept_loop
    │
    ├── client/                        -- Client library (depends: common, rpc)
    │   └── src/lib.rs                 -- StreamClient (single connection) + ClusterClient (pooled router)
    │
    ├── journal/                       -- Standalone local ring-buffer journal for StorageClass::JournalS3 (depends: common, io-uring, crc-fast)
    │   └── src/
    │       ├── lib.rs                 -- JournalConfig, JournalEngine, CompletionSink (on_stream_durable, on_reclaim_needed), queued_bytes accounting
    │       ├── format.rs              -- Dual ping-pong 4 KiB Superblock, 4 KiB-aligned BatchHeader / PadWrap, JournalRecord, SIMD crc-fast CRC32C
    │       ├── tracker.rs             -- ExtentPinTracker (tail_lsn advancement + collect_reclaim_candidates with per-extent cooldown)
    │       ├── replay.rs              -- Crash-safe tail-to-head ring scanner & torn-write CRC32C truncation
    │       ├── uring_engine.rs        -- Linux io_uring WriteFixed + O_DIRECT + RWF_DSYNC reactor (eventfd wakeup, OOO CQE prefix, high-watermark reclaim)
    │       ├── portable_engine.rs     -- Non-Linux pread/pwrite/fdatasync fallback reactor
    │       └── error.rs               -- Typed JournalError (RingFull, RecordTooLarge, ReactorClosed, Io)
    │
    ├── extent-node/                   -- Extent Node library (depends: common, rpc, server, client, journal)
    │   └── src/
    │       ├── lib.rs                 -- run(): Extent Node bootstrap, heartbeat to Stream Manager
    │       ├── extent.rs & extent/    -- Split Extent (lock-free Sync reader) + !Sync ExtentWriter (zero Mutex), write.rs, replicate.rs, SparseExtentIndex, and encapsulated unsafe arena.rs
    │       ├── stream.rs & stream/    -- Stream: lock-free single-writer StreamWriterCell (pipeline.rs) + unified ArcSwap<StreamView>, extent pool recycling, seal-and-new
    │       ├── metrics.rs             -- Prometheus & OTLP metrics + HTTP /healthz, /readyz, /metrics server
    │       ├── store/                 -- ExtentNodeStore: split into focused submodules
    │       │   ├── mod.rs             -- ExtentNodeStore struct, construction, accessors, RequestHandler dispatch
    │       │   ├── types.rs           -- ExtentUpdate, ReplicaInfo, StreamJob, StreamOps
    │       │   ├── append.rs & append/ -- Write/append path, pipelined group commit (drain.rs), rollover.rs, raw_batch.rs, append_batch_inner.rs, split_batch.rs
    │       │   ├── forward.rs         -- Async single-writer replication receive: Forward, ForwardBatch, ForwardInitExtent, ForwardChecksum, ForwardFlushed
    │       │   ├── register.rs        -- RegisterExtent handler (SM → EN)
    │       │   ├── read.rs            -- Lock-free StreamView Read (hot memory + S3 cold fallback), QueryOffset, and LookupTimestamp handlers
    │       │   ├── seal.rs            -- Seal, ReportExtents, FlushExtent, DeleteStream, build_seal_predecessor_payload
    │       │   ├── shutdown.rs        -- SIGTERM self-isolation, quorum-safe local seal via StreamOps, and S3 flush drain
    │       │   └── tests/             -- Unit tests for store operations
    │       ├── stream_manager_client.rs -- StreamManagerClient: RAII heartbeat + ordered request-response UpdateExtent* RPCs (with UpdateExtentAck retry & shutdown barrier)
    │       ├── downstream.rs          -- DownstreamPool: ArcSwap-backed sharded per-node-addr TCP for broadcast forwarding & off-lock PendingSealBarrier completion
    │       ├── ack_queue.rs & ack_queue/ -- Lock-free AckQueue: atomic per-secondary watermarks & quorum_offset + flat-combining consumer drainer, PendingAck, PendingSealBarrier, timeout expiry
    │       ├── s3.rs                  -- S3Client: object_store wrapper (S3/COS/MinIO, GCS, Azure, file, memory) with range/suffix reads and multipart upload
    │       ├── s3_codec.rs            -- S3 extent file codec (v4 SST): byte-targeted Data Blocks + dual sparse indices + 128B footer
    │       ├── s3_flusher.rs          -- Background S3 flusher: uploads sealed extents (indefinite retry, S3 HEAD dedup on retry), handles DR flush from SM, notifies SM on completion
    │       └── s3_reader.rs           -- S3 cold reader: range requests + bounded concurrent LRU footer/block cache
    │
    ├── stream-manager/                -- Stream Manager library (depends: common, rpc, server, client)
    │   └── src/
    │       ├── lib.rs                 -- StreamManager::start()/stop(), RPC + PeerServer + health HTTP bootstrap
    │       ├── router.rs              -- SmRequestRouter: unified Single-Leader dispatch + Follower frame forwarding
    │       ├── peer/                  -- Internal SM-to-SM RPC & Raft transport over raft_port
    │       ├── store.rs & store/      -- StreamManagerStore: StreamGate (per-StreamId serializer), epoch_reconciler, seal_advance, seal_resolution, seal_phase2, heal_replica, node_and_stream_handlers, startup_and_register, extent_updates_and_flush
    │       ├── isolate.rs             -- Declarative IsolateNode/UnisolateNode/DescribeNode handlers & shared drain helpers
    │       ├── metadata.rs & metadata/ -- Pluggable MetadataStore facade: mysql/ (sqlx) and raft/ (OpenRaft 0.10 + RocksDB)
    │       ├── metrics.rs             -- Prometheus & OTLP metrics + HTTP /healthz, /readyz, /cluster/drain-safe, /metrics
    │       ├── allocator.rs           -- Extent placement: primary-balanced load scoring + hierarchical (AZ -> placement group -> host) replica spreading
    │       └── controller/            -- Kubernetes-style ControllerManager (mod.rs): NodeController (node_controller.rs), StreamController (stream_controller.rs), and GcController (gc_controller.rs)
    │
    ├── slatedb-wal/                   -- Custom SlateDB WAL adapter over LakeStream streams (replay from replay_after_wal_id + 1, producer keepalive, fence_and_init)
    ├── partition-api/                 -- Ordered tuple key codec (TableId, Namespace, PartitionKey, RowKey), FlatBuffers PS/PM + broker metadata RPC (`partition.fbs`, `broker.fbs`), zero-copy `aws-lc-rs` HMAC-SHA256 framing
    ├── partition-manager/             -- Independent Partition Manager binary & library (`:7900` general + `:7901` lifecycle, MySQL / OpenRaft+RocksDB parity, transparent leader forwarding, controlled handoff, `RangeBalancer`, broker metadata authority)
    ├── partition-server/              -- Multi-range SlateDB `PartitionStore` (pipelined zero-linger group commit, `DeadGapIndex`, shared Foyer hybrid cache, lock-free reads, dirty-only L0 flush, serving grants, multiplexed FlatBuffers TCP server)
    ├── partition-client/              -- Internal routed `PartitionClient` & `BrokerMetadataClient` (class-routed `Managers::endpoints_for`, cached map, local dispatch, full-duplex multiplexed TCP lanes, parallel `multi_get`, bounded multi-range scans)
    ├── broker-core/                   -- Unified broker core (BrokerMetadataStore, kv_guard, RouteCheckpointStore, RouteSyncCoordinator, GroupPayloadStore, TopicCatalog, BindingStore, AdaptiveTrieGeneralization, BrokerMesh, SqsPeerRpc, ClusterSubRouter, PublishRouter, RecordBatch v2, Partition runtime/supervisor, claim-bound GroupCoordinator, ProducerIdAllocator)
    ├── protocol-kafka/                -- Kafka TCP wire protocol server & KafkaAdminClient (InitProducerId, Produce/ProduceEnqueueGate, Fetch, ListOffsets, Metadata, CreateTopics/DeleteTopics/DescribeConfigs/AlterConfigs/IncrementalAlterConfigs, Classic Consumer Groups)
    ├── protocol-mqtt/                 -- MQTT 3.1.1 & 5.0 wire protocol server (custom zero-copy codec, Partition-KV NS 1..=6 Session/Index/Will/Retained stores, SessionActor, LocalSubTrie, StreamTailerManager, WillCoordinator)
    └── protocol-sqs/                  -- Opt-in AWS SQS 2012-11-05 HTTPS adapter (server/TLS/readiness, cached-key SigV4 auth, JSON 1.0 & Query/XML codecs, single-hop owner-broker forwarding, queue directory/delivery/FIFO/DLQ/payload/scheduler over KV table 20 + private streams)

Top-level non-crate directories:
├── conf/                              -- Example TOML configs (`stream-manager`, `extent-node`, `partition-manager`, `broker`)
├── deploy/                            -- Dockerfile and Helm chart (`deploy/helm/lake-stream/`, incl. `SQS.md`)
├── tests/                             -- Integration tests (native streams, Kafka, MQTT + KV qualification, Paho interop, SQS interop & multi-SDK qualification)
├── benches/                           -- End-to-end benchmarks (`pipeline_append`, `kafka_cluster`, `distributed_kv`, `sqs_cluster`)
├── examples/                          -- Usage & multi-host cluster benchmarks (`kv_cluster_bench`, `mqtt_retained_bench`, `sqs_cluster_bench`)
└── docs/                              -- Architecture (`design.md`), Getting Started (`getting-started.md`), plans (`plan/`), profiling/SLA/chaos reports (`testing/`), papers (`papers/`)
```

**Dependency Graph**:
```
src/bin/extent-node.rs ──> extent-node (lib) ──┬──> server ──┬──> common
                                               │             └──> rpc ──> common
                                               ├──> journal ──> common
                                               └──> client ──┬──> common
                                                             └──> rpc ──> common

src/bin/stream-manager.rs ──> stream-manager (lib) ──┬──> server ──┬──> common
                                                     │             └──> rpc ──> common
                                                     └──> client ──┬──> common
                                                                   └──> rpc ──> common

components/partition-manager/src/main.rs ──> partition-manager (lib) ──┬──> partition-api
                                                                       └──> common

src/bin/broker.rs      ──┬──> protocol-kafka ──┐
                         ├──> protocol-mqtt  ──┼──> broker-core ──┬──> partition-client ──> partition-api
                         ├──> protocol-sqs   ──┤                  ├──> partition-server ──┬──> partition-api
                         └─────────────────────┘                  │                       └──> slatedb-wal ──> client
                                                                  └──> client ──> rpc ──> common
```

**Crate Roles**:

| Crate | Type | Role |
|-------|------|------|
| **common** | lib | Shared types (StreamId, ExtentId, Opcode, NodeState, ExtentState), config structs, error types, identity hasher (`serde`, `toml`, `nix`; strictly isolated from DB/Raft drivers via `scripts/check_dep_graph.py`). |
| **rpc** | lib | Custom TCP wire protocol: frame codec, payload helpers. |
| **server** | lib | Server infrastructure: RequestHandler trait with deferred response support, connection accept loop. |
| **client** | lib | Client for talking to Extent Node and Stream Manager: append/read messages, seal/create streams. Used by Extent Node (keepalive heartbeat to Stream Manager), Stream Manager (seal commands to Extent Nodes), and `broker` (`ClusterClient`). |
| **journal** | lib | Standalone local `io_uring` (`WriteFixed` + `O_DIRECT` + `RWF_DSYNC`) circular ring-buffer journal for `StorageClass::JournalS3` Primaries (with portable non-Linux fallback). Provides ping-pong 4 KiB CRC32C superblocks, 4 KiB-aligned group-committed `JournalBatch` frames, `ExtentPinTracker` tail management & high-watermark reclaim discovery, and crash replay. |
| **extent-node** | lib | Extent Node logic. Holds in-memory extent replicas, participates in broadcast replication over sharded per-stream FIFO TCP channels (`downstream_conns_per_peer`, default 4), receives watermark ACKs, computes quorum + `PendingSealBarrier` drains, and serves APPEND/READ/SEAL requests. For `StorageClass::JournalS3` Primaries, lazily emits `InitExtent` on first append, gates client ACKs on local `journal` `RWF_DSYNC` + quorum, and runs a non-blocking reclaim worker (`SealReason::JournalReclaim`). Primary runs a concurrent background S3 flusher (`s3_flush_concurrency`, default 4; off-lock `spawn_blocking` encoding, indefinite retry, S3 HEAD dedup) triggered after SM `UpdateExtentAck` and notifies Stream Manager via ACKed `UpdateExtentFlushed` (SM then delivers ACKed `ForwardFlushed` to alive replicas). Handles DR flush requests from SM when Primary is dead. Uses client to heartbeat to Stream Manager. Built into a binary via `src/bin/extent-node.rs`. |
| **stream-manager** | lib | Stream Manager logic. Manages stream->extent mappings, orchestrates seal-and-new, allocates extents across Extent Nodes, persists metadata to MySQL. Uses client to issue seal/allocate to Extent Nodes. Built into a binary via `src/bin/stream-manager.rs`. |
| **slatedb-wal** | lib | Custom SlateDB `WalWriter` / `WalReader` / `WalGc` / `WriterInit` adapter backed by a dedicated LakeStream stream per range generation (`JournalS3` or `S3`). Fences prior writers, replays strictly from `manifest.replay_after_wal_id + 1` (tolerating `trim_offset > 0` after L0 flush and failing closed on premature truncation), maintains producer keepalive below node expiry, and pipelines up to 5 RPCs within the 5-batch producer window. |
| **partition-api** | lib | Storage-independent KV data-plane, PM placement, and PM broker-metadata control-plane contract: ordered binary tuple codec `(TableId, Namespace, PartitionKey, RowKey)`, FlatBuffers RPC schemas (`partition.fbs` `"LPKV"` + `broker.fbs`), pure rendezvous/ATG/fingerprinting algorithms, zero-copy `FlatBufferBuilder::collapse()` framing with `aws-lc-rs` hardware-accelerated HMAC-SHA256 authentication, and `snafu-virtstack` typed errors. |
| **partition-manager** | bin + lib | Independent WAS-style Partition Manager (`partition-manager`, `:7900` general + `:7901` dedicated lifecycle listener with per-frame `PmAdmissionClass` enforcement) managing ordered range layouts, PS incarnations, serving leases, conditional transitions (`BeginMove`/`Release`/`Claim`/`Ready`/`ConfirmIsolation`), `RangeBalancer` scheduling, and all broker metadata authority (registry/deaths, topics, typed binding staging, ATG, Kafka group claims/descriptors/manifests/retired-upload GC, committed offsets, producer blocks) over pluggable MySQL or OpenRaft + RocksDB backends with transparent leader forwarding. |
| **partition-server** | lib | Multi-range embedded Partition Server hosting one SlateDB `PartitionStore` per range partition. Implements pipelined zero-linger group commit (coalescing up to 128 writes / 1 MiB per WAL frame with in-wave CAS & receipt isolation and configurable `max_in_flight` WAL pipelining), lock-free `DurabilityLevel::Remote` reads, universal linearizable `DeadGapIndex` (eliminating memtable tombstone scan amplification), a shared host-level Foyer hybrid (RAM + SSD) `SplitCache`, configurable `SlateDbConfig` L0/compactor tuning, dirty-only periodic L0 flushes, inline fast-path `Get` dispatch, and full-duplex multiplexed FlatBuffers TCP handling. |
| **partition-client** | lib | Internal routed KV client (`PartitionClient`) and PM broker-metadata client (`BrokerMetadataClient`) used by `broker-core` and protocol adapters: enforces strict per-class routing via `Managers::endpoints_for(PmAdmissionClass)` (lifecycle -> `:7901`, ordinary/bulk -> `:7900`, zero cross-class fallback), caches the partition map (zero PM round trips on warm calls), dispatches locally when owning the range, and multiplexes remote requests over pooled TCP lanes (`MuxConn`) with parallel cross-range `multi_get` and bounded multi-range scans. |
| **broker-core** | lib | Protocol-agnostic unified broker engine (`BrokerContext`, zero DB/manager crate dependencies) shared by Kafka, MQTT and SQS adapters: `BrokerMetadataStore`, `kv_guard` bucket-barrier helper, `RouteCheckpointStore` + `RouteSyncCoordinator`, `GroupPayloadStore`, `TopicCatalog`, `BindingStore`, `AdaptiveTrieGeneralization`, `BrokerMesh` (including bounded per-peer sequenced route FIFOs and HMAC-authenticated `SqsPeerRpc`), `ClusterSubRouter`, `PublishRouter`, `PartitionLogManager`, `partition` runtime/supervisor, claim-bound `GroupCoordinator`, and `ProducerIdAllocator`. |
| **protocol-kafka** | lib | Apache Kafka TCP wire protocol server (19 APIs including `InitProducerId`, `Produce`, `Fetch`, `AlterConfigs`, `IncrementalAlterConfigs`, Classic Consumer Groups with VIP forwarding) plus reusable `KafkaAdminClient` for `lsctl binding`. |
| **protocol-mqtt** | lib | MQTT 3.1.1 & 5.0 wire protocol server with custom bounds-checked zero-copy codec, cross-node `session_epoch`-fenced session takeover, pipelined QoS 0 / quorum QoS 1 & 3-stage QoS 2, Partition-KV wildcard `RetainedStore` with streaming backpressure, crash-safe Last Will coordinator with durable retained intents, shared subscriptions, and per-stream backpressured tailing. |
| **protocol-sqs** | lib | Opt-in AWS SQS 2012-11-05 HTTPS adapter (18 actions across Standard, opt-in FIFO, and opt-in DLQ queues; JSON 1.0 and opt-in Query/XML; cached-key SigV4 auth, `PolicyProvider` hook, and Linux `adjtimex` clock guard; single-hop owner-broker forwarding via `SqsPeerRpc`; per-queue `QueueCoordinator` coalescing, atomic batch writes, coalesced `multi_get`, and contiguous EN payload reads) backed by dedicated Partition KV table `20` and private `JournalS3`/`S3` (`RF >= 3`) payload streams. |

The `client` crate is used internally by both process types: Extent Node uses it to send keepalive heartbeats to Stream Manager, and Stream Manager uses it to issue seal/allocate commands to Extent Nodes. It is also the protocol interface for external consumers -- any client can re-implement the same wire format in their language of choice.

### Key Rust Dependencies

| Crate | Purpose |
|-------|---------|
| `tokio` | Async runtime, TCP server, task scheduling |
| `bytes` | Zero-copy byte buffers for broadcast replication forwarding |
| `object_store` | Unified cloud/local object storage client (AWS S3/COS/MinIO, GCS, Azure Blob, local FS, memory) |
| `sqlx` | Async MySQL client for Stream Manager metadata |
| `papaya` | Lock-free epoch-reclaimed concurrent `HashMap` for `ExtentNodeStore` streams, `forward_quarantine`, and `sealed_epochs` |
| `parking_lot` | Low-overhead Mutex for cold `ExtentNodeStore::control_lock`, client pending map, metrics, and S3 read cache (zero `Mutex`/`RwLock` on `Stream`, `AckQueue`, or `DownstreamPool` hot paths) |
| `lru` | O(1) bounded LRU cache backing `S3ReadCache` headers and decompressed chunks |
| `fastant` | Low-overhead TSC monotonic clock for `AckQueue` timeouts and `fastrace` spans |
| `tokio-util` | Codec framework for TCP frame decoding (`FramedRead`) |
| `flatbuffers` | Evolvable, verifier-backed RPC metadata serialization (`protocol.fbs`) |
| `fastrace` + `fastrace-opentelemetry` | Low-overhead distributed tracing with OTLP/HTTP export (e.g. GreptimeDB) |
| `log` + `logforth` | Structured logging bridged to `fastrace` trace/span diagnostics and events |
| `snafu` + `snafu-virtstack` | Domain error types with virtual stack trace formatting |
| `serde` + `toml` | Configuration file deserialization (TOML format) |
| `crc-fast` | SIMD-accelerated IEEE CRC32 (`Crc32IsoHdlc`: extent replication, S3 v4 SST, snapshots, WAL, route digests) and Castagnoli CRC32C (`Crc32Iscsi`: Kafka `RecordBatch v2`, `JournalS3` superblocks/batches) |
| `io-uring` + `crc-fast` | Linux `io_uring` `WriteFixed` + `O_DIRECT` + `RWF_DSYNC` ring-buffer journal reactor and SIMD-accelerated CRC32C (`Crc32Iscsi`) batch/superblock checksums (`components/journal`) |
| `zstd` | Zstandard compression for S3 extent chunks |
| `lz4` | LZ4 compression for S3 extent chunks (alternative to zstd) |
| `kafka-protocol` + `crc-fast` | Kafka TCP wire protocol framing and SIMD hardware-accelerated `RecordBatch v2` CRC32C validation/patching |
| `arc-swap` | Lock-free `StreamView` snapshots, `DownstreamPool` shard map, `ExtentShared::sealed_producer_state`, and `AdaptiveTrieGeneralization` RAM snapshots |
| `slatedb` + `foyer` | Embedded LSM-tree engine powering each `PartitionStore` range over `slatedb-wal` + object storage SSTs/manifests, paired with a shared host-level Foyer `SplitCache` (in-memory metadata cache + RAM/optional local SSD hybrid data-block cache) |
| `openraft` + `rocksdb` | Embedded Raft consensus + persistent log/state machine backing Raft-mode `StreamManager` and `PartitionManager` |
| `aws-lc-rs` | Runtime-dispatched hardware-accelerated (x86_64 SHA-NI/AVX2 & ARMv8 Crypto Extensions) SHA-256, HMAC-SHA256, PBKDF2, and `rustls` TLS crypto for PS RPC & `SqsPeerRpc` auth, SQS cached SigV4 keys & receipt/pagination HMACs, write-batch & PM receipts, ATG route hashing, SCRAM-SHA-256, and MQTT/SQS TLS |
| `hyper` + `hyper-util` + `rustls` | HTTP/1.1 TLS server powering the `protocol-sqs` HTTPS listener (and MQTT TLS/WSS) |
| `aws-sigv4` + `quick-xml` + `ciborium` + `md-5` + `sha2` | AWS SQS SigV4 signing/verification vectors, Query/XML serialization, compact CBOR payload envelopes, and wire-compatible MD5/SHA-256 body & attribute digests (`components/protocol-sqs`) |

## Replication: Broadcast Replication

Each active extent has an N-node replica set determined by the per-stream replication factor (RF). RF=2 (typical): Primary + one Secondary. RF=1: single node (no forwarding). RF=N: Primary + (N-1) Secondaries.

Unlike chain replication where writes flow sequentially through the chain (O(N) hops), broadcast replication has the Primary fan out appends to **all Secondaries in parallel** (O(1) hop latency). Quorum-based ACKs allow the system to tolerate minority replica failures without blocking.

### Write Path

The Primary is the sole append acceptor. An Extent Node without an explicit Primary assignment (including eagerly registered Secondaries with `role >= 1`) rejects a client APPEND with `NotPrimary` (error code 6) before leader election or local mutation; the client must rediscover the current Primary through `DescribeStream`. The Primary assigns monotonic sequence numbers and broadcasts appends to all Secondaries in parallel. Each Secondary buffers the append and returns a **cumulative watermark ACK** directly to the Primary. The Primary tracks watermarks from all Secondaries and computes a **quorum offset** -- the highest offset confirmed by at least `RF/2` Secondaries (plus the Primary itself). The Primary ACKs clients in-order: only when their offset <= the quorum offset.

```
CLIENT        PRIMARY             SECONDARY_1          SECONDARY_2 (RF=3)
  |              |                   |                      |
  |--APPEND(m1)->|                   |                      |
  |              |--FWD(m1)--------->|                      |
  |              |--FWD(m1)------------------------------->>|
  |--APPEND(m2)->|                   |                      |
  |              |--FWD(m2)--------->|                      |
  |              |--FWD(m2)------------------------------->>|
  |--APPEND(m3)->|                   |                      |
  |              |--FWD(m3)--------->|                      |
  |              |--FWD(m3)------------------------------->>|
  |              |                   |                      |
  |              |<--WATERMARK(3)----|                      |  (S1 committed up to 3)
  |              |                   |                      |
  |              |    quorum met: Primary + S1 = 2 of 3     |
  |<--ACK(m1)---|                   |                      |
  |<--ACK(m2)---|                   |                      |
  |<--ACK(m3)---|                   |                      |
  |              |                   |                      |
  |              |<--WATERMARK(3)----------------------------|  (S2 committed, but quorum already met)
```

1. Client sends APPEND to Primary. Primary assigns monotonic sequence number, buffers in memory.
2. Primary broadcasts the append to **all Secondaries in parallel** using the dedicated Forward opcode (0x05), which carries the primary-assigned `byte_pos` for deterministic replication.
3. Each Secondary serializes Forward processing per extent and accepts a Forward only when both its logical offset and byte position equal the next contiguous frontiers for that extent. A gap or layout mismatch is rejected without mutation or WATERMARK response. After a valid append, the Secondary sends a cumulative WATERMARK ACK back to Primary with its highest contiguous committed offset.
4. Primary tracks per-secondary watermarks in an AckQueue. It computes the quorum offset: sorts secondary watermarks descending, takes the k-th value where `k = RF/2`.
5. Primary ACKs all pending clients whose offset <= quorum offset (deferred response via per-connection channel).

**Quorum formula**: `required_acks = RF / 2` (integer division). For RF=2: need 1 secondary ACK. For RF=3: need 1 of 2 secondary ACKs. For RF=1: no secondary ACKs needed (single node).

**In-order ACK guarantee**: Primary never ACKs offset N to a client before all offsets < N have reached quorum. This ensures clients observe a consistent, gap-free commit sequence.

**Durability**: Default `StorageClass::S3` / `Memory` streams use pure in-memory N-way replication (no local WAL): with `RF = 2`, data survives any single node failure, and frequent S3 flushes bound the data-at-risk window. Streams created with **`StorageClass::JournalS3`** additionally persist every Primary append to a local `io_uring` ring-buffer journal (`WriteFixed` + `O_DIRECT` + `RWF_DSYNC`) and gate client ACKs on `min(quorum_offset, journal_durable_offset)` inside `AckQueue`, achieving **`RPO = 0`** even across simultaneous full-cluster power loss while keeping `Memory`/`S3` streams and Secondaries 100% free of disk I/O.

**Deferred ACK**: The Primary's request handler returns `None` (no immediate response) for client APPEND requests. The WatermarkHandler, running on the Primary's connection read task for each Secondary, sends AppendAck responses through a per-connection channel (`response_tx`) when the quorum offset advances past pending client offsets.

### Read Path

- **Hot data** (active/sealed-in-memory extents):
  - `ClusterClient::read` / `read_bytes` hedges across live replicas for low tail latency; active Secondary replicas serve up to their local replicated frontier (which may observe an entry before the Primary's quorum or `JournalS3` disk watermark completes).
  - `ClusterClient::read_extent_bounded` pins active (`Mutable`) extent reads strictly to the Primary so responses and `high_watermark` are bounded by `quorum_committed_offset` (`min(quorum_offset, journal_durable_offset)` for `JournalS3`).
- **Cold data** (flushed extents): Read from S3 via read cache.

**Delivery semantics**: Plain `ClusterClient::append` / `append_entry` requests carry `EntrySequence::NONE` and retry on network failures, providing **at-least-once** delivery (a lost ACK after Primary commit can duplicate the entry). Callers needing **exactly-once** deduplication across retries and epoch failovers supply monotonic `EntrySequence` metadata enforced natively by the Primary `ExtentNode`'s `ProducerStateTable`.

### Extent-Node Concurrency: Stream-Level Pipelined Group Commit

Each stream on an Extent Node uses a **pipelined group commit** pattern to maximize append throughput under high concurrency. Instead of multiple writers contending on atomic cursors (which causes cache-line bouncing), a **leader election at the stream level** delegates all writes to a single active writer per stream. This means the leader can transparently handle extent-full transitions (seal + create new extent + retry) within its own turn — no re-election needed.

#### Arena Layout

Each active extent pre-allocates a contiguous buffer (adaptive sizing: starts at `min_extent_capacity`, default 8 MiB, and grows by `extent_growth_factor` up to `max_extent_capacity`, default 256 MiB). Entries are stored sequentially in the arena in the universal 16-byte entry wire format: `[payload_len: u32 BE][timestamp_ms: u64 BE][offset_span: u32 BE][payload: bytes]` (`ENTRY_HEADER_SIZE = 16`). Each stream carries an explicit `TimestampType` policy (mirroring Kafka's `message.timestamp.type`): `LogAppendTime` (default; Primary stamps monotonic `max(unix_now_ms(), stream.last_timestamp_ms)` overwriting any client value) or `CreateTime` (Primary preserves client-supplied `timestamp_ms` verbatim, including `0` and out-of-order values, with zero header rewrites on batch ingest). This exact 16-byte entry layout is shared identically by `AppendBatch`, `Extent` arenas, `ForwardBatch`, `ReadResp`, and S3 SST Data Blocks — enabling single-`memcpy` batch ingest, zero-copy `ReadResp` slicing, zero-copy `ForwardBatch` replication, and O(1) zero-copy S3 flush snapshots.

Entries are self-contained: a reader can walk forward from any byte position by reading the 16-byte header and advancing by `16 + payload_len` bytes and `offset_span` logical offsets. Floor-aligned offset lookups and lock-free timestamp-to-offset searches (both `LogAppendTime` and out-of-order `CreateTime`) are served by the **4 KiB byte-sparse dual index** (`SparseExtentIndex`).

```
Extent Arena (pre-allocated contiguous buffer, configurable size):

  ┌─────────────────────────────────────────────────────────────────────┐
  │  [len|ts|span|payload][len|ts|span|payload][...][   free space   ]  │
  │  ^                                         ^                        │
  │  0                                   write_cursor                   │
  └─────────────────────────────────────────────────────────────────────┘

  write_cursor     : AtomicU64 — byte offset of next free slot
  entry_count      : AtomicU64 — number of stored entries (<= logical offset span)
  committed_offset : AtomicU64 — exclusive logical end offset (start_offset + sum(offset_span))
  committed_bytes  : AtomicU64 — byte position up to which all entries are fully written
  limit_offset     : AtomicU64 — sealed exclusive logical end offset (LIMIT_OPEN = u64::MAX)

Stream-level (not per-extent, zero Mutex / RwLock):
  StreamWriterCell : in_flight (AtomicU64) + UnsafeCell<StreamWriterState>
                     gated by LeaderGuard / OwnedLeaderGuard (owns ExtentWriter Vec,
                     extent_pool, ProducerStateTable, and mutable lifecycle metadata)
  admin_tx/admin_rx: priority channel for control & housekeeping StreamOps
                     (SealPrepare, SealCommit, RegisterExtent, Delete, InstallStandby,
                      MarkExtentFlushed, ResumeDeferredSuccessor, EvictExpiredFlushed, ShutdownSeal*)
  job_tx/job_rx    : FIFO crossbeam channel for PrimaryAppend & SecondaryForward delegation
  view             : ArcSwap<StreamView> — unified immutable snapshot for zero-RMW reads
```

#### Append & Single-Writer Pipeline Path (Stream-Level Pipelined Group Commit)

```
Mutator A arrives at stream: in_flight.fetch_add(1) → prev=0 → LEADER (holds LeaderGuard)
  ├─ access &mut StreamWriterState directly (zero Mutex, zero RwLock)
  ├─ try_append_active / replicate_as_secondary / execute StreamOp inline (zero oneshot alloc)
  ├─ broadcast Forward / ForwardBatch (if RF≥2 Primary) or send AppendAck (if RF=1)
  ├─ in_flight.fetch_sub(1) → remaining=3 → drain loop
  │
  │  Writer B / Forward F arrives: in_flight.fetch_add(1) → prev=1 → FOLLOWER
  │  ├─ push StreamJob::{Append, Forward} to stream.job_tx
  │  └─ return None (deferred) or await oneshot
  │
  │  Control/Housekeeping Op C arrives: in_flight.fetch_add(1) → prev=2 → FOLLOWER
  │  ├─ push StreamOps to stream.admin_tx (drained with priority ahead of job_rx)
  │  └─ await oneshot (or fire-and-forget for InstallStandby)
  │
  └─ drain loop (while LeaderGuard held):
     ├─ drain priority admin_rx first (SealPrepare fences ahead of queued data jobs)
     ├─ batch contiguous single-Append jobs into DeferredAppendBatch (one SIMD CRC32 pass
     │  in publish_deferred + one coalesced zero-copy ForwardBatch)
     ├─ handle ExtentFull inline: evict + publish_view (releasing old StreamView clone) →
     │  check can_recycle() at allocation time in take_or_alloc_extent → retry on new extent
     ├─ in_flight.fetch_sub(batch_size) → remaining=0 → release LeaderGuard & done
     └─ break
```

Detailed steps:

1. **Stream-level leader election (`StreamWriterCell`)**: `stream.in_flight.fetch_add(1, Acquire)`. If `prev == 0`, the caller acquires an exclusive `LeaderGuard` (`&mut StreamWriterState`, zero `Mutex`/`RwLock`, with a debug-mode `AtomicBool` exclusivity assertion and async-cancellation `Drop` drain recovery). If `prev > 0`, an active leader already owns `StreamWriterState` — data jobs (`PrimaryAppend`, `SecondaryForward`) push onto FIFO `job_tx`, and control/housekeeping ops (`StreamOps`) push onto priority `admin_tx` and return immediately.

2. **Zero-lock single-writer mutation (`StreamWriterState` → `ExtentWriter`)**: `Extent` is structurally split into a lock-free `Clone + Send + Sync` reader (`Extent`) and a unique `!Sync` writer (`ExtentWriter`) owning the incremental `crc_fast::Digest` with **zero `Mutex` inside `Extent`**. All per-stream mutable state (`writers: Vec<ExtentWriter>`, `extent_pool`, `producer_state: ProducerStateTable`, and lifecycle metadata) lives exclusively inside `StreamWriterCell`. Writers load `stream.view()` (`ArcSwap<StreamView>`, 0 atomic RMWs) once per request, write directly via `ArenaWriter::write_entry` / `write_stamped_entry` (single-pass PCLMULQDQ SIMD CRC32 on batches and coalesced `DeferredAppendBatch` runs), and publish `committed_bytes` → timestamp bounds → `SparseExtentIndex` → `committed_offset` (`Release`).

3. **Extent-full transition, `ArenaBudget`, & allocation-time arena recycling** (inline, within leader's turn): If `append_entry` returns `ExtentFull`, the leader executes `seal_and_create_next()` directly on `&mut StreamWriterState` — evicting the oldest eligible extent and swapping `ArcSwap<StreamView>` (`drop(old_view)`) **before** pooling/recycling so `StreamView`'s `Extent` clone is already released, checking `ExtentWriter::can_recycle()` at **allocation time** in `take_or_alloc_extent` (eliminating transient `256 MiB` arena `munmap`/`mmap`/page-fault stalls), and retrying on the new extent within the same leader turn. Hard `max_memory_bytes` enforcement runs via a lock-free `ArenaBudget` (`AtomicU64` CAS with RAII `ArenaReservation`) touched only on extent allocation/drop (zero per-record overhead).

4. **Replication / Lock-free `AckQueue` & bounded `DownstreamSender`**: After append, the leader inspects `&view.replica`:
   - **RF=1 / standalone / no replica**: Send immediate `AppendAck` via `response_tx`.
   - **RF≥2 Primary**: Enqueue `PendingAck` in `AckQueue` **first** (via `crossbeam_channel`, so a fast Secondary `Watermark` cannot race ahead of enqueue), then broadcast `Forward` / `ForwardBatch` to all secondaries via `&view.downstream_txs` with the **actual extent_id** the record landed on. Each `DownstreamSender` shard is bounded by `4,096` frames / `32 MiB` with RAII byte accounting (plus lock-free `papaya` `forward_quarantine`) to bound slow-secondary replication memory under `RF >= 3`. `AckQueue` tracks per-secondary progress in fixed `[AtomicU64; MAX_SECONDARIES]` slots (indexed by pre-resolved `u8` secondary indices) and `quorum_offset` in wait-free atomics (zero-lock `committed_end_offset` on reads), draining `PendingAck` / `PendingSealBarrier` via a flat-combining `drainer_in_flight: AtomicU64` + `UnsafeCell<AckQueueConsumer>` (`sweep_expired_nonblocking()` returns immediately if a drainer is active).

5. **Batch drain**: After own work, `in_flight.fetch_sub(1, Release)`. If `remaining > 1`, the leader loops draining priority `admin_rx` first, then coalescing FIFO `job_rx` (`PrimaryAppend` & `SecondaryForward`), calling `in_flight.fetch_sub(drained, Release)` after each batch until `remaining == 0`.

6. **Follower return**: Followers return `None` immediately (or await `oneshot` for `StreamOps`/contended `Forward`). Their ACK (or error) is sent via `response_tx` by the leader.

#### Atomic Ordering Analysis

- **`fetch_add(1, Acquire)` on entry**: If we see `prev > 0`, Acquire ensures visibility of the leader's prior operations. If `prev == 0`, harmless.
- **`fetch_sub(1, Release)` after own append**: Release ensures the next reader (via Acquire in fetch_add) sees committed writes to the arena.
- **`fetch_sub(batch_size, Release)` after batch drain**: Same Release semantics. The returned value determines whether to loop.

Why not AcqRel everywhere? The `fetch_sub` doesn't need Acquire — the draining leader already has full visibility. The `fetch_add` doesn't need Release — the follower publishes via channel, not via atomic. Minimal orderings reduce overhead on ARM.

#### Byte-Sparse Dual Extent Index (`SparseExtentIndex`, 4 KiB Interval)

Each extent maintains a compact, heap-allocated, lock-free **4 KiB byte-sparse dual index** mirroring Apache Kafka's `.index` / `.timeindex` and Lake Stream's S3 SST dual sparse indices (`OffsetIndexBlock` + `TimeIndexBlock`).

**Index structure (`INDEX_INTERVAL_BYTES = 4096`, `slots = capacity.div_ceil(4096) + 1`):**
- `entries: Box<[(AtomicU64, AtomicU64)]>` — interleaved pairs (100% safe initialization) so each 4 KiB anchor update touches a single cache line and TLB entry:
  - `.0` (`offset_entry`) packs `(rel_offset: u32) << 32 | (byte_pos: u32)` for the first entry starting sparse span `k`.
  - `.1` (`time_entry`) stores the **per-span maximum timestamp** of entries starting inside span `k` (supporting both monotonic `LogAppendTime` and out-of-order `CreateTime` lookups lock-free while scanning at most 2 spans / `<= 8 KiB` with zero prefix-max inflation from earlier spans).
- `len: AtomicU32` — count of committed sparse anchors (`0` on `ExtentWriter::reset()`, 1 ns reset, zero `memset`).
- **Memory & OS footprint**: 32 KiB total for an 8 MiB extent, 1 MiB max for a 256 MiB extent (0.4% of arena), eliminating per-extent `mmap`/`munmap` syscalls, kernel VMAs, and TLB shootdowns.

**Write path:** Inside `append_entry()` / `append_entries_batch()`, after `committed_bytes.store(Release)`, the single writer appends a sparse anchor only when `len == 0 || byte_pos - last_byte_pos >= 4096` (otherwise updating the current tail span's per-span maximum `time_index[len - 1]` if `timestamp_ms` exceeds it), then publishes `committed_offset` with `Release`.

**Read path (`lookup_entry_floor`):** When a client sends `READ(stream_id, offset, max_entries, max_offset, max_bytes)`:
1. Binary-search `offset_index[0..len]` (`<= 16` steps) to locate the last anchor with `rel_offset <= offset - start_offset`.
2. Walk at most **4 KiB** of contiguous arena headers (`0` scan steps for >= 4 KiB Kafka `RecordBatch`es) to find the floor-aligned containing entry `(base_offset, byte_pos)` where `base_offset <= offset < base_offset + offset_span`.
3. Slice up to `max_entries` entries strictly below `max_offset` and `max_bytes`, returning zero-copy `Bytes` slices with `ReadResp.base_offset = base_offset`.

**Timestamp lookup (`lookup_timestamp_in_range`):** Locate `[first_span..=last_span]` via `offset_index`; when `ts_monotonic` is `true` (all `LogAppendTime` and monotonic `CreateTime` extents), binary-search per-span max `time_index[first_span..=last_span]` in `O(log S)` (`<= 16` steps), otherwise walk `time_index[first_span..=last_span]` linearly skipping spans with `time_index[k] < target_ts` without touching arena bytes; then linearly scan only the qualifying 4 KiB span(s) bounded by `[lo_offset, readable_end)` (at most 2 spans / `<= 8 KiB` even when `lo_offset` lands mid-span under out-of-order `CreateTime`).

#### Adaptive Extent Capacity

Extent capacity is adaptive per stream, controlled by three parameters set at stream creation time:

- **`min_extent_capacity`** (default 8 MiB): Initial arena size and floor for shrink.
- **`max_extent_capacity`** (default 256 MiB): Ceiling for growth.
- **`extent_growth_factor`** (default 2): Multiplier applied on extent-full.

The first extent starts at `min_extent_capacity`. On extent-full, the next extent's capacity is multiplied by `extent_growth_factor` (capped at `max_extent_capacity`). On idle-shrink (extent under-utilized for 5 minutes), capacity halves (floored at `min_extent_capacity`). This ensures hot streams quickly reach steady-state capacity while idle streams reclaim memory.

See [docs/plan/adaptive-capacity.md](plan/adaptive-capacity.md) for the full scaling model, decision flow, and implementation details.

#### Seal

Sealing sets `limit_offset` atomically. On explicit SM `SealExtentNodePrepare`, `StreamOps::SealPrepare` executes directly inside `stream`'s `in_flight` pipeline (via priority `admin_rx` or inline when idle) with exclusive ownership of `StreamWriterState`, reads the final `committed_offset` and caches any `ProducerStateTable` snapshot on `ExtentShared`, and defers S3 flush until Phase 2 `SealExtentNodeCommit` delivers SM's authoritative offset.

On autonomous within-epoch seals (`ExtentFull`, `TimeBasedFlush`, `IdleShrink`), local rollover remains non-blocking (~20 µs) so hot writes proceed immediately onto the successor extent; however, emitting `UpdateExtentImmutable` to Stream Manager and enqueuing the immutable extent to `s3_flusher` are gated off the hot path by `AckQueue`'s `PendingSealBarrier` until write quorum (`Primary + RF/2 Secondaries`) covers `[start_offset, end_offset)` and SM returns `UpdateExtentAck { epoch_active: true }`. Consequently, every autonomously `Immutable` or `Flushed` extent recorded in MySQL is guaranteed by quorum intersection to exist on surviving Secondaries. When the Primary is unavailable during recovery, Stream Manager derives the recoverable seal offset from Secondary responses using intersecting quorum order statistics.

#### Properties

| Property | Guarantee |
|----------|----------|
| Offset uniqueness | Single writer assigns contiguous logical offset ranges via plain `load`/`store` — no contention |
| No overlap | Single writer advances `write_cursor` — each entry occupies a disjoint region |
| Read consistency | `committed_bytes` and `committed_offset` advance in-order; readers see a gap-free prefix |
| Zero-copy reads | Bounded `OwnedArenaSlice` (`[start..end) <= committed_bytes`, isolated in `extent/arena.rs`); never aliases uninitialized tail bytes |
| Safe arena recycling | Eviction swaps `ArcSwap<StreamView>` before pooling and checks `ExtentWriter::can_recycle()` at allocation time; `reset()` asserts `Arc::get_mut` (`Acquire`) on both `ExtentShared` and `ArenaBuffer` before reusing memory |
| S3 flush | Sealed extent entries encoded into byte-targeted v4 SST format; uploaded by Primary (normal) or SM-delegated secondary (DR) |
| Zero per-stream locks | Compile-time `!Sync` `ExtentWriter` + `StreamWriterCell` (`in_flight` + `UnsafeCell<StreamWriterState>`) + `ArcSwap<StreamView>` + lock-free `AckQueue`/`DownstreamPool` eliminate all `Mutex`/`RwLock` synchronization on stream hot paths |
| Fast random read | 4 KiB byte-sparse `SparseExtentIndex` resolves floor-aligned `offset → byte_pos` in `O(log S)` + `<= 4 KiB` walk (`0` scan steps for >= 4 KiB Kafka `RecordBatch`es) |
| Scalable under contention | Followers delegate to leader, eliminating cache-line bouncing |

### Failure Handling

1. Stream Manager detects node failure (heartbeat timeout = 1.5x declared interval).
2. Stream Manager seals the current extent using the two-phase seal protocol: **Prepare** (query replicas for committed offsets, compute quorum), then **Commit** (broadcast authoritative committed offset to all replicas for correction).
3. Stream Manager allocates a new extent with a new replica set via `Allocator::pick_nodes_excluding` (excluding any replicas that timed out or failed Phase 1), eagerly registers Primary + all Secondaries in parallel via `RegisterExtent`, and flips the epoch's `Advance` transition to `ActivationState::Ready`.
4. Writes resume immediately. Failed replica is lazily re-replicated.
5. **Immediate DR flush on fallback seal**: When SM performs a fallback seal (Primary unreachable, offset resolved from secondary quorum) and the old Primary is dead, SM immediately sends `FlushExtent` (0x1B) to **ALL** replicas (including the dead Primary, best-effort). Primary outage is a data integrity emergency — all secondaries upload concurrently to maximize the chance at least one succeeds before further failures. S3 PUT is idempotent so concurrent uploads to the same key are safe. EN deduplicates via an in-progress tracking set.
6. **Staleness scan (catch-all)**: SM leader periodically scans for sealed extents older than a configurable threshold (`flush_staleness_threshold_ms`, default 300 000 ms) that have not been flushed to S3. For each stale extent, SM sends `FlushExtent` (0x1B) to **ALL** replicas. This catches cases missed by the immediate path (e.g., SM crash between seal and flush delegation, or Primary died after EN-initiated seal). The EN uploads the extent using its existing S3 flusher and sends `UpdateExtentFlushed` back to SM. SM then transitions the extent to Flushed in MySQL and broadcasts `ForwardFlushed` to all replicas.

### Scheduled Decommissioning & Graceful Node Isolation

For planned restarts (rolling software upgrades) and cloud Spot / Preemptible VM reclaim notices, Lake Stream supports fast, zero-disruption evacuation built on top of `seal_and_advance_epoch` and a dedicated `NodeState::Draining (3)` lifecycle state (see [docs/plan/graceful-restart.md](plan/graceful-restart.md)):

1. **Node lifecycle state machine (`Alive <-> Draining(Planned | Panic) -> Dead`)**:
   - `IsolateNode` (`0x3A`) is purely declarative: it persists `NodeState::Draining` and `drain_mode: Some(Planned | Panic)` on the `node` record (idempotently updating `drain_mode` when already `Draining`, enabling `Planned -> Panic` escalation), wakes `ControllerManager` via `controller_wake`, and returns the node's current `NodeDetail` immediately. `Allocator::pick_nodes` / `pick_nodes_excluding` strictly query `state = Alive`, immediately preventing any new streams or failover epochs from being placed on the draining node.
   - Heartbeats (`update_heartbeat`) and same-process TCP reconnects (matching non-zero `incarnation_id`) **preserve `Draining` and `drain_mode`** (never reviving to `Alive`). When a `Draining` node restarts with a **new `incarnation_id`** (e.g., upgraded process comes back up with the same `node_id`), `Connect` automatically restores it to `Alive` and clears `drain_mode = None` (`Draining` is intentionally a rolling-upgrade / Spot-drain state, not a sticky hardware-quarantine flag across crash-loop restarts). Operators can also explicitly cancel isolation without restarting via `UnisolateNode` (`0x3C`), which clears `drain_mode = None` and wakes the controllers.
   - If a `Draining` node crashes or is forcefully reclaimed mid-drain, `NodeController::reconcile_liveness` (`get_expired_nodes`) transitions `Draining -> Dead`, clears `drain_mode = None`, and triggers normal DR failover/flush.
2. **Controller-driven 1-RTT live-Primary evacuation & automatic RF healing**:
   - Unlike abrupt `Disconnect` (which marks the node `Dead` and forces a 100ms Primary probe timeout + Secondary fallback), a `Draining` node stays reachable (`is_alive = true` for Phase 1/2 sealing, reads of unflushed `Sealed` extents, `FlushExtent`, and `ForwardFlushed`).
   - `NodeController::reconcile_drains` owns all drain work for both persisted `IsolateMode::Planned` and `IsolateMode::Panic` policies, sharing the unified Model 1 0-bump Secondary rule: Primaries always evacuate, Secondaries evacuate whenever a spare strictly-`Alive` node exists (`cluster_alive_nodes >= configured_rf`), and quorum-safe `RF >= 3` Secondaries on `N <= RF` clusters (where surviving strictly-`Alive`, non-suspect, TCP-reachable peers including the Primary already satisfy write quorum) are left intact for `0 ms` write pause until the node rejoins and `StreamController` re-expands to full `RF`. The two modes differ strictly on under-quorum streams (`cluster_alive_nodes < RF/2 + 1`):
     - **`IsolateMode::Planned`**: evacuates quorum-eligible streams in bounded batches (`MAX_CONCURRENT_FAILOVERS = 16`) via `SealMode::PlannedEvacuation`, skipping under-quorum streams (`alive_peers < configured_rf / 2 + 1`) before Phase 1 without fencing.
     - **`IsolateMode::Panic`**: evacuates quorum-eligible streams identically via 1-RTT seal-and-new, seals remaining under-quorum streams (including empty S3 tails and `Memory` streams) cleanly in place as `SealedOnly` (`seal_only_for_panic`, running Phase 1 + `seal_epoch_only` + bounded inline Phase 2 Commit so even a dying Secondary on `N = 2, RF = 2` triggers immediate S3 upload on its Primary!), and for any unflushed sealed S3 extent where the isolating node is Primary (`RF >= 2`), dispatches `FlushExtent` offload to **all** strictly-`Alive` Secondary peers (which run an S3 `exists` HEAD check before uploading to avoid duplicate PUTs).
   - Redundancy policy: for `RF = 1` / `RF = 2` (`quorum == RF`), full redundancy is preserved over availability (`Planned` skips; `Panic` seals `SealedOnly` to S3 and pauses writes until quorum returns). For `N >= 3` (`RF >= 3`), Primary evacuation allows degraded-quorum placement (`RF/2 + 1 <= replicas < RF`), Secondary evacuation on `N <= RF` preserves `0 ms` continuity without unnecessary epoch bumps, and once strictly-`Alive` capacity returns (`alive_nodes >= RF` with non-replica candidates passing suspect/TCP reachability checks, without being blocked by unrelated `Draining` nodes), `StreamController::reconcile_capacity` gently auto-re-expands any stream with `alive_count < configured_rf` (including in-place Secondary restarts) back to full `RF` (`MAX_REEXPANSIONS_PER_TICK = 4`).
   - Phase 1 `SealExtentNodePrepare` resolves the exact committed offset in 1 RTT (<1ms, zero data loss), metadata allocates the replacement epoch strictly on `Alive` peers, and Phase 2 `SealExtentNodeCommit` deactivates the old Primary's `ack_queue` and enqueues S3 uploads immediately.
   - `StreamController`'s transition loop (`reconcile_sweep`) continuously reallocates any `Pending` unready epoch off `Draining` or `Dead` nodes (and never falls back to registering a draining replica when no replacement exists).
   - **Proactive Primary Secondary self-healing (`HealReplica`, `0x1D`)**: Handles both periodic minority-Secondary stall sweeps (`RF >= 3`, `secondary_heal_grace_secs` default `5s`, `0` disables; per-stream exponential backoff `5s..60s`, capped at `4/tick`) via `AckQueue::detect_stalled_secondaries` (0 ns hot-path overhead) and immediate `UrgentHealEvent::QuorumTimeout` triggers on **any** replicated stream (`RF >= 2`) whenever `expire_pending_acks` expires a `PendingAck` (identifying the exact lagging secondaries via `lagging_secondaries` and emitting typed `ErrorCode::ReplicationTimeout = 10`). On `HealReplica(stream_id, epoch, stalled_addrs)`: if `>= RF` healthy non-stalled `Alive` nodes exist (`N > RF`), SM reallocates excluding `stalled_addrs`; if `N == RF` and a stalled Secondary is strictly `Alive` and TCP-reachable (quarantined on `epoch`), SM bumps `Epoch(E) -> Epoch(E + 1)` so `RegisterExtent` clears quarantine in 1 RTT; if `N == RF` and write quorum is actively lost (`replicas.len() - valid_stalled.len() < quorum`) with `>= quorum` reachable non-stalled nodes, SM replaces the stalled peers; otherwise (minority Model 1 rolling restart where quorum remains intact), SM returns `SkippedNoSpare` without sealing.
   - For `Flushed` extents, `Seek` / `SeekTimestamp` route stateless S3 cold reads to strictly `Alive` nodes whenever no historical replica is `Alive`, steering read traffic away from draining nodes. `Seek` also returns the latest `Immutable`/`Flushed` extent at exact tail EOF (`offset == end_offset`) so `ClusterClient::read` on `SealedOnly` streams returns a clean empty EOF instead of `InvalidOffset`.
3. **`ExtentNode` `SIGTERM` self-isolation**:
   - On `SIGTERM` / `SIGINT`, `ExtentNode::stop()` sends a single `IsolateNode(self, Panic)` RPC and watches `DescribeNode` until `!detail.has_blocking_active_extents()` (retrying transient `DescribeNode` errors/timeouts until `shutdown_isolate_timeout_secs`, default 10s; Helm `extentNode.shutdownIsolateTimeoutSecs: 15`) **while its TCP accept loop is still serving**, then atomically rejects new Phase 1 `SealExtentNodePrepare` RPCs (`reject_new_seal_prepares`, returning `ErrorCode::NodeShuttingDown = 14`), unconditionally awaits admitted Prepares and pending Phase 2 `SealExtentNodeCommit` RPCs (`has_active_seal_prepares` / `has_seal_flush_pending`, bounded 0.5–2s), closes ingress, and runs local shutdown durability fallbacks (if SM was unreachable):
     - Seals any remaining standalone `RF = 1` S3 mutable extents (including fenced-but-still-Mutable ones) and promotes pending standalone `RF = 1` extents across **all** epochs (`FLAG_STANDALONE_PRIMARY`), authorizing local S3 uploads (`FLAG_FLUSH_AUTHORIZED`) unconditionally so S3 data is uploaded even when SM is unreachable during shutdown.
     - For any remaining unfenced `RF >= 2` S3 Primary mutable extents (e.g., under-quorum streams like `N = 2, RF = 2`, or when SM was unreachable), drains in-flight secondary watermarks while `downstream` is still open, seals each extent strictly at its quorum-committed offset (`AckQueue::committed_end_offset`, including 0-record `[N, N)` tails) as `SealedOnly` (`new_extent_id = 0`), marks non-empty extents `FLAG_FLUSH_AUTHORIZED`, delivers `UpdateExtentImmutable` + uploads to S3 + records `Flushed` before exit — eliminating single-RAM-copy exposure and avoiding Secondary-only fallback seals. On reopen, `seal_epoch_extents_tx` never advances `effective_end_offset` past an already-`Flushed` tail extent (preventing offset holes if a Secondary held unacked records beyond the quorum-committed cutoff). SM records a `TransitionKind::SealOnly` row on `seal_epoch_only` so `StreamController::reconcile_capacity` immediately reopens `Panic`-fenced or unhealthy-replica `SealedOnly` streams once write-quorum capacity returns, while shielding healthy Stage 1 backpressured Primaries for a `30 s` safety-net grace window (see [docs/plan/heartbeat-premature-reopen.md](plan/heartbeat-premature-reopen.md)).
     - Sends `Disconnect` (`-> Dead`), enqueues all `FLAG_FLUSH_AUTHORIZED` extents with awaited backpressure and drains `s3_flusher` under a **single shared** `shutdown_flush_timeout_secs` deadline, then drains `UpdateExtentFlushed` ACKs before exit.
4. **Seamless client failover**:
   - `ClusterClient::append` / `append_batch` lazily wait for initial `Pending` readiness on newly declared streams, handle `EpochSealed`, `SealRequired`, `NotPrimary`, and `EpochStale` transparently (falling back directly to `sm.seal` if `DescribeStream` still hides an in-flight `Pending` successor), fail fast on Stage 1 `ResourceExhausted` (mapped to retriable Kafka `REQUEST_TIMED_OUT (7)` without triggering unnecessary SM epoch seals), and `ClusterClient::read` awaits initial readiness on `Pending` streams and re-seeks once on transient replica/network errors if a draining node finishes flushing `Immutable -> Flushed` and disconnects mid-read.
5. **Drain observability & `lsctl`**:
   - `DescribeNode` (`0x38`), `IsolateNodeResp`, and `UnisolateNodeResp` all return unified `NodeDetail` records (including `state`, `drain_mode`, topology, heartbeat age, live metrics, active Primary/Secondary counts, unflushed sealed S3 counts, and identical `drain_safe` status). `drain_safe` requires: zero cluster-wide at-risk sealed S3 extents when excluding this node, zero cluster-wide degraded/unready active S3 extents, zero active Primaries on this node, zero blocking active Secondaries (across both `S3` and `Memory` streams — non-blocking only when `cluster_alive_excl < RF`, Primary is strictly `Alive`, and `alive_copies_excl >= quorum`), and zero blocking unflushed sealed S3 extents (Primary `role = 0` uploads or any Secondary sealed extent with `< 2` strictly-`Alive` peers, preventing livelock on hot `N = 3, RF = 3` S3 streams while still waiting for `N = 2, RF = 2` S3 uploads). `lsctl isolate --wait` and `StreamClient::wait_node_drained` are pure read-only `DescribeNode` watchers checking `NodeDetail::is_drain_complete()` (`state == Draining && active_primary_count == 0 && drain_safe`), exiting non-zero on timeout or if the node dies / is unisolated before draining completes — making it safe for upgrade scripts, Kubernetes `preStop` hooks, and Spot reclaim handlers.

## S3 Flush

### Triggers

| Trigger | Default Threshold | Rationale |
|---------|-------------------|-----------|
| Size | 64-256 MB | Efficient S3 object size |
| Time | 30-60 seconds | Bounds data-at-risk window |
| Node failure | Immediate | Seal-and-new |
| Extent full | Immediate (Primary-driven) | Arena exhausted; Primary proactively seals and notifies Stream Manager |
| Journal high-watermark (`SealReason::JournalReclaim`) | 80% of usable ring (`ring_data_bytes - max_batch_bytes - BLOCK_SIZE`) | Proactively seals and flushes tail-pinning `JournalS3` extents to S3 before circular ring wrap, preventing cross-stream `RingFull` stalls even when `flush_interval_secs` is large or disabled |

### Local Primary Journal (`StorageClass::JournalS3`) & Proactive Tail Reclamation

For financial and zero-data-loss workloads, `StorageClass::JournalS3` adds a dedicated circular ring-buffer WAL (`components/journal`) on `journal_enabled` `ExtentNode`s (see [docs/plan/storage-class-journal-s3.md](plan/storage-class-journal-s3.md) and [docs/plan/journal-proactive-reclaim.md](plan/journal-proactive-reclaim.md)):

- **On-disk ring layout**: Dual alternating 4 KiB CRC32C ping-pong superblocks (`0x0000`, `0x1000`, tracking monotonic `superblock_seq` and `tail_lsn`) followed by a circular data region of 4 KiB-aligned `JournalBatch` frames (`BatchHeader` + packed `InitExtent`/`AppendEntries`/`SealExtent` records + SIMD `crc-fast` CRC32C) and `PadWrap` markers at ring wrap boundaries.
- **Linux `io_uring` reactor (`en-journal-uring`)**: Dedicated thread with pre-registered fixed DMA buffers (`WriteFixed` + `O_DIRECT` + `RWF_DSYNC`, probing fallback to linked `WriteFixed + Fsync(DATASYNC)`), `eventfd` + `PollAdd` wakeup with `SeqCst` barrier, out-of-order CQE contiguous `durable_lsn` prefix tracking, and a portable pread/pwrite/fdatasync fallback on non-Linux hosts.
- **Primary-only eager `InitExtent`**: A JournalS3 primary reserves space before registration or rollover. It enqueues the marker under the stream writer, ahead of data. Registration ACKs, SM notifications (including retries), and progress cannot publish an uninitialized successor. Deferred successors use the same path. Memory, S3 and secondary replicas do not journal.
- **Unwritten successors**: A durable marker, not process identity or `UnknownStream`, proves initialization. Recovery groups equivalent marker copies by stream, epoch and extent, applies data in log order, and fences the recovered epoch. Empty recovery at the original boundary preserves the inherited producer checkpoint. Missing primary evidence remains fail-closed.
- **Fail-closed capacity & proactive tail reclamation**:
  - `JournalEngine::check_writable` and `submit` account for both persisted ring usage and in-channel `queued_bytes` against `ring_data_bytes - max_batch_bytes - BLOCK_SIZE`, failing closed with `JournalError::RingFull` (`ErrorCode::ResourceExhausted`) rather than ever overwriting unflushed tail data.
  - Once ring usage reaches `reclaim_high_watermark_ratio` (`0.80` default) of usable ring capacity (or urgently upon `RingFull` / `EngineCmd::TriggerReclaim`), `ExtentPinTracker::collect_reclaim_candidates` selects oldest tail-pinning `(StreamId, ExtentId)` entries in ascending `first_lsn` order with per-extent cooldown deduplication (`2 s` normal / `200 ms` urgent) and hands them off non-blockingly (`try_send` on bounded channel `reclaim_tx`) to an `ExtentNode` Tokio reclaim worker.
  - The worker seals non-empty mutable extents via `SealReason::JournalReclaim` and retries authorized uploads. The reactor handles idle extents itself: it copies initializers into a reserved 4 KiB block, retains the original pins until contiguous durability and publishes reclaimed space only after a superblock checkpoint. A later first append follows the copy. Never retire a marker simply because its extent is idle. See [safe reclamation](plan/eager-journal-initialization.md).
- **Crash recovery & reconciliation**: On restart, `ExtentNode` replays valid journal batches from `tail_lsn` until the first CRC32C/sequence boundary, reconstructs recovered extents in RAM (`recovered_from_journal`), reports them during `Connect` / Phase 1 `SealExtentNodePrepare`, and reconciles against Stream Manager (flushing authoritative recovered extents to S3 or unpinning already-flushed/superseded extents).

### S3 Object Layout

Extent data is stored in S3 using a chunk-compressed format designed for random-access range reads.

**S3 key**: `{namespace}/data/{stream_id}/{start_offset}_{end_offset}.dat`

The key uses offset ranges (not extent IDs) to support future compaction of small extents into merged objects.

**Canonical vs partial key**: The **canonical key** uses the SM-authoritative `(start_offset, end_offset)` from the extent metadata — this is the key that SM and readers expect. A **partial key** uses the replica's actual local `(start_offset, min(end_offset, local_end_offset))` when the replica has fewer offsets than the canonical `end_offset` (e.g., a secondary that didn't receive all forwards before seal). Only canonical uploads (where `local_end_offset >= end_offset`) trigger `UpdateExtentFlushed` notification to SM. Partial uploads are stored for data recovery but do not transition the extent to Flushed.

**`encode_extent_range`**: Encodes entries in `[start_offset, min(end_offset, local_end_offset))` — the replica writes what it has, never padding or fabricating missing entries.

```
<beginning_of_file> (byte 0)
┌─ Data Section [0 .. footer.data_size) ───────────────────────────────────┐
│  Data Block 0:     [compressed_or_raw_records][compression: u8][crc: u32]│
│  Data Block 1:     [compressed_or_raw_records][compression: u8][crc: u32]│
│  ...                                                                     │
│  Each Data Block targets ~128 KiB raw and is independently compressed    │
│  (auto-bypassing to Compression::None when compressed >= raw).           │
│  Uncompressed: [len: u32 BE][timestamp_ms: u64 BE][offset_span: u32 BE][payload]...│
├─ Sparse Index & Meta Section [footer.data_size .. file_size - 128) ──────┤
│  Offset Index Block (Kafka sparse .index):                               │
│    uncompressed: B × [rel_offset: u32 BE][block_offset: u64 BE]          │
│    stored:       [entries][compression: u8][crc32: u32 BE]               │
│  Time Index Block (sparse .timeindex):                                   │
│    uncompressed: B × [block_max_timestamp_ms: u64 BE]                    │
│    stored:       [entries][compression: u8][crc32: u32 BE]               │
│  Optional Meta Block (encoded ProducerStateTable snapshot when meta_block_handle.size > 0) │
├─ Fixed Footer [file_size - 128 .. file_size) (128 bytes, v4) ────────────┤
│  stream_id, start_offset, end_offset, first_timestamp_ms, max_timestamp_ms,│
│  file_size, data_size, offset_span, entry_count, block_count,            │
│  target_block_size, offset_index_handle, time_index_handle,              │
│  meta_block_handle, default_compression, checksum_type(1), flags,        │
│  reserved, version(4), footer_crc32, magic("LKSTSEXT")                   │
└──────────────────────────────────────────────────────────────────────────┘
<end_of_file> (byte footer.file_size)
```

**RocksDB-style SST Footer & Byte-Targeted Data Blocks**: Records are partitioned into byte-targeted Data Blocks (`DEFAULT_S3_DATA_BLOCK_BYTES = 128 KiB` raw; single records `> 128 KiB` form dedicated 1-record blocks) framed with uniform 5-byte trailers (`[compression_type: u8][crc32: u32 BE]`). A 256 MiB extent produces at most `2,048` Data Blocks regardless of record size, keeping both sparse indices (`OffsetIndexBlock` + `TimeIndexBlock`) + the 128-byte EOF footer under `40.1 KiB` uncompressed (`~10 KiB` compressed).

**1-IOPS Suffix Prefetch & Tail Hydration**: Cold readers issue `Range: bytes=-65536` (`S3Client::get_object_suffix`) to fetch the footer and both sparse indices in a single S3 GET (with single-flight deduplication and a 32 MiB byte-bounded footer cache). Small extents (`<= 64 KiB`, common for `TimeBasedFlush`) hydrate Data Blocks directly from that suffix buffer in **1 S3 GET total**; multi-block sequential reads coalesce contiguous uncached Data Blocks into bounded range requests (`<= 4 MiB`). See [docs/plan/index.md](plan/index.md) for the full v4 specification.

**Flush role**: In the normal path, an autonomously sealed extent waits off the hot path until `AckQueue` confirms write quorum (`PendingSealBarrier` -> `FLAG_QUORUM_SEALED`) and SM acknowledges `UpdateExtentImmutable` (`UpdateExtentAck { epoch_active: true }` -> `FLAG_SM_SEAL_ACKED`), and only then enters the Primary's background `s3_flusher`. The flusher retries indefinitely with exponential backoff capped at 30s (on retry, an S3 HEAD check skips the upload if a peer already uploaded the canonical key). If the Primary dies before uploading, SM sends `FlushExtent` (0x1B) to **ALL** replicas — Primary outage is a data integrity emergency, so all secondaries upload concurrently (S3 PUT is idempotent). This happens immediately during fallback seal (when SM detects the Primary is dead or restarted) and as a catch-all via a periodic staleness scan (`flush_staleness_threshold_ms`, default 300 000 ms). After successful upload, the EN sends an ACKed `UpdateExtentFlushed` RPC to SM, which enforces strict `Sealed → Flushed` (and idempotent `Flushed → Flushed`) at exact `(epoch, start_offset, end_offset)` in MySQL. SM then delivers ACKed `ForwardFlushed` RPCs (`ForwardFlushedAck`, up to 3 bounded retries) to all alive replicas so they can mark the extent eligible for memory eviction.

**Compression config**: Global EN setting (`s3_compression` in config, default "none"). Valid values: "none", "zstd", "lz4". Per-stream compression may be added in the future.

### Post-Flush

1. Uploader (Primary on normal flush, or Secondary on DR flush) marks its own local extent flushed and sends an ACKed `UpdateExtentFlushed` RPC (carrying `request_id` and `s3_key`) to Stream Manager, retrying on transport/SM failover until `UpdateExtentAck` is received.
2. Stream Manager enforces strict `Sealed → Flushed` (or idempotent `Flushed → Flushed`) at exact `(epoch, start_offset, end_offset)` in MySQL and delivers ACKed `ForwardFlushed` RPCs (`ForwardFlushedAck`) with bounded retries to all alive replicas.
3. All replicas (Primary + secondaries) immediately evict excess flushed extents beyond per-stream `cache_extents` (default 4) upon flush / `ForwardFlushed` (and resume any `DeferredSuccessor` waiting on S3 backpressure), and evict remaining idle flushed extents after `flushed_cache_ttl_secs` (default 300s). Cold S3 object retention/TTL is managed via S3 bucket lifecycle policies.

## Stream Manager Metadata

Stored in MySQL. Uses sqlx (async MySQL client) and Refinery (schema migrations).

### Tables

Database tables are defined in [migration SQL files](../components/stream-manager/migrations/).

### Metadata Retention GC & Observability

- **Metadata retention GC (`metadata_retention_secs`):** When enabled (default `0` in config; `259200` / 3 days in Helm `values.yaml`, configured slightly shorter than the S3 bucket lifecycle TTL), the Stream Manager leader periodically (`metadata_gc_interval_secs`, default `60s`; bounded by `metadata_gc_batch_size`, default `1000`) trims a strict contiguous prefix of expired `Flushed` extents (and `StorageClass::Memory` `Sealed` extents) per stream while preserving at least the stream's latest anchor extent, advances `stream.trim_offset`, and deletes orphaned historical `stream_replica` epochs (`epoch < stream.epoch` with no remaining extents). `Seek` rejects offsets `< stream.trim_offset` with `InvalidOffset`, and `DescribeStream` scopes `stream_replica` lookups strictly to the returned extent epochs.
- **HTTP Health, Prometheus `/metrics`, & OTLP Export (`health_port`, default `9810` in Helm):** Serves `GET /healthz`, `GET /readyz` (MySQL ping), `GET /cluster/drain-safe`, and `GET /metrics` (leadership state, failover counts, Phase 1 / total seal durations, stale-flush / unrecoverable-extent escalations, retention GC counters, MySQL errors, and cluster node (`alive`/`draining`/`dead`)/stream/extent inventory gauges), plus optional periodic OTLP/HTTP metrics push (`otlp_metrics_endpoint`).

### Stream Manager High Availability

Stream Manager runs a unified **Single-Leader** cluster across both pluggable metadata backends (`mysql` and embedded `raft` OpenRaft + RocksDB):

#### Single-Leader & Follower Forwarding Design

- **Transparent Follower-to-Leader forwarding (`SmRequestRouter` + `PeerServer` on `raft_port = 9802`)**: Clients and Extent Nodes can connect to any Stream Manager node. Follower/standby SMs transparently proxy encoded RPC frames to the active Leader over `raft_port`, preserving `request_id` verbatim and failing over with `LeaderHint` retries.
- **Leader-local ephemeral state**: Only the active Leader maintains `EnClientPool`, `stale_flush_tracker`, and a plain local `SuspectRegistry` (60s safety TTL, cleared directly on `Connect`/`Heartbeat` and reset on every `follower -> leader` transition).
- **Hierarchical fault-domain replica spreading**: `Allocator::pick_nodes` / `pick_nodes_excluding` scores nodes by load + active primary count (picking the lowest-scored node as Primary, excluding any Phase-1 unresponsive failover nodes when `>= quorum` healthy nodes exist), then greedily spreads each secondary replica by minimizing `(same_az_count, same_pg_count, same_host_count, score_rank)` to mitigate AZ power/network outages, rack/placement-group failures, and single-host crashes while degrading gracefully when fewer fault domains than `RF` exist.
- **Incarnation-aware EN client pool**: `EnClientPool` maintains persistent TCP connections to Extent Nodes and evicts cached sockets automatically whenever a node reconnects with a new process `incarnation_id`.
- **Linearizable metadata access**: In `raft` mode, Leader reads verify quorum via OpenRaft `ReadPolicy::ReadIndex` (failing closed if leadership or quorum is lost); in `mysql` mode, all metadata reads and writes go through the lease-holding Leader against MySQL / OceanBase.

#### Leadership Election & Lease

- **Raft mode (`metadata_backend = "raft"`)**: Embedded OpenRaft 0.10 + RocksDB elects a single Leader per term across static `raft_peers`, replicates deterministic `StampedCommand` entries, and gracefully transfers leadership (`transfer_leader`) on `StreamManager::stop()`.
- **MySQL mode (`metadata_backend = "mysql"`)**: A single-row `stream_manager_leadership` table publishes `(node_id, peer_addr, lease_until)`:
  - **Acquire**: `UPDATE ... SET node_id = ?, peer_addr = ?, lease_until = DATE_ADD(NOW(3), INTERVAL ? SECOND) WHERE id = 1 AND (lease_until < NOW(3) OR node_id = ?)`
  - **Renew**: `UPDATE ... SET peer_addr = ?, lease_until = DATE_ADD(NOW(3), INTERVAL ? SECOND) WHERE id = 1 AND node_id = ?`
  - **Release**: `UPDATE ... SET node_id = '', peer_addr = '', lease_until = '2000-01-01 00:00:00' WHERE id = 1 AND node_id = ?` (graceful shutdown)

Only the Leader runs startup reconciliation and `ControllerManager` (`NodeController`, `StreamController` + transition loop, and `GcController`). Default MySQL lease duration: 10 seconds, renewed every 3 seconds (`controller_interval_ms`).

#### Consistency Guarantees

| Operation | Safety Mechanism |
|-----------|------------------|
| Concurrent seals | Per-stream `StreamGate` + fenced `bump_epoch` (`SELECT ... FOR UPDATE` / Raft apply) |
| Concurrent epoch bumps | CAS guard: `epoch == expected_epoch` |
| Concurrent node registration | Upsert preserving `Draining` + `drain_mode` on matching `incarnation_id` |
| Concurrent heartbeat | Last-write-wins: `last_heartbeat = NOW(3)` (millisecond precision, `MICROSECOND` expiry check) |
| Double failover | Leader-only + `StreamGate` + fenced `bump_epoch` + idempotent `seal_and_allocate` |

#### Failover Sequence

1. Active SM holds leadership lease, runs `ControllerManager`.
2. SM crashes (or lease expires after 10s).
3. Another SM detects expired lease on next controller tick, acquires it.
4. New leader runs `ControllerManager` (`NodeController` detects expired ENs, `StreamController` executes failover & transition sweeps).
5. ENs reconnect to any available SM (via VIP or address list).

No data is lost because all durable state lives in MySQL or OpenRaft + RocksDB. The failover window (during which no controller runs) is bounded by `lease_duration + controller_interval_ms`.

### Offset & Timestamp Translation

```
read(stream, offset=1050, max_entries=10)
  -> Find extent where start_offset <= 1050 < end_offset
  -> Floor-align to containing entry (base_offset <= 1050 < base_offset + offset_span)
  -> Read StreamRecord { offset, offset_span, timestamp_ms, payload } from extent (memory or S3)

lookup_timestamp(stream, target_ts)
  -> Fast path (cached Primary EN, 1 RTT, 0 MySQL/S3):
       EN LookupTimestamp(stream, target_ts, extent_id=None)
       If target_ts > evicted_max_timestamp_ms (MQTT hot/idle SUBSCRIBE):
         scan in-memory extents up to quorum frontier using per-span max time_index (<= 2 spans / <= 8 KiB) -> { offset, matched_timestamp_ms }
  -> Historical / cold fallback:
       SM SeekTimestamp(stream, target_ts) inside one REPEATABLE READ consistent snapshot
         -> earliest retained Sealed/Flushed extent with max_timestamp >= target_ts (or Active fallback)
       If Sealed/Flushed and target_ts <= extent.first_timestamp (and start_offset >= trim_offset):
         return (start_offset, first_timestamp) immediately (0 EN/S3)
       Else if Sealed/Flushed:
         EN LookupTimestamp(stream, target_ts, extent_id, s3_key)
           -> per-span max RAM scan or S3 v4 SST footer + per-block max TimeIndexBlock (<= 1 Data Block GET when block-aligned/monotonic, <= 2 mid-block out-of-order)
       Else (Active fallback):
         Primary EN LookupTimestamp with min_offset = max(trim_offset, active.start_offset)
```

See [docs/plan/stream-timestamp.md](plan/stream-timestamp.md) for the complete timestamp specification.

## Unified Multi-Protocol Broker (`broker`: Kafka, MQTT and SQS)

Run `broker --config conf/broker.toml`. The binary binds the enabled listeners and gives each adapter the same `Arc<BrokerContext>`. Kafka and MQTT keep their existing port switches; an optional `[sqs]` section enables the HTTPS listener.

**Broker metadata & hybrid storage split.** `broker` requires **zero database URLs, credentials, or SQL/Raft driver dependencies** (enforced by `scripts/check_dep_graph.py`). All broker control authority flows through Partition Manager RPCs (`BrokerMetadataStore` over `Managers`, routing `Lifecycle` traffic strictly to `:7901` and `Ordinary`/`Bulk` traffic to `:7900`), while high-churn and bulk broker state is offloaded to guarded Partition Server KV tables (`kv_guard.rs` bucket-barrier heads):

- **Partition Manager (authority, MySQL or OpenRaft + RocksDB):** broker registration, heartbeat renewals, incarnation deaths (`RouteCleanupState`), topic lifecycle, typed multi-part binding staging (`BeginVersion`/`PutPart`/`CommitVersion`), ATG trie epochs/streams, Kafka coordinator claim fencing (with continuous ownership proof across `A -> B -> A` membership churn), group headers/descriptors + `GroupPayloadManifest` references, retired upload GC work records, committed offsets, and producer ID blocks.
- **Partition Server KV (guarded bulk/high-churn data):**
  - Table `1` (`mqtt_state`): MQTT retained messages, sessions, Last Wills, shared cursors, and discovery indexes (`NS 1..=6`).
  - Table `2` (`mqtt_routes`, configurable via `BrokerPolicy.mqtt_routes_table_id`): incarnation-scoped MQTT ordinary and `$share` route checkpoints (`RouteCheckpointStore`), purged by the controller on confirmed death before committing `RecordRoutesCleared` in PM. Live MQTT owners remain authoritative via `BrokerMesh` bounded sequenced FIFOs, nonce-bound `RouteProof` verification, and chunked `SubRouteSnapshotChunk` repair.
  - Table `3` (`kafka_group_payloads`, configurable via `BrokerPolicy.kafka_group_payloads_table_id`): immutable `<= 64 KiB` SHA-256-verified Kafka group member `subscription_meta` and `assignment` chunks (`GroupPayloadStore`), published via `BeginGroupUpload` -> PS-KV seal -> `PutGroupSnapshot` and retired asynchronously after a 5 s grace window (`ListRetiredGroupUploads` -> `close_and_purge` -> `AckGroupUploadRetired`).
  - Table `20` (`sqs`): isolated AWS SQS queue directory, incarnation queues, and wake hints.

Registration, bindings, and ATG bootstrap before embedded PS enrollment; startup MQTT route hydration runs asynchronously without blocking `BrokerContext::start_with_options`, gating Kafka `Produce`, MQTT `Publish`, and `/readyz` until verified (with an immediate zero-PS-KV-read fast path on non-MQTT clusters where `ever_served_mqtt == false`). See [docs/plan/broker-metadata.md](plan/broker-metadata.md).

Brokers without a bound Kafka listener register `kafka_port = 0`. They remain live for mesh and other protocols but are excluded from Kafka discovery, controller and partition leadership, replica lists and group coordination. VIP forwarding uses the same Kafka-only membership rule.

~~~text
                one broker process (zero DB drivers)
  Kafka TCP          MQTT TCP/TLS/WS         SQS HTTPS
      │                     │                    │
  protocol-kafka       protocol-mqtt        protocol-sqs
      └──── topic routing ──┘                    │
                    │                     private queues
  ───────────────── BrokerContext ───────────────────────
    PM client (:7901 lifecycle / :7900 general):
      registry, topics, typed bindings, ATG, group claims/manifests, offsets, IDs
    PartitionRuntime: routed KV + mandatory embedded PS
      ├─ Table 2: mqtt_routes checkpoints (kv_guard)
      ├─ Table 3: kafka_group_payloads chunks (kv_guard, <=64 KiB SHA-256)
      └─ Table 1: MQTT application state & Table 20: SQS queues
    Mesh (:9093 bounded route FIFO + SqsPeerRpc) + ClusterClient → SM & ENs/S3
~~~

Every `broker` runs an embedded Partition Server (PS) and a routed `PartitionClient` via a required flat `[partition]` block (`manager_addrs`, `lifecycle_manager_addrs`, `port`, `rpc_key_env`), independent of enabled Kafka, MQTT, or SQS listeners (zero client listeners is valid). Having a PS does not imply owning a range: each broker enrolls its bound `(advertise_host, partition.port)` automatically with PartitionManager (PM) over the lifecycle listener (`:7901`), and the elected PM leader bootstraps declared `[[tables]]` layouts and assigns ownership—including on a single-voter PM + one-broker deployment using the exact same distributed path. Provision distinct PM-managed tables for MQTT state (default `1`), `mqtt_routes` (default `2`), `kafka_group_payloads` (default `3`), and SQS (default `20`) with unique range IDs, generations, and shared durable prefixes (`JournalS3` + `RF >= 3` in production; `BrokerPolicy.offload_dev_rf ∈ {1, 2}` relaxes RF strictly for Tables `2` and `3` in dev/test while keeping `JournalS3`). See the [configuration example](../conf/broker.toml), [PM config example](../conf/partition-manager.toml), [broker KV guide](../components/partition-client/README.md), and [bootstrap and fencing procedure](../deploy/helm/lake-stream/SQS.md).

### Unified Routing Model

Kafka and MQTT publish and consume through a **protocol-independent hierarchical `/` topic space** supporting `+` (single-level) and `#` (multi-level tail) wildcards with `[MQTT-4.7.2-1]` `$`-prefix isolation (`components/broker-core/src/routing.rs` & `publish.rs`), using Kafka **`RecordBatch v2`** as the canonical partition entry format (`offset_span = 1` for MQTT, `lastOffsetDelta + 1` for Kafka):

1. **1:1 Shared Stream Mapping (`is_default = 1`)**:
   - Creating a Kafka topic `home.room.23` provisions its LakeStream partition stream(s) `t/{topic_id}/p/{p}` and inserts a default binding `home/room/23 -> topic_id`.
   - **Kafka -> MQTT**: After `Produce` commits quorum on `home.room.23`, `PublishRouter::on_kafka_produce` normalizes `home.room.23 -> home/room/23`, checks `ClusterSubRouter` (~30 ns zero-subscriber short-circuit on pure-Kafka topics), and dispatches `MeshMsg::StreamAdvance` (and `$share` deliveries) over `BrokerMesh`. Target broker `StreamTailerManager`s read once from Primary `ExtentNode` RAM, decompress any Kafka codec (`none`/`gzip`/`snappy`/`lz4`/`zstd`), and deliver directly to live MQTT v3.1.1 / v5.0 subscribers (exposing `Record.key` as v5 `UserProperty("kafka.key", ...)`). Offline Persistent MQTT Sessions replay missed Kafka records directly from LakeStream on reconnect.
   - **MQTT -> Kafka**: MQTT publishes (`QoS 0`, `QoS 1`, and `QoS 2`) targeting `home/room/23` append directly to `home.room.23`'s shared partition stream (`AdaptiveTrieGeneralization` is bypassed) and broadcast `MeshMsg::PartitionHwmAdvance` across `BrokerMesh` so both local and remote long-polling Kafka `Fetch` consumers wake in `< 1 ms`.
2. **Exchange-Like Multi-Filter Forwarding (`is_default = 0`)**:
   - Any Kafka topic can bind **one or multiple MQTT wildcard filters** (`mqtt.bindings="home/+/temperature,garage/#"`) and configure its partition key strategy (`mqtt.partition.key` = `topic` default via `murmur2(topic) % P`, `client_id`, or `round_robin`) via Kafka `CreateTopics`, `DescribeConfigs`, `AlterConfigs` (`v0..v2`), `IncrementalAlterConfigs` (`v0..v1`), or `lsctl binding {list,add,remove,set}`.
   - `BindingStore::match_stream_bindings` deduplicates overlapping filters per target `topic_id` (AMQP topic-exchange semantics: at most 1 copy per Kafka topic even when multiple filters on that topic match), appends concurrently across distinct matched Kafka topics via `join_all` (tagging secondary copies with `__ls_copy = 1` so MQTT `StreamTailer`s skip duplicates), and wakes remote Kafka `Fetch` waiters via `PartitionHwmAdvance`.
   - For high-rate QoS 0 ingest, each MQTT `SessionActor` pipelines QoS 0 publishes through a bounded per-session FIFO queue (`mqtt_qos0_max_in_flight = 1024`) onto `StreamClient`'s zero-linger auto-coalescing writer without stalling the TCP reader on per-packet quorum RTTs.
3. **Bounded Stream Density via `AdaptiveTrieGeneralization` (`ATG`)**:
   - Unbound QoS 1/2 MQTT topics map to a bounded set of LakeStream streams (`atg/{route_hash:016x}`, `components/broker-core/src/atg.rs`) via a clean-room prefix trie with disjoint `Standard` and `SystemDollar` (`$`) roots, configurable per-depth cardinality thresholds (`atg_generalize_thresholds`), lock-free `ArcSwap<AtgSnapshot>` exact-before-generalized lookups (~40 ns), atomic PM generalization (`StepAtg` / `BeginAtgStream` / `PublishAtgStream`), and zero-allocation `peek_canonical_topic` filtering directly past the 61-byte `RecordBatch v2` header (~15 ns).
4. **Partition KV MQTT State (`NS 1..=6`), Codec Diagnostics, & Two-Tier Subscription Mesh**:
   - **Zero-copy MQTT 3.1.1 / 5.0 codec:** Bounds-checked zero-copy packet codec supporting MQTT 5.0 `Reason String (0x1F)` diagnostics honoring OASIS §3.1.2.11.7 `Request Problem Information (0x17)` and §3.1.2.11.4 `Maximum Packet Size (0x27)`, pipelined QoS 0 forwarding, quorum QoS 1, and reserve-before-append 3-stage QoS 2 failover deduplication.
   - **Retained messages (`NS_NORMAL = 1`, `NS_SYSTEM = 2`)** use `RetainedStore` over `partition-client` (`mqtt_retained_table_id`, default 1) with `$` isolation, persistent revision guard `b"v"`, streaming wildcard scans with `Receive Maximum` backpressure, and durable `RetainedIntent` (stored in KV `NS_SESSION` `Q` rows for QoS 2 and `NS_WILL` progress for Wills).
   - **Will bodies and dispatch progress (`NS_WILL = 3`)** group immutable Will bodies (`b"b" || will_id`) and revision-fenced progress (`b"p" || will_id`: `Pending → Prepared → Routed → Done`) by exact ClientID bytes.
   - **Sessions, Will lifecycle decisions, & child state (`NS_SESSION = 4`)** live atomically in one `(TableId, NS_SESSION, ClientID)` group (`b"s"` `SessionRoot`, `b"w" || will_id` `WillDecision`, `b"x" || gen` `PurgeMarker`, and generation-scoped `b"g" || gen || {S,C,F,I,K,Q}` children fenced by read-only `Mutation::check(b"s", Revision(lease_rev))`), providing O(1) `Clean Start` cutover with bounded async purge and `512 KiB` chunked outbound QoS 1/2 inflight payloads up to `mqtt_max_packet_bytes`.
   - **Shared-subscription cursors (`NS_SHARE_CURSOR = 5`) & discovery/wake indexes (`NS_INDEX = 6`)** store `$share/{group}/{filter}` monotonic cursors and self-healing O(due)/O(brokers) owner, expiry, Will wake, and purge queues in `partition-client` (`IndexStore`, see [`mqtt-metadata.md`](plan/mqtt-metadata.md)).
   - **Two-tier route mesh & PS-KV route checkpoints (Table `2`):** Node-local `LocalSubTrie` allocates one unified monotonic `route_seq` across ordinary (`0 <-> 1`) and `$share` weight updates into `ClusterSubRouter`, enqueues onto bounded per-peer sequenced FIFOs in `BrokerMesh` (`SubRouteDelta`, `SharedRouteUpdate`, `RouteNeedsResync`, `SubRouteDigest`, nonce-bound `RouteProofRequest`/`RouteProof`, and chunked `SubRouteSnapshotChunk` with churn-safe `reset_for_repair_at(S)`), and flushes checkpoints to PS-KV via `RouteCheckpointStore` with zero per-flush PM mutations.
5. **Kafka Wire APIs, `RecordBatch v2` Pass-Through, & Single-Extent Append Contract**:
   - **Wire coverage (`protocol-kafka`):** `Produce` (v3–v12, `acks=-1/0/1`), `InitProducerId` (v0–v5), `Fetch` (v4–v13, long-polling via `PartitionNotifier` + `< 1 ms` cross-broker `PartitionHwmAdvance` wakeup + KIP-74 byte budgeting), `ListOffsets` (v1–v9, `EARLIEST`/`LATEST`/timestamp), `Metadata` (v0–v12, including stateless VIP/NLB mode), `ApiVersions` (v0–v4, KIP-511), Admin (`CreateTopics`, `DeleteTopics`, `DescribeConfigs`, `AlterConfigs` v0–v2, `IncrementalAlterConfigs` v0–v1), and Classic Consumer Groups (`FindCoordinator`, `JoinGroup`, `SyncGroup`, `Heartbeat`, `LeaveGroup`, `OffsetCommit`, `OffsetFetch`, `DescribeGroups`, `ListGroups` with claim-bound PM persistence, PS-KV offloaded member payloads in Table `3`, & 1-hop VIP coordinator forwarding).
   - **Zero-decompression pass-through (`broker-core`):** Validates `magic == 2`, producer headers, and hardware-accelerated `CRC32C` without decompressing (`none`, `gzip`, `snappy`, `lz4`, `zstd`), stores each Kafka `RecordBatch` as a single variable-stride LakeStream entry (`offset_span = lastOffsetDelta + 1`), and patches only `baseOffset`/`leaderEpoch` (plus `maxTimestamp` under `LogAppendTime`) on `Fetch`.
   - **[Single-extent append contract](plan/record-batch-no-split.md):** Kafka `Produce` accepts one encoded batch per partition (`max.message.bytes`, error 10). Each explicit native batch must fit a fresh extent including all 16-byte entry headers; an oversized submission fails without committing a prefix.

See [docs/plan/unified-broker-kafka.md](plan/unified-broker-kafka.md), [docs/plan/kafka-idempotent-producer.md](plan/kafka-idempotent-producer.md), [docs/plan/unified-broker-mqtt.md](plan/unified-broker-mqtt.md), [docs/plan/mqtt-exchange-forwarding-kafka.md](plan/mqtt-exchange-forwarding-kafka.md), and [docs/plan/partition-layer.md](plan/partition-layer.md) for the full protocol and implementation specifications.

## SQS queue isolation

The SQS adapter (`components/protocol-sqs`) follows MQTT's listener lifecycle on the shared `Arc<BrokerContext>`, but **does not use the shared topic space**. It builds its queue store directly from `partition-client` (`PartitionClient`) and `ClusterClient`. A queue and topic with the same name are completely unrelated: no Kafka metadata, `Fetch` results, or MQTT subscriptions expose SQS messages, and Kafka/MQTT publishes never enter queues. Clients connect to a regional HTTPS origin (`[sqs].origin`) with AWS SigV4 credentials; any healthy SQS listener for that origin can serve any queue URL without Kafka VIP forwarding, topic catalogs, or MQTT subscription routing.

```text
SQS SDK ── HTTPS / SigV4 ──► protocol-sqs ingress replica
                               ├─ SqsPeerRpc (single-hop HMAC over BrokerMesh :9093)
                               │    └──► queue range-owner broker (in-process KV + shared QueueCoordinator)
                               ├─ partition-client ──┬─ route lookup ──► PM (:7900)
                               │                     └─ KV operations ─► PS: directory (0x5350), queues (0x5351), hints (0x5352)
                               │                                         └─ private WAL + SSTs/manifests (table 20)
                               └─ ClusterClient ──► private queue payload streams
                                                    (sqs/v1/{cluster-hash}/{uuid}/0, RF>=3 JournalS3 or S3)
```

All brokers must agree on `mqtt_retained_table_id` (default `1`) and reserve distinct PM-managed tables for `mqtt_routes` (default `2`), `kafka_group_payloads` (default `3`), and SQS (default `20`, must be `> 1`). Before claiming a range, every embedded PS owner (`Supervisor::check_durability`) enforces **`StorageClass::JournalS3` with `replication_factor >= 3`** for the two configured offload tables in production (`BrokerPolicy.offload_dev_rf ∈ {1, 2}` allows `RF == offload_dev_rf` with `JournalS3` strictly for those two tables in dev/test), and **`StorageClass::JournalS3` or `StorageClass::S3` with `replication_factor >= 3`** for SQS and all other non-MQTT tables—protecting queues routed through another broker even if the range owner runs without an SQS listener. Brokers enabling `[sqs]` apply the same durability requirement to both their embedded PS WAL and private queue payload streams (`StorageClass::Memory` is always rejected).

### KV namespaces and data model

SQS stores every queue decision in `partition-client` (Table `20`) and stores immutable message payloads in private LakeStream streams:

- **Directory & account control (`NS = 0x5350`, partitioned by `cluster || region || account`):** `A` permanent root (format, topology epoch, pending op, account queue quotas), `N/<raw-name>` (exact case-sensitive name, queue UUID, phase, create digest, stream binding, 60 s reuse tombstone), `O/<op>` (recoverable create/delete/topology intent), `C/<uuid>` (retired cleanup), and `E/<source>` / `B/<target>/<source>` (committed DLQ graph & reverse listing).
- **Queue incarnation (`NS = 0x5351`, partitioned by `hash(S, uuid, lane) || S || uuid || lane`):** One independently routed atomic KV group per queue incarnation (never keyed by mutable name). `Q` holds the lifecycle/config/purge-generation (`g`) guard; `g/H` holds counters and scheduling state; `g/M/<id>` stores message metadata and the immutable `(stream_id, offset, span=1, length, sha256)` pointer; `g/R`, `g/D`, `g/V`, and `g/T` index ready, delayed, in-flight, and retention-base order; `g/F` tracks Standard fair-queue tenants; FIFO adds non-resetting sequence `S`, ordered group rows `g/L`, 5-minute deduplication/attempt records `fd`/`fa`, and expiry index `fx`; DLQ adds source outbox `xo/`, destination reservation `xi/`, durable outcome `xa/`, and collection fence `X`.
- **Wake hints (`NS = 0x5352`):** Optional, repairable due-time hints; never authoritative for admission, delivery, or deletion.
- **Private payload streams (`sqs/v1/{cluster-hash}/{uuid}/0`):** Appended with `LogAppendTime`, `RF >= 3` (`JournalS3` or `S3`), storing compact CBOR-encoded envelopes containing queue/generation/message identity, original UTF-8 body, typed user/system attributes, and SHA-256 digests. Offset `0` carries a verified provisioning identity marker.

### Publication, delivery and hot-path acceleration

- **Directory & lifecycle:** Each multi-step control transition (`CreateQueue`, `DeleteQueue`, DLQ graph edit) persists an immutable intent (`O`) with revision-fenced CAS stages so any broker can recover forward after a crash without distributed locks. Recreating a queue name after the 60 s tombstone window allocates a fresh UUID, KV group, and private stream.
- **Send:** Append immutable payload bytes first (`PayloadLog::append_batch` for batch sends). Only a durable conditional `write_batch` (`check(Q, rev)` + CAS `g/H` + `g/M` + `g/T` + `g/R` or `g/D`) publishes the pointer. Interrupted appends leave unindexed bytes that remain invisible and age out; stream tails never reconstruct queue membership.
- **Receive, visibility, delete, and purge:** `ReceiveMessage` runs parallel timer/ready scans and contiguous-run `ExtentNode` payload prefetches (`CachedPayloadLog::read_batch`, collapsing up to 10 contiguous reads into one `read_extent_bounded` RPC) outside the commit lock, then verifies identity/SHA-256 and conditionally claims messages before returning bodies and HMAC-signed receipt handles. `Q.g` fences `PurgeQueue` immediately; lease generation and nonce fence redeliveries so stale deletes become safe no-ops. `DeleteMessage` / `DeleteMessageBatch` commit atomically in 2 KV RPCs (skipping redundant `GET T` via `Mutation::delete(t_key)` fenced by `delete(M, rev)` + `put(H, rev)`).
- **Single-hop owner-broker affinity (`SqsPeerRpc`):** Queue-scoped data-plane actions (`SendMessage[Batch]`, `ReceiveMessage`, `DeleteMessage[Batch]`, `ChangeMessageVisibility[Batch]`) forward over a dedicated 2-lane-per-peer HMAC-SHA256 multiplexed RPC channel (`TAG_SQS_RPC_REQ = 0x0E`, `TAG_SQS_RPC_RESP = 0x0F`, 30 s replay window) on `BrokerMesh` (`:9093`) directly to the broker whose embedded PS owns that queue's range — eliminating cross-broker KV hops and unifying all ingress traffic onto one per-queue `QueueCoordinator` coalescing lock (`commit_epoch` tracking cuts PS CAS conflicts by `> 99%`). Bulk sends `> 64 KiB` bypass forwarding via a zero-allocation estimator to avoid extra NIC copies, and strict outcome separation ensures `NotSent` / `RejectedBeforeExecution` / `FallbackLocal` (empty long-poll park) fall back locally while `UnknownOutcome` never re-executes locally.
- **Engine-level KV acceleration:** Guard-validated name/stream/extent caches and single-RPC `multi_get([Q, H, F/""])` prefetches pair with `partition-server`'s pipelined group commit, universal linearizable `DeadGapIndex` (preventing SlateDB memtable tombstone scan amplification across delete-heavy `T`/`D`/`V`/`P`/`R` indexes), and shared host-level Foyer hybrid (RAM + SSD) `SplitCache`.

### Wire protocol, auth and feature scope

- **Actions & profiles (SQS API `2012-11-05`):** Implements **18 actions** across Standard queues (`CreateQueue`, `GetQueueUrl`, `ListQueues`, `DeleteQueue`, `GetQueueAttributes`, `SetQueueAttributes`, `PurgeQueue`, `SendMessage`, `SendMessageBatch`, `ReceiveMessage`, `DeleteMessage`, `DeleteMessageBatch`, `ChangeMessageVisibility`, `ChangeMessageVisibilityBatch`, `TagQueue`, `UntagQueue`, `ListQueueTags`) plus opt-in `ListDeadLetterSourceQueues` (`enable_dlq = true`) and opt-in `.fifo` queues (`enable_fifo = true`: per-group head-of-line ordering, queue-wide / content-based 5-minute deduplication, and `ReceiveRequestAttemptId` replay). Asynchronous move tasks (`Start/List/CancelMessageMoveTask`) and resource policies (`Add/RemovePermission`) explicitly return `UnsupportedOperation`.
- **Transports & auth:** AWS JSON 1.0 (`application/x-amz-json-1.0`) by default and opt-in Query/XML (`enable_query = true`) over TLS (`development_http` allowed on loopback only). Static SigV4 identities with cached daily derived signing keys (`aws_lc_rs::hmac`), per-identity account/action/`queue_prefix` grants, optional Rust `PolicyProvider` hook, independently keyed HMAC receipt/pagination tokens with overlapping rotation windows, configurable admission ceilings (`max_active_requests`, `max_outbound_bytes`, `max_in_flight`, `max_live_bytes`), and explicit `acknowledge_no_sse` (no KMS/SSE-SQS emulation). See the [compatibility contract](plan/protocol-sqs.md), [optimization plan](plan/opt-sqs.md), and [deployment runbook](../deploy/helm/lake-stream/SQS.md).

### Recovery, qualification and performance

The shared admin listener (`health_port`, default `9812`) exposes process liveness (`/healthz`), broker readiness (`/readyz`), independent SQS readiness (`/readyz/sqs`), and combined `/metrics`. Route SQS traffic only when `/readyz/sqs` succeeds: Linux `adjtimex` clock-sync error (`> 250 ms`), SM or PM outages, missing grants, or missing range sentinels fail SQS closed without affecting healthy Kafka or MQTT listeners (sentinels are created once via `[sqs].provision = true`). On shutdown, SQS stops admission, cancels long polls, and drains active commits before closing shared storage; owning-broker crashes recover via PM automatic PS failover (WAL + manifest two-store fencing).

- **Isolated fault qualification (`bash tests/sqs/sdk/run-isolated.sh`):** Passes **6/6** tests — reconciling **91/91** accepted messages with **`0` SDK retries** and `0.0%` error rate across broker restarts, PM/SM quorum loss & restore, active EN primary crash, fenced replacement PS reopen, cold object reads, delayed replies, stale deletes, and skewed SigV4 timestamps (`816.22 ms` p99 delayed timer lag; see [P9 qualification](../tests/sqs/sdk/README.md#p9-capacity-matrix)).
- **6-server × 4-client cloud benchmarks (`v0.33.0`, RF=3, TLS + SigV4, Rust `aws-sdk-sqs`):** Sustained up to **`68,003 msg/s`** (`66.4 MiB/s`, `1 KiB` 33/67 mixed pipeline, `S3` 24 ranges; **`39,621 msg/s`** on `JournalS3` 12 ranges) and **`163,952 msg/s`** (`160.1 MiB/s` send-only ingest, `S3` 24 ranges; **`98,241 msg/s`** on `JournalS3` 12 ranges) with **`0` errors** (see [docs/testing/profiling-sqs.md](testing/profiling-sqs.md)).

## Ordered Distributed KV & Partition Layer (WAS Model)

Inspired by the Windows Azure Storage (WAS) Partition Layer, Lake Stream layers an **ordered distributed KV engine** directly over its replicated Stream Layer and object storage so a single Lake Stream cluster serves both append-only message streams and mutable broker state:

```
  broker (MQTT state and SQS queues in separate tables)
       │
       ▼
  partition-client (PartitionClient + cached map + full-duplex multiplexed TCP lanes)
       ├── lookup / refresh ──────────────► Partition Manager (:7900)
       │                                      └── MySQL/OB OR OpenRaft + RocksDB
       ▼ (direct local or zero-copy FlatBuffers + aws-lc-rs HMAC TCP RPC)
  Partition Server (embedded, zero or more assigned ranges)
       ├── Range A (PartitionStore: SlateDB LSM + zero-linger group commit)
       └── Range B (PartitionStore: SlateDB LSM + zero-linger group commit)
              ├── private WAL stream (slatedb-wal) ──► ExtentNode(s) (JournalS3 / S3)
              └── per-range manifests & L0/compacted SSTs ──► S3 Object Storage
```

### Core Design

1. **Ordered Object Tables & Group-Local Atomicity (`partition-api`):**
   - Keys encode `(TableId, Namespace, PartitionKey, RowKey)` using fixed-width big-endian IDs and `0x00 0xFF` / `0x00 0x00` escaped variable-length `PartitionKey` bytes so lexicographic byte order matches logical tuple order without bisecting atomic groups.
   - All mutations in a `write_batch` (including `put_if_absent`, `compare_and_set`, `delete_if_version`, and absolute millisecond TTLs) must target a single `(TableId, Namespace, PartitionKey)` group; mixed groups are rejected before mutation. Every committed write atomically persists its rows, a monotonic range revision, and a group-local retry receipt (`b'I'` space, excluded from `b'D'` scans) keyed by operation UUID and SHA-256 input digest.
2. **Pipelined Zero-Linger Group Commit, `DeadGapIndex`, & Foyer Hybrid Cache (`partition-server`):**
   - Point `get`, `multi_get`, and `scan` execute lock-free directly against SlateDB `DurabilityLevel::Remote`, never stalling behind writes, backed by a shared host-level **Foyer `SplitCache`** (RAM metadata cache + RAM or RAM+local-SSD hybrid data-block cache with single-flight miss deduplication) and a universal linearizable **`DeadGapIndex`** (`dead_gaps.rs`) that fast-forwards prefix scans past provably-empty memtable tombstone spans on delete-heavy ordered queues (SQS `T/D/V/P/R`, MQTT `NS_INDEX`/`NS_SESSION`/`NS_WILL`).
   - Writes funnel into a per-range group-commit actor that submits immediately at QD=1 (0 µs linger), coalesces concurrent arrivals (up to 128 requests / 1 MiB WAL frame) into one atomic SlateDB `WriteBatch` and one `LakeWal` frame, and pipelines up to `partition.max_in_flight` (`1..=5`) concurrent WAL appends with strict in-wave CAS isolation (`staged_overlay`) and duplicate receipt deduplication (`staged_receipts`) — scaling to **62k+ writes/s** and **165k+ 80/20 R/W ops/s** across 3 hosts (see [docs/testing/profiling-kv.md](testing/profiling-kv.md)).
   - Configurable `partition.slatedb.*` (`SlateDbConfig`) exposes L0 SST size, `max_wal_flushes_before_l0_flush`, `l0_max_ssts`, `l0_max_ssts_per_key`, flush/compaction concurrency, and Foyer cache sizing; dirty-only periodic L0 memtable flushes (`HostConfig::l0_flush_interval_secs`, default `300s`, plus best-effort flush on graceful drain) advance `manifest.replay_after_wal_id` without writing empty SSTs on idle shards, enabling `slatedb-wal` to recover from `manifest.replay_after_wal_id + 1` and naturally interoperate with StreamManager's age-based retention (`trim_offset > 0` tolerated once flushed; premature truncation fails closed with `WalTruncated`).
3. **Zero-Copy Multiplexed Data Plane (`partition-api`, `partition-client`, `partition-server`):**
   - Warm requests require zero Partition Manager round trips. Local owners dispatch in-process through the same validation path; remote calls multiplex over pooled full-duplex TCP lanes (`MuxConn`) correlated by `exchange: Uuid`.
   - `FlatBufferBuilder::collapse()` reserves >=36 bytes of leading headroom so `[len: 4B][HMAC-SHA256: 32B]` (computed via `aws-lc-rs` SHA-NI/AVX2 & ARMv8 Crypto assembly) is written in-place with zero intermediate `Vec` copy; dominant single-value payloads decode zero-copy via `Bytes::slice_ref`; point `Get` dispatches inline on the PS reader loop; and cross-range `multi_get` fans out concurrently via `try_join_all`.
4. **Independent Control Plane & Controlled Handoff (`partition-manager`):**
   - Runs as a standalone multi-node binary backed by either MySQL / OceanBase or an independent OpenRaft + RocksDB group with transparent follower-to-leader forwarding.
   - The elected PM leader compares configured `[[tables]]` against the catalog before placement. Each missing table commits its ordered range cover, generation-specific bindings and WAL class/replication factor together. Identical layouts survive elections and restarts unchanged. Conflicts stop reconciliation rather than replacing storage. Raft voter initialization is independent of table bootstrap.
   - For configured tables, PM reserves capacity on a registered, ready PS with a fresh heartbeat and the exact committed WAL profile. First placement uses `Assign` at expected epoch zero; no route exists until `Ready`. An unclaimed initial assignment can be retargeted, but a claimed creator is a potential writer and requires fenced recovery. See the [PM configuration guide](../components/partition-manager/README.md#managed-table-layouts).
   - Embedded hosts enroll their bound PS endpoint through a cluster-scoped RPC with a fresh incarnation and session. The PM leader allocates increasing PS IDs, rejects live duplicates and checks the exact predecessor on replacement. Reusing an endpoint withdraws old routes atomically but preserves claimed writer identities. Even a sole broker must wait for grant expiry and pass both storage fences before serving again. [Restart procedure](../components/partition-manager/README.md#automatic-enrollment-and-restart).
   - One supervisor handles initial placement and recovery, with at most two concurrent loads per broker. A PS can accept placements before it owns any ranges. It rejects incompatible durability before claiming, then verifies the exact PM claim before touching storage. Broker TOML cannot specify hosted ranges or open modes.
   - An unclaimed retarget changes the token, not the epoch. Only the first claimant at epoch one may create, and only under an empty generation prefix with an exclusive provisioning marker. Later epochs require an existing manifest, matching marker, binding and WAL identity. A live claimant reports incomplete or conflicting storage as `Blocked`, keeping the range offline without consuming a recovery slot or repeatedly rotating writers. See [provisioning reconciliation](../components/partition-manager/README.md#interrupted-provisioning).
   - Each boot pins the predecessor and first observed revision across retries. Leader grace and the first heartbeat window overlap. Enrollment can reclaim expired registrations at other addresses only when no range references them; a durable revision watermark prevents delayed boots from reclaiming vacant addresses. PM keeps lifecycle receipts for the current range operation, not all prior restarts. A dynamic loader that loses the Ready response or grant read stays inactive until a fresh directory confirms its assignment and session.
   - Enforces at most one serving PS per range via local serving deadlines (`GRANT = 5s`) and a persisted conditional transition machine: planned moves execute `BeginMove -> Drain + L0 Flush -> Release -> Claim -> SM WAL Seal & Replay -> Ready`; **automatic PS failover** (enabled by default for `managed_failover = true` generations on `JournalS3` or intact `S3`, configurable via `[failover]` in `conf/partition-manager.toml`) runs a leader-only reconciler over session-scoped `PsHeartbeat`s -> `BeginFailover` -> `grant_expiry_wait_ms` (`6s`) wait -> `GrantFencing` -> SM durable `FenceWalWriter` (`writer_token` enforced on every ExtentNode append path, prohibiting silent `S3` RAM-wipe truncation) -> `RecordWalFence` -> conditional SlateDB `EpochClaim::AssignIfGreater` + `CompactorBuilder::with_expected_epoch` -> `Ready` (with automatic `RetargetPending` on unclaimed target crash or matching pre-claim rejection, and higher-token re-fencing on claimed loader failure); legacy/opted-out ranges (`managed_failover = false`) block abrupt takeover until explicit `ConfirmIsolation`. `RangeBalancer` emits guarded `BeginMove` plans with concurrency limits, cooldowns, sustained-sample gating, and failure-domain preference.

See [docs/plan/partition-layer.md](plan/partition-layer.md), [docs/plan/automatic-ps-failover.md](plan/automatic-ps-failover.md), and [docs/testing/profiling-kv.md](testing/profiling-kv.md) for the complete specification, qualification coverage, and 3-host cluster profiling results.

## Implementation Phases

### Phase 1: Rust Storage Service Foundation
- Rust project scaffolding (Cargo workspace, CI)
- Custom TCP protocol: frame codec, connection handler (Tokio)
- Extent data structure: lock-free pre-allocated arena with atomic cursors, seal state machine
- Stream abstraction: ordered extent list, active extent tracking
- Basic single-node operation (no replication yet): APPEND, READ, QUERY_OFFSET
- Unit tests for extent lifecycle and protocol codec

### Phase 2: Broadcast Replication
- Broadcast replication protocol: configurable RF (Primary broadcasts to all Secondaries in parallel)
- Quorum-based ACK: Primary waits for RF/2 secondary cumulative watermark ACKs before ACKing clients
- Deferred ACK mechanism: WatermarkHandler sends responses through per-connection channel when quorum advances
- Stream Manager-driven seal: 2-phase Prepare/Commit protocol — SM queries each Extent Node for committed offset (Prepare), computes quorum, broadcasts authoritative offset (Commit)
- Stream Manager eagerly registers the **Primary (`role = 0`) and all Secondaries (`role = 1..rf-1`)** in parallel via `RegisterExtent` (carrying the SM-assigned authoritative `start_offset`) before flipping `epoch_transition` to `ActivationState::Ready`. `ForwardInitExtent` is restricted strictly to within-epoch autonomous successor rollovers (`extent_id + 1`) on already-registered Secondaries and never creates streams or initializes new epochs. Missing/lost rollover init or any replication gap fails closed without mutation or Watermark (no replay) and quarantines that Secondary for the rest of the epoch; only a newer epoch registered via SM clears quarantine. Watermarks are tracked monotonically across extents within an epoch, and autonomous `UpdateExtentImmutable` + S3 flush are gated until write quorum covers the sealed extent.
- Stream Manager: extent allocation across nodes, seal orchestration
- Failure detection (heartbeat) and seal-and-new recovery
- MySQL metadata store (sqlx) for extent/stream/replica/node tables
- Integration tests with multi-node setup

### Phase 3: S3 Flush and Read
- S3 extent codec: v4 RocksDB-style SST format with byte-targeted `128 KiB` Data Blocks, 5-byte block trailers, dual sparse indices (`OffsetIndexBlock` + `TimeIndexBlock`), and a fixed 128-byte EOF footer (`zstd`/`lz4`/`none`)
- S3 Flusher: concurrent background task (`s3_flush_concurrency`, default 4) on Primary snapshots sealed extents lock-free via `stream.view()` (`ArcSwap<StreamView>`) and cached `ExtentShared::sealed_producer_state`, encodes off-lock via `tokio::task::spawn_blocking`, and uploads zero-copy `Bytes` via `object_store` with indefinite retry (exponential backoff capped at 30s, HEAD check on retry to skip if peer already uploaded). Flush completion routes `MarkExtentFlushed` / `ResumeDeferredSuccessor` through `StreamOps`. Also handles DR flush from SM.
- S3 multipart upload: objects above `s3_multipart_threshold` (default 64 MiB) are split into `s3_multipart_part_size` chunks (default 8 MiB) and uploaded concurrently (up to `s3_multipart_concurrency` parts in flight, default 8). Each part has independent retry with exponential backoff. On failure, uploaded parts are cleaned up via `abort_multipart_upload`.
- UpdateExtentFlushed RPC: uploader (Primary on normal flush, or Secondary on DR flush) → SM after successful upload (request-response with `UpdateExtentAck`); SM enforces strict `Immutable → Flushed` in MySQL
- ForwardFlushed RPC: Stream Manager → all alive replicas after committing `UpdateExtentFlushed` in MySQL (request-response with `ForwardFlushedAck` and bounded retries), enabling coordinated memory eviction across all replicas
- Per-stream StorageClass: S3 (immutable extents uploaded to S3, eviction only after flush) or Memory (no S3 upload, eviction on cache_extents limit)
- Two-stage S3/memory backpressure (`backpressure_failover_grace_secs`, default `10s`): when S3 flush is blocked (`cache_extents` full of unflushed extents) or node `max_memory_bytes` is reached, `ExtentFull` returns `SealOutcome::SealedOnly` (freezing the full extent as `Immutable`, emitting quorum-gated `UpdateExtentImmutable(new_extent_id=0)` → flush, and recording a timestamped `DeferredSuccessor`). In **Stage 1** (`elapsed < grace` and `consecutive_s3_flush_errors < 3`), appends receive `ErrorCode::ResourceExhausted (13)` so clients pace locally without triggering unnecessary SM epoch seals (and Primary S3 flush completion proactively wakes waiting streams via `try_resume_deferred_successors_after_flush`). In **Stage 2** (`elapsed >= grace`, `grace == 0`, or `consecutive_s3_flush_errors >= 3`), appends escalate to `ErrorCode::SealRequired (16)` to trigger `ClusterClient` → SM `seal-and-new` failover while `Heartbeat` reports `available_memory_bytes = 0` on S3-impaired nodes so `Allocator` prefers healthy peers.
- S3 Reader: range-read with bounded local LRU cache (`s3_reader.rs`)
- Flush triggers: size, time, node failure
- DR flush: SM detects stale sealed extents (Primary dead) and delegates all replicas to upload concurrently; immediate on fallback seal + periodic staleness scan catch-all
- Post-flush memory eviction
- Integration tests with PGSTY Silo (S3-compatible) container

### Phase 4: Stateless Unified Broker (`broker`: Kafka, Idempotent Producers, MQTT, & Exchange Forwarding)
- **Kafka Protocol (`components/protocol-kafka`)** (see [docs/plan/unified-broker-kafka.md](plan/unified-broker-kafka.md)): Stateless Apache Kafka TCP wire protocol (`ApiVersions` v0–v4, `Metadata` v0–v12, `InitProducerId` v0–v5, `Produce` v3–v12, `Fetch` v4–v13 with `< 1 ms` cross-broker `PartitionHwmAdvance` wakeup, `ListOffsets` v1–v9, `CreateTopics`/`DeleteTopics`/`DescribeConfigs`/`AlterConfigs`/`IncrementalAlterConfigs`, Classic Consumer Groups backed by Partition Manager authority + PS-KV immutable member payloads and 1-hop VIP coordinator forwarding, plus reusable `KafkaAdminClient`).
- **Native Primary `ExtentNode` Idempotent Producer Deduplication** (see [docs/plan/kafka-idempotent-producer.md](plan/kafka-idempotent-producer.md)):
  - `ProducerIdAllocator` (backed by Partition Manager `ReserveProducerBlock`) dispenses monotonic `producer_id >= 1000` in amortized 1,000-ID blocks on any stateless broker pod; `ProduceEnqueueGate` preserves per-connection TCP arrival order onto `StreamClient`'s FIFO writer without blocking 1-RTT pipelining.
  - Each `Stream` owns a `ProducerStateTable` (`components/common/src/producer_state.rs`, directly inside `StreamWriterState` with zero `Mutex` locking, caching sealed snapshots lock-free on `ExtentShared::sealed_producer_state`) retaining 5 recent batches per producer (`NUM_BATCHES_TO_RETAIN = 5`), modulo-`2^31` sequence wraparound (`i32::MAX -> 0`), KIP-360 client-side epoch bumps with a multi-epoch `prev_epochs` rollback stack, idle TTL + bounded cap eviction, and quorum-gated duplicate ACKs in `AckQueue` under `RF >= 2`.
  - Secondaries replicate sequence entries in lockstep via `Forward`/`ForwardBatch`; `SealExtentNodeResp` and `UpdateExtentImmutable` persist CRC32-protected `ProducerStateTable` snapshots to `stream.producer_state` (`ProducerStateUpdate::{Preserve, Replace}` fails closed on corrupt blobs and clears stale blobs on truncate-to-empty), `RegisterExtent` validates and hydrates all `Epoch + 1` replicas atomically, and S3 v4 SST `meta_block_handle` stores the extent-end snapshot (`decode_producer_state_meta_block`).
- **Stateless MQTT 3.1.1 / 5.0 & Exchange-Like Kafka Forwarding (`components/broker-core`, `components/protocol-mqtt`)** (see [docs/plan/unified-broker-mqtt.md](plan/unified-broker-mqtt.md), [docs/plan/mqtt-metadata.md](plan/mqtt-metadata.md), and [docs/plan/mqtt-exchange-forwarding-kafka.md](plan/mqtt-exchange-forwarding-kafka.md)):
  - Custom bounds-checked zero-copy MQTT 3.1.1 / 5.0 codec, `AdaptiveTrieGeneralization` (`ATG`) stream density control, two-tier broker-aggregated subscription routing over `BrokerMesh` with live-incarnation fencing and verified CRC32 anti-entropy snapshot sync, and Partition KV (`NS 1..=6`) stores for retained messages, Will bodies/progress, sessions, QoS 2 failover dedup, `$share` cursors, and discovery/wake indexes.
  - Bidirectional zero-bridge routing: 1:1 shared stream mapping (`home.room.23 <-> home/room/23`), exchange-like multi-filter MQTT -> Kafka forwarding (`mqtt.bindings`, `mqtt.partition.key`) managed via Kafka Admin APIs and `lsctl binding`, pipelined QoS 0 forwarding, and `< 1 ms` cross-broker `Fetch` wakeup.

### Phase 5: Financial-Grade Local Primary Journal (`StorageClass::JournalS3`) & Proactive Tail Reclamation
- Standalone `components/journal` crate with Linux `io_uring` `WriteFixed` + `O_DIRECT` + `RWF_DSYNC` reactor, dual ping-pong 4 KiB CRC32C superblocks, 4 KiB-aligned group-committed `JournalBatch` frames with SIMD `crc-fast` CRC32C, `PadWrap` wrap markers, and non-Linux portable fallback.
- Primary-only `AckQueue` gating (`min(quorum_offset, journal_durable_offset)`) with zero journal I/O on `Memory`/`S3` streams and Secondaries, `journal_enabled` node capability advertisement and allocator filtering, full-cluster simultaneous power-loss crash replay & reconciliation (`recovered_from_journal`).
- Eager `InitExtent`, durable successor publication, admission accounting and proactive high-watermark reclamation: relocate idle markers, seal and flush data, checkpoint before reuse.

### Phase 6: Ordered Distributed KV & WAS Partition Layer (`M1–M5`)
- `components/slatedb-wal`: Custom SlateDB WAL adapter backed by dedicated LakeStream streams (`JournalS3` / `S3`), writer fencing, producer keepalive, and recovery/replay from `manifest.replay_after_wal_id + 1` compatible with StreamManager age-based retention.
- `components/partition-api`, `components/partition-manager`, `components/partition-server`, `components/partition-client`: Ordered tuple keys, pluggable MySQL / OpenRaft+RocksDB Partition Manager with transparent leader forwarding, controlled range handoff & `ConfirmIsolation`, `RangeBalancer`, zero-linger group-committing `PartitionStore` with lock-free durable reads and dirty-only periodic L0 flushes, and full-duplex multiplexed zero-copy FlatBuffers + `aws-lc-rs` HMAC-SHA256 RPCs.
- Partition KV MQTT metadata stores (`components/protocol-mqtt/src/{retained,will,session_store,index_store}/`): Multi-range Partition KV (`NS 1..=6`) backing retained messages, Wills, sessions, shared cursors, and discovery/wake indexes, with streaming wildcard delivery and `Receive Maximum` backpressure, conditional expired cleanup, durable QoS 2 / retained-Will intents, Prometheus observability, and 3-host/5-host cluster qualification/profiling ([docs/testing/profiling-kv.md](testing/profiling-kv.md), [docs/testing/profiling-mqtt.md](testing/profiling-mqtt.md)).

### Phase 7: AWS SQS on the Unified Broker (`P0–P9`)
- **`components/protocol-sqs` & `components/broker-core/src/sqs_peer.rs`** (see [SQS queue isolation](#sqs-queue-isolation) and [docs/plan/protocol-sqs.md](plan/protocol-sqs.md)): Opt-in AWS SQS `2012-11-05` HTTPS listener (`:9324`) on `broker` implementing 18 actions across Standard, opt-in FIFO (`.fifo`), and opt-in DLQ redrive over JSON 1.0 and opt-in Query/XML, with cached-key SigV4 auth, `PolicyProvider`, HMAC receipt/pagination tokens, Linux `adjtimex` clock-skew guard, and independent `/readyz/sqs` admission.
- **Isolated KV + Private Stream Storage & Hot-Path Optimizations** (see [docs/plan/opt-sqs.md](plan/opt-sqs.md)): Dedicated PM-managed KV table `20` (`NS 0x5350/0x5351/0x5352`) and private `JournalS3`/`S3` (`RF >= 3`) payload streams, accelerated by single-hop HMAC-authenticated owner-broker forwarding (`SqsPeerRpc`), per-queue `QueueCoordinator` coalescing, atomic `SendMessageBatch`/`DeleteMessageBatch`, coalesced `multi_get` & contiguous `ExtentNode` reads, lock-split `ReceiveMessage`, plus `partition-server` pipelined group commit, `DeadGapIndex`, shared Foyer hybrid (RAM + SSD) cache, and `partition.slatedb.*` tuning.
- **Multi-SDK Qualification & Cloud Profiling**: Verified with unmodified AWS SDKs (Rust `aws-sdk-sqs`, Python Boto3, JS v3, Java v2, CLI v2), 6/6 isolated fault-recovery qualification (`91/91` reconciled, `0` retries), and 6-server × 4-client cloud benchmarks reaching `68k msg/s` mixed 1 KiB pipeline and `164k msg/s` send-only ingest ([docs/testing/profiling-sqs.md](testing/profiling-sqs.md)).

## Key Design Decisions

| Decision | Choice | Rationale |
|---|---|---|
| Process model | Dedicated Rust process | No GC pauses, zero-copy I/O, precise memory control, enforced architectural boundary |
| Implementation language | Rust (Tokio async runtime) | Deterministic memory, zero-cost abstractions, mature async ecosystem (`object_store`, `sqlx`) |
| RPC protocol | Length-field + FlatBuffers metadata + zero-copy bulk payload | Evolvable schema, verifier-backed safety, zero-copy broadcast forwarding |
| Object storage API | `object_store` (S3, GCS, Azure, Local FS, Memory) | Multi-cloud parity (AWS S3, Tencent COS, MinIO, GCS, Azure Blob) plus hermetic local/in-memory testing |
| Replication protocol | Broadcast replication with quorum ACK | O(1) hop latency (vs O(N) for chain), tolerates minority failures, simple parallel fan-out |
| Durability before S3 | Pure in-memory N-way (`S3`/`Memory`), plus opt-in Primary `io_uring` ring-buffer journal (`JournalS3`) with proactive 80% high-watermark tail reclamation | Low latency and zero local disk overhead by default; per-stream `JournalS3` delivers `RPO = 0` across simultaneous full-cluster power loss without cross-stream `RingFull` stalls (see [docs/plan/storage-class-journal-s3.md](plan/storage-class-journal-s3.md) and [docs/plan/journal-proactive-reclaim.md](plan/journal-proactive-reclaim.md)) |
| Stream concurrency | Stream-level pipelined group commit with leader election, lock-free arena with 4 KiB byte-sparse dual index (`SparseExtentIndex`) for floor-aligned variable-stride reads & timestamp lookups | Single active writer per stream eliminates cache-line bouncing; extent-full transition is inline (no re-election); followers delegate via channel; batch drain amortizes cost; no mutex on hot path |
| Stream Manager metadata store | Pluggable MySQL / OceanBase (`sqlx`) or embedded OpenRaft 0.10 + RocksDB (`raft`) | Supports both shared relational DB and zero-external-DB self-contained Raft metadata behind one `MetadataStore` facade |
| Stream Manager control model | Single-Leader + per-`StreamId` `StreamGate` + Kubernetes-style `ControllerManager` (`NodeController`, `StreamController`, `GcController`) | Eliminates intra-SM lock/lease races, makes `CreateStream` and `IsolateNode`/`UnisolateNode` purely declarative with zero rollback races, and isolates `CreateStream` placement from slow failovers (see [docs/plan/stream-manager-gate.md](plan/stream-manager-gate.md), [docs/plan/create-stream.md](plan/create-stream.md), [docs/plan/controller.md](plan/controller.md)) |
| Consistency model | Seal-and-new (WAS) | Separates consistency (sealed extent) from availability (new extent) |
| Seal-and-new readiness | SM eagerly registers Primary + all Secondaries in parallel via `RegisterExtent` (1 RTT) before `ActivationState::Ready`; `ForwardInitExtent` is within-epoch rollover only | Guarantees full replica RAM membership before writes start; eliminates `has_primary_state` and absent-stream `Ok(start_offset)` fabrication; skips `ForwardInitExtent` on the first write of each epoch |
| Autonomous lifecycle ordering | Local ~10 µs rollover + off-path `PendingSealBarrier` quorum gate + ACKed `UpdateExtentImmutable` / `UpdateExtentFlushed` / `ForwardFlushed` RPCs | Keeps append hot path untouched while guaranteeing every `Immutable`/`Flushed` MySQL row exists on a write quorum and enforces strict `Mutable → Immutable → Flushed` extent transitions while reserving `sealed` for epochs (`EpochSealed`, `epoch_sealed`, `SealRequired`; see [docs/plan/structural-simplication.md](plan/structural-simplication.md) and [docs/arch-comparison.md](arch-comparison.md)) |
| Idempotent producer deduplication | Native Primary `ExtentNode` `ProducerStateTable` (5-batch ring + `EntrySequenceMeta` in FlatBuffers) + `Seal-and-New` MySQL/`RegisterExtent` handoff | Keeps `broker` 100% stateless (zero VIP `Produce` forwarding or broker-failover seals), preserves 1-RTT pipelining and universal 16-byte arena/S3 framing, and adds zero steady-state latency overhead (see [docs/plan/kafka-idempotent-producer.md](plan/kafka-idempotent-producer.md)) |
| Unified Kafka & MQTT broker | Shared `Arc<BrokerContext>`, `AdaptiveTrieGeneralization` (`ATG`), broker-aggregated `ClusterSubRouter` + `BrokerMesh`, Partition KV MQTT stores (`RetainedStore`, `WillStore`, `SessionStore`, `IndexStore` across `NS 1..=6`), and Kafka `mqtt.bindings` exchange forwarding | Enables zero-bridge bidirectional Kafka <-> MQTT delivery (`< 1 ms` cross-broker wakeup), bounds LakeStream stream density for millions of MQTT topics, eliminates external KV infrastructure, and scales wildcard Retained, ClientID takeover, Persistent Sessions, `$share` cursors, and crash Will recovery across brokers (see [docs/plan/unified-broker-mqtt.md](plan/unified-broker-mqtt.md), [docs/plan/mqtt-metadata.md](plan/mqtt-metadata.md), [docs/plan/mqtt-exchange-forwarding-kafka.md](plan/mqtt-exchange-forwarding-kafka.md), and [docs/plan/partition-layer.md](plan/partition-layer.md)) |
| SQS queue state & owner-broker affinity | Dedicated Partition KV table `20` (`0x5350` directory, `0x5351` per-incarnation queue group, `0x5352` wake hints) + private `JournalS3`/`S3` (`RF >= 3`) payload streams + single-hop HMAC `SqsPeerRpc` forwarding to the queue range owner | Conditional KV publication and receipt/generation fencing eliminate cross-protocol coupling and external queue coordinators while single-hop owner-broker forwarding keeps hot-queue KV calls in-process on one `QueueCoordinator` (`> 99%` fewer CAS conflicts, up to `68k msg/s` mixed / `164k msg/s` send-only on 6 hosts; see [docs/plan/protocol-sqs.md](plan/protocol-sqs.md) and [docs/testing/profiling-sqs.md](testing/profiling-sqs.md)) |
| Ordered Distributed KV (Partition Layer) | WAS-style independent `PartitionManager` (MySQL or OpenRaft+RocksDB) + embedded `PartitionServer` (SlateDB per range over `slatedb-wal` + S3) with pipelined zero-linger group commit, universal `DeadGapIndex`, shared Foyer hybrid (RAM + SSD) cache, lock-free `DurabilityLevel::Remote` reads, dirty-only L0 flush, and zero-copy FlatBuffers + `aws-lc-rs` HMAC multiplexed RPCs | Serves both streaming and ordered transactional KV from one shared Lake Stream extent + S3 tier with zero warm PM round trips, single-group atomic CAS/receipts, controlled range handoff, tombstone-free queue scans, and `165k+` 80/20 R/W ops/s across 3 hosts (see [docs/plan/partition-layer.md](plan/partition-layer.md) and [docs/testing/profiling-kv.md](testing/profiling-kv.md)) |

## Related Documentation & Reference Papers

- **Guides & Operations**: [Getting Started](getting-started.md), [Admin CLI (`lsctl`)](lsctl.md), [SQS deployment runbook](../deploy/helm/lake-stream/SQS.md)
- **Design Plans (`docs/plan/`)**: [protocol-sqs.md](plan/protocol-sqs.md), [opt-sqs.md](plan/opt-sqs.md), [partition-layer.md](plan/partition-layer.md), [automatic-ps-failover.md](plan/automatic-ps-failover.md), [slatedb-wal.md](plan/slatedb-wal.md), [stream-manager-gate.md](plan/stream-manager-gate.md), [create-stream.md](plan/create-stream.md), [controller.md](plan/controller.md), [adaptive-capacity.md](plan/adaptive-capacity.md), [pipeline.md](plan/pipeline.md), [metadata.md](plan/metadata.md), [kafka-testing.md](plan/kafka-testing.md), [explicit-epoch-state-machine.md](plan/explicit-epoch-state-machine.md), [observability.md](plan/observability.md), [storage-class-journal-s3.md](plan/storage-class-journal-s3.md), [journal-proactive-reclaim.md](plan/journal-proactive-reclaim.md), [journal-s3-rpo.md](plan/journal-s3-rpo.md)
- **Verification & Test Reports (`docs/testing/`)**: [profiling-kafka-throughput.md](testing/profiling-kafka-throughput.md) ([history](testing/profiling-history.md)), [profiling-kv.md](testing/profiling-kv.md), [profiling-sqs.md](testing/profiling-sqs.md) ([history](testing/profiling-sqs-history.md)), [profiling-mqtt.md](testing/profiling-mqtt.md), [sla.md](testing/sla.md) ([history](testing/sla-history.md)), [chaos-testing.md](testing/chaos-testing.md) ([history](testing/chaos-testing-history.md)), [stream-density.md](testing/stream-density.md)
- **Reference Papers (`docs/papers/`)**: [windows-azure-storage.pdf](papers/windows-azure-storage.pdf) ([slides](papers/windows-azure-storage.pptx)), [fast23-li-qiang_more.pdf](papers/fast23-li-qiang_more.pdf), [fast21-pan.pdf](papers/fast21-pan.pdf), [TheTailAtScale.pdf](papers/TheTailAtScale.pdf), [memory-direct-reclaim-latency.pdf](papers/memory-direct-reclaim-latency.pdf), [memory-reclaim.pdf](papers/memory-reclaim.pdf)
- **Historical Archive (`docs/archive/`)**: [failover-latency.md](archive/failover-latency.md) and archived issue reviews

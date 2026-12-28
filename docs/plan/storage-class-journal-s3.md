# `StorageClass::JournalS3` with High-QD `io_uring` Group-Commit Ring-Buffer Journal

## Overview

Financial workloads require acknowledged records to survive **simultaneous full-cluster power loss** (or single-replica `RF = 1` restarts on EBS/NVMe) without sacrificing Lake Stream's lock-free data path on standard `S3` and `Memory` streams.

This plan introduces `StorageClass::JournalS3` (`2`), backed by a standalone workspace crate **`components/journal`** implementing a local block-device or preallocated-file **circular ring-buffer journal** driven by a dedicated Linux **`io_uring`** reactor thread (`WriteFixed` + `O_DIRECT` + `RWF_DSYNC`) at high queue depth (`journal_io_depth = 64` default):

- **Selective & Primary-only**: Only `StorageClass::JournalS3` streams write to the local journal, and **only on the Primary replica (`ROLE_PRIMARY`)**. Secondary replicas (`ROLE_SECONDARY`) continue replicating in RAM via `Forward` / `ForwardBatch` with zero local disk I/O.
- **Parallel durability & quorum ACK**: On Primary append, `io_uring` journal persistence and Secondary TCP replication run concurrently; `AckQueue` emits `AppendAck` / `AppendBatchAck` only when **both** `journal_durable_offset >= off` **and** Secondary RAM `quorum_offset >= off` (`RF = 1` waits for Primary disk durability only).
- **High-QD pipelined group-commit**: While up to `journal_io_depth` (`64`) 4 KiB-aligned `WriteFixed` (`RWF_DSYNC`) SQEs are simultaneously in flight across NVMe/EBS queues, newly arriving appends across all `JournalS3` Primary streams coalesce into the next free DMA slot and submit/reap via batched `io_uring_enter` calls — achieving group-commit batching at high load, zero artificial linger at `QD = 1`, and sustained `QD >= 32..64` under concurrency without separate `fsync` syscalls.
- **Full startup replay & epoch-fenced recovery**: Sealed `JournalS3` extents flush to S3 identically to `StorageClass::S3`, and ring-buffer tail space is reclaimed only once extents reach `Flushed` (or are deleted/superseded). On `ExtentNode` restart, valid journal batches since the superblock tail are replayed and reconciled against `StreamManager` — clamping any un-ACKed local tail if Secondaries already failed over, or recovering 100% of journaled data (`RPO = 0`) across `RF = 1` restarts and simultaneous full-cluster power outages.

## Architecture

```mermaid
flowchart LR
    subgraph enCrate [components/extent-node]
        Client["Client Append (JournalS3)"] --> WriterCell["Primary StreamWriterCell (stamp entries + SIMD CRC32)"]
        WriterCell -->|"enqueue PendingAck"| AckQ["AckQueue: min(journal_off, quorum_off)"]
        WriterCell -->|"Forward / ForwardBatch (if RF >= 2)"| SecRAM["Secondary ExtentNodes (RAM only)"]
        S3Flush["S3Flusher -> UpdateExtentFlushed"]
    end
    subgraph journalCrate [components/journal]
        Uring["en-journal-uring Thread (64 fixed O_DIRECT buffers)"] -->|"io_uring WriteFixed + RWF_DSYNC (QD up to 64)"| NVMe["Local NVMe / EBS Ring Buffer"]
        Tail["ExtentPinTracker + Ping-Pong Superblock"]
    end
    WriterCell -->|"JournalEngine::submit"| Uring
    NVMe -->|"CompletionSink (durable_lsn)"| AckQ
    SecRAM -->|"Watermark"| AckQ
    AckQ -->|"AppendAck"| Client
    S3Flush -->|"JournalEngine::unpin_extent"| Tail
```

## 1. End-to-End `StorageClass::JournalS3` Plumbing

- **[components/common/src/types.rs](../../components/common/src/types.rs)**:
  - Extend `StorageClass` with `JournalS3 = 2` and add `uses_s3(self) -> bool` (`matches!(self, Self::S3 | Self::JournalS3)`) and `uses_journal(self) -> bool` (`matches!(self, Self::JournalS3)`).
- **[components/rpc/flatbuffers/protocol.fbs](../../components/rpc/flatbuffers/protocol.fbs)** & **[components/rpc/src/frame/](../../components/rpc/src/frame/)**:
  - Add `JournalS3 = 2` to `enum StorageClass : ubyte`.
  - Add `journal_enabled: bool = false` on `Connect` / `NodeDetail` so `Allocator` places `JournalS3` Primaries only onto ExtentNodes configured with an active journal, and add `recovered_from_journal: bool = false` on `SealExtentNodeResp` for crash-recovery resolution.
- **S3 lifecycle & GC predicates (replace `== StorageClass::S3` / `!= StorageClass::S3` with `uses_s3()`)**:
  - Update [components/extent-node/src/stream.rs](../../components/extent-node/src/stream.rs), [components/extent-node/src/stream/inner.rs](../../components/extent-node/src/stream/inner.rs), [components/extent-node/src/stream/inspection.rs](../../components/extent-node/src/stream/inspection.rs), [components/extent-node/src/stream/lifecycle_and_seal.rs](../../components/extent-node/src/stream/lifecycle_and_seal.rs), [components/extent-node/src/stream/io.rs](../../components/extent-node/src/stream/io.rs), [components/extent-node/src/store/seal.rs](../../components/extent-node/src/store/seal.rs), and [components/extent-node/src/store/shutdown.rs](../../components/extent-node/src/store/shutdown.rs).
  - Update [components/stream-manager/src/store/seal_advance.rs](../../components/stream-manager/src/store/seal_advance.rs), [components/stream-manager/src/store/seal_phase2.rs](../../components/stream-manager/src/store/seal_phase2.rs), [components/stream-manager/src/metadata/raft/queries.rs](../../components/stream-manager/src/metadata/raft/queries.rs), and the MySQL queries filtering `s.storage_class = 0` (`s.storage_class IN (0, 2)`) in [components/stream-manager/src/metadata/mysql/mod.rs](../../components/stream-manager/src/metadata/mysql/mod.rs), [components/stream-manager/src/metadata/mysql/streams.rs](../../components/stream-manager/src/metadata/mysql/streams.rs), [components/stream-manager/src/metadata/mysql/nodes.rs](../../components/stream-manager/src/metadata/mysql/nodes.rs), [components/stream-manager/src/metadata/mysql/discovery.rs](../../components/stream-manager/src/metadata/mysql/discovery.rs), and [components/stream-manager/src/metadata/mysql/node_metrics_and_lease.rs](../../components/stream-manager/src/metadata/mysql/node_metrics_and_lease.rs).
- **Kafka Broker & CLI**:
  - [components/protocol-kafka/src/handlers/admin.rs](../../components/protocol-kafka/src/handlers/admin.rs) & [components/broker-core/src/config.rs](../../components/broker-core/src/config.rs): Support per-topic Kafka `CreateTopics` config `storage.class` (`"s3"` | `"memory"` | `"journal_s3"`) alongside `default_storage_class = 0 | 1 | 2`.
  - [src/bin/lsctl/output.rs](../../src/bin/lsctl/output.rs): Render `JournalS3` in stream descriptions.

## 2. Standalone Journal Crate (`components/journal`)

Add `"components/journal"` to `[workspace] members` in [Cargo.toml](../../Cargo.toml), with `components/journal/Cargo.toml` (`name = "journal"`) depending only on `common`, `bytes`, `crc32c`, `crossbeam-channel`, `nix`, `quanta`, `smallvec`, `snafu`, `log`, and Linux-gated `io-uring = "0.7"` — keeping `O_DIRECT` DMA buffers, `io_uring` lifetimes, on-disk encoding, and isolated unit/bench targets decoupled from `extent-node`, Tokio networking, and S3:

- **`components/journal/src/lib.rs` — Clean Engine & Callback Boundary**:
  - Expose `JournalConfig`, `JournalEngine<C: CompletionSink>`, `JournalRecord`, `JournalStats` (lock-free atomics scraped by `extent-node` metrics), and `open_and_replay(config, sink) -> Result<(JournalEngine<C>, Vec<ReplayedBatch>), JournalError>`.
  - `pub trait CompletionSink: Send + Sync + 'static`: invoked by the reactor thread (`on_stream_durable(stream_id, epoch, extent_id, max_offset)` and `on_fatal_io_error(&JournalError)`) as contiguous `durable_lsn` advances, keeping `components/journal` completely unaware of `Stream` or `AckQueue`.
- **`components/journal/src/format.rs` — Crash-safe, torn-write-proof ring layout (supports raw block devices `/dev/nvme*` via `BLKGETSIZE64` and preallocated files via `fallocate`)**:
  - **Blocks 0 & 1 (`[0 .. 8 KiB)`): Dual Ping-Pong 4 KiB Superblocks**:
    - `magic = b"LSJRNL01"`, `version = 1`, `block_size = 4096`, `ring_data_offset = 8192`, `ring_data_bytes`, `superblock_seq: u64`, `tail_lsn: u64`, `crc32c: u32`.
    - Monotonic 64-bit byte `lsn` maps to `ring_data_offset + (lsn % ring_data_bytes)`. If a batch would straddle the physical end of the ring, emit a 4 KiB-aligned `PadWrap` header to the physical end and place the batch contiguously at `ring_data_offset` so every `WriteFixed` SQE is a single contiguous write.
  - **4 KiB-Aligned `JournalBatch` Frames (`[8 KiB .. end)`)**:
    - 32-byte `BatchHeader`: `magic = 0x4C53_4A42`, **`batch_lsn: u64`** (detects stale previous-lap sectors on out-of-order high-QD crashes), `payload_bytes: u32`, `aligned_bytes: u32`, `record_count: u32`, **`payload_crc32c: u32`** (detects multi-sector torn writes), `header_crc32c: u32`.
    - Records inside a batch:
      - `InitExtent`: `(stream_id, epoch, extent_id, start_offset, timestamp_type, policy, rf)`
      - `AppendEntries`: `(stream_id, epoch, extent_id, start_offset, start_byte_pos, entry_count, offset_span, producer_seqs, raw_stamped_arena_bytes: Bytes)` — zero-copy slice of the already-stamped 16-byte-header arena bytes from `ExtentWriter` (`0` re-serialization or re-hashing).
      - `SealExtent`: `(stream_id, epoch, extent_id, start_offset, end_offset, first_ts, max_ts, producer_state_blob)`.
- **`components/journal/src/uring_engine.rs` — Dedicated `en-journal-uring` Reactor Thread**:
  - Add `io-uring = "0.7"` under `[target.'cfg(target_os = "linux")'.dependencies]` in `components/journal/Cargo.toml` (with a portable `pwrite` + `fdatasync` backend in `portable_engine.rs` for non-Linux targets, and automatic fallback from `O_DIRECT` to buffered + `RWF_DSYNC` when tests run on `tmpfs`).
  - Pre-allocate `journal_io_depth` (default `64`) 4 KiB-aligned DMA buffers of `journal_max_batch_bytes` (default `1028 KiB`) and register them via `io_uring` `register_buffers` + `register_files`.
  - Work-conserving loop: drain queued `JournalOp`s from a lock-free channel into free DMA buffer slots, pack each batch, submit `opcode::WriteFixed` SQEs with **`rw_flags(libc::RWF_DSYNC)`** (single-command media durability without separate `fsync` SQEs), and batch submit + reap via `submit_and_wait`.
  - **Contiguous `durable_lsn` prefix watermark**: Out-of-order NVMe CQEs mark individual `[batch_lsn, end_lsn)` slots complete, advancing `durable_lsn` contiguously so no batch is ever acknowledged past an un-persisted hole. Each newly contiguous batch invokes `CompletionSink::on_stream_durable`.
- **`components/journal/src/tracker.rs` & `replay.rs` — Per-Extent LSN Reclamation, Backpressure & Scanner**:
  - Track `(first_lsn, last_lsn)` per active/sealed `(StreamId, ExtentId)` in a `BTreeMap` ordered by `first_lsn`.
  - Expose `unpin_extent(stream_id, extent_id)` and `unpin_stream(stream_id)` — called by `extent-node` only when `mark_extent_flushed` (after SM `UpdateExtentFlushed` ACK or `ForwardFlushed`), `handle_delete_stream`, or startup epoch-truncation confirms durability/obsolescence — advancing `tail_lsn` and periodically writing the ping-pong superblock.
  - Enforce ring-buffer headroom: expose `utilization_ratio()` (for proactive seal/flush at `85%`), and reject new `JournalS3` appends with `JournalError::RingFull` -> `ErrorCode::ResourceExhausted` if `write_head_lsn - tail_lsn + needed > ring_data_bytes` (fail-closed; never overwrites un-flushed data, and never affects `S3` / `Memory` streams).

## 3. Primary Append & `AckQueue` Coordination

- **[components/extent-node/src/ack_queue.rs](../../components/extent-node/src/ack_queue.rs)** & **[components/extent-node/src/ack_queue/consumer.rs](../../components/extent-node/src/ack_queue/consumer.rs)**:
  - Add `requires_journal: bool` and `journal_offset: u64` (`journal_offset_atomic: AtomicU64`, `AckCtrl::JournalDurable { epoch, extent_id, offset }`).
  - Generalize `effective_committed_offset` to `min(rep_quorum_offset_or_max, journal_offset_or_max)`:
    - `S3` / `Memory` (`requires_journal = false`): unchanged zero-overhead path.
    - `JournalS3` (`RF = 1`, `required_acks = 0`): drains `PendingAck`s as soon as `journal_offset >= assigned_offset`.
    - `JournalS3` (`RF >= 2`, `required_acks >= 1`): drains `PendingAck`s and `PendingSealBarrier`s once **both** `journal_offset` and `quorum_offset` cover `assigned_offset`.
- **Primary append & lifecycle hooks**:
  - [components/extent-node/src/store/register.rs](../../components/extent-node/src/store/register.rs) & [components/extent-node/src/store/append/rollover.rs](../../components/extent-node/src/store/append/rollover.rs): On `ROLE_PRIMARY` `JournalS3` registration/rollover, reject if local journal is unconfigured/impaired, and enqueue `JournalOp::InitExtent` / `SealExtent`.
  - [components/extent-node/src/store/append.rs](../../components/extent-node/src/store/append.rs), [components/extent-node/src/store/append/drain.rs](../../components/extent-node/src/store/append/drain.rs), & [components/extent-node/src/store/append/raw_batch.rs](../../components/extent-node/src/store/append/raw_batch.rs): For `JournalS3` Primaries (including `RF = 1`), route `PendingAck` through `AckQueue` (`requires_journal = true`), submit the committed arena slice (`writer.committed_slice(first_bp, end_bp)`) to `JournalEngine` in parallel with `DownstreamPool` `Forward`/`ForwardBatch`, and gate idempotent duplicate fast-ACKs on `effective_committed_offset`.
  - [components/extent-node/src/store/forward.rs](../../components/extent-node/src/store/forward.rs): Leave untouched for `JournalS3` — Secondaries never write to the local journal.

## 4. Startup Replay & Epoch-Fenced Recovery

- **Local Replay on `ExtentNode::start` ([components/extent-node/src/lib.rs](../../components/extent-node/src/lib.rs) + `components/journal/src/replay.rs`)**:
  - Before binding the TCP listener or sending `Connect` to `StreamManager`, call `journal::open_and_replay`, reading the latest valid ping-pong superblock and scanning forward from `tail_lsn` in 4 KiB steps while `header.batch_lsn == scan_lsn` and `payload_crc32c` matches.
  - Apply the returned `ReplayedBatch` stream into `ExtentNodeStore` as fenced (`epoch_sealed = true`, `ExtentState::Immutable`, `recovered_from_journal = true`) replicas with their original `(first_lsn, last_lsn)` pins restored in `JournalEngine`.
- **`StreamManager` Seal Resolution ([components/stream-manager/src/store/seal_resolution.rs](../../components/stream-manager/src/store/seal_resolution.rs))**:
  - When Phase 1 `SealExtentNodePrepare` receives `SealExtentNodeResp { recovered_from_journal: true, .. }` from a restarted Primary:
    - For **`RF == 1`**: accept the Primary's journal-recovered `end_offset` and predecessors directly (`RPO = 0`), commit `Epoch(E + 1)`, and deliver Phase 2 `SealExtentNodeCommit` so the Primary flushes recovered extents to S3.
    - For **`RF >= 2`**: probe Secondary seal quorum first — if surviving Secondaries hold live RAM quorum (single-node Primary crash/fast-restart), use the Secondary quorum `end_offset` and clamp any un-replicated Primary journal tail via Phase 2 `SealExtentNodeCommit`; if Secondary quorum is unavailable because **all replicas rebooted** (full-cluster power loss), fall back to the Primary's `recovered_from_journal` response (`RPO = 0`) and flush to S3!
- **Post-`Connect` Reconciliation for Already-Advanced Epochs (`ExtentNode`)**:
  - Spawn a one-shot background task after `Connect` that queries `DescribeStream` for each `recovered_from_journal` stream: if `StreamManager` already advanced past `recovered_epoch` during the node's downtime, clamp/drop any un-committed tail above SM's sealed `end_offset`, unpin extents already marked `Flushed` in SM, and enqueue any still-`Immutable` extents to `S3Flusher` (`check_exists_before_put = true`).

## 5. Configuration, Observability & Verification Plan

- **Configuration & Helm**:
  - Add `journal_path`, `journal_size_bytes` (`10 GiB` default for files; `0` = full block device), `journal_io_depth` (`64`), `journal_max_batch_bytes` (`1028 KiB`), and `journal_direct_io` (`true`) to [components/common/src/config.rs](../../components/common/src/config.rs), [conf/extent-node.toml](../../conf/extent-node.toml), [deploy/helm/lake-stream/values.yaml](../../deploy/helm/lake-stream/values.yaml), and [deploy/helm/lake-stream/templates/configmap-en.yaml](../../deploy/helm/lake-stream/templates/configmap-en.yaml).
  - Export Prometheus & OTLP metrics (`en_journal_writes_total`, `en_journal_bytes_written_total`, `en_journal_batches_total`, `en_journal_inflight_io`, `en_journal_used_bytes`, `en_journal_capacity_bytes`, `en_journal_sync_duration_us`) in [components/extent-node/src/metrics/](../../components/extent-node/src/metrics/).
- **Tests & Benchmarks**:
  - **Isolated crate unit tests (`components/journal/src/tests.rs`, `cargo test -p journal`)**:
    - 64-way concurrent high-QD `io_uring` group-commit submission, out-of-order CQE prefix durability, ring wrap-around (`PadWrap`), stale previous-lap `batch_lsn` rejection, multi-sector torn-write CRC32C rejection, extent unpin tail reclamation, and `JournalError::RingFull` backpressure.
  - **Integration tests (`tests/journal_s3_durability.rs`)**:
    - Verify `Memory` and `S3` streams write `0` bytes to the journal, and `JournalS3` Secondaries write `0` bytes to their journals.
    - `RF = 1` `JournalS3` abrupt Primary drop + restart with same journal file -> 100% ACKed records recovered, readable, and flushed to S3 (`RPO = 0`).
    - `RF = 3` `JournalS3` simultaneous full-cluster (all 3 ENs) abrupt drop + restart -> 100% ACKed records recovered from Primary journal and flushed to S3 (`RPO = 0`).
    - `RF = 3` `JournalS3` single-Primary crash with un-forwarded local journal tail -> Secondary failover seals at quorum offset, and restarting Primary truncates its un-ACKed tail cleanly without split-brain or corruption.
  - **Benchmark (`components/journal/benches/journal_uring.rs` + cluster harness)**:
    - Measure standalone `journal` crate and 3-node `JournalS3` IOPS / MB/s and p99 latency across `QD = 1..64` on `/data` NVMe (`tx-3node`).

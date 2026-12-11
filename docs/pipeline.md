# Lock-Free Single-Writer Stream Pipeline Across `extent-node`

## Design Principles & Clean-Slate Refactoring

Because the project is in active development, **code cleanliness, maintainability, and hot-path mechanical sympathy take priority over backward compatibility**:

- **True single-writer discipline all the way:** Every operation that mutates a `Stream` — Primary `Append` / `AppendBatch` / `FLAG_SYSTEM_TICK`, Secondary `Forward` / `ForwardBatch` / `ForwardInitExtent` / `ForwardChecksum` / `ForwardFlushed`, StreamManager control ops (`SealPrepare`, `SealCommit`, `RegisterExtent`, `FenceStaleEpoch`, `Delete`), S3 flush completion, idle TTL eviction, standby arena installation, and shutdown sealing — executes exclusively through the per-stream `in_flight` pipeline.
- **Zero per-stream locks (`0` `Mutex`, `0` `RwLock`):** Delete `Mutex<StreamWriters>`, `RwLock<StreamInner>`, `Mutex<ProducerStateTable>`, `Stream::barrier_writers()`, and `AckQueue`'s `Mutex<AckQueueInner>`. No legacy lock-based shims remain.
- **Zero-RMW reader snapshots:** Readers (`Read`, `QueryOffset`, `LookupTimestamp`, `ReportExtents`, metrics, `s3_flusher`) and Primary replication fan-out (`send_forward_with_init`, `trim_offset`, `deferred_successor`) read a single immutable `ArcSwap<StreamView>` snapshot without dirtying any shared cache line.
- **Zero-alloc uncontended fast path:** When `in_flight == 0` (`>99.99%` of Secondary replication frames and idle control ops), the caller acquires the single-writer token directly on its stack without allocating a `oneshot` channel or pushing to a queue.

```mermaid
flowchart LR
    subgraph mutators [All Stream Mutators]
        PA["Primary Append / AppendBatch / Tick"]
        SF["Secondary Forward / Init / Checksum / Flushed"]
        ADM["SM Control: SealPrepare / Commit / Register / Delete"]
        BG["Background: InstallStandby / S3Flushed / TtlEvict / Shutdown"]
    end

    subgraph pipeline [Per-Stream Lock-Free Single-Writer Pipeline]
        IF["in_flight AtomicU64 (0 -> N fast inline, >0 queue)"]
        ARX["admin_rx (Priority: Control & Housekeeping)"]
        JRX["job_rx (FIFO: PrimaryAppend & SecondaryForward)"]
        WC["StreamWriterCell (UnsafeCell of StreamWriterState)"]
    end

    subgraph state [Zero-Lock Stream State]
        EW["ExtentWriter Vec + extent_pool VecDeque"]
        PS["ProducerStateTable (owned by single writer)"]
        SV["ArcSwap of StreamView (extents, role, downstream_txs, evicted, trim_offset)"]
        AQ["Lock-Free AckQueue (Atomic watermarks + flat-combining drainer)"]
    end

    PA --> IF
    SF --> IF
    ADM --> IF
    BG --> IF
    IF -->|"prev > 0"| ARX
    IF -->|"prev > 0"| JRX
    IF -->|"prev == 0 or drain"| WC
    ARX --> WC
    JRX --> WC
    WC --> EW
    WC --> PS
    WC -->|"publish on lifecycle change"| SV
    PA -->|"enqueue PendingAck"| AQ
    RD["Concurrent Readers (Read / QueryOffset / Metrics / Flusher)"] -->|"0-RMW load"| SV
    RD -->|"Atomic load"| AQ
```

---

## 1. Root Cause Analysis (From `pipeline_append` Profiling)

Comparing `f31a094` (`375k` peak / `362k` steady), `1c336d3` (`360k` peak / `345k` steady), and `9bdba48` (`363k` peak / `356k` steady, dropping to `334k` after `100s`) under `perf record -g` revealed four concrete bottlenecks:

1. **Incomplete single-writer boundary forced three per-stream locks to remain:**
   - Secondary `Forward*`, `maybe_prealloc_standby`, `s3_flusher` (`mark_extent_flushed` / `try_resume_deferred_successors_after_flush`), and `evict_expired_flushed_extents` mutated `Stream` outside `in_flight`, requiring `Mutex<StreamWriters>`, `RwLock<StreamInner>`, `Mutex<ProducerStateTable>`, and `Stream::barrier_writers()`.
2. **Hidden `RwLock::read()` storms on the Primary hot path:**
   - Every Primary append/batch acquired `Stream::inner.read()` **3 to 5 times** (`trim_offset()`, `has_deferred_successor()`, `classify_immutable_append_error()`, `has_secondaries()`, and `send_forward_with_init()`), plus `writers.lock()` once — executing **8 to 12 shared-cache-line atomic RMWs** per batch and contending with `Read` / `system_tick` / `maybe_prealloc_standby` (`0.74%` CPU in `parking_lot::RawMutex::lock_slow`).
3. **Lock contention on `AckQueue`:**
   - `AckQueue::committed_end_offset` locked `Mutex<AckQueueInner>` on every `RF >= 2` Primary `Read` / `QueryOffset`, and the 100ms `ack_sweeper` contended on `AckQueue::inner` against `downstream_reader_inline`.
4. **Per-header scalar CRC32 & transient-reference `256 MiB` arena `munmap`:**
   - `DeferredAppendBatch::append_entry_deferred` called `write_entry_and_hash` per entry, feeding each 16-byte header separately into `crc32fast` (falling back from 128-byte PCLMULQDQ SIMD folding to scalar byte hashing) instead of hashing the contiguous batch slice once in `publish_deferred`.
   - `evict_oldest_extents_to` checked `evicted_writer.can_recycle()` only at the instant of eviction. Whenever an in-flight `ForwardBatch` zero-copy `Bytes` slice or reader handle briefly held a reference, a `256 MiB` arena was permanently dropped (`munmap`ped) instead of pooled, triggering fresh `256 MiB` `mmap` + 65,536 minor page faults (`0.57%` CPU in `do_user_addr_fault`).

---

## 2. Token-Gated `StreamWriterCell` (`UnsafeCell<StreamWriterState>`)

Create [`components/extent-node/src/stream/pipeline.rs`](../components/extent-node/src/stream/pipeline.rs) to encapsulate `in_flight: AtomicU64` and `UnsafeCell<StreamWriterState>` in one ~100-line module with a minimal, auditable `unsafe` boundary:

- **`StreamWriterState` owns all mutable per-stream writer state:**
  - `writers: Vec<ExtentWriter>` (`!Sync` exclusive arena/index writers)
  - `extent_pool: VecDeque<ExtentWriter>` (recycled and standby pre-allocated arenas)
  - `producer_state: ProducerStateTable` (idempotent producer sequence/dedup state)
  - Mutable shadow of lifecycle fields (`next_extent_id`, `next_extent_capacity`, `evicted_history`, `deferred_successor`, etc.) used to publish `StreamView`.
- **Memory-ordering & exclusivity invariants (`LeaderGuard`):**
  - `StreamWriterCell` keeps `in_flight` and `UnsafeCell<StreamWriterState>` private.
  - Only the caller that transitions `in_flight` from `0 -> delta` (`Ordering::Acquire`) receives a `LeaderGuard`.
  - `&mut StreamWriterState` is borrowed strictly from `&mut LeaderGuard` inside synchronous scopes and is **never** held across `.await` points (such as `tokio::task::yield_now().await` while spinning for a follower's channel push).
  - Releasing leadership (`fetch_sub(processed, Ordering::Release)`) establishes `Release -> Acquire` happens-before with the next leader's `0 -> delta` acquisition.
  - `#[cfg(debug_assertions)] borrowed: AtomicBool` inside `StreamWriterCell` panics immediately on any overlapping mutable borrow in tests.
  - `LeaderGuard::drop` spawns a detached Tokio drain task if an async connection task is ever aborted mid-leadership (`JoinSet::abort_all`), guaranteeing `in_flight` always drains to `0` and queued `StreamOps` never hang.
- **Lock-free pool gauges & producer snapshots:**
  - `Stream` maintains `pool_extents: AtomicU64` and `arena_pool_bytes: AtomicU64` (`Ordering::Relaxed`), updated by the single writer whenever `extent_pool` changes, so `Stream::allocated_arena_bytes` and `Stream::resource_stats` execute in `0 ns` without touching `StreamWriterState`.
  - `Stream` maintains `has_producers: AtomicBool` (`false` until an idempotent sequence or `RegisterExtent` producer snapshot arrives). When sealing an extent while `has_producers` is `true`, the single writer caches `sealed_producer_state: OnceLock<Option<Bytes>>` on `ExtentShared` (and on `PendingSealBarrier`), allowing `complete_quorum_seal`, `s3_flusher`, `reconcile_unflushed_extents`, and `shutdown` to read sealed snapshots lock-free (using `StreamOps::CaptureProducerSnapshot` only for partial DR uploads at unsealed offsets when `has_producers` is `true`).

---

## 3. Unified `ArcSwap<StreamView>` (Deleting `RwLock<StreamInner>`)

Replace `RwLock<StreamInner>` and `ArcSwap<StreamRoleState>` in [`components/extent-node/src/stream.rs`](../components/extent-node/src/stream.rs) with a single `ArcSwap<StreamView>` published exclusively by the `in_flight` single writer:

```rust
pub(crate) struct StreamView {
    pub epoch: Epoch,
    pub sealed_epoch: u64,
    pub replica: Option<Arc<ReplicaInfo>>,
    pub extents: SmallVec<[Extent; 8]>,
    pub downstream_txs: SmallVec<[DownstreamSender; 4]>,
    pub evicted: Arc<EvictedHistory>,
    pub trim_offset: u64,
    pub storage_class: StorageClass,
    pub timestamp_type: TimestampType,
    pub min_extent_capacity: u32,
    pub max_extent_capacity: u32,
    pub next_extent_capacity: u32,
    pub growth_factor: u8,
    pub max_extents: usize,
    pub enable_extent_pool: bool,
    pub active_extent_created_at: Option<Instant>,
    pub deferred_successor: Option<DeferredSuccessor>,
}
```

- **Single-load Primary & Reader fast paths:**
  - [`components/extent-node/src/store/append.rs`](../components/extent-node/src/store/append.rs), [`components/extent-node/src/store/append/raw_batch.rs`](../components/extent-node/src/store/append/raw_batch.rs), and [`components/extent-node/src/store/append/append_batch_inner.rs`](../components/extent-node/src/store/append/append_batch_inner.rs) load `let view = stream.view();` **once** (`0` atomic RMWs) to obtain `role`, `trim_offset`, `max_extent_capacity`, `deferred_successor`, and `&view.downstream_txs` for `send_forward_with_init`.
  - [`components/extent-node/src/stream/inspection.rs`](../components/extent-node/src/stream/inspection.rs) (`snapshot_for_read`, `report_extents`, `resource_stats`, `should_idle_shrink`, `should_time_based_flush`) and [`components/extent-node/src/store/read.rs`](../components/extent-node/src/store/read.rs) read one consistent `StreamView` snapshot with zero `RwLock` cache-line contention.
- **Allocation-time `can_recycle()` for zero-fault `256 MiB` arena reuse:**
  - On eviction in [`components/extent-node/src/stream/inner.rs`](../components/extent-node/src/stream/inner.rs), swap and drop the old `Arc<StreamView>` *before* pooling so `StreamView`'s `Extent` reader handle is already dropped.
  - Push same-capacity evicted `ExtentWriter`s into `extent_pool` (up to pool cap `2`) even if a transient external `Bytes` slice / `StreamView` guard is still alive at the instant of eviction, and evaluate `ExtentWriter::can_recycle()` when popping from `extent_pool` in `take_or_alloc_extent` (dropping unrecyclable entries only when `ArenaBudget` requires reclamation or on `IdleShrink`/TTL eviction).

---

## 4. Routing Secondary Replication & Housekeeping Through `in_flight`

### Secondary Replication (`Forward*`)
Update [`components/extent-node/src/store/forward.rs`](../components/extent-node/src/store/forward.rs) and [`components/extent-node/src/store/types.rs`](../components/extent-node/src/store/types.rs):

- Make `handle_forward`, `handle_forward_batch`, `handle_forward_batch_frame`, `handle_forward_init_extent`, `handle_forward_checksum`, and `handle_forward_flushed` `async fn` entering `stream`'s `in_flight` pipeline (`RequestHandler::handle_frame` and `RequestHandler::handle_forward_batch` in [`components/extent-node/src/store/mod.rs`](../components/extent-node/src/store/mod.rs) are already `async`).
- **Inline fast path (`prev == 0`):** Because `DownstreamPool` routes each `stream_id` to a deterministic TCP shard (`stream_id % conns_per_peer`), `in_flight` is `0` on `>99.99%` of Secondary replication frames. The connection task acquires `LeaderGuard` and applies the replication frame synchronously on its own stack with **zero `oneshot` allocation and zero channel push**, then decrements `in_flight` and drains if an admin op arrived concurrently.
- **Contended path (`prev > 0`):** Enqueues `StreamJob::Forward(ForwardJob)` onto `job_tx` and awaits `oneshot::Receiver<Option<Frame>>`. Because `admin_rx` is drained in Phase 2a ahead of `job_rx` (Phase 2b), `SealExtentNodePrepare` fences the epoch immediately ahead of queued forwards, while all Secondary replication frames preserve strict FIFO order (`ForwardInitExtent -> Forward/ForwardBatch -> ForwardChecksum -> ForwardFlushed`).
- Delete `Stream::barrier_writers()` from [`components/extent-node/src/stream/io.rs`](../components/extent-node/src/stream/io.rs) and [`components/extent-node/src/store/seal.rs`](../components/extent-node/src/store/seal.rs).

### Control, Background, & Shutdown Operations (`StreamOps`)
- **Zero-alloc inline `submit_stream_op`:** Check `in_flight` (`0 -> 1`) before constructing `oneshot::channel()` so uncontended `StreamOps` execute inline without heap allocation.
- **`StreamOps::InstallStandby { spare: ExtentWriter }`:** `maybe_prealloc_standby` keeps `ExtentWriter::with_capacity_and_budget` on `tokio::task::spawn_blocking` (keeping `mmap` off async workers), then submits `InstallStandby` into the stream pipeline via `rt_handle.spawn`.
- **`StreamOps::MarkExtentFlushed` & `StreamOps::ResumeDeferredSuccessor`:** Invoked by [`components/extent-node/src/s3_flusher.rs`](../components/extent-node/src/s3_flusher.rs) after S3 upload completes (and inline during `ForwardFlushed`).
- **`StreamOps::EvictExpiredFlushed { ttl }`:** [`components/extent-node/src/store/mod.rs`](../components/extent-node/src/store/mod.rs) pre-checks `stream.view()` lock-free (`extents.first()` S3 + `is_flushed()` + age `>= ttl`) and only submits `EvictExpiredFlushed` when an extent is actually eligible for eviction.
- **Shutdown sealing:** Route shutdown seal/promote helpers in [`components/extent-node/src/store/shutdown.rs`](../components/extent-node/src/store/shutdown.rs) through `submit_stream_op`.

---

## 5. Lock-Free `AckQueue` & `DownstreamPool`

- **Lock-free `AckQueue` ([`components/extent-node/src/ack_queue.rs`](../components/extent-node/src/ack_queue.rs)):**
  - Store per-secondary `(extent_id, offset)` in atomic slots (`[AtomicU64; MAX_SECONDARIES]`) and maintain `quorum_offset: AtomicU64` (`u64::MAX` = none) so `AckQueue::committed_end_offset(epoch)` on `Read` / `QueryOffset` is a single wait-free atomic load, and concurrent `RF = 3` secondary watermark readers update disjoint slots without contention.
  - Replace `Mutex<AckQueueInner>` with a flat-combining `drainer_in_flight: AtomicU64` + `UnsafeCell<AckQueueConsumer>` + `ctrl_rx` (`Activate`, `Deactivate`, `RegisterBarrier`, `AttachDeferredSuccessor`). When a second watermark reader or the 100ms `ack_sweeper` arrives while a drainer is already active (`prev > 0`), it returns immediately without blocking.
  - Hoist `quorum_offset` outside the inner `pending.pop_front()` loop in `drain_quorum`.
- **Lock-free `DownstreamPool` ([`components/extent-node/src/downstream.rs`](../components/extent-node/src/downstream.rs)):**
  - Replace `Mutex<HashMap<(String, usize), WriterHandle>>` with `ArcSwap<HashMap<(String, usize), WriterHandle>>` (plus a cold creation guard only when spawning a brand-new `(peer, shard)` writer task) so `stats()` and steady-state lookups are lock-free.

---

## 6. Hot-Path SIMD CRC32 & File Modularization (< 1,000 Lines)

- **Single-pass PCLMULQDQ SIMD CRC32 for coalesced single appends:**
  - In [`components/extent-node/src/extent/write.rs`](../components/extent-node/src/extent/write.rs), record `start_bytes` on `DeferredAppendBatch`, write entries in `append_entry_deferred` via `arena_writer.write_entry` (no per-16B-header `hasher.update`), and call `arena_writer.update_hasher_from_written(&self.reader.arena, batch.start_bytes as usize, (batch.pending_bytes - batch.start_bytes) as usize)` once in `publish_deferred`.
  - Add `ArenaWriter::write_stamped_entry` in [`components/extent-node/src/extent/arena.rs`](../components/extent-node/src/extent/arena.rs) so `LogAppendTime` `append_entries_batch_prevalidated` writes the stamped 16-byte header directly into the arena without an intermediate stack copy.
- **Keep every module under 1,000 lines:**
  - Split [`components/extent-node/src/store/append/drain_and_seal.rs`](../components/extent-node/src/store/append/drain_and_seal.rs) into `drain.rs` (pipeline execution & follower batch draining) and `rollover.rs` (`seal_and_create*`, `complete_quorum_seal`, `deferred_successor`).
  - Keep [`components/extent-node/src/stream/lifecycle_and_seal.rs`](../components/extent-node/src/stream/lifecycle_and_seal.rs) and [`components/extent-node/src/extent/write.rs`](../components/extent-node/src/extent/write.rs) under 1,000 lines.

---

## 7. Implementation & Verification Checklist

1. **Core lock-free `Stream` (`StreamWriterCell` + `ArcSwap<StreamView>`):**
   - Implement `stream/pipeline.rs`, migrate `Stream` methods and standalone unit-test helpers, and delete `Mutex<StreamWriters>`, `RwLock<StreamInner>`, and `Mutex<ProducerStateTable>`.
2. **Unified `in_flight` mutators:**
   - Route Secondary `Forward*` (`StreamJob::Forward`), `InstallStandby`, `MarkExtentFlushed`, `ResumeDeferredSuccessor`, `EvictExpiredFlushed`, and shutdown seal helpers through `in_flight`; remove `barrier_writers()`.
3. **Lock-free `AckQueue` & `DownstreamPool` + SIMD CRC32 / recycling fixes:**
   - Refactor `ack_queue.rs` and `downstream.rs`; apply contiguous `DeferredAppendBatch` CRC32, `write_stamped_entry`, and allocation-time `can_recycle()`.
4. **Correctness & lint gates:**
   - Confirm zero `Mutex` / `RwLock` on `Stream` and `AckQueue`.
   - Pass `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D warnings`, and `cargo test --workspace`.
5. **Performance regression verification:**
   - Run `RUST_LOG=WARN cargo bench --bench pipeline_append` (120s) + `perf record` on `tx.dev` and compare against `f31a094` (`~362k-375k ops/s`, `0` errors, `0` `RawMutex::lock_slow`, no `do_user_addr_fault` churn, no drop after `100s`).
   - Rebuild and redeploy release binaries to `tx.dev`, `tx2.dev`, and `tx3.dev` (MySQL + per-host Silo) and re-run `docs/profiling.md` Section 7 (`RF=3` S3 matrix) and Section 9 multi-partition cells (`RF=3 1x1`, `RF=3 1x10`, `RF=2 10x1`).

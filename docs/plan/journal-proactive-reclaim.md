# Proactive Seal-and-Flush Before Ring-Buffer Wrap (`JournalS3`)

## Overview

In `components/journal` (`2a2de2a`), the durability safety invariant already holds (fail-closed `JournalError::RingFull` prevents overwriting unflushed data), but there is no proactive trigger to flush quiet `JournalS3` streams pinning the tail (`tail_lsn`) before hot streams wrap the ring. At `150–1,000 MB/s`, a `2–10 GiB` ring wraps faster than default/tuned `flush_interval_secs` (`60–600 s`, or disabled `0`), causing cross-stream `ErrorCode::ResourceExhausted` stalls.

This plan wires proactive tail reclamation across `components/journal` and `components/extent-node` with zero new pointer complexity:

1. **Lazy `InitExtent` on first append**: Stop writing `InitExtent` on empty `RegisterExtent` / rollover; emit `InitExtent` lazily alongside the first `AppendEntries` for each extent so empty/idle `JournalS3` streams never pin `tail_lsn`.
2. **High-watermark reclaim discovery in `components/journal`**: Track a reclaim horizon (`reclaim_high_watermark = 80%` of `ring_data_bytes` by default) in `ExtentPinTracker`, emit pinned tail `(StreamId, ExtentId)` targets with a per-extent cooldown via `CompletionSink::on_reclaim_needed`, and account for in-channel queued bytes in `check_writable`.
3. **Non-blocking `SealReason::JournalReclaim` worker in `components/extent-node`**: Handle every signaled `(StreamId, ExtentId)` off the `en-journal-uring` reactor thread — sealing non-empty `Mutable` extents, re-enqueuing `Immutable` extents to `S3Flusher`, or directly unpinning already-`Flushed`/absent extents so `tail_lsn` always advances ahead of `write_index`.

## Architecture

```mermaid
flowchart LR
    Hot["Hot JournalS3 Streams (filling ring >= 80%)"] --> Reactor["en-journal-uring Reactor"]
    Reactor -->|"used >= high_watermark"| Tracker["ExtentPinTracker::collect_reclaim_candidates(horizon, cooldown)"]
    Tracker -->|"CompletionSink::on_reclaim_needed (non-blocking try_send)"| Worker["ExtentNode Reclaim Task"]
    Worker -->|"Mutable extent"| Seal["SealReason::JournalReclaim -> Rollover + UpdateExtentSealed"]
    Worker -->|"Immutable extent"| Flush["S3Flusher (re-enqueue if idle)"]
    Worker -->|"Flushed / Absent"| Unpin["JournalEngine::unpin_extent"]
    Seal --> Flush
    Flush -->|"UpdateExtentFlushed ACK"| Unpin
    Unpin -->|"advance tail_lsn + ping-pong superblock"| Reactor
```

## 1. High-Watermark Reclaim Signaling & Exact Queue Accounting (`components/journal`)

- **[components/journal/src/tracker.rs](../../components/journal/src/tracker.rs)**:
  - Add per-pin `last_reclaim_notified: Option<quanta::Instant>` and `collect_reclaim_candidates(&mut self, reclaim_before_lsn: u64, now: Instant, cooldown: Duration, max_items: usize) -> Vec<(StreamId, ExtentId)>` iterating `by_first_lsn` in ascending `first_lsn` order while `first_lsn < reclaim_before_lsn` and skipping entries notified within `cooldown` (default `2 s`).
- **[components/journal/src/lib.rs](../../components/journal/src/lib.rs)**:
  - Add a defaulted method to `CompletionSink` (preserving backward compatibility for existing sinks/tests):
    ```rust
    fn on_reclaim_needed(&self, _extents: &[(StreamId, ExtentId)]) {}
    ```
  - Add `queued_bytes: Arc<AtomicU64>` (incremented on `submit()`, decremented when popped by the reactor) so `check_writable` and `submit` account for bytes waiting in the MPSC channel (`used + queued_bytes + safety_needed <= ring_data_bytes`).
  - Add `reclaim_high_watermark_ratio: f64` (`0.80` default) to `JournalConfig`.
- **[components/journal/src/uring_engine.rs](../../components/journal/src/uring_engine.rs)** & **[components/journal/src/portable_engine.rs](../../components/journal/src/portable_engine.rs)**:
  - After advancing `next_write_lsn` on each batch (and whenever `RingFull` is encountered inside the reactor), compute `high_water = (ring_bytes as f64 * reclaim_high_watermark_ratio) as u64`.
  - When `next_write_lsn.saturating_sub(tail_lsn) >= high_water`, set `reclaim_horizon = next_write_lsn.saturating_sub(ring_bytes - reserve_target)` (targeting `~30%` free ring headroom so `tail_lsn` advances smoothly ahead of `write_index`), call `tracker.collect_reclaim_candidates(reclaim_horizon, now, cooldown, 32)`, and invoke `sink.on_reclaim_needed(&targets)`.

## 2. Lazy `InitExtent` & Non-Blocking Reclaim Handler (`components/extent-node`)

- **Lazy `InitExtent` on first append**:
  - Add `journal_init_emitted: AtomicBool` on `Extent` ([components/extent-node/src/extent.rs](../../components/extent-node/src/extent.rs)) with `take_needs_journal_init() -> bool` (`!swap(true, AcqRel)`).
  - Remove eager `InitExtent` emission on empty `RegisterExtent` ([components/extent-node/src/store/register.rs](../../components/extent-node/src/store/register.rs)) and empty successor creation in `seal_and_create_on_stream` ([components/extent-node/src/store/append/rollover.rs](../../components/extent-node/src/store/append/rollover.rs)).
  - In Primary `JournalS3` append paths ([components/extent-node/src/store/append.rs](../../components/extent-node/src/store/append.rs), [components/extent-node/src/store/append/drain.rs](../../components/extent-node/src/store/append/drain.rs), [components/extent-node/src/store/append/raw_batch.rs](../../components/extent-node/src/store/append/raw_batch.rs)), when `ext.take_needs_journal_init()` is `true`, submit `JournalRecord::InitExtent` immediately before `JournalRecord::AppendEntries` (packed into the same group-commit batch). Result: empty `JournalS3` extents write `0` bytes and never pin the ring.
- **`SealReason::JournalReclaim` & Reclaim Worker**:
  - Add `SealReason::JournalReclaim` in [components/extent-node/src/stream.rs](../../components/extent-node/src/stream.rs), handling it alongside `SealReason::TimeBasedFlush` in [components/extent-node/src/stream/lifecycle_and_seal.rs](../../components/extent-node/src/stream/lifecycle_and_seal.rs) (keeps `next_extent_capacity` unchanged, bypasses `flush_interval` age check in [components/extent-node/src/store/append/rollover.rs](../../components/extent-node/src/store/append/rollover.rs)).
  - Add a bounded `reclaim_tx: OnceLock<mpsc::Sender<(StreamId, ExtentId)>>` (capacity `1024`) on `ExtentNodeStore` ([components/extent-node/src/store/mod.rs](../../components/extent-node/src/store/mod.rs)) and implement `CompletionSink::on_reclaim_needed` via non-blocking `try_send` so `en-journal-uring` never blocks.
  - Spawn a lightweight Tokio worker in [components/extent-node/src/lib.rs](../../components/extent-node/src/lib.rs) (when `journal_path` is non-empty, terminated via `shutdown_tx`) that processes each `(stream_id, extent_id)`:
    - Stream or extent absent, or extent already `Flushed` -> `store.unpin_journal_extent(stream_id, extent_id)`.
    - Extent is `Mutable` and non-empty -> submit `SealReason::JournalReclaim` via `submit_stream_op_inline`, then call `dispatch_seal_outcome(stream_id, &outcome)`.
    - Extent is `Immutable` (not yet `Flushed`) -> call `store.reconcile_unflushed_extents()` so it is guaranteed queued in `S3Flusher`.
  - Add counter `en_journal_reclaim_triggers_total` to Prometheus/OTLP metrics ([components/extent-node/src/metrics.rs](../../components/extent-node/src/metrics.rs), `prometheus.rs`, `otlp.rs`).

## 3. Verification Plan

- **Unit tests ([components/journal/src/tests.rs](../../components/journal/src/tests.rs))**:
  - Verify `collect_reclaim_candidates` returns oldest pinned `(StreamId, ExtentId)` in `first_lsn` order, respects cooldown deduplication, and fires `CompletionSink::on_reclaim_needed` once ring utilization crosses `80%`.
  - Verify `queued_bytes` accounting in `check_writable` prevents over-queueing beyond ring capacity.
- **End-to-end integration test ([tests/journal_s3_durability.rs](../../tests/journal_s3_durability.rs))**:
  - Configure a small `4 MiB` `JournalS3` ring with `flush_interval_secs = 0` (time-based flush completely disabled).
  - Create quiet `JournalS3` Stream A (writes 5 records at `lsn = 0`, then stays completely idle) and hot `JournalS3` Stream B (writes `> 10 MiB`, wrapping the `4 MiB` ring `> 2.5x`).
  - Assert Stream A is proactively sealed and flushed to S3 (`ExtentState::Flushed`), Stream B completes with **`0` `ResourceExhausted` errors**, and after abrupt node crash + restart **100% of Stream A and Stream B records are readable (`RPO = 0`)**.
- Run `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test -p journal -p extent-node`, and `cargo test --test journal_s3_durability`.

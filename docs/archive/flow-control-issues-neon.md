# Code Review Issues (`feat/flow-control`)

Reviewed commits since `b7f38cc1e8d438035daa258741fad0d25741fec2`:
- `c524c90055f82edd82c3db838e13b414c70a21f2` — `feat(extent-node): apply downstream backpressure before append`
- `2542596a5433e4665d50e9e8fc802ad62d752a94` — `feat: flow-control v2`
- `df0fe397498126cff98fac4224f69a593866a417` — `feat: flow-control v1`

---

## High — Blocking Issues

### 1. Existing unit test fails deterministically (`drain_follower_jobs_caps_coalesced_forward_batch_wire_size`)
- **Location:** `components/extent-node/src/store/tests/replication_and_concurrency.rs:998-1057`
- **Issue:** Running `cargo test --locked --lib -p extent-node` fails deterministically (both in full suite and isolated): `expected 5 x 3 MiB follower jobs to split into bounded ForwardBatch chunks`, observing only 2 `ForwardBatch` frames (`Offset(0)` and `Offset(2)`) instead of 3. The test pushes 5 × 3 MiB (15 MiB) follower jobs into `DownstreamSender::test_channel(64)` with nothing draining `fwd_rx` until after `drain_follower_jobs` returns. Run 1 queues 6 MiB, Run 2 reserves +6 MiB (crossing the 8 MiB `BACKLOG_BYTES` threshold and arming `high_since`), and in debug builds Run 2's 6 MiB copy + CRC32 exceeds `JITTER_GRACE` (10 ms). Run 3 then observes `throttled == true` and denies job 4 (`Offset(4)`).
- **Fix:** Spawn a concurrent collector task on `fwd_rx` that drains `QueuedFrame`s immediately via `into_frame()` during `drain_follower_jobs`, then encodes and verifies frame bounds after draining completes.

### 2. `seal_and_create_on_stream` reserves permits before checking epoch/role/state — masks `EpochSealed` as `ResourceExhausted`
- **Location:** `components/extent-node/src/store/append/rollover.rs:16-43`, `components/extent-node/src/store/mod.rs:421`
- **Issue:** `seal_and_create_on_stream` calls `Fanout::reserve` before checking `view.is_epoch_sealed(epoch)`, `view.primary_replica_at(epoch).is_none()`, `active.state() != ExtentState::Mutable`, or tick thresholds (`IdleShrink` / `TimeBasedFlush`). When a secondary stalls (filling its downstream queue) and StreamManager seals the epoch to fail over, a concurrent `ExtentFull` append hits `SealOutcome::DownstreamBusy` instead of `SealOutcome::Skipped`. Callers in `append.rs`, `append_batch_inner.rs`, and `drain.rs` then return `ErrorCode::ResourceExhausted` instead of `ErrorCode::EpochSealed`, preventing clients from immediately refreshing metadata off the fenced primary. Skipped tick seals also spuriously increment `en_downstream_denials_total`.
- **Fix:** Extract `seal_reason_due()` and verify epoch, primary role, mutable active extent state, and tick thresholds before calling `Fanout::reserve`. Update `handle_journal_reclaim` to explicitly skip both `SealOutcome::Skipped` and `SealOutcome::DownstreamBusy`. Add regression test `sealed_epoch_does_not_return_downstream_busy_or_increment_denials`.

---

## Medium — Correctness & Ordering

### 3. Post-rollover retry loop and multi-job drain do not preserve the denied-suffix invariant
- **Locations:** `components/extent-node/src/store/append/append_batch_inner.rs:848-888`, `components/extent-node/src/store/append/drain.rs:196-415`, `components/extent-node/src/store/append.rs`, `components/extent-node/src/store/append/raw_batch.rs`
- **Issue:** Both `append_batch_inner.rs` and `drain.rs` stop and refuse the remaining suffix on an admission denial inside their primary coalescing loops so later entries cannot overtake a denied head. Two sibling paths did not preserve this:
  - In `append_batch_inner.rs` (post-rollover retry loop over `failed_frames[cursor..]`), each frame invoked `do_append_and_respond` without stopping on downstream denial. Immediately after rollover enqueues `ForwardChecksum`, if `ff0` is denied (requiring `init + data`) and the writer drains `ForwardChecksum` or `ff1` is smaller, `ff1` could execute — overtaking `ff0` for non-idempotent writes or returning `OutOfOrderSequence` (Kafka code 45) for idempotent producers.
  - In `drain.rs` (`process_drained_append_batch`), when a `drain_single_append_run` denied a suffix or an `AppendBatch` job (`entry_count > 0`) was denied, the outer loop continued processing subsequent runs and `AppendBatch` jobs in `batch`.
- **Fix:** Replace the `bool` `extent_full` return value with `AppendOutcome::{Completed, ExtentFull, DownstreamDenied}` (and `DrainRunOutcome` for `drain_single_append_run`). On `DownstreamDenied`, fail the remaining suffix with `admission_error` and break immediately. Add regression test `post_rollover_batch_and_drain_denial_do_not_let_suffix_overtake_head`.

---

## Low — Performance, Metrics & Documentation

### 4. Stale dangling commit SHA (`2185617`) in `docs/plan/replication-flow-control.md`
- **Location:** `docs/plan/replication-flow-control.md` (lines 7, 9, 61, 273, 390, 396, 435)
- **Issue:** The design doc cites `2185617` in 7 places; `2185617` is a dangling pre-amend object not reachable from `HEAD` (`c524c90`), so it will not exist after push/merge.
- **Fix:** Replace `2185617` references with reachable history / branch references and update §9.2 with the added regression tests.

### 5. Per-frame mutex acquisition inside `downstream_writer_task` `writev` batch loop
- **Location:** `components/extent-node/src/downstream.rs:474-483`
- **Issue:** `downstream_writer_task` called `take_with_bytes()` on each dequeued frame inside the `MAX_WRITEV_BATCH` (up to 256) loop, acquiring `usage.lock()` (and potentially calling `Instant::now()` twice via `Usage::release`) up to 256 times per `writev` batch.
- **Fix:** Add `QueuedFrame::take_for_batch()` and call `usage.lock().release(pending_frames.len(), 0)` once per drained `writev` batch.

### 6. Stale Prometheus `HELP` description for `en_downstream_dropped_frames_total`
- **Location:** `components/extent-node/src/metrics/prometheus.rs:281`
- **Issue:** The `HELP` string still stated *"Replication frames dropped because DownstreamPool channel frame or byte budget was full."*, whereas after this change the counter only records failed terminal checksum fan-outs (`record_control_drop`), while normal backpressure denials are exported under `en_downstream_denials_total`.
- **Fix:** Update the `HELP` text to *"Dropped downstream replication frames (e.g. failed terminal checksum fan-out)."*.

---

# Follow-Up Code Review Issues (`b7f38cc1..cf606be`)

Reviewed commits since `b7f38cc1e8d438035daa258741fad0d25741fec2` through `cf606be` (adding `297cce0`, `6d7f4c3`, and `cf606be`).

---

## Medium — Correctness & Contract

### 7. Sequenced `handle_append_batch` fallback breaks backpressure denial ordering
- **Location:** `components/extent-node/src/store/mod.rs:1628-1645`, `components/extent-node/src/store/append.rs`
- **Issue:** Routing batches containing `sequence.is_enabled()` `Append` frames through `for frame in frames { self.handle_append(...) }` lost `AppendOutcome::DownstreamDenied` propagation. When a head frame was denied with `ResourceExhausted`, subsequent frames in the same batch still executed: a smaller non-sequenced or different-producer suffix could overtake the denied head, and a consecutive batch from the same idempotent producer hit `check_producer_sequence_with_state` and failed with `OutOfOrderSequence` (Kafka 45) / `UnknownProducerId` (Kafka 59) instead of `ResourceExhausted`.
- **Fix:** Add `handle_append_with_outcome` returning `(Option<Frame>, AppendOutcome)` (propagating `DownstreamDenied` across direct writes, `SealOutcome::DownstreamBusy`, and post-rollover retries). Track denied `StreamId`s in `handle_append_batch`'s fallback loop and immediately emit `admission_error` for remaining same-stream frames. Add regression test `sequenced_handle_append_batch_denial_stops_later_frames`.

### 8. `do_append_and_respond_with_replica` reserves journal capacity before `max_cap` preflight check
- **Location:** `components/extent-node/src/store/append.rs:721-764`
- **Issue:** On `JournalS3`, `reserve_journal_bytes` ran before checking `ENTRY_HEADER_SIZE + payload_len > max_cap` (unlike `raw_batch.rs`, `append_batch_inner.rs`, and `drain.rs`). An intrinsically oversized single `Append` arriving while the journal ring was full or unconfigured returned retriable `ErrorCode::ResourceExhausted` instead of `ErrorCode::PayloadTooLarge`.
- **Fix:** Move the `max_cap` check (with `saturating_add`) above `reserve_journal_bytes`. Add regression test `oversized_single_append_on_journal_s3_returns_payload_too_large_before_journal`.

---

## Low — Invariants, Cleanup & Observability

### 9. Stale `rollover_floor` retained when post-rollover `AppendBatch` retry still hits `ExtentFull`
- **Locations:** `components/extent-node/src/store/append.rs:459-475`, `components/extent-node/src/store/append/drain.rs:426-441`
- **Issue:** `raw_batch.rs` sets `state.require_framed_append(eff_payload.len())` on `StorageError::ExtentFull`. If a post-rollover retry returned `AppendOutcome::ExtentFull` again, callers rejected the request with `PayloadTooLarge` without clearing `state.rollover_floor`.
- **Fix:** Call `state.require_framed_append(0)` when rejecting a post-rollover `ExtentFull` retry with `PayloadTooLarge`.

### 10. Coalesced `reserve_forward` upper-bound estimate includes invalid oversized entries
- **Locations:** `components/extent-node/src/store/append/append_batch_inner.rs:325-336`, `components/extent-node/src/store/append/drain.rs:658-668`
- **Issue:** Summing all remaining frames/jobs in the one-shot `reserve_forward` closure included trailing invalid entries exceeding `max_cap` (or `offset_span == 0`), which could falsely deny a valid head entry under tight shard byte budget or transiently inflate `usage.bytes`.
- **Fix:** Exclude frames/jobs exceeding `max_cap` (or `offset_span == 0`) from the reservation byte estimate. Add regression test `coalesced_batch_reserve_forward_ignores_oversized_invalid_suffix`.

### 11. Direct `handle_append_batch` callers lack an `offset_span` `u32` overflow guard
- **Locations:** `components/extent-node/src/store/mod.rs:1628-1635`, `components/extent-node/src/store/append/append_batch_inner.rs:395`
- **Issue:** Unlike `server/src/handler.rs` and `drain.rs`, `handle_append_batch` did not guard `frames` against `offset_span` sum exceeding `u32::MAX`, allowing `append_batch_inner` to emit a saturated `ForwardBatch.offset_span`.
- **Fix:** Add `try_fold(0u32, |acc, frame| acc.checked_add(frame.offset_span())).is_none()` to `handle_append_batch`'s fallback condition and assert the invariant in `handle_append_batch_inner`. Add regression test `handle_append_batch_guards_offset_span_u32_overflow`.

### 12. Unreachable producer-sequence dead code in `handle_append_batch_inner` and `drain_single_append_run`
- **Locations:** `components/extent-node/src/store/append/append_batch_inner.rs`, `components/extent-node/src/store/append/drain.rs`
- **Issue:** After `cf606be` excluded all `sequence.is_enabled()` frames/jobs from both coalesced paths, per-entry sequence checking, duplicate ACK handling, and sequence-vector forwarding inside both functions were unreachable dead code.
- **Fix:** Remove the dead sequence branches in `handle_append_batch_inner` and `drain_single_append_run`, enforce `!sequence.is_enabled()` with `debug_assert!`, and update `post_rollover_batch_and_drain_denial_do_not_let_suffix_overtake_head` to exercise `handle_append_batch_inner` with non-sequenced frames.

### 13. Minor observability & metrics issues
- **Locations:** `components/extent-node/src/downstream.rs:289-297`, `components/extent-node/src/store/append/raw_batch.rs:322,545`
- **Issues:**
  - `DownstreamPool::stats()` read `usage.throttled` without calling `usage.refresh()`, so an idle stalled shard stayed unreported until the next `reserve()` or `release()`.
  - `raw_batch.rs` incremented `idempotent_duplicates_total` before `try_write` on `PrefixDuplicate`, double-counting when the new suffix triggered an `ExtentFull` rollover retry.
- **Fixes:** Call `usage.refresh()` in `DownstreamPool::stats()` (verified by `stats_refreshes_throttled_gauge_on_stalled_shard`) and move `record_idempotent_duplicate()` for `PrefixDuplicate` to post-commit alongside `record_primary_append`.

---

# Performance Optimization Issues (`52181fa+`)

Identified during flow-control hot-path performance review after `cf606be` and `acc52e0`.

---

## High — Throughput & Contention Overhead

### 14. Default idempotent Kafka `Append` bursts bypassed EN-side `ForwardBatch` coalescing
- **Locations:** `components/extent-node/src/store/mod.rs:1628-1635`, `components/extent-node/src/store/append/append_batch_inner.rs`, `components/extent-node/src/store/append/drain.rs`
- **Issue:** After `cf606be` removed client-side auto-coalescing and routed single Kafka `RecordBatch`es as `VariableHeader::Append { sequence }`, excluding `sequence.is_enabled()` frames from `handle_append_batch_inner` and `drain_single_append_run` forced every pipelined idempotent Kafka `Produce` batch through 1× `handle_append` → 1× `Fanout::reserve` → 1× `Forward` → 1× `Watermark`, multiplying flow-control admissions and frame occupancy (`BACKLOG_FRAMES = 1,024`) by up to 16–64×.
- **Fix:** Add `ProducerBatchOverlay` (`SmallVec<[(i64, ProducerStateEntry); 4]>`) in `components/common/src/producer_state.rs` and re-enable sequenced `Append` coalescing in `handle_append_batch_inner` and `drain_single_append_run` with strict FIFO response merging and fail-closed in-turn duplicate handling on journal error. Add regression test `sequenced_appends_coalesce_into_single_forward_batch_with_in_turn_dedup`.

### 15. Per-frame `Arc<Mutex<Usage>>` clone/drop in `QueuedFrame` caused cache-line bouncing
- **Locations:** `components/extent-node/src/downstream.rs:64-109`, `components/extent-node/src/downstream/admission.rs:144-149`
- **Issue:** Every `QueuedFrame` embedded `usage: Arc<Mutex<Usage>>`, causing `Fanout::send` (`Arc::clone`) and `WriteBatchGuard::take` (`Arc::drop`) to execute up to 512 cross-core atomic RMWs per 256-frame `writev` batch on the same 64-byte cache line as `Mutex<Usage>`.
- **Fix:** Introduce `DownstreamReceiver` owning `Arc<ShardAccounting>` (draining unread frames in one bulk release on `Drop`) and shrink `QueuedFrame` to `{ frame: Frame, bytes: usize }` with no `Arc`, no `Option`, and no `Drop` implementation.

### 16. Healthy-path `reserve()` and `downstream_writer_task` acquired `Mutex<Usage>` on every operation
- **Locations:** `components/extent-node/src/downstream/admission.rs`, `components/extent-node/src/downstream.rs`
- **Issue:** Even on completely healthy, unthrottled shards (`bytes < 8 MiB`, `frames < 1,024`), every `DownstreamSender::reserve()` locked `Mutex<Usage>` and every `writev` batch locked it twice (`release_frames()` + `WriteBatchGuard::drop`), driving the +90.5% / +24.5% shared-channel contention overhead in Series C.
- **Fix:** Derive exact occupied frames lock-free from Tokio's `tx.max_capacity() - tx.capacity()` (removing duplicate `Usage.frames` and `WriteBatchGuard::release_frames()`) and pack `bytes` + `SLOW_PATH_BIT` into one cache-line-aligned `AtomicU64` (`ShardAccounting::packed_bytes`). Healthy `reserve()` and `release_bytes()` run lock-free with zero mutexes and zero `Instant::now()` calls, while grace/throttle/idle-oversize transitions serialize under `Mutex<PressureState>`. Add concurrency regression test `healthy_fast_path_stays_lock_free_and_reconciles_under_concurrency`.

---

## Medium — Adjacent Hot-Path Allocations & Scans

### 17. Per-append `ReplicaInfo::clone()` (`Vec<String>`) and redundant drain byte scan
- **Locations:** `components/extent-node/src/store/types.rs`, `components/extent-node/src/store/append.rs`, `components/extent-node/src/store/append/raw_batch.rs`, `components/extent-node/src/store/append/drain.rs`
- **Issue:**
  - `handle_append`, `do_append_and_respond`, `do_append_raw_batch_and_respond`, `handle_append_batch_inner`, and `drain.rs` cloned `ReplicaInfo` (heap-allocating `replica_addrs: Vec<String>` + peer `String`s) even though Primary write paths only read `extent_id` and `replication_factor`.
  - `drain_single_append_run` rescanned `jobs[job_idx..]` inside `reserve_forward` even though `process_drained_append_batch` had just walked the same slice to form the coalesced run (`opt-flow-control.md` P1-B).
- **Fix:** Add `Copy` `PrimaryWriteReplica { extent_id, replication_factor }` via `ReplicaInfo::write_replica()` for zero-allocation hot-path appends, and accumulate valid framed bytes during `drain.rs`'s existing run-formation loop so `reserve_forward` runs in O(1).

---

# Review Issues on `220a574`

Reviewed commit `220a574` (`fix(extent-node): align journal sizing and preserve flow-control hysteresis`).

---

## Medium — Concurrency

### 18. `Ticket::drop` returned Tokio permits before acquiring `pressure.lock()` (frame-side R2 race)
- **Location:** `components/extent-node/src/downstream/admission.rs:193-208`
- **Issue:** While `220a574` closed R2 for byte refunds via `try_release_healthy`, `Ticket::drop` still dropped `self.permits` before calling `release(...)`. On a shard with `occupied_frames == 1,024`, `bytes < 8 MiB`, and an expired `high_since` (`SLOW_PATH_BIT == 1`), returning the permit dropped `occupied_frames` to `1,023` (mid-range) before `pressure` was locked, allowing a concurrent `DownstreamSender::reserve` to observe mid-range occupancy, clear the expired timer, and admit data.
- **Fix:** Check `try_release_healthy(self.bytes as u64)` first (healthy shards drop permits lock-free); on the slow path, acquire `pressure.lock()` via `release_locked` *before* releasing `self.permits`, sampling `prev_frames`, dropping permits while holding `pressure`, then sampling `cur_frames` and observing both sides atomically. Add regression test `expired_frame_grace_latches_on_unused_ticket_drop`.

---

## Low — Atomic Consistency, Defensiveness & Hygiene

### 19. `DownstreamSender::reserve` slow path performed 4 atomic ops instead of `fetch_or` + single `store`
- **Location:** `components/extent-node/src/downstream/admission.rs:263-296`
- **Issue:** Unlike `release()`, the slow path in `reserve()` did `fetch_or(SLOW_PATH_BIT)`, a redundant `charged_bytes()` load, `fetch_add(req_bytes)`, and a separate `fetch_and(BYTES_MASK)`, doing 2 extra atomic RMWs and briefly exposing `SLOW_PATH_BIT == 1` to `snapshot()` even when `!needs_slow_path()`.
- **Fix:** Read `cur_bytes` directly from `fetch_or(SLOW_PATH_BIT, AcqRel)` and publish `(new_bytes as u64) | gate` (or `(cur_bytes as u64) | gate` on rejection) with a single `store(..., Release)`.

### 20. Unchecked arithmetic in `visit_journal_chunks` and `DownstreamReceiver::occupied_frames`
- **Locations:** `components/extent-node/src/store/mod.rs:621,678`, `components/extent-node/src/downstream.rs:96`, `components/extent-node/src/downstream/admission.rs:201,205`
- **Issue:** `span += entry_span`, `offset + u64::from(span) - 1`, and `max_capacity() - capacity()` used unchecked arithmetic, inconsistent with `DownstreamSender::occupied_frames` and prior `saturating_add`/`saturating_sub` usage.
- **Fix:** Use `saturating_add` and `saturating_sub` consistently across all sites.

### 21. `ProducerBatchOverlay::index` hasher & archive doc placement
- **Locations:** `components/common/src/producer_state.rs:31`, `docs/flow-control-issues-astra.md`, `docs/plan/replication-flow-control.md`
- **Issues:**
  - `ProducerBatchOverlay::index` used default SipHash `HashMap<i64, usize>` instead of `common::hasher::IdentityBuildHasher` for integer `producer_id` keys.
  - `docs/flow-control-issues-astra.md` sat in `docs/` root rather than `docs/archive/` alongside all other review reports.
- **Fixes:** Use `HashMap<i64, usize, IdentityBuildHasher>` for `ProducerBatchOverlay::index` and move `docs/flow-control-issues-astra.md` to `docs/archive/flow-control-issues-astra.md`, updating relative links.

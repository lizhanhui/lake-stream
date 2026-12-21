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

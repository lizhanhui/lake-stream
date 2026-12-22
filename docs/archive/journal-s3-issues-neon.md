# JournalS3 `io_uring` Superblock Checkpoint & `FlushSync` Issues (Neon)

**Repository:** `lake-stream` · **Branch:** `opt/flow-control-v2` · **Baseline:** `5a48fb4` · **Date:** 2026-12-22

Failure observed during `cargo test --workspace`:

```text
---- tests::marker_survives_repeated_wrap_and_first_append_on_both_engines stdout ----
thread 'tests::marker_survives_repeated_wrap_and_first_append_on_both_engines' panicked at components/journal/src/tests.rs:132:61:
called `Result::unwrap()` on an `Err` value: RingFull { used_bytes: 962560, capacity_bytes: 1048576, needed_bytes: 32768 }
```

---

## High — Correctness & Durability Ordering

### 1. `uring_engine` `FlushSync` returned before pending or in-flight superblock tail checkpoints became durable
- **Locations:** `components/journal/src/uring_engine.rs:473-482`, `885-915`, `1096-1119`
- **Issue:** Unlike `portable_engine.rs` (lines 360–370), which runs `persist_superblock(...)` synchronously before replying to `FlushSync`, `uring_engine.rs` decoupled superblock persistence into an asynchronous `io_uring` write (`sb_pending_tail` / `sb_in_flight`) without gating `FlushSync` on it:
  1. When `tracker.complete(durable_lsn, ...)` committed a relocated idle marker and advanced `tail_lsn`, line 1100 set `sb_pending_tail = Some(tail_lsn)` — **after** step 3 had already run for that loop iteration — and line 1106 immediately satisfied `done.sync_waiters` before the superblock SQE was even submitted.
  2. Standalone `EngineCmd::FlushSync(reply)` (line 473) and the end-of-loop `pending_sync_waiters` drain (line 1111) only checked `pending_records.is_empty() && in_flight.is_empty() && pad_in_flight.is_empty()`, ignoring `sb_in_flight` and `sb_pending_tail`.
- **Exact failure mechanism in `marker_survives_repeated_wrap_and_first_append_on_both_engines`:**
  - The test opens a 1 MiB data ring (`ring_data_bytes = 1,048,576`, `max_batch_bytes = 65,536`, `high_watermark_bytes = 838,860`), pins an idle stream-1 `InitExtent` marker (`4,096` B at LSN `0`), then loops `eid = 1..=100` calling `submit(30,000 B)` → `flush_sync()` → `unpin_extent(2, eid)`.
  - Admission in `JournalEngine::reserve` (`components/journal/src/lib.rs:439-456`) computes `needed = 32,768` B and `safety_needed = 32,768 + 65,536 + 4,096 = 102,400` B, rejecting with `RingFull` whenever `head_lsn - persisted_tail_lsn + queued_bytes + 102,400 > 1,048,576` (i.e. `used > 946,176` B).
  - After `eid = 26`, `used = 856,064 >= 838,860` (`high_watermark_bytes`). On `eid = 27`, the reactor prepends a 4 KiB relocation copy of stream 1's marker and writes both batches. When `eid = 27` completes, `tracker.complete` advances `tail_lsn` past the old marker and sets `sb_pending_tail = Some(tail_lsn)`, **but wakes `flush_sync()` immediately while `persisted_tail_lsn` (`tail_lsn_atomic`) is still `0`**.
  - Under parallel workspace test load, the test thread rapidly completes `eid = 28` and `eid = 29` while the superblock write is still in flight (each `flush_sync()` returning as soon as its data CQE completes without waiting for `sb_in_flight`). By `eid = 30`, `head_lsn` reaches `962,560` while `persisted_tail_lsn` is still `0` (`962,560 + 102,400 = 1,064,960 > 1,048,576`), triggering `Err(RingFull { used_bytes: 962560, capacity_bytes: 1048576, needed_bytes: 32768 })`.
- **Fix:**
  - Require `!sb_in_flight && sb_pending_tail.is_none()` in `EngineCmd::FlushSync`, move `done.sync_waiters` into `pending_sync_waiters` whenever `sb_in_flight || sb_pending_tail.is_some()` after `completed_ooo` processing, and require `!sb_in_flight && sb_pending_tail.is_none()` when draining `pending_sync_waiters`.
  - Add a matching pre-wait drain check after Step 3 so `pending_sync_waiters` can never stall in `ring.submit_and_wait(1)` if Step 3 consumes and discards a redundant `sb_pending_tail <= persisted_tail_lsn`.

---

## Medium — Tail Checkpoint Loss Under Concurrent Superblock I/O

### 2. High-watermark and `TriggerReclaim` tail updates were dropped while `sb_in_flight == true`
- **Locations:** `components/journal/src/uring_engine.rs:457-459`, `800-803`, `935-975`, `1098-1102`
- **Issue:**
  - Both `EngineCmd::TriggerReclaim` (`line 457`) and the high-watermark proactive checkpoint (`line 801`) guarded `sb_pending_tail = Some(tail_lsn)` with `&& !sb_in_flight`. If `tail_lsn` advanced further while an older superblock write was already in flight, the newer `tail_lsn` was not queued into `sb_pending_tail` until another unrelated trigger arrived, leaving `persisted_tail_lsn` lagging behind `tail_lsn` under back-to-back wraps.
  - Conversely, `tracker.complete` (`line 1100`) set `sb_pending_tail = Some(tail_lsn)` unconditionally even if `tail_lsn <= persisted_tail_lsn`, and superblock CQE completion (`SUPERBLOCK_WRITE_UD` / `SUPERBLOCK_FSYNC_UD`) did not clear `sb_pending_tail` when `sb_pending_tail <= persisted_tail_lsn`.
- **Fix:**
  - Queue `sb_pending_tail = Some(sb_pending_tail.map_or(tail_lsn, |cur| cur.max(tail_lsn)))` whenever `tail_lsn > persisted_tail_lsn` regardless of `sb_in_flight` across `TriggerReclaim`, high-watermark checkpointing, and `tracker.complete`.
  - On `SUPERBLOCK_WRITE_UD` (with `rwf_dsync_supported`) and `SUPERBLOCK_FSYNC_UD` completion, clear `sb_pending_tail = None` whenever `sb_pending_tail.is_some_and(|t| t <= persisted_tail_lsn)`.

---

## Verification

- `cargo fmt --all -- --check`: passed
- `git diff --check`: passed
- `cargo clippy --locked -p journal --all-targets -- -D warnings`: passed
- `marker_survives_repeated_wrap_and_first_append_on_both_engines`: 20/20 consecutive runs passed
- `cargo test --locked -p journal --lib`: 15 passed, 0 failed

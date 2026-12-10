# Code Review Issues: Commit `f31309b` (`opt/hot-path`)

Commit reviewed: `f31309b0f940cfe11476849f426a55c5c4a7244d` (`perf(extent-node): optimize append, replication, and read hot paths`)

---

## High Severity

### 1. `handle_read` can expose un-quorumed active Primary appends across an epoch transition (`CARBON-001` regression)

- **Location:** `components/extent-node/src/store/read.rs` (lines 65–104)
- **Root Cause:**
  `cur_epoch = stream.epoch()`, `self.replicas.pin().get(&stream_id)`, and `stream.snapshot_for_read(...)` are executed without holding `self.role_transition.read()`. If a concurrent `RegisterExtent(epoch = E+1, Primary, RF >= 2)` completes between reading `cur_epoch` (`E`) and calling `snapshot_for_read` (which returns the newly created active extent at epoch `E+1`):
  1. `replicas.get(&stream_id)` sees `epoch == E+1`, so `ri.is_primary_at(E)` evaluates to `false` and `cur_primary_standalone` becomes `None`.
  2. `is_cur_epoch_active_primary` evaluates to `false` because `ext.epoch (E+1) != cur_epoch (E)`.
  3. `active_primary_quorum_end` becomes `None`, so `ext.read_wire_slice_from_offset` runs with unclamped `max_offset = 0` and can return **un-quorumed local appends** on an RF >= 2 Primary.
- **Recommended Fix:**
  Acquire the sharded `let _transition = self.role_transition.read();` strictly around the ~20 ns `(cur_epoch, replicas.pin(), snapshot_for_read)` snapshot block and drop `_transition` immediately before `ext.read_wire_slice_from_offset(...)`. This guarantees atomic consistency against `RegisterExtent`/`Seal` with zero cross-thread contention while keeping the arena scan completely lock-free.

---

### 2. Unbounded coalesced `ForwardBatch` in `drain_follower_jobs` / `drain_single_append_run` can exceed `MAX_FRAME_BODY_LEN` (64 MiB)

- **Location:** `components/extent-node/src/store/append/drain_and_seal.rs` (lines 89–98, 583–606)
- **Root Cause:**
  `drain_follower_jobs` drains all queued `AppendJob`s from the unbounded `job_rx` channel and coalesces every contiguous same-epoch single-`Append` run into a single `drain_single_append_run` call. For RF >= 2 streams, `drain_single_append_run` emits all committed entries in that run as one `VariableHeader::ForwardBatch` frame backed by `batch_arena_slice`. On large extents (128–256 MiB) with concurrent multi-MiB appends (e.g., 16 × 4 MiB), the combined payload (plus per-entry `EntrySequence` headers) can exceed `rpc::frame::MAX_FRAME_BODY_LEN` (64 MiB). `Frame::try_encode` will reject the oversized frame on the downstream writer, dropping the forward batch, stalling quorum ACKs, and triggering secondary quarantine. (Previously each job emitted an individual `Forward` frame bounded by the client frame limit.)
- **Recommended Fix:**
  Cap `run_end` when building a coalesced run in `drain_follower_jobs` so accumulated wire bytes (`ENTRY_HEADER_SIZE + job.payload.len() + 24`) stay within a safe chunk limit (e.g., `32 MiB`), while always allowing at least 1 job per run.

---

## Medium Severity

### 3. `fastant::Anchor` in `fast_unix_now_ms()` never recalibrates against NTP / wall-clock steps

- **Location:** `components/extent-node/src/stream/metadata_and_producer.rs` (lines 14–19)
- **Root Cause:**
  `OnceLock<fastant::Anchor>` captures the TSC-to-`CLOCK_REALTIME` offset once for the entire process lifetime. If NTP steps or slews the host clock (container boot sync, VM live migration, or long-running uptime drift), `LogAppendTime` timestamps persisted in S3 SST footers and used for retention / timestamp seeks will permanently diverge from real wall-clock time and from `producer_state::unix_now_ms()`.
- **Recommended Fix:**
  Periodically recalibrate the wall-clock anchor/offset (e.g., every few seconds or on the heartbeat tick, or on the millisecond-advance slow path), preserving the ~5 ns intra-millisecond fast path while bounding NTP drift.

---

### 4. `append_entries_batch_prevalidated` publishes `max_timestamp_ms` / `ts_monotonic` before `commit_bytes`

- **Location:** `components/extent-node/src/extent/write.rs` (lines 559–628)
- **Root Cause:**
  Every other write method (`append_entry`, `publish_deferred`, `replicate_entry`, `replicate_batch`, `replicate_raw_batch`) publishes shared frontiers in the strict order `commit_bytes -> timestamp bounds -> sparse index -> committed_offset`. In `append_entries_batch_prevalidated`, `max_timestamp_ms` and `ts_monotonic` are stored *before* `commit_bytes`, allowing a concurrent `timestamp_bounds_up_to` reader that observes the previous `committed_offset` to transiently see the uncommitted batch's `max_timestamp_ms`.
- **Recommended Fix:**
  Record `ts_mono_broke` / `ts_max_changed` during both `LogAppendTime` and `CreateTime` arms and perform the atomic `ts_monotonic` / `max_timestamp_ms` stores immediately after `self.arena_writer.commit_bytes(...)`.

---

## Low Severity

### 5. `snapshot_metrics()` uses `swap` instead of `fetch_max` on `last_snapshot_*`

- **Location:** `components/extent-node/src/store/mod.rs` (lines 660–667)
- **Root Cause:**
  `self.last_snapshot_appends.swap(total_appends, Ordering::Relaxed)` and `self.last_snapshot_bytes.swap(total_bytes, Ordering::Relaxed)` are safe while `snapshot_metrics()` has a single heartbeat caller, but if two callers ever invoked it concurrently, a slower thread could overwrite a higher watermark with a lower one and cause double-counted deltas.
- **Recommended Fix:**
  Replace `.swap(...)` with `.fetch_max(..., Ordering::Relaxed)` so the snapshot watermarks remain strictly monotonic even under concurrent callers.

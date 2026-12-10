# Review: Hot-Path Optimization Commits (`opt/hot-path`, Carbon Audit)

Commits reviewed (`1c336d37..f023bac5` on `opt/hot-path`):

- `f31309b0f940cfe11476849f426a55c5c4a7244d` — `perf(extent-node): optimize append, replication, and read hot paths`
- `f023bac5c2ae980413a936dfe8f45387a2992c52` — `fix(extent-node): resolve hot-path review issues on read, drain, clock, and batch publish`

Scope: `extent-node` (`extent`, `extent/arena`, `extent/index`, `extent/read_and_seal`, `extent/write`, `stream/*`, `store/*`, `downstream`, tests) and `docs/`.

Note: All five issues addressed in `f023bac` (read-path epoch-transition snapshot under `role_transition.read()`, 8 MiB wire-size chunking in `drain_follower_jobs`, 5s TSC wall-clock recalibration anchored on monotonic `raw_ns`, strict `commit_bytes -> timestamp bounds -> sparse index -> committed_offset` publish ordering in `append_entries_batch_prevalidated`, and `fetch_max` watermarks in `snapshot_metrics`) are verified resolved, and `ArenaWriter::write_entry` preserves all bounds and `Arc::get_mut` recycling invariants.

---

## Summary

| ID | Severity | Area | Title |
|----|----------|------|-------|
| HPC-001 | High | `extent-node` (`store/append`) | Epoch-fence synchronization gap in `handle_append`, `drain_follower_jobs`, and `try_resume_deferred_successor_on_stream` |
| HPC-002 | Medium | `extent-node` (`store/read`) | `handle_read` drops `RF >= 2` Primary quorum clamping on autonomously sealed extents that have not yet reached write quorum (`!is_quorum_sealed()`) |
| HPC-003 | Medium | `extent-node` (`store/append`) | `handle_append_batch_inner` handles `offset_span == 0` inconsistently (`InternalError` + premature `CreateTime` floor advance) |
| HPC-004 | Low | `extent-node` (`store/append`) | `drain_follower_jobs` caps coalesced run wire bytes (`8 MiB`) but not job count |
| HPC-005 | Low | `extent-node` (`store/types`) | `ShardedRwLock` doc comment states `read_recursive` while calling non-recursive `parking_lot::RwLock::read()` |

---

## HPC-001 — Epoch-fence synchronization gap in `handle_append`, `drain_follower_jobs`, and `try_resume_deferred_successor_on_stream`

**Severity:** High (can admit appends after `SealExtentNodePrepare`'s `in_flight == 0` drain barrier, re-activate an `AckQueue` deactivated by `fence_stale_epoch`, or allocate a successor extent inside an already-fenced epoch)

**Locations:**

- `components/extent-node/src/store/append.rs:92-137` — `ExtentNodeStore::handle_append`
- `components/extent-node/src/store/append/drain_and_seal.rs:116-185, 350-352, 664` — `drain_follower_jobs` / `drain_single_append_run`
- `components/extent-node/src/store/append/drain_and_seal.rs:832-846` — `try_resume_deferred_successor_on_stream`
- `components/extent-node/src/store/seal.rs:113-162` — `ExtentNodeStore::handle_seal`
- `components/extent-node/src/store/mod.rs:435-443` — `ExtentNodeStore::fence_stale_epoch`

### Root cause

1. **`handle_append` checks `stream.is_epoch_sealed(epoch)` outside `role_transition.read()`:**
   Unlike `handle_append_batch_inner` (`append_batch_inner.rs:58`), which acquires `let _transition = self.role_transition.read();` before reading `epoch` and checking `stream.is_epoch_sealed(epoch)`, `handle_append` reads `epoch` (line 92) and checks `stream.is_epoch_sealed(epoch)` (line 101) *before* acquiring `self.role_transition.read()` (line 119) and incrementing `in_flight` (line 136):

   ```rust
   let epoch = stream.epoch();
   if client_epoch != Epoch(0) && client_epoch != epoch { ... }
   if stream.is_epoch_sealed(epoch) { ... }

   let _transition = self.role_transition.read();
   let Some(replica) = self.primary_replica_at(stream_id, epoch) else { ... };
   let is_tick = batch_entry_count == 0 && (frame.flags() & FLAG_SYSTEM_TICK != 0);
   let prev = stream.in_flight().fetch_add(1, Ordering::Acquire);
   ```

   Because `primary_replica_at(stream_id, epoch)` only checks `stream.epoch() == epoch` and `replicas` membership (not `is_epoch_sealed`), an epoch-fencing writer (`handle_seal` or `fence_stale_epoch`) can complete `role_transition.write()` + `mark_epoch_sealed` between lines 101 and 119.

2. **`try_resume_deferred_successor_on_stream` omits `is_epoch_sealed`:**
   `drain_single_append_run` (`drain_and_seal.rs:350-352`) now invokes `try_resume_deferred_successor_on_stream` unconditionally at the start of every follower run whenever `stream.has_deferred_successor()` is true. Unlike `seal_and_create` (`drain_and_seal.rs:729`, which returns `SealOutcome::Skipped` when `stream.is_epoch_sealed(stream.epoch())`), `try_resume_deferred_successor_on_stream` (`drain_and_seal.rs:832-846`) never checks `is_epoch_sealed`.

3. **`drain_follower_jobs` does not check `is_epoch_sealed` against `fence_stale_epoch`:**
   `fence_stale_epoch` (`store/mod.rs:435-443`) fences a superseded epoch via `mark_epoch_sealed` and calls `stream.deactivate_ack_queue()`, deliberately leaving extent bounds untouched. Neither `drain_follower_jobs` nor `drain_single_append_run` checks `is_epoch_sealed` before appending or calling `stream.init_ack_queue(epoch, ...)`.

### Failure scenarios

- **`SealExtentNodePrepare` barrier bypass:** Thread A (`handle_append`) passes line 101 (`is_epoch_sealed == false`) and pauses before line 119. Thread B (`handle_seal`) acquires `role_transition.write()`, calls `mark_epoch_sealed`, drops `role_transition.write()`, sees `in_flight == 0` (`seal.rs:152`), and exits its drain loop. Thread A then acquires `role_transition.read()`, increments `in_flight` (`0 -> 1`), and appends to the active extent (or hits `ExtentFull` / allows follower jobs into `job_tx` while `handle_seal` seals the extent).
- **`fence_stale_epoch` `AckQueue` re-activation:** After `fence_stale_epoch` sets `mark_epoch_sealed` and deactivates `AckQueue` without sealing the active extent, a `handle_append` paused at line 118 — or follower jobs already queued in `job_rx` and processed by `drain_single_append_run` — appends to the still-mutable extent and calls `stream.init_ack_queue(epoch, ...)` (`append.rs:729`, `drain_and_seal.rs:664`), calling `queue.activate(epoch, ...)` and re-activating the deactivated `AckQueue`.
- **Successor creation inside a fenced epoch:** While `handle_seal` is yielding at `seal.rs:148-160` waiting for `in_flight == 0` (after `mark_epoch_sealed`, before `stream.seal()` clears `deferred_successor`), or after `fence_stale_epoch`, `drain_single_append_run` calls `try_resume_deferred_successor_on_stream`, creating a new extent (`ExtentId(N + 1)`) and emitting `ExtentUpdate::Sealed` in an already-fenced epoch.

### Recommended fix

1. Hoist `let _transition = self.role_transition.read();` to the top of the `streams.pin()` block in `handle_append` (`append.rs:80`, before `stream.epoch()` and `stream.is_epoch_sealed(epoch)`). Because `role_transition` is now thread-sharded (`ShardedRwLock`), hoisting it adds zero cross-core cache-line traffic.
2. Add an early guard `if self.is_epoch_sealed(stream_id, epoch) || stream.is_epoch_sealed(epoch) { return false; }` inside `try_resume_deferred_successor_on_stream` (`drain_and_seal.rs:837`).
3. Check `self.is_epoch_sealed(stream_id, run_epoch) || stream.is_epoch_sealed(run_epoch)` in `drain_follower_jobs` (`drain_and_seal.rs:116, 170`) when `fence_stale_epoch` has fenced an epoch without sealing the active extent, failing fenced jobs with `ErrorCode::EpochSealed` instead of appending or re-initializing `AckQueue`.

---

## HPC-002 — `handle_read` drops `RF >= 2` Primary quorum clamping on autonomously sealed extents that have not yet reached write quorum (`!is_quorum_sealed()`)

**Severity:** Medium (can expose un-quorumed Primary tail records `[hwm..end_offset)` to readers during autonomous rollover before Secondary watermarks satisfy the seal barrier)

**Locations:**

- `components/extent-node/src/store/read.rs:90-149` — `ExtentNodeStore::handle_read`
- `components/extent-node/src/stream/inspection.rs:155-180` — `Stream::snapshot_for_read`

### Root cause

In `store/read.rs:90-119`, `snapshot_for_read` drops `StreamInner`'s read lock before `ext_sealed = extent.as_ref().is_none_or(|e| e.is_immutable())` is evaluated, and `active_primary_quorum_end` only clamps reads when `!ext_sealed`:

```rust
let ext_sealed = extent.as_ref().is_none_or(|e| e.is_immutable());
let is_cur_epoch_active_primary = !ext_sealed
    && cur_primary_standalone.is_some()
    && extent.as_ref().is_some_and(|e| e.epoch == cur_epoch);
...
let active_primary_quorum_end = if is_cur_epoch_active_primary
    && cur_primary_standalone == Some(false)
{
    Some(hwm.0)
} else {
    None
};
```

Autonomous rollover (`seal_and_create`) only acquires `role_transition.read()` (not `write()`), seals the full extent locally (`is_immutable() == true`), and registers a `PendingSealBarrier` in `AckQueue` (`is_quorum_sealed() == false` until `Primary + RF/2 Secondaries` acknowledge `end_offset`).

### Failure scenario

1. Primary (`RF = 3`, `Epoch(1)`) has `ExtentId(1)` with local records `[0..100)`, while `AckQueue` has only quorum-committed `[0..50)` (`hwm = 50`).
2. `ExtentId(1)` fills up and `seal_and_create(SealReason::ExtentFull)` seals `ExtentId(1)` at `100` and opens `ExtentId(2)` — either between `snapshot_for_read` (line 92) and `e.is_immutable()` (line 103), or right before a tailing client's next `Read { extent_id: 1, offset: 50, max_offset: 0 }` arrives.
3. Because `ExtentId(1).is_immutable()` is `true` (even though `ExtentId(1).is_quorum_sealed()` is still `false`), `active_primary_quorum_end` evaluates to `None` and `ext.read_wire_slice_from_offset` serves un-quorumed records `[50..100)` to the client.

### Recommended fix

Read `(e.is_immutable(), e.is_quorum_sealed())` as part of the snapshot in `handle_read`, keep `ReadResp.{extent_sealed, is_active_primary}` driven by `ext_sealed`, and apply `active_primary_quorum_end = Some(hwm.0)` on `cur_epoch` `RF >= 2` Primary extents whenever `!ext_sealed || !ext_quorum_sealed`.

---

## HPC-003 — `handle_append_batch_inner` handles `offset_span == 0` inconsistently (`InternalError` + premature `CreateTime` floor advance)

**Severity:** Medium (wire error-code inconsistency between single and server-coalesced `Append`, plus premature `last_timestamp_ms` mutation on rejected requests)

**Locations:**

- `components/extent-node/src/store/append/append_batch_inner.rs:193-345` — `ExtentNodeStore::handle_append_batch_inner`
- `components/extent-node/src/store/append/drain_and_seal.rs:464-531` — `ExtentNodeStore::drain_single_append_run`
- `components/extent-node/src/store/append.rs:501-515, 631-679` — `ExtentNodeStore::do_append_and_respond_with_replica`

### Root cause

- Single-frame `Append` (`append.rs:501-515`) and follower `Append` (`drain_and_seal.rs:89, 200`) validate `offset_span == 0` up front and return `ErrorCode::InvalidRequest` before checking producer sequences or mutating timestamps.
- In `handle_append_batch_inner`, `offset_span == 0` is not checked up front:
  1. `stream.check_producer_sequence(sequence, 0, ...)` executes first when `sequence.is_enabled()`.
  2. Under `TimestampType::CreateTime`, `stream.raise_timestamp_floor(req_ts)` (`append_batch_inner.rs:278`) advances `stream.last_timestamp_ms` *before* `writer.append_entry_deferred` validates the entry (`drain_and_seal.rs:467` and `append.rs:634` similarly call `raise_timestamp_floor` before `ExtentImmutable` / error checks, whereas `raw_batch.rs:383` raises it only after the extent write succeeds).
  3. `append_entry_deferred` returns `StorageError::InvalidFrame`, which the catch-all `Err(e)` arm (`append_batch_inner.rs:334-345`) maps to `ErrorCode::InternalError` instead of `ErrorCode::InvalidRequest` (`e.wire_error_code()`).

### Recommended fix

1. Reject `offset_span == 0` with `ErrorCode::InvalidRequest` at the top of the frame loop in `handle_append_batch_inner` (before `check_producer_sequence`).
2. Map fallback `Err(e)` in `handle_append_batch_inner`, `drain_single_append_run`, and `do_append_and_respond_with_replica` using `e.wire_error_code()`.
3. Call `stream.raise_timestamp_floor(req_ts)` only after `append_entry` / `append_entry_deferred` succeeds (matching `raw_batch.rs:383`).

---

## HPC-004 — `drain_follower_jobs` caps coalesced run wire bytes (`8 MiB`) but not job count

**Severity:** Low (long `stream.writers.lock()` hold time and permanent thread-local `FlatBufferBuilder` buffer growth under bursts of tiny/0-byte follower appends)

**Locations:**

- `components/extent-node/src/store/append/drain_and_seal.rs:93-115` — `ExtentNodeStore::drain_follower_jobs`
- `components/server/src/handler.rs:389-390` — `serve_connection_with_deferred`
- `components/rpc/src/frame/encode/mod.rs:17-22` — `FB_BUILDER`

### Root cause

`f023bac` capped `MAX_COALESCED_RUN_WIRE_BYTES = 8 MiB` (`PER_ENTRY_WIRE_OVERHEAD = 48`), ensuring coalesced `ForwardBatch` frames fit well within `DownstreamSender` and `MAX_FRAME_BODY_LEN`. However, unlike `server/src/handler.rs:389-390` (which caps both `MAX_COALESCED_BATCH_BYTES = 8 MiB` and `MAX_COALESCED_BATCH_FRAMES = 1024`), `drain_follower_jobs` imposes no count cap. A burst of tiny or 0-byte follower appends queued behind a rollover can coalesce up to `~174,762` jobs under a single `stream.writers.lock()`, allocating multi-MiB `CommittedJob` / `EntrySequence` vectors and permanently growing the thread-local `FB_BUILDER` capacity (`FlatBufferBuilder::reset()` retains capacity).

### Recommended fix

Add `const MAX_COALESCED_RUN_JOBS: usize = 1024;` (`run_end - idx < MAX_COALESCED_RUN_JOBS`) to the run-coalescing loop in `drain_follower_jobs`, matching `MAX_COALESCED_BATCH_FRAMES` in `server/src/handler.rs`.

---

## HPC-005 — `ShardedRwLock` doc comment states `read_recursive` while calling non-recursive `parking_lot::RwLock::read()`

**Severity:** Low (doc/implementation mismatch; latent deadlock hazard if any future caller nests `role_transition.read()` while a cold writer waits)

**Locations:**

- `components/extent-node/src/store/types.rs:122-128, 153-156` — `ShardedRwLock`

### Root cause

`ShardedRwLock`'s doc comment (`types.rs:124-126`) states:

> Hot-path readers acquire only their thread-local cache-line-aligned shard (`read_recursive`, zero cross-core cache-line contention even when all worker threads hammer the same stream).

However, `ShardedRwLock::read` (`types.rs:155`) calls `self.shards[Self::shard_index()].0.read()`, which in `parking_lot::RwLock` is writer-preferring and **non-recursive** — a nested `.read()` on the same thread while a cold writer (`RegisterExtent`, `Seal`, `ForwardInitExtent`, `Shutdown`) is waiting on that shard will deadlock. All current call sites avoid re-entrancy via `_with_replica` / `_locked` helpers, so there is no live deadlock today, but the comment invites unsafe nested usage.

### Recommended fix

Either change `ShardedRwLock::read` to call `.0.read_recursive()` (matching the documented behavior, safe here because read guards are short synchronous scopes) or update the doc comment to explicitly state that `read()` is non-recursive and must never be nested.

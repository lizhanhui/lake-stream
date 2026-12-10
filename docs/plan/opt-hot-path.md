# Hot-Path Optimization Plan

## Status

The arena copy itself is already one `memcpy` plus one CRC on the fused paths. The remaining hot-path cost sits around that copy — per-record atomics, redundant `papaya` / `RwLock` lookups, `Bytes` clones, a global `std::sync::RwLock` on every append/forward, and redundant read-side lock/atomic trips.

This plan targets the current split (`Extent` reader + `!Sync` `ExtentWriter`, stream `writers` mutex only around writer handles). It does not reopen the soundness work in [`unsafe.md`](unsafe.md). Development phase: change the hot path in place, with no compatibility shims.

Measured context (16-core Xeon, vs `248b71c`): single-thread 1 KiB append is ~691–695 ns and is latency-bound, not bandwidth-bound. A 1 KiB copy plus `crc32fast` is well under that. `replicate_raw` is ~4.1–4.2 GiB/s and is bandwidth-bound, so extra passes over the same bytes show up there. 1 writer + 4 readers improved when appends stopped taking `StreamInner`'s `RwLock`; further multi-core wins come from cutting shared atomic/lock cache-line traffic (`role_transition`, `ExtentShared` atomics, global counters).

## What is already in good shape

| Path | Behavior | Leave it |
|---|---|---|
| `AppendBatch` / `ForwardBatch` | `append_entries_batch_prevalidated` and `replicate_raw_batch`: one copy, one CRC, one publish | Keep the shape. Fix the double pass safely below. |
| `ExtentWriter` | `Send + !Sync + !Clone`. Append and replicate take `&mut self`. No `Mutex` inside the extent. | Do not put a lock back on the hasher or the arena. |
| `Stream::with_mutable_extent` | One `writers` lock for a whole drained batch. Readers use `inner.read()` and never take `writers`. | The uncontended mutex is not the target. |
| `SparseExtentIndex` | Interleaved `(AtomicU64, AtomicU64)` pairs, 4 KiB anchors, register-cached `record_entry_batched` | Do not change the on-disk or in-memory index format. |
| Arena recycle | Matching-capacity extents return to `writers.extent_pool` (cap 2). `reset` keeps the allocation and its resident pages. | Do not `MADV_DONTNEED` / `MADV_FREE` a hot arena. That drops pages and the next fill faults every 4 KiB. |
| Cold standby | `maybe_prealloc_standby` allocates and does not touch pages (256 MiB alloc, ~0 KiB RSS until written). | Prefault (`MADV_WILLNEED` / `MADV_POPULATE_WRITE`) is a separate RSS tradeoff. Not part of this plan. |
| `in_flight` ordering | `fetch_add(Acquire)` + `fetch_sub(Release)` for leader election | Keep `Acquire` on `fetch_add`: on x86-64 `lock xadd` costs the same regardless of ordering, and removing `Acquire` weakens leader-handoff synchronization on ARM64. |

Publish order on the write path stays:

1. arena bytes are initialized
2. `committed_bytes` `Release`
3. timestamp bounds
4. sparse index (`len` `Release` when a new anchor is published)
5. `committed_offset` `Release`

Readers treat `[0..committed_bytes)` as immutable after the `Acquire` load, and treat `[start_offset, committed_offset)` as indexed. Do not reorder those stores.

## Work, in order

### 1. Writer-local cursors, `&[u8]` payloads, and one publish per append/batch

`handle_append` → `do_append_and_respond` → `try_append_active` → `append_entry`. The single-thread bench and default `Append` path take this route. `append_entries_batch_prevalidated` is only used for `AppendBatch`.

1. **Delete `write_cursor: AtomicU64` from `ExtentShared` (`extent.rs`)**:
   - Every write site stores the exact same value to `write_cursor` and `arena.committed_bytes`, and `ArenaWriter.committed` already caches it on the writer side.
   - The only external reader is `Extent::bytes_written()` (`read_and_seal.rs:556`) and `Debug`. Point `bytes_written()` at `self.arena.committed_bytes(Ordering::Relaxed)` and remove `write_cursor` completely (eliminating one atomic load + one atomic store per append/batch and shrinking `ExtentShared`).

2. **Cache writer-owned cursors on `ExtentWriter` (`extent.rs`, `extent/write.rs`)**:
   - Currently `append_entry` performs a cluster of atomics around every copy: `limit_offset` `Acquire` (required once per append because `Extent::seal_at` can land concurrently), `entry_count` load + store, `commit_bytes` `Release`, `track_timestamp_exclusive` (`max_timestamp_ms` load + conditional `Release`), `index.record_entry` (reloads `len` and `last_byte_pos` every call, plus tail-timestamp load/store), and `committed_offset` `Release`.
   - Cache `entry_count`, `committed_offset`, `max_timestamp_ms`, `ts_monotonic`, and the sparse index tail (`idx_len`, `idx_last_bp`, `idx_tail_max`) as plain fields on `ExtentWriter`.
   - Each `append_entry` mutates the local fields and stores the shared atomics once at the publish point; `append_entry` and `replicate_batch` use `record_entry_batched` instead of `record_entry`.
   - `ExtentWriter::reset` must clear all writer-local cached fields alongside the shared atomics so recycled extents never publish stale frontiers.
   - After deleting `write_cursor` and eliminating redundant loads/stores, benchmark 1W+4R before considering cache-line padding around `committed_offset`; do not pad speculatively.

3. **Change `ExtentWriter::append_entry` and `Stream::try_append_active` to take `payload: &[u8]` instead of `Bytes`**:
   - `append_entry` (`extent/write.rs:157`) never retains `Bytes`; it only reads `payload.len()` and `payload.as_ref()`.
   - Taking `&[u8]` eliminates unnecessary `Bytes::clone()` atomic refcount traffic across `handle_append`, `do_append_and_respond`, `handle_append_batch_inner` (currently cloning `payload` **twice** per frame at lines 189 and 319), and `split_batch.rs`.
   - On standalone (RF = 1) appends, zero `Bytes` clones remain; on RF >= 2, move the original `Bytes` straight into `Forward` (or use a zero-copy arena `committed_slice` for `ForwardBatch`).

4. **Make `replicate_batch` (`extent/write.rs:520`) all-or-nothing with a single publish**:
   - Currently `replicate_batch` commits, updates the index, and `Release`-stores `committed_offset` inside the per-entry loop.
   - Pre-validate the `entries` slice in a lightweight O(N) pass (offset continuity, `byte_pos` continuity, `offset_span >= 1`, `limit_offset`, `u32::MAX`, `ext.capacity` — zero payload copies), then copy/hash/index in one loop and publish `committed_bytes`, `index`, `max_timestamp_ms`, `entry_count`, and `committed_offset` once at the end.
   - Its only production caller (`store/forward.rs:554`, `handle_forward_batch`) immediately quarantines the stream on any error, so all-or-nothing matches `replicate_raw_batch` cleanly and never leaves a half-committed batch on failure.

### 2. Cut store-level lock, lookup, clock, and counter overhead

Hot-path overhead around the arena write in `store/append.rs`, `store/append/append_batch_inner.rs`, `store/append/drain_and_seal.rs`, `store/forward.rs`, and `store/mod.rs`:

1. **Remove global `role_transition: std::sync::RwLock<()>` contention (`store/mod.rs:91`)**:
   - `role_transition` is a node-wide `std::sync::RwLock` (pthread rwlock) acquired on every `do_append_and_respond`, `handle_append_batch_inner`, `do_append_raw_batch_and_respond`, and all 4 `handle_forward*` paths — and re-acquired **once per job** inside `drain_follower_jobs`. Under multi-thread / multi-stream load, every core bounces this single cache line.
   - Hoist `role_transition.read()` outside the `drain_follower_jobs` per-job loop immediately, and replace the global `std::sync::RwLock<()>` with a read-mostly sharded lock (e.g., cache-line-padded sharded `parking_lot::RwLock<()>` keyed by thread/stream hash where `write()` locks all shards — `write()` only runs on cold role transitions and shutdown).

2. **Eliminate redundant `primary_replica_at` (`replicas.pin()` + `Arc::clone`) lookups**:
   - `handle_append` calls `self.primary_replica_at(stream_id, epoch)` at `append.rs:119`, drops the `Arc<ReplicaInfo>`, and `do_append_and_respond` calls it a second time at `append.rs:443`.
   - `handle_append_batch_inner` calls `primary_replica_at` at line 105 (drops it), again at line 173, and `self.replicas.pin().get(&stream_id).map(Arc::clone)` a third time at line 425 — all under the same `role_transition.read()` guard.
   - Pass the resolved `Arc<ReplicaInfo>` (or borrow within the same guard) once per request/batch.

3. **Cache `max_extent_capacity` as an `AtomicU32` on `Stream`**:
   - `do_append_and_respond`, `handle_append_batch_inner`, and `do_append_raw_batch_and_respond` call `stream.capacity_bounds()`, taking `self.inner.read()` solely to read `max_extent_capacity`.
   - Note: `max_extent_capacity` *can* be updated on re-registration (`store/mod.rs:330` and `stream/lifecycle_and_seal.rs:396` call `stream.set_capacity_bounds(...)`). Store it as `max_extent_capacity: AtomicU32` on `Stream` (mirroring `timestamp_type: AtomicU8`), written with `Release` in `set_capacity_bounds` and read lock-free with `Acquire`/`Relaxed` on the append path.

4. **Amortize `LogAppendTime` sampling and specify a concrete fast clock**:
   - `stream.next_timestamp_ms()` calls `SystemTime::now()` + `last_timestamp_ms.fetch_max(AcqRel)` on every `LogAppendTime` append (including the single-thread `store_append` bench).
   - First, sample `next_timestamp_ms()` **once per drained run** in `drain_follower_jobs` (matching `handle_append_batch_inner:163`).
   - Second, for single-record `handle_append` calls (which run on arbitrary Tokio worker threads rather than a persistent leader thread), evaluate replacing `SystemTime::now()` (~20 ns vDSO `CLOCK_REALTIME`) with either:
     - `fastant::Instant` (already a dependency of `extent-node`, ~5–8 ns `rdtsc`) anchored to wall time and periodically re-calibrated against `SystemTime::now()`, or
     - Linux `CLOCK_REALTIME_COARSE` (~4 ns vDSO, 1–4 ms tick) if coarse ms granularity satisfies timestamp tests.
   - Keep `last_timestamp_ms.fetch_max` (or `load` + conditional `fetch_max` when `now_ms > cached`) so monotonicity across epoch transitions and secondary replication (`raise_timestamp_floor`) is preserved.

5. **Delete duplicate global `store.append_count` and `store.bytes_written` atomics (`store/mod.rs:108-110`)**:
   - Currently every primary append updates 4 global atomics (`append_count`, `bytes_written`, `metrics.primary_appends_total`, `metrics.primary_append_bytes_total`), and every secondary forward also updates 4 (`append_count`, `bytes_written`, `metrics.secondary_appends_total`, `metrics.secondary_append_bytes_total`).
   - `append_count` / `bytes_written` are only consumed by `snapshot_metrics()` (`store/mod.rs:651`), which resets them with `swap(0)` on heartbeat ticks.
   - Compute heartbeat deltas inside `snapshot_metrics()` from `(primary_appends_total + secondary_appends_total)` and `(primary_append_bytes_total + secondary_append_bytes_total)` against stored previous totals, and delete `store.append_count` and `store.bytes_written`. That removes 2 global cross-core atomic `fetch_add`s from every append and every forward with zero metric loss.

6. **Batch `drain_follower_jobs` (`store/append/drain_and_seal.rs`) and narrow `handle_append_batch_inner` lock scope**:
   - `drain_follower_jobs` collects `batch: Vec<AppendJob>`, which can mix `Append` (`entry_count == 0`), `AppendBatch` (`entry_count > 0`), and potentially stale `job.epoch`s.
   - Hold one `role_transition.read()`, resolve `ReplicaInfo` once, and hold one `stream.with_mutable_extent` across contiguous same-epoch runs — publishing `committed_bytes`, the index, and `committed_offset` once per run (and at `ExtentFull` boundaries).
   - Bonus for replicated streams (RF >= 2): coalesce drained single-`Append` jobs into **one zero-copy `ForwardBatch`** frame via `writer.committed_slice(first_byte_pos, end_byte_pos)`, matching `handle_append_batch_inner` and eliminating N separate `Forward` frames.
   - In `handle_append_batch_inner` (`append_batch_inner.rs:176-393`): happy-path success ACKs are already built and sent outside `with_mutable_extent`, but error frames and `SequenceCheck::Duplicate` (which calls `stream.quorum_committed_offset` → `inner.read()` and `aq.lock_inner()`) still run inside the `writers` lock. Defer error/duplicate frame sends and `Duplicate` `AckQueue` enqueueing until after `with_mutable_extent` returns. Keep idempotent sequence checks/commits that must stay ordered with the append inside the lock.

### 3. Optimize the fused batch path without breaking validation atomicity

1. **`CreateTime` `append_entries_batch_prevalidated` (`extent/write.rs:363-396`)**:
   - Currently copies `raw_entries` via `write_at`, then calls `update_hasher_from_written` to re-read those bytes from the arena for CRC32.
   - Hash `raw_entries` directly via `self.arena_writer.hasher_mut().update(raw_entries)` (matching `replicate_raw_batch:702`). The bytes are identical, avoiding the arena re-read and extra bounds check.

2. **`LogAppendTime` `append_entries_batch_prevalidated` (`extent/write.rs:323-361`)**:
   - Currently executes **4 `write_at` calls per entry** (4B len, 8B stamped ts, 4B span, payload — 4 bounds checks per entry), then calls `update_hasher_from_written` over the arena.
   - Consolidate the copy unconditionally: construct the stamped 16-byte header on the stack and copy `header + payload` with a single bounds-checked write per entry.
   - **Benchmark CRC strategy:** Calling `hasher.update(&header)` (16 B, below `crc32fast`'s 64 B SIMD threshold) + `hasher.update(payload)` per entry can be slower than one contiguous `update_hasher_from_written` for batches of small payloads (64 B–256 B) that stay hot in L1/L2, whereas per-entry hashing wins when batches exceed L2 cache. Benchmark both on 64 B and 4 KiB batches (and pick the faster strategy or threshold on batch bytes).

3. **Fold tail-span timestamp store in `SparseExtentIndex::record_entry_batched` (`extent/index.rs:115-149`)**:
   - Currently `record_entry_batched` stores `entries[*len - 1].1` on every timestamp increase within the tail span, and `commit_batch` only stores `last_byte_pos`/`len` when a new 4 KiB anchor was created.
   - Track whether `tail_max` changed in a local `bool` (`tail_dirty`): flush `entries[*len - 1].1` only when advancing to a new 4 KiB anchor (`*len += 1`) or once in `commit_batch` before `committed_offset.store(..., Release)`.

4. **Keep `replicate_raw_batch` (`extent/write.rs:619-745`) validation pure before mutating state**:
   - Check `start_byte_pos + raw_arena_entries.len() as u64 > ext.capacity as u64` **first** in O(1) before scanning headers (currently checked after `validate_universal_batch` at line 696).
   - **Do not** write directly into `ext.index` during header validation: mutating `entries[orig_len - 1].1` before `expected_offset_span`, `limit_offset`, `u32::MAX`, and truncation checks complete would corrupt the committed tail span's `time_index` visible to readers on a rejected batch.
   - Either keep validation pure (16 B headers are already hot in L1 from validation + `memcpy` + CRC) or collect only the sparse anchor points (<= 1 per 4 KiB, e.g. `SmallVec<[(u32, u32, u64); 8]>`) + tail-span max during the single validation pass and apply them to `ext.index` only after all checks pass.
   - Leave `try_verify_checksum`'s early-out (`flags` `Acquire` load until `FLAG_CHECKSUM_RECEIVED`) as-is.

### 4. Drop `StreamInner` before the read scan and fuse lookup + scan

A memory hit in `handle_read` (`store/read.rs:53-152`) currently takes `self.inner.read()` **three times** (`with_extent`, `quorum_committed_offset`, `read_wire_slice`), pins `self.replicas` up to **three times** (`primary_replica_at` at lines 65, 76, 83), and holds `StreamInner`'s read lock across `lookup_entry_floor` + up to 32 MiB of entry-header scanning. Meanwhile `Stream::read_wire_slice` + `Extent::lookup_entry_floor` + `Extent::read_wire_slice` perform **7 `Acquire` loads** of `committed_offset`/`limit_offset` and **2 `Acquire` loads** of `committed_bytes` for a single read.

1. **One `replicas.pin()` lookup in `handle_read`**:
   - Note that `cur_epoch` and `ext_epoch` can differ (reading an older sealed extent from a prior epoch). Look up `replicas.pin().get(&stream_id)` **once** and evaluate `ri.is_primary_at(cur_epoch)` and `ri.is_primary_at(ext_epoch)` on the same `ReplicaInfo`.

2. **One short `self.inner.read()` to snapshot HWM + clone `Extent` (`Arc::clone`)**:
   - Under a single `self.inner.read()`, grab `local_max`, `epoch_start` (for `quorum_committed_offset`), and `Extent::clone` for `extent_id`, then drop the read lock immediately before doing any index binary search or entry-header scan.
   - **Recycling soundness:** Because `ExtentWriter::can_recycle()` uses `Arc::get_mut(&mut self.reader.shared)`, an in-flight read holding an `Extent` clone safely defers recycling of an evicted extent rather than blocking eviction/seal on `self.inner.write()` for the duration of a 32 MiB scan.

3. **Fuse `lookup_entry_floor` + `read_wire_slice` into one snapshot (`extent/read_and_seal.rs`)**:
   - Add a fused `Extent::read_wire_slice_from_offset(offset, max_offset, max_entries, max_bytes)` that takes **one** `readable_end_offset()` + **one** `arena.committed_slice()` snapshot, runs the sparse index floor lookup, and scans entry headers using the same snapshot — cutting 7 `Acquire` loads + 2 `committed_bytes` loads down to 1 snapshot and guaranteeing consistent bounds between lookup and scan.

## Out of scope

- `madvise` on hot recycled arenas. Recycling already keeps the virtual mapping and its resident pages. `MADV_DONTNEED` / `MADV_FREE` on reset would reintroduce a minor-fault storm on the next fill (~65,536 faults for 256 MiB). Major faults only occur if the kernel reclaims anonymous pages under memory pressure; `mlock` is the wrong tradeoff for a 256 MiB pool.
- Prefaulting the cold standby (`MADV_POPULATE_WRITE` / `MADV_HUGEPAGE` on `maybe_prealloc_standby`). That spends RSS up front and contradicts the current demand-paging behavior (256 MiB alloc, ~0 KiB RSS until written). Decide separately if rollover-onto-standby fault latency outweighs RSS.
- Replacing `crc32fast`. For 1 KiB records CRC is not the 691 ns bottleneck; for large batches it is already SIMD and bandwidth-bound.
- Changing `INDEX_INTERVAL_BYTES`, the universal 16-byte header, or the S3 SST layout.
- Removing the `writers` mutex. It is what keeps `ExtentWriter` (`!Sync`) exclusive per stream; uncontended, it is small relative to the per-record overhead above.

## Verification

After each step, in this order:

1. `cargo fmt --all -- --check`
2. `cargo clippy --workspace --all-targets -- -D warnings`
3. `cargo test --workspace --lib`
4. `cargo bench --package extent-node --bench store_append` against the current `store_append_single` / `store_append_concurrent` baselines (64 B, 256 B, 1 KiB, 4 KiB) with `CARGO_TARGET_DIR=/data/repo/lake-stream/target`.

Expected impact by step:
- **Step 1 & Step 2:** Lower 64 B–1 KiB single-thread latency and significantly higher multi-thread / multi-stream `store_append_concurrent` throughput (especially from removing `role_transition` pthread rwlock contention, deleting duplicate global counters, `&[u8]` payloads, and batching `drain_follower_jobs`).
- **Step 3:** Higher `AppendBatch` / `replicate_raw` throughput (GiB/s) on large payloads and batched writes; minimal effect on single-record `Append` latency.
- **Step 4:** Lower memory-hit `handle_read` latency and reduced tail latency for seals/evictions while large reads are in flight; minimal effect on single-thread append.

Do not treat a few percent on tiny concurrent payloads as a regression or win without a repeat (concurrent noise band). Focus on 1 KiB single-thread median, 4–8 thread concurrent throughput, large-payload `AppendBatch`/`replicate_raw` GiB/s, and 1W+4R read/write throughput.

Soundness & correctness invariants to keep green:

- `can_recycle` / `reset` still panic while an `Extent` clone or a `Bytes` slice is live.
- Recycled extents clear all writer-local cached cursors and never expose stale frontiers.
- A reader never observes `committed_offset` past bytes that are not yet initialized and indexed.
- `LogAppendTime` stamps stay monotonic across epoch transitions and replication; `CreateTime` preserves client timestamps verbatim (including `0`).
- Invalid/truncated/oversized/sealed `replicate_batch` and `replicate_raw_batch` calls never mutate `time_index`, `hasher`, or committed frontiers (verified by `extent/tests.rs` and `store/tests/replication_and_concurrency.rs`).
- Heartbeat `snapshot_metrics()` reports identical delta counts after removing `store.append_count` / `store.bytes_written` (`store/tests/roles_and_quarantine.rs`).

# Review: RecordBatch Storage & TimestampType Commits (Carbon Audit)

Commits reviewed (`a53c99fb..305fd76a` on `develop`):

- `0fe85722` — feat: native variable-stride RecordBatch storage, 4 KiB sparse dual index, and dual timestamp support
- `0a8b20ec` — feat: first-class per-stream Kafka CreateTime and LogAppendTime support
- `41478d28` — fix: resolve RecordBatch/TimestampType review findings (RB-001 through RB-005)
- `42e96ff3` — fix: clamp mid-batch timestamp lookup lower bound and align client/SST docs
- `4b18a648` — chore: add code review report
- `132f9245` — docs: align design docs and client append helpers with per-span time_index and TimestampType
- `305fd76a` — fix: restore O(log S) monotonic time_index search, align SQL flush guards, and finish doc cleanup

Scope: `extent-node` (`extent`, `stream`, `ack_queue`, `store`, `s3_codec`, `s3_flusher`, `s3_reader`), `client`, `stream-manager` (`metadata`, `store`, `isolate`, schema), `rpc`, `common`, `src/bin/lsctl.rs`, `tests/`, and `docs/`.

---

## Summary

| ID | Severity | Area | Title |
|----|----------|------|-------|
| CRB-001 | Medium-High | `client` | `ClusterClient::read_bytes` violates `max_bytes` when crossing extent boundaries or after a hedged Secondary Active read |
| CRB-002 | Medium | `stream-manager` | `seal_and_advance_epoch`'s `can_reopen_from_metadata` fast path still treats `active.max_timestamp_ms == 0` as "unset", corrupting `CreateTime == 0` extent metadata |
| CRB-003 | Medium | `extent-node` (`store/append`) | `AppendBatch` lacks per-entry `max_extent_capacity` validation, causing unnecessary rollovers and non-atomic partial batch commits on oversized entries |
| CRB-004 | Low | `extent-node` (`extent`, `s3_codec`) | `Extent::timestamp_bounds_up_to` and `ExtentFlushSnapshot::from_extent` produce inconsistent / inverted bounds if `end_offset` straddles a multi-offset entry |
| CRB-005 | Low | `client` + `common` + `lsctl` + `docs` | Missing client `append_entries` span-sum guard and residual `min_timestamp` / `FOOTER_FLAG_TS_MONOTONIC` drift |

---

## CRB-001 — `ClusterClient::read_bytes` violates `max_bytes` when crossing extent boundaries or after a hedged Secondary Active read

**Severity:** Medium-High (returns arbitrarily oversized payloads past caller `max_bytes`, breaking Kafka `Fetch` partition byte budgeting)

**Locations:**

- `components/client/src/lib.rs:2284-2316` — `ClusterClient::read_bytes`
- `components/extent-node/src/extent.rs:1550` — `Extent::read_wire_slice`
- `components/extent-node/src/s3_reader.rs:981` — `S3ReadCache::read_extent_by_key_bounded`
- `components/extent-node/src/store/read.rs:181` — `ExtentNodeStore::handle_read`

### Root cause

`ClusterClient::read_bytes` documents:

> Byte-bounded variant of `Self::read` (ideal for Kafka `Fetch`), returning up to `max_entries` entries and at most `max_bytes` payload+header bytes (`0` = server default, always returning at least 1 entry if available).

On every per-extent `Read` RPC, all three server read paths (`Extent::read_wire_slice`, `S3ReadCache::read_extent_by_key_bounded`, and `ExtentNodeStore::handle_read`) enforce:

```rust
if emitted > 0 && next_total > max_bytes {
    break;
}
```

That rule guarantees progress on an **individual** RPC (`emitted == 0` always emits at least 1 entry even when `entry_wire > max_bytes`), because the server does not know whether the client already accumulated entries from an earlier RPC.

In `ClusterClient::read_bytes`, however, when `results` is already non-empty and `collected_wire_bytes < max_bytes`:

```rust
let remaining_bytes = if max_bytes > 0 {
    let cap = max_bytes as usize;
    if !results.is_empty() && collected_wire_bytes >= cap {
        break;
    }
    cap.saturating_sub(collected_wire_bytes).max(1) as u32
} else {
    0
};
...
for m in &msgs {
    collected_wire_bytes += ENTRY_HEADER_SIZE + m.payload.len();
}
results.extend(msgs);
```

`results.extend(msgs)` appends the next extent's response unconditionally without checking whether `collected_wire_bytes + entry_wire > cap` when `!results.is_empty()`.

### Failure scenario

1. Extent 1 (`Sealed` or `Flushed`, `[0, 4)`) holds 4 entries of `1,000` wire bytes each (`4,000` bytes total).
2. Extent 2 (`Active` or `Flushed`, `[4, 104)`) holds `1 MiB` Kafka `RecordBatch` entries.
3. Caller invokes `cluster.read_bytes(stream_id, Offset(0), 100, 4500)`:
   - Iteration 1 reads Extent 1 -> collects 4 entries (`4,000` bytes), `stop_after_batch = false`.
   - Iteration 2 sees `4000 < 4500`, sets `remaining_bytes = 500`, and sends `Read(max_bytes = 500)` to Extent 2.
   - Extent 2 sees `emitted == 0` on that RPC and emits a `1 MiB` `RecordBatch`.
   - `read_bytes` appends it unconditionally and returns `1,052,576` bytes for a `4,500`-byte cap.

The same overshoot also occurs within a single `Active` extent when Iteration 1 is served by a hedged Secondary (`role != ROLE_PRIMARY`, so `stop_after_batch == false`) and stops at `4,000` bytes because entry 4 (`1,000` bytes) would exceed `4,500`: Iteration 2 requests `remaining_bytes = 500` at offset 4 and appends entry 4 anyway (`5,000 > 4,500`).

### Recommended fix

Check each returned entry against `max_bytes` before pushing when `!results.is_empty()`:

```rust
for m in msgs {
    let entry_wire = ENTRY_HEADER_SIZE + m.payload.len();
    if max_bytes > 0 && !results.is_empty() && collected_wire_bytes + entry_wire > max_bytes as usize {
        return Ok(results);
    }
    next_offset = m.next_offset();
    collected_wire_bytes += entry_wire;
    results.push(m);
}
```

### Regression test to add

- Multi-extent `ClusterClient::read_bytes` test where Extent 1 (`Sealed`/`Flushed`) has `4 x 1 KiB` entries and Extent 2 (`Active`) starts with a `64 KiB` `RecordBatch`; verify `read_bytes(sid, Offset(0), 100, 4500)` returns only the 4 entries from Extent 1 (`<= 4,500` wire bytes), and a subsequent `read_bytes(sid, Offset(4), 100, 4500)` returns the single `64 KiB` entry (`emitted == 0` progress guarantee).

---

## CRB-002 — `seal_and_advance_epoch`'s `can_reopen_from_metadata` fast path still treats `active.max_timestamp_ms == 0` as "unset", corrupting `CreateTime == 0` extent metadata

**Severity:** Medium (overwrites a legitimate `max_timestamp = 0` on a `Sealed` extent with an earlier extent's timestamp, causing `lookup_timestamp` to return false `NotFound` and skip later matches)

**Locations:**

- `components/stream-manager/src/store.rs:2751-2777` — `StreamManagerStore::seal_and_advance_epoch` (`can_reopen_from_metadata`)
- `components/stream-manager/src/metadata.rs:3720-3738` — `MetadataStore::seal_epoch_extents_tx` (Step 3b)

### Root cause

`41478d28` (RB-005) and `305fd76a` (M4-004) removed the `> 0` timestamp sentinel guards across `metadata.rs`, including updating Step 3b of `seal_epoch_extents_tx` to write `first_timestamp` and `max_timestamp` whenever the extent is non-empty (`GREATEST(start_offset, ?) > start_offset`):

```sql
UPDATE extent
SET state = ?,
    end_offset = GREATEST(start_offset, ?),
    first_timestamp = IF(GREATEST(start_offset, ?) > start_offset, ?, first_timestamp),
    max_timestamp = IF(GREATEST(start_offset, ?) > start_offset, ?, max_timestamp),
    sealed_at = IFNULL(sealed_at, NOW(3))
WHERE stream_id = ? AND extent_id = ? AND state IN (?, ?)
```

However, `can_reopen_from_metadata` in `components/stream-manager/src/store.rs:2752-2758` still treats `active.max_timestamp_ms == 0` as "unset":

```rust
let preserved_max_ts = if active.max_timestamp_ms > 0 {
    active.max_timestamp_ms
} else {
    self.store
        .get_max_timestamp_at_or_before_epoch(stream_id, expected_epoch)
        .await?
};
```

and passes `max_timestamp_ms: preserved_max_ts` into `SealResolution` -> `bump_epoch_and_seal_allocate` -> `seal_epoch_extents_tx`.

### Failure scenario

1. Create a `StorageClass::Memory`, `TimestampType::CreateTime` stream.
2. Epoch 1 writes Extent 1 `[0, 10)` with `CreateTime = 5000` (`first_timestamp = 5000, max_timestamp = 5000`).
3. Extent 1 rolls over to Extent 2 `[10, 20)`, which ingests entries with `CreateTime = 0` (`first_timestamp = 0, max_timestamp = 0`) and seals `SealedOnly` under memory/cache backpressure (`!has_active_extent`, `active.state == ExtentState::Sealed`).
4. Client seals to reopen Epoch 2:
   - `can_reopen_from_metadata` is `true` (`!has_active_extent && storage_class == StorageClass::Memory`).
   - Because `active.max_timestamp_ms == 0`, `preserved_max_ts` queries `get_max_timestamp_at_or_before_epoch` and gets `5000` from Extent 1.
   - Step 3b updates Extent 2's row (`state IN (Active, Sealed)` and `20 > 10`), overwriting Extent 2's `max_timestamp` in MySQL from `0` to `5000` (while `first_timestamp` remains `0`).
5. Extent 1 is later trimmed (`trim_offset = 10`) and Active Extent 3 `[20, 30)` ingests `CreateTime = 4000`.
6. `ClusterClient::lookup_timestamp(stream_id, 3000)`:
   - SM `seek_timestamp` selects `Sealed` Extent 2 because its corrupted `max_timestamp` (`5000`) is `>= 3000`.
   - Client queries Extent 2 on the EN (`lookup_timestamp_extent(ExtentId(2), 10, 20, 3000)`), which sees real `max_timestamp_ms = 0 < 3000` and returns `NotFound { end_offset: Offset(20) }`.
   - `ClusterClient::lookup_timestamp` (`client/src/lib.rs:2827`) immediately returns `(Offset(20), matched_timestamp_ms: None)`, skipping Extent 3's match at `(Offset(20), Some(4000))`.

### Recommended fix

Pass `max_timestamp_ms: active.max_timestamp_ms` directly in `SealResolution` on the `can_reopen_from_metadata` branch (removing `preserved_max_ts`). Cross-epoch `timestamp_floor_ms` seeding does not depend on `SealResolution.max_timestamp_ms`: `register_epoch_replicas` (`components/stream-manager/src/store.rs:619-622`) independently queries `get_stream_timestamp_floor_and_trim` (`SELECT COALESCE(MAX(e.max_timestamp), 0) FROM extent e WHERE stream_id = ?`).

Also consider cleaning up the minor `== 0` tie-breaker in `store.rs:1357` (`else if p.end_offset == *eo && *max_ts == 0`).

### Regression test to add

- Integration test on a `StorageClass::Memory` + `TimestampType::CreateTime` stream where Extent 1 has `ts = 5000`, Extent 2 (`SealedOnly`) has `ts = 0`, epoch seal reopens Epoch 2 via `can_reopen_from_metadata`, and Extent 2's `max_timestamp` in MySQL remains `0`.

---

## CRB-003 — `AppendBatch` lacks per-entry `max_extent_capacity` validation, causing unnecessary rollovers and non-atomic partial batch commits on oversized entries

**Severity:** Medium (unnecessary active-extent seals/rollovers; partial commit + replication of earlier batch entries followed by `AppendAckError` breaks batch atomicity)

**Locations:**

- `components/extent-node/src/store/append.rs:592-658` — `ExtentNodeStore::do_append_raw_batch_and_respond`
- `components/extent-node/src/store/append.rs:800-1035` — `ExtentNodeStore::append_split_raw_batch`
- `components/extent-node/src/extent.rs:853-905` — `Extent::validate_universal_batch`

### Root cause

Both single `Append` (`do_append_and_respond`, `append.rs:431-449`) and server-pipelined `Append` (`handle_append_batch_inner`, `append.rs:1889-1906`) validate `ENTRY_HEADER_SIZE.saturating_add(payload_len) <= max_cap` up front before touching the active extent.

`do_append_raw_batch_and_respond` (`AppendBatch`, used by `append_batch`, `append_entries`, and `StreamClient`'s zero-linger auto-coalescer) does not check entry sizes against `stream.capacity_bounds()`:

1. **1-entry `AppendBatch` with `16 + payload_len > max_cap`:** `append_entries_batch` returns `ExtentFull`, so `handle_append` (`append.rs:229-335`) seals and rolls over a non-full active extent unnecessarily before discovering on retry that the entry still cannot fit.
2. **Multi-entry `AppendBatch` where entry 0 fits (`<= max_cap`) and entry 1 exceeds `max_cap`:**
   - `do_append_raw_batch_and_respond` returns `ExtentFull`.
   - `handle_append` (or `drain_follower_jobs`) seals and rolls over the active extent, retries `do_append_raw_batch_and_respond` (`ExtentFull` again), and invokes `append_split_raw_batch`.
   - `append_split_raw_batch` **commits and replicates entry 0** (`try_append_active` + `send_forward_with_init`), then hits `ExtentFull` on entry 1, rolls over a second extent, fails entry 1 on retry (`retried_after_seal == true`), and returns `AppendAckError(InternalError)` for the entire `AppendBatch`.
   - Entry 0 is now durably committed and replicated while the caller (or every coalesced waiter in `StreamClient::reader_task`) receives an error — causing silent duplicate appends if retried.

### Recommended fix

Validate every entry's `ENTRY_HEADER_SIZE.saturating_add(payload_len)` against `stream.capacity_bounds()` (`max_cap`) before attempting `append_entries_batch` (e.g., pass `max_entry_bytes: usize` into `Extent::validate_universal_batch` and map violations to an immediate `AppendAckError` with `extent_full = false`, without sealing the active extent).

### Regression test to add

- Store unit test sending a 2-entry `AppendBatch` `[valid_small_entry, oversized_entry]` to a stream with `max_capacity = 64`: verify `AppendAckError` is returned promptly, `committed_offset` remains `0` (entry 0 is not partially committed), and the initial active extent `ExtentId(1)` is not rolled over.

---

## CRB-004 — `Extent::timestamp_bounds_up_to` and `ExtentFlushSnapshot::from_extent` produce inconsistent / inverted bounds if `end_offset` straddles a multi-offset entry

**Severity:** Low (defensive API invariant; current SM/quorum `end_offset`s are always entry-aligned)

**Locations:**

- `components/extent-node/src/extent.rs:1621-1669` — `Extent::timestamp_bounds_up_to`
- `components/extent-node/src/s3_codec.rs:728-785` — `ExtentFlushSnapshot::from_extent`

### Root cause

Both public helpers accept an arbitrary `end_offset: u64`, but assume `end_offset` lands on an exact entry boundary:

1. **Inverted bounds (`Some((first_ts, 0))` with `first_ts > max_ts`) on non-monotonic extents:**
   Suppose Entry 0 covers `[0, 10)` with `ts = 5000` and Entry 1 covers `[10, 20)` with `ts = 1000` (`ts_monotonic == false`). Calling `ext.timestamp_bounds_up_to(5)`:
   - Reads `first_ts = 5000` unconditionally from `arena[0..]`.
   - Enters the `ts_monotonic == false` branch (`last_span = 0`, `max_ts = 0`), breaks immediately on Entry 0 (`next_offset = 10 > 5`), and returns `Some((5000, 0))` — violating `first_ts <= max_ts` even though `byte_end_for_offset(5)` is `Some(0)` (zero complete entries -> should return `None`).
2. **Disagreement between `ts_monotonic == true` and `ts_monotonic == false`:**
   Suppose Entry 0 covers `[0, 10)` (`ts = 1000`) and Entry 1 covers `[10, 20)` (`ts = 5000`, `ts_monotonic == true`). Calling `ext.timestamp_bounds_up_to(15)` calls `lookup_entry_floor(Offset(14))` and returns `Some((1000, 5000))` (**including** straddling Entry 1), whereas the `ts_monotonic == false` branch (`if next_offset > readable_end { break; }`) and `byte_end_for_offset(15)` **exclude** Entry 1.
3. **Unaligned `actual_end_offset` in `ExtentFlushSnapshot::from_extent`:**
   `from_extent` sets `actual_end_offset = start_offset + min(end_offset - start_offset, local_span)` without floor-aligning to the last complete entry `<= end_offset`, whereas `encode_with_block_size` (`s3_codec.rs:869, 968`) stops before any straddling entry (`if next_rel > self.offset_span { break; }`) and writes the smaller complete `end_offset` into `S3ExtentFooter`. If a non-entry-aligned `end_offset` were ever passed, `s3_flusher` would see `actual_end_offset == req.end_offset` (`is_canonical = true`) and upload a `.dat` file whose footer `end_offset` is smaller than its S3 key's `end_offset`.

### Recommended fix

- In `Extent::timestamp_bounds_up_to`: check Entry 0's `span` at `arena[0..]` first and return `None` if `self.start_offset.0 + entry0_span as u64 > readable_end`; in the `ts_monotonic == true` branch, exclude a straddling entry at `readable_end - 1` by stepping back to the preceding entry's end (`entry_base - 1`).
- In `ExtentFlushSnapshot::from_extent`: floor-align `actual_end_offset` to the exclusive end of the last complete entry `<= end_offset` so `snapshot.actual_end_offset`, `snapshot.data`, and `footer.end_offset` always agree identically.

---

## CRB-005 — Minor client pre-validation & CLI / doc comment drift

**Severity:** Low (ergonomics & documentation accuracy)

**Locations:**

1. `components/client/src/lib.rs:777-796` (`StreamClient::append_entries`):
   - Checks `e.offset_span == 0`, and `writer_task` (`lib.rs:281`) guards `total_span <= u32::MAX`, but `append_entries` does not validate `total_span.checked_add(e.offset_span)` (or `u32::try_from(entries.len())` / `u32::try_from(e.payload.len())`) client-side before allocating and sending a frame that `Extent::validate_universal_batch` will reject.
2. `components/common/src/types.rs:608-609` (`ExtentInfo::first_timestamp_ms`):
   - Doc comment still reads `/// Minimum record timestamp (Unix ms) in this extent (0 when empty/unsealed).` instead of the first entry's timestamp (`entry 0`, matching `ExtentSummary` and `CreateTime` semantics).
3. `src/bin/lsctl.rs:472, 505-508` (`print_stream_table`, `print_extent_detail`):
   - Table column header is still `"MIN_TS_MS"` while printing `e.first_timestamp_ms` (JSON output already uses `first_timestamp_ms`), and `print_extent_detail` labels `[first_timestamp_ms, max_timestamp_ms]` as `"Timestamp Range: [{}, {}] ms"`, which is misleading on out-of-order `CreateTime` extents where `first_timestamp_ms > min_timestamp_ms` (e.g. `"FIRST_TS_MS"` and `"Timestamps (first/max): [{}, {}] ms"`).
4. `docs/plan/index.md:23`:
   - Follow-up note added in `0fe85722` still references `FOOTER_FLAG_TS_MONOTONIC`, which was removed in `0a8b20ec`.

---

## What Holds Up

- **Lock-free `O(log S)` monotonic `time_index` search (`305fd76a`):** `Extent::lookup_timestamp_in_range` loads `readable_end` (`committed_offset` `Acquire`) *before* `ts_monotonic` (`Acquire`), while single-writer appends store `ts_monotonic = false` (`Release`) *before* `committed_offset` (`Release`), and `ts_monotonic` is a one-way `true -> false` latch (reset only under `&mut self` in `Extent::reset()`). Any concurrent append into the tail span after `monotonic == true` is observed can only leave `time_index[last_span]` unchanged or increase it, preserving non-decreasing order across `time_index[first_span..=last_span]`.
- **Per-span / per-block max timestamp indexing & bounded scans (`41478d28`, `42e96ff3`):** Eliminates prefix-max inflation (`RB-001`), bounds RAM scans to `<= 2` 4 KiB spans (`<= 8 KiB`) and S3 cold lookups to `<= 1` Data Block GET when block-aligned/monotonic (`<= 2` mid-block under out-of-order `CreateTime`), and clamps mid-batch matches to `lo_offset`.
- **Consistent-snapshot `SeekTimestamp` + Active `min_offset` clamp (`0a8b20ec`, `41478d28`):** Executing `trim_offset`, `Sealed`/`Flushed`, `Active`, and tail queries inside one `REPEATABLE READ` transaction closes both the rollover skip race (`RB-002`) and the `NeedSmFallback` retention-GC livelock.
- **Universal 16-byte wire/arena/S3 framing & quorum watermarks:** `LogAppendTime` batch header stamping executes before SIMD CRC32 and zero-copy `ForwardBatch` slicing; `CreateTime` batch ingest is a single `memcpy` + SIMD CRC32; `AckQueue` (`assigned_offset = base + offset_span - 1`, `committed_end_offset = quorum_offset + 1`) and `SparseExtentIndex` slot sizing (`capacity.div_ceil(4096) + 1`) remain exact across variable strides.

## Verification

- `cargo clippy --workspace --all-targets -- -D warnings` — 0 warnings.
- `CARGO_TARGET_DIR=/data/repo/lake-stream/target cargo test --workspace --lib` — 248/248 unit tests passed.

# Review: RecordBatch Storage & TimestampType Commits (after fixes)

Commits reviewed (everything after `a53c99fb`):

- `0fe85722` — feat: native variable-stride RecordBatch storage, 4 KiB sparse dual index, and dual timestamp support
- `0a8b20ec` — feat: first-class per-stream Kafka CreateTime and LogAppendTime support
- `41478d28` — fix: resolve RecordBatch/TimestampType review findings (RB-001 through RB-005)
- `42e96ff3` — fix: clamp mid-batch timestamp lookup lower bound and align client/SST docs
- `4b18a648` — chore: add code review report

Scope: `extent-node` (extent, stream, store, S3 codec/reader), `client`, `stream-manager` (metadata), `docs/design.md`, `docs/plan/record-batch.md`.

The fixes hold. The anchor-aligned CreateTime miss, the mid-batch offset below `min_offset`, the SQL `> 0` sentinel on seal, the seek snapshot race, and the client `append_entry` contract are resolved in the current tree. What is left is stale design text and two convenience append APIs that still send timestamp `0`.

Reviewed by reading the fixed lookup, SST encoder, and metadata paths. The suites named in the fix commits were not re-run.

## Summary

| ID | Severity | Area | Title |
|----|----------|------|-------|
| RB2-001 | Medium | Docs | `design.md` and `record-batch.md` still describe the prefix-max binary search and the `timestamp_ms == 0` sentinel |
| RB2-002 | Medium | Client | `append` and `append_batch` still send timestamp `0` and call that `LogAppendTime` |
| RB2-003 | Low | ExtentNode RAM + S3 cold reader | An entry that crosses `max_offset` is dropped |

---

## Fixes that hold

Per-span and per-block maximums replace the prefix-max index, and the search walks forward instead of stopping on the first candidate. That removes the false miss. For the earlier counterexample (anchors at offsets 0, 16, and 32 with timestamps 5000, 1000, 3000), `lookup_timestamp_in_range(16, …, 2500)` now returns `(32, 3000)`. A span after `min_offset` whose max is at least the target contains an in-window hit, so the arena scan stays at most two spans and the S3 path at most two data-block GETs. Blocks below the target are skipped with no GET.

```rust
if next_offset > lo_offset && ts >= target_ts {
    return Some((Offset(cur_offset.max(lo_offset)), ts));
}
// ...
if candidate_span >= last_span {
    break;
}
span_idx = candidate_span + 1;
```

The S3 encoder resets `block_max_ts` when a block closes, then folds in the record that starts the next block. `decode_time_index` accepts a non-monotonic index and rejects a block max above `footer.max_timestamp_ms`.

`seek_timestamp` takes one `REPEATABLE READ` snapshot before the sealed query, so a rollover committed during `after_sealed_query` cannot swap in a later active extent. Seal and reconcile write `first_timestamp` and `max_timestamp` whenever `end_offset > start_offset`, including a real `0`. `committed_data` returns an empty buffer if `byte_end_for_offset` fails. `ForwardInitExtent` calls `set_timestamp_type`. `StreamClient::append_entry` now documents the stream policy.

The 16-byte header, floor-aligned reads, and inclusive quorum watermark from the original commits are unchanged and still consistent.

---

## RB2-001 — Design docs still describe the prefix-max binary search and the zero sentinel

**Severity:** Medium (following the doc reintroduces the anchor-aligned miss, or the `timestamp_ms == 0` collision)

**Locations:**

- `docs/design.md` — Byte-Sparse Dual Extent Index
- `docs/plan/record-batch.md` — sections 1 and 3

`docs/design.md` says the index slot stores a per-span maximum, then tells the reader to update `running_max_ts` and to binary-search `time_index`:

> **Timestamp lookup (`lookup_timestamp_in_range`):** Binary-search `time_index[first_span..=last_span]` (`<= 16` steps) to isolate a single 4 KiB span, then linearly scan entries inside that span bounded by `[min_offset, readable_end)`.

That search is valid only for a monotonic prefix-max. The code stores a per-span max and walks the index linearly (`first_span_ge_timestamp` is `Iterator::find`). Implementing the documented binary search on the current index would miss a later span whose max is the first in-window match.

`docs/plan/record-batch.md` sections 1 and 3 still specify `timestamp_ms == 0` as LogAppendTime and say the primary rewrites only zero timestamps. `append_entries_batch` keys off `TimestampType` and rewrites every entry under LogAppendTime.

---

## RB2-002 — `append` and `append_batch` still send timestamp `0` and call that LogAppendTime

**Severity:** Medium (a CreateTime stream written through these helpers persists Unix epoch `0`)

**Locations:**

- `components/client/src/lib.rs` — `StreamClient::append_batch`
- `components/client/src/lib.rs` — `ClusterClient::append`

`StreamClient::append_entry` documents the stream policy. These two do not:

```rust
/// Append a batch of stride-1 records (`offset_span = 1`, `LogAppendTime`) in a single
/// universally framed `AppendBatch` RPC.
pub async fn append_batch(
    ...
        packed.put_u64(0); // LogAppendTime
```

`ClusterClient::append` has the same comment and passes `0` into `append_entry`. On a CreateTime stream the primary stores Unix epoch `0`, and a later lookup for any target above `0` skips those records.

---

## RB2-003 — An entry that crosses `max_offset` is dropped

**Severity:** Low (seek, quorum, and seal ends are entry-aligned; a mid-batch upper bound is not)

**Locations:**

- `components/extent-node/src/extent.rs` — `Extent::lookup_timestamp_in_range`
- `components/extent-node/src/s3_reader.rs` — `S3ReadCache::lookup_timestamp_by_key`

Both lookups require the entry to end at or before the exclusive end. RAM breaks when `next_offset > readable_end`. S3 requires `entry_end <= hi_rel`. A `max_offset` inside a multi-offset batch becomes “not found” even when that batch’s timestamp matches.

Quorum and seal ends are entry-aligned, so the seek path does not hit this. A caller that passes a mid-batch upper bound does.

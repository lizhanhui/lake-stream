# Review: RecordBatch Storage & TimestampType Commits

Commits reviewed:

- `0fe85722` — feat: native variable-stride RecordBatch storage, 4 KiB sparse dual index, and dual timestamp support
- `0a8b20ec` — feat: first-class per-stream Kafka CreateTime and LogAppendTime support

Scope: `extent-node` (extent, stream, store, S3 codec/reader), `client`, `stream-manager` (metadata), `rpc`, `common`.

The two commits land a coherent RecordBatch layout and a real per-stream timestamp policy. The append path, the `first_timestamp` exact-match shortcut, and the whole-extent `NeedSmFallback` fix hold up. Two lookup bugs return the wrong offset for the Kafka case these commits are built for.

Reviewed by reading the combined diff `HEAD~2..HEAD`. The suites cited in the commit messages were not re-run.

## Summary

| ID | Severity | Area | Title |
|----|----------|------|-------|
| RB-001 | High | ExtentNode RAM + S3 cold reader | Out-of-order `CreateTime` lookup misses the match when `min_offset` sits on a later sparse anchor |
| RB-002 | Medium | ExtentNode RAM + S3 cold reader | A matching batch that starts before `min_offset` is returned at its base offset |
| RB-003 | Medium | Stream Manager SQL | Metadata still treats timestamp `0` as unset |
| RB-004 | Medium | Client | Docs still describe the `timestamp_ms == 0` sentinel the server removed |
| RB-005 | Low | S3 codec comments | Footer comment still documents `FOOTER_FLAG_TS_MONOTONIC` and a 12-byte header |

---

## RB-001 — Out-of-order `CreateTime` lookup misses the match when `min_offset` sits on a later sparse anchor

**Severity:** High (wrong `ListOffsets` / `lookup_timestamp` answer)

**Locations:**

- `components/extent-node/src/extent.rs` — `Extent::lookup_timestamp_in_range` (`may_need_cross_span`)
- `components/extent-node/src/s3_reader.rs` — `S3ReadCache::lookup_timestamp_by_key` (`may_need_cross_block`)

### Root cause

`SparseExtentIndex::time_index` is a prefix-max. `lookup_timestamp_in_range` binary-searches that prefix and then scans only the candidate span, unless this guard is true:

```rust
let may_need_cross_span = candidate_span == first_span && lo_offset > cur_offset;
let span_byte_limit = if may_need_cross_span || candidate_span + 1 >= idx_len {
    committed_bytes
} else {
    let (_, next_bp) = self.index.offset_entry(candidate_span + 1);
    (next_bp as usize).min(committed_bytes)
};
```

The guard is false when `lo_offset` is the anchor of its span. For a Kafka batch of at least 4 KiB, every batch is its own anchor (`INDEX_INTERVAL_BYTES = 4096`), so a trim or `min_offset` on any later batch boundary takes this path. The prefix-max was set by an earlier record, the candidate span has no in-window match, and later spans are never scanned.

The cold path has the same hole:

```rust
let may_need_cross_block = candidate_block == first_block
    && lo_rel > cached_footer.offset_index[first_block].rel_offset;
let end_scan_block = if may_need_cross_block {
    last_block
} else {
    candidate_block
};
```

A `min_offset` equal to the first record of a later data block returns a false miss.

### Counterexample

Each entry is 4096 bytes, so each entry is its own sparse anchor:

| offset | timestamp |
|--------|-----------|
| 0 | 9000 |
| 1 | 1000 |
| 2 | 8000 |

`lookup_timestamp_in_range(1, u64::MAX, 5000)` should return `(2, 8000)`. It returns `None`. The primary path then answers with the quorum tail and `matched_timestamp_ms: None`, so `ListOffsets` jumps to the end.

`out_of_order_create_time_lookup_across_sparse_spans` does not catch this. It uses 256-byte entries and `min_offset = 110`, which falls in the middle of span 0, so `lo_offset > anchor` and the function scans the rest of the extent.

### Secondary: the cross-span path is not a 4 KiB scan

When the guard does trip, `span_byte_limit` is `committed_bytes`. That is a scan to the end of the extent, not the claimed O(log S) + 4 KiB bound. On S3, a `min_offset` in the middle of a block is correct and issues one GET per remaining block (up to ~2,048 for a 256 MiB extent). The `lookup_timestamp_by_key` doc comment still says at most one data-block fetch.

Whole-extent retention does not hit the false miss, because `trim_offset` lands on an extent boundary and the window starts at entry 0. It does hit any in-extent `min_offset` on an anchor, which is the normal shape of a 4 KiB-or-larger RecordBatch, and the shape of the `trim_offset = 4` case the integration test already requires.

### Fix

Keep walking later spans whenever `candidate_span == first_span` and the prefix-max may have been set by a record before the window (`first_span > 0` or `lo_offset > anchor`), and stop at the first in-window hit. Apply the same rule to `may_need_cross_block`.

---

## RB-002 — A matching batch that starts before `min_offset` is returned at its base offset

**Severity:** Medium (retained `ListOffsets` answer can point at a trimmed offset)

**Location:** `components/extent-node/src/extent.rs` — `Extent::lookup_timestamp_in_range`

```rust
// Match entries whose range overlaps `[lo_offset, readable_end)`.
if next_offset > lo_offset && ts >= target_ts {
    return Some((Offset(cur_offset), ts));
}
```

`cur_offset` can be less than `lo_offset`. An entry covering `[0, 100)` with `min_offset = 50` returns offset 0. The integration test states that `lookup_timestamp` must not return an offset below `trim_offset`. Stride-1 records hide it. A RecordBatch with `offset_span > 1` does not. The retained answer is `max(entry_base, min_offset)`.

The S3 scan has the sibling problem in the other direction: `entry_end <= hi_rel` drops a batch that crosses `max_offset`, so a clamp inside a batch becomes `NotFound` at the clamp point.

Production GC advances `trim_offset` to a deleted extent's `end_offset`, which is entry-aligned when extents seal on entry boundaries. A `trim_offset` that lands inside a multi-offset batch still returns the batch base.

---

## RB-003 — Metadata still treats timestamp `0` as unset

**Severity:** Medium (stale `max_timestamp` / `first_timestamp` after a correction to Unix epoch)

**Locations:**

- `components/stream-manager/src/metadata.rs` — epoch seal `UPDATE extent`
- `components/stream-manager/src/metadata.rs` — `record_extent_flushed`
- `components/stream-manager/src/metadata.rs` — `upsert_reconciled_extent_tx`

The append path now stores CreateTime `0` verbatim. The seal, flush, and reconcile updates do not:

```sql
first_timestamp = IF(GREATEST(start_offset, ?) > start_offset AND ? > 0, ?, first_timestamp),
max_timestamp = IF(GREATEST(start_offset, ?) > start_offset AND ? > 0, ?, max_timestamp),
```

The same `> 0` and `VALUES(...) = 0` guards are in `record_extent_flushed` and `upsert_reconciled_extent_tx`. A retained prefix whose real max is 0 cannot overwrite a stale non-zero `max_timestamp`. `seek_timestamp` then selects that extent (`max_timestamp >= target`) and the client stops there, so a later extent that actually holds the timestamp is never queried. `first_timestamp` has the same stuck-value problem, and the exact-match shortcut trusts it:

```rust
let exact_match =
    if target_ts <= ext.first_timestamp_ms && ext.start_offset >= trim_offset {
        Some((Offset(ext.start_offset), Some(ext.first_timestamp_ms)))
    } else {
        None
    };
```

A fresh row whose first write is already 0 stays correct, because the column default is 0. Any later correction to 0 is dropped.

---

## RB-004 — Client docs still describe the sentinel the server removed

**Severity:** Medium (callers that follow the comment persist Unix epoch `0` on a `CreateTime` stream)

**Location:** `components/client/src/lib.rs` — `StreamClient::append_entry`

```rust
/// Append a single entry spanning `offset_span` (`>= 1`) logical offsets.
///
/// - `timestamp_ms == 0`: server stamps monotonic `LogAppendTime`.
/// - `timestamp_ms > 0`: server preserves client-supplied `CreateTime` verbatim.
```

`do_append_and_respond` keys off `stream.timestamp_type()` only. On a CreateTime stream, `append()` and `append_entry(..., 0)` persist Unix epoch 0, and `ListOffsets` for any target above 0 skips those records. On a LogAppendTime stream, a positive client timestamp is overwritten. `ClusterClient::append` is documented as LogAppendTime and always sends 0. The coalesced ack path branches on `AppendBatchAck.timestamp_type` and does the right thing. This comment does not.

---

## RB-005 — Footer comment still documents the removed monotonic flag

**Severity:** Low (comment drift)

**Location:** `components/extent-node/src/s3_codec.rs` — file header and `S3ExtentFooter` layout comment

The comment still documents `FOOTER_FLAG_TS_MONOTONIC` (bit 0 of `flags`) and an uncompressed data layout of `[len: u32 BE][timestamp_ms: u64 BE][payload]`. The flag was removed in `0a8b20ec`. The on-disk entry header is 16 bytes: `[payload_len: u32 BE][timestamp_ms: u64 BE][offset_span: u32 BE][payload]`. `S3ExtentFooter` itself matches that layout.

---

## What holds up

- The 16-byte entry header, floor-aligned reads, and `assigned_offset = base + offset_span - 1` match the inclusive watermark from `extent.last_offset()`. Quorum accounting stays consistent. `committed_end_offset` is `quorum_offset + 1`, so the visible tail stays on an entry boundary.
- LogAppendTime rewrites the arena header before the CRC and forwards that slice. CreateTime is a single `memcpy`. Secondaries replicate the primary bytes.
- `target_ts <= first_timestamp` is the right exact-match rule for an out-of-order log, as long as `first_timestamp` is entry 0 and not the minimum. The rename from `min_timestamp` is what makes that shortcut valid.
- The active-extent fallback passes `min_offset = trim_offset.max(extent.start_offset)`, so a trimmed high CreateTime on an earlier extent no longer livelocks `NeedSmFallback` when the next extent starts at the trim point.
- `RegisterExtent` applies `timestamp_type`. `ForwardInitExtent` decodes the field and ignores it (`_timestamp_type`). That is safe because a new epoch only arrives through `RegisterExtent`, and the type is immutable for the life of the stream.

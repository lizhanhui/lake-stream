# Review: RecordBatch Storage & TimestampType Commits

Commits reviewed:

- `0fe8572` — feat: native variable-stride RecordBatch storage, 4 KiB sparse dual index, and dual timestamp support
- `0a8b20e` — feat: first-class per-stream Kafka CreateTime and LogAppendTime support

Scope: `extent-node` (extent, stream, store, S3 codec/reader), `client`, `stream-manager` (metadata), `rpc`, `common`.

> Breaking changes are acceptable and preferred during development, so in-place edits to `V1__initial_schema.sql`, the FlatBuffers schema, and the S3 SST format are **not** listed as issues.

## Summary

| ID | Severity | Area | Title | Status |
|----|----------|------|-------|--------|
| RB-001 | High | ExtentNode RAM + S3 cold reader | Out-of-order `CreateTime` lookup misses matches when `min_offset` is anchor/block-aligned | Reproduced |
| RB-002 | High | Client + Stream Manager | `seek_timestamp` non-snapshot reads + `active_min_offset` clamp can skip the matching extent | By inspection |
| RB-003 | Low | ExtentNode | `committed_data()` falls back to unsealed bytes when `byte_end_for_offset` fails | By inspection |
| RB-004 | Low | ExtentNode replication | `ForwardInitExtent.timestamp_type` is decoded but discarded on Secondaries | By inspection |
| RB-005 | Low | Stream Manager SQL | Upserts still treat `first_timestamp = 0` as "unset" | By inspection |

---

## RB-001 — Out-of-order `CreateTime` lookup misses matches when `min_offset` is anchor/block-aligned

**Severity:** High (wrong `ListOffsets` / `lookup_timestamp` answers on data written only by the new code)

**Locations:**

- `components/extent-node/src/extent.rs:1723` — `Extent::lookup_timestamp_in_range` (`may_need_cross_span`)
- `components/extent-node/src/s3_reader.rs:1149` — `S3ReadCache::lookup_timestamp_by_key` (`may_need_cross_block`)

### Root cause

`SparseExtentIndex::time_index[k]` (RAM) and `TimeIndexBlock` (S3) store the **prefix-max** timestamp through span/block `k`, i.e. the max over *all* entries from the start of the extent. Under out-of-order `CreateTime`, entries **before** `min_offset` can inflate `time_index` for every later span.

Both lookups binary-search `time_index[first_span..=last_span]` for the first value `>= target_ts`. When earlier entries inflated the prefix max, the search lands on `first_span` even though nothing in `first_span` at or after `lo_offset` matches. The code only widens the scan beyond the candidate span when:

```rust
candidate_span == first_span && lo_offset > cur_offset   // RAM
candidate_block == first_block && lo_rel > offset_index[first_block].rel_offset   // S3
```

This only covers inflation from entries *inside* `first_span` that precede `lo_offset`. It misses inflation from entries in **earlier spans** (`first_span > 0`) when `lo_offset` lands exactly on the anchor of `first_span`. The scan then stops at the end of `first_span` and returns `None` / `NotFound`, although a later span contains a match.

Kafka `RecordBatch`es of 4 KiB or more each become their own sparse anchor, so almost every `min_offset` (e.g. `trim_offset`, `active_min_offset` from RB-002's fix path, `ListOffsets` from a committed offset) is anchor-aligned in practice.

### Reproduction (RAM)

256-byte entries, 16 per 4 KiB span, `offset_span = 1`:

- span 0: `[5000, 1000 x15]`
- span 1: `[1000 x16]`
- span 2: `[3000]` at offset 32

`time_index = [5000, 5000, 5000]`.

```rust
ext.lookup_timestamp_in_range(/* min_offset = span-1 anchor */ 16, u64::MAX, 2500)
// got:      None
// expected: Some((Offset(32), 3000))
```

Search lands on span 1 (`time_index[1] = 5000 >= 2500`), `lo_offset == anchor` so `may_need_cross_span = false`, scan stops at the span 2 anchor.

### Reproduction (S3 cold)

10 x 256-byte entries, timestamps `[5000, 1000 x7, 3000, 1000]`, encoded with `block_size = 512`:

- block anchors `[0, 2, 4, 6, 8]`, `time_index = [5000, 5000, 5000, 5000, 5000]`

```rust
cache.lookup_timestamp_by_key(&f, &key, sid, eid, /* min_offset */ 2, 0, 2500)
// got:      NotFound { end_offset: 10 }
// expected: Found { offset: 8, timestamp_ms: 3000 }
```

### Secondary issue: unbounded cross-span / cross-block scan

When the cross-span/cross-block path *does* trigger, it scans linearly to `readable_end` / `last_block`. On S3 this issues one range GET per Data Block (up to ~2,048 for a 256 MiB extent), contradicting the "at most 1 Data Block fetch" claim in the `lookup_timestamp_by_key` doc comment and `docs/plan/record-batch.md`.

### Recommended fix

Prefer the clean redesign over patching the condition:

- Store a **per-span / per-block max** (`span_max_ts[k]` = max timestamp of entries whose start lies in span `k`) instead of a prefix max, in both `SparseExtentIndex::time_index` and S3 `TimeIndexBlock`.
- Lookup: iterate spans/blocks starting at `first_span`, skip any with `span_max_ts < target_ts` (no data touched), and scan only the first span/block that can contain a match, stepping to the next qualifying span if the scan within it is exhausted (only possible in `first_span` due to `lo_offset` skipping).
- Keep the existing O(1) whole-extent rejection (`max_timestamp_ms < target_ts`).
- Removes `may_need_cross_span` / `may_need_cross_block` entirely, and makes the S3 path touch at most the Data Blocks that actually contain a candidate (normally 1).
- `timestamp_bounds_up_to`'s trimmed-prefix path then needs a max over `span_max_ts[0..last_span]` (or keep a separate prefix-max array purely for that cold DR/seal path).

Minimal alternative (if keeping prefix max): widen the condition to

```rust
candidate == first && (first > 0 || lo_offset > anchor)
```

and accept the unbounded scan cost.

### Regression tests to add

- `extent.rs`: the RAM scenario above (anchor-aligned `min_offset`, inflation from span 0, match in span 2).
- `s3_reader.rs`: the S3 scenario above (block-aligned `min_offset`, inflation from block 0, match in block 4), plus an assertion on `range_calls` to lock in the bounded-fetch behavior.

---

## RB-002 — `seek_timestamp` non-snapshot reads + `active_min_offset` clamp can skip the matching extent

**Severity:** High (consumers seek past records under a concurrent rollover)

**Locations:**

- `components/stream-manager/src/metadata.rs:1942` — `MetadataStore::seek_timestamp`
- `components/client/src/lib.rs:2729` — `ClusterClient::lookup_timestamp` (`active_min_offset`)

### Root cause

`seek_timestamp` runs three independent pool queries with no shared snapshot:

1. `SELECT trim_offset FROM stream`
2. Earliest retained `Sealed`/`Flushed` extent with `max_timestamp >= target_ts`
3. Fallback: latest `Active` extent

Commit `0a8b20e` changed the client to pass `min_offset = max(trim_offset, extent_info.start_offset)` to the Primary when SM returns an `Active` extent. The justification ("SM has authoritatively proved no retained Sealed/Flushed extent before `extent_info.start_offset` matches") only holds if queries 2 and 3 observe the same state.

### Failure scenario

1. Active extent X `[100, 200)` contains the only match for `target_ts`.
2. SM query 2 runs: X is still `Active`, so no sealed match.
3. Rollover commits: X becomes `Sealed`, Y `[200, …)` becomes `Active`.
4. SM query 3 runs: returns Y.
5. Client sets `active_min_offset = max(trim, 200) = 200` and queries the Primary.
6. X is still in Primary RAM and not evicted, so `latest_evicted_end_offset` does not exceed 200 and there is no `NeedSmFallback`. The Primary searches only `[200, …)` and returns a later match or the tail.

Result: `lookup_timestamp` returns an offset past the true first match, so the consumer skips records in X. Before this commit, `min_offset = trim_offset` covered X and the race was benign.

### Recommended fix

Either:

- Run queries 1–3 inside a single `REPEATABLE READ` transaction (`START TRANSACTION WITH CONSISTENT SNAPSHOT`) so the "no sealed match before Active.start_offset" proof is consistent; or
- Have SM return an explicit `proved_no_match_before: u64` (the `start_offset` of the Active extent **as seen by the same snapshot** as the sealed query) and have the client clamp to that instead of `extent_info.start_offset`.

The first option is the smallest change. Add an integration test that interleaves a rollover between the two queries (e.g. via a test hook) to lock it in.

---

## RB-003 — `committed_data()` falls back to unsealed bytes when `byte_end_for_offset` fails

**Severity:** Low (defensive; not observed)

**Location:** `components/extent-node/src/extent.rs` — `Extent::committed_data`

```rust
let cb = if limit != LIMIT_OPEN && limit < committed {
    self.byte_end_for_offset(limit)
        .unwrap_or_else(|| self.committed_bytes.load(Ordering::Acquire)) as usize
} ...
```

If `byte_end_for_offset(limit)` returns `None` (e.g. `u32` conversion failure or empty index), the fallback returns **all** `committed_bytes`, including entries beyond the downward-corrected seal limit. These bytes never reached quorum, and flushing them to S3 would resurrect uncommitted data.

**Fix:** treat `None` as an internal error, or fall back to `0` / skip the flush rather than over-including.

---

## RB-004 — `ForwardInitExtent.timestamp_type` is decoded but discarded on Secondaries

**Severity:** Low (correct today, inconsistent with commit message)

**Location:** `components/extent-node/src/store/forward.rs` (`_timestamp_type`)

The Secondary destructures `timestamp_type` from `ForwardInitExtent` but ignores it, so a stream created via `ForwardInitExtent` keeps the default `LogAppendTime` until a later `RegisterExtent` (e.g. on promotion) sets the real type. Behavior is currently correct because Secondaries copy timestamps verbatim from the Primary and promotion goes through `RegisterExtent`. However:

- The commit message and `docs/plan/timestamp-type.md` describe it as "propagated".
- Any future Secondary-side logic that branches on `stream.timestamp_type()` would silently see the wrong value.

**Fix:** pass it to `try_create_stream` / `set_timestamp_type` like `storage_class`, or remove the field from `ForwardInitExtent` if it is intentionally unused.

---

## RB-005 — SQL upserts still treat `first_timestamp = 0` as "unset"

**Severity:** Low (harmless today; diverges from plan)

**Location:** `components/stream-manager/src/metadata.rs` — sealed-extent upserts, `UPDATE … SET state = Sealed`, and `UpdateExtentFlushed` paths, e.g.

```sql
first_timestamp = IF(state = ? OR VALUES(first_timestamp) = 0, first_timestamp, VALUES(first_timestamp))
first_timestamp = IF(first_timestamp = 0 AND ? > 0, ?, first_timestamp)
```

`docs/plan/timestamp-type.md` §2 says non-empty `CreateTime` extents may legitimately carry `first_timestamp = 0` (Unix epoch 0) and that guards should use `end_offset > start_offset` rather than `> 0`. A real `first_timestamp = 0` currently never overwrites a non-zero stale value. Because the column default is also `0`, there is no observable bug yet, but the semantics are ambiguous.

**Fix:** gate timestamp updates on "extent non-empty" (`end_offset > start_offset`) / state transition rather than on the timestamp value being non-zero.

---

## Verified correct

- Arena publish ordering (bytes, then timestamp bounds, then sparse index, then `committed_offset` Release) is sound for lock-free readers.
- `validate_universal_batch` covers truncated headers, truncated payloads, trailing bytes, `offset_span = 0`, and `u32` span overflow.
- `LogAppendTime` batch stamping rewrites headers in the arena **before** the CRC update and before the zero-copy `ForwardBatch` slice is taken, so replicas receive identical bytes and checksums match.
- The `first_timestamp` exact-match shortcut is correct in both `MetadataStore::seek_timestamp` (`target_ts <= first_ts && start_offset >= trim_offset`) and `S3ReadCache::lookup_timestamp_by_key` (`lo_offset == start_offset && target_ts <= first_ts`).
- `AppendBatchAck.timestamp_type` correctly disambiguates coalesced waiter timestamps in `StreamClient::reader_task`, including `CreateTime = 0`.

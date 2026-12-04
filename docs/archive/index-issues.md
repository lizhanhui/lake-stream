# S3 v4 SST Footer & Dual Sparse Index: Review Issues

Review of commit `be7299c` ("Replace S3 extent format with RocksDB-style v4 SST footer and dual sparse indices") on `opt/s3-file-footer`, against the goals in `docs/plan/index.md`.

Verification run during review:

- `cargo test -p extent-node --lib s3_`: 34/34 pass
- Temporary probe tests (multi-threaded concurrent readers against `MockFetcher`, since removed) to measure S3 call counts under concurrency; results are quoted below.
- Live MySQL/S3 integration suites (`s3_flush_integration`, `timestamp_lookup_integration`) were **not** run.

Status: **not ready to merge** until ISSUE-1 and ISSUE-2 are fixed. These two break the plan's headline goal of fewer S3 GETs whenever several readers hit the same extent at once.

---

## Plan conformance summary

Implemented as specified:

- **File layout:** 128-byte `S3ExtentFooter` with the exact field offsets, `footer_crc32` over `[0..116]`, magic `LKSTSEXT`, version 4, and every layout rule in `validate_layout`.
- **Block framing:** a 5-byte trailer on every block, with the CRC covering the contents plus the compression byte. Blocks that don't shrink under compression are stored as `Compression::None`.
- **Data blocks:** cut by byte size (`DEFAULT_S3_DATA_BLOCK_BYTES = 128 KiB`). A record larger than that gets its own 1-record block.
- **Sparse indices:** `OffsetIndexBlock` (12 B/entry) and `TimeIndexBlock` (8 B/entry, running max). Index blocks are compressed only when the raw index is at least 256 B.
- **Lookup logic:** the `partition_point` searches are correct, including duplicate timestamps that straddle a block boundary.
- **Footer/index load:** one suffix GET (`TAIL_FOOTER_PREFETCH_BYTES = 64 KiB`), checked against `footer.file_size` for truncation. When the index starts before the fetched tail, the missing prefix is fetched and stitched on.
- **Footer cache:** bounded by bytes (`DEFAULT_MAX_CACHED_FOOTERS = 4096`, `DEFAULT_MAX_CACHED_FOOTER_BYTES = 32 MiB`).
- **Transport:** `get_object_range` takes `u64` bounds. `get_object_suffix` falls back to a full `get_object` on HTTP 416.
- **Write path:** `ExtentFlushSnapshot::from_extent` is O(1), and encoding is a single forward pass on `spawn_blocking`.
- **Stats:** `S3ReadCacheStats` and the `s3_read_cache_*` metrics are wired up.

---

## ISSUE-1 (must fix): Multi-block reads can repeat the same S3 GET

**Where**

- `components/extent-node/src/s3_reader.rs:627`: `S3ReadCache::load_block_range`
- `components/extent-node/src/s3_reader.rs`: the coalescing loop in `read_extent_by_key`

**Problem**

`load_block_range` never registers its blocks in `in_flight_chunks`. The single-block path (`load_block`) does. So when several readers miss the same run of blocks at the same time, each one issues its own coalesced range GET for the same bytes. A `load_block` leader already fetching one of those blocks doesn't stop it either.

The plan (Step 3 and Step 4) requires single-flight on **both** `in_flight_footers` and `in_flight_chunks`.

**Evidence**

8 concurrent `read_extent_by_key(.., 0, 100)` calls on a 300-record extent with 4 KiB blocks (43 blocks, zstd) and 20 ms fetch latency produced:

```
suffix=1 range=6
```

Expected: `suffix=1 range=1`.

The existing test `byte_bounded_cache_and_single_flight_dedup_for_footers_and_blocks` reads only 10 records, so it only covers block 0 through `load_block` and never reaches the coalesced path.

**Fix**

- Register every block in the run under `in_flight_chunks`, holding one guard per block or a shared watch channel.
- Shrink the run so it starts after any block that already has a leader, or wait on that leader.
- Add a multi-threaded test: N readers over a multi-block range, asserting exactly 1 range GET.

---

## ISSUE-2 (must fix): Concurrent cold readers lose the "1 GET for small extents" benefit

**Where**

- `components/extent-node/src/s3_reader.rs:459`: `load_footer_index` returns `Some((tail_start_offset, tail_bytes))` only to the leader
- `components/extent-node/src/s3_reader.rs`: `hydrate_block_from_tail`, used by `read_extent_by_key` and `lookup_timestamp_by_key`

**Problem**

1. The leader fetches the suffix and inserts the footer into the cache. On return, its `SingleFlightGuard` drops and wakes the followers.
2. Only after that does the leader decode the tail-covered Data Blocks from `tail_bytes` and insert them into the block cache.
3. Followers get `maybe_tail = None`. They usually find nothing in the block cache, because the leader is still decompressing, so they fall through to `load_block` / `load_block_range` and issue range GETs for bytes the leader already holds.

**Evidence**

8 concurrent readers of a whole 150-record object (about 4 KiB, zstd, 1 KiB blocks, 5 ms fetch latency), over 30 rounds:

```
small-extent extra range GETs (worst of 30 rounds): 6
```

Expected: 0 range GETs, meaning 1 suffix GET in total. The plan's "1 S3 GET total for <= 64 KiB extents" holds only when a single reader is cold.

**Fix (pick one)**

- Inside `load_footer_index`, before the guard drops, decode every Data Block covered by the tail buffer and insert it into the block cache. Small extents have only a few blocks.
- Or keep `(tail_start, tail_bytes)` in a short-lived side cache keyed by `FooterCacheKey` so followers can decode blocks from it too.

Add a multi-threaded test asserting `range_calls == 0` with N concurrent cold readers on a small extent, for both `read_extent_by_key` and `lookup_timestamp_by_key`.

---

## ISSUE-3 (should fix): The encoder can panic in release builds when `record_count` and `data` disagree

**Where**

- `components/extent-node/src/s3_codec.rs:638`: `ExtentFlushSnapshot::from_extent` counts records with `extent.message_count()`
- `components/extent-node/src/s3_codec.rs:754`: the record walk in `encode_with_block_size`, guarded only by `debug_assert!`

**Problem**

`message_count()` is `committed_offset - start_offset` and ignores the seal `limit`. `committed_data()` does honour `limit`: when `limit < committed_count`, it cuts the bytes at `index_lookup(limit)`. If `req.end_offset > start_offset + limit`, then `record_count` is larger than the number of records in `data`.

The walk then slices `data[pos..pos + 4]` past the end. In a release build that panics inside `spawn_blocking`, the encode returns a `JoinError`, and the flush fails on every retry. v3 computed chunk boundaries from the index instead of walking the bytes, so it never panicked here.

**Fix**

- Bound `record_count` by `extent.readable_count()` instead of `message_count()` in `from_extent`.
- Make the encoder stop if `pos + RECORD_HEADER_SIZE > data_len` or `pos + rec_bytes > data_len`, and set `record_count`, `actual_end_offset` and `max_timestamp_ms` from what it actually walked, rather than relying on `debug_assert!`.
- Add a unit test: a sealed extent with `limit < committed_count` and a requested `end_offset` beyond `limit`.

---

## ISSUE-4 (should fix): A block's record count isn't checked against the offset index

**Where**

- `components/extent-node/src/s3_codec.rs:1063`: `decode_data_block_records`
- `components/extent-node/src/s3_reader.rs`: the `emit_block` closure and the visible-slice code in `lookup_timestamp_by_key`

**Problem**

Offsets returned to clients come from `offset_index[b].rel_offset` plus each record's position in the block. Nothing checks that the decoded block holds exactly `block_record_count(b)` records, i.e. the next entry's `rel_offset` (or `footer.record_count`) minus this one's. The CRC catches corruption on disk, but not an encoder or index bug. A mismatch would silently return wrong offsets, or clip records through `.min(recs.len())`.

**Fix**

After decoding, compare `records.len()` with the count derived from the index, and return `CorruptData` on mismatch. It's one comparison on each of the three decode paths: `hydrate_block_from_tail`, `load_block` and `load_block_range`.

---

## ISSUE-5 (perf, should fix): Decode allocations and decompression on async worker threads

**Where**

- `components/extent-node/src/s3_codec.rs:120`: `Compression::decompress`
- `components/extent-node/src/s3_codec.rs:1063`: `decode_data_block_records`
- `components/extent-node/src/s3_reader.rs`: `hydrate_block_from_tail`, `load_block`, `load_block_range`

**Problem**

1. Every Data Block is decoded with `max_decompressed_size = DEFAULT_MAX_CHUNK_DECOMPRESSED_BYTES` (256 MiB). `zstd::bulk::decompress` reserves `Vec::with_capacity(256 MiB)`, and `lz4::block::decompress` allocates a zeroed 256 MiB buffer, for every 128 KiB block. This was the same in v3, but with blocks now about 64x smaller and more numerous, the overhead per byte is much higher.
2. Each record is copied into its own allocation with `Bytes::copy_from_slice`. A 128 KiB block of 32 B records makes about 4K small allocations.
3. Decompression and parsing run inline on Tokio worker threads. `load_block_range` can decompress up to 4 MiB, around 32 blocks, while holding a `fetch_sem` permit.

**Fix**

- Bound the decompression buffer by the real size: the zstd frame content size, or `max(footer.target_block_size, largest single record)`. Alternatively, store each block's raw length in the offset index on a future format bump.
- Wrap the decompressed buffer once with `Bytes::from(raw)` and hand out `raw.slice(..)` per record (zero-copy).
- Move multi-block decode to `spawn_blocking`, or decode only when the block is large.

---

## ISSUE-6 (nit): An empty extent can carry a meta block, which the spec forbids

**Where**

- `components/extent-node/src/s3_codec.rs:407`: `S3ExtentFooter::validate_layout`

**Problem**

Decoder rule 4 in the plan says an empty extent must have `file_size == 128`. The code still accepts `meta_block_size > 0` when `record_count == 0`, which gives an empty extent `file_size > 128`.

**Fix**

When `record_count == 0`, also require `meta_block_handle == BlockHandle::default()`, or update the plan if a meta block on an empty extent is meant to be allowed.

---

## ISSUE-7 (docs): v3 references left behind

**Where**

- `docs/design.md:650`: "binary search RAM or S3 chunk_max_timestamps"
- `docs/plan/stream-timestamp.md:109`: "Binary search chunk_max_timestamps + load 1 chunk"
- `docs/plan/stream-timestamp.md:436`: "S3 `.dat` v3 (`80B` header + `chunk_max_timestamps` index)"
- `tests/timestamp_lookup_integration.rs:342`: doc comment mentions the `chunk_max_timestamps` index

**Fix**

Replace these with the v4 wording (footer + `TimeIndexBlock` + a single Data Block). Optionally rename the `s3_read_cache_headers` metric to `..._footers`; the source field is already `cached_footers`.

---

## Test coverage gaps (against plan Step 4)

| # | Plan requirement / risk | Status |
|---|---|---|
| T-1 | Footer rejects overlapping or out-of-bounds sections (`validate_layout`) | **Missing.** Only bad magic, version, CRC and short buffer are tested. |
| T-2 | `decode_offset_index` / `decode_time_index` reject bad input (non-zero first entry, out-of-order `rel_offset`/`block_offset`, non-monotonic or > `max_timestamp_ms` time index, raw size mismatch) | **Missing.** |
| T-3 | Compressed index blocks (raw index >= 256 B, i.e. >= 22 blocks with Zstd/Lz4) | **Not exercised.** Every committed test with many blocks uses `Compression::None`. A probe confirmed a zstd index with 43 blocks decodes correctly, but there is no regression test. |
| T-4 | Small extent: cold `lookup_timestamp` = 1 S3 call total | **Missing.** Only cold `read_extent` is tested. |
| T-5 | Multi-block: a warm `read_extent` on an uncached block = 1 S3 call | **Missing.** |
| T-6 | Index overflow fallback fetches exactly `[offset_index_offset .. tail_start_offset - 1]` | **Partial.** Results are checked, but call counts and the fetched range are not. |
| T-7 | Single-flight for coalesced multi-block reads (ISSUE-1) | **Missing**, and currently fails. |
| T-8 | Concurrent cold readers on a small extent: 0 range GETs (ISSUE-2) | **Missing**, and currently fails. |
| T-9 | Stop fetching once `MAX_READ_WIRE_BYTES` (32 MiB) is reached | **Missing.** |
| T-10 | A coalesced run is split at `MAX_COALESCED_S3_READ_BYTES` (4 MiB) | **Missing.** |
| T-11 | Footer cache evicts by byte budget (`ByteBoundedLru` on footers) | **Missing.** `DEFAULT_MAX_CACHED_FOOTER_BYTES` also can't be set through `with_limits`, which makes it hard to test. |
| T-12 | `lookup_timestamp_by_key` with a positive `max_offset < footer.end_offset` (clamped `NotFound { end_offset }`, clamped last block) | **Missing.** |
| T-13 | Headline sizing claim: a worst-case extent (256 MiB of tiny records, default 128 KiB blocks) has an index that fits in the 64 KiB suffix | **Missing.** Could be tested from the encoder's block and index arithmetic without building 256 MiB. |
| T-14 | `S3Client::get_object_suffix`, including the HTTP 416 fallback | **Missing** as a unit test. Only the live integration suites reach it, and they weren't run during this review. |
| T-15 | Encoder with seal `limit < committed_count` (ISSUE-3) | **Missing.** |

---

## Suggested fix order

1. ISSUE-1 and ISSUE-2, with T-7 and T-8. These are the plan's main IOPS goal.
2. ISSUE-3 and ISSUE-4, with T-15. These make the code fail cleanly instead of panicking or returning wrong offsets.
3. Test gaps T-1 to T-6 and T-9 to T-14.
4. ISSUE-5 (performance), ISSUE-6, ISSUE-7.

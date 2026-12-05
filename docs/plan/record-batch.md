# Native Variable-Stride RecordBatch Storage & Dual Timestamp Support

## Motivation & Core Principles

To support Kafka `RecordBatch` (magic v2) storage with **zero decompression** on `Produce`, **zero double-compression** on S3 flush, and **zero recompression** on `Fetch` while keeping `lake-stream` **100% Kafka-format-agnostic**, we decouple **stored entries** from **logical offsets** cleanly across the stack.

Because `lake-stream` is in active development, this plan makes **clean breaking updates in place** with **zero legacy compatibility shims** and **one universal entry wire format** across every layer:

- **Clear vocabulary everywhere**:
  - **Entry**: one stored blob in the arena/wire/S3 (`entry_count`, `max_entries`).
  - **Offset / Offset Span**: logical offset space (`start_offset`, `committed_offset`, `limit_offset`, `offset_span`, always 1-based `>= 1` so there is no off-by-one ambiguity with Kafka's 0-based `lastOffsetDelta`).
- **One universal 16-byte entry wire format** shared identically by `AppendBatch`, `Extent` arena, `ForwardBatch`, `ReadResp`, and S3 Data Blocks — eliminating format conversions and enabling single-`memcpy` batch ingest, zero-copy `ForwardBatch`, zero-copy `writev` `ReadResp`, and O(1) zero-copy `ExtentFlushSnapshot`.
- **Zero MySQL schema or Stream Manager failover changes**: `StreamManager` (`extent.start_offset`, `extent.end_offset`, `min_timestamp`, `max_timestamp`, `stream.trim_offset`) already operates purely on logical offset intervals.

```mermaid
flowchart LR
    subgraph kafkaLayer ["Future Stateless Kafka Broker"]
        Prod["Produce: validate RecordBatch v2 header (no decompress)"]
        Fetch["Fetch: patch baseOffset and leaderEpoch (outside CRC32C)"]
    end
    subgraph lsCore ["lake-stream Core (Kafka-Agnostic)"]
        Append["Append / AppendBatch (universal 16B entry framing)"]
        Extent["Extent Arena (16B header) + 4 KiB Sparse Dual Index"]
        Repl["Zero-copy ForwardBatch and Quorum AckQueue"]
        S3["S3 SST (auto-bypass compression + sparse indices)"]
    end
    Prod --> Append
    Append --> Extent
    Extent --> Repl
    Extent --> S3
    Extent -->|"floor-aligned ReadResp"| Fetch
    S3 -->|"floor-aligned cold Read"| Fetch
```

- **Per-stream `TimestampType` & `first_timestamp` follow-up**: Subsequently extended in [`timestamp-type.md`](timestamp-type.md) with explicit per-stream `TimestampType` (`LogAppendTime = 0`, `CreateTime = 1`) in MySQL/RPC (eliminating the `timestamp_ms == 0` sentinel) and `first_timestamp` (replacing `min_timestamp`) for exact 0-IOPS first-match `ListOffsets` on out-of-order `CreateTime` streams.

---

## Core Design Decisions

### 1. Universal 16-Byte Entry Format (`ENTRY_HEADER_SIZE = 16`)
Use a single big-endian entry layout everywhere (`AppendBatch`, `Extent` arena, `ForwardBatch`, `ReadResp`, S3 Data Blocks):

- Layout: `[payload_len: u32 BE (4B)][timestamp_ms: u64 BE (8B)][offset_span: u32 BE (4B)][payload: payload_len bytes]`
- Invariants:
  - `offset_span >= 1` (`0` rejected with `InvalidFrame`). Normal/MQTT records use `offset_span = 1`; Kafka `RecordBatch`es use `offset_span = lastOffsetDelta + 1`.
  - On ingest (`Append` / `AppendBatch`), timestamp handling is governed strictly by the stream's configured `TimestampType` (see [`timestamp-type.md`](timestamp-type.md)): `LogAppendTime` streams stamp monotonic server time on every entry (overwriting client timestamps), whereas `CreateTime` streams preserve client-supplied timestamps verbatim (including `0` and out-of-order values).
- **Hot-path benefit for `AppendBatch`**:
  - `StreamClient`'s zero-linger auto-coalescer can seamlessly coalesce `append` and `append_entry` (`offset_span`, `timestamp_ms`) requests into a single `AppendBatch` frame, dispatching per-waiter timestamps based on `AppendBatchAck.timestamp_type`.
  - Primary `append_entries_batch` performs a single contiguous `memcpy` into the arena — with zero header rewrites on `CreateTime` streams, and stamping `batch_timestamp_ms` in-place on all entries for `LogAppendTime` streams before CRC32/replication.

### 2. Heap-Allocated 4 KiB Byte-Sparse Dual `SparseExtentIndex` (No `mmap`)
Replace the dense `mmap` `ExtentIndex` in [`components/extent-node/src/extent.rs`](../../components/extent-node/src/extent.rs) with a compact, heap-allocated **4 KiB byte-sparse dual index** mirroring S3 SST (`OffsetIndexBlock` + `TimeIndexBlock`) and Apache Kafka (`.index` + `.timeindex`):

- **Structure** (`INDEX_INTERVAL_BYTES = 4096`, `slots = extent_capacity.div_ceil(4096) + 1`):
  - `offset_index: Box<[AtomicU64]>` — slot `k` packs `(rel_offset: u32) << 32 | (byte_pos: u32)` for the first entry of span `k`.
  - `time_index: Box<[AtomicU64]>` — slot `k` stores the **per-span maximum timestamp** of entries starting inside span `k` (skipping non-matching spans without touching arena bytes and bounding scans to at most 2 spans / `<= 8 KiB`).
  - `len: AtomicU32` — number of committed sparse anchors (`0` on `Extent::reset()`, 1 ns reset, zero `memset`).
  - `last_byte_pos: AtomicU32` — byte offset of the last inserted anchor.
- **Memory & OS savings**:
  - **8 MiB extent**: `2,049` slots = **32 KiB total** (0.4% of arena).
  - **256 MiB extent**: `65,537` slots = **1 MiB max** (vs. 134 MiB virtual / up to 57 MiB RSS dense on small records — **57x–134x smaller**).
  - Removes `libc::mmap` / `munmap` from `ExtentIndex` entirely, eliminating per-extent kernel VMAs (`vm.max_map_count`) and TLB shootdowns on drop.
- **Clean state separation on `Extent`** (removing legacy `record_count` / `readable_count` / `index_lookup` / `record_timestamp_at_seq`):
  - `entry_count: AtomicU64` — number of stored entries.
  - `committed_offset: AtomicU64` — exclusive logical end offset (`start_offset + sum(offset_span)`).
  - `limit_offset: AtomicU64` — sealed exclusive logical end offset (`LIMIT_OPEN = u64::MAX`; always lands on an exact entry boundary).
  - `readable_end_offset() = committed_offset.min(limit_offset)` and `readable_offset_span() = readable_end_offset() - start_offset`.
  - Per-extent span guard: if `(committed_offset - start_offset) + offset_span > u32::MAX`, return `ExtentFull` to trigger the existing ~10 us autonomous rollover.
- **Lookups**:
  - `lookup_entry_floor(offset: Offset) -> Option<(Offset /* base_offset */, u64 /* byte_pos */)>`: binary-search `offset_index[0..len]` (`<= 16` steps, ~25 ns), then walk at most **4 KiB** of contiguous arena headers until `cur_offset + offset_span > target_offset`. Kafka `RecordBatch`es (>= 4 KiB) hit the anchor directly in **0 scan steps**.
  - `byte_end_for_offset(end_offset: u64) -> Option<u64>`: O(1) `committed_bytes` when `end_offset == committed_offset`; sparse lookup + <= 4 KiB walk for rare downward DR/seal trims.

### 3. Lock-Free Dual Timestamp Support (`LogAppendTime` + `CreateTime`)
One unified, 100% lock-free algorithm handles both monotonic `LogAppendTime` and out-of-order `CreateTime`:

- **Ingest** (governed by per-stream `TimestampType`):
  - `TimestampType::LogAppendTime`: Primary always stamps `stream.next_timestamp_ms()` (ignoring client-supplied timestamps).
  - `TimestampType::CreateTime`: Primary stores client-supplied `timestamp_ms` verbatim (including `0` and out-of-order values) and updates `stream.evicted_max_timestamp_ms` on eviction/rollover so cross-extent first-match lookups remain exact.
- **In-memory `Extent::lookup_timestamp_in_range(min_offset, max_offset_exclusive, target_ts)`**:
  - Track `max_timestamp_ms: AtomicU64` (init `0`) on `Extent` for O(1) whole-extent rejection (`first_timestamp_ms` is read in O(1) from entry 0 at `arena[4..12]`).
  - Locate span bounds `[first_span..=last_span]` covering `[lo_offset, readable_end)` via `offset_index`.
  - Walk per-span max `time_index[first_span..=last_span]`, skipping every span whose `time_index[k] < target_ts` without touching arena bytes.
  - Linearly scan the qualifying 4 KiB span (bounded by `[lo_offset, readable_end)`) and return the first entry overlapping `[lo_offset, readable_end)` with `entry.timestamp_ms >= target_ts`, clamped to `Offset(cur_offset.max(lo_offset))`.
  - Only `first_span` (if `lo_offset > anchor_offset` skipped matching entries) can fail to yield a hit; advancing to the next qualifying span guarantees at most **2 spans (`<= 8 KiB`)** are ever scanned.
- **S3 cold `lookup_timestamp_by_key`** ([`components/extent-node/src/s3_reader.rs`](../../components/extent-node/src/s3_reader.rs)):
  - `TimeIndexBlock` stores the **per-block maximum timestamp** `block_max_ts` for each ~128 KiB Data Block, skipping non-matching blocks with zero S3 GETs and bounding cold lookups to at most 1 Data Block GET when `min_offset` is block-aligned or monotonic (at most 2 Data Block GETs even when `min_offset` lands mid-block under out-of-order `CreateTime`).
  - Inside a qualifying Data Block, linear scan (`.iter().find(...)`, ~1 us) handles arbitrary intra-block out-of-order `CreateTime`s and clamps the returned offset to `lo_offset`.

### 4. Clean Wire Protocol & Client API Updates
Update [`components/rpc/flatbuffers/protocol.fbs`](../../components/rpc/flatbuffers/protocol.fbs), [`components/rpc/src/frame/`](../../components/rpc/src/frame/), [`components/common/src/types.rs`](../../components/common/src/types.rs), and [`components/client/src/lib.rs`](../../components/client/src/lib.rs) in place:

- `Append`: `{ request_id, stream_id, epoch, offset_span: uint32 = 1, timestamp_ms: uint64 = 0 }` + bulk payload.
- `AppendAck`: `{ request_id, stream_id, epoch, extent_id, offset, offset_span: uint32 = 1, timestamp_ms }`.
- `AppendBatch`: `{ request_id, stream_id, epoch, entry_count: uint32 }` + universal 16-byte-framed entries bulk payload.
- `AppendBatchAck`: `{ request_id, stream_id, epoch, extent_id, base_offset, entry_count: uint32, offset_span: uint32, timestamp_ms }`.
- `Forward`: `{ stream_id, extent_id, epoch, offset, byte_pos, offset_span: uint32 = 1, timestamp_ms }`.
- `ForwardBatch`: `{ stream_id, extent_id, epoch, start_offset, start_byte_pos, entry_count: uint32, offset_span: uint32 }` + zero-copy 16-byte-framed arena slice.
- `Read`: `{ request_id, stream_id, extent_id, offset, max_entries: uint32, max_offset: uint64 = 0, max_bytes: uint32 = 0, s3_key }`.
  - Fixes `ISSUE5-001` cleanly for variable-stride extents: `ClusterClient` passes `max_offset = extent_info.end_offset` for non-Active extents instead of clamping entry count to `end_offset - offset`.
- `ReadResp`: `{ request_id, stream_id, base_offset: uint64, entry_count: uint32 }` + zero-copy 16-byte-framed arena slice (`base_offset` is the floor-aligned offset of the first emitted entry).
- `StreamRecord`: `{ pub offset: Offset, pub offset_span: u32, pub timestamp_ms: u64, pub payload: Bytes }` with `next_offset(&self) -> Offset`.
- `StreamClient` & `ClusterClient`:
  - Decode universal 16-byte `ReadResp` payloads; advance `ClusterClient::read` loop via `last.next_offset()`.
  - Expose `append` (convenience `offset_span=1, ts=0`), `append_entry(stream_id, payload, offset_span, timestamp_ms)`, `append_entries` (universal 16-byte batch), `read(stream_id, offset, max_entries)`, and `read_bytes(stream_id, offset, max_entries, max_bytes)`.

### 5. Clean S3 SST Codec & Reader Update
Update [`components/extent-node/src/s3_codec.rs`](../../components/extent-node/src/s3_codec.rs) and [`components/extent-node/src/s3_reader.rs`](../../components/extent-node/src/s3_reader.rs) in place (keeping the fixed 128-byte EOF footer):

- Cleanly organize `S3ExtentFooter` fields in place with explicit `offset_span: u32` (`end_offset - start_offset`) and `entry_count: u32` (replacing `record_count` + padding, no awkward reserved-byte hacks).
- Validate `start_offset + offset_span == end_offset`, `entry_count <= offset_span`, and `1 <= block_count <= entry_count` when non-empty.
- `OffsetIndexBlock` (`[rel_offset: u32 BE][block_offset: u64 BE]`) and `TimeIndexBlock` (`[block_max_timestamp_ms: u64 BE]`) keep their compact fixed-width encoding; `encode_with_block_size` walks 16-byte entry headers, summing `offset_span` for `rel_offset` and tracking `first_ts_seen`, per-block `block_max_ts`, and `extent_max_ts`.
- `CachedRecord` stores `(rel_offset: u32, offset_span: u32, timestamp_ms: u64, payload: Bytes)`.
- `read_extent_by_key` accepts `(max_entries, max_offset, max_bytes)`, floor-aligns within the first Data Block via `partition_point(|r| r.rel_offset <= start_rel_offset) - 1`, and stops strictly before `max_offset` or `max_bytes`.
- `encode_block_into` already auto-bypasses compression when `compressed.len() >= raw.len()`, so pre-compressed Kafka `RecordBatch`es avoid double compression automatically.

---

## Implementation Steps

1. **Common Types & FlatBuffers Wire Protocol**
   - Update `StreamRecord` (`offset_span`, `next_offset()`) in [`components/common/src/types.rs`](../../components/common/src/types.rs).
   - Update `Append`, `AppendAck`, `AppendBatch`, `AppendBatchAck`, `Forward`, `ForwardBatch`, `Read`, and `ReadResp` in [`components/rpc/flatbuffers/protocol.fbs`](../../components/rpc/flatbuffers/protocol.fbs) and [`components/rpc/src/frame/`](../../components/rpc/src/frame/).
2. **Extent Arena, 4 KiB `SparseExtentIndex` & Lock-Free Dual Timestamps**
   - Refactor [`components/extent-node/src/extent.rs`](../../components/extent-node/src/extent.rs) in place: `ENTRY_HEADER_SIZE = 16`, heap-allocated 4 KiB `SparseExtentIndex` (`offset_index` + `time_index`, removing `mmap`), explicit `entry_count` vs `committed_offset` / `limit_offset` / `readable_offset_span`, `append_entry`, `append_entries_batch`, `replicate_entry`, `replicate_raw_batch`, `lookup_entry_floor`, `byte_end_for_offset`, `read_wire_slice` (floor-aligned + `max_offset` + `max_bytes`), `timestamp_bounds_up_to`, and lock-free `lookup_timestamp_in_range`.
   - Update [`components/extent-node/src/stream.rs`](../../components/extent-node/src/stream.rs) in place to use the clean `entry` / `offset_span` methods and floor-aligned `read_wire_slice`.
3. **ExtentNode Store Handlers & Replication**
   - Wire `offset_span`, optional client `timestamp_ms`, universal 16-byte `AppendBatch`/`ForwardBatch` framing, and `AckQueue` (`assigned_offset = base_offset + offset_span - 1`) through [`components/extent-node/src/store/append.rs`](../../components/extent-node/src/store/append.rs), [`components/extent-node/src/store/types.rs`](../../components/extent-node/src/store/types.rs), and [`components/extent-node/src/store/forward.rs`](../../components/extent-node/src/store/forward.rs).
   - Update [`components/extent-node/src/store/read.rs`](../../components/extent-node/src/store/read.rs) to enforce `max_offset` & `max_bytes`, emit floor-aligned `ReadResp.base_offset`, and serialize 16-byte headers on S3 fallback reads.
4. **S3 SST Codec & Cold Reader**
   - Cleanly update `S3ExtentFooter` (`offset_span`, `entry_count`), `ExtentFlushSnapshot` (`byte_end_for_offset` DR trimming), and 16-byte Data Block encode/decode in [`components/extent-node/src/s3_codec.rs`](../../components/extent-node/src/s3_codec.rs).
   - Update `S3ReadCache` (`CachedRecord`, floor-aligned `read_extent_by_key` with `max_offset`/`max_bytes`, and out-of-order `CreateTime` intra-block scan in `lookup_timestamp_by_key`) in [`components/extent-node/src/s3_reader.rs`](../../components/extent-node/src/s3_reader.rs).
5. **Client Library (`StreamClient` & `ClusterClient`)**
   - Update [`components/client/src/lib.rs`](../../components/client/src/lib.rs) in place: universal 16-byte `AppendBatch` auto-coalescer & `ReadResp` decoder, `append_entry` / `read_bytes` APIs, `max_offset = extent_info.end_offset` for non-Active extents (`ISSUE5-001`), and `last.next_offset()` multi-extent advancement.
6. **Tests, Benchmarks & Docs**
   - Update existing tests/examples/benches directly in place (zero compat shims).
   - Add targeted unit & integration tests covering: mixed `offset_span` (1, 10, 500, >65535), mid-batch floor-aligned hot RAM + cold S3 reads, `max_offset` / `max_bytes` clamping on sealed/DR extents, `RF=2`/`RF=3` replication + failover reconciliation with variable-stride entries, out-of-order `CreateTime` + `LogAppendTime` timestamp lookups across 4 KiB RAM spans and 128 KiB S3 Data Blocks, and `SparseExtentIndex` reset/recycle safety.
   - Verify hot-path performance on `store_append` and `pipeline_append`, and update [`docs/design.md`](../design.md), [`docs/frame-format.md`](../frame-format.md), [`docs/plan/index.md`](index.md), and [`docs/plan/stream-timestamp.md`](stream-timestamp.md).

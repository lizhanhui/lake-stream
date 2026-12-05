# S3 Extent SST Footer & Dual Sparse Index Design (v4)

## Motivation

Object storage (AWS S3, Tencent COS, MinIO) has **strict IOPS budgets, per-request `GET` costs, and 15–30 ms time-to-first-byte (TTFB)** per HTTP range request. Minimizing S3 round-trips on cold `Read` (Kafka `Fetch`) and cold `LookupTimestamp` (Kafka `ListOffsets` / historical MQTT `SUBSCRIBE`) is critical for tail latency and bucket IOPS scalability.

While S3 `.dat` v3 (`components/extent-node/src/s3_codec.rs`, `components/extent-node/src/s3_reader.rs`) introduced chunk compression and per-chunk max timestamps, it suffers from five structural bottlenecks:

1. **Fixed 64-Record Chunking Bloats Front-Loaded Indices on Small Records (3 S3 IOPS + RAM Amplification)**:
   - v3 groups records by fixed count (`S3_INDEX_INTERVAL = 64`), placing dense per-chunk arrays (`[u32; chunk_count]` + `[u64; chunk_count]` = 12 B/chunk) at the **front** of the object.
   - On small MQTT/IoT messages (e.g. 20 B payload + 12 B header = 32 B/record), a single **256 MiB** extent holds **8,388,608 records** across **131,072 tiny 2 KiB chunks**.
   - The front index grows to **`80 B + 131,072 × 12 B = 1.5 MiB`**, overflowing `INITIAL_INDEX_RANGE_BYTES` (`64 KiB`). Every cold lookup must issue **3 sequential S3 `GET` IOPS**: (1) `bytes=0-65535`, (2) `bytes=80-1572943` (`1.5 MiB`), and (3) the target chunk.
   - Compressing 2 KiB micro-chunks degrades Zstd/LZ4 compression ratios, wastes `512 KiB` on per-chunk CRC32 prefixes, and allows `S3ReadCache.headers` (`1,024` entries, unbounded by byte size) to consume up to **`1.5 GiB`** of unbudgeted heap memory.
2. **Severe Read Amplification on Large Records**:
   - For 512 KiB Kafka records, a 64-record chunk spans **32 MiB**. Reading a single record at a known offset downloads and decompresses 32 MiB (64× read amplification).
3. **Wasted S3 IOPS on Small `TimeBasedFlush` Extents (`<= 64 KiB`)**:
   - Periodic `flush_interval_secs` (60s) flushes on low/medium-rate streams frequently produce `1–50 KiB` S3 objects. In v3, `load_index` fetches `bytes=0-65535` (downloading the **entire** object), discards `initial[indices_end..]`, and immediately issues 1–2 extra S3 `GET`s for the exact same data bytes (3 S3 IOPS to read a 2 KiB object).
4. **Uncoalesced Multi-Chunk Cold Reads & Unbounded Over-Fetch**:
   - `read_extent_by_key` loops `for chunk_idx in first_chunk..=last_chunk`, issuing 1 S3 `GET` per 64-record chunk instead of coalescing contiguous byte ranges, and does not stop once accumulated bytes reach `MAX_READ_RESP_PAYLOAD_BYTES` (`32 MiB`).
5. **Header-at-Offset-0 Blocks Single-Pass Streaming & Multipart Compaction**:
   - Writing `S3ExtentHeader` and chunk offsets at byte `0` requires compressing the entire extent in memory before byte `0` is finalized, preventing streaming S3 multipart compaction of small extents.

Because Lake Stream is in active development, this design replaces v3 directly with **v4 (`S3_EXTENT_VERSION = 4`)** inspired by [RocksDB's BlockBasedTable SST format](https://github.com/meta/rocksdb/wiki/Rocksdb-BlockBasedTable-Format) and Apache Kafka's sparse `.index` / `.timeindex`, with **no legacy v3 compatibility shims** and **zero RPC or MySQL schema changes**. (Note: subsequently extended in-place with universal 16-byte variable-stride entry framing, explicit `offset_span` + `entry_count` + `first_timestamp_ms` footer fields, and per-block max `TimeIndexBlock` — see [`record-batch.md`](record-batch.md) and [`timestamp-type.md`](timestamp-type.md).)

---

## Core Design Decisions

| Decision | Choice | Rationale |
|---|---|---|
| **File layout orientation** | **Footer-at-EOF** (`[Data Blocks][Offset Index][Time Index][Footer]`) | Matches RocksDB BlockBasedTable SST. Enables single-pass sequential encoding from byte `0` and 1-RTT tail discovery via HTTP suffix range read (`Range: bytes=-65536`). |
| **Data block sizing** | **Byte-targeted `Data Block`s** (`DEFAULT_S3_DATA_BLOCK_BYTES = 128 KiB` raw) | Caps a 256 MiB extent at **<= 2,048 blocks** even for 20 B MQTT payloads (64× fewer blocks than v3), improves Zstd/LZ4 compression on small records, cuts large-record read amplification up to 256×, and handles `> 128 KiB` single records naturally as 1-record blocks without `index_interval` halving. |
| **Block framing & integrity** | **RocksDB 5-byte Block Trailer** (`[compression_type: u8][crc32: u32 BE]`) | Uniform framing across Data Blocks and Index Blocks. CRC32 covers `block_contents + compression_type`. Incompressible blocks (`compressed.len() >= raw.len()`) automatically store `Compression::None` per block. |
| **Sparse Index 1 (Kafka `.index`)** | **`OffsetIndexBlock`**: `block_count × 12 B` (`[rel_offset: u32 BE][block_offset: u64 BE]`) | 1 entry per ~128 KiB Data Block (32× sparser than Kafka's default 4 KiB `.index`). `<= 24 KiB` raw (`~6 KiB` compressed) for a 256 MiB extent; supports `> 4 GiB` compacted objects via `u64` byte offsets while deriving `block_size` and `block_record_count` from adjacent entries. |
| **Sparse Index 2 (Kafka `.timeindex`)** | **`TimeIndexBlock`**: `block_count × 8 B` (`[max_timestamp_ms: u64 BE]`) | Follows RocksDB's `last_key` separator rule: `partition_point(\|&max_ts\| max_ts < target_ts)` resolves the **exact single candidate Data Block** without the 2-block boundary ambiguity of `first_timestamp` indexing. `<= 16 KiB` raw (`~4 KiB` compressed) for a 256 MiB extent. |
| **1-IOPS footer prefetch + tail hydration** | `GET Range: bytes=-65536` (`TAIL_FOOTER_PREFETCH_BYTES = 64 KiB`) | Worst-case uncompressed `OffsetIndex (24 KiB) + TimeIndex (16 KiB) + Footer (128 B) = 40.1 KiB < 64 KiB`: **100% of `<= 256 MiB` extents load Footer + both sparse indices in 1 S3 GET**. Any Data Block covered by that 64 KiB suffix buffer (all extents `<= 64 KiB`, plus tail blocks of large extents) is hydrated with **0 extra S3 IOPS**. |
| **Lock-free flush snapshot** | O(1) `ExtentFlushSnapshot::from_extent` (~50 ns, 0 heap allocations) | Captures only zero-copy `data: Bytes` + scalar bounds under `stream.inner.read()`; moves all record-header scanning, block cutting, sparse index building, compression, and CRC32 to `tokio::task::spawn_blocking`. |
| **Control/wire compatibility** | Zero MySQL or FlatBuffers protocol changes | Self-describing `S3ExtentFooter` stores `file_size: u64` at `[EOF - 128 .. EOF)`, allowing stateless cold readers with only `s3_key` to issue `Range: bytes=-65536` directly without `HEAD` or DB schema columns. |

---

## S3 Extent SST Format Specification (v4)

### 1. Overall File Layout

```text
<beginning_of_file> (byte 0)
┌─ Data Section [0 .. footer.data_size) ───────────────────────────────────┐
│  Data Block 0:     [compressed_or_raw_records][compression: u8][crc: u32]│
│  Data Block 1:     [compressed_or_raw_records][compression: u8][crc: u32]│
│  ...                                                                     │
│  Data Block B-1:   [compressed_or_raw_records][compression: u8][crc: u32]│
├─ Sparse Index & Meta Section [footer.data_size .. file_size - 128) ──────┤
│  Offset Index Block (Kafka Sparse Offset Index):                         │
│    uncompressed: B × [rel_offset: u32 BE (4B)][block_offset: u64 BE (8B)]│
│    stored:       [compressed_or_raw_entries][compression: u8][crc: u32]  │
│  Time Index Block (Sparse Timestamp Index):                              │
│    uncompressed: B × [max_timestamp_ms: u64 BE (8B)]                     │
│    stored:       [compressed_or_raw_entries][compression: u8][crc: u32]  │
│  Optional Meta Block (reserved for future Bloom filters / compaction):   │
│    present only when footer.meta_block_size > 0                          │
├─ Fixed Footer [file_size - 128 .. file_size) (128 bytes) ────────────────┤
│  Extent properties (stream_id, offsets, timestamps, sizes, counts)       │
│  offset_index_handle : BlockHandle (offset: u64, size: u32)              │
│  time_index_handle   : BlockHandle (offset: u64, size: u32)              │
│  meta_block_handle   : BlockHandle (offset: u64, size: u32)              │
│  default_compression, checksum_type, flags, version(4), footer_crc32     │
│  magic               : u64 (0x4C4B5354_53455854 = "LKSTSEXT")            │
└──────────────────────────────────────────────────────────────────────────┘
<end_of_file> (byte footer.file_size)
```

For an **empty extent** (`record_count == 0`, `block_count == 0`), the Data and Index sections are 0 bytes and the entire S3 object is the **128-byte `S3ExtentFooter`** (`file_size == 128`), guaranteeing every valid `.dat` object is non-empty (`>= 128` bytes) so HTTP suffix range requests never hit 0-byte `416` errors.

### 2. RocksDB-Style 5-Byte Block Trailer

Every block (`Data Block`, `Offset Index Block`, `Time Index Block`, and future `Meta Block`) uses identical physical framing and integrity verification:

```text
┌──────────────────────────────────────────┬──────────────────────┬────────────────┐
│              block_contents              │ compression_type: u8 │   crc32: u32   │
│        (raw or compressed bytes)         │ 0=None,1=Zstd,2=Lz4  │  (big-endian)  │
└──────────────────────────────────────────┴──────────────────────┴────────────────┘
  0 .. N                                     N                      N+1 .. N+5
```

- `BLOCK_TRAILER_SIZE = 5`.
- **CRC32 domain**: `crc32fast::hash(&stored[0 .. stored.len() - 4])` (covers `block_contents` **and** `compression_type`, matching RocksDB's block trailer semantics).
- **Per-block incompressible bypass**: When encoding with `Zstd` or `Lz4`, if `compressed.len() >= raw.len()` (e.g., pre-compressed user payloads or tiny blocks), the encoder writes `raw` with `compression_type = Compression::None (0)`, avoiding both space expansion and cold-read decompression CPU.
- **`BlockHandle { offset: u64, size: u32 }`**: `offset` is the absolute byte offset from byte `0` of the S3 object; `size` is the **complete stored block byte length including the 5-byte trailer** (`N + 5`), so the S3 inclusive byte range for any `BlockHandle` is `[handle.offset, handle.offset + handle.size as u64 - 1]`.

### 3. Data Blocks

Uncompressed `Data Block` contents preserve Lake Stream's exact in-memory arena wire format so `ExtentFlushSnapshot::encode` slices raw record runs directly from `Extent`'s `ArenaBuffer` with zero intermediate serialization:

```text
[payload_len_0: u32 BE][timestamp_ms_0: u64 BE][payload_0]
[payload_len_1: u32 BE][timestamp_ms_1: u64 BE][payload_1]
...
[payload_len_{m-1}: u32 BE][timestamp_ms_{m-1}: u64 BE][payload_{m-1}]
```

**Block partitioning rule (`DEFAULT_S3_DATA_BLOCK_BYTES = 128 * 1024`)**:
- Walk committed records sequentially in `ExtentFlushSnapshot.data`.
- Start a new Data Block before appending `rec` (`rec_bytes = 12 + payload_len`) whenever `cur_block_raw_bytes > 0 && cur_block_raw_bytes + rec_bytes > target_block_size`.
- A single record with `rec_bytes > target_block_size` (up to `DEFAULT_MAX_CHUNK_DECOMPRESSED_BYTES = 256 MiB`) forms its own 1-record Data Block.

### 4. Dual Sparse Index Blocks

#### Sparse Index 1: Kafka Offset Index (`OffsetIndexBlock`)

Contains `block_count` fixed-width 12-byte big-endian entries (`OffsetIndexEntry`) before compression:

```text
Entry i (0 <= i < block_count):
  0..4   rel_offset   : u32 BE   // first logical offset of Data Block i minus footer.start_offset
  4..12  block_offset : u64 BE   // byte offset of Data Block i in the S3 object (0 for i == 0)
```

Derived properties for `Data Block i` in \(O(1)\) without storing redundant fields:
- `block_start_offset(i) = footer.start_offset + entry[i].rel_offset as u64`
- `block_end_offset(i)   = if i + 1 < block_count { footer.start_offset + entry[i + 1].rel_offset as u64 } else { footer.end_offset }`
- `block_record_count(i) = block_end_offset(i) - block_start_offset(i)`
- `block_byte_range(i)   = (entry[i].block_offset, if i + 1 < block_count { entry[i + 1].block_offset } else { footer.data_size })`

Index compression: When `block_count * 12 >= 256` and `default_compression != Compression::None`, `OffsetIndexBlock` is compressed using `default_compression` (falling back to `None` if `compressed.len() >= raw.len()`).

#### Sparse Index 2: Time Index (`TimeIndexBlock`)

Contains `block_count` fixed-width 8-byte big-endian entries before compression:

```text
Entry i (0 <= i < block_count):
  0..8   max_timestamp_ms : u64 BE   // max record timestamp_ms in Data Block i
```

**Why `max_timestamp_ms` (RocksDB `last_key` invariant) instead of `first_timestamp_ms`**:
Suppose `Data Block 0` has timestamps `[100, 150, 200]` and `Data Block 1` has `[210, 250, 300]`, and a caller queries `target_ts = 205` (`min { offset | ts >= 205 }`, expected answer: first record of `Data Block 1` at `ts = 210`):
- If indexed by `first_timestamp_ms` (`[100, 210]`), `100 <= 205 < 210` cannot tell whether `Data Block 0` ends at `200` (`< 205`) or `208` (`>= 205`), forcing a wasted S3 `GET` of `Data Block 0` followed by a second S3 `GET` of `Data Block 1`.
- Indexed by `max_timestamp_ms` (`[200, 300]`), `partition_point(|&max_ts| max_ts < 205)` evaluates `200 < 205` (`true`) and `300 < 205` (`false`), skipping `Data Block 0` in memory and landing **directly on `Data Block 1` in a single block fetch**.
- When duplicate timestamps (`205`) straddle the boundary between `Data Block 0` and `Data Block 1` (`max_ts = [205, 300]`), `205 < 205` is `false`, so `partition_point` lands on **`Data Block 0`**, returning the **earliest** matching offset.
- Each entry stores the **per-block maximum timestamp** `block_max_ts` of its ~128 KiB Data Block so both monotonic `LogAppendTime` and out-of-order `CreateTime` lookups skip non-matching blocks with zero S3 GETs (fetching at most 1 Data Block when `min_offset` is block-aligned/monotonic, and at most 2 Data Blocks even when `min_offset` lands mid-block under out-of-order `CreateTime`).

### 5. Fixed 128-Byte `S3ExtentFooter`

Located at `[file_size - 128 .. file_size)` (all multi-byte integers big-endian):

```text
Offset   Field                 Type     Description
──────   ────────────────────  ───────  ──────────────────────────────────────────────────────
  0..8   stream_id             u64      Owning StreamId (verified against Read/Lookup request)
  8..16  start_offset          u64      Inclusive first logical offset
 16..24  end_offset            u64      Exclusive end logical offset (start + record_count)
 24..32  min_timestamp_ms      u64      First/min record timestamp_ms (0 when empty)
 32..40  max_timestamp_ms      u64      Last/max record timestamp_ms (0 when empty)
 40..48  file_size             u64      Total S3 object size in bytes (>= 128)
 48..56  data_size             u64      Byte length of Data Blocks section [0 .. data_size)
 56..60  record_count          u32      Total records in extent
 60..64  block_count           u32      Number of Data Blocks (and entries per sparse index)
 64..68  target_block_size     u32      Target uncompressed Data Block size in bytes
 68..76  offset_index_offset   u64      OffsetIndexBlock start byte offset
 76..80  offset_index_size     u32      OffsetIndexBlock stored byte size (incl. 5B trailer)
 80..88  time_index_offset     u64      TimeIndexBlock start byte offset
 88..92  time_index_size       u32      TimeIndexBlock stored byte size (incl. 5B trailer)
 92..100 meta_block_offset     u64      Reserved optional MetaBlock offset (0 when absent)
100..104 meta_block_size       u32      Reserved optional MetaBlock size (0 when absent)
104..105 default_compression   u8       Configured Compression (0=None, 1=Zstd, 2=Lz4)
105..106 checksum_type         u8       1 = CRC32 (crc32fast)
106..108 flags                 u16      Feature flags (0 in v4; reserved)
108..114 _reserved             [u8; 6]  Zeroed reserved bytes
114..116 version               u16      S3_EXTENT_VERSION = 4
116..120 footer_crc32          u32      CRC32 over footer bytes [0..116]
120..128 magic                 u64      S3_EXTENT_FOOTER_MAGIC = 0x4C4B5354_53455854 ("LKSTSEXT")
```

**Decoder validation rules (`S3ExtentFooter::decode`)**:
1. `buf.len() >= 128`; `magic == S3_EXTENT_FOOTER_MAGIC`; `version == 4`; `checksum_type == 1`; `Compression::from_u8(default_compression)` valid.
2. `crc32fast::hash(&footer[0..116]) == footer_crc32` (self-verifying metadata even on partial suffix reads).
3. `end_offset == start_offset.checked_add(record_count as u64)`.
4. When `record_count == 0`: require `block_count == 0 && data_size == 0 && offset_index_size == 0 && time_index_size == 0 && file_size == 128`.
5. When `record_count > 0`: require `1 <= block_count <= record_count`, `min_timestamp_ms <= max_timestamp_ms`, `offset_index_offset == data_size`, `offset_index_size >= 5`, `time_index_offset == offset_index_offset + offset_index_size as u64`, `time_index_size >= 5`, and `time_index_offset + time_index_size as u64 + meta_block_size as u64 + 128 == file_size`.
6. **Truncation check against suffix response**: For a `fetch_suffix(key, suffix_len)` call returning `resp_len` bytes, verify `resp_len as u64 == footer.file_size.min(suffix_len as u64)`. Any mismatch fails closed with `CodecError::CorruptData`.

---

## Cold Lookup & Read Architecture

```mermaid
flowchart TD
    Req["Cold S3 Request: Read(offset, count) or LookupTimestamp(target_ts)"] --> FooterCache{"Footer + Sparse Index in S3ReadCache?"}
    FooterCache -->|"Hit (0 S3 IOPS)"| ResolveIdx["Binary search OffsetIndex / TimeIndex in RAM"]
    FooterCache -->|"Miss (Single-Flight)"| SuffixGet["1st S3 GET: Range bytes=-65536 (64 KiB suffix)"]
    SuffixGet --> DecodeFooter["Verify magic + footer_crc32 + file_size truncation check"]
    DecodeFooter --> IdxCovered{"offset_index_offset >= tail_start?"}
    IdxCovered -->|"Yes (100% of <=256 MiB extents)"| SliceIdx["Decode & verify OffsetIndex + TimeIndex from suffix buffer"]
    IdxCovered -->|"No (>256 MiB compacted file)"| FetchMissingIdx["Fallback GET: bytes=offset_index_offset..tail_start-1"]
    FetchMissingIdx --> SliceIdx
    SliceIdx --> CacheFooter["Insert Arc CachedFooterIndex into byte-bounded LRU"]
    CacheFooter --> ResolveIdx
    ResolveIdx --> TsShortcut{"Timestamp boundary shortcut?"}
    TsShortcut -->|"target_ts > max_ts or target_ts <= min_ts"| ReturnZeroData["Return immediately (0 Data Block GETs)"]
    TsShortcut -->|"Need Data Block(s)"| CheckBlockCache{"Target Data Block(s) in ByteBoundedChunkCache?"}
    CheckBlockCache -->|"Hit"| ExtractRecords["Slice CachedRecord(s) -> StreamRecord / Timestamp Match"]
    CheckBlockCache -->|"Miss, covered by suffix buffer"| HydrateTail["Verify 5B CRC + decompress from suffix buffer (0 extra S3 IOPS)"]
    HydrateTail --> PopulateBlockCache["Insert into ByteBoundedChunkCache"]
    CheckBlockCache -->|"Miss, before suffix buffer"| CoalescedGet["2nd S3 GET: Range bytes=first_block_start..last_block_end-1"]
    CoalescedGet --> VerifyAndDecomp["Verify 5B CRC + decompress Data Block(s)"]
    VerifyAndDecomp --> PopulateBlockCache
    PopulateBlockCache --> ExtractRecords
```

### 1. S3 Suffix Range Read (`components/extent-node/src/s3.rs`)

Add `S3Client::get_object_suffix(&self, key: &str, suffix_bytes: usize) -> Result<Vec<u8>, S3Error>`:
- Issues `get_object().bucket(&self.bucket).key(key).range(format!("bytes=-{suffix_bytes}"))` (RFC 9110 §14.1.2 suffix byte-range specifier).
- Standard S3, Tencent COS, and MinIO return the last `min(file_size, suffix_bytes)` bytes in **1 `GET` request** without needing a prior `HEAD` call.
- Defensive compatibility fallback: if an S3-compatible proxy returns HTTP `416 InvalidRange` when `file_size < suffix_bytes`, transparently fall back to `self.get_object(key).await`.
- Widen `get_object_range` parameters from `usize` to `u64` (`start: u64, end_inclusive: u64`) so >4 GiB future compacted extents work cleanly across all architectures.

### 2. Single-Flight Footer Loading & Tail Buffer Calculation (`components/extent-node/src/s3_reader.rs`)

1. **Single-flight deduplication (`in_flight_footers`)**:
   - Mirror `in_flight_chunks` (`HashMap<HeaderCacheKey, watch::Receiver<bool>>` with RAII `SingleFlightGuard`) on `load_footer_index` so concurrent cold readers hitting an uncached extent coalesce into **1 S3 suffix `GET`**.
2. **Tail offset arithmetic without HTTP header parsing**:
   - Given `tail_bytes: Bytes` from `fetch_suffix(key, TAIL_FOOTER_PREFETCH_BYTES)` (`64 KiB`):
     ```rust
     let footer = S3ExtentFooter::decode(&tail_bytes[tail_bytes.len() - S3_EXTENT_FOOTER_SIZE..])?;
     let expected_tail_len = footer.file_size.min(TAIL_FOOTER_PREFETCH_BYTES as u64) as usize;
     ensure!(tail_bytes.len() == expected_tail_len, CorruptDataSnafu { ... });
     let tail_start_offset: u64 = footer.file_size - tail_bytes.len() as u64;
     ```
   - For any `BlockHandle { offset, size }` with `offset >= tail_start_offset` and `offset + size as u64 <= footer.file_size`, its exact stored slice in `tail_bytes` is:
     ```rust
     let local_start = (offset - tail_start_offset) as usize;
     let local_end = local_start + size as usize;
     &tail_bytes[local_start..local_end]
     ```
3. **Byte-bounded `FooterIndexCache`**:
   - Replace the entry-only `LruCache<HeaderCacheKey, Arc<CachedIndex>>` with a byte-bounded `ByteBoundedFooterCache` (`DEFAULT_MAX_CACHED_FOOTERS = 4096`, `DEFAULT_MAX_CACHED_FOOTER_BYTES = 32 * 1024 * 1024`), accounting `128 + offset_index.len() * 12 + time_index.len() * 8` bytes per entry.

### 3. Cold Offset Lookup & Coalesced Multi-Block `Read`

Given `read_extent_by_key(fetcher, key, stream_id, extent_id, offset, count)`:
1. Load `(cached_footer, maybe_fresh_tail)` via `load_footer_index`.
2. Validate `footer.record_count > 0`, `offset >= footer.start_offset`, and `offset < footer.end_offset`.
3. Compute `start_seq = (offset - footer.start_offset) as u32` and `end_seq_exclusive = start_seq.saturating_add(count).min(footer.record_count)`.
4. Locate candidate block range in \(O(\log B)\) via `OffsetIndexBlock`:
   ```rust
   let first_block = offset_index.partition_point(|e| e.rel_offset <= start_seq) - 1;
   let last_block = offset_index.partition_point(|e| e.rel_offset <= end_seq_exclusive - 1) - 1;
   ```
5. **Tail hydration (0 extra S3 IOPS)**: If `maybe_fresh_tail` is `Some((tail_start, tail_bytes))`, any needed block in `first_block..=last_block` whose `byte_start >= tail_start` is verified, decompressed, and inserted into `ByteBoundedChunkCache` directly from `tail_bytes`.
6. **Coalesced range reads + `MAX_READ_RESP_PAYLOAD_BYTES` cap**:
   - Walk `first_block..=last_block` while `emitted_wire_bytes < MAX_READ_RESP_PAYLOAD_BYTES` (`32 MiB`, always emitting at least 1 record).
   - Whenever consecutive blocks `[run_start ..= run_end]` miss in `ByteBoundedChunkCache` (bounded per coalesced GET by `MAX_COALESCED_S3_READ_BYTES = 4 * 1024 * 1024`), fetch `[byte_start(run_start) .. byte_end(run_end) - 1]` in **1 S3 `fetch_range` call**, slice each block by its `OffsetIndexEntry` boundaries, validate each block's 5-byte CRC32 trailer, decompress, and cache each block individually.

### 4. Cold Timestamp Lookup (`lookup_timestamp_by_key`)

Given `lookup_timestamp_by_key(fetcher, key, stream_id, extent_id, min_offset, max_offset, target_ts)`:
1. Load `(cached_footer, maybe_fresh_tail)` via `load_footer_index`.
2. Compute `effective_end = if max_offset > 0 { footer.end_offset.min(max_offset) } else { footer.end_offset }` and `lo_offset = footer.start_offset.max(min_offset)`.
3. **Zero-Data-Block shortcuts**:
   - Empty / out-of-range (`footer.record_count == 0 || lo_offset >= effective_end`) or `target_ts > footer.max_timestamp_ms` -> `Ok(S3TimestampLookup::NotFound { end_offset: Offset(effective_end) })` (**0 Data Block IOPS**).
   - `lo_offset == footer.start_offset && target_ts <= footer.min_timestamp_ms` -> `Ok(S3TimestampLookup::Found { offset: Offset(footer.start_offset), timestamp_ms: footer.min_timestamp_ms })` (**0 Data Block IOPS**).
4. **Dual sparse index lookup in \(O(\log B)\)**:
   ```rust
   let lo_seq = (lo_offset - footer.start_offset) as u32;
   let hi_seq = ((effective_end - footer.start_offset) as u32).min(footer.record_count);
   let first_block = offset_index.partition_point(|e| e.rel_offset <= lo_seq) - 1;
   let last_block = offset_index.partition_point(|e| e.rel_offset <= hi_seq - 1) - 1;

   let ts_slice = &time_index[first_block..=last_block];
   let rel_block = ts_slice.partition_point(|&block_max_ts| block_max_ts < target_ts);
   if rel_block >= ts_slice.len() {
       return Ok(not_found);
   }
   let target_block = (first_block + rel_block) as u32;
   ```
5. **Single Data Block load + cache warm**:
   - Load `target_block` (from `maybe_fresh_tail` in **0 extra S3 IOPS** if covered, else **1 S3 `fetch_range` IOPS** via single-flight `load_block`), warming `ByteBoundedChunkCache` for the consumer's immediate follow-up `Read(offset)`.
   - Binary-search within `target_block`'s visible slice `[lo_seq.saturating_sub(block_base_seq) .. hi_seq.saturating_sub(block_base_seq)]` via `partition_point(|r| r.timestamp_ms < target_ts)`.

---

## Quantitative Comparison: v3 vs. v4

| Metric / Workload | v3 (Front Header + 64-Record Chunks) | v4 (SST Footer + 128 KiB Blocks + Dual Sparse Index) | Improvement |
|---|---|---|---|
| **256 MiB MQTT extent (32 B records, 8.39M recs)** — Blocks | `131,072` chunks (2 KiB each) | `2,048` Data Blocks (128 KiB each) | **64× fewer blocks** |
| **256 MiB MQTT extent** — Uncompressed index size | `1,572,864 B` (`1.5 MiB`) | `40,960 B` (`40 KiB`; `~8 KiB` LZ4/Zstd) | **38×–190× smaller** |
| **256 MiB MQTT extent** — Cold `Read` / `LookupTimestamp` IOPS | **3 S3 GETs** (overflows 64 KiB fetch) | **2 S3 GETs** (1 suffix + 1 block; **1 GET** warm) | **-33% cold IOPS** |
| **Small `TimeBasedFlush` extent (`<= 64 KiB`)** — Cold `Read` / `LookupTimestamp` | **2–3 S3 GETs** (`initial` data discarded) | **1 S3 GET total** (hydrated from suffix read) | **2×–3× fewer IOPS** |
| **Large Kafka records (`512 KiB` each)** — Single-record cold read bytes | `32 MiB` (64-record chunk) | `512 KiB` (4-record / 1-record block) | **64× less read amp** |
| **Cross-block sequential cold `Read` (e.g. 4 blocks / 512 KiB)** | **5 S3 GETs** (1 index + 4 chunks) | **2 S3 GETs** (1 suffix + 1 coalesced range) | **2.5× fewer IOPS** |
| **`S3ReadCache` worst-case index RAM (1,024 extents)** | `~1.5 GiB` (unbounded bytes) | `<= 32 MiB` (hard byte-bounded LRU) | **48× lower RAM ceiling** |
| **`ExtentFlushSnapshot::from_extent` lock hold time** | \(O(\text{chunks})\) + 2 `Vec` allocs | **\(O(1)\) (~50 ns, 0 heap allocs)** | **Lock-free hot rollover** |

---

## Single-Pass Write Path & Compaction Readiness

### 1. O(1) Snapshot Capture (`ExtentFlushSnapshot::from_extent`)

Under `stream.inner.read()`, `ExtentFlushSnapshot` no longer iterates `ExtentIndex` or allocates `chunk_starts` / `chunk_max_timestamps` vectors:

```rust
pub struct ExtentFlushSnapshot {
    pub stream_id: StreamId,
    pub start_offset: u64,
    pub actual_end_offset: u64,
    pub record_count: u32,
    pub min_timestamp_ms: u64,
    pub max_timestamp_ms: u64,
    pub data: Bytes,
}
```

`from_extent` performs at most two `record_timestamp_at_seq` reads, an optional `index_lookup(record_count)` slice bound for DR prefix trimming, and an \(O(1)\) `Arc`-backed `Bytes::slice` (~50 ns total).

### 2. Forward-Only SST Encoding (`ExtentFlushSnapshot::encode`)

Running on `tokio::task::spawn_blocking` (zero locks held):
1. Pre-allocate `out: Vec<u8>` with `self.data.len() + estimated_trailers_and_footer`.
2. Walk `self.data` sequentially (`pos += 12 + payload_len`), cutting Data Blocks at `DEFAULT_S3_DATA_BLOCK_BYTES` (`128 KiB`):
   - Record `OffsetIndexEntry { rel_offset: block_start_seq, block_offset: out.len() as u64 }`.
   - Record `block_max_ts` (clamped monotonically via `running_max_ts.max(rec_ts)`).
   - Compress `&self.data[block_byte_start..block_byte_end]` (auto-bypassing to `Compression::None` if `compressed.len() >= raw_len`) and append `[payload][compression_u8][crc32_be]`.
3. Record `data_size = out.len() as u64`.
4. Encode `OffsetIndexBlock` (`offset_index_offset = out.len() as u64`, `offset_index_size`) with 5-byte trailer.
5. Encode `TimeIndexBlock` (`time_index_offset = out.len() as u64`, `time_index_size`) with 5-byte trailer.
6. Compute `file_size = (out.len() + S3_EXTENT_FOOTER_SIZE) as u64`, encode the 128-byte `S3ExtentFooter` (computing `footer_crc32` over `0..116` and `S3_EXTENT_FOOTER_MAGIC` at `120..128`), and append to `out`.

Because bytes `0..data_size` are never modified after emission, a future background **S3 Extent Compactor** can stream merged Data Blocks from multiple small `{start}_{end}.dat` objects directly into `S3Client` 8 MiB multipart upload parts while keeping only the compact `OffsetIndexEntry` + `u64` timestamp vectors in memory, uploading the final index + 128-byte Footer in the closing part.

---

## Implementation Plan

### Step 1: Codec Replacement (`components/extent-node/src/s3_codec.rs`)
- Replace v3 header constants and `S3ExtentHeader` with v4 SST constants (`S3_EXTENT_VERSION = 4`, `S3_EXTENT_FOOTER_MAGIC`, `S3_EXTENT_FOOTER_SIZE = 128`, `BLOCK_TRAILER_SIZE = 5`, `DEFAULT_S3_DATA_BLOCK_BYTES = 128 * 1024`), `BlockHandle`, `OffsetIndexEntry`, and `S3ExtentFooter`.
- Implement shared block helpers:
  - `encode_block_into(out: &mut Vec<u8>, raw: &[u8], preferred: Compression) -> usize` (with incompressible-block fallback to `Compression::None` and 5-byte `[compression_type][crc32]` trailer).
  - `decode_block(stored: &[u8], max_decompressed_size: usize) -> Result<Vec<u8>, CodecError>` (validates 5-byte trailer CRC32 before decompression).
- Simplify `ExtentFlushSnapshot` to O(1) capture and implement forward-only SST encoding in `ExtentFlushSnapshot::encode` (plus `encode_with_block_size` for deterministic multi-block unit tests on small inputs).
- Implement `decode_offset_index(&S3ExtentFooter, &[u8]) -> Result<Vec<OffsetIndexEntry>, CodecError>`, `decode_time_index(&S3ExtentFooter, &[u8]) -> Result<Vec<u64>, CodecError>`, `data_block_byte_range(&S3ExtentFooter, &[OffsetIndexEntry], u32) -> Result<(u64, u64), CodecError>`, and `decode_data_block_records(&[u8], usize) -> Result<Vec<CachedRecord>, CodecError>`.

### Step 2: S3 Suffix & `u64` Range Transport (`components/extent-node/src/s3.rs`)
- Widen `S3Client::get_object_range` range bounds from `usize` to `u64`.
- Add `S3Client::get_object_suffix(&self, key: &str, suffix_bytes: usize) -> Result<Vec<u8>, S3Error>` issuing `Range: bytes=-{suffix_bytes}` with `416` fallback to `get_object(key)`.

### Step 3: Cold Reader Suffix Prefetch, Tail Hydration & Range Coalescing (`components/extent-node/src/s3_reader.rs`)
- Update `RangeFetcher` trait with `fetch_range(&self, key: &str, start: u64, end_inclusive: u64)` and `fetch_suffix(&self, key: &str, suffix_bytes: usize)`.
- Replace `CachedIndex` and entry-only `headers` cache with `CachedFooterIndex` and `ByteBoundedFooterCache` (`DEFAULT_MAX_CACHED_FOOTERS = 4096`, `DEFAULT_MAX_CACHED_FOOTER_BYTES = 32 MiB`), updating `S3ReadCacheStats` to expose cached footer count and bytes.
- Add single-flight deduplication (`in_flight_footers`) to `load_footer_index`, returning `(Arc<CachedFooterIndex>, Option<(u64, Bytes)>)` so the caller that triggered a cold suffix `GET` can hydrate covered Data Blocks with **0 extra S3 calls** (plus fallback range `GET` when an extreme `> 256 MiB` object's index extends before `tail_start_offset`).
- Update `read_extent_by_key` to binary-search `OffsetIndexBlock`, hydrate tail-covered blocks, coalesce contiguous uncached Data Block ranges (up to `4 MiB`), and stop fetching once `MAX_READ_RESP_PAYLOAD_BYTES` (`32 MiB`) is satisfied.
- Update `lookup_timestamp_by_key` to apply `S3ExtentFooter` min/max shortcuts, clamp block range via `OffsetIndexBlock`, binary-search `TimeIndexBlock`, and warm `ByteBoundedChunkCache` (hydrating from `tail_bytes` when covered).

### Step 4: Tests & Documentation (`tests/`, `docs/`)
- **Unit tests in `components/extent-node/src/s3_codec.rs`**:
  - `S3ExtentFooter` 128-byte encode/decode round-trip, `footer_crc32` bit-flip rejection, bad magic/version rejection, section overlap/bounds validation.
  - Empty extent (`128 B` exact), single-record, multi-block (`None`, `Zstd`, `Lz4`), `> 128 KiB` oversized 1 MiB record blocks, incompressible random-bytes auto-bypass to `Compression::None`, recycled arena `Extent::reset` safety, and DR `encode_extent_range` partial/trimmed slices.
- **Unit tests in `components/extent-node/src/s3_reader.rs`**:
  - Small extent (`<= 64 KiB`): verify cold `read_extent` and cold `lookup_timestamp` each complete in **1 S3 call total** (suffix read hydrates both Footer/Indices and Data Block), and follow-up reads take **0 S3 calls**.
  - Multi-block extent (`> 64 KiB` or parameterized small `tail_prefetch_bytes`): verify cold single-block `read_extent` = **2 S3 calls** (1 suffix + 1 block), warm `read_extent` on uncached block = **1 S3 call**, and cross-block `read_extent` spanning 3 contiguous uncached blocks = **2 S3 calls** (1 suffix + 1 coalesced range fetch).
  - Overflow index fallback test (parameterized small `tail_prefetch_bytes = 256` where indices exceed suffix prefetch): verify clean fallback range fetch of `[offset_index_offset .. tail_start_offset - 1]`.
  - Timestamp boundary edge cases: `target_ts <= min_ts` (**1 S3 call**), `target_ts > max_ts` (**1 S3 call**), gap between `block[0].max_ts` and `block[1].min_ts` (**skips `block[0]` without fetching it**), duplicate timestamps straddling block boundaries (returns earliest offset in `block[0]`), and `min_offset` (`trim_offset`) clamping.
  - Integrity & concurrency: 5-byte block trailer CRC32 bit-flip rejection, `footer_crc32` bit-flip rejection, truncated S3 object (`resp.len() != min(file_size, suffix_len)`) rejection, `stream_id` mismatch rejection, and multi-threaded single-flight coalescing on **both** `in_flight_footers` and `in_flight_chunks`.
- **Integration tests & docs**:
  - Update `S3ExtentHeader::decode(&data)` assertions in `tests/s3_flush_integration.rs` (lines 305, 386, 796, 1276) to `S3ExtentFooter::decode(&data)`.
  - Run `tests/s3_flush_integration.rs` and `tests/timestamp_lookup_integration.rs` against live S3/MinIO to verify real HTTP `Range: bytes=-65536` behavior end-to-end.
  - Update S3 object layout sections in `docs/design.md` and `docs/plan/stream-timestamp.md` to reflect v4 SST Footer layout.

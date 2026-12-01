# Stream Record Timestamps & Timestamp-to-Offset Lookup

## Motivation

Protocols built on top of an ordered record stream require both **per-record timestamps** and **timestamp-to-offset resolution** (`min { offset | record.timestamp >= target_timestamp }`):

1. **MQTT (`SUBSCRIBE` start-offset resolution)**: When an MQTT broker receives a `SUBSCRIBE` packet at `T_sub`, subscription setup (authentication/ACL checks, topic routing, stream lookup) completes asynchronously while concurrent `PUBLISH` packets continue appending to the stream. Resolving `T_sub` to the first offset with `timestamp >= T_sub` ensures the subscriber receives every message published at or after `SUBSCRIBE` arrival without missing in-flight messages — and when the topic is idle (`T_sub > max_timestamp`), positions the subscriber at the live tail (`next_offset`) so no historical messages are re-delivered.
2. **Kafka (`LogAppendTime`, `ListOffsets` / KIP-33, and `Fetch`)**:
   - `ProduceResponse` (`LogAppendTime`, KIP-32) returns the broker-assigned append timestamp.
   - `ListOffsetsRequest` (`offsetsForTimes`, KIP-33) resolves a target millisecond timestamp to the earliest retained `(offset, timestamp)` with `record.timestamp >= target_timestamp` (or `-1` if `target_timestamp` exceeds the stream's maximum timestamp).
   - `FetchResponse` returns each record's `(offset, timestamp, payload)`.

Because Lake Stream is in active development, this design introduces clean breaking updates to the arena/S3 record layout, wire protocol, `Read` client return type, and `V1__initial_schema.sql` directly in place without legacy format shims or incremental SQL migrations.

---

## Core Design Decisions

| Decision | Choice | Rationale |
|---|---|---|
| **Timestamp source** | Server-assigned `LogAppendTime` (`u64` Unix epoch ms) | Primary stamps `max(unix_now_ms(), stream.last_timestamp_ms)` inside the single-writer stream leader turn. Zero `Append` / `AppendBatch` request changes; guarantees monotonic timestamps across the stream. |
| **Record storage layout** | Inline 12-byte header: `[len: u32 BE][timestamp_ms: u64 BE][payload]` | Preserves zero-copy `ForwardBatch` replication, zero-copy `ReadResp` arena slicing, and zero-copy S3 chunk snapshotting while adding **zero** extra `mmap` / VMA structures per extent. |
| **In-memory lookup** | Binary search via existing `ExtentIndex` (`seq -> byte_pos`) | Monotonic inline timestamps allow `partition_point` over `0..readable_count` in \(O(\log N)\) (~200 ns for 100k records) with **0 bytes** of extra index memory; `ExtentIndex` virtual `mmap` shrinks 3× (`capacity / 12` vs `capacity / 4`). |
| **Hot vs. cold routing** | 1-RTT Primary fast path + SM/S3 cold fallback | MQTT `SUBSCRIBE` (`target_ts ≈ now`) resolves directly on the cached Primary EN in 1 TCP RTT with **0 MySQL queries and 0 S3 calls** (even on idle streams where `target_ts > max_timestamp`). Historical Kafka `ListOffsets` falls back to `SM::SeekTimestamp` + S3 chunk-index binary search. |
| **Read API** | Return `Vec<StreamRecord>` (`offset`, `timestamp_ms`, `payload`) | `ReadResp` bulk payload uses the exact arena wire format `[len: u32 BE][timestamp_ms: u64 BE][payload]`, eliminating server-side record re-packing on hot memory reads. |
| **Schema update** | Modify `V1__initial_schema.sql` in place | Development phase: add `min_timestamp`, `max_timestamp`, and composite index directly to `extent` DDL without a `V2` migration file. |

---

## Target Invariants

### Invariant 1 — Monotonic Stream `LogAppendTime`

For every stream, committed record timestamps are monotonically non-decreasing (`record[i].timestamp_ms <= record[i + 1].timestamp_ms`) across batches, autonomous rollovers, and epoch bumps:

1. **Within an extent / epoch**: `Stream` maintains `last_timestamp_ms: AtomicU64`. Under stream-level leader serialization (`in_flight`), `Stream::next_timestamp_ms()` computes:
   ```rust
   let now_ms = SystemTime::now()
       .duration_since(UNIX_EPOCH)
       .unwrap_or_default()
       .as_millis() as u64;
   let prev = self.last_timestamp_ms.load(Ordering::Relaxed);
   let ts = now_ms.max(prev);
   self.last_timestamp_ms.store(ts, Ordering::Release);
   ts
   ```
   All records in a single `AppendBatch` receive the same `batch_timestamp_ms`.
2. **Across autonomous rollovers (`Extent k -> Extent k+1`)**: `last_timestamp_ms` lives on `Stream`, carrying monotonically into the successor extent. Secondaries update `last_timestamp_ms` via `fetch_max` on `Forward` / `ForwardBatch`.
3. **Across epoch bumps / failovers**: Stream Manager persists `(min_timestamp, max_timestamp)` on every sealed/flushed extent in MySQL. During `bump_epoch_and_seal_allocate` (and `ensure_epoch_primary_ready`), SM queries `timestamp_floor_ms = COALESCE(MAX(max_timestamp), 0)` across sealed/flushed extents of the stream and passes `timestamp_floor_ms` in `RegisterExtent`. Every replica initializes `last_timestamp_ms` to `last_timestamp_ms.max(timestamp_floor_ms)`, preventing clock-skew regressions when Primary ownership moves to another node.

### Invariant 2 — Quorum-Bounded Lookup Visibility

On an `Active` Primary extent with `RF >= 2`, stream-level `LookupTimestamp` bounds the searchable offset range — and the returned tail `next_offset` when no record matches — by `AckQueue::committed_end_offset(epoch)` (falling back to the epoch's authoritative `start_offset` before any write in the current epoch reaches quorum). Unquorumed local appends are never exposed via timestamp lookup, preserving `CARBON-001`.

### Invariant 3 — Gapless RAM-to-Metadata Coverage

For `StorageClass::S3`, an extent is never evicted from Primary RAM until the causal lifecycle pipeline completes (`Quorum Drain -> UpdateExtentSealed -> UpdateExtentAck -> S3 Upload -> UpdateExtentFlushed -> ForwardFlushed`). Consequently, at every instant, every quorum-committed record of an S3 stream is **either**:
- Resident in RAM on the current Primary (`StreamInner.extents`), **or**
- Already recorded as `Sealed` / `Flushed` in MySQL `extent` with authoritative `(min_timestamp, max_timestamp, s3_key)`.

Autonomous ~20 µs within-epoch rollovers therefore create zero visibility gaps for timestamp lookups.

---

## Lookup Semantics: Unified MQTT & Kafka Contract

```rust
/// Result of resolving a target millisecond timestamp to a stream offset.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimestampLookupResult {
    /// - When `matched_timestamp_ms` is `Some(_)`: the smallest retained offset
    ///   (`>= trim_offset`) whose `record.timestamp_ms >= target_timestamp_ms`.
    /// - When `matched_timestamp_ms` is `None`: the stream's quorum-committed
    ///   exclusive tail (`next_offset`), meaning all existing records have
    ///   `timestamp_ms < target_timestamp_ms` (or the stream is empty).
    pub offset: Offset,
    /// Timestamp of the matched record at `offset`, or `None` if positioned at tail.
    pub matched_timestamp_ms: Option<u64>,
}
```

| Scenario | Stream State | Query `target_ts` | `TimestampLookupResult` | MQTT `SUBSCRIBE` Action | Kafka `ListOffsets` Action |
|---|---|---|---|---|---|
| **Empty stream** | `[0, 0)` | `1764580000000` | `{ offset: 0, matched: None }` | Tail from `Offset(0)` | Return `(-1, -1)` |
| **Idle stream (evicted to S3)** | `[0, 500)` max_ts=`1000`, active `[500, 500)` | `2000` (`> 1000`) | `{ offset: 500, matched: None }` | Tail from `Offset(500)` | Return `(-1, -1)` |
| **Hot stream (`SUBSCRIBE` in flight)** | `[500, 520)` ts=`1995..2010` | `2000` | `{ offset: 505, matched: Some(2000) }` | Read & tail from `Offset(505)` | Return `(505, 2000)` |
| **Duplicate-ms batch** | offsets `10..15` all have ts=`2000` | `2000` | `{ offset: 10, matched: Some(2000) }` | Read & tail from `Offset(10)` | Return `(10, 2000)` |
| **Below `trim_offset`** | `trim_offset = 100` (ts=`1500`) | `0` or `1200` | `{ offset: 100, matched: Some(1500) }` | Read from `Offset(100)` | Return `(100, 1500)` |

---

## Resolution Architecture

```mermaid
flowchart TD
    Client["ClusterClient::lookup_timestamp(stream_id, target_ts)"] --> HasPrimary{"Cached Primary?"}
    HasPrimary -->|"Yes"| PrimaryRPC["EN LookupTimestamp (stream scope)"]
    HasPrimary -->|"No"| SMRPC["SM SeekTimestamp (MySQL)"]
    PrimaryRPC --> PrimaryCover{"Covers target_ts in RAM or tail?"}
    PrimaryCover -->|"Yes (after evicted_max_ts)"| BinarySearchRAM["Binary search RAM extents in [trim_offset, quorum_end)"]
    BinarySearchRAM --> ReturnHot["Return TimestampLookupResult (1 RTT, 0 MySQL, 0 S3)"]
    PrimaryCover -->|"No (need_sm_fallback) or NotPrimary"| SMRPC
    SMRPC --> SMCheck{"Sealed/Flushed extent covers target_ts?"}
    SMCheck -->|"Yes, at or below min_ts and after trim"| ReturnExactSM["Return (start_offset, min_ts) from SM (0 EN/S3)"]
    SMCheck -->|"Yes, inside (min_ts, max_ts]"| ENExtentRPC["EN LookupTimestamp (extent_id + s3_key)"]
    SMCheck -->|"No (in active epoch or tail)"| CacheAndPrimary["Cache Primary + EN LookupTimestamp (stream scope)"]
    ENExtentRPC --> InMemOrS3{"Extent in RAM or evicted?"}
    InMemOrS3 -->|"RAM"| BinarySearchExt["Binary search ExtentIndex (~200ns)"]
    InMemOrS3 -->|"Evicted S3"| S3Search["Binary search chunk_max_timestamps + load 1 chunk"]
```

### Why the Primary Fast Path Matters for MQTT

In an MQTT cluster, virtually every `SUBSCRIBE` packet queries `target_ts ≈ now`:
- `StreamInner` tracks `evicted_max_timestamp_ms: u64` (initialized from `RegisterExtent.timestamp_floor_ms`, updated via `.max(ext.max_timestamp)` whenever an extent is evicted from `StreamInner.extents`) and `has_evicted_history: bool` (`start_offset > 0` or at least one eviction occurred).
- Whenever `!has_evicted_history || target_ts > evicted_max_timestamp_ms`, **no evicted or prior-epoch extent can contain any record `>= target_ts`**.
- Therefore, **100% of live and idle MQTT `SUBSCRIBE` lookups complete in a single TCP RTT to the cached Primary EN** without touching Stream Manager, MySQL, or S3 — even when all historical extents of an idle stream have been flushed to S3 and evicted from RAM.

---

## Storage Formats

### 1. In-Memory Extent Arena (`components/extent-node/src/extent.rs`)

```text
Extent ArenaBuffer:
┌─────────────────────────────────────────────────────────────────────────────────┐
│ [len0: u32 BE][ts0: u64 BE][payload0] [len1: u32 BE][ts1: u64 BE][payload1] ... │
│ ^                                     ^                                         │
│ byte_pos = 0                          byte_pos = 12 + len0                      │
└─────────────────────────────────────────────────────────────────────────────────┘

RECORD_HEADER_SIZE = 12 bytes (4B payload_len + 8B timestamp_ms)
MIN_RECORD_SIZE    = 12 bytes
ExtentIndex        = [AtomicU32; capacity / 12]  (demand-paged mmap, stores byte_pos + 1)
```

Key properties:
- **O(1) prefix timestamp bounds without stale state**: For any readable prefix `[0, count)` (`count > 0`), `min_timestamp_ms` is read directly at `arena[4..12]` (`seq = 0`) and `max_timestamp_ms` is read at `arena[index_lookup(count - 1) + 4 .. + 12]`. Downward seal corrections (`correct_seal_offset`), active quorum clamping, and arena pool recycling (`Extent::reset`) automatically reflect exact timestamp bounds with zero risk of stale counters.
- **Zero-copy `ReadResp`**: `Extent::read_wire_slice(byte_pos, count, max_bytes)` walks `count` 12-byte headers in the arena (`pos += 12 + len`) and returns `(emitted_count, arena.slice(start_pos..pos))` — a zero-copy `Bytes` slice transmitted directly via `writev`, eliminating the per-read `BytesMut` allocation and payload `memcpy` in `handle_read`.
- **Zero-copy `ForwardBatch`**: `AppendBatch` on the client-to-Primary hop remains `[len: u32 BE][payload]...` (no client timestamp). Primary's `append_raw_batch` writes `[len: u32 BE][batch_ts: u64 BE][payload]` into `ArenaBuffer`, updates SIMD CRC32 over the written arena slice, and forwards `extent.committed_slice(start_byte_pos, end_byte_pos)` zero-copy to Secondaries.

### 2. S3 Extent Object Layout v3 (`components/extent-node/src/s3_codec.rs`)

```text
┌─ Header (fixed 80 bytes, all big-endian) ──────────────────────┐
│  0..4   magic              : u32  (0x53455854 "SEXT")          │
│  4..6   version            : u16  (3)                          │
│  6..8   flags              : u16  (bit 0 = S3_FLAG_CHUNK_CRC32)│
│  8..16  stream_id          : u64                               │
│ 16..24  start_offset       : u64                               │
│ 24..32  end_offset         : u64  (exclusive)                  │
│ 32..36  record_count       : u32                               │
│ 36..40  index_interval     : u32  (<= 64; halves to keep <=32M)│
│ 40..44  chunk_count        : u32  (ceil(record_count/interval))│
│ 44..48  data_size          : u32  (total stored chunk bytes)   │
│ 48..52  crc32              : u32  (over indices + data)        │
│ 52..53  compression        : u8   (0=none, 1=zstd, 2=lz4)      │
│ 53..56  _pad               : [u8; 3]                           │
│ 56..64  min_timestamp_ms   : u64  (0 when record_count == 0)   │
│ 64..72  max_timestamp_ms   : u64  (0 when record_count == 0)   │
│ 72..80  _reserved          : [u8; 8]                           │
├─ Chunk Offset Index (chunk_count × 4 bytes) ───────────────────┤
│  [chunk_count × u32 BE] — byte offset of chunk[i] in Data      │
├─ Chunk Max-Timestamp Index (chunk_count × 8 bytes) ────────────┤
│  [chunk_count × u64 BE] — max timestamp_ms of records in chunk │
├─ Data (compressed chunks, starting at 80 + chunk_count × 12) ──┤
│  chunk[i]: [chunk_crc32: u32 BE] + compress(records_slice)     │
│  Uncompressed slice: [len: u32 BE][timestamp_ms: u64 BE][data] │
└────────────────────────────────────────────────────────────────┘
```

Cold lookup efficiency (`S3ReadCache::lookup_timestamp_by_key`):
1. **Header + dual index fit in 1 range read**: Even for a 256 MiB extent with 1 KiB records (`4,096` chunks of 64 records), `80 + 4,096 × 12 = 49,232 B < 64 KiB` (`INITIAL_INDEX_RANGE_BYTES`).
2. **Zero-chunk shortcut**: When `target_ts <= header.min_timestamp_ms` (and `header.start_offset >= min_offset`), returns `(header.start_offset, header.min_timestamp_ms)` without fetching or decompressing any data chunk.
3. **Single-chunk fetch + warm read cache**: Otherwise, `chunk_max_timestamps.partition_point(|&ts| ts < target_ts)` pinpoints the exact 64-record chunk, loads it via single-flight `load_chunk` into `ByteBoundedChunkCache` (`Arc<Vec<CachedRecord>>`), and binary-searches within those `<= 64` records. When the consumer immediately calls `Read(offset)`, that chunk is already warm in `S3ReadCache` (**0 extra S3 calls**).

### 3. MySQL Schema (`components/stream-manager/migrations/V1__initial_schema.sql`)

Modify `CREATE TABLE extent` in place:

```sql
CREATE TABLE extent (
    stream_id      INT UNSIGNED NOT NULL,
    epoch          INT NOT NULL DEFAULT 1,
    extent_id      INT NOT NULL,
    start_offset   BIGINT NOT NULL,
    end_offset     BIGINT NOT NULL DEFAULT 0,
    min_timestamp  BIGINT UNSIGNED NOT NULL DEFAULT 0,
    max_timestamp  BIGINT UNSIGNED NOT NULL DEFAULT 0,
    state          TINYINT NOT NULL DEFAULT 1,
    primary_ready  TINYINT UNSIGNED NOT NULL DEFAULT 1,
    commit_pending TINYINT UNSIGNED NOT NULL DEFAULT 0,
    s3_key         VARCHAR(1024),
    created_at     DATETIME(3) DEFAULT CURRENT_TIMESTAMP(3),
    sealed_at      DATETIME(3) NULL,
    flushed_at     DATETIME(3) NULL,
    PRIMARY KEY (stream_id, extent_id),
    INDEX idx_stream_state (stream_id, state),
    INDEX idx_state_sealed_at (state, sealed_at),
    INDEX idx_state_flushed_at (state, flushed_at),
    INDEX idx_state_ready (state, primary_ready),
    INDEX idx_commit_pending (commit_pending),
    INDEX idx_stream_end_offset (stream_id, end_offset),
    INDEX idx_stream_state_max_ts (stream_id, state, max_timestamp)
);
```

---

## Wire Protocol Changes (`components/rpc/flatbuffers/protocol.fbs`)

### New Opcodes

- **`0x0C LOOKUP_TIMESTAMP` (Client <-> Extent Node)**:
  - **Stream-scope fast path (`has_extent_id = false`)**: Queries the Primary EN across its quorum-committed in-memory extents. Sets `need_sm_fallback = true` only when `target_ts <= evicted_max_timestamp_ms` on an S3 stream with evicted/prior-epoch history.
  - **Extent-scope lookup (`has_extent_id = true`)**: Queries a specific `extent_id` (hot RAM or stateless S3 cold read via `s3_key`), bounded below by `min_offset` (`trim_offset`) and above by `max_offset` (SM's authoritative `end_offset` for `Sealed`/`Flushed` extents).
- **`0x36 SEEK_TIMESTAMP` (Client <-> Stream Manager)**:
  - Resolves `target_ts` against MySQL `extent` metadata, returning either an immediate exact match (`has_exact = true`, `exact_offset`, `exact_timestamp_ms` when `target_ts <= extent.min_timestamp && extent.start_offset >= trim_offset`) or the target `ExtentInfo` + stream `trim_offset`.

### FlatBuffers Schema Additions

```fbs
// Updated existing tables:
table ExtentInfo {
    extent_id: uint32;
    start_offset: uint64;
    end_offset: uint64;
    state: ExtentState = Unspecified;
    epoch: uint32;
    replicas: [ReplicaDetail];
    s3_key: string;
    min_timestamp_ms: uint64 = 0;
    max_timestamp_ms: uint64 = 0;
}

table ExtentSummary {
    extent_id: uint32;
    start_offset: uint64;
    end_offset: uint64;
    state: ExtentState = Unspecified;
    min_timestamp_ms: uint64 = 0;
    max_timestamp_ms: uint64 = 0;
}

table AppendAck {
    request_id: uint32;
    stream_id: uint32;
    epoch: uint32;
    extent_id: uint32;
    offset: uint64;
    timestamp_ms: uint64 = 0;
}

table AppendBatchAck {
    request_id: uint32;
    stream_id: uint32;
    epoch: uint32;
    extent_id: uint32;
    base_offset: uint64;
    record_count: uint32;
    timestamp_ms: uint64 = 0;
}

table Forward {
    stream_id: uint32;
    extent_id: uint32;
    epoch: uint32;
    offset: uint64;
    byte_pos: uint64;
    timestamp_ms: uint64 = 0;
}

table RegisterExtent {
    request_id: uint32;
    stream_id: uint32;
    extent_id: uint32;
    role: ubyte;
    replication_factor: ubyte;
    epoch: uint32;
    start_offset: uint64;
    storage_class: StorageClass = S3;
    policy: ExtentPolicy;
    replica_addrs: [string];
    timestamp_floor_ms: uint64 = 0;
    trim_offset: uint64 = 0;
}

table SealExtentNodeResp {
    request_id: uint32;
    stream_id: uint32;
    epoch: uint32;
    extent_id: uint32;
    start_offset: uint64;
    end_offset: uint64;
    predecessors: [ExtentSummary];
    min_timestamp_ms: uint64 = 0;
    max_timestamp_ms: uint64 = 0;
}

table UpdateExtentSealed {
    request_id: uint32;
    stream_id: uint32;
    epoch: uint32;
    sealed_extent_id: uint32;
    start_offset: uint64;
    end_offset: uint64;
    new_extent_id: uint32;
    new_extent_capacity: uint32;
    min_timestamp_ms: uint64 = 0;
    max_timestamp_ms: uint64 = 0;
}

table UpdateExtentFlushed {
    request_id: uint32;
    stream_id: uint32;
    epoch: uint32;
    extent_id: uint32;
    start_offset: uint64;
    end_offset: uint64;
    s3_key: string;
    min_timestamp_ms: uint64 = 0;
    max_timestamp_ms: uint64 = 0;
}

// New data-plane lookup tables (Opcode::LookupTimestamp = 0x0C):
table LookupTimestamp {
    request_id: uint32;
    stream_id: uint32;
    timestamp_ms: uint64;
    has_extent_id: bool = false;
    extent_id: uint32 = 0;
    min_offset: uint64 = 0;
    max_offset: uint64 = 0;
    s3_key: string;
}

table LookupTimestampResp {
    request_id: uint32;
    stream_id: uint32;
    offset: uint64;
    matched_timestamp_ms: uint64 = 0;
    found: bool = false;
    need_sm_fallback: bool = false;
}

table LookupTimestampRespError {
    request_id: uint32;
    stream_id: uint32;
    error_code: ErrorCode = InternalError;
}

// New management-plane seek tables (Opcode::SeekTimestamp = 0x36):
table SeekTimestamp {
    request_id: uint32;
    stream_id: uint32;
    timestamp_ms: uint64;
}

table SeekTimestampResp {
    request_id: uint32;
    stream_id: uint32;
    timestamp_ms: uint64;
    trim_offset: uint64 = 0;
    has_exact: bool = false;
    exact_offset: uint64 = 0;
    exact_timestamp_ms: uint64 = 0;
    extents: [ExtentInfo];
}

table SeekTimestampRespError {
    request_id: uint32;
    stream_id: uint32;
    timestamp_ms: uint64;
    error_code: ErrorCode = InternalError;
}
```

### `ReadResp` Bulk Payload Format

`ReadResp` metadata fields (`request_id`, `stream_id`, `offset`, `count`) remain unchanged; its binary `bulk_payload` carries `count` contiguous records in arena format:

```text
[payload_len_0: u32 BE][timestamp_ms_0: u64 BE][payload_0]
...
[payload_len_{count-1}: u32 BE][timestamp_ms_{count-1}: u64 BE][payload_{count-1}]
```

Record `i` has logical `offset = ReadResp.offset + i`.

---

## Client API (`components/client/src/lib.rs`)

Breaking updates to `common::types` and `client`:

```rust
/// A stream record returned by Read operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamRecord {
    pub offset: Offset,
    pub timestamp_ms: u64,
    pub payload: Bytes,
}

// Updated append results include the Primary-assigned LogAppendTime:
pub struct AppendResult {
    pub offset: Offset,
    pub timestamp_ms: u64,
    pub extent_id: ExtentId,
    pub epoch: Epoch,
}

pub struct AppendBatchResult {
    pub base_offset: Offset,
    pub record_count: u32,
    pub timestamp_ms: u64,
    pub extent_id: ExtentId,
    pub epoch: Epoch,
}

// StreamClient:
pub async fn read(&self, stream_id: StreamId, extent_id: ExtentId, offset: Offset, count: u32)
    -> Result<Vec<StreamRecord>, StorageError>;
pub async fn read_with_s3_key(&self, stream_id: StreamId, extent_id: ExtentId, offset: Offset, count: u32, s3_key: Option<&str>)
    -> Result<Vec<StreamRecord>, StorageError>;
pub async fn seek_timestamp(&self, stream_id: StreamId, timestamp_ms: u64)
    -> Result<SeekTimestampResolution, StorageError>;
pub async fn lookup_timestamp(&self, req: LookupTimestampParams<'_>)
    -> Result<LookupTimestampOutcome, StorageError>;

// ClusterClient:
pub async fn read(&self, stream_id: StreamId, offset: Offset, count: u16)
    -> Result<Vec<StreamRecord>, StorageError>;
pub async fn lookup_timestamp(&self, stream_id: StreamId, timestamp_ms: u64)
    -> Result<TimestampLookupResult, StorageError>;
```

---

## Edge Cases & Failure Recovery

1. **Secondary-Quorum Fallback Seal (`SealStreamManager` when Primary is unreachable)**:
   - During Phase 1 `SealExtentNodePrepare`, each surviving Secondary reports `(start_offset, end_offset, min_timestamp_ms, max_timestamp_ms)` plus `predecessors: Vec<ExtentSummary>`.
   - SM resolves `committed_end` via `fallback_seal_quorum`. Because the quorum winner `committed_end` equals the `end_offset` of the k-th Secondary, that Secondary's reported `(min_timestamp_ms, max_timestamp_ms)` matches `[start_offset, committed_end)` exactly. Furthermore, when DR `FlushExtent` uploads the canonical S3 object `[start_offset, committed_end)`, `ExtentFlushSnapshot` computes exact `(min_timestamp_ms, max_timestamp_ms)` from the sliced prefix and `UpdateExtentFlushed` updates MySQL authoritatively.
2. **Flushed + Evicted Predecessors on Idle Replicas (`CARBON-003`)**:
   - `EvictedExtentMeta` retains `(extent_id, start_offset, end_offset, min_timestamp_ms, max_timestamp_ms)` so `collect_seal_predecessors` and `last_evicted_extent_at_epoch` report accurate timestamp bounds even after `flushed_cache_ttl_secs` reclaims idle arenas.
3. **Retention GC (`trim_offset` / `CARBON-015`)**:
   - `SM::SeekTimestamp` filters `end_offset > trim_offset` and passes `trim_offset` back to the client; `EN::LookupTimestamp` clamps its search lower bound to `max(extent.start_offset, min_offset)`, guaranteeing `lookup_timestamp` never returns a trimmed offset `< trim_offset`.
4. **Backpressured `SealedOnly` Streams**:
   - When an S3 stream is temporarily parked in `SealedOnly` backpressure (no `Active` extent row in MySQL), `SM::SeekTimestamp` for `target_ts > max_sealed_timestamp` returns the latest sealed extent's `end_offset` with `matched_timestamp_ms = None` directly.
5. **`StorageClass::Memory` Ephemeral Eviction**:
   - Dropped extents in `StorageClass::Memory` are intentionally ephemeral; Primary stream-level `LookupTimestamp` searches surviving in-memory extents directly without setting `need_sm_fallback`.

---

## File-by-File Implementation Checklist

| Crate / Area | Files | Key Changes |
|---|---|---|
| **`common`** | `components/common/src/types.rs` | Add `StreamRecord`, `TimestampLookupResult`, `Opcode::LookupTimestamp = 0x0C`, `Opcode::SeekTimestamp = 0x36`; add `min_timestamp_ms` / `max_timestamp_ms` to `ExtentInfo` and `ExtentSummary`. |
| **`rpc`** | `components/rpc/flatbuffers/protocol.fbs`<br>`components/rpc/src/frame/{header,mod,encode,decode,error_constructors,tests}.rs` | Add timestamp fields and `LookupTimestamp*` / `SeekTimestamp*` messages; wire encode/decode and round-trip frame tests. |
| **`extent-node` (storage)** | `components/extent-node/src/extent.rs`<br>`components/extent-node/src/stream.rs` | 12-byte `[len][timestamp_ms][payload]` arena layout (`MIN_RECORD_SIZE = 12`); `Stream::next_timestamp_ms()`; O(1) prefix timestamp bounds; `O(log N)` `lookup_timestamp_in_range`; zero-copy `read_wire_slice`; Primary `lookup_timestamp_primary` with `evicted_max_timestamp_ms` tracking. |
| **`extent-node` (S3)** | `components/extent-node/src/s3_codec.rs`<br>`components/extent-node/src/s3_reader.rs`<br>`components/extent-node/src/s3_flusher.rs` | S3 `.dat` v3 (`80B` header + `chunk_max_timestamps` index); `CachedRecord { timestamp_ms, payload }`; `S3ReadCache::lookup_timestamp_by_key`; pass canonical `(min_timestamp_ms, max_timestamp_ms)` in `ExtentUpdate::Flushed`. |
| **`extent-node` (handlers)** | `components/extent-node/src/store/{mod,append,forward,read,register,seal,types}.rs`<br>`components/extent-node/src/ack_queue.rs`<br>`components/extent-node/src/stream_manager_client.rs` | Stamp `LogAppendTime` in `handle_append` / `handle_append_batch_inner`; propagate `timestamp_ms` in `PendingAck` / `AppendAck*` / `Forward`; zero-copy `ReadResp` in `handle_read`; implement `handle_lookup_timestamp`; apply `timestamp_floor_ms` & `trim_offset` in `handle_register_extent`; report `(min_timestamp_ms, max_timestamp_ms)` in `PendingSealBarrier`, `SealExtentNodeResp`, and `ReportExtentsResp`. |
| **`stream-manager`** | `components/stream-manager/migrations/V1__initial_schema.sql`<br>`components/stream-manager/src/metadata.rs`<br>`components/stream-manager/src/store.rs` | Add `min_timestamp`, `max_timestamp`, `idx_stream_state_max_ts` in `V1__initial_schema.sql`; persist/reconcile timestamps across seal/flush/epoch-bump; pass `timestamp_floor_ms` + `trim_offset` in `RegisterExtent`; implement `handle_seek_timestamp`. |
| **`client`** | `components/client/src/lib.rs` | Update `read*` to return `Vec<StreamRecord>` and `AppendResult*` to carry `timestamp_ms`; implement `ClusterClient::lookup_timestamp` (1-RTT Primary fast path + `SM::SeekTimestamp` / hedged EN fallback). |
| **Tests & Docs** | `tests/` · `examples/` · `benches/`<br>`docs/design.md` · `docs/frame-format.md` | Update existing `.read(...)` callers to `StreamRecord`; add unit & integration tests covering MQTT `SUBSCRIBE` (empty, idle S3-evicted, hot concurrent), Kafka `ListOffsets` (cold S3, duplicate-ms, `trim_offset` GC, failover clock skew), and `Read` record timestamps; update core docs. |

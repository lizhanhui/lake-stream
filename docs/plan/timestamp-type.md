# First-Class Kafka `CreateTime` & `LogAppendTime` Support

## Investigation Findings

Auditing the full timestamp path across `ExtentNode`, `StreamManager`, `S3ReadCache`, and `ClusterClient` against Kafka's `message.timestamp.type` (KIP-32 / KIP-33) contract uncovered **four concrete gaps** in the current implementation:

1. **No explicit per-stream `TimestampType` policy (`timestamp_ms == 0` sentinel collision)**:
   - Currently, `ExtentNodeStore` infers mode per append via `req_timestamp_ms == 0` (`LogAppendTime`) vs `> 0` (`CreateTime`).
   - A `CreateTime` stream cannot legitimately store `timestamp_ms == 0` (Unix epoch 0), and a `LogAppendTime` stream does not enforce overwriting client-supplied timestamps the way Kafka brokers do.
   - `StreamClient`'s zero-linger auto-coalescer (`reader_task`) also uses `if req_ts > 0 { req_ts } else { batch_ts }`, which misreports `timestamp_ms == 0` on coalesced `CreateTime` appends.
2. **Broken `exact_match` shortcut in `MetadataStore::seek_timestamp` under out-of-order `CreateTime`**:
   - In [`components/stream-manager/src/metadata.rs`](../../components/stream-manager/src/metadata.rs) (`seek_timestamp`), `target_ts <= ext.min_timestamp_ms` returns `Some((Offset(ext.start_offset), Some(ext.min_timestamp_ms)))`.
   - Under out-of-order `CreateTime`, if entry 0 at `start_offset` has `ts = 5000` and entry 1 has `ts = 1000` (`min = 1000, max = 5000`), querying `target_ts = 500` returns the wrong timestamp (`1000` instead of entry 0's actual `5000`), while querying `target_ts = 2500` misses the 0-EN/0-S3 shortcut even though entry 0 (`5000 >= 2500`) is the exact first-match answer.
   - Across the entire codebase, `min_timestamp` is **only** used for this first-entry shortcut (in `MetadataStore::seek_timestamp` and `S3ReadCache::lookup_timestamp_by_key`).
3. **`NeedSmFallback` livelock under out-of-order `CreateTime` + retention GC**:
   - Suppose `Extent 1 ([0..100), max_ts=5000)` and `Extent 2 ([100..200), max_ts=2500)` both flush and evict from Primary RAM (`latest_evicted_end_offset = 200`, `evicted_max_timestamp_ms = 5000`), and retention GC then trims `Extent 1` (`trim_offset = 100`) while `Extent 3 ([200..300), max_ts=4000)` is Active.
   - A query for `target_ts = 3500` hits `NeedSmFallback` on Primary, SM skips trimmed Extent 1 and non-matching Extent 2 and returns Active `Extent 3`, and `ClusterClient::lookup_timestamp` retries Primary with `min_offset = seek_res.trim_offset (100)`.
   - Because `latest_evicted_end_offset (200) > 100` and `3500 <= evicted_max_timestamp_ms (5000)`, Primary returns `NeedSmFallback` on every attempt until `MAX_ATTEMPTS` is exhausted!
4. **Redundant `FOOTER_FLAG_TS_MONOTONIC` & O(N) trimmed `min_timestamp` scan**:
   - Replacing `min_timestamp` with `first_timestamp` (entry 0's timestamp at `byte_pos = 0`) eliminates both `FOOTER_FLAG_TS_MONOTONIC` in `S3ExtentFooter` and the O(N) `min_timestamp` scan in `Extent::timestamp_bounds_up_to` on trimmed `CreateTime` extents.

```mermaid
flowchart TD
    Req["ClusterClient::lookup_timestamp(stream_id, target_ts)"] --> HotPath{"Cached Primary?"}
    HotPath -->|"Yes"| PrimaryFast["Primary lookup_timestamp_primary"]
    PrimaryFast -->|"Resolved"| Done["Return (offset, actual_ts)"]
    PrimaryFast -->|"NeedSmFallback"| SMSeek["SM seek_timestamp(stream_id, target_ts)"]
    HotPath -->|"No"| SMSeek
    SMSeek --> SealedCheck{"Earliest retained Sealed/Flushed with max_ts >= target_ts?"}
    SealedCheck -->|"Yes and target_ts <= first_ts and start >= trim"| ExactSM["0-IOPS exact_match: (start_offset, first_ts)"]
    SealedCheck -->|"Yes, inside (first_ts, max_ts]"| ColdEN["EN/S3 lookup_timestamp_extent (linear intra-block scan)"]
    SealedCheck -->|"No (in Active epoch or tail)"| ActiveEN["Primary lookup with min_offset = max(trim_offset, active.start_offset)"]
    ExactSM --> Done
    ColdEN --> Done
    ActiveEN --> Done
```

---

## Core Design Decisions

### 1. Explicit Per-Stream `TimestampType` (`LogAppendTime` vs `CreateTime`)
Add a `TimestampType` enum in [`components/common/src/types.rs`](../../components/common/src/types.rs) mirroring `StorageClass` (`0`/`1`):

- `TimestampType::LogAppendTime = 0` (default for MQTT/native streams):
  - Primary **always** stamps `stream.next_timestamp_ms()` (`max(unix_now_ms(), stream.last_timestamp_ms)`), ignoring any client-supplied timestamp.
  - Seeded by SM `timestamp_floor_ms = MAX(extent.max_timestamp)` on `RegisterExtent` for strict cross-epoch monotonicity.
  - Kafka broker maps `AppendAck.timestamp_ms` directly to `ProduceResponse.log_append_time_ms`.
- `TimestampType::CreateTime = 1` (Kafka default `message.timestamp.type=CreateTime`):
  - Primary **always** stores the client-supplied `timestamp_ms` verbatim (including `0` and out-of-order values) — zero `SystemTime::now()` calls, zero header timestamp rewriting in `append_entries_batch` (pure single `memcpy` + SIMD CRC32!).
  - `StreamInner.evicted_max_timestamp_ms` still tracks `MAX(max_timestamp)` across evicted extents and prior epochs (`RegisterExtent.timestamp_floor_ms`) so first-match semantics are never violated across evicted/prior-epoch history.
  - Kafka broker returns `log_append_time_ms = -1` in `ProduceResponse` per KIP-32.
- Persist `timestamp_type TINYINT UNSIGNED NOT NULL DEFAULT 0` on MySQL `stream` table in [`components/stream-manager/migrations/V1__initial_schema.sql`](../../components/stream-manager/migrations/V1__initial_schema.sql).
- Propagate `timestamp_type` through `CreateStream`, `StreamConfig`, `RegisterExtent`, and `ForwardInitExtent` in [`components/rpc/flatbuffers/protocol.fbs`](../../components/rpc/flatbuffers/protocol.fbs) and [`components/rpc/src/frame/`](../../components/rpc/src/frame/).
- Include `timestamp_type: TimestampType` on `AppendBatchAck` so `StreamClient::reader_task` knows unambiguously whether coalesced waiters receive `batch_ts` (`LogAppendTime`) or their verbatim `req_ts` (`CreateTime`, including `0`).

### 2. Replace `min_timestamp` with `first_timestamp` Everywhere (Clean In-Place Breaking Update)
For Kafka's **first-match** `ListOffsets(timestamp)` semantics, `(first_timestamp, max_timestamp)` is strictly superior to `(min_timestamp, max_timestamp)`:

- Under `LogAppendTime`: `first_timestamp == min_timestamp` identically.
- Under out-of-order `CreateTime`: whenever `target_ts <= first_timestamp` (and `start_offset >= trim_offset`), entry 0 at `start_offset` is **mathematically guaranteed** to be the exact earliest match and its actual timestamp is `first_timestamp` — enabling the **0-EN / 0-S3 shortcut** in `MetadataStore::seek_timestamp` and the **0-Data-Block shortcut** in `S3ReadCache::lookup_timestamp_by_key` even for non-monotonic extents!
- **Invariant preserved**: `first_timestamp <= max_timestamp` holds for every non-empty extent regardless of timestamp ordering.
- **O(1) computation**: `Extent` reads `first_timestamp` directly from `arena[4..12]` (`byte_pos = 0`) in O(1) even on downward-trimmed DR prefixes (no `min_timestamp_ms` atomic or O(N) trimmed scan needed!).
- **Simpler S3 SST footer**: Rename `S3ExtentFooter::min_timestamp_ms` -> `first_timestamp_ms` and remove `FOOTER_FLAG_TS_MONOTONIC` (no longer needed).
- **Exact MySQL persistence**: Rename `extent.min_timestamp` -> `extent.first_timestamp` in [`components/stream-manager/migrations/V1__initial_schema.sql`](../../components/stream-manager/migrations/V1__initial_schema.sql) and update SQL upsert guards so non-empty `CreateTime` extents with `first_timestamp == 0` / `max_timestamp == 0` are handled cleanly (using `end_offset > start_offset` rather than `> 0` where appropriate).

### 3. Fix `ClusterClient::lookup_timestamp` `NeedSmFallback` Livelock
In [`components/client/src/lib.rs`](../../components/client/src/lib.rs) (`ClusterClient::lookup_timestamp`, Active fallback branch):

- When SM `seek_timestamp` has already proved no retained `Immutable`/`Flushed` extent `< extent_info.start_offset` matches `target_ts` and returns `ExtentState::Mutable`, pass `min_offset = seek_res.trim_offset.max(extent_info.start_offset)` to the Primary EN `LookupTimestamp` RPC.
- Why this eliminates the livelock while staying race-safe:
  - Any evicted/prior-epoch extent strictly before `extent_info.start_offset` (including trimmed extents with higher `CreateTime` that inflated `evicted_max_timestamp_ms`) satisfies `end_offset <= min_offset`, so `latest_evicted_end_offset > min_offset` is `false` and Primary searches the active extent directly.
  - If an autonomous rollover + flush + eviction raced *after* SM answered (`extent_info` rolled over and evicted), `latest_evicted_end_offset > extent_info.start_offset`, so `NeedSmFallback` still fires and retries SM to read the newly flushed extent from S3.

### 4. Note on Future Dynamic Config Changes (`AlterConfigs`)
Because every entry stores its resolved `timestamp_ms` inline and every index (`SparseExtentIndex::time_index`, S3 `TimeIndexBlock`, MySQL `(first_timestamp, max_timestamp)`) uses the exact same per-span/per-block max & first-match algorithm for both modes, supporting Kafka's dynamic `AlterConfigs(message.timestamp.type)` later only requires updating `stream.timestamp_type` and bumping the epoch — zero data migration.

---

## Implementation Steps

1. **Common Types, Schema & FlatBuffers Wire Protocol**
   - Add `TimestampType { LogAppendTime = 0, CreateTime = 1 }` to [`components/common/src/types.rs`](../../components/common/src/types.rs), add `timestamp_type: TimestampType` to `StreamConfig`, and rename `min_timestamp_ms` -> `first_timestamp_ms` on `ExtentSummary` and `ExtentInfo`.
   - Update [`components/stream-manager/migrations/V1__initial_schema.sql`](../../components/stream-manager/migrations/V1__initial_schema.sql): add `timestamp_type TINYINT UNSIGNED NOT NULL DEFAULT 0` to `stream` and rename `extent.min_timestamp` -> `extent.first_timestamp`.
   - Update [`components/rpc/flatbuffers/protocol.fbs`](../../components/rpc/flatbuffers/protocol.fbs) and [`components/rpc/src/frame/`](../../components/rpc/src/frame/): add `TimestampType` enum, add `timestamp_type` to `CreateStream`, `RegisterExtent`, `ForwardInitExtent`, and `AppendBatchAck`, and rename `min_timestamp_ms` -> `first_timestamp_ms` across `ExtentInfo`, `ExtentSummary`, `SealExtentNodeResp`, `UpdateExtentImmutable`, and `UpdateExtentFlushed`.
2. **Extent, Stream & Store Handlers**
   - In [`components/extent-node/src/extent.rs`](../../components/extent-node/src/extent.rs): replace `min_timestamp_ms` with O(1) `first_timestamp_ms` (read from `arena[4..12]` / cached on first entry), simplify `timestamp_bounds_up_to` to return `(first_timestamp_ms, max_timestamp_ms)` cleanly, and pass `timestamp_type: TimestampType` into `append_entries_batch` (pure `memcpy` with zero header rewrite for `CreateTime`; stamp `batch_ts` on all entries for `LogAppendTime`).
   - In [`components/extent-node/src/stream.rs`](../../components/extent-node/src/stream.rs) and [`components/extent-node/src/store/`](../../components/extent-node/src/store/): store `timestamp_type: TimestampType` on `Stream`, enforce `LogAppendTime` vs `CreateTime` on `do_append_and_respond`, `do_append_raw_batch_and_respond`, `append_split_raw_batch`, and `handle_append_batch_inner` (removing the `ts == 0` sentinel inference), propagate `timestamp_type` in `AppendBatchAck` / `ForwardInitExtent`, and rename `min_timestamp_ms` -> `first_timestamp_ms`.
3. **S3 SST Codec & Cold Reader**
   - In [`components/extent-node/src/s3_codec.rs`](../../components/extent-node/src/s3_codec.rs): rename `S3ExtentFooter::min_timestamp_ms` -> `first_timestamp_ms`, remove `FOOTER_FLAG_TS_MONOTONIC`, and capture `first_timestamp_ms` from entry 0 in `encode_with_block_size` and `ExtentFlushSnapshot`.
   - In [`components/extent-node/src/s3_reader.rs`](../../components/extent-node/src/s3_reader.rs): update the 0-Data-Block shortcut in `lookup_timestamp_by_key` to `lo_offset == footer.start_offset && target_ts <= footer.first_timestamp_ms` returning `(start_offset, footer.first_timestamp_ms)` unconditionally for both `LogAppendTime` and out-of-order `CreateTime`.
4. **Stream Manager Metadata & SeekTimestamp**
   - In [`components/stream-manager/src/metadata.rs`](../../components/stream-manager/src/metadata.rs) and [`components/stream-manager/src/store.rs`](../../components/stream-manager/src/store.rs): persist and propagate `stream.timestamp_type`, rename `min_timestamp` -> `first_timestamp` across SQL queries and structs, and update `MetadataStore::seek_timestamp` `exact_match` to `target_ts <= ext.first_timestamp_ms && ext.start_offset >= trim_offset` returning `(Offset(ext.start_offset), Some(ext.first_timestamp_ms))`.
5. **Client Library (`StreamClient` & `ClusterClient`)**
   - In [`components/client/src/lib.rs`](../../components/client/src/lib.rs): add `timestamp_type` support to `create_stream` (keeping ergonomic default `LogAppendTime` helper + explicit `create_stream_with_options` / `timestamp_type` parameter), use `AppendBatchAck.timestamp_type` in `reader_task` coalesced dispatch (preserving `CreateTime == 0` verbatim), and fix the `NeedSmFallback` livelock in `ClusterClient::lookup_timestamp` by passing `min_offset = seek_res.trim_offset.max(extent_info.start_offset)` on Active fallback.
6. **Tests & Documentation**
   - Update existing unit and integration tests in place for `first_timestamp_ms` and `TimestampType`.
   - Add targeted unit & live MySQL integration tests covering:
     - `TimestampType::LogAppendTime` overwriting client-supplied timestamps and maintaining monotonicity across epoch failovers.
     - `TimestampType::CreateTime` storing out-of-order timestamps and `timestamp_ms == 0` verbatim (single, batch, and auto-coalesced).
     - Exact first-match `MetadataStore::seek_timestamp` and `S3ReadCache::lookup_timestamp_by_key` 0-IOPS shortcuts on out-of-order `CreateTime` extents (`[5000, 1000]`, queries `500` and `2500` both returning `(start_offset, 5000)`).
     - Out-of-order `CreateTime` + retention GC (`trim_offset` trimming a high-`CreateTime` Extent 1 while lower-`CreateTime` Extent 2 remains evicted and Active Extent 3 holds the match — verifying zero `NeedSmFallback` livelock!).
   - Update [`docs/design.md`](../design.md), [`docs/frame-format.md`](../frame-format.md), [`docs/plan/stream-timestamp.md`](stream-timestamp.md), and [`docs/plan/record-batch.md`](record-batch.md).

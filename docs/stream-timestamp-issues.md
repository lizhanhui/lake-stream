# Stream Timestamp: Review Issues

Review of commit `f052bb1` ("Add monotonic LogAppendTime record timestamps and timestamp-to-offset lookup") on `feat/stream-timestamp`.

Verification run during review:

- `cargo build --all-targets`: OK
- `cargo test --workspace --lib`: all pass
- `cargo clippy --all-targets -- -D warnings`: clean
- `cargo test --test timestamp_lookup_integration`: 2/2 pass
- Other changed integration suites (failover, replication, s3_flush, ...) were not run.

Status: **not ready to merge** until ISSUE-1 is fixed and ISSUE-2/3 are confirmed acceptable.

---

## ISSUE-1 (must fix): Lookup of an old timestamp fails once all sealed history is trimmed

**Where**

- `components/extent-node/src/stream.rs:1213`: `Stream::lookup_timestamp_primary`
- `components/extent-node/src/stream.rs:482`: `StreamInner::insert_evicted_meta`
- `components/extent-node/src/stream.rs:778`: `Stream::apply_epoch_metadata`
- `components/stream-manager/src/metadata.rs:1809`: `MetadataStore::get_stream_timestamp_floor_and_trim`
- `components/stream-manager/src/metadata.rs:1848`: `MetadataStore::seek_timestamp`
- `components/client/src/lib.rs:2110`: `ClusterClient::lookup_timestamp` (retry at line 2208)

**Problem**

1. On the Primary, `lookup_timestamp_primary` returns `NeedSmFallback` whenever
   `storage_class == S3 && has_evicted_history && target_ts <= evicted_max_timestamp_ms`.
2. `evicted_max_timestamp_ms` comes from every evicted extent, including ones that are
   already below `trim_offset`. It also comes from `RegisterExtent.timestamp_floor_ms`,
   which `get_stream_timestamp_floor_and_trim` computes as `MAX(max_timestamp)` over all
   Sealed/Flushed rows **without filtering by `trim_offset`**.
3. On the Stream Manager, step 1 of `seek_timestamp` only considers extents with
   `end_offset > trim_offset`. If every Sealed/Flushed extent is below `trim_offset`, it
   falls through to step 2 and returns the Active extent.
4. The client sends a stream-scoped `LookupTimestamp` to that Primary. The Primary again
   answers `NeedSmFallback`, and the client `continue`s ("rollover + flush raced").
5. After `MAX_ATTEMPTS = 3`, the client returns a generic
   `"lookup_timestamp failed for stream ..."` error. It should return the earliest
   retained offset (`max(trim_offset, first active offset)`) instead.

**Impact**

Kafka `ListOffsets` (or MQTT `SUBSCRIBE`) with an old timestamp fails after retention GC
has trimmed all sealed history. This is a routine production scenario.

**Suggested fix (any of)**

- On the extent node, only count evicted extents with `end_offset > trim_offset` toward
  `evicted_max_timestamp_ms`. Recompute it when `trim_offset` advances.
- In `get_stream_timestamp_floor_and_trim`, keep the monotonic floor (used by
  `raise_timestamp_floor`) separate from the "retained history max ts" (used for the
  fallback decision). The latter should only include rows with `end_offset > trim_offset`.
  Note: the monotonic floor must still include trimmed extents.
- Or, when SM has already resolved to the Active extent, let the client send a
  RAM-only / no-fallback lookup so the Primary resolves locally (clamped to `trim_offset`).

**Test to add**

An integration test that seals and flushes several extents, advances `trim_offset` past
all of them, then calls `ClusterClient::lookup_timestamp` with a timestamp older than the
retained data. It should get back the earliest retained offset, not an error.

---

## ISSUE-2 (confirm): Existing migration `V1__initial_schema.sql` edited in place

**Where:** `components/stream-manager/migrations/V1__initial_schema.sql`

The commit adds `min_timestamp`, `max_timestamp` and `idx_stream_state_max_ts` directly
to V1. Refinery's divergence check would normally stop any database that has already
applied V1 from starting.

The repo has folded changes into V1 before (e.g. `ddd9ae8`, `56305c4`), so this is
acceptable **only if** no persistent deployment exists yet. Otherwise add a
`V2__extent_timestamps.sql` with `ALTER TABLE ... ADD COLUMN` and `ADD INDEX`.

---

## ISSUE-3 (confirm): Breaking on-disk and wire format changes, no rolling upgrade

**Where**

- `components/extent-node/src/s3_codec.rs:34`: `S3_EXTENT_VERSION = 3`
- `components/extent-node/src/s3_codec.rs:198`: the decoder rejects any version other than 3
- Arena / `ForwardBatch` / `ReadResp` record layout is now `[len u32][timestamp_ms u64][payload]`
- `AppendAck`, `AppendBatchAck`, `Forward` and `RegisterExtent` gained fields

**Problem**

- Existing v2 S3 objects can't be read after upgrade (cold reads fail).
- Mixed-version extent nodes can't replicate to each other (`ForwardBatch` layout differs).
- Old clients can't parse `ReadResp` records.

**Action**

Confirm the system is pre-production. If so, record in `docs/plan/stream-timestamp.md`
that this is a breaking change requiring a full-cluster restart and an empty or wiped S3
namespace. If not, add v2 decode support (records with no timestamp, e.g. fall back to
`flushed_at` or 0) and a version-gated rollout.

---

## Minor

### MINOR-1: `next_timestamp_ms` uses a load + store instead of an atomic max

`components/extent-node/src/stream.rs:753`. It's safe today: appends are single-writer
via the `in_flight` leader, and `apply_epoch_metadata` runs under the
`role_transition` write lock. A concurrent `raise_timestamp_floor` (`fetch_max`) between
the load and the store could still be overwritten by a smaller value if a future caller
breaks those assumptions. Consider `fetch_max(now_ms)` and returning `max(prev, now_ms)`.

### MINOR-2: Each record grows by 8 bytes

The record header goes from 4 to 12 bytes in the arena and in S3. For small MQTT payloads
(tens of bytes) this is a large relative overhead on memory, extent capacity and S3
storage. Add a note and benchmark numbers (`benches/store_append.rs`) to the plan doc.

### MINOR-3: `handle_lookup_timestamp` may return offset 0 on a miss

`components/extent-node/src/store/read.rs:317` / `:431`. On `Ok(None)`, with
`max_offset == 0`, the response offset is `fallback_end`. If the stream isn't present
locally (pure S3 path by `s3_key`), `fallback_end` is `max_offset`, which is 0. The current
`ClusterClient` always sends `extent_info.end_offset`, so nothing hits this today, but
direct `StreamClient::lookup_timestamp` callers could. Use `header.end_offset` from the S3
index in that case.

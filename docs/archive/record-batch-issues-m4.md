# Review: RecordBatch Storage & TimestampType Commits (after fixes)

Commits reviewed (everything after `a53c99f` on `develop`):

- `0fe85722` — feat: native variable-stride RecordBatch storage, 4 KiB sparse dual index, and dual timestamp support
- `0a8b20ec` — feat: first-class per-stream Kafka CreateTime and LogAppendTime support
- `41478d28` — fix: resolve RecordBatch/TimestampType review findings (RB-001 through RB-005)
- `42e96ff3` — fix: clamp mid-batch timestamp lookup lower bound and align client/SST docs
- `4b18a648` — chore: add code review report
- `132f9245` — docs: align design docs and client append helpers with per-span time_index and TimestampType

Scope: `extent-node` (extent, stream, store, S3 codec/reader), `client`, `stream-manager` (metadata), `rpc`, `common`, `docs/design.md`, `docs/plan/record-batch.md`.

The two High findings from the prior rounds are genuinely fixed, and the correctness of the per-span/per-block
max index, the arena publish ordering, and the `seek_timestamp` snapshot holds up under re-derivation.
What remains is one still-misleading wire-contract comment, residual design-doc drift against removed
identifiers, an O(spans) index walk, and one SQL path that still treats timestamp `0` as "unset".

`132f9245` landed while this review was in progress, so all line references below are against that HEAD.
The working tree additionally carries uncommitted `docs/design.md` edits and an untracked
`docs/record-batch-issues-grok-2.md`; neither is part of the reviewed branch state.

## Summary

| ID | Severity | Area | Title |
|----|----------|------|-------|
| M4-001 | Medium | `rpc` + `extent-node` | `Append` / `AppendJob` doc comments still describe the removed `timestamp_ms == 0` sentinel |
| M4-002 | Low | Docs + comments | Design/plan text and field docs still reference removed identifiers and the superseded prefix-max index |
| M4-003 | Low | ExtentNode RAM index | `first_span_ge_timestamp` is an O(spans) linear walk, not the O(log spans) search the design claims |
| M4-004 | Low | Stream Manager SQL | `record_extent_flushed` still gates timestamp writes on the timestamp value instead of extent non-emptiness |

---

## M4-001 — `Append` / `AppendJob` doc comments still describe the removed `timestamp_ms == 0` sentinel

**Severity:** Medium (a caller or future handler that follows the comment persists Unix epoch `0` on a `CreateTime` stream)

**Locations:**

- `components/rpc/src/frame/header.rs:34` — `VariableHeader::Append::timestamp_ms`
- `components/extent-node/src/store/types.rs:101` — `AppendJob::timestamp_ms`

### Root cause

Both comments still document the pre-`0a8b20ec` inference rule:

```rust
// components/rpc/src/frame/header.rs:33-35
offset_span: u32,
/// `0` = server-assigned monotonic `LogAppendTime`; `> 0` = client `CreateTime`.
timestamp_ms: u64,
```

```rust
// components/extent-node/src/store/types.rs:101
/// Single-entry timestamp (`0` = `LogAppendTime`, `> 0` = `CreateTime`; ignored when `entry_count > 0`).
```

The server no longer infers anything from the value. `do_append_and_respond`
(`components/extent-node/src/store/append.rs:452-459`), `append_split_raw_batch`
(`append.rs:888-901`), and `handle_append_batch_inner` (`append.rs:1857-1861, 1909-1915`) all branch purely on
`stream.timestamp_type()`:

```rust
let timestamp_ms = match ts_type {
    TimestampType::LogAppendTime => stream.next_timestamp_ms(),
    TimestampType::CreateTime => {
        stream.raise_timestamp_floor(req_timestamp_ms);
        req_timestamp_ms
    }
};
```

`42e96ff3` fixed exactly this class of drift on `AppendEntryInput` / `StreamClient::append_entry`, and `132f9245`
fixed the `append` / `append_batch` helper docs, but these two copies were missed. `AppendJob` is the internal
carrier for the follower-delegation path, so the comment sits directly next to code that a future maintainer
would plausibly extend.

### Fix

Replace both with the per-stream policy wording already used in `components/client/src/lib.rs:54-59`:

> Interpretation is governed by the stream's `TimestampType`: `LogAppendTime` streams overwrite it with the
> Primary's monotonic clock; `CreateTime` streams store it verbatim (including `0`).

---

## M4-002 — Design/plan text and field docs still reference removed identifiers and the superseded prefix-max index

**Severity:** Low (documentation drift; no runtime effect)

**Locations:**

- `docs/design.md:379` — arena diagram still `[len|payload][len|payload][len|payload]`
- `docs/design.md:385-386` — `record_count : AtomicU64`, `committed_seq : AtomicU64`
- `docs/design.md:399` — `append_inner on active extent`
- `docs/design.md:429` — "`try_append_active` → `append_inner`", "`record_count`", "`committed_seq`"
- `docs/design.md:431` — "If `append_inner` returns `ExtentFull`"
- `docs/design.md:482` — "reads the final `record_count`"
- `docs/plan/record-batch.md:112` — "`encode_with_block_size` … tracking true `(min_timestamp_ms, running_max_ts)`"
- `components/extent-node/src/extent.rs:459-460` — `index` field doc says "prefix-max timestamps"
- Cosmetic: `components/extent-node/src/stream.rs:2313` ("local record_count"), `stream.rs:3458` ("readable_count"),
  `s3_codec.rs:1778`, `s3_codec.rs:1829`, `s3_codec.rs:1934`, `s3_reader.rs:1765` (test name)

### Root cause

`132f9245` updated the `SparseExtentIndex` prose in `docs/design.md` and sections 1/3 of
`docs/plan/record-batch.md`, but the surrounding `docs/design.md` "Arena Layout" code block and the
"Append Path" numbered steps were left on the pre-`0fe85722` vocabulary. The paragraph immediately above
the block (`docs/design.md:373-377`) correctly describes the 16-byte header and `TimestampType`, so the file
now contradicts itself within a few lines.

`docs/plan/record-batch.md:112` is the last surviving reference to `running_max_ts`; the encoder tracks
`first_ts_seen`, per-block `block_max_ts`, and `extent_max_ts` (`components/extent-node/src/s3_codec.rs:854-918`),
and `decode_time_index` (`s3_codec.rs:1114-1157`) validates each block max against `footer.max_timestamp_ms`
without requiring monotonicity.

`extent.rs:459-460` is the most misleading of the set: it documents the index as "prefix-max timestamps",
which is precisely the semantics `41478d28` (RB-001) removed because it produced false misses on
anchor-aligned `min_offset` under out-of-order `CreateTime`. The struct-level doc at `extent.rs:279-289` is
correct ("per-span maximum … never suffering prefix-max inflation").

### Fix

- `docs/design.md`: arena diagram → `[len|ts|span|payload]`, fields → `entry_count` / `committed_offset` /
  `limit_offset`, `append_inner` → `append_entry`, "final `record_count`" → "final `committed_offset`".
- `docs/plan/record-batch.md:112` → "tracking `first_ts_seen` and per-block `block_max_ts` / `extent_max_ts`".
- `extent.rs:459-460` → "per-span maximum timestamps".

---

## M4-003 — `first_span_ge_timestamp` is an O(spans) linear walk, not the O(log spans) search the design claims

**Severity:** Low (latency only; correctness is exact)

**Locations:**

- `components/extent-node/src/extent.rs:384-391` — `SparseExtentIndex::first_span_ge_timestamp`
- `components/extent-node/src/extent.rs:1692-1694` — call site in `Extent::lookup_timestamp_in_range`

### Root cause

RB-001 correctly replaced the prefix-max `time_index` with a per-span max, which invalidates the
`partition_point` binary search that the old code used. The replacement is a linear walk:

```rust
fn first_span_ge_timestamp(&self, first_span: usize, last_span: usize, target_ts: u64) -> Option<usize> {
    (first_span..=last_span).find(|&k| self.time_entry(k) >= target_ts)
}
```

Each step is an `Acquire` load of a `Box<[AtomicU64]>` slot, i.e. a likely cache miss per span.
`slots = capacity.div_ceil(4096) + 1`, so a 256 MiB extent (`DEFAULT_MAX_EXTENT_CAPACITY`) has 65,537 spans and
a `lookup_timestamp` / Kafka `ListOffsets` call can walk all of them — versus the `<= 16` steps documented for
the offset index. The cost scales with extent capacity, which is exactly the dimension the sparse index was
introduced to compress.

The S3 cold path has the same shape (`s3_reader.rs:1147-1153`, `.position(...)` over `time_index`) but is
bounded by `block_count <= 2,048`, so it is not worth changing.

### Fix

For `TimestampType::LogAppendTime` streams the per-span max array *is* monotonically non-decreasing, so a
`partition_point` fast path is still valid there and restores the `<= 16`-step bound for the common case:

```rust
// LogAppendTime: per-span max is monotonic -> binary search is exact.
// CreateTime: fall back to the linear walk.
```

Alternatively, store a small auxiliary prefix-max array purely for the skip scan (the RB-001 review's own
suggestion for `timestamp_bounds_up_to`), accepting the extra `slots * 8` bytes.

---

## M4-004 — `record_extent_flushed` still gates timestamp writes on the timestamp value

**Severity:** Low (harmless today; diverges from the RB-005 cleanup)

**Locations:**

- `components/stream-manager/src/metadata.rs:4021` — `has_nonzero_ts`
- `components/stream-manager/src/metadata.rs:4026-4027` — `Sealed -> Flushed` branch
- `components/stream-manager/src/metadata.rs:4056-4057` — already-`Flushed` branch

### Root cause

RB-005 replaced the value-based guards with "extent non-empty" guards in `upsert_reconciled_extent_tx`
(`metadata.rs:855-856`), `record_extent_sealed` (`metadata.rs:3723-3724`), and `seal_and_reopen_tx`, so a
legitimate `CreateTime` extent with `first_timestamp = 0` now persists accurately. `record_extent_flushed`
was left on the old shape:

```rust
let has_nonzero_ts = first_timestamp_ms > 0 || max_timestamp_ms > 0;
```

```sql
-- Sealed -> Flushed
first_timestamp = IF(?, ?, first_timestamp),
max_timestamp   = IF(?, ?, max_timestamp)

-- already Flushed
first_timestamp = IF(max_timestamp = 0 AND ?, ?, first_timestamp),
max_timestamp   = IF(max_timestamp = 0 AND ?, ?, max_timestamp)
```

Two consequences:

1. A legitimate all-zero `CreateTime` extent (`first = 0`, `max = 0`) can never correct a stale non-zero row,
   because `has_nonzero_ts` is `false`.
2. In the already-`Flushed` branch, a non-zero `max_timestamp` blocks any `first_timestamp` correction
   regardless of `has_nonzero_ts`.

There is no observable bug today: the column default is `0`, and the seal path already wrote the authoritative
`(first_timestamp, max_timestamp)` for any non-empty extent. But this is the path a re-flush / DR flush takes,
and it is the last place in the codebase where `0` is still treated as "unset".

### Fix

Gate on `end_offset > start_offset` (the extent is non-empty) rather than on the timestamp value, matching
`upsert_reconciled_extent_tx`. For the already-`Flushed` branch, drop the `max_timestamp = 0` conjunct.

---

## What holds up

- **Arena publish ordering.** `append_entry` (`extent.rs:799-807`) and `append_entries_batch`
  (`extent.rs:964-985`) publish bytes → timestamp bounds → sparse index → `committed_offset` (Release).
  Readers derive `first_span`/`last_span` from a `committed_offset` they loaded with `Acquire`, so every
  `time_index` slot they consult was finalized before that store; the non-atomic
  `time_index[len - 1]` max update in `record_entry` (`extent.rs:342-347`) therefore cannot cause a false skip.
- **The RB-001 fix is exact, and the "at most 2 spans / 2 Data Block GETs" bound is real.** For any span
  strictly between `first_span` and `last_span`, `span_max >= target_ts` guarantees an in-window hit, because
  all entries starting in that span lie inside `[lo_offset, readable_end)`. Only `first_span` (entries below
  `lo_offset`) and `last_span` (entries past `readable_end`) can fail, which bounds the walk at 2 spans in RAM
  (`extent.rs:1699-1730`) and 2 Data Block GETs on S3 (`s3_reader.rs:1146-1183`).
- **`timestamp_bounds_up_to`'s trimmed-prefix path is correct** (`extent.rs:1625-1647`). An entry starting in
  span `k` and extending past `readable_end` forces `last_span == k`, because the next anchor's `rel_offset`
  equals that entry's end and is therefore `> readable_end - 1`. So `max(time_index[0..last_span])` never
  folds in a straddling entry, and the trailing `<= 4 KiB` scan is the only place it is considered.
- **`validate_universal_batch`** (`extent.rs:832-884`) covers truncated headers, truncated payloads, trailing
  bytes, `offset_span = 0`, and u32 span overflow. `append_entries_batch` rewrites `LogAppendTime` headers
  *before* the CRC and *before* the zero-copy `ForwardBatch` slice is taken, so replicas receive identical bytes
  and checksums match.
- **Quorum accounting on entry boundaries.** `assigned_offset = base + offset_span - 1`
  (`append.rs:512`, `append.rs:734`), the Secondary watermark is `extent.last_offset()` (inclusive,
  `forward.rs:430`), and `committed_end_offset = quorum_offset + 1` (`ack_queue.rs:188`). Consistent.
- **RB-002 is genuinely closed.** `seek_timestamp_with_hook` (`metadata.rs:1948-2110`) issues
  `SET TRANSACTION ISOLATION LEVEL REPEATABLE READ` before `BEGIN` and runs all four reads (trim_offset,
  Sealed/Flushed, Active, tail) on that one transaction, committing before returning from each branch. A
  rollover committed during `after_sealed_query` cannot swap in the successor Active extent.
- **Upper-bound entry exclusion is the right call.** `next_offset > readable_end` (`extent.rs:1713`) and
  `entry_end <= hi_rel` (`s3_reader.rs:1174`) drop a batch that straddles the exclusive bound rather than
  clamping into it. Every current bound (`limit_offset`, `committed_end_offset`, SM `extent.end_offset`,
  `trim_offset`) is entry-aligned, so clamping would only risk exposing uncommitted entries past the frontier.
  `132f9245` records this as intentional.
- **`ForwardInitExtent.timestamp_type` is now applied** on Secondaries (`forward.rs:189`), and
  `AppendBatchAck.timestamp_type` correctly disambiguates coalesced waiter timestamps in
  `StreamClient::reader_task` (`client/src/lib.rs:419-437`), including `CreateTime == 0`.

## Verification

- `cargo test --workspace --lib` — all suites green.
- `cargo clippy --workspace --all-targets` — 0 warnings.
- Integration suites requiring live MySQL and Silo S3 were **not** re-run; the `41478d28` / `42e96ff3` commit
  messages report 320/320 and 5/5 respectively.

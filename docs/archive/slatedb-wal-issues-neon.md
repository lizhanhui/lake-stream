# `slatedb-wal` Code Review Issues

- **Scope:** Commits since `db708a5e6c062d8a3b0aa4886305456ab23951c1` (`645fe1a`, `1ebd6d3`, `df00d01`)
- **Date:** 2026-12-23
- **Verification baseline:** `cargo test -p slatedb-wal` (10/10 passed), `cargo clippy -p slatedb-wal --all-targets -- -D warnings` (clean)

---

## Follow-up verification

The original findings below describe the reviewed revisions. The fixes are in
[`components/slatedb-wal`](../../components/slatedb-wal/README.md).

| Finding | Resolution |
|---|---|
| 1 | Use the server-assigned fence offset for the replay limit and next writer. Accept legacy empty fences with stale predictions; keep data positions strict. Upgrade readers first. |
| 2 | Validate active reads against the primary watermark and immutable/flushed reads against the recorded extent end. |
| 3–4 | Publish the terminal reason before dropping the receiver. Reject new flushes on closed or failed writers immediately. |
| 5 | Retry one explicit pipelined sequence rejection at ordered retirement with unchanged identity and payload. Persistent errors fail closed. |
| 6 | Check the latest manifest boundary even when the upper bound is unbounded. No deletion enabled. |
| 7 | Cache the primary address per tailing cursor. Refresh on failure. Recovery still resolves the active primary afresh. |
| 8 | Documented the fatal append error and size budget. Callers must validate before submission. |
| 9–10 | Added race, retry, dropped-signal, terminal flush and range regressions; expanded macro formatting. |
| 11 | Drop the cached tailer primary route after 50 consecutive idle polls (~1 s) so an asymmetrically partitioned old primary cannot stall a live tailer. |
| 12 | Set `blocked = true` on a pipelined `OutOfOrderSequence` retry so remaining in-flight requests drain before dispatching new RPCs. |
| 13 | Pass `WAL_KEEPALIVE_MS=200` for all `local_cluster.py` probe modes and gate the 1.5 s business-stream expiry check on `WAL_IDLE_CHECK_MS`. |
| 14 | Added unit test coverage for `Config::validate()` rejecting `producer_keepalive == Duration::ZERO`. |
| 15 | Validate `sequence.checked_add(1)` before mutating `state.reserved` in the keepalive branch. |

Verification: 19 Rust tests passed, including racing-fence reopen, stale-primary idle route
refresh, pipeline drain across early and late enqueue signals, idle keepalive serialization, and
config validation. Strict Clippy and `rustfmt --check` passed. With five in-flight RPCs, RF1/2/3
`JournalS3` recovered all 384 acknowledged two-key batches after extent-process kills with disks
intact. This is not a physical power cut or a proof of automatic cross-store fencing.

## High

### 1. Racing `fence_and_init` can permanently brick the WAL stream

- **Locations:**
  - `components/slatedb-wal/src/lib.rs:256-278` (`LakeWal::fence_and_init`)
  - `components/slatedb-wal/src/lib.rs:160-166` (`Native::append`)
  - `components/slatedb-wal/src/codec.rs:24-36, 95-98` (`fence`, `decode`)
  - `components/common/src/producer_state.rs:409-411` (`ProducerStateTable::check_against_entry`)

- **Root cause:**
  `fence_and_init` reads `next = self.log.tail().await?`, embeds that predicted offset `next` inside the fence frame (`codec::fence(self.config.generation, epoch, next)`), and appends it with `(producer_epoch = token, base_sequence = 0)`.

  Unlike object-store `put_if_not_exists(wal_id)`, Lake Stream's `append_entries` does not enforce an expected base offset precondition. `ProducerStateTable::check_against_entry` accepts any higher `producer_epoch` with `base_sequence = 0` (`AcceptEpochBump`) and commits it at whatever the current stream tail is.

- **Failure trace:**
  1. Writer 2 (epoch 2) calls `tail()` and sees `next = 10`, then encodes `fence(..., id = 10)`.
  2. Writer 1's in-flight append (or a competing opener) commits at offset `10` before Writer 2's RPC arrives.
  3. Writer 2's fence commits durably at offset `11` with `id = 10` baked into its payload.
  4. `Native::append` fails on `ack.base_offset.0 (11) != start (10)`, leaving offset `11` committed on the stream.
  5. Every future recovery calls `codec::decode(payload, generation, 11)`, which rejects `b.get_u64() != id` (`10 != 11`) with `WalError::DataError("wrong WAL epoch or position")`. The database can no longer be reopened.

- **Suggested fix:**
  - Do not bake a client-guessed offset into fence frames (e.g., encode `id = 0` for fence frames and skip the `id` equality check when `seq == 0 && count == 0`).
  - Have `Log::append` return the server-assigned `ack.base_offset.0` (while still validating `start` for data frames or returning the actual offset for fences).
  - Use the returned committed `fence_id` and `end = fence_id + 1` for the `tail() == end` check, replay cursor upper bound, and `Writer::new`.

---

### 2. `Native::page` watermark check can falsely reject valid reads on `Flushed` extents

- **Locations:**
  - `components/slatedb-wal/src/lib.rs:115-129` (`Native::page`)
  - `components/extent-node/src/store/read.rs:62-81, 208-297` (`handle_read`)

- **Root cause:**
  `Native::page` unconditionally rejects any record with `r.offset.0 >= high.0`, where `high` is the `high_watermark` returned by `read_extent_bounded`.

  On `ExtentState::Flushed` extents served from cold S3 (`explicit_s3_key`), if the serving replica still has the stream registered in `self.streams`, `ExtentNode` populates `ReadResp.high_watermark` from that replica's `snap.local_max`, not from `info.end_offset`. If a lagging secondary serves the cold S3 read (`local_max < info.end_offset`), `read_extent_bounded` returns valid committed records up to `info.end_offset` while `high.0 == local_max`. `Native::page` then fails replay/recovery with `WalError::DataError("read exceeded committed watermark")`.

- **Suggested fix:**
  Check `r.offset.0 >= high.0` only when `info.state == ExtentState::Mutable` (primary-bounded read), and check `r.offset.0 >= info.end_offset` when `info.state != ExtentState::Mutable` (`Sealed` / `Flushed`).

---

## Medium

### 3. Race between dropping `rx` and publishing `closed_reason` misclassifies errors as `WalError::Closed`

- **Locations:**
  - `components/slatedb-wal/src/writer.rs:72-76` (`Writer::new`)
  - `components/slatedb-wal/src/writer.rs:220-229` (`Writer::append`)

- **Root cause:**
  The background task moves `rx` by value into `drain(wal, epoch, rx, &events, &notify)`. When `drain` returns `Err(WalError::Fenced)` or `Err(WalError::Unavailable(_))`, `rx` is dropped **before** `publish(&events, &notify, |s| s.closed_reason = Some(reason))` acquires the `events.0` mutex.

  If `Writer::append` executes `tx.reserve().await` in that window, `reserve()` returns `Err` while `state.status.closed_reason` is still `None`, so the fallback `.unwrap_or(WalError::Closed)` returns `WalError::Closed`. SlateDB maps `WalError::Closed` to `ErrorKind::Closed(CloseReason::Clean)` instead of `Fenced` or `Unavailable`.

- **Suggested fix:**
  Pass `&mut rx` into `drain`, call `publish(&events, &notify, |s| s.closed_reason = Some(reason))` first, and call `drop(rx)` immediately afterward (releasing any queued `Item` semaphore permits so blocked `acquire_many_owned` callers also wake and observe the terminal `closed_reason`).

---

### 4. `Writer::flush` does not check `closed_reason` before returning

- **Locations:**
  - `components/slatedb-wal/src/writer.rs:245-261` (`Writer::flush`)
  - SlateDB reference: `slatedb/src/batch_write.rs:433` (`DbInner::force_flush`), `slatedb/src/wal/slatedb/writer.rs:239` (`SlateDbWalWriter::flush`)

- **Root cause:**
  Unlike `SlateDbWalWriter::flush` (which calls `inner.check_exited()?`), `Writer::flush` returns `Ok(WalFlushResult { wal_id: self.reserved, completion })` without checking `closed_reason`:
  1. SlateDB's `DbInner::force_flush` (used by `force_batch_writer_flush`) awaits `wal_writer.flush().await?.wal_id` and drops `completion`. On an already-failed or closed WAL, it receives `Ok(self.reserved)` instead of the terminal `WalError`.
  2. After a clean `close()` where `last_flushed_wal_id == self.reserved`, awaiting `completion` also returns `Ok(())` because `state.last_flushed_wal_id >= wal_id` is checked before `state.closed_reason`.

- **Suggested fix:**
  Check `self.observer.0.lock().status.closed_reason` at the start of `Writer::flush()` and return `Err(reason.clone())` immediately if set.

---

### 5. Concurrent `ClusterClient::append_entries` retries with `max_in_flight > 1` can trigger `OutOfOrderSequence` on disconnect/failover

- **Locations:**
  - `components/slatedb-wal/src/writer.rs:158-163, 186-198` (`drain`)
  - `components/client/src/cluster/append.rs:307-398` (`ClusterClient::append_entries`)

- **Root cause:**
  `on_enqueued` only proves FIFO enqueue on the first attempt's TCP connection. When `max_in_flight > 1` and multiple RPCs are in flight inside `FuturesOrdered`, a TCP disconnect or primary failover wakes all in-flight `ClusterClient::append_entries` futures to run their internal retry loop concurrently in arbitrary poll order.

  If a later sequence reaches the new primary before an earlier sequence's retry, the server rejects it with `OutOfOrderSequence`, which `ClusterClient::append_entries` treats as non-retryable, closing the `WalWriter` on an otherwise recoverable transient disconnect/failover.

- **Impact & suggested fix:**
  Durability remains safe (the writer fails closed and retires completions strictly in order), so this is an availability tradeoff rather than data corruption. Either document this behavior explicitly in `Config::max_in_flight` and `README.md`, or coordinate retries in sequence order at the WAL drain layer instead of letting concurrent client retries race.

---

## Low / Minor

### 6. `WalGc::collect` ignores lower bounds on `Bound::Unbounded` ranges

- **Location:** `components/slatedb-wal/src/replay.rs:135-145`
- **Detail:** SlateDB's `WalGcTask` passes `WalFileRange(Bound::Included(replay_after_wal_id), Bound::Unbounded)` for the latest manifest. `collect` hits `Bound::Unbounded => continue`, so when there are no checkpoints it only checks offset 0 (`verify()`) and never verifies `replay_after_wal_id < high`. Check lower bounds as well (`Bound::Included(x) => x`, `Bound::Excluded(x) => x`) so truncation detection applies consistently to unbounded ranges.

### 7. Unbounded `WalIterator` polls StreamManager every 20 ms

- **Locations:** `components/slatedb-wal/src/lib.rs:95-113` (`Native::tail`), `components/slatedb-wal/src/replay.rs:36-43` (`Cursor::next`)
- **Detail:** When `end == None`, `Cursor::next` calls `Native::tail()` every 20 ms while idle, and `Native::tail()` calls `wait_stream_ready` (a StreamManager RPC) on every invocation rather than querying the cached primary and refreshing only on route/network failure. `DbReader` uses bounded ranges so it is unaffected, but direct unbounded `WalReader::iterator((n..).into())` callers generate ~50 SM RPCs/sec per idle tailer.

### 8. Oversized `WriteBatch` (>1 MiB) permanently closes the SlateDB instance

- **Locations:** `components/slatedb-wal/src/codec.rs:54-61`, `components/slatedb-wal/README.md:36`
- **Detail:** Returning `WalError::DataError` from `WalWriter::append` terminates SlateDB's `WriteBatchEventHandler` and shuts down the entire `Db` instance rather than merely rejecting that single write. Document this explicitly in `README.md` / rustdoc so callers validate batch size before calling `Db::write`.

### 9. Unit test coverage gaps

- **Location:** `components/slatedb-wal/src/tests.rs`
- **Detail:** Add unit tests covering:
  1. Dropped `enqueued` signal (`blocked = true` -> drains outstanding requests -> resumes).
  2. `Writer::flush()` called after `close()` and after an RPC failure.
  3. Racing append during `fence_and_init` (once issue #1 is fixed).

### 10. Formatting inside macros

- **Locations:** `components/slatedb-wal/src/writer.rs:162, 165-166`, `components/slatedb-wal/src/lib.rs:239`
- **Detail:** `rustfmt` skips macro bodies (`tokio::select!`, `matches!`), leaving compact spacing (`gate=None;`, `{Some(i)=>Some(i),None=>rx.recv().await}`, `matches!(&header[..],[r] if ...)`).

### 11. Asymmetric partition can stall cached primary route on unbounded tailers (`cc7fc2b` follow-up)

- **Locations:** `components/slatedb-wal/src/lib.rs:122-147` (`Native::poll_tail`), `components/slatedb-wal/src/replay.rs:31-53` (`Cursor::next`)
- **Detail:** `Native::poll_tail` caches `*primary` until `query_primary_offset` returns an error. If the old primary is partitioned from StreamManager (never receiving `Seal`) while remaining reachable from a live unbounded tailer, `en.query_primary_offset` continues returning `Ok(old_high)` (`!stream.is_epoch_sealed(cur_epoch)`) and the tailer stalls instead of discovering the new primary.
- **Fix:** Track consecutive idle polls in `Cursor` and clear `self.primary = None` after `IDLE_ROUTE_REFRESH_POLLS` (50 polls / ~1 s at 20 ms) without offset progress so the next `poll_tail` refreshes via StreamManager. Does not affect recovery or `DbReader` (which use bounded ranges / `tail()`).

### 12. Pipelined `OutOfOrderSequence` retry can dispatch new RPCs ahead of still-retrying successors (`cc7fc2b` follow-up)

- **Location:** `components/slatedb-wal/src/writer.rs:151-174` (`drain`)
- **Detail:** When `is_sequence_rejection(&result)` triggers an ordered retry for a failed request while later requests from the same disrupted pipeline are still pending inside `requests`, `blocked` remained `false`. Once the retried request retired (`requests.len() < max_in_flight` and `outstanding < WINDOW`), `drain` could dispatch a fresh request ahead of still-retrying successors, causing avoidable cascading `OutOfOrderSequence` rejections.
- **Fix:** Set `blocked = true` inside the `is_sequence_rejection(&result)` branch so `drain` finishes retiring the remaining in-flight pipeline before issuing new RPCs; `if requests.is_empty()` already clears `blocked = false` immediately when the pipeline drains.

### 13. Test harness expiry coupling (`76a4239` follow-up)

- **Locations:** `components/slatedb-wal/tests/local_cluster.py:62, 68-75`, `components/slatedb-wal/examples/wal_probe.rs:46-48, 110-150`
- **Detail:** `local_cluster.py` sets `producer_id_expiration_ms=1000` for all phases (`seed`, `recover`, `bench`), while `wal_probe` lowered `producer_keepalive` to 200 ms only in `recover` (leaving `seed` and `bench` on the 24-hour default). In addition, `wal_probe recover` unconditionally asserted `UnknownProducerId` on a `business-*` stream after 1.5 s, failing if invoked manually against a default 7-day cluster.
- **Fix:** Read `WAL_KEEPALIVE_MS` across all probe modes and gate the business-stream expiry check on `WAL_IDLE_CHECK_MS`. Have `local_cluster.py` pass `WAL_KEEPALIVE_MS=200` to every probe and `WAL_IDLE_CHECK_MS=1500` to `recover`.

### 14. Missing validation unit test for zero `producer_keepalive` (`76a4239` follow-up)

- **Locations:** `components/slatedb-wal/src/lib.rs:72-74`, `components/slatedb-wal/src/tests.rs`
- **Detail:** `Config::validate()` rejects `producer_keepalive.is_zero()`, but no unit test exercised that branch.
- **Fix:** Extend `reject_invalid_pipeline_limits` to verify `Duration::ZERO` is rejected and a positive keepalive passes validation.

### 15. Keepalive checks sequence overflow after mutating `state.reserved` (`76a4239` follow-up)

- **Location:** `components/slatedb-wal/src/writer.rs:199-216` (`drain`)
- **Detail:** The idle keepalive branch incremented `state.reserved` before checking `sequence.checked_add(1)`. Although benign because `drain` immediately fails and publishes `closed_reason = Some(DataError)`, checking both overflows before mutating `state.reserved` keeps the failure state cleaner.
- **Fix:** Validate both `state.reserved.checked_add(1)` and `sequence.checked_add(1)` before updating `state.reserved`.

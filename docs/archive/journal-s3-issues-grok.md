# Code Review: `StorageClass::JournalS3` (`7639aab`..`a0faee9`)

- **Reviewed range:** `7639aab0774e05554f09021e4159f078306ada5c`..`a0faee963785bd3a618c758dca6eab408c96dff0`
- **Commits:**
  - `cc9385e` `feat: add component design for storage class JournalS3`
  - `656d432` `feat(journal): add StorageClass::JournalS3 backed by standalone io_uring ring-buffer crate`
  - `2a2de2a` `perf(journal): switch journal CRC32C checksums from crc32c to SIMD-accelerated crc-fast`
  - `a0faee9` `feat(journal): proactive high-watermark tail seal-and-flush reclamation for JournalS3`
- **Checked against:** `docs/plan/storage-class-journal-s3.md`, `docs/plan/journal-proactive-reclaim.md`, `components/journal`, and the `extent-node` / `stream-manager` wiring
- **Line numbers:** refer to `HEAD` (`a0faee963785bd3a618c758dca6eab408c96dff0`)

## Verdict

The durability model is the right one. Only the Primary journals. `AckQueue` waits on `min(journal offset, replication quorum)`. Secondaries stay in RAM. An `RF >= 2` seal uses a live secondary quorum before it falls back to a `recovered_from_journal` primary, which is the full-cluster restart case. Replay stops on a bad header CRC, a mismatched `batch_lsn`, or a bad payload CRC, and recovered extents stay fenced `Immutable` until StreamManager seals them.

Two reactor bugs can still acknowledge data that a crash cannot replay. A third drops a journal submit after the append is already in RAM.

| Severity | Open | Fixed |
|----------|------|-------|
| P1 (blocker) | 2 | 0 |
| P2 | 1 | 0 |
| P3 | 0 | 0 |

---

## P1 Issues (Acknowledged Data That Replay Cannot See)

### P1-1 [P1] `[ ]` Reclaimed ring space is reused before the new tail is durable

**Where:**
- `components/journal/src/uring_engine.rs:304-312` (`UnpinExtent` stores the new `tail_lsn` immediately)
- `components/journal/src/uring_engine.rs:315-323` (same for `UnpinStream`)
- `components/journal/src/uring_engine.rs:374-380` (the next batch is admitted against that in-memory tail)
- `components/journal/src/uring_engine.rs:597-614` (the ping-pong superblock is a later asynchronous write)
- `components/journal/src/portable_engine.rs:115-121` (portable reactor does the same tail advance)
- `components/journal/src/portable_engine.rs:261-274` (superblock `sync_data` happens after the tail is already visible)
- `components/journal/src/replay.rs:251-272` (`scan_from_tail` starts at `superblock.tail_lsn` and stops when `batch_lsn != scan_lsn`)

**What is wrong:**
`UnpinExtent` / `UnpinStream` move `tail_lsn` as soon as `ExtentPinTracker` says the extent is reclaimable. The next `WriteFixed` is allowed to occupy that physical slot in the same reactor loop. The superblock that records the new tail is queued separately (`sb_pending_tail`) and becomes `persisted_tail_lsn` only when that write completes. Admission uses `tail_lsn`, not `persisted_tail_lsn`.

After a crash, replay loads the older superblock. If the first sector of that old tail was already overwritten, `scan_from_tail` stops on `batch_lsn != scan_lsn` and drops every later batch. That includes acknowledged records that were still ahead of the last durable superblock.

**Fix direction:**
- Admit new batches against the last tail whose superblock write has completed (`persisted_tail_lsn`), not the in-memory tail.
- Keep the in-memory tail only as the target of the next superblock checkpoint.

**Test to add:** Fill a small ring, unpin the oldest extent, overwrite that physical slot, and crash before the superblock write completes. Replay from the previous superblock must still return every batch that was acknowledged.

---

### P1-2 [P1] `[ ]` Without `RWF_DSYNC`, `durable_lsn` advances on the write completion, not the linked fsync

**Where:**
- `components/journal/src/uring_engine.rs:176-180` (probe failure selects the linked-`Fsync` path)
- `components/journal/src/uring_engine.rs:820-831` (`WriteFixed` is `IO_LINK`ed to `Fsync(DATASYNC)` with `user_data = u64::MAX - 2`)
- `components/journal/src/uring_engine.rs:700-708` (that fsync CQE only logs an error)
- `components/journal/src/uring_engine.rs:711-770` (the `WriteFixed` CQE inserts the batch into `completed_ooo` and `on_stream_durable` runs from there)

**What is wrong:**
`probe_rwf_dsync` falls back to a linked `fdatasync` when `pwritev2(..., RWF_DSYNC)` is unsupported. Every linked fsync shares one `user_data` value, and its completion does not belong to a batch. The data CQE is what marks the batch complete. `WriteFixed` completing means the bytes reached the page cache. `AckQueue` can then acknowledge the offset, and the linked fsync can still fail afterward. `on_fatal_io_error` runs after `on_stream_durable`.

The `RWF_DSYNC` path is fine: one CQE covers both the write and the durability flag. The fallback path is the one `tmpfs` and older kernels actually take.

**Fix direction:**
- Give each linked fsync its own `user_data` tied to the in-flight batch.
- Insert that batch into `completed_ooo` only when the fsync CQE succeeds.
- On fsync failure, do not advance `durable_lsn` and do not call `on_stream_durable` for that batch.

**Test to add:** Force `rwf_dsync_supported = false`. Complete the write CQE and delay the fsync CQE. No `on_stream_durable` callback may run until the fsync result is success.

---

## P2 Issues (Ack Waiting on a Record That Was Never Queued)

### P2-1 [P2] `[ ]` `submit` failure is ignored after the arena write and the pending ack

**Where:**
- `components/journal/src/lib.rs:299-329` (`check_writable` samples `head` / `tail` / `queued_bytes` and does not reserve)
- `components/journal/src/lib.rs:337-370` (`submit` repeats the sample, then `fetch_add`s `queued_bytes`)
- `components/extent-node/src/store/append.rs:707-719` (admission runs before the arena write)
- `components/extent-node/src/store/append.rs:814-824` (producer sequence is recorded as committed)
- `components/extent-node/src/store/append.rs:870-885` (`PendingAck` is enqueued)
- `components/extent-node/src/store/append.rs:888-920` (`AppendEntries` is submitted after that)
- `components/extent-node/src/store/mod.rs:406-413` (`submit_journal_record` logs `RingFull` / `ReactorClosed` and returns)
- The same order exists in `components/extent-node/src/store/append/drain.rs` and `components/extent-node/src/store/append/raw_batch.rs`

**What is wrong:**
`check_writable` and `submit` both read the ring counters. Neither holds those bytes until `submit`'s `fetch_add`. Two primaries can both pass the check. One `submit` then returns `RingFull` after the other reserved the tail.

By then the append is already in the arena, the producer sequence is recorded, and the `PendingAck` is queued. `submit_journal_record` drops the error. For `RF = 1` that ack completes only when `journal_offset` passes `assigned_offset`. Nothing will ever journal that offset, so the caller waits until the ack timeout. The same sequence of calls is duplicated on the drain and raw-batch paths.

**Fix direction:**
- Reserve `queued_bytes` inside the admission check that runs before the arena write, and release the reservation if the later `submit` fails.
- If `submit` still fails, fail that `PendingAck` with `ResourceExhausted` (or `InternalError` when the reactor is closed) instead of leaving it parked.
- Do not record the producer sequence as committed until `submit` has accepted the record.

**Test to add:** Two concurrent `JournalS3` appends against a ring with room for one of them. The loser must get `ResourceExhausted` and must not remain in `AckQueue`. A following idempotent retry of the loser must not fast-ack that offset.

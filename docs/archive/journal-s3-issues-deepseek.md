# JournalS3 Code Review Issues (DeepSeek)

Static review of commits `7639aab..HEAD`.

## Critical

### 1. `AppendBatch` / coalesced single-append paths bypass the journal entirely

- `components/extent-node/src/store/append/append_batch_inner.rs:194,396,425,512`
- `components/extent-node/src/store/append/split_batch.rs:162,312,423`

These paths still use `replica.is_standalone()` and never emit `InitExtent` / `AppendEntries` records or perform `check_journal_writable`.

Consequences:

- RF=1 `JournalS3`: client is ACKed directly from RAM with zero journal durability.
- RF>=2 `JournalS3`: `init_ack_queue` activates `requires_journal = true`, but `journal_offset` is never advanced, so ACKs wait until timeout. Worse, a later journaled append advances `journal_offset` past these offsets and drains ACKs for data that was never journaled.
- Duplicate fast-ACK uses the same standalone bypass.

Fix: apply the `uses_journal` gating/submission logic here too, or route these paths through a shared journal-submitting helper.

### 2. Admission check missing from the main append path, coalesced journal records exceed `max_batch_bytes`, and submit errors are swallowed

- `components/extent-node/src/store/append/drain.rs:492,516,703,863-897`
- `components/extent-node/src/store/mod.rs:408-416` (`submit_journal_record` only logs and ignores errors)
- `components/journal/src/lib.rs:299-345` (`check_writable` estimates with `+64`, below actual `53 + 14*seq + raw`; `submit` repeats a non-atomic check)

`drain_single_append_run` is the normal coalesced single-append path and has no `check_journal_writable` before mutating the arena. It can build an `AppendEntries` record up to the 8 MiB coalescing cap, while the default `max_batch_bytes` is 512 KiB.

Any `RingFull` / `RecordTooLarge` from `submit()` is swallowed after the append already succeeded in RAM and enqueued a `PendingAck`. A later successful append advances `journal_offset` past the dropped record, ACKing data that is not on disk; on crash it is lost.

Fix: size/split journal records to `max_batch_bytes`, check admission before mutation on every path, and propagate `submit()` failure as a request error (never leave a `PendingAck` for an unsubmitted record).

### 3. Reactor busy-spins forever when ring-full or impaired, and graceful shutdown can hang

- `components/journal/src/uring_engine.rs:465-485,620-627,643-668`

When `pending_records` is non-empty but cannot be packed because the ring is full (or `impaired` is true), `submitted_any == false` and `free_slots` is non-empty, so `need_wait` is false. The loop neither submits nor waits, spins at 100% CPU and logs the ring-full warning every iteration.

On a fatal `WriteFixed` completion, `impaired` is set and the loop continues with `pending_records` retained; `shutdown` requires `pending_records.is_empty()` and blocks forever waiting for an ack. `push_write_sqe` also discards SQ push errors (`let _ = ...`), which can strand an `InFlightBatch` forever.

Fix: include blocked-on-capacity and `impaired` states in the wait/error path, fail or reject queued records on impairment, rate-limit the log, and allow shutdown to drain or reject pending records.

### 4. Superblock checkpoint lag can leave `tail_lsn` physically overwritten before it is persisted

- `components/journal/src/uring_engine.rs:37,306-324` (portable engine has the same 4 MiB threshold)

`tail_lsn` only updates `persisted_tail_lsn` when `tail_lsn - persisted_tail_lsn >= 4 MiB`. If an extent is unpinned by e.g. 1 MiB and writes then wrap the ring, the physical slot at the persisted `tail_lsn` is overwritten by a newer lap. On crash, replay starts at the persisted tail, sees `hdr.batch_lsn != scan_lsn`, and stops at zero recovered batches, losing everything still in the ring.

This is guaranteed for ring sizes < 4 MiB (including planned 4 MiB tests) and possible for large rings if tail advances less than 4 MiB before a wrap.

Fix: checkpoint before any write can overwrite the physical region at `persisted_tail_lsn` (or checkpoint on every tail advance / each wrap).

### 5. Recovered journal pins for older epochs/flushed extents are never released

- `components/journal/src/lib.rs:170-180` pins every record as far back as the superblock tail.
- `components/extent-node/src/store/journal_replay.rs:192-200` builds each stream summary from only `latest_epoch_by_stream` / `recovered_extents[(stream, latest_epoch)]`.

`reconcile_recovered_journal_streams` only unpins those latest-epoch extents. Pins for older epochs, and extents already flushed to S3 before the crash whose journal records remain behind the lagging superblock tail, remain pinned forever, pinning `tail_lsn` and eventually causing permanent `RingFull`.

Fix: reconcile/unpin all replayed extents, including already-flushed extents and older epochs (or restore pins only for extents known to still be unflushed in SM).

## High

### 6. RF=1 `JournalS3` reads and `QueryOffset` treat the stream as standalone and expose un-journaled entries

- `components/extent-node/src/store/read.rs:69-98,348,360,447`

`quorum_committed_offset(epoch, standalone)` returns `local_max` immediately when `standalone == true`; `active_primary_quorum_end` is also gated on `cur_primary_standalone == Some(false)`. For RF=1 `JournalS3`, `replica.is_standalone()` is true, so HWM/read bounds ignore the journal gate and expose local appends before they are durable. The analogous `store/mod.rs` quorum-progress path was fixed, but these read paths were not.

Fix: pass `is_standalone && !storage_class.uses_journal()` into all HWM/read gating sites, or make `quorum_committed_offset` consult `AckQueue` whenever `requires_journal` is set.

### 7. Replayed RF>=2 `ReplicaInfo` is misclassified as standalone

- `components/extent-node/src/store/journal_replay.rs:70-78`
- `components/extent-node/src/store/types.rs:103-107`

`ReplicaInfo::is_standalone()` returns true when `replica_addrs.is_empty()`, and replay always sets `replica_addrs: Vec::new()`, even when `replication_factor > 1`. Recovered RF>=2 extents therefore pass standalone checks in seal/shutdown paths (e.g., `mark_standalone_primary`, `promote_pending_seal_flushes_for_shutdown`), which can authorize premature S3 flushing of a recovered local tail before SM's clamp.

Fix: make `is_standalone` depend on an explicit standalone flag or only `replication_factor <= 1`, at least during recovery.

### 8. `seal_resolution` falls back to the journal tail whenever secondary quorum fails, not only after full-cluster reboot

- `components/stream-manager/src/store/seal_resolution.rs:194,224-228,327-342`

`journal_primary_fallback` is used for any `resolve_secondary_seal_quorum` error including secondary crash, transient RPC failure, network partition, or timeout. In those cases the implementation commits/recovers the Primary's potentially un-replicated journal tail on RF>=2, even though surviving secondary state was not actually lost.

Fix: distinguish “all replicas lost state/rebooted” from “secondary reachable failure/timeout”; only use the journal fallback when secondaries genuinely have no state, otherwise fail/retry the seal rather than promoting an un-replicated tail.

### 9. `!RWF_DSYNC` fallback reports durability before `fsync` completes

- `components/journal/src/uring_engine.rs:689-708,795-832`

In the linked-`Fsync` fallback, `WriteFixed` CQEs still drive `completed_ooo` / `durable_lsn` and notify `on_stream_durable`; the linked `Fsync` CQE uses a shared `user_data == u64::MAX - 2` and is only checked for errors, not required before advancing durability. Superblock writes similarly accept the write completion without waiting for `fsync`.

Fix: attach completion ordering to the linked fsync (or perform `fdatasync` before advancing `durable_lsn`); give per-write fsync completion identifiers if errors need attribution.

### 10. Non-Linux portable backend does not compile

- `components/journal/src/portable_engine.rs:127` references `RECLAIM_URGENT_COOLDOWN`, which is not defined in that module (only `RECLAIM_NORMAL_COOLDOWN` exists at line 29). Any `cfg(not(target_os = "linux"))` build fails.
- Also validate that the portable path enforces ring-full admission before writing, since it lacks the reactor-side capacity guard present in `uring_engine`.

## Medium

### 11. Startup replay silently truncates on config/device changes

- `components/journal/src/replay.rs:220-222` returns an existing superblock without checking that its `ring_data_bytes` matches the opened device/file size.
- `components/journal/src/replay.rs:290` breaks the scan when an existing batch exceeds the newly configured `max_batch_bytes`.

Reducing journal size or `max_batch_bytes` can silently stop recovery at the first incompatible batch instead of failing startup clearly.

Fix: validate `ring_data_bytes` against the device and either error or explicitly reinitialize; reject configs smaller than the maximum existing on-disk batch or scan using the maximum aligned size found.

### 12. Replay reconstruction errors are logged and recovery continues with partial state

- `components/extent-node/src/store/journal_replay.rs:116-130`

A `replicate_raw_batch` failure only logs a warning; the stream is still marked `recovered_from_journal` and sealed, potentially acknowledging/serving a partial recovered extent. For an RPO=0 guarantee, startup replay failures should fail closed or mark the recovered extent corrupt so it cannot be flushed/read as complete.

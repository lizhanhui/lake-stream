# JournalS3 code review — Astra

**Recommendation: Request changes.** The review covers the 10 commits in `7639aab..f8333ba` on `develop` (140 files changed). All source locations are relative to `components/` at `f8333ba`.

Of the 10 findings, 8 are P1 and 2 are P2. Findings 01 and 02 were reproduced. Findings 03–10 are based on code inspection.

## Verification

- `cargo test --locked -p journal --lib` on Linux 5.4.241, 64 KiB memlock: 3 passed, 8 failed. The failures also occurred with one test thread.
- With process-local `ulimit -l 0`: **11 passed**. In a disposable snapshot, returning the portable fallback on probe error also passed all 11 original tests at the normal limit.
- An additional clean-restart test on the unmodified journal implementation reported 0 of 2 durable batches recovered. Details below.

The experiments used a disposable snapshot. The full workspace, database migrations and multi-node integration tests were not run.

## 01 · P1 · Replay silently discards valid batches over 64 MiB

**Source:** `journal/src/lib.rs:199–204, 375–403`, `journal/src/replay.rs:309–315`

Admission uses the configured batch size, but the scanner treats anything above 64 MiB as the end of the journal. A valid large group hides every later group, even those from other streams, and replay resumes writing at the discarded group.

**Reproduced:** Portable engine, 144 MiB file, 68 MiB batch limit, depth 1. Submit a 65 MiB payload, flush, submit 80 bytes on another stream, flush, and shut down. The completion sink confirmed both streams. Reopening with identical settings returned zero batches.

**Fix:** Share a format limit between admission and replay. Reject unsupported configurations before writing and fail explicitly on a valid but unsupported on-disk batch rather than treating it as a torn write.

## 02 · P1 · An unavailable kernel probe selects an unsupported write opcode

**Source:** `journal/src/uring_engine.rs:226–244, 267–285, 1103–1110`

On this host, tracing showed `IORING_REGISTER_PROBE` returning `EINVAL` and buffer registration failing with `ENOMEM`. The probe error branch assumes every opcode is supported, so registration failure selects plain `Write`, which this kernel rejects. The reactor then becomes impaired. The error message says `WriteFixed` even for plain writes.

**Fix:** Select the portable reactor when support cannot be established, or verify the actual opcode before accepting work. Cover the combination of an unavailable probe and failed buffer registration.

## 03 · P1 · Storage-class renumbering reverses existing durability policies

**Source:** `common/src/types.rs:247–265`, `stream-manager/src/metadata/mysql/streams.rs:533`, `stream-manager/flatbuffers/sm_raft.fbs:33`

The base stored S3 as 0 and Memory as 1. The new decoder treats a persisted MySQL S3 row or an existing numeric broker configuration of 0 as memory-only, allowing eviction without S3 upload. Existing Raft Memory fields explicitly encoded as 1 now decode as S3. Changing the FlatBuffers default cannot disambiguate explicit old values.

**Fix:** Keep the original IDs and append JournalS3 as 2. If renumbering is mandatory, version and migrate rows, configuration and persisted Raft records; test an upgrade with both classes.

## 04 · P1 · Editing applied V1 migrations blocks MySQL upgrades

**Source:** `stream-manager/migrations/V1__initial_schema.sql:10,69`, `broker-core/migrations/V1__broker_initial_schema.sql:19`

Both services run embedded Refinery migrations. Changing V1 produces a divergent checksum for an existing database. Even bypassing that check would not reapply V1, leaving the node table without the column required by the new registration and discovery SQL.

**Fix:** Restore the original V1 files, add a versioned migration for `node.journal_enabled`, and handle any intentional default and value changes separately. Test both fresh installation and migration from the base commit.

## 05 · P1 · A slow primary can bypass the recovery quorum rule

**Source:** `stream-manager/src/store/seal_resolution.rs:209–228, 338–374`

For RF ≥ 2, a recovered primary can have a journal tail that never reached a secondary. A prompt reply is authoritative only if all secondaries explicitly report `UnknownStream` when quorum is unavailable. If the first probe times out and a secondary is unreachable, the full-timeout retry unconditionally accepts the same recovered reply. Timing alone can determine whether the unreplicated tail is sealed.

**Fix:** Apply the same recovered-primary eligibility check to both responses. Test RF 2 with a delayed recovered primary and an unavailable secondary, then repeat with an explicit `UnknownStream`.

## 06 · P1 · Recovery silently skips extents when memory allocation fails

**Source:** `extent-node/src/store/journal_replay.rs:83–103, 119–157, 220–249`, `extent-node/src/stream/lifecycle_and_seal.rs:421–436`

Registration can return `ResourceExhausted`, for example after restarting with a smaller arena budget. Replay ignores the result, skips appends if there is no writer, and still includes that extent in the recovered summary. A surviving predecessor can then be reported as the recovered tail. The reclaim handler also unpins locally absent extents.

**Fix:** Treat a failed initialization or missing writer for a required extent as incomplete recovery. Preserve its pins and stop activation until the data is reconstructed or proven redundant by authoritative metadata.

## 07 · P1 · Planned evacuation can persist a primary that cannot serve JournalS3

**Source:** `stream-manager/src/store/seal_advance.rs:292–313, 445–478`, `stream-manager/src/allocator.rs:410–428`

When the only journal-enabled node drains, enough RAM-only nodes can remain to pass the planned peer-count check. The class-aware allocator fails, but the snapshot fallback invokes a selector that passes `false` for the journal requirement. The resulting primary cannot register: `extent-node/src/store/register.rs:268–275` rejects it after the placement transaction.

**Fix:** Require an eligible primary before fencing the old epoch and pass the storage class through every fallback. Exercise a mixed-capability cluster with the only journal-enabled node draining.

## 08 · P1 · A limited metadata response can release unflushed journal data

**Source:** `extent-node/src/store/journal_replay.rs:326, 342–360, 399–465`, `client/src/stream_client/admin.rs:145–153`

Reconciliation requests only the latest 10,000 extents. For an older epoch, the catch-all branch treats a missing ID as safe to unpin, even if the extent is merely outside that window. With a long S3 backlog, the ring can overwrite its only durable copy before upload.

**Fix:** Resolve every pinned ID with a complete or targeted lookup. Keep the pin when metadata is incomplete; release only after confirmed flush, deletion or authoritative truncation.

## 09 · P2 · Older recovered extents can pin the ring indefinitely

**Source:** `extent-node/src/store/journal_replay.rs:234–248, 342–357`, `extent-node/src/stream/lifecycle_and_seal.rs:67–80`

If the journal contains epochs E and E+1 and the manager still lists a nonempty immutable extent from E, the older-epoch branch keeps the local pin but never authorizes or schedules its upload. The normal retry sweep selects only authorized extents. If phase 2 already completed before the crash, no later notification need arrive to unblock the tail.

**Fix:** Reconcile each recovered epoch against the manager’s seal point and enqueue eligible uploads with their original epoch. Test restart between epoch advance and S3 completion.

## 10 · P2 · Recovery status leaks into later live epochs

**Source:** `extent-node/src/store/journal_replay.rs:231`, `extent-node/src/store/seal.rs:238, 288, 337`, `extent-node/src/stream/lifecycle_and_seal.rs:463–465`

Replay sets a stream-wide flag that is never cleared on registration. A live successor on the same node reports itself as recovered. At RF 2 with the secondary unavailable, the manager rejects the healthy primary’s normal committed offset and can fail the seal.

**Fix:** Record the replayed epoch and compare it with the requested seal epoch. Test late requests for E alongside ordinary seals for E+1 on the same stream object.

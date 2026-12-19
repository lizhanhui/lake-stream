# Eager JournalS3 initialization and safe ring reclamation

## Contract

Replace the lazy `InitExtent` policy in [the earlier reclaim plan](journal-proactive-reclaim.md). An externally published JournalS3 primary extent must have a durable, replayable initialization, even at zero length. No registration ACK, successor advertisement or successful data ACK may outrun this record. Neither process identity nor the absence of a record proves emptiness. Keep normal process fencing, SM epoch replacement, secondary quorum rules and the Memory/S3 paths unchanged.

## Implementation order

1. **Journal.** Track the first required batch per extent and keep a copy of each still-empty marker. Serialize cleaning with physical log order in the reactor, not with a racy EN observation of `bytes_written`. When pressure reaches the oldest batch, copy its empty initializers to the head using bounded reserved room. The old location remains required until the replacement is in the contiguous durable prefix. An append ordered before the copy disqualifies relocation; one ordered after it depends on the new marker. Never move past an earlier data record. A late completion must not resurrect an unpinned extent. Advance the physical overwrite boundary only through a durable tail checkpoint. Apply identical semantics to portable and io_uring paths.
2. **Creation and publication.** Reserve marker space before changing stream state. Primary registration enqueues one marker under the stream writer, then awaits durable completion outside the writer and store locks. Duplicate requests share the same ordering guarantee. Queue successor initialization after the predecessor seal and before any data in normal and deferred rollover; allow grouping. Publish through a durability barrier, including notification retries, without a synchronous disk wait on append. Reject or defer on space exhaustion and fence on I/O failure.
3. **Replay and retirement.** Treat equivalent copies as one initialization, never reset a writer with data, and reject inconsistent evidence. Rebuild idle extents with minimal arena footprint. Preserve predecessor producer checkpoints on empty recovery. Retire confirmed empty seals, superseded markers and deletions, not live idle markers. Count outstanding data separately from retained empty markers for drain checks.
4. **Simplify.** Remove lazy first-append tracking, owner-specific superblock and wire fields, and SM empty-state inference. Keep the truncated-file protection, transition history checks and ordinary incarnation liveness rules. No migration of old markerless extents: drain/upgrade on a clean test deployment. Missing evidence stays fail-closed.

## Acceptance

- Exercise registration before the first write, duplicate registration, rollover, deferred successors, idle marker relocation, replay before/after relocation durability, concurrent first append, data-bearing pins and small-ring backpressure.
- Exercise multiple outages before seal, post-recovery writes at the exact boundary, replaced journals and unrelated older data. A successful cold read alone does not establish writability.
- Run journal, node, manager and RPC tests, durability/repair integration suites, harness tests and P0 fault trials. Report actual backend coverage; portable fallback is not native io_uring evidence.
- Inspect formatting, lint and the final diff. Do not reset external journals or production metadata for this change.

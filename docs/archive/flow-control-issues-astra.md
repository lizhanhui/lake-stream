# Flow-control review and regression analysis: `940678e` (Astra)

**Repository:** `lake-stream` · **Branch:** `opt/flow-control-v2` · **Parent:** `9206c38` · **Review date:** 2026-12-22

The reviewed commit removed a mutex from healthy replication admission, removed per-frame accounting references, and coalesced pipelined sequenced appends. This report records the failures found in that revision, why ordinary tests missed them, and how to verify the corrections. The [replication flow-control guide](../plan/replication-flow-control.md) is the normative design. Line numbers below refer to `940678e`, not the corrected tree. Use `git show 940678e:<path>` to inspect that version.

## Findings and evidence

| ID | Severity | Trigger | Observed consequence | Evidence on `940678e` |
| --- | --- | --- | --- | --- |
| R1 | P0 | Coalesce an exact-limit unsequenced journal entry with a sequenced entry | RAM tail advances before deterministic size rejection | Reproduced; same test passed on `9206c38` |
| R2 | P1 | Concurrent reservation between a byte decrement and pressure refresh | Elapsed grace forgotten at 6 MiB | Reproduced with a scheduling barrier |
| R3 | P1 | Writer drains to 512 queued items with one additional permit held | Admission reopens at 513 occupied slots | Reproduced without timing dependency |
| R4 | P2 | Many distinct producers in one writer turn | Quadratic speculative lookup and unnecessary rollback-history copies | Complexity analysis; see local measurements below |
| R5 | P3 | Consult the former timer or gauge description during an incident | Incorrect expectation that scraping cannot refresh pressure | Source and guide comparison |

The existing `extent-node` suite passed all 261 tests on the reviewed revision. The three additional probes failed independently. R1 concerns rejected work becoming visible to the local writer; a successful client acknowledgement or permanent data loss was **not** demonstrated. R2 and R3 violate *soft* admission policy, not Tokio's hard channel capacity. R4 is workload dependent. R5 is documentation drift, not another storage failure.

## Invariants and terminology

- An append is one indivisible arena entry with a 16-byte header. A coalesced transport or journal record can contain several entries. A chunk boundary is legal **between** entries only. Coalescing must not change the validity of an individually admissible entry.
- The primary reserves downstream capacity and journal space before publishing local offsets. Producer sequence speculation is not committed state. Journal submission, journal durability, replication quorum and the client ACK are distinct events.
- The accounting unit is a physical `(secondary address, shard)`, not a stream. Different stream writers can race on that shard despite single-writer ownership of each stream.
- A reserved slot is already occupied, even if its payload is not visible to the receiver. A frame in the socket writer has returned its slot but still owns a byte charge. A permit is not an ACK.
- High means **bytes ≥ 8 MiB OR occupied slots ≥ 1,024**. Low means **bytes ≤ 4 MiB AND occupied slots ≤ 512**. All other states are mid-range. A continuous 10 ms high interval latches throttling; a shorter interval that falls to mid-range clears the timer. Once latched, mid-range is not sufficient to reopen.
- Hard capacity checks remain independent of the grace timer. Ordinary data must pass the soft latch as well. Control frames bypass only the soft latch. The idle-oversize exception is not a general waiver of channel capacity.

## R1 · P0 — JournalS3 publication before a deterministic size failure

### Where the behavior changed

| Source under `components/` | Original lines | Role |
| --- | ---: | --- |
| `extent-node/src/store/mod.rs` | 1622–1686 | Same-stream/epoch sequenced `Append` frames can now take the group path. |
| `extent-node/src/store/append/append_batch_inner.rs` | 389–396, 505–551 | Leader reserves per frame, publishes the deferred run, then builds journal records. |
| `extent-node/src/store/append/drain.rs` | 217–258, 718–723, 824–868 | Queued single appends can share the same kind of mixed turn. |
| `extent-node/src/store/mod.rs` | 575–720 | Raw-batch estimate, whole-record shortcut and chunk loop used different size assumptions. |
| `journal/src/format.rs` | 219–223, 247–262 | Serialized length includes a fixed record header and positional sequence metadata. |
| `journal/src/lib.rs` | 411–444, 493–516 | `reserve` checks the largest record before mutation; submission checks actual lengths again. |

Previously the sequenced frames in this reproduction went through individual append handling. Coalescing exposed an existing distinction between the cost of a single entry and the cost of a positional sequence vector spanning several entries. Neither input is malformed.

### Sizing calculation and failing execution

For a chunk with `n` entries, let `raw` be the sum of the payloads and all arena headers. The record length is `53 + raw + 14 × slots`. `slots` is zero if **all** sequences in that chunk are disabled, otherwise it is `n`. The positional vector cannot simply filter disabled entries: replay indexes it by entry number. The journal's outer batch header is separate from those 53 bytes.

1. Set up a JournalS3 RF=1 primary with a 128 KiB extent, 4 MiB ring and a 64 KiB journal buffer. The buffer's 32-byte outer header leaves a largest record of 65,504 bytes. RF=1 isolates local journaling from downstream pressure.
2. Construct A with `EntrySequence::NONE`, span 1 and a 65,435-byte payload. `53 + 16 + 65,435 = 65,504`. Construct B with producer 55, epoch 0, base sequence 0, span 1 and 16 payload bytes. `53 + 16 + 16 + 14 = 99`.
3. Submit A and B together for one stream/epoch. They fit the extent, but not one journal record. Both standalone reservations are legal. In the old code, `publish_deferred` makes both entries visible and sets the exclusive tail to 2.
4. The group contains an enabled sequence, so the old chunk loop charges A a slot even in a chunk containing only A. `65,504 + 14 = 65,518`. This fails before submission; the error path suppresses producer-state commit and forwarding but does not undo RAM publication.

Observed diagnostic from the isolated test on the reviewed code:

```text
tail Offset(2): single journal record (65518 bytes) exceeds max batch payload (65504 bytes)
```

This is not a Kafka maximum-batch configuration problem. Raising the limit merely moves the failing boundary. For any legal limit `L`, an unsequenced standalone record in `(L − 14, L]` can expose the bug when coalesced with an enabled entry. A genuinely oversized **sequenced** entry must still be rejected, not silently stripped of its metadata.

### Correction and proof obligation

`visit_journal_chunks` computes a candidate end position and sequence requirement for each additional entry. The first enabled sequence retroactively charges positional slots for earlier entries **only if the candidate fits**. On overflow, close the existing nonempty chunk unchanged and retry that entry at the start of the next chunk. A fresh chunk resets its sequence requirement. Its first entry therefore has exactly the size validated by standalone admission. Every successful iteration consumes at least one entry; no offset, byte or sequence index advances for a rejected candidate.

Raw `AppendBatch` passes the effective post-deduplication sequence slice to the same visitor for preflight and encoding. It sums actual encoded chunk lengths and tracks the largest chunk instead of inferring a chunk count from total bytes. Coalesced single appends still reserve per valid entry before mutation. Their individual size checks now suffice because the first candidate of a fresh chunk cannot gain metadata from a later entry. The arena's publication ordering is unchanged; no uncommitted arena slice is exposed to the journal. Actual reactor closure or disk failure is a separate failure class, not solved by a sizing fix.

### Regression coverage

`mixed_journal_chunks_preserve_standalone_limits_and_sequence_positions` runs the leader and queued paths, appending an additional unsequenced C after B. It verifies three ordered successful ACKs at offsets 0, 1 and 2 and a tail of 3. It checks that A's vector is empty while B/C retain `[seq, NONE]`. Moving the enabled sequence onto the exact-limit entry must produce `PayloadTooLarge` during preflight. The smaller failing A/B case was also compared with the parent commit to distinguish a regression from unsupported input.

## R2 · P1 — Byte refunds could erase elapsed grace

### Failure mechanism

In `components/extent-node/src/downstream/admission.rs:119–163`, both the writer refund and the combined frame/byte refund executed `fetch_sub` before locking `pressure`. Bit 63 of `packed_bytes` prevented new healthy reservations from using their fast path, but did **not** prevent a slow-path producer from observing the decremented charge first. The race is about the ordering of two different pieces of state, not atomicity of the integer subtraction. Stronger memory ordering on `fetch_sub` alone cannot protect `high_since`.

### Reproduction schedule

Hold 6 MiB in a valid ticket and put 2 MiB in the writer. The writer has already returned the socket batch's slots, so neither the high nor low frame threshold is involved. Backdate the grace timestamp by at least 10 ms. In the original implementation, insert a test-only barrier between `fetch_sub` and `pressure.lock()`.

| Order | Writer | Concurrent producer | Charge and state visible to other threads |
| ---: | --- | --- | --- |
| 1 | Holds the 2 MiB charge | — | 8 MiB; high since at least 10 ms ago |
| 2 | Executes `fetch_sub`, pauses | — | 6 MiB; old `high_since`, latch not yet evaluated |
| 3 | Waiting at barrier | Enters slow path, takes mutex | Observes mid-range for an unlatched shard |
| 4 | Still waiting | Clears timer and admits 64 bytes | 6 MiB + 64 B; new data accepted incorrectly |
| 5 | Acquires the mutex and replays the old occupancy | — | Original timestamp is gone; late observation cannot undo admission |

```text
admitted after expired 8 MiB grace with 6 MiB still charged
```

The counterexample needs only a valid preemption, not a weak-memory anomaly. There are two valid serial orders. Admission first must see an expired 8 MiB interval and refuse. Refund first must latch at 8 MiB, fall to 6 MiB, and refuse because 6 MiB is above recovery. Acceptance fits neither order.

### Correction, cost and tests

- `try_release_healthy` uses compare-and-exchange on the entire packed word. A producer setting bit 63 invalidates a previously loaded healthy value. Retry on a benign competing update; if the gate is set, leave the charge untouched and take the slow path. A frame-only drain does not perform a zero-value atomic write on a healthy shard.
- `release` takes `pressure`, reasserts the gate because a previous owner might have cleared it, and samples current slot occupancy. It observes both sides of the transition using **one** monotonic timestamp. It publishes the resulting charge and gate together before unlocking. The slow reservation path also re-reads slot usage after acquiring the lock.
- A healthy writer now pays for a CAS rather than an unconditional subtraction, once per write batch. No clock or pressure mutex is needed on that path. This is a synchronization trade-off; the producer microbenchmark below does not measure this change.
- `expired_grace_blocks_healthy_refund_until_pressure_is_observed` checks that the healthy operation cannot touch a gated charge. Dropping the ticket then leaves 6 MiB and must deny data. Dropping the remaining ticket must reopen admission. This deterministic invariant test requires neither production scheduling hooks nor wall-clock sleeps. Existing tests still cover pre-grace jitter, control traffic, hard limits and concurrent reconciliation.

## R3 · P1 — Writer ignored outstanding permits

### Two counts that must not be confused

| State of a frame | Counted in `Receiver::len()` | Occupies capacity | Charged bytes |
| --- | --- | --- | --- |
| Reserved, not published | No | Yes | Estimated charge after admission |
| Queued | Yes | Yes | Actual charge |
| Extracted for `writev` | No | No | Held until completion or cancellation |
| Refunded / written | No | No | No |

At `components/extent-node/src/downstream.rs:249–250`, admission used `max_capacity() - capacity()`. At lines 571–586 the writer instead observed `rx.len() + 1` before collection, `rx.len()` after collection, and `rx.len()` again after the socket write. A sender can hold permits while mutating its extent, preparing a journal submission, or reserving the remaining peers. No queue operation has to fail for this discrepancy to appear.

### Exact boundary trace

Start with a 4,096-slot channel, 1,023 tiny queued frames and one admitted, unpublished permit. Backdate grace by at least 10 ms. Bytes stay below the low mark throughout. On the original revision first force the latch via a denied reserve, isolating recovery from high-water detection. The permanent test is stricter: it also requires the first drain itself to latch pressure.

| Drain size | Queued | Reserved | Occupied | Required decision |
| ---: | ---: | ---: | ---: | --- |
| 0 | 1,023 | 1 | 1,024 | High; grace has elapsed |
| 256 | 767 | 1 | 768 | Latch on pre-drain high, remain closed |
| 255 | 512 | 1 | 513 | Mid-range, still closed |
| 1 | 511 | 1 | 512 | Low, allow data again |

```text
reopened despite 513 occupied slots
```

### Correction, trade-offs and coverage

`DownstreamReceiver::occupied_frames()` uses the receiver's own capacity counters. This avoids an extra strong sender, which would keep an otherwise disconnected channel alive. `WriteBatchGuard::collect` adds back the first already-received slot to estimate the pre-drain count, accumulates actual bytes, and observes the post-drain count. It borrows the receiver through the socket write. Normal completion, early exit and task cancellation all refund once through `Drop`; on the slow path they read current capacity rather than a count saved before an `await`. No `Arc` was added back to `QueuedFrame`.

`writer_counts_unpublished_permits_through_recovery` holds a real permit and calls the production collection helper. It checks both the latch during the write and the next reservation after completion. The earlier `writer_batch_release_observes_both_pressure_boundaries` test used sender-side capacity in its simulation; that test now also calls the production collector. Cancellation and early-exit tests distinguish slot reuse from the lifetime of the byte charge.

**Limit of the guarantee:** slot counters are Tokio snapshots. A receiver dequeue and an unrelated sender's reservation cannot be made one atomic operation by reading `capacity()`. The correction addresses the systematic omission of all unused permits, not an exact history of every intermediate slot count. Hard channel limits remain enforced by Tokio.

## R4 · P2 — Producer overlay growth and rollback-history copies

### Why coalescing can be expensive

A stream writer validates each frame against the most recent accepted speculative state for its producer, falling back to the committed table if that producer has not appeared in the turn. A duplicate or rejected entry must not advance state. The primary updates the committed table only after successful journal submission, where required. This allows `seq=0, retry=0, seq=3, seq=6` (span 3) to emit three entries while preserving four response identities.

The original overlay at `components/common/src/producer_state.rs:29–143` searched a small vector once in `check_entry` and again in `record_speculative`. With `n` distinct producers, all accepted once, those scans make `2 × (0 + … + n − 1) = n × (n − 1)` failed key comparisons before insertion. The FIFO response merge is linear but does not bound those lookups.

| Distinct producers, one accepted entry each | Combined scan comparisons |
| ---: | ---: |
| 1 | 0 |
| 4 | 12 |
| 16 | 240 |
| 64 | 4,032 |
| 1,024 | 1,047,552 |

A separate cost arises on a committed producer hit. The table retains a five-batch deduplication window and up to 64 prior epoch windows for failover rollback. `check_against_entry` consults only the current epoch, its recent batches and expiry timestamp. Copying old epochs into disposable state does not improve validation. The committed table, not a speculative turn, owns rollback across uncommitted epoch changes.

### Design and threshold choice

Keep four `ProducerStateEntry` values inline in a `SmallVec`. Key scans use `entry.producer_id` directly; a separate duplicate key is unnecessary. Inline capacity and indexing crossover are different decisions: entries 5–32 may spill to the heap but still use contiguous scans. On insertion of producer 33, build one `HashMap<i64, usize>` covering existing entries and add the new key. Entries are append-only for a turn, so their indices survive vector reallocation. Future checks use expected constant-time indexing; the bounded prefix and one-time rebuild make ordinary aggregate lookup cost linear in the number of requests, not a worst-case guarantee about hashing.

Only active deduplication batches are copied on the first speculative update to a known producer. An epoch bump or expiry resets that active window. A stale epoch remains rejected; a duplicate returns the original offset; the persistent table retains its previous epochs independently. No map is allocated for the common one-producer case. No wire format, snapshot format or producer retention limit changed.

### Local release-mode microbenchmark

The test used the actual `common` crate in a temporary checkout, an unchanged harness for all variants, and `cargo run --release --offline --locked -p common --example overlay_measure`. The harness was a local probe, not a shipped example. The following parameters are sufficient to reconstruct it:

1. For each producer count `P ∈ {1, 4, 16, 64, 1024}`, start with an empty `ProducerStateTable`. For every turn create a fresh overlay. Do not publish it to the table.
2. For `i = 0..1023`, set `producer_id = i % P`, epoch 0, base sequence `floor(i / P)`, span 1, base offset `i`, timestamp and current time 1, expiry disabled. Call `check_entry`, require `AcceptNew` or `AcceptNext`, then call `record_speculative`. Apply `black_box` to inputs, outcomes and the overlay to prevent dead-code elimination.
3. Measure full turns, including construction and destruction, with a monotonic clock. Each sample comprises 256 turns except at 1,024 producers, where it comprises 64 turns. Divide elapsed nanoseconds by entries processed. Report median of nine samples per configuration. Lower is better.

| Producers per turn | Original vector (ns/entry) | Index after 4 | Index after 32 (selected) |
| ---: | ---: | ---: | ---: |
| 1 | 24.66 | 23.99 | 23.95 |
| 4 | 24.85 | 24.95 | 24.62 |
| 16 | 26.69 | 34.86 | 26.19 |
| 64 | 39.52 | 36.26 | 34.25 |
| 1,024 | 418.38 | 106.72 | 94.94 |

The 1,024-producer case improved by about **4.4×** in this probe. Promoting after four made the 16-producer case materially slower, hence the later crossover. A separate initial baseline measured 422.64 ns/entry at 1,024 and 25.62 at one; the first threshold-32 run measured 95.77 and 24.37 respectively. Treat the small single-producer differences as noise. This is not a distributed Kafka throughput result. There is no network, journal, contention, committed-history population or secondary apply in the timed loop. In particular it does not quantify the avoided history clones or the new refund CAS cost.

`overlay_promotes_without_losing_sequences_or_mutating_rollback_history` populates prior committed epochs, inserts 1,024 producers, revisits them in reverse order, checks original duplicate offsets and contiguous successors, bumps an epoch and exercises expiration. It verifies the committed table is unchanged, including rollback history. These checks cover semantics that the empty-table microbenchmark cannot establish.

## R5 · P3 — Correct the operator's model of pressure

### Discrepancy and operational consequence

The guide at `940678e` still named `Usage::refresh()` and `Usage::release()` in §4.2, described a stored, passive gauge in §8, and used the old writer release mechanism in §5.2. The code at `downstream.rs:369–388` and `downstream/admission.rs:94–114` already allowed observing a tracked shard to refresh its clock. An operator could otherwise attribute a newly visible latch to new traffic when the only new event was a scrape.

| Situation | What the metrics mean |
| --- | --- |
| Stalled shard, high for 10 ms, no new appends | A snapshot can latch the existing high interval. No independent timer task is required. |
| Brief hard-cap burst or channel closure | `en_downstream_denials_total` may rise with `en_downstream_throttled_shards` still zero. A slot reservation may fail before pressure evaluation. |
| Many reserved but unpublished tickets | `en_downstream_max_shard_frames` can exceed the count of readable messages. Do not use queue length as the recovery predicate. |
| Writer waiting for the socket | Frame count can fall while `en_downstream_max_shard_bytes` stays high. Bytes are still owned by the writer. |
| Throttled at 6 MiB with no queued messages | This can be expected hysteresis after a sustained high interval. Check the byte low mark before diagnosing a stuck latch. |

The corrected guide describes the event-driven clock, distinguishes charged versus queued work, records the journal and overlay invariants, and links this report. `stats_refreshes_throttled_gauge_on_stalled_shard` captures the stalled-shard case. Scraping is not required to enforce admission. A metrics sample cannot reconstruct a full transition history or prove a global snapshot across shards.

## Verification and maintenance checklist

Run from the repository root with the locked Rust dependencies, `flatc` on `PATH` or `FLATC` set, and a Linux environment supporting the journal's I/O requirements. The following are independent checks; the narrower commands are useful for isolating failures.

```bash
cargo test --locked -p extent-node --lib mixed_journal_chunks
cargo test --locked -p extent-node --lib downstream
cargo test --locked -p common --lib overlay_promotes
cargo test --locked -p common -p extent-node -p journal --lib
cargo clippy --locked -p common -p extent-node -p journal --lib --tests -- -D warnings
cargo test --locked --test kafka
cargo fmt --all -- --check
git diff --check
```

### Results on the corrected working tree

| Check | Result |
| --- | --- |
| `common`, `extent-node`, `journal` library tests | 21 + 264 + 15 = 300 passed, including the four new tests |
| `protocol-kafka`, `rpc`, `broker-core`, `client` library tests | 108 passed; 408 library tests in total |
| TCP replication integration | 8 passed across RF=1/2/3 and shared channels, without MySQL |
| Strict Clippy for the three directly affected crates, workspace formatting, diff whitespace | Passed |
| Kafka integration | 2 passed; 11 failed during MySQL setup at `tests/support/mod.rs:23` (`AddrNotAvailable`, OS error 99). The affected cases did not reach their protocol assertions. |

The Kafka suite requires a reachable, disposable MySQL test database: the setup code cleans test data. Do not point it at a production instance. Rerun the suite in that environment before claiming end-to-end Kafka validation. Run the additional library and loopback checks with `cargo test --locked -p protocol-kafka -p rpc -p broker-core -p client --lib` and `cargo test --locked --test replication`.

### Change boundaries and remaining risks

- No new broker protocol, Kafka error mapping, journal format, RPC schema, pressure threshold, quota or configuration knob. The patch changes how work is sized and accounted for, not how Kafka `RecordBatch` boundaries are defined.
- Do not compensate for R1 by inflating the buffer, rejecting all mixed turns or dropping positional placeholders. Test exact limits and both orderings of sequenced and unsequenced entries when modifying chunking.
- Do not compensate for R2 by changing `Acquire`/`Release` to `SeqCst` without changing the critical section. Review every byte decrement against the gate. A refund must not publish a lower charge while the corresponding old high interval remains unobserved.
- Do not substitute `len()` for occupied capacity when changing writer batching. Check early exit, cancellation, partial fan-out failure and held permits. Byte charges must reconcile to zero once tickets, queued items and writers have all released their work.
- For performance acceptance, compare identical release builds on the same hosts. Use RF=1 as a no-forward control, RF=3 with many streams per shard for contention, single and many producer IDs for coalescing, and an intentionally stalled secondary for grace and recovery. Track throughput, tail latency, denials, throttled shards, downstream drops, replay continuity and epoch seals. The local probes are not substitutes for this distributed exercise.

---

## Follow-up review of `5a48fb4` (parent `220a574`)

The review reran 409 library tests and 8 TCP replication tests successfully. Two additional writer interleavings failed. The references below are to `5a48fb4`; the earlier R1–R5 analysis describes its own review baseline.

### R6 · P1 — A writer can expose a lower frame count before expired grace is observed

**Locations:** `components/extent-node/src/downstream.rs:185–204,559–573` and `components/extent-node/src/downstream/admission.rs:35–45,96–107,273–285`.

`5a48fb4` moved slow-path ticket rollback under the pressure mutex. It did not order socket-writer slot returns with admission or metrics. Tokio returns a slot as soon as `recv_raw()` succeeds. The writer only reports the transition after `WriteBatchGuard::collect` has drained up to 256 items. Reconstructing the previous count with `occupied_frames() + 1` cannot recover a timestamp already erased by an observer.

**Reproduction:** Put 1,024 small frames into a 4,096-slot shard. Backdate `high_since` by at least 10 ms without first sampling the latch. Bytes remain below 4 MiB. Await one successful receive, pause before collection and exercise each schedule independently:

| Observer | Execution on the reviewed revision | Violation |
| --- | --- | --- |
| Producer | Tokio reports 1,023. A new one-slot reservation sees 1,024 including its own slot, subtracts one, observes mid-range and clears the old timer. | Data is accepted, starting a fresh grace interval. |
| Metrics | `snapshot()` sees 1,023, clears the timer and drops the slow-path bit. Complete a 256-frame collection, counting the first receive. | Data is accepted at 768 slots instead of waiting for 512. |

A producer ordered before the drain must see expired high pressure; one ordered after the drain must see a latched shard above recovery. Neither order permits admission. This is a soft-throttling violation, not evidence of a hard-cap overrun or lost data. Merely moving the observation earlier after `recv`, changing atomic memory ordering, or locking around the post-drain sample still leaves a gap. Do not hold a blocking lock across an asynchronous receive or socket write.

### R7 · P2 — The sequential ticket test did not distinguish the race fix

**Location:** `components/extent-node/src/downstream/admission.rs:444–477` at `5a48fb4`.

`expired_frame_grace_latches_on_unused_ticket_drop` checks the latch only after `drop(unused)` returns. The exact test also passed on `220a574`, where returning a permit before acquiring `pressure` allowed a competing observer to erase expired grace. Keep the sequential test for recovery boundaries, but exercise an observer at the rollback boundary as well. The regression must distinguish pre-fix behavior without relying on a lucky scheduler delay. Include both writer schedules, a short burst below 10 ms, and recovery at exactly 512 occupied slots.

### Why the race exists even when the channel and counters are correct

The writer is the only consumer of a physical shard, but it is not the only observer. Stream owners and metrics collection can run on separate cores. A successful `recv` releases capacity synchronously inside Tokio. The first instruction after that receive is already too late to prevent a simultaneous observation; no `.await` between the receive and the accounting call is needed to reproduce the bug. Synchronous `try_recv` inside collection has the same property. Neither a single-writer stream guard nor an atomic byte counter orders the channel's slot release with these reads.

At the review baseline, `high_since` could be present without `throttled` being set. That is intentional: enforcement is event-driven, not a periodic task. At exactly `t0 + 10 ms` there may have been no observation since the crossing at `t0`. The next observer must decide whether the **preceding** high interval expired before using the **current** sample to determine recovery. The broken branch instead checked for a high sample first. A mid-range sample with an unlatched timer took the short-burst reset branch, regardless of the age of the interval.

#### Timeline A: reservation wins the mutex after the first dequeue

| Order | Writer | Producer | Observable state at `5a48fb4` |
| ---: | --- | --- | --- |
| 1 | Has not dequeued yet | No new data requests | 1,024 × 64 B = 65,536 B; only the frame threshold is high. `high_since = t0`; `throttled = false`. |
| 2 | Takes the first item; preempted before collection | — | 1,023 slots occupied. The socket writer still owns the first item's byte charge. |
| 3 | Paused | `try_reserve_many(1)` succeeds | 1,024 including the producer's tentative slot. No new byte charge yet. |
| 4 | Paused | Computes the pre-request count as `1,024 − 1` | At least 10 ms have elapsed. Old code sees 1,023, cancels `high_since` and accepts data. |
| 5 | Collects remaining items | Starts a fresh high interval | Recovering an older count cannot reconstruct `t0` or undo the acceptance. |

The failed probe reported `accepted data while first dequeue was between receive and collection; throttled=false`. Admission first would have observed an expired high interval. Drain first would have latched pressure and remained above the frame low mark. There is no correct ordering that admits the producer in this trace.

#### Timeline B: a metrics observation wins instead

Start again from the same fixture. After one dequeue, take a snapshot rather than reserving a slot. The original `snapshot` refreshed pressure at 1,023 and cleared `SLOW_PATH_BIT`. `WriteBatchGuard::collect` then completed a total of 256 receives (first item plus 255 more). Its healthy frame-only release returned without looking at the clock. The shard ended at 768 slots with no remembered pressure, so the next data reservation succeeded. The failed probe reported `scrape erased an expired grace before drain to 768 frames`.

A scrape must be allowed to advance the pressure clock on an otherwise stalled shard. Making metrics passive would only hide the second schedule; the producer schedule would still be incorrect. The same invariant applies to controls that bypass soft throttling but still observe pressure and consume hard capacity.

### Resolution: account for the preceding interval at the first observer

The earlier review proposed ordering pressure-sensitive slot transitions without a lock across `await`. The implementation uses the existing `high_since` as the logical record of a pending high interval rather than introducing a second frame counter. The distinction is important: **the sample describes where the shard is now; the timestamp describes the interval that just elapsed.** The correction belongs in `PressureState::observe`, not in each caller that might happen to see a lower capacity count first.

The following rules supersede the pre/post sampling description of R2 and the reconstructed count described in R3 above. Those sections remain as historical context.

| Current sample | Prior state | Action | Reason |
| --- | --- | --- | --- |
| Low: bytes ≤ 4 MiB **and** slots ≤ 512 | Any | Clear latch and timestamp | Even a newly expired interval would recover immediately at this sample. No intermediate latch is externally observable. |
| High or mid | Already throttled | Keep latch | Recovery requires both low marks, not merely crossing below one high mark. |
| High or mid | Tracking for ≥ 10 ms | Latch | A first mid-range observation after the deadline cannot retroactively cancel elapsed grace. |
| High | Open or tracking for < 10 ms | Start or retain original timestamp | Switching from high bytes to high slots does not restart the interval. |
| Mid | Open or tracking for < 10 ms | Clear timestamp | Short observed bursts do not accumulate. A later high crossing starts a new interval. |

**Concrete boundary examples.** For 1,024 → 1,023 slots and low bytes, a mid-range observation at 9,999,999 ns clears grace; at 10,000,000 ns or 10,000,001 ns it latches. Once latched, a sample at 513 stays closed; 512 reopens only if bytes are also ≤ 4 MiB. A first sample directly at low can reset immediately. An elapsed 8 MiB → 6 MiB transition with low frames follows the same rule. This is one OR condition for starting pressure and one AND condition for ending throttling, not independent clocks for bytes and slots.

#### Ownership and synchronization after the fix

| Path | State consulted or changed | What must remain true |
| --- | --- | --- |
| `DownstreamSender::reserve` | Reserves hard slots from Tokio, then evaluates the previous count excluding the candidate's own slots before making a soft decision. | If the first post-dequeue observer is a producer, the expired interval latches before its new charge can be accepted. A rejection drops the temporary permits. |
| `ShardAccounting::snapshot` | Refreshes a gated interval under the shard pressure mutex. | A metrics reader may latch expired grace, but cannot reset an expired mid-range interval. Sampling is not required for enforcement. |
| `WriteBatchGuard::collect` / `DownstreamReceiver::observe_drain` | Uses current capacity once during a pressure-sensitive drain, not a reconstructed `before = occupied + 1`. | No old frame count is replayed after another observer has already settled the interval. A collected batch still owns its byte charge. |
| `ShardAccounting::release_locked` | Reasserts the gate, computes the post-refund byte balance, samples the current slot count and evaluates one transition under the mutex. | Releasing bytes cannot expose a lower packed charge before the latch is settled. The updated gate and byte balance are stored together. |
| `Ticket::drop` | For tracked pressure, returns unused permits inside `release_locked`; healthy refunds retain the lock-free path. | The ticket regression checks the actual instant of permit return. The sequential test still covers the final latch and reopening. |
| Writer completion, cancellation, receiver teardown | The guard refunds bytes once. Unread queued items are drained and refunded together. | No duplicate slot refund, new per-frame accounting `Arc`, network wait under a mutex, or change in quorum semantics. |

The healthy frame-only drain still exits through `try_release_healthy(0)` without a clock read, pressure mutex or atomic write. Healthy byte refunds still use compare-and-exchange against the entire gated word. The new decision uses existing state, removes the extra pre-collection capacity sample, and adds no per-item accounting operation. These are structural observations, **not** a throughput benchmark.

#### Why this approach rather than another frame counter?

- **Keep Tokio as the slot authority.** A parallel logical counter would need matching increments, partial fan-out rollback, control handling, dequeue debits and cancellation cleanup. Divergence is particularly costly at 1,024 → 1,023 and 513 → 512. Retaining the interval timestamp is enough to make the first observer responsible for the missed transition in both reproduced schedules.
- **Do not lock around the receive future.** The writer can be parked indefinitely waiting for traffic. Holding a blocking mutex while waiting would obstruct producers, metrics and possibly the very work needed to wake the writer. Locking only after `recv` does not prevent the observed gap.
- **Do not reconstruct history from a later capacity sample.** A count plus one assumes that only the first receive changed capacity. Producers can reserve or return several permits during collection. Replaying an older high sample after a different observer has settled that interval is not a reliable substitute for the shared timestamp.
- **Do not await an extra timer or change thresholds.** The change is local to the existing event-driven policy. It does not modify the 10 ms grace, 8/4 MiB byte thresholds, 1,024/512 frame thresholds, 4,096 default hard slots, 32 MiB normal budget, 256-frame writer limit or ACK requirements.

**Observation-time limitation.** The timestamp records the first observed high sample, not every internal transition in Tokio. If physical occupancy falls just before the deadline but no pressure observer runs until after it, the first mid-range observation is treated conservatively as expired. A mid-range observation *before* the deadline cancels the interval immediately. A low sample always reopens the shard. This policy cannot reconstruct a transient excursion that no observer saw. If a future requirement calls for exact wall-clock accounting of every dequeue, revisit the channel/pressure synchronization design rather than inferring it from sampled capacity.

### R7 resolution: observe the real permit return, not just the final count

`ticket_returns_permit_under_pressure_lock` isolates an internal synchronization guarantee from the R6 state-machine behavior. It uses an actual Tokio bounded channel, no production callback and no sleeps:

1. Create a 1,024-slot test channel. Reserve 1,023 slots in a held ticket and one more in the ticket to be dropped. Backdate the tracked high interval. The small channel is intentional: the next Tokio waiter must park.
2. Poll a separate, test-only `Sender::reserve()` future once with a custom `Waker`. Require `Pending`; this establishes a real permit waiter before the ticket is dropped. Production admission continues to use nonblocking `try_reserve_many`.
3. Drop the one-slot ticket. With the locked Tokio version, handing a slot to the queued waiter invokes its wake callback synchronously. The callback performs a nonblocking `try_lock` on the same shard's pressure mutex. It must **not** be able to acquire it. Never take a blocking lock or call admission recursively from this callback.
4. Cancel the waiter to return the temporary slot, check occupancy 1,023 and the throttle latch, then release the large held ticket and check zero occupied frames and zero charged bytes.

The wake probe checks the critical section directly. It is not a simulated successful producer reservation: Tokio can transfer the returning permit straight to a pending waiter. Its value is detecting rollback **outside** the mutex even if the common elapsed-interval rule would mask the old acceptance symptom. The separate R6 tests check user-visible decisions. If a Tokio upgrade defers notifications, first confirm that the hook still runs at permit return; replace the observation mechanism rather than adding a sleep. Retain `expired_frame_grace_latches_on_unused_ticket_drop` for the independent end-state and recovery checks.

### Verification matrix and reproduction procedure

The following four new tests live in `components/extent-node/src/downstream/admission.rs`. The same test block was inserted into isolated `git archive` copies of each historical revision, without transplanting production code. The ticket lock probe uses Tokio 1.54.2 from `Cargo.lock`. The historical failures below are expected negative controls, not failures on the corrected tree.

| Test | `220a574` | `5a48fb4` | Corrected tree | Distinguishing assertion |
| --- | --- | --- | --- | --- |
| `first_mid_range_observation_settles_previous_frame_interval` | FAIL | FAIL | PASS | A mid-range observation latches at the deadline but not one nanosecond earlier. The latch persists at 513 and clears at 512. |
| `first_dequeue_cannot_let_producer_restart_expired_grace` | FAIL | FAIL | PASS | The producer receives `Full` between the first receive and collection, even though the hard queue has room. |
| `first_dequeue_cannot_let_snapshot_erase_expired_grace` | FAIL | FAIL | PASS | The first snapshot reports a latch; the next data reservation at 768 fails. |
| `ticket_returns_permit_under_pressure_lock` | FAIL | PASS | PASS | The waker cannot acquire the pressure mutex during a tracked permit return. |

Both writer tests call `first_dequeue_with_observer` with different observers. This deliberately executes the operations in a legal interleaving instead of trying to induce an OS preemption. It uses the actual asynchronous `recv_raw`, actual admission or snapshot code, and `WriteBatchGuard::collect` with the production 256-frame limit. It also verifies that all 65,536 bytes remain charged during the first write, admission stays closed at 768, reopens at 512, and receiver cleanup brings charged bytes to zero. The synthetic clock test uses explicit `Instant` values; the integration-style shard tests backdate the start rather than sleeping.

To repeat the comparison, save the test block from the first new `#[test]` before `first_mid_range_observation_settles_previous_frame_interval` through the closing brace of `ticket_returns_permit_under_pressure_lock`, including the shared async helper. In each temporary historical tree insert it into the existing `mod tests`, immediately before `jitter_resets_timer_and_recovery_requires_both_low_marks`. Leave the original module imports and all production code untouched. The older `expired_frame_grace_latches_on_unused_ticket_drop` test is not one of these four. Specify the matching FlatBuffers compiler and use the normal Linux build environment from the verification section above.

```bash
cargo test --locked -p extent-node --lib -- first_dequeue_cannot first_mid_range_observation ticket_returns_permit_under_pressure_lock
cargo test --locked -p extent-node --lib downstream
cargo test --locked -p common -p rpc -p client -p broker-core -p protocol-kafka -p extent-node -p journal --lib
cargo test --locked --test replication
cargo clippy --locked -p extent-node --lib --tests -- -D warnings
cargo fmt --all -- --check
git diff --check
```

**Follow-up results:** 21 downstream-filtered tests passed, included in the 269 `extent-node` library tests. The seven library suites passed **413 tests** in total, up from 409 on `5a48fb4`. All **8** loopback TCP replication tests passed. Strict `extent-node` Clippy, workspace formatting and whitespace checks passed. The MySQL-dependent Kafka suite and distributed throughput benchmarks were not rerun as part of R6/R7. Their earlier limitations still apply; the shard tests do not measure cluster throughput, remote durability or every possible interleaving.

**Future review checklist:** When changing channel internals, verify that (1) permits awaiting publication still count toward occupancy, (2) a data request cannot restart expired grace at mid-range, (3) a scrape cannot weaken the admission decision, (4) a short observed exit still resets grace, (5) bytes remain charged across socket I/O and cancellation, and (6) no blocking lock spans a receive or write future. If the timer policy changes, update [the canonical state machine](../plan/replication-flow-control.md#4-per-shard-pressure-state-machine) and these negative controls together.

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

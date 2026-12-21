# Replication flow control for hot partitions

## Overview

**Status: proposed, not implemented.** Source baseline: `develop` at `b7f38cc`. Incident figures are from the reported Kafka matrix, not a new benchmark. Configuration names, thresholds, types and release targets marked proposed are design choices to validate, not existing operator knobs.

**Decision proposed:** reserve bounded downstream capacity **before** accepting new append data. If a healthy replica falls briefly behind, let it drain without creating a gap. If a replica genuinely stops progressing, isolate that replication path through an explicit, epoch-scoped recovery decision while preserving the original write quorum. Do not equate admission, socket writes, replica watermarks, or client acknowledgements.

**Independent correctness requirement:** an epoch transition must preserve the idempotent producer state of the resolved log prefix. Reducing the number of transitions is not proof that this invariant holds. Reproduce and test it separately, including when there is no queue pressure.

Related designs: [pipeline](pipeline.md), [Memory arena optimization](memory-optimization-strategy.md), [Memory retention](memory-retention.md), [Kafka idempotent producer](kafka-idempotent-producer.md), [epoch state machine](explicit-epoch-state-machine.md), [force seal and repair](stream-force-seal-repair.md), [JournalS3](storage-class-journal-s3.md), [Kafka broker](unified-broker-kafka.md).

## 1. Motivation and problem statement

### 1.1 Campaign evidence

| Memory workload | Produce records/s | Final produce errors | Forward drops | Epoch behavior |
| --- | ---: | ---: | --- | --- |
| `memory-rf1-t1-p1` | 426,899 | 0 | None reported | No epoch seals |
| `memory-rf2-t1-p1` | 361,756 | 0 | None reported | No epoch seals |
| `memory-rf3-t1-p1`, first run | 257,121 | 225 | Yes | Many seals |
| `memory-rf3-t1-p1`, rerun | 262,041 | 435 | Yes | Reached epoch 27 in 300 s |
| `memory-rf3-t1-p5` | Not supplied | 60 | Not quantified | Mostly code 45 failures |

On the RF=3 rerun the first `downstream channel full for stream=1, dropping forward frame` appeared within seven seconds. One log reported `7099 similar drops suppressed`. The first observed sequence gap at 20:16:44 followed the first observed drop by about four seconds. The broker counted 547 `OUT_OF_ORDER_SEQUENCE_NUMBER` (45) and 29 `INVALID_PRODUCER_EPOCH` (47) responses. The producer reported 435 final delivery failures. These are **different counting units**: per-target enqueue failures, protocol responses, batches, retries and final record deliveries are not interchangeable. Epoch number 27 is not evidence of exactly 27 seal operations.

The consumer reported zero errors and zero stalls. Skips were also seen at lower RF. Keep Memory expiration and replication continuity as separate measurements. A consumer reset within the retention contract is not evidence of a failed produce, and a healthy consumer does not establish that all acknowledged data survived failover.

### 1.2 What is established and what is not

| Claim | Confidence | Decisive check |
| --- | --- | --- |
| A bounded primary forwarding queue saturated. | Supported by logs and the `Full` branch. | Count frame and byte denials separately for each peer/shard. |
| A missing frame can destroy a secondary's contiguous prefix. | Supported by forwarding and secondary validation paths. | Record the first rejected frame range and the secondary's next expected offset. |
| One slow secondary is masked by a faster quorum member. | Plausible; RF=3 permits this, but both peers could be overloaded. | Compare both watermark slopes, both queue traces and the committed frontier. |
| Queue loss caused every epoch change. | Not established. | Record initiator, reason, old/new epoch, replica set and committed end for every transition. |
| Epoch recovery installed incorrect producer state. | Not established by codes 45/47 alone. | Compare the resolved prefix, installed snapshot and first rejected producer request. |
| The network is the bottleneck. | Unknown. | Separate socket backpressure, write scheduling, secondary CPU, append/CRC work and delayed watermark delivery. |

Do not wait for a perfect diagnosis to remove the known unsafe overload response. Do not label every producer failure a snapshot bug either.

### 1.3 Load and time to saturation

Assume 1 KiB of payload per record and ignore compression, headers, retries, checksums and ACKs. At 262,041 records/s the primary receives about 255.9 MiB/s; it forwards about 255.9 MiB/s **to each** of two peers, or 511.8 MiB/s outbound. The RF=2 case forwards about 353.3 MiB/s to one peer. These are payload estimates, not measured NIC rates. A Kafka record, an arena entry, a network frame and a `writev` batch are different units.

For one shard with ingress `a` and service rate `d`, a constant-rate estimate is `time_to_full = free_bytes / (a - d)` for `a > d`. Compute the equivalent in frames and take the earlier boundary. Use **remaining** headroom, not the configured maximum, when a stall starts with a non-empty queue. The estimate ignores kernel buffering, burst arrivals and competition from other streams.

| Ingress | Drain | Byte backlog growth | Time to fill an empty 32 MiB budget |
| ---: | ---: | ---: | ---: |
| 256 MiB/s | 255 MiB/s | 1 MiB/s | 32 s |
| 256 MiB/s | 251 MiB/s | 5 MiB/s | 6.4 s |
| 256 MiB/s | 240 MiB/s | 16 MiB/s | 2 s |
| 256 MiB/s | 224 MiB/s | 32 MiB/s | 1 s |
| 256 MiB/s | 0 | 256 MiB/s | 125 ms |

With 4,096 frame slots the crossover is 8 KiB per queued frame. At one 1 KiB frame per record the frame cap represents only 4 MiB, or 15.6 ms at zero drain. With 64 KiB batches, 512 frames use up the byte cap. Measure the actual size distribution before changing either bound. Seven seconds to first drop is compatible with a small persistent deficit **or** one short scheduler or network pause.

### 1.4 Why the existing Memory optimization is insufficient

Arena admission limits retained capacity and standby allocation. Downstream admission limits work awaiting delivery to a peer. A single partition can leave almost the entire EN arena budget unused and exhaust its dedicated downstream shard. Conversely, queued `Bytes` slices may keep evicted arena storage pinned. A larger queue can delay the first failure while increasing memory retention, tail latency and recovery cost. Keep separate budgets and observe both.

## 2. Current implementation and failure boundaries

### 2.1 Quorum is not flow control

For an ordinary majority write with a local primary, the required secondary acknowledgements equal `floor(RF / 2)`. Use `required_secondary_acks()` and the existing `AckQueue` rules in code, not a second quorum implementation. Journal durability, fencing and any storage-specific barriers remain additional conditions.

| RF | Secondary targets | Secondary ACKs needed | Implication |
| ---: | ---: | ---: | --- |
| 1 | 0 | 0 | No downstream admission work. |
| 2 | 1 | 1 | A slow peer slows completion; outstanding client requests can still overflow a queue. |
| 3 | 2 | 1 | One healthy peer can sustain quorum while the other falls behind. |
| 5 | 4 | 2 | Two peers outside the fastest quorum can accumulate independent lag. |

```text
                  local append + existing durability gates
Producer ──► primary ──► shard A ──► secondary A ──► watermark A ──┐
                │                                                 ├─► AckQueue ─► client
                └──────► shard B ──► secondary B ──► watermark B ──┘
                          ▲
                  Can fill even when A keeps advancing the RF=3 quorum.
```

A client success proves the configured commit conditions, not that every target has received all preceding frames. Raising the ACK requirement to all secondaries would change availability and still would not bound pre-ACK bursts.

### 2.2 Source map (paths relative to `components/`)

| Location | Current behavior to preserve or change |
| --- | --- |
| `extent-node/src/downstream.rs` | `DownstreamPool` maps `(address, stream_id % conns_per_peer)` to a FIFO writer. `DownstreamSender::try_send` checks byte capacity and bounded channel space separately. Both limit failures become `Full`. `Closed` is distinct. |
| `extent-node/src/stream/io.rs` | `send_frame_to_all` attempts each target independently. A later target can fail after an earlier target accepted the same frame. `log_downstream_full` throttles logs per stream, not per peer. Init and data are separate enqueue attempts. |
| `extent-node/src/extent.rs` | `take_init_forward()` consumes first-forward state. A failed reservation must not consume this one-shot flag. |
| `extent-node/src/store/forward.rs` | Validates incoming sequence, extent and epoch. A gap or integrity failure can quarantine a stream on the affected secondary. Do not weaken these checks. |
| `extent-node/src/ack_queue.rs` and `lib.rs` | Cumulative watermarks, pending ACKs, stall detection, urgent heal events, deduplication and backoff. The current minority detector excludes configurations with no redundant secondary; advancing lag can reset its timer. |
| `stream-manager/src/store/heal_replica.rs` | Validates current epoch, requesting primary, replica identity, liveness and available replacements. Can reallocate, bump an epoch with a reachable quarantined peer, or skip a repair. |
| `stream-manager/src/store/seal_resolution.rs`, `seal_advance.rs` | Select the resolved prefix and producer-state update; propagate that result into the next registration. |
| `common/src/producer_state.rs` and `protocol-kafka/src/error_codes.rs` | Enforce producer epoch, sequence continuity and duplicate detection, then translate storage errors to Kafka. |

### 2.3 Today’s queue ownership

- Four connections per peer by default. All events for a stream and peer select **one** shard so that initialization, payload and control messages remain ordered. Adding connections alone cannot parallelize one partition. With streams 1 through 5, IDs 1 and 5 collide on shard 1 when the count is four. Verify the actual IDs and placement before interpreting `t1-p5`.
- Each shard currently limits the channel to 4,096 frames and charges up to 32 MiB of payload, with a minimum 64-byte charge per frame. One oversize frame can be charged when the byte counter is zero. This is not a strict 32 MiB RSS bound. Frame structures, encoded headers, pinned slabs and kernel buffers are separate costs.
- A writer drains up to 256 frames per `writev` batch. A channel slot is freed on dequeue; `BatchBytesGuard` keeps bytes charged through the write. A completed write does **not** mean the secondary has applied the data. A partial write followed by reconnect does not establish a safe replay boundary.
- The current `Full` log suppresses repeats for about one second per stream. The count can include different frame types and different targets. The log describes an expected quarantine; the primary does not directly set the remote quarantine flag. A last lost frame with no later traffic may instead present as a missing watermark.

### 2.4 Failure path to break

```text
Append accepted locally → partial fan-out → later frame crosses a hole
    → secondary detects gap / rejects subsequent initialization
    → slow-peer watermark stops or write quorum times out
    → heal or other seal trigger → new epoch and route
    → requests and retries straddle the transition
    → possible producer-state mismatch or reordered requests → 45 / 47
```

The first intervention must happen **before the first irreversible append effect**, not inside a `try_send` error branch after mutation. The second intervention is to verify the last two arrows with evidence. A valid epoch change should not corrupt producer state.

## 3. Goals, non-goals and invariants

### Goals

1. No queue-capacity-induced gaps on a healthy admitted path. Bound memory and preserve per-stream order during bursts, rollover and shared-shard contention.
2. Recover from short pauses without quarantine, epoch churn or client-visible sequence errors. Throttle sustained overload at admission with explicit, bounded retry behavior.
3. Keep quorum writes available through a genuine minority failure **where the current protocol permits it**. Never silently redefine the replica set or commit condition.
4. Identify the first capacity constraint and the first divergent producer sequence with bounded telemetry. Distinguish invalid requests, congestion, failures and data integrity errors.
5. Keep RF=1 on its existing fast path. Preserve RF=2 durability and JournalS3's additional local barrier.

### Non-goals

No change to the Memory retention window, no dynamic trimming of unread data, no larger default buffers as a substitute for admission, no cross-socket striping of a stream, no new per-write SM RPC, no global pause when a single peer slows, no weakening of sequence checks, and no new promise of arbitrary same-epoch replay. This design does not guarantee a fixed throughput under unsustainable offered load.

### Invariants used in review and tests

| ID | Invariant |
| --- | --- |
| I1 | If admission fails before mutation, the request has not consumed an offset, sequence, timestamp publication, first-init marker, journal record or pending client ACK. No peer saw its data. |
| I2 | While a target is active, it receives the ordered replication prefix or is explicitly marked uncertain and fenced from further sends. No skipping a denied frame and enqueueing its successor. |
| I3 | A capacity permit is not an ACK. Existing epoch, quorum, journal and seal barriers are the only authority for completion. Never synthesize progress from queue drain. |
| I4 | Every reservation has exactly one owner and one release path, including cancellation, disconnect, stale epoch, receiver shutdown, partial write and panic unwinding. |
| I5 | A stream waiting for admission holds no writer ownership, journal permit, partial fan-out reservations, map guard or lock needed by drain, seal, ACK, deletion or repair. |
| I6 | Stale generations, epochs and watermarks cannot advance a new stream incarnation. A quarantined or uncertain target cannot rejoin because its queue happens to be empty. |
| I7 | A successor starts at the authoritative resolved end and restores producer state for exactly that prefix. An acknowledged batch is not forgotten at a transition; the configured duplicate-history contract remains intact. |
| I8 | Every pending queue has finite byte, count and time bounds. No unbounded task spawning, unbounded retry lists or slow-peer-specific copies outside accounting. |

## 4. Proposed architecture

### 4.1 Three independent limits

| Limit | Owner and unit | Acquired | Released |
| --- | --- | --- | --- |
| Physical sender capacity (P0) | Target shard; logical frames and charged bytes | Nonblocking reservation before mutation | Frame slots at dequeue, payload charges after write completes or the batch is discarded. |
| Pending admission (P0) | Stream and EN; original requests and retained input bytes | Only when parking an unaccepted request | On admission, cancellation, timeout, fencing or deletion. |
| Adaptive replication window (P1) | Stream, epoch and target; forwarded work not yet covered by a watermark | Before append as part of admission | Only on validated contiguous watermark progress or explicit epoch teardown; never on socket drain. |

Do not implement the third limit by retaining another copy of payloads. P0 initially uses the first two plus watermark **observation**, not a new ACK protocol. P1 is optional and must justify its cost. Each limit has a different lifetime; returning a channel slot on dequeue must not return all the others.

### 4.2 Proposed local interfaces

| Proposed type | Responsibility |
| --- | --- |
| `ForwardPlan` | Immutable description of epoch, stream generation, extent range, ordered logical frames, byte charges, init/checksum requirements, expected target identities and writer generations. Construct from lengths and validated metadata, not copies of arena data. |
| `ShardReservation` | Owns pre-reserved frame slots, the corresponding byte charge and sender generation. Drop refunds anything not transferred. It cannot be cloned. |
| `FanoutReservation` | Holds the complete set of target reservations for one bounded commit unit. Partial construction is never observable to receivers. |
| `AdmissionBlocker` | Typed result: frame limit, byte limit, window limit, pending limit, closed sender, invalid generation or intrinsically unrepresentable request. Size and transport failures are not congestion. |
| `PendingAdmission` | FIFO ticket with original request, absolute deadline, cancellation handle and bounded memory accounting. No mutable writer state or unpublished arena slices. |
| `TargetProgress` | Per-stream target identity, epoch, session generation, highest forwarded end, last contiguous watermark, last progress time, health state and first uncertain range. |

The names are illustrative. Prefer reusing existing stream ownership and wakeup primitives. Keep the public append API and errors unchanged for P0 unless a compatibility review demonstrates that a new signal is necessary.

### 4.3 Admission sequence

```text
receive request → validate shape, epoch, role and producer sequence (read-only)
  ├─ invalid                   → original validation error
  ├─ fully duplicate           → existing quorum-safe duplicate result or wait
  └─ has new entries           → compute bounded ordered plan and targets
       ├─ permanent size issue → existing validated size policy / bounded split
       ├─ no capacity          → refund all, park FIFO head or reject before write
       ├─ stale/closed         → refresh state or use explicit fault path
       └─ all permits held     → revalidate ownership, generation and append plan
            → existing local append + journal + sequence + ACK ordering
            → publish reserved frames in FIFO order to each active path
            → complete only via existing commit gates
```

1. Under the stream owner, inspect the current view and sequence plan. Deal with invalid, duplicate-only and mixed duplicate/new input before charging. A duplicate waiting on quorum must not be re-forwarded just to satisfy an admission check.
2. Compute the exact order, byte weight and frame count, including control traffic. Use checked arithmetic and bounded vectors. If the future extent depends on adaptive allocation, either plan a conservative legal upper bound and refund unused permits or finish the independent boundary operation first and replan before any new records are accepted.
3. Try all required resources without waiting, in a consistent order. For example, preflight arena availability, obtain journal capacity where required, then reserve downstream targets in stable `(peer, shard)` order. For a denied request unwind **all** provisional resources, including permits acquired on a different peer. A queue length check without an actual reservation is racy across streams.
4. Revalidate primary ownership, stream epoch, target set, session generations, pending seal state and active extent before mutation. If anything changed, refund and replan or use the existing stale-route error. Never carry a reservation across an await or stream-owner handoff.
5. With a valid plan, follow the existing storage-specific commit sequence. Preserve initialization of `AckQueue` before any journal callback can report progress. Do not advance producer sequences on failed journal submission. Install ACK tracking before the first peer can respond. The reservation does not make arbitrary local mutations reversible.
6. Publish from already-owned capacity. No second fallible capacity check is allowed after mutation. Ownership transfer guarantees space, **not delivery**. A stale sender, receiver exit, writer failure or encoding failure after the commit point is a replication fault, not a clean pre-append denial.
7. Complete the client from the existing commit path. Once mutation begins, client cancellation detaches the response, not the replication obligation. If the result becomes ambiguous, allow the existing idempotent retry logic to resolve it. Never assert that the record was not appended.

### 4.4 Atomicity and accounting of a shard reservation

**Preferred P0 implementation:** a nonblocking multi-slot channel reservation or an equivalent bounded queue primitive, paired with a byte reservation owned by the same ticket. Prototype with the current Tokio version; check permit lifetime and cancellation semantics before selecting the concrete Rust representation. In particular, borrowed permits cannot cross ownership boundaries without keeping the sender alive. Do not substitute `capacity()` followed by independent sends.

- Define `frame_cost = max(payload_length, 64)` per logical frame, including a 64-byte minimum for metadata-only controls. Sum with overflow checks. Preserve independent frame and byte limits. If grouping multiple frames in one queue item, keep explicit logical frame accounting; one group cannot masquerade as one frame.
- Acquire capacity in a deterministic order using immediate, nonblocking attempts. A successful byte CAS followed by failed slot acquisition must refund the exact charge. Multiple reservation attempts do not have to appear simultaneous to other streams, but **no part of a fan-out is published before every active target has capacity**.
- Charge reserved but unpublished bytes, queued bytes and bytes held by the writer batch exactly once. On dequeue, transfer byte ownership to the writer guard; release when the frame is no longer retained by the writer. Account for the writer's dequeued frame count separately. Test the invariant `charged_bytes = reserved + queued + writer_held` at quiescent checkpoints.
- Enqueue in stream-owner order even if channel permits can be filled out of order. Avoid a task per target. Never let a later request publish around an earlier parked or partially completed one. Other streams can progress independently.
- Failed capacity plans should not inflate the existing dropped-frame counter. Count failed attempts separately. A payload accepted and then lost or made uncertain by session failure must remain observable.

### 4.5 Initialization, rollover and control ordering

The existing first-forward flag is destructive. Expose a read-only indication or reserve conservatively for initialization. Do not call `take_init_forward()` while estimating capacity. Consume the flag once the actual plan is accepted by the owner and can be published to every active target; release surplus permits when initialization is not required. Coordinate non-append checksum emission through the same serialization point.

For each target preserve the protocol's existing order: init before the first dependent event, data in offset order, checksum after the data it covers, and no stale-epoch event silently mixed into a replacement session. Preserve existing checksum and seal barriers, including any delayed checksum for a previous extent. Do not reorder a checksum ahead of data to free space.

Propose a small **within-budget** reserve for required controls (trial: eight slots and 4 KiB per shard, subtracted from the data allowance, not extra memory). Control and data must still use the same FIFO. Reserve init and associated data together. A required standalone control that cannot be enqueued gets an ordered, bounded pending obligation; block later dependent sends. If it cannot be retained or its deadline expires, explicitly fence the affected path and request recovery. Never drop a checksum or init because it carries little payload.

### 4.6 Large frames, split requests and bounded commit units

The existing sender allows a single valid frame larger than 32 MiB when empty. Requiring Init + that frame to fit the ordinary budget creates a permanent wait. Preserve compatibility with a dedicated exclusive reservation:

- Only a single validated, indivisible data frame plus its bounded mandatory controls qualifies. Require an empty data queue, no outstanding byte reservation and no writer-held payload. Charge the real bytes, allow no other data until release, and still enforce the protocol maximum. Do not treat an arbitrarily large vector of small entries as indivisible.
- Bound concurrent oversize bursts at node scope. The node must be able to admit at least one valid fan-out to its required active targets under the supported maximum payload and RF. If configuration cannot represent a valid request, reject that configuration or implement bounded streaming; never permanently park a legal request behind an unattainable credit threshold. Include soft-window bypass for a single valid head-of-line unit when otherwise idle.
- For a splittable raw batch, prevalidate the full sequence vector without mutation and identify legal boundaries. Prefer reserving the entire new suffix when representable. If not, use bounded ordered subplans aligned with complete entries and extent boundaries. Never split inside an indivisible Kafka batch. Bound the total unsent suffix by pending-input limits before accepting the first subplan.
- While a subplan is in progress, prevent subsequent appends from overtaking it. Keep the original request's first offset, cumulative span, timestamps and last required quorum end. On a pause, release ownership and park only its continuation, not a second copy of the input. Resume at the next uncommitted subplan, never by blindly replaying accepted records.
- A failure after a prefix was appended is **not** a zero-effect capacity rejection. Retain the existing ambiguous-result semantics and duplicate checks. In particular, a retry outside the retained dedup window is not automatically safe. Prove the recovery contract for long split batches, including non-idempotent input, before enabling this path. If that cannot be proven, require full reservation or redesign the bounded representation before rollout; never silently fall back to lossy dispatch.

## 5. Scheduling, deadlines and backpressure

### 5.1 Avoid head-of-line deadlocks

Keep synchronous reservation attempts inside the normal owner turn. On a miss, record the blocking shard and its credit generation, drop provisional resources, queue a bounded continuation and yield the owner. Register the waiter **then recheck** the generation and capacity to avoid missing a release between observation and registration. A wake is a hint, not a grant. Revalidate under ownership. Use one coalesced wake per stream plus a bounded deadline timer; never busy-loop on `try_send` or spawn a task per denial.

- Preserve FIFO for data on the same stream. A later request cannot enter ahead of a parked head, even if it is smaller. On rejection or cancellation revalidate producer order for followers; do not make a missing sequence appear committed.
- Permit seal/fence, shutdown, deletion, ACK drain, journal completion and recovery commands to run while admission is parked. Those commands invalidate affected tickets. A pressure-induced wait must not prevent the event that would release it.
- For a shared shard, rotate eligible stream heads in byte-weighted round-robin order. Accumulate a bounded deficit for larger legal units. Limit repeated wins by one stream; after a large unit ages, let capacity collect for it without holding resources on other peers. Compare hot + cold streams colliding on one shard against a non-colliding control.
- Account for pending input bytes, ticket overhead, request count and retained backing allocation, not only slice lengths. Bound per-stream and per-EN queues. If a legal unit cannot be parked, reject it **before mutation** and release resources. Socket ingress and broker queues must not become an unbounded substitute.

### 5.2 Initial thresholds and deadline policy

Use `u = max(charged_bytes / byte_limit, occupied_frame_slots / frame_limit)` per shard. Also check the **projected** cost of each request against both hard bounds. The table is a starting hypothesis, not a result. An idle legal large unit must not be denied indefinitely by the soft watermark.

| State | Entry signal | Action | Exit |
| --- | --- | --- | --- |
| Normal | Below 50% or newly initialized | Fast-path reservation; collect low-cost samples. | Observe rising load. |
| Observe | At least 50% | Track arrival/drain slopes, residence time and peer progress. | Back below low mark or progress to throttle. |
| Throttle | At least 75% | Limit admission bursts; reduce per-turn work and prioritize waiting heads. | Resume normally below 50% on progress. |
| Constrained | At least 90%, or next unit cannot fit | Avoid new speculative work. Park or return pre-mutation pressure. Preserve control capacity. | Re-evaluate on a release or deadline; do not require a fixed sleep. |
| Suspect | Outstanding work with no actual progress through the configured grace, or definitive transport fault | Evaluate path health and quorum, not just queue size. | Recovery policy in section 6. |

Use a monotonic absolute deadline derived from the remaining request budget. Trial parking limit: 5 ms, never beyond the caller's deadline minus a reply margin. Measure p99 impact before increasing it. Proposed starting pending caps: 64 requests or 4 MiB per stream and 64 MiB total per EN, whichever binds first. These are **wait** limits, not payload acceptance limits. Large valid units can bypass the wait queue when admitted immediately. Admission time must not silently reset the original client deadline.

Existing defaults include 500 ms replication timeout, 5 s minority heal grace and 10 s sealed-only backpressure failover grace. Verify deployed overrides. These timers address different events. Do not start a quorum timeout for an unaccepted request or turn a transient queue miss into a sealed-only successor condition.

### 5.3 Error contract

| Condition | Exposure to caller | Recovery responsibility |
| --- | --- | --- |
| Waits briefly, then admits | Normal commit result | No epoch change. |
| Capacity unavailable before first mutation; pending limit or wait deadline hit | Existing `ResourceExhausted` → Kafka `REQUEST_TIMED_OUT` (7), with a distinct internal reason | Bounded retry with jitter and original sequence. Do not mark the active extent immutable, refresh a healthy route or issue seal-and-new solely for queue pressure. |
| True stale epoch, fenced primary, deleted stream | Existing route or lifecycle error | Existing client route logic. |
| Already accepted data, missing ACK or ambiguous write | Existing replication timeout or recovery result, not a clean rejection | Track the accepted range. Reconcile from a valid prefix; duplicate safety is essential. |
| Permanently invalid payload or sequence | Existing size, framing or sequence error | Do not convert to congestion. |
| Failure after producer epoch changed | Preserve legitimate fencing errors | Trace original producer ID, epoch, sequence and retry order. |

Admission denial must not cause later pipelined requests for the same producer to be applied out of order. Exercise the exact client/broker retry ordering: an earlier clean rejection followed by later sequences can produce code 45 even without a seal. Prefer holding the FIFO head for brief pressure. If an earlier request is returned for retry, invalidate or fail dependent **unaccepted** work with the same transient reason, not a fabricated success. Test arrivals on multiple connections; do not make a blanket exception for arbitrary invalid sequences. If the broker cannot preserve a bounded per-producer retry barrier, this is a P0 release blocker, not a reason to remap every 45.

## 6. Preserving availability through lag and transport failure

### 6.1 Two independent state machines

Shard pressure controls admission. Replica health controls **which paths may be targeted**, keyed by stream, epoch, replica identity and session generation. Never declare all streams sharing a shard failed merely because one producer filled it.

| Target state | Evidence | Permitted action |
| --- | --- | --- |
| Active | Current identity, no known hole, progress when work is offered | Include in all reservations. |
| Lagging | Queue growth or rising residence with continuing progress | Regulate admission. Continue ordered delivery. No heal just for crossing a soft mark. |
| Suspect | Outstanding work with no watermark progress for a bounded grace, closed path or documented failure | Stop new unsafe sends, validate session and outstanding prefix. A transient capacity miss alone is insufficient. |
| Fenced / repair required | Known missing range, ambiguous delivery, confirmed failure or authorized exclusion | Record the first affected range, stop forwarding new data to that target for this epoch, invalidate stale dispatch and request repair. Do not count unproven progress. |
| Re-registering | Authoritative successor placement and epoch registration | Reset generation, queue state and watermark tracking only after validating identity, start offset and required init. |

**Progress trap:** an admission gate can prevent the quorum from advancing, so a detector that only measures lag behind a moving quorum may never start. Track the oldest outstanding send and its target watermark independently, plus writer drain and session health. The first blocked head also needs a timer if no data for this stream ever entered a congested shared shard. Do not infer a failed secondary from an idle stream, a paused producer, or unrelated queued work alone. Wake parked requests on faults and epoch changes, not just capacity returns.

### 6.2 Minority failure versus sustained overload

1. On a short stall, park bounded work and let existing queues drain. No gap, quarantine or SM request is necessary.
2. If a target is slow but advancing continuously, limit the stream to a sustainable rate, exposing explicit overload when needed. A rising queue with progress is not permission to discard that replica. Record time spent throttled. Rebalance or improve capacity rather than continuously replacing slow-but-healthy replicas.
3. For an actual path failure, identify affected streams with outstanding work, freeze the failed generation and coalesce an event into the existing urgent heal/backoff mechanism. Dedupe by stream and epoch while **unioning** failed target identities. Recheck current placement under ownership before action. Never continuously issue a new heal per denied request.
4. If the original quorum can still be met by a verified contiguous set, new writes may proceed to the remaining active paths only under the existing protocol's minority-failure rules. Do not rewrite configured RF, compact secondary ordinal indices, synthesize ACKs or shift the quorum denominator. If a target is skipped, it cannot receive a later same-epoch suffix without a proven gap-free recovery mechanism. Do not serve its stale suffix as current. Require a reviewed read-routing and fencing contract before enabling exclusion.
5. If quorum is unavailable, or safe exclusion cannot be established, stop admission and use the existing bounded quorum-loss recovery. Without an explicit safe degraded-mode transition, request SM intervention, not an unreviewed local membership change. RF=2 must never fall back to local-only success. With RF=3, a second failure after isolation must stop quorum completion.

### 6.3 Transport uncertainty and stale traffic

A successful local enqueue followed by a failed socket write is not a pre-append miss. A `writev` error may follow a partially delivered batch. Track which stream/epoch ranges were in that batch, which were still queued, and which previously written ranges lack a covering watermark. On session loss, prevent a newly connected writer from blindly sending a suffix after an uncertain prefix. Discard or isolate stale work **with accounting and an explicit recovery obligation**, not by silently emptying the shared queue.

Preserve per-target generation identity through reconnect, including reconnect to the same address. Reject stale or regressing watermark updates and validate the sender's replica index before updating `AckQueue`. Closed receiver after permit acquisition, peer shutdown after init, and generation change during publication each need fault injection. When multiple streams share a socket, do not invalidate unrelated epochs on other shards. Conversely, do not assume every stream on the failed socket is safe just because one was idle.

### 6.4 Integrating with `HealReplica`

Reuse the current deduplicated urgent path, periodic `detect_stalled_secondary_streams`, backoff and SM validation. Do not mix the congestion timer with operator-configurable proactive healing; a configured zero grace disables the existing proactive detector. Specify and test what happens when proactive healing is disabled: loss detection, fencing and existing quorum-timeout behavior must still work. Do not silently re-enable a disabled repair policy.

- With enough healthy spare nodes, prefer a placement excluding the failed targets, respecting storage class, fault domains and Memory admission.
- If there is no spare but a quarantined peer is alive and reachable, SM may initiate an epoch change to clear quarantine via registration. A new epoch without a capacity or pacing change can reproduce the original incident immediately.
- For an unreachable minority with no spare, respect `SkippedNoSpare` and the current rolling-restart semantics. Back off; do not generate a seal storm while waiting for a node to return.
- `SkippedStaleEpoch` invalidates the old attempt. Fence old owners, fail or refresh pending requests and discard obsolete waiters. Never treat a skipped heal as a successful replica rejoin.
- If excluding a target is not safe for reads or for fallback seal resolution, do not enable the degraded path. Validate SM's actual seal evidence and successor placement under partition and reconnect tests. Any necessary wire or membership change requires a separate compatibility review.

## 7. P0 independent workstream: idempotent producer continuity

### 7.1 State to distinguish

| Identity or frontier | Owner | Interpretation |
| --- | --- | --- |
| Stream epoch | SM and EN | Fences the primary and replica assignment. It is not a Kafka producer epoch. |
| Producer ID, producer epoch, base sequence and record count | Kafka producer and EN producer table | Detect duplicates, out-of-order input and stale producers. A stream seal is not a producer epoch bump. |
| Local end, per-secondary watermark, quorum end, journal frontier | EN | Separate progress observations. Use span-aware exclusive ends. |
| Resolved end `E` and producer-state update | SM seal resolution | Authoritative successor boundary under the existing protocol. The new primary must restore state for the prefix ending exactly at `E`. |

A primary may have accepted data not yet covered by a secondary watermark. A client timeout is not proof of non-commit. Conversely, the largest local offset is not by itself proof of a committed prefix. Derive the expected table from the **resolved** prefix, not blindly from the last successful producer response or fastest secondary. Audit which evidence authorized the selected end, especially when registering a new epoch without the old primary.

### 7.2 Worked example and a subtle truncation hazard

Assume one producer, producer epoch 3, one record per batch, no sequence wrap and no other writers. The primary observes sequences 0–109. Secondary A covers 0–104 and B covers 0–98. **If** resolution chooses the prefix through sequence 104, the next expected sequence is 105. A retry of a retained committed batch must yield its original offset; 105 is the first new batch; a gap at 106 must not be accepted. A higher producer epoch must meet the established reset rules. Real stream offsets and producer sequences need not match.

The producer table keeps a bounded duplicate history. If the most advanced replica retains only the last five batches (105–109), removing all entries above the selected end may leave **no representation of 104**. Truncation alone cannot recover history no longer in the snapshot. Test this case rather than assuming it explains the incident. Also consider a new producer epoch visible only in the discarded suffix and an empty stream epoch that should preserve earlier producer history.

### 7.3 Investigation and repair criteria

1. Capture the first failing producer, not thousands of derivative rejects. Correlate `(stream, stream_epoch, extent, producer_id, producer_epoch, base_sequence, last_sequence, offset_span, request_id, attempt)` with the server's expected next sequence and duplicate window. Record broker and producer retry ordering. Distinguish stale producer epoch (47), gap or nonzero sequence on an epoch bump (45), and missing producer history with a nonzero sequence (59).
2. Trace the snapshot before seal, after truncation, in SM's `Preserve` / `Replace(None)` / `Replace(blob)` decision, after persistence on both backends and after successor `RegisterExtent`. Use bounded, sampled metadata summaries, not payloads. Validate against a test oracle constructed from accepted entries ending at or before `E`, applying expiry and history limits **after** selecting the prefix.
3. Exercise normal primary resolution, secondary quorum fallback and durable metadata fallback. The secondary path can choose the highest-offset qualifying snapshot and truncate it. Validate that the selected snapshot actually covers each producer's necessary history; a higher global end alone does not establish this. Preserve the authoritative empty-state and corruption semantics. Never merge inconsistent snapshots by taking a per-producer maximum.
4. If a valid prefix cannot be reconstructed, evaluate a committed-frontier checkpoint plus bounded uncommitted deltas, or an exact-boundary snapshot from a proven replica. Avoid unbounded history and cross-epoch resurrection of old producers. If new persisted fields are required, specify versioning, migration, mixed-version reads and rollback separately. Fail closed on ambiguous state rather than guessing a next sequence.
5. If the restored table is correct, inspect retry scheduling, timeouts, sender cancellation and late old-epoch requests. Fix the first divergent decision, not a later rejection that correctly enforces the protocol. Retain a deterministic failing case before modifying sequence logic.

## 8. P1 throughput optimization and adaptive credits

### 8.1 Measure the service path first

For each target measure admission-to-dequeue time, accepted bytes per second, `writev` size and duration, socket blocked time, writer task wake delay, secondary receive-to-apply time and watermark return delay. Separate the primary's two peers. A full queue and a slow ACK are not equivalent. Use clock-local durations for each segment; do not subtract wall clocks on different hosts without a measured clock error bound.

| Observation | Next experiment |
| --- | --- |
| Frame slots full with many small frames and spare bytes | Coalesce adjacent frames from the same stream/epoch/extent; batch credit operations. Compare logical frames and records per syscall. |
| Byte budget full with slow writes | Compare TCP send backlog, link utilization, retransmissions and peer read rate. Increase queue bytes only as a control. |
| Queues drain quickly but watermark lag grows | Profile secondary CRC, framing, sequence tracking, allocation, journal and ACK dispatch. A larger sender queue will not help. |
| Both peers pause with runnable writer tasks | Measure primary executor contention, CPU affinity, allocation and metadata encoding. Isolate writer scheduling only if profiles justify it. |
| Gap at rollover with spare capacity | Trace init consumption, checksum ordering, generation changes and split-batch publication before tuning thresholds. |

Preserve zero-copy slices where possible. Do not retain an entire large backing arena merely to coalesce a small tail. Only merge contiguous compatible entries with identical target sets and no intervening init, checksum, barrier, epoch, producer or retry boundary that changes semantics. Preserve timestamps, offsets, spans, sequence metadata and independent response ownership. Share encoded metadata only when it is identical across peers. Benchmark against the existing 256-frame vectored writer, not a fictitious one-write-per-record baseline.

### 8.2 Optional watermark-driven window

Start with fixed physical permits. Enable adaptive limits only if measurements show growing apply lag or repeated queue cycling after P0. TCP regulates a connection; here the feedback is an applied replica frontier. The analogy does **not** justify increasing client ACK requirements or treating every lost connection as transient congestion.

- Maintain a bounded mapping from `(epoch, extent, exclusive_end)` to cumulative forwarded payload bytes per stream/target. Watermark offsets are logical units, not bytes. Never multiply a variable offset span by an assumed record size. Retire only complete ranges covered by a validated watermark. Coalesce checkpoints conservatively and cap metadata by both entries and bytes. If tracking fills, stop new admission for that window until it drains; do not forget outstanding bytes.
- Trial initialization: estimate bandwidth-delay product from drain rate and watermark latency; without samples use a conservative fixed seed. At 256 MiB/s and 4 ms feedback, one BDP is about 1.02 MiB. Test a 2 MiB seed, 256 KiB minimum and 16 MiB ceiling per active path. These numbers limit outstanding work, not extra allocated payload. Share fair limits under contention; enforce physical admission independently.
- Sample once per control interval, initially 20 ms or at least one measured feedback interval. With sufficient demand, new progress and low queue residence, add 64 KiB per interval up to the ceiling. Hold during ambiguous feedback. On sustained high residence or rising lag for three intervals, halve once, clamp to the floor and cool down for at least one feedback interval. Do not halve per rejected frame. Require hysteresis before growth. No progress with outstanding work goes to the health detector, not infinite window reduction.
- Clamp by the tightest relevant active target. Permit one otherwise valid indivisible frame against an empty soft window to avoid a permanent deadlock. Reset history on generation change, never release credit for unknown watermarks, and keep `fixed` mode as the rollback for instability. Compare fairness, p99 and ACK batching sensitivity. Reject adaptive control if it only adds oscillation or CPU cost.

## 9. Observability and first-failure runbook

### 9.1 Signals

Keep existing `en_memory_downstream_queued_bytes`, `en_memory_downstream_budget_bytes`, `en_downstream_active_shards`, `en_downstream_dropped_frames_total`, `en_streams_quarantined`, `en_ack_timeouts_total`, `en_secondary_heals_triggered_total`, `en_secondary_heals_ok_total` and `en_idempotent_duplicates_total`. A low aggregate utilization can hide a saturated shard. Preserve counter semantics across versions and document whether bytes include writer-held payload. Use both Prometheus and OTLP. Add the following **proposed** measurements:

| Signal | Type and dimensions | Question answered |
| --- | --- | --- |
| `en_downstream_queue_frames`, `en_downstream_queue_bytes` | Gauges by bounded peer slot and shard; include capacity and high-water marks separately | Which limit saturated first? |
| `en_downstream_reserved_bytes`, `en_downstream_writer_held_bytes` | Gauges by shard | Is pressure in unfilled permits, the queue or the current socket write? |
| `en_downstream_enqueue_denials_total` | Counter by reason: frames, bytes, window, pending, closed, stale | Was a request safely denied or did a transport fail? |
| `en_downstream_queue_residence_seconds`, `en_downstream_write_seconds` | Sampled histograms | Does delay precede or occur inside the socket write? |
| `en_downstream_writev_batch_frames`, `en_downstream_writev_batch_bytes` | Histograms; count logical frames, not individual records | Is the writer coalescing useful work? |
| `en_downstream_sent_bytes_total`, `en_downstream_applied_bytes_total` | Counters by peer slot where mapping is exact | Does the secondary apply at the offered rate? Omit byte-based apply if it cannot be derived correctly. |
| `en_downstream_replica_lag_offsets`, `en_downstream_last_progress_seconds` | Per-shard maximum plus histogram, outstanding paths only | Is lag rising despite healthy quorum? |
| `en_replication_admission_wait_seconds`, `en_replication_pending_bytes` | Wait histogram by outcome and bounded input gauge | Is overload moving into another queue? |
| `en_replication_path_transitions_total`, `en_replication_uncertain_frames_total` | Counter by transition or transport reason | Did one failed peer create one fault or thousands of repeated attempts? |
| `en_producer_sequence_rejections_total` | Counter by gap, stale epoch, epoch reset, unknown ID, other invalid | Which semantic check was exercised? |

Never label metrics by producer ID, stream ID, offset, epoch, request ID or free-form address. Use bounded peer slots with explicit reuse/reset behavior. Emit a sampled structured event for the first incident per affected path with these identifiers, limits, utilization, oldest pending age, quorum end, last watermark, phase and reason. Rate-limit repeats **by cause and target**. Emit a recovery summary with duration and suppressed counts. No record payloads or credentials. Count before sampling. Keep the hot path allocation-free when sampling is disabled.

### 9.2 Incident procedure

1. Save build ID, active feature mode, topology, partition mapping, primary and replica incarnations, shard count, resolved limits, producer settings and clock uncertainty. Mark active measurement versus teardown. Capture short-interval high-water marks; a 15-second scrape alone misses a 16 ms burst.
2. Locate the first denial/drop, its byte and frame cost, the first affected peer and the oldest outstanding range. For each peer compare queue residence, write duration, apply progress and ACK progress in the preceding and following ten seconds. Compare host CPU, network, GC/allocator stalls and concurrent traffic.
3. Follow the first missing range through secondary validation, quarantine and SM actions. Record the SM reason for every seal, including those unrelated to forwarding. Verify that ordinary extent rollover did not get counted as an epoch change.
4. For the first producer rejection reconstruct the timeline in section 7. Check accepted offsets, retried batch identity, sequence expectations, state source, and client delivery result. Distinguish an authentic rejection from a state restoration error.
5. Reconcile intervals and final totals. Record accepted records/s, offered rate, client errors, denied requests, drops per target, maximum lag, seal reasons and time to recovery separately. A zero-error run with a stalled partition is not a pass.

## 10. Implementation phases and review boundaries

The phases below are an ordered plan, not completed milestones. Phase B can proceed independently from C and D. Do not enable the new mode in production until B through E pass together.

| Phase | Priority | Scope | Deliverable and exit criterion |
| --- | --- | --- | --- |
| A. Measure | P0 | `downstream.rs`, `stream/io.rs`, EN metrics and harness | Separate byte and frame saturation and capture the first divergent path. Establish pre-change runs with unchanged limits. |
| B. Producer continuity | P0 | `common/src/producer_state.rs`, EN seal/register, SM resolution, Kafka integration | Deterministic forced-transition oracle. Fix the demonstrated source of divergence or show the table is correct and repair retry ordering. Negative sequence tests remain green. |
| C. Credits | P0 | `DownstreamSender`, queue items, writer guard, `DownstreamPool` | Atomic-to-callers fan-out reservation, exact refunds, oversize policy and generation checks. Validate with synthetic receivers before attaching production writes. |
| D. Admission | P0 | All writer paths in section 10.1 | Owner-safe waiting, deadline handling, correct input accounting, init/control ordering and zero mutation on rejected requests. |
| E. Failure isolation | P0 | `ack_queue.rs`, writer/reader tasks, `lib.rs`, `store/heal_replica.rs` | No stale suffix after uncertainty; bounded time to healthy quorum recovery. No permanent all-replica write dependency. |
| F. Efficiency | P1 | Primary batching, writer, secondary apply | Ship only measured improvements, one change per comparison. |
| G. Adaptive controller | P1, conditional | Target progress and feedback | Demonstrate a benefit over fixed credits under mixed workloads; no new wire format without design review. |
| H. Release | Gate | Harness, canary, documentation and rollback | Meet section 12. Archive traces, actual settings, test revisions and unmodified failed results. |

### 10.1 Append-path checklist

Paths below are relative to `components/extent-node/src/`. A patch confined to `DownstreamSender::try_send` or `stream/io.rs` is too late. For every path identify the last side-effect-free check, the first mutation and which owner publishes the reserved work. Include failure injection on both sides of that boundary.

| Path | Review requirement |
| --- | --- |
| `store/append.rs` | Single append and follower submission. Associate the reservation with the actual owner turn, not an earlier stale route lookup. Preserve prior duplicate ACK semantics. |
| `store/append/append_batch_inner.rs` | Plan the new portion before writing any accepted entries. Track frame count after grouping. Preserve per-request offsets and response ownership. |
| `store/append/drain.rs` | Bound group size by what can be admitted. Prevent a rejected head being bypassed by following jobs. Release the leader correctly on parking; no stranded `in_flight` count. |
| `store/append/raw_batch.rs` | Use the validated nonduplicate suffix, exact encoded bytes and sequence vector. Preserve journal reservations, callback ordering and quorum gating. |
| `store/append/split_batch.rs` | Account for all extent crossings. Test cancellation, deadline and epoch changes between subplans. Verify no partial success is reported as a clean rejection. |
| `store/append/rollover.rs` | Cover `ForwardChecksum`, init-only paths, idle seal, deferred successors and seal barrier callbacks. Never block a watermark drainer on a permit. |
| `stream/io.rs`, `stream/inspection.rs`, `store/forward.rs` | Audit all direct fan-out entry points, including helpers. Make unreserved production sends impossible or explicitly isolated behind rollout mode. Preserve secondary quarantine. |
| `stream/pipeline.rs`, `store/register.rs`, `store/seal.rs` | Cancel stale waiters, reset generation and retire credits exactly once on role changes, seal, replacement or deletion. |
| `downstream.rs`, `ack_queue.rs` | Preserve writer bytes through `writev`, validate watermark source, handle TCP half-close, shutdown and failed batches. Keep transport and commit accounting separate. |

### 10.2 Configuration and compatibility proposal

Begin with EN-local feature selection and a small set of bounded settings. Do not make every experimental constant an operator knob. Proposed names are illustrative; **they are not currently parsed configuration**.

| Proposed setting | Initial value / constraint |
| --- | --- |
| `replication_flow_mode` | `observe` initially, then `fixed` on canaries, `adaptive` only after P1. `observe` instruments current behavior without pretending to reserve capacity. |
| `downstream_frame_limit`, `downstream_byte_limit` | Preserve 4,096 and 32 MiB for normal comparisons. Positive, larger than control reserves, validated against worst-case concurrent shard counts and oversize support. |
| `replication_admission_wait_ms` | Trial 5; zero means immediate pre-mutation refusal, not unbounded waiting. |
| `replication_pending_stream_bytes`, `replication_pending_node_bytes` | Trial 4 MiB and 64 MiB respectively. Also retain a hard request-count cap. Bound total queues for both existing and proposed paths. |
| `replication_window_min_bytes`, `replication_window_max_bytes` | P1 only. Validate `0 < min ≤ seed ≤ max`; support the documented idle indivisible-frame escape. |

Reuse `downstream_conns_per_peer`, `replication_timeout_ms` and `secondary_heal_grace_secs`. Validate watermark ordering and overflow-safe conversions on startup. A mode change that changes queue accounting or routing requires a drained generation transition or restart; never reinterpret an existing ticket in place. No durable schema migration is planned for admission. Old primaries still have old behavior. Test new primary/old secondary and the reverse. If P1 needs explicit apply-byte feedback, separately version and negotiate the RPC change; absent feedback falls back to fixed admission, never fabricated progress.

## 11. Verification strategy

### 11.1 Deterministic local tests

Use small capacities and a controllable receiver, an injectable clock, a writer that can pause or fail after a chosen frame, and test-only hooks immediately before and after the mutation boundary. Drive actual append dispatch, not just queue helpers. Seed randomized tests and print the event trace on failure. Prefer barriers and simulated time to arbitrary sleeps.

| ID | Scenario | Assertion |
| --- | --- | --- |
| C01 | Capacity one, ample bytes; then ample slots, exact byte cap; then metadata-only frames | Correct reason, accurate 64-byte floor, no leak and no false drop. |
| C02 | RF=3: first target accepts a reservation, second rejects; reverse their order | Both targets receive zero data, all credits refunded, local end and producer state unchanged. |
| C03 | Drop ticket before publish, cancel waiting head, close receiver with ticket, abort writer during `writev` | Exact conservation, bounded wakeup, no duplicate release or hanging sender. |
| C04 | One valid oversize frame plus init, another waiting writer, invalid size, oversize on both peers | Exactly one authorized idle exception per shard, true accounting, no permanent wait or bypass of protocol limits. |
| C05 | Queue fills on first data of a new extent or on delayed checksum | No lost init, no checksum overtaking data, no later continuation crossing a hole. |
| C06 | Same-shard hot and cold streams, nested retries, stream deletion while parked | No starvation or leaked ticket, fair progress, no stale wake applying to a new owner. |
| C07 | Concurrent owners race for the final slots on two peers in opposite orders | No blocking with partial reservations; at least one progresses when capacity is available. |
| C08 | RF=3 with a paused secondary, then resume before failure grace | Remaining queue bounded, progress returns, no gap, no false seal, no sequence mutation for denied requests. |
| C09 | RF=3 minority permanently fails; then lose the remaining secondary. Repeat at RF=2. | Original quorum intact; preserve safe majority progress, never local-only success. Bounded heal dispatch and explicit uncertainty. |
| C10 | Disconnect after a partial vectored write; delayed prior-generation watermark; reused peer address | No blind suffix resend, no new-epoch ACK from stale evidence. All affected streams accounted for. |
| C11 | Multiple extents per request, mixed duplicates and new records, cancellation after a prefix | Stable committed prefix, correct duplicate offsets, no blind replay, no fabricated clean rejection. |
| C12 | JournalS3, fast local callback, failed journal reservation, stalled disk and secondary | Original disk + RAM gates respected; pending admission cannot deadlock journal completion. |
| C13 | Epoch replacement during admission, urgent heal coincident with timer, no spare and a reachable spare | One bounded recovery decision per episode, stale work fenced, no incorrect exclusion or repeated heal storm. |
| C14 | Two producers sharing an executor, a paused writer and a healthy stream on another shard | No global stall. Bound waiter bytes, timer count, fairness delay and shutdown time. |
| C15 | Pressure hits a shared shard before this stream's first data; standby peer has no watermark yet | Bounded admission result, no false assertion that the stream's secondary has failed. |

### 11.2 Producer-state test matrix

Use both metadata backends. Test primary reachable, primary unavailable with quorum evidence, and durable fallback where supported. Freeze a first-failure trace before changing the implementation. For each transition compare the restored producer table to the prefix oracle, read the retained data, replay the last eligible duplicate, then send the next valid sequence and an intentional gap.

| Scenario | Required result |
| --- | --- |
| Clean epoch bump at fixed intervals without queue pressure | Zero unexpected 45/47/59 responses. No producer epoch change induced solely by stream epoch. |
| Quorum accepted a batch, client response was lost | Retry in the dedup window returns the original offset after handoff and does not append twice. |
| Primary-only tail of 1, 5 and more than 5 batches | Recover the precise sequence frontier for the selected end. Explicitly exercise lost duplicate-history coverage. |
| Uncommitted producer epoch bump | Existing prior-epoch rollback semantics are honored; no new epoch resurrected solely from discarded data. |
| New producer epoch committed; delayed old requests | Old requests correctly fail fencing, valid new sequence starts at zero. Do not count intentional rejects as regressions. |
| Paused head, pipelined later requests and retry from a new connection | No producer reordering introduced by admission, wakeup or broker retry scheduling. |
| Multiple producers, non-unit offset spans, sequence wrap, partial duplicate prefix | Correct per-producer frontier; never equate a stream offset to a producer sequence. |
| Empty successor, expired producer, missing or corrupt snapshot | Apply existing explicit preservation, expiration and corruption rules. Do not silently invent state. |

### 11.3 Distributed experiments

Use `kafka_cluster` and the existing harness on disposable benchmark topics. Match the reported record size, compression, batch configuration, partition mapping, idempotence, outstanding requests, retries, delivery deadline, RF, duration, host layout and consumer position. Record any differences. `pipeline_append` is a useful transport control, not a substitute for Kafka retries and producer-state handoff. Do not use a destructive database cleanup against shared metadata.

Start with the unmodified baseline, then observation only, fixed admission, fixed plus measured batching changes, and finally adaptive credits if justified. Use an offered-rate sweep as well as unconstrained production. Run each comparison at least three times for at least 300 seconds, alternating baseline and candidate order. Capture startup and teardown separately; include a sustained section covering repeated rollovers. Retain the worst run alongside medians. Verify actual primary placement and the two peer addresses on every run.

| Run | Controlled variable | What would distinguish the mechanisms? |
| --- | --- | --- |
| RF=1 and RF=2 `t1-p1` | Lower RF controls | Detect fast-path overhead and confirm no deterioration in quorum latency. |
| RF=3 `t1-p1` and `t1-p5` | One hot stream vs several | Distinguish single-shard pressure, shard collisions and node-wide contention. |
| RF=3 at 200k, 225k, 250k, 260k records/s, then unlimited | Offered rate | Locate the highest rate with bounded lag. A low achieved rate is not proof of stability. |
| Frame slots ×4 only; then byte cap ×4 only | Single limit at a time | Identify binding limit. If first drop merely moves later, the service deficit remains. Preflight memory before increasing caps. |
| One peer pauses 10, 50, 125 and 250 ms, then drains | Burst tolerance | Bound pending bytes and wait time. A permitted transient retry is different from a gap or unnecessary epoch bump. |
| Throttle one peer's apply rate while TCP drains | Apply lag vs socket lag | Confirm whether watermark credits add value beyond physical limits. |
| Stop one peer beyond grace, restore, then stop a second | Minority and quorum loss | No silent suffix, no all-ACK dependency, no false commits after quorum loss. Test both spare and no-spare topology. |
| Force seals without congestion; repeat during congestion | Producer recovery | Separate transition correctness from queue pressure. |
| Mixed Memory, S3 and JournalS3; low arena headroom | Shared resources | No regression in retention, flush, journal gates, pinning or bounded memory. |

For every run retain: revision, feature flags, resolved budgets, initial and final epoch, topology changes, offered/accepted/delivered records and bytes, retries by reason, stalls by partition, p50/p99/p99.9 latency, queue occupancy and residence by shard, watermark progress, max lag, drop counts, quarantine, heal outcomes, producer rejects, CPU, RSS, arena reservations, throughput and retry exhaustion. Include the first causally linked trace and its time base. Do not aggregate all transport failures into delivery errors or hide cold-start drops in the warm-up interval.

## 12. Release gates, rollout and rollback

### 12.1 Pass/fail rules

Separate sustainable-load runs, deliberate overload, and failure injection. A system that refuses every request has zero drops but fails the progress and delivery gates. A system that runs fast by leaving a replica permanently behind also fails.

| Category | Gate |
| --- | --- |
| Correctness, all runs | No acknowledged data lost before contractual expiry, no duplicate acceptance of the same eligible batch, no quorum or journal bypass, no invalid offset spans, no stale ACK advancing a successor, no capacity-induced gap on an active path. All I1–I8 assertions hold. |
| Healthy sustainable RF=3 | Zero final delivery errors, unexpected 45/47/59 responses, downstream drops, quarantines or congestion-induced epoch changes. Positive progress for every partition. All peer lags remain bounded and return to baseline after a burst. |
| RF=1 and RF=2 controls | Proposed starting guardrails: median throughput at least 97% of a matched healthy baseline, p99 no more than 110% at the same offered rate. Quantify baseline noise first; report every outlier and expand repetitions if inconclusive. |
| RF=3 throughput | Establish the highest sustainable load using the rate sweep. Initial target: pass 250k records/s with the original 1 KiB shape and demonstrate the result at 260k. These are targets, not claims. If limited below the target, identify and quantify the constrained service path before calling the performance issue resolved. |
| Deliberate overload | Bounded memory and deadlines, visible retriable backpressure, no uncontrolled epoch churn. Report exhausted client deadlines honestly; do not require impossible zero failures at unlimited offered load. After reducing load, drain backlog without restarting a healthy cluster. |
| Real fault | No silent continuation past a hole. A reachable majority keeps or regains safe progress through the documented failure policy. Loss of quorum never yields a false success. Record detection, isolation, repair and first-success durations separately; verify configured grace and retry budgets. |
| Consumer correctness | No unexplained gaps or stalls. Separate resets justified by SM trim from actual replication loss. Use a sufficiently large retention window or an independent receipt oracle for correctness runs so eviction cannot hide a missing committed record. |
| Resource safety | Frame, byte and pending bounds hold, including documented large-frame exceptions. Quiescent counters reconcile. No growth in waiter tasks, leaked guards, retained old generations or pinned buffers after recovery. |

### 12.2 Release sequence

1. Land observation and fault injection first. Run the existing baseline and isolate the first failing path. Keep the independent producer recovery tests in CI even if drops disappear.
2. Validate physical queue accounting with deterministic tests, then all append paths and both metadata backends. Run `cargo fmt --all -- --check`, `cargo clippy --locked --workspace --all-targets -- -D warnings`, targeted library tests and the applicable integration and harness suites. Include release builds for throughput checks.
3. Canary `fixed` on a disposable workload with verified primary placement. Exercise single- and multi-partition cases, then actual peer failure and recovery. Confirm feature-mode visibility and mixed-version behavior. No global switchover based only on RF=2 loopback results.
4. Expand by workload and host only after the control and RF=3 gates pass. Monitor tail latency, denial rate, unavailability time, memory, consumer lag, seals and sequence errors. Complete a sustained soak covering repeated overload and recovery before widening deployment.
5. Benchmark efficiency changes individually. Enable `adaptive` only if it improves the measured bottleneck relative to `fixed` with no correctness or availability regression. Keep fixed mode supported. Record the chosen production values and remove stale experimental assumptions from this proposal when implemented.

### 12.3 Rollback and stop conditions

Stop the canary on any violated safety invariant, repeated seal loop, unexplained 45/47, loss of a healthy majority, unbounded pending growth or a material control-path regression. Capture the first failing trace before restarting. Reduce offered load and restore peer capacity. Move adaptive mode back to fixed first. If fixed admission itself is unsafe, drain the generation and revert the canary to the previous compatible build under a reduced load that avoids the known lossy path. Never flip a live queue between accounting models with outstanding reservations.

Preserve quorum throughout node replacement. Never restart all Memory replicas together. A rollback cannot reconstruct an already omitted frame; an uncertain path stays fenced until the existing recovery protocol proves it safe. Retain the diagnostic counters and compare them after rollback. Any separately proposed producer-state format change needs its own migration and downgrade plan.

## 13. Alternatives, risks and decisions still open

| Alternative | Decision |
| --- | --- |
| Increase queue bytes or frame count everywhere | Diagnostic control only. It cannot change a sustained service deficit and magnifies pinned memory. |
| Increase connections per peer | May help unrelated streams sharing a shard, not a single hot FIFO. Striping one stream needs an explicit ordering and recovery protocol. |
| Await `send()` under stream ownership | Reject. Risks deadlock, starvation, head-of-line blocking and delayed seal/ACK handling. |
| Publish to the fastest quorum only | Reject as a default. Healthy minority replicas would accumulate holes by design, weakening failover readiness. |
| Require ACKs from all replicas | Reject. Changes availability and still permits transient queue overflow before ACKs arrive. |
| Skip one forward and retry the next | Reject. A later offset or extent cannot restore a missing prefix. Retrying an uncertain write in place requires a separate deduplication and replay contract. |
| Turn 45/47 into request timeouts or disable idempotence | Reject. Misclassifies real fencing and ordering faults and can hide duplicate delivery. |
| Increase arena budget or shorten Memory retention | Addresses another resource. It cannot provide downstream bandwidth and can obscure the failure. |

### Decisions required before enabling production traffic

1. **What actually binds?** Measure frame count, byte capacity, writer scheduling, socket drain and remote apply separately. Use the smallest intervention supported by the evidence.
2. **How is a skipped target fenced for reads and fallback seal evidence?** Require a reviewed transition using current membership semantics. If local exclusion cannot be proven safe, use SM-mediated recovery and document the resulting availability cost before rollout.
3. **Which legal append units cannot be represented in a bounded reservation?** Enumerate maximum encoded sizes and split counts. Demonstrate progress without a partial-result ambiguity or propose a protocol change before enabling those paths.
4. **How are later pipelined requests handled after an earlier transient denial?** Establish ordered retry or a bounded producer barrier across connection changes. Test against the actual Kafka client used in the campaign.
5. **Is an exact producer-state checkpoint required?** Use the truncation and dedup-history tests to decide. Neither selecting the highest-offset snapshot nor increasing the dedup window alone proves correctness.
6. **Which limits should be configurable?** Choose based on measured burst duration, node memory, peer count, fairness and client latency budgets. Changes must be observable and reversible.

The first implementation should make rejection side-effect-free, demonstrate bounded reservations and prove producer-state continuity. Throughput tuning follows those proofs. The desired behavior under a short burst is a temporary reduction in admission, **not an irreversible replication gap followed by an epoch change**.

# Replication flow control for hot partitions

## Overview

**Decision:** absorb short bursts in the existing downstream queue. When a shard remains at or above its soft backlog threshold `k` for `t`, refuse new data until the shard drains. When the next operation cannot fit, refuse it immediately, even during the grace period. Reserve space on every current target **before** appending the data locally.

**Status:** implemented on `feat/flow-control`. This document describes the current implementation. The incident numbers are from the earlier benchmark campaign. Local regression tests cover the admission mechanism; the distributed RF=3 rerun, fault experiments and throughput gates in sections 10–11 are still outstanding.

| Quick reference | Current behavior |
| --- | --- |
| Scope | One `(secondary address, connection shard)` on the primary Extent Node (EN). Streams sharing a shard share its pressure. |
| Soft threshold `k` | At least 8 MiB charged **or** at least 1,024 occupied frame slots. |
| Grace `t` | 10 ms continuously high, observed on reservation and release. No sleep or periodic gate task. |
| Resume | At most 4 MiB **and** at most 512 frames. |
| Capacity | 4,096 channel slots and normally 32 MiB per shard. An idle shard can accept one oversize operation. |
| Temporary denial | `ResourceExhausted`, mapped to Kafka `REQUEST_TIMED_OUT` (7). No new wait queue. |
| Permanently closed writer | `SealRequired` on the append error path. A TCP reconnect with an open channel is different. |
| Commit rule | Unchanged. Admission reserves local queue space, not a replica acknowledgement. |

For a production symptom start with section 8. For a change to forwarding or rollover use sections 4–6 and the review checklist in section 12. For benchmark sizing use sections 2 and 10.

Related designs: [pipeline](pipeline.md), [Memory arena optimization](memory-optimization-strategy.md), [Memory retention](memory-retention.md), [Kafka idempotent producers](kafka-idempotent-producer.md), [epoch transitions](explicit-epoch-state-machine.md), [force seal and repair](stream-force-seal-repair.md), [JournalS3](storage-class-journal-s3.md), [Kafka broker](unified-broker-kafka.md).

## 1. Motivation and failure evidence

### 1.1 The failing shape

One busy Kafka partition concentrates writes, live reads and replica forwarding on one primary. It can overload a downstream path even if the node has free arena capacity and other nodes are mostly idle. The problem is how to react **before the first missing replication frame**, not how to tolerate a broken prefix after the fact.

| Memory workload | Produce records/s | Final delivery failures | Reported forwarding and epoch behavior |
| --- | ---: | ---: | --- |
| `memory-rf1-t1-p1` | 426,899 | 0 | No replication, no epoch seals |
| `memory-rf2-t1-p1` | 361,756 | 0 | No downstream drops or epoch seals |
| `memory-rf3-t1-p1`, first run | 257,121 | 225 | Drops and repeated epoch seals |
| `memory-rf3-t1-p1`, rerun | 262,041 | 435 | First drop within seven seconds; reached epoch 27 in 300 s |
| `memory-rf3-t1-p5` | Not reported | 60 | Mostly Kafka code 45; spreading the load reduced but did not remove the symptom |

The rerun logged `7099 similar drops suppressed`. The former log limiter aggregated events per stream over roughly one second, across targets and frame types. It did not report one atomic burst of 7,099 records. The first sequence gap was observed at 20:16:44, about four seconds after the first observed drop. Brokers counted 547 code 45 and 29 code 47 responses. A broker response, a replication frame, a Kafka batch and a final producer delivery are different units. Do not expect those counters to sum to 435. Reaching epoch 27 is also not a count of 27 distinct seal operations.

The consumer reported no errors or stalls. Memory skips also occurred in lower-RF controls. Track committed retention expiration separately from an unexpected gap in a retained range. A healthy consumer alone does not prove that an acknowledged batch survived a handoff.

### 1.2 Why RF=3 differs from RF=2

The primary must replicate in order to each configured secondary. In the ordinary majority path, `ReplicaInfo::required_secondary_acks()` returns `floor(RF / 2)`. The local primary supplies the other vote. Additional journal and epoch conditions still apply.

| RF | Secondary paths | Secondary ACKs needed | Consequence |
| ---: | ---: | ---: | --- |
| 1 | 0 | 0 | No downstream capacity to reserve. Local durability rules still apply. |
| 2 | 1 | 1 | A slow peer eventually slows client completions. Already pipelined writes can still create a burst. |
| 3 | 2 | 1 | The fast secondary can keep quorum moving while the other accumulates backlog. |
| 5 | 4 | 2 | Two slower paths can fall behind independently. A node-wide average can hide both. |

```text
                         ┌─ FIFO to A ─► secondary A ─► watermark A ─┐
producer ─► primary EN ──┤                                           ├─► AckQueue
                         └─ FIFO to B ─► secondary B ─► watermark B ─┘
             │                                                         │
             └─ live Fetch responses share host egress                  └─► client ACK
```

Before this change, `send_frame_to_all()` attempted nonblocking sends independently after local work. Suppose A accepted the frame for range `[100,110)` and B's queue was full. If B later received `[110,120)`, it could not infer the missing records. Correctly rejecting that gap could quarantine B for the epoch. A subsequent `ForwardInitExtent` did not repair it. Healing or another seal trigger could then change the route while idempotent producer requests were in flight.

The new decision happens earlier: if either target cannot reserve the work, neither receives the new data and the denied append does not consume its offsets. This eliminates a specific **capacity failure**. It does not make socket delivery transactional or prove why every epoch changed. Capture the first missing range, affected peer and actual seal initiator before attributing later client errors to one cause.

### 1.3 What comes from Pangu, and what does not

[Li et al., FAST ’23, §3.3, Chasing, Figure 4](../papers/fast23-li-qiang_more.pdf#page=7) describes an empirical delay and an unfinished-work threshold. Pangu can acknowledge after `MinCopy` writes, retain client data for a short interval, then retry a small unfinished suffix or stop appending to a lagging chunk and ask the masters to restore replication. The paper's example uses three copies and a minimum of two.

Lake Stream borrows only the distinction between **short jitter and sustained backlog**. Our clock starts when local shard occupancy crosses a threshold, not when the client receives a quorum ACK. We do not retain a post-ACK client copy, replay missing writes, add a durability vote, isolate a peer locally, or change how Stream Manager (SM) resolves an epoch. The particular 10 ms and 8 MiB settings are Lake Stream trial values, not measurements from the paper.

## 2. Capacity model and the 5 Gbps question

### 2.1 Count physical host traffic

Use decimal Gbps for the network (`10^9` bits/s) and binary KiB/MiB for payload and buffers. Let `r` be successful logical records/s, `s` payload bytes/record, `n` remote secondaries and `f` the ratio of additional remote Fetch payload leaving the primary host to produce payload. For a steady, uncompressed, gap-free stream:

```text
logical payload          = r × s                            bytes/s
replication TX demand    = 8 × r × s × n                    bits/s
primary TX demand        ≈ 8 × r × s × (n + f) + other TX   bits/s
payload-only rate bound  = outbound limit / (8 × s × (n + f))
```

For the rerun, assume `r = 262,041`, `s = 1,024`, two remote secondaries, and a 5 Gbps **outbound** allowance. The primary serves live consumer reads. The [broker storage path](../../components/broker-core/src/storage.rs) uses [bounded reads](../../components/client/src/cluster/read.rs) for which mutable extents are read from the primary. Count each crossing of the physical NIC once. If the broker is on the primary, its response to the remote consumer still uses that NIC even when the EN-to-broker hop is local.

| Traffic or remaining capacity | Calculation | Result |
| --- | --- | ---: |
| Logical input | `262041 × 1024` | 255.9 MiB/s |
| Produce ingress if remote | `8 × input` | 2.147 Gbps RX |
| Two complete replica streams | `2 × 8 × input` | 4.293 Gbps TX |
| Remaining outbound headroom | `5 Gbps − replica TX` | 0.707 Gbps, or 84.25 MiB/s |
| Replicas plus one full-rate remote Fetch | `3 × 8 × input` | 6.440 Gbps TX |
| Maximum extra remote Fetch fraction before overhead | `5e9 / (8 × input) − 2` | 32.9% |

These are **offered traffic estimates**, not observed NIC counters. The 6.44 Gbps calculation explains why the intended workload may not fit. It does not imply a 5 Gbps NIC transmitted 6.44 Gbps. Actual delivered bytes can be lower when a peer is behind, not all records are fetched, sealed reads go elsewhere, or the physical placement changes. Retransmissions, wire headers, other co-located services and extra client traffic can increase demand. Check compression, packet-rate limits, sustained versus burst allowance and whether the provider counts each direction independently. Do not add RX and TX against a full-duplex per-direction cap.

| Case at 1 KiB, two remote replicas | Payload TX multiplier | 5 Gbps payload-only ceiling |
| --- | ---: | ---: |
| Produce only | 2.0 | 305,176 records/s |
| Remote Fetch at half produce rate | 2.5 | 244,141 records/s |
| Full-rate remote Fetch | 3.0 | 203,451 records/s |
| Full-rate remote Fetch with 15% bandwidth margin | 3.0 | 172,933 records/s |

The [archived cloud results](../testing/profiling-history.md) describe an earlier asymmetric single-flow problem and a separate 5 Gbps multi-partition S3 run (§10.3). They motivate measuring both per-peer and aggregate capacity. They are not measurements of this RF=3 rerun. **Queue saturation was observed; provider QoS throttling was not established.**

### 2.2 How quickly a queue fills

For constant arrival rate `a`, drain rate `d` and free capacity `h`, time to fill is `h / (a − d)` when arrivals exceed service. Calculate it separately in frames and bytes. Use the earlier bound. An initially empty 32 MiB budget receiving 256 MiB/s fills as follows:

| Drain rate | Backlog growth | Time to 8 MiB | Time to 32 MiB without admission |
| ---: | ---: | ---: | ---: |
| 255 MiB/s | 1 MiB/s | 8 s | 32 s |
| 251 MiB/s | 5 MiB/s | 1.6 s | 6.4 s |
| 240 MiB/s | 16 MiB/s | 500 ms | 2 s |
| 0 | 256 MiB/s | 31.25 ms | 125 ms |

A full pause of 10 ms adds 2.56 MiB at that arrival rate. The grace period begins **after crossing** the soft mark. With a byte-bound empty queue and no drain, throttling would be observed around 41.25 ms, not at 10 ms. With one 1 KiB per frame, the frame soft limit is reached at 3.91 ms and hard capacity at 15.63 ms. The gate has very little room in that case. With 64 KiB frames, only 512 frames fill the 32 MiB budget. At about 8 KiB per frame, both limits coincide. A Kafka record is not necessarily a replication frame.

After a pause, the queue drains only if service exceeds admitted work. For example, 12.8 MiB of backlog at 320 MiB/s service and 256 MiB/s incoming traffic takes about 200 ms to clear. A bigger queue delays saturation; it cannot correct a persistent deficit.

### 2.3 Empirical tuning, not a BDP controller

Bandwidth-delay product (BDP) estimates how many bytes need to be in flight to fill a link. At a nominal 5 Gbps and a baseline 0.15 ms RTT, one BDP is 93,750 bytes (91.6 KiB). The 8 MiB threshold is roughly 89 such BDPs. This is a useful scale comparison, **not** the computation used by the gate. The host rate is shared, individual paths differ, and our accounting covers queued work and the current socket write, not just TCP bytes in flight.

Both `t` and `k` remain **empirical constants**. Do not increase the threshold automatically when RTT rises under congestion. Measure short pauses, queue peaks, service time and retry cost. Buffer enough ordinary jitter to avoid unnecessary retries, but retain headroom for bursts and required controls. The 8 MiB threshold is unrelated to an extent's initial arena capacity even where the numbers happen to match.

## 3. Scope and invariants

| Invariant | What a change must preserve |
| --- | --- |
| Admission precedes mutation | A capacity denial for a new data unit must not consume its offsets, advance its producer sequence, publish its new timestamp, or consume the one-shot init marker. No peer gets that denied data. |
| Complete fan-out | Reserve the whole planned unit on all current targets before publishing any of it. A partial reservation failure refunds the earlier targets. Never skip one peer and send a later suffix. |
| Bounded ownership | Unused slots and bytes return on drop. Published bytes remain charged while the writer holds them. Account for controls and the documented empty-shard exception. |
| Ordered controls | Required initialization precedes dependent data. Checksums cover the correct extent and precede dependent rollover work. Pressure does not excuse a missing prefix. |
| Separate commit decision | A permit, enqueue, syscall or empty queue is not a watermark. Quorum, epoch fencing and local journal durability remain authoritative. |
| No waiting for capacity under ownership | The writer can briefly contend on the shard accounting mutex. It does not sleep, await network I/O, or hold that mutex across a channel send, another shard lock or an await. |
| Explicit uncertainty | After local acceptance, a transport or journal fault is not equivalent to a clean queue rejection. Preserve existing timeout, deduplication, quarantine and recovery rules. |

The admission unit is a new append, a coalesced forwarding group, or the new suffix of a bounded native request. It is **not** an entire client session. A previous group may have succeeded, or a rollover may already have sealed an old extent before a new reservation fails. A refusal does not roll back committed history. The mechanism adds neither a post-ACK replay buffer nor a durable transaction spanning recipients.

[Memory arena admission](memory-optimization-strategy.md) and downstream admission protect different resources. Arena reservations track full allocated capacity; downstream charges track queued or writer-held work. A small `Bytes` slice can pin a large backing arena. Never add the two metrics to estimate RSS, or infer that free arena capacity means free replication slots. The same downstream logic applies to replicated Memory, S3 and JournalS3 streams.

## 4. Per-shard pressure state machine

### 4.1 State and thresholds

[DownstreamPool](../../components/extent-node/src/downstream.rs) maps a stream to `stream_id % conns_per_peer` separately for each secondary address. The default is four connections per peer, with a minimum of one. For four shards, streams 1 and 5 share shard 1 if they target the same peer. `get_or_create_sender()` creates the writer lazily and registration caches sender handles in the stream view. Clones share the same `ShardAccounting` and channel; there is no separate budget per handle.

[Admission](../../components/extent-node/src/downstream/admission.rs) stores charged bytes and a slow-path bit in one cache-line-aligned `AtomicU64` (`ShardAccounting::packed_bytes`, bits `0..62` = bytes, bit `63` = `SLOW_PATH_BIT`), keeps monotonic `denials` and `dropped` counters in relaxed `AtomicU64`s, samples occupied slots on both sender and receiver as `max_capacity() - capacity()` (including unpublished permits), and guards `high_since` and `throttled` under a cold-path `parking_lot::Mutex<PressureState>` entered only when pressure is active or an operation crosses a threshold. Define:

```text
high = bytes >= 8 MiB OR  frames >= 1,024
low  = bytes <= 4 MiB AND frames <=   512
mid  = neither high nor low
```

There is one continuous high interval for the OR condition. If the frame threshold takes over while bytes are still high, no new grace starts. Equality counts at both boundaries. A single big request can put the shard into the grace state; the soft threshold is not a new maximum legal request size.

| Prior state | Observation | State after observation | New data |
| --- | --- | --- | --- |
| Open | Low or mid | Open, no timestamp | Allowed if hard capacity fits |
| Open | High | Record `high_since = now` | Allowed if hard capacity fits |
| Grace | High for less than 10 ms | Keep original timestamp | Allowed if hard capacity fits |
| Grace | Mid before 10 ms | Clear timestamp, return to open | Allowed if hard capacity fits |
| Grace | First observation at or after 10 ms is high or mid | Latch `throttled` | Refuse |
| Grace | Low at any time | Clear timestamp, return to open | Allowed if hard capacity fits |
| Throttled | High or mid | Stay throttled | Refuse |
| Throttled | Low | Clear timestamp and latch | Allowed if hard capacity fits |

The low-water requirement applies **after** the latch trips. An unthrottled 9 ms burst that drains to 6 MiB and 700 frames resets the timer. A throttled shard at exactly the same occupancy remains closed. This distinction prevents short bursts being accumulated into a fictitious continuous stall and prevents a sustained overload oscillating at the high threshold.

### 4.2 Event-driven clock

`PressureState::observe_if_needed()` reads the monotonic clock when tracking a high interval or reaching a high mark. Slow reservations check pressure before admitting new data and after adding the charge. `ShardAccounting::release()` uses a CAS loop while healthy. A tracked refund takes the pressure mutex, reasserts the gate and evaluates the post-refund byte balance and current slot count before publishing the new balance. No blocking mutex spans an asynchronous receive or socket write.

Tokio can restore a slot before the writer reports a drain. The first observer (writer, producer or metrics reader) uses `high_since` to settle the preceding interval even if the current sample is already mid-range. A mid-range observation before 10 ms cancels grace; at or after 10 ms it latches. A low sample clears both states immediately. This uses observation time: a physical drop just before the deadline first seen just after it is treated conservatively. Do not reconstruct a previous count by adding one to a later sample. See [Astra R6–R7](../archive/flow-control-issues-astra.md#follow-up-review-of-5a48fb4-parent-220a574) for both failing schedules.

There is no timer that wakes exactly at 10 ms. An attempt that cannot obtain Tokio slots can fail without refreshing the clock. `DownstreamPool::stats()` calls `ShardAccounting::snapshot()`, which can refresh an existing grace interval and latch a stalled shard even without a new reservation. A scrape is an observation, not a periodic enforcement mechanism; short hard-cap denials may leave no sampled latch. Control reservations bypass the soft latch but not channel capacity or ordinary byte accounting.

### 4.3 Worked timelines

| Time from crossing | Charged bytes | Frames | Decision |
| ---: | ---: | ---: | --- |
| 0 ms | 8.0 MiB | 200 | Start grace. |
| 6 ms | 9.0 MiB | 300 | Continue; elapsed time is still 6 ms. |
| 11 ms | 9.0 MiB | 300 | Next admission observes sustained pressure and refuses data. |
| 14 ms | 5.0 MiB | 450 | Still throttled because bytes exceed the low mark. |
| 17 ms | 4.0 MiB | 512 | Both low marks met. Reopen. |

Hard-limit contrast: 4,095 occupied slots leave just one. A new extent requiring init plus data needs two slots, so it is refused even at 1 ms of grace. After admission succeeds, a competing stream cannot steal the two reserved slots.

## 5. Capacity reservation and ownership

### 5.1 From check-and-send to reserve-and-publish

The logical check has two parts: can the complete operation fit, and may this shard admit new data? Observing the queue length cannot guarantee either answer for a later enqueue. Two unrelated writer turns can compete for the last slot on the same shard. The following is the execution sequence, not a new RPC.

```text
stream owner: validate role, sequence, payload and new suffix
    │
    ├─ duplicate only ───────► existing duplicate / quorum behavior
    │
    └─ new work ─────────────► cost: slots and bytes, including controls
                                 │
              reserve A ──► reserve B ──► ... all current targets
                                 │                     │
                           any refusal                 success
                                 │                     │
                       drop earlier tickets       local write and
                       no new data published      existing journal / ACK setup
                                                       │
                                             forward_reserved(init?, data)
                                                       │
                                         peer FIFO → writer → writev → TCP
                                                       │
                                    secondary apply → watermark → AckQueue
```

1. `Fanout::reserve()` visits current targets. Each `DownstreamSender::reserve()` first calls `try_reserve_many(frames)`. This either owns the requested channel slots immediately or reports `Full` / `Closed`. No sender waits while retaining a permit on a different shard.
2. On the **healthy fast path** (`occupied_frames < 1,024`, `SLOW_PATH_BIT == 0`, and `bytes + req_bytes < min(8 MiB, max_bytes + 1)`), `DownstreamSender::reserve()` updates `packed_bytes` with a lock-free CAS loop — zero mutex locks and zero `Instant::now()` calls. Otherwise it acquires `pressure` mutex, sets `SLOW_PATH_BIT` (preventing concurrent fast-path CAS from bypassing the check), refreshes the clock, verifies the byte limit and soft latch, and adds the charge before returning a `Ticket`. On rejection the local permit iterator returns the slots and the denying shard increments `denials`.
3. A `Fanout` stores its tickets in `SmallVec<[Ticket; 2]>`, covering ordinary RF=3 inline. If a later target fails, dropping the partially built fan-out refunds all earlier tickets. Other streams may briefly see a provisional charge. The all-or-none property is about **publishing new data on a capacity miss**, not making all counters change at the same instant.
4. Only after a successful reservation does the writer proceed with the protected mutation. Existing storage validation and journal reservations may also fail. Dropping a ticket refunds the balance, not already published work. There is no new way to undo a write after the commit point.
5. `Fanout::send()` consumes a reserved slot and the actual frame charge per target. It clones the frame for all but the final target and moves the original to that target into an `Arc`-free `QueuedFrame { frame, bytes }` (zero per-frame refcount RMWs on the accounting cache line). There is no second fallible capacity check. A missing slot or insufficient byte balance violates an internal assertion; it is not a routine backpressure response. Keep the estimator and emitted frames in sync.

### 5.2 Bookkeeping across the socket boundary

Each frame costs `max(payload_length, 64)` bytes. This is an accounting weight, not an estimate of encoded wire size. Metadata-only frames count for 64 bytes and one slot. Compute the minimum **per emitted frame**: two separate 8-byte payloads cost 128 bytes, not 64. A single coalesced frame is charged once for its actual payload, including any universal entry headers.

| Owner | Frame accounting | Byte accounting | Release event |
| --- | --- | --- | --- |
| Unpublished ticket | Slots held by Tokio permits (`max_capacity - capacity`) | Estimated total in `packed_bytes` | Drop returns unused Tokio permits and releases unused byte balance, including an overestimate. |
| `QueuedFrame` | One Tokio channel slot per published frame | Actual payload weight (no `Arc` or `Drop` per frame) | Dequeue immediately restores the Tokio channel slot; `DownstreamReceiver::drop` drains and refunds any unread items in one bulk pass. |
| Socket writer | `WriteBatchGuard::collect` observes capacity after Tokio restores slots; `len()` would miss held permits. | The guard holds the accumulated bytes for up to 256 frames. | On completion, error or cancellation, `Drop` refunds once, sampling current slot occupancy on the slow path. |
| TCP / secondary | No shard slot | No queue charge after writer release | Only a validated watermark can advance replica ACK progress. |

At a stable observation point, charged bytes equal outstanding ticket balances plus queued payload weights plus writer-held weights. The accounting lock does not span the network. Slot reservation and usage bookkeeping are separate steps, so a sampled frame gauge need not exactly equal physical channel occupancy during a concurrent operation. A low frame count with a high byte count can be normal while a large `writev` is in progress.

### 5.3 Exceptional sizes

The ordinary limit is 32 MiB per shard. The sender checks the residual byte budget when a charge already exists. An empty shard may admit a larger reservation so a legal large forward, including its required init, does not wait forever. The charge is the real amount, not clamped at 32 MiB. The `saturating_sub` check prevents additional positive charges while over budget. Frame limits and input validation still apply. Do not interpret a byte gauge above the nominal budget as conclusive evidence of a leak.

The empty-shard exception applies at reservation granularity. Application payload limits, the RPC wire limit, extent capacity and the shard budget are distinct boundaries.

## 6. Integration with the append and seal pipeline

### 6.1 Where the reservation is made

The following links refer to the primary EN sources. Each producer-facing request can yield one or several forwarding units. The correct cost is based on newly emitted data, not the count in the original client request.

| Path | Plan and reserve | Mutation and failure boundary |
| --- | --- | --- |
| [Single append](../../components/extent-node/src/store/append.rs) | Check role (`Copy` `PrimaryWriteReplica`), span, sequence, maximum extent/RPC size (`max_cap` before journal), and journal needs. Skip admission on empty target lists; otherwise reserve for the payload and any first-init control. | Reservation precedes the data timestamp and local write. A miss returns an error, not `ExtentFull`. A genuine extent-full result follows the rollover path and estimates again. |
| [Grouped incoming frames](../../components/extent-node/src/store/append/append_batch_inner.rs) | Coalesces same-stream/same-epoch `Append`s — including sequenced idempotent Kafka batches via a per-turn `ProducerBatchOverlay`. At the first eligible new entry, estimate remaining valid framed payload (`<= max_cap`) for one `ForwardBatch`. | Keep one reservation for the writer turn and preserve FIFO response ordering across committed entries, in-turn duplicates, and errors. Reject the unaccepted suffix together on denial so later requests do not overtake the refused head. |
| [Drained follower jobs](../../components/extent-node/src/store/append/drain.rs) | Coalesces eligible same-epoch single appends (including sequenced jobs via `ProducerBatchOverlay`) within existing job-count, wire-size, and `offset_span` bounds, accumulating valid framed bytes in one pass during run formation. | Same denied-suffix rule and FIFO response ordering. Follower response ownership and drain completion are unchanged. A rejected run must not strand the stream's `in_flight` ownership. |
| [Raw append batch](../../components/extent-node/src/store/append/raw_batch.rs) | Validate framing and entry sizes. Plan producer sequences. For a contiguous duplicate prefix, charge only `eff_payload` and forward the corresponding sequence suffix. | Reserve before `append_entries_batch_prevalidated()`. Preserve response offsets for accepted duplicates. A fully duplicate request does not need fresh downstream capacity. |
| [Autonomous rollover](../../components/extent-node/src/store/append/rollover.rs) | Reserve the checksum and any required first init before changing extent state. Control work bypasses the soft gate only. | `SealOutcome::DownstreamBusy` means no seal happened for this attempt. Do not dispatch it as a completed seal or confuse it with `SealedOnly`. |

A grouped reservation can overestimate actual bytes if some entries are invalid, duplicate, or move to a later extent. Its unused balance is returned. This favors a simple bound over perfect utilization. It can refuse a group when a smaller constituent operation would have fit. A rejected suffix is local to this group; the implementation is not a cross-connection Kafka retry scheduler.

For JournalS3, sequence metadata belongs to each journal chunk, not the entire writer turn. `visit_journal_chunks` omits the vector for an unsequenced chunk and retains one positional slot per entry in a mixed chunk. Raw-batch admission and encoding use the same chunk boundaries; a coalesced single entry must fit a fresh chunk at exactly its standalone reserved size. See the [Astra regression report](../archive/flow-control-issues-astra.md) for boundary examples.

### 6.2 Initialization and extent ordering

`Extent::needs_init_forward()` is a non-destructive read of the one-shot marker. `StreamView::reserve_forward()` also budgets an init if a deferred successor may be resumed. `Stream::forward_reserved()` builds initialization with the actual extent parameters, consumes `take_init_forward()` where required, then sends the event through the same fan-out. If SM eagerly initialized the first extent on the secondaries, that marker may already be clear. Do not require every extent to emit an init when one is not needed.

```text
first registered extent: data ... data → checksum(old)
next extent:             init(new) → data(new) ... data(new) → checksum(new)
```

Example: each target channel has two slots. The old checksum occupies one. The new extent needs two free slots for init and data. Refuse this append without consuming the init marker. Once the checksum drains, retry sends the init followed by the original data at the expected offset. Never send the init to A and then discover that B has no room for the record.

### 6.3 Whole-unit admission

A native request with 40- and 60-byte payloads needs 132 framed bytes. If the stream maximum is 100 bytes, reject it before rollover. If only the current extent is too small, roll over once to a successor of at least 132 bytes. Reserve one `ForwardBatch` plus any required init; the old seal has separate control admission. See [single-extent appends](record-batch-no-split.md).

### 6.4 Autonomous rollover versus terminal seal

The [rollover implementation](../../components/extent-node/src/store/append/rollover.rs) deliberately treats two situations differently:

- **Autonomous rollover:** `seal_and_create_on_stream()` calculates the control count, clones the sender handles and drops the view before sealing. The same operation uses the reservation to send the checksum. If no control space is available, `DownstreamBusy` is returned before seal mutation. A subsequent `SealedOnly` means the old extent actually sealed but no successor was available, a different recovery path.
- **Terminal seal or shutdown:** the old epoch must be fenced even if the channel is unusable. `send_forward_checksum()` attempts an all-target reservation for the already sealed extent. On failure it logs `terminal checksum unavailable` and increments the control-drop count on every target in that fan-out. Unlike normal admission there is no later data suffix in that epoch. The gate does **not** guarantee terminal checksum delivery.

Why drop the view? A `StreamView` references readable extents. If it survives across eviction it can keep the old arena alive and make `can_recycle()` fail. That can prevent rollover when the budget fits exactly the active and spare arenas. Retain sender handles, not retired arena references, when control tickets must span a rollover. The exact-budget regression test in section 9 guards this interaction.

## 7. Error contract, availability and producer state

### 7.1 Do not turn queue pressure into a seal request

| Situation | Current result | What to check |
| --- | --- | --- |
| Open writer, no slot, insufficient residual bytes, or latched pressure | `ResourceExhausted` with `downstream replication backpressure`; Kafka maps to `REQUEST_TIMED_OUT` (7). | No new data from the refused unit. Allow existing work to drain. Client retries still have a delivery deadline. |
| Failed admission and a cached sender is closed | `SealRequired` with `downstream writer closed`. The cluster client refreshes the route or requests a seal. If surfaced to Kafka, the mapping is `NOT_LEADER_OR_FOLLOWER` (6). | A dead writer cannot consume the old channel. Do not keep retrying it as if its queue were merely full. |
| TCP session is reconnecting but the writer channel remains open | Data can be buffered within the same bounds. A full channel still gives transient backpressure. | Inspect connection failures, writer drain and watermark progress. The gate does not test remote liveness. |
| Explicit native request exceeds the extent or RPC capacity | `PayloadTooLarge`; Kafka `RECORD_LIST_TOO_LARGE` (18). | Reduce the request or review extent sizing. The soft timer cannot change a hard representability limit. |
| Quorum or journal condition not satisfied after acceptance | Existing ACK timeout and recovery rules. | Never infer that the record was absent merely because its response timed out. |
| Stale epoch, invalid sequence or malformed input | Existing validation and fencing rules. | Inspect the actual error and original order; do not translate all failures to congestion. |

`admission_failure()` checks whether **any** cached sender is closed when constructing the error. An observed full shard and a concurrently closed writer may therefore result in `SealRequired`. `DownstreamSendError::Full` itself combines hard byte pressure, hard frame pressure and the soft latch. The exported denial counter does not identify which one fired.

See [primary append errors](../../components/extent-node/src/store/append.rs), [cluster client retry handling](../../components/client/src/cluster/append.rs) and [Kafka error translation](../../components/protocol-kafka/src/error_codes.rs).

### 7.2 Admission can stop before quorum is lost

The distinction between **all-target admission** and **majority completion** matters operationally. An RF=3 primary with a reachable majority can finish previously admitted work, yet new writes can be denied indefinitely if the third path never drains and recovery does not change it. The admission policy does not remove that target or count it as acknowledged. Treat a permanent stall in this situation as a release blocker, not as a successful demonstration of quorum availability.

[The ACK queue](../../components/extent-node/src/ack_queue.rs) checks stalled minority secondaries only when there are more secondary targets than required ACKs and a quorum frontier is available. It tracks peers behind that frontier whose watermark makes no progress over the grace interval. A slow but advancing peer can reset this observation. A shared shard may also block the first write of a stream before that stream ever has a measurable lag. Queue pressure and replica health are not interchangeable signals.

[SM healing](../../components/stream-manager/src/store/heal_replica.rs) retains its existing epoch, identity, liveness, spare-node and reachability checks. Depending on evidence it may replace a replica, advance the epoch, or decline to act. A reconnect does not establish which part of a partially written batch the receiver applied. Subsequent gap and checksum validation remain necessary. No new same-epoch replay or dynamic membership mechanism was added.

| Time setting | Default | Purpose |
| --- | ---: | --- |
| `JITTER_GRACE` | 10 ms | Local continuous high backlog before refusing new data. |
| `replication_timeout_ms` | 500 ms | Existing wait for replication quorum, not the soft queue timer. |
| `secondary_heal_grace_secs` | 5 s | Existing minority no-progress detection. Zero disables proactive detection. |
| `backpressure_failover_grace_secs` | 10 s | Existing sealed-only successor pressure before failover escalation, not a general timer on downstream denials. |

The latter three defaults are in [common configuration](../../components/common/src/config.rs); confirm actual runtime overrides. The local `t` and `k` constants are not broker, SM or EN configuration keys. Increasing a producer deadline cannot make a sustained bandwidth deficit disappear.

### 7.3 Diagnosing Kafka codes 45, 47 and 59

A **stream epoch** fences EN ownership. A **Kafka producer epoch** fences a producer identity. Changing one does not inherently change the other. `OUT_OF_ORDER_SEQUENCE_NUMBER` (45) may indicate a genuine gap or an epoch bump with a nonzero sequence. `INVALID_PRODUCER_EPOCH` (47) may reflect a delayed request from an older producer. `UNKNOWN_PRODUCER_ID` (59) can occur when the producer has no retained history and submits a nonzero sequence.

For a failure trace, identify the first divergent producer request, not the largest error count. Compare its producer ID, producer epoch, base and last sequence, offset span, request attempt and stream epoch with the primary's expected sequence and duplicate window. Check whether an earlier refused request was retried after later pipelined work. Never retry by inventing a fresh sequence for a batch whose result is ambiguous.

When a seal occurs, compare the resolved exclusive end `E` with the state installed by the successor. For example, if an individual producer wrote through sequence 109 locally but the chosen prefix includes only through 104, the next valid new sequence is 105. That example assumes one record per batch and no wrap; logical offsets are not generally producer sequences. A snapshot containing only later batches may have no surviving entry after truncation. Test more than five discarded batches and an uncommitted producer epoch bump. Do not conclude this happened in the incident without evidence.

Trace [producer validation and truncation](../../components/common/src/producer_state.rs), [primary seal](../../components/extent-node/src/store/seal.rs), [SM seal resolution](../../components/stream-manager/src/store/seal_resolution.rs) and [registration](../../components/extent-node/src/store/register.rs). Verify the resolved prefix, duplicate offsets and restored next sequence on both metadata backends. This change does not alter the persisted producer-state format or resolve every retry race.

## 8. Metrics and incident runbook

### 8.1 What is actually exported

`DownstreamPool::stats()` walks active writer handles and samples healthy shards atomically. For tracked pressure it refreshes the latch under the pressure mutex. Frame and byte samples are not one atomic snapshot. The store exports a resource snapshot through [Prometheus](../../components/extent-node/src/metrics/prometheus.rs) and [OTLP](../../components/extent-node/src/metrics/otlp.rs). Values below refer to a single EN, not the cluster. They do not include a stream or producer label.

| Metric | Interpretation | Common mistake |
| --- | --- | --- |
| `en_downstream_denials_total` | Sum of rejected shard reservation attempts across active handles, including unavailable slots, latch, byte limit and closed channel. | One failed fan-out can reject many client requests. A request rejected before attempting reservation is not counted here. |
| `en_downstream_throttled_shards` | Number of active shards throttled at observation time. | Zero does not exclude short hard-cap failures. A scrape can latch an elapsed grace interval. |
| `en_downstream_max_shard_frames` | Largest sampled frame occupancy among shards, including reservations. | Not a historical high-water mark or logical record count. |
| `en_downstream_max_shard_bytes` | Largest sampled charged bytes on one shard. | The maximum frame count and byte count need not come from the same shard. |
| `en_memory_downstream_queued_bytes` | Sum of charged bytes, including provisional balances and writer-held charges. | Not the exact number of bytes still in the Tokio channel or TCP send buffer. |
| `en_memory_downstream_budget_bytes` | Sum of nominal byte limits across active writer handles. | A low aggregate ratio can coexist with a full individual shard. |
| `en_downstream_active_shards` | Number of active writer handles in the pool. | Not the number of streams or healthy TCP sessions. |
| `en_downstream_dropped_frames_total` | In this revision the explicit increment occurs on failed terminal checksum fan-out, once per targeted sender. | Not a count of admission denials, socket losses, or final Kafka delivery failures. Pre-change dashboards used it for a different forwarding behavior. |
| `en_streams_quarantined`, `en_ack_timeouts_total` | Secondary gap/integrity state and expired primary pending ACKs respectively. | Do not treat a pre-append refusal as a quorum timeout simply because both can surface as code 7. |
| `en_secondary_heals_triggered_total`, `en_secondary_heals_ok_total` | Existing proactive heal dispatches and successful heals. | A heal request is not equivalent to a completed epoch transition. |

Because counters are summed from current writer handles, replacement of a handle can remove its accumulated value. Account for resets and writer churn when comparing intervals. Totals are not an atomic snapshot across all shards. There is no built-in histogram of queue residence, duration over `k`, or breakdown of denials by reason at this revision. Use scoped tracing or proposed follow-up instrumentation when those distinctions matter. Do not add unbounded labels for streams, addresses, epochs or producer IDs.

### 8.2 Starting queries

These PromQL examples assume the existing metric names and one scrape target per EN. Keep instance labels visible. The first query is attempts per second; the others show the highest **sampled** utilization in a minute, as a fraction of default capacity.

```promql
rate(en_downstream_denials_total[1m])
max_over_time(en_downstream_max_shard_bytes[1m]) / 33554432
max_over_time(en_downstream_max_shard_frames[1m]) / 4096
max_over_time(en_downstream_throttled_shards[1m])
increase(en_downstream_dropped_frames_total[5m])
```

Ordinary scrapes will miss millisecond-scale events. For reproduction, record local transitions with monotonic timestamps and aggregate short-interval NIC counters. Align host timelines using measured clock uncertainty. A 100 ms sample can reveal a trend but cannot prove that a threshold was continuously high for 10 ms.

### 8.3 Diagnose the first failure

1. **Establish the timeline.** Record revision, placement, peer addresses, shard index, EN incarnation, topic/partition, stream epoch, current extent and producer configuration. Separate warm-up, measurement, teardown and recovery. Track mapping changes across seals.
2. **Find the first refusal, not just the last error.** Compare frames, bytes, latch state and `denials` on the primary with secondary watermarks. Identify which peer/shard first stopped draining. If aggregate metrics are insufficient, add bounded sampled traces at the failed reservation and writer completion. Include cause, requested cost, occupancy, oldest outstanding age and peer index. Do not log payloads.
3. **Measure the constrained service.** Compare primary interface TX and PPS to actual instance quotas, cloud shaping or drop counters, per-socket send backlog, retransmissions, CPU run queues, writer scheduling and secondary apply time. Collect an interval before the first denial and through recovery. Host averages alone cannot distinguish a hot writer thread from a congested NIC.
4. **Classify the consequence.** For every epoch change record initiator, trigger, replica identities, old/new epochs, local end, resolved end and watermark progress. A routine extent seal is not an SM epoch change. If quarantine occurred, find the first unexpected byte position or offset, not just the later ignored init.
5. **Reconcile delivery.** For a rejected producer sequence use section 7.3. Correlate final deliveries, retried attempts, broker responses, queue denials, actual lost controls and consumer checks. Backpressure can be operating correctly while the offered load still exceeds the delivery deadline.

| Symptom | Likely explanation to investigate | Next discriminating measurement |
| --- | --- | --- |
| Denials rise with no soft latch | Short hard-cap burst, large plan, closed sender, or missed scrape | Attempted slots and bytes; per-target residual budget and `is_closed()` |
| Frame peak high, bytes relatively low | Many small frames or competing streams on the same shard | Distribution of entries per forward, writes per syscall and shard collisions |
| Bytes high, frames low | Large payloads, an oversize operation or data still held by `writev` | Writer-held bytes and socket write duration |
| Both peer queues build while TX approaches the limit | Shared physical egress or primary scheduling | Same offered write rate with and without live Fetch; provider quota evidence |
| One peer builds while host TX has spare capacity | Single-flow bottleneck, slow receiver or route asymmetry | Compare peer-specific send progress, RTT, retransmits, read rate and applied offsets |
| Queues drain but watermarks lag | Kernel buffers, secondary apply, journal or ACK path | Compare write completions with secondary receive and watermark timestamps |
| Repeated refusals after a minority outage | All-target admission blocked while majority completion remains possible | Check lag detector prerequisites, receiver lifetime, heal action and available spare placement |
| Code 45/47 without any new denial | Independent ordering, retry or handoff problem | Force a clean epoch transition and compare producer-state snapshots |

## 9. Implementation milestones and local validation

### 9.1 History and source guide

| Revision | Decision | Reference value |
| --- | --- | --- |
| `df0fe39` | Initial design exploration | Broader proposals and alternatives. Not an inventory of shipped features. |
| `2542596` | Scope reduced to `t`, `k`, bounded admission and existing recovery | Defines the simple behavior to preserve. |
| `c524c90` + follow-up fixes | EN implementation, instrumentation and regression coverage | Baseline for this reference. Compare against `2542596` for the pre-admission behavior. |

Start at [admission](../../components/extent-node/src/downstream/admission.rs) for the policy, [downstream transport](../../components/extent-node/src/downstream.rs) for physical lifetimes, [stream forwarding](../../components/extent-node/src/stream/io.rs) and [extent flags](../../components/extent-node/src/extent.rs) for initialization, and [replica information](../../components/extent-node/src/store/types.rs) for the ACK requirement. See [secondary forwarding](../../components/extent-node/src/store/forward.rs) for gap/CRC validation and [store orchestration](../../components/extent-node/src/store/mod.rs) for stalled-peer discovery and metrics. Section 6 links each production append path.

### 9.2 What the tests establish

Local library tests pass across the core crates (`common`, `rpc`, `client`, `extent-node`, `stream-manager`, `broker-core`, `protocol-kafka`), alongside `cargo fmt --all -- --check` and strict workspace Clippy. These are local unit/regression results, not distributed throughput, outage or QoS measurements.

| Regression test | Contract checked |
| --- | --- |
| `expired_grace_blocks_healthy_refund_until_pressure_is_observed` | The healthy CAS cannot debit a tracked shard before the slow path evaluates expired grace. |
| `writer_counts_unpublished_permits_through_recovery` | One unpublished permit keeps 512 queued frames above the recovery boundary. |
| `first_mid_range_observation_settles_previous_frame_interval` | The first mid-range sample latches at 10 ms, not one nanosecond earlier. |
| `first_dequeue_cannot_let_producer_restart_expired_grace`, `first_dequeue_cannot_let_snapshot_erase_expired_grace` | Admission and metrics both honor elapsed grace between the first receive and batch collection. |
| `ticket_returns_permit_under_pressure_lock` | A waiting Tokio permit observer sees the mutex held at rollback, not only after the ticket is dropped. |
| `mixed_journal_chunks_preserve_standalone_limits_and_sequence_positions` | Exact-limit unsequenced entries and mixed sequence vectors survive grouping on both append paths. |
| `jitter_resets_timer_and_recovery_requires_both_low_marks` | A short high interval does not accumulate with the next one; equality at the boundaries and dual low marks matter. |
| `sustained_pressure_blocks_data_not_controls_and_refunds_on_drain` | Sustained high usage rejects data, control work can proceed with capacity, and release reopens the gate. |
| `fanout_rolls_back_all_slots_and_bytes_and_preserves_writer_charge` | A failed later reservation refunds the earlier target. Unused balances, writer-held bytes and a closed receiver are exercised. |
| `concurrent_admission_cannot_overbook_the_last_slot` | Eight contenders hold their outcomes until all have attempted admission; exactly one wins the last slot. |
| `rf3_downstream_denial_preserves_offsets_sequences_and_init` | Full second target, no first-target publish, retry at offset zero, grouped refusal, rollover, init ordering, and closed-writer recovery error. |
| `sealed_epoch_does_not_return_downstream_busy_or_increment_denials` | Fenced epochs return `Skipped` (not `DownstreamBusy`) and never inflate denials even when a downstream channel is full. |
| `post_rollover_batch_and_drain_denial_do_not_let_suffix_overtake_head` | Post-rollover retry loops and multi-job drain runs refuse the remaining suffix on denial so smaller later entries cannot overtake a denied head. |
| `exact_budget_active_plus_standby_rollover_and_recycle_register` | Do not pin the eviction victim with the reservation view under an exact arena budget. |
| `detect_stalled_secondaries_distinguishes_progress_idle_rf2_and_quarantine` | Existing stall detection behavior; not a full partition-failure test with the new gate. |
| `journal_s3_group_and_whole_batch_rollover_gate_acks` | Whole-unit rollover, oversize rejection and journal completion. |
| `idempotent_append_batch_dedup_prefix_strip_atomic_reject_and_seal_handoff` | Existing sequence planning, duplicate prefix and handoff semantics. Not proof for all Kafka retry schedules. |

From the repository root, with the normal toolchain and FlatBuffers compiler available:

```bash
cargo test --locked --lib -p extent-node -- downstream
cargo test --locked --lib -p extent-node -- exact_budget stalled_secondaries whole_batch idempotent_append_batch
cargo test --locked --lib -p common -p rpc -p client -p extent-node -p stream-manager -p broker-core -p protocol-kafka
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
git diff --check
```

### 9.3 Additional tests before rollout

These scenarios are **required follow-up**, not assertions that a named test already covers the complete case.

- Inject a capacity miss on the first, middle and last target and on required checksum and init reservations. Check zero data publication, unchanged producer sequence and offset, correct one-shot marker, no leaked journal or channel reservations and no stale owner count.
- Exercise the exact byte and frame boundaries, a soft crossing by a large incoming frame, one legal oversize forward plus init, and a request exceeding maximum extent size by one byte. Verify the correct transient versus permanent error. Compare planned and actual control counts over variable successor capacities.
- Race a parked TCP writer with cancellation and channel closure immediately before and after publication. Distinguish a clean capacity refusal from uncertain transport delivery. Test mixed streams sharing a socket and a different shard that remains healthy.
- Force clean epoch changes at several offsets without congestion. Lose a client response after quorum, replay an eligible duplicate and then append the next valid sequence. Repeat with an uncommitted tail longer than the dedup window, an empty epoch, a delayed old producer request and partially duplicate batches. Compare resolved state on MySQL and Raft.
- Verify that a valid RF=3 majority is not indefinitely blocked when a minority stops reading. Include a new stream on a congested shard with no observed quorum yet, a stalled peer without a spare and a deliberately disabled proactive heal detector. Confirm RF=2 never acknowledges local-only data.

## 10. Distributed benchmark and tuning plan

### 10.1 Experimental controls

Use disposable topics and the same topology, placement, client retry policy and duration as the incident. Record the build, host type, NIC contract, producer/consumer client placement, broker route, stream-to-shard mapping, resolved minimum and maximum extent sizes, `cache_extents`, replication factor, batch/linger, pipeline depth, producer count, compression, record bytes, idempotence, ACK mode, delivery timeout and consumer start position. A split delivery, topic recreation or primary migration changes the comparison; report it.

The gate is compiled into `feat/flow-control`. There is no `fixed`, `adaptive` or `off` configuration switch. Compare separate builds of `2542596` and the merged revision. Alternate order and repeat each key case at least three times. Keep the physical 32 MiB / 4,096 limits unchanged for the main comparison. Run at least 300 seconds per case with repeated extent replacements. Preserve the startup trace, steady-state intervals and shutdown logs separately. A benchmark summary without the first seven seconds can miss the decisive event.

### 10.2 Main rate sweep

For RF=3 `t1-p1`, compare produce only with simultaneous produce and live Fetch at the **same offered rate**. Rate-limit the workload at the producer if necessary and verify actual admitted and delivered rates independently. Numbers below are payload-only estimates under the section 2 assumptions, **not results**.

| Offered records/s | Two remote copies, TX Gbps | Two copies + full remote Fetch, TX Gbps | Purpose |
| ---: | ---: | ---: | --- |
| 170,000 | 2.785 | 4.178 | Healthy control with some headroom |
| 180,000 | 2.949 | 4.424 | Check queue peaks, latency and burst tolerance |
| 200,000 | 3.277 | 4.915 | Near the ideal full-Fetch ceiling; overhead may already dominate |
| 220,000 | 3.604 | 5.407 | Deliberate egress oversubscription if full Fetch crosses the NIC |
| Unlimited | Measure | Measure | Identify saturation, retry behavior and recovery after reducing load |

For each rate, record the busiest host's TX **and** RX, per-peer drain and watermark progress, actual bytes fetched off-host, packet rate, CPU, retransmits, admission denials, final delivery rate and latency. If produce-only remains stable and adding Fetch fills the link, shared egress is a strong explanation. If only one peer stalls well below aggregate capacity, examine path asymmetry and receiver service first. Provider shaping requires provider evidence, not just a plateau in records/s.

### 10.3 Faults, controls and tuning order

| Experiment | Observe | Required interpretation |
| --- | --- | --- |
| RF=1 and RF=2 `t1-p1` | Throughput and p99 at matched sustainable loads | Detect overhead on no-peer and single-peer paths. |
| RF=3 `t1-p5` | Compare colliding and non-colliding shards and actual placement | Separate single-stream effects from shared-shard interference. |
| Pause one peer for 5, 10, 25, 50 and 125 ms | Initial occupancy, crossing time, hard denials, recovery and next contiguous offset | Pause length alone does not determine the result. A hard miss is allowed before `t`; an ordinary capacity-induced hole is not. |
| Slow one secondary while keeping TCP writable | ACK lag versus local queue usage | Low local occupancy does not establish that remote apply is healthy. |
| Stop a secondary beyond heal grace, restore it, then separately remove quorum | Availability, recovery time, route changes, fencing and request deadlines | No false success after quorum loss, no hidden permanent stall with a recoverable majority. |
| Forced epoch changes with no pressure | First rejected sequence, duplicate results, snapshot/end alignment | Detect producer recovery bugs independently of congestion. |
| Mixed Memory, S3 and JournalS3 workload at low arena headroom | Pinned bytes, rollover, flush, journal progress and cold-stream latency | Backpressure must not trade replication gaps for arena starvation or journal regressions. |

Tune one variable at a time only after baseline traces establish which dimension binds. First compare `t` around 10 ms with `k` held fixed, then compare `k` around 8 MiB while documenting whether the 1,024-frame threshold is held fixed or scaled. Keep the low marks at half their respective thresholds. For a frame-bound workload, changing only bytes may have no effect. Lowering `k` leaves more headroom but increases retry exposure; raising it can hide a growing deficit and pin more memory. A larger `t` absorbs longer bursts but cannot outrun a hard limit. Report the selected settings with the observed service distribution, worst case and rationale, not just a winning mean.

### 10.4 Result record for each run

- **Context:** build ID, case and attempt, offered rate, topology and placement changes, actual duration, effective client settings and measured traffic split.
- **Delivery:** accepted, delivered and failed records; retries by code; consumer throughput, skips, stalls, earliest and latest offsets; p50, p99 and p99.9. Include per-partition minima and the worst run.
- **Replication:** denials, occupancy peaks and sample resolution, per-target lag and drain, actual control drops, ACK expirations, quarantine, heals, epoch transitions and first/last successful writes around a fault.
- **Resources:** host TX/RX, provider counters, PPS, TCP backlog, retransmits, CPU, memory, arena and journal pressure. State any missing measurement explicitly.
- **Verdict:** healthy, deliberately overloaded or fault injection; first invariant violated, reproducible trigger and whether recovery required manual action. Retain unsuccessful runs alongside aggregate results.

## 11. Acceptance criteria, deployment and rollback

### 11.1 Separate the pass criteria by load

| Category | Gate |
| --- | --- |
| All runs | No false quorum or journal success, stale ACK advancing a successor, loss of an acknowledged batch before its contractual expiry, or new capacity-induced hole on an admitted path. Accounting must reconcile after quiescence, including the documented oversize exception. |
| Healthy sustainable load | Positive progress on every partition, zero final producer failures, no unexpected 45/47/59 errors, no congestion-induced epoch changes or quarantine. Peer lag returns to baseline after an ordinary burst. |
| Healthy performance controls | Compare at the same offered rate and topology. Suggested review triggers, not measured guarantees: more than 3% median throughput loss or 10% p99 increase versus the matched baseline. Repeat if variance hides the result. |
| Intentional overload | Bounded charged work, visible retryable denials, no repeated capacity-induced seal loop, and backlog drains after the rate is lowered. Report delivery deadline failures even when overload is expected. Do not declare success from zero errors with no progress. |
| Real fault | Distinguish admission latency from detection, isolation and repair time. Verify majority recovery, no local-only fallback for RF=2 and no blind acceptance past uncertain data. A permanently blocked healthy majority fails the gate. |
| Consumer verification | Separate expected Memory expiration from unexpected missing retained data. Keep a receipt oracle or adequate retention so a reset cannot hide acknowledged data loss. |

### 11.2 Rollout phases

1. **Local regression — completed for the original implementation.** Keep the checks in section 9. Re-run after any change to reservation lifetimes, grouping, capacity estimates or error classification.
2. **Controlled baseline and fault tests — pending.** Verify the deployed revision and confirm visibility of both admission and transport failures. Capture the first pressure event and a clean forced handoff. Prove a recoverable majority can progress before a production canary.
3. **Canary — pending.** Start below the observed sustainable rate with a verified primary on the new build. Observe a mixed-version topology and then fully upgraded replicas. No wire or persistent schema change is required by the local gate, but old primaries retain prior behavior. Track actual roles after every epoch change.
4. **Expansion — pending.** Increase load by the section 10 sweep and add partition density only after clean single-partition controls. Run a sustained soak through multiple pressure and recovery cycles before the full matrix. Archive results with exact revisions and real settings.

### 11.3 Stop and rollback

Stop on a safety violation, persistent majority stall, unexplained sequence divergence, retry storm, repeated seal loop or material regression at healthy load. Save the first-failure window and affected replica identities. Reduce offered traffic or restore peer capacity first. Do not weaken quorum, relax fencing or clear quarantine manually to keep the benchmark running.

There is no runtime gate-disable switch at this revision. Roll back by deploying a known compatible build using the normal replica-safe upgrade procedure, at a load the previous forwarding behavior can sustain. Preserve quorum and never restart all volatile Memory replicas together. Reverting does not repair an existing gap and can reintroduce best-effort forwarding. Verify fresh contiguous progress and restored producer state after recovery. No database migration needs reversal.

## 12. Design alternatives and maintenance checklist

### 12.1 Why the design remains small

| Alternative | Decision |
| --- | --- |
| Increase every queue or the arena limit | A useful isolated experiment, not the remedy for sustained overcommit. Larger queues can hold more arena references. |
| Add downstream connections | Can distribute different streams. Does not stripe one ordered stream across sockets. |
| Wait on `send()` while owning the stream | Reject. Delays other writer work and can interfere with the very lifecycle operations needed to recover. |
| Send to the fastest majority only | Reject. It deliberately creates an untracked missing suffix on healthy minority replicas. |
| Require every replica to ACK | Reject. A stricter commit rule is not a bound on pre-ACK work. Admission already constrains availability; do not silently change the durability contract. |
| Add replay buffers, new per-replica windows or adaptive congestion control | Deferred. Only reconsider with measured evidence that bounded local admission cannot meet the service objective. A retry after ambiguous delivery requires a separate protocol design. |
| Move live Fetch to secondaries | Separate read-consistency project. An applied secondary watermark alone does not establish the primary's quorum or journal commit frontier. |
| Turn Kafka 45/47 into retryable timeouts | Reject. Legitimate ordering and fencing failures must remain visible. |

### 12.2 Review checklist for future changes

1. **Describe the unit.** Is it a new frame, a batch with a duplicate prefix, a new suffix or a control? Identify the last non-mutating decision and every target that can observe it.
2. **Prove reservation coverage.** Include metadata-only weights, deferred initialization, rollover checksums and all successor changes. Check the frame limit independently of bytes. Never use a sampled gauge as an admission permit.
3. **Trace ownership on every exit.** Verify refunds on validation failure, journal failure, cancellation, receiver closure, writer cancellation and partial publication. Check the ticket balance, channel capacity, `ShardAccounting` and writer guard together.
4. **Protect ordering.** Denial must leave the new unit retryable at the original offset with its producer sequence and init flag intact. Do not claim a rejected suffix makes a previously accepted prefix disappear. Test direct, coalesced, queued and explicit batch cases.
5. **Protect liveness.** Do not hold a reader view across arena recycling. Avoid awaits or new nested locks in the owner path. Verify that pressure on one peer does not prevent ACK draining, terminal fencing, repair or unrelated shards from progressing.
6. **Check error semantics.** A full open sender, a closed receiver, an oversized plan and a lost TCP session are different events. Check the storage error, cluster client action, Kafka response and final delivery result separately.
7. **Check metrics and reference drift.** Update Prometheus and OTLP together. Reconcile aggregate versus per-shard counters. Update this document, its baseline revision, test names, constants and measurement status in the same change.

### 12.3 Remaining questions

- Does the first denial in the cloud workload come from slots, charged bytes or the sustained latch? Current totals cannot answer that alone.
- Does the 5 Gbps host hit a provider limit, a single-flow ceiling or application service limits? Correlate actual Fetch egress and quota counters with the first congestion episode.
- How long can one non-draining secondary block new RF=3 writes when there is no spare? Verify recovery both with existing lag evidence and before a new stream has a quorum frontier.
- Are conservative group estimates rejecting useful work at realistic batch sizes? Quantify before introducing finer-grained planning.
- Does any sequence divergence remain when forced handoffs are isolated from queue pressure? If so, repair the first divergent producer-state or retry decision separately.

The policy is intentionally narrow: **let a short burst drain, refuse work that cannot be replicated in order, and keep quorum completion independent of local capacity accounting.**

---

## 13. Performance model, historical baselines and local probe methodology

This section consolidates the durable findings, optimization history and reproducible local probe protocol previously tracked in `opt-flow-control.md`.

### 13.1 Four clocks, four different questions

Never add or conflate per-entry, per-request and per-frame numbers across different timed regions:

| Measurement | Timed region | Unit | What it does not establish |
| --- | --- | --- | --- |
| Primary append (`P`) | Request execution through return from the handler or grouped writer, including reservation and enqueue when replicated | ns per logical test entry | Time until a remote replica persists or acknowledges the data |
| Local completion (`C`) | Same start, through local receiver drains, simulated cumulative watermarks and response collection | ns per logical test entry | Client latency, network RTT, or time spent waiting for a real secondary |
| Active read (`R`) | Build the request, process it, validate count, consume the response object | ns per read request | Full payload scan, wire throughput, cold-object latency or mixed-load p99 |
| Shared shard (`Q`) | Concurrent producers and one spinning consumer completing a fixed frame count on one channel | elapsed ns per completed frame (inverse aggregate rate) | Per-thread CPU time, lock wait in isolation or cluster throughput |

### 13.2 Historical local baselines and optimization progression

Early matched release-mode store and shared-channel probes on AMD EPYC 9K65 (`rustc 1.100.1`, 12 paired rounds in Series C) quantified the cost of the original mutex-per-frame implementation (`c524c90`) relative to pre-admission best-effort forwarding (`2542596`, historical reference only — unsafe because it could drop individual forwards on capacity failure):

| Case | `2542596` (pre-admission) | `c524c90` (initial mutex) | `297cce0` (batched frame release) | Remaining gap (`297cce0` vs. `2542596`) |
| --- | ---: | ---: | ---: | ---: |
| P Single RF1 (ns/entry) | 688.23 | 719.60 | 714.06 | +3.75% |
| P Single RF2 (ns/entry) | 784.28 | 848.16 | 838.40 | +6.90% |
| P Single RF3 (ns/entry) | 869.43 | 939.04 | 926.93 | +6.61% |
| C Single RF3 (ns/entry) | 1220.04 | 1320.73 | 1270.84 | +4.16% |
| C Raw ×16 RF=3 (ns/entry) | 329.18 | 327.75 | 329.40 | +0.07% |
| C Grouped ×16 RF=3 (ns/entry) | 564.10 | 567.21 | 570.66 | +1.16% |
| Q Senders: 1 (ns/frame) | 189.83 | 571.96 | 361.58 | +90.48% |
| Q Senders: 4 (ns/frame) | 453.97 | 683.21 | 565.11 | +24.48% |

Subsequent optimizations and [review fixes](../archive/flow-control-issues-astra.md) target that overhead under the §3–§5 safety contract:

1. **Empty-target bypass & view borrowing (`6d7f4c3`, P0-A + P1-A):** Skipped admission setup when `!view.has_secondaries()` and borrowed `&*view` on the stable extent path instead of cloning `Arc<StreamView>`, cutting primary single-entry time by 6.0% (RF1), 1.8% (RF2) and 3.1% (RF3) versus `297cce0`.
2. **Unified `WriteBatchGuard` (`6d7f4c3`, P0-B hardening):** Consolidated writer frame/byte ownership across collection and `writev` cancellation.
3. **Lock-free healthy fast path & Tokio `capacity()` frame tracking (`admission.rs`, `downstream.rs`):** Replaced duplicate `Usage.frames` tracking with Tokio's `max_capacity() - capacity()` on both ends of the channel and packed `bytes` + `SLOW_PATH_BIT` into one cache-line-aligned `AtomicU64`. Healthy reserve/release perform zero mutex locks and zero `Instant::now()` calls, while threshold crossings, grace timing, throttling and idle-oversize admission remain serialized under `Mutex<PressureState>`.
4. **`Arc`-free `QueuedFrame` (`downstream.rs`):** Moved `Arc<ShardAccounting>` from per-frame `QueuedFrame` onto `DownstreamReceiver`, eliminating up to 512 cross-core refcount RMWs per 256-frame `writev` batch on the shared accounting cache line.
5. **EN-side coalescing of pipelined sequenced `Append`s (`store/mod.rs`, `append_batch_inner.rs`, `drain.rs`):** Added `ProducerBatchOverlay` (four inline entries, lazy producer index above 32 distinct producers, no speculative rollback history) so pipelined idempotent Kafka `RecordBatch`es coalesce into one `ForwardBatch`, one `Fanout::reserve` and one chunked journal batch while preserving strict FIFO response order and safe in-turn duplicate handling on journal failure.
6. **Zero-alloc `PrimaryWriteReplica` & single-pass drain estimation (`store/types.rs`, `drain.rs`, P1-B):** Replaced per-append `ReplicaInfo::clone()` (`Vec<String>`) with a `Copy` `(ExtentId, replication_factor)` summary and accumulated valid framed bytes during `drain.rs`'s existing run-formation loop.

Read-path note: active reads execute zero admission operations (`Fanout::reserve`, `ShardAccounting` or `Mutex<PressureState>` are never touched by `handle_read`). Earlier Series A/B/C read swings (+10% in A, ~1% in B, −6% to −10% in C) were build/layout sensitive rather than admission overhead; keep Fetch latency as an independent distributed gate.

### 13.3 Reconstructing the local probes

1. **Build:** Compile isolated candidate/reference trees with `cargo test --release --locked --lib -p extent-node --no-run`, pin both store binaries to the same logical CPU (rotating across CPUs), and alternate execution order across paired trials.
2. **Store fixture (`P`, `C`, `R`):** Register stream 903, epoch 1, extent 1, primary role, start offset 0, Memory, fixed 64 MiB capacity, pooling disabled, `RF − 1` downstream test channels (`4,096` slots, 32 MiB budget), 1 KiB shared payload, 128 warm-up blocks + 640 measured blocks of 64 entries (`40,960` measured entries). Drain receivers with `WriteBatchGuard` / `try_recv_raw()` (up to 256 items), advance synthetic peer watermarks to `cumulative_entries − 1`, collect responses, and assert final offset `49,152`.
3. **Shared-channel fixture (`Q`):** One `4,096`-slot channel, `W = 1` or `4` producers and one receiver started on a barrier completing `262,144` synthetic 1 KiB frames, pacing every 32 sends while `i × W >= released + 512`, dividing total elapsed time by `262,144`.
4. **Qualification:** Treat local probes as regression screens only; always confirm distributed throughput, p99, queue peaks and fault recovery under the §10–§11 controls.

# Replication flow control for hot partitions

**Proposal:** use the existing downstream queue to absorb short bursts. If its backlog stays above `k` for `t`, slow new appends until the queue drains. If the next append cannot fit, apply backpressure immediately. Never accept an append and then drop its forward frame because the queue is full.

This borrows only the **time and backlog thresholds** from [Pangu, FAST ’23, §3.3, Chasing, Fig. 4](../papers/fast23-li-qiang_more.pdf#page=7). Pangu uses them after quorum to decide how to recover a lagging copy. Lake Stream would use them **before append admission**. No second queue, replay protocol, adaptive credit window, new RPC or change to quorum, retention, quarantine or healing.

## 1. Why the hot partition fails

| Memory benchmark | Produce records/s | Final produce errors | Observation |
| --- | ---: | ---: | --- |
| `rf1-t1-p1` | 426,899 | 0 | No forwarding |
| `rf2-t1-p1` | 361,756 | 0 | No reported drops or epoch seals |
| `rf3-t1-p1`, first run | 257,121 | 225 | Downstream drops and repeated seals |
| `rf3-t1-p1`, rerun | 262,041 | 435 | First drop within 7 s; reached epoch 27 in 300 s |
| `rf3-t1-p5` | Not reported | 60 | Mostly Kafka code 45 |

With RF=3 the primary forwards to two secondaries but needs only one secondary ACK. The faster peer can keep client ACKs flowing while the other peer's queue fills. Each stream uses one ordered shard per peer, so adding connections does not spread a single hot partition across sockets.

Today `send_frame_to_all()` in `components/extent-node/src/stream/io.rs` tries each sender separately. If one enqueue fails after local append, the next frame can expose a gap. The secondary may quarantine that epoch, and repair can force an epoch transition. The rerun saw 547 Kafka code 45 and 29 code 47 responses. These counts are not final delivery counts, and timing alone does not prove producer-state corruption. Keep [producer continuity](kafka-idempotent-producer.md) as a separate regression check.

### Primary egress includes consumer Fetch

The primary serves live consumer fetches while replicating. For 262,041 uncompressed 1 KiB records/s, assuming two remote secondaries and a 5 Gbps outbound limit:

| Primary host traffic | Payload rate |
| --- | ---: |
| Incoming produce, counted separately | 2.15 Gbps RX |
| Two replication streams | 4.29 Gbps TX |
| Remaining TX before overhead | 0.71 Gbps (84.25 MiB/s) |
| Replication plus full-rate remote Fetch | 6.44 Gbps TX |

Only about one-third of the produce rate in additional remote Fetch traffic would consume the remaining TX budget. Under full-rate remote consumption the payload-only ceiling is about **203k records/s** (`5e9 / (3 × 1024 × 8)`). Protocol overhead lowers it. Actual fetch bytes can differ because of consumer skips, sealed reads and host placement.

**NIC saturation is plausible, not confirmed QoS throttling.** Check actual per-host TX, packet rate and provider limits at the first drop. A sustained deficit cannot be fixed by extending `t` or enlarging the queue. The objective is stable delivery at the available bandwidth, not sustaining 262k records/s regardless of consumer load.

## 2. The two-threshold rule

Track pressure per existing `(peer, shard)` in `downstream.rs`, not across the whole EN. Start with two tunable values; derive the frame threshold and recovery point from them. These are experimental values, not current configuration defaults.

| Parameter | Trial value | Meaning |
| --- | ---: | --- |
| `k` | 8 MiB | Soft backlog threshold, one quarter of the 32 MiB byte budget. Use the same fraction of 4,096 frame slots: 1,024 frames. |
| `t` | 10 ms | Continuous time above either soft threshold before throttling. Not a sleep or an ACK timeout. |
| Resume point | `k / 2` | Both counters must fall to 4 MiB and 512 frames or below before reopening a throttled shard. |
| Existing capacity | 32 MiB / 4,096 frames | Enforce both regardless of `t`, preserving the existing valid oversize-frame exception. |

Use the sender's charged bytes, including payloads still held by the writer during `writev`, and occupied channel slots. Keep the existing minimum charge for control frames. Update the pressure timestamp on both enqueue and drain using a monotonic clock. No per-request timer is necessary.

### Decision on each new append

1. **Check hard capacity first.** If the complete forwarding work cannot fit on any required downstream path, refuse the append before mutation. Never wait for `t` when out of room.
2. **Allow brief jitter.** Start one timestamp when either backlog reaches its soft threshold. Continue admitting while capacity exists and elapsed time is less than `t`. Clear the timestamp if both fall below their soft thresholds before `t`. Do not restart the clock on each append.
3. **Apply backpressure.** If the backlog stays high for `t`, stop admitting new data to that shard. Keep draining accepted frames and processing ACKs. Resume when both counters reach the recovery point. A continuously empty queue incurs no delay.

At 256 MiB/s per peer, a 10 ms pause adds about 2.56 MiB. But with one 1 KiB frame per record, 4,096 slots fill in about 16 ms. The hard check covers short, intense bursts that outrun the timer. Measure actual batch sizes; Kafka records and forwarding frames are not interchangeable.

## 3. Implementation boundaries

**One local admission check, not a new replication algorithm.** In `components/extent-node/src/downstream.rs` track the threshold crossing and throttle flag per shard. In `store/append.rs` and `store/append/`, apply the same check to single, queued, grouped, raw and split appends. Bypass it for RF=1 and duplicate-only requests that need no new forwarding. Keep the existing quorum and journal rules for all ACKs.

- **Capacity must be real.** A queue-length snapshot races other streams. Before writing locally, use nonblocking reservations for slots and bytes on every current forwarding target, including mandatory `ForwardInitExtent` and batch frames. If one fails, refund the others and publish nothing. Never consume the first-init flag, assign offsets or advance producer state on denial. A reservation is not an ACK.
- **Preserve ordering.** Let already accepted data and required controls such as `ForwardChecksum` drain in order. Account for controls within the current bounds. Test rollover, a legal oversize frame plus init, and split batches explicitly. Never report a clean rejection after accepting a prefix. If the full request cannot be covered safely, resolve that case before rollout rather than dropping the suffix.
- **Use existing retry behavior.** Return `ResourceExhausted` before mutation (Kafka `REQUEST_TIMED_OUT`, code 7). Do not sleep under stream ownership, start a new wait queue, request a seal, or mark the replica failed just because the gate closed. Verify that pipelined retries cannot let a later sequence overtake the denied request. Do not mask genuine codes 45 or 47.
- **Keep faults separate.** A closed sender, uncertain TCP write or stalled watermark is not temporary queue pressure. Use the existing [replica recovery](stream-force-seal-repair.md) paths. Verify that a stopped secondary cannot leave RF=3 permanently throttled while a healthy quorum remains. If the gate hides progress needed by the stall detector, block rollout until that interaction is resolved. Never skip a target and continue sending later offsets past a hole.

## 4. Validation and rollout

First measure the current build, then repeat with the gate enabled on the same hosts. Keep the 32 MiB and 4,096-frame bounds unchanged. Record the busiest shard's byte and frame peaks, time above `k`, throttle duration, denials by cause, actual drops, peer watermarks, heal requests, epoch changes and final delivery errors. Count **refused appends separately from dropped frames**.

| Test | Expected result |
| --- | --- |
| Controlled queue with a fake clock | A burst shorter than `t` drains without throttling if it fits. Sustained pressure closes the gate; both counters must recover. A hard miss rejects immediately, including with another stream competing for the last slot. |
| RF=3 with one paused secondary | A brief pause causes no gap, quarantine or seal. A longer pause produces bounded retries and recovery. Test a genuine disconnect separately, including loss of quorum. |
| RF=3 `t1-p1`, produce only vs produce + live Fetch | Sweep 170k, 180k, 200k and 220k records/s, then unlimited. Run at least 300 s each. Compare primary TX, actual remote Fetch bytes, packet rate, retransmits, provider throttling counters and peer drain rates around the first denial. |
| RF=1, RF=2 and RF=3 `t1-p5` controls | No material throughput or p99 regression at matched sustainable rates; check shared-shard contention. |
| Forced epoch change without congestion | Verify producer sequence continuity and duplicate offsets independently of flow control. |

**Release gate:** at a sustainable rate require positive progress on every partition, zero final delivery failures, no capacity-induced frame drops or epoch changes, and no unexpected sequence errors. Under deliberate overload require bounded queues, explicit backpressure and recovery when load falls. Report exhausted delivery deadlines honestly. If the gate causes retry storms, prolonged stalls or new ordering errors, reduce offered load and revert the canary. Tune `t` and `k` from the measured burst durations and queue peaks, not the failed run's average throughput.

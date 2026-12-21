# Memory storage: arena sizing, admission and rollover under pressure

## Overview

**Decision:** keep the configured Memory retention window, but stop treating each stream's maximum extent capacity as its steady-state entitlement. Bound growth by the density of the primary and its secondaries, reuse retired writers, and defer optional work before denying writes. Reject infeasible minimum windows instead of silently discarding readable history. Report a missed writable-route deadline as a retriable Kafka error.

**Status:** P0 and P1 describe the implementation in this change. P2 is a separate proposal. The incident figures below come from the stopped benchmark campaign; the capacity tables are calculations, not post-change measurements. The distributed experiment and rollout gates are still required.

Related designs: [adaptive extent capacity](adaptive-capacity.md), [Memory retention and Kafka offsets](memory-retention.md), [epoch transitions](explicit-epoch-state-machine.md), [Kafka integration](unified-broker-kafka.md), [idempotent producers](kafka-idempotent-producer.md).

## 1. Motivation and problem statement

A hot partition benefits from larger arenas: fewer seals, fewer metadata updates and less frequent buffer turnover. Doubling works well for one busy partition. It does not answer a different question: **can every replica on the host afford to grow at the same time?** The original growth rule knew the stream's bounds but not its share of the node. Its only definitive feedback was a failed allocation, potentially after sealing the last writable extent.

### Campaign evidence

The Kafka matrix stopped at **17/81**, during `memory-rf2-t100-p10`. There were four data hosts, a 12 GiB arena budget per EN, four retained extents including the active one, an 8 MiB initial capacity and a 64 MiB harness maximum. The following are the reported outcomes. Replica counts assume even placement; actual admission must use local counts, not cluster averages.

| Case | Replicas per EN | Four full-size slots per replica | Final produce errors |
| --- | ---: | ---: | ---: |
| `memory-rf1-t100-p1` | 25 | 6.25 GiB | 0 |
| `memory-rf2-t10-p5` | 25 | 6.25 GiB | 0 |
| `memory-rf2-t10-p10` | 50 | 12.50 GiB | 226 |
| `memory-rf2-t100-p1` | 50 | 12.50 GiB | 231 |
| `memory-rf1-t100-p5` | 125 | 31.25 GiB | 66,079 |
| `memory-rf2-t100-p5` | 250 | 62.50 GiB | 107,680 |
| `memory-rf2-t100-p10` | 500 | 125.00 GiB | Interrupted; no final result |

The expected replica count is `topics × partitions × RF / data_hosts`. Both roles own arenas. A secondary is not a pointer to the primary. Four 64 MiB slots require 256 MiB per replica, so **48 replicas consume all 12 GiB** even before accounting for a spare or a slow reader. The failures at 50 replicas need no leak to explain them.

### Why the first failure was at extent 3

On `memory-rf1-t100-p5` the first reported failures were at extent 3, `end_offset=56288`. The first three arenas occupy `8 + 16 + 32 = 56 MiB` per replica. After 125 replicas reach that point:

- `125 × 56 = 7,000 MiB` are reserved. The three existing extents still fit inside the four-slot window, so no victim is due yet.
- `12,288 − 7,000 = 5,288 MiB` remain. Only `floor(5,288 / 64) = 82` successors fit. All 125 would require 15,000 MiB including their predecessors.
- If each winner also reserved a 64 MiB standby, only 41 pairs would fit. This is a sensitivity calculation, not a measured standby count.

At 250 replicas the first three arenas alone would require 13.67 GiB. At 500 replicas even the first two require 11.72 GiB. A smaller pool improves the onset of pressure but cannot fix those steady-state commitments.

### Failure chain

1. The primary seals a full extent but cannot reserve its successor. EN logs `without successor due to backpressure, reason=ExtentFull` and records a deferred successor.
2. Appends see `ResourceExhausted`. Kafka returns `REQUEST_TIMED_OUT` (7); the producer retries. Previously a retry could keep asking for the same unaffordable capacity.
3. After the reported 10 s grace, the client requests seal-and-new. SM's `RegisterExtent` can fail against the same budget. The RF=1 case recorded 463 `extent node memory budget exceeded` failures. A new epoch does not add RAM.
4. Without a writable primary, the reported 2 s readiness wait expired as `Internal`. Kafka mapped that to `UNKNOWN_SERVER_ERROR` (−1), which the producer did not retry. The 66,079 errors were final delivery failures, not 66,079 distinct allocation attempts. `retries=MAX` and `delivery.timeout.ms=30000` did not make −1 retriable.
5. RF=2 adds a second path. A secondary can reject `ForwardInitExtent` at 32–64 MiB, become quarantined, and fail `heal_replica` for the same reason. Quorum timeouts surface as code 7 even when the primary has free memory.

The RF=2, 100-topic, five-partition case fell to about 20 records/s after 150 s, with 14,235 broker readiness timeouts. A MySQL epoch-seal deadlock was also reported. Investigate recurring deadlocks independently; they do not explain the replica-density threshold. Healthy consume error counters do not prove forward progress: also check delivery counts, per-partition stalls and discontinuities.

## 2. Goals, invariants and alternatives

1. Preserve the hard `ArenaBudget` limit across primary, secondary, registration, rollover and warmup allocations. Never count a released object as free until its last reference releases the reservation.
2. Preserve Memory's configured **number of retained extents**, not a guaranteed byte count or duration. SM advances `trim_offset` from the ordered extent rows. A local cache miss is not a committed trim decision. Do not synthesize a new lower bound, change quorum semantics, or evict unflushed durable data.
3. Size future extents only. A primary chooses one actual capacity and advertises it to secondaries. No per-append or per-rollover SM RPC. No new SQL table, persisted Raft state or Kafka protocol field.
4. Make room for demand before warming a spare. Keep direct recycling, including at a density-limited ceiling below the configured maximum. Never reset an arena referenced by a reader or zero-copy replication frame.
5. Preserve ordinary S3 and JournalS3 growth, flush and retention rules. Pool pressure applies across classes because the physical budget is shared. A zero limit means no local arena limit, not zero capacity.

| Alternative | Decision and reason |
| --- | --- |
| Raise `max_memory_bytes` | Operational workaround only. The 500-replica case would ask for 125 GiB per EN before overhead. The arena budget is not an RSS limit. |
| Turn pooling off | Insufficient. Even a zero-spare design exceeds budget at 50 replicas. Giving up recycling also increases allocation churn. |
| Shrink Memory to one slot under pressure | Reject as a local policy. Only S3-backed data can be reloaded after eviction. At 250 replicas even **one** 64 MiB slot needs 15.63 GiB. |
| Increase retry, grace or delivery timeouts | Helps transient pins, not impossible commitments. May amplify churn and delay errors. |
| Fixed small maximum everywhere | Useful experimental control but penalizes sparse workloads with excess seals. Prefer a configurable minimum, adaptive normal growth and a hard maximum. |
| Synchronous distributed reservation per rollover | Stronger coordination, but adds control-plane latency and failure dependencies. Use advisory peer feedback plus authoritative local checks instead. |

## 3. Capacity model

### Distinguish commitment, reservation and occupancy

| Quantity | Meaning | Used for |
| --- | --- | --- |
| `B` | Configured per-node `max_memory_bytes`; zero is unlimited | Hard reservation limit |
| `m_i`, `M_i`, `N_i` | Minimum, maximum and retained slots of replica `i` (including active) | Persisted stream policy |
| `W = Σ(m_i × N_i)` | Minimum-window commitments of hosted Memory replicas, both roles | Admission and proportional growth |
| `R` | Actual reservations across all classes, including active, sealed, standby, in-flight and pinned arenas | Pressure and allocation |
| Written bytes | Framed bytes written into visible arenas | Utilization; **not** free capacity |

A planning charge is not an allocation. Never add `W` to `R`: these are overlapping views of the same workload. Admission checks whether minimum windows fit at all. Growth leaves a safety margin. Each actual capacity request still passes an atomic reservation or reuses an existing reservation. A configured policy cannot guarantee continuous availability in the presence of pins, concurrent oversized entries or competing durable workloads.

### Growth calculation

For a bounded EN with `W > 0`, compute `g = max(1, floor(floor(0.75 × B) / W))`. A node without a limit or minimum-window charges contributes no constraint. For a primary use the minimum of its own multiplier and known multipliers for **its own replica addresses**, not every host in the cluster. A low-capacity unrelated EN should not throttle the stream.

For a full extent, start with the normal growth candidate `min(current × scale_factor, M_i)`. If the candidate exceeds `m_i × g`, round the allowance down to an attainable growth tier starting at `m_i`. At 95% reservation pressure start at the minimum useful size instead. Respect the current unsplittable framed entry as a lower bound within `M_i`. A smaller allowance is not a new protocol limit. An entry above the configured maximum still fails normal size validation.

With equal policies, the continuous share before rounding is `0.75 × B / (replicas × slots)`. For 12 GiB and four slots, the target for retained arenas is 9,216 MiB:

| Replicas / EN | Share per slot | Target tier | Four slots / EN | Four + one spare / EN |
| ---: | ---: | ---: | ---: | ---: |
| 25 | 92.16 MiB | 64 MiB | 6.25 GiB | 7.81 GiB |
| 50 | 46.08 MiB | 32 MiB | 6.25 GiB | 7.81 GiB |
| 125 | 18.43 MiB | 16 MiB | 7.81 GiB | 9.77 GiB |
| 250 | 9.22 MiB | 8 MiB | 7.81 GiB | 9.77 GiB |
| 500 | 4.61 MiB | 4 MiB* | 7.81 GiB | 9.77 GiB |

The spare column is a sensitivity scenario, not an upper bound. *At 500 replicas, four 8 MiB minima require 15.625 GiB. Use a 4 MiB minimum for newly created benchmark streams.* An 8 MiB minimum permits at most 384 four-slot replicas at the hard limit, or 288 at the soft target. A 4 MiB minimum raises these counts to 768 and 576. Check the busiest node, including placement after failure, before choosing a profile.

For example, if a primary has 50 replicas and its secondary has 125 with the same 8 MiB minimum, their individual tiers are 32 and 16 MiB. The primary should target at most 16 MiB given fresh reports. This is why a primary-only free-byte check is insufficient.

## 4. Proposed implementation plan and phases

| Phase | Priority | Change | Exit condition |
| --- | --- | --- | --- |
| 0. Baseline | Prerequisite | Record placement, visible vs reserved bytes, payload distribution and errors by stage. | Can distinguish retained capacity, spares and outstanding references. |
| 1. Protect demand | P0 | Suppress speculative warmup, reuse eligible victims and classify readiness expiry. | Concurrent warmups respect headroom; ordinary internal failures remain −1. |
| 2. Size successors | P0 | Account for local minimum windows, bound growth, retry smaller tiers and expose Kafka minimum. | Density, oversized entries, deferred retry and exact-budget recycling behave correctly. |
| 3. Coordinate nodes | P1 | Add peer feedback, initial placement admission, registration checks and owner-driven spare reclamation. | Both roles charged once, infeasible placement deferred, reclaimed bytes reusable across streams. |
| 4. Validate and roll out | Release gate | Run controlled comparisons, skew and fault cases before the full matrix. | Meet section 8 gates; record failures as well as successes. |
| 5. Revisit retention | P2, deferred | Consider an explicit, coordinated policy change only if sizing is insufficient. | Separate design covers both metadata backends, trim publication and consumer recovery. |

### Phase 0: make pressure observable

Use `ArenaBudget::reserved_bytes()` for `en_memory_arena_reserved_bytes` and subtract it from `en_memory_budget_bytes` for `en_memory_budget_remaining_bytes`. On an unlimited node both configured and remaining are zero; interpret them together. The earlier visible-only subtraction omitted reservations that had not reached the pool or were still pinned after eviction.

| Signal | Interpretation |
| --- | --- |
| `en_memory_arena_active_bytes` | Capacity of visible active and retained extents, not only the writable tail. |
| `en_memory_arena_written_bytes` | Framed occupancy. A gap from active capacity can indicate partially filled arenas. |
| `en_memory_arena_pool_bytes` | Visible spare pool and standby capacity. Reclaiming this does not advance trim. |
| Reserved minus active minus pool | Estimate of pending allocations and references outside the visible snapshots. Samples are not atomic; transient discrepancies are not proof of a leak. |
| `en_memory_arena_demand_denials_total` | Cumulative denied reservation attempts (counter). Local cleanup or smaller retry can still succeed. |
| `en_memory_arena_standby_denials_total` | Cumulative suppressed speculative attempts (counter). An increase with stable demand is expected near the watermark. |

Correlate these with role counts, actual successor capacities from rollover logs, `SealedOnly` and resume timestamps, `RegisterExtent` failures, quarantine, replication timeouts, broker codes and final client deliveries. Use interval deltas for cumulative counts. Capture per-EN maxima rather than cluster averages. Capacity histograms, explicit recycle-hit counters and per-path latency histograms are useful further instrumentation, not assumed to be present.

### Phase 1: protect demand without changing retention

| Condition | Action |
| --- | --- |
| Projected speculative total exceeds 75% | Decline the standby before spawning the allocator. Recheck the projected total on every atomic comparison retry. |
| Suppressed and current reservations at least 65% | Continue suppression. Resume below 65% only if the projected total fits. |
| At least 85% reserved, or a hard request failed | Schedule owner-driven spare reclamation, including idle streams. |
| At least 95% reserved | Prefer the minimum useful Memory successor, not another doubling step. |
| Request would exceed 100% | Never bypass the atomic hard bound. Recycle, retry smaller where valid, or defer. |

Fixed-size, explicitly pooled Memory streams may warm the next slot inside their admitted window if current reservations are below 75%. This preserves the exact-budget two-slot case (one 4 KiB active and one 4 KiB standby within 8 KiB). The hard limit still applies. For other warmups the projected threshold applies, even when the pool automatically activates at the configured maximum. Suppressing a spare must never fail the append that triggered it.

Both client `wait_stream_ready` implementations use `StorageError::StreamReadyTimeout` for expiry. The Kafka adapter maps this variant to 7, not all `Internal` errors and not message text. `ResourceExhausted` and replication timeout remain retriable. Do not extend producer deadlines or retry permanent validation errors. A persistently overloaded partition can still fail delivery after the client deadline.

### Phase 2: rollover and deferred recovery

1. Under single-writer ownership, identify the entry that caused `ExtentFull`. An ordinary append needs payload plus the arena header; a one-entry raw batch already includes it. Multi-entry raw batches can use the existing split path. Preserve the requirement of an individual record during a retry.
2. Apply the normal growth rule, then the Memory allowance. Preserve the current stream's policy maximum, epoch, successor ID and start offset. Normal count-based eviction still determines the eligible victim. Do not shrink the window to one under node pressure.
3. Try to reset a matching eligible victim or pooled writer. A pinned writer cannot be reused. This direct reuse matters when a fair tier stays below the configured maximum and automatic pooling never activates.
4. Otherwise reserve the candidate. If it fails, synchronously release local stale writers and spares, retry, then halve the requested size down to the minimum useful floor. Do not repeat count-based eviction on each smaller attempt. The fallback is bounded and never changes a published extent.
5. If no useful capacity fits, keep the existing sealed-only transition and deferred successor. On a later retry, validate the epoch and primary role, reconsider pressure and keep the triggering entry's floor. Clear the floor after success or replacement registration. Do not create a gap or advance the successor ID twice.
6. Publish the actual successor capacity through the existing seal notification and `ForwardInitExtent`. A secondary must allocate that capacity or reject the operation. It cannot unilaterally downsize, change replication offsets or pretend to acknowledge an allocation failure.

The existing pre-eviction path can publish a shorter local view before successor allocation succeeds. This design does not make trim and EN allocation a distributed transaction. Test a pinned victim followed by failed allocation explicitly. Consumers must continue to distinguish a recently absent local extent from a committed trim.

### Phase 3: placement, registration and spare reclamation

**EN admission.** Acquire a provisional minimum-window charge before registration mutates the stream. Reject `W + m × N > B` on a bounded node. Retain the charge only after registration succeeds. A duplicate registration or epoch change must not charge a second time. Release on deletion or owner destruction. An explicit change in window cost on an already hosted replica is not an online policy update. SM resolves public zero defaults; legacy direct registrations with no explicit slot count retain hard byte checks only.

**Feedback.** EN sends `ArenaReport` directly in FlatBuffers `Heartbeat` metadata (`arena` field). SM keeps the hard limit and minimum windows by replica address, separate from persisted host metrics. `HeartbeatAck` returns address-keyed `ArenaHint` growth multipliers in metadata (`arena_hints` field); the primary reads an immutable snapshot. SM expires reports after 30 s and invalidates the address on reconnect or disconnect. No report means unknown, not full. A lost feedback path can leave a primary using the last snapshot until a successful refresh. The local hard limit remains authoritative.

**Initial placement.** Filter candidates that cannot cover the minimum window. Require enough eligible hosts for the requested RF before invoking the allocator, whose ordinary exclusions are best-effort. Keep existing fault-domain and primary balancing among eligible nodes. Debit every selected host in the planning wave, not just the primary. If a placement cannot fit, leave it pending rather than allocating a knowingly impossible replica set. This is advisory across concurrent waves and leader changes, not a distributed reservation. EN admission also applies to later registrations. This change does not migrate live streams or guarantee a spare host for repair.

**Reclamation.** A bounded EN checks pressure every 500 ms independently of ACK expiry. It snapshots streams with spare writers, releases the map guard, then asks each single-writer owner to drain the pool and standby inbox. Do not scan all streams on the append path, hold a map guard across an await, or drop a writer still linked to the retention window. Final release can lag the sweep because destruction may run off-thread or a reader may retain a slice.

## 5. Implementation map and compatibility

| Module | Responsibility |
| --- | --- |
| `components/extent-node/src/extent.rs` | Atomic physical reservations, provisional minimum-window charges, soft pressure state and counters. |
| `components/extent-node/src/stream/{inner,lifecycle_and_seal,pipeline}.rs` | Single-writer sizing, safe reuse, deferred retry and replica capacity handling. |
| `components/extent-node/src/store/{register,append}.rs` and `store/append/` | Registration lifetime and frame-size requirements on direct, queued, batched and split paths. |
| `components/extent-node/src/{lib,stream}.rs` and `store/mod.rs` | Independent reclamation timer, owner dispatch and reservation-based telemetry. |
| `components/common/src/types.rs`, `components/rpc/flatbuffers/protocol.fbs`, `components/rpc/src/frame/` | Typed `ArenaReport` and `ArenaHint` metadata directly on `Heartbeat` / `HeartbeatAck`. No new message opcode or binary payload side channel. |
| `components/extent-node/src/stream_manager_client/heartbeat.rs` and `components/stream-manager/src/store/{node_and_stream_handlers,epoch_reconciler}.rs` | Exchange peer hints and enforce initial placement constraints across a wave. |
| `components/broker-core/src/config.rs`, `scripts/test_harness/cluster.py` | Configure the minimum for newly provisioned Kafka partition streams. |
| `components/common/src/errors.rs`, `components/client/src/{cluster/mod,stream_client/admin}.rs`, `components/protocol-kafka/src/error_codes.rs` | Classify and propagate readiness expiry without text matching. |

Both MySQL and Raft retain their existing stream policy and trim representation. All non-user control-plane advice stays in typed FlatBuffers `Heartbeat` / `HeartbeatAck` metadata rather than binary `Frame::payload`. A rolling deployment may temporarily combine different primary sizing policies. A new secondary cannot force an older primary to choose a smaller extent.

## 6. Configuration and operational tradeoffs

| Setting | Source | Campaign / proposed value |
| --- | --- | --- |
| `max_memory_bytes` | EN | `12884901888` (12 GiB); budget for arenas, not process memory |
| `default_cache_extents` | Broker | `4`, including the writable extent |
| `default_min_extent_capacity` | Broker | `0` resolves to 8 MiB; use `4194304` for the high-density trial |
| `default_max_extent_capacity` | Broker | `67108864` (64 MiB) in this harness; SM's default is 256 MiB |
| `broker_min_extent_capacity` | Harness profile | Explicit trial override in bytes, default `0` |

The minimum must not exceed the maximum. Do not confuse Kafka partition sizing with the separate adaptive-trie settings. A broker default is not a migration: use fresh benchmark topics and verify the resolved policy. The minimum applies to Kafka partition provisioning, so scope a lower value to the intended experiment. Keep host RAM for indices, networking, journal, runtime, broker and OS memory outside the EN arena limit.

At an ingest rate `q` bytes/s and steady capacity `C`, a four-slot stream contains roughly `3C/q` to `4C/q` seconds of history. At 100 MiB/s, 64 MiB extents give about 1.92–2.56 s; 8 MiB extents give 0.24–0.32 s. Reducing 64 to 8 MiB can also multiply seal frequency by eight at constant byte rate. Do not call a run successful just because producer errors disappear: inspect consumer continuity, SM load and offset headroom.

## 7. Verification strategy

### Local regression tests

- Exercise speculative reservation races, hysteresis and hard denial without losing budget on drop. Verify exact-budget fixed-size recycling through an epoch change.
- Register primary and secondary replicas, repeat registration, exceed the hard floor by one byte, and roll through several retention windows. Confirm no double charge and no extra Memory eviction.
- Constrain a primary with a busier peer, remove the constraint and verify regrowth. Pin memory, fail a large reservation, then check smaller fallback and deferred recovery with a framed entry larger than the fair tier.
- Reclaim spares on idle owners without removing active writers. Verify `Heartbeat`/`HeartbeatAck` arena metadata round trips, inline delete release with held stream references, and same-wave SM admission against a real single-node Raft store.
- Distinguish typed readiness expiry from an internal failure with the same text. Run formatting, strict workspace Clippy, the affected Rust library suites and the Python harness suite.

### Distributed experiment (not yet run)

First run `memory-rf1-t100-p1` as a healthy control. Reproduce the boundary with `memory-rf2-t10-p10` and `memory-rf2-t100-p1` (same replica count, different topic topology). Then exercise `memory-rf1-t100-p5` for the growth wave and `memory-rf2-t100-p5` for secondary pressure. Finish with `memory-rf2-t100-p10` using the explicit smaller minimum. Keep an 8 MiB negative control for the last case: verify that impossible placement is rejected or deferred, not that 500 four-slot replicas somehow fit.

Compare baseline, pool-only, sizing-only and combined builds if isolating changes. These are experimental builds, not runtime feature switches. Use identical placement, record distribution, compression, batching, offered load, replication factor and client deadlines. Record the resolved minimum for every run. Use fresh topics, include ramp-up in the trace, and measure at least 300 seconds plus multiple complete window replacements. Repeat each case to distinguish one-off allocation waves from sustained throughput changes.

| Stress case | Expected result |
| --- | --- |
| One busy secondary, relatively idle primary | After heartbeat convergence, the primary respects the tighter peer allowance. Every replica of a given extent has the same capacity. |
| Reader or replication slice pins the oldest extent | No reuse while pinned, no hard overshoot, and retry can proceed after release. Check local read misses against committed trim. |
| Long-idle streams hold spare arenas | Required allocations can recover after cross-stream reclamation without trimming an idle stream's history. |
| Concurrent creation and an SM leader change | Missing hints do not bypass EN admission. Re-registering an epoch does not increment the minimum sum twice. |
| Rollovers during EN replacement or replica repair | No silent capacity mismatch. Observe admission denials, catch-up and time to a writable route. |
| Large single entry and splittable raw batches | A fair tier does not become a new maximum; above-policy data still returns a size error. |
| Slow consumer deliberately falls behind | The committed lower bound, earliest seek and out-of-range response agree on both metadata backends. Count expected expiration separately from live-run gaps. |
| Mixed Memory, S3 and JournalS3 | No eviction of unflushed durable payload. Measure the share consumed by durable work; the Memory planning floor alone does not account for this demand. |

## 8. Release gates, rollout and rollback

**Correctness gates:** no `R > B` on bounded nodes, no reset of referenced arenas, no disagreement in replica capacity, no count-based retention regression, and no readiness deadline mapped to −1. With an intentionally infeasible workload, require explicit admission failure or pending activation and zero budget overshoot, not successful writes.

**Healthy live workload gates:** positive produce and consume counts, zero final delivery failures, zero stalled partitions, discontinuities and skipped offsets. Require no persistent deferred successors or recurring capacity-driven quarantine. A zero error count with no consumer progress is a failure. Review peak lag, seals/s, SM request volume, registration retries and repair attempts. Compare throughput and p99 against the healthy baseline over repeated runs; agree on a tolerance before declaring a performance win.

**Rollout:** collect a baseline, deploy compatible SM and EN builds to a test cluster, verify heartbeat feedback, and canary the healthy and first failing densities. Increase density only after checking the previous gates. Apply the 4 MiB minimum to fresh high-density topics, not as an unannounced global change. Re-run the full matrix only after the focused cases pass. Record per-case capacity policy with benchmark results.

**Rollback:** stop increasing load if p99, seal traffic, slow-consumer expiry or quarantine deteriorate. Reduce offered load or add capacity first. Revert the provisioning override for future streams; that does not change existing streams. Use the normal replica-safe rollout procedure for code rollback. Do not restart every Memory replica together. An older primary can resume growth toward the original maximum, so verify the original policy fits before reverting. There is no database migration to undo.

## 9. Remaining risks and deferred work

- A rapid increase in density does not immediately shrink earlier large arenas. The old window must turn over naturally. Cold retained history can dominate even after all spares are drained.
- Initial placement is not cluster-wide admission across independent sweeps. Stale reports, skew or simultaneous onboarding can still cause EN rejections. If this is material, evaluate short-lived placement commitments reconciled against EN reports, plus capacity-aware repair candidate selection.
- The multiplier expresses minimum-window density, not the actual size distribution, peer pinning or non-Memory load. Measure mixed workloads before considering a separate reserve for durable traffic. Monitor heartbeat size and controller cost as node count grows.
- A one-slot window may need two physical arenas during replacement. Minimum-window admission is necessary, not sufficient for every transient. Reserve operational headroom rather than provisioning exactly to the byte limit.
- If P2 becomes necessary, SM must publish the new policy and monotonic trim consistently in MySQL and Raft, propagate it to replicas and brokers, and test failover and consumer reset. Never implement P2 by simply removing the S3 guard in `cache_under_pressure()`.

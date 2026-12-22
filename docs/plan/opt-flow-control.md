# Replication flow control: performance assessment and optimization plan

## Overview

**Decision: keep pre-append admission. Optimize the work done on successful appends and at the downstream writer, not the replication protocol.** The strongest reproducible cost is on single-entry replicated writes. The largest relative slowdown is in a deliberately saturated in-process channel. Those observations answer different questions. Neither is a measurement of end-to-end Kafka performance.

### Current revision: decision and next actions

**RF=3 single-entry primary work is 6.6% above the pre-admission build in the latest comparison. Including local drain and simulated ACKs, the difference is 4.2%.** The 16-entry RF=3 raw and grouped completion differences are 0.1% and 1.2%. RF=1 single-entry primary work is still 3.8% higher. Prioritize the empty-target fast path and verify the writer change under pressure. Do not redesign reads or introduce a lock-free admission algorithm on this evidence.

| Revision | Role in this report | Qualification status |
| --- | --- | --- |
| `2542596` | Before pre-append admission. Historical reference only. | Could lose an individual forward on capacity failure. Not a rollback choice. |
| `c524c90` | Original admission implementation with per-item writer frame refunds. Called **protected** in the historical comparisons. | Measured in A, B and C. Superseded by ordering and fencing fixes. |
| `297cce0` | Reviewed implementation. **P0-B batch frame release has landed**; P0-A and P1 remain proposals. | Measured in C. Development control for future patches; not certified by a distributed benchmark. |

The [review findings](../archive/flow-control-issues-neon.md) explain why a full revision rollback would be inappropriate. `297cce0` checks seal eligibility before reserving controls, distinguishes `AppendOutcome::DownstreamDenied` from `ExtentFull`, and propagates refusal through `DrainRunOutcome` and the post-rollover retry loop. A smaller job must not overtake a denied head. A fenced epoch or a tick not due for sealing must not inflate denials. Preserve those changes even if writer batching is reverted independently.

### Series C: three-revision comparison

Twelve matched rounds used the series B store fixture and both shared-channel cases. Each round ran all three binaries on the same store CPU, rotating CPUs 8, 16, 24 and 32. All six execution permutations ran twice. The two earlier series B binaries were reused and the reviewed revision was compiled with the same release harness. The `297cce0` drain adapter uses `take_for_batch()` and calls `Usage::release(count, 0)` once per **nonempty** drain before the guard returns bytes. The older revisions use their original extraction semantics. Calling the surviving test-only `take_with_bytes()` on the new build would incorrectly measure per-frame releases again.

The three time columns are medians of round means. `P` and `C` are primary and local completion ns/entry, `R` is ns/read request, `Q` is elapsed ns/completed frame. The two change columns compare `297cce0` to the indicated reference **within these rounds**. The final columns show the middle 50% of paired percentage changes and the number of slower rounds versus `c524c90`.

| Case | `2542596` | `c524c90` | `297cce0` | vs. `2542596` | vs. `c524c90` | Paired middle 50% | Slower |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| P Single RF1 | 688.23 | 719.60 | 714.06 | +3.75% | -0.77% | -3.76% to +2.98% | 6/12 |
| P Single RF2 | 784.28 | 848.16 | 838.40 | +6.90% | -1.15% | -2.90% to +2.19% | 6/12 |
| P Single RF3 | 869.43 | 939.04 | 926.93 | +6.61% | -1.29% | -2.91% to +0.75% | 4/12 |
| P Raw ×16 RF=3 | 301.87 | 297.77 | 303.13 | +0.42% | +1.80% | -2.23% to +4.85% | 7/12 |
| P Grouped ×16 RF=3 | 357.56 | 358.35 | 371.52 | +3.91% | +3.68% | +1.84% to +6.35% | 9/12 |
| C Single RF1 | 746.11 | 775.57 | 762.46 | +2.19% | -1.69% | -4.57% to +1.97% | 6/12 |
| C Single RF2 | 1053.74 | 1131.25 | 1103.41 | +4.71% | -2.46% | -4.25% to +0.35% | 5/12 |
| C Single RF3 | 1220.04 | 1320.73 | 1270.84 | +4.16% | -3.78% | -5.38% to -2.45% | 2/12 |
| C Raw ×16 RF=3 | 329.18 | 327.75 | 329.40 | +0.07% | +0.50% | -3.04% to +3.58% | 6/12 |
| C Grouped ×16 RF=3 | 564.10 | 567.21 | 570.66 | +1.16% | +0.61% | -0.42% to +2.93% | 9/12 |
| R Dispatch ×1-RF3 | 353.16 | 352.83 | 317.47 | -10.11% | -10.02% | -11.57% to -8.21% | 1/12 |
| R Direct ×1-RF3 | 335.22 | 336.21 | 314.52 | -6.17% | -6.45% | -9.35% to -2.96% | 1/12 |
| R Dispatch ×32-RF3 | 463.07 | 465.51 | 432.52 | -6.60% | -7.09% | -7.80% to -6.27% | 1/12 |
| R Direct ×32-RF3 | 414.30 | 421.06 | 403.41 | -2.63% | -4.19% | -6.13% to -2.85% | 1/12 |
| Q Senders: 1 | 189.83 | 571.96 | 361.58 | +90.48% | -36.78% | -52.24% to +60.16% | 4/12 |
| Q Senders: 4 | 453.97 | 683.21 | 565.11 | +24.48% | -17.29% | -28.50% to +1.17% | 3/12 |

- **Append:** RF=3 local completion fell from 1,321 to 1,271 ns/entry versus the first admission build. The remaining gap to the historical 1,220 ns is about 51 ns, equivalent to roughly 10 ms of serial work per second at 200k entries/s if CPU-bound. The grouped primary result increased 3.7% versus `c524c90`, even as its completion result moved only 0.6%. Do not describe every path as faster.
- **Writer:** one and four senders took 36.8% and 17.3% less elapsed time per frame than `c524c90` in C. Both median improvements exceed the proposed 15% local screening threshold. The one-sender historical control itself moved from 331 ns in A to 190 ns in C. Use same-series controls and examine dispersion before attributing the difference to locks. The change also includes other fixes; a writer-only ablation on `297cce0` is still needed.
- **Read:** direct and dispatched means fell in C even though the read algorithm did not change. Combined with the increases in A and near-flat results in B, this is evidence of sensitivity to build or execution context, not a claim that frame release accelerates reads. Keep production Fetch latency and freshness as independent gates.
- **Remaining uncertainty:** synthetic drains omit socket writes, real writer suspension, service-time skew and remote reads. The production code collects frames in a vector; the probe consumes them through a black box. These tests cannot establish cancellation safety, failure recovery, distributed throughput or tail latency.

### Historical findings: original admission versus no admission

The next table and sections 2–5 preserve series A/B for comparison. Unless explicitly marked C, **before** means `2542596` and **after** means `c524c90`. Their costs are not the current writer's costs. The protocol is documented separately in [replication flow control](replication-flow-control.md).

| Question | Evidence | Decision |
| --- | --- | --- |
| Is RF=1 free of admission overhead? | Single-entry primary work increased by 23–29 ns, 3.4–4.2%. The direct and raw paths still prepare an empty reservation. | Eliminate unnecessary setup on a verified no-target path. Measure raw RF=1 separately. |
| Is the replicated single-entry increase repeatable? | Every matched pair was slower for RF=2 and for RF=3. RF=3 primary work rose 73–84 ns per entry. | Treat as real local cost. Optimize without reopening the capacity race. |
| Does batching help? | The primary increase fell to 6–12 ns per entry in the two 16-entry RF=3 cases. Some paired intervals include zero. | Preserve coalescing. Measure actual entries per forward before forecasting savings. |
| Are reads slower? | Direct reads were within about 2% in one build. Dispatch increased 7–10% in the first build but only 1–1.4% in the second. | Keep the discrepancy open. Do not change the read algorithm without a stable reproducer. |
| What is most exposed to contention? | One shared channel took 65–71% more elapsed time per completed frame in a busy-poll stress test. | Investigate writer accounting first; isolate synchronization from permit and scheduling costs. |
| Does this solve the 5 Gbps bottleneck? | No new bandwidth is created. No additional protocol traffic is required per successful forward. | Validate sustainable delivery, fairness, tail latency and recovery with real remote Fetch. |

### How to use this plan

- **Performance review:** sections 1–5 define the experiment, results and sources of uncertainty. Do not mix per-entry, per-request and per-frame numbers.
- **Implementation:** sections 6–10 identify what must not change, then describe independently reversible patches. P0 means priority, not approval to weaken semantics.
- **Qualification:** sections 11–14 define repeatable tests, distributed controls, decision criteria and rollback. Appendix A records the local probe contract; Appendix B preserves the per-pair deltas.

Related references: [append pipeline](pipeline.md), [arena optimization](memory-optimization-strategy.md), [Memory retention](memory-retention.md), [producer continuity](kafka-idempotent-producer.md), [force seal and repair](stream-force-seal-repair.md), [JournalS3](storage-class-journal-s3.md). The replication design remains authoritative for the protocol. This plan is about the cost of implementing it.

## 1. Problem statement and comparison boundaries

### 1.1 Why the old path is not an acceptable optimization

A primary with RF=3 normally needs one secondary acknowledgement. A fast secondary can satisfy that condition while the other path fills up. Previously the primary could mutate the local extent, send to A and fail the enqueue to B. A later frame could arrive at B beyond its expected position. That is a missing prefix, not a benign delay. Quarantine, repair, epoch changes and producer retries can cost much more than ordinary admission. No such avoided cost was measured by the local probes.

The admission-enabled implementation reserves slots and bytes on **every current forwarding target** before accepting the new data unit. If B refuses, A's unconsumed tickets are returned. A successful reservation means only that local capacity was obtained. It does not confirm a TCP write, remote apply, journal completion or quorum. A transport fault after publication is still ambiguous.

The workload that motivated the change reached 262,041 produce records/s with 435 final delivery errors on one RF=3 rerun. Those historical figures describe the incident, not either side of the controlled microbenchmarks. The goal is sustained, correct delivery under the actual network budget, not recovering an unsafe peak append count.

### 1.2 Four clocks, four different questions

| Measurement | Timed region | Unit | What it does not establish |
| --- | --- | --- | --- |
| Primary append | Request execution through return from the handler or grouped writer, including reservation and enqueue when replicated | ns per logical test entry | Time until a remote replica persists or acknowledges the data |
| Local completion | Same start, through local receiver drains, simulated cumulative watermarks and response collection | ns per logical test entry | Client latency, network RTT, or time spent waiting for a real secondary |
| Active read | Build the request, process it, validate count, consume the response object | ns per read request | Full payload scan, wire throughput, cold-object latency or mixed-load p99 |
| Shared shard | Concurrent producers and one spinning consumer completing a fixed frame count | elapsed ns per completed frame, inverse aggregate rate | Per-thread CPU time, lock wait in isolation or cluster throughput |

The completion measurement **contains** primary work. Never add the two tables. The shared-channel test is a separate workload and must not be added to either append figure. One Kafka batch can map to several logical entries or one forward; a database entry's offset span need not equal one in production.

### 1.3 What changed and what stayed fixed

| Layer | Change being evaluated | Outside this optimization |
| --- | --- | --- |
| Primary | Capacity tickets, extra view lifetime, first-init planning, byte and frame pressure, rollback | Quorum calculation, journal durability, timestamp and sequence semantics |
| Downstream writer | Shared usage mutex, explicit tracked frames and charged bytes extending through vectored write | Number of normal forwards, TCP protocol, peer membership |
| Secondary | Primary forwarding helpers were reorganized; no new admission step in secondary apply | Gap detection, checksum validation, quarantine and healing |
| Reader | No admission operation in the read handler | Visibility bound, zero-copy arena reads, retention and Fetch routing |
| Observability | Pool statistics sample each shard under its usage lock and export pressure signals | No background congestion timer or new per-append RPC |

## 2. Experimental design and interpretation

### 2.1 Test bed

| Parameter | Setting |
| --- | --- |
| CPU / compiler | AMD EPYC 9K65; `rustc 1.100.1`; optimized Rust release test binaries, locked dependencies |
| Code isolation | Separate source snapshots with equivalent temporary test probes and revision-specific sender/drain adapters. No production code changed to produce the measurements. |
| Series A | 16 paired trials, including dispatch reads and shared-channel stress |
| Series B | 12 paired trials after rebuilding the probe with a direct-read control; dispatcher timed after direct reads. No second contention series. |
| Execution order | Alternate baseline-first and protected-first. Both binaries in each store pair share a pinned logical CPU. Rotate 8, 16, 24, 32 every two pairs. |
| Store | One active Memory stream, epoch 1, fixed 64 MiB extent, 1 KiB payloads, append-time timestamps, offset span one, no producer sequence validation, extent pooling disabled |
| Replication | RF=1, 2 or 3; production bounded channel implementation, zero, one or two synthetic receivers; no socket, independent secondary process or real disk |
| Load | 128 warm-up blocks and 640 measured blocks of 64 entries each per append case. No rollover or pressure intended. |
| Completion | Every 64 entries, drain each target, advance its synthetic watermark to the last written offset, then collect responses. Validate final offsets and counts. |
| Read fixture | Separate populated RF=3 store with 49,152 entries. Quiescent active extent. Strided offsets within the first 48,000 entries. Reads of 1 and 32 entries. |
| Contention fixture | One channel, one spinning receiver, one or four producers allowed on CPUs 8, 10, 12, 14, 16. One 1 KiB synthetic frame per send. |

A release-mode test binary still has test-only code and a different binary layout from a production EN. Fixed CPU affinity reduces migration; it does not control virtualization noise, clock frequency, NUMA effects, sibling activity or code placement. Series B is a sensitivity check on the same host, not replication on independent hardware.

### 2.2 Statistical conventions

For each revision, each run contributes one average for the timed region. In each table, **before** and **after** are medians of those run averages. The percentage next to them is a ratio of medians. The paired columns instead compare the two measurements taken in the same trial. They need not agree exactly.

```text
xᵢ, yᵢ             = before and after run means in pair i
Δ ns               = median(y) − median(x)
Δ %                = 100 × (median(y) / median(x) − 1)
paired Δᵢ          = 100 × (yᵢ / xᵢ − 1)
paired middle 50%  = inclusive 25th and 75th percentiles of paired Δᵢ
slower             = count of pairs with yᵢ > xᵢ, divided by pair count
```

Statistics are calculated before rounding. Quartiles describe variability across runs, **not** a confidence interval or a distribution of individual append latencies. No per-request p99 can be recovered from these means. No runs were trimmed. Do not pool the series to hide a build-sensitive result. The number of positive pairs is a consistency check, not a causal attribution.

## 3. Append results and cost model

### 3.1 Primary execution only

All time columns are **ns per entry**. A raw request contains 16 preframed entries. A group contains 16 independent single requests passed to the grouped handler. Both generate one data forward per target per group here, but their request construction and ACK work differ.

| Case | Series | Before | After | Δ ns | Δ % | Paired median | Paired middle 50% | Slower |
| --- | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Single RF1 | A | 691.13 | 714.58 | +23.45 | +3.39% | +4.16% | +1.90% to +6.70% | 14/16 |
| Single RF1 | B | 684.39 | 712.94 | +28.55 | +4.17% | +4.23% | +0.52% to +6.42% | 10/12 |
| Single RF2 | A | 784.12 | 844.56 | +60.44 | +7.71% | +7.28% | +5.43% to +8.14% | 16/16 |
| Single RF2 | B | 786.44 | 836.18 | +49.73 | +6.32% | +6.23% | +5.68% to +6.94% | 12/12 |
| Single RF3 | A | 848.91 | 921.67 | +72.75 | +8.57% | +7.87% | +6.72% to +10.10% | 16/16 |
| Single RF3 | B | 851.22 | 934.72 | +83.50 | +9.81% | +9.15% | +8.47% to +12.43% | 12/12 |
| Raw RF=3 ×16 | A | 302.99 | 309.34 | +6.35 | +2.10% | +0.77% | -2.33% to +5.74% | 10/16 |
| Raw RF=3 ×16 | B | 299.64 | 308.98 | +9.35 | +3.12% | +4.27% | +1.66% to +5.65% | 9/12 |
| Grouped RF=3 ×16 | A | 361.05 | 372.91 | +11.86 | +3.29% | +4.49% | -0.53% to +5.87% | 10/16 |
| Grouped RF=3 ×16 | B | 363.40 | 372.65 | +9.26 | +2.55% | +0.25% | -1.45% to +4.64% | 6/12 |

In A/B, the single-entry RF=3 result is the strongest evidence of a real append regression: 28 of 28 pairs were slower across both builds. The RF=2 result is also consistent. RF=1 increased less but has no physical replication work to justify reservation overhead. Raw and grouped batches amortize ticket acquisition and publication; their smaller deltas are more sensitive to run variance. The grouped benchmark exercises `handle_append_batch_inner()`, **not** the contended follower drain.

### 3.2 Including simulated completion

These are still **ns per entry**. They include channel extraction, byte refunds, synthetic watermark handling, response consumption and the primary work above. They do not include a real socket or a remote durability wait.

| Case | Series | Before | After | Δ ns | Δ % | Paired median | Paired middle 50% | Slower |
| --- | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Single RF1 | A | 738.92 | 761.15 | +22.24 | +3.01% | +3.80% | +1.54% to +6.14% | 14/16 |
| Single RF1 | B | 742.00 | 768.40 | +26.40 | +3.56% | +3.56% | +0.10% to +5.61% | 9/12 |
| Single RF2 | A | 1044.81 | 1119.65 | +74.84 | +7.16% | +7.20% | +5.08% to +7.83% | 16/16 |
| Single RF2 | B | 1055.55 | 1120.15 | +64.61 | +6.12% | +5.93% | +5.38% to +6.30% | 12/12 |
| Single RF3 | A | 1186.00 | 1289.42 | +103.42 | +8.72% | +8.46% | +7.38% to +10.11% | 16/16 |
| Single RF3 | B | 1197.21 | 1314.97 | +117.76 | +9.84% | +9.25% | +8.68% to +12.22% | 12/12 |
| Raw RF=3 ×16 | A | 329.93 | 337.97 | +8.04 | +2.44% | +1.24% | -1.98% to +5.91% | 11/16 |
| Raw RF=3 ×16 | B | 326.94 | 338.42 | +11.48 | +3.51% | +4.68% | +2.20% to +5.78% | 10/12 |
| Grouped RF=3 ×16 | A | 558.67 | 573.66 | +14.99 | +2.68% | +3.05% | +0.16% to +4.88% | 12/16 |
| Grouped RF=3 ×16 | B | 574.19 | 583.28 | +9.10 | +1.58% | +0.44% | -0.95% to +3.19% | 7/12 |

At RF=3 the complete local delta is approximately 103–118 ns per single entry. Subtracting the primary delta suggests an additional 31–34 ns outside the handler in this fixture. This is a difference of aggregate estimates, not a timer around the mutex or a breakdown of the ACK queue. To attribute it precisely, collect same-run stage intervals and compare paired stage differences.

### 3.3 How to translate the deltas into capacity

```text
additional serial seconds/s ≈ entries/s × incremental ns/entry / 1,000,000,000
relative stage throughput   = baseline time / protected time  (same completed work)
```

In A/B at 200,000 entries/s, the single RF=3 primary delta alone represents about 14.6–16.7 ms/s of extra serialized work. Including local completion gives 20.7–23.6 ms/s, or 2.1–2.4% of one core **if all of that time is CPU-bound**. At the same entry rate, the two 16-entry completion cases imply about 1.6–3.0 ms/s. These are scaling examples, not measured CPU utilization. A production worker can block, contend, overlap secondary work, process different request sizes, or become queue-bound.

For example, a 9% increase in time for a stage that accounts for 20% of serial request cost gives about 1.8% more total cost if everything else is unchanged. If that stage is the saturated service center, its own capacity falls by about 8.3%. At high utilization small service-time changes can have much larger tail effects. Measure the actual bottleneck before applying either model.

### 3.4 Source-level accounting on a healthy append

| Operation | Before admission | Protected implementation | Likely scaling dimension |
| --- | --- | --- | --- |
| View | Existing writer-side snapshot | Single/raw additionally clone an `Arc<StreamView>` to keep the borrowed senders alive if the active view changes | Per direct append or raw batch, including empty target lists |
| Init | Check and consume when publishing | Also check `deferred_successor` and the active extent's `needs_init_forward()` when costing | Per reservation, not per record in a group |
| Physical slots | `try_send()` on each sender after mutation | `try_reserve_many()` before mutation, consume permits during publication | Per target; the old send also had channel synchronization |
| Byte budget | Atomic increment with refund on failure; batch refund on writer completion | Update shared `Usage` under a short per-shard mutex | Each successful target reservation, failed attempt or release |
| Frame count | Bounded channel managed available slots | Channel still enforces hard capacity; additional tracked occupancy drives the soft policy | Each extraction and reservation in `c524c90` |
| Rollback | Could publish only a subset after local mutation | Earlier tickets drop and refund on later failure | Number of targets visited before failure |
| Fan-out | Clone frame metadata and shared payload handles | Same payload sharing plus a `SmallVec` of tickets with two inline positions | Ordinary RF=3 needs no ticket-vector heap growth; larger fan-outs can spill |
| Clock | No backlog clock | `Usage::refresh()` checks counters first; reads `Instant` only for high or already tracked occupancy | Below threshold there are still comparisons, not a compulsory time syscall per record |

This table describes work found in the diff. It does not prove which instruction accounts for each nanosecond. Cloning an `Arc` changes a reference count, not the entire view or payload. Likewise, the new mutex is not equivalent to adding a blocking network wait: it protects local state only, though a contended thread can still be delayed.

### 3.5 Cases not represented by a 16-entry batch

- A raw request with a duplicate prefix reserves only its effective new payload. Duplicate-only traffic is not a valid proxy for fresh replication.
- Group and follower jobs can conservatively cost a remaining suffix larger than the eventual published prefix. Refunds prevent leaks, but a large estimate can cause a refusal a smaller group would avoid.
- Split appends plan multiple individual forwards plus initialization and checksums before new suffix mutation. There is more planning work and the frame limit can bind first. Do not extrapolate one-ticket-per-batch results to a split.
- Autonomous rollover can reserve controls separately. A real single-entry workload can incur this additional work many times per second with small extents. A 64 MiB fixed arena deliberately excludes it.
- The hot path used no sequence tracking, JournalS3 reservation or real network reader. These can change both absolute cost and contention. They are qualification cases, not optimizations to bypass.

## 4. Read assessment: separate dispatch from visibility

### 4.1 Both observations matter

Each row is **ns per request**, not ns per entry. An active in-memory read returns a shared slice; it does not copy or transmit 32 KiB merely because the response covers 32 entries.

| Case | Series | Before | After | Δ ns | Δ % | Paired median | Paired middle 50% | Slower |
| --- | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Dispatch ×1 | A | 335.34 | 369.40 | +34.05 | +10.15% | +10.08% | +6.65% to +14.10% | 16/16 |
| Dispatch ×1 | B | 352.92 | 357.73 | +4.81 | +1.36% | +1.80% | -0.79% to +9.31% | 8/12 |
| Direct ×1 | B | 337.20 | 331.77 | -5.43 | -1.61% | -1.16% | -4.07% to +4.08% | 5/12 |
| Dispatch ×32 | A | 425.96 | 456.03 | +30.07 | +7.06% | +6.82% | +5.33% to +7.96% | 16/16 |
| Dispatch ×32 | B | 458.94 | 463.66 | +4.72 | +1.03% | +1.68% | +0.32% to +2.16% | 10/12 |
| Direct ×32 | B | 411.94 | 416.32 | +4.38 | +1.06% | +0.75% | -0.46% to +1.96% | 8/12 |

Series A showed about 34 ns extra on the single-entry dispatcher and 30 ns on the 32-entry dispatcher. All 16 pairs moved in the same direction for each. This cannot be dismissed as a single outlier. Series B added direct measurements, changed the test binary and timed direct reads before dispatch. Both dispatch deltas then fell to about 5 ns; the direct deltas were small and had opposite signs. The direct and dispatched measurements must not be subtracted as if they were the same sequence of CPU cache states.

Measured future sizes were unchanged in B: `handle_read()` 2,384 bytes, `handle_frame()` 2,928 bytes. This rules out a larger future object as the simple explanation in those binaries, not instruction placement, inlining, cache alignment, branch history, layout of the surrounding stream or host noise. The defensible conclusion is **no new gate operation on the read path; a build-sensitive dispatch effect remains unresolved**.

### 4.2 What the read path actually does

The [request dispatcher](../../components/extent-node/src/store/mod.rs) routes `Opcode::Read` to the [read handler](../../components/extent-node/src/store/read.rs). The handler pins the stream map, obtains `snapshot_for_read()`, determines whether the primary is standalone for this epoch, and chooses the applicable committed end. An active replicated primary, or an extent locally sealed but not yet quorum sealed, must not expose the uncommitted tail. The in-memory result returns a bounded arena wire slice.

There is no `Fanout::reserve()`, `Usage` lock, pressure check, new replication RPC or extra payload copy in that sequence. The lock-free snapshot does not mean a read has no cache-coherence cost. Writers may still change the view or committed frontier. Do not remove visibility checks to improve a microbenchmark.

### 4.3 Read-side follow-up before changing code

1. Keep the same probe binary for both routes within a revision. Choose the order at runtime and counterbalance direct-first and dispatch-first trials. Warm each route independently on the same fixture. Repeat with fresh builds and with a production-profile request driver.
2. Vary the working set: a repeated hot offset, sequential Fetch-like access and the original stride. Record empty reads at the frontier separately from reads returning data. Validate the returned base, count, payload and maximum visible offset.
3. Compare idle readers with concurrent appenders on the same stream, another stream sharing a shard and an unrelated shard. Record delivered bytes, request count, time waiting for new data and the age of the latest committed record. An empty read can be faster while the consumer sees worse freshness.
4. If a repeatable increase remains, compare instructions per request, branch misses, i-cache and data-cache misses, context switches and stack traffic. Use sampled profiling where permitted. Keep trace collection off in one matched control so instrumentation overhead is visible.
5. Isolate the production broker and socket path next. Do not change read routing, high-watermark rules or arena lifetimes on the basis of these handler-only measurements. A separate read optimization needs a reproducible case, a source-level mechanism and a test preserving visibility during rollover.

## 5. System impact and the shared downstream writer

### 5.1 Contention experiment

Historical series A only; see the overview for the updated comparison. Each trial completes 262,144 synthetic 1 KiB frames on **one** channel. The receiver repeatedly calls `try_recv()` and extracts up to 256 frames per drain. The producer side uses the old `try_send()` or the protected one-target reservation and publication. Pacing keeps the experiment below the intended soft threshold. The channel remains highly active; there is no socket sleep, remote ACK or synchronous disk work.

| Case | Series | Before | After | Δ ns | Δ % | Paired median | Paired middle 50% | Slower |
| --- | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Senders: 1 | A | 331.37 | 547.55 | +216.18 | +65.24% | +78.64% | +69.24% to +85.54% | 13/16 |
| Senders: 4 | A | 440.44 | 753.44 | +313.00 | +71.07% | +66.60% | +55.93% to +88.29% | 15/16 |

| Senders | Baseline aggregate rate | Protected aggregate rate | Rate change |
| ---: | ---: | ---: | ---: |
| 1 | 3.02 M frames/s | 1.83 M frames/s | -39.5% |
| 4 | 2.27 M frames/s | 1.33 M frames/s | -41.5% |

Time per completion and throughput are reciprocals. A 65% increase in time is about a 39% reduction in the capacity of that **isolated stage**, not a 65% drop in cluster throughput. These elapsed times are not per-request latencies or CPU nanoseconds summed across threads. The receiver can contend much more aggressively than a real writer waiting on TCP. Conversely, a real congested peer can hold bytes much longer than this synthetic sink.

### 5.2 What the experiment does and does not isolate

In `c524c90` the sender takes the shard lock after obtaining real slots. It refreshes pressure, updates usage and returns a ticket. The receiver takes the same lock for each `QueuedFrame::take_with_bytes()` to release a tracked frame. `BatchBytesGuard` takes it again to refund accumulated bytes after the write. A busy sender and receiver on different cores can repeatedly transfer ownership of the usage cache line. The stats collector can also touch the lock during sampling.

The old byte counter was also shared and used atomic read-modify-write operations. The A/B diff additionally changes permit acquisition, rollback bookkeeping, object layout, branch paths and channel scheduling. **The result identifies a costly stage, not a measured mutex-only fraction.** Attribute gains with independent patches and counters. At minimum record frames per actual writer batch, reservations per data frame, release calls, sampled time waiting for and holding the lock, receiver runnable time and successful completions.

### 5.3 Memory, retained work and allocations

Measured `size_of` values in the release test builds, in bytes:

| Value | Before | Protected | Difference | Interpretation |
| --- | ---: | ---: | ---: | --- |
| `Stream` | 1,272 | 1,224 | −48 | Includes changes to inline fields and layout; do not attribute the whole saving to one removed counter. |
| `DownstreamSender` | 32 | 24 | −8 | Many handles can refer to the same underlying shard. |
| `QueuedFrame` | 272 | 272 | 0 | No growth per queued frame in these binaries. |
| Old atomic pair vs. `Mutex<Usage>` | 16 | 64 | +48 | Accounting values only. The old two allocations and new shared allocation have different metadata. |

These are not RSS or allocation counts. Do not add the inline sender saving again to every enclosing `Stream`. The queue does not preallocate one payload per frame at the maximum size. Shard weights count each target's work even when payload storage is shared. A small shared slice can keep an entire arena alive. In a memory-pressure run, record actual retained arena capacity, live views, allocation failures and RSS in addition to queued bytes.

The nominal physical limit is unchanged: 4,096 slots and 32 MiB per active shard. The same entry can fan out to two peers; neither 8 MiB soft pressure nor 32 MiB accounting is an additional memory reservation. The empty-shard exception for an indivisible large append can temporarily exceed the nominal byte budget. Check that exposure separately from a leaked ticket.

### 5.4 Network, fairness and availability

For two remote secondary copies, 1 KiB uncompressed entries and a remote consumer fetching a fraction `f` of produced bytes from the same primary host, estimated outbound payload is `8 × records/s × 1024 × (2 + f)` bits/s. Count physical NIC crossings, not all internal process hops. Treat RX independently on a per-direction full-duplex limit.

| Offered records/s | Replicas only (Gbps) | With one full-rate remote Fetch (Gbps) |
| ---: | ---: | ---: |
| 170,000 | 2.785 | 4.178 |
| 180,000 | 2.949 | 4.424 |
| 200,000 | 3.277 | 4.915 |
| 220,000 | 3.604 | 5.407 |
| 262,041 | 4.293 | 6.440 |

On a 5 Gbps egress budget the ideal full-Fetch ceiling is about 203,451 records/s before protocol overhead. The 6.44 Gbps example is demand, not a measured NIC rate or proof of provider throttling. No new round trip or wire payload is needed on an ordinary successful append. Denials can still add retries, response traffic and CPU; avoiding repair can save traffic. Measure both rather than assuming they cancel.

The gate is shared by `(peer, shard)`. A cold stream mapped to a hot shard can inherit its pressure. More connections distribute independent streams but do not stripe one ordered stream. A healthy RF=3 majority may finish outstanding ACKs while a non-draining minority prevents **new** all-target reservations. This is an availability question, not an argument to skip that target. Check healing with and without existing lag evidence, especially when a new stream has no quorum frontier yet.

## 6. Safety contract for every optimization

The following are acceptance conditions, not tuning opportunities. See [admission](../../components/extent-node/src/downstream/admission.rs), [downstream transport](../../components/extent-node/src/downstream.rs), [stream publication](../../components/extent-node/src/stream/io.rs) and [ACK queue](../../components/extent-node/src/ack_queue.rs).

| Boundary | Required behavior | Failure to guard against |
| --- | --- | --- |
| Fan-out | Reserve the complete planned unit on all current targets before mutation; refund unconsumed balances on every exit. | Observing capacity and racing another sender for the last slot; reserving only a majority. |
| Append state | Denying new work does not assign its offsets, advance producer state, consume a one-shot init or create a false pending success. | Treating a previously accepted prefix or completed old seal as rolled back. |
| Queue ownership | Real channel permits enforce slots. Each byte charge belongs to exactly one ticket, queued frame or in-progress writer guard. | Returning bytes on dequeue or charging twice on cancellation. |
| Ordering | Initialization before dependent data, checksum before successor data, original group ordering through retry. | Partial fan-out, rollover overtaking or suffix publication after head refusal. |
| Completion | Preserve quorum, journal, seal barriers and epoch fencing. | Counting a permit, successful enqueue or local write as a replica ACK. |
| Failure classification | Open sender pressure → `ResourceExhausted`; closed cached writer on admission failure → `SealRequired`; unrepresentable split → `PayloadTooLarge`. | Retrying a permanent size error, or requesting a seal for ordinary congestion. |
| Visibility | Preserve the high-watermark clamp, including a locally immutable extent awaiting quorum. | Exposing the local tail to readers to make read results look faster. |
| Liveness | No sleeps, capacity awaits, nested shard locks or locks spanning socket I/O. | Slowing the writer that must drain the backlog or stalling other streams sharing a shard. |

### 6.1 Freeze the empirical policy during measurement

- Start the high interval on `bytes >= 8 MiB` **or** `frames >= 1,024`. The clock is monotonic and observed on activity. Switching the high dimension without falling below both marks does not reset the interval.
- After 10 ms continuously high, latch pressure. Before latching, falling below both high marks clears the timer. After latching, resume only at `bytes <= 4 MiB` **and** `frames <= 512`. The grace is not a 10 ms append sleep.
- Reject a hard capacity miss immediately. Existing controls can bypass the soft gate but still require capacity. Keep the 64-byte minimum per emitted frame. The empty-shard oversize rule is not permission for an arbitrarily large multi-frame split.
- The code refreshes usage before and after subtracting counts. A drain can be the first observation after grace expires. Existing `try_reserve_many()` failures may occur before the usage clock is refreshed. Preserve this distinction when comparing event traces.
- Do not alter the number of connections, arena sizing, producer retry policy, quorum, journal mode or workload rate in a patch comparison. BDP is a deployment sanity check, not an input to a new feedback algorithm.

### 6.2 Control paths are not ordinary data

An autonomous rollover must obtain its checksum and any required init capacity before seal mutation or return `DownstreamBusy`. A terminal seal must fence even if control delivery fails; its explicit failed fan-out accounting is different from an admission denial. A TCP reconnect may retain the same sender. Permanent channel closure is a different condition. A new optimization may not turn uncertain delivery into an apparently clean pre-append rejection.

## 7. P0-A: remove empty-target setup from direct writes

**Reason to start here:** this is the most localized opportunity and there is a useful negative control. Single RF=1 regressed in both series even though it has no peer. The measured delta is a reference point, not a prediction of recoverable time. No probe isolated the `Arc` clone by itself.

### 7.1 Sites and change shape

[Direct append](../../components/extent-node/src/store/append.rs) in `do_append_and_respond_with_replica()` and [raw append](../../components/extent-node/src/store/append/raw_batch.rs) in `do_append_raw_batch_and_respond_with_replica()` take an owned view, then today keep a second `Arc` via `admission_view` while reserving. The final publication already checks `view.has_secondaries()`. [Grouped input](../../components/extent-node/src/store/append/append_batch_inner.rs) and [drained jobs](../../components/extent-node/src/store/append/drain.rs) already guard reservation with that predicate.

1. Leave role, epoch, sequence, size validation, duplicate-prefix handling and journal planning in place. Do not add an early success return from the append method.
2. At the current reservation point, distinguish a validated local-only operation from a replicated operation. Use the stream's authoritative role and target snapshot; `has_secondaries()` means the sender list is nonempty, not that an empty list proves RF=1. Do not use a missing route for a replicated stream as permission to acknowledge locally.
3. For the legitimate no-forward case, skip the extra admission view clone, init flag load, charge computation and ticket construction. Carry an explicit no-forward result down the existing local write and completion path. Avoid heap allocation or a second copy of the append algorithm.
4. For real targets, reserve as today. A missing reservation must never be interpreted as successful replication. Tie publication to the earlier decision; verify target identity across a deferred successor transition before relying on the saved tickets.
5. Preserve the existing lifetime of any journal reservation. A local-only JournalS3 append can still require durable journal completion even though there is no forwarding. Do not equate no peer with immediate client success.

### 7.2 Validation and decision

- Test single, raw, fully duplicate and partially duplicate requests under RF=1. Include Memory and journal-backed storage, a full extent, a restored deferred successor and exact-budget rollover. Assert offset spans, timestamp behavior and response cardinality.
- Add a test-only count of actual admission attempts. Valid local-only operations should cause zero attempts. RF=2/3 with a full or closed target must still refuse before mutation. A role or route mismatch must not become an RF=1 fast path.
- Run both RF=1 payload cases and RF=2/3 controls with the same binary shape. The local target is to recover at least half of the observed single-entry gap relative to the old implementation, with no statistically persistent regression in replicated controls. Measure raw RF=1 before claiming any savings there.
- Reject the patch if it duplicates the state machine, changes error order, adds allocations on replicated paths or makes a deferred transition rely on unchecked peer identity. A small mean gain is not worth a new correctness branch.

## 8. P0-B: verify the landed writer optimization

**Implemented in `297cce0`; local effect measured, operational qualification pending.** The original `c524c90` writer extracts the first `rx.recv()` result and drains immediately available items with `try_recv()` up to `MAX_WRITEV_BATCH = 256`. Each extraction releases one tracked frame under the shard lock. The writer holds bytes through `write_frames_vectored().await`. The new writer instead uses `take_for_batch()` and one explicit frame refund before the await. It still does not wait for larger batches. In the model below, current refers to the old per-frame reference and candidate to the new grouped release.

### 8.1 Model the possible saving

Assume `P` targets, `B` ordinary data frames collected per target in one writer batch, each from an exact single-frame reservation. Ignore sampling, controls, failed attempts and refunds of unused estimates. This model counts **usage-lock acquisitions**, not Tokio synchronization, syscalls or all CPU work.

```text
current   = P × (B reservations + B frame releases + 1 byte refund)
candidate = P × (B reservations + 1 frame release  + 1 byte refund)
saving    = P × (B − 1)
```

| RF=3, frames per writer batch per target | Current | Ideal grouped release | Acquisitions avoided |
| ---: | ---: | ---: | ---: |
| 1 | 6 | 6 | 0% |
| 4 | 18 | 12 | 33.3% |
| 16 | 66 | 36 | 45.5% |
| 64 | 258 | 132 | 48.8% |
| 256 | 1,026 | 516 | 49.7% |

At 64 frames the 126 avoided acquisitions are all on the receiver side. This is not a forecast of a 49% throughput increase. A writer that nearly always finds one frame gains nothing in this model. One `ForwardBatch` carrying 16 entries counts as **one** frame. Measure the distribution of frames per writer drain separately from entries per forwarded frame. Calculate savings from the actual histogram, not the configured maximum.

### 8.2 Proposed ownership transfer

| Transition | Physical channel slot | Tracked frame | Bytes |
| --- | --- | --- | --- |
| Ticket reserved | Tokio permit held | Charged | Estimated amount charged |
| Published | Queued | Remains charged | Actual charge transfers to `QueuedFrame`; unused balance refunded |
| Received, not extracted | Returned by channel | Still owned by frame wrapper | Still owned by frame wrapper |
| Extracted during synchronous collection | Already free | Candidate guard owns pending release | Guard owns byte obligation |
| Before the first socket await | Already free | Flush pending releases exactly once | **Still charged** for every in-flight payload |
| Completion, error or cancellation | Free | No second release | Guard refunds bytes exactly once |

Hardening proposal for the landed batch release: the current byte guard owns bytes only. The frame refund is an explicit statement after collection. There is no await in that loop, so normal async cancellation cannot interrupt collection there. Audit synchronous early exits and unwind separately; do not assume a combined guard already exists.

1. Keep the existing `BatchBytesGuard` lifetime or replace it with one batch guard that owns two independent balances. Make transfer from the wrapper explicit in one helper so a dropped or unwound item cannot silently forget a charge. Preserve normal `QueuedFrame::drop()` for items never transferred.
2. Accumulate pending extracted frame count and bytes in writer-local state during the **already synchronous** receive loop. Reuse `pending_frames`; do not allocate a second queue or clone payloads. Drain only immediately available items. Do not block readers or other producers while waiting for a batch.
3. Flush pending frame counts through the existing `Usage::release(n, 0)` semantics before writing. No guard may carry a pending frame refund across a socket await. Clear the pending count after transfer. Retain all bytes until the write attempt finishes or is cancelled.
4. If collection exits early, the drop path must settle any unflushed frames and all owned bytes. If frame release already happened, drop releases only bytes. Test both sides of that boundary as well as cancellation after the frame vector has been populated.

### 8.3 The hard part: a delayed release is observable

Tokio makes a slot available when the receiver takes a frame. If the writer defers decrementing `Usage.frames`, a sender can immediately reuse the physical slot while the old frame is still counted. Physical permits still prevent channel overbooking, but the logical count can temporarily exceed channel capacity. At a stable boundary:

```text
accounted frames = unpublished charged permits + queued items
                 + received wrappers not yet extracted + unflushed extracted frames
charged bytes    = ticket balances + queued/received charges + writer-held charges
```

A simple bulk decrement can change **policy**, not only a metric:

- At 1,024 small frames, extracting one would normally drop below high. A stalled collector that defers release while another sender observes 10 ms can latch pressure even though the real queue dipped below high earlier.
- At 513 frames with bytes already below 4 MiB, a single extraction should reopen a throttled shard. Deferring it can refuse a request which would have been admitted. The consequence is not undone by a later correct total.
- An apparent 1,100-frame peak may include frames no longer in the channel. A stats collector or another sender can see that state, even if the synchronous loop normally takes microseconds. A descheduled thread makes elapsed time unbounded by the loop count.

**Do not ship an unconditional bulk subtraction on the strength of the lock model.** First build a reference event test that replays timestamps, reservations, releases, latches and denials. Compare the proposed design to the current per-frame decisions at every externally visible admission. Include a pause after the first extraction with simultaneous slot reuse. Removing a race in data delivery is not justification for silently introducing a different overload policy.

### 8.4 Evaluate variants in order

| Variant | Intended benefit | Required proof or reason to reject |
| --- | --- | --- |
| Original exact per-frame release | Reference semantics, simple rollback | Keep if the protected writer is not a measured bottleneck. |
| Experimental accumulated guard | Estimate upper bound on synchronization savings | Benchmark-only until intermediate occupancy and boundary behavior are demonstrably safe. |
| Bounded drain under one short accounting critical section | Prevent interleaved accounting observations while applying exact release events under a single lock | Prototype only if lock order is safe. No await, blocking receive, arbitrary destructor, nested usage lock or expensive frame processing while locked. Measure sender p99, starvation and time spent inside the section. |
| Smaller chunks or immediate path near pressure | Limit time or count of pending releases | A stale pre-check alone is insufficient; a producer can cross a boundary during the drain. Prove the interleaving, not just a count bound. |
| Preserve exact accounting and optimize other stages | Lowest implementation risk | Preferred fallback if equivalence needs a second synchronization protocol or healthy throughput does not improve. |

For any drain-under-lock prototype, remember that channel operations can wake tasks and dropping a charged wrapper re-enters the same lock. Review lock ordering, unwind safety and sender progress independently. Never call an existing locking release helper while already holding that mutex. Demonstrate that competing sends cannot create artificial timer transitions or stick a slot reservation behind an indefinitely running drain.

### 8.5 P0-B decision rule

- Count real acquisitions and completed frames. Demand a gain on a concurrent sink and no material penalty at batch size one. Sweep 1, 4, 16, 64 and 256 frames with both contiguous and bursty arrivals.
- Target at least a 15% reduction in elapsed time per completed frame versus `c524c90` for the saturated one- and four-sender cases, then confirm the effect with a sleeping socket-like writer and real loopback. This is a proposed screening target, not an observed speedup or a sufficient release gate.
- Reject if denials change in the deterministic policy traces, credits leak on cancellation, pressure remains latched after the low marks, shared-shard p99 deteriorates or the implementation requires sleeping to form batches. Keep the simpler exact path if results are inconclusive.

## 9. P1: remove avoidable work on replicated appends

### 9.1 P1-A: borrow the stable view instead of cloning it unconditionally

**Hypothesis:** the extra strong reference on every single and raw request costs atomic reference-count operations and cache traffic. It is not a deep copy. The current ownership is deliberate: permits borrow the sender list, but the code can replace `view` after `try_resume_deferred_successor_on_stream()` installs a successor.

A safe experiment is to give the original owned snapshot an immutable binding that outlives the tickets. Use that same snapshot for reservation and normal publication. Only materialize an additional, separately owned publication snapshot on the uncommon successor-resume branch. Keep both lifetimes explicit. Check that the admission target set is still the publication target set and that init planning covers the new extent. If this cannot be expressed simply in safe Rust, keep the clone.

| Path | Required check |
| --- | --- |
| Stable active extent | No extra strong reference solely to satisfy the common reservation lifetime. Identical publication count, order and payload. |
| Deferred successor resumes | Existing reservation includes possible init; use the actual successor metadata and current extent ID when sending. Never send an init twice or to a different set of peers. |
| Deferred successor cannot resume | Refund all unused ticket balances; leave the retry behavior and journal reservation cleanup intact. |
| Capacity or validation error | Original pre-mutation behavior and error code. Do not move the timestamp or sequence change earlier to simplify borrowing. |
| Eviction / exact arena budget | Do not extend an old view into a recycle point. Retain only the necessary sender handles in the existing [rollover path](../../components/extent-node/src/store/append/rollover.rs). |

Benchmark a build with this change alone against the protected reference and the P0-A version. Compare RF=2, RF=3, tiny and 1 KiB payloads, stable and frequent successor changes. Instrument reference operations only in a diagnostic build. Reject a change that trades one view clone for multiple per-target sender clones, adds heap traffic, uses unsafe lifetimes or retains retired arenas longer.

### 9.2 P1-B: compute the charged suffix once when the information already exists

The current group and follower paths obtain one reservation when the first eligible new entry is found. The estimate sums `payload length + ENTRY_HEADER_SIZE` across the remaining slice. `get_or_insert_with()` avoids repeating the scan for every eligible entry in the same turn. This is an extra linear pass, **not** intrinsically quadratic behavior. Measure it before introducing additional metadata.

The drain path already walks jobs to form a same-epoch run. It currently uses `MAX_COALESCED_RUN_WIRE_BYTES = 8 MiB`, `MAX_COALESCED_RUN_JOBS = 1,024`, and `PER_ENTRY_WIRE_OVERHEAD = ENTRY_HEADER_SIZE + 32`. Those numbers look like the pressure thresholds but serve different purposes. The wire estimate includes extra bytes that are not the admission payload. Passing `run_wire_bytes` directly would overcharge.

1. During an existing pass, accumulate the exact encoded forward payload estimate separately from the wire-size guard. Use checked arithmetic consistent with existing limits. Avoid a new length vector or per-entry heap allocation.
2. Subtract only entries already passed before the first eligible new entry; retain the same conservative remainder as today. Compute the 64-byte charge floor **once per actual grouped frame**, not per constituent. Include any init as a separate charge and slot.
3. For a retry on a new extent or changed run boundary recompute the correct remaining suffix. Earlier skipped duplicates, errors and previously published entries cannot be charged again. If no new work remains, do not reserve.
4. Do not reuse a post-commit metric sum for a pre-mutation decision. The sum over committed payload lengths excludes headers and arrives too late. If grouped input has no equivalent earlier pass, leave its current bounded scan alone.
5. Leave split planning (historical; removed by the [single-extent contract](record-batch-no-split.md)) separate. A split's per-entry forwards, individual floors, checksums and successor init controls are not equivalent to one grouped frame.

Example: sixteen 1 KiB payloads with 16-byte entry headers require `16 × (1,024 + 16) = 16,640` bytes for one grouped payload. The run wire estimate is `16 × (1,024 + 16 + 32) = 17,152`. After a three-entry skipped prefix the remaining grouped payload estimate is 13,520 bytes, not 17,152 or 13,312. Add a separate 64-byte init only when needed.

Test counts 1, 2, 16, 64, 256, 1,024 and the first item beyond the job cap. Include mixed lengths, absent payloads, duplicate prefixes, invalid spans, mixed epochs, partially fitting extents, journal denial and a failed last target. Compare planned slots/bytes and actual publication frame-by-frame against the reviewed build. Measure avoided work against the added arithmetic in the RF=1 case.

## 10. P2: investigate only with evidence of a remaining bottleneck

### 10.1 Conditional alternatives

| Proposal | Why defer | Evidence required to reopen |
| --- | --- | --- |
| Atomic counters on the healthy path, lock only near pressure | The byte limit, empty-shard exception, high interval and low-water latch form a joint decision. Independent relaxed loads can admit an inconsistent combination. CAS retries can cost more than a short lock. | Replicated service remains CPU-limited after simpler patches, profiles isolate usage synchronization, and a small model proves reservation, rollback and elapsed-time behavior. |
| Separate metrics counters or sampled contention tracing | Monitoring can itself add cache traffic or lock time. | Matched scrape-on/off tests demonstrate an effect. Keep diagnostics bounded and off by default. |
| Per-stream subqueues or per-peer replay | Changes fairness, memory ownership and ordering rather than optimizing the current mechanism. | A separate design with an explicit recovery and durability contract. Not part of this work. |
| Dynamic BDP window or larger hard limits | Changes admission behavior and masks the original bottleneck. Extra backlog can pin more arena memory. | Independent operational evidence after the fixed-policy comparison; never conflate this with CPU optimization. |
| Read algorithm changes | Direct path does not enter admission. Changing visibility or routing introduces different correctness risks. | Repeated production-profile read regression isolated to a specific read operation. |

If exploring atomics, require a defined point where a reservation becomes visible, one cross-counter accounting invariant, a proof that two contenders cannot both use the idle oversize exception, and a model for the last-slot race, cancellation and stalled threads. Do not replace real channel permits with a hand-maintained estimate. The default outcome of P2 may be **no change**.

### 10.2 Accounting and profiling discipline

Start with existing counters. Temporary local counters should be per worker or sampled, not another shared atomic increment on every healthy append. Separate time waiting to acquire the lock from time inside it. Report the sampling fraction and a disabled-instrumentation control. Sample `Instant` consistently; do not introduce a new always-on timed operation to evaluate removal of a sub-100 ns cost.

| Existing signal | Useful diagnostic | Limitation |
| --- | --- | --- |
| `en_downstream_denials_total` | Compare rates against successful appends and pressure events. | Failed shard reservations, not unique requests. Hard, soft and closed causes share the counter. |
| `en_downstream_throttled_shards` | Whether active shards have latched pressure. | Hard denials may occur with no soft latch. A scrape does not advance the timer. |
| `en_downstream_max_shard_frames`, `en_downstream_max_shard_bytes` | Identify pressure in a single shard rather than only a node-wide mean. | Sampled maxima, possibly different shards. A delayed frame refund could distort them. |
| `en_memory_downstream_queued_bytes`, `en_memory_downstream_budget_bytes`, `en_downstream_active_shards` | Compare charged work, nominal capacity and topology. | Charges include outstanding tickets and writer-held payloads, not just the channel. Not RSS. |
| `en_downstream_dropped_frames_total` | Investigate explicit failed terminal control fan-out. | Not a general count of transport losses or ordinary pre-append refusals. Historical semantics differ. |
| `en_ack_timeouts_total`, `en_streams_quarantined` | Correlate lag, post-accept uncertainty and integrity failures. | A Kafka timeout alone does not distinguish a clean denial from a lost response. |
| `en_secondary_heals_triggered_total`, `en_secondary_heals_ok_total` | Correlate minority recovery with the first sustained loss of progress. | Not equivalent to epoch counts. Inspect the actual SM decision. |

[Prometheus](../../components/extent-node/src/metrics/prometheus.rs) and [OTLP](../../components/extent-node/src/metrics/otlp.rs) must agree. The pool aggregates current handles; writer replacement can reset contributions. Capture topology changes. For a diagnostic build only, add low-cardinality outcome categories for hard slots, bytes, soft latch and closed sender. Sample requested and emitted costs, writer batch size, time from receipt to frame refund, socket write duration and oldest pending watermark. Avoid stream IDs, producer IDs and network addresses as unbounded production labels.

## 11. Correctness qualification before accepting a speedup

### 11.1 Existing regression anchors

Use the tests as starting points, not evidence that the proposed code has passed. For regression qualification, use the reviewed implementation including the two additional ordering and fencing tests. The local performance probes are separate and the commands below do not recreate those temporary probes.

| Existing test | Invariant to retain or extend |
| --- | --- |
| `sealed_epoch_does_not_return_downstream_busy_or_increment_denials` | Fencing and eligibility checks must precede control reservation. |
| `post_rollover_batch_and_drain_denial_do_not_let_suffix_overtake_head` | Preserve refusal across rollover retries and later drain runs. |
| `jitter_resets_timer_and_recovery_requires_both_low_marks` | Grace resets below high before latching; both low marks are required afterward. |
| `sustained_pressure_blocks_data_not_controls_and_refunds_on_drain` | Only eligible controls bypass the soft latch. Refunds enable progress. |
| `fanout_rolls_back_all_slots_and_bytes_and_preserves_writer_charge` | Failed later target, partial ticket use, writer-held bytes and receiver closure. |
| `concurrent_admission_cannot_overbook_the_last_slot` | Exactly one contender owns the last slot. |
| `rf3_downstream_denial_preserves_offsets_sequences_and_init` | No data on the fast peer after denial, retry ordering and first-init integrity. |
| `downstream_sender_enforces_byte_budget_and_releases_on_drop` | Nominal byte bound, oversize behavior and final refund. |
| `downstream_sender_enforces_frame_cap_and_restores_bytes` | Slot exhaustion and byte-accounting recovery. |
| `drain_follower_jobs_caps_coalesced_forward_batch_wire_size` | Wire bound remains independent of charged bytes. |
| `drain_follower_jobs_caps_coalesced_run_job_count` | Existing job cap and ordering survive modified grouping. |
| `handle_read_clamps_unquorumed_autonomously_sealed_primary_extent` | An immutable but not quorum-sealed primary still hides its uncommitted tail. |
| `exact_budget_active_plus_standby_rollover_and_recycle_register` | A temporary view must not prevent reclamation when only two arenas fit. |
| `journal_s3_append_batch_inner_and_split_batch_journal_and_gate_acks` | Preserve local journal requirements through batch and split paths. |
| `idempotent_append_batch_dedup_prefix_strip_atomic_reject_and_seal_handoff` | Duplicate offsets and producer state survive handoff. |
| `detect_stalled_secondaries_distinguishes_progress_idle_rf2_and_quarantine` | Pressure is not itself proof that a peer failed. |

Run from the repository root using the normal Rust and FlatBuffers toolchain:

```bash
cargo test --locked --lib -p extent-node -- downstream coalesced exact_budget handle_read_clamps post_rollover_batch
cargo test --locked --lib -p extent-node -- split_batch idempotent_append_batch stalled_secondaries
cargo test --locked --lib -p common -p rpc -p client -p extent-node -p stream-manager -p broker-core -p protocol-kafka
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
git diff --check
```

Confirm nonzero matching test counts and inspect failures rather than relying on successful command exit alone. [The existing store benchmark](../../components/extent-node/benches/store_append.rs) is a useful independent smoke check with `cargo bench --locked -p extent-node --bench store_append`. Its standalone fixture is not equivalent to the replicated probes in this report.

### 11.2 Required new cases

| Scenario | Method | Assertions |
| --- | --- | --- |
| Last slot and partial fan-out | Race several streams for the final permit; reject first, middle and last target in separate runs. | No publication for the denied unit, all other capacities restored, no consumed offset or init. |
| Frame/byte boundary | Exercise threshold minus one, equality and plus one independently. Use frame-bound tiny payloads and byte-bound large frames. | Correct high OR, low AND, precise grace behavior, no clock reset while one dimension stays high. |
| Delayed refund | Pause at 1,024 → 1,023 and 513 → 512 with bytes low. Reuse channel slots concurrently; sample at 9, 10 and 11 ms with a controlled clock. | Same externally observed admission and recovery as the reference. No permanently inflated usage. |
| Writer cancellation | Interrupt after first extraction, midway through drain, after frame flush, during a suspended write and after error. Drop a receiver with queued items. | No double release, negative balance, leaked charge or waiting while holding the lock. |
| Mixed control and oversize work | Init plus data on the last two slots, controls while latched, oversize on idle vs. nonempty, split one slot too large. | Legal idle exception preserved; controls require capacity; permanent size failure distinguished from a retryable denial. |
| Storage and handoff | Run Memory, S3 and JournalS3; force rollover, deferred successor, partial duplicate and tail truncation. Retry after an ambiguous ACK. | Correct journal ordering and offsets, original duplicate responses, no sequence corruption or uncommitted visibility. |
| Shared shard | Pair a hot stream with a cold stream on the same shard and a control on a different shard. Pause one receiver. | No leaked permits or global head-of-line block. Report per-stream progress and worst-case latency, not only aggregate throughput. |

At quiescence assert zero outstanding ticket balance, zero queued and writer-held charges, all channel slots available for open senders, no latched pressure, and no stranded ownership or pending responses. During a suspended socket write assert that slots may already be available **while bytes remain charged**. A single end-of-run zero check cannot prove correct ownership throughout the operation.

## 12. Performance experiments and acceptance gates

### 12.1 Patch matrix and attribution

Run each future candidate first in isolation against `297cce0`, then in combination only after its own safety checks pass. Keep identical instrumentation, build flags, data, placement and client settings within a comparison. Repeat with profiling disabled. Record the exact revision of each build.

| Build | Question | Primary signals |
| --- | --- | --- |
| Historical `2542596` | What did admission originally cost? | Original deltas only. Unsafe forwarding is not a production performance target. |
| Protected `c524c90` | What did the first gate cost? | Historical performance control, not a correctness oracle for fencing or suffix ordering |
| Reviewed `297cce0` | What remains after the review fixes? | Current optimization control, including batched frame releases |
| P0-A alone | Can we restore the no-target path? | RF=1 single/raw and journal controls, admission attempt count |
| P0-B isolation: `297cce0` with only per-item refunds restored | Does reducing writer accounting help real drains? | Acquisitions per frame, elapsed ns/frame, CPU, contention, latency, gate transitions |
| P1-A alone | Is keeping an additional reference expensive on real targets? | RF=2/3 handler time, allocation and view lifetime around rollover |
| P1-B alone | Is a second scan measurable? | Group and follower cycles per entry, estimates vs. actual frame charges |
| Accepted patches combined | Do gains survive integration? | Full local matrix, loopback, per-partition delivered throughput, p99, resource usage and failure tests |

First use the original paired procedure. Repeat key cases on another host and rebuild binaries to detect layout effects. For a decision, preserve every run, check signs and variability, and compute a paired uncertainty interval over **run pairs**, not millions of correlated entries. If uncertainty overlaps a decision threshold, collect more pairs or report inconclusive. Do not drop a slow trial without an independently recorded environmental cause and both filtered and unfiltered results.

### 12.2 Local sensitivity sweep

| Dimension | Suggested settings | Reason |
| --- | --- | --- |
| Entry payload | 64 B, 256 B, 1 KiB, 4 KiB, 16 KiB, one legal large frame | Separate fixed synchronization from copying and hard byte pressure. |
| Entries per forward | 1, 4, 16, 64, 256 where legal | Quantify amortization in real frame units. |
| Frames per writer drain | 1, 4, 16, 64, 256; also report natural batch sizes | Check whether the lock model predicts observed gains. |
| RF and placement | 1, 2, 3; one higher fan-out if supported | Isolate the no-target path, second target and inline ticket capacity. |
| Scheduling | Same-thread drain, separate receiver, one and four producers, bursty and paused writer | Identify cache transfer, producer wait and tail effects. |
| Real storage behavior | Stable extent, repeated rollover, exact arena budget, partial duplicates, synchronous journal pressure | Exercise rare branches excluded by the fixture. |
| Reads | Direct and dispatched; 1 and 32 entries; active, sealed, empty and concurrent Fetch | Check visibility and dispatch noise separately from data transport. |

Begin with one-factor-at-a-time changes. Only cross the dimensions implicated by the traces. Scale the fixture or shorten the block count to avoid accidentally measuring rollover in a payload-size comparison. Preserve a separate intentional rollover case.

### 12.3 From local measurements to real traffic

1. **Loopback:** use actual codecs, TCP, secondary apply, quorum and client completion. Keep the same primary placement and verify response accounting. Compare measured send batch distributions to the synthetic probe. Loopback can expose scheduling and encoding costs but cannot establish a cloud NIC ceiling.
2. **Healthy remote deployment:** repeat RF=1 and RF=2 `t1-p1` controls, then RF=3 `t1-p1` and `t1-p5`. Fix the producer batch policy, concurrency, linger, compression, idempotence, ACK mode and delivery timeout. Record producer, broker, primary, secondary and consumer placement, effective quotas and actual cross-host traffic. Verify which partition maps to which peer and shard.
3. **Bandwidth sweep:** compare produce-only with simultaneous live remote Fetch at 170k, 180k, 200k, 220k records/s, then unlimited. Run each case for at least 300 seconds and repeat key cases at least three times, alternating builds. Keep startup, steady state and recovery traces separate. Compare at the same offered rate and also report successful delivered rate. Do not call 220k sustainable merely because enqueue succeeded.
4. **Controlled pressure:** pause one receiver for 5, 10, 25, 50 and 125 ms at several starting occupancies. A 10 ms receiver pause does not necessarily produce 10 ms above the high mark. Test a slow reader, a stalled apply path with a writable socket, a real disconnect, a permanently closed writer and actual loss of quorum separately.
5. **Recovery:** restore service and step down the offered load. Verify the latch clears, all streams progress, no accepted range is missing, and producer retries preserve order. Force an epoch transition without pressure as a negative control. For a minority outage run beyond the configured heal grace with and without a spare. Record service recovery separately from repair completion.

For each run capture per-partition delivered records/s and bytes/s; producer and Fetch p50/p95/p99/p99.9; retries by code; final errors; consumer offsets and freshness; CPU seconds per million delivered entries; TX/RX, PPS, retransmits and provider shaping evidence; admission outcomes; actual forward and drain sizes; peak usage and sampling interval; journal/arena pressure; peer watermarks, quarantine, heal attempts and epoch initiators. Record missing telemetry explicitly. Do not infer a 10 ms transition from one-second scrapes.

### 12.4 Decision gates

These are **proposed criteria**, not measured improvements. The reviewed build `297cce0` is the reference for future changes. The P0-B screen compares it to `c524c90`; isolate the writer-only effect separately.

| Gate | Pass condition | If it fails |
| --- | --- | --- |
| Safety, every run | No new capacity-induced data gap, false ACK, double refund, lost acknowledged data before retention expiry, fencing error or uncommitted read. | Stop. Revert the candidate regardless of speed. |
| Healthy cluster | Positive progress for every partition, zero final delivery errors and no unexpected producer 45/47/59, quarantine or capacity-induced epoch change. | Diagnose the first failed range and request; do not average across the fault. |
| Healthy performance | Review any matched throughput loss over 3% or p99 increase over 10%, separately for produce and Fetch. No unexplained sustained loss should ship. | Repeat to distinguish variance from regression. The local ns/entry delta is not this gate. |
| P0-A local | Recover at least half the measured RF=1 single gap with no new replicated regression. | Keep the original path if the gain is not robust. |
| P0-B local | At least 15% lower elapsed ns/frame in both stressed channel cases, no policy divergence, and evidence of a benefit with realistic drain sizes. | Drop the batching experiment or simplify it. Do not claim an improvement from lock counts alone. |
| Deliberate overload | Bounded work, explicit refusals, no capacity-induced holes or seal loops, and recovery after relief. Report all exhausted delivery deadlines. | Reduce offered load and investigate the first non-draining path. |
| Real fault | Existing quorum and durability rules hold; a recoverable majority can resume progress. | A permanent majority stall blocks rollout. Do not skip the minority or weaken ACK rules. |

## 13. Delivery sequence, canary and rollback

| Order | Deliverable | Exit evidence |
| ---: | --- | --- |
| 0 | Retain the protected reference and establish a repeatable probe | Reproduce the ranking of cases and quantify run variance. Document counter definitions. |
| 1 | P0-A: local-only admission bypass | Regression tests for standalone and journal cases, plus matched RF controls. |
| 2 | P0-B: qualify the landed writer change | Deterministic interleavings, cancellation proof, acquisition counts and realistic concurrent results. Accept or explicitly reject. |
| 3 | P1-A and P1-B as independent changes | Each has its own profile, test coverage and decision. Do not combine speculative changes simply to recover a mean. |
| 4 | Selected changes together | Full regression suite, release-build A/B report, loopback, bandwidth and fault results, read-tail assessment. |
| 5 | Limited canary → larger partition set → sustained soak | Verified new primary roles, recovery, no skewed cold partitions and stable healthy thresholds. No automatic P2 rollout. |

Make each patch independently revertible. Do not mix threshold tuning, runtime configuration, protocol changes or an unrelated arena refactor into a performance patch. Keep the old and new binary fingerprints, exact client settings and source revisions with each result. During a mixed deployment record which build actually runs the primary; a role change can invalidate a comparison without changing the workload name.

**Stop conditions:** unexplained loss of delivery, repeated refusal without recovery, divergent producer state, frame/byte leak, inconsistent terminal fencing, deadlock, sustained tail regression or a healthy partition starved behind another. Capture a time window before and after the first anomaly, including target identity, occupancy, chosen epoch end and first divergent offset. Reduce offered load if the cluster is unstable.

**Rollback:** revert the smallest responsible optimization to the last qualified admission-enabled build, preserving the `297cce0` ordering and fencing fixes. If batch release is implicated, restore per-frame release alone, not the entire older revision. There is no new runtime disable switch in this plan. Use the normal replica-safe deployment order, preserve a quorum and do not restart all volatile Memory replicas simultaneously. A rollback cannot reconstruct a missing prefix. Leave recovery and producer fencing active. Confirm subsequent contiguous delivery, no outstanding balance after drain and restored consumer freshness. No on-disk migration or wire rollback is expected.

## 14. Review record and open decisions

Every accepted or rejected candidate should leave a short durable record in the performance history. Keep the raw per-run observations alongside the revision and workload description. This document records what was measured before optimization; do not silently replace it with the newest favorable result.

| Field | Required entry |
| --- | --- |
| Candidate and reference | Revision pair, isolated patch, settings held fixed, toolchain, host type and workload placement |
| Mechanism | What work disappeared or moved; evidence from profiles, counts or traces |
| Local performance | Paired ns per entry, request or frame with units, variation, batch sizes and slowest case |
| End-to-end performance | Successful delivery, CPU, bytes, p99, per-partition minimum progress, retries and final errors |
| Safety | Fault cases, observed accounting and visibility, first anomaly or explicit absence in tested cases |
| Decision | Accept, reject or inconclusive; exact rollback revision and outstanding risk |

The highest-value unanswered questions are whether real writers drain enough frames to justify P0-B, whether the RF=1 cost is mostly removable setup, whether the read discrepancy survives a production driver, and whether a stalled minority can block an otherwise healthy majority indefinitely. If the first two improvements prove small and the system remains network-limited, stop optimizing this path. Correct overload behavior and delivered throughput matter more than the fastest synthetic queue.

## Appendix A. Reconstructing the local probes

All three series used temporary copies rather than a committed benchmark target. The repository test commands in section 11 validate behavior; they do **not** regenerate the tables. This appendix specifies how to reconstruct the workload. For durable comparisons, add the same fixture to each isolated source tree or maintain an opt-in internal benchmark with revision adapters. Preserve identical compiler flags, visibility and test-only helpers across the pair. No credentials, cloud services or production topics are needed for these probes.

### A.1 Store operations

1. Build with `cargo test --release --locked --lib -p extent-node --no-run` after adding the same local probe to each snapshot. Save the distinct test binaries. Use a current-thread Tokio test runtime. Capture binary identity before alternating execution; do not assume the latest shared target artifact belongs to both revisions.
2. For every case create a fresh `ExtentNodeStore`; register stream 903, epoch 1, extent 1, primary role, start offset zero, Memory, minimum and maximum capacity 64 MiB. Disable pooling. Install `RF − 1` downstream test channels with 4,096 slots and the ordinary byte budget. Use a 512-response channel. Check registration success.
3. Prepare a 1,024-byte shared payload, single `Append` with no producer sequence, a packed `AppendBatch` of 16 such entries with empty sequence list, and a prebuilt slice of 16 single requests. Each entry has timestamp input zero and offset span one. Payload construction and group packing are outside the timed loop.
4. In each block time either 64 cloned singles, four cloned raw requests via `handle_frame()` or four prebuilt groups via `handle_append_batch_inner()`. Take the primary timestamp before draining. For each receiver take up to 256 items using the revision's extraction and byte guard; consume the frame through a black box. No actual socket write is issued. Assert the expected 64 or four forwards per target. This stable registered extent did not require an extra init in the timed loop.
5. Advance each peer's watermark to `cumulative_entries − 1`, then collect responses and take the completion timestamp. Count both immediate and queued responses. Validate successful outcomes and the expected final response count: one per raw batch, otherwise one per entry. Final exclusive end must equal 49,152. Divide measured totals by 40,960 entries, excluding all 8,192 warm-up entries.
6. For each read case first populate the full fixture using the single-entry procedure. Use a request with no explicit S3 key, zero optional byte and offset caps, and `max_entries` of 1 or 32. For request index `q` starting at zero use offset `(97 × q) mod 48000`. Time 64 requests per block. Assert response count and pass the response object to a black box. Skip 200 warm-up blocks and average 3,000 measured blocks, or 192,000 requests. B restarts that sequence for dispatch after the direct route.

### A.2 Shared-channel operations

Use a 4,096-slot channel with the standard budget. Each producer clones a synthetic frame with a 1 KiB payload. The historical sender uses `try_send()`, the admission-enabled sender reserves one target, one slot and 1,024 bytes through the data path before `send()`. This avoids stream handling, eligibility checks and codec work. The synthetic frame is not an actual encoded Kafka record.

Start `W` producers and one receiver on a barrier, with `W = 1` or `4`. Each producer sends `262144 / W` frames. Every 32 sends, before sending local index `i`, spin while `i × W >= released + 512` using the receiver's cumulative progress. The receiver starts timing immediately after the barrier, busy-drains up to 256 frames per pass and publishes its cumulative release count after a nonempty drain. Divide elapsed time to the final frame by 262,144. This is approximate pacing, not a fixed occupancy guarantee. There is no separate warm-up interval in this test.

### A.3 Reading the next comparison

Keep direct and dispatch results separate, preserve unrounded values until the final presentation, and document any change to the pacing logic. In particular, when production extraction changes, update the adapter to use the actual production release boundary. A benchmark that continues to call an obsolete per-item API cannot validate the proposed optimization. Include a control where the receiver yields or performs real writes so the busy-poll case does not decide deployment on its own.

## Appendix B. Per-pair change ledger

For A/B, signed percentage increase in elapsed time relative to the matched historical baseline. Columns are pair indices in execution order. Odd pairs ran the baseline first; even pairs ran the protected build first. These are rounded diagnostic values; summary statistics in sections 3–5 use the original unrounded run means. `P` = primary, `C` = local completion including primary, `R` = reads per request, `Q` = elapsed time per shared-channel frame. `raw16` and `group16` are RF=3. All read cases are RF=3.

### Series A · pairs 1–8 (%)

| Case | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| P Single RF1 | +4.17 | +1.14 | +2.15 | +10.29 | +4.14 | +7.05 | +2.81 | +8.17 |
| P Single RF2 | +5.93 | +13.28 | +7.97 | +8.43 | +1.93 | +5.50 | +5.21 | +3.65 |
| P Single RF3 | +7.95 | +2.50 | +9.08 | +10.60 | +7.01 | +10.48 | +3.39 | +7.34 |
| P Raw RF=3 ×16 | -2.01 | +6.97 | +4.55 | +0.95 | +0.43 | +1.01 | +0.60 | -7.82 |
| P Grouped RF=3 ×16 | +4.60 | -0.37 | +5.66 | +8.57 | -8.80 | +2.33 | -0.95 | -1.37 |
| C Single RF1 | +3.79 | +0.84 | +1.77 | +10.10 | +3.81 | +6.56 | +2.53 | +7.76 |
| C Single RF2 | +6.05 | +12.16 | +7.71 | +7.96 | +2.28 | +5.01 | +5.10 | +3.51 |
| C Single RF3 | +8.55 | +3.46 | +9.25 | +10.42 | +7.89 | +10.65 | +4.23 | +7.82 |
| C Raw RF=3 ×16 | -1.77 | +7.45 | +4.82 | +1.10 | +1.47 | +1.25 | +1.24 | -6.91 |
| C Grouped RF=3 ×16 | +3.11 | -0.56 | +4.15 | +6.08 | -7.55 | +1.49 | -0.76 | +0.50 |
| R Dispatch ×1 | +2.91 | +4.34 | +14.38 | +4.40 | +15.02 | +12.30 | +20.26 | +8.39 |
| R Dispatch ×32 | +9.84 | +7.75 | +8.62 | +5.09 | +13.93 | +5.40 | +7.58 | +4.50 |
| Q Senders: 1 | +77.08 | +413.32 | +81.24 | +78.41 | +421.86 | +83.87 | +78.86 | -31.77 |
| Q Senders: 4 | +99.16 | +63.44 | +67.26 | +85.46 | +57.78 | +96.76 | +16.47 | +18.83 |

### Series A · pairs 9–16 (%)

| Case | 9 | 10 | 11 | 12 | 13 | 14 | 15 | 16 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| P Single RF1 | +2.32 | +5.15 | +8.12 | +1.07 | -1.00 | +4.67 | +6.58 | -0.58 |
| P Single RF2 | +7.48 | +8.05 | +2.08 | +11.19 | +6.81 | +7.51 | +7.08 | +11.34 |
| P Single RF3 | +4.47 | +10.08 | +10.18 | +7.79 | +7.54 | +18.20 | +9.02 | +5.83 |
| P Raw RF=3 ×16 | +8.15 | -8.84 | -10.74 | +5.67 | -0.12 | +19.19 | -3.29 | +5.96 |
| P Grouped RF=3 ×16 | +5.54 | +6.50 | -3.71 | -0.39 | +4.39 | +19.31 | +4.59 | +10.14 |
| C Single RF1 | +1.95 | +4.97 | +7.63 | +0.69 | -1.43 | +4.13 | +5.99 | -0.84 |
| C Single RF2 | +7.33 | +7.79 | +2.04 | +10.45 | +7.20 | +7.19 | +6.39 | +11.19 |
| C Single RF3 | +5.02 | +10.08 | +10.20 | +7.80 | +8.37 | +18.36 | +8.97 | +6.13 |
| C Raw RF=3 ×16 | +8.32 | -7.66 | -9.79 | +5.87 | +0.47 | +19.26 | -2.60 | +6.02 |
| C Grouped RF=3 ×16 | +4.48 | +6.89 | -2.50 | +0.40 | +2.98 | +18.34 | +4.29 | +7.33 |
| R Dispatch ×1 | +3.97 | +7.89 | +10.90 | +7.41 | +9.25 | +25.62 | +11.82 | +14.00 |
| R Dispatch ×32 | +6.07 | +3.43 | +5.11 | +6.74 | +7.12 | +9.60 | +6.90 | +6.56 |
| Q Senders: 1 | +294.55 | +90.57 | -37.63 | +76.81 | +83.02 | +58.76 | -9.80 | +72.73 |
| Q Senders: 4 | +69.54 | +58.00 | +100.67 | -5.97 | +164.65 | +71.69 | +50.39 | +65.94 |

### Series B · pairs 1–6 (%)

| Case | 1 | 2 | 3 | 4 | 5 | 6 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| P Single RF1 | +3.40 | +9.08 | -2.45 | +8.21 | -0.23 | +5.04 |
| P Single RF2 | +7.50 | +9.50 | +7.15 | +6.26 | +6.39 | +6.14 |
| P Single RF3 | +9.21 | +12.95 | +9.09 | +8.81 | +5.07 | +12.90 |
| P Raw RF=3 ×16 | +5.73 | +7.15 | +2.43 | +4.13 | +4.41 | -10.49 |
| P Grouped RF=3 ×16 | +4.63 | +2.29 | -2.32 | -1.40 | -1.59 | -1.33 |
| C Single RF1 | +2.74 | +8.20 | -2.95 | +7.39 | -0.69 | +4.32 |
| C Single RF2 | +7.40 | +8.43 | +6.73 | +6.16 | +5.83 | +5.50 |
| C Single RF3 | +9.31 | +13.07 | +9.01 | +9.19 | +5.81 | +12.77 |
| C Raw RF=3 ×16 | +5.91 | +7.45 | +2.90 | +4.73 | +4.63 | -9.18 |
| C Grouped RF=3 ×16 | +2.93 | +0.42 | -1.84 | -1.31 | -0.63 | -0.83 |
| R Dispatch ×1 | -2.49 | +9.04 | +13.82 | -1.52 | +1.18 | -0.55 |
| R Direct ×1 | -9.48 | +15.75 | -3.94 | -5.70 | -4.47 | -1.21 |
| R Dispatch ×32 | +2.07 | +5.26 | +0.35 | -1.58 | +2.45 | +1.73 |
| R Direct ×32 | -0.35 | +3.36 | +0.23 | -1.08 | -1.72 | +2.34 |

### Series B · pairs 7–12 (%)

| Case | 7 | 8 | 9 | 10 | 11 | 12 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| P Single RF1 | +7.18 | +6.17 | +0.25 | +3.43 | +0.61 | +6.15 |
| P Single RF2 | +5.23 | +5.83 | +3.69 | +4.05 | +6.87 | +6.21 |
| P Single RF3 | +12.53 | +7.46 | +5.50 | +12.39 | +8.81 | +9.41 |
| P Raw RF=3 ×16 | -0.67 | +5.63 | +3.39 | -2.44 | +8.69 | +5.39 |
| P Grouped RF=3 ×16 | -5.61 | +7.12 | +5.73 | -0.96 | +4.69 | +1.46 |
| C Single RF1 | +6.45 | +5.33 | -0.13 | +2.80 | +0.18 | +5.27 |
| C Single RF2 | +5.03 | +5.80 | +3.88 | +3.75 | +6.05 | +6.03 |
| C Single RF3 | +12.47 | +8.03 | +5.98 | +12.14 | +8.89 | +9.51 |
| C Raw RF=3 ×16 | +0.08 | +5.70 | +3.98 | -1.55 | +8.78 | +5.73 |
| C Grouped RF=3 ×16 | -4.76 | +4.82 | +4.62 | +0.47 | +3.98 | +1.01 |
| R Dispatch ×1 | +1.81 | +1.78 | +2.79 | +21.13 | +10.12 | -8.86 |
| R Direct ×1 | +1.14 | -1.10 | +8.87 | +2.48 | +17.73 | -1.85 |
| R Dispatch ×32 | +0.24 | +1.63 | +1.93 | -0.81 | +1.19 | +2.74 |
| R Direct ×32 | +1.97 | +1.04 | +0.47 | -0.81 | +1.95 | +1.90 |

### Series C · reviewed vs. first admission implementation (%)

These entries compare `297cce0` to `c524c90`, not to `2542596`. Each round includes the three builds as described in the overview.

| Case | 1 | 2 | 3 | 4 | 5 | 6 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| P Single RF1 | +2.79 | -11.81 | -5.20 | +3.53 | +1.98 | -0.43 |
| P Single RF2 | -2.54 | -14.70 | +3.17 | +3.98 | -4.97 | +3.62 |
| P Single RF3 | -4.05 | -14.35 | +0.34 | +3.84 | -2.57 | -2.28 |
| P Raw ×16 RF=3 | -2.38 | -16.51 | +14.21 | -2.18 | -8.56 | +14.98 |
| P Grouped ×16 RF=3 | +9.84 | -11.81 | +5.23 | +8.11 | +5.83 | +4.71 |
| C Single RF1 | +1.82 | -12.72 | -6.04 | +2.41 | +0.90 | -1.44 |
| C Single RF2 | -3.80 | -16.28 | +0.66 | +1.55 | -6.53 | +1.28 |
| C Single RF3 | -6.76 | -16.94 | -2.89 | +1.03 | -5.02 | -5.04 |
| C Raw ×16 RF=3 | -3.03 | -16.93 | +12.29 | -3.08 | -9.08 | +12.75 |
| C Grouped ×16 RF=3 | +6.06 | -11.54 | +0.19 | +4.33 | +2.68 | +1.58 |
| R Dispatch ×1-RF3 | -9.59 | -13.95 | -7.48 | -3.05 | -8.45 | +4.59 |
| R Direct ×1-RF3 | -8.54 | +2.31 | -6.79 | -9.12 | -11.55 | -3.09 |
| R Dispatch ×32-RF3 | -6.91 | +13.64 | -7.56 | -7.01 | -7.57 | -7.13 |
| R Direct ×32-RF3 | -1.71 | +14.15 | -2.23 | -3.78 | -5.41 | -3.99 |
| Q Senders: 1 | -44.89 | -28.62 | -64.32 | +56.41 | +107.11 | -60.89 |
| Q Senders: 4 | +64.33 | +23.13 | -29.00 | -3.43 | -49.82 | -28.33 |

| Case | 7 | 8 | 9 | 10 | 11 | 12 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| P Single RF1 | +11.91 | -7.73 | -3.28 | +4.88 | +2.47 | -2.38 |
| P Single RF2 | +1.27 | -1.18 | +1.79 | -3.99 | -0.41 | +1.87 |
| P Single RF3 | -3.93 | -1.57 | +1.96 | -1.39 | -0.63 | +5.26 |
| P Raw ×16 RF=3 | +0.31 | +6.12 | +4.24 | +4.43 | -0.42 | +2.87 |
| P Grouped ×16 RF=3 | -2.00 | +7.92 | +3.23 | +2.72 | +4.37 | -0.80 |
| C Single RF1 | +10.81 | -8.40 | -4.08 | +3.80 | +1.40 | -3.18 |
| C Single RF2 | -1.07 | -2.64 | +0.21 | -5.62 | -2.62 | +0.25 |
| C Single RF3 | -6.41 | -4.51 | -1.14 | -3.62 | -3.47 | +2.40 |
| C Raw ×16 RF=3 | -1.18 | +4.76 | +2.90 | +3.19 | -1.30 | +1.99 |
| C Grouped ×16 RF=3 | -3.72 | +3.69 | +0.37 | +0.24 | +1.36 | -2.22 |
| R Dispatch ×1-RF3 | -12.42 | -11.08 | -11.29 | -9.71 | -14.11 | -9.63 |
| R Direct ×1-RF3 | -12.50 | -0.98 | -5.55 | -2.55 | -10.06 | -8.76 |
| R Dispatch ×32-RF3 | -6.58 | -5.33 | -10.28 | -5.08 | -8.47 | -13.69 |
| R Direct ×32-RF3 | -3.29 | -3.06 | -7.44 | -6.12 | -6.16 | -6.76 |
| Q Senders: 1 | +71.41 | +126.50 | -51.37 | -54.83 | -35.73 | -3.26 |
| Q Senders: 4 | -0.34 | -19.80 | -6.83 | -48.06 | +5.71 | -28.13 |

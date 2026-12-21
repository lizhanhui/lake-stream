# Performance qualification — S3 and JournalS3

## Live Kafka benchmark validation

Rebuild `kafka_cluster` together with the profiling harness. In `BENCH_MODE=both`, the driver samples each partition once a second, independently of the reporting interval. A partition with acknowledged records outstanding and no deliveries for 10 seconds fails the run, even if other partitions are progressing or it later recovers. Idle, caught-up partitions are allowed. The `LIVE CHECK` line reports stalled partitions, offset discontinuities, skipped offsets and peak sampled per-partition lag (acknowledged minus delivered records). An offset reset that skips records is a failed live measurement, not a throughput improvement. Both role summaries must report nonzero deliveries and zero errors. The harness rejects live reports missing validation; single-role runs need only their requested role.

`Memory` intentionally drops overflow. Its retention window includes the active extent. After rollover is committed, `ListOffsets(EARLIEST)` reports the oldest retained offset and older Fetch requests return `OFFSET_OUT_OF_RANGE`. Use a dedicated topic and size the cache for expected lag, or use durable storage when the consumer must replay older records.

## Kafka Fetch rollover smoke · 2026-12-20 UTC+8

**Both final 120-second RF=3 checks passed.** Four brokers, 100 partitions, JournalS3 and Shanghai COS. Across the eight broker logs there were no `Fetch failed` or `Produce failed` entries. Both drivers reported zero producer errors, consumer errors and reconnects. The harness verified journal use in each run.

| Run | Produced | Successful / failed EN flushes |
| --- | ---: | ---: |
| `final-mysql` | 14,105,006 | 394 / 0 |
| `final-raft` | 13,443,922 | 390 / 0 |

A fresh Seek can still select an already-sealed mutable predecessor (code 6). An intermediate MySQL smoke also surfaced a valid offset rejected as out of range (code 1: 24,111 with trim 0 and HWM 24,128). The broker now re-seeks with a shared bounded backoff for both cases. A persistent metadata gap inside the retained range returns a retryable timeout, not an offset reset. A deterministic RPC regression covers both transitions and true out-of-range requests.

This is a robustness check, not an offset-by-offset audit or a new endurance baseline. The partial RF=2 control was cancelled and excluded. Of 11 previously flagged short metrics, four remained above threshold on three-run medians before the final broker change: MySQL RF2 1 KiB pipeline p99.9 and S2 p99.9, and Raft S2 mean and p99. The RF=2 memory comparison was not completed. No performance clearance is implied.

## Earlier RF=3 endurance runs

**Follow-up · 2026-12-20 UTC+8 · RF=3: PASS on both backends.** The working tree based on `375b3ff` repeated the same JournalS3 workload with the original Kafka driver, four ENs, 12 GiB arena budgets and disk-sized rings. Each run covered 60 producer and 60 consumer intervals ending at 1,800.0 s, with zero producer errors, consumer errors or reconnects. All four ENs per trial reported journal capacity matching the allocated ring minus its headers and had `io_uring` descriptors.

| Run | Producer errors before → after | Produced records | rec/s | Produce p99 / max ms | E2E p99 ms | Highest sampled arena GiB/EN |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `fix-raft-soak3` | 167 → 0 | 209,510,668 | 116,395 | 43.9 / 122.6 | 41.8 | 9.44 |
| `fix-mysql-soak3` | 548 → 0 | 202,828,966 | 112,683 | 44.4 / 107.5 | 42.1 | 9.38 |

The EN could reject a successor below the stream cache count limit even when the node was holding reclaimable flushed extents. In the original RF=3 run, 75 replicas per EN could each grow to 64 MiB; four cached extents each would require 18.75 GiB before spare arenas. The fix suppresses speculative standby allocation at 75% of the bounded node budget and reclaims eligible flushed prefixes and idle pool entries at rollover or flush. Unflushed data and pinned reader views remain protected. The hard limit and Kafka error handling are unchanged.

No deferred rollover warnings, broker Produce failures or expired replication ACKs were observed in these two runs. **Separate observation:** the broker still returned transient Fetch code 6 responses (14,194 Raft, 10,325 MySQL), including stale immutable extents during rollover. The consumer reported no terminal errors; the soak does not verify every offset. The [read-after-ACK gates](sla.md) also passed. These targeted reruns do not requalify RF=1/2, the prior performance flags or the entire release.

## Original qualification · `375b3ff`

**Original decision: HOLD.** Four of six candidate Kafka endurance cases passed. At RF=3 the client reported **548 producer errors with MySQL** and **167 with Raft**. Both controls also failed. The short JournalS3 matrix had no threshold crossings, but the standard suite had six flags and the [density suite](stream-density.md) had five. This run cannot certify the absence of regressions.

[Previous reports](profiling-history.md) · [Readiness procedure](readiness.md) · [JournalS3 design](../plan/eager-journal-initialization.md)

**Release candidate:** `develop` at `375b3ff` (eager JournalS3 change `51f7178`), Linux release build. **Campaign:** 2026-12-19 UTC. The six-host Tencent Cloud farm used a dedicated controller, four 4-vCPU / 15 GiB ExtentNode hosts with 200 GiB SSDs and a separate workload driver. The EN arena budget was 12 GiB per host. Objects used a fresh namespace in Shanghai COS. Tests ran serially, at the harness's full duration.

**Metadata:** MySQL 8.4.13 on the controller, or three OpenRaft/RocksDB StreamManagers on the controller, EN1 and EN2. Killing an EN process does not kill its co-located SM. Raft here refers to stream metadata, not the data replication factor. For Kafka, the four EN hosts also ran brokers; broker metadata still used MySQL. Compare changes **within** a backend, not Raft versus MySQL as if topology were identical.

## 1. Thirty-minute Kafka JournalS3 results

We ran `8e53cc1` (before the eager extent change) and `375b3ff` back-to-back for each replication factor, Raft first, then MySQL. A controller interruption invalidated an initial Raft RF=1 control attempt. It is excluded: after limiting diagnostic log volume we reran the entire window. All **12 included runs** had 60 producer and 60 consumer intervals ending at 1,800.0 s. Driver startup, teardown and sampling outside that clock are not included in throughput. No synthetic extrapolation or averaging of short trials was used.

Each fresh workload used 10 topics × 10 partitions, eight producers and eight live consumers, 1 KiB payloads, idempotence on, `acks=all`, five in-flight requests, pipeline 256, 16 KiB batches, 5 ms linger, no Kafka compression and LZ4 at the S3 layer. RF is the requested topic/data replication factor, independent of Raft group size. The runs are uniform, not the historical three-tier stress workload. The recorded benchmark banner and harness configuration agree; the measurements are not a per-partition replica audit.

### Candidate throughput and latency

Rates are records/s. P99/P99.9 and maximum columns are milliseconds. The driver labels binary MiB/s as MB/s. All runs had zero consumer errors and zero client reconnects. Consumer and producer counters are sampled independently; small count differences are not an offset-level correctness check. The [SLA](sla.md) and [chaos](chaos-testing.md) suites perform separate ACK verification.

| Backend | Gate | Produce | Consume | MiB/s | Prod p99 | Prod p99.9 | Prod max | E2E p99 | Prod errors |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| MySQL RF=1 | PASS | 103,214 | 103,214 | 100.8 | 47 | 61.3 | 421.9 | 44.3 | 0 |
| MySQL RF=2 | PASS | 105,519 | 105,519 | 103.05 | 46.7 | 60.1 | 299.8 | 44.8 | 0 |
| MySQL RF=3 | FAIL | 102,930 | 102,931 | 100.52 | 53.5 | 69.2 | 18,840 | 48.9 | 548 |
| Raft RF=1 | PASS | 103,326 | 103,326 | 100.9 | 47.2 | 60.4 | 104.1 | 45.7 | 0 |
| Raft RF=2 | PASS | 129,841 | 129,841 | 126.8 | 41.2 | 57.2 | 9,590 | 41.2 | 0 |
| Raft RF=3 | FAIL | 98,352 | 98,352 | 96.05 | 51.1 | 66.9 | 10,150 | 47.1 | 167 |

### Matched control and candidate

RF=3 deltas are descriptive only: **both sides failed**. A faster failed run is not an accepted improvement. Failed windows count 30 s intervals with at least one client producer error.

| Backend | Old rec/s | New rec/s | Δ rate | Old errors | New errors | Failed windows / 60 | Old E2E p99 ms | New E2E p99 ms | New produced records |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| MySQL RF=1 | 108,218 | 103,214 | -4.6% | 0 | 0 | 0 | 43.7 | 44.3 | 185,785,737 |
| MySQL RF=2 | 114,328 | 105,519 | -7.7% | 0 | 0 | 0 | 44.8 | 44.8 | 189,933,720 |
| MySQL RF=3 | 45,606 | 102,930 | +125.7% | 58,525 | 548 | 18 | 42 | 48.9 | 185,274,332 |
| Raft RF=1 | 103,898 | 103,326 | -0.6% | 0 | 0 | 0 | 44.3 | 45.7 | 185,986,628 |
| Raft RF=2 | 105,990 | 129,841 | +22.5% | 0 | 0 | 0 | 44.2 | 41.2 | 233,713,539 |
| Raft RF=3 | 50,580 | 98,352 | +94.4% | 87,454 | 167 | 6 | 40.8 | 47.1 | 177,034,018 |

### Resource observations and failure diagnosis

The harness allocated a real ring on each dedicated non-root XFS data mount: available bytes less 2 GiB for filesystem metadata and logs, rounded down to MiB. **Each soak used 192.64–192.89 GiB per EN**, not a 64 MiB ring. The runner checks allocation, compares reported capacity plus 8 KiB of headers with configured size, and requires positive journal traffic. Each of the 48 initial EN observations had an `io_uring` descriptor. This confirms presence, not the individual write flags used by every I/O.

Samples were collected about every 30 s until teardown. RSS, arena and ring utilization are the highest sampled single-node values; journal traffic is cumulative across all four nodes, not live occupancy. Timeouts and backpressured streams are the largest simultaneous cluster sums. A sample can miss short bursts. All sampled S3 flush error and downstream dropped-frame counters were zero.

| Backend | Build | Samples | RSS GiB | Arena GiB | Journal GiB written | Ring used | ACK timeouts | Backpressured |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| MySQL RF=1 | Control | 61 | 3.07 | 5.94 | 224.34 | 1.18% | 0 | 0 |
| MySQL RF=1 | New | 61 | 2.81 | 5.44 | 214.79 | 1.05% | 0 | 0 |
| MySQL RF=2 | Control | 61 | 6.24 | 11.5 | 235.21 | 1.21% | 0 | 0 |
| MySQL RF=2 | New | 61 | 5.53 | 9.38 | 218.49 | 1.11% | 0 | 0 |
| MySQL RF=3 | Control | 62 | 8.43 | 12 | 95.12 | 1.18% | 408 | 200 |
| MySQL RF=3 | New | 61 | 7.83 | 12 | 213.61 | 1.15% | 213 | 5 |
| Raft RF=1 | Control | 62 | 2.85 | 5.19 | 216.15 | 1.12% | 0 | 0 |
| Raft RF=1 | New | 62 | 2.96 | 5.31 | 215.89 | 1.06% | 0 | 0 |
| Raft RF=2 | Control | 62 | 5.42 | 9.81 | 219.42 | 1.04% | 0 | 0 |
| Raft RF=2 | New | 62 | 7.25 | 12 | 264.07 | 1.18% | 34 | 2 |
| Raft RF=3 | Control | 63 | 8.72 | 12 | 105.01 | 1.47% | 404 | 182 |
| Raft RF=3 | New | 62 | 8.12 | 12 | 204.35 | 1.18% | 176 | 3 |

**What failed.** In both candidate RF=3 runs, the first producer errors appeared in the interval ending at 90 s. On Raft, the six affected intervals ended at 90, 240, 1,260, 1,320, 1,380 and 1,470 s. EN logs recorded 209 rollovers without a successor on Raft and 253 on MySQL. Corresponding broker logs included code 7 (backpressure / timeout) and code 45 (out-of-order sequence): 2,106 / 525 on Raft and 2,633 / 680 on MySQL. These are failed broker attempts, including retries, **not** one-for-one client delivery failures. The observed sequence is consistent with waiting for S3 flush at rollover and subsequent retries; it does not establish the root cause. Both builds reached the 12 GiB arena limit at RF=3, whereas sampled ring use stayed under 1.5%. The evidence does not point to a full journal.

**Raft RF=2 needs attention even though it passed.** Client delivery errors were zero and throughput rose, but the worst produce latency increased from 105.8 ms to 9.59 s. The EN samples recorded 34 replication ACK timeouts versus zero. The broker logged 166 code 7 and 21 code 45 attempts. Investigate extreme pauses separately from p99. The comparator flags terminal RSS, not max latency. The sampled RSS peak was also higher (5.42 → 7.25 GiB per EN).

**Before release:** reproduce RF=3 under the same load, trace seal-to-successor delay, flush queue depth and idempotent sequence handling together, then repeat on both backends. Require zero producer and consumer errors across the full 1,800 s. Do not clear the separate Raft read-after-ACK failures on the strength of these benchmarks.

## 2. Short profiles

All **55 candidate cases** and 55 controls completed with a harness PASS. This covers the scripted catalog, not every historical custom topology. The 13 distributed cases ran for both backends on both storage classes. The in-process microbenchmark and two memory loopbacks ran once per build in the MySQL suite. Single-stream pipeline scenarios request 25 s, nine-stream scenarios 30 s (two writers per stream, pipeline 16). Kafka single-partition cases request 25 s; `KAFKA_MULTI_10X10` requests 20 s. The distributed JournalS3 runs used disk-sized rings and each reported journal writes. Each distributed short case used a ring of 192.60–192.89 GiB per EN when JournalS3 was enabled. No JournalS3 short pair exceeded the comparator limits.

Pipeline PASS means the process and summary checks passed, **not** zero append failures. The standard candidate reported 74,263 pipeline errors on MySQL and 66,660 on Raft, concentrated in 4 KiB workloads. RF=3 single-stream logs include explicit stream backpressure. MySQL JournalS3 `MULTI_STREAM_RF2_4K` reported two errors and two reconnects versus 62 of each on the control. The candidate Raft JournalS3 short matrix had none. Kafka additionally requires zero producer and consumer errors.

### In-process append and memory loopback

| Payload | Control µs | New µs | Control MiB/s | New MiB/s |
| --- | --- | --- | --- | --- |
| 64B | 0.833 | 0.822 | 73.3 | 74.29 |
| 256B | 0.857 | 0.853 | 284.91 | 286.32 |
| 1KiB | 1.142 | 1.136 | 855.19 | 859.91 |
| 4KiB | 1.423 | 1.434 | 2,746.06 | 2,724.15 |

The RF=2 memory loopbacks appear in the standard MySQL table below. Rate is successful appends/s for pipeline cases and producer records/s for Kafka. Percentiles are milliseconds. E2E is omitted for produce-only cases. Errors show control → candidate.

### MySQL standard

| Case | Old rate | New rate | Δ | Old p99 | New p99 | New p99.9 | Consume/s | E2E p99 | Errors |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `PIPELINE_LOOPBACK_1K` | 337,930 | 340,793 | +0.8% | 0.239 | 0.247 | 0.384 | — | — | 0 → 0 |
| `PIPELINE_LOOPBACK_4K` | 177,909 | 177,349 | -0.3% | 0.439 | 0.443 | 0.549 | — | — | 0 → 0 |
| `PIPELINE_CLUSTER_RF2_1K` | 128,018 | 127,437 | -0.5% | 0.54 | 0.565 | 1.3 | — | — | 0 → 0 |
| `PIPELINE_CLUSTER_RF3_1K` | 127,372 | 125,485 | -1.5% | 0.519 | 0.55 | 0.687 | — | — | 0 → 0 |
| `PIPELINE_CLUSTER_RF2_4K` | 69,958 | 69,685 | -0.4% | 1.1 | 0.939 | 202.2 | — | — | 19,472 → 17,648 |
| `PIPELINE_CLUSTER_RF3_4K` | 49,901 | 50,409 | +1.0% | 0.919 | 0.895 | 207.2 | — | — | 54,432 → 56,592 |
| `MULTI_STREAM_RF2_1K` | 611,021 | 601,247 | -1.6% | 0.663 | 0.672 | 1.6 | — | — | 0 → 0 |
| `MULTI_STREAM_RF3_1K` | 615,564 | 617,728 | +0.4% | 0.649 | 0.651 | 0.986 | — | — | 0 → 0 |
| `MULTI_STREAM_RF2_4K` | 163,645 | 163,541 | -0.1% | 6 | 6 | 209.4 | — | — | 22 → 16 |
| `MULTI_STREAM_RF3_4K` | 163,679 | 163,702 | +0.0% | 5.9 | 5.9 | 209.5 | — | — | 21 → 7 |
| `KAFKA_UNBATCHED_PRODUCE` | 65,450 | 65,107 | -0.5% | 1.7 | 1.6 | 2.5 | — | — | 0 → 0 |
| `KAFKA_BATCHED_PRODUCE` | 365,348 | 356,848 | -2.3% | 6.8 | 5.9 | 210.3 | — | — | 0 → 0 |
| `KAFKA_BOTH_NONE` | 95,459 | 93,792 | -1.7% | 0.803 | 0.815 | 0.974 | 93,792 | 2.1 | 0 → 0 |
| `KAFKA_BOTH_LZ4` | 805,413 | 826,362 | +2.6% | 1.7 | 1.7 | 3.7 | 719,171 | 3,120 | 0 → 0 |
| `KAFKA_MULTI_10X10` | 384,855 | 379,639 | -1.4% | 9.7 | 9.6 | 14.9 | 379,595 | 19.6 | 0 → 0 |

### Raft standard

| Case | Old rate | New rate | Δ | Old p99 | New p99 | New p99.9 | Consume/s | E2E p99 | Errors |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `PIPELINE_CLUSTER_RF2_1K` | 127,619 | 122,565 | -4.0% | 0.545 | 0.561 | 1.5 | — | — | 0 → 0 |
| `PIPELINE_CLUSTER_RF3_1K` | 122,264 | 125,815 | +2.9% | 0.56 | 0.547 | 0.675 | — | — | 0 → 0 |
| `PIPELINE_CLUSTER_RF2_4K` | 70,301 | 70,222 | -0.1% | 0.977 | 1.1 | 203.1 | — | — | 16,432 → 14,800 |
| `PIPELINE_CLUSTER_RF3_4K` | 50,821 | 49,903 | -1.8% | 1.1 | 0.936 | 206.3 | — | — | 73,840 → 51,744 |
| `MULTI_STREAM_RF2_1K` | 601,900 | 609,328 | +1.2% | 0.664 | 0.663 | 1.5 | — | — | 0 → 0 |
| `MULTI_STREAM_RF3_1K` | 616,138 | 610,020 | -1.0% | 0.65 | 0.666 | 1.4 | — | — | 0 → 0 |
| `MULTI_STREAM_RF2_4K` | 163,627 | 163,810 | +0.1% | 6 | 6 | 209.2 | — | — | 7 → 4 |
| `MULTI_STREAM_RF3_4K` | 163,648 | 163,776 | +0.1% | 5.9 | 5.8 | 209.4 | — | — | 30 → 112 |
| `KAFKA_UNBATCHED_PRODUCE` | 59,054 | 65,698 | +11.3% | 1.9 | 1.6 | 2.6 | — | — | 0 → 0 |
| `KAFKA_BATCHED_PRODUCE` | 353,927 | 349,301 | -1.3% | 5 | 5.7 | 209.9 | — | — | 0 → 0 |
| `KAFKA_BOTH_NONE` | 93,302 | 90,830 | -2.6% | 0.821 | 0.834 | 1.1 | 90,830 | 5.1 | 0 → 0 |
| `KAFKA_BOTH_LZ4` | 807,922 | 809,561 | +0.2% | 1.8 | 1.7 | 3.3 | 746,348 | 1,920 | 0 → 0 |
| `KAFKA_MULTI_10X10` | 382,278 | 378,875 | -0.9% | 9.7 | 9.7 | 15.5 | 378,801 | 22 | 0 → 0 |

### MySQL JournalS3

| Case | Old rate | New rate | Δ | Old p99 | New p99 | New p99.9 | Consume/s | E2E p99 | Errors |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `PIPELINE_CLUSTER_RF2_1K` | 40,144 | 41,449 | +3.3% | 2.6 | 2.3 | 6 | — | — | 0 → 0 |
| `PIPELINE_CLUSTER_RF3_1K` | 40,812 | 41,073 | +0.6% | 2.4 | 2.4 | 6.2 | — | — | 0 → 0 |
| `PIPELINE_CLUSTER_RF2_4K` | 34,501 | 35,410 | +2.6% | 3.7 | 3.5 | 7.7 | — | — | 0 → 0 |
| `PIPELINE_CLUSTER_RF3_4K` | 34,178 | 34,228 | +0.1% | 3.6 | 3.7 | 7.7 | — | — | 0 → 0 |
| `MULTI_STREAM_RF2_1K` | 178,395 | 179,510 | +0.6% | 4.5 | 4.5 | 7.3 | — | — | 0 → 0 |
| `MULTI_STREAM_RF3_1K` | 174,831 | 173,262 | -0.9% | 4.5 | 4.6 | 7.4 | — | — | 0 → 0 |
| `MULTI_STREAM_RF2_4K` | 145,826 | 148,643 | +1.9% | 6.1 | 6.1 | 12 | — | — | 62 → 2 |
| `MULTI_STREAM_RF3_4K` | 143,973 | 144,465 | +0.3% | 5.8 | 5.7 | 12.3 | — | — | 0 → 0 |
| `KAFKA_UNBATCHED_PRODUCE` | 5,691 | 5,657 | -0.6% | 20.8 | 20.7 | 24.3 | — | — | 0 → 0 |
| `KAFKA_BATCHED_PRODUCE` | 74,098 | 70,255 | -5.2% | 24.3 | 25.6 | 31.2 | — | — | 0 → 0 |
| `KAFKA_BOTH_NONE` | 37,346 | 36,844 | -1.3% | 2.8 | 3.1 | 6.8 | 36,843 | 3.8 | 0 → 0 |
| `KAFKA_BOTH_LZ4` | 234,519 | 213,088 | -9.1% | 8.9 | 9.8 | 12.9 | 213,088 | 10.9 | 0 → 0 |
| `KAFKA_MULTI_10X10` | 105,670 | 104,561 | -1.0% | 48.6 | 44.4 | 55 | 104,562 | 43.1 | 0 → 0 |

### Raft JournalS3

| Case | Old rate | New rate | Δ | Old p99 | New p99 | New p99.9 | Consume/s | E2E p99 | Errors |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `PIPELINE_CLUSTER_RF2_1K` | 41,588 | 41,856 | +0.6% | 2.4 | 2.4 | 6.5 | — | — | 0 → 0 |
| `PIPELINE_CLUSTER_RF3_1K` | 40,473 | 40,746 | +0.7% | 2.5 | 2.4 | 6.2 | — | — | 0 → 0 |
| `PIPELINE_CLUSTER_RF2_4K` | 35,719 | 35,272 | -1.3% | 3.4 | 3.5 | 7.9 | — | — | 0 → 0 |
| `PIPELINE_CLUSTER_RF3_4K` | 34,567 | 34,297 | -0.8% | 3.7 | 3.5 | 7.9 | — | — | 0 → 0 |
| `MULTI_STREAM_RF2_1K` | 175,010 | 179,014 | +2.3% | 4.1 | 4.3 | 7.6 | — | — | 0 → 0 |
| `MULTI_STREAM_RF3_1K` | 171,532 | 175,132 | +2.1% | 4.4 | 4.2 | 7.5 | — | — | 0 → 0 |
| `MULTI_STREAM_RF2_4K` | 146,765 | 147,007 | +0.2% | 5.8 | 5.7 | 11.9 | — | — | 0 → 0 |
| `MULTI_STREAM_RF3_4K` | 143,913 | 144,349 | +0.3% | 5.5 | 5.7 | 11 | — | — | 0 → 0 |
| `KAFKA_UNBATCHED_PRODUCE` | 4,489 | 4,473 | -0.4% | 23.6 | 23.5 | 29 | — | — | 0 → 0 |
| `KAFKA_BATCHED_PRODUCE` | 61,695 | 72,662 | +17.8% | 28.1 | 25.5 | 31.5 | — | — | 0 → 0 |
| `KAFKA_BOTH_NONE` | 38,208 | 37,239 | -2.5% | 2.9 | 2.9 | 6.6 | 37,239 | 3.8 | 0 → 0 |
| `KAFKA_BOTH_LZ4` | 210,268 | 228,481 | +8.7% | 10.2 | 9.3 | 13.7 | 228,481 | 10.6 | 0 → 0 |
| `KAFKA_MULTI_10X10` | 110,752 | 114,531 | +3.4% | 40.3 | 38.8 | 48 | 114,543 | 38.7 | 0 → 0 |

## 3. Performance decision

The [repository comparator](../../scripts/test_harness/report.py) flags throughput drops >10%; latency increases >20% and >0.1 ms; RTO increases >20% and >25 ms; RSS increases >20% and >0.05 GiB; and VMA increases >20% and >10 mappings. These are screening thresholds, not statistical confidence intervals. Only matching PASS/PASS cases get metric comparisons. Multiple metrics can flag one case. A failed pair cannot earn a performance pass. The comparison is one serial A/B pair per workload; these flags were not cleared by a reverse-order repeat. The older historical reports cover different hardware, traffic distributions and storage configurations. Their rates are not used as controls here.

| Group | Pairs | Metrics compared | Performance flags | Failed candidate cases |
| --- | --- | --- | --- | --- |
| MySQL standard | 16 | 130 | 3 | 0 |
| Raft standard | 13 | 118 | 3 | 0 |
| MySQL JournalS3 | 13 | 118 | 0 | 0 |
| Raft JournalS3 | 13 | 118 | 0 | 0 |
| MySQL RF=1 | 1 | 14 | 0 | 0 |
| MySQL RF=2 | 1 | 14 | 0 | 0 |
| MySQL RF=3 | 1 | 0 | 0 | 1 |
| Raft RF=1 | 1 | 14 | 0 | 0 |
| Raft RF=2 | 1 | 14 | 1 | 0 |
| Raft RF=3 | 1 | 0 | 0 | 1 |

| Pair | Case | Flagged metric | Control | Candidate | Change |
| --- | --- | --- | --- | --- | --- |
| MySQL standard | `KAFKA_BOTH_LZ4` | `e2e_avg_ms` | 1,110 | 1,650 | +48.6% |
| MySQL standard | `KAFKA_BOTH_LZ4` | `e2e_p99_ms` | 1,970 | 3,120 | +58.4% |
| MySQL standard | `PIPELINE_CLUSTER_RF2_1K` | `p999_ms` | 0.668 | 1.3 | +94.6% |
| Raft standard | `MULTI_STREAM_RF3_1K` | `p999_ms` | 1.1 | 1.4 | +27.3% |
| Raft standard | `PIPELINE_CLUSTER_RF2_1K` | `p999_ms` | 0.717 | 1.5 | +109.2% |
| Raft standard | `PIPELINE_CLUSTER_RF2_4K` | `peak_rss_gib` | 1.0322 | 1.2827 | +24.3% |
| Raft RF=2 | `KAFKA_30M_RF2` | `peak_rss_gib` | 0.0712 | 0.1548 | +117.4% |

The largest repeated short-profile pattern was RF=2 1 KiB pipeline p99.9: it rose on **both** standard backends, while p99 moved much less. In the MySQL LZ4 Kafka workload four producers shared one consumer. The producer/consumer gap grew from 67,269 to 107,191 records/s, consistent with higher end-to-end latency. No matched passing throughput metric crossed the 10% drop threshold. RSS flags use the maximum across hosts at the terminal scrape, not the time-series peak. The [density report](stream-density.md) lists five additional flags. A shared pre-existing failure is still a release blocker.

## 4. Reproduction and evidence

Use the [profiling catalog](../../scripts/test_harness/suites/profiling.py), [driver](../../benches/kafka_cluster.rs) and [runner](../../scripts/run_cluster_tests.py) on a disposable Linux farm. Rebuild all release binaries per revision, including the benchmark drivers. For standard MySQL run without a case filter. For Raft standard and both JournalS3 short runs use the 13 distributed IDs in the Raft tables. Provide credentials privately and set distinct output directories.

```bash
python3 scripts/run_cluster_tests.py run --suite profiling --cluster "$INVENTORY" --backend "$BACKEND" --dedicated-farm --profile-journal-s3 --cases "$DISTRIBUTED_CASES" --out "$OUT"
python3 scripts/run_cluster_tests.py compare "$CONTROL/results.json" "$CANDIDATE/results.json"
```

The long cases used a temporary controller wrapper, **not** a new CLI flag. For each RF, clone `KAFKA_MULTI_10X10` as `KAFKA_30M_RF1`, `KAFKA_30M_RF2` or `KAFKA_30M_RF3`; set the scenario `rf` and broker topic default to the same value, duration to 1,800 s and `BENCH_REPORT_INTERVAL_SECS=30`. Use `--profile-journal-s3`, recreate topics and verify the banner, both `TOTAL` lines, `TOTAL E2E` and all intervals. Changing duration alone would keep RF at 2. Controller-side sampling is in `snapshots.jsonl`; the per-case `kafka_cluster.log` retains interval and total lines. The completed series released the ring reservations and the final farm check found the service ports free.

## Evidence index

Run labels are relative to `results/` under the test controller's `/data/ls-375b3ff-fba9/`. Each contains `results.json`, `report.md` and case logs. Times are the recorded artifact timestamps, not start times. The controller ran exported sources without `.git`; revision labels come from the isolated local builds, not the JSON's `unknown` Git field. No credentials are needed to read these tables.

| Run | Backend | UTC timestamp | Pass / fail / error / skip |
| --- | --- | --- | --- |
| `old-standard` | mysql | 2026-12-19T08:40:44Z | 16 / 0 / 0 / 0 |
| `standard` | mysql | 2026-12-19T08:49:45Z | 16 / 0 / 0 / 0 |
| `old-raft-standard` | raft | 2026-12-19T09:11:37Z | 13 / 0 / 0 / 0 |
| `raft-standard` | raft | 2026-12-19T09:19:01Z | 13 / 0 / 0 / 0 |
| `old-journal` | mysql | 2026-12-19T08:56:58Z | 13 / 0 / 0 / 0 |
| `journal` | mysql | 2026-12-19T09:04:05Z | 13 / 0 / 0 / 0 |
| `old-raft-journal` | raft | 2026-12-19T09:26:19Z | 13 / 0 / 0 / 0 |
| `raft-journal` | raft | 2026-12-19T09:33:37Z | 13 / 0 / 0 / 0 |
| `old-soak1` | mysql | 2026-12-19T14:38:49Z | 1 / 0 / 0 / 0 |
| `soak1` | mysql | 2026-12-19T15:09:38Z | 1 / 0 / 0 / 0 |
| `old-soak2` | mysql | 2026-12-19T15:40:39Z | 1 / 0 / 0 / 0 |
| `soak2` | mysql | 2026-12-19T16:11:39Z | 1 / 0 / 0 / 0 |
| `old-soak3` | mysql | 2026-12-19T16:42:49Z | 0 / 1 / 0 / 0 |
| `soak3` | mysql | 2026-12-19T17:13:43Z | 0 / 1 / 0 / 0 |
| `old-raft-soak1` | raft | 2026-12-19T11:31:58Z | 1 / 0 / 0 / 0 |
| `raft-soak1` | raft | 2026-12-19T12:03:04Z | 1 / 0 / 0 / 0 |
| `old-raft-soak2` | raft | 2026-12-19T12:34:12Z | 1 / 0 / 0 / 0 |
| `raft-soak2` | raft | 2026-12-19T13:05:24Z | 1 / 0 / 0 / 0 |
| `old-raft-soak3` | raft | 2026-12-19T13:36:48Z | 0 / 1 / 0 / 0 |
| `raft-soak3` | raft | 2026-12-19T14:08:00Z | 0 / 1 / 0 / 0 |

## Earlier cost model inputs

<a id="101-un-overloaded-30-minute-run-15-gbps-nic-safe-bench_producers2-bench_pipeline96"></a>

[Archived 1.5 Gbps S3 benchmark (§10.1)](profiling-history.md#101-un-overloaded-30-minute-run-15-gbps-nic-safe-bench_producers2-bench_pipeline96). These are not the JournalS3 measurements above.

<a id="103-30-minute-5-gbps-cloud-kafka-benchmark--skewed-10--10-100-partitions-rf--3-storageclasss3-v0240"></a>

[Archived 5 Gbps skewed S3 benchmark (§10.3)](profiling-history.md#103-30-minute-5-gbps-cloud-kafka-benchmark--skewed-10--10-100-partitions-rf--3-storageclasss3-v0240). These are not the JournalS3 measurements above.

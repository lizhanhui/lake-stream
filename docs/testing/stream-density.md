# Stream density — release sizing through 10,000 streams

**10,000 uniform RF=3 streams passed the short capacity check on both backends.** MySQL measured 567,824 successful appends/s and Raft 626,492, with no driver errors in this case. **No skewed scenario was error-free.** Do not use the number of created streams as a sustained production capacity guarantee.

[Previous reports](stream-density-history.md) · [Readiness procedure](readiness.md) · [JournalS3 design](../plan/eager-journal-initialization.md)

**Release candidate:** `develop` at `375b3ff` (eager JournalS3 change `51f7178`), Linux release build. **Campaign:** 2026-12-19 UTC. The six-host Tencent Cloud farm used a dedicated controller, four 4-vCPU / 15 GiB ExtentNode hosts with 200 GiB SSDs and a separate workload driver. The EN arena budget was 12 GiB per host. Objects used a fresh namespace in Shanghai COS. Tests ran serially, at the harness's full duration.

**Metadata:** MySQL 8.4.13 on the controller, or three OpenRaft/RocksDB StreamManagers on the controller, EN1 and EN2. Killing an EN process does not kill its co-located SM. Raft here refers to stream metadata, not the data replication factor. For Kafka, the four EN hosts also ran brokers; broker metadata still used MySQL. Compare changes **within** a backend, not Raft versus MySQL as if topology were identical.

## 1. Why stop at 10,000?

Calder et al., [Windows Azure Storage: A Highly Available Cloud Storage Service with Strong Consistency](https://doi.org/10.1145/2043556.2043571) (SOSP 2011), describe a storage stamp typically comprising 10–20 racks of 18 disk-heavy nodes each. Its partition and stream layers were co-designed to keep the stamp within 100,000 streams and 50 million extents so the Stream Manager's metadata would fit in 32 GB. That is a **stamp-wide metadata design envelope**, not an EN throughput claim. The performance-oriented approach of Li et al., [More Than Capacity: Performance-oriented Evolution of Pangu in Alibaba](https://www.usenix.org/conference/fast23/presentation/li-qiang-deployed) (FAST 2023), also motivates checking tail latency and errors, not count alone.

The **10,000-stream cap is a test-scope decision for this four-EN farm**, not a proportional extrapolation from either system. At RF=3, 10,000 streams mean 30,000 active replicas, or 7,500 per EN if perfectly balanced. At 1 MiB each that is about 7.32 GiB of minimum payload arena per EN, before growth, retained extents, pools and non-arena memory. It is not a 32 GB Stream Manager estimate. An earlier broad sweep completed before the scope changed; larger cases are excluded from this comparison and were not repeated.

## 2. Workload and acceptance

The [density runner](../../scripts/test_harness/suites/density.py) uses [stream_density_bench](../../examples/stream_density_bench.rs), S3 storage, 1 KiB records, 32 creation workers, eight connections per primary and 32 in-flight requests per connection. Cache depth is two. Uniform cases run for 15 s after creation, skewed cases for 30 s. In skewed tests, 10% / 40% / 50% of streams are assigned 85% / 14% / 1% of traffic; growth is 4×, flush interval 300 s and upload concurrency 16. The standard cases use 2× growth, 60 s and four uploads. These are **not** JournalS3 density measurements.

The harness checks exit status, a parsed summary, at least one successful creation and zero sampled arena overshoot. This report additionally checks that every requested stream was created. A driver error is not counted as a successful append; `bp_sealed` counts `EpochSealed` / `SealRequired` separately. Percentiles cover successful operations. Error-heavy runs may have deceptively low successful-operation latency. RSS, arena and VMA values are maxima across ENs at the terminal scrape, **not continuous peaks**. p99 and p99.9 are the worst reported five-second interval percentiles.

## 3. Matched comparison against `8e53cc1`

All 16 candidate cases and all 16 matched controls created the requested stream count without sampled arena overshoot. Each backend uses the same case IDs and hardware on both builds. The MySQL pair ran control first; the Raft pair ran candidate first. Each pair is one sample. `EXP1` enables pooling; the other cases do not explicitly enable it.
### MySQL

| ID | Streams | RF | Min KiB / max MiB | Create s | Control ops/s | New ops/s | Δ | Old p99 ms | New p99 ms | New p99.9 ms |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| EXP1 | 180 | 2 | 4096/32 | 0.23 | 627,246 | 626,962 | -0.0% | 4.82 | 4.78 | 209.41 |
| EXP2 | 600 | 3 | 8192/64 | 0.7 | 612,616 | 613,221 | +0.1% | 4.13 | 4.2 | 6.56 |
| EXP3 | 10,000 | 3 | 1024/16 | 27.66 | 574,876 | 567,824 | -1.2% | 3.42 | 3.46 | 5.17 |
| S1 | 1,000 | 3 | 1024/16 | 1.17 | 599,862 | 561,917 | -6.3% | 5.1 | 6.1 | 209.53 |
| S2 | 5,000 | 3 | 256/16 | 11.35 | 298,344 | 335,219 | +12.4% | 4.82 | 4.84 | 10.89 |
| S3 | 10,000 | 2 | 256/16 | 26.98 | 343,099 | 411,162 | +19.8% | 4.9 | 4.96 | 208.9 |
| S4 | 10,000 | 2 | 256/4 | 27.5 | 584,957 | 600,275 | +2.6% | 5.62 | 5.75 | 208.51 |
| S5 | 10,000 | 3 | 256/4 | 27.59 | 466,615 | 451,998 | -3.1% | 7.56 | 7.38 | 12.83 |

| ID | Successes | Old errors | New errors | New bp_sealed | RSS GiB | Arena GiB | VMAs |
| --- | --- | --- | --- | --- | --- | --- | --- |
| EXP1 | 9,404,430 | 0 | 0 | 0 | 3.6652 | 7.1875 | 211 |
| EXP2 | 9,198,320 | 143,172 | 0 | 0 | 6.8513 | 10.5469 | 135 |
| EXP3 | 8,517,357 | 0 | 0 | 0 | 6.6871 | 7.3262 | 74 |
| S1 | 16,857,516 | 542,857 | 1,675,987 | 2,320 | 3.9818 | 10.3535 | 212 |
| S2 | 10,056,582 | 1,721,777 | 1,743,092 | 487,767 | 7.1668 | 12 | 345 |
| S3 | 12,334,862 | 3,171,347 | 2,969,928 | 1,811,900 | 6.1431 | 12 | 304 |
| S4 | 18,008,247 | 516,806 | 196,767 | 0 | 6.7487 | 8.8733 | 380 |
| S5 | 13,559,939 | 1,623,752 | 2,192,557 | 4,149 | 8.9118 | 11.989 | 368 |

### Raft

| ID | Streams | RF | Min KiB / max MiB | Create s | Control ops/s | New ops/s | Δ | Old p99 ms | New p99 ms | New p99.9 ms |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| EXP1 | 180 | 2 | 4096/32 | 0.14 | 628,268 | 627,787 | -0.1% | 5.12 | 4.99 | 209.53 |
| EXP2 | 600 | 3 | 8192/64 | 0.48 | 629,478 | 629,858 | +0.1% | 4.05 | 4.28 | 204.16 |
| EXP3 | 10,000 | 3 | 1024/16 | 16.01 | 629,035 | 626,492 | -0.4% | 3.42 | 3.27 | 4.97 |
| S1 | 1,000 | 3 | 1024/16 | 0.82 | 458,662 | 532,109 | +16.0% | 5.63 | 5.85 | 210.43 |
| S2 | 5,000 | 3 | 256/16 | 5.6 | 338,700 | 386,392 | +14.1% | 6.28 | 12.55 | 210.94 |
| S3 | 10,000 | 2 | 256/16 | 15.11 | 347,385 | 367,088 | +5.7% | 3.95 | 3.71 | 207.23 |
| S4 | 10,000 | 2 | 256/4 | 14.58 | 519,638 | 527,745 | +1.6% | 5.34 | 5.54 | 210.94 |
| S5 | 10,000 | 3 | 256/4 | 15.67 | 433,270 | 435,240 | +0.5% | 4.88 | 4.53 | 205.95 |

| ID | Successes | Old errors | New errors | New bp_sealed | RSS GiB | Arena GiB | VMAs |
| --- | --- | --- | --- | --- | --- | --- | --- |
| EXP1 | 9,416,799 | 0 | 0 | 0 | 3.6672 | 7.2656 | 234 |
| EXP2 | 9,447,872 | 0 | 0 | 0 | 7.058 | 10.5469 | 126 |
| EXP3 | 9,397,377 | 3,212 | 0 | 0 | 7.3491 | 9.1504 | 97 |
| S1 | 15,963,270 | 4,723,775 | 2,592,145 | 3,244 | 3.9806 | 10.291 | 244 |
| S2 | 11,591,747 | 2,133,791 | 2,182,819 | 559,181 | 8.0984 | 12 | 203 |
| S3 | 11,012,638 | 3,453,970 | 2,967,980 | 766,342 | 7.0808 | 12 | 288 |
| S4 | 15,832,356 | 2,934,441 | 2,699,500 | 7,921 | 6.5259 | 8.8691 | 285 |
| S5 | 13,057,190 | 5,139,360 | 5,094,527 | 68,455 | 9.1952 | 11.9983 | 249 |

## 4. Capacity decision

- `EXP1`–`EXP3` had no candidate errors or seal-required responses. `EXP3` is the largest uniform case in scope. Its short window does not establish sustained stability across a full flush interval.
- **Do not certify the skewed profiles.** At 10,000 RF=3 streams with 256 KiB/4 MiB arenas (`S5`), the candidate counted 2,192,557 other errors on MySQL and 5,094,527 on Raft. The latter is close to 5,139,360 on the pre-fix Raft build. Across all eight cases, the MySQL error count increased from 7,719,711 to 8,778,331 and the Raft count fell from 18,388,549 to 15,536,971. These are raw counts under varying achieved load. This is an existing saturation risk, not evidence of lost ACKs. The driver is not an end-to-end data-integrity oracle.
- `S2` and `S3` reached 12 GiB in the MySQL endpoint scrape. Raft S2 and S3 also reached 12 GiB. Neither the lower maximum capacity in `S4` nor the presence of three metadata managers guarantees an error-free run. Bound admission by successful throughput, errors, latency, outstanding flushes and arena headroom under the intended skew.
- No matched density throughput drop crossed 10%. The exceptions below concern latency and mappings. In particular, Raft S2 p99 rose from 6.28 to 12.55 ms even as achieved throughput rose. These are unresolved screening flags, not proof of causality.

| Pair | Case | Flagged metric | Control | Candidate | Change |
| --- | --- | --- | --- | --- | --- |
| MySQL | `S2` | `max_vma_count` | 278 | 345 | +24.1% |
| MySQL | `S2` | `p999_ms` | 8.95 | 10.89 | +21.7% |
| Raft | `S2` | `avg_ms` | 1.283 | 1.672 | +30.3% |
| Raft | `S2` | `p99_ms` | 6.28 | 12.55 | +99.8% |
| Raft | `S3` | `max_vma_count` | 225 | 288 | +28.0% |

The [repository comparator](../../scripts/test_harness/report.py) flags throughput drops >10%; latency increases >20% and >0.1 ms; RTO increases >20% and >25 ms; RSS increases >20% and >0.05 GiB; and VMA increases >20% and >10 mappings. These are screening thresholds, not statistical confidence intervals. Only matching PASS/PASS cases get metric comparisons. Multiple metrics can flag one case. A failed pair cannot earn a performance pass.

## 5. Reproduction

Always pass the allowlist: the unfiltered catalog also includes out-of-scope high-density scenarios. Run once per backend and revision in a fresh namespace; use the corresponding inventory for each.

```bash
python3 scripts/run_cluster_tests.py run --cluster "$INVENTORY" --suite density --backend "$BACKEND" --dedicated-farm --cases EXP1,EXP2,EXP3,S1,S2,S3,S4,S5 --out "$OUT"
python3 scripts/run_cluster_tests.py compare "$CONTROL/results.json" "$CANDIDATE/results.json"
```

## Evidence index

Run labels are relative to `results/` under the test controller's `/data/ls-375b3ff-fba9/`. Each contains `results.json`, `report.md` and case logs. Times are the recorded artifact timestamps, not start times. The controller ran exported sources without `.git`; revision labels come from the isolated local builds, not the JSON's `unknown` Git field. No credentials are needed to read these tables.

| Run | Backend | UTC timestamp | Pass / fail / error / skip |
| --- | --- | --- | --- |
| `old-density` | mysql | 2026-12-19T07:10:30Z | 8 / 0 / 0 / 0 |
| `retry-density` | mysql | 2026-12-19T07:19:05Z | 8 / 0 / 0 / 0 |
| `raft-density` | raft | 2026-12-19T07:31:13Z | 8 / 0 / 0 / 0 |
| `old-raft-density` | raft | 2026-12-19T08:28:22Z | 8 / 0 / 0 / 0 |

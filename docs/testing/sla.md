# Lake Stream release qualification — failover, RTO and RPO

**Follow-up · 2026-12-20 UTC+8 · Raft read-after-ACK: PASS.** The working tree based on `375b3ff` reran both failing cases (`results/fix-ready`) on the controller, EN1 and EN2 as Raft managers. The probe and budgets were unchanged. All 7,914 acknowledged records passed cold verification.

| Raft case | Initial live errors | After fix | Live reads | Verified ACKs | Handoffs | Verified retries |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| P1-1 slow/intermittent uploads | 18 | 0 | 1,155 | 5,773 | 0 | 0 |
| P1-3 rolling upgrade | 33 | 0 | 2,141 | 2,141 | 4 | 4,276 |

A successor can commit before the manager applies the rollover notification. The client used to accept an empty predecessor read below the stream high watermark as EOF. It now re-seeks through the manager with bounded backoff, retaining epoch and trim checks. A persistent contradiction returns an error instead of a false EOF. The wire regression covers repeated stale routes, the first successor record and genuine EOF. This change requires a rebuilt client; it is not a Raft configuration change.

## Original qualification · `375b3ff`

**SLA harness: 31/31 passed. Original release decision: HOLD.** Across both metadata backends, the failover driver verified **400,405 acknowledged records**, including 3,661 in the election case. It reported zero missing ACKs, corrupt records, offset gaps or live corruption. That does not clear the separate Raft read-after-ACK failures below or the [RF=3 Kafka failures](profiling-kafka-throughput.md).

[Previous reports](sla-history.md) · [Readiness procedure](readiness.md) · [JournalS3 design](../plan/eager-journal-initialization.md)

**Release candidate:** `develop` at `375b3ff` (eager JournalS3 change `51f7178`), Linux release build. **Campaign:** 2026-12-19 UTC. The six-host Tencent Cloud farm used a dedicated controller, four 4-vCPU / 15 GiB ExtentNode hosts with 200 GiB SSDs and a separate workload driver. The EN arena budget was 12 GiB per host. Objects used a fresh namespace in Shanghai COS. Tests ran serially, at the harness's full duration.

**Metadata:** MySQL 8.4.13 on the controller, or three OpenRaft/RocksDB StreamManagers on the controller, EN1 and EN2. Killing an EN process does not kill its co-located SM. Raft here refers to stream metadata, not the data replication factor. For Kafka, the four EN hosts also ran brokers; broker metadata still used MySQL. Compare changes **within** a backend, not Raft versus MySQL as if topology were identical.

## 1. Results and scope

The [SLA suite](../../scripts/test_harness/suites/sla.py) drives [failover_bench](../../examples/failover_bench.rs). A/B cases exercise S3 with six streams and a single EN outage. J cases exercise JournalS3 with all four ENs stopped and restarted on retained disks. Election is a separate Raft-only run. A/B target an EN that owns at least one primary where possible. Counts below exclude retries and separate diagnostic trials.

| Metadata | A/B ACKs | J ACKs | Election ACKs | Total ACKs | Sealed / flushed at verification |
| --- | --- | --- | --- | --- | --- |
| MySQL | 195,978 | 1,197 | n/a | 197,175 | 70 / 70 |
| Raft | 198,372 | 1,197 | 3,661 | 203,230 | 72 / 71 |

### Active streams — observed gaps in milliseconds

Profile A uses 1 s heartbeat / 1 s controller ticks, B uses 5 s / 3 s. Both use a 500 ms replication timeout. A1/A2 and B1/B2 kill for 6 s and 14 s respectively; A3/A4 request a 20 ms fast restart; A5/A6 use a 5 s graceful stop. Gaps are maxima across streams, not means or time to finish an object upload. Primary and secondary refer to the victim's role for each stream. Measured gaps include normal request spacing.

| Backend | ID | RF | Victim | Base p99 | Primary write | Secondary write | All write | All read | Restart write | ACKs |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| MySQL | A1 | 2 | en2 | 0.42 | 19 | 20 | 20 | 21 | 4 | 23,842 |
| MySQL | A2 | 3 | en2 | 0.41 | 15 | 13 | 15 | 29 | 4 | 23,690 |
| MySQL | A3 | 2 | en2 | 0.44 | 15 | 18 | 18 | 21 | 6 | 12,992 |
| MySQL | A4 | 3 | en2 | 0.39 | 16 | 5 | 16 | 20 | 13 | 13,070 |
| MySQL | A5 | 2 | en2 | 0.44 | 14 | 14 | 14 | 20 | 4 | 22,550 |
| MySQL | A6 | 3 | en2 | 1.39 | 17 | 21 | 21 | 21 | 4 | 22,477 |
| MySQL | B1 | 2 | en2 | 0.46 | 16 | 19 | 19 | 21 | 5 | 37,892 |
| MySQL | B2 | 3 | en2 | 2.27 | 17 | 14 | 17 | 24 | 4 | 37,905 |
| Raft | A1 | 2 | en2 | 0.42 | 17 | 17 | 17 | 19 | 5 | 23,843 |
| Raft | A2 | 3 | en2 | 0.42 | 16 | 10 | 16 | 19 | 4 | 24,207 |
| Raft | A3 | 2 | en2 | 0.43 | 17 | 17 | 17 | 19 | 4 | 13,392 |
| Raft | A4 | 3 | en2 | 0.42 | 17 | 4 | 17 | 19 | 12 | 13,257 |
| Raft | A5 | 2 | en2 | 0.47 | 12 | 12 | 12 | 20 | 5 | 22,752 |
| Raft | A6 | 3 | en2 | 0.44 | 12 | 12 | 12 | 19 | 5 | 22,647 |
| Raft | B1 | 2 | en2 | 0.46 | 16 | 17 | 17 | 19 | 5 | 38,149 |
| Raft | B2 | 3 | en2 | 0.42 | 15 | 12 | 15 | 19 | 4 | 38,565 |

The largest active write/read gaps were **21/29 ms on MySQL** and **17/20 ms on Raft**. All active cases had zero outage and restart write errors, and their gaps were under 100 ms for writes and 50 ms for reads. The largest restart write gaps were 13 and 12 ms. The historical zero-pause targets for some secondary and rejoin paths are **not** proven by nonzero sampled gaps; the harness checks integrity and errors, not literal zero milliseconds.

### Idle streams — proactive recovery in milliseconds

A7/A8 use a 5 s kill; B3/B4 use a 10 s kill. The primary targets are 2,500 ms (A) and 10,500 ms (B); the RF=2 secondary target is 300 ms. A zero RF=3 secondary value does not imply a separately measured network round trip.

| Backend | ID | RF | Primary | Secondary | First post-write | ACKs |
| --- | --- | --- | --- | --- | --- | --- |
| MySQL | A7 | 2 | 862 | 52 | 2 | 390 |
| MySQL | A8 | 3 | 835 | 0 | 1 | 390 |
| MySQL | B3 | 2 | 7,833 | 48 | 2 | 390 |
| MySQL | B4 | 3 | 7,837 | 0 | 2 | 390 |
| Raft | A7 | 2 | 833 | 57 | 1 | 390 |
| Raft | A8 | 3 | 1,606 | 0 | 1 | 390 |
| Raft | B3 | 2 | 7,589 | 45 | 1 | 390 |
| Raft | B4 | 3 | 7,593 | 0 | 1 | 390 |

<a id="6-journals3-rpo--0-suite-j1j3"></a>
<a id="62-procedure"></a>

## 2. JournalS3 power-loss simulation and election

J1–J3 disable timed flushing, use 30 s heartbeat/controller ticks and zero secondary heal grace, and keep each pre-kill prefix below rollover size. Each of three streams receives 128 records of 1 KiB each, then all EN processes are killed. The driver requires fresh journal-enabled incarnations, reconciles the old epoch and appends five more records per stream. A process kill with disks intact is not a destroyed-disk or physical power-cut test.

| Backend | ID | RF | Pre-kill | New appends | Verified ACKs | Sealed / flushed | Missing / corrupt / gaps |
| --- | --- | --- | --- | --- | --- | --- | --- |
| MySQL | J1 | 1 | 384 | 15 | 399 | 3 / 3 | 0 / 0 / 0 |
| MySQL | J2 | 2 | 384 | 15 | 399 | 3 / 3 | 0 / 0 / 0 |
| MySQL | J3 | 3 | 384 | 15 | 399 | 3 / 3 | 0 / 0 / 0 |
| Raft | J1 | 1 | 384 | 15 | 399 | 3 / 3 | 0 / 0 / 0 |
| Raft | J2 | 2 | 384 | 15 | 399 | 3 / 3 | 0 / 0 / 0 |
| Raft | J3 | 3 | 384 | 15 | 399 | 4 / 3 | 0 / 0 / 0 |

The J oracle requires all 399 ACKs per case and at least three flushed extents. Raft J3 had **3 of 4** flushed at the snapshot. This is an observed backlog, not proof of full convergence or of data loss. Do not count the 90 new appends across the six cases as pre-crash durability evidence.

**Raft election:** the leader moved from `mgr` to `en2`, term 1 → 2. The harness observed **1,792.8 ms** from leader kill to discovery of the new leader, then verified 3,661 ACKs through the remaining group. The write exercise follows election; this is not a measurement of uninterrupted writes during election.

## 3. Release gate: real-time reads and recovery

The [readiness suite](../../scripts/test_harness/suites/readiness.py) is independent of the SLA matrix. It uses separate fault-enabled binaries, a 20-stream skew setting, default 10-error budget per active stream, 1,000 ms p99 limit and 60 s recovery budget. P1-1 and P1-3 each used one active stream; only P1-2 used the 20-stream mix. The upgrade used the previous JournalS3-capable farm EN from the `9212615` run; `8e53cc1` identifies the separate pre-fix comparison build.

| ID | Fault | MySQL / verified | Raft / verified |
| --- | --- | --- | --- |
| P0-1 | Second outage between epoch commit and object upload | PASS / 32 | PASS / 32 |
| P0-2 | Pinned journal reaches capacity during object-store outage | PASS / 176 | PASS / 176 |
| P0-3 | Raft election before and after the seal transaction | Raft only | PASS / 74 |
| P0-4 | Journal write failure at RF=1 and after secondary ACK at RF=3 | PASS / 32 | PASS / 32 |
| P0-5 | Concurrent seal requests against a replayed epoch | PASS / 32 | PASS / 32 |
| P1-1 | Slow and intermittent uploads with sustained writes | PASS / 5,675 | FAIL / — |
| P1-2 | Skewed traffic through primary failover | PASS / 5,010 | PASS / 5,106 |
| P1-3 | Rolling ExtentNode upgrade under idempotent traffic | PASS / 2,119 | FAIL / — |

**MySQL 7/7; Raft 6/8.** The failed Raft trials stopped at the error-budget assertion before the normal cold verification. These are not passes. A matched three-manager rerun hit the same limit on the pre-fix and candidate builds. For diagnosis only, a temporary probe logged empty reads separately from RPC errors; the controller deferred the failing assertion until after the existing cold verifier, then returned FAIL. No limit was raised.

| Raft | Initial errors | Pre-fix errors | Repeat errors | Traced empty reads | Trace p99 ms | Handoffs | Verified retries | Cold verified / ACKs |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| P1-1 | 18 | 20 | 18 | 17 | 2.254 | 0 | 0 | 5,670 / 5,670 |
| P1-3 | 33 | 32 | 33 | 32 | 2.21 | 4 | 4,248 | 2,127 / 2,127 |

All **49** diagnostic empty responses were at the first offset of an extent in the final metadata. P1-1 read every fifth write; a 256 KiB extent holds 63 records of 4,096 bytes plus 16-byte headers, and misses occurred at 315, 630, …, 5,355. P1-3 read every write and saw 32 empty results across four handoffs. Cold payload and offset checks subsequently verified **7,797/7,797** records. This separates a live visibility failure from a persistent data-loss finding. The pattern is consistent with a rollover visibility race; the responsible component is not established. Trace SM seek visibility, the published successor and the EN committed frontier on the same request before release. Require the original P1 assertions and cold checks to pass together.

## 4. Regression comparison and reproduction

The 15 MySQL rows matched against the preceding cloud A/B + SSD J runs produced **0 functional and 2 performance flags in 58 metrics**. Baseline p99 (ms) rose from 0.45 to 1.39 in A6 and 0.43 to 2.27 in B2. A fresh `8e53cc1` → `375b3ff` pair measured **0.43 → 0.43** and **0.44 → 0.42** respectively, with no flags across 12 metrics. These spikes did not reproduce. The older cloud result files lacked Git metadata and the original MySQL setup differed; they are context, not a controlled causal comparison.

The [repository comparator](../../scripts/test_harness/report.py) flags throughput drops >10%; latency increases >20% and >0.1 ms; RTO increases >20% and >25 ms; RSS increases >20% and >0.05 GiB; and VMA increases >20% and >10 mappings. These are screening thresholds, not statistical confidence intervals. Only matching PASS/PASS cases get metric comparisons. Multiple metrics can flag one case. A failed pair cannot earn a performance pass.

Run [the harness](../../scripts/run_cluster_tests.py) with a disposable inventory and credentials provided privately. Use `doctor` first. For MySQL select `A1,A2,A3,A4,A5,A6,A7,A8,B1,B2,B3,B4,J1,J2,J3`; for Raft also select `RAFT_ELECTION`. The Raft inventory needs three different manager IDs and endpoints. Run [readiness](readiness.md) separately with `--dedicated-farm` and a compatible `--previous-en` for P1-3.

```bash
python3 scripts/run_cluster_tests.py run --cluster "$RAFT_INVENTORY" --suite sla --backend raft --dedicated-farm --out artifacts/sla-raft
cargo test --locked --workspace --lib --no-fail-fast
cargo test --locked --test journal_s3_durability --test stream_force_seal_repair --test raft_multi_sm_failover
PYTHONPATH=scripts python3 -m unittest discover -s scripts/test_harness/tests
```

Local supporting checks: 426 library tests, 10 JournalS3 durability tests, six force-seal repair tests, one three-node Raft HA test and 40 Python harness tests passed. The SSH socket-length test needs a short default `TMPDIR`: it failed with the long session path (143 bytes vs. a 108-byte limit), then passed with a short alias to the same directory. These are targeted checks, not a claim about every protocol or integration target. See [profiling](profiling-kafka-throughput.md), [chaos](chaos-testing.md) and [density](stream-density.md) for independent gates.

## Evidence index

Run labels are relative to `results/` under the test controller's `/data/ls-375b3ff-fba9/`. Each contains `results.json`, `report.md` and case logs. Times are the recorded artifact timestamps, not start times. The controller ran exported sources without `.git`; revision labels come from the isolated local builds, not the JSON's `unknown` Git field. No credentials are needed to read these tables.

| Run | Backend | UTC timestamp | Pass / fail / error / skip |
| --- | --- | --- | --- |
| `sla` | mysql | 2026-12-19T05:46:41Z | 15 / 0 / 0 / 0 |
| `raft-sla` | raft | 2026-12-19T07:23:37Z | 15 / 0 / 0 / 0 |
| `election` | raft | 2026-12-19T05:46:57Z | 1 / 0 / 0 / 0 |
| `old-sla` | mysql | 2026-12-19T08:19:54Z | 2 / 0 / 0 / 0 |
| `retry-sla` | mysql | 2026-12-19T08:20:43Z | 2 / 0 / 0 / 0 |
| `ready-mysql` | mysql | 2026-12-19T05:54:32Z | 6 / 0 / 0 / 0 |
| `mysql-roll` | mysql | 2026-12-19T08:28:52Z | 1 / 0 / 0 / 0 |
| `ready-raft` | raft | 2026-12-19T05:57:29Z | 6 / 2 / 0 / 0 |
| `old-ready` | raft | 2026-12-19T07:00:48Z | 0 / 2 / 0 / 0 |
| `retry-ready` | raft | 2026-12-19T07:02:01Z | 0 / 2 / 0 / 0 |
| `trace-ready` | raft | 2026-12-19T08:12:15Z | 0 / 2 / 0 / 0 |

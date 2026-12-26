# ChaosBlade verification — MySQL and three-member Raft

## Isolated K2 follow-up · 2026-12-20 UTC+8

**PASS on both backends.** Each 30-second S3 run used a fresh Silo instance on a private 2 GiB `tmpfs` named `lake-stream-k2`, with separate temporary credentials. ChaosBlade filled only this mount for 12 seconds with a 4 MiB reserve. All 2,029,242 unique ACKs were read back without duplicates, corruption or offset gaps. Write errors occurred during the tests; this is an integrity and recovery result, not uninterrupted availability.

| Run | Free bytes during fill | EN flush errors | Write errors | Flushed / sealed | Verified / ACKed |
| --- | ---: | ---: | ---: | ---: | ---: |
| `k2-b-mysql` | 4,194,304 | 96 | 2,352 | 175 / 175 | 1,022,122 / 1,022,122 |
| `k2-b-raft` | 4,337,664 | 96 | 2,208 | 168 / 168 | 1,007,120 / 1,007,120 |

Both fixtures regained capacity and every sealed extent had an S3 key. Silo stopped and the mounts were removed. This tests object-store capacity pressure and retry, not physical SSD exhaustion, an exact kernel `ENOSPC` errno, or managed COS failure.

## Original COS campaign

**37 executions passed; 36,845,483 / 36,845,483 ACKs verified.** No missing or duplicate ACKs, corrupt records, live corruption or offset gaps were reported. K2 was outside this campaign. K1 stressed the manager disk rather than the backing disks of managed COS. These S3 tests are separate from [Raft readiness](sla.md) and [Kafka JournalS3](profiling-kafka-throughput.md).

[Previous reports](chaos-testing-history.md) · [Readiness procedure](readiness.md) · [JournalS3 design](../plan/eager-journal-initialization.md)

**Release candidate:** `develop` at `375b3ff` (eager JournalS3 change `51f7178`), Linux release build. **Campaign:** 2026-12-19 UTC. The six-host Tencent Cloud farm used a dedicated controller, four 4-vCPU / 15 GiB ExtentNode hosts with 200 GiB SSDs and a separate workload driver. The EN arena budget was 12 GiB per host. Objects used a fresh namespace in Shanghai COS. Tests ran serially, at the harness's full duration.

**Metadata:** MySQL 8.4.13 on the controller, or three OpenRaft/RocksDB StreamManagers on the controller, EN1 and EN2. Killing an EN process does not kill its co-located SM. Raft here refers to stream metadata, not the data replication factor. For Kafka, the four EN hosts also ran brokers; broker metadata still used MySQL. Compare changes **within** a backend, not Raft versus MySQL as if topology were identical.

## 1. Integrity versus availability

[The fault runner](../../scripts/test_harness/suites/chaos.py) uses [chaos_verify](../../examples/chaos_verify.rs) with two senders, pipeline depth 8 and full read-back. RF is 3 except M1 (RF=2). It requires a complete write, metadata and read summary, positive unique ACKs, a matching verification target and zero integrity failures. For K1 and R1 it also requires live-reader progress. A PASS does **not** mean continuous progress, zero failed write attempts or every sealed extent already uploaded.

| SM | Passed | ACKs verified | Extra unACKed | Write errors | Longest zero streak s | Live records | Live read errors | Flushed / sealed |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| MySQL | 19 | 18,880,728 | 496 | 1,416 | 12 | 1,625,269 | 10 | 1,288 / 1,288 |
| Raft | 18 | 17,964,755 | 488 | 1,368 | 10 | 1,427,782 | 1 | 1,205 / 1,215 |

Unacknowledged extras are records recovered by the verifier without a corresponding successful client ACK. They are not added to verified ACK totals. The longest no-progress interval was 12 s in the MySQL port outage. During the Raft K1 case, 26 of 36 sealed extents had a storage key at the metadata check; read-back still verified all 362,880 ACKs. This is not evidence that the other ten had reached COS by test end.

## 2. Fault matrix

Every numeric row below passed its integrity oracle. “Zero s” is the maximum consecutive zero-progress interval, in seconds. “Errors” counts failed write attempts, not lost acknowledged records. A dash is not a zero.

| ID | Fault | On s/cycle | MySQL ACKs | Errors | Zero s | F/S | Raft ACKs | Errors | Zero s | F/S |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| D1 | Secondary 200 ± 50 ms delay | 14 | 1,041,976 | 16 | 0 | 67/67 | 1,061,792 | 16 | 0 | 69/69 |
| D2 | Primary 650 ms delay | 10 | 594,959 | 304 | 10 | 57/57 | 603,672 | 304 | 10 | 58/58 |
| D3 | Secondary 5% loss | 14 | 1,071,448 | 0 | 0 | 67/67 | 1,078,704 | 0 | 0 | 68/68 |
| D4 | Primary COS port drop | 10 | 1,064,848 | 16 | 0 | 68/68 | 1,044,736 | 16 | 0 | 67/67 |
| D5 | Secondary 95% CPU | 10 | 1,002,192 | 0 | 0 | 63/63 | 1,010,862 | 0 | 0 | 63/63 |
| P1 | Primary process pause | 10 | 949,816 | 16 | 1 | 61/61 | 952,144 | 16 | 1 | 62/62 |
| P2 | Asymmetric primary partition | 10 | 1,038,160 | 16 | 0 | 67/67 | 1,027,736 | 16 | 0 | 66/66 |
| P3 | Two EN processes paused | 6 | 718,816 | 56 | 7 | 48/48 | 717,486 | 56 | 7 | 48/48 |
| F1 | Replication flap ×5 | 3 | 1,260,192 | 208 | 4 | 93/93 | 1,260,568 | 208 | 4 | 93/93 |
| F2 | COS interruption ×4 | 4 | 1,630,112 | 16 | 0 | 103/103 | 1,612,863 | 16 | 0 | 102/102 |
| F3 | Short process freezes ×3 | 2 | 1,068,739 | 320 | 1 | 86/86 | 1,044,528 | 384 | 1 | 87/87 |
| C1 | COS 2,500 ± 500 ms delay | 24 | 1,334,344 | 16 | 0 | 85/85 | 1,335,528 | 16 | 0 | 85/85 |
| C2 | Packet reorder 25% | 12 | 990,960 | 16 | 0 | 64/64 | 997,944 | 16 | 0 | 64/64 |
| C3 | Wire corruption 2% | 12 | 1,031,496 | 0 | 0 | 65/65 | 1,016,320 | 0 | 0 | 64/64 |
| K1 | Manager disk I/O + live reader | 16 | 608,832 | 336 | 0 | 70/70 | 362,880 | 264 | 2 | 26/36 |
| K2 | Isolated object-store ENOSPC | 12 | Not run | — | — | — | Not run | — | — | — |
| K3 | MySQL port 3306 drop | 10 | 577,622 | 40 | 12 | 39/39 | N/A | — | — | — |
| S1 | First SM process freeze | 8 | 745,256 | 24 | 7 | 48/48 | 739,784 | 24 | 8 | 49/49 |
| M1 | Host memory pressure 75% | 22 | 1,078,136 | 0 | 0 | 68/68 | 1,060,536 | 0 | 0 | 67/67 |
| R1 | Primary kill/rejoin + reader | 5 | 1,072,824 | 16 | 0 | 69/69 | 1,036,672 | 16 | 0 | 67/67 |

## 3. What the farm actually exercised

- MySQL ran 19 of the 20 catalog entries. Raft ran the same set except MySQL-specific K3. The three-manager topology does not turn S1 into a guaranteed leader kill: the suite pauses the first configured SM. The [SLA election](sla.md) independently killed the identified leader and observed a term change.
- Cloud COS uses HTTPS. D4/F2/C1 target the configured endpoint port **443**, not a local Silo port. No fault targeted the SSH service. `blade create` uses bounded timeouts and the suite tracks experiment IDs for cleanup.
- **K1 is a partial substitute.** With no local object-store host configured, the harness burns I/O on the SM host's test work directory. It cannot stress the backing media of managed COS.
- **K2 was skipped**, not passed. No isolated loop-backed S3 endpoint, bucket and mount were provisioned. The harness must never fill the root filesystem, the shared data mount or a production bucket. Requalify on a dedicated loop-backed fixture with a positive reserve before claiming ENOSPC coverage.

## 4. Historical comparison and reproduction

For 18 matched MySQL cases in the preceding cloud runs (`chaosblade` plus `chaos-ssd`), the comparator flagged **0 of 54** paired metrics. K1 was not in that historical cohort. There is no equivalent historical three-manager Raft cohort. Failure-injection throughput is not a substitute for a steady-state performance test.

```bash
python3 scripts/run_cluster_tests.py doctor --cluster "$INVENTORY" --suite chaos --backend "$BACKEND"
python3 scripts/run_cluster_tests.py run --cluster "$INVENTORY" --suite chaos --backend "$BACKEND" --dedicated-farm --out "artifacts/chaos-$BACKEND"
```

Use ChaosBlade 1.8.2 on the reserved hosts, a clean metadata namespace and the [harness safety requirements](../../scripts/SKILL.md). For the exact Raft selection omit K2 and K3. Verify `WRITE_DONE`, `METADATA_CHECK`, `READ_VERIFY` and `CHAOS_VERIFY_RESULT` together. Review `live_err_reads`, zero streaks and upload lag independently of the integrity verdict.

## Evidence index

Run labels are relative to `results/` under the test controller's `/data/ls-375b3ff-fba9/`. Each contains `results.json`, `report.md` and case logs. Times are the recorded artifact timestamps, not start times. The controller ran exported sources without `.git`; revision labels come from the isolated local builds, not the JSON's `unknown` Git field. No credentials are needed to read these tables.

| Run | Backend | UTC timestamp | Pass / fail / error / skip |
| --- | --- | --- | --- |
| `chaos` | mysql | 2026-12-19T06:53:29Z | 19 / 0 / 0 / 1 |
| `raft-chaos` | raft | 2026-12-19T08:09:23Z | 18 / 0 / 0 / 0 |

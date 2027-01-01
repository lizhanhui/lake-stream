# Distributed SQS — Performance and recovery report

**Updated 2027-01-01 (UTC+8) · v0.32.0 · `opt/sqs` (`5ca10ec2`).** Sections 1–5 record the historical standalone SQS baseline (`6207eea1`); Sections 6–11 record unified `lake-broker` (mandatory embedded PS + PM-managed `[[tables]]`) measurements across 3-host direct-NIC (`tx.dev`/`tx2.dev`/`tx3.dev`), 5-node cloud (`en1..en5.cloud` + `en6.cloud`), and 6-server × 4-client cloud (`en1..en6.cloud` + `c1..c4.cloud` + `mgr.cloud` MySQL + COS) Rust `aws-sdk-sqs` sweeps for both `JournalS3` and `S3` storage classes through `opt-4`.

[Architecture](../design.md#sqs-queue-isolation) · [SQS plan](../plan/protocol-sqs.md) · [SQS optimization plan](../plan/opt-sqs.md) · [SDK setup](../../tests/sqs/sdk/README.md#p9-capacity-matrix) · [Distributed KV baseline](profiling-kv.md)

## 1. Historical standalone three-host topology (`6207eea1`)

> Historical standalone SQS topology (Sections 1–5). See Sections 6–8 for unified Kafka/MQTT/SQS `lake-broker` and embedded-PS measurements.

| Host | CPU / RAM | Roles |
|---|---|---|
| tx.dev | 16 vCPU / 31 GiB | Driver, two TLS SQS brokers, one PS serving the full table, SM voter 1, PM voter 1, EN 1 |
| tx2.dev | 8 vCPU / 15 GiB | SM voter 2, PM voter 2, EN 2 |
| tx3.dev | 8 vCPU / 15 GiB | SM voter 3, PM voter 3, EN 3 |

- Release binaries, Rust 1.101, JSON Standard queues, Boto3/Botocore 1.44.18 with normal SDK retries, TLS verification and SigV4. A single origin alternates new TLS connections between replicas. This does not guarantee that each operation crosses brokers.
- The capacity runner adapted the then-current SQL-free integration fixture outside the source tree. Each row starts fresh Raft state and a new cluster. The hosts use private loopback-only network namespaces and SSH forwarding for inter-host RPCs. The coordinator relays traffic between the other nodes. Connection tracing checks for database access. These results include forwarding and tracing overhead; they are **not** direct NIC throughput.
- RF3 `JournalS3` on separate physical hosts. Each EN uses a private 2 GiB journal on `/data`, depth 16, 2 MiB maximum batch, buffered I/O, 600 s flush interval and 1,800 s flushed-cache TTL. Object directories are host-local filesystems, not shared S3. The run measures the hot path, not recovery after losing access to a host's object directory.
- PS concurrency 128, one in-flight WAL write, one range. Unlike the six-range KV report, this compares queue fan-out **without scaling out PS hosts**. No SQL, broker mesh or shared Kafka/MQTT deployment participates.

## 2. Method

The [workload](../../tests/sqs/sdk/workload.py) defines 30 valid Standard combinations and five additional hot-queue probes. Each case requests 1,000 send calls. Across the full manifest that is 35,000 calls, 143,000 planned messages, 10,689,536,000 logical payload bytes and 15,020 disposable queues. A ten-entry batch of 1 MiB messages exceeds the aggregate limit and is excluded.

1. Create fresh queues, then send in round-robin queue order. Except for the wake probe, drain after all sends complete. In a 1,000-queue case, each queue receives one send call; this measures breadth, not sustained per-queue pressure.
2. Verify each accepted message ID, destination, entry-specific body and MD5. Count only deletes acknowledged within the conservative lease budget. Fail on errors, incomplete batches, unexpected duplicates or missing IDs. Failed rows are not capacity estimates. An unreconciled count after a client abort is **not** evidence of data loss.
3. Measure deleted messages divided by workload wall time. The clock includes workload checks, parks and retries but excludes provisioning, queue creation, teardown and cluster startup. Dwell starts at send acknowledgement and includes the remaining send phase. API percentiles are per SDK call, not per entry. CPU is client process time, not host utilization.

## 3. Three-host measurements

| Case | Queues | Workers | Entries | KiB/entry | Accepted / delivered / deleted | SDK retries | Msg/s | Send p50 / p95 / p99 ms | Receive p50 / p95 / p99 ms | Delete p50 / p95 / p99 ms |
|---:|---:|---:|---:|---:|---:|---:|---:|---|---|---|
| 16 | 1,000 | 1 | 1 | 1 | 1,000 / 1,000 / 1,000 | 0 | 44.53 | 9.30 / 15.58 / 24.28 | 6.62 / 9.18 / 12.91 | 4.91 / 6.72 / 8.63 |
| 17 | 1,000 | 1 | 1 | 64 | 1,000 / 1,000 / 1,000 | 0 | 9.10 | 54.16 / 59.99 / 66.69 | 48.89 / 51.12 / 54.98 | 5.68 / 6.99 / 8.37 |

Case 16 took 22.46 s in the workload and 103.10 s including setup and teardown. Broker audit logs recorded 1,000 successes each for create, send, receive, delete message and delete queue. ENs registered 333, 334 and 334 primary extents respectively across the 1,000 payload streams and the PS WAL.

## 4. Recovery evidence (single host, separate job)

The [isolated P9 test](../../tests/sqs/faults.rs) used two real broker processes, three SM and three PM voters, journaled ENs and a separately hosted range. The SDK kept 20 acknowledged IDs outstanding through both broker restarts, PM quorum loss and restoration, active payload primary termination, SM quorum loss and full reopen. Both quorum outages withdrew readiness and returned service errors. The replacement PS opened at a higher epoch after isolation of the original process. A fourth EN with an empty journal read the flushed object and matched its original bytes.

The final run reconciled **91/91 workload messages**, including those 20. It also checked a delayed receive reply, stale deletion and signed requests skewed in both directions. A 40-message timer sample needed one SDK retry and measured **1,518 ms p99** from due time to client receipt, above the proposed 1 s target. That includes client-visible backlog and retry time, not just server timer execution. The companion past-receipt-TTL cold recovery test also passed. These are not three-host fault-injection results.

## 5. Reproduction

Use the [SDK prerequisites](../../tests/sqs/sdk/README.md) with a disposable, sized cluster. The first command is offline. The second uses a provisioned cluster and stops on the first failure; for independent measurements as above, execute one row per fresh cluster using the parameters printed by the preview.

```sh
cargo bench --locked --bench sqs_cluster -- --matrix --dry-run
cargo bench --locked --bench sqs_cluster -- --matrix --confirm-sized
# One row, case 16:
cargo bench --locked --bench sqs_cluster -- --queues 1000 --clients 1 --calls 1000 --batch 1 --size 1024 --confirm-sized
```

The separate [failure job](../../tests/sqs/sdk/README.md#p9-isolated-failure-qualification) owns all its processes and must run in a loopback-only namespace. Do not inject faults into a provisioned capacity cluster.

---

## 6. Unified broker — Three-host direct-NIC run (2027-01-01, `489a6866` pre-optimization)

Measured on the unified `lake-broker` with mandatory embedded Partition Server + PM-managed `[[tables]]` (`TableId(20)`, 1 range, RF=3 `JournalS3`, direct host-to-host NIC RPCs without SSH forwarding, TLS + SigV4, Boto3 `1.44.18`):

- **Hosts**: `tx.dev` (driver, 2 TLS SQS unified `lake-broker`s behind an alternating TLS passthrough origin, SM voter 1, PM voter 1, EN 1), `tx2.dev` (SM voter 2, PM voter 2, EN 2), `tx3.dev` (SM voter 3, PM voter 3, EN 3).
- **Storage**: 2 GiB buffered EN journal per host, `max_memory_bytes = 12 GiB` (required for `1,000 × 8 MiB` stream reservations), `PS concurrency = 128`, `max_in_flight = 1`, fresh cluster per row.
- **Live SDK gates**: `smoke`, `standard --no-retry`, `fifo --no-retry`, and `dlq --no-retry` all passed.

| Case | Queues | Workers | Entries | KiB/entry | Accepted / delivered / deleted | SDK retries | Msg/s | Send p50 / p95 / p99 ms | Receive p50 / p95 / p99 ms | Delete p50 / p95 / p99 ms |
|---:|---:|---:|---:|---:|---:|---:|---:|---|---|---|
| 16 | 1,000 | 1 | 1 | 1 | 1,000 / 1,000 / 1,000 | 0 | 32.20 | 11.15 / 26.25 / 42.74 | 8.19 / 17.15 / 23.80 | 6.85 / 15.05 / 21.95 |
| 17 | 1,000 | 1 | 1 | 64 | 1,000 / 1,000 / 1,000 | 0 | 30.42 | 13.30 / 23.78 / 35.89 | 8.24 / 18.33 / 29.63 | 6.53 / 15.47 / 28.76 |
| 1 | 1 | 1 | 1 | 1 | 1,000 / 1,000 / 1,000 | 0 | 31.45 | 9.82 / 20.32 / 27.72 | 10.90 / 20.57 / 28.34 | 6.95 / 15.79 / 23.42 |
| 4 | 1 | 1 | 10 | 1 | 10,000 / 10,000 / 10,000 | 0 | 55.89 | 86.31 / 123.57 / 153.24 | 29.00 / 48.46 / 58.56 | 53.84 / 90.50 / 120.91 |

---

## 7. Cloud 5-node profiling & `protocol-sqs` optimizations (2027-01-01, `opt/sqs`)

### Cloud topology

| Host(s) | Specs | Roles |
|---|---|---|
| `mgr.cloud` | 4 vCPU / 8 GiB | Native MySQL (`3306`), test orchestration |
| `en1..en5.cloud` (5 hosts) | 8 vCPU / 32 GiB, 4 Gbps NIC, ~0.25 ms RTT | 5× `extent-node` (RF=3 `JournalS3`, 2 GiB Direct I/O journal, depth 32, 16 GiB RAM budget, Tencent COS object storage) + 5× unified `lake-broker` (TLS SQS + embedded PS, `concurrency = 256`) + 3-voter Raft SM & 3-voter Raft PM on `en1..en3` |
| `en6.cloud` | 8 vCPU / 32 GiB, 4 Gbps NIC | Boto3 `1.44.18` TLS + SigV4 benchmark driver |

### Optimizations evaluated (`baseline-0` → `opt-1` → `opt-2`)

1. **Batched EN payload appends & per-stream `ExtentInfo` cache** (`PayloadLog::append_batch` via `ClusterClient::append_batch`, `CachedPayloadLog` eliminating per-message `SM seek_extent` RPCs with automatic eviction + fallback on rollover/failover).
2. **Guard-validated queue `Name` cache, verified stream cache, and `Guard`/`Header` reuse** (validates cached active `Name` via `Guard.open == true` on the queue's own shard, avoiding Directory shard reads on steady-state data-plane calls; caches verified `(queue_id, stream_id)` bindings; passes `Version<Guard>` and uncontended `Version<Header>` through without redundant `GET Q`/`GET H`).
3. **True atomic `SendMessageBatch` & `DeleteMessageBatch` + per-queue `QueueCoordinator`** (serializes broker-local metadata CAS critical sections without holding locks during EN I/O or long-poll parks; coalesces concurrent Standard sends up to 64 msgs and deletes up to 48 msgs into a single atomic `Decision` / PS WAL commit; deduplicates batch `attributes::validate`; expands cross-broker `retry()` to 32 jittered attempts).
4. **Parallelized `ReceiveMessage` & batched timer draining** (skips empty `T`/`D`/`V` scans via `Header` counters; runs needed timer scans + Standard `P` turn scan in parallel via `tokio::try_join!`; reuses prefetched `P` turn revisions in `Decision::finish`; parallelizes `GET M`, `GET F`, `SCAN R`, and EN payload reads via `try_join_all`; drains up to 32 due Standard timers per PS WAL commit).

### Apples-to-apples single-driver comparison (6 ranges on `TableId(20)`, `en6.cloud` → `en1.cloud`)

| Workload | `baseline-0` (`489a6866`) | `opt-1` | `opt-2` | Delta (`baseline-0` → `opt-2`) |
| --- | --- | --- | --- | --- |
| **B1**: `1q, 1w, 1e, 1 KiB` (500 calls) | `68.8 msg/s` (send `5.51`, recv `5.10`, del `3.43 ms`) | `62.3 msg/s` | **`77.6 msg/s`** (send `4.95`, recv `4.34`, del `3.10 ms`) | `+13%`, recv `-15%` |
| **B2**: `1q, 1w, 10e, 1 KiB` (2k msgs) | `99.4 msg/s` (send `51.43`, recv `14.76`, del `32.86 ms`) | `491.3 msg/s` | **`512.0 msg/s`** (send `6.41`, recv `7.71`, del `4.81 ms`) | **`5.15×` msg/s**, send `8.0×` / del `6.8×` faster |
| **B3**: `1q, 16w, 1e, 1 KiB` (1k calls) | FAILED (`35.5 msg/s`, 125 retries, `ServiceUnavailable`) | `169.6 msg/s` (`0` retries) | **`163.9 msg/s`** (`0` retries, `0` errors) | Crash fixed → 100% pass |
| **B4**: `1q, 8w, 10e, 1 KiB` (2k msgs) | FAILED (`partial_batch`, send p50 `215.4 ms`) | `1,144.3 msg/s` (`0` retries) | **`1,114.7 msg/s`** (send p50 `11.58 ms`, `0` retries) | Crash fixed, `18.6×` lower send p50 |
| **B5**: `64q, 32w, 1e, 1 KiB` (2k calls) | `278.2 msg/s` (client GIL-capped) | `279.6 msg/s` | **`280.7 msg/s`** (`0` retries) | Single-process Python GIL bound |
| **B6**: `64q, 32w, 10e, 1 KiB` (5k msgs) | `1,834.0 msg/s` (send `79.1`, del `54.8 ms`) | `2,327.4 msg/s` | **`2,347.9 msg/s`** (send `35.2`, del `26.8 ms`) | `+28%` (GIL bound), `2.0–2.2×` lower send/del p50 |
| **B7**: `32q, 16w, 1e, 64 KiB` (1k calls) | `241.1 msg/s` (send `18.45 ms`) | `239.4 msg/s` | **`240.7 msg/s`** (send `11.82 ms`) | Send p50 `-36%` (GIL bound) |
| **B8a**: `wake` (`1q, 8w, 100 calls`) | `70.5 msg/s` (`7` retries, wake p99 `73.7 ms`) | `105.4 msg/s` (`0` retries) | **`107.4 msg/s`** (`0` retries, wake p99 `43.9 ms`) | `+52%`, wake p99 `-40%` |
| **B8b**: `timers` (`1q, 8w, 10e, 1k msgs`) | FAILED (`partial_batch`) | `166.5 msg/s` (lag p99 `4,818 ms`) | **`403.8 msg/s`** (lag p99 `1,278 ms`, `0` retries) | Crash fixed, `3.8×` lower timer lag |
| **Cluster PS telemetry (6 ranges)** | `227,738` reads (`24,856` Dir), `7,819` conflicts | `142,609` reads, `64` conflicts | **`112,741` reads (`7,781` Dir), `221` conflicts** | `-50.5%` reads, `-69%` Dir reads, `-97.2%` conflicts |

### 5-broker multi-process scale run (11 PM-managed ranges across `en1..en5.cloud`, 5 client procs on `en6.cloud`)

Each of 5 parallel Boto3 client processes on `en6.cloud` targeted one `lake-broker` (`en1..en5.cloud`) using a dedicated account while sharing `TableId(20)` (1 directory range + 10 queue ranges, 2–3 ranges per broker) and all 5 journaled ENs:

| Scenario | Aggregate Msg/s | Delivered & Deleted | SDK Retries / Unreconciled | Per-Broker Latency (p50) |
| --- | ---: | ---: | ---: | --- |
| **S1**: `5× (32q, 16w, 10e, 1 KiB, 500 calls)` | **`10,366.9`** (`2,073–2,114` per broker) | `25,000` | `0` / `0` | send `21.9–22.9 ms`, recv `22.4–23.6 ms`, del `17.4–19.9 ms` |
| **S2**: `5× (32q, 16w, 1e, 1 KiB, 1,000 calls)` | **`1,233.1`** (`247–256` per broker) | `5,000` | `0` / `0` | send `10.7–18.8 ms`, recv `19.2–19.6 ms`, del `15.3–16.4 ms` |
| **S3**: `5× (16q, 16w, 10e, 64 KiB, 100 calls)` | **`3,832.9`** (`240 MiB/s` logical / `~3.84 Gbps` TLS) | `5,000` (`320 MiB`) | `2` / `0` | send `41.6–45.2 ms`, recv `64.9–73.2 ms`, del `10.2–11.8 ms` |

- `S3` saturated `en6.cloud`'s 4 Gbps NIC line rate; `S1` remained client-CPU bound on `en6.cloud` (`~2.60 s` CPU in `2.41 s` wall per Python process).

### Updated isolated recovery qualification (`opt/sqs`)

Re-running `bash tests/sqs/sdk/run-isolated.sh` on the optimized unified broker passed all **6/6** tests (`distributed_sqs_qualification`, `distributed_tls_sdk_and_cold_recovery`, `unified_broker_isolates_queues_across_restart`, plus 3 non-ignored checks):

- Reconciled **91/91** messages with **`0` SDK retries** and `0.0` error rate across broker restart, PM quorum loss/restore, active EN primary termination, SM quorum loss, and fenced replacement embedded-PS reopen.
- The 40-message delayed timer sample improved from **`1,518 ms` p99 (1 retry)** to **`844.28 ms` p99 (`754.87 ms` p50, `0` retries)** — under the 1 s target.

---

## 8. Rust `aws-sdk-sqs` server-side ceiling & `opt-3` (2027-01-01, `opt/sqs`)

Built `examples/sqs_cluster_bench.rs` (`aws-sdk-sqs` + `aws-smithy-http-client` `rustls`/`aws-lc-rs`, dev-dependency only) to remove the Python Boto3 GIL cap and drive the same 5-node cloud cluster (`en1..en5.cloud`, 11 PM-managed ranges, RF=3 `JournalS3` Direct I/O, COS, TLS + SigV4, driven from `en6.cloud`) to its true server-side ceiling.

### Bottlenecks exposed at high Rust load & fixed in `opt-3`

1. **SlateDB memtable tombstone scan amplification (~31% of broker CPU in `perf` during `R5`)**: `SCAN T/D/V/P/R` always started at prefix byte 0, causing $O(N_{\text{tombstones}})$ skiplist walks (`crossbeam_skiplist::RefRange::next`) once hundreds of thousands of messages had been delivered and deleted. Fixed with monotonic, self-healing `ScanFloors` per `(queue, generation)` (`T`/`D`/`V` bounded by `min(first_live_ts, now - 1000 ms)`, `P` by `first_turn - 65`, `R/<tenant>` by `max_claimed_order + 1` with automatic prefix fallback on empty scan).
2. **Stale pre-lock `Header` CAS conflicts (`115,000` PS conflicts across `R1–R7` in `opt-2`)**: concurrent workers entering `QueueCoordinator::commit_lock` reused a pre-append `Header` fetched before an earlier wave committed. Fixed with a per-queue `commit_epoch` atomic counter so `pre_header` is only reused when no intervening commit occurred — cutting PS conflicts across ~1.8M messages from **`115,000` → `239` (`-99.79%`)**.

### 5-node ceiling sweep (`en6.cloud` Rust `aws-sdk-sqs` → `en1..en5.cloud`, 11 ranges)

| Run | Workload | `opt-2` (Rust client) | `opt-3` (Rust client) | Server / Client CPU (`opt-3`) |
| --- | --- | --- | --- | --- |
| **R1** | 1 broker, `1q, 1w, 10e, 1 KiB` (drain, 2k msgs) | `614.6 msg/s` (send `5.39`, recv `6.86`, del `3.82 ms`) | **`703.1 msg/s`** (send `5.25`, recv **`4.86`**, del `3.82 ms`, `0` err) | — |
| **R2** | 1 broker, `1 hot q, 32w, 10e, 1 KiB` (pipeline, 10s) | `466.8 msg/s` (recv p50 `182.5 ms`) | **`667.2 msg/s`** (recv p50 **`120.2 ms`**, `0` err, `17,580` msgs) | `en2=11.5%`, `en6=1.5%` |
| **R3** | 5 brokers, `160q, 160w, 1e, 1 KiB` (pipeline, 10s) | `4,853.1 msg/s` (send `15.95`, recv `8.61 ms`) | **`5,670.5 msg/s`** (send **`11.12`**, recv **`7.70`**, del `6.85 ms`, `0` err, `68,682` msgs) | `en1..5=34–38%`, `en6=35.2%` |
| **R4** | 5 brokers, `160q, 160w, 10e, 1 KiB` (pipeline, 12s) | `22,928.3 msg/s` (send `21.98`, recv `18.32 ms`) | **`27,462.9 msg/s`** (send **`16.96`**, recv **`13.27`**, del `12.45 ms`, `0` err, `479,130` msgs) | `en1..5=37–53%`, `en6=24.0%` |
| **R5** | 5 brokers, `160q, 260w, 10e, 1 KiB` (pipeline, 15s) | `3,729.8 msg/s` (`2,738` recv err, `26.1 s` max, tombstone cliff) | `3,270.7 msg/s` (`492,390` msgs, `0` unrec; hit `ACTIVE/2=64` `RequestThrottled`: `14,544`, `ServiceUnavailable` dropped `204 → 6`) | `en1..5=9–17%`, `en6=17.4%` |
| **R6** | 5 brokers, `160q, 260w, 10e, 1 KiB` (`send-only`, 10s) | `52,057.6 msg/s` (`618,610` msgs) | **`63,181.6 msg/s` (`61.70 MiB/s`)** (`736,520` msgs, send p50 `23.01 ms`) | `en1..5=25–28%`, `en6=16.5%` |
| **R7** | 5 brokers, `80q, 60w, 10e, 64 KiB` (pipeline, 10s) | `120w` hit `OUTBOUND/2=56 MiB` throttle | **`4,477.3 msg/s` (`279.83 MiB/s` / `~4.48 Gbps` TLS)** (`75,400` msgs = `4.6 GiB`, `0` err) | `en1..5=24–27%`, `en6=22.3%` |
| **PS CAS conflicts** | All 10 queue ranges across `R1–R7` (~1.8M msgs) | `~115,000` conflicts | **`239` conflicts (`0.03–0.05%` conflict rate)** | `-99.79%` |

### Remaining server-side ceiling factors observed

- **Per-account admission limits (`lib.rs`: `ACTIVE = 128` → `64`/account/broker; `OUTBOUND = 112 MiB` → `56 MiB`/account/broker with `8×` speculative escape charge)**: driving `R5` at `260` concurrent workers (`>64` peak in-flight on one broker during tight `drain_all` loops) triggered `14,544` `RequestThrottled` responses (while `ServiceUnavailable` dropped from `204` to `6`), and driving `120` workers with `10 × 64 KiB` messages exceeded `56 MiB`/account (`~5.9 MiB` reserved per `ReceiveMessage`).
- **RF=3 `JournalS3` Direct I/O WAL commit latency (`~2.0–3.0 ms` per wave across 10 queue ranges with `max_in_flight = 1`)**: at `27.5k msg/s` full pipeline and `63.2k msg/s` send-only, broker CPUs remain at `25–53%`; scaling further is primarily bounded by WAL group-commit waves/sec (number of ranges × EN journal latency) and on 64 KiB payloads by the 4 Gbps client NIC (`280 MiB/s` logical).

### Rust benchmark reproduction

Build the `aws-sdk-sqs` driver (`examples/sqs_cluster_bench.rs`) and point it at one or more TLS SQS `lake-broker` endpoints (for private TLS certs, `rustls`/`webpki` requires `AWS_CA_BUNDLE` to be a CA certificate with `basicConstraints=critical,CA:TRUE` signing a leaf cert with matching IP/DNS SANs):

```sh
cargo build --release --example sqs_cluster_bench

# R4: 5-broker sustained pipeline (160 queues, 160 workers, 10-entry batch, 1 KiB)
LAKE_SQS_ACCESS_KEY_ID=... LAKE_SQS_SECRET_ACCESS_KEY=... AWS_CA_BUNDLE=/path/to/ca.pem \
  /path/to/sqs_cluster_bench \
    --endpoints https://172.17.0.9:19324,https://172.17.0.15:19324,https://172.17.0.4:19324,https://172.17.0.5:19324,https://172.17.0.3:19324 \
    --mode pipeline --queues 160 --workers 160 --batch 10 --size 1024 --duration-secs 12 --skip-id-set
```

---

## 9. 6-Server × 4-Client Cloud Scaling Run (2027-01-01, `3caf362e`)

Added `en6.cloud` to the server cluster (**6× `8C32G` unified `lake-broker` + `extent-node` hosts**, `13` PM-managed ranges on `TableId(20)` — 1 directory + 12 uniform queue ranges, 2 per broker, RF=3 `JournalS3` Direct I/O, COS, TLS + SigV4) and drove load concurrently from **4 dedicated `2C2G` (`1.5 Gbps` NIC) client hosts (`c1..c4.cloud`)** running `examples/sqs_cluster_bench` (`aws-sdk-sqs`), plus universal `PartitionStore::DeadGapIndex` (`3caf362e`).

| Run | Workload (`c1..c4` → `en1..en6`, 13 ranges) | Aggregate Throughput | Messages | Errors / Unreconciled | Per-Client Latency (p50) | CPU (`en1..6` / `c1..4`) |
| --- | --- | ---: | ---: | ---: | --- | --- |
| **S1** | `192q, 192w (4×48), 1e, 1 KiB` (pipeline, 12s) | **`6,692.6 msg/s`** (`6.54 MiB/s`) | `101,199` | **`0` / `0`** | send `10.4–11.1`, recv `8.2–8.6`, del `7.3–7.8 ms` | `38–45%` / `20–26%` |
| **S2** | `192q, 192w (4×48), 10e, 1 KiB` (pipeline, 15s) | **`33,539.2 msg/s`** (`32.76 MiB/s`) | **`723,380`** | **`0` / `0`** | send `17.5–18.0`, recv `14.9–15.5`, del `14.1–14.6 ms` | `41–56%` / `15–20%` |
| **S3** | `192q, 240w (4×60), 10e, 1 KiB` (`send-only`, 12s) | **`73,759.2 msg/s`** (`72.02 MiB/s`) | **`999,270`** | `5` send / `0` | send `17.5–18.0 ms` | `24–33%` / `10–12%` |
| **S4** | `96q, 72w (4×18), 10e, 64 KiB` (pipeline, 12s) | `2,195.2 msg/s` (`137.2 MiB/s`) | `65,940` | throttled* | send `9.8–10.6`, recv `27.5–28.3 ms` | `15–21%` / `21–24%` |

- **Linear horizontal scaling (`5 → 6` server nodes, `+20%` servers & ranges)**:
  - Batched full pipeline (`S2` vs `R4`): `27,462.9` → **`33,539.2 msg/s` (`+22.1%`)**, `723,380` messages with `0` errors and `0` unreconciled.
  - Single-entry full pipeline (`S1` vs `R3`): `5,670.5` → **`6,692.6 msg/s` (`+18.0%`)**, `0` errors.
  - Pure durable `send-only` ingress (`S3` vs `R6`): `63,181.6` → **`73,759.2 msg/s` (`+16.7%`)**, ~1M RF=3 messages in 13.5 s at `24–33%` server CPU.
- **Cluster PS CAS conflicts**: `2,807` conflicts across `645,003` PS writes (**`0.435%`**) over ~1.82M SQS messages.
- *`S4` (`64 KiB`): all 4 client hosts shared the same SQS credentials on each broker, exceeding the per-account `56 MiB` speculative outbound budget at `72` total concurrent `10 × 64 KiB` workers (and ran immediately after `S3`'s 1M un-drained messages on the same cluster).*

---

## 10. `StorageClass::S3` (RF=3) SQS Evaluation (2027-01-01, `opt/sqs`)

Enabled `StorageClass::S3` (RF=3 synchronous cross-AZ quorum replication + durable S3 flush, without local disk WAL fsync on the hot path; `Memory` remains forbidden and `RF >= 3` remains mandatory) for SQS in `broker-core` (`config/sqs.rs`, `partition.rs`) and `protocol-sqs` (`CachedPayloadLog` now provisions private queue payload streams using `broker.config.partition.storage_class`).

Measured on the same **6-server (`en1..en6.cloud`, 13 ranges) × 4-client (`c1..c4.cloud`, 4 distinct SQS accounts)** cloud topology with Tencent COS, full TLS + SigV4, and Rust `aws-sdk-sqs`:

| Run | Workload (`c1..c4` → `en1..en6`, 13 ranges) | `JournalS3` (RF=3) | `S3` (RF=3) | Speedup (`S3` vs `JournalS3`) |
| --- | --- | ---: | ---: | ---: |
| **S0** | 1 broker, `1q, 1w, 10e, 1 KiB` (drain, 2k msgs) | `703.1 msg/s` (send `5.25`, recv `4.86`, del `3.82 ms`) | **`855.0 msg/s`** (send **`3.50`**, recv **`4.61`**, del **`3.54 ms`**, `0` err) | **`+21.6%`** (send **`-33%`**) |
| **S1** | `192q, 192w (4×48), 1e, 1 KiB` (pipeline, 12s) | `6,692.6 msg/s` (send `10.7`, del `7.5 ms`) | **`10,078.2 msg/s`** (`192,504` msgs, send **`5.4`**, recv **`6.5`**, del **`5.1 ms`**, `0` err) | **`+50.6%`** (send **`-50%`**) |
| **S3** | `192q, 320w (4×80), 10e, 1 KiB` (`send-only`, 12s) | `73,759.2 msg/s` (`240w`, `72.0 MiB/s`) | **`113,974.5 msg/s` (`111.3 MiB/s`)** (`1,382,670` msgs, send **`7.9–9.1 ms`**, **`0` err**) | **`+54.5%`** |
| **S4** | `96q, 72w (4×18), 10e, 64 KiB` (pipeline, 12s) | `280 MiB/s` (5-node `R7`, 1 NIC) | **`6,819.8 msg/s` (`426.2 MiB/s` / `~6.82 Gbps` TLS)** (`106,450` msgs = `6.5 GiB`, `0` unrec) | **`+52%`**, saturates 4× client NICs |
| **S2** | `192q, 192w (4×48), 10e, 1 KiB` (50/50 pipeline, 15s) | `33,539.2 msg/s` | `14,233.3 msg/s` (`896,540` msgs, `0` err; see note*) | *producer-heavy backlog* |
| **S2b** | `192q, 320w (4×80), 10e, 1 KiB` (50/50 pipeline, 15s) | — | `7,850.6 msg/s` (`555,750` msgs; L0 flush stall under `l0_flush_interval_secs = 0`) | *see note** |

- **PS CAS conflicts**: `2,720` conflicts across `1,165,296` PS writes (**`0.233%`**) over >3M SQS messages; server CPU stayed `24–63%` across `en1..en6.cloud`.
- *Note on `S2` / `S2b`: under `S3`, `SendMessageBatch` (`~7.0 ms`) runs ~2.2× faster than `ReceiveMessage + DeleteMessageBatch` (`~15.5 ms`), so a 50/50 producer/consumer split generated ~60k msg/s ingress during the 15 s window (`896k` messages) and built a ~500k-message backlog that triggered synchronous SlateDB L0 flush stalls during drain (`l0_flush_interval_secs = 0`). Production `S3` SQS deployments should balance consumer concurrency (`~2:1` consumers:producers) and keep periodic dirty-only L0 flushing enabled (`partition.l0_flush_interval_secs = 30–60` for high-churn clusters, or the `300` s default).*

---

## 11. `opt-4` — `multi_get` Coalescing, `GET T` Removal, Contiguous EN Reads, SigV4 Key Cache & `SlateDbConfig` (2027-01-01, `opt/sqs`)

Implemented Workstreams A and B from `docs/plan/opt-sqs.md`:
1. **Exposed `SlateDbConfig` (`partition.slatedb.*`)** through `PartitionConfig` → `HostConfig` → `RangeConfig` → `open_db` (`l0_sst_size_bytes`, `max_wal_flushes_before_l0_flush`, `l0_max_ssts`, `l0_max_ssts_per_key`, `l0_flush_parallelism`, `max_unflushed_bytes`, `compactor_poll_interval_ms`, `max_concurrent_compactions`).
2. **True chunked `kv.multi_get` + `[Q, H, F/""]` prefetch** (`Store::get_raw_many`, `Store::resolve_hot`, `Decision::prefetched_tenants`) and extracted timer draining into `delivery/timers.rs`.
3. **Eliminated `GET T`** on `DeleteMessage` & `DeleteMessageBatch` using `H`/`Q`/`M`-fenced unconditional `Mutation::delete(t_key)`.
4. **Contiguous batch ExtentNode reads** (`PayloadLog::read_batch` / `CachedPayloadLog::read_batch` grouping stride-1 offsets into one `read_extent_bounded` RPC with per-item fallback).
5. **Cached daily AWS SigV4 HMAC-SHA256 signing keys** (`Auth::fast_signature` in `auth/mod.rs`).
6. **Configurable `[sqs]` admission limits** (`max_active_requests`, `max_outbound_bytes`), JSON-aware `Message::charge()`, and `--producer-pct` in `examples/sqs_cluster_bench.rs`.

### 6-Server (`en1..en6`) × 4-Client (`c1..c4`) Cloud Results (`opt-4`, `5ca10ec2`)

Evaluated on the same 6× `8C32G` server (`13` PM-managed ranges on `TableId(20)`) × 4× `2C2G` client (4 distinct SQS accounts) cloud cluster with Tencent COS, full TLS + SigV4, `partition.l0_flush_interval_secs = 30`, `sqs.max_active_requests = 512`, `sqs.max_outbound_bytes = 268435456` (`256 MiB`), and `[partition.slatedb]` (`l0_sst_size_bytes = 64 MiB`, `max_wal_flushes_before_l0_flush = 65536`, `l0_max_ssts = 48`, `l0_max_ssts_per_key = 32`, `l0_flush_parallelism = 8`, `max_unflushed_bytes = 1 GiB`, `compactor_poll_interval_ms = 250`, `max_concurrent_compactions = 8`):

| Run | Workload (`c1..c4` → `en1..en6`, 13 ranges) | `JournalS3` (RF=3) `opt-4` | `S3` (RF=3) `opt-4` | Key Improvement vs Pre-`opt-4` |
| --- | --- | ---: | ---: | --- |
| **S0** | 1 broker, `1q, 1w, 10e, 1 KiB` (drain, 2k msgs) | `707.0 msg/s` (send `5.83`, recv **`4.26`**, del **`3.54 ms`**) | **`1,201.7 msg/s`** (send **`2.75`**, recv **`2.97`**, del **`2.33 ms`**, max `7.3 ms`, `0` err) | `S3` **`+40.5%`**, recv **`-36%`**, del **`-34%`** |
| **S1** | `192q, 192w (4×48), 1e, 1 KiB` (pipeline 50/50, 12s) | **`6,859.1 msg/s`** (`101,990` msgs, send `10.7`, recv `7.9`, del `6.8 ms`, `0` err, CPU **`31–38%`**) | **`10,751.4 msg/s`** (`218,183` msgs, send `4.7–4.9`, recv `5.7–5.9`, del `4.2–4.4 ms`, `0` err, CPU `46–71%`) | `S3` `+6.7%`, `JournalS3` CPU **`-16%`** |
| **S2-50/50** | `192q, 192w (4×48), 10e, 1 KiB` (pipeline 50/50, 15s) | — | `10,788.8 msg/s` (`992,730` msgs, send `7.7–11.2`, recv `14.3–17.7`, del `5.4–7.7 ms`, `0` err, `0` unrec) | `0` err, producer-heavy backlog (`993k` msgs) |
| **S2-bal** | `192q, 240w (4×60), 10e, 1 KiB` (pipeline 33/67, 15s) | **`37,580.9 msg/s`** (`569,020` msgs, send `15.0–16.4`, recv `15.1–18.0`, del `11.1–12.8 ms`, **`max = 96–117 ms`**, **`0` err**, CPU `39–49%`) | `18,906.1 msg/s` (`381,400` msgs, send `6.2–6.5`, recv `7.7–8.0`, del `5.3–5.6 ms`, `0` err, `2–4 s` COS flush tail*) | `JournalS3` **`+12%`** (`33.5k → 37.6k`), **0 drain tail**; `S3` `+75%` vs 50/50 |
| **S2b-bal** | `192q, 360w (4×90), 10e, 1 KiB` (pipeline 33/67, 15s) | — | `20,036.5 msg/s` (`630,530` msgs, send `9.3–11.3`, recv `11.0–13.1`, del `8.1–9.9 ms`, **`0` err**, `0` unrec) | **`2.55×`** vs `opt-3` `S2b` (`7,851 msg/s`, `0` err vs `650` unrec) |
| **S3** | `192q, 320w (4×80), 10e, 1 KiB` (`send-only`, 12s) | **`103,123.5 msg/s` (`100.7 MiB/s`)** (`1,242,210` msgs, send p50 `28–32 ms`, p99 `68–77 ms`, **`max = 97–107 ms`**, **`0` err**, CPU `32–39%`) | `85,384.5 msg/s` (`1,145,020` msgs, send p50 `7.3–9.1 ms`, **`0` err**, after 3.4M cumulative msgs) | `JournalS3` **`+39.8%`** (`73.8k → 103.1k`), **`28×` lower max latency** |
| **S4** | `96q, 72w (4×18), 10e, 64 KiB` (pipeline 33/67, 12s) | — | **`6,391.5 msg/s` (`399.5 MiB/s` / `~6.4 Gbps` TLS)** (`85,950` msgs, send `14.4`, recv `13.9`, del `5.1 ms`, `0` unrec) | Clean 4-NIC saturation |

- **PS CAS conflicts (`S3` cumulative across 3.4M messages)**: `3,922` conflicts across `1,382,500` PS writes (**`0.284%`**), `10,147,142` total PS reads.
- **Isolated P9 fault & recovery qualification (`bash tests/sqs/sdk/run-isolated.sh`)**: all **6/6** tests passed (`0` failures, `0` retries), with the 40-message timer sample further improved to **`816.22 ms` p99** (`749.99 ms` p50).
- *Observation on `S3` periodic multi-second tail (`S2`/`S2b`): while `JournalS3` achieved `37.6k msg/s` full pipeline and `103.1k msg/s` durable send-only with flat `~100 ms` max latency, `S3` running 6 consecutive tests on one cluster (~3.4M cumulative messages with `l0_flush_interval_secs = 30`) still exhibited synchronous multi-second stalls (`2–23 s`) when `flush_dirty_memtables()` and SlateDB compaction uploaded accumulated SSTs to Tencent COS simultaneously.*
- **Balanced pipeline reproduction**: pass `--producer-pct 33` (2:1 consumer:producer split) to `examples/sqs_cluster_bench`:
  ```sh
  sqs_cluster_bench --endpoints ... --mode pipeline --queues 48 --workers 60 \
    --batch 10 --size 1024 --duration-secs 15 --producer-pct 33 --skip-id-set
  ```



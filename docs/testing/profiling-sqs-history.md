# Distributed SQS — Profiling History & Optimization Progression

This archive preserves historical SQS benchmark runs (standalone three-host baseline, unified three-host direct-NIC run, 5-node cloud Boto3 & Rust ceiling sweeps, earlier 6-server × 4-client cloud runs, `opt-5`, and the Foyer hybrid-cache validation) that have been superseded by newer measurements. For the **latest cloud host test suite results**, see [docs/testing/profiling-sqs.md](profiling-sqs.md).

---

## 1. Historical standalone three-host topology (`6207eea1`)

| Host | CPU / RAM | Roles |
|---|---|---|
| tx.dev | 16 vCPU / 31 GiB | Driver, two TLS SQS brokers, one PS serving the full table, SM voter 1, PM voter 1, EN 1 |
| tx2.dev | 8 vCPU / 15 GiB | SM voter 2, PM voter 2, EN 2 |
| tx3.dev | 8 vCPU / 15 GiB | SM voter 3, PM voter 3, EN 3 |

- Release binaries, Rust 1.101, JSON Standard queues, Boto3/Botocore 1.44.18 with normal SDK retries, TLS verification and SigV4. A single origin alternates new TLS connections between replicas. This does not guarantee that each operation crosses brokers.
- The capacity runner adapted the then-current SQL-free integration fixture outside the source tree. Each row starts fresh Raft state and a new cluster. The hosts use private loopback-only network namespaces and SSH forwarding for inter-host RPCs. The coordinator relays traffic between the other nodes. Connection tracing checks for database access. These results include forwarding and tracing overhead; they are **not** direct NIC throughput.
- RF3 `JournalS3` on separate physical hosts. Each EN uses a private 2 GiB journal on `/data`, depth 16, 2 MiB maximum batch, buffered I/O, 600 s flush interval and 1,800 s flushed-cache TTL. Object directories are host-local filesystems, not shared S3. The run measures the hot path, not recovery after losing access to a host's object directory.
- PS concurrency 128, one in-flight WAL write, one range. Unlike the six-range KV report, this compares queue fan-out **without scaling out PS hosts**. No SQL, broker mesh or shared Kafka/MQTT deployment participates.

### Method

The [workload](../../tests/sqs/sdk/workload.py) defines 30 valid Standard combinations and five additional hot-queue probes. Each case requests 1,000 send calls. Across the full manifest that is 35,000 calls, 143,000 planned messages, 10,689,536,000 logical payload bytes and 15,020 disposable queues. A ten-entry batch of 1 MiB messages exceeds the aggregate limit and is excluded.

1. Create fresh queues, then send in round-robin queue order. Except for the wake probe, drain after all sends complete. In a 1,000-queue case, each queue receives one send call; this measures breadth, not sustained per-queue pressure.
2. Verify each accepted message ID, destination, entry-specific body and MD5. Count only deletes acknowledged within the conservative lease budget. Fail on errors, incomplete batches, unexpected duplicates or missing IDs. Failed rows are not capacity estimates. An unreconciled count after a client abort is **not** evidence of data loss.
3. Measure deleted messages divided by workload wall time. The clock includes workload checks, parks and retries but excludes provisioning, queue creation, teardown and cluster startup. Dwell starts at send acknowledgement and includes the remaining send phase. API percentiles are per SDK call, not per entry. CPU is client process time, not host utilization.

### Three-host measurements

| Case | Queues | Workers | Entries | KiB/entry | Accepted / delivered / deleted | SDK retries | Msg/s | Send p50 / p95 / p99 ms | Receive p50 / p95 / p99 ms | Delete p50 / p95 / p99 ms |
|---:|---:|---:|---:|---:|---:|---:|---:|---|---|---|
| 16 | 1,000 | 1 | 1 | 1 | 1,000 / 1,000 / 1,000 | 0 | 44.53 | 9.30 / 15.58 / 24.28 | 6.62 / 9.18 / 12.91 | 4.91 / 6.72 / 8.63 |
| 17 | 1,000 | 1 | 1 | 64 | 1,000 / 1,000 / 1,000 | 0 | 9.10 | 54.16 / 59.99 / 66.69 | 48.89 / 51.12 / 54.98 | 5.68 / 6.99 / 8.37 |

Case 16 took 22.46 s in the workload and 103.10 s including setup and teardown. Broker audit logs recorded 1,000 successes each for create, send, receive, delete message and delete queue. ENs registered 333, 334 and 334 primary extents respectively across the 1,000 payload streams and the PS WAL.

### Historical recovery evidence (`6207eea1`)

The [isolated P9 test](../../tests/sqs/faults.rs) used two real broker processes, three SM and three PM voters, journaled ENs and a separately hosted range. The SDK kept 20 acknowledged IDs outstanding through both broker restarts, PM quorum loss and restoration, active payload primary termination, SM quorum loss and full reopen. Both quorum outages withdrew readiness and returned service errors. The replacement PS opened at a higher epoch after isolation of the original process. A fourth EN with an empty journal read the flushed object and matched its original bytes.

The final run reconciled **91/91 workload messages**, including those 20. It also checked a delayed receive reply, stale deletion and signed requests skewed in both directions. A 40-message timer sample needed one SDK retry and measured **1,518 ms p99** from due time to client receipt, above the proposed 1 s target. That includes client-visible backlog and retry time, not just server timer execution. The companion past-receipt-TTL cold recovery test also passed. These are not three-host fault-injection results.

---

## 2. Unified broker — Three-host direct-NIC run (2027-01-01, `489a6866` pre-optimization)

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

## 3. Cloud 5-node profiling & `protocol-sqs` optimizations (`baseline-0` → `opt-1` → `opt-2`, `30ae11f0`)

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

### 5-broker multi-process Boto3 scale run (11 PM-managed ranges across `en1..en5.cloud`, 5 client procs on `en6.cloud`)

Each of 5 parallel Boto3 client processes on `en6.cloud` targeted one `lake-broker` (`en1..en5.cloud`) using a dedicated account while sharing `TableId(20)` (1 directory range + 10 queue ranges, 2–3 ranges per broker) and all 5 journaled ENs:

| Scenario | Aggregate Msg/s | Delivered & Deleted | SDK Retries / Unreconciled | Per-Broker Latency (p50) |
| --- | ---: | ---: | ---: | --- |
| **S1**: `5× (32q, 16w, 10e, 1 KiB, 500 calls)` | **`10,366.9`** (`2,073–2,114` per broker) | `25,000` | `0` / `0` | send `21.9–22.9 ms`, recv `22.4–23.6 ms`, del `17.4–19.9 ms` |
| **S2**: `5× (32q, 16w, 1e, 1 KiB, 1,000 calls)` | **`1,233.1`** (`247–256` per broker) | `5,000` | `0` / `0` | send `10.7–18.8 ms`, recv `19.2–19.6 ms`, del `15.3–16.4 ms` |
| **S3**: `5× (16q, 16w, 10e, 64 KiB, 100 calls)` | **`3,832.9`** (`240 MiB/s` logical / `~3.84 Gbps` TLS) | `5,000` (`320 MiB`) | `2` / `0` | send `41.6–45.2 ms`, recv `64.9–73.2 ms`, del `10.2–11.8 ms` |

- `S3` saturated `en6.cloud`'s 4 Gbps NIC line rate; `S1` remained client-CPU bound on `en6.cloud` (`~2.60 s` CPU in `2.41 s` wall per Python process).
- Isolated P9 recovery qualification (`bash tests/sqs/sdk/run-isolated.sh`): passed 6/6, reconciling 91/91 messages with `0` retries and `844.28 ms` p99 (`754.87 ms` p50) timer lag.

---

## 4. Cloud 5-node Rust `aws-sdk-sqs` ceiling sweep & `opt-3` (`ea4ab992`)

Built `examples/sqs_cluster_bench.rs` (`aws-sdk-sqs` + `aws-smithy-http-client` `rustls`/`aws-lc-rs`, dev-dependency only) to remove the Python Boto3 GIL cap and drive the same 5-node cloud cluster (`en1..en5.cloud`, 11 PM-managed ranges, RF=3 `JournalS3` Direct I/O, COS, TLS + SigV4, driven from `en6.cloud`) to its true server-side ceiling.

### Bottlenecks fixed in `opt-3`

1. **SlateDB memtable tombstone scan amplification (~31% of broker CPU in `perf` during `R5`)**: fixed with monotonic, self-healing `ScanFloors` per `(queue, generation)` (and later generalized to engine-level `PartitionStore::DeadGapIndex` in `3caf362e`).
2. **Stale pre-lock `Header` CAS conflicts (`115,000` PS conflicts across `R1–R7` in `opt-2`)**: fixed with a per-queue `commit_epoch` atomic counter — cutting PS conflicts across ~1.8M messages from **`115,000` → `239` (`-99.79%`)**.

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

---

## 5. 6-Server × 4-Client Cloud Scaling Run (`3caf362e`, `JournalS3`)

Added `en6.cloud` to the server cluster (**6× `8C32G` unified `lake-broker` + `extent-node` hosts**, `13` PM-managed ranges on `TableId(20)`, RF=3 `JournalS3` Direct I/O, COS, TLS + SigV4) and drove load concurrently from **4 dedicated `2C2G` (`1.5 Gbps` NIC) client hosts (`c1..c4.cloud`)**, with universal `PartitionStore::DeadGapIndex` (`3caf362e`).

| Run | Workload (`c1..c4` → `en1..en6`, 13 ranges) | Aggregate Throughput | Messages | Errors / Unreconciled | Per-Client Latency (p50) | CPU (`en1..6` / `c1..4`) |
| --- | --- | ---: | ---: | ---: | --- | --- |
| **S1** | `192q, 192w (4×48), 1e, 1 KiB` (pipeline, 12s) | **`6,692.6 msg/s`** (`6.54 MiB/s`) | `101,199` | **`0` / `0`** | send `10.4–11.1`, recv `8.2–8.6`, del `7.3–7.8 ms` | `38–45%` / `20–26%` |
| **S2** | `192q, 192w (4×48), 10e, 1 KiB` (pipeline, 15s) | **`33,539.2 msg/s`** (`32.76 MiB/s`) | **`723,380`** | **`0` / `0`** | send `17.5–18.0`, recv `14.9–15.5`, del `14.1–14.6 ms` | `41–56%` / `15–20%` |
| **S3** | `192q, 240w (4×60), 10e, 1 KiB` (`send-only`, 12s) | **`73,759.2 msg/s`** (`72.02 MiB/s`) | **`999,270`** | `5` send / `0` | send `17.5–18.0 ms` | `24–33%` / `10–12%` |
| **S4** | `96q, 72w (4×18), 10e, 64 KiB` (pipeline, 12s) | `2,195.2 msg/s` (`137.2 MiB/s`) | `65,940` | throttled* | send `9.8–10.6`, recv `27.5–28.3 ms` | `15–21%` / `21–24%` |

- **Linear horizontal scaling (`5 → 6` server nodes, `+20%` servers & ranges)**: `S2` `+22.1%` (`27.5k → 33.5k`), `S1` `+18.0%`, `S3` `+16.7%`.
- **Cluster PS CAS conflicts**: `2,807` conflicts across `645,003` PS writes (**`0.435%`**) over ~1.82M SQS messages.
- *`S4` (`64 KiB`): all 4 client hosts shared the same SQS credentials on each broker, exceeding the per-account `56 MiB` speculative outbound budget at `72` total concurrent `10 × 64 KiB` workers.*

---

## 6. Initial `StorageClass::S3` (RF=3) SQS Evaluation (`4162db71`, pre-`opt-4`)

Enabled `StorageClass::S3` (RF=3 synchronous cross-AZ quorum replication + durable S3 flush, without local disk WAL fsync on the hot path; `Memory` remains forbidden and `RF >= 3` remains mandatory) for SQS in `broker-core` and `protocol-sqs`, evaluated on the 6-server × 4-client (4 distinct SQS accounts) cloud cluster prior to `opt-4`:

| Run | Workload (`c1..c4` → `en1..en6`, 13 ranges) | `JournalS3` (RF=3) | `S3` (RF=3) | Speedup (`S3` vs `JournalS3`) |
| --- | --- | ---: | ---: | ---: |
| **S0** | 1 broker, `1q, 1w, 10e, 1 KiB` (drain, 2k msgs) | `703.1 msg/s` (send `5.25`, recv `4.86`, del `3.82 ms`) | **`855.0 msg/s`** (send **`3.50`**, recv **`4.61`**, del **`3.54 ms`**, `0` err) | **`+21.6%`** (send **`-33%`**) |
| **S1** | `192q, 192w (4×48), 1e, 1 KiB` (pipeline, 12s) | `6,692.6 msg/s` (send `10.7`, del `7.5 ms`) | **`10,078.2 msg/s`** (`192,504` msgs, send **`5.4`**, recv **`6.5`**, del **`5.1 ms`**, `0` err) | **`+50.6%`** (send **`-50%`**) |
| **S3** | `192q, 320w (4×80), 10e, 1 KiB` (`send-only`, 12s) | `73,759.2 msg/s` (`240w`, `72.0 MiB/s`) | **`113,974.5 msg/s` (`111.3 MiB/s`)** (`1,382,670` msgs, send **`7.9–9.1 ms`**, **`0` err**) | **`+54.5%`** |
| **S4** | `96q, 72w (4×18), 10e, 64 KiB` (pipeline, 12s) | `280 MiB/s` (5-node `R7`, 1 NIC) | **`6,819.8 msg/s` (`426.2 MiB/s` / `~6.82 Gbps` TLS)** (`106,450` msgs = `6.5 GiB`, `0` unrec) | **`+52%`**, saturates 4× client NICs |
| **S2** | `192q, 192w (4×48), 10e, 1 KiB` (50/50 pipeline, 15s) | `33,539.2 msg/s` | `14,233.3 msg/s` (`896,540` msgs, `0` err; producer-heavy backlog*) | — |
| **S2b** | `192q, 320w (4×80), 10e, 1 KiB` (50/50 pipeline, 15s) | — | `7,850.6 msg/s` (`555,750` msgs; L0 flush stall under `l0_flush_interval_secs = 0`) | — |

- **PS CAS conflicts**: `2,720` conflicts across `1,165,296` PS writes (**`0.233%`**) over >3M SQS messages; server CPU stayed `24–63%`.
- *Note on `S2` / `S2b`: under `S3`, `SendMessageBatch` (`~7.0 ms`) runs ~2.2× faster than `ReceiveMessage + DeleteMessageBatch` (`~15.5 ms`), so a 50/50 split built a ~500k-message backlog and triggered synchronous SlateDB L0 flush stalls during drain (`l0_flush_interval_secs = 0`), motivating the `opt-4` `SlateDbConfig` and `--producer-pct` work.*

---

## 7. 6-server × 4-client `opt-5` cloud measurements

All `S3` runs below executed consecutively on **one cumulative cluster** (`~3.11M` total messages across **20 `L0 -> SR(0)` SlateDB compactions** on `en1..en6`, `l0_flush_interval_secs = 30`). Cluster tuning matched `opt-5`: `max_in_flight = 1`, host-level Foyer cache, and `sqs.max_active_requests = 512`.

| Run | Workload (`c1..c4` → `en1..en6`, 13 ranges) | `JournalS3` (RF=3) | `S3` (RF=3) `opt-5` | Delta vs `opt-4` `S3` |
| --- | --- | ---: | ---: | --- |
| **S0** | 1 broker, `1q, 1w, 10e, 1 KiB` (drain, 2k msgs, `opt-4`) | `707.0 msg/s` (send `5.83`, recv `4.26`, del `3.54 ms`) | **`1,201.7 msg/s`** (send `2.75`, recv `2.97`, del `2.33 ms`, max `7.3 ms`, `0` err) | baseline |
| **S1** | `192q, 192w (4×48), 1e, 1 KiB` (pipeline 50/50, 12s) | `6,982.4 msg/s` (`104,183` msgs, send `10.4–10.7`, recv `7.6–8.1`, del `6.7–6.9 ms`, max `60.6 ms`, `0` err) | **`10,819.8 msg/s`** (`217,399` msgs, send `4.8–5.1`, recv `5.9–6.3`, del `4.3–4.7 ms`, max `66.6 ms`, `0` err) | `+0.6%` (`S3` **`+55.0%`** vs `JournalS3`) |
| **S2-bal** | `192q, 240w (4×60), 10e, 1 KiB` (pipeline 33/67, 15s) | `33,880.2 msg/s` (`513,180` msgs, send `14.2–15.3`, recv `14.2–16.2`, del `11.1–12.3 ms`, max `117–133 ms`, `0` err) | **`44,747.1 msg/s`** (`678,350` msgs, send `7.5–8.9`, recv `9.5–10.7`, del `6.8–7.9 ms`, **max `107–290 ms`**, `0` err, `0` unrec) | **`+136.7%` (`2.37×`)**, **`~15×` lower max** (`S3` **`+32.1%`** vs `JournalS3`) |
| **S2b-bal** | `192q, 360w (4×90), 10e, 1 KiB` (pipeline 33/67, 15s) | — | **`43,251.0 msg/s`** (`656,040` msgs, send `7.9–12.6`, recv `9.6–14.1`, del `6.7–11.1 ms`, **max `231–326 ms`**, `0` err, `0` unrec) | **`+115.9%` (`2.16×`)**, **`73×` lower max** (`23.8 s → 326 ms`) |
| **S4** | `96q, 72w (4×18), 10e, 64 KiB` (pipeline 33/67, 12s) | — | **`8,729.8 msg/s` (`545.62 MiB/s` / `~8.7 Gbps` TLS)** (`106,680` msgs, send `14.8–15.2`, recv `14.0–14.8`, del `5.4–5.7 ms`, max `230–400 ms`, `0` err) | **`+36.6%`** (`399.5 → 545.6 MiB/s`) |
| **S3** | `192q, 320w (4×80), 10e, 1 KiB` (`send-only`, 12s, cumulative) | `96,785.5 msg/s` (`94.52 MiB/s`, `1,166,450` msgs, send p50 `21.8–32.9`, p99 `76.8–86.0`, max `108–114 ms`, `0` err) | **`120,047.1 msg/s` (`117.24 MiB/s`)** (`1,450,200` msgs, send p50 `11.0–12.3`, p99 `137–141`, **max `175–177 ms`**, `0` err, after 3.11M msgs & 20 compactions) | **`+40.6%`** (`S3` **`+24.0%`** vs `JournalS3`) |

- **Elimination of `S3` compaction stalls**: in `opt-4`, `BlockCachePolicy::default()` omitted `Data` blocks from compaction output (`SR(0)`), `MokaCache` lacked single-flight `fetch_*` deduplication, `PartitionStore::scan_at` disabled `cache_blocks`, and `run_group_commit_loop` / `multi_get_at` performed sequential key lookups. Fixing all five in `opt-5` eliminated the `2–23.8 s` COS compaction tail completely (`max <= 326 ms` across 20 `L0 -> SR(0)` compactions) and restored `S3` to **`+24%` to `+55%`** ahead of `JournalS3` across every workload.

---

## 8. Shared host-level Foyer hybrid SSD cache validation (`888a537a`, `/data` NVMe)

Re-verified after replacing per-range Moka + `SingleFlightCache` with a **shared host-level Foyer `SplitCache`** owned by `PartitionServer` (`128 MiB` in-memory `FoyerCache` for `Index`/`Filters` + `512 MiB` RAM / `4 GiB` `/data` NVMe SSD `FoyerHybridCache` for `Data` blocks via `partition.slatedb.cache_dir`, scoped by `db_cache_id = range.id.0`):

| Run | Workload (`c1..c4` → `en1..en6`, 13 ranges `0x5350`/`0x5351`) | `JournalS3` (Foyer SSD, 12 compactions) | `S3` (Foyer SSD, 25 compactions, co-hosted w/ MQTT) | Notes |
| --- | --- | ---: | ---: | --- |
| **S1** | `192q, 192w (4×48), 1e, 1 KiB` (pipeline 50/50, 12s) | **`6,557.3 msg/s`** (`max 40–53 ms`, `0` err) | **`10,080.6 msg/s`** (`max 47–60 ms`, `0` err) | Parity with `opt-5` Moka |
| **S2-bal** | `192q, 240w (4×60), 10e, 1 KiB` (pipeline 33/67, 15s) | **`32,241.5 msg/s`** (`max 142–179 ms`, `0` err) | **`44,854.7 msg/s`** (`43.80 MiB/s`, `max 130–220 ms`, `0` err) | Beats `opt-5` Moka (`44.7k`) |
| **S2b-bal** | `192q, 360w (4×90), 10e, 1 KiB` (pipeline 33/67, 15s) | — | **`36,811.0 msg/s`** (`35.95 MiB/s`, `0` err, `0` unrec) | Co-hosted w/ 12 MQTT ranges |
| **S4** | `96q, 72w (4×18), 10e, 64 KiB` (pipeline 33/67, 12s) | — | **`10,018.4 msg/s` (`626.15 MiB/s` / `~10.0 Gbps` TLS)** | **`+14.8%`** vs `opt-5` (`545.6 MiB/s`) |
| **S3** | `192q, 320w (4×80), 10e, 1 KiB` (`send-only`, 12s, cumulative) | **`98,175.7 msg/s`** (`95.87 MiB/s`, `max 141–153 ms`, `0` err) | **`98,717.5 msg/s`** (`96.40 MiB/s`, `0` err) | `JournalS3` **`+1.4%`** vs `opt-5` (`96.8k`) |

- **Local SSD tier persistence on graceful shutdown**:
  - `S3` (co-hosted MQTT + SQS, 25 SlateDB compactions): all 6 brokers flushed **`230.0 – 348.7 MB` per host (`1.67 GB` total)** to `/data` NVMe in **`144.6 – 223.4 ms`** (`65M – 145M` on disk).
  - `JournalS3` (SQS-only, 12 SlateDB compactions): all 6 brokers flushed **`133.7 – 235.8 MB` per host (`1.21 GB` total)** to `/data` NVMe in **`96.3 – 162.8 ms`** with zero Direct I/O journal contention (`98.2k msg/s`, `max 141–153 ms`).


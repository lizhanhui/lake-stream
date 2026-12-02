# Lake Stream Performance Profile (Latest Results)

This document summarizes the **most recent benchmark results for each scenario** (latest full regression run at `b2da499`, including `CARBON-015`, 12-byte monotonic `LogAppendTime` record timestamps, and RocksDB-style v4 SST S3 extents). For historical optimization progression, earlier baselines (`ae64d4b`, `9dbc2c4`, `e1f0f2e`, `fb5e355`), and root-cause analyses, see [docs/profiling-history.md](profiling-history.md).

---

## 1. Hardware & Network Testbed

| Node | Host Specs | OS / Kernel | Fault Domain | Local Services |
|------|------------|-------------|--------------|----------------|
| **Node 1 (`en-tx1`, `9.134.132.135`)** | Intel Xeon Platinum 8255C @ 2.50 GHz, 16 vCPU, 31 GiB RAM | Linux `6.6.98-40.6.tl4.x86_64` | `az-1` / `pg-1` | StreamManager (`:9800`), MySQL 8 (`:3306`), PGSTY Silo (`:9000`), GreptimeDB (`:4000`) |
| **Node 2 (`en-tx2`, `9.134.135.80`)** | Intel Xeon Gold 6133, 8 vCPU, 15 GiB RAM | Linux `6.6.98-40.6.tl4.x86_64` | `az-2` / `pg-1` | PGSTY Silo (`:9100`), MinIO (`:9000`) |
| **Node 3 (`en-tx3`, `21.6.29.178`)** | AMD EPYC 7K62, 8 vCPU, 15 GiB RAM | Linux `6.6.119-49.27.tl4.x86_64` | `az-3` / `pg-1` | PGSTY Silo (`:9000`) |

- **Full-mesh LAN RTT:** `tx1↔tx3 = 0.18 ms`, `tx1↔tx2 = 0.29 ms`, `tx2↔tx3 = 0.32–0.35 ms`.
- **Raw TCP bandwidth (`iperf3`, `tx1 ↔ tx2`):**
  - 1 TCP flow: **`1.15 Gbps` (`143.8 MB/s`)**
  - 4 TCP flows: **`2.05 Gbps` (`256.3 MB/s`)**
  - Bidirectional 4+4 TCP flows: **`1.53 + 2.12 = 3.65 Gbps` (`456 MB/s`)**

### Hot-Path Lock-Freedom Invariants
- **Zero global `Mutex`es on append, forward, watermark, or read hot paths:** `streams`, `replicas`, `forward_quarantine`, and `sealed_epochs` are all lock-free `papaya::HashMap<StreamId, ..., IdentityBuildHasher>` (with Fibonacci multiply `0x9E37_79B9_7F4A_7C15`).
- `Extent::append_inner`, `append_raw_batch`, `Stream::next_timestamp_ms` (`fetch_max`), `index_lookup`, `AckQueue::enqueue`, `ArenaBudget` (allocation/drop only), and `DownstreamSender::try_send` (`4,096` frames / `32 MiB` per shard) are lock-free.
- Cold-path quorum seal gating (`PendingSealBarrier`) adds a single predicted-false `pending_seals.is_empty()` branch on the watermark reader; eager `RegisterExtent` clears `FLAG_INIT_FORWARD` on the initial extent of every epoch.

---

## 2. In-Process Micro-Benchmarks & Loopback End-to-End (`tx1`)

### Micro-Benchmarks (`store_append_single` @ `b2da499`, `hasher` @ `fb5e355`)

| Benchmark | Payload / Case | Latency (Median) | Throughput | Notes vs. `ae64d4b` |
|-----------|----------------|-----------------:|-----------:|---------------------|
| `store_append_single` (`handle_frame`, RF=1) | **64 B** | **`1.64 µs`** | `37.19 MiB/s` | `+80 ns` (`LogAppendTime` + 8 B header) |
| `store_append_single` (`handle_frame`, RF=1) | **256 B** | **`1.68 µs`** | `145.03 MiB/s` | `+70 ns` |
| `store_append_single` (`handle_frame`, RF=1) | **1 KiB** | **`2.00 µs`** | `487.50 MiB/s` | **Parity (`-1.0%` latency)** |
| `store_append_single` (`handle_frame`, RF=1) | **4 KiB** | **`3.48 µs`** | `1.10 GiB/s` | Arena rollover variance in microbench; E2E 4 KiB faster below |
| `hasher_lookup` (Identity vs SipHash) | `StreamId` lookup | **`12.8–12.9 ns`** | vs `23.2–23.5 ns` (SipHash) | Unchanged |

### Loopback End-to-End (`RF=2`, `StorageClass::Memory`, `0` errors / `0` reconnects)

| Benchmark | Payload | Commit | Duration | Active Avg / Steady | Peak | Avg | p99 | p99.9 | Steady Max |
|-----------|---------|--------|----------|---------------------|------|-----|-----|-------|------------|
| `pipeline_append` (`4×16`) | **1 KiB** | **`b2da499`** | 15s | **`364,408 ops/s`** (`355.9 MB/s` steady) | **`364.9k`** (`356.3 MB/s`) | `177 µs` (`161 µs` steady) | `316 µs` (`256 µs` steady) | `369 µs` | `451 µs – 1.0 ms` |
| `pipeline_append` (`4×16`) | **4 KiB** | **`b2da499`** | 20s | **`186,566 ops/s`** (`728.8 MB/s` steady) | **`188.5k`** (`736.3 MB/s`) | `325–331 µs` steady | `449–463 µs` steady | `497–518 µs` | `860–978 µs` |
| `concurrent_multi_stream` (`8×4`, `pipe=2`) | **1 KiB** | **`b2da499`** | 15s | **`186,917 ops/s`** (`182.5 MB/s`) | **`194.4k`** (`189.8 MB/s`) | `340 µs` | `581 µs` | `1.5 ms` | `0.9–3.0 ms` |
| `concurrent_multi_stream` (`32×4`, `pipe=2`) | **1 KiB** | **`b2da499`** | 15s | **`284,238 ops/s`** (`277.6 MB/s`) | **`296.8k`** (`289.8 MB/s`) | `896 µs` | `2.0 ms` | `3.0 ms` | `4.1–7.6 ms` |

---

## 3. Real-Network 3-Node Cross-Machine S3 Matrix (`tx1` / `tx2` / `tx3`)

Clean DB + fresh ExtentNodes per cell (`az-1` / `az-2` / `az-3`, `pg-1`, `StorageClass::S3`, v4 SST format, `s3_compression = "none"`, `downstream_conns_per_peer = 4`, `s3_flush_concurrency = 4`, dedicated local Silo S3 per host).

### Multi-Stream Matrix (`concurrent_multi_stream_cluster`, 9 S3 streams balanced `3 + 3 + 3`, `2 writers/stream × 16 pipeline`, 30s)

| Scenario | Commit | Cluster Sustained ops/s | Cluster Sustained MB/s | Peak 5s Sum | Per-Host Avg (`tx1 / tx2 / tx3`) | Per-Host p99 (`tx1 / tx2 / tx3`) | Errors | S3 Flushed (`with_s3_key`) | Peak EN RSS (`tx1 / tx2 / tx3`) |
|----------|--------|------------------------:|-----------------------:|-------------|----------------------------------|----------------------------------|-------:|---------------------------:|---------------------------------|
| **9-Stream RF=1 @ 1 KiB** (`64 MiB` ext) | `a1ad171` | **`512,981`** | **`500.96 MB/s`** | — | `163–269 µs` | `0.5–2.2 ms` | `0` | `233` (`78/76/79`) | — |
| **9-Stream RF=2 @ 1 KiB** (`64 MiB` ext) | **`b2da499`** | **`330,143`** | **`322.40 MB/s`** | **`366.6k` (`358.0 MB/s`)** | `619 µs / 1.1 ms / 1.1 ms` | `3.8 / 4.5 / 4.2 ms` | **`0`** | `156 / 156` (`100%`) | `2.09 / 1.90 / 1.91 GiB` |
| **9-Stream RF=3 @ 1 KiB** (`64 MiB` ext) | **`b2da499`** | **`283,254`** | **`276.62 MB/s`** (`829.8 MB/s` repl.) | **`309.2k` (`301.9 MB/s`)** | `908 µs / 1.2 ms / 958 µs` | `4.1 / 5.5 / 4.5 ms` | **`0`** | `137 / 137` (`100%`) | `2.85 / 2.94 / 2.85 GiB` |
| **9-Stream RF=1 @ 4 KiB** (`64 MiB` ext) | `a1ad171` | **`130,050`** | **`508.00 MB/s`** | — | `230–386 µs` | `0.5–2.9 ms` | `0` | `228` (`79/70/79`) | — |
| **9-Stream RF=2 @ 4 KiB** (`32 MiB` ext) | **`b2da499`** | **`108,631`** | **`424.34 MB/s`** | **`125.5k` (`490.2 MB/s`)** | `1.3 / 2.8 / 2.9 ms` | `6.2 / 8.0 / 7.7 ms` | **`0`** | `402 / 402` (`100%`) | `1.10 / 1.04 / 0.96 GiB` |
| **9-Stream RF=3 @ 4 KiB** (`32 MiB` ext) | **`b2da499`** | **`93,565`** | **`365.49 MB/s`** (`1.10 GB/s` repl.) | **`104.6k` (`408.8 MB/s`)** | `3.0 / 3.0 / 3.1 ms` | **`8.9 / 9.2 / 11.7 ms`** | `8` | `353 / 353` (`100%`) | `1.45 / 1.33 / 1.19 GiB` |

- **Post-v4 SST + `LogAppendTime` (`b2da499`) observations:** Steady-state local `seal_and_create` rollover remained **`12–21 µs`**; **`1,100 / 1,100` (`100%`)** sealed extents across all 7 cluster cells flushed cleanly to Silo as v4 SST files with valid `s3_key` persisted in MySQL, and RSS stayed well below `max_memory_bytes` (`12 / 8 / 8 GiB`). On the heaviest replication cell (`9-Stream RF=3 @ 4 KiB`, `1.10 GB/s` replicated), throughput improved **`+4.2%`** (`93.6k` vs `89.8k`) with **`5×` lower `tx1` p99** (`8.9 ms` vs `47.3 ms`) and fewer errors (`8` vs `18`).

### Single-Stream Matrix (`pipeline_append_cluster`, `4 senders × 16 pipeline`, `max_extent=256 MiB`, primary `tx1`)

| Payload | RF | Commit | Replicas | Peak 5s | Active Avg | Avg | p99 | p99.9 | S3 Flushed | Bottleneck / Observation |
|---------|---:|--------|----------|---------|------------|-----|-----|-------|------------|--------------------------|
| **1 KiB** | **1** | `a1ad171` | `tx1` | **`282.6k` (`276.0 MB/s`)** | `180.0k` (`175.8 MB/s`) | **`124 µs`** | **`281 µs`** | **`680 µs`** | `24` (~6 GiB) | Local Silo ~180 MB/s flush ceiling |
| **1 KiB** | **2** | **`b2da499`** | `tx1, tx2` | **`69.5k` (`67.8 MB/s`)** | **`67.4k` (`65.8 MB/s`)** | `930 µs` | `1.8 ms` | `6.0 ms` | `11 / 11` (`100%`) | `0` errors (`+2.9%` vs `a1ad171`); bounded by `tx1→tx2` RTT (`0.29 ms`) |
| **1 KiB** | **3** | **`b2da499`** | `tx1, tx2, tx3` | **`138.2k` (`135.0 MB/s`)** | **`124.7k` (`121.8 MB/s`)** | **`499 µs`** | `3.2 ms` (`983 µs` peak) | `6.1 ms` | `18 / 18` (`100%`) | `0` errors; peak matches `ae64d4b` (`138.2k`), **~2× faster vs RF=2** via hedged quorum |
| **4 KiB** | **1** | `a1ad171` | `tx1` | **`65.1k` (`254.1 MB/s`)** | `45.8k` (`178.7 MB/s`) | **`224 µs`** | **`457 µs`** | **`1.1 ms`** | `25` (~6.25 GiB) | Local Silo ~180 MB/s flush ceiling |
| **4 KiB** | **2** | `a1ad171` | `tx1, tx2` | `35.4k` (`138.1 MB/s`) | `34.7k` (`135.5 MB/s`) | `1.8 ms` | `2.4 ms` | `6.5 ms` | `19` (~4.75 GiB) | `0` errors; saturated single `tx1→tx2` TCP flow (`1.15 Gbps`) |
| **4 KiB** | **3** | **`b2da499`** | `tx1, tx2, tx3` | **`51.6k` (`201.7 MB/s`)** | **`41.6k` (`162.5 MB/s`)** | **`1.3 ms`** | `6.6 ms` | `56.2 ms` | `23 / 23` (`100%`) | Faster `tx1→tx3` link → hits local Silo ~180 MB/s flush ceiling (parity vs `41.4k`) |

---

## 4. 2-Node Cross-Machine RF=2 S3 Benchmarks (`tx1 ↔ tx2`)

### Single-Stream (`pipeline_append_cluster`, 60s, `4 senders × 16 pipeline`, `max_extent=256 MiB`)

| Payload | Commit | Active Avg ops/s | Active Avg MB/s | Peak 5s MB/s | Avg / p99 / p99.9 | Steady Max | Primary Rollover | S3 Encode | EN1 / EN2 RSS |
|---------|--------|-----------------:|----------------:|-------------:|-------------------|------------|------------------|----------:|---------------|
| **1 KiB** | `a4e401f` | `70,120` | `68.5 MB/s` | `71.4 MB/s` | `898 µs` / `1.1 ms` / `1.9 ms` | `2.3–4.2 ms` (`96.8 ms` 60s max) | **`2–8 µs`** | `~246 ms` | `1.31 / 1.30 GiB` |
| **4 KiB** | `3a187dc` | **`34,811`** | **`136.0 MB/s`** | **`141.7 MB/s`** | `1.8 ms` / `2.2 ms` / `3.8 ms` | `93–99 ms` | **`2 µs`** | `~240 ms` | `1.31 / 1.30 GiB` |

### Bidirectional 8-Stream (`concurrent_multi_stream_cluster`, `4 + 4` primaries, `2 writers/stream × 16 pipeline`, `max_extent=64 MiB`, 60s, `2dfdfe2`)

| Payload | Combined 60s Avg ops/s | Combined 60s Avg MB/s | Peak 5s | 60s Appends | Errors | Node 1 / Node 2 Avg | Node 1 / Node 2 p99 | S3 Flushed | EN1 / EN2 RSS |
|---------|-----------------------:|----------------------:|---------|------------:|-------:|---------------------|---------------------|-----------:|---------------|
| **1 KiB** | **`202,675`** | **`197.92 MB/s`** | **`223.0k` (`217.7 MB/s`)** | `12.16M` (`11.60 GiB`) | **`0`** | `1.3 / 1.2 ms` | `4.2 / 5.4 ms` | `190` | `2.54 / 2.66 GiB` |
| **4 KiB** | **`71,126`** | **`277.83 MB/s`** | **`79.6k` (`311.0 MB/s`)** | `4.27M` (`16.29 GiB`) | **`0`** (`69` auto-resumes) | `4.2 / 3.0 ms` | `13.9 / 11.8 ms` | `265` | `2.54 / 2.79 GiB` |

---

## 5. Live 3-Node Real-Network Failover & Chaos Verification (Shared Silo S3)

1. **Full 24-Scenario SLA Failover Suite (`b2da499`, `RF={2, 3}`, v4 SST + `lz4`):** See [docs/sla.md](sla.md) (**24 / 24 PASS**, **`21–30 ms`** active Primary failover across `SIGKILL` / `SIGTERM` / fast restart, **`0 ms`** `RF=3` Secondary pause, **`0` missing ACKed records (`RPO = 0`)** across `424,178` ACKed + `1,366,592` live tail-read records, `95 / 95` v4 SST extents flushed to Silo).
2. **Full ChaosBlade Fault-Injection Suite:** See [docs/chaos-testing.md](chaos-testing.md) (**20 / 20 PASS** across `D1`–`D5`, `P1`–`P3`, `F1`–`F3`, `C1`–`C3`, `K1`–`K3`, `S1`, `M1`, `R1`).

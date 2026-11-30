# Lake Stream Performance Profile (Latest Results)

This document summarizes the **most recent benchmark results for each scenario**. For historical optimization progression, earlier baselines, and root-cause analyses, see [docs/profiling-history.md](profiling-history.md).

---

## 1. Hardware & Network Testbed

| Node | Host Specs | OS / Kernel | Fault Domain | Local Services |
|------|------------|-------------|--------------|----------------|
| **Node 1 (`en-tx1`, `9.134.132.135`)** | Intel Xeon Platinum 8255C @ 2.50 GHz, 16 vCPU, 31 GiB RAM | Linux `6.6.98-40.6.tl4.x86_64` | `az-1` / `pg-1` | StreamManager (`:9800`), MySQL 8 (`:3306`), PGSTY Silo (`:9000`), GreptimeDB (`:4000`) |
| **Node 2 (`en-tx2`, `9.134.135.80`)** | Intel Xeon Gold 6133, 8 vCPU, 15 GiB RAM | Linux `6.6.98-40.6.tl4.x86_64` | `az-2` / `pg-1` | MinIO (`:9000` / `:9010`) |
| **Node 3 (`en-tx3`, `21.6.29.178`)** | AMD EPYC 7K62, 8 vCPU, 15 GiB RAM | Linux `6.6.119-49.27.tl4.x86_64` | `az-3` / `pg-1` | PGSTY Silo (`:9000`) |

- **Full-mesh LAN RTT:** `tx1↔tx3 = 0.18 ms`, `tx1↔tx2 = 0.29 ms`, `tx2↔tx3 = 0.32–0.35 ms`.
- **Raw TCP bandwidth (`iperf3`, `tx1 ↔ tx2`):**
  - 1 TCP flow: **`1.15 Gbps` (`143.8 MB/s`)**
  - 4 TCP flows: **`2.05 Gbps` (`256.3 MB/s`)**
  - Bidirectional 4+4 TCP flows: **`1.53 + 2.12 = 3.65 Gbps` (`456 MB/s`)**

### Hot-Path Lock-Freedom Invariants
- **Zero global `Mutex`es on append, forward, watermark, or read hot paths:** `streams`, `replicas`, `forward_quarantine`, and `sealed_epochs` are all lock-free `papaya::HashMap<StreamId, ..., IdentityBuildHasher>` (with Fibonacci multiply `0x9E37_79B9_7F4A_7C15`).
- `Extent::append_inner`, `append_raw_batch`, `index_lookup`, `AckQueue::enqueue`, `ArenaBudget` (allocation/drop only), and `DownstreamSender::try_send` (`4,096` frames / `32 MiB` per shard) are lock-free.
- Cold-path quorum seal gating (`PendingSealBarrier`) adds a single predicted-false `pending_seals.is_empty()` branch on the watermark reader; eager `RegisterExtent` clears `FLAG_INIT_FORWARD` on the initial extent of every epoch.

---

## 2. In-Process Micro-Benchmarks & Loopback End-to-End (`tx1`)

### Micro-Benchmarks (`store_append_single` @ `ae64d4b`, `hasher` @ `fb5e355`)

| Benchmark | Payload / Case | Latency (Median) | Throughput |
|-----------|----------------|-----------------:|-----------:|
| `store_append_single` (`handle_frame`, RF=1) | **64 B** | **`1.56 µs`** | `39.14 MiB/s` |
| `store_append_single` (`handle_frame`, RF=1) | **256 B** | **`1.61 µs`** | `151.78 MiB/s` |
| `store_append_single` (`handle_frame`, RF=1) | **1 KiB** | **`2.02 µs`** | `483.43 MiB/s` |
| `store_append_single` (`handle_frame`, RF=1) | **4 KiB** | **`2.76 µs`** | **`1.38 GiB/s`** |
| `hasher_lookup` (Identity vs SipHash) | `StreamId` lookup | **`12.8–12.9 ns`** | vs `23.2–23.5 ns` (SipHash) |

### Loopback End-to-End (`RF=2`, `StorageClass::Memory`, `0` errors / `0` reconnects)

| Benchmark | Payload | Commit | Duration | Active Avg / Steady | Peak 5s | Avg | p99 | p99.9 | Steady Max |
|-----------|---------|--------|----------|---------------------|---------|-----|-----|-------|------------|
| `pipeline_append` (`4×16`) | **1 KiB** | `ae64d4b` | 15s | **`362,000 ops/s`** (`353.52 MB/s` steady) | **`362.0k`** (`353.5 MB/s`) | `179 µs` | `321 µs` | `425 µs` | `2 µs` rollover |
| `pipeline_append` (`4×16`) | **4 KiB** | `9dbc2c4` | 20s | **`183,232 ops/s`** (`715.75 MB/s` steady) | **`183.4k`** (`716.3 MB/s`) | `335–336 µs` | `455–463 µs` | `508–563 µs` | `931 µs – 1.1 ms` |
| `concurrent_multi_stream` (`8×4`, `pipe=2`) | **1 KiB** | `9dbc2c4` | 15s | **`179,736 ops/s`** (`175.5 MB/s`) | **`183.6k`** (`179.3 MB/s`) | `342 µs` | `634 µs` | `1.5 ms` | `2.4–2.6 ms` |
| `concurrent_multi_stream` (`32×4`, `pipe=2`) | **1 KiB** | `9dbc2c4` | 15s | **`290,946 ops/s`** (`284.1 MB/s`) | **`294.6k`** (`287.7 MB/s`) | `882 µs` | `2.0 ms` | `3.0 ms` | `3.5–4.2 ms` |

---

## 3. Real-Network 3-Node Cross-Machine S3 Matrix (`tx1` / `tx2` / `tx3`)

Clean DB + fresh ExtentNodes per cell (`az-1` / `az-2` / `az-3`, `pg-1`, `StorageClass::S3`, `s3_compression = "none"`, `downstream_conns_per_peer = 4`, `s3_flush_concurrency = 4`, dedicated local S3 per node).

### Multi-Stream Matrix (`concurrent_multi_stream_cluster`, 9 S3 streams balanced `3 + 3 + 3`, `2 writers/stream × 16 pipeline`, 30s)

| Scenario | Commit | Cluster Sustained ops/s | Cluster Sustained MB/s | Peak 5s Sum | Per-Host Avg (`tx1 / tx2 / tx3`) | Per-Host p99 (`tx1 / tx2 / tx3`) | Errors | S3 Flushed (`with_s3_key`) | Peak EN RSS (`tx1 / tx2 / tx3`) |
|----------|--------|------------------------:|-----------------------:|-------------|----------------------------------|----------------------------------|-------:|---------------------------:|---------------------------------|
| **9-Stream RF=1 @ 1 KiB** (`64 MiB` ext) | `a1ad171` | **`512,981`** | **`500.96 MB/s`** | — | `163–269 µs` | `0.5–2.2 ms` | `0` | `233` (`78/76/79`) | — |
| **9-Stream RF=2 @ 1 KiB** (`64 MiB` ext) | **`ae64d4b`** | **`385,290`** | **`376.26 MB/s`** | **`401.6k` (`392.2 MB/s`)** | `898 / 841 / 562 µs` | `1.8 / 2.9 / 2.1 ms` | **`0`** | `181 / 181` (`100%`) | `2.10 / 2.09 / 2.16 GiB` |
| **9-Stream RF=3 @ 1 KiB** (`64 MiB` ext) | **`ae64d4b`** | **`296,700`** | **`289.74 MB/s`** (`869.2 MB/s` repl.) | **`335.9k` (`328.0 MB/s`)** | `905 / 1100 / 927 µs` | `3.2 / 4.4 / 4.7 ms` | **`0`** | `140 / 140` (`100%`) | `3.15 / 2.77 / 3.00 GiB` |
| **9-Stream RF=1 @ 4 KiB** (`64 MiB` ext) | `a1ad171` | **`130,050`** | **`508.00 MB/s`** | — | `230–386 µs` | `0.5–2.9 ms` | `0` | `228` (`79/70/79`) | — |
| **9-Stream RF=2 @ 4 KiB** (`32 MiB` ext) | **`ae64d4b`** | **`121,629`** | **`475.11 MB/s`** | **`145.0k` (`566.4 MB/s`)** | `2.3 / 1.8 / 1.3 ms` | `5.4 / 5.0 / 3.1 ms` | **`0`** | `453 / 453` (`100%`) | `1.15 / 1.09 / 1.16 GiB` |
| **9-Stream RF=3 @ 4 KiB** (`32 MiB` ext) | **`ae64d4b`** | **`89,771`** | **`350.67 MB/s`** (`1.05 GB/s` repl.) | **`106.6k` (`416.5 MB/s`)** | `3.5 / 2.8 / 3.2 ms` | `47.3 / 10.6 / 9.6 ms` | `18` | `343 / 343` (`100%`) | `1.65 / 1.32 / 1.30 GiB` |

- **Post-simplification (`ae64d4b`) observations:** Steady-state local `seal_and_create` rollover remained **`9–15 µs`** across all cells; **`1,133 / 1,133` (`100%`)** sealed extents transitioned cleanly `Active → Sealed → Flushed` with valid `s3_key` persisted in MySQL, and RSS stayed well below `max_memory_bytes` (`12 / 8 / 8 GiB`).

### Single-Stream Matrix (`pipeline_append_cluster`, `4 senders × 16 pipeline`, `max_extent=256 MiB`, primary `tx1`)

| Payload | RF | Commit | Replicas | Peak 5s | Active Avg | Avg | p99 | p99.9 | S3 Flushed | Bottleneck / Observation |
|---------|---:|--------|----------|---------|------------|-----|-----|-------|------------|--------------------------|
| **1 KiB** | **1** | `a1ad171` | `tx1` | **`282.6k` (`276.0 MB/s`)** | `180.0k` (`175.8 MB/s`) | **`124 µs`** | **`281 µs`** | **`680 µs`** | `24` (~6 GiB) | Local Silo ~180 MB/s flush ceiling |
| **1 KiB** | **2** | `a1ad171` | `tx1, tx2` | `66.7k` (`65.1 MB/s`) | `65.5k` (`64.0 MB/s`) | `962 µs` | `1.2 ms` | `2.0 ms` | `11` | `0` errors; bounded by `tx1→tx2` RTT (`0.29 ms`) |
| **1 KiB** | **3** | **`ae64d4b`** | `tx1, tx2, tx3` | **`138.2k` (`135.0 MB/s`)** | **`134.2k` (`131.0 MB/s`)** | **`462 µs`** | **`754 µs`** | **`1.1 ms`** | `16 / 16` (25s) | `0` errors, `11–12 µs` rollover; **>2× faster vs RF=2** via hedged quorum |
| **4 KiB** | **1** | `a1ad171` | `tx1` | **`65.1k` (`254.1 MB/s`)** | `45.8k` (`178.7 MB/s`) | **`224 µs`** | **`457 µs`** | **`1.1 ms`** | `25` (~6.25 GiB) | Local Silo ~180 MB/s flush ceiling |
| **4 KiB** | **2** | `a1ad171` | `tx1, tx2` | `35.4k` (`138.1 MB/s`) | `34.7k` (`135.5 MB/s`) | `1.8 ms` | `2.4 ms` | `6.5 ms` | `19` (~4.75 GiB) | `0` errors; saturated single `tx1→tx2` TCP flow (`1.15 Gbps`) |
| **4 KiB** | **3** | `a1ad171` | `tx1, tx2, tx3` | **`52.2k` (`203.8 MB/s`)** | **`41.4k` (`161.7 MB/s`)** | **`1.2 ms`** | **`5.6 ms`** | **`22.1 ms`** | `23` (~5.75 GiB) | Faster `tx1→tx3` link → hits local Silo ~180 MB/s flush ceiling |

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

## 5. Live 3-Node Real-Network Failover Verification (Shared Silo S3)

1. **Single-Stream RF=3 Primary `SIGKILL` (`en-tx1` killed at `t=9s` of 25s, 1 KiB):**
   - **Failover time (`SIGKILL` → all 4 senders reconnected on `en-tx3` `epoch = 1`):** **`12 ms`**.
   - Both surviving secondaries (`en-tx2`, `en-tx3`) satisfied strict intersecting RF=3 seal quorum (`2/2` secondaries), reconciled all autonomous rollovers, and DR-flushed all pre-crash extents to shared Silo (**0 offset gaps**, `1,944,464` appends, `15/15` extents `Flushed` with `s3_key`).
2. **Multi-Stream 9-Stream RF=3 Node `SIGKILL` (`en-tx2` killed at `t=9s` of 25s, 1 KiB):**
   - Pre-kill `216,829 ops/s` → post-kill sustained **`165–184k ops/s`** on 2 surviving nodes (`4,538,675` appends, **0 offset gaps** across all 160 extents of all 9 streams). Unaffected primaries stayed on `epoch = 0` uninterrupted.
3. **Full ChaosBlade Fault-Injection Suite:** See [docs/chaos-testing.md](chaos-testing.md) (plus post-simplification 12/12 re-verification covering `D1`–`D4`, `P1`–`P3`, `F1`, `C3`, `K3`, `S1`, and `R1` with `> 8.0M` verified ACKed records, `0` missing, `0` corrupted, `0` gaps).

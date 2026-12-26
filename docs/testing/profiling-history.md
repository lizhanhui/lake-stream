# Profiling History & Optimization Progression

This archive preserves historical benchmark runs and milestone-by-milestone optimization logs that have been superseded by newer measurements. For the **latest results per scenario**, see [docs/testing/profiling-kafka-throughput.md](profiling-kafka-throughput.md).

---

## Early In-Memory Replication Baselines

```text
═══════════════════════════════════════════════════════════════
  Pipeline Append Benchmark Results
═══════════════════════════════════════════════════════════════
  Duration:        5.05s
  Senders:         4 (single stream)
  Payload size:    1024 bytes
  Arena capacity:  64 MiB
  RF:              2
  Pipeline depth:  16
───────────────────────────────────────────────────────────────
  Total appends:   652858
  Total bytes:     668526592 (668.53 MB)
  Throughput:      129167 ops/sec
  Throughput:      126.14 MB/sec
  Total seals:     371
───────────────────────────────────────────────────────────────
  Latency p50:     404.398µs
  Latency p99:     602.697µs
  Latency max:     82.860706ms
═══════════════════════════════════════════════════════════════
```

### Epoch-based stream seal-and-new

```text
═══════════════════════════════════════════════════════════════
  Pipeline Append Benchmark Results
═══════════════════════════════════════════════════════════════
  Duration:        5.01s
  Senders:         4 (single stream)
  Payload size:    1024 bytes
  Arena capacity:  64 MiB
  RF:              2
  Pipeline depth:  16
───────────────────────────────────────────────────────────────
  Total appends:   915031
  Total bytes:     936991744 (936.99 MB)
  Throughput:      182565 ops/sec
  Throughput:      178.29 MB/sec
  Errors:          0
───────────────────────────────────────────────────────────────
  Latency p50:     338µs
  Latency p99:     565.948µs
  Latency max:     892.034µs
═══════════════════════════════════════════════════════════════
```

### Autonomously Recycling

```text
═══════════════════════════════════════════════════════════════════════════════════════════════════════════════
  Pipeline Append Benchmark  |  senders=4  payload=1024B  RF=2  pipeline=4  max_extents=4
═══════════════════════════════════════════════════════════════════════════════════════════════════════════════
   elapsed     ops/sec      MB/sec   appends    errors       avg       p99     p99.9       max
  --------  ----------  ----------  --------  --------  --------  --------  --------  --------
      5.0s       95027    92.80 MB    475135         0     165us     254us     295us     856us
     10.0s       96466    94.20 MB    482328         0     162us     250us     293us     932us
     15.0s       95599    93.36 MB    477993         0     163us     253us     291us     523us
     20.0s       96887    94.62 MB    484433         0     161us     250us     290us     577us
     25.0s       96689    94.42 MB    483443         0     162us     251us     292us     815us
     30.0s       96875    94.60 MB    484377         0     161us     250us     292us     914us
     35.0s       95990    93.74 MB    479951         0     163us     252us     294us     830us
     40.0s       96331    94.07 MB    481656         0     162us     251us     296us     782us
     45.0s       92418    90.25 MB    462088         0     169us     269us     380us     3.2ms
     50.0s       94739    92.52 MB    473694         0     165us     258us     315us     848us
     55.0s       94563    92.35 MB    472813         0     165us     268us     418us     1.5ms
     60.0s       95582    93.34 MB    477910         0     163us     254us     312us     989us
     65.0s       96727    94.46 MB    483636         0     162us     250us     290us     651us
     70.0s       96696    94.43 MB    483479         0     162us     249us     288us     565us
     75.0s       96166    93.91 MB    480832         0     163us     251us     292us     688us
     80.0s       97116    94.84 MB    485580         0     161us     249us     289us     774us
     85.0s       96105    93.85 MB    480525         0     163us     252us     293us     788us
     90.0s       95958    93.71 MB    479791         0     163us     252us     294us     730us
     95.0s       96364    94.11 MB    481819         0     162us     252us     298us     783us
    100.0s       95992    93.74 MB    479959         0     163us     252us     293us     764us
    105.0s       96096    93.84 MB    480480         0     163us     252us     297us     603us
    110.0s       96552    94.29 MB    482761         0     162us     250us     289us     813us
    115.0s       94839    92.62 MB    474194         0     165us     266us     405us     697us
    120.0s       95398    93.16 MB    476990         0     164us     254us     298us     1.1ms
    125.0s           0     0.00 MB         0         0         -         -         -         -
───────────────────────────────────────────────────────────────────────────────────────────────────────────────
  TOTAL         92046 ops/s    89.89 MB/s  11505867 appends  0 errors  |  avg 163us  p99 254us  p99.9 306us  max 3.2ms
═══════════════════════════════════════════════════════════════════════════════════════════════════════════════
```

### Core Affinity

```text
═══════════════════════════════════════════════════════════════════════════════════════════════════════════════
  Pipeline Append Benchmark  |  senders=4  payload=1024B  RF=2  pipeline=4  cache_extents=4
═══════════════════════════════════════════════════════════════════════════════════════════════════════════════
   elapsed     ops/sec      MB/sec   appends    errors       avg       p99     p99.9       max
  --------  ----------  ----------  --------  --------  --------  --------  --------  --------
      5.0s      100346    97.99 MB    501732         0     156us     240us     273us     342us
     10.0s      104229   101.79 MB    521143         0     150us     235us     270us     449us
     15.0s      103127   100.71 MB    515637         0     151us     236us     273us     391us
     20.0s      104726   102.27 MB    523631         0     149us     233us     268us     360us
     25.0s      111033   108.43 MB    555164         0     140us     214us     246us     332us
     30.0s      110496   107.91 MB    552481         0     141us     216us     248us     326us
     35.0s      110968   108.37 MB    554838         0     141us     214us     247us     346us
     40.0s      110411   107.82 MB    552054         0     141us     218us     254us     408us
     45.0s      110050   107.47 MB    550249         0     142us     220us     255us     700us
     50.0s      109667   107.10 MB    548334         0     142us     227us     281us     1.3ms
     55.0s      102048    99.66 MB    510241         0     153us     238us     273us     359us
     60.0s      101455    99.08 MB    507277         0     154us     240us     275us     1.2ms
     65.0s      106754   104.25 MB    533770         0     146us     230us     266us     359us
     70.0s      104752   102.30 MB    523759         0     149us     235us     274us     525us
     75.0s      110805   108.21 MB    554025         0     141us     215us     247us     455us
     80.0s      108430   105.89 MB    542152         0     144us     225us     260us     357us
     85.0s      108037   105.50 MB    540183         0     144us     225us     260us     349us
     90.0s      102895   100.48 MB    514476         0     152us     237us     273us     403us
     95.0s      106613   104.11 MB    533067         0     146us     229us     263us     345us
    100.0s      106537   104.04 MB    532687         0     146us     231us     269us     756us
    105.0s      103615   101.19 MB    518074         0     151us     236us     272us     370us
    110.0s      104880   102.42 MB    524399         0     149us     241us     317us     1.1ms
    115.0s      101571    99.19 MB    507854         0     154us     239us     277us     392us
    120.0s      108028   105.50 MB    540139         0     144us     227us     264us     381us
    125.0s           0     0.00 MB         0         0         -         -         -         -
───────────────────────────────────────────────────────────────────────────────────────────────────────────────
  TOTAL        102058 ops/s    99.67 MB/s  12757366 appends  0 errors  |  avg 147us  p99 231us  p99.9 269us  max 1.3ms
═══════════════════════════════════════════════════════════════════════════════════════════════════════════════
```

---

## Loopback RF=2 Hot-Path & Batching Evolution (`pipeline_append`)

All runs: `4 senders × 16 in-flight` (64 total in-flight), RF=2 (`StorageClass::Memory`), `min=8 MiB`, `max=256 MiB`, `cache_extents=4`, `growth=8x`, `tikv-jemallocator`, FlatBuffers length-field RPC framing, `0` errors, `0` reconnects.

| Milestone | Payload | Duration | Active Avg ops/s | Active Avg MB/s | Peak 5s Interval | Avg | p99 | p99.9 | Steady Max |
|-----------|---------|----------|------------------|-----------------|------------------|-----|-----|-------|------------|
| Pre-optimization baseline (`tracing`) | 1 KiB | 120s | `130,300` | `127.2 MB/s` | — | `453 µs` | — | `1.2 ms` | — |
| `fastrace` + `logforth` migration (`8c7811a`) | 1 KiB | 120s | `133,700` | `130.6 MB/s` | — | `440 µs` | — | — | — |
| Tier 1+2 hot-path batching & lock reduction (`511678b`) | 1 KiB | 120s | `230,800` | `225.4 MB/s` | — | `250 µs` | — | — | — |
| Write-protocol batching (`AppendBatch`/`ForwardBatch`) + `writev` (`ae48240`) | 1 KiB | 120s | `292,362` | `285.51 MB/s` | `319,368` (`311.88 MB/s`) | `196 µs` | `295 µs` | `335 µs` | `9.0 ms` (120s max) |
| + `mmap` `ExtentIndex`, pool recycling, replication hardening & FlatBuffers control-plane (`fb5e355`) | **1 KiB** | 20s | **`343,375`** | **`335.33 MB/s`** | **`371,026` (`362.33 MB/s`)** | **`158–172 µs`** | **`246–255 µs`** | **`283–291 µs`** | **`456–760 µs`** |
| Same stack at **4 KiB** (`3a187dc` / `fb5e355`) | **4 KiB** | 30s | **`171,948`** | **`671.67 MB/s`** | **`182,627` (`713.39 MB/s`)** | **`338 µs`** | **`466 µs`** | **`515 µs`** | **`593 µs – 1.3 ms`** |

4 KiB loopback per-interval output (`3a187dc`, `BENCH_PAYLOAD_BYTES=4096 BENCH_DURATION_SECS=30`, `5,158,445` appends = `~19.68 GiB`, ~78 × 256 MiB extent rollovers):

```text
  Pipeline Append Benchmark  |  senders=4  payload=4096B  RF=2  pipeline=16  cache_extents=4  growth=8x
   elapsed     ops/sec      MB/sec   appends    errors    reconn       avg       p99     p99.9       max
  --------  ----------  ----------  --------  --------  --------  --------  --------  --------  --------
      5.0s      124061   484.61 MB    620304         0         0     502us     742us     1.1ms     5.5ms
     10.0s      179283   700.33 MB    896416         0         0     343us     473us     519us     802us
     15.0s      182627   713.39 MB    913136         0         0     336us     466us     515us     971us
     20.0s      182048   711.12 MB    910240         0         0     338us     454us     493us     593us
     25.0s      181978   710.85 MB    909888         0         0     338us     456us     538us     977us
     30.0s      181692   709.74 MB    908461         0         0     338us     470us     715us     1.3ms
```

---

## 2-Node Cross-Machine RF=2 S3 Single-Stream Evolution (`pipeline_append_cluster`)

Setup: Node 1 (`en-tx1`, Primary → local Silo) + Node 2 (`en-tx2`, Secondary), `4 senders × 16 in-flight`, `StorageClass::S3`, `min=8 MiB`, `max=256 MiB`, `cache_extents=4`, `growth=2x`, `s3_compression="none"`, 60s sustained runs, `0` errors, `0` reconnects.

| Stage | Payload | Active Avg ops/s | Active Avg MB/s | Peak 5s MB/s | Avg / p99 / p99.9 | 60s Max (Clean Rollover Window) | Primary Rollover | S3 Encode Time | EN1 / EN2 RSS |
|-------|---------|------------------|-----------------|--------------|-------------------|---------------------------------|------------------|----------------|---------------|
| **Baseline** | 1 KiB | `65,706` (`60.7k` w/ trailing tick) | `64.2 MB/s` | `69.0 MB/s` | `959 µs` / `1.2 ms` / `1.9 ms` | `~600 ms` (`92–94 ms` every ~4s) | `~92,000 µs` | `~906 ms` (sync) | `~2.6 GiB` |
| **+ Rollover pool recycling + async standby prealloc + `mmap` `ExtentIndex`** | 1 KiB | `73,970` (`68.3k` w/ trailing tick) | `72.2 MB/s` | `77.5 MB/s` | `852 µs` / `1.2 ms` / `1.9 ms` | `568.8 ms` (`17.0 ms` clean) | **`1–9 µs`** | `~906 ms` (sync) | **`1.32 / 1.30 GiB`** |
| **+ Off-lock `spawn_blocking` single-alloc S3 encode + `Bytes` upload (`a4e401f`)** | **1 KiB** | `70,120` (`64.7k` w/ trailing tick) | `68.5 MB/s` | `71.4 MB/s` | `898 µs` / `1.1 ms` / `1.9 ms` | **`96.8 ms`** (**`2.3–4.2 ms`** clean!) | **`2–8 µs`** | **`~246 ms`** (off-lock) | **`1.31 / 1.30 GiB`** |
| **Same stack at 4 KiB (`3a187dc`)** | **4 KiB** | **`34,811`** | **`136.0 MB/s`** | **`141.7 MB/s`** | `1.8 ms` / `2.2 ms` / `3.8 ms` | `368.9 ms` (ramp-up; steady `93–99 ms`) | **`2 µs`** | `~240 ms` (off-lock) | **`1.31 / 1.30 GiB`** |

### Root Causes Identified & Fixed
1. **92 ms rollover stall & 2× RSS bloat (`extent.rs`, `stream.rs`):** `Extent::index` used `std::alloc::alloc_zeroed(256 MiB)`; under jemalloc, dirty chunk reuse triggered synchronous `memset(0)` across all 65,536 pages (~85 ms + 256 MiB wasted physical RSS per 256 MiB extent). Secondary `register_extent_if_absent` never recycled from `extent_pool`, and Primary popped before evicting. Switching `ExtentIndex` to `mmap(MAP_PRIVATE | MAP_ANONYMOUS)` + evict-before-pop recycling + off-lock `spawn_blocking` standby pre-allocation dropped Primary rollover to **`2–8 µs`**, Secondary `ForwardInitExtent` to **`0.16–0.60 ms`**, and RSS by **~50%**.
2. **300–600 ms periodic stalls (`s3_flusher.rs`, `s3_codec.rs`, `s3.rs`):** `s3_flusher` called `encode_extent_range` synchronously inside `stream.with_extent(...)`, holding `stream.inner.read()` and starving a Tokio async worker thread for **~906 ms** while reallocating an un-sized `Vec<u8>` ~20×, allocating 4,080 per-chunk `Vec`s, copying 256 MiB twice, and cloning the 256 MiB `Vec<u8>` on `upload()`. Snapshotting `Bytes` + chunk offsets in ~20 µs, encoding in one pre-sized allocation on `spawn_blocking`, and uploading `Bytes` cut encode time **3.7×** (`906 → 246 ms`) and eliminated all `300–600 ms` spikes.
3. **141.7 MB/s single-stream 4 KiB ceiling:** Matches `iperf3` single-TCP-flow line rate (`1.15 Gbps` = `143.8 MB/s`) and sequential single-extent Silo flush rate (`1.92 s` / 256 MiB ≈ `133 MB/s`).

---

## Earlier 3-Node Milestones (Superseded by `ae64d4b`)

### Post-`a1ad171` + `8d7e2a2` 3-Node Multi-Stream Matrix (9 S3 streams, `3 + 3 + 3`, 30s)

| Payload | RF | Cluster Sustained ops/s | Cluster Sustained MB/s | Sum of Host 5s Peaks | Per-Host Avg | Per-Host p99 | Total Appends (30s) | S3 Flushed (`tx1/tx2/tx3`) |
|---------|---:|------------------------:|-----------------------:|---------------------:|--------------|--------------|--------------------:|---------------------------:|
| **1 KiB** | **2** | **`388,990`** | **`379.87 MB/s`** | — | `556–892 µs` | `2.0–3.1 ms` | `11.68M` (`11.14 GiB`) | `182` (`51/55/76`, 64 MiB) |
| **1 KiB** | **3** | **`291,907`** | **`285.07 MB/s`** | — | `0.94–1.1 ms` | `3.0–4.8 ms` | `8.76M` (`8.35 GiB` / `25.1 GiB` repl.) | `139` (`48/43/48`, 64 MiB) |
| **4 KiB** | **2** | **`116,338`** | **`454.45 MB/s`** | **`538.9 MB/s`** | `1.8–2.6 ms` | `6.5–7.2 ms` | `3.50M` (`13.36 GiB`) | `434` (`138/143/153`, 32 MiB) |
| **4 KiB** | **3** | **`104,347`** | **`407.60 MB/s`** | **`464.6 MB/s`** | **`2.7 ms`** (all 3) | `8.6–9.9 ms` | `3.14M` (`11.99 GiB` / **`36.0 GiB`** repl.) | `390` (`131/128/131`, 32 MiB) |

### Post-Migration Regression Verification (`feat/az`, `fb5e355`)

After adding AZ + placement-group topology registration & hierarchical replica spreading (`e83e36d`) and migrating all remaining control-plane payloads + error messages into FlatBuffers metadata (`fb5e355`, deleting `components/rpc/src/payload.rs`):

- **Tests:** `207/207` workspace unit tests + `19/19` integration tests across all 7 suites (`226/226` total) pass with 0 clippy warnings.
- **Micro-benchmarks (`store_append_single` & `hasher`):**
  - `64 B`: `1.54 µs` (`39.7 MiB/s`); `256 B`: `1.56 µs` (`156.9 MiB/s`, `-5.9%`); `1 KiB`: **`1.63 µs`** (`599.0 MiB/s`, `+43%`); `4 KiB`: **`3.08 µs`** (**`1.24 GiB/s`**, `+80%`).
  - `hasher_lookup`: `12.8–12.9 ns` (identity) vs `23.2–23.5 ns` (SipHash).
- **Loopback end-to-end (`RF=2`):**
  - `pipeline_append` 1 KiB (20s): **`343,375 ops/s`** active avg, **`371,026 ops/s` (`362.33 MB/s`)** peak, `avg 158–172 µs`, `p99 246–255 µs`, **`max 456–760 µs`**, `0` errors.
  - `pipeline_append` 4 KiB (20s): **`181,901 ops/s` (`710.55 MB/s`)** steady, `avg 337–342 µs`, `p99 461–476 µs`, `max 911–967 µs` steady, `0` errors.
  - `concurrent_multi_stream` (8 streams × 2 writers, `pipeline=2`, 1 KiB, 15s): **`153,931 ops/s` (`150.32 MB/s`)** active avg, **`157,052 ops/s`** peak, `avg 205 µs`, `p99 325 µs`, `max 2.3 ms`, `0` errors.
- **3-Node cross-machine with live `az-1` / `az-2` / `az-3` (`pg-1`) topology (20s runs):**
  - Single-stream RF=3 @ 1 KiB: **`140.0k`** active avg / **`148.3k` (`144.9 MB/s`)** peak, `avg 442 µs`, `p99 724 µs`, `max 1.4–2.5 ms` steady, `0` errors.
  - 9-stream (`3 + 3 + 3`) RF=2 @ 1 KiB: **`388,836 ops/s` (`379.72 MB/s`)**, `avg 565–905 µs`, `0` errors, `0` reconnects (`-0.04%` vs pre-migration `388,990 ops/s`).
  - 9-stream (`3 + 3 + 3`) RF=3 @ 4 KiB (32 MiB extents): **`96.7k ops/s` (`377.9 MB/s` logical / `1.13 GB/s` replicated)**, `avg 2.7–3.0 ms`.

### Post-Hardening Profile (`e1f0f2e`: Single-Lock Forward Init + Bounded `DownstreamSender` + Lock-Free `forward_quarantine`)

Changes profiled relative to `fb5e355`:
1. **`56305c4`**: Squashed MySQL migrations (`V1`–`V6` → `V1__initial_schema.sql`) and removed ~846 net lines of dead/legacy code.
2. **`2d9bdd9`**: Eliminated re-entrant `parking_lot::RwLock::read()` deadlock in `maybe_build_init_forward` by unifying one-shot `ForwardInitExtent` + event send into `Stream::send_forward_with_init` under a single `stream.inner.read()` lock (cutting per-forward lock acquisitions from 5 to 1 and short-circuiting RF=1).
3. **`0ae68ba`**: Replaced raw `mpsc::channel(262_144)` in `DownstreamPool` with byte- and frame-bounded `DownstreamSender` (`4,096` frames / `32 MiB` per shard, RAII `QueuedFrame` + `BatchBytesGuard`, `MAX_WRITEV_BATCH = 256`), preventing RF=3 slow-secondary lag from pinning gigabytes of `BytesMut` slabs outside `max_memory_bytes`.
4. **`e1f0f2e`**: Replaced the last global hot-path `Mutex` (`forward_quarantine`) with lock-free `papaya::HashMap<StreamId, Epoch, IdentityBuildHasher>`.

- **Micro-benchmarks (`store_append_single`):**
  - `64 B`: `1.53 µs` (`39.86 MiB/s`); `256 B`: `1.53 µs` (`159.97 MiB/s`, `-3.0%`); `1 KiB`: `1.86 µs` (`525.64 MiB/s`); `4 KiB`: `3.20 µs` (`1.19 GiB/s`).
- **Loopback end-to-end (`RF=2`, `StorageClass::Memory`, `0` errors / `0` reconnects):**
  - `pipeline_append` **1 KiB** (20s, `4×16`): **`342,714 ops/s`** active avg / **`363.6k` steady**, peak **`372,623 ops/s` (`363.89 MB/s`)**, `avg 157–168 µs`, `p99 246–266 µs`, steady `max 486 µs – 1.0 ms`.
  - `pipeline_append` **4 KiB** (20s, `4×16`): **`182,457 ops/s` (`712.73 MB/s`)** steady, peak **`184,446 ops/s` (`720.49 MB/s`)**, `avg 332–343 µs`, `p99 453–470 µs`, steady `max 907–956 µs`.
  - `concurrent_multi_stream` **1 KiB** (15s, `8×2`, `pipeline=2`): **`153,469 ops/s` (`149.87 MB/s`)**, peak **`156,240 ops/s`**, `avg 206 µs`, `p99 328 µs`, **`max 1.7 ms`** (improved from `2.3 ms`).

| Scenario (`e1f0f2e`, 30s) | Cluster Sustained ops/s | Cluster Sustained MB/s | Peak 5s Sum | Per-Host Avg | Per-Host p99 | Errors | S3 Flushed | Peak EN RSS (`tx1 / tx2 / tx3`) |
|----------|------------------------:|-----------------------:|-------------|--------------|--------------|-------:|-----------:|---------------------------------|
| Single-Stream RF=3 @ 1 KiB (25s, remote primary `tx3`) | `92,704` active | `90.53 MB/s` | `98.4k` (`96.1 MB/s`) | `677 µs` | `1.0 ms` | **`0`** | `12 / 12` (`100%`) | `1.27 / 1.27 / 1.29 GiB` |
| **9-Stream RF=2 @ 1 KiB** (`64 MiB` ext) | **`368,665`** | **`360.03 MB/s`** | **`398.5k` (`389.2 MB/s`)** | `490 µs / 904 µs / 1.0 ms` | `1.3 / 3.5 / 3.3 ms` | **`0`** | `173 / 173` (`100%`) | `2.16 / 2.03 / 1.91 GiB` |
| **9-Stream RF=3 @ 1 KiB** (`64 MiB` ext) | **`295,186`** | **`288.27 MB/s`** (`864.8 MB/s` repl.) | `324.6k` (`317.0 MB/s`) | `881 µs / 1.2 ms / 923 µs` | `3.3 / 4.5 / 4.5 ms` | **`0`** | `138 / 138` (`100%`) | **`2.92 / 2.76 / 3.19 GiB`** |
| **9-Stream RF=2 @ 4 KiB** (`32 MiB` ext) | **`118,472`** | **`462.78 MB/s`** | **`540.3 MB/s`** | `1.6 / 1.9 / 2.6 ms` | `5.9 / 5.2 / 5.5 ms` | `4` | `443 / 443` (`100%`) | **`0.91 / 1.24 / 0.84 GiB`** |
| **9-Stream RF=3 @ 4 KiB** (`32 MiB` ext) | **`94,755`** | **`370.14 MB/s`** (`1.11 GB/s` repl.) | `411.6 MB/s` | `3.0 / 2.8 / 3.3 ms` | `11.0 / 10.6 / 13.0 ms` | `10` | `358 / 358` (`100%`) | **`1.35 / 1.23 / 1.79 GiB`** |

- **RSS Impact of Bounded `DownstreamSender` (`0ae68ba`):** Under `RF=3 @ 4 KiB`, `en-tx3` peak RSS dropped **-83%** (`10.46 GiB → 1.79 GiB`); under `RF=3 @ 1 KiB`, `en-tx3` peak RSS dropped **-35%** (`4.92 GiB → 3.19 GiB`).
- **Durability:** **`1,124 / 1,124` (`100%`)** sealed extents across all 5 cluster runs flushed to S3 with valid `s3_key`.

### Post-Remediation Regression Profile (`9dbc2c4`: Lock-Free Audit + Full Production-Readiness Hardening)

Profiled after completing all four production-readiness review rounds (`b03366b..9dbc2c4`, covering lock-free `sealed_epochs` epoch fencing, atomic `ArenaBudget`/`ArenaReservation`, recycled-extent `index_lookup` bounds + `FinishFlushGuard`, mandatory per-chunk CRC32 + `watch`-based single-flight `S3ReadCache`, `has_primary_state` + `incarnation_id` restart-safe failover, atomic seal reconciliation + disjoint range clamping, SM `EnClientPool`, MySQL indexes/lock-free progress updates, bounded `ReadResp`/batch coalescing, and Fibonacci-mixed `IdentityHasher`).

- **Micro-benchmarks (`store_append_single`):**
  - `64 B`: `1.59 µs` (`38.32 MiB/s`, `+60 ns` vs `1.53 µs`); `256 B`: `1.63 µs` (`150.20 MiB/s`); `1 KiB`: `1.92 µs` (`507.87 MiB/s`, within noise); `4 KiB`: `3.24 µs` (`1.18 GiB/s`, no change, `p = 0.58`).
- **Loopback end-to-end (`RF=2`, `StorageClass::Memory`, `0` errors / `0` reconnects):**
  - `pipeline_append` **1 KiB** (20s, `4×16`): **`342,595 ops/s`** active avg / **`366.8k` steady**, peak **`375,331 ops/s` (`366.53 MB/s`)** (`+0.7%` vs `e1f0f2e`), `avg 156–163 µs`, `p99 242–257 µs`, steady **`max 417–438 µs`**.

*(Note: In the `9dbc2c4` 3-node matrix below, `en-tx1` and `en-tx2` shared `tx1`'s single Silo container (~200 MB/s disk ceiling across 6 primary streams), while `en-tx3` flushed to its dedicated local Silo.)*

| Scenario (`9dbc2c4`, 30s) | Cluster Sustained ops/s | Cluster Sustained MB/s | Peak 5s Sum | `tx3` (Dedicated Silo) Avg / Peak | Errors | S3 Flushed (`with_s3_key`) | Peak EN RSS (`tx1 / tx2 / tx3`) |
|----------|------------------------:|-----------------------:|-------------|-----------------------------------|-------:|---------------------------:|---------------------------------|
| **9-Stream RF=2 @ 1 KiB** (`64 MiB` ext) | `351,523` | `343.28 MB/s` | **`409.1k` (`399.5 MB/s`)** | `165.0k` / **`171.5k`** (`577 µs` avg, `2.1 ms` p99) | **`0`** | `153 / 153` (`100%`) | `2.12 / 2.16 / 2.16 GiB` |
| **9-Stream RF=3 @ 1 KiB** (`64 MiB` ext) | `286,124` | `279.42 MB/s` (`838.3 MB/s` repl.) | **`322.8k` (`315.2 MB/s`)** | `107.9k` / **`115.6k`** (`888 µs` avg, `4.4 ms` p99) | **`0`** | `133 / 133` (`100%`) | `3.21 / 2.88 / 3.01 GiB` |
| **9-Stream RF=2 @ 4 KiB** (`32 MiB` ext) | `89,590`\* | `350.00 MB/s`\* | `491.4 MB/s`\* | `36.1k` / **`51.3k` (`200.5 MB/s`)** (`2.1 ms` avg) | `4` | `172 / 172` (`100%`) | `2.30 / 1.97 / 2.05 GiB` |
| **9-Stream RF=3 @ 4 KiB** (`32 MiB` ext) | `69,067`\* | `269.80 MB/s`\* (`809.4 MB/s` repl.) | `363.8 MB/s`\* | `26.7k` / **`32.5k` (`127.0 MB/s`)** (`3.4 ms` avg) | `15` | `141 / 141` (`100%`) | `2.58 / 1.84 / 1.98 GiB` |

\* 4 KiB sustained rate on `tx1` + `tx2` was bounded by both nodes sharing `tx1`'s single Silo disk (~200 MB/s combined); `tx3` on its dedicated local Silo matched pre-remediation throughput (`200.5 MB/s` RF=2 peak, `171.5k ops/s` 1 KiB peak), and all **`599 / 599` (`100%`)** flushed extents persisted valid `s3_key` entries.

---

## Post-Simplification Profile (`ae64d4b`, Superseded by `b2da499`)

Baseline profiled prior to `CARBON-015`, 12-byte `LogAppendTime` record timestamps (`9399fd6`), and the RocksDB-style v4 SST S3 extent format (`db4533c` / `b2da499`).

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

### 3-Node Multi-Stream S3 Matrix (`concurrent_multi_stream_cluster`, 9 streams `3 + 3 + 3`, `2×16`, 30s)

| Scenario | Commit | Cluster Sustained ops/s | Cluster Sustained MB/s | Peak 5s Sum | Per-Host Avg (`tx1 / tx2 / tx3`) | Per-Host p99 (`tx1 / tx2 / tx3`) | Errors | S3 Flushed (`with_s3_key`) | Peak EN RSS (`tx1 / tx2 / tx3`) |
|----------|--------|------------------------:|-----------------------:|-------------|----------------------------------|----------------------------------|-------:|---------------------------:|---------------------------------|
| **9-Stream RF=1 @ 1 KiB** (`64 MiB` ext) | `a1ad171` | **`512,981`** | **`500.96 MB/s`** | — | `163–269 µs` | `0.5–2.2 ms` | `0` | `233` (`78/76/79`) | — |
| **9-Stream RF=2 @ 1 KiB** (`64 MiB` ext) | `ae64d4b` | **`385,290`** | **`376.26 MB/s`** | **`401.6k` (`392.2 MB/s`)** | `898 / 841 / 562 µs` | `1.8 / 2.9 / 2.1 ms` | **`0`** | `181 / 181` (`100%`) | `2.10 / 2.09 / 2.16 GiB` |
| **9-Stream RF=3 @ 1 KiB** (`64 MiB` ext) | `ae64d4b` | **`296,700`** | **`289.74 MB/s`** (`869.2 MB/s` repl.) | **`335.9k` (`328.0 MB/s`)** | `905 / 1100 / 927 µs` | `3.2 / 4.4 / 4.7 ms` | **`0`** | `140 / 140` (`100%`) | `3.15 / 2.77 / 3.00 GiB` |
| **9-Stream RF=1 @ 4 KiB** (`64 MiB` ext) | `a1ad171` | **`130,050`** | **`508.00 MB/s`** | — | `230–386 µs` | `0.5–2.9 ms` | `0` | `228` (`79/70/79`) | — |
| **9-Stream RF=2 @ 4 KiB** (`32 MiB` ext) | `ae64d4b` | **`121,629`** | **`475.11 MB/s`** | **`145.0k` (`566.4 MB/s`)** | `2.3 / 1.8 / 1.3 ms` | `5.4 / 5.0 / 3.1 ms` | **`0`** | `453 / 453` (`100%`) | `1.15 / 1.09 / 1.16 GiB` |
| **9-Stream RF=3 @ 4 KiB** (`32 MiB` ext) | `ae64d4b` | **`89,771`** | **`350.67 MB/s`** (`1.05 GB/s` repl.) | **`106.6k` (`416.5 MB/s`)** | `3.5 / 2.8 / 3.2 ms` | `47.3 / 10.6 / 9.6 ms` | `18` | `343 / 343` (`100%`) | `1.65 / 1.32 / 1.30 GiB` |

### 3-Node Single-Stream S3 Matrix (`pipeline_append_cluster`, `4×16`, `max_extent=256 MiB`, primary `tx1`)

| Payload | RF | Commit | Replicas | Peak 5s | Active Avg | Avg | p99 | p99.9 | S3 Flushed | Bottleneck / Observation |
|---------|---:|--------|----------|---------|------------|-----|-----|-------|------------|--------------------------|
| **1 KiB** | **1** | `a1ad171` | `tx1` | **`282.6k` (`276.0 MB/s`)** | `180.0k` (`175.8 MB/s`) | **`124 µs`** | **`281 µs`** | **`680 µs`** | `24` (~6 GiB) | Local Silo ~180 MB/s flush ceiling |
| **1 KiB** | **2** | `a1ad171` | `tx1, tx2` | `66.7k` (`65.1 MB/s`) | `65.5k` (`64.0 MB/s`) | `962 µs` | `1.2 ms` | `2.0 ms` | `11` | `0` errors; bounded by `tx1→tx2` RTT (`0.29 ms`) |
| **1 KiB** | **3** | `ae64d4b` | `tx1, tx2, tx3` | **`138.2k` (`135.0 MB/s`)** | **`134.2k` (`131.0 MB/s`)** | **`462 µs`** | **`754 µs`** | **`1.1 ms`** | `16 / 16` (25s) | `0` errors, `11–12 µs` rollover; **>2× faster vs RF=2** via hedged quorum |
| **4 KiB** | **1** | `a1ad171` | `tx1` | **`65.1k` (`254.1 MB/s`)** | `45.8k` (`178.7 MB/s`) | **`224 µs`** | **`457 µs`** | **`1.1 ms`** | `25` (~6.25 GiB) | Local Silo ~180 MB/s flush ceiling |
| **4 KiB** | **2** | `a1ad171` | `tx1, tx2` | `35.4k` (`138.1 MB/s`) | `34.7k` (`135.5 MB/s`) | `1.8 ms` | `2.4 ms` | `6.5 ms` | `19` (~4.75 GiB) | `0` errors; saturated single `tx1→tx2` TCP flow (`1.15 Gbps`) |
| **4 KiB** | **3** | `a1ad171` | `tx1, tx2, tx3` | **`52.2k` (`203.8 MB/s`)** | **`41.4k` (`161.7 MB/s`)** | **`1.2 ms`** | **`5.6 ms`** | **`22.1 ms`** | `23` (~5.75 GiB) | Faster `tx1→tx3` link → hits local Silo ~180 MB/s flush ceiling |

---

## `v0.15.0` Baseline (`b2da499`, Superseded by `a04d27d`)

Profiled at `b2da499` (including `CARBON-015`, 12-byte monotonic `LogAppendTime` record timestamps, and RocksDB-style v4 SST S3 extents; prior to graceful `IsolateNode`, `HealReplica` `0x1D`, and RTO optimizations).

### Micro-Benchmarks (`store_append_single` @ `b2da499`)

| Benchmark | Payload / Case | Latency (Median) | Throughput |
|-----------|----------------|-----------------:|-----------:|
| `store_append_single` (`handle_frame`, RF=1) | **64 B** | **`1.64 µs`** | `37.19 MiB/s` |
| `store_append_single` (`handle_frame`, RF=1) | **256 B** | **`1.68 µs`** | `145.03 MiB/s` |
| `store_append_single` (`handle_frame`, RF=1) | **1 KiB** | **`2.00 µs`** | `487.50 MiB/s` |
| `store_append_single` (`handle_frame`, RF=1) | **4 KiB** | **`3.48 µs`** | `1.10 GiB/s` |

### Loopback End-to-End (`RF=2`, `StorageClass::Memory`, `0` errors / `0` reconnects)

| Benchmark | Payload | Commit | Duration | Active Avg / Steady | Peak | Avg | p99 | p99.9 | Steady Max |
|-----------|---------|--------|----------|---------------------|------|-----|-----|-------|------------|
| `pipeline_append` (`4×16`) | **1 KiB** | `b2da499` | 15s | **`364,408 ops/s`** (`355.9 MB/s` steady) | **`364.9k`** (`356.3 MB/s`) | `177 µs` (`161 µs` steady) | `316 µs` (`256 µs` steady) | `369 µs` | `451 µs – 1.0 ms` |
| `pipeline_append` (`4×16`) | **4 KiB** | `b2da499` | 20s | **`186,566 ops/s`** (`728.8 MB/s` steady) | **`188.5k`** (`736.3 MB/s`) | `325–331 µs` steady | `449–463 µs` steady | `497–518 µs` | `860–978 µs` |
| `concurrent_multi_stream` (`8×4`, `pipe=2`) | **1 KiB** | `b2da499` | 15s | **`186,917 ops/s`** (`182.5 MB/s`) | **`194.4k`** (`189.8 MB/s`) | `340 µs` | `581 µs` | `1.5 ms` | `0.9–3.0 ms` |
| `concurrent_multi_stream` (`32×4`, `pipe=2`) | **1 KiB** | `b2da499` | 15s | **`284,238 ops/s`** (`277.6 MB/s`) | **`296.8k`** (`289.8 MB/s`) | `896 µs` | `2.0 ms` | `3.0 ms` | `4.1–7.6 ms` |

### 3-Node Multi-Stream S3 Matrix (`concurrent_multi_stream_cluster`, 9 streams `3 + 3 + 3`, `2×16`, 30s)

| Scenario | Commit | Cluster Sustained ops/s | Cluster Sustained MB/s | Peak 5s Sum | Per-Host Avg (`tx1 / tx2 / tx3`) | Per-Host p99 (`tx1 / tx2 / tx3`) | Errors | S3 Flushed (`with_s3_key`) | Peak EN RSS (`tx1 / tx2 / tx3`) |
|----------|--------|------------------------:|-----------------------:|-------------|----------------------------------|----------------------------------|-------:|---------------------------:|---------------------------------|
| **9-Stream RF=2 @ 1 KiB** (`64 MiB` ext) | `b2da499` | **`330,143`** | **`322.40 MB/s`** | **`366.6k` (`358.0 MB/s`)** | `619 µs / 1.1 ms / 1.1 ms` | `3.8 / 4.5 / 4.2 ms` | **`0`** | `156 / 156` (`100%`) | `2.09 / 1.90 / 1.91 GiB` |
| **9-Stream RF=3 @ 1 KiB** (`64 MiB` ext) | `b2da499` | **`283,254`** | **`276.62 MB/s`** (`829.8 MB/s` repl.) | **`309.2k` (`301.9 MB/s`)** | `908 µs / 1.2 ms / 958 µs` | `4.1 / 5.5 / 4.5 ms` | **`0`** | `137 / 137` (`100%`) | `2.85 / 2.94 / 2.85 GiB` |
| **9-Stream RF=2 @ 4 KiB** (`32 MiB` ext) | `b2da499` | **`108,631`** | **`424.34 MB/s`** | **`125.5k` (`490.2 MB/s`)** | `1.3 / 2.8 / 2.9 ms` | `6.2 / 8.0 / 7.7 ms` | **`0`** | `402 / 402` (`100%`) | `1.10 / 1.04 / 0.96 GiB` |
| **9-Stream RF=3 @ 4 KiB** (`32 MiB` ext) | `b2da499` | **`93,565`** | **`365.49 MB/s`** (`1.10 GB/s` repl.) | **`104.6k` (`408.8 MB/s`)** | `3.0 / 3.0 / 3.1 ms` | `8.9 / 9.2 / 11.7 ms` | `8` | `353 / 353` (`100%`) | `1.45 / 1.33 / 1.19 GiB` |

### 3-Node Single-Stream S3 Matrix (`pipeline_append_cluster`, `4×16`, `max_extent=256 MiB`, primary `tx1`)

| Payload | RF | Commit | Replicas | Peak 5s | Active Avg | Avg | p99 | p99.9 | S3 Flushed | Bottleneck / Observation |
|---------|---:|--------|----------|---------|------------|-----|-----|-------|------------|--------------------------|
| **1 KiB** | **2** | `b2da499` | `tx1, tx2` | `69.5k` (`67.8 MB/s`) | `67.4k` (`65.8 MB/s`) | `930 µs` | `1.8 ms` | `6.0 ms` | `11 / 11` (`100%`) | `0` errors; bounded by `tx1→tx2` RTT (`0.29 ms`) |
| **1 KiB** | **3** | `b2da499` | `tx1, tx2, tx3` | **`138.2k` (`135.0 MB/s`)** | `124.7k` (`121.8 MB/s`) | `499 µs` | `3.2 ms` (`983 µs` peak) | `6.1 ms` | `18 / 18` (`100%`) | `0` errors; ~2× faster vs RF=2 via hedged quorum |
| **4 KiB** | **3** | `b2da499` | `tx1, tx2, tx3` | **`51.6k` (`201.7 MB/s`)** | `41.6k` (`162.5 MB/s`) | `1.3 ms` | `6.6 ms` | `56.2 ms` | `23 / 23` (`100%`) | Hits local Silo ~180 MB/s flush ceiling |

---

## `v0.15.0+` Baseline (`b4480d8`, Superseded by `v0.17.0` / `f31a094`)

Profiled at `b4480d8` (including `CARBON-015`, 12-byte monotonic `LogAppendTime` record timestamps, RocksDB-style v4 SST S3 extents, graceful `IsolateNode`, proactive Primary `HealReplica` `0x1D`, and failover RTO optimizations; prior to universal 16-byte `RecordBatch` framing, per-stream `TimestampType`, and interleaved 4 KiB `SparseExtentIndex`).

### Micro-Benchmarks (`store_append_single` @ `b4480d8`)

| Benchmark | Payload / Case | Latency (Median) | Throughput |
|-----------|----------------|-----------------:|-----------:|
| `store_append_single` (`handle_frame`, RF=1) | **64 B** | **`1.70 µs`** | `35.84 MiB/s` |
| `store_append_single` (`handle_frame`, RF=1) | **256 B** | **`1.71 µs`** | `142.61 MiB/s` |
| `store_append_single` (`handle_frame`, RF=1) | **1 KiB** | **`2.03 µs`** | `481.98 MiB/s` |
| `store_append_single` (`handle_frame`, RF=1) | **4 KiB** | **`3.60 µs`** | `1.06 GiB/s` |

### Loopback End-to-End (`RF=2`, `StorageClass::Memory`, `0` errors / `0` reconnects)

| Benchmark | Payload | Commit | Duration | Active Avg / Steady | Peak | Avg | p99 | p99.9 | Steady Max |
|-----------|---------|--------|----------|---------------------|------|-----|-----|-------|------------|
| `pipeline_append` (`4×16`) | **1 KiB** | `b4480d8` | 15s | **`347,976 ops/s`** (`339.8 MB/s` steady) | **`354.3k`** (`346.0 MB/s`) | `184 µs` (`166–172 µs` steady) | `312 µs` (`259–262 µs` steady) | `351 µs` | `494–606 µs` |
| `pipeline_append` (`4×16`) | **4 KiB** | `b4480d8` | 20s | **`187,149 ops/s`** (`731.0 MB/s` steady) | **`188.8k`** (`737.6 MB/s`) | `324–331 µs` steady | `441–466 µs` steady | `483–503 µs` | `625 µs – 1.1 ms` |
| `concurrent_multi_stream` (`8×4`, `pipe=2`) | **1 KiB** | `b4480d8` | 15s | **`190,198 ops/s`** (`185.7 MB/s` active) | **`195.6k`** (`191.0 MB/s`) | `334 µs` | `534 µs` | `1.1 ms` | `0.89–2.9 ms` |
| `concurrent_multi_stream` (`32×4`, `pipe=2`) | **1 KiB** | `b4480d8` | 15s | **`279,726 ops/s`** (`273.2 MB/s` active) | **`299.9k`** (`292.9 MB/s`) | `911 µs` | `2.1 ms` | `3.3 ms` | `4.3–7.8 ms` |

### 3-Node Multi-Stream S3 Matrix (`concurrent_multi_stream_cluster`, 9 streams `3 + 3 + 3`, `2×16`, 30s)

| Scenario | Commit | Cluster Sustained ops/s | Cluster Sustained MB/s | Peak 5s Sum | Per-Host Avg (`tx1 / tx2 / tx3`) | Per-Host p99 (`tx1 / tx2 / tx3`) | Errors | S3 Flushed (`with_s3_key`) | Peak EN RSS (`tx1 / tx2 / tx3`) |
|----------|--------|------------------------:|-----------------------:|-------------|----------------------------------|----------------------------------|-------:|---------------------------:|---------------------------------|
| **9-Stream RF=2 @ 1 KiB** (`64 MiB` ext) | `b4480d8` | **`293,252`** | **`286.39 MB/s`** | **`313.3k` (`306.0 MB/s`)** | `1.0 ms / 925 µs / 997 µs` | `2.4 / 3.3 / 3.0 ms` | `6` | `144 / 144` (`100%`) | `1.51 / 3.16 / 1.84 GiB` |
| **9-Stream RF=3 @ 1 KiB** (`64 MiB` ext) | `b4480d8` | **`291,151`** | **`284.33 MB/s`** (`853.0 MB/s` repl.) | **`320.4k` (`312.9 MB/s`)** | `882 µs / 1.2 ms / 929 µs` | `4.5 / 4.6 / 3.1 ms` | **`0`** | `157 / 157` (`100%`) | `3.09 / 3.04 / 3.03 GiB` |
| **9-Stream RF=2 @ 4 KiB** (`32 MiB` ext) | `b4480d8` | **`120,746`** | **`471.67 MB/s`** | **`145.9k` (`569.9 MB/s`)** | `2.3 / 1.7 / 1.3 ms` | `4.5 / 4.4 / 3.0 ms` | **`0`** | `450 / 450` (`100%`) | `1.26 / 1.20 / 1.24 GiB` |
| **9-Stream RF=3 @ 4 KiB** (`32 MiB` ext) | `b4480d8` | **`91,914`** | **`359.04 MB/s`** (`1.08 GB/s` repl.) | **`106.2k` (`415.0 MB/s`)** | `3.2 / 2.9 / 2.9 ms` | `46.4 / 11.3 / 10.1 ms` | `12` | `391 / 391` (`100%`) | `1.59 / 1.10 / 1.48 GiB` |

### 3-Node Single-Stream S3 Matrix (`pipeline_append_cluster`, `4×16`, `max_extent=256 MiB`, primary `tx1`)

| Payload | RF | Commit | Replicas | Peak 5s | Active Avg | Avg | p99 | p99.9 | S3 Flushed | Bottleneck / Observation |
|---------|---:|--------|----------|---------|------------|-----|-----|-------|------------|--------------------------|
| **1 KiB** | **2** | `b4480d8` | `tx1, tx2` | **`70.9k` (`69.2 MB/s`)** | **`69.1k` (`67.5 MB/s`)** | **`907 µs`** | **`1.2 ms`** | **`1.6 ms`** | `10 / 10` (`100%`) | `0` errors; bounded by `tx1→tx2` RTT (`0.29 ms`) |
| **1 KiB** | **3** | `b4480d8` | `tx1, tx2, tx3` | **`140.4k` (`137.1 MB/s`)** | **`133.8k` (`130.6 MB/s`)** | **`462 µs`** | **`753 µs`** | **`1.0 ms`** | `16 / 16` (`100%`) | `0` errors; ~2× faster vs RF=2 via hedged quorum |
| **4 KiB** | **3** | `b4480d8` | `tx1, tx2, tx3` | **`52.7k` (`205.8 MB/s`)** | `39.1k` (`152.6 MB/s`) | **`1.2 ms`** | **`5.4 ms`** | **`12.4 ms`** | `30 / 30` (`100%`) | Hits single-flow `tx1→tx2` & local Silo ~163 MiB/s ceiling |

---

## `v0.17.0`–`v0.20.0` Baselines (Superseded by `v0.23.0` Lock-Free Single-Writer Stream Pipeline)

Archived prior to the `v0.23.0` lock-free single-writer stream refactor (`StreamWriterCell` + `ArcSwap<StreamView>` + lock-free `AckQueue` & `DownstreamPool` + contiguous SIMD CRC32 + allocation-time `can_recycle()` arena reuse).

### Micro-Benchmarks (`store_append_single` @ `9a01e1b`)

| Benchmark | Payload / Case | Latency (Median) | Throughput | Notes vs. `b4480d8` |
|-----------|----------------|-----------------:|-----------:|---------------------|
| `store_append_single` (`handle_frame`, RF=1) | **64 B** | **`1.68 µs`** | `36.31 MiB/s` | -1.2% faster (`1.70 µs`) |
| `store_append_single` (`handle_frame`, RF=1) | **256 B** | **`1.71 µs`** | `142.69 MiB/s` | Parity (`1.71 µs`) |
| `store_append_single` (`handle_frame`, RF=1) | **1 KiB** | **`2.00 µs`** | `489.34 MiB/s` | -1.5% faster (`2.03 µs`) |
| `store_append_single` (`handle_frame`, RF=1) | **4 KiB** | **`3.53 µs`** | `1.08 GiB/s` | -2.0% faster (`3.60 µs`) |

### Loopback End-to-End (`pipeline_append` @ `f31a094`, `RF=2`, `StorageClass::Memory`, `0` errors / `0` reconnects)

| Benchmark | Payload | Commit | Duration | Active Avg / Steady | Peak | Avg | p99 | p99.9 | Steady Max |
|-----------|---------|--------|----------|---------------------|------|-----|-----|-------|------------|
| `pipeline_append` (`4×16`) | **1 KiB** | `f31a094` | 15s | **`370,158 ops/s`** (`361.5 MB/s` steady; `353.5k` 30s re-test) | **`373.5k`** (`364.8 MB/s`) | `156–159 µs` steady | `245–249 µs` steady | `283–288 µs` | `426–473 µs` (`1.4 ms` overall) |
| `pipeline_append` (`4×16`) | **4 KiB** | `f31a094` | 20s | **`184,158 ops/s`** (`719.4 MB/s` steady) | **`185.0k`** (`722.8 MB/s`) | `331–333 µs` steady | `450–461 µs` steady | `496–515 µs` | `847–970 µs` |

### 3-Node Cross-AZ Kafka `RF=3` S3 Matrix (`v0.18.0`, Local Silo S3 per Host vs. Shared Silo on `tx1`, 25s/case)

| Case (`RF=3`, `StorageClass::S3`) | Mode / Topology | Payload / `batch.size` / Codec | Role | Local Silo rec/s (MB/s) | Avg / p50 / p99 | p99.9 | E2E Avg / p50 / p99 | Epochs / S3 Flushed | Shared Silo on `tx1` Comparison |
|---|---|---|---|---:|---|---:|---|---|---|
| **1. Unbatched Produce** | `produce` (`4p`, `pipe=16`) | `1 KiB` / `1 B` / `none` | Produce | **`48,518`** (`47.38 MB/s`) | `1.1 ms` / `1.1 ms` / `2.1 ms` | `5.1 ms` | — | `1` / `10/10` | `40,470` (`39.5 MB/s`), `1.4 ms` avg |
| **2. Batched Produce** | `produce` (`4p`, `pipe=256`) | `1 KiB` / `16 KiB` / `none` | Produce | **`102,460`** (`100.06 MB/s`) | `9.9 ms` / `8.4 ms` / `20.4 ms` | `216.3 ms` | — | `3` / `19/19` | `106,927` (`104.4 MB/s`), `6` epochs |
| **3. Balanced `both` (`none`)** | `both` (`1p + 1c`, `pipe=64`) | `1 KiB` / `16 KiB` / `none` | Produce | **`52,095`** (`50.87 MB/s`) | `1.2 ms` / `1.1 ms` / `1.6 ms` | `4.2 ms` | — | `1` / `10/10` | `84,337` (`82.4 MB/s`), `671 µs` avg, E2E `991 µs` avg |
| | | | Consume | **`52,093`** (`50.87 MB/s`) | `1.0 ms` / `1.0 ms` / `1.4 ms` | `3.8 ms` | `2.1 ms` / `2.1 ms` / `3.0 ms` (`1.30M`) | | |
| **4. High-Load `both` (`none`)** | `both` (`4p + 1c`, `pipe=256`) | `1 KiB` / `16 KiB` / `none` | Produce / Consume | `~65.8k` / `~65.5k` (`64 MB/s` @ 5s) | `14.7 ms` / `6.9 ms` / `218 ms` | `222 ms` | `62.3 ms` / `289 ms` (5s) | `1` / `11/11` | `64.1k` / `36.0k` lagging, `4 → 1` epochs |
| **5. Batched `both` (`lz4`)** | `both` (`4p + 1c`, `pipe=256`) | `1 KiB` / `16 KiB` / `lz4` | Produce | **`767,850`** (`749.85 MB/s`) | `1.0 ms` / `993 µs` / `2.2 ms` | `6.7 ms` | — | `1` / `6/6` | `862,757` (`842.5 MB/s`), `844 µs` avg |
| | | | Consume | **`767,707`** (`749.71 MB/s`) | `2.8 ms` / `2.4 ms` / `6.5 ms` | `9.2 ms` | `7.5 ms` / `5.7 ms` / `21.8 ms` (`19.19M`) | | |
| **6. Batched 4 KiB (`none`)** | `both` (`4p + 1c`, `pipe=256`) | `4 KiB` / `64 KiB` / `none` | Produce | `20,405` (`79.71 MB/s`) | `49.7 ms` / `20.9 ms` / `397.8 ms` | `685.6 ms` | — | `5` / `26/26` | `19,943` (`77.9 MB/s`), E2E avg `6.21 s → 3.56 s` |
| | | | Consume | `11,612` (`45.36 MB/s`) | `11.8 ms` / `10.5 ms` / `32.2 ms` | `47.1 ms` | `3.56 s` / `2.67 s` / `10.69 s` | | |
| **7a. Sequential Scan (`none`)** | `consume` (`1c`, Case 3 data) | `1 KiB` / `16 KiB` / `none` | Consume | **`153,415`** (`149.82 MB/s`) | `6.2 ms` / `6.2 ms` / `7.3 ms` | `33.2 ms` | — *(hot + local S3)* | — | `101,210` (`98.8 MB/s`), `9.5 ms` avg |
| **7b. Sequential Scan (`lz4`)** | `consume` (`1c`, Case 5 data) | `1 KiB` / `16 KiB` / `lz4` | Consume | **`1,059,325`** (`1,034.50 MB/s` uncomp.) | `3.5 ms` / `3.2 ms` / `8.7 ms` | `22.6 ms` | — *(hot + local S3)* | — | `1,083,885` (`1,058.5 MB/s` uncomp.), `3.4 ms` avg |

### 3-Node Multi-Partition Cells Superseded in Section 9 (`v0.20.0`, OceanBase CE `4.3.5.2`, 20s/cell)

| Cell | Produce rec/s (MB/s) | Produce `avg / p50 / p99` | Consume rec/s (`poll avg / p99`) | E2E `avg / p50 / p99` | Errors |
|---|---:|---|---|---|---|
| `RF=2, 10 × 1` | `268,059` (`261.8 MB/s`) | `14.9 / 13.7 / 41.2 ms` | `268,052` (`1.6 / 5.2 ms`) | `28.3 / 15.5 / 365.3 ms` | `0` |
| `RF=3, 1 × 1` | `62,029` (`60.6 MB/s`) | `16.2 / 14.3 / 42.1 ms` | `61,995` (`5.4 / 17.3 ms`) | `27.4 / 23.6 / 81.9 ms` | `0` |
| `RF=3, 1 × 10` | `148,367` (`144.9 MB/s`) | `27.2 / 13.5 / 278.3 ms` | `148,326` (`3.2 / 26.3 ms`) | `97.5 / 18.0 / 893.4 ms` | `75` |

---

## `v0.23.0` Lock-Free Pipeline Pre-Metrics Baseline (Superseded by `develop @ f8b636d`)

Archived prior to RocksDB-style per-core `quanta` histograms (`7417d32` / `db32851`), SWR broker metadata caching, and dedicated `s3-io` runtime (`f8b636d`).

### Micro-Benchmarks (`store_append_single` @ `v0.23.0`, pre-observability histograms)

| Benchmark | Payload / Case | Latency (Median) | Throughput | Notes vs. `v0.17.0` (`9a01e1b`) |
|-----------|----------------|-----------------:|-----------:|---------------------------------|
| `store_append_single` (`handle_frame`, RF=1) | **64 B** | **`955 ns`** | **`63.90 MiB/s`** (`~1.05M ops/s`) | **-43.2% latency / 1.76× faster** (`1.68 µs`) |
| `store_append_single` (`handle_frame`, RF=1) | **256 B** | **`974 ns`** | **`250.74 MiB/s`** (`~1.03M ops/s`) | **-43.0% latency / 1.76× faster** (`1.71 µs`) |
| `store_append_single` (`handle_frame`, RF=1) | **1 KiB** | **`1.41 µs`** | **`693.87 MiB/s`** (`~710k ops/s`) | **-29.6% latency / 1.42× faster** (`2.00 µs`) |
| `store_append_single` (`handle_frame`, RF=1) | **4 KiB** | **`2.27 µs`** | **`1.68 GiB/s`** (`~440k ops/s`) | **-35.6% latency / 1.55× faster** (`3.53 µs`) |

### Loopback End-to-End (`pipeline_append` @ `v0.23.0`, `RF=2`, `StorageClass::Memory`, `0` errors / `0` reconnects)

| Benchmark | Payload | Commit / Version | Duration | Active Avg / Steady | Peak | Avg | p99 | p99.9 | Steady Max |
|-----------|---------|------------------|----------|---------------------|------|-----|-----|-------|------------|
| `pipeline_append` (`4×16`) | **1 KiB** | **`v0.23.0`** | **120s** | **`351k–359.5k ops/s`** (`343–351 MB/s` steady; `41.24M` appends) | **`359.5k`** (`351.1 MB/s`) | **`161–169 µs`** | **`253–262 µs`** | **`291–304 µs`** | **`417–542 µs`** (`0` late-run drop) |
| `pipeline_append` (`4×16`) | **4 KiB** | **`v0.23.0`** | **20s** | **`182,048 ops/s`** (`711.1 MB/s` steady) | **`182.0k`** (`711.1 MB/s`) | **`336 µs`** steady | **`460 µs`** steady | **`505–525 µs`** | **`827–850 µs`** |

---

## Archived before the 2026-12-19 UTC qualification

Snapshot of [profiling.md](profiling-kafka-throughput.md) at `375b3ff`, retained verbatim below. Its dates, environment, measurements and references to the latest version are historical.

# Lake Stream Performance Profile (Latest Results)

This document summarizes the **most recent benchmark results for each scenario** (latest verification on **`v0.23.0` (`develop @ f8b636d`)**: lock-free single-writer stream pipeline via `StreamWriterCell` + `ArcSwap<StreamView>`, lock-free `AckQueue` and `DownstreamPool`, per-core `quanta`-timed RocksDB-style histograms with opt-in `tracing`, SWR broker catalog/`trim_offset` caches, and a dedicated `s3-io` Tokio runtime). For historical optimization progression, earlier baselines (`v0.17.0`–`v0.20.0`, `f31a094`, `b4480d8`, `b2da499`, `ae64d4b`, `fb5e355`), and root-cause analyses, see [docs/testing/profiling-history.md](profiling-history.md).

---

## Disk-sized JournalS3 profiles

Run `python3 scripts/run_cluster_tests.py run --suite profiling --cluster "$inventory" --backend mysql --profile-journal-s3 --dedicated-farm` on disposable Linux hosts with one ExtentNode per dedicated data filesystem. Rebuild the native benchmarks before using `--skip-build`. Without the option the distributed cases retain the original S3 baseline. The in-process and loopback cases do not use the distributed journal.

For each distributed case the runner resets the test rings and measures free bytes on each journal filesystem, rejects the root filesystem, reserves 2 GiB for logs and metadata, then rounds down to MiB. The file is preallocated; the ring has two 4 KiB superblocks. Use an otherwise idle data disk. `results.json` records the configured file sizes, per-node capacity and bytes written. Capacity must match on every node and the cluster must write journal data. The recovery and wraparound tests retain their deliberately small rings.

## 1. Hardware & Network Testbed

| Node | Host Specs | OS / Kernel | Fault Domain | Services |
|------|------------|-------------|--------------|----------|
| **Node 1 (`en-tx1`, `9.134.132.135`)** | Intel Xeon Platinum 8255C @ 2.50 GHz, 16 vCPU, 31 GiB RAM | Linux `6.6.98-40.6.tl4.x86_64` | `az-1` / `pg-1` | StreamManager (`:9800`), ExtentNode (`:9801`), MySQL 8 (`:3306`), PGSTY Silo S3 (`:9000`, custom credentials), GreptimeDB (`:4000`) |
| **Node 2 (`en-tx2`, `9.134.135.80`)** | Intel Xeon Gold 6133, 8 vCPU, 15 GiB RAM | Linux `6.6.98-40.6.tl4.x86_64` | `az-2` / `pg-1` | ExtentNode (`:9801`) *(ephemeral local custom-cred Silo `:9100` during multi-stream S3 matrix, removed on exit)* |
| **Node 3 (`en-tx3`, `21.6.29.178`)** | AMD EPYC 7K62, 8 vCPU, 15 GiB RAM | Linux `6.6.119-49.27.tl4.x86_64` | `az-3` / `pg-1` | ExtentNode (`:9801`) *(ephemeral local custom-cred Silo `:9000` during multi-stream S3 matrix, removed on exit)* |

- **Full-mesh LAN RTT:** `tx1↔tx3 = 0.18 ms`, `tx1↔tx2 = 0.29 ms`, `tx2↔tx3 = 0.32–0.35 ms`.
- **Raw TCP bandwidth (`iperf3`, `tx1 ↔ tx2`):**
  - 1 TCP flow: **`1.15 Gbps` (`143.8 MB/s`)**
  - 4 TCP flows: **`2.05 Gbps` (`256.3 MB/s`)**
  - Bidirectional 4+4 TCP flows: **`1.53 + 2.12 = 3.65 Gbps` (`456 MB/s`)**
- **Local Silo S3 disk ceiling on `tx1` (`/dev/vdb`):** `fio` 1 MiB sequential write `165 MiB/s`, Silo PUT @ 4 concurrent clients `160–163 MiB/s` (4–16 MiB objects).

### Hot-Path Lock-Freedom Invariants
- **Zero global or per-stream `Mutex`/`RwLock` on append, forward, watermark, or read hot paths:**
  - `streams`, `forward_quarantine`, and `sealed_epochs` are lock-free `papaya::HashMap<StreamId, ..., IdentityBuildHasher>` (with Fibonacci multiply `0x9E37_79B9_7F4A_7C15`).
  - Per-stream `StreamWriterCell` (`in_flight: AtomicU64` + `UnsafeCell<StreamWriterState>` gated by `LeaderGuard` / `OwnedLeaderGuard`) owns `!Sync` `ExtentWriter`s, `extent_pool`, and `ProducerStateTable`; all mutators (Primary appends, Secondary `Forward*`, control `StreamOps`, and background/shutdown housekeeping) run through `in_flight` with zero-alloc inline fast paths when `prev == 0`.
  - Unified immutable `ArcSwap<StreamView>` serves all concurrent readers (`Read`, `QueryOffset`, `LookupTimestamp`, `s3_flusher`, metrics) and hot-path metadata checks with `0` atomic RMWs; eviction swaps `StreamView` before pooling and checks `ExtentWriter::can_recycle()` at allocation time.
  - `AckQueue` uses wait-free atomic per-secondary slots + `quorum_offset_atomic` + flat-combining `drainer_in_flight` (`sweep_expired_nonblocking()` returns immediately if a drainer is active), and `DownstreamPool` uses `ArcSwap<HashMap<...>>`.
- `ExtentWriter::append_entry`, `append_entries_batch_prevalidated` (`ArenaWriter::write_stamped_entry` + contiguous SIMD CRC32 + interleaved `SparseExtentIndex` batch commit), `DeferredAppendBatch::publish_deferred` (single contiguous PCLMULQDQ SIMD CRC32 pass), `Stream::next_timestamp_ms`, `lookup_entry_floor`, `lookup_timestamp_in_range`, `AckQueue::enqueue`, `ArenaBudget`, and `DownstreamSender::try_send` (`4,096` frames / `32 MiB` per shard) are lock-free.
- `StreamClient::writer_task` records live coalesced slots into a zero-alloc `u64` bitmask under `inner.pending.lock()` and packs all payload bytes lock-free; `FramedRead` uses `128 KiB` codec buffers to decode 16×4 KiB auto-coalesced batches without `BytesMut::reserve_inner` memmove churn.
- Cold-path quorum seal gating (`PendingSealBarrier`) adds a single predicted-false `pending_seals_count == 0` atomic check on the watermark reader; eager `RegisterExtent` clears `FLAG_INIT_FORWARD` on the initial extent of every epoch; proactive `HealReplica` detection runs strictly off the hot path.

---

## 2. In-Process Micro-Benchmarks & Loopback End-to-End (`tx1`)

### Micro-Benchmarks (`store_append_single` @ `develop @ f8b636d` with `StatsLevel::Standard`, `hasher` @ `fb5e355`)

| Benchmark | Payload / Case | Latency (Median) | Throughput | Notes vs. `v0.17.0` (`9a01e1b`) |
|-----------|----------------|-----------------:|-----------:|---------------------------------|
| `store_append_single` (`handle_frame`, RF=1) | **64 B** | **`1.01 µs`** | **`60.49 MiB/s`** (`~991k ops/s`) | **-39.9% latency** (`1.68 µs`); includes `StatsLevel::Standard` per-core `quanta` histogram (`+~54 ns` vs pre-metrics `955 ns`) |
| `store_append_single` (`handle_frame`, RF=1) | **256 B** | **`1.05 µs`** | **`232.38 MiB/s`** (`~952k ops/s`) | **-38.5% latency** (`1.71 µs`) |
| `store_append_single` (`handle_frame`, RF=1) | **1 KiB** | **`1.50 µs`** | **`651.87 MiB/s`** (`~668k ops/s`) | **-25.1% latency** (`2.00 µs`) |
| `store_append_single` (`handle_frame`, RF=1) | **4 KiB** | **`2.28 µs`** | **`1.68 GiB/s`** (`~439k ops/s`) | **-35.5% latency** (`3.53 µs`, parity with pre-metrics `2.27 µs`) |
| `hasher_lookup` (Identity vs SipHash) | `StreamId` lookup | **`12.8–12.9 ns`** | vs `23.2–23.5 ns` (SipHash) | Unchanged |

### Loopback End-to-End (`RF=2`, `StorageClass::Memory`, `0` errors / `0` reconnects)

| Benchmark | Payload | Commit / Version | Duration | Active Avg / Steady | Peak | Avg | p99 | p99.9 | Steady Max |
|-----------|---------|------------------|----------|---------------------|------|-----|-----|-------|------------|
| `pipeline_append` (`4×16`) | **1 KiB** | **`f8b636d`** | **30s** | **`333k–348k ops/s`** (`325–339 MB/s` steady; `9.79M` appends) | **`347.6k`** (`339.5 MB/s`) | **`168–179 µs`** | **`262–285 µs`** | **`293–317 µs`** | **`473–543 µs`** *(120s `v0.23.0` baseline: `351k–359.5k`)* |
| `pipeline_append` (`4×16`) | **4 KiB** | **`f8b636d`** | **20s** | **`180.7k–182.6k ops/s`** (`706–713 MB/s` steady) | **`182.6k`** (`713.4 MB/s`) | **`335–338 µs`** steady | **`446–458 µs`** steady | **`491–643 µs`** | **`775–974 µs`** |
| `concurrent_multi_stream` (`8×4`, `pipe=2`) | **1 KiB** | `9a01e1b` | 15s | **`188,213 ops/s`** (`183.8 MB/s` active) | **`194.8k`** (`190.2 MB/s`) | `337 µs` | **`556 µs`** | **`1.3 ms`** | `0.96–3.4 ms` |
| `concurrent_multi_stream` (`32×4`, `pipe=2`) | **1 KiB** | `9a01e1b` | 15s | **`287,640 ops/s`** (`280.9 MB/s` active) | **`297.2k`** (`290.3 MB/s`) | **`886 µs`** | **`2.0 ms`** | **`3.0 ms`** | `3.7–7.0 ms` |

- **`v0.23.0` `perf record` (`999 Hz`, 30s) vs. prior baseline:**
  - `extent-node` `parking_lot::RawMutex::lock_slow` and `with_mutable_extent` lock overhead dropped to **`0.00%`** (the remaining `0.65%` `RawMutex::lock_slow` is solely in Tokio worker parking and `StreamClient::inner.pending`).
  - `crc32fast::pclmulqdq::calculate` dropped from `1.45%` to **`1.36%`**.
  - `do_user_addr_fault` dropped from `0.57%` to **`0.46%`** with **zero steady-state faults across `10s..25s`** (only initial warmup + a single standby warm-touch when an old `StreamView` guard overlapped rollover); apples-to-apples 30s `f31a094` re-test on the same host averaged `353.5k ops/s` steady (`p99 259 µs`, `p99.9 315 µs`), matching `v0.23.0` with tighter `p99.9` and zero late-run degradation past 100s (`105s: 356.4k`, `110s: 358.2k`, `115s: 353.0k`).

---

## 3. Real-Network 3-Node Cross-Machine S3 Matrix (`tx1` / `tx2` / `tx3`)

Clean DB + fresh ExtentNodes per cell (`az-1` / `az-2` / `az-3`, `pg-1`, `StorageClass::S3`, v4 SST format, `s3_compression = "none"`, `downstream_conns_per_peer = 4`, `s3_flush_concurrency = 4`, custom-credential local Silo S3 per host with bucket purge between cells and full cleanup on exit).

### Multi-Stream Matrix (`concurrent_multi_stream_cluster`, 9 S3 streams balanced `3 + 3 + 3`, `2 writers/stream × 16 pipeline`, 30s)

| Scenario | Commit | Cluster Sustained ops/s | Cluster Sustained MB/s | Per-Host Avg (`tx1 / tx2 / tx3`) | Per-Host p99 (`tx1 / tx2 / tx3`) | Errors | S3 Flushed (`with_s3_key`) |
|----------|--------|------------------------:|-----------------------:|----------------------------------|----------------------------------|-------:|---------------------------:|
| **9-Stream RF=1 @ 1 KiB** (`64 MiB` ext) | `a1ad171` | **`512,981`** | **`500.96 MB/s`** | `163–269 µs` | `0.5–2.2 ms` | `0` | `233` (`78/76/79`) |
| **9-Stream RF=2 @ 1 KiB** (`64 MiB` ext) | **`9a01e1b`** | **`385,746`** | **`376.71 MB/s`** | **`494 / 826 / 942 µs`** | **`0.82 / 1.7 / 1.7 ms`** | **`0`** | `182` (`100%`) |
| **9-Stream RF=3 @ 1 KiB** (`64 MiB` ext) | **`9a01e1b`** | **`285,148`** | **`278.46 MB/s`** (`835.4 MB/s` repl.) | `921 µs / 1.1 ms / 1.0 ms` | **`3.4 / 3.5 / 2.4 ms`** | `5` | `151` (`100%`) |
| **9-Stream RF=1 @ 4 KiB** (`64 MiB` ext) | `a1ad171` | **`130,050`** | **`508.00 MB/s`** | `230–386 µs` | `0.5–2.9 ms` | `0` | `228` (`79/70/79`) |
| **9-Stream RF=2 @ 4 KiB** (`32 MiB` ext) | **`9a01e1b`** | **`120,297`** | **`469.91 MB/s`** | `1.5 / 1.9 / 2.6 ms` | `6.2 / 5.6 / 6.6 ms` | `4` | `451` (`100%`) |
| **9-Stream RF=3 @ 4 KiB** (`32 MiB` ext) | **`9a01e1b`** | **`106,940`** | **`417.74 MB/s`** (`1.25 GB/s` repl.) | **`2.6 / 2.7 / 2.6 ms`** | **`8.1 / 9.9 / 8.1 ms`** | `3` | `437` (`100%`) |

- **`v0.17.0` (`9a01e1b` / `f31a094`) observations:** Steady-state local `seal_and_create` rollover remained **`2–15 µs`**; **`1,221`** sealed v4 SST extents across the 4 RF∈{2,3} multi-stream cells flushed cleanly to Silo with canonical `s3_key` persisted in MySQL. `9-Stream RF=2 @ 1 KiB` improved **`+31.5%`** (`385.7k` / `376.7 MB/s` vs `293.3k` at `b4480d8`) with **`~2×` lower p99** (`0.82 / 1.7 / 1.7 ms`), `9-Stream RF=3 @ 4 KiB` improved **`+16.3%`** (`106.9k` / `417.7 MB/s`, `1.25 GB/s` replicated, `5.7×` lower `tx1` p99 at `8.1 ms`), and loopback `pipeline_append 1 KiB` improved **`+2.3%`** over `b4480d8` (`370.2k` steady, `373.5k` peak, `1.4 ms` max) with `99.7%` parity on `4 KiB` (`184.2k` steady).

### Single-Stream Matrix (`pipeline_append_cluster`, `4 senders × 16 pipeline`, `max_extent=256 MiB`, primary `tx1`)

| Payload | RF | Commit | Replicas | Peak 5s | Active Avg | Avg | p99 | p99.9 | S3 Flushed | Bottleneck / Observation |
|---------|---:|--------|----------|---------|------------|-----|-----|-------|------------|--------------------------|
| **1 KiB** | **1** | `a1ad171` | `tx1` | **`282.6k` (`276.0 MB/s`)** | `180.0k` (`175.8 MB/s`) | **`124 µs`** | **`281 µs`** | **`680 µs`** | `24` (~6 GiB) | Local Silo ~180 MB/s flush ceiling |
| **1 KiB** | **2** | **`b4480d8`** | `tx1, tx2` | **`70.9k` (`69.2 MB/s`)** | **`69.1k` (`67.5 MB/s`)** | **`907 µs`** | **`1.2 ms`** | **`1.6 ms`** | `10 / 10` (`100%`) | `0` errors (`+2.5%` vs `b2da499`, p99 `-33%`, p99.9 `-73%`); bounded by `tx1→tx2` RTT (`0.29 ms`) |
| **1 KiB** | **3** | **`b4480d8`** | `tx1, tx2, tx3` | **`140.4k` (`137.1 MB/s`)** | **`133.8k` (`130.6 MB/s`)** | **`462 µs`** | **`753 µs`** | **`1.0 ms`** | `16 / 16` (`100%`) | `0` errors (`+7.3%` vs `b2da499`, p99 `4.2×` lower); **~2× faster vs RF=2** via hedged quorum |
| **4 KiB** | **1** | `a1ad171` | `tx1` | **`65.1k` (`254.1 MB/s`)** | `45.8k` (`178.7 MB/s`) | **`224 µs`** | **`457 µs`** | **`1.1 ms`** | `25` (~6.25 GiB) | Local Silo ~180 MB/s flush ceiling |
| **4 KiB** | **2** | `a1ad171` | `tx1, tx2` | `35.4k` (`138.1 MB/s`) | `34.7k` (`135.5 MB/s`) | `1.8 ms` | `2.4 ms` | `6.5 ms` | `19` (~4.75 GiB) | `0` errors; saturated single `tx1→tx2` TCP flow (`1.15 Gbps`) |
| **4 KiB** | **3** | **`b4480d8`** | `tx1, tx2, tx3` | **`52.7k` (`205.8 MB/s`)** | `39.1k` (`152.6 MB/s`) | **`1.2 ms`** | **`5.4 ms`** | **`12.4 ms`** | `30 / 30` (`100%`) | Peak exceeds single-flow `tx1→tx2` rate (143.8 MB/s) & local Silo ~163 MiB/s ceiling; `p99.9` down `4.5×` vs `b2da499` |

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

1. **SLA Failover Suite (`v0.23.0` / `f8b636d`, `RF={2, 3}`, v4 SST + `lz4`):** See [docs/testing/sla.md](sla.md) (**12 / 12 PASS**, **`27–46 ms`** active Primary failover, **`36–56 ms`** `RF=2` Secondary crash/restart/SIGTERM failover via Primary-driven `HealReplica` `0x1D`, **`0 ms`** `RF=3` Secondary outage pause, **`0` client write errors** across every active scenario, **`0` missing ACKed records (`RPO = 0`)** across `205,816` ACKed records, `73 / 73` v4 SST extents flushed to Silo).
2. **Full ChaosBlade Fault-Injection Suite (`v0.23.0` / `f8b636d`):** See [docs/testing/chaos-testing.md](chaos-testing.md) (**20 / 20 PASS** across `D1`–`D5`, `P1`–`P3`, `F1`–`F3`, `C1`–`C3`, `K1`–`K3`, `S1`, `M1`, `R1` — **`21,625,205 / 21,625,205`** ACKed records + **`2,248,957`** live hot+cold read records verified with `0` missing, `0` corrupt, `0` gaps, `1,732 / 1,732` flushed).

---

## 6. Kafka Single-Partition Produce / Consume Benchmark (`kafka_cluster`, `confluent-kafka`, `tx1` Loopback)

Executed with `benches/kafka_cluster.rs` using **`confluent-kafka` `1.1.0`** (`AdminClient`, `KafkaProducer<Vec<u8>, Vec<u8>>` with `ByteArraySerializer`, `KafkaConsumer<Bytes, Bytes>` with zero-copy `BytesDeserializer`) on **`v0.18.0`** against a local `lake-broker` + `StreamManager` + 2 `ExtentNode` cluster (`RF=2`, `StorageClass::Memory`, `1 KiB` record value, `acks=all`, `enable.idempotence=false`, `linger.ms=0`, `max.in.flight.requests.per.connection=16`, `fetch.max.bytes=1 MiB`, `fetch.min.bytes=1`, `fetch.max.wait.ms=50`, `max.poll.records=4096`, 15s per case). Producers drive async pipelined `send_with_callback` bounded by `BENCH_PIPELINE`; live-tailing consumers measure monotonic end-to-end (`produce → consume`) latency via an embedded 16-byte payload header (`LSKB` + `run_id` + `sent_ns`).

### Single-Partition Loopback Matrix (`RF=2`, `StorageClass::Memory`, `1 KiB` payload, 15s, `0` errors / `0` reconnects)

| Case (`kafka_cluster`) | Mode / Topology | `batch.size` / Codec | Role | Sustained rec/s | Sustained MB/s | ops/s (`poll/s`) | Avg | p50 | p99 | p99.9 | E2E Avg / p50 / p99 |
|------------------------|-----------------|----------------------|------|----------------:|---------------:|-----------------:|----:|----:|----:|------:|---------------------|
| **Unbatched Produce-Only** | `produce` (`4p`, `pipe=16`) | `1 B` / `none` | Produce | **`53,007`** | **`51.76 MB/s`** | `53,007` | `953 µs` | `904 µs` | **`2.0 ms`** | **`4.2 ms`** | — |
| **Batched Produce-Only** | `produce` (`4p`, `pipe=256`) | `16 KiB` / `none` | Produce | **`485,166`** *(steady `531k`)* | **`473.79 MB/s`** *(steady `519 MB/s`)* | `485,166` | `1.6 ms` | `1.4 ms` | **`4.0 ms`** | **`5.0 ms`** | — |
| **Batched Uncompressed (`both`)** | `both` (`2p + 1c`, `pipe=256`) | `16 KiB` / `none` | Produce | **`303,550`** *(steady `310k`)* | **`296.44 MB/s`** *(steady `303 MB/s`)* | `303,550` | `1.2 ms` | `1.2 ms` | **`2.2 ms`** | **`3.3 ms`** | — |
| | | | Consume | **`303,550`** | **`296.44 MB/s`** | `1,023` | `960 µs` | `916 µs` | **`2.2 ms`** | **`10.4 ms`** | **`2.4 ms` / `2.1 ms` / `11.1 ms`** (`4.55M` samples) |
| **Batched `lz4` (`both`)** | `both` (`4p + 1c`, `pipe=256`) | `16 KiB` / `lz4` | Produce | **`925,616`** *(peak `947k`)* | **`903.92 MB/s`** *(peak `925 MB/s`)* | `925,616` | **`627 µs`** | **`593 µs`** | **`1.2 ms`** | **`5.0 ms`** | — |
| | | | Consume | **`922,416`** *(peak `955k`)* | **`900.80 MB/s`** *(peak `933 MB/s`)* | `256` | `3.5 ms` | `3.6 ms` | **`7.2 ms`** | **`10.0 ms`** | **`27.3 ms` / `23.7 ms` / `79.7 ms`** (`13.84M` samples) |
| **Sequential Scan (`none`)** | `consume` (`1c`) | `16 KiB` / `none` | Consume | **`363,911`** | **`355.38 MB/s`** | `366` | `2.0 ms` | `1.9 ms` | **`8.5 ms`** | **`8.9 ms`** | — |
| **Sequential Scan (`lz4`)** | `consume` (`1c`) | `16 KiB` / `lz4` | Consume | **`1,180,886`** | **`1,153.21 MB/s`** *(uncomp.)* | `293` | `2.7 ms` | `2.5 ms` | **`6.7 ms`** | **`11.9 ms`** | — |

- **Key observations (`confluent-kafka` via `lake-broker`):**
  - All 6 scenarios completed with **`0` client errors and `0` reconnects**; `confluent-kafka`'s built-in retry handling transparently absorbed extent-rollover `NOT_LEADER_OR_FOLLOWER` transitions.
  - With default `16 KiB` Kafka producer batching (`linger.ms=0`), single-partition `KafkaProducer` throughput reaches **`485k rec/s` (`474 MB/s`, steady `531k`)** uncompressed and **`926k rec/s` (`904 MB/s`, `627 µs` avg / `1.2 ms` p99)** with `lz4` zero-decompression broker pass-through while a live `KafkaConsumer` keeps up at **`922k rec/s` (`901 MB/s`)** across `13.84M` records.
  - Under balanced uncompressed live produce + consume (`2p + 1c`, `304k rec/s` / `296 MB/s`), `produce → consume` E2E latency holds at **`2.4 ms` avg / `2.1 ms` p50 / `11.1 ms` p99** across `4.55M` records.
  - Sequential catch-up `KafkaConsumer::poll` (`1` consumer, `BytesDeserializer`, `1 MiB` fetch cap) sustains **`364k rec/s` (`355 MB/s`)** uncompressed and **`1.18M rec/s` (`1.15 GB/s` uncompressed)** with `lz4` decompression.
- **Reproduce:**
  ```sh
  # Default concurrent single-partition produce + live consume + E2E latency (confluent-kafka)
  KAFKA_BOOTSTRAP_SERVERS=tx.dev:9092 BENCH_MODE=both BENCH_BATCH_BYTES=16384 \
    BENCH_COMPRESSION=lz4 BENCH_PAYLOAD_BYTES=1024 BENCH_DURATION_SECS=60 \
    cargo bench --bench kafka_cluster
  ```

---

## 7. 3-Node Cross-AZ Kafka Cluster (`kafka_cluster`, `RF=3`, `StorageClass::S3`)

Executed with `benches/kafka_cluster.rs` (`confluent-kafka` `1.1.0`, `acks=all`, `enable.idempotence=false`, `linger.ms=0`, `max.in.flight.requests.per.connection=16`, `fetch.max.bytes=1 MiB`, `fetch.min.bytes=1`, `fetch.max.wait.ms=50`, `max.poll.records=4096`) against a **3-node cross-AZ cluster** serving a **1-partition, 3-replica (`RF=3`, `StorageClass::S3`, v4 SST + `s3_compression = "lz4"`)** topic for `25s` per case (`0` client errors and `0` client reconnects across every case):

- **`tx1.dev` (`9.134.132.135`, `az-1`):** MySQL 8 (`:3306`), `StreamManager` (`:9800`), `en-tx1` (`:9801`), `lake-broker` id=1 (`:9092`), local Silo S3 (`127.0.0.1:9000`, custom credentials)
- **`tx2.dev` (`9.134.135.80`, `az-2`):** `en-tx2` (`:9801`), `lake-broker` id=2 (`:9092`), local Silo S3 (`127.0.0.1:9100`, custom credentials)
- **`tx3.dev` (`21.6.29.178`, `az-3`):** `en-tx3` (`:9801`), `lake-broker` id=3 (`:9092`), local Silo S3 (`127.0.0.1:9000`, custom credentials)
- **Bootstrap:** `9.134.132.135:9092,9.134.135.80:9092,21.6.29.178:9092` (benchmark client on `tx1.dev`)

### Single-Partition `RF=3` S3 Matrix (`v0.23.0`, MySQL 8 + Local Silo S3 per Host, 25s/case, `0` Errors / `0` Reconnects)

| Case (`RF=3`, `StorageClass::S3`) | Mode / Topology | Payload / `batch.size` / Codec | Role | Local Silo rec/s (MB/s) | Avg / p50 / p99 | p99.9 / Max | E2E Avg / p50 / p99 | vs. `v0.18.0` Baseline |
|---|---|---|---|---:|---|---|---|---|
| **1. Unbatched Produce** | `produce` (`4p`, `pipe=16`) | `1 KiB` / `1 B` / `none` | Produce | **`34,913`** (`34.10 MB/s`) | `1.7 ms` / `1.6 ms` / `3.0 ms` | **`4.3 ms`** / `93.4 ms` | — | Lower p99.9 (`5.1 → 4.3 ms`); broker-to-primary hop variance* |
| **2. Batched Produce** | `produce` (`4p`, `pipe=256`) | `1 KiB` / `16 KiB` / `none` | Produce | **`106,152`** (`103.66 MB/s`) | **`9.5 ms` / `7.2 ms`** / `78.7 ms` | `227.5 ms` / `289.8 ms` | — | **`+3.6%`** vs. `102.5k` (`v0.18.0`) / `+7.3%` vs. `99.0k` (OB) |
| **3. Balanced `both` (`none`)** | `both` (`1p + 1c`, `pipe=64`) | `1 KiB` / `16 KiB` / `none` | Produce | **`36,576`** (`35.72 MB/s`) | `1.7 ms` / `1.6 ms` / `2.4 ms` | `3.5 ms` / `8.9 ms` | — | `+8.1%` vs. Section 8 (`33.8k`); extra broker hop* |
| | | | Consume | **`36,574`** (`35.72 MB/s`) | `1.4 ms` / `1.4 ms` / `2.3 ms` | `3.8 ms` / `12.1 ms` | **`2.9 ms` / `2.8 ms` / `4.2 ms`** (`914k`) | |
| **4. High-Load `both` (`none`)** | `both` (`4p + 1c`, `pipe=256`) | `1 KiB` / `16 KiB` / `none` | Produce | **`62,332`** (`60.87 MB/s`) | `15.9 ms` / `7.6 ms` / `217.9 ms` | `260.2 ms` / `270.6 ms` | — | **E2E avg `-44%`** (`62.3 → 35.1 ms`), p99 `-16%` (`289 → 242 ms`) |
| | | | Consume | **`61,872`** (`60.42 MB/s`) | **`5.2 ms` / `5.4 ms`** / `17.1 ms` | `47.3 ms` / `48.4 ms` | **`35.1 ms` / `17.0 ms` / `242.3 ms`** (`1.55M`) | |
| **5. Batched `both` (`lz4`)** | `both` (`4p + 1c`, `pipe=256`) | `1 KiB` / `16 KiB` / `lz4` | Produce | **`695,510`** (`679.21 MB/s`) | `1.2 ms` / `1.1 ms` / `2.6 ms` | `7.3 ms` / `46.0 ms` | — | E2E p99 **2.5× lower** vs. OB (`72.9 → 28.9 ms`) |
| | | | Consume | **`695,130`** (`678.84 MB/s`) | `4.1 ms` / `4.1 ms` / `9.5 ms` | `12.2 ms` / `41.8 ms` | **`13.7 ms` / `13.0 ms` / `28.9 ms`** (`17.38M`) | |
| **6. Batched 4 KiB (`none`)** | `both` (`4p + 1c`, `pipe=256`) | `4 KiB` / `64 KiB` / `none` | Produce | **`16,891`** (`65.98 MB/s`) | `60.3 ms` / `19.1 ms` / `432.9 ms` | `699.9 ms` / `726.0 ms` | — | **Consume `+44%`** (`11.6k → 16.7k`, zero lag!), **E2E avg `7.5×` lower** (`3.56 s → 472 ms`), **p99 `8.8×` lower** (`10.69 s → 1.22 s`) |
| | | | Consume | **`16,683`** (`65.17 MB/s`) | **`8.6 ms` / `6.5 ms`** / `35.6 ms` | `51.0 ms` / `51.1 ms` | **`472.1 ms` / `430.3 ms` / `1.22 s`** (`417k`) | |
| **7a. Sequential Scan (`none`)** | `consume` (`1c`, Case 3 data) | `1 KiB` / `16 KiB` / `none` | Consume | **`117,164`** (`114.42 MB/s`) | `8.5 ms` / `8.0 ms` / `13.2 ms` | `26.2 ms` / `39.1 ms` | — *(hot + local S3)* | `2.93M` recs (`0` errors) |
| **7b. Sequential Scan (`lz4`)** | `consume` (`1c`, Case 5 data) | `1 KiB` / `16 KiB` / `lz4` | Consume | **`1,016,632`** (`992.80 MB/s` uncomp., peak **`1.03M`**) | `3.7 ms` / `3.0 ms` / `13.8 ms` | `17.3 ms` / `35.2 ms` | — *(hot + local S3)* | `25.42M` recs (`0` errors) |

*\*Case 3 throughput (`52.1k` vs `84.3k rec/s`) varies with broker-to-primary locality: when the Kafka client routes to a stateless `lake-broker` co-located with the partition's Primary `ExtentNode` (or on `tx1` with `0.18 ms` RTT to `en-tx3`), round-trip latency drops to `671 µs` Produce / `991 µs` E2E (`1.5 ms` p99); routing across an intermediate broker adds one LAN RTT hop (`~0.3 ms`), yielding `1.2 ms` Produce / `2.1 ms` E2E (`3.0 ms` p99).*

### Bottleneck Analysis (3-Node Cross-AZ `RF=3` S3)

1. **Impact of removing cross-node S3 traffic (Local Silo S3 per host):**
   - Moving each `ExtentNode`'s S3 target from the shared Silo on `tx1` to a local Silo S3 container eliminated cross-host S3 PUT traffic competing on the `tx1 ↔ tx2/tx3` NICs. This lifted unbatched RF=3 produce **`+19.9%`** (`40.5k → 48.5k rec/s`, avg `1.4 ms → 1.1 ms`), boosted sequential uncompressed reads **`+51.6%`** (`98.8 MB/s → 149.8 MB/s`, saturating the `1.15 Gbps` / `143.8 MB/s` single-flow LAN TCP ceiling while cutting p99 poll latency `-58%` to `7.3 ms`), eliminated epoch churn on high-load `1 KiB` `both` (`4 → 1` epoch), and nearly halved `lz4` E2E latency (`12.9 ms → 7.5 ms` avg).
2. **Why high-load uncompressed RF=3 writes (Cases 2 & 6) still cap around `~100 MB/s` with `~216 ms` p99.9 spikes:**
   - Even with zero cross-node S3 traffic, an uncompressed single-partition RF=3 write traverses **three network hops**: `client (tx1) → stateless lake-broker → Primary ExtentNode → 2 Secondary ExtentNodes`.
   - Under `RF=3` hedged quorum, the Primary ACKs as soon as the faster secondary (`tx1 ↔ tx3`, `0.18 ms` RTT) responds, allowing ingress to outpace the slower `tx1 ↔ tx2` single-flow TCP ceiling (`1.15 Gbps` / `143.8 MB/s`). Once the slower secondary's `32 MiB` bounded `DownstreamSender` buffer fills (`extent_node::stream: downstream channel full`), the Primary drops forward frames to that secondary, triggering quarantine and a proactive `HealReplica` epoch seal (`3–5` epochs in 25s, producing the `~216 ms` tail spikes). Throughout every live epoch seal, `confluent-kafka` transparently retried with **`0` client errors, `0` reconnects, and `100%` (`82/82`) S3 extent flush completion**.
3. **Why `lz4` compression (Cases 5 & 7b) completely removes the wire bottleneck:**
   - Because `lake-broker` validates `RecordBatch` v2 CRC32C headers and stores compressed batches verbatim **without decompressing**, cross-AZ wire bandwidth drops by an order of magnitude. Single-partition RF=3 live produce + consume scales to **`768k–863k rec/s` (`750–843 MB/s` uncompressed)** at **`~0.84–1.0 ms` avg Produce latency** (`1` single epoch, `0` HealReplica bumps), and sequential catch-up reads sustain **`1.06–1.08M rec/s` (`1.03–1.06 GB/s` uncompressed)** across hot cache and S3 v4 SST extents.
4. **Stateless broker hop locality:**
   - Because any stateless `lake-broker` can serve any partition, routing a client to a broker co-located with the partition's Primary `ExtentNode` (or using rack-aware / primary-local routing) avoids an extra cross-AZ hop between `lake-broker` and Primary `ExtentNode` — cutting balanced uncompressed `both` E2E latency in half (`2.1 ms → 991 µs` avg, `3.0 ms → 1.5 ms` p99).

---

## 8. 3-Node Cross-AZ Kafka Cluster on OceanBase CE (`v0.20.0`, `RF=3`, `StorageClass::S3`)

Executed with `benches/kafka_cluster.rs` (`confluent-kafka` `1.1.0`, `acks=all`, `enable.idempotence=false`, `linger.ms=0`, `max.in.flight.requests.per.connection=16`, `fetch.max.bytes=1 MiB`, `fetch.min.bytes=1`, `fetch.max.wait.ms=50`, `max.poll.records=4096`) against a **3-node cross-AZ cluster** backed by **OceanBase CE `4.3.5.2`** (`MODE=slim`, stock `open_cursors = 50`, `default_auto_increment_mode = 'order'`) and **per-host local Silo S3** (`StorageClass::S3`, v4 SST + `s3_compression = "lz4"`, `BENCH_RECREATE_TOPIC=1` cycling `DeleteTopics` + `CreateTopics` and purging local Silo buckets between cases, `25s` per case, **zero StreamManager restarts**):

- **`tx.dev` (`9.134.132.135`, `az-1`):** OceanBase CE `4.3.5.2` (`:2881`), `StreamManager` (`:9800`), `en-tx1` (`:9801`), `lake-broker` id=1 (`:9092`), local Silo S3 (`127.0.0.1:9000`, non-default credentials)
- **`tx2.dev` (`9.134.135.80`, `az-2`):** `en-tx2` (`:9801`), `lake-broker` id=2 (`:9092`), local Silo S3 (`127.0.0.1:9100`, non-default credentials)
- **`tx3.dev` (`21.6.29.178`, `az-3`):** `en-tx3` (`:9801`), `lake-broker` id=3 (`:9092`), local Silo S3 (`127.0.0.1:9000`, non-default credentials)
- **Bootstrap:** `9.134.132.135:9092,9.134.135.80:9092,21.6.29.178:9092` (benchmark client on `tx.dev`)
- **Fixes verified in this run:** `sqlx` `statement_cache_capacity(32)` + `.persistent(false)` on dynamic `QueryBuilder` SQL (`StreamManager` & `lake-broker`), idle EOF detection (`framed.next()`) + `100 ms` exponential reconnect backoff on `ExtentNode -> StreamManager` update sessions, `Display` error-source propagation, and 1/s per-stream rate-limiting for `downstream channel full` logs.

### Single-Partition `RF=3` S3 Matrix (OceanBase CE `4.3.5.2`, Local Silo S3 per Host, 25s/case, `0` Errors / `0` Reconnects)

| Case (`RF=3`, `StorageClass::S3`) | Mode / Topology | Payload / `batch.size` / Codec | Primary | Role | Sustained rec/s (MB/s) | Avg / p50 / p99 | p99.9 / Max | E2E Avg / p50 / p99 | Epochs / S3 Flushed |
|---|---|---|---|---|---:|---|---|---|---|
| **1. Unbatched Produce** | `produce` (`4p`, `pipe=16`) | `1 KiB` / `1 B` / `none` | `en-tx3` | Produce | **`39,611`** (`38.68 MB/s`) | **`1.4 ms` / `1.3 ms` / `2.9 ms`** | `5.5 ms` / `146.6 ms` | — | `1` / `8/8` (`100%`) |
| **2. Batched Produce** | `produce` (`4p`, `pipe=256`) | `1 KiB` / `16 KiB` / `none` | `en-tx3` | Produce | **`98,960`** (`96.64 MB/s`) | `10.1 ms` / `6.5 ms` / `209.4 ms` | `241.7 ms` / `302.6 ms` | — | `4` / `25/25` (`100%`) |
| **3. Balanced `both` (`none`)** | `both` (`1p + 1c`, `pipe=64`) | `1 KiB` / `16 KiB` / `none` | `en-tx2` | Produce | **`33,829`** (`33.04 MB/s`) | **`1.8 ms` / `1.8 ms` / `2.4 ms`** | `4.9 ms` / `11.0 ms` | — | `1` / `7/7` (`100%`) |
| | | | | Consume | **`33,829`** (`33.04 MB/s`) | **`1.4 ms` / `1.2 ms` / `2.5 ms`** | `5.3 ms` / `19.8 ms` | **`2.7 ms` / `2.7 ms` / `3.8 ms`** (`846k`) | |
| **7a. Sequential Scan (`none`)** | `consume` (`1c`, Case 3 data) | `1 KiB` / `16 KiB` / `none` | `en-tx2` | Consume | **`131,804`** (`128.71 MB/s`) | **`7.5 ms` / `7.5 ms` / `8.8 ms`** | `14.3 ms` / `36.9 ms` | — *(hot + local S3)* | `1` (`3.30M` recs) |
| **4. High-Load `both` (`none`)** | `both` (`4p + 1c`, `pipe=256`) | `1 KiB` / `16 KiB` / `none` | `en-tx3` | Produce | **`62,220`** (`60.76 MB/s`) | `15.9 ms` / `7.4 ms` / `218.9 ms` | `260.1 ms` / `286.0 ms` | — | **`1`** / `10/10` (`100%`) |
| | | | | Consume | **`62,156`** (`60.70 MB/s`) | `6.9 ms` / `6.8 ms` / `16.8 ms` | `49.9 ms` / `51.0 ms` | `79.9 ms` / `21.4 ms` / `379.1 ms` (`1.55M`) | |
| **5. Batched `both` (`lz4`)** | `both` (`4p + 1c`, `pipe=256`) | `1 KiB` / `16 KiB` / `lz4` | `en-tx3` | Produce | **`763,004`** (`745.12 MB/s`) | **`958 µs` / `888 µs` / `1.9 ms`** | `12.5 ms` / `44.9 ms` | — | `1` / `5/5` (`100%`) |
| | | | | Consume | **`762,620`** (`744.75 MB/s`) | **`4.1 ms` / `4.1 ms` / `8.5 ms`** | `11.4 ms` / `24.2 ms` | **`21.7 ms` / `18.8 ms` / `72.9 ms`** (`19.07M`, max `92.4 ms`) | |
| **7b. Sequential Scan (`lz4`)** | `consume` (`1c`, Case 5 data) | `1 KiB` / `16 KiB` / `lz4` | `en-tx3` | Consume | **`1,026,530`** (`1,002.47 MB/s` uncomp.) | **`3.6 ms` / `3.2 ms` / `9.3 ms`** | `11.5 ms` / `30.3 ms` | — *(hot + local S3)* | `1` (`25.66M` recs) |
| **6. Batched 4 KiB (`none`)** | `both` (`4p + 1c`, `pipe=256`) | `4 KiB` / `64 KiB` / `none` | `en-tx3` | Produce | **`19,423`** (`75.87 MB/s`, last 5s `84.1 MB/s`) | `52.2 ms` / `31.8 ms` / `287.7 ms` | `461.3 ms` / `686.1 ms` | — | `4` / `25/25` (`100%`) |
| | | | | Consume | `9,910` (`38.71 MB/s`) | `19.4 ms` / `17.4 ms` / `46.4 ms` | `51.8 ms` / `51.8 ms` | `6.18 s` / `5.99 s` / `12.16 s` (`248k`) | |

- **Cluster health:** **`0`** warnings/errors in `StreamManager` (`sm.log` = `0` lines across all 8 cases), **`0`** client delivery errors and **`0`** reconnects across **`54.1M+`** records, **`80 / 80` (`100%`)** sealed v4 SST extents flushed to local Silo S3 with canonical `s3_key`s, and `17–36` total lines across all three `en.log` files (down from `16 MB` / `85,958` lines before rate-limiting).

### Bottleneck Analysis (OceanBase CE `4.3.5.2` 3-Node `RF=3` S3)

1. **Metadata tier (`OceanBase CE 4.3.5.2`) is NOT a bottleneck once `statement_cache_capacity` fits `open_cursors`:**
   - Before capping `sqlx-mysql`'s per-connection prepared-statement LRU (`100` default vs. OceanBase's `open_cursors = 50` per session), `StreamManager` (`133` SQL call sites + dynamic `QueryBuilder` arities) permanently wedged pooled connections with `ERROR 5930 (HY000): maximum open cursors exceeded` during epoch-seal bursts (`14,581` SM errors, `CreateTopics`/`DeleteTopics` failures, and a `68,392`-error stall on Case 6).
   - With `statement_cache_capacity(32)` and `.persistent(false)` on dynamic `QueryBuilder` SQL, OceanBase matches Section 7's MySQL 8 baseline across every cell (`763k` vs. `768k rec/s` on `lz4` `both`, `1.03M` vs. `1.06M rec/s` on `lz4` scan, `99.0k` vs. `102.5k rec/s` on batched produce) with **`0`** SM errors and **`0`** restarts — confirming that metadata I/O is completely off the Kafka hot path.
2. **Primary throughput ceiling — single-flow cross-AZ TCP link & asymmetric `RF=3` fan-out (Cases 2, 4, 6):**
   - Each partition's Primary (`en-tx3` in Cases 2, 4, 6) pins its replication stream per peer to 1 of `downstream_conns_per_peer = 4` TCP sockets (`stream_id % 4`) to preserve FIFO order. On this testbed, a single cross-AZ TCP flow tops out at **`~1.15 Gbps` (`143.8 MB/s`)**, and `tx3 ↔ tx1` (`0.18 ms` RTT) is nearly 2× faster than `tx3 ↔ tx2` (`0.32–0.35 ms` RTT).
   - Under `RF=3` hedged quorum, `en-tx3` ACKs as soon as `en-tx1` responds, allowing uncompressed ingress (`96.6 MB/s` in Case 2; `75.9–84.1 MB/s` + concurrent fetch traffic in Case 6) to outpace what `tx3 → tx2` can drain on a single TCP flow. When the `32 MiB` bounded `DownstreamSender` queue fills, `en-tx3` drops frames to the lagging secondary, quarantining it and triggering `HealReplica` epoch seals (`4` epochs in Cases 2 & 6), which account for the `~210–288 ms` p99 and `~242–461 ms` p99.9 write tails. Multi-partition topics scale past this ceiling automatically because partitions hash across all 4 peer sockets and all 3 Primary hosts.
3. **Why `4 KiB` uncompressed live consume lags behind produce (Case 6):**
   - With `4` producers driving `75.9–84.1 MB/s` of uncompressed `4 KiB` writes plus `RF=3` replication (`~230 MB/s` aggregate wire traffic) on a single partition, the single consumer (`fetch.max.bytes = 1 MiB`) shares the saturated `tx3 ↔ tx1` link and absorbs `ExtentSealed` / `NotPrimary` refreshes across the `4` `HealReplica` epoch bumps — capping single-consumer catch-up at `38.7 MB/s` (`19.4 ms` avg poll) and accumulating `6.18 s` avg / `12.16 s` p99 E2E lag.
4. **Latency floor on balanced uncompressed workloads — extra stateless broker hop (Cases 1, 3, 7a):**
   - In Case 3 (`1p + 1c`, `pipe=64`), Primary landed on `en-tx2` (`0.29 ms` from `tx.dev`) while the benchmark client connected through a non-co-located `lake-broker`, adding an extra cross-AZ hop per Produce and Fetch (`1.8 ms` Produce avg, `2.7 ms` E2E avg, `33.8k rec/s`). Similarly, Case 7a sequential uncompressed scan (`128.7 MB/s`, `7.5 ms` avg per `1 MiB` poll) saturates the single-flow `en-tx2 → broker → client (tx.dev)` TCP ceiling. Primary-local / rack-aware broker routing eliminates this extra hop.
5. **Compression (`lz4`) removes both wire and `HealReplica` bottlenecks (Cases 5 & 7b):**
   - Because `lake-broker` validates `RecordBatch v2` CRC32C headers and forwards compressed batches verbatim without decompressing, wire bandwidth drops by an order of magnitude: `en-tx3 → en-tx2` never saturates its `32 MiB` forward queue (`1` epoch, `0` `HealReplica` bumps), lifting live single-partition `both` throughput **12×** over uncompressed Case 4 (`62.2k → 763.0k rec/s`, `745.1 MB/s` uncompressed) at **`958 µs` avg / `1.9 ms` p99** Produce latency and **`21.7 ms` avg / `72.9 ms` p99** E2E latency across `19.07M` records, and driving single-consumer sequential scans to **`1.03M rec/s` (`1.00 GB/s` uncompressed)**.
   - The remaining `21.7 ms` avg / `72.9 ms` p99 E2E latency on Case 5 (down from `655 ms` avg / `2.00 s` p99 before the idle update-socket EOF fix) is governed by the single consumer's `1 MiB` fetch-batching & client-side `lz4` decompression cadence (`4.1 ms` avg / `8.5 ms` p99 per `~3,450`-record `poll()`).

---

## 9. Multi-Topic & Multi-Partition Kafka Matrix (`RF ∈ {2, 3}`, `1/10/100` Topics × `1/5/10` Partitions)

Executed with the optimized multi-topic/multi-partition `benches/kafka_cluster.rs` directly from `tx.dev` (`16 vCPU / 31 GiB`) against the **3-node cross-AZ OceanBase CE `4.3.5.2` + per-host local Silo S3** cluster (`max_memory_bytes = 11 GiB/node`, `StorageClass::S3`, v4 SST + `s3_compression = "lz4"`, eager topic deletion via `BENCH_DELETE_AFTER=1` and per-host Silo bucket purge after every cell, `20s` per cell) using **Apache Kafka 4.x / `confluent-kafka` `1.1.0` recommended default client settings**:

- **Workload:** `BENCH_MODE=both` (concurrent live produce + consume + E2E latency), `1 KiB` payload, `4` producers / `pipe=256` on `1×1` and `8` producers / `pipe=512` on multi-partition cells (`min(8, total_partitions)` consumers), `BENCH_WORKER_THREADS=12`, sharded per-worker `parking_lot` histograms, disjoint topic-partition sharding across producers, and batch-aligned sticky rotation (`BENCH_STICKY_BURST=16` = 1 full `16 KiB` batch per partition before rotating, mirroring Kafka's `UniformStickyPartitioner`).
- **Producer defaults:** `acks=all`, `enable.idempotence=true`, `max.in.flight.requests.per.connection=5`, `batch.size=16384` (16 KiB), `linger.ms=5`, `compression.type=none`.
- **Consumer defaults:** `fetch.min.bytes=1`, `fetch.max.bytes=50 MiB`, `max.partition.fetch.bytes=1 MiB`, `fetch.max.wait.ms=500`, `max.poll.records=500`.
- **Resource telemetry:** 10s steady-state window (`t = 4s..14s`, before teardown) sampled concurrently on all 3 hosts via `/proc/stat`, `/proc/<pid>/stat` & `VmRSS`, `/sys/class/net/eth1/statistics/{rx,tx}_bytes`, and `ExtentNode` Prometheus (`en_memory_arena_active_bytes`).
- **Fixes verified in this run:** `Stream::take_all_extents()` called synchronously in `ExtentNodeStore::handle_delete_stream` (`components/extent-node/src/store/seal.rs`) so deleted streams release `100%` of their `ArenaBudget` reservations before `DeleteStreamResp` returns.

### `RF = 2` Matrix (`9 / 9` Cells, `0` Client Errors / `0` Reconnects / `0` SM Errors)

| Topics × Parts | Total Parts | Create / Delete | Produce rec/s (MB/s) | Produce `avg / p50 / p99` | Consume rec/s (`poll avg / p99`) | E2E `avg / p50 / p99` | Host CPU (`tx1 / tx2 / tx3`) | Peak EN RSS / Arena (`per node`) | NIC RX/TX MB/s (`tx1 · tx2 · tx3`) |
|---|---:|---|---:|---|---|---|---|---|---|
| `1 × 1` | `1` | `0.02s / 0.15s` | **`63,863`** (`62.4 MB/s`) | `15.8 / 15.4 / 24.4 ms` | `63,848` (`5.2 / 11.1 ms`) | **`22.6 / 22.0 / 36.0 ms`** | `11% / 16% / 9%` | `0.9 GiB / 0.9 GiB` *(tx2,tx3)* | `67/67 · 198/128 · 67/133` |
| `1 × 5` | `5` | `0.06s / 0.43s` | **`188,698`** (`184.3 MB/s`) | `21.3 / 13.7 / 224.8 ms` | `188,695` (`2.3 / 22.0 ms`) | `99.3 / 14.5 / 1.22 s` | `43% / 25% / 17%` | `1.5–2.0 GiB / 2.1–2.8 GiB` | `227/265 · 189/144 · 152/154` |
| `1 × 10` | `10` | `0.11s / 0.49s` | **`195,266`** (`190.7 MB/s`) | `20.6 / 13.3 / 234.4 ms` | `195,099` (`2.5 / 9.9 ms`) | `40.9 / 16.2 / 426.0 ms` | `54% / 25% / 31%` | `1.7–1.9 GiB / 2.3–2.6 GiB` | **`277/278 · 192/176 · 181/193`** |
| `10 × 1` *(v0.23.0 MySQL re-run)* | `10` | `—` | **`183,820`** (`179.5 MB/s`, peak `199.1k`) | `22.0 / 16.5 / 223.6 ms` | `183,582` (`2.4 / 9.0 ms`) | **`37.5 / 19.7 / 267.3 ms`** (`-27%` p99) | — | — | — |
| `10 × 5` | `50` | `0.50s / 0.89s` | **`161,939`** (`158.1 MB/s`) | `24.6 / 8.2 / 242.6 ms` | `161,809` (`3.5 / 28.3 ms`) | `44.3 / 15.6 / 421.9 ms` | `45% / 28% / 29%` | `1.6 GiB / 2.0–2.1 GiB` | `244/251 · 192/181 · 190/188` |
| `10 × 10` | `100` | `0.92s / 1.47s` | **`156,295`** (`152.6 MB/s`) | `25.3 / 12.3 / 228.5 ms` | `156,072` (`5.5 / 87.2 ms`) | `53.8 / 27.8 / 315.6 ms` | `51% / 32% / 32%` | `1.5–1.6 GiB / 2.3–2.4 GiB` | `242/240 · 197/188 · 191/195` |
| `100 × 1` | `100` | `1.32s / 2.20s` | **`162,003`** (`158.2 MB/s`) | `24.1 / 9.8 / 230.4 ms` | `161,842` (`4.9 / 47.7 ms`) | `46.3 / 21.6 / 298.2 ms` | `54% / 31% / 31%` | `1.6 GiB / 1.9–2.1 GiB` | `242/239 · 199/194 · 193/195` |
| `100 × 5` | `500` | `5.56s / 4.08s` | **`150,591`** (`147.1 MB/s`) | `21.1 / 11.6 / 215.7 ms` | `150,098` (`14.0 / 168.2 ms`) | `84.5 / 56.5 / 483.8 ms` | `66% / 33% / 32%` | `1.5 GiB / 2.6 GiB` | `237/237 · 186/178 · 191/192` |
| `100 × 10` | `1,000` | `12.36s / 6.58s` | **`135,867`** (`132.7 MB/s`) | `19.8 / 11.3 / 204.8 ms` | `135,370` (`15.3 / 79.9 ms`) | `104.8 / 65.1 / 902.7 ms` | `77% / 36% / 33%` | **`1.4 GiB`** / `5.2 GiB` | `222/221 · 166/159 · 168/169` |

### `RF = 3` Matrix (`9 / 9` Cells, `0` Reconnects / `0` SM Errors)

| Topics × Parts | Total Parts | Create / Delete | Produce rec/s (MB/s) | Produce `avg / p50 / p99` | Consume rec/s (`poll avg / p99`) | E2E `avg / p50 / p99` | Host CPU (`tx1 / tx2 / tx3`) | Peak EN RSS / Arena (`per node`) | NIC RX/TX MB/s (`tx1 · tx2 · tx3`) |
|---|---:|---|---:|---|---|---|---|---|---|
| `1 × 1` *(v0.23.0 MySQL re-run)* | `1` | `—` | **`62,492`** (`61.0 MB/s`) | **`16.1 / 14.6 / 44.6 ms`** | `62,443` (`5.4 / 19.9 ms`) | **`28.3 / 25.6 / 60.7 ms`** (`-26%` p99) | — | — | — |
| `1 × 5` | `5` | `0.07s / 0.31s` | **`115,259`** (`112.6 MB/s`) | `35.2 / 14.5 / 242.6 ms` | `114,909` (`6.5 / 132.7 ms`) | `81.6 / 35.5 / 503.8 ms` | `29% / 22% / 21%` | `1.6 GiB / 2.3 GiB` | `238/191 · 169/185 · 169/194` |
| `1 × 10` *(v0.23.0 MySQL re-run)* | `10` | `—` | **`185,543`** (`181.2 MB/s`, **`+25.1%`**) | **`21.7 / 12.0 / 285.4 ms`** | `185,390` (**`1.9 / 8.9 ms`**, `3×` lower p99) | **`42.7 / 12.6 / 488.4 ms`** (`2.3×` lower avg) | — | — | — |
| `10 × 1` | `10` | `0.15s / 0.44s` | **`131,256`** (`128.2 MB/s`)* | `30.8 / 15.3 / 280.3 ms` | `130,650` (`5.2 / 167.4 ms`) | `179.2 / 27.0 / 2.34 s` | `38% / 29% / 26%` | `1.4 GiB / 2.1–2.5 GiB` | **`269/237 · 194/196 · 168/197`** |
| `10 × 5` | `50` | `0.54s / 0.81s` | **`125,872`** (`122.9 MB/s`) | `31.9 / 7.3 / 289.0 ms` | `125,580` (`4.0 / 55.4 ms`) | `60.7 / 17.0 / 465.7 ms` | `49% / 30% / 30%` | `1.9 GiB / 2.7 GiB` | `225/225 · 192/192 · 190/187` |
| `10 × 10` | `100` | `1.03s / 1.14s` | **`121,804`** (`119.0 MB/s`) | `32.5 / 12.4 / 241.7 ms` | `121,346` (`7.3 / 174.6 ms`) | `83.8 / 34.1 / 474.6 ms` | `44% / 28% / 27%` | `1.8 GiB / 2.7 GiB` | `236/238 · 186/177 · 191/193` |
| `100 × 1` | `100` | `1.53s / 2.17s` | **`122,663`** (`119.8 MB/s`) | `32.3 / 12.3 / 247.3 ms` | `122,398` (`6.9 / 161.9 ms`) | `70.5 / 30.0 / 409.6 ms` | `45% / 28% / 27%` | `1.8 GiB / 2.3 GiB` | `242/243 · 187/176 · 187/193` |
| `100 × 5` | `500` | `6.24s / 4.23s` | **`123,672`** (`120.8 MB/s`) | `27.4 / 12.5 / 231.9 ms` | `122,911` (`15.3 / 170.1 ms`) | `105.1 / 64.8 / 643.6 ms` | `63% / 34% / 31%` | `1.8 GiB / 3.9 GiB` | `231/231 · 188/181 · 186/187` |
| `100 × 10` | `1,000` | `16.65s / 6.48s` | **`110,603`** (`108.0 MB/s`) | `25.9 / 12.6 / 221.8 ms` | `109,753` (`18.0 / 103.7 ms`) | `140.5 / 86.4 / 1.05 s` | `74% / 35% / 33%` | **`1.6 GiB`** / `7.8 GiB` | `218/218 · 179/172 · 174/175` |

*\*On the `v0.23.0` lock-free pipeline re-run, `rf3-t1-p10` improved **`+25.1%`** (`148.4k → 185.5k rec/s`), cut E2E avg **2.3×** (`97.5 → 42.7 ms`), and completed with **`0` client errors** (prior `v0.20.0` baseline recorded `75` transient errors on `rf3-t1-p10` and `rf3-t10-p1`; see [docs/profiling-history.md](profiling-history.md)).*

### Per-Process Resource Footprint Summary (Steady-State Across All 18 Cells)

| Service (Host) | `1 × 1` (`1p`) | `10 × 1` (`10p` peak) | `100 × 5` (`500p`) | `100 × 10` (`1,000p`) | Notes |
|---|---|---|---|---|---|
| **`extent-node`** (per host, `tx1/tx2/tx3`) | `0.1–0.7c`, `0.8–0.9 GiB` RSS | `0.9–1.3c`, `1.4–2.5 GiB` RSS | `0.9–1.3c`, `1.5–1.9 GiB` RSS | `0.9–1.3c`, **`1.4–1.6 GiB` RSS** (`5.2–7.8 GiB` arena) | CPU stays flat (`~1 core/host`) from `10` to `1,000` partitions; arena drops to **`0 MiB`** synchronously on delete |
| **`lake-broker`** (per host, `tx1/tx2/tx3`) | `0.1–0.8c`, `47–92 MiB` RSS | `0.7–2.6c`, `40–76 MiB` RSS | `1.0–1.3c`, `56–129 MiB` RSS | `1.0–1.5c`, **`58–125 MiB` RSS** | Stateless compute stays `<= 129 MiB` RSS and `~1–1.5c` even at `1,000` partitions |
| **`stream-manager`** (`tx1`) | `0.00c`, `14–15 MiB` RSS | `0.02c`, `14–15 MiB` RSS | `0.18–0.19c`, `14–15 MiB` RSS | `0.31c`, **`15 MiB` RSS** | Minimal steady-state footprint (`0` errors across all 18 cells) |
| **OceanBase CE `4.3.5.2`** (`tx1`) | `0.63–0.65c`, `3.4–3.7 GiB` RSS | `0.89–0.94c`, `3.4–3.7 GiB` RSS | `1.73–1.95c`, `3.4–3.7 GiB` RSS | `2.30–2.59c`, **`3.5–3.7 GiB` RSS** | Constant RAM; CPU grows gently with 1,000-partition progress batches & metadata queries |
| **Benchmark Client (`kafka_cluster`, `12` workers)** (`tx1`) | `0.79c`, `22 MiB` RSS | `2.56–5.16c`, `45–49 MiB` RSS | `5.17–5.79c`, `170–174 MiB` RSS | `6.18–7.01c`, `277–278 MiB` RSS | Unthrottled (`<= 58%` of 12 workers) across the entire matrix |

### Result Explanation & Bottleneck Analysis (18-Cell Matrix)

1. **Flat, 100% NIC-saturated server scaling from `5` to `1,000` partitions (`100` topics × `10` partitions):**
   - Across all multi-partition cells (`5` to `1,000` partitions), the cluster saturates the cross-AZ NIC fabric (`tx1`: **`218–282 MB/s` RX & TX**, up to **`558 MB/s` / `4.46 Gbps` bidirectional**; `tx2` & `tx3`: **`166–199 MB/s` RX & TX**):
     - **`RF = 2`:** peaks at **`268,059 rec/s` (`261.8 MB/s`, `14.9 ms` Produce avg, `28.3 ms` E2E avg)** on `10 × 1`, and holds **`150.6k rec/s` (`147.1 MB/s`)** at `500` partitions and **`135.9k rec/s` (`132.7 MB/s`)** at `1,000` partitions.
     - **`RF = 3`:** peaks at **`148,367 rec/s` (`144.9 MB/s`)** on `1 × 10`, and holds completely flat from `50` to `500` partitions (**`125.9k → 121.8k → 122.7k → 123.7k rec/s`**) and **`110.6k rec/s` (`108.0 MB/s`)** at `1,000` partitions.
   - Server CPU is nowhere near saturated on any cell: `tx2` and `tx3` stay at **`21–36%` host CPU** (`extent-node` `~0.9–1.3` cores, `lake-broker` `~0.9–1.5` cores) even at `1,000` partitions.
2. **Zero topic-count penalty (`10 × 10` vs. `100 × 1`, both `100` partitions):**
   - `10 × 10` vs. `100 × 1` produced virtually identical throughput and latency on both replication factors (`156.3k` vs. `162.0k rec/s` on `RF=2`; `121.8k` vs. `122.7k rec/s` on `RF=3`), confirming `TopicCatalog`'s lock-free in-memory cache adds negligible overhead at 100 topics.
3. **Why `RF = 2` beats `RF = 3` by ~25–80% on this LAN-bound cluster:**
   - Because `RF = 2` halves secondary replication wire traffic (`1×` vs. `2×` secondary fan-out), more of the `~190–280 MB/s` per-host NIC budget goes to client Produce + Fetch payload rather than cross-AZ replication — most visibly on `10 × 1` (`268.1k` vs. `131.3k rec/s`) where local-primary + local-broker traffic on `tx1` stays off the wire.
4. **Remaining server-side latency opportunity at `500–1,000` partitions — sequential broker `Fetch` loop:**
   - Even when throughput is NIC-bound, consumer `poll()` avg rises from **`1.6–2.5 ms`** (`10` partitions) to **`14.0–15.3 ms`** (`500p`, `62p/consumer`) and **`15.3–18.0 ms`** (`1,000p`, `125p/consumer`), pushing E2E avg from `28–44 ms` to `105–141 ms`. This comes directly from `fetch_once` in `components/protocol-kafka/src/handlers/fetch.rs` iterating partitions in a `FetchRequest` sequentially (unlike `handle_produce`, which dispatches partitions concurrently via `future::join_all`). Parallelizing `fetch_once` with bounded concurrency will cut high-partition E2E latency roughly in half.
5. **Memory efficiency, control-plane throughput & deterministic teardown:**
   - Even at `1,000` active partitions × `RF = 3` (`3,000` replicas, `7.8 GiB` reserved arena/node) receiving `108 MB/s`, physical `ExtentNode` RSS stays at **`1.6 GiB`/node** (`1.4 GiB` on `RF=2`), `lake-broker` stays at **`58–125 MiB`**, `StreamManager` stays at **`15 MiB`**, and OceanBase stays flat at **`3.5–3.7 GiB`**.
   - Creating `1,000` partitions takes **`12.36s` (`RF=2`)** / **`16.65s` (`RF=3`)**, deleting `100` topics / `1,000` streams takes **`6.48–6.58s`**, active arena returns to **`0 MiB`** immediately on all 3 nodes (`0` SM errors across all 18 cells), and `tx2`/`tx3` maintain `36 GiB` / `46 GiB` free disk throughout.

---

## 10. 30-Minute 6-Host Cloud Kafka Stress Test (`RF = 3`, Tencent Cloud VPC + Tencent COS + MySQL 8.4)

Executed on `develop @ e51fb1f` across **6 TencentOS 4 (`glibc 2.38`) cloud VMs** in a single Tencent Cloud VPC backed by **Tencent COS** (`lake-stream-1366919849.cos.ap-shanghai.myqcloud.com`, virtual-hosted style) and production-tuned **MySQL `8.4.13`** on a dedicated `500 GiB` SSD (`/dev/vdb`):

- **Topology:**
  - `zhanhuili.mgr` (`4 vCPU / 7.4 GiB`, `500 GiB` SSD): MySQL `8.4.13` (`innodb_buffer_pool_size=4G`, `innodb_buffer_pool_instances=4`, `innodb_redo_log_capacity=2G`, `O_DIRECT`, `innodb_flush_log_at_trx_commit=1`, `innodb_flush_neighbors=0`, `innodb_io_capacity=4000`, `max_connections=512`, `max_prepared_stmt_count=65536`, `performance_schema=OFF`, `skip-name-resolve`) + `stream-manager` (`:9800`).
  - `zhanhuili.en1..en4` (`4 × 2 vCPU / 7.4 GiB`, `0.24 ms` inter-EN RTT, 4 AZs `az-1..az-4`): `extent-node` (`:9801`, `max_memory_bytes = 5 GiB`, `flushed_cache_ttl_secs = 15`, `secondary_heal_grace_secs = 5`, `backpressure_failover_grace_secs = 10`, `s3_compression = "lz4"`, `s3_flush_concurrency = 4`, `downstream_conns_per_peer = 4`) + `lake-broker` (`:9092`).
  - `zhanhuili.client` (`4 vCPU / 7.4 GiB`, `1.1–1.3 ms` to ENs): `benches/kafka_cluster`.
- **Workload:** `4 topics × 4 partitions = 16 partitions` (`RF = 3`, `StorageClass::S3`, `12` replicas / `4` primaries per EN), `1 KiB` uncompressed (`none`), Apache Kafka 4.x default client (`acks=all`, `enable.idempotence=true`, `max.in.flight=5`, `batch.size=16 KiB`, `linger.ms=5`, `BENCH_PIPELINE=256`), `4` producers + `4` live tailing consumers for **`1,800 s` (30 minutes)**, plus two concurrent `30 s` cold-COS earliest scans at `t = 10m` and `t = 20m`.
- **Fixes verified in this run:** `RF >= 3` `QuorumTimeout` urgent healing (`ErrorCode::ReplicationTimeout = 10`), StreamManager typed `StorageError` preservation across `RegisterExtent` / `SealStreamManagerResp`, two-stage `deferred_successor` backpressure grace (`Stage 1 ResourceExhausted = 13` / `Stage 2 SealRequired = 16` + proactive Primary S3 flush wake-up), `stream.epoch_sealed` + `heartbeat_checker` 30 s healthy backpressure reopen guard, and `ExtentState::{Mutable, Immutable, Flushed}` naming.

### 30-Minute Throughput, Latency & Durability Results

| Metric | Measured Result |
|---|---|
| **Live Produce (30 min)** | **`192,053 rec/s`** (`187.55 MB/s`, **`345,695,142` records / `329.7 GiB`**), **`0` errors**, **`0` reconnects** |
| **Produce Latency** | `avg 5.3 ms` \| `p50 2.3 ms` \| `p99 19.8 ms` \| `p99.9 234.2 ms` \| `max 10.31 s` |
| **Live Consume (30 min)** | **`192,050 rec/s`** (`187.55 MB/s`, **`345,690,357` records**), **`0` errors**, **`0` reconnects** |
| **Consume Poll Latency** | `avg 1.4 ms` \| `p50 693 µs` \| `p99 8.1 ms` \| `p99.9 165.1 ms` \| `max 501.0 ms` |
| **Live End-to-End Latency** | `avg 508.1 ms` \| `p50 5.8 ms` \| `p99 12.08 s` \| `p99.9 24.97 s` \| `max 27.12 s` |
| **Concurrent Cold-COS Scan (`t=10m`, 30 s)** | **`178,138 rec/s`** (`173.96 MB/s`, `5,344,328` records), `poll avg 18.5 ms` / `p99 49.7 ms`, **`0` errors**, **`0` reconnects** |
| **Concurrent Cold-COS Scan (`t=20m`, 30 s)** | **`220,238 rec/s`** (`215.08 MB/s`, `6,607,427` records), `poll avg 15.4 ms` / `p99 47.2 ms`, **`0` errors**, **`0` reconnects** |
| **Tencent COS Persistence** | **`4,901 / 4,901` v4 SST flushes** (`100%` valid `s3_key`s, `avg 70,227` recs/extent), **`0` COS upload errors** |
| **Control-Plane & Stream Health** | **`0` wedged streams**, **`0` stuck `Immutable` extents**, **`0` premature `heartbeat_checker` reopens**, **`0` MySQL `1213` deadlocks**, final epochs `40..62`, `bp = 0` on all 4 ENs |
| **Topic & COS Cleanup** | Deleted all `4` topics and `4,901` COS objects in **`16.08 s`** |

### System Resource Usage Across 30 Minutes (6-Host 10-Second Samples)

| Host / Role | `t = 5m` | `t = 10m` | `t = 15m` | `t = 20m` (peak) | `t = 25m` |
|---|---|---|---|---|---|
| **`zhanhuili.mgr`** (`4C 7.4G`) | `3.2%` CPU (`0.13c`), `1.0/0.2 MB/s` | `2.7%` CPU (`0.11c`), `1.1/0.2 MB/s` | `2.4%` CPU (`0.10c`), `1.1/0.1 MB/s` | `3.0%` CPU (`0.12c`), `1.4/0.2 MB/s` | `2.3%` CPU (`0.09c`), `0.9/0.1 MB/s` |
| ↳ `stream-manager` | `0.01c` / `16 MiB` | `0.01c` / `16 MiB` | `0.00c` / `16 MiB` | `0.01c` / `16 MiB` | `0.01c` / `16 MiB` |
| ↳ `mysqld` (`8.4.13`) | `3.1%` / `661 MiB` | `2.8%` / `666 MiB` | `2.9%` / `670 MiB` | `2.8%` / `671 MiB` | `3.2%` / `672 MiB` |
| **`en-1`** (`2C 7.4G`) | `43.6%` CPU, `175/159 MB/s`; EN `0.46c/2.52 GiB` (`3.76 GiB` arena); Broker `0.34c/34 MiB` | `43.3%` CPU, `136/125 MB/s`; EN `0.41c/2.57 GiB` (`3.52 GiB` arena); Broker `0.32c/38 MiB` | `40.6%` CPU, `156/142 MB/s`; EN `0.42c/2.52 GiB` (`2.93 GiB` arena); Broker `0.30c/35 MiB` | `61.3%` CPU, `213/248 MB/s`; EN `0.65c/3.40 GiB` (`4.46 GiB` arena); Broker `0.46c/44 MiB` | `40.6%` CPU, `167/172 MB/s`; EN `0.42c/3.10 GiB` (`3.72 GiB` arena); Broker `0.31c/33 MiB` |
| **`en-2`** (`2C 7.4G`) | `40.2%` CPU, `166/184 MB/s`; EN `0.40c/1.91 GiB` (`3.20 GiB` arena); Broker `0.34c/33 MiB` | `45.0%` CPU, `155/173 MB/s`; EN `0.43c/2.54 GiB` (`3.31 GiB` arena); Broker `0.37c/28 MiB` | `42.3%` CPU, `200/174 MB/s`; EN `0.41c/2.79 GiB` (`3.43 GiB` arena); Broker `0.34c/36 MiB` | `55.2%` CPU, `278/215 MB/s`; EN `0.52c/3.76 GiB` (`4.28 GiB` arena); Broker `0.49c/26 MiB` | `34.9%` CPU, `138/140 MB/s`; EN `0.32c/2.46 GiB` (`3.76 GiB` arena); Broker `0.33c/26 MiB` |
| **`en-3`** (`2C 7.4G`) | `39.1%` CPU, `176/163 MB/s`; EN `0.40c/2.47 GiB` (`3.59 GiB` arena); Broker `0.32c/33 MiB` | `44.2%` CPU, `152/159 MB/s`; EN `0.41c/2.56 GiB` (`3.44 GiB` arena); Broker `0.37c/40 MiB` | `44.3%` CPU, `178/194 MB/s`; EN `0.43c/2.80 GiB` (`3.11 GiB` arena); Broker `0.37c/34 MiB` | `57.5%` CPU, `302/256 MB/s`; EN `0.57c/2.79 GiB` (`4.26 GiB` arena); Broker `0.46c/35 MiB` | `36.1%` CPU, `163/135 MB/s`; EN `0.36c/3.12 GiB` (`4.10 GiB` arena); Broker `0.30c/33 MiB` |
| **`en-4`** (`2C 7.4G`) | `45.9%` CPU, `178/164 MB/s`; EN `0.43c/2.70 GiB` (`3.70 GiB` arena); Broker `0.41c/33 MiB` | `47.5%` CPU, `157/126 MB/s`; EN `0.41c/3.40 GiB` (`4.49 GiB` arena); Broker `0.39c/29 MiB` | `48.1%` CPU, `189/187 MB/s`; EN `0.40c/2.03 GiB` (`2.29 GiB` arena); Broker `0.47c/38 MiB` | `66.4%` CPU, `258/291 MB/s`; EN `0.64c/2.54 GiB` (`3.21 GiB` arena); Broker `0.58c/33 MiB` | `44.9%` CPU, `195/193 MB/s`; EN `0.43c/3.04 GiB` (`4.04 GiB` arena); Broker `0.39c/37 MiB` |
| **`zhanhuili.client`** (`4C 7.4G`) | `25.6%` CPU (`0.98c/38 MiB`), `155/150 MB/s` | `25.3%` CPU (`0.94c/40 MiB`), `141/137 MB/s` | `25.4%` CPU (`0.95c/37 MiB`), `148/143 MB/s` | `39.3%` CPU (`1.48c/38 MiB`), `219/210 MB/s` | `23.5%` CPU (`0.88c/37 MiB`), `135/130 MB/s` |

*(Network figures are `eth0` `RX/TX` MB/s; S3 cold-read cache `rcache` on all 4 ENs remained capped at `257 MiB` after `t = 10m`.)*

### Bottleneck Analysis & Optimization Takeaways

1. **Primary throughput limiter — `ArenaBudget` (`5 GiB`/EN) vs. `max_extent_capacity` (`256 MiB`) × `12` replicas/EN:**
   - CPU was nowhere near saturated on any tier: `zhanhuili.mgr` averaged **`2.3–3.2%` CPU**, `zhanhuili.client` averaged **`23–39%` CPU**, and the `2 vCPU` EN+Broker hosts averaged **`35–48%` CPU** in steady state (`55–66%` at `t = 20m` peak, `~300 MB/s` NIC).
   - Instead, steady-state throughput (`~188 MB/s` sustained, `~210–340 MB/s` burst) and the remaining epoch bumps (`40..62`) were governed by the `5 GiB` per-EN `max_memory_bytes` budget relative to `12` replicas/node (`4` primaries + `8` secondaries): once streams scale up to `256 MiB`, `12` mutable extents (`3 GiB`) + `12` in-flight flushing/cached immutable extents (`3 GiB`) exceed `5 GiB` (`6 GiB > 5 GiB`).
   - When a Primary rolls over a `256 MiB` extent and sends `ForwardInitExtent(capacity = 256 MiB)` to a Secondary whose arena budget is temporarily full, the Secondary rejects `ForwardInitExtent`, quarantines for the remainder of the epoch, and triggers `HealReplica` — bumping the epoch and resetting the new epoch's extent capacity back to `min_extent_capacity` (`8 MiB`), which produces `~70k`-record (`~70 MiB` raw) average extents instead of full `256 MiB` extents.
   - **Actionable levers:**
     - **Deployment sizing:** Size `max_memory_bytes` (or cap `max_extent_capacity` per stream, e.g., `64–128 MiB` on `7.4 GiB` VMs) so `replicas_per_node × max_extent_capacity × 2 <= max_memory_bytes`.
     - **Engine improvement (future):** Carry the stream's learned steady-state extent capacity across `HealReplica` / `RegisterExtent` (or cap autonomous `next_extent_capacity` dynamically by `max_memory_bytes / (2 * active_replica_count)`) so a Secondary never rejects `ForwardInitExtent` on a `256 MiB` rollover when a `64–128 MiB` extent would fit cleanly without quarantine or epoch churn.
2. **Elimination of control-plane contention & tail E2E latency:**
   - With `stream.epoch_sealed` + `heartbeat_checker`'s `30 s` healthy backpressure guard and Stage 1 `ErrorCode::ResourceExhausted` pacing, all 4 streams that hit Stage 1 backpressure simultaneously at `t = 5m` self-resumed in-place with **`0` premature `heartbeat_checker` reopens** and **`0` MySQL `1213` deadlocks**, cutting 30-minute E2E latency to **`5.8 ms` p50 / `508.1 ms` avg / `12.08 s` p99** with **`0` delivery errors** across `345.7M` records.
3. **Cold-tier & metadata headroom:**
   - Concurrent cold-COS earliest scans achieved **`178–220k rec/s` (`174–215 MB/s`)** with `0` errors while live `188 MB/s` `RF = 3` produce+consume ran uninterrupted, and production-tuned MySQL `8.4.13` held flat at **`~3%` CPU / `661–672 MiB` RSS** with **`16 MiB`** `stream-manager` RSS throughout the entire 30-minute soak.

---

### 10.1 Un-Overloaded 30-Minute Run (`1.5 Gbps` NIC-Safe: `BENCH_PRODUCERS=2, BENCH_PIPELINE=96`)

Because each cloud VM NIC is capped at **`1.5 Gbps` (`187.5 MB/s`)**, the `4 × 256` pipeline run above intentionally over-drove per-EN NICs (`160–302 MB/s`), inducing network queuing and `508 ms` avg / `12.08 s` p99 E2E latency. To measure true steady-state production latency without saturating the `1.5 Gbps` NIC cap, we re-ran the identical 30-minute (`1,800 s`) 6-host Tencent Cloud VPC + Tencent COS + MySQL `8.4.13` soak on `develop @ e51fb1f` with **`BENCH_PRODUCERS=2, BENCH_PIPELINE=96`** (`192` in-flight records vs. `1,024`).

#### Throughput, Latency & Durability (`Overloaded` vs. `Un-Overloaded`)

| Metric | Overloaded (`4 × 256`, >`1.5 Gbps`) | **Un-Overloaded (`2 × 96`, <`1.5 Gbps`)** |
|---|---:|---:|
| **Live Produce (30 min)** | `192,053 rec/s` (`187.55 MB/s`, `345.70M` recs) | **`72,542 rec/s`** (`70.84 MB/s`, **`130,574,962` recs / `124.5 GiB`**), **`0` errors / `0` reconn** |
| **Produce Latency (`avg / p50 / p99 / p99.9`)** | `5.3 ms / 2.3 ms / 19.8 ms / 234.2 ms` | **`2.6 ms / 1.7 ms / 5.6 ms / 11.5 ms`** |
| **Live Consume (30 min)** | `192,050 rec/s` (`0` errs) | **`72,541 rec/s`** (`70.84 MB/s`, **`130,574,347` recs**), **`0` errors / `0` reconn** |
| **Consume Poll (`avg / p50 / p99 / p99.9`)** | `1.4 ms / 693 µs / 8.1 ms / 165.1 ms` | **`771 µs / 650 µs / 2.0 ms / 5.1 ms`** |
| **Live E2E Latency (`avg / p50 / p99 / p99.9`)** | `508.1 ms / 5.8 ms / 12.08 s / 24.97 s` | **`3.3 ms / 2.5 ms / 6.7 ms / 48.0 ms`** (**`154×` lower avg, `1,800×` lower p99**) |
| **Concurrent Cold-COS Scan (`t=10m`, 30 s)** | `178,138 rec/s` (`173.96 MB/s`) | **`199,870 rec/s`** (`195.19 MB/s`, `6.00M` recs, `poll avg 15.5 ms`, **`0` errs**) |
| **Concurrent Cold-COS Scan (`t=20m`, 30 s)** | `220,238 rec/s` (`215.08 MB/s`) | **`205,089 rec/s`** (`200.28 MB/s`, `6.15M` recs, `poll avg 15.1 ms`, **`0` errs**) |
| **Tencent COS Persistence** | `4,901` flushes (`avg 70,227` recs/ext) | **`1,330` COS objects (`avg 97,654` recs / `~98 MiB` raw per ext, `+39%` larger)**, **`0` COS errs** |
| **Final Stream Epochs (`min..max`)** | `40..62` | **`3..20`** (`3–4×` fewer epoch transitions) |
| **Topic & COS Cleanup** | `16.08 s` | **`16.08 s`** (`0` errors) |

#### System Resource Usage Across 30 Minutes (Un-Overloaded Run, 6-Host 10-Second Samples)

| Host / Role | `t = 5m` | `t = 10m` | `t = 15m` | `t = 20m` | `t = 25m` |
|---|---|---|---|---|---|
| **`zhanhuili.mgr`** (`4C 7.4G`) | `2.5%` CPU (`0.10c`), `2.7/0.3 MB/s` | `2.0%` CPU (`0.08c`), `2.0/0.2 MB/s` | `2.3%` CPU (`0.09c`), `2.7/0.3 MB/s` | `2.8%` CPU (`0.11c`), `1.3/0.2 MB/s` | `2.6%` CPU (`0.10c`), `3.0/0.3 MB/s` |
| ↳ `stream-manager` | `0.00c` / `15 MiB` | `0.00c` / `15 MiB` | `0.00c` / `15 MiB` | `0.01c` / `16 MiB` | `0.01c` / `16 MiB` |
| ↳ `mysqld` (`8.4.13`) | `1.9%` / `653 MiB` | `1.8%` / `654 MiB` | `1.8%` / `658 MiB` | `1.8%` / `663 MiB` | `1.8%` / `664 MiB` |
| **`en-1`** (`2C 7.4G`) | `49.3%` CPU, `76/92 MB/s`; EN `0.42c/2.19 GiB` (`3.40 GiB` arena); Broker `0.47c/24 MiB` | `40.1%` CPU, `78/72 MB/s`; EN `0.32c/2.67 GiB` (`3.93 GiB` arena); Broker `0.37c/24 MiB` | `53.1%` CPU, `121/123 MB/s`; EN `0.46c/2.77 GiB` (`3.92 GiB` arena); Broker `0.48c/24 MiB` | `29.7%` CPU, `51/55 MB/s`; EN `0.22c/2.43 GiB` (`3.60 GiB` arena); Broker `0.24c/24 MiB` | `56.1%` CPU, `111/115 MB/s`; EN `0.48c/2.42 GiB` (`3.32 GiB` arena); Broker `0.51c/25 MiB` |
| **`en-2`** (`2C 7.4G`) | `31.4%` CPU, `81/68 MB/s`; EN `0.37c/2.68 GiB` (`3.80 GiB` arena); Broker `0.18c/22 MiB` | `23.5%` CPU, `49/54 MB/s`; EN `0.26c/2.14 GiB` (`3.44 GiB` arena); Broker `0.14c/22 MiB` | `30.3%` CPU, `83/57 MB/s`; EN `0.34c/2.76 GiB` (`3.91 GiB` arena); Broker `0.19c/26 MiB` | `18.0%` CPU, `34/36 MB/s`; EN `0.17c/2.24 GiB` (`3.73 GiB` arena); Broker `0.10c/26 MiB` | `32.5%` CPU, `75/67 MB/s`; EN `0.36c/2.53 GiB` (`3.54 GiB` arena); Broker `0.19c/27 MiB` |
| **`en-3`** (`2C 7.4G`) | `36.6%` CPU, `81/88 MB/s`; EN `0.31c/2.22 GiB` (`3.65 GiB` arena); Broker `0.33c/23 MiB` | `28.9%` CPU, `59/52 MB/s`; EN `0.27c/2.24 GiB` (`3.68 GiB` arena); Broker `0.24c/22 MiB` | `39.9%` CPU, `76/78 MB/s`; EN `0.35c/2.12 GiB` (`2.91 GiB` arena); Broker `0.33c/27 MiB` | `20.1%` CPU, `40/25 MB/s`; EN `0.15c/2.61 GiB` (`4.00 GiB` arena); Broker `0.16c/28 MiB` | `45.1%` CPU, `87/90 MB/s`; EN `0.41c/3.02 GiB` (`4.18 GiB` arena); Broker `0.39c/29 MiB` |
| **`en-4`** (`2C 7.4G`) | `51.4%` CPU, `105/84 MB/s`; EN `0.38c/2.67 GiB` (`3.80 GiB` arena); Broker `0.54c/24 MiB` | `41.9%` CPU, `77/75 MB/s`; EN `0.31c/2.40 GiB` (`3.49 GiB` arena); Broker `0.42c/24 MiB` | `51.7%` CPU, `105/113 MB/s`; EN `0.38c/2.24 GiB` (`3.25 GiB` arena); Broker `0.55c/26 MiB` | `31.0%` CPU, `54/57 MB/s`; EN `0.23c/2.52 GiB` (`3.97 GiB` arena); Broker `0.27c/24 MiB` | `59.2%` CPU, `136/121 MB/s`; EN `0.46c/2.33 GiB` (`3.32 GiB` arena); Broker `0.61c/26 MiB` |
| **`zhanhuili.client`** (`4C 7.4G`) | `24.6%` CPU (`0.87c/35 MiB`), `79/79 MB/s` | `16.7%` CPU (`0.61c/33 MiB`), `57/56 MB/s` | `23.9%` CPU (`0.85c/34 MiB`), `79/78 MB/s` | `13.3%` CPU (`0.46c/33 MiB`), `37/37 MB/s` | `28.9%` CPU (`0.96c/33 MiB`), `87/86 MB/s` |

*(Peak per-EN NIC observed was `136 MB/s` = `1.09 Gbps`, well under the `1.5 Gbps` VM limit; `rcache` remained capped at `256–257 MiB` on all 4 ENs.)*

#### Bottleneck Analysis (Un-Overloaded vs. Overloaded)

1. **Network saturation was responsible for >99% of E2E tail latency in the overloaded run:**
   - Once per-EN NIC traffic stayed below the `1.5 Gbps` (`187.5 MB/s`) VM ceiling (`34–136 MB/s` observed), **Produce p99 dropped from `19.8 ms` to `5.6 ms` (`p99.9 11.5 ms`)**, **Consume poll p99 dropped from `8.1 ms` to `2.0 ms` (`p99.9 5.1 ms`)**, and **live E2E latency collapsed from `508.1 ms` avg / `12.08 s` p99 down to `3.3 ms` avg / `2.5 ms` p50 / `6.7 ms` p99 / `48.0 ms` p99.9** across `130.57M` `RF = 3` cross-AZ records persisted to Tencent COS — proving the hot path adds sub-millisecond overhead on top of VPC RTT (`1.2 ms` client→broker + `0.24 ms` Primary→Secondary).
   - Concurrent cold-COS earliest scan throughput also rose to **`199.9–205.1k rec/s` (`195–200 MB/s`)** with `0` errors because EN NICs had ample headroom for COS range reads alongside live ingest.
2. **Isolating the remaining `ArenaBudget` (`5 GiB`) vs. `256 MiB` Secondary rollover bottleneck:**
   - Even with **zero network saturation** (`18–59%` EN CPU, `< 1.1 Gbps` NIC), logs still showed occasional `ForwardInitExtent rejected: memory budget exceeded (capacity = 268435456)` on Secondaries when all 16 streams scaled up to `256 MiB` extents simultaneously (`12` replicas/EN × `256 MiB` × `2` = `6 GiB > 5 GiB`), accounting for the remaining `3..20` epoch transitions and brief throughput dips (`t = 1m, 7m, 20m`).
   - This cleanly separates the two bottlenecks: **NIC saturation** caused the multi-second E2E latency tail, while **`ArenaBudget` vs. `max_extent_capacity` sizing** caused the remaining Secondary rollover rejections and `~98 MiB` (vs. `256 MiB`) average extent size. Sizing `max_extent_capacity <= max_memory_bytes / (2 × replicas_per_node)` (or dynamically capping `next_extent_capacity` on ExtentNode) will eliminate those remaining epoch transitions and allow steady `256 MiB` extents at `epoch = 1`.

---

### 10.2 Shortest-Latency & Regression Verification (`develop @ f8b636d`: `quanta` + SWR Broker Metadata + Dedicated `s3-io` Runtime)

Executed after introducing per-core `quanta`-timed metrics (`7417d32` / `db32851`), single-flight Stale-While-Revalidate (SWR) `TopicCatalog` + `LEFT JOIN` + `PartitionLogManager` `trim_offset` caches, and the dedicated 2-thread `s3-io` Tokio runtime (`f8b636d`):

#### Cloud VPC One-in-Flight Floor (`en5` → `en1..en4`, `RF = 3`, `1 KiB`, `acks=all`, `batch.size=1`, `linger=0`, `0` Errors / `0` Reconnects)

| Scenario | Before (`max` / steady 5 s `max`) | After (`avg` / `p50` / `p99` / `p99.9` / **`max`**) | Server Metrics Breakdown |
|---|---|---|---|
| **S3 (Tencent COS) Produce** (25 s, 79,429 rec, 3 live COS flushes) | `36.0–39.6 ms` / `4.5–5.1 ms` | `304 µs` / `301 µs` / `353 µs` / `404 µs` / **`2.0 ms`** (5 s windows: `1.2–2.0 ms`) | EN local max `111 µs`, quorum max `580 µs` (`0` EN slow); Broker max `1.83 ms` (`3` slow > 1 ms) |
| **Memory Produce** (25 s, 82,563 rec) | `12.2 ms` / `4.5–4.6 ms` | `292 µs` / `290 µs` / `345 µs` / `718 µs` / **`6.4 ms`** (steady 5 s windows down to **`957 µs`**) | EN local max `197 µs`, quorum max `2.25 ms` (6 LAN jitter events); Broker cold first req `5.41 ms` |
| **S3 (Tencent COS) `both`** (20 s, 59,375 rec, live E2E) | — | Produce: `324 µs` avg / `439 µs` p99 / **`2.0 ms` max**; E2E: `546 µs` avg / **`850 µs` p99** / `1.2 ms` p99.9 | Consume max `8.4 ms` only on extent rollover `Seek` (`1.3 ms` on non-rollover window) |
| **Memory `both`** (20 s, 65,249 rec, live E2E) | — | Produce: `293 µs` avg / `345 µs` p99 / **`1.4 ms` max** (`817 µs` window); E2E: `392 µs` avg / **`460 µs` p99** / `830 µs` p99.9 | Consume max `7.8 ms` only on extent rollover `Seek` (`860 µs` on non-rollover window) |

#### 3-Node Cross-AZ `tx1`/`tx2`/`tx3` Regression Check (`develop @ f8b636d`, MySQL 8 + Local Silo S3, `0` Errors / `0` Reconnects)

| Case (`kafka_cluster`) | Mode / Topology | Codec | Produce rec/s (MB/s) | Produce `avg / p99 / max` | Consume rec/s (`poll avg / p99`) | E2E `avg / p50 / p99` |
|---|---|---|---:|---|---|---|
| **1-in-flight Produce (`RF=3`, S3)** | `produce` (`1p`, `pipe=1`, `1 B`) | `none` | `1,877` (`1.83 MB/s`) | **`505 µs` / `599 µs` / `4.5 ms`** (`p99.9 1.0 ms`) | — | — |
| **Section 7 Case 3 (`RF=3`, S3)** | `both` (`1p+1c`, `pipe=64`, `16 KiB`) | `none` | `33,072` (`32.30 MB/s`) | `1.8 ms` / `2.6 ms` / `46.3 ms` | `33,072` (`1.4 / 2.7 ms`) | **`2.8 ms` / `2.6 ms` / `8.2 ms`** |
| **Section 7 Case 5 (`RF=3`, S3)** | `both` (`4p+1c`, `pipe=256`, `16 KiB`) | `lz4` | **`724,595`** (`707.61 MB/s`, **`+4.2%`**) | **`1.2 ms` / `2.0 ms`** / `85.8 ms` | **`723,727`** (`3.7 / 11.0 ms`) | `20.4 ms` / `11.6 ms` / `86.0 ms` |
| **Section 7 Case 7b (`RF=3`, S3)** | `consume` (`1c`, Case 5 data) | `lz4` | — | — | **`1,064,072`** (**`1,039.13 MB/s`**, **`+4.7%`**; `3.5 / 10.6 ms`, max `16.8 ms`) | — |
| **Section 9 (`RF=3`, `1×10p`, idemp)** | `both` (`8p+8c`, `pipe=256`) | `none` | `150,627` (`147.10 MB/s`) | **`13.3 ms`** (`p50 6.7 ms`) / `227.2 ms` | `150,293` (**`1.8 / 14.4 ms`**) | `52.8 ms` / **`8.4 ms`** / `696.3 ms` |
| **Section 9 (`RF=2`, `10×1p`, idemp)** | `both` (`8p+8c`, `pipe=256`) | `none` | **`178,959`** (`174.76 MB/s`) | **`11.2 ms`** (`p50 6.6 ms`) / `212.7 ms` | **`178,939`** (**`1.7 / 9.8 ms`**) | **`27.5 ms` / `8.0 ms`** / `454.1 ms` |

---

### 10.3 30-Minute 5 Gbps Cloud Kafka Benchmark — Skewed `10 × 10` (`100` Partitions, `RF = 3`, `StorageClass::S3`, `v0.24.0`)

Executed on **`v0.24.0` (`0701a39`)** across a **6-host Tencent Cloud VPC cluster** with **5 Gbps full-duplex NICs** (`en1..en5.cloud`) and **Tencent COS** (`lake-stream-1366919849.cos.ap-shanghai.myqcloud.com`, virtual-hosted style, `s3_namespace = "soak30m-v024"`) to verify sustained multi-topic, multi-partition Kafka saturation of 5 Gbps cloud networking under realistic hot/warm/idle topic skew with zero backpressure stalls and zero errors.

#### Hardware, Network & Storage Configuration

- **Topology & Hardware:**
  - **`mgr.cloud`** (`172.17.48.4`, `4 vCPU / 7.4 GiB`, `~1.0 ms` TCP RTT to `en1..en5`): MySQL `8.4` (`:3306`, `mysql_max_connections = 64`) + `stream-manager` (`:9800`, `heartbeat_check_interval_ms = 1000`).
  - **`en1..en4.cloud`** (`172.17.16.{123, 96, 20, 99}`, `4 × 4 vCPU` Intel Xeon Platinum 8372C @ `3.20 GHz` / `15 GiB RAM`, **5 Gbps NIC**, `~0.15 ms` inter-EN TCP RTT, `az-1..az-4` / `pg-1`): each host runs both `extent-node` (`:9801`, metrics `:9811`) and `lake-broker` (`:9092`, mesh `:9093`, metrics `:9812`).
  - **`en5.cloud`** (`172.17.16.78`, `4 vCPU / 15 GiB RAM`, **5 Gbps NIC**): runs 3 concurrent `benches/kafka_cluster` client tiers targeting `en1..en4:9092`.
- **Extent Policy & Memory Sizing (`100` partitions × `RF = 3` = `300` replicas → `75` replicas/EN: `25` Primaries + `50` Secondaries):**
  - `lake-broker`: `default_storage_class = 0` (`S3`), `default_replication_factor = 3`, `default_num_partitions = 10`, **`default_cache_extents = 4`**, **`default_max_extent_capacity = 67,108,864` (`64 MiB`)**, `min_extent_capacity = 8 MiB`, `enable_extent_pool = false`, `stats_level = "standard"`, `slow_request_threshold_us = 1000`.
  - `extent-node`: `max_memory_bytes = 12 GiB` (`12,884,901,888`), `flushed_cache_ttl_secs = 30`, `flush_interval_secs = 60`, `s3_compression = "lz4"`, `s3_flush_concurrency = 6`, `downstream_conns_per_peer = 8`, `replication_timeout_ms = 500`, `stats_level = "standard"`, `slow_append_threshold_us = 1000`.
  - **Sizing rationale:** Capping `max_extent_capacity = 64 MiB` with `cache_extents = 4` gives each hot stream 1 active + up to 3 flushing/cached extents (`15 hot replicas/EN × 64 MiB × 4 = 3.84 GiB`, plus warm `~2.2 GiB` and idle `~0.6 GiB` → `~6.6 GiB` peak reserved vs. `12 GiB` `max_memory_bytes`), preventing the `256 MiB` Secondary `ArenaBudget` rollover rejections observed in Section 10 while avoiding S3 flush backpressure.

#### Skewed `10 Topics × 10 Partitions` Workload (`1,800 s`, Kafka 4.x Idempotent `acks=all`, `compression=none`)

Three concurrent `kafka_cluster` tiers ran simultaneously in `BENCH_MODE=both` (live Produce + live tailing Consume + monotonic E2E timestamps) with `enable.idempotence=true`, `acks=all`, `compression.type=none` (100% uncompressed Kafka wire bytes) for **`1,800 s` (30 minutes)**:

- **Hot tier (`soak-hot-t000..t001`, `2 × 10 = 20` partitions, ~96.3% of bytes):** `4` producers + `8` consumers, `4 KiB` payload, `batch.size = 64 KiB`, `linger.ms = 2`, `BENCH_PIPELINE = 128`, `max.in.flight = 5`, `fetch.max.bytes = 4 MiB`, `max.partition.fetch.bytes = 2 MiB`.
- **Warm tier (`soak-warm-t000..t002`, `3 × 10 = 30` partitions, ~3.7% of bytes):** `1` producer + `2` consumers, `4 KiB` payload, `batch.size = 16 KiB`, `linger.ms = 5`, `BENCH_PIPELINE = 32`, `max.in.flight = 5`.
- **Idle / trickle tier (`soak-idle-t000..t004`, `5 × 10 = 50` partitions, ~0.01% of bytes):** `1` producer + `1` consumer, `1 KiB` payload, `batch.size = 1 B`, `linger.ms = 20`, `BENCH_PIPELINE = 1`, `max.in.flight = 1` (exercises `flush_interval_secs = 60` time-based COS flushes and `flushed_cache_ttl_secs = 30` eviction).

#### 30-Minute Throughput, Latency & COS Durability Summary (`0` Errors / `0` Reconnects)

| Tier | Topics × Parts | Role | Sustained rec/s | Sustained MB/s | Total Records (30m) | `avg / p50 / p99 / p99.9 / max` | Live E2E `avg / p50 / p99 / p99.9 / max` | COS Flushed (`avg recs/ext`, Epochs) |
|---|---:|---|---:|---:|---:|---|---|---|
| **Hot** | `2 × 10` (`20p`) | Produce | **`117,440`** | **`458.75 MB/s`** | `211,392,281` (`806.4 GiB`) | `4.2 ms` / **`1.7 ms`** / `48.4 ms` / `212.5 ms` / `794.1 ms` | — | **`13,169`** (`avg 16,052` recs ≈ `64 MiB`, `ep 1..14`) |
| | | Consume (`3,477 poll/s`) | **`117,434`** | **`458.73 MB/s`** | `211,382,187` | `1.4 ms` / **`769 µs`** / `10.3 ms` / `46.4 ms` / `65.5 ms` | `41.3 ms` / **`4.3 ms`** / `666.1 ms` / `1.28 s` / `1.90 s` | |
| **Warm** | `3 × 10` (`30p`) | Produce | **`4,524`** | `17.67 MB/s` | `8,143,920` (`31.1 GiB`) | `7.0 ms` / `2.0 ms` / `204.9 ms` / `226.6 ms` / `661.5 ms` | — | **`912`** (`avg 8,930` recs ≈ `35 MiB`, `ep 1..5`) |
| | | Consume (`571 poll/s`) | **`4,524`** | `17.67 MB/s` | `8,143,909` | `2.0 ms` / `1.2 ms` / `21.7 ms` / `47.6 ms` / `54.8 ms` | **`11.8 ms`** / `4.5 ms` / `215.7 ms` / `416.3 ms` / `906.2 ms` | |
| **Idle** | `5 × 10` (`50p`) | Produce | `35` | `0.03 MB/s` | `62,226` (`61 MiB`) | `28.9 ms` / `22.2 ms` / `206.0 ms` / `246.0 ms` / `606.7 ms` | — | **`1,359`** (`avg 46` recs ≈ `46 KiB`, `ep 1..2`) |
| | | Consume (`31 poll/s`) | `35` | `0.03 MB/s` | `62,226` | `23.0 ms` / `22.3 ms` / `46.9 ms` / `51.3 ms` / `54.4 ms` | `54.9 ms` / `26.1 ms` / `313.3 ms` / `524.3 ms` / `917.0 ms` | |
| **Combined** | **`10 × 10` (`100p`)** | **Produce + Consume** | **`121,999` + `121,993`** | **`476.45` + `476.43` (`952.88 MB/s`)** | **`219.60M`** prod / **`219.59M`** cons (`837.5 GiB` each) | **`0` errors, `0` reconnects, zero lag** | **`7.62 Gbps`** logical Kafka I/O | **`15,440 / 15,440` (`100%`)**, **`0` stuck `Immutable`**, **`0` COS errors** |

#### 30-Minute Host Resource Aggregate (29 × 1-Minute Samples Across All 6 Hosts)

| Host | CPU `avg / max` | RX `avg / max` (`avg Gbps`) | TX `avg / max` (`avg Gbps`) | Peak EN RSS | Post-Idle EN / Broker RSS | `bp_max` | COS Flushes (`ok / err`) |
|---|---:|---:|---:|---:|---:|---:|---:|
| **`mgr.cloud`** (`4C 7.4G`) | **`2.2% / 2.3%`** | `0.0 / 0.0 MB/s` (`0.00`) | `0.1 / 0.1 MB/s` (`0.00`) | — | `sm 17.1 MiB` / `mysqld 630.9 MiB` | `0` | `sm.log = 0 lines` |
| **`en1.cloud`** (`4C 15G`) | `42.9% / 46.9%` | `577.2 / 620.4 MB/s` (**`4.62 Gbps`**) | `540.5 / 639.2 MB/s` (**`4.32 Gbps`**) | `5.70 GiB` | `248.7 MiB` / `27.8 MiB` | **`0`** | `4,160 / 0` |
| **`en2.cloud`** (`4C 15G`) | `49.6% / 54.2%` | `613.9 / 644.7 MB/s` (**`4.91 Gbps`**) | `638.1 / 648.5 MB/s` (**`5.10 Gbps`**) | `4.78 GiB` | `365.5 MiB` / `67.6 MiB` | **`0`** | `3,415 / 0` |
| **`en3.cloud`** (`4C 15G`) | `39.8% / 46.1%` | `530.5 / 628.6 MB/s` (**`4.24 Gbps`**) | `507.4 / 641.3 MB/s` (**`4.06 Gbps`**) | `5.26 GiB` | `113.7 MiB` / `28.3 MiB` | **`0`** | `3,832 / 0` |
| **`en4.cloud`** (`4C 15G`) | `44.1% / 47.5%` | `570.5 / 622.0 MB/s` (**`4.56 Gbps`**) | `516.6 / 620.1 MB/s` (**`4.13 Gbps`**) | `5.84 GiB` | `48.9 MiB` / `31.9 MiB` | **`0`** | `4,025 / 0` |
| **`en5.cloud`** (`4C 15G`, client) | `64.4% / 70.4%` | `504.2 / 552.5 MB/s` (**`4.03 Gbps`**) | `483.4 / 531.3 MB/s` (**`3.87 Gbps`**) | — (`14.3 GiB` avail) | — | — | — |

#### 5-Minute Telemetry Timeline (`cpu%`, `RX/TX MB/s`, `EN RSS`, Cumulative COS Flushes)

| Host | `t = 5m` (`304s`) | `t = 10m` (`609s`) | `t = 15m` (`914s`) | `t = 20m` (`1219s`) | `t = 25m` (`1524s`) | `t = 29m` (`1768s`) |
|---|---|---|---|---|---|---|
| **`mgr`** | `2.1%`, `0.0/0.1 MB/s` | `2.1%`, `0.0/0.1 MB/s` | `2.1%`, `0.0/0.1 MB/s` | `2.2%`, `0.0/0.1 MB/s` | `2.2%`, `0.0/0.1 MB/s` | `2.2%`, `0.0/0.1 MB/s` |
| **`en1`** | `46.9%`, `599/639 MB/s`, `4.78 GiB`, `747` S3 | `40.8%`, `541/485 MB/s`, `4.66 GiB`, `1,236` S3 | `43.8%`, `543/575 MB/s`, `5.38 GiB`, `1,981` S3 | `44.0%`, `611/571 MB/s`, `5.55 GiB`, `2,736` S3 | `45.0%`, `613/596 MB/s`, `5.62 GiB`, `3,516` S3 | `38.0%`, `559/461 MB/s`, `5.02 GiB`, `4,079` S3 |
| **`en2`** | `54.2%`, `642/633 MB/s`, `3.88 GiB`, `565` S3 | `49.4%`, `614/649 MB/s`, `4.00 GiB`, `1,193` S3 | `48.9%`, `621/645 MB/s`, `4.40 GiB`, `1,821` S3 | `48.5%`, `598/644 MB/s`, `3.68 GiB`, `2,383` S3 | `48.0%`, `597/643 MB/s`, `3.70 GiB`, `2,897` S3 | `44.1%`, `553/644 MB/s`, `3.64 GiB`, `3,337` S3 |
| **`en3`** | `46.1%`, `629/641 MB/s`, `5.26 GiB`, `808` S3 | `40.9%`, `544/610 MB/s`, `4.87 GiB`, `1,624` S3 | `38.6%`, `485/477 MB/s`, `5.01 GiB`, `2,284` S3 | `38.5%`, `533/424 MB/s`, `5.01 GiB`, `2,873` S3 | `37.8%`, `532/410 MB/s`, `5.00 GiB`, `3,364` S3 | `34.0%`, `472/384 MB/s`, `4.79 GiB`, `3,757` S3 |
| **`en4`** | `46.3%`, `622/484 MB/s`, `4.77 GiB`, `664` S3 | `41.7%`, `564/430 MB/s`, `4.70 GiB`, `1,282` S3 | `41.7%`, `558/425 MB/s`, `5.20 GiB`, `1,802` S3 | `46.5%`, `608/620 MB/s`, `5.71 GiB`, `2,497` S3 | `46.8%`, `614/612 MB/s`, `5.75 GiB`, `3,300` S3 | `41.0%`, `522/535 MB/s`, `5.24 GiB`, `3,922` S3 |
| **`en5`** | `70.4%`, `553/531 MB/s` | `63.5%`, `502/481 MB/s` | `63.5%`, `497/476 MB/s` | `64.3%`, `511/489 MB/s` | `64.3%`, `511/489 MB/s` | `58.2%`, `452/433 MB/s` |

#### Per-Node Internal Prometheus Metrics (`:9811/metrics` & `:9812/metrics`)

| Node | Primary Append RPCs | EN `local` Avg (`max`) | EN `quorum` Avg (`max`) | EN `e2e` Avg (`max`) | `ack_timeouts` | `downstream_dropped` | Broker Produce RPCs (Avg) | Broker Fetch RPCs (Avg) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **`en1`** | `5,825,554` | `12.3 µs` (`13.5 ms`) | `312.9 µs` (`211.6 ms`) | `325.8 µs` (`211.6 ms`) | **`0`** | `4,904` | `3,049,356` (`848 µs`) | `2,924,340` (`3.24 ms`) |
| **`en2`** | `5,187,700` | `13.5 µs` (`10.4 ms`) | `642.9 µs` (`460.9 ms`) | `656.9 µs` (`460.9 ms`) | **`0`** | `1,909` | `4,553,543` (`3.79 ms`) | `1,862,032` (`4.87 ms`) |
| **`en3`** | `6,328,081` | `11.3 µs` (`6.5 ms`) | `277.0 µs` (`213.6 ms`) | `288.8 µs` (`213.6 ms`) | **`0`** | `1,148` | `2,067,786` (`3.55 ms`) | `2,063,723` (`3.96 ms`) |
| **`en4`** | `5,989,870` | `11.6 µs` (`15.5 ms`) | `291.5 µs` (`206.6 ms`) | `303.6 µs` (`206.6 ms`) | **`0`** | `1,288` | `3,242,245` (`1.27 ms`) | `2,695,826` (`3.43 ms`) |

#### Engineering Takeaways

1. **Sustained 5 Gbps full-duplex NIC saturation with >50% CPU & RAM headroom:** Across 30 full minutes, all four data-plane hosts sustained **`4.24–4.91 Gbps` RX and `4.06–5.10 Gbps` TX** (`en2` held **`98–102%`** of its nominal 5 Gbps NIC full-duplex, peaking at `648.5 MB/s` = `5.19 Gbps`), while `en5` drove **`7.90 Gbps` bidirectional** (`476.45 MB/s` Produce + `476.43 MB/s` live Consume = `952.88 MB/s` logical Kafka data) with zero consumer lag. EN+Broker CPU averaged just **`39.8–49.6%`** on 4 vCPUs and EN RSS held flat at **`3.6–5.8 GiB`** (`< 50%` of `12 GiB` `max_memory_bytes`).
2. **Extent sizing (`cache_extents = 4`, `max_extent_capacity = 64 MiB`) eliminated memory-budget & backpressure churn completely:** Compared to Section 10's `256 MiB` / `5 GiB` run (`40..62` epochs), hot streams cleanly filled full `64 MiB` extents (`avg 16,052` 4 KiB records/extent) with **`en_streams_backpressured = 0`** and **`en_ack_timeouts_total = 0`** across all four ENs for the entire 30 minutes (`ep 1..14` on hot, `1..5` on warm, `1..2` on idle; the few remaining epoch bumps were strictly brief `DownstreamSender` drops when `en2` hit its 5 Gbps wire ceiling).
3. **Rapid post-idle memory reclamation & clean multi-tier behavior:** Within seconds after the 30-minute run finished, `flushed_cache_ttl_secs = 30` evicted idle flushed extents and dropped `extent-node` RSS from `4.78–5.84 GiB` peak down to **`48.9–365.5 MiB`** (`lake-broker` `27.8–67.6 MiB`). Meanwhile, all 50 idle partitions stayed at `min_extent_capacity` and flushed `1,359` small (`~46 KiB`) extents to COS via `flush_interval_secs = 60` without disturbing hot partitions.
4. **Zero control-plane or object-store bottleneck:** `mgr.cloud` stayed flat at **`2.2%` CPU** (`stream-manager` `17.1 MiB` RSS, `mysqld` `630.9 MiB` RSS, **`0` SM log warnings/errors**), and the dedicated `s3-io` runtime uploaded **`15,440 / 15,440` (`100%`)** v4 SST extents to Tencent COS with **`0` upload errors** (`~8.6` extents/sec sustained).


[Return to the current performance qualification report](profiling-kafka-throughput.md)

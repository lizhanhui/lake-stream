# Profiling History & Optimization Progression

This archive preserves historical benchmark runs and milestone-by-milestone optimization logs that have been superseded by newer measurements. For the **latest results per scenario**, see [docs/testing/profiling.md](profiling.md).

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

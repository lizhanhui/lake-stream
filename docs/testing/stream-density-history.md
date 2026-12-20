# Stream density and capacity history

---

## Archived before the 2026-12-19 UTC qualification

Snapshot of [stream-density.md](stream-density.md) at `375b3ff`, retained verbatim below. Its dates, environment, measurements and references to the latest version are historical.

# Stream Density & Capacity Evaluation (`3 × 4C16G` Cluster)

This report evaluates how many concurrent streams a **3-node × `4C16G` (`4 vCPU`, `16 GiB RAM`)** Lake Stream `ExtentNode` cluster can sustainably serve across different `ExtentPolicy` profiles on **`v0.18.0`** — incorporating the heap-allocated interleaved 4 KiB **`SparseExtentIndex`** (replacing dense `mmap` `ExtentIndex`, cutting index memory **57×–134×** and eliminating per-extent VMAs), lock-free RAII **`ArenaBudget`** enforcement, and the 3-stage **`ExtentPolicy::enable_extent_pool`** heuristic.

Live 3-node measurements confirm that a `3 × 4C16G` cluster (`11 GiB/node` arena budget) now sustains:
- **`10,000` RF=3 / `15,000` RF=2** concurrent streams at `min_capacity = 1 MiB` (`173k` / `209k ops/s`, `1.9–3.1 GiB` physical RSS, **`92–120` VMAs**).
- **`25,000` RF=3** concurrent streams at `min_capacity = 256 KiB` with **zero throughput degradation (`171.4k ops/s`, `167.3 MB/s`)** and only **`86–95` VMAs** across **45,056 in-memory extents per node**.
- **`40,000` RF=3** concurrent streams (**120,000 replicas** across 3 nodes) at `min_capacity = 256 KiB` (`107.3k ops/s`, **`3.39–3.47 GiB` physical RSS**, **`91–93` VMAs**, exact `11.00 GiB` hard cap with `0 B` budget overshoot) — **~6.7×** higher density than the pre-`SparseExtentIndex` `6,000`-stream test.

---

## 1. Test Methodology & Simulated `3 × 4C16G` Environment

### Hardware & Resource Constraints
| Node | IP | Fault Domain | Applied Constraints (Simulating `4C16G`) | S3 Backend |
|---|---|---|---|---|
| **`en-tx1`** | `9.134.132.135` | `az-1` / `pg-1` | `taskset -c 0-3`, `worker_cores = [0,1,2,3]`, `max_memory_bytes = 11 GiB` (`11,811,160,064 B`) | Local Silo (`127.0.0.1:9000`) |
| **`en-tx2`** | `9.134.135.80` | `az-2` / `pg-1` | `taskset -c 0-3`, `worker_cores = [0,1,2,3]`, `max_memory_bytes = 11 GiB` (`11,811,160,064 B`) | Local Silo (`127.0.0.1:9100`) |
| **`en-tx3`** | `21.6.29.178` | `az-3` / `pg-1` | `taskset -c 0-3`, `worker_cores = [0,1,2,3]`, `max_memory_bytes = 11 GiB` (`11,811,160,064 B`) | Local Silo (`127.0.0.1:9000`) |

- Common `ExtentNode` config: `flushed_cache_ttl_secs = 60`, `s3_flush_concurrency = 4`, `downstream_conns_per_peer = 4`, `s3_compression = "none"`, `metrics_port = 9811`, fresh MySQL database (`mysql_max_connections = 64`) per experiment.
- Why `11 GiB` arena budget on `16 GiB` RAM: leaves `~5 GiB` per node for OS/kernel, jemalloc metadata, per-stream Rust structs & `SparseExtentIndex` (`~44 KiB` physical RSS per idle stream at `256 KiB` extent), `DownstreamPool` bounded buffers (`≤ 256 MiB` across 2 peers × 4 shards × `32 MiB`), `s3_flusher` encode buffers (`4 × max_extent`), and `S3ReadCache`.
- **Workload Driver (`examples/stream_density_bench.rs`):** Creates `DENSITY_STREAMS` S3 streams concurrently (`DENSITY_CREATE_WORKERS=32`, supporting both `DENSITY_MIN_EXTENT_MB` and sub-MiB `DENSITY_MIN_EXTENT_KB`) and drives all of them round-robin over **8 multiplexed `StreamClient` TCP connections per Primary ExtentNode** (`32` in-flight appends/conn, `1 KiB` payload) — modeling a realistic gateway/broker connection pool without client-side socket explosion.
- **Telemetry collected per run:** Prometheus `GET http://<node>:9811/metrics` (`en_memory_process_rss_bytes`, `en_memory_arena_active_bytes`, `en_memory_arena_pool_bytes`, `en_memory_arena_written_bytes`, `en_memory_budget_remaining_bytes`, `en_extents_total`, `en_streams_backpressured`, `en_s3_flushes_total`) + `/proc/<pid>/maps` VMA count.

---

## 2. Analytical Capacity Model (`v0.18.0` with `SparseExtentIndex`)

With safe cluster arena budget \(B_{\text{cluster}} = 3 \times 11\text{ GiB} = 33\text{ GiB}\):

\[
N_{\text{streams}} \approx \frac{B_{\text{cluster}}}{\text{RF} \times F_{\text{replica}}}
\]

where per-replica footprint \(F_{\text{replica}}\) depends on stream temperature and `ExtentPolicy`:
- **All-hot stream (at `max_capacity`, `enable_extent_pool = true`):** \((\text{cache} + 1) \times \text{max\_capacity}\)
- **Warm stream (at `min_capacity`, `enable_extent_pool = false` default heuristic):** **`1 × min_capacity`** (`0` standby pool bytes until `next_extent_capacity >= max_capacity`)
- **`SparseExtentIndex` overhead (heap-allocated, 0 `mmap` VMAs):** `16 B` per `4 KiB` byte-sparse anchor (`capacity / 256` bytes — **only `1 KiB`** for a `256 KiB` extent, **`4 KiB`** for `1 MiB`, **`32 KiB`** for `8 MiB`, **`1 MiB`** max for `256 MiB`).
- **Measured per-stream physical RSS (untouched `256 KiB` extent + `StreamInner` + `SparseExtentIndex` + `papaya` entry):** **`~44 KiB/stream`** (`1.62 GiB` RSS at `38,172` live active streams prior to write load).

Because `SparseExtentIndex` eliminates both per-extent `mmap` VMAs and multi-MiB dense indices, sub-MiB `min_capacity` (e.g., `256 KiB`) becomes practical for ultra-high-density multi-tenant clusters:
- `1 MiB` `min_capacity` @ `11 GiB/node`: up to `11,264` replicas/node (`~10,000` RF=3 / `~15,000` RF=2 with rollover headroom)
- `256 KiB` `min_capacity` @ `11 GiB/node`: up to `45,056` replicas/node (`~25,000–40,000` RF=3 / `~40,000–60,000` RF=2)

---

## 3. Live `v0.18.0` Measurements on `3 × 4C16G` (`SparseExtentIndex` + Heuristic Pool + `ArenaBudget`)

| Exp | Profile (`ExtentPolicy`) | RF | Streams Tested | Create Time | Measured Throughput (15s) | Latency (`avg / p99`) | Allocated Arena / Node (`active + pool`) | Extents / Node (`active / sealed / flushed`) | Physical RSS / Node | VMA Count (`maps`) |
|---|---|---:|---:|---:|---|---|---|---|---|---|
| **1** | **All-Hot** (`4 / 32 MiB`, `cache=2`, `pool=true`) | **2** | `180` | `0.27 s` | **`217,572 ops/s`** (`212.5 MB/s`), `0` errs | `3.5 ms / 20–25 ms` | `4.46–6.15 GiB` (`4.85–6.54 GiB` left) | `357–363` (`120a / 5–16s / 103–115f / 120p`) | **`1.69–2.03 GiB`** | **`164–197`** |
| **2** | **Warm** (`8 / 64 MiB`, `cache=2`, `pool=false`) | **3** | `600` | `1.02 s` | **`170,374 ops/s`** (`166.4 MB/s`) | `4.4 ms / 19–25 ms` | `5.41–5.42 GiB` (`5.58 GiB` left, `0 B` pool) | `693–694` (`600a / 0–4s / 90–94f`) | **`0.93–2.63 GiB`** | **`95–103`** |
| **3** | **High-Density** (`1 / 16 MiB`, `cache=2`, `pool=false`) | **3** | **`10,000`** | `31.9 s` | **`173,118 ops/s`** (`169.1 MB/s`) | `4.4 ms / 19–23 ms` | **`9.84–9.85 GiB`** (`1.15 GiB` left, `0 B` pool, `bp=0`) | `10,080–10,084` (`10,000a / 0s / 80–84f`) | **`1.90–3.06 GiB`** | **`92–95`** |
| **4** | **High-Density** (`1 / 16 MiB`, `cache=2`, `pool=false`) | **2** | **`15,000`** | `68.0 s` | **`209,073 ops/s`** (`204.2 MB/s`) | **`1.56 ms / 3.97 ms`** | **`11.00 GiB` exact** (`0 B` overshoot, `bp=0`) | `11,264` (`9,704–9,833a / 0–94s / 1,337–1,560f`) | **`2.01–3.09 GiB`** | **`103–120`** |
| **5** | **Ultra-High-Density** (`256 KiB / 16 MiB`, `cache=2`, `pool=false`) | **3** | **`25,000`** | `188.4 s` | **`171,358 ops/s`** (`167.3 MB/s`) | `4.4 ms / 17–27 ms` | **`11.00 GiB` exact** (`0 B` overshoot) | **`45,056`** (`24,969–24,981a / 17.1–17.7k s / 2.3–3.0k f`) | **`3.01–3.77 GiB`** | **`86–95`** |
| **6** | **Ultra-High-Density Ceiling** (`256 KiB / 16 MiB`, `cache=2`, `pool=false`) | **3** | **`40,000`** | `490.4 s` | **`107,334 ops/s`** (`104.8 MB/s`) | **`2.86 ms / 8.2–15.8 ms`** | **`11.00 GiB` exact** (`0 B` overshoot) | **`45,056`** (`37,636–37,658a / 5.1–5.3k s / 2.1–2.3k f`) | **`3.39–3.47 GiB`** | **`91–93`** |

### Skewed Multi-Tenant Workload (`10%` Busy / `40%` Warm / `50%` Almost-Idle, 30s)

Real multi-tenant streaming clusters rarely have uniform per-stream traffic. We tested a **3-tier skewed workload** (`DENSITY_SKEW=1`: **10% hot streams receiving 85% of writes**, **40% warm streams receiving 14%**, and **50% almost-idle streams receiving 1%**) with `enable_extent_pool = false` (`scale_factor = 4x`, `cache = 2`, `s3_flush_concurrency = 16`, `flush_interval_secs = 300`, 30s per run):

| Exp | Policy (`min / max`, `scale`) | RF | Streams (`Hot / Warm / Idle`) | Throughput (30s) | `errors` / `bp_sealed` | Avg / p99 | Allocated Arena / Node (`active + pool`) | Hot Pool Replicas (`p`) | Physical RSS / Node | S3 Flushed | VMA Count |
|---|---|---:|---|---|---|---|---|---|---|---|---|
| **S1** | `1 / 16 MiB`, `4x` | **3** | `1,000` (`100 / 400 / 500`) | **`150,334 ops/s`** (`146.8 MB/s`) | `1.26M`* / `2,304` | `4.8 ms / 25–204 ms` | **`3.38–5.87 GiB`** (`5.1–7.6 GiB` left) | `30–78` (`0.47–1.22 GiB`) | `1.55–3.83 GiB` | `971` | `132–168` |
| **S2** | `256 KiB / 16 MiB`, `4x` | **3** | `5,000` (`500 / 2,000 / 2,500`) | **`157,923 ops/s`** (`154.2 MB/s`) | `225k`* / `169k` | `4.3 ms / 17–42 ms` | `7.04–11.00 GiB` *(hot `16 MiB` hits cap)* | `148–231` (`2.31–3.61 GiB`) | `1.69–4.71 GiB` | `4,310` | `194–304` |
| **S3** | `256 KiB / 16 MiB`, `4x` | **2** | `10,000` (`1k / 4k / 5k`) | **`189,008 ops/s`** (`184.6 MB/s`) | **`0`** / `428k` *(after 20s)* | `4.0 ms / 18–44 ms` | `6.05–11.00 GiB` *(hot `16 MiB` hits cap)* | `47–209` (`0.73–3.27 GiB`) | `3.27–4.15 GiB` | `4,472` | `107–279` |
| **S4** | **`256 KiB / 4 MiB`, `4x`** | **2** | **`10,000`** (`1k / 4k / 5k`) | **`202,537 ops/s`** (`197.8 MB/s`) | **`0` / `0`** | **`3.8 ms / 18.8–23.6 ms`** | **`8.57–9.22 GiB`** (**`1.78–2.43 GiB` left!**) | **`602–726`** (`2.35–2.84 GiB`) | **`3.94–4.16 GiB`** | **`5,869`** | `192–417` |
| **S5** | **`256 KiB / 4 MiB`, `4x`** | **3** | **`10,000`** (`1k / 4k / 5k`) | **`167,970 ops/s`** (`164.0 MB/s`) | `139k`* / `36.8k` | **`4.3 ms / 17.2–24.4 ms`** | **`6.91–10.98 GiB`** (`0.02–4.09 GiB` left) | **`473–733`** (`1.85–2.86 GiB`) | **`2.77–5.15 GiB`** | **`5,096`** | `153–391` |

*\*In RF=3 runs, `errors` are non-fatal `EpochStale` responses from `HealReplica` epoch seals when slow-secondary forward channels saturate under `180k ops/s` bursts (because `stream_density_bench` keeps static initial epochs).*

**Key skew findings:**
- **Selective Stage-3 pool promotion works cleanly:** In **S4 (`10,000` RF=2, `256 KiB / 4 MiB`)**, out of `~6,667` replicas per node, **only the `602–726` hot replicas (`~10%`)** scaled to `4 MiB` and automatically engaged `extent_pool` (`2.35–2.84 GiB`), while the **`~6,000` warm+idle replicas (`90%`)** stayed compact at `256 KiB` with `0 B` standby pool — achieving **`202.5k ops/s` (`197.8 MB/s`), `0` errors, `0` backpressure seals, `5,869` S3 flushes, and `1.78–2.43 GiB/node` headroom remaining**!
- **Size `max_capacity` for the hot tier (`N_hot × RF / 3`), not the cold tier:** Comparing **S3 (`max=16 MiB`)** vs **S4 (`max=4 MiB`)** at `10,000` skewed RF=2 streams shows why capping `max_capacity` matters: with `max=16 MiB`, `~667` hot replicas/node quickly consume `>9.5 GiB` once they hit Stage 3 (`(cache + 1) × 16 MiB = 48 MiB` per hot replica), triggering `bp_sealed` backpressure after 20s; capping `max=4 MiB` cuts hot-stream steady footprint **4×** (`12 MiB` per hot replica), eliminating all backpressure (`bp_sealed = 0`) and lifting sustained throughput from `189k` to **`202.5k ops/s`**.
- **Rule of thumb for skewed `10%` hot / `40%` warm / `50%` idle sizing:**
  \[
  B_{\text{node}} \approx \frac{\text{RF}}{3} \Big[ N_{\text{hot}} \cdot (\text{cache} + 1) \cdot \text{max\_capacity} + (N_{\text{warm}} + N_{\text{idle}}) \cdot \text{min\_capacity} \Big]
  \]
  At `10,000` streams (`1,000` hot + `9,000` warm/idle) with `256 KiB / 4 MiB` (`cache=2`):
  - **RF=2:** `(667 × 12 MiB) + (6,000 × 0.25 MiB) ≈ 9.3 GiB/node` (measured: `8.57–9.22 GiB`, `0` backpressure)
  - **RF=3:** `(1,000 × 12 MiB) + (9,000 × 0.25 MiB) ≈ 13.9 GiB` peak / `~9–11 GiB` steady (measured: `6.91–10.98 GiB`, `168k ops/s`)

### Before (`mmap` `ExtentIndex` + Eager Pool) vs. After (`v0.18.0` `SparseExtentIndex` + Heuristic Pool + `ArenaBudget`)

| Metric (`3 × 4C16G`, `11 GiB/node` cap) | Legacy Baseline (`mmap` `ExtentIndex`, eager pool) | Intermediate (Heuristic pool, `mmap` `ExtentIndex`) | **`v0.18.0` (`SparseExtentIndex` + Heuristic + `ArenaBudget`)** | Improvement |
|---|---|---|---|---|
| **Max Verified RF=3 Streams** | `6,500` *(overshot `11 GiB` to `12.70 GiB`)* | `6,000` (`1 MiB` min, `5.86 GiB` alloc) | **`10,000`** (`1 MiB` min, `9.84 GiB`) / **`25,000`** (`256 KiB`, full `171k ops/s`) / **`40,000`** (`256 KiB`, `107k ops/s`) | **4×–6.7× more streams** |
| **Max Verified RF=2 Streams** | `180` (All-Hot) | ~`10,000–15,000` (projected) | **`15,000`** (`1 MiB` min, `209k ops/s`, `3.97 ms` p99) | Verified live @ `15k` (`1 MiB`) / `~40–60k` (`256 KiB`) |
| **VMA Count (`/proc/<pid>/maps`)** | `455–1,814` (at `7,002` extents) | `152–1,814` | **`86–120` VMAs flat** (even at **`45,056` extents/node!**) | **~20× fewer VMAs**, O(1) constant |
| **All-Hot `180` RF=2 Peak RSS** | `1.90–3.05 GiB` (`358–429` VMAs) | — | **`1.69–2.03 GiB`** (`164–197` VMAs) | **-33% peak RSS**, **>2× fewer VMAs** |
| **`ArenaBudget` Enforcement** | Overshot `11 GiB` cap (`12.70 GiB` at `6,500` streams) | — | **Exact `11.00 GiB` hard ceiling** (`11,264 × 1 MiB` / `45,056 × 256 KiB`, **`0 B` overshoot**) | Hard budget guarantee |

---

## 4. Key Architectural Findings (`v0.18.0`)

1. **Flat O(1) VMA footprint (`86–120` VMAs up to `45,056` extents/node):** Replacing per-extent `mmap` `ExtentIndex` with heap-allocated `SparseExtentIndex` completely eliminated `vm.max_map_count` pressure and page-table/TLB shootdowns. Even with **45,056 in-memory extents per node**, `/proc/<pid>/maps` stayed at **`86–95` VMAs** (compared to `1,814` VMAs at `7,002` extents previously).
2. **Flat 4-vCPU throughput from `600` to `25,000` concurrent RF=3 streams:** `170.4k ops/s` (`600` streams) → `173.1k ops/s` (`10,000` streams) → **`171.4k ops/s` (`25,000` streams)**, and **`209.1k ops/s` (`p99 3.97 ms`)** at **`15,000` RF=2 streams** — confirming zero per-stream task/scheduler or lock-contention overhead (`papaya` + `IdentityHasher` + `SparseExtentIndex`).
3. **Hard `ArenaBudget` enforcement eliminates memory overshoot:** In Exps 4, 5, and 6, `en_memory_arena_active_bytes` capped at **`11.00 GiB` exact** (`11,264 × 1 MiB` and `45,056 × 256 KiB`) with `0 B` overshoot while physical RSS remained **`2.01–3.77 GiB`** due to Linux demand paging and the `~44 KiB/stream` base footprint.
4. **New scaling bottlenecks beyond `25,000` streams (non-memory):**
   - **Time-based flush storms (`flush_interval_secs = 60`):** In Exp 5 (`25,000` streams) and Exp 6 (`40,000` streams), streams created >60s earlier crossed `flush_interval_secs` as soon as they received writes and sealed simultaneously (`17,744` sealed extents queued behind `s3_flush_concurrency = 4`), temporarily consuming the remaining rollover budget and causing `bp` backpressure (`171k → 107k ops/s` at `40,000` streams). For deployments with `>10,000` trickling S3 streams, raise `flush_interval_secs` (e.g., `300–600s`) and `s3_flush_concurrency` (e.g., `16–32`).
   - **Control-plane creation throughput:** Creating `40,000` streams with per-stream MySQL transactions + 3-way eager `RegisterExtent` took `490s` (`~82 streams/s` avg across 32 workers, `31.9s` / `~314 streams/s` for `10,000` streams), bounded by MySQL transaction commit fsync latency and table growth rather than `ExtentNode` RAM.
   - **RF=3 `DownstreamSender` quarantine under sustained `180k ops/s` burst:** Under 4-vCPU RF=3 saturation across the `1.15 Gbps` (`143.8 MB/s`) `tx1 ↔ tx2` single-flow link, occasional slow-secondary forward drops trigger proactive `HealReplica` epoch seals (which `examples/stream_density_bench.rs` logs as non-fatal `EpochStale` errors because it keeps static initial epochs; production clients and `confluent-kafka` refresh epochs transparently with `0` errors).

---

## 5. Updated Production Sizing Guide for `3 × 4C16G` (`v0.18.0`)

With `max_memory_bytes = 11 GiB/node`, `flushed_cache_ttl_secs = 60`, `SparseExtentIndex`, and default `enable_extent_pool = false`:

| Workload Profile | Recommended `ExtentPolicy` | **RF = 2** Sustainable Streams | **RF = 3** Sustainable Streams | Primary Bottleneck |
|---|---|---:|---:|---|
| **All-Hot (Latency-Critical)** | `4 / 32 MiB`, `cache=2`, `enable_extent_pool=true` | **~180–210** | **~115–130** | Arena RAM & 4-vCPU (`~180–220k ops/s`) |
| **Mixed (20% Hot / 80% Warm)** | `4 / 32 MiB`, `cache=2`, `enable_extent_pool=false` | **~1,200–1,500** | **~800–1,000** | Arena RAM |
| **Skewed Multi-Tenant (`10%` Hot / `40%` Warm / `50%` Idle)** | `256 KiB / 4 MiB`, `scale=4x`, `cache=2`, `enable_extent_pool=false` | **~10,000–12,000** *(verified `10k`, `0` errs/`0` bp)* | **~7,500–10,000** *(verified `10k` @ `168k ops/s`)* | Hot-tier `max_capacity` RAM (`(cache+1) × max`) |
| **Warm / Moderate** | `8 / 64 MiB`, `cache=2`, `enable_extent_pool=false` | **~1,500–2,000** | **~1,000–1,350** | Arena RAM |
| **High-Density (`1 MiB` min)** | `1 / 16 MiB`, `cache=2`, `enable_extent_pool=false` | **~15,000** *(verified)* | **~10,000** *(verified)* | Arena budget (`11 GiB / 1 MiB = 11,264` replicas/node) |
| **Ultra-High-Density (`256 KiB` min)** | `256 KiB / 16 MiB`, `cache=2`, `enable_extent_pool=false` | **~40,000–60,000** | **~25,000–40,000** *(verified)* | S3 flush rate (`flush_interval_secs`, `s3_flush_concurrency`) & MySQL create rate |

> **Tip for `>10,000` trickling S3 streams:** Use `min_capacity = 256 KiB` (or `512 KiB`), keep `enable_extent_pool = false` (default), raise `s3_flush_concurrency` (`16–32`), and increase `flush_interval_secs` (`300–600s`) so periodic time-based S3 flushes stay smooth and avoid synchronized rollover spikes.

---

## 6. Reproducing These Experiments

```bash
# Build release binary
CARGO_TARGET_DIR=/data/repo/lake-stream/target cargo build --release --example stream_density_bench

# High-density 10,000 RF=3 streams (1 MiB min_capacity)
STREAM_MANAGER_ADDR=9.134.132.135:9800 \
  DENSITY_PREFIX=v018-10k DENSITY_STREAMS=10000 DENSITY_RF=3 \
  DENSITY_MIN_EXTENT_MB=1 DENSITY_MAX_EXTENT_MB=16 DENSITY_CACHE_EXTENTS=2 \
  DENSITY_EXTENT_POOL=0 DENSITY_CREATE_WORKERS=32 \
  DENSITY_CONNS_PER_NODE=8 DENSITY_IN_FLIGHT_PER_CONN=32 DENSITY_DURATION_SECS=15 \
  ./target/release/examples/stream_density_bench

# Ultra-high-density 25,000–40,000 RF=3 streams (256 KiB min_capacity, SparseExtentIndex)
STREAM_MANAGER_ADDR=9.134.132.135:9800 \
  DENSITY_PREFIX=v018-25k DENSITY_STREAMS=25000 DENSITY_RF=3 \
  DENSITY_MIN_EXTENT_KB=256 DENSITY_MAX_EXTENT_MB=16 DENSITY_CACHE_EXTENTS=2 \
  DENSITY_EXTENT_POOL=0 DENSITY_CREATE_WORKERS=32 \
  DENSITY_CONNS_PER_NODE=8 DENSITY_IN_FLIGHT_PER_CONN=32 DENSITY_DURATION_SECS=15 \
  ./target/release/examples/stream_density_bench

# Skewed 10,000-stream multi-tenant workload (10% hot/85%, 40% warm/14%, 50% idle/1%)
STREAM_MANAGER_ADDR=9.134.132.135:9800 \
  DENSITY_PREFIX=v018-skew10k DENSITY_STREAMS=10000 DENSITY_RF=2 \
  DENSITY_MIN_EXTENT_KB=256 DENSITY_MAX_EXTENT_MB=4 DENSITY_SCALE_FACTOR=4 \
  DENSITY_CACHE_EXTENTS=2 DENSITY_EXTENT_POOL=0 DENSITY_SKEW=1 \
  DENSITY_HOT_PCT=10 DENSITY_WARM_PCT=40 DENSITY_HOT_TRAFFIC_PCT=85 DENSITY_WARM_TRAFFIC_PCT=14 \
  DENSITY_CREATE_WORKERS=32 DENSITY_CONNS_PER_NODE=8 DENSITY_IN_FLIGHT_PER_CONN=32 \
  DENSITY_DURATION_SECS=30 ./target/release/examples/stream_density_bench

# Inspect per-node arena vs RSS & VMA metrics
curl -s http://9.134.132.135:9811/metrics | grep -E '^(en_memory_|en_extents_total|en_streams_)'
wc -l /proc/$(pgrep -x extent-node)/maps
```

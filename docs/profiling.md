# Lake Stream Performance Profile (Latest Results)

This document summarizes the **most recent benchmark results for each scenario** (latest regression & optimization run on **`v0.17.0` / `f31a094`**, featuring universal 16-byte variable-stride `RecordBatch` framing, per-stream `TimestampType` (`LogAppendTime` / `CreateTime`), interleaved 4 KiB byte-sparse dual `SparseExtentIndex`, fused single-pass `append_entries_batch_prevalidated`, `128 KiB` `FramedRead` codec buffers, lock-free coalesced payload packing, RocksDB-style v4 SST S3 extents, graceful `IsolateNode`, and proactive Primary `HealReplica` `0x1D`). For historical optimization progression, earlier baselines (`b4480d8`, `b2da499`, `ae64d4b`, `9dbc2c4`, `e1f0f2e`, `fb5e355`), and root-cause analyses, see [docs/profiling-history.md](profiling-history.md).

---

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
- **Zero global `Mutex`es on append, forward, watermark, or read hot paths:** `streams`, `replicas`, `forward_quarantine`, and `sealed_epochs` are all lock-free `papaya::HashMap<StreamId, ..., IdentityBuildHasher>` (with Fibonacci multiply `0x9E37_79B9_7F4A_7C15`).
- `Extent::append_entry`, `append_entries_batch_prevalidated` (fused copy + inline `LogAppendTime` stamp + register-cached interleaved `SparseExtentIndex` batch commit), `Stream::next_timestamp_ms` (`fetch_max`), `Stream::timestamp_type` (`AtomicU8`), `lookup_entry_floor`, `lookup_timestamp_in_range` (`O(log S)` when `ts_monotonic`), `AckQueue::enqueue`, `ArenaBudget` (allocation/drop only), and `DownstreamSender::try_send` (`4,096` frames / `32 MiB` per shard) are lock-free.
- `StreamClient::writer_task` records live coalesced slots into a zero-alloc `u64` bitmask under `inner.pending.lock()` and packs all payload bytes lock-free; `FramedRead` uses `128 KiB` codec buffers to decode 16×4 KiB auto-coalesced batches without `BytesMut::reserve_inner` memmove churn.
- Cold-path quorum seal gating (`PendingSealBarrier`) adds a single predicted-false `pending_seals.is_empty()` branch on the watermark reader; eager `RegisterExtent` clears `FLAG_INIT_FORWARD` on the initial extent of every epoch; proactive `HealReplica` detection runs strictly off the hot path.

---

## 2. In-Process Micro-Benchmarks & Loopback End-to-End (`tx1`)

### Micro-Benchmarks (`store_append_single` @ `9a01e1b`, `hasher` @ `fb5e355`)

| Benchmark | Payload / Case | Latency (Median) | Throughput | Notes vs. `b4480d8` |
|-----------|----------------|-----------------:|-----------:|---------------------|
| `store_append_single` (`handle_frame`, RF=1) | **64 B** | **`1.68 µs`** | `36.31 MiB/s` | **-1.2% faster** (`1.70 µs`) |
| `store_append_single` (`handle_frame`, RF=1) | **256 B** | **`1.71 µs`** | `142.69 MiB/s` | **Parity** (`1.71 µs`) |
| `store_append_single` (`handle_frame`, RF=1) | **1 KiB** | **`2.00 µs`** | `489.34 MiB/s` | **-1.5% faster** (`2.03 µs`) |
| `store_append_single` (`handle_frame`, RF=1) | **4 KiB** | **`3.53 µs`** | `1.08 GiB/s` | **-2.0% faster** (`3.60 µs`) |
| `hasher_lookup` (Identity vs SipHash) | `StreamId` lookup | **`12.8–12.9 ns`** | vs `23.2–23.5 ns` (SipHash) | Unchanged |

### Loopback End-to-End (`RF=2`, `StorageClass::Memory`, `0` errors / `0` reconnects)

| Benchmark | Payload | Commit | Duration | Active Avg / Steady | Peak | Avg | p99 | p99.9 | Steady Max |
|-----------|---------|--------|----------|---------------------|------|-----|-----|-------|------------|
| `pipeline_append` (`4×16`) | **1 KiB** | **`f31a094`** | 15s | **`370,158 ops/s`** (`361.5 MB/s` steady) | **`373.5k`** (`364.8 MB/s`) | **`156–159 µs`** steady | **`245–249 µs`** steady | **`283–288 µs`** | **`426–473 µs`** (`1.4 ms` overall) |
| `pipeline_append` (`4×16`) | **4 KiB** | **`f31a094`** | 20s | **`184,158 ops/s`** (`719.4 MB/s` steady) | **`185.0k`** (`722.8 MB/s`) | **`331–333 µs`** steady | **`450–461 µs`** steady | **`496–515 µs`** | **`847–970 µs`** |
| `concurrent_multi_stream` (`8×4`, `pipe=2`) | **1 KiB** | **`9a01e1b`** | 15s | **`188,213 ops/s`** (`183.8 MB/s` active) | **`194.8k`** (`190.2 MB/s`) | `337 µs` | **`556 µs`** | **`1.3 ms`** | `0.96–3.4 ms` |
| `concurrent_multi_stream` (`32×4`, `pipe=2`) | **1 KiB** | **`9a01e1b`** | 15s | **`287,640 ops/s`** (`280.9 MB/s` active) | **`297.2k`** (`290.3 MB/s`) | **`886 µs`** | **`2.0 ms`** | **`3.0 ms`** | `3.7–7.0 ms` |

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

1. **SLA Failover Suite (`v0.17.0` / `9a01e1b`, `RF={2, 3}`, v4 SST + `lz4`):** See [docs/sla.md](sla.md) (**10 / 10 PASS**, **`21–30 ms`** active Primary failover, **`27–34 ms`** `RF=2` Secondary crash/restart failover via Primary-driven `HealReplica` `0x1D`, **`0 ms`** `RF=3` Secondary outage pause, **`0` client write errors** across every active scenario, **`0` missing ACKed records (`RPO = 0`)** across `180,939` ACKed records, `62 / 62` v4 SST extents flushed to Silo).
2. **Full ChaosBlade Fault-Injection Suite (`v0.17.0` / `f31a094`):** See [docs/chaos-testing.md](chaos-testing.md) (**20 / 20 PASS** across `D1`–`D5`, `P1`–`P3`, `F1`–`F3`, `C1`–`C3`, `K1`–`K3`, `S1`, `M1`, `R1` — `12,703,338 / 12,703,338` ACKed records verified with `0` missing, `0` corrupt, `0` gaps).

---

## 6. Kafka Single-Partition Produce / Consume Benchmark (`kafka_cluster`, `confluent-kafka`, `tx1` Loopback)

Executed with `benches/kafka_cluster.rs` using **`confluent-kafka` `1.1.0`** (`AdminClient`, `KafkaProducer<Vec<u8>, Vec<u8>>` with `ByteArraySerializer`, `KafkaConsumer<Bytes, Bytes>` with zero-copy `BytesDeserializer`) on **`v0.17.0` (`40da075+`)** against a local `lake-broker` + `StreamManager` + 2 `ExtentNode` cluster (`RF=2`, `StorageClass::Memory`, `1 KiB` record value, `acks=all`, `enable.idempotence=false`, `linger.ms=0`, `max.in.flight.requests.per.connection=16`, `fetch.max.bytes=1 MiB`, `fetch.min.bytes=1`, `fetch.max.wait.ms=50`, `max.poll.records=4096`, 15s per case). Producers drive async pipelined `send_with_callback` bounded by `BENCH_PIPELINE`; live-tailing consumers measure monotonic end-to-end (`produce → consume`) latency via an embedded 16-byte payload header (`LSKB` + `run_id` + `sent_ns`).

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

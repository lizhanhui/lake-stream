# Distributed Broker KV — Performance & Profiling Report

**Complete · 2026-12-24 UTC+8 · `v0.28.0` (`e361279`).** Measures and profiles the partition KV data plane (`broker-kv` -> `partition-server` -> SlateDB + `slatedb-wal` -> LakeStream `JournalS3` / `S3`) across a real 3-host Linux cluster and single-host loopback harnesses.

[Partition layer plan](../plan/partition-layer.md) · [Broker KV README](../../components/broker-kv/README.md) · [SlateDB WAL README](../../components/slatedb-wal/README.md) · [Kafka cluster matrix](profiling-kafka-throughput.md) · [MQTT cluster report](profiling-mqtt.md)

## 1. Test Topologies

### A. 3-Host Cluster (`examples/kv_cluster_bench.rs`)

> *Note:* `examples/kv_cluster_bench.rs` is a low-level standalone storage micro-benchmark harness. Production clusters always run `PartitionServer` embedded inside `lake-broker` via flat `[partition]` and PM-managed `[[tables]]` with automatic enrollment.

| Role | Host | IP | Specs | Services |
| --- | --- | --- | --- | --- |
| Node 1 + Driver | `tx1` (`VM-132-135-tencentos`) | `9.134.132.135` | 16 vCPU, Xeon Platinum 8255C | SM (Raft 1), EN (`az-1`), PM (Raft 1), PS 1 (Ranges `1, 4`), bench driver |
| Node 2 | `tx2` (`root@tx2.dev`) | `9.134.135.80` | 8 vCPU, `/data` 49 GiB | SM (Raft 2), EN (`az-2`), PM (Raft 2), PS 2 (Ranges `2, 5`) |
| Node 3 | `tx3` (`root@tx3.dev`) | `21.6.29.178` | 8 vCPU, `/data` 49 GiB | SM (Raft 3), EN (`az-3`), PM (Raft 3), PS 3 (Ranges `3, 6`) |

- Inter-host ICMP RTT from `tx1`: **`0.447 ms`** avg to `tx2`, **`0.199 ms`** avg to `tx3`.
- Replication factor: **RF=3** across `az-1`, `az-2`, `az-3` (quorum across physical hosts).
- Extent Node journals: 256 MiB ring per host on `/data` with `journal_io_depth = 32`, `journal_direct_io = true`.
- Partition Server settings: 6 ordered non-overlapping ranges (`r000/`..`r005/`), `concurrency = 512`, `wal_in_flight = 1`, FlatBuffers + HMAC-SHA256 over full-duplex multiplexed TCP lanes (`POOL_LANES = 4`).
- Driver on `tx1` runs as a pure routed client (all calls traverse TCP; calls to `tx2`/`tx3` cross physical NICs). Every run recorded **0.00% errors**, **0 retries**, and **0 warm PM map refreshes**.

### B. Single-Host Loopback Harnesses

- **`benches/distributed_kv.rs`:** Self-contained 1-SM (Raft) + RF ExtentNodes + 1-PM (Raft) + 2 PS hosts + 4 ranges on `tx1` (`127.0.0.1`), used for before/after optimization comparisons and `StorageClass::S3` vs. `JournalS3` sweeps.
- **`examples/mqtt_retained_bench.rs`:** 2 unified `lake-broker` pods (MQTT + embedded PS) + 3 ranges + RF=2 `JournalS3` on `tx1`, separating client-visible MQTT latency from PartitionServer `await_durable`.

---

## 2. 3-Host Cluster Results (`RF=3`, 6 Ranges, 1 KiB Default)

### Single-Thread & Cross-Host Fan-Out (`concurrency=8` suite)

| Workload | `JournalS3` ops/s | `JournalS3` p50 ms | `JournalS3` p99 ms | `S3` ops/s | `S3` p50 ms | `S3` p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `put` `tx1` TCP (1-thread) | 151.8* | 5.163 | 24.639 | **1,718.0** | **0.579** | **0.663** |
| `put` `tx2` remote (1-thread) | 361.1 | 2.587 | 4.879 | **1,155.3** | **0.853** | **1.119** |
| `put` `tx3` remote (1-thread) | 353.1 | 2.705 | 4.479 | **1,362.9** | **0.729** | **0.832** |
| `get` `tx1` TCP (1-thread) | 8,165.5 | 0.119 | 0.158 | **8,161.6** | **0.120** | **0.151** |
| `get` `tx2` remote (1-thread) | 4,098.8 | 0.239 | 0.318 | **4,331.2** | **0.226** | **0.301** |
| `get` `tx3` remote (1-thread) | 4,706.2 | 0.209 | 0.251 | **4,430.5** | **0.221** | **0.290** |
| `multi_get` 18-key 3-host fanout | 2,171.5 | 0.448 | 0.585 | **2,199.8** | **0.442** | **0.562** |
| `cas` `tx2` remote (1-thread) | 364.9 | 2.475 | 4.903 | **1,134.8** | **0.879** | **1.043** |
| `scan` 1-range `tx2` (64 keys) | 470.4 | 2.095 | 2.473 | **484.9** | **2.026** | **2.495** |
| `scan` all 6 ranges 3-host (384 keys) | 121.0 | 8.207 | 8.895 | **121.0** | **8.199** | **9.039** |

*\*In `JournalS3` mode, ranges whose primary ExtentNode was placed on `tx1`'s `/data` disk observed higher sync latency (`await_durable_avg = 7.40–8.12 ms`) than primaries on `tx2`/`tx3` (`2.62–3.03 ms`).*

### Payload Size Sweep (`tx2` Remote `put`, 1-Thread, RF=3 `JournalS3`)

| Payload Size | ops/s | MiB/s | p50 ms | p95 ms | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| 256 B | 382.4 | 0.09 | 2.457 | 3.655 | 4.463 |
| 1 KiB | 369.2 | 0.36 | 2.585 | 3.385 | 4.391 |
| 16 KiB | 267.2 | 4.18 | 3.369 | 4.879 | 6.035 |
| 64 KiB | 188.2 | 11.76 | 5.111 | 6.083 | 7.955 |
| 128 KiB | 122.2 | 15.27 | 7.543 | 9.471 | 29.039 |

### Multi-Worker Concurrency Scaling (`8w → 128w`, RF=3, 3 Hosts / 6 Ranges)

| Workload | `JournalS3` ops/s | `JournalS3` MiB/s | `JournalS3` p50 / p99 ms | `S3` ops/s | `S3` MiB/s | `S3` p50 / p99 ms |
| --- | ---: | ---: | --- | ---: | ---: | --- |
| `concurrent put` (8w, 6r) | 1,199.1 | 1.17 | 4.339 / 26.335 | **9,129.5** | 8.92 | **0.824 / 1.516** |
| `concurrent put` (32w, 6r) | 3,576.2 | 3.49 | 6.603 / 32.111 | — | — | — |
| `concurrent put` (64w, 6r) | 5,721.2 | 5.59 | 7.731 / 34.047 | **37,546.0** | 36.67 | **1.638 / 2.715** |
| `concurrent put` (128w, 6r) | **13,029.3** | 12.72 | 7.547 / 30.367 | **56,719.1** | 55.39 | **2.157 / 3.527** |
| `hot-range put tx2` (8w) | 1,719.7 | 1.68 | 4.555 / 6.119 | **6,465.7** | 6.31 | **1.165 / 1.786** |
| `hot-range put tx2` (32w) | 5,861.7 | 5.72 | 4.967 / 7.587 | — | — | — |
| `hot-range put tx2` (64w) | 11,477.1 | 11.21 | 5.203 / 9.479 | **29,534.4** | 28.84 | **1.991 / 2.889** |
| `hot-range put tx2` (128w) | **20,240.9** | 19.77 | 6.155 / 8.927 | **44,661.9** | 43.62 | **2.699 / 4.091** |
| `concurrent 80/20 R/W` (8w) | 4,910.0 | 4.79 | 0.238 / 16.607 | **20,468.7** | 19.99 | **0.273 / 1.192** |
| `concurrent 80/20 R/W` (32w) | 15,750.5 | 15.38 | 0.340 / 26.191 | — | — | — |
| `concurrent 80/20 R/W` (64w) | 28,583.2 | 27.91 | 0.418 / 22.655 | **95,998.9** | 93.75 | **0.471 / 2.018** |
| `concurrent 80/20 R/W` (128w) | **58,660.1** | 57.29 | 0.494 / 18.207 | **139,362.9** | 136.10 | **0.660 / 2.705** |

### Per-Host PartitionServer `await_durable` Telemetry (End of 3-Host Run)

| Host / Range | `JournalS3` Writes | `JournalS3` `await_durable` avg / max | `S3` Writes | `S3` `await_durable` avg / max |
| --- | ---: | --- | ---: | --- |
| `tx1` PS 1 · Range 1 | 6,665 | 7.402 ms / 67.704 ms | 78,375 | 0.559 ms / 2.088 ms |
| `tx1` PS 1 · Range 4 | 6,162 | 3.027 ms / 8.103 ms | 77,855 | 0.734 ms / 6.710 ms |
| `tx2` PS 2 · Range 2 | 32,713 | 2.620 ms / 48.696 ms | 104,437 | 0.730 ms / 4.760 ms |
| `tx2` PS 2 · Range 5 | 6,161 | 8.121 ms / 62.481 ms | 77,857 | 0.646 ms / 6.366 ms |
| `tx3` PS 3 · Range 3 | 6,662 | 2.867 ms / 7.991 ms | 78,347 | 0.741 ms / 7.392 ms |
| `tx3` PS 3 · Range 6 | 6,160 | 2.615 ms / 28.335 ms | 77,853 | 0.571 ms / 3.122 ms |

---

## 3. Data-Plane Optimization Impact (`3868bc8`)

Measured on `benches/distributed_kv.rs` (2 PS hosts, 4 ranges, RF=2 `JournalS3`, 1 KiB values) before vs. after commit `3868bc8` (zero-linger `PartitionStore` group commit, lock-free `DurabilityLevel::Remote` reads, full-duplex multiplexed PS TCP lanes, parallel cross-range `multi_get`, coalesced framing, and precomputed HMAC templates):

| Workload | Before (`7594bc3`) | After (`3868bc8`) | Gain |
| --- | --- | --- | --- |
| `multi_get` 16-key cross-range | 2,734.9 ops/s (p50 0.354 ms) | **3,959.0 ops/s (p50 0.249 ms)** | **1.45× ops/s, 1.42× lower p50** |
| `concurrent 80/20 R/W` (8w) | 2,814.1 ops/s (p50 1.579 ms) | **6,435.5 ops/s (p50 0.103 ms)** | **2.29× ops/s, 15.3× lower p50** |
| `hot-range put` (8w -> range 1) | 417.6 ops/s (p50 17.823 ms) | **1,509.2 ops/s (p50 4.555 ms)** | **3.61× ops/s, 3.91× lower p50** |
| `concurrent put` (32w, 4r) | 1,334.4 ops/s* (p50 20.239 ms) | **4,612.0 ops/s (p50 6.155 ms)** | **3.46× ops/s, 3.29× lower p50** |
| `concurrent 80/20 R/W` (32w) | 6,124.0 ops/s* (p99 62.399 ms) | **21,206.5 ops/s (p50 0.169 ms, p99 12.039 ms)** | **3.46× ops/s, 5.18× lower p99** |
| `hot-range put` (32w -> range 1) | 1,534.6 ops/s* (p50 19.983 ms) | **6,086.2 ops/s (p50 4.747 ms)** | **14.6× vs. baseline** |
| `concurrent 80/20 R/W` (64w) | — | **31,654.2 ops/s (p50 0.310 ms)** | — |
| `hot-range put` (64w -> range 1) | — | **8,423.6 ops/s (p50 7.123 ms)** | **20.2× vs. baseline** |

*\*Measured after releasing the range mutex across `await_durable()` but before `PartitionStore` group-commit coalescing (when throughput was capped by `LakeWal`'s 5-entry per-producer sequence window).*

### Loopback `StorageClass::S3` Comparison (`benches/distributed_kv.rs`, 2 PS hosts, 4 ranges, 1 KiB)

| Workload | `JournalS3` (RF=2) | `S3` (RF=2) | `S3` (RF=3) |
| --- | ---: | ---: | ---: |
| `put` local / remote (1-thread) | 368 / 441 ops/s (p50 2.36 / 2.07 ms) | **4,704 / 3,483 ops/s (p50 0.212 / 0.286 ms)** | — |
| `get` local / remote (1-thread) | 169,120 / 9,716 ops/s (p50 0.005 / 0.099 ms) | **170,464 / 9,100 ops/s (p50 0.005 / 0.107 ms)** | — |
| `concurrent put` (32w, 4r) | 4,612 ops/s (p50 6.16 ms) | **49,962 ops/s (p50 0.611 ms, p99 1.17 ms)** | **53,289 ops/s (p50 0.580 ms, p99 0.98 ms)** |
| `concurrent 80/20 R/W` (32w) | 21,207 ops/s (p50 0.169 ms) | **109,917 ops/s (p50 0.236 ms, p99 1.18 ms)** | **112,022 ops/s (p50 0.232 ms, p99 1.17 ms)** |
| `hot-range put` (32w -> range 1) | 6,086 ops/s (p50 4.75 ms) | **41,800 ops/s (p50 0.688 ms, p99 1.09 ms)** | **42,787 ops/s (p50 0.658 ms, p99 1.05 ms)** |
| `concurrent put` (64w, 4r) | 7,324 ops/s (p50 8.38 ms) | **70,408 ops/s (p50 0.877 ms, p99 1.56 ms)** | — |
| `concurrent 80/20 R/W` (64w) | 31,654 ops/s (p50 0.310 ms) | **124,163 ops/s (p50 0.377 ms, p99 2.20 ms)** | — |
| `hot-range put` (64w -> range 1) | 8,424 ops/s (p50 7.12 ms) | **64,324 ops/s (p50 0.945 ms, p99 1.42 ms)** | — |

> **Durability note:** `StorageClass::S3` acknowledges once a write reaches quorum ExtentNode RAM replicas (with asynchronous S3 flush); it is volatile against simultaneous power loss of all replicas. `StorageClass::JournalS3` additionally syncs the primary local disk journal before acknowledging.

---

## 4. End-to-End MQTT Retained Benchmark (`examples/mqtt_retained_bench.rs`)

2 unified `lake-broker` nodes, 3 ranges, RF=2 `JournalS3`, 0.00% errors, **0** warm PM refreshes, **0** idle-shard L0 flushes:

| Workload | Ops | ops/s | p50 ms | p95 ms | p99 ms | p99.9 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Local QoS 1 retained `PUBLISH` (1 KiB) | 300 | 267.4 | 2.713 | 6.439 | 26.239 | 28.927 |
| Remote QoS 1 retained `PUBLISH` (1 KiB) | 300 | 239.6 | 2.887 | 7.263 | 32.111 | 37.343 |
| Exact `SUBSCRIBE` local (1 KiB) | 200 | 10,908.6 | 0.090 | 0.108 | 0.128 | 0.168 |
| Exact `SUBSCRIBE` remote (1 KiB) | 200 | 6,413.3 | 0.149 | 0.182 | 0.216 | 0.280 |
| Wildcard `SUBSCRIBE` `factory/+/temp` (32 topics) | 50 | 950.2 | 1.028 | 1.143 | 1.385 | 1.385 |
| Wildcard `SUBSCRIBE` `factory/#` (parent + 33 topics) | 50 | 921.2 | 1.070 | 1.186 | 1.355 | 1.355 |
| Churn replace + delete (1 KiB) | 200 | 311.0 | 2.761 | 5.979 | 7.715 | 24.751 |
| Hot topic 4-way contention (1 KiB) | 300 | 387.2 | 9.471 | 14.655 | 21.375 | 24.895 |
| Remote QoS 1 `PUBLISH` (64 KiB) | 50 | 185.0 | 5.143 | 8.075 | 8.639 | 8.639 |
| Remote QoS 1 `PUBLISH` (128 KiB) | 50 | 142.8 | 6.951 | 9.087 | 9.975 | 9.975 |

Separated PartitionServer `await_durable`: **2.795 ms avg** (Range 1) / **2.879 ms avg** (Range 2), showing broker/MQTT/RPC overhead is **~0.17 ms** at p50 while WAL durability accounts for nearly all QoS 1 retained write latency.

---

## 5. CPU Profile (`perf record` on `tx2` PartitionServer)

Collected on `tx2` (`kv_cluster_bench server`, 8 vCPU Xeon Platinum 8255C) with `perf record -F 99 -g --call-graph dwarf` over 10 s sustained 64-worker RF=3 `StorageClass::S3` runs:

- **`profile_put` (64w, 10 s):** **292,011 ops** (**29,167.4 ops/s**, 28.48 MiB/s, p50 1.783 ms, p99 10.887 ms, 0.00% err)
- **`profile_rw` (64w, 10 s, 80/20 R/W):** **688,783 ops** (**68,843.5 ops/s**, 67.23 MiB/s, p50 0.436 ms, p99 6.779 ms, 0.00% err)

### Top Self-CPU Hotspots (`tx2` PartitionServer)

| Symbol | `profile_put` | `profile_rw` | Call Path / Root Cause |
| --- | ---: | ---: | --- |
| `sha2::sha256::soft::unroll::compress` | **14.46%** | **10.59%** | Pure-Rust scalar SHA-256 used in `partition_api::rpc::Auth` (`receive_request` / `frame_raw` HMAC-SHA256) and `partition_server::codec::prepare` (idempotency receipt digest) |
| `[kernel] try_to_wake_up` / `futex_wake` via `parking_lot::Condvar::notify_one_slow` | **6.49%** | **6.75%** | Per-request `tokio::spawn` task handoffs inside `PartitionServer::handle` and SlateDB/Tokio scheduler wakeups |
| `libc::__memmove_avx_unaligned_erms` | **4.85%** | **6.31%** | Request/reply framing copies and SlateDB MemTable buffer copies (`slatedb::utils::clamp_allocated_size_bytes`) |
| `[kernel] finish_task_switch` | **3.99%** | — | Context-switch overhead under high per-request task spawning |

### Prioritized Optimization Candidates & Follow-Up Pass Results

Two follow-up optimization passes were implemented and re-profiled on the exact same 3-host cluster (`tx1`/`tx2`/`tx3`, RF=3, 6 ranges):
1. **Pass 1 (`0ca65eb`) — Hardware AVX2 SHA-256/HMAC + inline `Get` + coalesced TCP I/O:** Replaced scalar `sha2` with `ring::hmac` / `ring::digest::SHA256`, inlined `Operation::Get` on `PartitionServer::handle`, added 64 KiB `BufReader`s, and added zero-linger frame coalescing in writer loops.
2. **Pass 2 — Zero-copy frame assembly & payload slicing:** Pre-sized `FlatBufferBuilder` with >=128 B leading headroom, collapsed `(buf, head)` in-place to write the 36-byte `[len][hmac]` prefix at `buf[head - 36..head]` returning `Bytes::slice(head - 36..)` with zero `to_vec()`/`frame_raw` copy, zero-copy direct single-frame socket writes, and zero-copy `Bytes::slice_ref` payload decoding for dominant single-value frames (`slice.len() * 2 >= buf.len()`).

#### 3-Host Progression Across Passes (`RF=3`, `StorageClass::S3`, 6 Ranges)

| Metric | Baseline (`cccf221`) | Pass 1 (`0ca65eb`) | Pass 2 (Zero-Copy) | Total Delta |
| --- | ---: | ---: | ---: | --- |
| `get` `tx1` TCP / `tx3` remote (1-thread) | 8,162 / 4,431 ops/s | 9,301 / 4,796 ops/s | **9,106 / 4,966 ops/s** (p50 0.107 / 0.198 ms) | **+11.6% / +12.1%** |
| `multi_get` 18-key 3-host fanout | 2,200 ops/s (p50 0.442 ms) | 2,768 ops/s (p50 0.358 ms) | **2,813 ops/s (p50 0.352 ms)** | **+27.9% ops/s, -20.4% p50** |
| `scan` 1-range `tx2` (64 keys) | 485 ops/s (p50 2.026 ms) | 576 ops/s (p50 1.712 ms) | **613 ops/s (p50 1.606 ms)** | **+26.4% ops/s, -20.7% p50** |
| `scan` all 6 ranges 3-host (384 keys) | 121.0 ops/s (p50 8.199 ms) | 158.4 ops/s (p50 6.275 ms) | **163.7 ops/s (p50 6.059 ms)** | **+35.3% ops/s, -26.1% p50** |
| `hot-range put tx2` (128w, `S3`) | 44,662 ops/s (p50 2.699 ms) | 44,822 ops/s (p50 2.661 ms) | **47,966 ops/s (p50 2.565 ms)** | **+7.4% ops/s, -5.0% p50** |
| `concurrent put` (128w, 6r, `S3`) | 56,719 ops/s (p50 2.157 ms) | 60,799 ops/s (p50 2.004 ms) | **62,072 ops/s (60.6 MiB/s, p50 1.958 ms)** | **+9.4% ops/s, -9.2% p50** |
| `concurrent 80/20 R/W` (128w, `S3`) | 139,363 ops/s (p50 0.660 ms) | 151,756 ops/s (p50 0.587 ms) | **165,129 ops/s (161.3 MiB/s, p50 0.549 ms)** | **+18.5% ops/s, -16.8% p50** |
| `profile_put` (64w, 10 s, `S3`) | 29,167 ops/s (12.92B ns) | 30,337 ops/s (12.03B ns) | **30,492 ops/s (12.18B ns, p50 1.681 ms)** | **+4.5% ops/s, -5.7% CPU** |
| `profile_rw` (64w, 10 s, `S3`) | 68,844 ops/s (24.98B ns) | 70,956 ops/s (20.69B ns) | **72,906 ops/s (21.14B ns, p50 0.427 ms)** | **+5.9% ops/s, -15.4% CPU** |
| SHA-256 self-CPU on `tx2` PS | `sha2::soft` 14.46% / 10.59% | `ring::avx` 8.98% / 8.30% | `ring::avx` **6.47% / 7.55%** | **-58% / -40% SHA-256 CPU** |

After Pass 2, `Bytes::copy_from_slice` disappeared from the top `perf` call stacks entirely, leaving only SlateDB MemTable copies (`__memmove_avx_unaligned_erms`), AVX2 SHA-256 (`ring`), and kernel scheduler/socket wakeups.

---

## 5B. 6-Host Tencent Cloud VPC + Tencent COS Results (`2026-12-26`, `v0.30.0`, 10 Ranges, RF=3)

### Cloud Topology

| Role | Host | IP | Specs | Services |
| --- | --- | --- | --- | --- |
| Control Plane | `mgr.cloud` | `172.17.48.4` | 4 vCPU AMD EPYC 9K65, 7.4 GiB RAM, 200 GiB `/data` | MySQL 8.4, StreamManager (`:9800`, Raft), PartitionManager (`:7900`, Raft) |
| Data Nodes (5×) | `en1..en5.cloud` | `172.17.0.{9,15,4,5,3}` | 8 vCPU Intel Xeon 6981E-C, 30 GiB RAM, 4 Gbps NIC, 196 GiB `/data` | 5× `extent-node` (`az-1..az-5`, `max_memory_bytes = 12 GiB`, 256 MiB Direct I/O journal, Tencent COS `ap-shanghai`), 5× `kv_cluster_bench server` (2 ranges/host = 10 ranges, `concurrency = 512`, `wal_in_flight = 1`) |
| Client Driver | `en6.cloud` | `172.17.0.2` | 8 vCPU Intel Xeon 6981E-C, 30 GiB RAM, 4 Gbps NIC | `kv_cluster_bench bench` (100% remote TCP across all 5 PS hosts) |

- Inter-host ICMP RTT from `en6.cloud`: **`0.136–0.248 ms`** to `en1..en5.cloud`, **`1.161 ms`** to `mgr.cloud`.
- SlateDB S3 bindings: `s3://<cos-bucket>/kv-bench-<run_id>/r-{id}` via Tencent COS virtual-hosted-style HTTPS (`AWS_VIRTUAL_HOSTED_STYLE_REQUEST=true`, resolved via `object_store::parse_url_opts`).
- Every workload recorded **`0.00%` errors**, **`0` retries**, and **`0` warm PM map refreshes**.

### Single-Thread, Fan-Out & Concurrency Scaling (`10 Ranges`, `5 PS Hosts`, `RF=3`, 1 KiB Default)

| Workload | `JournalS3` ops/s | `JournalS3` MB/s | `JournalS3` p50 / p99 ms | `S3` ops/s | `S3` MB/s | `S3` p50 / p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `put` remote `en2` (1-thread) | 486.9 | 0.48 | 1.950 / 4.057 | **2,829.6** | 2.76 | **0.348 / 0.438** |
| `get` remote `en2` / `en3` (1-thread) | 8,654.6 / **9,245.5** | 8.45 / 9.03 | 0.114 / **0.106** (p99 0.129) | 8,500.3 / 7,401.5 | 8.30 / 7.23 | 0.116 / 0.114 |
| `multi_get` 18-key 5-host fanout | 3,325.2 | 58.45 | 0.311 / 0.348 | **3,576.5** | **62.87** | **0.268 / 0.348** |
| `cas` remote `en2` (1-thread) | 496.6 | 0.48 | 1.909 / 3.341 | **2,766.9** | 2.70 | **0.355 / 0.567** |
| `scan` 1-range `en2` (64 keys) | **1,181.1** | **74.97** | **0.831 / 1.011** | 1,143.1 | 72.56 | 0.852 / 1.180 |
| `scan` all 10 ranges 5-host (640 keys) | **197.7** | **123.76** | **4.991 / 5.563** | 192.6 | 120.56 | 5.111 / 6.299 |
| `concurrent put` (8w, 10r) | 2,572.5 | 2.51 | 2.423 / 10.207 | **16,760.1** | 16.37 | **0.428 / 0.873** |
| `concurrent put` (32w, 10r) | 3,311.5 | 3.23 | 3.935 / 133.375 | **44,184.8** | 43.15 | **0.686 / 1.129** |
| `concurrent put` (64w, 10r) | 11,201.7 | 10.94 | 4.391 / 16.879 | **73,361.7** | 71.64 | **0.804 / 1.342** |
| `concurrent put` (128w, 10r) | **22,514.1** | **21.99** | 4.887 / 11.999 | **125,763.8** | **122.82** | **0.935 / 1.619** |
| `hot-range put en2` (32w) | 7,910.1 | 7.72 | 3.987 / 6.387 | **38,314.4** | 37.42 | **0.819 / 1.159** |
| `hot-range put en2` (64w) | 15,309.5 | 14.95 | 4.103 / 4.979 | **56,816.6** | 55.48 | **1.112 / 1.335** |
| `hot-range put en2` (128w) | **25,339.6** | **24.75** | 4.947 / 8.287 | **75,830.0** | **74.05** | **1.670 / 1.954** |
| `concurrent 80/20 R/W` (32w) | 31,106.5 | 30.38 | 0.151 / 6.719 | **104,750.4** | 102.30 | **0.206 / 0.984** |
| `concurrent 80/20 R/W` (64w) | 53,006.4 | 51.76 | 0.197 / 8.439 | **176,604.3** | 172.47 | **0.252 / 1.129** |
| `concurrent 80/20 R/W` (128w) | **105,922.0** | **103.44** | **0.240 / 6.923** | **287,336.9** | **280.60** | **0.319 / 1.237** |
| `profile_put` (64w, 10 s sustained) | 13,658.3 (136.7k ops) | 13.34 | 4.447 / 12.159 | **74,733.7** (747.5k ops)* | **72.98** | **0.834 / 1.510** (max 9.999) |
| `profile_rw` (64w, 10 s sustained) | 62,072.5 (621.2k ops) | 60.62 | **0.202 / 8.023** | **175,108.3** (1.75M ops)* | **171.00** | **0.273 / 1.187** (max 4.471) |

*\*After enabling SlateDB `moka` block/meta cache + `lz4` SST compression + `l0_max_ssts = 24` / `l0_max_ssts_per_key = 16` + 1 s `CompactorOptions` (`components/slatedb-wal/Cargo.toml`, `components/partition-server/src/storage.rs`), sustained `S3` `profile_put` jumped from `30,826 ops/s` (`max = 3,590 ms`) to **`74,733.7 ops/s` (`+142%`, `max = 9.999 ms` = `359×` lower tail)**, `profile_rw` jumped from `71,489 ops/s` (`max = 854 ms`) to **`175,108.3 ops/s` (`+145%`, `max = 4.471 ms` = `191×` lower tail)**, and 128w 80/20 R/W rose to **`295,884.3 ops/s` (`288.95 MB/s`, `p50 = 0.310 ms`)**.*

### Cloud Payload Size Sweep (Remote `en2` `put`, 1-Thread, RF=3)

| Payload Size | `JournalS3` ops/s (MB/s) | `JournalS3` p50 / p99 ms | `S3` ops/s (MB/s) | `S3` p50 / p99 ms |
| --- | ---: | ---: | ---: | ---: |
| 256 B | 521.7 (0.13 MB/s) | 1.892 / 2.783 | **2,903.5** (0.71 MB/s) | **0.339 / 0.399** |
| 1 KiB | 468.2 (0.46 MB/s) | 2.022 / 4.049 | **2,777.8** (2.71 MB/s) | **0.354 / 0.406** |
| 16 KiB | 426.9 (6.67 MB/s) | 2.191 / 3.817 | **1,955.6** (30.56 MB/s) | **0.509 / 0.598** |
| 64 KiB | 348.0 (21.75 MB/s) | 2.827 / 4.407 | **1,233.5** (77.09 MB/s) | **0.791 / 1.086** |
| 128 KiB | 294.3 (36.79 MB/s) | 3.255 / 4.431 | **853.9** (106.74 MB/s) | **1.145 / 1.506** |

---

## 5B. 6-Node Unified `lake-broker` Embedded PS Cloud Run (`en1..en6.cloud`, `c1.cloud`, 2027-01-01, `3caf362e`)

Measured after the mandatory embedded-PS cutover and universal `PartitionStore::DeadGapIndex` optimization (`3caf362e`) on **6 unified `lake-broker` + `extent-node` hosts** (`en1..en6.cloud`, `8C32G` / 4 Gbps NIC each, 3-voter Raft SM & 3-voter Raft PM on `en1..en3`, **12 PM-managed ranges** on `TableId(1)` — 2 per broker, RF=3, Tencent COS `ap-shanghai`, `partition.concurrency = 512`), driven remotely from dedicated client host `c1.cloud` (`2C2G`, `172.17.16.139`, ~1.1 ms cross-subnet RTT to `172.17.0.x`).

- Every workload recorded **`0.00%` errors**, **`0` retries**, and **`0` warm PM map refreshes** (`42,129` remote ops per run, `10,400` scan pages).

| Workload (`12 Ranges`, `6 Unified Brokers`, `RF=3`, 1 KiB Default) | `JournalS3` ops/s (MB/s) | `JournalS3` p50 / p99 ms | `S3` ops/s (MB/s) | `S3` p50 / p99 ms |
| --- | ---: | ---: | ---: | ---: |
| `put` remote `en1/en2/en3` (1-thread) | `325–337` (`0.33 MB/s`) | `2.83–2.90 / 5.50–6.48` | **`614–616`** (`0.60 MB/s`) | **`1.62 / 1.73–1.77`** |
| `get` remote `en1/en2/en3` (1-thread) | **`881–883`** (`0.86 MB/s`) | **`1.12 / 1.24–1.26`** | `733–740` (`0.72 MB/s`) | `1.35 / 1.42–1.92` |
| `multi_get` 18-key fan-out | **`798.7`** (`14.04 MB/s`) | **`1.245 / 1.357`** | `676.8` (`11.90 MB/s`) | `1.470 / 1.559` |
| `cas` remote (1-thread) | `330.1` (`0.32 MB/s`) | `2.903 / 4.879` | **`610.1`** (`0.60 MB/s`) | **`1.636 / 1.732`** |
| `scan` 1-range (64 keys) | **`264.9`** (`16.81 MB/s`) | **`3.723 / 4.671`** | `232.4` (`14.75 MB/s`) | `4.231 / 5.683` |
| `scan` multi-range (6 ranges) | **`28.9`** (`21.74 MB/s`) | **`34.367 / 36.735`** | `25.2` (`18.93 MB/s`) | `39.519 / 41.695` |
| `concurrent put` (32w, 12r) | `6,781.7` (`6.62 MB/s`) | `4.179 / 23.215` | **`16,088.4`** (`15.71 MB/s`) | **`1.725 / 2.785`** |
| `concurrent 80/20 R/W` (32w) | `17,193.4` (`16.79 MB/s`) | **`1.179 / 6.143`** | **`22,914.3`** (`22.38 MB/s`) | **`1.325 / 2.061`** |
| `hot-range put` (32w) | `8,483.2` (`8.28 MB/s`) | `3.579 / 6.443` | **`16,604.9`** (`16.22 MB/s`) | **`1.649 / 2.223`** |
| `remote put` `256 B` / `1 KiB` / `16 KiB` | `341.4` / `345.2` / `318.8` (`4.98 MB/s`) | `2.83` / `2.82` / `3.00` | **`621.7` / `611.1` / `571.4`** (`8.93 MB/s`) | **`1.61` / `1.63` / `1.75`** |
| `remote put` `64 KiB` / `128 KiB` | `250.9` (`15.68 MB/s`) / `207.4` (`25.92 MB/s`) | `3.67` / `4.28` | **`490.1` (`30.63 MB/s`) / `420.7` (`52.58 MB/s`)** | **`2.04` / `2.33`** |

*(1-thread latencies include ~1.1 ms cross-subnet RTT between `c1.cloud` on `172.17.16.x` and `en1..en6.cloud` on `172.17.0.x`, compared with ~0.14–0.25 ms intra-subnet RTT from `en6.cloud` in §5.)*

---

## 5C. 6-Node Shared Host-Level Foyer Hybrid SSD Cache Cloud Run (`en1..en6.cloud`, `c1.cloud`, 2027-01-01, `888a537a`)

Measured after switching `partition-server` SlateDB from per-range Moka to a **shared host-level Foyer `SplitCache`** (`FoyerCache` 128 MiB RAM for `Index`/`Filters` + `FoyerHybridCache` 512 MiB RAM + 4 GiB `/data` NVMe SSD via `partition.slatedb.cache_dir`, `BlockCachePolicy` warming `SR(0)` data blocks, parallel `multi_get_at` & group-commit wave prefetch, `ScanOptions::cache_blocks = true`) on **6 unified `lake-broker` + `extent-node` hosts** (`en1..en6.cloud`, 6 PM-managed `TableId(1)` ranges — 1 per host, RF=3, Tencent COS `ap-shanghai`, `partition.concurrency = 512`, `concurrency = 64`), driven remotely from `c1.cloud` (~1.1 ms cross-subnet RTT).

- Every workload recorded **`0.00%` errors**, **`0` retries**, and **`0` warm PM map refreshes** (`22,347` remote ops per run, `900` scan pages).
- On graceful shutdown, every host flushed its resident Foyer block cache to local NVMe cleanly (`697 KB – 2.16 MB` per host in `1.9 – 4.6 ms`; `948 KB – 2.8 MB` on `/data`).

| Workload (`6 Ranges`, `6 Unified Brokers`, `RF=3`, `64w`, 1 KiB Default) | `JournalS3` ops/s (MB/s) | `JournalS3` p50 / p99 / max ms | `S3` ops/s (MB/s) | `S3` p50 / p99 / max ms |
| --- | ---: | ---: | ---: | ---: |
| `put` remote `en1/en2/en3` (1-thread) | `319–381` (`0.31–0.37 MB/s`) | `2.53–3.09 / 3.94–4.35 / 9.61` | **`662–783`** (`0.65–0.76 MB/s`) | **`1.27–1.50 / 1.39–1.60 / 3.37`** |
| `get` remote `en1/en2/en3` (1-thread) | `740–1,115` (`0.72–1.09 MB/s`) | `0.89–1.35 / 0.99–1.41 / 1.68` | `799–1,072` (`0.78–1.05 MB/s`) | `0.93–1.24 / 1.00–1.36 / 3.87` |
| `multi_get` 18-key fan-out | `707.0` (`12.43 MB/s`) | `1.415 / 1.534 / 1.611` | **`782.7`** (`13.76 MB/s`) | **`1.265 / 1.426 / 2.681`** |
| `cas` remote (1-thread) | `320.8` (`0.31 MB/s`) | `3.063 / 5.187 / 5.779` | **`611.9`** (`0.60 MB/s`) | **`1.523 / 3.753 / 5.103`** |
| `scan` 1-range (64 keys) | `296.3` (`18.81 MB/s`) | `3.297 / 4.647 / 6.407` | **`311.2`** (`19.75 MB/s`) | **`3.149 / 4.355 / 6.059`** |
| `scan` all 6 ranges | **`92.2`** (`34.66 MB/s`) | `10.623 / 14.759 / 22.847` | `88.6` (`33.30 MB/s`) | `10.399 / 24.783 / 25.247` |
| `concurrent put` (`64w, 6r`) | **`14,966.6`** (`14.62 MB/s`) | `3.991 / 6.631 / 9.879` | **`37,248.5`** (`36.38 MB/s`) | **`1.651 / 2.525 / 3.355`** |
| `concurrent 80/20 R/W` (`64w`) | **`33,855.5`** (`33.06 MB/s`) | `1.263 / 5.375 / 12.327` | **`52,256.8`** (`51.03 MB/s`) | **`1.151 / 1.845 / 2.773`** |
| `hot-range put` (`64w`) | **`15,050.3`** (`14.70 MB/s`) | `4.091 / 6.571 / 6.703` | **`30,181.9`** (`29.47 MB/s`) | **`2.015 / 2.989 / 4.415`** |
| `remote put` `256 B` / `1 KiB` / `16 KiB` | `314.4` / `305.6` / `286.3` (`4.47 MB/s`) | `3.13` / `3.19` / `3.33` | **`669.2` / `664.0` / `605.9`** (`9.47 MB/s`) | **`1.49` / `1.50` / `1.65`** |
| `remote put` `64 KiB` / `128 KiB` | `239.4` (`14.96 MB/s`) / `202.6` (`25.32 MB/s`) | `3.90` / `4.49` | **`499.3` (`31.21 MB/s`) / `409.2` (`51.15 MB/s`)** | **`1.95` / `2.29`** |

---

## 5D. Pipelined Group Commit (`max_in_flight = 4`) + `POOL_LANES = 8` Cloud Run (`en1..en6.cloud`, `c1.cloud`, 2027-01-01)

Re-measured after pipelining `PartitionStore::run_group_commit_loop` (`max_in_flight = 4` with FIFO durability reaper) and widening `broker-kv` `POOL_LANES` from `4` to `8` on the same 6-node Foyer NVMe cluster (`6 ranges`, `RF=3`, `64w`, `0.00%` errors, `0` retries, `0` warm PM refreshes):

| Workload (`6 Ranges`, `6 Unified Brokers`, `RF=3`, `64w`, `max_in_flight=4`) | `JournalS3` ops/s (MB/s) | `JournalS3` p50 / p99 / max ms | `S3` ops/s (MB/s) | `S3` p50 / p99 / max ms |
| --- | ---: | ---: | ---: | ---: |
| `concurrent put` (`64w, 6r`) | **`15,931.4`** (`15.56 MB/s`, **`+6.4%`**) | `3.765 / 6.883 / 12.191` | **`40,164.8`** (`39.22 MB/s`, **`+7.8%`**) | **`1.592 / 2.301 / 3.235`** |
| `concurrent 80/20 R/W` (`64w`) | **`38,244.7`** (`37.35 MB/s`, **`+13.0%`**) | **`1.167 / 4.679 / 7.527`** | `49,357.4` (`48.20 MB/s`) | `1.330 / 1.790 / 2.853` |
| `hot-range put` (`64w`) | `14,439.2` (`14.10 MB/s`) | `4.247 / 7.671 / 8.655` | **`33,602.6`** (`32.82 MB/s`, **`+11.3%`**) | **`1.724 / 2.683 / 3.199`** |
| `scan` 1-range (64 keys) / all 6 ranges | **`342.7`** (`21.75 MB/s`) / **`93.4`** (`35.10 MB/s`) | `2.863 / 3.331` | `294.9` (`18.72 MB/s`) / `88.0` (`33.08 MB/s`) | `3.337 / 3.661` |

---

## 6. Reproduction

### Single-Host Loopback KV Benchmark

```sh
# JournalS3 (default)
cargo bench --locked --bench distributed_kv

# StorageClass::S3 at 32 / 64 concurrent workers
KV_BENCH_STORAGE_CLASS=s3 KV_BENCH_RF=2 KV_BENCH_CONCURRENCY=64 KV_BENCH_OPS=12800 \
  cargo bench --locked --bench distributed_kv
```

### Single-Host MQTT Retained Benchmark

```sh
cargo run --release --locked --example mqtt_retained_bench
```

### 3-Host Cluster Benchmark

Build release binaries and deploy `stream-manager`, `extent-node`, `partition-manager`, and `examples/kv_cluster_bench` to each host:

```sh
cargo build --release --locked --bin stream-manager --bin extent-node --example kv_cluster_bench
cargo build --release --locked -p partition-manager --bin partition-manager
```

Start 3-node Raft `stream-manager`, 3 `extent-node`s, and 3-node Raft `partition-manager` across `tx1`/`tx2`/`tx3`, then bootstrap, launch the 3 `kv_cluster_bench server` hosts, and run `kv_cluster_bench bench` (with `--workload all|concurrent|profile_put|profile_rw`).

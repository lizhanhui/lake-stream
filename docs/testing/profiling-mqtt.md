# Distributed Zero-SQL MQTT Broker — Performance & Profiling Report

**Complete · 2026-12-30 UTC+8 · `v0.32.0` (`opt/mqtt-memory-usage`).** Measures and validates the unified zero-SQL MQTT broker (`protocol-mqtt` + `broker-core` + `broker-kv` + embedded `partition-server` -> SlateDB + `slatedb-wal` -> LakeStream `JournalS3` / `S3`) across a real 3-host Linux cluster (`tx.dev`, `tx2.dev`, `tx3.dev`), a 6-host Tencent Cloud VPC + COS cluster (`mgr.cloud`, `en1..en6.cloud`), and a single-host loopback harness (`examples/mqtt_session_bench.rs`).

[Zero-SQL MQTT metadata](../plan/mqtt-metadata.md) · [Per-connection memory plan](../plan/opt-mqtt-memory.md) · [Partition layer](../plan/partition-layer.md) · [KV cluster report](profiling-kv.md) · [Kafka cluster matrix](profiling-kafka-throughput.md)

## 1. Test Topologies

### A. 3-Host Cluster (`examples/mqtt_cluster_bench.rs`)

| Role | Host | IP | Disk (`/data`) | Services |
| --- | --- | --- | --- | --- |
| Node 1 + Control + Driver | `tx.dev` (`VM-132-135-tencentos`) | `9.134.132.135` | 886 GiB (588 GiB free) | MySQL (`metadata:3306`), StreamManager (`:9800`, Raft), PartitionManager (`:7900`, Raft), ExtentNode 1 (`az-1`, local Silo S3 `127.0.0.1:9000`), Lake Broker 1 + Embedded PS 1 (`:1883` / `:7901`, Ranges `1, 4`), benchmark driver |
| Node 2 | `tx2.dev` (`VM-135-80-tencentos`) | `9.134.135.80` | 49 GiB (29 GiB free) | ExtentNode 2 (`az-2`, local Silo S3 `127.0.0.1:9100`), Lake Broker 2 + Embedded PS 2 (`:1883` / `:7902`, Ranges `2, 5`) |
| Node 3 | `tx3.dev` (`VM-29-178-tencentos`) | `21.6.29.178` | 49 GiB (46 GiB free) | ExtentNode 3 (`az-3`, local Silo S3 `127.0.0.1:9000`), Lake Broker 3 + Embedded PS 3 (`:1883` / `:7903`, Ranges `3, 6`) |

- **Storage & NIC isolation:** Each `ExtentNode` flushes cold extents to its **own host-local Silo S3** (`tx.dev:9000`, `tx2.dev:9100`, `tx3.dev:9000`) so S3 traffic does not compete with inter-host replication or BrokerMesh traffic on the NIC. `PartitionServer` / SlateDB range bindings share `s3://lake-stream-test/mqtt-bench-<run_id>/r-{id}` via `AWS_ENDPOINT_URL=http://9.134.132.135:9000` on `tx.dev` (large disk host).
- **Replication & storage classes:** **RF=3** across `az-1`, `az-2`, `az-3` for both LakeStream MQTT message streams and PartitionServer `slatedb-wal` streams. Both `StorageClass::JournalS3` (primary local disk journal `fsync` + secondary RAM quorum) and `StorageClass::S3` (quorum ExtentNode RAM + async S3 flush) were measured back-to-back.
- **KV Table layout (`TableId(1)`, `NS 1..=6`):** 6 non-overlapping ranges evenly distributed across all 3 embedded PartitionServers (`R1, R4 -> tx1`; `R2, R5 -> tx2`; `R3, R6 -> tx3`), covering `NS_NORMAL = 1`, `NS_SYSTEM = 2`, `NS_WILL = 3`, `NS_SESSION = 4`, `NS_SHARE_CURSOR = 5`, and `NS_INDEX = 6` with **0 `broker_mqtt_*` MySQL tables**.
- **Embedded PS settings:** `concurrency = 512`, `max_in_flight = 1`, `l0_flush_interval_secs = 300`, HMAC-SHA256 authenticated FlatBuffers RPC over multiplexed TCP lanes.
- **ExtentNode settings:** `max_memory_bytes = 6 GiB`, 256 MiB Direct I/O journal (`journal_io_depth = 32`, `journal_direct_io = true`).

### B. Single-Host Loopback Harness (`examples/mqtt_session_bench.rs`)

- 2 unified `lake-broker` pods + 4 KV ranges across `NS 1..=6` + RF=2 `JournalS3` WAL on `tx.dev` (`127.0.0.1`), `HostConfig::concurrency = 512`, verifying zero-SQL session lifecycle, chunked 4 MiB inflight, and rapid takeover without inter-host RTT.

---

## 2. 3-Host Cluster Results (`RF=3`, 6 Ranges, 3 Brokers)

All 7 workloads (**B1–B7**) completed with **0 errors (`0.00%`)** on both `JournalS3` and `S3`. Duration per sustained workload: `10 s` (B4a: `8 s`); B1 Will burst: `288` concurrent clients (`96`/broker).

### Side-by-Side Comparison: `JournalS3` vs. `S3`

| Workload | `JournalS3` ops/s | `JournalS3` MiB/s | `JournalS3` p50 / p95 / p99 / max (ms) | `S3` ops/s | `S3` MiB/s | `S3` p50 / p95 / p99 / max (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| **B1:** 288-client Will `CONNECT`+`DISCONNECT` burst (3 hosts) | 2,515.1 | — | 94.85 / 109.69 / 113.09 / 114.30 | **3,596.3** | — | **66.81 / 77.95 / 78.97 / 79.23** |
| **B2a:** Cross-broker QoS 1 `PUB->PUBACK` (`tx1`, 1 KiB, 300 ops) | 221.0 | 0.22 | 3.54 / 8.64 / 13.51 / 44.67 | **1,238.9** | 1.21 | **0.47 / 0.58 / 0.62 / 34.37** |
| **B2b:** Cross-broker QoS 1 E2E (`tx1 -> tx2+tx3`, 1 KiB, 300 ops) | 221.0 | 0.22 | 3.77 / 8.89 / 13.77 / 45.22 | **1,238.7** | 1.21 | **0.68 / 0.81 / 0.88 / 34.91** |
| **B3a:** Persistent QoS 1 (32w, 3 brokers, 1 KiB) | 8,205.0 | 8.01 | 3.52 / 6.66 / 11.34 / 89.28 | **42,216.6** | 41.23 | **0.72 / 1.19 / 1.67 / 81.98** |
| **B3b:** Persistent QoS 1 (64w, 3 brokers, 1 KiB) | **17,346.1** | **16.94** | 3.54 / 6.12 / 9.77 / 35.39 | **64,737.5** | **63.22** | **0.91 / 1.79 / 2.50 / 9.22** |
| **B3c:** Persistent QoS 2 (16w, 3 brokers, 1 KiB) | 1,982.1 | 1.94 | 7.75 / 12.13 / 19.20 / 84.61 | **3,834.3** | 3.74 | **4.26 / 5.04 / 5.33 / 75.90** |
| **B3d:** Persistent QoS 2 (32w, 3 brokers, 1 KiB) | 3,308.2 | 3.23 | 9.21 / 14.94 / 23.15 / 58.85 | **6,091.1** | 5.95 | **5.13 / 6.46 / 6.98 / 14.35** |
| **B4a:** Cross-broker Retained `PUB` (16w, 1 KiB) | 1,784.4 | 1.74 | 7.74 / 19.73 / 37.47 / 148.74 | **8,837.9** | 8.63 | **1.72 / 2.22 / 2.46 / 94.08** |
| **B4b:** Wildcard Retained `SUB` `factory/#` (64 × 1 KiB, 50 ops) | **125.0** | **7.81** | **7.56 / 10.86 / 11.20 / 11.20** | 26.2* | 1.64 | 38.17 / 41.05 / 42.49 / 42.49 |
| **B5:** `$share/workers/bench/b5/#` 6-consumer QoS 1 (600 ops) | 469.4 | 0.46 | 1.00 / 4.27 / 16.14 / 23.93 | **825.9** | 0.81 | **0.51 / 0.65 / 14.90 / 22.18** |
| **B6a:** O(1) Clean Start `tx1 -> tx2` (1,000 old subs) | 1 op | — | 10.34 ms | 1 op | — | **7.70 ms** |
| **B6b:** Persistent `SUB`+`UNSUB` churn (`tx2`, zero SQL, 100 pairs) | 300.5 | — | 3.11 / 4.28 / 7.71 / 8.41 | **442.8** | — | **2.17 / 2.65 / 4.49 / 5.01** |
| **B6c:** Hot `ClientID` 3-broker takeover storm (60 steps) | 160.3 | — | 5.69 / 8.17 / 9.16 / 9.16 | **199.9** | — | **4.36 / 7.32 / 7.84 / 7.84** |
| **B7:** 768 KiB cross-broker QoS 1 inflight (`tx3->tx1->redeliver tx2`) | 1 op | — | pub `38.20 ms` / restore `24.87 ms` | 1 op | — | pub `37.13 ms` / restore `31.31 ms` |

*\*In `S3` mode, B4a completed `70,716` retained updates in 8 s (vs. `14,295` in `JournalS3`) onto the same 128 retained keys immediately before B4b ran, leaving ~5× more uncompacted MVCC versions in SlateDB's MemTable during B4b's `factory/#` range scan.*

> **Durability note:** `StorageClass::S3` acknowledges writes once replicated across quorum ExtentNode RAM (with asynchronous S3 flush); it is volatile against simultaneous loss of all replicas. `StorageClass::JournalS3` additionally syncs the primary local disk journal before acknowledging.

### `$share` Distribution & Cross-Broker Mesh Overhead

- **B5 (`$share/workers/bench/b5/#`, 6 consumers across 3 brokers):** Delivered **`[100, 100, 100, 100, 100, 100]`** in both `JournalS3` and `S3` runs — exact 100/600 per-consumer balance backed by `NS_SHARE_CURSOR = 5`.
- **B2a -> B2b delta (`PUB->PUBACK` vs. cross-host E2E fan-out to `tx2` + `tx3`):** **`0.23 ms`** median in `JournalS3` (`3.54 ms -> 3.77 ms`) and **`0.21 ms`** median in `S3` (`0.47 ms -> 0.68 ms`), showing `BrokerMesh` cross-host live fan-out adds near-RTT overhead on top of stream durability.

### Per-Broker Prometheus Telemetry (End of 3-Host Run)

| Metric | `JournalS3` (`tx1` / `tx2` / `tx3`) | `S3` (`tx1` / `tx2` / `tx3`) |
| --- | --- | --- |
| `lake_broker_mqtt_session_takeovers_total` | `19 / 21 / 20` (total `60`) | `19 / 21 / 20` (total `60`) |
| `lake_broker_mqtt_session_cas_conflicts_total` | `12 / 14 / 10` | `14 / 12 / 10` |
| `lake_broker_mqtt_session_purge_rows_deleted_total` | `0 / 1000 / 0` | `0 / 1000 / 0` |
| `lake_broker_mqtt_session_purge_backlog` | `0 / 0 / 0` | `0 / 0 / 0` |
| `lake_broker_mqtt_session_epoch_mismatches_total` | `0 / 0 / 0` | `0 / 0 / 0` |
| `lake_broker_mqtt_session_unknown_outcomes_total` | `0 / 0 / 0` | `0 / 0 / 0` |
| `lake_broker_mqtt_session_corrupt_records_total` | `0 / 0 / 0` | `0 / 0 / 0` |
| `lake_broker_mqtt_session_share_cursor_fence_rejects_total` | `0 / 0 / 0` | `0 / 0 / 0` |
| `lake_broker_mqtt_session_stale_cursor_restarts_total` | `0 / 0 / 0` | `0 / 0 / 0` |

---

## 2B. 6-Host Tencent Cloud VPC + Tencent COS Results (5 Brokers, 10 Ranges, 100k–200k Clients)

### Cloud Topology

| Role | Host | IP | Specs | Services |
| --- | --- | --- | --- | --- |
| Control Plane | `mgr.cloud` | `172.17.48.4` | 4 vCPU AMD EPYC 9K65, 7.4 GiB RAM, 200 GiB `/data` | MySQL 8.4, StreamManager (`:9800`, Raft), PartitionManager (`:7900`, Raft) |
| Broker + Storage Nodes (5×) | `en1..en5.cloud` | `172.17.0.{9,15,4,5,3}` | 8 vCPU Intel Xeon 6981E-C, 30 GiB RAM, 4 Gbps NIC, 196 GiB `/data` | 5× `extent-node` (`az-1..az-5`, `max_memory_bytes = 12 GiB`, Tencent COS `ap-shanghai`), 5× `lake-broker` (`MQTT :1883`, `mesh :19093`, `max_connections = 100000`, `mysql_max_connections = 20`, embedded PS hosting 2 ranges/host = 10 ranges covering `NS 1..=6`, RF=3) |
| Client Driver | `en6.cloud` | `172.17.0.2` | 8 vCPU Intel Xeon 6981E-C, 30 GiB RAM, 4 Gbps NIC | `mqtt_cluster_bench` (`run` B1–B7 & `scale` B8–B11) and `emqx/emqtt-bench 0.6.4` (`ulimit -n 524288`, `net.ipv4.ip_local_port_range="1025 65534"`, `ERL_MAX_PORTS=524288`) |

- Inter-host ICMP RTT from `en6.cloud`: **`0.136–0.248 ms`** to `en1..en5.cloud`, **`1.161 ms`** to `mgr.cloud`.

### Functional & Throughput Suite (`B1–B7`, 5 Brokers / 10 Ranges, RF=3)

| Workload | `JournalS3` ops/s (MiB/s) | `JournalS3` p50 / p99 (ms) | `S3` ops/s (MiB/s) | `S3` p50 / p99 (ms) |
| --- | ---: | ---: | ---: | ---: |
| **B2a:** Cross-broker QoS 1 `PUB->PUBACK` (`en1`, 1 KiB) | 358.5 (0.35) | 2.21 / 7.49 | **1,342.1** (1.31) | **0.44 / 0.50** |
| **B2b:** Cross-broker QoS 1 E2E (`en1 -> en2..en5`, 4 remote brokers) | 358.5 (0.35) | 2.34 / 7.63 | **1,342.0** (1.31) | **0.54 / 0.75** |
| **B3a:** Persistent QoS 1 (32w, 5 brokers, 1 KiB) | 10,686.6 (10.44) | 2.78 / 7.24 | **81,656.5** (79.74) | **0.36 / 0.62** |
| **B3b:** Persistent QoS 1 (64w, 5 brokers, 1 KiB) | **20,767.9** (20.28) | 2.88 / 7.74 | **146,013.9** (142.59) | **0.42 / 0.69** (max 4.36) |
| **B3c:** Persistent QoS 2 (16w, 5 brokers, 1 KiB) | 1,056.8 (1.03) | 14.68 / 22.64 | **5,537.2** (5.41) | **2.80 / 3.81** |
| **B3d:** Persistent QoS 2 (32w, 5 brokers, 1 KiB) | 1,806.0 (1.76) | 17.34 / 24.35 | 2,524.9* (2.47) | 4.09 / 5.70 |
| **B4a:** Cross-broker Retained `PUB` (16w, 1 KiB) | 2,264.6 (2.21) | 6.08 / 17.71 | **11,857.5** (11.58) | **1.15 / 1.64** |
| **B4b:** Wildcard Retained `SUB` `factory/#` (64 × 1 KiB) | **100.6** (6.29) | **9.21 / 16.34** | 0.8* (0.05) | 1,288 / 1,720 |
| **B5:** `$share/workers/bench/b5/#` 10-consumer (2/broker, `NS_SHARE_CURSOR`) | 278.5 (`[60×10]`) | 2.21 / 44.09 | **621.2** (`[60×10]`) | **0.48 / 41.92** |
| **B6a:** O(1) Clean Start `en1 -> en2` (1,000 old subs) | 1 op | 20.99 ms | 1 op | **10.95 ms** |
| **B6b:** Persistent `SUB`+`UNSUB` churn (zero SQL, 100 pairs) | 224.9 | 4.11 / 8.29 | **1,047.0** | **0.87 / 2.74** |
| **B6c:** Hot `ClientID` 5-broker takeover storm (60 steps) | 59.0 | 16.98 / 19.82 | **100.0** | **9.97 / 11.71** |
| **B7:** 768 KiB cross-broker QoS 1 inflight (`en3->en1->en2`) | pub 67.85 ms | restore **14.16 ms** | pub 62.13 ms | restore **9.52 ms** |

*\*Notes on cloud B1–B7 edge cases:*
- *B4b on `S3`: after B4a ingested `104,186 × 1 KiB` (~104 MiB) in 8 s on Tencent COS, SlateDB flushed L0 SSTs (> 64 MiB) to remote COS, causing uncompacted multi-L0 COS GETs during B4b's `factory/#` range scans.*
- *B3d on `S3`: 27 of 54,894 ops timed out at `5,000 ms` during a single-range (`R5`) SlateDB L0 flush stall on Tencent COS (all `b3-q2-*` workers shared one `NS_SESSION` range before the 4-range `NS_SESSION` hex-sharded layout was applied).*
- *B1 (500-client simultaneous Will burst) initially hit `MySQL 1040: Too many connections` (`5 × 32 = 160 > MySQL default 151`) when brokers used default `mysql_max_connections = 32` — resolved by setting `mysql_max_connections = 20` (`5 × 20 = 100 < 151`), verified with **0 errors** across 100,000–200,000 concurrent connections below.*

### High-Connection-Scale Suite (`B8–B11`: 100,000 Concurrent Live Clients, RF=3 `S3`, `0` Errors)

Sharded 10-range layout (`NS_SESSION` split across 4 ranges on 4 hosts; `NS_INDEX` split across 2 ranges on 2 hosts), `HostConfig::concurrency = 2048`, `mysql_max_connections = 20`:

| Workload | Completed / Errors | Throughput | p50 / p95 / p99 / max (ms) |
| --- | ---: | ---: | ---: |
| **B8:** `100,000`-client `CONNECT` + `2 SUBSCRIBE` ramp (5 brokers) | **100,000 / 0** | **23,774.7 conn/s** | **29.82 / 100.61 / 106.43 / 124.48** |
| **B9a:** `PINGREQ -> PINGRESP` under `100,000` live conns (1,000 sampled) | **1,000 / 0** | 8,421.9 ops/s | **0.30 / 1.17 / 1.80 / 2.09** |
| **B9b:** 32w Persistent QoS 1 (1 KiB) under `100,000` live conns (10 s) | **490,009 / 0** | **48,996.0 ops/s** (47.85 MiB/s) | **0.59 / 1.04 / 2.35 / 262.91** |
| **B10a:** `1 -> 100,000` Cross-broker broadcast (`fleet/broadcast/all`, 3 × 128 B) | **300,000 / 0** | **506,703.5 deliveries/s** (61.85 MiB/s) | **197.50 / 197.63 / 197.63 / 197.63** |
| **B10b:** 100-shard targeted fan-out (`fleet/shard/{00..99}`, 100k subs, 128 B) | **100,000 / 0** | **574,861.2 deliveries/s** (70.17 MiB/s) | **173.95 ms** total |
| **B11:** `10,000`-client simultaneous cross-broker reconnect wave (90k steady) | **10,000 / 0** | **7,465.8 reconnects/s** | **45.18 / 838.65 / 920.58 / 940.03** |

- Prometheus at `100,000` live connections across all 5 brokers: `sql_index_sync_errors_total = 0`, `epoch_mismatches = 0`, `unknown_outcomes = 0`, `corrupt_records = 0`, `purge_backlog = 0`.
- Per-broker RSS at `~20,000` live connections/broker: **`1.54–1.66 GiB`** (`~80–85 KiB` per live connection).

### Industry-Standard `emqx/emqtt-bench 0.6.4`: `200,000` Concurrent Live MQTT v5 Connections (`0` Errors)

Executed from `en6.cloud` (`ulimit -n 524288`, `net.ipv4.ip_local_port_range="1025 65534"`, `ERL_MAX_PORTS=524288`):
```sh
emqtt_bench conn -h 172.17.0.9,172.17.0.15,172.17.0.4,172.17.0.5,172.17.0.3 \
  -p 1883 -V 5 -c 200000 -R 8000 -k 300 -l true --shortids
```

- **Result:** **`200,000 / 200,000`** live MQTT v5 connections established in **`1m 23s`** with **`0` connect errors** (`40,000` connections per broker).
- **Per-broker footprint at `200,000` concurrent live connections (`40,000`/broker):**

| Broker Host | Open FDs | RSS | RSS / Connection | CPU (of 800% / 8 vCPU) |
| --- | ---: | ---: | ---: | ---: |
| `en1.cloud` | 40,075 | 2.86 GiB (`2,994,476 KiB`) | ~74.8 KiB | 377% (47%) |
| `en2.cloud` | 40,062 | 2.82 GiB (`2,961,516 KiB`) | ~74.0 KiB | 369% (46%) |
| `en3.cloud` | 40,065 | 2.83 GiB (`2,963,580 KiB`) | ~74.1 KiB | 392% (49%) |
| `en4.cloud` | 40,075 | 3.17 GiB (`3,322,556 KiB`) | ~83.0 KiB | 441% (55%) |
| `en5.cloud` | 40,075 | 3.09 GiB (`3,244,844 KiB`) | ~81.1 KiB | 421% (53%) |

### Optimization Pass Impact (Before vs. After on 6-Host Tencent Cloud VPC + COS, RF=3 `S3`)

Five targeted bottlenecks identified from the initial cloud profile were implemented and re-measured on the identical 6-host cluster:
1. **Idle connection CPU storm (`session.rs`, `cluster.rs`):** Guarded 100 ms `cursor_tick` behind `if !state.pending_cursors.is_empty()` (eliminating `400k` wakeups/s/broker at 40k idle conns), replaced per-connection `wait_for_fence` timers with 1 shared `BrokerRegistry::subscribe_fenced()` watch channel, and relaxed `next_owner_check` to `30 s + jitter`.
2. **Zero-MySQL normal `CONNECT` & fewer KV RTTs (`cluster.rs`, `index_store.rs`, `store/sessions.rs`):** Fast-pathed self-incarnation liveness via `BrokerRegistry::is_registered_alive()` and skipped `get(b"C")` via direct `Condition::Absent` put on brand-new ClientIDs.
3. **Lazy per-connection workers & lean idle buffers (`session.rs`, `codec/mod.rs`):** Lazily spawned `qos0_worker` and `retained_worker` on first use (removing `400,000` idle Tokio tasks at 200k clients) and shrunk idle `MqttFrameReader` buffer to `256 B`.
4. **SlateDB Moka cache + LZ4 + compactor tuning (`slatedb-wal/Cargo.toml`, `partition-server/src/storage.rs`):** Enabled SlateDB `moka` block/meta cache + `CompressionCodec::Lz4`, raised `l0_max_ssts = 24` / `l0_max_ssts_per_key = 16`, and set `CompactorOptions::poll_interval = 1 s`.
5. **High-fanout broadcast fast path (`sub_trie.rs`, `session/handlers.rs`):** Added zero-`HashMap` single-node `LocalSubTrie` traversal and zero-copy shared pre-encoded MQTT v5 QoS 0 `PUBLISH` wire `Bytes`.

| Metric (6-Host Cloud, RF=3 `S3`) | Before | After | Improvement |
| --- | ---: | ---: | --- |
| **Idle CPU at 200,000 live conns** (`40k`/broker, `en1..en3`) | `369%–392%` | **`14.5%–23.3%`** (`en4/5`: `56%–76%`) | **Up to `27×` lower idle CPU** |
| **Broker RSS at 200,000 live conns** (`40k`/broker) | `2.82–3.17 GiB` (`74–83 KiB/conn`) | **`1.59–1.89 GiB` (`41–49 KiB/conn`)** | **`-44%` RSS (`6.5 GiB` saved)** |
| **B8: 100k `CONNECT + 2 SUB` ramp** (0 err) | `23,775 conn/s` (p99 `106.4 ms`) | **`37,285 conn/s` (p99 `38.4 ms`)** | **`+56.8%` rate, `2.77×` lower p99** |
| **B9a: `PINGREQ` under 100k conns** (0 err) | p50 `0.30 ms` / p99 `1.80 ms` | **p50 `0.17 ms` / p99 `0.27 ms`** | **`6.7×` lower p99** |
| **B9b: 32w QoS 1 under 100k conns** (0 err) | `48,996 ops/s` (p99 `2.35 ms`) | **`80,949 ops/s` (p99 `0.62 ms`)** | **`+65.2%` ops/s, `3.8×` lower p99** |
| **B10a: `1 -> 100k` broadcast** (0 err) | `506,704 deliv/s` (`197.5 ms`) | **`584,837 deliv/s` (`171.8 ms`)** | **`+15.4%` fan-out throughput** |
| **B1: 500-client Will burst** | `366/500` (`627/s`, 134 err) | **`500/500` (`5,019/s`, `0` err)** | **`8.0×` faster, `0` errors** |
| **B3d: 32w Persistent QoS 2** | `2,525 ops/s` (27 err, max `4,444 ms`) | **`6,712 ops/s` (`0` err, max `13.4 ms`)** | **`2.66×` ops/s, `332×` lower max** |
| **B4b: Wildcard Retained `factory/#` (after 105k COS writes)** | `0.8 ops/s` (p50 `1,288 ms`) | **`214.2 ops/s` (p50 `4.51 ms`, p99 `7.04 ms`)** | **`268×` faster, `286×` lower p50** |
| **KV `profile_put` / `profile_rw` (64w, 10 s COS)** | `30.8k` / `71.5k ops/s` (max `3.59 s`) | **`74.7k` / `175.1k ops/s` (max `10.0 ms`)** | **`2.42×–2.45×` ops/s, `359×` lower max** |

---

## 2C. QoS 2 Optimization Pass Results (Phase 1 + Phase 2, 3-Host Cluster, 2026-12-29)

Re-measured on the identical 3-host cluster (`tx.dev`, `tx2.dev`, `tx3.dev`, RF=3, 6 ranges, `v0.32.0` branch `opt/mqtt` with P1.1–P1.6 + P2.1–P2.2 + MQTT 5.0 `[MQTT-4.3.3-7]` / §4.9 fixes), **0 errors (`0.00%`)** across all workloads.

### 3-Host `B1–B7` Before vs. After (`S3`, RF=3 — Isolates Protocol/KV Gains Without Disk Variance)

| Workload | Baseline `S3` (`v0.30.0`) | After Opt (`opt/mqtt`) | Improvement |
| --- | ---: | ---: | --- |
| **B1:** 288-client Will burst | `3,596.3 ops/s` (p50 `66.81 ms`, p99 `78.97 ms`) | **`4,138.1 ops/s`** (p50 **`57.60 ms`**, p99 **`68.61 ms`**) | **`+15.1%` ops/s**, `-13.8%` p50 (P1.6 hash-sharding) |
| **B3c:** Persistent QoS 2 (16w, 1 KiB) | `3,834.3 ops/s` (p50 `4.26 ms`, p99 `5.33 ms`) | **`5,027.2 ops/s`** (p50 **`2.98 ms`**, p99 **`4.47 ms`**) | **`+31.1%` ops/s**, **`-30.0%` p50** (P1.3 + P1.6) |
| **B3d:** Persistent QoS 2 (32w, 1 KiB) | `6,091.1 ops/s` (p50 `5.13 ms`, p99 `6.98 ms`) | **`8,422.4 ops/s`** (p50 **`3.59 ms`**, p99 **`6.39 ms`**) | **`+38.3%` ops/s**, **`-30.0%` p50** (P1.3 + P1.6) |
| **B5:** `$share` 6-consumer QoS 1 | `825.9 ops/s` (p50 `0.51 ms`) | **`884.7 ops/s`** (p50 `0.52 ms`, `[100×6]`) | **`+7.1%` ops/s** (P1.2 zero-GET `delete_inflight_out`) |
| **B6b:** Persistent `SUB`+`UNSUB` churn | `442.8 ops/s` (p50 `2.17 ms`, p99 `4.49 ms`) | **`487.8 ops/s`** (p50 **`1.96 ms`**, p99 **`3.33 ms`**) | **`+10.2%` ops/s**, `-25.8%` p99 |
| **B6c:** Hot `ClientID` 3-broker takeover | `199.9 ops/s` (p50 `4.36 ms`, p99 `7.84 ms`) | **`227.8 ops/s`** (p50 **`3.88 ms`**, p99 **`6.68 ms`**) | **`+14.0%` ops/s**, `-14.8%` p99 |
| **B7:** 768 KiB inflight (`tx3->tx1->tx2`) | pub `37.13 ms` / restore `31.31 ms` | pub **`33.61 ms`** / restore `35.40 ms` | **`-9.5%` pub** (17 B `RecordRef` vs 768 KiB KV copy; +4 ms stream read on restore) |
| **Prometheus `session_cas_conflicts_total`** (`tx1/tx2/tx3`) | `14 / 12 / 10` (`36` total) | **`3 / 1 / 7` (`11` total)** | **`3.3×` fewer CAS conflicts** |

### Focused QoS 2 Optimization Matrix (`examples/mqtt_qos2_bench.rs`, 3 Hosts, RF=3)

Measures workloads specifically targeting P1.1–P1.6 and P2.1–P2.2 (`0` errors across both storage classes):

| Workload | `S3` ops/s (MiB/s) | `S3` p50 / p95 / p99 (ms) | `JournalS3` ops/s (MiB/s) | `JournalS3` p50 / p95 / p99 (ms) | Target Optimization |
| --- | ---: | --- | ---: | --- | --- |
| **Q1:** Persistent QoS 2 sequential (`32w`, `w=1`, 1 KiB) | `7,410.2` (`7.24`) | `4.21 / 5.33 / 5.73` | `1,304.1` (`1.27`) | `20.57 / 46.24 / 71.30` | P1.3 + P1.6 baseline |
| **Q2:** Persistent QoS 2 pipelined (`32w`, `w=8`, 1 KiB) | **`23,859.2`** (`23.30`) | `10.03 / 14.65 / 16.46` | **`4,387.8`** (`4.29`) | `48.64 / 114.05 / 177.66` | **P2.2 batching (`3.22×–3.36×` vs Q1)** |
| **Q3:** Transient QoS 2 inbound (`32w`, `exp=0`, 1 KiB) | **`33,733.6`** (`32.94`) | **`0.93 / 1.42 / 1.92`** | **`6,854.4`** (`6.69`) | **`3.85 / 9.54 / 18.27`** | **P1.4 zero-KV (`4.55×–5.26×` vs Q1, 83–95% of QoS 1)** |
| **Q4:** Persistent QoS 2 E2E (`tx1 -> tx2+tx3`, 1 KiB) | `220.9` (`0.22`) | `4.40 / 4.74 / 5.08` | `45.1` (`0.04`) | `19.77 / 36.41 / 44.80` | P1.2 + P1.3 (self-contained QoS 2 inflight) |
| **Q5:** Transient QoS 2 E2E (`tx1 -> tx2+tx3`, 1 KiB) | **`998.5`** (`0.98`) | **`0.92 / 1.01 / 1.14`** | **`350.1`** (`0.34`) | **`2.63 / 3.79 / 4.50`** | **P1.1 + P1.4 (`4.52×–7.76×` vs Q4)** |
| **Q6:** Persistent Retained QoS 2 (`16w`, `exp=3600`, 1 KiB) | `2,665.9` (`2.60`) | `5.79 / 7.04 / 8.21` | `451.1` (`0.44`) | `30.50 / 67.26 / 93.57` | P1.3 + P1.5 overlapped `prepare_intent` (`0` conflicts) |

> **`JournalS3` host-disk diagnostic (`2026-12-29`):** During this run, `tx3.dev` exhibited elevated local disk `dsync` latency (`5.03 ms/fsync` on a 200 × 4 KiB `dd oflag=dsync` probe vs. `1.78 ms/fsync` on `tx1` and `2.14 ms/fsync` on `tx2`), reducing raw `JournalS3` QoS 1 (`B3a`: `8,205 -> 7,224 ops/s`, `B3b`: `17,346 -> 14,679 ops/s`) and adding `p95` tail spikes (`42–64 ms`) on `JournalS3` `B3d` (`2,373.3 ops/s`, p50 improved `9.21 -> 9.01 ms`). Within the same `JournalS3` run, P2.2 pipelining still delivered **`3.36×`** (`Q2/Q1`), P1.4 transient inbound **`5.26×`** (`Q3/Q1`), and P1.1+P1.4 transient E2E **`7.76×`** (`Q5/Q4`).

---

## 2D. ClientID Hash-Sharded Metadata Optimization Pass Results (2026-12-30, 6-Host Cloud VPC + COS, 12 Ranges)

Re-measured on the identical 6-host Tencent Cloud VPC + COS topology as §2B (`mgr.cloud` control,
`en1..en5.cloud` 8 vCPU / 30 GiB / 4 Gbps brokers + ExtentNodes, `en6.cloud` benchmark driver),
RF=3, `HostConfig::concurrency = 2048`, `mysql_max_connections = 20`, with **0 errors**
across all B1–B7, Q1–Q6, B8–B11, and `emqtt-bench` workloads.

### Topology Change (`10` -> `12` Ranges)

`protocol_mqtt::client_hash::build_mqtt_bootstrap_ranges` replaced the old 10-range tag-split
layout with **12 ClientID hash-sharded ranges** (1 `NS_SESSION` + 1 `NS_INDEX` range per PS host):

- `R1` (`en1`): cold `-inf .. (NS_SESSION, "")` (`NS_NORMAL`, `NS_SYSTEM`, `NS_WILL`)
- `R2..R6` (`en1..en5`): 5 `NS_SESSION` ranges over 256 buckets (`"".."33"`, `"33".."66"`, `"66".."99"`, `"99".."cc"`, `"cc"..NS_SHARE_CURSOR`)
- `R7` (`en2`): cold `NS_SHARE_CURSOR`
- `R8..R12` (`en1..en5`): 5 `NS_INDEX` ranges over 30 logical shards (`"".."06"`, `"06".."0c"`, `"0c".."12"`, `"12".."18"`, `"18"..+inf`)

Background sweep throttling measured in this pass: `SHARD_SCAN_CONCURRENCY = 4`,
`TIMER_SHARDS_PER_TICK = 5`, `TIMER_SCAN_CONCURRENCY = 2`, `Cadence::CLEANUP = 2s/8s`,
`Cadence::STAGING = 4s/16s`. All brokers reported `sql_index_sync_errors_total = 0`,
`epoch_mismatches_total = 0`, `unknown_outcomes_total = 0`, `corrupt_records_total = 0`, and
`purge_backlog = 0`.

### Functional & Throughput Suite (`B1–B7`, 5 Brokers / 12 Ranges, RF=3)

**`StorageClass::S3` (before = 10-range pre-sharding run):**

| Workload | Before ops/s | After ops/s | Δ | After p50 / p99 (ms) |
| --- | ---: | ---: | ---: | ---: |
| **B1:** 500-client Will `CONNECT`+`DISCONNECT` burst | 4,696.2 | **6,030.2** | **+28.4%** | **49.31 / 66.11** |
| **B2a:** Cross-broker QoS 1 `PUB->PUBACK` | 1,103.6 | 1,073.1 | -2.8% | 0.45 / 0.62 |
| **B2b:** Cross-broker QoS 1 E2E | 1,103.4 | 1,073.0 | -2.8% | 0.57 / 0.80 |
| **B3a:** Persistent QoS 1 (32w, 1 KiB) | 84,383.1 | 82,859.4 | -1.8% | 0.35 / 0.62 |
| **B3b:** Persistent QoS 1 (64w, 1 KiB) | 144,150.4 | **144,470.9** | +0.2% | 0.43 / 0.71 |
| **B3c:** Persistent QoS 2 (16w, 1 KiB) | 7,596.3 | 7,267.3 | -4.3% | 2.12 / 3.67 |
| **B3d:** Persistent QoS 2 (32w, 1 KiB) | 12,652.8 | 12,638.0 | -0.1% | 2.47 / 3.81 |
| **B4a:** Cross-broker Retained `PUB` (16w, 1 KiB) | 13,295.9 | 10,700.1 | -19.5% | 1.43 / 1.78 |
| **B4b:** Wildcard Retained `SUB` `factory/#` | 197.3 | 33.2* | **-83.2%** | 30.09 / 32.35 |
| **B5:** `$share` 10-consumer QoS 1 (`[60×10]`) | 633.1 | 619.1 | -2.2% | 0.47 / 42.62 |
| **B6a:** O(1) Clean Start `en1 -> en2` (1,000 old subs) | 98.9 | 94.0 | -5.0% | 10.64 / 10.64 |
| **B6b:** Persistent `SUB`+`UNSUB` churn | 841.2 | 610.9† | -27.4% | 1.54 / 4.07 |
| **B6c:** Hot `ClientID` 5-broker takeover storm | 107.2 | 105.4 | -1.7% | 9.69 / 10.33 |
| **B7:** 768 KiB cross-broker QoS 1 inflight | pub 63.76 / restore 11.63 | **pub 61.97 / restore 11.58** | — | — |

**`StorageClass::JournalS3` (before = 10-range pre-sharding run):**

| Workload | Before ops/s | After ops/s | Δ | After p50 / p99 (ms) |
| --- | ---: | ---: | ---: | ---: |
| **B1:** 500-client Will `CONNECT`+`DISCONNECT` burst | 3,062.1 | **4,084.6** | **+33.4%** | **80.58 / 109.12** |
| **B2a:** Cross-broker QoS 1 `PUB->PUBACK` | 323.9 | **360.5** | **+11.3%** | 2.13 / 5.31 |
| **B2b:** Cross-broker QoS 1 E2E | 323.9 | **360.5** | **+11.3%** | 2.23 / 5.41 |
| **B3a:** Persistent QoS 1 (32w, 1 KiB) | 10,495.6 | 10,470.6 | -0.2% | 2.94 / 5.99 |
| **B3b:** Persistent QoS 1 (64w, 1 KiB) | 21,110.4 | 20,925.4 | -0.9% | 3.00 / 5.99 |
| **B3c:** Persistent QoS 2 (16w, 1 KiB) | 1,096.8 | 1,095.4 | -0.1% | 14.18 / 21.49 |
| **B3d:** Persistent QoS 2 (32w, 1 KiB) | 2,021.4 | 1,978.9 | -2.1% | 15.77 / 23.95 |
| **B4a:** Cross-broker Retained `PUB` (16w, 1 KiB) | 2,373.6 | 2,274.6 | -4.2% | 6.49 / 12.35 |
| **B4b:** Wildcard Retained `SUB` `factory/#` | 98.2 | 79.7 | -18.8% | 12.57 / 17.10 |
| **B5:** `$share` 10-consumer QoS 1 (`[60×10]`) | 280.6 | **354.7** | **+26.4%** | 1.67 / 44.26 |
| **B6a:** O(1) Clean Start `en1 -> en2` | 49.1 | 49.6 | +1.0% | 20.18 / 20.18 |
| **B6b:** Persistent `SUB`+`UNSUB` churn | 204.8 | 211.6 | +3.3% | 4.48 / 8.50 |
| **B6c:** Hot `ClientID` 5-broker takeover storm | 60.8 | 66.3 | +9.0% | 15.03 / 16.69 |
| **B7:** 768 KiB cross-broker QoS 1 inflight | pub 68.87 / restore 18.38 | **pub 66.07 / restore 15.98** | — | — |

- *`B4b` reproducible on a follow-up S3 run: `36.4 ops/s` (p50 `26.93 ms`); `B6b` first-run variance confirmed on the same partial rerun at `836.8 ops/s` (p50 `1.09 ms`, matching baseline `841.2 ops/s`).*
- **Cold-range co-location trade-off:** the 12-range layout places all `NS_NORMAL` retained topics on
  single cold range `R1` (`en1`), whereas the old 10-range layout split `NS_NORMAL` at `"m"` across
  `en1` and `en2`. Under S3/COS this concentrates B4a retained writes and the B4b `factory/#` scan on
  one host/range (`B4a -19.5%`, `B4b p50 5.19 -> 30.09 ms`); JournalS3 shows a smaller effect
  (`-4.2%` / `-18.8%` since local disk avoids COS L0 flush contention). Split the cold range if
  retained-heavy workloads become primary.
- `$share` per-consumer balance remained exact `[60, 60, 60, 60, 60, 60, 60, 60, 60, 60]` on both
  storage classes; B6a purged all `1,000` stale subscription rows asynchronously.

### Focused QoS 2 Matrix (`Q1–Q6`, 5 Brokers / 12 Ranges, RF=3)

| Workload | S3 before | S3 after | Δ | S3 after p50 / p99 (ms) | JournalS3 before | JournalS3 after | Δ | JournalS3 after p50 / p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **Q1:** Persistent QoS 2 sequential (32w, w=1) | 11,436.2 | **12,274.9** | +7.3% | 2.54 / 4.15 | 2,000.9 | 2,069.1 | +3.4% | 14.94 / 22.48 |
| **Q2:** Persistent QoS 2 pipelined (32w, w=8) | 38,031.9 | **41,388.4** | +8.8% | 5.84 / 9.04 | 7,308.2 | 7,500.2 | +2.6% | 32.72 / 44.38 |
| **Q3:** Transient QoS 2 inbound (32w, exp=0) | 65,719.6 | 64,142.2 | -2.4% | 0.46 / 0.81 | 10,941.3 | 11,133.5 | +1.8% | 2.84 / 5.33 |
| **Q4:** Persistent QoS 2 E2E (`en1 -> en2+en3`) | 237.9 | **258.3** | +8.6% | 3.58 / 4.25 | 47.0 | 51.3 | +9.1% | 19.02 / 24.98 |
| **Q5:** Transient QoS 2 E2E (`en1 -> en2+en3`) | 863.8 | 853.8 | -1.2% | 0.97 / 1.15 | 359.5 | 365.5 | +1.7% | 2.46 / 4.93 |
| **Q6:** Persistent Retained QoS 2 (16w, exp=3600) | 4,028.2 | **4,271.9** | +6.0% | 3.56 / 5.32 | 741.7 | 774.1 | +4.4% | 19.89 / 54.98 |

### High-Connection-Scale Suite (`B8–B11`: 100,000 Live Clients, RF=3 S3, 0 Errors)

12-range hashed layout, `HostConfig::concurrency = 2048`, `sql_index_sync_errors_total = 0`
(`561` total before), `lake_broker_kv_overloaded_retries_total = 0`,
`lake_ps_throttled_overloaded_total = 0`, `lake_broker_kv_stale_route_retries_total = 50` across
all 5 brokers:

| Workload | Before | After | Δ | After p50 / p95 / p99 / max (ms) |
| --- | ---: | ---: | ---: | ---: |
| **B8:** 100,000-client `CONNECT` + 2 `SUBSCRIBE` ramp | 37,052.3 conn/s (p99 40.48) | **39,900.2 conn/s** | **+7.7%** | **12.00 / 22.34 / 32.93 / 1068.03** |
| **B9a:** `PINGREQ` under 100k live conns (1,000 sampled) | 9,353.3 ops/s (p99 0.30) | **10,409.6 ops/s** | +11.3% | 0.17 / 0.23 / 0.27 / 0.42 |
| **B9b:** 32w Persistent QoS 1 under 100k conns (10 s) | 80,632.6 ops/s (p99 0.62) | 80,135.2 ops/s | -0.6% | 0.37 / 0.57 / 0.64 / 216.70 |
| **B10a:** `1 -> 100,000` broadcast (3 × 128 B) | 598,953.2 deliv/s | 592,852.6 deliv/s | -1.0% | 167.68 / 172.41 / 172.41 / 172.41 |
| **B10b:** 100-shard targeted fan-out (100k subs) | 597,487.5 deliv/s | **617,909.1 deliv/s** | +3.4% | 161.79 / 161.79 / 161.79 / 161.79 |
| **B11:** 10,000-client cross-broker reconnect wave | 9,181 / **819 err** (2,941.4 ops/s) | **10,000 / 0 err (19,140.4 ops/s)** | **+550.7%** | **21.42 / 107.58 / 148.35 / 156.67** |

- B10a per-broadcast latencies: `172.41 / 165.94 / 167.59 ms` (`579,996 / 602,613 / 596,680`
  deliveries/s; `100,000/100,000` each).
- B11 qualification metrics: `0` `CONNACK 0x88`, `sql_index_sync_errors_total = 0`,
  `cas_conflicts_total = [1174, 996, 781, 523, 876]` (`4,350` total),
  `stale_cursor_restarts_total = [0, 4, 0, 0, 4]` (`8` total vs `11` before),
  `reconciled_drift_total = [0, 15724, 0, 0, 15789]` (`31,513` total vs `23,296` before).
- Resource snapshots (5 brokers): post-100k ephemeral RSS **`1,052,132–1,104,340 KiB`**
  (`1.00–1.05 GiB`, vs `1,050,472–1,220,200 KiB` before); emqtt 100k subscriber peak RSS
  `1,372,436–1,401,472 KiB` (`1.31–1.34 GiB`, FDs `19,271–20,062`/broker, CPU
  `106–117%`); after emqtt 1,000 QoS 1 publishers at steady `100,000 pub/s` (`0` connect
  errors), RSS `530,516–538,916 KiB` and FDs `91–100`/broker.

### `emqx/emqtt-bench 0.6.4`: 200,000 Concurrent Live MQTT v5 Connections

Executed from `en6.cloud` with `ulimit -n 524288`, `ERL_MAX_PORTS=524288`,
`net.ipv4.ip_local_port_range="1025 65534"`, `-V 5 -c 200000 -R 8000 -k 300 -l true --shortids`:

- **Result:** **`200,000 / 200,000`** live connections established in **`1m 22s`** with **`0`
  connect errors** (`40,000` connections per broker).

| Broker Host | Open FDs | RSS | RSS / Connection | CPU (`ps %CPU`) |
| --- | ---: | ---: | ---: | ---: |
| `en1.cloud` | 40,061 | 1,881,256 KiB (1.79 GiB) | ~47.0 KiB | 49.6% |
| `en2.cloud` | 40,066 | 1,879,344 KiB (1.79 GiB) | ~47.0 KiB | 44.1% |
| `en3.cloud` | 40,056 | 1,878,188 KiB (1.79 GiB) | ~47.0 KiB | 44.6% |
| `en4.cloud` | 40,055 | 1,878,352 KiB (1.79 GiB) | ~47.0 KiB | 44.7% |
| `en5.cloud` | 40,058 | 1,879,304 KiB (1.79 GiB) | ~47.0 KiB | 44.3% |

Compared with the pre-sharding run (`1.66–2.01 GiB`, `43.5–52.7 KiB/conn`, CPU `14.8–65.8%`),
RSS is uniform at `~1.79 GiB` per broker and CPU is balanced at `44.1–49.6%` across all 5 hosts
(no hottest-host skew from tag-partitioned ranges).

### Single-Host Loopback Companion Re-run (`examples/mqtt_session_bench.rs`, `v0.32.0`)

2 brokers, 4 ranges, RF=2 `JournalS3` WAL, `HostConfig::concurrency = 512`, **`0` errors**:

| Workload | Throughput | p50 / p99 (ms) | Notes |
| --- | ---: | ---: | --- |
| **W1:** 128-client Will `CONNECT`+`DISCONNECT` burst | 884.9 ops/s | 128.70 / 144.51 | `0` `0x88` |
| **W2a:** Persistent QoS 1 `PUBLISH`->`PUBACK` (1 KiB) | 3,262.8 ops/s | 0.14 / 0.30 | Single-client pipeline |
| **W2b:** Persistent QoS 2 4-way handshake (1 KiB) | 86.8 ops/s | 10.09 / 28.66 | Sequential RF=2 `JournalS3` |
| **W3a:** O(1) Clean Start (1,000 old subs) | 1 op | 18.40 / 18.40 | 1,000 old rows purged |
| **W3b:** Persistent `SUB`+`UNSUB` churn | 143.1 pairs/s | 6.46 / 14.16 | Zero SQL |
| **W4:** Hot `ClientID` cross-broker takeover storm | 63.5 ops/s | 14.61 / 30.00 | `0` errors |
| **W5:** 4 MiB chunked outbound QoS 1 inflight (8 × 512 KiB) | 1 op | write 88.18 / restore 59.39 | Cross-broker redelivery + `PUBACK` |

---

## 2E. Event-Driven Coalesced Notification Pass Results (2026-12-30, 6-Host Cloud VPC + COS, 12 Ranges)

Re-measured on the identical 6-host cloud topology and 12-range layout as §2D after commit
`3933e160` (lock-free per-shard `ShardSignal` / `DeadlineSignal` with 25–50 ms burst
coalescing, targeted event wakes, and longer fallback cadences `WORK_FALLBACK 1.5s/2.5s`,
`CLEANUP_FALLBACK 2s/3s`, `OWNERS 3s/6s`). RF=3, `HostConfig::concurrency = 2048`,
`mysql_max_connections = 20`, **0 errors** across all B1–B7, Q1–Q6, B8–B11, and
`emqtt-bench` workloads.

### Functional & Throughput Suite (`B1–B7`, 5 Brokers / 12 Ranges, RF=3)

**`StorageClass::S3` (before = §2D coalesced-off pass):**

| Workload | §2D ops/s | §2E ops/s | Δ | §2E p50 / p99 (ms) |
| --- | ---: | ---: | ---: | ---: |
| **B1:** 500-client Will `CONNECT`+`DISCONNECT` burst | 6,030.2 | 5,553.7 | -7.9% | 50.81 / 76.16 |
| **B2a:** Cross-broker QoS 1 `PUB->PUBACK` | 1,073.1 | **1,177.7** | **+9.7%** | 0.40 / 0.50 |
| **B2b:** Cross-broker QoS 1 E2E | 1,073.0 | **1,177.6** | **+9.7%** | 0.50 / 0.64 |
| **B3a:** Persistent QoS 1 (32w, 1 KiB) | 82,859.4 | **84,095.1** | +1.5% | 0.35 / 0.61 |
| **B3b:** Persistent QoS 1 (64w, 1 KiB) | 144,470.9 | 143,812.1 | -0.5% | 0.43 / 0.78 |
| **B3c:** Persistent QoS 2 (16w, 1 KiB) | 7,267.3 | 7,430.4 | +2.2% | 2.10 / 2.84 |
| **B3d:** Persistent QoS 2 (32w, 1 KiB) | 12,638.0 | 12,703.0 | +0.5% | 2.52 / 3.50 |
| **B4a:** Cross-broker Retained `PUB` (16w, 1 KiB) | 10,700.1 | 10,648.2 | -0.5% | 1.45 / 1.77 |
| **B4b:** Wildcard Retained `SUB` `factory/#` | 33.2 | **40.9** | **+23.2%** | 24.16 / 30.50 |
| **B5:** `$share` 10-consumer QoS 1 (`[60×10]`) | 619.1 | 630.6 | +1.9% | 0.46 / 42.11 |
| **B6a:** O(1) Clean Start `en1 -> en2` (1,000 old subs) | 94.0 | **106.3** | **+13.1%** | 9.41 / 9.41 |
| **B6b:** Persistent `SUB`+`UNSUB` churn | 610.9 | **872.0** | **+42.7%** | 1.06 / 3.08 |
| **B6c:** Hot `ClientID` 5-broker takeover storm | 105.4 | 104.3 | -1.0% | 9.66 / 10.62 |
| **B7:** 768 KiB cross-broker QoS 1 inflight | pub 61.97 / restore 11.58 | pub 64.28 / restore 10.52 | — | — |

**`StorageClass::JournalS3` (before = §2D coalesced-off pass):**

| Workload | §2D ops/s | §2E ops/s | Δ | §2E p50 / p99 (ms) |
| --- | ---: | ---: | ---: | ---: |
| **B1:** 500-client Will `CONNECT`+`DISCONNECT` burst | 4,084.6 | 3,946.6 | -3.4% | 76.80 / 109.89 |
| **B2a:** Cross-broker QoS 1 `PUB->PUBACK` | 360.5 | 338.1 | -6.2% | 2.32 / 4.26 |
| **B2b:** Cross-broker QoS 1 E2E | 360.5 | 338.1 | -6.2% | 2.45 / 4.52 |
| **B3a:** Persistent QoS 1 (32w, 1 KiB) | 10,470.6 | **10,765.6** | +2.8% | 2.83 / 6.10 |
| **B3b:** Persistent QoS 1 (64w, 1 KiB) | 20,925.4 | **21,739.4** | +3.9% | 2.86 / 5.82 |
| **B3c:** Persistent QoS 2 (16w, 1 KiB) | 1,095.4 | **1,173.7** | +7.1% | 13.40 / 20.51 |
| **B3d:** Persistent QoS 2 (32w, 1 KiB) | 1,978.9 | **2,175.5** | +9.9% | 14.49 / 21.70 |
| **B4a:** Cross-broker Retained `PUB` (16w, 1 KiB) | 2,274.6 | **2,351.3** | +3.4% | 6.28 / 11.70 |
| **B4b:** Wildcard Retained `SUB` `factory/#` | 79.7 | **85.6** | +7.4% | 10.92 / 17.05 |
| **B5:** `$share` 10-consumer QoS 1 (`[60×10]`) | 354.7 | 291.9 | -17.7% | 2.16 / 42.40 |
| **B6a:** O(1) Clean Start `en1 -> en2` | 49.6 | 46.7 | -5.8% | 21.42 / 21.42 |
| **B6b:** Persistent `SUB`+`UNSUB` churn | 211.6 | 222.6 | +5.2% | 4.29 / 8.46 |
| **B6c:** Hot `ClientID` 5-broker takeover storm | 66.3 | 63.6 | -4.1% | 15.68 / 18.93 |
| **B7:** 768 KiB cross-broker QoS 1 inflight | pub 66.07 / restore 15.98 | pub 67.95 / restore 18.07 | — | — |

- Differences outside retained scan are mostly run-to-run variance; B6b S3 recovered to
  `872.0 ops/s` (above the pre-sharding baseline `841.2 ops/s`). The retained cold-range
  co-location trade-off from §2D remains (`B4a` flat; `B4b` `40.9` vs pre-sharding `197.3 ops/s`).
- `$share` balance remained exact `[60, 60, 60, 60, 60, 60, 60, 60, 60, 60]` on both storage
  classes; B6a purged all `1,000` stale rows asynchronously.

### Focused QoS 2 Matrix (`Q1–Q6`, 5 Brokers / 12 Ranges, RF=3)

| Workload | S3 §2D | S3 §2E | Δ | S3 §2E p50 / p99 (ms) | JournalS3 §2D | JournalS3 §2E | Δ | JournalS3 §2E p50 / p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **Q1:** Persistent QoS 2 sequential (32w, w=1) | 12,274.9 | 11,901.3 | -3.0% | 2.65 / 4.16 | 2,069.1 | **2,099.0** | +1.4% | 14.82 / 21.89 |
| **Q2:** Persistent QoS 2 pipelined (32w, w=8) | 41,388.4 | 40,307.6 | -2.6% | 5.80 / 8.70 | 7,500.2 | **8,080.4** | **+7.7%** | 29.70 / 42.75 |
| **Q3:** Transient QoS 2 inbound (32w, exp=0) | 64,142.2 | 63,377.4 | -1.2% | 0.47 / 0.81 | 11,133.5 | **11,568.4** | +3.9% | 2.75 / 5.17 |
| **Q4:** Persistent QoS 2 E2E (`en1 -> en2+en3`) | 258.3 | 252.9 | -2.1% | 3.68 / 4.12 | 51.3 | 50.4 | -1.8% | 18.89 / 32.58 |
| **Q5:** Transient QoS 2 E2E (`en1 -> en2+en3`) | 853.8 | 849.4 | -0.5% | 0.98 / 1.14 | 365.5 | 356.2 | -2.5% | 2.54 / 3.74 |
| **Q6:** Persistent Retained QoS 2 (16w, exp=3600) | 4,271.9 | 4,188.9 | -1.9% | 3.65 / 5.59 | 774.1 | 783.5 | +1.2% | 19.73 / 57.15 |

### High-Connection-Scale Suite (`B8–B11`: 100,000 Live Clients, RF=3 S3, 0 Errors)

12-range hashed layout, `HostConfig::concurrency = 2048`, `sql_index_sync_errors_total = 0`,
`epoch_mismatches_total = 0`, `unknown_outcomes_total = 0`, `corrupt_records_total = 0`,
`purge_backlog = 0`; all 5 brokers reported `0` overload/error counters in the driver telemetry:

| Workload | §2D | §2E | Δ | §2E p50 / p95 / p99 / max (ms) |
| --- | ---: | ---: | ---: | ---: |
| **B8:** 100,000-client `CONNECT` + 2 `SUBSCRIBE` ramp | 39,900.2 conn/s | **40,110.0 conn/s** | +0.5% | 11.96 / 21.98 / 38.56 / 1055.74 |
| **B9a:** `PINGREQ` under 100k live conns (1,000 sampled) | 10,409.6 ops/s | 8,869.6 ops/s | -14.8% | 0.17 / 0.23 / 0.28 / 0.59 |
| **B9b:** 32w Persistent QoS 1 under 100k conns (10 s) | 80,135.2 ops/s | **82,217.6 ops/s** | +2.6% | 0.36 / 0.55 / 0.62 / 201.98 |
| **B10a:** `1 -> 100,000` broadcast (3 × 128 B) | 592,852.6 deliv/s | 587,390.9 deliv/s | -0.9% | 170.37 / 170.88 / 170.88 / 170.88 |
| **B10b:** 100-shard targeted fan-out (100k subs) | 617,909.1 deliv/s | 603,891.0 deliv/s | -2.3% | 165.63 / 165.63 / 165.63 / 165.63 |
| **B11:** 10,000-client cross-broker reconnect wave | 19,140.4 ops/s | **20,850.8 ops/s** | **+8.9%** | **26.30 / 102.85 / 131.01 / 148.22** |

- B10a per-broadcast latencies: `170.31 / 170.75 / 169.60 ms`
  (`587,147 / 585,634 / 589,637` deliveries/s; `100,000/100,000` each).
- B11: `10,000 / 10,000` reconnects, `0` `CONNACK 0x88`, `0` errors;
  `takeovers_total = [1, 3, 0, 0, 14]` (`18`),
  `cas_conflicts_total = [964, 987, 860, 1148, 817]` (`4,776`),
  `stale_cursor_restarts_total = [0, 3, 0, 4, 4]` (`11`),
  `reconciled_drift_total = [0, 14466, 0, 14267, 14197]` (`42,930`).
- Resource snapshots (5 brokers): post-100k ephemeral RSS **`1,057,056–1,094,588 KiB`**
  (`1.01–1.04 GiB`); emqtt 100k subscriber peak RSS `1,334,428–1,390,384 KiB`
  (`1.27–1.33 GiB`, FDs `19,263–20,065`/broker, CPU `120–133%`); after emqtt 1,000 QoS 1
  publishers at steady `100,000 pub/s` (`0` connect errors), RSS `418,072–610,000 KiB` and
  FDs `92–102`/broker.

### `emqx/emqtt-bench 0.6.4`: 200,000 Concurrent Live MQTT v5 Connections

Executed from `en6.cloud` with `ulimit -n 524288`, `ERL_MAX_PORTS=524288`,
`net.ipv4.ip_local_port_range="1025 65534"`, `-V 5 -c 200000 -R 8000 -k 300 -l true --shortids`:

- **Result:** **`200,000 / 200,000`** live connections established in **`1m 22s`** with **`0`
  connect errors** (`40,000` connections per broker).

| Broker Host | Open FDs | RSS | RSS / Connection | CPU (`ps %CPU`) |
| --- | ---: | ---: | ---: | ---: |
| `en1.cloud` | 40,060 | 1,881,360 KiB (1.79 GiB) | ~47.0 KiB | 48.2% |
| `en2.cloud` | 40,065 | 1,880,152 KiB (1.79 GiB) | ~47.0 KiB | 43.7% |
| `en3.cloud` | 40,058 | 1,879,084 KiB (1.79 GiB) | ~47.0 KiB | 44.6% |
| `en4.cloud` | 40,058 | 1,877,920 KiB (1.79 GiB) | ~47.0 KiB | 44.0% |
| `en5.cloud` | 40,060 | 1,881,320 KiB (1.79 GiB) | ~47.0 KiB | 45.3% |

Resource footprint matches §2D within noise (uniform `~1.79 GiB` per broker, `~47.0 KiB/conn`,
CPU balanced at `43.7–48.2%`).

### Idle Background Scan Probe (5 Brokers, 10 s Steady State)

`lake_broker_kv_scan_pages_total` delta measured over 10 s with all brokers ready and no clients:

| Broker | Pre-coalesced (`424e1ac8`) | Coalesced (`3933e160`) | Reduction |
| --- | ---: | ---: | ---: |
| `en1.cloud` (controller) | 1,240 | 408 | 3.04× |
| `en2.cloud` | 365 | 228 | 1.60× |
| `en3.cloud` | 380 | 192 | 1.98× |
| `en4.cloud` | 365 | 204 | 1.79× |
| `en5.cloud` | 360 | 204 | 1.76× |
| **Total** | **2,710 (271.0 pages/s)** | **1,236 (123.6 pages/s)** | **2.19×** |

*Aggregate metric counts all KV scan pages emitted by background Work/Cleanup/Purge/Owners
fallback loops across all 5 brokers.*

### Single-Host Loopback Companion Re-run (`examples/mqtt_session_bench.rs`, `v0.32.0`)

2 brokers, 4 ranges, RF=2 `JournalS3` WAL, `HostConfig::concurrency = 512`, **`0` errors**:

| Workload | §2D Throughput | §2E Throughput | Δ | §2E p50 / p99 (ms) | Notes |
| --- | ---: | ---: | ---: | ---: | --- |
| **W1:** 128-client Will `CONNECT`+`DISCONNECT` burst | 884.9 ops/s | **1,026.5 ops/s** | **+16.0%** | 107.90 / 124.48 | `0` `0x88` |
| **W2a:** Persistent QoS 1 `PUBLISH`->`PUBACK` (1 KiB) | 3,262.8 ops/s | 2,985.7 ops/s | -8.5% | 0.15 / 0.34 | Single-client pipeline |
| **W2b:** Persistent QoS 2 4-way handshake (1 KiB) | 86.8 ops/s | **105.9 ops/s** | **+22.0%** | 8.29 / 25.25 | Sequential RF=2 `JournalS3` |
| **W3a:** O(1) Clean Start (1,000 old subs) | 1 op / 18.40 ms | 1 op / 21.71 ms | — | 21.71 / 21.71 | 1,000 old rows purged |
| **W3b:** Persistent `SUB`+`UNSUB` churn | 143.1 pairs/s | **175.6 pairs/s** | **+22.7%** | 5.13 / 12.71 | Zero SQL |
| **W4:** Hot `ClientID` cross-broker takeover storm | 63.5 ops/s | **76.4 ops/s** | **+20.3%** | 12.23 / 25.41 | `0` errors |
| **W5:** 4 MiB chunked outbound QoS 1 inflight (8 × 512 KiB) | write 88.18 / restore 59.39 ms | write 83.15 / restore 66.89 ms | — | — | Cross-broker redelivery + `PUBACK` |

Background purge rows deleted: `1000`.

---

## 2F. Per-Connection Memory Optimization Pass Results (2026-12-30, 6-Host Cloud VPC + COS, 12 Ranges)

Re-measured on the identical 6-host Tencent Cloud VPC + COS topology and 12-range ClientID
hash-sharded layout as §2E after commit `36a0471d` (Phase 1 P0.1–P0.5 + P1.1–P1.2 of
[`opt-mqtt-memory.md`](../plan/opt-mqtt-memory.md)): boxing cold/heavy async boundaries
(`WillCoordinator::dispatch`, `establish_connection`, `cleanup_disconnect`,
`restore_persistent_session`, and KV-backed handlers), pinning `serve` by reference in
`serve_until_fenced`, destructuring `EstablishedConnection`, lazily initializing the per-session
delivery channel, compacting `SessionDelivery` to `24 B` with `Arc<SharedPublication>`, retiring
idle `qos0_worker` (15 s) and `retained_worker` (5 s), and bounding idle `WsMqttStream` buffers.
RF=3, `StorageClass::S3`, `HostConfig::concurrency = 2048`, `mysql_max_connections = 20`.

### Release Type-Size Reduction (`rustc 1.101.0`, `-Zprint-type-sizes`)

| Structure / Async Future | §2E Before | §2F After (`36a0471d`) | Reduction |
| --- | ---: | ---: | ---: |
| Spawned TCP task (`server.rs:362`) | 33,072 B (`36 KiB` jemalloc, auto-boxed) | **5,400 B** (`6 KiB` jemalloc, inline) | **-83.7% (`6.1×`)** |
| `serve_mqtt_stream<TcpStream>` | 32,800 B | **5,128 B** | **-84.4% (`6.4×`)** |
| `serve_mqtt_stream<TlsStream>` | 33,984 B | **6,312 B** | **-81.4% (`5.4×`)** |
| `serve_mqtt_stream<WsMqttStream<TlsStream>>` | 34,080 B | **6,416 B** | **-81.2% (`5.3×`)** |
| `serve_until_fenced` | 28,096 B | **368 B** | **-98.7% (`76×`)** |
| Main `serve` loop (`session/mod.rs`) | 13,872 B | **3,304 B** | **-76.2% (`4.2×`)** |
| `SessionDelivery` | 368 B | **24 B** | **-93.5% (`15.3×`)** |
| `Block<SessionDelivery>` (32-slot MPSC block) | 11,808 B (`12 KiB` jemalloc) | **800 B** (lazy: **0 B** if unsubscribed) | **-93.2% (`14.8×`)** |
| `Block<Result<SessionDelivery, Box<BrokerError>>>` | 11,808 B (`12 KiB` jemalloc) | **800 B** (retires when idle) | **-93.2% (`14.8×`)** |

### `emqx/emqtt-bench 0.6.4`: 200,000 Concurrent Live MQTT v5 Connections

Executed from `en6.cloud` with `ulimit -n 524288`, `ERL_MAX_PORTS=524288`,
`net.ipv4.ip_local_port_range="1025 65534"`, `-V 5 -c 200000 -R 8000 -k 300 -l true --shortids`:

- **Result:** **`200,000 / 200,000`** live connections established in **`1m 22s`** with **`0`
  connect errors** (`40,000` connections per broker).
- **Idle broker baseline (`0` connections, post-`/readyz`):** `42,180–43,820 KiB`
  (`~42 MiB`/broker, `47–59` FDs, CPU `2.5–2.9%`).

| Broker Host | Open FDs | §2E RSS (RSS/conn) | §2F RSS (RSS/conn) | Incremental RSS/conn `(40k − 0)` | §2F CPU (`ps %CPU`) |
| --- | ---: | ---: | ---: | ---: | ---: |
| `en1.cloud` | 40,060 | 1,881,360 KiB (`47.0 KiB`) | **457,940 KiB (`11.4 KiB`)** | **10.37 KiB** | 42.1% *(§2E: 48.2%)* |
| `en2.cloud` | 40,067 | 1,880,152 KiB (`47.0 KiB`) | **458,816 KiB (`11.5 KiB`)** | **10.37 KiB** | 40.8% *(§2E: 43.7%)* |
| `en3.cloud` | 40,055 | 1,879,084 KiB (`47.0 KiB`) | **457,540 KiB (`11.4 KiB`)** | **10.36 KiB** | 40.6% *(§2E: 44.6%)* |
| `en4.cloud` | 40,056 | 1,877,920 KiB (`47.0 KiB`) | **455,128 KiB (`11.4 KiB`)** | **10.32 KiB** | 41.3% *(§2E: 44.0%)* |
| `en5.cloud` | 40,054 | 1,881,320 KiB (`47.0 KiB`) | **459,624 KiB (`11.5 KiB`)** | **10.41 KiB** | 41.4% *(§2E: 45.3%)* |

Per-broker RSS dropped from **`1.79 GiB` to `447 MiB`** (**`-75.6%`**, **`4.11×` lower memory**,
saving **`~6.8 GiB`** across the 5 brokers at 200k connections), with uniform **`11.4–11.5 KiB`**
total RSS/connection (**`10.32–10.41 KiB`** true incremental RSS/connection) and lower CPU across
all 5 brokers (`40.6–42.1%` vs. `43.7–48.2%`).

### High-Connection-Scale Suite (`B8–B11`: 100,000 Live Subscribed Clients, RF=3 `S3`)

12-range hashed layout, `HostConfig::concurrency = 2048`, `sql_index_sync_errors_total = 0`,
`epoch_mismatches_total = 0`, `unknown_outcomes_total = 0`, `corrupt_records_total = 0`,
`purge_backlog = 0`, `stale_cursor_restarts_total = 0`, and `reconciled_drift_total = 0` across
all 5 brokers:

| Workload | §2E | §2F (`36a0471d`) | Δ | §2F p50 / p95 / p99 / max (ms) |
| --- | ---: | ---: | ---: | ---: |
| **B8:** 100,000-client `CONNECT` + 2 `SUBSCRIBE` ramp | 40,110.0 conn/s | **41,612.2 conn/s** | **+3.7%** | **11.05 / 20.40 / 38.27** / 1091.58 |
| **B9a:** `PINGREQ` under 100k live conns (1,000 sampled) | 8,869.6 ops/s | **9,377.7 ops/s** | **+5.7%** | 0.17 / 0.26 / 0.65 / 1.41 |
| **B9b:** 32w Persistent QoS 1 under 100k conns (10 s) | 82,217.6 ops/s | 74,882.4 ops/s* | -8.9% | **0.34 / 0.55 / 0.61** / 210.56 |
| **B10a:** `1 -> 100,000` broadcast (3 × 128 B) | 587,390.9 deliv/s | 570,571.0 deliv/s | -2.9% | 175.23 / 175.62 / 175.62 / 175.62 |
| **B10b:** 100-shard targeted fan-out (100k subs) | 603,891.0 deliv/s | 560,959.8 deliv/s | -7.1% | 178.30 / 178.30 / 178.30 / 178.30 |
| **B11:** 10,000-client cross-broker reconnect wave | 20,850.8 ops/s | 20,814.4 ops/s | -0.2% | **20.99 / 99.20 / 117.38 / 133.12** |

*\*B9b completed `748,876` ops with `4` errors (`0.0005%`) while improving median/p99 latency (`0.34 / 0.61 ms` vs. `0.36 / 0.62 ms`).*

- B10a per-broadcast latencies: `175.60 / 175.18 / 174.95 ms`
  (`569,486 / 570,835 / 571,605` deliveries/s; `100,000/100,000` each, `0` errors).
- B11: `10,000 / 10,000` reconnects, `0` errors, `takeovers_total = [1, 0, 0, 0, 0]` (`1`),
  `cas_conflicts_total = [706, 573, 969, 1003, 1033]` (`4,284`),
  `stale_cursor_restarts_total = [0, 0, 0, 0, 0]` (`0`),
  `reconciled_drift_total = [0, 0, 0, 0, 0]` (`0`).
- Resource snapshots (5 brokers):
  - Post-100k ephemeral (`B8–B11`): **`464,344–479,928 KiB`** (`453–469 MiB`, **`-56%`** vs. §2E `1,057,056–1,094,588 KiB`).
  - `emqtt-bench` 100k subscribers peak (`20k`/broker, 1 sub each, after B8–B11 + 200k C1): **`655,848–772,044 KiB`** (`640–754 MiB`, **`-48%`** vs. §2E `1,334,428–1,390,384 KiB`).
  - Post-`emqtt-bench` 1,000 QoS 1 publishers (`256 B`, steady `100,000 pub/s`, `0` connect errors): **`480,684–527,820 KiB`**, FDs `89–101`/broker.

---

## 2G. Universal `PartitionStore::DeadGapIndex` & O(N) Generation Purge Cloud Runs (2027-01-01, `3caf362e`)

Eliminated SlateDB memtable tombstone scan amplification universally at the `PartitionStore` engine layer (`components/partition-server/src/dead_gaps.rs`, `store.rs`) and replaced $O(N^2/B)$ prefix-restart scanning in `SessionStore::purge_generation` (`components/protocol-mqtt/src/session_store/purge.rs`) with monotonic $O(N)$ cursor advancement.

### Controlled 5-Node Cloud A/B (`en1..en5.cloud`, 12 PM-Managed Ranges, `en6.cloud` Driver, RF=3, COS)

Back-to-back comparison of `d7d1d6cb` (**BEFORE**) vs `3caf362e` (**AFTER**) on identical 5-node cloud hardware (`en1..en5.cloud`, 3-voter Raft SM/PM, Direct I/O journal, `partition.concurrency = 512`):

- **15,000-row dead-generation purge stress (`3 sessions × 5,000 subs`)**:
  - `JournalS3` (RF=3): `0.216 s` (`69,482 rows/s`) → **`0.163 s` (`92,249 rows/s`, `+32.8%`, `-24.5%` wall)**
  - `S3` (RF=3): `0.216 s` (`69,303 rows/s`) → **`0.163 s` (`91,840 rows/s`, `+32.5%`, `-24.5%` wall)**

| Workload (`5 Brokers`, `12 Ranges`, `RF=3`) | `JournalS3` BEFORE | `JournalS3` AFTER (`3caf362e`) | `S3` BEFORE | `S3` AFTER (`3caf362e`) |
| --- | ---: | ---: | ---: | ---: |
| **B1**: 288-client Will burst | `2,952.3 ops/s` (`65.7 ms`) | **`3,145.6 ops/s`** (`+6.5%`, `62.8 ms`) | `4,052.7 ops/s` (p99 `69.3 ms`) | **`4,705.3 ops/s`** (`+16.1%`, p99 `57.3 ms`) |
| **B2a / B2b**: Cross-broker QoS 1 | `434.1 ops/s` (`1.76 / 1.87 ms`) | `393.0 ops/s` (`1.99 / 2.10 ms`) | `1,104.4 ops/s` (`0.44 / 0.54 ms`) | **`1,123.0 ops/s`** (`0.41 / 0.52 ms`) |
| **B3a**: Persistent QoS 1 (32w, 1 KiB) | `11,641.3 ops/s` (`2.64 ms`) | **`12,111.1 ops/s`** (`+4.0%`, `2.52 ms`) | `84,649.6 ops/s` (`0.35 ms`) | `76,057.9 ops/s` (`0.34 ms`, `4/760k` err) |
| **B3b**: Persistent QoS 1 (64w, 1 KiB) | `22,385.5 ops/s` (`2.78 ms`) | **`22,801.2 ops/s`** (`+1.9%`, `2.71 ms`) | `145,843.2 ops/s` (`142.4 MiB/s`) | `143,492.1 ops/s` (`140.1 MiB/s`, `0` err) |
| **B3c**: Persistent QoS 2 (16w, 1 KiB) | `1,175.6 ops/s` (`13.06 ms`) | `1,171.2 ops/s` (`13.26 ms`) | `6,968.3 ops/s` (`2.32 ms`) | **`7,239.4 ops/s`** (`+3.9%`, `2.18 ms`) |
| **B3d**: Persistent QoS 2 (32w, 1 KiB) | `2,388.7 ops/s` (`13.63 ms`) | **`3,252.2 ops/s`** (`+36.1%`, `7.92 ms`) | `11,885.3 ops/s` (`2.73 ms`) | **`12,493.2 ops/s`** (`+5.1%`, `2.45 ms`) |
| **B4a**: Retained PUB (16w, 1 KiB) | `2,502.9 ops/s` (`5.94 ms`) | **`2,611.6 ops/s`** (`+4.3%`, `5.65 ms`) | `10,668.4 ops/s` (`1.43 ms`) | `10,598.0 ops/s` (`1.43 ms`) |
| **B4b**: Wildcard Retained SUB `factory/#` | `90.3 ops/s` (`10.80 ms`) | `83.6 ops/s` (`11.62 ms`) | `50.2 ops/s` (`18.64 ms`) | **`51.0 ops/s`** (`18.66 ms`) |
| **B5**: `$share` QoS 1 (10 consumers) | `316.2 ops/s` `[60×10]` | **`343.7 ops/s`** (`+8.7%`) `[60×10]` | `624.7 ops/s` `[60×10]` | **`627.7 ops/s`** `[60×10]` |
| **B6a**: O(1) Clean Start (1k old subs) | `19.79 ms` | `19.89 ms` | `11.21 ms` | `11.31 ms` |
| **B6b**: SUB+UNSUB churn | `430.9 ops/s` (`2.21 ms`) | `429.6 ops/s` (`2.20 ms`) | `641.1 ops/s` (`1.46 ms`) | **`667.8 ops/s`** (`+4.2%`, `1.43 ms`) |
| **B6c**: Takeover storm (60 steps) | `67.4 ops/s` (`14.80 ms`) | **`70.6 ops/s`** (`+4.7%`, `14.13 ms`) | `110.7 ops/s` (`8.97 ms`) | `105.6 ops/s` (`9.41 ms`) |
| **B7**: 768 KiB chunked inflight | pub `72.8 ms`, restore `14.1 ms` | pub **`68.3 ms`**, restore `15.8 ms` | pub `64.1 ms`, restore `9.03 ms` | pub **`63.5 ms`**, restore **`8.39 ms`** |

### 6-Node Cloud Run (`en1..en6.cloud`, 14 PM-Managed Ranges, `c1.cloud` Dedicated Client, `3caf362e`)

Expanded server group to 6 unified `lake-broker` + `extent-node` hosts (`en1..en6.cloud`, 14 ranges matching `build_mqtt_bootstrap_ranges(6, ...)`: 1 cold NS 1..3 + 6 `NS_SESSION` + 1 `NS_SHARE_CURSOR` + 6 `NS_INDEX`, RF=3, COS), driven from dedicated `2C2G` client host `c1.cloud` (~1.1 ms cross-subnet RTT). **`0` errors**, **`0` epoch mismatches**, **`0` corrupt records**, **`1,000` B6a purge rows deleted**, and exact 12-consumer `$share` balance `[50×12]` across all 6 brokers:

| Workload (`6 Brokers`, `14 Ranges`, `RF=3`, `c1.cloud` Client) | `JournalS3` (RF=3) | `S3` (RF=3) |
| --- | ---: | ---: |
| **B1**: 288-client Will burst | **`3,618.3 ops/s`** (p50 `61.0 ms`, p99 `75.8 ms`) | **`5,432.0 ops/s`** (p50 `33.2 ms`, p99 `48.2 ms`) |
| **B2a / B2b**: Cross-broker QoS 1 | `277.3 ops/s` (`2.75 / 3.15 ms`) | `468.3 ops/s` (`1.41 / 1.78 ms`) |
| **B3a**: Persistent QoS 1 (32w, 1 KiB) | `9,638.5 ops/s` (p50 `3.10 ms`, p99 `6.63 ms`) | `23,293.3 ops/s` (p50 `1.39 ms`, p99 `1.75 ms`) |
| **B3b**: Persistent QoS 1 (64w, 1 KiB) | **`19,272.3 ops/s`** (`18.82 MiB/s`, p99 `6.83 ms`) | **`45,635.9 ops/s`** (`44.57 MiB/s`, p50 `1.39 ms`) |
| **B3c / B3d**: Persistent QoS 2 (16w / 32w, 1 KiB) | `1,417.7` / **`2,704.5 ops/s`** (p50 `11.78 / 12.69 ms`) | `3,819.9` / **`7,317.4 ops/s`** (p50 `4.22 / 4.28 ms`) |
| **B4a / B4b**: Retained PUB (16w) / Wildcard SUB `factory/#` | `2,330.2` / `86.9 ops/s` | `6,807.9` / **`195.2 ops/s`** (p50 **`4.92 ms`**) |
| **B5**: `$share` QoS 1 (12 consumers) | `274.1 ops/s` `[50×12]` | `369.6 ops/s` `[50×12]` |
| **B6a / B6b / B6c**: Clean Start / Churn / 6-Broker Takeover | `22.54 ms` / `152.8 ops/s` / **`83.6 ops/s`** (`60` takeovers) | `12.59 ms` / `327.2 ops/s` / `89.2 ops/s` (`60` takeovers) |
| **B7**: 768 KiB chunked inflight | pub `71.0 ms`, restore `20.4 ms` | pub `67.6 ms`, restore `14.8 ms` |

### `StorageClass::S3` vs `JournalS3` Summary (Cloud RF=3, `4162db71`)

For deployments where **RF=3 synchronous cross-AZ quorum replication + durable S3/COS flush** meets durability requirements (no hot-path local disk WAL fsync), `StorageClass::S3` delivers **1.5×–6.3×** higher throughput and **2×–6×** lower latency across MQTT workloads (confirmed on a dedicated `S3`-only 6-node run with EN journaling disabled: `B3b 46,741.8 ops/s`, `B3d 7,565.5 ops/s`, `B4a 6,633.5 ops/s`, 4-client concurrent `B1` Will burst `4,660.6 ops/s`, all `0` errors):

| Workload | 5-Node Intra-Subnet (`en1..5`, `en6` 0.25 ms RTT, 12r) `JournalS3` → **`S3`** | 6-Node Cross-Subnet (`en1..6`, `c1` 1.1 ms RTT, 14r) `JournalS3` → **`S3`** |
| --- | ---: | ---: |
| **B1**: 288-client Will burst | `3,146` → **`4,705 ops/s`** (`1.50×`, p99 `57.3 ms`) | `3,618` → **`5,432 ops/s`** (`1.50×`, p99 `48.2 ms`) |
| **B2a**: Cross-broker QoS 1 (1-thread) | `393` (`1.99 ms`) → **`1,123 ops/s`** (**`0.41 ms`**, `2.86×`) | `277` (`2.75 ms`) → **`468 ops/s`** (`1.41 ms`, `1.69×`) |
| **B3b**: Persistent QoS 1 (`64w`, 1 KiB) | `22,801` (`2.71 ms`) → **`143,492–145,843 ops/s`** (**`0.42 ms`**, **`6.3×`**) | `19,272` (`3.28 ms`) → **`46,742 ops/s`** (`1.39 ms`, `2.43×`) |
| **B3d**: Persistent QoS 2 (`32w`, 1 KiB) | `3,252` (`7.92 ms`) → **`12,493 ops/s`** (**`2.45 ms`**, **`3.84×`**) | `2,705` (`12.69 ms`) → **`7,566 ops/s`** (`4.28 ms`, `2.80×`) |
| **B4a**: Cross-broker Retained PUB (`16w`) | `2,612` (`5.65 ms`) → **`10,598 ops/s`** (**`1.43 ms`**, **`4.06×`**) | `2,330` (`6.28 ms`) → **`6,808 ops/s`** (`2.14 ms`, `2.92×`) |
| **B5**: `$share` QoS 1 balanced | `344` → **`628 ops/s`** (`1.83×`) `[60×10]` | `274` → **`370 ops/s`** (`1.35×`) `[50×12]` |
| **B6b**: Persistent SUB+UNSUB churn | `430` (`2.20 ms`) → **`668 ops/s`** (`1.43 ms`, `1.55×`) | `153` (`6.25 ms`) → **`327 ops/s`** (`2.98 ms`, `2.14×`) |

---

## 2H. Shared Host-Level Foyer Hybrid SSD Cache Cloud Runs (2027-01-01, `888a537a`)

Measured after switching `partition-server` SlateDB to a **shared host-level Foyer `SplitCache`** (`128 MiB` in-memory `FoyerCache` for `Index`/`Filters` + `512 MiB` RAM / `4 GiB` `/data` NVMe SSD `FoyerHybridCache` for `Data` blocks via `partition.slatedb.cache_dir`, `BlockCachePolicy` warming `SR(0)` data blocks, parallel `multi_get_at` & wave prefetch, `ScanOptions::cache_blocks = true`) across **6 unified `lake-broker` + `extent-node` hosts** (`en1..en6.cloud`, 12 PM-managed `TableId(1)` MQTT ranges covering `NS 1..=6` co-hosted alongside 13 SQS ranges on `TableId(20)`, RF=3, Tencent COS `ap-shanghai`), driven remotely from `c1.cloud` (~1.1 ms cross-subnet RTT).

| Workload (`6 Unified Brokers`, `12 MQTT Ranges`, `RF=3`, `c1 -> en1..en6`) | `JournalS3` ops/s (MiB/s) | `JournalS3` p50 / p99 / max (ms) | `S3` ops/s (MiB/s) | `S3` p50 / p99 / max (ms) |
| --- | ---: | ---: | ---: | ---: |
| **B2a:** Cross-broker QoS 1 `PUB->PUBACK` (1 KiB) | `345.0` (`0.34`) | `2.35 / 2.88 / 106.7` | **`511.4`** (`0.50`) | **`1.31 / 1.52 / 107.3`** |
| **B2b:** Cross-broker QoS 1 E2E (`1 -> 2` brokers, 1 KiB) | `345.0` (`0.34`) | `2.50 / 3.09 / 107.2` | **`511.4`** (`0.50`) | **`1.58 / 1.89 / 107.9`** |
| **B3a:** Persistent QoS 1 (`32w`, 6 brokers, 1 KiB) | `9,191.7` (`8.98`) | `3.33 / 6.31 / 237.2` | **`23,590.0`** (`23.04`) | **`1.32 / 1.70 / 226.6`** |
| **B3b:** Persistent QoS 1 (`64w`, 6 brokers, 1 KiB) | **`17,640.3`** (`17.23`) | **`3.56 / 6.82 / 13.82`** | **`44,571.9`** (`43.53`) | **`1.44 / 1.77 / 5.45`** |
| **B3c:** Persistent QoS 2 (`16w`, 6 brokers, 1 KiB) | `1,444.3` (`1.41`) | `10.89 / 16.82 / 151.2` | **`3,704.3`** (`3.62`) | **`4.29 / 5.11 / 149.0`** |
| **B3d:** Persistent QoS 2 (`32w`, 6 brokers, 1 KiB) | `2,705.1` (`2.64`) | `11.54 / 17.87 / 24.67` | **`6,475.6`** (`6.32`) | **`4.87 / 6.50 / 16.05`** |
| **B4a:** Cross-broker Retained `PUB` (`16w`, 1 KiB) | `2,322.5` (`2.27`) | `6.21 / 14.34 / 183.0` | **`6,685.5`** (`6.53`) | **`2.20 / 2.85 / 175.6`** |
| **B4b:** Wildcard Retained `SUB` `factory/#` (`64 × 1 KiB`) | **`138.4`** (`8.65`) | **`2.82 / 17.60 / 17.60`** | **`56.5`** (`3.53`) | **`2.86 / 46.56 / 46.56`** |
| **B5:** `$share` QoS 1 12-consumer (`NS_SHARE_CURSOR`) | `250.1` (`0.24`) | `2.84 / 46.27 / 59.68` `[50×12]` | **`356.2`** (`0.35`) | **`1.65 / 44.16 / 58.11`** `[50×12]` |
| **B6a:** O(1) Clean Start (`1,000` old subs) | `49.3` (`20.27 ms`) | `0` err, `1,000` purged | **`77.9`** (`12.84 ms`) | `0` err, `1,000` purged |
| **B6b:** Persistent `SUB`+`UNSUB` churn (zero SQL) | `168.3` | `5.57 / 11.41 / 17.86` | **`252.6`** | **`3.88 / 6.21 / 6.86`** |
| **B6c:** Hot `ClientID` 6-broker takeover (60 steps) | `58.0` | `17.01 / 24.59 / 24.59` | **`85.8`** | **`11.77 / 12.75 / 12.75`** |
| **B7:** 768 KiB chunked inflight cross-broker restore | pub `74.27 ms` | restore **`21.21 ms`** | pub `65.68 ms` | restore **`18.57 ms`** |

- **Zero integrity anomalies across all 6 brokers**: `0` corrupt records, `0` epoch mismatches, `0` unknown outcomes, `0` purge backlog, `0` share-cursor fence rejects, and exact `[50×12]` `$share` distribution.
- **Foyer SSD flush on graceful shutdown**: across the combined MQTT + SQS `S3` cluster (25 SlateDB compactions), all 6 brokers flushed **`230.0 – 348.7 MB` per host (`1.67 GB` total)** from RAM to `/data` NVMe in **`144.6 – 223.4 ms`** (`foyer hybrid cache: closed successfully`).

---

## 2I. Pipelined Group Commit (`max_in_flight = 4`) + `POOL_LANES = 8` Cloud Runs (2027-01-01)

Re-measured after pipelining `PartitionStore` group commit (`max_in_flight = 4` with FIFO durability reaper) and raising `broker-kv` `POOL_LANES = 8` across **6 unified `lake-broker` hosts** (`en1..en6.cloud`, 12 MQTT ranges `NS 1..=6`, RF=3, Foyer NVMe `cache_dir`, driven from `c1.cloud`):

| Workload (`6 Unified Brokers`, `12 MQTT Ranges`, `max_in_flight=4`) | `JournalS3` ops/s (MiB/s) | `JournalS3` p50 / p99 / max (ms) | `S3` ops/s (MiB/s) | `S3` p50 / p99 / max (ms) |
| --- | ---: | ---: | ---: | ---: |
| **B3a:** Persistent QoS 1 (`32w`, 1 KiB) | `9,369.4` (`9.15`) | `3.29 / 6.11 / 223.9` | **`24,076.3`** (`23.51`) | **`1.28 / 1.70 / 222.2`** |
| **B3b:** Persistent QoS 1 (`64w`, 1 KiB) | **`17,800.7`** (`17.38`) | `3.54 / 6.63 / 19.74` | **`46,268.6`** (`45.18`, **`+3.8%`**) | **`1.39 / 1.72 / 5.31`** |
| **B3c:** Persistent QoS 2 (`16w`, 1 KiB) | `1,249.7` (`1.22`) | `12.58 / 18.21 / 153.1` | **`3,925.4`** (`3.83`, **`+6.0%`**) | **`4.04 / 4.77 / 154.4`** |
| **B3d:** Persistent QoS 2 (`32w`, 1 KiB) | `2,257.5` (`2.20`) | `13.97 / 20.50 / 32.03` | **`7,617.5`** (`7.44`, **`+17.6%`**) | **`4.20 / 4.97 / 10.26`** |
| **B4a:** Cross-broker Retained `PUB` (`16w`, 1 KiB) | **`2,481.1`** (`2.42`, **`+6.8%`**) | `5.79 / 12.60 / 182.0` | **`7,808.0`** (`7.62`, **`+16.8%`**) | **`1.91 / 2.39 / 196.5`** |
| **B4b:** Wildcard Retained `SUB` `factory/#` (`64 × 1 KiB`) | `83.0` (`5.19`) | `11.76 / 19.34 / 19.34` | **`87.2`** (`5.45`, **`+54.3%`**) | **`2.87 / 54.34 / 54.34`** |
| **B5:** `$share` QoS 1 12-consumer (`NS_SHARE_CURSOR`) | `229.5` (`0.22`) | `3.02 / 45.50 / 60.29` `[50×12]` | **`387.5`** (`0.38`) | **`1.42 / 43.39 / 60.19`** `[50×12]` |
| **B6b:** Persistent `SUB`+`UNSUB` churn | `165.1` | `5.88 / 8.94 / 10.12` | **`277.7`** (**`+9.9%`**) | **`3.33 / 6.64 / 8.90`** |
| **B6c:** Hot `ClientID` 6-broker takeover (60 steps) | **`65.5`** (**`+12.9%`**) | `15.20 / 22.82 / 22.82` | **`87.1`** | **`11.55 / 12.51 / 12.51`** |
| **B7:** 768 KiB chunked inflight cross-broker restore | pub `68.44 ms` | restore **`20.11 ms`** | pub `70.46 ms` | restore **`15.42 ms`** |

---

## 3. Single-Host Loopback Companion Results (`examples/mqtt_session_bench.rs`)

2 brokers, 4 PM-managed KV ranges (`NS 1..=6`), RF=2 `JournalS3` WAL on `tx.dev` (`127.0.0.1`), `partition.concurrency = 512`, `0.00%` errors (updated at `3caf362e`):

| Workload | Throughput | p50 | p99 | Notes |
| --- | ---: | ---: | ---: | --- |
| **W1:** 128-client Will `CONNECT` + `DISCONNECT` burst | **1,340.7 ops/s** | 86.21 ms | 95.10 ms | `0` `0x88`, `0` MySQL `1213` deadlocks |
| **W2a:** Persistent QoS 1 `PUBLISH` -> `PUBACK` (1 KiB) | **3,091.1 ops/s** | 0.15 ms | 0.33 ms | Single-client pipelined loopback |
| **W2b:** Persistent QoS 2 4-way handshake (1 KiB) | **114.2 ops/s** | 7.90 ms | 22.13 ms | Sequential 1-thread RF=2 `JournalS3` |
| **W3a:** O(1) `Clean Start` (1,000 old subs) | 1 op | 20.96 ms | 20.96 ms | 1,000 old rows purged asynchronously |
| **W3b:** Persistent `SUB` + `UNSUB` pair churn | **202.9 pairs/s** | 4.53 ms | 9.22 ms | Zero SQL |
| **W4:** Hot `ClientID` rapid cross-broker takeover storm | **81.4 ops/s** | 11.78 ms | 21.18 ms | `0` errors |
| **W5:** 4 MiB chunked outbound QoS 1 inflight (8 × 512 KiB `K`) | 1 op | write **65.83 ms** | restore 61.96 ms | Cross-broker redelivery + `PUBACK` |

---

## 4. Production Bugs Caught & Fixed During 3-Host Qualification

Running on real multi-host Silo S3 + fast RF=3 `S3` replication surfaced two production bugs that single-host `file://` tests never triggered:

1. **PartitionServer S3 environment configuration ignored (`components/partition-server/src/storage.rs`):**
   - `parse_and_resolve_store` invoked `object_store::parse_url(&url)`, which constructs `AmazonS3Builder::new()` with an empty option list and never reads `AWS_*` process environment variables (`AWS_ENDPOINT_URL`, credentials, `AWS_REGION`, `AWS_ALLOW_HTTP`), causing `s3://` bindings to time out attempting EC2 IMDS (`169.254.169.254`).
   - **Fix:** Switched to `object_store::parse_url_opts(&url, env_opts)` forwarding scheme-scoped environment variables (`AWS_*` for `s3://`, `GOOGLE_*`/`SERVICE_ACCOUNT` for `gs://`, `AZURE_*`/`MSI_ENDPOINT` for `az://`).
2. **False lease-superseded rejection during rapid multi-broker takeover (`components/protocol-mqtt/src/index_store.rs`):**
   - `sync_session_index` returned `Ok(false)` when `existing.kv_revision >= kv_revision`. During B6c on RF=3 `S3`, the evicted broker's `reconcile_session_index_from_kv` could race ahead and project the new owner's exact `commit_rev`, causing the new owner's `acquire_session_lease` to reject its own valid `CONNECT` with `0x88` (`Server Unavailable`: `"superseded MQTT session lease during index sync"`).
   - **Fix:** Only return `Ok(false)` when `existing.kv_revision > kv_revision`; when `existing.kv_revision == kv_revision`, treat the `b"C"` pointer as already current, idempotently ensure the active secondary pointer (`b"O"`/`b"E"`) exists, and return `Ok(true)`. Covered by unit test `index_store::tests::share_cursor_monotonic_cas_and_all_kv_indexes_roundtrip`.

### Operational Sizing Notes Observed Across 3-Host & 6-Host Cloud Clusters

- **PartitionServer `concurrency >= 512` (`>= 2048` for 100k+ scale bursts):** Required for `NS_SESSION` / `NS_INDEX` hosts so concurrent Will/session bursts (B1: 288 clients; B8: 100,000 clients) coalesce smoothly inside `PartitionStore`'s group-commit queue without fail-fast `Overloaded`.
- **Shard `NS_SESSION` & `NS_INDEX` across hosts for 100k+ fleets:** The historical runs above split `NS_SESSION` across 4 ranges (`0..4`, `4..8`, `8..c`, `c..`) and `NS_INDEX` across 2 tag ranges (`"".."O"`, `"O"..+inf`) on 5 brokers, raising 100k-client ramp throughput from `5,315 conn/s` to **`23,775 conn/s`** with `0` errors. Subsequent `v0.32.0` ClientID hash sharding (`protocol_mqtt::client_hash::build_mqtt_bootstrap_ranges`, see [`mqtt-metadata.md`](../plan/mqtt-metadata.md#6-clientid-hash-sharding-range-placement--overload-resilience)) replaces the old 6-range (3-host) and 10-range (5-host) tag-split layouts with **8 ranges** (3 hosts) / **12 ranges** (5 hosts) assigning exactly 1 `NS_SESSION` range and 1 `NS_INDEX` range per PS host; fresh 12-range B8–B11 measurements are recorded in §2D below (B8 `39,900 conn/s`, B11 `10,000/10,000` with `0` errors).
- **Size `mysql_max_connections` against MySQL server `max_connections`:** Even though `protocol-mqtt` has zero `sqlx` dependency, `BrokerRegistry::now_ms()` / `is_incarnation_alive()` and `broker_sub_route` still use `broker-core`'s MySQL pool. On 5+ brokers against MySQL's default `max_connections = 151`, default `mysql_max_connections = 32` (`5 × 32 = 160 > 151`) triggers MySQL `1040: Too many connections` (`CONNACK 0x88`); setting `mysql_max_connections = 20` (`5 × 20 = 100`) or raising MySQL's `max_connections` completely eliminates `0x88` rejections.
- **Client/driver kernel tuning for 100k–200k+ concurrent connections (`en6.cloud`):** Set `ulimit -n 524288`, `net.ipv4.ip_local_port_range="1025 65534"` (~64.5k ephemeral ports × 5 broker IPs = ~322k unique 4-tuples), `net.core.somaxconn=65535`, `net.ipv4.tcp_max_syn_backlog=65535`, `net.ipv4.tcp_tw_reuse=1`, and `ERL_MAX_PORTS=524288` for `emqtt_bench`.
- **ExtentNode `JournalS3` max single-record batch size (`1,052,640` B):** Single MQTT QoS 1/2 payloads exceeding ~1 MiB are rejected by `JournalS3`'s extent-node journal even when `max_message_bytes` is larger; payloads between `512 KiB` (`INFLIGHT_CHUNK_BYTES`) and `1 MiB` (e.g., B7's `768 KiB`) fit cleanly in `JournalS3` while still exercising multi-chunk `NS_SESSION` inflight storage.
- **Avoid port `9093` for `mesh_port` when Prometheus/Alertmanager runs locally:** Host monitors probing `:9093` with HTTP `HEAD` produce `BrokerMesh invalid frame length` warnings; binding `mesh_port = 19093` avoids port collisions.

---

## 5. Reproduction

### Build Release Binaries

```sh
cargo build --release --locked \
  --bin stream-manager --bin extent-node --bin lake-broker \
  --example mqtt_cluster_bench
cargo build --release --locked -p partition-manager --bin partition-manager
```

### Single-Host Loopback Benchmark

```sh
cargo run --release --locked --example mqtt_session_bench
```

### 3-Host Cluster Benchmark

1. Deploy `extent-node` and `lake-broker` to `tx2.dev` and `tx3.dev`; inject `MYSQL_PASSWORD`, `LAKE_PS_RPC_KEY`, `AWS_ACCESS_KEY_ID`, and `AWS_SECRET_ACCESS_KEY` via environment variables (never hardcode credentials).
2. Start MySQL, `stream-manager` (`:9800`), and `partition-manager` (`:7900`) on `tx.dev`, declaring the shared `[[tables]]` layout for MQTT `TableId(1)` (`NS 1..=6`, `storage_class = "journal_s3"` or `"s3"`, `replication_factor = 3`) in `partition-manager.toml` with `failover.enabled = true`.
3. Start one `extent-node` per host (`az-1`/`az-2`/`az-3`), each pointing `s3_endpoint` at its own local Silo S3.
4. Start `lake-broker` on all 3 hosts with flat `[partition]` (`manager_addrs`, `port`, `rpc_key_env = "LAKE_PS_RPC_KEY"`, `storage_class`, `replication_factor = 3`, `concurrency = 2048`). Each broker automatically enrolls its embedded PS with PM, receives its assigned ranges, and exposes `:9812/readyz`. *(Historical runs recorded above used the pre-cutover `mqtt_cluster_bench bootstrap` manual-registration path.)*
5. Execute the benchmark driver:
   ```sh
   mqtt_cluster_bench run \
     --brokers "9.134.132.135:1883,9.134.135.80:1883,21.6.29.178:1883" \
     --health-addrs "9.134.132.135:9812,9.134.135.80:9812,21.6.29.178:9812" \
     --duration-secs 10 \
     --will-burst 288
   ```

---

## Appendix A: Test Case Descriptions

### 3-Host Cluster Workloads (`examples/mqtt_cluster_bench.rs`)

- **B1 — 288-client Will `CONNECT` + `DISCONNECT` burst (3 hosts):**
  Spawns 288 concurrent MQTT v5 clients evenly across `tx1`, `tx2`, and `tx3` (96/broker). Each client connects with `clean_start = true`, `session_expiry_interval = 0`, and a QoS 1 Will message (`bench/will/b1/{i}`, `delay = 0`), measures TCP connect through `CONNACK` latency, and immediately sends a normal `DISCONNECT` (`0x00`) to cancel the Will.
  *Exercises:* High-concurrency group-commit coalescing in `PartitionStore`, atomic Will staging/arming/cancellation across `NS_WILL = 3`, `NS_SESSION = 4`, and `NS_INDEX = 6` (`b"C"`, `b"O"`, `b"W"`, `b"T"`), and zero `0x88` / deadlock behavior under bursty connection storms.

- **B2a / B2b — Cross-broker QoS 1 fan-out (`tx1 -> tx2 + tx3`, 1 KiB):**
  Subscribes two remote QoS 1 clients to `bench/b2/cross` (one on `tx2`, one on `tx3`) and publishes 300 sequential 1 KiB QoS 1 messages from `tx1`.
  - **B2a** times publisher `PUBLISH -> PUBACK` (durable RF=3 LakeStream append + ATG/route lookup).
  - **B2b** times end-to-end delivery from publisher `PUBLISH` until both remote subscribers on `tx2` and `tx3` receive the message and send `PUBACK`.
  *Exercises:* LakeStream append durability vs. cross-host `BrokerMesh` live fan-out overhead (`B2b - B2a`).

- **B3a / B3b — Concurrent persistent QoS 1 (`32w` / `64w`, 3 brokers, 1 KiB):**
  Runs 32 (**B3a**) or 64 (**B3b**) concurrent persistent MQTT v5 clients (`session_expiry_interval = 3600`) spread round-robin across all 3 brokers for `10 s`. Each worker publishes 1 KiB QoS 1 messages in a closed loop (`PUBLISH -> PUBACK`) to `bench/b3/q1/w{w % 8}` and disconnects cleanly at the end.
  *Exercises:* Sustained multi-host LakeStream RF=3 write throughput and latency scaling under concurrent persistent publisher load.

- **B3c / B3d — Concurrent persistent QoS 2 (`16w` / `32w`, 3 brokers, 1 KiB):**
  Same topology as B3a/B3b with 16 (**B3c**) or 32 (**B3d**) persistent workers executing the full 4-way MQTT QoS 2 handshake (`PUBLISH -> PUBREC -> PUBREL -> PUBCOMP`) for `10 s` on `bench/b3/q2/w{w % 8}`.
  *Exercises:* 3-stage durable inbound QoS 2 deduplication markers (`I` rows) in `NS_SESSION = 4` combined with LakeStream append durability across 3 hosts.

- **B4a — Cross-broker Retained `PUBLISH` (`16w`, 1 KiB):**
  16 concurrent publishers across all 3 brokers publish 1 KiB QoS 1 retained messages (`retain = true`) for `8 s`, alternating across 64 `factory/line-{0..3}/t-{00..15}` and 64 `sensors/line-{0..3}/t-{00..15}` topics (`128` distinct retained keys total).
  *Exercises:* Multi-broker concurrent retained writes, durable intent/generation guarding, and group commit on `NS_NORMAL = 1`.

- **B4b — Wildcard Retained `SUBSCRIBE` `factory/#` (`64 × 1 KiB`):**
  Immediately after B4a, a client on `tx2` issues 50 sequential `SUBSCRIBE` requests for `factory/#` (`retain_handling = 0`), timing each `SUBSCRIBE -> SUBACK + all 64 retained PUBLISH deliveries`.
  *Exercises:* Multi-range ordered KV `Scan` across `NS_NORMAL = 1` (potentially spanning multiple PartitionServers) and streaming wildcard retained snapshot delivery.

- **B5 — `$share/workers/bench/b5/#` 6-consumer QoS 1 balanced delivery (`NS_SHARE_CURSOR = 5`):**
  Connects 6 QoS 1 consumers (2 per broker across `tx1`, `tx2`, `tx3`) subscribed to `$share/workers/bench/b5/#`, then publishes 600 sequential 1 KiB QoS 1 messages from `tx1` across `bench/b5/job-{0..15}`. Measures publish-to-`PUBACK` latency and verifies total delivery count and per-consumer balance.
  *Exercises:* Shared-subscription routing across brokers (`BrokerMesh::SharedDeliver`) and monotonic per-group cursor persistence in `NS_SHARE_CURSOR = 5`.

- **B6a — O(1) Clean Start `tx1 -> tx2` (1,000 old subscriptions):**
  Connects persistent client `b6-clean-1k` (`session_expiry_interval = 3600`) on `tx1` and subscribes to 1,000 durable filters (`bench/b6/f/0000`..`0999` in 10 batches of 100). Then reconnects the same `ClientID` on `tx2` with `clean_start = true` and times `CONNECT -> CONNACK` (asserting `session_present = false`).
  *Exercises:* Cross-broker live session eviction over `BrokerMesh`, **O(1)** generation swap + purge tombstone write in `NS_SESSION = 4`, and asynchronous background deletion of all 1,000 orphaned generation rows via `NS_INDEX = 6` (`b"G"`/`b"P"`), verified via `lake_broker_mqtt_session_purge_rows_deleted_total == 1000`.

- **B6b — Persistent `SUB` + `UNSUB` churn (`tx2`, zero SQL):**
  On the persistent session established in B6a on `tx2`, executes 100 sequential `SUBSCRIBE -> SUBACK -> UNSUBSCRIBE -> UNSUBACK` pairs for `bench/b6/churn/{1..100}`.
  *Exercises:* Durable subscription insert/delete mutations (`S` rows) in `NS_SESSION = 4` plus tier-2 route updates without any `broker_mqtt_*` SQL tables.

- **B6c — Hot `ClientID` 3-broker takeover storm (60 steps):**
  Repeatedly reconnects a single persistent `ClientID` (`b6-hot-3host`, `clean_start = false`, `session_expiry_interval = 3600`) in round-robin order `tx1 -> tx2 -> tx3 -> tx1 -> ...` for 60 consecutive takeovers, dropping the previous TCP connection only *after* the new broker returns `CONNACK`.
  *Exercises:* `SessionRoot` epoch/CAS fencing in `NS_SESSION = 4`, cross-broker `SessionTakeover` eviction, and concurrent `NS_INDEX = 6` pointer synchronization (`sync_session_index` / `reconcile_session_index_from_kv`) under contention.

- **B7 — 768 KiB chunked outbound QoS 1 inflight cross-broker redelivery (`tx3 -> tx1 -> tx2`):**
  Subscribes persistent client `b7-big-sub` (`session_expiry_interval = 3600`) on `tx1` to `bench/b7/768kib`, publishes a single **768 KiB** QoS 1 message from `tx3` (exceeding `INFLIGHT_CHUNK_BYTES = 512 KiB` while fitting within `JournalS3`'s 1 MiB single-record journal cap), reads the initial delivery on `tx1` *without* sending `PUBACK`, abruptly drops `tx1`'s TCP socket, and reconnects `b7-big-sub` with `clean_start = false` on `tx2`. Verifies `session_present = true`, `dup = true`, and exact 768 KiB payload integrity on redelivery + `PUBACK`.
  *Exercises:* Cross-broker large-message persistence, unacked outbound QoS 1 inflight storage/rehydration in `NS_SESSION = 4`, and crash-style disconnect redelivery on a different broker.

### High-Connection-Scale Workloads (`examples/mqtt_cluster_bench.rs scale` & `emqtt_bench 0.6.4`)

- **B8 — `100,000`-client `CONNECT` + `2 SUBSCRIBE` ramp (5 brokers):**
  Establishes 100,000 concurrent live MQTT v5 connections evenly across all 5 brokers (`20,000`/broker, `ramp_concurrency = 1024`, leading-hex-nibble ClientIDs `{0..f}-scale-{i:06}`) and subscribes every client to both `fleet/broadcast/all` and `fleet/shard/{i % 100}` (`200,000` live subscriptions total).
  *Exercises:* Connection admission throughput (`conn/s`), per-connection memory footprint, sharded `NS_SESSION` + `NS_INDEX` write concurrency, and broker-aggregated `ClusterSubRouter` efficiency.

- **B9a / B9b — Steady-State Keep-Alive & Active QoS 1 Data Plane Under `100,000` Live Connections:**
  While holding all 100,000 connections live, **B9a** samples 1,000 evenly distributed clients for `PINGREQ -> PINGRESP` RTT, and **B9b** runs 32 concurrent persistent QoS 1 publishers (1 KiB payload, `10 s`) across all 5 brokers.
  *Exercises:* Isolation between idle connection scale and active data-plane throughput/tail latency.

- **B10a / B10b — `1 -> 100,000` Cross-Broker Broadcast & 100-Shard Targeted Fan-Out (128 B):**
  Publishes 3 QoS 0 broadcast messages to `fleet/broadcast/all` (**B10a**, `300,000` total deliveries) and 100 targeted QoS 0 messages to `fleet/shard/{00..99}` (**B10b**, `1,000` subscribers/shard = `100,000` deliveries) from `en1`, timing until 100% of all 100,000 live subscribers across all 5 brokers receive every message.
  *Exercises:* `BrokerMesh` cross-broker live fan-out + `LocalSubTrie` high-fanout dispatch throughput (`deliveries/s`).

- **B11 — `10,000`-client Simultaneous Cross-Broker Reconnect Wave:**
  While 90,000 clients remain steadily connected, 10,000 clients simultaneously drop their TCP sockets and reconnect to the *next* broker in the ring (`addrs[(i + 1) % 5]`).
  *Exercises:* Cluster-wide thundering-herd takeover resilience, `SessionRoot` CAS fencing, and `NS_INDEX` pointer reconciliation under load.

- **`emqx/emqtt-bench 0.6.4` (`200,000` Concurrent Live MQTT v5 Connections):**
  Independent third-party Erlang/BEAM MQTT load generator ramping 200,000 simultaneous live MQTT v5 clients (`40,000`/broker across `en1..en5.cloud`, `--shortids -k 300 -l true`), validating zero-error admission and per-broker RSS / FD / CPU scaling at 200k concurrent connections.

### Single-Host Loopback Companion Workloads (`examples/mqtt_session_bench.rs`)

- **W1:** 128-client concurrent Will `CONNECT` + `DISCONNECT` burst across 2 local brokers (loopback counterpart of B1).
- **W2a / W2b:** Single-client persistent QoS 1 pipelined publish (**W2a**) and sequential QoS 2 4-way handshake (**W2b**) with 1 KiB payloads (loopback counterparts of B3).
- **W3a / W3b:** O(1) `Clean Start` over 1,000 old subscriptions (**W3a**) and 100 persistent `SUB` + `UNSUB` pairs (**W3b**) across 2 local brokers (loopback counterparts of B6a/B6b).
- **W4:** Hot `ClientID` rapid cross-broker takeover storm across 2 local brokers (loopback counterpart of B6c).
- **W5:** 4 MiB chunked outbound QoS 1 inflight (`8 × 512 KiB` `K` chunk rows in `NS_SESSION = 4`) cross-broker disconnect and redelivery (larger-payload loopback counterpart of B7, exceeding `JournalS3`'s 1 MiB extent-node journal limit by writing via chunked KV inflight paths).


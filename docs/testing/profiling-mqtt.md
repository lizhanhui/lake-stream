# Distributed Zero-SQL MQTT Broker — Performance & Profiling Report

**Complete · 2026-12-26 UTC+8 · `v0.30.0`.** Measures and validates the unified zero-SQL MQTT broker (`protocol-mqtt` + `broker-core` + `broker-kv` + embedded `partition-server` -> SlateDB + `slatedb-wal` -> LakeStream `JournalS3` / `S3`) across a real 3-host Linux cluster (`tx.dev`, `tx2.dev`, `tx3.dev`) and a single-host loopback harness (`examples/mqtt_session_bench.rs`).

[Zero-SQL MQTT metadata](../plan/mqtt-metadata.md) · [Partition layer](../plan/partition-layer.md) · [KV cluster report](profiling-kv.md) · [Kafka cluster matrix](profiling-kafka-throughput.md)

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

## 3. Single-Host Loopback Companion Results (`examples/mqtt_session_bench.rs`)

2 brokers, 4 KV ranges (`NS 1..=6`), RF=2 `JournalS3` WAL on `tx.dev` (`127.0.0.1`), `HostConfig::concurrency = 512`, `0.00%` errors:

| Workload | Throughput | p50 | p99 | Notes |
| --- | ---: | ---: | ---: | --- |
| **W1:** 128-client Will `CONNECT` + `DISCONNECT` burst | 1,058.3 ops/s | 107.65 ms | 120.58 ms | `0` `0x88`, `0` MySQL `1213` deadlocks |
| **W2a:** Persistent QoS 1 `PUBLISH` -> `PUBACK` (1 KiB) | 3,395.9 ops/s | 0.14 ms | 0.28 ms | Single-client pipelined loopback |
| **W2b:** Persistent QoS 2 4-way handshake (1 KiB) | 81.3 ops/s | 9.60 ms | 37.60 ms | Sequential 1-thread RF=2 `JournalS3` |
| **W3a:** O(1) `Clean Start` (1,000 old subs) | 1 op | 33.95 ms | 33.95 ms | 1,000 old rows purged asynchronously |
| **W3b:** Persistent `SUB` + `UNSUB` pair churn | 168.8 pairs/s | 5.15 ms | 14.89 ms | Zero SQL |
| **W4:** Hot `ClientID` rapid cross-broker takeover storm | 71.0 ops/s | 13.84 ms | 23.38 ms | `0` errors |
| **W5:** 4 MiB chunked outbound QoS 1 inflight (8 × 512 KiB `K`) | 1 op | write `83.75 ms` | restore `59.95 ms` | Cross-broker redelivery + `PUBACK` |

---

## 4. Production Bugs Caught & Fixed During 3-Host Qualification

Running on real multi-host Silo S3 + fast RF=3 `S3` replication surfaced two production bugs that single-host `file://` tests never triggered:

1. **PartitionServer S3 environment configuration ignored (`components/partition-server/src/storage.rs`):**
   - `parse_and_resolve_store` invoked `object_store::parse_url(&url)`, which constructs `AmazonS3Builder::new()` with an empty option list and never reads `AWS_*` process environment variables (`AWS_ENDPOINT_URL`, credentials, `AWS_REGION`, `AWS_ALLOW_HTTP`), causing `s3://` bindings to time out attempting EC2 IMDS (`169.254.169.254`).
   - **Fix:** Switched to `object_store::parse_url_opts(&url, env_opts)` forwarding scheme-scoped environment variables (`AWS_*` for `s3://`, `GOOGLE_*`/`SERVICE_ACCOUNT` for `gs://`, `AZURE_*`/`MSI_ENDPOINT` for `az://`).
2. **False lease-superseded rejection during rapid multi-broker takeover (`components/protocol-mqtt/src/index_store.rs`):**
   - `sync_session_index` returned `Ok(false)` when `existing.kv_revision >= kv_revision`. During B6c on RF=3 `S3`, the evicted broker's `reconcile_session_index_from_kv` could race ahead and project the new owner's exact `commit_rev`, causing the new owner's `acquire_session_lease` to reject its own valid `CONNECT` with `0x88` (`Server Unavailable`: `"superseded MQTT session lease during index sync"`).
   - **Fix:** Only return `Ok(false)` when `existing.kv_revision > kv_revision`; when `existing.kv_revision == kv_revision`, treat the `b"C"` pointer as already current, idempotently ensure the active secondary pointer (`b"O"`/`b"E"`) exists, and return `Ok(true)`. Covered by unit test `index_store::tests::share_cursor_monotonic_cas_and_all_kv_indexes_roundtrip`.

### Operational Sizing Notes Observed on 3 Hosts

- **PartitionServer `concurrency >= 512`:** Required for `NS_SESSION` / `NS_INDEX` hosts so concurrent Will/session bursts (B1: 288 clients) coalesce smoothly inside `PartitionStore`'s group-commit queue without fail-fast `Overloaded`.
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

1. Deploy `extent-node` and `lake-broker` to `tx2.dev` and `tx3.dev`; inject `MYSQL_PASSWORD`, `AWS_ACCESS_KEY_ID`, and `AWS_SECRET_ACCESS_KEY` via environment variables (never hardcode credentials).
2. Start MySQL, `stream-manager` (`:9800`), and `partition-manager` (`:7900`) on `tx.dev`.
3. Start one `extent-node` per host (`az-1`/`az-2`/`az-3`), each pointing `s3_endpoint` at its own local Silo S3.
4. Bootstrap the 6-range `TableId(1)` (`NS 1..=6`) on `partition-manager`:
   ```sh
   mqtt_cluster_bench bootstrap \
     --pm-addr 9.134.132.135:7900 \
     --cluster mqtt-bench-3node \
     --servers "1=<INC1>=9.134.132.135:7901,2=<INC2>=9.134.135.80:7902,3=<INC3>=21.6.29.178:7903" \
     --binding-template "s3://lake-stream-test/mqtt-bench-<RUN_ID>/r-{id}"
   ```
5. Start `lake-broker` (with embedded PS hosting Ranges `1,4` on `tx1`, `2,5` on `tx2`, `3,6` on `tx3`, `storage_class = "journal_s3"` or `"s3"`, `replication_factor = 3`) on all 3 hosts and wait for `:9812/readyz`.
6. Execute the benchmark driver:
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

### Single-Host Loopback Companion Workloads (`examples/mqtt_session_bench.rs`)

- **W1:** 128-client concurrent Will `CONNECT` + `DISCONNECT` burst across 2 local brokers (loopback counterpart of B1).
- **W2a / W2b:** Single-client persistent QoS 1 pipelined publish (**W2a**) and sequential QoS 2 4-way handshake (**W2b**) with 1 KiB payloads (loopback counterparts of B3).
- **W3a / W3b:** O(1) `Clean Start` over 1,000 old subscriptions (**W3a**) and 100 persistent `SUB` + `UNSUB` pairs (**W3b**) across 2 local brokers (loopback counterparts of B6a/B6b).
- **W4:** Hot `ClientID` rapid cross-broker takeover storm across 2 local brokers (loopback counterpart of B6c).
- **W5:** 4 MiB chunked outbound QoS 1 inflight (`8 × 512 KiB` `K` chunk rows in `NS_SESSION = 4`) cross-broker disconnect and redelivery (larger-payload loopback counterpart of B7, exceeding `JournalS3`'s 1 MiB extent-node journal limit by writing via chunked KV inflight paths).

